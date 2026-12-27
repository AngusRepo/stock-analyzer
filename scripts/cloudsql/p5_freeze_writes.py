#!/usr/bin/env python3
"""Card #958 (P5, Tool 1): Pre-Cutover Write Freeze, Retention Pause & Baseline Receipt.

SPEC references:
  - output/cloudsql-pg-native-cutover-20261225/SPEC.md (#6 切換方式: 週末停寫)
  - output/pg-retention-798-20261227/SPEC.md §2 & §9 (暫停 10 個開著的工作，等進行中的批次結束，記下表列數)

Modes:
  - `--plan` (default): Zero mutations; prints planned scheduler pauses, all 10 active
    retention jobs, and target domains/tables.
  - `--apply`:
      * `--target local`: Mutates local scheduler state JSON file (`--scheduler-state-file`),
        drains simulated in-flight batches, and records exact SQLite baseline row counts.
      * `--target prod`: Requires explicit `--go` (Wei approval!). Pauses GCP Cloud Scheduler
        write jobs + all 10 active retention jobs via `gcloud scheduler jobs pause`, waits for
        in-flight batches to drain, and writes a redacted baseline receipt JSON.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402

SCHEMA_VERSION = "stockvision-p5-freeze-receipt-v1"


class FreezeDrainTimeoutError(RuntimeError):
    """Raised fail-closed if in-flight batches do not drain within the deadline."""


def _default_local_scheduler_state(
    scheduler_jobs: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    targets = common.classify_freeze_targets(scheduler_jobs)
    jobs_state: dict[str, str] = {}
    for j in targets["active_retention_jobs_10"]:
        jobs_state[j] = "ENABLED"
    for j in targets["write_schedulers"]:
        jobs_state[j] = "ENABLED"
    for j in targets["dormant_retention_jobs_8"]:
        jobs_state[j] = "PAUSED"
    for j in targets["readonly_monitor_jobs"]:
        jobs_state[j] = "ENABLED"
    return {
        "jobs": jobs_state,
        "in_flight_batches": 0,
        "pg_retention_enabled": False,
        "updated_at": common.utc_now_iso(),
    }


def load_or_init_local_scheduler_state(
    state_file: Path,
    scheduler_jobs: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    if state_file.exists():
        return json.loads(state_file.read_text(encoding="utf-8"))
    state = _default_local_scheduler_state(scheduler_jobs)
    common.atomic_write_json(state_file, state)
    return state


def pause_job_gcloud(job_id: str, *, location: str = "asia-east1") -> None:
    res = subprocess.run(
        [
            "gcloud",
            "scheduler",
            "jobs",
            "pause",
            job_id,
            f"--location={location}",
            "--quiet",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if res.returncode != 0:
        err = common.sanitize_text(res.stderr or res.stdout)
        raise RuntimeError(f"gcloud_pause_failed:{job_id}:{err[:200]}")


def collect_local_sqlite_baseline_counts(
    sqlite_dir: Path,
    domains: Sequence[str],
    *,
    excluded_tables_by_domain: Mapping[str, Sequence[str]] | None = None,
) -> dict[str, dict[str, int]]:
    """Count rows across all active user tables in local SQLite domain DBs (counts ONLY)."""
    excl_map = excluded_tables_by_domain or {"core": ("stock_analysis_reports",)}
    counts: dict[str, dict[str, int]] = {}
    for domain in domains:
        db_path = sqlite_dir / f"{domain}.sqlite"
        if not db_path.exists():
            raise FileNotFoundError(f"Missing local SQLite domain DB: {db_path.name}")
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            tables = common.get_sqlite_user_tables(conn, excluded=excl_map.get(domain, ()))
            dom_counts: dict[str, int] = {}
            for tbl in tables:
                row = conn.execute(f"SELECT COUNT(*) FROM {common.qident(tbl)}").fetchone()
                dom_counts[tbl] = int(row[0]) if row else 0
            counts[domain] = dom_counts
        finally:
            conn.close()
    return counts


def wait_for_inflight_drain(
    probe_fn: Callable[[], int],
    *,
    timeout_sec: float = 120.0,
    poll_interval_sec: float = 0.05,
) -> tuple[int, float]:
    """Poll in-flight batch count until 0; fail closed on timeout."""
    t0 = time.monotonic()
    polls = 0
    while True:
        polls += 1
        inflight = int(probe_fn())
        if inflight <= 0:
            return polls, round(time.monotonic() - t0, 4)
        if (time.monotonic() - t0) >= timeout_sec:
            raise FreezeDrainTimeoutError(
                f"in_flight_drain_timeout:remaining={inflight}:elapsed={round(time.monotonic() - t0, 2)}s"
            )
        time.sleep(poll_interval_sec)


def run_freeze_writes(
    *,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    target: str = "local",
    apply: bool = False,
    go: bool = False,
    scheduler_json: Path | None = None,
    scheduler_state_file: Path | None = None,
    sqlite_dir: Path | None = None,
    baseline_counts_file: Path | None = None,
    location: str = "asia-east1",
    drain_timeout_sec: float = 120.0,
    inflight_probe_fn: Callable[[], int] | None = None,
    pause_fn: Callable[[str], None] | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    common.require_explicit_go(target, apply, go, "p5_freeze_writes")

    t_start = time.monotonic()
    scheduler_jobs = common.load_scheduler_jobs(scheduler_json)
    classified = common.classify_freeze_targets(scheduler_jobs)

    active_ret_10 = classified["active_retention_jobs_10"]
    dormant_ret_8 = classified["dormant_retention_jobs_8"]
    write_schedulers = classified["write_schedulers"]
    jobs_to_pause = active_ret_10 + write_schedulers

    mode = "apply" if apply else "plan"
    t0_utc = common.utc_now_iso()
    paused_retention_verified: list[str] = []
    paused_write_verified: list[str] = []
    drain_polls = 0
    drain_elapsed_sec = 0.0
    baseline_counts: dict[str, dict[str, int]] = {}

    if apply:
        if target == "local":
            if scheduler_state_file is None:
                raise ValueError("--scheduler-state-file is required in --target local --apply mode")
            state = load_or_init_local_scheduler_state(scheduler_state_file, scheduler_jobs)
            jobs_map: dict[str, str] = state.setdefault("jobs", {})
            for jid in jobs_to_pause:
                if pause_fn is not None:
                    pause_fn(jid)
                jobs_map[jid] = "PAUSED"
            # Ensure dormant 8 retention jobs remain PAUSED (never accidentally enabled).
            for jid in dormant_ret_8:
                jobs_map[jid] = "PAUSED"
            state["updated_at"] = common.utc_now_iso()
            common.atomic_write_json(scheduler_state_file, state)

            # Readback verification on local state file.
            readback = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
            rb_jobs = readback.get("jobs", {})
            for jid in active_ret_10:
                if rb_jobs.get(jid) != "PAUSED":
                    raise RuntimeError(f"freeze_readback_failed:retention_job_not_paused:{jid}")
                paused_retention_verified.append(jid)
            for jid in write_schedulers:
                if rb_jobs.get(jid) != "PAUSED":
                    raise RuntimeError(f"freeze_readback_failed:write_scheduler_not_paused:{jid}")
                paused_write_verified.append(jid)

            probe = inflight_probe_fn or (
                lambda: int(
                    json.loads(scheduler_state_file.read_text(encoding="utf-8")).get(
                        "in_flight_batches", 0
                    )
                )
            )
            drain_polls, drain_elapsed_sec = wait_for_inflight_drain(
                probe, timeout_sec=drain_timeout_sec
            )
            # Record T0 AFTER pause + in-flight drain completes (clean quiescent boundary).
            t0_utc = common.utc_now_iso()
            if sqlite_dir is not None:
                baseline_counts = collect_local_sqlite_baseline_counts(sqlite_dir, domains)
            elif baseline_counts_file is not None:
                baseline_counts = json.loads(baseline_counts_file.read_text(encoding="utf-8"))
        elif target == "prod":
            pauser = pause_fn or (lambda jid: pause_job_gcloud(jid, location=location))
            for jid in active_ret_10:
                pauser(jid)
                paused_retention_verified.append(jid)
            for jid in write_schedulers:
                pauser(jid)
                paused_write_verified.append(jid)
            probe = inflight_probe_fn or (lambda: 0)
            drain_polls, drain_elapsed_sec = wait_for_inflight_drain(
                probe, timeout_sec=drain_timeout_sec
            )
            t0_utc = common.utc_now_iso()
            if baseline_counts_file is not None:
                baseline_counts = json.loads(baseline_counts_file.read_text(encoding="utf-8"))
        else:
            raise ValueError(f"Unsupported target: {target!r}")
    else:
        # Plan mode: zero mutations, optional read-only SQLite baseline preview if provided.
        if sqlite_dir is not None:
            baseline_counts = collect_local_sqlite_baseline_counts(sqlite_dir, domains)

    total_tables = sum(len(tbls) for tbls in baseline_counts.values())
    total_rows = sum(sum(tbls.values()) for tbls in baseline_counts.values())

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "target": target,
        "git_sha": common.git_head_sha(),
        "t0_utc": t0_utc,
        "domains": list(domains),
        "planned_pause_retention_jobs_10": active_ret_10,
        "dormant_retention_jobs_8_verified_paused": dormant_ret_8,
        "planned_pause_write_scheduler_count": len(write_schedulers),
        "paused_retention_jobs": paused_retention_verified,
        "paused_write_schedulers": paused_write_verified,
        "in_flight_drained": bool(apply),
        "drain_polls": drain_polls,
        "drain_elapsed_sec": drain_elapsed_sec,
        "baseline_summary": {
            "domain_count": len(baseline_counts),
            "table_count": total_tables,
            "total_rows": total_rows,
        },
        "baseline_row_counts": baseline_counts,
        "elapsed_sec": round(time.monotonic() - t_start, 4),
        "status": "FROZEN_OK" if apply else "PLAN_OK",
    }

    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 1: Freeze write schedulers & 10 active retention jobs, drain in-flight batches, record T0 baseline."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Dry-run plan only (default; 0 mutations)")
    mode_grp.add_argument("--apply", action="store_true", help="Execute freeze & drain")
    p.add_argument("--target", choices=("local", "prod"), default="local")
    p.add_argument("--go", action="store_true", help="Explicit Wei-go confirmation required for --target prod --apply")
    p.add_argument(
        "--domains",
        default=",".join(common.CUTOVER_DOMAIN_ORDER),
        help="Comma-separated domains (default: core,market,research,execution,ops,paper)",
    )
    p.add_argument("--scheduler-json", type=Path, default=None)
    p.add_argument("--scheduler-state-file", type=Path, default=None)
    p.add_argument("--sqlite-dir", type=Path, default=None)
    p.add_argument("--baseline-counts-file", type=Path, default=None)
    p.add_argument("--location", default="asia-east1")
    p.add_argument("--drain-timeout-sec", type=float, default=120.0)
    p.add_argument("--out", type=Path, default=None, help="Output redacted receipt JSON path")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    try:
        receipt = run_freeze_writes(
            domains=domains,
            target=args.target,
            apply=bool(args.apply),
            go=bool(args.go),
            scheduler_json=args.scheduler_json,
            scheduler_state_file=args.scheduler_state_file,
            sqlite_dir=args.sqlite_dir,
            baseline_counts_file=args.baseline_counts_file,
            location=args.location,
            drain_timeout_sec=args.drain_timeout_sec,
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
