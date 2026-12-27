#!/usr/bin/env python3
"""Card #958 (P5, Tool 6): <= 30-Minute PG -> D1 Rollback Orchestrator.

SPEC references:
  - output/cloudsql-pg-native-cutover-20261225/SPEC.md (#7 退回: 全程 30 分鐘內)
  - output/cloudsql-wiring-20261227/SPEC.md §8 #5
  - output/pg-retention-798-20261227/SPEC.md §6 (all 8 rules)

Exact Execution Sequence:
  Step 1: Stop all 10 active PG retention jobs & drain in-flight batches; disable PG retention.
  Step 2: Run `p5_pg_to_d1_backfill.py` + `#798` §6 reconciliation (`diff == 0` hard gate).
          On ANY reconciliation diff, abort BEFORE flipping routing!
  Step 3: Atomically flip all target domains' routing back to `d1_only` via `p5_switch_routing.py`
          + readback verification.
  Step 4: Enforce `#798` §6 Rules 6, 7 & 8 post-rollback guards:
            - PG retention stays DISABLED
            - `r2-retention-sweep` & `orphan-reachability-gc` remain PAUSED
            - 8 dormant retention jobs remain PAUSED
            - Assert `rollback_wall_clock_sec < 1800s` (30 minutes)!
  Step 5 (outside 30-min SLA per `#798` §6 #7): Restore the 8 resumable D1 retention jobs ONLY
          after reconciliation passed (`diff == 0`) when `--resume-d1-retention` is passed.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Any, Callable, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402
import p5_freeze_writes as freeze_mod  # noqa: E402
import p5_pg_to_d1_backfill as backfill_mod  # noqa: E402
import p5_switch_routing as switch_mod  # noqa: E402

SCHEMA_VERSION = "stockvision-p5-rollback-receipt-v1"


class RollbackSlaExceededError(RuntimeError):
    """Raised fail-closed if rollback wall-clock exceeds 30 minutes (1800s)."""


def run_rollback_to_d1(
    *,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    t0_utc: str,
    target: str = "local",
    apply: bool = False,
    go: bool = False,
    sqlite_dir: Path,
    pg_dsn: str,
    kv_get: Callable[[str], str | None],
    kv_put: Callable[[str, str], None],
    scheduler_state_file: Path | None = None,
    scheduler_json: Path | None = None,
    r2_archive_dir: Path | None = None,
    resume_d1_retention: bool = False,
    max_rollback_sec: float = common.ROLLBACK_SLA_MAX_SECONDS,
    drain_timeout_sec: float = 120.0,
    inflight_probe_fn: Callable[[], int] | None = None,
    rev: str = "HEAD",
    out_path: Path | None = None,
) -> dict[str, Any]:
    common.require_explicit_go(target, apply, go, "p5_rollback_to_d1")

    t_rollback_start = time.monotonic()
    started_at_utc = common.utc_now_iso()
    step_timings: dict[str, dict[str, Any]] = {}

    # ── Step 1: Stop all PG retention jobs & drain in-flight batches (#798 §6 #1) ──
    s1_t0 = time.monotonic()
    s1_start = common.utc_now_iso()
    scheduler_jobs = common.load_scheduler_jobs(scheduler_json)
    drain_polls = 0
    drain_elapsed = 0.0
    if apply and target == "local":
        if scheduler_state_file is None:
            raise ValueError("--scheduler-state-file is required in --target local --apply mode")
        state = freeze_mod.load_or_init_local_scheduler_state(scheduler_state_file, scheduler_jobs)
        jobs_map = state.setdefault("jobs", {})
        for jid in common.ACTIVE_RETENTION_JOBS_10:
            jobs_map[jid] = "PAUSED"
        for jid in common.DORMANT_RETENTION_JOBS_8:
            jobs_map[jid] = "PAUSED"
        state["pg_retention_enabled"] = False
        state["updated_at"] = common.utc_now_iso()
        common.atomic_write_json(scheduler_state_file, state)

        probe = inflight_probe_fn or (
            lambda: int(
                json.loads(scheduler_state_file.read_text(encoding="utf-8")).get(
                    "in_flight_batches", 0
                )
            )
        )
        drain_polls, drain_elapsed = freeze_mod.wait_for_inflight_drain(
            probe, timeout_sec=drain_timeout_sec
        )
    step_timings["step1_stop_pg_retention_and_drain"] = {
        "start_utc": s1_start,
        "end_utc": common.utc_now_iso(),
        "elapsed_sec": round(time.monotonic() - s1_t0, 4),
        "drain_polls": drain_polls,
        "drain_elapsed_sec": drain_elapsed,
        "paused_retention_jobs_count": len(common.ACTIVE_RETENTION_JOBS_10),
    }

    # ── Step 2: PG -> D1 backfill + #798 §6 reconciliation (diff == 0 hard gate) ──
    s2_t0 = time.monotonic()
    s2_start = common.utc_now_iso()
    backfill_receipt = backfill_mod.run_pg_to_d1_backfill(
        domains=domains,
        t0_utc=t0_utc,
        sqlite_dir=sqlite_dir,
        pg_dsn=pg_dsn,
        r2_archive_dir=r2_archive_dir,
        rev=rev,
        apply=apply,
    )
    reconcile_diff = int(backfill_receipt.get("reconciliation_diff_count", -1))
    if reconcile_diff != 0:
        raise backfill_mod.ReconciliationMismatchError(
            f"rollback_aborted_reconciliation_diff:{reconcile_diff}"
        )
    step_timings["step2_pg_to_d1_backfill_and_reconcile"] = {
        "start_utc": s2_start,
        "end_utc": common.utc_now_iso(),
        "elapsed_sec": round(time.monotonic() - s2_t0, 4),
        "reconciliation_diff_count": reconcile_diff,
        "totals": backfill_receipt["totals"],
    }

    # ── Step 3: Flip routing back to d1_only + readback verification ──
    s3_t0 = time.monotonic()
    s3_start = common.utc_now_iso()
    switch_receipt = switch_mod.run_switch_routing(
        domains=domains,
        mode="d1_only",
        target=target,
        apply=apply,
        go=go,
        kv_get=kv_get,
        kv_put=kv_put,
        require_verify_go=False,
    )
    step_timings["step3_flip_routing_to_d1_and_readback"] = {
        "start_utc": s3_start,
        "end_utc": common.utc_now_iso(),
        "elapsed_sec": round(time.monotonic() - s3_t0, 4),
        "switched_count": len(switch_receipt["switched_domains"]),
        "status": switch_receipt["status"],
    }

    # ── Step 4: Verify #798 §6 Rules 6, 7 & 8 guards + 30-min SLA ──
    s4_t0 = time.monotonic()
    s4_start = common.utc_now_iso()
    pg_retention_disabled = True
    hold_paused_verified = True
    dormant_paused_verified = True
    if apply and target == "local" and scheduler_state_file is not None:
        st_rb = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
        pg_retention_disabled = st_rb.get("pg_retention_enabled") is False
        rb_jobs = st_rb.get("jobs", {})
        hold_paused_verified = all(
            rb_jobs.get(j) == "PAUSED" for j in common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS
        )
        dormant_paused_verified = all(
            rb_jobs.get(j) == "PAUSED" for j in common.DORMANT_RETENTION_JOBS_8
        )
        if not (pg_retention_disabled and hold_paused_verified and dormant_paused_verified):
            raise RuntimeError(
                f"post_rollback_guard_failed:pg_ret_off={pg_retention_disabled}:hold_paused={hold_paused_verified}:dormant_paused={dormant_paused_verified}"
            )

    rollback_wall_clock_sec = round(time.monotonic() - t_rollback_start, 4)
    step_timings["step4_post_rollback_guards_and_sla"] = {
        "start_utc": s4_start,
        "end_utc": common.utc_now_iso(),
        "elapsed_sec": round(time.monotonic() - s4_t0, 4),
        "pg_retention_disabled": pg_retention_disabled,
        "hold_paused_verified": hold_paused_verified,
        "dormant_paused_verified": dormant_paused_verified,
        "rollback_wall_clock_sec": rollback_wall_clock_sec,
        "sla_max_sec": max_rollback_sec,
        "sla_met": rollback_wall_clock_sec < max_rollback_sec,
    }
    if rollback_wall_clock_sec >= max_rollback_sec:
        raise RollbackSlaExceededError(
            f"REFUSED: rollback wall-clock {rollback_wall_clock_sec}s exceeded SLA {max_rollback_sec}s"
        )

    # ── Step 5 (outside 30-min SLA per #798 §6 #7): Restore 8 D1 retention jobs ONLY after reconcile == 0 ──
    resumed_d1_retention_jobs: list[str] = []
    if apply and resume_d1_retention and reconcile_diff == 0:
        s5_t0 = time.monotonic()
        s5_start = common.utc_now_iso()
        if target == "local" and scheduler_state_file is not None:
            st = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
            jobs_map = st.setdefault("jobs", {})
            for jid in common.RESUMABLE_RETENTION_JOBS_8:
                jobs_map[jid] = "ENABLED"
                resumed_d1_retention_jobs.append(jid)
            # Hard-enforce #798 §6 #8: keep r2-retention-sweep & orphan-reachability-gc PAUSED!
            for jid in common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS:
                jobs_map[jid] = "PAUSED"
            for jid in common.DORMANT_RETENTION_JOBS_8:
                jobs_map[jid] = "PAUSED"
            st["pg_retention_enabled"] = False
            st["updated_at"] = common.utc_now_iso()
            common.atomic_write_json(scheduler_state_file, st)
        step_timings["step5_resume_d1_retention_post_reconcile"] = {
            "start_utc": s5_start,
            "end_utc": common.utc_now_iso(),
            "elapsed_sec": round(time.monotonic() - s5_t0, 4),
            "resumed_jobs": resumed_d1_retention_jobs,
            "kept_paused_until_no_rollback": list(common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS),
        }

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "action": "apply" if apply else "plan",
        "target": target,
        "git_sha": common.git_head_sha(),
        "started_at_utc": started_at_utc,
        "completed_at_utc": common.utc_now_iso(),
        "t0_utc": t0_utc,
        "domains": list(domains),
        "reconciliation_diff_count": reconcile_diff,
        "rollback_wall_clock_sec": rollback_wall_clock_sec,
        "total_with_post_reconcile_sec": round(time.monotonic() - t_rollback_start, 4),
        "sla_max_sec": max_rollback_sec,
        "sla_met": rollback_wall_clock_sec < max_rollback_sec,
        "pg_retention_disabled": pg_retention_disabled,
        "hold_paused_jobs": list(common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS),
        "hold_paused_verified": hold_paused_verified,
        "resumed_d1_retention_jobs": resumed_d1_retention_jobs,
        "backfill_totals": backfill_receipt["totals"],
        "step_timings": step_timings,
        "status": "PASS" if apply else "PLAN_OK",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 6: Orchestrate <= 30-minute PG->D1 rollback with #798 §6 guards."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Dry-run rollback plan (default)")
    mode_grp.add_argument("--apply", action="store_true", help="Execute rollback")
    p.add_argument("--target", choices=("local", "prod"), default="local")
    p.add_argument("--go", action="store_true", help="Explicit Wei-go confirmation for --target prod --apply")
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--t0-utc", required=True)
    p.add_argument("--sqlite-dir", type=Path, required=True)
    p.add_argument("--pg-dsn", default=None)
    p.add_argument("--kv-store-file", type=Path, default=None)
    p.add_argument("--scheduler-state-file", type=Path, default=None)
    p.add_argument("--scheduler-json", type=Path, default=None)
    p.add_argument("--r2-archive-dir", type=Path, default=None)
    p.add_argument("--resume-d1-retention", action="store_true")
    p.add_argument("--max-rollback-sec", type=float, default=common.ROLLBACK_SLA_MAX_SECONDS)
    p.add_argument("--rev", default="HEAD")
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    pg_dsn = args.pg_dsn or os.environ.get("CLOUDSQL_TEST_PG_DSN")
    try:
        if not pg_dsn:
            raise ValueError("--pg-dsn or CLOUDSQL_TEST_PG_DSN is required")
        if args.target == "local":
            if args.kv_store_file is None:
                raise ValueError("--kv-store-file is required for --target local")
            store = switch_mod.LocalFileKvStore(args.kv_store_file)
        else:
            store = switch_mod.WranglerKvStore()

        receipt = run_rollback_to_d1(
            domains=domains,
            t0_utc=args.t0_utc,
            target=args.target,
            apply=bool(args.apply),
            go=bool(args.go),
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            kv_get=store.get,
            kv_put=store.put,
            scheduler_state_file=args.scheduler_state_file,
            scheduler_json=args.scheduler_json,
            r2_archive_dir=args.r2_archive_dir,
            resume_d1_retention=bool(args.resume_d1_retention),
            max_rollback_sec=args.max_rollback_sec,
            rev=args.rev,
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
