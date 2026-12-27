#!/usr/bin/env python3
"""Card #958 (P5, Tool 3): Pre-Cutover Go / No-Go Gate Verifier.

Enforces ALL SPEC §8 #7 & 母 SPEC "不切的條件" no-go gates (fail-closed; exit 0 ONLY on GO,
exit 2 on NO_GO listing every exact failing gate):
  1. table_parity: Per-table row counts + canonical content checksums (0 diffs D1 vs PG)
  2. db_routing_scope_missing: Exact 0
  3. registry_missing: Per-domain PG SQL registry missing == 0
  4. w5_e2e_parity_3day: >= 3 distinct trading days AND unexplained_diffs == 0
  5. rollback_drill_receipt: Present, PASS, reconciliation_diff_count == 0, AND < 1800s (30 min)
  6. prior_trading_day_clean: Prior trading day prod pipeline failures == 0
  7. premarket_latency_budget: Pre-market PG projected finish <= 08:45 TW deadline
  8. db_routing_strict_readback: `db:routing:strict` readback verified
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as ddl_builder  # noqa: E402
import load_pg_domain as pg_loader  # noqa: E402
import p5_common as common  # noqa: E402
import schema_logical  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover - offline CI without psycopg
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-verify-cutover-v1"
PREMARKET_DEADLINE_HHMM = "08:45"


def _parse_hhmm_minutes(hhmm: str) -> int:
    parts = str(hhmm or "").strip().split(":")
    if len(parts) != 2 or not (parts[0].isdigit() and parts[1].isdigit()):
        raise ValueError(f"Invalid HH:MM time: {hhmm!r}")
    h, m = int(parts[0]), int(parts[1])
    if not (0 <= h <= 23 and 0 <= m <= 59):
        raise ValueError(f"Out-of-range HH:MM time: {hhmm!r}")
    return h * 60 + m


def check_live_table_parity(
    *,
    domains: Sequence[str],
    sqlite_dir: Path,
    pg_dsn: str,
    rev: str = "HEAD",
) -> dict[str, Any]:
    if psycopg is None:
        raise RuntimeError("psycopg is required for live table parity check")
    pg_loader.assert_safe_test_dsn(pg_dsn)
    exclusions = ddl_builder.load_exclusions()

    total_tables = 0
    total_rows = 0
    diffs: list[dict[str, Any]] = []
    per_domain: dict[str, dict[str, int]] = {}

    with psycopg.connect(pg_dsn) as p_conn:
        with p_conn.cursor() as cur:
            for domain in domains:
                logical = schema_logical.extract_logical_from_repo(domain, rev=rev)
                sqlite_path = sqlite_dir / f"{domain}.sqlite"
                if not sqlite_path.exists():
                    diffs.append({"domain": domain, "table": "*", "reason": "sqlite_db_missing"})
                    continue
                s_conn = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
                dom_tables = 0
                dom_rows = 0
                try:
                    for tmeta in logical.get("tables", []):
                        tname = str(tmeta["name"])
                        if ddl_builder.is_excluded_table(domain, tname, exclusions):
                            continue
                        cols = [str(c["name"]) for c in tmeta["columns"]]
                        s_cnt, s_sha = common.compute_sqlite_table_checksum(s_conn, tname, cols)
                        p_cnt, p_sha = common.compute_pg_table_checksum(cur, domain, tname, cols)
                        dom_tables += 1
                        dom_rows += s_cnt
                        total_tables += 1
                        total_rows += s_cnt
                        if s_cnt != p_cnt or s_sha != p_sha:
                            diffs.append(
                                {
                                    "domain": domain,
                                    "table": tname,
                                    "sqlite_rows": s_cnt,
                                    "pg_rows": p_cnt,
                                    "checksum_match": s_sha == p_sha,
                                    "financial_redacted": common.is_financial_table(tname),
                                }
                            )
                finally:
                    s_conn.close()
                per_domain[domain] = {"tables": dom_tables, "rows": dom_rows}

    return {
        "ok": len(diffs) == 0 and total_tables > 0,
        "total_tables": total_tables,
        "total_rows": total_rows,
        "diff_count": len(diffs),
        "diffs": diffs,
        "per_domain": per_domain,
    }


def evaluate_cutover_gates(
    *,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    evidence: Mapping[str, Any],
    sqlite_dir: Path | None = None,
    pg_dsn: str | None = None,
    rev: str = "HEAD",
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Evaluate all 8 mandatory cutover gates fail-closed and return GO or NO_GO report."""
    t0 = time.monotonic()
    target_domains = [d.strip().lower() for d in domains]
    gates: dict[str, dict[str, Any]] = {}
    failing_gates: list[str] = []

    def _record(gate_id: str, ok: bool, detail: dict[str, Any]) -> None:
        gates[gate_id] = {"ok": bool(ok), **detail}
        if not ok:
            failing_gates.append(gate_id)

    # Gate 1: Per-table row counts + canonical content checksums (0 diffs)
    if sqlite_dir is not None and pg_dsn:
        tp = check_live_table_parity(
            domains=target_domains, sqlite_dir=sqlite_dir, pg_dsn=pg_dsn, rev=rev
        )
        _record(
            "table_parity",
            tp["ok"],
            {
                "source": "live_sqlite_vs_pg16",
                "total_tables": tp["total_tables"],
                "total_rows": tp["total_rows"],
                "diff_count": tp["diff_count"],
                "diffs": tp["diffs"],
            },
        )
    else:
        tp_ev = evidence.get("table_parity")
        if not isinstance(tp_ev, Mapping):
            _record("table_parity", False, {"reason": "missing_table_parity_evidence"})
        else:
            diff_cnt = tp_ev.get("diff_count")
            checked_domains = set(tp_ev.get("domains") or ())
            missing_doms = [d for d in target_domains if d not in checked_domains]
            ok = (
                isinstance(diff_cnt, int)
                and diff_cnt == 0
                and bool(tp_ev.get("checksum_verified", False))
                and len(missing_doms) == 0
            )
            _record(
                "table_parity",
                ok,
                {
                    "source": "evidence_json",
                    "diff_count": diff_cnt,
                    "checksum_verified": bool(tp_ev.get("checksum_verified", False)),
                    "missing_domains": missing_doms,
                },
            )

    # Gate 2: db_routing_scope_missing == 0
    scope_missing = evidence.get("db_routing_scope_missing")
    scope_ok = isinstance(scope_missing, int) and not isinstance(scope_missing, bool) and scope_missing == 0
    _record(
        "db_routing_scope_missing",
        scope_ok,
        {
            "value": scope_missing,
            "required": 0,
            "reason": "ok" if scope_ok else "missing_or_nonzero_db_routing_scope_missing",
        },
    )

    # Gate 3: Per-domain SQL registry missing == 0
    reg_ev = evidence.get("registry_missing_by_domain")
    if not isinstance(reg_ev, Mapping):
        _record("registry_missing", False, {"reason": "missing_registry_evidence"})
    else:
        bad_reg: dict[str, Any] = {}
        for d in target_domains:
            v = reg_ev.get(d)
            if not (isinstance(v, int) and not isinstance(v, bool) and v == 0):
                bad_reg[d] = v
        _record(
            "registry_missing",
            len(bad_reg) == 0,
            {
                "failing_domains": bad_reg,
                "checked_domains": target_domains,
            },
        )

    # Gate 4: 3-day W5 E2E parity receipt clean (unexplained_diffs == 0, >= 3 trading days)
    w5 = evidence.get("w5_e2e_parity_3day")
    if not isinstance(w5, Mapping):
        _record("w5_e2e_parity_3day", False, {"reason": "missing_w5_3day_parity_receipt"})
    else:
        days = list(w5.get("trading_days") or ())
        distinct_days = sorted({str(x).strip() for x in days if str(x).strip()})
        unexplained = w5.get("unexplained_diffs")
        dom_diffs = w5.get("unexplained_diffs_by_domain") or {}
        bad_w5_doms = {
            d: dom_diffs.get(d)
            for d in target_domains
            if isinstance(dom_diffs, Mapping)
            and d in dom_diffs
            and (not isinstance(dom_diffs[d], int) or dom_diffs[d] != 0)
        }
        w5_ok = (
            len(distinct_days) >= 3
            and isinstance(unexplained, int)
            and not isinstance(unexplained, bool)
            and unexplained == 0
            and len(bad_w5_doms) == 0
        )
        _record(
            "w5_e2e_parity_3day",
            w5_ok,
            {
                "distinct_trading_day_count": len(distinct_days),
                "trading_days": distinct_days,
                "unexplained_diffs": unexplained,
                "failing_domains": bad_w5_doms,
            },
        )

    # Gate 5: Rollback drill receipt present, PASS, reconciliation diff == 0, and < 30 min (1800s)
    rb = evidence.get("rollback_drill_receipt")
    if not isinstance(rb, Mapping):
        _record("rollback_drill_receipt", False, {"reason": "missing_rollback_drill_receipt"})
    else:
        rb_status = str(rb.get("status") or "").upper()
        rb_elapsed = rb.get("rollback_wall_clock_sec")
        if rb_elapsed is None:
            rb_elapsed = rb.get("elapsed_sec")
        rb_reconcile_diff = rb.get("reconciliation_diff_count")
        rb_ok = (
            rb_status in ("PASS", "ROLLBACK_OK")
            and isinstance(rb_elapsed, (int, float))
            and not isinstance(rb_elapsed, bool)
            and 0.0 <= float(rb_elapsed) < common.ROLLBACK_SLA_MAX_SECONDS
            and isinstance(rb_reconcile_diff, int)
            and rb_reconcile_diff == 0
        )
        _record(
            "rollback_drill_receipt",
            rb_ok,
            {
                "status": rb_status,
                "rollback_wall_clock_sec": rb_elapsed,
                "sla_max_sec": common.ROLLBACK_SLA_MAX_SECONDS,
                "reconciliation_diff_count": rb_reconcile_diff,
            },
        )

    # Gate 6: Prior trading day clean (0 failures)
    prior = evidence.get("prior_trading_day")
    if not isinstance(prior, Mapping):
        _record("prior_trading_day_clean", False, {"reason": "missing_prior_trading_day_receipt"})
    else:
        failures = prior.get("failures")
        trading_date = str(prior.get("trading_date") or "").strip()
        prior_ok = (
            bool(trading_date)
            and isinstance(failures, int)
            and not isinstance(failures, bool)
            and failures == 0
        )
        _record(
            "prior_trading_day_clean",
            prior_ok,
            {
                "trading_date": trading_date,
                "failures": failures,
            },
        )

    # Gate 7: Pre-market PG latency within 08:45 TW deadline budget
    pm = evidence.get("premarket_latency")
    if not isinstance(pm, Mapping):
        _record("premarket_latency_budget", False, {"reason": "missing_premarket_latency_evidence"})
    else:
        proj_tw = str(pm.get("projected_finish_tw") or "").strip()
        deadline_tw = str(pm.get("deadline_tw") or PREMARKET_DEADLINE_HHMM).strip()
        deadline_met_flag = bool(pm.get("deadline_met", False))
        try:
            proj_min = _parse_hhmm_minutes(proj_tw)
            limit_min = _parse_hhmm_minutes(PREMARKET_DEADLINE_HHMM)
            time_ok = proj_min <= limit_min
        except Exception:
            time_ok = False
        pm_ok = deadline_met_flag and time_ok and deadline_tw == PREMARKET_DEADLINE_HHMM
        _record(
            "premarket_latency_budget",
            pm_ok,
            {
                "projected_finish_tw": proj_tw,
                "deadline_tw": PREMARKET_DEADLINE_HHMM,
                "deadline_met": deadline_met_flag,
            },
        )

    # Gate 8: db:routing:strict readback check
    strict_ev = evidence.get("db_routing_strict_readback")
    if not isinstance(strict_ev, Mapping):
        _record("db_routing_strict_readback", False, {"reason": "missing_strict_readback"})
    else:
        strict_ok = bool(strict_ev.get("readback_ok") is True and strict_ev.get("strict_value") in (True, "true"))
        _record(
            "db_routing_strict_readback",
            strict_ok,
            {
                "readback_ok": bool(strict_ev.get("readback_ok", False)),
                "strict_value": strict_ev.get("strict_value"),
            },
        )

    verdict = "GO" if len(failing_gates) == 0 else "NO_GO"
    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "evaluated_at_utc": common.utc_now_iso(),
        "git_sha": common.git_head_sha(),
        "domains": target_domains,
        "verdict": verdict,
        "failing_gate_count": len(failing_gates),
        "failing_gates": failing_gates,
        "gates": gates,
        "elapsed_sec": round(time.monotonic() - t0, 4),
    }
    common.assert_receipt_clean(report)
    if out_path is not None:
        common.atomic_write_json(out_path, report)
    return report


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 3: Pre-cutover Go/No-Go verifier enforcing all SPEC §8 #7 &母 SPEC no-go gates."
    )
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--evidence-json", type=Path, required=True, help="JSON bundle of pre-cutover gate evidence")
    p.add_argument("--sqlite-dir", type=Path, default=None, help="Optional live local SQLite dir for Gate 1")
    p.add_argument("--pg-dsn", default=None, help="Optional local PG16 DSN for Gate 1 (or CLOUDSQL_TEST_PG_DSN)")
    p.add_argument("--rev", default="HEAD")
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    pg_dsn = args.pg_dsn or (os.environ.get("CLOUDSQL_TEST_PG_DSN") if args.sqlite_dir else None)
    try:
        evidence = json.loads(args.evidence_json.read_text(encoding="utf-8"))
        report = evaluate_cutover_gates(
            domains=domains,
            evidence=evidence,
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            rev=args.rev,
            out_path=args.out,
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["verdict"] == "GO" else 2
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
