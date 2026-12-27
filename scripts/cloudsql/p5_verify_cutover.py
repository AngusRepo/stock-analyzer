#!/usr/bin/env python3
"""Card #958 (P5, Tool 3): Raw-Receipt-Driven Pre-Cutover Go / No-Go Gate Verifier.

SPEC & Claude SA Decisions:
  - SA #11: Gate 8 (`db_routing_strict_precheck`) validates that `db:routing:strict` is
    ENABLEABLE before Phase 4 flips it (all 6 domain keys pre-created as `d1_only` + KV cache
    TTL elapsed + Controller `DB_ROUTING_STRICT=true` + Worker & Monitoring Hyperdrive bindings
    + W4 role grants + `pg_migrations` clean + `kv_routing_runtime_registry.json` valid).
    Phase 4 (`pg_native_routing_switch.py`) then enables `strict=true` and verifies readback.
  - SA #12: All 8 gates read raw receipts directly (`load_evidence_from_raw_receipts(...)` /
    `--receipts-dir` / explicit `--*-receipt` flags) — NEVER hand-filled JSON summaries!

Enforces ALL 8 mandatory gates fail-closed (exit 0 ONLY on GO, exit 2 on NO_GO):
  1. table_parity              : Raw `p5_export_import` receipt (or live SQLite vs PG16 parity) == 0 diffs
  2. db_routing_scope_missing  : Raw scope audit receipt == 0
  3. registry_missing          : Raw PG SQL registry receipt per-domain missing == 0
  4. w5_e2e_parity_3day        : Raw 3-day W5 E2E parity receipt (>= 3 recent weekdays, 0 unexplained diffs)
  5. rollback_drill_receipt    : Raw `p5_rollback_to_d1` apply receipt (PASS, diff == 0, < 1800s, realistic volume)
  6. prior_trading_day_clean   : Raw prior trading day pipeline receipt (recent weekday, 0 failures)
  7. premarket_latency_budget  : Raw pre-market latency receipt (projected finish <= 08:45 TW)
  8. db_routing_strict_precheck: Raw `preseed` strict-enableable receipt + Controller strict + Hyperdrive + grants + migrations
"""
from __future__ import annotations

import argparse
import datetime as dt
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

# Raw receipt schema versions (SA #12: tool reads raw receipts directly!)
EXPORT_IMPORT_SCHEMA_VERSION = "stockvision-p5-export-import-receipt-v1"
ROLLBACK_SCHEMA_VERSION = "stockvision-p5-rollback-receipt-v1"
STRICT_PRECHECK_SCHEMA_VERSION = "stockvision-p5-strict-precheck-v1"
SCOPE_AUDIT_SCHEMA_VERSION = "stockvision-p5-scope-audit-v1"
REGISTRY_AUDIT_SCHEMA_VERSION = "stockvision-p5-registry-audit-v1"
W5_PARITY_SCHEMA_VERSION = "stockvision-w5-e2e-parity-3day-v1"
PRIOR_DAY_SCHEMA_VERSION = "stockvision-p5-prior-day-health-v1"
PREMARKET_LATENCY_SCHEMA_VERSION = "stockvision-p5-premarket-latency-v1"
PREREQ_CHECKS_SCHEMA_VERSION = "stockvision-p5-infra-prereqs-v1"


def _parse_hhmm_minutes(hhmm: str) -> int:
    parts = str(hhmm or "").strip().split(":")
    if len(parts) != 2 or not (parts[0].isdigit() and parts[1].isdigit()):
        raise ValueError(f"Invalid HH:MM time: {hhmm!r}")
    h, m = int(parts[0]), int(parts[1])
    if not (0 <= h <= 23 and 0 <= m <= 59):
        raise ValueError(f"Out-of-range HH:MM time: {hhmm!r}")
    return h * 60 + m


def _is_int_zero(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value == 0


def _today_tw() -> dt.date:
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date()


def _past_weekday(raw: Any, max_age_days: int) -> dt.date | None:
    """Parse YYYY-MM-DD; None unless it is a recent past weekday (holidays are the operator's check)."""
    try:
        day = dt.date.fromisoformat(str(raw).strip())
    except ValueError:
        return None
    return day if day.weekday() < 5 and 0 <= (_today_tw() - day).days <= max_age_days else None


def load_evidence_from_raw_receipts(
    *,
    export_import_receipt_path: Path | None = None,
    scope_audit_receipt_path: Path | None = None,
    registry_receipt_path: Path | None = None,
    w5_parity_receipt_path: Path | None = None,
    rollback_drill_receipt_path: Path | None = None,
    prior_day_receipt_path: Path | None = None,
    premarket_latency_receipt_path: Path | None = None,
    strict_precheck_receipt_path: Path | None = None,
    infra_prereqs_receipt_path: Path | None = None,
) -> dict[str, Any]:
    """SA #12: Assemble gate evidence by reading each raw tool receipt directly from disk (never hand-filled)."""

    def _read_json(path: Path | None) -> Any:
        if path is None or not path.is_file():
            return None
        return json.loads(path.read_text(encoding="utf-8"))

    return {
        "raw_receipts_mode": True,
        "export_import_receipt": _read_json(export_import_receipt_path),
        "scope_audit_receipt": _read_json(scope_audit_receipt_path),
        "registry_receipt": _read_json(registry_receipt_path),
        "w5_e2e_parity_3day": _read_json(w5_parity_receipt_path),
        "rollback_drill_receipt": _read_json(rollback_drill_receipt_path),
        "prior_trading_day": _read_json(prior_day_receipt_path),
        "premarket_latency": _read_json(premarket_latency_receipt_path),
        "strict_precheck_receipt": _read_json(strict_precheck_receipt_path),
        "infra_prereqs_receipt": _read_json(infra_prereqs_receipt_path),
    }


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
    require_raw_receipts: bool = False,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Evaluate all 8 mandatory cutover gates fail-closed and return GO or NO_GO report."""
    t0 = time.monotonic()
    target_domains = [d.strip().lower() for d in domains]
    gates: dict[str, dict[str, Any]] = {}
    failing_gates: list[str] = []
    raw_mode = bool(require_raw_receipts or evidence.get("raw_receipts_mode") is True)

    def _record(gate_id: str, ok: bool, detail: dict[str, Any]) -> None:
        gates[gate_id] = {"ok": bool(ok), **detail}
        if not ok:
            failing_gates.append(gate_id)

    # Gate 1: Table parity — live SQLite vs PG16 OR raw p5_export_import receipt (SA #12)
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
    elif isinstance(evidence.get("export_import_receipt"), Mapping):
        ei = evidence["export_import_receipt"]
        timings = ei.get("domain_timings") if isinstance(ei.get("domain_timings"), list) else []
        by_dom = {str(t.get("domain")): t for t in timings if isinstance(t, Mapping)}
        missing_doms = [d for d in target_domains if d not in by_dom]
        bad_doms = [
            d
            for d in target_domains
            if d in by_dom
            and not (
                by_dom[d].get("verify_ok") is True
                and _is_int_zero(by_dom[d].get("catalog_diff_count"))
                and _is_int_zero(by_dom[d].get("data_mismatch_count"))
                and not (by_dom[d].get("sequences_behind") or [])
            )
        ]
        ok = (
            ei.get("schema_version") == EXPORT_IMPORT_SCHEMA_VERSION
            and ei.get("action") == "apply"
            and ei.get("status") == "EXPORT_IMPORT_OK"
            and ei.get("is_trial") is not True
            and not missing_doms
            and not bad_doms
            and isinstance(ei.get("working_set"), Mapping)
            and int(ei["working_set"].get("total_bytes") or 0) > 0
        )
        _record(
            "table_parity",
            ok,
            {
                "source": "raw_export_import_receipt",
                "status": ei.get("status"),
                "missing_domains": missing_doms,
                "failing_domains": bad_doms,
            },
        )
    else:
        tp_ev = evidence.get("table_parity")
        if raw_mode or not isinstance(tp_ev, Mapping):
            _record("table_parity", False, {"reason": "missing_raw_export_import_receipt"})
        else:
            diff_cnt = tp_ev.get("diff_count")
            checked_domains = set(tp_ev.get("domains") or ())
            missing_doms = [d for d in target_domains if d not in checked_domains]
            ok = (
                _is_int_zero(diff_cnt)
                and tp_ev.get("checksum_verified") is True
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

    # Gate 2: db_routing_scope_missing == 0 (raw receipt or scalar)
    scope_rec = evidence.get("scope_audit_receipt")
    if isinstance(scope_rec, Mapping):
        scope_missing = scope_rec.get("db_routing_scope_missing")
        scope_ok = (
            scope_rec.get("schema_version") == SCOPE_AUDIT_SCHEMA_VERSION
            and _is_int_zero(scope_missing)
        )
        _record(
            "db_routing_scope_missing",
            scope_ok,
            {"source": "raw_scope_audit_receipt", "value": scope_missing, "required": 0},
        )
    elif raw_mode:
        _record("db_routing_scope_missing", False, {"reason": "missing_raw_scope_audit_receipt"})
    else:
        scope_missing = evidence.get("db_routing_scope_missing")
        scope_ok = _is_int_zero(scope_missing)
        _record(
            "db_routing_scope_missing",
            scope_ok,
            {
                "source": "evidence_json",
                "value": scope_missing,
                "required": 0,
                "reason": "ok" if scope_ok else "missing_or_nonzero_db_routing_scope_missing",
            },
        )

    # Gate 3: Per-domain SQL registry missing == 0
    reg_rec = evidence.get("registry_receipt")
    if isinstance(reg_rec, Mapping):
        reg_map = reg_rec.get("registry_missing_by_domain")
        bad_reg: dict[str, Any] = {}
        if isinstance(reg_map, Mapping):
            for d in target_domains:
                v = reg_map.get(d)
                if not _is_int_zero(v):
                    bad_reg[d] = v
        else:
            bad_reg["*"] = "missing_map"
        ok = reg_rec.get("schema_version") == REGISTRY_AUDIT_SCHEMA_VERSION and len(bad_reg) == 0
        _record(
            "registry_missing",
            ok,
            {"source": "raw_registry_receipt", "failing_domains": bad_reg, "checked_domains": target_domains},
        )
    elif raw_mode:
        _record("registry_missing", False, {"reason": "missing_raw_registry_receipt"})
    else:
        reg_ev = evidence.get("registry_missing_by_domain")
        if not isinstance(reg_ev, Mapping):
            _record("registry_missing", False, {"reason": "missing_registry_evidence"})
        else:
            bad_reg = {}
            for d in target_domains:
                v = reg_ev.get(d)
                if not _is_int_zero(v):
                    bad_reg[d] = v
            _record(
                "registry_missing",
                len(bad_reg) == 0,
                {"source": "evidence_json", "failing_domains": bad_reg, "checked_domains": target_domains},
            )

    # Gate 4: 3-day W5 E2E parity receipt clean (unexplained_diffs == 0, >= 3 recent trading days)
    w5 = evidence.get("w5_e2e_parity_3day")
    if not isinstance(w5, Mapping):
        _record("w5_e2e_parity_3day", False, {"reason": "missing_w5_3day_parity_receipt"})
    else:
        schema_ok = (not raw_mode) or (w5.get("schema_version") == W5_PARITY_SCHEMA_VERSION)
        days = list(w5.get("trading_days") or ())
        distinct_days = sorted({d.isoformat() for d in (_past_weekday(x, 21) for x in days) if d})
        unexplained = w5.get("unexplained_diffs")
        dom_diffs = w5.get("unexplained_diffs_by_domain")
        if not isinstance(dom_diffs, Mapping):
            dom_diffs = {}
        bad_w5_doms = {
            d: dom_diffs.get(d)
            for d in target_domains
            if not _is_int_zero(dom_diffs.get(d))
        }
        w5_ok = (
            schema_ok
            and len(distinct_days) >= 3
            and _is_int_zero(unexplained)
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
        rb_missing_domains = [d for d in target_domains if d not in set(rb.get("domains") or ())]
        rb_reconcile_diff = rb.get("reconciliation_diff_count")
        # SA #4: If drill reports extrapolated_full_day_sec, that must ALSO be < 1800s!
        extrapolated = rb.get("extrapolated_full_day_sec")
        extrap_ok = True
        if extrapolated is not None:
            extrap_ok = (
                isinstance(extrapolated, (int, float))
                and not isinstance(extrapolated, bool)
                and 0.0 < float(extrapolated) < common.ROLLBACK_SLA_MAX_SECONDS
            )
        rb_ok = (
            rb.get("schema_version") == ROLLBACK_SCHEMA_VERSION
            and rb.get("action") == "apply"
            and not rb_missing_domains
            and rb_status == "PASS"
            and isinstance(rb_elapsed, (int, float))
            and not isinstance(rb_elapsed, bool)
            and 0.0 < float(rb_elapsed) < common.ROLLBACK_SLA_MAX_SECONDS
            and extrap_ok
            and _is_int_zero(rb_reconcile_diff)
        )
        _record(
            "rollback_drill_receipt",
            rb_ok,
            {
                "status": rb_status,
                "missing_domains": rb_missing_domains,
                "rollback_wall_clock_sec": rb_elapsed,
                "extrapolated_full_day_sec": extrapolated,
                "sla_max_sec": common.ROLLBACK_SLA_MAX_SECONDS,
                "reconciliation_diff_count": rb_reconcile_diff,
            },
        )

    # Gate 6: Prior trading day clean (0 failures)
    prior = evidence.get("prior_trading_day")
    if not isinstance(prior, Mapping):
        _record("prior_trading_day_clean", False, {"reason": "missing_prior_trading_day_receipt"})
    else:
        schema_ok = (not raw_mode) or (prior.get("schema_version") == PRIOR_DAY_SCHEMA_VERSION)
        failures = prior.get("failures")
        trading_date = str(prior.get("trading_date") or "").strip()
        prior_ok = (
            schema_ok
            and _past_weekday(trading_date, 14) is not None
            and _is_int_zero(failures)
        )
        _record(
            "prior_trading_day_clean",
            prior_ok,
            {"trading_date": trading_date, "failures": failures},
        )

    # Gate 7: Pre-market PG latency within 08:45 TW deadline budget
    pm = evidence.get("premarket_latency")
    if not isinstance(pm, Mapping):
        _record("premarket_latency_budget", False, {"reason": "missing_premarket_latency_evidence"})
    else:
        schema_ok = (not raw_mode) or (pm.get("schema_version") == PREMARKET_LATENCY_SCHEMA_VERSION)
        proj_tw = str(pm.get("projected_finish_tw") or "").strip()
        deadline_tw = str(pm.get("deadline_tw") or PREMARKET_DEADLINE_HHMM).strip()
        deadline_met_flag = pm.get("deadline_met") is True
        try:
            proj_min = _parse_hhmm_minutes(proj_tw)
            limit_min = _parse_hhmm_minutes(PREMARKET_DEADLINE_HHMM)
            time_ok = proj_min <= limit_min
        except Exception:
            time_ok = False
        pm_ok = schema_ok and deadline_met_flag and time_ok and deadline_tw == PREMARKET_DEADLINE_HHMM
        _record(
            "premarket_latency_budget",
            pm_ok,
            {
                "projected_finish_tw": proj_tw,
                "deadline_tw": PREMARKET_DEADLINE_HHMM,
                "deadline_met": deadline_met_flag,
            },
        )

    # Gate 8 (SA #11 + CR §3): `db:routing:strict` ENABLEABLE pre-check + infra prereqs
    # (role grants, Controller DB_ROUTING_STRICT=true, both Workers Hyperdrive bindings, PG migrations, runtime KV registry)
    strict_pre = evidence.get("strict_precheck_receipt") or evidence.get("db_routing_strict_precheck")
    infra_pre = evidence.get("infra_prereqs_receipt") or evidence.get("infra_prereqs")
    registry_valid = False
    try:
        common.load_kv_routing_runtime_registry()
        registry_valid = True
    except Exception:
        registry_valid = False

    if isinstance(strict_pre, Mapping):
        pre_domains = set(strict_pre.get("domains") or ())
        missing_pre_doms = [d for d in target_domains if d not in pre_domains]
        pre_schema_ok = (not raw_mode) or (strict_pre.get("schema_version") == STRICT_PRECHECK_SCHEMA_VERSION)
        pre_ok = (
            pre_schema_ok
            and strict_pre.get("all_domain_keys_present") is True
            and strict_pre.get("strict_enableable") is True
            and not missing_pre_doms
        )
        infra_missing: list[str] = []
        if isinstance(infra_pre, Mapping):
            if raw_mode and infra_pre.get("schema_version") != PREREQ_CHECKS_SCHEMA_VERSION:
                infra_missing.append("infra_prereqs_schema_version")
            for req_flag in (
                "role_grants_verified",
                "controller_strict_env_enabled",
                "main_worker_hyperdrive_bound",
                "monitoring_worker_hyperdrive_bound",
                "pg_migrations_clean",
            ):
                if infra_pre.get(req_flag) is not True:
                    infra_missing.append(req_flag)
        else:
            infra_missing.append("missing_infra_prereqs_receipt")
        gate8_ok = pre_ok and not infra_missing and registry_valid
        _record(
            "db_routing_strict_precheck",
            gate8_ok,
            {
                "source": "strict_precheck_and_infra_prereqs",
                "all_domain_keys_present": strict_pre.get("all_domain_keys_present") is True,
                "strict_enableable": strict_pre.get("strict_enableable") is True,
                "missing_domains": missing_pre_doms,
                "infra_prereq_failures": infra_missing,
                "kv_runtime_registry_valid": registry_valid,
            },
        )
    else:
        _record(
            "db_routing_strict_precheck",
            False,
            {
                "reason": "missing_strict_precheck_receipt",
                "kv_runtime_registry_valid": registry_valid,
            },
        )

    verdict = "GO" if len(failing_gates) == 0 else "NO_GO"
    report: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "evaluated_at_utc": common.utc_now_iso(),
        "git_sha": common.git_head_sha(),
        "domains": target_domains,
        "raw_receipts_mode": raw_mode,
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
        description="P5 Tool 3: Raw-receipt-driven pre-cutover Go/No-Go verifier enforcing all 8 gates (SA #11 & #12)."
    )
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--receipts-dir", type=Path, default=None, help="Directory of raw receipts (SA #12)")
    p.add_argument("--export-import-receipt", type=Path, default=None)
    p.add_argument("--scope-audit-receipt", type=Path, default=None)
    p.add_argument("--registry-receipt", type=Path, default=None)
    p.add_argument("--w5-parity-receipt", type=Path, default=None)
    p.add_argument("--rollback-drill-receipt", type=Path, default=None)
    p.add_argument("--prior-day-receipt", type=Path, default=None)
    p.add_argument("--premarket-latency-receipt", type=Path, default=None)
    p.add_argument("--strict-precheck-receipt", type=Path, default=None)
    p.add_argument("--infra-prereqs-receipt", type=Path, default=None)
    p.add_argument("--evidence-json", type=Path, default=None, help="Optional pre-assembled evidence JSON (testing only)")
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
        if args.receipts_dir is not None or any(
            x is not None
            for x in (
                args.export_import_receipt,
                args.scope_audit_receipt,
                args.registry_receipt,
                args.w5_parity_receipt,
                args.rollback_drill_receipt,
                args.prior_day_receipt,
                args.premarket_latency_receipt,
                args.strict_precheck_receipt,
                args.infra_prereqs_receipt,
            )
        ):
            rdir = args.receipts_dir
            evidence = load_evidence_from_raw_receipts(
                export_import_receipt_path=args.export_import_receipt or (rdir / "export_import_receipt.json" if rdir else None),
                scope_audit_receipt_path=args.scope_audit_receipt or (rdir / "scope_audit_receipt.json" if rdir else None),
                registry_receipt_path=args.registry_receipt or (rdir / "registry_receipt.json" if rdir else None),
                w5_parity_receipt_path=args.w5_parity_receipt or (rdir / "w5_parity_receipt.json" if rdir else None),
                rollback_drill_receipt_path=args.rollback_drill_receipt or (rdir / "rollback_drill_receipt.json" if rdir else None),
                prior_day_receipt_path=args.prior_day_receipt or (rdir / "prior_day_receipt.json" if rdir else None),
                premarket_latency_receipt_path=args.premarket_latency_receipt or (rdir / "premarket_latency_receipt.json" if rdir else None),
                strict_precheck_receipt_path=args.strict_precheck_receipt or (rdir / "strict_precheck_receipt.json" if rdir else None),
                infra_prereqs_receipt_path=args.infra_prereqs_receipt or (rdir / "infra_prereqs_receipt.json" if rdir else None),
            )
            require_raw = True
        elif args.evidence_json is not None:
            evidence = json.loads(args.evidence_json.read_text(encoding="utf-8"))
            require_raw = False
        else:
            raise ValueError("Provide --receipts-dir (or individual --*-receipt paths) or --evidence-json")

        report = evaluate_cutover_gates(
            domains=domains,
            evidence=evidence,
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            rev=args.rev,
            require_raw_receipts=require_raw,
            out_path=args.out,
        )
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["verdict"] == "GO" else 2
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
