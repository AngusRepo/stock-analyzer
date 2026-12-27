#!/usr/bin/env python3
"""Card #958 (P5, Tool 2): Fresh Schema Recapture, PG DDL Rebuild, 6-Domain Ordered
Export/Import/Verify, Working-Set Measurement & Maintenance Deny-Period Gate.

SPEC references:
  - output/cloudsql-wiring-20261227/SPEC.md §8 #1 (ops & paper schema recapture + build_pg_ddl.py;
    never reuse stale DDL that could overwrite Card #962 fixes)
  - output/cloudsql-wiring-20261227/SPEC.md §8 #2 (exact order: core -> market -> research ->
    execution -> ops -> paper; record per-domain export/import/verify start, end, elapsed)
  - output/cloudsql-wiring-20261227/SPEC.md §8 #6 (measure_working_set.py & Feb first-weekend deny period)
  - output/pg-retention-798-20261227/SPEC.md §9 (extend 1/9 12:00 TW maintenance deny period to 1/11)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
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
import maint_window_scan as maint_scan  # noqa: E402
import measure_working_set as working_set  # noqa: E402
import p5_common as common  # noqa: E402
import pg_catalog_diff as catalog_diff  # noqa: E402
import schema_logical  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover - offline CI without psycopg
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-export-import-receipt-v1"
JS_MAX_SAFE_INT = 9007199254740991


class DomainOrderError(ValueError):
    """Raised when requested multi-domain cutover order violates SPEC §8 #2."""


class MaintenanceDenyPeriodError(RuntimeError):
    """Raised fail-closed when required cutover/monthly-retrain maintenance deny dates are uncovered."""


def validate_cutover_domain_order(
    domains: Sequence[str],
    *,
    allow_custom_order: bool = False,
) -> list[str]:
    norm = [d.strip().lower() for d in domains if d.strip()]
    if not norm:
        raise ValueError("At least one domain is required")
    for d in norm:
        if d not in common.ALL_7_DOMAINS:
            raise ValueError(f"Unknown StockVision domain: {d!r}")
    if len(set(norm)) != len(norm):
        raise ValueError(f"Duplicate domains in request: {norm!r}")
    if not allow_custom_order:
        # Every domain in CUTOVER_DOMAIN_ORDER must preserve relative SPEC §8 #2 order.
        cutover_subset = [d for d in norm if d in common.CUTOVER_DOMAIN_ORDER]
        expected_subset = [d for d in common.CUTOVER_DOMAIN_ORDER if d in cutover_subset]
        if cutover_subset != expected_subset:
            raise DomainOrderError(
                f"SPEC §8 #2 domain order violation: got {cutover_subset!r}, expected {expected_subset!r}"
            )
    return norm


def recapture_schemas_and_rebuild_ddl(
    domains: Sequence[str],
    *,
    work_dir: Path,
    rev: str = "HEAD",
    repo_root: Path | None = None,
    exclusions_path: Path | None = None,
) -> dict[str, Any]:
    """SPEC §8 #1: Re-capture schemas (always including ops & paper) from current main
    and regenerate fresh PG DDL bundles via `build_pg_ddl.py`.
    """
    root = repo_root or common.REPO_ROOT
    exclusions = ddl_builder.load_exclusions(exclusions_path)
    logical_dir = work_dir / "logical_fresh"
    ddl_root = work_dir / "ddl_fresh"
    logical_dir.mkdir(parents=True, exist_ok=True)
    ddl_root.mkdir(parents=True, exist_ok=True)

    # Always ensure ops & paper are recaptured & regenerated per SPEC §8 #1.
    capture_list = list(domains)
    for mandatory in common.MANDATORY_RECAPTURE_DOMAINS:
        if mandatory not in capture_list:
            capture_list.append(mandatory)

    results: dict[str, Any] = {}
    for domain in capture_list:
        logical = schema_logical.extract_logical_from_repo(domain, rev=rev, repo_root=root)
        logical_path = logical_dir / f"{domain}.json"
        logical_text = json.dumps(logical, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
        logical_path.write_text(logical_text, encoding="utf-8")
        logical_sha = hashlib.sha256(logical_text.encode("utf-8")).hexdigest()

        bundle = ddl_builder.build_domain_ddl_bundle(logical, exclusions=exclusions)
        dom_ddl_dir = ddl_root / domain
        ddl_builder.write_domain_bundle(dom_ddl_dir, bundle)

        file_hashes = {
            fname: hashlib.sha256(sql_text.encode("utf-8")).hexdigest()
            for fname, sql_text in sorted(bundle.items())
        }
        results[domain] = {
            "logical_path": str(logical_path),
            "ddl_dir": str(dom_ddl_dir),
            "logical_sha256": f"sha256:{logical_sha}",
            "ddl_files_sha256": file_hashes,
            "table_count": len(logical.get("tables", [])),
            "rev": rev,
        }

    return {
        "regenerated_from_rev": rev,
        "git_sha": common.git_head_sha(root),
        "mandatory_recaptured_domains": list(common.MANDATORY_RECAPTURE_DOMAINS),
        "domains": results,
        "stale_ddl_reused": False,
    }


def _encode_sqlite_cell_for_jsonl(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, (bytes, bytearray, memoryview)):
        return pg_loader.HEX_BLOB_PREFIX + bytes(val).hex()
    if isinstance(val, int) and not isinstance(val, bool):
        if abs(val) > JS_MAX_SAFE_INT:
            return f"{pg_loader.BIGINT_PREFIX}{val}"
        return val
    if isinstance(val, float):
        if math.isinf(val):
            return pg_loader.POS_INF_SENTINEL if val > 0 else pg_loader.NEG_INF_SENTINEL
        return val
    return val


def export_local_sqlite_domain_to_jsonl(
    *,
    domain: str,
    sqlite_path: Path,
    logical_schema: dict[str, Any],
    out_dir: Path,
    exclusions: dict[str, Any],
) -> dict[str, Any]:
    """Export a local SQLite domain DB into `load_pg_domain.py`-compatible JSONL + manifest."""
    out_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
    try:
        seq_map: dict[str, int] = {}
        has_seq = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
        ).fetchone()
        if has_seq:
            for name, seq in conn.execute("SELECT name, seq FROM sqlite_sequence ORDER BY name"):
                seq_map[str(name)] = int(seq)

        tables_state: dict[str, Any] = {}
        total_rows = 0
        logical_bytes = json.dumps(logical_schema, sort_keys=True, ensure_ascii=False).encode("utf-8")
        logical_sha = hashlib.sha256(logical_bytes).hexdigest()

        for tmeta in logical_schema.get("tables", []):
            tname = str(tmeta["name"])
            if ddl_builder.is_excluded_table(domain, tname, exclusions):
                continue
            cols = [str(c["name"]) for c in tmeta["columns"]]
            needs_legacy_rowid = pg_loader.table_needs_legacy_rowid(tmeta)
            select_cols = [common.qident(c) for c in cols]
            if needs_legacy_rowid:
                select_sql = f"SELECT rowid AS __sv_rowid__, {', '.join(select_cols)} FROM {common.qident(tname)} ORDER BY rowid ASC"
            else:
                select_sql = f"SELECT {', '.join(select_cols)} FROM {common.qident(tname)}"

            jsonl_path = out_dir / f"{tname}.jsonl"
            hasher = hashlib.sha256()
            row_count = 0
            byte_count = 0
            with jsonl_path.open("wb") as fh:
                for raw_row in conn.execute(select_sql):
                    if needs_legacy_rowid:
                        rec: dict[str, Any] = {"__d1_rowid": int(raw_row[0])}
                        data_vals = raw_row[1:]
                    else:
                        rec = {}
                        data_vals = raw_row
                    for col_name, cell in zip(cols, data_vals):
                        rec[col_name] = _encode_sqlite_cell_for_jsonl(cell)
                    line = (json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
                    fh.write(line)
                    hasher.update(line)
                    byte_count += len(line)
                    row_count += 1

            total_rows += row_count
            tables_state[tname] = {
                "done": True,
                "rows": row_count,
                "jsonl_bytes": byte_count,
                "jsonl_sha256": hasher.hexdigest(),
                "last_rowid": None,
            }

        manifest = {
            "schema_version": "stockvision-cloudsql-export-state-v2",
            "domain": domain,
            "db_name": f"local_{domain}_rehearsal",
            "source": "local_sqlite_rehearsal",
            "logical_schema_sha256": logical_sha,
            "sqlite_sequence": seq_map,
            "tables": tables_state,
            "completed_at": common.utc_now_iso(),
        }
        (out_dir / "export_state.json").write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return {
            "domain": domain,
            "table_count": len(tables_state),
            "total_rows": total_rows,
            "export_dir": str(out_dir),
        }
    finally:
        conn.close()


def measure_pg_working_set_summary(
    pg_dsn: str,
    domains: Sequence[str],
) -> dict[str, Any]:
    """Query PG relation sizes + pg_buffercache (if installed) / pg_statio hit ratio (Card #685 & SPEC §8 #6)."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for live working-set measurement")
    pg_loader.assert_safe_test_dsn(pg_dsn)
    schemas = tuple(domains)
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT n.nspname AS schema_name,
                       c.relname AS table_name,
                       pg_total_relation_size(c.oid) AS total_bytes,
                       pg_relation_size(c.oid) AS table_bytes,
                       pg_indexes_size(c.oid) AS index_bytes
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE c.relkind IN ('r', 'p')
                   AND n.nspname = ANY(%s)
                 ORDER BY total_bytes DESC, n.nspname ASC, c.relname ASC
                """,
                (list(schemas),),
            )
            rel_rows = cur.fetchall()

            per_domain_bytes: dict[str, int] = {d: 0 for d in schemas}
            top_tables: list[dict[str, Any]] = []
            total_bytes = 0
            for sname, tname, t_bytes, tbl_bytes, idx_bytes in rel_rows:
                tb = int(t_bytes or 0)
                total_bytes += tb
                per_domain_bytes[str(sname)] = per_domain_bytes.get(str(sname), 0) + tb
                if len(top_tables) < 15:
                    top_tables.append(
                        {
                            "domain": str(sname),
                            "table": str(tname),
                            "total_bytes": tb,
                            "table_bytes": int(tbl_bytes or 0),
                            "index_bytes": int(idx_bytes or 0),
                        }
                    )

            # Check pg_buffercache availability; fallback to pg_statio_user_tables/indexes.
            cur.execute("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_buffercache')")
            has_buffercache = bool(cur.fetchone()[0])
            buffercache_buffers: int | None = None
            if has_buffercache:
                cur.execute("SELECT COUNT(*) FROM pg_buffercache WHERE reldatabase = (SELECT oid FROM pg_database WHERE datname = current_database())")
                buffercache_buffers = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT COALESCE(SUM(heap_blks_hit + idx_blks_hit), 0) AS hits,
                       COALESCE(SUM(heap_blks_read + idx_blks_read), 0) AS reads
                  FROM pg_statio_user_tables
                 WHERE schemaname = ANY(%s)
                """,
                (list(schemas),),
            )
            hits, reads = cur.fetchone()
            hit_ratio = working_set.compute_hit_ratio_pct(int(hits or 0), int(reads or 0))

    total_gib = round(total_bytes / float(1024 ** 3), 6)
    total_mib = round(total_bytes / float(1024 ** 2), 4)
    return {
        "measured_at_utc": common.utc_now_iso(),
        "schemas": list(schemas),
        "total_bytes": total_bytes,
        "total_mib": total_mib,
        "total_gib": total_gib,
        "per_domain_mib": {
            d: round(b / float(1024 ** 2), 4) for d, b in sorted(per_domain_bytes.items())
        },
        "pg_buffercache_available": has_buffercache,
        "pg_buffercache_buffers": buffercache_buffers,
        "statio_buffer_hit_ratio_pct": hit_ratio,
        "top_tables": top_tables,
        "fits_2c8g_effective_cache": total_gib < working_set.EFFECTIVE_CACHE_GIB_2C8G,
    }


def verify_domain_sqlite_vs_pg(
    *,
    domain: str,
    sqlite_path: Path,
    pg_dsn: str,
    logical_schema: dict[str, Any],
    exclusions: dict[str, Any],
) -> dict[str, Any]:
    """Verify PG catalog parity + exact per-table row count & canonical checksum vs SQLite."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for live verification")
    pg_loader.assert_safe_test_dsn(pg_dsn)
    s_conn = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
    mismatches: list[dict[str, Any]] = []
    verified_tables = 0
    verified_rows = 0
    try:
        with psycopg.connect(pg_dsn) as p_conn:
            pg_cat = catalog_diff.inspect_pg_domain_catalog(p_conn, domain)
            cat_report = catalog_diff.diff_pg_catalog_against_logical(
                pg_cat, logical_schema, exclusions=exclusions, check_triggers=False
            )
            cat_diffs = int(cat_report.get("diff_count", 0))
            with p_conn.cursor() as cur:
                for tmeta in logical_schema.get("tables", []):
                    tname = str(tmeta["name"])
                    if ddl_builder.is_excluded_table(domain, tname, exclusions):
                        continue
                    cols = [str(c["name"]) for c in tmeta["columns"]]
                    s_cnt, s_sha = common.compute_sqlite_table_checksum(s_conn, tname, cols)
                    p_cnt, p_sha = common.compute_pg_table_checksum(cur, domain, tname, cols)
                    verified_tables += 1
                    verified_rows += s_cnt
                    if s_cnt != p_cnt or s_sha != p_sha:
                        mismatches.append(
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

    return {
        "domain": domain,
        "catalog_diff_count": cat_diffs,
        "verified_tables": verified_tables,
        "verified_rows": verified_rows,
        "data_mismatch_count": len(mismatches),
        "mismatches": mismatches,
        "ok": cat_diffs == 0 and len(mismatches) == 0,
    }


def run_export_import(
    *,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    mode: str = "local-rehearsal",
    apply: bool = False,
    go: bool = False,
    allow_custom_order: bool = False,
    work_dir: Path,
    sqlite_dir: Path | None = None,
    pg_dsn: str | None = None,
    rev: str = "HEAD",
    deny_periods: Sequence[Mapping[str, Any]] | None = None,
    required_deny_dates: Sequence[str] = common.REQUIRED_DENY_DATES_DEFAULT,
    require_deny_period_valid: bool = True,
    scheduler_json: Path | None = None,
    recreate_schema: bool = True,
    out_path: Path | None = None,
) -> dict[str, Any]:
    target = "prod" if mode == "prod" else "local"
    common.require_explicit_go(target, apply, go, "p5_export_import")

    ordered_domains = validate_cutover_domain_order(domains, allow_custom_order=allow_custom_order)
    t_total_start = time.monotonic()

    # 1. Maintenance deny-period coverage check (#798 §9 & SPEC §8 #6) + scheduler collision scan.
    deny_check = common.check_deny_period_coverage(
        deny_periods or (), required_dates=required_deny_dates
    )
    sched_data = json.loads(
        (scheduler_json or (common.REPO_ROOT / "infra" / "gcp-scheduler-jobs.json")).read_text(
            encoding="utf-8"
        )
    )
    maint_collision = maint_scan.scan_scheduler_jobs(sched_data, deny_first_weekend=True)
    if require_deny_period_valid and apply and not deny_check["ok"]:
        raise MaintenanceDenyPeriodError(
            f"REFUSED: Cloud SQL maintenance deny-period missing required dates: {deny_check['uncovered_dates']}"
        )

    # 2. Fresh schema recapture (always including ops & paper) & PG DDL regeneration via build_pg_ddl.py.
    schema_refresh = recapture_schemas_and_rebuild_ddl(
        ordered_domains, work_dir=work_dir, rev=rev
    )
    exclusions = ddl_builder.load_exclusions()

    domain_timings: list[dict[str, Any]] = []
    working_set_summary: dict[str, Any] | None = None

    if apply:
        if mode == "local-rehearsal":
            if sqlite_dir is None or not pg_dsn:
                raise ValueError("--sqlite-dir and --pg-dsn are required for local-rehearsal --apply")
            pg_loader.assert_safe_test_dsn(pg_dsn)
            for domain in ordered_domains:
                d_info = schema_refresh["domains"][domain]
                logical = json.loads(Path(d_info["logical_path"]).read_text(encoding="utf-8"))
                ddl_dir = Path(d_info["ddl_dir"])
                export_dir = work_dir / "export_jsonl" / domain
                sqlite_path = sqlite_dir / f"{domain}.sqlite"

                # Export phase
                exp_start_iso = common.utc_now_iso()
                t0 = time.monotonic()
                exp_res = export_local_sqlite_domain_to_jsonl(
                    domain=domain,
                    sqlite_path=sqlite_path,
                    logical_schema=logical,
                    out_dir=export_dir,
                    exclusions=exclusions,
                )
                exp_elapsed = round(time.monotonic() - t0, 4)
                exp_end_iso = common.utc_now_iso()

                # Import phase (using load_pg_domain.py)
                imp_start_iso = common.utc_now_iso()
                t1 = time.monotonic()
                load_res = pg_loader.load_domain_to_pg(
                    dsn=pg_dsn,
                    logical_schema=logical,
                    ddl_dir=ddl_dir,
                    data_dir=export_dir,
                    schema_name=domain,
                    apply_ddl=True,
                    exclusions=exclusions,
                    allow_repo_schema=True,
                    recreate_schema=recreate_schema,
                    target_mode="test",
                )
                imp_elapsed = round(time.monotonic() - t1, 4)
                imp_end_iso = common.utc_now_iso()

                # Verify phase (catalog + row counts + canonical checksums)
                ver_start_iso = common.utc_now_iso()
                t2 = time.monotonic()
                ver_res = verify_domain_sqlite_vs_pg(
                    domain=domain,
                    sqlite_path=sqlite_path,
                    pg_dsn=pg_dsn,
                    logical_schema=logical,
                    exclusions=exclusions,
                )
                ver_elapsed = round(time.monotonic() - t2, 4)
                ver_end_iso = common.utc_now_iso()

                if not ver_res["ok"]:
                    raise RuntimeError(
                        f"domain_verify_failed:{domain}:cat_diffs={ver_res['catalog_diff_count']}:data_mismatches={ver_res['data_mismatch_count']}"
                    )

                domain_timings.append(
                    {
                        "domain": domain,
                        "export_start": exp_start_iso,
                        "export_end": exp_end_iso,
                        "export_elapsed_sec": exp_elapsed,
                        "import_start": imp_start_iso,
                        "import_end": imp_end_iso,
                        "import_elapsed_sec": imp_elapsed,
                        "verify_start": ver_start_iso,
                        "verify_end": ver_end_iso,
                        "verify_elapsed_sec": ver_elapsed,
                        "total_domain_elapsed_sec": round(exp_elapsed + imp_elapsed + ver_elapsed, 4),
                        "tables_loaded": exp_res["table_count"],
                        "rows_loaded": exp_res["total_rows"],
                        "load_status": load_res.get("status"),
                        "verify_ok": ver_res["ok"],
                        "catalog_diff_count": ver_res["catalog_diff_count"],
                        "data_mismatch_count": ver_res["data_mismatch_count"],
                    }
                )

            working_set_summary = measure_pg_working_set_summary(pg_dsn, ordered_domains)
        elif mode == "prod":
            # In prod mode, M1-c invokes export_d1_domain.py & load_pg_domain.py per domain in order
            # using the freshly regenerated DDL bundles produced above.
            for domain in ordered_domains:
                d_info = schema_refresh["domains"][domain]
                domain_timings.append(
                    {
                        "domain": domain,
                        "ddl_dir": d_info["ddl_dir"],
                        "logical_path": d_info["logical_path"],
                        "prod_commands": [
                            f"python3 scripts/cloudsql/export_d1_domain.py --domain {domain} --logical-schema {d_info['logical_path']} --apply",
                            f"python3 scripts/cloudsql/load_pg_domain.py --formal-target --formal-instance stockvision-pg-formal --formal-db stockvision --formal-proxy-port <PORT> --logical-schema {d_info['logical_path']} --ddl-dir {d_info['ddl_dir']} --data-dir <EXPORT_DIR>/{domain}",
                        ],
                    }
                )
        else:
            raise ValueError(f"Unsupported mode: {mode!r}")

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "action": "apply" if apply else "plan",
        "git_sha": common.git_head_sha(),
        "domains_order": ordered_domains,
        "schema_refresh": {
            "regenerated_from_rev": schema_refresh["regenerated_from_rev"],
            "mandatory_recaptured_domains": schema_refresh["mandatory_recaptured_domains"],
            "stale_ddl_reused": False,
            "domain_logical_sha256": {
                d: info["logical_sha256"] for d, info in sorted(schema_refresh["domains"].items())
            },
            "domain_table_counts": {
                d: info["table_count"] for d, info in sorted(schema_refresh["domains"].items())
            },
        },
        "maintenance_deny_period_check": deny_check,
        "maintenance_scheduler_scan": {
            "uncovered_collision_count": len(maint_collision.get("uncovered_collisions", [])),
            "covered_by_deny_count": len(maint_collision.get("covered_by_deny_period", [])),
        },
        "domain_timings": domain_timings,
        "working_set": working_set_summary,
        "total_elapsed_sec": round(time.monotonic() - t_total_start, 4),
        "status": "EXPORT_IMPORT_OK" if apply else "PLAN_OK",
    }

    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 2: Recapture ops/paper schemas, rebuild PG DDL, run 6-domain ordered export/import/verify, measure working set, and check maintenance deny-period."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Plan + fresh DDL rebuild only (default)")
    mode_grp.add_argument("--apply", action="store_true", help="Run export -> import -> verify")
    p.add_argument("--mode", choices=("local-rehearsal", "prod"), default="local-rehearsal")
    p.add_argument("--go", action="store_true", help="Explicit Wei-go confirmation for --mode prod --apply")
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--allow-custom-order", action="store_true")
    p.add_argument("--work-dir", type=Path, required=True)
    p.add_argument("--sqlite-dir", type=Path, default=None)
    p.add_argument("--pg-dsn", default=None, help="Local test PG16 DSN (or set CLOUDSQL_TEST_PG_DSN)")
    p.add_argument("--rev", default="HEAD")
    p.add_argument("--deny-periods-json", type=Path, default=None)
    p.add_argument("--no-require-deny-period-valid", action="store_true")
    p.add_argument("--scheduler-json", type=Path, default=None)
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    import os

    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    pg_dsn = args.pg_dsn or os.environ.get("CLOUDSQL_TEST_PG_DSN")
    deny_periods: list[dict[str, Any]] = []
    if args.deny_periods_json is not None:
        raw = json.loads(args.deny_periods_json.read_text(encoding="utf-8"))
        if isinstance(raw, list):
            deny_periods = raw
        elif isinstance(raw, dict):
            deny_periods = raw.get("denyMaintenancePeriods") or (raw.get("settings") or {}).get("denyMaintenancePeriods") or []

    try:
        receipt = run_export_import(
            domains=domains,
            mode=args.mode,
            apply=bool(args.apply),
            go=bool(args.go),
            allow_custom_order=bool(args.allow_custom_order),
            work_dir=args.work_dir,
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            rev=args.rev,
            deny_periods=deny_periods,
            require_deny_period_valid=not args.no_require_deny_period_valid,
            scheduler_json=args.scheduler_json,
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
