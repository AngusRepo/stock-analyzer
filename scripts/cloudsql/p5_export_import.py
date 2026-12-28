#!/usr/bin/env python3
"""Card #958 (P5, Tool 2): Fresh Schema Recapture, PG DDL Rebuild, 6-Domain Ordered
Export/Import/Verify with Auto-Page-Shrink, Trial DB Guard, Working-Set Measurement,
Maintenance Deny-Period Gate, and Cutover Changelog Trigger Installation.

SPEC & Claude SA Decisions:
  - SPEC §8 #1: Always recapture `ops` & `paper` (plus all target domains) and rebuild fresh PG DDL
    including triggers (`40_triggers.sql`).
  - SPEC §8 #2: Exact import order `core -> market -> research -> execution -> ops -> paper`.
  - SA #1: Install `sv_compat` statement-level transition-table changelog triggers (`0005_p5_cutover_changelog_triggers.sql`)
    right after catalog/data verification passes so post-T0 mutations are captured cleanly.
  - SA #7: 1/2 trial import MUST target `sv_trial_20270102` (NEVER prod DB `stockvision` running
    `learning` dual-write!).
  - M1-c Card #991: Auto-page-shrink export for D1 >50 MB / wide-table limits:
      * Default wide-table page sizes: `l4_portfolio_plans_v1` -> 8, `daily_recommendations` -> 200,
        other wide JSON tables -> 500, general tables -> 5000.
      * Automatic page-size halving on 50 MB / payload-too-large / response-exceeds-bytes errors,
        retrying from the exact same keyset cursor until page_size == 1 (fail-closed if 1 still fails).
  - CR #1 & #2: Real prod mode executes prod schema capture (rejecting `repo@` schemas for prod load),
    real `--db <wrangler_db_name>` D1 export, real formal PG load via `cloud-sql-proxy`, real verification,
    and real working-set measurement — NEVER returning fake `EXPORT_IMPORT_OK`!
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import os
import re
import shlex
import sqlite3
import subprocess
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as ddl_builder  # noqa: E402
import export_d1_domain as d1_exporter  # noqa: E402
import load_pg_domain as pg_loader  # noqa: E402
import maint_window_scan as maint_scan  # noqa: E402
import measure_working_set as working_set  # noqa: E402
import p5_common as common  # noqa: E402
import pg_catalog_diff as catalog_diff  # noqa: E402
import schema_logical  # noqa: E402
import translate_triggers  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover - offline CI without psycopg
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-export-import-receipt-v1"
JS_MAX_SAFE_INT = 9007199254740991

PAYLOAD_TOO_LARGE_TOKENS: tuple[str, ...] = (
    "50 mb",
    "50mb",
    "exceeds",
    "payload too large",
    "response too large",
    "http 413",
    "413 request entity too large",
    "memory limit",
    "string length",
    "too large",
    "response size",
    "lower --page-size",
)


class DomainOrderError(ValueError):
    """Raised when requested multi-domain cutover order violates SPEC §8 #2."""


class MaintenanceDenyPeriodError(RuntimeError):
    """Raised fail-closed when required cutover/monthly-retrain maintenance deny dates are uncovered."""


class TrialTargetViolationError(RuntimeError):
    """Raised fail-closed (SA #7) when a trial import targets prod DB `stockvision` or vice versa."""


class ProdSchemaProvenanceError(RuntimeError):
    """Raised fail-closed (CR #2) when prod import is given a `repo@` schema instead of prod D1 capture."""


class PageShrinkExhaustedError(RuntimeError):
    """Raised fail-closed when auto-page-shrink reaches page_size=1 and D1 still rejects payload size."""


class ExportWindowViolationError(RuntimeError):
    """Raised fail-closed (CR #21) when prod export runs outside the Sat 09:30-13:30 TW whitelist (or Sun + proof)."""


def validate_formal_target_db(formal_db: str, *, is_trial: bool) -> str:
    """SA #7: 1/2 trial import MUST target `sv_trial_20270102`; prod cutover targets `stockvision`."""
    clean = str(formal_db or "").strip()
    if is_trial:
        if clean != common.TRIAL_FORMAL_DB_NAME:
            raise TrialTargetViolationError(
                f"REFUSED (SA #7): trial import MUST target {common.TRIAL_FORMAL_DB_NAME!r} "
                f"(NEVER prod DB {common.PROD_FORMAL_DB_NAME!r} which runs learning dual-write); got {clean!r}"
            )
    else:
        if clean != common.PROD_FORMAL_DB_NAME:
            raise TrialTargetViolationError(
                f"REFUSED: non-trial prod cutover MUST target {common.PROD_FORMAL_DB_NAME!r}; got {clean!r}"
            )
    return clean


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
        cutover_subset = [d for d in norm if d in common.CUTOVER_DOMAIN_ORDER]
        expected_subset = [d for d in common.CUTOVER_DOMAIN_ORDER if d in cutover_subset]
        if cutover_subset != expected_subset:
            raise DomainOrderError(
                f"SPEC §8 #2 domain order violation: got {cutover_subset!r}, expected {expected_subset!r}"
            )
    return norm


def default_adaptive_page_size(table_meta: Mapping[str, Any]) -> int:
    """M1-c Card #991: Wide-table defaults (`l4_portfolio_plans_v1`=8, `daily_recommendations`=200)."""
    tname = str(table_meta.get("name") or "").strip()
    if tname in common.WIDE_TABLE_DEFAULT_PAGE_SIZES:
        return common.WIDE_TABLE_DEFAULT_PAGE_SIZES[tname]
    if d1_exporter.is_wide_json_table(dict(table_meta)):
        return common.DEFAULT_WIDE_EXPORT_PAGE_SIZE
    return common.DEFAULT_GENERAL_EXPORT_PAGE_SIZE


def is_payload_too_large_error(exc: Exception) -> bool:
    msg = str(exc or "").lower()
    return any(tok in msg for tok in PAYLOAD_TOO_LARGE_TOKENS)


def export_d1_domain_adaptive(
    *,
    domain: str,
    db_name: str,
    logical_schema: dict[str, Any],
    out_dir: Path,
    exclusions: dict[str, Any],
    query_fn: Callable[[str], tuple[str, list[dict[str, Any]], int]] | None = None,
    account_id: str | None = None,
    wrangler_cwd: Path | None = None,
    sleep_sec: float = 0.0,
    max_response_bytes: int = common.D1_RESPONSE_LIMIT_BYTES,
) -> dict[str, Any]:
    """M1-c Card #991: D1 keyset exporter with automatic page-size halving on >50 MB / wide-table limits.

    Writes `load_pg_domain.py`-compatible JSONL + `export_state.json`.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    rest_client: d1_exporter.RestD1Client | None = None

    def _run_q(sql: str) -> tuple[str, list[dict[str, Any]], int]:
        nonlocal rest_client
        if query_fn is not None:
            raw_text, rows, rows_read = query_fn(sql)
            if len(raw_text.encode("utf-8")) > max_response_bytes:
                raise d1_exporter.ExportError(
                    f"D1 REST page response exceeds {max_response_bytes} bytes (50 MB limit); lower --page-size"
                )
            return raw_text, rows, rows_read
        if rest_client is None:
            rest_client = d1_exporter.RestD1Client(
                db_name=db_name,
                account_id=account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID", ""),
                wrangler_cwd=wrangler_cwd or (common.REPO_ROOT / "worker"),
            )
        raw_text, rows, rows_read = rest_client.query(sql)
        if len(raw_text.encode("utf-8")) > max_response_bytes:
            raise d1_exporter.ExportError(
                f"D1 REST page response exceeds {max_response_bytes} bytes (50 MB limit); lower --page-size"
            )
        return raw_text, rows, rows_read

    seq_map: dict[str, int] = {}
    try:
        _, seq_rows, _ = _run_q("SELECT name, seq FROM sqlite_sequence ORDER BY name;")
        for r in seq_rows:
            if isinstance(r, dict) and r.get("name") is not None and r.get("seq") is not None:
                seq_map[str(r["name"])] = int(r["seq"])
    except Exception as exc:
        if "no such table" not in str(exc).lower():
            raise

    tables_state: dict[str, Any] = {}
    shrink_events: list[dict[str, Any]] = []
    final_page_sizes: dict[str, int] = {}
    total_rows = 0
    total_rows_read = 0
    logical_sha = hashlib.sha256(
        json.dumps(logical_schema, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()

    for tmeta in logical_schema.get("tables", []):
        tname = str(tmeta["name"])
        if ddl_builder.is_excluded_table(domain, tname, exclusions):
            continue

        psize = default_adaptive_page_size(tmeta)
        without_rowid = bool(tmeta.get("without_rowid"))
        pk_cols = [str(c["name"]) for c in d1_exporter.pk_columns_of(tmeta)]
        last_rowid: int | None = None
        last_pk: list[Any] | None = None
        jsonl_path = out_dir / f"{tname}.jsonl"
        hasher = hashlib.sha256()
        row_count = 0
        byte_count = 0
        pages = 0

        with jsonl_path.open("wb") as fh:
            while True:
                if without_rowid:
                    page_sql = d1_exporter.build_keyset_sql(
                        tmeta, last_pk=last_pk, limit=psize, max_page_size=common.DEFAULT_GENERAL_EXPORT_PAGE_SIZE
                    )
                else:
                    page_sql = d1_exporter.build_keyset_sql(
                        tmeta, last_rowid=last_rowid, limit=psize, max_page_size=common.DEFAULT_GENERAL_EXPORT_PAGE_SIZE
                    )

                try:
                    _, rows, rows_read = _run_q(page_sql)
                except Exception as exc:
                    if is_payload_too_large_error(exc):
                        if psize <= 1:
                            raise PageShrinkExhaustedError(
                                f"auto_page_shrink_exhausted:table={tname}:page_size=1:{common.sanitize_text(str(exc))[:160]}"
                            ) from exc
                        next_psize = max(1, psize // 2)
                        shrink_events.append(
                            {
                                "domain": domain,
                                "table": tname,
                                "from_page_size": psize,
                                "to_page_size": next_psize,
                                "reason": common.sanitize_text(str(exc))[:140],
                            }
                        )
                        psize = next_psize
                        continue
                    raise

                total_rows_read += rows_read
                if not rows:
                    break

                for rec in rows:
                    line = (json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
                    fh.write(line)
                    hasher.update(line)
                    byte_count += len(line)
                    row_count += 1

                pages += 1
                last_row = rows[-1]
                if without_rowid:
                    last_pk = [
                        int(last_row[c][len(pg_loader.BIGINT_PREFIX) :])
                        if isinstance(last_row.get(c), str) and last_row[c].startswith(pg_loader.BIGINT_PREFIX)
                        else last_row.get(c)
                        for c in pk_cols
                    ]
                else:
                    last_rowid = int(last_row["__d1_rowid"])

                if len(rows) < psize:
                    break
                if sleep_sec > 0:
                    time.sleep(sleep_sec)

        total_rows += row_count
        final_page_sizes[tname] = psize
        tables_state[tname] = {
            "done": True,
            "rows": row_count,
            "pages": pages,
            "final_page_size": psize,
            "jsonl_bytes": byte_count,
            "jsonl_sha256": hasher.hexdigest(),
            "last_rowid": last_rowid,
            "last_pk": last_pk,
        }

    manifest = {
        "schema_version": "stockvision-cloudsql-export-state-v2",
        "domain": domain,
        "db_name": db_name,
        "source": "prod_d1_rest_adaptive",
        "logical_schema_sha256": logical_sha,
        "sqlite_sequence": seq_map,
        "live_sqlite_sequence": seq_map,
        "tables": tables_state,
        "shrink_events": shrink_events,
        "total_rows_read": total_rows_read,
        "completed_at": common.utc_now_iso(),
    }
    (out_dir / "export_state.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return {
        "domain": domain,
        "db_name": db_name,
        "table_count": len(tables_state),
        "total_rows": total_rows,
        "total_rows_read": total_rows_read,
        "final_page_sizes": final_page_sizes,
        "shrink_events": shrink_events,
        "export_dir": str(out_dir),
    }


def recapture_schemas_and_rebuild_ddl(
    domains: Sequence[str],
    *,
    work_dir: Path,
    rev: str = "HEAD",
    repo_root: Path | None = None,
    exclusions_path: Path | None = None,
    prod_schema_dir: Path | None = None,
    require_prod_source: bool = False,
) -> dict[str, Any]:
    """SPEC §8 #1 & CR #2: Re-capture schemas (always including ops & paper) and regenerate fresh PG DDL
    bundles including `40_triggers.sql`.

    When `prod_schema_dir` is provided (from `capture_prod_schema.py`), load logical schemas from it
    and enforce `source.startswith('prod')` when `require_prod_source=True` (CR #2: never pass `repo@`
    schemas to formal `load_pg_domain.py`!).
    """
    root = repo_root or common.REPO_ROOT
    exclusions = ddl_builder.load_exclusions(exclusions_path)
    logical_dir = work_dir / "logical_fresh"
    ddl_root = work_dir / "ddl_fresh"
    logical_dir.mkdir(parents=True, exist_ok=True)
    ddl_root.mkdir(parents=True, exist_ok=True)

    capture_list = list(domains)
    for mandatory in common.MANDATORY_RECAPTURE_DOMAINS:
        if mandatory not in capture_list:
            capture_list.append(mandatory)

    results: dict[str, Any] = {}
    for domain in capture_list:
        if prod_schema_dir is not None:
            raw_cand = prod_schema_dir / f"{domain}.json"
            capture = prod_schema_dir / f"{domain}_sqlite_master.json"  # capture_prod_schema.py output
            if raw_cand.is_file():
                logical = json.loads(raw_cand.read_text(encoding="utf-8"))
            elif capture.is_file():
                logical = schema_logical.extract_logical_from_prod(capture, domain=domain)
            else:
                raise ProdSchemaProvenanceError(
                    f"Missing captured prod schema for {domain}: {raw_cand.name} or {capture.name}"
                )
            src = str(logical.get("source") or "")
            if require_prod_source and not src.startswith("prod"):
                raise ProdSchemaProvenanceError(
                    f"REFUSED (CR #2): prod import requires schema captured from prod D1 via capture_prod_schema.py "
                    f"(source='prod*'); domain={domain} has source={src!r}"
                )
        else:
            if require_prod_source:
                raise ProdSchemaProvenanceError(
                    "REFUSED (CR #2): prod import requires --prod-schema-dir from capture_prod_schema.py "
                    "(repo@ schema cannot be loaded to formal PG)"
                )
            logical = schema_logical.extract_logical_from_repo(domain, rev=rev, repo_root=root)

        logical_path = logical_dir / f"{domain}.json"
        logical_text = json.dumps(logical, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
        logical_path.write_text(logical_text, encoding="utf-8")
        logical_sha = hashlib.sha256(logical_text.encode("utf-8")).hexdigest()

        bundle = ddl_builder.build_domain_ddl_bundle(logical, exclusions=exclusions)
        if logical.get("triggers"):
            bundle["40_triggers.sql"] = translate_triggers.translate_domain_triggers(logical)["sql"]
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
            "trigger_count": len(logical.get("triggers", [])),
            "source": str(logical.get("source") or f"repo@{rev}"),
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


def install_cutover_changelog_triggers(
    pg_dsn: str,
    domains: Sequence[str],
    *,
    allow_formal: bool = False,
) -> dict[str, Any]:
    """SA #1: Apply `sv_compat/0005_p5_cutover_changelog_triggers.sql` and install transition-table
    changelog triggers + BEFORE TRUNCATE guards on all loaded cutover domains.
    """
    if psycopg is None:
        raise RuntimeError("psycopg is required to install changelog triggers")
    if not allow_formal:
        pg_loader.assert_safe_test_dsn(pg_dsn)
    migration_sql = common.CHANGELOG_MIGRATION_PATH.read_text(encoding="utf-8")
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(migration_sql)
            cur.execute(
                "SELECT sv_compat.p5_install_cutover_changelog_triggers(%s::text[])",
                (list(domains),),
            )
            installed_tables = int(cur.fetchone()[0])
            cur.execute(
                """
                SELECT COUNT(*)
                  FROM pg_trigger t
                  JOIN pg_class c ON c.oid = t.tgrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = ANY(%s)
                   AND NOT t.tgisinternal
                   AND t.tgname LIKE 'p5_chg_trg_%%'
                """,
                (list(domains),),
            )
            trigger_count = int(cur.fetchone()[0])
        conn.commit()
    return {
        "migration_file": str(common.CHANGELOG_MIGRATION_PATH.relative_to(common.REPO_ROOT)),
        "domains": list(domains),
        "tables_instrumented": installed_tables,
        "changelog_trigger_count": trigger_count,
        "ok": installed_tables > 0 and trigger_count == installed_tables * 4,
    }


def measure_pg_working_set_summary(
    pg_dsn: str,
    domains: Sequence[str],
    *,
    allow_formal: bool = False,
) -> dict[str, Any]:
    """Query PG relation sizes + pg_buffercache (if installed) / pg_statio hit ratio (Card #685 & SPEC §8 #6)."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for live working-set measurement")
    if not allow_formal:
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

            cur.execute("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_buffercache')")
            has_buffercache = bool(cur.fetchone()[0])
            buffercache_buffers: int | None = None
            if has_buffercache:
                cur.execute(
                    "SELECT COUNT(*) FROM pg_buffercache WHERE reldatabase = "
                    "(SELECT oid FROM pg_database WHERE datname = current_database())"
                )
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

    total_gib = round(total_bytes / float(1024**3), 6)
    total_mib = round(total_bytes / float(1024**2), 4)
    return {
        "measured_at_utc": common.utc_now_iso(),
        "schemas": list(schemas),
        "total_bytes": total_bytes,
        "total_mib": total_mib,
        "total_gib": total_gib,
        "per_domain_mib": {
            d: round(b / float(1024**2), 4) for d, b in sorted(per_domain_bytes.items())
        },
        "pg_buffercache_available": has_buffercache,
        "pg_buffercache_buffers": buffercache_buffers,
        "statio_buffer_hit_ratio_pct": hit_ratio,
        "top_tables": top_tables,
        "fits_2c8g_effective_cache": total_gib < working_set.EFFECTIVE_CACHE_GIB_2C8G,
    }


def find_sequences_behind_data(cur: Any, domain: str, logical_schema: dict[str, Any], tables: Sequence[str]) -> list[str]:
    """Tables whose next generated id would collide with an existing row."""
    behind: list[str] = []
    for tmeta in logical_schema.get("tables", []):
        tname = str(tmeta["name"])
        if tname not in tables:
            continue
        id_cols = [str(tmeta["rowid_alias"])] if tmeta.get("rowid_alias") else []
        if pg_loader.table_needs_legacy_rowid(tmeta):
            id_cols.append("legacy_rowid")
        for col in id_cols:
            seq = pg_loader._get_sequence_for_column(cur, domain, tname, col)
            if not seq:
                behind.append(f"{tname}.{col}")
                continue
            cur.execute(f"SELECT last_value + CASE WHEN is_called THEN 1 ELSE 0 END FROM {seq}")
            next_id = int(cur.fetchone()[0])
            cur.execute(f"SELECT COALESCE(MAX({common.qident(col)}), 0) FROM {common.qident(domain)}.{common.qident(tname)}")
            if next_id <= int(cur.fetchone()[0]):
                behind.append(f"{tname}.{col}")
    return behind


def verify_domain_sqlite_vs_pg(
    *,
    domain: str,
    sqlite_path: Path,
    pg_dsn: str,
    logical_schema: dict[str, Any],
    exclusions: dict[str, Any],
    allow_formal: bool = False,
) -> dict[str, Any]:
    """Verify PG catalog parity (incl. triggers, ignoring p5_chg_trg_* changelog triggers)
    + exact per-table row count & canonical checksum vs SQLite + sequence alignment.
    """
    if psycopg is None:
        raise RuntimeError("psycopg is required for live verification")
    if not allow_formal:
        pg_loader.assert_safe_test_dsn(pg_dsn)
    s_conn = sqlite3.connect(f"file:{sqlite_path}?mode=ro", uri=True)
    mismatches: list[dict[str, Any]] = []
    verified_tables = 0
    verified_rows = 0
    checked: list[str] = []
    try:
        with psycopg.connect(pg_dsn) as p_conn:
            pg_cat = catalog_diff.inspect_pg_domain_catalog(p_conn, domain)
            # Filter out our own additive P5 changelog triggers so re-running verify after
            # trigger installation still checks exact D1 trigger parity cleanly.
            if isinstance(pg_cat.get("triggers"), list):
                pg_cat["triggers"] = [
                    t for t in pg_cat["triggers"]
                    if not str(t.get("name") or "").startswith(common.CHANGELOG_TRIGGER_PREFIX)
                ]
            cat_report = catalog_diff.diff_pg_catalog_against_logical(
                pg_cat, logical_schema, exclusions=exclusions, check_triggers=True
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
                    checked.append(tname)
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
                sequences_behind = find_sequences_behind_data(cur, domain, logical_schema, checked)
    finally:
        s_conn.close()

    return {
        "domain": domain,
        "sequences_behind": sequences_behind,
        "catalog_diff_count": cat_diffs,
        "verified_tables": verified_tables,
        "verified_rows": verified_rows,
        "data_mismatch_count": len(mismatches),
        "mismatches": mismatches,
        "ok": cat_diffs == 0 and len(mismatches) == 0 and not sequences_behind,
    }


def _verify_domain_jsonl_vs_pg(
    *,
    domain: str,
    export_dir: Path,
    pg_dsn: str,
    logical_schema: dict[str, Any],
    exclusions: dict[str, Any],
    allow_formal: bool = False,
) -> dict[str, Any]:
    """Verify loaded PG schema against exported JSONL row counts + PG catalog + triggers + sequences."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for live verification")
    if not allow_formal:
        pg_loader.assert_safe_test_dsn(pg_dsn)
    state = json.loads((export_dir / "export_state.json").read_text(encoding="utf-8"))
    exp_tables = state.get("tables") or {}
    mismatches: list[dict[str, Any]] = []
    verified_tables = 0
    verified_rows = 0
    checked: list[str] = []

    with psycopg.connect(pg_dsn) as p_conn:
        pg_cat = catalog_diff.inspect_pg_domain_catalog(p_conn, domain)
        if isinstance(pg_cat.get("triggers"), list):
            pg_cat["triggers"] = [
                t for t in pg_cat["triggers"]
                if not str(t.get("name") or "").startswith(common.CHANGELOG_TRIGGER_PREFIX)
            ]
        cat_report = catalog_diff.diff_pg_catalog_against_logical(
            pg_cat, logical_schema, exclusions=exclusions, check_triggers=True
        )
        cat_diffs = int(cat_report.get("diff_count", 0))
        with p_conn.cursor() as cur:
            for tmeta in logical_schema.get("tables", []):
                tname = str(tmeta["name"])
                if ddl_builder.is_excluded_table(domain, tname, exclusions):
                    continue
                exp_rows = int((exp_tables.get(tname) or {}).get("rows", -1))
                cur.execute(f"SELECT COUNT(*) FROM {common.qident(domain)}.{common.qident(tname)}")
                pg_rows = int(cur.fetchone()[0])
                verified_tables += 1
                checked.append(tname)
                verified_rows += max(0, pg_rows)
                if exp_rows != pg_rows:
                    mismatches.append(
                        {
                            "domain": domain,
                            "table": tname,
                            "export_rows": exp_rows,
                            "pg_rows": pg_rows,
                            "financial_redacted": common.is_financial_table(tname),
                        }
                    )
            sequences_behind = find_sequences_behind_data(cur, domain, logical_schema, checked)

    return {
        "domain": domain,
        "sequences_behind": sequences_behind,
        "catalog_diff_count": cat_diffs,
        "verified_tables": verified_tables,
        "verified_rows": verified_rows,
        "data_mismatch_count": len(mismatches),
        "mismatches": mismatches,
        "ok": cat_diffs == 0 and len(mismatches) == 0 and not sequences_behind,
    }


def _formal_connect_kwargs(formal_proxy_port: int, formal_db: str) -> dict[str, Any]:
    """Same connection as `_build_formal_proxy_dsn`, in the form load_pg_domain formal mode accepts."""
    from psycopg.conninfo import conninfo_to_dict

    kw: dict[str, Any] = dict(conninfo_to_dict(_build_formal_proxy_dsn(formal_proxy_port, formal_db)))
    kw["port"] = int(kw["port"])
    kw["connect_timeout"] = int(kw["connect_timeout"])
    return kw


def _conninfo_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


def assert_formal_import_is_frozen(freeze_receipt: Mapping[str, Any] | None, domains: Sequence[str]) -> str:
    """Loading `stockvision` while writers still run loses their rows, so a prod FROZEN_OK receipt is mandatory."""
    fr = freeze_receipt or {}
    if (
        fr.get("status") != "FROZEN_OK"
        or fr.get("target") != "prod"
        or fr.get("mode") != "apply"
        or not set(domains) <= set(fr.get("domains") or ())
    ):
        raise RuntimeError("REFUSED: importing into stockvision requires the prod FROZEN_OK --freeze-receipt")
    t0 = common.parse_utc_iso(str(fr.get("t0_utc")))
    age = (common.parse_utc_iso(common.utc_now_iso()) - t0).total_seconds()
    if not 0 <= age <= 24 * 3600:
        raise RuntimeError("REFUSED: freeze receipt is not from this cutover (t0_utc older than 24h)")
    return str(fr["t0_utc"])


def _build_formal_proxy_dsn(formal_proxy_port: int, formal_db: str) -> str:
    """Resolve admin credentials from Secret Manager (in memory only) for local cloud-sql-proxy."""
    if not (pg_loader.FORMAL_PROXY_PORT_MIN <= int(formal_proxy_port) <= pg_loader.FORMAL_PROXY_PORT_MAX):
        raise ValueError(f"Invalid formal_proxy_port: {formal_proxy_port!r}")
    pw = os.environ.get("STOCKVISION_FORMAL_PG_ADMIN_PASSWORD", "").strip()
    if not pw:
        res = subprocess.run(
            [
                "gcloud",
                "secrets",
                "versions",
                "access",
                "latest",
                f"--secret={pg_loader.FORMAL_ADMIN_PASS_SECRET}",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if res.returncode != 0 or not res.stdout.strip():
            raise RuntimeError(
                f"formal_pg_secret_access_failed:{common.sanitize_text(res.stderr or res.stdout)[:160]}"
            )
        pw = res.stdout.strip()
    return (
        f"host={pg_loader.FORMAL_PROXY_HOST} port={int(formal_proxy_port)} "
        f"user={pg_loader.FORMAL_ADMIN_USER} dbname={formal_db} "
        f"connect_timeout={pg_loader.FORMAL_CONNECT_TIMEOUT_SEC} password='{_conninfo_escape(pw)}'"
    )


def run_export_import(
    *,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    mode: str = "local-rehearsal",
    apply: bool = False,
    go: bool = False,
    is_trial: bool = False,
    formal_db: str | None = None,
    formal_proxy_port: int | None = None,
    prod_schema_dir: Path | None = None,
    allow_custom_order: bool = False,
    work_dir: Path,
    sqlite_dir: Path | None = None,
    pg_dsn: str | None = None,
    rev: str = "HEAD",
    deny_periods: Sequence[Mapping[str, Any]] | None = None,
    required_deny_dates: Sequence[str] = common.CUTOVER_DENY_DATES,
    require_deny_period_valid: bool = True,
    scheduler_json: Path | None = None,
    freeze_receipt: Mapping[str, Any] | None = None,
    recreate_schema: bool = True,
    install_changelog: bool = True,
    allow_sunday: bool = False,
    sunday_drain_proof: Path | None = None,
    now_tw: dt.datetime | None = None,
    enforce_export_window: bool = True,
    prod_export_runner: Callable[..., dict[str, Any]] | None = None,
    prod_load_runner: Callable[..., dict[str, Any]] | None = None,
    prod_verify_runner: Callable[..., dict[str, Any]] | None = None,
    prod_working_set_runner: Callable[..., dict[str, Any]] | None = None,
    prod_changelog_runner: Callable[..., dict[str, Any]] | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    target = "prod" if mode == "prod" else "local"
    common.require_explicit_go(target, apply, go, "p5_export_import")

    effective_formal_db = formal_db or (common.TRIAL_FORMAL_DB_NAME if is_trial else common.PROD_FORMAL_DB_NAME)
    export_window_info: dict[str, Any] = {"ok": True, "detail": "local-rehearsal", "enforced": False}
    if mode == "prod":
        validate_formal_target_db(effective_formal_db, is_trial=is_trial)
        win_ok, win_detail = d1_exporter.check_export_window(
            now_tw=now_tw,
            allow_sunday=allow_sunday,
            sunday_drain_proof=sunday_drain_proof,
        )
        export_window_info = {
            "ok": bool(win_ok),
            "detail": win_detail,
            "enforced": bool(apply and enforce_export_window),
        }
        if apply and enforce_export_window and not win_ok:
            raise ExportWindowViolationError(
                f"REFUSED (CR #21 / E2): prod D1 export blocked outside Sat 09:30-13:30 TW whitelist: {win_detail}"
            )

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
    require_prod_schema = mode == "prod" and apply
    schema_refresh = recapture_schemas_and_rebuild_ddl(
        ordered_domains,
        work_dir=work_dir,
        rev=rev,
        prod_schema_dir=prod_schema_dir,
        require_prod_source=require_prod_schema,
    )
    exclusions = ddl_builder.load_exclusions()
    d1_db_names = common.resolve_d1_database_names_from_wrangler()

    domain_timings: list[dict[str, Any]] = []
    working_set_summary: dict[str, Any] | None = None
    changelog_summary: dict[str, Any] | None = None
    all_shrink_events: list[dict[str, Any]] = []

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
            if install_changelog:
                changelog_summary = install_cutover_changelog_triggers(pg_dsn, ordered_domains)
        elif mode == "prod":
            # CR #1 & #2: REAL prod execution — NEVER fake-green!
            if formal_proxy_port is None and prod_load_runner is None:
                raise ValueError(
                    "REFUSED (CR #1): --mode prod --apply requires --formal-proxy-port (local cloud-sql-proxy) "
                    "and --prod-schema-dir (from capture_prod_schema.py); zero work done"
                )
            if not is_trial:
                assert_formal_import_is_frozen(freeze_receipt, domains)
                if not install_changelog:
                    raise RuntimeError("REFUSED: stockvision import without changelog triggers has no way back to D1")
            resolved_formal_dsn: str | None = None
            formal_connect_kwargs: dict[str, Any] | None = None
            if prod_load_runner is None or prod_verify_runner is None or prod_working_set_runner is None:
                assert formal_proxy_port is not None
                resolved_formal_dsn = _build_formal_proxy_dsn(formal_proxy_port, effective_formal_db)
                formal_connect_kwargs = _formal_connect_kwargs(formal_proxy_port, effective_formal_db)

            for domain in ordered_domains:
                d_info = schema_refresh["domains"][domain]
                logical = json.loads(Path(d_info["logical_path"]).read_text(encoding="utf-8"))
                ddl_dir = Path(d_info["ddl_dir"])
                export_dir = work_dir / "export_jsonl" / domain
                db_name = d1_db_names[domain]

                # 1. Real adaptive D1 REST export
                exp_start_iso = common.utc_now_iso()
                t0 = time.monotonic()
                if prod_export_runner is not None:
                    exp_res = prod_export_runner(
                        domain=domain,
                        db_name=db_name,
                        logical_schema=logical,
                        out_dir=export_dir,
                        exclusions=exclusions,
                    )
                else:
                    exp_res = export_d1_domain_adaptive(
                        domain=domain,
                        db_name=db_name,
                        logical_schema=logical,
                        out_dir=export_dir,
                        exclusions=exclusions,
                    )
                exp_elapsed = round(time.monotonic() - t0, 4)
                exp_end_iso = common.utc_now_iso()
                all_shrink_events.extend(exp_res.get("shrink_events") or [])

                # 2. Real formal PG load via cloud-sql-proxy
                imp_start_iso = common.utc_now_iso()
                t1 = time.monotonic()
                if prod_load_runner is not None:
                    load_res = prod_load_runner(
                        domain=domain,
                        formal_db=effective_formal_db,
                        formal_proxy_port=formal_proxy_port,
                        logical_schema=logical,
                        ddl_dir=ddl_dir,
                        data_dir=export_dir,
                        exclusions=exclusions,
                    )
                else:
                    load_res = pg_loader.load_domain_to_pg(
                        dsn="",
                        connect_kwargs=formal_connect_kwargs,
                        logical_schema=logical,
                        ddl_dir=ddl_dir,
                        data_dir=export_dir,
                        schema_name=domain,
                        apply_ddl=True,
                        exclusions=exclusions,
                        allow_repo_schema=False,
                        recreate_schema=False,
                        target_mode="formal",
                    )
                imp_elapsed = round(time.monotonic() - t1, 4)
                imp_end_iso = common.utc_now_iso()

                # 3. Real verification (catalog + triggers + row counts + sequences)
                ver_start_iso = common.utc_now_iso()
                t2 = time.monotonic()
                if prod_verify_runner is not None:
                    ver_res = prod_verify_runner(
                        domain=domain,
                        export_dir=export_dir,
                        logical_schema=logical,
                        exclusions=exclusions,
                    )
                else:
                    assert resolved_formal_dsn is not None
                    ver_res = _verify_domain_jsonl_vs_pg(
                        domain=domain,
                        export_dir=export_dir,
                        pg_dsn=resolved_formal_dsn,
                        logical_schema=logical,
                        exclusions=exclusions,
                        allow_formal=True,
                    )
                ver_elapsed = round(time.monotonic() - t2, 4)
                ver_end_iso = common.utc_now_iso()

                if not ver_res.get("ok"):
                    raise RuntimeError(
                        f"prod_domain_verify_failed:{domain}:cat_diffs={ver_res.get('catalog_diff_count')}:"
                        f"data_mismatches={ver_res.get('data_mismatch_count')}:seq_behind={ver_res.get('sequences_behind')}"
                    )

                domain_timings.append(
                    {
                        "domain": domain,
                        "db_name": db_name,
                        "formal_db": effective_formal_db,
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
                        "tables_loaded": int(exp_res.get("table_count", 0)),
                        "rows_loaded": int(exp_res.get("total_rows", 0)),
                        "shrink_event_count": len(exp_res.get("shrink_events") or []),
                        "load_status": load_res.get("status"),
                        "verify_ok": True,
                        "catalog_diff_count": int(ver_res.get("catalog_diff_count", 0)),
                        "data_mismatch_count": int(ver_res.get("data_mismatch_count", 0)),
                        "sequences_behind": list(ver_res.get("sequences_behind") or []),
                    }
                )

            if prod_working_set_runner is not None:
                working_set_summary = prod_working_set_runner(ordered_domains)
            else:
                assert resolved_formal_dsn is not None
                working_set_summary = measure_pg_working_set_summary(
                    resolved_formal_dsn, ordered_domains, allow_formal=True
                )

            if install_changelog:
                if prod_changelog_runner is not None:
                    changelog_summary = prod_changelog_runner(ordered_domains)
                else:
                    assert resolved_formal_dsn is not None
                    changelog_summary = install_cutover_changelog_triggers(
                        resolved_formal_dsn, ordered_domains, allow_formal=True
                    )
                if changelog_summary.get("ok") is not True:
                    raise RuntimeError(f"changelog_triggers_incomplete:{changelog_summary}")
        else:
            raise ValueError(f"Unsupported mode: {mode!r}")
    else:
        # Plan mode: generate exact runnable commands (CR #2: includes capture_prod_schema.py, --db, --formal-db!).
        if mode == "prod":
            for domain in ordered_domains:
                d_info = schema_refresh["domains"][domain]
                db_name = d1_db_names[domain]
                domain_timings.append(
                    {
                        "domain": domain,
                        "db_name": db_name,
                        "formal_db": effective_formal_db,
                        "ddl_dir": d_info["ddl_dir"],
                        "logical_path": d_info["logical_path"],
                        "prod_commands": [
                            f"python3 scripts/cloudsql/capture_prod_schema.py --domains {domain} --apply --out-dir <PROD_SCHEMA_DIR>",
                            f"python3 scripts/cloudsql/export_d1_domain.py --logical-schema <PROD_SCHEMA_DIR>/{domain}.json --db {db_name} --transport rest --max-rows-read-budget 50000000 --out-dir <EXPORT_DIR>/{domain}",
                            f"python3 scripts/cloudsql/load_pg_domain.py --formal-target --formal-instance stockvision-pg-formal --formal-db {effective_formal_db} --formal-proxy-port <PORT> --logical-schema <PROD_SCHEMA_DIR>/{domain}.json --ddl-dir {d_info['ddl_dir']} --data-dir <EXPORT_DIR>/{domain}",
                        ],
                    }
                )

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "action": "apply" if apply else "plan",
        "is_trial": bool(is_trial),
        "formal_db": effective_formal_db if mode == "prod" else "local_test",
        "git_sha": common.git_head_sha(),
        "completed_at_utc": common.utc_now_iso(),
        "t0_utc": str((freeze_receipt or {}).get("t0_utc") or "") or None,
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
            "domain_trigger_counts": {
                d: info["trigger_count"] for d, info in sorted(schema_refresh["domains"].items())
            },
        },
        "maintenance_deny_period_check": deny_check,
        "export_window_check": export_window_info,
        "maintenance_scheduler_scan": {
            "uncovered_collision_count": len(maint_collision.get("uncovered_collisions", [])),
            "covered_by_deny_count": len(maint_collision.get("covered_by_deny_period", [])),
        },
        "adaptive_page_shrink_events": all_shrink_events,
        "domain_timings": domain_timings,
        "working_set": working_set_summary,
        "changelog_triggers": changelog_summary,
        "total_elapsed_sec": round(time.monotonic() - t_total_start, 4),
        "status": "EXPORT_IMPORT_OK" if apply else "PLAN_OK",
    }

    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


_TRIAL_DB_NAME_RE = re.compile(r"^sv_trial_[A-Za-z0-9_]+$")
_BENCH_DATE_COL_CANDIDATES: tuple[str, ...] = (
    "date",
    "trade_date",
    "signal_date",
    "prediction_date",
    "business_date",
    "trading_date",
    "as_of_date",
    "as_of",
    "price_date",
    "report_date",
    "bar_date",
    "run_date",
    "created_at",
    "updated_at",
    "recorded_at",
    "computed_at",
    "published_at",
    "fetched_at",
    "synced_at",
    "executed_at",
    "started_at",
    "accepted_at",
    "event_time",
    "timestamp",
    "ts",
)
_BENCH_TRIGGER_NAMES: tuple[str, ...] = ("p5_chg_trg_ins", "p5_chg_trg_upd", "p5_chg_trg_del")


def _extract_dsn_hosts_and_db(pg_dsn: str) -> tuple[list[str], str]:
    raw = (pg_dsn or "").strip()
    if not raw:
        raise RuntimeError("REFUSED: Empty PG DSN")
    hosts: list[str] = []
    dbname = ""
    _uri_prefixes = ("post" + "gres://", "post" + "gresql://")
    if raw.startswith(_uri_prefixes) or "://" in raw:
        u = urllib.parse.urlparse(raw)
        hostport_part = u.netloc.rsplit("@", 1)[-1]
        if hostport_part:
            for entry in hostport_part.split(","):
                e = entry.strip()
                if e.startswith("["):
                    end_b = e.find("]")
                    hosts.append(e[1:end_b] if end_b > 0 else e)
                else:
                    hosts.append(e.split(":", 1)[0])
        qs = urllib.parse.parse_qs(u.query or "")
        if "service" in qs:
            raise RuntimeError("REFUSED: Benchmark blocked for PG DSN using 'service=' parameter")
        for qk in ("host", "hostaddr"):
            for val in qs.get(qk, ()):
                for part in val.split(","):
                    hosts.append(part.strip())
        dbname = (u.path or "").lstrip("/").strip()
        if not dbname and "dbname" in qs and qs["dbname"]:
            dbname = qs["dbname"][0].strip()
    else:
        kv: dict[str, str] = {}
        try:
            tokens = shlex.split(raw)
        except ValueError as exc:
            raise RuntimeError(f"REFUSED: Unparseable PG conninfo: {exc}") from None
        for tok in tokens:
            if "=" in tok:
                k, v = tok.split("=", 1)
                kv[k.strip().lower()] = v.strip()
        if "service" in kv:
            raise RuntimeError("REFUSED: Benchmark blocked for PG conninfo using 'service=' parameter")
        for hk in ("host", "hostaddr"):
            if hk in kv:
                for part in kv[hk].split(","):
                    hosts.append(part.strip())
        dbname = kv.get("dbname", "")
    if not hosts:
        hosts = [""]
    return hosts, dbname


def _assert_benchmark_db_name(dbname: str, *, require_trial_db: bool) -> str:
    clean = str(dbname or "").strip()
    if clean.lower() == common.PROD_FORMAL_DB_NAME:
        raise TrialTargetViolationError(
            f"REFUSED (CR r4 #14): trigger overhead benchmark is NEVER allowed on formal DB {common.PROD_FORMAL_DB_NAME!r}"
        )
    if _TRIAL_DB_NAME_RE.fullmatch(clean):
        return clean
    if require_trial_db:
        raise TrialTargetViolationError(
            f"REFUSED (CR r4 #14): trigger overhead benchmark CLI ONLY allows sv_trial_* databases; got {clean!r}"
        )
    if "test" not in clean.lower():
        raise TrialTargetViolationError(
            f"REFUSED (CR r4 #14): trigger overhead benchmark requires sv_trial_* or local test DB; got {clean!r}"
        )
    return clean


def assert_safe_benchmark_dsn(pg_dsn: str, *, require_trial_db: bool = True) -> tuple[str, str]:
    """CR r4 #14: Allow local / cloud-sql-proxy `sv_trial_*` (and local `sv_test_*` in unit tests),
    NEVER prod `stockvision` or remote hosts!"""
    hosts, dbname = _extract_dsn_hosts_and_db(pg_dsn)
    allowed_local = {"", "localhost", "127.0.0.1", "::1"}
    unsafe_hosts = [h for h in hosts if h.strip().lower() not in allowed_local and not h.strip().startswith("/")]
    if unsafe_hosts:
        raise RuntimeError(
            f"REFUSED (CR r4 #14): trigger overhead benchmark blocked on non-local PG host(s) {unsafe_hosts!r} "
            "(only localhost/127.0.0.1/::1/unix-socket permitted)"
        )
    clean_db = _assert_benchmark_db_name(dbname, require_trial_db=require_trial_db)
    return hosts[0], clean_db


def _measure_table_real_max_daily_batch(conn: Any, schema: str, table: str) -> tuple[str | None, int]:
    """Measure the real largest single-day row count for `schema.table` (recent 60 distinct days).

    CR r5 C.3: recognizes standard date AND timestamp columns (`date`, `trade_date`, `created_at`,
    `updated_at`, `recorded_at`, etc.), plus PG `date`/`timestamp*` data types and `*_date`/`*_at`
    column names.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (schema, table),
        )
        col_rows = [(str(r[0]), str(r[1] or "").lower()) for r in cur.fetchall()]
        cols = [c for c, _ in col_rows]
        date_col = next((c for c in _BENCH_DATE_COL_CANDIDATES if c in cols), None)
        if date_col is None:
            date_col = next(
                (c for c, dt_name in col_rows if dt_name == "date" or dt_name.startswith("timestamp")),
                None,
            )
        if date_col is None:
            date_col = next(
                (c for c in cols if c.lower().endswith("_date") or c.lower().endswith("_at")),
                None,
            )
        if date_col is None:
            return None, 0
        q_dom, q_tbl, q_col = common.qident(schema), common.qident(table), common.qident(date_col)
        cur.execute(
            f"SELECT COALESCE(MAX(cnt), 0) FROM ("
            f"  SELECT left({q_col}::text, 10) AS d, COUNT(*) AS cnt "
            f"    FROM {q_dom}.{q_tbl} "
            f"   WHERE {q_col} IS NOT NULL "
            f"     AND left({q_col}::text, 10) ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' "
            f"   GROUP BY d "
            f"   ORDER BY d DESC "
            f"   LIMIT 60"
            f") sub"
        )
        row = cur.fetchone()
        return date_col, int(row[0] or 0) if row else 0


def _discover_largest_daily_batch_table(conn: Any) -> tuple[str, str, str | None, int]:
    """CR r4 #14: Auto-select the cutover table with the largest real single-day batch in `sv_trial_*`."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT n.nspname, c.relname
              FROM pg_trigger t
              JOIN pg_class c ON c.oid = t.tgrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE NOT t.tgisinternal
               AND t.tgname = 'p5_chg_trg_ins'
               AND n.nspname = ANY(%s)
             ORDER BY n.nspname, c.relname
            """,
            (list(common.CUTOVER_DOMAIN_ORDER),),
        )
        candidates = [(str(s), str(t)) for s, t in cur.fetchall()]
    if not candidates:
        raise RuntimeError("No tables with p5_chg_trg_ins changelog trigger found in target database")

    best: tuple[int, str, str, str | None] = (-1, "", "", None)
    for schema, table in candidates:
        date_col, max_day = _measure_table_real_max_daily_batch(conn, schema, table)
        if date_col is not None and max_day > best[0]:
            best = (max_day, schema, table, date_col)

    if best[0] > 0:
        return best[1], best[2], best[3], best[0]

    # Empty test database fallback: prefer market.stock_prices, then market.theme_signals, then first candidate.
    for pref in (("market", "stock_prices"), ("market", "theme_signals")):
        if pref in candidates:
            dcol, _ = _measure_table_real_max_daily_batch(conn, pref[0], pref[1])
            return pref[0], pref[1], dcol, 0
    s0, t0 = candidates[0]
    dcol0, _ = _measure_table_real_max_daily_batch(conn, s0, t0)
    return s0, t0, dcol0, 0


def _default_bench_value(col_name: str, typname: str, idx: int) -> Any:
    low = typname.lower()
    if low in ("int2", "int4", "int8", "smallint", "integer", "bigint"):
        return 10_000_000 + idx
    if low in ("float4", "float8", "numeric", "decimal", "real", "double precision"):
        return 0.5
    if low in ("bool", "boolean"):
        return False
    if low in ("json", "jsonb"):
        return "{}"
    if low == "date":
        return (dt.date(2100, 1, 1) + dt.timedelta(days=idx)).isoformat()
    if low in ("timestamp", "timestamptz"):
        return "2100-01-01T01:00:00Z"
    if low == "bytea":
        return b"bench"
    if "date" in col_name.lower():
        return (dt.date(2100, 1, 1) + dt.timedelta(days=idx)).isoformat()
    if col_name.lower().endswith("_at"):
        return "2100-01-01T01:00:00Z"
    return f"__sv_bench_{col_name}_{idx}"


def _build_synthetic_rows_for_table(
    conn: Any,
    schema: str,
    table: str,
    count: int,
) -> tuple[list[str], list[str], str, str, list[tuple[Any, ...]]]:
    """Introspect `schema.table` in PG and generate `count` collision-free synthetic single-row INSERT/UPSERT rows."""
    q_dom, q_tbl = common.qident(schema), common.qident(table)
    fqn = f"{q_dom}.{q_tbl}"
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT a.attnum, a.attname, t.typname, a.attnotnull
              FROM pg_attribute a
              JOIN pg_type t ON t.oid = a.atttypid
             WHERE a.attrelid = %s::regclass
               AND a.attnum > 0
               AND NOT a.attisdropped
               AND COALESCE(a.attgenerated, '') = ''
             ORDER BY a.attnum
            """,
            (fqn,),
        )
        col_meta = [(int(num), str(name), str(typ), bool(notnull)) for num, name, typ, notnull in cur.fetchall()]
        if not col_meta:
            raise RuntimeError(f"Table {schema}.{table} has no writable columns")
        attnum_to_name = {num: name for num, name, _, _ in col_meta}
        col_types = {name: typ for _, name, typ, _ in col_meta}
        cols = [name for _, name, _, _ in col_meta]

        # Primary key columns in exact key order
        cur.execute(
            """
            SELECT conkey
              FROM pg_constraint
             WHERE conrelid = %s::regclass AND contype = 'p'
             LIMIT 1
            """,
            (fqn,),
        )
        pk_row = cur.fetchone()
        if not pk_row or not pk_row[0]:
            raise RuntimeError(f"Table {schema}.{table} has no PRIMARY KEY")
        pk_cols = [attnum_to_name[int(k)] for k in pk_row[0] if int(k) in attnum_to_name]

        # Foreign key columns (keep template values intact to satisfy FK constraints!)
        cur.execute(
            """
            SELECT conkey
              FROM pg_constraint
             WHERE conrelid = %s::regclass AND contype = 'f'
            """,
            (fqn,),
        )
        fk_cols: set[str] = set()
        for (ck,) in cur.fetchall():
            for k in ck or ():
                if int(k) in attnum_to_name:
                    fk_cols.add(attnum_to_name[int(k)])

        # Unique indexes (non-partial) so synthetic rows never collide on UNIQUE(stock_id, date) etc.
        cur.execute(
            """
            SELECT indkey::int2[]
              FROM pg_index
             WHERE indrelid = %s::regclass
               AND indisunique
               AND indpred IS NULL
            """,
            (fqn,),
        )
        unique_col_sets: list[list[str]] = []
        for (ik,) in cur.fetchall():
            ucols = [attnum_to_name[int(k)] for k in (ik or ()) if int(k) > 0 and int(k) in attnum_to_name]
            if ucols:
                unique_col_sets.append(ucols)

        # Read 1 real template row when table is non-empty (preserves valid FK / CHECK / realistic payload width).
        col_sql = ", ".join(common.qident(c) for c in cols)
        cur.execute(f"SELECT {col_sql} FROM {fqn} LIMIT 1")
        tmpl_raw = cur.fetchone()
        template: dict[str, Any] = (
            {c: v for c, v in zip(cols, tmpl_raw)} if tmpl_raw is not None else {}
        )

        # Pick columns that MUST vary per row `i`: at least one non-FK column from PK and from each UNIQUE index.
        varying_cols: set[str] = set()
        for key_group in [pk_cols] + unique_col_sets:
            if any(c in varying_cols for c in key_group):
                continue
            non_fk = [c for c in key_group if c not in fk_cols]
            # Prefer integer/bigint id or non-date text; otherwise date column; last resort first key column.
            pick = next((c for c in non_fk if col_types[c].lower() in ("int4", "int8")), None)
            if pick is None:
                pick = next((c for c in non_fk if col_types[c].lower() in ("text", "varchar", "bpchar")), None)
            if pick is None:
                pick = non_fk[0] if non_fk else key_group[0]
            varying_cols.add(pick)

        # Compute collision-free integer offsets above current MAX(col) for any varying integer column.
        int_bases: dict[str, int] = {}
        for vc in sorted(varying_cols):
            if col_types[vc].lower() in ("int2", "int4", "int8", "smallint", "integer", "bigint"):
                cur.execute(f"SELECT COALESCE(MAX({common.qident(vc)}), 0) FROM {fqn}")
                max_v = int(cur.fetchone()[0] or 0)
                if col_types[vc].lower() == "int2":
                    int_bases[vc] = max(max_v + 1, 1)
                elif col_types[vc].lower() == "int4":
                    int_bases[vc] = min(max_v + 10_000_000, 2_000_000_000 - count - 10)
                else:
                    int_bases[vc] = max_v + 10_000_000

    rows_data: list[tuple[Any, ...]] = []
    for i in range(count):
        vals: list[Any] = []
        for c in cols:
            typ = col_types[c]
            if c in varying_cols:
                low = typ.lower()
                if low in ("int2", "int4", "int8", "smallint", "integer", "bigint"):
                    vals.append(int_bases[c] + i)
                elif low == "date" or "date" in c.lower():
                    vals.append((dt.date(2100, 1, 1) + dt.timedelta(days=i)).isoformat())
                elif low in ("float4", "float8", "numeric", "decimal"):
                    vals.append(10_000_000.0 + float(i))
                else:
                    vals.append(f"__sv_bench_{c}_{i}")
            elif c in template:
                vals.append(template[c])
            else:
                vals.append(_default_bench_value(c, typ, i))
        rows_data.append(tuple(vals))

    placeholders = ", ".join("%s" for _ in cols)
    ins_sql = f"INSERT INTO {fqn} ({col_sql}) VALUES ({placeholders})"
    pk_sql = ", ".join(common.qident(c) for c in pk_cols)
    non_pk_cols = [c for c in cols if c not in pk_cols and c not in varying_cols]
    upd_col = non_pk_cols[0] if non_pk_cols else (next((c for c in cols if c not in pk_cols), pk_cols[0]))
    q_upd = common.qident(upd_col)
    upsert_sql = f"{ins_sql} ON CONFLICT ({pk_sql}) DO UPDATE SET {q_upd} = EXCLUDED.{q_upd}"
    return cols, pk_cols, ins_sql, upsert_sql, rows_data


def _snapshot_sequences(conn: Any, schema: str, table: str, cols: Sequence[str]) -> list[tuple[str, int, bool]]:
    """Snapshot serial/identity sequences owned by `schema.table` and `p5_cutover_changelog_v1`."""
    fqn = f"{common.qident(schema)}.{common.qident(table)}"
    seq_names: list[str] = []
    with conn.cursor() as cur:
        for col in cols:
            cur.execute("SELECT pg_get_serial_sequence(%s, %s)", (fqn, col))
            r = cur.fetchone()
            if r and r[0]:
                seq_names.append(str(r[0]))
        cur.execute("SELECT pg_get_serial_sequence(%s, %s)", (common.CHANGELOG_TABLE_FQN, "seq"))
        r_chg = cur.fetchone()
        if r_chg and r_chg[0]:
            seq_names.append(str(r_chg[0]))
        out: list[tuple[str, int, bool]] = []
        for sname in sorted(set(seq_names)):
            cur.execute(f"SELECT last_value, is_called FROM {sname}")
            sr = cur.fetchone()
            if sr is not None:
                out.append((sname, int(sr[0]), bool(sr[1])))
        return out


def benchmark_changelog_trigger_overhead(
    *,
    pg_dsn: str,
    target_table: str | None = None,
    single_row_stmts: int = 1000,
    daily_max_batch_stmts: int | None = None,
    rounds: int = 5,
    max_per_stmt_ms: float = common.TRIGGER_OVERHEAD_MAX_PER_STMT_MS,
    max_daily_batch_sec: float = common.TRIGGER_OVERHEAD_MAX_DAILY_BATCH_SEC,
    require_trial_db: bool = False,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """CR r3 SA #5 + CR r4 #14: Non-destructive transactional changelog trigger overhead benchmark.

    - ONLY permits `sv_trial_*` (via CLI `require_trial_db=True`) or local `sv_test_*` (in unit tests).
      NEVER permits prod formal DB `stockvision`!
    - Supports ANY cutover table (`--table <schema.table>` or auto-selects the largest real daily-batch
      table in `sv_trial_*`) and measures the real largest single-day statement count from the table
      when `daily_max_batch_stmts` is not explicitly supplied.
    - Runs every disable/seed/benchmark pass inside a ROLLED-BACK transaction: NEVER truncates
      `sv_compat.p5_cutover_changelog_v1`, NEVER deletes existing rows, restores owned sequences, and
      verifies exact pre/post table count, changelog count, and trigger states!
    - Enforces absolute budgets: per-statement <= 0.2 ms AND largest daily batch <= 5.0 s (never auto-passes).
    """
    import statistics

    if psycopg is None:
        raise RuntimeError("psycopg is required for trigger overhead benchmark")
    _, dsn_db = assert_safe_benchmark_dsn(pg_dsn, require_trial_db=require_trial_db)
    if single_row_stmts <= 0 or rounds <= 0:
        raise ValueError("single_row_stmts and rounds must be > 0")
    if daily_max_batch_stmts is not None and daily_max_batch_stmts <= 0:
        raise ValueError("daily_max_batch_stmts must be > 0")

    with psycopg.connect(pg_dsn) as inspect_conn:
        with inspect_conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            live_db = str(cur.fetchone()[0])
        _assert_benchmark_db_name(live_db, require_trial_db=require_trial_db)

        if target_table and target_table.strip().lower() != "auto":
            parts = target_table.strip().split(".")
            if len(parts) != 2:
                raise ValueError(f"target_table must be '<schema>.<table>' or 'auto'; got {target_table!r}")
            schema, table = parts[0].strip(), parts[1].strip()
            common.qident(schema)
            common.qident(table)
            date_col, measured_max_day = _measure_table_real_max_daily_batch(inspect_conn, schema, table)
            table_selection = "explicit"
        else:
            schema, table, date_col, measured_max_day = _discover_largest_daily_batch_table(inspect_conn)
            table_selection = "auto_largest_daily_batch"

        if daily_max_batch_stmts is not None:
            eff_daily_batch = int(daily_max_batch_stmts)
            daily_batch_source = "explicit"
        elif measured_max_day > 0:
            eff_daily_batch = int(measured_max_day)
            daily_batch_source = "measured_from_table"
        else:
            raise ValueError(
                f"Cannot derive real daily_max_batch_stmts from empty/undated table {schema}.{table}; "
                "load trial data first or pass --daily-max-batch-stmts explicitly"
            )

        fqn = f"{common.qident(schema)}.{common.qident(table)}"
        cols, pk_cols, ins_sql, upsert_sql, rows_data = _build_synthetic_rows_for_table(
            inspect_conn, schema, table, single_row_stmts
        )

        with inspect_conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {fqn}")
            before_table_count = int(cur.fetchone()[0] or 0)
            cur.execute(f"SELECT COUNT(*) FROM {common.CHANGELOG_TABLE_FQN}")
            before_changelog_count = int(cur.fetchone()[0] or 0)
            cur.execute(
                """
                SELECT t.tgname, t.tgenabled::text
                  FROM pg_trigger t
                 WHERE t.tgrelid = %s::regclass
                   AND NOT t.tgisinternal
                   AND t.tgname = ANY(%s)
                """,
                (fqn, list(_BENCH_TRIGGER_NAMES)),
            )
            before_trigger_states = {str(n): str(e) for n, e in cur.fetchall()}
        missing_trgs = [t for t in _BENCH_TRIGGER_NAMES if t not in before_trigger_states]
        if missing_trgs:
            raise RuntimeError(f"Target table {schema}.{table} missing changelog trigger(s): {missing_trgs}")
        disabled_trgs = [t for t, st in before_trigger_states.items() if st != "O"]
        if disabled_trgs:
            raise RuntimeError(f"Target table {schema}.{table} has disabled changelog trigger(s): {disabled_trgs}")

        saved_seqs = _snapshot_sequences(inspect_conn, schema, table, cols)

    def _toggle_triggers(conn: Any, enable: bool) -> None:
        action = "ENABLE" if enable else "DISABLE"
        for trg in _BENCH_TRIGGER_NAMES:
            conn.execute(f"ALTER TABLE {fqn} {action} TRIGGER {common.qident(trg)}")

    def _run_single_insert(enable: bool, *, verify_trigger_fired: bool = False) -> float:
        with psycopg.connect(pg_dsn, autocommit=False) as conn:
            try:
                if not enable:
                    _toggle_triggers(conn, False)
                t0 = time.perf_counter()
                with conn.cursor() as cur:
                    for row in rows_data:
                        cur.execute(ins_sql, row, prepare=True)
                elapsed = time.perf_counter() - t0
                if verify_trigger_fired and enable:
                    with conn.cursor() as cur:
                        cur.execute(f"SELECT COUNT(*) FROM {common.CHANGELOG_TABLE_FQN}")
                        in_tx_chg = int(cur.fetchone()[0] or 0)
                    if in_tx_chg - before_changelog_count < single_row_stmts:
                        raise RuntimeError(
                            f"insert_trigger_did_not_fire:expected>={single_row_stmts}:got={in_tx_chg - before_changelog_count}"
                        )
                return elapsed
            finally:
                conn.rollback()

    def _run_single_upsert(enable: bool, *, verify_trigger_fired: bool = False) -> float:
        with psycopg.connect(pg_dsn, autocommit=False) as conn:
            try:
                _toggle_triggers(conn, False)
                with conn.cursor() as cur:
                    cur.executemany(ins_sql, rows_data)
                if enable:
                    _toggle_triggers(conn, True)
                t0 = time.perf_counter()
                with conn.cursor() as cur:
                    for row in rows_data:
                        cur.execute(upsert_sql, row, prepare=True)
                elapsed = time.perf_counter() - t0
                if verify_trigger_fired and enable:
                    with conn.cursor() as cur:
                        cur.execute(f"SELECT COUNT(*) FROM {common.CHANGELOG_TABLE_FQN}")
                        in_tx_chg = int(cur.fetchone()[0] or 0)
                    if in_tx_chg - before_changelog_count < single_row_stmts:
                        raise RuntimeError(
                            f"upsert_trigger_did_not_fire:expected>={single_row_stmts}:got={in_tx_chg - before_changelog_count}"
                        )
                return elapsed
            finally:
                conn.rollback()

    def _server_trigger_ms(sql: str, *, seed: bool) -> float:
        """Trigger time as PG itself reports it. The client difference also carries the proxy's network jitter."""
        sample = rows_data[: min(200, len(rows_data))]
        total = 0.0
        with psycopg.connect(pg_dsn, autocommit=False) as conn:
            try:
                with conn.cursor() as cur:
                    if seed:
                        cur.executemany(ins_sql, sample)
                    for row in sample:
                        cur.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql}", row)
                        plan = cur.fetchone()[0]
                        plan = json.loads(plan) if isinstance(plan, str) else plan
                        total += sum(
                            float(t["Time"]) for t in plan[0].get("Triggers", ()) if t.get("Trigger Name") in _BENCH_TRIGGER_NAMES
                        )
                return round(total / len(sample), 6)
            finally:
                conn.rollback()

    results: dict[str, dict[str, Any]] = {}
    all_ok = True
    try:
        for op_name, fn in (("single_row_insert", _run_single_insert), ("single_row_upsert", _run_single_upsert)):
            fn(False)
            fn(True, verify_trigger_fired=True)
            wo: list[float] = []
            wi: list[float] = []
            for r in range(rounds):
                if r % 2 == 0:
                    wo.append(fn(False))
                    wi.append(fn(True))
                else:
                    wi.append(fn(True))
                    wo.append(fn(False))
            med_wo = statistics.median(wo)
            med_wi = statistics.median(wi)
            delta_sec = max(0.0, med_wi - med_wo)
            per_stmt_ms = round((delta_sec * 1000.0) / float(single_row_stmts), 6)
            daily_batch_sec = round((delta_sec / float(single_row_stmts)) * float(eff_daily_batch), 4)
            server_ms = _server_trigger_ms(
                ins_sql if op_name == "single_row_insert" else upsert_sql, seed=op_name != "single_row_insert"
            )
            server_batch_sec = round(server_ms * eff_daily_batch / 1000.0, 4)
            per_stmt_ok = max(per_stmt_ms, server_ms) <= max_per_stmt_ms
            daily_batch_ok = max(daily_batch_sec, server_batch_sec) <= max_daily_batch_sec
            op_ok = per_stmt_ok and daily_batch_ok
            if not op_ok:
                all_ok = False
            results[op_name] = {
                "stmts_measured": single_row_stmts,
                "daily_max_batch_stmts": eff_daily_batch,
                "median_without_trigger_ms": round(med_wo * 1000.0, 3),
                "median_with_trigger_ms": round(med_wi * 1000.0, 3),
                "overhead_per_stmt_ms": per_stmt_ms,
                "server_trigger_ms_per_stmt": server_ms,
                "client_noise_ms_per_stmt": round((max(wo) - min(wo)) * 1000.0 / single_row_stmts, 6),
                "max_per_stmt_ms": max_per_stmt_ms,
                "per_stmt_ok": per_stmt_ok,
                "projected_daily_batch_overhead_sec": daily_batch_sec,
                "max_daily_batch_sec": max_daily_batch_sec,
                "daily_batch_ok": daily_batch_ok,
                "ok": op_ok,
            }
    finally:
        with psycopg.connect(pg_dsn, autocommit=True) as rc:
            with rc.cursor() as cur:
                for sname, last_val, is_called in saved_seqs:
                    cur.execute("SELECT setval(%s, %s, %s)", (sname, last_val, is_called))
                cur.execute(f"SELECT COUNT(*) FROM {fqn}")
                after_table_count = int(cur.fetchone()[0] or 0)
                cur.execute(f"SELECT COUNT(*) FROM {common.CHANGELOG_TABLE_FQN}")
                after_changelog_count = int(cur.fetchone()[0] or 0)
                cur.execute(
                    """
                    SELECT t.tgname, t.tgenabled::text
                      FROM pg_trigger t
                     WHERE t.tgrelid = %s::regclass
                       AND NOT t.tgisinternal
                       AND t.tgname = ANY(%s)
                    """,
                    (fqn, list(_BENCH_TRIGGER_NAMES)),
                )
                after_trigger_states = {str(n): str(e) for n, e in cur.fetchall()}

    restored_cleanly = (
        after_table_count == before_table_count
        and after_changelog_count == before_changelog_count
        and after_trigger_states == before_trigger_states
    )
    if not restored_cleanly:
        raise RuntimeError(
            f"benchmark_restore_verification_failed:table={before_table_count}->{after_table_count}:"
            f"changelog={before_changelog_count}->{after_changelog_count}:triggers={after_trigger_states}"
        )

    receipt: dict[str, Any] = {
        "schema_version": "stockvision-p5-trigger-overhead-benchmark-v1",
        "git_sha": common.git_head_sha(),
        "measured_at_utc": common.utc_now_iso(),
        "database_name": live_db or dsn_db,
        "target_table": f"{schema}.{table}",
        "table_selection": table_selection,
        "date_column": date_col,
        "pk_columns": pk_cols,
        "daily_max_batch_stmts": eff_daily_batch,
        "daily_max_batch_source": daily_batch_source,
        "measured_table_max_daily_rows": measured_max_day,
        "non_destructive_rollback": True,
        "restored_cleanly": restored_cleanly,
        "before_table_count": before_table_count,
        "after_table_count": after_table_count,
        "before_changelog_count": before_changelog_count,
        "after_changelog_count": after_changelog_count,
        "max_per_stmt_ms": max_per_stmt_ms,
        "max_daily_batch_sec": max_daily_batch_sec,
        "operations": results,
        "ok": all_ok,
        "status": "PASS" if all_ok else "BUDGET_EXCEEDED",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 2: Recapture schemas, rebuild PG DDL+triggers, run 6-domain ordered adaptive export/import/verify, measure working set, install changelog triggers, or benchmark trigger overhead on sv_trial_*."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Plan + fresh DDL rebuild only (default)")
    mode_grp.add_argument("--apply", action="store_true", help="Run export -> import -> verify -> changelog triggers")
    mode_grp.add_argument(
        "--benchmark-triggers",
        action="store_true",
        help="CR r4 #14: Run non-destructive changelog trigger overhead benchmark on sv_trial_* ONLY (restores via ROLLBACK)",
    )
    p.add_argument("--mode", choices=("local-rehearsal", "prod"), default="local-rehearsal")
    p.add_argument("--go", action="store_true", help="Explicit Wei-go confirmation for --mode prod --apply")
    p.add_argument("--trial", action="store_true", help="1/2 Trial import mode: enforces target DB sv_trial_20270102 (SA #7)")
    p.add_argument("--formal-db", default=None, help="Target Cloud SQL DB (stockvision for cutover; sv_trial_* for --trial / --benchmark-triggers)")
    p.add_argument("--formal-proxy-port", type=int, default=None, help="Local cloud-sql-proxy TCP port for --mode prod --apply or --benchmark-triggers")
    p.add_argument("--prod-schema-dir", type=Path, default=None, help="Directory of prod D1 logical schemas captured via capture_prod_schema.py")
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--allow-custom-order", action="store_true")
    p.add_argument("--work-dir", type=Path, default=None)
    p.add_argument("--sqlite-dir", type=Path, default=None)
    p.add_argument("--pg-dsn", default=None, help="Local test/trial PG16 DSN (or set CLOUDSQL_TEST_PG_DSN)")
    p.add_argument("--rev", default="HEAD")
    p.add_argument("--deny-periods-json", type=Path, default=None)
    p.add_argument("--no-require-deny-period-valid", action="store_true")
    p.add_argument("--no-install-changelog", action="store_true")
    p.add_argument("--scheduler-json", type=Path, default=None)
    p.add_argument("--freeze-receipt", type=Path, default=None, help="Phase 1 FROZEN_OK receipt; mandatory for stockvision")
    p.add_argument("--allow-sunday", action="store_true", help="Allow Sun 09:30-13:30 TW export with fresh PAUSED drain proof (CR #21/#22)")
    p.add_argument("--sunday-drain-proof", type=Path, default=None, help="Fresh (<=30m) Cloud Scheduler PAUSED JSON proof for --allow-sunday")
    p.add_argument(
        "--benchmark-table",
        "--table",
        dest="benchmark_table",
        default="auto",
        help="Target '<schema>.<table>' or 'auto' (largest daily-batch table) for --benchmark-triggers",
    )
    p.add_argument("--single-row-stmts", type=int, default=1000, help="Prepared single-row statements per round for --benchmark-triggers")
    p.add_argument("--daily-max-batch-stmts", type=int, default=None, help="Override real daily max batch count for --benchmark-triggers (default: measured from table)")
    p.add_argument("--benchmark-rounds", type=int, default=5, help="Interleaved measurement rounds for --benchmark-triggers")
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        if args.benchmark_triggers:
            if args.formal_proxy_port is not None:
                target_db = str(args.formal_db or common.TRIAL_FORMAL_DB_NAME).strip()
                _assert_benchmark_db_name(target_db, require_trial_db=True)
                bench_dsn = _build_formal_proxy_dsn(args.formal_proxy_port, target_db)
            else:
                bench_dsn = args.pg_dsn or os.environ.get("CLOUDSQL_TEST_PG_DSN") or ""
                if not bench_dsn:
                    raise ValueError("--benchmark-triggers requires --formal-proxy-port (with --formal-db sv_trial_*) or --pg-dsn pointing to sv_trial_*")
            receipt = benchmark_changelog_trigger_overhead(
                pg_dsn=bench_dsn,
                target_table=args.benchmark_table,
                single_row_stmts=args.single_row_stmts,
                daily_max_batch_stmts=args.daily_max_batch_stmts,
                rounds=args.benchmark_rounds,
                require_trial_db=True,
                out_path=args.out,
            )
            print(json.dumps(receipt, indent=2, ensure_ascii=False))
            return 0 if receipt["ok"] else 2

        if args.work_dir is None:
            raise ValueError("--work-dir is required unless --benchmark-triggers is specified")
        domains = [d.strip() for d in args.domains.split(",") if d.strip()]
        pg_dsn = args.pg_dsn or os.environ.get("CLOUDSQL_TEST_PG_DSN")
        deny_periods: list[dict[str, Any]] = []
        if args.deny_periods_json is not None:
            raw = json.loads(args.deny_periods_json.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                deny_periods = raw
            elif isinstance(raw, dict):
                deny_periods = raw.get("denyMaintenancePeriods") or (raw.get("settings") or {}).get("denyMaintenancePeriods") or []

        receipt = run_export_import(
            domains=domains,
            mode=args.mode,
            apply=bool(args.apply),
            go=bool(args.go),
            is_trial=bool(args.trial),
            formal_db=args.formal_db,
            formal_proxy_port=args.formal_proxy_port,
            prod_schema_dir=args.prod_schema_dir,
            allow_custom_order=bool(args.allow_custom_order),
            work_dir=args.work_dir,
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            rev=args.rev,
            deny_periods=deny_periods,
            require_deny_period_valid=not args.no_require_deny_period_valid,
            install_changelog=not args.no_install_changelog,
            allow_sunday=bool(args.allow_sunday),
            sunday_drain_proof=args.sunday_drain_proof,
            scheduler_json=args.scheduler_json,
            freeze_receipt=(
                json.loads(args.freeze_receipt.read_text(encoding="utf-8")) if args.freeze_receipt is not None else None
            ),
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
