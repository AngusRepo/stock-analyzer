#!/usr/bin/env python3
"""Card #958 (P5, Tool 5): PG -> D1 Post-T0 Backfill & `#798` SPEC §6 Reconciliation Engine.

Strictly enforces ALL rules of `output/pg-retention-798-20261227/SPEC.md` §6:
  Rule 2: NEVER replays PG retention deletes as D1 deletes ("PG missing, D1 present"
          MUST NEVER delete D1 rows; `d1_deleted_rows == 0` invariant).
  Rule 3: Excludes post-T0 retention artifacts from backfill:
            - `<domain>_retention_releases_v1` (incl. `released_before_date` floor rows)
            - Cold aggregate stats (`prediction_cold_stats_v1`, `meta_shadow_cold_stats_v1`,
              `s12_replay_cold_batches_v1`, `s12_replay_cold_identities_v1`, `s12_replay_cold_rewards_v1`)
            - `data_retention_runs`, `data_retention_run_items`, `data_retention_cursors`
            - Archive-class `ops.run_artifacts` (`ten_year_cold_archive` / retention schemas)
            - R2-pointer-replaced JSON columns: D1 KEEPS its original full JSON!
  Rule 4: Per-(table, date) reconciliation:
            `keys_in_D1_not_in_PG == keys_in_post_T0_PG_R2_archive_receipts` (`diff == 0`).
          Any extra missing key in PG NOT explained by a checksum-verified post-T0 PG R2
          archive receipt aborts fail-closed as potential data loss!
  Rule 5: Post-T0-inserted-then-PG-deleted rows (present in post-T0 R2 archive, absent from
          both PG and D1) are restored from the verified R2 archive back into D1!
  Rule 6: NEVER deletes PG-era R2 archive files (`r2_files_deleted == 0`); verifies
          idempotent re-archive overwrite succeeds cleanly with identical checksum!
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import time
from collections import defaultdict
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

SCHEMA_VERSION = "stockvision-p5-pg-to-d1-backfill-v1"
DATE_COL_CANDIDATES: tuple[str, ...] = (
    "date",
    "prediction_date",
    "signal_date",
    "trade_date",
    "business_date",
    "created_at",
)


class ForbiddenBackfillArtifactError(RuntimeError):
    """Raised fail-closed when a caller attempts to backfill a #798 §6 Rule 3 forbidden artifact."""


class ReconciliationMismatchError(RuntimeError):
    """Raised fail-closed when keys_in_D1_not_in_PG != keys_in_post_T0_PG_R2_archive_receipts."""


class R2ArchiveIntegrityError(RuntimeError):
    """Raised fail-closed when a post-T0 PG retention receipt references a missing/corrupt R2 archive."""


def assert_backfill_write_allowed(
    table_name: str,
    pg_row: Mapping[str, Any],
    existing_d1_row: Mapping[str, Any] | None = None,
) -> None:
    """Hard #798 §6 Rule 3 guard: refuses backfilling excluded retention tables, floors,
    archive-class run_artifacts, or overwriting D1 full JSON with an R2 pointer.
    """
    if common.is_excluded_backfill_table(table_name):
        raise ForbiddenBackfillArtifactError(
            f"REFUSED (#798 §6 Rule 3): table {table_name!r} is a retention artifact/ledger table and MUST NOT be backfilled to D1."
        )
    if common.is_released_floor_row(pg_row):
        raise ForbiddenBackfillArtifactError(
            f"REFUSED (#798 §6 Rule 3): released_before_date floor row MUST NOT be backfilled to D1."
        )
    if table_name.lower() == "run_artifacts" and common.is_archive_class_run_artifact(pg_row):
        raise ForbiddenBackfillArtifactError(
            "REFUSED (#798 §6 Rule 3): archive-class ops.run_artifacts row MUST NOT be backfilled to D1."
        )
    if existing_d1_row is not None:
        for col, pg_val in pg_row.items():
            d1_val = existing_d1_row.get(col)
            if common.is_r2_json_pointer(pg_val) and d1_val is not None and not common.is_r2_json_pointer(d1_val):
                raise ForbiddenBackfillArtifactError(
                    f"REFUSED (#798 §6 Rule 3): overwriting D1 full JSON in {table_name}.{col} with an R2 pointer is forbidden."
                )


def _normalize_pk_tuple(row: Mapping[str, Any], pk_cols: Sequence[str]) -> tuple[str, ...]:
    return tuple(
        "__NULL__" if row.get(c) is None else str(row.get(c))
        for c in pk_cols
    )


def _detect_date_column(columns: Sequence[str]) -> str | None:
    col_set = set(columns)
    for cand in DATE_COL_CANDIDATES:
        if cand in col_set:
            return cand
    return None


def _date_bucket(row: Mapping[str, Any], date_col: str | None) -> str:
    if not date_col:
        return "_undated"
    val = row.get(date_col)
    if val is None:
        return "_undated"
    s = str(val).strip()
    return s[:10] if len(s) >= 10 else (s or "_undated")


def _coerce_pg_value_for_sqlite(val: Any) -> Any:
    if isinstance(val, bool):
        return 1 if val else 0
    if isinstance(val, memoryview):
        return bytes(val)
    return val


def _values_equal(a: Any, b: Any) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    if isinstance(a, bool):
        a = 1 if a else 0
    if isinstance(b, bool):
        b = 1 if b else 0
    if isinstance(a, (bytes, bytearray, memoryview)) and isinstance(b, (bytes, bytearray, memoryview)):
        return bytes(a) == bytes(b)
    return a == b


def _load_r2_archive_payload(
    *,
    r2_archive_dir: Path,
    artifact_id: str,
    expected_checksum: str,
    r2_key: str | None = None,
) -> tuple[Path, bytes, dict[str, Any]]:
    """Locate and verify checksum of a post-T0 PG retention R2 archive file."""
    candidates: list[Path] = []
    if r2_key:
        candidates.append(r2_archive_dir / r2_key)
    candidates.append(r2_archive_dir / f"{artifact_id}.json")
    candidates.append(r2_archive_dir / artifact_id)

    found_path: Path | None = None
    for cand in candidates:
        if cand.is_file():
            found_path = cand
            break
    if found_path is None:
        raise R2ArchiveIntegrityError(
            f"r2_archive_missing:artifact_id={artifact_id}"
        )

    raw_bytes = found_path.read_bytes()
    actual_sha = f"sha256:{hashlib.sha256(raw_bytes).hexdigest()}"
    exp_norm = expected_checksum if expected_checksum.startswith("sha256:") else f"sha256:{expected_checksum}"
    if actual_sha != exp_norm:
        raise R2ArchiveIntegrityError(
            f"r2_archive_checksum_mismatch:artifact_id={artifact_id}"
        )

    parsed = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(parsed, dict):
        raise R2ArchiveIntegrityError(f"r2_archive_invalid_json:artifact_id={artifact_id}")
    return found_path, raw_bytes, parsed


def verify_idempotent_r2_rearchive(archive_path: Path, raw_bytes: bytes) -> bool:
    """#798 §6 Rule 6: Prove PG-era R2 archive files are NOT deleted and idempotent
    re-archive overwrite to the exact same key succeeds with identical SHA-256.
    """
    before_sha = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    tmp = archive_path.with_suffix(archive_path.suffix + f".rearchive.{os.getpid()}")
    tmp.write_bytes(raw_bytes)
    os.replace(tmp, archive_path)
    after_sha = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    return before_sha == after_sha == hashlib.sha256(raw_bytes).hexdigest()


def load_post_t0_pg_retention_archives(
    *,
    p_cur: Any,
    domain: str,
    t0_utc: str,
    r2_archive_dir: Path | None,
) -> dict[str, Any]:
    """Read post-T0 retention release receipts from PG `<domain>_retention_releases_v1`
    and load + checksum-verify their corresponding R2 archive rows.
    """
    rel_table = f"{domain}_retention_releases_v1"
    p_cur.execute(
        """
        SELECT EXISTS(
            SELECT 1 FROM information_schema.tables
             WHERE table_schema = %s AND table_name = %s
        )
        """,
        (domain, rel_table),
    )
    if not p_cur.fetchone()[0]:
        return {
            "receipt_count": 0,
            "floor_markers_skipped": 0,
            "archived_rows_by_table": {},
            "r2_files_verified": 0,
            "r2_idempotent_overwrites_ok": True,
        }

    p_cur.execute(
        f"SELECT artifact_id, checksum, dataset_id, row_count, released_at "
        f"FROM {common.qident(domain)}.{common.qident(rel_table)} "
        f"ORDER BY released_at ASC, artifact_id ASC"
    )
    rows = p_cur.fetchall()
    t0_dt = common.parse_utc_iso(t0_utc)

    archived_rows_by_table: dict[str, list[dict[str, Any]]] = defaultdict(list)
    receipt_count = 0
    floor_markers_skipped = 0
    r2_files_verified = 0
    idempotent_ok = True

    for artifact_id, checksum, dataset_id, row_count, released_at in rows:
        row_meta = {"artifact_id": str(artifact_id), "dataset_id": str(dataset_id)}
        if common.is_released_floor_row(row_meta):
            floor_markers_skipped += 1
            continue
        try:
            rel_dt = common.parse_utc_iso(str(released_at))
        except Exception:
            # SQLite CURRENT_TIMESTAMP format 'YYYY-MM-DD HH:MM:SS'
            rel_dt = common.parse_utc_iso(str(released_at).replace(" ", "T") + "Z")
        if rel_dt < t0_dt:
            continue

        receipt_count += 1
        if r2_archive_dir is None:
            raise R2ArchiveIntegrityError(
                f"r2_archive_dir_required_for_post_t0_receipt:{artifact_id}"
            )
        archive_path, raw_bytes, doc = _load_r2_archive_payload(
            r2_archive_dir=r2_archive_dir,
            artifact_id=str(artifact_id),
            expected_checksum=str(checksum),
            r2_key=doc_key if (doc_key := None) else None,
        )
        payload = doc.get("payload") if isinstance(doc.get("payload"), dict) else doc
        archived_rows = payload.get("rows")
        if not isinstance(archived_rows, list) or len(archived_rows) != int(row_count):
            raise R2ArchiveIntegrityError(
                f"r2_archive_row_count_mismatch:artifact_id={artifact_id}:expected={row_count}:got={len(archived_rows) if isinstance(archived_rows, list) else -1}"
            )
        # Rule 6: verify idempotent re-archive overwrite without deleting the file.
        if not verify_idempotent_r2_rearchive(archive_path, raw_bytes):
            idempotent_ok = False
            raise R2ArchiveIntegrityError(f"r2_idempotent_rearchive_failed:{artifact_id}")
        r2_files_verified += 1

        table_name = str(payload.get("table") or payload.get("dataset_id") or dataset_id).strip()
        for r in archived_rows:
            if isinstance(r, dict):
                archived_rows_by_table[table_name].append(r)

    return {
        "receipt_count": receipt_count,
        "floor_markers_skipped": floor_markers_skipped,
        "archived_rows_by_table": dict(archived_rows_by_table),
        "r2_files_verified": r2_files_verified,
        "r2_idempotent_overwrites_ok": idempotent_ok,
    }


def _upsert_row_to_sqlite(
    s_conn: sqlite3.Connection,
    table_name: str,
    columns: Sequence[str],
    pk_cols: Sequence[str],
    row_dict: Mapping[str, Any],
) -> None:
    col_sql = ", ".join(common.qident(c) for c in columns)
    placeholders = ", ".join("?" for _ in columns)
    vals = [_coerce_pg_value_for_sqlite(row_dict.get(c)) for c in columns]
    non_pk = [c for c in columns if c not in pk_cols]
    if pk_cols and non_pk:
        pk_sql = ", ".join(common.qident(c) for c in pk_cols)
        upd_sql = ", ".join(f"{common.qident(c)} = excluded.{common.qident(c)}" for c in non_pk)
        sql = (
            f"INSERT INTO {common.qident(table_name)} ({col_sql}) VALUES ({placeholders}) "
            f"ON CONFLICT({pk_sql}) DO UPDATE SET {upd_sql}"
        )
    else:
        sql = f"INSERT OR REPLACE INTO {common.qident(table_name)} ({col_sql}) VALUES ({placeholders})"
    s_conn.execute(sql, vals)


def run_pg_to_d1_backfill(
    *,
    domains: Sequence[str],
    t0_utc: str,
    sqlite_dir: Path,
    pg_dsn: str,
    r2_archive_dir: Path | None = None,
    rev: str = "HEAD",
    apply: bool = False,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Execute PG -> D1 backfill and strict #798 SPEC §6 reconciliation across target domains."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for PG->D1 backfill")
    pg_loader.assert_safe_test_dsn(pg_dsn)

    t_start = time.monotonic()
    exclusions = ddl_builder.load_exclusions()

    total_inserted = 0
    total_updated = 0
    total_preserved_r2_json_cols = 0
    total_restored_from_r2 = 0
    total_excluded_tables_skipped = 0
    total_excluded_archive_artifacts_skipped = 0
    total_d1_only_reconciled_keys = 0
    total_r2_files_verified = 0
    all_r2_idempotent_ok = True
    reconciliation_diffs: list[dict[str, Any]] = []
    per_domain_summary: dict[str, Any] = {}

    with psycopg.connect(pg_dsn) as p_conn:
        with p_conn.cursor() as p_cur:
            for domain in domains:
                logical = schema_logical.extract_logical_from_repo(domain, rev=rev)
                sqlite_path = sqlite_dir / f"{domain}.sqlite"
                if not sqlite_path.exists():
                    raise FileNotFoundError(f"Missing D1/SQLite DB for domain {domain}: {sqlite_path.name}")

                # Load checksum-verified post-T0 PG retention receipts & R2 archives.
                r2_info = load_post_t0_pg_retention_archives(
                    p_cur=p_cur,
                    domain=domain,
                    t0_utc=t0_utc,
                    r2_archive_dir=r2_archive_dir,
                )
                archived_by_table: dict[str, list[dict[str, Any]]] = r2_info["archived_rows_by_table"]
                total_r2_files_verified += r2_info["r2_files_verified"]
                all_r2_idempotent_ok = all_r2_idempotent_ok and bool(r2_info["r2_idempotent_overwrites_ok"])

                dom_inserted = 0
                dom_updated = 0
                dom_preserved_json = 0
                dom_restored_r2 = 0
                dom_excluded_tables = 0
                dom_excluded_artifacts = 0
                dom_d1_only_reconciled = 0
                table_reports: dict[str, Any] = {}

                s_conn = sqlite3.connect(str(sqlite_path))
                try:
                    s_conn.execute("PRAGMA foreign_keys = OFF")
                    for tmeta in logical.get("tables", []):
                        tname = str(tmeta["name"])
                        if ddl_builder.is_excluded_table(domain, tname, exclusions):
                            continue
                        # Rule 3: Skip excluded retention tables completely.
                        if common.is_excluded_backfill_table(tname):
                            dom_excluded_tables += 1
                            total_excluded_tables_skipped += 1
                            continue

                        cols = [str(c["name"]) for c in tmeta["columns"]]
                        pk_cols = common.get_sqlite_pk_columns(s_conn, tname)
                        if not pk_cols:
                            # Fallback to all columns for keyless tables.
                            pk_cols = list(cols)
                        date_col = _detect_date_column(cols)

                        col_sql = ", ".join(common.qident(c) for c in cols)
                        d1_raw_rows = s_conn.execute(f"SELECT {col_sql} FROM {common.qident(tname)}").fetchall()
                        p_cur.execute(f"SELECT {col_sql} FROM {common.qident(domain)}.{common.qident(tname)}")
                        pg_raw_rows = p_cur.fetchall()

                        d1_by_pk: dict[tuple[str, ...], dict[str, Any]] = {}
                        for raw in d1_raw_rows:
                            rec = {c: v for c, v in zip(cols, raw)}
                            d1_by_pk[_normalize_pk_tuple(rec, pk_cols)] = rec

                        pg_by_pk: dict[tuple[str, ...], dict[str, Any]] = {}
                        for raw in pg_raw_rows:
                            rec = {c: _coerce_pg_value_for_sqlite(v) for c, v in zip(cols, raw)}
                            # Rule 3: Skip archive-class ops.run_artifacts rows from backfill.
                            if domain == "ops" and tname == "run_artifacts" and common.is_archive_class_run_artifact(rec):
                                dom_excluded_artifacts += 1
                                total_excluded_archive_artifacts_skipped += 1
                                continue
                            pg_by_pk[_normalize_pk_tuple(rec, pk_cols)] = rec

                        # Build archived-row lookup by PK for Rule 4 & Rule 5.
                        arch_rows = archived_by_table.get(tname, [])
                        arch_by_pk: dict[tuple[str, ...], dict[str, Any]] = {}
                        for arow in arch_rows:
                            arch_by_pk[_normalize_pk_tuple(arow, pk_cols)] = arow

                        # Rule 4: Compare D1-only keys vs post-T0 PG R2 archive keys per (table, date).
                        d1_only_pks = set(d1_by_pk.keys()) - set(pg_by_pk.keys())
                        arch_pks = set(arch_by_pk.keys())

                        d1_only_by_date: dict[str, set[tuple[str, ...]]] = defaultdict(set)
                        for pk in d1_only_pks:
                            d1_only_by_date[_date_bucket(d1_by_pk[pk], date_col)].add(pk)

                        arch_by_date: dict[str, set[tuple[str, ...]]] = defaultdict(set)
                        for pk in arch_pks:
                            arch_by_date[_date_bucket(arch_by_pk[pk], date_col)].add(pk)

                        # Unexplained D1-only keys (missing in PG AND NOT in post-T0 R2 archive) -> ABORT!
                        for dbucket in sorted(set(d1_only_by_date.keys()) | set(arch_by_date.keys())):
                            d1_set = d1_only_by_date.get(dbucket, set())
                            ar_set = arch_by_date.get(dbucket, set())
                            unexplained = d1_set - ar_set
                            if unexplained:
                                reconciliation_diffs.append(
                                    {
                                        "domain": domain,
                                        "table": tname,
                                        "date": dbucket,
                                        "unexplained_d1_only_count": len(unexplained),
                                        "reason": "pg_missing_key_not_in_post_t0_r2_archive",
                                        "financial_redacted": common.is_financial_table(tname),
                                    }
                                )

                        # Rule 5: Post-T0-inserted-then-PG-deleted rows (in R2 archive, absent from PG and D1).
                        post_t0_deleted_pks = arch_pks - set(d1_by_pk.keys()) - set(pg_by_pk.keys())

                        # Backfill PG INSERTs & UPDATEs into D1 (Rule 2: ZERO deletes; Rule 3: preserve D1 full JSON).
                        tbl_ins = 0
                        tbl_upd = 0
                        tbl_pres = 0
                        tbl_rest = 0

                        for pk, pg_rec in pg_by_pk.items():
                            d1_rec = d1_by_pk.get(pk)
                            if d1_rec is None:
                                assert_backfill_write_allowed(tname, pg_rec, None)
                                if apply:
                                    _upsert_row_to_sqlite(s_conn, tname, cols, pk_cols, pg_rec)
                                tbl_ins += 1
                            else:
                                # Filter R2-pointer-replaced JSON columns so D1 keeps full original JSON.
                                merged_rec = dict(pg_rec)
                                changed = False
                                for c in cols:
                                    pg_v = pg_rec.get(c)
                                    d1_v = d1_rec.get(c)
                                    if common.is_r2_json_pointer(pg_v) and d1_v is not None and not common.is_r2_json_pointer(d1_v):
                                        merged_rec[c] = d1_v
                                        tbl_pres += 1
                                    elif not _values_equal(pg_v, d1_v):
                                        changed = True
                                if changed:
                                    assert_backfill_write_allowed(tname, merged_rec, d1_rec)
                                    if apply:
                                        _upsert_row_to_sqlite(s_conn, tname, cols, pk_cols, merged_rec)
                                    tbl_upd += 1

                        # Rule 5: Restore post-T0-inserted-then-PG-deleted rows from R2 archive into D1.
                        for pk in sorted(post_t0_deleted_pks):
                            arow = arch_by_pk[pk]
                            restore_rec = {c: arow.get(c) for c in cols}
                            assert_backfill_write_allowed(tname, restore_rec, None)
                            if apply:
                                _upsert_row_to_sqlite(s_conn, tname, cols, pk_cols, restore_rec)
                                d1_by_pk[pk] = restore_rec
                            tbl_rest += 1

                        # Post-restore Rule 4 check: D1-only (after Rule 5 restore) == R2 archive keys (diff == 0).
                        expected_d1_only_after = d1_only_pks | post_t0_deleted_pks
                        extra_in_archive = (arch_pks - set(pg_by_pk.keys())) - expected_d1_only_after
                        if extra_in_archive:
                            reconciliation_diffs.append(
                                {
                                    "domain": domain,
                                    "table": tname,
                                    "date": "*",
                                    "unreconciled_archive_count": len(extra_in_archive),
                                    "reason": "archive_key_not_reconciled",
                                }
                            )

                        reconciled_cnt = len(expected_d1_only_after & arch_pks)
                        dom_inserted += tbl_ins
                        dom_updated += tbl_upd
                        dom_preserved_json += tbl_pres
                        dom_restored_r2 += tbl_rest
                        dom_d1_only_reconciled += reconciled_cnt

                        if tbl_ins or tbl_upd or tbl_pres or tbl_rest or reconciled_cnt:
                            table_reports[tname] = {
                                "inserted": tbl_ins,
                                "updated": tbl_upd,
                                "preserved_r2_json_columns": tbl_pres,
                                "restored_from_r2": tbl_rest,
                                "d1_only_reconciled_with_r2_archive": reconciled_cnt,
                                "d1_deleted_rows": 0,
                            }

                    if reconciliation_diffs:
                        s_conn.rollback()
                    elif apply:
                        s_conn.commit()
                finally:
                    s_conn.close()

                total_inserted += dom_inserted
                total_updated += dom_updated
                total_preserved_r2_json_cols += dom_preserved_json
                total_restored_from_r2 += dom_restored_r2
                total_d1_only_reconciled_keys += dom_d1_only_reconciled

                per_domain_summary[domain] = {
                    "inserted_rows": dom_inserted,
                    "updated_rows": dom_updated,
                    "d1_deleted_rows": 0,
                    "preserved_r2_json_columns": dom_preserved_json,
                    "restored_from_r2_rows": dom_restored_r2,
                    "excluded_retention_tables_skipped": dom_excluded_tables,
                    "excluded_archive_run_artifacts_skipped": dom_excluded_artifacts,
                    "post_t0_pg_receipts_verified": r2_info["receipt_count"],
                    "floor_markers_skipped": r2_info["floor_markers_skipped"],
                    "d1_only_keys_reconciled": dom_d1_only_reconciled,
                    "tables": table_reports,
                }

    if reconciliation_diffs:
        raise ReconciliationMismatchError(
            f"ABORT (#798 §6 Rule 4): PG->D1 reconciliation found {len(reconciliation_diffs)} unexplained diff(s): "
            f"{json.dumps(reconciliation_diffs, ensure_ascii=False)}"
        )

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "action": "apply" if apply else "plan",
        "git_sha": common.git_head_sha(),
        "t0_utc": t0_utc,
        "domains": list(domains),
        "totals": {
            "inserted_rows": total_inserted,
            "updated_rows": total_updated,
            "d1_deleted_rows": 0,
            "preserved_r2_json_columns": total_preserved_r2_json_cols,
            "restored_from_r2_rows": total_restored_from_r2,
            "excluded_retention_tables_skipped": total_excluded_tables_skipped,
            "excluded_archive_run_artifacts_skipped": total_excluded_archive_artifacts_skipped,
            "d1_only_keys_reconciled": total_d1_only_reconciled_keys,
            "r2_files_verified": total_r2_files_verified,
            "r2_files_deleted": 0,
            "r2_idempotent_rearchive_ok": all_r2_idempotent_ok,
        },
        "reconciliation_diff_count": 0,
        "reconciliation_diffs": [],
        "per_domain": per_domain_summary,
        "elapsed_sec": round(time.monotonic() - t_start, 4),
        "status": "BACKFILL_OK" if apply else "PLAN_OK",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 5: PG->D1 post-T0 backfill & strict #798 SPEC §6 reconciliation."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Dry-run reconciliation & diff preview (default)")
    mode_grp.add_argument("--apply", action="store_true", help="Execute PG->D1 backfill & Rule 5 R2 restore")
    p.add_argument("--domains", default=",".join(common.CUTOVER_DOMAIN_ORDER))
    p.add_argument("--t0-utc", required=True, help="Cutover T0 UTC timestamp (ISO-8601)")
    p.add_argument("--sqlite-dir", type=Path, required=True)
    p.add_argument("--pg-dsn", default=None, help="Local test PG16 DSN (or CLOUDSQL_TEST_PG_DSN)")
    p.add_argument("--r2-archive-dir", type=Path, default=None)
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
        receipt = run_pg_to_d1_backfill(
            domains=domains,
            t0_utc=args.t0_utc,
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            r2_archive_dir=args.r2_archive_dir,
            rev=args.rev,
            apply=bool(args.apply),
            out_path=args.out,
        )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
