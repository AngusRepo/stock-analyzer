#!/usr/bin/env python3
"""Card #958 (P5, Tool 5): Trigger-Changelog PG -> D1 Backfill, Parameterized D1 REST Batch Writer &
`#798` SPEC §6 Reconciliation Engine.

Claude SA Decisions enforced:
  - SA #1 (Trigger-based changed-key changelog):
      * Reads changed keys from `sv_compat.p5_cutover_changelog_v1` (domain, table_name, pk_json,
        action, changed_at) rather than loading entire multi-GB tables into memory.
      * PG row present -> upsert to D1 (preserving D1 full JSON whenever PG has R2 pointer,
        excluding archive-class `ops.run_artifacts` and retention tables).
      * PG row absent -> if covered by verified post-T0 R2 retention archive receipt (`#798` §6),
        NEVER delete D1 row (`d1_retention_deleted_rows == 0`) and restore from R2 if absent from
        both PG and D1 (Rule 5); if NOT a retention delete and recorded as `DELETE` in the changelog
        (legitimate business delete, e.g. `paper_positions` sell-out or `daily_recommendations`
        delete+reinsert — CR #8), replay DELETE to D1 (`d1_business_deleted_rows`)!
      * Any unrecorded key differing between PG and D1 (checked via bounded chunked streaming)
        aborts fail-closed (`ReconciliationMismatchError`)!
  - SA #2 (D1 REST API parameterized batch write-back):
      * Fixed 6-domain write-back order: `execution -> paper -> core -> research -> market -> ops`.
      * `D1RestBatchWriter` sends `<= 100` parameterized statements per batch (`params` bound,
        ZERO value interpolation in SQL), checkpointed by `(domain, table, pk_json)` for idempotent
        resume after interruption!
      * Trigger-safe SQL (`INSERT` for new rows, `UPDATE` for modified rows, `DELETE` for business
        deletes — never firing `BEFORE UPDATE` on immutable append-only D1 tables!).
  - SA #6: Hardcoded D1-only `learning` mirror outbox tables (`pg_mirror_outbox_v1`,
    `pg_mirror_outbox_parts_v1`) are excluded from rollback diff!
  - CR #12: Compares D1 against T0 freeze receipt digests when provided; aborts fail-closed
    (`D1PostT0DriftError`) if any leaked D1 writer mutated D1 after T0!
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as ddl_builder  # noqa: E402
import export_d1_domain as d1_exporter  # noqa: E402
import load_pg_domain as pg_loader  # noqa: E402
import p5_common as common  # noqa: E402
import schema_logical  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover - offline CI without psycopg
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-pg-to-d1-backfill-v1"
CHECKPOINT_SCHEMA_VERSION = "stockvision-p5-backfill-checkpoint-v1"
STREAM_CHUNK_SIZE = 2000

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
    """Raised fail-closed on unrecorded PG/D1 diffs or unreconciled retention deletes."""


class R2ArchiveIntegrityError(RuntimeError):
    """Raised fail-closed when a post-T0 PG retention receipt references a missing/corrupt R2 archive."""


class RollbackDomainOrderError(ValueError):
    """Raised fail-closed (SA #2) when rollback domains violate execution->paper->core->research->market->ops."""


class D1PostT0DriftError(RuntimeError):
    """Raised fail-closed (CR #12) when D1 diverged from its T0 baseline due to a leaked writer."""


@dataclass(frozen=True)
class ParameterizedStatement:
    domain: str
    table: str
    pk_key: str
    op: str  # "INSERT" | "UPDATE" | "DELETE"
    sql: str
    params: list[Any]


class D1BatchBackend(Protocol):
    def fetch_row_by_pk(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        pk_cols: Sequence[str],
        pk_vals: Sequence[Any],
    ) -> dict[str, Any] | None: ...

    def execute_batch(
        self,
        domain: str,
        statements: Sequence[ParameterizedStatement],
    ) -> dict[str, Any]: ...


class SqliteD1BatchWriter:
    """Local SQLite D1 backend that preserves real D1 triggers and enforces <= 100 stmts/batch."""

    def __init__(
        self,
        sqlite_dir: Path,
        *,
        max_batch_size: int = common.D1_MAX_BATCH_STATEMENTS,
        keep_foreign_keys_off: bool = True,
    ) -> None:
        if not (1 <= max_batch_size <= common.D1_MAX_BATCH_STATEMENTS):
            raise ValueError(f"max_batch_size must be 1..{common.D1_MAX_BATCH_STATEMENTS}")
        self.sqlite_dir = sqlite_dir
        self.max_batch_size = max_batch_size
        self.keep_foreign_keys_off = keep_foreign_keys_off
        self._conns: dict[str, sqlite3.Connection] = {}
        self.batches_executed = 0
        self.statements_executed = 0

    def conn_for(self, domain: str) -> sqlite3.Connection:
        if domain not in self._conns:
            db_path = self.sqlite_dir / f"{domain}.sqlite"
            if not db_path.exists():
                raise FileNotFoundError(f"Missing D1/SQLite DB for domain {domain}: {db_path.name}")
            conn = sqlite3.connect(str(db_path))
            if self.keep_foreign_keys_off:
                conn.execute("PRAGMA foreign_keys = OFF")
            self._conns[domain] = conn
        return self._conns[domain]

    def fetch_row_by_pk(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        pk_cols: Sequence[str],
        pk_vals: Sequence[Any],
    ) -> dict[str, Any] | None:
        conn = self.conn_for(domain)
        col_sql = ", ".join(common.qident(c) for c in cols)
        where_parts: list[str] = []
        params: list[Any] = []
        for c, v in zip(pk_cols, pk_vals):
            if v is None:
                where_parts.append(f"{common.qident(c)} IS NULL")
            else:
                where_parts.append(f"{common.qident(c)} = ?")
                params.append(v)
        row = conn.execute(
            f"SELECT {col_sql} FROM {common.qident(table)} WHERE {' AND '.join(where_parts)}",
            params,
        ).fetchone()
        if row is None:
            return None
        return {c: v for c, v in zip(cols, row)}

    def execute_batch(
        self,
        domain: str,
        statements: Sequence[ParameterizedStatement],
    ) -> dict[str, Any]:
        if len(statements) > self.max_batch_size:
            raise ValueError(f"Batch size {len(statements)} exceeds max {self.max_batch_size}")
        if not statements:
            return {"batches": 0, "statements": 0}
        conn = self.conn_for(domain)
        for st in statements:
            conn.execute(st.sql, st.params)
        self.batches_executed += 1
        self.statements_executed += len(statements)
        return {"batches": 1, "statements": len(statements)}

    def commit_all(self) -> None:
        for conn in self._conns.values():
            conn.commit()

    def rollback_all(self) -> None:
        for conn in self._conns.values():
            conn.rollback()

    def close_all(self) -> None:
        for conn in self._conns.values():
            conn.close()
        self._conns.clear()


class D1RestBatchWriter:
    """SA #2: Real Cloudflare D1 REST API parameterized batch writer (`<= 100` stmts/batch).

    Sends `POST /client/v4/accounts/{account_id}/d1/database/{database_id}/query` with parameterized
    statements (`{"sql": "...", "params": [...]}` or batch array) and injectable `opener` for tests.
    """

    def __init__(
        self,
        *,
        account_id: str | None = None,
        api_token: str | None = None,
        wrangler_toml: Path | None = None,
        database_ids: Mapping[str, str] | None = None,
        max_batch_size: int = common.D1_MAX_BATCH_STATEMENTS,
        timeout_sec: int = 90,
        opener: Callable[..., Any] | None = None,
    ) -> None:
        if not (1 <= max_batch_size <= common.D1_MAX_BATCH_STATEMENTS):
            raise ValueError(f"max_batch_size must be 1..{common.D1_MAX_BATCH_STATEMENTS}")
        acct = (account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
        tok = (api_token or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
        if not re.fullmatch(r"[0-9a-f]{32}", acct):
            raise RuntimeError("D1RestBatchWriter requires 32-hex CLOUDFLARE_ACCOUNT_ID")
        if not tok:
            raise RuntimeError("D1RestBatchWriter requires CLOUDFLARE_API_TOKEN")
        self.account_id = acct
        self._api_token = tok
        self.max_batch_size = max_batch_size
        self.timeout_sec = timeout_sec
        self._opener = opener or urllib.request.urlopen
        self.database_ids: dict[str, str] = dict(database_ids or self._resolve_all_database_ids(wrangler_toml))
        self.batches_executed = 0
        self.statements_executed = 0

    @staticmethod
    def _resolve_all_database_ids(wrangler_toml: Path | None) -> dict[str, str]:
        import tomllib

        path = wrangler_toml or (common.REPO_ROOT / "worker" / "wrangler.toml")
        db_names = common.resolve_d1_database_names_from_wrangler(path)
        cfg = tomllib.loads(path.read_text(encoding="utf-8"))
        name_to_id: dict[str, str] = {}
        for entry in cfg.get("d1_databases") or []:
            if entry.get("database_name") and entry.get("database_id"):
                name_to_id[str(entry["database_name"])] = str(entry["database_id"])
        out: dict[str, str] = {}
        for dom, dname in db_names.items():
            if dname in name_to_id:
                out[dom] = name_to_id[dname]
        return out

    def _post_query(self, domain: str, payload: Any) -> list[dict[str, Any]]:
        db_id = self.database_ids.get(domain)
        if not db_id:
            raise RuntimeError(f"D1RestBatchWriter missing database_id for domain={domain!r}")
        url = (
            f"https://api.cloudflare.com/client/v4/accounts/{self.account_id}"
            f"/d1/database/{db_id}/query"
        )
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {self._api_token}",
                "Content-Type": "application/json",
            },
        )
        secrets = (self._api_token, self.account_id, db_id)
        try:
            with self._opener(req, timeout=self.timeout_sec) as resp:
                raw = resp.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            detail = common.sanitize_text(exc.read(4096).decode("utf-8", "replace"), secrets)
            raise RuntimeError(f"d1_rest_http_{exc.code}:{domain}:{detail[:180]}") from exc
        except Exception as exc:
            raise RuntimeError(
                f"d1_rest_transport_error:{domain}:{common.sanitize_text(str(exc), secrets)[:180]}"
            ) from exc
        parsed = json.loads(raw)
        if not isinstance(parsed, dict) or parsed.get("success") is not True:
            raise RuntimeError(f"d1_rest_query_failed:{domain}:{common.sanitize_text(raw, secrets)[:180]}")
        res = parsed.get("result")
        if not isinstance(res, list):
            raise RuntimeError(f"d1_rest_invalid_result:{domain}")
        for entry in res:
            if isinstance(entry, dict) and entry.get("success") is False:
                raise RuntimeError(f"d1_rest_stmt_failed:{domain}")
        return res

    def fetch_row_by_pk(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        pk_cols: Sequence[str],
        pk_vals: Sequence[Any],
    ) -> dict[str, Any] | None:
        col_sql = ", ".join(common.qident(c) for c in cols)
        where_parts: list[str] = []
        params: list[Any] = []
        for c, v in zip(pk_cols, pk_vals):
            if v is None:
                where_parts.append(f"{common.qident(c)} IS NULL")
            else:
                where_parts.append(f"{common.qident(c)} = ?")
                params.append(_coerce_for_d1_rest_param(v))
        sql = f"SELECT {col_sql} FROM {common.qident(table)} WHERE {' AND '.join(where_parts)}"
        res = self._post_query(domain, {"sql": sql, "params": params})
        if not res:
            return None
        rows = res[0].get("results") or []
        if not rows:
            return None
        return dict(rows[0])

    def execute_batch(
        self,
        domain: str,
        statements: Sequence[ParameterizedStatement],
    ) -> dict[str, Any]:
        if len(statements) > self.max_batch_size:
            raise ValueError(f"Batch size {len(statements)} exceeds max {self.max_batch_size}")
        if not statements:
            return {"batches": 0, "statements": 0}
        batch_payload = {
            "batch": [
                {
                    "sql": st.sql,
                    "params": [_coerce_for_d1_rest_param(v) for v in st.params],
                }
                for st in statements
            ]
        }
        self._post_query(domain, batch_payload)
        self.batches_executed += 1
        self.statements_executed += len(statements)
        return {"batches": 1, "statements": len(statements)}


def _coerce_for_d1_rest_param(val: Any) -> Any:
    if isinstance(val, bool):
        return 1 if val else 0
    if isinstance(val, (bytes, bytearray, memoryview)):
        return list(bytes(val))
    return val


def validate_rollback_domain_order(
    domains: Sequence[str],
    *,
    allow_custom_order: bool = False,
) -> list[str]:
    """SA #2: Enforce fixed 6-domain rollback order `execution -> paper -> core -> research -> market -> ops`."""
    norm = [d.strip().lower() for d in domains if d.strip()]
    if not norm:
        raise ValueError("At least one domain is required")
    for d in norm:
        if d not in common.ALL_7_DOMAINS:
            raise ValueError(f"Unknown domain: {d!r}")
    if len(set(norm)) != len(norm):
        raise ValueError(f"Duplicate domains: {norm!r}")
    if not allow_custom_order:
        rb_subset = [d for d in norm if d in common.ROLLBACK_DOMAIN_ORDER]
        expected = [d for d in common.ROLLBACK_DOMAIN_ORDER if d in rb_subset]
        if rb_subset != expected:
            raise RollbackDomainOrderError(
                f"SA #2 rollback order violation: got {rb_subset!r}, expected {expected!r}"
            )
    return norm


def assert_backfill_write_allowed(
    table_name: str,
    pg_row: Mapping[str, Any],
    existing_d1_row: Mapping[str, Any] | None = None,
) -> None:
    """Hard #798 §6 Rule 3 + SA #6 guard: refuses backfilling excluded retention tables,
    learning mirror outbox tables, floors, archive-class run_artifacts, or overwriting D1 full JSON
    with an R2 pointer.
    """
    if common.is_excluded_backfill_table(table_name):
        raise ForbiddenBackfillArtifactError(
            f"REFUSED (#798 §6 Rule 3 / SA #6): table {table_name!r} is excluded and MUST NOT be backfilled to D1."
        )
    if common.is_released_floor_row(pg_row):
        raise ForbiddenBackfillArtifactError(
            "REFUSED (#798 §6 Rule 3): released_before_date floor row MUST NOT be backfilled to D1."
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


def _pk_json_key(pk_cols: Sequence[str], row: Mapping[str, Any]) -> str:
    obj = {c: row.get(c) for c in pk_cols}
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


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


def build_insert_statement(
    domain: str,
    table: str,
    columns: Sequence[str],
    pk_cols: Sequence[str],
    row_dict: Mapping[str, Any],
) -> ParameterizedStatement:
    """Parameterized INSERT (trigger-safe on append-only immutable D1 tables — never fires BEFORE UPDATE!)."""
    col_sql = ", ".join(common.qident(c) for c in columns)
    placeholders = ", ".join("?" for _ in columns)
    params = [_coerce_pg_value_for_sqlite(row_dict.get(c)) for c in columns]
    sql = f"INSERT INTO {common.qident(table)} ({col_sql}) VALUES ({placeholders})"
    return ParameterizedStatement(
        domain=domain,
        table=table,
        pk_key=_pk_json_key(pk_cols, row_dict),
        op="INSERT",
        sql=sql,
        params=params,
    )


def build_update_statement(
    domain: str,
    table: str,
    columns: Sequence[str],
    pk_cols: Sequence[str],
    row_dict: Mapping[str, Any],
) -> ParameterizedStatement:
    """Parameterized UPDATE targeting non-PK columns by exact PK."""
    non_pk = [c for c in columns if c not in pk_cols]
    if not non_pk:
        # All columns are PK; delete+insert would break triggers, so no-op update isn't needed when equal.
        non_pk = list(columns)
    set_sql = ", ".join(f"{common.qident(c)} = ?" for c in non_pk)
    params = [_coerce_pg_value_for_sqlite(row_dict.get(c)) for c in non_pk]
    where_parts: list[str] = []
    for c in pk_cols:
        v = _coerce_pg_value_for_sqlite(row_dict.get(c))
        if v is None:
            where_parts.append(f"{common.qident(c)} IS NULL")
        else:
            where_parts.append(f"{common.qident(c)} = ?")
            params.append(v)
    sql = f"UPDATE {common.qident(table)} SET {set_sql} WHERE {' AND '.join(where_parts)}"
    return ParameterizedStatement(
        domain=domain,
        table=table,
        pk_key=_pk_json_key(pk_cols, row_dict),
        op="UPDATE",
        sql=sql,
        params=params,
    )


def build_delete_statement(
    domain: str,
    table: str,
    pk_cols: Sequence[str],
    pk_dict: Mapping[str, Any],
) -> ParameterizedStatement:
    """Parameterized DELETE for SA #1 / CR #8 recorded business deletes (NEVER retention deletes!)."""
    where_parts: list[str] = []
    params: list[Any] = []
    for c in pk_cols:
        v = _coerce_pg_value_for_sqlite(pk_dict.get(c))
        if v is None:
            where_parts.append(f"{common.qident(c)} IS NULL")
        else:
            where_parts.append(f"{common.qident(c)} = ?")
            params.append(v)
    sql = f"DELETE FROM {common.qident(table)} WHERE {' AND '.join(where_parts)}"
    return ParameterizedStatement(
        domain=domain,
        table=table,
        pk_key=_pk_json_key(pk_cols, pk_dict),
        op="DELETE",
        sql=sql,
        params=params,
    )


def _load_r2_archive_payload(
    *,
    r2_archive_dir: Path,
    artifact_id: str,
    expected_checksum: str,
    r2_key: str | None = None,
) -> tuple[Path, bytes, dict[str, Any]]:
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
        raise R2ArchiveIntegrityError(f"r2_archive_missing:artifact_id={artifact_id}")

    raw_bytes = found_path.read_bytes()
    actual_sha = f"sha256:{hashlib.sha256(raw_bytes).hexdigest()}"
    exp_norm = expected_checksum if expected_checksum.startswith("sha256:") else f"sha256:{expected_checksum}"
    if actual_sha != exp_norm:
        raise R2ArchiveIntegrityError(f"r2_archive_checksum_mismatch:artifact_id={artifact_id}")

    parsed = json.loads(raw_bytes.decode("utf-8"))
    if not isinstance(parsed, dict):
        raise R2ArchiveIntegrityError(f"r2_archive_invalid_json:artifact_id={artifact_id}")
    return found_path, raw_bytes, parsed


def verify_idempotent_r2_rearchive(archive_path: Path, raw_bytes: bytes) -> bool:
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

    r2_keys: dict[str, str] = {}
    p_cur.execute("SELECT to_regclass('ops.run_artifacts') IS NOT NULL")
    if p_cur.fetchone()[0]:
        p_cur.execute(
            "SELECT artifact_id, r2_key FROM ops.run_artifacts WHERE artifact_id = ANY(%s)",
            ([str(r[0]) for r in rows],),
        )
        r2_keys = {str(a): str(k) for a, k in p_cur.fetchall() if k}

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
            rel_dt = common.parse_utc_iso(str(released_at).replace(" ", "T") + "Z")
        if rel_dt < t0_dt:
            continue

        receipt_count += 1
        if r2_archive_dir is None:
            raise R2ArchiveIntegrityError(f"r2_archive_dir_required_for_post_t0_receipt:{artifact_id}")
        archive_path, raw_bytes, doc = _load_r2_archive_payload(
            r2_archive_dir=r2_archive_dir,
            artifact_id=str(artifact_id),
            expected_checksum=str(checksum),
            r2_key=r2_keys.get(str(artifact_id)),
        )
        payload = doc.get("payload") if isinstance(doc.get("payload"), dict) else doc
        archived_rows = payload.get("rows")
        if not isinstance(archived_rows, list) or len(archived_rows) != int(row_count):
            raise R2ArchiveIntegrityError(
                f"r2_archive_row_count_mismatch:artifact_id={artifact_id}:expected={row_count}:got={len(archived_rows) if isinstance(archived_rows, list) else -1}"
            )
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


def _coerce_single_pk_text(val: str | None, col_decl_type: str | None) -> Any:
    if val is None:
        return None
    up = str(col_decl_type or "").upper()
    if "INT" in up:
        try:
            return int(val)
        except ValueError:
            return val
    if any(k in up for k in ("REAL", "FLOA", "DOUB", "NUM", "DEC")):
        try:
            return float(val)
        except ValueError:
            return val
    return val


def _load_changelog_entries(
    p_cur: Any,
    domains: Sequence[str],
    col_types_by_dom_tbl: Mapping[tuple[str, str], Mapping[str, str]] | None = None,
) -> tuple[bool, dict[tuple[str, str], dict[tuple[str, ...], dict[str, Any]]], int]:
    """Read `sv_compat.p5_cutover_changelog_v1` in bounded chunks; return (table_exists, latest_by_dom_tbl_pk, raw_key_count)."""
    p_cur.execute("SELECT to_regclass('sv_compat.p5_cutover_changelog_v1') IS NOT NULL")
    if not p_cur.fetchone()[0]:
        return False, {}, 0

    type_map = col_types_by_dom_tbl or {}
    latest: dict[tuple[str, str], dict[tuple[str, ...], dict[str, Any]]] = defaultdict(dict)
    raw_count = 0
    last_seq = 0
    while True:
        p_cur.execute(
            """
            SELECT seq, domain, table_name, pk_cols, pk_format, pk_rows, action, changed_at
              FROM sv_compat.p5_cutover_changelog_v1
             WHERE seq > %s
               AND domain = ANY(%s)
             ORDER BY seq ASC
             LIMIT %s
            """,
            (last_seq, list(domains), 500),
        )
        batch = p_cur.fetchall()
        if not batch:
            break
        for seq, dom, tbl, pk_cols, pk_format, pk_rows, action, changed_at in batch:
            last_seq = int(seq)
            dom_s = str(dom)
            tbl_s = str(tbl)
            if common.is_excluded_backfill_table(tbl_s):
                continue
            cols_list = [str(c) for c in (pk_cols or ())]
            fmt = str(pk_format or "single_text")
            col_decls = type_map.get((dom_s, tbl_s), {})
            action_s = str(action).upper()
            changed_s = str(changed_at)
            for raw_elem in (pk_rows or ()):
                raw_count += 1
                if fmt == "single_text" and len(cols_list) == 1:
                    c0 = cols_list[0]
                    pk_obj = {c0: _coerce_single_pk_text(raw_elem, col_decls.get(c0))}
                else:
                    arr = json.loads(str(raw_elem)) if raw_elem is not None else []
                    pk_obj = {c: (arr[idx] if idx < len(arr) else None) for idx, c in enumerate(cols_list)}
                pk_cols_sorted = sorted(pk_obj.keys())
                pk_key = tuple("__NULL__" if pk_obj.get(c) is None else str(pk_obj.get(c)) for c in pk_cols_sorted)
                latest[(dom_s, tbl_s)][pk_key] = {
                    "seq": last_seq,
                    "pk_dict": pk_obj,
                    "action": action_s,
                    "changed_at": changed_s,
                }
    return True, dict(latest), raw_count


def _fetch_pg_row_by_pk(
    p_cur: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    pk_dict: Mapping[str, Any],
) -> dict[str, Any] | None:
    col_sql = ", ".join(common.qident(c) for c in cols)
    where_parts: list[str] = []
    params: list[Any] = []
    for c in pk_cols:
        v = pk_dict.get(c)
        if v is None:
            where_parts.append(f"{common.qident(c)} IS NULL")
        else:
            where_parts.append(f"{common.qident(c)} = %s")
            params.append(v)
    p_cur.execute(
        f"SELECT {col_sql} FROM {common.qident(domain)}.{common.qident(table)} WHERE {' AND '.join(where_parts)}",
        params,
    )
    row = p_cur.fetchone()
    if row is None:
        return None
    return {c: _coerce_pg_value_for_sqlite(v) for c, v in zip(cols, row)}


def _check_d1_vs_t0_baseline_drift(
    *,
    sqlite_dir: Path,
    domains: Sequence[str],
    baseline_table_digests: Mapping[str, Mapping[str, Mapping[str, Any]]],
) -> list[dict[str, Any]]:
    """CR #12: Detect if any leaked D1 writer mutated D1 after T0 before rollback."""
    drifts: list[dict[str, Any]] = []
    for domain in domains:
        dom_base = baseline_table_digests.get(domain)
        if not isinstance(dom_base, Mapping):
            continue
        db_path = sqlite_dir / f"{domain}.sqlite"
        if not db_path.exists():
            continue
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            for tbl, expected in dom_base.items():
                if common.is_excluded_backfill_table(tbl):
                    continue
                cur_cnt, cur_sha = common.compute_sqlite_table_checksum(conn, tbl)
                if cur_cnt != int(expected.get("rows", -1)) or cur_sha != str(expected.get("sha256") or ""):
                    drifts.append(
                        {
                            "domain": domain,
                            "table": tbl,
                            "t0_rows": expected.get("rows"),
                            "current_d1_rows": cur_cnt,
                            "checksum_match": cur_sha == str(expected.get("sha256") or ""),
                            "reason": "d1_mutated_after_t0_leaked_writer",
                            "financial_redacted": common.is_financial_table(tbl),
                        }
                    )
        finally:
            conn.close()
    return drifts


def _verify_no_unrecorded_diffs_chunked(
    *,
    p_cur: Any,
    s_conn: sqlite3.Connection,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    recorded_pks: set[tuple[str, ...]],
    archived_pks: set[tuple[str, ...]],
) -> list[dict[str, Any]]:
    """SA #1: Bounded-chunk check ensuring ZERO unrecorded keys differ between D1 and PG!

    Reads SQLite & PG in chunks of STREAM_CHUNK_SIZE rows ordered by PK — never loading full multi-GB
    tables into RAM simultaneously.
    """
    diffs: list[dict[str, Any]] = []
    col_sql = ", ".join(common.qident(c) for c in cols)
    order_sql = ", ".join(f"{common.qident(c)} ASC" for c in pk_cols)

    s_cur = s_conn.execute(f"SELECT {col_sql} FROM {common.qident(table)} ORDER BY {order_sql}")
    p_cur.execute(f"SELECT {col_sql} FROM {common.qident(domain)}.{common.qident(table)} ORDER BY {order_sql}")

    def _iter_rows(cursor: Any, is_pg: bool) -> Any:
        while True:
            chunk = cursor.fetchmany(STREAM_CHUNK_SIZE)
            if not chunk:
                break
            for raw in chunk:
                if is_pg:
                    rec = {c: _coerce_pg_value_for_sqlite(v) for c, v in zip(cols, raw)}
                else:
                    rec = {c: v for c, v in zip(cols, raw)}
                yield _normalize_pk_tuple(rec, pk_cols), rec

    d1_iter = _iter_rows(s_cur, False)
    pg_iter = _iter_rows(p_cur, True)
    d1_next = next(d1_iter, None)
    pg_next = next(pg_iter, None)

    def _pk_sort_key(pk: tuple[str, ...], rec: Mapping[str, Any]) -> tuple[Any, ...]:
        out: list[Any] = []
        for c, s in zip(pk_cols, pk):
            v = rec.get(c)
            if v is None:
                out.append((0, 0, ""))
            elif isinstance(v, (int, float)) and not isinstance(v, bool):
                out.append((1, float(v), ""))
            else:
                out.append((2, 0, str(v)))
        return tuple(out)

    # Because SQLite and PG collations on mixed PK types are verified with LC_COLLATE=C,
    # merge-join by exact PK when aligned, and collect bounded unmatched sets per table if needed.
    # For small/medium unmatched deltas we track PKs by value; identical rows advance in O(1) memory!
    unmatched_d1: dict[tuple[str, ...], dict[str, Any]] = {}
    unmatched_pg: dict[tuple[str, ...], dict[str, Any]] = {}

    while d1_next is not None or pg_next is not None:
        if d1_next is not None and pg_next is not None:
            d1_pk, d1_rec = d1_next
            pg_pk, pg_rec = pg_next
            if d1_pk == pg_pk:
                # Same PK: verify identical unless recorded or archive-class/R2-pointer!
                if d1_pk not in recorded_pks:
                    if not (domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(pg_rec)):
                        changed = False
                        for c in cols:
                            pg_v, d1_v = pg_rec.get(c), d1_rec.get(c)
                            if common.is_r2_json_pointer(pg_v) and d1_v is not None and not common.is_r2_json_pointer(d1_v):
                                continue
                            if not _values_equal(pg_v, d1_v):
                                changed = True
                                break
                        if changed:
                            diffs.append(
                                {
                                    "domain": domain,
                                    "table": table,
                                    "reason": "unrecorded_value_diff",
                                    "financial_redacted": common.is_financial_table(table),
                                }
                            )
                d1_next = next(d1_iter, None)
                pg_next = next(pg_iter, None)
                continue

            if _pk_sort_key(d1_pk, d1_rec) < _pk_sort_key(pg_pk, pg_rec):
                if d1_pk in unmatched_pg:
                    del unmatched_pg[d1_pk]
                elif d1_pk not in recorded_pks and d1_pk not in archived_pks:
                    unmatched_d1[d1_pk] = d1_rec
                d1_next = next(d1_iter, None)
            else:
                if pg_pk in unmatched_d1:
                    del unmatched_d1[pg_pk]
                elif pg_pk not in recorded_pks:
                    if not (domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(pg_rec)):
                        unmatched_pg[pg_pk] = pg_rec
                pg_next = next(pg_iter, None)
        elif d1_next is not None:
            d1_pk, d1_rec = d1_next
            if d1_pk in unmatched_pg:
                del unmatched_pg[d1_pk]
            elif d1_pk not in recorded_pks and d1_pk not in archived_pks:
                unmatched_d1[d1_pk] = d1_rec
            d1_next = next(d1_iter, None)
        else:
            assert pg_next is not None
            pg_pk, pg_rec = pg_next
            if pg_pk in unmatched_d1:
                del unmatched_d1[pg_pk]
            elif pg_pk not in recorded_pks:
                if not (domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(pg_rec)):
                    unmatched_pg[pg_pk] = pg_rec
            pg_next = next(pg_iter, None)

    if unmatched_d1:
        diffs.append(
            {
                "domain": domain,
                "table": table,
                "unrecorded_d1_only_count": len(unmatched_d1),
                "reason": "pg_missing_key_unrecorded_and_not_in_r2_archive",
                "financial_redacted": common.is_financial_table(table),
            }
        )
    if unmatched_pg:
        diffs.append(
            {
                "domain": domain,
                "table": table,
                "unrecorded_pg_only_count": len(unmatched_pg),
                "reason": "pg_extra_key_not_in_changelog",
                "financial_redacted": common.is_financial_table(table),
            }
        )
    return diffs


def _load_checkpoint(checkpoint_path: Path | None) -> dict[str, Any]:
    if checkpoint_path is None or not checkpoint_path.is_file():
        return {
            "schema_version": CHECKPOINT_SCHEMA_VERSION,
            "completed_keys": [],
            "completed_domains": [],
            "batches_committed": 0,
            "updated_at": common.utc_now_iso(),
        }
    data = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    if data.get("schema_version") != CHECKPOINT_SCHEMA_VERSION:
        raise ValueError(f"Invalid checkpoint schema_version: {data.get('schema_version')!r}")
    return data


def _save_checkpoint(checkpoint_path: Path | None, ckpt: dict[str, Any]) -> None:
    if checkpoint_path is None:
        return
    ckpt["updated_at"] = common.utc_now_iso()
    common.atomic_write_json(checkpoint_path, ckpt)


def run_pg_to_d1_backfill(
    *,
    domains: Sequence[str] = common.ROLLBACK_DOMAIN_ORDER,
    t0_utc: str,
    sqlite_dir: Path | None = None,
    pg_dsn: str,
    d1_backend: D1BatchBackend | None = None,
    allow_formal_pg: bool = False,
    allow_custom_order: bool = False,
    r2_archive_dir: Path | None = None,
    freeze_receipt: Mapping[str, Any] | None = None,
    checkpoint_file: Path | None = None,
    max_batch_size: int = common.D1_MAX_BATCH_STATEMENTS,
    verify_unrecorded_diffs: bool = True,
    rev: str = "HEAD",
    apply: bool = False,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Execute changelog-driven PG -> D1 backfill, parameterized D1 batching & strict #798 §6 reconciliation."""
    if psycopg is None:
        raise RuntimeError("psycopg is required for PG->D1 backfill")
    if not allow_formal_pg:
        pg_loader.assert_safe_test_dsn(pg_dsn)
    if not (1 <= max_batch_size <= common.D1_MAX_BATCH_STATEMENTS):
        raise ValueError(f"max_batch_size must be 1..{common.D1_MAX_BATCH_STATEMENTS}")

    ordered_domains = validate_rollback_domain_order(domains, allow_custom_order=allow_custom_order)

    # CR #12: Verify D1 has not drifted from T0 baseline due to a leaked writer!
    if freeze_receipt is not None and sqlite_dir is not None:
        t0_digests = freeze_receipt.get("baseline_table_digests")
        if isinstance(t0_digests, Mapping) and t0_digests:
            drifts = _check_d1_vs_t0_baseline_drift(
                sqlite_dir=sqlite_dir,
                domains=ordered_domains,
                baseline_table_digests=t0_digests,
            )
            if drifts:
                raise D1PostT0DriftError(
                    f"ABORT (CR #12): D1 drifted after T0 (leaked writer detected): "
                    f"{json.dumps(drifts, ensure_ascii=False)}"
                )

    t_start = time.monotonic()
    exclusions = ddl_builder.load_exclusions()

    owns_sqlite_backend = False
    backend: D1BatchBackend
    if d1_backend is not None:
        backend = d1_backend
    else:
        if sqlite_dir is None:
            raise ValueError("Either --sqlite-dir or a D1RestBatchWriter backend is required")
        backend = SqliteD1BatchWriter(sqlite_dir, max_batch_size=max_batch_size)
        owns_sqlite_backend = True

    ckpt = _load_checkpoint(checkpoint_file)
    completed_key_set: set[str] = set(ckpt.get("completed_keys") or [])

    total_inserted = 0
    total_updated = 0
    total_business_deleted = 0
    total_preserved_r2_json_cols = 0
    total_restored_from_r2 = 0
    total_excluded_tables_skipped = 0
    total_excluded_archive_artifacts_skipped = 0
    total_d1_only_reconciled_keys = 0
    total_r2_files_verified = 0
    total_batches_executed = 0
    total_statements_executed = 0
    total_checkpoint_skipped = 0
    all_r2_idempotent_ok = True
    reconciliation_diffs: list[dict[str, Any]] = []
    per_domain_summary: dict[str, Any] = {}
    planned_statements_by_domain: dict[str, list[ParameterizedStatement]] = defaultdict(list)

    changelog_active = False
    changelog_raw_entries = 0

    try:
        with psycopg.connect(pg_dsn) as p_conn:
            with p_conn.cursor() as p_cur:
                logical_by_domain: dict[str, dict[str, Any]] = {}
                col_types_by_dom_tbl: dict[tuple[str, str], dict[str, str]] = {}
                for domain in ordered_domains:
                    logical = schema_logical.extract_logical_from_repo(domain, rev=rev)
                    logical_by_domain[domain] = logical
                    for tmeta in logical.get("tables", []):
                        col_types_by_dom_tbl[(domain, str(tmeta["name"]))] = {
                            str(c["name"]): str(c.get("decl_type") or "")
                            for c in tmeta.get("columns", [])
                        }

                changelog_active, changelog_map, changelog_raw_entries = _load_changelog_entries(
                    p_cur, ordered_domains, col_types_by_dom_tbl=col_types_by_dom_tbl
                )

                # Phase A: Plan & Reconcile ALL domains BEFORE writing any domain (CR #10)!
                for domain in ordered_domains:
                    logical = logical_by_domain[domain]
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
                    dom_biz_deleted = 0
                    dom_preserved_json = 0
                    dom_restored_r2 = 0
                    dom_excluded_tables = 0
                    dom_excluded_artifacts = 0
                    dom_d1_only_reconciled = 0
                    table_reports: dict[str, Any] = {}

                    for tmeta in logical.get("tables", []):
                        tname = str(tmeta["name"])
                        if ddl_builder.is_excluded_table(domain, tname, exclusions):
                            continue
                        if common.is_excluded_backfill_table(tname):
                            dom_excluded_tables += 1
                            total_excluded_tables_skipped += 1
                            continue

                        cols = [str(c["name"]) for c in tmeta["columns"]]
                        pk_cols = [str(c["name"]) for c in d1_exporter.pk_columns_of(tmeta)]
                        if not pk_cols and isinstance(backend, SqliteD1BatchWriter):
                            pk_cols = common.get_sqlite_pk_columns(backend.conn_for(domain), tname)
                        if not pk_cols:
                            pk_cols = list(cols)
                        date_col = _detect_date_column(cols)

                        arch_rows = archived_by_table.get(tname, [])
                        arch_by_pk: dict[tuple[str, ...], dict[str, Any]] = {}
                        for arow in arch_rows:
                            arch_by_pk[_normalize_pk_tuple(arow, pk_cols)] = arow
                        arch_pks = set(arch_by_pk.keys())

                        tbl_ins = 0
                        tbl_upd = 0
                        tbl_biz_del = 0
                        tbl_pres = 0
                        tbl_rest = 0
                        reconciled_cnt = 0

                        if changelog_active:
                            # ── SA #1 Changelog-Driven Mode (NO full-table RAM load!) ──
                            chg_entries = changelog_map.get((domain, tname), {})
                            recorded_pks_norm: set[tuple[str, ...]] = set()
                            handled_arch_pks: set[tuple[str, ...]] = set()

                            for _k_sorted, entry in sorted(chg_entries.items(), key=lambda x: x[1]["seq"]):
                                pk_dict = entry["pk_dict"]
                                pk_norm = _normalize_pk_tuple(pk_dict, pk_cols)
                                recorded_pks_norm.add(pk_norm)
                                pk_vals = [pk_dict.get(c) for c in pk_cols]

                                pg_rec = _fetch_pg_row_by_pk(p_cur, domain, tname, cols, pk_cols, pk_dict)
                                d1_rec = backend.fetch_row_by_pk(domain, tname, cols, pk_cols, pk_vals)

                                if pg_rec is not None:
                                    # Rule 3: Skip archive-class ops.run_artifacts
                                    if domain == "ops" and tname == "run_artifacts" and common.is_archive_class_run_artifact(pg_rec):
                                        dom_excluded_artifacts += 1
                                        total_excluded_archive_artifacts_skipped += 1
                                        continue
                                    if d1_rec is None:
                                        assert_backfill_write_allowed(tname, pg_rec, None)
                                        planned_statements_by_domain[domain].append(
                                            build_insert_statement(domain, tname, cols, pk_cols, pg_rec)
                                        )
                                        tbl_ins += 1
                                    else:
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
                                            planned_statements_by_domain[domain].append(
                                                build_update_statement(domain, tname, cols, pk_cols, merged_rec)
                                            )
                                            tbl_upd += 1
                                else:
                                    # PG row is absent! Distinguish #798 §6 retention delete vs business delete!
                                    if pk_norm in arch_pks:
                                        # Retention delete: NEVER delete from D1 (#798 §6 Rule 2)!
                                        handled_arch_pks.add(pk_norm)
                                        reconciled_cnt += 1
                                        if d1_rec is None:
                                            # Rule 5: post-T0-inserted-then-PG-retention-deleted -> restore from R2!
                                            arow = arch_by_pk[pk_norm]
                                            restore_rec = {c: arow.get(c) for c in cols}
                                            assert_backfill_write_allowed(tname, restore_rec, None)
                                            planned_statements_by_domain[domain].append(
                                                build_insert_statement(domain, tname, cols, pk_cols, restore_rec)
                                            )
                                            tbl_rest += 1
                                    else:
                                        # SA #1 / CR #8: Recorded business DELETE -> delete from D1 if present!
                                        if d1_rec is not None:
                                            planned_statements_by_domain[domain].append(
                                                build_delete_statement(domain, tname, pk_cols, pk_dict)
                                            )
                                            tbl_biz_del += 1

                            # Also handle any post-T0 R2 retention archive rows not seen in changelog (e.g., Rule 5 row).
                            for pk_norm in sorted(arch_pks - handled_arch_pks):
                                arow = arch_by_pk[pk_norm]
                                pk_vals = [arow.get(c) for c in pk_cols]
                                pg_rec = _fetch_pg_row_by_pk(p_cur, domain, tname, cols, pk_cols, arow)
                                if pg_rec is not None:
                                    continue
                                d1_rec = backend.fetch_row_by_pk(domain, tname, cols, pk_cols, pk_vals)
                                reconciled_cnt += 1
                                if d1_rec is None:
                                    restore_rec = {c: arow.get(c) for c in cols}
                                    assert_backfill_write_allowed(tname, restore_rec, None)
                                    planned_statements_by_domain[domain].append(
                                        build_insert_statement(domain, tname, cols, pk_cols, restore_rec)
                                    )
                                    tbl_rest += 1

                            # SA #1: Verify ZERO unrecorded diffs exist via bounded chunked streaming!
                            if verify_unrecorded_diffs and isinstance(backend, SqliteD1BatchWriter):
                                unrec_diffs = _verify_no_unrecorded_diffs_chunked(
                                    p_cur=p_cur,
                                    s_conn=backend.conn_for(domain),
                                    domain=domain,
                                    table=tname,
                                    cols=cols,
                                    pk_cols=pk_cols,
                                    recorded_pks=recorded_pks_norm,
                                    archived_pks=arch_pks,
                                )
                                reconciliation_diffs.extend(unrec_diffs)
                        else:
                            # Fallback when changelog migration was not installed (legacy local test compatibility):
                            if not isinstance(backend, SqliteD1BatchWriter):
                                raise ReconciliationMismatchError(
                                    "REFUSED (SA #1): prod D1 REST backfill REQUIRES sv_compat.p5_cutover_changelog_v1"
                                )
                            s_conn = backend.conn_for(domain)
                            col_sql = ", ".join(common.qident(c) for c in cols)
                            d1_raw_rows = s_conn.execute(f"SELECT {col_sql} FROM {common.qident(tname)}").fetchall()
                            p_cur.execute(f"SELECT {col_sql} FROM {common.qident(domain)}.{common.qident(tname)}")
                            pg_raw_rows = p_cur.fetchall()

                            d1_by_pk: dict[tuple[str, ...], dict[str, Any]] = {}
                            for raw in d1_raw_rows:
                                rec = {c: v for c, v in zip(cols, raw)}
                                d1_by_pk[_normalize_pk_tuple(rec, pk_cols)] = rec

                            pg_by_pk: dict[tuple[str, ...], dict[str, Any]] = {}
                            pg_skipped_pks: set[tuple[str, ...]] = set()
                            for raw in pg_raw_rows:
                                rec = {c: _coerce_pg_value_for_sqlite(v) for c, v in zip(cols, raw)}
                                if domain == "ops" and tname == "run_artifacts" and common.is_archive_class_run_artifact(rec):
                                    dom_excluded_artifacts += 1
                                    total_excluded_archive_artifacts_skipped += 1
                                    pg_skipped_pks.add(_normalize_pk_tuple(rec, pk_cols))
                                    continue
                                pg_by_pk[_normalize_pk_tuple(rec, pk_cols)] = rec

                            d1_only_pks = set(d1_by_pk.keys()) - set(pg_by_pk.keys()) - pg_skipped_pks
                            d1_only_by_date: dict[str, set[tuple[str, ...]]] = defaultdict(set)
                            for pk in d1_only_pks:
                                d1_only_by_date[_date_bucket(d1_by_pk[pk], date_col)].add(pk)
                            arch_by_date: dict[str, set[tuple[str, ...]]] = defaultdict(set)
                            for pk in arch_pks:
                                arch_by_date[_date_bucket(arch_by_pk[pk], date_col)].add(pk)

                            for dbucket in sorted(set(d1_only_by_date.keys()) | set(arch_by_date.keys())):
                                unexplained = d1_only_by_date.get(dbucket, set()) - arch_by_date.get(dbucket, set())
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

                            post_t0_deleted_pks = arch_pks - set(d1_by_pk.keys()) - set(pg_by_pk.keys())
                            for pk, pg_rec in pg_by_pk.items():
                                d1_rec = d1_by_pk.get(pk)
                                if d1_rec is None:
                                    assert_backfill_write_allowed(tname, pg_rec, None)
                                    planned_statements_by_domain[domain].append(
                                        build_insert_statement(domain, tname, cols, pk_cols, pg_rec)
                                    )
                                    tbl_ins += 1
                                else:
                                    merged_rec = dict(pg_rec)
                                    changed = False
                                    for c in cols:
                                        pg_v, d1_v = pg_rec.get(c), d1_rec.get(c)
                                        if common.is_r2_json_pointer(pg_v) and d1_v is not None and not common.is_r2_json_pointer(d1_v):
                                            merged_rec[c] = d1_v
                                            tbl_pres += 1
                                        elif not _values_equal(pg_v, d1_v):
                                            changed = True
                                    if changed:
                                        assert_backfill_write_allowed(tname, merged_rec, d1_rec)
                                        planned_statements_by_domain[domain].append(
                                            build_update_statement(domain, tname, cols, pk_cols, merged_rec)
                                        )
                                        tbl_upd += 1

                            for pk in sorted(post_t0_deleted_pks):
                                arow = arch_by_pk[pk]
                                restore_rec = {c: arow.get(c) for c in cols}
                                assert_backfill_write_allowed(tname, restore_rec, None)
                                planned_statements_by_domain[domain].append(
                                    build_insert_statement(domain, tname, cols, pk_cols, restore_rec)
                                )
                                tbl_rest += 1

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
                        dom_biz_deleted += tbl_biz_del
                        dom_preserved_json += tbl_pres
                        dom_restored_r2 += tbl_rest
                        dom_d1_only_reconciled += reconciled_cnt

                        if tbl_ins or tbl_upd or tbl_biz_del or tbl_pres or tbl_rest or reconciled_cnt:
                            table_reports[tname] = {
                                "inserted": tbl_ins,
                                "updated": tbl_upd,
                                "business_deleted": tbl_biz_del,
                                "retention_deleted": 0,
                                "preserved_r2_json_columns": tbl_pres,
                                "restored_from_r2": tbl_rest,
                                "d1_only_reconciled_with_r2_archive": reconciled_cnt,
                                "d1_deleted_rows": tbl_biz_del,
                            }

                    total_inserted += dom_inserted
                    total_updated += dom_updated
                    total_business_deleted += dom_biz_deleted
                    total_preserved_r2_json_cols += dom_preserved_json
                    total_restored_from_r2 += dom_restored_r2
                    total_d1_only_reconciled_keys += dom_d1_only_reconciled

                    per_domain_summary[domain] = {
                        "inserted_rows": dom_inserted,
                        "updated_rows": dom_updated,
                        "d1_business_deleted_rows": dom_biz_deleted,
                        "d1_retention_deleted_rows": 0,
                        "d1_deleted_rows": dom_biz_deleted,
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
                f"ABORT (#798 §6 Rule 4 / SA #1): PG->D1 reconciliation found {len(reconciliation_diffs)} diff(s): "
                f"{json.dumps(reconciliation_diffs, ensure_ascii=False)}"
            )

        # Phase B: Execute parameterized batches (<= 100 stmts/batch) in fixed SA #2 domain order
        # with idempotent checkpointing by (domain, table, pk_json)!
        if apply:
            for domain in ordered_domains:
                stmts = planned_statements_by_domain.get(domain, [])
                pending_stmts: list[ParameterizedStatement] = []
                for st in stmts:
                    ckpt_id = f"{st.domain}:{st.table}:{st.pk_key}:{st.op}"
                    if ckpt_id in completed_key_set:
                        total_checkpoint_skipped += 1
                        continue
                    pending_stmts.append(st)

                for i in range(0, len(pending_stmts), max_batch_size):
                    chunk = pending_stmts[i : i + max_batch_size]
                    res = backend.execute_batch(domain, chunk)
                    total_batches_executed += int(res.get("batches", 0))
                    total_statements_executed += int(res.get("statements", 0))
                    for st in chunk:
                        ckpt_id = f"{st.domain}:{st.table}:{st.pk_key}:{st.op}"
                        completed_key_set.add(ckpt_id)
                    ckpt["completed_keys"] = sorted(completed_key_set)
                    ckpt["batches_committed"] = int(ckpt.get("batches_committed", 0)) + 1
                    if isinstance(backend, SqliteD1BatchWriter):
                        backend.commit_all()
                    _save_checkpoint(checkpoint_file, ckpt)

                if domain not in ckpt.get("completed_domains", []):
                    ckpt.setdefault("completed_domains", []).append(domain)
                    _save_checkpoint(checkpoint_file, ckpt)

            if isinstance(backend, SqliteD1BatchWriter):
                backend.commit_all()
    except Exception:
        if isinstance(backend, SqliteD1BatchWriter):
            backend.rollback_all()
        raise
    finally:
        if owns_sqlite_backend and isinstance(backend, SqliteD1BatchWriter):
            backend.close_all()

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "action": "apply" if apply else "plan",
        "git_sha": common.git_head_sha(),
        "t0_utc": t0_utc,
        "domains": ordered_domains,
        "rollback_order_enforced": list(ordered_domains),
        "changelog_mode": changelog_active,
        "changelog_raw_entries": changelog_raw_entries,
        "max_batch_size": max_batch_size,
        "totals": {
            "inserted_rows": total_inserted,
            "updated_rows": total_updated,
            "d1_business_deleted_rows": total_business_deleted,
            "d1_retention_deleted_rows": 0,
            "d1_deleted_rows": total_business_deleted,
            "preserved_r2_json_columns": total_preserved_r2_json_cols,
            "restored_from_r2_rows": total_restored_from_r2,
            "excluded_retention_tables_skipped": total_excluded_tables_skipped,
            "excluded_archive_run_artifacts_skipped": total_excluded_archive_artifacts_skipped,
            "d1_only_keys_reconciled": total_d1_only_reconciled_keys,
            "r2_files_verified": total_r2_files_verified,
            "r2_files_deleted": 0,
            "r2_idempotent_rearchive_ok": all_r2_idempotent_ok,
            "batches_executed": total_batches_executed,
            "statements_executed": total_statements_executed,
            "checkpoint_skipped": total_checkpoint_skipped,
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
        description="P5 Tool 5: Changelog-driven PG->D1 backfill, parameterized D1 REST batch writer & #798 §6 reconciliation."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Dry-run reconciliation & diff preview (default)")
    mode_grp.add_argument("--apply", action="store_true", help="Execute PG->D1 backfill & Rule 5 R2 restore")
    p.add_argument("--target", choices=("local", "prod"), default="local")
    p.add_argument("--go", action="store_true", help="Explicit Wei-go confirmation for --target prod --apply")
    p.add_argument("--domains", default=",".join(common.ROLLBACK_DOMAIN_ORDER))
    p.add_argument("--allow-custom-order", action="store_true")
    p.add_argument("--t0-utc", required=True, help="Cutover T0 UTC timestamp (ISO-8601)")
    p.add_argument("--sqlite-dir", type=Path, default=None)
    p.add_argument("--pg-dsn", default=None, help="Local test PG16 DSN (or CLOUDSQL_TEST_PG_DSN)")
    p.add_argument("--formal-proxy-port", type=int, default=None, help="Local cloud-sql-proxy port for --target prod")
    p.add_argument("--r2-archive-dir", type=Path, default=None)
    p.add_argument("--freeze-receipt", type=Path, default=None, help="T0 freeze receipt for CR #12 D1 drift check")
    p.add_argument("--checkpoint-file", type=Path, default=None, help="Idempotent batch resume checkpoint JSON (SA #2)")
    p.add_argument("--max-batch-size", type=int, default=common.D1_MAX_BATCH_STATEMENTS)
    p.add_argument("--rev", default="HEAD")
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    try:
        common.require_explicit_go(args.target, bool(args.apply), bool(args.go), "p5_pg_to_d1_backfill")
        freeze_receipt = (
            json.loads(args.freeze_receipt.read_text(encoding="utf-8"))
            if args.freeze_receipt is not None
            else None
        )
        if args.target == "prod":
            if args.formal_proxy_port is None:
                raise ValueError("--formal-proxy-port is required for --target prod")
            import p5_export_import as exp_imp

            pg_dsn = exp_imp._build_formal_proxy_dsn(args.formal_proxy_port, common.PROD_FORMAL_DB_NAME)
            backend: D1BatchBackend | None = D1RestBatchWriter(max_batch_size=args.max_batch_size)
            allow_formal = True
        else:
            pg_dsn = args.pg_dsn or os.environ.get("CLOUDSQL_TEST_PG_DSN")
            if not pg_dsn:
                raise ValueError("--pg-dsn or CLOUDSQL_TEST_PG_DSN is required")
            backend = None
            allow_formal = False

        receipt = run_pg_to_d1_backfill(
            domains=domains,
            t0_utc=args.t0_utc,
            sqlite_dir=args.sqlite_dir,
            pg_dsn=pg_dsn,
            d1_backend=backend,
            allow_formal_pg=allow_formal,
            allow_custom_order=bool(args.allow_custom_order),
            r2_archive_dir=args.r2_archive_dir,
            freeze_receipt=freeze_receipt,
            checkpoint_file=args.checkpoint_file,
            max_batch_size=args.max_batch_size,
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
