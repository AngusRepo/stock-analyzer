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
import datetime as dt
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
POST_FLIP_AUDIT_SCHEMA_VERSION = "stockvision-p5-post-flip-full-audit-v1"
STREAM_CHUNK_SIZE = 2000
# Cloudflare API: 1,200 requests per 5 minutes per user, then every call is blocked for 5 minutes.
D1_REST_MIN_REQUEST_INTERVAL_SEC = 0.25
D1_REST_MAX_BATCH_BYTES = 8 * 1024 * 1024

# SPEC §8.2 #4: Two-phase unrecorded-diff verification rules.
FULL_PRE_FLIP_DOMAINS: frozenset[str] = frozenset({"execution", "paper"})
RECENT_TRADING_DAYS_WINDOW = 5
UNDATED_SMALL_TABLE_HASH_MAX_ROWS = 5000
POST_FLIP_AUDIT_SLA_HOURS = 24.0

DATE_COL_CANDIDATES: tuple[str, ...] = (
    "date",
    "prediction_date",
    "signal_date",
    "trade_date",
    "business_date",
    "created_at",
    "timestamp",
    "updated_at",
)
# CR r4 SA G.1: Modification timestamp columns used in advisory 24h post-rollback audit
# to distinguish rows legitimately modified after rollback from unchanged pre-rollback rows.
MODIFICATION_TS_COL_CANDIDATES: tuple[str, ...] = (
    "updated_at",
    "modified_at",
    "last_updated_at",
    "refreshed_at",
    "synced_at",
)


def _detect_modification_ts_column(cols: Sequence[str]) -> str | None:
    col_set = set(cols)
    for cand in MODIFICATION_TS_COL_CANDIDATES:
        if cand in col_set:
            return cand
    return None


def _parse_row_ts_utc(raw: Any) -> dt.datetime | None:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    try:
        return common.parse_utc_iso(s)
    except Exception:
        pass
    if " " in s and "T" not in s:
        try:
            return common.parse_utc_iso(s.replace(" ", "T") + "Z")
        except Exception:
            return None
    return None


def _build_keyset_where(
    key_cols: Sequence[str],
    last_vals: Sequence[Any],
    *,
    placeholder: str = "?",
) -> tuple[str, list[Any]]:
    """Build strict lexicographic `key > last_vals` keyset predicate (ZERO OFFSET!).

    Uses native row-value comparison `(k1, k2) > (?, ?)` when all key values are non-NULL
    (all StockVision PKs are NOT NULL and use B-tree index SEARCH); falls back to explicit
    disjunction if a NULL key component ever appears in synthetic keyless data.
    """
    if len(key_cols) == 1:
        if last_vals[0] is None:
            return f"{common.qident(key_cols[0])} IS NOT NULL", []
        return f"{common.qident(key_cols[0])} > {placeholder}", [last_vals[0]]
    if all(v is not None for v in last_vals):
        lhs = "(" + ", ".join(common.qident(c) for c in key_cols) + ")"
        rhs = "(" + ", ".join(placeholder for _ in key_cols) + ")"
        return f"{lhs} > {rhs}", list(last_vals)
    # Fallback for nullable tuple components (SQLite sorts NULLs first in ASC order)
    clauses: list[str] = []
    params: list[Any] = []
    for i, col in enumerate(key_cols):
        eq_parts: list[str] = []
        eq_params: list[Any] = []
        for j in range(i):
            if last_vals[j] is None:
                eq_parts.append(f"{common.qident(key_cols[j])} IS NULL")
            else:
                eq_parts.append(f"{common.qident(key_cols[j])} = {placeholder}")
                eq_params.append(last_vals[j])
        if last_vals[i] is None:
            cmp_part = f"{common.qident(col)} IS NOT NULL"
            cmp_params: list[Any] = []
        else:
            cmp_part = f"{common.qident(col)} > {placeholder}"
            cmp_params = [last_vals[i]]
        clauses.append("(" + " AND ".join(eq_parts + [cmp_part]) + ")")
        params.extend(eq_params)
        params.extend(cmp_params)
    return "(" + " OR ".join(clauses) + ")", params


def _backend_request_counter(backend: Any) -> int:
    if hasattr(backend, "requests_sent"):
        return int(getattr(backend, "requests_sent") or 0)
    if hasattr(backend, "equivalent_d1_requests"):
        return int(getattr(backend, "equivalent_d1_requests") or 0)
    return 0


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


class UnindexedFullScanForbiddenError(RuntimeError):
    """Raised fail-closed (CR r3 D3) when an unindexed full-table date scan is attempted outside freeze or >1x."""


PRE_UNFREEZE_COMPARE_SCHEMA_VERSION = "stockvision-p5-pre-unfreeze-full-compare-v1"
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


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
        keep_foreign_keys_off: bool = False,  # D1 always enforces foreign keys
    ) -> None:
        if not (1 <= max_batch_size <= common.D1_MAX_BATCH_STATEMENTS):
            raise ValueError(f"max_batch_size must be 1..{common.D1_MAX_BATCH_STATEMENTS}")
        self.sqlite_dir = sqlite_dir
        self.max_batch_size = max_batch_size
        self.keep_foreign_keys_off = keep_foreign_keys_off
        self._conns: dict[str, sqlite3.Connection] = {}
        self.batches_executed = 0
        self.statements_executed = 0
        self.equivalent_d1_requests = 0

    def conn_for(self, domain: str) -> sqlite3.Connection:
        if domain not in self._conns:
            db_path = self.sqlite_dir / f"{domain}.sqlite"
            if not db_path.exists():
                raise FileNotFoundError(f"Missing D1/SQLite DB for domain {domain}: {db_path.name}")
            conn = sqlite3.connect(str(db_path))
            conn.execute(f"PRAGMA foreign_keys = {'OFF' if self.keep_foreign_keys_off else 'ON'}")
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

    def fetch_domain_table_counts(self, domain: str, tables: Sequence[str]) -> dict[str, int]:
        conn = self.conn_for(domain)
        out: dict[str, int] = {}
        if tables:
            self.equivalent_d1_requests += (len(tables) + self.max_batch_size - 1) // self.max_batch_size
        for t in tables:
            row = conn.execute(f"SELECT COUNT(*) FROM {common.qident(t)}").fetchone()
            out[t] = int(row[0]) if row else 0
        return out

    def fetch_domain_recent_dates(
        self,
        domain: str,
        table_date_cols: Sequence[tuple[str, str]],
        limit: int = RECENT_TRADING_DAYS_WINDOW,
        indexed_tables: set[str] | None = None,
    ) -> dict[str, list[str]]:
        conn = self.conn_for(domain)
        today = _today_tw()
        tomorrow = _next_iso_day(today)
        idx_set = indexed_tables or set()
        out: dict[str, list[str]] = {}
        indexed_rounds_max = 0
        unindexed_count = 0
        for tbl, dcol in table_date_cols:
            q_tbl = common.qident(tbl)
            q_col = common.qident(dcol)
            if tbl in idx_set:
                # CR r3 D3: Iterative B-tree range seek (no substr/CAST on indexed column!).
                found: list[str] = []
                upper = tomorrow
                rounds = 0
                for _ in range(int(limit) * 4):
                    if len(found) >= int(limit):
                        break
                    rounds += 1
                    row = conn.execute(
                        f"SELECT {q_col} FROM {q_tbl} "
                        f"WHERE {q_col} >= '1900-01-01' AND {q_col} < ? "
                        f"ORDER BY {q_col} DESC LIMIT 1",
                        (upper,),
                    ).fetchone()
                    if not row or row[0] is None:
                        break
                    raw_val = str(row[0])
                    day = raw_val[:10]
                    if _ISO_DATE_RE.fullmatch(day) and day <= today:
                        if not found or found[-1] != day:
                            found.append(day)
                        upper = day
                    else:
                        if raw_val >= upper:
                            break
                        upper = raw_val
                indexed_rounds_max = max(indexed_rounds_max, rounds)
                out[tbl] = found
            else:
                unindexed_count += 1
                rows = conn.execute(
                    f"SELECT DISTINCT substr(CAST({q_col} AS TEXT), 1, 10) AS d "
                    f"FROM {q_tbl} "
                    f"WHERE {q_col} IS NOT NULL "
                    f"  AND {q_col} >= '1900-01-01' AND {q_col} < ? "
                    f"  AND substr(CAST({q_col} AS TEXT), 1, 10) GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' "
                    f"ORDER BY d DESC LIMIT ?",
                    (tomorrow, int(limit)),
                ).fetchall()
                out[tbl] = [str(r[0]) for r in rows if r and r[0] and str(r[0]) <= today]
        indexed_n = sum(1 for tbl, _ in table_date_cols if tbl in idx_set)
        if indexed_n and indexed_rounds_max:
            self.equivalent_d1_requests += indexed_rounds_max * ((indexed_n + self.max_batch_size - 1) // self.max_batch_size)
        if unindexed_count:
            self.equivalent_d1_requests += (unindexed_count + self.max_batch_size - 1) // self.max_batch_size
        return out

    def fetch_rows_for_dates(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        date_col: str,
        dates: Sequence[str],
        pk_cols: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        if not dates:
            return []
        conn = self.conn_for(domain)
        col_sql = ", ".join(common.qident(c) for c in cols)
        q_tbl = common.qident(table)
        q_col = common.qident(date_col)
        date_set = {str(d)[:10] for d in dates if _ISO_DATE_RE.fullmatch(str(d)[:10])}
        intervals = _iso_date_intervals(sorted(date_set))
        eff_page = min(STREAM_CHUNK_SIZE, common.WIDE_TABLE_DEFAULT_PAGE_SIZES.get(table, STREAM_CHUNK_SIZE))
        key_cols = [date_col] + [c for c in (pk_cols or ()) if c != date_col]
        order_sql = ", ".join(f"{common.qident(c)} ASC" for c in key_cols)
        out: list[dict[str, Any]] = []
        for lo, hi in intervals:
            if pk_cols:
                last_vals: list[Any] | None = None
                while True:
                    self.equivalent_d1_requests += 1
                    if last_vals is None:
                        sql = (
                            f"SELECT {col_sql} FROM {q_tbl} "
                            f"WHERE {q_col} >= ? AND {q_col} < ? "
                            f"ORDER BY {order_sql} LIMIT ?"
                        )
                        params: list[Any] = [lo, hi, int(eff_page)]
                    else:
                        ks_where, ks_params = _build_keyset_where(key_cols, last_vals, placeholder="?")
                        sql = (
                            f"SELECT {col_sql} FROM {q_tbl} "
                            f"WHERE {q_col} >= ? AND {q_col} < ? AND {ks_where} "
                            f"ORDER BY {order_sql} LIMIT ?"
                        )
                        # Start at the last date seen: `lo` would re-read every earlier day on every page.
                        params = [last_vals[0], hi, *ks_params, int(eff_page)]
                    rows = conn.execute(sql, params).fetchall()
                    for r in rows:
                        rec = {c: v for c, v in zip(cols, r)}
                        if str(rec.get(date_col) or "")[:10] in date_set:
                            out.append(rec)
                    if len(rows) < eff_page:
                        break
                    last_rec = {c: v for c, v in zip(cols, rows[-1])}
                    last_vals = [last_rec.get(c) for c in key_cols]
            else:
                rows = conn.execute(
                    f"SELECT {col_sql} FROM {q_tbl} WHERE {q_col} >= ? AND {q_col} < ?",
                    (lo, hi),
                ).fetchall()
                self.equivalent_d1_requests += max(1, (len(rows) // eff_page) + 1)
                for r in rows:
                    rec = {c: v for c, v in zip(cols, r)}
                    if str(rec.get(date_col) or "")[:10] in date_set:
                        out.append(rec)
        return out

    def iter_table_rows_keyset(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        pk_cols: Sequence[str],
        page_size: int = STREAM_CHUNK_SIZE,
    ) -> Any:
        """CR r4 #16/#17: Stream rows page-by-page using PK keyset pagination (ZERO OFFSET, O(page) RAM)."""
        conn = self.conn_for(domain)
        col_sql = ", ".join(common.qident(c) for c in cols)
        order_sql = ", ".join(f"{common.qident(c)} ASC" for c in pk_cols)
        q_tbl = common.qident(table)
        eff_page = min(page_size, common.WIDE_TABLE_DEFAULT_PAGE_SIZES.get(table, page_size))
        last_pk: list[Any] | None = None
        while True:
            self.equivalent_d1_requests += 1
            if last_pk is None:
                sql = f"SELECT {col_sql} FROM {q_tbl} ORDER BY {order_sql} LIMIT ?"
                params: list[Any] = [int(eff_page)]
            else:
                ks_where, ks_params = _build_keyset_where(pk_cols, last_pk, placeholder="?")
                sql = f"SELECT {col_sql} FROM {q_tbl} WHERE {ks_where} ORDER BY {order_sql} LIMIT ?"
                params = [*ks_params, int(eff_page)]
            rows = conn.execute(sql, params).fetchall()
            if not rows:
                break
            for r in rows:
                rec = {c: v for c, v in zip(cols, r)}
                yield rec
            if len(rows) < eff_page:
                break
            last_rec = {c: v for c, v in zip(cols, rows[-1])}
            last_pk = [last_rec.get(c) for c in pk_cols]

    def fetch_table_rows_all(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        pk_cols: Sequence[str],
        page_size: int = STREAM_CHUNK_SIZE,
    ) -> list[dict[str, Any]]:
        return list(self.iter_table_rows_keyset(domain, table, cols, pk_cols, page_size=page_size))

    def count_archive_run_artifacts(self) -> int:
        self.equivalent_d1_requests += 1
        conn = self.conn_for("ops")
        ret_cls = sorted(common.ARCHIVE_RUN_ARTIFACT_RETENTION_CLASSES)
        schemas = sorted(common.ARCHIVE_RUN_ARTIFACT_SCHEMAS)
        ph_r = ", ".join("?" for _ in ret_cls)
        ph_s = ", ".join("?" for _ in schemas)
        row = conn.execute(
            f"SELECT COUNT(*) FROM \"run_artifacts\" "
            f"WHERE lower(COALESCE(retention_class, '')) IN ({ph_r}) "
            f"   OR COALESCE(schema_version, '') IN ({ph_s}) "
            f"   OR lower(COALESCE(domain, '')) LIKE 'retention_%' "
            f"   OR lower(COALESCE(domain, '')) LIKE 'audit_json_%'",
            ret_cls + schemas,
        ).fetchone()
        return int(row[0]) if row else 0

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
        min_request_interval_sec: float = D1_REST_MIN_REQUEST_INTERVAL_SEC,
        sleeper: Callable[[float], None] = time.sleep,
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
        self._min_interval = min_request_interval_sec
        self._sleeper = sleeper
        self._last_request_at: float | None = None
        self.requests_sent = 0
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
        if self._last_request_at is not None:
            wait = self._min_interval - (time.monotonic() - self._last_request_at)
            if wait > 0:
                self._sleeper(wait)
        self._last_request_at = time.monotonic()
        self.requests_sent += 1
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

    def fetch_rows_by_pks(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        pk_cols: Sequence[str],
        pk_vals_list: Sequence[Sequence[Any]],
    ) -> list[dict[str, Any] | None]:
        """Up to 100 single-row SELECTs per request (one request per key cannot finish inside 30 minutes)."""
        size = min(self.max_batch_size, common.WIDE_TABLE_DEFAULT_PAGE_SIZES.get(table, self.max_batch_size))
        col_sql = ", ".join(common.qident(c) for c in cols)
        out: list[dict[str, Any] | None] = []
        for i in range(0, len(pk_vals_list), size):
            batch: list[dict[str, Any]] = []
            for pk_vals in pk_vals_list[i : i + size]:
                where = " AND ".join(
                    f"{common.qident(c)} IS NULL" if v is None else f"{common.qident(c)} = ?"
                    for c, v in zip(pk_cols, pk_vals)
                )
                batch.append(
                    {
                        "sql": f"SELECT {col_sql} FROM {common.qident(table)} WHERE {where}",
                        "params": [_coerce_for_d1_rest_param(v) for v in pk_vals if v is not None],
                    }
                )
            res = self._post_query(domain, {"batch": batch})
            if len(res) != len(batch):
                raise RuntimeError(f"d1_rest_batch_result_count_mismatch:{domain}:{len(res)}!={len(batch)}")
            for entry in res:
                rows = entry.get("results") or []
                out.append(dict(rows[0]) if rows else None)
        return out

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

    def fetch_domain_table_counts(self, domain: str, tables: Sequence[str]) -> dict[str, int]:
        """Batch COUNT(*) for all tables in a domain into <= ceil(N/100) REST requests."""
        out: dict[str, int] = {}
        for i in range(0, len(tables), self.max_batch_size):
            chunk = list(tables[i : i + self.max_batch_size])
            batch = [{"sql": f"SELECT COUNT(*) AS cnt FROM {common.qident(t)}", "params": []} for t in chunk]
            res = self._post_query(domain, {"batch": batch})
            if len(res) != len(chunk):
                raise RuntimeError(f"d1_rest_count_batch_mismatch:{domain}:{len(res)}!={len(chunk)}")
            for tbl, entry in zip(chunk, res):
                rows = entry.get("results") or []
                if not rows or not isinstance(rows[0], dict) or not isinstance(rows[0].get("cnt"), int):
                    raise RuntimeError(f"d1_rest_count_unreadable:{domain}.{tbl}")
                out[tbl] = rows[0]["cnt"]
        return out

    def fetch_domain_recent_dates(
        self,
        domain: str,
        table_date_cols: Sequence[tuple[str, str]],
        limit: int = RECENT_TRADING_DAYS_WINDOW,
        indexed_tables: set[str] | None = None,
    ) -> dict[str, list[str]]:
        """Batch top-N distinct ISO dates for dated tables in a domain (CR r3 D3).

        - Tables in `indexed_tables`: iterative B-tree range seeks (`col >= '1900-01-01' AND col < ? ORDER BY col DESC LIMIT 1`),
          batched across tables (at most `limit` small batches, zero full-table scans!).
        - Tables without a leading date index: single-pass range-bounded DISTINCT scan.
        """
        today = _today_tw()
        tomorrow = _next_iso_day(today)
        idx_set = indexed_tables or set()
        out: dict[str, list[str]] = {tbl: [] for tbl, _ in table_date_cols}

        indexed_pairs = [(tbl, dcol) for tbl, dcol in table_date_cols if tbl in idx_set]
        unindexed_pairs = [(tbl, dcol) for tbl, dcol in table_date_cols if tbl not in idx_set]

        if indexed_pairs:
            upper_by_tbl: dict[str, str] = {tbl: tomorrow for tbl, _ in indexed_pairs}
            active: list[tuple[str, str]] = list(indexed_pairs)
            for _ in range(int(limit) * 4):
                active = [(t, c) for t, c in active if len(out[t]) < int(limit)]
                if not active:
                    break
                next_active: list[tuple[str, str]] = []
                for i in range(0, len(active), self.max_batch_size):
                    chunk = active[i : i + self.max_batch_size]
                    batch = [
                        {
                            "sql": (
                                f"SELECT {common.qident(dcol)} AS v "
                                f"FROM {common.qident(tbl)} "
                                f"WHERE {common.qident(dcol)} >= '1900-01-01' AND {common.qident(dcol)} < ? "
                                f"ORDER BY {common.qident(dcol)} DESC LIMIT 1"
                            ),
                            "params": [upper_by_tbl[tbl]],
                        }
                        for tbl, dcol in chunk
                    ]
                    res = self._post_query(domain, {"batch": batch})
                    if len(res) != len(chunk):
                        raise RuntimeError(f"d1_rest_recent_dates_mismatch:{domain}:{len(res)}!={len(chunk)}")
                    for (tbl, dcol), entry in zip(chunk, res):
                        rows = entry.get("results") or []
                        if not rows or not isinstance(rows[0], dict) or rows[0].get("v") is None:
                            continue
                        raw_val = str(rows[0]["v"])
                        day = raw_val[:10]
                        if _ISO_DATE_RE.fullmatch(day) and day <= today:
                            if not out[tbl] or out[tbl][-1] != day:
                                out[tbl].append(day)
                            upper_by_tbl[tbl] = day
                            if len(out[tbl]) < int(limit):
                                next_active.append((tbl, dcol))
                        elif raw_val < upper_by_tbl[tbl]:
                            upper_by_tbl[tbl] = raw_val
                            next_active.append((tbl, dcol))
                active = next_active

        for i in range(0, len(unindexed_pairs), self.max_batch_size):
            chunk = unindexed_pairs[i : i + self.max_batch_size]
            batch = [
                {
                    "sql": (
                        f"SELECT DISTINCT substr(CAST({common.qident(dcol)} AS TEXT), 1, 10) AS d "
                        f"FROM {common.qident(tbl)} "
                        f"WHERE {common.qident(dcol)} IS NOT NULL "
                        f"  AND {common.qident(dcol)} >= '1900-01-01' AND {common.qident(dcol)} < ? "
                        f"  AND substr(CAST({common.qident(dcol)} AS TEXT), 1, 10) GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' "
                        f"ORDER BY d DESC LIMIT ?"
                    ),
                    "params": [tomorrow, int(limit)],
                }
                for tbl, dcol in chunk
            ]
            res = self._post_query(domain, {"batch": batch})
            if len(res) != len(chunk):
                raise RuntimeError(f"d1_rest_recent_dates_mismatch:{domain}:{len(res)}!={len(chunk)}")
            for (tbl, _dcol), entry in zip(chunk, res):
                rows = entry.get("results") or []
                out[tbl] = [str(r["d"]) for r in rows if isinstance(r, dict) and r.get("d") and str(r["d"]) <= today]
        return out

    def fetch_rows_for_dates(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        date_col: str,
        dates: Sequence[str],
        pk_cols: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        if not dates:
            return []
        col_sql = ", ".join(common.qident(c) for c in cols)
        q_tbl = common.qident(table)
        q_col = common.qident(date_col)
        date_set = {str(d)[:10] for d in dates if _ISO_DATE_RE.fullmatch(str(d)[:10])}
        intervals = _iso_date_intervals(sorted(date_set))
        page_size = min(STREAM_CHUNK_SIZE, common.WIDE_TABLE_DEFAULT_PAGE_SIZES.get(table, STREAM_CHUNK_SIZE))
        key_cols = [date_col] + [c for c in (pk_cols or ()) if c != date_col]
        order_sql = ", ".join(f"{common.qident(c)} ASC" for c in key_cols)
        out: list[dict[str, Any]] = []
        for lo, hi in intervals:
            last_vals: list[Any] | None = None
            while True:
                # CR r3 D3 + CR r4 #16/#17: Bare-column range + keyset pagination (ZERO OFFSET!).
                if last_vals is None:
                    sql = (
                        f"SELECT {col_sql} FROM {q_tbl} "
                        f"WHERE {q_col} >= ? AND {q_col} < ? "
                        f"ORDER BY {order_sql} LIMIT ?"
                    )
                    params: list[Any] = [lo, hi, int(page_size)]
                else:
                    ks_where, ks_params = _build_keyset_where(key_cols, last_vals, placeholder="?")
                    sql = (
                        f"SELECT {col_sql} FROM {q_tbl} "
                        f"WHERE {q_col} >= ? AND {q_col} < ? AND {ks_where} "
                        f"ORDER BY {order_sql} LIMIT ?"
                    )
                    # Start at the last date seen: `lo` would re-read every earlier day on every page.
                    params = [last_vals[0], hi, *[_coerce_for_d1_rest_param(v) for v in ks_params], int(page_size)]
                res = self._post_query(domain, {"sql": sql, "params": params})
                rows = (res[0].get("results") or []) if res else []
                for r in rows:
                    rec = dict(r)
                    if str(rec.get(date_col) or "")[:10] in date_set:
                        out.append(rec)
                if len(rows) < page_size:
                    break
                last_rec = dict(rows[-1])
                last_vals = [last_rec.get(c) for c in key_cols]
        return out

    def iter_table_rows_keyset(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        pk_cols: Sequence[str],
        page_size: int = STREAM_CHUNK_SIZE,
    ) -> Any:
        """CR r4 #16/#17: Stream rows page-by-page via PK keyset pagination (ZERO OFFSET, 1.0x rows read, O(page) RAM)."""
        col_sql = ", ".join(common.qident(c) for c in cols)
        order_sql = ", ".join(f"{common.qident(c)} ASC" for c in pk_cols)
        q_tbl = common.qident(table)
        eff_page = min(page_size, common.WIDE_TABLE_DEFAULT_PAGE_SIZES.get(table, page_size))
        last_pk: list[Any] | None = None
        while True:
            if last_pk is None:
                sql = f"SELECT {col_sql} FROM {q_tbl} ORDER BY {order_sql} LIMIT ?"
                params: list[Any] = [int(eff_page)]
            else:
                ks_where, ks_params = _build_keyset_where(pk_cols, last_pk, placeholder="?")
                sql = f"SELECT {col_sql} FROM {q_tbl} WHERE {ks_where} ORDER BY {order_sql} LIMIT ?"
                params = [*[_coerce_for_d1_rest_param(v) for v in ks_params], int(eff_page)]
            res = self._post_query(domain, {"sql": sql, "params": params})
            rows = (res[0].get("results") or []) if res else []
            if not rows:
                break
            for r in rows:
                yield dict(r)
            if len(rows) < eff_page:
                break
            last_rec = dict(rows[-1])
            last_pk = [last_rec.get(c) for c in pk_cols]

    def fetch_table_rows_all(
        self,
        domain: str,
        table: str,
        cols: Sequence[str],
        pk_cols: Sequence[str],
        page_size: int = STREAM_CHUNK_SIZE,
    ) -> list[dict[str, Any]]:
        return list(self.iter_table_rows_keyset(domain, table, cols, pk_cols, page_size=page_size))

    def count_archive_run_artifacts(self) -> int:
        ret_cls = sorted(common.ARCHIVE_RUN_ARTIFACT_RETENTION_CLASSES)
        schemas = sorted(common.ARCHIVE_RUN_ARTIFACT_SCHEMAS)
        ph_r = ", ".join("?" for _ in ret_cls)
        ph_s = ", ".join("?" for _ in schemas)
        sql = (
            f"SELECT COUNT(*) AS cnt FROM \"run_artifacts\" "
            f"WHERE lower(COALESCE(retention_class, '')) IN ({ph_r}) "
            f"   OR COALESCE(schema_version, '') IN ({ph_s}) "
            f"   OR lower(COALESCE(domain, '')) LIKE 'retention_%' "
            f"   OR lower(COALESCE(domain, '')) LIKE 'audit_json_%'"
        )
        res = self._post_query("ops", {"sql": sql, "params": ret_cls + schemas})
        rows = (res[0].get("results") or []) if res else []
        if rows and isinstance(rows[0], dict):
            return int(rows[0].get("cnt", next(iter(rows[0].values()), 0)) or 0)
        return 0


def _fetch_d1_rows(
    backend: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    pk_vals_list: Sequence[Sequence[Any]],
) -> list[dict[str, Any] | None]:
    bulk = getattr(backend, "fetch_rows_by_pks", None)
    if bulk is not None:
        return bulk(domain, table, cols, pk_cols, pk_vals_list)
    return [backend.fetch_row_by_pk(domain, table, cols, pk_cols, v) for v in pk_vals_list]


def _fetch_pg_rows(
    p_cur: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    pk_dicts: Sequence[Mapping[str, Any]],
) -> dict[tuple[str, ...], dict[str, Any]]:
    """Rows still present in PG, by normalized PK. Keys containing NULL fall back to single lookups."""
    found: dict[tuple[str, ...], dict[str, Any]] = {}
    whole = [d for d in pk_dicts if all(d.get(c) is not None for c in pk_cols)]
    for d in pk_dicts:
        if any(d.get(c) is None for c in pk_cols):
            rec = _fetch_pg_row_by_pk(p_cur, domain, table, cols, pk_cols, d)
            if rec is not None:
                found[_normalize_pk_tuple(rec, pk_cols)] = rec
    if whole:
        p_cur.execute(
            "SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute "
            "WHERE attrelid = %s::regclass AND attname = ANY(%s)",
            (f"{common.qident(domain)}.{common.qident(table)}", list(pk_cols)),
        )
        types = {str(n): str(t) for n, t in p_cur.fetchall()}
        arrays = ", ".join(f"%s::{types[c]}[]" for c in pk_cols)
        p_cur.execute(
            f"SELECT {', '.join(common.qident(c) for c in cols)} "
            f"FROM {common.qident(domain)}.{common.qident(table)} "
            f"WHERE ({', '.join(common.qident(c) for c in pk_cols)}) IN (SELECT * FROM unnest({arrays}))",
            [[d[c] for d in whole] for c in pk_cols],
        )
        for raw in p_cur.fetchall():
            rec = {c: _coerce_pg_value_for_sqlite(v) for c, v in zip(cols, raw)}
            found[_normalize_pk_tuple(rec, pk_cols)] = rec
    return found


def order_statements_for_foreign_keys(
    logical: Mapping[str, Any], statements: Sequence[ParameterizedStatement]
) -> list[ParameterizedStatement]:
    """D1 enforces foreign keys and UNIQUE per statement: delete children first, then write parents first.

    UPDATE goes before INSERT so a changed row releases its old unique value first.
    """
    parents = {
        str(t["name"]): {str(f["ref_table"]) for f in (t.get("fks") or [])} - {str(t["name"])}
        for t in logical.get("tables", [])
    }
    depth: dict[str, int] = {}

    def _depth(name: str, seen: frozenset[str] = frozenset()) -> int:
        if name in seen:
            raise ReconciliationMismatchError(f"foreign_key_cycle:{name}")
        if name not in depth:
            depth[name] = 1 + max((_depth(p, seen | {name}) for p in parents.get(name, ())), default=-1)
        return depth[name]

    def _key(st: ParameterizedStatement) -> tuple[int, int, int]:
        if st.op == "DELETE":
            return (0, -_depth(st.table), 0)
        return (1, _depth(st.table), 0 if st.op == "UPDATE" else 1)

    return sorted(statements, key=_key)


def _chunk_statements(
    statements: Sequence[ParameterizedStatement], max_count: int
) -> list[list[ParameterizedStatement]]:
    chunks: list[list[ParameterizedStatement]] = []
    size = 0
    for st in statements:
        st_bytes = len(st.sql) + sum(len(v) if isinstance(v, (str, bytes)) else 16 for v in st.params)
        if not chunks or len(chunks[-1]) >= max_count or size + st_bytes > D1_REST_MAX_BATCH_BYTES:
            chunks.append([])
            size = 0
        chunks[-1].append(st)
        size += st_bytes
    return chunks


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


def _today_tw() -> str:
    """Rows dated in the future (calendars, corporate actions) must not use up the recent-days window."""
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date().isoformat()


def _next_iso_day(iso_day: str) -> str:
    return (dt.date.fromisoformat(iso_day) + dt.timedelta(days=1)).isoformat()


def _iso_date_intervals(dates: Sequence[str]) -> list[tuple[str, str]]:
    """Merge sorted ISO YYYY-MM-DD strings into minimal half-open [lo, hi) intervals for B-tree range queries."""
    valid = sorted({str(d)[:10] for d in dates if _ISO_DATE_RE.fullmatch(str(d)[:10])})
    if not valid:
        return []
    intervals: list[tuple[str, str]] = []
    start = dt.date.fromisoformat(valid[0])
    end = start
    for item in valid[1:]:
        cur = dt.date.fromisoformat(item)
        if cur == end + dt.timedelta(days=1):
            end = cur
        else:
            intervals.append((start.isoformat(), (end + dt.timedelta(days=1)).isoformat()))
            start = end = cur
    intervals.append((start.isoformat(), (end + dt.timedelta(days=1)).isoformat()))
    return intervals


def _leading_indexed_columns_by_table(logical: Mapping[str, Any]) -> dict[str, set[str]]:
    """CR r3 D3: Map table_name -> set of columns that lead a non-partial B-tree index, PK, or UNIQUE constraint."""
    out: dict[str, set[str]] = defaultdict(set)
    for idx in logical.get("indexes") or []:
        if idx.get("where"):
            continue
        cols = idx.get("cols") or []
        if cols:
            first = str(cols[0]).strip().split()[0].strip('"')
            if first:
                out[str(idx["table"])].add(first)
    for tmeta in logical.get("tables") or []:
        tname = str(tmeta["name"])
        pk_cols = [
            str(c["name"])
            for c in sorted([c for c in (tmeta.get("columns") or []) if c.get("pk")], key=lambda x: x["pk"])
        ]
        if pk_cols:
            out[tname].add(pk_cols[0])
        for u in tmeta.get("uniques") or []:
            ucols = u.get("cols") if isinstance(u, Mapping) else u
            if ucols:
                first = str(ucols[0]).strip().split()[0].strip('"')
                if first:
                    out[tname].add(first)
    return dict(out)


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
    ignore_d1_only_rows: bool = False,
    ignored_d1_only_out: list[int] | None = None,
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
        if ignore_d1_only_rows:
            if ignored_d1_only_out is not None:
                ignored_d1_only_out.append(len(unmatched_d1))
        else:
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
                "reason": "pre_rollback_row_missing_in_d1" if ignore_d1_only_rows else "pg_extra_key_not_in_changelog",
                "financial_redacted": common.is_financial_table(table),
            }
        )
    return diffs


def _iter_pg_rows_keyset(
    p_cur: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    page_size: int = STREAM_CHUNK_SIZE,
) -> Any:
    """CR r4 #17: Stream PG rows page-by-page using PK keyset pagination (O(page_size) RAM, ZERO OFFSET!)."""
    col_sql = ", ".join(common.qident(c) for c in cols)
    order_sql = ", ".join(f"{common.qident(c)} ASC" for c in pk_cols)
    q_dom = common.qident(domain)
    q_tbl = common.qident(table)
    pk_indices = [cols.index(c) for c in pk_cols]
    last_raw_pk: list[Any] | None = None
    while True:
        if last_raw_pk is None:
            sql = f"SELECT {col_sql} FROM {q_dom}.{q_tbl} ORDER BY {order_sql} LIMIT %s"
            params: list[Any] = [int(page_size)]
        else:
            ks_where, ks_params = _build_keyset_where(pk_cols, last_raw_pk, placeholder="%s")
            sql = f"SELECT {col_sql} FROM {q_dom}.{q_tbl} WHERE {ks_where} ORDER BY {order_sql} LIMIT %s"
            params = [*ks_params, int(page_size)]
        p_cur.execute(sql, params)
        batch = p_cur.fetchall()
        if not batch:
            break
        for raw in batch:
            rec = {c: _coerce_pg_value_for_sqlite(v) for c, v in zip(cols, raw)}
            if domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(rec):
                continue
            yield _normalize_pk_tuple(rec, pk_cols), rec
        if len(batch) < page_size:
            break
        last_row = batch[-1]
        last_raw_pk = [last_row[idx] for idx in pk_indices]


def _iter_d1_rows_keyset(
    backend: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    page_size: int = STREAM_CHUNK_SIZE,
) -> Any:
    """CR r4 #17: Stream D1 rows page-by-page via PK keyset pagination (O(page_size) RAM, ZERO OFFSET!)."""
    if hasattr(backend, "iter_table_rows_keyset"):
        row_iter = backend.iter_table_rows_keyset(domain, table, cols, pk_cols, page_size=page_size)
    else:
        row_iter = backend.fetch_table_rows_all(domain, table, cols, pk_cols, page_size=page_size)
    for rec in row_iter:
        if domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(rec):
            continue
        yield _normalize_pk_tuple(rec, pk_cols), rec


def _rows_have_value_diff(
    cols: Sequence[str],
    pg_rec: Mapping[str, Any],
    d1_rec: Mapping[str, Any],
) -> bool:
    for c in cols:
        pg_v, d1_v = pg_rec.get(c), d1_rec.get(c)
        if common.is_r2_json_pointer(pg_v) and d1_v is not None and not common.is_r2_json_pointer(d1_v):
            continue
        if not _values_equal(pg_v, d1_v):
            return True
    return False


def _verify_full_table_unrecorded_diffs_via_backend(
    *,
    p_cur: Any,
    backend: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    recorded_pks: set[tuple[str, ...]],
    archived_pks: set[tuple[str, ...]],
    verification_mode: str = "full_table_pre_flip",
    ignore_d1_only_rows: bool = False,
    ignored_d1_only_out: list[int] | None = None,
    post_rollback_advisory_cutoff: dt.datetime | None = None,
    mod_ts_col: str | None = None,
    advisory_stats_out: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """SPEC §8.2 #4 + CR r3 SA #3 + CR r4 #17 & SA G.1:
    Unified streaming PK-keyset merge-join across BOTH local SQLite and D1 REST.
    - ZERO `OFFSET` queries (1.0x rows read on D1 and PG).
    - Bounded O(page_size) memory for aligned tables (never loads both full tables into RAM).
    - When `post_rollback_advisory_cutoff` is set (SA G.1 advisory 24h audit), inspects ONLY
      pre-rollback rows that were NOT modified after rollback; post-rollback updates (by `mod_ts_col`)
      are ignored, and unclassifiable updates/deletes are listed separately without failing.
    """
    d1_iter = _iter_d1_rows_keyset(backend, domain, table, cols, pk_cols)
    pg_iter = _iter_pg_rows_keyset(p_cur, domain, table, cols, pk_cols)
    d1_next = next(d1_iter, None)
    pg_next = next(pg_iter, None)

    def _pk_sort_key(pk: tuple[str, ...], rec: Mapping[str, Any]) -> tuple[Any, ...]:
        out: list[Any] = []
        for c, _s in zip(pk_cols, pk):
            v = rec.get(c)
            if v is None:
                out.append((0, 0, ""))
            elif isinstance(v, (int, float)) and not isinstance(v, bool):
                out.append((1, float(v), ""))
            else:
                out.append((2, 0, str(v)))
        return tuple(out)

    advisory_mode = post_rollback_advisory_cutoff is not None
    unmatched_d1: dict[tuple[str, ...], dict[str, Any]] = {}
    unmatched_pg: dict[tuple[str, ...], dict[str, Any]] = {}
    val_diffs = 0
    verified_unchanged = 0
    post_rb_modified_ignored = 0
    unclassifiable_val_diffs = 0

    def _compare_pair(pk: tuple[str, ...], pg_rec: Mapping[str, Any], d1_rec: Mapping[str, Any]) -> None:
        nonlocal val_diffs, verified_unchanged, post_rb_modified_ignored, unclassifiable_val_diffs
        if pk in recorded_pks:
            return
        if not _rows_have_value_diff(cols, pg_rec, d1_rec):
            verified_unchanged += 1
            return
        if not advisory_mode:
            val_diffs += 1
            return
        # SA G.1 advisory 24h audit classification for differing pre-rollback rows:
        if mod_ts_col is not None:
            d1_ts = _parse_row_ts_utc(d1_rec.get(mod_ts_col))
            pg_ts = _parse_row_ts_utc(pg_rec.get(mod_ts_col))
            if d1_ts is not None and post_rollback_advisory_cutoff is not None and d1_ts > post_rollback_advisory_cutoff:
                post_rb_modified_ignored += 1
                return
            if (
                d1_ts is not None
                and pg_ts is not None
                and post_rollback_advisory_cutoff is not None
                and d1_ts <= post_rollback_advisory_cutoff
                and d1_ts == pg_ts
            ):
                val_diffs += 1
                return
        # Cannot distinguish post-rollback normal update vs anomaly -> list separately, do NOT fail!
        unclassifiable_val_diffs += 1

    while d1_next is not None or pg_next is not None:
        if d1_next is not None and pg_next is not None:
            d1_pk, d1_rec = d1_next
            pg_pk, pg_rec = pg_next
            if d1_pk == pg_pk:
                _compare_pair(d1_pk, pg_rec, d1_rec)
                d1_next = next(d1_iter, None)
                pg_next = next(pg_iter, None)
                continue
            if _pk_sort_key(d1_pk, d1_rec) < _pk_sort_key(pg_pk, pg_rec):
                if d1_pk in unmatched_pg:
                    _compare_pair(d1_pk, unmatched_pg.pop(d1_pk), d1_rec)
                elif d1_pk not in recorded_pks and d1_pk not in archived_pks:
                    unmatched_d1[d1_pk] = d1_rec
                d1_next = next(d1_iter, None)
            else:
                if pg_pk in unmatched_d1:
                    _compare_pair(pg_pk, pg_rec, unmatched_d1.pop(pg_pk))
                elif pg_pk not in recorded_pks:
                    unmatched_pg[pg_pk] = pg_rec
                pg_next = next(pg_iter, None)
        elif d1_next is not None:
            d1_pk, d1_rec = d1_next
            if d1_pk in unmatched_pg:
                _compare_pair(d1_pk, unmatched_pg.pop(d1_pk), d1_rec)
            elif d1_pk not in recorded_pks and d1_pk not in archived_pks:
                unmatched_d1[d1_pk] = d1_rec
            d1_next = next(d1_iter, None)
        else:
            assert pg_next is not None
            pg_pk, pg_rec = pg_next
            if pg_pk in unmatched_d1:
                _compare_pair(pg_pk, pg_rec, unmatched_d1.pop(pg_pk))
            elif pg_pk not in recorded_pks:
                unmatched_pg[pg_pk] = pg_rec
            pg_next = next(pg_iter, None)

    diffs: list[dict[str, Any]] = []
    unclassifiable: list[dict[str, Any]] = []
    if unmatched_d1:
        if ignore_d1_only_rows:
            if ignored_d1_only_out is not None:
                ignored_d1_only_out.append(len(unmatched_d1))
        else:
            diffs.append(
                {
                    "domain": domain,
                    "table": table,
                    "verification_mode": verification_mode,
                    "unrecorded_d1_only_count": len(unmatched_d1),
                    "reason": "pg_missing_key_unrecorded_and_not_in_r2_archive",
                    "financial_redacted": common.is_financial_table(table),
                }
            )
    if unmatched_pg:
        if advisory_mode:
            # SA G.1: Post-unfreeze resumed jobs can legitimately delete old rows -> unclassifiable, NOT failure!
            unclassifiable.append(
                {
                    "domain": domain,
                    "table": table,
                    "verification_mode": verification_mode,
                    "count": len(unmatched_pg),
                    "reason": "unclassifiable_pre_rollback_row_missing_in_d1",
                    "financial_redacted": common.is_financial_table(table),
                }
            )
        else:
            diffs.append(
                {
                    "domain": domain,
                    "table": table,
                    "verification_mode": verification_mode,
                    "unrecorded_pg_only_count": len(unmatched_pg),
                    "reason": "pre_rollback_row_missing_in_d1" if ignore_d1_only_rows else "pg_extra_key_not_in_changelog",
                    "financial_redacted": common.is_financial_table(table),
                }
            )
    if unclassifiable_val_diffs:
        unclassifiable.append(
            {
                "domain": domain,
                "table": table,
                "verification_mode": verification_mode,
                "count": unclassifiable_val_diffs,
                "reason": "unclassifiable_post_rollback_update_or_diff",
                "financial_redacted": common.is_financial_table(table),
            }
        )
    if val_diffs:
        diffs.append(
            {
                "domain": domain,
                "table": table,
                "verification_mode": verification_mode,
                "unrecorded_value_diff_count": val_diffs,
                "reason": "unchanged_pre_rollback_row_diff" if advisory_mode else "unrecorded_value_diff",
                "financial_redacted": common.is_financial_table(table),
            }
        )
    if advisory_stats_out is not None:
        advisory_stats_out["verified_unchanged_rows"] = (
            int(advisory_stats_out.get("verified_unchanged_rows", 0)) + verified_unchanged
        )
        advisory_stats_out["post_rollback_modified_rows_ignored"] = (
            int(advisory_stats_out.get("post_rollback_modified_rows_ignored", 0)) + post_rb_modified_ignored
        )
        advisory_stats_out.setdefault("unclassifiable_rows", []).extend(unclassifiable)
    return diffs


def _count_pg_archive_run_artifacts(p_cur: Any) -> int:
    ret_classes = list(common.ARCHIVE_RUN_ARTIFACT_RETENTION_CLASSES)
    schemas = list(common.ARCHIVE_RUN_ARTIFACT_SCHEMAS)
    p_cur.execute(
        """
        SELECT COUNT(*)
          FROM ops.run_artifacts
         WHERE lower(COALESCE(retention_class, '')) = ANY(%s)
            OR COALESCE(schema_version, '') = ANY(%s)
            OR lower(COALESCE(domain, '')) LIKE 'retention_%%'
            OR lower(COALESCE(domain, '')) LIKE 'audit_json_%%'
        """,
        (ret_classes, schemas),
    )
    return int(p_cur.fetchone()[0] or 0)


def _single_pass_d1_unindexed_recent_scan(
    *,
    backend: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    date_col: str,
    pg_dates: Sequence[str],
    today: str,
    collect_all_if_undated_small: bool,
) -> tuple[list[str], list[dict[str, Any]], list[dict[str, Any]] | None, int]:
    """CR r4 #16: Single-pass PK-keyset scan over an unindexed dated table (1.0x rows read!).

    Simultaneously discovers D1's top-5 distinct valid ISO dates AND retains ONLY rows belonging to
    the running top-5 of `(pg_dates ∪ d1_seen_dates)` — immediately evicting any older date so
    neither a second scan nor full-table memory is ever required!
    """
    pg_date_set = {str(d)[:10] for d in pg_dates if _ISO_DATE_RE.fullmatch(str(d)[:10]) and str(d)[:10] <= today}
    d1_top_dates: set[str] = set()
    rows_by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
    active_window: set[str] = set(sorted(pg_date_set, reverse=True)[:RECENT_TRADING_DAYS_WINDOW])
    all_rows_small: list[dict[str, Any]] | None = [] if collect_all_if_undated_small else None
    rows_read = 0

    if hasattr(backend, "iter_table_rows_keyset"):
        row_iter = backend.iter_table_rows_keyset(domain, table, cols, pk_cols)
    else:
        row_iter = backend.fetch_table_rows_all(domain, table, cols, pk_cols)

    for rec in row_iter:
        rows_read += 1
        if all_rows_small is not None:
            if len(all_rows_small) <= UNDATED_SMALL_TABLE_HASH_MAX_ROWS:
                all_rows_small.append(rec)
            else:
                all_rows_small = None
        day = str(rec.get(date_col) or "")[:10]
        if _ISO_DATE_RE.fullmatch(day) and day <= today:
            if day not in d1_top_dates:
                d1_top_dates.add(day)
                if len(d1_top_dates) > RECENT_TRADING_DAYS_WINDOW:
                    d1_top_dates = set(sorted(d1_top_dates, reverse=True)[:RECENT_TRADING_DAYS_WINDOW])
                new_window = set(sorted(pg_date_set | d1_top_dates, reverse=True)[:RECENT_TRADING_DAYS_WINDOW])
                for evicted in list(rows_by_date.keys()):
                    if evicted not in new_window:
                        del rows_by_date[evicted]
                active_window = new_window
            if day in active_window:
                rows_by_date[day].append(rec)

    final_d1_dates = sorted(d1_top_dates, reverse=True)[:RECENT_TRADING_DAYS_WINDOW]
    final_recent_dates = sorted(pg_date_set | set(final_d1_dates), reverse=True)[:RECENT_TRADING_DAYS_WINDOW]
    kept_rows: list[dict[str, Any]] = []
    for d in final_recent_dates:
        kept_rows.extend(rows_by_date.get(d, ()))
    return final_d1_dates, kept_rows, all_rows_small, rows_read


def _verify_count_and_recent_5_days_unrecorded_diffs(
    *,
    p_cur: Any,
    backend: Any,
    domain: str,
    table: str,
    cols: Sequence[str],
    pk_cols: Sequence[str],
    date_col: str | None,
    pg_total_count: int,
    d1_total_count: int,
    pg_recorded_non_archive_count: int,
    pg_archive_total_count: int,
    d1_recorded_present_count: int,
    d1_archive_total_count: int,
    d1_unrecorded_arch_present_count: int,
    recorded_pks: set[tuple[str, ...]],
    archived_pks: set[tuple[str, ...]],
    d1_recent_dates: Sequence[str],
    date_col_indexed: bool = False,
    unindexed_cache_entry: Mapping[str, Any] | None = None,
    unindexed_scan_stats_out: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], str]:
    """SPEC §8.2 #4 + CR r4 #16:
    Verify exact unrecorded row count + recent 5 trading days canonical content hash.
    - Indexed dated tables (48 tables): B-tree index range seeks + keyset pagination (0 full scans, 0 OFFSET).
    - Unindexed dated tables: ONE single PK-keyset pass (1.0x rows read!) discovering top-5 dates AND rows
      simultaneously, cached per freeze session by redacted digest so resume executes 0 D1 scans!
    """
    diffs: list[dict[str, Any]] = []
    pg_unrec_cnt = pg_total_count - pg_archive_total_count - pg_recorded_non_archive_count
    d1_unrec_cnt = d1_total_count - d1_archive_total_count - d1_recorded_present_count - d1_unrecorded_arch_present_count

    mode_label = (
        "count_and_recent_5_trading_days_hash_pre_flip"
        if date_col is not None
        else (
            "count_and_full_hash_undated_pre_flip"
            if max(pg_total_count, d1_total_count) <= UNDATED_SMALL_TABLE_HASH_MAX_ROWS
            else "count_only_undated_pre_flip_deferred_full_24h"
        )
    )

    if pg_unrec_cnt != d1_unrec_cnt:
        diffs.append(
            {
                "domain": domain,
                "table": table,
                "verification_mode": mode_label,
                "pg_unrecorded_count": pg_unrec_cnt,
                "d1_unrecorded_count": d1_unrec_cnt,
                "reason": "unrecorded_row_count_mismatch",
                "financial_redacted": common.is_financial_table(table),
            }
        )

    if pg_total_count == 0 and d1_total_count == 0:
        return diffs, mode_label

    if date_col is not None:
        today = _today_tw()
        tomorrow = _next_iso_day(today)
        q_dom = common.qident(domain)
        q_tbl = common.qident(table)
        q_col = common.qident(date_col)
        p_cur.execute(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s AND column_name = %s",
            (domain, table, date_col),
        )
        dtype_row = p_cur.fetchone()
        pg_dtype = str(dtype_row[0]).lower() if dtype_row and dtype_row[0] else "text"
        is_pg_text = pg_dtype in ("text", "character varying", "character")

        if date_col_indexed and is_pg_text:
            # CR r3 D3: Iterative B-tree range seek on PG indexed text date column.
            pg_dates: list[str] = []
            upper = tomorrow
            for _ in range(RECENT_TRADING_DAYS_WINDOW * 4):
                if len(pg_dates) >= RECENT_TRADING_DAYS_WINDOW:
                    break
                p_cur.execute(
                    f"SELECT {q_col} FROM {q_dom}.{q_tbl} "
                    f"WHERE {q_col} >= '1900-01-01' AND {q_col} < %s "
                    f"ORDER BY {q_col} DESC LIMIT 1",
                    (upper,),
                )
                row = p_cur.fetchone()
                if not row or row[0] is None:
                    break
                raw_val = str(row[0])
                day = raw_val[:10]
                if _ISO_DATE_RE.fullmatch(day) and day <= today:
                    if not pg_dates or pg_dates[-1] != day:
                        pg_dates.append(day)
                    upper = day
                else:
                    if raw_val >= upper:
                        break
                    upper = raw_val
        elif pg_dtype == "date":
            p_cur.execute(
                f"SELECT DISTINCT to_char({q_col}, 'YYYY-MM-DD') AS d "
                f"FROM {q_dom}.{q_tbl} "
                f"WHERE {q_col} >= DATE '1900-01-01' AND {q_col} < %s::date "
                f"ORDER BY d DESC LIMIT %s",
                (tomorrow, RECENT_TRADING_DAYS_WINDOW),
            )
            pg_dates = [str(r[0]) for r in p_cur.fetchall() if r and r[0]]
        else:
            p_cur.execute(
                f"SELECT DISTINCT left(COALESCE({q_col}::text, ''), 10) AS d "
                f"FROM {q_dom}.{q_tbl} "
                f"WHERE left(COALESCE({q_col}::text, ''), 10) ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' "
                f"  AND left({q_col}::text, 10) <= %s "
                f"ORDER BY d DESC LIMIT %s",
                (today, RECENT_TRADING_DAYS_WINDOW),
            )
            pg_dates = [str(r[0]) for r in p_cur.fetchall() if r and r[0]]

        def _fetch_pg_rows_for_recent(target_dates: Sequence[str]) -> dict[tuple[str, ...], dict[str, Any]]:
            col_sql = ", ".join(common.qident(c) for c in cols)
            recent_set = set(target_dates)
            intervals = _iso_date_intervals(target_dates)
            pg_map: dict[tuple[str, ...], dict[str, Any]] = {}
            for lo, hi in intervals:
                if is_pg_text:
                    p_cur.execute(
                        f"SELECT {col_sql} FROM {q_dom}.{q_tbl} WHERE {q_col} >= %s AND {q_col} < %s",
                        (lo, hi),
                    )
                elif pg_dtype == "date":
                    p_cur.execute(
                        f"SELECT {col_sql} FROM {q_dom}.{q_tbl} WHERE {q_col} >= %s::date AND {q_col} < %s::date",
                        (lo, hi),
                    )
                else:
                    p_cur.execute(
                        f"SELECT {col_sql} FROM {q_dom}.{q_tbl} "
                        f"WHERE left(COALESCE({q_col}::text, ''), 10) >= %s AND left(COALESCE({q_col}::text, ''), 10) < %s",
                        (lo, hi),
                    )
                for raw in p_cur.fetchall():
                    rec = {c: _coerce_pg_value_for_sqlite(v) for c, v in zip(cols, raw)}
                    if str(rec.get(date_col) or "")[:10] not in recent_set:
                        continue
                    if domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(rec):
                        continue
                    pk = _normalize_pk_tuple(rec, pk_cols)
                    if pk not in recorded_pks:
                        pg_map[pk] = rec
            return pg_map

        # CR r4 #16: Unindexed dated tables use ONE single PK-keyset pass (NEVER scan for dates + 7 more scans for rows!)
        if not date_col_indexed:
            cached = unindexed_cache_entry
            if (
                isinstance(cached, Mapping)
                and cached.get("pg_dates_used") == pg_dates
                and cached.get("recorded_pks_count") == len(recorded_pks)
                and cached.get("archived_pks_count") == len(archived_pks)
                and cached.get("had_r2_pointer_alignment") is False
            ):
                eff_recent_dates = list(cached.get("recent_dates") or ())
                if eff_recent_dates:
                    pg_map = _fetch_pg_rows_for_recent(eff_recent_dates)
                    pg_cnt, pg_sha = common.compute_canonical_table_digest(
                        cols, [[r.get(c) for c in cols] for r in pg_map.values()]
                    )
                    if pg_cnt != int(cached.get("d1_cnt", -1)) or pg_sha != str(cached.get("d1_sha") or ""):
                        diffs.append(
                            {
                                "domain": domain,
                                "table": table,
                                "verification_mode": mode_label,
                                "recent_dates": eff_recent_dates,
                                "pg_recent_rows": pg_cnt,
                                "d1_recent_rows": cached.get("d1_cnt"),
                                "checksum_match": pg_sha == str(cached.get("d1_sha") or ""),
                                "reason": "unrecorded_recent_5_trading_days_hash_mismatch",
                                "financial_redacted": common.is_financial_table(table),
                            }
                        )
                    return diffs, mode_label
                return diffs, str(cached.get("mode_label") or mode_label)

            if d1_total_count > 0:
                req_before = _backend_request_counter(backend)
                scanned_d1_dates, scanned_d1_rows, all_rows_small, rows_read = _single_pass_d1_unindexed_recent_scan(
                    backend=backend,
                    domain=domain,
                    table=table,
                    cols=cols,
                    pk_cols=pk_cols,
                    date_col=date_col,
                    pg_dates=pg_dates,
                    today=today,
                    collect_all_if_undated_small=(max(pg_total_count, d1_total_count) <= UNDATED_SMALL_TABLE_HASH_MAX_ROWS),
                )
                req_used = max(0, _backend_request_counter(backend) - req_before)
            else:
                scanned_d1_dates, scanned_d1_rows, all_rows_small, rows_read, req_used = [], [], [], 0, 0

            recent_dates = sorted(set(pg_dates) | set(scanned_d1_dates), reverse=True)[:RECENT_TRADING_DAYS_WINDOW]
            if recent_dates:
                pg_map = _fetch_pg_rows_for_recent(recent_dates)
                d1_map: dict[tuple[str, ...], dict[str, Any]] = {}
                for rec in scanned_d1_rows:
                    if domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(rec):
                        continue
                    pk = _normalize_pk_tuple(rec, pk_cols)
                    if pk in recorded_pks:
                        continue
                    if pk in archived_pks and pk not in pg_map:
                        continue
                    d1_map[pk] = rec

                had_r2_align = False
                for pk, pg_rec in pg_map.items():
                    d1_rec = d1_map.get(pk)
                    if d1_rec is None:
                        continue
                    for c in cols:
                        pg_v, d1_v = pg_rec.get(c), d1_rec.get(c)
                        if common.is_r2_json_pointer(pg_v) and d1_v is not None and not common.is_r2_json_pointer(d1_v):
                            pg_rec[c] = d1_v
                            had_r2_align = True

                pg_cnt, pg_sha = common.compute_canonical_table_digest(
                    cols, [[r.get(c) for c in cols] for r in pg_map.values()]
                )
                d1_cnt, d1_sha = common.compute_canonical_table_digest(
                    cols, [[r.get(c) for c in cols] for r in d1_map.values()]
                )
                if unindexed_scan_stats_out is not None:
                    unindexed_scan_stats_out["executed"] = 1 if d1_total_count > 0 else 0
                    unindexed_scan_stats_out["rows_read"] = rows_read
                    unindexed_scan_stats_out["queries"] = req_used
                    unindexed_scan_stats_out["cache_entry"] = {
                        "pg_dates_used": pg_dates,
                        "d1_recent_dates": scanned_d1_dates,
                        "recent_dates": recent_dates,
                        "d1_cnt": d1_cnt,
                        "d1_sha": d1_sha,
                        "recorded_pks_count": len(recorded_pks),
                        "archived_pks_count": len(archived_pks),
                        "had_r2_pointer_alignment": had_r2_align,
                        "rows_read": rows_read,
                        "mode_label": mode_label,
                    }
                if pg_cnt != d1_cnt or pg_sha != d1_sha:
                    diffs.append(
                        {
                            "domain": domain,
                            "table": table,
                            "verification_mode": mode_label,
                            "recent_dates": recent_dates,
                            "pg_recent_rows": pg_cnt,
                            "d1_recent_rows": d1_cnt,
                            "checksum_match": pg_sha == d1_sha,
                            "reason": "unrecorded_recent_5_trading_days_hash_mismatch",
                            "financial_redacted": common.is_financial_table(table),
                        }
                    )
                return diffs, mode_label

            # Dated column exists but contains no valid YYYY-MM-DD values; reuse single-pass rows if small (0 extra scans!).
            if max(pg_total_count, d1_total_count) <= UNDATED_SMALL_TABLE_HASH_MAX_ROWS and all_rows_small is not None:
                mode_label = "count_and_full_hash_undated_pre_flip"
                pg_all = {
                    pk: rec
                    for pk, rec in _iter_pg_rows_keyset(p_cur, domain, table, cols, pk_cols)
                    if pk not in recorded_pks
                }
                d1_all: dict[tuple[str, ...], dict[str, Any]] = {}
                for rec in all_rows_small:
                    if domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(rec):
                        continue
                    pk = _normalize_pk_tuple(rec, pk_cols)
                    if pk in recorded_pks:
                        continue
                    if pk in archived_pks and pk not in pg_all:
                        continue
                    d1_all[pk] = rec
                for pk, pg_rec in pg_all.items():
                    d1_rec = d1_all.get(pk)
                    if d1_rec is None:
                        continue
                    for c in cols:
                        pg_v, d1_v = pg_rec.get(c), d1_rec.get(c)
                        if common.is_r2_json_pointer(pg_v) and d1_v is not None and not common.is_r2_json_pointer(d1_v):
                            pg_rec[c] = d1_v
                pg_cnt, pg_sha = common.compute_canonical_table_digest(
                    cols, [[r.get(c) for c in cols] for r in pg_all.values()]
                )
                d1_cnt, d1_sha = common.compute_canonical_table_digest(
                    cols, [[r.get(c) for c in cols] for r in d1_all.values()]
                )
                if pg_cnt != d1_cnt or pg_sha != d1_sha:
                    diffs.append(
                        {
                            "domain": domain,
                            "table": table,
                            "verification_mode": mode_label,
                            "pg_rows": pg_cnt,
                            "d1_rows": d1_cnt,
                            "checksum_match": pg_sha == d1_sha,
                            "reason": "unrecorded_value_diff",
                            "financial_redacted": common.is_financial_table(table),
                        }
                    )
            else:
                mode_label = "count_only_undated_pre_flip_deferred_full_24h"
            if unindexed_scan_stats_out is not None:
                unindexed_scan_stats_out["executed"] = 1 if d1_total_count > 0 else 0
                unindexed_scan_stats_out["rows_read"] = rows_read
                unindexed_scan_stats_out["queries"] = req_used
                unindexed_scan_stats_out["cache_entry"] = {
                    "pg_dates_used": pg_dates,
                    "d1_recent_dates": [],
                    "recent_dates": [],
                    "d1_cnt": d1_total_count,
                    "d1_sha": "",
                    "recorded_pks_count": len(recorded_pks),
                    "archived_pks_count": len(archived_pks),
                    "had_r2_pointer_alignment": False,
                    "rows_read": rows_read,
                    "mode_label": mode_label,
                }
            return diffs, mode_label

        recent_dates = sorted(set(pg_dates) | set(d1_recent_dates), reverse=True)[:RECENT_TRADING_DAYS_WINDOW]
        if recent_dates:
            pg_map = _fetch_pg_rows_for_recent(recent_dates)
            d1_rows = backend.fetch_rows_for_dates(domain, table, cols, date_col, recent_dates, pk_cols=pk_cols)
            d1_map = {}
            for rec in d1_rows:
                if domain == "ops" and table == "run_artifacts" and common.is_archive_class_run_artifact(rec):
                    continue
                pk = _normalize_pk_tuple(rec, pk_cols)
                if pk in recorded_pks:
                    continue
                if pk in archived_pks and pk not in pg_map:
                    continue
                d1_map[pk] = rec

            # Align R2 pointer columns where PG holds an R2 pointer and D1 preserves the full JSON.
            for pk, pg_rec in pg_map.items():
                d1_rec = d1_map.get(pk)
                if d1_rec is None:
                    continue
                for c in cols:
                    pg_v, d1_v = pg_rec.get(c), d1_rec.get(c)
                    if common.is_r2_json_pointer(pg_v) and d1_v is not None and not common.is_r2_json_pointer(d1_v):
                        pg_rec[c] = d1_v

            pg_cnt, pg_sha = common.compute_canonical_table_digest(
                cols, [[r.get(c) for c in cols] for r in pg_map.values()]
            )
            d1_cnt, d1_sha = common.compute_canonical_table_digest(
                cols, [[r.get(c) for c in cols] for r in d1_map.values()]
            )
            if pg_cnt != d1_cnt or pg_sha != d1_sha:
                diffs.append(
                    {
                        "domain": domain,
                        "table": table,
                        "verification_mode": mode_label,
                        "recent_dates": recent_dates,
                        "pg_recent_rows": pg_cnt,
                        "d1_recent_rows": d1_cnt,
                        "checksum_match": pg_sha == d1_sha,
                        "reason": "unrecorded_recent_5_trading_days_hash_mismatch",
                        "financial_redacted": common.is_financial_table(table),
                    }
                )
            return diffs, mode_label

        # Dated column exists but contains no valid YYYY-MM-DD values; fall back to full hash for small tables.
        if max(pg_total_count, d1_total_count) <= UNDATED_SMALL_TABLE_HASH_MAX_ROWS:
            mode_label = "count_and_full_hash_undated_pre_flip"
            diffs.extend(
                _verify_full_table_unrecorded_diffs_via_backend(
                    p_cur=p_cur,
                    backend=backend,
                    domain=domain,
                    table=table,
                    cols=cols,
                    pk_cols=pk_cols,
                    recorded_pks=recorded_pks,
                    archived_pks=archived_pks,
                    verification_mode=mode_label,
                )
            )
        else:
            mode_label = "count_only_undated_pre_flip_deferred_full_24h"
        return diffs, mode_label

    # Undated table: full hash pre-flip if small, else count-only pre-flip + 24h post-flip full audit.
    if max(pg_total_count, d1_total_count) <= UNDATED_SMALL_TABLE_HASH_MAX_ROWS:
        diffs.extend(
            _verify_full_table_unrecorded_diffs_via_backend(
                p_cur=p_cur,
                backend=backend,
                domain=domain,
                table=table,
                cols=cols,
                pk_cols=pk_cols,
                recorded_pks=recorded_pks,
                archived_pks=archived_pks,
                verification_mode=mode_label,
            )
        )
    return diffs, mode_label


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
    freeze_active: bool | None = None,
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
    # What D1 must hold afterwards for every key written: the row, or None when it must be gone.
    expected_after: dict[tuple[str, str], dict[tuple[str, ...], tuple[list[Any], dict[str, Any] | None]]] = defaultdict(dict)
    columns_of: dict[tuple[str, str], tuple[list[str], list[str]]] = {}
    total_verified_after_write = 0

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
    verification_modes_by_domain: dict[str, dict[str, str]] = {}
    d3_audit_by_domain: dict[str, dict[str, Any]] = {}
    total_indexed_range_tables = 0
    total_unindexed_scan_tables = 0
    total_unindexed_scans_executed = 0
    total_estimated_unindexed_scan_rows = 0
    total_unindexed_scan_rows_read = 0
    total_unindexed_scan_queries = 0
    total_pre_flip_compare_d1_requests = 0
    pre_flip_compare_requests_by_domain: dict[str, int] = {}
    unindexed_scanned_domains: set[str] = set(ckpt.get("unindexed_scan_completed_domains") or ())
    cached_unindexed_single_pass: dict[str, dict[str, Any]] = {
        str(d): dict(v) for d, v in (ckpt.get("unindexed_single_pass_cache") or {}).items() if isinstance(v, Mapping)
    }
    effective_freeze_active = (
        bool(freeze_active)
        if freeze_active is not None
        else ((freeze_receipt or {}).get("status") == "FROZEN_OK")
    )
    per_domain_summary: dict[str, Any] = {}
    planned_statements_by_domain: dict[str, list[ParameterizedStatement]] = defaultdict(list)

    def _plan(st: ParameterizedStatement, pk_cols: Sequence[str], rec: Mapping[str, Any]) -> None:
        planned_statements_by_domain[st.domain].append(st)
        expected_after[(st.domain, st.table)][_normalize_pk_tuple(rec, pk_cols)] = (
            [rec.get(c) for c in pk_cols],
            None if st.op == "DELETE" else dict(rec),
        )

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
                    dom_verification_modes: dict[str, str] = {}

                    active_tmetas: list[dict[str, Any]] = []
                    for tmeta in logical.get("tables", []):
                        tname = str(tmeta["name"])
                        if ddl_builder.is_excluded_table(domain, tname, exclusions):
                            continue
                        if common.is_excluded_backfill_table(tname):
                            dom_excluded_tables += 1
                            total_excluded_tables_skipped += 1
                            continue
                        active_tmetas.append(tmeta)

                    # SPEC §8.2 #4 + CR r3 D3 + CR r4 #16/#17:
                    # - Batch domain-wide D1 row counts upfront.
                    # - Indexed dated tables (48 tables): B-tree range seeks + keyset pagination (0 full scans).
                    # - Unindexed dated tables: DO NOT scan here for dates + scan again for rows! Instead enforce
                    #   freeze/once-per-freeze guard here and run ONE single PK-keyset pass (1.0x rows read) per table!
                    d1_table_counts: dict[str, int] = {}
                    d1_recent_dates_by_tbl: dict[str, list[str]] = {}
                    leading_idx_cols = _leading_indexed_columns_by_table(logical)
                    indexed_dated_tables: set[str] = set()
                    unindexed_dated_tables: list[str] = []
                    dom_est_unindexed_rows = 0
                    dom_unindexed_executed = 0
                    dom_unindexed_rows_read = 0
                    dom_unindexed_queries = 0
                    dom_pre_flip_requests = 0
                    dom_unindexed_cache: dict[str, Any] = dict(cached_unindexed_single_pass.get(domain) or {})
                    if changelog_active and verify_unrecorded_diffs and hasattr(backend, "fetch_domain_table_counts"):
                        _req0 = _backend_request_counter(backend)
                        d1_table_counts = backend.fetch_domain_table_counts(
                            domain, [str(t["name"]) for t in active_tmetas]
                        )
                        dom_pre_flip_requests += max(0, _backend_request_counter(backend) - _req0)
                        if domain not in FULL_PRE_FLIP_DOMAINS and hasattr(backend, "fetch_domain_recent_dates"):
                            indexed_non_empty: list[tuple[str, str]] = []
                            unindexed_non_empty: list[tuple[str, str]] = []
                            for tm in active_tmetas:
                                tn = str(tm["name"])
                                dc = _detect_date_column([str(c["name"]) for c in tm["columns"]])
                                if dc is None:
                                    continue
                                is_idx = dc in leading_idx_cols.get(tn, set())
                                if is_idx:
                                    indexed_dated_tables.add(tn)
                                if d1_table_counts.get(tn, 0) > 0:
                                    if is_idx:
                                        indexed_non_empty.append((tn, dc))
                                    else:
                                        unindexed_non_empty.append((tn, dc))
                                        unindexed_dated_tables.append(tn)
                                        dom_est_unindexed_rows += int(d1_table_counts.get(tn, 0))
                            if indexed_non_empty:
                                _req0 = _backend_request_counter(backend)
                                d1_recent_dates_by_tbl.update(
                                    backend.fetch_domain_recent_dates(
                                        domain, indexed_non_empty, indexed_tables=indexed_dated_tables
                                    )
                                )
                                dom_pre_flip_requests += max(0, _backend_request_counter(backend) - _req0)
                            if unindexed_non_empty:
                                if allow_formal_pg and not effective_freeze_active:
                                    raise UnindexedFullScanForbiddenError(
                                        f"REFUSED (CR r3 D3): unindexed dated full-table scan for domain={domain} "
                                        f"(tables={len(unindexed_dated_tables)}, estimated_rows={dom_est_unindexed_rows}) "
                                        "is only allowed during an active write freeze"
                                    )
                                if domain in unindexed_scanned_domains and not dom_unindexed_cache:
                                    raise UnindexedFullScanForbiddenError(
                                        f"REFUSED (CR r3 D3): unindexed dated full-table scan for domain={domain} "
                                        "already ran once in this freeze session"
                                    )
                                if domain not in unindexed_scanned_domains:
                                    print(
                                        f"[D3 unindexed-scan] domain={domain} tables={len(unindexed_dated_tables)} "
                                        f"estimated_d1_rows_read={dom_est_unindexed_rows}",
                                        file=sys.stderr,
                                    )

                    for tmeta in active_tmetas:
                        tname = str(tmeta["name"])
                        cols = [str(c["name"]) for c in tmeta["columns"]]
                        pk_cols = [str(c["name"]) for c in d1_exporter.pk_columns_of(tmeta)]
                        if not pk_cols and isinstance(backend, SqliteD1BatchWriter):
                            pk_cols = common.get_sqlite_pk_columns(backend.conn_for(domain), tname)
                        if not pk_cols:
                            pk_cols = list(cols)
                        columns_of[(domain, tname)] = (cols, pk_cols)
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

                            entries = [e for _k, e in sorted(chg_entries.items(), key=lambda x: x[1]["seq"])]
                            for e in entries:
                                if set(e["pk_dict"]) != set(pk_cols):
                                    raise ReconciliationMismatchError(
                                        f"changelog_key_columns_differ_from_d1:{domain}.{tname}:{sorted(e['pk_dict'])}"
                                    )
                            pg_rows: dict[tuple[str, ...], dict[str, Any]] = {}
                            d1_rows: list[dict[str, Any] | None] = []
                            for i in range(0, len(entries), STREAM_CHUNK_SIZE):
                                part = [e["pk_dict"] for e in entries[i : i + STREAM_CHUNK_SIZE]]
                                pg_rows.update(_fetch_pg_rows(p_cur, domain, tname, cols, pk_cols, part))
                                d1_rows.extend(
                                    _fetch_d1_rows(
                                        backend, domain, tname, cols, pk_cols, [[d.get(c) for c in pk_cols] for d in part]
                                    )
                                )

                            for entry, d1_rec in zip(entries, d1_rows):
                                pk_dict = entry["pk_dict"]
                                pk_norm = _normalize_pk_tuple(pk_dict, pk_cols)
                                recorded_pks_norm.add(pk_norm)
                                pg_rec = pg_rows.get(pk_norm)

                                if pg_rec is not None:
                                    # Rule 3: Skip archive-class ops.run_artifacts
                                    if domain == "ops" and tname == "run_artifacts" and common.is_archive_class_run_artifact(pg_rec):
                                        dom_excluded_artifacts += 1
                                        total_excluded_archive_artifacts_skipped += 1
                                        continue
                                    if d1_rec is None:
                                        assert_backfill_write_allowed(tname, pg_rec, None)
                                        _plan(
                                            build_insert_statement(domain, tname, cols, pk_cols, pg_rec),
                                            pk_cols,
                                            pg_rec,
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
                                            _plan(
                                                build_update_statement(domain, tname, cols, pk_cols, merged_rec),
                                                pk_cols,
                                                merged_rec,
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
                                            _plan(
                                                build_insert_statement(domain, tname, cols, pk_cols, restore_rec),
                                                pk_cols,
                                                restore_rec,
                                            )
                                            tbl_rest += 1
                                    else:
                                        # SA #1 / CR #8: Recorded business DELETE -> delete from D1 if present!
                                        if d1_rec is not None:
                                            _plan(
                                                build_delete_statement(domain, tname, pk_cols, pk_dict),
                                                pk_cols,
                                                pk_dict,
                                            )
                                            tbl_biz_del += 1

                            # Also handle any post-T0 R2 retention archive rows not seen in changelog (e.g., Rule 5 row).
                            unhandled_arch_pks = sorted(arch_pks - handled_arch_pks)
                            d1_unrec_arch_present = 0
                            if unhandled_arch_pks:
                                unhandled_arows = [arch_by_pk[pk] for pk in unhandled_arch_pks]
                                unhandled_pg = _fetch_pg_rows(p_cur, domain, tname, cols, pk_cols, unhandled_arows)
                                unhandled_d1 = _fetch_d1_rows(
                                    backend,
                                    domain,
                                    tname,
                                    cols,
                                    pk_cols,
                                    [[arow.get(c) for c in pk_cols] for arow in unhandled_arows],
                                )
                                for pk_norm, arow, d1_rec in zip(unhandled_arch_pks, unhandled_arows, unhandled_d1):
                                    if pk_norm in unhandled_pg:
                                        continue
                                    reconciled_cnt += 1
                                    if d1_rec is None:
                                        restore_rec = {c: arow.get(c) for c in cols}
                                        assert_backfill_write_allowed(tname, restore_rec, None)
                                        _plan(
                                            build_insert_statement(domain, tname, cols, pk_cols, restore_rec),
                                            pk_cols,
                                            restore_rec,
                                        )
                                        tbl_rest += 1
                                    else:
                                        d1_unrec_arch_present += 1

                            # SPEC §8.2 #4 (Phase 1 pre-flip unrecorded-diff check on BOTH SQLite and D1 REST!):
                            # - execution & paper: full-table compare before KV flip -> abort on diff.
                            # - core, research, market, ops: row counts + recent 5 trading days content hash -> abort on diff.
                            if verify_unrecorded_diffs and hasattr(backend, "fetch_table_rows_all"):
                                p_cur.execute(f"SELECT COUNT(*) FROM {common.qident(domain)}.{common.qident(tname)}")
                                pg_total_cnt = int(p_cur.fetchone()[0] or 0)
                                d1_total_cnt = int(d1_table_counts.get(tname, 0))
                                if domain in FULL_PRE_FLIP_DOMAINS:
                                    dom_verification_modes[tname] = "full_table_pre_flip"
                                    if pg_total_cnt > 0 or d1_total_cnt > 0:
                                        _req0 = _backend_request_counter(backend)
                                        unrec_diffs = _verify_full_table_unrecorded_diffs_via_backend(
                                            p_cur=p_cur,
                                            backend=backend,
                                            domain=domain,
                                            table=tname,
                                            cols=cols,
                                            pk_cols=pk_cols,
                                            recorded_pks=recorded_pks_norm,
                                            archived_pks=arch_pks,
                                            verification_mode="full_table_pre_flip",
                                        )
                                        dom_pre_flip_requests += max(0, _backend_request_counter(backend) - _req0)
                                        reconciliation_diffs.extend(unrec_diffs)
                                else:
                                    if domain == "ops" and tname == "run_artifacts":
                                        pg_arch_tot = _count_pg_archive_run_artifacts(p_cur)
                                        _req0 = _backend_request_counter(backend)
                                        d1_arch_tot = (
                                            backend.count_archive_run_artifacts()
                                            if hasattr(backend, "count_archive_run_artifacts")
                                            else 0
                                        )
                                        dom_pre_flip_requests += max(0, _backend_request_counter(backend) - _req0)
                                        pg_rec_non_arch = sum(
                                            1
                                            for r in pg_rows.values()
                                            if not common.is_archive_class_run_artifact(r)
                                        )
                                        d1_rec_present = sum(
                                            1
                                            for r in d1_rows
                                            if r is not None and not common.is_archive_class_run_artifact(r)
                                        )
                                    else:
                                        pg_arch_tot = 0
                                        d1_arch_tot = 0
                                        pg_rec_non_arch = len(pg_rows)
                                        d1_rec_present = sum(1 for r in d1_rows if r is not None)
                                    tbl_unidx_stats: dict[str, Any] = {}
                                    _req0 = _backend_request_counter(backend)
                                    unrec_diffs, vmode = _verify_count_and_recent_5_days_unrecorded_diffs(
                                        p_cur=p_cur,
                                        backend=backend,
                                        domain=domain,
                                        table=tname,
                                        cols=cols,
                                        pk_cols=pk_cols,
                                        date_col=date_col,
                                        pg_total_count=pg_total_cnt,
                                        d1_total_count=d1_total_cnt,
                                        pg_recorded_non_archive_count=pg_rec_non_arch,
                                        pg_archive_total_count=pg_arch_tot,
                                        d1_recorded_present_count=d1_rec_present,
                                        d1_archive_total_count=d1_arch_tot,
                                        d1_unrecorded_arch_present_count=d1_unrec_arch_present,
                                        recorded_pks=recorded_pks_norm,
                                        archived_pks=arch_pks,
                                        d1_recent_dates=d1_recent_dates_by_tbl.get(tname, ()),
                                        date_col_indexed=(tname in indexed_dated_tables),
                                        unindexed_cache_entry=dom_unindexed_cache.get(tname),
                                        unindexed_scan_stats_out=tbl_unidx_stats,
                                    )
                                    dom_pre_flip_requests += max(0, _backend_request_counter(backend) - _req0)
                                    if tbl_unidx_stats.get("executed"):
                                        dom_unindexed_executed += int(tbl_unidx_stats["executed"])
                                        dom_unindexed_rows_read += int(tbl_unidx_stats.get("rows_read", 0))
                                        dom_unindexed_queries += int(tbl_unidx_stats.get("queries", 0))
                                        if "cache_entry" in tbl_unidx_stats:
                                            dom_unindexed_cache[tname] = tbl_unidx_stats["cache_entry"]
                                    dom_verification_modes[tname] = vmode
                                    reconciliation_diffs.extend(unrec_diffs)
                            else:
                                dom_verification_modes[tname] = "not_run"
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
                                    _plan(
                                        build_insert_statement(domain, tname, cols, pk_cols, pg_rec),
                                        pk_cols,
                                        pg_rec,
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
                                        _plan(
                                            build_update_statement(domain, tname, cols, pk_cols, merged_rec),
                                            pk_cols,
                                            merged_rec,
                                        )
                                        tbl_upd += 1

                            for pk in sorted(post_t0_deleted_pks):
                                arow = arch_by_pk[pk]
                                restore_rec = {c: arow.get(c) for c in cols}
                                assert_backfill_write_allowed(tname, restore_rec, None)
                                _plan(
                                    build_insert_statement(domain, tname, cols, pk_cols, restore_rec),
                                    pk_cols,
                                    restore_rec,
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
                    total_pre_flip_compare_d1_requests += dom_pre_flip_requests
                    pre_flip_compare_requests_by_domain[domain] = dom_pre_flip_requests
                    if changelog_active and verify_unrecorded_diffs and domain not in FULL_PRE_FLIP_DOMAINS:
                        if dom_unindexed_executed > 0:
                            unindexed_scanned_domains.add(domain)
                            cached_unindexed_single_pass[domain] = dom_unindexed_cache
                            ckpt["unindexed_scan_completed_domains"] = sorted(unindexed_scanned_domains)
                            ckpt["unindexed_single_pass_cache"] = cached_unindexed_single_pass
                            _save_checkpoint(checkpoint_file, ckpt)
                        total_indexed_range_tables += len(indexed_dated_tables)
                        total_unindexed_scan_tables += len(unindexed_dated_tables)
                        total_unindexed_scans_executed += dom_unindexed_executed
                        total_estimated_unindexed_scan_rows += dom_est_unindexed_rows
                        total_unindexed_scan_rows_read += dom_unindexed_rows_read
                        total_unindexed_scan_queries += dom_unindexed_queries
                        d3_audit_by_domain[domain] = {
                            "indexed_range_tables_count": len(indexed_dated_tables),
                            "unindexed_scan_tables_count": len(unindexed_dated_tables),
                            "unindexed_scans_executed": dom_unindexed_executed,
                            "estimated_unindexed_scan_rows": dom_est_unindexed_rows,
                            "unindexed_scan_rows_read": dom_unindexed_rows_read,
                            "unindexed_scan_queries": dom_unindexed_queries,
                        }
                    verification_modes_by_domain[domain] = dom_verification_modes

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
        # The plan above was built from what D1 holds now, so a resumed run only plans what is still missing.
        # The checkpoint is a progress log; skipping by it would drop keys that changed again since.
        if apply:
            for domain in ordered_domains:
                pending_stmts = order_statements_for_foreign_keys(
                    logical_by_domain[domain], planned_statements_by_domain.get(domain, [])
                )
                for chunk in _chunk_statements(pending_stmts, max_batch_size):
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

                for (dom, tname), expected in expected_after.items():
                    if dom != domain:
                        continue
                    cols, pk_cols = columns_of[(dom, tname)]
                    items = list(expected.values())
                    actual = _fetch_d1_rows(backend, dom, tname, cols, pk_cols, [v for v, _ in items])
                    bad = sum(
                        1
                        for (_, want), got in zip(items, actual)
                        if (want is None) != (got is None)
                        or (want is not None and any(not _values_equal(want.get(c), got.get(c)) for c in cols))
                    )
                    if bad:
                        raise ReconciliationMismatchError(f"d1_readback_mismatch:{dom}.{tname}:rows={bad}")
                    total_verified_after_write += len(items)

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
        "rows_verified_after_write": total_verified_after_write,
        "checkpoint_role": "log_only",
        "unrecorded_diff_check": (
            "two_phase_pre_flip"
            if (verify_unrecorded_diffs and changelog_active and hasattr(backend, "fetch_table_rows_all"))
            else ("full" if (not changelog_active and isinstance(backend, SqliteD1BatchWriter)) else "not_run")
        ),
        "unrecorded_diff_verification_modes": verification_modes_by_domain,
        "pre_flip_compare_d1_requests": total_pre_flip_compare_d1_requests,
        "pre_flip_compare_requests_by_domain": pre_flip_compare_requests_by_domain,
        "d3_index_scan_audit": {
            "indexed_range_tables_count": total_indexed_range_tables,
            "unindexed_scan_tables_count": total_unindexed_scan_tables,
            "unindexed_scans_executed": total_unindexed_scans_executed,
            "estimated_unindexed_scan_rows": total_estimated_unindexed_scan_rows,
            "unindexed_scan_rows_read": total_unindexed_scan_rows_read,
            "unindexed_scan_queries": total_unindexed_scan_queries,
            "unindexed_scan_once_guard_enforced": True,
            "keyset_pagination_enforced": True,
            "per_domain": d3_audit_by_domain,
        },
        "d1_drift_check": (
            "full" if sqlite_dir is not None and (freeze_receipt or {}).get("baseline_table_digests") else "not_run"
        ),
        "per_domain": per_domain_summary,
        "elapsed_sec": round(time.monotonic() - t_start, 4),
        "status": "BACKFILL_OK" if apply else "PLAN_OK",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def run_pre_unfreeze_full_table_compare(
    *,
    domains: Sequence[str] = common.ROLLBACK_DOMAIN_ORDER,
    t0_utc: str,
    pg_dsn: str,
    sqlite_dir: Path | None = None,
    d1_backend: D1BatchBackend | None = None,
    allow_formal_pg: bool = False,
    r2_archive_dir: Path | None = None,
    rev: str = "HEAD",
    abort_on_diff: bool = True,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """CR r3 SA #3: Full-table exact 0-diff compare IMMEDIATELY after rollback write-back finishes,
    BEFORE unfreezing/re-enabling schedulers! Raises `ReconciliationMismatchError` on any diff when
    `abort_on_diff=True` so schedulers are NEVER resumed with divergent D1 state.
    """
    if psycopg is None:
        raise RuntimeError("psycopg is required for pre-unfreeze full-table compare")
    if not allow_formal_pg:
        pg_loader.assert_safe_test_dsn(pg_dsn)

    t_start = time.monotonic()
    started_at = common.utc_now_iso()
    exclusions = ddl_builder.load_exclusions()

    owns_sqlite = False
    backend: Any
    if d1_backend is not None:
        backend = d1_backend
    else:
        if sqlite_dir is None:
            raise ValueError("Either --sqlite-dir or a D1RestBatchWriter backend is required")
        backend = SqliteD1BatchWriter(sqlite_dir)
        owns_sqlite = True

    requests_before = _backend_request_counter(backend)
    diffs: list[dict[str, Any]] = []
    tables_checked = 0
    try:
        with psycopg.connect(pg_dsn) as p_conn:
            with p_conn.cursor() as p_cur:
                for domain in domains:
                    logical = schema_logical.extract_logical_from_repo(domain, rev=rev)
                    r2_info = load_post_t0_pg_retention_archives(
                        p_cur=p_cur,
                        domain=domain,
                        t0_utc=t0_utc,
                        r2_archive_dir=r2_archive_dir,
                    )
                    archived_by_table: dict[str, list[dict[str, Any]]] = r2_info["archived_rows_by_table"]
                    for tmeta in logical.get("tables", []):
                        tname = str(tmeta["name"])
                        if ddl_builder.is_excluded_table(domain, tname, exclusions):
                            continue
                        if common.is_excluded_backfill_table(tname):
                            continue
                        cols = [str(c["name"]) for c in tmeta["columns"]]
                        pk_cols = [str(c["name"]) for c in d1_exporter.pk_columns_of(tmeta)]
                        if not pk_cols and isinstance(backend, SqliteD1BatchWriter):
                            pk_cols = common.get_sqlite_pk_columns(backend.conn_for(domain), tname)
                        if not pk_cols:
                            pk_cols = list(cols)
                        arch_pks = {_normalize_pk_tuple(ar, pk_cols) for ar in archived_by_table.get(tname, [])}
                        tbl_diffs = _verify_full_table_unrecorded_diffs_via_backend(
                            p_cur=p_cur,
                            backend=backend,
                            domain=domain,
                            table=tname,
                            cols=cols,
                            pk_cols=pk_cols,
                            recorded_pks=set(),
                            archived_pks=arch_pks,
                            verification_mode="full_table_pre_unfreeze",
                            ignore_d1_only_rows=False,
                        )
                        tables_checked += 1
                        diffs.extend(tbl_diffs)
    finally:
        if owns_sqlite and isinstance(backend, SqliteD1BatchWriter):
            backend.close_all()

    receipt: dict[str, Any] = {
        "schema_version": PRE_UNFREEZE_COMPARE_SCHEMA_VERSION,
        "git_sha": common.git_head_sha(),
        "started_at": started_at,
        "finished_at": common.utc_now_iso(),
        "t0_utc": t0_utc,
        "domains": list(domains),
        "tables_checked": tables_checked,
        "d1_requests": _backend_request_counter(backend) - requests_before,
        "diff_count": len(diffs),
        "diffs": diffs,
        "exact_match": len(diffs) == 0,
        "elapsed_sec": round(time.monotonic() - t_start, 4),
        "status": "PASS" if len(diffs) == 0 else "DIFF_FOUND",
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    if abort_on_diff and len(diffs) > 0:
        raise ReconciliationMismatchError(
            f"pre_unfreeze_full_table_diff_found:{len(diffs)}:{json.dumps(diffs[:10], ensure_ascii=False)}"
        )
    return receipt


def run_post_flip_full_table_audit(
    *,
    domains: Sequence[str] = ("core", "research", "market", "ops"),
    t0_utc: str,
    pg_dsn: str,
    sqlite_dir: Path | None = None,
    d1_backend: D1BatchBackend | None = None,
    allow_formal_pg: bool = False,
    r2_archive_dir: Path | None = None,
    rollback_completed_at_utc: str | None = None,
    now_utc: str | None = None,
    alert_fn: Callable[[Mapping[str, Any]], None] | None = None,
    rev: str = "HEAD",
    out_path: Path | None = None,
) -> dict[str, Any]:
    """SPEC §8.2 #4 + CR r4 SA G.1 (Advisory-only 24h post-rollback comparison):
    - Reference-only (`advisory_only=True`, `is_pass_gate=False`, NEVER a pass/fail gate!).
      The hard gate is `run_pre_unfreeze_full_table_compare` BEFORE unfreezing schedulers.
    - Inspects ONLY pre-rollback rows that have NOT been modified after `rollback_completed_at_utc`.
    - Newly inserted D1 rows (`post_rollback_new_d1_rows_ignored`) and rows with a modification
      timestamp > `rollback_completed_at_utc` (`post_rollback_modified_rows_ignored`) are ignored.
    - Rows whose post-rollback mutation cannot be distinguished (e.g. tables without a modification
      timestamp column, or pre-rollback rows deleted after unfreeze) are listed separately in
      `unclassifiable_rows` and do NOT count as failures!
    """
    if psycopg is None:
        raise RuntimeError("psycopg is required for post-flip full-table audit")
    if not rollback_completed_at_utc:
        raise ValueError("REFUSED: rollback_completed_at_utc is required; without it the 24h limit cannot be checked")
    if not allow_formal_pg:
        pg_loader.assert_safe_test_dsn(pg_dsn)

    rb_dt = common.parse_utc_iso(rollback_completed_at_utc)
    t_start = time.monotonic()
    started_at = common.utc_now_iso()
    exclusions = ddl_builder.load_exclusions()

    owns_sqlite = False
    backend: Any
    if d1_backend is not None:
        backend = d1_backend
    else:
        if sqlite_dir is None:
            raise ValueError("Either --sqlite-dir or a D1RestBatchWriter backend is required")
        backend = SqliteD1BatchWriter(sqlite_dir)
        owns_sqlite = True

    diffs: list[dict[str, Any]] = []
    verification_modes: dict[str, dict[str, str]] = {}
    ignored_new_d1_counts: list[int] = []
    advisory_stats: dict[str, Any] = {
        "verified_unchanged_rows": 0,
        "post_rollback_modified_rows_ignored": 0,
        "unclassifiable_rows": [],
    }
    tables_checked = 0

    try:
        with psycopg.connect(pg_dsn) as p_conn:
            with p_conn.cursor() as p_cur:
                for domain in domains:
                    logical = schema_logical.extract_logical_from_repo(domain, rev=rev)
                    r2_info = load_post_t0_pg_retention_archives(
                        p_cur=p_cur,
                        domain=domain,
                        t0_utc=t0_utc,
                        r2_archive_dir=r2_archive_dir,
                    )
                    archived_by_table: dict[str, list[dict[str, Any]]] = r2_info["archived_rows_by_table"]
                    dom_modes: dict[str, str] = {}
                    for tmeta in logical.get("tables", []):
                        tname = str(tmeta["name"])
                        if ddl_builder.is_excluded_table(domain, tname, exclusions):
                            continue
                        if common.is_excluded_backfill_table(tname):
                            continue
                        cols = [str(c["name"]) for c in tmeta["columns"]]
                        pk_cols = [str(c["name"]) for c in d1_exporter.pk_columns_of(tmeta)]
                        if not pk_cols and isinstance(backend, SqliteD1BatchWriter):
                            pk_cols = common.get_sqlite_pk_columns(backend.conn_for(domain), tname)
                        if not pk_cols:
                            pk_cols = list(cols)
                        arch_pks = {_normalize_pk_tuple(ar, pk_cols) for ar in archived_by_table.get(tname, [])}
                        mod_ts_col = _detect_modification_ts_column(cols)
                        tbl_diffs = _verify_full_table_unrecorded_diffs_via_backend(
                            p_cur=p_cur,
                            backend=backend,
                            domain=domain,
                            table=tname,
                            cols=cols,
                            pk_cols=pk_cols,
                            recorded_pks=set(),
                            archived_pks=arch_pks,
                            verification_mode="full_table_post_flip_advisory",
                            ignore_d1_only_rows=True,
                            ignored_d1_only_out=ignored_new_d1_counts,
                            post_rollback_advisory_cutoff=rb_dt,
                            mod_ts_col=mod_ts_col,
                            advisory_stats_out=advisory_stats,
                        )
                        dom_modes[tname] = "full_table_post_flip_advisory"
                        tables_checked += 1
                        diffs.extend(tbl_diffs)
                    verification_modes[domain] = dom_modes
    finally:
        if owns_sqlite and isinstance(backend, SqliteD1BatchWriter):
            backend.close_all()

    finished_at = now_utc or common.utc_now_iso()
    fin_dt = common.parse_utc_iso(finished_at)
    hours_since_rollback = round((fin_dt - rb_dt).total_seconds() / 3600.0, 4)
    within_24h = 0.0 <= hours_since_rollback <= POST_FLIP_AUDIT_SLA_HOURS

    unclassifiable_rows = list(advisory_stats.get("unclassifiable_rows") or ())
    unclassifiable_count = sum(int(u.get("count", 0)) for u in unclassifiable_rows)
    # SA G.1: Reference-only! Unclassifiable rows do NOT count as failures.
    alert_required = len(diffs) > 0
    if len(diffs) > 0:
        status = "ADVISORY_DIFF_FOUND"
    elif not within_24h:
        status = "ADVISORY_DEADLINE_MISSED"
    else:
        status = "ADVISORY_OK"

    receipt: dict[str, Any] = {
        "schema_version": POST_FLIP_AUDIT_SCHEMA_VERSION,
        "git_sha": common.git_head_sha(),
        "started_at": started_at,
        "finished_at": finished_at,
        "t0_utc": t0_utc,
        "rollback_completed_at_utc": rollback_completed_at_utc,
        "hours_since_rollback": hours_since_rollback,
        "within_24h": within_24h,
        "domains": list(domains),
        "tables_checked": tables_checked,
        "advisory_only": True,
        "is_pass_gate": False,
        "pre_rollback_rows_only": True,
        "pre_rollback_unchanged_only": True,
        "verified_unchanged_rows": int(advisory_stats.get("verified_unchanged_rows", 0)),
        "post_rollback_new_d1_rows_ignored": sum(ignored_new_d1_counts),
        "post_rollback_modified_rows_ignored": int(advisory_stats.get("post_rollback_modified_rows_ignored", 0)),
        "unclassifiable_count": unclassifiable_count,
        "unclassifiable_rows": unclassifiable_rows,
        "diff_count": len(diffs),
        "diffs": diffs,
        "verification_modes": verification_modes,
        "alert_required": alert_required,
        "blocks_rollback": False,
        "elapsed_sec": round(time.monotonic() - t_start, 4),
        "status": status,
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    if alert_required and alert_fn is not None:
        alert_fn(receipt)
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
    p.add_argument("--checkpoint-file", type=Path, default=None, help="Log-only progress file (SA #2 / SPEC §8.2 #5)")
    p.add_argument("--max-batch-size", type=int, default=common.D1_MAX_BATCH_STATEMENTS)
    p.add_argument(
        "--post-flip-audit",
        action="store_true",
        help="Run SPEC §8.2 #4 Phase 2 post-flip 24h full-table audit across non-execution/non-paper domains (read-only)",
    )
    p.add_argument(
        "--rollback-completed-at-utc",
        default=None,
        help="UTC ISO timestamp of rollback completion for 24h SLA tracking in --post-flip-audit",
    )
    p.add_argument("--rev", default="HEAD")
    p.add_argument("--out", type=Path, default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    domains = [d.strip() for d in args.domains.split(",") if d.strip()]
    try:
        if not args.post_flip_audit:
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

        if args.post_flip_audit:
            audit_domains = [d for d in domains if d not in FULL_PRE_FLIP_DOMAINS] or list(domains)
            receipt = run_post_flip_full_table_audit(
                domains=audit_domains,
                t0_utc=args.t0_utc,
                pg_dsn=pg_dsn,
                sqlite_dir=args.sqlite_dir,
                d1_backend=backend,
                allow_formal_pg=allow_formal,
                r2_archive_dir=args.r2_archive_dir,
                rollback_completed_at_utc=args.rollback_completed_at_utc,
                rev=args.rev,
                out_path=args.out,
            )
            print(json.dumps(receipt, indent=2, ensure_ascii=False))
            # SA G.1: 24h post-rollback audit is advisory/reference-only, never a pass/fail gate.
            return 0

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
