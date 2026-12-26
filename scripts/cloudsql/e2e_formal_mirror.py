#!/usr/bin/env python3
"""Card #972: Formal Cloud SQL Stage 1 Mirror Write E2E Probe (`e2e_formal_mirror.py`).

Source SPEC: `output/cloudsql-admin-tool-20261226/SPEC.md` §3.

Design & PG16 Schema-Name Note:
  - PostgreSQL 16 unconditionally reserves the `pg_*` schema prefix for system schemas
    and rejects `CREATE SCHEMA pg_mirror_e2e` with SQLSTATE `42939` (ReservedName) — the
    exact same PG16 rule documented in `pg_mirror_schema.sql` (`pg_mirror` -> `sv_mirror`).
  - Therefore this probe creates and cleans up the dedicated isolated schema `sv_mirror_e2e`
    (never touching `learning` or `sv_mirror`, so 12/30 `--initial-activation` stays 0-flush clean!).
  - Creates `sv_mirror_e2e` at start, drops it (`DROP SCHEMA IF EXISTS sv_mirror_e2e CASCADE`)
    at end AND in `finally` on ANY mid-run failure, and reads back `information_schema.schemata`
    confirming 0 residue.
  - Imports and executes the REAL production `ml-controller/pg_mirror/apply.py` (`apply_flush`)
    and `ml-controller/pg_mirror/translate.py` (`translate_flush_entries`) against synthetic
    dummy rows (`SYNTH_001`.., dummy integers; ZERO real stock tickers or real money amounts!).
  - Every write connection runs `SET ROLE sv_controller` and verifies `current_user == 'sv_controller'`
    before `apply_flush` runs, proving least-privilege `sv_controller` is sufficient.
  - Measures per-write `p50_ms` and `p95_ms` latency, proves idempotent replay (sending the exact
    same `flush_id` twice writes once), proves mid-batch atomicity (1 failing CHECK row rolls back
    both the preceding INSERT and `applied_flush_v1`), and compares `SELECT count(*)` across EVERY
    table in `learning` (and `sv_mirror`) before & after confirming 0 changes.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
from typing import Any, Callable, Sequence
import uuid

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import formal_pg_conn as fpc  # noqa: E402

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_REFUSED = 2

# PG16 forbids `pg_*` user schema names (SQLSTATE 42939 ReservedName); aligned with `sv_mirror` / `sv_compat`.
# Hardcoded (no --schema CLI override) so a typo can NEVER DROP SCHEMA ... CASCADE a real schema (CR r1 F4).
E2E_SCHEMA = "sv_mirror_e2e"
DEFAULT_E2E_SCHEMA = E2E_SCHEMA
FORBIDDEN_E2E_SCHEMAS: frozenset[str] = frozenset(
    {
        "learning",
        "sv_mirror",
        "sv_compat",
        "market",
        "core",
        "ops",
        "paper",
        "research",
        "execution",
        "public",
        "pg_catalog",
        "information_schema",
    }
)
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Synthetic probe table DDL (both SQLite for pg_mirror.translate catalog and PG16 for sv_mirror_e2e)
_SYNTH_SQLITE_DDL = """
CREATE TABLE e2e_mirror_probe (
  id INTEGER PRIMARY KEY,
  tag TEXT NOT NULL,
  seq_no INTEGER NOT NULL DEFAULT 0 CHECK (seq_no >= 0),
  score REAL
);
"""


class E2EMirrorError(RuntimeError):
    """Fail-closed E2E mirror verification error."""

    def __init__(self, message: str, *, exit_code: int = EXIT_ERROR) -> None:
        super().__init__(message)
        self.exit_code = exit_code


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _validate_e2e_schema(schema_name: str) -> str:
    s = (schema_name or "").strip()
    if not _SAFE_IDENT_RE.fullmatch(s):
        raise E2EMirrorError(f"REFUSED: unsafe E2E schema name {s!r}", exit_code=EXIT_REFUSED)
    low = s.lower()
    if low.startswith("pg_"):
        raise E2EMirrorError(
            f"REFUSED: PostgreSQL 16 reserves 'pg_' schema prefix (SQLSTATE 42939); use {DEFAULT_E2E_SCHEMA!r}",
            exit_code=EXIT_REFUSED,
        )
    if low in FORBIDDEN_E2E_SCHEMAS:
        raise E2EMirrorError(
            f"REFUSED: E2E probe must NEVER target production/system schema {s!r}",
            exit_code=EXIT_REFUSED,
        )
    return s


def _percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return round(ordered[0], 3)
    k = (len(ordered) - 1) * (pct / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return round(ordered[lo], 3)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo), 3)


def _snapshot_schema_counts(conn: Any, schema_name: str) -> dict[str, int]:
    """Return exact `{table_name: count}` for every table in `schema_name` (empty dict if schema absent)."""
    counts: dict[str, int] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (schema_name,))
        if cur.fetchone() is None:
            return counts
        cur.execute(
            """
            SELECT c.relname
              FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
             ORDER BY c.relname
            """,
            (schema_name,),
        )
        tables = [str(r[0]) for r in cur.fetchall()]
        for tbl in tables:
            if not _SAFE_IDENT_RE.fullmatch(tbl):
                continue
            cur.execute(f'SELECT COUNT(*) FROM "{schema_name}"."{tbl}"')
            counts[tbl] = int(cur.fetchone()[0])
    return counts


def _drop_and_verify_zero_residue(pg_spec: fpc.PgConnSpec, schema_name: str) -> int:
    """Drop isolated E2E schema CASCADE and read back information_schema.schemata count (must be 0)."""
    conn = pg_spec.open_connection(autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            cur.execute(
                "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = %s",
                (schema_name,),
            )
            return int(cur.fetchone()[0])
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _check_current_user_set_role(cur: Any, target_role: str = "sv_controller") -> tuple[bool, bool]:
    """Return `(is_superuser, has_set_option)` for CURRENT_USER on `target_role` via pg_auth_members (CR r1 F1)."""
    cur.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")
    srow = cur.fetchone()
    is_super = bool(srow[0]) if srow else False
    cur.execute(
        """
        SELECT COALESCE(bool_or(m.set_option), false)
          FROM pg_auth_members m
          JOIN pg_roles r ON r.oid = m.roleid
          JOIN pg_roles mem ON mem.oid = m.member
         WHERE r.rolname = %s
           AND mem.rolname = current_user
        """,
        (target_role,),
    )
    mrow = cur.fetchone()
    has_set = bool(mrow[0]) if mrow else False
    return is_super, has_set


def _revoke_temp_set_role_and_verify(pg_spec: fpc.PgConnSpec, target_role: str = "sv_controller") -> bool:
    """Revoke temporary self-granted SET option and read back pg_auth_members confirming set_option=false (CR r1 F1)."""
    conn = pg_spec.open_connection(autocommit=True)
    try:
        with conn.cursor() as cur:
            cur.execute(f'REVOKE "{target_role}" FROM CURRENT_USER GRANTED BY CURRENT_USER')
            _, has_set_after = _check_current_user_set_role(cur, target_role=target_role)
            return not has_set_after
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _setup_e2e_schema(
    pg_spec: fpc.PgConnSpec,
    schema_name: str,
    *,
    allow_temp_set_role_grant: bool = True,
) -> bool:
    """Create isolated E2E schema + synthetic probe table + mirror control tables, granting DML-only to sv_controller.

    Returns `True` iff this setup temporarily executed `GRANT sv_controller TO CURRENT_USER WITH INHERIT FALSE, SET TRUE`
    for a non-superuser admin (Cloud SQL `postgres` / `cloudsqlsuperuser`, CR r1 F1) so `finally` knows to revoke it.
    """
    granted_temp_set_role = False
    conn = pg_spec.open_connection(autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller'")
            if cur.fetchone() is None:
                raise E2EMirrorError(
                    "REFUSED: role sv_controller does not exist (apply roles.sql & grants_stage1.sql first)",
                    exit_code=EXIT_REFUSED,
                )
            # CR r1 F1: On PG16+ Cloud SQL, `postgres` is non-superuser (CREATEROLE+CREATEDB); creating
            # sv_controller leaves set_option=false. Temporarily grant SET TRUE (INHERIT FALSE) iff not already set.
            is_super, has_set = _check_current_user_set_role(cur, target_role="sv_controller")
            if (not is_super) and (not has_set) and allow_temp_set_role_grant:
                cur.execute("GRANT sv_controller TO CURRENT_USER WITH INHERIT FALSE, SET TRUE")
                granted_temp_set_role = True

            cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
            cur.execute(f'CREATE SCHEMA "{schema_name}"')
            cur.execute(
                f"""
                CREATE TABLE "{schema_name}".applied_flush_v1 (
                  flush_id TEXT PRIMARY KEY,
                  source TEXT NOT NULL,
                  entry_count INTEGER NOT NULL CHECK (entry_count >= 0),
                  d1_changes INTEGER NOT NULL DEFAULT 0 CHECK (d1_changes >= 0),
                  pg_changes INTEGER NOT NULL DEFAULT 0 CHECK (pg_changes >= 0),
                  mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
                  applied_at TEXT NOT NULL
                );
                CREATE TABLE "{schema_name}".reconcile_queue_v1 (
                  id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                  table_name TEXT NOT NULL,
                  key_json TEXT,
                  reason TEXT NOT NULL,
                  enqueued_at TEXT NOT NULL,
                  state TEXT NOT NULL DEFAULT 'pending'
                    CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))
                );
                CREATE TABLE "{schema_name}".e2e_mirror_probe (
                  id BIGINT PRIMARY KEY,
                  tag TEXT NOT NULL,
                  seq_no BIGINT NOT NULL DEFAULT 0 CHECK (seq_no >= 0),
                  score DOUBLE PRECISION
                );
                """
            )
            # Mirror Stage 1 least-privilege grants for sv_controller (NO CREATE, NO TRUNCATE, NO ownership)
            cur.execute(f'REVOKE ALL ON SCHEMA "{schema_name}" FROM PUBLIC')
            cur.execute(f'REVOKE ALL ON SCHEMA "{schema_name}" FROM sv_controller')
            cur.execute(f'GRANT USAGE ON SCHEMA "{schema_name}" TO sv_controller')
            cur.execute(f'REVOKE ALL ON ALL TABLES IN SCHEMA "{schema_name}" FROM PUBLIC')
            cur.execute(f'REVOKE ALL ON ALL TABLES IN SCHEMA "{schema_name}" FROM sv_controller')
            cur.execute(
                f'GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA "{schema_name}" TO sv_controller'
            )
            cur.execute(f'REVOKE ALL ON ALL SEQUENCES IN SCHEMA "{schema_name}" FROM PUBLIC')
            cur.execute(f'REVOKE ALL ON ALL SEQUENCES IN SCHEMA "{schema_name}" FROM sv_controller')
            cur.execute(
                f'GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA "{schema_name}" TO sv_controller'
            )
        conn.commit()
        return granted_temp_set_role
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _load_real_pg_mirror() -> tuple[Any, Any]:
    """Import REAL production ml-controller/pg_mirror/apply.py and translate.py."""
    from pg_mirror import apply as pg_apply  # type: ignore[import-not-found]
    from pg_mirror import translate as pg_translate  # type: ignore[import-not-found]

    return pg_apply, pg_translate


def run_e2e_probe(
    pg_spec: fpc.PgConnSpec,
    *,
    iterations: int = 10,
    on_before_cleanup: Callable[[], None] | None = None,
    allow_temp_set_role_grant: bool = True,
) -> dict[str, Any]:
    """Execute full E2E mirror write test using real pg_mirror.apply.apply_flush under SET ROLE sv_controller."""
    e2e_schema = _validate_e2e_schema(E2E_SCHEMA)
    if iterations < 1 or iterations > 200:
        raise E2EMirrorError(
            f"REFUSED: --iterations must be between 1 and 200 (got {iterations})",
            exit_code=EXIT_REFUSED,
        )

    pg_apply, pg_translate = _load_real_pg_mirror()
    sconn = sqlite3.connect(":memory:")
    try:
        sconn.executescript(_SYNTH_SQLITE_DDL)
        base_catalog = pg_translate.load_learning_schema_from_sqlite(sconn)
    finally:
        sconn.close()
    e2e_catalog = pg_translate.LearningSchemaCatalog(
        tables=base_catalog.tables,
        type_overrides=base_catalog.type_overrides,
        domain=e2e_schema,
    )

    # Snapshot learning & sv_mirror row counts BEFORE creating or touching anything
    admin_snap = pg_spec.open_connection(autocommit=True)
    try:
        learning_before = _snapshot_schema_counts(admin_snap, "learning")
        sv_mirror_before = _snapshot_schema_counts(admin_snap, "sv_mirror")
    finally:
        try:
            admin_snap.close()
        except Exception:
            pass

    def _sv_controller_conn_factory() -> Any:
        conn = pg_spec.open_connection(autocommit=False)
        try:
            with conn.cursor() as cur:
                cur.execute("SET ROLE sv_controller")
                cur.execute("SELECT current_user")
                cur_user = str((cur.fetchone() or [""])[0])
                if cur_user != "sv_controller":
                    raise E2EMirrorError(f"REFUSED: SET ROLE sv_controller failed (current_user={cur_user!r})")
            conn.commit()
            return conn
        except Exception:
            try:
                conn.close()
            except Exception:
                pass
            raise

    def _entries_translator(entries: Sequence[dict[str, Any]]) -> Sequence[Any]:
        return pg_translate.translate_flush_entries(entries, schema=e2e_catalog, target_schema=e2e_schema)

    orig_mirror_schema = pg_apply.MIRROR_SCHEMA
    run_tag = uuid.uuid4().hex[:8]
    latencies_ms: list[float] = []
    cleanup_remaining: int | None = None
    granted_temp_set_role = False
    temp_set_role_revoked = False
    probe_error: Exception | None = None
    cleanup_errors: list[str] = []

    try:
        granted_temp_set_role = _setup_e2e_schema(
            pg_spec,
            e2e_schema,
            allow_temp_set_role_grant=allow_temp_set_role_grant,
        )
        pg_apply.MIRROR_SCHEMA = e2e_schema
        breaker = pg_apply.MirrorCircuitBreaker(failure_threshold=20, cooldown_seconds=60.0)

        # 1. Measure N synthetic write batches via REAL pg_mirror.apply.apply_flush under SET ROLE sv_controller
        for i in range(1, iterations + 1):
            flush_id = f"e2e-lat-{run_tag}-{i:03d}"
            payload = {
                "flush_id": flush_id,
                "source": "e2e_formal_mirror",
                "entries": [
                    {
                        "seq": 1,
                        "sql": "INSERT INTO e2e_mirror_probe (id, tag, seq_no, score) VALUES (?, ?, ?, ?)",
                        "params": [i, f"SYNTH_{i:03d}", i, round(0.1 * i, 3)],
                        "d1_meta": {"changes": 1},
                    }
                ],
            }
            t0 = time.perf_counter()
            res = pg_apply.apply_flush(
                payload,
                conn_factory=_sv_controller_conn_factory,
                entries_translator=_entries_translator,
                breaker=breaker,
                write_outbox_on_failure=False,
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            latencies_ms.append(elapsed_ms)
            if res.status != "applied" or res.pg_changes != 1:
                raise E2EMirrorError(
                    f"E2E latency batch #{i} failed: status={res.status!r} "
                    f"error_class={res.error_class!r} pg_changes={res.pg_changes}"
                )

        # 2. Idempotent replay test: non-idempotent increment sent TWICE with identical flush_id writes ONCE
        idem_flush_id = f"e2e-idem-{run_tag}"
        idem_payload = {
            "flush_id": idem_flush_id,
            "source": "e2e_formal_mirror",
            "entries": [
                {
                    "seq": 1,
                    "sql": "UPDATE e2e_mirror_probe SET seq_no = seq_no + 1 WHERE id = ?",
                    "params": [1],
                    "d1_meta": {"changes": 1},
                }
            ],
        }
        idem_first = pg_apply.apply_flush(
            idem_payload,
            conn_factory=_sv_controller_conn_factory,
            entries_translator=_entries_translator,
            breaker=breaker,
            write_outbox_on_failure=False,
        )
        idem_second = pg_apply.apply_flush(
            idem_payload,
            conn_factory=_sv_controller_conn_factory,
            entries_translator=_entries_translator,
            breaker=breaker,
            write_outbox_on_failure=False,
        )
        if idem_first.status != "applied" or idem_second.status != "duplicate":
            raise E2EMirrorError(
                f"E2E idempotency failed: first={idem_first.status!r} second={idem_second.status!r}"
            )
        with _sv_controller_conn_factory() as vconn:
            with vconn.cursor() as vcur:
                vcur.execute(f'SELECT seq_no FROM "{e2e_schema}".e2e_mirror_probe WHERE id = 1')
                seq_after_replay = int(vcur.fetchone()[0])
                if seq_after_replay != 2:
                    raise E2EMirrorError(
                        f"E2E idempotency value mismatch: expected seq_no=2 (1+1 once), got {seq_after_replay}"
                    )

        # 3. Atomicity test: 1 valid INSERT + 1 CHECK-violating INSERT (seq_no = -1) -> entire batch rolls back!
        atomic_flush_id = f"e2e-atomic-{run_tag}"
        atomic_row_id = 90001
        atomic_payload = {
            "flush_id": atomic_flush_id,
            "source": "e2e_formal_mirror",
            "entries": [
                {
                    "seq": 1,
                    "sql": "INSERT INTO e2e_mirror_probe (id, tag, seq_no, score) VALUES (?, ?, ?, ?)",
                    "params": [atomic_row_id, "SYNTH_ROLLBACK_A", 10, 0.5],
                    "d1_meta": {"changes": 1},
                },
                {
                    "seq": 2,
                    "sql": "INSERT INTO e2e_mirror_probe (id, tag, seq_no, score) VALUES (?, ?, ?, ?)",
                    "params": [atomic_row_id + 1, "SYNTH_ROLLBACK_B", -1, 0.5],
                    "d1_meta": {"changes": 1},
                },
            ],
        }
        atomic_res = pg_apply.apply_flush(
            atomic_payload,
            conn_factory=_sv_controller_conn_factory,
            entries_translator=_entries_translator,
            breaker=breaker,
            write_outbox_on_failure=False,
        )
        if atomic_res.status != "failed" or atomic_res.error_class != "pg_23514":
            raise E2EMirrorError(
                f"E2E atomicity test expected status='failed'/error_class='pg_23514', "
                f"got status={atomic_res.status!r}/error_class={atomic_res.error_class!r}"
            )
        with _sv_controller_conn_factory() as vconn:
            with vconn.cursor() as vcur:
                vcur.execute(
                    f'SELECT COUNT(*) FROM "{e2e_schema}".e2e_mirror_probe WHERE id IN (%s, %s)',
                    (atomic_row_id, atomic_row_id + 1),
                )
                rolled_back_rows = int(vcur.fetchone()[0])
                vcur.execute(
                    f'SELECT COUNT(*) FROM "{e2e_schema}".applied_flush_v1 WHERE flush_id = %s',
                    (atomic_flush_id,),
                )
                rolled_back_flushes = int(vcur.fetchone()[0])
                if rolled_back_rows != 0 or rolled_back_flushes != 0:
                    raise E2EMirrorError(
                        f"E2E atomicity rollback incomplete: rows={rolled_back_rows} flushes={rolled_back_flushes}"
                    )

        # Optional test hook to simulate a mid-run crash and prove finally cleanup still removes schema!
        if on_before_cleanup is not None:
            on_before_cleanup()

    except Exception as exc:
        probe_error = exc
    finally:
        pg_apply.MIRROR_SCHEMA = orig_mirror_schema
        try:
            cleanup_remaining = _drop_and_verify_zero_residue(pg_spec, e2e_schema)
            if cleanup_remaining != 0:
                cleanup_errors.append(
                    f"E2E_CLEANUP_RESIDUE: schema {e2e_schema!r} still present in information_schema.schemata ({cleanup_remaining})"
                )
        except Exception as cleanup_exc:
            safe_ce = fpc.format_safe_pg_error(cleanup_exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
            cleanup_errors.append(f"E2E_CLEANUP_FAILED: {safe_ce}")

        if granted_temp_set_role:
            try:
                revoked_ok = _revoke_temp_set_role_and_verify(pg_spec, target_role="sv_controller")
                temp_set_role_revoked = revoked_ok
                if not revoked_ok:
                    cleanup_errors.append(
                        "E2E_TEMP_SET_ROLE_REVOKE_FAILED: pg_auth_members.set_option still true after REVOKE"
                    )
            except Exception as rev_exc:
                safe_re = fpc.format_safe_pg_error(rev_exc, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
                cleanup_errors.append(f"E2E_TEMP_SET_ROLE_REVOKE_FAILED: {safe_re}")

    # CR r1 F5: NEVER hide cleanup failure or residual sv_mirror_e2e behind a primary mid-run error!
    if probe_error is not None and cleanup_errors:
        primary_msg = fpc.format_safe_pg_error(probe_error, dsn=pg_spec.dsn, secrets=pg_spec.secrets)
        raise E2EMirrorError(
            f"primary_error={primary_msg} | cleanup_errors={'; '.join(cleanup_errors)}",
            exit_code=EXIT_ERROR,
        ) from None
    if probe_error is not None:
        raise probe_error
    if cleanup_errors:
        raise E2EMirrorError("; ".join(cleanup_errors), exit_code=EXIT_ERROR)

    # Snapshot learning & sv_mirror row counts AFTER cleanup and verify 0 changes!
    admin_after = pg_spec.open_connection(autocommit=True)
    try:
        learning_after = _snapshot_schema_counts(admin_after, "learning")
        sv_mirror_after = _snapshot_schema_counts(admin_after, "sv_mirror")
    finally:
        try:
            admin_after.close()
        except Exception:
            pass

    if learning_before != learning_after:
        raise E2EMirrorError("E2E_ISOLATION_VIOLATION: learning schema table row counts changed during E2E probe")
    if sv_mirror_before != sv_mirror_after:
        raise E2EMirrorError("E2E_ISOLATION_VIOLATION: sv_mirror schema table row counts changed during E2E probe")

    return {
        "command": "e2e_formal_mirror",
        "status": "E2E_OK",
        "target_mode": pg_spec.mode,
        "e2e_schema": e2e_schema,
        "schema_name_note": "PG16 reserves pg_* prefix (SQLSTATE 42939); isolated schema sv_mirror_e2e used and dropped",
        "executed_as_role": "sv_controller",
        "apply_module": "ml-controller/pg_mirror/apply.py",
        "checked_at": _utc_now_iso(),
        "latency_ms": {
            "iterations": iterations,
            "p50_ms": _percentile(latencies_ms, 50.0),
            "p95_ms": _percentile(latencies_ms, 95.0),
            "min_ms": round(min(latencies_ms), 3),
            "max_ms": round(max(latencies_ms), 3),
        },
        "idempotency": {
            "first_status": idem_first.status,
            "second_status": idem_second.status,
            "seq_after_double_send": seq_after_replay,
            "ok": True,
        },
        "atomicity": {
            "status": atomic_res.status,
            "error_class": atomic_res.error_class,
            "rolled_back_rows_remaining": rolled_back_rows,
            "rolled_back_flushes_remaining": rolled_back_flushes,
            "ok": True,
        },
        "cleanup": {
            "schema_dropped": True,
            "schemata_readback_count": cleanup_remaining,
            "temp_set_role_granted": granted_temp_set_role,
            "temp_set_role_revoked": temp_set_role_revoked if granted_temp_set_role else None,
        },
        "isolation": {
            "learning_tables_checked": len(learning_before),
            "learning_counts_unchanged": True,
            "sv_mirror_tables_checked": len(sv_mirror_before),
            "sv_mirror_counts_unchanged": True,
        },
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Card #972: Formal Cloud SQL Stage 1 mirror write E2E test (hardcoded isolated sv_mirror_e2e schema)."
    )
    fpc.add_formal_target_args(parser)
    parser.add_argument("--iterations", type=int, default=10, help="Number of synthetic write batches for p50/p95 (default: 10).")
    parser.add_argument("--execute", action="store_true", help="Required to run E2E writes against --formal-target.")
    parser.add_argument("--out", type=Path, default=None, help="Optional output path for JSON receipt.")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.out is not None and args.out.exists():
        args.out.unlink()

    dsn_for_redact = ""
    secrets: list[str] = []
    pg_spec: fpc.PgConnSpec | None = None

    try:
        if args.formal_target and not args.execute:
            # Validate mutual exclusion and target args BEFORE refusing missing --execute
            fpc.assert_formal_target_args(args.formal_instance, args.formal_db, args.formal_proxy_port)
            fpc.assert_formal_env_clean()
            raise E2EMirrorError("REFUSED: --formal-target E2E write probe requires --execute", exit_code=EXIT_REFUSED)

        pg_spec = fpc.resolve_cli_pg_target(
            args,
            require_connection=True,
            require_local_test_dsn=True,
        )
        assert pg_spec is not None
        dsn_for_redact = pg_spec.dsn
        secrets.extend(pg_spec.secrets)

        receipt = run_e2e_probe(
            pg_spec,
            iterations=args.iterations,
        )
    except E2EMirrorError as exc:
        msg = fpc.sanitize_error_text(str(exc), dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"E2E_FORMAL_MIRROR_FAILED: {msg}\n")
        return exc.exit_code
    except RuntimeError as exc:
        msg = fpc.sanitize_error_text(str(exc), dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"E2E_FORMAL_MIRROR_FAILED: {msg}\n")
        return EXIT_REFUSED
    except Exception as exc:
        msg = fpc.format_safe_pg_error(exc, dsn=dsn_for_redact, secrets=secrets)
        sys.stderr.write(f"E2E_FORMAL_MIRROR_FAILED: {msg}\n")
        return EXIT_ERROR
    finally:
        pg_spec = None

    redacted = fpc.redact_json_obj(receipt, dsn=dsn_for_redact, secrets=secrets)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        tmp = args.out.with_suffix(args.out.suffix + f".tmp.{os.getpid()}")
        tmp.write_text(json.dumps(redacted, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(tmp, args.out)
    print(json.dumps(redacted, indent=2, ensure_ascii=False))
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
