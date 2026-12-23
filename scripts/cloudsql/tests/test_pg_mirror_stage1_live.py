#!/usr/bin/env python3
"""Live PostgreSQL 16 integration tests for Card #787 (S1-3).

Per SPEC §8: reads `CLOUDSQL_TEST_PG_DSN` from environment; FAILS CLOSED (NEVER skips!)
when unset. Enforces F4 local-test DSN guard (localhost / 127.0.0.1 / ::1 / unix socket
AND dbname containing 'test').

Verifies on live PG 16:
  1. `pg_mirror_schema.sql` & `grants_stage1.sql` apply TWICE cleanly (100% idempotent).
  2. Permission matrix (S-D):
       - `learning`: SELECT/INSERT/UPDATE/DELETE = True; TRUNCATE/TRIGGER/REFERENCES = False
       - `TRUNCATE learning.t_apply` as `sv_controller` fails with 42501
       - `sv_controller` owns 0 schemas and 0 tables
       - `market` schema: USAGE = False, SELECT fails with 42501
       - `ALTER DEFAULT PRIVILEGES`: future admin-created table in `learning` automatically
         grants DML-only to `sv_controller` (TRUNCATE = False)
  3. `alter_triggers_search_path_stage1.sql` + `translate_triggers.py`:
       - Idempotent on 2x apply; every trigger function in `learning` has
         `proconfig` containing `search_path=learning, pg_temp`
  4. `pg_mirror.connect` connection factory:
       - `unix_socket` + `iam` (token_provider + `SET ROLE sv_controller`)
       - `unix_socket` + `password_file`
       - `private_ip` (`sslmode=verify-ca` + server CA) when `CLOUDSQL_TEST_PG_SSLROOTCERT` is set
  5. `pg_mirror.apply.apply_flush`:
       - `flush_id` dedup (non-idempotent `x = x + 1` runs exactly once; retry -> `duplicate`)
       - A4 probe 1: mid-batch failure rolls back ALL statements + `applied_flush_v1`
       - A4 probe 2: concurrent CAS (`changes=1` vs PG 0 rows) enqueues `reconcile_queue_v1`
       - A5 probe 1 & 2: lock + business write atomicity (0-row lock & mid-tx failure rollback)
       - A2b trigger error: immutable table trigger raises `P0001` -> rollback + outbox `pg_P0001`
       - Sentinel log test against live PG16: zero sentinel leakage in logs/stdout/stderr
"""
from __future__ import annotations

import logging
import os
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

import pytest

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for p in (str(CLOUDSQL_DIR), str(ML_CONTROLLER_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import pg_catalog_diff as pcd  # noqa: E402
import translate_triggers as tt  # noqa: E402
from pg_mirror import apply as pg_apply  # noqa: E402
from pg_mirror import connect as pg_connect  # noqa: E402

ROLES_SQL = CLOUDSQL_DIR / "roles.sql"
PG_MIRROR_SCHEMA_SQL = CLOUDSQL_DIR / "pg_mirror_schema.sql"
GRANTS_STAGE1_SQL = CLOUDSQL_DIR / "grants_stage1.sql"
ALTER_TRIGGERS_SQL = CLOUDSQL_DIR / "alter_triggers_search_path_stage1.sql"


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (SPEC §8): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 S1-3 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


class _SimpleTranslatedStatement:
    def __init__(self, sql: str, params: tuple[Any, ...]) -> None:
        self.sql = sql
        self.params = params


class _SimpleTranslationResult:
    def __init__(
        self,
        status: str,
        statements: tuple[_SimpleTranslatedStatement, ...],
        table: str | None,
        tables: tuple[str, ...],
        reason: str | None = None,
    ) -> None:
        self.status = status
        self.statements = statements
        self.table = table
        self.tables = tables
        self.reason = reason


def _simple_translator(sql: str, params: list[Any], *, d1_meta: dict[str, Any] | None = None) -> _SimpleTranslationResult:
    """Minimal deterministic `$1..$n` translator matching S1-1 `translate_dml` contract."""
    s = sql.strip()
    if s.upper().startswith("UNSUPPORTED"):
        return _SimpleTranslationResult(
            status="unsupported",
            statements=(),
            table="t_apply",
            tables=("t_apply",),
            reason="translate_unsupported",
        )
    # Convert SQLite `?` placeholders to native PG `$1..$n` (exercising psycopg.RawCursor!)
    parts = s.split("?")
    out_chunks = [parts[0]]
    for idx, chunk in enumerate(parts[1:], 1):
        out_chunks.append(f"${idx}")
        out_chunks.append(chunk)
    pg_sql = "".join(out_chunks)
    for tbl in ("t_apply", "t_lock", "t_immutable"):
        pg_sql = pg_sql.replace(f" {tbl}", f" learning.{tbl}")
    tables = pg_apply.extract_table_hints(s) or ("t_apply",)
    return _SimpleTranslationResult(
        status="ok",
        statements=(_SimpleTranslatedStatement(pg_sql, tuple(params)),),
        table=tables[0],
        tables=tables,
        reason=None,
    )


@pytest.mark.live_pg
class TestPgMirrorStage1Live(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import psycopg

        cls.psycopg = psycopg
        cls.dsn = _require_dsn()
        cls.test_iam_role = "sv_test_iam_sa"
        cls.test_iam_pw = "local-iam-oauth-sim-token-01"
        cls.test_pw_role = "sv_test_pw_login"
        cls.test_pw = "local-file-pw-fallback-01"

        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            conn.execute("DROP SCHEMA IF EXISTS learning CASCADE")
            conn.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
            conn.execute("DROP SCHEMA IF EXISTS market CASCADE")
            conn.execute("CREATE SCHEMA learning")
            conn.execute("CREATE SCHEMA market")

            # Apply roles.sql (Stage 0) + pg_mirror_schema.sql
            conn.execute(ROLES_SQL.read_text(encoding="utf-8"))
            conn.execute(PG_MIRROR_SCHEMA_SQL.read_text(encoding="utf-8"))
            # Re-apply pg_mirror_schema.sql to prove idempotency
            conn.execute(PG_MIRROR_SCHEMA_SQL.read_text(encoding="utf-8"))

            # Create sample tables owned by admin (NOT sv_controller!)
            conn.execute(
                """
                CREATE TABLE learning.t_apply (
                    id BIGINT PRIMARY KEY,
                    counter INTEGER NOT NULL DEFAULT 0 CHECK (counter >= 0),
                    version INTEGER NOT NULL DEFAULT 1,
                    tag TEXT
                );
                CREATE TABLE learning.t_lock (
                    lock_key TEXT PRIMARY KEY,
                    owner TEXT NOT NULL
                );
                CREATE TABLE learning.t_immutable (
                    id BIGINT PRIMARY KEY,
                    payload TEXT NOT NULL
                );
                CREATE TABLE market.t_mkt (
                    symbol TEXT PRIMARY KEY,
                    close DOUBLE PRECISION
                );
                INSERT INTO market.t_mkt VALUES ('2330', 1000.0);
                """
            )

            # Create one legacy trigger function WITHOUT search_path + one translated via translate_triggers.py
            conn.execute(
                """
                CREATE OR REPLACE FUNCTION learning.trgfn_legacy_immutable()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                  RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'immutable_row_update_forbidden';
                END;
                $$;
                CREATE TRIGGER trg_legacy_immutable
                  BEFORE UPDATE ON learning.t_immutable
                  FOR EACH ROW
                  EXECUTE FUNCTION learning.trgfn_legacy_immutable();
                """
            )
            translated_trig = tt.translate_trigger(
                {
                    "name": "trg_immutable_no_delete",
                    "table": "t_immutable",
                    "timing": "BEFORE",
                    "event": "DELETE",
                    "update_of": [],
                    "when": None,
                    "body": "SELECT RAISE(ABORT, 'immutable_row_delete_forbidden');",
                    "creation_order": 1,
                },
                "learning",
                {"t_immutable"},
            )
            conn.execute(translated_trig["ddl_sql"])

            # Apply alter_triggers_search_path_stage1.sql TWICE (idempotent)
            conn.execute(ALTER_TRIGGERS_SQL.read_text(encoding="utf-8"))
            conn.execute(ALTER_TRIGGERS_SQL.read_text(encoding="utf-8"))

            # Apply grants_stage1.sql TWICE (idempotent)
            conn.execute(GRANTS_STAGE1_SQL.read_text(encoding="utf-8"))
            conn.execute(GRANTS_STAGE1_SQL.read_text(encoding="utf-8"))

            # Suggestion 5: Cloud SQL IAM DB users default to INHERIT (rolinherit=true);
            # do NOT manually GRANT CONNECT to the IAM role — prove it inherits CONNECT
            # strictly from `GRANT CONNECT ON DATABASE ... TO sv_controller` in grants_stage1.sql!
            conn.execute(
                f"""
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{cls.test_iam_role}') THEN
                    CREATE ROLE {cls.test_iam_role} LOGIN INHERIT PASSWORD '{cls.test_iam_pw}';
                  ELSE
                    ALTER ROLE {cls.test_iam_role} LOGIN INHERIT PASSWORD '{cls.test_iam_pw}';
                  END IF;
                END $$;
                GRANT sv_controller TO {cls.test_iam_role};
                """
            )

    def _connect_as_sv_controller(self) -> Any:
        conn = self.psycopg.connect(self.dsn, autocommit=False)
        with conn.cursor() as cur:
            cur.execute("SET ROLE sv_controller")
        conn.commit()
        return conn

    def test_1_grants_stage1_permission_matrix_and_default_privileges(self) -> None:
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            # 1. sv_controller owns 0 schemas & 0 tables
            owned_schemas = conn.execute(
                "SELECT count(*) FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner WHERE r.rolname = 'sv_controller'"
            ).fetchone()[0]
            owned_tables = conn.execute(
                "SELECT count(*) FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner "
                "WHERE r.rolname = 'sv_controller' AND c.relkind IN ('r','p','v','m')"
            ).fetchone()[0]
            self.assertEqual(owned_schemas, 0)
            self.assertEqual(owned_tables, 0)

            # 2. Schema privileges
            row = conn.execute(
                """
                SELECT
                  has_schema_privilege('sv_controller', 'learning', 'USAGE'),
                  has_schema_privilege('sv_controller', 'learning', 'CREATE'),
                  has_schema_privilege('sv_controller', 'sv_mirror', 'USAGE'),
                  has_schema_privilege('sv_controller', 'sv_mirror', 'CREATE'),
                  has_schema_privilege('sv_controller', 'market', 'USAGE')
                """
            ).fetchone()
            self.assertEqual(row, (True, False, True, False, False))

            # 3. learning table privilege matrix: DML=True, TRUNCATE/TRIGGER/REFERENCES=False
            privs = conn.execute(
                """
                SELECT
                  has_table_privilege('sv_controller', 'learning.t_apply', 'SELECT'),
                  has_table_privilege('sv_controller', 'learning.t_apply', 'INSERT'),
                  has_table_privilege('sv_controller', 'learning.t_apply', 'UPDATE'),
                  has_table_privilege('sv_controller', 'learning.t_apply', 'DELETE'),
                  has_table_privilege('sv_controller', 'learning.t_apply', 'TRUNCATE'),
                  has_table_privilege('sv_controller', 'learning.t_apply', 'TRIGGER'),
                  has_table_privilege('sv_controller', 'learning.t_apply', 'REFERENCES')
                """
            ).fetchone()
            self.assertEqual(privs, (True, True, True, True, False, False, False))

            # 4. ALTER DEFAULT PRIVILEGES: brand-new table (incl. legacy_rowid sequence) gets DML + sequence USAGE automatically
            conn.execute("CREATE TABLE IF NOT EXISTS learning.t_future_q4 (id TEXT PRIMARY KEY, legacy_rowid BIGSERIAL, val TEXT)")
            future_privs = conn.execute(
                """
                SELECT
                  has_table_privilege('sv_controller', 'learning.t_future_q4', 'SELECT'),
                  has_table_privilege('sv_controller', 'learning.t_future_q4', 'INSERT'),
                  has_table_privilege('sv_controller', 'learning.t_future_q4', 'TRUNCATE'),
                  has_sequence_privilege('sv_controller', 'learning.t_future_q4_legacy_rowid_seq', 'USAGE')
                """
            ).fetchone()
            self.assertEqual(future_privs, (True, True, False, True))

        # 5. Live execution as sv_controller: TRUNCATE on learning and SELECT on market MUST fail (42501)
        with self._connect_as_sv_controller() as conn:
            with self.assertRaises(self.psycopg.errors.InsufficientPrivilege):
                conn.execute("TRUNCATE TABLE learning.t_apply")
            conn.rollback()
            with self.assertRaises(self.psycopg.errors.InsufficientPrivilege):
                conn.execute("SELECT * FROM market.t_mkt")
            conn.rollback()

    def test_2_trigger_functions_all_have_pinned_search_path(self) -> None:
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            rows = conn.execute(
                """
                SELECT p.proname, p.proconfig
                  FROM pg_proc p
                  JOIN pg_namespace n ON n.oid = p.pronamespace
                 WHERE n.nspname = 'learning'
                   AND p.prorettype = 'trigger'::regtype
                 ORDER BY p.proname
                """
            ).fetchall()
        self.assertGreaterEqual(len(rows), 2)
        for proname, proconfig in rows:
            self.assertIsNotNone(proconfig, f"Trigger function {proname} missing proconfig")
            self.assertIn("search_path=learning, pg_temp", proconfig, f"{proname}: {proconfig}")

    def test_3_connect_factory_both_modes_live_pg(self) -> None:
        # Read actual socket dir, port, and dbname from the live PG server
        with self.psycopg.connect(self.dsn, autocommit=True) as conn:
            socket_dirs, port, dbname = conn.execute(
                "SELECT setting, current_setting('port'), current_database() "
                "FROM pg_settings WHERE name = 'unix_socket_directories'"
            ).fetchone()
        socket_dir = socket_dirs.split(",")[0].strip()

        # Mode A: unix_socket + IAM token provider + SET ROLE sv_controller
        with pg_connect.connect(
            env={
                "PG_CONNECT_MODE": "unix_socket",
                "PG_AUTH_MODE": "iam",
                "PG_UNIX_SOCKET_DIR": socket_dir,
                "PG_PORT": str(port),
                "PG_DBNAME": dbname,
                "PG_IAM_DB_USER": self.test_iam_role,
                "PG_SET_ROLE": "sv_controller",
            },
            token_provider=lambda: self.test_iam_pw,
        ) as conn:
            cur_user, session_user = conn.execute("SELECT current_user, session_user").fetchone()
            self.assertEqual(cur_user, "sv_controller")
            self.assertEqual(session_user, self.test_iam_role)

        # Mode B: unix_socket + password_file fallback
        with tempfile.TemporaryDirectory() as td:
            pw_file = Path(td) / "pw"
            pw_file.write_text(self.test_iam_pw + "\n", encoding="utf-8")
            os.chmod(pw_file, 0o600)
            with pg_connect.connect(
                env={
                    "PG_CONNECT_MODE": "unix_socket",
                    "PG_AUTH_MODE": "password_file",
                    "PG_UNIX_SOCKET_DIR": socket_dir,
                    "PG_PORT": str(port),
                    "PG_DBNAME": dbname,
                    "PG_USER": self.test_iam_role,
                    "PG_PASSWORD_FILE": str(pw_file),
                    "PG_SET_ROLE": "sv_controller",
                }
            ) as conn:
                self.assertEqual(conn.execute("SELECT current_user").fetchone()[0], "sv_controller")

        # Mode C: private_ip + sslmode=verify-ca (when local test PG has TLS enabled)
        sslrootcert = os.environ.get("CLOUDSQL_TEST_PG_SSLROOTCERT", "").strip()
        if sslrootcert:
            with pg_connect.connect(
                env={
                    "PG_CONNECT_MODE": "private_ip",
                    "PG_AUTH_MODE": "iam",
                    "PG_HOST": "127.0.0.1",
                    "PG_PORT": str(port),
                    "PG_DBNAME": dbname,
                    "PG_IAM_DB_USER": self.test_iam_role,
                    "PG_SSLMODE": "verify-ca",
                    "PG_SSLROOTCERT": sslrootcert,
                    "PG_SET_ROLE": "sv_controller",
                },
                token_provider=lambda: self.test_iam_pw,
            ) as conn:
                self.assertTrue(bool(conn.pgconn.ssl_in_use))
                cur_user = conn.execute("SELECT current_user").fetchone()[0]
                self.assertEqual(cur_user, "sv_controller")

            # Verify verify-ca rejects an untrusted CA certificate
            bad_ca = os.environ.get("CLOUDSQL_TEST_PG_BAD_CA", "").strip()
            if bad_ca:
                with self.assertRaises(pg_connect.PgMirrorConnectError):
                    pg_connect.connect(
                        env={
                            "PG_CONNECT_MODE": "private_ip",
                            "PG_AUTH_MODE": "iam",
                            "PG_HOST": "127.0.0.1",
                            "PG_PORT": str(port),
                            "PG_DBNAME": dbname,
                            "PG_IAM_DB_USER": self.test_iam_role,
                            "PG_SSLMODE": "verify-ca",
                            "PG_SSLROOTCERT": bad_ca,
                            "PG_SET_ROLE": "sv_controller",
                        },
                        token_provider=lambda: self.test_iam_pw,
                    )

    def test_4_apply_idempotency_a4_a5_a2b_and_sentinel(self) -> None:
        breaker = pg_apply.MirrorCircuitBreaker()
        outbox_rows: list[dict[str, Any]] = []

        # 1. flush_id dedup on non-idempotent counter increment
        seed_flush = {
            "flush_id": "live-dedup-seed",
            "source": "controller:test",
            "entries": [
                {"seq": 1, "sql": "INSERT INTO t_apply (id, counter, version, tag) VALUES (?, ?, ?, ?)", "params": [1, 0, 1, "init"], "d1_meta": {"changes": 1}}
            ],
        }
        r_seed = pg_apply.apply_flush(
            seed_flush,
            conn_factory=self._connect_as_sv_controller,
            translator=_simple_translator,
            outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
            breaker=breaker,
        )
        self.assertEqual(r_seed.status, "applied")

        inc_flush = {
            "flush_id": "live-dedup-inc-1",
            "source": "worker",
            "entries": [
                {"seq": 1, "sql": "UPDATE t_apply SET counter = counter + 1 WHERE id = ?", "params": [1], "d1_meta": {"changes": 1}}
            ],
        }
        r1 = pg_apply.apply_flush(inc_flush, conn_factory=self._connect_as_sv_controller, translator=_simple_translator, breaker=breaker)
        r2 = pg_apply.apply_flush(inc_flush, conn_factory=self._connect_as_sv_controller, translator=_simple_translator, breaker=breaker)
        self.assertEqual(r1.status, "applied")
        self.assertEqual(r2.status, "duplicate")
        with self._connect_as_sv_controller() as conn:
            self.assertEqual(conn.execute("SELECT counter FROM learning.t_apply WHERE id = 1").fetchone()[0], 1)

        # 2. A4 probe 1: mid-batch failure rolls back entire batch (including earlier writes + applied_flush_v1)
        a4_fail = {
            "flush_id": "live-a4-rollback",
            "source": "worker",
            "entries": [
                {"seq": 1, "sql": "INSERT INTO t_apply (id, counter, version, tag) VALUES (?, ?, ?, ?)", "params": [2, 10, 1, "step1"], "d1_meta": {"changes": 1}},
                {"seq": 2, "sql": "INSERT INTO t_apply (id, counter, version, tag) VALUES (?, ?, ?, ?)", "params": [3, -5, 1, "violates_check"], "d1_meta": {"changes": 1}},
            ],
        }
        r_a4 = pg_apply.apply_flush(
            a4_fail,
            conn_factory=self._connect_as_sv_controller,
            translator=_simple_translator,
            outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
            breaker=breaker,
        )
        self.assertEqual(r_a4.status, "failed")
        self.assertEqual(r_a4.error_class, "pg_23514")
        with self._connect_as_sv_controller() as conn:
            self.assertIsNone(conn.execute("SELECT id FROM learning.t_apply WHERE id = 2").fetchone())
            self.assertIsNone(conn.execute("SELECT flush_id FROM sv_mirror.applied_flush_v1 WHERE flush_id = 'live-a4-rollback'").fetchone())

        # 3. A4 probe 2: concurrent CAS mismatch -> enqueues reconcile_queue_v1 in same transaction
        cas_1 = {
            "flush_id": "live-cas-1",
            "source": "worker",
            "entries": [{"seq": 1, "sql": "UPDATE t_apply SET version = 2 WHERE id = ? AND version = 1", "params": [1], "d1_meta": {"changes": 1}}],
        }
        cas_2 = {
            "flush_id": "live-cas-2",
            "source": "worker",
            "entries": [{"seq": 1, "sql": "UPDATE t_apply SET version = 2 WHERE id = ? AND version = 1", "params": [1], "d1_meta": {"changes": 1}}],
        }
        self.assertEqual(pg_apply.apply_flush(cas_1, conn_factory=self._connect_as_sv_controller, translator=_simple_translator, breaker=breaker).mismatch_count, 0)
        r_cas2 = pg_apply.apply_flush(cas_2, conn_factory=self._connect_as_sv_controller, translator=_simple_translator, breaker=breaker)
        self.assertEqual(r_cas2.status, "applied")
        self.assertEqual(r_cas2.mismatch_count, 1)
        self.assertEqual(r_cas2.reconcile_enqueued, 1)

        # 4. A5 probe 1 (0-row lock) & probe 2 (lock + failing write -> lock rolled back!)
        a5_zero_lock = {
            "flush_id": "live-a5-zero-lock",
            "source": "worker",
            "entries": [
                {"seq": 1, "sql": "UPDATE t_lock SET owner = ? WHERE lock_key = ?", "params": ["w1", "missing_lock"], "d1_meta": {"changes": 1}},
            ],
        }
        r_a5_zero = pg_apply.apply_flush(a5_zero_lock, conn_factory=self._connect_as_sv_controller, translator=_simple_translator, breaker=breaker)
        self.assertEqual(r_a5_zero.mismatch_count, 1)

        a5_half_fail = {
            "flush_id": "live-a5-mid-fail",
            "source": "worker",
            "entries": [
                {"seq": 1, "sql": "INSERT INTO t_lock (lock_key, owner) VALUES (?, ?)", "params": ["job-lock-1", "w1"], "d1_meta": {"changes": 1}},
                {"seq": 2, "sql": "INSERT INTO t_apply (id, counter, version, tag) VALUES (?, ?, ?, ?)", "params": [1, 99, 1, "dup_pk"], "d1_meta": {"changes": 1}},
            ],
        }
        r_a5_fail = pg_apply.apply_flush(
            a5_half_fail,
            conn_factory=self._connect_as_sv_controller,
            translator=_simple_translator,
            outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
            breaker=breaker,
        )
        self.assertEqual(r_a5_fail.status, "failed")
        self.assertEqual(r_a5_fail.error_class, "pg_23505")
        with self._connect_as_sv_controller() as conn:
            # Lock row MUST NOT remain committed after business write failed!
            self.assertIsNone(conn.execute("SELECT lock_key FROM learning.t_lock WHERE lock_key = 'job-lock-1'").fetchone())

        # 5. A2b immutable table UPDATE trigger -> pg_P0001 + sentinel log check
        sentinel = "__LIVE_PG_SENTINEL_8c4e__"
        pg_apply.apply_flush(
            {
                "flush_id": "live-imm-seed",
                "source": "worker",
                "entries": [{"seq": 1, "sql": "INSERT INTO t_immutable (id, payload) VALUES (?, ?)", "params": [1, "orig"], "d1_meta": {"changes": 1}}],
            },
            conn_factory=self._connect_as_sv_controller,
            translator=_simple_translator,
            breaker=breaker,
        )
        log_records: list[str] = []

        class _MemHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                log_records.append(self.format(record))

        handler = _MemHandler()
        pg_apply.logger.addHandler(handler)
        try:
            r_p0001 = pg_apply.apply_flush(
                {
                    "flush_id": "live-a2b-p0001",
                    "source": "worker",
                    "entries": [{"seq": 1, "sql": "UPDATE t_immutable SET payload = ? WHERE id = ?", "params": [sentinel, 1], "d1_meta": {"changes": 1}}],
                },
                conn_factory=self._connect_as_sv_controller,
                translator=_simple_translator,
                outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
                breaker=pg_apply.MirrorCircuitBreaker(),
            )
        finally:
            pg_apply.logger.removeHandler(handler)

        self.assertEqual(r_p0001.status, "failed")
        self.assertEqual(r_p0001.error_class, "pg_P0001")
        self.assertEqual(outbox_rows[-1]["error_class"], "pg_P0001")
        self.assertNotIn(sentinel, "\n".join(log_records))

        # 6. SPEC §12-5: sv_mirror.reconcile_queue_v1 accepts 'needs_weekend_reload' and rejects bogus states
        with self._connect_as_sv_controller() as conn:
            cur = conn.execute(
                """
                INSERT INTO sv_mirror.reconcile_queue_v1 (table_name, key_json, reason, enqueued_at, state)
                VALUES (%s, NULL, %s, %s, %s)
                RETURNING state
                """,
                ("t_apply", "window_exceeded", "2026-12-21 00:00:00", "needs_weekend_reload"),
            )
            self.assertEqual(cur.fetchone()[0], "needs_weekend_reload")
            conn.commit()
            with self.assertRaises(self.psycopg.errors.CheckViolation):
                conn.execute(
                    """
                    INSERT INTO sv_mirror.reconcile_queue_v1 (table_name, key_json, reason, enqueued_at, state)
                    VALUES (%s, NULL, %s, %s, %s)
                    """,
                    ("t_apply", "invalid_state", "2026-12-21 00:00:00", "bogus_state"),
                )
            conn.rollback()


@pytest.mark.live_pg
class TestPgMirrorRealTranslatorLivePG16(unittest.TestCase):
    """F10 (CR r3): End-to-end live PG16 integration using REAL S1-1 `#749` `translate_flush_entries`
    (`translator=None`, ZERO mock translator) and `sv_controller` against the full 145-table
    `learning` PG16 schema + `sv_compat` + `sv_mirror` + `grants_stage1.sql`.

    Must turn RED immediately if:
      - `#749` `translate_flush_entries` stops propagating `prev_changes` across a group, OR
      - `#749` renames `TranslationResult.table` (or changes `status`/`TranslatedStatement` contract).
    """

    @classmethod
    def setUpClass(cls) -> None:
        import json
        import psycopg

        cls.json = json
        cls.psycopg = psycopg
        cls.dsn = _require_dsn()
        cls.test_iam_role = "sv_test_iam_f10"
        cls.test_iam_pw = "live_test_f10_pw_123"

        # Load real learning PG16 DDL in-memory via S0-1/S0-2 generators (zero /tmp writes).
        import build_pg_ddl as bpd
        import schema_logical as sl

        logical = sl.extract_logical_from_repo("learning", rev="HEAD", repo_root=REPO_ROOT)
        excl = bpd.load_exclusions()
        bundle = bpd.build_domain_ddl_bundle(logical, exclusions=excl)

        roles_sql = (CLOUDSQL_DIR / "roles.sql").read_text(encoding="utf-8")
        mirror_sql = (CLOUDSQL_DIR / "pg_mirror_schema.sql").read_text(encoding="utf-8")
        grants_sql = (CLOUDSQL_DIR / "grants_stage1.sql").read_text(encoding="utf-8")

        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            conn.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
            conn.execute("DROP SCHEMA IF EXISTS learning CASCADE")
            conn.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            conn.execute(roles_sql)
            conn.execute(
                """
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_migration') THEN
                    CREATE ROLE sv_migration NOLOGIN;
                  END IF;
                END
                $$;
                """
            )
            cur_db = conn.execute("SELECT current_database()").fetchone()[0]
            conn.execute(f'GRANT CREATE ON DATABASE "{cur_db}" TO sv_migration')
            conn.execute("SET ROLE sv_migration")
            for fname in (
                "00_schema_compat.sql",
                "10_tables.sql",
                "20_indexes.sql",
                "30_foreign_keys.sql",
                "50_identity_setval.sql",
            ):
                conn.execute(bundle[fname])
            conn.execute("RESET ROLE")
            conn.execute(mirror_sql)
            conn.execute(grants_sql)
            conn.execute(
                f"""
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{cls.test_iam_role}') THEN
                    CREATE ROLE {cls.test_iam_role} LOGIN INHERIT PASSWORD '{cls.test_iam_pw}';
                  ELSE
                    ALTER ROLE {cls.test_iam_role} LOGIN INHERIT PASSWORD '{cls.test_iam_pw}';
                  END IF;
                END
                $$;
                """
            )
            conn.execute(f"GRANT sv_controller TO {cls.test_iam_role}")

        captured_path = CLOUDSQL_DIR / "pg_mirror_retention_ts_captured.json"
        if not captured_path.is_file():
            raise AssertionError(f"F10 requires S1-1 fixture {captured_path} (stack PR #747 on #749)")
        cls.retention_captured = json.loads(captured_path.read_text(encoding="utf-8"))

    def _connect_as_sv_controller(self) -> Any:
        info = self.psycopg.conninfo.conninfo_to_dict(self.dsn)
        dbname = info.get("dbname", "postgres")
        port = str(info.get("port", "5432"))
        with self.psycopg.connect(self.dsn, autocommit=True) as admin_conn:
            socket_dirs = admin_conn.execute("SHOW unix_socket_directories").fetchone()[0]
        socket_dir = socket_dirs.split(",")[0].strip()
        return pg_connect.connect(
            env={
                "PG_CONNECT_MODE": "unix_socket",
                "PG_AUTH_MODE": "iam",
                "PG_UNIX_SOCKET_DIR": socket_dir,
                "PG_PORT": port,
                "PG_DBNAME": dbname,
                "PG_IAM_DB_USER": self.test_iam_role,
                "PG_SET_ROLE": "sv_controller",
            },
            token_provider=lambda: self.test_iam_pw,
        )

    def test_f10_real_translator_upsert_replace_a10_unsupported_and_retention_receipt(self) -> None:
        """F10: Real `#749` `translate_flush_entries` (`translator=None`) + `sv_controller` on PG16."""
        breaker = pg_apply.MirrorCircuitBreaker()

        # 1. UPSERT (`ON CONFLICT ... DO UPDATE` with unqualified RHS column `total_count`)
        upsert_sql = (
            "INSERT INTO model_accuracy "
            "(stock_id, model_name, period, total_count, correct_count, accuracy) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(stock_id, model_name, period) DO UPDATE SET "
            "total_count = total_count + excluded.total_count, "
            "correct_count = correct_count + excluded.correct_count, "
            "accuracy = excluded.accuracy"
        )
        r_upsert = pg_apply.apply_flush(
            {
                "flush_id": "f10-real-upsert-1",
                "source": "controller:f10-live",
                "entries": [
                    {
                        "seq": 1,
                        "group": None,
                        "sql": upsert_sql,
                        "params": [2330, "catboost", "30d", 10, 6, 0.6],
                        "d1_meta": {"last_row_id": 701, "changes": 1},
                    },
                    {
                        "seq": 2,
                        "group": None,
                        "sql": upsert_sql,
                        "params": [2330, "catboost", "30d", 5, 4, 0.75],
                        "d1_meta": {"last_row_id": 702, "changes": 1},
                    },
                ],
            },
            conn_factory=self._connect_as_sv_controller,
            translator=None,
            breaker=breaker,
        )
        self.assertEqual(r_upsert.status, "applied", f"UPSERT failed: {r_upsert}")
        self.assertEqual(r_upsert.unsupported_count, 0)
        self.assertEqual(r_upsert.mismatch_count, 0)

        # 2. INSERT OR REPLACE (omitted `last_eval_json` MUST reset to NULL!)
        r_rep_seed = pg_apply.apply_flush(
            {
                "flush_id": "f10-real-replace-seed",
                "source": "controller:f10-live",
                "entries": [
                    {
                        "seq": 1,
                        "group": None,
                        "sql": "INSERT INTO config_lifecycle_state (id, state_json, last_eval_json, updated_at) VALUES (?, ?, ?, ?)",
                        "params": [1, '{"v":1}', '{"eval":"old"}', "2026-12-19T00:00:00Z"],
                        "d1_meta": {"changes": 1},
                    }
                ],
            },
            conn_factory=self._connect_as_sv_controller,
            translator=None,
            breaker=breaker,
        )
        self.assertEqual(r_rep_seed.status, "applied", f"REPLACE seed failed: {r_rep_seed}")

        r_rep = pg_apply.apply_flush(
            {
                "flush_id": "f10-real-replace-1",
                "source": "controller:f10-live",
                "entries": [
                    {
                        "seq": 1,
                        "group": None,
                        "sql": "INSERT OR REPLACE INTO config_lifecycle_state (id, state_json, updated_at) VALUES (?, ?, ?)",
                        "params": [1, '{"v":2}', "2026-12-21T00:00:00Z"],
                        "d1_meta": {"changes": 1},
                    }
                ],
            },
            conn_factory=self._connect_as_sv_controller,
            translator=None,
            breaker=breaker,
        )
        self.assertEqual(r_rep.status, "applied", f"INSERT OR REPLACE failed: {r_rep}")
        self.assertEqual(r_rep.unsupported_count, 0)

        # 3. A10 single-row INSERT omitting PK `id` + `%` literal via RawCursor
        r_a10 = pg_apply.apply_flush(
            {
                "flush_id": "f10-real-a10-1",
                "source": "controller:f10-live",
                "entries": [
                    {
                        "seq": 1,
                        "group": None,
                        "sql": "INSERT INTO predictions (stock_id, model_name, prediction_date, forecast_data) VALUES (?, ?, ?, ?)",
                        "params": [2330, "catboost", "2026-12-21", "gain +25% vs -5%"],
                        "d1_meta": {"last_row_id": 9001, "changes": 1},
                    }
                ],
            },
            conn_factory=self._connect_as_sv_controller,
            translator=None,
            breaker=breaker,
        )
        self.assertEqual(r_a10.status, "applied", f"A10 failed: {r_a10}")
        self.assertEqual(r_a10.unsupported_count, 0)

        # 4. Unsupported SQL -> enqueues target table ONLY into sv_mirror.reconcile_queue_v1
        r_unsup = pg_apply.apply_flush(
            {
                "flush_id": "f10-real-unsup-1",
                "source": "controller:f10-live",
                "entries": [
                    {
                        "seq": 1,
                        "group": None,
                        "sql": "INSERT INTO predictions (stock_id, model_name) VALUES (?, ?), (?, ?)",
                        "params": [2330, "m1", 2317, "m2"],
                        "d1_meta": {"changes": 2},
                    }
                ],
            },
            conn_factory=self._connect_as_sv_controller,
            translator=None,
            breaker=breaker,
        )
        self.assertEqual(r_unsup.status, "applied", f"unsupported flush failed: {r_unsup}")
        self.assertEqual(r_unsup.unsupported_count, 1)
        self.assertEqual(r_unsup.reconcile_enqueued, 1)

        # 5. Real retention exact DELETE + `changes()` receipt in the SAME `group`, read verbatim
        #    from `#749`'s `scripts/cloudsql/pg_mirror_retention_ts_captured.json`!
        r_po_seed = pg_apply.apply_flush(
            {
                "flush_id": "f10-real-po-seed",
                "source": "controller:f10-live",
                "entries": [
                    {
                        "seq": 1,
                        "group": None,
                        "sql": (
                            "INSERT INTO persona_opinions "
                            "(date, symbol, trust_signal, trust_strength, trust_reason, trust_is_window_dress, "
                            "retail_signal, retail_strength, retail_reason, created_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                        ),
                        "params": ["2026-01-15", "2330", "buy", 0.8, "old", 0, "hold", 0.2, "r1", "2026-01-15 08:00:00"],
                        "d1_meta": {"changes": 1},
                    },
                    {
                        "seq": 2,
                        "group": None,
                        "sql": (
                            "INSERT INTO persona_opinions "
                            "(date, symbol, trust_signal, trust_strength, trust_reason, trust_is_window_dress, "
                            "retail_signal, retail_strength, retail_reason, created_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                        ),
                        "params": ["2026-12-21", "2330", "buy", 0.9, "fresh", 0, "buy", 0.7, "r2", "2026-12-21 08:00:00"],
                        "d1_meta": {"changes": 1},
                    },
                ],
            },
            conn_factory=self._connect_as_sv_controller,
            translator=None,
            breaker=breaker,
        )
        self.assertEqual(r_po_seed.status, "applied", f"persona_opinions seed failed: {r_po_seed}")

        with self._connect_as_sv_controller() as conn:
            row = conn.execute(
                """
                SELECT legacy_rowid, date, symbol, trust_signal, trust_strength, trust_reason,
                       trust_is_window_dress, retail_signal, retail_strength, retail_reason, created_at
                  FROM learning.persona_opinions
                 WHERE date = '2026-01-15' AND symbol = '2330'
                """
            ).fetchone()
        self.assertIsNotNone(row)
        expected_row = {
            "__cursor_key": row[0],
            "date": row[1],
            "symbol": row[2],
            "trust_signal": row[3],
            "trust_strength": row[4],
            "trust_reason": row[5],
            "trust_is_window_dress": row[6],
            "retail_signal": row[7],
            "retail_strength": row[8],
            "retail_reason": row[9],
            "created_at": row[10],
        }
        exact_delete_sql = self.retention_captured["exact_delete_sql_by_table"]["persona_opinions"]
        receipt_sql = self.retention_captured["receipt_insert_sql"]

        r_ret = pg_apply.apply_flush(
            {
                "flush_id": "f10-real-retention-plus-receipt",
                "source": "worker:retention",
                "entries": [
                    {
                        "seq": 1,
                        "group": "retention_batch0",
                        "sql": exact_delete_sql,
                        "params": [self.json.dumps([expected_row]), "2026-06-01"],
                        "d1_meta": {"changes": 1},
                    },
                    {
                        "seq": 2,
                        "group": "retention_batch0",
                        "sql": receipt_sql,
                        "params": ["art-f10-po-001", "a" * 64, "persona_opinions", 1, 1],
                        "d1_meta": {"changes": 1},
                    },
                ],
            },
            conn_factory=self._connect_as_sv_controller,
            translator=None,
            breaker=breaker,
        )
        self.assertEqual(r_ret.status, "applied", f"Retention+receipt failed: {r_ret}")
        self.assertEqual(r_ret.unsupported_count, 0, f"Receipt hit unsupported: {r_ret}")
        self.assertEqual(r_ret.mismatch_count, 0, f"Rowcount mismatch: {r_ret}")
        self.assertEqual(r_ret.pg_changes, 2)

        # Final PG16 row-count & content assertions across ALL 5 verified tables
        with self._connect_as_sv_controller() as conn:
            ma_rows = conn.execute(
                "SELECT stock_id, model_name, period, total_count, correct_count, accuracy FROM learning.model_accuracy"
            ).fetchall()
            self.assertEqual(ma_rows, [(2330, "catboost", "30d", 15, 10, 0.75)])

            cls_rows = conn.execute(
                "SELECT id, state_json, last_eval_json, updated_at FROM learning.config_lifecycle_state"
            ).fetchall()
            self.assertEqual(cls_rows, [(1, '{"v":2}', None, "2026-12-21T00:00:00Z")])

            pred_rows = conn.execute(
                "SELECT id, stock_id, prediction_date, forecast_data FROM learning.predictions ORDER BY id"
            ).fetchall()
            self.assertEqual(pred_rows, [(9001, 2330, "2026-12-21", "gain +25% vs -5%")])

            rq_rows = conn.execute(
                "SELECT table_name, state FROM sv_mirror.reconcile_queue_v1 ORDER BY id"
            ).fetchall()
            self.assertEqual(rq_rows, [("predictions", "pending")])

            po_rows = conn.execute(
                "SELECT date, symbol, trust_reason FROM learning.persona_opinions ORDER BY date"
            ).fetchall()
            self.assertEqual(po_rows, [("2026-12-21", "2330", "fresh")])

            rec_rows = conn.execute(
                "SELECT artifact_id, dataset_id, row_count FROM learning.learning_retention_releases_v1"
            ).fetchall()
            self.assertEqual(rec_rows, [("art-f10-po-001", "persona_opinions", 1)])

    def test_card925_d1_commit_unknown_timeout_marker_and_catchup_converges_row_identical(self) -> None:
        """SPEC Appendix 12/23 (Card #925) live PG16 end-to-end verification:
        1) D1 commits 6 `predictions` rows then raises timeout -> hook writes 1 ops outbox
           `table_dirty` (`error_class=d1_commit_unknown`) and rethrows original timeout.
        2) PG initially has 0 rows; D1 has 6 rows.
        3) Real `pg_mirror.catchup.run(...)` consumes the marker and reconciles against live PG16
           as `sv_controller` -> PG `learning.predictions` matches D1 SQLite row-by-row & column-by-column.
        4) D1 capacity full -> 0 new markers; `d1_only` + timeout -> 0 new markers.
        """
        import sqlite3
        import types
        from datetime import datetime, timezone

        from pg_mirror import catchup, d1_reader
        from pg_mirror import hook as pg_hook
        from pg_mirror.outbox import OpsD1OutboxStore, SqliteOpsD1Executor

        # Clean learning.predictions on live PG16 before & after the Card #925 scenario
        def _clean_card925_pg_state() -> None:
            with self._connect_as_sv_controller() as conn:
                conn.execute("DELETE FROM learning.predictions")
                conn.execute("DELETE FROM sv_mirror.reconcile_queue_v1")
                conn.commit()

        _clean_card925_pg_state()

        # Real local SQLite clones for learning D1 and ops D1 outbox
        learning_conn = sqlite3.connect(":memory:")
        learning_conn.executescript((REPO_ROOT / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8-sig"))
        learning_conn.commit()

        ops_conn = sqlite3.connect(":memory:")
        ops_conn.executescript(
            (REPO_ROOT / "worker" / "domain-migrations" / "ops" / "0036_pg_mirror_outbox.sql").read_text(encoding="utf-8")
        )
        ops_conn.commit()

        try:
            def _ops_d1_post(sql: str, params: list[Any]) -> dict[str, Any]:
                cur = ops_conn.execute(sql, params)
                ops_conn.commit()
                return {"success": True, "result": [{"success": True, "meta": {"changes": cur.rowcount}}]}

            def _make_timeout_d1_module(mode: str) -> types.SimpleNamespace:
                def _post_raw(body: dict, timeout: float = 60.0, database_id: str | None = None, max_attempts=None) -> dict:
                    if mode == "commit_then_timeout":
                        for stmt in body.get("batch") or []:
                            learning_conn.execute(stmt["sql"], list(stmt.get("params") or []))
                        learning_conn.commit()
                        raise RuntimeError("D1 raw request failed: network error: ReadTimeout") from TimeoutError("timed out")
                    if mode == "capacity_full":
                        raise RuntimeError("D1 raw request failed: HTTP 500: D1_ERROR: Exceeded maximum DB size (code: 7500)")
                    raise AssertionError(f"unexpected mode {mode}")

                def _post(body: dict, timeout: float = 60.0, database_id: str | None = None) -> dict:
                    raise RuntimeError("D1 request failed: network error: ReadTimeout") from TimeoutError("timed out")

                return types.SimpleNamespace(
                    _post=_post,
                    _post_raw=_post_raw,
                    CF_D1_DB_ID="learning-db-card925-live",
                )

            now_utc = datetime.now(timezone.utc).replace(hour=14, minute=0, second=0, microsecond=0)
            pred_date = now_utc.strftime("%Y-%m-%d")
            gen_ts = now_utc.strftime("%Y-%m-%d %H:%M:%S")
            insert_sql = (
                "INSERT INTO predictions "
                "(stock_id, model_name, generated_at, prediction_date, horizon, direction_accuracy, "
                "forecast_data, entry_price, stop_loss, target1, target2, trade_signal, feature_version, signal_raw) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            )
            batch_body = {
                "batch": [
                    {
                        "sql": insert_sql,
                        "params": [
                            2330 + i,
                            "ensemble_v2",
                            gen_ts,
                            pred_date,
                            5,
                            0.62 + i * 0.01,
                            self.json.dumps({"day1": 100.0 + i}),
                            100.0 + i,
                            95.0 + i,
                            108.0 + i,
                            115.0 + i,
                            "buy",
                            "v4",
                            0.81 + i * 0.01,
                        ],
                    }
                    for i in range(6)
                ]
            }

            # 1. D1 commits 6 rows then times out under dual-write -> 1 marker + rethrow
            d1_timeout = _make_timeout_d1_module("commit_then_timeout")
            try:
                res_install = pg_hook.install(
                    source="controller:dataset-snapshot-export",
                    process_tables=["predictions"],
                    d1_module=d1_timeout,
                    routing_provider=lambda: {"mode": "dual_write_read_d1"},
                    conn_factory=self._connect_as_sv_controller,
                    outbox_writer=lambda **kw: pg_apply.write_outbox_entry(d1_post=_ops_d1_post, **kw),
                    env={"CF_D1_LEARNING_DB_ID": "learning-db-card925-live"},
                )
                self.assertTrue(res_install.installed)
                with self.assertRaisesRegex(RuntimeError, "network error: ReadTimeout"):
                    d1_timeout._post_raw(batch_body, database_id="learning-db-card925-live")
            finally:
                pg_hook.uninstall(d1_timeout)

            # Verify pre-catchup state: D1=6 rows, PG=0 rows, ops outbox=1 pending d1_commit_unknown marker
            d1_count = learning_conn.execute("SELECT COUNT(*) FROM predictions").fetchone()[0]
            self.assertEqual(d1_count, 6)
            with self._connect_as_sv_controller() as conn:
                pg_count_before = conn.execute("SELECT COUNT(*) FROM learning.predictions").fetchone()[0]
            self.assertEqual(pg_count_before, 0)

            outbox_rows = ops_conn.execute(
                "SELECT flush_id, kind, tables_json, entry_count, error_class, state FROM pg_mirror_outbox_v1"
            ).fetchall()
            self.assertEqual(len(outbox_rows), 1)
            marker_fid, marker_kind, marker_tables, marker_cnt, marker_err, marker_state = outbox_rows[0]
            self.assertEqual(marker_kind, "table_dirty")
            self.assertEqual(self.json.loads(marker_tables), ["predictions"])
            self.assertEqual(marker_cnt, 6)
            self.assertEqual(marker_err, "d1_commit_unknown")
            self.assertEqual(marker_state, "pending")

            # 2. Run real catch-up against live PG16 as sv_controller -> hot window converges row-by-row identical!
            #    Per SPEC §15-2, unscoped table_dirty on off-window-mutable `predictions` repairs all hot-window
            #    rows and marks `dirty_recorded` / `needs_weekend_reload` rather than silently claiming historical
            #    off-window rows are reconciled.
            ops_store = OpsD1OutboxStore(SqliteOpsD1Executor(ops_conn))
            with self._connect_as_sv_controller() as pg_conn:
                catchup_res = catchup.run(
                    {"trigger_id": "card925-live-e2e"},
                    outbox_store=ops_store,
                    hmac_keys=(b"card925-live-test-hmac-key-32bytes!!",),
                    pg_conn=pg_conn,
                    learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
                    learning_schema="learning",
                    now_utc=now_utc,
                    read_routing_kv=lambda _k: '{"mode":"dual_write_read_d1"}',
                )
            self.assertEqual(catchup_res["pending_remaining"], 0, f"marker stayed pending: {catchup_res}")
            self.assertIn(catchup_res["status"], ("ok", "degraded"))
            self.assertEqual(ops_store.get(marker_fid).state, "dirty_recorded")

            compare_cols = (
                "id, stock_id, model_name, generated_at, prediction_date, horizon, direction_accuracy, "
                "forecast_data, entry_price, stop_loss, target1, target2, trade_signal, feature_version, signal_raw"
            )
            d1_rows = learning_conn.execute(f"SELECT {compare_cols} FROM predictions ORDER BY id").fetchall()
            with self._connect_as_sv_controller() as conn:
                pg_rows = conn.execute(f"SELECT {compare_cols} FROM learning.predictions ORDER BY id").fetchall()
            self.assertEqual(len(pg_rows), 6)
            self.assertEqual(pg_rows, d1_rows)

            # 3. D1 capacity full under dual-write -> NO new marker
            d1_cap = _make_timeout_d1_module("capacity_full")
            try:
                pg_hook.install(
                    source="controller:dataset-snapshot-export",
                    process_tables=["predictions"],
                    d1_module=d1_cap,
                    routing_provider=lambda: {"mode": "dual_write_read_d1"},
                    conn_factory=self._connect_as_sv_controller,
                    outbox_writer=lambda **kw: pg_apply.write_outbox_entry(d1_post=_ops_d1_post, **kw),
                    env={"CF_D1_LEARNING_DB_ID": "learning-db-card925-live"},
                )
                with self.assertRaisesRegex(RuntimeError, "Exceeded maximum DB size"):
                    d1_cap._post_raw(batch_body, database_id="learning-db-card925-live")
            finally:
                pg_hook.uninstall(d1_cap)
            self.assertEqual(ops_conn.execute("SELECT COUNT(*) FROM pg_mirror_outbox_v1").fetchone()[0], 1)

            # 4. Routing `d1_only` + D1 timeout -> NO new marker
            d1_off = _make_timeout_d1_module("commit_then_timeout")
            try:
                pg_hook.install(
                    source="controller:dataset-snapshot-export",
                    process_tables=["predictions"],
                    d1_module=d1_off,
                    routing_provider=lambda: {"mode": "d1_only"},
                    conn_factory=self._connect_as_sv_controller,
                    outbox_writer=lambda **kw: pg_apply.write_outbox_entry(d1_post=_ops_d1_post, **kw),
                    env={"CF_D1_LEARNING_DB_ID": "learning-db-card925-live"},
                )
                with self.assertRaisesRegex(RuntimeError, "network error: ReadTimeout"):
                    d1_off._post(
                        {"sql": insert_sql, "params": batch_body["batch"][0]["params"]},
                        database_id="learning-db-card925-live",
                    )
            finally:
                pg_hook.uninstall(d1_off)
            self.assertEqual(ops_conn.execute("SELECT COUNT(*) FROM pg_mirror_outbox_v1").fetchone()[0], 1)
        finally:
            learning_conn.close()
            ops_conn.close()
            _clean_card925_pg_state()


if __name__ == "__main__":
    unittest.main()
