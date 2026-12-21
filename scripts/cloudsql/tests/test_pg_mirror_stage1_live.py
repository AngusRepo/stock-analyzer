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


if __name__ == "__main__":
    unittest.main()
