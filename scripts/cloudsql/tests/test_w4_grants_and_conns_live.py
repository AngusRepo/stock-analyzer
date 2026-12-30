#!/usr/bin/env python3
"""Live PostgreSQL 16 integration tests for Card #990 (W4: Per-Role Grants & Connection Budget).

FAIL-CLOSED: Reads `CLOUDSQL_TEST_PG_DSN` from environment and FAILS (never skips) when unset.
Enforces local-test DSN safety guard (localhost / 127.0.0.1 / ::1 / unix socket AND dbname
containing 'test') before creating/dropping schemas or roles.

Verifies on live PostgreSQL 16 (`LC_COLLATE='C'`):
  1. Full 7-domain schema bootstrap (`learning`, `market`, `ops`, `core`, `paper`, `research`,
     `execution`) + `sv_compat` + `sv_mirror` (incl. `applied_sql_v1`).
  2. `roles_w4.sql` and `grants_w4.sql` apply cleanly TWICE (100% idempotent), and applying
     `grants_w4.sql` after `grants_stage1.sql` removes stale Stage-1 whole-schema `ALL TABLES`
     and `ALTER DEFAULT PRIVILEGES` broad grants.
  3. Exact catalog privilege parity across ALL 6 runtime roles × ALL 364+ tables/views in all 8
     schemas against `w4_role_grants_matrix.json` (0 missing grants, 0 excess grants, 0 TRUNCATE/
     TRIGGER/REFERENCES, 0 schema CREATE, 0 owned schemas/tables).
  4. Live SQL ALLOW tests connecting AS EACH ROLE (`sv_trade`, `sv_worker_bg`, `sv_controller`,
     `sv_readonly`, `sv_gateway`, `sv_m1c_ops`), covering SELECT, INSERT (+ identity sequence),
     UPDATE, DELETE, and `sv_compat.*` function execution.
  5. Live SQL DENY tests (`InsufficientPrivilege` / `ReadOnlySqlTransaction`) AS EACH ROLE:
     - `sv_readonly`: denied INSERT/UPDATE/DELETE/DDL across all 8 schemas (even after attempting
       `SET TRANSACTION READ WRITE`).
     - `sv_gateway`: allowed on `execution.broker_execution_{intents,legs,events}` (SELECT/INSERT/UPDATE);
       DENIED DELETE on those 3 tables; DENIED SELECT/INSERT/UPDATE/DELETE on `execution.risk_audit_log`,
       `paper.*`, `learning.*`, `market.*`, `core.*`, `ops.*`, `research.*`, and `sv_mirror.*`.
     - `sv_controller`: denied INSERT/UPDATE/DELETE on `execution.*` and `sv_mirror.applied_sql_v1`.
     - `sv_trade` / `sv_worker_bg`: denied writes on `execution.broker_execution_*`, `research.*`,
       `sv_mirror.*`, and each other's exclusive tables.
     - `sv_m1c_ops`: allowed read-only `SELECT` on all 11 `tools/live/` R4 tables (incl. 5 newly
       added `paper.*` tables + 2 conditional `execution.live_*` tables when present), denied
       `INSERT`/`UPDATE`/`DELETE` on them, denied `execution.broker_execution_*` &
       `execution.risk_audit_log`, and denied writes on `sv_mirror.applied_sql_v1`.
     - ALL 6 runtime roles: denied `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `TRUNCATE`, `CREATE ROLE`.
  6. Live PG16 `CONNECTION LIMIT` enforcement: opening `limit` concurrent connections succeeds,
     and connection `limit + 1` raises `TooManyConnections` (SQLSTATE `53300`) for `sv_gateway` (4)
     and `sv_readonly` (5).
  7. Live PG16 mutation RED tests: injecting a forbidden grant (`sv_readonly` INSERT, `sv_gateway`
     `paper` SELECT, or whole-schema `learning` write) turns live security assertions RED.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import unittest
from typing import Any

import pytest

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import build_pg_ddl as bpd  # noqa: E402
import build_w4_grants as bwg  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402
import schema_logical as sl  # noqa: E402
import translate_triggers as tt  # noqa: E402

psycopg: Any = None
pg_errors: Any = None

TEST_LOGIN_PW = "w4_local_ephemeral_test_pw_not_a_secret"


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (Card #990 W4): CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


def _replace_dsn_user_password(dsn: str, user: str, password: str) -> str:
    """Build a local test connection string for a non-superuser role from the base local DSN."""
    from urllib.parse import quote, urlparse, urlunparse

    parsed = urlparse(dsn)
    if parsed.scheme in ("postgres", "postgresql"):
        host = parsed.hostname or "127.0.0.1"
        port = f":{parsed.port}" if parsed.port else ""
        netloc = f"{quote(user, safe='')}:{quote(password, safe='')}@{host}{port}"
        return urlunparse((parsed.scheme, netloc, parsed.path, parsed.params, parsed.query, parsed.fragment))
    # Fallback libpq conninfo style
    return f"{dsn} user={user} password={password}"


@pytest.mark.live_pg
class TestW4GrantsAndConnsLive(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        global psycopg, pg_errors
        cls.dsn = _require_dsn()
        import psycopg as _psycopg
        from psycopg import errors as _pg_errors

        psycopg = _psycopg
        pg_errors = _pg_errors

        cls.matrix = json.loads(bwg.OUT_MATRIX_PATH.read_text(encoding="utf-8"))
        cls.budget = json.loads(bwg.OUT_BUDGET_JSON_PATH.read_text(encoding="utf-8"))
        cls.roles_sql = bwg.OUT_ROLES_SQL_PATH.read_text(encoding="utf-8")
        cls.grants_sql = bwg.OUT_GRANTS_SQL_PATH.read_text(encoding="utf-8")
        cls.stage1_grants_sql = (CLOUDSQL_DIR / "grants_stage1.sql").read_text(encoding="utf-8")
        cls.mirror_schema_sql = (CLOUDSQL_DIR / "pg_mirror_schema.sql").read_text(encoding="utf-8")
        cls.excl = bpd.load_exclusions()

        # 1. Clean bootstrap of all 7 domain schemas + sv_compat + sv_mirror
        pcd.assert_safe_local_test_dsn(cls.dsn)
        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            for dom in bpd.EXPECTED_DOMAINS:
                conn.execute(f'DROP SCHEMA IF EXISTS "{dom}" CASCADE')
            conn.execute("DROP SCHEMA IF EXISTS sv_compat CASCADE")
            conn.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")

            for dom in bpd.EXPECTED_DOMAINS:
                logical = sl.extract_logical_from_repo(dom, rev="HEAD", repo_root=REPO_ROOT)
                bundle = bpd.build_domain_ddl_bundle(logical, exclusions=cls.excl)
                for fname in ("00_schema_compat.sql", "10_tables.sql", "20_indexes.sql", "30_foreign_keys.sql"):
                    sql_txt = bundle.get(fname, "").strip()
                    if sql_txt:
                        conn.execute(sql_txt)
                conn.execute(tt.translate_domain_triggers(logical)["sql"])

            # Bootstrap sv_mirror + applied_sql_v1 (Card #972 / #74 ledger table)
            conn.execute(cls.mirror_schema_sql)
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS sv_mirror.applied_sql_v1 (
                  filename TEXT PRIMARY KEY,
                  sha256 TEXT NOT NULL,
                  applied_at TEXT NOT NULL
                )
                """
            )

            # Apply roles_w4.sql twice (idempotency), inject a stale PUBLIC table grant AND apply
            # Stage 1 grants_stage1.sql first to prove grants_w4.sql cleanly supersedes Stage 1
            # broad ALL TABLES / sequence default privileges and revokes PUBLIC grants, then apply
            # grants_w4.sql twice in transactions!
            conn.execute(cls.roles_sql)
            conn.execute(cls.roles_sql)
            conn.execute("GRANT USAGE ON SCHEMA core TO PUBLIC")
            conn.execute("GRANT SELECT ON TABLE core.stocks TO PUBLIC")
            conn.execute(cls.stage1_grants_sql)

        with psycopg.connect(cls.dsn) as conn:
            conn.execute(cls.grants_sql)
            conn.commit()
        with psycopg.connect(cls.dsn) as conn:
            conn.execute(cls.grants_sql)
            conn.commit()

        # Create dedicated non-superuser LOGIN test users for each of the 6 W4 roles
        cls.test_logins: dict[str, str] = {}
        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            for role in bwg.MANAGED_ROLE_NAMES:
                login = f"w4_login_{role}"
                cls.test_logins[role] = login
                conn.execute(
                    f"""
                    DO $$
                    BEGIN
                      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{login}') THEN
                        CREATE ROLE {login} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '{TEST_LOGIN_PW}';
                      ELSE
                        ALTER ROLE {login} LOGIN NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '{TEST_LOGIN_PW}';
                      END IF;
                    END
                    $$;
                    """
                )
                conn.execute(f"GRANT {role} TO {login}")
                conn.execute(
                    f"GRANT CONNECT ON DATABASE {conn.info.dbname} TO {login}"
                )

    @classmethod
    def tearDownClass(cls) -> None:
        if psycopg is None:
            return
        try:
            with psycopg.connect(cls.dsn, autocommit=True) as conn:
                for role in bwg.MANAGED_ROLE_NAMES:
                    # Restore NOLOGIN in case a connection-limit test altered it
                    conn.execute(f"ALTER ROLE {role} NOLOGIN")
                    login = f"w4_login_{role}"
                    conn.execute(f"REVOKE ALL ON DATABASE {conn.info.dbname} FROM {login}")
                    conn.execute(f"DROP ROLE IF EXISTS {login}")
        except Exception:
            pass

    def _connect_as_role(self, role: str, *, autocommit: bool = False) -> Any:
        login = self.test_logins[role]
        role_dsn = _replace_dsn_user_password(self.dsn, login, TEST_LOGIN_PW)
        conn = psycopg.connect(role_dsn, autocommit=autocommit)
        conn.execute(f"SET ROLE {role}")
        return conn

    # ------------------------------------------------------------------
    # 1. Role properties & ownership invariants
    # ------------------------------------------------------------------
    def test_01_pg_roles_attributes_and_zero_ownership(self) -> None:
        with psycopg.connect(self.dsn) as conn:
            rows = conn.execute(
                """
                SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole,
                       rolinherit, rolconnlimit, rolconfig
                  FROM pg_roles
                 WHERE rolname = ANY(%s)
                 ORDER BY rolname
                """,
                (list(bwg.MANAGED_ROLE_NAMES),),
            ).fetchall()
            self.assertEqual(len(rows), len(bwg.MANAGED_ROLE_NAMES))
            by_name = {r[0]: r for r in rows}
            for spec in bwg.MANAGED_ROLE_SPECS:
                r = spec["role"]
                _, canlogin, super_, createdb, createrole, inherit, connlimit, config = by_name[r]
                self.assertFalse(canlogin, f"{r} must be NOLOGIN")
                self.assertFalse(super_, f"{r} must be NOSUPERUSER")
                self.assertFalse(createdb, f"{r} must be NOCREATEDB")
                self.assertFalse(createrole, f"{r} must be NOCREATEROLE")
                self.assertFalse(inherit, f"{r} must be NOINHERIT")
                self.assertEqual(connlimit, spec["connection_limit"], f"{r} CONNECTION LIMIT mismatch")
                cfg_set = set(config or ())
                self.assertIn(f"statement_timeout={spec['statement_timeout']}", cfg_set)
                self.assertIn(f"lock_timeout={spec['lock_timeout']}", cfg_set)
                self.assertIn(f"default_transaction_read_only={spec['default_transaction_read_only']}", cfg_set)

            # Zero owned schemas & tables
            owned_schemas = conn.execute(
                """
                SELECT count(*) FROM pg_namespace n
                JOIN pg_roles r ON r.oid = n.nspowner
                WHERE r.rolname = ANY(%s)
                """,
                (list(bwg.MANAGED_ROLE_NAMES),),
            ).fetchone()[0]
            self.assertEqual(owned_schemas, 0)

            owned_objs = conn.execute(
                """
                SELECT count(*) FROM pg_class c
                JOIN pg_roles r ON r.oid = c.relowner
                WHERE r.rolname = ANY(%s) AND c.relkind IN ('r','p','v','m')
                """,
                (list(bwg.MANAGED_ROLE_NAMES),),
            ).fetchone()[0]
            self.assertEqual(owned_objs, 0)

    # ------------------------------------------------------------------
    # 2. Exhaustive catalog privilege parity across ALL 6 roles x ALL 8 schemas
    # ------------------------------------------------------------------
    def test_02_exhaustive_catalog_privilege_parity_all_roles_all_tables(self) -> None:
        with psycopg.connect(self.dsn) as conn:
            # Fetch every table/view across all 8 data schemas
            all_objs = conn.execute(
                """
                SELECT n.nspname, c.relname
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = ANY(%s)
                   AND c.relkind IN ('r', 'p', 'v')
                 ORDER BY n.nspname, c.relname
                """,
                (list(bwg.ALL_DATA_SCHEMAS),),
            ).fetchall()
            self.assertGreaterEqual(len(all_objs), 364)

            for role in bwg.MANAGED_ROLE_NAMES:
                rmeta = self.matrix["roles"][role]
                expected_schemas = set(rmeta["allowed_schemas"])

                # Schema USAGE & CREATE checks
                for schema in bwg.ALL_DATA_SCHEMAS:
                    has_usage, has_create = conn.execute(
                        "SELECT has_schema_privilege(%s, %s, 'USAGE'), has_schema_privilege(%s, %s, 'CREATE')",
                        (role, schema, role, schema),
                    ).fetchone()
                    self.assertEqual(
                        has_usage,
                        schema in expected_schemas,
                        f"Schema USAGE mismatch for {role} on {schema}",
                    )
                    self.assertFalse(has_create, f"SECURITY VIOLATION: {role} has CREATE on schema {schema}")

                # sv_compat USAGE matches active vs dormant status; CREATE is always False
                compat_usage, compat_create = conn.execute(
                    "SELECT has_schema_privilege(%s, 'sv_compat', 'USAGE'), has_schema_privilege(%s, 'sv_compat', 'CREATE')",
                    (role, role),
                ).fetchone()
                expected_compat = role not in bwg.DORMANT_ROLE_NAMES
                self.assertEqual(compat_usage, expected_compat, f"{role} sv_compat USAGE mismatch")
                self.assertFalse(compat_create, f"{role} must not have CREATE on sv_compat")

                # Every single table/view privilege check in one batched SQL query per role
                actual_rows = conn.execute(
                    """
                    SELECT n.nspname,
                           c.relname,
                           has_table_privilege(%s, c.oid, 'SELECT'),
                           has_table_privilege(%s, c.oid, 'INSERT'),
                           has_table_privilege(%s, c.oid, 'UPDATE'),
                           has_table_privilege(%s, c.oid, 'DELETE'),
                           has_table_privilege(%s, c.oid, 'TRUNCATE'),
                           has_table_privilege(%s, c.oid, 'TRIGGER'),
                           has_table_privilege(%s, c.oid, 'REFERENCES')
                      FROM pg_class c
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                     WHERE n.nspname = ANY(%s)
                       AND c.relkind IN ('r', 'p', 'v')
                    """,
                    (role, role, role, role, role, role, role, list(bwg.ALL_DATA_SCHEMAS)),
                ).fetchall()

                for schema, rel, p_sel, p_ins, p_upd, p_del, p_trunc, p_trig, p_ref in actual_rows:
                    expected_privs = set(rmeta["schemas"].get(schema, {}).get(rel, {}).get("privileges", []))
                    actual_privs = {
                        p
                        for p, flag in (
                            ("SELECT", p_sel),
                            ("INSERT", p_ins),
                            ("UPDATE", p_upd),
                            ("DELETE", p_del),
                        )
                        if flag
                    }
                    self.assertEqual(
                        actual_privs,
                        expected_privs,
                        f"Privilege drift for {role} on {schema}.{rel}: actual={sorted(actual_privs)}, expected={sorted(expected_privs)}",
                    )
                    self.assertFalse(p_trunc, f"{role} has forbidden TRUNCATE on {schema}.{rel}")
                    self.assertFalse(p_trig, f"{role} has forbidden TRIGGER on {schema}.{rel}")
                    self.assertFalse(p_ref, f"{role} has forbidden REFERENCES on {schema}.{rel}")

                # Exhaustive sequence privilege parity across ALL sequences in all 8 schemas:
                # role holds USAGE on a table's sequence IFF role holds INSERT on that table!
                seq_rows = conn.execute(
                    """
                    SELECT n.nspname,
                           c.relname,
                           a.attname,
                           pg_get_serial_sequence(format('%%I.%%I', n.nspname, c.relname), a.attname) AS seq_name
                      FROM pg_class c
                      JOIN pg_namespace n ON n.oid = c.relnamespace
                      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                     WHERE n.nspname = ANY(%s)
                       AND c.relkind IN ('r', 'p')
                       AND pg_get_serial_sequence(format('%%I.%%I', n.nspname, c.relname), a.attname) IS NOT NULL
                    """,
                    (list(bwg.ALL_DATA_SCHEMAS),),
                ).fetchall()
                self.assertGreaterEqual(len(seq_rows), 350)
                for schema, rel, col, seq_name in seq_rows:
                    expected_insert = "INSERT" in rmeta["schemas"].get(schema, {}).get(rel, {}).get("privileges", [])
                    has_seq_usage = conn.execute(
                        "SELECT has_sequence_privilege(%s, %s, 'USAGE')",
                        (role, seq_name),
                    ).fetchone()[0]
                    self.assertEqual(
                        has_seq_usage,
                        expected_insert,
                        f"Sequence USAGE mismatch for {role} on {seq_name} ({schema}.{rel}.{col}): "
                        f"actual={has_seq_usage}, expected_insert={expected_insert}",
                    )

            # Verify PUBLIC holds 0 table privileges across all 8 schemas (stale pre-W4 PUBLIC grant revoked!)
            pub_tbl_cnt = conn.execute(
                """
                SELECT count(*)
                  FROM pg_class c
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = ANY(%s)
                   AND c.relkind IN ('r', 'p', 'v')
                   AND has_table_privilege('public', c.oid, 'SELECT')
                """,
                (list(bwg.ALL_DATA_SCHEMAS),),
            ).fetchone()[0]
            self.assertEqual(pub_tbl_cnt, 0, "PUBLIC must hold 0 table privileges after grants_w4.sql")

            # Verify ZERO WITH GRANT OPTION (is_grantable = 'YES') for any W4 runtime role
            grantable_cnt = conn.execute(
                """
                SELECT count(*)
                  FROM information_schema.role_table_grants
                 WHERE grantee = ANY(%s) AND is_grantable = 'YES'
                """,
                (list(bwg.MANAGED_ROLE_NAMES),),
            ).fetchone()[0]
            self.assertEqual(grantable_cnt, 0, "Runtime roles must hold 0 grantable (WITH GRANT OPTION) privileges")

            # Verify Stage-1 ALTER DEFAULT PRIVILEGES on learning (BOTH tables AND sequences!) were cleared:
            # creating a brand-new table with an IDENTITY column in learning as admin MUST NOT auto-grant
            # table writes OR sequence USAGE/SELECT to sv_controller!
            with conn.transaction():
                conn.execute(
                    "CREATE TABLE learning._w4_default_priv_probe (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY)"
                )
                for priv in ("SELECT", "INSERT", "UPDATE", "DELETE"):
                    has_p = conn.execute(
                        "SELECT has_table_privilege('sv_controller', 'learning._w4_default_priv_probe', %s)",
                        (priv,),
                    ).fetchone()[0]
                    self.assertFalse(
                        has_p,
                        f"Stale ALTER DEFAULT PRIVILEGES leaked {priv} on new learning table to sv_controller",
                    )
                probe_seq = conn.execute(
                    "SELECT pg_get_serial_sequence('learning._w4_default_priv_probe', 'id')"
                ).fetchone()[0]
                self.assertIsNotNone(probe_seq)
                for spriv in ("USAGE", "SELECT"):
                    has_sp = conn.execute(
                        "SELECT has_sequence_privilege('sv_controller', %s, %s)",
                        (probe_seq, spriv),
                    ).fetchone()[0]
                    self.assertFalse(
                        has_sp,
                        f"Stale Stage 1 sequence default privilege leaked {spriv} on {probe_seq} to sv_controller",
                    )
                conn.execute("DROP TABLE learning._w4_default_priv_probe")

    # ------------------------------------------------------------------
    # 3. Live ALLOW tests AS EACH ROLE (SELECT / INSERT / UPDATE / DELETE / sequences / sv_compat)
    # ------------------------------------------------------------------
    def test_03_sv_gateway_live_allow_and_strict_deny(self) -> None:
        with self._connect_as_role("sv_gateway") as conn:
            # sv_compat function allowed
            ts = conn.execute("SELECT sv_compat.sqlite_datetime('2026-12-27T08:00:00Z')").fetchone()[0]
            self.assertEqual(ts, "2026-12-27 08:00:00")

            # ALLOWED: SELECT / INSERT / UPDATE on all 3 execution.broker_execution_* tables
            with conn.transaction():
                conn.execute(
                    """
                    INSERT INTO execution.broker_execution_intents
                      (intent_id, idempotency_key, account_id, trade_date, symbol, side, status,
                       packet_hash, approval_scope, requested_shares, limit_price, intent_json, packet_json)
                    VALUES
                      ('gw_int_1', 'gw_idem_1', 1, '2026-12-27', '2330', 'buy', 'RESERVED',
                       'hash1', 'scope1', 1000, 1000.0, '{}', '{}')
                    """
                )
                conn.execute(
                    """
                    UPDATE execution.broker_execution_intents
                       SET status = 'SUBMITTING'
                     WHERE intent_id = 'gw_int_1'
                    """
                )
                row = conn.execute(
                    "SELECT status FROM execution.broker_execution_intents WHERE intent_id = 'gw_int_1'"
                ).fetchone()
                self.assertEqual(row[0], "SUBMITTING")

                conn.execute(
                    """
                    INSERT INTO execution.broker_execution_legs
                      (leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity, status)
                    VALUES
                      ('gw_leg_1', 'gw_int_1', '0:board', 'tag_1', 'board_lot', 1000, 1, 'RESERVED')
                    """
                )
                conn.execute(
                    "UPDATE execution.broker_execution_legs SET status = 'ACKNOWLEDGED' WHERE leg_id = 'gw_leg_1'"
                )
                self.assertEqual(
                    conn.execute("SELECT status FROM execution.broker_execution_legs WHERE leg_id = 'gw_leg_1'").fetchone()[0],
                    "ACKNOWLEDGED",
                )

                conn.execute(
                    """
                    INSERT INTO execution.broker_execution_events
                      (event_id, intent_id, leg_id, event_type, event_status, event_time, payload_json, source)
                    VALUES
                      ('gw_evt_1', 'gw_int_1', 'gw_leg_1', 'SUBMIT_ACK', 'ACKED', '2026-12-27T08:00:00Z', '{}', 'gateway_test')
                    """
                )
                conn.execute(
                    "UPDATE execution.broker_execution_events SET leg_id = 'gw_leg_1' WHERE event_id = 'gw_evt_1'"
                )
                self.assertEqual(
                    conn.execute("SELECT count(*) FROM execution.broker_execution_events WHERE event_id = 'gw_evt_1'").fetchone()[0],
                    1,
                )

                # DENIED: DELETE even on its own 3 execution tables!
                for tbl in ("broker_execution_events", "broker_execution_legs", "broker_execution_intents"):
                    with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"sv_gateway must be denied DELETE on {tbl}"):
                        with conn.transaction():
                            conn.execute(f"DELETE FROM execution.{tbl}")
                raise psycopg.Rollback()

            # DENIED: execution.risk_audit_log + ALL non-execution schemas (paper, learning, market, core, ops, research, sv_mirror)
            forbidden_reads = [
                "SELECT 1 FROM execution.risk_audit_log LIMIT 1",
                "SELECT 1 FROM execution.execution_retention_releases_v1 LIMIT 1",
                "SELECT 1 FROM paper.paper_orders LIMIT 1",
                "SELECT 1 FROM paper.paper_positions LIMIT 1",
                "SELECT 1 FROM paper.paper_accounts LIMIT 1",
                "SELECT 1 FROM learning.predictions LIMIT 1",
                "SELECT 1 FROM market.stock_prices LIMIT 1",
                "SELECT 1 FROM core.stocks LIMIT 1",
                "SELECT 1 FROM ops.system_logs LIMIT 1",
                "SELECT 1 FROM research.backtest_results LIMIT 1",
                "SELECT 1 FROM sv_mirror.applied_flush_v1 LIMIT 1",
            ]
            for sql in forbidden_reads:
                with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"sv_gateway must be denied: {sql}"):
                    with conn.transaction():
                        conn.execute(sql)

    def test_04_sv_readonly_live_allow_and_strict_write_deny(self) -> None:
        with self._connect_as_role("sv_readonly") as conn:
            # ALLOWED: SELECT on monitoring tables & sv_compat
            self.assertEqual(conn.execute("SELECT sv_compat.sqlite_date('2026-12-27T08:00:00Z')").fetchone()[0], "2026-12-27")
            for sql in (
                "SELECT count(*) FROM core.market_risk",
                "SELECT count(*) FROM execution.broker_execution_intents",
                "SELECT count(*) FROM learning.predictions",
                "SELECT count(*) FROM market.stock_prices",
                "SELECT count(*) FROM ops.pipeline_stage_runs",
                "SELECT count(*) FROM paper.paper_orders",
                "SELECT count(*) FROM sv_mirror.applied_flush_v1",
                "SELECT count(*) FROM sv_mirror.applied_sql_v1",
            ):
                self.assertEqual(conn.execute(sql).fetchone()[0], 0)

            # DENIED: research schema (not used by monitoring_worker)
            with self.assertRaises(pg_errors.InsufficientPrivilege):
                with conn.transaction():
                    conn.execute("SELECT count(*) FROM research.backtest_results")

            # DENIED: writes blocked by table-level least-privilege grants (InsufficientPrivilege 42501)
            with self.assertRaises(pg_errors.InsufficientPrivilege):
                with conn.transaction():
                    conn.execute("DELETE FROM ops.pipeline_stage_runs")

            # DEFENSE IN DEPTH: even if caller forces READ WRITE transaction, table privileges STILL reject with 42501!
            conn.rollback()
            write_attempts = [
                "INSERT INTO core.market_risk (date, risk_level) VALUES ('2026-12-27', 'low')",
                "UPDATE learning.predictions SET symbol = '2330' WHERE 1 = 0",
                "DELETE FROM market.stock_prices WHERE 1 = 0",
                "DELETE FROM ops.pipeline_stage_runs WHERE 1 = 0",
                "DELETE FROM paper.paper_orders WHERE 1 = 0",
                "DELETE FROM execution.broker_execution_intents WHERE 1 = 0",
                "DELETE FROM sv_mirror.applied_flush_v1 WHERE 1 = 0",
            ]
            for sql in write_attempts:
                with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"sv_readonly must fail 42501: {sql}"):
                    conn.execute("BEGIN READ WRITE")
                    try:
                        conn.execute(sql)
                    finally:
                        conn.rollback()

    def test_05_sv_trade_sv_worker_bg_sv_controller_sv_m1c_ops_live_allow_and_deny(self) -> None:
        # --- sv_trade (unified Worker role, SPEC §5.1 #1): foreground + background union allowed;
        #     execution broker ledger writes, research writes, and sv_mirror access strictly denied ---
        with self._connect_as_role("sv_trade") as conn:
            self.assertEqual(conn.execute("SELECT sv_compat.sqlite_datetime('2026-12-27T08:00:00Z')").fetchone()[0], "2026-12-27 08:00:00")
            # ALLOWED (foreground): read execution.broker_execution_intents, write execution.risk_audit_log (with identity sequence!)
            self.assertEqual(conn.execute("SELECT count(*) FROM execution.broker_execution_intents").fetchone()[0], 0)
            row = conn.execute(
                """
                INSERT INTO execution.risk_audit_log (trigger_event, decision, risk_state_json)
                VALUES ('w4_probe', 'allow', '{}') RETURNING id
                """
            ).fetchone()
            self.assertGreaterEqual(row[0], 1)
            conn.execute("DELETE FROM execution.risk_audit_log WHERE id = %s", (row[0],))
            # ALLOWED (foreground): read research.backtest_results
            self.assertEqual(conn.execute("SELECT count(*) FROM research.backtest_results").fetchone()[0], 0)
            # ALLOWED (merged background): read learning.strategy_evidence_gap_dispositions_v1 (PR #930),
            # append-only INSERT on ops.system_logs (UPDATE/DELETE denied!), full DML on ops.scheduler_locks
            self.assertEqual(conn.execute("SELECT count(*) FROM learning.strategy_evidence_gap_dispositions_v1").fetchone()[0], 0)
            log_row = conn.execute(
                """
                INSERT INTO ops.system_logs (level, cron_name, message)
                VALUES ('info', 'w4_trade_union_probe', 'ok') RETURNING id
                """
            ).fetchone()
            self.assertGreaterEqual(log_row[0], 1)
            for forbidden in (
                "UPDATE ops.system_logs SET message = 'w4_probe_2' WHERE id = %s",
                "DELETE FROM ops.system_logs WHERE id = %s",
            ):
                with self.assertRaises(pg_errors.InsufficientPrivilege):
                    with conn.transaction():
                        conn.execute(forbidden, (log_row[0],))
            conn.execute(
                """
                INSERT INTO ops.scheduler_locks (lock_key, owner, expires_at)
                VALUES ('w4_union_lock', 'test', '2099-01-01 00:00:00')
                """
            )
            conn.execute("UPDATE ops.scheduler_locks SET owner = 'test2' WHERE lock_key = 'w4_union_lock'")
            conn.execute("DELETE FROM ops.scheduler_locks WHERE lock_key = 'w4_union_lock'")
            conn.rollback()

            # DENIED: write/lock execution.broker_execution_*, write research.backtest_results, access sv_mirror
            for sql in (
                "INSERT INTO execution.broker_execution_intents (intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, approval_scope, requested_shares, limit_price, intent_json, packet_json) VALUES ('x','x',1,'2026-12-27','2330','buy','RESERVED','h','s',1,1.0,'{}','{}')",
                "SELECT 1 FROM execution.broker_execution_events FOR UPDATE",
                "DELETE FROM execution.broker_execution_events WHERE 1 = 0",
                "DELETE FROM research.backtest_results WHERE 1 = 0",
                "SELECT 1 FROM sv_mirror.applied_flush_v1 LIMIT 1",
            ):
                with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"sv_trade must be denied: {sql}"):
                    with conn.transaction():
                        conn.execute(sql)

        # --- sv_worker_bg (DORMANT per SPEC §5.1 #1): 0 privileges across all schemas and sv_compat ---
        with self._connect_as_role("sv_worker_bg") as conn:
            for sql in (
                "SELECT sv_compat.sqlite_date('2026-12-27T08:00:00Z')",
                "SELECT 1 FROM core.stocks LIMIT 1",
                "SELECT 1 FROM market.stock_prices LIMIT 1",
                "SELECT 1 FROM ops.system_logs LIMIT 1",
                "SELECT 1 FROM paper.paper_orders LIMIT 1",
                "SELECT 1 FROM learning.predictions LIMIT 1",
                "SELECT 1 FROM execution.broker_execution_intents LIMIT 1",
                "SELECT 1 FROM research.backtest_results LIMIT 1",
                "SELECT 1 FROM sv_mirror.applied_flush_v1 LIMIT 1",
            ):
                with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"dormant sv_worker_bg must be denied: {sql}"):
                    with conn.transaction():
                        conn.execute(sql)

        # --- sv_controller: allowed sv_mirror DML + sequence, SELECT-only applied_sql_v1, 0 writes on execution ---
        with self._connect_as_role("sv_controller") as conn:
            self.assertIsNotNone(conn.execute("SELECT sv_compat.julianday('2026-12-27')").fetchone()[0])
            # ALLOWED: sv_mirror.reconcile_queue_v1 identity INSERT + UPDATE + DELETE
            qid = conn.execute(
                """
                INSERT INTO sv_mirror.reconcile_queue_v1 (table_name, key_json, reason, enqueued_at, state)
                VALUES ('predictions', '{}', 'w4_probe', '2026-12-27T00:00:00Z', 'pending') RETURNING id
                """
            ).fetchone()[0]
            self.assertGreaterEqual(qid, 1)
            conn.execute("UPDATE sv_mirror.reconcile_queue_v1 SET state = 'ignored' WHERE id = %s", (qid,))
            conn.execute("DELETE FROM sv_mirror.reconcile_queue_v1 WHERE id = %s", (qid,))
            # ALLOWED: SELECT sv_mirror.applied_sql_v1
            self.assertEqual(conn.execute("SELECT count(*) FROM sv_mirror.applied_sql_v1").fetchone()[0], 0)
            conn.rollback()

            # DENIED: write to sv_mirror.applied_sql_v1 & write to execution.*
            for sql in (
                "INSERT INTO sv_mirror.applied_sql_v1 (filename, sha256, applied_at) VALUES ('x','a','2026-12-27')",
                "DELETE FROM sv_mirror.applied_sql_v1 WHERE 1 = 0",
                "UPDATE execution.broker_execution_intents SET status = 'X' WHERE 1 = 0",
                "DELETE FROM execution.broker_execution_legs WHERE 1 = 0",
                "SELECT 1 FROM execution.risk_audit_log LIMIT 1",
            ):
                with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"sv_controller must be denied: {sql}"):
                    with conn.transaction():
                        conn.execute(sql)

        # --- sv_m1c_ops: allowed ops/market/learning tool DML + sequence, denied execution & applied_sql_v1 writes ---
        with self._connect_as_role("sv_m1c_ops") as conn:
            self.assertEqual(conn.execute("SELECT sv_compat.sqlite_date('2026-12-27T08:00:00Z')").fetchone()[0], "2026-12-27")
            self.assertEqual(conn.execute("SELECT count(*) FROM sv_mirror.applied_sql_v1").fetchone()[0], 0)
            row = conn.execute(
                """
                INSERT INTO ops.system_logs (level, cron_name, message)
                VALUES ('info', 'w4_m1c_ops_probe', 'ok') RETURNING id
                """
            ).fetchone()
            self.assertGreaterEqual(row[0], 1)
            # ops.system_logs is append-only for sv_m1c_ops -> DELETE must be DENIED!
            with self.assertRaises(pg_errors.InsufficientPrivilege):
                with conn.transaction():
                    conn.execute("DELETE FROM ops.system_logs WHERE id = %s", (row[0],))
            conn.rollback()
            for sql in (
                "SELECT 1 FROM execution.broker_execution_intents LIMIT 1",
                "INSERT INTO sv_mirror.applied_sql_v1 (filename, sha256, applied_at) VALUES ('x','a','2026-12-27')",
            ):
                with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"sv_m1c_ops must be denied: {sql}"):
                    with conn.transaction():
                        conn.execute(sql)

    # ------------------------------------------------------------------
    # 4. ALL 6 runtime roles denied DDL / TRUNCATE / CREATE ROLE
    # ------------------------------------------------------------------
    def test_06_all_runtime_roles_denied_ddl_truncate_and_create_role(self) -> None:
        ddl_targets = {
            "sv_trade": ("paper", "paper_accounts"),
            "sv_worker_bg": ("ops", "system_logs"),
            "sv_controller": ("learning", "predictions"),
            "sv_readonly": ("core", "market_risk"),
            "sv_gateway": ("execution", "broker_execution_intents"),
            "sv_m1c_ops": ("market", "stock_prices"),
        }
        for role, (schema, tbl) in ddl_targets.items():
            with self._connect_as_role(role) as conn:
                # For sv_readonly, test both read-only and explicit BEGIN READ WRITE
                ddl_statements = [
                    f"CREATE TABLE {schema}._w4_illegal_ddl (id INT)",
                    f"ALTER TABLE {schema}.{tbl} ADD COLUMN _w4_illegal_col TEXT",
                    f"DROP TABLE {schema}.{tbl}",
                    f"TRUNCATE TABLE {schema}.{tbl}",
                    "CREATE ROLE _w4_illegal_role",
                ]
                for sql in ddl_statements:
                    with self.assertRaises(
                        (pg_errors.InsufficientPrivilege, pg_errors.ReadOnlySqlTransaction),
                        msg=f"{role} must be denied DDL/TRUNCATE: {sql}",
                    ):
                        conn.execute("BEGIN READ WRITE")
                        try:
                            conn.execute(sql)
                        finally:
                            conn.rollback()

    # ------------------------------------------------------------------
    # 5. Live PG16 CONNECTION LIMIT enforcement (`TooManyConnections`, 53300)
    # ------------------------------------------------------------------
    def test_07_live_pg16_connection_limit_enforcement(self) -> None:
        # Test exact CONNECTION LIMIT on sv_gateway (4) and sv_readonly (5)
        for role, expected_limit in (("sv_gateway", 4), ("sv_readonly", 5)):
            with psycopg.connect(self.dsn, autocommit=True) as admin_conn:
                admin_conn.execute(f"ALTER ROLE {role} LOGIN PASSWORD '{TEST_LOGIN_PW}'")

            role_dsn = _replace_dsn_user_password(self.dsn, role, TEST_LOGIN_PW)
            opened: list[Any] = []
            try:
                for i in range(expected_limit):
                    c = psycopg.connect(role_dsn)
                    self.assertEqual(c.execute("SELECT 1").fetchone()[0], 1)
                    opened.append(c)

                # Connection #(limit + 1) MUST be rejected by PG16 CONNECTION LIMIT (FATAL: too many connections for role)
                with self.assertRaises(
                    (pg_errors.TooManyConnections, psycopg.OperationalError),
                    msg=f"Expected TooManyConnections on connection #{expected_limit + 1} for {role} (limit={expected_limit})",
                ) as ctx:
                    c_extra = psycopg.connect(role_dsn)
                    opened.append(c_extra)
                self.assertIn(f'too many connections for role "{role}"', str(ctx.exception).lower())
            finally:
                for c in opened:
                    try:
                        c.close()
                    except Exception:
                        pass
                with psycopg.connect(self.dsn, autocommit=True) as admin_conn:
                    admin_conn.execute(f"ALTER ROLE {role} NOLOGIN")

    # ------------------------------------------------------------------
    # 6. Live PG16 Mutation RED tests (execute ACTUAL section 5 assertions from grants_w4.sql!)
    # ------------------------------------------------------------------
    def _extract_grants_w4_section5_do_block(self) -> str:
        marker = "  -- 5. Fail-closed security invariants"
        idx = self.grants_sql.index(marker)
        end_idx = self.grants_sql.index("$$;", idx)
        body = self.grants_sql[idx:end_idx]
        return f"DO $$\nDECLARE\n  v_cnt integer := 0;\nBEGIN\n{body}\n$$;"

    def test_08_live_mutation_red_fail_closed_assertions(self) -> None:
        sec5_sql = self._extract_grants_w4_section5_do_block()

        # Mutation A: grant INSERT to sv_readonly -> actual grants_w4.sql section 5 MUST raise!
        with psycopg.connect(self.dsn) as conn:
            conn.execute("GRANT INSERT ON TABLE learning.predictions TO sv_readonly")
            with self.assertRaises(pg_errors.RaiseException) as ctx:
                conn.execute(sec5_sql)
            self.assertIn("SECURITY VIOLATION (W4): sv_readonly", str(ctx.exception))
            conn.rollback()

        # Mutation B: grant SELECT on paper.paper_orders to sv_gateway -> actual grants_w4.sql section 5 MUST raise!
        with psycopg.connect(self.dsn) as conn:
            conn.execute("GRANT USAGE ON SCHEMA paper TO sv_gateway")
            conn.execute("GRANT SELECT ON TABLE paper.paper_orders TO sv_gateway")
            with self.assertRaises(pg_errors.RaiseException) as ctx:
                conn.execute(sec5_sql)
            self.assertIn("SECURITY VIOLATION (W4): sv_gateway", str(ctx.exception))
            conn.rollback()

        # Mutation C: grant WITH GRANT OPTION to sv_trade -> actual grants_w4.sql section 5 MUST raise!
        with psycopg.connect(self.dsn) as conn:
            conn.execute("GRANT SELECT ON TABLE core.stocks TO sv_trade WITH GRANT OPTION")
            with self.assertRaises(pg_errors.RaiseException) as ctx:
                conn.execute(sec5_sql)
            self.assertIn("SECURITY VIOLATION (W4): runtime role holds", str(ctx.exception))
            conn.rollback()

        # Mutation D: grant SELECT to dormant sv_worker_bg -> actual grants_w4.sql section 5 MUST raise!
        with psycopg.connect(self.dsn) as conn:
            conn.execute("GRANT USAGE ON SCHEMA core TO sv_worker_bg")
            conn.execute("GRANT SELECT ON TABLE core.stocks TO sv_worker_bg")
            with self.assertRaises(pg_errors.RaiseException) as ctx:
                conn.execute(sec5_sql)
            self.assertIn("SECURITY VIOLATION (W4): dormant sv_worker_bg", str(ctx.exception))
            conn.rollback()

    # ------------------------------------------------------------------
    # 7. CR r1: upsert, trigger side effects, and LOGIN survival on re-run
    # ------------------------------------------------------------------
    def test_09_upsert_and_trigger_side_effects_as_each_runtime_role(self) -> None:
        upsert = (
            "INSERT INTO learning.model_champion_pointers (model_name, champion_version) VALUES ('w4_probe', 'v1') "
            "ON CONFLICT (model_name) DO UPDATE SET champion_version = excluded.champion_version"
        )
        for role in ("sv_trade", "sv_controller"):
            with self._connect_as_role(role) as conn:
                conn.execute(upsert)
                conn.execute(upsert)
                self.assertGreaterEqual(
                    conn.execute(
                        "SELECT revision FROM learning.data_domain_control_revisions WHERE table_name = 'model_champion_pointers'"
                    ).fetchone()[0],
                    1,
                )
                conn.rollback()

    def test_10_roles_rerun_keeps_worker_login(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            conn.execute("ALTER ROLE sv_trade LOGIN")
            try:
                conn.execute(self.roles_sql)
                self.assertTrue(
                    conn.execute("SELECT rolcanlogin FROM pg_roles WHERE rolname = 'sv_trade'").fetchone()[0]
                )
            finally:
                conn.execute("ALTER ROLE sv_trade NOLOGIN")

    # ------------------------------------------------------------------
    # 8. Card #74 sv_owner default privileges & non-superuser membership (CR #7, SPEC §5.1 #5)
    # ------------------------------------------------------------------
    def test_11_card_74_sv_owner_default_privileges_cleared_and_guarded(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            # Simulate Card #74 roles_cd_74.sql: create sv_owner, grant to current_user,
            # and set broad ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner (like PR #975 does).
            conn.execute(
                """
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_owner') THEN
                    CREATE ROLE sv_owner NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
                  END IF;
                END
                $$;
                """
            )
            conn.execute("GRANT sv_owner TO CURRENT_USER WITH INHERIT TRUE, SET TRUE")
            for sch in ("learning", "paper", "market", "sv_mirror"):
                conn.execute(f"GRANT USAGE, CREATE ON SCHEMA {sch} TO sv_owner")
                conn.execute(f"ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA {sch} GRANT SELECT ON TABLES TO sv_readonly")
                conn.execute(f"ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA {sch} GRANT SELECT ON TABLES TO sv_trade")
                conn.execute(f"ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA {sch} GRANT SELECT ON TABLES TO sv_worker_bg")
            conn.execute(
                "ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO sv_controller"
            )
            conn.execute(
                "ALTER DEFAULT PRIVILEGES FOR ROLE sv_owner IN SCHEMA learning GRANT USAGE, SELECT ON SEQUENCES TO sv_controller"
            )

            # Create a non-superuser admin WITHOUT sv_owner membership and prove grants_w4.sql refuses cleanly
            conn.execute(
                f"""
                DO $$
                BEGIN
                  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'w4_non_member_admin') THEN
                    CREATE ROLE w4_non_member_admin LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '{TEST_LOGIN_PW}';
                  END IF;
                END
                $$;
                """
            )
            conn.execute(f"GRANT CONNECT ON DATABASE {conn.info.dbname} TO w4_non_member_admin")

        try:
            non_member_dsn = _replace_dsn_user_password(self.dsn, "w4_non_member_admin", TEST_LOGIN_PW)
            with psycopg.connect(non_member_dsn) as nm_conn:
                with self.assertRaises(pg_errors.RaiseException) as ctx:
                    nm_conn.execute(self.grants_sql)
                self.assertIn("lacks USAGE/INHERIT membership in sv_owner", str(ctx.exception))
                nm_conn.rollback()

            # Default privileges of an owner that grants_w4.sql does not know about cannot be cleared -> it must abort
            with psycopg.connect(self.dsn) as conn:
                conn.execute("CREATE ROLE w4_unknown_owner NOLOGIN")
                conn.execute(
                    "ALTER DEFAULT PRIVILEGES FOR ROLE w4_unknown_owner IN SCHEMA learning GRANT SELECT ON TABLES TO sv_readonly"
                )
                with self.assertRaises(pg_errors.RaiseException) as ctx:
                    conn.execute(self.grants_sql)
                self.assertIn("residual default table/sequence privilege", str(ctx.exception))
                conn.rollback()

            # Now run grants_w4.sql as admin (member of sv_owner) -> MUST succeed and clear ALL sv_owner default privs!
            with psycopg.connect(self.dsn) as conn:
                conn.execute(self.grants_sql)
                conn.commit()

                # Create a brand-new table with IDENTITY sequence AS sv_owner -> ZERO runtime roles may get access!
                with conn.transaction():
                    conn.execute("SET LOCAL ROLE sv_owner")
                    conn.execute(
                        "CREATE TABLE learning._w4_sv_owner_probe (id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY)"
                    )
                    conn.execute("RESET ROLE")
                    probe_seq = conn.execute(
                        "SELECT pg_get_serial_sequence('learning._w4_sv_owner_probe', 'id')"
                    ).fetchone()[0]
                    for role in (*bwg.MANAGED_ROLE_NAMES, "public"):
                        for priv in ("SELECT", "INSERT", "UPDATE", "DELETE"):
                            has_p = conn.execute(
                                "SELECT has_table_privilege(%s, 'learning._w4_sv_owner_probe', %s)",
                                (role, priv),
                            ).fetchone()[0]
                            self.assertFalse(has_p, f"sv_owner default priv leaked {priv} to {role}")
                        for spriv in ("USAGE", "SELECT"):
                            has_sp = conn.execute(
                                "SELECT has_sequence_privilege(%s, %s, %s)",
                                (role, probe_seq, spriv),
                            ).fetchone()[0]
                            self.assertFalse(has_sp, f"sv_owner default seq priv leaked {spriv} to {role}")
                    conn.execute("DROP TABLE learning._w4_sv_owner_probe")
        finally:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(f"REVOKE ALL ON DATABASE {conn.info.dbname} FROM w4_non_member_admin")
                conn.execute("DROP ROLE IF EXISTS w4_non_member_admin")
                for sch in ("learning", "paper", "market", "sv_mirror"):
                    conn.execute(f"REVOKE ALL ON SCHEMA {sch} FROM sv_owner")
                conn.execute("DROP ROLE IF EXISTS sv_owner")

    # ------------------------------------------------------------------
    # 9. apply_formal_sql.py W4 check/apply/readback & Stage 1 block (CR #7, SPEC §5.1 #4-#5)
    # ------------------------------------------------------------------
    def test_12_apply_formal_sql_w4_and_stage1_block(self) -> None:
        pg_spec = fpc.PgConnSpec(mode="dsn", dsn=self.dsn)
        ctrl_login = "stockvision-ml-controller@w4-local-test.iam"
        pipe_login = "stockvision-pipeline@w4-local-test.iam"
        gw_login = "stockvision-execution-gateway@w4-local-test.iam"
        ro_login = "w4_login_readonly_user"
        m1c_login = "w4_login_m1c_ops_user"

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            for lname in (ctrl_login, pipe_login, gw_login, ro_login, m1c_login):
                conn.execute(
                    f"""
                    DO $$
                    BEGIN
                      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{lname}') THEN
                        CREATE ROLE "{lname}" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '{TEST_LOGIN_PW}';
                      ELSE
                        ALTER ROLE "{lname}" LOGIN NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '{TEST_LOGIN_PW}';
                      END IF;
                    END
                    $$;
                    """
                )
                conn.execute(f'GRANT CONNECT ON DATABASE {conn.info.dbname} TO "{lname}"')

        try:
            # 1. Direct grants_stage1.sql MUST be refused by its own W4 guard (even before ledger entry!)
            with psycopg.connect(self.dsn) as conn:
                with self.assertRaises(pg_errors.RaiseException) as ctx:
                    conn.execute(self.stage1_grants_sql)
                self.assertIn("REFUSED (W4 guard)", str(ctx.exception))
                conn.rollback()

            # 2. apply_formal_sql.py check/apply of Stage 1 grants_stage1.sql or roles.sql MUST be REFUSED!
            for forbidden_s1 in ("grants_stage1.sql", "roles.sql"):
                files = afs.resolve_target_files(repo_root=REPO_ROOT, explicit_files=[forbidden_s1])
                with self.assertRaises(afs.ApplySqlError) as ctx:
                    afs._execute_batch(
                        pg_spec,
                        repo_root=REPO_ROOT,
                        files=files,
                        commit=False,
                        git_info={"git_head": "0" * 40},
                    )
                self.assertEqual(ctx.exception.exit_code, afs.EXIT_REFUSED)
                self.assertIn("after W4 grants are active", str(ctx.exception))

            # 3. apply_formal_sql.py W4 batch check + apply (records grants_w4.sql in sv_mirror.applied_sql_v1)
            w4_files = afs.resolve_target_files(repo_root=REPO_ROOT, stage="w4")
            chk = afs._execute_batch(
                pg_spec,
                repo_root=REPO_ROOT,
                files=w4_files,
                commit=False,
                git_info={"git_head": "0" * 40},
            )
            self.assertEqual(chk["status"], "CHECK_OK")
            app = afs._execute_batch(
                pg_spec,
                repo_root=REPO_ROOT,
                files=w4_files,
                commit=True,
                git_info={"git_head": "0" * 40},
            )
            self.assertEqual(app["status"], "APPLY_OK")

            # 4. configure-w4-logins applies timeouts, default_transaction_read_only & CONNECTION LIMITs atomically!
            cfg_res, _ = afs.cmd_configure_w4_logins(
                pg_spec,
                execute=True,
                login_overrides={
                    "controller": ctrl_login,
                    "pipeline": pipe_login,
                    "gateway": gw_login,
                    "readonly": ro_login,
                    "m1c_ops": m1c_login,
                },
            )
            self.assertEqual(cfg_res["status"], "CONFIGURE_W4_LOGINS_OK")
            self.assertEqual(cfg_res["profiles"]["readonly"]["default_transaction_read_only"], "on")
            self.assertEqual(cfg_res["profiles"]["controller"]["connection_limit"], 22)
            self.assertEqual(cfg_res["profiles"]["pipeline"]["connection_limit"], 18)

            self.assertEqual(cfg_res["profiles_not_configured"], ["trade"])
            # A login of another W4 group, or an admin, is never accepted for a profile
            for key, bad in (("trade", "sv_controller"), ("trade", ro_login), ("readonly", "sv_owner")):
                with self.assertRaises(afs.ApplySqlError, msg=f"{key} accepted a foreign login") as ctx:
                    afs.cmd_configure_w4_logins(
                        pg_spec, execute=True, login_overrides={"controller": ctrl_login, key: bad}
                    )
                self.assertEqual(ctx.exception.exit_code, afs.EXIT_REFUSED)

            # 5. Live session verification: IAM/member LOGIN + SET ROLE ACTUALLY enforces timeouts & read-only!
            ro_dsn = _replace_dsn_user_password(self.dsn, ro_login, TEST_LOGIN_PW)
            with psycopg.connect(ro_dsn) as rconn:
                rconn.execute("SET ROLE sv_readonly")
                self.assertEqual(rconn.execute("SHOW statement_timeout").fetchone()[0], "10s")
                self.assertEqual(rconn.execute("SHOW lock_timeout").fetchone()[0], "2s")
                self.assertEqual(rconn.execute("SHOW idle_in_transaction_session_timeout").fetchone()[0], "30s")
                self.assertEqual(rconn.execute("SHOW default_transaction_read_only").fetchone()[0], "on")

            ctrl_dsn = _replace_dsn_user_password(self.dsn, ctrl_login, TEST_LOGIN_PW)
            with psycopg.connect(ctrl_dsn) as cconn:
                cconn.execute("SET ROLE sv_controller")
                self.assertEqual(cconn.execute("SHOW statement_timeout").fetchone()[0], "2min")
                self.assertEqual(cconn.execute("SHOW lock_timeout").fetchone()[0], "10s")
                self.assertEqual(cconn.execute("SHOW idle_in_transaction_session_timeout").fetchone()[0], "1min")
                self.assertEqual(cconn.execute("SHOW default_transaction_read_only").fetchone()[0], "off")

            # Gateway login enforces timeouts AND live CONNECTION LIMIT 4 on the authenticated LOGIN user!
            gw_dsn = _replace_dsn_user_password(self.dsn, gw_login, TEST_LOGIN_PW)
            opened_gw: list[Any] = []
            try:
                for _ in range(4):
                    c = psycopg.connect(gw_dsn)
                    c.execute("SET ROLE sv_gateway")
                    opened_gw.append(c)
                self.assertEqual(opened_gw[0].execute("SHOW statement_timeout").fetchone()[0], "5s")
                self.assertEqual(opened_gw[0].execute("SHOW lock_timeout").fetchone()[0], "2s")
                self.assertEqual(opened_gw[0].execute("SHOW idle_in_transaction_session_timeout").fetchone()[0], "15s")
                with self.assertRaises((pg_errors.TooManyConnections, psycopg.OperationalError)):
                    opened_gw.append(psycopg.connect(gw_dsn))
            finally:
                for c in opened_gw:
                    try:
                        c.close()
                    except Exception:
                        pass

            # 6. apply_formal_sql.py readback (auto-detects W4!) passes with 0 failures!
            # The class-wide `w4_login_*` helpers carry no per-login limits on purpose; keep them out of this readback.
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                for helper in self.test_logins.values():
                    conn.execute(f"ALTER ROLE {helper} NOLOGIN")

            def _readback() -> dict[str, Any]:
                return afs.cmd_readback(
                    pg_spec,
                    controller_login_override=ctrl_login,
                    pipeline_login_override=pipe_login,
                    stage="auto",
                )[0]

            # 6a. Lost grants, extra grants and an unconfigured login must each turn the readback red
            for broken, fixed, expected in (
                ("REVOKE SELECT ON paper.paper_orders FROM sv_trade", "GRANT SELECT ON paper.paper_orders TO sv_trade",
                 "w4_grant_missing:sv_trade:paper.paper_orders:SELECT"),
                ("GRANT SELECT ON paper.paper_orders TO PUBLIC", "REVOKE SELECT ON paper.paper_orders FROM PUBLIC",
                 "w4_grant_unexpected:PUBLIC:paper.paper_orders:SELECT"),
                (f'ALTER ROLE "{pipe_login}" CONNECTION LIMIT -1', f'ALTER ROLE "{pipe_login}" CONNECTION LIMIT 18',
                 "w4_login_connection_limit_missing:sv_controller"),
                (f'ALTER ROLE "{ro_login}" RESET default_transaction_read_only',
                 f'ALTER ROLE "{ro_login}" SET default_transaction_read_only = on',
                 "w4_login_read_only_missing:sv_readonly"),
            ):
                with psycopg.connect(self.dsn, autocommit=True) as conn:
                    conn.execute(broken)
                failures = _readback()["failures"]
                with psycopg.connect(self.dsn, autocommit=True) as conn:
                    conn.execute(fixed)
                self.assertIn(expected, failures)

            # 6b. roles_cd_74.sql alone after W4 would restore sv_owner default privileges -> REFUSED
            cd74_only = [{"filename": "roles_cd_74.sql", "sha256": "0" * 64, "repeatable": True, "abs_path": Path("/nonexistent")}]
            with self.assertRaises(afs.ApplySqlError) as ctx:
                afs._execute_batch(pg_spec, repo_root=REPO_ROOT, files=cd74_only, commit=False, git_info={"git_head": "0" * 40})
            self.assertIn("same batch as 'grants_w4.sql'", str(ctx.exception))

            rb = _readback()
            self.assertEqual(rb["stage"], "w4")
            self.assertEqual(rb["status"], "READBACK_OK", f"W4 readback failures: {rb['failures']}")
            self.assertEqual(rb["failures"], [])
        finally:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                for helper in self.test_logins.values():
                    conn.execute(f"ALTER ROLE {helper} LOGIN")
                conn.execute("DELETE FROM sv_mirror.applied_sql_v1 WHERE filename IN ('roles_w4.sql', 'grants_w4.sql')")
                for lname in (ctrl_login, pipe_login, gw_login, ro_login, m1c_login):
                    conn.execute(f'REVOKE ALL ON DATABASE {conn.info.dbname} FROM "{lname}"')
                    conn.execute(f'DROP ROLE IF EXISTS "{lname}"')

    # ------------------------------------------------------------------
    # 10. Card #990 / PR #1000: sv_m1c_ops read-only SELECT on all tools/live R4 tables
    # ------------------------------------------------------------------
    def test_13_sv_m1c_ops_tools_live_r4_readonly_allow_and_write_deny(self) -> None:
        paper_r4_tables = (
            "l4_portfolio_plans_v1",
            "pending_buy_runs",
            "pending_buy_items",
            "paper_execution_events",
            "paper_daily_snapshots",
            "paper_orders",
        )
        ops_r4_readonly_tables = (
            "pipeline_stage_runs",
            "ops_chain_stage_state_v1",
        )
        ops_r4_all = (*ops_r4_readonly_tables, "scheduler_execution_tickets_v1")

        # 1. Existing paper (6) + ops (3) R4 tables: SELECT allowed, writes strictly denied on all read-only tables
        with self._connect_as_role("sv_m1c_ops") as conn:
            for tbl in paper_r4_tables:
                self.assertEqual(
                    conn.execute(f"SELECT count(*) FROM paper.{tbl}").fetchone()[0],
                    0,
                    f"sv_m1c_ops must be able to SELECT paper.{tbl}",
                )
            for tbl in ops_r4_all:
                self.assertEqual(
                    conn.execute(f"SELECT count(*) FROM ops.{tbl}").fetchone()[0],
                    0,
                    f"sv_m1c_ops must be able to SELECT ops.{tbl}",
                )

            # Denied INSERT / UPDATE / DELETE on every strictly read-only R4 table (6 paper + 2 ops)
            strict_ro_write_probes: list[tuple[str, str]] = [
                ("paper.l4_portfolio_plans_v1", "INSERT INTO paper.l4_portfolio_plans_v1 DEFAULT VALUES"),
                ("paper.l4_portfolio_plans_v1", "UPDATE paper.l4_portfolio_plans_v1 SET activated = 0 WHERE 1 = 0"),
                ("paper.l4_portfolio_plans_v1", "DELETE FROM paper.l4_portfolio_plans_v1 WHERE 1 = 0"),
                ("paper.pending_buy_runs", "INSERT INTO paper.pending_buy_runs DEFAULT VALUES"),
                ("paper.pending_buy_runs", "UPDATE paper.pending_buy_runs SET status = 'x' WHERE 1 = 0"),
                ("paper.pending_buy_runs", "DELETE FROM paper.pending_buy_runs WHERE 1 = 0"),
                ("paper.pending_buy_items", "INSERT INTO paper.pending_buy_items DEFAULT VALUES"),
                ("paper.pending_buy_items", "UPDATE paper.pending_buy_items SET symbol = '2330' WHERE 1 = 0"),
                ("paper.pending_buy_items", "DELETE FROM paper.pending_buy_items WHERE 1 = 0"),
                ("paper.paper_execution_events", "INSERT INTO paper.paper_execution_events DEFAULT VALUES"),
                ("paper.paper_execution_events", "UPDATE paper.paper_execution_events SET status = 'x' WHERE 1 = 0"),
                ("paper.paper_execution_events", "DELETE FROM paper.paper_execution_events WHERE 1 = 0"),
                ("paper.paper_daily_snapshots", "INSERT INTO paper.paper_daily_snapshots DEFAULT VALUES"),
                ("paper.paper_daily_snapshots", "UPDATE paper.paper_daily_snapshots SET total_value = 0 WHERE 1 = 0"),
                ("paper.paper_daily_snapshots", "DELETE FROM paper.paper_daily_snapshots WHERE 1 = 0"),
                ("paper.paper_orders", "INSERT INTO paper.paper_orders DEFAULT VALUES"),
                ("paper.paper_orders", "UPDATE paper.paper_orders SET symbol = '2330' WHERE 1 = 0"),
                ("paper.paper_orders", "DELETE FROM paper.paper_orders WHERE 1 = 0"),
                ("ops.pipeline_stage_runs", "INSERT INTO ops.pipeline_stage_runs DEFAULT VALUES"),
                ("ops.pipeline_stage_runs", "UPDATE ops.pipeline_stage_runs SET status = 'x' WHERE 1 = 0"),
                ("ops.pipeline_stage_runs", "DELETE FROM ops.pipeline_stage_runs WHERE 1 = 0"),
                ("ops.ops_chain_stage_state_v1", "INSERT INTO ops.ops_chain_stage_state_v1 DEFAULT VALUES"),
                ("ops.ops_chain_stage_state_v1", "UPDATE ops.ops_chain_stage_state_v1 SET status = 'x' WHERE 1 = 0"),
                ("ops.ops_chain_stage_state_v1", "DELETE FROM ops.ops_chain_stage_state_v1 WHERE 1 = 0"),
                # scheduler_execution_tickets_v1 holds pre-existing SELECT+UPDATE (plan_future_scheduler_ticket_repair.py);
                # INSERT and DELETE remain strictly denied.
                ("ops.scheduler_execution_tickets_v1", "INSERT INTO ops.scheduler_execution_tickets_v1 DEFAULT VALUES"),
                ("ops.scheduler_execution_tickets_v1", "DELETE FROM ops.scheduler_execution_tickets_v1 WHERE 1 = 0"),
                # Forbidden execution broker ledger & risk_audit_log remain strictly denied
                ("execution.broker_execution_intents", "SELECT 1 FROM execution.broker_execution_intents LIMIT 1"),
                ("execution.broker_execution_legs", "SELECT 1 FROM execution.broker_execution_legs LIMIT 1"),
                ("execution.broker_execution_events", "SELECT 1 FROM execution.broker_execution_events LIMIT 1"),
                ("execution.risk_audit_log", "SELECT 1 FROM execution.risk_audit_log LIMIT 1"),
            ]
            for target, sql in strict_ro_write_probes:
                with self.assertRaises(
                    pg_errors.InsufficientPrivilege,
                    msg=f"sv_m1c_ops must be denied on {target}: {sql}",
                ):
                    with conn.transaction():
                        conn.execute(sql)

        # 2. Post-PR #993 simulation: create execution.live_account_observations_v1 &
        #    execution.live_submission_control_v1, re-apply grants_w4.sql, verify SELECT allowed,
        #    INSERT/UPDATE/DELETE denied, and apply_formal_sql readback parity passes (and fails RED on drift).
        with psycopg.connect(self.dsn) as admin_conn:
            admin_conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution.live_account_observations_v1 (
                  account_scope TEXT NOT NULL,
                  request_id TEXT NOT NULL,
                  observed_at TEXT NOT NULL,
                  payload_json TEXT NOT NULL,
                  sha256 TEXT NOT NULL,
                  PRIMARY KEY (account_scope, request_id)
                )
                """
            )
            admin_conn.execute(
                """
                CREATE TABLE IF NOT EXISTS execution.live_submission_control_v1 (
                  sequence BIGINT PRIMARY KEY,
                  action TEXT NOT NULL,
                  request_id TEXT NOT NULL,
                  actor TEXT NOT NULL,
                  reason TEXT NOT NULL,
                  approval_scope TEXT,
                  approval_expires_at TEXT,
                  gate_receipt_sha256 TEXT,
                  created_at TEXT NOT NULL,
                  previous_sha256 TEXT NOT NULL,
                  row_sha256 TEXT NOT NULL
                )
                """
            )
            admin_conn.execute(self.grants_sql)
            admin_conn.commit()

        try:
            with self._connect_as_role("sv_m1c_ops") as conn:
                # Exact PR #1000 live_db_reader.py queries MUST succeed as sv_m1c_ops
                self.assertEqual(
                    conn.execute(
                        "SELECT MIN(account_scope) AS account_scope FROM execution.live_account_observations_v1 "
                        "WHERE account_scope >= %s AND account_scope < %s",
                        ("live:sinopac:", "live:sinopac;"),
                    ).fetchone()[0],
                    None,
                )
                self.assertEqual(
                    conn.execute(
                        "SELECT sequence, action, request_id, actor, reason, approval_scope, "
                        "approval_expires_at, gate_receipt_sha256, created_at, previous_sha256, row_sha256 "
                        "FROM execution.live_submission_control_v1 ORDER BY sequence"
                    ).fetchall(),
                    [],
                )

                # All writes (INSERT / UPDATE / DELETE) on both execution.live_* tables MUST be denied!
                exec_write_probes = (
                    "INSERT INTO execution.live_account_observations_v1 "
                    "(account_scope, request_id, observed_at, payload_json, sha256) "
                    "VALUES ('live:sinopac:1', 'r1', '2026-12-28T00:00:00Z', '{}', 'a')",
                    "UPDATE execution.live_account_observations_v1 SET sha256 = 'b' WHERE 1 = 0",
                    "DELETE FROM execution.live_account_observations_v1 WHERE 1 = 0",
                    "INSERT INTO execution.live_submission_control_v1 "
                    "(sequence, action, request_id, actor, reason, created_at, previous_sha256, row_sha256) "
                    "VALUES (1, 'pause', 'r1', 'op', 'test', '2026-12-28T00:00:00Z', '0', 'a')",
                    "UPDATE execution.live_submission_control_v1 SET reason = 'x' WHERE 1 = 0",
                    "DELETE FROM execution.live_submission_control_v1 WHERE 1 = 0",
                )
                for sql in exec_write_probes:
                    with self.assertRaises(
                        pg_errors.InsufficientPrivilege,
                        msg=f"sv_m1c_ops must be denied write on execution.live_*: {sql}",
                    ):
                        with conn.transaction():
                            conn.execute(sql)

            # Verify apply_formal_sql.py _w4_grant_parity_failures enforces SELECT-only once tables exist
            with psycopg.connect(self.dsn) as admin_conn:
                with admin_conn.cursor() as cur:
                    self.assertEqual(afs._w4_grant_parity_failures(cur), [])
                    cur.execute("REVOKE SELECT ON TABLE execution.live_account_observations_v1 FROM sv_m1c_ops")
                    self.assertIn(
                        "w4_grant_missing:sv_m1c_ops:execution.live_account_observations_v1:SELECT",
                        afs._w4_grant_parity_failures(cur),
                    )
                    cur.execute("GRANT SELECT ON TABLE execution.live_account_observations_v1 TO sv_m1c_ops")
                    cur.execute("GRANT INSERT ON TABLE execution.live_submission_control_v1 TO sv_m1c_ops")
                    self.assertIn(
                        "w4_grant_unexpected:sv_m1c_ops:execution.live_submission_control_v1:INSERT",
                        afs._w4_grant_parity_failures(cur),
                    )
                admin_conn.rollback()
        finally:
            with psycopg.connect(self.dsn) as admin_conn:
                admin_conn.execute("DROP TABLE IF EXISTS execution.live_account_observations_v1")
                admin_conn.execute("DROP TABLE IF EXISTS execution.live_submission_control_v1")
                admin_conn.execute(self.grants_sql)
                admin_conn.commit()


if __name__ == "__main__":
    unittest.main()
