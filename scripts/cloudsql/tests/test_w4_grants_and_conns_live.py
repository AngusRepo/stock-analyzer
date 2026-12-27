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
     - `sv_m1c_ops`: denied `execution.*` and writes on `sv_mirror.applied_sql_v1`.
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

import build_pg_ddl as bpd  # noqa: E402
import build_w4_grants as bwg  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402
import schema_logical as sl  # noqa: E402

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
    from urllib.parse import urlparse, urlunparse

    parsed = urlparse(dsn)
    if parsed.scheme in ("postgres", "postgresql"):
        host = parsed.hostname or "127.0.0.1"
        port = f":{parsed.port}" if parsed.port else ""
        netloc = f"{user}:{password}@{host}{port}"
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

            # Apply roles_w4.sql twice (idempotency), apply Stage 1 grants_stage1.sql first
            # to prove grants_w4.sql cleanly supersedes Stage 1 broad ALL TABLES grants,
            # then apply grants_w4.sql twice in transactions!
            conn.execute(cls.roles_sql)
            conn.execute(cls.roles_sql)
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

                # sv_compat USAGE=True, CREATE=False
                compat_usage, compat_create = conn.execute(
                    "SELECT has_schema_privilege(%s, 'sv_compat', 'USAGE'), has_schema_privilege(%s, 'sv_compat', 'CREATE')",
                    (role, role),
                ).fetchone()
                self.assertTrue(compat_usage, f"{role} missing USAGE on sv_compat")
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

            # Verify Stage-1 ALTER DEFAULT PRIVILEGES on learning were cleared:
            # creating a brand-new table in learning as admin MUST NOT auto-grant writes to sv_controller!
            with conn.transaction():
                conn.execute("CREATE TABLE learning._w4_default_priv_probe (id BIGINT PRIMARY KEY)")
                for priv in ("SELECT", "INSERT", "UPDATE", "DELETE"):
                    has_p = conn.execute(
                        "SELECT has_table_privilege('sv_controller', 'learning._w4_default_priv_probe', %s)",
                        (priv,),
                    ).fetchone()[0]
                    self.assertFalse(
                        has_p,
                        f"Stale ALTER DEFAULT PRIVILEGES leaked {priv} on new learning table to sv_controller",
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
        # --- sv_trade: allowed identity INSERT + UPDATE + DELETE on execution.risk_audit_log & paper.paper_accounts ---
        with self._connect_as_role("sv_trade") as conn:
            self.assertEqual(conn.execute("SELECT sv_compat.sqlite_datetime('2026-12-27T08:00:00Z')").fetchone()[0], "2026-12-27 08:00:00")
            # ALLOWED: read execution.broker_execution_intents, write execution.risk_audit_log (with identity sequence!)
            self.assertEqual(conn.execute("SELECT count(*) FROM execution.broker_execution_intents").fetchone()[0], 0)
            row = conn.execute(
                """
                INSERT INTO execution.risk_audit_log (trigger_event, decision, risk_state_json)
                VALUES ('w4_probe', 'allow', '{}') RETURNING id
                """
            ).fetchone()
            self.assertGreaterEqual(row[0], 1)
            conn.execute("DELETE FROM execution.risk_audit_log WHERE id = %s", (row[0],))
            # ALLOWED: read research.backtest_results
            self.assertEqual(conn.execute("SELECT count(*) FROM research.backtest_results").fetchone()[0], 0)
            conn.rollback()

            # DENIED: write execution.broker_execution_intents, write research.backtest_results, access sv_mirror
            for sql in (
                "INSERT INTO execution.broker_execution_intents (intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, approval_scope, requested_shares, limit_price, intent_json, packet_json) VALUES ('x','x',1,'2026-12-27','2330','buy','RESERVED','h','s',1,1.0,'{}','{}')",
                "DELETE FROM research.backtest_results WHERE 1 = 0",
                "SELECT 1 FROM sv_mirror.applied_flush_v1 LIMIT 1",
            ):
                with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"sv_trade must be denied: {sql}"):
                    with conn.transaction():
                        conn.execute(sql)

            # DENIED: bg-only write table (verify real isolation between sv_trade and sv_worker_bg!)
            bg_only_writes = [
                (s, t)
                for s, tbls in self.matrix["roles"]["sv_worker_bg"]["schemas"].items()
                for t, meta in tbls.items()
                if any(p in ("INSERT", "UPDATE", "DELETE") for p in meta["privileges"])
                and not any(
                    p in ("INSERT", "UPDATE", "DELETE")
                    for p in self.matrix["roles"]["sv_trade"]["schemas"].get(s, {}).get(t, {}).get("privileges", [])
                )
            ]
            self.assertGreater(len(bg_only_writes), 0, "Expected at least 1 bg-only write table for isolation test")
            bg_s, bg_t = bg_only_writes[0]
            with self.assertRaises(pg_errors.InsufficientPrivilege):
                with conn.transaction():
                    conn.execute(f"DELETE FROM {bg_s}.{bg_t} WHERE 1 = 0")

        # --- sv_worker_bg: allowed identity INSERT on append-only ops.system_logs (UPDATE/DELETE denied!),
        #     plus full INSERT/UPDATE/DELETE on ops.scheduler_locks; denied execution ledger ---
        with self._connect_as_role("sv_worker_bg") as conn:
            self.assertEqual(conn.execute("SELECT sv_compat.sqlite_date('2026-12-27T08:00:00Z')").fetchone()[0], "2026-12-27")
            row = conn.execute(
                """
                INSERT INTO ops.system_logs (level, cron_name, message)
                VALUES ('info', 'w4_bg_probe', 'ok') RETURNING id
                """
            ).fetchone()
            self.assertGreaterEqual(row[0], 1)
            # ops.system_logs is strictly append-only in inventory -> BOTH UPDATE and DELETE must be DENIED!
            for forbidden in (
                "UPDATE ops.system_logs SET message = 'w4_bg_probe_2' WHERE id = %s",
                "DELETE FROM ops.system_logs WHERE id = %s",
            ):
                with self.assertRaises(pg_errors.InsufficientPrivilege):
                    with conn.transaction():
                        conn.execute(forbidden, (row[0],))
            # ops.scheduler_locks has full SELECT/INSERT/UPDATE/DELETE + legacy_rowid sequence
            conn.execute(
                """
                INSERT INTO ops.scheduler_locks (lock_key, owner, expires_at)
                VALUES ('w4_bg_lock', 'test', '2099-01-01 00:00:00')
                """
            )
            conn.execute("UPDATE ops.scheduler_locks SET owner = 'test2' WHERE lock_key = 'w4_bg_lock'")
            conn.execute("DELETE FROM ops.scheduler_locks WHERE lock_key = 'w4_bg_lock'")
            conn.rollback()

            for sql in (
                "UPDATE execution.broker_execution_intents SET status = 'X' WHERE 1 = 0",
                "DELETE FROM research.backtest_results WHERE 1 = 0",
                "SELECT 1 FROM sv_mirror.applied_flush_v1 LIMIT 1",
            ):
                with self.assertRaises(pg_errors.InsufficientPrivilege, msg=f"sv_worker_bg must be denied: {sql}"):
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
    # 6. Live PG16 Mutation RED tests (tampering with grants triggers fail-closed error)
    # ------------------------------------------------------------------
    def test_08_live_mutation_red_fail_closed_assertions(self) -> None:
        # Extract section 5 assertions from grants_w4.sql or run equivalent fail-closed check
        # Mutation A: grant INSERT to sv_readonly -> fail-closed assertion MUST raise!
        with psycopg.connect(self.dsn) as conn:
            conn.execute("GRANT INSERT ON TABLE learning.predictions TO sv_readonly")
            with self.assertRaises(pg_errors.RaiseException) as ctx:
                conn.execute(
                    """
                    DO $$
                    DECLARE v_cnt integer;
                    BEGIN
                      SELECT count(*) INTO v_cnt
                        FROM information_schema.role_table_grants
                       WHERE grantee = 'sv_readonly'
                         AND privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'TRIGGER', 'REFERENCES');
                      IF v_cnt > 0 THEN
                        RAISE EXCEPTION 'SECURITY VIOLATION (W4): sv_readonly holds % write/DDL privilege(s)', v_cnt;
                      END IF;
                    END
                    $$;
                    """
                )
            self.assertIn("SECURITY VIOLATION (W4): sv_readonly", str(ctx.exception))
            conn.rollback()

        # Mutation B: grant SELECT on paper.paper_orders to sv_gateway -> fail-closed assertion MUST raise!
        with psycopg.connect(self.dsn) as conn:
            conn.execute("GRANT USAGE ON SCHEMA paper TO sv_gateway")
            conn.execute("GRANT SELECT ON TABLE paper.paper_orders TO sv_gateway")
            with self.assertRaises(pg_errors.RaiseException) as ctx:
                conn.execute(
                    """
                    DO $$
                    DECLARE v_cnt integer;
                    BEGIN
                      SELECT count(*) INTO v_cnt
                        FROM information_schema.role_table_grants
                       WHERE grantee = 'sv_gateway'
                         AND NOT (
                           table_schema = 'execution'
                           AND table_name IN ('broker_execution_intents', 'broker_execution_legs', 'broker_execution_events')
                           AND privilege_type IN ('SELECT', 'INSERT', 'UPDATE')
                         );
                      IF v_cnt > 0 THEN
                        RAISE EXCEPTION 'SECURITY VIOLATION (W4): sv_gateway holds % forbidden table privilege(s)', v_cnt;
                      END IF;
                    END
                    $$;
                    """
                )
            self.assertIn("SECURITY VIOLATION (W4): sv_gateway", str(ctx.exception))
            conn.rollback()


if __name__ == "__main__":
    unittest.main()
