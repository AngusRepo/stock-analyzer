"""Card #1053: Controller PG IAM login session hardening, grant-logins CONNECTION LIMIT,
and real PostgreSQL 16 verification.

Covers:
  1. Single-source parity between `pg_mirror.connect.ROLE_SESSION_SETTINGS["sv_controller"]`
     and `scripts/cloudsql/roles.sql` + `scripts/cloudsql/grants_stage1.sql`.
  2. `connect()` applies statement_timeout / lock_timeout / search_path in ONE round-trip
     ONLY when `SET ROLE` actually executes, and closes + raises
     `PgMirrorConnectError("session_settings_not_applied")` on any readback mismatch.
  3. `apply_formal_sql.py grant-logins` sets & reads back `CONNECTION LIMIT 20` on both
     login accounts, and exits with `EXIT_PLATFORM_DISALLOWED` (printing `平台不允許`,
     zero account names) if the platform forbids `ALTER ROLE`.
  4. Live PostgreSQL 16 tests (when `CLOUDSQL_TEST_PG_DSN` is set): real LOGIN role +
     `SET ROLE sv_controller` verifies all 3 settings take effect, slow query exceeds
     `statement_timeout` and is canceled (`57014`), `apply_flush` `SET LOCAL` shorter
     timeouts stay effective and revert on commit, and `cloudsql_formal_runbook.sh
     readback-db` catches unlimited login members while passing at `CONNECTION LIMIT 20`.
"""
from __future__ import annotations

import contextlib
import io
import os
import re
import secrets
import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

ML_CONTROLLER_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = ML_CONTROLLER_DIR.parent
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
from pg_mirror import apply as pg_apply  # noqa: E402
from pg_mirror import connect as pg_connect  # noqa: E402


# ── 1. Single-source SQL vs Python constant parity ───────────────────────────

def test_role_session_settings_match_roles_sql_and_grants_stage1_sql() -> None:
    roles_sql = (CLOUDSQL_DIR / "roles.sql").read_text(encoding="utf-8")
    grants_sql = (CLOUDSQL_DIR / "grants_stage1.sql").read_text(encoding="utf-8")

    m_st = re.search(
        r"ALTER\s+ROLE\s+sv_controller\s+SET\s+statement_timeout\s*=\s*'([^']+)'",
        roles_sql,
        re.IGNORECASE,
    )
    m_lt = re.search(
        r"ALTER\s+ROLE\s+sv_controller\s+SET\s+lock_timeout\s*=\s*'([^']+)'",
        roles_sql,
        re.IGNORECASE,
    )
    m_lim = re.search(
        r"ALTER\s+ROLE\s+sv_controller\b[^\n;]*CONNECTION\s+LIMIT\s+(\d+)",
        roles_sql,
        re.IGNORECASE,
    )
    m_sp = re.search(
        r"ALTER\s+ROLE\s+sv_controller\s+SET\s+search_path\s*=\s*([^;]+);",
        grants_sql,
        re.IGNORECASE,
    )

    assert m_st is not None, "sv_controller statement_timeout missing in roles.sql"
    assert m_lt is not None, "sv_controller lock_timeout missing in roles.sql"
    assert m_lim is not None, "sv_controller CONNECTION LIMIT missing in roles.sql"
    assert m_sp is not None, "sv_controller search_path missing in grants_stage1.sql"

    cfg = pg_connect.ROLE_SESSION_SETTINGS["sv_controller"]
    assert cfg["statement_timeout"] == m_st.group(1).strip()
    assert cfg["lock_timeout"] == m_lt.group(1).strip()
    assert pg_connect._normalize_search_path(cfg["search_path"]) == pg_connect._normalize_search_path(m_sp.group(1))
    assert afs.CONTROLLER_LOGIN_CONNECTION_LIMIT == int(m_lim.group(1))


# ── 2. connect() single round-trip, SET ROLE guard, and fail-closed readback ─

_DEFAULT_REPLY = object()


class _StubCursor:
    def __init__(self, conn: "_StubConn") -> None:
        self._conn = conn
        self._next: Any = None

    def __enter__(self) -> "_StubCursor":
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self._conn.executed.append((sql, tuple(params) if params is not None else ()))
        self._next = None
        if sql == "SELECT current_user":
            self._next = (self._conn.current_user,)
        elif sql.startswith("SET ROLE "):
            self._conn.current_user = sql.split("SET ROLE ", 1)[1].strip().strip('"')
        elif "set_config(" in sql:
            if self._conn.set_config_reply is not _DEFAULT_REPLY:
                self._next = self._conn.set_config_reply
            else:
                self._next = ("2min", "10s", "learning, sv_mirror")

    def fetchone(self) -> Any:
        return self._next


class _StubConn:
    def __init__(self, *, current_user: str, set_config_reply: Any = _DEFAULT_REPLY) -> None:
        self.current_user = current_user
        self.set_config_reply = set_config_reply
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.committed = False
        self.closed = False

    def cursor(self) -> _StubCursor:
        return _StubCursor(self)

    def commit(self) -> None:
        self.committed = True

    def close(self) -> None:
        self.closed = True


def _iam_env() -> dict[str, str]:
    return {
        "PG_CONNECT_MODE": "unix_socket",
        "PG_AUTH_MODE": "iam",
        "CLOUD_SQL_CONNECTION_NAME": "proj:asia-east1:inst",
        "PG_IAM_USER_PREFIX": "stockvision-ml-controller",
        "GCP_PROJECT_ID": "proj",
        "PG_DBNAME": "stockvision",
    }


def test_connect_applies_session_settings_in_one_round_trip_after_set_role() -> None:
    conn = _StubConn(current_user="stockvision-ml-controller@proj.iam")
    out = pg_connect.connect(
        env=_iam_env(),
        token_provider=lambda: "tok",
        psycopg_connect=lambda **_kw: conn,
    )
    assert out is conn
    assert conn.committed is True
    assert conn.closed is False
    sqls = [sql for sql, _ in conn.executed]
    assert len(sqls) == 3
    assert sqls[0] == "SELECT current_user"
    assert sqls[1] == 'SET ROLE "sv_controller"'
    assert "set_config('statement_timeout'" in sqls[2]
    assert "set_config('lock_timeout'" in sqls[2]
    assert "set_config('search_path'" in sqls[2]


def test_connect_skips_session_settings_when_set_role_not_executed(tmp_path: Path) -> None:
    # Case A: already connected as sv_controller -> SET ROLE does not run -> no set_config call
    conn_same = _StubConn(current_user="sv_controller")
    pg_connect.connect(
        env=_iam_env(),
        token_provider=lambda: "tok",
        psycopg_connect=lambda **_kw: conn_same,
    )
    assert [sql for sql, _ in conn_same.executed] == ["SELECT current_user"]

    # Case B: password_file mode (set_role is None) -> no SET ROLE, no set_config call
    pw_file = tmp_path / "pg_pw"
    pw_file.write_text("secret\n", encoding="utf-8")
    conn_pw = _StubConn(current_user="sv_controller")
    pg_connect.connect(
        env={
            "PG_CONNECT_MODE": "unix_socket",
            "PG_AUTH_MODE": "password_file",
            "CLOUD_SQL_CONNECTION_NAME": "proj:asia-east1:inst",
            "PG_PASSWORD_FILE": str(pw_file),
        },
        psycopg_connect=lambda **_kw: conn_pw,
    )
    assert conn_pw.executed == []


@pytest.mark.parametrize(
    "bad_reply",
    [
        ("0", "10s", "learning, sv_mirror"),
        ("2min", "0", "learning, sv_mirror"),
        ("2min", "10s", '"$user", public'),
        ("60s", "10s", "learning, sv_mirror"),
        None,
        ("2min", "10s"),
    ],
)
def test_connect_closes_and_raises_session_settings_not_applied_on_mismatch(bad_reply: Any) -> None:
    conn = _StubConn(current_user="stockvision-ml-controller@proj.iam", set_config_reply=bad_reply)
    with pytest.raises(pg_connect.PgMirrorConnectError) as exc_info:
        pg_connect.connect(
            env=_iam_env(),
            token_provider=lambda: "tok",
            psycopg_connect=lambda **_kw: conn,
        )
    assert exc_info.value.error_class == "session_settings_not_applied"
    assert conn.closed is True
    assert conn.committed is False


# ── 3. apply_formal_sql.py grant-logins: allowed vs platform disallowed ──────

class _FakeGrantConn:
    def __init__(self, *, disallow_alter: bool = False, readback_limit: int = 20) -> None:
        self.disallow_alter = disallow_alter
        self.readback_limit = readback_limit
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.committed = False
        self.rolled_back = False
        self.closed = False
        self.limits: dict[str, int] = {}

    def cursor(self) -> "_FakeGrantCursor":
        return _FakeGrantCursor(self)

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


class _PlatformDeniedError(Exception):
    sqlstate = "42501"


class _FakeGrantCursor:
    def __init__(self, conn: _FakeGrantConn) -> None:
        self._conn = conn
        self._next: Any = None

    def __enter__(self) -> "_FakeGrantCursor":
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self._conn.executed.append((sql, tuple(params) if params is not None else ()))
        self._next = None
        if "SELECT 1 FROM pg_roles WHERE rolname = 'sv_controller'" in sql:
            self._next = (1,)
        elif "SELECT rolcanlogin FROM pg_roles" in sql:
            self._next = (True,)
        elif sql.startswith("ALTER ROLE ") and "CONNECTION LIMIT" in sql:
            if self._conn.disallow_alter:
                raise _PlatformDeniedError("ERROR: permission denied to alter role stockvision-ml-controller@fake.iam")
            role = sql.split('"', 2)[1]
            self._conn.limits[role] = self._conn.readback_limit
        elif "SELECT pg_has_role(" in sql:
            self._next = (True,)
        elif "SELECT rolconnlimit FROM pg_roles" in sql:
            role = str(params[0])
            self._next = (self._conn.limits.get(role, self._conn.readback_limit),)

    def fetchone(self) -> Any:
        return self._next


def test_grant_logins_sets_connection_limit_20_and_handles_platform_disallowed() -> None:
    ctrl_sa = "stockvision-ml-controller@canary-proj-1053.iam"
    pipe_sa = "stockvision-pipeline@canary-proj-1053.iam"

    # Case A: allowed -> ALTER ROLE ... CONNECTION LIMIT 20 + readback PASS, zero SA leak
    ok_conn = _FakeGrantConn(disallow_alter=False, readback_limit=20)
    spec = fpc.PgConnSpec(mode="dsn", dsn="host=127.0.0.1 dbname=sv_test")
    with mock.patch.object(fpc.PgConnSpec, "open_connection", return_value=ok_conn):
        res, _ = afs.cmd_grant_logins(
            spec,
            execute=True,
            controller_login_override=ctrl_sa,
            pipeline_login_override=pipe_sa,
        )
    assert res["status"] == "GRANT_LOGINS_OK"
    assert res["connection_limit"] == 20
    assert ok_conn.committed is True
    assert ok_conn.limits[ctrl_sa] == 20
    assert ok_conn.limits[pipe_sa] == 20
    assert ctrl_sa not in str(res) and pipe_sa not in str(res)

    # Case B: platform disallows ALTER ROLE -> prints "平台不允許", exits EXIT_PLATFORM_DISALLOWED (6), zero SA leak
    deny_conn = _FakeGrantConn(disallow_alter=True)
    so, se = io.StringIO(), io.StringIO()
    with mock.patch.dict(os.environ, {"CLOUDSQL_TEST_PG_DSN": "host=127.0.0.1 dbname=sv_test"}, clear=False), \
            mock.patch.object(fpc.PgConnSpec, "open_connection", return_value=deny_conn), \
            contextlib.redirect_stdout(so), contextlib.redirect_stderr(se):
        rc = afs.main(
            [
                "grant-logins",
                "--execute",
                "--controller-login",
                ctrl_sa,
                "--pipeline-login",
                pipe_sa,
            ]
        )
    combined = so.getvalue() + se.getvalue()
    assert rc == afs.EXIT_PLATFORM_DISALLOWED
    assert rc != 0
    assert "平台不允許" in combined
    assert ctrl_sa not in combined
    assert pipe_sa not in combined
    assert deny_conn.committed is True  # GRANTs were committed before the refused ALTER ROLE
    assert deny_conn.limits == {}
    assert deny_conn.rolled_back is True


# ── 4. Live PostgreSQL 16 Verification ───────────────────────────────────────

def test_live_pg16_set_role_session_settings_timeout_enforcement_apply_flush_and_runbook() -> None:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        pytest.skip("Set CLOUDSQL_TEST_PG_DSN to run live PostgreSQL 16 verification")

    import psycopg  # type: ignore[import-not-found]
    from psycopg import sql as pg_sql  # type: ignore[import-not-found]

    fpc.assert_safe_local_test_dsn(dsn)
    tmp_db = f"sv_card1053_test_{secrets.token_hex(4)}"
    login_role = f"sv_iam_login_{secrets.token_hex(4)}"
    login_pw = f"TestPw1053!{secrets.token_hex(8)}"
    roles_sql = (CLOUDSQL_DIR / "roles.sql").read_text(encoding="utf-8")
    runbook = CLOUDSQL_DIR / "cloudsql_formal_runbook.sh"

    with psycopg.connect(dsn, autocommit=True) as admin:
        info = admin.info
        host = info.host or "127.0.0.1"
        port = info.port or 5432
        admin_user = info.user
        admin_pass = info.password
        with admin.cursor() as cur:
            cur.execute(
                pg_sql.SQL(
                    "CREATE DATABASE {} WITH ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0"
                ).format(pg_sql.Identifier(tmp_db))
            )
            cur.execute(pg_sql.SQL("ALTER DATABASE {} SET timezone = 'UTC'").format(pg_sql.Identifier(tmp_db)))
            cur.execute(roles_sql)
            cur.execute(
                pg_sql.SQL("CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD {}").format(
                    pg_sql.Identifier(login_role),
                    pg_sql.Literal(login_pw),
                )
            )
            cur.execute(pg_sql.SQL("GRANT sv_controller TO {}").format(pg_sql.Identifier(login_role)))

    db_admin_dsn = f"host={host} port={port} user={admin_user} dbname={tmp_db}"
    if admin_pass:
        db_admin_dsn += f" password={admin_pass}"

    try:
        with psycopg.connect(db_admin_dsn, autocommit=True) as db_admin:
            with db_admin.cursor() as cur:
                cur.execute("CREATE SCHEMA learning;")
                cur.execute((CLOUDSQL_DIR / "pg_mirror_schema.sql").read_text(encoding="utf-8"))
                cur.execute("GRANT USAGE ON SCHEMA learning, sv_mirror TO sv_controller")
                cur.execute("ALTER ROLE sv_controller SET search_path = learning, sv_mirror")
                cur.execute("CREATE TABLE learning.card1053_probe (id INTEGER PRIMARY KEY, val TEXT)")
                cur.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA learning, sv_mirror TO sv_controller")

        # 4a. Real connect() as regular LOGIN role + SET ROLE sv_controller -> all 3 settings active!
        conn = pg_connect.connect(
            env={
                "PG_CONNECT_MODE": "unix_socket",
                "PG_AUTH_MODE": "iam",
                "PG_UNIX_SOCKET_DIR": host,
                "PG_PORT": str(port),
                "PG_DBNAME": tmp_db,
                "PG_IAM_DB_USER": login_role,
                "PG_SET_ROLE": "sv_controller",
            },
            token_provider=lambda: login_pw,
        )
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT current_user, current_setting('statement_timeout'), current_setting('lock_timeout'), current_setting('search_path')")
                cur_user, st, lt, sp = cur.fetchone()
            assert cur_user == "sv_controller"
            assert pg_connect._parse_pg_duration_ms(st) == 120_000
            assert pg_connect._parse_pg_duration_ms(lt) == 10_000
            assert pg_connect._normalize_search_path(sp) == ("learning", "sv_mirror")

            # 4b. Exceeding statement_timeout actually aborts the query (SQLSTATE 57014)
            with conn.cursor() as cur:
                pg_connect.apply_role_session_settings(
                    cur,
                    "sv_controller",
                    settings_override={
                        "statement_timeout": "50ms",
                        "lock_timeout": "10s",
                        "search_path": "learning, sv_mirror",
                    },
                )
            conn.commit()
            with pytest.raises(psycopg.errors.QueryCanceled) as q_exc:
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_sleep(1)")
            assert q_exc.value.sqlstate == "57014"
            conn.rollback()

            # Restore 120s session timeout, then verify SET LOCAL inside apply_flush tx overrides to 10s/2s and reverts!
            with conn.cursor() as cur:
                pg_connect.apply_role_session_settings(cur, "sv_controller")
            conn.commit()

            with conn.cursor() as cur:
                cur.execute("SET LOCAL statement_timeout = '10s'")
                cur.execute("SET LOCAL lock_timeout = '2s'")
                cur.execute("SELECT current_setting('statement_timeout'), current_setting('lock_timeout')")
                local_st, local_lt = cur.fetchone()
            assert pg_connect._parse_pg_duration_ms(local_st) == 10_000
            assert pg_connect._parse_pg_duration_ms(local_lt) == 2_000
            conn.commit()
            with conn.cursor() as cur:
                cur.execute("SELECT current_setting('statement_timeout'), current_setting('lock_timeout')")
                after_st, after_lt = cur.fetchone()
            assert pg_connect._parse_pg_duration_ms(after_st) == 120_000
            assert pg_connect._parse_pg_duration_ms(after_lt) == 10_000
        finally:
            conn.close()

        # 4c. Real apply_flush runs cleanly through the hardened connection!
        def _conn_factory() -> Any:
            return pg_connect.connect(
                env={
                    "PG_CONNECT_MODE": "unix_socket",
                    "PG_AUTH_MODE": "iam",
                    "PG_UNIX_SOCKET_DIR": host,
                    "PG_PORT": str(port),
                    "PG_DBNAME": tmp_db,
                    "PG_IAM_DB_USER": login_role,
                    "PG_SET_ROLE": "sv_controller",
                },
                token_provider=lambda: login_pw,
            )

        flush_res = pg_apply.apply_flush(
            {
                "flush_id": f"flush-1053-{secrets.token_hex(4)}",
                "source": "test",
                "entries": [
                    {
                        "seq": 1,
                        "sql": "INSERT INTO card1053_probe (id, val) VALUES (?, ?)",
                        "params": [1, "ok"],
                        "d1_meta": {"changes": 1},
                    }
                ],
            },
            conn_factory=_conn_factory,
            translator=lambda _sql, params, d1_meta=None: pg_apply.TranslationResult(
                supported=True,
                statements=(("INSERT INTO learning.card1053_probe (id, val) VALUES ($1, $2)", tuple(params)),),
                tables=("card1053_probe",),
            ),
            write_outbox_on_failure=False,
        )
        assert flush_res.status == "applied"

        # 4d. cloudsql_formal_runbook.sh readback-db FAILS when login_role has unlimited (-1) conn limit,
        #     and PASSES after ALTER ROLE ... CONNECTION LIMIT 20 (zero account name printed!)
        rb_env = {
            **os.environ,
            "CONFIRM_RUN": "1",
            "CLOUDSQL_FORMAL_DB": tmp_db,
            "PG_ADMIN_DSN": db_admin_dsn,
            "PG_VENV_PY": sys.executable,
            "REQUIRE_CONTROLLER_LOGINS": "1",
        }
        p_fail = subprocess.run([str(runbook), "readback-db"], env=rb_env, capture_output=True, text=True)
        assert p_fail.returncode != 0
        assert "rolconnlimit=-1 != 20" in p_fail.stderr
        assert login_role not in (p_fail.stdout + p_fail.stderr)

        with psycopg.connect(db_admin_dsn, autocommit=True) as db_admin:
            with db_admin.cursor() as cur:
                cur.execute(
                    pg_sql.SQL("ALTER ROLE {} CONNECTION LIMIT 20").format(pg_sql.Identifier(login_role))
                )
        p_pass = subprocess.run([str(runbook), "readback-db"], env=rb_env, capture_output=True, text=True)
        assert p_pass.returncode == 0, f"stdout={p_pass.stdout}\nstderr={p_pass.stderr}"
        assert "controller_login_connlimit_readback=PASS (checked=1, limit=20)" in p_pass.stdout
        assert login_role not in (p_pass.stdout + p_pass.stderr)
    finally:
        with psycopg.connect(dsn, autocommit=True) as admin:
            with admin.cursor() as cur:
                cur.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                    (tmp_db,),
                )
                cur.execute(pg_sql.SQL("DROP DATABASE IF EXISTS {}").format(pg_sql.Identifier(tmp_db)))
                cur.execute(pg_sql.SQL("DROP ROLE IF EXISTS {}").format(pg_sql.Identifier(login_role)))
