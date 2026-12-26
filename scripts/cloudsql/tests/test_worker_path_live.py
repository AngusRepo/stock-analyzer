#!/usr/bin/env python3
"""Live local PostgreSQL 16 + real esbuild bundle verification for Card #978 (r2).

Covers Claude CR r1 live-verification requirements:
  1. F3 (Real psycopg 3 + local PG16): Executes `apply_worker_role_login_and_grants`
     using real `conn.pgconn.encrypt_password(..., b"scram-sha-256")` against a real
     local PostgreSQL 16 database (`CLOUDSQL_TEST_PG_DSN`, fail-closed if unset),
     verifies `pg_roles` attributes, logs in as `sv_trade` with the password, verifies
     DML on granted `learning` schema + denial on `market` & DDL, and verifies S5
     `disable_worker_role_login` revokes `sv_trade` login.
  2. F4 (Real esbuild bundle, 0 deploys): Bundles `scripts/cloudsql/worker_path_probe/src/index.mjs`
     with real `esbuild` (`--bundle --format=esm --platform=node --conditions=workerd`)
     against locked `pg@8.23.1` and verifies exit 0 + non-empty ESM output.
"""
from __future__ import annotations

import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import unittest
import urllib.parse

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import apply_formal_sql as afs  # noqa: E402
import formal_pg_conn as fpc  # noqa: E402
import worker_path as wp  # noqa: E402


def _require_local_test_dsn() -> str:
    dsn = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        raise RuntimeError(
            "FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN is required for test_worker_path_live.py "
            "(e.g. local PostgreSQL 16 on 127.0.0.1:54329 with 'test' in dbname)."
        )
    fpc.assert_safe_local_test_dsn(dsn)
    return dsn


class TestWorkerPathLivePg16AndEsbuild(unittest.TestCase):
    def test_f3_s5_apply_worker_role_login_scram_and_disable_on_real_pg16(self) -> None:
        import psycopg  # type: ignore
        from psycopg import sql as pg_sql  # type: ignore

        base_dsn = _require_local_test_dsn()
        if "://" in base_dsn:
            u = urllib.parse.urlparse(base_dsn)
            host = u.hostname or "127.0.0.1"
            port = u.port or 5432
            admin_user = u.username or os.environ.get("USER") or "postgres"
            admin_pass = u.password
        else:
            kv = dict(p.split("=", 1) for p in base_dsn.split() if "=" in p)
            host = kv.get("host", "127.0.0.1")
            port = int(kv.get("port", "5432"))
            admin_user = kv.get("user") or os.environ.get("USER") or "postgres"
            admin_pass = kv.get("password")

        tmp_db = f"sv_worker_path_test_{secrets.token_hex(4)}"
        worker_pw = f"LiveTestPw978!{secrets.token_hex(12)}"
        roles_sql = (CLOUDSQL_DIR / "roles.sql").read_text(encoding="utf-8")

        with psycopg.connect(base_dsn, autocommit=True) as maint_conn:
            with maint_conn.cursor() as cur:
                cur.execute(
                    pg_sql.SQL(
                        "CREATE DATABASE {} WITH ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0"
                    ).format(pg_sql.Identifier(tmp_db))
                )

        try:
            with psycopg.connect(
                host=host,
                port=port,
                dbname=tmp_db,
                user=admin_user,
                password=admin_pass,
                autocommit=False,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute(roles_sql)
                    cur.execute(
                        """
                        CREATE SCHEMA sv_compat;
                        CREATE OR REPLACE FUNCTION sv_compat.sqlite_date(ts TEXT)
                        RETURNS TEXT LANGUAGE plpgsql IMMUTABLE STRICT AS $$
                        BEGIN
                          RETURN left(ts, 10);
                        END;
                        $$;
                        CREATE OR REPLACE FUNCTION sv_compat.sqlite_datetime(ts TEXT, modifier TEXT DEFAULT NULL)
                        RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
                        BEGIN
                          RETURN left(ts, 19);
                        END;
                        $$;
                        """
                    )
                    cur.execute("CREATE SCHEMA learning")
                    cur.execute("CREATE TABLE learning.probe_tbl (id serial PRIMARY KEY, note text)")
                    cur.execute("CREATE SCHEMA market")
                    cur.execute("CREATE TABLE market.secret_tbl (id serial PRIMARY KEY, note text)")
                    cur.execute("CREATE SCHEMA sv_mirror")
                conn.commit()

                vault = wp.SecretVault()
                res = wp.apply_worker_role_login_and_grants(
                    conn,
                    worker_role="sv_trade",
                    worker_password=worker_pw,
                    grant_schemas=("learning",),
                    vault=vault,
                )
                self.assertEqual(res["worker_role"], "sv_trade")
                self.assertTrue(res["rolcanlogin"])
                self.assertEqual(res["password_method"], "local_scram_sha_256")

                # Verify real SCRAM-SHA-256 login as `sv_trade` works on real PG16!
                with psycopg.connect(
                    host=host,
                    port=port,
                    dbname=tmp_db,
                    user="sv_trade",
                    password=worker_pw,
                    autocommit=True,
                ) as wconn:
                    with wconn.cursor() as wcur:
                        wcur.execute("SELECT current_user, 1")
                        self.assertEqual(wcur.fetchone(), ("sv_trade", 1))
                        # Allowed DML on `learning`
                        wcur.execute("INSERT INTO learning.probe_tbl (note) VALUES ('ok') RETURNING id")
                        self.assertEqual(wcur.fetchone()[0], 1)
                        # Denied SELECT on ungranted `market`
                        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                            wcur.execute("SELECT * FROM market.secret_tbl")
                        # Denied CREATE TABLE in `learning`
                        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                            wcur.execute("CREATE TABLE learning.evil (id int)")

                # R7 (F10) on REAL PG16:
                # 1. `apply_formal_sql.py readback` WITHOUT --worker-login-role FAILS on sv_trade rolcanlogin=True!
                pg_spec_tmp = fpc.PgConnSpec(
                    mode="dsn",
                    dsn=f"host={host} port={port} dbname={tmp_db} user={admin_user}"
                    + (f" password={admin_pass}" if admin_pass else ""),
                )
                with conn.cursor() as cur:
                    cur.execute("CREATE ROLE test_ctrl_sa LOGIN")
                    cur.execute("CREATE ROLE test_pipe_sa LOGIN")
                conn.commit()
                rb_strict, _ = afs.cmd_readback(
                    pg_spec_tmp,
                    controller_login_override="test_ctrl_sa",
                    pipeline_login_override="test_pipe_sa",
                )
                self.assertIn("role_attr_violation:sv_trade:rolcanlogin=True", rb_strict["failures"])

                # 2. `apply_formal_sql.py readback --worker-login-role sv_trade` ALLOWS sv_trade login,
                #    while still checking all other 3 roles remain NOLOGIN and connlimit matches!
                rb_allow, _ = afs.cmd_readback(
                    pg_spec_tmp,
                    controller_login_override="test_ctrl_sa",
                    pipeline_login_override="test_pipe_sa",
                    worker_login_role="sv_trade",
                )
                self.assertEqual(rb_allow["worker_login_role"], "sv_trade")
                self.assertNotIn("role_attr_violation:sv_trade:rolcanlogin=True", rb_allow["failures"])
                self.assertFalse(any(f.startswith("role_attr_violation:sv_trade") for f in rb_allow["failures"]))

                # 2b. Verify `--worker-login-role sv_trade` STILL catches another role (`sv_worker_bg`) having LOGIN
                #     AND still catches `sv_trade` having wrong CONNECTION LIMIT!
                with conn.cursor() as cur:
                    cur.execute("ALTER ROLE sv_worker_bg WITH LOGIN")
                    cur.execute("ALTER ROLE sv_trade CONNECTION LIMIT 99")
                conn.commit()
                try:
                    rb_drift, _ = afs.cmd_readback(
                        pg_spec_tmp,
                        controller_login_override="test_ctrl_sa",
                        pipeline_login_override="test_pipe_sa",
                        worker_login_role="sv_trade",
                    )
                    self.assertIn("role_attr_violation:sv_worker_bg:rolcanlogin=True", rb_drift["failures"])
                    self.assertIn("role_connlimit_mismatch:sv_trade:99!=25", rb_drift["failures"])
                finally:
                    with conn.cursor() as cur:
                        cur.execute("ALTER ROLE sv_worker_bg NOLOGIN")
                        cur.execute("ALTER ROLE sv_trade CONNECTION LIMIT 25")
                    conn.commit()

                # 3. `apply_formal_sql.py check/apply --reapply roles.sql` REFUSES while sv_trade has rolcanlogin=True!
                with self.assertRaises(afs.ApplySqlError) as ctx_reapply:
                    afs._execute_batch(
                        pg_spec_tmp,
                        repo_root=REPO_ROOT,
                        files=afs.resolve_target_files(repo_root=REPO_ROOT, explicit_files=["roles.sql"]),
                        commit=False,
                        git_info={"git_head": "0" * 40},
                        reapply_files=frozenset({"roles.sql"}),
                    )
                self.assertEqual(ctx_reapply.exception.exit_code, afs.EXIT_REFUSED)
                self.assertIn("sv_trade", str(ctx_reapply.exception))

                # S5: Disable worker login and verify `sv_trade` can no longer log in!
                dis = wp.disable_worker_role_login(conn, worker_role="sv_trade")
                self.assertFalse(dis["rolcanlogin"])
                with self.assertRaises(psycopg.OperationalError):
                    psycopg.connect(
                        host=host,
                        port=port,
                        dbname=tmp_db,
                        user="sv_trade",
                        password=worker_pw,
                        connect_timeout=5,
                    )
        finally:
            with psycopg.connect(base_dsn, autocommit=True) as maint_conn:
                with maint_conn.cursor() as cur:
                    cur.execute(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
                        (tmp_db,),
                    )
                    cur.execute(pg_sql.SQL("DROP DATABASE IF EXISTS {}").format(pg_sql.Identifier(tmp_db)))
                    cur.execute("ALTER ROLE sv_trade NOLOGIN")
                    cur.execute("DROP ROLE IF EXISTS test_ctrl_sa")
                    cur.execute("DROP ROLE IF EXISTS test_pipe_sa")

    def test_f4_real_esbuild_bundles_worker_path_probe_with_pg_zero_deploys(self) -> None:
        esbuild_candidates = [
            os.environ.get("ESBUILD_BIN", ""),
            str(REPO_ROOT / "worker" / "node_modules" / ".bin" / "esbuild"),
            shutil.which("esbuild") or "",
        ]
        esbuild_bin = next((c for c in esbuild_candidates if c and Path(c).is_file() and os.access(c, os.X_OK)), "")
        if not esbuild_bin:
            raise RuntimeError("FAIL-CLOSED: esbuild binary not found (set ESBUILD_BIN or install worker/node_modules)")

        probe_src_dir = CLOUDSQL_DIR / "worker_path_probe"
        wp.validate_probe_bundle_ready(probe_src_dir, require_node_modules=False)

        node_modules_src = os.environ.get("WORKER_PATH_PROBE_NODE_MODULES", "").strip()
        if not node_modules_src and (probe_src_dir / "node_modules" / "pg" / "package.json").is_file():
            node_modules_src = str(probe_src_dir / "node_modules")
        if not node_modules_src or not (Path(node_modules_src) / "pg" / "package.json").is_file():
            raise RuntimeError(
                "FAIL-CLOSED: pg@8.23.1 node_modules not found (run `npm ci --prefix scripts/cloudsql/worker_path_probe` "
                "or set WORKER_PATH_PROBE_NODE_MODULES)"
            )

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            shutil.copytree(probe_src_dir, td_path / "probe", ignore=shutil.ignore_patterns("node_modules"))
            os.symlink(node_modules_src, str(td_path / "probe" / "node_modules"))
            out_bundle = td_path / "bundle.mjs"
            proc = subprocess.run(
                [
                    esbuild_bin,
                    str(td_path / "probe" / "src" / "index.mjs"),
                    "--bundle",
                    "--format=esm",
                    "--platform=node",
                    "--conditions=workerd",
                    "--external:cloudflare:sockets",
                    "--external:node:*",
                    f"--outfile={out_bundle}",
                ],
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"esbuild failed:\n{proc.stderr}")
            self.assertTrue(out_bundle.is_file())
            bundle_size = out_bundle.stat().st_size
            self.assertGreater(bundle_size, 50_000, f"Unexpectedly small bundle ({bundle_size} bytes)")
            bundle_text = out_bundle.read_text(encoding="utf-8")
            self.assertIn("PROBE_AUTH_TOKEN", bundle_text)
            self.assertIn("SELECT 1 AS ok", bundle_text)


if __name__ == "__main__":
    unittest.main()
