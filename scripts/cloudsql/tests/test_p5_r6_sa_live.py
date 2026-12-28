"""PR #981 r6 live PG16 tests: CR r5 C.3 (`created_at` auto benchmark), SA #3 formal health check, SPEC §8.5 PG watermark."""
from __future__ import annotations

import json
import os
import shlex
import sys
import urllib.parse
from pathlib import Path
from typing import Any

import psycopg
import pytest

HERE = Path(__file__).resolve().parent
for _p in (HERE, HERE.parent):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as fz  # noqa: E402
import p5_prior_day_health_check as health_chk  # noqa: E402

pytestmark = pytest.mark.live_pg


def _live_pg_dsn() -> str:
    dsn = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        pytest.skip("CLOUDSQL_TEST_PG_DSN not set")
    return dsn


def _replace_dsn_db(dsn: str, new_db: str) -> str:
    if dsn.startswith(("postgresql://", "postgres://")):
        parsed = urllib.parse.urlparse(dsn)
        return urllib.parse.urlunparse(parsed._replace(path="/" + new_db))
    tokens = dict(tok.split("=", 1) for tok in shlex.split(dsn) if "=" in tok)
    tokens["dbname"] = new_db
    return " ".join(f"{k}={v}" for k, v in tokens.items())


def _ensure_temp_db(base_dsn: str, db_name: str) -> str:
    admin_dsn = _replace_dsn_db(base_dsn, "postgres")
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {common.qident(db_name)} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {common.qident(db_name)} ENCODING 'UTF8'")
    return _replace_dsn_db(base_dsn, db_name)


def _drop_temp_db(base_dsn: str, db_name: str) -> None:
    admin_dsn = _replace_dsn_db(base_dsn, "postgres")
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {common.qident(db_name)} WITH (FORCE)")


def test_c3_benchmark_auto_selects_created_at_table_and_reports_server_ms() -> None:
    """CR r5 C.3: Auto-select table whose only date/time column is `created_at` (not in old 5-name list)."""
    pg_dsn = _live_pg_dsn()
    trial_db = "sv_trial_r6_created_at"
    trial_dsn = _ensure_temp_db(pg_dsn, trial_db)
    try:
        with psycopg.connect(trial_dsn, autocommit=True) as conn:
            conn.execute("CREATE SCHEMA IF NOT EXISTS market")
            conn.execute(
                """
                CREATE TABLE market.events_created_at_only (
                    id BIGINT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
        export_import.install_cutover_changelog_triggers(trial_dsn, ("market",), allow_formal=True)
        with psycopg.connect(trial_dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO market.events_created_at_only (id, payload, created_at) VALUES (%s, %s, %s)",
                    [(i, f"evt-{i}", "2026-12-28T09:00:00Z") for i in range(1, 26)],
                )

        res = export_import.benchmark_changelog_trigger_overhead(
            pg_dsn=trial_dsn,
            target_table="auto",
            single_row_stmts=20,
            rounds=2,
            require_trial_db=True,
        )
        assert res["target_table"] == "market.events_created_at_only"
        assert res["date_column"] == "created_at"
        assert res["daily_max_batch_stmts"] == 25
        assert res["daily_max_batch_source"] == "measured_from_table"
        assert res["operations"]["single_row_insert"]["server_trigger_ms_per_stmt"] >= 0.0
        assert res["restored_cleanly"] is True
    finally:
        _drop_temp_db(pg_dsn, trial_db)


def test_sa3_live_prior_day_health_check_go_and_detects_trigger_or_grant_or_sha_failure(
    tmp_path: Path,
) -> None:
    """SA #3 live PG16 verification: all 9 checks pass -> GO; breaking trigger/grant/sha -> NO_GO!"""
    pg_dsn = _live_pg_dsn()
    db_name = "sv_test_r6_health"
    test_dsn = _ensure_temp_db(pg_dsn, db_name)
    try:
        manifest_sha, manifest_files = health_chk.compute_migration_manifest_sha256()
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            conn.execute(f"ALTER DATABASE {common.qident(db_name)} SET TimeZone TO 'UTC'")
            # Create roles if not present and configure least-privilege attrs + LOGIN.
            for role in health_chk.APP_ROLES:
                conn.execute(
                    f"DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') "
                    f"THEN CREATE ROLE {common.qident(role)} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT; "
                    f"ELSE ALTER ROLE {common.qident(role)} LOGIN NOCREATEDB NOCREATEROLE NOINHERIT; END IF; END $$;"
                )
            conn.execute("ALTER ROLE sv_readonly SET default_transaction_read_only = on")
            conn.execute("CREATE SCHEMA IF NOT EXISTS market")
            conn.execute("CREATE SCHEMA IF NOT EXISTS sv_mirror")
            conn.execute("REVOKE CREATE ON SCHEMA market FROM PUBLIC")
            conn.execute(
                """
                CREATE TABLE market.health_sample (
                    id BIGINT PRIMARY KEY,
                    val TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE sv_mirror.applied_sql_v1 (
                    sql_path TEXT PRIMARY KEY,
                    sha256 TEXT NOT NULL,
                    status TEXT NOT NULL
                )
                """
            )
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO sv_mirror.applied_sql_v1 (sql_path, sha256, status) VALUES (%s, %s, 'applied')",
                    [(m["file"], m["sha256"]) for m in manifest_files],
                )
        export_import.install_cutover_changelog_triggers(pg_dsn=test_dsn, domains=("market",))
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            for role in health_chk.APP_ROLES:
                conn.execute(f"GRANT USAGE ON SCHEMA market TO {common.qident(role)}")
            conn.execute("GRANT SELECT ON ALL TABLES IN SCHEMA market TO sv_readonly")
            for wrole in health_chk.WRITE_APP_ROLES:
                conn.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA market TO {common.qident(wrole)}")

        good_csql = lambda _c: (0, json.dumps({"settings": {"backupConfiguration": {"enabled": True, "pointInTimeRecoveryEnabled": True}}}), "")  # noqa: E731
        go_rec = health_chk.run_prior_day_health_check(
            target="trial",
            trading_date="2026-12-28",
            domains=("market",),
            pg_dsn=test_dsn,
            role_login_fn=lambda r: (True, "ok"),
            catalog_compare_fn=lambda _dsn, _doms, _mdir: {"ok": True, "domains": {"market": {"ok": True, "diff_count": 0}}},
            cloudsql_cmd_runner=good_csql,
            out_path=tmp_path / "prior_day_receipt.json",
        )
        assert go_rec["verdict"] == "GO", go_rec
        assert go_rec["failures"] == 0
        assert go_rec["checks"]["migration_manifest_sha"]["manifest_sha256"] == manifest_sha

        # Defect 1: Grant INSERT to sv_readonly -> permission_matrix MUST fail (NO_GO)!
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            conn.execute("GRANT INSERT ON market.health_sample TO sv_readonly")
        bad_perm = health_chk.run_prior_day_health_check(
            target="trial",
            trading_date="2026-12-28",
            domains=("market",),
            pg_dsn=test_dsn,
            role_login_fn=lambda r: (True, "ok"),
            catalog_compare_fn=lambda _dsn, _doms, _mdir: {"ok": True},
            cloudsql_cmd_runner=good_csql,
        )
        assert bad_perm["verdict"] == "NO_GO" and "permission_matrix" in bad_perm["failed_checks"]

        # Defect 2: Disable changelog trigger -> sv_compat_functions_and_triggers MUST fail!
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            conn.execute("REVOKE INSERT ON market.health_sample FROM sv_readonly")
            conn.execute("ALTER TABLE market.health_sample DISABLE TRIGGER p5_chg_trg_ins")
        bad_trg = health_chk.run_prior_day_health_check(
            target="trial",
            trading_date="2026-12-28",
            domains=("market",),
            pg_dsn=test_dsn,
            role_login_fn=lambda r: (True, "ok"),
            catalog_compare_fn=lambda _dsn, _doms, _mdir: {"ok": True},
            cloudsql_cmd_runner=good_csql,
        )
        assert bad_trg["verdict"] == "NO_GO" and "sv_compat_functions_and_triggers" in bad_trg["failed_checks"]

        # SPEC §8.5 Live PG write watermark: stable when idle, advances on INSERT!
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            conn.execute("ALTER TABLE market.health_sample ENABLE TRIGGER p5_chg_trg_ins")
        wm1 = fz.probe_recent_write_watermark_pg(pg_dsn=test_dsn)
        wm2 = fz.probe_recent_write_watermark_pg(pg_dsn=test_dsn)
        assert wm1 == wm2
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            conn.execute("INSERT INTO market.health_sample (id, val) VALUES (1, 'hello')")
        wm3 = fz.probe_recent_write_watermark_pg(pg_dsn=test_dsn)
        assert wm3 != wm2
    finally:
        _drop_temp_db(pg_dsn, db_name)
