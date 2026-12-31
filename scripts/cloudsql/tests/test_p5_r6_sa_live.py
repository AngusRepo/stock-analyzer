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

import build_pg_ddl as ddl_builder  # noqa: E402
import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as fz  # noqa: E402
import p5_prior_day_health_check as health_chk  # noqa: E402
import schema_logical  # noqa: E402
import translate_triggers  # noqa: E402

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


def _formal_like_db(dsn: str, db_name: str, tmp_path: Path) -> tuple[Path, Path]:
    """The execution domain as the cutover leaves it: DDL, changelog triggers, ledger, W4 roles and grants."""
    logical = schema_logical.extract_logical_from_repo("execution")
    manifest_dir = tmp_path / "logical_fresh"
    manifest_dir.mkdir()
    (manifest_dir / "execution.json").write_text(json.dumps(logical), encoding="utf-8")
    bundle = ddl_builder.build_domain_ddl_bundle(logical)
    if logical.get("triggers"):
        bundle["40_triggers.sql"] = translate_triggers.translate_domain_triggers(logical)["sql"]
    _, files = health_chk.compute_migration_manifest_sha256()
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"ALTER DATABASE {common.qident(db_name)} SET TimeZone TO 'UTC'")
        for role in health_chk.APP_ROLES:
            conn.execute(
                f"DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') "
                f"THEN CREATE ROLE {role} NOINHERIT; END IF; END $$;"
            )
            conn.execute(f"ALTER ROLE {role} {'NOLOGIN' if role in (*health_chk.DORMANT_ROLES, 'sv_trade') else 'LOGIN'}")
        # As on Cloud SQL: sv_trade is reached through its own login, and the admin is a member of every role.
        for role, attrs, groups in (("r6_trade_login", "", "sv_trade"), ("r6_admin", "CREATEROLE", ", ".join(health_chk.APP_ROLES))):
            conn.execute(f"DROP ROLE IF EXISTS {role}")
            conn.execute(f"CREATE ROLE {role} LOGIN NOINHERIT {attrs}")
            conn.execute(f"GRANT {groups} TO {role} WITH ADMIN OPTION")
        conn.execute("ALTER ROLE sv_readonly SET default_transaction_read_only = on")
        conn.execute((health_chk.MIGRATIONS_DIR / "sv_compat/0001_fix_sqlite_datetime_and_date_precision.sql").read_text())
        for name in sorted(bundle):
            conn.execute(bundle[name])
        conn.execute("CREATE SCHEMA IF NOT EXISTS sv_mirror")
        conn.execute("CREATE TABLE sv_mirror.applied_sql_v1 (filename TEXT PRIMARY KEY, sha256 TEXT NOT NULL, status TEXT NOT NULL)")
        with conn.cursor() as cur:
            # 0005 never gets a ledger row: p5_export_import installs it.
            cur.executemany(
                "INSERT INTO sv_mirror.applied_sql_v1 VALUES (%s, %s, 'applied')",
                [(f"pg_migrations/{m['file']}", m["sha256"]) for m in files if m["file"] not in health_chk.MIGRATIONS_WITHOUT_LEDGER_ROW],
            )
    export_import.install_cutover_changelog_triggers(pg_dsn=dsn, domains=("execution",))
    roles: dict[str, Any] = {}
    with psycopg.connect(dsn, autocommit=True) as conn:
        tables = [r[0] for r in conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'execution'").fetchall()]
        for role, privs in (("sv_trade", ["SELECT"]), ("sv_controller", ["SELECT"]), ("sv_readonly", ["SELECT"]), ("sv_gateway", ["SELECT", "INSERT", "UPDATE"])):
            roles[role] = {"allowed_schemas": ["execution"], "schemas": {"execution": {tbl: {"privileges": privs} for tbl in tables}}}
            conn.execute(f"GRANT USAGE ON SCHEMA execution TO {role}")
            conn.execute(f"GRANT {', '.join(privs)} ON ALL TABLES IN SCHEMA execution TO {role}")
    roles["sv_worker_bg"] = {"allowed_schemas": [], "schemas": {}}
    matrix = tmp_path / "w4_role_grants_matrix.json"
    matrix.write_text(json.dumps({"roles": roles}), encoding="utf-8")
    return manifest_dir, matrix


GOOD_BACKUP = lambda _c: (0, json.dumps({"settings": {"backupConfiguration": {"enabled": True, "pointInTimeRecoveryEnabled": True}}}), "")  # noqa: E731


def test_sa3_live_health_check_runs_every_real_check(tmp_path: Path) -> None:
    """No check is replaced by a fake: real catalog compare, real logins, real grants."""
    pg_dsn = _live_pg_dsn()
    db_name = "sv_test_r6_health"
    admin = _replace_dsn_db(pg_dsn, "postgres")
    _drop_temp_db(pg_dsn, db_name)
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f"CREATE DATABASE {db_name} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'")
    dsn = _replace_dsn_db(pg_dsn, db_name)
    try:
        manifest_dir, matrix = _formal_like_db(dsn, db_name, tmp_path)
        base = dict(tok.split("=", 1) for tok in shlex.split(dsn))
        role_dsns = {
            r: " ".join(f"{k}={v}" for k, v in {**base, "user": "r6_trade_login" if r == "sv_trade" else r}.items())
            for r in health_chk.LOGIN_GROUPS
        }

        def check() -> dict[str, Any]:
            return health_chk.run_prior_day_health_check(
                target="trial",
                trading_date="2026-12-28",
                domains=("execution",),
                pg_dsn=dsn,
                role_dsns=role_dsns,
                grants_matrix_path=matrix,
                schema_manifest_dir=manifest_dir,
                cloudsql_cmd_runner=GOOD_BACKUP,
            )

        def write_counts() -> Any:
            with psycopg.connect(dsn, autocommit=True) as conn:
                return conn.execute("SELECT SUM(n_tup_ins + n_tup_upd + n_tup_del) FROM pg_stat_user_tables").fetchone()

        before = write_counts()
        rec = check()
        assert rec["verdict"] == "GO", rec["checks"]
        assert write_counts() == before  # the check writes nothing

        table = "execution.broker_execution_intents"
        cases = (
            ("role_logins", "ALTER ROLE sv_worker_bg LOGIN", "ALTER ROLE sv_worker_bg NOLOGIN"),
            ("role_logins", "ALTER ROLE sv_gateway NOLOGIN", "ALTER ROLE sv_gateway LOGIN"),
            ("catalog_and_indexes", f"ALTER TABLE {table} ADD COLUMN stray TEXT", f"ALTER TABLE {table} DROP COLUMN stray"),
            ("permission_matrix", f"GRANT UPDATE ON {table} TO sv_trade", f"REVOKE UPDATE ON {table} FROM sv_trade"),
            ("permission_matrix", f"REVOKE SELECT ON {table} FROM sv_readonly", f"GRANT SELECT ON {table} TO sv_readonly"),
            ("permission_matrix", "ALTER ROLE sv_readonly RESET default_transaction_read_only", "ALTER ROLE sv_readonly SET default_transaction_read_only = on"),
            ("sv_compat_functions_and_triggers", f"ALTER TABLE {table} DISABLE TRIGGER p5_chg_trg_ins", f"ALTER TABLE {table} ENABLE TRIGGER p5_chg_trg_ins"),
            ("migration_manifest_sha", "UPDATE sv_mirror.applied_sql_v1 SET status = 'failed' WHERE filename LIKE '%0001_%'", "UPDATE sv_mirror.applied_sql_v1 SET status = 'applied'"),
        )
        for name, breaks, repairs in cases:
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(breaks)
            assert check()["failed_checks"] == [name], breaks
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(repairs)
        assert check()["verdict"] == "GO"
    finally:
        _drop_temp_db(pg_dsn, db_name)


def test_spec85_pg_watermark_ignores_analyze_and_sees_writes() -> None:
    pg_dsn = _live_pg_dsn()
    db_name = "sv_test_r6_watermark"
    dsn = _ensure_temp_db(pg_dsn, db_name)
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE SCHEMA market")
            conn.execute("CREATE TABLE market.t (id BIGINT PRIMARY KEY, v TEXT)")
            conn.execute("INSERT INTO market.t SELECT g, 'x' FROM generate_series(1, 500) g")
        first = fz.probe_recent_write_watermark_pg(pg_dsn=dsn)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("VACUUM ANALYZE market.t")
        assert fz.probe_recent_write_watermark_pg(pg_dsn=dsn) == first
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("UPDATE market.t SET v = 'y' WHERE id = 1")
        assert fz.probe_recent_write_watermark_pg(pg_dsn=dsn) != first
    finally:
        _drop_temp_db(pg_dsn, db_name)


def test_sa3_live_pre_unfreeze_requires_both_0004_and_0005(tmp_path: Path) -> None:
    """SA #3 (12/28) + CR r7 A2 (12/31): verify_pre_unfreeze_required_migrations requires REAL 0004 (file + ledger SHA + autovacuum_vacuum_scale_factor=0.02) and REAL 0005 (live objects + active triggers)."""
    import hashlib
    import shutil

    pg_dsn = _live_pg_dsn()
    db_name = "sv_test_r6_sa3_pre_unfreeze"
    dsn = _ensure_temp_db(pg_dsn, db_name)
    try:
        mig_dir = tmp_path / "pg_migrations"
        (mig_dir / "sv_compat").mkdir(parents=True)
        f0004 = "sv_compat/0004_retention_autovacuum_tuning.sql"
        f0005 = "sv_compat/0005_p5_cutover_changelog_triggers.sql"
        sql_0004 = (
            'ALTER TABLE "learning"."predictions" SET (autovacuum_vacuum_scale_factor = 0.02);\n'
            'ALTER TABLE "learning"."strategy_decision_log" SET (autovacuum_vacuum_scale_factor = 0.02);\n'
            'ALTER TABLE "market"."canonical_broker_rank_daily" SET (autovacuum_vacuum_scale_factor = 0.02);\n'
            'ALTER TABLE "market"."stock_theme_features" SET (autovacuum_vacuum_scale_factor = 0.02);\n'
            'ALTER TABLE "market"."theme_signals" SET (autovacuum_vacuum_scale_factor = 0.02);\n'
            'ALTER TABLE "ops"."screener_funnel_items" SET (autovacuum_vacuum_scale_factor = 0.02);\n'
        )
        (mig_dir / f0004).write_text(sql_0004, encoding="utf-8")
        shutil.copyfile(common.CHANGELOG_MIGRATION_PATH, mig_dir / f0005)
        sha_0004 = hashlib.sha256(sql_0004.encode("utf-8")).hexdigest()

        with psycopg.connect(dsn, autocommit=True) as conn:
            for s in ("sv_mirror", "sv_compat", "learning", "market", "ops", "execution"):
                conn.execute(f"CREATE SCHEMA IF NOT EXISTS {s}")
            conn.execute("CREATE TABLE learning.predictions (id BIGINT PRIMARY KEY)")
            conn.execute("CREATE TABLE learning.strategy_decision_log (id BIGINT PRIMARY KEY)")
            conn.execute("CREATE TABLE market.canonical_broker_rank_daily (id BIGINT PRIMARY KEY)")
            conn.execute("CREATE TABLE market.stock_theme_features (id BIGINT PRIMARY KEY)")
            conn.execute("CREATE TABLE market.theme_signals (id BIGINT PRIMARY KEY)")
            conn.execute("CREATE TABLE ops.screener_funnel_items (id BIGINT PRIMARY KEY)")
            conn.execute("CREATE TABLE execution.sample_t (id BIGINT PRIMARY KEY, v TEXT)")
            conn.execute("CREATE TABLE sv_mirror.applied_sql_v1 (filename TEXT PRIMARY KEY, sha256 TEXT NOT NULL, status TEXT NOT NULL)")

        # Neither 0004 nor 0005 -> FAIL (both missing)
        res_empty = health_chk.verify_pre_unfreeze_required_migrations(dsn, migrations_dir=mig_dir, domains=("execution",))
        assert res_empty["ok"] is False
        assert set(res_empty["missing"]) == {f0004, f0005}

        # Only 0004 (ledger + real autovacuum), 0005 absent -> FAIL (0005 missing)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql_0004)
            conn.execute(
                "INSERT INTO sv_mirror.applied_sql_v1 VALUES (%s, %s, 'applied')",
                (f"pg_migrations/{f0004}", sha_0004),
            )
        res_only_0004 = health_chk.verify_pre_unfreeze_required_migrations(dsn, migrations_dir=mig_dir, domains=("execution",))
        assert res_only_0004["ok"] is False
        assert res_only_0004["missing"] == [f0005]

        # Install 0005 via real install_cutover_changelog_triggers (no ledger row) -> PASS!
        export_import.install_cutover_changelog_triggers(pg_dsn=dsn, domains=("execution",), allow_formal=True)
        res_both = health_chk.verify_pre_unfreeze_required_migrations(dsn, migrations_dir=mig_dir, domains=("execution",))
        assert res_both["ok"] is True, res_both
        assert res_both["changelog_0005_live_objects"] is True

        # Remove 0004 from ledger (0005 still live) -> FAIL (0004 missing)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("DELETE FROM sv_mirror.applied_sql_v1 WHERE filename = %s", (f"pg_migrations/{f0004}",))
        res_only_0005 = health_chk.verify_pre_unfreeze_required_migrations(dsn, migrations_dir=mig_dir, domains=("execution",))
        assert res_only_0005["ok"] is False
        assert res_only_0005["missing"] == [f0004]
    finally:
        _drop_temp_db(pg_dsn, db_name)

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
