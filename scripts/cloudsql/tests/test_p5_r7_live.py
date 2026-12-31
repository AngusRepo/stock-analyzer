"""Card #958 (PR #981 CR r7 A2 + B1) live PG16 regression tests."""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any

import pytest

HERE = Path(__file__).resolve().parent
for _p in (HERE, HERE.parent):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import p5_common as common  # noqa: E402
import p5_prior_day_health_check as health_chk  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import pg_native_routing_switch as switch_mod  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover
    psycopg = None  # type: ignore[assignment]

LIVE_DSN = os.environ.get("CLOUDSQL_TEST_PG_DSN") or os.environ.get("PG16_TEST_URL") or os.environ.get("TEST_PG_DSN") or ""

SQL_0004 = """-- pg-migrate: kind=additive
-- pg-migrate: tx=on
ALTER TABLE "learning"."predictions" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "learning"."strategy_decision_log" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "market"."canonical_broker_rank_daily" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "market"."stock_theme_features" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "market"."theme_signals" SET (autovacuum_vacuum_scale_factor = 0.02);
ALTER TABLE "ops"."screener_funnel_items" SET (autovacuum_vacuum_scale_factor = 0.02);
"""


def _reset_live_db(dsn: str) -> None:
    assert psycopg is not None
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            for s in ("sv_mirror", "sv_compat", "learning", *common.CUTOVER_DOMAIN_ORDER):
                cur.execute(f"DROP SCHEMA IF EXISTS {common.qident(s)} CASCADE")
            for s in ("sv_mirror", "sv_compat", "learning", *common.CUTOVER_DOMAIN_ORDER):
                cur.execute(f"CREATE SCHEMA {common.qident(s)}")
            cur.execute(
                """
                CREATE TABLE sv_mirror.applied_sql_v1 (
                    sql_path TEXT PRIMARY KEY,
                    sha256 TEXT NOT NULL,
                    status TEXT NOT NULL
                )
                """
            )
            # Minimal tables across learning + all 6 cutover domains (including the 6 tuned by 0004 + paper_orders)
            cur.execute("CREATE TABLE learning.predictions (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE learning.strategy_decision_log (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE market.canonical_broker_rank_daily (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE market.stock_theme_features (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE market.theme_signals (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE ops.screener_funnel_items (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE core.stocks (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE research.backtest_runs (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE execution.broker_execution_intents (id BIGINT PRIMARY KEY)")
            cur.execute("CREATE TABLE paper.paper_orders (id BIGINT PRIMARY KEY, val TEXT)")


@pytest.mark.skipif(not LIVE_DSN or psycopg is None, reason="live PG16 DSN required")
def test_a2_live_pg16_rejects_stub_0005_disabled_trigger_baseline_0004_and_missing_file_then_passes_real(tmp_path: Path) -> None:
    _reset_live_db(LIVE_DSN)
    mig_dir = tmp_path / "pg_migrations"
    (mig_dir / "sv_compat").mkdir(parents=True)
    p0004 = mig_dir / "sv_compat" / "0004_retention_autovacuum_tuning.sql"
    p0005 = mig_dir / "sv_compat" / "0005_p5_cutover_changelog_triggers.sql"
    shutil.copyfile(common.CHANGELOG_MIGRATION_PATH, p0005)
    sha0004 = hashlib.sha256(SQL_0004.encode("utf-8")).hexdigest()
    sha0005 = hashlib.sha256(p0005.read_bytes()).hexdigest()

    # 1) Missing 0004 file in migrations_dir MUST fail even if ledger has a 64-hex SHA!
    with psycopg.connect(LIVE_DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO sv_mirror.applied_sql_v1 (sql_path, sha256, status) VALUES (%s, %s, 'baseline')",
                ("sv_compat/0004_retention_autovacuum_tuning.sql", sha0004),
            )
            # Fake empty changelog table + empty stub functions + ZERO triggers!
            cur.execute("CREATE TABLE sv_compat.p5_cutover_changelog_v1 (seq BIGSERIAL)")
            cur.execute("CREATE FUNCTION sv_compat.p5_reject_truncate() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$")
            cur.execute("CREATE FUNCTION sv_compat.p5_install_table_changelog_triggers(TEXT, TEXT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$ BEGIN RETURN TRUE; END; $$")
            cur.execute("CREATE FUNCTION sv_compat.p5_install_cutover_changelog_triggers() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN 0; END; $$")

    r_missing_file = health_chk.verify_pre_unfreeze_required_migrations(LIVE_DSN, migrations_dir=mig_dir)
    assert r_missing_file["ok"] is False
    assert "sv_compat/0004_retention_autovacuum_tuning.sql" in r_missing_file["missing_repo_files"]
    assert r_missing_file["changelog_0005_live_objects"] is False
    assert len(r_missing_file["changelog_0005_bad_functions"]) == 3
    assert len(r_missing_file["tables_without_triggers"]) > 0
    assert len(r_missing_file["autovacuum_tuning_missing"]) == 6

    # 2) Put 0004 file on disk (still baseline-only in PG without ALTER TABLE) -> MUST still fail on autovacuum!
    p0004.write_text(SQL_0004, encoding="utf-8")
    r_baseline_only = health_chk.verify_pre_unfreeze_required_migrations(LIVE_DSN, migrations_dir=mig_dir)
    assert r_baseline_only["ok"] is False
    assert len(r_baseline_only["autovacuum_tuning_missing"]) == 6

    # 3) Apply REAL 0004 + REAL 0005 triggers across all 6 cutover domains -> PASS!
    with psycopg.connect(LIVE_DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE sv_compat.p5_cutover_changelog_v1 CASCADE")
            cur.execute("DROP FUNCTION sv_compat.p5_reject_truncate() CASCADE")
            cur.execute("DROP FUNCTION sv_compat.p5_install_table_changelog_triggers(TEXT, TEXT) CASCADE")
            cur.execute("DROP FUNCTION sv_compat.p5_install_cutover_changelog_triggers() CASCADE")
            cur.execute(SQL_0004)
            cur.execute(p0005.read_text(encoding="utf-8"))
            cur.execute("SELECT sv_compat.p5_install_cutover_changelog_triggers()")
            cur.execute(
                "INSERT INTO sv_mirror.applied_sql_v1 (sql_path, sha256, status) VALUES (%s, %s, 'applied') ON CONFLICT DO NOTHING",
                ("sv_compat/0005_p5_cutover_changelog_triggers.sql", sha0005),
            )

    r_ok = health_chk.verify_pre_unfreeze_required_migrations(LIVE_DSN, migrations_dir=mig_dir)
    assert r_ok["ok"] is True, r_ok
    assert r_ok["autovacuum_tuning_missing"] == []
    assert r_ok["tables_without_triggers"] == []
    assert r_ok["changelog_0005_bad_functions"] == []

    # 4) CR r7 A2 reproduction: Disable paper.paper_orders UPDATE trigger -> MUST FAIL!
    with psycopg.connect(LIVE_DSN, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT t.tgname
                  FROM pg_trigger t
                  JOIN pg_class c ON c.oid = t.tgrelid
                  JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = 'paper' AND c.relname = 'paper_orders' AND t.tgname LIKE 'p5_chg_trg_%%upd%%'
                 LIMIT 1
                """
            )
            upd_trg = str(cur.fetchone()[0])
            cur.execute(f'ALTER TABLE paper.paper_orders DISABLE TRIGGER {common.qident(upd_trg)}')

    r_disabled = health_chk.verify_pre_unfreeze_required_migrations(LIVE_DSN, migrations_dir=mig_dir)
    assert r_disabled["ok"] is False
    assert "paper.paper_orders" in r_disabled["tables_without_triggers"]
