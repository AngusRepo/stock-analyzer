"""PR #981 r3 review: changelog trigger corner cases and prod-path checks that need a real PG16."""

from __future__ import annotations

import datetime as dt
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

HERE = Path(__file__).resolve().parent
for p in (HERE, HERE.parent):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import p5_infra_prereqs_probe as infra  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import test_p5_r2_regressions_live as r2_live  # noqa: E402
from test_p5_r2_regressions_live import d1, imported, q  # noqa: E402,F401

pytestmark = pytest.mark.live_pg
LOG = "sv_compat.p5_cutover_changelog_v1"


def _keys(table: str) -> set[str]:
    return {r[0] for r in q(f"select distinct unnest(pk_rows) from {LOG} where table_name = '{table}'") or []}


@pytest.fixture()
def scratch(imported: dict[str, Any]) -> Any:  # noqa: F811
    q("drop table if exists market.cr_single, market.cr_multi, market.cr_part")
    q("create table market.cr_single (id bigint primary key deferrable, v int)")
    q("create table market.cr_multi (a text, b date, v int, primary key (a, b))")
    q("create table market.cr_part (id int, k text, v int, primary key (id, k)) partition by list (k)")
    q("create table market.cr_part_x partition of market.cr_part for values in ('x')")
    q("create table market.cr_part_y partition of market.cr_part for values in ('y')")
    for t in ("cr_single", "cr_multi", "cr_part"):
        q(f"select sv_compat.p5_install_table_changelog_triggers('market', '{t}')")
    q("insert into market.cr_single select g, g from generate_series(1, 6) g")
    q("insert into market.cr_multi select 'k' || g, date '2027-01-01' + g, g from generate_series(1, 4) g")
    q("insert into market.cr_part values (1, 'x', 1), (2, 'x', 2)")
    q(f"truncate {LOG}")
    yield
    q("drop table market.cr_single, market.cr_multi, market.cr_part")
    q(f"truncate {LOG}")


@pytest.mark.parametrize(
    ("sql", "table", "want"),
    [
        ("update market.cr_single set v = v + 1 where id in (2, 3)", "cr_single", {"2", "3"}),
        ("update market.cr_single set id = case when id = 2 then 20 else id end, v = 9 where id <= 3", "cr_single", {"1", "2", "3", "20"}),
        ("update market.cr_single set id = 3 - id where id in (1, 2)", "cr_single", {"1", "2"}),
        ("update market.cr_single set id = id + 1", "cr_single", {str(i) for i in range(1, 8)}),
        ("update market.cr_single set id = case id when 1 then 2 when 2 then 1 when 3 then 30 else id end where id <= 4", "cr_single", {"1", "2", "3", "30", "4"}),
        ("insert into market.cr_multi values ('k1', '2027-01-02', 50), ('n', '2027-01-02', 1) on conflict (a, b) do update set v = excluded.v, a = 'moved'", "cr_multi", {'["k1", "2027-01-02"]', '["moved", "2027-01-02"]', '["n", "2027-01-02"]'}),
        ("merge into market.cr_multi t using (values ('k2'), ('k3')) s(a) on t.a = s.a when matched and s.a = 'k2' then delete when matched then update set b = '2030-01-01'", "cr_multi", {'["k2", "2027-01-03"]', '["k3", "2027-01-04"]', '["k3", "2030-01-01"]'}),
        ("update market.cr_part set k = 'y', v = 5 where id = 1", "cr_part", {'[1, "x"]', '[1, "y"]'}),
        ("update market.cr_single set v = 1 where id > 100", "cr_single", set()),
    ],
    ids=["content", "some-pk", "swap", "shift", "swap+move+content", "upsert-moves-pk", "merge", "partition", "none"],
)
def test_update_trigger_records_every_touched_key(scratch: Any, sql: str, table: str, want: set[str]) -> None:
    q(sql)
    assert _keys(table) == want


def test_future_dated_rows_do_not_hide_a_recent_difference(imported: dict[str, Any], d1: Path) -> None:  # noqa: F811
    today = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date()
    rows = [(300000 + i, (today + dt.timedelta(days=30 + i)).isoformat(), f"F{i}", 0.5) for i in range(5)]
    rows.append((300099, today.isoformat(), "TODAY", 0.5))
    conn = sqlite3.connect(d1 / "market.sqlite")
    for i, day, concept, score in rows:
        ins = "insert into {}theme_signals (id,date,concept,source,score,generated_at,created_at) values "
        conn.execute(ins.format("") + "(?,?,?,'news',?,'x','x')", (i, day, concept, score))
        q(ins.format("market.") + "(%s,%s,%s,'news',%s,'x','x')", i, day, concept, score)
    conn.commit()
    conn.close()
    q("update market.theme_signals set score = 0.9 where id = 300099")
    q(f"truncate {LOG}")
    with pytest.raises(backfill.ReconciliationMismatchError, match="recent_5_trading_days"):
        backfill.run_pg_to_d1_backfill(
            t0_utc=r2_live.T0, pg_dsn=imported["dsn"], d1_backend=r2_live._FakeD1Rest(d1).writer(), apply=True
        )


def test_infra_probe_needs_a_ledger_and_a_trigger_on_every_table(imported: dict[str, Any]) -> None:  # noqa: F811
    probe = lambda: infra.probe_pg_roles_migrations_and_changelog_ro(pg_dsn=imported["dsn"])  # noqa: E731
    q("drop table if exists sv_mirror.applied_sql_v1")
    assert probe()["pg_migrations_clean"] is False, "no ledger is not a clean ledger"
    q("create schema if not exists sv_mirror")
    q("create table sv_mirror.applied_sql_v1 (filename text primary key, sha256 text, applied_at text, status text)")
    try:
        assert probe()["pg_migrations_clean"] is False, "an empty ledger is not a clean ledger"
        q("insert into sv_mirror.applied_sql_v1 values ('pg_migrations/sv_compat/0001_x.sql', 'x', 'x', 'applied')")
        assert probe()["pg_migrations_clean"] is True
        q("drop trigger p5_chg_trg_upd on market.theme_signals")
        broken = probe()
        assert broken["pg_migrations_clean"] is False
        assert broken["changelog_table_stats"]["alert_required"] is True
        assert "market.theme_signals" in broken["changelog_table_stats"]["tables_without_triggers"]
        q("select sv_compat.p5_install_table_changelog_triggers('market', 'theme_signals')")
        q("update sv_mirror.applied_sql_v1 set status = 'failed'")
        assert probe()["pg_migrations_clean"] is False
    finally:
        q("drop table sv_mirror.applied_sql_v1")
        q("select sv_compat.p5_install_table_changelog_triggers('market', 'theme_signals')")

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
