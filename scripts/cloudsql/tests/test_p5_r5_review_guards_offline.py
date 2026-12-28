"""PR #981 r5 review: guards that no test held (found by mutation)."""
from __future__ import annotations

import random
import sqlite3
import sys
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

HERE = Path(__file__).resolve().parent
for _p in (HERE, HERE.parent):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import p5_common as common
import p5_export_import as export_import
import p5_pg_to_d1_backfill as backfill


@pytest.mark.parametrize("live_db", ["stockvision", "postgres"])
def test_benchmark_refuses_when_the_server_answers_with_another_database(monkeypatch: pytest.MonkeyPatch, live_db: str) -> None:
    ran: list[str] = []

    class _Pg:
        def __enter__(self) -> "_Pg":
            return self

        def __exit__(self, *_a: Any) -> None:
            return None

        def cursor(self) -> "_Pg":
            return self

        def execute(self, sql: str, *_a: Any) -> None:
            ran.append(sql)

        def fetchone(self) -> tuple[str]:
            return (live_db,)

    monkeypatch.setattr(export_import.psycopg, "connect", lambda *a, **k: _Pg())
    with pytest.raises(export_import.TrialTargetViolationError, match="REFUSED"):
        export_import.benchmark_changelog_trigger_overhead(
            pg_dsn="host=127.0.0.1 dbname=sv_trial_20270102", require_trial_db=True
        )
    assert ran == ["SELECT current_database()"], "nothing else may run on a database that is not the trial one"


def test_recent_date_scan_matches_brute_force(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Days that exist only in D1 count too, and so do odd date strings and tiny pages."""
    rnd, today = random.Random(11), "2027-01-31"
    good = [f"2027-01-0{i}" for i in range(1, 10)]
    odd = [None, "", "bad", "2027-1-5", "2099-01-01", "2027-01-05T10:00:00Z", "2027-01-07 23:59:59"]
    keys = ["", "a", "A", "台積電", "😀", "'", "00"]
    for _ in range(200):
        con = sqlite3.connect(tmp_path / "market.sqlite")
        con.execute("drop table if exists t")
        con.execute("create table t (id text primary key, d text, v int)")
        rows = [(f"{rnd.choice(keys)}-{n}", rnd.choice(good + odd), n) for n in range(rnd.randint(0, 25))]
        con.executemany("insert into t values (?, ?, ?)", rows)
        con.commit()
        con.close()
        monkeypatch.setitem(common.WIDE_TABLE_DEFAULT_PAGE_SIZES, "t", rnd.choice([1, 2, 3, 7]))
        pg_dates = rnd.sample(good, rnd.randint(0, 5))
        backend = backfill.SqliteD1BatchWriter(tmp_path)
        try:
            dates, kept, _, read = backfill._single_pass_d1_unindexed_recent_scan(
                backend=backend, domain="market", table="t", cols=["id", "d", "v"], pk_cols=["id"], date_col="d",
                pg_dates=pg_dates, today=today, collect_all_if_undated_small=False,
            )
        finally:
            backend.close_all()
        dated = [r for r in rows if r[1] and backfill._ISO_DATE_RE.fullmatch(r[1][:10]) and r[1][:10] <= today]
        top = sorted({r[1][:10] for r in dated}, reverse=True)[:5]
        window = sorted(set(top) | set(pg_dates), reverse=True)[:5]
        assert dates == top and read == len(rows)
        assert Counter((r["id"], r["d"], r["v"]) for r in kept) == Counter(r for r in dated if r[1][:10] in window)
