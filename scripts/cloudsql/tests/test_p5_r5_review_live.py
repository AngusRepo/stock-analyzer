"""PR #981 r5 review: the streamed full-table compare against a brute-force answer, with awkward keys and tiny pages."""
from __future__ import annotations

import random
import sqlite3
import sys
from pathlib import Path
from typing import Any

import psycopg
import pytest

HERE = Path(__file__).resolve().parent
for _p in (HERE, HERE.parent):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import p5_common as common  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import test_p5_r2_regressions_live as r2_live  # noqa: E402
from test_p5_r2_regressions_live import d1, imported, q  # noqa: E402,F401

pytestmark = pytest.mark.live_pg
KEYS = ["", " ", "a", "A", "_", "台積電", "臺", "e\u0301", "é", "😀", "\uffee", "0", "00", "10", "9", "a ", "A\n", "'", "%s", "?", "NULL"]
NUMS = [None, 0, 1, 2**53 + 1, -(2**63), 2**63 - 1]
FLOATS = [None, 0.0, 0.1, 1e-300, 1.7976931348623157e308]
TEXTS = [None, "", "{}", '{"b":1,"a":2}', '{"a":2,"b":1}']


@pytest.mark.parametrize("rest", [False, True])
def test_full_compare_matches_brute_force(imported: dict[str, Any], d1: Path, monkeypatch: pytest.MonkeyPatch, rest: bool) -> None:  # noqa: F811
    rnd = random.Random(7 + rest)
    cols, pk = ["k1", "k2", "n", "v", "j"], ["k1", "k2"]
    q("drop table if exists market.cr_keys")
    # The PG column order differs from D1 on purpose.
    q("create table market.cr_keys (v double precision, k2 text, n bigint, k1 text, j text, primary key (k1, k2))")
    con = sqlite3.connect(d1 / "market.sqlite")
    con.execute("create table cr_keys (k1 text, k2 text, n integer, v real, j text, primary key (k1, k2))")
    con.commit()
    backend: Any = r2_live._FakeD1Rest(d1).writer() if rest else backfill.SqliteD1BatchWriter(d1)
    found = 0
    try:
        with psycopg.connect(imported["dsn"], autocommit=True) as pg:
            for _ in range(120):
                monkeypatch.setitem(common.WIDE_TABLE_DEFAULT_PAGE_SIZES, "cr_keys", rnd.choice([1, 2, 3, 5]))
                monkeypatch.setattr(backfill._iter_pg_rows_keyset, "__defaults__", (rnd.choice([1, 2, 3, 5]),))
                a = {
                    (rnd.choice(KEYS), rnd.choice(KEYS)): (rnd.choice(NUMS), rnd.choice(FLOATS), rnd.choice(TEXTS))
                    for _ in range(rnd.randint(0, 16))
                }
                b = dict(a)
                for _ in range(rnd.randint(0, 3)):
                    op, key = rnd.choice(["del", "add", "null", "empty"]), rnd.choice(list(b) or [("x", "y")])
                    if op == "del":
                        b.pop(key, None)
                    elif op == "add":
                        b[rnd.choice(KEYS), rnd.choice(KEYS)] = (5, 5.0, "x")
                    elif key in b:
                        b[key] = (*b[key][:2], None if op == "null" else "")
                pg.execute("truncate market.cr_keys")
                pg.cursor().executemany(
                    "insert into market.cr_keys (k1, k2, n, v, j) values (%s, %s, %s, %s, %s)", [(*k, *v) for k, v in a.items()]
                )
                con.execute("delete from cr_keys")
                con.executemany("insert into cr_keys values (?, ?, ?, ?, ?)", [(*k, *v) for k, v in b.items()])
                con.commit()
                diffs = backfill._verify_full_table_unrecorded_diffs_via_backend(
                    p_cur=pg.cursor(), backend=backend, domain="market", table="cr_keys", cols=cols, pk_cols=pk,
                    recorded_pks=set(), archived_pks=set(),
                )
                got = {k: v for d in diffs for k, v in d.items() if k.endswith("_count")}
                want = {
                    "unrecorded_d1_only_count": len(b.keys() - a.keys()),
                    "unrecorded_pg_only_count": len(a.keys() - b.keys()),
                    "unrecorded_value_diff_count": sum(a[k] != b[k] for k in a.keys() & b.keys()),
                }
                assert got == {k: v for k, v in want.items() if v}
                found += bool(got)
    finally:
        con.close()
        q("drop table market.cr_keys")
    assert found > 30

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
