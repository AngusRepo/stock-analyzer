import importlib.util
import json
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[2]


def _tool():
    spec = importlib.util.spec_from_file_location("finlab_rights_adjustment_tool", ROOT / "tools" / "finlab_rights_adjustment.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


DATES = ["2026-07-13", "2026-07-14", "2026-07-15", "2026-07-16", "2026-07-17", "2026-07-20"]
EX = "2026-07-17"


def _announcement(symbol="3149", ratio=0.25, price=61.0, ex=EX, cash=0.0, cash_date=None, stock=0.0, rate=None,
                  base=100_000_000.0):
    """ratio: new shares per share entitled (現金增資總股數 / 參加分派總股數); rate: 認股率 (default ratio x 0.8,
    i.e. 20% of the issue reserved for employees and the public)."""
    return {"stock_id": symbol, "除權交易日": ex, "除息交易日": cash_date,
            "現金增資認股比率(%)": (ratio * 0.8 if rate is None else rate) * 100, "現金增資總股數(股)": ratio * base,
            "參加分派總股數": base, "現金增資認購價(元/股)": price, "盈餘分配之股東現金股利(元/股)": cash,
            "法定盈餘公積、資本公積發放之現金(元/股)": 0.0, "盈餘轉增資配股(元/股)": stock,
            "法定盈餘公積、資本公積轉增資配股(元/股)": 0.0}


def _ref(prev, ratio=0.25, price=61.0, cash=0.0, stock=0.0):
    return (prev - cash + ratio * price) / (1 + stock + ratio)


def _prices(closes, vendor_factor_step=1.0, base=1.3):
    """Raw closes and FinLab-like adj (factor steps by vendor_factor_step on EX, nothing else)."""
    close = pd.DataFrame({"3149": closes}, index=DATES)
    factor = [base if d < EX else base * vendor_factor_step for d in DATES]
    adj = close.mul(factor, axis=0)
    return close, adj


def _plan(tool, closes, rows, **kw):
    close, adj = _prices(closes, **kw)
    events = tool.subscription_events(pd.DataFrame(rows))
    return tool.plan_rights_adjustment(close, adj, events), close, adj


def test_revisions_collapse_and_conflicting_terms_are_ambiguous():
    tool = _tool()
    rows = [_announcement(price=0.0), _announcement(), _announcement(), _announcement(symbol="4130", price=28.0),
            _announcement(symbol="4130", price=29.0)]
    events = tool.subscription_events(pd.DataFrame(rows)).set_index("symbol")
    assert events.loc["3149", "terms"] == 1 and events.loc["3149", "price"] == 61.0
    assert events.loc["4130", "terms"] == 2


def test_share_count_ratio_is_the_exchange_ratio_not_the_subscription_rate():
    tool = _tool()
    # 2543 2024-05-30: TWSE reference 48.42; the subscription rate gives 49.00.
    row = _announcement(symbol="2543", ratio=0.2, rate=0.15, price=40.0)
    events = tool.subscription_events(pd.DataFrame([row]))
    assert events.loc[0, "ratio"] == pytest.approx(0.2) and events.loc[0, "subscription_rate"] == pytest.approx(0.15)


def test_missing_rights_are_applied_backward_and_only_the_ex_date_return_moves():
    tool = _tool()
    closes = [92.0, 93.0, 92.5, 93.5, 79.6, 80.0]
    plan, close, adj = _plan(tool, closes, [_announcement()])
    row = plan.iloc[0]
    ref = _ref(93.5)
    assert row.status == "applied" and row.ref == pytest.approx(ref)
    assert row.m == pytest.approx(ref / 93.5)
    fixed = tool.apply_rights_adjustment(adj, plan)
    assert fixed.loc[EX:, "3149"].tolist() == adj.loc[EX:, "3149"].tolist()        # latest rows stay FinLab's
    before, after = adj["3149"].pct_change(), fixed["3149"].pct_change()
    assert after[EX] == pytest.approx(79.6 / ref - 1)
    assert after.drop(EX).dropna().tolist() == pytest.approx(before.drop(EX).dropna().tolist())


def test_same_day_cash_dividend_is_part_of_the_reference_price():
    tool = _tool()
    closes = [50.0, 50.0, 50.0, 50.0, 46.0, 46.0]
    vendor = 50.0 / (50.0 - 1.0)   # FinLab applied the cash dividend only
    plan, *_ = _plan(tool, closes, [_announcement(ratio=0.1, price=40.0, cash=1.0, cash_date=EX)],
                     vendor_factor_step=vendor)
    row = plan.iloc[0]
    assert row.status == "applied"
    assert row.k_expect == pytest.approx((50.0 - 1.0 + 0.1 * 40.0) / 1.1 / 50.0)


def test_same_day_stock_dividend_is_part_of_the_reference_denominator():
    tool = _tool()
    closes = [92.0, 93.0, 92.5, 93.5, 80.0, 80.5]
    # 1 元 stock dividend per share = 0.1 new shares; FinLab applied the stock dividend only.
    plan, *_ = _plan(tool, closes, [_announcement(stock=1.0)], vendor_factor_step=1.1)
    row = plan.iloc[0]
    assert row.status == "applied"
    assert row.k_expect == pytest.approx(_ref(93.5, stock=0.1) / 93.5)
    assert row.m == pytest.approx(_ref(93.5, stock=0.1) / 93.5 * 1.1)


CLOSES = [92.0, 93.0, 92.5, 93.5, 79.6, 80.0]


@pytest.mark.parametrize("kw, rows, closes, status", [
    # FinLab already applied the rights: never double-apply.
    ({"vendor_factor_step": 93.5 / _ref(93.5)}, [_announcement()], CLOSES, "vendor_factor_unexpected"),
    # Above the limit-up of the no-rights reference (1.1 x 93.5 + tick = 102.95).
    ({}, [_announcement()], [92.0, 93.0, 92.5, 93.5, 103.0, 103.0], "exchange_reference_mismatch"),
    # Below the limit-down of the rights reference (0.9 x 87.0 - tick = 78.2).
    ({}, [_announcement()], [92.0, 93.0, 92.5, 93.5, 78.1, 78.0], "exchange_reference_mismatch"),
    ({}, [_announcement(), _announcement(price=60.0)], CLOSES, "ambiguous_terms"),
    ({}, [_announcement()], [92.0, 93.0, 92.5, float("nan"), 79.6, 80.0], "gap_before_ex_date"),
    ({}, [_announcement(symbol="9999")], CLOSES, "symbol_not_captured"),
    ({}, [_announcement(ratio=0.00002, price=80.0)], [92.0, 93.0, 92.5, 93.5, 93.0, 93.0], "negligible"),
    ({}, [{**_announcement(), "現金增資總股數(股)": 0.0}], CLOSES, "share_counts_missing"),
    # 1475 2021-04-15: share counts 0.62 against a 13.4% subscription rate (TWSE ratio 0.18).
    ({}, [_announcement(ratio=0.624346, rate=0.133889)], CLOSES, "share_counts_inconsistent"),
    ({}, [_announcement(price=95.0)], [92.0, 93.0, 92.5, 93.5, 93.0, 93.0], "subscription_not_below_close"),
])
def test_guards_keep_vendor_values(kw, rows, closes, status):
    tool = _tool()
    plan, _close, adj = _plan(tool, closes, rows, **kw)
    assert plan["status"].tolist() == [status] and plan["m"].tolist() == [1.0]
    pd.testing.assert_frame_equal(tool.apply_rights_adjustment(adj, plan), adj)


def test_rights_ex_date_limits_are_asymmetric():
    tool = _tool()
    # 6225 2026-08-18 (TPEx): ref 30.04 with the rights, 44.40 without; the close 48.80 is the limit-up
    # 1.1 x 44.40 = 48.84 -> 48.80, so the exchange priced the day off ref although close / ref - 1 = +62%.
    dates = ["2026-08-14", "2026-08-17", "2026-08-18"]
    events = tool.subscription_events(pd.DataFrame([_announcement(symbol="6225", ratio=1.158273, rate=0.868705,
                                                                  price=17.65, ex="2026-08-18")]))
    for close_ex, status in ((48.80, "applied"), (49.00, "exchange_reference_mismatch")):
        close = pd.DataFrame({"6225": [44.0, 44.4, close_ex]}, index=dates)
        plan = tool.plan_rights_adjustment(close, close * 0.5, events)
        assert plan["status"].tolist() == [status]
    assert plan.iloc[0].limit_high == pytest.approx(1.1 * 44.4 + 0.05)
    assert plan.iloc[0].limit_low == pytest.approx(0.9 * plan.iloc[0].ref - 0.05)


def test_open_beyond_the_limits_keeps_vendor_values():
    tool = _tool()
    # 3321 2025-12-05: open 21.75 and close 20.65 are inside [17.03, 25.35]; an open above 25.35 is not.
    dates = ["2025-12-03", "2025-12-04", "2025-12-05"]
    close = pd.DataFrame({"3321": [20.95, 23.0, 20.65]}, index=dates)
    adj = close * 0.2
    events = tool.subscription_events(pd.DataFrame([_announcement(symbol="3321", ratio=0.621308, rate=0.497046,
                                                                  price=12.5, ex="2025-12-05")]))
    opens = pd.DataFrame({"3321": [20.9, 22.0, 21.75]}, index=dates) * 0.2
    assert tool.plan_rights_adjustment(close, adj, events, opens)["status"].tolist() == ["applied"]
    opens.loc["2025-12-05", "3321"] = 25.5 * 0.2
    plan = tool.plan_rights_adjustment(close, adj, events, opens)
    assert plan["status"].tolist() == ["exchange_reference_mismatch"] and plan["open"].iloc[0] == pytest.approx(25.5)


def _capture(tmp_path, tool):
    closes = [92.0, 93.0, 92.5, 93.5, 79.6, 80.0]
    close, adj = _prices(closes)
    root = tmp_path / "raw" / "daily_price_full_vintage"
    root.mkdir(parents=True)
    for name, frame in (("close", close), ("adj_close", adj), ("adj_open", adj * 0.99)):
        frame.rename_axis("date").to_parquet(root / f"{name}.parquet")
    (root / "manifest.json").write_text(json.dumps({"capture_id": "t", "end_date": DATES[-1]}))
    ann = tmp_path / "ann.parquet"
    pd.DataFrame([_announcement()]).to_parquet(ann)
    return root, ann


def test_d1_dry_run_replays_idempotent_and_rolls_back(tmp_path):
    tool = _tool()
    root, ann = _capture(tmp_path, tool)
    out = tmp_path / "out"
    assert tool.main([str(root), "--announcements", str(ann), "--out", str(out), "--replay",
                      "--stock-ids", str(_ids(tmp_path))]) == 0
    report = json.loads((out / "receipt.json").read_text())
    replay = report["replay"]
    assert report["applied"] == 1 and report["statements"]["apply"] == 2    # canonical + stock_prices
    assert replay["preview_before"] == {"pending": 2} and replay["preview_after_apply"] == {"applied": 2}
    assert replay["apply_rows"] == 2 * 4 and replay["apply_again_rows"] == 0  # 4 rows before the ex-date
    assert replay["max_rel_diff_vs_corrected_capture"] < 1e-12
    assert replay["rollback_rows"] == 8 and replay["max_rel_diff_after_rollback"] < 1e-12
    assert replay["preview_after_rollback"] == {"pending": 2}
    assert not any("SCAN" in detail for detail in replay["explain_details"])
    for kind in ("apply", "rollback"):
        assert all("ABS(" in sql for sql in (out / f"{kind}.sql").read_text().split(";\n") if "UPDATE" in sql)


def _sqlite_with_capture(tool):
    import sqlite3
    closes = [92.0, 93.0, 92.5, 93.5, 79.6, 80.0]
    close, adj = _prices(closes)
    db = sqlite3.connect(":memory:")
    db.executescript(tool._schema_sql(ROOT))
    db.executemany("INSERT INTO canonical_market_daily (stock_id,date,close,adj_open,adj_high,adj_low,adj_close,source,"
                   "lineage_json,as_of_date) VALUES ('3149',?,?,?,?,?,?,'finlab.price','{}','2026-07-20')",
                   [(d, c, a, a, a, a) for d, c, a in zip(DATES, close["3149"], adj["3149"])])
    plan = tool.plan_rights_adjustment(close, adj, tool.subscription_events(pd.DataFrame([_announcement()])))
    return db, tool.d1_statements(plan)


def _state(db, statements, i=0):
    return db.execute(statements["preview"][i]).fetchone()[-1]


def _preview(db, statements, i=0):
    cursor = db.execute(statements["preview"][i])
    return dict(zip([c[0] for c in cursor.description], cursor.fetchone()))


def test_d1_skips_stocks_a_daily_rebase_rewrote():
    tool = _tool()
    db, st = _sqlite_with_capture(tool)
    assert _state(db, st) == "pending"
    # A rebase stopped part way: rows before 07-15 are corrected, the ex-date pair still reads as pending.
    db.execute("UPDATE canonical_market_daily SET adj_close = adj_close * 0.93, lineage_json = "
               "json_set(lineage_json,'$.adjusted_rebase_repair',json('{\"run_id\":\"daily-1205\"}')) WHERE date < '2026-07-15'")
    assert _state(db, st) == "rebased"
    assert _preview(db, st)["rebase_runs"] == "daily-1205"
    assert db.execute(st["apply"][0].split("\n", 1)[1]).rowcount == 0
    allowed = tool.d1_statements(tool.plan_rights_adjustment(*_prices([92.0, 93.0, 92.5, 93.5, 79.6, 80.0]),
                                 tool.subscription_events(pd.DataFrame([_announcement()]))), allow_rebase_runs=("daily-1205",))
    assert _state(db, allowed) == "pending"


def test_d1_rows_before_a_table_starts_are_no_rows_not_mismatch():
    tool = _tool()
    db, st = _sqlite_with_capture(tool)
    db.execute("DELETE FROM canonical_market_daily WHERE date < ?", (EX,))
    assert _state(db, st) == "no_rows"
    assert db.execute(st["apply"][0].split("\n", 1)[1]).rowcount == 0


TWO_EX = ["2026-07-08", "2026-07-15"]
TWO_DATES = ["2026-07-06", "2026-07-07", "2026-07-08", "2026-07-09", "2026-07-10", "2026-07-13", "2026-07-14",
             "2026-07-15", "2026-07-16"]


def _two_events(tool):
    """One stock, two rights events, both tables stored from the first date; vendor factor 1.3 throughout."""
    import sqlite3
    closes = [100.0, 101.0, 92.0, 92.5, 93.0, 93.5, 94.0, 85.0, 85.5]
    close = pd.DataFrame({"3149": closes}, index=TWO_DATES)
    adj = close * 1.3
    rows = [_announcement(ex=TWO_EX[0], price=60.0, ratio=0.2), _announcement(ex=TWO_EX[1], price=60.0, ratio=0.25)]
    plan = tool.plan_rights_adjustment(close, adj, tool.subscription_events(pd.DataFrame(rows)))
    assert plan["status"].tolist() == ["applied", "applied"]
    db = sqlite3.connect(":memory:")
    db.executescript(tool._schema_sql(ROOT))
    db.executemany("INSERT INTO canonical_market_daily (stock_id,date,close,adj_open,adj_high,adj_low,adj_close,source,"
                   "lineage_json,as_of_date) VALUES ('3149',?,?,?,?,?,?,'finlab.price','{}','2026-07-16')",
                   [(d, c, a, a, a, a) for d, c, a in zip(TWO_DATES, close["3149"], adj["3149"])])
    db.executemany("INSERT INTO stock_prices (stock_id,date,close,adj_close) VALUES (42,?,?,?)",
                   list(zip(TWO_DATES, close["3149"], adj["3149"])))
    st = tool.d1_statements(plan, {"3149": 42}, anchor_rows=tool.anchors(adj, plan))
    return db, st, plan, adj


def _run(db, sqls):
    return sum(db.execute(sql.split("\n", 1)[1]).rowcount for sql in sqls)


def _states(db, st):
    return [_state(db, st, i) for i in range(len(st["preview"]))]


def test_d1_two_events_apply_in_any_order_and_roll_back():
    tool = _tool()
    db, st, plan, adj = _two_events(tool)
    order = [st["keys"].index(k) for k in sorted(st["keys"], key=lambda k: (k["tbl"], k["ex_date"]), reverse=True)]
    assert _states(db, st) == ["pending"] * 4
    assert _run(db, [st["apply"][i] for i in order]) == 2 * (2 + 7)
    assert _states(db, st) == ["applied"] * 4 and _run(db, st["apply"]) == 0
    expected = tool.apply_rights_adjustment(adj, plan)["3149"].tolist()
    assert [r[0] for r in db.execute("SELECT adj_close FROM stock_prices ORDER BY date")] == pytest.approx(expected, rel=1e-12)
    assert _run(db, st["rollback"]) == 18 and _states(db, st) == ["pending"] * 4


def test_d1_stock_prices_guard_ignores_a_pre_ex_close_stored_net_of_cash():
    """Legacy stock_prices stores some pre-ex closes net of the cash dividend (1256 2025-10-07, 2027
    2025-07-11); its adjusted closes are FinLab's, so the guard reads only those."""
    tool = _tool()
    db, st, _plan, _adj = _two_events(tool)
    db.execute("UPDATE stock_prices SET close = close - 1.1 WHERE date IN ('2026-07-07', '2026-07-14')")
    assert _states(db, st) == ["pending"] * 4


@pytest.mark.parametrize("stop", ["2026-07-06", "2026-07-09", "2026-07-13"])
def test_d1_a_rebase_killed_part_way_without_lineage_blocks_the_stock(stop):
    """A daily rebase writes the stock_prices mirror (no lineage) date-ascending with the corrected
    capture; killed at `stop`, the rows up to it already carry the multipliers while some ex-date pair
    still reads FinLab's ratio. Applying there would double them."""
    tool = _tool()
    db, st, plan, adj = _two_events(tool)
    corrected = tool.apply_rights_adjustment(adj, plan)["3149"]
    for d in TWO_DATES:
        if d <= stop:
            db.execute("UPDATE stock_prices SET adj_close=? WHERE date=?", (corrected[d], d))
    tables = [k["tbl"] for k in st["keys"]]
    states = _states(db, st)
    assert {s for s, t in zip(states, tables) if t == "stock_prices"} == {"inconsistent"}
    assert {s for s, t in zip(states, tables) if t == "canonical_market_daily"} == {"pending"}
    assert _run(db, [a for a, t in zip(st["apply"], tables) if t == "stock_prices"]) == 0


def test_d1_rebase_finished_reads_applied_not_inconsistent():
    tool = _tool()
    db, st, plan, adj = _two_events(tool)
    corrected = tool.apply_rights_adjustment(adj, plan)["3149"]
    db.executemany("UPDATE stock_prices SET adj_close=? WHERE date=?", [(corrected[d], d) for d in TWO_DATES])
    states = _states(db, st)
    assert [s for s, k in zip(states, st["keys"]) if k["tbl"] == "stock_prices"] == ["applied", "applied"]


def test_d1_anchor_is_the_stocks_first_stored_row_not_the_table_start():
    """A stock whose first stored row is after the table's start (listed later, or a gap) must not read
    inconsistent: the anchor comes from first_stored.sql run on production."""
    tool = _tool()
    db, _st, plan, adj = _two_events(tool)
    db.execute("DELETE FROM stock_prices WHERE date < '2026-07-07'")
    by_table_start = tool.d1_statements(plan, {"3149": 42}, anchor_rows=tool.anchors(adj, plan, {"stock_prices": TWO_DATES[0]}))
    assert [_state(db, by_table_start, i) for i in (2, 3)] == ["inconsistent", "inconsistent"]
    stmts = tool.first_stored_statements(plan, {"3149": 42})
    first = [dict(zip(("tbl", "symbol", "first_date"), db.execute(sql).fetchone())) for sql in stmts]
    assert first == [{"tbl": "canonical_market_daily", "symbol": "3149", "first_date": TWO_DATES[0]},
                     {"tbl": "stock_prices", "symbol": "3149", "first_date": "2026-07-07"}]
    stored = {r["tbl"]: {r["symbol"]: r["first_date"]} for r in first}
    by_first_row = tool.d1_statements(plan, {"3149": 42}, anchor_rows=tool.anchors(adj, plan, first_stored=stored))
    assert _states(db, by_first_row) == ["pending"] * 4
    # Nothing stored: no anchor, so nothing in reach blocks the stock; its pairs read no_rows on their own.
    none = tool.anchors(adj, plan, first_stored={"canonical_market_daily": {"3149": None}})
    assert none == {"canonical_market_daily": {}, "stock_prices": {}}


def test_select_pending_keeps_only_pending_statements():
    tool = _tool()
    st = {"keys": [{"tbl": "t", "symbol": "1", "ex_date": "d1"}, {"tbl": "t", "symbol": "2", "ex_date": "d2"}],
          "apply": ["a1", "a2"], "rollback": ["r1", "r2"]}
    rows = [{"tbl": "t", "symbol": "2", "ex_date": "d2", "state": "pending", "rows_before_ex": 7},
            {"tbl": "t", "symbol": "1", "ex_date": "d1", "state": "no_rows", "rows_before_ex": 0}]
    out = tool.select_pending(st, rows)
    assert out["apply"] == ["a2"] and out["rollback"] == ["r2"]
    assert out["counts"] == {"t": {"pending": 1, "pending_rows": 7, "no_rows": 1}}
    with pytest.raises(ValueError, match="preview_rows_missing"):
        tool.select_pending(st, rows[:1])


def test_replay_from_production_start_dates(tmp_path):
    tool = _tool()
    root, ann = _capture(tmp_path, tool)
    out = tmp_path / "out"
    assert tool.main([str(root), "--announcements", str(ann), "--out", str(out), "--replay",
                      "--replay-from", f"canonical_market_daily={EX}", "--stock-ids", str(_ids(tmp_path))]) == 0
    replay = json.loads((out / "receipt.json").read_text())["replay"]
    assert replay["preview_before"] == {"no_rows": 1, "pending": 1}
    assert replay["apply_rows"] == 4 and replay["max_rel_diff_vs_corrected_capture"] < 1e-12


def _ids(tmp_path):
    path = tmp_path / "ids.json"
    path.write_text(json.dumps({"3149": 42}))
    return path


def _backfill_tool():
    from test_finlab_remote_backfill_tool_contract import _load_tool_module
    return _load_tool_module()


def test_capture_hook_corrects_vintage_and_records_receipt(tmp_path):
    tool = _backfill_tool()
    closes = [92.0, 93.0, 92.5, 93.5, 79.6, 80.0]
    close, adj = _prices(closes)
    close.index = adj.index = pd.to_datetime(DATES)

    class Data:
        def get(self, key):
            return {"price:收盤價": close, "etl:adj_close": adj, "etl:adj_open": adj, "dividend_announcement": pd.DataFrame([_announcement()])}[key]

    spec = next(s for s in tool.CORE_SPECS if s.lane == "daily_price")
    hook = tool.daily_price_rights_hook(Data(), spec=spec, frames={}, end_date=DATES[-1], sealed=False)
    frames = {"adj_close": hook.apply(adj), "adj_open": hook.apply(adj), "close": close}
    tool.write_adjusted_price_vintage(frames, run_dir=tmp_path / "run", years=1, end_date=DATES[-1],
                                      start_date=DATES[0], rights_adjustment=hook.receipt, rights_plan=hook.plan)
    root = tmp_path / "run" / "raw" / "daily_price_full_vintage"
    manifest = json.loads((root / "manifest.json").read_text())
    assert manifest["rights_adjustment"]["applied"] == 1
    assert manifest["rights_adjustment"]["status_counts"] == {"applied": 1}
    stored = pd.read_parquet(root / "adj_close.parquet")["3149"]
    assert stored.iloc[3] == pytest.approx(adj["3149"].iloc[3] * hook.plan["m"].iloc[0])
    assert (root / "rights_adjustment_plan.csv").exists()
    assert tool.daily_price_rights_hook(Data(), spec=spec, frames={}, end_date=None, sealed=True) is None


def test_capture_hook_fails_closed_without_source():
    tool = _backfill_tool()

    class Empty:
        def get(self, key):
            return pd.DataFrame()

    spec = next(s for s in tool.CORE_SPECS if s.lane == "daily_price")
    with pytest.raises(ValueError, match="rights_adjustment_source_empty"):
        tool.daily_price_rights_hook(Empty(), spec=spec, frames={"close": pd.DataFrame({"3149": [1.0]}, index=["2026-07-13"])},
                                     end_date=None, sealed=False)


def _materialize(monkeypatch, tmp_path, dividend_announcement):
    """The real daily materialize entry on a two-day FinLab session (daily_price lane only)."""
    from types import SimpleNamespace
    tool = _backfill_tool()
    days = pd.to_datetime(["2026-09-28", "2026-09-29"])
    source = pd.DataFrame({str(symbol): [100., 101.] for symbol in range(3000, 3100)}, index=days)
    source["3001"] = [100., 92.]          # 現增 ex-date 09-29: ref (100 + 0.2 x 50) / 1.2 = 91.67

    def get(key):
        if key == "dividend_announcement":
            return dividend_announcement()
        return source.copy()
    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SimpleNamespace(get=get), login=lambda: None))
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda login: None)
    monkeypatch.setattr(tool, "d1_counts", lambda start, keys=None: {})
    monkeypatch.setattr(tool, "start_date_for_years", lambda years: "2026-09-01")
    from test_training_session_calendar import calendar_fixture
    calendar, _ = calendar_fixture()

    def official(url, **kwargs):
        if "type=MS" in url:
            from urllib.parse import urlparse, parse_qs
            day = parse_qs(urlparse(url).query)["date"][0]
            return {"stat": "OK", "date": day, "tables": [{"fields": ["類型", "整體市場", "股票"],
                                                         "data": [["上漲", "90", "60"], ["下跌", "90", "40"]]}]}
        from urllib.parse import urlparse
        market = "TWSE" if urlparse(url).hostname == "www.twse.com.tw" else "TPEX"
        return json.loads(calendar.data[f"capture/raw/daily_price_full_vintage/official_calendar/{market}-2026-09.json"])
    monkeypatch.setattr(tool, "official_json_get", official)
    from services import training_us_capture
    monkeypatch.setattr(training_us_capture, "write_us_quote_capture", lambda **kw: None)
    monkeypatch.setattr(tool.time, "sleep", lambda seconds: None)
    result = tool.materialize_specs(years=4, run_dir=tmp_path, lanes=["daily_price"],
                                    source_start_date="2026-09-29", source_end_date="2026-09-29")
    return tool, result


def test_materialize_entry_writes_corrected_adj_to_the_vintage(monkeypatch, tmp_path):
    _tool_, _ = _materialize(monkeypatch, tmp_path, lambda: pd.DataFrame(
        [_announcement(symbol="3001", ratio=0.2, price=50.0, ex="2026-09-29")]))
    m = (100 + 0.2 * 50) / 1.2 / 100
    vintage = tmp_path / "raw/daily_price_full_vintage"
    manifest = json.loads((vintage / "manifest.json").read_text())
    assert manifest["rights_adjustment"]["applied"] == 1
    for name in ("adj_close", "adj_open"):
        full = pd.read_parquet(vintage / f"{name}.parquet")
        assert full["3001"].tolist() == pytest.approx([100. * m, 92.])
        assert full["3002"].tolist() == [100., 101.]
    assert pd.read_parquet(vintage / "close.parquet")["3001"].tolist() == [100., 92.]   # raw prices untouched
    assert (vintage / "rights_adjustment_plan.csv").exists()


def test_materialize_entry_withholds_only_adj_fields_when_the_source_fails(monkeypatch, tmp_path):
    def broken():
        raise ConnectionError("dividend_announcement timed out")
    tool, (_summaries, _diffs, reports, _blockers) = _materialize(monkeypatch, tmp_path, broken)
    lane = tmp_path / "raw/daily_price"
    by_field = {r["field"]: r for r in reports if r.get("lane") == "daily_price"}
    for field in ("adj_close", "adj_open"):
        assert not (lane / f"{field}.parquet").exists()
        assert by_field[field]["status"] == "failed"
        assert "rights_adjustment_unavailable" in json.dumps(by_field[field], ensure_ascii=False, default=str)
    assert (lane / "close.parquet").exists() and by_field["close"]["status"] != "failed"
    assert not (tmp_path / "raw/daily_price_full_vintage/manifest.json").exists()   # no half-corrected capture


def test_sealed_raw_source_cannot_apply_canonical_d1(monkeypatch):
    tool = _backfill_tool()
    monkeypatch.setattr(sys, "argv", ["finlab_v4_remote_backfill.py", "--years", "3", "--run-id", "t",
                                      "--sealed-raw-root", "/tmp/sealed", "--apply-canonical-d1"])
    monkeypatch.setattr(tool, "materialize_specs", lambda **kwargs: pytest.fail("must exit before fetching"))
    with pytest.raises(SystemExit, match="cannot be combined with --apply-canonical-d1"):
        tool.main()


def test_pg_dialect_emits_schema_qualified_pg_sql_and_rejects_sqlite_replay(tmp_path):
    tool = _tool()
    root, ann = _capture(tmp_path, tool)
    ids = _ids(tmp_path)
    out_d1 = tmp_path / "out_d1"
    out_pg = tmp_path / "out_pg"
    assert tool.main([str(root), "--announcements", str(ann), "--out", str(out_d1), "--stock-ids", str(ids)]) == 0
    assert tool.main([str(root), "--announcements", str(ann), "--out", str(out_pg), "--stock-ids", str(ids),
                      "--dialect", "pg"]) == 0
    r_d1 = json.loads((out_d1 / "receipt.json").read_text())
    r_pg = json.loads((out_pg / "receipt.json").read_text())
    assert r_d1["dialect"] == "d1" and r_pg["dialect"] == "pg"
    assert r_d1["statements"] == r_pg["statements"]
    assert (out_d1 / "statements.csv").read_text() == (out_pg / "statements.csv").read_text()

    first_pg = (out_pg / "first_stored.sql").read_text()
    assert "FROM market.canonical_market_daily" in first_pg
    assert "FROM market.stock_prices" in first_pg
    preview_pg = (out_pg / "preview.sql").read_text()
    assert "WITH _rebase_meta AS" in preview_pg
    assert "json_type(" not in preview_pg and "json_extract(" not in preview_pg and "group_concat(" not in preview_pg
    for kind in ("apply", "rollback"):
        sql_pg = (out_pg / f"{kind}.sql").read_text()
        assert "UPDATE market.canonical_market_daily SET" in sql_pg
        assert "UPDATE market.stock_prices SET" in sql_pg
    explain_pg = (out_pg / "explain.sql").read_text()
    assert "EXPLAIN UPDATE market." in explain_pg
    assert "EXPLAIN QUERY PLAN" not in explain_pg

    # --preview-results works identically on --dialect pg
    preview_rows = [
        {"tbl": "canonical_market_daily", "symbol": "3149", "ex_date": EX, "state": "pending", "rows_before_ex": 4},
        {"tbl": "stock_prices", "symbol": "3149", "ex_date": EX, "state": "applied", "rows_before_ex": 4},
    ]
    pv_json = tmp_path / "pv.json"
    pv_json.write_text(json.dumps(preview_rows))
    assert tool.main([str(root), "--announcements", str(ann), "--out", str(out_pg), "--stock-ids", str(ids),
                      "--dialect", "pg", "--preview-results", str(pv_json)]) == 0
    assert "UPDATE market.canonical_market_daily SET" in (out_pg / "apply_pending.sql").read_text()
    assert "UPDATE market.stock_prices SET" not in (out_pg / "apply_pending.sql").read_text()

    # --replay only supports local SQLite (--dialect d1)
    with pytest.raises(SystemExit):
        tool.main([str(root), "--announcements", str(ann), "--out", str(tmp_path / "bad"), "--dialect", "pg", "--replay"])
