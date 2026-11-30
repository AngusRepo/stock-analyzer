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


def _announcement(symbol="3149", ratio_pct=21.217007178, price=61.0, ex=EX, cash=0.0, cash_date=None, stock=0.0):
    return {"stock_id": symbol, "除權交易日": ex, "除息交易日": cash_date, "現金增資認股比率(%)": ratio_pct,
            "現金增資認購價(元/股)": price, "盈餘分配之股東現金股利(元/股)": cash,
            "法定盈餘公積、資本公積發放之現金(元/股)": 0.0, "盈餘轉增資配股(元/股)": stock,
            "法定盈餘公積、資本公積轉增資配股(元/股)": 0.0}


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


def test_missing_rights_are_applied_backward_and_only_the_ex_date_return_moves():
    tool = _tool()
    closes = [92.0, 93.0, 92.5, 93.5, 79.6, 80.0]
    plan, close, adj = _plan(tool, closes, [_announcement()])
    row = plan.iloc[0]
    ref = (93.5 + 0.21217007178 * 61.0) / 1.21217007178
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
    plan, *_ = _plan(tool, closes, [_announcement(ratio_pct=10.0, price=40.0, cash=1.0, cash_date=EX)],
                     vendor_factor_step=vendor)
    row = plan.iloc[0]
    assert row.status == "applied"
    assert row.k_expect == pytest.approx((50.0 - 1.0 + 0.1 * 40.0) / 1.1 / 50.0)


@pytest.mark.parametrize("kw, rows, closes, status", [
    # FinLab already applied the rights: never double-apply.
    ({"vendor_factor_step": 93.5 / ((93.5 + 0.21217007178 * 61.0) / 1.21217007178)}, [_announcement()],
     [92.0, 93.0, 92.5, 93.5, 79.6, 80.0], "vendor_factor_unexpected"),
    # The close is limit-up from the previous close, so the exchange did not use ref that day.
    ({}, [_announcement(ratio_pct=73.1459, price=18.5)], [38.0, 38.5, 38.9, 38.9, 42.75, 43.0],
     "exchange_reference_mismatch"),
    ({}, [_announcement(), _announcement(price=60.0)], [92.0, 93.0, 92.5, 93.5, 79.6, 80.0], "ambiguous_terms"),
    ({}, [_announcement()], [92.0, 93.0, 92.5, float("nan"), 79.6, 80.0], "gap_before_ex_date"),
    ({}, [_announcement(symbol="9999")], [92.0, 93.0, 92.5, 93.5, 79.6, 80.0], "symbol_not_captured"),
    ({}, [_announcement(price=93.5)], [92.0, 93.0, 92.5, 93.5, 93.0, 93.0], "negligible"),
])
def test_guards_keep_vendor_values(kw, rows, closes, status):
    tool = _tool()
    plan, _close, adj = _plan(tool, closes, rows, **kw)
    assert plan["status"].tolist() == [status] and plan["m"].tolist() == [1.0]
    pd.testing.assert_frame_equal(tool.apply_rights_adjustment(adj, plan), adj)


def test_open_beyond_the_reference_limit_keeps_vendor_values():
    tool = _tool()
    # 3321 2025-12-05: close fits the announced ratio, but the open is above its limit-up.
    dates = ["2025-12-03", "2025-12-04", "2025-12-05"]
    close = pd.DataFrame({"3321": [20.95, 23.0, 20.65]}, index=dates)
    adj = close * 0.2
    opens = pd.DataFrame({"3321": [20.9, 22.0, 21.75]}, index=dates) * 0.2
    events = tool.subscription_events(pd.DataFrame([_announcement(symbol="3321", ratio_pct=49.7046, price=12.5,
                                                                  ex="2025-12-05")]))
    assert tool.plan_rights_adjustment(close, adj, events)["status"].tolist() == ["applied"]
    plan = tool.plan_rights_adjustment(close, adj, events, opens)
    assert plan["status"].tolist() == ["exchange_reference_mismatch"] and plan["open"].iloc[0] == pytest.approx(21.75)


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
