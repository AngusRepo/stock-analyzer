"""KD-06: market_env.history keeps the Worker ADL unit, market_breadth bull %, and missing as None."""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import payload_builder  # noqa: E402

DAYS = [f"2026-03-{day:02d}" for day in range(2, 12)]  # d0..d9, one market_breadth row per session
ADVANCES = [900, 800, 700, 1000, 600, 950, 1100, 500, 990, 1200]
DECLINES = [800, 900, None, 700, 1000, 850, 600, 1300, 1000, 500]  # d2 has no decline count
BULL = {DAYS[7]: 25.0, DAYS[8]: 15.0}
LIMIT_DOWN = {DAYS[8]: 4}


def _market_query(sql, params, **_kwargs):
    if "advance_count AS advances" in sql:
        return [
            {"date": d, "advances": a, "declines": c, "bull_alignment_pct": BULL.get(d)}
            for d, a, c in zip(DAYS, ADVANCES, DECLINES)
        ]
    if "sample_size" in sql:
        return [{"date": d, "total": 2000, "limit_down_count": LIMIT_DOWN.get(d)} for d in DAYS]
    if "FROM us_market_signals" in sql or "advance_ratio, bull_alignment_pct" in sql:
        return []
    raise AssertionError(sql)


def _core_query(sql, params, **_kwargs):
    if "LIMIT 500" in sql:
        common = {"risk_score": 30, "risk_level": "yellow", "market_bias_20d": 0.01,
                  "foreign_consecutive_sell": 0, "foreign_net_5d": 0}
        return [
            # NULL Worker columns: the breadth fallback fills them.
            {**common, "date": DAYS[8], "twii_close": 20000.0, "limit_down_count": None,
             "limit_down_pct": None, "adl_value": None, "adl_trend": None},
            # A real 0 is a value, not a gap.
            {**common, "date": DAYS[9], "twii_close": 20100.0, "limit_down_count": 0,
             "limit_down_pct": 0, "adl_value": 0, "adl_trend": "flat"},
        ]
    if "LIMIT 1" in sql:
        return []
    raise AssertionError(sql)


def _env(monkeypatch, etf, core_query=_core_query, run_date=DAYS[-1]):
    monkeypatch.setattr(payload_builder.CORE_D1_CLIENT, "query", core_query)
    monkeypatch.setattr(payload_builder.MARKET_D1_CLIENT, "query", _market_query)
    monkeypatch.setattr(
        payload_builder,
        "_load_market_symbol_price_rows",
        lambda symbols, run_date, limit: list(reversed(etf)) if symbols == ["0050"] else [],
    )
    monkeypatch.setattr(payload_builder.kv_client, "get_json", lambda key, default=None: default)
    env, *_ = payload_builder.load_market_env(run_date, include_pipeline_context=False)
    return env


def _history(monkeypatch):
    # Raw close is deliberately unrelated to adj_close: the 0050 fallback must only read adj_close.
    etf = [{"date": d, "close": 999.0, "adj_close": 100.0 + i, "symbol": "0050"} for i, d in enumerate(DAYS)]
    return _env(monkeypatch, etf).history


def test_adl_uses_worker_five_session_net_and_missing_stays_none(monkeypatch):
    history = _history(monkeypatch)
    net = [a - c if c is not None else None for a, c in zip(ADVANCES, DECLINES)]

    # Windows touching d2 (no decline count) or shorter than 5 sessions stay missing.
    for day in DAYS[:7]:
        assert history[day]["adl_value"] is None and history[day]["adl_trend_numeric"] is None
    window = net[3:8]
    assert history[DAYS[7]]["adl_value"] == sum(window)
    assert sum(window) - window[0] < -50 and history[DAYS[7]]["adl_trend_numeric"] == -1.0
    # NULL market_risk ADL is filled from breadth in the same unit.
    assert history[DAYS[8]]["adl_value"] == sum(net[4:9])
    # A real 0 from market_risk is kept, not overwritten.
    assert history[DAYS[9]]["adl_value"] == 0 and history[DAYS[9]]["adl_trend_numeric"] == 0.0


def test_limit_down_none_is_filled_and_zero_is_kept(monkeypatch):
    history = _history(monkeypatch)
    assert history[DAYS[8]]["limit_down_count"] == 4
    assert history[DAYS[8]]["limit_down_pct"] == 0.002
    assert history[DAYS[9]]["limit_down_count"] == 0 and history[DAYS[9]]["limit_down_pct"] == 0
    # No breadth count -> missing, not 0.
    assert history[DAYS[5]]["limit_down_count"] is None and history[DAYS[5]]["limit_down_pct"] is None


def test_bull_alignment_reads_market_breadth_percent_not_0050_proxy(monkeypatch):
    history = _history(monkeypatch)
    assert history[DAYS[8]]["bull_alignment_pct"] == 15.0
    assert history[DAYS[7]]["bull_alignment_pct"] == 25.0
    assert history[DAYS[9]]["bull_alignment_pct"] is None
    assert all(history[d]["bull_alignment_pct"] is None for d in DAYS[:7])
    # 0050 fallback risk score follows Worker calcRiskScore (no bias/VIX here): missing adds 0,
    # ADL down adds 8, bull alignment 25% (<30%) adds 4.
    assert history[DAYS[6]]["risk_score"] == 0
    assert history[DAYS[7]]["risk_score"] == 12


def test_fallback_risk_level_cuts_have_one_owner(monkeypatch):
    # KV storedV1 is the owner; the frozen default equals the Worker riskConfig.ts default.
    worker_cfg = (Path(__file__).resolve().parents[2] / "worker/src/lib/riskConfig.ts").read_text()
    assert "storedV1: [25, 45, 65, 85]" in worker_cfg
    assert payload_builder.STORED_RISK_V1_LEVEL_CUTS_DEFAULT == (25.0, 45.0, 65.0, 85.0)
    monkeypatch.setattr(payload_builder.kv_client, "get_json", lambda key, default=None: default)
    assert payload_builder._stored_risk_v1_level_cuts() == (25.0, 45.0, 65.0, 85.0)
    kv = {"portfolio": {"riskLevelThresholds": {"storedV1": [20, 40, 60, 80]}}}
    monkeypatch.setattr(payload_builder.kv_client, "get_json",
                        lambda key, default=None: kv if key == "trading:risk_config" else default)
    cuts = payload_builder._stored_risk_v1_level_cuts()
    assert cuts == (20.0, 40.0, 60.0, 80.0)
    levels = [payload_builder._stored_risk_v1_level(s, cuts) for s in (20, 21, 60, 80, 81)]
    assert levels == ["green", "yellow", "orange", "red", "black"]
    bad = {"portfolio": {"riskLevelThresholds": {"storedV1": [50, 40, 60, 80]}}}
    monkeypatch.setattr(payload_builder.kv_client, "get_json", lambda key, default=None: bad)
    assert payload_builder._stored_risk_v1_level_cuts() == (25.0, 45.0, 65.0, 85.0)


# 12/3 legacy price fix: the 0050 fallback reads adj_close. Raw close carries the 2025-06 4:1
# split (-75.5% in one day) once legacy stock_prices hold FinLab raw OHLC again.
SPLIT_DAYS = [f"2025-05-{day:02d}" for day in range(1, 31)]  # 30 sessions, split at index 25
SPLIT_AT = 25
SPLIT_ADJ = [50.0 + 0.1 * i for i in range(len(SPLIT_DAYS))]


def _split_etf(null_adj_at=()):
    return [
        {"date": d, "close": adj * 4 if i < SPLIT_AT else adj,  # raw close drops 75% on the split day
         "adj_close": None if i in null_adj_at else adj, "symbol": "0050"}
        for i, (d, adj) in enumerate(zip(SPLIT_DAYS, SPLIT_ADJ))
    ]


def _no_market_risk(sql, params, **_kwargs):
    if "LIMIT 500" in sql or "LIMIT 1" in sql:
        return []
    raise AssertionError(sql)


def test_0050_fallback_uses_adj_close_not_split_raw_close(monkeypatch):
    env = _env(monkeypatch, _split_etf(), core_query=_no_market_risk, run_date=SPLIT_DAYS[-1])
    adj, k = SPLIT_ADJ, SPLIT_AT
    split_day = env.history[SPLIT_DAYS[k]]
    assert split_day["market_proxy_source"] == "stock_prices_0050_fallback"
    assert split_day["market_return_1d"] == round((adj[k] - adj[k - 1]) / adj[k - 1], 6)
    assert split_day["market_return_5d"] == round((adj[k] - adj[k - 5]) / adj[k - 5], 6)
    ma20 = sum(adj[k - 19:k + 1]) / 20
    assert split_day["market_bias_20d"] == round((adj[k] - ma20) / ma20, 6)
    assert all(abs(env.history[d]["market_return_1d"]) < 0.01 for d in SPLIT_DAYS)
    # The latest market proxy (no TAIEX rows) reads the same adjusted series.
    assert env.market_proxy_source == "stock_prices_0050_fallback"
    assert env.twii_return_1d == (adj[-1] - adj[-2]) / adj[-2]
    assert env.twii_return_5d == (adj[-1] - adj[-6]) / adj[-6]
    assert env.twii_bias_20d == (adj[-1] - sum(adj[-20:]) / 20) / (sum(adj[-20:]) / 20)


def test_0050_fallback_null_adj_close_fails_closed_never_reads_close(monkeypatch):
    env = _env(monkeypatch, _split_etf(null_adj_at={22}), core_query=_no_market_risk, run_date=SPLIT_DAYS[-1])
    # Dates whose 1d/5d/MA20 window touches the NULL row get no fallback row at all.
    assert all(d not in env.history for d in SPLIT_DAYS[22:])
    assert all(d in env.history for d in SPLIT_DAYS[:22])
    # Latest proxy: both 1d ends and both 5d ends are present; the MA20 window holds the NULL.
    adj = SPLIT_ADJ
    assert env.twii_return_1d == (adj[-1] - adj[-2]) / adj[-2]
    assert env.twii_return_5d == (adj[-1] - adj[-6]) / adj[-6]
    assert env.twii_bias_20d is None

    env = _env(monkeypatch, _split_etf(null_adj_at={len(SPLIT_DAYS) - 1}), core_query=_no_market_risk,
               run_date=SPLIT_DAYS[-1])
    assert env.twii_return_1d is None and env.twii_return_5d is None and env.twii_bias_20d is None
    assert SPLIT_DAYS[-1] not in env.history


def test_0050_null_adj_close_keeps_market_risk_dates_and_breadth_fills(monkeypatch):
    # A market_risk date keeps its own TAIEX values; a NULL 0050 adj leaves its missing bias None
    # instead of filling it from raw close, while the ADL/limit-down fills still apply.
    etf = [{"date": d, "close": 999.0, "adj_close": None if i == 8 else 100.0 + i, "symbol": "0050"}
           for i, d in enumerate(DAYS)]

    def core_query(sql, params, **kwargs):
        rows = _core_query(sql, params, **kwargs)
        if "LIMIT 500" in sql:
            rows[0]["market_bias_20d"] = None
        return rows

    history = _env(monkeypatch, etf, core_query=core_query).history
    assert history[DAYS[8]]["market_proxy_source"] == "market_risk_twii_close"
    assert history[DAYS[8]]["market_bias_20d"] is None
    assert history[DAYS[8]]["limit_down_count"] == 4
    assert history[DAYS[7]]["market_proxy_source"] == "stock_prices_0050_fallback"


def test_market_symbol_loader_selects_adj_close():
    import inspect
    source = inspect.getsource(payload_builder._load_market_symbol_price_rows)
    assert "SELECT stock_id, date, close, adj_close FROM stock_prices" in source
