"""Card #751 (#748): single-owner market_risk contract for payload_builder.load_market_env.

Invariants (M1-M5):
- M1: Missing market_risk date never recomputes a 0050 fallback risk_score/risk_level and reads
      KV `trading:risk_config` 0 times; frozen storedV1 cut helpers are removed.
- M2: No 0050 or stock_prices proxy queries/backfills exist in load_market_env or MarketEnv.
- M3: load_market_env does not assemble history or zero-fill foreign flow columns.
- M4: Top-level MarketEnv.risk_score / risk_level default to None (never 50 / "medium"),
      exact-date zeros are preserved, and stale prior-date market_risk rows are masked to None.
- M5: Downstream callers bind sealed capture history; load_market_env returns history={}.
"""
from __future__ import annotations

import inspect
import sys
from dataclasses import asdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import payload_builder  # noqa: E402

MISSING_DAY = "2026-05-13"
PRIOR_DAY = "2026-05-12"
EXACT_DAY = "2026-05-14"


def _run_load(monkeypatch, *, run_date: str, risk_rows: list[dict], breadth_rows: list[dict] | None = None):
    core_sqls: list[tuple[str, list]] = []
    market_sqls: list[tuple[str, list]] = []
    kv_keys: list[str] = []

    def core_query(sql, params, **_kwargs):
        core_sqls.append((sql, list(params)))
        if "FROM market_risk" in sql:
            assert "LIMIT 500" not in sql, "load_market_env must not build history from market_risk"
            return list(risk_rows)
        raise AssertionError(f"unexpected core SQL: {sql}")

    def market_query(sql, params, **_kwargs):
        market_sqls.append((sql, list(params)))
        if "FROM market_breadth" in sql and "advance_ratio, bull_alignment_pct" in sql:
            return list(breadth_rows or [])
        raise AssertionError(f"unexpected market SQL: {sql}")

    def kv_get_json(key, default=None):
        kv_keys.append(key)
        if key == "trading:risk_config":
            return {"portfolio": {"riskLevelThresholds": {"storedV1": [25, 45, 65, 85]}}}
        return default

    monkeypatch.setattr(payload_builder.CORE_D1_CLIENT, "query", core_query)
    monkeypatch.setattr(payload_builder.MARKET_D1_CLIENT, "query", market_query)
    monkeypatch.setattr(payload_builder.kv_client, "get_json", kv_get_json)

    env, *_ = payload_builder.load_market_env(run_date, include_pipeline_context=False)
    return env, core_sqls, market_sqls, kv_keys


def test_m1_missing_market_risk_date_never_scores_0050_or_reads_risk_config_kv(monkeypatch):
    env, core_sqls, market_sqls, kv_keys = _run_load(
        monkeypatch,
        run_date=MISSING_DAY,
        risk_rows=[],
        breadth_rows=[{"date": MISSING_DAY, "advance_ratio": 0.42, "bull_alignment_pct": 18.0}],
    )

    # Missing date has no fabricated history row or risk_score.
    assert env.history == {}
    assert MISSING_DAY not in env.history
    assert env.risk_score is None
    assert env.risk_level is None
    assert env.risk_as_of_date is None

    # KV trading:risk_config is read 0 times (Worker owns storedV1 thresholds).
    assert "trading:risk_config" not in kv_keys
    assert kv_keys == [f"us:leading:{MISSING_DAY}"]

    # Second risk scorer & storedV1 cut helpers are gone.
    for removed in (
        "STORED_RISK_V1_LEVEL_CUTS_DEFAULT",
        "_stored_risk_v1_level_cuts",
        "_stored_risk_v1_level",
        "_load_market_symbol_price_rows",
        "_etf_adjusted_closes",
        "_window_return",
        "_window_bias_20d",
        "UsSessionAsOf",
    ):
        assert not hasattr(payload_builder, removed), f"removed symbol still present: {removed}"
    assert len(core_sqls) == 1
    assert len(market_sqls) == 1


def test_m2_no_0050_backfill_or_top_level_proxy_fields(monkeypatch):
    env, core_sqls, market_sqls, _ = _run_load(
        monkeypatch,
        run_date=EXACT_DAY,
        risk_rows=[{"date": EXACT_DAY, "risk_score": 30, "risk_level": "yellow", "risk_summary": "ok"}],
    )

    assert env.history == {}
    assert env.risk_score == 30
    assert env.risk_level == "yellow"
    assert env.risk_as_of_date == EXACT_DAY

    # Top-level 0050/TWII proxy fields are deleted from MarketEnv.
    fields = set(payload_builder.MarketEnv.__dataclass_fields__)
    for removed_field in (
        "twii_return_1d",
        "twii_return_5d",
        "twii_bias_20d",
        "market_proxy_symbol",
        "market_proxy_source",
        "market_proxy_latest_date",
    ):
        assert removed_field not in fields

    # Zero D1 queries touch stocks, stock_prices, or 0050.
    all_sqls = [sql for sql, _ in [*core_sqls, *market_sqls]]
    assert all("stock_prices" not in sql and "FROM stocks" not in sql and "0050" not in sql for sql in all_sqls)


def test_m3_no_history_assembly_or_foreign_flow_zero_fill(monkeypatch):
    env, core_sqls, market_sqls, _ = _run_load(
        monkeypatch,
        run_date=EXACT_DAY,
        risk_rows=[{"date": EXACT_DAY, "risk_score": 20, "risk_level": "green", "risk_summary": "ok"}],
    )

    assert env.history == {}
    assert all("foreign_consecutive_sell" not in sql and "foreign_net_5d" not in sql for sql, _ in core_sqls)
    assert all("us_market_signals" not in sql for sql, _ in market_sqls)

    src = inspect.getsource(payload_builder.load_market_env)
    assert "foreign_consecutive_sell" not in src
    assert "foreign_net_5d" not in src
    assert "stock_prices_0050_fallback" not in src


def test_m4_default_risk_is_none_stale_row_is_masked_and_real_zero_is_preserved(monkeypatch):
    # Default MarketEnv never fabricates 50 / "medium".
    default_env = payload_builder.MarketEnv()
    assert default_env.risk_score is None
    assert default_env.risk_level is None
    assert default_env.risk_as_of_date is None
    assert default_env.history == {}

    # Stale prior-date row (e.g., 2026-05-12 returned when run_date is 2026-05-13) is masked to None.
    stale_env, core_sqls, _, _ = _run_load(
        monkeypatch,
        run_date=MISSING_DAY,
        risk_rows=[{"date": PRIOR_DAY, "risk_score": 31, "risk_level": "yellow", "risk_summary": "stale"}],
    )
    assert "WHERE date = ?" in core_sqls[0][0]
    assert stale_env.risk_score is None
    assert stale_env.risk_level is None
    assert stale_env.risk_as_of_date is None

    # Exact-date SQL NULL stays None (never coerced to 50 / "medium").
    null_env, *_ = _run_load(
        monkeypatch,
        run_date=EXACT_DAY,
        risk_rows=[{"date": EXACT_DAY, "risk_score": None, "risk_level": None, "risk_summary": None}],
    )
    assert null_env.risk_score is None
    assert null_env.risk_level is None
    assert null_env.risk_as_of_date == EXACT_DAY

    # Exact-date real zero is preserved (not treated as falsy/missing).
    zero_env, *_ = _run_load(
        monkeypatch,
        run_date=EXACT_DAY,
        risk_rows=[{"date": EXACT_DAY, "risk_score": 0, "risk_level": "green", "risk_summary": "calm"}],
    )
    assert zero_env.risk_score == 0
    assert zero_env.risk_level == "green"
    assert zero_env.risk_as_of_date == EXACT_DAY


def test_m5_market_env_round_trip_and_sealed_capture_history_contract():
    env = payload_builder.MarketEnv(risk_score=None, risk_level=None, risk_as_of_date=None)
    rebuilt = payload_builder.MarketEnv(
        **{k: v for k, v in asdict(env).items() if k in payload_builder.MarketEnv.__dataclass_fields__}
    )
    assert rebuilt == env
    assert rebuilt.history == {}

    pipeline_src = (Path(__file__).resolve().parents[1] / "graphs/daily_pipeline_v2.py").read_text(encoding="utf-8")
    assert 'global_history=sources.get("global_market_history")' in pipeline_src
    assert "market_env.history=global_history" in pipeline_src
