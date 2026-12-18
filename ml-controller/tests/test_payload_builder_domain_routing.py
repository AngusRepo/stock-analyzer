from __future__ import annotations

import inspect
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import payload_builder  # noqa: E402


def test_load_market_env_routes_risk_to_core_and_breadth_to_market_without_proxy_queries(monkeypatch):
    calls: list[tuple[str, str, list]] = []

    def core_query(sql, params, **_kwargs):
        calls.append(("core", sql, list(params)))
        return [{"date": "2026-08-24", "risk_level": "yellow", "risk_score": 32, "risk_summary": "ok"}]

    def market_query(sql, params, **_kwargs):
        calls.append(("market", sql, list(params)))
        return [{"date": "2026-08-24", "advance_ratio": 0.55, "bull_alignment_pct": 48.0}]

    monkeypatch.setattr(payload_builder.CORE_D1_CLIENT, "query", core_query)
    monkeypatch.setattr(payload_builder.MARKET_D1_CLIENT, "query", market_query)
    monkeypatch.setattr(payload_builder.kv_client, "get_json", lambda key, default=None: default)

    env, *_ = payload_builder.load_market_env("2026-08-24", include_pipeline_context=False)

    assert len(calls) == 2
    assert calls[0][0] == "core" and "FROM market_risk" in calls[0][1]
    assert calls[0][2] == ["2026-08-24"]
    assert calls[1][0] == "market" and "FROM market_breadth" in calls[1][1]
    assert all("FROM stocks" not in sql and "FROM stock_prices" not in sql and "FROM us_market_signals" not in sql
               for _, sql, _ in calls)
    assert env.risk_score == 32 and env.risk_level == "yellow" and env.risk_as_of_date == "2026-08-24"
    assert env.history == {}


def test_model_accuracy_reads_learning_owner(monkeypatch):
    calls: list[tuple[str, list]] = []

    def learning_query(sql, params, **_kwargs):
        calls.append((sql, list(params)))
        return []

    monkeypatch.setattr(payload_builder.LEARNING_D1_CLIENT, "query", learning_query)

    assert payload_builder._bulk_load_accuracies([7]) == ({7: {}}, {7: {}})
    assert len(calls) == 1
    assert "FROM model_accuracy" in calls[0][0]
    assert calls[0][1] == [7]


def test_payload_builder_has_no_direct_legacy_d1_query_path():
    source = inspect.getsource(payload_builder)
    assert "d1_client.query(" not in source
    assert "CORE_D1_CLIENT.query(" in source
    assert "MARKET_D1_CLIENT.query(" in source
    assert "LEARNING_D1_CLIENT.query(" in source
