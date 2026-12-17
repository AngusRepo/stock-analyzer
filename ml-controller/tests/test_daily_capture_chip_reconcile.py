"""Board #38 PR-B tests: daily_capture_sources institutional chip reconcile + per-stock L3 serving exclusion."""
import asyncio
import json
import pytest

from services.daily_capture_sources import (
    _sha256_symbol_set,
    bind_daily_capture_sources,
    filter_serving_stocks_by_chip_reconcile,
    reconcile_daily_capture_chips,
)
from test_daily_capture_sources import DAY, fixture


def test_reconcile_official_absent_fills_zero_and_suspended_stays_null():
    alerts = []
    stocks = [
        {"id": 1, "symbol": "2330"},
        {"id": 2, "symbol": "8272"},  # traded, official_absent -> fill 0.0
        {"id": 3, "symbol": "9999"},  # suspended (volume=0) -> preserve None (mask)
    ]
    prices = {
        1: [{"date": DAY, "volume": 10000}],
        2: [{"date": DAY, "volume": 500}],
        3: [{"date": DAY, "volume": 0}],
    }
    chips = {
        "2330": [{"date": DAY, "foreign_net": 50000.0, "trust_net": 1000.0, "dealer_net": 0.0}],
        "8272": [{"date": DAY, "foreign_net": None, "trust_net": None, "dealer_net": None}],
        "9999": [{"date": DAY, "foreign_net": None, "trust_net": None, "dealer_net": None}],
    }
    receipt = {
        "business_date": DAY,
        "status": "ok",
        "official_absent_symbols_json": json.dumps(["8272"]),
        "excluded_symbols_json": "[]",
        "official_sha256": _sha256_symbol_set(["2330"]),
        "canonical_sha256": _sha256_symbol_set(["2330"]),
    }

    res = reconcile_daily_capture_chips(
        chips=chips,
        prices_by_id=prices,
        stocks=stocks,
        decision_date=DAY,
        receipt=receipt,
        alert_fn=lambda ctx, msg: alerts.append((ctx, msg)) or True,
    )

    assert res["status"] == "ok"
    assert res["excluded_symbols"] == []
    assert res["official_absent_applied"] == ["8272"]
    assert res["alert_sent"] is False
    assert alerts == []
    assert chips["8272"][0]["foreign_net"] == 0.0
    assert chips["8272"][0]["trust_net"] == 0.0
    assert chips["8272"][0]["dealer_net"] == 0.0
    assert chips["8272"][0]["institutional_source"] == "official_absent"
    # Suspended stock stays masked (None), NOT filled with 0.0 and NOT excluded
    assert chips["9999"][0]["foreign_net"] is None
    assert chips["9999"][0]["trust_net"] is None


def test_reconcile_excludes_only_mismatched_and_capture_missing_stocks_with_alert_no_raise():
    alerts = []
    stocks = [
        {"id": 1, "symbol": "2330"},  # ok
        {"id": 2, "symbol": "2454"},  # excluded by Worker reconcile receipt
        {"id": 3, "symbol": "2317"},  # traded, NOT official_absent, missing in GCS capture!
    ]
    prices = {
        1: [{"date": DAY, "volume": 10000}],
        2: [{"date": DAY, "volume": 5000}],
        3: [{"date": DAY, "volume": 8000}],
    }
    chips = {
        "2330": [{"date": DAY, "foreign_net": 1000.0, "trust_net": 200.0, "dealer_net": 0.0}],
        "2454": [{"date": DAY, "foreign_net": 500.0, "trust_net": 0.0, "dealer_net": 0.0}],
        "2317": [{"date": DAY, "foreign_net": None, "trust_net": None, "dealer_net": None}],
    }
    receipt = {
        "business_date": DAY,
        "status": "partial_excluded",
        "official_absent_symbols_json": "[]",
        "excluded_symbols_json": json.dumps(["2454"]),
        "official_sha256": _sha256_symbol_set(["2317", "2330", "2454"]),
        "canonical_sha256": _sha256_symbol_set(["2317", "2330"]),
    }

    res = reconcile_daily_capture_chips(
        chips=chips,
        prices_by_id=prices,
        stocks=stocks,
        decision_date=DAY,
        receipt=receipt,
        alert_fn=lambda ctx, msg: alerts.append((ctx, msg)) or True,
    )

    # Does NOT raise / fail whole ml-predict
    assert res["status"] == "partial_excluded"
    assert res["excluded_symbols"] == ["2317", "2454"]
    assert res["receipt_excluded_symbols"] == ["2454"]
    assert res["capture_missing_symbols"] == ["2317"]
    assert res["alert_sent"] is True
    assert len(alerts) == 1
    assert "2317" in alerts[0][1] and "2454" in alerts[0][1]
    assert "2330" not in alerts[0][1]

    bound = {"single_capture_binding": {"chip_reconcile": res}}
    kept, removed = filter_serving_stocks_by_chip_reconcile(stocks, bound)
    assert [s["symbol"] for s in kept] == ["2330"]
    assert removed == ["2317", "2454"]


def test_reconcile_unreconciled_day_alerts_and_proceeds():
    alerts = []
    stocks = [{"id": 1, "symbol": "2330"}]
    prices = {1: [{"date": DAY, "volume": 10000}]}
    chips = {"2330": [{"date": DAY, "foreign_net": 100.0, "trust_net": 0.0, "dealer_net": 0.0}]}
    receipt = {
        "business_date": DAY,
        "status": "unreconciled",
        "official_absent_symbols_json": "[]",
        "excluded_symbols_json": "[]",
        "official_sha256": "",
        "canonical_sha256": _sha256_symbol_set(["2330"]),
    }
    res = reconcile_daily_capture_chips(
        chips=chips,
        prices_by_id=prices,
        stocks=stocks,
        decision_date=DAY,
        receipt=receipt,
        alert_fn=lambda ctx, msg: alerts.append((ctx, msg)) or True,
    )
    assert res["status"] == "unreconciled"
    assert res["excluded_symbols"] == []
    assert res["alert_sent"] is True
    assert len(alerts) == 1
    assert "unreconciled" in alerts[0][1]


def test_bind_daily_capture_sources_and_pipeline_exclude_only_flagged_stock(monkeypatch):
    from graphs import daily_pipeline_v2 as graph
    from routers import retrain_trigger
    from services import active8_prep_lifecycle as prep, daily_capture_sources as capture

    monkeypatch.setattr(
        retrain_trigger,
        "_training_stock_rows",
        lambda req: [{"id": 1, "symbol": "3004", "market": "TWSE"}],
    )
    alerts = []
    monkeypatch.setattr(capture, "_send_chip_reconcile_alert", lambda ctx, msg: alerts.append((ctx, msg)) or True)
    receipt = {
        "business_date": DAY,
        "status": "partial_excluded",
        "official_absent_symbols_json": "[]",
        "excluded_symbols_json": json.dumps(["3004"]),
        "official_sha256": _sha256_symbol_set(["3004"]),
        "canonical_sha256": _sha256_symbol_set([]),
    }

    bucket, source, packet = fixture()
    bound = bind_daily_capture_sources(
        packet,
        capture_source=source,
        decision_date=DAY,
        bucket=bucket,
        reconcile_receipt=receipt,
    )
    assert bound["single_capture_binding"]["chip_reconcile"]["excluded_symbols"] == ["3004"]
    assert len(alerts) == 1 and "3004" in alerts[0][1]

    # End-to-end node_build_payloads: 3004 excluded from formal serving payloads without failing pipeline!
    async def ensure(**kwargs):
        return source

    original = capture.bind_daily_capture_sources
    monkeypatch.setattr(prep, "ensure_active8_daily_prep", ensure)
    monkeypatch.setattr(
        capture,
        "bind_daily_capture_sources",
        lambda p, **kw: original(p, bucket=bucket, reconcile_receipt=receipt, **kw),
    )
    state = {
        "run_date": DAY,
        "producer_run_id": "chip-reconcile-prb-test",
        "market_env": {},
        "active_stocks": [{"id": 1, "symbol": "3004"}],
        "payload_source_observations": packet,
    }
    update = asyncio.run(graph.node_build_payloads(state))
    assert update["payloads"] == []
    assert update["payload_source_observations"]["single_capture_binding"]["chip_reconcile"]["excluded_symbols"] == ["3004"]
