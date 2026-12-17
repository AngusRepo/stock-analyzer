"""Board #38 PR-B r2 tests: read-only reconcile check (no value mutation), never-silent alerts, full set comparison, per-stock L3 exclusion."""
import asyncio
from copy import deepcopy
import json

from services.daily_capture_sources import (
    _sha256_symbol_set,
    bind_daily_capture_sources,
    filter_serving_stocks_by_chip_reconcile,
    reconcile_daily_capture_chips,
)
from test_daily_capture_sources import DAY, fixture


def test_n1_reconcile_never_mutates_official_absent_or_suspended_serving_values():
    """CR r1 N1: PR-B only checks & records evidence; never mutates vendor nulls to 0 before Jan retrain."""
    alerts = []
    stocks = [
        {"id": 1, "symbol": "2330"},
        {"id": 2, "symbol": "8272"},  # traded, official_absent -> preserve None, record evidence
        {"id": 3, "symbol": "9999"},  # suspended (volume=0) -> preserve None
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
    before = deepcopy(chips)
    receipt = {
        "business_date": DAY,
        "status": "ok",
        "official_absent_symbols": ["8272"],
        "excluded_symbols": [],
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

    assert chips == before, "PR-B MUST NOT mutate L3 serving chip values"
    assert res["status"] == "ok"
    assert res["excluded_symbols"] == []
    assert res["official_absent_observed"] == ["8272"]
    assert res["sha256_mismatch"] is False
    assert res["alert_sent"] is False
    assert alerts == []


def test_n2_receipt_unavailable_and_retrying_both_alert_and_proceed():
    """CR r1 N2: never silent when receipt is unavailable or still retrying."""
    stocks = [{"id": 1, "symbol": "2330"}]
    prices = {1: [{"date": DAY, "volume": 10000}]}
    chips = {"2330": [{"date": DAY, "foreign_net": 100.0, "trust_net": 0.0, "dealer_net": 0.0}]}

    # Case 1: receipt unavailable (None) -> MUST alert + proceed
    alerts_unavail = []
    res_unavail = reconcile_daily_capture_chips(
        chips=chips,
        prices_by_id=prices,
        stocks=stocks,
        decision_date=DAY,
        receipt=None,
        alert_fn=lambda ctx, msg: alerts_unavail.append((ctx, msg)) or True,
    )
    assert res_unavail["status"] == "receipt_unavailable"
    assert res_unavail["alert_sent"] is True
    assert len(alerts_unavail) == 1
    assert "unavailable" in alerts_unavail[0][1]

    # Case 2: receipt status == 'retrying' -> MUST alert + proceed
    alerts_retry = []
    res_retry = reconcile_daily_capture_chips(
        chips=chips,
        prices_by_id=prices,
        stocks=stocks,
        decision_date=DAY,
        receipt={"business_date": DAY, "status": "retrying", "official_absent_symbols": [], "excluded_symbols": []},
        alert_fn=lambda ctx, msg: alerts_retry.append((ctx, msg)) or True,
    )
    assert res_retry["status"] == "retrying"
    assert res_retry["alert_sent"] is True
    assert len(alerts_retry) == 1
    assert "retrying" in alerts_retry[0][1]


def test_n3_excludes_receipt_excluded_capture_missing_and_capture_extra_plus_sha256_mismatch():
    """CR r1 N3: catches capture_missing, reverse capture_extra_vs_official_absent, AND sha256 mismatch."""
    alerts = []
    stocks = [
        {"id": 1, "symbol": "2330"},  # ok
        {"id": 2, "symbol": "2454"},  # excluded by Worker receipt
        {"id": 3, "symbol": "2317"},  # traded, NOT official_absent, missing in capture
        {"id": 4, "symbol": "8272"},  # Worker marked official_absent, YET capture has values -> reverse mismatch!
    ]
    prices = {
        1: [{"date": DAY, "volume": 10000}],
        2: [{"date": DAY, "volume": 5000}],
        3: [{"date": DAY, "volume": 8000}],
        4: [{"date": DAY, "volume": 3000}],
    }
    chips = {
        "2330": [{"date": DAY, "foreign_net": 1000.0, "trust_net": 200.0, "dealer_net": 0.0}],
        "2454": [{"date": DAY, "foreign_net": 500.0, "trust_net": 0.0, "dealer_net": 0.0}],
        "2317": [{"date": DAY, "foreign_net": None, "trust_net": None, "dealer_net": None}],
        "8272": [{"date": DAY, "foreign_net": 900.0, "trust_net": 0.0, "dealer_net": 0.0}],
    }
    receipt = {
        "business_date": DAY,
        "status": "partial_excluded",
        "official_absent_symbols": ["8272"],
        "excluded_symbols": ["2454"],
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

    assert res["status"] == "partial_excluded"
    assert res["excluded_symbols"] == ["2317", "2454", "8272"]
    assert res["receipt_excluded_symbols"] == ["2454"]
    assert res["capture_missing_symbols"] == ["2317"]
    assert res["capture_extra_symbols"] == ["8272"]
    assert res["sha256_mismatch"] is True
    assert res["alert_sent"] is True
    assert len(alerts) == 1
    assert all(sym in alerts[0][1] for sym in ("2317", "2454", "8272"))
    assert "sha256 mismatch" in alerts[0][1]

    bound = {"single_capture_binding": {"chip_reconcile": res}}
    kept, removed = filter_serving_stocks_by_chip_reconcile(stocks, bound)
    assert [s["symbol"] for s in kept] == ["2330"]
    assert removed == ["2317", "2454", "8272"]

    # Pure sha256 mismatch (even with 0 per-stock exclusions in slate) STILL alerts and records sha256_mismatch=True!
    alerts_sha = []
    res_sha = reconcile_daily_capture_chips(
        chips={"2330": [{"date": DAY, "foreign_net": 1000.0, "trust_net": 0.0, "dealer_net": 0.0}]},
        prices_by_id={1: [{"date": DAY, "volume": 10000}]},
        stocks=[{"id": 1, "symbol": "2330"}],
        decision_date=DAY,
        receipt={
            "business_date": DAY,
            "status": "ok",
            "official_absent_symbols": [],
            "excluded_symbols": [],
            "canonical_sha256": _sha256_symbol_set(["2330", "2454"]),
        },
        alert_fn=lambda ctx, msg: alerts_sha.append((ctx, msg)) or True,
    )
    assert res_sha["excluded_symbols"] == []
    assert res_sha["sha256_mismatch"] is True
    assert res_sha["alert_sent"] is True
    assert len(alerts_sha) == 1 and "sha256 mismatch" in alerts_sha[0][1]


def test_reconcile_unreconciled_day_alerts_and_proceeds():
    alerts = []
    stocks = [{"id": 1, "symbol": "2330"}]
    prices = {1: [{"date": DAY, "volume": 10000}]}
    chips = {"2330": [{"date": DAY, "foreign_net": 100.0, "trust_net": 0.0, "dealer_net": 0.0}]}
    receipt = {
        "business_date": DAY,
        "status": "unreconciled",
        "official_absent_symbols": [],
        "excluded_symbols": [],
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
        "official_absent_symbols": [],
        "excluded_symbols": ["3004"],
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
