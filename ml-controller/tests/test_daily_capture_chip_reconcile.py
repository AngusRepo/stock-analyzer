"""Board #38 PR-B r2 tests: read-only reconcile check (no value mutation), never-silent alerts, full set comparison, per-stock L3 exclusion."""
import asyncio
from copy import deepcopy
import json

import pytest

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

    # Case 2: Wei 12/17 AQ — receipt status == 'retrying' MUST alert AND immediately exclude pending mismatch stocks!
    alerts_retry = []
    stocks_retry = [
        {"id": 1, "symbol": "2330"},
        {"id": 2, "symbol": "2454"},
    ]
    prices_retry = {
        1: [{"date": DAY, "volume": 10000}],
        2: [{"date": DAY, "volume": 5000}],
    }
    chips_retry = {
        "2330": [{"date": DAY, "foreign_net": 100.0, "trust_net": 0.0, "dealer_net": 0.0}],
        "2454": [{"date": DAY, "foreign_net": 500.0, "trust_net": 0.0, "dealer_net": 0.0}],
    }
    res_retry = reconcile_daily_capture_chips(
        chips=chips_retry,
        prices_by_id=prices_retry,
        stocks=stocks_retry,
        decision_date=DAY,
        receipt={
            "business_date": DAY,
            "status": "retrying",
            "official_absent_symbols": [],
            "excluded_symbols": ["2454"],
            "canonical_sha256": _sha256_symbol_set(["2330", "2454"]),
        },
        alert_fn=lambda ctx, msg: alerts_retry.append((ctx, msg)) or True,
    )
    assert res_retry["status"] == "retrying"
    assert res_retry["excluded_symbols"] == ["2454"], "Wei AQ: retrying must immediately exclude pending mismatch symbols"
    assert res_retry["receipt_excluded_symbols"] == ["2454"]
    assert res_retry["alert_sent"] is True
    assert len(alerts_retry) == 1
    assert "background 10/20/40m" in alerts_retry[0][1]
    assert "did not finish reconcile" not in alerts_retry[0][1]

    # S4: alert_sent must reflect actual alert_fn return value (False when webhook/alert fails)
    res_unavail_false = reconcile_daily_capture_chips(
        chips=chips,
        prices_by_id=prices,
        stocks=stocks,
        decision_date=DAY,
        receipt=None,
        alert_fn=lambda ctx, msg: False,
    )
    assert res_unavail_false["alert_sent"] is False

    # Contrast: once reconcile overwrites receipt with `ok`, exclusion is lifted!
    res_lifted = reconcile_daily_capture_chips(
        chips=chips_retry,
        prices_by_id=prices_retry,
        stocks=stocks_retry,
        decision_date=DAY,
        receipt={
            "business_date": DAY,
            "status": "ok",
            "official_absent_symbols": [],
            "excluded_symbols": [],
            "canonical_sha256": _sha256_symbol_set(["2330", "2454"]),
        },
        alert_fn=lambda ctx, msg: True,
    )
    assert res_lifted["status"] == "ok"
    assert res_lifted["excluded_symbols"] == []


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


@pytest.mark.parametrize("status", ["partial_excluded", "retrying"])
def test_bind_daily_capture_sources_and_pipeline_exclude_only_flagged_stock(monkeypatch, status):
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
        "status": status,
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


def test_f1_full_capture_sha256_matches_worker_pr_a_including_non_traded_ordinary_stock(monkeypatch):
    """CR r2 F1 + S1 (kills A6): fake GCS parquet includes a non-traded ordinary stock (2937) with institutional values;
    full-capture sha256 must match Worker PR-A (#703) canonical_sha256 with sha256_mismatch=False."""
    import io
    import polars as pl
    from services import daily_capture_sources as capture
    from services.daily_capture_sources import _full_capture_present_ordinary_symbols

    # Build real parquet bytes in a fake GCS bucket: 2330 (traded) + 2937 (NOT traded today, yet has foreign_net) + 0050 (ETF)
    foreign_buf = io.BytesIO()
    pl.DataFrame({"date": [DAY], "2330": [1000.0], "2937": [-500.0], "0050": [9000.0]}).write_parquet(foreign_buf)
    trust_buf = io.BytesIO()
    pl.DataFrame({"date": [DAY], "2330": [0.0], "2937": [None], "0050": [0.0]}).write_parquet(trust_buf)
    blobs = {
        "finlab/v4/backfill/run-f1/raw/chip_diversity_full_vintage/foreign_net.parquet": foreign_buf.getvalue(),
        "finlab/v4/backfill/run-f1/raw/chip_diversity_full_vintage/trust_net.parquet": trust_buf.getvalue(),
    }

    class FakeBlob:
        def __init__(self, data: bytes | None):
            self._data = data

        def exists(self) -> bool:
            return self._data is not None

        def download_as_bytes(self) -> bytes:
            assert self._data is not None
            return self._data

    class FakeBucket:
        def blob(self, name: str) -> FakeBlob:
            return FakeBlob(blobs.get(name))

    full_present = _full_capture_present_ordinary_symbols(
        FakeBucket(),
        price_capture={"capture_manifest_path": "finlab/v4/backfill/run-f1/raw/daily_price_full_vintage/manifest.json"},
        decision_date=DAY,
    )
    assert full_present == ["2330", "2937"]

    # Exact Worker PR-A (#703) evidence JSON & sha256SymbolSet(["2330", "2937"]) cross-language lock (S1)
    worker_pr_a_evidence = json.loads(json.dumps({
        "business_date": DAY,
        "status": "ok",
        "attempt": 1,
        "official_absent_symbols": [],
        "excluded_symbols": [],
        "official_sha256": "f90ecb4858afdc7951b559988b8555b7ee1184480a19a25cfcfe2b9cd471150b",
        "canonical_sha256": "f90ecb4858afdc7951b559988b8555b7ee1184480a19a25cfcfe2b9cd471150b",
    }))
    assert _sha256_symbol_set(full_present) == worker_pr_a_evidence["canonical_sha256"]

    # Even though active serving slate only has traded stock 2330 (2937 is NOT traded), passing full_capture_present_symbols
    # from _full_capture_present_ordinary_symbols must produce sha256_mismatch=False and zero false alerts!
    alerts = []
    res = reconcile_daily_capture_chips(
        chips={"2330": [{"date": DAY, "foreign_net": 1000.0, "trust_net": 0.0, "dealer_net": 0.0}]},
        prices_by_id={1: [{"date": DAY, "volume": 10000}]},
        stocks=[{"id": 1, "symbol": "2330"}],
        decision_date=DAY,
        receipt=worker_pr_a_evidence,
        full_capture_present_symbols=full_present,
        alert_fn=lambda ctx, msg: alerts.append((ctx, msg)) or True,
    )
    assert res["sha256_mismatch"] is False
    assert res["alert_sent"] is False
    assert alerts == []

    # Wire check through bind_daily_capture_sources: full-capture set ["3004", "9999"] differs from
    # serving slate ["3004"], locking bind wiring and killing both A6 & R8! (CR r3 S5)
    from routers import retrain_trigger
    monkeypatch.setattr(
        retrain_trigger,
        "_training_stock_rows",
        lambda req: [{"id": 1, "symbol": "3004", "market": "TWSE"}],
    )
    bucket_base, source_base, packet_base = fixture()
    monkeypatch.setattr(
        capture,
        "_full_capture_present_ordinary_symbols",
        lambda *args, **kwargs: ["3004", "9999"],
    )
    expected_fixture_sha = _sha256_symbol_set(["3004", "9999"])
    alerts_bind = []
    monkeypatch.setattr(capture, "_send_chip_reconcile_alert", lambda ctx, msg: alerts_bind.append((ctx, msg)) or True)
    bound = bind_daily_capture_sources(
        packet_base,
        capture_source=source_base,
        decision_date=DAY,
        bucket=bucket_base,
        reconcile_receipt={
            "business_date": DAY,
            "status": "ok",
            "official_absent_symbols": [],
            "excluded_symbols": [],
            "official_sha256": expected_fixture_sha,
            "canonical_sha256": expected_fixture_sha,
        },
    )
    rec_summary = bound["single_capture_binding"]["chip_reconcile"]
    assert rec_summary["capture_sha256"] == expected_fixture_sha
    assert rec_summary["sha256_mismatch"] is False
    assert alerts_bind == []


def test_fetch_ops_chip_reconcile_row_preserves_retrying_exclusion_across_unreconciled_outage(monkeypatch):
    """Aligned with Worker PR-A (#703 N3): unreconciled over retrying (without intervening ok) keeps exclusion;
    unreconciled after ok keeps exclusion lifted."""
    from services import d1_domain_client, daily_capture_sources as capture

    monkeypatch.setenv("CF_ACCOUNT_ID", "acct")
    monkeypatch.setenv("CF_API_TOKEN", "tok")

    retrying_row = {
        "date": DAY,
        "status": "retrying",
        "evidence": json.dumps({
            "business_date": DAY,
            "status": "retrying",
            "attempt": 1,
            "official_absent_symbols": ["8272"],
            "excluded_symbols": ["3004"],
        }),
    }
    unreconciled_row = {
        "date": DAY,
        "status": "unreconciled",
        "evidence": json.dumps({
            "business_date": DAY,
            "status": "unreconciled",
            "attempt": 2,
            "official_absent_symbols": [],
            "excluded_symbols": [],
        }),
    }
    ok_row = {
        "date": DAY,
        "status": "ok",
        "evidence": json.dumps({
            "business_date": DAY,
            "status": "ok",
            "attempt": 2,
            "official_absent_symbols": [],
            "excluded_symbols": [],
        }),
    }

    fake_rows: list[dict] = [unreconciled_row, retrying_row]

    class FakeClient:
        def __init__(self, domain):
            self.domain = domain

        def query(self, sql, params):
            return fake_rows

    monkeypatch.setattr(d1_domain_client, "DomainD1Client", FakeClient)

    # Case 1: retrying -> unreconciled (no ok) preserves retrying + excluded_symbols=["3004"]
    got1 = capture._fetch_ops_chip_reconcile_row(DAY)
    assert got1 is not None
    assert got1["status"] == "retrying"
    assert got1["excluded_symbols"] == ["3004"]
    assert got1["official_absent_symbols"] == ["8272"]

    # Case 2: retrying -> ok -> unreconciled keeps exclusion lifted (status=unreconciled, excluded=[])
    fake_rows = [unreconciled_row, ok_row, retrying_row]
    got2 = capture._fetch_ops_chip_reconcile_row(DAY)
    assert got2 is not None
    assert got2["status"] == "unreconciled"
    assert got2["excluded_symbols"] == []
