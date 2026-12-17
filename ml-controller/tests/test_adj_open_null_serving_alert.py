"""Tests for board#671 (Wei 2026-12-14 AQ Option C):
keep serving adj_open null handling unchanged, count every adj_open null on the serving
side, and emit a warning/callback alert whenever count > 0 without altering sequences.
"""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import logging
import sys
import types
from pathlib import Path

import polars as pl
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:
    import google.cloud as google_cloud
except ImportError:
    google_cloud = sys.modules.setdefault("google.cloud", types.ModuleType("google.cloud"))
try:
    from google.cloud import run_v2  # noqa: F401
except ImportError:
    run_v2_stub = types.SimpleNamespace(JobsClient=object, ExecutionsClient=object)
    setattr(google_cloud, "run_v2", run_v2_stub)
    sys.modules.setdefault("google.cloud.run_v2", run_v2_stub)

import pipeline_job_main
from services.daily_capture_sources import sequences_from_daily_capture
from services.paired_nav_journal import digest
from services.training_price_capture import PRICE_FIELDS, load_training_price_capture

DAY = "2026-12-04"


class _MemoryBucket:
    name = "fixture"

    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    def blob(self, path: str):
        owner = self

        class _Blob:
            def exists(self) -> bool:
                return path in owner.data

            def download_as_bytes(self) -> bytes:
                return owner.data[path]

            def download_as_text(self) -> str:
                return owner.data[path].decode("utf-8")

        return _Blob()


def _build_price_capture_bucket(adj_open_by_symbol: dict[str, list[float | None]]) -> _MemoryBucket:
    bucket = _MemoryBucket()
    root = "capture/raw/daily_price_full_vintage"
    dates = ["2026-12-02", "2026-12-03", "2026-12-04"]
    symbols = list(adj_open_by_symbol.keys())
    base_values: dict[str, list[float]] = {
        "open": [100.0, 101.0, 102.0],
        "close": [101.0, 102.0, 103.0],
        "high": [102.0, 103.0, 104.0],
        "low": [99.0, 100.0, 101.0],
        "volume": [1000.0, 1100.0, 1200.0],
        "value": [101000.0, 112200.0, 123600.0],
        "adj_close": [50.5, 51.0, 51.5],
    }
    checksums: dict[str, str] = {}
    for field in PRICE_FIELDS:
        cols: dict[str, object] = {"date": dates}
        for sym in symbols:
            if field == "adj_open":
                cols[sym] = pl.Series(sym, adj_open_by_symbol[sym], dtype=pl.Float64)
            else:
                cols[sym] = base_values[field]
        frame = pl.DataFrame(cols)
        buf = io.BytesIO()
        frame.write_parquet(buf)
        raw = buf.getvalue()
        bucket.data[f"{root}/{field}.parquet"] = raw
        checksums[field] = hashlib.sha256(raw).hexdigest()

    manifest = {
        "schema_version": "finlab-adjusted-price-single-capture-v1",
        "capture_id": "capture-671",
        "end_date": DAY,
        "checksums": checksums,
    }
    bucket.data[f"{root}/manifest.json"] = json.dumps(manifest).encode("utf-8")
    seq_manifest = {
        "status": "ready",
        "output_gcs_prefix": "seq",
        "lane_reports": [
            {
                "lane": "daily_price",
                "source_uri": {
                    "capture_id": "capture-671",
                    "close": f"gs://fixture/{root}/adj_close.parquet",
                    "open": f"gs://fixture/{root}/adj_open.parquet",
                    "checksums": checksums,
                },
            }
        ],
    }
    seq_manifest["manifest_checksum"] = hashlib.sha256(
        json.dumps(seq_manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    bucket.data["seq/prep/sequence_manifest.json"] = json.dumps(seq_manifest).encode("utf-8")
    return bucket


def _bound_packet_from_prices(stocks: list[dict], prices_by_id: dict[int, list[dict]], price_proof: dict) -> dict:
    raw = {
        "prices_by_id": {str(s["id"]): prices_by_id[s["id"]] for s in stocks},
        "indicators_by_id": {str(s["id"]): [] for s in stocks},
        "sentiment_by_id": {str(s["id"]): [] for s in stocks},
        "real_acc_by_id": {str(s["id"]): {} for s in stocks},
        "model_stats_by_id": {str(s["id"]): {} for s in stocks},
        "misc_by_id": {str(s["id"]): {} for s in stocks},
        "chips_by_sym": {s["symbol"]: [] for s in stocks},
        "tag_rows": [],
    }
    body = {
        "schema_version": "payload-source-observations-v1",
        "decision_date": DAY,
        "stocks": stocks,
        "sources": raw,
        "single_capture_binding": {
            "schema_version": "daily-single-capture-binding-v1",
            "feature_source_digest": "f" * 64,
            "price_capture": price_proof,
        },
        "started_at": f"{DAY}T10:00:00+00:00",
        "observed_at": f"{DAY}T10:01:00+00:00",
        "knowledge_scope": "observed_at_capture_not_historical_asof",
    }
    return {**body, "source_checksum": digest(body)}


def test_sequences_from_daily_capture_zero_adj_open_nulls_emits_no_warning(caplog):
    stocks = [{"id": 1, "symbol": "2330"}, {"id": 2, "symbol": "2317"}]
    bucket = _build_price_capture_bucket(
        {"2330": [50.0, 50.5, 51.0], "2317": [50.0, 50.5, 51.0]}
    )
    prices, _, proof = load_training_price_capture(
        bucket,
        sequence_gcs_prefix="seq",
        stock_rows=stocks,
        prices_lookback=100,
        run_date=DAY,
        prior_prices={},
        prior_indicators={},
    )
    packet = _bound_packet_from_prices(stocks, prices, proof)
    payloads = [{"stock_id": s["id"], "symbol": s["symbol"], "prices": prices[s["id"]]} for s in stocks]

    with caplog.at_level(logging.WARNING, logger="services.daily_capture_sources"):
        seq, meta = sequences_from_daily_capture(payloads, packet=packet, decision_date=DAY, target_points=10)

    assert meta["adj_open_null_count"] == 0
    assert meta["adj_open_null_symbol_count"] == 0
    assert meta["adj_open_null_symbols_sample"] == []
    assert not any("adj_open null" in rec.message for rec in caplog.records)
    assert [s["prices"] for s in seq] == [[50.5, 51.0, 51.5], [50.5, 51.0, 51.5]]


def test_sequences_from_daily_capture_counts_adj_open_nulls_alerts_and_preserves_sequence_bit_identical(caplog):
    stocks = [{"id": 1, "symbol": "2330"}, {"id": 2, "symbol": "2317"}]
    clean_bucket = _build_price_capture_bucket(
        {"2330": [50.0, 50.5, 51.0], "2317": [50.0, 50.5, 51.0]}
    )
    clean_prices, _, clean_proof = load_training_price_capture(
        clean_bucket,
        sequence_gcs_prefix="seq",
        stock_rows=stocks,
        prices_lookback=100,
        run_date=DAY,
        prior_prices={},
        prior_indicators={},
    )
    clean_packet = _bound_packet_from_prices(stocks, clean_prices, clean_proof)
    clean_payloads = [
        {"stock_id": s["id"], "symbol": s["symbol"], "prices": clean_prices[s["id"]]} for s in stocks
    ]
    clean_seq, _ = sequences_from_daily_capture(
        clean_payloads, packet=clean_packet, decision_date=DAY, target_points=2
    )

    # 2330 has an older null outside target_points=2 (2026-12-02) plus 1 null inside (2026-12-04);
    # 2317 has NaN on 2026-12-03 and None on 2026-12-04 (both inside target_points=2) => total 3 nulls in window.
    null_bucket = _build_price_capture_bucket(
        {"2330": [None, 50.5, None], "2317": [50.0, float("nan"), None]}
    )
    null_prices, _, null_proof = load_training_price_capture(
        null_bucket,
        sequence_gcs_prefix="seq",
        stock_rows=stocks,
        prices_lookback=100,
        run_date=DAY,
        prior_prices={},
        prior_indicators={},
    )
    null_packet = _bound_packet_from_prices(stocks, null_prices, null_proof)
    null_payloads = [
        {"stock_id": s["id"], "symbol": s["symbol"], "prices": null_prices[s["id"]]} for s in stocks
    ]

    with caplog.at_level(logging.WARNING, logger="services.daily_capture_sources"):
        null_seq, meta = sequences_from_daily_capture(
            null_payloads, packet=null_packet, decision_date=DAY, target_points=2
        )

    # Sequence content MUST be bit-identical (Option C: keep serving behavior unchanged).
    assert null_seq == clean_seq
    assert meta["adj_open_null_count"] == 3
    assert meta["adj_open_null_symbol_count"] == 2
    assert meta["adj_open_null_symbols_sample"] == ["2330", "2317"]

    warnings = [rec.message for rec in caplog.records if "adj_open null" in rec.message]
    assert len(warnings) == 1
    assert "adj_open_null_count=3" in warnings[0]
    assert "affected_symbols=2" in warnings[0]
    assert "capture-671" in warnings[0]
    assert "2330,2317" in warnings[0]


@pytest.mark.parametrize(
    ("pipeline_result_status", "expected_callback_status", "null_count", "expect_alert"),
    [
        ("completed", "success", 0, False),
        ("completed", "success", 4, True),
        ("deferred", "triggered", 0, False),
        ("deferred", "triggered", 2, True),
    ],
)
def test_pipeline_job_main_propagates_nonzero_adj_open_null_on_callback(
    monkeypatch, pipeline_result_status, expected_callback_status, null_count, expect_alert
):
    from graphs import daily_pipeline_v2
    from services import allocator_contract_guard, pipeline_progress

    captured_callbacks: list[dict] = []

    async def fake_report(*args, **kwargs):
        return None

    async def fake_callback(payload):
        captured_callbacks.append(dict(payload))

    async def fake_subtasks(*args, **kwargs):
        return None

    fake_result = {
        "status": pipeline_result_status,
        "metrics": {
            "predictions_written": 10,
            "recommendations_updated": 5,
            "recommendation_seed_rows": 5,
            "llm_reasons_count": 0,
            "dataset_snapshot_export": {"status": "skipped"},
            "async_modal_prediction": {"status": "triggered", "function_call_id": "fc-1"},
            "sequence_input_summary": {
                "status": "ready",
                "sequence_dataset_meta": {
                    "capture_id": "capture-671",
                    "decision_date": DAY,
                    "adj_open_null_count": null_count,
                    "adj_open_null_symbol_count": 2 if null_count else 0,
                    "adj_open_null_symbols_sample": ["2330", "2317"] if null_count else [],
                },
            },
        },
        "errors": [],
    }

    async def fake_run_pipeline(*args, **kwargs):
        return fake_result

    monkeypatch.setenv("PIPELINE_RUN_DATE", DAY)
    monkeypatch.setenv("PIPELINE_PARENT_RUN_ID", "run-671")
    monkeypatch.setenv("PIPELINE_MODAL_PREDICTION_CALLBACK_ENABLED", "1" if pipeline_result_status == "deferred" else "0")
    for flag in (
        "PIPELINE_SAVED_L2_RESUME_MODE",
        "PIPELINE_SAVED_PRE_L2_RESUME_MODE",
        "PIPELINE_INPUT_CONTINUATION_MODE",
        "PIPELINE_PREMARKET_RESUME_MODE",
        "PIPELINE_MODAL_CONTINUATION_MODE",
        "PIPELINE_SNAPSHOT_RECOVERY_MODE",
    ):
        monkeypatch.setenv(flag, "0")

    monkeypatch.setattr(allocator_contract_guard, "assert_allocator_contract_run_date", lambda *a, **kw: None)
    monkeypatch.setattr(pipeline_progress, "report", fake_report)
    monkeypatch.setattr(pipeline_job_main, "_callback_worker", fake_callback)
    monkeypatch.setattr(pipeline_job_main, "_emit_subtask_callbacks", fake_subtasks)
    monkeypatch.setattr(daily_pipeline_v2, "run_pipeline_v2", fake_run_pipeline)
    monkeypatch.setattr(daily_pipeline_v2, "run_pipeline_v2_until_modal_prediction_spawn", fake_run_pipeline)

    rc = asyncio.run(pipeline_job_main._run())

    assert rc == 0
    assert len(captured_callbacks) == 1
    payload = captured_callbacks[0]
    assert payload["task"] == "pipeline"
    assert payload["status"] == expected_callback_status
    if expect_alert:
        assert payload["sequence_adj_open_null"] == {
            "adj_open_null_count": null_count,
            "affected_symbol_count": 2,
            "symbols_sample": ["2330", "2317"],
            "capture_id": "capture-671",
            "decision_date": DAY,
        }
        assert f"adj_open_null={null_count}" in payload["summary"]
    else:
        assert "sequence_adj_open_null" not in payload
        assert "adj_open_null=" not in payload["summary"]
