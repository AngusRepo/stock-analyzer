from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from services import backtest_corporate_export, backtest_state, dataset_snapshot_exporter as exporter, retention_history


class CapturingComputeWriter:
    """Test-only fake for `_open_compute_writer` that preserves the legacy `_write_compute_snapshot` shape."""

    def __init__(self, req):
        self.req = req
        self.components: dict[str, pl.DataFrame] = {}

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def write(self, name: str, df: pl.DataFrame):
        self.components[name] = df
        return {"name": name, "row_count": len(df)}

    def finish(self, *, schema_version: str, d1_query_counts: dict, started: float):
        return {
            "req": self.req,
            "schema_version": schema_version,
            "components": self.components,
            "d1_query_counts": d1_query_counts,
            "started": started,
        }


class _FakeBlob:
    def __init__(self, bucket: _FakeBucket, name: str):
        self._bucket = bucket
        self.name = name

    def upload_from_filename(self, filename: str, content_type: str | None = None):
        payload = Path(filename).read_bytes()
        self._bucket.upload_count += 1
        if self._bucket.fail_on_upload is not None and self._bucket.upload_count == self._bucket.fail_on_upload:
            raise self._bucket.fail_exc
        self._bucket.uploads[self.name] = payload


class _FakeBucket:
    name = "stockvision-test-bucket"

    def __init__(self, *, fail_on_upload: int | None = None, fail_exc: Exception | None = None):
        self.uploads: dict[str, bytes] = {}
        self.upload_count = 0
        self.fail_on_upload = fail_on_upload
        self.fail_exc = fail_exc or RuntimeError("gcs_upload_failed")

    def blob(self, object_name: str) -> _FakeBlob:
        return _FakeBlob(self, object_name)


def _install_fake_sources(
    monkeypatch,
    *,
    events: list[tuple[str, str]] | None = None,
    empty_stocks: bool = False,
    empty_prices: bool = False,
    empty_signals: bool = False,
    with_corporate_history: bool = False,
    bucket: _FakeBucket | None = None,
    manifests: list[dict] | None = None,
    tmp_dir: Path | None = None,
):
    stocks_df = (
        pl.DataFrame(schema={"id": pl.Int64, "symbol": pl.Utf8, "market": pl.Utf8})
        if empty_stocks
        else pl.DataFrame({"id": [1], "symbol": ["2330"], "market": ["TWSE"]})
    )
    prices_df = (
        pl.DataFrame(schema={"stock_id": pl.Int64, "date": pl.Utf8, "close": pl.Float64})
        if empty_prices
        else pl.DataFrame({"stock_id": [1], "date": ["2026-10-07"], "close": [100.0]})
    )
    generic_df = pl.DataFrame({"stock_id": [1], "date": ["2026-10-07"], "val": [1.0]})
    chips_df = pl.DataFrame({"symbol": ["2330"], "date": ["2026-10-07"], "foreign_net": [10]})
    broker_df = pl.DataFrame(
        {
            "symbol": ["2330"],
            "date": ["2026-10-07"],
            "market_segment": ["TWSE"],
            "net_shares": [100],
            "estimated_amount": [10000.0],
            "broker_count": [3],
            "concentration": [0.2],
            "as_of_date": ["2026-10-07"],
        }
    )
    signals_df = (
        pl.DataFrame()
        if empty_signals
        else pl.DataFrame(
            {
                "id": [2],
                "stock_id": [1],
                "generated_at": ["2026-10-07T13:00:00Z"],
                "prediction_date": ["2026-10-07"],
                "trade_signal": ["BUY"],
                "direction_accuracy": [0.65],
                "entry_price": [100.0],
                "stop_loss": [95.0],
                "target1": [110.0],
                "target2": [120.0],
                "forecast_data": ['{"hot":true}'],
            }
        )
    )
    other_query_calls: list[str] = []

    def record(kind: str, name: str):
        if events is not None:
            events.append((kind, name))

    def fake_stocks(*args):
        record("query", "stocks")
        return stocks_df

    def fake_prices(*args):
        record("query", "prices")
        return prices_df, 1

    def fake_date_range(sql: str, *args, **kwargs):
        if "FROM technical_indicators" in sql:
            other_query_calls.append("indicators")
            record("query", "indicators")
            return generic_df, 1
        if "FROM chip_data" in sql:
            other_query_calls.append("chips")
            record("query", "chips")
            return chips_df, 1
        if "FROM canonical_broker_flow_daily" in sql:
            other_query_calls.append("broker_flows")
            record("query", "broker_flows")
            return broker_df, 1
        if "FROM predictions" in sql:
            other_query_calls.append("signals")
            record("query", "signals")
            return signals_df, 1
        raise AssertionError(f"Unexpected SQL: {sql}")

    def make_single(name: str, df: pl.DataFrame):
        def _fn(*args):
            other_query_calls.append(name)
            record("query", name)
            return df
        return _fn

    def make_pair(name: str, df: pl.DataFrame):
        def _fn(*args):
            other_query_calls.append(name)
            record("query", name)
            return df, 1
        return _fn

    monkeypatch.setattr(exporter, "_query_active_stocks", fake_stocks)
    monkeypatch.setattr(exporter, "_query_prices", fake_prices)
    monkeypatch.setattr(exporter, "_query_date_range", fake_date_range)
    monkeypatch.setattr(exporter, "_query_market_risk", make_single("market_risk", pl.DataFrame({"date": ["2026-10-07"]})))
    monkeypatch.setattr(exporter, "_query_sentiment_scores", make_pair("sentiment", pl.DataFrame({"stock_id": [1], "date": ["2026-10-07"], "score": [0.5]})))
    monkeypatch.setattr(exporter, "_query_monthly_revenue", make_single("monthly_revenue", pl.DataFrame({"stock_id": [1], "date": ["2026-10-07"], "revenue_yoy": [0.1]})))
    monkeypatch.setattr(exporter, "_query_canonical_fundamentals", make_single("canonical_fundamentals", pl.DataFrame({"stock_id": [1], "available_date": ["2026-10-07"], "eps": [5.0]})))
    monkeypatch.setattr(exporter, "_query_margin_data", make_pair("margin_data", pl.DataFrame({"stock_id": [1], "date": ["2026-10-07"], "margin_balance": [10]})))
    monkeypatch.setattr(exporter, "_query_shareholding", make_pair("shareholding", pl.DataFrame({"stock_id": [1], "date": ["2026-10-07"], "retail_pct": [0.3]})))

    def fake_market_query(sql: str, params):
        if "FROM us_market_signals" in sql:
            other_query_calls.append("us_market_signals")
            record("query", "us_market_signals")
            return [{"date": "2026-10-07", "vix_close": 18.0}]
        if "FROM market_breadth" in sql:
            other_query_calls.append("market_breadth")
            record("query", "market_breadth")
            return [{"date": "2026-10-07", "advancers": 500}]
        raise AssertionError(f"Unexpected MARKET SQL: {sql}")

    def fake_paper_query(sql: str, params):
        other_query_calls.append("corporate_source_records")
        record("query", "corporate_source_records")
        return [{"session_date": "2026-10-07"}]

    monkeypatch.setattr(exporter, "MARKET_D1_CLIENT", SimpleNamespace(query=fake_market_query))
    monkeypatch.setattr(exporter, "client_for_domain", lambda domain: SimpleNamespace(query=fake_paper_query))
    monkeypatch.setattr(
        backtest_corporate_export,
        "export_original_corporate_records",
        lambda days: pl.DataFrame({"session_date": days or ["2026-10-07"]}),
    )

    def fake_regime(end_date, client):
        other_query_calls.append("market_regime_state")
        record("query", "market_regime_state")
        return [
            {
                "date": "2026-10-07",
                "regime": "bull",
                "confidence": 0.9,
                "bull_prob": 0.9,
                "sideways_prob": 0.05,
                "bear_prob": 0.05,
                "recorded_at": "2026-10-07T13:00:00Z",
            }
        ]

    def fake_verified(start_date, end_date):
        other_query_calls.append("verified_predictions")
        record("query", "verified_predictions")
        return [{"generated_at": "2026-10-07T13:00:00Z", "verified_at": "2026-10-08T13:00:00Z", "direction_correct": 1}]

    monkeypatch.setattr(backtest_state, "load_regime_observations", fake_regime)
    monkeypatch.setattr(backtest_state, "load_verified_predictions", fake_verified)

    def fake_archived(*args, **kwargs):
        if empty_signals:
            return iter([])
        return iter(
            [
                {
                    "id": 1,
                    "stock_id": 1,
                    "generated_at": "2026-10-06T13:00:00Z",
                    "prediction_date": "2026-10-06",
                    "trade_signal": "HOLD",
                    "direction_accuracy": 0.6,
                    "entry_price": 99.0,
                    "stop_loss": 94.0,
                    "target1": 108.0,
                    "target2": 115.0,
                    "forecast_data": '{"cold":true}',
                }
            ]
        )

    monkeypatch.setattr(retention_history, "archived_predictions", fake_archived)

    if with_corporate_history:
        import services.research_corporate_history as corp_hist

        history_df = pl.DataFrame({"symbol": ["2330"], "effective_date": ["2026-10-07"], "event_type": ["dividend"]})
        monkeypatch.setattr(corp_hist, "load_history_artifact", lambda path, checksum: history_df)

        def fake_validate(frame, *, days, symbols):
            record("validate_history", ",".join(days))

        monkeypatch.setattr(corp_hist, "validate_history_coverage", fake_validate)

    fake_bucket = bucket if bucket is not None else _FakeBucket()
    monkeypatch.setattr(exporter, "_gcs_client_bucket", lambda: (fake_bucket, fake_bucket.name))

    recorded_manifests = manifests if manifests is not None else []

    def fake_upsert(manifest: dict):
        recorded_manifests.append(manifest)
        return {"success": True}

    monkeypatch.setattr(exporter, "upsert_dataset_snapshot_manifest", fake_upsert)

    if tmp_dir is not None:
        class _FixedTempDir:
            def __enter__(self):
                return str(tmp_dir)

            def __exit__(self, exc_type, exc, tb):
                return False

        monkeypatch.setattr(exporter, "_temporary_directory", lambda prefix: _FixedTempDir())

    monkeypatch.delenv("CLOUD_RUN_TASK_ATTEMPT", raising=False)
    return fake_bucket, recorded_manifests, other_query_calls


# (a) 逐表釋放順序 + corporate history 驗證後才寫 stocks/prices
def test_streaming_export_interleaves_query_and_write_per_table(monkeypatch):
    events: list[tuple[str, str]] = []
    _install_fake_sources(monkeypatch, events=events, with_corporate_history=True)

    orig_open = exporter._open_compute_writer

    def spy_open(req):
        writer = orig_open(req)
        orig_write = writer.write

        def spy_write(name: str, df: pl.DataFrame):
            result = orig_write(name, df)
            events.append(("write", name))
            return result

        writer.write = spy_write
        return writer

    monkeypatch.setattr(exporter, "_open_compute_writer", spy_open)

    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="stream-order-run",
        include_signals=True,
        corporate_history_path="/fake/corp.parquet",
        corporate_history_checksum="sha256:fake",
    )
    exporter.export_backtest_dataset_snapshot(req)

    expected_events = [
        ("query", "stocks"),
        ("query", "prices"),
        ("validate_history", "2026-10-07"),
        ("write", "stocks"),
        ("write", "prices"),
        ("write", "corporate_history_records"),
        ("query", "indicators"),
        ("write", "indicators"),
        ("query", "chips"),
        ("write", "chips"),
        ("query", "broker_flows"),
        ("write", "broker_flows"),
        ("query", "market_risk"),
        ("write", "market_risk"),
        ("query", "sentiment"),
        ("write", "sentiment"),
        ("query", "monthly_revenue"),
        ("write", "monthly_revenue"),
        ("query", "canonical_fundamentals"),
        ("write", "canonical_fundamentals"),
        ("query", "margin_data"),
        ("write", "margin_data"),
        ("query", "shareholding"),
        ("write", "shareholding"),
        ("query", "us_market_signals"),
        ("write", "us_market_signals"),
        ("query", "corporate_source_records"),
        ("write", "corporate_source_records"),
        ("query", "market_breadth"),
        ("write", "market_breadth"),
        ("query", "market_regime_state"),
        ("write", "market_regime_state"),
        ("query", "verified_predictions"),
        ("write", "verified_predictions"),
        ("query", "signals"),
        ("write", "signals"),
    ]
    assert events == expected_events


# (b) manifest 最後寫：signals 為空、GCS 上傳第 5 次失敗
def test_manifest_not_written_when_signals_empty(monkeypatch, caplog):
    _, manifests, _ = _install_fake_sources(monkeypatch, empty_signals=True)
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="empty-signals-run",
        include_signals=True,
    )
    with caplog.at_level(logging.WARNING, logger=exporter.__name__):
        with pytest.raises(RuntimeError, match="^dataset_export_no_ensemble_signals$"):
            exporter.export_backtest_dataset_snapshot(req)
    assert len(manifests) == 0
    assert any("[DatasetSnapshotExport] aborted prefix=" in rec.message for rec in caplog.records)


def test_manifest_not_written_and_same_exception_reraised_on_5th_upload(monkeypatch, caplog):
    boom = RuntimeError("gcs_503_injected")
    bucket = _FakeBucket(fail_on_upload=5, fail_exc=boom)
    _, manifests, _ = _install_fake_sources(monkeypatch, bucket=bucket)
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="upload-fail-run",
        include_signals=True,
    )
    with caplog.at_level(logging.WARNING, logger=exporter.__name__):
        with pytest.raises(RuntimeError) as exc_info:
            exporter.export_backtest_dataset_snapshot(req)
    assert exc_info.value is boom
    assert len(manifests) == 0
    assert any(
        "[DatasetSnapshotExport] aborted prefix=datasets/backtest_dataset/business_date=2026-10-07/run_id=upload-fail-run uploaded=4"
        in rec.message
        for rec in caplog.records
    )


# (c) 空的 stocks/prices 提早 raise（不碰 GCS、不讀其他 15 表；保留 corporate_history_export_calendar_empty 優先序）
@pytest.mark.parametrize(
    ("empty_stocks", "empty_prices", "expected_msg"),
    [
        (True, False, "dataset_export_no_stocks"),
        (False, True, "dataset_export_no_prices"),
    ],
)
def test_empty_stocks_or_prices_raises_early_before_gcs_and_other_queries(
    monkeypatch, empty_stocks, empty_prices, expected_msg
):
    bucket, manifests, other_queries = _install_fake_sources(
        monkeypatch, empty_stocks=empty_stocks, empty_prices=empty_prices
    )
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="empty-early-run",
        include_signals=True,
    )
    with pytest.raises(RuntimeError, match=f"^{expected_msg}$"):
        exporter.export_backtest_dataset_snapshot(req)
    assert bucket.upload_count == 0
    assert other_queries == []
    assert manifests == []


def test_corporate_history_calendar_empty_still_precedes_no_prices(monkeypatch):
    bucket, manifests, other_queries = _install_fake_sources(
        monkeypatch, empty_prices=True, with_corporate_history=True
    )
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="corp-empty-prices-run",
        include_signals=True,
        corporate_history_path="/fake/corp.parquet",
        corporate_history_checksum="sha256:fake",
    )
    with pytest.raises(ValueError, match="^corporate_history_export_calendar_empty$"):
        exporter.export_backtest_dataset_snapshot(req)
    assert bucket.upload_count == 0
    assert other_queries == []
    assert manifests == []


# (d) attempt prefix
def test_retry_attempt_appends_attempt_suffix_and_preserves_snapshot_id_and_shared_price_uri(monkeypatch):
    bucket, manifests, _ = _install_fake_sources(monkeypatch)
    monkeypatch.setenv("CLOUD_RUN_TASK_ATTEMPT", "1")
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="run-x",
        include_signals=True,
    )
    result = exporter.export_daily_research_snapshots(req)

    expected_prefix = "datasets/backtest_dataset/business_date=2026-10-07/run_id=run-x/attempt=1"
    expected_uri = f"gs://{bucket.name}/{expected_prefix}"

    assert len(bucket.uploads) == 17
    assert all(obj.startswith(expected_prefix + "/") for obj in bucket.uploads)

    assert len(manifests) == 2
    backtest_manifest, price_manifest = manifests
    assert backtest_manifest["snapshot_id"] == "backtest_dataset:2026-10-07:run-x"
    assert price_manifest["snapshot_id"] == "price_history:2026-10-07:run-x"
    assert backtest_manifest["gcs_uri"] == expected_uri
    assert price_manifest["gcs_uri"] == expected_uri
    assert result["snapshots"]["price_history"]["snapshot"]["gcs_uri"] == expected_uri


@pytest.mark.parametrize("raw_attempt", [None, "", "0", "abc", "-1"])
def test_non_positive_or_invalid_attempt_keeps_base_prefix_verbatim(monkeypatch, raw_attempt):
    bucket, manifests, _ = _install_fake_sources(monkeypatch)
    if raw_attempt is None:
        monkeypatch.delenv("CLOUD_RUN_TASK_ATTEMPT", raising=False)
    else:
        monkeypatch.setenv("CLOUD_RUN_TASK_ATTEMPT", raw_attempt)
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="run-base",
        include_signals=False,
    )
    exporter.export_backtest_dataset_snapshot(req)
    expected_prefix = "datasets/backtest_dataset/business_date=2026-10-07/run_id=run-base"
    assert all(obj.startswith(expected_prefix + "/") for obj in bucket.uploads)
    assert all("/attempt=" not in obj for obj in bucket.uploads)
    assert manifests[0]["gcs_uri"] == f"gs://{bucket.name}/{expected_prefix}"


def test_custom_gcs_prefix_also_receives_attempt_suffix(monkeypatch):
    bucket, manifests, _ = _install_fake_sources(monkeypatch)
    monkeypatch.setenv("CLOUD_RUN_TASK_ATTEMPT", "2")
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        gcs_prefix="custom/backtest/path/",
        producer_run_id="run-custom",
        include_signals=False,
    )
    exporter.export_backtest_dataset_snapshot(req)
    assert manifests[0]["gcs_uri"] == f"gs://{bucket.name}/custom/backtest/path/attempt=2"
    assert all(obj.startswith("custom/backtest/path/attempt=2/") for obj in bucket.uploads)


# (e) component_meta 順序 + unknown component raise
def test_component_meta_and_metadata_json_preserve_exact_key_order(monkeypatch):
    _, manifests, _ = _install_fake_sources(monkeypatch, with_corporate_history=True)
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="order-run",
        include_signals=True,
        corporate_history_path="/fake/corp.parquet",
        corporate_history_checksum="sha256:fake",
    )
    result = exporter.export_backtest_dataset_snapshot(req)

    expected = list(exporter._BACKTEST_COMPONENT_ORDER)
    assert list(result["component_meta"].keys()) == expected
    metadata = json.loads(manifests[0]["metadata_json"])
    assert list(metadata["components"].keys()) == expected
    assert list(metadata["component_meta"].keys()) == expected


def test_unknown_component_raises_in_finish(monkeypatch):
    _install_fake_sources(monkeypatch)
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="unknown-comp-run",
    )
    with exporter._open_compute_writer(req) as writer:
        writer.write("unexpected_table", pl.DataFrame({"x": [1]}))
        with pytest.raises(ValueError, match="^dataset_export_component_unknown:unexpected_table$"):
            writer.finish(schema_version="backtest-dataset-parquet-v2", d1_query_counts={}, started=0.0)


# (f) tmp 清空 + meta['bytes'] 與實際上傳一致
def test_tmp_dir_has_no_parquet_after_each_write_and_bytes_match_upload(monkeypatch, tmp_path):
    bucket, _, _ = _install_fake_sources(monkeypatch, tmp_dir=tmp_path)
    orig_open = exporter._open_compute_writer
    checked_components: list[str] = []

    def checking_open(req):
        writer = orig_open(req)
        orig_write = writer.write

        def checking_write(name: str, df: pl.DataFrame):
            meta = orig_write(name, df)
            assert list(tmp_path.glob("*.parquet")) == []
            obj_name = meta["gcs_uri"].removeprefix(f"gs://{bucket.name}/")
            uploaded = bucket.uploads[obj_name]
            assert meta["bytes"] == len(uploaded)
            assert meta["content_checksum"] == f"sha256:{hashlib.sha256(uploaded).hexdigest()}"
            checked_components.append(name)
            return meta

        writer.write = checking_write
        return writer

    monkeypatch.setattr(exporter, "_open_compute_writer", checking_open)
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="tmp-check-run",
        include_signals=True,
    )
    exporter.export_backtest_dataset_snapshot(req)
    assert len(checked_components) == 17


# (g) 重複名稱 raise
def test_duplicate_component_write_raises(monkeypatch):
    _install_fake_sources(monkeypatch)
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="dup-comp-run",
    )
    df = pl.DataFrame({"id": [1]})
    with exporter._open_compute_writer(req) as writer:
        writer.write("stocks", df)
        with pytest.raises(ValueError, match="^dataset_export_component_duplicate:stocks$"):
            writer.write("stocks", df)


# Per-table memory log line (D6) and manifest purity
def test_per_table_memory_log_emitted_and_not_leaked_to_manifest(monkeypatch, caplog):
    _, manifests, _ = _install_fake_sources(monkeypatch)
    req = exporter.DatasetSnapshotExportRequest(
        business_date="2026-10-07",
        start_date="2026-10-01",
        end_date="2026-10-07",
        producer_run_id="log-check-run",
        include_signals=True,
    )
    with caplog.at_level(logging.INFO, logger=exporter.__name__):
        result = exporter.export_backtest_dataset_snapshot(req)

    comp_logs = [rec.message for rec in caplog.records if rec.message.startswith("[DatasetSnapshotExport] component=")]
    assert len(comp_logs) == 17
    for line in comp_logs:
        assert "rows=" in line
        assert "estimated_bytes=" in line
        assert "parquet_bytes=" in line
        assert "memory=" in line

    raw_manifest = json.dumps(manifests[0])
    assert "estimated_bytes" not in raw_manifest
    assert "parquet_bytes" not in raw_manifest
    assert "process_peak_bytes" not in raw_manifest
    assert "estimated_bytes" not in json.dumps(result["component_meta"])


# ---------------------------------------------------------------------------
# Card #823 S-1: Batched cold archive conversion with explicit schema
# ---------------------------------------------------------------------------


def _normalize_manifest_for_parity(manifest: dict) -> dict:
    out = {k: v for k, v in manifest.items() if k != "metadata_json"}
    meta = json.loads(manifest["metadata_json"])
    meta.pop("exported_at", None)
    # Intentionally omit sort_keys so component key order regressions are caught.
    out["metadata_json_normalized"] = json.dumps(meta, ensure_ascii=False)
    return out


def _make_s1_signals_fixture(*, hot_rows: int, cold_rows: int, null_da_prefix: int, pad_len: int):
    pad_h = "h" * pad_len
    pad_c = "c" * pad_len
    hot_df = (
        pl.DataFrame()
        if hot_rows == 0
        else pl.DataFrame(
            {
                "id": [cold_rows + i + 1 for i in range(hot_rows)],
                "stock_id": [(i % 5) + 1 for i in range(hot_rows)],
                "generated_at": [f"2026-10-07T13:{(i % 60):02d}:00Z" for i in range(hot_rows)],
                "prediction_date": ["2026-10-07"] * hot_rows,
                "trade_signal": [["BUY", "HOLD", "SELL"][i % 3] for i in range(hot_rows)],
                "direction_accuracy": [0.5 + (i % 40) * 0.01 for i in range(hot_rows)],
                "entry_price": [100.0 + (i % 25) * 0.5 for i in range(hot_rows)],
                "stop_loss": [95.0 + (i % 10) * 0.25 for i in range(hot_rows)],
                "target1": [110.0 + (i % 15) * 0.5 for i in range(hot_rows)],
                "target2": [120.0 + (i % 15) * 0.5 for i in range(hot_rows)],
                "forecast_data": [f'{{"id":{cold_rows + i + 1},"src":"hot","p":"{pad_h}"}}' for i in range(hot_rows)],
            }
        )
    )

    def iter_cold():
        dates = ("2026-10-01", "2026-10-02", "2026-10-05")
        sigs = ("BUY", "HOLD", "SELL")
        for i in range(cold_rows):
            rid = i + 1
            d = dates[i % 3]
            yield {
                "id": rid,
                "stock_id": (i % 5) + 1,
                "generated_at": f"{d}T13:{(i % 60):02d}:00Z",
                "prediction_date": d,
                "trade_signal": sigs[i % 3],
                "direction_accuracy": None if i < null_da_prefix else round(0.51 + (i % 35) * 0.01, 4),
                "entry_price": 98.0 + (i % 20) * 0.5,
                "stop_loss": None if i % 7 == 0 else 92.0 + (i % 10) * 0.25,
                "target1": 108.0 + (i % 10) * 0.5,
                "target2": 118.0 + (i % 10) * 0.5,
                "forecast_data": f'{{"id":{rid},"src":"cold","p":"{pad_c}"}}',
            }

    return hot_df, iter_cold


def _legacy_merge_signals(hot_signals: pl.DataFrame, cold_rows) -> pl.DataFrame:
    """Pre-S-1 reference algorithm: materialize cold list[dict] + _frame + diagonal_relaxed."""
    all_cols = list(exporter._ENSEMBLE_SIGNAL_ALL_COLUMNS)
    cold = [{key: row.get(key) for key in all_cols} for row in cold_rows]
    if cold:
        frames = [frame for frame in (hot_signals, exporter._frame(cold)) if not frame.is_empty()]
        return pl.concat(frames, how="diagonal_relaxed")
    return hot_signals


@pytest.mark.parametrize(
    ("variant", "hot_rows", "cold_rows", "null_da_prefix", "pad_len", "include_signals", "with_corp"),
    [
        # V1: balanced export_daily_research_snapshots (backtest_dataset + price_history)
        ("V1", 30, 45, 25, 64, True, False),
        # V2: include_signals=False (inference-input path)
        ("V2", 0, 0, 0, 0, False, False),
        # V3: signals-heavy with full-batch all-None direction_accuracy segment (tasks 2.0.2 / 2.2.1)
        ("V3", 40, 120, 45, 512, True, False),
        # V3_corp: corporate_history_records path (ga_research_dataset)
        ("V3_corp", 25, 45, 25, 64, True, True),
    ],
)
def test_s1_signals_batched_export_byte_identical_across_v1_v2_v3(
    monkeypatch,
    variant,
    hot_rows,
    cold_rows,
    null_da_prefix,
    pad_len,
    include_signals,
    with_corp,
):
    # Use a small batch size so multiple cold batches (including >=2 all-None direction_accuracy
    # batches in V1/V3) are exercised deterministically in unit tests.
    monkeypatch.setattr(exporter, "_ENSEMBLE_SIGNAL_COLD_BATCH_ROWS", 20)
    hot_df, iter_cold = _make_s1_signals_fixture(
        hot_rows=hot_rows,
        cold_rows=cold_rows,
        null_da_prefix=null_da_prefix,
        pad_len=pad_len,
    )

    def run_export(*, use_legacy: bool):
        bucket = _FakeBucket()
        manifests: list[dict] = []
        _install_fake_sources(
            monkeypatch,
            bucket=bucket,
            manifests=manifests,
            with_corporate_history=with_corp,
        )
        orig_date_range = exporter._query_date_range

        def patched_date_range(sql: str, *args, **kwargs):
            if "FROM predictions" in sql:
                return hot_df.clone(), 1
            return orig_date_range(sql, *args, **kwargs)

        monkeypatch.setattr(exporter, "_query_date_range", patched_date_range)
        monkeypatch.setattr(retention_history, "archived_predictions", lambda *a, **k: iter_cold())
        if use_legacy:
            monkeypatch.setattr(
                exporter,
                "_merge_archived_ensemble_signals",
                lambda hot, cold, **kw: _legacy_merge_signals(hot, cold),
            )

        req_kwargs = dict(
            business_date="2026-10-07",
            start_date="2026-10-01",
            end_date="2026-10-07",
            producer_run_id=f"s1-parity-{variant}",
            include_signals=include_signals,
        )
        if with_corp:
            req = exporter.DatasetSnapshotExportRequest(
                **req_kwargs,
                corporate_history_path="/fake/corp.parquet",
                corporate_history_checksum="sha256:fake",
            )
            res = exporter.export_backtest_dataset_snapshot(req)
            d1_counts = res["d1_query_counts"]
        elif include_signals:
            req = exporter.DatasetSnapshotExportRequest(**req_kwargs)
            res = exporter.export_daily_research_snapshots(req)
            d1_counts = {
                "backtest_dataset": res["snapshots"]["backtest_dataset"]["d1_query_counts"],
                "price_history": res["snapshots"]["price_history"]["d1_query_counts"],
            }
        else:
            req = exporter.DatasetSnapshotExportRequest(**req_kwargs)
            res = exporter.export_backtest_dataset_snapshot(req)
            d1_counts = res["d1_query_counts"]

        return {
            "uploads": dict(bucket.uploads),
            "manifests": [_normalize_manifest_for_parity(m) for m in manifests],
            "d1_query_counts": d1_counts,
        }

    s1_out = run_export(use_legacy=False)
    legacy_out = run_export(use_legacy=True)

    assert sorted(s1_out["uploads"].keys()) == sorted(legacy_out["uploads"].keys())
    for obj_name, s1_bytes in s1_out["uploads"].items():
        legacy_bytes = legacy_out["uploads"][obj_name]
        assert s1_bytes == legacy_bytes, f"{variant} parquet bytes drifted for {obj_name}"
        assert hashlib.sha256(s1_bytes).hexdigest() == hashlib.sha256(legacy_bytes).hexdigest()
    assert s1_out["manifests"] == legacy_out["manifests"]
    assert s1_out["d1_query_counts"] == legacy_out["d1_query_counts"]


def test_s1_signals_cold_streaming_never_retains_full_list_of_dicts(monkeypatch):
    hot_df, iter_cold = _make_s1_signals_fixture(hot_rows=5, cold_rows=45, null_da_prefix=25, pad_len=32)
    yielded = 0

    def tracked_cold():
        nonlocal yielded
        for row in iter_cold():
            yielded += 1
            yield row

    batch_observations: list[tuple[int, int, dict]] = []
    orig_build = exporter._build_signals_cold_batch_frame

    def spy_build(batch_columns, schema):
        batch_len = len(batch_columns["id"])
        batch_observations.append((batch_len, yielded, dict(schema) if schema is not None else {}))
        return orig_build(batch_columns, schema)

    monkeypatch.setattr(exporter, "_build_signals_cold_batch_frame", spy_build)
    merged = exporter._merge_archived_ensemble_signals(hot_df, tracked_cold(), batch_rows=10)

    assert len(merged) == 50
    assert [obs[0] for obs in batch_observations] == [10, 10, 10, 10, 5]
    # Lazy streaming proof: when batch 1 is converted, only 10 rows have been pulled from the generator.
    assert [obs[1] for obs in batch_observations] == [10, 20, 30, 40, 45]
    for _, _, seen_schema in batch_observations:
        assert seen_schema == dict(exporter._ENSEMBLE_SIGNAL_DEFAULT_SCHEMA)


def test_s1_signals_schema_resolution_handles_empty_hot_and_null_or_int_hot_columns(tmp_path):
    # Case A: hot_signals is empty; cold has all-None direction_accuracy batch followed by float batch.
    _, iter_cold = _make_s1_signals_fixture(hot_rows=0, cold_rows=45, null_da_prefix=25, pad_len=32)
    s1_empty_hot = (
        exporter._merge_archived_ensemble_signals(pl.DataFrame(), iter_cold(), batch_rows=20)
        .sort(["stock_id", "generated_at", "id"])
        .select(list(exporter._ENSEMBLE_SIGNAL_COLUMNS))
    )
    legacy_empty_hot = (
        _legacy_merge_signals(pl.DataFrame(), iter_cold())
        .sort(["stock_id", "generated_at", "id"])
        .select(list(exporter._ENSEMBLE_SIGNAL_COLUMNS))
    )
    p1, p2 = tmp_path / "s1_empty_hot.parquet", tmp_path / "legacy_empty_hot.parquet"
    s1_empty_hot.write_parquet(p1)
    legacy_empty_hot.write_parquet(p2)
    assert p1.read_bytes() == p2.read_bytes()
    assert s1_empty_hot.schema["direction_accuracy"] == pl.Float64

    # Case B: hot_signals has Null direction_accuracy and Int64 entry_price; cold has fractional floats.
    hot_edge = pl.DataFrame(
        {
            "id": [10],
            "stock_id": [1],
            "generated_at": ["2026-10-07T13:00:00Z"],
            "prediction_date": ["2026-10-07"],
            "trade_signal": ["BUY"],
            "direction_accuracy": [None],
            "entry_price": [100],
            "stop_loss": [95],
            "target1": [110],
            "target2": [120],
            "forecast_data": ['{"hot":true}'],
        }
    )
    cold_edge = [
        {
            "id": 1,
            "stock_id": 1,
            "generated_at": "2026-10-01T13:00:00Z",
            "prediction_date": "2026-10-01",
            "trade_signal": "HOLD",
            "direction_accuracy": 0.65,
            "entry_price": 99.5,
            "stop_loss": 94.25,
            "target1": 108.75,
            "target2": 115.5,
            "forecast_data": '{"cold":true}',
        }
    ]
    merged_edge = exporter._merge_archived_ensemble_signals(hot_edge, iter(cold_edge), batch_rows=20).sort("id")
    assert merged_edge.schema["direction_accuracy"] == pl.Float64
    assert merged_edge.schema["entry_price"] == pl.Float64
    assert merged_edge["direction_accuracy"].to_list() == [0.65, None]
    assert merged_edge["entry_price"].to_list() == [99.5, 100.0]

    # Case C: empty cold iterator returns hot frame unchanged.
    same = exporter._merge_archived_ensemble_signals(hot_edge, iter(()), batch_rows=20)
    assert same is hot_edge


def test_s1_dropping_explicit_schema_fails_on_v3_all_none_batch_mutation(monkeypatch):
    """Mutation guard (tasks 2.2.3): removing S-1's explicit schema MUST turn V3 red."""
    monkeypatch.setattr(exporter, "_ENSEMBLE_SIGNAL_COLD_BATCH_ROWS", 20)
    hot_df, iter_cold = _make_s1_signals_fixture(hot_rows=20, cold_rows=60, null_da_prefix=25, pad_len=64)

    # First prove the unmutated S-1 path succeeds and preserves Float64 direction_accuracy.
    ok_df = exporter._merge_archived_ensemble_signals(hot_df, iter_cold(), batch_rows=20)
    assert len(ok_df) == 80
    assert ok_df.schema["direction_accuracy"] == pl.Float64

    # Now mutate S-1 by dropping the explicit schema argument when building cold batches.
    monkeypatch.setattr(
        exporter,
        "_build_signals_cold_batch_frame",
        lambda batch_columns, schema: pl.DataFrame(batch_columns),
    )
    with pytest.raises(pl.exceptions.SchemaError, match="direction_accuracy"):
        exporter._merge_archived_ensemble_signals(hot_df, iter_cold(), batch_rows=20)
