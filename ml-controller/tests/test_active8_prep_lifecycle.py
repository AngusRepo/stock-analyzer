from __future__ import annotations

import asyncio
import hashlib
import io
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
import sys

import pytest
import polars as pl

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'ml-controller'))
sys.path.insert(0, str(ROOT / 'ml-service'))

from services import active8_prep_lifecycle as lifecycle
from services import modal_client, walk_forward_retrain
from routers import retrain_trigger
from app.long_history_sequence_prep import _manifest_checksum as producer_manifest_checksum

TEST_SOURCE_SHA = "0123456789abcdef0123456789abcdef01234567"
os.environ.setdefault("STOCKVISION_SOURCE_SHA", TEST_SOURCE_SHA)


class _Blob:
    def __init__(self, store: dict[str, bytes], name: str):
        self.store = store
        self.name = name

    def exists(self) -> bool:
        return self.name in self.store

    def download_as_bytes(self) -> bytes:
        return self.store[self.name]

    def download_as_text(self) -> str:
        return self.store[self.name].decode("utf-8")

    def upload_from_string(self, value, content_type: str | None = None) -> None:
        del content_type
        self.store[self.name] = value.encode("utf-8") if isinstance(value, str) else bytes(value)


class _Bucket:
    name = 'test-bucket'

    def __init__(self):
        self.store: dict[str, bytes] = {'snapshot/prices.parquet': _price_bytes()}

    def blob(self, name: str) -> _Blob:
        return _Blob(self.store, name)

    def list_blobs(self, prefix: str):
        return [_Blob(self.store, name) for name in sorted(self.store) if name.startswith(prefix)]


def _seal_sequence(bucket: _Bucket, *, date_max: str = "2026-07-24") -> tuple[str, dict]:
    prefix = "universal/sequence_long/runs/finlab-v4-daily-20260724"
    batch_path = f"{prefix}/prep/batch_0.npz"
    bucket.store[batch_path] = b"sequence-batch"
    manifest = {
        "schema_version": "finlab-long-history-sequence-prep-v2",
        "status": "ready",
        "created_at": "2026-07-24T14:00:00+00:00",
        "contract": "sequence_records_v3",
        "output_gcs_prefix": prefix,
        "batch_count": 1,
        "batch_rows": [100],
        "summary": {"date_min": "2025-01-02", "date_max": date_max},
        "output_checksums": {batch_path: hashlib.sha256(bucket.store[batch_path]).hexdigest()},
    }
    manifest["manifest_checksum"] = lifecycle._manifest_checksum(manifest)
    bucket.store[f"{prefix}/prep/sequence_manifest.json"] = json.dumps(manifest).encode("utf-8")
    return prefix, manifest


def _price_bytes():
    buffer = io.BytesIO()
    pl.DataFrame({'date': ['2026-07-23', '2026-07-24']}).write_parquet(buffer)
    return buffer.getvalue()


def _snapshot(*, prefixed_checksum: bool = False, business_date: str = "2026-07-24", start_date: str | None = None) -> dict:
    checksum = "a" * 64
    start_date = start_date or (
        datetime.strptime(business_date, "%Y-%m-%d")
        - timedelta(days=lifecycle.ACTIVE8_COMPUTE_SNAPSHOT_LOOKBACK_DAYS)
    ).date().isoformat()
    return {
        "snapshot_id": "snapshot-20260724",
        "business_date": business_date,
        "checksum": f"sha256:{checksum}" if prefixed_checksum else checksum,
        "manifest_errors": [],
        "metadata_json": json.dumps({
            "start_date": start_date,
            "components": {"prices": "gs://test-bucket/snapshot/prices.parquet"},
            "component_meta": {"prices": {"content_checksum": hashlib.sha256(_price_bytes()).hexdigest()}},
        }),
    }


def _market_query(_sql, params):
    assert params == ["2026-07-25"] * (2 if "canonical_market_index_daily" in _sql else 4)
    if "canonical_market_index_daily" in _sql:
        return [{"trading_date": date, "symbol":"TWOII", "source":"tpex.openapi.tpex_index"}
                for date in ("2026-07-23","2026-07-24")]
    return [
        {"trading_date": "2026-07-23", "price_rows": 1900},
        {"trading_date": "2026-07-24", "price_rows": 1950},
    ]


def test_sequence_manifest_checksum_matches_producer_contract():
    manifest = {
        "schema_version": "finlab-long-history-sequence-prep-v2",
        "status": "ready",
        "contract": "sequence_records_v3",
        "output_gcs_prefix": "universal/sequence_long/runs/example",
        "batch_count": 1,
        "summary": {"date_min": "2025-01-02", "date_max": "2026-07-23"},
        "output_checksums": {"batch_0.npz": "a" * 64},
    }

    assert lifecycle._manifest_checksum(manifest) == producer_manifest_checksum(manifest)

def test_daily_prep_dry_run_resolves_latest_legal_business_date(monkeypatch):
    bucket = _Bucket()
    prefix, manifest = _seal_sequence(bucket)
    monkeypatch.setattr(lifecycle, "latest_dataset_snapshot", lambda **_kwargs: _snapshot())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)

    result = asyncio.run(lifecycle.ensure_active8_daily_prep(
        end_date="2026-07-25", dry_run=True, query_fn=_market_query,
    ))

    assert result["status"] == "dry_run"
    assert result["business_date"] == "2026-07-24"
    assert result["sequence_gcs_prefix"] == prefix
    assert result["sequence_manifest_checksum"] == manifest["manifest_checksum"]
    assert result["source_gcs_prefix"].startswith("universal/oof_forward_prep_v2/2026-07-24-")

def test_daily_prep_accepts_canonical_prefixed_snapshot_checksum(monkeypatch):
    bucket = _Bucket()
    _seal_sequence(bucket)
    monkeypatch.setattr(
        lifecycle,
        "latest_dataset_snapshot",
        lambda **_kwargs: _snapshot(prefixed_checksum=True),
    )
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)

    result = asyncio.run(lifecycle.ensure_active8_daily_prep(
        end_date="2026-07-25", dry_run=True, query_fn=_market_query,
    ))

    assert result["snapshot_checksum"] == "a" * 64
    assert result["source_gcs_prefix"].endswith(f"-aaaaaaaaaaaa-{TEST_SOURCE_SHA[:12]}-{result['sequence_manifest_checksum'][:12]}")


def test_daily_prep_rejects_sequence_behind_snapshot(monkeypatch):
    bucket = _Bucket()
    _seal_sequence(bucket, date_max="2026-07-23")
    monkeypatch.setattr(lifecycle, "latest_dataset_snapshot", lambda **_kwargs: _snapshot())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)

    with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc:
        asyncio.run(lifecycle.ensure_active8_daily_prep(
            end_date="2026-07-25", query_fn=_market_query,
        ))

    assert exc.value.reason == "immutable_sequence_behind_compute_snapshot"


def test_daily_prep_rejects_snapshot_behind_latest_market_session(monkeypatch):
    monkeypatch.setattr(
        lifecycle,
        "latest_dataset_snapshot",
        lambda **_kwargs: _snapshot(business_date="2026-07-23"),
    )

    with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc:
        asyncio.run(lifecycle.ensure_active8_daily_prep(
            end_date="2026-07-25", query_fn=_market_query,
        ))

    assert exc.value.reason == "compute_snapshot_behind_market_session"
    assert exc.value.evidence["expected_business_date"] == "2026-07-24"
    assert exc.value.evidence["snapshot_business_date"] == "2026-07-23"


def test_daily_prep_rejects_short_compute_snapshot_history(monkeypatch):
    snapshot = _snapshot()
    snapshot["metadata_json"] = json.dumps({"start_date": "2026-06-24"})
    monkeypatch.setattr(lifecycle, "latest_dataset_snapshot", lambda **_kwargs: snapshot)

    with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc:
        asyncio.run(lifecycle.ensure_active8_daily_prep(
            end_date="2026-07-25", query_fn=_market_query,
        ))

    assert exc.value.reason == "compute_snapshot_history_insufficient"
    assert exc.value.evidence["snapshot_start_date"] == "2026-06-24"
    assert exc.value.evidence["required_lookback_days"] == 504


def test_daily_prep_builds_feature_and_adjusted_receipts(monkeypatch):
    bucket = _Bucket()
    _prefix, sequence_manifest = _seal_sequence(bucket)
    monkeypatch.setattr(lifecycle, "latest_dataset_snapshot", lambda **_kwargs: _snapshot())
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)

    async def fake_prep(req, request=None):
        del request
        assert req.prep_only is True
        assert req.require_exact_dataset_snapshot is True
        return {
            "status": "ready",
            "batch_count": 5,
            "receipt_checksum": "b" * 64,
        }

    async def fake_adjusted(payload):
        assert payload["source_gcs_prefix"].startswith("universal/oof_forward_prep_v2/2026-07-24-")
        assert payload["sequence_gcs_prefix"] == _prefix
        assert payload["sequence_batch_count"] == 1
        return {
            "schema_version": lifecycle.ADJUSTED_PREP_SCHEMA,
            "feature_semantic_version": lifecycle.FEATURE_SEMANTIC_VERSION,
            "feature_imputation_semantic": lifecycle.FEATURE_IMPUTATION_SEMANTIC_VERSION,
            "producer_source_sha": TEST_SOURCE_SHA,
            "manifest_checksum": "c" * 64,
            "source_feature_date_max": "2026-07-24",
            "signal_date_max": "2026-07-17",
            "label_known_date_max": "2026-07-24",
        }

    monkeypatch.setattr(retrain_trigger, "trigger_universal_retrain", fake_prep)
    monkeypatch.setattr(modal_client, "rebuild_canonical_adjusted_prep", fake_adjusted)

    result = asyncio.run(lifecycle.ensure_active8_daily_prep(
        end_date="2026-07-25", query_fn=_market_query,
    ))

    assert result["status"] == "ready"
    assert result["signal_date_max"] == "2026-07-17"
    assert result["sequence_manifest_checksum"] == sequence_manifest["manifest_checksum"]
    assert result["receipt_path"] in bucket.store



def test_timexer_prep_rejects_short_snapshot_before_any_compute(monkeypatch):
    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA
    monkeypatch.setattr(lifecycle,'latest_dataset_snapshot',lambda **kw:_snapshot(start_date='2025-01-01'))
    with pytest.raises(lifecycle.Active8PrepDependencyPending) as exc:
        asyncio.run(lifecycle.ensure_active8_daily_prep(end_date='2026-07-25',dry_run=True,query_fn=_market_query,model_profile_schema_version=TIMEXER_PRICE_PROFILE_SCHEMA))
    assert exc.value.reason=='compute_snapshot_history_insufficient'
    assert exc.value.evidence['required_lookback_days']==1280


def test_timexer_prep_namespaces_expanded_history_and_forwards_profile(monkeypatch):
    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA
    bucket=_Bucket();_seal_sequence(bucket)
    monkeypatch.setattr(lifecycle,'latest_dataset_snapshot',lambda **kw:_snapshot(start_date='2022-01-01'))
    monkeypatch.setattr(walk_forward_retrain,'_get_bucket',lambda:bucket)
    dry=asyncio.run(lifecycle.ensure_active8_daily_prep(end_date='2026-07-25',dry_run=True,query_fn=_market_query,model_profile_schema_version=TIMEXER_PRICE_PROFILE_SCHEMA))
    assert dry['source_gcs_prefix'].endswith('-expanded1280')
    async def capture(req,**kw):
        assert req.model_profile_schema_version==TIMEXER_PRICE_PROFILE_SCHEMA
        assert req.prep_only is True
        raise RuntimeError('captured-profile-before-compute')
    monkeypatch.setattr(retrain_trigger,'trigger_universal_retrain',capture)
    with pytest.raises(RuntimeError,match='captured-profile-before-compute'):
        asyncio.run(lifecycle.ensure_active8_daily_prep(end_date='2026-07-25',query_fn=_market_query,model_profile_schema_version=TIMEXER_PRICE_PROFILE_SCHEMA))


@pytest.mark.parametrize('feature_only,dry_run,should_produce', [(True,False,True),(True,True,False),(False,False,False)])
def test_only_inference_prepares_its_missing_current_input_snapshot(monkeypatch, feature_only, dry_run, should_produce):
    from services import active8_snapshot_refresh
    produced = []
    monkeypatch.setattr(lifecycle, 'latest_dataset_snapshot', lambda **_: _snapshot(business_date='2026-07-23'))
    async def produce(**kw):
        produced.append(kw)
        # An invalid returned receipt must still be rejected, never accepted on dispatch alone.
        return {'manifest_errors': ['invalid exported receipt']}
    monkeypatch.setattr(active8_snapshot_refresh, 'produce_inference_snapshot', produce)
    with pytest.raises(lifecycle.Active8PrepDependencyPending,
                       match='exact_compute_snapshot_missing' if should_produce else 'compute_snapshot_behind_market_session'):
        asyncio.run(lifecycle.ensure_active8_daily_prep(end_date='2026-07-25', feature_only=feature_only,
                                                       dry_run=dry_run, query_fn=_market_query))
    assert bool(produced) is should_produce
    if produced:
        assert produced[0]['business_date'] == '2026-07-24'


@pytest.mark.parametrize('behind', [True, False])
def test_inference_rechecks_produced_snapshot_before_prep_without_training(monkeypatch, behind):
    from services import active8_snapshot_refresh
    bucket = _Bucket()
    _seal_sequence(bucket)
    fresh = _snapshot(start_date='2023-01-01')
    monkeypatch.setattr(lifecycle, 'latest_dataset_snapshot', lambda **_: _snapshot(business_date='2026-07-23') if behind else fresh)
    monkeypatch.setattr(walk_forward_retrain, '_get_bucket', lambda: bucket)
    produced = []
    async def produce(**kw):
        produced.append(kw)
        return fresh
    async def prep(req, request):
        assert req.prep_only and req.train_model_groups == []
        assert req.require_exact_dataset_snapshot is True
        assert req.run_date == '2026-07-24'
        return {'status': 'ready', 'receipt_checksum': 'b' * 64}
    monkeypatch.setattr(active8_snapshot_refresh, 'produce_inference_snapshot', produce)
    monkeypatch.setattr(retrain_trigger, 'trigger_universal_retrain', prep)
    result = asyncio.run(lifecycle.ensure_active8_daily_prep(end_date='2026-07-25', feature_only=True,
                         model_profile_schema_version='active8-release-model-profiles-v4-timexer-price', query_fn=_market_query))
    assert result['signal_date'] == '2026-07-24'
    assert result['training_dispatched'] is False
    assert result['source_gcs_prefix'].endswith('expanded1280')
    assert len(produced) == int(behind)


@pytest.mark.parametrize('outcome', ['deferred', 'sealed', 'busy'])
def test_inference_batch_build_time_moves_from_assembly_to_feature_batch_receipt(monkeypatch, outcome):
    """UI-STAGE-SPLIT-FU2: the build is one feature_preparation receipt, never also node_build_payloads."""
    from services import pipeline_progress as progress
    from services.pipeline_input_events import InputDeferred
    bucket = _Bucket()
    _seal_sequence(bucket)
    monkeypatch.setattr(lifecycle, 'latest_dataset_snapshot', lambda **_: _snapshot(start_date='2023-01-01'))
    monkeypatch.setattr(walk_forward_retrain, '_get_bucket', lambda: bucket)
    now = [1000.0]
    monkeypatch.setattr(progress.time, 'monotonic', lambda: now[0])
    async def report(*a, **kw): pass
    monkeypatch.setattr(progress, 'report', report)
    monkeypatch.setattr(progress, '_completed', [])
    async def prep(req, request):
        now[0] += 2  # receipt check
        if outcome == 'sealed':
            return {'status': 'idempotent_ready', 'receipt_checksum': 'b' * 64}
        await progress.begin('feature_preparation')
        now[0] += 400
        if outcome == 'busy':
            return {'status': 'skipped'}
        raise InputDeferred('stage/request.json', 'prep')
    monkeypatch.setattr(retrain_trigger, 'trigger_universal_retrain', prep)
    async def node():
        async with progress.phase('node_build_payloads', deferred_exception=InputDeferred):
            now[0] += 60
            await lifecycle.ensure_active8_daily_prep(end_date='2026-07-25', feature_only=True,
                model_profile_schema_version='active8-release-model-profiles-v4-timexer-price', query_fn=_market_query)
    if outcome == 'deferred':
        with pytest.raises(InputDeferred):
            asyncio.run(node())
        assert [(r['phase'], r['elapsed_ms'], r['status']) for r in progress._completed] == [
            ('feature_preparation', 400000, 'waiting'), ('node_build_payloads', 62000, 'waiting')]
    elif outcome == 'busy':
        # Only InputDeferred is a deferral; a busy lock is not counted as waiting on batches.
        with pytest.raises(lifecycle.Active8PrepDependencyPending):
            asyncio.run(node())
        assert [(r['phase'], r['elapsed_ms'], r['status']) for r in progress._completed] == [
            ('feature_preparation', 400000, 'failed'), ('node_build_payloads', 62000, 'failed')]
    else:
        asyncio.run(node())
        assert [(r['phase'], r['elapsed_ms']) for r in progress._completed] == [('node_build_payloads', 62000)]


@pytest.mark.parametrize("corrupt_latest", [False, True])
def test_sequence_selection_reads_only_newest_valid_batches(monkeypatch, corrupt_latest):
    bucket = _Bucket()
    _, template = _seal_sequence(bucket)
    bucket.store = {}
    for i in range(49):
        prefix = lifecycle.SEQUENCE_PREFIX + f"run-{i:03}"
        raw = f"sequence-{i}".encode()
        manifest = {**template, "output_gcs_prefix": prefix,
                    "created_at": f"2026-07-24T14:00:{i:02}+00:00", "batch_count": 5}
        manifest["output_checksums"] = {}
        for j in range(5):
            path = f"{prefix}/prep/batch_{j}.npz"
            bucket.store[path] = raw
            manifest["output_checksums"][path] = hashlib.sha256(raw).hexdigest()
        manifest["manifest_checksum"] = lifecycle._manifest_checksum(manifest)
        bucket.store[f"{prefix}/prep/sequence_manifest.json"] = json.dumps(manifest).encode()
    if corrupt_latest:
        bucket.store[lifecycle.SEQUENCE_PREFIX + "run-048/prep/batch_0.npz"] = b"corrupt"
    reads = []
    original = _Blob.download_as_bytes
    def read(self):
        reads.append(self.name)
        return original(self)
    monkeypatch.setattr(_Blob, "download_as_bytes", read)
    prefix, selected = lifecycle._latest_immutable_sequence(bucket, "2026-07-25")
    assert prefix.endswith("run-047" if corrupt_latest else "run-048")
    assert selected["manifest_checksum"] == lifecycle._manifest_checksum(selected)
    assert len(reads) == (6 if corrupt_latest else 5)


def test_sequence_selection_rejects_future_and_corrupt_manifest(monkeypatch):
    bucket = _Bucket()
    prefix, manifest = _seal_sequence(bucket, date_max="2026-07-26")
    def no_read(self):
        raise AssertionError("ineligible batch must not be downloaded")
    monkeypatch.setattr(_Blob, "download_as_bytes", no_read)
    with pytest.raises(lifecycle.Active8PrepDependencyPending):
        lifecycle._latest_immutable_sequence(bucket, "2026-07-25")
    manifest["summary"]["date_max"] = "2026-07-24"  # Invalid seal; do not recompute checksum.
    bucket.store[f"{prefix}/prep/sequence_manifest.json"] = json.dumps(manifest).encode()
    with pytest.raises(lifecycle.Active8PrepDependencyPending):
        lifecycle._latest_immutable_sequence(bucket, "2026-07-25")


def _copy_sequence(bucket: _Bucket, template: dict, run_id: str, created_at: str) -> str:
    prefix = lifecycle.SEQUENCE_PREFIX + run_id
    batch_path = f"{prefix}/prep/batch_0.npz"
    bucket.store[batch_path] = run_id.encode()
    manifest = {**template, "output_gcs_prefix": prefix, "created_at": created_at,
                "output_checksums": {batch_path: hashlib.sha256(run_id.encode()).hexdigest()}}
    manifest["manifest_checksum"] = lifecycle._manifest_checksum(manifest)
    bucket.store[f"{prefix}/prep/sequence_manifest.json"] = json.dumps(manifest).encode()
    return prefix


@pytest.mark.parametrize("run_id", ["finlab-v4-3y-r33full-20260724", "finlab-v4-3y-r33trial-20260724d", "finlab-v4-5y-20260724-1"])
def test_non_r33_selection_skips_long_history_training_sequences(monkeypatch, run_id):
    # KD-23: the K15 3y sequence had the daily run's date_max and a later seal, so the daily selector took it.
    bucket = _Bucket()
    daily, template = _seal_sequence(bucket)
    _copy_sequence(bucket, template, run_id, "2026-07-24T23:00:00+00:00")
    reads, original = [], _Blob.download_as_text
    def read(self, *args, **kwargs):
        reads.append(self.name)  # Recorded, not asserted here: the selector swallows exceptions per candidate.
        return original(self, *args, **kwargs)
    monkeypatch.setattr(_Blob, "download_as_text", read)
    assert lifecycle._latest_immutable_sequence(bucket, "2026-07-25")[0] == daily
    assert not [name for name in reads if run_id in name], "a training sequence manifest must not even be read"
    # Counter: the run id, not a substring elsewhere in the path, decides; a daily run still wins on its own.
    lookalike = _copy_sequence(bucket, template, "finlab-v4-daily-20260724-3y", "2026-07-24T23:30:00+00:00")
    assert lifecycle._latest_immutable_sequence(bucket, "2026-07-25")[0] == lookalike
    # Only training sequences left: fail closed instead of taking one.
    for path in [key for key in bucket.store if "finlab-v4-daily-" in key]:
        del bucket.store[path]
    with pytest.raises(lifecycle.Active8PrepDependencyPending):
        lifecycle._latest_immutable_sequence(bucket, "2026-07-25")


@pytest.mark.parametrize("fault",["missing_entire_price_day","missing_independent_calendar","unconfirmed_price_day"])
def test_independent_calendar_catches_globally_missing_day(fault):
    def query(sql,params):
        rows=_market_query(sql,params)
        if fault=="missing_independent_calendar" and "canonical_market_index_daily" in sql:return []
        if fault=="missing_entire_price_day" and "FROM stock_prices" in sql:return rows[:1]
        if fault=="unconfirmed_price_day" and "canonical_market_index_daily" in sql:return rows[:1]
        return rows
    with pytest.raises(lifecycle.Active8PrepDependencyPending,match="independent_market_calendar") as error:
        lifecycle._latest_market_session("2026-07-25",query_fn=query)
    if fault=="missing_entire_price_day":
        assert error.value.evidence["official_sessions_missing_prices"]==["2026-07-24"]


def _seal_vintage(bucket, run, *, sessions, created, date_max="2026-07-24"):
    prefix = f"universal/sequence_long/runs/{run}"
    batch_path = f"{prefix}/prep/batch_0.npz"
    bucket.store[batch_path] = run.encode()
    price_root = f"finlab/v4/backfill/{run}/raw/daily_price_full_vintage"
    bucket.store[price_root + "/manifest.json"] = json.dumps({"sessions": sessions}).encode()
    manifest = {"schema_version": "finlab-long-history-sequence-prep-v2", "status": "ready", "created_at": created,
                "contract": "sequence_records_v3", "output_gcs_prefix": prefix, "batch_count": 1, "batch_rows": [100],
                "summary": {"date_min": "2020-05-04", "date_max": date_max},
                "lane_reports": [{"lane": "daily_price", "source_rows": sessions,
                                  "source_uri": {"capture_id": run, "close": f"gs://test-bucket/{price_root}/adj_close.parquet"}}],
                "output_checksums": {batch_path: hashlib.sha256(run.encode()).hexdigest()}}
    manifest["manifest_checksum"] = lifecycle._manifest_checksum(manifest)
    bucket.store[f"{prefix}/prep/sequence_manifest.json"] = json.dumps(manifest).encode("utf-8")
    return prefix


def test_r33_dry_run_selects_full_window_vintage_other_profiles_unchanged(monkeypatch):
    from services import training_session_calendar
    from services.formal_feature_contract import R33_PROFILE
    from services.active8_release_model_profiles import TIMEXER_EXO_PROFILE_SCHEMA
    bucket = _Bucket()
    full = _seal_vintage(bucket, "finlab-v4-3y-r33full-20260724", sessions=1576, created="2026-07-24T08:00:00+00:00")
    daily = _seal_vintage(bucket, "finlab-v4-daily-20260724", sessions=729, created="2026-07-24T12:00:00+00:00")
    monkeypatch.setattr(training_session_calendar, "verify_training_calendar", lambda b, *, price_capture: {
        "start": "2020-05-04", "end": "2026-07-24", "calendar_sha256": "c" * 64,
        "sessions": json.loads(b.blob(price_capture["capture_manifest_path"]).download_as_bytes())["sessions"]})
    start = (datetime(2026, 7, 24) - timedelta(days=1280)).date().isoformat()
    monkeypatch.setattr(lifecycle, "latest_dataset_snapshot", lambda **_kwargs: _snapshot(start_date=start))
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    run = lambda profile: asyncio.run(lifecycle.ensure_active8_daily_prep(
        end_date="2026-07-25", dry_run=True, query_fn=_market_query, model_profile_schema_version=profile))
    r33 = run(R33_PROFILE)
    assert r33["sequence_gcs_prefix"] == full
    selection = r33["r33_sequence_selection"]
    assert selection["selected_sequence_gcs_prefix"] == full and selection["required_price_sessions"] == 1532
    assert sorted(c["price_sessions"] for c in selection["candidates"]) == [729, 1576]
    for profile in (TIMEXER_EXO_PROFILE_SCHEMA, "active8-release-model-profiles-v6-timexer-exo131"):
        other = run(profile)
        assert other["sequence_gcs_prefix"] == daily and "r33_sequence_selection" not in other


def test_session_price_rows_seek_the_date_index_and_match_the_substr_scan():
    import sqlite3
    from services import r33_readiness

    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.executescript(
        "CREATE TABLE stock_prices (id INTEGER PRIMARY KEY, stock_id INTEGER NOT NULL, date TEXT NOT NULL,"
        " UNIQUE(stock_id, date));"
        "CREATE INDEX idx_prices_stock_date ON stock_prices(stock_id, date);"
        "CREATE INDEX idx_prices_date_stock ON stock_prices(date, stock_id);")
    day = datetime(2025, 9, 1)
    for i in range(500):
        date = (day + timedelta(days=i)).strftime("%Y-%m-%d")
        for stock in range(1 + i % 4):
            # A few legacy timestamp-suffixed rows land on the same session day.
            db.execute("INSERT INTO stock_prices(stock_id, date) VALUES (?, ?)",
                       (stock, date + ("T00:00:00" if stock == 3 else "")))

    def rows(sql, params):
        return [dict(r) for r in db.execute(sql, params)]

    former = """SELECT substr(date, 1, 10) trading_date, COUNT(*) price_rows FROM stock_prices
                WHERE substr(date, 1, 10) BETWEEN date(?, '{span}') AND date(?)
                GROUP BY substr(date, 1, 10) ORDER BY trading_date"""
    seen = {}
    r33_readiness_sql = []
    for cutoff in ("2026-01-10", "2026-07-15", "2027-03-01"):
        new = rows(lifecycle._SESSION_PRICE_ROWS_SQL, [cutoff] * 4)
        assert new == rows(former.format(span="-45 days"), [cutoff, cutoff])
        seen[cutoff] = new

        def capture(sql, params):
            assert params == [cutoff] * 4
            r33_readiness_sql.append(sql)
            return rows(sql, params)

        r33_readiness._planned_prediction_dates(cutoff, capture, 10_000)
        assert rows(r33_readiness_sql[-1], [cutoff] * 4) == rows(former.format(span="-400 days"), [cutoff, cutoff])
    assert any(r["price_rows"] == 4 for r in seen["2026-01-10"])
    for sql in (lifecycle._SESSION_PRICE_ROWS_SQL, r33_readiness_sql[-1]):
        detail = "\n".join(r[3] for r in db.execute("EXPLAIN QUERY PLAN " + sql, ["2026-07-15"] * 4))
        assert "SCAN stock_prices" not in detail, detail
        assert "SEARCH stock_prices USING COVERING INDEX idx_prices_date_stock (date>? AND date<?)" in detail, detail
