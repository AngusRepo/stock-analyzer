from __future__ import annotations

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from services import (
    dataset_snapshot_exporter as exporter,
    premarket_postclose as postclose,
    training_snapshot_integrity as integrity,
)
from test_dataset_snapshot_streaming_export import _FakeBucket, _install_fake_sources
from test_premarket_pipeline import Jobs, f  # noqa: F401 - pytest fixture
from test_premarket_postclose import AFTER, queued


def _object_key(gcs_uri: str, bucket_name: str) -> str:
    prefix = f"gs://{bucket_name}/"
    assert gcs_uri.startswith(prefix)
    return gcs_uri[len(prefix):]


def _component_meta(manifest: dict) -> dict[str, dict]:
    return json.loads(manifest["metadata_json"])["component_meta"]


def _verify_all_components_from_bucket(
    *,
    bucket: _FakeBucket,
    manifest: dict,
    tmp_dir: Path,
    expected_bytes: dict[str, bytes] | None = None,
) -> set[str]:
    keys: set[str] = set()
    for name, meta in _component_meta(manifest).items():
        key = _object_key(meta["gcs_uri"], bucket.name)
        keys.add(key)
        raw = bucket.uploads[key]
        if expected_bytes is not None:
            assert raw == expected_bytes[key], f"object mutated for {name}: {key}"
        assert f"sha256:{hashlib.sha256(raw).hexdigest()}" == meta["content_checksum"]
        local_file = tmp_dir / f"{manifest['kind']}_{name}.parquet"
        local_file.write_bytes(raw)
        integrity.verify_component_file(local_file, meta)
    return keys


def _run_r0_and_failed_r1(f, monkeypatch):  # noqa: F811
    storage, state, uri = queued(f, monkeypatch)
    canonical = state["producer_run_id"]
    business_date = state["run_date"]
    jobs = Jobs()

    bucket = _FakeBucket()
    manifests: list[dict] = []
    _install_fake_sources(monkeypatch, bucket=bucket, manifests=manifests)

    # Run 0: first dispatch -> streaming export succeeds
    postclose.dispatch_one(uri, client=storage, jobs_client=jobs, now=AFTER)
    env0 = jobs.calls[0]["env_overrides"]
    req0 = exporter.DatasetSnapshotExportRequest(
        business_date=business_date,
        start_date="2026-09-25",
        end_date=business_date,
        producer_run_id=env0["DATASET_SNAPSHOT_PRODUCER_RUN_ID"],
        include_signals=True,
    )
    res0 = exporter.export_daily_research_snapshots(req0)
    assert res0["status"] == "ready"
    assert len(manifests) == 2
    m0_backtest = res0["snapshots"]["backtest_dataset"]["snapshot"]
    m0_price = res0["snapshots"]["price_history"]["snapshot"]
    bucket_snapshot_after_r0 = dict(bucket.uploads)

    m0_keys = {
        _object_key(meta["gcs_uri"], bucket.name)
        for m in (m0_backtest, m0_price)
        for meta in _component_meta(m).values()
    }
    assert len(m0_keys) == 17

    # Run 1: mark failed, re-dispatch, mutate prices close, fail after stocks & prices uploaded
    jobs.state = "failed"
    postclose.dispatch_one(uri, client=storage, jobs_client=jobs, now=AFTER)
    env1 = jobs.calls[1]["env_overrides"]

    changed_prices = pl.DataFrame({"stock_id": [1], "date": [business_date], "close": [250.0]})
    monkeypatch.setattr(exporter, "_query_prices", lambda *args: (changed_prices, 1))

    r1_written_keys: list[str] = []
    orig_blob = bucket.blob

    def tracking_blob(object_name: str):
        blob = orig_blob(object_name)
        orig_upload = blob.upload_from_filename

        def tracked_upload(filename: str, content_type: str | None = None):
            orig_upload(filename, content_type=content_type)
            r1_written_keys.append(object_name)

        blob.upload_from_filename = tracked_upload
        return blob

    monkeypatch.setattr(bucket, "blob", tracking_blob)

    boom = RuntimeError("gcs_mid_export_failure_after_prices")
    bucket.fail_on_upload = bucket.upload_count + 3
    bucket.fail_exc = boom

    req1 = exporter.DatasetSnapshotExportRequest(
        business_date=business_date,
        start_date="2026-09-25",
        end_date=business_date,
        producer_run_id=env1["DATASET_SNAPSHOT_PRODUCER_RUN_ID"],
        include_signals=True,
    )
    with pytest.raises(RuntimeError) as exc_info:
        exporter.export_daily_research_snapshots(req1)
    assert exc_info.value is boom
    assert len(r1_written_keys) == 2  # stocks & prices uploaded before failure

    return {
        "storage": storage,
        "uri": uri,
        "canonical": canonical,
        "business_date": business_date,
        "jobs": jobs,
        "bucket": bucket,
        "manifests": manifests,
        "m0_backtest": m0_backtest,
        "m0_price": m0_price,
        "m0_keys": m0_keys,
        "bucket_snapshot_after_r0": bucket_snapshot_after_r0,
        "r1_written_keys": r1_written_keys,
    }


def test_redispatch_mid_export_failure_preserves_ready_manifest_and_r2_succeeds(
    f, monkeypatch, tmp_path  # noqa: F811
):
    ctx = _run_r0_and_failed_r1(f, monkeypatch)
    bucket = ctx["bucket"]
    manifests = ctx["manifests"]
    m0_backtest = ctx["m0_backtest"]
    m0_price = ctx["m0_price"]
    business_date = ctx["business_date"]
    canonical = ctx["canonical"]

    # (i) Run 1 written object keys are completely disjoint from M0 referenced keys
    assert set(ctx["r1_written_keys"]).isdisjoint(ctx["m0_keys"])

    # (ii) & (iii) M0 manifests and every referenced component pass checksum, byte equality, and integrity checks
    integrity.verify_snapshot_manifest(m0_backtest, business_date=business_date)
    r0_verify_dir = tmp_path / "r0"
    r0_verify_dir.mkdir()
    _verify_all_components_from_bucket(
        bucket=bucket,
        manifest=m0_backtest,
        tmp_dir=r0_verify_dir,
        expected_bytes=ctx["bucket_snapshot_after_r0"],
    )
    _verify_all_components_from_bucket(
        bucket=bucket,
        manifest=m0_price,
        tmp_dir=r0_verify_dir,
        expected_bytes=ctx["bucket_snapshot_after_r0"],
    )

    # (iv) Run 1 wrote no manifest at all
    assert len(manifests) == 2

    # Run 2 (:r2): re-dispatch again and succeed
    bucket.fail_on_upload = None
    postclose.dispatch_one(ctx["uri"], client=ctx["storage"], jobs_client=ctx["jobs"], now=AFTER)
    env2 = ctx["jobs"].calls[2]["env_overrides"]

    req2 = exporter.DatasetSnapshotExportRequest(
        business_date=business_date,
        start_date="2026-09-25",
        end_date=business_date,
        producer_run_id=env2["DATASET_SNAPSHOT_PRODUCER_RUN_ID"],
        include_signals=True,
    )
    res2 = exporter.export_daily_research_snapshots(req2)
    assert res2["status"] == "ready"
    assert len(manifests) == 4

    m2_backtest = res2["snapshots"]["backtest_dataset"]["snapshot"]
    m2_price = res2["snapshots"]["price_history"]["snapshot"]

    # (v) r2 manifests pass verify_snapshot_manifest and verify_component_file
    integrity.verify_snapshot_manifest(m2_backtest, business_date=business_date)
    r2_verify_dir = tmp_path / "r2"
    r2_verify_dir.mkdir()
    _verify_all_components_from_bucket(
        bucket=bucket,
        manifest=m2_backtest,
        tmp_dir=r2_verify_dir,
    )
    _verify_all_components_from_bucket(
        bucket=bucket,
        manifest=m2_price,
        tmp_dir=r2_verify_dir,
    )

    # (vi) r2 snapshot_id and gcs_uri match :postclose:r2
    assert m2_backtest["snapshot_id"] == f"backtest_dataset:{business_date}:{canonical}:postclose:r2"
    assert m2_price["snapshot_id"] == f"price_history:{business_date}:{canonical}:postclose:r2"
    assert m2_backtest["gcs_uri"].endswith(f"run_id={canonical}:postclose:r2")
    assert m2_price["gcs_uri"].endswith(f"run_id={canonical}:postclose:r2")

    # (vii) M0 gcs_uri + '/' is not a prefix of any r2 component uri, and vice versa
    m0_prefix = m0_backtest["gcs_uri"].rstrip("/") + "/"
    m2_prefix = m2_backtest["gcs_uri"].rstrip("/") + "/"
    for meta in _component_meta(m2_backtest).values():
        assert not meta["gcs_uri"].startswith(m0_prefix)
    for meta in _component_meta(m0_backtest).values():
        assert not meta["gcs_uri"].startswith(m2_prefix)


def test_redispatch_mid_export_failure_keeps_m0_component_checksums_and_bytes_intact(
    f, monkeypatch, tmp_path  # noqa: F811
):
    ctx = _run_r0_and_failed_r1(f, monkeypatch)
    # Directly verify (ii) & (iii) without pre-checking key disjointness so byte/checksum mutations fail here too
    integrity.verify_snapshot_manifest(ctx["m0_backtest"], business_date=ctx["business_date"])
    _verify_all_components_from_bucket(
        bucket=ctx["bucket"],
        manifest=ctx["m0_backtest"],
        tmp_dir=tmp_path,
        expected_bytes=ctx["bucket_snapshot_after_r0"],
    )
    _verify_all_components_from_bucket(
        bucket=ctx["bucket"],
        manifest=ctx["m0_price"],
        tmp_dir=tmp_path,
        expected_bytes=ctx["bucket_snapshot_after_r0"],
    )
