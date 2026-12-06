"""TimeXer shard reads through the shared training input cache (a fake volume dir and a fake GCS bucket):
miss -> GCS + cache write; hit -> no GCS read; a cached copy whose sha256 is not the manifest checksum is
never used (re-read from GCS and replaced); GCS bytes that do not match fail closed in materialize_inputs."""
import hashlib
import io
import json
from types import SimpleNamespace

import numpy as np
import pytest

from app import gcs_batch_io


class FakeBucket:
    """GCS-like: objects carry a generation; reads can be counted and the stored bytes swapped."""

    name = "fake-bucket"

    def __init__(self, objects):
        self.objects = dict(objects)
        self.generations = {key: 1000 + i for i, key in enumerate(sorted(objects))}
        self.downloads = []

    def blob(self, key):
        bucket = self

        class Blob:
            name = key

            def exists(self):
                return key in bucket.objects

            def reload(self):
                if key not in bucket.objects:
                    raise FileNotFoundError(key)
                self.generation = bucket.generations[key]
                self.size = len(bucket.objects[key])

            def download_as_bytes(self, if_generation_match=None):
                if if_generation_match is not None and if_generation_match != bucket.generations[key]:
                    raise RuntimeError("precondition failed")
                bucket.downloads.append(key)
                return bucket.objects[key]

            def download_as_text(self):
                return bucket.objects[key].decode()
        return Blob()


@pytest.fixture
def volume(tmp_path, monkeypatch):
    root = tmp_path / "volume"
    monkeypatch.setenv("STOCKVISION_GCS_BATCH_CACHE_DIR", str(root))
    gcs_batch_io.clear_gcs_batch_cache()
    return root


def _cached_blob_path(bucket, key):
    identity = gcs_batch_io._blob_identity(bucket, key, str(bucket.generations[key]))
    return gcs_batch_io._cache_paths(identity)


def test_miss_reads_gcs_and_fills_the_cache_then_a_hit_skips_gcs(volume):
    raw = b"shard-bytes" * 100
    bucket = FakeBucket({"p/prep/batch_0.npz": raw})
    checksum = hashlib.sha256(raw).hexdigest()
    assert gcs_batch_io.download_verified_blob(bucket, "p/prep/batch_0.npz", checksum) == raw
    assert bucket.downloads == ["p/prep/batch_0.npz"]
    blob_path, meta_path = _cached_blob_path(bucket, "p/prep/batch_0.npz")
    assert blob_path.read_bytes() == raw and json.loads(meta_path.read_text())["sha256"] == checksum
    assert gcs_batch_io.download_verified_blob(bucket, "p/prep/batch_0.npz", checksum) == raw
    assert bucket.downloads == ["p/prep/batch_0.npz"]  # second read: volume hit, no GCS download
    stats = gcs_batch_io.get_gcs_batch_cache_stats()
    assert stats["disk_hits"] == 1 and stats["gcs_downloads"] == 1


def test_a_cached_copy_with_another_sha256_is_never_returned_and_is_replaced(volume):
    raw = b"good" * 50
    bucket = FakeBucket({"k.npz": raw})
    checksum = hashlib.sha256(raw).hexdigest()
    gcs_batch_io.download_verified_blob(bucket, "k.npz", checksum)
    # Poison the volume consistently (blob + its own metadata sha256 agree, same size): only the manifest
    # checksum can tell it is wrong.
    blob_path, meta_path = _cached_blob_path(bucket, "k.npz")
    bad = b"evil" * 50
    blob_path.write_bytes(bad)
    meta = json.loads(meta_path.read_text())
    meta["sha256"] = hashlib.sha256(bad).hexdigest()
    meta_path.write_text(json.dumps(meta))
    assert gcs_batch_io.download_verified_blob(bucket, "k.npz", checksum) == raw
    assert bucket.downloads == ["k.npz", "k.npz"]  # re-read from GCS
    assert blob_path.read_bytes() == raw  # the poisoned copy was replaced
    assert gcs_batch_io.download_verified_blob(bucket, "k.npz", checksum) == raw
    assert bucket.downloads == ["k.npz", "k.npz"]


def test_gcs_bytes_that_do_not_match_are_returned_unchanged_and_never_cached(volume):
    bucket = FakeBucket({"k.npz": b"changed-object"})
    expected = hashlib.sha256(b"what-the-manifest-sealed").hexdigest()
    assert gcs_batch_io.download_verified_blob(bucket, "k.npz", expected) == b"changed-object"  # caller fails closed
    blob_path, _ = _cached_blob_path(bucket, "k.npz")
    assert not blob_path.exists()


def test_without_a_cache_dir_the_read_is_the_plain_gcs_download(monkeypatch):
    monkeypatch.delenv("STOCKVISION_GCS_BATCH_CACHE_DIR", raising=False)
    calls = []
    bucket = SimpleNamespace(blob=lambda key: SimpleNamespace(
        download_as_bytes=lambda **kw: calls.append((key, kw)) or b"x"))
    assert gcs_batch_io.download_verified_blob(bucket, "k", "unused") == b"x"
    assert calls == [("k", {})]


# ---------------------------------------------------------------- materialize_inputs end to end
def _sealed_inputs(monkeypatch):
    from app import canonical_adjusted_prep as prep
    from app.formal_feature_contract import FEATURES131, FEATURE131_SEMANTIC
    names, semantic, sha = list(FEATURES131), FEATURE131_SEMANTIC, "a" * 40
    monkeypatch.setenv("STOCKVISION_SOURCE_SHA", sha)
    n = 10000
    buffer = io.BytesIO()
    np.savez_compressed(buffer, dates=np.array(["2026-01-01"] * n), symbols=np.array(["2330"] * n),
                        markets=np.array(["LISTED"] * n), X=np.zeros((n, len(names)), dtype=np.float32),
                        missingness_rates=np.zeros(len(names)))
    objects = {"features/prep/batch_0.npz": buffer.getvalue(),
               "features/prep/feature_names.json": json.dumps(names).encode(),
               "sequence/prep/batch_0.npz": b"verified-sequence"}
    receipt = {"schema_version": prep.SOURCE_RECEIPT_SCHEMA_VERSION, "feature_semantic_version": semantic,
               "feature_imputation_semantic": prep.FEATURE_IMPUTATION_SEMANTIC_VERSION,
               "producer_source_sha": sha, "business_date": "2026-01-07", "status": "ready",
               "output_gcs_prefix": "features", "batch_count": 1,
               "feature_names_path": "features/prep/feature_names.json",
               "output_checksums": {k: hashlib.sha256(v).hexdigest() for k, v in objects.items() if k.startswith("features/")}}
    sequence = {"status": "ready", "contract": "sequence_records_v3", "output_gcs_prefix": "sequence", "batch_count": 1,
                "summary": {"date_min": "2026-01-01", "date_max": "2026-01-07"},
                "output_checksums": {"sequence/prep/batch_0.npz": hashlib.sha256(b"verified-sequence").hexdigest()},
                "lane_reports": [{"lane": "daily_price", "source_uri": {"capture_id": "capture-1",
                                  "checksums": {"adj_close": "b" * 64, "adj_open": "c" * 64}}}]}
    sequence["manifest_checksum"] = prep._sequence_manifest_checksum(sequence)
    objects["sequence/prep/sequence_manifest.json"] = json.dumps(sequence).encode()
    receipt.update(
        price_capture={"schema_version": "training-price-capture-binding-v1", "capture_id": "capture-1",
                       "actual_price_values_sha256": "d" * 64, "sequence_manifest_checksum": sequence["manifest_checksum"],
                       "checksums": {"adj_close": "b" * 64, "adj_open": "c" * 64}},
        institutional_capture={"schema_version": "training-institutional-capture-binding-v1", "capture_id": "capture-1",
                               "actual_values_sha256": "e" * 64,
                               "checksums": {k: "f" * 64 for k in ("foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net")}},
        market_cap_capture={"schema_version": "training-market-cap-capture-binding-v1", "capture_id": "capture-1",
                            "market_value_sha256": "f" * 64, "actual_values_sha256": "e" * 64},
        auxiliary_capture={"schema_version": "training-auxiliary-capture-binding-v1", "capture_id": "capture-1",
                           "capture_manifest_sha256": "a" * 64},
        long_source_capture={"schema_version": "training-long-source-binding-v1", "capture_id": "capture-1",
                             **{k: {"manifest_sha256": "a" * 64} for k in ("broker", "holding")}},
        global_capture={"schema_version": "training-global-capture-binding-v1", "capture_id": "capture-1",
                        "history_sha256": "a" * 64})
    receipt["receipt_checksum"] = hashlib.sha256(json.dumps(receipt, sort_keys=True).encode()).hexdigest()
    objects["features/prep/immutable_receipt.json"] = json.dumps(receipt).encode()

    class PrepBucket:  # what the canonical prep builder writes through
        def blob(self, name):
            return SimpleNamespace(exists=lambda: name in objects, download_as_text=lambda: objects[name].decode(),
                                   download_as_bytes=lambda: objects[name],
                                   upload_from_string=lambda raw, **kw: objects.__setitem__(
                                       name, raw.encode() if isinstance(raw, str) else raw))
    monkeypatch.setattr(prep, "_get_bucket", lambda: PrepBucket())
    records = [{"symbol": "2330", "dates": [f"2026-01-{i:02d}" for i in range(1, 8)], "open": [100.] * 7, "close": [110.] * 7}]
    monkeypatch.setattr(prep, "load_sequence_dataset", lambda _: SimpleNamespace(records=records))
    manifest = prep.rebuild_canonical_adjusted_prep({
        "source_gcs_prefix": "features", "sequence_gcs_prefix": "sequence", "output_gcs_prefix": "adjusted",
        "feature_semantic_version": semantic, "batch_count": 1, "sequence_batch_count": 1})
    training = {"run_date": "2026-01-07", "settings": {"feature_history_schema": semantic}, "dataset_snapshot": {
        "manifest_path": "adjusted/prep/manifest.json", "manifest_checksum": manifest["manifest_checksum"]}}
    return objects, training


def _tree(directory):
    return {str(p.relative_to(directory)): p.read_bytes() for p in sorted(directory.rglob("*")) if p.is_file()}


def test_materialize_inputs_same_files_on_miss_and_hit_and_poisoned_cache_is_not_used(volume, tmp_path, monkeypatch):
    from app.timexer_job import materialize_inputs
    objects, training = _sealed_inputs(monkeypatch)
    bucket = FakeBucket(objects)
    shards = sorted(k for k in objects if k.endswith(".npz"))
    direct = tmp_path / "direct"
    monkeypatch.delenv("STOCKVISION_GCS_BATCH_CACHE_DIR")
    expected = materialize_inputs(bucket, training, direct)
    monkeypatch.setenv("STOCKVISION_GCS_BATCH_CACHE_DIR", str(volume))
    bucket.downloads.clear()
    miss = materialize_inputs(bucket, training, tmp_path / "miss")
    assert sorted(set(bucket.downloads) & set(shards)) == shards  # every shard read from GCS once
    bucket.downloads.clear()
    hit = materialize_inputs(bucket, training, tmp_path / "hit")
    assert not set(bucket.downloads) & set(shards)  # every shard from the volume
    assert miss == hit == expected
    assert _tree(tmp_path / "miss") == _tree(tmp_path / "hit") == _tree(direct)
    # A poisoned (self-consistent) cached canonical shard is ignored, re-read and replaced.
    canonical = next(k for k in shards if k.startswith("adjusted/"))
    blob_path, meta_path = _cached_blob_path(bucket, canonical)
    blob_path.write_bytes(b"\0" * len(objects[canonical]))
    meta = json.loads(meta_path.read_text())
    meta["sha256"] = hashlib.sha256(b"\0" * len(objects[canonical])).hexdigest()
    meta_path.write_text(json.dumps(meta))
    bucket.downloads.clear()
    assert materialize_inputs(bucket, training, tmp_path / "poisoned") == expected
    assert canonical in bucket.downloads and blob_path.read_bytes() == objects[canonical]


@pytest.mark.parametrize("which", ["features", "sequence", "adjusted"])
def test_materialize_inputs_fails_closed_when_gcs_bytes_do_not_match(volume, tmp_path, monkeypatch, which):
    from app.timexer_job import materialize_inputs
    objects, training = _sealed_inputs(monkeypatch)
    key = next(k for k in objects if k.startswith(which + "/") and k.endswith(".npz"))
    objects[key] = objects[key] + b"tampered"
    with pytest.raises(ValueError, match="shard_changed"):
        materialize_inputs(FakeBucket(objects), training, tmp_path / "out")
    blob_path, _ = _cached_blob_path(FakeBucket(objects), key)
    assert not blob_path.exists()  # wrong bytes never enter the cache
