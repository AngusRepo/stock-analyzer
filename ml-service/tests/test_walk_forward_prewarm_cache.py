"""Unit & contract tests for Card #607 B1/B2: walk-forward shared input cache prewarm."""
from __future__ import annotations

import copy
import hashlib
import io
import json
import re
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from app import gcs_batch_io
from tests.test_market_challenger_orchestrator import WINDOWS, Clock, install, run, timexer_roster  # noqa: F401
from tests.test_market_conditioner import _raw


ROOT = Path(__file__).resolve().parents[2]
MODAL_APP_PATH = ROOT / "ml-service" / "modal_app.py"


def _npz_bytes(**arrays) -> bytes:
    buf = io.BytesIO()
    np.savez(buf, **arrays)
    return buf.getvalue()


class _FakeBlob:
    def __init__(self, store: dict[str, tuple[bytes, int]], key: str, download_log: list[str]):
        self._store = store
        self._key = key
        self._download_log = download_log
        self.generation: str | None = None
        self.size: int | None = None

    def exists(self) -> bool:
        return self._key in self._store

    def reload(self) -> None:
        if self._key not in self._store:
            raise FileNotFoundError(self._key)
        raw, gen = self._store[self._key]
        self.generation = str(gen)
        self.size = len(raw)

    def download_as_bytes(self, *, if_generation_match: int | None = None) -> bytes:
        if self._key not in self._store:
            raise FileNotFoundError(self._key)
        raw, gen = self._store[self._key]
        if if_generation_match is not None and int(if_generation_match) != int(gen):
            raise RuntimeError(f"generation_mismatch:{self._key}:{if_generation_match}:{gen}")
        self._download_log.append(self._key)
        return raw


class _FakeBucket:
    def __init__(self, store: dict[str, tuple[bytes, int]], name: str = "test-bucket"):
        self.name = name
        self._store = store
        self.downloads: list[str] = []

    def blob(self, key: str) -> _FakeBlob:
        return _FakeBlob(self._store, key, self.downloads)


def _build_full_timexer_bucket() -> tuple[_FakeBucket, dict[str, bytes], dict[str, str]]:
    """Build a synthetic GCS bucket matching all 3 TimeXer checksum manifests + batch prefixes."""
    prep_prefix = "universal/canonical_adjusted_v6/cohort-test"
    feat_prefix = "universal/oof_forward_prep_v2/cohort-test"
    seq_prefix = "universal/sequence_long/cohort-test"

    c0 = _npz_bytes(
        symbols=np.array(["2330", "2317"]),
        markets=np.array(["LISTED", "LISTED"]),
        dates=np.array(["2026-10-01", "2026-10-01"]),
    )
    c1 = _npz_bytes(
        symbols=np.array(["2454"]),
        markets=np.array(["LISTED"]),
        dates=np.array(["2026-10-02"]),
    )
    f0 = _npz_bytes(X=np.ones((2, 4), dtype=np.float32))
    f1 = _npz_bytes(X=np.full((2, 4), 2.0, dtype=np.float32))
    f2 = _npz_bytes(X=np.full((2, 4), 3.0, dtype=np.float32))
    s0 = _npz_bytes(close=np.array([100.0, 101.0]))
    s1 = _npz_bytes(close=np.array([200.0, 201.0]))

    npz_blobs = {
        f"{prep_prefix}/prep/batch_0.npz": c0,
        f"{prep_prefix}/prep/batch_1.npz": c1,
        f"{feat_prefix}/prep/batch_0.npz": f0,
        f"{feat_prefix}/prep/batch_1.npz": f1,
        f"{feat_prefix}/prep/batch_2.npz": f2,
        f"{seq_prefix}/prep/batch_0.npz": s0,
        f"{seq_prefix}/prep/batch_1.npz": s1,
    }
    shas = {k: hashlib.sha256(v).hexdigest() for k, v in npz_blobs.items()}

    feature_names_raw = json.dumps(["f1", "f2"]).encode("utf-8")
    feature_names_path = f"{feat_prefix}/prep/feature_names.json"
    source_checksums = {
        f"{feat_prefix}/prep/batch_0.npz": shas[f"{feat_prefix}/prep/batch_0.npz"],
        f"{feat_prefix}/prep/batch_1.npz": shas[f"{feat_prefix}/prep/batch_1.npz"],
        f"{feat_prefix}/prep/batch_2.npz": shas[f"{feat_prefix}/prep/batch_2.npz"],
        feature_names_path: hashlib.sha256(feature_names_raw).hexdigest(),
    }
    receipt = {
        "feature_semantic_version": "r33-131",
        "output_checksums": source_checksums,
    }
    receipt["receipt_checksum"] = hashlib.sha256(
        json.dumps(receipt, sort_keys=True).encode("utf-8")
    ).hexdigest()

    seq_manifest = {
        "contract": "sequence_records_v3",
        "status": "ready",
        "output_gcs_prefix": seq_prefix,
        "output_checksums": {
            f"{seq_prefix}/prep/batch_0.npz": shas[f"{seq_prefix}/prep/batch_0.npz"],
            f"{seq_prefix}/prep/batch_1.npz": shas[f"{seq_prefix}/prep/batch_1.npz"],
        },
    }
    prep_manifest = {
        "schema_version": "active8-canonical-adjusted-prep-v3",
        "status": "ready",
        "output_gcs_prefix": prep_prefix,
        "source_gcs_prefix": feat_prefix,
        "source_checksums": source_checksums,
        "sequence_gcs_prefix": seq_prefix,
        "output_checksums": {
            f"{prep_prefix}/prep/batch_0.npz": shas[f"{prep_prefix}/prep/batch_0.npz"],
            f"{prep_prefix}/prep/batch_1.npz": shas[f"{prep_prefix}/prep/batch_1.npz"],
        },
    }

    store: dict[str, tuple[bytes, int]] = {}
    gen = 100
    for key, raw in npz_blobs.items():
        gen += 1
        store[key] = (raw, gen)
    store[feature_names_path] = (feature_names_raw, 900)
    store[f"{feat_prefix}/prep/immutable_receipt.json"] = (json.dumps(receipt).encode("utf-8"), 901)
    store[f"{seq_prefix}/prep/sequence_manifest.json"] = (json.dumps(seq_manifest).encode("utf-8"), 902)
    store[f"{prep_prefix}/prep/manifest.json"] = (json.dumps(prep_manifest).encode("utf-8"), 903)
    return _FakeBucket(store), npz_blobs, shas


def _decorator_block(source: str, fn_name: str) -> str:
    idx = source.index(f"def {fn_name}(")
    head = source[:idx]
    return head[head.rindex("@app.function("):]


def test_b1_decorator_contracts_region_us_memory_timeout_and_isolation() -> None:
    source = MODAL_APP_PATH.read_text(encoding="utf-8")

    # 1. Dedicated prewarm function: region="us", memory>=8192, timeout>=1800, volume mounted
    prewarm_dec = _decorator_block(source, "prewarm_walk_forward_training_input_cache")
    assert "volumes=TRAINING_INPUT_CACHE_VOLUMES" in prewarm_dec
    assert 'region="us"' in prewarm_dec
    mem_match = re.search(r"memory\s*=\s*(\d+)", prewarm_dec)
    timeout_match = re.search(r"timeout\s*=\s*(\d+)", prewarm_dec)
    assert mem_match and int(mem_match.group(1)) >= 8192
    assert timeout_match and int(timeout_match.group(1)) >= 1800
    assert "max_containers=1" in prewarm_dec
    assert "retries=0" in prewarm_dec

    # 2. walk_forward_orchestrator stays memory=2048, NO volumes, NO region lock
    wf_dec = _decorator_block(source, "walk_forward_orchestrator")
    assert "memory=2048" in wf_dec
    assert "volumes=" not in wf_dec
    assert "region=" not in wf_dec

    # 3. Only prewarm_walk_forward_training_input_cache carries region= (no GPU/CPU trainer locked)
    region_matches = re.findall(r"region\s*=", source)
    assert len(region_matches) == 1

    # 4. Prewarm runs strictly BEFORE asyncio.run(_orchestrate()) in walk_forward_orchestrator
    wf_body = source.split("def walk_forward_orchestrator(payload: dict) -> dict:", 1)[1]
    wf_body = wf_body.split("\n@app.function", 1)[0]
    assert wf_body.index("prewarm_walk_forward_training_input_cache.remote(") < wf_body.index(
        "asyncio.run(_orchestrate())"
    )
    # Prewarm receipt is logged only and never embedded into manifest or aggregate
    assert "training_input_cache_prewarm" in wf_body
    manifest_block = wf_body.split("manifest = {", 1)[1].split("publication = publish_oof_manifest", 1)[0]
    assert "prewarm_receipt" not in manifest_block


def test_b1_1_key_union_covers_canonical_oof_forward_prep_v2_and_sequence() -> None:
    import modal_app

    bucket, npz_blobs, shas = _build_full_timexer_bucket()
    targets = modal_app._walk_forward_prewarm_targets(
        bucket,
        {
            "prep_gcs_prefix": "universal/canonical_adjusted_v6/cohort-test",
            "batch_count": 2,
            "sequence_gcs_prefix": "universal/sequence_long/cohort-test",
            "sequence_batch_count": 2,
        },
    )
    assert dict(targets) == shas
    assert len(targets) == len(npz_blobs) == 7
    assert any("oof_forward_prep_v2" in key for key, _ in targets)
    assert all(key.endswith(".npz") for key, _ in targets)


def test_b1_1_checksum_conflict_fails_closed() -> None:
    import modal_app

    bucket, _npz_blobs, _shas = _build_full_timexer_bucket()
    # Corrupt receipt checksum for one feature shard so manifest.source_checksums != receipt.output_checksums
    receipt_key = "universal/oof_forward_prep_v2/cohort-test/prep/immutable_receipt.json"
    bad_receipt = json.loads(bucket._store[receipt_key][0].decode("utf-8"))
    bad_receipt["output_checksums"]["universal/oof_forward_prep_v2/cohort-test/prep/batch_0.npz"] = "0" * 64
    bucket._store[receipt_key] = (json.dumps(bad_receipt).encode("utf-8"), 999)

    with pytest.raises(ValueError, match="prewarm_checksum_conflict"):
        modal_app._walk_forward_prewarm_targets(
            bucket,
            {
                "prep_gcs_prefix": "universal/canonical_adjusted_v6/cohort-test",
                "batch_count": 2,
                "sequence_gcs_prefix": "universal/sequence_long/cohort-test",
                "sequence_batch_count": 2,
            },
        )


def test_b1_2_b1_5_b2_streaming_prewarm_no_ram_retention_no_prune_and_bit_identical_hits(
    monkeypatch, tmp_path: Path
) -> None:
    import google.cloud.storage as storage
    import modal_app

    gcs_batch_io.clear_gcs_batch_cache()
    bucket, npz_blobs, shas = _build_full_timexer_bucket()
    events: list[str] = []

    fake_vol = SimpleNamespace(
        reload=lambda: events.append("reload"),
        commit=lambda: events.append("commit"),
    )
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_get_gcs_bucket_name", lambda: bucket.name)
    monkeypatch.setattr(modal_app, "TRAINING_INPUT_CACHE_MOUNT", str(tmp_path))
    monkeypatch.setattr(modal_app, "training_input_cache_volume", fake_vol)
    monkeypatch.setattr(storage, "Client", lambda *a, **k: SimpleNamespace(bucket=lambda name: bucket))
    monkeypatch.setenv("MODAL_CLOUD_PROVIDER", "GCP")
    monkeypatch.setenv("MODAL_REGION", "us-east")
    monkeypatch.delenv("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", raising=False)

    # B1.5: assert prune_gcs_batch_disk_cache is never invoked during walk-forward prewarm
    def _forbid_prune(*a, **kw):
        raise AssertionError("prune_gcs_batch_disk_cache must not run during walk-forward prewarm")

    monkeypatch.setattr(gcs_batch_io, "prune_gcs_batch_disk_cache", _forbid_prune)

    payload = {
        "prep_gcs_prefix": "universal/canonical_adjusted_v6/cohort-test",
        "batch_count": 2,
        "sequence_gcs_prefix": "universal/sequence_long/cohort-test",
        "sequence_batch_count": 2,
    }
    receipt = _raw(modal_app.prewarm_walk_forward_training_input_cache)(payload)

    # B1.3 receipt contract
    assert receipt["status"] == "ready"
    assert receipt["cache_role"] == "performance_only"
    assert receipt["source_authority"] == "gcs_generation"
    assert receipt["production_effect"] is False
    assert receipt["prune_policy"] == "skip_on_walk_forward_prewarm"
    assert receipt["pruned"] is False
    assert receipt["retention"] is None
    assert receipt["region"] == "us-east"
    assert receipt["cloud_provider"] == "GCP"
    assert isinstance(receipt["elapsed_s"], float) and receipt["elapsed_s"] >= 0.0
    assert receipt["objects"] == len(npz_blobs) == 7
    assert receipt["bytes"] == sum(len(v) for v in npz_blobs.values())
    assert receipt["disk_hits"] == 0
    assert receipt["misses"] == 7
    assert receipt["missing_objects"] == []
    assert events == ["reload", "commit"]

    # B1.2 streaming check: zero full-dataset bytes retained in `_BLOB_BYTES_CACHE`
    assert len(gcs_batch_io._BLOB_BYTES_CACHE) == 0

    # B2: every child trainer read hits disk cache with 0 GCS downloads & bit-identical SHA-256 bytes
    bucket.downloads.clear()
    before_stats = gcs_batch_io.get_gcs_batch_cache_stats()

    # TimeXer path: download_verified_blob across all 7 shards (canonical + oof_forward_prep_v2 + sequence)
    for key, expected_raw in npz_blobs.items():
        cached_raw = gcs_batch_io.download_verified_blob(bucket, key, shas[key])
        assert cached_raw == expected_raw
        assert hashlib.sha256(cached_raw).hexdigest() == shas[key]

    # Tabular/Sequence path: download_existing_blobs (canonical + sequence)
    gcs_batch_io._BLOB_BYTES_CACHE.clear()
    tabular_keys = [k for k in npz_blobs if "oof_forward_prep_v2" not in k]
    loaded = gcs_batch_io.download_existing_blobs(bucket, tabular_keys, max_workers=2)
    assert dict(loaded) == {k: npz_blobs[k] for k in tabular_keys}

    after_stats = gcs_batch_io.diff_gcs_batch_cache_stats(
        before_stats, gcs_batch_io.get_gcs_batch_cache_stats()
    )
    assert bucket.downloads == []
    assert after_stats["gcs_downloads"] == 0
    assert after_stats["disk_hits"] == len(npz_blobs) + len(tabular_keys)

    # Second prewarm call on same cohort: 100% disk hits, 0 misses, 0 GCS downloads for `.npz`
    bucket.downloads.clear()
    second_receipt = _raw(modal_app.prewarm_walk_forward_training_input_cache)(payload)
    assert second_receipt["status"] == "ready"
    assert second_receipt["disk_hits"] == 7
    assert second_receipt["misses"] == 0
    assert not any(k.endswith(".npz") for k in bucket.downloads)

    # B2 fail-closed: corrupt one cached blob on disk -> integrity check rejects it and re-fetches exact bytes
    corrupted_key = next(iter(npz_blobs))
    blob_files = list(tmp_path.rglob("*.blob"))
    assert len(blob_files) == 7
    blob_files[0].write_bytes(b"corrupted-bytes")
    bucket.downloads.clear()
    for key, expected_raw in npz_blobs.items():
        raw = gcs_batch_io.download_verified_blob(bucket, key, shas[key])
        assert raw == expected_raw
        assert hashlib.sha256(raw).hexdigest() == shas[key]
    assert len(bucket.downloads) == 1  # only the 1 corrupted shard was re-downloaded

    gcs_batch_io.clear_gcs_batch_cache()


def test_b2_prewarm_corrupt_gcs_sha_degrades_without_caching(monkeypatch, tmp_path: Path) -> None:
    import google.cloud.storage as storage
    import modal_app

    gcs_batch_io.clear_gcs_batch_cache()
    bucket, npz_blobs, _shas = _build_full_timexer_bucket()
    # Tamper GCS bytes of one feature shard without updating manifest checksum
    tampered_key = "universal/oof_forward_prep_v2/cohort-test/prep/batch_0.npz"
    bucket._store[tampered_key] = (b"tampered-payload", 777)

    fake_vol = SimpleNamespace(reload=lambda: None, commit=lambda: None)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_get_gcs_bucket_name", lambda: bucket.name)
    monkeypatch.setattr(modal_app, "TRAINING_INPUT_CACHE_MOUNT", str(tmp_path))
    monkeypatch.setattr(modal_app, "training_input_cache_volume", fake_vol)
    monkeypatch.setattr(storage, "Client", lambda *a, **k: SimpleNamespace(bucket=lambda name: bucket))

    receipt = _raw(modal_app.prewarm_walk_forward_training_input_cache)({
        "prep_gcs_prefix": "universal/canonical_adjusted_v6/cohort-test",
        "batch_count": 2,
        "sequence_gcs_prefix": "universal/sequence_long/cohort-test",
        "sequence_batch_count": 2,
    })
    assert receipt["status"] == "degraded"
    assert "gcs_blob_sha256_mismatch" in receipt["error"]
    # Tampered bytes must never be written to the disk cache
    for blob_path in tmp_path.rglob("*.blob"):
        assert blob_path.read_bytes() != b"tampered-payload"
    gcs_batch_io.clear_gcs_batch_cache()


def test_b1_4_and_b2_walk_forward_orchestrator_prewarm_order_degraded_fallback_and_output_parity(
    monkeypatch, capsys, timexer_roster
) -> None:
    """Real walk_forward_orchestrator runs identically whether prewarm succeeds, degrades, or is disabled."""
    import modal_app
    from tests.test_market_challenger_orchestrator import WINDOWS, Clock, install, run

    def _run_case(mode: str):
        clock = Clock()
        published = install(monkeypatch, clock, windows=WINDOWS)
        prewarm_calls: list[tuple[float, dict]] = []

        if mode == "disabled":
            monkeypatch.setenv("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", "0")
        else:
            monkeypatch.delenv("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", raising=False)

        def fake_prewarm_remote(payload):
            prewarm_calls.append((clock.now(), copy.deepcopy(payload)))
            if mode == "fail":
                raise RuntimeError("modal_prewarm_transient_error")
            return {
                "status": "ready",
                "schema_version": "modal-training-input-cache-v1",
                "cache_role": "performance_only",
                "source_authority": "gcs_generation",
                "production_effect": False,
                "prune_policy": "skip_on_walk_forward_prewarm",
                "pruned": False,
                "elapsed_s": 0.01,
                "bytes": 1024,
                "disk_hits": 0,
                "misses": 2,
                "region": "us-east",
                "cloud_provider": "GCP",
            }

        monkeypatch.setattr(
            modal_app,
            "prewarm_walk_forward_training_input_cache",
            SimpleNamespace(remote=fake_prewarm_remote),
        )
        result = run(WINDOWS)
        captured = capsys.readouterr().out
        # Strip wall-clock elapsed_s to verify bit-identical manifest & return value parity
        manifest = copy.deepcopy(published["manifest"])
        manifest["aggregate"].pop("elapsed_s", None)
        out = {k: v for k, v in result.items() if k != "elapsed_s"}
        out["aggregate"] = {k: v for k, v in out["aggregate"].items() if k != "elapsed_s"}
        canonical = json.dumps({"manifest": manifest, "result": out}, sort_keys=True, default=str)
        return canonical, prewarm_calls, clock, captured

    ok_out, ok_calls, ok_clock, ok_stdout = _run_case("ok")
    fail_out, fail_calls, _fail_clock, fail_stdout = _run_case("fail")
    disabled_out, disabled_calls, _disabled_clock, disabled_stdout = _run_case("disabled")

    # 1. Prewarm called once strictly BEFORE every child trainer (including TimeXer early calls)
    assert len(ok_calls) == 1
    prewarm_at, sent_payload = ok_calls[0]
    assert sent_payload["prep_gcs_prefix"] == "universal"
    assert sent_payload["sequence_gcs_prefix"] == "seq"
    earliest_child_start = min(start for _, _, start, _ in ok_clock.calls)
    assert prewarm_at <= earliest_child_start
    assert '"status": "ready"' in ok_stdout

    # 2. B1.4 degraded fallback: exception is caught, degraded receipt logged, walk-forward succeeds
    assert len(fail_calls) == 1
    assert '"status": "degraded"' in fail_stdout
    assert "modal_prewarm_transient_error" in fail_stdout

    # 3. Disabled switch skips remote prewarm container completely
    assert disabled_calls == []
    assert '"status": "disabled"' in disabled_stdout

    # 4. B2 output parity: manifest & orchestrator return value are 100% bit-identical across all 3 modes
    assert ok_out == fail_out == disabled_out
    assert "prewarm" not in ok_out.lower()


def test_b2_prewarm_then_timexer_materialize_inputs_zero_shard_gcs_reads_and_bit_identical(
    monkeypatch, tmp_path: Path
) -> None:
    """End-to-end B2: prewarmed TimeXer materialize_inputs makes 0 `.npz` GCS downloads & matches direct byte-for-byte."""
    import google.cloud.storage as storage
    import modal_app
    from app.timexer_job import materialize_inputs
    from tests.test_timexer_training_input_cache import _sealed_inputs, _tree

    gcs_batch_io.clear_gcs_batch_cache()
    objects, training = _sealed_inputs(monkeypatch)
    store = {key: (raw, 1000 + idx) for idx, (key, raw) in enumerate(objects.items())}
    bucket = _FakeBucket(store, name="timexer-parity-bucket")
    shards = sorted(k for k in objects if k.endswith(".npz"))
    assert len(shards) == 3  # canonical (adjusted) + feature source (features) + sequence

    # 1. Direct GCS baseline (no disk cache)
    monkeypatch.delenv("STOCKVISION_GCS_BATCH_CACHE_DIR", raising=False)
    direct_dir = tmp_path / "direct"
    direct_result = materialize_inputs(bucket, training, direct_dir)
    direct_tree = _tree(direct_dir)

    # 2. Prewarm via dedicated walk-forward prewarm function into shared volume mount
    vol_dir = tmp_path / "vol"
    vol_dir.mkdir()
    fake_vol = SimpleNamespace(reload=lambda: None, commit=lambda: None)
    monkeypatch.setattr(modal_app, "_setup_env", lambda: None)
    monkeypatch.setattr(modal_app, "_get_gcs_bucket_name", lambda: bucket.name)
    monkeypatch.setattr(modal_app, "TRAINING_INPUT_CACHE_MOUNT", str(vol_dir))
    monkeypatch.setattr(modal_app, "training_input_cache_volume", fake_vol)
    monkeypatch.setattr(storage, "Client", lambda *a, **k: SimpleNamespace(bucket=lambda name: bucket))
    monkeypatch.delenv("STOCKVISION_MODAL_TRAINING_CACHE_ENABLED", raising=False)

    receipt = _raw(modal_app.prewarm_walk_forward_training_input_cache)({
        "prep_gcs_prefix": "adjusted",
        "batch_count": 1,
        "sequence_gcs_prefix": "sequence",
        "sequence_batch_count": 1,
    })
    assert receipt["status"] == "ready"
    assert receipt["objects"] == 3
    assert receipt["misses"] == 3
    assert len(gcs_batch_io._BLOB_BYTES_CACHE) == 0

    # 3. Child TimeXer container reads with warm volume -> 0 `.npz` GCS downloads & bit-identical output
    bucket.downloads.clear()
    monkeypatch.setenv("STOCKVISION_GCS_BATCH_CACHE_DIR", str(vol_dir))
    warm_dir = tmp_path / "warm"
    warm_result = materialize_inputs(bucket, training, warm_dir)
    warm_tree = _tree(warm_dir)

    assert not (set(bucket.downloads) & set(shards))
    assert warm_result == direct_result
    assert warm_tree == direct_tree
    assert {
        k: hashlib.sha256(v).hexdigest() for k, v in warm_tree.items()
    } == {
        k: hashlib.sha256(v).hexdigest() for k, v in direct_tree.items()
    }
    gcs_batch_io.clear_gcs_batch_cache()

