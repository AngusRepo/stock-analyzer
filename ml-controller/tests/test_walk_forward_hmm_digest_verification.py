"""Card #668 SPEC §1.3, §1.4, §1.6, §8.1, §8.3: controller fail-closed HMM digest verification & Q1 delete."""
from __future__ import annotations

import asyncio
import hashlib
import io
from pathlib import Path
from types import SimpleNamespace

import joblib
import polars as pl
import pytest

from services import artifact_digest_registry, walk_forward_retrain, worker_config_client
from services.walk_forward_retrain import WalkForwardArtifactDigestError

REPO_ROOT = Path(__file__).resolve().parents[2]


class _StubDetector:
    def predict_regime(self, _features):
        return {"regime_index": 0}


def _serialized_detector_bytes() -> bytes:
    buf = io.BytesIO()
    joblib.dump({"regime_index": 0}, buf)
    return buf.getvalue()


class _FakePinnedBlob:
    def __init__(self, raw_bytes: bytes, generation: int | None):
        self._raw = raw_bytes
        self.generation = generation

    def download_as_bytes(self) -> bytes:
        return self._raw


class _FakeBucket:
    def __init__(self, *, blob_meta, raw_bytes: bytes | None = None):
        self._blob_meta = blob_meta
        self._raw_bytes = raw_bytes
        self.get_blob_calls: list[str] = []
        self.blob_calls: list[tuple[str, object]] = []

    def get_blob(self, path: str):
        self.get_blob_calls.append(path)
        return self._blob_meta

    def blob(self, path: str, generation=None):
        self.blob_calls.append((path, generation))
        assert self._raw_bytes is not None
        return _FakePinnedBlob(self._raw_bytes, generation)


@pytest.fixture(autouse=True)
def _reset_hmm_cache():
    walk_forward_retrain.clear_hmm_cache()
    yield
    walk_forward_retrain.clear_hmm_cache()


def test_load_hmm_for_window_verifies_pinned_generation_and_sha_then_caches(monkeypatch):
    raw = _serialized_detector_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    bucket = _FakeBucket(blob_meta=SimpleNamespace(generation="777"), raw_bytes=raw)
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)

    seen_registry: list[tuple[str, str]] = []

    def fake_expected(path: str, generation: str):
        seen_registry.append((path, generation))
        return sha

    monkeypatch.setattr(artifact_digest_registry, "expected", fake_expected)

    loaded = walk_forward_retrain._load_hmm_for_window(5)
    assert loaded == {"regime_index": 0}
    assert bucket.get_blob_calls == ["walk_forward/w5/hmm_detector.joblib"]
    assert bucket.blob_calls == [("walk_forward/w5/hmm_detector.joblib", 777)]
    assert seen_registry == [("walk_forward/w5/hmm_detector.joblib", "777")]
    assert walk_forward_retrain._HMM_CACHE[5] == {"regime_index": 0}


@pytest.mark.parametrize(
    "case_name,registry_behavior,expected_err",
    [
        ("unregistered_404", lambda _p, _g: None, "digest_not_registered"),
        ("sha_mismatch", lambda _p, _g: "0" * 64, "digest_mismatch"),
        ("worker_error", lambda _p, _g: (_ for _ in ()).throw(RuntimeError("worker_503")), "digest_registry_error"),
    ],
)
def test_load_hmm_for_window_fails_closed_without_deserializing_or_caching(
    monkeypatch, case_name, registry_behavior, expected_err,
):
    raw = _serialized_detector_bytes()
    bucket = _FakeBucket(blob_meta=SimpleNamespace(generation="888"), raw_bytes=raw)
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(artifact_digest_registry, "expected", registry_behavior)

    def forbidden_joblib_load(*_args, **_kwargs):
        raise AssertionError(f"{case_name}: joblib.load MUST NOT run before digest matches")

    monkeypatch.setattr(joblib, "load", forbidden_joblib_load)

    with pytest.raises(WalkForwardArtifactDigestError, match=expected_err):
        walk_forward_retrain._load_hmm_for_window(6)

    assert 6 not in walk_forward_retrain._HMM_CACHE, f"{case_name}: failed lookup must not poison _HMM_CACHE"
    assert bucket.blob_calls == [("walk_forward/w6/hmm_detector.joblib", 888)]


def test_load_hmm_for_window_missing_blob_returns_none(monkeypatch):
    bucket = _FakeBucket(blob_meta=None)
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(
        artifact_digest_registry,
        "expected",
        lambda *_a, **_k: (_ for _ in ()).throw(AssertionError("registry must not be called for missing blob")),
    )

    assert walk_forward_retrain._load_hmm_for_window(9) is None
    assert walk_forward_retrain._HMM_CACHE[9] is None


def test_predict_regime_at_date_propagates_digest_error(monkeypatch):
    days = [f"2026-01-{d:02d}" for d in range(1, 29)] + [f"2026-02-{d:02d}" for d in range(1, 29)] + [f"2026-03-{d:02d}" for d in range(1, 31)] + [f"2026-04-{d:02d}" for d in range(1, 15)]
    market_risk = pl.DataFrame({
        "date": days,
        "twii_close": [20000.0 + i for i in range(len(days))],
        "risk_score": [50.0] * len(days),
        "twii_bias": [0.0] * len(days),
    })
    dataset = SimpleNamespace(trading_days=days, market_risk=market_risk)

    raw = _serialized_detector_bytes()
    bucket = _FakeBucket(blob_meta=SimpleNamespace(generation="123"), raw_bytes=raw)
    monkeypatch.setattr(walk_forward_retrain, "_get_bucket", lambda: bucket)
    monkeypatch.setattr(artifact_digest_registry, "expected", lambda _p, _g: "f" * 64)

    with pytest.raises(WalkForwardArtifactDigestError, match="digest_mismatch"):
        walk_forward_retrain.predict_regime_at_date(dataset, days[-1])


def test_artifact_digest_registry_is_read_only_and_handles_200_404_500_and_running_loop(monkeypatch):
    assert not hasattr(artifact_digest_registry, "register"), "SPEC §8.1: controller must not register HMM digests"

    valid_sha = "c" * 64
    calls: list[tuple[str, str]] = []

    async def fake_fetch(path: str, method: str = "GET", **_kwargs):
        calls.append((method, path))
        if "generation=404" in path:
            raise worker_config_client.WorkerConfigClientError(404, "not found")
        if "generation=500" in path:
            raise worker_config_client.WorkerConfigClientError(500, "boom")
        return {"sha256": valid_sha, "artifact_kind": "walk_forward_hmm"}

    monkeypatch.setattr(worker_config_client, "worker_fetch", fake_fetch)

    assert artifact_digest_registry.expected("walk_forward/w5/hmm_detector.joblib", "200") == valid_sha
    assert artifact_digest_registry.expected("walk_forward/w5/hmm_detector.joblib", "404") is None
    with pytest.raises(worker_config_client.WorkerConfigClientError):
        artifact_digest_registry.expected("walk_forward/w5/hmm_detector.joblib", "500")

    # Works safely even when called inside an active asyncio event loop (FastAPI sync/async route)
    async def _inside_loop():
        return artifact_digest_registry.expected("walk_forward/w5/hmm_detector.joblib", "200")

    assert asyncio.run(_inside_loop()) == valid_sha
    assert calls[0][0] == "GET"
    assert "/api/admin/artifact-digests?" in calls[0][1]


def test_q1_load_model_for_window_deleted_and_routers_untouched():
    assert not hasattr(walk_forward_retrain, "load_model_for_window")
    wf_src = (REPO_ROOT / "ml-controller/services/walk_forward_retrain.py").read_text(encoding="utf-8")
    assert "load_model_for_window" not in wf_src

    # SPEC §8.1 / §8.3: retrain_followup.py and walk_forward.py must not register digests
    for rel in ("ml-controller/routers/retrain_followup.py", "ml-controller/routers/walk_forward.py"):
        src = (REPO_ROOT / rel).read_text(encoding="utf-8")
        assert "artifact_digest_registry" not in src
