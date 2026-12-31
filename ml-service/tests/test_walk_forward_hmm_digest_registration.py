"""Card #668 SPEC §8.1 + §8.3: ml-service write-time HMM digest registration tests."""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import logging
from types import SimpleNamespace
import urllib.error

import numpy as np
import pytest

from app import artifact_digest_client
from app.hmm_input_contract import CONTRACT_HASH
from app.regime import RegimeDetector


class _FakeBlob:
    def __init__(self, name: str, *, upload_generation: str = "111", reload_generation: str | None = None):
        self.name = name
        self.generation: str | None = None
        self._upload_generation = upload_generation
        self._reload_generation = reload_generation
        self.uploaded_bytes: bytes | None = None
        self.uploaded_strings: list[str] = []

    def upload_from_file(self, buf: io.BytesIO) -> None:
        self.uploaded_bytes = buf.read()
        self.generation = self._upload_generation

    def reload(self) -> None:
        if self._reload_generation is not None:
            self.generation = self._reload_generation

    def upload_from_string(self, text: str, content_type: str = "application/json") -> None:
        self.uploaded_strings.append(text)

    def download_as_bytes(self) -> bytes:
        raise AssertionError("save_to_gcs MUST NOT re-download from GCS to compute sha256")

    def download_to_file(self, _buf: io.BytesIO) -> None:
        raise AssertionError("save_to_gcs MUST NOT re-download from GCS to compute sha256")


class _FakeBucket:
    def __init__(self, *, upload_generation: str = "111", reload_generation: str | None = None):
        self.blobs: dict[str, _FakeBlob] = {}
        self._upload_generation = upload_generation
        self._reload_generation = reload_generation

    def blob(self, name: str, generation=None) -> _FakeBlob:
        if name not in self.blobs:
            self.blobs[name] = _FakeBlob(
                name,
                upload_generation=self._upload_generation,
                reload_generation=self._reload_generation,
            )
        return self.blobs[name]


def _make_trained_detector() -> RegimeDetector:
    det = RegimeDetector()
    det._trained = True
    det.model = {"stub_hmm": True}
    det.n_components = 3
    det.regime_map = {0: 0, 1: 2, 2: 3}
    det.feature_means = np.zeros(6, dtype=float)
    det.feature_stds = np.ones(6, dtype=float)
    det.input_contract = CONTRACT_HASH
    det.training_input_checksum = "a" * 64
    det.training_feature_checksum = "b" * 64
    return det


class _FakeHttpResponse:
    def __init__(self, status: int):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_save_to_gcs_walk_forward_registers_memory_sha_and_pre_reload_generation(monkeypatch):
    from app import model_store

    # Reload mutates generation 111 -> 999 to simulate concurrent overwrite;
    # registration MUST use 111 (captured BEFORE reload()).
    bucket = _FakeBucket(upload_generation="111", reload_generation="999")
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-xyz")
    monkeypatch.setattr(artifact_digest_client, "_sleep", lambda _s: None)

    posts: list[dict] = []

    def fake_urlopen(req, timeout=None):
        posts.append({
            "url": req.full_url,
            "auth": req.get_header("Authorization"),
            "user_agent": req.get_header("User-agent"),
            "timeout": timeout,
            "body": json.loads(req.data.decode("utf-8")),
        })
        return _FakeHttpResponse(201)

    monkeypatch.setattr(artifact_digest_client, "_urlopen", fake_urlopen)

    det = _make_trained_detector()
    ok = det.save_to_gcs(gcs_prefix="walk_forward/w3", digest_source_ref="cohort-202612:w3")

    assert ok is True
    assert len(posts) == 1
    model_blob = bucket.blobs["walk_forward/w3/hmm_detector.joblib"]
    assert model_blob.uploaded_bytes is not None
    expected_sha = hashlib.sha256(model_blob.uploaded_bytes).hexdigest()

    post = posts[0]
    assert post["url"] == "https://worker.example.invalid/api/admin/artifact-digests"
    assert post["auth"] == "Bearer secret-token-xyz"
    assert post["user_agent"] == "stockvision-modal/1.0"
    assert post["timeout"] == 10.0
    assert post["body"] == {
        "artifact_path": "walk_forward/w3/hmm_detector.joblib",
        "generation": "111",
        "sha256": expected_sha,
        "artifact_kind": "walk_forward_hmm",
        "source_ref": "cohort-202612:w3",
        "registered_by": "modal",
    }
    assert det.saved_artifact_identity == {
        "artifact_path": "walk_forward/w3/hmm_detector.joblib",
        "generation": "111",
        "sha256": expected_sha,
        "digest_registration": "registered",
    }


@pytest.mark.parametrize("prefix", ["market_regime", "walk_forward/oof_cohorts/c1/w3", "walk_forward/w3/nested"])
def test_save_to_gcs_non_walk_forward_prefix_does_not_post(monkeypatch, prefix: str):
    from app import model_store

    bucket = _FakeBucket(upload_generation="222")
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-xyz")

    def forbidden_urlopen(_req, timeout=None):
        raise AssertionError(f"POST must not occur for prefix={prefix}")

    monkeypatch.setattr(artifact_digest_client, "_urlopen", forbidden_urlopen)

    det = _make_trained_detector()
    ok = det.save_to_gcs(gcs_prefix=prefix)
    assert ok is True
    assert det.saved_artifact_identity is not None
    assert det.saved_artifact_identity["digest_registration"] is None


@pytest.mark.parametrize(
    "case_name,status_or_exc,env_present,expected_attempts,expected_prefix",
    [
        ("http_409", urllib.error.HTTPError("u", 409, "conflict", {}, None), True, 1, "failed:http_409"),
        ("http_500", urllib.error.HTTPError("u", 500, "err", {}, None), True, 3, "failed:http_500"),
        ("network_err", TimeoutError("timed out"), True, 3, "failed:TimeoutError"),
        ("missing_env", None, False, 0, "failed:missing_env"),
    ],
)
def test_save_to_gcs_registration_failure_returns_true_retries_at_most_3_and_logs_safely(
    monkeypatch, caplog, case_name, status_or_exc, env_present, expected_attempts, expected_prefix,
):
    from app import model_store

    bucket = _FakeBucket(upload_generation="333")
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    monkeypatch.setenv("GCS_BUCKET_NAME", "private-bucket-name-do-not-log")
    if env_present:
        monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
        monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "super-secret-token-do-not-log")
    else:
        monkeypatch.delenv("STOCKVISION_WORKER_URL", raising=False)
        monkeypatch.delenv("STOCKVISION_AUTH_TOKEN", raising=False)

    sleeps: list[float] = []
    monkeypatch.setattr(artifact_digest_client, "_sleep", lambda sec: sleeps.append(sec))

    attempts = 0

    def failing_urlopen(_req, timeout=None):
        nonlocal attempts
        attempts += 1
        raise status_or_exc

    monkeypatch.setattr(artifact_digest_client, "_urlopen", failing_urlopen)

    det = _make_trained_detector()
    with caplog.at_level(logging.WARNING):
        ok = det.save_to_gcs(gcs_prefix="walk_forward/w4")

    assert ok is True, f"{case_name}: save_to_gcs must still return True"
    assert attempts == expected_attempts
    assert attempts <= 3
    if expected_attempts == 3:
        assert sleeps == [1.0, 2.0]
    assert det.saved_artifact_identity is not None
    reg = det.saved_artifact_identity["digest_registration"]
    assert isinstance(reg, str) and reg.startswith(expected_prefix), f"got {reg}"
    joined_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    assert f"HMM_DIGEST_REGISTRATION_FAILED w4 {reg}" in joined_logs
    assert "super-secret-token-do-not-log" not in joined_logs
    assert "private-bucket-name-do-not-log" not in joined_logs


def test_train_wf_hmm_window_and_regime_train_window_return_four_artifact_fields(monkeypatch):
    import modal_app
    from app import main as svc_main
    from app import model_store
    from tests.test_hmm_contract_v3_flag import _env
    from tests.test_market_conditioner import _raw

    bucket = _FakeBucket(upload_generation="555", reload_generation="999")
    monkeypatch.setattr(model_store, "_get_bucket", lambda: bucket)
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "unit-token")
    monkeypatch.setattr(artifact_digest_client, "_sleep", lambda _s: None)

    seen_refs: list[str] = []

    def fake_urlopen(req, timeout=None):
        body = json.loads(req.data.decode("utf-8"))
        seen_refs.append(body["source_ref"])
        return _FakeHttpResponse(201)

    monkeypatch.setattr(artifact_digest_client, "_urlopen", fake_urlopen)

    env = _env(40)
    res_modal = _raw(modal_app.train_wf_hmm_window)({
        "window_id": 6,
        "train_end": env["requested_run_date"],
        "market_env": env,
        "cohort_id": "cohort-202612",
    })
    assert res_modal["saved"] is True
    assert res_modal["artifact_path"] == "walk_forward/w6/hmm_detector.joblib"
    assert res_modal["artifact_generation"] == "555"
    blob_w6 = bucket.blobs["walk_forward/w6/hmm_detector.joblib"]
    assert res_modal["artifact_sha256"] == hashlib.sha256(blob_w6.uploaded_bytes).hexdigest()
    assert res_modal["digest_registration"] == "registered"
    assert seen_refs[-1] == "cohort-202612:w6"

    # Also test ml-service/app/main.py regime_train_window
    async def _noop_auth(_req):
        return None

    monkeypatch.setattr(svc_main, "verify_service_token", _noop_auth)
    req_model = svc_main.WalkForwardHMMTrainRequest(
        window_id=7,
        train_end=env["requested_run_date"],
        market_env=env,
        gcs_prefix="walk_forward/w7",
    )
    res_http = asyncio.run(svc_main.regime_train_window(req_model, SimpleNamespace(headers={})))
    assert res_http["saved"] is True
    assert res_http["artifact_path"] == "walk_forward/w7/hmm_detector.joblib"
    assert res_http["artifact_generation"] == "555"
    blob_w7 = bucket.blobs["walk_forward/w7/hmm_detector.joblib"]
    assert res_http["artifact_sha256"] == hashlib.sha256(blob_w7.uploaded_bytes).hexdigest()
    assert res_http["digest_registration"] == "registered"
    assert seen_refs[-1] == "regime_train_window:w7"
