"""Card #668 SPEC §1.5: unit tests for tools/register_walk_forward_hmm_digests.py."""
from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_tool():
    name = "register_walk_forward_hmm_digests_tool"
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / "tools/register_walk_forward_hmm_digests.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class _FakeBlob:
    def __init__(self, raw: bytes, generation: str):
        self._raw = raw
        self.generation = generation

    def download_as_bytes(self) -> bytes:
        return self._raw


class _FakeBucket:
    def __init__(self, objects: dict[str, tuple[bytes, str]]):
        self._objects = objects
        self.pinned_calls: list[tuple[str, object]] = []

    def get_blob(self, path: str):
        if path not in self._objects:
            return None
        raw, gen = self._objects[path]
        return _FakeBlob(raw, gen)

    def blob(self, path: str, generation=None):
        self.pinned_calls.append((path, generation))
        raw, gen = self._objects[path]
        assert str(generation) == str(gen)
        return _FakeBlob(raw, gen)


class _FakeResp:
    def __init__(self, status: int):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _make_14_window_bucket(*, corrupt_w5_meta: bool = False, corrupt_w7_integrity: bool = False) -> _FakeBucket:
    objs: dict[str, tuple[bytes, str]] = {}
    for wid in range(14):
        raw = f"hmm-bytes-w{wid}".encode("utf-8")
        sha = hashlib.sha256(raw).hexdigest()
        gen = str(1000 + wid)
        prefix = f"walk_forward/w{wid}"
        objs[f"{prefix}/hmm_detector.joblib"] = (raw, gen)
        if wid in (5, 6):
            meta_sha = ("0" * 64) if (corrupt_w5_meta and wid == 5) else sha
            objs[f"{prefix}/metadata.json"] = (
                json.dumps({"artifact_sha256": meta_sha, "artifact_generation": gen}).encode("utf-8"),
                str(2000 + wid),
            )
        elif wid >= 7:
            sidecar_sha = ("f" * 64) if (corrupt_w7_integrity and wid == 7) else sha
            objs[f"{prefix}/hmm_detector.joblib.integrity.json"] = (
                json.dumps({"sha256": sidecar_sha}).encode("utf-8"),
                str(3000 + wid),
            )
    return _FakeBucket(objs)


def test_plan_mode_is_read_only_and_never_prints_bucket_or_token(monkeypatch, capsys):
    tool = _load_tool()
    bucket = _make_14_window_bucket()
    monkeypatch.setenv("GCS_BUCKET_NAME", "secret-bucket-name-never-print")
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")

    def forbidden_urlopen(*_a, **_k):
        raise AssertionError("--plan must never POST")

    rc = tool.run_cli(["--plan", "--source-ref", "m1c-register-20261214"], bucket=bucket, urlopen_fn=forbidden_urlopen)
    assert rc == 0
    captured = capsys.readouterr()
    assert "secret-bucket-name-never-print" not in captured.out + captured.err
    assert "secret-token-never-print" not in captured.out + captured.err

    data = json.loads(captured.out)
    assert data["status"] == "plan_ready"
    assert data["total_windows"] == 14
    assert data["mismatch_count"] == 0
    by_wid = {e["window_id"]: e for e in data["entries"]}
    assert by_wid[5]["evidence_status"] == "verified" and by_wid[5]["evidence_kind"] == "metadata.json"
    assert by_wid[6]["evidence_status"] == "verified" and by_wid[6]["evidence_kind"] == "metadata.json"
    assert by_wid[7]["evidence_status"] == "verified" and by_wid[7]["evidence_kind"] == "integrity.json"
    assert by_wid[0]["evidence_status"] == "unverified_present_value"


@pytest.mark.parametrize("corrupt_kwargs", [{"corrupt_w5_meta": True}, {"corrupt_w7_integrity": True}])
def test_apply_aborts_with_zero_posts_on_any_mismatch(monkeypatch, capsys, corrupt_kwargs):
    tool = _load_tool()
    bucket = _make_14_window_bucket(**corrupt_kwargs)
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")

    posts: list[dict] = []

    def spy_urlopen(req, timeout=None):
        posts.append(json.loads(req.data.decode("utf-8")))
        return _FakeResp(201)

    rc = tool.run_cli(["--apply"], bucket=bucket, urlopen_fn=spy_urlopen)
    assert rc == 2
    assert posts == [], "must register NOTHING when any window mismatches"
    data = json.loads(capsys.readouterr().out)
    assert data["status"] == "aborted_mismatch"
    assert data["mismatch_count"] == 1


def test_apply_posts_all_or_only_verified_windows_with_registered_by_m1c(monkeypatch, capsys):
    tool = _load_tool()
    bucket = _make_14_window_bucket()
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")

    posts: list[dict] = []

    def spy_urlopen(req, timeout=None):
        posts.append(json.loads(req.data.decode("utf-8")))
        return _FakeResp(201)

    rc_all = tool.run_cli(["--apply", "--source-ref", "m1c-register-20261214"], bucket=bucket, urlopen_fn=spy_urlopen)
    assert rc_all == 0
    assert len(posts) == 14
    assert all(p["registered_by"] == "m1c" and p["artifact_kind"] == "walk_forward_hmm" for p in posts)
    assert "secret-token-never-print" not in capsys.readouterr().out

    posts.clear()
    rc_verified = tool.run_cli(["--apply", "--only-verified"], bucket=bucket, urlopen_fn=spy_urlopen)
    assert rc_verified == 0
    assert len(posts) == 9
    assert {p["artifact_path"] for p in posts} == {f"walk_forward/w{i}/hmm_detector.joblib" for i in range(5, 14)}
