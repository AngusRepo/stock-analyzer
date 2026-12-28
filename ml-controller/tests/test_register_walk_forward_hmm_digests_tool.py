"""Card #668 SPEC §1.5 + §8.1(5): unit tests for tools/register_walk_forward_hmm_digests.py."""
from __future__ import annotations

import hashlib
import importlib.util
import io
import json
from pathlib import Path
import re
import sys
import urllib.error
import urllib.request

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
                json.dumps(
                    {
                        "artifact_path": f"{prefix}/hmm_detector.joblib",
                        "generation": gen,
                        "sha256": f"sha256:{sidecar_sha}",
                    }
                ).encode("utf-8"),
                str(3000 + wid),
            )
    return _FakeBucket(objs)


def _make_manifest_bucket(
    cohort_id: str = "cohort-202701",
    *,
    windows: tuple[int, ...] = (0, 1, 2),
    override_sha: dict[int, str] | None = None,
    override_gen: dict[int, str] | None = None,
    override_path: dict[int, str] | None = None,
    drop_hmm_result: set[int] | None = None,
    omit_manifest: bool = False,
) -> _FakeBucket:
    objs: dict[str, tuple[bytes, str]] = {}
    manifest_windows: list[dict] = []
    for wid in windows:
        raw = f"hmm-manifest-bytes-w{wid}".encode("utf-8")
        sha = hashlib.sha256(raw).hexdigest()
        gen = str(5000 + wid)
        path = f"walk_forward/w{wid}/hmm_detector.joblib"
        objs[path] = (raw, gen)
        if drop_hmm_result and wid in drop_hmm_result:
            manifest_windows.append({"window_id": wid})
        else:
            hmm_result = {
                "window_id": wid,
                "artifact_path": (override_path or {}).get(wid, path),
                "artifact_generation": (override_gen or {}).get(wid, gen),
                "artifact_sha256": (override_sha or {}).get(wid, sha),
                "digest_registration": "failed:http_503",
            }
            manifest_windows.append({"window_id": wid, "hmm_result": hmm_result})
    if not omit_manifest:
        objs[f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"] = (
            json.dumps({"cohort_id": cohort_id, "windows": manifest_windows}).encode("utf-8"),
            "9999",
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


def test_manifest_mode_plan_and_apply_match(monkeypatch, capsys):
    tool = _load_tool()
    bucket = _make_manifest_bucket("cohort-202701", windows=(0, 1, 2))
    monkeypatch.setenv("GCS_BUCKET_NAME", "secret-bucket-never-print")
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")

    # --plan succeeds with 0 POSTs
    def forbidden_urlopen(*_a, **_k):
        raise AssertionError("--plan must never POST")

    rc_plan = tool.run_cli(
        ["--plan", "--evidence", "manifest", "--cohort", "cohort-202701", "--windows", "0,1,2"],
        bucket=bucket,
        urlopen_fn=forbidden_urlopen,
    )
    assert rc_plan == 0
    plan_raw = capsys.readouterr().out
    assert "secret-bucket-never-print" not in plan_raw
    assert "secret-token-never-print" not in plan_raw
    plan = json.loads(plan_raw)
    assert plan["status"] == "plan_ready"
    assert plan["evidence"] == "manifest"
    assert plan["mismatch_count"] == 0
    assert all(e["evidence_status"] == "manifest_verified" for e in plan["entries"])

    # --apply posts all 3 windows with cohort_id:w<id> in source_ref and registered_by='m1c'
    posts: list[dict] = []

    def spy_urlopen(req, timeout=None):
        posts.append(json.loads(req.data.decode("utf-8")))
        return _FakeResp(201)

    rc_apply = tool.run_cli(
        ["--apply", "--evidence", "manifest", "--cohort", "cohort-202701", "--windows", "0,1,2"],
        bucket=bucket,
        urlopen_fn=spy_urlopen,
    )
    assert rc_apply == 0
    assert len(posts) == 3
    assert [p["source_ref"] for p in posts] == [
        "m1c-backfill:cohort-202701:w0",
        "m1c-backfill:cohort-202701:w1",
        "m1c-backfill:cohort-202701:w2",
    ]
    assert all(p["registered_by"] == "m1c" and p["artifact_kind"] == "walk_forward_hmm" for p in posts)
    assert "secret-token-never-print" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "case_name,bucket_kwargs,expected_reason",
    [
        ("sha_mismatch", {"override_sha": {1: "0" * 64}}, "manifest_sha256_mismatch"),
        ("generation_mismatch", {"override_gen": {1: "99999"}}, "manifest_generation_mismatch"),
        ("path_mismatch", {"override_path": {1: "walk_forward/w99/hmm_detector.joblib"}}, "manifest_artifact_path_mismatch"),
        ("missing_hmm_result", {"drop_hmm_result": {1}}, "manifest_hmm_result_missing"),
        ("missing_sha_field", {"override_sha": {1: ""}}, "manifest_artifact_sha256_missing_or_invalid"),
        ("missing_gen_field", {"override_gen": {1: ""}}, "manifest_artifact_generation_missing_or_invalid"),
        ("missing_manifest", {"omit_manifest": True}, "manifest_missing_or_invalid"),
    ],
)
def test_manifest_mode_fail_closed_exit_2_zero_posts(monkeypatch, capsys, case_name, bucket_kwargs, expected_reason):
    tool = _load_tool()
    bucket = _make_manifest_bucket("cohort-202701", windows=(0, 1, 2), **bucket_kwargs)
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")

    posts: list[dict] = []

    def spy_urlopen(req, timeout=None):
        posts.append(json.loads(req.data.decode("utf-8")))
        return _FakeResp(201)

    rc = tool.run_cli(
        ["--apply", "--evidence", "manifest", "--cohort", "cohort-202701", "--windows", "0,1,2"],
        bucket=bucket,
        urlopen_fn=spy_urlopen,
    )
    assert rc == 2, f"{case_name}: expected exit 2, got {rc}"
    assert posts == [], f"{case_name}: must perform 0 POSTs on mismatch"
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "aborted_mismatch"
    if "entries" in out:
        reasons = [e.get("mismatch_reason") for e in out["entries"] if e.get("mismatch_reason")]
        assert expected_reason in reasons, f"{case_name}: expected {expected_reason} in {reasons}"
    else:
        assert out.get("error") == expected_reason


@pytest.mark.parametrize("bad_cohort", ["", "   ", "../escape", "cohort/slash", "cohort id"])
def test_manifest_mode_missing_or_invalid_cohort_exits_2_zero_posts(monkeypatch, capsys, bad_cohort):
    tool = _load_tool()
    bucket = _make_manifest_bucket("cohort-202701", windows=(0,))
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")

    def forbidden_urlopen(*_a, **_k):
        raise AssertionError("invalid cohort must never POST")

    argv = ["--apply", "--evidence", "manifest", "--windows", "0"]
    if bad_cohort:
        argv.extend(["--cohort", bad_cohort])
    rc = tool.run_cli(argv, bucket=bucket, urlopen_fn=forbidden_urlopen)
    assert rc == 2
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "aborted_invalid_cohort"


def test_cohort_flag_with_launch_1214_evidence_aborts_exit_2(monkeypatch, capsys):
    tool = _load_tool()
    bucket = _make_14_window_bucket()
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")

    def forbidden_urlopen(*_a, **_k):
        raise AssertionError("misconfigured --cohort with launch-1214 must never POST")

    rc = tool.run_cli(["--apply", "--cohort", "cohort-202701"], bucket=bucket, urlopen_fn=forbidden_urlopen)
    assert rc == 2
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "aborted_invalid_args"
    assert out["error"] == "cohort_requires_manifest_evidence"


@pytest.mark.parametrize(
    "exc_to_raise,expected_err_type",
    [
        (urllib.error.URLError("dns lookup failed for secret-host"), "URLError"),
        (TimeoutError("timed out"), "TimeoutError"),
        (OSError("connection reset"), "OSError"),
    ],
)
def test_apply_network_or_timeout_error_returns_structured_apply_failed_without_leaks(
    monkeypatch, capsys, exc_to_raise, expected_err_type,
):
    tool = _load_tool()
    bucket = _make_manifest_bucket("cohort-202701", windows=(0,))
    monkeypatch.setenv("GCS_BUCKET_NAME", "secret-bucket-never-print")
    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")

    def failing_urlopen(_req, timeout=None):
        raise exc_to_raise

    rc = tool.run_cli(
        ["--apply", "--evidence", "manifest", "--cohort", "cohort-202701", "--windows", "0"],
        bucket=bucket,
        urlopen_fn=failing_urlopen,
    )
    assert rc == 4
    captured = capsys.readouterr()
    combined = captured.out + captured.err
    assert "secret-bucket-never-print" not in combined
    assert "secret-token-never-print" not in combined
    assert "secret-host" not in combined
    assert "Traceback" not in combined
    out = json.loads(captured.out)
    assert out["status"] == "apply_failed"
    assert out["results"][0]["ok"] is False
    assert out["results"][0]["http_status"] == 0
    assert out["results"][0]["error"] == expected_err_type


def _make_single_integrity_bucket(
    *,
    window_id: int = 7,
    generation: str = "1007",
    sidecar_payload: dict[str, object],
) -> tuple[_FakeBucket, str]:
    raw = f"hmm-integrity-bytes-w{window_id}".encode("utf-8")
    sha = hashlib.sha256(raw).hexdigest()
    prefix = f"walk_forward/w{window_id}"
    objs: dict[str, tuple[bytes, str]] = {
        f"{prefix}/hmm_detector.joblib": (raw, generation),
        f"{prefix}/hmm_detector.joblib.integrity.json": (
            json.dumps(sidecar_payload).encode("utf-8"),
            "3007",
        ),
    }
    return _FakeBucket(objs), sha


def test_integrity_sidecar_with_sha256_prefix_passes():
    tool = _load_tool()
    raw = b"hmm-integrity-bytes-w7"
    sha = hashlib.sha256(raw).hexdigest()
    bucket, expected_sha = _make_single_integrity_bucket(
        sidecar_payload={
            "artifact_path": "walk_forward/w7/hmm_detector.joblib",
            "generation": "1007",
            "sha256": f"sha256:{sha}",
        }
    )
    assert expected_sha == sha

    plan = tool.inspect_window(bucket, 7)
    assert plan.evidence_kind == "integrity.json"
    assert plan.evidence_status == "verified"
    assert plan.mismatch_reason is None
    assert plan.sha256 == expected_sha


def test_integrity_sidecar_without_sha256_prefix_passes():
    tool = _load_tool()
    raw = b"hmm-integrity-bytes-w7"
    sha = hashlib.sha256(raw).hexdigest()
    bucket, expected_sha = _make_single_integrity_bucket(
        sidecar_payload={
            "artifact_path": "walk_forward/w7/hmm_detector.joblib",
            "generation": "1007",
            "sha256": sha,
        }
    )
    assert expected_sha == sha

    plan = tool.inspect_window(bucket, 7)
    assert plan.evidence_kind == "integrity.json"
    assert plan.evidence_status == "verified"
    assert plan.mismatch_reason is None
    assert plan.sha256 == expected_sha


@pytest.mark.parametrize("bad_generation", ["9999", "", None])
def test_integrity_sidecar_version_mismatch_rejected(monkeypatch, capsys, bad_generation):
    tool = _load_tool()
    raw = b"hmm-integrity-bytes-w7"
    sha = hashlib.sha256(raw).hexdigest()
    payload: dict[str, object] = {
        "artifact_path": "walk_forward/w7/hmm_detector.joblib",
        "sha256": f"sha256:{sha}",
    }
    if bad_generation is not None:
        payload["generation"] = bad_generation
    bucket, _ = _make_single_integrity_bucket(sidecar_payload=payload)

    plan = tool.inspect_window(bucket, 7)
    assert plan.evidence_status == "mismatch"
    assert plan.mismatch_reason == "integrity_binding_mismatch"

    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")
    posts: list[object] = []
    rc = tool.run_cli(
        ["--apply", "--windows", "7"],
        bucket=bucket,
        urlopen_fn=lambda req, timeout=None: (posts.append(req), _FakeResp(201))[1],
    )
    assert rc == 2
    assert posts == []
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "aborted_mismatch"
    assert out["entries"][0]["mismatch_reason"] == "integrity_binding_mismatch"


@pytest.mark.parametrize("bad_sha", [f"sha256:{'0' * 64}", "0" * 64, "sha256:", ""])
def test_integrity_sidecar_digest_mismatch_rejected(monkeypatch, capsys, bad_sha):
    tool = _load_tool()
    bucket, _ = _make_single_integrity_bucket(
        sidecar_payload={
            "artifact_path": "walk_forward/w7/hmm_detector.joblib",
            "generation": "1007",
            "sha256": bad_sha,
        }
    )

    plan = tool.inspect_window(bucket, 7)
    assert plan.evidence_status == "mismatch"
    assert plan.mismatch_reason == "integrity_sha256_mismatch"

    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")
    posts: list[object] = []
    rc = tool.run_cli(
        ["--apply", "--windows", "7"],
        bucket=bucket,
        urlopen_fn=lambda req, timeout=None: (posts.append(req), _FakeResp(201))[1],
    )
    assert rc == 2
    assert posts == []
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "aborted_mismatch"
    assert out["entries"][0]["mismatch_reason"] == "integrity_sha256_mismatch"


@pytest.mark.parametrize("bad_path", ["walk_forward/w8/hmm_detector.joblib", "", None])
def test_integrity_sidecar_path_mismatch_rejected(monkeypatch, capsys, bad_path):
    tool = _load_tool()
    raw = b"hmm-integrity-bytes-w7"
    sha = hashlib.sha256(raw).hexdigest()
    payload: dict[str, object] = {
        "generation": "1007",
        "sha256": f"sha256:{sha}",
    }
    if bad_path is not None:
        payload["artifact_path"] = bad_path
    bucket, _ = _make_single_integrity_bucket(sidecar_payload=payload)

    plan = tool.inspect_window(bucket, 7)
    assert plan.evidence_status == "mismatch"
    assert plan.mismatch_reason == "integrity_binding_mismatch"

    monkeypatch.setenv("STOCKVISION_WORKER_URL", "https://worker.example.invalid")
    monkeypatch.setenv("STOCKVISION_AUTH_TOKEN", "secret-token-never-print")
    posts: list[object] = []
    rc = tool.run_cli(
        ["--apply", "--windows", "7"],
        bucket=bucket,
        urlopen_fn=lambda req, timeout=None: (posts.append(req), _FakeResp(201))[1],
    )
    assert rc == 2
    assert posts == []
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "aborted_mismatch"
    assert out["entries"][0]["mismatch_reason"] == "integrity_binding_mismatch"


def _header_ci(req: urllib.request.Request, name: str) -> str:
    target = name.lower()
    for key, value in req.header_items():
        if key.lower() == target:
            return str(value)
    return ""


def test_post_digest_sets_explicit_user_agent_header():
    tool = _load_tool()
    captured: list[urllib.request.Request] = []

    def spy_urlopen(req, timeout=None):
        captured.append(req)
        return _FakeResp(201)

    item = tool.WindowDigestPlan(
        window_id=7,
        artifact_path="walk_forward/w7/hmm_detector.joblib",
        generation="1007",
        sha256="a" * 64,
        evidence_kind="integrity.json",
        evidence_status="verified",
    )
    res = tool.post_digest(
        item,
        worker_url="https://worker.example.invalid",
        auth_token="secret-token",
        source_ref="m1c-register-20261227",
        urlopen_fn=spy_urlopen,
    )
    assert res["ok"] is True
    assert len(captured) == 1
    assert _header_ci(captured[0], "User-Agent") == "stockvision-m1c-tool/1.0"


def _load_module_from_path(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_all_tools_urllib_worker_callers_set_explicit_user_agent(monkeypatch):
    """Audit guard: every tools/ script calling a Worker endpoint via urllib must send an explicit User-Agent."""
    tools_dir = REPO_ROOT / "tools"
    worker_marker = re.compile(r"STOCKVISION_WORKER_URL|workers\.dev|LIVE\['worker'\]")
    urllib_http_marker = re.compile(r"\burlopen\b")
    discovered: set[str] = set()
    for py_file in sorted(tools_dir.rglob("*.py")):
        src = py_file.read_text(encoding="utf-8")
        if urllib_http_marker.search(src) and worker_marker.search(src):
            discovered.add(py_file.relative_to(REPO_ROOT).as_posix())

    expected_audited = {
        "tools/deploy_units.py",
        "tools/r33_cutover_switch.py",
        "tools/register_walk_forward_hmm_digests.py",
    }
    assert discovered == expected_audited, (
        f"New or changed tools/ urllib Worker caller detected: {sorted(discovered ^ expected_audited)}"
    )

    monkeypatch.syspath_prepend(str(tools_dir))
    fake_sha = "a" * 40

    def _make_json_resp(payload: dict):
        raw = json.dumps(payload).encode("utf-8")

        class _JsonResp(io.BytesIO):
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        return _JsonResp(raw)

    # 1. tools/register_walk_forward_hmm_digests.py
    reg_reqs: list[urllib.request.Request] = []
    reg_tool = _load_tool()
    reg_tool.post_digest(
        reg_tool.WindowDigestPlan(
            window_id=7,
            artifact_path="walk_forward/w7/hmm_detector.joblib",
            generation="1007",
            sha256="b" * 64,
            evidence_kind="integrity.json",
            evidence_status="verified",
        ),
        worker_url="https://worker.example.invalid",
        auth_token="tok",
        source_ref="audit-test",
        urlopen_fn=lambda req, timeout=None: (reg_reqs.append(req), _FakeResp(201))[1],
    )
    assert len(reg_reqs) == 1
    assert _header_ci(reg_reqs[0], "User-Agent") == "stockvision-m1c-tool/1.0"

    # 2. tools/deploy_units.py
    deploy_reqs: list[urllib.request.Request] = []
    deploy_units = _load_module_from_path("deploy_units_audit_test", "tools/deploy_units.py")
    monkeypatch.setattr(
        deploy_units.urllib.request,
        "urlopen",
        lambda req, timeout=None: (
            deploy_reqs.append(req),
            _make_json_resp({"provenance": {"sourceSha": fake_sha}}),
        )[1],
    )
    assert deploy_units.live_sha("worker") == fake_sha
    assert len(deploy_reqs) == 1
    ua_deploy = _header_ci(deploy_reqs[0], "User-Agent")
    assert ua_deploy and not ua_deploy.lower().startswith("python-urllib")
    assert ua_deploy == "stockvision-deploy-plan"

    # 3. tools/r33_cutover_switch.py
    cutover_reqs: list[urllib.request.Request] = []
    cutover = _load_module_from_path("r33_cutover_switch_audit_test", "tools/r33_cutover_switch.py")
    monkeypatch.setattr(
        urllib.request,
        "urlopen",
        lambda req, timeout=None: (
            cutover_reqs.append(req),
            _make_json_resp({"provenance": {"sourceSha": fake_sha}}),
        )[1],
    )
    assert cutover._worker_live_sha() == fake_sha
    assert len(cutover_reqs) == 1
    ua_cutover = _header_ci(cutover_reqs[0], "User-Agent")
    assert ua_cutover and not ua_cutover.lower().startswith("python-urllib")
    assert ua_cutover == "stockvision-r33-cutover"
