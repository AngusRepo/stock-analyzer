"""Unit & contract tests for #663-C1 (`scripts/r33_colab/env/`)."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import pytest

from scripts.r33_colab.env import build_lock, probe
from scripts.r33_colab.runner import (
    EMPTY_ENV_TREE_SHA256,
    compute_env_tree_sha256,
    load_lock_receipt_image_id,
    verify_image_id_matches_lock,
)

REPO_ROOT = Path(__file__).resolve().parents[4]
MODAL_APP_PATH = REPO_ROOT / "ml-service" / "modal_app.py"
LOCK_DIR = build_lock.DEFAULT_LOCK_DIR
LOCK_FILE = build_lock.DEFAULT_LOCK_FILE
LOCK_SHA_FILE = build_lock.DEFAULT_LOCK_SHA256_FILE
LOCK_RECEIPT_FILE = build_lock.DEFAULT_LOCK_RECEIPT_FILE


def _make_valid_probe(
    lock_packages: dict[str, str],
    *,
    session_name: str = "r33-c1-test-s1",
    python_version: str = "3.12.10",
    python_minor: str = "3.12",
    torch_version: str = "2.14.0+cu130",
    torch_cuda: str = "13.0",
    cudnn_int: int = 92400,
    gpu_name: str = "NVIDIA L4",
    gpu_available: bool | None = None,
    gpu_uuid: str | None = None,
    boot_id: str | None = None,
    cuda_available: bool = True,
    env_vars: dict[str, str | None] | None = None,
    freeze_overrides: dict[str, str | None] | None = None,
) -> dict:
    pkgs = dict(lock_packages)
    if freeze_overrides:
        for k, v in freeze_overrides.items():
            ck = build_lock.canonicalize_pkg_name(k)
            if v is None:
                pkgs.pop(ck, None)
            else:
                pkgs[ck] = v
    freeze = sorted(f"{k}=={v}" for k, v in pkgs.items())
    smi_ok = cuda_available if gpu_available is None else gpu_available
    return {
        "schema_version": "r33-colab-c1-env-probe-v1",
        "probed_at_utc": "2026-12-18T13:20:00Z",
        "session_name": session_name,
        "python": {
            "version": python_version,
            "major_minor": python_minor,
            "full": f"{python_version} (main)",
            "executable": "/content/r33_colab/venv/bin/python",
        },
        "torch": {
            "available": True,
            "version": torch_version,
            "cuda": torch_cuda,
            "cuda_available": cuda_available,
            "device_count": 1 if cuda_available else 0,
            "device_name": gpu_name if cuda_available else None,
        },
        "cudnn": {
            "version_int": cudnn_int,
            "version": "9.24.0",
        },
        "gpu": {
            "available": smi_ok,
            "name": gpu_name,
            "vram_mb": 23034,
            "count": 1 if smi_ok else 0,
            "driver_version": "570.124.06",
            "uuid": gpu_uuid,
        },
        "host": {
            "vcpu": 12,
            "ram_mb": 54242,
            "platform": "Linux-x86_64",
            "machine": "x86_64",
            "boot_id": boot_id,
        },
        "env_vars": dict(build_lock.REQUIRED_MODAL_ENV_VARS) if env_vars is None else dict(env_vars),
        "pip_freeze": freeze,
        "pip_freeze_count": len(freeze),
    }


def test_committed_lock_artifacts_match_modal_app_and_c3_runner_contract() -> None:
    pkgs = build_lock.parse_lock_file(LOCK_FILE)
    assert len(pkgs) == 188
    assert pkgs["torch"] == "2.14.0"
    assert pkgs["numpy"] == "1.26.4"
    # Wei 2026-12-22 AQ (#774): layered aiohttp==3.14.4, Mako==1.4.2 onto im-TzzLE4tqxokGP5VGtiiDC8
    assert pkgs["aiohttp"] == "3.14.4"
    assert pkgs["mako"] == "1.4.2"
    assert pkgs["pyarrow"] == "25.0.1"
    nvidia_pkgs = [k for k in pkgs if k.startswith("nvidia-")]
    assert len(nvidia_pkgs) == 15

    res = build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, MODAL_APP_PATH)
    assert res["ok"] is True
    assert res["image_id"] == "im-Nc0Ddhj9NuFkAkm3yiDpMa"
    assert res["lock_sha256"] == "6bdc051a7d09180b7a1c93c5d446e202d6ca403e1bdf6c9f1c58fb785f32a42f"

    # C3 runner direct contract verification
    assert load_lock_receipt_image_id(LOCK_RECEIPT_FILE) == "im-Nc0Ddhj9NuFkAkm3yiDpMa"
    assert verify_image_id_matches_lock(MODAL_APP_PATH.read_text(encoding="utf-8"), LOCK_RECEIPT_FILE) == "im-Nc0Ddhj9NuFkAkm3yiDpMa"
    env_sha = compute_env_tree_sha256(REPO_ROOT / "scripts" / "r33_colab" / "env")
    assert len(env_sha) == 64
    assert env_sha != EMPTY_ENV_TREE_SHA256


def test_parse_lock_text_rejects_malformed_duplicate_and_empty() -> None:
    with pytest.raises(build_lock.LockError, match="empty_lock_file"):
        build_lock.parse_lock_text("# comment only\n\n")
    with pytest.raises(build_lock.LockError, match="malformed_lock_line"):
        build_lock.parse_lock_text("numpy>=1.26.4\n")
    with pytest.raises(build_lock.LockError, match="malformed_lock_line"):
        build_lock.parse_lock_text("torch @ https://example.com/torch.whl\n")
    with pytest.raises(build_lock.LockError, match="duplicate_lock_package"):
        build_lock.parse_lock_text("PyYAML==6.0.3\npyyaml==6.0.2\n")


def test_lock_sha256_verify_fails_closed_on_mutation_or_wrong_target(tmp_path: Path) -> None:
    lf = tmp_path / "modal_lock.txt"
    lf.write_text("numpy==1.26.4\n", encoding="utf-8")
    sf = tmp_path / "lock.sha256"
    digest = build_lock.write_lock_sha256(lf, sf)
    assert build_lock.verify_lock_sha256(lf, sf, expected_sha256=digest) == digest

    # Mutate lock file -> mismatch
    lf.write_text("numpy==2.0.0\n", encoding="utf-8")
    with pytest.raises(build_lock.LockError, match="lock_sha256_mismatch"):
        build_lock.verify_lock_sha256(lf, sf)

    # Restore and mutate target name in sha file
    lf.write_text("numpy==1.26.4\n", encoding="utf-8")
    sf.write_text(f"{digest}  other_lock.txt\n", encoding="utf-8")
    with pytest.raises(build_lock.LockError, match="lock_sha256_target_mismatch"):
        build_lock.verify_lock_sha256(lf, sf)


def test_extract_modal_image_id_and_receipt_drift_fail_closed(tmp_path: Path) -> None:
    img_id, expr = build_lock.extract_modal_app_image_from_id(MODAL_APP_PATH.read_text(encoding="utf-8"))
    assert img_id == "im-Nc0Ddhj9NuFkAkm3yiDpMa"
    assert expr == 'modal.Image.from_id("im-Nc0Ddhj9NuFkAkm3yiDpMa")'

    with pytest.raises(build_lock.LockError, match="modal_app_image_from_id_not_found"):
        build_lock.extract_modal_app_image_from_id("x = 1\n")
    with pytest.raises(build_lock.LockError, match="modal_app_image_from_id_non_literal"):
        build_lock.extract_modal_app_image_from_id("img = modal.Image.from_id(IMG_VAR)\n")
    with pytest.raises(build_lock.LockError, match="modal_app_image_from_id_ambiguous"):
        build_lock.extract_modal_app_image_from_id(
            'a = modal.Image.from_id("im-AAA")\nb = modal.Image.from_id("im-BBB")\n'
        )

    # Mutated modal_app.py Image.from_id (including accidentally leaving the old #694 id) fails receipt check
    for bad_id in ("im-NEWRELEASE999", "im-TzzLE4tqxokGP5VGtiiDC8"):
        bad_modal = tmp_path / f"modal_app_{bad_id}.py"
        bad_modal.write_text(f'dependency_image = modal.Image.from_id("{bad_id}")\n', encoding="utf-8")
        with pytest.raises(build_lock.LockError, match="modal_image_id_mismatch"):
            build_lock.verify_lock_receipt_against_modal_app(LOCK_DIR, bad_modal)


def test_non_runtime_whitelist_is_strictly_hardcoded_packaging_only() -> None:
    assert build_lock.NON_RUNTIME_PACKAGE_WHITELIST == frozenset({"pip", "setuptools", "wheel", "uv"})


def test_compare_freeze_allows_only_whitelisted_and_rejects_runtime_diffs() -> None:
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    base_freeze = sorted(f"{k}=={v}" for k, v in lock_pkgs.items())

    exact = probe.compare_freeze_against_lock(base_freeze, lock_pkgs)
    assert exact["ok"] is True
    assert exact["whitelisted_diffs"] == []

    # Whitelisted packaging tool version change -> allowed & transparently recorded
    wl_pkgs = dict(lock_pkgs)
    wl_pkgs["pip"] = "25.9.9"
    wl_pkgs.pop("uv")
    wl_res = probe.compare_freeze_against_lock(
        sorted(f"{k}=={v}" for k, v in wl_pkgs.items()),
        lock_pkgs,
    )
    assert wl_res["ok"] is True
    assert {d["package"] for d in wl_res["whitelisted_diffs"]} == {"pip", "uv"}

    # Runtime package version mismatch -> FAIL
    bad_ver = dict(lock_pkgs)
    bad_ver["numpy"] = "2.1.0"
    res_ver = probe.compare_freeze_against_lock(
        sorted(f"{k}=={v}" for k, v in bad_ver.items()),
        lock_pkgs,
    )
    assert res_ver["ok"] is False
    assert res_ver["version_mismatch"] == [{"package": "numpy", "expected": "1.26.4", "actual": "2.1.0"}]

    # Missing runtime package -> FAIL
    bad_miss = dict(lock_pkgs)
    bad_miss.pop("nvidia-cudnn-cu13")
    res_miss = probe.compare_freeze_against_lock(
        sorted(f"{k}=={v}" for k, v in bad_miss.items()),
        lock_pkgs,
    )
    assert res_miss["ok"] is False
    assert res_miss["missing"] == [{"package": "nvidia-cudnn-cu13", "expected": "9.24.0.43"}]

    # Extra runtime package -> FAIL
    bad_extra = dict(lock_pkgs)
    bad_extra["rogue-pkg"] = "0.0.1"
    res_extra = probe.compare_freeze_against_lock(
        sorted(f"{k}=={v}" for k, v in bad_extra.items()),
        lock_pkgs,
    )
    assert res_extra["ok"] is False
    assert res_extra["extra"] == [{"package": "rogue-pkg", "actual": "0.0.1"}]


def test_run_probe_and_validate_checks_gpu_python_torch_env_and_image_id(tmp_path: Path) -> None:
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    good_probe = _make_valid_probe(lock_pkgs)

    ok_res = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=good_probe,
        lock_receipt_path=LOCK_RECEIPT_FILE,
        lock_sha256_path=LOCK_SHA_FILE,
        modal_app_path=MODAL_APP_PATH,
        require_gpu=True,
        require_env_vars=True,
    )
    assert ok_res.ok is True
    assert ok_res.errors == ()

    # C3 bare invocation (no env vars set, require_env_vars=False) -> PASS
    bare_probe = _make_valid_probe(lock_pkgs, env_vars={k: None for k in build_lock.REQUIRED_MODAL_ENV_VARS})
    assert probe.run_probe_and_validate(
        lock_path=LOCK_FILE, probe_data=bare_probe, require_gpu=True, require_env_vars=False
    ).ok is True

    # Missing env vars with require_env_vars=True -> FAIL
    res_env_miss = probe.run_probe_and_validate(
        lock_path=LOCK_FILE, probe_data=bare_probe, require_gpu=True, require_env_vars=True
    )
    assert res_env_miss.ok is False
    assert any("env_var_missing:PYTHONHASHSEED" in e for e in res_env_miss.errors)

    # Wrong env var value ALWAYS fails even with require_env_vars=False
    wrong_env = _make_valid_probe(
        lock_pkgs,
        env_vars={**build_lock.REQUIRED_MODAL_ENV_VARS, "PYTHONHASHSEED": "0"},
    )
    res_env_bad = probe.run_probe_and_validate(
        lock_path=LOCK_FILE, probe_data=wrong_env, require_gpu=True, require_env_vars=False
    )
    assert res_env_bad.ok is False
    assert any("env_var_mismatch:PYTHONHASHSEED" in e for e in res_env_bad.errors)

    # Wrong GPU (Tesla T4 instead of NVIDIA L4) -> FAIL
    t4_probe = _make_valid_probe(lock_pkgs, gpu_name="Tesla T4")
    res_gpu = probe.run_probe_and_validate(
        lock_path=LOCK_FILE, probe_data=t4_probe, lock_receipt_path=LOCK_RECEIPT_FILE, require_gpu=True
    )
    assert res_gpu.ok is False
    assert any("gpu_name_mismatch" in e for e in res_gpu.errors)

    # Wrong Python minor (Colab default 3.13) -> FAIL
    py313_probe = _make_valid_probe(lock_pkgs, python_version="3.13.18", python_minor="3.13")
    res_py = probe.run_probe_and_validate(
        lock_path=LOCK_FILE, probe_data=py313_probe, lock_receipt_path=LOCK_RECEIPT_FILE, require_gpu=True
    )
    assert res_py.ok is False
    assert any("python_minor_mismatch" in e for e in res_py.errors)

    # Wrong torch/CUDA/cuDNN -> FAIL
    bad_torch = _make_valid_probe(lock_pkgs, torch_version="2.14.1+cu130", torch_cuda="12.4", cudnn_int=90000)
    res_torch = probe.run_probe_and_validate(
        lock_path=LOCK_FILE, probe_data=bad_torch, lock_receipt_path=LOCK_RECEIPT_FILE, require_gpu=True
    )
    assert res_torch.ok is False
    assert any("torch_version_mismatch" in e for e in res_torch.errors)
    assert any("torch_cuda_mismatch" in e for e in res_torch.errors)
    assert any("cudnn_version_mismatch" in e for e in res_torch.errors)

    # Drifted modal_app.py Image.from_id -> FAIL
    drifted_modal = tmp_path / "modal_app.py"
    drifted_modal.write_text('x = modal.Image.from_id("im-DRIFTED")\n', encoding="utf-8")
    res_img = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=good_probe,
        lock_receipt_path=LOCK_RECEIPT_FILE,
        modal_app_path=drifted_modal,
    )
    assert res_img.ok is False
    assert any("modal_image_id_mismatch" in e for e in res_img.errors)


def test_probe_cli_exits_nonzero_and_lists_diffs_on_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    bad_probe = _make_valid_probe(
        lock_pkgs,
        freeze_overrides={"torch": "2.14.1", "polars": None, "unexpected-pkg": "9.9.9"},
    )
    monkeypatch.setattr(probe, "collect_env_probe", lambda **kwargs: bad_probe)

    out_json = tmp_path / "probe_out.json"
    rc = probe.main(["--lock", str(LOCK_FILE), "--output", str(out_json)])
    assert rc == 2
    captured = capsys.readouterr()
    assert "MISSING: polars==1.44.2" in captured.err
    assert "EXTRA: unexpected-pkg==9.9.9" in captured.err
    assert "MISMATCH: torch actual=2.14.1 expected=2.14.0" in captured.err
    payload = json.loads(out_json.read_text(encoding="utf-8"))
    assert payload["ok"] is False


def test_build_colab_venv_invokes_two_stage_uv_and_writes_env_script(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_uv = tmp_path / "uv"
    fake_uv.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_uv.chmod(0o755)
    venv_dir = tmp_path / "venv"

    recorded: list[tuple[list[str], dict[str, str]]] = []

    def fake_run(cmd: list[str], *, capture_output: bool, text: bool, env: dict | None = None):
        recorded.append((list(cmd), dict(env or {})))
        if cmd[1] == "venv":
            py_bin = venv_dir / "bin" / "python"
            py_bin.parent.mkdir(parents=True, exist_ok=True)
            py_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            py_bin.chmod(0o755)
        return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

    monkeypatch.setattr(build_lock.subprocess, "run", fake_run)

    res = build_lock.build_colab_venv(
        venv_dir=venv_dir,
        lock_path=LOCK_FILE,
        lock_sha256_path=LOCK_SHA_FILE,
        uv_bin=str(fake_uv),
    )
    assert res["ok"] is True
    assert res["package_count"] == 188
    assert len(recorded) == 4
    # Step 1: uv venv --python 3.12.10 --seed --clear
    assert recorded[0][0][:6] == [str(fake_uv), "venv", "--python", "3.12.10", "--seed", "--clear"]
    # Step 2: bootstrap (--no-deps)
    assert "--no-deps" in recorded[1][0]
    # Step 3: scikit-learn-extra (--no-build-isolation --no-deps)
    assert "--no-build-isolation" in recorded[2][0]
    assert "--no-deps" in recorded[2][0]
    # Step 4: remaining (--no-deps)
    assert "--no-deps" in recorded[3][0]
    # Modal env vars exported during build & written to env script
    for k, v in build_lock.REQUIRED_MODAL_ENV_VARS.items():
        assert recorded[0][1][k] == v
    # Build-time CYTHON_FORCE_REGEN=1 exported to every uv step (incl. scikit-learn-extra sdist)
    for _, step_env in recorded:
        assert step_env["CYTHON_FORCE_REGEN"] == "1"
    env_sh = Path(res["env_script"]).read_text(encoding="utf-8")
    assert 'export PYTHONHASHSEED="42"' in env_sh
    assert 'export CUBLAS_WORKSPACE_CONFIG=":4096:8"' in env_sh
    assert 'export TORCH_FLOAT32_MATMUL_PRECISION="high"' in env_sh
    assert "CYTHON_FORCE_REGEN" not in env_sh

    # Overrides pre-existing CYTHON_FORCE_REGEN=0 in caller environment
    monkeypatch.setenv("CYTHON_FORCE_REGEN", "0")
    recorded.clear()
    res_override = build_lock.build_colab_venv(
        venv_dir=venv_dir,
        lock_path=LOCK_FILE,
        lock_sha256_path=LOCK_SHA_FILE,
        uv_bin=str(fake_uv),
    )
    assert res_override["ok"] is True
    assert len(recorded) == 4
    assert recorded[2][1]["CYTHON_FORCE_REGEN"] == "1"
    assert "CYTHON_FORCE_REGEN" not in build_lock.REQUIRED_MODAL_ENV_VARS

    # Fail-closed before running uv when expected_lock_sha256 mismatches
    recorded.clear()
    with pytest.raises(build_lock.LockError, match="lock_sha256_mismatch"):
        build_lock.build_colab_venv(
            venv_dir=venv_dir,
            lock_path=LOCK_FILE,
            expected_lock_sha256="0" * 64,
            uv_bin=str(fake_uv),
        )
    assert recorded == []


def test_compare_two_session_probes_enforces_independence_and_parity() -> None:
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    r1 = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s1",
            gpu_uuid="GPU-test-s1",
            boot_id="boot-test-s1",
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    r2 = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s2",
            gpu_uuid="GPU-test-s2",
            boot_id="boot-test-s2",
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    cmp_ok = probe.compare_two_session_probes(r1, r2)
    assert cmp_ok["ok"] is True

    # Same session name -> FAIL (not two independent sessions)
    cmp_same = probe.compare_two_session_probes(r1, r1)
    assert cmp_same["ok"] is False
    assert any("sessions_not_independent" in e for e in cmp_same["errors"])

    # Drift between sessions -> FAIL
    r2_drift = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s2",
            gpu_uuid="GPU-test-s2",
            boot_id="boot-test-s2",
            freeze_overrides={"pip": "25.9.9"},
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    cmp_drift = probe.compare_two_session_probes(r1, r2_drift)
    assert cmp_drift["ok"] is False
    assert any("cross_session_mismatch:pip_freeze" in e for e in cmp_drift["errors"])


def test_committed_two_independent_colab_l4_probes_match_lock_and_receipt() -> None:
    receipt = json.loads(LOCK_RECEIPT_FILE.read_text(encoding="utf-8"))
    ver = receipt["colab_probe_verification"]
    # Historical C1 probes belong to the previous base image (retained unmodified per board#774 SPEC §3)
    assert ver["evidence_image_id"] == "im-TzzLE4tqxokGP5VGtiiDC8"
    assert ver["evidence_lock_sha256"] == "a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628"
    assert ver["sessions_verified"] == 2
    assert ver["cu_ledger"]["total_cu_spent"] <= 8.0
    assert ver["cu_ledger"]["active_assignments_after"] == 0
    assert "2367.38" in ver["cu_ledger"]["colab_usage_before_readback"]
    assert "2366.24" in ver["cu_ledger"]["colab_usage_after_readback"]
    assert ver["session_1"]["created_at_utc"] < ver["session_1"]["stopped_at_utc"]
    assert ver["session_2"]["created_at_utc"] < ver["session_2"]["stopped_at_utc"]

    p1_path = LOCK_DIR / ver["session_1"]["probe_file"]
    p2_path = LOCK_DIR / ver["session_2"]["probe_file"]
    assert build_lock.compute_lock_sha256(p1_path) == ver["session_1"]["probe_sha256"]
    assert build_lock.compute_lock_sha256(p2_path) == ver["session_2"]["probe_sha256"]

    p1 = json.loads(p1_path.read_text(encoding="utf-8"))
    p2 = json.loads(p2_path.read_text(encoding="utf-8"))
    assert p1["lock"]["image_id"] == "im-TzzLE4tqxokGP5VGtiiDC8"
    assert p2["lock"]["image_id"] == "im-TzzLE4tqxokGP5VGtiiDC8"

    # Re-validate BOTH untouched historical probes against the #774 layered lock + receipt + modal_app.py:
    # every runtime/GPU/env check must match, and freeze diff must be EXACTLY aiohttp + mako (2 packages).
    expected_layered_diff = [
        {"package": "aiohttp", "expected": "3.14.4", "actual": "3.13.5"},
        {"package": "mako", "expected": "1.4.2", "actual": "1.3.11"},
    ]
    for rep in (p1, p2):
        reval = probe.run_probe_and_validate(
            lock_path=LOCK_FILE,
            probe_data=rep["probe"],
            lock_receipt_path=LOCK_RECEIPT_FILE,
            lock_sha256_path=LOCK_SHA_FILE,
            modal_app_path=MODAL_APP_PATH,
            require_gpu=True,
            require_env_vars=True,
        )
        assert reval.ok is False
        assert reval.report["lock_diff"]["missing"] == []
        assert reval.report["lock_diff"]["extra"] == []
        assert reval.report["lock_diff"]["whitelisted_diffs"] == []
        assert reval.report["lock_diff"]["version_mismatch"] == expected_layered_diff
        assert reval.errors == ("package_lock_mismatch:missing=0:extra=0:version_mismatch=2",)
        assert reval.report["probe"]["gpu"]["name"] == "NVIDIA L4"
        assert reval.report["probe"]["python"]["version"] == "3.12.10"
        assert reval.report["probe"]["torch"]["version"] == "2.14.0+cu130"
        assert reval.report["probe"]["torch"]["cuda"] == "13.0"
        assert reval.report["probe"]["cudnn"]["version_int"] == 92400

    # Default require_vm_identity=True fails closed on archived r1 legacy receipts lacking gpu.uuid/boot_id
    cmp_strict = probe.compare_two_session_probes(p1, p2)
    assert cmp_strict["ok"] is False
    assert any("missing_gpu_uuid" in e for e in cmp_strict["errors"])
    assert any("missing_boot_id" in e for e in cmp_strict["errors"])

    # Explicitly opt out ONLY for archived r1 legacy historical receipts (captured pre-r2 telemetry)
    cmp = probe.compare_two_session_probes(p1, p2, require_vm_identity=False)
    assert cmp["ok"] is True
    assert cmp["session_1"] != cmp["session_2"]
    assert cmp["package_count"] == 188
    assert cmp["session_1_whitelisted_diffs"] == 0
    assert cmp["session_2_whitelisted_diffs"] == 0


def test_nvidia_l4_present_but_torch_cuda_unavailable_fails_closed() -> None:
    """N1: kills surviving mutation at probe.py `if not torch_info.get('cuda_available')`."""
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    broken_cuda_probe = _make_valid_probe(
        lock_pkgs,
        gpu_name="NVIDIA L4",
        gpu_available=True,
        cuda_available=False,
    )
    assert broken_cuda_probe["gpu"]["name"] == "NVIDIA L4"
    assert broken_cuda_probe["torch"]["cuda_available"] is False

    res = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=broken_cuda_probe,
        lock_receipt_path=LOCK_RECEIPT_FILE,
        lock_sha256_path=LOCK_SHA_FILE,
        modal_app_path=MODAL_APP_PATH,
        require_gpu=True,
        require_env_vars=True,
    )
    assert res.ok is False
    assert "torch_cuda_not_available" in res.errors
    assert not any("gpu_name_mismatch" in e for e in res.errors)


def test_extract_modal_app_env_parses_and_fails_closed() -> None:
    live_env = build_lock.extract_modal_app_env(MODAL_APP_PATH.read_text(encoding="utf-8"))
    assert live_env == build_lock.REQUIRED_MODAL_ENV_VARS

    # Accepts ** splat on Image.from_id and exact whitelisted tabpack_image .env()
    src_with_whitelisted_tabpack = (
        'dep = modal.Image.from_id("im-AAA").env({"A": "1", **_EXTRA})\n'
        'tabpack_image = dep.pip_install("uv").env({"STOCKVISION_TABPACK_ROOT": "/opt/tabpack"})\n'
    )
    assert build_lock.extract_modal_app_env(src_with_whitelisted_tabpack) == {"A": "1"}

    # Fail-closed on ANY non-whitelisted .env() call anywhere in modal_app.py (#779 N1)
    with pytest.raises(build_lock.LockError, match="modal_app_unexpected_env_call"):
        build_lock.extract_modal_app_env(
            'dep = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'image = dep.add_local_dir("a").env({"OMP_NUM_THREADS": "1"})\n'
        )
    with pytest.raises(build_lock.LockError, match="modal_app_unexpected_env_call"):
        build_lock.extract_modal_app_env(
            'dep = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'other = dep.pip_install("uv").env({"OTHER": "2"})\n'
        )
    # Local variable named tabpack_image inside a function is NOT whitelisted
    with pytest.raises(build_lock.LockError, match="modal_app_unexpected_env_call"):
        build_lock.extract_modal_app_env(
            'dep = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'def f():\n'
            '    tabpack_image = dep.env({"STOCKVISION_TABPACK_ROOT": "/opt/tabpack"})\n'
        )
    # Nested .env() inside an argument of tabpack_image chain is NOT whitelisted
    with pytest.raises(build_lock.LockError, match="modal_app_unexpected_env_call"):
        build_lock.extract_modal_app_env(
            'dep = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'tabpack_image = dep.add_local_dir(other.env({"OMP_NUM_THREADS": "1"}))\n'
        )
    # Whitelisted tabpack_image rejects extra keys, wrong values, ** splats, and duplicate .env() calls
    with pytest.raises(build_lock.LockError, match="modal_app_whitelisted_env_mismatch"):
        build_lock.extract_modal_app_env(
            'dep = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'tabpack_image = dep.env({"STOCKVISION_TABPACK_ROOT": "/opt/tabpack", "OMP_NUM_THREADS": "1"})\n'
        )
    with pytest.raises(build_lock.LockError, match="modal_app_whitelisted_env_mismatch"):
        build_lock.extract_modal_app_env(
            'dep = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'tabpack_image = dep.env({"STOCKVISION_TABPACK_ROOT": "/tmp/other"})\n'
        )
    with pytest.raises(build_lock.LockError, match="modal_app_env_splat_not_allowed"):
        build_lock.extract_modal_app_env(
            'dep = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'tabpack_image = dep.env({"STOCKVISION_TABPACK_ROOT": "/opt/tabpack", **_SNEAKY})\n'
        )
    with pytest.raises(build_lock.LockError, match="modal_app_duplicate_whitelisted_env_call"):
        build_lock.extract_modal_app_env(
            'dep = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'tabpack_image = dep.env({"STOCKVISION_TABPACK_ROOT": "/opt/tabpack"}).env({"STOCKVISION_TABPACK_ROOT": "/opt/tabpack"})\n'
        )

    # Core Image.from_id fail-closed cases
    with pytest.raises(build_lock.LockError, match="modal_app_env_not_found"):
        build_lock.extract_modal_app_env('dep = modal.Image.from_id("im-AAA")\n')
    with pytest.raises(build_lock.LockError, match="modal_app_env_empty"):
        build_lock.extract_modal_app_env('dep = modal.Image.from_id("im-AAA").env({**_EXTRA})\n')
    with pytest.raises(build_lock.LockError, match="modal_app_env_non_dict_literal"):
        build_lock.extract_modal_app_env('dep = modal.Image.from_id("im-AAA").env(ENV_DICT)\n')
    with pytest.raises(build_lock.LockError, match="modal_app_env_non_literal_key"):
        build_lock.extract_modal_app_env('dep = modal.Image.from_id("im-AAA").env({K: "1"})\n')
    with pytest.raises(build_lock.LockError, match="modal_app_env_non_literal_value"):
        build_lock.extract_modal_app_env('dep = modal.Image.from_id("im-AAA").env({"A": VAL})\n')
    with pytest.raises(build_lock.LockError, match="modal_app_env_duplicate_key"):
        build_lock.extract_modal_app_env('dep = modal.Image.from_id("im-AAA").env({"A": "1", "A": "2"})\n')
    with pytest.raises(build_lock.LockError, match="modal_app_env_ambiguous"):
        build_lock.extract_modal_app_env(
            'a = modal.Image.from_id("im-AAA").env({"A": "1"})\n'
            'b = modal.Image.from_id("im-AAA").env({"A": "2"})\n'
        )


def test_vm_independence_telemetry_gpu_uuid_and_boot_id(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """N2: _collect_nvidia_smi records gpu.uuid, _collect_boot_id reads boot_id, and cross-session rejects duplicates."""
    # 1. _collect_nvidia_smi parses 4th CSV column (uuid)
    monkeypatch.setattr(probe.shutil, "which", lambda cmd: "/usr/bin/nvidia-smi" if cmd == "nvidia-smi" else None)

    def fake_run(cmd: list[str], *, capture_output: bool, text: bool):
        assert "--query-gpu=name,memory.total,driver_version,uuid" in cmd
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout="NVIDIA L4, 23034, 580.82.07, GPU-11111111-2222-3333-4444-555555555555\n",
            stderr="",
        )

    monkeypatch.setattr(probe.subprocess, "run", fake_run)
    smi = probe._collect_nvidia_smi()
    assert smi["available"] is True
    assert smi["name"] == "NVIDIA L4"
    assert smi["vram_mb"] == 23034
    assert smi["driver_version"] == "580.82.07"
    assert smi["uuid"] == "GPU-11111111-2222-3333-4444-555555555555"

    # 1b. _collect_boot_id returns trimmed boot_id when Linux proc file exists, None otherwise
    fake_boot = tmp_path / "boot_id"
    fake_boot.write_text("9a8b7c6d-1111-2222-3333-444455556666\n", encoding="utf-8")
    real_path = probe.Path
    monkeypatch.setattr(probe, "Path", lambda p: fake_boot if str(p) == "/proc/sys/kernel/random/boot_id" else real_path(p))
    assert probe._collect_boot_id() == "9a8b7c6d-1111-2222-3333-444455556666"
    fake_boot.unlink()
    assert probe._collect_boot_id() is None
    monkeypatch.setattr(probe, "Path", real_path)

    # 2. compare_two_session_probes enforces distinct gpu.uuid and host.boot_id when present
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    s1 = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s1",
            gpu_uuid="GPU-aaaa",
            boot_id="boot-1111",
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    s2_distinct = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s2",
            gpu_uuid="GPU-bbbb",
            boot_id="boot-2222",
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    ok_cmp = probe.compare_two_session_probes(s1, s2_distinct)
    assert ok_cmp["ok"] is True
    assert ok_cmp["gpu_uuid_distinct"] is True
    assert ok_cmp["boot_id_distinct"] is True

    # Same gpu.uuid -> FAIL
    s2_same_gpu = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s2",
            gpu_uuid="GPU-aaaa",
            boot_id="boot-2222",
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    bad_gpu_cmp = probe.compare_two_session_probes(s1, s2_same_gpu)
    assert bad_gpu_cmp["ok"] is False
    assert any("same_gpu_uuid" in e for e in bad_gpu_cmp["errors"])

    # Same host.boot_id -> FAIL
    s2_same_boot = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s2",
            gpu_uuid="GPU-bbbb",
            boot_id="boot-1111",
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    bad_boot_cmp = probe.compare_two_session_probes(s1, s2_same_boot)
    assert bad_boot_cmp["ok"] is False
    assert any("same_boot_id" in e for e in bad_boot_cmp["errors"])

    # Missing or whitespace-only gpu.uuid / host.boot_id -> FAIL CLOSED by default (#779 / #728 r2 N3)
    s2_no_gpu_uuid = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s2",
            gpu_uuid="   ",
            boot_id="boot-2222",
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    miss_gpu_cmp = probe.compare_two_session_probes(s1, s2_no_gpu_uuid)
    assert miss_gpu_cmp["ok"] is False
    assert any("missing_gpu_uuid" in e for e in miss_gpu_cmp["errors"])
    assert not any("missing_boot_id" in e for e in miss_gpu_cmp["errors"])
    assert miss_gpu_cmp["gpu_uuid_distinct"] is None

    s1_no_boot_id = probe.run_probe_and_validate(
        lock_path=LOCK_FILE,
        probe_data=_make_valid_probe(
            lock_pkgs,
            session_name="r33-c1-s1",
            gpu_uuid="GPU-aaaa",
            boot_id=None,
        ),
        lock_receipt_path=LOCK_RECEIPT_FILE,
        require_gpu=True,
        require_env_vars=True,
    ).report
    miss_boot_cmp = probe.compare_two_session_probes(s1_no_boot_id, s2_distinct)
    assert miss_boot_cmp["ok"] is False
    assert any("missing_boot_id" in e for e in miss_boot_cmp["errors"])
    assert not any("missing_gpu_uuid" in e for e in miss_boot_cmp["errors"])
    assert miss_boot_cmp["boot_id_distinct"] is None

    # require_vm_identity=False allows missing fields (legacy r1 receipts) but still rejects duplicate IDs
    assert probe.compare_two_session_probes(s1_no_boot_id, s2_no_gpu_uuid, require_vm_identity=False)["ok"] is True
    dup_legacy_cmp = probe.compare_two_session_probes(s1, s2_same_gpu, require_vm_identity=False)
    assert dup_legacy_cmp["ok"] is False
    assert any("same_gpu_uuid" in e for e in dup_legacy_cmp["errors"])


def test_probe_rejects_mismatched_lock_receipt_required_env_vars(tmp_path: Path) -> None:
    """#728 r2 CR N2: kills surviving mutant at probe.py modal_env vs lock_receipt.required_env_vars."""
    lock_pkgs = build_lock.parse_lock_file(LOCK_FILE)
    good_probe = _make_valid_probe(lock_pkgs, gpu_uuid="GPU-n2", boot_id="boot-n2")
    base_receipt = json.loads(LOCK_RECEIPT_FILE.read_text(encoding="utf-8"))

    bad_env_cases = {
        "modified_value": {**build_lock.REQUIRED_MODAL_ENV_VARS, "PYTHONHASHSEED": "0"},
        "extra_key": {**build_lock.REQUIRED_MODAL_ENV_VARS, "OMP_NUM_THREADS": "1"},
        "deleted_key": {k: v for k, v in build_lock.REQUIRED_MODAL_ENV_VARS.items() if k != "PYTHONHASHSEED"},
        "missing_field": None,
    }

    for name, bad_env in bad_env_cases.items():
        mutated = dict(base_receipt)
        if bad_env is None:
            mutated.pop("required_env_vars", None)
        else:
            mutated["required_env_vars"] = bad_env
        receipt_path = tmp_path / f"lock_receipt_{name}.json"
        receipt_path.write_text(json.dumps(mutated), encoding="utf-8")

        # With live modal_app.py (which matches REQUIRED_MODAL_ENV_VARS), ONLY receipt comparison fails
        res_with_modal = probe.run_probe_and_validate(
            lock_path=LOCK_FILE,
            probe_data=good_probe,
            lock_receipt_path=receipt_path,
            lock_sha256_path=LOCK_SHA_FILE,
            modal_app_path=MODAL_APP_PATH,
            require_gpu=True,
            require_env_vars=True,
        )
        assert res_with_modal.ok is False, f"{name} with modal_app unexpectedly passed"
        assert any("modal_env_vars_mismatch" in e and "lock_receipt=" in e for e in res_with_modal.errors), (
            f"{name}: expected lock_receipt mismatch in {res_with_modal.errors}"
        )

        # Without modal_app_path, receipt vs REQUIRED_MODAL_ENV_VARS still fails closed
        res_no_modal = probe.run_probe_and_validate(
            lock_path=LOCK_FILE,
            probe_data=good_probe,
            lock_receipt_path=receipt_path,
            lock_sha256_path=LOCK_SHA_FILE,
            modal_app_path=None,
            require_gpu=True,
            require_env_vars=True,
        )
        assert res_no_modal.ok is False, f"{name} without modal_app unexpectedly passed"
        assert any("lock_receipt_env_vars_mismatch" in e for e in res_no_modal.errors)


