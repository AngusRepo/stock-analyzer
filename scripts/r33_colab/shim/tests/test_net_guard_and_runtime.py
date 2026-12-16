"""Tests for `net_guard`, zero-credential enforcement, code layout, and `shim_tree_sha256` receipt."""
from __future__ import annotations

import asyncio
import json
import os
import socket
import urllib.request
from pathlib import Path

import pytest

from scripts.r33_colab.shim.exceptions import (
    OutboundNetworkBlockedError,
    VmCredentialLeakError,
)
from scripts.r33_colab.shim.net_guard import is_net_guard_active, net_guard_context
from scripts.r33_colab.shim.runtime import (
    DETERMINISTIC_ML_ENV,
    SHIM_RECEIPT_SCHEMA_VERSION,
    ShimRuntime,
    ShimRuntimeConfig,
    assert_zero_vm_credentials,
    compute_shim_tree_sha256,
    setup_modal_code_layout,
)

REPO_ROOT = Path(__file__).resolve().parents[4]
TEST_PRODUCER_SHA = "b" * 40


def test_net_guard_blocks_httpx_urllib_requests_urllib3_and_external_socket() -> None:
    import httpx
    import requests
    import urllib3

    assert is_net_guard_active() is False
    with net_guard_context():
        assert is_net_guard_active() is True

        # 1. httpx sync + async + Client
        with pytest.raises(OutboundNetworkBlockedError):
            httpx.post("https://controller.invalid/webhook", json={"ok": True})
        with pytest.raises(OutboundNetworkBlockedError):
            httpx.get("https://example.invalid/")
        with pytest.raises(OutboundNetworkBlockedError):
            with httpx.Client() as client:
                client.post("https://controller.invalid/webhook")

        async def _try_async_httpx() -> None:
            async with httpx.AsyncClient() as client:
                await client.post("https://controller.invalid/webhook")

        with pytest.raises(OutboundNetworkBlockedError):
            asyncio.run(_try_async_httpx())

        # 2. urllib.request
        with pytest.raises(OutboundNetworkBlockedError):
            urllib.request.urlopen("https://example.invalid/data")

        # 3. requests
        with pytest.raises(OutboundNetworkBlockedError):
            requests.get("https://example.invalid/api")
        with pytest.raises(OutboundNetworkBlockedError):
            requests.Session().post("https://example.invalid/api")

        # 4. urllib3
        with pytest.raises(OutboundNetworkBlockedError):
            urllib3.PoolManager().request("GET", "https://example.invalid/")

        # 5. Low-level external socket connect / create_connection / UDP sendto
        with pytest.raises(OutboundNetworkBlockedError):
            socket.create_connection(("1.1.1.1", 443), timeout=1.0)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            with pytest.raises(OutboundNetworkBlockedError):
                sock.connect(("8.8.8.8", 53))
            with pytest.raises(OutboundNetworkBlockedError):
                sock.connect_ex(("8.8.8.8", 53))
        finally:
            sock.close()
        udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            with pytest.raises(OutboundNetworkBlockedError):
                udp.sendto(b"probe", ("8.8.8.8", 53))
            with pytest.raises(OutboundNetworkBlockedError):
                udp.sendto(b"probe", 0, ("1.1.1.1", 53))
        finally:
            udp.close()

        # 6. Loopback TCP & UDP sockets remain allowed (required for local broker IPC)
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = srv.getsockname()[1]
        cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            cli.connect(("127.0.0.1", port))
            conn, _ = srv.accept()
            conn.close()
        finally:
            cli.close()
            srv.close()

        udp_srv = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_srv.bind(("127.0.0.1", 0))
        udp_cli = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            udp_cli.sendto(b"ping", udp_srv.getsockname())
            data, _ = udp_srv.recvfrom(16)
            assert data == b"ping"
        finally:
            udp_cli.close()
            udp_srv.close()

    assert is_net_guard_active() is False


@pytest.mark.parametrize(
    "bad_key",
    [
        "GOOGLE_APPLICATION_CREDENTIALS",
        "GOOGLE_APPLICATION_CREDENTIALS_JSON",
        "CLOUDFLARE_API_TOKEN",
        "CF_API_TOKEN",
        "CF_D1_DB_ID",
        "ML_CONTROLLER_TOKEN",
        "ML_CONTROLLER_SECRET",
        "MODAL_TOKEN_SECRET",
        "FINLAB_API_KEY",
        "RETRAIN_CALLBACK_TOKEN",
        "TOTP_SECRET",
    ],
)
def test_zero_vm_credentials_fails_closed_on_env_var_without_echoing_secret(bad_key: str) -> None:
    sentinel_value = "synthetic-test-placeholder-value-never-echo"
    env = {"PATH": "/usr/bin", "PYTHONHASHSEED": "42", bad_key: sentinel_value}
    with pytest.raises(VmCredentialLeakError) as exc_info:
        assert_zero_vm_credentials(env=env)
    msg = str(exc_info.value)
    assert bad_key in msg
    assert sentinel_value not in msg


def test_zero_vm_credentials_fails_closed_on_credential_file(tmp_path: Path) -> None:
    fake_key = tmp_path / "gcs-credentials.json"
    fake_key.write_text('{"type":"service_account"}', encoding="utf-8")
    with pytest.raises(VmCredentialLeakError) as exc_info:
        assert_zero_vm_credentials(env={"PATH": "/usr/bin"}, check_paths=[fake_key])
    assert str(fake_key) in str(exc_info.value)


def test_shim_runtime_blocks_launch_when_credential_present(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(tmp_path / "adc.json"))
    cfg = ShimRuntimeConfig(
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=tmp_path / "staged",
        outbox_dir=tmp_path / "outbox",
    )
    with pytest.raises(VmCredentialLeakError):
        with ShimRuntime(cfg):
            pass


def test_shim_runtime_env_code_layout_and_shim_tree_sha256_receipt(tmp_path: Path) -> None:
    # 1. Modal code layout matches modal_app.py:146-157
    layout = setup_modal_code_layout(REPO_ROOT, tmp_path / "modal_root")
    for expected in (
        "app",
        "scripts",
        "tools",
        "services",
        "schemas",
        "data/feature_registry",
        "data/finlab_source_contract.json",
        "modal_app.py",
    ):
        assert (layout / expected).exists(), f"Missing Modal layout entry: {expected}"

    # 2. Deterministic shim_tree_sha256 excludes tests/ and __pycache__/
    fake_shim = tmp_path / "fake_shim"
    (fake_shim / "modal_shim").mkdir(parents=True)
    (fake_shim / "tests").mkdir(parents=True)
    (fake_shim / "__pycache__").mkdir(parents=True)
    (fake_shim / "scheduler.py").write_text("x = 1\n", encoding="utf-8")
    (fake_shim / "modal_shim" / "api.py").write_text("y = 2\n", encoding="utf-8")
    (fake_shim / "tests" / "test_a.py").write_text("assert True\n", encoding="utf-8")
    (fake_shim / "__pycache__" / "scheduler.cpython-311.pyc").write_bytes(b"\x00\x01")

    h1 = compute_shim_tree_sha256(fake_shim)
    h2 = compute_shim_tree_sha256(fake_shim)
    assert len(h1) == 64 and h1 == h2

    # Mutating tests/ or __pycache__/ MUST NOT change shim_tree_sha256
    (fake_shim / "tests" / "test_a.py").write_text("assert 1 == 1\n", encoding="utf-8")
    (fake_shim / "__pycache__" / "extra.pyc").write_bytes(b"\x02\x03")
    assert compute_shim_tree_sha256(fake_shim) == h1

    # Mutating shim source MUST change shim_tree_sha256
    (fake_shim / "scheduler.py").write_text("x = 2\n", encoding="utf-8")
    assert compute_shim_tree_sha256(fake_shim) != h1

    # 3. ShimRuntime sets STOCKVISION_SOURCE_SHA & deterministic env, writes receipt with shim_tree_sha256
    real_shim_sha = compute_shim_tree_sha256()
    assert len(real_shim_sha) == 64

    prev_sha = os.environ.get("STOCKVISION_SOURCE_SHA")
    cfg = ShimRuntimeConfig(
        producer_sha=TEST_PRODUCER_SHA,
        staged_dir=tmp_path / "staged",
        outbox_dir=tmp_path / "outbox",
        repo_root=REPO_ROOT,
        execution_mode="thread",
    )
    receipt_path = tmp_path / "work" / "execution_receipt.json"
    with ShimRuntime(cfg) as rt:
        assert os.environ["STOCKVISION_SOURCE_SHA"] == TEST_PRODUCER_SHA
        for k, v in DETERMINISTIC_ML_ENV.items():
            assert os.environ[k] == v
        assert rt.shim_tree_sha256 == real_shim_sha

        from google.cloud import storage

        storage.Client().bucket("mirror").blob("walk_forward/oof_cohorts/c1/x.json").upload_from_string('{"ok":1}')
        receipt = rt.write_execution_receipt(receipt_path, run_mode="oof", cohort_id="c1", run_key="rk1")

    assert os.environ.get("STOCKVISION_SOURCE_SHA") == prev_sha
    assert receipt_path.is_file()
    loaded = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert loaded["schema_version"] == SHIM_RECEIPT_SCHEMA_VERSION
    assert loaded["shim_tree_sha256"] == real_shim_sha
    assert loaded["shim_sha256"] == real_shim_sha
    assert loaded["producer_source_sha"] == TEST_PRODUCER_SHA
    assert loaded["outbox_file_count"] == 1
    assert "walk_forward/oof_cohorts/c1/x.json" in loaded["files"]
    assert loaded["net_guard"]["enabled"] is True
    assert loaded["net_guard"]["scope"] == "python_tcp_udp_http_loopback_only"
    assert receipt["shim_tree_sha256"] == real_shim_sha


def test_vm_credential_paths_include_colab_adc_and_run_job_defaults_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """S5: default VM paths include Colab ADC path, and run_job CLI checks VM paths by default."""
    from scripts.r33_colab.shim import run_job
    from scripts.r33_colab.shim.runtime import default_vm_credential_paths

    paths = default_vm_credential_paths()
    assert Path("/content/.config/application_default_credentials.json") in paths
    assert Path("/content/.config/gcloud/application_default_credentials.json") in paths

    # Verify HOME-relative credential file triggers VmCredentialLeakError when check_default_vm_paths=True
    fake_home = tmp_path / "fake_home"
    adc = fake_home / ".config" / "gcloud" / "application_default_credentials.json"
    adc.parent.mkdir(parents=True)
    adc.write_text('{"type":"authorized_user"}', encoding="utf-8")
    monkeypatch.setenv("HOME", str(fake_home))
    with pytest.raises(VmCredentialLeakError) as exc_info:
        assert_zero_vm_credentials(env={"PATH": "/usr/bin"}, check_default_vm_paths=True)
    assert str(adc) in str(exc_info.value)

    # Verify run_job CLI defaults check_default_vm_credential_paths=True and supports --no-check-vm-credential-paths
    captured: list[bool] = []

    def _fake_run_shim_job(**kwargs):
        captured.append(bool(kwargs["check_default_vm_credential_paths"]))
        return {
            "orchestrator_result": {},
            "execution_receipt": {"shim_tree_sha256": "0" * 64, "outbox_file_count": 0},
        }

    req_file = tmp_path / "req.json"
    req_file.write_text("{}", encoding="utf-8")
    monkeypatch.setattr(run_job, "run_shim_job", _fake_run_shim_job)

    base_argv = [
        "--run-mode", "oof",
        "--producer-sha", TEST_PRODUCER_SHA,
        "--staged-dir", str(tmp_path / "staged"),
        "--outbox-dir", str(tmp_path / "outbox"),
        "--cohort-id", "c-test",
        "--request-path", str(req_file),
    ]
    assert run_job.main(base_argv) == 0
    assert run_job.main([*base_argv, "--no-check-vm-credential-paths"]) == 0
    assert captured == [True, False]
