"""Unit tests for `transport.py` and `ledger.py` (redaction, D3, watchdog, CU meter, run.json freeze)."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

from scripts.r33_colab.runner.ledger import (
    DECEMBER_TOTAL_CU_CAP,
    DualCuMeter,
    FrozenVersionDriftError,
    ImmutableRunRecord,
    L4_CU_PER_HOUR,
    MAX_VM_WALL_S,
    MONTHLY_TOTAL_CU_CAP,
    MonthlyCuBudgetExceededError,
    check_monthly_cu_budget,
    compute_wall_cu,
    resolve_stage_cu_cap,
    write_or_verify_run_json,
)
from scripts.r33_colab.runner.transport import (
    ColabTransport,
    ColabUsageSnapshot,
    L4UnavailableError,
    SessionCleanupError,
    TransportError,
    UPLOAD_KEEPALIVE_INTERVAL_S,
    UPLOAD_KEEPALIVE_SCRIPT_FILENAME,
    UPLOAD_KEEPALIVE_TIMEOUT_S,
    ZeroCredentialViolationError,
    _redact_secrets,
    assert_zero_vm_credentials,
    parse_colab_sessions_output,
    parse_colab_usage_output,
    redact_structure,
)


class TestSecretRedaction:
    def test_redacts_tokens_bearer_keychain_bucket_totp_and_gcp_keys(self) -> None:
        raw = (
            "colab-runtime-proxy-token=tok_abc123 "
            "X-Colab-Runtime-Proxy-Token: proxy_xyz987 "
            "Authorization: Bearer eyJhbGciOi.payload.sig "
            "gs://prod-models-secret-bucket/walk_forward/file.npz "
            "https://storage.googleapis.com/storage/v1/b/prod-models-secret-bucket/o/x "
            "ghp_1234567890abcdef1234567890abcdef1234 "
            "ya29.a0AfH6SMBxVeryLongOAuthTokenHere "
            "totp_secret=JBSWY3DPEHPK3PXP "
            "go run-202612 482910 "
            "resume run-202612 918273 "
            "security find-generic-password -s r33 -w: MyKeychainPass99 "
            "-----BEGIN PRIVATE KEY-----\nMIIEvAIBADANBgkqhkiG9w0BAQ\n-----END PRIVATE KEY-----"
        )
        redacted = _redact_secrets(raw, extra_secrets=("explicit-secret-val",))
        for leak in (
            "tok_abc123",
            "proxy_xyz987",
            "eyJhbGciOi.payload.sig",
            "prod-models-secret-bucket",
            "ghp_1234567890abcdef1234567890abcdef1234",
            "ya29.a0AfH6SMBxVeryLongOAuthTokenHere",
            "JBSWY3DPEHPK3PXP",
            "482910",
            "918273",
            "MyKeychainPass99",
            "MIIEvAIBADANBgkqhkiG9w0BAQ",
        ):
            assert leak not in redacted, f"Secret leaked into redacted output: {leak}"

    def test_redact_structure_handles_nested_dicts_and_lists(self) -> None:
        nested = {
            "msg": "Bearer secret_jwt_token",
            "paths": ["gs://my-bucket-123/a/b.npz", "custom_secret_xyz"],
            "nested": {"cf_api_token": "cf_api_token=supersecretcf"},
        }
        cleaned = redact_structure(nested, extra_secrets=("custom_secret_xyz",))
        dump = json.dumps(cleaned)
        assert "secret_jwt_token" not in dump
        assert "my-bucket-123" not in dump
        assert "custom_secret_xyz" not in dump
        assert "supersecretcf" not in dump


class TestZeroVmCredentials:
    @pytest.mark.parametrize(
        "bad_env",
        [
            {"GOOGLE_APPLICATION_CREDENTIALS": "/tmp/sa.json"},
            {"CF_API_TOKEN": "tok"},
            {"ML_CONTROLLER_TOKEN": "tok"},
            {"TOTP_SECRET": "base32"},
            {"GCS_BUCKET_NAME": "some-bucket"},
            {"COLAB_SECRET_FOO": "bar"},
            {"FINLAB_API_KEY": "key"},
        ],
    )
    def test_rejects_forbidden_env_vars(self, bad_env: dict[str, str]) -> None:
        with pytest.raises(ZeroCredentialViolationError, match="vm_credential_env_forbidden"):
            assert_zero_vm_credentials(vm_env=bad_env, staged_paths=[])

    @pytest.mark.parametrize(
        "bad_path",
        [
            ".env",
            "config/.env.production",
            "creds/service_account.json",
            "gcp_key.json",
            "keys/private.pem",
            "auth/secret.key",
            ".netrc",
        ],
    )
    def test_rejects_forbidden_credential_files(self, bad_path: str) -> None:
        with pytest.raises(ZeroCredentialViolationError, match="vm_credential_file_forbidden"):
            assert_zero_vm_credentials(vm_env={}, staged_paths=[bad_path])

    def test_allows_clean_deterministic_env_and_data_files(self) -> None:
        assert_zero_vm_credentials(
            vm_env={
                "PYTHONHASHSEED": "42",
                "CUBLAS_WORKSPACE_CONFIG": ":4096:8",
                "TORCH_FLOAT32_MATMUL_PRECISION": "high",
                "STOCKVISION_SOURCE_SHA": "a" * 40,
            },
            staged_paths=[
                "universal/prep/batch_0.npz",
                "universal/prep/manifest.json",
                "walk_forward/oof_cohorts/c1/oof_request.json",
            ],
        )


class TestTransportParsingAndGuards:
    def test_create_session_forbids_a100_or_non_l4(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Card #996 §1: Only exact uppercase "A100" and "L4" are permitted; lowercase / T4 / other fail closed.
        transport = ColabTransport(colab_bin="colab")
        seen_cmds: list[list[str]] = []

        def fake_cli(args, *, timeout=None):
            seen_cmds.append(list(args))
            return subprocess.CompletedProcess(args=["colab", *args], returncode=0, stdout="ok", stderr="")

        monkeypatch.setattr(transport, "_cli", fake_cli)
        for bad in ("T4", "V100", "a100", "l4", "A100 ", ""):
            with pytest.raises(ValueError, match="disallowed_gpu_type"):
                transport.create_session("sv-r33-test", gpu_type=bad)
        res_a100 = transport.create_session("sv-r33-test", gpu_type="A100")
        assert res_a100["gpu_type"] == "A100"
        res_l4 = transport.create_session("sv-r33-test", gpu_type="L4")
        assert res_l4["gpu_type"] == "L4"
        assert seen_cmds == [
            ["new", "-s", "sv-r33-test", "--gpu", "A100"],
            ["new", "-s", "sv-r33-test", "--gpu", "L4"],
        ]

    def test_create_session_detects_l4_unavailability(self, monkeypatch: pytest.MonkeyPatch) -> None:
        transport = ColabTransport(colab_bin="colab")

        def fake_cli(args, *, timeout=None):
            return subprocess.CompletedProcess(
                args=["colab", *args],
                returncode=1,
                stdout="",
                stderr="Error: No L4 GPU capacity available (Bearer tok_leak_123)",
            )

        monkeypatch.setattr(transport, "_cli", fake_cli)
        with pytest.raises(L4UnavailableError) as exc_info:
            transport.create_session("sv-r33-1", gpu_type="L4")
        assert "tok_leak_123" not in str(exc_info.value)

    def test_usage_and_sessions_parsers(self) -> None:
        snap1 = parse_colab_usage_output('{"remaining_cu": 2464.57}')
        snap2 = parse_colab_usage_output("Available: 2450.00 CU")
        assert snap2.delta_from(snap1) == pytest.approx(14.57, abs=1e-4)

        snap_u1 = parse_colab_usage_output("used: 10.5 CU")
        snap_u2 = parse_colab_usage_output("used: 23.0 CU")
        assert snap_u2.delta_from(snap_u1) == pytest.approx(12.5, abs=1e-4)

        assert parse_colab_sessions_output("No active sessions\n") == []
        assert parse_colab_sessions_output('[{"name": "sv-r33-1"}]') == ["sv-r33-1"]
        assert parse_colab_sessions_output("NAME STATUS\nsv-r33-1 running\n") == ["sv-r33-1"]

    def test_verify_sessions_empty_raises_when_session_remains(self, monkeypatch: pytest.MonkeyPatch) -> None:
        transport = ColabTransport(colab_bin="colab")
        monkeypatch.setattr(transport, "list_sessions", lambda: ["sv-r33-1"])
        with pytest.raises(SessionCleanupError, match="colab_session_still_active"):
            transport.verify_sessions_empty(session_name="sv-r33-1")

    def test_upload_chunked_splits_large_files_and_cleans_chunks(self, tmp_path: Path) -> None:
        big_file = tmp_path / "data.tar"
        big_file.write_bytes(b"x" * 250)
        uploaded: list[tuple[str, str, int]] = []
        transport = ColabTransport(upload_chunk_bytes=100)

        def fake_upload(session_name: str, local_path: Path, remote_path: str) -> None:
            uploaded.append((session_name, remote_path, local_path.stat().st_size))

        transport.upload_file = fake_upload  # type: ignore[method-assign]
        chunks_dir = tmp_path / "chunks"
        parts = transport.upload_chunked("sv-1", big_file, "/content", chunks_dir)
        assert parts == [
            "/content/data.tar.part000",
            "/content/data.tar.part001",
            "/content/data.tar.part002",
        ]
        assert [sz for _, _, sz in uploaded] == [100, 100, 50]
        assert not chunks_dir.exists()

    def test_upload_chunked_sends_periodic_keepalive_at_configured_interval(self, tmp_path: Path) -> None:
        big_file = tmp_path / "inputs.tar"
        big_file.write_bytes(b"z" * 450)  # 5 chunks of 100/100/100/100/50 bytes
        now = [1000.0]
        events: list[tuple[str, Any]] = []

        transport = ColabTransport(
            upload_chunk_bytes=100,
            monotonic_fn=lambda: now[0],
        )
        assert transport.upload_keepalive_interval_s == UPLOAD_KEEPALIVE_INTERVAL_S == 180.0
        assert transport.upload_keepalive_timeout_s == UPLOAD_KEEPALIVE_TIMEOUT_S == 30.0

        def fake_upload(session_name: str, local_path: Path, remote_path: str) -> None:
            events.append(("upload", remote_path, now[0]))
            # Simulate each chunk taking 100s on a slow region (>180s after 2 chunks).
            now[0] += 100.0

        def fake_exec(session_name: str, script_path: Path, *, timeout: float):
            assert script_path.name == UPLOAD_KEEPALIVE_SCRIPT_FILENAME
            assert "r33_upload_keepalive_ok" in script_path.read_text(encoding="utf-8")
            assert timeout == UPLOAD_KEEPALIVE_TIMEOUT_S
            events.append(("keepalive", session_name, now[0]))
            now[0] += 1.0
            return 0, False, "r33_upload_keepalive_ok\n", ""

        transport.upload_file = fake_upload  # type: ignore[method-assign]
        transport.exec_script = fake_exec  # type: ignore[method-assign]

        chunks_dir = tmp_path / "chunks_ka"
        parts = transport.upload_chunked("sv-ka", big_file, "/content", chunks_dir)
        assert len(parts) == 5
        assert not chunks_dir.exists()

        # Chunk 0 (1000->1100), Chunk 1 (1100->1200) => elapsed 200 >= 180 -> ping #1 before Chunk 2
        # Chunk 2 (1201->1301), Chunk 3 (1301->1401) => elapsed 200 >= 180 -> ping #2 before Chunk 4
        # Chunk 4 (1402->1502) -> done (no trailing ping)
        ka_events = [ev for ev in events if ev[0] == "keepalive"]
        assert len(ka_events) == 2
        assert events[0][0] == "upload" and events[0][1].endswith(".part000")
        assert events[1][0] == "upload" and events[1][1].endswith(".part001")
        assert events[2][0] == "keepalive"
        assert events[3][0] == "upload" and events[3][1].endswith(".part002")
        assert events[4][0] == "upload" and events[4][1].endswith(".part003")
        assert events[5][0] == "keepalive"
        assert events[6][0] == "upload" and events[6][1].endswith(".part004")

        # Per-call custom interval override (10s) fires before every subsequent chunk when chunks take 10s
        events.clear()
        now[0] = 0.0

        def fake_upload_10s(session_name: str, local_path: Path, remote_path: str) -> None:
            events.append(("upload", remote_path, now[0]))
            now[0] += 10.0

        transport.upload_file = fake_upload_10s  # type: ignore[method-assign]
        parts_fast = transport.upload_chunked(
            "sv-ka", big_file, "/content", tmp_path / "chunks_ka_10s", keepalive_interval_s=10.0
        )
        assert len(parts_fast) == 5
        assert len([ev for ev in events if ev[0] == "keepalive"]) == 4

    def test_upload_chunked_keepalive_single_chunk_disabled_and_error_handling(self, tmp_path: Path) -> None:
        # 1. Single-chunk upload never triggers keepalive
        small_file = tmp_path / "small.tar"
        small_file.write_bytes(b"a" * 50)
        now = [0.0]
        exec_calls: list[str] = []
        uploaded: list[str] = []
        transport = ColabTransport(
            upload_chunk_bytes=100,
            upload_keepalive_interval_s=10.0,
            monotonic_fn=lambda: now[0],
        )

        def fake_upload_ok(session_name: str, local_path: Path, remote_path: str) -> None:
            uploaded.append(remote_path)
            now[0] += 250.0

        def fake_exec_fail(session_name: str, script_path: Path, *, timeout: float):
            exec_calls.append(script_path.name)
            raise TransportError("transient keepalive hiccup")

        transport.upload_file = fake_upload_ok  # type: ignore[method-assign]
        transport.exec_script = fake_exec_fail  # type: ignore[method-assign]

        assert transport.upload_chunked("sv-1", small_file, "/content", tmp_path / "c1") == []
        assert uploaded == ["/content/small.tar"]
        assert exec_calls == []

        # 2. Multi-chunk upload with keepalive disabled (keepalive_interval_s=0) never calls exec_script
        big_file = tmp_path / "big.tar"
        big_file.write_bytes(b"b" * 250)
        uploaded.clear()
        parts_disabled = transport.upload_chunked(
            "sv-1", big_file, "/content", tmp_path / "c2", keepalive_interval_s=0.0
        )
        assert len(parts_disabled) == 3
        assert exec_calls == []

        # 3. Transient keepalive failure does NOT abort a healthy multi-chunk upload
        uploaded.clear()
        chunks_dir_3 = tmp_path / "c3"
        parts_ok = transport.upload_chunked("sv-1", big_file, "/content", chunks_dir_3)
        assert len(parts_ok) == 3
        assert len(exec_calls) == 2
        assert not chunks_dir_3.exists()

        # 4. Chunk upload_file error STILL propagates and cleans up chunks_dir
        chunks_dir_4 = tmp_path / "c4"
        call_num = [0]

        def fake_upload_fail_on_second(session_name: str, local_path: Path, remote_path: str) -> None:
            call_num[0] += 1
            now[0] += 250.0
            if call_num[0] == 2:
                raise TransportError("chunk upload failed")

        transport.upload_file = fake_upload_fail_on_second  # type: ignore[method-assign]
        with pytest.raises(TransportError, match="chunk upload failed"):
            transport.upload_chunked("sv-1", big_file, "/content", chunks_dir_4)
        assert not chunks_dir_4.exists()

        # 5. Invalid keepalive interval / timeout fail closed
        with pytest.raises(ValueError, match="invalid_upload_keepalive_interval_s"):
            ColabTransport(upload_keepalive_interval_s=-1.0)
        with pytest.raises(ValueError, match="invalid_upload_keepalive_interval_s"):
            ColabTransport(upload_keepalive_interval_s=float("inf"))
        with pytest.raises(ValueError, match="invalid_upload_keepalive_timeout_s"):
            ColabTransport(upload_keepalive_timeout_s=0.0)
        with pytest.raises(ValueError, match="invalid_upload_keepalive_interval_s"):
            transport.upload_chunked("sv-1", small_file, "/content", tmp_path / "c5", keepalive_interval_s=-5.0)


class TestHeartbeatWatchdog:
    """Verify ported r23 30s stdout heartbeat watchdog (180s start / 180s idle semantics)."""

    def test_watchdog_succeeds_with_start_and_running_heartbeats(self, tmp_path: Path) -> None:
        helper = tmp_path / "emit_ok.py"
        helper.write_text(
            "import json, sys, time\n"
            "print(json.dumps({'heartbeat': True, 'run_id': 'run-hb', 'phase': 'start'}), flush=True)\n"
            "time.sleep(0.05)\n"
            "print(json.dumps({'heartbeat': True, 'run_id': 'run-hb', 'phase': 'running'}), flush=True)\n"
            "print(json.dumps({'ok': True}), flush=True)\n",
            encoding="utf-8",
        )
        transport = ColabTransport(fold_start_deadline_s=2.0, fold_idle_timeout_s=2.0)

        def popen_factory(cmd, **kwargs):
            return subprocess.Popen([sys.executable, str(helper)], **kwargs)

        res = transport.exec_with_heartbeat_watchdog(
            "sv-1",
            helper,
            expected_run_id="run-hb",
            overall_timeout_s=5.0,
            popen_factory=popen_factory,
        )
        assert res.returncode == 0
        assert res.timed_out is False
        assert res.watchdog_reason is None
        assert res.saw_start_heartbeat is True

    def test_watchdog_triggers_start_deadline_if_no_start_heartbeat(self, tmp_path: Path) -> None:
        helper = tmp_path / "hang_start.py"
        helper.write_text("import time\ntime.sleep(5)\n", encoding="utf-8")
        transport = ColabTransport(fold_start_deadline_s=0.2, fold_idle_timeout_s=2.0)

        def popen_factory(cmd, **kwargs):
            return subprocess.Popen([sys.executable, str(helper)], **kwargs)

        res = transport.exec_with_heartbeat_watchdog(
            "sv-1",
            helper,
            expected_run_id="run-hb",
            overall_timeout_s=5.0,
            popen_factory=popen_factory,
        )
        assert res.returncode is None
        assert res.watchdog_reason == "start_deadline_exceeded"
        assert res.saw_start_heartbeat is False
        assert "mac_heartbeat_watchdog:start" in res.stderr

    def test_watchdog_triggers_idle_timeout_after_start_heartbeat(self, tmp_path: Path) -> None:
        helper = tmp_path / "hang_mid.py"
        helper.write_text(
            "import json, time\n"
            "print(json.dumps({'heartbeat': True, 'run_id': 'run-hb', 'phase': 'start'}), flush=True)\n"
            "time.sleep(5)\n",
            encoding="utf-8",
        )
        transport = ColabTransport(fold_start_deadline_s=2.0, fold_idle_timeout_s=0.25)

        def popen_factory(cmd, **kwargs):
            return subprocess.Popen([sys.executable, str(helper)], **kwargs)

        res = transport.exec_with_heartbeat_watchdog(
            "sv-1",
            helper,
            expected_run_id="run-hb",
            overall_timeout_s=5.0,
            popen_factory=popen_factory,
        )
        assert res.returncode is None
        assert res.watchdog_reason == "idle_timeout_exceeded"
        assert res.saw_start_heartbeat is True
        assert "mac_heartbeat_watchdog:idle" in res.stderr


class TestDualCuMeterAndRunJsonFreeze:
    def test_dual_cu_meter_takes_max_of_wall_and_usage_delta(self) -> None:
        assert compute_wall_cu(3600.0) == pytest.approx(L4_CU_PER_HOUR, abs=1e-6)
        assert resolve_stage_cu_cap("monthly_oof") == 600.0
        assert resolve_stage_cu_cap("smoke") == 15.0

        meter = DualCuMeter(
            stage_cu_cap=10.0,
            usage_start=ColabUsageSnapshot(remaining_cu=100.0),
        )
        # Wall clock is small (~2.73 CU), but usage delta reports 10.5 CU -> triggers cap!
        chk_usage = meter.evaluate(wall_s=3600.0, current_usage=ColabUsageSnapshot(remaining_cu=89.5))
        assert chk_usage.wall_cu == pytest.approx(2.73, abs=1e-4)
        assert chk_usage.usage_delta_cu == pytest.approx(10.5, abs=1e-4)
        assert chk_usage.total_effective_cu == pytest.approx(10.5, abs=1e-4)
        assert chk_usage.limiting_source == "colab_usage"
        assert chk_usage.exceeded is True

        # Wall clock is large (4h * 2.73 = 10.92 CU), while usage delta lags at 3.0 CU -> wall clock triggers cap!
        chk_wall = meter.evaluate(wall_s=4 * 3600.0, current_usage=ColabUsageSnapshot(remaining_cu=97.0))
        assert chk_wall.wall_cu == pytest.approx(10.92, abs=1e-4)
        assert chk_wall.usage_delta_cu == pytest.approx(3.0, abs=1e-4)
        assert chk_wall.limiting_source == "wall_clock"
        assert chk_wall.exceeded is True

    def test_run_json_is_immutable_and_rejects_version_drift_on_resume(self, tmp_path: Path) -> None:
        base = ImmutableRunRecord(
            run_key="r33-202612-oof-1",
            cohort_id="r33-cohort-202612",
            run_mode="oof",
            stage="shadow_b",
            producer_source_sha="1" * 40,
            request_sha256="2" * 64,
            lock_sha256="3" * 64,
            code_tar_sha256="4" * 64,
            shim_sha256="5" * 64,
            image_id="im-TzzLE4tqxokGP5VGtiiDC8",
            stage_cu_cap=100.0,
            max_vm_wall_s=MAX_VM_WALL_S,
        )
        rec1, created1 = write_or_verify_run_json(tmp_path, base)
        assert created1 is True
        assert (tmp_path / "run.json").is_file()

        # Identical resume succeeds without overwriting.
        rec2, created2 = write_or_verify_run_json(tmp_path, base)
        assert created2 is False
        assert rec2.lock_sha256 == rec1.lock_sha256

        # Drifting any of the 3 frozen version hashes (lock, code_tar, shim) fails closed.
        for drift_field, drift_val in (
            ("lock_sha256", "a" * 64),
            ("code_tar_sha256", "b" * 64),
            ("shim_sha256", "c" * 64),
            ("image_id", "im-DIFFERENT999"),
        ):
            kwargs = {
                "run_key": base.run_key,
                "cohort_id": base.cohort_id,
                "run_mode": base.run_mode,
                "stage": base.stage,
                "producer_source_sha": base.producer_source_sha,
                "request_sha256": base.request_sha256,
                "lock_sha256": base.lock_sha256,
                "code_tar_sha256": base.code_tar_sha256,
                "shim_sha256": base.shim_sha256,
                "image_id": base.image_id,
                "stage_cu_cap": base.stage_cu_cap,
            }
            kwargs[drift_field] = drift_val
            drifted = ImmutableRunRecord(**kwargs)  # type: ignore[arg-type]
            with pytest.raises(FrozenVersionDriftError, match=drift_field):
                write_or_verify_run_json(tmp_path, drifted)

    def test_stage_override_cannot_exceed_spec_cap_and_monthly_pool_caps_enforced(self, tmp_path: Path) -> None:
        # S2 / SPEC §9 / Card #915: override may tighten a stage cap, but NEVER exceed SPEC §5.4 cap.
        assert resolve_stage_cu_cap("monthly_oof", override_cap=80.0) == 80.0
        assert resolve_stage_cu_cap("shadow_b", override_cap=150.0) == 150.0
        with pytest.raises(ValueError, match="stage_cu_cap_override_exceeds_spec_cap"):
            resolve_stage_cu_cap("shadow_b", override_cap=151.0)
        assert resolve_stage_cu_cap("rerun_reserve", override_cap=97.0) == 97.0
        with pytest.raises(ValueError, match="stage_cu_cap_override_exceeds_spec_cap"):
            resolve_stage_cu_cap("rerun_reserve", override_cap=98.0)
        with pytest.raises(ValueError, match="stage_cu_cap_override_exceeds_spec_cap"):
            resolve_stage_cu_cap("monthly_oof", override_cap=601.0)

        runs_root = tmp_path / "runs"
        # Seed a prior monthly run in 2027-01 that burned 700 CU.
        prior_run = runs_root / "r33-202701-prior"
        prior_run.mkdir(parents=True)
        (prior_run / "run.json").write_text(
            json.dumps({"stage": "monthly_oof", "created_at": "2027-01-05T00:00:00+00:00"}),
            encoding="utf-8",
        )
        (prior_run / "session_state.json").write_text(
            json.dumps({"run_key": "r33-202701-prior", "cumulative_cu": 700.0}),
            encoding="utf-8",
        )

        # 700 + 600 = 1300 > 1200 monthly cap -> MUST fail closed.
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            check_monthly_cu_budget(
                runs_root,
                stage="monthly_oof",
                stage_cu_cap=600.0,
                year_month="2027-01",
                current_run_key="r33-202701-rerun",
            )

        # 700 + 200 = 900 <= 1200 monthly cap -> allowed.
        ok = check_monthly_cu_budget(
            runs_root,
            stage="monthly_full_fit",
            stage_cu_cap=200.0,
            year_month="2027-01",
            current_run_key="r33-202701-ff",
        )
        assert ok["total_cap_cu"] == MONTHLY_TOTAL_CU_CAP
        assert ok["projected_total_cu"] == pytest.approx(900.0)

        # Different month (2027-02) is isolated -> allowed.
        ok_next_month = check_monthly_cu_budget(
            runs_root,
            stage="monthly_oof",
            stage_cu_cap=150.0,
            year_month="2027-02",
            current_run_key="r33-202702-oof",
        )
        assert ok_next_month["other_runs_used_cu"] == 0.0

        # December validation pool has 400 CU cap.
        dec_prior = runs_root / "r33-202612-shadow-a"
        dec_prior.mkdir(parents=True)
        (dec_prior / "run.json").write_text(
            json.dumps({"stage": "shadow_a", "created_at": "2026-12-19T00:00:00+00:00"}),
            encoding="utf-8",
        )
        (dec_prior / "session_state.json").write_text(
            json.dumps({"run_key": "r33-202612-shadow-a", "cumulative_cu": 320.0}),
            encoding="utf-8",
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            check_monthly_cu_budget(
                runs_root,
                stage="shadow_b",
                stage_cu_cap=100.0,
                year_month="2026-12",
                current_run_key="r33-202612-shadow-b",
            )
        dec_ok = check_monthly_cu_budget(
            runs_root,
            stage="gc2_gc4",
            stage_cu_cap=30.0,
            year_month="2026-12",
            current_run_key="r33-202612-gc2",
        )
        assert dec_ok["total_cap_cu"] == DECEMBER_TOTAL_CU_CAP
        assert dec_ok["projected_total_cu"] == pytest.approx(350.0)
