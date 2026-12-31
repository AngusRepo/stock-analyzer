"""Card #996 §1 & §2: Monthly A100 runner, Public API allowlist, mismatch shutdown, CU rate & wait rule tests.

All external APIs / CLI transports are 100% fake (0 CU burned, 0 network calls).
"""
from __future__ import annotations

from dataclasses import replace
import json
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.runner import (
    A100_CU_PER_HOUR,
    ALLOWED_MONTHLY_PUBLIC_API_GPU_SPECS,
    CONSERVATIVE_FALLBACK_CU_PER_HOUR,
    DEFAULT_A100_ONLY_PUBLIC_API_SPECS,
    DEFAULT_GPU_TYPE,
    GPU_CU_PER_HOUR_TABLE,
    GPU_WAIT_MAX_ATTEMPTS,
    GPU_WAIT_POLL_INTERVAL_S,
    L4_CU_PER_HOUR,
    STAGE_WAITING_GPU_CAPACITY,
    STATUS_GPU_UNAVAILABLE,
    ColabUsageSnapshot,
    DualCuMeter,
    FrozenVersionDriftError,
    GpuTypeMismatchError,
    GpuUnavailableError,
    ImmutableRunRecord,
    R33ColabRunner,
    RunRecordCorruptError,
    RunnerConfig,
    build_arg_parser,
    compute_wall_cu,
    is_gpu_unavailable_status,
    is_waiting_gpu_capacity_stage,
    normalize_gpu_wait_status,
    public_api_allowed_specs_for_gpu,
    resolve_gpu_cu_per_hour,
    resolve_stage_cu_cap,
    validate_gpu_type,
    write_or_verify_run_json,
)
from scripts.r33_colab.runner.boot_ledger import read_boot_ledger_snapshot
from scripts.r33_colab.runner.tests.test_card702_public_api_boot import (
    FakeClock as PubFakeClock,
    FakePublicApiState,
    FaithfulFakeColabCliTransport,
    _build_fixture as _build_pub_fixture,
    _make_api_client,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.shim.runtime import ShimRuntime, ShimRuntimeConfig
from scripts.r33_colab.verify_publish.common import ExecutionMetadata, build_execution_receipt as build_pub_receipt


class _ConfigurablePublicApiState(FakePublicApiState):
    """FakePublicApiState subclass allowing tests to configure assigned accelerator/shape."""

    def __init__(
        self,
        clock: FakeClock,
        *,
        assigned_accelerator: str = "A100",
        assigned_shape: str = "SHAPE_STANDARD",
        **kwargs: Any,
    ) -> None:
        super().__init__(clock, **kwargs)
        self.assigned_accelerator = assigned_accelerator
        self.assigned_shape = assigned_shape

    def _mint_runtime_record(self, runtime_id: str) -> dict[str, Any]:
        rec = super()._mint_runtime_record(runtime_id)
        rec["runtimeSpec"]["accelerator"] = self.assigned_accelerator
        rec["runtimeSpec"]["shape"] = self.assigned_shape
        return rec


# ---------------------------------------------------------------------------
# 1. Fail-closed gpu_type validation in config, run.json, CLI, and allowlist
# ---------------------------------------------------------------------------


def test_gpu_type_defaults_and_strict_fail_closed_validation(tmp_path: Path) -> None:
    assert DEFAULT_GPU_TYPE == "A100"
    assert validate_gpu_type("A100") == "A100"
    assert validate_gpu_type("L4") == "L4"
    for bad in (None, "", "a100", "l4", "T4", "V100", "G4", "A100 ", " L4", 100):
        with pytest.raises(ValueError, match="disallowed_gpu_type"):
            validate_gpu_type(bad)

    # CLI defaults to A100 and rejects invalid gpu_type
    parser = build_arg_parser()
    parsed_default = parser.parse_args([
        "--run-key", "rk1",
        "--cohort-id", "c1",
        "--run-mode", "oof",
        "--stage", "monthly_oof",
        "--producer-source-sha", "a" * 40,
        "--request-sha256", "b" * 64,
        "--lock-sha256", "c" * 64,
        "--shim-sha256", "d" * 64,
        "--lock-receipt-path", str(tmp_path / "lock.json"),
        "--repo-root", str(tmp_path),
        "--runs-root", str(tmp_path / "runs"),
        "--grant-file", str(tmp_path / "grant.json"),
        "--stage-list-path", str(tmp_path / "stage.json"),
    ])
    assert parsed_default.gpu_type == "A100"

    # RunnerConfig defaults to A100 -> producer_runtime == "colab-a100"
    repo, sha = _make_mini_git_repo(tmp_path)
    base_l4, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, gpu_type="L4")
    assert base_l4.gpu_type == "L4"
    assert base_l4.producer_runtime == "colab-l4"

    cfg_a100 = RunnerConfig(
        run_key="rk-a100",
        cohort_id="c-a100",
        run_mode="oof",
        stage="monthly_oof",
        producer_source_sha=sha,
        request_sha256=base_l4.request_sha256,
        lock_sha256=base_l4.lock_sha256,
        shim_sha256=base_l4.shim_sha256,
        lock_receipt_path=base_l4.lock_receipt_path,
        repo_root=repo,
        runs_root=tmp_path / "runs_a100",
        shim_source_root=base_l4.shim_source_root,
        gcs_bucket_name="unit-test-bucket",
    )
    assert cfg_a100.gpu_type == "A100"
    assert cfg_a100.producer_runtime == "colab-a100"

    for bad in ("a100", "l4", "T4", "", None):
        with pytest.raises(ValueError, match="disallowed_gpu_type"):
            replace(cfg_a100, gpu_type=bad)  # type: ignore[arg-type]


def test_run_json_requires_gpu_type_and_freezes_against_gpu_drift(tmp_path: Path) -> None:
    rec = ImmutableRunRecord(
        run_key="rk-freeze",
        cohort_id="c-freeze",
        run_mode="oof",
        stage="monthly_oof",
        stage_cu_cap=150.0,
        producer_source_sha="a" * 40,
        request_sha256="b" * 64,
        lock_sha256="c" * 64,
        code_tar_sha256="e" * 64,
        shim_sha256="d" * 64,
        image_id="im-test-a100",
        created_at="2026-12-27T08:00:00+00:00",
        gpu_type="A100",
    )
    d = rec.to_dict()
    assert d["gpu_type"] == "A100"
    assert d["frozen_versions"]["gpu_type"] == "A100"

    # Missing gpu_type in run.json fails closed!
    missing = {k: v for k, v in d.items() if k != "gpu_type"}
    with pytest.raises(RunRecordCorruptError, match="missing_required_field:gpu_type"):
        ImmutableRunRecord.from_dict(missing)

    # Lowercase or unknown gpu_type in run.json fails closed!
    for bad in ("a100", "T4", "", None):
        bad_doc = {**d, "gpu_type": bad}
        with pytest.raises(RunRecordCorruptError, match="disallowed_gpu_type"):
            ImmutableRunRecord.from_dict(bad_doc)

    # Writing run.json then attempting to resume with L4 fails closed with FrozenVersionDriftError!
    run_dir = tmp_path / "run_freeze"
    write_or_verify_run_json(run_dir, rec)
    rec_l4 = replace(rec, gpu_type="L4")
    with pytest.raises(FrozenVersionDriftError, match="gpu_type"):
        write_or_verify_run_json(run_dir, rec_l4)


def test_public_api_allowlist_a100_standard_only_no_highmem() -> None:
    a100_specs = public_api_allowed_specs_for_gpu("A100")
    assert a100_specs == DEFAULT_A100_ONLY_PUBLIC_API_SPECS
    assert a100_specs == frozenset({("VARIANT_GPU", "A100", "SHAPE_STANDARD")})
    assert ("VARIANT_GPU", "A100", "SHAPE_HIGHMEM") not in a100_specs
    assert ("VARIANT_GPU", "L4", "SHAPE_STANDARD") not in a100_specs

    l4_specs = public_api_allowed_specs_for_gpu("L4")
    assert l4_specs == frozenset({("VARIANT_GPU", "L4", "SHAPE_STANDARD")})
    assert set(ALLOWED_MONTHLY_PUBLIC_API_GPU_SPECS.keys()) == {"A100", "L4"}

    for bad in ("a100", "l4", "T4", "G4", "", None):
        with pytest.raises(ValueError, match="disallowed_gpu_type"):
            public_api_allowed_specs_for_gpu(bad)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# 2. Public API A100 boot happy path + mismatch immediate shutdown (no L4 fallback)
# ---------------------------------------------------------------------------


def test_public_api_a100_boot_happy_path_records_a100_everywhere(tmp_path: Path) -> None:
    clock = PubFakeClock()
    api_state = _ConfigurablePublicApiState(
        clock,
        assigned_accelerator="A100",
        assigned_shape="SHAPE_STANDARD",
        token_ttl_s=3600.0,
    )
    ledger = tmp_path / "a100_ok_ledger.jsonl"
    ledger.write_text("", encoding="utf-8")

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_pub_fixture(
        tmp_path, stage="monthly_oof"
    )
    cfg = replace(cfg, gpu_type="A100", boot_attempts_ledger=ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}]
    transport.warmup_outcomes = [(0, False, "NVIDIA A100-SXM4-40GB, 40960 MiB\n", "")]
    client = _make_api_client(api_state, clock)
    runner = R33ColabRunner(
        cfg,
        transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=client,
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-a100-ok")
    assert res.status == "completed"
    assert res.gpu_type == "A100"
    assert res.actual_gpu_type == "A100"

    # Verify Public API POST requested A100 + SHAPE_STANDARD (never highmem!)
    assert len(api_state.post_calls) == 1
    assert api_state.post_calls[0]["spec"]["accelerator"] == "A100"
    assert api_state.post_calls[0]["spec"]["shape"] == "SHAPE_STANDARD"

    # Verify run.json froze gpu_type == "A100"
    run_doc = json.loads((cfg.run_dir / "run.json").read_text(encoding="utf-8"))
    assert run_doc["gpu_type"] == "A100"

    # Verify detached launcher script embeds GPU_TYPE = "A100" for status.json & R33_GPU_TYPE env
    from scripts.r33_colab.runner.runner import _render_detached_launcher_script

    launcher_src = _render_detached_launcher_script(
        remote_root="/content/r33_colab",
        run_key="rk-a100",
        cohort_id="c-a100",
        run_mode="oof",
        producer_source_sha="a" * 40,
        max_vm_wall_s=3600,
        entrypoint=["python3", "-m", "scripts.r33_colab.shim.run_job"],
        gpu_type="A100",
    )
    assert "GPU_TYPE = 'A100'" in launcher_src or 'GPU_TYPE = "A100"' in launcher_src
    assert "R33_GPU_TYPE" in launcher_src

    # Verify shim & verify_publish execution_receipt helpers record gpu_type
    shim_cfg = ShimRuntimeConfig(
        producer_sha="a" * 40,
        staged_dir=tmp_path / "staged",
        outbox_dir=tmp_path / "outbox",
        gpu_type="A100",
        producer_runtime="colab-a100",
    )
    shim_rt = ShimRuntime(shim_cfg)
    shim_rcpt = shim_rt.build_execution_receipt(run_mode="oof", cohort_id="c-a100", run_key="rk-a100")
    assert shim_rcpt["gpu_type"] == "A100"

    pub_rcpt = build_pub_receipt(
        run_mode="oof",
        producer_runtime="colab-a100",
        cohort_id="c-a100",
        request_sha256="b" * 64,
        producer_source_sha="a" * 40,
        execution_meta=ExecutionMetadata(
            producer_runtime="colab-a100",
            gpu_type="A100",
            lock_sha256="c" * 64,
            code_tar_sha256="e" * 64,
            shim_sha256="d" * 64,
            elapsed_s=3600.0,
            cu_delta=11.77,
        ),
        file_sha256_map={},
    )
    assert pub_rcpt["gpu_type"] == "A100"


def test_public_api_request_a100_got_l4_shuts_down_records_1_boot_and_never_falls_back(tmp_path: Path) -> None:
    clock = PubFakeClock()
    # Server wrongly assigns L4 when A100 was requested!
    api_state = _ConfigurablePublicApiState(
        clock,
        assigned_accelerator="L4",
        assigned_shape="SHAPE_STANDARD",
        token_ttl_s=3600.0,
    )
    ledger = tmp_path / "a100_mismatch_api_ledger.jsonl"
    ledger.write_text("", encoding="utf-8")

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_pub_fixture(
        tmp_path, stage="monthly_oof"
    )
    cfg = replace(cfg, gpu_type="A100", boot_attempts_ledger=ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}]
    client = _make_api_client(api_state, clock)
    runner = R33ColabRunner(
        cfg,
        transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=client,
    )
    with pytest.raises(GpuTypeMismatchError, match="gpu_type_mismatch"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-a100-mm")

    # 1) Exactly 1 POST (no fallback to L4!) and immediate DELETE verified (0 live runtimes)
    assert len(api_state.post_calls) == 1
    assert api_state.post_calls[0]["spec"]["accelerator"] == "A100"
    assert len(api_state.delete_calls) >= 1
    assert len(api_state.runtimes) == 0

    # 2) Exactly 1 boot attempt recorded in boot_attempts.jsonl
    snap = read_boot_ledger_snapshot(ledger, now_utc=clock.now())
    assert snap.attempts_today == 1

    # 3) Alert emitted with code == "gpu_type_mismatch"
    assert any(a.code == "gpu_type_mismatch" for a in runner.alerts)


def test_public_api_warmup_nvidia_smi_wrong_gpu_shuts_down_and_raises_mismatch(tmp_path: Path) -> None:
    clock = PubFakeClock()
    # API metadata claims A100, but actual VM nvidia-smi reports NVIDIA L4!
    api_state = _ConfigurablePublicApiState(
        clock,
        assigned_accelerator="A100",
        assigned_shape="SHAPE_STANDARD",
        token_ttl_s=3600.0,
    )
    ledger = tmp_path / "a100_mismatch_smi_ledger.jsonl"
    ledger.write_text("", encoding="utf-8")

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_pub_fixture(
        tmp_path, stage="monthly_oof"
    )
    cfg = replace(cfg, gpu_type="A100", boot_attempts_ledger=ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}]
    transport.warmup_outcomes = [(0, False, "NVIDIA L4, 23034 MiB\n", "")]
    client = _make_api_client(api_state, clock)
    runner = R33ColabRunner(
        cfg,
        transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=client,
    )
    with pytest.raises(GpuTypeMismatchError, match="gpu_type_mismatch"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-a100-smi-mm")

    # Immediately shut down, 0 live VMs, 1 boot recorded, training never launched, no L4 fallback!
    assert len(api_state.runtimes) == 0
    assert transport.launch_exec_count == 0
    snap = read_boot_ledger_snapshot(ledger, now_utc=clock.now())
    assert snap.attempts_today == 1
    assert any(a.code == "gpu_type_mismatch" for a in runner.alerts)


def test_cli_mode_request_a100_got_l4_stops_session_and_raises_mismatch(tmp_path: Path) -> None:
    repo, sha = _make_mini_git_repo(tmp_path)
    cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, gpu_type="A100")
    clock = FakeClock()
    grant = _make_grant(cfg, "grant-cli-mm")

    class _WrongGpuTransport(FakeColabTransport):
        def create_session(self, session_name: str, *, gpu_type: str = "A100") -> dict[str, Any]:
            res = super().create_session(session_name, gpu_type=gpu_type)
            return {**res, "requested_gpu_type": gpu_type, "actual_gpu_type": "L4", "gpu_type": "L4"}

    transport = _WrongGpuTransport(
        usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
        default_shim_sha256=cfg.shim_sha256,
        default_producer_sha=sha,
        clock=clock,
    )
    runner = R33ColabRunner(cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
    with pytest.raises(GpuTypeMismatchError, match="gpu_type_mismatch"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-cli-mm")

    assert len(transport.new_calls) == 1
    assert transport.new_calls[0]["gpu_type"] == "A100"
    assert len(transport.stop_calls) >= 1
    assert transport.active_sessions == []
    assert any(a.code == "gpu_type_mismatch" for a in runner.alerts)


# ---------------------------------------------------------------------------
# 3. CU rate lookup by GPU type (SPEC §2) + 150 CU cap unchanged
# ---------------------------------------------------------------------------


def test_cu_rate_table_by_gpu_type_and_150_cap_preserved() -> None:
    assert L4_CU_PER_HOUR == pytest.approx(2.73)
    assert A100_CU_PER_HOUR == pytest.approx(11.77)
    assert GPU_CU_PER_HOUR_TABLE == {"A100": 11.77, "L4": 2.73}
    assert resolve_gpu_cu_per_hour("A100") == pytest.approx(11.77)
    assert resolve_gpu_cu_per_hour("L4") == pytest.approx(2.73)
    with pytest.raises(ValueError, match="disallowed_gpu_type"):
        resolve_gpu_cu_per_hour("T4")
    assert resolve_gpu_cu_per_hour("T4", allow_conservative_fallback=True) == pytest.approx(CONSERVATIVE_FALLBACK_CU_PER_HOUR)
    assert CONSERVATIVE_FALLBACK_CU_PER_HOUR >= A100_CU_PER_HOUR

    assert compute_wall_cu(3600.0, gpu_type="A100") == pytest.approx(11.77)
    assert compute_wall_cu(3600.0, gpu_type="L4") == pytest.approx(2.73)
    assert resolve_stage_cu_cap("monthly_oof") == pytest.approx(600.0)

    # DualCuMeter uses A100 rate (11.77 CU/h) vs L4 rate (2.73 CU/h) against 150 CU cap
    snap0 = ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1)
    meter_a100 = DualCuMeter(stage_cu_cap=150.0, usage_start=snap0, gpu_type="A100")
    meter_l4 = DualCuMeter(stage_cu_cap=150.0, usage_start=snap0, gpu_type="L4")
    # 12.8 hours: A100 = 150.656 CU (> 150 -> exceeded!), L4 = 34.944 CU (< 150 -> ok)
    res_a100 = meter_a100.evaluate(wall_s=12.8 * 3600.0, current_usage=snap0)
    res_l4 = meter_l4.evaluate(wall_s=12.8 * 3600.0, current_usage=snap0)
    assert res_a100.wall_cu == pytest.approx(12.8 * 11.77, rel=1e-4)
    assert res_a100.exceeded is True
    assert res_l4.wall_cu == pytest.approx(12.8 * 2.73, rel=1e-4)
    assert res_l4.exceeded is False


# ---------------------------------------------------------------------------
# 4. Wait rule 45 min × 8 -> gpu_unavailable + legacy L4 status read compat
# ---------------------------------------------------------------------------


def test_a100_wait_45m_x8_emits_gpu_unavailable_and_legacy_compat() -> None:
    assert GPU_WAIT_POLL_INTERVAL_S == 40 * 60
    assert GPU_WAIT_MAX_ATTEMPTS == 10
    assert STAGE_WAITING_GPU_CAPACITY == "waiting_gpu_capacity"
    assert STATUS_GPU_UNAVAILABLE == "gpu_unavailable"

    # Legacy reader compatibility
    assert is_waiting_gpu_capacity_stage("waiting_gpu_capacity") is True
    assert is_waiting_gpu_capacity_stage("waiting_l4_capacity") is True
    assert is_waiting_gpu_capacity_stage("running") is False
    assert is_gpu_unavailable_status("gpu_unavailable") is True
    assert is_gpu_unavailable_status("l4_unavailable_6h") is True
    assert is_gpu_unavailable_status("completed") is False
    assert normalize_gpu_wait_status("waiting_l4_capacity") == "waiting_gpu_capacity"
    assert normalize_gpu_wait_status("l4_unavailable_6h") == "gpu_unavailable"


def test_a100_capacity_wait_45m_x8_terminates_gpu_unavailable(tmp_path: Path) -> None:
    repo, sha = _make_mini_git_repo(tmp_path)
    cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, gpu_type="A100")
    clock = FakeClock()
    grant = _make_grant(cfg, "grant-a100-wait")
    heartbeats: list[dict[str, Any]] = []
    transport = FakeColabTransport(
        create_session_seq=[GpuUnavailableError("No A100 GPU capacity available")],
        usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
        default_shim_sha256=cfg.shim_sha256,
        default_producer_sha=sha,
        clock=clock,
    )
    class _RecordingHeartbeatWriter:
        def write(self, **kw: Any) -> None:
            heartbeats.append(dict(kw))

    runner = R33ColabRunner(
        cfg,
        transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now_utc,
        heartbeat_writer=_RecordingHeartbeatWriter(),  # type: ignore[arg-type]
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-a100-wait")
    assert res.status == "gpu_unavailable"
    assert res.gpu_type == "A100"
    assert res.actual_gpu_type is None
    assert len(transport.new_calls) == 10
    assert all(c["gpu_type"] == "A100" for c in transport.new_calls)  # NEVER falls back to L4!
    assert len(clock.sleeps) == 9
    assert all(2400.0 <= s <= 3000.0 for s in clock.sleeps)
    assert grant.consumed is False
    assert any(a.code == "gpu_unavailable" for a in res.alerts)
    assert any(h.get("stage") == "waiting_gpu_capacity" for h in heartbeats)
