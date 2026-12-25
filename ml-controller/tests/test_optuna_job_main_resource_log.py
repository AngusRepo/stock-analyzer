from __future__ import annotations

import json
import logging
import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:
    import google.cloud as google_cloud
except ImportError:
    google_cloud = sys.modules.setdefault("google.cloud", types.ModuleType("google.cloud"))
try:
    from google.cloud import run_v2  # noqa: F401
except ImportError:
    run_v2_stub = types.SimpleNamespace(JobsClient=object, ExecutionsClient=object)
    setattr(google_cloud, "run_v2", run_v2_stub)
    sys.modules.setdefault("google.cloud.run_v2", run_v2_stub)

import optuna_job_main  # noqa: E402
from services import pg_native_routing, runtime_phase_metrics  # noqa: E402


@pytest.fixture(autouse=True)
def _stub_research_routing_kv(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        pg_native_routing,
        "_default_kv_reader",
        lambda key: '{"mode":"d1_only"}' if key == "db:routing:v1:research" else None,
    )

DESIGN_D12_REQUIRED_FIELDS = {
    "job",
    "mode",
    "callback_task",
    "execution",
    "container_peak_bytes",
    "process_peak_bytes",
    "children_peak_bytes",
    "wall_seconds",
    "cpu_limit",
    "memory_limit",
    "container_memory_status",
}


def _extract_job_resource_records(caplog: pytest.LogCaptureFixture) -> list[dict]:
    lines = [
        record.getMessage()
        for record in caplog.records
        if "[JobResource]" in record.getMessage()
    ]
    parsed = []
    for line in lines:
        assert line.startswith("[JobResource] ")
        raw_json = line[len("[JobResource] "):]
        assert "\n" not in raw_json
        parsed.append(json.loads(raw_json))
    return parsed


def _setup_fake_cgroup_v2(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, peak: int = 1_717_986_918) -> None:
    cgroup = tmp_path / "cgroup"
    cgroup.mkdir()
    (cgroup / "memory.current").write_text("1073741824\n", encoding="utf-8")
    (cgroup / "memory.peak").write_text(f"{peak}\n", encoding="utf-8")
    (cgroup / "memory.max").write_text(f"{16 * 1024 ** 3}\n", encoding="utf-8")
    (cgroup / "cpu.max").write_text("800000 100000\n", encoding="utf-8")

    class FakeMetricsPath:
        def __init__(self, *parts: str):
            rel = "/".join(parts).removeprefix("/sys/fs/cgroup/")
            self._target = cgroup / rel

        def read_text(self) -> str:
            return self._target.read_text(encoding="utf-8")

    monkeypatch.setattr(runtime_phase_metrics, "Path", FakeMetricsPath)
    monkeypatch.setattr(optuna_job_main, "_CGROUP_ROOT", cgroup)


def _setup_missing_cgroup(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    missing = tmp_path / "nonexistent-cgroup"

    class MissingPath:
        def __init__(self, *parts: str):
            pass

        def read_text(self) -> str:
            raise FileNotFoundError("no cgroup")

    monkeypatch.setattr(runtime_phase_metrics, "Path", MissingPath)
    monkeypatch.setattr(optuna_job_main, "_CGROUP_ROOT", missing)


def test_optuna_main_normal_exit_emits_single_job_resource_json(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _setup_fake_cgroup_v2(monkeypatch, tmp_path, peak=2_147_483_648)

    async def fake_run() -> int:
        return 0

    monkeypatch.setattr(optuna_job_main, "_run", fake_run)
    monkeypatch.setenv("CLOUD_RUN_JOB", "optuna-research-sweep")
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "optuna-research-sweep-exec-001")
    monkeypatch.setenv("OPTUNA_JOB_MODE", "weekly_operations")
    monkeypatch.setenv("OPTUNA_CALLBACK_TASK", "weekly-audit")
    # Guardrail: sensitive env values must never leak into [JobResource].
    monkeypatch.setenv("ML_CONTROLLER_SECRET", "super-secret-controller-token")
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "cf-api-secret-token-xyz")
    monkeypatch.setenv("WORKER_BASE_URL", "https://private-worker.example.invalid")
    monkeypatch.setenv("GCS_BUCKET_NAME", "private-stockvision-bucket-999")

    with caplog.at_level(logging.INFO, logger="optuna_job"):
        with pytest.raises(SystemExit) as exc_info:
            optuna_job_main.main()

    assert exc_info.value.code == 0
    records = _extract_job_resource_records(caplog)
    assert len(records) == 1
    payload = records[0]
    assert DESIGN_D12_REQUIRED_FIELDS.issubset(payload.keys())
    assert payload["job"] == "optuna-research-sweep"
    assert payload["mode"] == "weekly_operations"
    assert payload["callback_task"] == "weekly-audit"
    assert payload["execution"] == "optuna-research-sweep-exec-001"
    assert payload["container_peak_bytes"] == 2_147_483_648
    assert isinstance(payload["process_peak_bytes"], int) and payload["process_peak_bytes"] > 0
    assert isinstance(payload["children_peak_bytes"], int) and payload["children_peak_bytes"] >= 0
    assert isinstance(payload["wall_seconds"], float) and payload["wall_seconds"] >= 0.0
    assert payload["cpu_limit"] == "8"
    assert payload["memory_limit"] == "16Gi"
    assert payload["container_memory_status"] == "available"

    serialized = json.dumps(payload)
    for forbidden in (
        "super-secret-controller-token",
        "cf-api-secret-token-xyz",
        "private-worker.example.invalid",
        "private-stockvision-bucket-999",
    ):
        assert forbidden not in serialized


def test_optuna_main_exception_exit_emits_single_job_resource_json(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _setup_fake_cgroup_v2(monkeypatch, tmp_path, peak=1_500_000_000)

    async def failing_run() -> int:
        raise RuntimeError("boom_during_optuna_job")

    monkeypatch.setattr(optuna_job_main, "_run", failing_run)
    monkeypatch.setenv("CLOUD_RUN_JOB", "optuna-research-sweep")
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "optuna-research-sweep-fail-002")
    monkeypatch.setenv("OPTUNA_JOB_MODE", "ga_shadow_daily")
    monkeypatch.delenv("OPTUNA_CALLBACK_TASK", raising=False)

    with caplog.at_level(logging.INFO, logger="optuna_job"):
        with pytest.raises(RuntimeError, match="boom_during_optuna_job"):
            optuna_job_main.main()

    records = _extract_job_resource_records(caplog)
    assert len(records) == 1
    payload = records[0]
    assert DESIGN_D12_REQUIRED_FIELDS.issubset(payload.keys())
    assert payload["job"] == "optuna-research-sweep"
    assert payload["mode"] == "ga_shadow_daily"
    assert payload["callback_task"] == "ga-shadow-daily"
    assert payload["execution"] == "optuna-research-sweep-fail-002"
    assert payload["container_peak_bytes"] == 1_500_000_000
    assert payload["container_memory_status"] == "available"


def test_optuna_main_missing_cgroup_reports_unavailable_without_raising(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _setup_missing_cgroup(monkeypatch, tmp_path)

    async def fake_run() -> int:
        return 1

    monkeypatch.setattr(optuna_job_main, "_run", fake_run)
    monkeypatch.delenv("CLOUD_RUN_JOB", raising=False)
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "optuna-missing-cgroup-003")
    monkeypatch.setenv("OPTUNA_JOB_MODE", "per_regime")
    monkeypatch.delenv("OPTUNA_CALLBACK_TASK", raising=False)

    with caplog.at_level(logging.INFO, logger="optuna_job"):
        with pytest.raises(SystemExit) as exc_info:
            optuna_job_main.main()

    assert exc_info.value.code == 1
    records = _extract_job_resource_records(caplog)
    assert len(records) == 1
    payload = records[0]
    assert DESIGN_D12_REQUIRED_FIELDS.issubset(payload.keys())
    assert payload["job"] == "optuna-research-sweep"
    assert payload["mode"] == "per_regime"
    assert payload["callback_task"] == "optuna-per-regime"
    assert payload["container_peak_bytes"] is None
    assert payload["cpu_limit"] is None
    assert payload["memory_limit"] is None
    assert payload["container_memory_status"] == "unavailable"


def test_optuna_cgroup_v1_fallback_and_mode_callback_resolution(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    cgroup = tmp_path / "cgroup-v1"
    (cgroup / "memory").mkdir(parents=True)
    (cgroup / "cpu").mkdir(parents=True)
    (cgroup / "memory" / "memory.usage_in_bytes").write_text("500000\n", encoding="utf-8")
    (cgroup / "memory" / "memory.max_usage_in_bytes").write_text("900000\n", encoding="utf-8")
    (cgroup / "memory" / "memory.limit_in_bytes").write_text(f"{8 * 1024 ** 3}\n", encoding="utf-8")
    (cgroup / "cpu" / "cpu.cfs_quota_us").write_text("400000\n", encoding="utf-8")
    (cgroup / "cpu" / "cpu.cfs_period_us").write_text("100000\n", encoding="utf-8")

    class FakeV1Path:
        def __init__(self, *parts: str):
            rel = "/".join(parts).removeprefix("/sys/fs/cgroup/")
            self._target = cgroup / rel

        def read_text(self) -> str:
            return self._target.read_text(encoding="utf-8")

    monkeypatch.setattr(runtime_phase_metrics, "Path", FakeV1Path)
    monkeypatch.setattr(optuna_job_main, "_CGROUP_ROOT", cgroup)
    monkeypatch.setenv("OPTUNA_JOB_MODE", "research_sweep")
    monkeypatch.setenv("OPTUNA_CADENCE", "monthly")
    monkeypatch.delenv("OPTUNA_CALLBACK_TASK", raising=False)

    payload = optuna_job_main._collect_job_resource(0.0)
    assert payload["mode"] == "research_sweep"
    assert payload["callback_task"] == "monthly-optuna"
    assert payload["container_peak_bytes"] == 900000
    assert payload["cpu_limit"] == "4"
    assert payload["memory_limit"] == "8Gi"
    assert payload["container_memory_status"] == "available"
