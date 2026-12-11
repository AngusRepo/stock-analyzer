from __future__ import annotations

import json
import logging
import subprocess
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

import screener_job_main  # noqa: E402
from services import runtime_phase_metrics  # noqa: E402

DESIGN_D12_REQUIRED_FIELDS = {
    "job",
    "mode",
    "callback_task",
    "execution",
    "container_peak_bytes",
    "process_peak_bytes",
    "children_peak_bytes",
    "wall_seconds",
    "node_wall_seconds",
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


def _setup_fake_cgroup_v2(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, *, peak: int = 1_964_947_538) -> None:
    cgroup = tmp_path / "cgroup"
    cgroup.mkdir()
    (cgroup / "memory.current").write_text("536870912\n", encoding="utf-8")
    (cgroup / "memory.peak").write_text(f"{peak}\n", encoding="utf-8")
    (cgroup / "memory.max").write_text(f"{8 * 1024 ** 3}\n", encoding="utf-8")
    (cgroup / "cpu.max").write_text("800000 100000\n", encoding="utf-8")

    class FakeMetricsPath:
        def __init__(self, *parts: str):
            rel = "/".join(parts).removeprefix("/sys/fs/cgroup/")
            self._target = cgroup / rel

        def read_text(self) -> str:
            return self._target.read_text(encoding="utf-8")

    monkeypatch.setattr(runtime_phase_metrics, "Path", FakeMetricsPath)
    monkeypatch.setattr(screener_job_main, "_CGROUP_ROOT", cgroup)


def _setup_missing_cgroup(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    missing = tmp_path / "nonexistent-cgroup"

    class MissingPath:
        def __init__(self, *parts: str):
            pass

        def read_text(self) -> str:
            raise FileNotFoundError("no cgroup")

    monkeypatch.setattr(runtime_phase_metrics, "Path", MissingPath)
    monkeypatch.setattr(screener_job_main, "_CGROUP_ROOT", missing)


def test_screener_main_normal_exit_emits_single_job_resource_json_with_node_metrics(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _setup_fake_cgroup_v2(monkeypatch, tmp_path, peak=1_964_947_538)
    fake_entry = tmp_path / "screenerJobMain.js"
    fake_entry.write_text("// fake node entrypoint\n", encoding="utf-8")

    def fake_subprocess_run(*args, **kwargs):
        return subprocess.CompletedProcess(
            args=args[0],
            returncode=0,
            stdout='{"task":"screener","status":"success","summary":"ok","metrics":{"passed":12}}\n',
            stderr="",
        )

    async def fake_callback(payload: dict) -> None:
        assert payload["status"] == "success"

    import resource as resource_mod
    import routers.pipeline as pipeline_router
    from services import allocator_contract_guard

    monkeypatch.setattr(subprocess, "run", fake_subprocess_run)
    monkeypatch.setattr(pipeline_router, "_callback_worker", fake_callback)
    monkeypatch.setattr(allocator_contract_guard, "assert_allocator_contract_run_date", lambda *a, **kw: None)
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(
        resource_mod,
        "getrusage",
        lambda who: types.SimpleNamespace(
            ru_maxrss=500_000 if who == resource_mod.RUSAGE_CHILDREN else 100_000
        ),
    )

    monkeypatch.setenv("SCREENER_NODE_ENTRYPOINT", str(fake_entry))
    monkeypatch.setenv("SCREENER_RUN_DATE", "2026-12-11")
    monkeypatch.setenv("CLOUD_RUN_JOB", "screener-v2")
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "screener-v2-exec-001")
    monkeypatch.setenv("SCREENER_CALLBACK_TASK", "screener")
    # Guardrail: sensitive env values must never leak into [JobResource].
    monkeypatch.setenv("ML_CONTROLLER_SECRET", "screener-secret-token")
    monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "cf-screener-secret")
    monkeypatch.setenv("WORKER_BASE_URL", "https://worker-internal.example.invalid")
    monkeypatch.setenv("GCS_BUCKET_NAME", "private-screener-bucket")

    with caplog.at_level(logging.INFO, logger="screener_job"):
        with pytest.raises(SystemExit) as exc_info:
            screener_job_main.main()

    assert exc_info.value.code == 0
    records = _extract_job_resource_records(caplog)
    assert len(records) == 1
    payload = records[0]
    assert DESIGN_D12_REQUIRED_FIELDS.issubset(payload.keys())
    assert payload["job"] == "screener-v2"
    assert payload["mode"] is None
    assert payload["callback_task"] == "screener"
    assert payload["execution"] == "screener-v2-exec-001"
    assert payload["container_peak_bytes"] == 1_964_947_538
    assert payload["process_peak_bytes"] == 100_000 * 1024
    assert payload["children_peak_bytes"] == 500_000 * 1024
    assert isinstance(payload["wall_seconds"], float) and payload["wall_seconds"] >= 0.0
    assert isinstance(payload["node_wall_seconds"], float) and payload["node_wall_seconds"] >= 0.0
    assert payload["cpu_limit"] == "8"
    assert payload["memory_limit"] == "8Gi"
    assert payload["container_memory_status"] == "available"

    serialized = json.dumps(payload)
    for forbidden in (
        "screener-secret-token",
        "cf-screener-secret",
        "worker-internal.example.invalid",
        "private-screener-bucket",
    ):
        assert forbidden not in serialized


def test_screener_main_exception_exit_emits_single_job_resource_json(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _setup_fake_cgroup_v2(monkeypatch, tmp_path, peak=1_200_000_000)

    async def failing_run() -> int:
        raise RuntimeError("boom_during_screener_job")

    monkeypatch.setattr(screener_job_main, "_run", failing_run)
    monkeypatch.setenv("CLOUD_RUN_JOB", "screener-v2")
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "screener-v2-fail-002")

    with caplog.at_level(logging.INFO, logger="screener_job"):
        with pytest.raises(RuntimeError, match="boom_during_screener_job"):
            screener_job_main.main()

    records = _extract_job_resource_records(caplog)
    assert len(records) == 1
    payload = records[0]
    assert DESIGN_D12_REQUIRED_FIELDS.issubset(payload.keys())
    assert payload["job"] == "screener-v2"
    assert payload["mode"] is None
    assert payload["execution"] == "screener-v2-fail-002"
    assert payload["container_peak_bytes"] == 1_200_000_000
    assert payload["node_wall_seconds"] is None
    assert payload["container_memory_status"] == "available"


def test_screener_main_missing_cgroup_reports_unavailable_without_raising(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _setup_missing_cgroup(monkeypatch, tmp_path)

    async def fake_run() -> int:
        return 1

    monkeypatch.setattr(screener_job_main, "_run", fake_run)
    monkeypatch.delenv("CLOUD_RUN_JOB", raising=False)
    monkeypatch.setenv("CLOUD_RUN_EXECUTION", "screener-v2-missing-cgroup-003")

    with caplog.at_level(logging.INFO, logger="screener_job"):
        with pytest.raises(SystemExit) as exc_info:
            screener_job_main.main()

    assert exc_info.value.code == 1
    records = _extract_job_resource_records(caplog)
    assert len(records) == 1
    payload = records[0]
    assert DESIGN_D12_REQUIRED_FIELDS.issubset(payload.keys())
    assert payload["job"] == "screener-v2"
    assert payload["mode"] is None
    assert payload["container_peak_bytes"] is None
    assert payload["cpu_limit"] is None
    assert payload["memory_limit"] is None
    assert payload["container_memory_status"] == "unavailable"


def test_screener_node_failure_still_records_children_peak_and_darwin_vs_linux_units(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import resource as resource_mod

    fake_entry = tmp_path / "screenerJobMain.js"
    fake_entry.write_text("// fake node entrypoint\n", encoding="utf-8")
    monkeypatch.setenv("SCREENER_NODE_ENTRYPOINT", str(fake_entry))
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *a, **kw: subprocess.CompletedProcess(args=a[0], returncode=1, stdout="", stderr="node crashed"),
    )
    monkeypatch.setattr(
        resource_mod,
        "getrusage",
        lambda who: types.SimpleNamespace(ru_maxrss=123_456),
    )

    monkeypatch.setattr(sys, "platform", "darwin")
    screener_job_main._last_node_metrics.clear()
    with pytest.raises(RuntimeError, match="node screener failed rc=1"):
        screener_job_main._run_node_screener("2026-12-11", "run-darwin")
    assert screener_job_main._last_node_metrics["children_peak_bytes"] == 123_456
    assert isinstance(screener_job_main._last_node_metrics["node_wall_seconds"], float)

    monkeypatch.setattr(sys, "platform", "linux")
    screener_job_main._last_node_metrics.clear()
    with pytest.raises(RuntimeError, match="node screener failed rc=1"):
        screener_job_main._run_node_screener("2026-12-11", "run-linux")
    assert screener_job_main._last_node_metrics["children_peak_bytes"] == 123_456 * 1024
    assert isinstance(screener_job_main._last_node_metrics["node_wall_seconds"], float)
