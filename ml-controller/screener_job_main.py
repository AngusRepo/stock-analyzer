"""Cloud Run Job entrypoint for screener-v2.

Runs the Worker screener code in a Node process with Cloudflare REST adapters,
then posts the terminal scheduler callback to Worker. The Worker callback owns
post-screener continuation when SCREENER_CHAIN_RUN_ID is present.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

# One JSON object per line (Cloud Logging jsonPayload, with root_ticket_id when set).
from pg_mirror import apply as pg_mirror_apply  # noqa: E402
from pg_mirror.hook import install as install_pg_mirror_hook  # noqa: E402
from services.json_logging import configure_json_logging  # noqa: E402
from services.runtime_phase_metrics import memory_bytes  # noqa: E402

configure_json_logging(logging.INFO)
logger = logging.getLogger("screener_job")

_CGROUP_ROOT = Path("/sys/fs/cgroup")
_MEMORY_LIMIT_MAX_SENTINEL = 1 << 60
_last_node_metrics: dict[str, int | float | None] = {}


def _children_peak_bytes() -> int | None:
    try:
        import resource

        multiplier = 1 if sys.platform == "darwin" else 1024
        return int(resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss) * multiplier
    except (ImportError, OSError, ValueError):
        return None


def _read_cgroup_text(relative_path: str) -> str | None:
    try:
        return (_CGROUP_ROOT / relative_path).read_text(encoding="utf-8").strip()
    except OSError:
        return None


def _format_memory_limit(limit_bytes: int) -> str:
    gib = 1024 ** 3
    mib = 1024 ** 2
    if limit_bytes % gib == 0:
        return f"{limit_bytes // gib}Gi"
    if limit_bytes % mib == 0:
        return f"{limit_bytes // mib}Mi"
    return str(limit_bytes)


def _read_memory_limit() -> str | None:
    for rel in ("memory.max", "memory/memory.limit_in_bytes", "memory.limit_in_bytes"):
        raw = _read_cgroup_text(rel)
        if not raw or raw == "max":
            continue
        try:
            value = int(raw)
        except ValueError:
            continue
        if 0 < value < _MEMORY_LIMIT_MAX_SENTINEL:
            return _format_memory_limit(value)
    return None


def _format_cpu_limit(cpus: float) -> str:
    if float(cpus).is_integer():
        return str(int(cpus))
    return f"{cpus:g}"


def _read_cpu_limit(container_memory_status: str) -> str | None:
    cpu_max = _read_cgroup_text("cpu.max")
    if cpu_max:
        parts = cpu_max.split()
        if len(parts) >= 2 and parts[0] != "max":
            try:
                quota = int(parts[0])
                period = int(parts[1])
                if quota > 0 and period > 0:
                    return _format_cpu_limit(quota / period)
            except ValueError:
                pass
    for quota_rel, period_rel in (
        ("cpu/cpu.cfs_quota_us", "cpu/cpu.cfs_period_us"),
        ("cpu.cfs_quota_us", "cpu.cfs_period_us"),
    ):
        quota_raw = _read_cgroup_text(quota_rel)
        period_raw = _read_cgroup_text(period_rel)
        if quota_raw and period_raw:
            try:
                quota = int(quota_raw)
                period = int(period_raw)
                if quota > 0 and period > 0:
                    return _format_cpu_limit(quota / period)
            except ValueError:
                pass
    if container_memory_status == "available":
        count = os.cpu_count()
        if count:
            return str(count)
    return None


def _tail(value: str, limit: int = 4000) -> str:
    value = value or ""
    return value[-limit:]


def _diagnostic_excerpt(value: str, limit: int = 1200) -> str:
    """Preserve the root error and the terminal stack within callback bounds."""
    value = value or ""
    if len(value) <= limit:
        return value
    marker = "\n... diagnostic excerpt truncated ...\n"
    remaining = max(0, limit - len(marker))
    head_limit = remaining // 2
    tail_limit = remaining - head_limit
    return f"{value[:head_limit]}{marker}{value[-tail_limit:]}"


def _node_entrypoint() -> str:
    return os.environ.get(
        "SCREENER_NODE_ENTRYPOINT",
        "/app/worker-dist/src/node-runner/screenerJobMain.js",
    )


def _extract_result(stdout: str) -> dict:
    for line in reversed((stdout or "").splitlines()):
        raw = line.strip()
        if not raw.startswith("{"):
            continue
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict) and parsed.get("task") == "screener":
            return parsed
    raise RuntimeError("screener node runner did not emit terminal JSON")


def _run_node_screener(run_date: str, run_id: str) -> dict:
    from services.node_pg_proxy import node_pg_proxy_session

    entrypoint = Path(_node_entrypoint())
    if not entrypoint.exists():
        raise RuntimeError(f"screener node entrypoint not found: {entrypoint}")

    timeout_s = int(os.environ.get("SCREENER_JOB_TIMEOUT_SECONDS", "5400") or "5400")
    cmd = [
        os.environ.get("SCREENER_NODE_COMMAND", "node"),
        str(entrypoint),
        "--date",
        run_date,
        "--run-id",
        run_id,
        "--json",
    ]
    with node_pg_proxy_session(os.environ) as proxy_session:
        spool_dir: Path | None = None
        spool_path: Path | None = None
        if not proxy_session.learning_is_pg:
            spool_dir, spool_path = pg_mirror_apply.create_spool_file()
        env = pg_mirror_apply.prepare_node_child_env(os.environ, spool_path=spool_path)
        env.setdefault("ML_CONTROLLER_URL", env.get("ML_CONTROLLER_PUBLIC_URL", ""))
        env = proxy_session.prepare_child_env(env)

        logger.info("[ScreenerJob] Starting node runner: %s", " ".join(cmd))
        node_started_at = time.monotonic()
        try:
            completed = subprocess.run(
                cmd,
                env=env,
                check=False,
                capture_output=True,
                text=True,
                timeout=timeout_s,
            )
        finally:
            _last_node_metrics["children_peak_bytes"] = _children_peak_bytes()
            _last_node_metrics["node_wall_seconds"] = round(max(0.0, time.monotonic() - node_started_at), 3)
            if spool_path is not None:
                pg_mirror_apply.apply_spool_file(
                    spool_path,
                    source="node:screener",
                    job_tables=pg_mirror_apply.load_process_tables(
                        "node:screener",
                        fallback=pg_mirror_apply.SCREENER_NODE_TABLES,
                    ),
                    spool_dir=spool_dir,
                    cleanup=True,
                )
    if completed.stdout:
        logger.info("[ScreenerJob] node stdout tail:\n%s", _tail(completed.stdout, 2000))
    if completed.stderr:
        logger.warning("[ScreenerJob] node stderr tail:\n%s", _tail(completed.stderr, 2000))

    if completed.returncode != 0:
        raise RuntimeError(
            f"node screener failed rc={completed.returncode}: "
            f"{_diagnostic_excerpt(completed.stderr or completed.stdout, 1200)}"
        )
    return _extract_result(completed.stdout)


async def _run() -> int:
    run_date = os.environ.get("SCREENER_RUN_DATE", "") or ""
    run_id = os.environ.get(
        "SCREENER_RUN_ID",
        os.environ.get("CLOUD_RUN_EXECUTION", f"screener-job-{int(time.time())}-{uuid.uuid4().hex[:8]}"),
    )
    from services.allocator_contract_guard import assert_allocator_contract_run_date

    assert_allocator_contract_run_date(run_date, label="screener-v2")
    chain_run_id = os.environ.get("SCREENER_CHAIN_RUN_ID", "").strip()
    callback_task = os.environ.get("SCREENER_CALLBACK_TASK", "screener") or "screener"

    logger.info(
        "[ScreenerJob] Starting screener-v2 run_id=%s date=%s chain_run_id=%s",
        run_id,
        run_date or "today",
        chain_run_id or "-",
    )

    t0 = time.time()
    status = "error"
    summary = ""
    error: str | None = None
    result: dict = {}

    try:
        result = await asyncio.to_thread(_run_node_screener, run_date, run_id)
        status = str(result.get("status") or "success")
        summary = str(result.get("summary") or "")
        if status != "success":
            error = str(result.get("error") or summary or "screener returned non-success status")
    except Exception as e:  # noqa: BLE001
        logger.exception("[ScreenerJob] Screener failed")
        error = f"{type(e).__name__}: {e}"
        summary = error[:180]

    elapsed_ms = int((time.time() - t0) * 1000)
    payload: dict = {
        "task": callback_task,
        "status": status,
        "summary": summary,
        "duration_ms": elapsed_ms,
        "run_id": run_id,
        "metadata": {
            "chain_run_id": chain_run_id or None,
            "continue_post_screener_pipeline": bool(chain_run_id),
            "runner": "cloud_run_node_worker_screener",
            "screener_metrics": result.get("metrics"),
        },
    }
    if run_date:
        payload["run_date"] = run_date
    if chain_run_id:
        payload["chain_run_id"] = chain_run_id
        payload["continue_post_screener_pipeline"] = True
    if error:
        payload["error"] = error

    from routers.pipeline import _callback_worker

    await _callback_worker(payload)
    logger.info("[ScreenerJob] Screener finished: status=%s elapsed=%dms", status, elapsed_ms)
    return 0 if status == "success" else 1


def _collect_job_resource(started_at: float) -> dict[str, Any]:
    try:
        mem = memory_bytes()
    except Exception:  # noqa: BLE001
        mem = {}
    container_peak_bytes = mem.get("container_peak_bytes")
    container_memory_status = (
        "available"
        if mem.get("container_memory_status") == "available" and container_peak_bytes is not None
        else "unavailable"
    )
    children_peak_bytes = (
        _last_node_metrics["children_peak_bytes"]
        if "children_peak_bytes" in _last_node_metrics
        else _children_peak_bytes()
    )
    return {
        "job": os.environ.get("CLOUD_RUN_JOB", "").strip() or "screener-v2",
        "mode": None,
        "callback_task": os.environ.get("SCREENER_CALLBACK_TASK", "screener").strip() or "screener",
        "execution": os.environ.get("CLOUD_RUN_EXECUTION", "").strip() or None,
        "container_peak_bytes": container_peak_bytes,
        "process_peak_bytes": mem.get("process_peak_bytes"),
        "children_peak_bytes": children_peak_bytes,
        "wall_seconds": round(max(0.0, time.monotonic() - started_at), 3),
        "node_wall_seconds": _last_node_metrics.get("node_wall_seconds"),
        "cpu_limit": _read_cpu_limit(container_memory_status),
        "memory_limit": _read_memory_limit(),
        "container_memory_status": container_memory_status,
    }


def _log_job_resource(started_at: float) -> None:
    record = _collect_job_resource(started_at)
    logger.info("[JobResource] %s", json.dumps(record, separators=(",", ":"), ensure_ascii=False))


def main() -> None:
    from pg_mirror import connect as _pg_connect
    from services.pg_d1_adapter import controller_db_routing_scope, register_default_pg_connect_fn

    install_pg_mirror_hook(source="controller:screener-v2")
    register_default_pg_connect_fn(_pg_connect.connect)
    started_at = time.monotonic()
    _last_node_metrics.clear()
    try:
        with controller_db_routing_scope("job:screener-v2"):
            exit_code = asyncio.run(_run())
            raise SystemExit(exit_code)
    finally:
        _log_job_resource(started_at)


if __name__ == "__main__":
    main()
