"""Top-level importable worker functions for subprocess `TaskScheduler` tests."""
from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any


def echo_cpu_and_ids(tag: str) -> dict[str, Any]:
    from scripts.r33_colab.shim.scheduler import current_function_call_id, current_input_id

    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
    return {
        "tag": tag,
        "pid": os.getpid(),
        "cpu_count": os.cpu_count(),
        "affinity": affinity,
        "call_id": current_function_call_id(),
        "input_id": current_input_id(),
    }


def sleep_and_record_pid(pid_file: str, duration_s: float) -> str:
    Path(pid_file).write_text(str(os.getpid()), encoding="utf-8")
    time.sleep(duration_s)
    return "completed"


def track_concurrency(counter_dir: str, task_id: str, hold_s: float) -> dict[str, Any]:
    """Write enter/exit marker files with timestamps to measure true concurrent execution."""
    d = Path(counter_dir)
    d.mkdir(parents=True, exist_ok=True)
    enter_ts = time.monotonic()
    (d / f"{task_id}.running").write_text(str(os.getpid()), encoding="utf-8")
    # Count how many .running files exist concurrently right now.
    concurrent_now = len(list(d.glob("*.running")))
    time.sleep(hold_s)
    concurrent_mid = len(list(d.glob("*.running")))
    (d / f"{task_id}.running").unlink(missing_ok=True)
    exit_ts = time.monotonic()
    return {
        "task_id": task_id,
        "pid": os.getpid(),
        "concurrent_observed": max(concurrent_now, concurrent_mid),
        "enter_ts": enter_ts,
        "exit_ts": exit_ts,
    }


def write_via_gcs_shim(blob_path: str, text: str) -> dict[str, Any]:
    from google.cloud import storage

    bucket = storage.Client().bucket("r33-colab-local-mirror")
    blob = bucket.blob(blob_path)
    blob.upload_from_string(text, content_type="text/plain", if_generation_match=0)
    return {"path": blob_path, "generation": blob.generation, "pid": os.getpid()}


def attempt_outbound_http_in_child(url: str) -> str:
    import urllib.request

    urllib.request.urlopen(url)
    return "should_never_reach"


def leaf_add_one(x: int) -> dict[str, Any]:
    return {"value": int(x) + 1, "pid": os.getpid()}


def nested_parent_spawns_children(values: list[int]) -> dict[str, Any]:
    """Nested spawn inside a process worker: exercises broker submit, from_id, get, and stats."""
    import modal

    app = modal.App("nested-parent-app")
    leaf = app.function(cpu=1, memory=512, timeout=30)(leaf_add_one)

    handles = [leaf.spawn(v) for v in values]
    # Re-resolve via FunctionCall.from_id (same pattern as TrainingCallJournal)
    results = [modal.FunctionCall.from_id(h.object_id).get() for h in handles]
    return {
        "parent_pid": os.getpid(),
        "child_pids": [r["pid"] for r in results],
        "values": [r["value"] for r in results],
    }


def nested_gpu_fanout_parent(counter_dir: str, count: int, hold_s: float) -> dict[str, Any]:
    """Spawn `count` GPU children from inside a worker to verify global GPU token enforcement (S1)."""
    import modal

    app = modal.App("nested-gpu-app")
    gpu_fn = app.function(gpu="L4", cpu=1, memory=512, timeout=30)(track_concurrency)
    handles = [gpu_fn.spawn(counter_dir, f"nested-gpu-{i}", hold_s) for i in range(int(count))]
    results = [h.get() for h in handles]
    return {
        "parent_pid": os.getpid(),
        "max_concurrent": max(int(r["concurrent_observed"]) for r in results),
        "child_pids": [r["pid"] for r in results],
    }


def nested_tight_ram_parent(counter_dir: str, count: int, hold_s: float) -> dict[str, Any]:
    """Parent occupying 100% of ram_budget_mb spawns children each needing 100% of ram_budget_mb."""
    import modal

    app = modal.App("nested-tight-ram-app")
    heavy_child = app.function(cpu=1, memory=2048, timeout=30)(track_concurrency)
    handles = [heavy_child.spawn(counter_dir, f"ram-child-{i}", hold_s) for i in range(int(count))]
    results = [h.get() for h in handles]
    return {
        "parent_pid": os.getpid(),
        "max_concurrent": max(int(r["concurrent_observed"]) for r in results),
        "results": results,
    }


def nested_parent_slow_grandchild(parent_pid_file: str, child_pid_file: str, duration_s: float) -> str:
    """Spawn a slow grandchild recording both parent & grandchild PIDs for cascade-kill verification."""
    import modal

    Path(parent_pid_file).write_text(str(os.getpid()), encoding="utf-8")
    app = modal.App("nested-cancel-app")
    slow_child = app.function(cpu=1, memory=512, timeout=60)(sleep_and_record_pid)
    handle = slow_child.spawn(child_pid_file, float(duration_s))
    return str(handle.get())


def echo_complex_types(payload: dict[str, Any]) -> dict[str, Any]:
    """Echo complex Python + NumPy types across zero-pickle JSON IPC."""
    return payload


def raise_stage_missing_in_child(missing_path: str) -> None:
    from scripts.r33_colab.shim.exceptions import ColabStageMissingError

    raise ColabStageMissingError(missing_path)


def report_bucket_and_allocate_rss(alloc_mb: int = 2) -> dict[str, Any]:
    """Report child GCS bucket bindings and allocate a small buffer for peak RSS telemetry tests."""
    from google.cloud import storage

    buf = bytearray(max(0, int(alloc_mb)) * 1024 * 1024)
    if buf:
        buf[0] = 1
        buf[-1] = 2
    env_bucket = os.environ.get("GCS_BUCKET_NAME", "")
    explicit_bucket = storage.Client().bucket(env_bucket)
    default_bucket = storage.Client().bucket("")
    return {
        "pid": os.getpid(),
        "env_bucket": env_bucket,
        "explicit_bucket_name": explicit_bucket.name,
        "default_bucket_name": default_bucket.name,
        "alloc_bytes": len(buf),
    }


def spawn_child_allocating_rss(child_alloc_mb: int = 8) -> dict[str, Any]:
    """Spawn a real child subprocess that allocates memory so `RUSAGE_CHILDREN` is measurable."""
    import subprocess
    import sys

    size_bytes = max(1, int(child_alloc_mb)) * 1024 * 1024
    code = (
        f"b = bytearray({size_bytes}); "
        "b[0] = 1; b[-1] = 2; "
        "print(len(b))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
    )
    return {
        "pid": os.getpid(),
        "child_alloc_bytes": int(proc.stdout.strip()),
    }
