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
