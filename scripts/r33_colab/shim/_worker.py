"""Zero-pickle isolated subprocess worker entrypoint for `TaskScheduler` (`#663-C2`).

Launched by `TaskScheduler._execute_in_process` via `subprocess.Popen(..., start_new_session=True)`
so:
- Zero `pickle` / `multiprocessing` deserialization is used anywhere (`#683` M4 AST gate = 0).
- Child workers are non-daemonic and run in their own POSIX session/process group (`os.killpg`
  cleanly terminates workers + raw child subprocesses on timeout/cancel).
- Nested `.spawn()` / `.remote()` / `FunctionCall.from_id()` / `.cancel()` / stats calls inside
  the worker forward over loopback TCP JSON RPC to the root `TaskScheduler` broker so global
  GPU tokens, RAM budget, `max_workers`, `max_containers`, and cascade cancellation apply across
  the entire process tree.
"""
from __future__ import annotations

import json
import os
import resource
import sys
from pathlib import Path
from typing import Any


def _rusage_maxrss_mb(who: int) -> float:
    """Return `ru_maxrss` for `who` (`RUSAGE_SELF` or `RUSAGE_CHILDREN`) in MiB."""
    usage = resource.getrusage(who)
    raw = float(usage.ru_maxrss)
    if sys.platform == "darwin":
        return round(raw / (1024.0 * 1024.0), 2)
    return round(raw / 1024.0, 2)


def _current_process_peak_rss_metrics() -> dict[str, float]:
    """Return self, children, and combined max peak RSS (MiB) for the worker."""
    self_mb = _rusage_maxrss_mb(resource.RUSAGE_SELF)
    children_mb = _rusage_maxrss_mb(resource.RUSAGE_CHILDREN)
    return {
        "peak_rss_mb": round(max(self_mb, children_mb), 2),
        "self_peak_rss_mb": self_mb,
        "children_peak_rss_mb": children_mb,
    }


def _current_process_peak_rss_mb() -> float:
    """Return peak resident set size of the current worker (max of self and children) in MiB."""
    return _current_process_peak_rss_metrics()["peak_rss_mb"]


def _bootstrap_shim_imports() -> Path:
    repo_root = Path(__file__).resolve().parents[3]
    repo_str = str(repo_root)
    if repo_str not in sys.path:
        sys.path.insert(0, repo_str)
    return repo_root


def _apply_sys_path(extra_paths: list[str], repo_root: Path) -> None:
    repo_str = str(repo_root)
    for entry in reversed(extra_paths):
        cleaned = str(entry or "").strip()
        if not cleaned:
            continue
        if cleaned in sys.path:
            sys.path.remove(cleaned)
        sys.path.insert(0, cleaned)
    if repo_str not in sys.path:
        sys.path.append(repo_str)


def _write_result_atomic(result_path: Path, payload: dict[str, Any], dumps_fn: Any) -> None:
    result_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = result_path.parent / f".{result_path.name}.{os.getpid()}.tmp"
    tmp.write_text(dumps_fn(payload), encoding="utf-8")
    os.replace(tmp, result_path)


def run_worker(input_json_path: str) -> int:
    repo_root = _bootstrap_shim_imports()
    from scripts.r33_colab.shim._ipc_codec import (
        decode_value,
        dumps_json,
        encode_exception,
        encode_value,
    )
    from scripts.r33_colab.shim.exceptions import RemoteExecutionError
    from scripts.r33_colab.shim.scheduler import (
        RemoteBrokerScheduler,
        _CURRENT_CALL_ID_VAR,
        _CURRENT_INPUT_ID_VAR,
        _resolve_target,
        pinned_cpu_context,
    )

    in_path = Path(input_json_path)
    task = json.loads(in_path.read_text(encoding="utf-8"))
    result_path = Path(str(task["result_path"]))
    blob_dir = result_path.parent
    call_id = str(task["call_id"])
    input_id = str(task["input_id"])
    cpu_count = int(task["cpu_count"])
    module_name = str(task.get("module_name") or "")
    qualname = str(task.get("qualname") or "")
    bootstrap_payload = task.get("bootstrap_payload")
    broker_info = task.get("broker")

    outcome: dict[str, Any]
    try:
        if isinstance(bootstrap_payload, dict):
            sys_path_entries = [str(p) for p in (bootstrap_payload.get("sys_path") or ())]
            if sys_path_entries:
                _apply_sys_path(sys_path_entries, repo_root)
            for k, v in (bootstrap_payload.get("env_overrides") or {}).items():
                os.environ[str(k)] = str(v)

            if bootstrap_payload.get("net_guard_enabled", True):
                from scripts.r33_colab.shim.net_guard import install_net_guard

                install_net_guard()

            gcs_payload = bootstrap_payload.get("gcs_config_payload")
            if gcs_payload:
                from scripts.r33_colab.shim.gcs_shim.mirror import (
                    GcsShimConfig,
                    install_gcs_shim,
                )

                install_gcs_shim(GcsShimConfig.from_env_payload(gcs_payload))

        if isinstance(broker_info, dict) and broker_info.get("host") and broker_info.get("port"):
            from scripts.r33_colab.shim.modal_shim.api import install_modal_shim

            cpu_map = (
                dict(bootstrap_payload.get("cpu_map") or {})
                if isinstance(bootstrap_payload, dict)
                else {}
            )
            mem_map = (
                dict(bootstrap_payload.get("mem_map") or {})
                if isinstance(bootstrap_payload, dict)
                else {}
            )
            remote_sched = RemoteBrokerScheduler(
                host=str(broker_info["host"]),
                port=int(broker_info["port"]),
                nonce=str(broker_info["nonce"]),
                ipc_dir=Path(str(broker_info["ipc_dir"])),
                parent_call_id=call_id,
                cpu_map=cpu_map,
                mem_map=mem_map,
            )
            install_modal_shim(scheduler=remote_sched)

        os.environ["R33_SHIM_FUNCTION_CALL_ID"] = call_id
        os.environ["R33_SHIM_INPUT_ID"] = input_id
        call_tok = _CURRENT_CALL_ID_VAR.set(call_id)
        input_tok = _CURRENT_INPUT_ID_VAR.set(input_id)
        try:
            args = tuple(decode_value(task.get("args", [])))
            kwargs = dict(decode_value(task.get("kwargs", {})))
            if not module_name or not qualname:
                raise RemoteExecutionError("subprocess_worker_missing_target")
            fn = _resolve_target(module_name, qualname)
            with pinned_cpu_context(cpu_count):
                value = fn(*args, **kwargs)
            outcome = {
                "status": "ok",
                "value": encode_value(value, blob_dir=blob_dir, blob_prefix=f"{call_id}.res"),
            }
        finally:
            _CURRENT_CALL_ID_VAR.reset(call_tok)
            _CURRENT_INPUT_ID_VAR.reset(input_tok)
    except BaseException as exc:  # noqa: BLE001
        outcome = {
            "status": "exc",
            "exc": encode_exception(exc),
        }

    rss_metrics = _current_process_peak_rss_metrics()
    outcome["peak_rss_mb"] = rss_metrics["peak_rss_mb"]
    outcome["self_peak_rss_mb"] = rss_metrics["self_peak_rss_mb"]
    outcome["children_peak_rss_mb"] = rss_metrics["children_peak_rss_mb"]
    _write_result_atomic(result_path, outcome, dumps_json)
    return 0


def main() -> int:
    if len(sys.argv) < 2:
        sys.stderr.write("usage: _worker.py <input_json_path>\n")
        return 2
    return run_worker(sys.argv[1])


if __name__ == "__main__":
    raise SystemExit(main())
