"""Detached subprocess entrypoint invoking C3 ``R33ColabRunner.run()``.

Spawned by ``DetachedC3RunnerAdapter.start_session`` with ``start_new_session=True`` so
launchd's 5-minute poller exits never kill an active Colab run monitor.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import importlib
import inspect
import json
import logging
import os
from pathlib import Path
import sys
from typing import Any, Callable, Sequence

from .c3_adapter import (
    ADAPTER_STATUS_SCHEMA_VERSION,
    atomic_write_json_0600,
    map_c3_status_to_poller_state,
)
from .keychain import KeychainReader, MacOSKeychainReader
from .redact import RedactingLogFilter, redact_sensitive_text


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _load_default_runner_module() -> Any:
    return importlib.import_module("scripts.r33_colab.runner")


def _load_stage_items(manifest_path: str | None, stage_item_cls: Any) -> list[Any]:
    if not manifest_path:
        return []
    path = Path(manifest_path)
    if not path.exists():
        raise FileNotFoundError(f"stage_items_manifest_missing:{path}")
    raw = json.loads(path.read_text(encoding="utf-8"))
    rows = raw.get("items", []) if isinstance(raw, dict) else raw
    if not isinstance(rows, list):
        raise ValueError("stage_items_manifest_invalid")
    items: list[Any] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        items.append(
            stage_item_cls(
                rel_path=str(row["rel_path"]),
                local_path=Path(row["local_path"]),
                sha256=str(row["sha256"]),
                category=str(row.get("category", "input")),
            )
        )
    return items


def _build_filtered_runner_config(
    runner_config_cls: Any,
    candidate_kwargs: dict[str, Any],
) -> Any:
    """Pass only fields accepted by the installed C3 ``RunnerConfig`` signature."""
    sig = inspect.signature(runner_config_cls)
    accepts_var_kw = any(
        param.kind == inspect.Parameter.VAR_KEYWORD
        for param in sig.parameters.values()
    )
    if accepts_var_kw:
        filtered = dict(candidate_kwargs)
    else:
        filtered = {
            key: value
            for key, value in candidate_kwargs.items()
            if key in sig.parameters
        }
    return runner_config_cls(**filtered)


def execute_job_spec(
    job_spec_path: Path,
    *,
    runner_module_loader: Callable[[], Any] = _load_default_runner_module,
    keychain: KeychainReader | None = None,
    gcs_bucket_loader: Callable[[str], Any] | None = None,
) -> int:
    """Execute one C3 detached job spec and persist redacted terminal status."""
    logger = logging.getLogger("scripts.r33_colab.poller.c3_worker")
    redacting_filter = RedactingLogFilter()
    logger.addFilter(redacting_filter)
    for handler in logging.getLogger().handlers:
        if not any(isinstance(f, RedactingLogFilter) for f in handler.filters):
            handler.addFilter(redacting_filter)

    bucket_names: list[str] = []
    status_path: Path | None = None
    session_id = ""
    run_key = ""
    cohort_id = ""
    request_kind = ""

    def _write_terminal(
        *,
        status: str,
        c3_status: str,
        detail: str,
        cu_used: float | None = None,
    ) -> None:
        if status_path is None:
            return
        safe_detail = redact_sensitive_text(detail, bucket_names=bucket_names)
        payload = {
            "schema_version": ADAPTER_STATUS_SCHEMA_VERSION,
            "session_id": session_id,
            "run_key": run_key,
            "cohort_id": cohort_id,
            "request_kind": request_kind,
            "status": status,
            "c3_status": c3_status,
            "pid": os.getpid(),
            "cu_used": cu_used,
            "detail": safe_detail,
            "updated_at": _utc_now_iso(),
        }
        atomic_write_json_0600(status_path, payload)

    try:
        spec = json.loads(Path(job_spec_path).read_text(encoding="utf-8"))
        if not isinstance(spec, dict):
            raise ValueError("c3_job_spec_not_object")
        session_id = str(spec["session_id"])
        run_key = str(spec["run_key"])
        cohort_id = str(spec["cohort_id"])
        request_kind = str(spec["request_kind"])
        status_path = Path(spec["status_path"])

        keychain_reader = keychain or MacOSKeychainReader()
        bucket_account = str(spec.get("bucket_keychain_account") or "").strip()
        keychain_service = str(spec.get("keychain_service") or "").strip()
        bucket_name = ""
        if bucket_account and keychain_service:
            bucket_name = keychain_reader.read_secret(
                service=keychain_service,
                account=bucket_account,
            )
            bucket_names.append(bucket_name)
            redacting_filter.register_bucket(bucket_name)

        runner_mod = runner_module_loader()
        auth_grant_cls = getattr(runner_mod, "AuthGrant")
        runner_config_cls = getattr(runner_mod, "RunnerConfig")
        runner_cls = getattr(runner_mod, "R33ColabRunner")
        stage_item_cls = getattr(runner_mod, "StageItem")
        transport_cls = getattr(runner_mod, "ColabTransport")
        heartbeat_writer_cls = getattr(runner_mod, "GcsHeartbeatWriter", None)

        grant_kwargs = dict(spec["c3_grant"])
        c3_grant = auth_grant_cls(**grant_kwargs)

        extra_cfg = dict(spec.get("extra_runner_config") or {})
        extra_redact = list(extra_cfg.get("extra_secrets_to_redact") or ())
        if bucket_name and bucket_name not in extra_redact:
            extra_redact.append(bucket_name)

        lock_receipt_raw = spec.get("lock_receipt_path")
        if not lock_receipt_raw:
            raise ValueError("c3_adapter_lock_receipt_path_required")

        candidate_cfg: dict[str, Any] = {
            **extra_cfg,
            "run_key": run_key,
            "cohort_id": cohort_id,
            "run_mode": request_kind,
            "stage": str(spec["stage"]),
            "producer_source_sha": str(spec.get("producer_source_sha") or ""),
            "request_sha256": str(spec["request_sha256"]),
            "lock_sha256": str(spec.get("lock_sha256") or ""),
            "shim_sha256": str(spec.get("shim_sha256") or ""),
            "lock_receipt_path": Path(lock_receipt_raw),
            "repo_root": Path(spec["repo_root"]),
            "runs_root": Path(spec["runs_root"]),
            "extra_secrets_to_redact": tuple(extra_redact),
        }
        config = _build_filtered_runner_config(runner_config_cls, candidate_cfg)

        heartbeat_writer = None
        if bucket_name and heartbeat_writer_cls is not None:
            if gcs_bucket_loader is not None:
                gcs_bucket = gcs_bucket_loader(bucket_name)
            else:
                from google.cloud import storage  # type: ignore[import-not-found]

                gcs_bucket = storage.Client().bucket(bucket_name)
            heartbeat_writer = heartbeat_writer_cls(
                gcs_bucket,
                extra_secrets_to_redact=tuple(extra_redact),
            )

        transport = transport_cls()
        runner = runner_cls(
            config=config,
            transport=transport,
            heartbeat_writer=heartbeat_writer,
        )
        stage_items = _load_stage_items(spec.get("stage_items_manifest"), stage_item_cls)
        result = runner.run(
            auth_grant=c3_grant,
            stage_items=stage_items,
            session_name=session_id,
        )

        mapped_state = map_c3_status_to_poller_state(getattr(result, "status", "failed"))
        cu_summary = getattr(result, "cu_summary", None)
        cu_used: float | None = None
        if isinstance(cu_summary, dict) and cu_summary.get("total_effective_cu") is not None:
            try:
                cu_used = float(cu_summary["total_effective_cu"])
            except (TypeError, ValueError):
                cu_used = None
        detail = str(getattr(result, "detail", "") or getattr(result, "status", ""))
        _write_terminal(
            status=mapped_state,
            c3_status=str(getattr(result, "status", "unknown")),
            detail=detail,
            cu_used=cu_used,
        )
        return 0 if mapped_state == "completed" else 1
    except Exception as exc:
        safe_msg = redact_sensitive_text(str(exc), bucket_names=bucket_names)
        logger.error("Detached C3 worker failed (%s): %s", type(exc).__name__, safe_msg)
        _write_terminal(
            status="failed",
            c3_status="worker_exception",
            detail=f"{type(exc).__name__}:{safe_msg}",
            cu_used=None,
        )
        return 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Detached C3 R33ColabRunner worker process invoked by C7 Mac poller."
    )
    parser.add_argument("--job-spec", type=Path, required=True, help="Path to 0600 job_spec.json")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return execute_job_spec(args.job_spec)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
