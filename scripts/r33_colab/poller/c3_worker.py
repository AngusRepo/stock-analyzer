"""Detached subprocess entrypoint invoking C3 ``R33ColabRunner.run()`` or ``reconnect()``.

Spawned by ``DetachedC3RunnerAdapter`` with ``start_new_session=True`` so launchd's
5-minute poller exits never kill an active Colab run monitor.

Contract alignment with C3 (PR #682 ``scripts/r33_colab/runner/``):
- ``GcsHeartbeatWriter(gcs_bucket, extra_secrets=tuple(extra_redact))`` (F1)
- ``ColabTransport(colab_bin=colab_bin, extra_secrets_to_redact=tuple(extra_redact))`` (F1)
- ``R33ColabRunner(config=config, transport=transport, heartbeat_writer=heartbeat_writer, on_alert=...)`` (F3)
- ``runner.run(auth_grant=c3_grant, stage_items=stage_items, session_name=session_id)``
- ``runner.reconnect(code_tar_sha256=code_tar_sha256, image_id=image_id)`` (F2)
- ``resolve_required_oof_models_from_request(request_models_hint)`` (S2)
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
import threading
from typing import Any, Callable, Mapping, Sequence

from .c3_adapter import (
    ADAPTER_RECEIPT_SCHEMA_VERSION,
    ADAPTER_STATUS_SCHEMA_VERSION,
    DEFAULT_BOOT_BACKEND,
    DEFAULT_GPU_TYPE,
    DEFAULT_GPU_WAIT_MAX_ATTEMPTS,
    DEFAULT_GPU_WAIT_POLL_INTERVAL_S,
    DEFAULT_WORKER_HEARTBEAT_INTERVAL_SECONDS,
    atomic_write_json_0600,
    cleanup_run_stage_inputs,
    default_pid_start_time,
    map_c3_status_to_poller_state,
    normalize_boot_backend,
    normalize_gpu_type,
    path_matches_cohort,
    resolve_colab_bin,
)
from .keychain import (
    KeychainReader,
    MacOSKeychainReader,
    PrivateFileIsolationError,
    load_poller_secrets_config,
    read_verified_private_json,
    resolve_public_api_quota_project,
    verify_private_file_fstat,
)
from .poller import compute_request_sha256
from .redact import RedactingLogFilter, redact_sensitive_text


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _load_default_runner_module() -> Any:
    return importlib.import_module("scripts.r33_colab.runner")


def _load_stage_items(
    manifest_path: str | None,
    stage_item_cls: Any,
    *,
    expected_cohort_id: str,
    expected_request_sha256: str,
    expected_run_key: str,
    expected_request_path: str = "",
) -> list[Any]:
    """Load and fail-closed verify per-request stage manifest BEFORE ``runner.run()`` (F2)."""
    if not manifest_path:
        raise ValueError("stage_items_manifest_missing")
    path = Path(manifest_path)
    try:
        raw = read_verified_private_json(
            path,
            expected_mode=0o600,
            label="stage_items_manifest",
        )
    except FileNotFoundError:
        raise FileNotFoundError(f"stage_items_manifest_missing:{path}") from None
    if isinstance(raw, dict):
        man_cohort = str(raw.get("cohort_id") or "").strip()
        if man_cohort and man_cohort != expected_cohort_id:
            raise ValueError("stage_items_cohort_mismatch")
        man_req_sha = str(raw.get("request_sha256") or "").strip().lower()
        if man_req_sha and man_req_sha != expected_request_sha256.lower():
            raise ValueError("stage_items_request_sha256_mismatch")
        man_run_key = str(raw.get("run_key") or "").strip()
        if man_run_key and man_run_key != expected_run_key:
            raise ValueError("stage_items_run_key_mismatch")
        rows = raw.get("items", [])
    else:
        rows = raw
    if not isinstance(rows, list) or not rows:
        raise ValueError("stage_items_manifest_empty")

    items: list[Any] = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("stage_items_manifest_invalid_row")
        rel_path = str(row.get("rel_path") or "").strip()
        local_raw = str(row.get("local_path") or "").strip()
        sha_hex = str(row.get("sha256") or "").strip()
        if not rel_path or not local_raw or not sha_hex:
            raise ValueError("stage_items_manifest_incomplete_row")
        row_cohort = str(row.get("cohort_id") or "").strip()
        if row_cohort and row_cohort != expected_cohort_id:
            raise ValueError("stage_items_cohort_mismatch")
        if not path_matches_cohort(rel_path, expected_cohort_id):
            raise ValueError("stage_items_cohort_mismatch")
        local_path = Path(local_raw)
        is_request_item = (
            (expected_request_path and rel_path == expected_request_path)
            or rel_path.endswith("/oof_request.json")
            or rel_path.endswith("/full_fit_request.json")
        )
        try:
            if is_request_item:
                req_doc = read_verified_private_json(
                    local_path,
                    expected_mode=0o600,
                    label="stage_item_file",
                )
            else:
                verify_private_file_fstat(
                    local_path,
                    expected_mode=0o600,
                    label="stage_item_file",
                )
                req_doc = None
        except FileNotFoundError:
            raise FileNotFoundError(f"stage_item_local_file_missing:{rel_path}") from None
        if is_request_item:
            if not isinstance(req_doc, dict):
                raise ValueError("stage_items_request_doc_invalid")
            if compute_request_sha256(req_doc).lower() != expected_request_sha256.lower():
                raise ValueError("stage_items_request_digest_mismatch")
        items.append(
            stage_item_cls(
                rel_path=rel_path,
                local_path=local_path,
                sha256=sha_hex,
                category=str(row.get("category", "input")),
            )
        )
    if not items:
        raise ValueError("stage_items_manifest_empty")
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


def _has_unconfirmed_vm_in_state(runs_root: Path | None, run_key: str) -> bool:
    """Return True if `<runs_root>/<run_key>/session_state.json` (or any sibling run) has `unconfirmed_vm` (CR r3 F1)."""
    if runs_root is None:
        return False
    root = Path(runs_root)
    candidates: list[Path] = []
    if run_key:
        candidates.append(root / run_key / "session_state.json")
    if root.is_dir():
        try:
            for child in sorted(root.iterdir()):
                if not child.is_dir() or child.name.startswith("."):
                    continue
                p = child / "session_state.json"
                if p not in candidates:
                    candidates.append(p)
        except OSError:
            pass
    for state_path in candidates:
        if not state_path.is_file():
            continue
        try:
            doc = read_verified_private_json(
                state_path,
                expected_mode=None,
                forbid_group_other_write=True,
                label="worker_unconfirmed_check",
            )
        except Exception:
            try:
                doc = json.loads(state_path.read_text(encoding="utf-8"))
            except Exception:
                continue
        if isinstance(doc, Mapping) and doc.get("unconfirmed_vm"):
            return True
    return False


def _load_existing_status(status_path: Path | None) -> dict[str, Any]:
    if status_path is None:
        return {}
    try:
        raw = read_verified_private_json(
            status_path,
            expected_mode=0o600,
            label="worker_status",
        )
    except FileNotFoundError:
        return {}
    except PrivateFileIsolationError:
        raise
    except Exception:
        return {}
    return raw if isinstance(raw, dict) else {}


def execute_job_spec(
    job_spec_path: Path,
    *,
    runner_module_loader: Callable[[], Any] = _load_default_runner_module,
    keychain: KeychainReader | None = None,
    gcs_bucket_loader: Callable[[str], Any] | None = None,
    transport_factory: Callable[[Any, str, tuple[str, ...]], Any] | None = None,
) -> int:
    """Execute one C3 detached job spec (``run`` or ``reconnect``) and persist redacted status."""
    logger = logging.getLogger("scripts.r33_colab.poller.c3_worker")
    redacting_filter = RedactingLogFilter()
    logger.addFilter(redacting_filter)
    for handler in logging.getLogger().handlers:
        if not any(isinstance(f, RedactingLogFilter) for f in handler.filters):
            handler.addFilter(redacting_filter)

    bucket_names: list[str] = []
    extra_secret_values: list[str] = []
    status_path: Path | None = None
    receipt_path: Path | None = None
    runs_root_path: Path | None = None
    session_id = ""
    run_key = ""
    cohort_id = ""
    request_kind = ""
    request_sha256 = ""
    boot_backend = DEFAULT_BOOT_BACKEND
    gpu_type = DEFAULT_GPU_TYPE
    max_runtime_s: int | None = None
    mode = "run"
    reconnect_attempts = 0
    pid = os.getpid()
    pid_started_at = default_pid_start_time(pid)

    status_lock = threading.Lock()
    stop_heartbeat = threading.Event()
    terminal_written = {"flag": False}
    alerts_list: list[dict[str, Any]] = []
    recorded_alert_keys: set[tuple[str, str]] = set()

    def _build_status_payload(
        *,
        status: str,
        c3_status: str,
        detail: str,
        cu_used: float | None,
    ) -> dict[str, Any]:
        now_iso = _utc_now_iso()
        return {
            "schema_version": ADAPTER_STATUS_SCHEMA_VERSION,
            "boot_backend": boot_backend,
            "gpu_type": gpu_type,
            "max_runtime_s": max_runtime_s,
            "session_id": session_id,
            "run_key": run_key,
            "cohort_id": cohort_id,
            "request_kind": request_kind,
            "status": status,
            "c3_status": c3_status,
            "pid": pid,
            "pid_started_at": pid_started_at,
            "worker_heartbeat_at": now_iso,
            "reconnect_attempts": reconnect_attempts,
            "alerts": list(alerts_list),
            "cu_used": cu_used,
            "detail": redact_sensitive_text(
                detail,
                extra_secrets=extra_secret_values,
                bucket_names=bucket_names,
            ),
            "updated_at": now_iso,
        }

    def _write_running_heartbeat(*, c3_status: str = "running", detail: str = "detached_c3_worker_running") -> None:
        if status_path is None:
            return
        with status_lock:
            if terminal_written["flag"]:
                return
            payload = _build_status_payload(
                status="running",
                c3_status=c3_status,
                detail=detail,
                cu_used=None,
            )
            atomic_write_json_0600(status_path, payload)

    def _record_alert(event: Any, *, persist_running: bool) -> None:
        raw_code = str(getattr(event, "code", "") or "runner_alert")
        raw_msg = str(getattr(event, "message", "") or "")
        raw_sess = str(getattr(event, "session_name", "") or session_id)
        safe_code = redact_sensitive_text(
            raw_code, extra_secrets=extra_secret_values, bucket_names=bucket_names
        )
        safe_msg = redact_sensitive_text(
            raw_msg, extra_secrets=extra_secret_values, bucket_names=bucket_names
        )
        safe_sess = redact_sensitive_text(
            raw_sess, extra_secrets=extra_secret_values, bucket_names=bucket_names
        )
        dedupe_key = (safe_code, safe_msg)
        with status_lock:
            if not persist_running and dedupe_key in recorded_alert_keys:
                return
            next_seq = max((int(a.get("seq", 0)) for a in alerts_list), default=0) + 1
            alerts_list.append(
                {
                    "seq": next_seq,
                    "code": safe_code,
                    "message": safe_msg,
                    "session_name": safe_sess,
                    "created_at": _utc_now_iso(),
                }
            )
            recorded_alert_keys.add(dedupe_key)
            if persist_running and status_path is not None and not terminal_written["flag"]:
                payload = _build_status_payload(
                    status="running",
                    c3_status="running",
                    detail=f"alert:{safe_code}",
                    cu_used=None,
                )
                atomic_write_json_0600(status_path, payload)

    def _write_terminal(
        *,
        status: str,
        c3_status: str,
        detail: str,
        cu_used: float | None = None,
    ) -> None:
        stop_heartbeat.set()
        if status_path is None:
            return
        with status_lock:
            terminal_written["flag"] = True
            payload = _build_status_payload(
                status=status,
                c3_status=c3_status,
                detail=detail,
                cu_used=cu_used,
            )
            atomic_write_json_0600(status_path, payload)
            if receipt_path is not None:
                atomic_write_json_0600(
                    receipt_path,
                    {
                        "schema_version": ADAPTER_RECEIPT_SCHEMA_VERSION,
                        "boot_backend": boot_backend,
                        "gpu_type": gpu_type,
                        "max_runtime_s": max_runtime_s,
                        "session_id": session_id,
                        "run_key": run_key,
                        "cohort_id": cohort_id,
                        "request_kind": request_kind,
                        "request_sha256": request_sha256,
                        "status": status,
                        "c3_status": c3_status,
                        "cu_used": cu_used,
                        "detail": payload["detail"],
                        "updated_at": payload["updated_at"],
                    },
                )

    hb_thread: threading.Thread | None = None
    try:
        spec = read_verified_private_json(
            Path(job_spec_path),
            expected_mode=0o600,
            label="job_spec",
        )
        if not isinstance(spec, dict):
            raise ValueError("c3_job_spec_not_object")
        mode = str(spec.get("mode") or "run").strip().lower()
        if mode not in {"run", "reconnect"}:
            raise ValueError(f"c3_job_spec_invalid_mode:{mode!r}")

        session_id = str(spec["session_id"])
        run_key = str(spec["run_key"])
        cohort_id = str(spec["cohort_id"])
        request_kind = str(spec["request_kind"])
        request_sha256 = str(spec.get("request_sha256") or "")
        boot_backend = normalize_boot_backend(spec.get("boot_backend") or DEFAULT_BOOT_BACKEND)
        gpu_type = normalize_gpu_type(spec.get("gpu_type") or DEFAULT_GPU_TYPE)
        raw_max_rt = spec.get("public_api_max_runtime_s")
        max_runtime_s = int(raw_max_rt) if raw_max_rt is not None else None
        status_path = Path(spec["status_path"])
        # SA Ruling #3: Worker immediately writes back its own PID to worker.pid upon startup
        # so parent/supervise/status can discover the live worker even if parent was interrupted right after spawn.
        try:
            atomic_write_json_0600(
                status_path.with_name("worker.pid"),
                {
                    "session_id": session_id,
                    "pid": pid,
                    "pid_started_at": pid_started_at,
                    "updated_at": _utc_now_iso(),
                },
            )
        except OSError:
            pass
        receipt_path = (
            Path(spec["receipt_path"])
            if spec.get("receipt_path")
            else status_path.with_name("receipt.json")
        )
        if spec.get("runs_root"):
            runs_root_path = Path(spec["runs_root"])

        # Preserve prior alerts and reconnect_attempts across reconnects so poller alert seq
        # stays monotonic and reconnect_attempts cannot regress due to adapter/worker race (S4).
        prior_status = _load_existing_status(status_path)
        reconnect_attempts = max(
            int(spec.get("reconnect_attempts") or 0),
            int(prior_status.get("reconnect_attempts") or 0),
        )
        if isinstance(prior_status.get("alerts"), list):
            for idx, item in enumerate(prior_status["alerts"], start=1):
                if isinstance(item, Mapping):
                    code = str(item.get("code") or "runner_alert")
                    msg = str(item.get("message") or "")
                    alerts_list.append(
                        {
                            "seq": int(item.get("seq", idx)),
                            "code": code,
                            "message": msg,
                            "session_name": str(item.get("session_name") or session_id),
                            "created_at": str(item.get("created_at") or ""),
                        }
                    )
                    recorded_alert_keys.add((code, msg))

        hb_interval = float(
            spec.get("worker_heartbeat_interval_seconds")
            or DEFAULT_WORKER_HEARTBEAT_INTERVAL_SECONDS
        )
        _write_running_heartbeat(
            c3_status="reconnecting" if mode == "reconnect" else "running",
            detail="detached_c3_worker_reconnecting" if mode == "reconnect" else "detached_c3_worker_running",
        )
        if hb_interval > 0:
            def _heartbeat_loop() -> None:
                while not stop_heartbeat.wait(hb_interval):
                    try:
                        _write_running_heartbeat()
                    except Exception:
                        pass

            hb_thread = threading.Thread(
                target=_heartbeat_loop,
                name="r33-c3-worker-heartbeat",
                daemon=True,
            )
            hb_thread.start()

        secrets_config_raw = spec.get("secrets_config_path")
        bucket_account = str(spec.get("bucket_keychain_account") or "").strip()
        keychain_service = str(spec.get("keychain_service") or "").strip()
        bucket_name = ""
        secrets_cfg = None
        if secrets_config_raw:
            secrets_cfg = load_poller_secrets_config(Path(secrets_config_raw))
            bucket_name = secrets_cfg.gcs_models_bucket
            bucket_names.append(bucket_name)
            extra_secret_values.append(secrets_cfg.discord_webhook_url)
            redacting_filter.register_bucket(bucket_name)
            redacting_filter.register_secret(secrets_cfg.discord_webhook_url)
        elif bucket_account and keychain_service:
            keychain_path_raw = spec.get("keychain_path")
            keychain_reader = keychain or MacOSKeychainReader(
                keychain_path=Path(keychain_path_raw) if keychain_path_raw else None
            )
            bucket_name = keychain_reader.read_secret(
                service=keychain_service,
                account=bucket_account,
            )
            bucket_names.append(bucket_name)
            redacting_filter.register_bucket(bucket_name)

        # Card #992 §3: Read Public API quota project strictly from `r33poller`'s own env or 0600 secrets file;
        # register for redaction immediately and NEVER print/write it to job_spec, status, receipt, or logs.
        quota_project = resolve_public_api_quota_project(secrets_cfg)
        if quota_project:
            extra_secret_values.append(quota_project)
            redacting_filter.register_secret(quota_project)
            if boot_backend == "public_api" and not os.environ.get("COLAB_PUBLIC_API_QUOTA_PROJECT"):
                os.environ["COLAB_PUBLIC_API_QUOTA_PROJECT"] = quota_project

        runner_mod = runner_module_loader()
        runner_config_cls = getattr(runner_mod, "RunnerConfig")
        runner_cls = getattr(runner_mod, "R33ColabRunner")
        transport_cls = getattr(runner_mod, "ColabTransport")
        heartbeat_writer_cls = getattr(runner_mod, "GcsHeartbeatWriter", None)
        runner_busy_cls = getattr(runner_mod, "RunnerBusyError", None)
        busy_exc_types: tuple[type[BaseException], ...] = (
            (runner_busy_cls,)
            if isinstance(runner_busy_cls, type) and issubclass(runner_busy_cls, BaseException)
            else ()
        )
        unconfirmed_vm_cls = getattr(runner_mod, "UnconfirmedVmError", None)
        unconfirmed_exc_types: tuple[type[BaseException], ...] = (
            (unconfirmed_vm_cls,)
            if isinstance(unconfirmed_vm_cls, type) and issubclass(unconfirmed_vm_cls, BaseException)
            else ()
        )

        extra_cfg = dict(spec.get("extra_runner_config") or {})
        extra_redact = list(extra_cfg.get("extra_secrets_to_redact") or ())
        if bucket_name and bucket_name not in extra_redact:
            extra_redact.append(bucket_name)
        for sec_val in extra_secret_values:
            if sec_val and sec_val not in extra_redact:
                extra_redact.append(sec_val)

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
            "boot_backend": boot_backend,
            "gpu_type": gpu_type,
        }
        if spec.get("boot_attempts_ledger") and "boot_attempts_ledger" not in extra_cfg:
            candidate_cfg["boot_attempts_ledger"] = Path(str(spec["boot_attempts_ledger"]))
        if max_runtime_s is not None and "public_api_max_runtime_s" not in extra_cfg:
            candidate_cfg["public_api_max_runtime_s"] = max_runtime_s
        if spec.get("public_api_session_cu_cap") is not None and "public_api_session_cu_cap" not in extra_cfg:
            candidate_cfg["public_api_session_cu_cap"] = float(spec["public_api_session_cu_cap"])
        if spec.get("card_issue_number") is not None and "public_api_watchdog_card_issue_number" not in extra_cfg:
            try:
                candidate_cfg["public_api_watchdog_card_issue_number"] = int(spec["card_issue_number"])
            except (TypeError, ValueError):
                pass
        if spec.get("board_repo") and "public_api_watchdog_board_repo" not in extra_cfg:
            candidate_cfg["public_api_watchdog_board_repo"] = str(spec["board_repo"]).strip()
        if spec.get("gh_bin") and "public_api_watchdog_gh_bin" not in extra_cfg:
            candidate_cfg["public_api_watchdog_gh_bin"] = str(spec["gh_bin"]).strip()
        if secrets_config_raw and "public_api_watchdog_secrets_config_path" not in extra_cfg:
            candidate_cfg["public_api_watchdog_secrets_config_path"] = Path(str(secrets_config_raw))
        gpu_wait_interval_s = float(spec.get("gpu_wait_poll_interval_s") or DEFAULT_GPU_WAIT_POLL_INTERVAL_S)
        gpu_wait_max_attempts = max(1, int(spec.get("gpu_wait_max_attempts") or DEFAULT_GPU_WAIT_MAX_ATTEMPTS))
        if "gpu_wait_max_attempts" not in extra_cfg:
            candidate_cfg["gpu_wait_max_attempts"] = gpu_wait_max_attempts
        if "gpu_wait_poll_interval_s" not in extra_cfg:
            candidate_cfg["gpu_wait_poll_interval_s"] = gpu_wait_interval_s
        if "l4_wait_poll_interval_s" not in extra_cfg:
            candidate_cfg["l4_wait_poll_interval_s"] = gpu_wait_interval_s
        if "l4_wait_max_seconds" not in extra_cfg:
            candidate_cfg["l4_wait_max_seconds"] = gpu_wait_interval_s * gpu_wait_max_attempts
        if bucket_name and "gcs_bucket_name" not in extra_cfg:
            candidate_cfg["gcs_bucket_name"] = bucket_name

        # S2: Resolve cohort-specific required_families / required_challengers from request hint.
        models_hint = spec.get("request_models_hint")
        resolver = getattr(runner_mod, "resolve_required_oof_models_from_request", None)
        if (
            request_kind == "oof"
            and callable(resolver)
            and isinstance(models_hint, Mapping)
            and models_hint
            and "required_families" not in extra_cfg
        ):
            req_families, req_challengers = resolver(models_hint)
            if req_families:
                candidate_cfg["required_families"] = tuple(req_families)
            if "required_challengers" not in extra_cfg:
                candidate_cfg["required_challengers"] = tuple(req_challengers)

        config = _build_filtered_runner_config(runner_config_cls, candidate_cfg)

        # F1: Exact C3 contract — GcsHeartbeatWriter(bucket, *, now_fn=None, extra_secrets=()).
        # Card #1042 E1: Allow shadow runs to disable or prefix-isolate worker GCS heartbeats.
        heartbeat_writer = None
        disable_gcs_heartbeat = bool(extra_cfg.get("disable_gcs_heartbeat", False))
        heartbeat_prefix_raw = extra_cfg.get("heartbeat_prefix")
        heartbeat_prefix = (
            str(heartbeat_prefix_raw).strip().strip("/")
            if heartbeat_prefix_raw is not None and str(heartbeat_prefix_raw).strip()
            else None
        )
        if not disable_gcs_heartbeat and bucket_name and heartbeat_writer_cls is not None:
            if gcs_bucket_loader is not None:
                gcs_bucket = gcs_bucket_loader(bucket_name)
            else:
                from google.cloud import storage  # type: ignore[import-not-found]

                gcs_bucket = storage.Client().bucket(bucket_name)
            hb_kwargs: dict[str, Any] = {"extra_secrets": tuple(extra_redact)}
            if heartbeat_prefix:
                hb_sig = inspect.signature(heartbeat_writer_cls)
                accepts_var_kw = any(
                    param.kind == inspect.Parameter.VAR_KEYWORD
                    for param in hb_sig.parameters.values()
                )
                if "path_prefix" not in hb_sig.parameters and not accepts_var_kw:
                    raise RuntimeError(
                        "shadow_heartbeat_path_prefix_unsupported:refusing_formal_heartbeat_fallback"
                    )
                hb_kwargs["path_prefix"] = heartbeat_prefix
            heartbeat_writer = heartbeat_writer_cls(
                gcs_bucket,
                **hb_kwargs,
            )

        # F1: Exact C3 contract — ColabTransport(colab_bin=..., extra_secrets_to_redact=...).
        # Card #992 §2: When `boot_backend == "cli"` (default), instantiate identically to prior behavior.
        raw_colab_bin = str(spec.get("colab_bin") or "colab").strip() or "colab"
        resolved_colab_bin = resolve_colab_bin(raw_colab_bin) or raw_colab_bin
        if transport_factory is not None:
            transport = transport_factory(transport_cls, resolved_colab_bin, tuple(extra_redact))
        else:
            transport = transport_cls(
                colab_bin=resolved_colab_bin,
                extra_secrets_to_redact=tuple(extra_redact),
            )
        if boot_backend == "public_api" and hasattr(transport, "use_public_api"):
            transport.use_public_api = True

        # F3: Forward live C3 AlertEvents into status.json.alerts while running.
        def _on_alert(event: Any) -> None:
            _record_alert(event, persist_running=True)

        runner = runner_cls(
            config=config,
            transport=transport,
            heartbeat_writer=heartbeat_writer,
            on_alert=_on_alert,
        )

        try:
            if mode == "reconnect":
                code_tar_sha256 = str(spec.get("code_tar_sha256") or "").strip()
                if not code_tar_sha256:
                    raise ValueError("c3_reconnect_code_tar_sha256_required")
                image_id_raw = spec.get("image_id")
                image_id = str(image_id_raw).strip() if image_id_raw else None
                result = runner.reconnect(
                    code_tar_sha256=code_tar_sha256,
                    image_id=image_id,
                )
            else:
                auth_grant_cls = getattr(runner_mod, "AuthGrant")
                stage_item_cls = getattr(runner_mod, "StageItem")
                grant_kwargs = dict(spec["c3_grant"])
                c3_grant = auth_grant_cls(**grant_kwargs)
                stage_items = _load_stage_items(
                    spec.get("stage_items_manifest"),
                    stage_item_cls,
                    expected_cohort_id=cohort_id,
                    expected_request_sha256=str(spec["request_sha256"]),
                    expected_run_key=run_key,
                    expected_request_path=str(spec.get("request_path") or ""),
                )
                result = runner.run(
                    auth_grant=c3_grant,
                    stage_items=stage_items,
                    session_name=session_id,
                )
        except unconfirmed_exc_types as exc:
            # Card #924 CR r2 F4: NEVER mark terminal `failed` on UnconfirmedVmError — write
            # `interrupted` so the confirmation card stays open and Wei can `resume` after clearing!
            safe_msg = redact_sensitive_text(
                str(exc),
                extra_secrets=extra_secret_values,
                bucket_names=bucket_names,
            )
            logger.warning(
                "Detached C3 worker paused on UnconfirmedVmError (mode=%s): %s",
                mode,
                safe_msg,
            )
            _write_terminal(
                status="interrupted",
                c3_status="unconfirmed_vm",
                detail=f"{type(exc).__name__}:{safe_msg}" if safe_msg else type(exc).__name__,
                cu_used=None,
            )
            return 1
        except busy_exc_types as exc:
            # F1 (CR r4): Explicit RunnerBusyError handling before generic Exception.
            # NEVER mark terminal failed in either reconnect or run mode.
            safe_msg = redact_sensitive_text(
                str(exc),
                extra_secrets=extra_secret_values,
                bucket_names=bucket_names,
            )
            logger.warning(
                "Detached C3 worker deferred on RunnerBusyError (mode=%s): %s",
                mode,
                safe_msg,
            )
            if mode == "reconnect":
                if "prior_reconnect_attempts" in spec and spec.get("prior_reconnect_attempts") is not None:
                    reconnect_attempts = max(0, int(spec["prior_reconnect_attempts"]))
                _write_terminal(
                    status="running",
                    c3_status="runner_busy",
                    detail=f"runner_busy:{safe_msg}" if safe_msg else "runner_busy",
                    cu_used=None,
                )
                return 0
            _write_terminal(
                status="interrupted",
                c3_status="runner_busy",
                detail="runner_busy_no_session_created",
                cu_used=None,
            )
            return 1

        for res_alert in getattr(result, "alerts", ()) or ():
            _record_alert(res_alert, persist_running=False)

        raw_c3_status = str(getattr(result, "status", "unknown"))
        mapped_state = map_c3_status_to_poller_state(raw_c3_status)
        cu_summary = getattr(result, "cu_summary", None)
        cu_used: float | None = None
        if isinstance(cu_summary, dict) and cu_summary.get("total_effective_cu") is not None:
            try:
                cu_used = float(cu_summary["total_effective_cu"])
            except (TypeError, ValueError):
                cu_used = None
        detail = str(getattr(result, "detail", "") or raw_c3_status)
        reported_c3_status = raw_c3_status
        if raw_c3_status.strip().lower() in {"l4_unavailable_6h", "gpu_unavailable"} and (
            gpu_type != "L4" or raw_c3_status.strip().lower() == "gpu_unavailable"
        ):
            reported_c3_status = "gpu_unavailable"
            if "gpu_unavailable" not in detail:
                detail = (
                    f"gpu_unavailable:gpu_type={gpu_type}:attempts={gpu_wait_max_attempts}"
                    f":interval_s={int(gpu_wait_interval_s)}"
                )
        _write_terminal(
            status=mapped_state,
            c3_status=reported_c3_status,
            detail=detail,
            cu_used=cu_used,
        )
        if mapped_state in {"completed", "failed"}:
            try:
                cleanup_run_stage_inputs(Path(spec["runs_root"]), run_key)
            except Exception:
                pass
        return 0 if mapped_state == "completed" else 1
    except Exception as exc:
        safe_msg = redact_sensitive_text(
            str(exc),
            extra_secrets=extra_secret_values,
            bucket_names=bucket_names,
        )
        # Card #924 CR r3 F1: Before writing terminal status, inspect `session_state.json` —
        # if ANY exception (e.g. `D9RetryReadbackViolationError`, `SessionCleanupError`, etc.)
        # left `unconfirmed_vm` recorded, ALWAYS write `interrupted` (NEVER `failed`) so the
        # confirmation card stays open and Wei can `resume` after clearing `unconfirmed_vm`!
        has_unconfirmed = _has_unconfirmed_vm_in_state(runs_root_path, run_key)
        if has_unconfirmed:
            logger.warning(
                "Detached C3 worker paused on unconfirmed_vm after %s (mode=%s): %s",
                type(exc).__name__,
                mode,
                safe_msg,
            )
            terminal_status = "interrupted"
            c3_status_val = "unconfirmed_vm"
        elif "reconnect_public_api_transient_error" in safe_msg and mode == "reconnect":
            # Network/API outage while reattaching: the VM is still running and `active_session` is kept.
            # Stay `running` so the next poll reattaches (bounded by max_reconnect_attempts).
            logger.warning("Detached C3 worker will reattach later (%s): %s", type(exc).__name__, safe_msg)
            terminal_status = "running"
            c3_status_val = "reconnect_transient_error"
        elif "reconnect_no_active_session_recorded" in safe_msg:
            logger.error("Detached C3 worker failed (%s): %s", type(exc).__name__, safe_msg)
            terminal_status = "interrupted"
            c3_status_val = "worker_exception"
        else:
            logger.error("Detached C3 worker failed (%s): %s", type(exc).__name__, safe_msg)
            terminal_status = "failed"
            c3_status_val = "worker_exception"
        _write_terminal(
            status=terminal_status,
            c3_status=c3_status_val,
            detail=f"{type(exc).__name__}:{safe_msg}",
            cu_used=None,
        )
        return 1
    finally:
        stop_heartbeat.set()
        if hb_thread is not None:
            hb_thread.join(timeout=1.0)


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
