"""Read-only deployment consistency snapshot across Cloud Run Jobs and Modal apps.

Implements SPEC §2a (board#217 OBS-DEPLOY):
  - Controller source SHA: same STOCKVISION_SOURCE_SHA source as GET /health.
  - Cloud Run application jobs: single source of truth from tools/application_job_inventory.py
    (read concurrently via ThreadPoolExecutor(max_workers=4), 8 s per-job RPC timeout).
  - Modal apps: stockvision-ml & stockvision-strategy-mining deployment_provenance read
    concurrently with jobs via asyncio.wait_for(..., timeout=25.0), reusing
    services.pipeline_runtime_preflight.validate_modal_provenance schema validation.
    Successful Modal provenance reads are cached per app for 1800 s (30 min, board#706)
    so 5-minute snapshot refreshes do not re-invoke Modal cold starts.
  - Strict sanitization: image_digest exposes ONLY the 64-hex sha256 digest (never registry
    path/project id), latest_execution.id exposes ONLY the final path segment, and error
    exposes ONLY type(exc).__name__ (never str(exc)).
  - Process-level 300 s snapshot cache (jobs) + 1800 s per-app Modal cache with
    per-event-loop lock to prevent stampedes.
"""
from __future__ import annotations

import asyncio
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import copy
import datetime as dt
import importlib.util
import inspect
import os
from pathlib import Path
import re
import time
from typing import Any, Callable
import weakref

from services.pipeline_runtime_preflight import validate_modal_provenance

CACHE_TTL_SECONDS = 300.0
MODAL_CACHE_TTL_SECONDS = 1800.0
JOB_READ_TIMEOUT_SECONDS = 8.0
JOB_BATCH_DEADLINE_SECONDS = 20.0
JOB_MAX_WORKERS = 4
MODAL_PROVENANCE_TIMEOUT_SECONDS = 25.0
MODAL_APPS: tuple[str, ...] = (
    "stockvision-ml",
    "stockvision-strategy-mining",
)

_SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
_DIGEST64_RE = re.compile(r"(?:@sha256:|\bsha256:)([0-9a-fA-F]{64})\b")
_SHORT_EXEC_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_SAFE_STATUS_RE = re.compile(r"^[A-Z0-9_]+$")

_CACHE_ENTRY: tuple[dt.datetime, dict[str, Any]] | None = None
_MODAL_APP_CACHE: dict[str, tuple[dt.datetime, dict[str, Any]]] = {}
_LOOP_LOCKS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = weakref.WeakKeyDictionary()
_INVENTORY_MODULE: Any = None


def clear_cache() -> None:
    """Clear the process-level snapshot and Modal provenance caches (for tests)."""
    global _CACHE_ENTRY
    _CACHE_ENTRY = None
    _MODAL_APP_CACHE.clear()


def _get_loop_lock() -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    lock = _LOOP_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _LOOP_LOCKS[loop] = lock
    return lock


def _load_application_jobs() -> tuple[str, ...]:
    """Load the single-source job list from tools/application_job_inventory.py."""
    global _INVENTORY_MODULE
    if _INVENTORY_MODULE is None:
        here = Path(__file__).resolve()
        candidates = (
            here.parents[1] / "tools" / "application_job_inventory.py",  # container: /app/tools/...
            here.parents[2] / "tools" / "application_job_inventory.py",  # repo: <root>/tools/...
        )
        inv_path = next((p for p in candidates if p.is_file()), None)
        if inv_path is None:
            raise FileNotFoundError("tools/application_job_inventory.py not found")
        spec = importlib.util.spec_from_file_location("stockvision_application_job_inventory", inv_path)
        if spec is None or spec.loader is None:
            raise ImportError("Unable to load tools/application_job_inventory.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _INVENTORY_MODULE = mod
    return tuple(_INVENTORY_MODULE.application_jobs())


def _clean_sha40(raw: Any) -> str | None:
    if raw is None:
        return None
    val = str(raw).strip().lower()
    return val if _SHA40_RE.fullmatch(val) else None


def _extract_image_digest(image: Any) -> str | None:
    """Return ONLY the 64 lowercase hex characters after sha256:, never registry/project path."""
    if not image:
        return None
    m = _DIGEST64_RE.search(str(image))
    return m.group(1).lower() if m else None


def _format_utc_iso(ts: Any) -> str | None:
    if ts is None:
        return None
    if hasattr(ts, "ToDatetime"):
        try:
            ts = ts.ToDatetime()
        except Exception:
            return None
    if isinstance(ts, dt.datetime):
        aware = ts.replace(tzinfo=dt.timezone.utc) if ts.tzinfo is None else ts.astimezone(dt.timezone.utc)
        return aware.replace(microsecond=0).isoformat().replace("+00:00", "Z")
    if isinstance(ts, str):
        s = ts.strip()
        if not s:
            return None
        try:
            iso = s[:-1] + "+00:00" if s.endswith("Z") else s
            parsed = dt.datetime.fromisoformat(iso)
            aware = parsed.replace(tzinfo=dt.timezone.utc) if parsed.tzinfo is None else parsed.astimezone(dt.timezone.utc)
            return aware.replace(microsecond=0).isoformat().replace("+00:00", "Z")
        except ValueError:
            return None
    return None


def _extract_short_execution_id(resource_name: Any) -> str | None:
    if not resource_name:
        return None
    short = str(resource_name).strip().rsplit("/", 1)[-1]
    if not short or not _SHORT_EXEC_ID_RE.fullmatch(short):
        return None
    lowered = short.lower()
    if "projects" in lowered or ".pkg.dev" in lowered or "@" in lowered or "serviceaccount" in lowered:
        return None
    return short


def _format_completion_status(status: Any) -> str | None:
    if status is None:
        return None
    name: str | None = None
    if hasattr(status, "name"):
        name = str(status.name)
    elif isinstance(status, int):
        try:
            from google.cloud import run_v2

            name = run_v2.ExecutionReference.CompletionStatus(status).name
        except Exception:
            return None
    elif isinstance(status, str):
        name = status.strip()
    if not name or name == "COMPLETION_STATUS_UNSPECIFIED":
        return None
    return name if _SAFE_STATUS_RE.fullmatch(name) else None


def _safe_error_name(exc: BaseException) -> str:
    """Return ONLY the exception class name (never str(exc), which may contain project ids)."""
    return type(exc).__name__


def _unreadable_job(name: str, error_name: str) -> dict[str, Any]:
    return {
        "name": name,
        "source_sha_env": None,
        "source_sha_label": None,
        "image_digest": None,
        "generation": None,
        "updated_at": None,
        "latest_execution": None,
        "read": "unreadable",
        "error": error_name,
    }


def _parse_job_record(name: str, job: Any) -> dict[str, Any]:
    containers = getattr(getattr(getattr(job, "template", None), "template", None), "containers", None) or []
    if len(containers) != 1:
        return _unreadable_job(name, "InvalidContainerContract")
    container = containers[0]
    env_items = getattr(container, "env", None) or []
    sha_envs = [
        getattr(item, "value", None)
        for item in env_items
        if getattr(item, "name", None) == "STOCKVISION_SOURCE_SHA"
    ]
    source_sha_env = _clean_sha40(sha_envs[0]) if len(sha_envs) == 1 else None

    labels = getattr(job, "labels", None) or {}
    source_sha_label = _clean_sha40(labels.get("stockvision-source-sha") if hasattr(labels, "get") else None)
    image_digest = _extract_image_digest(getattr(container, "image", None))

    gen_raw = getattr(job, "generation", None)
    generation = int(gen_raw) if gen_raw is not None else None
    updated_at = _format_utc_iso(getattr(job, "update_time", None))

    latest_execution: dict[str, Any] | None = None
    lce = getattr(job, "latest_created_execution", None)
    lce_name = getattr(lce, "name", None) if lce is not None else None
    short_id = _extract_short_execution_id(lce_name)
    if short_id:
        latest_execution = {
            "id": short_id,
            "created_at": _format_utc_iso(getattr(lce, "create_time", None)),
            "completed_at": _format_utc_iso(getattr(lce, "completion_time", None)),
            "status": _format_completion_status(getattr(lce, "completion_status", None)),
        }

    return {
        "name": name,
        "source_sha_env": source_sha_env,
        "source_sha_label": source_sha_label,
        "image_digest": image_digest,
        "generation": generation,
        "updated_at": updated_at,
        "latest_execution": latest_execution,
        "read": "ok",
        "error": None,
    }


def _default_jobs_client() -> Any:
    from google.cloud import run_v2

    return run_v2.JobsClient()


def _make_get_job_request(resource_name: str) -> Any:
    try:
        from google.cloud import run_v2

        return run_v2.GetJobRequest(name=resource_name)
    except Exception:
        return {"name": resource_name}


def _read_all_jobs(
    job_names: tuple[str, ...],
    *,
    jobs_client: Any = None,
    project_id: str | None = None,
    region: str | None = None,
    per_job_timeout: float = JOB_READ_TIMEOUT_SECONDS,
    batch_deadline: float = JOB_BATCH_DEADLINE_SECONDS,
) -> list[dict[str, Any]]:
    eff_project = (project_id if project_id is not None else os.environ.get("GCP_PROJECT_ID", "")).strip()
    eff_region = (region if region is not None else os.environ.get("GCP_REGION", "")).strip()
    if jobs_client is None and (not eff_project or not eff_region):
        return [_unreadable_job(name, "MissingGcpConfig") for name in job_names]

    try:
        client = jobs_client if jobs_client is not None else _default_jobs_client()
    except Exception as exc:
        err = _safe_error_name(exc)
        return [_unreadable_job(name, err) for name in job_names]

    proj = eff_project or "unconfigured-project"
    reg = eff_region or "unconfigured-region"

    def _fetch_one(job_name: str) -> dict[str, Any]:
        resource_name = f"projects/{proj}/locations/{reg}/jobs/{job_name}"
        try:
            req = _make_get_job_request(resource_name)
            job = client.get_job(request=req, timeout=per_job_timeout, retry=None)
            return _parse_job_record(job_name, job)
        except Exception as exc:
            return _unreadable_job(job_name, _safe_error_name(exc))

    results: dict[str, dict[str, Any]] = {}
    pool = ThreadPoolExecutor(max_workers=JOB_MAX_WORKERS)
    try:
        future_to_name = {pool.submit(_fetch_one, name): name for name in job_names}
        pending = set(future_to_name.keys())
        deadline_mono = time.monotonic() + batch_deadline
        while pending:
            remaining = deadline_mono - time.monotonic()
            if remaining <= 0:
                break
            done, pending = wait(pending, timeout=remaining, return_when=FIRST_COMPLETED)
            for fut in done:
                jname = future_to_name[fut]
                try:
                    results[jname] = fut.result()
                except Exception as exc:
                    results[jname] = _unreadable_job(jname, _safe_error_name(exc))
        for fut in pending:
            jname = future_to_name[fut]
            fut.cancel()
            results[jname] = _unreadable_job(jname, "TimeoutError")
    finally:
        # Never block past the batch deadline on a stuck RPC thread.
        pool.shutdown(wait=False, cancel_futures=True)

    return [results[name] for name in job_names]


async def _default_modal_reader(app_name: str) -> dict[str, Any]:
    import modal

    fn = modal.Function.from_name(app_name, "deployment_provenance")
    return await fn.remote.aio()


async def _read_modal_app(
    app_name: str,
    *,
    modal_reader: Callable[[str], Any] | None = None,
    timeout: float = MODAL_PROVENANCE_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    reader = modal_reader if modal_reader is not None else _default_modal_reader

    async def _invoke() -> Any:
        out = reader(app_name)
        if inspect.isawaitable(out):
            return await out
        return out

    try:
        value = await asyncio.wait_for(_invoke(), timeout=timeout)
        if not isinstance(value, dict):
            raise ValueError("modal_provenance_not_dict")
        raw_sha = str(value.get("source_sha", "")).strip().lower()
        # Reuse pipeline_runtime_preflight.validate_modal_provenance for schema_version & 40-hex checks.
        validate_modal_provenance(value, raw_sha)
        source_sha = _clean_sha40(value.get("source_sha"))
        tree_sha = _clean_sha40(value.get("tree_sha"))
        if source_sha is None:
            raise ValueError("modal_source_sha_invalid")
        return {
            "app": app_name,
            "source_sha": source_sha,
            "tree_sha": tree_sha,
            "read": "ok",
            "error": None,
        }
    except Exception as exc:
        return {
            "app": app_name,
            "source_sha": None,
            "tree_sha": None,
            "read": "unreadable",
            "error": _safe_error_name(exc),
        }


def _compute_aligned(
    controller_sha: str | None,
    jobs: list[dict[str, Any]],
    modal_entries: list[dict[str, Any]],
) -> bool | None:
    if controller_sha is None:
        return None
    if not jobs or any(j.get("read") != "ok" for j in jobs):
        return None
    if any(m.get("read") != "ok" for m in modal_entries):
        return None

    digests = {j.get("image_digest") for j in jobs}
    if None in digests or len(digests) != 1:
        return False

    for j in jobs:
        if j.get("source_sha_env") != controller_sha or j.get("source_sha_label") != controller_sha:
            return False

    for m in modal_entries:
        if m.get("source_sha") != controller_sha:
            return False

    return True


def _normalize_now(now: dt.datetime | None) -> dt.datetime:
    if now is None:
        return dt.datetime.now(dt.timezone.utc)
    if now.tzinfo is None:
        return now.replace(tzinfo=dt.timezone.utc)
    return now.astimezone(dt.timezone.utc)


async def async_snapshot(
    now: dt.datetime | None = None,
    *,
    force_refresh: bool = False,
    jobs_client: Any = None,
    modal_reader: Callable[[str], Any] | None = None,
    project_id: str | None = None,
    region: str | None = None,
    controller_sha: str | None = None,
    per_job_timeout: float = JOB_READ_TIMEOUT_SECONDS,
    job_batch_deadline: float = JOB_BATCH_DEADLINE_SECONDS,
    modal_timeout: float = MODAL_PROVENANCE_TIMEOUT_SECONDS,
    modal_cache_ttl: float = MODAL_CACHE_TTL_SECONDS,
) -> dict[str, Any]:
    """Return cached (300 s jobs / 1800 s Modal TTL) or freshly read consistency snapshot."""
    global _CACHE_ENTRY

    current_now = _normalize_now(now)
    if not force_refresh and _CACHE_ENTRY is not None:
        cached_at, cached_payload = _CACHE_ENTRY
        elapsed = (current_now - cached_at).total_seconds()
        if 0.0 <= elapsed < CACHE_TTL_SECONDS:
            return copy.deepcopy(cached_payload)

    async with _get_loop_lock():
        if not force_refresh and _CACHE_ENTRY is not None:
            cached_at, cached_payload = _CACHE_ENTRY
            elapsed = (current_now - cached_at).total_seconds()
            if 0.0 <= elapsed < CACHE_TTL_SECONDS:
                return copy.deepcopy(cached_payload)

        job_names = _load_application_jobs()
        raw_ctrl_sha = controller_sha if controller_sha is not None else os.environ.get("STOCKVISION_SOURCE_SHA", "")
        ctrl_sha = _clean_sha40(raw_ctrl_sha)

        jobs_task = asyncio.to_thread(
            _read_all_jobs,
            job_names,
            jobs_client=jobs_client,
            project_id=project_id,
            region=region,
            per_job_timeout=per_job_timeout,
            batch_deadline=job_batch_deadline,
        )

        cached_modal_by_app: dict[str, dict[str, Any]] = {}
        apps_to_fetch: list[str] = []
        for app_name in MODAL_APPS:
            cached_modal = None if force_refresh else _MODAL_APP_CACHE.get(app_name)
            if cached_modal is not None:
                m_cached_at, m_entry = cached_modal
                m_elapsed = (current_now - m_cached_at).total_seconds()
                if (
                    0.0 <= m_elapsed < modal_cache_ttl
                    and ctrl_sha is not None
                    and m_entry.get("source_sha") == ctrl_sha
                ):
                    cached_modal_by_app[app_name] = copy.deepcopy(m_entry)
                    continue
            apps_to_fetch.append(app_name)

        modal_tasks = [
            _read_modal_app(app_name, modal_reader=modal_reader, timeout=modal_timeout)
            for app_name in apps_to_fetch
        ]
        gathered = await asyncio.gather(jobs_task, *modal_tasks)
        jobs_list: list[dict[str, Any]] = gathered[0]
        read_at_iso = _format_utc_iso(current_now)
        fetched_modal_by_app: dict[str, dict[str, Any]] = {}
        for app_name, entry in zip(apps_to_fetch, gathered[1:]):
            entry_with_ts = dict(entry)
            entry_with_ts["read_at"] = read_at_iso
            fetched_modal_by_app[app_name] = entry_with_ts
            # Only cache Modal provenance for 30 m when aligned with controller SHA (PR #668 CR F1):
            # prevents pinning a transient pre-rollout strategy-mining SHA for 30 m after cutover.
            if (
                entry_with_ts.get("read") == "ok"
                and ctrl_sha is not None
                and entry_with_ts.get("source_sha") == ctrl_sha
            ):
                _MODAL_APP_CACHE[app_name] = (current_now, copy.deepcopy(entry_with_ts))

        modal_list: list[dict[str, Any]] = [
            cached_modal_by_app[app_name] if app_name in cached_modal_by_app else fetched_modal_by_app[app_name]
            for app_name in MODAL_APPS
        ]

        payload: dict[str, Any] = {
            "read_at": read_at_iso,
            "controller": {"source_sha": ctrl_sha},
            "jobs": jobs_list,
            "modal": modal_list,
            "aligned": _compute_aligned(ctrl_sha, jobs_list, modal_list),
        }
        _CACHE_ENTRY = (current_now, payload)
        return copy.deepcopy(payload)


def snapshot(now: dt.datetime | None = None, **kwargs: Any) -> dict[str, Any]:
    """Synchronous convenience wrapper around async_snapshot(now, ...)."""
    return asyncio.run(async_snapshot(now=now, **kwargs))
