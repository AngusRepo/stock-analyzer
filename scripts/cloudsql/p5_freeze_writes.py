#!/usr/bin/env python3
"""Card #958 (P5, Tool 1): Full Write Freeze, Retention Pause, In-Flight Drain & State-Preserving Restore.

SPEC & Claude SA Decisions:
  - SA #3 (Full write freeze): Check & pause/drain ALL write classes:
      1. GCP Cloud Scheduler write jobs + 10 active retention jobs (only pausing currently-ENABLED jobs!)
      2. In-flight Cloud Run Jobs executions
      3. Cloudflare Queues backlog
      4. Modal callbacks / active runs
      5. Worker HTTP / Admin write APIs freeze gate
      6. Learning mirror / hook quiescence check
    Fail closed: if ANY writer/in-flight status is unreadable, missing, or unknown ->
    assume still writing (`WriteFreezeProbeUnknownError`) and ABORT!
  - SA #9 / CR #17 / CR #18: Save original scheduler job states BEFORE pausing;
    skip already-paused jobs (e.g. `pg-mirror-catchup`); write `FREEZE_INCOMPLETE` receipt
    on mid-way pause failure; restore ONLY originally-ENABLED jobs (never enabling dormant
    or originally-paused jobs, and keeping `r2-retention-sweep` & `orphan-reachability-gc`
    PAUSED until no-rollback) with live readback verification before `2027-01-10 20:00 TW`!
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402

try:
    import psycopg
except ImportError:  # pragma: no cover - offline CI without psycopg
    psycopg = None  # type: ignore[assignment]

SCHEMA_VERSION = "stockvision-p5-freeze-receipt-v1"
UNFREEZE_SCHEMA_VERSION = "stockvision-p5-unfreeze-receipt-v1"
PROD_WRITE_FREEZE_PROPAGATION_WAIT_SEC = 120.0
# SPEC §8.5 (12/28): Wait up to 15 minutes (900s) for in-flight work to finish + 60 consecutive seconds with 0 new writes.
EMERGENCY_ROLLBACK_QUEUE_DRAIN_TIMEOUT_SEC = 900.0
PROD_QUIET_WRITES_WINDOW_SEC = 60.0
# Each prod poll makes gcloud and Cloudflare calls; polling without a pause runs into the API rate limit, and a
# refused read stops the freeze.
PROD_DRAIN_POLL_INTERVAL_SEC = 10.0
# Cloudflare answers Python's default User-Agent with 403 (error 1010) in front of the Workers.
HTTP_USER_AGENT = "stockvision-m1c-tool/1.0"
# SA #6 (12/28): Non-DB Cloud Run Jobs exempt from DB_ROUTING_STRICT=true. Every entry MUST carry a non-empty reason.
CLOUD_RUN_STRICT_EXEMPT_JOBS: dict[str, str] = {}
ACTIVE_WORK_PROBES: tuple[str, ...] = (
    "cloud_run_jobs",
    "worker_running_tickets",
    "admin_apis",
)
REQUIRED_WRITER_PROBES: tuple[str, ...] = (
    "cloud_run_jobs",
    "cloudflare_queues",
    "worker_running_tickets",
    "admin_apis",
)


class FreezeDrainTimeoutError(RuntimeError):
    """Raised fail-closed if in-flight batches do not drain within the deadline."""


class WriteFreezeProbeUnknownError(RuntimeError):
    """Raised fail-closed (SA #3) when ANY writer/in-flight status is unknown/unreadable."""


class FreezeIncompleteError(RuntimeError):
    """Raised when pausing schedulers fails mid-way after writing a partial receipt."""


class UnfreezeError(RuntimeError):
    """Raised fail-closed when scheduler restore or readback fails."""


class UnfreezeDeadlineMissedError(UnfreezeError):
    """Raised fail-closed (CR #22) when scheduler restore finishes past the restore deadline."""


def _default_local_scheduler_state(
    scheduler_jobs: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    targets = common.classify_freeze_targets(scheduler_jobs)
    jobs_state: dict[str, str] = {}
    for j in targets["active_retention_jobs_10"]:
        jobs_state[j] = "ENABLED"
    for j in targets["write_schedulers"]:
        # Respect explicit paused/disabled annotations in manifest if present.
        jobs_state[j] = "ENABLED"
    for j in targets["dormant_retention_jobs_8"]:
        jobs_state[j] = "PAUSED"
    for j in targets["readonly_monitor_jobs"]:
        jobs_state[j] = "ENABLED"
    return {
        "jobs": jobs_state,
        "in_flight_batches": 0,
        "writer_probes": {k: 0 for k in REQUIRED_WRITER_PROBES},
        "admin_write_freeze": False,
        "pg_retention_enabled": False,
        "updated_at": common.utc_now_iso(),
    }


def load_or_init_local_scheduler_state(
    state_file: Path,
    scheduler_jobs: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    if state_file.exists():
        return json.loads(state_file.read_text(encoding="utf-8"))
    state = _default_local_scheduler_state(scheduler_jobs)
    common.atomic_write_json(state_file, state)
    return state


def list_scheduler_states_gcloud(*, location: str = "asia-east1") -> dict[str, str]:
    """Query live Cloud Scheduler job states (`ENABLED` / `PAUSED` / etc.) via gcloud."""
    res = subprocess.run(
        [
            "gcloud",
            "scheduler",
            "jobs",
            "list",
            f"--location={location}",
            "--format=json",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if res.returncode != 0:
        err = common.sanitize_text(res.stderr or res.stdout)
        raise WriteFreezeProbeUnknownError(f"gcloud_scheduler_list_failed:{err[:200]}")
    try:
        items = json.loads(res.stdout or "[]")
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(f"gcloud_scheduler_list_invalid_json:{type(exc).__name__}") from exc
    if not isinstance(items, list):
        raise WriteFreezeProbeUnknownError("gcloud_scheduler_list_not_a_list")
    out: dict[str, str] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        raw_name = str(item.get("name") or "").strip()
        jid = raw_name.rsplit("/", 1)[-1] if "/" in raw_name else raw_name
        state = str(item.get("state") or "UNKNOWN").strip().upper()
        if jid:
            out[jid] = state
    return out


def pause_job_gcloud(job_id: str, *, location: str = "asia-east1") -> None:
    res = subprocess.run(
        [
            "gcloud",
            "scheduler",
            "jobs",
            "pause",
            job_id,
            f"--location={location}",
            "--quiet",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if res.returncode != 0:
        err = common.sanitize_text(res.stderr or res.stdout)
        raise RuntimeError(f"gcloud_pause_failed:{job_id}:{err[:200]}")


def resume_job_gcloud(job_id: str, *, location: str = "asia-east1") -> None:
    res = subprocess.run(
        [
            "gcloud",
            "scheduler",
            "jobs",
            "resume",
            job_id,
            f"--location={location}",
            "--quiet",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if res.returncode != 0:
        err = common.sanitize_text(res.stderr or res.stdout)
        raise RuntimeError(f"gcloud_resume_failed:{job_id}:{err[:200]}")


def probe_cloud_run_inflight_gcloud(*, region: str = "asia-east1") -> int:
    """Count running/active Cloud Run Job executions; fail closed on any error."""
    res = subprocess.run(
        [
            "gcloud",
            "run",
            "jobs",
            "executions",
            "list",
            f"--region={region}",
            "--format=json",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if res.returncode != 0:
        err = common.sanitize_text(res.stderr or res.stdout)
        raise WriteFreezeProbeUnknownError(f"cloud_run_executions_probe_failed:{err[:180]}")
    try:
        items = json.loads(res.stdout or "[]")
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(f"cloud_run_executions_invalid_json:{type(exc).__name__}") from exc
    if not isinstance(items, list):
        raise WriteFreezeProbeUnknownError("cloud_run_executions_not_a_list")
    active = 0
    for ex in items:
        if not isinstance(ex, dict):
            continue
        status = ex.get("status") or {}
        if int(status.get("runningCount") or 0) > 0:
            active += 1
            continue
        if not status.get("completionTime"):
            conds = status.get("conditions") or []
            completed = any(
                c.get("type") == "Completed" and c.get("status") in ("True", "False")
                for c in conds
                if isinstance(c, dict)
            )
            if not completed:
                active += 1
    return active


def probe_cloudflare_queues_rest(
    *,
    account_id: str | None = None,
    api_token: str | None = None,
    opener: Callable[..., Any] | None = None,
) -> int:
    """Query Cloudflare Queues backlog via REST API; fail closed if unreachable/unconfigured."""
    acct = (account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
    tok = (api_token or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
    if not acct or not tok:
        raise WriteFreezeProbeUnknownError(
            "cloudflare_queues_probe_unconfigured: missing CLOUDFLARE_ACCOUNT_ID or CLOUDFLARE_API_TOKEN"
        )
    url = f"https://api.cloudflare.com/client/v4/accounts/{acct}/queues"
    req = urllib.request.Request(
        url,
        method="GET",
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
    )
    fn = opener or urllib.request.urlopen
    try:
        with fn(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(
            f"cloudflare_queues_probe_failed:{common.sanitize_text(str(exc), (tok, acct))[:160]}"
        ) from exc
    if not isinstance(payload, dict) or payload.get("success") is not True:
        raise WriteFreezeProbeUnknownError("cloudflare_queues_probe_unsuccessful")
    queues = payload.get("result")
    if not isinstance(queues, list):
        raise WriteFreezeProbeUnknownError("cloudflare_queues_probe_invalid_result")
    # The list endpoint has no backlog field; the count only exists on /queues/{id}/metrics.
    # Queues without a consumer (dead-letter queues) cannot write anything.
    pending = 0
    for q in queues:
        if not isinstance(q, dict) or not q.get("queue_id"):
            raise WriteFreezeProbeUnknownError("cloudflare_queues_probe_invalid_result")
        if q.get("consumers_total_count") == 0:
            continue
        name = str(q.get("queue_name"))
        m_req = urllib.request.Request(
            f"{url}/{q['queue_id']}/metrics", method="GET", headers={"Authorization": f"Bearer {tok}"}
        )
        try:
            with fn(m_req, timeout=30) as resp:
                metrics = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            raise WriteFreezeProbeUnknownError(
                f"cloudflare_queue_metrics_failed:{name}:{common.sanitize_text(str(exc), (tok, acct))[:160]}"
            ) from exc
        result = metrics.get("result") if isinstance(metrics, dict) and metrics.get("success") is True else None
        val = result.get("backlog_count") if isinstance(result, dict) else None
        if isinstance(val, bool) or not isinstance(val, (int, float)) or val < 0:
            raise WriteFreezeProbeUnknownError(f"cloudflare_queue_unknown_backlog:{name}")
        pending += int(val)
    return pending


def probe_http_inflight_endpoint(
    *,
    probe_name: str,
    url: str | None,
    bearer_token: str | None = None,
    opener: Callable[..., Any] | None = None,
    require_active_count_only: bool = False,
    expected_freeze_version: str | None = None,
    auth_header: str = "Authorization",
) -> int:
    """Query a status endpoint (Modal active calls / Worker & Controller freeze status); fail closed on unknown.

    SPEC §8.2 #1-#3:
      - Modal (`require_active_count_only=True`): checks active calls == 0 (`active_calls` / `active_count` /
        `in_flight`), fail-closed if unreadable or missing.
      - Worker / Controller service status: checks that the service reports frozen status (`frozen` /
        `write_freeze_active` is True, and optional `version` matches) and zero active writes if reported.
    """
    clean_url = str(url or "").strip()
    if not clean_url:
        raise WriteFreezeProbeUnknownError(f"{probe_name}_probe_unconfigured: status URL missing")
    headers = {"Accept": "application/json", "User-Agent": HTTP_USER_AGENT}
    if bearer_token:
        headers[auth_header] = f"Bearer {bearer_token}" if auth_header == "Authorization" else bearer_token
    req = urllib.request.Request(clean_url, method="GET", headers=headers)
    fn = opener or urllib.request.urlopen
    try:
        with fn(req, timeout=30) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(
            f"{probe_name}_probe_failed:{common.sanitize_text(str(exc), (bearer_token or '',))[:160]}"
        ) from exc
    if not isinstance(body, dict):
        raise WriteFreezeProbeUnknownError(f"{probe_name}_probe_invalid_json")
    if body.get("status") == "unknown" or body.get("unknown") is True:
        raise WriteFreezeProbeUnknownError(f"{probe_name}_status_unknown")

    if require_active_count_only:
        if "active_calls" in body:
            val = body["active_calls"]
        elif "active_count" in body:
            val = body["active_count"]
        elif "in_flight" in body:
            val = body["in_flight"]
        else:
            raise WriteFreezeProbeUnknownError(f"{probe_name}_missing_active_calls_field")
        if not isinstance(val, int) or isinstance(val, bool) or val < 0:
            raise WriteFreezeProbeUnknownError(f"{probe_name}_invalid_count:{val!r}")
        return val

    # Service write-freeze status check (§8.2 #1-#2)
    frozen_field_present = "write_freeze_active" in body or "frozen" in body
    if frozen_field_present:
        is_frozen = body.get("write_freeze_active") is True or body.get("frozen") is True
        if not is_frozen:
            raise WriteFreezeProbeUnknownError(f"{probe_name}_write_freeze_not_active")
        # PR #988 keeps reporting "frozen" while its KV reads fail; that is a guess, not a readback.
        state = body.get("write_freeze")
        if isinstance(state, dict) and state.get("kv_error"):
            raise WriteFreezeProbeUnknownError(f"{probe_name}_write_freeze_kv_error")
        if expected_freeze_version:
            # Top-level `version` is the service's own release. The flag this service saw is `write_freeze.raw_value`.
            flag = body.get("write_freeze")
            try:
                seen = json.loads(flag["raw_value"])["version"] if isinstance(flag, dict) else body.get("version")
            except (KeyError, TypeError, ValueError):
                seen = None
            if seen != expected_freeze_version:
                raise WriteFreezeProbeUnknownError(
                    f"{probe_name}_write_freeze_version_mismatch:expected={expected_freeze_version}:got={seen!r}"
                )
        if "active_count" in body:
            val = body["active_count"]
        elif "in_flight" in body:
            val = body["in_flight"]
        else:
            val = 0
    elif "active_count" in body:
        val = body["active_count"]
    elif "in_flight" in body:
        val = body["in_flight"]
    else:
        raise WriteFreezeProbeUnknownError(f"{probe_name}_missing_count_field")
    if not isinstance(val, int) or isinstance(val, bool) or val < 0:
        raise WriteFreezeProbeUnknownError(f"{probe_name}_invalid_count:{val!r}")
    return val


def probe_services_write_freeze_status(
    *,
    service_urls: Mapping[str, str | None],
    bearer_token: str | None = None,
    opener: Callable[..., Any] | None = None,
    expected_freeze_version: str | None = None,
    service_auth: Mapping[str, tuple[str, str | None]] | None = None,
) -> int:
    """SPEC §8.2 #2: every service (Worker, Controller, execution gateway) must report write-freeze active."""
    if not service_urls:
        raise WriteFreezeProbeUnknownError("admin_apis_probe_unconfigured: no service freeze status URLs")
    total = 0
    for svc_name, svc_url in sorted(service_urls.items()):
        auth_header, token = (service_auth or {}).get(svc_name, ("Authorization", bearer_token))
        total += probe_http_inflight_endpoint(
            probe_name=svc_name,
            url=svc_url,
            bearer_token=token,
            auth_header=auth_header,
            opener=opener,
            require_active_count_only=False,
            expected_freeze_version=expected_freeze_version,
        )
    return total


def probe_worker_pg_ready(*, probe_name: str, url: str | None, headers: Mapping[str, str], opener: Callable[..., Any] | None = None) -> None:
    """SPEC 8.3 #2: a Worker without strict or Hyperdrive would keep writing the old D1 after the flip.

    The Worker must answer `"pg_routing": {"strict": true, "hyperdrive_bound": true}` (its own `DB_ROUTING_STRICT`
    and its own binding). A missing field, any other value or a failed request stops the switch.
    """
    if not str(url or "").strip():
        raise WriteFreezeProbeUnknownError(f"{probe_name}_pg_ready_unconfigured: status URL missing")
    req = urllib.request.Request(str(url).strip(), method="GET", headers={"Accept": "application/json", "User-Agent": HTTP_USER_AGENT, **headers})
    try:
        with (opener or urllib.request.urlopen)(req, timeout=30) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(
            f"{probe_name}_pg_ready_failed:{common.sanitize_text(str(exc), headers.values())[:160]}"
        ) from exc
    state = body.get("pg_routing") if isinstance(body, dict) else None
    for field in ("strict", "hyperdrive_bound"):
        if not isinstance(state, dict) or state.get(field) is not True:
            raise WriteFreezeProbeUnknownError(f"{probe_name}_pg_ready_not_true:{field}")


def build_prod_worker_pg_ready_check(
    *,
    worker_health_url: str | None,
    monitoring_status_url: str | None,
    opener: Callable[..., Any] | None = None,
    cloud_run_check: Callable[[], None] | None = None,
) -> Callable[[], None]:
    """Both Workers (main `/api/health`, monitoring `/v1/cicd/status` behind Cloudflare Access), then Cloud Run."""
    env = os.environ.get

    def check() -> None:
        probe_worker_pg_ready(
            probe_name="main_worker",
            url=worker_health_url or env("STOCKVISION_WORKER_HEALTH_URL"),  # public route: no token is sent
            headers={},
            opener=opener,
        )
        probe_worker_pg_ready(
            probe_name="monitoring_worker",
            url=monitoring_status_url or env("STOCKVISION_MONITORING_STATUS_URL"),
            headers={
                "CF-Access-Client-Id": env("STOCKVISION_MONITORING_ACCESS_CLIENT_ID", ""),
                "CF-Access-Client-Secret": env("STOCKVISION_MONITORING_ACCESS_CLIENT_SECRET", ""),
            },
            opener=opener,
        )
        if cloud_run_check is not None:
            cloud_run_check()

    return check


def read_cloud_run_env_ro(
    *,
    names: Sequence[str],
    service_name: str = "ml-controller",
    region: str = "asia-east1",
    cmd_runner: Callable[[Sequence[str]], tuple[int, str, str]] | None = None,
) -> dict[str, dict[str, str | None]]:
    """Read-only: the values of `names` (only those) on the controller service and on every Cloud Run Job."""
    from p5_infra_prereqs_probe import _run_ro_command

    run = cmd_runner or _run_ro_command

    def _doc(cmd: list[str], kind: type) -> Any:
        rc, out, err = run(cmd)
        try:
            doc = json.loads(out) if rc == 0 else None
        except ValueError:
            doc = None
        if not isinstance(doc, kind) or not doc:
            raise WriteFreezeProbeUnknownError(f"cloud_run_env_unreadable:{common.sanitize_text(err)[:160]}")
        return doc

    def _env(pod_spec: Any) -> dict[str, str | None]:
        containers = (pod_spec or {}).get("containers") if isinstance(pod_spec, dict) else None
        if not containers:
            raise WriteFreezeProbeUnknownError("cloud_run_env_unreadable:no_containers")
        found: dict[str, str | None] = dict.fromkeys(names)
        for cont in containers:
            for entry in cont.get("env") or []:
                if entry.get("name") in found:
                    found[entry["name"]] = str(entry.get("value", "<secret-ref>"))
        return found

    svc = _doc(["gcloud", "run", "services", "describe", service_name, f"--region={region}", "--format=json"], dict)
    jobs = _doc(["gcloud", "run", "jobs", "list", f"--region={region}", "--format=json"], list)
    out = {f"service:{service_name}": _env(((svc.get("spec") or {}).get("template") or {}).get("spec"))}
    for job in jobs:
        execution = (((job.get("spec") or {}).get("template") or {}).get("spec") or {}).get("template") or {}
        out[f"job:{(job.get('metadata') or {}).get('name')}"] = _env(execution.get("spec"))
    return out


def _validate_strict_exempt_jobs(exempt_jobs: Mapping[str, str] | None) -> dict[str, str]:
    merged: dict[str, str] = dict(CLOUD_RUN_STRICT_EXEMPT_JOBS)
    if exempt_jobs is not None:
        if not isinstance(exempt_jobs, Mapping):
            raise WriteFreezeProbeUnknownError("cloud_run_strict_exempt_invalid_type")
        merged.update(dict(exempt_jobs))
    validated: dict[str, str] = {}
    for raw_name, raw_reason in merged.items():
        name = str(raw_name or "").strip()
        if not name or name.startswith("service:"):
            raise WriteFreezeProbeUnknownError(f"cloud_run_strict_exempt_invalid_job:{name!r}")
        if not isinstance(raw_reason, str) or not raw_reason.strip():
            raise WriteFreezeProbeUnknownError(f"cloud_run_strict_exempt_missing_reason:{name}")
        validated[name] = raw_reason.strip()
    return validated


def assert_cloud_run_strict(*, exempt_jobs: Mapping[str, str] | None = None, **kw: Any) -> None:
    """Card #958 (SA #6): the controller and every non-exempt Job must run with `DB_ROUTING_STRICT=true`."""
    exempt = _validate_strict_exempt_jobs(exempt_jobs)
    env = read_cloud_run_env_ro(names=("DB_ROUTING_STRICT",), **kw)
    bad: list[str] = []
    for k, v in env.items():
        if k.startswith("job:") and k[4:] in exempt:
            continue
        if str(v["DB_ROUTING_STRICT"]).strip().lower() != "true":
            bad.append(k)
    bad.sort()
    if bad:
        raise WriteFreezeProbeUnknownError(f"cloud_run_strict_not_true:{bad}")


def assert_cloud_run_kv_fallback_removed(**kw: Any) -> None:
    """SPEC 8.4: with `DB_ROUTING_KV_FALLBACK` still deployed, a KV read failure sends writes back to PG after the rollback."""
    env = read_cloud_run_env_ro(names=("DB_ROUTING_KV_FALLBACK",), **kw)
    bad = sorted(k for k, v in env.items() if str(v["DB_ROUTING_KV_FALLBACK"] or "").strip())
    if bad:
        raise WriteFreezeProbeUnknownError(f"db_routing_kv_fallback_still_deployed:{bad}")


def probe_worker_kv_fallback_removed(
    *,
    probe_name: str,
    url: str | None,
    headers: Mapping[str, str],
    opener: Callable[..., Any] | None = None,
) -> None:
    """SA #5 (Card #1030): Worker `pg_routing.kv_fallback` MUST be boolean `false`; missing/non-bool/`true` stops rollback."""
    if not str(url or "").strip():
        raise WriteFreezeProbeUnknownError(f"{probe_name}_kv_fallback_unconfigured: status URL missing")
    req = urllib.request.Request(
        str(url).strip(),
        method="GET",
        headers={"Accept": "application/json", "User-Agent": HTTP_USER_AGENT, **headers},
    )
    try:
        with (opener or urllib.request.urlopen)(req, timeout=30) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(
            f"{probe_name}_kv_fallback_probe_failed:{common.sanitize_text(str(exc), headers.values())[:160]}"
        ) from exc
    state = body.get("pg_routing") if isinstance(body, dict) else None
    if not isinstance(state, dict) or "kv_fallback" not in state:
        raise WriteFreezeProbeUnknownError(f"{probe_name}_kv_fallback_field_missing")
    val = state["kv_fallback"]
    if type(val) is not bool:
        raise WriteFreezeProbeUnknownError(f"{probe_name}_kv_fallback_not_bool:{val!r}")
    if val is not False:
        raise WriteFreezeProbeUnknownError(f"{probe_name}_kv_fallback_still_deployed")


def build_prod_kv_fallback_removed_check(
    *,
    worker_health_url: str | None = None,
    monitoring_status_url: str | None = None,
    opener: Callable[..., Any] | None = None,
    cloud_run_check: Callable[[], None] | None = None,
) -> Callable[[], None]:
    """SPEC §8.4 + SA #5: verify `DB_ROUTING_KV_FALLBACK` is removed on Cloud Run AND both Workers before rollback."""
    env = os.environ.get

    def check() -> None:
        (cloud_run_check or assert_cloud_run_kv_fallback_removed)()
        probe_worker_kv_fallback_removed(
            probe_name="main_worker",
            url=worker_health_url or env("STOCKVISION_WORKER_HEALTH_URL"),
            headers={},
            opener=opener,
        )
        probe_worker_kv_fallback_removed(
            probe_name="monitoring_worker",
            url=monitoring_status_url or env("STOCKVISION_MONITORING_STATUS_URL"),
            headers={
                "CF-Access-Client-Id": env("STOCKVISION_MONITORING_ACCESS_CLIENT_ID", ""),
                "CF-Access-Client-Secret": env("STOCKVISION_MONITORING_ACCESS_CLIENT_SECRET", ""),
            },
            opener=opener,
        )

    return check


def send_wei_alert_discord(
    payload: Mapping[str, Any],
    *,
    webhook_url: str | None = None,
    opener: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """CR r5 C.2: Send a sanitized escalation alert to Wei via Discord webhook (falls back cleanly to stderr)."""
    url = (
        webhook_url
        or os.environ.get("STOCKVISION_ALERT_WEBHOOK_URL")
        or os.environ.get("DISCORD_WEBHOOK_URL")
        or ""
    ).strip()
    status = str(payload.get("status") or "ALERT")
    err_msg = common.sanitize_text(str(payload.get("error") or payload.get("reason") or status), (url,))[:500]
    summary = f"[ESCALATE TO WEI] P5 {status}: {err_msg}"
    print(summary, file=sys.stderr)
    if not url:
        return {"delivered": False, "channel": "stderr_only", "reason": "webhook_url_not_configured"}
    embed_body = {
        "embeds": [
            {
                "title": f"🚨 StockVision P5 Escalation — {status}",
                "description": common.sanitize_text(err_msg, (url,))[:1800],
                "color": 0xED4245,
                "fields": [
                    {"name": "target", "value": str(payload.get("target") or "prod"), "inline": True},
                    {"name": "escalate_to", "value": str(payload.get("escalate_to") or "Wei"), "inline": True},
                    {"name": "at_utc", "value": common.utc_now_iso(), "inline": True},
                ],
            }
        ]
    }
    raw_bytes = json.dumps(embed_body, ensure_ascii=False).encode("utf-8")
    try:
        # A malformed webhook URL raises here and carries the URL in its message.
        req = urllib.request.Request(
            url,
            data=raw_bytes,
            method="POST",
            headers={"Content-Type": "application/json", "User-Agent": HTTP_USER_AGENT},
        )
        with (opener or urllib.request.urlopen)(req, timeout=15) as resp:
            code = getattr(resp, "status", 200)
            ok = 200 <= int(code) < 300
            return {"delivered": ok, "channel": "discord", "status_code": int(code)}
    except Exception as exc:
        return {
            "delivered": False,
            "channel": "discord",
            "error": common.sanitize_text(f"{type(exc).__name__}: {exc}", (url,))[:160],
        }


def _deliver_alert(alert_fn: Callable[[Mapping[str, Any]], Any] | None, doc: Mapping[str, Any]) -> dict[str, Any] | None:
    """Alerting never changes the freeze outcome: a failed alert is recorded as not delivered."""
    if alert_fn is None:
        return None
    try:
        res = alert_fn(doc)
    except Exception as exc:
        return {"delivered": False, "error": type(exc).__name__}
    return dict(res) if isinstance(res, Mapping) else None


class CloudflareQueueDeliveryController:
    """SPEC §8.5: Pause/resume Cloudflare Queues delivery via wrangler & read back delivery status/backlog/DLQ."""

    def __init__(
        self,
        *,
        queues: Sequence[str] = common.CLOUDFLARE_QUEUES_TO_PAUSE,
        dlq_map: Mapping[str, str] = common.CLOUDFLARE_QUEUE_DLQ_MAP,
        account_id: str | None = None,
        api_token: str | None = None,
        cmd_runner: Callable[[Sequence[str]], tuple[int, str, str]] | None = None,
        opener: Callable[..., Any] | None = None,
    ) -> None:
        self.queues: tuple[str, ...] = tuple(queues)
        self.dlq_map: dict[str, str] = dict(dlq_map)
        self._account_id = account_id
        self._api_token = api_token
        self._cmd_runner = cmd_runner
        self._opener = opener

    def _run_cmd(self, cmd: Sequence[str]) -> tuple[int, str, str]:
        if self._cmd_runner is not None:
            return self._cmd_runner(cmd)
        # wrangler is a dependency of worker/; elsewhere npx would try to download it.
        res = subprocess.run(
            list(cmd),
            cwd=str(common.REPO_ROOT / "worker"),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        return res.returncode, res.stdout or "", res.stderr or ""

    def pause_delivery(self, queue_name: str) -> None:
        rc, out, err = self._run_cmd(["npx", "wrangler", "queues", "pause-delivery", queue_name])
        if rc != 0:
            raise WriteFreezeProbeUnknownError(
                f"cloudflare_queue_pause_delivery_failed:{queue_name}:{common.sanitize_text(err or out)[:160]}"
            )

    def resume_delivery(self, queue_name: str) -> None:
        rc, out, err = self._run_cmd(["npx", "wrangler", "queues", "resume-delivery", queue_name])
        if rc != 0:
            raise UnfreezeError(
                f"cloudflare_queue_resume_delivery_failed:{queue_name}:{common.sanitize_text(err or out)[:160]}"
            )

    def _cf_get_json(self, path: str) -> dict[str, Any]:
        acct = (self._account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
        tok = (self._api_token or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
        if not acct or not tok:
            raise WriteFreezeProbeUnknownError(
                "cloudflare_queues_delivery_unconfigured: missing CLOUDFLARE_ACCOUNT_ID or CLOUDFLARE_API_TOKEN"
            )
        url = f"https://api.cloudflare.com/client/v4/accounts/{acct}/{path.lstrip('/')}"
        req = urllib.request.Request(
            url,
            method="GET",
            headers={
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
                "User-Agent": HTTP_USER_AGENT,
            },
        )
        try:
            with (self._opener or urllib.request.urlopen)(req, timeout=30) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            raise WriteFreezeProbeUnknownError(
                f"cloudflare_queue_status_failed:{common.sanitize_text(str(exc), (tok, acct))[:160]}"
            ) from exc
        if not isinstance(payload, dict) or payload.get("success") is not True:
            raise WriteFreezeProbeUnknownError("cloudflare_queue_status_unsuccessful")
        return payload

    def read_delivery_status(self, queue_name: str) -> dict[str, Any]:
        listed = self._cf_get_json("queues").get("result")
        if not isinstance(listed, list):
            raise WriteFreezeProbeUnknownError("cloudflare_queue_list_invalid")
        by_name = {
            str(item.get("queue_name")): item
            for item in listed
            if isinstance(item, dict) and item.get("queue_name") and item.get("queue_id")
        }
        q_item = by_name.get(queue_name)
        if q_item is None:
            raise WriteFreezeProbeUnknownError(f"cloudflare_queue_not_found:{queue_name}")
        qid = str(q_item["queue_id"])
        detail = self._cf_get_json(f"queues/{qid}").get("result")
        if not isinstance(detail, dict):
            raise WriteFreezeProbeUnknownError(f"cloudflare_queue_detail_invalid:{queue_name}")
        settings = detail.get("settings") if isinstance(detail.get("settings"), dict) else {}
        paused = settings.get("delivery_paused")
        if type(paused) is not bool:
            raise WriteFreezeProbeUnknownError(f"cloudflare_queue_delivery_paused_unknown:{queue_name}")
        metrics = self._cf_get_json(f"queues/{qid}/metrics").get("result")
        backlog = metrics.get("backlog_count") if isinstance(metrics, dict) else None
        if isinstance(backlog, bool) or not isinstance(backlog, (int, float)) or backlog < 0:
            raise WriteFreezeProbeUnknownError(f"cloudflare_queue_backlog_unknown:{queue_name}")

        dlq_name = self.dlq_map.get(queue_name)
        dlq_backlog = 0
        if dlq_name:
            dlq_item = by_name.get(dlq_name)
            if dlq_item is None:
                raise WriteFreezeProbeUnknownError(f"cloudflare_dlq_not_found:{dlq_name}")
            dlq_metrics = self._cf_get_json(f"queues/{dlq_item['queue_id']}/metrics").get("result")
            dlq_val = dlq_metrics.get("backlog_count") if isinstance(dlq_metrics, dict) else None
            if isinstance(dlq_val, bool) or not isinstance(dlq_val, (int, float)) or dlq_val < 0:
                raise WriteFreezeProbeUnknownError(f"cloudflare_dlq_backlog_unknown:{dlq_name}")
            dlq_backlog = int(dlq_val)

        return {
            "queue_name": queue_name,
            "delivery_paused": paused,
            "backlog_count": int(backlog),
            "dlq_name": dlq_name,
            "dlq_backlog_count": dlq_backlog,
        }


def probe_recent_write_watermark_pg(*, pg_dsn: str) -> str:
    """SPEC §8.5 #3: Read-only PG write-activity watermark (changelog seq/count + tuple writes of the 7 domain schemas)."""
    if psycopg is None:
        raise WriteFreezeProbeUnknownError("write_activity_pg_probe_failed: psycopg missing")
    try:
        with psycopg.connect(pg_dsn, options="-c default_transaction_read_only=on") as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (common.CHANGELOG_TABLE_FQN,))
                has_chg = bool(cur.fetchone()[0])
                chg_seq, chg_cnt = 0, 0
                if has_chg:
                    cur.execute(f"SELECT COALESCE(MAX(seq), 0), COUNT(*) FROM {common.CHANGELOG_TABLE_FQN}")
                    r_chg = cur.fetchone()
                    chg_seq, chg_cnt = int(r_chg[0] or 0), int(r_chg[1] or 0)
                # pg_stat_database also counts pg_catalog, so autovacuum's ANALYZE would look like a write forever.
                cur.execute(
                    "SELECT COALESCE(SUM(n_tup_ins), 0), COALESCE(SUM(n_tup_upd), 0), COALESCE(SUM(n_tup_del), 0) "
                    "FROM pg_stat_user_tables WHERE schemaname = ANY(%s)",
                    (list(common.ALL_7_DOMAINS),),
                )
                r_stat = cur.fetchone()
                if not r_stat:
                    raise WriteFreezeProbeUnknownError("write_activity_pg_stat_missing")
                t_ins, t_upd, t_del = int(r_stat[0]), int(r_stat[1]), int(r_stat[2])
    except WriteFreezeProbeUnknownError:
        raise
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(
            f"write_activity_pg_probe_failed:{common.sanitize_text(str(exc))[:160]}"
        ) from exc
    return f"pg:chg={chg_seq}:{chg_cnt}:tup={t_ins}:{t_upd}:{t_del}"


def probe_recent_write_watermark_d1(
    *,
    account_id: str | None = None,
    api_token: str | None = None,
    ops_database_id: str | None = None,
    wrangler_toml: Path | None = None,
    opener: Callable[..., Any] | None = None,
) -> str:
    """SPEC §8.5 #3: Read-only D1 ops write-activity watermark (execution tickets only)."""
    import tomllib

    acct = (account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
    tok = (api_token or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
    if not acct or not tok:
        raise WriteFreezeProbeUnknownError(
            "write_activity_d1_probe_unconfigured: missing CLOUDFLARE_ACCOUNT_ID or CLOUDFLARE_API_TOKEN"
        )
    db_id = (ops_database_id or os.environ.get("CF_D1_OPS_DB_ID") or "").strip()
    if not db_id:
        toml_path = wrangler_toml or (common.REPO_ROOT / "worker" / "wrangler.toml")
        try:
            db_names = common.resolve_d1_database_names_from_wrangler(toml_path)
            ops_name = db_names.get("ops")
            cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
            for entry in cfg.get("d1_databases") or []:
                if entry.get("database_name") == ops_name and entry.get("database_id"):
                    db_id = str(entry["database_id"]).strip()
                    break
        except Exception as exc:
            raise WriteFreezeProbeUnknownError(
                f"write_activity_d1_ops_db_resolve_failed:{type(exc).__name__}"
            ) from exc
    if not db_id:
        raise WriteFreezeProbeUnknownError("write_activity_d1_probe_unconfigured: ops database_id missing")

    url = f"https://api.cloudflare.com/client/v4/accounts/{acct}/d1/database/{db_id}/query"
    sql = (
        # updated_at mixes ' ' and 'T' separators, so it is compared as a time; the counts catch same-second changes.
        "SELECT COUNT(*) AS cnt, COUNT(started_at) AS started, COUNT(completed_at) AS completed, "
        "COALESCE(MAX(julianday(updated_at)), 0) AS max_ts "
        "FROM scheduler_execution_tickets_v1"
    )
    body = json.dumps({"sql": sql, "params": []}, separators=(",", ":")).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {tok}",
            "Content-Type": "application/json",
            "User-Agent": HTTP_USER_AGENT,
        },
    )
    try:
        with (opener or urllib.request.urlopen)(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(
            f"write_activity_d1_probe_failed:{common.sanitize_text(str(exc), (tok, acct, db_id))[:160]}"
        ) from exc
    if not isinstance(payload, dict) or payload.get("success") is not True:
        raise WriteFreezeProbeUnknownError("write_activity_d1_probe_unsuccessful")
    result = payload.get("result")
    if not isinstance(result, list) or not result or not isinstance(result[0], dict):
        raise WriteFreezeProbeUnknownError("write_activity_d1_probe_invalid_result")
    rows = result[0].get("results")
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        raise WriteFreezeProbeUnknownError("write_activity_d1_probe_empty_result")
    r0 = rows[0]
    if any(isinstance(r0.get(k), bool) or not isinstance(r0.get(k), (int, float)) for k in ("cnt", "started", "completed", "max_ts")):
        raise WriteFreezeProbeUnknownError("write_activity_d1_probe_invalid_row")
    return f"d1:tickets={r0['cnt']}:{r0['started']}:{r0['completed']}:{r0['max_ts']}"



def probe_worker_running_tickets_d1(
    *,
    account_id: str | None = None,
    api_token: str | None = None,
    ops_database_id: str | None = None,
    wrangler_toml: Path | None = None,
    window_minutes: int = common.WORKER_RUNNING_TICKETS_WINDOW_MINUTES,
    now_utc: dt.datetime | None = None,
    opener: Callable[..., Any] | None = None,
) -> int:
    """CR r3 D1: Verify `ops.scheduler_execution_tickets_v1` has 0 `status='running'` tickets started within 20 min (D1 REST)."""
    import tomllib

    acct = (account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
    tok = (api_token or os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
    if not acct or not tok:
        raise WriteFreezeProbeUnknownError(
            "worker_running_tickets_probe_unconfigured: missing CLOUDFLARE_ACCOUNT_ID or CLOUDFLARE_API_TOKEN"
        )
    db_id = (ops_database_id or os.environ.get("CF_D1_OPS_DB_ID") or "").strip()
    if not db_id:
        toml_path = wrangler_toml or (common.REPO_ROOT / "worker" / "wrangler.toml")
        try:
            db_names = common.resolve_d1_database_names_from_wrangler(toml_path)
            ops_name = db_names.get("ops")
            cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
            for entry in cfg.get("d1_databases") or []:
                if entry.get("database_name") == ops_name and entry.get("database_id"):
                    db_id = str(entry["database_id"]).strip()
                    break
        except Exception as exc:
            raise WriteFreezeProbeUnknownError(
                f"worker_running_tickets_ops_db_resolve_failed:{type(exc).__name__}"
            ) from exc
    if not db_id:
        raise WriteFreezeProbeUnknownError("worker_running_tickets_probe_unconfigured: ops database_id missing")

    ref_now = now_utc or dt.datetime.now(dt.timezone.utc)
    cutoff_str = (ref_now - dt.timedelta(minutes=int(window_minutes))).strftime("%Y-%m-%d %H:%M:%S")
    url = f"https://api.cloudflare.com/client/v4/accounts/{acct}/d1/database/{db_id}/query"
    sql = (
        "SELECT COUNT(*) AS cnt FROM scheduler_execution_tickets_v1 "
        "WHERE status = 'running' "
        "  AND datetime(COALESCE(NULLIF(started_at, ''), NULLIF(accepted_at, ''), created_at)) >= datetime(?)"
    )
    body = json.dumps({"sql": sql, "params": [cutoff_str]}, separators=(",", ":")).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
    )
    fn = opener or urllib.request.urlopen
    try:
        with fn(req, timeout=30) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(
            f"worker_running_tickets_probe_failed:{common.sanitize_text(str(exc), (tok, acct, db_id))[:160]}"
        ) from exc
    if not isinstance(payload, dict) or payload.get("success") is not True:
        raise WriteFreezeProbeUnknownError("worker_running_tickets_probe_unsuccessful")
    result = payload.get("result")
    if not isinstance(result, list) or not result or not isinstance(result[0], dict):
        raise WriteFreezeProbeUnknownError("worker_running_tickets_probe_invalid_result")
    rows = result[0].get("results")
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        raise WriteFreezeProbeUnknownError("worker_running_tickets_probe_empty_result")
    cnt = rows[0].get("cnt")
    if isinstance(cnt, bool) or not isinstance(cnt, int) or cnt < 0:
        raise WriteFreezeProbeUnknownError(f"worker_running_tickets_invalid_count:{cnt!r}")
    return cnt


def probe_worker_running_tickets_pg(
    *,
    pg_dsn: str,
    window_minutes: int = common.WORKER_RUNNING_TICKETS_WINDOW_MINUTES,
    now_utc: dt.datetime | None = None,
) -> int:
    """CR r3 D1: Verify `ops.scheduler_execution_tickets_v1` has 0 `status='running'` tickets started within 20 min (PG)."""
    if psycopg is None:
        raise WriteFreezeProbeUnknownError("worker_running_tickets_pg_probe_failed: psycopg missing")
    ref_now = now_utc or dt.datetime.now(dt.timezone.utc)
    cutoff_iso = (ref_now - dt.timedelta(minutes=int(window_minutes))).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        with psycopg.connect(pg_dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SET LOCAL TIME ZONE 'UTC'")
                cur.execute(
                    "SELECT COUNT(*) FROM ops.scheduler_execution_tickets_v1 "
                    "WHERE status = 'running' "
                    "  AND COALESCE(NULLIF(started_at::text, ''), NULLIF(accepted_at::text, ''), created_at::text)::timestamptz >= %s::timestamptz",
                    (cutoff_iso,),
                )
                row = cur.fetchone()
    except Exception as exc:
        raise WriteFreezeProbeUnknownError(
            f"worker_running_tickets_pg_probe_failed:{common.sanitize_text(str(exc))[:160]}"
        ) from exc
    if not row or isinstance(row[0], bool) or not isinstance(row[0], int) or row[0] < 0:
        raise WriteFreezeProbeUnknownError(f"worker_running_tickets_pg_invalid_count:{row!r}")
    return int(row[0])


def build_prod_writer_probes(
    *,
    region: str = "asia-east1",
    admin_status_url: str | None = None,
    controller_status_url: str | None = None,
    gateway_status_url: str | None = None,
    admin_token: str | None = None,
    ops_tickets_pg_dsn: str | None = None,
    ops_database_id: str | None = None,
    opener: Callable[..., Any] | None = None,
    expected_freeze_version: str | None = None,
) -> dict[str, Callable[[], int | None]]:
    """Construct real prod fail-closed writer probes across all 4 non-scheduler classes (SA #3, CR r3 D1 + SA #4).

    SA #4: Modal active-calls endpoint removed (ml-service has zero direct DB writes; guarded by static AST test).
    D1: Added `worker_running_tickets` checking `ops.scheduler_execution_tickets_v1` (status='running' within 20 min == 0).
    """
    worker_url = (
        admin_status_url
        or os.environ.get("STOCKVISION_WORKER_FREEZE_STATUS_URL")
        or os.environ.get("STOCKVISION_ADMIN_FREEZE_STATUS_URL")
    )
    ctrl_url = controller_status_url or os.environ.get("STOCKVISION_CONTROLLER_FREEZE_STATUS_URL")
    token = admin_token or os.environ.get("STOCKVISION_ADMIN_API_TOKEN")
    # An empty URL is refused by the probe, so no service can be left out silently.
    service_urls: dict[str, str | None] = {
        "worker_admin_apis": worker_url,
        "controller_write_freeze": ctrl_url,
        "execution_gateway": gateway_status_url or os.environ.get("STOCKVISION_GATEWAY_FREEZE_STATUS_URL"),
    }
    tickets_probe: Callable[[], int] = (
        (lambda: probe_worker_running_tickets_pg(pg_dsn=ops_tickets_pg_dsn))
        if ops_tickets_pg_dsn
        else (lambda: probe_worker_running_tickets_d1(ops_database_id=ops_database_id, opener=opener))
    )
    return {
        "cloud_run_jobs": lambda: probe_cloud_run_inflight_gcloud(region=region),
        "cloudflare_queues": lambda: probe_cloudflare_queues_rest(opener=opener),
        "worker_running_tickets": tickets_probe,
        "admin_apis": lambda: probe_services_write_freeze_status(
            service_urls=service_urls,
            bearer_token=token,
            opener=opener,
            expected_freeze_version=expected_freeze_version,
            service_auth={
                "worker_admin_apis": ("Authorization", token),
                "controller_write_freeze": ("X-Controller-Token", os.environ.get("STOCKVISION_CONTROLLER_TOKEN")),
                "execution_gateway": ("Authorization", os.environ.get("STOCKVISION_GATEWAY_TOKEN")),
            },
        ),
    }


def _preflight_prod_probe_config(
    *,
    admin_status_url: str | None = None,
    controller_status_url: str | None = None,
    gateway_status_url: str | None = None,
) -> None:
    """Fail closed BEFORE mutating KV/schedulers if mandatory prod probe env vars/URLs are unconfigured,
    WITHOUT querying freeze-status endpoints before `db:maintenance:write_freeze` is written (§8.2 #2)."""
    acct = (os.environ.get("CLOUDFLARE_ACCOUNT_ID") or "").strip()
    tok = (os.environ.get("CLOUDFLARE_API_TOKEN") or "").strip()
    if not acct or not tok:
        raise WriteFreezeProbeUnknownError(
            "cloudflare_queues_probe_unconfigured: missing CLOUDFLARE_ACCOUNT_ID or CLOUDFLARE_API_TOKEN"
        )
    worker_url = (
        admin_status_url
        or os.environ.get("STOCKVISION_WORKER_FREEZE_STATUS_URL")
        or os.environ.get("STOCKVISION_ADMIN_FREEZE_STATUS_URL")
        or ""
    ).strip()
    if not worker_url:
        raise WriteFreezeProbeUnknownError("admin_apis_probe_unconfigured: status URL missing")
    if not (controller_status_url or os.environ.get("STOCKVISION_CONTROLLER_FREEZE_STATUS_URL") or "").strip():
        raise WriteFreezeProbeUnknownError("controller_write_freeze_probe_unconfigured: status URL missing")
    if not (gateway_status_url or os.environ.get("STOCKVISION_GATEWAY_FREEZE_STATUS_URL") or "").strip():
        raise WriteFreezeProbeUnknownError("execution_gateway_probe_unconfigured: status URL missing")


def evaluate_writer_probes_fail_closed(
    writer_probes: Mapping[str, Callable[[], Any]],
    *,
    required_probes: Sequence[str] = REQUIRED_WRITER_PROBES,
    ignore_nonzero_probes: Sequence[str] = (),
) -> tuple[int, dict[str, int]]:
    """Run every required writer probe; ANY missing/None/exception/negative value aborts fail-closed!"""
    missing = [name for name in required_probes if name not in writer_probes]
    if missing:
        raise WriteFreezeProbeUnknownError(
            f"REFUSED (SA #3): missing mandatory writer freeze probe(s): {missing}; assuming still writing"
        )
    ignored = set(ignore_nonzero_probes)
    counts: dict[str, int] = {}
    total = 0
    for name, fn in writer_probes.items():
        try:
            raw = fn()
        except WriteFreezeProbeUnknownError:
            raise
        except Exception as exc:
            raise WriteFreezeProbeUnknownError(
                f"REFUSED (SA #3): writer probe {name!r} unreadable ({type(exc).__name__}: "
                f"{common.sanitize_text(str(exc))[:140]}); assuming still writing"
            ) from exc
        if raw is None or isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
            raise WriteFreezeProbeUnknownError(
                f"REFUSED (SA #3): writer probe {name!r} returned unknown/invalid value {raw!r}; assuming still writing"
            )
        counts[name] = raw
        if name not in ignored:
            total += raw
    return total, counts


def collect_local_sqlite_baseline_counts(
    sqlite_dir: Path,
    domains: Sequence[str],
    *,
    excluded_tables_by_domain: Mapping[str, Sequence[str]] | None = None,
) -> dict[str, dict[str, int]]:
    """Count rows across all active user tables in local SQLite domain DBs (counts ONLY)."""
    excl_map = excluded_tables_by_domain or {"core": ("stock_analysis_reports",)}
    counts: dict[str, dict[str, int]] = {}
    for domain in domains:
        db_path = sqlite_dir / f"{domain}.sqlite"
        if not db_path.exists():
            raise FileNotFoundError(f"Missing local SQLite domain DB: {db_path.name}")
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            tables = common.get_sqlite_user_tables(conn, excluded=excl_map.get(domain, ()))
            dom_counts: dict[str, int] = {}
            for tbl in tables:
                row = conn.execute(f"SELECT COUNT(*) FROM {common.qident(tbl)}").fetchone()
                dom_counts[tbl] = int(row[0]) if row else 0
            counts[domain] = dom_counts
        finally:
            conn.close()
    return counts


def collect_local_sqlite_table_digests(
    sqlite_dir: Path,
    domains: Sequence[str],
    *,
    excluded_tables_by_domain: Mapping[str, Sequence[str]] | None = None,
) -> dict[str, dict[str, dict[str, Any]]]:
    """Record per-table (row_count, canonical_sha256) at T0 for CR #12 leaked-D1-writer detection."""
    excl_map = excluded_tables_by_domain or {"core": ("stock_analysis_reports",)}
    digests: dict[str, dict[str, dict[str, Any]]] = {}
    for domain in domains:
        db_path = sqlite_dir / f"{domain}.sqlite"
        if not db_path.exists():
            raise FileNotFoundError(f"Missing local SQLite domain DB: {db_path.name}")
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            tables = common.get_sqlite_user_tables(conn, excluded=excl_map.get(domain, ()))
            dom_dig: dict[str, dict[str, Any]] = {}
            for tbl in tables:
                if common.is_excluded_backfill_table(tbl):
                    continue
                cnt, sha = common.compute_sqlite_table_checksum(conn, tbl)
                dom_dig[tbl] = {"rows": cnt, "sha256": sha}
            digests[domain] = dom_dig
        finally:
            conn.close()
    return digests


def saved_original_states(receipt_path: Path | None) -> dict[str, str]:
    """Original states from an earlier attempt of this freeze (empty when there is none)."""
    if receipt_path is None or not receipt_path.is_file():
        return {}
    prior = json.loads(receipt_path.read_text(encoding="utf-8"))
    if prior.get("schema_version") != SCHEMA_VERSION:
        raise FreezeIncompleteError(f"REFUSED: {receipt_path.name} exists and is not a freeze receipt")
    return {str(k): str(v).upper() for k, v in (prior.get("original_job_states") or {}).items()}


def saved_dlq_counts(receipt_path: Path | None) -> dict[str, int]:
    """DLQ counts taken before the queues were paused, from an earlier attempt's receipt."""
    if receipt_path is None or not receipt_path.is_file():
        return {}
    saved = (json.loads(receipt_path.read_text(encoding="utf-8")).get("queue_delivery") or {}).get("dlq_counts_before") or {}
    return {str(k): int(v) for k, v in saved.items()}


def _flag_is_frozen(raw: str | None) -> bool:
    try:
        value = json.loads(raw) if raw else None
    except ValueError:
        return False
    return value is True or (isinstance(value, dict) and value.get("frozen") is True)


def all_retention_jobs_paused(*, location: str = "asia-east1") -> bool:
    """PG retention only runs from these 18 scheduler jobs, so PAUSED on all of them is the live OFF readback."""
    live = list_scheduler_states_gcloud(location=location)
    return all(live.get(j) == "PAUSED" for j in common.ACTIVE_RETENTION_JOBS_10 + common.DORMANT_RETENTION_JOBS_8)


def wait_for_inflight_drain(
    probe_fn: Callable[[], int],
    *,
    timeout_sec: float = 120.0,
    poll_interval_sec: float = 0.05,
    sleeper: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    write_activity_probe_fn: Callable[[], Any] | None = None,
    quiet_window_sec: float = 0.0,
) -> tuple[int, float]:
    """Poll in-flight active-work count until 0 (and optional consecutive quiet-writes window); fail closed on timeout/unknown."""
    if quiet_window_sec > 0.0 and write_activity_probe_fn is None:
        raise WriteFreezeProbeUnknownError(
            "REFUSED (SPEC §8.5): quiet_window_sec > 0 requires write_activity_probe_fn"
        )
    t0 = clock()
    polls = 0
    quiet_since: float | None = None
    last_watermark: Any = None
    while True:
        polls += 1
        raw = probe_fn()
        if raw is None or isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
            raise WriteFreezeProbeUnknownError(
                f"REFUSED (SA #3): in-flight probe returned unknown status {raw!r}; assuming still writing"
            )
        now = clock()
        if quiet_window_sec <= 0.0:
            if raw == 0:
                return polls, round(now - t0, 4)
        else:
            assert write_activity_probe_fn is not None
            try:
                wm = write_activity_probe_fn()
            except WriteFreezeProbeUnknownError:
                raise
            except Exception as exc:
                raise WriteFreezeProbeUnknownError(
                    f"REFUSED (SPEC §8.5): write_activity_probe_fn unreadable ({type(exc).__name__}: "
                    f"{common.sanitize_text(str(exc))[:140]})"
                ) from exc
            if wm is None:
                raise WriteFreezeProbeUnknownError("REFUSED (SPEC §8.5): write_activity_probe_fn returned None")
            if raw == 0:
                if quiet_since is None or wm != last_watermark:
                    quiet_since = now
                    last_watermark = wm
                elif (now - quiet_since) >= quiet_window_sec:
                    return polls, round(now - t0, 4)
            else:
                quiet_since = None
                last_watermark = wm
        elapsed = now - t0
        if elapsed >= timeout_sec:
            raise FreezeDrainTimeoutError(
                f"in_flight_drain_timeout:remaining={raw}:elapsed={round(elapsed, 2)}s"
            )
        sleeper(poll_interval_sec)


def _snapshot_pre_freeze_routing(
    kv_get: Callable[[str], str | None] | None,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
) -> dict[str, str]:
    """SPEC §8.6 v3 #2: Capture each domain's exact routing mode before freeze for mid-cutover abort."""
    snapshot: dict[str, str] = {}
    for dom in domains:
        mode = "d1_only"
        if kv_get is not None:
            raw = kv_get(common.ROUTING_KEY_PREFIX + dom)
            if raw:
                try:
                    parsed = json.loads(raw)
                    if isinstance(parsed, Mapping) and parsed.get("mode"):
                        mode = str(parsed["mode"]).strip().lower()
                except ValueError:
                    mode = str(raw).strip().lower() or "d1_only"
        snapshot[dom] = mode
    return snapshot


def run_freeze_writes(
    *,
    domains: Sequence[str] = common.CUTOVER_DOMAIN_ORDER,
    target: str = "local",
    apply: bool = False,
    go: bool = False,
    scheduler_json: Path | None = None,
    scheduler_state_file: Path | None = None,
    sqlite_dir: Path | None = None,
    baseline_counts_file: Path | None = None,
    location: str = "asia-east1",
    drain_timeout_sec: float = EMERGENCY_ROLLBACK_QUEUE_DRAIN_TIMEOUT_SEC,
    allow_nonempty_queue_before_flag: bool = True,
    queue_drain_timeout_sec: float | None = None,
    write_freeze_propagation_wait_sec: float | None = None,
    quiet_write_window_sec: float | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    alert_fn: Callable[[Mapping[str, Any]], Any] | None = None,
    worker_status_url: str | None = None,
    controller_status_url: str | None = None,
    gateway_status_url: str | None = None,
    ops_tickets_pg_dsn: str | None = None,
    inflight_probe_fn: Callable[[], int] | None = None,
    writer_probes: Mapping[str, Callable[[], Any]] | None = None,
    write_activity_probe_fn: Callable[[], Any] | None = None,
    queue_delivery_controller: Any = None,
    list_scheduler_states_fn: Callable[[], Mapping[str, str]] | None = None,
    pause_fn: Callable[[str], None] | None = None,
    kv_put: Callable[[str, str], None] | None = None,
    kv_get: Callable[[str], str | None] | None = None,
    active_freeze_receipt: Mapping[str, Any] | None = None,
    now_utc: dt.datetime | None = None,
    read_holiday: Callable[[str], str | None] | None = None,
    official_closures: Sequence[str] | frozenset[str] | None = None,
    emergency_override: bool = False,
    wei_approval_ref: str | None = None,
    friday_chain_verified: bool | None = None,
    enforce_start_window: bool | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Freeze ALL writers (SA #3 + SPEC §8.2 #2 + SPEC §8.5 + SPEC §8.6 v3), preserve original scheduler states (SA #9), and record T0."""
    common.require_explicit_go(target, apply, go, "p5_freeze_writes")

    freeze_started_dt = now_utc or common.utc_now_dt()
    if freeze_started_dt.tzinfo is None:
        freeze_started_dt = freeze_started_dt.replace(tzinfo=dt.timezone.utc)
    freeze_started_at_utc = freeze_started_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    should_enforce_window = (
        enforce_start_window
        if enforce_start_window is not None
        else (target == "prod" or now_utc is not None)
    )
    start_window_info: dict[str, Any] | None = None
    if should_enforce_window:
        start_window_info = common.assert_operation_start_window_allowed(
            action="freeze",
            now_utc=freeze_started_dt,
            official_closures=official_closures,
            read_holiday=read_holiday or kv_get,
            emergency_override=emergency_override,
            wei_approval_ref=wei_approval_ref,
            friday_chain_verified=friday_chain_verified,
        )
    spec86_deadlines = common.compute_spec86_deadlines(
        freeze_started_dt,
        official_closures=official_closures,
        read_holiday=read_holiday or kv_get,
    )
    pre_freeze_routing = (
        dict(active_freeze_receipt["pre_freeze_routing"])
        if isinstance(active_freeze_receipt, Mapping) and isinstance(active_freeze_receipt.get("pre_freeze_routing"), Mapping)
        else _snapshot_pre_freeze_routing(kv_get, common.CUTOVER_DOMAIN_ORDER)
    )

    t_start = time.monotonic()
    scheduler_jobs = common.load_scheduler_jobs(scheduler_json)
    classified = common.classify_freeze_targets(scheduler_jobs)

    active_ret_10 = classified["active_retention_jobs_10"]
    dormant_ret_8 = classified["dormant_retention_jobs_8"]
    write_schedulers = classified["write_schedulers"]
    jobs_to_pause = active_ret_10 + write_schedulers

    mode = "apply" if apply else "plan"
    t0_utc = common.utc_now_iso()
    freeze_version = f"wf-{common.git_head_sha()[:12]}-{int(time.time())}"
    original_job_states: dict[str, str] = {}
    paused_retention_verified: list[str] = []
    paused_write_verified: list[str] = []
    already_paused_skipped: list[str] = []
    drain_polls = 0
    drain_elapsed_sec = 0.0
    write_freeze_waited_sec = 0.0
    write_freeze_flag_written_before_probe = False
    pre_flag_queue_verified_empty = False
    pre_flag_queue_backlog: int | None = None
    queue_drain_mode = "pause_delivery_and_quiet_60s"
    eff_drain_timeout = float(
        queue_drain_timeout_sec if queue_drain_timeout_sec is not None else drain_timeout_sec
    )
    if not (0.0 < eff_drain_timeout <= EMERGENCY_ROLLBACK_QUEUE_DRAIN_TIMEOUT_SEC):
        raise ValueError(
            f"REFUSED (SPEC §8.5): freeze in-flight wait timeout must be in (0, {EMERGENCY_ROLLBACK_QUEUE_DRAIN_TIMEOUT_SEC}]s; got {eff_drain_timeout}"
        )
    # SPEC §8.6 v3 #2: Cap in-flight drain timeout to min(15 min, remaining time until 19:30 / 05:30 TW abort deadline).
    if should_enforce_window:
        sec_to_abort = (spec86_deadlines["abort_deadline_utc"] - freeze_started_dt).total_seconds()
        if sec_to_abort <= 0:
            raise common.Spec86WindowViolationError(
                f"REFUSED (SPEC §8.6 v3 #2): past abort deadline {spec86_deadlines['abort_deadline_tw']}"
            )
        eff_drain_timeout = min(eff_drain_timeout, sec_to_abort)
    eff_quiet_window_sec = (
        float(quiet_write_window_sec)
        if quiet_write_window_sec is not None
        else (PROD_QUIET_WRITES_WINDOW_SEC if target == "prod" else 0.0)
    )
    if eff_quiet_window_sec < 0.0:
        raise ValueError(f"quiet_write_window_sec must be >= 0; got {eff_quiet_window_sec}")
    queue_delivery_info: dict[str, Any] = {
        "mode": "pause_delivery",
        "queues": list(common.CLOUDFLARE_QUEUES_TO_PAUSE),
        "delivery_paused_verified": False,
        "pre_pause_backlog": {},
        "post_pause_backlog": {},
        "dlq_counts_before": {},
    }
    writer_probe_counts: dict[str, int] = {}
    baseline_counts: dict[str, dict[str, int]] = {}
    baseline_digests: dict[str, dict[str, dict[str, Any]]] = {}
    admin_write_freeze_verified = False
    _ = allow_nonempty_queue_before_flag  # Retained for CLI/caller compatibility; SPEC §8.5 always pauses delivery.

    if apply:
        if target == "local":
            if scheduler_state_file is None:
                raise ValueError("--scheduler-state-file is required in --target local --apply mode")
            state = load_or_init_local_scheduler_state(scheduler_state_file, scheduler_jobs)
            jobs_map: dict[str, str] = state.setdefault("jobs", {})
            # SA #9 / CR #18: snapshot original states BEFORE any mutation!
            for jid in sorted(set(jobs_to_pause) | set(dormant_ret_8) | set(jobs_map.keys())):
                original_job_states[jid] = str(jobs_map.get(jid) or "PAUSED").upper()

            # SPEC §8.2 #2: Write `db:maintenance:write_freeze` FIRST before waiting & probing!
            if kv_put is not None:
                kv_put(
                    common.WRITE_FREEZE_KV_KEY,
                    json.dumps({"frozen": True, "version": freeze_version, "at": common.utc_now_iso()}),
                )
                write_freeze_flag_written_before_probe = True
                if kv_get is not None:
                    rb_wf = json.loads(kv_get(common.WRITE_FREEZE_KV_KEY) or "{}")
                    if rb_wf.get("frozen") is not True:
                        raise WriteFreezeProbeUnknownError("admin_write_freeze_kv_readback_failed")
                admin_write_freeze_verified = True
            else:
                admin_write_freeze_verified = True

            paused_so_far: list[str] = []
            try:
                for jid in jobs_to_pause:
                    orig = original_job_states.get(jid, "ENABLED")
                    if orig == "PAUSED":
                        already_paused_skipped.append(jid)
                        continue
                    if pause_fn is not None:
                        pause_fn(jid)
                    jobs_map[jid] = "PAUSED"
                    paused_so_far.append(jid)
            except Exception as exc:
                state["updated_at"] = common.utc_now_iso()
                common.atomic_write_json(scheduler_state_file, state)
                partial = {
                    "schema_version": SCHEMA_VERSION,
                    "mode": "apply",
                    "target": target,
                    "git_sha": common.git_head_sha(),
                    "original_job_states": original_job_states,
                    "paused_before_failure": paused_so_far,
                    "already_paused_skipped": already_paused_skipped,
                    "error": common.sanitize_text(str(exc))[:200],
                    "status": "FREEZE_INCOMPLETE",
                }
                if out_path is not None:
                    common.atomic_write_json(out_path, partial)
                raise FreezeIncompleteError(
                    f"FREEZE_INCOMPLETE: paused={len(paused_so_far)} failed={common.sanitize_text(str(exc))[:140]}"
                ) from exc

            for jid in dormant_ret_8:
                jobs_map[jid] = "PAUSED"
            state["admin_write_freeze"] = True
            state["updated_at"] = common.utc_now_iso()
            common.atomic_write_json(scheduler_state_file, state)

            local_wait = float(write_freeze_propagation_wait_sec or 0.0)
            if local_wait > 0:
                sleeper(local_wait)
                write_freeze_waited_sec = local_wait

            # Readback verification on local state file.
            readback = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
            rb_jobs = readback.get("jobs", {})
            for jid in active_ret_10:
                if rb_jobs.get(jid) != "PAUSED":
                    raise RuntimeError(f"freeze_readback_failed:retention_job_not_paused:{jid}")
                paused_retention_verified.append(jid)
            for jid in write_schedulers:
                if rb_jobs.get(jid) != "PAUSED":
                    raise RuntimeError(f"freeze_readback_failed:write_scheduler_not_paused:{jid}")
                paused_write_verified.append(jid)

            # SA #3: Check ALL writer probes (or local state writer_probes + inflight_probe_fn).
            def _local_combined_probe() -> int:
                nonlocal writer_probe_counts
                total = 0
                if writer_probes is not None:
                    sub_total, counts = evaluate_writer_probes_fail_closed(writer_probes)
                    writer_probe_counts = counts
                    total += sub_total
                else:
                    st_now = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
                    wp = st_now.get("writer_probes")
                    if isinstance(wp, dict):
                        sub_total, counts = evaluate_writer_probes_fail_closed(
                            {k: (lambda v=v: v) for k, v in wp.items()}
                        )
                        writer_probe_counts = counts
                        total += sub_total
                    else:
                        writer_probe_counts = {k: 0 for k in REQUIRED_WRITER_PROBES}
                if inflight_probe_fn is not None:
                    v = inflight_probe_fn()
                    if v is None or isinstance(v, bool) or not isinstance(v, int) or v < 0:
                        raise WriteFreezeProbeUnknownError(
                            f"REFUSED (SA #3): inflight_probe_fn returned unknown status {v!r}"
                        )
                    total += v
                else:
                    st_now = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
                    total += int(st_now.get("in_flight_batches", 0))
                return total

            try:
                drain_polls, drain_elapsed_sec = wait_for_inflight_drain(
                    _local_combined_probe,
                    timeout_sec=eff_drain_timeout,
                    sleeper=sleeper,
                    clock=clock,
                )
            except FreezeDrainTimeoutError as exc:
                timeout_rec = {
                    "schema_version": SCHEMA_VERSION,
                    "mode": "apply",
                    "target": target,
                    "git_sha": common.git_head_sha(),
                    "original_job_states": original_job_states,
                    "paused_before_failure": paused_so_far,
                    "already_paused_skipped": already_paused_skipped,
                    "queue_drain_mode": queue_drain_mode,
                    "queue_drain_timeout_sec": eff_drain_timeout,
                    "queue_drain_timed_out": True,
                    "write_freeze_kept_active": True,
                    "escalation_required": True,
                    "escalate_to": "Wei",
                    "remaining_writer_probe_counts": writer_probe_counts,
                    "error": common.sanitize_text(str(exc))[:200],
                    "status": "FREEZE_INCOMPLETE",
                }
                if out_path is not None:
                    common.atomic_write_json(out_path, timeout_rec)
                _deliver_alert(alert_fn, timeout_rec)
                raise FreezeDrainTimeoutError(
                    f"FREEZE_QUEUE_DRAIN_TIMEOUT: kept_frozen=True; notify Wei; {common.sanitize_text(str(exc))[:160]}"
                ) from exc
            # Record T0 AFTER pause + ALL writer drains complete (clean quiescent boundary).
            t0_utc = common.utc_now_iso()
            if sqlite_dir is not None:
                baseline_counts = collect_local_sqlite_baseline_counts(sqlite_dir, domains)
                baseline_digests = collect_local_sqlite_table_digests(sqlite_dir, domains)
            elif baseline_counts_file is not None:
                baseline_counts = json.loads(baseline_counts_file.read_text(encoding="utf-8"))

        elif target == "prod":
            if out_path is None:
                raise ValueError("REFUSED (SA #9): prod freeze needs --out; it holds the only copy of the job states")
            if (
                kv_put is not None
                and write_freeze_propagation_wait_sec is not None
                and write_freeze_propagation_wait_sec < PROD_WRITE_FREEZE_PROPAGATION_WAIT_SEC
            ):
                raise ValueError("REFUSED (SPEC §8.2 #2): prod write-freeze wait must be >= 120s")
            prior_states = saved_original_states(out_path)
            prior_dlq = saved_dlq_counts(out_path)
            # Flag still on = an earlier freeze was never released, so its receipt holds the real job states.
            # Flag off = that freeze was restored; its receipt no longer describes the jobs.
            still_frozen = kv_get is not None and _flag_is_frozen(kv_get(common.WRITE_FREEZE_KV_KEY))
            if still_frozen:
                # Same freeze, second attempt: the DLQ baseline is the one taken before the first pause.
                earlier_dlq = ((active_freeze_receipt or {}).get("queue_delivery") or {}).get("dlq_counts_before") or {}
                queue_delivery_info["dlq_counts_before"] = {**earlier_dlq, **prior_dlq}
                earlier = (active_freeze_receipt or {}).get("original_job_states") or {}
                prior_states = {**{str(k): str(v).upper() for k, v in earlier.items()}, **prior_states}
                if not prior_states:
                    raise WriteFreezeProbeUnknownError(
                        "REFUSED (SA #9): writes are already frozen; pass the receipt that holds the original job states"
                    )
            # SA #3 + SPEC §8.2 #2: Validate prod probe config exists before mutating anything,
            # WITHOUT calling freeze-status endpoints before `db:maintenance:write_freeze` is written!
            effective_probes: Mapping[str, Callable[[], Any]] | None = writer_probes
            if effective_probes is None and inflight_probe_fn is None:
                _preflight_prod_probe_config(
                    admin_status_url=worker_status_url,
                    controller_status_url=controller_status_url,
                    gateway_status_url=gateway_status_url,
                )
                if eff_quiet_window_sec < PROD_QUIET_WRITES_WINDOW_SEC:
                    raise ValueError("REFUSED (SPEC §8.5): prod quiet-write window must be >= 60s")
                effective_probes = build_prod_writer_probes(
                    region=location,
                    admin_status_url=worker_status_url,
                    controller_status_url=controller_status_url,
                    gateway_status_url=gateway_status_url,
                    ops_tickets_pg_dsn=ops_tickets_pg_dsn,
                    expected_freeze_version=freeze_version if kv_put is not None else None,
                )

            # SPEC §8.5: Queue delivery is paused AFTER writing the freeze flag (never pre-rejecting non-empty
            # queues and never waiting for backlog to drain to 0).
            eff_q_ctrl = queue_delivery_controller if queue_delivery_controller is not None else CloudflareQueueDeliveryController()
            eff_write_activity_probe = write_activity_probe_fn
            if eff_write_activity_probe is None and eff_quiet_window_sec > 0.0:
                eff_write_activity_probe = (
                    (lambda: probe_recent_write_watermark_pg(pg_dsn=ops_tickets_pg_dsn))
                    if ops_tickets_pg_dsn
                    else (lambda: probe_recent_write_watermark_d1())
                )

            # SA #9 / CR #18: Query live scheduler states BEFORE pausing!
            list_fn = list_scheduler_states_fn or (lambda: list_scheduler_states_gcloud(location=location))
            live_states_before = dict(list_fn())
            # A job created after the repo manifest would keep writing through the whole freeze.
            known = set(jobs_to_pause) | set(dormant_ret_8) | set(classified["readonly_monitor_jobs"])
            unlisted = sorted(j for j, s in live_states_before.items() if str(s).upper() != "PAUSED" and j not in known)
            if unlisted:
                raise WriteFreezeProbeUnknownError(
                    f"REFUSED (SA #3): live scheduler jobs missing from the manifest, may write: {unlisted}"
                )
            for jid in sorted(set(jobs_to_pause) | set(dormant_ret_8)):
                st_val = live_states_before.get(jid)
                if st_val is None:
                    raise WriteFreezeProbeUnknownError(
                        f"REFUSED (SA #3/CR #18): scheduler job {jid!r} state missing/unknown in live Cloud Scheduler"
                    )
                original_job_states[jid] = str(st_val).strip().upper()
                if original_job_states[jid] == "PAUSED" and prior_states.get(jid) == "ENABLED":
                    original_job_states[jid] = "ENABLED"  # paused by the earlier attempt, not by its owner
                if original_job_states[jid] not in ("ENABLED", "PAUSED", "DISABLED"):
                    raise WriteFreezeProbeUnknownError(
                        f"REFUSED (SA #3): scheduler job {jid!r} has unknown state {original_job_states[jid]!r}"
                    )

            pauser = pause_fn or (lambda jid: pause_job_gcloud(jid, location=location))
            paused_so_far = [
                jid
                for jid in jobs_to_pause
                if original_job_states[jid] == "ENABLED" and str(live_states_before.get(jid)).upper() == "PAUSED"
            ]

            def _write_incomplete(error: str) -> None:
                common.atomic_write_json(
                    out_path,
                    {
                        "schema_version": SCHEMA_VERSION,
                        "mode": "apply",
                        "target": target,
                        "git_sha": common.git_head_sha(),
                        "freeze_started_at_utc": freeze_started_at_utc,
                        "pre_freeze_routing": pre_freeze_routing,
                        "abort_deadline_tw": spec86_deadlines["abort_deadline_tw"],
                        "unfreeze_deadline_tw": spec86_deadlines["unfreeze_deadline_tw"],
                        "emergency_override": bool(emergency_override),
                        "wei_approval_ref": (str(wei_approval_ref).strip() if emergency_override and wei_approval_ref else None),
                        "original_job_states": original_job_states,
                        "paused_before_failure": paused_so_far,
                        "already_paused_skipped": already_paused_skipped,
                        "queue_delivery": queue_delivery_info,
                        "error": common.sanitize_text(error)[:200],
                        "status": "FREEZE_INCOMPLETE",
                    },
                )

            # SA #9: on disk before the first mutation, so a crash or Ctrl-C cannot lose the states.
            _write_incomplete("started")

            # SPEC §8.2 #2 Step 1 + §8.6 v3 #5: Write `db:maintenance:write_freeze` KV flag FIRST!
            if kv_put is not None:
                wf_payload: dict[str, Any] = {
                    "frozen": True,
                    "version": freeze_version,
                    "at": common.utc_now_iso(),
                }
                if emergency_override:
                    wf_payload["emergency"] = True
                    if wei_approval_ref:
                        wf_payload["wei_approval_ref"] = str(wei_approval_ref).strip()
                kv_put(
                    common.WRITE_FREEZE_KV_KEY,
                    json.dumps(wf_payload),
                )
                write_freeze_flag_written_before_probe = True
                if kv_get is not None:
                    rb_wf = json.loads(kv_get(common.WRITE_FREEZE_KV_KEY) or "{}")
                    if rb_wf.get("frozen") is not True:
                        _write_incomplete("admin_write_freeze_kv_readback_failed")
                        raise WriteFreezeProbeUnknownError("admin_write_freeze_kv_readback_failed")
                admin_write_freeze_verified = True
            else:
                admin_write_freeze_verified = effective_probes is not None and "admin_apis" in effective_probes

            try:
                for jid in jobs_to_pause:
                    if jid in paused_so_far:
                        continue
                    if original_job_states[jid] == "PAUSED":
                        already_paused_skipped.append(jid)
                        continue
                    pauser(jid)
                    paused_so_far.append(jid)
            except Exception as exc:
                _write_incomplete(str(exc))
                raise FreezeIncompleteError(
                    f"FREEZE_INCOMPLETE: paused={len(paused_so_far)} failed={common.sanitize_text(str(exc))[:140]}"
                ) from exc

            # SPEC §8.5 #2: Pause delivery on BOTH Cloudflare Queues & read back `delivery_paused == True` BEFORE
            # the 120s propagation wait! Record pre/post backlog & pre-freeze DLQ counts; STOP if unreadable!
            try:
                q_names = tuple(getattr(eff_q_ctrl, "queues", common.CLOUDFLARE_QUEUES_TO_PAUSE))
                queue_delivery_info["queues"] = list(q_names)
                for qname in q_names:
                    st_before = eff_q_ctrl.read_delivery_status(qname)
                    if not isinstance(st_before, Mapping) or isinstance(st_before.get("backlog_count"), bool) or not isinstance(st_before.get("backlog_count"), int):
                        raise WriteFreezeProbeUnknownError(f"cloudflare_queue_pre_pause_status_invalid:{qname}")
                    queue_delivery_info["pre_pause_backlog"][qname] = int(st_before["backlog_count"])
                    dlq_name = st_before.get("dlq_name") or common.CLOUDFLARE_QUEUE_DLQ_MAP.get(qname)
                    if dlq_name:
                        dlq_cnt = st_before.get("dlq_backlog_count")
                        if isinstance(dlq_cnt, bool) or not isinstance(dlq_cnt, int) or dlq_cnt < 0:
                            raise WriteFreezeProbeUnknownError(f"cloudflare_dlq_pre_pause_count_invalid:{dlq_name}")
                        queue_delivery_info["dlq_counts_before"].setdefault(str(dlq_name), int(dlq_cnt))
                # On disk before the first pause: an unfreeze after a crash needs this baseline.
                _write_incomplete("queue delivery about to be paused")
                pre_flag_queue_backlog = sum(queue_delivery_info["pre_pause_backlog"].values())
                pre_flag_queue_verified_empty = pre_flag_queue_backlog == 0
                for qname in q_names:
                    eff_q_ctrl.pause_delivery(qname)
                for qname in q_names:
                    st_after = eff_q_ctrl.read_delivery_status(qname)
                    if not isinstance(st_after, Mapping) or st_after.get("delivery_paused") is not True:
                        raise WriteFreezeProbeUnknownError(
                            f"REFUSED (SPEC §8.5): queue {qname!r} delivery_paused readback is not True"
                        )
                    queue_delivery_info["post_pause_backlog"][qname] = int(st_after.get("backlog_count") or 0)
                queue_delivery_info["delivery_paused_verified"] = True
            except WriteFreezeProbeUnknownError as exc:
                _write_incomplete(str(exc))
                raise
            except Exception as exc:
                _write_incomplete(str(exc))
                raise WriteFreezeProbeUnknownError(
                    f"REFUSED (SPEC §8.5): queue pause-delivery failed ({common.sanitize_text(str(exc))[:160]})"
                ) from exc

            # Every later failure raises with this on disk; FROZEN_OK overwrites it at the end.
            _write_incomplete("paused; propagation and drain not confirmed")

            # SPEC §8.2 #2 & §8.5 #2: Wait >= 120s (configurable for tests) for KV write-freeze propagation
            # BEFORE checking that every service reports frozen status!
            if write_freeze_propagation_wait_sec is not None:
                prod_wait = float(write_freeze_propagation_wait_sec)
            elif kv_put is not None:
                prod_wait = PROD_WRITE_FREEZE_PROPAGATION_WAIT_SEC
            else:
                prod_wait = 0.0
            if prod_wait > 0:
                sleeper(prod_wait)
                write_freeze_waited_sec = prod_wait

            # Readback verify EVERY target job is PAUSED after pausing!
            live_states_after = dict(list_fn())
            for jid in active_ret_10:
                if str(live_states_after.get(jid) or "").upper() != "PAUSED":
                    raise RuntimeError(f"freeze_readback_failed:retention_job_not_paused:{jid}")
                paused_retention_verified.append(jid)
            for jid in write_schedulers:
                if str(live_states_after.get(jid) or "").upper() != "PAUSED":
                    raise RuntimeError(f"freeze_readback_failed:write_scheduler_not_paused:{jid}")
                paused_write_verified.append(jid)

            # SPEC §8.5 #3: ONLY AFTER flag write + queue pause-delivery + 120s wait, confirm NO in-flight work
            # (`cloud_run_jobs == 0`, `worker_running_tickets == 0`, `admin_apis == 0`) AND 60 consecutive seconds
            # with 0 new writes! Queue backlog is NOT required to drain to 0 (messages stay paused in queue).
            def _prod_combined_probe() -> int:
                nonlocal writer_probe_counts
                total = 0
                if effective_probes is not None:
                    sub_total, counts = evaluate_writer_probes_fail_closed(
                        effective_probes,
                        required_probes=ACTIVE_WORK_PROBES,
                        ignore_nonzero_probes=("cloudflare_queues",),
                    )
                    writer_probe_counts = counts
                    total += sub_total
                if inflight_probe_fn is not None:
                    v = inflight_probe_fn()
                    if v is None or isinstance(v, bool) or not isinstance(v, int) or v < 0:
                        raise WriteFreezeProbeUnknownError(
                            f"REFUSED (SA #3): inflight_probe_fn returned unknown status {v!r}"
                        )
                    total += v
                return total

            try:
                drain_polls, drain_elapsed_sec = wait_for_inflight_drain(
                    _prod_combined_probe,
                    timeout_sec=eff_drain_timeout,
                    poll_interval_sec=PROD_DRAIN_POLL_INTERVAL_SEC,
                    sleeper=sleeper,
                    clock=clock,
                    write_activity_probe_fn=eff_write_activity_probe,
                    quiet_window_sec=eff_quiet_window_sec,
                )
            except FreezeDrainTimeoutError as exc:
                timeout_rec = {
                    "schema_version": SCHEMA_VERSION,
                    "mode": "apply",
                    "target": target,
                    "git_sha": common.git_head_sha(),
                    "original_job_states": original_job_states,
                    "paused_before_failure": paused_so_far,
                    "already_paused_skipped": already_paused_skipped,
                    "queue_drain_mode": queue_drain_mode,
                    "queue_drain_timeout_sec": eff_drain_timeout,
                    "queue_drain_timed_out": True,
                    "queue_delivery": queue_delivery_info,
                    "quiet_write_window_sec": eff_quiet_window_sec,
                    "write_freeze_kept_active": True,
                    "write_freeze_version": freeze_version if write_freeze_flag_written_before_probe else None,
                    "write_freeze_propagation_wait_sec": write_freeze_waited_sec,
                    "escalation_required": True,
                    "escalate_to": "Wei",
                    "remaining_writer_probe_counts": writer_probe_counts,
                    "error": common.sanitize_text(str(exc))[:200],
                    "status": "FREEZE_INCOMPLETE",
                }
                common.atomic_write_json(out_path, timeout_rec)
                timeout_rec["alert_delivery"] = _deliver_alert(alert_fn, timeout_rec)
                common.atomic_write_json(out_path, timeout_rec)
                raise FreezeDrainTimeoutError(
                    f"FREEZE_QUEUE_DRAIN_TIMEOUT: kept_frozen=True; notify Wei; {common.sanitize_text(str(exc))[:160]}"
                ) from exc
            t0_utc = common.utc_now_iso()
            if baseline_counts_file is not None:
                baseline_counts = json.loads(baseline_counts_file.read_text(encoding="utf-8"))
        else:
            raise ValueError(f"Unsupported target: {target!r}")
    else:
        # Plan mode: zero mutations, optional read-only SQLite baseline preview if provided.
        if sqlite_dir is not None:
            baseline_counts = collect_local_sqlite_baseline_counts(sqlite_dir, domains)

    total_tables = sum(len(tbls) for tbls in baseline_counts.values())
    total_rows = sum(sum(tbls.values()) for tbls in baseline_counts.values())

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "target": target,
        "git_sha": common.git_head_sha(),
        "freeze_started_at_utc": freeze_started_at_utc,
        "t0_utc": t0_utc,
        "domains": list(domains),
        "pre_freeze_routing": pre_freeze_routing,
        "window_kind": spec86_deadlines["window_kind"],
        "abort_deadline_tw": spec86_deadlines["abort_deadline_tw"],
        "unfreeze_deadline_tw": spec86_deadlines["unfreeze_deadline_tw"],
        "emergency_override": bool(emergency_override),
        "wei_approval_ref": (str(wei_approval_ref).strip() if emergency_override and wei_approval_ref else None),
        "start_window_check": start_window_info,
        "planned_pause_retention_jobs_10": active_ret_10,
        "dormant_retention_jobs_8_verified_paused": dormant_ret_8,
        "planned_pause_write_scheduler_count": len(write_schedulers),
        "original_job_states": original_job_states,
        "already_paused_skipped": already_paused_skipped,
        "paused_retention_jobs": paused_retention_verified,
        "paused_write_schedulers": paused_write_verified,
        "admin_write_freeze_verified": admin_write_freeze_verified,
        "pre_flag_queue_verified_empty": pre_flag_queue_verified_empty,
        "pre_flag_queue_backlog": pre_flag_queue_backlog,
        "queue_drain_mode": queue_drain_mode,
        "queue_drain_timeout_sec": eff_drain_timeout,
        "queue_delivery": queue_delivery_info,
        "quiet_write_window_sec": eff_quiet_window_sec,
        "quiet_write_verified": bool(apply and eff_quiet_window_sec > 0.0),
        "write_freeze_flag_written_before_probe": write_freeze_flag_written_before_probe,
        "write_freeze_version": freeze_version if write_freeze_flag_written_before_probe else None,
        "write_freeze_propagation_wait_sec": write_freeze_waited_sec,
        "writer_probe_counts": writer_probe_counts,
        "in_flight_drained": bool(apply),
        "drain_polls": drain_polls,
        "drain_elapsed_sec": drain_elapsed_sec,
        "baseline_summary": {
            "domain_count": len(baseline_counts),
            "table_count": total_tables,
            "total_rows": total_rows,
        },
        "baseline_row_counts": baseline_counts,
        "baseline_table_digests": baseline_digests,
        "elapsed_sec": round(time.monotonic() - t_start, 4),
        "status": "FROZEN_OK" if apply else "PLAN_OK",
    }

    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    return receipt


def _any_domain_on_pg(kv_get: Callable[[str], str | None]) -> bool:
    """True unless every cutover domain is known to be on D1 (unset means D1, as the services read it)."""
    for domain in common.CUTOVER_DOMAIN_ORDER:
        raw = kv_get(common.ROUTING_KEY_PREFIX + domain)
        try:
            if raw and json.loads(raw)["mode"] not in ("d1_only", "dual_write_read_d1"):
                return True
        except (KeyError, TypeError, ValueError):
            return True
    return False


def run_unfreeze_writes(
    *,
    freeze_receipt: Mapping[str, Any],
    target: str = "local",
    apply: bool = False,
    go: bool = False,
    include_resumable_retention_8: bool = True,
    scheduler_state_file: Path | None = None,
    scheduler_json: Path | None = None,
    location: str = "asia-east1",
    list_scheduler_states_fn: Callable[[], Mapping[str, str]] | None = None,
    resume_fn: Callable[[str], None] | None = None,
    queue_delivery_controller: Any = None,
    alert_fn: Callable[[Mapping[str, Any]], Any] | None = None,
    kv_put: Callable[[str, str], None] | None = None,
    kv_get: Callable[[str], str | None] | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    queue_replay_timeout_sec: float = EMERGENCY_ROLLBACK_QUEUE_DRAIN_TIMEOUT_SEC,
    pg_dsn: str | None = None,
    formal_proxy_port: int | None = None,
    verify_cutover_migrations_fn: Callable[[], Mapping[str, Any]] | None = None,
    now_utc: dt.datetime | None = None,
    deadline_tw: str | None = None,
    emergency_sell_restore: bool | None = None,
    read_holiday: Callable[[str], str | None] | None = None,
    official_closures: Sequence[str] | frozenset[str] | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """SA #9 / CR #17 / SPEC §8.5: Restore ONLY originally-ENABLED jobs, resume Cloudflare Queue delivery
    with readback verification, and verify DLQ delta == 0!

    NEVER enables:
      - `HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS` (`r2-retention-sweep`, `orphan-reachability-gc`)
      - `DORMANT_RETENTION_JOBS_8`
      - Any job whose saved `original_job_states[jid]` != `"ENABLED"` (e.g. `pg-mirror-catchup`)
      - `DO_NOT_RESTORE_AFTER_CUTOVER_JOBS` while any domain is routed to PG. After an aborted freeze or a
        rollback every domain is on D1, and they come back like any other job.
    """
    common.require_explicit_go(target, apply, go, "p5_freeze_writes:unfreeze")

    if freeze_receipt.get("schema_version") != SCHEMA_VERSION:
        raise UnfreezeError(f"Invalid freeze receipt schema_version: {freeze_receipt.get('schema_version')!r}")
    orig_states = freeze_receipt.get("original_job_states")
    if not isinstance(orig_states, Mapping) or not orig_states:
        raise UnfreezeError("Freeze receipt missing original_job_states; refusing blind restore")

    t_start = time.monotonic()
    hold_set = set(common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS)
    dormant_set = set(common.DORMANT_RETENTION_JOBS_8)
    ret8_set = set(common.RESUMABLE_RETENTION_JOBS_8)

    # Determine exact restore candidates: ONLY originally ENABLED jobs that were paused by freeze!
    paused_all = set(freeze_receipt.get("paused_before_failure") or ()) | set(
        freeze_receipt.get("paused_write_schedulers") or ()
    ) | set(freeze_receipt.get("paused_retention_jobs") or ())
    if freeze_receipt.get("status") == "FREEZE_INCOMPLETE":
        # A killed freeze never wrote its last pauses down; resuming a running job changes nothing.
        paused_all = set(orig_states)
    paused_targets = paused_all if include_resumable_retention_8 else paused_all - ret8_set

    if kv_get is not None:
        after_cutover = _any_domain_on_pg(kv_get)
    else:  # Routing unknown: only an unfinished freeze proves the cutover never happened.
        after_cutover = target == "prod" and freeze_receipt.get("status") != "FREEZE_INCOMPLETE"
    jobs_to_restore: list[str] = []
    originally_enabled_not_restored: list[str] = []
    kept_paused_originally_paused: list[str] = []
    kept_paused_hold_and_dormant: list[str] = []

    for jid in sorted(orig_states.keys()):
        st = str(orig_states[jid]).strip().upper()
        if jid in hold_set or jid in dormant_set:
            kept_paused_hold_and_dormant.append(jid)
            continue
        if st != "ENABLED":
            kept_paused_originally_paused.append(jid)
            continue
        if after_cutover and jid in common.DO_NOT_RESTORE_AFTER_CUTOVER_JOBS:
            originally_enabled_not_restored.append(jid)
            continue
        if jid in paused_targets:
            jobs_to_restore.append(jid)

    # SPEC §8.6 v3 #2: At/after 08:00 TW on a trading day (or explicit emergency_sell_restore),
    # restore intraday-check, intraday-check-close-window, eod-exit FIRST before other schedulers!
    check_now_dt = now_utc or common.utc_now_dt()
    if check_now_dt.tzinfo is None:
        check_now_dt = check_now_dt.replace(tzinfo=dt.timezone.utc)
    check_now_tw = check_now_dt.astimezone(common.TAIPEI_TZ)
    is_emergency_sell_window = (
        bool(emergency_sell_restore)
        if emergency_sell_restore is not None
        else (
            common.is_tw_trading_day(
                check_now_tw.date(),
                official_closures=official_closures,
                read_holiday=read_holiday or kv_get,
            )
            and (check_now_tw.hour, check_now_tw.minute) >= common.SPEC86_EMERGENCY_SELL_RESTORE_HM
            and (check_now_tw.hour, check_now_tw.minute) < common.SPEC86_TRADING_DAY_START_HM
        )
    )
    emergency_sell_priority_restored_first: list[str] = []
    if is_emergency_sell_window:
        priority_list = [j for j in common.EMERGENCY_SELL_PRIORITY_SCHEDULERS if j in jobs_to_restore]
        priority_set = set(priority_list)
        jobs_to_restore = priority_list + [j for j in jobs_to_restore if j not in priority_set]
        emergency_sell_priority_restored_first = list(priority_list)

    # SPEC §8.6 v3 #2: Compute dynamic restore deadline (no longer hardcoded to 2027-01-10 20:00 TW!).
    eff_deadline_tw = deadline_tw
    if eff_deadline_tw is None:
        saved_dl = freeze_receipt.get("unfreeze_deadline_tw")
        if isinstance(saved_dl, str) and saved_dl.strip():
            eff_deadline_tw = saved_dl.strip()
        else:
            started_ref = freeze_receipt.get("freeze_started_at_utc") or freeze_receipt.get("t0_utc")
            if isinstance(started_ref, str) and started_ref.strip():
                try:
                    eff_deadline_tw = common.compute_spec86_deadlines(
                        common.parse_utc_iso(started_ref),
                        official_closures=official_closures,
                        read_holiday=read_holiday or kv_get,
                    )["unfreeze_deadline_tw"]
                except ValueError:
                    eff_deadline_tw = common.SCHEDULER_RESTORE_DEADLINE_TW
            else:
                eff_deadline_tw = common.SCHEDULER_RESTORE_DEADLINE_TW
    deadline_tw = eff_deadline_tw

    must_stay_paused = kept_paused_hold_and_dormant + kept_paused_originally_paused + originally_enabled_not_restored
    restored_verified: list[str] = []
    resumed_so_far: list[str] = []
    queue_resume_info: dict[str, Any] = {
        "queues": list(common.CLOUDFLARE_QUEUES_TO_PAUSE),
        "delivery_resumed_verified": False,
        "post_resume_backlog": {},
        "dlq_counts_after": {},
        "dlq_delta_by_queue": {},
        "held_messages_processed": False,
        "dlq_delta_zero": True,
        "dlq_queues_to_replay": [],
    }

    def _write_unfreeze_incomplete(error: str, *, status_label: str = "UNFREEZE_INCOMPLETE", extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
        remaining = [j for j in jobs_to_restore if j not in resumed_so_far]
        doc: dict[str, Any] = {
            "schema_version": UNFREEZE_SCHEMA_VERSION,
            "mode": "apply",
            "target": target,
            "git_sha": common.git_head_sha(),
            "completed_at_utc": common.utc_now_iso(),
            "restore_deadline_tw": deadline_tw,
            "planned_restore_jobs": jobs_to_restore,
            "resumed_before_failure": resumed_so_far,
            "remaining_to_restore": remaining,
            "restored_verified_jobs": restored_verified,
            "kept_paused_originally_paused": kept_paused_originally_paused,
            "kept_paused_hold_and_dormant": kept_paused_hold_and_dormant,
            "originally_enabled_not_restored": originally_enabled_not_restored,
            "queue_delivery_resume": queue_resume_info,
            "error": common.sanitize_text(error)[:200],
            "elapsed_sec": round(time.monotonic() - t_start, 4),
            "status": status_label,
        }
        if extra:
            doc.update(dict(extra))
        if out_path is not None:
            common.atomic_write_json(out_path, doc)
        return doc

    # SA #3 (12/28) + CR r7 A1 (12/31): Post-cutover unfreeze MUST verify BOTH sv_compat/0004 and sv_compat/0005
    # against live PG BEFORE unfreezing any writer or queue. Missing PG connection info in formal mode is REFUSED
    # (never skipped silently!), and connection failures write a receipt BEFORE raising!
    cutover_migrations_check: dict[str, Any] | None = None
    if apply and after_cutover:
        try:
            if verify_cutover_migrations_fn is not None:
                cutover_migrations_check = dict(verify_cutover_migrations_fn())
            else:
                eff_dsn = (pg_dsn or os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_PG_DSN") or "").strip()
                if not eff_dsn and formal_proxy_port is not None:
                    import p5_export_import as exp_imp

                    eff_dsn = exp_imp._build_formal_proxy_dsn(formal_proxy_port, common.PROD_FORMAL_DB_NAME)
                if eff_dsn:
                    import p5_prior_day_health_check as health_mod

                    cutover_migrations_check = health_mod.verify_pre_unfreeze_required_migrations(eff_dsn)
                elif target == "prod":
                    cutover_migrations_check = {
                        "ok": False,
                        "missing": ["sv_compat/0004_retention_autovacuum_tuning.sql", "sv_compat/0005_p5_cutover_changelog_triggers.sql"],
                        "mismatched": [],
                        "error": "missing_pg_connection_info_pass_formal_proxy_port",
                    }
        except Exception as mig_exc:
            cutover_migrations_check = {
                "ok": False,
                "missing": [],
                "mismatched": [],
                "error": f"pg_migration_check_connection_error:{type(mig_exc).__name__}",
            }
        if cutover_migrations_check is not None and cutover_migrations_check.get("ok") is not True:
            mig_err = (
                f"UNFREEZE_REQUIRED_MIGRATIONS_MISSING: missing={cutover_migrations_check.get('missing')} "
                f"mismatched={cutover_migrations_check.get('mismatched')} "
                f"error={cutover_migrations_check.get('error')}"
            )
            _write_unfreeze_incomplete(
                mig_err,
                status_label="UNFREEZE_REQUIRED_MIGRATIONS_MISSING",
                extra={"cutover_migrations_check": cutover_migrations_check},
            )
            raise UnfreezeError(mig_err)

    if apply:
        try:
            if kv_put is not None:
                # Flag first: jobs resumed under a live flag are skipped by the services and lose that run.
                kv_put(common.WRITE_FREEZE_KV_KEY, json.dumps({"frozen": False, "at": common.utc_now_iso()}))
                if kv_get is not None:
                    rb_wf = json.loads(kv_get(common.WRITE_FREEZE_KV_KEY) or "{}")
                    if rb_wf.get("frozen") is not False:
                        raise UnfreezeError("admin_write_unfreeze_kv_readback_failed")
                if target == "prod":
                    sleeper(PROD_WRITE_FREEZE_PROPAGATION_WAIT_SEC)
            if target == "local":
                if scheduler_state_file is None or not scheduler_state_file.exists():
                    raise ValueError("--scheduler-state-file is required for local unfreeze")
                state = json.loads(scheduler_state_file.read_text(encoding="utf-8"))
                jobs_map = state.setdefault("jobs", {})
                try:
                    for jid in jobs_to_restore:
                        if resume_fn is not None:
                            resume_fn(jid)
                        jobs_map[jid] = "ENABLED"
                        resumed_so_far.append(jid)
                except Exception:
                    state["updated_at"] = common.utc_now_iso()
                    common.atomic_write_json(scheduler_state_file, state)
                    raise
                for jid in must_stay_paused:
                    jobs_map[jid] = "PAUSED"
                state["admin_write_freeze"] = False
                state["updated_at"] = common.utc_now_iso()
                common.atomic_write_json(scheduler_state_file, state)

                rb = json.loads(scheduler_state_file.read_text(encoding="utf-8")).get("jobs", {})
                for jid in jobs_to_restore:
                    if rb.get(jid) != "ENABLED":
                        raise UnfreezeError(f"unfreeze_readback_failed:not_enabled:{jid}")
                    restored_verified.append(jid)
                for jid in must_stay_paused:
                    if rb.get(jid) != "PAUSED":
                        raise UnfreezeError(f"unfreeze_readback_failed:must_stay_paused:{jid}")
            elif target == "prod":
                resumer = resume_fn or (lambda jid: resume_job_gcloud(jid, location=location))
                list_fn = list_scheduler_states_fn or (lambda: list_scheduler_states_gcloud(location=location))
                for jid in jobs_to_restore:
                    resumer(jid)
                    resumed_so_far.append(jid)
                rb = dict(list_fn())
                for jid in jobs_to_restore:
                    if str(rb.get(jid) or "").upper() != "ENABLED":
                        raise UnfreezeError(f"unfreeze_readback_failed:not_enabled:{jid}")
                    restored_verified.append(jid)
                for jid in must_stay_paused:
                    if str(rb.get(jid) or "").upper() == "ENABLED":
                        raise UnfreezeError(f"unfreeze_readback_failed:must_stay_paused:{jid}")

                # SPEC §8.5 #2 & #4: Resume delivery on BOTH Cloudflare Queues & read back `delivery_paused == False`,
                # then verify DLQ delta == 0; alert on resume failure or any DLQ increase!
                eff_q_ctrl = queue_delivery_controller if queue_delivery_controller is not None else CloudflareQueueDeliveryController()
                q_names = tuple(getattr(eff_q_ctrl, "queues", common.CLOUDFLARE_QUEUES_TO_PAUSE))
                queue_resume_info["queues"] = list(q_names)
                dlq_before = dict((freeze_receipt.get("queue_delivery") or {}).get("dlq_counts_before") or {})
                try:
                    for qname in q_names:
                        eff_q_ctrl.resume_delivery(qname)
                    # A message reaches the DLQ only after it is delivered and fails, so the DLQ is read once the
                    # messages held during the freeze are gone.
                    drain_deadline = clock() + queue_replay_timeout_sec
                    final_status: dict[str, Mapping[str, Any]] = {}
                    while True:
                        for qname in q_names:
                            st_after = eff_q_ctrl.read_delivery_status(qname)
                            if not isinstance(st_after, Mapping) or st_after.get("delivery_paused") is not False:
                                raise UnfreezeError(
                                    f"queue_resume_readback_failed:{qname}:delivery_paused={st_after.get('delivery_paused') if isinstance(st_after, Mapping) else None!r}"
                                )
                            left = st_after.get("backlog_count")
                            if isinstance(left, bool) or not isinstance(left, int) or left < 0:
                                raise UnfreezeError(f"queue_backlog_readback_invalid:{qname}")
                            queue_resume_info["post_resume_backlog"][qname] = left
                            final_status[qname] = st_after
                        queue_resume_info["delivery_resumed_verified"] = True
                        pending = {q: n for q, n in queue_resume_info["post_resume_backlog"].items() if n > 0}
                        if not pending or clock() >= drain_deadline:
                            break
                        sleeper(PROD_DRAIN_POLL_INTERVAL_SEC)
                    queue_resume_info["held_messages_processed"] = not pending
                    for qname in q_names:
                        st_after = final_status[qname]
                        dlq_name = st_after.get("dlq_name") or common.CLOUDFLARE_QUEUE_DLQ_MAP.get(qname)
                        if dlq_name:
                            after_cnt = st_after.get("dlq_backlog_count")
                            if isinstance(after_cnt, bool) or not isinstance(after_cnt, int) or after_cnt < 0:
                                raise UnfreezeError(f"queue_dlq_readback_invalid:{dlq_name}")
                            queue_resume_info["dlq_counts_after"][str(dlq_name)] = after_cnt
                            if not dlq_before and freeze_receipt.get("status") == "FREEZE_INCOMPLETE":
                                continue  # that freeze stopped before it reached the queues
                            if str(dlq_name) not in dlq_before:
                                raise UnfreezeError(f"queue_dlq_baseline_missing:{dlq_name}")
                            before_cnt = int(dlq_before[str(dlq_name)])
                            delta = after_cnt - before_cnt
                            queue_resume_info["dlq_delta_by_queue"][str(dlq_name)] = delta
                            if delta > 0:
                                queue_resume_info["dlq_delta_zero"] = False
                                queue_resume_info["dlq_queues_to_replay"].append(
                                    {"queue": qname, "dlq": str(dlq_name), "delta": delta}
                                )
                except Exception as qexc:
                    inc_doc = _write_unfreeze_incomplete(str(qexc), extra={"queue_resume_failed": True, "escalate_to": "Wei"})
                    _deliver_alert(alert_fn, inc_doc)
                    raise UnfreezeError(f"UNFREEZE_QUEUE_RESUME_FAILED: {common.sanitize_text(str(qexc))[:160]}") from qexc

                if not queue_resume_info["dlq_delta_zero"]:
                    dlq_err = f"SPEC §8.5 DLQ increased after queue resume: {queue_resume_info['dlq_queues_to_replay']}"
                    inc_doc = _write_unfreeze_incomplete(
                        dlq_err,
                        status_label="UNFREEZE_DLQ_INCREASED",
                        extra={"escalation_required": True, "escalate_to": "Wei"},
                    )
                    _deliver_alert(alert_fn, inc_doc)
                    raise UnfreezeError(f"UNFREEZE_DLQ_INCREASED: {dlq_err}")
                if not queue_resume_info["held_messages_processed"]:
                    # Writers and delivery are already back; run the same command again to repeat only this check.
                    inc_doc = _write_unfreeze_incomplete(
                        f"queues still hold messages after {queue_replay_timeout_sec:g}s: {pending}",
                        status_label="UNFREEZE_QUEUE_BACKLOG_PENDING",
                        extra={"escalation_required": True, "escalate_to": "Wei"},
                    )
                    _deliver_alert(alert_fn, inc_doc)
                    raise UnfreezeError(f"UNFREEZE_QUEUE_BACKLOG_PENDING: {pending}")
            else:
                raise ValueError(f"Unsupported target: {target!r}")
        except Exception as exc:
            if not str(exc).startswith(("UNFREEZE_QUEUE_RESUME_FAILED", "UNFREEZE_DLQ_INCREASED", "UNFREEZE_QUEUE_BACKLOG_PENDING")):
                _write_unfreeze_incomplete(str(exc))
            if isinstance(exc, UnfreezeError):
                raise
            raise UnfreezeError(
                f"UNFREEZE_INCOMPLETE: resumed={len(resumed_so_far)}/{len(jobs_to_restore)} "
                f"failed={common.sanitize_text(str(exc))[:140]}"
            ) from exc

    completed_dt = now_utc or common.utc_now_dt()
    if completed_dt.tzinfo is None:
        completed_dt = completed_dt.replace(tzinfo=dt.timezone.utc)
    deadline_dt = common.parse_utc_iso(deadline_tw)
    before_deadline = completed_dt <= deadline_dt

    status = "PLAN_OK"
    if apply:
        status = "UNFROZEN_OK" if before_deadline else "UNFROZEN_DEADLINE_MISSED"

    # SPEC §8.6 v3 #9: Compute every scheduled job missed during [freeze_started, unfreeze_completed],
    # excluding §8.3 do-not-restore / hold / dormant jobs (e.g. weekly-cleanup).
    missed_jobs_to_backfill: list[dict[str, Any]] = []
    freeze_start_ref = freeze_receipt.get("freeze_started_at_utc") or freeze_receipt.get("t0_utc")
    if isinstance(freeze_start_ref, str) and freeze_start_ref.strip():
        try:
            sched_jobs = common.load_scheduler_jobs(scheduler_json)
            missed_jobs_to_backfill = common.compute_missed_scheduled_jobs(
                freeze_start_ref,
                completed_dt,
                sched_jobs,
                exclude_do_not_restore=True,
                original_job_states=orig_states,
            )
        except Exception:
            missed_jobs_to_backfill = []

    receipt: dict[str, Any] = {
        "schema_version": UNFREEZE_SCHEMA_VERSION,
        "mode": "apply" if apply else "plan",
        "target": target,
        "git_sha": common.git_head_sha(),
        "completed_at_utc": completed_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "restore_deadline_tw": deadline_tw,
        "completed_before_deadline": before_deadline,
        "planned_restore_jobs": jobs_to_restore,
        "restored_verified_jobs": restored_verified,
        "emergency_sell_priority_restored_first": emergency_sell_priority_restored_first,
        "kept_paused_originally_paused": kept_paused_originally_paused,
        "kept_paused_hold_and_dormant": kept_paused_hold_and_dormant,
        "originally_enabled_not_restored": originally_enabled_not_restored,
        "missed_jobs_to_backfill": missed_jobs_to_backfill,
        "cutover_migrations_check": cutover_migrations_check,
        "queue_delivery_resume": queue_resume_info,
        "elapsed_sec": round(time.monotonic() - t_start, 4),
        "status": status,
    }
    common.assert_receipt_clean(receipt)
    if out_path is not None:
        common.atomic_write_json(out_path, receipt)
    if apply and not before_deadline:
        raise UnfreezeDeadlineMissedError(
            f"UNFROZEN_DEADLINE_MISSED: completed_at={receipt['completed_at_utc']} > deadline={deadline_tw}"
        )
    return receipt


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="P5 Tool 1: Freeze all writers & 10 active retention jobs (saving original states), drain in-flight batches, or restore originally-enabled jobs."
    )
    mode_grp = p.add_mutually_exclusive_group()
    mode_grp.add_argument("--plan", action="store_true", help="Dry-run plan only (default; 0 mutations)")
    mode_grp.add_argument("--apply", action="store_true", help="Execute freeze/drain or restore")
    p.add_argument("--restore-from-receipt", type=Path, default=None, help="Restore ONLY originally-enabled jobs saved in a freeze receipt (SA #9)")
    p.add_argument("--no-resume-retention-8", action="store_true", help="During restore, skip the 8 resumable retention jobs")
    p.add_argument("--target", choices=("local", "prod"), default="local")
    p.add_argument("--go", action="store_true", help="Explicit Wei-go confirmation required for --target prod --apply")
    p.add_argument(
        "--domains",
        default=",".join(common.CUTOVER_DOMAIN_ORDER),
        help="Comma-separated domains (default: core,market,research,execution,ops,paper)",
    )
    p.add_argument("--scheduler-json", type=Path, default=None)
    p.add_argument("--scheduler-state-file", type=Path, default=None)
    p.add_argument("--sqlite-dir", type=Path, default=None)
    p.add_argument("--baseline-counts-file", type=Path, default=None)
    p.add_argument("--location", default="asia-east1")
    p.add_argument("--drain-timeout-sec", type=float, default=EMERGENCY_ROLLBACK_QUEUE_DRAIN_TIMEOUT_SEC)
    p.add_argument(
        "--allow-nonempty-queue-before-flag",
        action="store_true",
        help="Retained for compatibility; SPEC §8.5 always uses Cloudflare Queues pause-delivery + 60s quiet-write check",
    )
    p.add_argument(
        "--queue-drain-timeout-sec",
        type=float,
        default=None,
        help="Max seconds to wait for active writers + 60s quiet writes (default & max: 900s = 15 min)",
    )
    p.add_argument(
        "--quiet-write-window-sec",
        type=float,
        default=None,
        help="Consecutive seconds with 0 new writes required before confirming freeze (SPEC §8.5: >=60s in prod)",
    )
    p.add_argument(
        "--write-freeze-wait-sec",
        type=float,
        default=None,
        help="Seconds to wait after writing db:maintenance:write_freeze (default: 120s in prod, 0s in local)",
    )
    p.add_argument("--worker-freeze-status-url", default=None)
    p.add_argument("--controller-freeze-status-url", default=None)
    p.add_argument("--gateway-freeze-status-url", default=None)
    p.add_argument(
        "--ops-tickets-pg-dsn",
        default=None,
        help="Optional PG DSN for ops.scheduler_execution_tickets_v1 check (used during rollback freeze when ops is on PG; omit on cutover freeze to check ops D1)",
    )
    p.add_argument(
        "--pg-dsn",
        default=None,
        help="SA #3: Local PG DSN for pre-unfreeze verification that both sv_compat/0004 and sv_compat/0005 are applied.",
    )
    p.add_argument(
        "--formal-proxy-port",
        type=int,
        default=None,
        help="CR r7 A1: Formal Cloud SQL Auth Proxy port for pre-unfreeze 0004/0005 verification (no password on CLI).",
    )
    p.add_argument(
        "--emergency-early-freeze",
        action="store_true",
        help="SPEC §8.6 v3 #5: Allow freeze outside 13:45-18:00 TW ONLY with explicit --wei-approval-ref (writes emergency:true to KV).",
    )
    p.add_argument(
        "--wei-approval-ref",
        default=None,
        help="SPEC §8.6 v3 #5: Wei's explicit approval reference required when --emergency-early-freeze is set.",
    )
    p.add_argument("--out", type=Path, default=None, help="Output redacted receipt JSON path")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        kv_get: Callable[[str], str | None] | None = None
        kv_put: Callable[[str, str], None] | None = None
        if args.target == "prod" and args.apply:
            import pg_native_routing_switch as switch_mod

            kv_get, kv_put = switch_mod._build_kv_get_put("prod", None)

        alert_fn = send_wei_alert_discord if args.target == "prod" else None
        if args.restore_from_receipt is not None:
            freeze_receipt = json.loads(args.restore_from_receipt.read_text(encoding="utf-8"))
            receipt = run_unfreeze_writes(
                freeze_receipt=freeze_receipt,
                target=args.target,
                apply=bool(args.apply),
                go=bool(args.go),
                include_resumable_retention_8=not args.no_resume_retention_8,
                scheduler_state_file=args.scheduler_state_file,
                location=args.location,
                alert_fn=alert_fn,
                kv_put=kv_put,
                kv_get=kv_get,
                pg_dsn=args.pg_dsn,
                formal_proxy_port=args.formal_proxy_port,
                scheduler_json=args.scheduler_json,
                out_path=args.out,
            )
        else:
            if (
                args.target == "prod"
                and args.apply
                and args.quiet_write_window_sec is not None
                and args.quiet_write_window_sec < PROD_QUIET_WRITES_WINDOW_SEC
            ):
                raise ValueError("REFUSED (SPEC §8.5): prod --quiet-write-window-sec must be >= 60s")
            domains = [d.strip() for d in args.domains.split(",") if d.strip()]
            receipt = run_freeze_writes(
                domains=domains,
                target=args.target,
                apply=bool(args.apply),
                go=bool(args.go),
                scheduler_json=args.scheduler_json,
                scheduler_state_file=args.scheduler_state_file,
                sqlite_dir=args.sqlite_dir,
                baseline_counts_file=args.baseline_counts_file,
                location=args.location,
                drain_timeout_sec=args.drain_timeout_sec,
                allow_nonempty_queue_before_flag=True,
                queue_drain_timeout_sec=args.queue_drain_timeout_sec,
                quiet_write_window_sec=args.quiet_write_window_sec,
                write_freeze_propagation_wait_sec=args.write_freeze_wait_sec,
                worker_status_url=args.worker_freeze_status_url,
                controller_status_url=args.controller_freeze_status_url,
                gateway_status_url=args.gateway_freeze_status_url,
                ops_tickets_pg_dsn=args.ops_tickets_pg_dsn,
                alert_fn=alert_fn,
                kv_put=kv_put,
                kv_get=kv_get,
                emergency_override=bool(args.emergency_early_freeze),
                wei_approval_ref=args.wei_approval_ref,
                out_path=args.out,
            )
        print(json.dumps(receipt, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
