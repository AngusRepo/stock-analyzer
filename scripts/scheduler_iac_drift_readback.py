#!/usr/bin/env python3
"""Read-only Cloud Scheduler IaC drift readback tool (Board #626 / #582).

Compares the combined desired scheduler inventory from:
  - infra/gcp-scheduler-jobs.json (managed Worker trigger jobs + deleteJobIds)
  - infra/gcp-runtime-scaling.json (runtime scaler schedules + delete_schedule_ids)
against live Cloud Scheduler jobs from either:
  - --live-json <file>   (fixture/test input)
  - --live-gcloud        (in-memory `gcloud scheduler jobs list --location=<region> --format=json`)

Security invariants (design.md D1.4):
  - Read-only: the only gcloud subcommand permitted is `scheduler jobs list`.
  - In-memory only: never writes files or temp files to disk.
  - Zero secret/host leakage: never prints header values, URI hosts, bodies,
    project IDs, tokens, or raw gcloud output to stdout or stderr.
"""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import urllib.parse
from pathlib import Path
from typing import Any

GCLOUD_ALLOWED_SUBCOMMAND: tuple[str, str, str] = ("scheduler", "jobs", "list")

_RETRY_FIELDS: tuple[str, ...] = (
    "retryCount",
    "maxRetryDuration",
    "minBackoffDuration",
    "maxBackoffDuration",
    "maxDoublings",
)

_DEFAULT_RETRY_CONFIG: dict[str, Any] = {
    "retryCount": 0,
    "maxRetryDuration": "0s",
    "minBackoffDuration": "5s",
    "maxBackoffDuration": "3600s",
    "maxDoublings": 5,
}

_INT_RETRY_FIELDS: frozenset[str] = frozenset({"retryCount", "maxDoublings"})
_FORBIDDEN_MANAGED_HTTP_FIELDS: tuple[str, ...] = ("body", "oauthToken", "oidcToken")
_FORBIDDEN_SCALER_HTTP_FIELDS: tuple[str, ...] = ("body", "oidcToken")


class _ReadbackError(RuntimeError):
    """Sanitized error raised by this tool using fixed safe error codes only."""


def _read_json_file(path: Path, label: str) -> Any:
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise _ReadbackError(f"failed_to_read_{label}") from exc
    try:
        return json.loads(raw)
    except json.JSONDecodeError as exc:
        raise _ReadbackError(f"invalid_json_{label}") from exc


def _normalize_retry_config(config: Any) -> dict[str, Any]:
    normalized = dict(_DEFAULT_RETRY_CONFIG)
    if not isinstance(config, dict):
        return normalized
    for field in _RETRY_FIELDS:
        value = config.get(field)
        if value is None or str(value) == "":
            continue
        if field in _INT_RETRY_FIELDS:
            try:
                normalized[field] = int(value)
            except (TypeError, ValueError):
                normalized[field] = str(value)
        else:
            normalized[field] = str(value)
    return normalized


def _build_managed_desired(manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    governance = manifest.get("governance") if isinstance(manifest.get("governance"), dict) else {}
    defaults = governance.get("defaults") if isinstance(governance.get("defaults"), dict) else {}
    default_state = str(defaults.get("desiredState") or "ENABLED")
    default_deadline = str(defaults.get("attemptDeadline") or "300s")
    default_retry = _normalize_retry_config(defaults.get("retryConfig"))
    manifest_tz = str(manifest.get("timeZone") or "")

    desired_by_id: dict[str, dict[str, Any]] = {}
    for definition in manifest.get("jobs") or []:
        if not isinstance(definition, dict) or not definition.get("id"):
            continue
        job_id = str(definition["id"])
        task = str(definition.get("task") or "")
        uri_path = str(definition.get("uriPath") or f"/api/admin/trigger/{task}")
        uri_query = str(definition.get("query") or "")

        retry = dict(default_retry)
        explicit_retry = definition.get("retryConfig")
        if explicit_retry is not None:
            retry = _normalize_retry_config(explicit_retry)

        legacy_retry_count = definition.get("maxRetryAttempts")
        if legacy_retry_count is not None and str(legacy_retry_count) != "":
            retry["retryCount"] = int(legacy_retry_count)
        for src_key, dst_key in (
            ("maxRetryDuration", "maxRetryDuration"),
            ("minBackoff", "minBackoffDuration"),
            ("maxBackoff", "maxBackoffDuration"),
            ("maxDoublings", "maxDoublings"),
        ):
            val = definition.get(src_key)
            if val is not None and str(val) != "":
                retry[dst_key] = int(val) if dst_key in _INT_RETRY_FIELDS else str(val)

        custom_headers = definition.get("headers") if isinstance(definition.get("headers"), dict) else {}
        header_names = {"authorization"} | {str(k).lower() for k in custom_headers.keys()}

        desired_by_id[job_id] = {
            "state": str(definition.get("desiredState") or default_state),
            "schedule": str(definition.get("schedule") or ""),
            "timeZone": str(definition.get("timeZone") or manifest_tz),
            "description": str(definition.get("description") or ""),
            "attemptDeadline": str(definition.get("attemptDeadline") or default_deadline),
            "retryConfig": retry,
            "uri_path": uri_path,
            "uri_query": uri_query,
            "httpMethod": "POST",
            "header_names": header_names,
        }
    return desired_by_id


def _build_scaler_desired(scaling: dict[str, Any]) -> dict[str, dict[str, Any]]:
    project_id = str(scaling.get("project_id") or "")
    timezone = str(scaling.get("timezone") or "")
    scaler_sa = str(scaling.get("scaler_service_account") or "")

    desired_by_id: dict[str, dict[str, Any]] = {}
    for entry in scaling.get("schedules") or []:
        if not isinstance(entry, dict) or not entry.get("name"):
            continue
        sched_id = str(entry["name"])
        target_job = str(entry.get("job") or "")
        uri_path = (
            f"/apis/run.googleapis.com/v1/namespaces/{project_id}/jobs/{target_job}:run"
            if project_id
            else f"/jobs/{target_job}:run"
        )
        desired_by_id[sched_id] = {
            "state": "ENABLED",
            "schedule": str(entry.get("cron") or ""),
            "timeZone": timezone,
            "uri_path": uri_path,
            "uri_query": "",
            "httpMethod": "POST",
            "oauth_sa": scaler_sa,
            "has_project_id": bool(project_id),
        }
    return desired_by_id


def _extract_job_id(job: dict[str, Any]) -> str:
    name = str(job.get("name") or "").strip()
    if "/jobs/" in name:
        return name.rsplit("/jobs/", 1)[1].strip()
    return str(job.get("id") or "").strip()


def _parse_live_jobs_payload(raw_json: str) -> list[dict[str, Any]]:
    try:
        parsed = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        raise _ReadbackError("invalid_live_json") from exc

    if isinstance(parsed, dict) and isinstance(parsed.get("jobs"), list):
        items = parsed["jobs"]
    elif isinstance(parsed, list):
        items = parsed
    else:
        raise _ReadbackError("invalid_live_jobs_shape")

    return [item for item in items if isinstance(item, dict)]


def _load_live_jobs_from_gcloud(location: str, project: str | None = None) -> list[dict[str, Any]]:
    if not location or not re.fullmatch(r"[a-z0-9-]+", location):
        raise _ReadbackError("invalid_location")
    cmd = ["gcloud", *GCLOUD_ALLOWED_SUBCOMMAND, f"--location={location}", "--format=json"]
    if project:
        if not re.fullmatch(r"[a-z0-9-]+", project):
            raise _ReadbackError("invalid_project")
        cmd.append(f"--project={project}")
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise _ReadbackError(f"gcloud_scheduler_jobs_list_failed:exit={proc.returncode}")
    return _parse_live_jobs_payload(proc.stdout)


def _is_non_empty_field(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return value != ""
    if isinstance(value, (dict, list)):
        return len(value) > 0
    return True


def _diff_managed_job(actual: dict[str, Any], desired: dict[str, Any]) -> list[str]:
    drifts: list[str] = []
    if str(actual.get("state") or "") != desired["state"]:
        drifts.append("state")
    if str(actual.get("schedule") or "") != desired["schedule"]:
        drifts.append("schedule")
    if str(actual.get("timeZone") or "") != desired["timeZone"]:
        drifts.append("timeZone")
    if str(actual.get("description") or "") != desired["description"]:
        drifts.append("description")
    if str(actual.get("attemptDeadline") or "") != desired["attemptDeadline"]:
        drifts.append("attemptDeadline")

    actual_retry = _normalize_retry_config(actual.get("retryConfig"))
    desired_retry = desired["retryConfig"]
    if any(str(actual_retry[f]) != str(desired_retry[f]) for f in _RETRY_FIELDS):
        drifts.append("retryConfig")

    http_target = actual.get("httpTarget") if isinstance(actual.get("httpTarget"), dict) else {}
    parsed_uri = urllib.parse.urlsplit(str(http_target.get("uri") or ""))
    if parsed_uri.path != desired["uri_path"]:
        drifts.append("uri_path")
    if parsed_uri.query != desired["uri_query"]:
        drifts.append("uri_query")
    if str(http_target.get("httpMethod") or "") != desired["httpMethod"]:
        drifts.append("httpMethod")

    for forbidden in _FORBIDDEN_MANAGED_HTTP_FIELDS:
        if _is_non_empty_field(http_target.get(forbidden)):
            drifts.append(f"httpTarget.{forbidden}")

    actual_headers = http_target.get("headers") if isinstance(http_target.get("headers"), dict) else {}
    actual_header_names = {str(k).lower() for k in actual_headers.keys()} - {"user-agent"}
    if actual_header_names != desired["header_names"]:
        drifts.append("headers")

    return drifts


def _diff_scaler_job(actual: dict[str, Any], desired: dict[str, Any]) -> list[str]:
    drifts: list[str] = []
    if str(actual.get("state") or "") != desired["state"]:
        drifts.append("state")
    if str(actual.get("schedule") or "") != desired["schedule"]:
        drifts.append("schedule")
    if str(actual.get("timeZone") or "") != desired["timeZone"]:
        drifts.append("timeZone")

    http_target = actual.get("httpTarget") if isinstance(actual.get("httpTarget"), dict) else {}
    parsed_uri = urllib.parse.urlsplit(str(http_target.get("uri") or ""))
    if desired["has_project_id"]:
        if parsed_uri.path != desired["uri_path"]:
            drifts.append("uri_path")
    elif not parsed_uri.path.endswith(desired["uri_path"]):
        drifts.append("uri_path")
    if parsed_uri.query != desired["uri_query"]:
        drifts.append("uri_query")
    if str(http_target.get("httpMethod") or "") != desired["httpMethod"]:
        drifts.append("httpMethod")

    oauth = http_target.get("oauthToken") if isinstance(http_target.get("oauthToken"), dict) else {}
    if desired["oauth_sa"] and str(oauth.get("serviceAccountEmail") or "") != desired["oauth_sa"]:
        drifts.append("oauthToken")
    elif not desired["oauth_sa"] and not _is_non_empty_field(oauth):
        drifts.append("oauthToken")

    for forbidden in _FORBIDDEN_SCALER_HTTP_FIELDS:
        if _is_non_empty_field(http_target.get(forbidden)):
            drifts.append(f"httpTarget.{forbidden}")

    return drifts


def compare_scheduler_inventory(
    manifest: dict[str, Any],
    scaling: dict[str, Any],
    live_jobs: list[dict[str, Any]],
) -> dict[str, Any]:
    managed_desired = _build_managed_desired(manifest)
    scaler_desired = _build_scaler_desired(scaling)

    declared_active = set(managed_desired) | set(scaler_desired)
    delete_job_ids = {str(x).strip() for x in (manifest.get("deleteJobIds") or []) if str(x).strip()}
    delete_schedule_ids = {str(x).strip() for x in (scaling.get("delete_schedule_ids") or []) if str(x).strip()}
    legacy_job_ids = {
        str(lid).strip()
        for defn in (manifest.get("jobs") or [])
        if isinstance(defn, dict)
        for lid in (defn.get("legacyIds") or [])
        if str(lid).strip()
    }
    retired_ids = (delete_job_ids | delete_schedule_ids | legacy_job_ids) - declared_active

    live_by_id: dict[str, dict[str, Any]] = {}
    for job in live_jobs:
        job_id = _extract_job_id(job)
        if not job_id:
            continue
        live_by_id[job_id] = job

    retired_still_live = sorted(jid for jid in live_by_id if jid in retired_ids)
    orphans = sorted(jid for jid in live_by_id if jid not in declared_active and jid not in retired_ids)
    missing = sorted(jid for jid in declared_active if jid not in live_by_id)

    parity_drift: dict[str, list[str]] = {}
    managed_hosts: set[str] = set()
    for job_id in sorted(managed_desired):
        if job_id not in live_by_id:
            continue
        actual_job = live_by_id[job_id]
        drifts = _diff_managed_job(actual_job, managed_desired[job_id])
        if drifts:
            parity_drift[job_id] = drifts
        http_target = actual_job.get("httpTarget") if isinstance(actual_job.get("httpTarget"), dict) else {}
        parsed_uri = urllib.parse.urlsplit(str(http_target.get("uri") or ""))
        host = parsed_uri.netloc.strip().lower()
        if host:
            managed_hosts.add(host)

    for sched_id in sorted(scaler_desired):
        if sched_id not in live_by_id:
            continue
        drifts = _diff_scaler_job(live_by_id[sched_id], scaler_desired[sched_id])
        if drifts:
            parity_drift[sched_id] = drifts

    return {
        "managed": len(managed_desired),
        "scaler": len(scaler_desired),
        "live": len(live_by_id),
        "managed_host_count": len(managed_hosts),
        "orphans": orphans,
        "missing": missing,
        "retired_still_live": retired_still_live,
        "parity_drift": parity_drift,
        "header_values_checked": False,
    }


def _has_drift(report: dict[str, Any]) -> bool:
    return bool(
        report.get("orphans")
        or report.get("missing")
        or report.get("retired_still_live")
        or report.get("parity_drift")
        or int(report.get("managed_host_count") or 0) > 1
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only Cloud Scheduler IaC drift readback (no header values or hosts printed)."
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=Path("infra/gcp-scheduler-jobs.json"),
        help="Path to managed scheduler manifest JSON.",
    )
    parser.add_argument(
        "--scaling",
        type=Path,
        default=Path("infra/gcp-runtime-scaling.json"),
        help="Path to runtime scaling manifest JSON.",
    )
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--live-json",
        type=Path,
        help="Path to live Cloud Scheduler jobs JSON fixture.",
    )
    source.add_argument(
        "--live-gcloud",
        action="store_true",
        help="Read live jobs in memory via `gcloud scheduler jobs list --location=<region> --format=json`.",
    )
    parser.add_argument(
        "--location",
        default=None,
        help="Cloud Scheduler location for --live-gcloud (defaults to scaling manifest region).",
    )
    parser.add_argument(
        "--project",
        default=None,
        help="GCP project ID for --live-gcloud (defaults to scaling manifest project_id).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        manifest = _read_json_file(args.manifest, "manifest")
        scaling = _read_json_file(args.scaling, "scaling")
        if not isinstance(manifest, dict) or not isinstance(scaling, dict):
            raise _ReadbackError("invalid_manifest_shape")
        if args.live_json is not None:
            try:
                raw_live = args.live_json.read_text(encoding="utf-8")
            except OSError as exc:
                raise _ReadbackError("failed_to_read_live_json") from exc
            live_jobs = _parse_live_jobs_payload(raw_live)
        else:
            location = str(args.location or scaling.get("region") or "asia-east1")
            project = args.project if args.project is not None else (str(scaling.get("project_id") or "").strip() or None)
            live_jobs = _load_live_jobs_from_gcloud(location=location, project=project)
        report = compare_scheduler_inventory(manifest, scaling, live_jobs)
    except _ReadbackError as exc:
        # Emit fixed tool error code only; never leak tokens, hosts, or raw payloads.
        sys.stderr.write(f"scheduler_iac_drift_readback error: {exc}\n")
        return 2
    except Exception as exc:  # noqa: BLE001
        # Unexpected non-tool exception (e.g. urlsplit NFKC ValueError):
        # print only the exception type name so host/input strings can never leak.
        sys.stderr.write(f"scheduler_iac_drift_readback error: {type(exc).__name__}\n")
        return 2

    sys.stdout.write(json.dumps(report, ensure_ascii=False, sort_keys=False) + "\n")
    return 1 if _has_drift(report) else 0


if __name__ == "__main__":
    raise SystemExit(main())
