#!/usr/bin/env python3
"""Read-only Cloud Run secret binding readback & removal plan generator.

Security contract (broker-credential-isolation / design D9):
- Parses Cloud Run Service / Job describe JSON strictly in-memory.
- NEVER reads, stores, or outputs any literal env var value or secret payload.
- Outputs only resource names, kind, runtime SA, secretKeyRef env mappings,
  secret volume names/mounts, boolean presence of SHIOAJI_CERT_PATH, and counts.
- `--plan` prints point-removal `gcloud run ... update` commands as text ONLY;
  it NEVER executes any mutating gcloud command.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

BROKER_SECRET_PREFIX = "stockvision-finlab-exec-shioaji-"
CERT_PFX_SECRET_NAME = "stockvision-finlab-exec-shioaji-cert-pfx"
BROKER_ENV_KEYS = (
    "SHIOAJI_API_KEY",
    "SHIOAJI_SECRET_KEY",
    "SHIOAJI_ACCOUNT_ID",
    "SHIOAJI_CERT_PERSON_ID",
    "SHIOAJI_CERT_PASSWORD",
)
CERT_PATH_ENV_NAME = "SHIOAJI_CERT_PATH"
RELAY_TOKEN_ENV_KEYS = (
    "PROXY_SERVICE_TOKEN",
    "EXECUTION_GATEWAY_SERVICE_TOKEN",
)
EXECUTION_GATEWAY_NAME = "stockvision-execution-gateway"

DEFAULT_TARGETS: tuple[tuple[str, str], ...] = (
    ("service", "ml-controller"),
    ("job", "pipeline-v2"),
    ("job", "verify-v2"),
    ("job", "screener-v2"),
    ("job", "optuna-research-sweep"),
    ("job", "active8-oof-materialize"),
    ("job", "l4-distribution-refresh"),
    ("job", "dataset-snapshot-export"),
)


def _detect_kind(doc: dict[str, Any], explicit_kind: str | None = None) -> str:
    if explicit_kind in ("service", "job"):
        return explicit_kind
    raw_kind = str(doc.get("kind", "")).strip().lower()
    if raw_kind == "service":
        return "service"
    if raw_kind == "job":
        return "job"
    spec_template_spec = (
        doc.get("spec", {})
        .get("template", {})
        .get("spec", {})
    )
    if isinstance(spec_template_spec, dict) and "template" in spec_template_spec:
        return "job"
    return "service"


def _extract_pod_spec(doc: dict[str, Any], kind: str) -> dict[str, Any]:
    if kind == "job":
        return (
            doc.get("spec", {})
            .get("template", {})
            .get("spec", {})
            .get("template", {})
            .get("spec", {})
            or {}
        )
    return (
        doc.get("spec", {})
        .get("template", {})
        .get("spec", {})
        or {}
    )


def _extract_secret_ref(env_item: dict[str, Any]) -> tuple[str, str] | None:
    """Return (secret_name, version) ONLY for secretKeyRef entries. Never touches value."""
    for holder_key in ("valueFrom", "valueSource"):
        holder = env_item.get(holder_key)
        if not isinstance(holder, dict):
            continue
        ref = holder.get("secretKeyRef")
        if not isinstance(ref, dict):
            continue
        secret_name = str(ref.get("name") or ref.get("secret") or "").strip()
        version = str(ref.get("key") or ref.get("version") or "latest").strip()
        if secret_name:
            return secret_name, version
    return None


def summarize_resource(doc: dict[str, Any], explicit_kind: str | None = None) -> dict[str, Any]:
    """Extract metadata-only secret binding summary from a Cloud Run describe dict."""
    kind = _detect_kind(doc, explicit_kind)
    metadata = doc.get("metadata") or {}
    resource_name = str(metadata.get("name") or "<unknown>")
    pod_spec = _extract_pod_spec(doc, kind)
    runtime_sa = str(pod_spec.get("serviceAccountName") or "")

    containers = pod_spec.get("containers") or []
    secret_envs: dict[str, str] = {}
    broker_secret_env_names: list[str] = []
    shioaji_cert_path_present = False
    volume_mounts: list[dict[str, str]] = []
    mounted_volume_paths: dict[str, list[str]] = {}

    for container in containers:
        if not isinstance(container, dict):
            continue
        for env_item in container.get("env") or []:
            if not isinstance(env_item, dict):
                continue
            env_name = str(env_item.get("name") or "").strip()
            if not env_name:
                continue
            if env_name == CERT_PATH_ENV_NAME:
                # Boolean presence only; NEVER inspect or emit env_item["value"].
                shioaji_cert_path_present = True
            secret_ref = _extract_secret_ref(env_item)
            if secret_ref is not None:
                secret_name, version = secret_ref
                secret_envs[env_name] = f"{secret_name}:{version}"
                if secret_name.startswith(BROKER_SECRET_PREFIX):
                    broker_secret_env_names.append(env_name)

        for mount in container.get("volumeMounts") or []:
            if not isinstance(mount, dict):
                continue
            mount_path = str(mount.get("mountPath") or "").strip()
            vol_name = str(mount.get("name") or "").strip()
            if mount_path or vol_name:
                volume_mounts.append({"mount_path": mount_path, "volume_name": vol_name})
                if vol_name and mount_path:
                    mounted_volume_paths.setdefault(vol_name, []).append(mount_path)

    secret_volumes: list[dict[str, Any]] = []
    broker_secret_volumes: list[dict[str, Any]] = []
    cert_pfx_volumes: list[dict[str, Any]] = []
    broker_mount_file_paths: list[str] = []

    for vol in pod_spec.get("volumes") or []:
        if not isinstance(vol, dict):
            continue
        secret_block = vol.get("secret")
        if not isinstance(secret_block, dict):
            continue
        vol_name = str(vol.get("name") or "").strip()
        secret_name = str(secret_block.get("secretName") or secret_block.get("secret") or "").strip()
        items = secret_block.get("items") or []
        item_paths = [
            str(item.get("path") or "").strip()
            for item in items
            if isinstance(item, dict) and str(item.get("path") or "").strip()
        ]
        mount_paths = sorted(set(mounted_volume_paths.get(vol_name, [])))
        vol_info = {
            "name": vol_name,
            "secret_name": secret_name,
            "item_paths": item_paths,
            "mounted": bool(mount_paths),
            "mount_paths": mount_paths,
        }
        secret_volumes.append(vol_info)
        if secret_name.startswith(BROKER_SECRET_PREFIX):
            broker_secret_volumes.append(vol_info)
            for mp in mount_paths:
                if item_paths:
                    for ip in item_paths:
                        broker_mount_file_paths.append(f"{mp.rstrip('/')}/{ip.lstrip('/')}")
                else:
                    broker_mount_file_paths.append(mp)
        if secret_name == CERT_PFX_SECRET_NAME:
            cert_pfx_volumes.append(vol_info)

    broker_secret_env_names_sorted = sorted(set(broker_secret_env_names))
    broker_mount_file_paths_sorted = sorted(set(broker_mount_file_paths))

    return {
        "resource": resource_name,
        "kind": kind,
        "runtime_sa": runtime_sa,
        "secret_envs": dict(sorted(secret_envs.items())),
        "secret_volumes": secret_volumes,
        "volume_mounts": volume_mounts,
        "shioaji_cert_path_present": shioaji_cert_path_present,
        "relay_tokens_present": {
            key: (key in secret_envs) for key in RELAY_TOKEN_ENV_KEYS
        },
        "broker_findings": {
            "env_keys": broker_secret_env_names_sorted,
            "mount_file_paths": broker_mount_file_paths_sorted,
            "mounted_cert_pfx_volumes": [v["name"] for v in cert_pfx_volumes if v["mounted"]],
            "orphan_cert_pfx_volumes": [v["name"] for v in cert_pfx_volumes if not v["mounted"]],
            "all_cert_pfx_volumes": [v["name"] for v in cert_pfx_volumes],
        },
        "counts": {
            "total_secret_envs": len(secret_envs),
            "total_secret_volumes": len(secret_volumes),
            "broker_secret_envs": len(broker_secret_env_names_sorted),
            "broker_secret_volumes": len(broker_secret_volumes),
            "broker_secret_total_refs": len(broker_secret_env_names_sorted) + len(broker_secret_volumes),
            "cert_pfx_volumes": len(cert_pfx_volumes),
        },
    }


def generate_removal_plan(
    summary: dict[str, Any],
    *,
    region: str = "asia-east1",
    tag_date: str | None = None,
) -> list[str]:
    """Return read-only text commands for point-removal (NEVER executes anything).

    Avoids gcloud SDK ordering pitfall (flags.py:3354-3363): RemoveVolumeChange
    executes before SecretVolumeChanges, so passing a *mounted* secret volume to
    --remove-volume in the same call as --remove-secrets=/secrets/shioaji/cert.pfx
    leaves a dangling volumeMount. Therefore Step 1 passes only unmounted orphan
    volumes to --remove-volume (while --remove-secrets unmounts and auto-prunes
    the mounted secret volume), and emits a conditional follow-up --remove-volume
    command for any mounted cert-pfx volume in case readback still detects it.
    """
    resource = summary["resource"]
    kind = summary["kind"]
    if resource == EXECUTION_GATEWAY_NAME:
        return [
            f"# SKIP {kind}/{resource}: dedicated execution gateway MUST retain broker credentials."
        ]

    findings = summary["broker_findings"]
    remove_secret_keys = list(findings["env_keys"]) + list(findings["mount_file_paths"])
    has_cert_path = bool(summary["shioaji_cert_path_present"])
    orphan_vols = list(findings["orphan_cert_pfx_volumes"])
    mounted_vols = list(findings["mounted_cert_pfx_volumes"])

    if not remove_secret_keys and not has_cert_path and not orphan_vols and not mounted_vols:
        return [f"# CLEAN {kind}/{resource}: no broker secret bindings or cert-pfx volumes found."]

    date_str = tag_date or dt.date.today().strftime("%Y%m%d")
    subcmd = "services" if kind == "service" else "jobs"
    cmd_parts = [f"gcloud run {subcmd} update {resource}", f"--region={region}"]
    if kind == "service":
        cmd_parts.extend(["--no-traffic", f"--tag=credstrip-{date_str}"])
    if remove_secret_keys:
        cmd_parts.append(f"--remove-secrets={','.join(remove_secret_keys)}")
    if has_cert_path:
        cmd_parts.append(f"--remove-env-vars={CERT_PATH_ENV_NAME}")
    for vol_name in orphan_vols:
        cmd_parts.append(f"--remove-volume={vol_name}")

    lines = [
        f"# Plan for {kind}/{resource} (runtime SA: {summary['runtime_sa'] or '<unset>'})",
        " ".join(cmd_parts),
    ]

    if mounted_vols:
        # Conditional fallback only if post-update readback still sees the mounted volume
        # (gcloud SDK 590+ SecretVolumeChanges._PruneVolumes auto-prunes it after unmount).
        followup_parts = [f"gcloud run {subcmd} update {resource}", f"--region={region}"]
        if kind == "service":
            followup_parts.extend(["--no-traffic", f"--tag=credstrip-vol-{date_str}"])
        for vol_name in mounted_vols:
            followup_parts.append(f"--remove-volume={vol_name}")
        lines.append(
            f"# Conditional cleanup ONLY if readback after Step 1 still reports cert-pfx volume(s) {', '.join(mounted_vols)}:"
        )
        lines.append(f"# {' '.join(followup_parts)}")

    return lines


def format_text_report(summaries: list[dict[str, Any]]) -> str:
    blocks: list[str] = []
    for s in summaries:
        counts = s["counts"]
        lines = [
            f"=== {s['kind']}/{s['resource']} ===",
            f"  runtime_sa: {s['runtime_sa'] or '<unset>'}",
            f"  counts: secret_envs={counts['total_secret_envs']}, secret_volumes={counts['total_secret_volumes']}, "
            f"broker_envs={counts['broker_secret_envs']}, broker_volumes={counts['broker_secret_volumes']}, "
            f"broker_total_refs={counts['broker_secret_total_refs']}, cert_pfx_volumes={counts['cert_pfx_volumes']}",
            f"  SHIOAJI_CERT_PATH_present: {s['shioaji_cert_path_present']}",
            f"  relay_tokens_present: PROXY_SERVICE_TOKEN={s['relay_tokens_present']['PROXY_SERVICE_TOKEN']}, "
            f"EXECUTION_GATEWAY_SERVICE_TOKEN={s['relay_tokens_present']['EXECUTION_GATEWAY_SERVICE_TOKEN']}",
            "  secret_envs (secretKeyRef only):",
        ]
        if s["secret_envs"]:
            for env_name, target in s["secret_envs"].items():
                lines.append(f"    - {env_name} -> {target}")
        else:
            lines.append("    (none)")
        lines.append("  secret_volumes:")
        if s["secret_volumes"]:
            for v in s["secret_volumes"]:
                mounts_str = ",".join(v["mount_paths"]) if v["mount_paths"] else "<unmounted-orphan>"
                lines.append(
                    f"    - {v['name']} -> secret={v['secret_name']} items={v['item_paths']} mounts={mounts_str}"
                )
        else:
            lines.append("    (none)")
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks)


def _run_gcloud_readonly(args: list[str]) -> str:
    """Execute ONLY read-only gcloud describe/list commands."""
    allowed_verbs = {"describe", "list"}
    if not any(verb in args for verb in allowed_verbs):
        raise ValueError(f"Refusing non-read-only gcloud invocation: {args}")
    env = os.environ.copy()
    proc = subprocess.run(
        ["gcloud", *args],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    )
    return proc.stdout


def _fetch_live_resource(kind: str, name: str, region: str) -> dict[str, Any]:
    subcmd = "services" if kind == "service" else "jobs"
    raw = _run_gcloud_readonly(["run", subcmd, "describe", name, f"--region={region}", "--format=json"])
    return json.loads(raw)


def _list_live_resources(kind: str, region: str) -> list[str]:
    subcmd = "services" if kind == "service" else "jobs"
    raw = _run_gcloud_readonly(["run", subcmd, "list", f"--region={region}", "--format=value(metadata.name)"])
    return [line.strip() for line in raw.splitlines() if line.strip()]


def _load_fixture_docs(paths: list[str]) -> list[dict[str, Any]]:
    docs: list[dict[str, Any]] = []
    for raw_path in paths:
        payload = json.loads(Path(raw_path).read_text(encoding="utf-8"))
        if isinstance(payload, list):
            docs.extend(item for item in payload if isinstance(item, dict))
        elif isinstance(payload, dict):
            docs.append(payload)
        else:
            raise ValueError(f"Unsupported JSON payload in {raw_path}")
    return docs


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only Cloud Run secret binding readback & removal plan tool (never prints env values)."
    )
    parser.add_argument("--region", default="asia-east1", help="Cloud Run region (default: asia-east1)")
    parser.add_argument("--service", action="append", default=[], help="Cloud Run service name to describe (read-only)")
    parser.add_argument("--job", action="append", default=[], help="Cloud Run job name to describe (read-only)")
    parser.add_argument(
        "--default-targets",
        action="store_true",
        help="Read back ml-controller and the 7 application jobs (plus gateway if --include-gateway)",
    )
    parser.add_argument(
        "--include-gateway",
        action="store_true",
        help="Include stockvision-execution-gateway in --default-targets readback",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        help="Scan all Cloud Run services and jobs in --region (read-only; for Phase C D8.3 check)",
    )
    parser.add_argument(
        "--input",
        action="append",
        default=[],
        help="Path to local Cloud Run describe JSON fixture file (offline mode; no gcloud calls)",
    )
    parser.add_argument("--kind", choices=("service", "job"), default=None, help="Explicit kind override for --input")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit metadata-only JSON summary")
    parser.add_argument(
        "--plan",
        action="store_true",
        help="Emit point-removal gcloud commands as text ONLY (does not execute any writes)",
    )
    parser.add_argument("--tag-date", default=None, help="YYYYMMDD suffix for service --tag in --plan mode")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    summaries: list[dict[str, Any]] = []

    if args.input:
        for doc in _load_fixture_docs(args.input):
            summaries.append(summarize_resource(doc, explicit_kind=args.kind))
    else:
        targets: list[tuple[str, str]] = []
        if args.all:
            for svc in _list_live_resources("service", args.region):
                targets.append(("service", svc))
            for job in _list_live_resources("job", args.region):
                targets.append(("job", job))
        else:
            if args.default_targets:
                targets.extend(DEFAULT_TARGETS)
                if args.include_gateway:
                    targets.append(("service", EXECUTION_GATEWAY_NAME))
            for svc in args.service:
                targets.append(("service", svc))
            for job in args.job:
                targets.append(("job", job))

        if not targets:
            parser.error("Specify --input <file>, --service/--job, --default-targets, or --all.")

        seen: set[tuple[str, str]] = set()
        for kind, name in targets:
            if (kind, name) in seen:
                continue
            seen.add((kind, name))
            doc = _fetch_live_resource(kind, name, args.region)
            summaries.append(summarize_resource(doc, explicit_kind=kind))

    if args.plan:
        plan_blocks = [
            "\n".join(generate_removal_plan(s, region=args.region, tag_date=args.tag_date))
            for s in summaries
        ]
        sys.stdout.write("\n\n".join(plan_blocks) + "\n")
    elif args.as_json:
        sys.stdout.write(json.dumps(summaries, indent=2, ensure_ascii=False) + "\n")
    else:
        sys.stdout.write(format_text_report(summaries) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
