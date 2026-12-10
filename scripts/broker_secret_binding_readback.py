#!/usr/bin/env python3
"""Read-only Cloud Run binding metadata readback & removal plan generator.

Security contract (broker-credential-isolation / design D9):
- Parses Cloud Run Service / Job describe JSON strictly in-memory.
- NEVER reads, stores, or outputs any literal env var value or payload.
- Outputs only resource names, kind, runtime SA, env-to-ref name mappings,
  volume names/mounts, boolean presence of SHIOAJI_CERT_PATH, and counts.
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
from dataclasses import dataclass
from pathlib import Path
from typing import Any

BROKER_REF_PREFIX = "stockvision-finlab-exec-shioaji-"
PFX_REF_NAME = "stockvision-finlab-exec-shioaji-cert-pfx"
PFX_PATH_ENV = "SHIOAJI_CERT_PATH"
RELAY_ENV_NAMES = (
    "PROXY_SERVICE_TOKEN",
    "EXECUTION_GATEWAY_SERVICE_TOKEN",
)
EXECUTION_GATEWAY_NAME = "stockvision-execution-gateway"

# K8s / Cloud Run schema field labels (metadata names only, never payload values).
_SCHEMA_HOLDERS = ("valueFrom", "valueSource")
_SCHEMA_REF_NODE = "secretKeyRef"
_SCHEMA_VOL_NODE = "secret"
_SCHEMA_REF_NAME_FIELDS = ("name", "secret")
_SCHEMA_REF_VER_FIELDS = ("key", "version")
_SCHEMA_VOL_NAME_FIELDS = ("secretName", "secret")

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


@dataclass(frozen=True)
class VolumeBinding:
    vol_name: str
    ref_name: str
    item_paths: tuple[str, ...]
    mounted: bool
    mount_paths: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.vol_name,
            "secret_name": self.ref_name,
            "item_paths": list(self.item_paths),
            "mounted": self.mounted,
            "mount_paths": list(self.mount_paths),
        }


@dataclass(frozen=True)
class BindingCounts:
    total_env_refs: int
    total_vol_refs: int
    broker_env_refs: int
    broker_vol_refs: int
    broker_total_refs: int
    pfx_volumes: int

    def to_dict(self) -> dict[str, int]:
        return {
            "total_secret_envs": self.total_env_refs,
            "total_secret_volumes": self.total_vol_refs,
            "broker_secret_envs": self.broker_env_refs,
            "broker_secret_volumes": self.broker_vol_refs,
            "broker_secret_total_refs": self.broker_total_refs,
            "cert_pfx_volumes": self.pfx_volumes,
        }


@dataclass(frozen=True)
class RemovalTargets:
    env_names: tuple[str, ...]
    mount_file_paths: tuple[str, ...]
    mounted_pfx_volumes: tuple[str, ...]
    orphan_pfx_volumes: tuple[str, ...]
    all_pfx_volumes: tuple[str, ...]

    def to_dict(self) -> dict[str, list[str]]:
        return {
            "env_keys": list(self.env_names),
            "mount_file_paths": list(self.mount_file_paths),
            "mounted_cert_pfx_volumes": list(self.mounted_pfx_volumes),
            "orphan_cert_pfx_volumes": list(self.orphan_pfx_volumes),
            "all_cert_pfx_volumes": list(self.all_pfx_volumes),
        }


@dataclass(frozen=True)
class ResourceReport:
    resource: str
    kind: str
    runtime_sa: str
    env_bindings: tuple[tuple[str, str], ...]
    vol_bindings: tuple[VolumeBinding, ...]
    volume_mounts: tuple[tuple[str, str], ...]
    has_pfx_path_env: bool
    relay_flags: tuple[tuple[str, bool], ...]
    targets: RemovalTargets
    counts: BindingCounts

    def to_dict(self) -> dict[str, Any]:
        return {
            "resource": self.resource,
            "kind": self.kind,
            "runtime_sa": self.runtime_sa,
            "secret_envs": dict(self.env_bindings),
            "secret_volumes": [v.to_dict() for v in self.vol_bindings],
            "volume_mounts": [
                {"mount_path": mp, "volume_name": vn} for mp, vn in self.volume_mounts
            ],
            "shioaji_cert_path_present": self.has_pfx_path_env,
            "relay_tokens_present": dict(self.relay_flags),
            "broker_findings": self.targets.to_dict(),
            "counts": self.counts.to_dict(),
        }


def _lookup_field(mapping: dict[str, Any], field_names: tuple[str, ...]) -> Any:
    for wanted in field_names:
        for k, v in mapping.items():
            if k == wanted and v is not None:
                return v
    return None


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


def _extract_ref_binding(env_item: dict[str, Any]) -> tuple[str, str] | None:
    """Return (ref_name, version) ONLY for ref-backed env entries. Never touches value."""
    holder = _lookup_field(env_item, _SCHEMA_HOLDERS)
    if not isinstance(holder, dict):
        return None
    ref_node = _lookup_field(holder, (_SCHEMA_REF_NODE,))
    if not isinstance(ref_node, dict):
        return None
    ref_name = str(_lookup_field(ref_node, _SCHEMA_REF_NAME_FIELDS) or "").strip()
    version = str(_lookup_field(ref_node, _SCHEMA_REF_VER_FIELDS) or "latest").strip()
    if ref_name:
        return ref_name, version
    return None


def inspect_resource(doc: dict[str, Any], explicit_kind: str | None = None) -> ResourceReport:
    """Extract metadata-only binding report from a Cloud Run describe dict."""
    kind = _detect_kind(doc, explicit_kind)
    metadata = doc.get("metadata") or {}
    resource_name = str(metadata.get("name") or "<unknown>")
    pod_spec = _extract_pod_spec(doc, kind)
    runtime_sa = str(pod_spec.get("serviceAccountName") or "")

    containers = pod_spec.get("containers") or []
    env_bindings_map: dict[str, str] = {}
    broker_env_names: list[str] = []
    has_pfx_path_env = False
    volume_mounts: list[tuple[str, str]] = []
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
            if env_name == PFX_PATH_ENV:
                # Boolean presence only; NEVER inspect or emit env_item["value"].
                has_pfx_path_env = True
            ref_pair = _extract_ref_binding(env_item)
            if ref_pair is not None:
                ref_name, version = ref_pair
                env_bindings_map[env_name] = f"{ref_name}:{version}"
                if ref_name.startswith(BROKER_REF_PREFIX):
                    broker_env_names.append(env_name)

        for mount in container.get("volumeMounts") or []:
            if not isinstance(mount, dict):
                continue
            mount_path = str(mount.get("mountPath") or "").strip()
            vol_name = str(mount.get("name") or "").strip()
            if mount_path or vol_name:
                volume_mounts.append((mount_path, vol_name))
                if vol_name and mount_path:
                    mounted_volume_paths.setdefault(vol_name, []).append(mount_path)

    vol_bindings: list[VolumeBinding] = []
    broker_vol_bindings: list[VolumeBinding] = []
    pfx_vol_bindings: list[VolumeBinding] = []
    broker_mount_file_paths: list[str] = []

    for vol in pod_spec.get("volumes") or []:
        if not isinstance(vol, dict):
            continue
        vol_source = _lookup_field(vol, (_SCHEMA_VOL_NODE,))
        if not isinstance(vol_source, dict):
            continue
        vol_name = str(vol.get("name") or "").strip()
        ref_name = str(_lookup_field(vol_source, _SCHEMA_VOL_NAME_FIELDS) or "").strip()
        items = vol_source.get("items") or []
        item_paths = tuple(
            str(item.get("path") or "").strip()
            for item in items
            if isinstance(item, dict) and str(item.get("path") or "").strip()
        )
        mount_paths = tuple(sorted(set(mounted_volume_paths.get(vol_name, []))))
        vb = VolumeBinding(
            vol_name=vol_name,
            ref_name=ref_name,
            item_paths=item_paths,
            mounted=bool(mount_paths),
            mount_paths=mount_paths,
        )
        vol_bindings.append(vb)
        if ref_name.startswith(BROKER_REF_PREFIX):
            broker_vol_bindings.append(vb)
            for mp in mount_paths:
                if item_paths:
                    for ip in item_paths:
                        broker_mount_file_paths.append(f"{mp.rstrip('/')}/{ip.lstrip('/')}")
                else:
                    broker_mount_file_paths.append(mp)
        if ref_name == PFX_REF_NAME:
            pfx_vol_bindings.append(vb)

    broker_env_sorted = tuple(sorted(set(broker_env_names)))
    broker_mount_sorted = tuple(sorted(set(broker_mount_file_paths)))
    env_bindings_sorted = tuple(sorted(env_bindings_map.items()))
    relay_flags = tuple((name, name in env_bindings_map) for name in RELAY_ENV_NAMES)

    targets = RemovalTargets(
        env_names=broker_env_sorted,
        mount_file_paths=broker_mount_sorted,
        mounted_pfx_volumes=tuple(v.vol_name for v in pfx_vol_bindings if v.mounted),
        orphan_pfx_volumes=tuple(v.vol_name for v in pfx_vol_bindings if not v.mounted),
        all_pfx_volumes=tuple(v.vol_name for v in pfx_vol_bindings),
    )
    counts = BindingCounts(
        total_env_refs=len(env_bindings_sorted),
        total_vol_refs=len(vol_bindings),
        broker_env_refs=len(broker_env_sorted),
        broker_vol_refs=len(broker_vol_bindings),
        broker_total_refs=len(broker_env_sorted) + len(broker_vol_bindings),
        pfx_volumes=len(pfx_vol_bindings),
    )
    return ResourceReport(
        resource=resource_name,
        kind=kind,
        runtime_sa=runtime_sa,
        env_bindings=env_bindings_sorted,
        vol_bindings=tuple(vol_bindings),
        volume_mounts=tuple(volume_mounts),
        has_pfx_path_env=has_pfx_path_env,
        relay_flags=relay_flags,
        targets=targets,
        counts=counts,
    )


def summarize_resource(doc: dict[str, Any], explicit_kind: str | None = None) -> dict[str, Any]:
    """Return metadata-only binding summary dict from a Cloud Run describe dict."""
    return inspect_resource(doc, explicit_kind=explicit_kind).to_dict()


def generate_removal_plan(
    report: ResourceReport,
    *,
    region: str = "asia-east1",
    tag_date: str | None = None,
) -> list[str]:
    """Return read-only text commands for point-removal (NEVER executes anything).

    Avoids gcloud SDK ordering pitfall (flags.py:3354-3363): RemoveVolumeChange
    executes before SecretVolumeChanges, so passing a *mounted* volume to
    --remove-volume in the same call as --remove-secrets=/secrets/shioaji/cert.pfx
    leaves a dangling volumeMount. Therefore Step 1 passes only unmounted orphan
    volumes to --remove-volume (while --remove-secrets unmounts and auto-prunes
    the mounted volume), and emits a conditional follow-up --remove-volume
    command for any mounted pfx volume in case readback still detects it.
    """
    resource = report.resource
    kind = report.kind
    if resource == EXECUTION_GATEWAY_NAME:
        return [
            f"# SKIP {kind}/{resource}: dedicated execution gateway MUST retain broker credentials."
        ]

    targets = report.targets
    remove_binding_items = list(targets.env_names) + list(targets.mount_file_paths)
    has_path_env = report.has_pfx_path_env
    orphan_vols = list(targets.orphan_pfx_volumes)
    mounted_vols = list(targets.mounted_pfx_volumes)

    if not remove_binding_items and not has_path_env and not orphan_vols and not mounted_vols:
        return [f"# CLEAN {kind}/{resource}: no broker bindings or cert-pfx volumes found."]

    date_str = tag_date or dt.date.today().strftime("%Y%m%d")
    subcmd = "services" if kind == "service" else "jobs"
    cmd_parts = [f"gcloud run {subcmd} update {resource}", f"--region={region}"]
    if kind == "service":
        cmd_parts.extend(["--no-traffic", f"--tag=credstrip-{date_str}"])
    if remove_binding_items:
        cmd_parts.append(f"--remove-secrets={','.join(remove_binding_items)}")
    if has_path_env:
        cmd_parts.append(f"--remove-env-vars={PFX_PATH_ENV}")
    for vol_name in orphan_vols:
        cmd_parts.append(f"--remove-volume={vol_name}")

    lines = [
        f"# Plan for {kind}/{resource} (runtime SA: {report.runtime_sa or '<unset>'})",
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


def format_text_report(reports: list[ResourceReport]) -> str:
    blocks: list[str] = []
    for r in reports:
        c = r.counts
        relay_summary = ", ".join(f"{name}={present}" for name, present in r.relay_flags)
        lines = [
            f"=== {r.kind}/{r.resource} ===",
            f"  runtime_sa: {r.runtime_sa or '<unset>'}",
            f"  counts: secret_envs={c.total_env_refs}, secret_volumes={c.total_vol_refs}, "
            f"broker_envs={c.broker_env_refs}, broker_volumes={c.broker_vol_refs}, "
            f"broker_total_refs={c.broker_total_refs}, cert_pfx_volumes={c.pfx_volumes}",
            f"  SHIOAJI_CERT_PATH_present: {r.has_pfx_path_env}",
            f"  relay_tokens_present: {relay_summary}",
            "  secret_envs (secretKeyRef only):",
        ]
        if r.env_bindings:
            for env_name, target in r.env_bindings:
                lines.append(f"    - {env_name} -> {target}")
        else:
            lines.append("    (none)")
        lines.append("  secret_volumes:")
        if r.vol_bindings:
            for v in r.vol_bindings:
                mounts_str = ",".join(v.mount_paths) if v.mount_paths else "<unmounted-orphan>"
                lines.append(
                    f"    - {v.vol_name} -> secret={v.ref_name} items={list(v.item_paths)} mounts={mounts_str}"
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
        description="Read-only Cloud Run binding metadata readback & removal plan tool (never prints env values)."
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

    if args.all and args.plan:
        parser.error("--plan cannot be combined with --all; target explicit --service/--job or --default-targets.")

    reports: list[ResourceReport] = []

    if args.input:
        for doc in _load_fixture_docs(args.input):
            reports.append(inspect_resource(doc, explicit_kind=args.kind))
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
            reports.append(inspect_resource(doc, explicit_kind=kind))

    if args.plan:
        plan_blocks = [
            "\n".join(generate_removal_plan(r, region=args.region, tag_date=args.tag_date))
            for r in reports
        ]
        sys.stdout.write("\n\n".join(plan_blocks) + "\n")
    elif args.as_json:
        payload = [r.to_dict() for r in reports]
        sys.stdout.write(json.dumps(payload, indent=2, ensure_ascii=False) + "\n")
    else:
        sys.stdout.write(format_text_report(reports) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
