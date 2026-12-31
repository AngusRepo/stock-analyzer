"""CLI entrypoint for `python -m scripts.r33_colab.monthly_direct`.

Subcommands (SPEC §審查後修正 #4 — NO separate `resume` subcommand; `start` reads `mode=start|resume` from auth file):
- `preflight`: 0 CU verification of request, A1 cross-env guard, B1-B5 config, D1 CU cap, D2 boot ledger.
- `prepare`: 0 CU staging download + SHA verification + durable F1 request/prep copies.
- `start`: dry-run by default; `--execute` consumes one-time auth grant, writes `authorized_at` heartbeat
  before boot, launches detached C3 worker + detached supervisor.
- `supervise`: re-attaches detached reconnect-only supervisor (NEVER boots a new VM).
- `status`: strictly read-only status (stage, models×windows, CU, heartbeat, supervisor/worker/watchdog, 36h clock).
- `publish`: verify-only by default; `--upload` writes OOF or full-fit artifacts write-once with readback SHA.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any, Callable, Sequence

from scripts.r33_colab.poller.poller import GcsClientRequestStore
from scripts.r33_colab.verify_publish.publisher import open_gcs_bucket

from .config import (
    DEFAULT_CONSUMED_GRANTS_DIR,
    DEFAULT_ESTIMATED_FULL_FIT_CU_A100,
    DEFAULT_ESTIMATED_OOF_CU_A100,
    MonthlyDirectConfig,
    MonthlyDirectError,
    REQUIRED_BOOT_BACKEND,
    REQUIRED_GPU_TYPE,
    REQUIRED_PUBLIC_API_MAX_RUNTIME_S,
    SUPERVISOR_POLL_INTERVAL_SECONDS,
    redact_monthly_structure,
    redact_monthly_text,
    resolve_default_boot_ledger,
    validate_secrets_config_file,
    validate_target_and_cohort,
)
from .heartbeat import MonthlyHeartbeatClient
from .preflight import FULL_FIT_GPU_TYPE_OPERATOR_NOTICE, load_and_verify_request, run_preflight
from .prepare import run_prepare
from .publish import run_publish
from .release import run_release_reservation
from .shadow_readback import run_shadow_readback
from .start import _wait_for_supervisor_lock, build_supervisor_command, run_start
from .state import (
    ensure_private_run_dir,
    is_supervisor_lock_held,
    read_target_lock,
    run_dir_for,
    saved_inputs_dir,
)
from .supervisor import MonthlyDirectSupervisor, get_status, has_active_session_to_supervise


def _add_common_config_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--repo-root", type=Path, default=Path.cwd(), help="Pinned git worktree root")
    parser.add_argument("--runs-root", type=Path, required=True, help="Runs root directory (separate for shadow vs formal)")
    parser.add_argument("--secrets-config", type=Path, required=True, help="Mandatory 0600 secrets JSON outside repo")
    parser.add_argument(
        "--boot-attempts-ledger",
        type=Path,
        default=None,
        help="Explicit boot_attempts.jsonl path (defaults to COLAB_BOOT_LEDGER / shared path)",
    )
    parser.add_argument(
        "--consumed-grants-dir",
        type=Path,
        default=None,
        help="Global directory for O_EXCL consumed authorization grant locks (fixed in formal mode; override allowed only in shadow)",
    )
    parser.add_argument("--lock-receipt-path", type=Path, default=None, help="Pinned lock receipt path")
    parser.add_argument("--lock-sha256", default="", help="Pinned dependency lock SHA-256")
    parser.add_argument("--shim-sha256", default="", help="Frozen shim tree SHA-256")
    parser.add_argument("--producer-source-sha", default="", help="40-hex pinned producer git commit SHA")
    parser.add_argument("--boot-backend", default=REQUIRED_BOOT_BACKEND, help="Boot backend (must be public_api)")
    parser.add_argument("--gpu-type", default=REQUIRED_GPU_TYPE, help="GPU type (must be A100)")
    parser.add_argument(
        "--public-api-max-runtime-s",
        type=int,
        default=REQUIRED_PUBLIC_API_MAX_RUNTIME_S,
        help="Public API hard runtime ceiling in seconds (must be 108000)",
    )
    parser.add_argument("--public-api-session-cu-cap", type=float, default=None, help="Per-session CU cap override")
    parser.add_argument(
        "--sibling-runs-root",
        action="append",
        type=Path,
        default=[],
        help="Sibling runs_root (e.g. shadow runs_root) included in monthly 1,200 CU cap",
    )
    parser.add_argument(
        "--no-shadow-runs",
        action="store_true",
        default=False,
        help="Explicitly declare that no shadow runs exist (required in formal mode if --sibling-runs-root is omitted)",
    )
    parser.add_argument("--colab-bin", default="colab", help="colab binary name or path")
    parser.add_argument("--equivalence-table", type=Path, default=None, help="Shadow-only equivalence table override (forbidden in formal mode)")
    parser.add_argument("--estimated-oof-cu", type=float, default=DEFAULT_ESTIMATED_OOF_CU_A100)
    parser.add_argument("--estimated-full-fit-cu", type=float, default=DEFAULT_ESTIMATED_FULL_FIT_CU_A100)
    parser.add_argument(
        "--disable-shadow-heartbeat",
        action="store_true",
        default=False,
        help="Disable GCS heartbeat writes during shadow runs",
    )
    # Explicitly parse --shadow-prefix solely to fail closed per SPEC §審查後修正 #3 / E1.
    parser.add_argument(
        "--shadow-prefix",
        default=None,
        help=argparse.SUPPRESS,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m scripts.r33_colab.monthly_direct",
        description="R33 January monthly direct launch CLI (Card #1042)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_pre = sub.add_parser("preflight", help="0 CU preflight verification")
    _add_common_config_args(p_pre)
    p_pre.add_argument("--cohort", required=True, help="Target cohort_id")
    p_pre.add_argument("--kind", required=True, choices=("oof", "full_fit"))
    p_pre.add_argument("--target", choices=("formal", "shadow"), default="formal")
    p_pre.add_argument("--mode", choices=("start", "resume"), default=None, help="Optional start/resume mode check")
    p_pre.add_argument("--request-path", default=None, help="Optional explicit GCS request path")

    p_prep = sub.add_parser("prepare", help="0 CU stage input download, SHA verify & durable save")
    _add_common_config_args(p_prep)
    p_prep.add_argument("--cohort", required=True)
    p_prep.add_argument("--kind", required=True, choices=("oof", "full_fit"))
    p_prep.add_argument("--target", choices=("formal", "shadow"), default="formal")
    p_prep.add_argument("--request-path", default=None)

    p_start = sub.add_parser("start", help="Dry-run by default; --execute boots 1 VM (handles mode=start|resume)")
    _add_common_config_args(p_start)
    p_start.add_argument("--cohort", required=True)
    p_start.add_argument("--kind", required=True, choices=("oof", "full_fit"))
    p_start.add_argument("--authorization-file", type=Path, required=True, help="One-time M1-c authorization JSON")
    p_start.add_argument("--execute", action="store_true", default=False, help="Actually consume grant & boot VM")
    p_start.add_argument("--request-path", default=None)
    p_start.add_argument("--poll-interval-s", type=float, default=float(SUPERVISOR_POLL_INTERVAL_SECONDS))

    p_sup = sub.add_parser("supervise", help="Re-attach reconnect-only supervisor (detached by default; NEVER boots a new VM)")
    _add_common_config_args(p_sup)
    p_sup.add_argument("--cohort", required=True)
    p_sup.add_argument("--kind", required=True, choices=("oof", "full_fit"))
    p_sup.add_argument("--target", choices=("formal", "shadow"), default="formal")
    p_sup.add_argument("--request-path", default=None)
    p_sup.add_argument("--poll-interval-s", type=float, default=float(SUPERVISOR_POLL_INTERVAL_SECONDS))
    p_sup.add_argument("--max-cycles", type=int, default=None)
    p_sup.add_argument(
        "--foreground",
        action="store_true",
        default=False,
        help="Run supervisor loop in foreground instead of detaching (default is detached)",
    )

    p_status = sub.add_parser("status", help="0 CU strictly read-only status")
    _add_common_config_args(p_status)
    p_status.add_argument("--run-key", required=True)
    p_status.add_argument("--cohort", default=None)
    p_status.add_argument("--kind", choices=("oof", "full_fit"), default=None)

    p_pub = sub.add_parser("publish", help="0 CU verify-only by default; --upload writes GCS with readback")
    _add_common_config_args(p_pub)
    p_pub.add_argument("--run-key", required=True)
    p_pub.add_argument("--upload", action="store_true", default=False)
    p_pub.add_argument("--target", choices=("formal", "shadow"), default=None)
    p_pub.add_argument("--expected-rows-per-family", type=int, default=None)

    p_rb = sub.add_parser("shadow-readback", help="0 CU strictly read-only shadow verification via real ml-controller readers")
    p_rb.add_argument("--prefix", required=True, help="Shadow prefix (e.g. shadow/shadow-2027-01)")
    p_rb.add_argument("--cohort", required=True, help="Shadow cohort_id")
    p_rb.add_argument("--kind", required=True, choices=("oof", "full_fit"))
    p_rb.add_argument("--repo-root", type=Path, default=Path.cwd(), help="Pinned git worktree root")
    p_rb.add_argument("--secrets-config", type=Path, default=None, help="0600 secrets JSON for GCS readback")
    p_rb.add_argument("--local-root", type=Path, default=None, help="Optional local mirror root for offline readback")
    p_rb.add_argument("--cutoff", default=None, help="Optional full-fit knowledge_cutoff_date (YYYY-MM-DD)")
    p_rb.add_argument("--run-id", default=None, help="Optional full-fit run_id")

    p_rel = sub.add_parser(
        "release-reservation",
        help="M1-c only: dry-run check by default; --execute manually releases a stuck `reserved` grant (max 1 per grant)",
    )
    p_rel.add_argument("--repo-root", type=Path, default=Path.cwd(), help="Pinned git worktree root")
    p_rel.add_argument("--runs-root", type=Path, required=True, help="Runs root directory")
    p_rel.add_argument("--secrets-config", type=Path, default=None, help="Optional secrets JSON path")
    p_rel.add_argument(
        "--boot-attempts-ledger",
        type=Path,
        default=None,
        help="Explicit boot_attempts.jsonl path (defaults to COLAB_BOOT_LEDGER / shared path)",
    )
    p_rel.add_argument(
        "--consumed-grants-dir",
        type=Path,
        default=None,
        help="Consumed grants dir (fixed in formal mode; override allowed only in shadow)",
    )
    p_rel.add_argument("--authorization-file", type=Path, default=None, help="Authorization JSON file")
    p_rel.add_argument("--grant-id", default=None, help="Reserved grant_id (alternative to --authorization-file)")
    p_rel.add_argument("--run-key", default=None, help="Optional run_key cross-check")
    p_rel.add_argument("--target", choices=("formal", "shadow"), default=None, help="Target mode (formal or shadow)")
    p_rel.add_argument("--reservation-token", default=None, help="Optional expected reservation_token cross-check")
    p_rel.add_argument("--reason", default="manual_m1c_stuck_reservation_release", help="Operator audit reason")
    p_rel.add_argument(
        "--execute",
        action="store_true",
        default=False,
        help="Actually release the stuck reservation after acquiring exclusive lock and verifying all 4 conditions",
    )
    p_rel.add_argument("--shadow-prefix", default=None, help=argparse.SUPPRESS)

    return parser


def _config_from_args(args: argparse.Namespace) -> MonthlyDirectConfig:
    boot_ledger = args.boot_attempts_ledger or resolve_default_boot_ledger()
    poll_interval = float(getattr(args, "poll_interval_s", SUPERVISOR_POLL_INTERVAL_SECONDS))
    explicit_grants_dir = getattr(args, "consumed_grants_dir", None)
    return MonthlyDirectConfig(
        repo_root=args.repo_root,
        runs_root=args.runs_root,
        secrets_config_path=args.secrets_config,
        boot_attempts_ledger=boot_ledger,
        consumed_grants_dir=explicit_grants_dir,
        consumed_grants_dir_override=explicit_grants_dir,
        lock_receipt_path=args.lock_receipt_path,
        lock_sha256=args.lock_sha256,
        shim_sha256=args.shim_sha256,
        producer_source_sha=args.producer_source_sha,
        boot_backend=args.boot_backend,
        gpu_type=args.gpu_type,
        public_api_max_runtime_s=args.public_api_max_runtime_s,
        public_api_session_cu_cap=args.public_api_session_cu_cap,
        sibling_runs_roots=tuple(args.sibling_runs_root or ()),
        no_shadow_runs=bool(getattr(args, "no_shadow_runs", False)),
        colab_bin=args.colab_bin,
        equivalence_table_path=args.equivalence_table,
        estimated_oof_cu=args.estimated_oof_cu,
        estimated_full_fit_cu=args.estimated_full_fit_cu,
        shadow_heartbeat_disabled=bool(args.disable_shadow_heartbeat),
        supervisor_poll_interval_s=poll_interval,
    )


def _open_gcs_store_from_config(config: MonthlyDirectConfig) -> tuple[GcsClientRequestStore, Any, tuple[str, ...], tuple[str, ...]]:
    secrets = validate_secrets_config_file(config.secrets_config_path, repo_root=config.repo_root)
    bucket = open_gcs_bucket(secrets.gcs_models_bucket)
    extra = tuple(
        s for s in (secrets.discord_webhook_url, secrets.colab_public_api_quota_project) if s
    )
    return GcsClientRequestStore(bucket), bucket, (secrets.gcs_models_bucket,), extra


def main(
    argv: Sequence[str] | None = None,
    *,
    gcs_store: Any | None = None,
    bucket: Any | None = None,
    popen_fn: Callable[..., Any] = subprocess.Popen,
) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    bucket_names: tuple[str, ...] = ()
    extra_secrets: tuple[str, ...] = ()

    try:
        if args.command == "shadow-readback":
            eff_bucket = bucket
            if eff_bucket is None and args.local_root is None:
                if args.secrets_config is None:
                    raise MonthlyDirectError(
                        "shadow_readback_source_missing",
                        "Provide --local-root or --secrets-config for shadow-readback",
                    )
                sec = validate_secrets_config_file(args.secrets_config, repo_root=args.repo_root)
                bucket_names = (sec.gcs_models_bucket,)
                extra_secrets = tuple(
                    s for s in (sec.discord_webhook_url, sec.colab_public_api_quota_project) if s
                )
                eff_bucket = open_gcs_bucket(sec.gcs_models_bucket)
            rb = run_shadow_readback(
                shadow_prefix=args.prefix,
                cohort_id=args.cohort,
                kind=args.kind,
                repo_root=args.repo_root,
                bucket=eff_bucket,
                local_root=args.local_root,
                cutoff=args.cutoff,
                run_id=args.run_id,
                bucket_names=bucket_names,
                extra_secrets=extra_secrets,
            )
            print(
                json.dumps(
                    redact_monthly_structure(rb.to_dict(), extra_secrets=extra_secrets, bucket_names=bucket_names),
                    sort_keys=True,
                    indent=2,
                    ensure_ascii=False,
                )
            )
            return 0 if rb.ok else 1

        if args.command == "release-reservation":
            if getattr(args, "shadow_prefix", None):
                raise MonthlyDirectError(
                    "manual_shadow_prefix_forbidden",
                    "--shadow-prefix is forbidden; upload prefix is derived strictly from frozen target",
                )
            boot_ledger = args.boot_attempts_ledger or resolve_default_boot_ledger()
            explicit_grants_dir = getattr(args, "consumed_grants_dir", None)
            rel_cfg = MonthlyDirectConfig(
                repo_root=args.repo_root,
                runs_root=args.runs_root,
                secrets_config_path=args.secrets_config or (Path(args.runs_root) / ".unused_secrets.json"),
                boot_attempts_ledger=boot_ledger,
                consumed_grants_dir=explicit_grants_dir,
                consumed_grants_dir_override=explicit_grants_dir,
            )
            rel_res = run_release_reservation(
                rel_cfg,
                authorization_file=args.authorization_file,
                grant_id=args.grant_id,
                run_key=args.run_key,
                target=args.target,
                expected_reservation_token=args.reservation_token,
                execute=bool(args.execute),
                reason=args.reason,
            )
            print(
                json.dumps(
                    redact_monthly_structure(
                        rel_res.to_dict(),
                        extra_secrets=extra_secrets,
                        bucket_names=bucket_names,
                    ),
                    sort_keys=True,
                    indent=2,
                    ensure_ascii=False,
                )
            )
            return 0 if rel_res.ok else 1

        config = _config_from_args(args)
        if getattr(args, "shadow_prefix", None):
            raise MonthlyDirectError(
                "manual_shadow_prefix_forbidden",
                "--shadow-prefix is forbidden; upload prefix is derived strictly from frozen target",
            )

        if args.command == "status":
            res = get_status(
                config,
                run_key=args.run_key,
                cohort_id=args.cohort,
                kind=args.kind,
            )
            print(json.dumps(res, sort_keys=True, indent=2, ensure_ascii=False))
            return 0 if res.get("ok") else 1

        if gcs_store is None and args.command in {"preflight", "prepare", "start", "supervise"}:
            gcs_store, bucket, bucket_names, extra_secrets = _open_gcs_store_from_config(config)

        # 必修 6 + Card #1066 Item 6/7: Open read-only storage client for `publish` when saved
        # request.json is missing, uploading, or verifying an OOF run whose saved request lacks
        # expected_rows_per_family (so prep/sequence derivation works automatically without manual fill).
        if args.command == "publish":
            if gcs_store is None:
                if bucket is not None:
                    gcs_store = GcsClientRequestStore(bucket)
                else:
                    saved_req = saved_inputs_dir(run_dir_for(config.runs_root, args.run_key)) / "request.json"
                    need_gcs_for_oof_derive = False
                    if saved_req.is_file() and getattr(args, "expected_rows_per_family", None) is None:
                        try:
                            sdoc = json.loads(saved_req.read_text(encoding="utf-8"))
                            if isinstance(sdoc, dict) and sdoc.get("expected_rows_per_family") is None and "windows" in sdoc:
                                need_gcs_for_oof_derive = True
                        except Exception:
                            pass
                    if not saved_req.is_file() or bool(args.upload) or need_gcs_for_oof_derive:
                        gcs_store, bucket, bucket_names, extra_secrets = _open_gcs_store_from_config(config)

        if args.command == "preflight":
            report = run_preflight(
                config,
                gcs_store=gcs_store,
                cohort_id=args.cohort,
                kind=args.kind,
                target=args.target,
                mode=args.mode,
                manual_shadow_prefix=args.shadow_prefix,
                request_path_override=args.request_path,
            )
            print(FULL_FIT_GPU_TYPE_OPERATOR_NOTICE, file=sys.stderr)
            print(
                f"[preflight][CU_CAPS] active_month={report.cu_plan.year_month} "
                f"active_cap={report.cu_plan.monthly_total_cu_cap:.0f} CU "
                f"(2026-12={report.cu_plan.december_cu_cap:.0f} CU, 2027-01={report.cu_plan.january_cu_cap:.0f} CU, "
                f"stage_cap_override={report.cu_plan.stage_cu_cap_override:.1f} CU)",
                file=sys.stderr,
            )
            oof_warns = report.cross_env_guard.get("oof_warn_models")
            if isinstance(oof_warns, dict) and oof_warns:
                listed = ", ".join(f"{m} ({v})" for m, v in sorted(oof_warns.items()))
                print(
                    f"[preflight][WARNING] OOF 候選模型不具正式 full_fit 資格（開機不擋，若選入名單才擋）：{listed}",
                    file=sys.stderr,
                )
            print(json.dumps(report.to_dict(), sort_keys=True, indent=2, ensure_ascii=False))
            return 0 if report.ok else 1

        if args.command == "prepare":
            prep = run_prepare(
                config,
                gcs_store=gcs_store,
                cohort_id=args.cohort,
                kind=args.kind,
                target=args.target,
                manual_shadow_prefix=args.shadow_prefix,
                request_path_override=args.request_path,
            )
            print(json.dumps(prep.to_dict(), sort_keys=True, indent=2, ensure_ascii=False))
            return 0 if prep.ok else 1

        if args.command == "start":
            res_start = run_start(
                config,
                gcs_store=gcs_store,
                cohort_id=args.cohort,
                kind=args.kind,
                authorization_file=args.authorization_file,
                execute=bool(args.execute),
                manual_shadow_prefix=args.shadow_prefix,
                request_path_override=args.request_path,
            )
            print(FULL_FIT_GPU_TYPE_OPERATOR_NOTICE, file=sys.stderr)
            if res_start.oof_warn_models:
                listed = ", ".join(
                    f"{m} ({v})" for m, v in sorted(res_start.oof_warn_models.items())
                )
                print(
                    f"[start][WARNING] OOF 候選模型不具正式 full_fit 資格（開機不擋，若選入名單才擋）：{listed}",
                    file=sys.stderr,
                )
            print(json.dumps(res_start.to_dict(), sort_keys=True, indent=2, ensure_ascii=False))
            return 0 if res_start.ok else 1

        if args.command == "supervise":
            from scripts.r33_colab.poller.c3_adapter import DetachedC3RunnerAdapter

            validated_target, shadow_prefix = validate_target_and_cohort(
                target=args.target,
                cohort_id=args.cohort,
            )
            loaded = load_and_verify_request(
                gcs_store,
                cohort_id=args.cohort,
                kind=args.kind,
                cohorts_prefix=config.cohorts_prefix,
                request_path_override=args.request_path,
            )
            rdir = run_dir_for(config.runs_root, loaded.request.run_key)
            tlock = read_target_lock(rdir)
            if tlock is not None and str(tlock.get("target") or "").strip().lower() != validated_target:
                raise MonthlyDirectError(
                    "target_lock_conflict",
                    f"supervise target ({validated_target}) != frozen target_lock ({tlock.get('target')})",
                )

            # CR r2 Suggestion 2: If no active session exists yet (e.g. prepare-only dir),
            # exit cleanly immediately WITHOUT holding supervisor lock or spawning a blocking daemon!
            if not has_active_session_to_supervise(rdir):
                noop_out = {
                    "ok": True,
                    "no_active_session": True,
                    "detached": False,
                    "run_key": loaded.request.run_key,
                    "cohort_id": args.cohort,
                    "target": validated_target,
                    "detail": "no_active_session_nothing_to_supervise",
                }
                print(
                    json.dumps(
                        redact_monthly_structure(noop_out, extra_secrets=extra_secrets, bucket_names=bucket_names),
                        sort_keys=True,
                        indent=2,
                        ensure_ascii=False,
                    )
                )
                return 0

            # 必修 1: Default detached execution so closing terminal does NOT kill supervisor!
            if not bool(args.foreground):
                rdir = ensure_private_run_dir(config.runs_root, loaded.request.run_key)
                if is_supervisor_lock_held(rdir):
                    raise MonthlyDirectError(
                        "supervisor_already_running",
                        f"Another supervisor is already running for run_key={loaded.request.run_key}",
                    )
                cmd = build_supervisor_command(
                    config,
                    cohort_id=args.cohort,
                    kind=args.kind,
                    target=validated_target,
                    request_path=args.request_path or loaded.request.request_path,
                    foreground=True,
                    max_cycles=args.max_cycles,
                )
                log_path = rdir / "supervisor.log"
                log_fd = os.open(str(log_path), os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
                os.fchmod(log_fd, 0o600)
                with os.fdopen(log_fd, "ab") as log_handle:
                    proc = popen_fn(
                        cmd,
                        cwd=str(config.repo_root),
                        stdin=subprocess.DEVNULL,
                        stdout=log_handle,
                        stderr=subprocess.STDOUT,
                        start_new_session=True,
                        close_fds=True,
                    )
                locked, lock_reason = _wait_for_supervisor_lock(rdir, proc, timeout_s=10.0)
                if not locked:
                    raise MonthlyDirectError(
                        "supervisor_start_failed",
                        f"Detached supervisor failed to acquire lock for run_key={loaded.request.run_key}: {lock_reason}",
                        details={"reason": lock_reason, "run_key": loaded.request.run_key},
                    )
                det_out = {
                    "ok": True,
                    "detached": True,
                    "run_key": loaded.request.run_key,
                    "cohort_id": args.cohort,
                    "target": validated_target,
                    "supervisor_pid": getattr(proc, "pid", None),
                    "log_path": str(log_path),
                }
                print(
                    json.dumps(
                        redact_monthly_structure(det_out, extra_secrets=extra_secrets, bucket_names=bucket_names),
                        sort_keys=True,
                        indent=2,
                        ensure_ascii=False,
                    )
                )
                return 0

            adapter_cfg = config.build_c3_adapter_config(
                target=validated_target,
                shadow_prefix=shadow_prefix,
            )
            adapter = DetachedC3RunnerAdapter(
                adapter_cfg,
                gcs_store=gcs_store,
                bucket_names=bucket_names,
            )
            hb_client = MonthlyHeartbeatClient(
                gcs_store,
                boot_backend=config.boot_backend,
                gpu_type=config.gpu_type,
                max_runtime_s=config.public_api_max_runtime_s,
                cohorts_prefix=config.cohorts_prefix,
                shadow_heartbeat_disabled=config.shadow_heartbeat_disabled,
                bucket_names=bucket_names,
                extra_secrets=extra_secrets,
            )
            sup = MonthlyDirectSupervisor(
                config,
                request=loaded.request,
                target=validated_target,
                shadow_prefix=shadow_prefix,
                adapter=adapter,
                heartbeat_client=hb_client,
                bucket_names=bucket_names,
                extra_secrets=extra_secrets,
            )
            cycles = sup.run_loop(
                poll_interval_s=args.poll_interval_s,
                max_cycles=args.max_cycles,
            )
            out = {
                "ok": all(c.discord_error is None for c in cycles),
                "cycles": [c.to_dict() for c in cycles],
            }
            print(
                json.dumps(
                    redact_monthly_structure(out, extra_secrets=extra_secrets, bucket_names=bucket_names),
                    sort_keys=True,
                    indent=2,
                    ensure_ascii=False,
                )
            )
            return 0 if out["ok"] else 1

        if args.command == "publish":
            pub = run_publish(
                config,
                run_key=args.run_key,
                upload=bool(args.upload),
                manual_shadow_prefix=args.shadow_prefix,
                requested_target=args.target,
                gcs_store=gcs_store,
                bucket=bucket,
                expected_rows_per_family=args.expected_rows_per_family,
            )
            print(json.dumps(pub.to_dict(), sort_keys=True, indent=2, ensure_ascii=False))
            return 0 if pub.ok else 1

        raise MonthlyDirectError("unknown_command", f"Unknown command: {args.command!r}")
    except MonthlyDirectError as exc:
        safe = redact_monthly_text(
            str(exc), extra_secrets=extra_secrets, bucket_names=bucket_names
        )
        print(
            json.dumps(
                {
                    "ok": False,
                    "error_code": exc.code,
                    "error": safe,
                    "details": redact_monthly_structure(
                        exc.details, extra_secrets=extra_secrets, bucket_names=bucket_names
                    ),
                },
                sort_keys=True,
                indent=2,
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return 1
    except Exception as exc:
        safe = redact_monthly_text(
            f"{type(exc).__name__}:{exc}",
            extra_secrets=extra_secrets,
            bucket_names=bucket_names,
        )
        print(
            json.dumps(
                {"ok": False, "error_code": "unexpected_error", "error": safe},
                sort_keys=True,
                indent=2,
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return 1
