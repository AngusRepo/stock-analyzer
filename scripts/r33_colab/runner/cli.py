"""CLI entrypoint for R33 Colab runner (`#663-C3`, Card `#915`).

Exposes repeatable `--sibling-runs-root <dir>` so operators and rehearsal harnesses
can enforce cross-`runs_root` combined stage CU caps (e.g. `shadow_b` 150 CU across
two runs) and calendar-month total CU caps (400 CU Dec / 250 CU monthly) fail-closed
before `colab new`.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys
from typing import Any, Callable, Mapping, Sequence

from .boot_ledger import BootLedgerError
from .ledger import (
    MonthlyCuBudgetExceededError,
    SiblingRunsRootError,
    check_monthly_cu_budget,
    resolve_stage_cu_cap,
    to_taipei_year_month,
)
from .runner import (
    AuthGrant,
    R33ColabRunner,
    RunnerConfig,
    RunnerError,
    StageItem,
    UnconfirmedVmError,
    settle_closed_session,
)
from .transport import (
    ColabTransport,
    SessionCreationInterruptedError,
    TransportError,
    _redact_secrets,
)


def add_sibling_runs_root_argument(parser: argparse.ArgumentParser) -> None:
    """Attach repeatable `--sibling-runs-root <dir>` CLI option to `parser`."""
    parser.add_argument(
        "--sibling-runs-root",
        action="append",
        default=[],
        dest="sibling_runs_roots",
        type=Path,
        metavar="DIR",
        help=(
            "Repeatable sibling runs_root directory whose session_state.json usage is "
            "included in both calendar-month total CU and same-stage combined CU caps "
            "(fail-closed before `colab new`)."
        ),
    )


def build_arg_parser() -> argparse.ArgumentParser:
    """Build argument parser for `python3 -m scripts.r33_colab.runner`."""
    parser = argparse.ArgumentParser(
        description="StockVision R33 Colab runner CLI (with repeatable --sibling-runs-root CU guard)."
    )
    parser.add_argument("--runs-root", type=Path, required=True, help="Primary runs_root directory.")
    add_sibling_runs_root_argument(parser)
    parser.add_argument("--run-key", required=True, help="Target run_key.")
    parser.add_argument("--stage", default=None, help="CU budget stage name (e.g. shadow_b, monthly_oof).")
    parser.add_argument(
        "--stage-cu-cap-override",
        type=float,
        default=None,
        help="Optional tighter stage CU cap override (may never exceed SPEC cap).",
    )
    parser.add_argument(
        "--check-budget-only",
        action="store_true",
        help="Validate sibling roots and check stage + monthly CU budget without opening a VM (0 CU).",
    )
    parser.add_argument(
        "--year-month",
        default=None,
        help="Optional YYYY-MM (Asia/Taipei) for --check-budget-only (default: current Taipei month).",
    )
    parser.add_argument("--cohort-id", default=None, help="Target cohort_id (required unless --check-budget-only).")
    parser.add_argument(
        "--run-mode",
        choices=("oof", "full_fit"),
        default="oof",
        help="Execution mode (oof or full_fit).",
    )
    parser.add_argument(
        "--gpu-type",
        default="A100",
        help="Target monthly Colab GPU type ('A100' or 'L4', exact uppercase; default: 'A100').",
    )
    parser.add_argument("--producer-source-sha", default=None, help="40-hex producer git SHA.")
    parser.add_argument("--request-sha256", default=None, help="64-hex canonical request SHA-256.")
    parser.add_argument("--lock-sha256", default=None, help="64-hex pinned dependency lock SHA-256.")
    parser.add_argument("--shim-sha256", default=None, help="64-hex frozen shim tree SHA-256.")
    parser.add_argument("--lock-receipt-path", type=Path, default=None, help="Path to modal lock receipt JSON.")
    parser.add_argument("--repo-root", type=Path, default=None, help="Local git repo root.")
    parser.add_argument("--shim-source-root", type=Path, default=None, help="Optional frozen shim source root.")
    parser.add_argument("--venv-lock-path", type=Path, default=None, help="Optional C1 modal_lock.txt path for pre-VM lock verification.")
    parser.add_argument("--env-sha256", default=None, help="Optional frozen 64-hex env tree SHA-256.")
    parser.add_argument("--stage-list-path", type=Path, default=None, help="Optional S5 stage_list.json path.")
    parser.add_argument("--gcs-bucket-name", default=None, help="Optional GCS bucket name for stage bucket guard.")
    parser.add_argument("--colab-bin", default="colab", help="Path or name of `colab` CLI executable.")
    parser.add_argument("--grant-file", type=Path, default=None, help="Path to AuthGrant JSON file.")
    parser.add_argument(
        "--stage-items-manifest",
        type=Path,
        default=None,
        help="Path to stage items JSON manifest (`[{rel_path, local_path, sha256, category}]` or `{items: [...]}`).",
    )
    parser.add_argument("--session-name", default=None, help="Colab session name for `colab new -s`.")
    parser.add_argument(
        "--create-settle-polls",
        type=int,
        default=None,
        help="Optional settle-poll count after uncertain `colab new` (default: 6).",
    )
    parser.add_argument(
        "--create-settle-interval-s",
        type=float,
        default=None,
        help="Optional settle-poll interval in seconds after uncertain `colab new` (default: 10.0).",
    )
    parser.add_argument(
        "--stop-max-attempts",
        type=int,
        default=None,
        help="Optional max retry attempts for verified `colab stop` (default: 3).",
    )
    parser.add_argument(
        "--boot-backend",
        choices=("cli", "public_api"),
        default="cli",
        help="VM boot backend: 'cli' (default legacy colab new) or 'public_api' (official Colab Public API, Card #702).",
    )
    parser.add_argument(
        "--public-api-max-runtime-s",
        type=int,
        default=None,
        help="Configurable max runtime in seconds for public_api mode, synced to watchdog force-delete deadline (default: 10800 = 3h; hard cap: 108000 = 30h).",
    )
    parser.add_argument(
        "--public-api-session-cu-cap",
        type=float,
        default=None,
        help="Single-session CU cap for public_api mode (default: A100 360 / L4 15; hard cap: 360 CU).",
    )
    parser.add_argument(
        "--gpu-wait-max-attempts",
        type=int,
        default=None,
        help="Max capacity retry attempts per run before reporting gpu_unavailable (default: 10).",
    )
    parser.add_argument(
        "--public-api-sessions-store-path",
        type=Path,
        default=None,
        help="Optional override path for google-colab-cli sessions.json (default: ~/.config/colab-cli/sessions.json).",
    )
    parser.add_argument(
        "--public-api-base",
        default=None,
        help="Optional override base URL for Colab Public API (default: https://colaboratory.googleapis.com).",
    )
    parser.add_argument(
        "--boot-attempts-ledger",
        type=Path,
        default=None,
        help="Shared JSONL ledger path for Wei 12/26 AQ boot throttling & abuse-block rules.",
    )
    parser.add_argument(
        "--boot-card-id",
        default=None,
        help="Card ID recorded in shared boot_attempts.jsonl (e.g. '702', '943').",
    )
    parser.add_argument(
        "--settle-closed-session",
        action="store_true",
        help=(
            "Formally settle an unclosed session_state.json entry using verified stop evidence "
            "(requires --stopped-at <ISO_TZ> and --evidence <PATH>; verifies remote 0 VMs first)."
        ),
    )
    parser.add_argument(
        "--stopped-at",
        default=None,
        help="Actual VM stop timestamp in ISO-8601 format WITH timezone (for --settle-closed-session).",
    )
    parser.add_argument(
        "--evidence",
        type=Path,
        default=None,
        help=(
            "Path to strict JSON-only stop evidence file for --settle-closed-session "
            "(JSON object requiring session_name, stopped_at matching --stopped-at, explicit stop confirmation "
            "such as stopped=true/active_assignments=0, and usage_delta_cu or balance_before_cu+balance_after_cu; "
            "free-text/Markdown files are rejected)."
        ),
    )
    return parser


def runner_config_from_args(args: argparse.Namespace) -> RunnerConfig:
    """Build `RunnerConfig` from parsed CLI arguments, wiring repeatable `--sibling-runs-root`."""
    missing = [
        flag
        for flag, attr in (
            ("--stage", "stage"),
            ("--cohort-id", "cohort_id"),
            ("--producer-source-sha", "producer_source_sha"),
            ("--request-sha256", "request_sha256"),
            ("--lock-sha256", "lock_sha256"),
            ("--shim-sha256", "shim_sha256"),
            ("--lock-receipt-path", "lock_receipt_path"),
            ("--repo-root", "repo_root"),
        )
        if not getattr(args, attr, None)
    ]
    if missing:
        raise ValueError(f"runner_cli_missing_required_args:{','.join(missing)}")

    extra_cfg: dict[str, Any] = {}
    if getattr(args, "create_settle_polls", None) is not None:
        extra_cfg["create_uncertain_settle_polls"] = int(args.create_settle_polls)
    if getattr(args, "create_settle_interval_s", None) is not None:
        extra_cfg["create_uncertain_settle_interval_s"] = float(args.create_settle_interval_s)
    if getattr(args, "stop_max_attempts", None) is not None:
        extra_cfg["stop_max_attempts"] = int(args.stop_max_attempts)
    if getattr(args, "boot_backend", None) is not None:
        extra_cfg["boot_backend"] = str(args.boot_backend)
    if getattr(args, "public_api_max_runtime_s", None) is not None:
        extra_cfg["public_api_max_runtime_s"] = int(args.public_api_max_runtime_s)
    if getattr(args, "public_api_session_cu_cap", None) is not None:
        extra_cfg["public_api_session_cu_cap"] = float(args.public_api_session_cu_cap)
    if getattr(args, "gpu_wait_max_attempts", None) is not None:
        extra_cfg["gpu_wait_max_attempts"] = int(args.gpu_wait_max_attempts)
    if getattr(args, "public_api_sessions_store_path", None) is not None:
        extra_cfg["public_api_sessions_store_path"] = Path(args.public_api_sessions_store_path)
    if getattr(args, "public_api_base", None) is not None:
        extra_cfg["public_api_base"] = str(args.public_api_base)
    if getattr(args, "boot_attempts_ledger", None) is not None:
        extra_cfg["boot_attempts_ledger"] = Path(args.boot_attempts_ledger)
    if getattr(args, "boot_card_id", None) is not None:
        extra_cfg["boot_card_id"] = str(args.boot_card_id)
    if hasattr(args, "gpu_type"):
        extra_cfg["gpu_type"] = args.gpu_type

    return RunnerConfig(
        run_key=str(args.run_key),
        cohort_id=str(args.cohort_id),
        run_mode=args.run_mode,
        stage=str(args.stage),
        producer_source_sha=str(args.producer_source_sha),
        request_sha256=str(args.request_sha256),
        lock_sha256=str(args.lock_sha256),
        shim_sha256=str(args.shim_sha256),
        lock_receipt_path=Path(args.lock_receipt_path),
        repo_root=Path(args.repo_root),
        runs_root=Path(args.runs_root),
        stage_cu_cap_override=args.stage_cu_cap_override,
        shim_source_root=Path(args.shim_source_root) if args.shim_source_root else None,
        venv_lock_path=Path(args.venv_lock_path) if args.venv_lock_path else None,
        env_sha256=args.env_sha256,
        stage_list_path=Path(args.stage_list_path) if args.stage_list_path else None,
        gcs_bucket_name=args.gcs_bucket_name,
        sibling_runs_roots=tuple(Path(p) for p in (args.sibling_runs_roots or ())),
        **extra_cfg,
    )


def _load_self_prior_cu(runs_root: Path, run_key: str, year_month: str) -> tuple[float, float | None]:
    state_path = Path(runs_root) / run_key / "session_state.json"
    if not state_path.exists() and not state_path.is_symlink():
        return 0.0, None
    if not state_path.is_file():
        raise ValueError(f"self_session_state_unreadable:{state_path}")
    try:
        doc = json.loads(state_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ValueError(f"self_session_state_unreadable:{state_path}:{type(exc).__name__}:{exc}") from exc
    if not isinstance(doc, Mapping):
        raise ValueError(f"self_session_state_not_object:{state_path}")
    raw_cum = doc.get("cumulative_cu", 0.0)
    if isinstance(raw_cum, bool) or raw_cum is None:
        raise ValueError(f"self_session_state_invalid_cumulative_cu:{state_path}")
    prior_cu = float(raw_cum)
    if not math.isfinite(prior_cu) or prior_cu < 0.0:
        raise ValueError(f"self_session_state_invalid_cumulative_cu:{state_path}:{prior_cu!r}")
    raw_monthly = doc.get("monthly_cu")
    if raw_monthly is not None and not isinstance(raw_monthly, Mapping):
        raise ValueError(f"self_session_state_invalid_monthly_cu:{state_path}")
    if isinstance(raw_monthly, Mapping) and raw_monthly:
        raw_m = raw_monthly.get(year_month, 0.0)
        if isinstance(raw_m, bool) or raw_m is None:
            raise ValueError(f"self_session_state_invalid_monthly_cu:{state_path}")
        month_cu = float(raw_m)
        if not math.isfinite(month_cu) or month_cu < 0.0:
            raise ValueError(f"self_session_state_invalid_monthly_cu:{state_path}:{month_cu!r}")
        return prior_cu, month_cu
    return prior_cu, None


def _load_stage_items_from_file(manifest_path: Path) -> list[StageItem]:
    raw = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    rows = raw.get("items", []) if isinstance(raw, Mapping) else raw
    if not isinstance(rows, list):
        raise ValueError("stage_items_manifest_invalid")
    return [
        StageItem(
            rel_path=str(row["rel_path"]),
            local_path=Path(row["local_path"]),
            sha256=str(row["sha256"]),
            category=str(row.get("category", "input")),
        )
        for row in rows
    ]


def main(
    argv: Sequence[str] | None = None,
    *,
    now_fn: Callable[[], datetime] | None = None,
) -> int:
    """CLI entrypoint for R33 Colab runner."""
    args = build_arg_parser().parse_args(argv)
    siblings = tuple(Path(p) for p in (args.sibling_runs_roots or ()))
    clock_now = now_fn or (lambda: datetime.now(timezone.utc))

    extra_secrets: tuple[str, ...] = (
        (str(args.gcs_bucket_name),) if getattr(args, "gcs_bucket_name", None) else ()
    )

    if getattr(args, "settle_closed_session", False):
        try:
            if not getattr(args, "stopped_at", None) or not getattr(args, "evidence", None):
                raise ValueError("settle_closed_session_requires_stopped_at_and_evidence")
            transport = ColabTransport(
                colab_bin=str(args.colab_bin),
                extra_secrets_to_redact=extra_secrets,
                use_public_api=(getattr(args, "boot_backend", "cli") == "public_api"),
            )
            summary = settle_closed_session(
                runs_root=args.runs_root,
                run_key=str(args.run_key),
                stopped_at=str(args.stopped_at),
                evidence_path=Path(args.evidence),
                transport=transport,
                now_fn=clock_now,
                sibling_runs_roots=siblings,
                extra_secrets=extra_secrets,
                boot_attempts_ledger=getattr(args, "boot_attempts_ledger", None),
                boot_card_id=str(getattr(args, "boot_card_id", None) or ""),
            )
        except (
            BootLedgerError,
            MonthlyCuBudgetExceededError,
            SiblingRunsRootError,
            RunnerError,
            TransportError,
            ValueError,
            OSError,
        ) as exc:
            err_doc = {
                "ok": False,
                "error_type": type(exc).__name__,
                "error": _redact_secrets(str(exc), extra_secrets=extra_secrets),
            }
            print(json.dumps(err_doc, sort_keys=True), file=sys.stderr)
            return 1
        print(json.dumps(summary, sort_keys=True))
        return 0

    if args.check_budget_only:
        if not args.stage:
            print(
                json.dumps(
                    {"ok": False, "error_type": "ValueError", "error": "runner_cli_missing_required_args:--stage"},
                    sort_keys=True,
                ),
                file=sys.stderr,
            )
            return 1
        year_month = str(args.year_month or "").strip() or to_taipei_year_month(clock_now())
        try:
            stage_cap = resolve_stage_cu_cap(args.stage, override_cap=args.stage_cu_cap_override)
            prior_cu, month_cu = _load_self_prior_cu(args.runs_root, args.run_key, year_month)
            summary = check_monthly_cu_budget(
                args.runs_root,
                stage=args.stage,
                stage_cu_cap=stage_cap,
                year_month=year_month,
                current_run_key=args.run_key,
                current_run_prior_cu=prior_cu,
                current_run_month_cu=month_cu,
                sibling_runs_roots=siblings,
            )
        except (
            MonthlyCuBudgetExceededError,
            SiblingRunsRootError,
            RunnerError,
            TransportError,
            ValueError,
            OSError,
        ) as exc:
            err_doc = {
                "ok": False,
                "error_type": type(exc).__name__,
                "error": _redact_secrets(str(exc), extra_secrets=extra_secrets),
            }
            print(json.dumps(err_doc, sort_keys=True), file=sys.stderr)
            return 1
        print(json.dumps({"ok": True, "budget": summary}, sort_keys=True))
        return 0

    try:
        config = runner_config_from_args(args)
        if not args.grant_file or not args.stage_items_manifest or not args.session_name:
            raise ValueError("runner_cli_missing_grant_or_stage_items_or_session_name")
        grant_doc = json.loads(Path(args.grant_file).read_text(encoding="utf-8"))
        auth_grant = AuthGrant(
            grant_id=str(grant_doc["grant_id"]),
            run_key=str(grant_doc["run_key"]),
            request_sha256=str(grant_doc["request_sha256"]),
            authorized_by=str(grant_doc["authorized_by"]),
            authorized_at=str(grant_doc["authorized_at"]),
            grant_kind=str(grant_doc.get("grant_kind", "initial")),  # type: ignore[arg-type]
        )
        stage_items = _load_stage_items_from_file(args.stage_items_manifest)
        transport = ColabTransport(
            colab_bin=str(args.colab_bin),
            extra_secrets_to_redact=extra_secrets,
            use_public_api=(config.boot_backend == "public_api"),
        )
        runner = R33ColabRunner(config=config, transport=transport, now_fn=clock_now)
        result = runner.run(
            auth_grant=auth_grant,
            stage_items=stage_items,
            session_name=str(args.session_name),
        )
    except UnconfirmedVmError as exc:
        err_doc = {
            "ok": False,
            "status": "unconfirmed",
            "verification_status": "unconfirmed",
            "unconfirmed_endpoints": list(exc.unconfirmed_endpoints),
            "path": exc.path,
            "reason": _redact_secrets(exc.reason, extra_secrets=extra_secrets),
            "error_type": type(exc).__name__,
            "error": _redact_secrets(str(exc), extra_secrets=extra_secrets),
        }
        print(json.dumps(err_doc, sort_keys=True), file=sys.stderr)
        return 1
    except SessionCreationInterruptedError as exc:
        err_doc = {
            "ok": False,
            "status": "interrupted",
            "own_targets_stopped": list(exc.own_targets_stopped),
            "error_type": type(exc).__name__,
            "error": _redact_secrets(str(exc), extra_secrets=extra_secrets),
        }
        print(json.dumps(err_doc, sort_keys=True), file=sys.stderr)
        return 1
    except (
        BootLedgerError,
        MonthlyCuBudgetExceededError,
        SiblingRunsRootError,
        RunnerError,
        TransportError,
        ValueError,
        OSError,
    ) as exc:
        err_doc = {
            "ok": False,
            "error_type": type(exc).__name__,
            "error": _redact_secrets(str(exc), extra_secrets=extra_secrets),
        }
        print(json.dumps(err_doc, sort_keys=True), file=sys.stderr)
        return 1
    except KeyboardInterrupt as exc:
        err_doc = {
            "ok": False,
            "status": "interrupted",
            "error_type": "KeyboardInterrupt",
            "error": _redact_secrets(str(exc), extra_secrets=extra_secrets),
        }
        print(json.dumps(err_doc, sort_keys=True), file=sys.stderr)
        return 130

    print(
        json.dumps(
            {
                "ok": result.status == "completed",
                "status": result.status,
                "run_key": result.run_key,
                "cu_summary": result.cu_summary,
                "detail": result.detail,
            },
            sort_keys=True,
        )
    )
    return 0 if result.status == "completed" else 1
