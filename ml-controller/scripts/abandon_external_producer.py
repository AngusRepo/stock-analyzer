"""CLI to mark an external producer OOF dispatch or full-fit receipt as external_abandoned (D11 rollback).

Defaults to dry-run; pass --apply to persist the status transition after Wei AQ approval.
Never prints bucket names, project IDs, or credentials.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from services.external_producer import (
    abandon_external_full_fit_receipt,
    abandon_external_oof_dispatch,
)


def run_abandon(
    args: argparse.Namespace,
    *,
    bucket: Any | None = None,
    lock_release_fn: Callable[..., bool] | None = None,
) -> dict[str, Any]:
    if bucket is None:
        from services.walk_forward_retrain import _get_bucket

        bucket = _get_bucket()
    if bucket is None:
        raise RuntimeError("external_abandon_bucket_unavailable")
    if args.target == "oof":
        if getattr(args, "terminal_invalid", False):
            raise ValueError("external_abandon_terminal_invalid_full_fit_only")
        return abandon_external_oof_dispatch(
            bucket,
            cohort_id=args.cohort_id,
            reason=args.reason,
            apply=bool(args.apply),
            allow_ready_manifest=bool(getattr(args, "ready_manifest", False)),
        )
    if args.target == "full-fit":
        if getattr(args, "ready_manifest", False):
            raise ValueError("external_abandon_ready_manifest_oof_only")
        if not args.cutoff:
            raise ValueError("external_abandon_cutoff_required")
        return abandon_external_full_fit_receipt(
            bucket,
            cohort_id=args.cohort_id,
            cutoff=args.cutoff,
            reason=args.reason,
            expected_run_id=args.expected_run_id,
            apply=bool(args.apply),
            allow_invalid_terminal=bool(getattr(args, "terminal_invalid", False)),
            lock_release_fn=lock_release_fn,
        )
    raise ValueError(f"external_abandon_target_invalid:{args.target}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--target",
        choices=["oof", "full-fit"],
        required=True,
        help="Target state object to mark external_abandoned.",
    )
    parser.add_argument(
        "--cohort-id",
        required=True,
        help="Exact cohort_id (single path component).",
    )
    parser.add_argument(
        "--cutoff",
        default=None,
        help="Knowledge cutoff date YYYY-MM-DD (required for --target full-fit).",
    )
    parser.add_argument(
        "--expected-run-id",
        default=None,
        help="Optional run_id guard for --target full-fit.",
    )
    parser.add_argument(
        "--reason",
        required=True,
        help="Audit reason for D11 rollback (e.g. wei_d11_rollback_l4_unavailable_6h).",
    )
    parser.add_argument(
        "--terminal-invalid",
        action="store_true",
        help=(
            "For --target full-fit: allow abandoning when an unaccepted/invalid terminal payload "
            "blob already exists in GCS, recording its SHA-256 in the receipt."
        ),
    )
    parser.add_argument(
        "--ready-manifest",
        action="store_true",
        help=(
            "For --target oof: also abandon a finished Colab OOF (its full-fit cannot run on the same GPU), "
            "so the next Modal run retrains the whole batch in a new cohort. Abandon the full-fit first."
        ),
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Persist the external_abandoned transition. Without --apply, runs in dry-run mode.",
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    bucket: Any | None = None,
    lock_release_fn: Callable[..., bool] | None = None,
) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        result = run_abandon(args, bucket=bucket, lock_release_fn=lock_release_fn)
    except Exception as exc:
        print(
            json.dumps(
                {"status": "error", "error": str(exc), "error_type": type(exc).__name__},
                ensure_ascii=False,
                sort_keys=True,
            ),
            file=sys.stderr,
            flush=True,
        )
        return 1
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
