#!/usr/bin/env python3.12
"""Single read-only entry point for StockVision Mac prod readback verification (#630).

Usage:
  /Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python scripts/verify_stockvision/readback.py --expect-main
  /Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python scripts/verify_stockvision/readback.py --expect-sha <40-hex> --checks source_sha,cd
  /Volumes/FireCuda/CloudCode/venv-deps1130-ctl-aio/bin/python scripts/verify_stockvision/readback.py --expect-main --out /Volumes/FireCuda/CloudCode/tmp/readback.json
"""
from __future__ import annotations

import argparse
from datetime import date, datetime
import json
from pathlib import Path
import subprocess
import sys
from typing import Any, Callable, Mapping, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.verify_stockvision.checks import (  # noqa: E402
    ALL_CHECKS,
    DEFAULT_ENDPOINTS,
    SHA40_RE,
    TW_TZ,
    CheckResult,
    check_application_jobs,
    check_cd,
    check_controller,
    check_d1,
    check_ensemble_coverage,
    check_kv,
    check_modal,
    check_scheduler,
    check_source_sha,
    compute_verdict,
    default_http_get,
    format_json_report,
    format_markdown_report,
    resolve_origin_main_sha,
)
from scripts.verify_stockvision.hygiene import assert_firecuda_out, redact  # noqa: E402


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Read-only StockVision production verification (Mac)")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--expect-sha", help="Expected 40-character Git commit SHA")
    group.add_argument("--expect-main", action="store_true", help="Resolve expected SHA via git ls-remote origin refs/heads/main")
    parser.add_argument(
        "--checks",
        default=",".join(ALL_CHECKS),
        help=f"Comma-separated subset of checks ({','.join(ALL_CHECKS)})",
    )
    parser.add_argument("--date", help="Business date YYYY-MM-DD (default: today Asia/Taipei)")
    parser.add_argument("--out", type=Path, help="Optional JSON output path (MUST be under /Volumes/FireCuda/)")
    return parser.parse_args(argv)


def run_readback(
    *,
    expected_sha: str,
    expected_label: str,
    selected_checks: Sequence[str],
    check_date: date | None = None,
    now_tw: datetime | None = None,
    is_trading_day: bool | None = None,
    repo_root: Path = REPO_ROOT,
    endpoints: Mapping[str, str] = DEFAULT_ENDPOINTS,
    runner=subprocess.run,
    http_get=default_http_get,
    modal_fn: Callable[[], dict[str, Any]] | None = None,
    env: Mapping[str, str] | None = None,
) -> list[CheckResult]:
    cached: dict[str, Any] = {}
    results: list[CheckResult] = []
    dispatch = {
        "source_sha": lambda: check_source_sha(
            expected_sha=expected_sha, repo_root=repo_root, endpoints=endpoints,
            runner=runner, http_get=http_get, modal_fn=modal_fn, env=env, cached=cached,
        ),
        "controller": lambda: check_controller(
            expected_sha=expected_sha, repo_root=repo_root, endpoints=endpoints,
            runner=runner, http_get=http_get, env=env, cached=cached,
        ),
        "jobs": lambda: check_application_jobs(
            expected_sha=expected_sha, repo_root=repo_root, runner=runner, env=env, cached=cached,
        ),
        "modal": lambda: check_modal(
            expected_sha=expected_sha, repo_root=repo_root, modal_fn=modal_fn,
            runner=runner, env=env, cached=cached,
        ),
        "d1": lambda: check_d1(
            repo_root=repo_root, now_tw=now_tw, is_trading_day=is_trading_day,
            runner=runner, env=env, cached=cached,
        ),
        "kv": lambda: check_kv(
            check_date=check_date, repo_root=repo_root, endpoints=endpoints,
            runner=runner, http_get=http_get, env=env, cached=cached,
        ),
        "scheduler": lambda: check_scheduler(repo_root=repo_root, runner=runner, env=env),
        "cd": lambda: check_cd(
            expected_sha=expected_sha, repo_root=repo_root, endpoints=endpoints,
            runner=runner, http_get=http_get, modal_fn=modal_fn, env=env, cached=cached,
        ),
        "ensemble_coverage": lambda: check_ensemble_coverage(
            repo_root=repo_root, now_tw=now_tw, is_trading_day=is_trading_day,
            runner=runner, env=env, cached=cached,
        ),
    }
    for key in selected_checks:
        if key not in dispatch:
            raise ValueError(f"unknown check: {key}")
        results.append(dispatch[key]())
    return results


def main(
    argv: Sequence[str] | None = None,
    *,
    repo_root: Path = REPO_ROOT,
    runner=subprocess.run,
    http_get=default_http_get,
    modal_fn: Callable[[], dict[str, Any]] | None = None,
    env: Mapping[str, str] | None = None,
    now_tw: datetime | None = None,
) -> int:
    try:
        args = parse_args(argv)
        out_path = assert_firecuda_out(args.out) if args.out is not None else None
        selected = [c.strip() for c in args.checks.split(",") if c.strip()]
        if selected == ["all"]:
            selected = list(ALL_CHECKS)
        invalid = [c for c in selected if c not in ALL_CHECKS]
        if invalid:
            raise ValueError(f"unknown checks: {','.join(invalid)}")
        parsed_date = date.fromisoformat(args.date) if args.date else (now_tw or datetime.now(TW_TZ)).date()
        if args.expect_main:
            expected_sha = resolve_origin_main_sha(repo_root, runner=runner, env=env)
            expected_label = "origin/main"
        else:
            expected_sha = str(args.expect_sha or "").strip().lower()
            if not SHA40_RE.fullmatch(expected_sha):
                raise ValueError(f"--expect-sha must be 40-char lowercase hex, got: {expected_sha!r}")
            expected_label = "explicit"

        results = run_readback(
            expected_sha=expected_sha,
            expected_label=expected_label,
            selected_checks=selected,
            check_date=parsed_date,
            now_tw=now_tw,
            repo_root=repo_root,
            runner=runner,
            http_get=http_get,
            modal_fn=modal_fn,
            env=env,
        )
        markdown = format_markdown_report(
            results, expected_sha=expected_sha, expected_label=expected_label, at_tw=now_tw, env=env,
        )
        print(markdown)
        if out_path is not None:
            payload = format_json_report(
                results, expected_sha=expected_sha, expected_label=expected_label, at_tw=now_tw, env=env,
            )
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        return 1 if compute_verdict(results) == "FAIL" else 0
    except Exception as exc:
        print(redact(f"verify-stockvision error: {exc}", env=env), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
