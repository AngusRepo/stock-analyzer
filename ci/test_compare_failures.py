"""Local unit and CLI tests for ci/compare_failures.py allowlist expiry enforcement (board#628 PR-C).

Division of coverage:
- `ml-controller/tests/test_ci_compare_failures.py` runs in CI (`controller` shards) and tests the
  end-to-end subprocess gate contract (P9 scope, W3 mandatory `remove after`, `CI_TODAY`, expiry).
- This file tests direct Python helpers (`read_known_failures`, `find_expired_entries`, `evaluate_gate`),
  parser edge cases, Asia/Taipei timezone boundary handling, stacked-PR `main` args, and the live repo
  `ci/known_failures.txt` invariants.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
import os
from pathlib import Path
import subprocess
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
CI_DIR = REPO_ROOT / "ci"
sys.path.insert(0, str(CI_DIR))

import compare_failures as cf


def _make_fixture(
    tmp_path: Path,
    *,
    controller_head: list[str] | None = None,
    controller_base: list[str] | None = None,
    service_head: list[str] | None = None,
    service_base: list[str] | None = None,
    known_lines: list[str] | None = None,
    p9_modules: list[str] | None = None,
) -> tuple[Path, Path, Path]:
    artifacts = tmp_path / "failures"
    for suite in cf.SUITES:
        for side in ("head", "base"):
            suite_dir = artifacts / f"failures-{suite}-{side}"
            suite_dir.mkdir(parents=True, exist_ok=True)
            lines: list[str] = []
            if suite == "controller":
                lines = (controller_head if side == "head" else controller_base) or []
            elif suite == "service":
                lines = (service_head if side == "head" else service_base) or []
            (suite_dir / "failures.txt").write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")

    p9_script = tmp_path / "p9_gate.ps1"
    mods = p9_modules if p9_modules is not None else ["test_p9_only"]
    p9_script.write_text("\n".join(f"tests\\{m}.py" for m in mods) + "\n", encoding="utf-8")

    known_path = tmp_path / "known_failures.txt"
    known_path.write_text("\n".join(known_lines or []) + "\n", encoding="utf-8")
    return artifacts, p9_script, known_path


def _run_cli(
    artifacts: Path,
    p9_script: Path,
    known_path: Path,
    *extra_args: str,
) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if k not in ("GITHUB_STEP_SUMMARY", "CI_TODAY")}
    env["CI_KNOWN_FAILURES"] = str(known_path)
    return subprocess.run(
        [sys.executable, str(CI_DIR / "compare_failures.py"), str(artifacts), str(p9_script), *extra_args],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )


def test_not_expired_before_and_on_expiry_date_passes(tmp_path: Path) -> None:
    fid = "controller: tests.test_legacy::test_preexisting"
    artifacts, p9, known = _make_fixture(
        tmp_path,
        controller_head=[fid],
        controller_base=[fid],
        known_lines=[f"{fid} # board#235 waiting; remove after 2026-12-12"],
    )

    for today_str in ("2026-12-11", "2026-12-12"):
        proc = _run_cli(artifacts, p9, known, "--today", today_str)
        assert proc.returncode == 0, proc.stdout + proc.stderr
        assert "no new failures, P9 scope clean" in proc.stdout
        assert "expired entries" not in proc.stdout


def test_expired_one_day_after_blocks_and_lists_test_id(tmp_path: Path) -> None:
    fid = "controller: tests.test_legacy::test_preexisting"
    artifacts, p9, known = _make_fixture(
        tmp_path,
        controller_head=[fid],
        controller_base=[fid],
        known_lines=[f"{fid} # board#235 waiting; remove after 2026-12-12"],
    )

    proc = _run_cli(artifacts, p9, known, "--today", "2026-12-13")
    assert proc.returncode == 1
    assert "blocked" in proc.stdout
    assert "allowlist: expired entries" in proc.stdout
    assert fid in proc.stdout
    assert "2026-12-12" in proc.stdout


@pytest.mark.parametrize(
    "bad_line",
    [
        "controller: tests.test_x::test_a # board#235 bad; remove after 2026-13-01",
        "controller: tests.test_x::test_a # board#235 bad; remove after 2026-02-30",
        "controller: tests.test_x::test_a # board#235 bad; remove after 2026-12-1",
        "controller: tests.test_x::test_a # board#235 bad; remove after tomorrow",
        "controller: tests.test_x::test_a # board#235 bad; remove after",
        "controller: tests.test_x::test_a # board#235 dup; remove after 2026-12-12; remove after 2026-12-15",
    ],
)
def test_invalid_date_format_fails_parse_and_blocks(tmp_path: Path, bad_line: str) -> None:
    artifacts, p9, known = _make_fixture(tmp_path, known_lines=[bad_line])

    entries, errors = cf.read_known_failures(known)
    assert entries == {}
    assert len(errors) == 1

    proc = _run_cli(artifacts, p9, known, "--today", "2026-12-11")
    assert proc.returncode == 1
    assert "allowlist: invalid format" in proc.stdout


def test_missing_remove_after_fails_parse_per_w3(tmp_path: Path) -> None:
    """Wei W3 decision: every allowlist entry MUST carry `remove after YYYY-MM-DD`."""
    fid = "controller: tests.test_legacy::test_no_expiry"
    artifacts, p9, known = _make_fixture(
        tmp_path,
        controller_head=[fid],
        controller_base=[fid],
        known_lines=[f"{fid} # board#235 skipped-dead-code"],
    )

    entries, errors = cf.read_known_failures(known)
    assert entries == {}
    assert len(errors) == 1
    assert "missing required `remove after YYYY-MM-DD`" in errors[0]

    proc = _run_cli(artifacts, p9, known, "--today", "2026-12-11")
    assert proc.returncode == 1
    assert "allowlist: invalid format" in proc.stdout


def test_expired_and_now_passing_reports_both_messages(tmp_path: Path) -> None:
    fid = "controller: tests.test_legacy::test_now_green"
    artifacts, p9, known = _make_fixture(
        tmp_path,
        controller_head=[],
        controller_base=[],
        known_lines=[f"{fid} # board#235 fixed-on-main; remove after 2026-12-12"],
    )

    proc = _run_cli(artifacts, p9, known, "--today", "2026-12-13")
    assert proc.returncode == 1
    assert "allowlist: expired entries" in proc.stdout
    assert "now passing — delete this line from ci/known_failures.txt" in proc.stdout
    assert "### controller: known failures now passing (remove from ci/known_failures.txt)" in proc.stdout
    assert proc.stdout.count(fid) >= 2


def test_duplicate_allowlist_entry_fails_parse(tmp_path: Path) -> None:
    fid = "controller: tests.test_legacy::test_dup"
    artifacts, p9, known = _make_fixture(
        tmp_path,
        known_lines=[
            f"{fid} # board#235 first; remove after 2026-12-20",
            f"{fid} # board#235 second; remove after 2026-12-25",
        ],
    )
    _, errors = cf.read_known_failures(known)
    assert any("duplicate entry" in e for e in errors)

    proc = _run_cli(artifacts, p9, known, "--today", "2026-12-11")
    assert proc.returncode == 1


def test_invalid_today_cli_flag_exits_nonzero(tmp_path: Path) -> None:
    artifacts, p9, known = _make_fixture(tmp_path, known_lines=[])
    proc = _run_cli(artifacts, p9, known, "--today", "2026-13-01")
    assert proc.returncode != 0
    assert "invalid --today date" in proc.stderr


def test_cli_supports_stacked_main_positional_args(tmp_path: Path) -> None:
    artifacts, p9, known = _make_fixture(tmp_path, known_lines=[])
    main_cache = tmp_path / "main-cache"
    main_cache.mkdir()
    for suite in ("worker", "frontend", "hygiene", "service"):
        (main_cache / f"failures-{suite}.txt").write_text("", encoding="utf-8")
    (main_cache / "failures-controller-1.txt").write_text("", encoding="utf-8")

    proc = _run_cli(artifacts, p9, known, str(main_cache), "4dc09f56", "--today", "2026-12-11")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "## vs main 4dc09f56 (informational, not blocking)" in proc.stdout


def test_repo_known_failures_file_valid_and_unexpired_through_1212() -> None:
    repo_known = CI_DIR / "known_failures.txt"
    entries, errors = cf.read_known_failures(repo_known)
    assert errors == [], f"ci/known_failures.txt parse errors: {errors}"
    assert len(entries) == 19
    # All 12 transition entries expiring 2026-12-12 were removed after passing on main (4dc09f56).
    assert cf.find_expired_entries(entries, date(2026, 12, 11)) == []
    assert cf.find_expired_entries(entries, date(2026, 12, 12)) == []
    assert cf.find_expired_entries(entries, date(2026, 12, 13)) == []
    # #555 entries (7) expire strictly after 2026-12-15.
    expired_1216 = cf.find_expired_entries(entries, date(2026, 12, 16))
    assert len(expired_1216) == 7
    assert all("test_nav_l3_daily_publication" in fid for fid, _ in expired_1216)


def test_default_clock_uses_asia_taipei_not_utc(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Ubuntu CI runners use UTC; 2026-12-12T17:00Z is already 2026-12-13 01:00 Asia/Taipei."""
    monkeypatch.delenv("CI_TODAY", raising=False)
    class _FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            utc_instant = datetime(2026, 12, 12, 17, 0, 0, tzinfo=timezone.utc)
            return utc_instant.astimezone(tz) if tz is not None else utc_instant.replace(tzinfo=None)

    monkeypatch.setattr(cf, "datetime", _FixedDatetime)
    assert cf.today_taipei() == date(2026, 12, 13)

    fid = "controller: tests.test_legacy::test_tz_boundary"
    artifacts, p9, known = _make_fixture(
        tmp_path,
        controller_head=[fid],
        controller_base=[fid],
        known_lines=[f"{fid} # board#235 tz-check; remove after 2026-12-12"],
    )
    blocked, report = cf.evaluate_gate(artifacts, p9_script=p9, known_path=known)
    assert blocked is True
    assert "as of 2026-12-13 Asia/Taipei" in report
    assert fid in report


def test_ci_today_env_var_fallback_and_precedence(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    fid = "controller: tests.test_legacy::test_env_today"
    artifacts, p9, known = _make_fixture(
        tmp_path,
        controller_head=[fid],
        controller_base=[fid],
        known_lines=[f"{fid} # board#235 env-check; remove after 2026-12-12"],
    )
    monkeypatch.setenv("CI_TODAY", "2026-12-13")
    blocked, report = cf.evaluate_gate(artifacts, p9_script=p9, known_path=known)
    assert blocked is True
    assert "as of 2026-12-13 Asia/Taipei" in report

    # Explicit `today` parameter overrides CI_TODAY.
    blocked_override, _ = cf.evaluate_gate(artifacts, p9_script=p9, known_path=known, today=date(2026, 12, 12))
    assert blocked_override is False
