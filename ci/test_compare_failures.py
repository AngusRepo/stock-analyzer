"""Local unit and CLI tests for ci/compare_failures.py allowlist expiry enforcement (board#628 PR-C).

Division of coverage:
- `ml-controller/tests/test_ci_compare_failures.py` runs in CI (`controller` shards) and tests the
  end-to-end subprocess gate contract (critical scope, W3 mandatory `remove after`, `CI_TODAY`, expiry).
- This file tests direct Python helpers (`read_known_failures`, `find_expired_entries`, `evaluate_gate`),
  parser edge cases, Asia/Taipei timezone boundary handling, stacked-PR `main` args, and the live repo
  `ci/known_failures.txt` invariants.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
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
    critical_modules: list[str] | None = None,
    create_test_files: bool = True,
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

    critical_file = tmp_path / "critical_controller_tests.txt"
    mods = critical_modules if critical_modules is not None else ["test_critical_only"]
    critical_file.write_text(
        "\n".join(f"ml-controller/tests/{m}.py" for m in mods) + ("\n" if mods else ""),
        encoding="utf-8",
    )
    if create_test_files:
        tests_dir = tmp_path / "ml-controller" / "tests"
        tests_dir.mkdir(parents=True, exist_ok=True)
        for m in mods:
            (tests_dir / f"{m}.py").write_text("", encoding="utf-8")

    known_path = tmp_path / "known_failures.txt"
    known_path.write_text("\n".join(known_lines or []) + "\n", encoding="utf-8")
    return artifacts, critical_file, known_path


def _run_cli(
    artifacts: Path,
    critical_file: Path,
    known_path: Path,
    *extra_args: str,
    repo_root: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if k not in ("GITHUB_STEP_SUMMARY", "CI_TODAY")}
    env["CI_KNOWN_FAILURES"] = str(known_path)
    cmd = [sys.executable, str(CI_DIR / "compare_failures.py"), str(artifacts), str(critical_file), *extra_args]
    if repo_root is not None:
        cmd.extend(["--repo-root", str(repo_root)])
    elif critical_file.parent != CI_DIR:
        cmd.extend(["--repo-root", str(critical_file.parent)])
    return subprocess.run(
        cmd,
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
        assert "no new failures, critical scope clean" in proc.stdout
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


REPO_KNOWN = CI_DIR / "known_failures.txt"
CRITICAL_LIST = CI_DIR / "critical_controller_tests.txt"


def _repo_allowlist() -> dict[str, date]:
    entries, errors = cf.read_known_failures(REPO_KNOWN)
    assert errors == [], f"ci/known_failures.txt parse errors: {errors}"
    return entries


def test_repo_known_failures_file_parses_every_listed_line() -> None:
    # Counts come from the file itself, so fixing or adding an allowlisted failure on main needs no
    # edit here (board#677: a hard-coded 19 went stale when #566/#568 removed two entries).
    entries = _repo_allowlist()
    listed = [
        line.strip()
        for line in REPO_KNOWN.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert len(entries) == len(listed)
    for fid, expiry in entries.items():
        assert [f for f, _ in cf.find_expired_entries(entries, expiry) if f == fid] == []
        assert [f for f, _ in cf.find_expired_entries(entries, expiry + timedelta(days=1)) if f == fid] == [fid]


def _suite_of(failure_id: str) -> str:
    # Ids start with their suite, optionally followed by a shard or sub-suite ("controller-1: ...", "worker tsc: ...").
    suites = [s for s in cf.SUITES if failure_id.startswith(s)]
    assert suites, f"allowlist entry no suite can report: {failure_id}"
    return suites[0]


def _write_lists(root: Path, head: dict[str, set[str]], base: dict[str, set[str]]) -> None:
    for suite in cf.SUITES:
        for side, lists in (("head", head), ("base", base)):
            suite_dir = root / f"failures-{suite}-{side}"
            suite_dir.mkdir(parents=True)
            (suite_dir / "failures.txt").write_text("".join(f"{i}\n" for i in sorted(lists.get(suite, ()))), encoding="utf-8")


def test_repo_allowlist_admits_only_its_own_entries_and_new_failures_still_block(tmp_path: Path) -> None:
    """Runs the gate with the live allowlist and the real critical list: the listed failures on both sides
    pass, and a failure the base does not have blocks whether or not it is allowlisted."""
    entries = _repo_allowlist()
    by_suite: dict[str, set[str]] = {}
    for fid in entries:
        by_suite.setdefault(_suite_of(fid), set()).add(fid)
    # Earliest expiry: nothing is expired yet, so only the head-vs-base comparison decides.
    today = min(entries.values()).isoformat() if entries else "2026-12-11"

    clean = tmp_path / "clean"
    _write_lists(clean, by_suite, by_suite)
    proc = _run_cli(clean, CRITICAL_LIST, REPO_KNOWN, "--today", today, repo_root=REPO_ROOT)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "no new failures, critical scope clean" in proc.stdout
    for suite, ids in by_suite.items():
        assert f"| {suite} | {len(ids)} | {len(ids)} | **0** | **0** | **0** |" in proc.stdout

    unlisted_new = "controller: tests.test_board677_probe::test_not_in_allowlist"
    new_cases: list[tuple[str, str, dict[str, set[str]], dict[str, set[str]]]] = [
        ("unlisted", unlisted_new,
         {**by_suite, "controller": by_suite.get("controller", set()) | {unlisted_new}}, by_suite),
    ]
    if entries:
        # An allowlisted id the base does not have is a new failure, not a pre-existing one.
        listed_new = sorted(entries)[0]
        suite = _suite_of(listed_new)
        new_cases.append(("allowlisted", listed_new, by_suite, {**by_suite, suite: by_suite[suite] - {listed_new}}))
    for name, fid, head, base in new_cases:
        root = tmp_path / name
        _write_lists(root, head, base)
        proc = _run_cli(root, CRITICAL_LIST, REPO_KNOWN, "--today", today, repo_root=REPO_ROOT)
        assert proc.returncode == 1, (name, proc.stdout)
        assert f"### {_suite_of(fid)}: new failures\n- `{fid}`" in proc.stdout, (name, proc.stdout)


def test_critical_controller_list_validation_blocks_missing_blank_or_nonexistent(tmp_path: Path) -> None:
    """SPEC #969: missing list, blank/comment-only list, or entry pointing to nonexistent file MUST block CI."""
    modules, errors = cf.read_critical_controller_tests(CRITICAL_LIST, repo_root=REPO_ROOT)
    assert errors == [], errors
    assert len(modules) >= 45

    artifacts, _, known = _make_fixture(tmp_path / "missing", known_lines=[])
    proc_missing = _run_cli(artifacts, tmp_path / "does_not_exist.txt", known, "--today", "2026-12-11")
    assert proc_missing.returncode == 1
    assert "file not found" in proc_missing.stdout

    artifacts_blank, blank_list, known_blank = _make_fixture(
        tmp_path / "blank", known_lines=[], critical_modules=[]
    )
    blank_list.write_text("# comment only\n\n   \n", encoding="utf-8")
    proc_blank = _run_cli(artifacts_blank, blank_list, known_blank, "--today", "2026-12-11")
    assert proc_blank.returncode == 1
    assert "empty list" in proc_blank.stdout

    artifacts_ghost, ghost_list, known_ghost = _make_fixture(
        tmp_path / "ghost",
        known_lines=[],
        critical_modules=["test_does_not_exist_at_all"],
        create_test_files=False,
    )
    proc_ghost = _run_cli(artifacts_ghost, ghost_list, known_ghost, "--today", "2026-12-11")
    assert proc_ghost.returncode == 1
    assert "missing test file `ml-controller/tests/test_does_not_exist_at_all.py`" in proc_ghost.stdout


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
    blocked, report = cf.evaluate_gate(artifacts, critical_tests_file=p9, known_path=known, repo_root=tmp_path)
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
    blocked, report = cf.evaluate_gate(artifacts, critical_tests_file=p9, known_path=known, repo_root=tmp_path)
    assert blocked is True
    assert "as of 2026-12-13 Asia/Taipei" in report

    # Explicit `today` parameter overrides CI_TODAY.
    blocked_override, _ = cf.evaluate_gate(
        artifacts, critical_tests_file=p9, known_path=known, today=date(2026, 12, 12), repo_root=tmp_path
    )
    assert blocked_override is False


# ---------------------------------------------------------------------------
# Test-count ratchet & REMOVED-TESTS waiver coverage (board#146)
# ---------------------------------------------------------------------------

DEFAULT_COUNTS: dict[str, tuple[int, int]] = {
    "worker": (100, 2),
    "controller": (500, 5),
    "frontend": (80, 1),
    "service": (60, 0),
    "shioaji": (30, 0),
    "r33_colab": (40, 1),
}


def _make_counts_fixture(
    tmp_path: Path,
    *,
    head_counts: dict[str, tuple[int, int] | None] | None = None,
    base_counts: dict[str, tuple[int, int] | None] | None = None,
    pr_body: str | None = None,
    raw_head_counts: dict[str, str] | None = None,
) -> tuple[Path, Path, Path, Path | None]:
    artifacts, p9, known = _make_fixture(tmp_path, known_lines=[])
    h_map = dict(DEFAULT_COUNTS)
    b_map = dict(DEFAULT_COUNTS)
    if head_counts:
        h_map.update(head_counts)  # type: ignore[arg-type]
    if base_counts:
        b_map.update(base_counts)  # type: ignore[arg-type]

    for suite in DEFAULT_COUNTS:
        for side, cmap in (("head", h_map), ("base", b_map)):
            suite_dir = artifacts / f"failures-{suite}-{side}"
            if side == "head" and raw_head_counts and suite in raw_head_counts:
                (suite_dir / "counts.txt").write_text(raw_head_counts[suite], encoding="utf-8")
                continue
            val = cmap.get(suite)
            if val is not None:
                executed, skipped = val
                (suite_dir / "counts.txt").write_text(
                    f"{suite}: executed={executed} skipped={skipped}\n",
                    encoding="utf-8",
                )

    pr_body_path: Path | None = None
    if pr_body is not None:
        pr_body_path = tmp_path / "pr_body.md"
        pr_body_path.write_text(pr_body, encoding="utf-8")
    return artifacts, p9, known, pr_body_path


def test_counts_executed_drop_without_removed_tests_blocks(tmp_path: Path) -> None:
    artifacts, p9, known, _ = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (99, 2)},
        base_counts={"worker": (100, 2)},
    )
    proc = _run_cli(artifacts, p9, known, "--check-counts", "--today", "2026-12-11")
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "worker" in proc.stdout
    assert "100" in proc.stdout and "99" in proc.stdout
    assert "deficit=1" in proc.stdout or "-1" in proc.stdout


def test_counts_executed_drop_with_matching_removed_tests_passes_with_warning(tmp_path: Path) -> None:
    pr_body = (
        "Summary of change.\n\n"
        "REMOVED-TESTS:\n"
        "- worker: src/lib/legacy.test.ts :: old path — feature retired in board#146\n"
    )
    artifacts, p9, known, pr_body_path = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (99, 2)},
        base_counts={"worker": (100, 2)},
        pr_body=pr_body,
    )
    assert pr_body_path is not None
    proc = _run_cli(
        artifacts, p9, known, "--check-counts", "--pr-body", str(pr_body_path), "--today", "2026-12-11"
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "REMOVED-TESTS" in proc.stdout
    assert "worker" in proc.stdout
    assert "⚠️" in proc.stdout


def test_counts_removed_tests_insufficient_entries_blocks(tmp_path: Path) -> None:
    pr_body = (
        "REMOVED-TESTS:\n"
        "- worker: src/lib/a.test.ts :: test_one — deleted obsolete endpoint\n"
    )
    artifacts, p9, known, pr_body_path = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (98, 2)},
        base_counts={"worker": (100, 2)},
        pr_body=pr_body,
    )
    assert pr_body_path is not None
    proc = _run_cli(
        artifacts, p9, known, "--check-counts", "--pr-body", str(pr_body_path), "--today", "2026-12-11"
    )
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "worker" in proc.stdout
    assert "deficit=2" in proc.stdout


@pytest.mark.parametrize(
    "bad_body",
    [
        # Missing <suite>: prefix
        "REMOVED-TESTS:\n- src/lib/a.test.ts — retired\n",
        # Unknown suite prefix
        "REMOVED-TESTS:\n- bogus: src/lib/a.test.ts — retired\n",
        # Missing em-dash and reason
        "REMOVED-TESTS:\n- worker: src/lib/a.test.ts\n",
        # Empty reason after em-dash
        "REMOVED-TESTS:\n- worker: src/lib/a.test.ts —   \n",
        # Empty test id before em-dash
        "REMOVED-TESTS:\n- worker:   — retired\n",
        # Wrong suite (controller entry cannot waive worker drop)
        "REMOVED-TESTS:\n- controller: tests/test_x.py — retired\n",
        # Inside fenced code block (documentation example must not count)
        "```markdown\nREMOVED-TESTS:\n- worker: src/lib/a.test.ts — example\n```\n",
    ],
)
def test_counts_malformed_removed_tests_lines_do_not_count(tmp_path: Path, bad_body: str) -> None:
    artifacts, p9, known, pr_body_path = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (99, 2)},
        base_counts={"worker": (100, 2)},
        pr_body=bad_body,
    )
    assert pr_body_path is not None
    proc = _run_cli(
        artifacts, p9, known, "--check-counts", "--pr-body", str(pr_body_path), "--today", "2026-12-11"
    )
    assert proc.returncode == 1, (bad_body, proc.stdout)


def test_counts_skipped_increase_with_same_executed_blocks(tmp_path: Path) -> None:
    artifacts, p9, known, _ = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (100, 3)},
        base_counts={"worker": (100, 2)},
    )
    proc = _run_cli(artifacts, p9, known, "--check-counts", "--today", "2026-12-11")
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "worker" in proc.stdout
    assert "skipped" in proc.stdout


def test_counts_converting_one_test_to_skip_has_deficit_one_not_two(tmp_path: Path) -> None:
    """Changing 1 test to test.skip causes executed -1 AND skipped +1; 1 REMOVED-TESTS entry covers it."""
    pr_body = "REMOVED-TESTS:\n- worker: src/lib/foo.test.ts :: bar — temporarily skipped per board#999\n"
    artifacts, p9, known, pr_body_path = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (99, 3)},
        base_counts={"worker": (100, 2)},
        pr_body=pr_body,
    )
    assert pr_body_path is not None
    proc = _run_cli(
        artifacts, p9, known, "--check-counts", "--pr-body", str(pr_body_path), "--today", "2026-12-11"
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "⚠️" in proc.stdout


def test_counts_base_missing_passes_and_prints_unavailable(tmp_path: Path) -> None:
    artifacts, p9, known, _ = _make_counts_fixture(
        tmp_path,
        base_counts={"worker": None},
    )
    proc = _run_cli(artifacts, p9, known, "--check-counts", "--today", "2026-12-11")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "counts: worker base unavailable" in proc.stdout


def test_counts_head_missing_with_failures_present_blocks(tmp_path: Path) -> None:
    artifacts, p9, known, _ = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": None},
        base_counts={"worker": None},
    )
    proc = _run_cli(artifacts, p9, known, "--check-counts", "--today", "2026-12-11")
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "counts: worker head missing" in proc.stdout


def test_counts_malformed_head_counts_file_blocks_as_missing(tmp_path: Path) -> None:
    artifacts, p9, known, _ = _make_counts_fixture(
        tmp_path,
        raw_head_counts={"worker": "corrupted garbage\n"},
    )
    proc = _run_cli(artifacts, p9, known, "--check-counts", "--today", "2026-12-11")
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "counts: worker head missing" in proc.stdout


def test_counts_controller_one_shard_missing_counts_treated_as_missing(tmp_path: Path) -> None:
    """When 1 of 5 controller shards lacks counts.txt, merge_shards omits controller counts."""
    artifacts, p9, known, _ = _make_counts_fixture(
        tmp_path,
        head_counts={"controller": None},
        base_counts={"controller": None},
    )
    # Remove pre-created merged controller dirs and let merge_shards.py build them from 5 shards.
    for side in ("head", "base"):
        merged_dir = artifacts / f"failures-controller-{side}"
        for child in merged_dir.iterdir():
            child.unlink()
        merged_dir.rmdir()
        for shard in range(1, 6):
            sdir = artifacts / f"failures-controller-{shard}-{side}"
            sdir.mkdir(parents=True)
            (sdir / "failures.txt").write_text("", encoding="utf-8")
            # On head: shard 3 is missing counts.txt; on base: all 5 shards have counts.txt.
            if side == "base" or shard != 3:
                (sdir / "counts.txt").write_text(f"controller-{shard}: executed=100 skipped=1\n", encoding="utf-8")

    merge_proc = subprocess.run(
        [sys.executable, str(CI_DIR / "merge_shards.py"), str(artifacts), "5"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert merge_proc.returncode == 0, merge_proc.stdout + merge_proc.stderr
    assert (artifacts / "failures-controller-base" / "counts.txt").exists()
    assert not (artifacts / "failures-controller-head" / "counts.txt").exists()

    proc = _run_cli(artifacts, p9, known, "--check-counts", "--today", "2026-12-11")
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "counts: controller head missing" in proc.stdout


def test_counts_head_increase_passes(tmp_path: Path) -> None:
    artifacts, p9, known, _ = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (105, 1), "controller": (520, 5)},
        base_counts={"worker": (100, 2), "controller": (500, 5)},
    )
    proc = _run_cli(artifacts, p9, known, "--check-counts", "--today", "2026-12-11")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "100" in proc.stdout and "105" in proc.stdout


def test_counts_stacked_main_section_is_informational_only(tmp_path: Path) -> None:
    artifacts, p9, known, _ = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (95, 2)},
        base_counts={"worker": (95, 2)},
    )
    main_cache = tmp_path / "main-cache"
    main_cache.mkdir()
    for suite, (ex, sk) in DEFAULT_COUNTS.items():
        if suite == "controller":
            (main_cache / "failures-controller-1.txt").write_text("", encoding="utf-8")
            (main_cache / "counts-controller-1.txt").write_text(
                f"controller-1: executed={ex} skipped={sk}\n", encoding="utf-8"
            )
        else:
            (main_cache / f"failures-{suite}.txt").write_text("", encoding="utf-8")
            (main_cache / f"counts-{suite}.txt").write_text(
                f"{suite}: executed={ex} skipped={sk}\n", encoding="utf-8"
            )
    (main_cache / "failures-hygiene.txt").write_text("", encoding="utf-8")

    proc = _run_cli(
        artifacts, p9, known, str(main_cache), "4dc09f56", "--check-counts", "--today", "2026-12-11"
    )
    # Head matches stack base (95 == 95), even though head < main (95 < 100): must NOT block!
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "## vs main 4dc09f56 (informational, not blocking)" in proc.stdout
    assert "-5" in proc.stdout


def test_counts_duplicate_removed_tests_entry_does_not_double_count(tmp_path: Path) -> None:
    dup_body = (
        "REMOVED-TESTS:\n"
        "- worker: src/lib/a.test.ts :: test_one — retired\n"
        "- worker: src/lib/a.test.ts :: test_one — retired\n"
    )
    artifacts, p9, known, pr_body_path = _make_counts_fixture(
        tmp_path,
        head_counts={"worker": (98, 2)},
        base_counts={"worker": (100, 2)},
        pr_body=dup_body,
    )
    assert pr_body_path is not None
    proc = _run_cli(
        artifacts, p9, known, "--check-counts", "--pr-body", str(pr_body_path), "--today", "2026-12-11"
    )
    assert proc.returncode == 1, proc.stdout + proc.stderr
    assert "entries=1" in proc.stdout
