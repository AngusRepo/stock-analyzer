"""CI cross-suite Python test overlap guard tests (board#783).

Verifies that:
1. Under the live repo + `ci/run_suite.sh`, zero unallowlisted Python test files
   are collected by >= 2 CI suites.
2. All 6 `scripts/r33_colab/verify_publish/tests/test_*.py` files run in `r33_colab`
   and 0 of them run in `controller-1..6`, while `service` retains its allowlisted
   `REQUIRE_TORCH_CONTRACT_TEST=1` torch contract entry for `test_artifact_gate.py`.
3. Re-introducing any overlap (e.g. adding `verify_publish` or another `r33_colab` test
   file into `controller-1`) causes `ci/check_suite_overlap.py` to fail closed (exit 1).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path
import subprocess
import sys

REPO = Path(__file__).resolve().parents[2]
CI_DIR = REPO / "ci"
CHECK_SCRIPT = CI_DIR / "check_suite_overlap.py"
RUN_SUITE = CI_DIR / "run_suite.sh"

VERIFY_PUBLISH_FILES = frozenset({
    "scripts/r33_colab/verify_publish/tests/test_artifact_gate.py",
    "scripts/r33_colab/verify_publish/tests/test_compare.py",
    "scripts/r33_colab/verify_publish/tests/test_full_fit_verifier.py",
    "scripts/r33_colab/verify_publish/tests/test_oof_npz_safe.py",
    "scripts/r33_colab/verify_publish/tests/test_oof_verifier.py",
    "scripts/r33_colab/verify_publish/tests/test_publisher_and_cli.py",
})


def _load_checker():
    spec = importlib.util.spec_from_file_location("ci_check_suite_overlap", CHECK_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _run_checker(*extra_args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(CHECK_SCRIPT), *extra_args],
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )


def test_live_repo_has_zero_unallowlisted_suite_overlaps() -> None:
    proc = _run_checker("--repo-root", str(REPO), "--run-suite", str(RUN_SUITE), "--shards", "6")
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    assert proc.stdout.strip() == ""
    assert "0 unallowlisted overlaps" in proc.stderr


def test_verify_publish_six_files_only_in_r33_colab_not_controller_and_service_torch_retained() -> None:
    checker = _load_checker()
    suite_files = checker.collect_python_suite_files(REPO, RUN_SUITE, shards=6)

    # All 6 verify_publish test files are collected by r33_colab.
    assert VERIFY_PUBLISH_FILES.issubset(suite_files["r33_colab"])

    # None of the 6 verify_publish test files are collected by any controller shard.
    for shard in range(1, 7):
        sname = f"controller-{shard}"
        leaked = VERIFY_PUBLISH_FILES & suite_files[sname]
        assert not leaked, f"{sname} unexpectedly collected verify_publish files: {sorted(leaked)}"

    # service retains its torch weights_only contract test (explicitly allowlisted).
    torch_contract_file = "scripts/r33_colab/verify_publish/tests/test_artifact_gate.py"
    assert torch_contract_file in suite_files["service"]
    assert torch_contract_file in checker.ALLOWED_OVERLAPS
    assert checker.ALLOWED_OVERLAPS[torch_contract_file][0] == frozenset({"r33_colab", "service"})

    # controller-1 retains cloudsql offline tests and excludes *_live.py.
    cloudsql_in_c1 = {p for p in suite_files["controller-1"] if p.startswith("scripts/cloudsql/tests/")}
    assert len(cloudsql_in_c1) >= 1
    assert not any(p.endswith("_live.py") for p in cloudsql_in_c1)

    # All ml-controller/tests/test_*.py files (including this file) are partitioned cleanly across shards 1..6.
    controller_union = set().union(*(suite_files[f"controller-{k}"] for k in range(1, 7)))
    assert "ml-controller/tests/test_ci_suite_overlap.py" in controller_union
    assert checker.find_overlaps(suite_files) == {}


def test_hygiene_suite_invokes_check_suite_overlap() -> None:
    checker = _load_checker()
    blocks = checker.parse_suite_blocks(RUN_SUITE.read_text(encoding="utf-8"))
    hygiene_text = "\n".join(blocks["hygiene"])
    assert "check_suite_overlap.py" in hygiene_text


def test_duplicate_verify_publish_in_controller_1_fails_closed(tmp_path: Path) -> None:
    original = RUN_SUITE.read_text(encoding="utf-8")
    anchor = '# Cloud SQL Stage 0 offline unit tests (non-live, non-local-wrangler; S0-1 F4).'
    assert anchor in original
    injected = (
        "    if [ -d ../scripts/r33_colab/verify_publish/tests ]; then\n"
        "      mapfile -t r33_colab_tests < <(cd .. && find scripts/r33_colab/verify_publish/tests -name 'test_*.py' -type f | sort)\n"
        "    fi\n"
        f"    {anchor}"
    )
    mutated = tmp_path / "run_suite.sh"
    mutated.write_text(original.replace(anchor, injected, 1), encoding="utf-8")

    proc = _run_checker("--repo-root", str(REPO), "--run-suite", str(mutated), "--shards", "6")
    assert proc.returncode == 1, f"expected overlap failure, got rc={proc.returncode}\n{proc.stderr}"
    for rel_path in VERIFY_PUBLISH_FILES:
        assert rel_path in proc.stdout, f"missing {rel_path} from stdout:\n{proc.stdout}"
    # Even allowlisted test_artifact_gate.py MUST fail when also collected by controller-1.
    assert "test_artifact_gate.py (controller-1, r33_colab, service)" in proc.stdout


def test_duplicate_single_pytest_target_across_controller_1_and_r33_colab_fails_closed(tmp_path: Path) -> None:
    original = RUN_SUITE.read_text(encoding="utf-8")
    anchor = '# Cloud SQL Stage 0 offline unit tests (non-live, non-local-wrangler; S0-1 F4).'
    assert anchor in original
    injected = (
        "    python -m pytest ../scripts/r33_colab/runner/tests/test_runner.py -q || true\n"
        f"    {anchor}"
    )
    mutated = tmp_path / "run_suite.sh"
    mutated.write_text(original.replace(anchor, injected, 1), encoding="utf-8")

    proc = _run_checker("--repo-root", str(REPO), "--run-suite", str(mutated), "--shards", "6")
    assert proc.returncode == 1
    assert "suite-overlap: scripts/r33_colab/runner/tests/test_runner.py (controller-1, r33_colab)" in proc.stdout


def test_find_overlaps_unit_cases() -> None:
    checker = _load_checker()
    # Unallowlisted duplicate across controller-1 and r33_colab -> flagged
    overlaps = checker.find_overlaps({
        "controller-1": {"scripts/r33_colab/verify_publish/tests/test_compare.py"},
        "r33_colab": {"scripts/r33_colab/verify_publish/tests/test_compare.py"},
    })
    assert overlaps == {
        "scripts/r33_colab/verify_publish/tests/test_compare.py": ["controller-1", "r33_colab"]
    }

    # Exact allowlisted pair -> clean
    assert checker.find_overlaps({
        "r33_colab": {"scripts/r33_colab/verify_publish/tests/test_artifact_gate.py"},
        "service": {"scripts/r33_colab/verify_publish/tests/test_artifact_gate.py"},
    }) == {}

    # Allowlisted file leaking into a 3rd suite -> flagged
    assert checker.find_overlaps({
        "controller-1": {"scripts/r33_colab/verify_publish/tests/test_artifact_gate.py"},
        "r33_colab": {"scripts/r33_colab/verify_publish/tests/test_artifact_gate.py"},
        "service": {"scripts/r33_colab/verify_publish/tests/test_artifact_gate.py"},
    }) == {
        "scripts/r33_colab/verify_publish/tests/test_artifact_gate.py": [
            "controller-1",
            "r33_colab",
            "service",
        ]
    }

    # Duplicate across two controller shards -> flagged
    assert checker.find_overlaps({
        "controller-1": {"ml-controller/tests/test_foo.py"},
        "controller-2": {"ml-controller/tests/test_foo.py"},
    }) == {"ml-controller/tests/test_foo.py": ["controller-1", "controller-2"]}


def test_malformed_run_suite_fails_closed(tmp_path: Path) -> None:
    broken = tmp_path / "run_suite.sh"
    broken.write_text("#!/usr/bin/env bash\necho nothing\n", encoding="utf-8")
    proc = _run_checker("--repo-root", str(REPO), "--run-suite", str(broken), "--shards", "6")
    assert proc.returncode == 1
    assert "suite-overlap-error:" in proc.stdout
