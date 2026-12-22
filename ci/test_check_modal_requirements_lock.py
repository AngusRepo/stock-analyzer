#!/usr/bin/env python3
"""Unit & contract tests for ci/check_modal_requirements_lock.py (board#774).

Runs standalone under stdlib unittest (invoked by `ci/run_suite.sh hygiene`) and under pytest.
"""
from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import unittest

CI_DIR = Path(__file__).resolve().parent
if str(CI_DIR) not in sys.path:
    sys.path.insert(0, str(CI_DIR))

import check_modal_requirements_lock as checker  # noqa: E402

BASE_LOCK = """\
# sample modal_lock.txt
aiohttp==3.14.4
Mako==1.4.2
numpy==1.26.4
pandas==2.3.3
pillow==12.3.0
pyarrow==25.0.1
rtdl_num_embeddings==0.0.12
timesfm==2.0.1
torch-geometric==2.8.0.post1
"""

BASE_REQ = """\
numpy==1.26.4
pandas[pyarrow]>=2.2.0
pyarrow==25.0.1
aiohttp==3.14.4
Mako==1.4.2
Pillow>=12.2.0
rtdl-num-embeddings==0.0.12
timesfm[torch]==2.0.1
torch-geometric==2.8.0.post1
"""


class CheckModalRequirementsLockTests(unittest.TestCase):
    def test_baseline_passes_with_normalization_and_extras(self) -> None:
        errors = checker.check_requirements_against_lock(BASE_REQ, BASE_LOCK)
        self.assertEqual(errors, [])

    def test_exact_version_mismatch_fails(self) -> None:
        """SPEC §5 test 1: exact pinned version != lock version must fail."""
        drifted_lock = BASE_LOCK.replace("aiohttp==3.14.4", "aiohttp==3.13.5").replace(
            "Mako==1.4.2", "Mako==1.3.11"
        )
        errors = checker.check_requirements_against_lock(BASE_REQ, drifted_lock)
        self.assertIn("version_mismatch:aiohttp:req=3.14.4:lock=3.13.5", errors)
        self.assertIn("version_mismatch:mako:req=1.4.2:lock=1.3.11", errors)

    def test_range_specifier_not_containing_lock_fails(self) -> None:
        """SPEC §5 test 2: range specifier that excludes lock version must fail."""
        req_high_min = BASE_REQ.replace("pandas[pyarrow]>=2.2.0", "pandas[pyarrow]>=2.4.0")
        errors_min = checker.check_requirements_against_lock(req_high_min, BASE_LOCK)
        self.assertIn("range_mismatch:pandas:req=>=2.4.0:lock=2.3.3", errors_min)

        req_upper = BASE_REQ.replace("pandas[pyarrow]>=2.2.0", "pandas[pyarrow]>=2.2.0,<2.3.0")
        errors_upper = checker.check_requirements_against_lock(req_upper, BASE_LOCK)
        self.assertIn("range_mismatch:pandas:req=<2.3.0:lock=2.3.3", errors_upper)

        req_tilde = BASE_REQ.replace("pandas[pyarrow]>=2.2.0", "pandas~=2.2.0")
        errors_tilde = checker.check_requirements_against_lock(req_tilde, BASE_LOCK)
        self.assertIn("range_mismatch:pandas:req=~=2.2.0:lock=2.3.3", errors_tilde)

        req_neq = BASE_REQ.replace("Pillow>=12.2.0", "Pillow>=12.2.0,!=12.3.0")
        errors_neq = checker.check_requirements_against_lock(req_neq, BASE_LOCK)
        self.assertIn("range_mismatch:pillow:req=!=12.3.0:lock=12.3.0", errors_neq)

    def test_package_missing_in_lock_fails(self) -> None:
        """SPEC §5 test 3: package present in requirements.txt but absent from lock must fail."""
        req_extra = BASE_REQ + "unfrozen-pkg==1.2.3\n"
        errors = checker.check_requirements_against_lock(req_extra, BASE_LOCK)
        self.assertIn("missing_in_lock:unfrozen-pkg:==1.2.3", errors)

    def test_removing_pyarrow_version_from_requirements_fails(self) -> None:
        """SPEC §5 test 4: removing pyarrow pin (deleted line, bare name, or range) must fail."""
        # (a) Deleting pyarrow==25.0.1 completely (leaving only pandas[pyarrow]>=2.2.0)
        req_deleted = BASE_REQ.replace("pyarrow==25.0.1\n", "")
        errors_del = checker.check_requirements_against_lock(req_deleted, BASE_LOCK)
        self.assertIn("required_exact_pin_missing:pyarrow", errors_del)

        # (b) Stripping ==25.0.1 to leave bare `pyarrow`
        req_bare = BASE_REQ.replace("pyarrow==25.0.1", "pyarrow")
        errors_bare = checker.check_requirements_against_lock(req_bare, BASE_LOCK)
        self.assertIn("missing_version_specifier:pyarrow", errors_bare)

        # (c) Loosening exact pin to an open range `pyarrow>=25.0.0`
        req_range = BASE_REQ.replace("pyarrow==25.0.1", "pyarrow>=25.0.0")
        errors_range = checker.check_requirements_against_lock(req_range, BASE_LOCK)
        self.assertIn("required_exact_pin_not_exact:pyarrow:>=25.0.0", errors_range)

        # (d) Wildcard pin `pyarrow==25.*` is also not an exact pin
        req_wild = BASE_REQ.replace("pyarrow==25.0.1", "pyarrow==25.*")
        errors_wild = checker.check_requirements_against_lock(req_wild, BASE_LOCK)
        self.assertIn("required_exact_pin_not_exact:pyarrow:==25.*", errors_wild)

    def test_pep440_post_pre_and_wildcard_semantics(self) -> None:
        lock = "pkg-a==2.8.0.post1\npkg-b==1.0.0rc1\npyarrow==25.0.1\n"
        req_ok = "pkg_a>=2.8.0\npkg-b>=1.0.0a1,<1.0.0\npyarrow==25.0.1\n"
        self.assertEqual(checker.check_requirements_against_lock(req_ok, lock), [])

        req_bad = "pkg_a==2.8.0\npkg-b>=1.0.0\npyarrow==25.0.1\n"
        errs = checker.check_requirements_against_lock(req_bad, lock)
        self.assertIn("version_mismatch:pkg-a:req=2.8.0:lock=2.8.0.post1", errs)
        self.assertIn("range_mismatch:pkg-b:req=>=1.0.0:lock=1.0.0rc1", errs)

    def test_duplicate_and_malformed_lines_fail_closed(self) -> None:
        req_dup = BASE_REQ + "Mako==1.4.2\n"
        self.assertIn(
            "duplicate_requirement:mako",
            checker.check_requirements_against_lock(req_dup, BASE_LOCK),
        )
        req_bad = BASE_REQ + "-r other.txt\n"
        self.assertTrue(
            any(e.startswith("unsupported_requirement_directive:") for e in checker.check_requirements_against_lock(req_bad, BASE_LOCK))
        )

    def test_cli_exits_zero_on_matching_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            req_p = Path(tmp) / "requirements.txt"
            lock_p = Path(tmp) / "modal_lock.txt"
            req_p.write_text(BASE_REQ, encoding="utf-8")
            lock_p.write_text(BASE_LOCK, encoding="utf-8")
            self.assertEqual(checker.check_files(req_p, lock_p), [])
            self.assertEqual(checker.main([str(req_p), str(lock_p)]), 0)

    def test_cli_exits_nonzero_on_drift(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            req_p = Path(tmp) / "requirements.txt"
            lock_p = Path(tmp) / "modal_lock.txt"
            req_p.write_text(BASE_REQ, encoding="utf-8")
            lock_p.write_text(BASE_LOCK.replace("aiohttp==3.14.4", "aiohttp==3.13.5"), encoding="utf-8")
            self.assertEqual(checker.main([str(req_p), str(lock_p)]), 1)


if __name__ == "__main__":
    unittest.main()
