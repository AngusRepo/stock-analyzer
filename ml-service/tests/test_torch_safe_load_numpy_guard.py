"""NumPy major upgrade guard for legacy full-fit `.pt` `safe_globals` allowlist (board#740).

The regression fixtures in `test_c13a_no_pickle_deserialization.py` serialize `np.str_`
on the fly using the active NumPy runtime. If NumPy is bumped from 1.x to 2.x
(`numpy.core` -> `numpy._core`), synthetic in-test fixtures could keep passing while
the historical GCS full-fit `.pt` checkpoints (pickled under NumPy 1.x) fail to load.

Until board#740 Part B removes `LEGACY_FULL_FIT_PT_SAFE_GLOBALS` after M1-c verifies
all serving and rollback-reachable `.pt` artifacts load with plain `weights_only=True`,
this contract test blocks any unverified NumPy major bump across requirements, lockfiles,
runtime environment, and allowlisted global paths.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
_ML_SERVICE_DIR = str(ROOT / "ml-service")
if _ML_SERVICE_DIR not in sys.path:
    sys.path.insert(0, _ML_SERVICE_DIR)

LEGACY_PT_PROBE_VERIFIED_NUMPY_MAJOR = 1

NUMPY_MAJOR_MISMATCH_MESSAGE = (
    "board#740: numpy major changed; M1-c must re-run the legacy full-fit .pt read probe on GCS before bumping"
)

TRACKED_NUMPY_PIN_FILES: tuple[str, ...] = (
    "ml-service/requirements.txt",
    "ml-controller/requirements.txt",
    "scripts/r33_colab/env/lock/modal_lock.txt",
)

EXPECTED_ALLOWLIST_QUALNAMES: tuple[str, ...] = (
    "numpy.core.multiarray.scalar",
    "numpy.dtype",
    "numpy.dtypes.StrDType",
)

_NUMPY_LINE_RE = re.compile(r"^numpy(?:\[[^\]]*\])?(?=$|\s|[=<>!~;])", re.IGNORECASE)
_EXACT_NUMPY_PIN_RE = re.compile(
    r"^numpy(?:\[[^\]]*\])?\s*==\s*(\d+)\.\d+\.\d+(?:(?:\.post\d+|rc\d+|a\d+|b\d+|\.dev\d+))?(?:\s*;.*)?$",
    re.IGNORECASE,
)


def parse_pinned_numpy_major(requirements_text: str, *, source: str = "<requirements>") -> int:
    """Parse an exact `numpy==X.Y.Z` pin from requirements/lockfile text and return major X."""
    matches: list[tuple[int, str]] = []
    for lineno, raw_line in enumerate(requirements_text.splitlines(), start=1):
        line = raw_line.split("#", 1)[0].strip()
        if not line or line.startswith("-"):
            continue
        if not _NUMPY_LINE_RE.match(line):
            continue
        pin = _EXACT_NUMPY_PIN_RE.match(line)
        if not pin:
            raise ValueError(
                f"{source}:{lineno}: numpy requirement must be pinned as numpy==X.Y.Z, got {line!r}"
            )
        matches.append((int(pin.group(1)), line))

    if not matches:
        raise ValueError(f"{source}: missing pinned numpy==X.Y.Z requirement")
    if len(matches) > 1:
        raise ValueError(
            f"{source}: expected exactly one numpy requirement line, found {len(matches)}"
        )
    return matches[0][0]


def verify_pinned_numpy_major(
    requirements_text: str,
    *,
    source: str,
    verified_major: int | None = None,
) -> int:
    """Assert the pinned NumPy major in `requirements_text` equals the verified probe major."""
    expected_major = (
        LEGACY_PT_PROBE_VERIFIED_NUMPY_MAJOR if verified_major is None else verified_major
    )
    major = parse_pinned_numpy_major(requirements_text, source=source)
    assert major == expected_major, (
        f"{NUMPY_MAJOR_MISMATCH_MESSAGE} "
        f"(source={source}, pinned_major={major}, verified_major={expected_major})"
    )
    return major


def test_requirements_numpy_major_matches_verified_probe_major() -> None:
    for rel_path in TRACKED_NUMPY_PIN_FILES:
        req_path = ROOT / rel_path
        assert req_path.is_file(), f"missing tracked numpy pin file: {rel_path}"
        verify_pinned_numpy_major(req_path.read_text(encoding="utf-8"), source=rel_path)


def test_runtime_numpy_major_matches_verified_probe_major() -> None:
    runtime_major = int(np.__version__.split(".")[0])
    assert runtime_major == LEGACY_PT_PROBE_VERIFIED_NUMPY_MAJOR, (
        f"{NUMPY_MAJOR_MISMATCH_MESSAGE} "
        f"(runtime_numpy={np.__version__}, runtime_major={runtime_major}, "
        f"verified_major={LEGACY_PT_PROBE_VERIFIED_NUMPY_MAJOR})"
    )


def test_allowlist_globals_resolve_to_numpy_core_paths() -> None:
    from app import torch_safe_load

    resolved = tuple(
        f"{obj.__module__}.{obj.__qualname__}"
        for obj in torch_safe_load.LEGACY_FULL_FIT_PT_SAFE_GLOBALS
    )
    assert resolved == EXPECTED_ALLOWLIST_QUALNAMES, (
        f"{NUMPY_MAJOR_MISMATCH_MESSAGE} "
        f"(resolved_allowlist={resolved}, expected={EXPECTED_ALLOWLIST_QUALNAMES})"
    )


def test_guard_parser_rejects_missing_or_unpinned_numpy() -> None:
    with pytest.raises(ValueError, match="missing pinned numpy"):
        parse_pinned_numpy_major(
            "fastapi==0.121.0\n# numpy==1.26.4\nnumpydoc==1.7.0\ntorch==2.14.0\n",
            source="synthetic-missing",
        )

    for unpinned in ("numpy>=1.26\n", "numpy\n", "numpy~=1.26.4\n", "numpy==1.26.*\n"):
        with pytest.raises(ValueError, match="must be pinned as numpy==X.Y.Z"):
            parse_pinned_numpy_major(unpinned, source="synthetic-unpinned")

    with pytest.raises(ValueError, match="expected exactly one numpy requirement line"):
        parse_pinned_numpy_major(
            "numpy==1.26.4\nnumpy==1.26.4\n",
            source="synthetic-duplicate",
        )

    bumped_text = "fastapi==0.121.0\nnumpy==2.0.0\n"
    assert parse_pinned_numpy_major(bumped_text, source="synthetic-major-2") == 2
    with pytest.raises(AssertionError, match=re.escape(NUMPY_MAJOR_MISMATCH_MESSAGE)):
        verify_pinned_numpy_major(bumped_text, source="synthetic-major-2", verified_major=1)
