"""Unit & M6 poison tests for B3 safe `.npz` wrapper delegating to canonical `services.oof_npz_safe`.

Strictly pickle-free (`allow_pickle=False` only) with zero `pickle.Unpickler` under
`scripts/r33_colab/verify_publish/`; verifies sentinel 0 executions under both
`legacy=False` (strict) and `legacy=True` (restricted string-only unpickler).
"""
from __future__ import annotations

import io
import json
import pickle
import zipfile
from pathlib import Path

import numpy as np
import pytest
from numpy.lib import format as npy_format

from scripts.r33_colab.verify_publish.artifact_gate import (
    inspect_npz_headers,
    is_colab_cohort_manifest,
    load_oof_npz,
    resolve_oof_legacy_mode,
)
from scripts.r33_colab.verify_publish.common import VerificationError

_POISON_SENTINEL_HITS: list[str] = []


def _record_poison_hit(tag: str) -> str:
    _POISON_SENTINEL_HITS.append(tag)
    return f"PWNED:{tag}"


class _PoisonReducePayload:
    """Deliberate __reduce__ payload that triggers `_record_poison_hit` if ever unpickled."""

    def __init__(self, tag: str) -> None:
        self.tag = tag

    def __reduce__(self):
        return (_record_poison_hit, (self.tag,))


def _write_object_npy_bytes(arr: np.ndarray) -> bytes:
    """Serialize an object ndarray to `.npy` bytes matching numpy protocol 3 framing."""
    buf = io.BytesIO()
    npy_format.write_array_header_1_0(
        buf,
        {"descr": "|O", "fortran_order": False, "shape": arr.shape},
    )
    buf.write(pickle.dumps(arr, protocol=3))
    return buf.getvalue()


def _write_numeric_npy_bytes(arr: np.ndarray) -> bytes:
    buf = io.BytesIO()
    npy_format.write_array(buf, arr, allow_pickle=False)
    return buf.getvalue()


def _build_npz_from_members(members: list[tuple[str, bytes]]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, raw in members:
            zf.writestr(name, raw)
    return buf.getvalue()


def test_strict_and_legacy_load_clean_unicode_npz():
    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        dates=np.array(["2026-12-04", "2026-12-05"], dtype=str),
        symbols=np.array(["2330", "2317"], dtype=str),
        raw_scores=np.array([0.5, -0.25], dtype=np.float64),
        metadata=np.array(json.dumps({"cohort_id": "c1"}), dtype=str),
    )
    raw = buf.getvalue()

    for legacy_flag in (False, True):
        loaded = load_oof_npz(raw, legacy=legacy_flag)
        assert set(loaded.keys()) == {"dates", "symbols", "raw_scores", "metadata"}
        assert loaded["dates"].dtype.kind == "U"
        assert loaded["dates"].tolist() == ["2026-12-04", "2026-12-05"]
        assert loaded["symbols"].tolist() == ["2330", "2317"]
        assert np.allclose(loaded["raw_scores"], [0.5, -0.25])
        assert json.loads(str(loaded["metadata"].item())) == {"cohort_id": "c1"}


def test_legacy_modal_object_string_arrays_rejected_in_strict_and_converted_in_legacy():
    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        dates=np.array(["2026-12-04", "2026-12-05"], dtype=object),
        symbols=np.array(["2330", "2317"], dtype=object),
        markets=np.array(["TWSE", "TWSE"], dtype=object),
        empty_strings=np.array([], dtype=object),
        raw_scores=np.array([1.25, -0.75], dtype=np.float64),
        metadata=np.array(json.dumps({"legacy": True}), dtype=object),
    )
    raw = buf.getvalue()

    # Strict mode MUST reject immediately.
    with pytest.raises(VerificationError) as exc_strict:
        load_oof_npz(raw, legacy=False)
    assert exc_strict.value.code == "npz_object_dtype_forbidden"
    assert set(exc_strict.value.details["object_members"]) == {
        "dates.npy",
        "symbols.npy",
        "markets.npy",
        "empty_strings.npy",
        "metadata.npy",
    }

    # Legacy mode decodes string-only object arrays safely and converts to <U.
    loaded = load_oof_npz(raw, legacy=True)
    for key in ("dates", "symbols", "markets", "empty_strings", "metadata"):
        assert loaded[key].dtype.kind == "U"
    assert loaded["dates"].tolist() == ["2026-12-04", "2026-12-05"]
    assert loaded["symbols"].tolist() == ["2330", "2317"]
    assert loaded["empty_strings"].shape == (0,)
    assert json.loads(str(loaded["metadata"].item())) == {"legacy": True}


def test_m6_poisoned_dates_and_metadata_zero_sentinel_executions_strict_and_legacy():
    _POISON_SENTINEL_HITS.clear()

    # Case 1: Poison `dates` (while `metadata` is clean <U) — M6 eager header scan catches it!
    poison_dates = np.empty(2, dtype=object)
    poison_dates[0] = "2026-12-04"
    poison_dates[1] = _PoisonReducePayload("dates_member")

    raw_poison_dates = _build_npz_from_members([
        ("metadata.npy", _write_numeric_npy_bytes(np.array(json.dumps({"ok": True}), dtype=str))),
        ("raw_scores.npy", _write_numeric_npy_bytes(np.array([0.1, 0.2], dtype=np.float64))),
        ("dates.npy", _write_object_npy_bytes(poison_dates)),
    ])

    with pytest.raises(VerificationError) as exc_strict_dates:
        load_oof_npz(raw_poison_dates, legacy=False)
    assert exc_strict_dates.value.code == "npz_object_dtype_forbidden"
    assert _POISON_SENTINEL_HITS == []

    with pytest.raises(VerificationError) as exc_legacy_dates:
        load_oof_npz(raw_poison_dates, legacy=True)
    assert exc_legacy_dates.value.code == "npz_legacy_forbidden_global"
    assert _POISON_SENTINEL_HITS == []

    # Case 2: Poison `metadata` as a 0-d dtype=object array with __reduce__!
    poison_meta = np.empty((), dtype=object)
    poison_meta[()] = _PoisonReducePayload("metadata_member")

    raw_poison_meta = _build_npz_from_members([
        ("dates.npy", _write_numeric_npy_bytes(np.array(["2026-12-04"], dtype=str))),
        ("raw_scores.npy", _write_numeric_npy_bytes(np.array([0.5], dtype=np.float64))),
        ("metadata.npy", _write_object_npy_bytes(poison_meta)),
    ])

    with pytest.raises(VerificationError) as exc_strict_meta:
        load_oof_npz(raw_poison_meta, legacy=False)
    assert exc_strict_meta.value.code == "npz_object_dtype_forbidden"
    assert _POISON_SENTINEL_HITS == []

    with pytest.raises(VerificationError) as exc_legacy_meta:
        load_oof_npz(raw_poison_meta, legacy=True)
    assert exc_legacy_meta.value.code == "npz_legacy_forbidden_global"
    assert _POISON_SENTINEL_HITS == []


def test_legacy_rejects_non_string_object_element():
    mixed = np.array(["2026-12-04", 12345], dtype=object)
    raw = _build_npz_from_members([
        ("dates.npy", _write_object_npy_bytes(mixed)),
    ])
    with pytest.raises(VerificationError) as exc_info:
        load_oof_npz(raw, legacy=True)
    assert exc_info.value.code == "npz_legacy_non_string_element"


def test_npz_rejects_non_npy_member_and_duplicate_member(tmp_path: Path):
    raw_non_npy = _build_npz_from_members([
        ("raw_scores.npy", _write_numeric_npy_bytes(np.array([1.0], dtype=np.float64))),
        ("evil.pkl", b"not-npy"),
    ])
    with pytest.raises(VerificationError) as exc_non:
        inspect_npz_headers(raw_non_npy, allow_object=False)
    assert exc_non.value.code == "npz_non_npy_member"

    # Duplicate member name (craft zip with two `dates.npy` entries: first clean, second poisoned).
    dup_path = tmp_path / "dup.npz"
    with zipfile.ZipFile(dup_path, "w") as zf:
        zf.writestr("dates.npy", _write_numeric_npy_bytes(np.array(["2026-12-04"], dtype=str)))
        zf.writestr("dates.npy", _write_object_npy_bytes(np.array(["2026-12-04"], dtype=object)))

    with pytest.raises(VerificationError) as exc_dup:
        load_oof_npz(dup_path, legacy=False)
    assert exc_dup.value.code == "npz_duplicate_member"


def test_npz_rejects_pickle_prefix_polyglot_f3():
    """F3: Reject pickle-prefix + valid .npz zip polyglot in both inspect_npz_headers and load_oof_npz."""
    _POISON_SENTINEL_HITS.clear()
    buf = io.BytesIO()
    np.savez_compressed(
        buf,
        dates=np.array(["2026-12-04"], dtype=str),
        raw_scores=np.array([0.5], dtype=np.float64),
    )
    polyglot = pickle.dumps(_PoisonReducePayload("npz_polyglot"), protocol=4) + buf.getvalue()

    with pytest.raises(VerificationError) as exc_hdr:
        inspect_npz_headers(polyglot, allow_object=False)
    assert exc_hdr.value.code == "artifact_zip_prefixed_data"

    for legacy_flag in (False, True):
        with pytest.raises(VerificationError) as exc_load:
            load_oof_npz(polyglot, legacy=legacy_flag)
        assert exc_load.value.code == "artifact_zip_prefixed_data"

    assert _POISON_SENTINEL_HITS == []


def test_f2_no_third_oof_npz_safe_copy_and_canonical_r5d_alignment():
    """CR r4 F2: Verify duplicate oof_npz_safe.py is deleted and verify_publish delegates to canonical services.oof_npz_safe."""
    from services import oof_npz_safe as canonical_oof_npz_safe

    verify_publish_dir = Path(__file__).resolve().parents[1]
    assert not (verify_publish_dir / "oof_npz_safe.py").exists()

    # Exact object identity with canonical services.oof_npz_safe (single source of truth).
    assert is_colab_cohort_manifest is canonical_oof_npz_safe.is_colab_cohort_manifest
    assert resolve_oof_legacy_mode is canonical_oof_npz_safe.resolve_oof_legacy_mode

    # R5d top-level-only producer semantics (#683 r4 4f58e126): unsigned nested dispatch/orchestrator_result ignored.
    assert is_colab_cohort_manifest({"producer": "colab"}) is True
    assert is_colab_cohort_manifest({"producer": "modal"}) is False
    assert is_colab_cohort_manifest({"dispatch": {"producer": "colab"}}) is None
    assert is_colab_cohort_manifest({"orchestrator_result": {"producer": "colab"}}) is None
    assert resolve_oof_legacy_mode({"producer": "colab"}, context="f2_test") is False
    assert resolve_oof_legacy_mode({"dispatch": {"producer": "colab"}}, context="f2_test") is True
