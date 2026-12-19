"""Equivalence classifier (E / N / D) and FS feature-list comparator for C8 & C10.

Implements SPEC §2.5 exact thresholds:
- `E`: identical key order + byte-identical raw / rank / target arrays.
- `N`: identical keys; `max|Δ| <= 1e-6 * max(1, |x|)`; Spearman >= 0.99999;
       rank-different row share <= 0.0001 (0.01%).
- `D`: everything else (fail-closed).
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

import numpy as np
from scipy.stats import rankdata, spearmanr

from .artifact_gate import load_oof_npz

GRADE_EXACT = "E"
GRADE_NUMERIC = "N"
GRADE_DRIFT = "D"

NUMERIC_REL_TOL = 1e-6
NUMERIC_MIN_SPEARMAN = 0.99999
NUMERIC_MAX_RANK_DIFF_SHARE = 0.0001  # 0.01%


@dataclass(frozen=True)
class ArrayPayload:
    """Normalized array container for OOF .npz artifacts or full-fit forward outputs."""

    keys: tuple[Any, ...]
    raw_scores: np.ndarray
    rank_scores: np.ndarray | None = None
    targets: np.ndarray | None = None


@dataclass(frozen=True)
class EquivalenceReport:
    """Structured E / N / D equivalence evaluation report."""

    grade: str
    reason: str
    row_count_ref: int
    row_count_cand: int
    same_key_order: bool
    same_key_set: bool
    bytes_identical: bool
    max_abs_diff: float | None
    max_scaled_diff: float | None
    spearman: float | None
    rank_diff_count: int | None
    rank_diff_share: float | None
    thresholds: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "grade": self.grade,
            "reason": self.reason,
            "row_count_ref": self.row_count_ref,
            "row_count_cand": self.row_count_cand,
            "same_key_order": self.same_key_order,
            "same_key_set": self.same_key_set,
            "bytes_identical": self.bytes_identical,
            "max_abs_diff": self.max_abs_diff,
            "max_scaled_diff": self.max_scaled_diff,
            "spearman": self.spearman,
            "rank_diff_count": self.rank_diff_count,
            "rank_diff_share": self.rank_diff_share,
            "thresholds": dict(self.thresholds),
        }


def _thresholds_dict() -> dict[str, float]:
    return {
        "numeric_rel_tol": NUMERIC_REL_TOL,
        "numeric_min_spearman": NUMERIC_MIN_SPEARMAN,
        "numeric_max_rank_diff_share": NUMERIC_MAX_RANK_DIFF_SHARE,
    }


def _normalize_key(key: Any) -> Any:
    if isinstance(key, list):
        return tuple(_normalize_key(item) for item in key)
    if isinstance(key, tuple):
        return tuple(_normalize_key(item) for item in key)
    return str(key)


def _arrays_byte_identical(a: np.ndarray | None, b: np.ndarray | None) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    arr_a = np.ascontiguousarray(a)
    arr_b = np.ascontiguousarray(b)
    return arr_a.dtype == arr_b.dtype and arr_a.shape == arr_b.shape and arr_a.tobytes() == arr_b.tobytes()


def _max_scaled_delta(ref: np.ndarray, cand: np.ndarray) -> tuple[float, float]:
    ref_f = np.asarray(ref, dtype=np.float64).reshape(-1)
    cand_f = np.asarray(cand, dtype=np.float64).reshape(-1)
    abs_diff = np.abs(cand_f - ref_f)
    scale = np.maximum(1.0, np.abs(ref_f))
    scaled = abs_diff / scale
    return float(np.max(abs_diff)), float(np.max(scaled))


def _drift_report(
    *,
    reason: str,
    n_ref: int,
    n_cand: int,
    same_key_order: bool,
    same_key_set: bool,
    max_abs_diff: float | None = None,
    max_scaled_diff: float | None = None,
    spearman_val: float | None = None,
    rank_diff_count: int | None = None,
    rank_diff_share: float | None = None,
) -> EquivalenceReport:
    return EquivalenceReport(
        grade=GRADE_DRIFT,
        reason=reason,
        row_count_ref=n_ref,
        row_count_cand=n_cand,
        same_key_order=same_key_order,
        same_key_set=same_key_set,
        bytes_identical=False,
        max_abs_diff=max_abs_diff,
        max_scaled_diff=max_scaled_diff,
        spearman=spearman_val,
        rank_diff_count=rank_diff_count,
        rank_diff_share=rank_diff_share,
        thresholds=_thresholds_dict(),
    )


def compare_arrays(reference: ArrayPayload, candidate: ArrayPayload) -> EquivalenceReport:
    """Classify two aligned or alignable array payloads into E, N, or D."""
    ref_keys = tuple(_normalize_key(k) for k in reference.keys)
    cand_keys = tuple(_normalize_key(k) for k in candidate.keys)
    n_ref = len(ref_keys)
    n_cand = len(cand_keys)

    ref_raw = np.asarray(reference.raw_scores).reshape(-1)
    cand_raw = np.asarray(candidate.raw_scores).reshape(-1)
    if n_ref == 0 or n_cand == 0:
        return _drift_report(
            reason="empty_array",
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=False,
            same_key_set=False,
        )
    if len(ref_raw) != n_ref or len(cand_raw) != n_cand:
        return _drift_report(
            reason="raw_length_mismatch",
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=False,
            same_key_set=False,
        )

    # Check presence parity for optional rank_scores and targets.
    if (reference.rank_scores is None) != (candidate.rank_scores is None):
        return _drift_report(
            reason="rank_scores_presence_mismatch",
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=ref_keys == cand_keys,
            same_key_set=set(ref_keys) == set(cand_keys) and n_ref == n_cand,
        )
    if (reference.targets is None) != (candidate.targets is None):
        return _drift_report(
            reason="targets_presence_mismatch",
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=ref_keys == cand_keys,
            same_key_set=set(ref_keys) == set(cand_keys) and n_ref == n_cand,
        )

    ref_rank = np.asarray(reference.rank_scores).reshape(-1) if reference.rank_scores is not None else None
    cand_rank = np.asarray(candidate.rank_scores).reshape(-1) if candidate.rank_scores is not None else None
    ref_target = np.asarray(reference.targets).reshape(-1) if reference.targets is not None else None
    cand_target = np.asarray(candidate.targets).reshape(-1) if candidate.targets is not None else None

    if ref_rank is not None and (len(ref_rank) != n_ref or len(cand_rank) != n_cand):  # type: ignore[arg-type]
        return _drift_report(
            reason="rank_length_mismatch",
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=False,
            same_key_set=False,
        )
    if ref_target is not None and (len(ref_target) != n_ref or len(cand_target) != n_cand):  # type: ignore[arg-type]
        return _drift_report(
            reason="target_length_mismatch",
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=False,
            same_key_set=False,
        )

    same_key_order = ref_keys == cand_keys
    same_key_set = (n_ref == n_cand) and (set(ref_keys) == set(cand_keys))

    # Grade E: identical key order + byte-identical raw/rank/target.
    if same_key_order:
        if (
            _arrays_byte_identical(ref_raw, cand_raw)
            and _arrays_byte_identical(ref_rank, cand_rank)
            and _arrays_byte_identical(ref_target, cand_target)
        ):
            return EquivalenceReport(
                grade=GRADE_EXACT,
                reason="exact_byte_match",
                row_count_ref=n_ref,
                row_count_cand=n_cand,
                same_key_order=True,
                same_key_set=True,
                bytes_identical=True,
                max_abs_diff=0.0,
                max_scaled_diff=0.0,
                spearman=1.0,
                rank_diff_count=0,
                rank_diff_share=0.0,
                thresholds=_thresholds_dict(),
            )

    # Grade N requires identical keys.
    if not same_key_set:
        return _drift_report(
            reason="keys_mismatch",
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=same_key_order,
            same_key_set=False,
        )

    # Align candidate onto reference key order when order differs.
    if not same_key_order:
        if len(set(ref_keys)) != n_ref or len(set(cand_keys)) != n_cand:
            return _drift_report(
                reason="duplicate_keys_ambiguous_alignment",
                n_ref=n_ref,
                n_cand=n_cand,
                same_key_order=False,
                same_key_set=True,
            )
        cand_index = {key: idx for idx, key in enumerate(cand_keys)}
        order_idx = np.asarray([cand_index[key] for key in ref_keys], dtype=np.int64)
        cand_raw = cand_raw[order_idx]
        if cand_rank is not None:
            cand_rank = cand_rank[order_idx]
        if cand_target is not None:
            cand_target = cand_target[order_idx]

    # Reject any non-finite numeric values in N comparison.
    arrays_to_check = [ref_raw, cand_raw]
    if ref_rank is not None and cand_rank is not None:
        arrays_to_check.extend([ref_rank, cand_rank])
    if ref_target is not None and cand_target is not None:
        arrays_to_check.extend([ref_target, cand_target])
    if any(not bool(np.all(np.isfinite(np.asarray(arr, dtype=np.float64)))) for arr in arrays_to_check):
        return _drift_report(
            reason="non_finite_values",
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=same_key_order,
            same_key_set=True,
        )

    raw_abs, raw_scaled = _max_scaled_delta(ref_raw, cand_raw)
    max_abs = raw_abs
    max_scaled = raw_scaled

    if ref_target is not None and cand_target is not None:
        t_abs, t_scaled = _max_scaled_delta(ref_target, cand_target)
        max_abs = max(max_abs, t_abs)
        max_scaled = max(max_scaled, t_scaled)

    if ref_rank is not None and cand_rank is not None:
        r_abs, r_scaled = _max_scaled_delta(ref_rank, cand_rank)
        max_abs = max(max_abs, r_abs)
        max_scaled = max(max_scaled, r_scaled)

    # Compute Spearman correlation on aligned raw_scores.
    ref_raw_f = np.asarray(ref_raw, dtype=np.float64)
    cand_raw_f = np.asarray(cand_raw, dtype=np.float64)
    if n_ref < 2:
        spearman_val = float("nan")
    elif np.all(ref_raw_f == ref_raw_f[0]) and np.all(cand_raw_f == cand_raw_f[0]):
        spearman_val = 1.0 if raw_scaled <= NUMERIC_REL_TOL else 0.0
    else:
        res = spearmanr(ref_raw_f, cand_raw_f)
        spearman_val = float(res.statistic)

    # Compute rank-different row share.
    if ref_rank is not None and cand_rank is not None:
        rank_diff_count = int(np.sum(np.asarray(cand_rank, dtype=np.float64) != np.asarray(ref_rank, dtype=np.float64)))
    else:
        ref_ord = rankdata(ref_raw_f, method="average")
        cand_ord = rankdata(cand_raw_f, method="average")
        rank_diff_count = int(np.sum(cand_ord != ref_ord))
    rank_diff_share = float(rank_diff_count) / float(n_ref)

    tol_ok = max_scaled <= NUMERIC_REL_TOL
    spearman_ok = math.isfinite(spearman_val) and spearman_val >= NUMERIC_MIN_SPEARMAN
    rank_ok = rank_diff_share <= NUMERIC_MAX_RANK_DIFF_SHARE

    if tol_ok and spearman_ok and rank_ok:
        return EquivalenceReport(
            grade=GRADE_NUMERIC,
            reason="numeric_within_tolerance",
            row_count_ref=n_ref,
            row_count_cand=n_cand,
            same_key_order=same_key_order,
            same_key_set=True,
            bytes_identical=False,
            max_abs_diff=max_abs,
            max_scaled_diff=max_scaled,
            spearman=spearman_val,
            rank_diff_count=rank_diff_count,
            rank_diff_share=rank_diff_share,
            thresholds=_thresholds_dict(),
        )

    reasons: list[str] = []
    if not tol_ok:
        reasons.append("max_scaled_diff_exceeded")
    if not spearman_ok:
        reasons.append("spearman_below_threshold")
    if not rank_ok:
        reasons.append("rank_diff_share_exceeded")

    return _drift_report(
        reason=",".join(reasons),
        n_ref=n_ref,
        n_cand=n_cand,
        same_key_order=same_key_order,
        same_key_set=True,
        max_abs_diff=max_abs,
        max_scaled_diff=max_scaled,
        spearman_val=spearman_val if math.isfinite(spearman_val) else None,
        rank_diff_count=rank_diff_count,
        rank_diff_share=rank_diff_share,
    )


def load_array_payload(path: Path, *, legacy: bool = False) -> ArrayPayload:
    """Load an OOF `.npz` artifact or forward-output `.json` file into an ArrayPayload.

    Uses B3 `load_oof_npz` (never calls numpy unpickling). Strict mode (`legacy=False`) is the default.
    """
    file_path = Path(path)
    suffix = file_path.suffix.lower()
    if suffix == ".npz":
        data = load_oof_npz(file_path, legacy=legacy)
        files = set(data.keys())
        if "dates" in files and "symbols" in files:
            dates = [str(d)[:10] for d in np.asarray(data["dates"]).reshape(-1)]
            symbols = [str(s) for s in np.asarray(data["symbols"]).reshape(-1)]
            keys = tuple(zip(dates, symbols))
        elif "keys" in files:
            keys = tuple(_normalize_key(k) for k in np.asarray(data["keys"]).reshape(-1).tolist())
        else:
            raise ValueError(f"npz_keys_missing:{file_path}")
        raw_key = next((k for k in ("raw_scores", "scores", "predictions") if k in files), None)
        if raw_key is None:
            raise ValueError(f"npz_raw_scores_missing:{file_path}")
        raw_scores = np.asarray(data[raw_key]).reshape(-1)
        rank_scores = np.asarray(data["rank_scores"]).reshape(-1) if "rank_scores" in files else None
        targets = np.asarray(data["targets"]).reshape(-1) if "targets" in files else None
        return ArrayPayload(keys=keys, raw_scores=raw_scores, rank_scores=rank_scores, targets=targets)

    if suffix == ".json":
        obj = json.loads(file_path.read_text(encoding="utf-8"))
        if not isinstance(obj, Mapping):
            raise ValueError(f"json_array_payload_not_object:{file_path}")
        if "predictions" in obj and isinstance(obj["predictions"], Mapping):
            preds = obj["predictions"]
            keys = tuple(str(k) for k in preds.keys())
            raw_scores = np.asarray(list(preds.values()), dtype=np.float64)
            return ArrayPayload(keys=keys, raw_scores=raw_scores)
        if "dates" in obj and "symbols" in obj:
            keys = tuple((str(d)[:10], str(s)) for d, s in zip(obj["dates"], obj["symbols"]))
        elif "keys" in obj:
            keys = tuple(_normalize_key(k) for k in obj["keys"])
        else:
            raise ValueError(f"json_keys_missing:{file_path}")
        raw_key = next((k for k in ("raw_scores", "scores", "predictions") if k in obj), None)
        if raw_key is None:
            raise ValueError(f"json_raw_scores_missing:{file_path}")
        raw_scores = np.asarray(obj[raw_key], dtype=np.float64).reshape(-1)
        rank_scores = np.asarray(obj["rank_scores"], dtype=np.float64).reshape(-1) if "rank_scores" in obj else None
        targets = np.asarray(obj["targets"], dtype=np.float64).reshape(-1) if "targets" in obj else None
        return ArrayPayload(keys=keys, raw_scores=raw_scores, rank_scores=rank_scores, targets=targets)

    raise ValueError(f"unsupported_array_payload_format:{file_path.suffix}")


def compare_files(
    reference_path: Path,
    candidate_path: Path,
    *,
    legacy_reference: bool = False,
) -> EquivalenceReport:
    """Load and compare two `.npz` or `.json` output files.

    Candidate `.npz` is ALWAYS loaded strictly (`legacy=False`); historical Modal
    reference `.npz` may opt into `legacy_reference=True` (restricted string-only unpickler).
    """
    return compare_arrays(
        load_array_payload(reference_path, legacy=legacy_reference),
        load_array_payload(candidate_path, legacy=False),
    )


def load_feature_list(path: Path) -> list[str]:
    """Load an ordered FS feature list from JSON or newline-delimited text."""
    file_path = Path(path)
    if file_path.suffix.lower() == ".json":
        obj = json.loads(file_path.read_text(encoding="utf-8"))
        if isinstance(obj, list):
            return [str(x) for x in obj]
        if isinstance(obj, Mapping):
            pool = obj.get("feature_pool")
            if isinstance(pool, Mapping):
                for key in ("tree_active", "active", "selected_features", "features"):
                    if isinstance(pool.get(key), list):
                        return [str(x) for x in pool[key]]
            for key in ("tree_active", "active", "selected_features", "features"):
                if isinstance(obj.get(key), list):
                    return [str(x) for x in obj[key]]
        raise ValueError(f"feature_list_not_found_in_json:{file_path}")
    return [line.strip() for line in file_path.read_text(encoding="utf-8").splitlines() if line.strip()]


def compare_feature_lists(
    reference_features: Sequence[str],
    candidate_features: Sequence[str],
) -> dict[str, Any]:
    """Produce ordered + set diff comparison report for FS feature lists."""
    ref_list = [str(f) for f in reference_features]
    cand_list = [str(f) for f in candidate_features]
    ref_set = set(ref_list)
    cand_set = set(cand_list)

    exact_order_match = ref_list == cand_list
    exact_set_match = ref_set == cand_set and len(ref_list) == len(cand_list)
    union = ref_set | cand_set
    shared = ref_set & cand_set
    jaccard = 1.0 if not union else float(len(shared)) / float(len(union))

    ref_pos = {name: idx for idx, name in enumerate(ref_list)}
    cand_pos = {name: idx for idx, name in enumerate(cand_list)}
    order_diffs = [
        {"feature": name, "ref_index": ref_pos[name], "cand_index": cand_pos[name]}
        for name in sorted(shared, key=lambda n: ref_pos[n])
        if ref_pos[name] != cand_pos[name]
    ]

    if exact_order_match:
        status = "exact_match"
    elif exact_set_match:
        status = "set_match_reordered"
    else:
        status = "set_diff"

    return {
        "status": status,
        "exact_order_match": exact_order_match,
        "exact_set_match": exact_set_match,
        "ref_count": len(ref_list),
        "cand_count": len(cand_list),
        "shared_count": len(shared),
        "jaccard": jaccard,
        "only_in_ref": sorted(ref_set - cand_set),
        "only_in_cand": sorted(cand_set - ref_set),
        "order_diffs": order_diffs,
    }
