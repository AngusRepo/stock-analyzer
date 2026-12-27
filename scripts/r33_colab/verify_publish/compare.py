"""Equivalence classifier (E / N / R / D) and FS feature-list comparator for C8, C10 & Card #996.

Implements SPEC §2.5 + Card #996 §3 exact thresholds:
- `E`: identical key order + byte-identical raw / rank / target arrays.
- `N`: identical keys; `max|Δ| <= 1e-6 * max(1, |x|)`; Spearman >= 0.99999;
       rank-different row share <= 0.0001 (0.01%).
- `R` (Rank-similar, ONLY when `gpu_type="A100"` is explicitly passed):
       identical key set, byte-identical targets, official non-tree model from
       `alpha_model_roster` (TabM / TabM_MKT9 >= 0.90; other neural nets >= 0.80;
       tree models NEVER receive R; unknown models NEVER receive R), daily cross-sectional
       Spearman median >= threshold (multi-fold takes worst fold; `|ΔIC|` recorded only).
- `D`: everything else (fail-closed).
"""
from __future__ import annotations

import importlib.util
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
GRADE_RANK_SIMILAR = "R"
GRADE_DRIFT = "D"

GRADE_SEVERITY: Mapping[str, int] = {
    GRADE_EXACT: 0,
    GRADE_NUMERIC: 1,
    GRADE_RANK_SIMILAR: 2,
    GRADE_DRIFT: 3,
}

NUMERIC_REL_TOL = 1e-6
NUMERIC_MIN_SPEARMAN = 0.99999
NUMERIC_MAX_RANK_DIFF_SHARE = 0.0001  # 0.01%

RANK_SIMILAR_GPU_TYPE = "A100"
TABM_RANK_SIMILAR_MIN_SPEARMAN = 0.90
OTHER_NN_RANK_SIMILAR_MIN_SPEARMAN = 0.80
RANK_SIMILAR_MIN_DAYS = 5

_TREE_BASE_FAMILIES: frozenset[str] = frozenset({"LightGBM", "ExtraTrees", "XGBoost"})
_TABM_BASE_FAMILIES: frozenset[str] = frozenset({"TabM"})
_OTHER_NN_BASE_FAMILIES: frozenset[str] = frozenset({
    "ALSTM",
    "PatchTST",
    "iTransformer",
    "TimeXer",
    "GNN",
    "ModernNCA",
    "MASTER",
})


def _load_alpha_model_roster_module() -> Any:
    """Load official `alpha_model_roster.py` without mutating `sys.path`."""
    repo_root = Path(__file__).resolve().parents[3]
    for candidate in (
        repo_root / "ml-controller" / "services" / "alpha_model_roster.py",
        repo_root / "ml-service" / "app" / "alpha_model_roster.py",
    ):
        if candidate.is_file():
            spec = importlib.util.spec_from_file_location("_r33_compare_alpha_model_roster", candidate)
            if spec is not None and spec.loader is not None:
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                return mod
    raise FileNotFoundError(f"alpha_model_roster_not_found_under:{repo_root}")


def _build_roster_rank_similar_tables() -> tuple[dict[str, float], frozenset[str]]:
    """Build exact model->Spearman-threshold lookup from official `alpha_model_roster` (NEVER prefix guessing)."""
    roster = _load_alpha_model_roster_module()
    thresholds: dict[str, float] = {}
    tree_models: set[str] = set()

    def _register(model_name: str, base_family: str) -> None:
        if base_family in _TREE_BASE_FAMILIES:
            tree_models.add(model_name)
        elif base_family in _TABM_BASE_FAMILIES:
            thresholds[model_name] = TABM_RANK_SIMILAR_MIN_SPEARMAN
        elif base_family in _OTHER_NN_BASE_FAMILIES:
            thresholds[model_name] = OTHER_NN_RANK_SIMILAR_MIN_SPEARMAN

    for fam in getattr(roster, "R33_MODELS", ()):
        fam_str = str(fam).strip()
        if fam_str:
            _register(fam_str, fam_str)
    for fam in getattr(roster, "R33_EXCLUDED_MODELS", ()):
        fam_str = str(fam).strip()
        if fam_str in _TREE_BASE_FAMILIES:
            tree_models.add(fam_str)

    challenger_base = dict(getattr(roster, "R33_CHALLENGER_BASE", {}) or {})
    challenger_base.update(getattr(roster, "R33_VARIANT_CHALLENGER_BASE", {}) or {})
    for alias, base_spec in challenger_base.items():
        alias_str = str(alias).strip()
        if not alias_str or not isinstance(base_spec, (tuple, list)) or not base_spec:
            continue
        _register(alias_str, str(base_spec[0]).strip())

    return dict(sorted(thresholds.items())), frozenset(tree_models)


RANK_SIMILAR_SPEARMAN_THRESHOLDS, TREE_ROSTER_MODELS = _build_roster_rank_similar_tables()


def resolve_rank_similar_threshold(model_name: Any) -> tuple[float | None, str]:
    """Resolve official Grade R Spearman threshold from `alpha_model_roster` (exact match only)."""
    if not isinstance(model_name, str) or not model_name or model_name.strip() != model_name:
        return None, "unknown_model_for_rank_similar"
    if model_name in TREE_ROSTER_MODELS:
        return None, "tree_model_rank_similar_disallowed"
    if model_name in RANK_SIMILAR_SPEARMAN_THRESHOLDS:
        return float(RANK_SIMILAR_SPEARMAN_THRESHOLDS[model_name]), "ok"
    return None, "unknown_model_for_rank_similar"


@dataclass(frozen=True)
class ArrayPayload:
    """Normalized array container for OOF .npz artifacts or full-fit forward outputs."""

    keys: tuple[Any, ...]
    raw_scores: np.ndarray
    rank_scores: np.ndarray | None = None
    targets: np.ndarray | None = None


@dataclass(frozen=True)
class EquivalenceReport:
    """Structured E / N / R / D equivalence evaluation report."""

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
    median_daily_spearman: float | None = None
    min_daily_spearman: float | None = None
    common_score_days: int | None = None
    abs_delta_ic: float | None = None
    common_ic_days: int | None = None
    rank_similar_threshold: float | None = None
    gpu_type: str | None = None
    model_name: str | None = None
    targets_bytes_identical: bool | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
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
        if self.gpu_type is not None or self.median_daily_spearman is not None or self.rank_similar_threshold is not None:
            out.update({
                "gpu_type": self.gpu_type,
                "model_name": self.model_name,
                "median_daily_spearman": self.median_daily_spearman,
                "min_daily_spearman": self.min_daily_spearman,
                "common_score_days": self.common_score_days,
                "abs_delta_ic": self.abs_delta_ic,
                "common_ic_days": self.common_ic_days,
                "rank_similar_threshold": self.rank_similar_threshold,
                "targets_bytes_identical": self.targets_bytes_identical,
            })
        return out


@dataclass(frozen=True)
class MultiFoldEquivalenceReport:
    """Worst-fold aggregated equivalence report across multiple folds (Card #996 §3)."""

    grade: str
    reason: str
    gpu_type: str | None
    model_name: str | None
    fold_count: int
    worst_fold_id: str | None
    min_fold_median_daily_spearman: float | None
    max_abs_delta_ic: float | None
    rank_similar_threshold: float | None
    fold_reports: dict[str, EquivalenceReport]

    def to_dict(self) -> dict[str, Any]:
        return {
            "grade": self.grade,
            "reason": self.reason,
            "gpu_type": self.gpu_type,
            "model_name": self.model_name,
            "fold_count": self.fold_count,
            "worst_fold_id": self.worst_fold_id,
            "min_fold_median_daily_spearman": self.min_fold_median_daily_spearman,
            "max_abs_delta_ic": self.max_abs_delta_ic,
            "rank_similar_threshold": self.rank_similar_threshold,
            "folds": {fid: rep.to_dict() for fid, rep in sorted(self.fold_reports.items())},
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
    median_daily_spearman: float | None = None,
    min_daily_spearman: float | None = None,
    common_score_days: int | None = None,
    abs_delta_ic: float | None = None,
    common_ic_days: int | None = None,
    rank_similar_threshold: float | None = None,
    gpu_type: str | None = None,
    model_name: str | None = None,
    targets_bytes_identical: bool | None = None,
) -> EquivalenceReport:
    thresholds = _thresholds_dict()
    if rank_similar_threshold is not None:
        thresholds["rank_similar_min_median_daily_spearman"] = float(rank_similar_threshold)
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
        thresholds=thresholds,
        median_daily_spearman=median_daily_spearman,
        min_daily_spearman=min_daily_spearman,
        common_score_days=common_score_days,
        abs_delta_ic=abs_delta_ic,
        common_ic_days=common_ic_days,
        rank_similar_threshold=rank_similar_threshold,
        gpu_type=gpu_type,
        model_name=model_name,
        targets_bytes_identical=targets_bytes_identical,
    )


def _compute_daily_rank_metrics(
    ref_keys: tuple[Any, ...],
    ref_raw: np.ndarray,
    cand_raw: np.ndarray,
    targets: np.ndarray,
) -> tuple[float | None, float | None, int, float | None, int] | None:
    """Compute 10-year-backtest daily cross-sectional Spearman median + observability |ΔIC|.

    Returns `(median_daily_spearman, min_daily_spearman, common_score_days, abs_delta_ic, common_ic_days)`,
    or `None` if keys do not have a valid `(date, symbol)` structure.
    """
    indices_by_date: dict[str, list[int]] = {}
    for idx, key in enumerate(ref_keys):
        if not isinstance(key, tuple) or len(key) < 2:
            return None
        date_tok = str(key[0]).strip()
        sym_tok = str(key[1]).strip()
        if not date_tok or not sym_tok:
            return None
        indices_by_date.setdefault(date_tok, []).append(idx)

    ref_f = np.asarray(ref_raw, dtype=np.float64).reshape(-1)
    cand_f = np.asarray(cand_raw, dtype=np.float64).reshape(-1)
    targ_f = np.asarray(targets, dtype=np.float64).reshape(-1)

    rhos: list[float] = []
    ic_ref_by_day: dict[str, float] = {}
    ic_cand_by_day: dict[str, float] = {}

    for day in sorted(indices_by_date):
        idx_arr = np.asarray(indices_by_date[day], dtype=np.int64)
        va = ref_f[idx_arr]
        vb = cand_f[idx_arr]
        vt = targ_f[idx_arr]

        ok_score = np.isfinite(va) & np.isfinite(vb)
        if int(ok_score.sum()) >= 3 and float(np.std(va[ok_score])) > 0.0 and float(np.std(vb[ok_score])) > 0.0:
            r_val = float(spearmanr(va[ok_score], vb[ok_score]).statistic)
            if math.isfinite(r_val):
                rhos.append(r_val)

        ok_ic_a = np.isfinite(va) & np.isfinite(vt)
        if int(ok_ic_a.sum()) >= 3 and float(np.std(va[ok_ic_a])) > 0.0 and float(np.std(vt[ok_ic_a])) > 0.0:
            ic_a = float(spearmanr(va[ok_ic_a], vt[ok_ic_a]).statistic)
            if math.isfinite(ic_a):
                ic_ref_by_day[day] = ic_a

        ok_ic_b = np.isfinite(vb) & np.isfinite(vt)
        if int(ok_ic_b.sum()) >= 3 and float(np.std(vb[ok_ic_b])) > 0.0 and float(np.std(vt[ok_ic_b])) > 0.0:
            ic_b = float(spearmanr(vb[ok_ic_b], vt[ok_ic_b]).statistic)
            if math.isfinite(ic_b):
                ic_cand_by_day[day] = ic_b

    common_ic_days = sorted(set(ic_ref_by_day) & set(ic_cand_by_day))
    abs_delta_ic: float | None = None
    if common_ic_days:
        mean_a = float(np.mean([ic_ref_by_day[d] for d in common_ic_days]))
        mean_b = float(np.mean([ic_cand_by_day[d] for d in common_ic_days]))
        delta = abs(mean_b - mean_a)
        if math.isfinite(delta):
            abs_delta_ic = round(delta, 6)

    if not rhos:
        return None, None, 0, abs_delta_ic, len(common_ic_days)

    med_rho = float(np.median(rhos))
    min_rho = float(np.min(rhos))
    return (
        med_rho if math.isfinite(med_rho) else None,
        min_rho if math.isfinite(min_rho) else None,
        len(rhos),
        abs_delta_ic,
        len(common_ic_days),
    )


def compare_arrays(
    reference: ArrayPayload,
    candidate: ArrayPayload,
    *,
    gpu_type: str | None = None,
    model_name: str | None = None,
) -> EquivalenceReport:
    """Classify two aligned or alignable array payloads into E, N, R (A100 NN only), or D."""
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

    # Card #996 §3: On explicit A100 comparisons, targets MUST be byte-identical after key
    # alignment (any 1-bit / 1-digit change -> D immediately, never slipping into N or R).
    if gpu_type == RANK_SIMILAR_GPU_TYPE:
        targets_exact = (
            ref_target is not None
            and cand_target is not None
            and _arrays_byte_identical(ref_target, cand_target)
        )
        if not targets_exact:
            return _drift_report(
                reason="target_not_byte_identical",
                n_ref=n_ref,
                n_cand=n_cand,
                same_key_order=same_key_order,
                same_key_set=True,
                max_abs_diff=max_abs,
                max_scaled_diff=max_scaled,
                spearman_val=spearman_val if math.isfinite(spearman_val) else None,
                rank_diff_count=rank_diff_count,
                rank_diff_share=rank_diff_share,
                gpu_type=gpu_type,
                model_name=model_name,
                targets_bytes_identical=False,
            )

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

    # Grade R (Card #996 §3): ONLY evaluated when `gpu_type == "A100"` is explicitly passed.
    # Original E / N thresholds and L4 / default behavior remain 100% unchanged above.
    if gpu_type == RANK_SIMILAR_GPU_TYPE:

        r_threshold, model_status = resolve_rank_similar_threshold(model_name)
        if r_threshold is None:
            return _drift_report(
                reason=model_status,
                n_ref=n_ref,
                n_cand=n_cand,
                same_key_order=same_key_order,
                same_key_set=True,
                max_abs_diff=max_abs,
                max_scaled_diff=max_scaled,
                spearman_val=spearman_val if math.isfinite(spearman_val) else None,
                rank_diff_count=rank_diff_count,
                rank_diff_share=rank_diff_share,
                gpu_type=gpu_type,
                model_name=model_name,
                targets_bytes_identical=True,
            )

        assert ref_target is not None
        daily_metrics = _compute_daily_rank_metrics(ref_keys, ref_raw_f, cand_raw_f, ref_target)
        if daily_metrics is None:
            return _drift_report(
                reason="keys_missing_date_for_daily_spearman",
                n_ref=n_ref,
                n_cand=n_cand,
                same_key_order=same_key_order,
                same_key_set=True,
                max_abs_diff=max_abs,
                max_scaled_diff=max_scaled,
                spearman_val=spearman_val if math.isfinite(spearman_val) else None,
                rank_diff_count=rank_diff_count,
                rank_diff_share=rank_diff_share,
                rank_similar_threshold=r_threshold,
                gpu_type=gpu_type,
                model_name=model_name,
                targets_bytes_identical=True,
            )

        med_daily_rho, min_daily_rho, common_score_days, abs_delta_ic, common_ic_days = daily_metrics
        # A day without a valid Spearman (constant scores, < 3 names) is a failed day, not a skipped one.
        total_days = len({str(key[0]).strip() for key in ref_keys})
        days_ok = common_score_days == total_days and total_days >= RANK_SIMILAR_MIN_DAYS
        if (
            days_ok
            and med_daily_rho is not None
            and math.isfinite(med_daily_rho)
            and med_daily_rho >= r_threshold
        ):
            thresholds = _thresholds_dict()
            thresholds["rank_similar_min_median_daily_spearman"] = float(r_threshold)
            return EquivalenceReport(
                grade=GRADE_RANK_SIMILAR,
                reason="rank_similar_within_threshold",
                row_count_ref=n_ref,
                row_count_cand=n_cand,
                same_key_order=same_key_order,
                same_key_set=True,
                bytes_identical=False,
                max_abs_diff=max_abs,
                max_scaled_diff=max_scaled,
                spearman=spearman_val if math.isfinite(spearman_val) else None,
                rank_diff_count=rank_diff_count,
                rank_diff_share=rank_diff_share,
                thresholds=thresholds,
                median_daily_spearman=med_daily_rho,
                min_daily_spearman=min_daily_rho,
                common_score_days=common_score_days,
                abs_delta_ic=abs_delta_ic,
                common_ic_days=common_ic_days,
                rank_similar_threshold=r_threshold,
                gpu_type=gpu_type,
                model_name=model_name,
                targets_bytes_identical=True,
            )

        fail_reason = (
            "no_valid_daily_spearman_days"
            if med_daily_rho is None
            else f"degenerate_or_insufficient_days:valid={common_score_days}:total={total_days}"
            if not days_ok
            else "median_daily_spearman_below_threshold"
        )
        return _drift_report(
            reason=fail_reason,
            n_ref=n_ref,
            n_cand=n_cand,
            same_key_order=same_key_order,
            same_key_set=True,
            max_abs_diff=max_abs,
            max_scaled_diff=max_scaled,
            spearman_val=spearman_val if math.isfinite(spearman_val) else None,
            rank_diff_count=rank_diff_count,
            rank_diff_share=rank_diff_share,
            median_daily_spearman=med_daily_rho,
            min_daily_spearman=min_daily_rho,
            common_score_days=common_score_days,
            abs_delta_ic=abs_delta_ic,
            common_ic_days=common_ic_days,
            rank_similar_threshold=r_threshold,
            gpu_type=gpu_type,
            model_name=model_name,
            targets_bytes_identical=True,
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
        gpu_type=gpu_type,
        model_name=model_name,
    )


def compare_folds(
    folds: Mapping[str, tuple[ArrayPayload, ArrayPayload]] | Sequence[tuple[ArrayPayload, ArrayPayload]],
    *,
    gpu_type: str | None = None,
    model_name: str | None = None,
) -> MultiFoldEquivalenceReport:
    """Compare multiple folds and take the worst fold grade (Card #996 §3)."""
    if isinstance(folds, Mapping):
        items = [(str(fid), pair) for fid, pair in folds.items()]
    else:
        items = [(f"fold_{idx}", pair) for idx, pair in enumerate(folds)]

    r_threshold, _ = resolve_rank_similar_threshold(model_name) if gpu_type == RANK_SIMILAR_GPU_TYPE else (None, "")
    if not items:
        return MultiFoldEquivalenceReport(
            grade=GRADE_DRIFT,
            reason="empty_folds",
            gpu_type=gpu_type,
            model_name=model_name,
            fold_count=0,
            worst_fold_id=None,
            min_fold_median_daily_spearman=None,
            max_abs_delta_ic=None,
            rank_similar_threshold=r_threshold,
            fold_reports={},
        )

    reports: dict[str, EquivalenceReport] = {}
    worst_fid: str | None = None
    worst_sev = -1
    worst_rho_tiebreak = float("inf")
    daily_medians: list[float] = []
    delta_ics: list[float] = []

    for fid, (ref_payload, cand_payload) in items:
        rep = compare_arrays(
            ref_payload,
            cand_payload,
            gpu_type=gpu_type,
            model_name=model_name,
        )
        reports[fid] = rep
        sev = GRADE_SEVERITY.get(rep.grade, 99)
        rho_val = rep.median_daily_spearman if rep.median_daily_spearman is not None else float("-inf")
        if rep.median_daily_spearman is not None and math.isfinite(rep.median_daily_spearman):
            daily_medians.append(rep.median_daily_spearman)
        if rep.abs_delta_ic is not None and math.isfinite(rep.abs_delta_ic):
            delta_ics.append(rep.abs_delta_ic)
        if sev > worst_sev or (sev == worst_sev and rho_val < worst_rho_tiebreak):
            worst_sev = sev
            worst_fid = fid
            worst_rho_tiebreak = rho_val

    assert worst_fid is not None
    worst_rep = reports[worst_fid]
    return MultiFoldEquivalenceReport(
        grade=worst_rep.grade,
        reason=worst_rep.reason,
        gpu_type=gpu_type,
        model_name=model_name,
        fold_count=len(reports),
        worst_fold_id=worst_fid,
        min_fold_median_daily_spearman=(min(daily_medians) if daily_medians else None),
        max_abs_delta_ic=(max(delta_ics) if delta_ics else None),
        rank_similar_threshold=r_threshold,
        fold_reports=reports,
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
    gpu_type: str | None = None,
    model_name: str | None = None,
) -> EquivalenceReport:
    """Load and compare two `.npz` or `.json` output files.

    Candidate `.npz` is ALWAYS loaded strictly (`legacy=False`); historical Modal
    reference `.npz` may opt into `legacy_reference=True` (restricted string-only unpickler).
    """
    return compare_arrays(
        load_array_payload(reference_path, legacy=legacy_reference),
        load_array_payload(candidate_path, legacy=False),
        gpu_type=gpu_type,
        model_name=model_name,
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
