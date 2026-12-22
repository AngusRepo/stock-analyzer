"""R33 research arm retention report (SPEC §5 P5, Wei 12/05 + 12/06 00:2x #2 + #11/#12).

Report-only. Evaluates research arms against:
1. `keep_replace`: arm vs its original formal family on common (prediction_date, symbol) rows.
   Qualifies when cross-candidate "better" BH(q) rejects on daily pool IC diff,
   HAC lower bound > 0, AND paired C2 net-of-cost diff HAC upper bound >= 0.
2. `keep_add`: equal-weight mean_z ensemble (prod_S U {arm}) vs current-month prod S
   (Wei 12/06 00:2x #2; SPEC §13 Q2 Option A).
   Qualifies when cross-candidate "better" BH(q) rejects on daily pool IC diff,
   HAC lower bound > 0, AND paired C2 net-of-cost diff HAC upper bound >= 0.
3. Two-sided BH across ALL testable candidates' replace & add IC diff tests:
   one pass for "better" (H1: diff > 0), one pass for "worse" (H1: diff < 0).
4. Three-state output per arm: `keep` / `drop` / `unclear`:
   - `keep`: `keep_replace` or `keep_add` qualifies.
   - `drop`: both `replace` and `add` IC diffs are rejected by "worse" BH(q) with HAC UB < 0.
     Listed separately under `drop_candidates_for_wei` ("review before deletion").
   - `unclear`: all other cases (including incomplete folds or insufficient paired days;
     incomplete arms are never dropped and never enter the BH family).

Invariants:
- NEVER mutates prod, pointers, D1, KV, or deletes any arm/artifact.
- NEVER modifies L3 / roster / lifecycle modules or mutates global roster constants.
- Zero hardcoded trading thresholds (`bh_q`, `hac_level`, `min_paired_days`, `round_trip_cost`
  are strictly caller/policy-owned).
"""
from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
from scipy.stats import rankdata, spearmanr

from services.alpha_model_roster import r33_slot_order, validate_r33_roster
from services.r33_calibration_job import crossfit_expected_excess, measured_horizon
from services.r33_isotonic_calibration import PAVA_TIE_RULE, PAVA_TIE_RULES, VARIANTS as SCORE_VARIANTS
from services.r33_paired_stats import benjamini_hochberg, paired_diff_stats
from services.r33_research_ab import RESEARCH_PREFIX, arm_rows, cohort_prefix
from services.r33_roster_selection import challenger_frame

SCHEMA = "r33-research-retention-report-v1"
REPORT_FILENAME = "retention_report.json"
VALID_DECISIONS = ("keep", "drop", "unclear")


def retention_report_gcs_path(cohort_id: str) -> str:
    """Canonical write-once GCS path: research_ab/<cohort>/retention_report.json."""
    cohort = str(cohort_id or "").strip()
    if not cohort or "/" in cohort:
        raise ValueError("research_retention_cohort_id_invalid")
    return f"{cohort_prefix(cohort)}/{REPORT_FILENAME}"


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _validate_positive_cost(round_trip_cost: Any) -> float:
    if isinstance(round_trip_cost, bool) or not isinstance(round_trip_cost, (int, float, np.integer, np.floating)):
        raise ValueError("round_trip_cost_invalid")
    cost = float(round_trip_cost)
    if not math.isfinite(cost) or not (0.0 < cost < 1.0):
        raise ValueError("round_trip_cost_invalid")
    return cost


def _validate_thresholds(*, bh_q: Any, hac_level: Any, min_paired_days: Any) -> dict[str, Any]:
    if isinstance(bh_q, bool) or not isinstance(bh_q, (int, float, np.integer, np.floating)):
        raise ValueError("retention_bh_q_invalid")
    q_val = float(bh_q)
    if not math.isfinite(q_val) or not (0.0 < q_val <= 1.0):
        raise ValueError("retention_bh_q_out_of_range")

    if isinstance(hac_level, bool) or not isinstance(hac_level, (int, float, np.integer, np.floating)):
        raise ValueError("retention_hac_level_invalid")
    lvl = float(hac_level)
    if not math.isfinite(lvl) or not (0.0 < lvl < 1.0):
        raise ValueError("retention_hac_level_out_of_range")

    if isinstance(min_paired_days, bool) or not isinstance(min_paired_days, (int, np.integer)):
        raise ValueError("retention_min_paired_days_invalid")
    min_days = int(min_paired_days)
    if min_days < 2:
        raise ValueError("retention_min_paired_days_invalid")

    return {"bh_q": q_val, "hac_level": lvl, "min_paired_days": min_days}


def load_retention_policy(policy_path: str | Path) -> tuple[dict[str, Any], str]:
    """Load BH q, HAC level, and min_paired_days from r33_auto_promotion_policy.json.

    Reads from `thresholds.research_retention` if present, else `thresholds`.
    Fail-closed on missing file, invalid JSON, or missing/out-of-range keys.
    """
    path = Path(policy_path)
    raw = path.read_bytes()
    doc = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
    if not isinstance(doc, dict):
        raise ValueError("retention_policy_invalid")
    thresholds = doc.get("thresholds")
    if not isinstance(thresholds, dict):
        raise ValueError("retention_policy_thresholds_missing")
    block = thresholds.get("research_retention") if isinstance(thresholds.get("research_retention"), dict) else thresholds

    bh_q = block.get("bh_q", block.get("q"))
    hac_level = block.get("hac_level")
    min_paired_days = block.get("min_paired_days")
    if bh_q is None:
        raise ValueError("retention_policy_missing_bh_q")
    if hac_level is None:
        raise ValueError("retention_policy_missing_hac_level")
    if min_paired_days is None:
        raise ValueError("retention_policy_missing_min_paired_days")

    validated = _validate_thresholds(
        bh_q=bh_q,
        hac_level=hac_level,
        min_paired_days=min_paired_days,
    )
    return validated, _sha256_bytes(raw)


def _arbitrary_pool_scores(
    ranks: np.ndarray,
    available: np.ndarray,
    *,
    variant: str,
    models: tuple[str, ...],
) -> tuple[np.ndarray, np.ndarray, list[str]]:
    """Exact `r33_isotonic_calibration.pool_scores` math for arbitrary model/arm names.

    Avoids mutating global `alpha_model_roster.R33_SLOT_ORDER` while preserving bit-exact
    numerical parity with `pool_scores` on valid R33 rosters.
    """
    if variant not in SCORE_VARIANTS:
        raise ValueError(f"r33_score_variant_unknown:{variant}")
    ranks = np.asarray(ranks, dtype=float)
    available = np.asarray(available, dtype=bool)
    if not models or len(set(models)) != len(models):
        raise ValueError("r33_pool_models_invalid")
    if ranks.ndim != 2 or ranks.shape[1] != len(models) or ranks.shape != available.shape or not len(ranks):
        raise ValueError("r33_pool_shape_invalid")
    if not np.isfinite(ranks[available]).all():
        raise ValueError("r33_available_rank_not_finite")
    z = np.zeros(ranks.shape)
    uninformative: list[str] = []
    for idx, model in enumerate(models):
        mask = available[:, idx]
        if not mask.any():
            continue
        position = rankdata(ranks[mask, idx], method="average")
        spread = position.std()
        if not spread > 0:
            uninformative.append(model)
            continue
        z[mask, idx] = (position - position.mean()) / spread
    score = z.sum(axis=1) / len(models)
    if variant == "mean_z_restandardized":
        spread = score.std()
        if not spread > 0:
            raise ValueError("r33_pool_no_score_dispersion")
        score = (score - score.mean()) / spread
    return score, z, uninformative


def _arbitrary_pool_score_table(
    oof: pl.DataFrame,
    pool_by_date: dict[str, set[str]] | None,
    *,
    models: Sequence[str],
    variant: str = "mean_z",
) -> dict[str, Any]:
    """Exact `r33_calibration_job.pool_score_table` semantics supporting research arm aliases."""
    model_tuple = tuple(str(m) for m in models)
    if not model_tuple or len(set(model_tuple)) != len(model_tuple):
        raise ValueError("retention_models_invalid")
    horizon, calendar_index = measured_horizon(
        oof["prediction_date"].to_numpy().astype(str),
        oof["label_known_date"].to_numpy().astype(str),
    )
    wide = (
        oof.filter(pl.col("model_name").is_in(list(model_tuple)))
        .pivot(on="model_name", index=["prediction_date", "symbol"], values="raw_score", aggregate_function="first")
        .join(
            oof.group_by(["prediction_date", "symbol"]).agg(
                pl.col("target_return").first(),
                pl.col("label_known_date").first(),
                pl.col("entry_limit_up").any(),
            ),
            on=["prediction_date", "symbol"],
        )
        .sort(["prediction_date", "symbol"])
    )
    for model in model_tuple:
        if model not in wide.columns:
            wide = wide.with_columns(pl.lit(None, dtype=pl.Float64).alias(model))
    if pool_by_date is not None:
        members = pl.DataFrame(
            [(d, s) for d, syms in pool_by_date.items() for s in syms],
            schema=["prediction_date", "symbol"],
            orient="row",
        )
        wide = wide.join(members, on=["prediction_date", "symbol"], how="semi")
    dates = wide["prediction_date"].to_numpy().astype(str)
    ranks = wide.select(list(model_tuple)).to_numpy().astype(float)
    available = np.isfinite(ranks)
    target = wide["target_return"].to_numpy().astype(float)
    buyable = ~wide["entry_limit_up"].to_numpy().astype(bool) & np.isfinite(target)
    score = np.full(len(wide), np.nan)
    excess = np.full(len(wide), np.nan)
    weight = np.full(len(wide), np.nan)
    day_rows: dict[str, np.ndarray] = {}
    uninformative: dict[str, list[str]] = {}
    for day in sorted(set(dates)):
        rows = np.flatnonzero(dates == day)
        score[rows], _, dropped = _arbitrary_pool_scores(
            ranks[rows],
            available[rows],
            variant=variant,
            models=model_tuple,
        )
        if dropped:
            uninformative[day] = dropped
        kept = rows[buyable[rows]]
        if len(kept) > 1:
            excess[kept] = target[kept] - target[kept].mean()
            weight[kept] = 1.0 / len(kept)
            day_rows[day] = kept
    return {
        "models": model_tuple,
        "dates": dates,
        "symbols": wide["symbol"].to_numpy().astype(str),
        "score": score,
        "excess": excess,
        "weight": weight,
        "day_rows": day_rows,
        "horizon": horizon,
        "calendar_index": calendar_index,
        "uninformative_model_days": uninformative,
        "entry_limit_up_rows": int((~buyable & np.isfinite(target)).sum()),
    }


def _day_ic_and_net(
    table: dict[str, Any],
    round_trip_cost: float,
    *,
    pava_tie_rule: str = PAVA_TIE_RULE,
) -> tuple[dict[str, float], dict[str, float]]:
    """Per-day pool Spearman IC and C2 net-of-cost (matching r33_oof_checks._score_checks)."""
    ic: dict[str, float] = {}
    for day, rows in table["day_rows"].items():
        val = float(spearmanr(table["score"][rows], table["excess"][rows])[0])
        if math.isfinite(val):
            ic[str(day)] = val
    predicted, _ = crossfit_expected_excess(table, tie_rule=pava_tie_rule)
    net: dict[str, float] = {}
    for day, rows in table["day_rows"].items():
        picks = table["excess"][rows][predicted[rows] > round_trip_cost]
        if len(picks):
            val = float(picks.mean()) - round_trip_cost
            if math.isfinite(val):
                net[str(day)] = val
    return ic, net


def _score_keep_replace(
    *,
    base_oof: pl.DataFrame,
    arm_frame: pl.DataFrame,
    alias: str,
    base_model: str,
    pool_by_date: dict[str, set[str]] | None,
    round_trip_cost: float,
    hac_level: float,
    min_paired_days: int,
    pava_tie_rule: str = PAVA_TIE_RULE,
) -> dict[str, Any]:
    """Compare research arm alone vs its original formal family on common (prediction_date, symbol) keys."""
    if not base_oof.height:
        return {"status": "missing_base_oof", "common_rows": 0, "ic_diff": None, "net_diff": None}
    if not arm_frame.height:
        return {"status": "no_arm_rows", "common_rows": 0, "ic_diff": None, "net_diff": None}

    keys = ["prediction_date", "symbol"]
    common = base_oof.select(keys).join(arm_frame.select(keys).unique(), on=keys, how="semi").unique()
    if not common.height:
        return {"status": "no_common_rows", "common_rows": 0, "ic_diff": None, "net_diff": None}

    base_common = base_oof.join(common, on=keys, how="semi")
    arm_common = arm_frame.join(common, on=keys, how="semi")

    base_table = _arbitrary_pool_score_table(base_common, pool_by_date, models=(base_model,))
    arm_table = _arbitrary_pool_score_table(arm_common, pool_by_date, models=(alias,))
    base_ic, base_net = _day_ic_and_net(base_table, round_trip_cost, pava_tie_rule=pava_tie_rule)
    arm_ic, arm_net = _day_ic_and_net(arm_table, round_trip_cost, pava_tie_rule=pava_tie_rule)

    ic_diff = paired_diff_stats(arm_ic, base_ic, hac_level=hac_level, min_days=min_paired_days)
    net_diff = paired_diff_stats(arm_net, base_net, hac_level=hac_level, min_days=min_paired_days)
    return {
        "status": "scored" if ic_diff["status"] == "ok" else "insufficient_days",
        "common_rows": int(common.height),
        "ic_diff": ic_diff,
        "net_diff": net_diff,
    }


def _score_keep_add(
    *,
    prod_s_oof: pl.DataFrame,
    prod_s_models: tuple[str, ...],
    prod_s_ic: dict[str, float],
    prod_s_net: dict[str, float],
    arm_frame: pl.DataFrame,
    alias: str,
    pool_by_date: dict[str, set[str]] | None,
    round_trip_cost: float,
    hac_level: float,
    min_paired_days: int,
    pava_tie_rule: str = PAVA_TIE_RULE,
) -> dict[str, Any]:
    """Compare equal-weight mean_z ensemble (prod_S U {arm}) vs prod_S."""
    if alias in prod_s_models:
        return {
            "status": "already_in_prod_s",
            "baseline_models": list(prod_s_models),
            "trial_models": list(prod_s_models),
            "ic_diff": None,
            "net_diff": None,
        }
    if not arm_frame.height:
        return {
            "status": "no_arm_rows",
            "baseline_models": list(prod_s_models),
            "trial_models": [*prod_s_models, alias],
            "ic_diff": None,
            "net_diff": None,
        }

    cols = list(prod_s_oof.columns)
    aligned_arm = arm_frame.select(
        [pl.col(c).cast(prod_s_oof.schema[c]) for c in cols]
    )
    combined = pl.concat([prod_s_oof, aligned_arm], how="vertical")
    trial_models = (*prod_s_models, alias)
    trial_table = _arbitrary_pool_score_table(combined, pool_by_date, models=trial_models)
    trial_ic, trial_net = _day_ic_and_net(trial_table, round_trip_cost, pava_tie_rule=pava_tie_rule)

    ic_diff = paired_diff_stats(trial_ic, prod_s_ic, hac_level=hac_level, min_days=min_paired_days)
    net_diff = paired_diff_stats(trial_net, prod_s_net, hac_level=hac_level, min_days=min_paired_days)
    return {
        "status": "scored" if ic_diff["status"] == "ok" else "insufficient_days",
        "baseline_models": list(prod_s_models),
        "trial_models": list(trial_models),
        "ic_diff": ic_diff,
        "net_diff": net_diff,
    }


def classify_arm_retention(
    *,
    complete: bool,
    replace_block: dict[str, Any] | None,
    add_block: dict[str, Any] | None,
    bh_better_replace: dict[str, Any] | None,
    bh_better_add: dict[str, Any] | None,
    bh_worse_replace: dict[str, Any] | None,
    bh_worse_add: dict[str, Any] | None,
) -> dict[str, Any]:
    """Pure three-state decision rule (`keep` / `drop` / `unclear`) for one candidate arm.

    Rules (Wei 12/05 + 12/06 00:2x #2 + #11/#12):
    - Incomplete arm -> `unclear` (never keep, never drop).
    - `keep_replace`: BH("better") rejects replace IC diff AND replace IC HAC LB > 0
      AND replace C2 net-of-cost diff HAC UB >= 0.
    - `keep_add`: BH("better") rejects add IC diff AND add IC HAC LB > 0
      AND add C2 net-of-cost diff HAC UB >= 0.
    - `keep` if `keep_replace` or `keep_add`.
    - `drop` if NOT `keep` AND BOTH replace and add IC diffs are rejected by BH("worse")
      with HAC UB < 0.
    - `unclear` otherwise.
    """
    if not complete:
        return {
            "decision": "unclear",
            "keep_reasons": [],
            "reasons": ["incomplete_folds"],
            "replace_qualified_keep": False,
            "add_qualified_keep": False,
            "replace_qualified_drop": False,
            "add_qualified_drop": False,
        }

    def _check_keep(block: dict[str, Any] | None, bh_item: dict[str, Any] | None, prefix: str) -> tuple[bool, list[str]]:
        if not block or block.get("status") != "scored":
            return False, [f"{prefix}_not_scored"]
        ic = block.get("ic_diff") or {}
        net = block.get("net_diff") or {}
        if not bh_item or not bh_item.get("tested"):
            return False, [f"{prefix}_not_in_bh"]
        bh_ok = bool(bh_item.get("rejected"))
        ic_lb = ic.get("hac_lower")
        ic_lb_ok = ic_lb is not None and float(ic_lb) > 0.0
        net_ub = net.get("hac_upper") if net.get("status") == "ok" else None
        net_ub_ok = net_ub is not None and float(net_ub) >= 0.0
        if bh_ok and ic_lb_ok and net_ub_ok:
            return True, []
        notes: list[str] = []
        if bh_ok and ic_lb_ok and not net_ub_ok:
            notes.append(f"{prefix}_ic_better_blocked_by_net_upper")
        return False, notes

    def _check_worse(block: dict[str, Any] | None, bh_item: dict[str, Any] | None) -> bool:
        if not block or block.get("status") != "scored":
            return False
        if not bh_item or not bh_item.get("tested") or not bh_item.get("rejected"):
            return False
        ic = block.get("ic_diff") or {}
        ic_ub = ic.get("hac_upper")
        return ic_ub is not None and float(ic_ub) < 0.0

    rep_keep, rep_notes = _check_keep(replace_block, bh_better_replace, "replace")
    add_keep, add_notes = _check_keep(add_block, bh_better_add, "add")
    rep_worse = _check_worse(replace_block, bh_worse_replace)
    add_worse = _check_worse(add_block, bh_worse_add)

    keep_reasons: list[str] = []
    if rep_keep:
        keep_reasons.append("keep_replace")
    if add_keep:
        keep_reasons.append("keep_add")

    if keep_reasons:
        return {
            "decision": "keep",
            "keep_reasons": keep_reasons,
            "reasons": list(keep_reasons),
            "replace_qualified_keep": rep_keep,
            "add_qualified_keep": add_keep,
            "replace_qualified_drop": rep_worse,
            "add_qualified_drop": add_worse,
        }

    if rep_worse and add_worse:
        return {
            "decision": "drop",
            "keep_reasons": [],
            "reasons": ["drop_both_replace_and_add_bh_worse"],
            "replace_qualified_keep": False,
            "add_qualified_keep": False,
            "replace_qualified_drop": True,
            "add_qualified_drop": True,
        }

    reasons = [*rep_notes, *add_notes]
    if rep_worse != add_worse:
        reasons.append("only_one_side_bh_worse")
    if not reasons:
        reasons.append("not_significant_after_bh")
    return {
        "decision": "unclear",
        "keep_reasons": [],
        "reasons": reasons,
        "replace_qualified_keep": False,
        "add_qualified_keep": False,
        "replace_qualified_drop": rep_worse,
        "add_qualified_drop": add_worse,
    }


def evaluate_arms_retention(
    *,
    cohort_id: str,
    candidate_oof: pl.DataFrame,
    prod_s: Sequence[str],
    arms_data: Mapping[str, Mapping[str, Any]],
    pool_by_date: dict[str, set[str]] | None,
    round_trip_cost: float,
    bh_q: float,
    hac_level: float,
    min_paired_days: int,
    pava_tie_rule: str = PAVA_TIE_RULE,
    manifest_checksum: str | None = None,
    thresholds_meta: dict[str, Any] | None = None,
    baseline_source: dict[str, Any] | None = None,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Pure computation of the research arm retention report from in-memory OOF frames.

    `arms_data` maps `{alias: {base_model, frame (pl.DataFrame | None), folds (dict), failed_folds (list),
    ready_folds (int), total_folds (int)}}`.
    """
    cohort = str(cohort_id or "").strip()
    if not cohort or "/" in cohort:
        raise ValueError("research_retention_cohort_id_invalid")
    if not arms_data:
        raise ValueError(f"research_arms_empty:{cohort}")
    if pava_tie_rule not in PAVA_TIE_RULES:
        raise ValueError("r33_calibration_pava_tie_rule_unknown")
    cost = _validate_positive_cost(round_trip_cost)
    thresholds = _validate_thresholds(
        bh_q=bh_q,
        hac_level=hac_level,
        min_paired_days=min_paired_days,
    )
    prod_s_models = validate_r33_roster(r33_slot_order(prod_s))

    present_models = set(
        candidate_oof.filter(pl.col("raw_score").cast(pl.Float64).is_finite())["model_name"]
        .cast(pl.String)
        .unique()
        .to_list()
    ) if candidate_oof.height else set()
    missing_prod = [m for m in prod_s_models if m not in present_models]
    if missing_prod:
        raise ValueError("prod_s_member_missing_oof:" + ",".join(missing_prod))

    prod_s_oof = candidate_oof.filter(pl.col("model_name").is_in(list(prod_s_models)))
    prod_s_table = _arbitrary_pool_score_table(prod_s_oof, pool_by_date, models=prod_s_models)
    prod_s_ic, prod_s_net = _day_ic_and_net(prod_s_table, cost, pava_tie_rule=pava_tie_rule)

    # First pass: evaluate paired replace and add stats for every arm.
    per_arm_raw: dict[str, dict[str, Any]] = {}
    p_better_map: dict[str, float | None] = {}
    p_worse_map: dict[str, float | None] = {}

    for alias in sorted(arms_data.keys()):
        spec = arms_data[alias]
        base_model = spec.get("base_model")
        folds_status = dict(spec.get("folds") or {})
        failed_folds = sorted(str(f) for f in (spec.get("failed_folds") or []))
        ready_folds = int(spec.get("ready_folds") or 0)
        total_folds = int(spec.get("total_folds") or len(folds_status))
        frame = spec.get("frame")
        complete = (
            bool(base_model)
            and not failed_folds
            and total_folds > 0
            and ready_folds == total_folds
            and isinstance(frame, pl.DataFrame)
            and frame.height > 0
        )

        if not complete:
            per_arm_raw[alias] = {
                "alias": alias,
                "base_model": base_model,
                "complete": False,
                "status": "incomplete",
                "ready_folds": ready_folds,
                "total_folds": total_folds,
                "failed_folds": failed_folds,
                "folds": folds_status,
                "keep_replace": {"status": "incomplete", "common_rows": 0, "ic_diff": None, "net_diff": None},
                "keep_add": {
                    "status": "incomplete",
                    "baseline_models": list(prod_s_models),
                    "trial_models": [*prod_s_models, alias],
                    "ic_diff": None,
                    "net_diff": None,
                },
            }
            continue

        base_oof = candidate_oof.filter(pl.col("model_name") == str(base_model))
        replace_block = _score_keep_replace(
            base_oof=base_oof,
            arm_frame=frame,
            alias=alias,
            base_model=str(base_model),
            pool_by_date=pool_by_date,
            round_trip_cost=cost,
            hac_level=thresholds["hac_level"],
            min_paired_days=thresholds["min_paired_days"],
            pava_tie_rule=pava_tie_rule,
        )
        add_block = _score_keep_add(
            prod_s_oof=prod_s_oof,
            prod_s_models=prod_s_models,
            prod_s_ic=prod_s_ic,
            prod_s_net=prod_s_net,
            arm_frame=frame,
            alias=alias,
            pool_by_date=pool_by_date,
            round_trip_cost=cost,
            hac_level=thresholds["hac_level"],
            min_paired_days=thresholds["min_paired_days"],
            pava_tie_rule=pava_tie_rule,
        )

        rep_ic = replace_block.get("ic_diff") or {}
        add_ic = add_block.get("ic_diff") or {}
        rep_key = f"{alias}:replace"
        add_key = f"{alias}:add"
        p_better_map[rep_key] = rep_ic.get("p_better") if replace_block["status"] == "scored" else None
        p_worse_map[rep_key] = rep_ic.get("p_worse") if replace_block["status"] == "scored" else None
        p_better_map[add_key] = add_ic.get("p_better") if add_block["status"] == "scored" else None
        p_worse_map[add_key] = add_ic.get("p_worse") if add_block["status"] == "scored" else None

        arm_status = (
            "evaluated"
            if replace_block["status"] == "scored" or add_block["status"] == "scored"
            else "insufficient_days"
        )
        per_arm_raw[alias] = {
            "alias": alias,
            "base_model": str(base_model),
            "complete": True,
            "status": arm_status,
            "ready_folds": ready_folds,
            "total_folds": total_folds,
            "failed_folds": failed_folds,
            "folds": folds_status,
            "keep_replace": replace_block,
            "keep_add": add_block,
        }

    # Second pass: joint BH across all testable candidates, separately for "better" and "worse".
    bh_better = benjamini_hochberg(p_better_map, q=thresholds["bh_q"])
    bh_worse = benjamini_hochberg(p_worse_map, q=thresholds["bh_q"])

    # Third pass: classify each arm into keep / drop / unclear.
    arms_out: dict[str, dict[str, Any]] = {}
    keep_list: list[str] = []
    drop_list: list[str] = []
    unclear_list: list[str] = []
    incomplete_list: list[str] = []
    drop_candidates_for_wei: list[dict[str, Any]] = []

    for alias in sorted(per_arm_raw.keys()):
        raw_entry = per_arm_raw[alias]
        complete = bool(raw_entry["complete"])
        rep_key = f"{alias}:replace"
        add_key = f"{alias}:add"

        bh_b_rep = bh_better["items"].get(rep_key) if complete else None
        bh_b_add = bh_better["items"].get(add_key) if complete else None
        bh_w_rep = bh_worse["items"].get(rep_key) if complete else None
        bh_w_add = bh_worse["items"].get(add_key) if complete else None

        verdict = classify_arm_retention(
            complete=complete,
            replace_block=raw_entry["keep_replace"],
            add_block=raw_entry["keep_add"],
            bh_better_replace=bh_b_rep,
            bh_better_add=bh_b_add,
            bh_worse_replace=bh_w_rep,
            bh_worse_add=bh_w_add,
        )

        decision = verdict["decision"]
        if decision == "keep":
            keep_list.append(alias)
        elif decision == "drop":
            drop_list.append(alias)
            rep_ic = (raw_entry["keep_replace"] or {}).get("ic_diff") or {}
            add_ic = (raw_entry["keep_add"] or {}).get("ic_diff") or {}
            rep_net = (raw_entry["keep_replace"] or {}).get("net_diff") or {}
            add_net = (raw_entry["keep_add"] or {}).get("net_diff") or {}
            drop_candidates_for_wei.append(
                {
                    "alias": alias,
                    "base_model": raw_entry["base_model"],
                    "replace_ic_mean": rep_ic.get("mean"),
                    "replace_ic_hac_upper": rep_ic.get("hac_upper"),
                    "replace_ic_p_worse": rep_ic.get("p_worse"),
                    "replace_ic_bh_worse_p_adj": (bh_w_rep or {}).get("p_adj"),
                    "replace_net_mean": rep_net.get("mean"),
                    "add_ic_mean": add_ic.get("mean"),
                    "add_ic_hac_upper": add_ic.get("hac_upper"),
                    "add_ic_p_worse": add_ic.get("p_worse"),
                    "add_ic_bh_worse_p_adj": (bh_w_add or {}).get("p_adj"),
                    "add_net_mean": add_net.get("mean"),
                    "note": "review_required_before_deletion_by_wei",
                }
            )
        else:
            unclear_list.append(alias)
        if not complete:
            incomplete_list.append(alias)

        arms_out[alias] = {
            "alias": alias,
            "base_model": raw_entry["base_model"],
            "status": raw_entry["status"],
            "decision": decision,
            "keep_reasons": verdict["keep_reasons"],
            "reasons": verdict["reasons"],
            "ready_folds": raw_entry["ready_folds"],
            "total_folds": raw_entry["total_folds"],
            "failed_folds": raw_entry["failed_folds"],
            "folds": raw_entry["folds"],
            "keep_replace": {
                **raw_entry["keep_replace"],
                "bh_better": bh_b_rep,
                "bh_worse": bh_w_rep,
                "qualified_keep": verdict["replace_qualified_keep"],
                "qualified_drop": verdict["replace_qualified_drop"],
            },
            "keep_add": {
                **raw_entry["keep_add"],
                "bh_better": bh_b_add,
                "bh_worse": bh_w_add,
                "qualified_keep": verdict["add_qualified_keep"],
                "qualified_drop": verdict["add_qualified_drop"],
            },
        }

    testable_arms = sum(1 for entry in per_arm_raw.values() if entry["status"] == "evaluated")
    ts = generated_at or datetime.now(timezone.utc).isoformat(timespec="seconds")
    return {
        "schema_version": SCHEMA,
        "report_only": True,
        "cohort_id": cohort,
        "manifest_checksum": manifest_checksum,
        "generated_at": ts,
        "keep_add_baseline": {
            "kind": "prod_s",
            "models": list(prod_s_models),
            "pool_days": len(prod_s_ic),
            "mean_daily_ic": float(np.mean(list(prod_s_ic.values()))) if prod_s_ic else None,
            "mean_daily_net": float(np.mean(list(prod_s_net.values()))) if prod_s_net else None,
            "source": baseline_source,
        },
        "thresholds": {
            **(thresholds_meta or {"source": "explicit"}),
            **thresholds,
        },
        "round_trip_cost": cost,
        "pava_tie_rule": pava_tie_rule,
        "bh": {
            "q": thresholds["bh_q"],
            "family_scope": "all_testable_candidates_replace_and_add",
            "better": bh_better,
            "worse": bh_worse,
        },
        "summary": {
            "total_arms": len(arms_out),
            "testable_arms": testable_arms,
            "incomplete_arms": incomplete_list,
            "keep": keep_list,
            "drop": drop_list,
            "unclear": unclear_list,
            "counts": {
                "keep": len(keep_list),
                "drop": len(drop_list),
                "unclear": len(unclear_list),
            },
        },
        "drop_candidates_for_wei": drop_candidates_for_wei,
        "arms": arms_out,
    }


def _not_found_exceptions() -> tuple[type[BaseException], ...]:
    excs: list[type[BaseException]] = [FileNotFoundError]
    for mod_name in ("google.api_core.exceptions", "google.cloud.exceptions"):
        try:
            mod = __import__(mod_name, fromlist=["NotFound"])
            cls = getattr(mod, "NotFound", None)
            if isinstance(cls, type) and issubclass(cls, BaseException) and cls not in excs:
                excs.append(cls)
        except Exception:
            continue
    return tuple(excs)


def _read_gcs_json_optional(bucket: Any, path: str) -> dict[str, Any] | None:
    """Read a JSON object from GCS; return None ONLY on NotFound / FileNotFoundError.

    Transient GCS errors (503, timeouts, permission errors) and corrupt/non-object JSON
    always propagate so callers fail closed instead of silently producing empty reports.
    """
    blob = bucket.blob(path)
    try:
        raw = blob.download_as_bytes()
    except _not_found_exceptions():
        return None
    parsed = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
    if not isinstance(parsed, dict):
        raise ValueError(f"gcs_json_invalid_object:{path}")
    return parsed


def load_research_arms_for_cohort(
    *,
    bucket: Any,
    manifest: dict[str, Any],
    family_oof: pl.DataFrame,
    aliases: Sequence[str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Read research arm receipts and fold OOFs from GCS `research_ab/<cohort>/` (read-only).

    Reuses `r33_research_ab.arm_rows` so prefix isolation, SHA-256 verification, safe NPZ loading,
    and fold_id verification stay single-owner.
    Fail-closed: non-NotFound GCS/JSON errors propagate for both `run.json` and fold receipts,
    and an empty resolved arm list raises `ValueError("research_arms_empty:<cohort>")`.
    """
    cohort_id = str(manifest["cohort_id"])
    prefix = cohort_prefix(cohort_id)
    explicit_aliases = list(dict.fromkeys(str(a).strip() for a in (aliases or ()) if str(a).strip()))
    if explicit_aliases:
        names = explicit_aliases
    else:
        run = _read_gcs_json_optional(bucket, f"{prefix}/run.json")
        if run is None:
            raise ValueError(f"research_arms_empty:{cohort_id}")
        raw_arms = run.get("arms")
        if raw_arms is not None and not isinstance(raw_arms, list):
            raise ValueError(f"research_run_arms_invalid:{cohort_id}")
        names = list(dict.fromkeys(str(a).strip() for a in (raw_arms or ()) if str(a).strip()))
        if not names:
            raise ValueError(f"research_arms_empty:{cohort_id}")

    folds = [f"w{w['window_id']}" for w in (manifest.get("windows") or [])]

    loaded: dict[str, dict[str, Any]] = {}
    for alias in names:
        base_model = None
        for fold in folds:
            receipt = _read_gcs_json_optional(bucket, f"{prefix}/receipts/{alias.lower()}/{fold}.json")
            if receipt is not None and not base_model:
                base_model = receipt.get("compare_to") or receipt.get("base_model")
        rows, status = arm_rows(bucket, cohort_id, alias, folds)
        failed_folds = sorted(fold for fold, info in status.items() if info.get("status") != "ready")
        ready_folds = sum(1 for info in status.values() if info.get("status") == "ready")
        frame = challenger_frame(rows, family_oof) if (rows and base_model and family_oof.height) else None
        loaded[alias] = {
            "base_model": base_model,
            "frame": frame,
            "folds": status,
            "failed_folds": failed_folds,
            "ready_folds": ready_folds,
            "total_folds": len(folds),
        }
    return loaded


def build_retention_report_from_gcs(
    *,
    bucket: Any,
    manifest: dict[str, Any],
    candidate_oof: pl.DataFrame,
    family_oof: pl.DataFrame,
    prod_s: Sequence[str],
    pool_by_date: dict[str, set[str]] | None,
    round_trip_cost: float,
    bh_q: float,
    hac_level: float,
    min_paired_days: int,
    aliases: Sequence[str] | None = None,
    pava_tie_rule: str = PAVA_TIE_RULE,
    thresholds_meta: dict[str, Any] | None = None,
    baseline_source: dict[str, Any] | None = None,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Read research arm OOFs from GCS and compute the retention report (pure read-only on GCS)."""
    arms_data = load_research_arms_for_cohort(
        bucket=bucket,
        manifest=manifest,
        family_oof=family_oof,
        aliases=aliases,
    )
    return evaluate_arms_retention(
        cohort_id=str(manifest["cohort_id"]),
        candidate_oof=candidate_oof,
        prod_s=prod_s,
        arms_data=arms_data,
        pool_by_date=pool_by_date,
        round_trip_cost=round_trip_cost,
        bh_q=bh_q,
        hac_level=hac_level,
        min_paired_days=min_paired_days,
        pava_tie_rule=pava_tie_rule,
        manifest_checksum=manifest.get("manifest_checksum"),
        thresholds_meta=thresholds_meta,
        baseline_source=baseline_source,
        generated_at=generated_at,
    )


def upload_retention_report_write_once(
    bucket: Any,
    *,
    cohort_id: str,
    report: Mapping[str, Any],
) -> tuple[str, str]:
    """Write-once upload (if_generation_match=0) to research_ab/<cohort>/retention_report.json.

    Never writes outside `research_ab/<cohort>/retention_report.json`.
    Refuses empty 0-arm reports so write-once paths cannot be permanently occupied by empty output.
    Returns `(gcs_path, sha256_hex)`.
    """
    gcs_path = retention_report_gcs_path(cohort_id)
    if not gcs_path.startswith(f"{RESEARCH_PREFIX}/"):
        raise ValueError(f"retention_report_path_outside_research_prefix:{gcs_path}")
    arms = report.get("arms") if isinstance(report, Mapping) else None
    summary = report.get("summary") if isinstance(report, Mapping) else None
    total_arms = (summary or {}).get("total_arms") if isinstance(summary, Mapping) else None
    if (
        not isinstance(arms, Mapping)
        or not arms
        or isinstance(total_arms, bool)
        or not isinstance(total_arms, int)
        or total_arms <= 0
    ):
        raise ValueError(f"research_arms_empty:{str(cohort_id or '').strip()}")
    body = (json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")
    bucket.blob(gcs_path).upload_from_string(
        body,
        content_type="application/json",
        if_generation_match=0,
    )
    return gcs_path, _sha256_bytes(body)
