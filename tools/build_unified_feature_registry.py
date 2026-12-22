from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
from collections import Counter
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from feature_triage_window import triage_paths, triage_window, window_stem  # noqa: E402

TRIAGE_INPUTS = triage_paths()  # window from pymoo_monthly_mining_config_v1 research_protocol.feature_triage_window
TRIAGE = ROOT / "output" / "feature_universe_triage"
REGISTRY_DIR = ROOT / "data" / "feature_registry"
V1_REGISTRY_PATH = REGISTRY_DIR / "unified_feature_registry_v1.json"
V1_SUMMARY_PATH = TRIAGE / "unified_feature_registry_v1_summary.json"
PYMOO_REGISTRY_PATH = REGISTRY_DIR / "unified_feature_registry_pymoo_v1.json"
PYMOO_SUMMARY_PATH = TRIAGE / "unified_feature_registry_pymoo_v1_summary.json"

STRATEGY95_BEST = TRIAGE_INPUTS["strategy95_best"]
STRATEGY95_MAPPING = TRIAGE / "strategy95_vs_ml106_full_mapping.csv"
ML106_BEST = TRIAGE_INPUTS["ml106_best"]
OVERLAP_PAIRS = TRIAGE_INPUTS["overlap_pairs"]
FINLAB701_AUDITS = TRIAGE_INPUTS["augment701_audits"]
FINLAB701_TRIAGE = TRIAGE / "finlab701_triage_best_by_field.csv"
PRUNE_DECISION = TRIAGE / "unified179_feature_prune_decision_20260617.csv"
PAIRWISE_SUMMARY = TRIAGE / "unified179_pairwise_similarity_summary_20260617.json"

MINED_ACTIVE_FEATURE_REF_PROMOTIONS = {
    "advance_ratio",
    "us_sentiment_score",
    "KSFT2",
    "ma10_bias",
    "return_5d",
}

MINED_ACTIVE_FEATURE_REF_REPLACED_EVIDENCE = {
    "l1_chochBullish",
    "l1_liquiditySweepBullish",
    "l1_smcBiasBearish",
    "l1_sectorRsMomentum",
    "tech_cci_20",
}


def _rel(path: Path) -> str:
    try:
        return path.resolve().relative_to(ROOT.resolve()).as_posix()
    except ValueError:
        return str(path)


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


def _read_csv_optional(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    return _read_csv(path)


def _num(value: Any, default: float | None = None) -> float | None:
    if value in (None, ""):
        return default
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return out if math.isfinite(out) else default


def _bool_for_status(status: str) -> bool:
    return status in {"candidate", "transform_candidate", "chip_candidate"}


def _load_prune_decisions(
    prune_decision_path: Path = PRUNE_DECISION,
    pairwise_summary_path: Path = PAIRWISE_SUMMARY,
    *,
    require_non_empty: bool = True,
) -> tuple[dict[str, dict[str, str]], set[str]]:
    if require_non_empty:
        if not prune_decision_path.exists():
            raise FileNotFoundError(f"missing_prune_decision_csv:{prune_decision_path}")
        prune_rows = _read_csv(prune_decision_path)
    else:
        prune_rows = _read_csv_optional(prune_decision_path)

    decisions = {row["feature_id"]: row for row in prune_rows if row.get("feature_id")}
    if require_non_empty:
        if not decisions:
            raise ValueError(f"empty_prune_decision_csv:{prune_decision_path}")
        if not any(str(row.get("recommended_status") or "").strip() for row in decisions.values()):
            raise ValueError(f"invalid_prune_decision_csv_missing_recommended_status:{prune_decision_path}")

    missing_panels: set[str] = set()
    if require_non_empty:
        if not pairwise_summary_path.exists():
            raise FileNotFoundError(f"missing_pairwise_summary_json:{pairwise_summary_path}")
        raw_summary = pairwise_summary_path.read_text(encoding="utf-8-sig")
        if not raw_summary.strip():
            raise ValueError(f"empty_pairwise_summary_json:{pairwise_summary_path}")
        summary = json.loads(raw_summary)
        if not isinstance(summary, dict) or "missing_features" not in summary or not isinstance(summary["missing_features"], list):
            raise ValueError(f"invalid_pairwise_summary_json:{pairwise_summary_path}")
        missing_panels = {str(item) for item in summary.get("missing_features") or []}
    elif pairwise_summary_path.exists():
        summary = json.loads(pairwise_summary_path.read_text(encoding="utf-8-sig"))
        missing_panels = {str(item) for item in summary.get("missing_features") or []}
    return decisions, missing_panels


def _selector_contract(feature_id: str, base_status: str, decisions: dict[str, dict[str, str]], missing_panels: set[str]) -> dict[str, Any]:
    decision = decisions.get(feature_id)
    recommended = decision.get("recommended_status") if decision else "keep_candidate"
    if feature_id in missing_panels and recommended == "keep_candidate":
        recommended = "watch_not_selector"

    if feature_id in MINED_ACTIVE_FEATURE_REF_PROMOTIONS:
        return {
            "active_pool_status": "candidate",
            "recommended_status": "watch_not_selector",
            "selector_role": "evidence_watch",
            "promotion_state": "active_mined_strategy_dependency",
            "eligible": True,
            "direct_challenger_eligible": False,
            "prior_weight": 0.35,
            "materializer_status": "materialized",
            "reasons": "promoted_from_lineage_for_active_mined_feature_ref",
        }

    if feature_id in MINED_ACTIVE_FEATURE_REF_REPLACED_EVIDENCE:
        return {
            "active_pool_status": "drop_research_candidate",
            "recommended_status": "drop_research_candidate",
            "selector_role": "drop_research_candidate",
            "promotion_state": "replaced_by_active_mined_feature_ref",
            "eligible": False,
            "direct_challenger_eligible": False,
            "prior_weight": 0.0,
            "materializer_status": "not_required_drop",
            "reasons": "replaced_to_keep_formal_pool_137_after_mined_feature_ref_cutover",
        }

    if base_status == "alias":
        return {
            "active_pool_status": "alias",
            "recommended_status": "alias_high_overlap",
            "selector_role": "alias",
            "promotion_state": "alias",
            "eligible": False,
            "direct_challenger_eligible": False,
            "prior_weight": 0.0,
            "materializer_status": "not_required_alias",
            "reasons": "alias_high_overlap",
        }

    if recommended == "drop_research_candidate":
        return {
            "active_pool_status": "drop_research_candidate",
            "recommended_status": recommended,
            "selector_role": "drop_research_candidate",
            "promotion_state": "dropped_from_formal_pool",
            "eligible": False,
            "direct_challenger_eligible": False,
            "prior_weight": 0.0,
            "materializer_status": "not_required_drop",
            "reasons": decision.get("reasons") if decision else "",
        }

    if recommended == "watch_not_selector":
        materializer_status = "materialized"
        if feature_id in missing_panels:
            materializer_status = "requires_registry_l1_supplement" if feature_id.startswith("l1_") else "missing_pairwise_panel"
        return {
            "active_pool_status": "candidate",
            "recommended_status": recommended,
            "selector_role": "evidence_watch",
            "promotion_state": "research_evidence_watch",
            "eligible": True,
            "direct_challenger_eligible": False,
            "prior_weight": 0.35,
            "materializer_status": materializer_status,
            "reasons": decision.get("reasons") if decision else ("missing_pairwise_panel" if feature_id in missing_panels else ""),
        }

    return {
        "active_pool_status": "candidate",
        "recommended_status": "keep_candidate",
        "selector_role": "core_prior",
        "promotion_state": "core_prior",
        "eligible": True,
        "direct_challenger_eligible": True,
        "prior_weight": 1.0,
        "materializer_status": "materialized",
        "reasons": decision.get("reasons") if decision else "",
    }


def _strategy_status(row: dict[str, str]) -> str:
    # strategy95 is the alpha base. Do not pre-filter by Sharpe/CAGR/MDD here;
    # feature selection and pymoo/novelty own selection from the deduped pool.
    return "candidate"


def _ml_status(row: dict[str, str], max_corr_to_strategy: float | None) -> str:
    # ML106 supplements strategy95. Only remove high-overlap duplicates from the
    # active candidate pool; keep the remaining features for downstream search.
    if max_corr_to_strategy is not None and max_corr_to_strategy >= 0.8:
        return "alias"
    return "candidate"


def _finlab_status(audit: dict[str, str], triage: dict[str, str] | None) -> str:
    if triage:
        decision = triage.get("decision") or ""
        if decision == "keep_as_transform_candidate_not_raw_selector":
            return "transform_candidate"
        if decision == "keep_as_chip_candidate":
            return "chip_candidate"
        if decision == "dedupe_duplicate_metric_signature":
            return "alias"
        return "context_only"
    status = audit.get("status") or ""
    if status in {"context_only_or_not_stock_panel", "low_coverage", "no_cross_section_signal"}:
        return "context_only"
    if status in {"materialize_error", "empty"}:
        return "drop"
    return "reserve"


def build_registry(
    *,
    strategy95_mapping: Path = STRATEGY95_MAPPING,
    ml106_best: Path = ML106_BEST,
    overlap_pairs: Path = OVERLAP_PAIRS,
    finlab701_audits: Path | None = FINLAB701_AUDITS,
    finlab701_triage: Path | None = FINLAB701_TRIAGE,
    prune_decision: Path = PRUNE_DECISION,
    pairwise_summary: Path = PAIRWISE_SUMMARY,
    schema_version: str = "stockvision-unified-feature-registry-v1",
    triage_window_meta: dict[str, str] | None = None,
    consumer_scope: str | None = None,
    require_prune_artifacts: bool = True,
    reused_baseline_sources: set[str] | None = None,
) -> dict[str, Any]:
    strategy_rows = _read_csv(strategy95_mapping)
    ml_rows = _read_csv(ml106_best)
    pair_rows = _read_csv(overlap_pairs)
    finlab_audits = _read_csv_optional(finlab701_audits) if finlab701_audits is not None else []
    finlab_triage_rows = _read_csv_optional(finlab701_triage) if finlab701_triage is not None else []
    finlab_triage = {row["api_key"]: row for row in finlab_triage_rows if row.get("api_key")}
    prune_decisions, missing_panels = _load_prune_decisions(
        prune_decision,
        pairwise_summary,
        require_non_empty=require_prune_artifacts,
    )

    max_corr_by_ml: dict[str, float] = {}
    for row in pair_rows:
        ml_feature = row.get("ml_feature")
        corr = _num(row.get("abs_rank_corr"))
        if not ml_feature or corr is None:
            continue
        max_corr_by_ml[ml_feature] = max(corr, max_corr_by_ml.get(ml_feature, 0.0))

    features: list[dict[str, Any]] = []

    for row in strategy_rows:
        feature_id = row["strategy_factor"]
        status = _strategy_status(row)
        contract = _selector_contract(feature_id, status, prune_decisions, missing_panels)
        tier = row.get("overlap_tier") or ""
        nearest_ml = row.get("nearest_ml106_feature") or None
        features.append({
            "feature_id": feature_id,
            "origin_pool": "strategy95",
            "source_system": row.get("strategy_source"),
            "category": row.get("strategy_category"),
            "canonical_group": f"strategy95:{feature_id}",
            "preferred_view": "strategy95",
            "runtime_value_source": "strategy95",
            "active_pool_status": contract["active_pool_status"],
            "recommended_status": contract["recommended_status"],
            "selector_role": contract["selector_role"],
            "promotion_state": contract["promotion_state"],
            "eligible_for_strategy": contract["eligible"],
            "eligible_for_ml": contract["eligible"],
            "eligible_for_ple": contract["eligible"],
            "eligible_for_l1_25": contract["eligible"],
            "eligible_for_alpha_mining": contract["eligible"],
            "eligible_for_direct_challenger_seed": contract["direct_challenger_eligible"],
            "alpha_mining_prior_weight": contract["prior_weight"],
            "feature_selection_prior_weight": contract["prior_weight"],
            "materializer_status": contract["materializer_status"],
            "requires_transform": False,
            "triage": {
                "monthly_sharpe": _num(row.get("strategy_best_sharpe")),
                "cagr": _num(row.get("strategy_best_cagr")),
                "max_drawdown": _num(row.get("strategy_best_mdd")),
                "mean_ic_5d": _num(row.get("strategy_mean_ic_5d")),
                "nearest_ml106_feature": nearest_ml,
                "nearest_abs_rank_corr": _num(row.get("nearest_abs_rank_corr")),
                "overlap_tier": tier,
                "action": row.get("action"),
                "quality_bucket": row.get("action"),
                "prune_reason": contract["reasons"],
            },
        })

    for row in ml_rows:
        feature_id = row["feature_id"]
        max_corr = max_corr_by_ml.get(feature_id)
        status = _ml_status(row, max_corr)
        contract = _selector_contract(feature_id, status, prune_decisions, missing_panels)
        features.append({
            "feature_id": feature_id,
            "origin_pool": "ml106",
            "source_system": "stockvision_ml106",
            "category": row.get("feature_group"),
            "canonical_group": f"ml106:{feature_id}",
            "preferred_view": "ml106" if contract["active_pool_status"] != "alias" else "strategy95",
            "runtime_value_source": "ml106",
            "active_pool_status": contract["active_pool_status"],
            "recommended_status": contract["recommended_status"],
            "selector_role": contract["selector_role"],
            "promotion_state": contract["promotion_state"],
            "eligible_for_strategy": contract["eligible"],
            "eligible_for_ml": contract["eligible"],
            "eligible_for_ple": contract["eligible"],
            "eligible_for_l1_25": contract["eligible"],
            "eligible_for_alpha_mining": contract["eligible"],
            "eligible_for_direct_challenger_seed": contract["direct_challenger_eligible"],
            "alpha_mining_prior_weight": contract["prior_weight"],
            "feature_selection_prior_weight": contract["prior_weight"],
            "materializer_status": contract["materializer_status"],
            "requires_transform": False,
            "triage": {
                "monthly_sharpe": _num(row.get("monthly_sharpe")),
                "cagr": _num(row.get("cagr")),
                "max_drawdown": _num(row.get("max_drawdown")),
                "coverage": _num(row.get("coverage")),
                "max_abs_rank_corr_to_strategy95": max_corr,
                "direction_mode": row.get("direction_mode"),
                "quality_bucket": contract["recommended_status"],
                "prune_reason": contract["reasons"],
            },
        })

    for audit in finlab_audits:
        api_key = audit["api_key"]
        triage = finlab_triage.get(api_key)
        status = _finlab_status(audit, triage)
        features.append({
            "feature_id": api_key,
            "origin_pool": "finlab701",
            "source_system": audit.get("namespace"),
            "category": audit.get("group"),
            "canonical_group": f"finlab:{api_key}",
            "preferred_view": "transform" if status == "transform_candidate" else audit.get("namespace"),
            "runtime_value_source": "finlab701",
            "active_pool_status": status,
            "recommended_status": status,
            "selector_role": status,
            "promotion_state": status,
            "eligible_for_strategy": False,
            "eligible_for_ml": False,
            "eligible_for_ple": False,
            "eligible_for_l1_25": False,
            "eligible_for_alpha_mining": False,
            "eligible_for_direct_challenger_seed": False,
            "alpha_mining_prior_weight": 0.0,
            "feature_selection_prior_weight": 0.0,
            "materializer_status": "not_in_formal_137_pool",
            "candidate_for_strategy": status in {"transform_candidate", "chip_candidate"},
            "candidate_for_ml": status in {"transform_candidate", "chip_candidate"},
            "candidate_for_ple": status in {"transform_candidate", "chip_candidate"},
            "candidate_for_l1_25": status in {"transform_candidate", "chip_candidate"},
            "candidate_for_alpha_mining": status in {"transform_candidate", "chip_candidate"},
            "requires_transform": status == "transform_candidate",
            "triage": {
                "audit_status": audit.get("status"),
                "decision": triage.get("decision") if triage else None,
                "strength_bucket": triage.get("strength_bucket") if triage else None,
                "monthly_sharpe": _num(triage.get("monthly_sharpe")) if triage else None,
                "cagr": _num(triage.get("cagr")) if triage else None,
                "max_drawdown": _num(triage.get("max_drawdown")) if triage else None,
                "coverage": _num(audit.get("coverage")),
                "dataset_lane": audit.get("dataset_lane"),
                "error": audit.get("error") or None,
            },
        })

    status_counts = Counter(row["active_pool_status"] for row in features)
    recommended_status_counts = Counter(row.get("recommended_status") for row in features)
    selector_role_counts = Counter(row.get("selector_role") for row in features)
    materializer_status_counts = Counter(row.get("materializer_status") for row in features)
    origin_counts = Counter(row["origin_pool"] for row in features)
    eligible_counts = {
        key: sum(1 for row in features if row[key])
        for key in [
            "eligible_for_strategy",
            "eligible_for_ml",
            "eligible_for_ple",
            "eligible_for_l1_25",
            "eligible_for_alpha_mining",
        ]
    }
    core_prior_count = selector_role_counts.get("core_prior", 0)
    evidence_watch_count = selector_role_counts.get("evidence_watch", 0)
    drop_count = selector_role_counts.get("drop_research_candidate", 0)
    formal_candidate_count = core_prior_count + evidence_watch_count
    is_v1_compat = consumer_scope is None and triage_window_meta is None
    excluded_pool_text = (
        "42 drop_research_candidate features are removed from selector, ML, PLE and pymoo candidate paths."
        if is_v1_compat
        else f"{drop_count} drop_research_candidate features are removed from selector, ML, PLE and pymoo candidate paths."
    )
    policy: dict[str, Any] = {
        "source_of_truth": "pymoo_alpha_mining_feature_registry" if consumer_scope == "pymoo_alpha_mining_only" else "single_unified_feature_registry",
        "formal_pool": f"{formal_candidate_count} = {core_prior_count} core_prior + {evidence_watch_count} evidence_watch",
        "audit_lineage_pool": "179 strategy95+ml106 deduped features remains audit lineage only.",
        "excluded_pool": excluded_pool_text,
        "base_pool": "strategy95_and_ml106_after_cross_pool_dedupe",
        "supplement_pool": "finlab701_triage_transform_candidates_not_active_until_materialized",
        "dedupe_contract": "Feature pruning first removes high-correlation weak duplicates and weak low-coverage panels. The remaining formal pool has selector_role=core_prior or evidence_watch; evidence_watch may enter pymoo combinations with lower prior, but is not a direct challenger seed.",
        "consumer_contract": (
            "Pymoo alpha mining only; ML and L1 formal137 paths continue reading unified_feature_registry_v1.json untouched."
            if consumer_scope == "pymoo_alpha_mining_only"
            else "L1, L1.25, L1.5, L2/L3 and alpha mining must reference this registry; consumers may choose transforms and feature-selection weights but may not maintain an independent feature universe."
        ),
        "pymoo_contract": "Monthly pymoo NSGA-III + novelty uses eligible_for_alpha_mining=true from this registry, starting with config defaults and then adapting population/generations/mutation after telemetry. It must auto-run FinLab validation before promotion.",
        "no_transition_pool": "canonical114 is superseded by unified_registry_v1.",
    }
    if consumer_scope:
        policy["consumer_scope"] = consumer_scope
    if triage_window_meta:
        policy["triage_window"] = triage_window_meta

    source_files: dict[str, str | None] = {
        "strategy95_mapping": _rel(strategy95_mapping),
        "ml106_best": _rel(ml106_best),
        "overlap_pairs": _rel(overlap_pairs),
        "finlab701_audits": _rel(finlab701_audits) if finlab701_audits is not None and finlab701_audits.exists() else None,
        "finlab701_triage": _rel(finlab701_triage) if finlab701_triage is not None and finlab701_triage.exists() else None,
        "prune_decision": _rel(prune_decision),
        "pairwise_summary": _rel(pairwise_summary),
    }
    reused = reused_baseline_sources or set()
    if "finlab701_audits" in reused and source_files["finlab701_audits"] is not None:
        source_files["finlab701_audits_provenance"] = "reused_v1_baseline_non_eligible_lineage"
    if "finlab701_triage" in reused and source_files["finlab701_triage"] is not None:
        source_files["finlab701_triage_provenance"] = "reused_v1_baseline_non_eligible_lineage"

    return {
        "schema_version": schema_version,
        "policy": policy,
        "source_files": source_files,
        "summary": {
            "total_features": len(features),
            "origin_counts": dict(origin_counts),
            "status_counts": dict(status_counts),
            "recommended_status_counts": dict(recommended_status_counts),
            "selector_role_counts": dict(selector_role_counts),
            "materializer_status_counts": dict(materializer_status_counts),
            "eligible_counts": eligible_counts,
            "formal_candidate_count": formal_candidate_count,
            "core_prior_count": core_prior_count,
            "evidence_watch_count": evidence_watch_count,
            "drop_research_candidate_count": drop_count,
        },
        "features": features,
    }


def _same_target_file(candidate: Path, protected: Path) -> bool:
    if candidate.resolve() == protected.resolve():
        return True
    if candidate.exists() and protected.exists():
        try:
            return os.path.samefile(candidate, protected)
        except OSError:
            return False
    return False


def _assert_not_overwriting_v1(
    *output_paths: Path,
    allow_v1_overwrite: bool,
) -> None:
    if allow_v1_overwrite:
        return
    protected = (V1_REGISTRY_PATH, V1_SUMMARY_PATH)
    for candidate in output_paths:
        for target in protected:
            if _same_target_file(candidate, target):
                raise ValueError(
                    f"refusing_to_overwrite_v1_feature_registry:{candidate} "
                    "(unified_feature_registry_v1.json and its summary are pinned by ML formal137; "
                    "write a pymoo-only registry e.g. --target pymoo -> unified_feature_registry_pymoo_v1.json)"
                )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build unified feature registry (defaults to pymoo-only registry; refuses to overwrite v1)."
    )
    parser.add_argument("--target", choices=["pymoo", "v1"], default="pymoo")
    parser.add_argument("--window-start", default="")
    parser.add_argument("--window-end", default="")
    parser.add_argument("--universe", default="sii")
    parser.add_argument("--triage-suffix", default="", help="Suffix for suffixed triage inputs (defaults to YYYYMMDD_YYYYMMDD when window args are provided).")
    parser.add_argument("--strategy95-mapping", default="")
    parser.add_argument("--ml106-best", default="")
    parser.add_argument("--overlap-pairs", default="")
    parser.add_argument("--finlab701-audits", default="")
    parser.add_argument("--finlab701-triage", default="")
    parser.add_argument("--prune-decision", default="")
    parser.add_argument("--pairwise-summary", default="")
    parser.add_argument("--output-registry", default="")
    parser.add_argument("--output-summary", default="")
    parser.add_argument("--schema-version", default="")
    parser.add_argument("--allow-v1-overwrite", action="store_true", help="Explicit opt-in required to write unified_feature_registry_v1.json.")
    args = parser.parse_args(argv)

    cfg_start, cfg_end = triage_window()
    start = args.window_start or cfg_start
    end = args.window_end or cfg_end
    stem = window_stem(start, end)
    window_overridden = bool(args.window_start or args.window_end) and (start != cfg_start or end != cfg_end)
    suffix = args.triage_suffix.strip().lstrip("_") or (stem if window_overridden else "20260617")

    inputs = triage_paths(stem, universe=args.universe)
    strategy95_mapping = (
        Path(args.strategy95_mapping)
        if args.strategy95_mapping
        else (
            TRIAGE / f"strategy95_vs_ml106_full_mapping_{suffix}.csv"
            if window_overridden
            else STRATEGY95_MAPPING
        )
    )
    ml106_best = Path(args.ml106_best) if args.ml106_best else inputs["ml106_best"]
    overlap_pairs = Path(args.overlap_pairs) if args.overlap_pairs else inputs["overlap_pairs"]
    reused_baseline_sources: set[str] = set()
    if args.finlab701_audits:
        finlab701_audits: Path | None = Path(args.finlab701_audits)
        if not finlab701_audits.exists():
            raise FileNotFoundError(f"missing_finlab701_audits_csv:{finlab701_audits}")
    elif inputs["augment701_audits"].exists():
        finlab701_audits = inputs["augment701_audits"]
    else:
        # T0-3 does not re-run finlab701 (all finlab701 rows have eligible_for_alpha_mining=False);
        # retain baseline lineage rows when a window-specific augment701 audit is absent and mark provenance.
        finlab701_audits = FINLAB701_AUDITS if FINLAB701_AUDITS.exists() else None
        if finlab701_audits is not None and (args.target == "pymoo" or window_overridden):
            reused_baseline_sources.add("finlab701_audits")

    suffixed_finlab_triage = TRIAGE / f"finlab701_triage_best_by_field_{suffix}.csv"
    if args.finlab701_triage:
        finlab701_triage: Path | None = Path(args.finlab701_triage)
        if not finlab701_triage.exists():
            raise FileNotFoundError(f"missing_finlab701_triage_csv:{finlab701_triage}")
    elif window_overridden and suffixed_finlab_triage.exists():
        finlab701_triage = suffixed_finlab_triage
    else:
        finlab701_triage = FINLAB701_TRIAGE if FINLAB701_TRIAGE.exists() else None
        if finlab701_triage is not None and (args.target == "pymoo" or window_overridden):
            reused_baseline_sources.add("finlab701_triage")

    prune_decision = (
        Path(args.prune_decision)
        if args.prune_decision
        else (TRIAGE / f"unified179_feature_prune_decision_{suffix}.csv")
    )
    pairwise_summary = (
        Path(args.pairwise_summary)
        if args.pairwise_summary
        else (TRIAGE / f"unified179_pairwise_similarity_summary_{suffix}.json")
    )

    if args.target == "pymoo":
        registry_path = Path(args.output_registry) if args.output_registry else PYMOO_REGISTRY_PATH
        summary_path = Path(args.output_summary) if args.output_summary else PYMOO_SUMMARY_PATH
        schema_version = args.schema_version or "stockvision-unified-feature-registry-pymoo-v1"
        consumer_scope: str | None = "pymoo_alpha_mining_only"
        triage_window_meta: dict[str, str] | None = {"start": start, "end": end}
    else:
        registry_path = Path(args.output_registry) if args.output_registry else V1_REGISTRY_PATH
        summary_path = Path(args.output_summary) if args.output_summary else V1_SUMMARY_PATH
        schema_version = args.schema_version or "stockvision-unified-feature-registry-v1"
        consumer_scope = None
        triage_window_meta = {"start": start, "end": end} if window_overridden else None
        if not window_overridden:
            reused_baseline_sources.clear()

    _assert_not_overwriting_v1(registry_path, summary_path, allow_v1_overwrite=args.allow_v1_overwrite)

    registry = build_registry(
        strategy95_mapping=strategy95_mapping,
        ml106_best=ml106_best,
        overlap_pairs=overlap_pairs,
        finlab701_audits=finlab701_audits,
        finlab701_triage=finlab701_triage,
        prune_decision=prune_decision,
        pairwise_summary=pairwise_summary,
        schema_version=schema_version,
        triage_window_meta=triage_window_meta,
        consumer_scope=consumer_scope,
        require_prune_artifacts=True,
        reused_baseline_sources=reused_baseline_sources,
    )
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    registry_path.write_text(json.dumps(registry, ensure_ascii=False, indent=2), encoding="utf-8")
    summary_path.write_text(json.dumps({
        "schema_version": registry["schema_version"],
        "policy": registry["policy"],
        "source_files": registry["source_files"],
        "summary": registry["summary"],
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({
        "registry_path": str(registry_path),
        "summary_path": str(summary_path),
        "summary": registry["summary"],
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
