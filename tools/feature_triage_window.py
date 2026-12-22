"""The feature-triage window shared by the triage producers and their consumers.

The window lives in the monthly mining config (research_protocol.feature_triage_window). Every
triage artifact name carries it as `<start>_<end>` (YYYYMMDD), so a rebuild on a new window
changes the paths in one place instead of in each tool.
"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MONTHLY_MINING_CONFIG_PATH = ROOT / "data" / "feature_registry" / "pymoo_monthly_mining_config_v1.json"
V1_REGISTRY_PATH = ROOT / "data" / "feature_registry" / "unified_feature_registry_v1.json"
V1_SIMILARITY_CONTRACT_PATH = ROOT / "data" / "feature_registry" / "formal137_similarity_contract_v1.json"
V1_SIMILARITY_PAIRS_PATH = (
    ROOT / "output" / "feature_universe_triage" / "formal137_pairwise_similarity_long_20260617.csv"
)


def triage_window(config_path: Path = MONTHLY_MINING_CONFIG_PATH) -> tuple[str, str]:
    config = json.loads(Path(config_path).read_text(encoding="utf-8-sig"))
    window = (config.get("research_protocol") or {}).get("feature_triage_window") or {}
    start, end = str(window.get("start") or ""), str(window.get("end") or "")
    if not start or not end:
        raise ValueError(f"feature_triage_window_missing:{config_path}")
    return start, end


def window_stem(start: str, end: str) -> str:
    return f"{start.replace('-', '')}_{end.replace('-', '')}"


def triage_paths(stem: str | None = None, *, universe: str = "sii", root: Path = ROOT) -> dict[str, Path]:
    stem = stem or window_stem(*triage_window())
    out = Path(root) / "output"
    return {
        "augment701_best": out / "finlab_augment701_backtests" / f"finlab701_{universe}_{stem}_top10_bothdir_best.csv",
        "augment701_audits": out / "finlab_augment701_backtests" / f"finlab701_{universe}_{stem}_top10_bothdir_audits.csv",
        "strategy95_best": out / "finlab_strategy95_backtests" / f"strategy95_factors_{universe}_{stem}_top10_bothdir_best.csv",
        "ml106_best": out / "finlab_ml_feature_backtests" / f"ml106_features_{universe}_{stem}_top10_bothdir_best.csv",
        "overlap_json": out / "feature_strategy_overlap_numeric" / f"feature_strategy_overlap_{universe}_{stem}.json",
        "overlap_nearest": out / "feature_strategy_overlap_numeric" / f"feature_strategy_overlap_{universe}_{stem}_nearest.csv",
        "overlap_pairs": out / "feature_strategy_overlap_numeric" / f"feature_strategy_overlap_{universe}_{stem}_pairs_ge_0_6.csv",
    }


def triage_output_paths(
    suffix: str,
    *,
    out_dir: Path | None = None,
    root: Path = ROOT,
) -> dict[str, Path]:
    """Non-destructive output paths under output/feature_universe_triage/ tagged by suffix (e.g. window stem)."""
    clean_suffix = suffix.strip().lstrip("_")
    if not clean_suffix:
        raise ValueError("triage_output_suffix_required")
    base = Path(out_dir) if out_dir is not None else (Path(root) / "output" / "feature_universe_triage")
    return {
        "strategy95_mapping": base / f"strategy95_vs_ml106_full_mapping_{clean_suffix}.csv",
        "finlab701_triage": base / f"finlab701_triage_best_by_field_{clean_suffix}.csv",
        "finlab701_keep": base / f"finlab701_recommended_keep_candidates_{clean_suffix}.csv",
        "backtest_report_csv": base / f"unified179_feature_backtest_report_{clean_suffix}.csv",
        "backtest_summary_json": base / f"unified179_feature_backtest_summary_{clean_suffix}.json",
        "backtest_report_md": base / f"unified179_feature_backtest_report_{clean_suffix}.md",
        "pairwise_long_csv": base / f"unified179_pairwise_similarity_long_{clean_suffix}.csv",
        "pairwise_matrix_csv": base / f"unified179_pairwise_similarity_matrix_{clean_suffix}.csv",
        "similarity_components_csv": base / f"unified179_similarity_components_{clean_suffix}.csv",
        "prune_candidates_csv": base / f"unified179_prune_candidates_{clean_suffix}.csv",
        "pairwise_summary_json": base / f"unified179_pairwise_similarity_summary_{clean_suffix}.json",
        "pairwise_report_md": base / f"unified179_pairwise_similarity_report_{clean_suffix}.md",
        "prune_decision_csv": base / f"unified179_feature_prune_decision_{clean_suffix}.csv",
        "pool_after_strict_drop_csv": base / f"unified179_feature_pool_after_strict_drop_{clean_suffix}.csv",
        "pool_keep_only_csv": base / f"unified179_feature_pool_keep_only_{clean_suffix}.csv",
        "prune_decision_summary_json": base / f"unified179_feature_prune_decision_summary_{clean_suffix}.json",
        "pymoo_similarity_contract_csv": base / f"formal137_feature_similarity_contract_pymoo_{clean_suffix}.csv",
        "pymoo_similarity_pairs_csv": base / f"formal137_pairwise_similarity_long_pymoo_{clean_suffix}.csv",
    }


def resolve_mining_feature_pool_paths(
    config_path: Path = MONTHLY_MINING_CONFIG_PATH,
    *,
    root: Path = ROOT,
) -> dict[str, Path]:
    """Resolve pymoo registry, similarity contract, and similarity pairs from monthly mining config."""
    root_path = Path(root)
    config = json.loads(Path(config_path).read_text(encoding="utf-8-sig"))
    contract = config.get("feature_pool_contract") if isinstance(config.get("feature_pool_contract"), dict) else {}

    def _resolve(key: str, default_rel: str) -> Path:
        raw = str(contract.get(key) or default_rel).strip()
        candidate = Path(raw)
        return candidate if candidate.is_absolute() else (root_path / candidate)

    return {
        "registry": _resolve("registry", "data/feature_registry/unified_feature_registry_v1.json"),
        "similarity_contract": _resolve(
            "similarity_contract", "data/feature_registry/formal137_similarity_contract_v1.json"
        ),
        "similarity_pairs": _resolve(
            "similarity_pairs",
            "output/feature_universe_triage/formal137_pairwise_similarity_long_20260617.csv",
        ),
    }
