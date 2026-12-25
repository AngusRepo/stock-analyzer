from __future__ import annotations

import ast
import copy
import sys
from pathlib import Path
from typing import Any

import pytest

ML_CONTROLLER_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ML_CONTROLLER_ROOT))

from graphs.daily_pipeline_v2 import _normalize_market_segment  # noqa: E402
from services.active_model_policy import ACTIVE_ALPHA_MODELS  # noqa: E402
from services.active8_score_semantics import (  # noqa: E402
    MODEL_TARGET_SEMANTIC_VERSION,
    _market_segment,
    _percentile_by_average_rank,
    normalize_active8_cross_sectional_scores,
)
from services.market_segment_policy import normalize_segment  # noqa: E402
from services.payload_builder import _normalize_market  # noqa: E402


SEGMENT_PARITY_CASES: list[tuple[Any, str]] = [
    ("TWSE", "LISTED"),
    ("TSE", "LISTED"),
    ("LISTED", "LISTED"),
    ("SII", "LISTED"),
    ("sii", "LISTED"),
    (" sii ", "LISTED"),
    ("TPEX", "OTC"),
    ("OTC", "OTC"),
    ("tpex", "OTC"),
    ("ESB", "EMERGING"),
    ("EMERGING", "EMERGING"),
    ("ROTC", "EMERGING"),
    ("rotc", "EMERGING"),
    (" rotc ", "EMERGING"),
    ("PUB", "UNKNOWN"),
    ("US", "UNKNOWN"),
    ("us", "UNKNOWN"),
    ("ETF", "UNKNOWN"),
    ("", "UNKNOWN"),
    ("   ", "UNKNOWN"),
    (None, "UNKNOWN"),
]


@pytest.mark.parametrize("raw,expected", SEGMENT_PARITY_CASES)
def test_all_four_controller_entrypoints_agree_with_single_owner(raw: Any, expected: str):
    expected_nullable = None if expected == "UNKNOWN" else expected

    assert normalize_segment(raw) == expected
    assert _normalize_market(raw) == expected
    assert _normalize_market_segment(raw) == expected_nullable
    assert _market_segment({"stock_meta": {"market_segment": raw}}) == expected_nullable
    assert _market_segment({"stock_meta": {"market": raw}}) == expected_nullable


def test_active8_market_segment_preserves_meta_field_precedence():
    assert _market_segment({"stock_meta": {"market_segment": "OTC", "market": "TWSE"}}) == "OTC"
    assert _market_segment({"stock_meta": {"market_segment": "", "market": "ROTC"}}) == "EMERGING"
    assert _market_segment({"stock_meta": {"market_segment": None, "market": "sii"}}) == "LISTED"
    assert _market_segment({"stock_meta": {"market_segment": "US", "market": "TWSE"}}) is None
    assert _market_segment({"stock_meta": None}) is None
    assert _market_segment({}) is None


def _synthetic_prediction(
    value: float,
    *,
    market_segment: Any = None,
    market: Any = None,
) -> dict[str, Any]:
    meta: dict[str, Any] = {}
    if market_segment is not None:
        meta["market_segment"] = market_segment
    if market is not None:
        meta["market"] = market
    return {
        "stock_meta": meta,
        "rank_scores": {
            "LightGBM": value,
            "XGBoost": value * 1.1,
            "ExtraTrees": value * 0.9,
            "TabM": value + 0.05,
            "GNN": value - 0.05,
        },
        "dlinear": {"forecast_pct": value - 0.5},
        "patchtst": {"forecast_pct": value - 0.4},
        "itransformer": {"forecast_pct": value - 0.3},
    }


def _legacy_pre_refactor_market_segment(prediction: dict[str, Any]) -> str | None:
    """Exact pre-refactor active8_score_semantics._market_segment logic."""
    meta = prediction.get("stock_meta") if isinstance(prediction.get("stock_meta"), dict) else {}
    value = str(meta.get("market_segment") or meta.get("market") or "").strip().upper()
    if value in {"TWSE", "TSE", "LISTED"}:
        return "LISTED"
    if value in {"TPEX", "OTC"}:
        return "OTC"
    if value in {"ESB", "EMERGING"}:
        return "EMERGING"
    return None


def _compute_reference_rank_scores(
    predictions: dict[str, dict[str, Any]],
    *,
    segment_fn,
    min_cross_section: int = 3,
) -> dict[str, dict[str, float]]:
    seq_keys = {
        "DLinear": "dlinear",
        "PatchTST": "patchtst",
        "iTransformer": "itransformer",
    }
    raw_by_group: dict[tuple[str, str], list[tuple[str, float]]] = {}
    for symbol, pred in predictions.items():
        seg = segment_fn(pred)
        if not seg:
            continue
        for model_name in ACTIVE_ALPHA_MODELS:
            if model_name in seq_keys:
                raw = float(pred[seq_keys[model_name]]["forecast_pct"])
            else:
                raw = float(pred["rank_scores"][model_name])
            raw_by_group.setdefault((seg, model_name), []).append((symbol, raw))

    expected: dict[str, dict[str, float]] = {symbol: {} for symbol in predictions}
    for (seg, model_name), values in raw_by_group.items():
        if len(values) < min_cross_section:
            continue
        for symbol, pct in _percentile_by_average_rank(values).items():
            expected[symbol][model_name] = pct
    return expected


def test_rotc_now_normalizes_to_emerging_and_enters_emerging_cross_section_rank():
    """Pin deliberate post-unification behavior change: ROTC -> EMERGING (was excluded as None).

    Per T0 evidence (2026-12-25), production predictions currently contain only LISTED and OTC.
    If ROTC predictions appear in the future, they now normalize to EMERGING across all 4
    controller entrypoints and participate in the EMERGING cross-sectional rank, while US
    remains unrecognized.
    """
    predictions = {
        "R1": _synthetic_prediction(0.2, market_segment="ROTC"),
        "R2": _synthetic_prediction(0.5, market="rotc"),
        "E1": _synthetic_prediction(0.8, market_segment="EMERGING"),
        "U1": _synthetic_prediction(0.9, market="US"),
    }
    versions = {name: f"{name}-v1" for name in ACTIVE_ALPHA_MODELS}
    target_semantics = {name: MODEL_TARGET_SEMANTIC_VERSION for name in ACTIVE_ALPHA_MODELS}

    summary = normalize_active8_cross_sectional_scores(
        predictions,
        artifact_versions=versions,
        artifact_target_semantics=target_semantics,
        run_date="2026-12-25",
    )

    assert summary["complete_symbols"] == 3
    assert summary["blocked_symbols"] == 1
    assert predictions["R1"]["model_score_lineage"]["market_segment"] == "EMERGING"
    assert predictions["R2"]["model_score_lineage"]["market_segment"] == "EMERGING"
    assert predictions["E1"]["model_score_lineage"]["market_segment"] == "EMERGING"
    assert predictions["R1"]["rank_scores"]["LightGBM"] == 0.0
    assert predictions["R2"]["rank_scores"]["LightGBM"] == 0.5
    assert predictions["E1"]["rank_scores"]["LightGBM"] == 1.0
    assert predictions["R1"]["model_score_lineage"]["complete"] is True
    assert predictions["R2"]["model_score_lineage"]["complete"] is True

    assert predictions["U1"]["model_score_lineage"]["market_segment"] is None
    assert predictions["U1"]["rank_scores"] == {}
    assert "market_segment_missing" in predictions["U1"]["model_score_lineage"]["blockers"]


def test_sii_normalizes_to_listed_and_ranks_with_twse_and_listed():
    predictions = {
        "S1": _synthetic_prediction(0.1, market_segment="SII"),
        "S2": _synthetic_prediction(0.5, market="sii"),
        "L1": _synthetic_prediction(0.9, market_segment="LISTED"),
    }
    versions = {name: f"{name}-v1" for name in ACTIVE_ALPHA_MODELS}
    target_semantics = {name: MODEL_TARGET_SEMANTIC_VERSION for name in ACTIVE_ALPHA_MODELS}

    summary = normalize_active8_cross_sectional_scores(
        predictions,
        artifact_versions=versions,
        artifact_target_semantics=target_semantics,
        run_date="2026-12-25",
    )

    assert summary["complete_symbols"] == 3
    assert predictions["S1"]["model_score_lineage"]["market_segment"] == "LISTED"
    assert predictions["S2"]["model_score_lineage"]["market_segment"] == "LISTED"
    assert predictions["S1"]["rank_scores"]["LightGBM"] == 0.0
    assert predictions["S2"]["rank_scores"]["LightGBM"] == 0.5
    assert predictions["L1"]["rank_scores"]["LightGBM"] == 1.0


def test_synthetic_production_shape_rank_scores_match_pre_refactor_symbol_by_symbol():
    """SPEC §5-5: On production-shape inputs (LISTED/OTC + US/empty), rank_scores are identical."""
    synthetic_input = {
        "2330": _synthetic_prediction(0.90, market_segment="LISTED"),
        "2317": _synthetic_prediction(0.60, market_segment="LISTED"),
        "2454": _synthetic_prediction(0.60, market="TWSE"),  # tie case
        "2308": _synthetic_prediction(0.20, market_segment="LISTED"),
        "6488": _synthetic_prediction(0.85, market_segment="OTC"),
        "3529": _synthetic_prediction(0.50, market_segment="OTC"),
        "5274": _synthetic_prediction(0.15, market="TPEX"),
        "AAPL": _synthetic_prediction(0.99, market="US"),
        "EMPTY": _synthetic_prediction(0.40, market_segment=""),
    }
    expected_before = _compute_reference_rank_scores(
        copy.deepcopy(synthetic_input),
        segment_fn=_legacy_pre_refactor_market_segment,
    )

    after_predictions = copy.deepcopy(synthetic_input)
    versions = {name: f"{name}-v1" for name in ACTIVE_ALPHA_MODELS}
    target_semantics = {name: MODEL_TARGET_SEMANTIC_VERSION for name in ACTIVE_ALPHA_MODELS}

    summary = normalize_active8_cross_sectional_scores(
        after_predictions,
        artifact_versions=versions,
        artifact_target_semantics=target_semantics,
        run_date="2026-12-25",
    )

    assert summary["complete_symbols"] == 7
    assert summary["blocked_symbols"] == 2
    for symbol, expected_ranks in expected_before.items():
        assert after_predictions[symbol]["rank_scores"] == expected_ranks, (
            f"rank_scores drift for {symbol}: "
            f"after={after_predictions[symbol]['rank_scores']} before={expected_ranks}"
        )


def _upper_string_literals_in_collection(node: ast.AST) -> set[str]:
    if not isinstance(node, (ast.Set, ast.Tuple)):
        return set()
    return {
        elt.value.strip().upper()
        for elt in node.elts
        if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
    }


def _find_duplicate_segment_normalizers(root: Path) -> list[str]:
    owner_rel = Path("services/market_segment_policy.py")
    violations: list[str] = []
    for py_file in sorted(root.rglob("*.py")):
        rel = py_file.relative_to(root)
        if any(part in {"tests", "__pycache__", ".venv"} for part in rel.parts):
            continue
        if rel.name.startswith("test_"):
            continue
        if rel == owner_rel:
            continue

        tree = ast.parse(py_file.read_text(encoding="utf-8-sig"), filename=str(rel))

        # Rule 1 (SPEC §4 T3② / §5-2): no set/tuple literal containing both TPEX and ESB.
        for node in ast.walk(tree):
            literals = _upper_string_literals_in_collection(node)
            if {"TPEX", "ESB"}.issubset(literals):
                violations.append(
                    f"{rel}:{getattr(node, 'lineno', 0)} set/tuple contains both TPEX and ESB"
                )

        # Rule 2: no function defining both a TPEX set/tuple and an ESB set/tuple.
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            has_tpex = False
            has_esb = False
            for child in ast.walk(node):
                literals = _upper_string_literals_in_collection(child)
                if "TPEX" in literals:
                    has_tpex = True
                if "ESB" in literals:
                    has_esb = True
            if has_tpex and has_esb:
                violations.append(
                    f"{rel}:{node.lineno} function {node.name}() contains both TPEX and ESB segment sets/tuples"
                )

    return violations


def test_no_duplicate_market_segment_table_outside_single_owner():
    violations = _find_duplicate_segment_normalizers(ML_CONTROLLER_ROOT)
    assert violations == [], f"Duplicate market segment definitions found: {violations}"
