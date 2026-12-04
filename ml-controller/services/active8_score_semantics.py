from __future__ import annotations

import math
from collections import defaultdict
from typing import Any

from services.alpha_model_roster import is_r33_roster, model_order, validate_order, SUPPORTED_MODELS
from services.active_model_policy import (
    ACTIVE_ALPHA_MODELS,
    CORE_CROSS_SECTIONAL_ALPHA_MODELS,
    OPTIONAL_SEQUENCE_ALPHA_MODELS,
)
from services.ev_lineage_contract import build_model_set_signature, is_known_artifact_version
from services.evidence_contracts import LABEL_SCHEMA_VERSION


MODEL_SCORE_SEMANTIC_VERSION = "active8-daily-market-cross-sectional-percentile-v1"
MODEL_TARGET_SEMANTIC_VERSION = LABEL_SCHEMA_VERSION
MODEL_SCORE_LINEAGE_SCHEMA_VERSION = "active8-model-score-lineage-v2"
MIN_REQUIRED_CROSS_SECTIONAL_MODELS = 3

_SEQUENCE_SOURCE_KEYS = {
    "DLinear": "dlinear",
    "TimeXer": "timexer",
    "PatchTST": "patchtst",
    "iTransformer": "itransformer",
}


def _finite(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _market_segment(prediction: dict[str, Any]) -> str | None:
    meta = prediction.get("stock_meta") if isinstance(prediction.get("stock_meta"), dict) else {}
    value = str(meta.get("market_segment") or meta.get("market") or "").strip().upper()
    if value in {"TWSE", "TSE", "LISTED"}:
        return "LISTED"
    if value in {"TPEX", "OTC"}:
        return "OTC"
    if value in {"ESB", "EMERGING"}:
        return "EMERGING"
    return None


def _raw_model_score(prediction: dict[str, Any], model_name: str) -> float | None:
    source_key = _SEQUENCE_SOURCE_KEYS.get(model_name)
    if source_key:
        signal = prediction.get(source_key) if isinstance(prediction.get(source_key), dict) else {}
        return _finite(signal.get("forecast_pct"))
    scores = prediction.get("rank_scores") if isinstance(prediction.get("rank_scores"), dict) else {}
    return _finite(scores.get(model_name))


def _serving_artifact_identities(
    pool_models: dict[str, dict[str, Any]] | None,
    versions: dict[str, str],
) -> dict[str, tuple[str, str]]:
    """(artifact_id, checksum) of the artifact each model was inferred with.

    Source: the frozen serving pool entry (serving_artifact_id + checksum) that
    Modal checks the loaded bytes against before deserializing. An entry whose
    version is not the scored version, or whose id/checksum is missing or
    malformed, yields no identity (the row stays unattested), never a guess.
    """
    out: dict[str, tuple[str, str]] = {}
    for model_name, version in versions.items():
        entry = (pool_models or {}).get(model_name)
        if not isinstance(entry, dict) or str(entry.get("version") or "").strip() != version:
            continue
        artifact_id = str(entry.get("serving_artifact_id") or "").strip()
        checksum = str(entry.get("checksum") or "").strip().lower()
        digest = checksum.removeprefix("sha256:")
        if (artifact_id and checksum.startswith("sha256:") and len(digest) == 64
                and all(char in "0123456789abcdef" for char in digest)):
            out[model_name] = (artifact_id, checksum)
    return out


def _percentile_by_average_rank(values: list[tuple[str, float]]) -> dict[str, float]:
    ordered = sorted(values, key=lambda row: (row[1], row[0]))
    count = len(ordered)
    if count < 2:
        return {}
    out: dict[str, float] = {}
    index = 0
    while index < count:
        end = index + 1
        while end < count and ordered[end][1] == ordered[index][1]:
            end += 1
        average_zero_based_rank = ((index + end - 1) / 2.0)
        percentile = average_zero_based_rank / (count - 1)
        for symbol, _ in ordered[index:end]:
            out[symbol] = percentile
        index = end
    return out


def normalize_active8_cross_sectional_scores(
    predictions: dict[str, dict[str, Any]],
    *,
    artifact_versions: dict[str, str],
    artifact_target_semantics: dict[str, str],
    run_date: str,
    min_cross_section: int = 3,
    active8_ensemble: dict[str, Any] | None = None,
    pool_models: dict[str, dict[str, Any]] | None = None,
    nav_authority=None,
) -> dict[str, Any]:
    """Replace incomparable model outputs with same-run market percentiles.

    Sequence forecasts remain raw forecasts in their model payloads. This
    function only creates the rank used by the ensemble and records enough
    lineage to reproduce that transform.
    """
    order = (validate_order(active8_ensemble["model_order"]) if active8_ensemble is not None
             else model_order(artifact_versions))
    from services.r33_ensemble import is_r33
    if is_r33(active8_ensemble) and is_r33_roster(order):
        # R33: the roster is the published object's model_order; a served score outside it
        # is simply outside the order, and a missing model is z=0 downstream, so only the slot matters.
        if "DLinear" in artifact_versions:
            raise ValueError("active8_score_artifact_roster_mismatch")
    elif model_order(artifact_versions) != order:
        raise ValueError("active8_score_artifact_roster_mismatch")
    normalized_versions = {
        model_name: str(artifact_versions.get(model_name) or "").strip()
        for model_name in order
        if is_known_artifact_version(artifact_versions.get(model_name))
    }
    normalized_target_semantics = {
        model_name: str(artifact_target_semantics.get(model_name) or "").strip()
        for model_name in order
    }
    eligible_models = [
        model_name
        for model_name in order
        if model_name in normalized_versions
        and normalized_target_semantics.get(model_name) == MODEL_TARGET_SEMANTIC_VERSION
    ]
    required_core_models = [
        model_name
        for model_name in CORE_CROSS_SECTIONAL_ALPHA_MODELS
        if model_name in eligible_models
    ]
    selected_models = None
    minimum_core_models = MIN_REQUIRED_CROSS_SECTIONAL_MODELS
    r33_coverage = None
    if active8_ensemble is not None:
        from services.ensemble_v2 import validate_active8_ensemble_artifact
        validate_active8_ensemble_artifact(active8_ensemble, pool_models or {}, nav_authority=nav_authority)
        selected_models = list(active8_ensemble["selected_models"])
        required_core_models = [name for name in CORE_CROSS_SECTIONAL_ALPHA_MODELS if name in selected_models]
        # Selection controls ensemble weights, not downstream information.
        # Preserve every verified available model score for full-signal L4.
        minimum_core_models = len(required_core_models)
        from services.r33_ensemble import COVERAGE_POLICY, is_r33
        if is_r33(active8_ensemble):
            r33_coverage = COVERAGE_POLICY
            # R33: a missing model is z=0 over the roster-size denominator, never a blocker.
            required_core_models, minimum_core_models = [], 0
    ineligible_artifact_models = [
        model_name for model_name in order if model_name not in eligible_models
    ]
    serving_identities = _serving_artifact_identities(pool_models, normalized_versions)

    raw_by_group: dict[tuple[str, str], list[tuple[str, float]]] = defaultdict(list)
    raw_by_symbol: dict[str, dict[str, float]] = defaultdict(dict)
    for symbol, prediction in predictions.items():
        segment = _market_segment(prediction)
        if not segment:
            continue
        for model_name in eligible_models:
            raw = _raw_model_score(prediction, model_name)
            if raw is None:
                continue
            raw_by_group[(segment, model_name)].append((symbol, raw))
            raw_by_symbol[symbol][model_name] = raw

    ranks_by_symbol: dict[str, dict[str, float]] = defaultdict(dict)
    group_sizes: dict[tuple[str, str], int] = {}
    for key, values in raw_by_group.items():
        group_sizes[key] = len(values)
        if len(values) < min_cross_section:
            continue
        for symbol, rank in _percentile_by_average_rank(values).items():
            ranks_by_symbol[symbol][key[1]] = rank

    complete = 0
    blockers: dict[str, int] = defaultdict(int)
    for symbol, prediction in predictions.items():
        segment = _market_segment(prediction)
        ranks = ranks_by_symbol.get(symbol, {})
        prediction["raw_model_scores"] = dict(raw_by_symbol.get(symbol, {}))
        prediction["rank_scores"] = dict(ranks)
        available_models = [name for name in order if name in ranks]
        missing_scores = [name for name in order if name not in ranks]
        missing_core_scores = [name for name in required_core_models if name not in ranks]
        optional_missing_models = [name for name in order[5:] if name not in ranks]
        missing_versions = [name for name in available_models if name not in normalized_versions]
        row_blockers = [f"rank_missing:{name}" for name in missing_core_scores]
        if selected_models and not any(name in ranks for name in selected_models):
            row_blockers.append("selected_model_evidence_missing")
        row_blockers.extend(f"artifact_version_missing:{name}" for name in missing_versions)
        if len(required_core_models) < minimum_core_models:
            row_blockers.append(
                "verified_cross_sectional_model_count_below_minimum:"
                f"{len(required_core_models)}<{minimum_core_models}"
            )
        if not segment:
            row_blockers.append("market_segment_missing")
        signature = build_model_set_signature(normalized_versions, available_models)
        if signature is None:
            row_blockers.append("model_set_signature_unresolvable")
        for blocker in row_blockers:
            blockers[blocker] += 1
        if not row_blockers:
            complete += 1
        prediction["model_score_lineage"] = {
            "model_order": list(order),
            "schema_version": MODEL_SCORE_LINEAGE_SCHEMA_VERSION,
            "semantic_version": MODEL_SCORE_SEMANTIC_VERSION,
            "target_semantic_version": MODEL_TARGET_SEMANTIC_VERSION,
            "run_date": run_date,
            "market_segment": segment,
            "transform": "average_tie_percentile_(rank-1)/(n-1)",
            "minimum_cross_section": min_cross_section,
            "cross_section_sizes": {
                name: group_sizes.get((segment, name), 0) if segment else 0
                for name in order
            },
            "artifact_versions": {
                name: normalized_versions[name]
                for name in available_models
                if name in normalized_versions
            },
            "artifact_target_semantics": {
                name: normalized_target_semantics.get(name)
                for name in available_models
            },
            # Same keys as the challenger lineage; a model without a verifiable
            # serving identity is absent here, so its row is written unattested.
            "artifact_ids": {
                name: serving_identities[name][0]
                for name in available_models
                if name in serving_identities
            },
            "artifact_checksums": {
                name: serving_identities[name][1]
                for name in available_models
                if name in serving_identities
            },
            "available_models": available_models,
            "model_availability": {
                name: name in available_models
                for name in order
            },
            "required_core_models": list(required_core_models),
            "minimum_required_cross_sectional_models": minimum_core_models,
            "selected_models": selected_models,
            "ensemble_payload_checksum": active8_ensemble.get("payload_checksum") if active8_ensemble else None,
            "ineligible_artifact_models": list(ineligible_artifact_models),
            "optional_sequence_models": list(order[5:]),
            "optional_missing_models": optional_missing_models,
            "full_active8_coverage": not missing_scores,
            "coverage_policy": (r33_coverage if r33_coverage
                                else "validated-bundle-selected-core-sequence-missingness-v1" if selected_models
                                else "verified-core3-min-sequence-missingness-aware-oof-parity-v1"),
            "model_set_signature": signature,
            "raw_scores": dict(raw_by_symbol.get(symbol, {})),
            "complete": not row_blockers,
            "blockers": row_blockers,
        }

    return {
        "schema_version": "active8-cross-sectional-normalization-summary-v1",
        "semantic_version": MODEL_SCORE_SEMANTIC_VERSION,
        "symbols": len(predictions),
        "complete_symbols": complete,
        "blocked_symbols": len(predictions) - complete,
        "blockers": dict(sorted(blockers.items())),
    }


def normalize_active8_challenger_scores(
    predictions: dict[str, dict[str, Any]],
    *,
    candidate_rows: dict[str, dict[str, Any]],
    run_date: str,
    min_cross_section: int = 3,
) -> dict[str, Any]:
    """Build zero-weight candidate ranks with exact artifact lineage."""
    candidates: dict[str, dict[str, Any]] = {}
    blockers: dict[str, int] = defaultdict(int)
    for model_name, row in candidate_rows.items():
        schema = row.get("schema") if isinstance(row.get("schema"), dict) else {}
        checksum = str(row.get("checksum") or "").strip().lower()
        digest = checksum.removeprefix("sha256:")
        valid = (
            model_name in SUPPORTED_MODELS
            and str(row.get("status") or "") == "challenger"
            and str(row.get("effective_status") or "") == "challenger"
            and row.get("production_effect") is False
            and _finite(row.get("vote_weight")) == 0.0
            and is_known_artifact_version(row.get("version"))
            and bool(str(row.get("artifact_id") or "").strip())
            and checksum.startswith("sha256:")
            and len(digest) == 64
            and all(char in "0123456789abcdef" for char in digest)
            and str(schema.get("target_semantic_version") or "")
            == MODEL_TARGET_SEMANTIC_VERSION
        )
        if not valid:
            blockers[f"candidate_identity_invalid:{model_name}"] += 1
            continue
        candidates[model_name] = row

    raw_by_group: dict[tuple[str, str], list[tuple[str, float]]] = defaultdict(list)
    raw_by_symbol: dict[str, dict[str, float]] = defaultdict(dict)
    for symbol, prediction in predictions.items():
        segment = _market_segment(prediction)
        if not segment:
            continue
        feature_raw = (
            prediction.get("challenger_rank_scores")
            if isinstance(prediction.get("challenger_rank_scores"), dict)
            else {}
        )
        sequence_signals = (
            prediction.get("challenger_model_signals")
            if isinstance(prediction.get("challenger_model_signals"), dict)
            else {}
        )
        for model_name in candidates:
            if model_name in _SEQUENCE_SOURCE_KEYS:
                signal = (
                    sequence_signals.get(model_name)
                    if isinstance(sequence_signals.get(model_name), dict)
                    else {}
                )
                raw = _finite(signal.get("forecast_pct"))
            else:
                raw = _finite(feature_raw.get(model_name))
            if raw is None:
                continue
            raw_by_group[(segment, model_name)].append((symbol, raw))
            raw_by_symbol[symbol][model_name] = raw

    segment_population: dict[str, int] = defaultdict(int)
    for prediction in predictions.values():
        segment = _market_segment(prediction)
        if segment:
            segment_population[segment] += 1

    incomplete_feature_models: set[str] = set()
    for model_name in candidates:
        if model_name in _SEQUENCE_SOURCE_KEYS:
            continue
        for segment, expected_count in segment_population.items():
            observed_count = len(raw_by_group.get((segment, model_name), []))
            if observed_count != expected_count:
                incomplete_feature_models.add(model_name)
                blockers[
                    f"candidate_feature_cross_section_incomplete:{model_name}:{segment}"
                ] += max(1, expected_count - observed_count)
    if incomplete_feature_models:
        for key in list(raw_by_group):
            if key[1] in incomplete_feature_models:
                raw_by_group.pop(key, None)
        for model_scores in raw_by_symbol.values():
            for model_name in incomplete_feature_models:
                model_scores.pop(model_name, None)

    ranks_by_symbol: dict[str, dict[str, float]] = defaultdict(dict)
    group_sizes: dict[tuple[str, str], int] = {}
    for key, values in raw_by_group.items():
        group_sizes[key] = len(values)
        if len(values) < min_cross_section:
            blockers[f"candidate_cross_section_too_small:{key[1]}"] += 1
            continue
        for symbol, rank in _percentile_by_average_rank(values).items():
            ranks_by_symbol[symbol][key[1]] = rank

    complete_rows = 0
    for symbol, prediction in predictions.items():
        segment = _market_segment(prediction)
        ranks = dict(ranks_by_symbol.get(symbol, {}))
        prediction["challenger_raw_model_scores"] = dict(raw_by_symbol.get(symbol, {}))
        prediction["challenger_rank_scores"] = ranks
        available = [name for name in candidates if name in ranks]
        versions = {
            name: str(candidates[name].get("version") or "")
            for name in available
        }
        signature = build_model_set_signature(versions, available)
        row_blockers = []
        if candidates and not available:
            row_blockers.append("challenger_score_missing")
        if not segment:
            row_blockers.append("market_segment_missing")
        if available and signature is None:
            row_blockers.append("challenger_model_set_signature_unresolvable")
        for blocker in row_blockers:
            blockers[blocker] += 1
        if available and not row_blockers:
            complete_rows += 1
        prediction["challenger_model_score_lineage"] = {
            "schema_version": "active8-challenger-score-lineage-v1",
            "semantic_version": MODEL_SCORE_SEMANTIC_VERSION,
            "target_semantic_version": MODEL_TARGET_SEMANTIC_VERSION,
            "run_date": run_date,
            "market_segment": segment,
            "transform": "average_tie_percentile_(rank-1)/(n-1)",
            "minimum_cross_section": min_cross_section,
            "production_effect": False,
            "vote_weight": 0.0,
            "available_models": available,
            # Preserve learned sequence missingness through candidate L3 -> L4.
            "optional_missing_models": [name for name in _SEQUENCE_SOURCE_KEYS
                                        if name in candidates and name not in ranks],
            "candidate_artifact_versions": {
                name: str(candidates[name].get("version") or "")
                for name in candidates
            },
            "candidate_artifact_ids": {
                name: str(candidates[name].get("artifact_id") or "")
                for name in candidates
            },
            "candidate_artifact_checksums": {
                name: str(candidates[name].get("checksum") or "")
                for name in candidates
            },
            "candidate_types_all": {
                name: str(candidates[name].get("candidate_type") or "")
                for name in candidates
            },
            "artifact_versions": versions,
            "artifact_ids": {
                name: str(candidates[name].get("artifact_id") or "")
                for name in available
            },
            "artifact_checksums": {
                name: str(candidates[name].get("checksum") or "")
                for name in available
            },
            "candidate_types": {
                name: str(candidates[name].get("candidate_type") or "")
                for name in available
            },
            "cross_section_sizes": {
                name: group_sizes.get((segment, name), 0) if segment else 0
                for name in candidates
            },
            "model_set_signature": signature,
            "raw_scores": dict(raw_by_symbol.get(symbol, {})),
            "complete": bool(available) and not row_blockers,
            "blockers": row_blockers,
        }

    return {
        "schema_version": "active8-challenger-normalization-summary-v1",
        "semantic_version": MODEL_SCORE_SEMANTIC_VERSION,
        "candidate_models": sorted(candidates),
        "symbols": len(predictions),
        "complete_symbols": complete_rows,
        "blockers": dict(sorted(blockers.items())),
        "production_effect": False,
    }
