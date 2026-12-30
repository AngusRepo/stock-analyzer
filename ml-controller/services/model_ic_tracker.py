"""Weekly model IC tracking and decay inputs.

This module owns the domain calculation behind /model_pool/compute_weekly_ic.
Routers should only load rows/pool objects and persist the result.
"""

from __future__ import annotations

import json
import math
import statistics
from collections.abc import Mapping, Sequence
from datetime import date as _date
from typing import Any

from services.evidence_contracts import LABEL_SCHEMA_VERSION

ALPHA_PREDICTION_MODELS = (
    "LightGBM",
    "XGBoost",
    "ExtraTrees",
    "TabM",
    "GNN",
    "DLinear",
    "PatchTST",
    "iTransformer",
)

EXPERIMENTAL_SHADOW_MODELS = (
    "ResidualMLP",
)

ACTIVE_ARTIFACT_CHALLENGER_MODELS = ALPHA_PREDICTION_MODELS

PRODUCTION_IC_SEGMENTS = {"LISTED", "OTC", "UNKNOWN"}
IC_EVALUATION_SEMANTIC_VERSION = "daily-cross-sectional-equal-date-v2"
IC_TARGET_SEMANTIC_VERSION = LABEL_SCHEMA_VERSION


def tracked_model_names() -> tuple[str, ...]:
    """Every name a published roster can serve (alpha_model_roster.SERVABLE_MODELS, so TimeXer and the R33
    market-conditioner names too) plus the legacy `::challenger` shadow names. Which of them the serving pool
    holds is decided per run (compute_weekly_ic_from_rows `serving_models`)."""
    from services.alpha_model_roster import R33_CHALLENGER_MODELS

    challengers = tuple(
        f"{name}::challenger"
        for name in (*ACTIVE_ARTIFACT_CHALLENGER_MODELS, *EXPERIMENTAL_SHADOW_MODELS)
    )
    from services.alpha_model_roster import R33_FAMILY_ADDITIONS
    return ALPHA_PREDICTION_MODELS + ("TimeXer", *R33_FAMILY_ADDITIONS, *R33_CHALLENGER_MODELS) + challengers


def _as_float(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _safe_json(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if raw is None or raw == "":
        return {}
    try:
        parsed = json.loads(str(raw))
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def rank_score_from_prediction_row(row: dict[str, Any]) -> tuple[float | None, str]:
    """Return the score used for IC.

    Per-model rows must write `forecast_data.rank_score`. Do not fall back to
    direction_accuracy because that column is a confidence/legacy compatibility
    field, not the ranking signal we want to audit.
    """
    forecast = _safe_json(row.get("forecast_data"))
    score = _as_float(forecast.get("rank_score"))
    if score is not None:
        return score, "forecast_data.rank_score"
    return None, "missing"


def prediction_artifact_lineage(row: dict[str, Any]) -> tuple[str | None, str | None]:
    forecast = _safe_json(row.get("forecast_data"))
    signal = forecast.get("model_signal")
    signal = signal if isinstance(signal, dict) else {}
    artifact_version = str(signal.get("artifact_version") or "").strip() or None
    target_semantic = str(signal.get("target_semantic_version") or "").strip() or None
    return artifact_version, target_semantic


def prediction_artifact_identity(row: dict[str, Any]) -> dict[str, str | None]:
    forecast = _safe_json(row.get("forecast_data"))
    signal = forecast.get("model_signal")
    signal = signal if isinstance(signal, dict) else {}
    artifact_version, target_semantic = prediction_artifact_lineage(row)
    return {
        "version": artifact_version,
        "artifact_id": str(signal.get("artifact_id") or "").strip() or None,
        "checksum": str(signal.get("artifact_checksum") or "").strip().lower() or None,
        "target_semantic_version": target_semantic,
    }


CHALLENGER_SUFFIX = "::challenger"
ARTIFACT_IDENTITY_POLICY = "challenger_exact_match;champion_exact_match_when_row_attests_identity"
# A champion whose serving version the registry does not bind to one artifact: its rows must prove identity.
ARTIFACT_IDENTITY_REQUIRED_POLICY = "exact_match_required"
# Order is the gate order in compute_weekly_ic_from_rows and breaks count ties.
_LINEAGE_REJECTION_CAUSES = (
    "artifact_version_mismatch",
    "prediction_target_semantic_mismatch",
    "artifact_identity_mismatch",
)


def _row_must_match_identity(
    model_name: str, identity: dict[str, str | None], *, identity_required: bool = False,
) -> bool:
    """Challengers always prove identity; champions only when the row attests one, unless the caller requires it
    (the champion's version is not bound to one artifact, so the version alone does not name the artifact)."""
    return (
        identity_required
        or model_name.endswith(CHALLENGER_SUFFIX)
        or bool(identity.get("artifact_id"))
        or bool(identity.get("checksum"))
    )


def market_segment_from_prediction_row(row: dict[str, Any]) -> str:
    forecast = _safe_json(row.get("forecast_data"))
    stock_meta = forecast.get("stock_meta")
    if isinstance(stock_meta, dict):
        segment = str(stock_meta.get("market_segment") or "").strip().upper()
        if segment:
            return segment
    return "UNKNOWN"


def _rank_avg_ties(values: list[float]) -> list[float]:
    order = sorted(range(len(values)), key=lambda i: values[i])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(values):
        j = i
        while j + 1 < len(values) and values[order[j + 1]] == values[order[i]]:
            j += 1
        avg = (i + j + 2) / 2.0
        for k in range(i, j + 1):
            ranks[order[k]] = avg
        i = j + 1
    return ranks


def spearman_ic(pairs: list[tuple[float, float]]) -> float | None:
    if len(pairs) < 2:
        return None
    xs = [p[0] for p in pairs]
    ys = [p[1] for p in pairs]
    x_rank = _rank_avg_ties(xs)
    y_rank = _rank_avg_ties(ys)
    mx = sum(x_rank) / len(x_rank)
    my = sum(y_rank) / len(y_rank)
    num = sum((x_rank[i] - mx) * (y_rank[i] - my) for i in range(len(x_rank)))
    denx = math.sqrt(sum((x - mx) ** 2 for x in x_rank))
    deny = math.sqrt(sum((y - my) ** 2 for y in y_rank))
    if denx == 0 or deny == 0:
        return None
    return num / (denx * deny)


def _prediction_date(row: dict[str, Any]) -> str:
    value = str(row.get("prediction_date") or "").strip()
    return value[:10] if value else "UNKNOWN_DATE"


def _dedupe_prediction_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Keep the latest rerun for each stock/model/business-date observation."""
    passthrough: list[dict[str, Any]] = []
    latest: dict[tuple[str, str, str], dict[str, Any]] = {}
    dropped: dict[str, int] = {}
    for row in rows:
        model_name = str(row.get("model_name") or "")
        stock_id = row.get("stock_id")
        business_date = _prediction_date(row)
        if stock_id in (None, "") or business_date == "UNKNOWN_DATE" or not model_name:
            passthrough.append(row)
            continue
        key = (str(stock_id), model_name, business_date)
        previous = latest.get(key)
        ordering = (str(row.get("generated_at") or ""), int(row.get("id") or 0))
        previous_ordering = (
            str((previous or {}).get("generated_at") or ""),
            int((previous or {}).get("id") or 0),
        )
        if previous is None or ordering >= previous_ordering:
            if previous is not None:
                dropped[model_name] = dropped.get(model_name, 0) + 1
            latest[key] = row
        else:
            dropped[model_name] = dropped.get(model_name, 0) + 1
    return [*passthrough, *latest.values()], dropped


def _cross_sectional_ic_summary(
    dated_pairs: dict[str, list[tuple[float, float]]],
) -> dict[str, Any]:
    """Aggregate equal-weight daily cross-sectional rank IC.

    Pooling observations across dates lets broad market drift masquerade as
    stock-selection skill. Each date therefore contributes at most one IC.
    """
    daily_ic: dict[str, float] = {}
    undefined_dates: list[str] = []
    for business_date, pairs in sorted(dated_pairs.items()):
        value = spearman_ic(pairs)
        if value is None:
            undefined_dates.append(business_date)
        else:
            daily_ic[business_date] = value

    values = list(daily_ic.values())
    mean_ic = statistics.fmean(values) if values else None
    std_ic = statistics.stdev(values) if len(values) >= 2 else None
    return {
        "ic": mean_ic,
        "n_dates": len(values),
        "observed_dates": len(dated_pairs),
        "undefined_dates": undefined_dates,
        "daily_ic": {key: round(value, 6) for key, value in daily_ic.items()},
        "ic_std": round(std_ic, 6) if std_ic is not None else None,
        "icir": round(mean_ic / std_ic, 6) if mean_ic is not None and std_ic else None,
        "positive_ic_rate": (
            round(sum(value > 0 for value in values) / len(values), 6) if values else None
        ),
    }


def compute_weekly_ic_from_rows(
    rows: list[dict[str, Any]],
    *,
    min_samples: int,
    min_dates: int = 1,
    all_tracked: tuple[str, ...] | None = None,
    expected_artifact_versions: dict[str, str] | None = None,
    expected_artifact_identities: dict[str, dict[str, str]] | None = None,
    row_identity_required: frozenset[str] | set[str] | None = None,
    serving_models: frozenset[str] | set[str] | None = None,
    version_identities: Mapping[str, Mapping[str, Sequence[Mapping[str, Any]]]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Gate track (serving version only) plus a diagnostics-only `ic_by_version` per model.

    `row_identity_required` names models whose rows must carry the expected artifact id + checksum even when
    the row attests none (a champion whose version the registry does not bind to the serving artifact alone).

    `serving_models` (the serving pool's roster plus the selected challengers) marks every other tracked name
    `status=not_serving`: a model the published roster dropped (12/1: XGBoost, PatchTST, iTransformer after the
    11/24 core4 cutover, DLinear replaced by TimeXer) or a challenger slot with no selected candidate has no
    serving version, so it is not a missing IC. Its rows still feed `ic_by_version`; the lineage root cause the
    gate track would have reported stays in `gate_root_cause`.

    `version_identities` maps a tracked name to the registry rows (artifact_id, checksum) of each version its
    rows carry. `ic_by_version` judges a non-serving version's rows by the gate's identity table with that
    binding (non_serving_identity_rule); a version absent from it keeps the pre-registry rule. The gate track and
    the serving version's group never read it.

    `ic_by_version` reuses the same deduplicated rows in memory (no extra read) and
    the same label/target/identity/min_dates rules. No gate, promotion or registry
    writer reads it: those consume only the gate-track fields.
    """
    deduped_rows, duplicate_rows_dropped = _dedupe_prediction_rows(rows)
    # Parse forecast_data once; every reader below goes through _safe_json, which
    # returns a dict unchanged, so the gate track's result is identical.
    deduped_rows = [_with_parsed_forecast(row) for row in deduped_rows]
    out = _compute_ic(
        (deduped_rows, duplicate_rows_dropped),
        min_samples=min_samples,
        min_dates=min_dates,
        all_tracked=all_tracked,
        expected_artifact_versions=expected_artifact_versions,
        expected_artifact_identities=expected_artifact_identities,
        row_identity_required=row_identity_required,
    )
    # One pass groups the same rows by (model, row artifact_version).
    groups: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for row in deduped_rows:
        name = str(row.get("model_name") or "")
        if name not in out:
            continue
        version = prediction_artifact_lineage(row)[0]
        if version:
            groups.setdefault(name, {}).setdefault(version, []).append(row)
    for name, info in out.items():
        info["ic_by_version"] = _ic_by_version(
            groups.get(name, {}),
            name,
            gate=info if expected_artifact_versions is not None else None,
            min_samples=min_samples,
            min_dates=min_dates,
            serving_version=(expected_artifact_versions or {}).get(name),
            serving_identity=(expected_artifact_identities or {}).get(name),
            serving_identity_required=name in (row_identity_required or ()),
            # {} when bindings were requested but none read for this model; None when the caller asked for none.
            version_identities=None if version_identities is None else version_identities.get(name, {}),
        )
    if serving_models is not None:
        for name, info in out.items():
            if name in serving_models:
                continue
            # No expected version, so the gate track rejected every row; never a computed IC.
            info["gate_root_cause"] = info.get("root_cause")
            info["status"] = "not_serving"
            info["root_cause"] = (
                "challenger_not_selected" if name.endswith(CHALLENGER_SUFFIX) else "not_in_serving_roster")
            info.pop("ic", None)
    return out


def _with_parsed_forecast(row: dict[str, Any]) -> dict[str, Any]:
    """Keep only the forecast fields IC reads (the router's compact shape), parsed once."""
    forecast = row.get("forecast_data")
    if isinstance(forecast, dict):
        return row
    parsed = _safe_json(forecast)
    signal = parsed.get("model_signal")
    stock_meta = parsed.get("stock_meta")
    compact: dict[str, Any] = {
        "rank_score": parsed.get("rank_score"),
        "model_signal": {
            key: signal.get(key)
            for key in ("artifact_version", "target_semantic_version", "artifact_id", "artifact_checksum")
        } if isinstance(signal, dict) else {},
    }
    if isinstance(stock_meta, dict):
        compact["stock_meta"] = {"market_segment": stock_meta.get("market_segment")}
    return {**row, "forecast_data": compact}


# An identity no row can match: a non-serving version the registry does not tie to an
# artifact has no expected identity, so rows that must prove one cannot.
_UNVERIFIABLE_IDENTITY = {"artifact_id": "", "checksum": ""}
_IC_BY_VERSION_FIELDS = ("status", "root_cause", "ic", "icir", "n_samples", "n_dates", "daily_ic")


def non_serving_identity_rule(
    registry_rows: Sequence[Mapping[str, Any]] | None, *, requested: bool = True,
) -> tuple[dict[str, str] | tuple[dict[str, str], ...], bool, str]:
    """(expected identity, row identity required, binding) for a non-serving version (Wei 12/03 option C): the
    gate's table for the serving version (routers/model_pool compute_weekly_ic) with the registry in place of the
    pool entry, except that a version the registry cannot tie to any artifact keeps the pre-registry rule.

    - one complete id + checksum (`registry_unique`): the version names that artifact; an unattested champion
      row counts, an attested row must match it (gate: bound).
    - several distinct entries (`registry_multiple`): the version does not name one artifact, so every row must
      attest one of the complete ones (gate: row_identity). An incomplete entry next to another still makes the
      version ambiguous.
    - no row (`registry_missing`) or a single incomplete entry (`registry_incomplete`), and None (`registry_not_read`
      when the read failed, ran late or was truncated; `not_requested` when the caller passed no bindings): the
      pre-registry rule, an unattested champion row counts and an attested one cannot be verified.
    Challengers prove identity in every case (_row_must_match_identity), so their unattested rows never count.
    """
    if registry_rows is None:
        return _UNVERIFIABLE_IDENTITY, False, "registry_not_read" if requested else "not_requested"
    distinct = {
        (str(row.get("artifact_id") or "").strip(), str(row.get("checksum") or "").strip().lower())
        for row in registry_rows
    }
    if not distinct:
        return _UNVERIFIABLE_IDENTITY, False, "registry_missing"
    identities = tuple({"artifact_id": artifact_id, "checksum": checksum}
                       for artifact_id, checksum in sorted(distinct) if artifact_id and checksum)
    if len(distinct) > 1:
        return identities or _UNVERIFIABLE_IDENTITY, True, "registry_multiple"
    if not identities:
        return _UNVERIFIABLE_IDENTITY, False, "registry_incomplete"
    return identities[0], False, "registry_unique"


def _attests_expected_identity(
    artifact_identity: dict[str, str | None], expected: Mapping[str, Any] | Sequence[Mapping[str, Any]],
) -> bool:
    """The row's id + checksum equal the expected one (the gate's single identity) or one of several accepted
    identities (a non-serving version the registry binds to several artifacts)."""
    for candidate in (expected if isinstance(expected, (list, tuple)) else (expected,)):
        expected_artifact_id = str(candidate.get("artifact_id") or "").strip()
        expected_checksum = str(candidate.get("checksum") or "").strip().lower()
        if (expected_artifact_id and expected_checksum
                and artifact_identity["artifact_id"] == expected_artifact_id
                and artifact_identity["checksum"] == expected_checksum):
            return True
    return False


def _ic_by_version(
    by_version: dict[str, list[dict[str, Any]]],
    name: str,
    *,
    gate: dict[str, Any] | None,
    min_samples: int,
    min_dates: int,
    serving_version: str | None,
    serving_identity: dict[str, str] | None,
    serving_identity_required: bool = False,
    version_identities: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
) -> dict[str, dict[str, Any]]:
    serving = str(serving_version or "").strip()
    out: dict[str, dict[str, Any]] = {}
    for version, version_rows in sorted(by_version.items()):
        is_serving = bool(serving) and version == serving
        if is_serving and gate is not None and gate.get("root_cause") not in _LINEAGE_REJECTION_CAUSES:
            # The gate track already evaluated exactly these rows under the same rules. A lineage
            # root cause was decided over all of the model's rows, so that case is recomputed below.
            contract = gate.get("evaluation_contract") or {}
            out[version] = {
                **{key: gate.get(key) for key in _IC_BY_VERSION_FIELDS},
                "first_date": contract.get("observed_start_date"),
                "last_date": contract.get("observed_end_date"),
                "serving_version": True,
            }
            if isinstance(out[version]["daily_ic"], dict):
                out[version]["daily_ic"] = dict(out[version]["daily_ic"])
            continue
        if is_serving:
            identity, required, binding = serving_identity, serving_identity_required, None
        else:
            # A previous (or not-selected) version follows the gate's identity table with the registry's binding
            # of that version in place of the pool entry. Challengers keep exact match whatever the binding.
            identity, required, binding = non_serving_identity_rule(
                None if version_identities is None else version_identities.get(version),
                requested=version_identities is not None)
        info = _compute_ic(
            (version_rows, {}),
            min_samples=min_samples,
            min_dates=min_dates,
            all_tracked=(name,),
            expected_artifact_versions={name: version},
            expected_artifact_identities={name: identity} if identity is not None else {},
            row_identity_required=frozenset({name}) if required else None,
        )[name]
        contract = info.get("evaluation_contract") or {}
        out[version] = {
            **{key: info.get(key) for key in _IC_BY_VERSION_FIELDS},
            "first_date": contract.get("observed_start_date"),
            "last_date": contract.get("observed_end_date"),
            "serving_version": is_serving,
        }
        if binding is not None:
            out[version]["identity_binding"] = binding
    return out


def _compute_ic(
    deduped: tuple[list[dict[str, Any]], dict[str, int]],
    *,
    min_samples: int,
    min_dates: int = 1,
    all_tracked: tuple[str, ...] | None = None,
    expected_artifact_versions: dict[str, str] | None = None,
    expected_artifact_identities: dict[str, dict[str, str]] | None = None,
    row_identity_required: frozenset[str] | set[str] | None = None,
) -> dict[str, dict[str, Any]]:
    rows, duplicate_rows_dropped = deduped
    identity_required_models = frozenset(row_identity_required or ())
    tracked = all_tracked or tracked_model_names()
    by_model: dict[str, list[tuple[float, float]]] = {name: [] for name in tracked}
    by_model_segment: dict[str, dict[str, list[tuple[float, float]]]] = {name: {} for name in tracked}
    by_model_date: dict[str, dict[str, list[tuple[float, float]]]] = {name: {} for name in tracked}
    by_model_segment_date: dict[str, dict[str, dict[str, list[tuple[float, float]]]]] = {
        name: {} for name in tracked
    }
    score_sources: dict[str, dict[str, int]] = {name: {} for name in tracked}
    diagnostics: dict[str, dict[str, int]] = {
        name: {
            "raw_rows": 0,
            "verified_rows": 0,
            "outcome_rows": 0,
            "score_rows": 0,
            "production_rows": 0,
            "non_production_rows": 0,
            "unverified_rows": 0,
            "missing_outcome_rows": 0,
            "missing_score_rows": 0,
            "label_semantic_mismatch_rows": 0,
            "label_lineage_invalid_rows": 0,
            "duplicate_rows_dropped": int(duplicate_rows_dropped.get(name, 0)),
            "artifact_version_mismatch_rows": 0,
            "artifact_identity_mismatch_rows": 0,
            "artifact_identity_unattested_rows": 0,
            "prediction_target_semantic_mismatch_rows": 0,
        }
        for name in tracked
    }
    observed_versions: dict[str, dict[str, int]] = {name: {} for name in tracked}

    for row in rows:
        model_name = str(row.get("model_name") or "")
        if model_name not in by_model:
            continue
        diag = diagnostics[model_name]
        diag["raw_rows"] += 1
        artifact_identity = prediction_artifact_identity(row)
        artifact_version = artifact_identity["version"]
        version_key = artifact_version or "missing"
        observed_versions[model_name][version_key] = observed_versions[model_name].get(version_key, 0) + 1
        prediction_target_semantic = artifact_identity["target_semantic_version"]
        expected_version = str((expected_artifact_versions or {}).get(model_name) or "").strip()
        if expected_artifact_versions is not None:
            if not expected_version or artifact_version != expected_version:
                diag["artifact_version_mismatch_rows"] += 1
                continue
            if prediction_target_semantic != IC_TARGET_SEMANTIC_VERSION:
                diag["prediction_target_semantic_mismatch_rows"] += 1
                continue
        expected_identity = (expected_artifact_identities or {}).get(model_name)
        if expected_identity is None and model_name in identity_required_models:
            # Identity is required but none is expected: no row can prove it (fail closed).
            expected_identity = _UNVERIFIABLE_IDENTITY
        if expected_identity is not None and not _row_must_match_identity(
                model_name, artifact_identity, identity_required=model_name in identity_required_models):
            # Champion rows have never carried artifact_id/checksum (only the
            # challenger writer does); version + target semantic stay the gate.
            diag["artifact_identity_unattested_rows"] += 1
        elif expected_identity is not None:
            if not _attests_expected_identity(artifact_identity, expected_identity):
                diag["artifact_identity_mismatch_rows"] += 1
                continue
        if "verified_at" in row and not row.get("verified_at"):
            diag["unverified_rows"] += 1
            continue
        diag["verified_rows"] += 1
        if (
            "verification_label_schema_version" in row
            and str(row.get("verification_label_schema_version") or "").strip()
            != IC_TARGET_SEMANTIC_VERSION
        ):
            diag["label_semantic_mismatch_rows"] += 1
            continue
        if "verification_label_schema_version" in row:
            label_entry = _as_float(row.get("verification_label_entry_price"))
            label_end = str(row.get("verification_label_end_date") or "").strip()
            label_known = str(row.get("verification_label_known_date") or "").strip()
            if (
                label_entry is None
                or label_entry <= 0
                or not label_end
                or not label_known
                or label_known < label_end
            ):
                diag["label_lineage_invalid_rows"] += 1
                continue
        score, source = rank_score_from_prediction_row(row)
        actual = _as_float(row.get("actual_return_pct"))
        if actual is None:
            diag["missing_outcome_rows"] += 1
        else:
            diag["outcome_rows"] += 1
        if score is None:
            diag["missing_score_rows"] += 1
        else:
            diag["score_rows"] += 1
        if score is None or actual is None:
            continue
        segment = market_segment_from_prediction_row(row)
        business_date = _prediction_date(row)
        if segment in PRODUCTION_IC_SEGMENTS:
            by_model[model_name].append((score, actual))
            by_model_date[model_name].setdefault(business_date, []).append((score, actual))
            diag["production_rows"] += 1
        else:
            diag["non_production_rows"] += 1
        by_model_segment[model_name].setdefault(segment, []).append((score, actual))
        by_model_segment_date[model_name].setdefault(segment, {}).setdefault(
            business_date, []
        ).append((score, actual))
        source_counts = score_sources[model_name]
        source_counts[source] = source_counts.get(source, 0) + 1

    out: dict[str, dict[str, Any]] = {}
    for name in tracked:
        pairs = by_model[name]
        segment_diag: dict[str, dict[str, Any]] = {}
        for segment, segment_pairs in sorted(by_model_segment[name].items()):
            summary = _cross_sectional_ic_summary(by_model_segment_date[name][segment])
            segment_ic = summary["ic"]
            enough_dates = int(summary["n_dates"]) >= max(1, int(min_dates))
            segment_diag[segment] = {
                "status": (
                    "computed"
                    if segment_ic is not None and enough_dates
                    else "insufficient_dates" if segment_ic is not None
                    else "insufficient_samples" if len(segment_pairs) < 2 else "undefined_variance"
                ),
                "ic": round(segment_ic, 6) if segment_ic is not None and enough_dates else None,
                "n_samples": len(segment_pairs),
                **{key: value for key, value in summary.items() if key != "ic"},
            }
        diag = diagnostics[name]
        root_cause = "ok"
        lineage_rejections = {
            cause: diag[f"{cause}_rows"] for cause in _LINEAGE_REJECTION_CAUSES
        }
        if diag["raw_rows"] == 0:
            root_cause = "prediction_missing"
        elif sum(lineage_rejections.values()) == diag["raw_rows"]:
            # Every row was rejected before verification was looked at; name the
            # lineage gate instead of reporting it as missing verification.
            root_cause = max(_LINEAGE_REJECTION_CAUSES, key=lambda cause: lineage_rejections[cause])
        elif diag["verified_rows"] == 0:
            root_cause = "verification_missing"
        elif diag["outcome_rows"] == 0:
            root_cause = (
                "label_semantic_mismatch"
                if diag["label_semantic_mismatch_rows"] > 0
                else "label_lineage_invalid"
                if diag["label_lineage_invalid_rows"] > 0
                else "outcome_missing"
            )
        elif diag["score_rows"] == 0:
            root_cause = "ranking_signal_missing"
        cross_sectional = _cross_sectional_ic_summary(by_model_date[name])
        evaluated_dates = sorted(cross_sectional["daily_ic"])
        evaluation_contract = {
            "semantic_version": IC_EVALUATION_SEMANTIC_VERSION,
            "metric": "spearman_rank_ic",
            "aggregation": "equal_weight_mean_of_daily_cross_sections",
            "dedupe_key": "stock_id+model_name+prediction_date_latest_generated_at",
            "target": "actual_return_pct",
            "target_semantic_version": IC_TARGET_SEMANTIC_VERSION,
            "artifact_version": (expected_artifact_versions or {}).get(name),
            "artifact_identity": (expected_artifact_identities or {}).get(name),
            "artifact_version_policy": "current_champion_or_registry_candidate_exact_match",
            "artifact_identity_policy": (
                ARTIFACT_IDENTITY_REQUIRED_POLICY if name in identity_required_models else ARTIFACT_IDENTITY_POLICY),
            "min_samples": int(min_samples),
            "min_dates": max(1, int(min_dates)),
            "n_samples": len(pairs),
            "n_dates": int(cross_sectional["n_dates"]),
            "observed_start_date": evaluated_dates[0] if evaluated_dates else None,
            "observed_end_date": evaluated_dates[-1] if evaluated_dates else None,
        }
        if root_cause == "ok" and len(pairs) < min_samples:
            root_cause = "coverage_low"
        elif (
            root_cause == "ok"
            and cross_sectional["ic"] is not None
            and int(cross_sectional["n_dates"]) < max(1, int(min_dates))
        ):
            root_cause = "date_coverage_low"
        if len(pairs) < min_samples:
            out[name] = {
                "status": "insufficient_samples",
                "root_cause": root_cause,
                "n_samples": len(pairs),
                "evaluation_contract": evaluation_contract,
                **{key: value for key, value in cross_sectional.items() if key != "ic"},
                "diagnostics": diag,
                "observed_artifact_versions": observed_versions[name],
                "score_sources": score_sources[name],
                "segments": segment_diag,
            }
            continue
        ic = cross_sectional["ic"]
        if ic is None:
            out[name] = {
                "status": "undefined_variance",
                "root_cause": "undefined_variance",
                "ic": None,
                "n_samples": len(pairs),
                "evaluation_contract": evaluation_contract,
                **{key: value for key, value in cross_sectional.items() if key != "ic"},
                "diagnostics": diag,
                "observed_artifact_versions": observed_versions[name],
                "score_sources": score_sources[name],
                "segments": segment_diag,
                "error": "rank_score_or_actual_return_has_zero_cross_sectional_variance",
            }
            continue
        if int(cross_sectional["n_dates"]) < max(1, int(min_dates)):
            out[name] = {
                "status": "insufficient_dates",
                "root_cause": "date_coverage_low",
                "n_samples": len(pairs),
                "evaluation_contract": evaluation_contract,
                **{key: value for key, value in cross_sectional.items() if key != "ic"},
                "diagnostics": diag,
                "observed_artifact_versions": observed_versions[name],
                "score_sources": score_sources[name],
                "segments": segment_diag,
            }
            continue
        out[name] = {
            "status": "computed",
            "root_cause": "ok",
            "ic": round(ic, 6),
            "n_samples": len(pairs),
            "evaluation_contract": evaluation_contract,
            **{key: value for key, value in cross_sectional.items() if key != "ic"},
            "diagnostics": diag,
            "observed_artifact_versions": observed_versions[name],
            "score_sources": score_sources[name],
            "segments": segment_diag,
        }
    return out


# Gate root causes that, for a serving version whose rows exist but carry no known label yet, only mean the
# labels have not matured: every labelled row in the window is a previous version (artifact_version_mismatch),
# no labelled row exists at all (prediction_missing), or the labelled rows are not verified yet.
_AWAITING_LABEL_GATE_CAUSES = frozenset({"artifact_version_mismatch", "prediction_missing", "verification_missing"})
AWAITING_LABELS_CAUSE = "awaiting_labels_for_serving_version"


def serving_version_coverage(rows: list[dict[str, Any]], name: str, version: str) -> dict[str, Any]:
    """What the labelled rows (the weekly IC read: verification_label_known_date <= anchor) show for one serving
    model: the serving version's labelled prediction dates and the latest label lag sample (prediction_date ->
    verification_label_known_date of the model's newest labelled row, any version). Labels mature in date order,
    so with any labelled serving date the earliest one is the version's first prediction date in the window."""
    labelled: set[str] = set()
    newest: dict[str, Any] | None = None
    for row in rows:
        if str(row.get("model_name") or "") != name:
            continue
        day = _prediction_date(row)
        if prediction_artifact_lineage(row)[0] == version:
            labelled.add(day)
        if newest is None or day > _prediction_date(newest):
            newest = row
    sample = None
    if newest is not None and str(newest.get("verification_label_known_date") or "").strip():
        sample = {"prediction_date": _prediction_date(newest),
                  "known_date": str(newest.get("verification_label_known_date"))[:10]}
    return {
        "version": version,
        "labelled_dates": len(labelled),
        "first_prediction_date": min(labelled) if labelled else None,
        "latest_labelled_prediction_date": _prediction_date(newest) if newest is not None else None,
        "label_lag_sample": sample,
    }


def _label_lag_contract_key(info: dict[str, Any] | None) -> tuple[str, str, str] | None:
    if not isinstance(info, dict):
        return None
    contract = info.get("evaluation_contract")
    if not isinstance(contract, dict):
        return None
    eval_sem = str(contract.get("semantic_version") or "").strip()
    target = str(contract.get("target") or "").strip()
    target_sem = str(contract.get("target_semantic_version") or "").strip()
    if not (eval_sem and target and target_sem):
        return None
    return (eval_sem, target, target_sem)


def _valid_lag_sample(sample: Any) -> bool:
    return (
        isinstance(sample, dict)
        and bool(str(sample.get("prediction_date") or "").strip())
        and bool(str(sample.get("known_date") or "").strip())
    )


def apply_serving_version_coverage(
    per_model_ic: dict[str, dict[str, Any]], coverage: dict[str, dict[str, Any]],
) -> None:
    """Attach `serving_version_coverage` and tell a promotion's label gap from a version that never served.

    `coverage[name]["unlabelled_dates"]` (sorted prediction dates of serving-version rows with no known label yet,
    read only for a model with no labelled serving date) turns a lineage / missing root cause into
    AWAITING_LABELS_CAUSE; with no serving-version row at all the gate cause stays (a real version mismatch).

    When a newly introduced serving model has no historical labelled rows of its own (`label_lag_sample` is None),
    attach `cohort_label_lag_sample` from the newest labelled serving peer sharing the exact same evaluation
    contract & target horizon (`label_lag_sample_source="cohort_peer"`), leaving `label_lag_sample` unchanged
    so older consumers stay backward-compatible fail-closed.
    """
    peer_by_contract: dict[tuple[str, str, str], tuple[tuple[str, str, str], dict[str, str]]] = {}
    for name, facts in coverage.items():
        sample = facts.get("label_lag_sample")
        if not _valid_lag_sample(sample):
            continue
        contract_key = _label_lag_contract_key(per_model_ic.get(name))
        if contract_key is None:
            continue
        rank = (str(sample["prediction_date"]), str(sample["known_date"]), str(name))
        prev = peer_by_contract.get(contract_key)
        if prev is None or rank > prev[0]:
            peer_by_contract[contract_key] = (
                rank,
                {
                    "prediction_date": str(sample["prediction_date"]),
                    "known_date": str(sample["known_date"]),
                    "peer_model": str(name),
                },
            )

    for name, facts in coverage.items():
        info = per_model_ic.get(name)
        if not isinstance(info, dict):
            continue
        unlabelled = list(facts.get("unlabelled_dates") or [])
        if facts.get("first_prediction_date") is None and unlabelled:
            facts["first_prediction_date"] = unlabelled[0]
        if _valid_lag_sample(facts.get("label_lag_sample")):
            facts["cohort_label_lag_sample"] = None
            facts["label_lag_sample_source"] = "self"
        else:
            contract_key = _label_lag_contract_key(info)
            peer_entry = peer_by_contract.get(contract_key) if contract_key is not None else None
            if peer_entry is not None:
                facts["cohort_label_lag_sample"] = dict(peer_entry[1])
                facts["label_lag_sample_source"] = "cohort_peer"
            else:
                facts["cohort_label_lag_sample"] = None
                facts["label_lag_sample_source"] = None
        info["serving_version_coverage"] = facts
        if (info.get("status") != "computed" and not facts.get("labelled_dates") and unlabelled
                and info.get("root_cause") in _AWAITING_LABEL_GATE_CAUSES):
            info["gate_root_cause"] = info.get("root_cause")
            info["root_cause"] = AWAITING_LABELS_CAUSE


def apply_weekly_ic_to_pool(
    pool: dict[str, Any],
    per_model_ic: dict[str, dict[str, Any]],
    *,
    history_max: int,
    append_history: bool = True,
) -> tuple[dict[str, dict[str, Any]], bool]:
    """Mutate model_pool dict with computed IC values."""
    pool_changes: dict[str, dict[str, Any]] = {}
    changed = False

    for tracked_name, info in per_model_ic.items():
        is_challenger = tracked_name.endswith("::challenger")
        base_name = tracked_name.replace("::challenger", "")
        entry = (pool.get("models") or {}).get(base_name)
        if not entry:
            continue
        target = entry.get("challenger") if is_challenger else entry
        if target is None:
            continue

        previous_semantic = str(target.get("last_ic_semantic_version") or "").strip()
        incoming_contract = info.get("evaluation_contract") or {}
        incoming_semantic = str(incoming_contract.get("semantic_version") or "").strip()
        incoming_target_semantic = str(incoming_contract.get("target_semantic_version") or "").strip()
        current_artifact_version = str(entry.get("version") or "").strip()
        previous_target_semantic = str(
            target.get("last_ic_target_semantic_version")
            or (target.get("last_ic_evaluation_contract") or {}).get("target_semantic_version")
            or ""
        ).strip()
        previous_artifact_version = str(target.get("last_ic_artifact_version") or "").strip()
        semantic_migration = bool(
            (incoming_semantic and previous_semantic != incoming_semantic)
            or (incoming_target_semantic and previous_target_semantic != incoming_target_semantic)
            or (current_artifact_version and previous_artifact_version != current_artifact_version)
        )
        if semantic_migration:
            # A pooled-observation IC and an equal-date cross-sectional IC are
            # different estimators. Their histories must never be averaged.
            target["weekly_ic"] = []
            target["ic_4w_avg"] = None
            target["consecutive_negative_weeks"] = 0

        target["last_ic_status"] = info.get("status") or ("computed" if info.get("ic") is not None else "unknown")
        target["last_ic_sample_count"] = int(info.get("n_samples") or 0)
        target["last_ic_score_sources"] = info.get("score_sources") or {}
        target["last_ic_by_segment"] = info.get("segments") or {}
        target["last_ic_error"] = info.get("error")
        target["last_ic_root_cause"] = info.get("root_cause")
        target["last_ic_diagnostics"] = info.get("diagnostics") or {}
        target["last_ic_evaluation_contract"] = incoming_contract
        target["last_ic_semantic_version"] = target["last_ic_evaluation_contract"].get(
            "semantic_version"
        )
        target["last_ic_target_semantic_version"] = incoming_target_semantic or None
        target["last_ic_artifact_version"] = current_artifact_version or None

        ic = info.get("ic")
        if ic is None:
            pool_changes[tracked_name] = {
                "status": target["last_ic_status"],
                "root_cause": target["last_ic_root_cause"],
                "n_samples": target["last_ic_sample_count"],
                "diagnostics": target["last_ic_diagnostics"],
                "score_sources": target["last_ic_score_sources"],
                "segments": target["last_ic_by_segment"],
                "evaluation_contract": target["last_ic_evaluation_contract"],
                "semantic_migration": semantic_migration,
                "history_len": len(target.get("weekly_ic") or []),
            }
            changed = True
            continue

        target["rolling_ic"] = ic
        if not append_history:
            pool_changes[tracked_name] = {
                "rolling_ic": ic,
                "status": target["last_ic_status"],
                "root_cause": target["last_ic_root_cause"],
                "n_samples": target["last_ic_sample_count"],
                "diagnostics": target["last_ic_diagnostics"],
                "score_sources": info.get("score_sources") or {},
                "segments": info.get("segments") or {},
                "evaluation_contract": target["last_ic_evaluation_contract"],
                "semantic_migration": semantic_migration,
                "history_len": len(target.get("weekly_ic") or []),
            }
            changed = True
            continue

        target.setdefault("weekly_ic", [])
        target["weekly_ic"].append(ic)
        if len(target["weekly_ic"]) > history_max:
            target["weekly_ic"] = target["weekly_ic"][-history_max:]
        last4 = target["weekly_ic"][-4:]
        target["ic_4w_avg"] = round(sum(last4) / len(last4), 6)
        target["consecutive_negative_weeks"] = (
            (target.get("consecutive_negative_weeks") or 0) + 1
            if ic < 0
            else 0
        )
        pool_changes[tracked_name] = {
            "ic": ic,
            "ic_4w_avg": target["ic_4w_avg"],
            "consecutive_negative_weeks": target["consecutive_negative_weeks"],
            "root_cause": target["last_ic_root_cause"],
            "diagnostics": target["last_ic_diagnostics"],
            "history_len": len(target["weekly_ic"]),
            "score_sources": info.get("score_sources") or {},
            "segments": info.get("segments") or {},
            "evaluation_contract": target["last_ic_evaluation_contract"],
            "semantic_migration": semantic_migration,
        }
        changed = True

    return pool_changes, changed


def _valid_iso_date(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if len(text) != 10:
        return None
    try:
        _date.fromisoformat(text)
    except ValueError:
        return None
    return text


def _finite_ic(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    return _as_float(value)


def extract_daily_ic_rows(
    per_model_ic: Mapping[str, Mapping[str, Any]],
) -> tuple[list[tuple[str, str, float]], list[dict[str, Any]]]:
    """Select one cross-sectional daily IC per (prediction_date, model_name) for model_health_daily (#219).

    Precedence per (model_name, date):
      1. Serving version's daily_ic (gate track `daily_ic`, or `ic_by_version` entry with `serving_version=True`).
      2. If absent on the serving version, fall back to a non-serving `ic_by_version` entry with a value on that date.
      3. If 2+ non-serving versions both have values on that date (and serving has none), do NOT write; record
         `ambiguous_version` so callers log and report it without polluting the series.
    Challenger shadow slots (`::challenger`) are excluded.
    """
    rows: list[tuple[str, str, float]] = []
    ambiguous: list[dict[str, Any]] = []

    for model_name in sorted(per_model_ic):
        info = per_model_ic[model_name]
        if not model_name or model_name.endswith(CHALLENGER_SUFFIX) or not isinstance(info, Mapping):
            continue

        serving_daily: dict[str, float] = {}
        raw_serving = info.get("daily_ic")
        if isinstance(raw_serving, Mapping):
            for raw_date, raw_val in raw_serving.items():
                iso = _valid_iso_date(raw_date)
                ic_val = _finite_ic(raw_val)
                if iso is not None and ic_val is not None:
                    serving_daily[iso] = ic_val

        fallback_by_date: dict[str, dict[str, float]] = {}
        raw_by_version = info.get("ic_by_version")
        if isinstance(raw_by_version, Mapping):
            for version in sorted(raw_by_version):
                track = raw_by_version[version]
                if not isinstance(track, Mapping):
                    continue
                track_daily = track.get("daily_ic")
                if not isinstance(track_daily, Mapping):
                    continue
                is_serving = track.get("serving_version") is True
                for raw_date, raw_val in track_daily.items():
                    iso = _valid_iso_date(raw_date)
                    ic_val = _finite_ic(raw_val)
                    if iso is None or ic_val is None:
                        continue
                    if is_serving:
                        serving_daily.setdefault(iso, ic_val)
                    else:
                        fallback_by_date.setdefault(iso, {})[str(version)] = ic_val

        for iso in sorted(set(serving_daily) | set(fallback_by_date)):
            if iso in serving_daily:
                rows.append((iso, model_name, serving_daily[iso]))
                continue
            candidates = fallback_by_date[iso]
            if len(candidates) == 1:
                rows.append((iso, model_name, next(iter(candidates.values()))))
            else:
                ambiguous.append({
                    "date": iso,
                    "model_name": model_name,
                    "versions": sorted(candidates),
                })

    rows.sort(key=lambda item: (item[0], item[1]))
    return rows, ambiguous
