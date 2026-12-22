"""R33 L4 bundle: equal z over the ensemble's roster with the cross-fit isotonic E-hat (R33-NEW-05).

The bundle owns no numbers of its own. z, score and E-hat come from the attested
rank pool (services.r33_rank_pool), which reads the L3 ensemble's serving table;
the bundle only binds those identities so the L4 release and the plan can be
replayed. The allocator receives E-hat as five-session pool-relative excess.
"""
from __future__ import annotations

from datetime import date

from services.l4_distribution import LABEL_SCHEMA, SCHEMA, digest
from services.r33_ensemble import validate_ensemble
from services.alpha_model_roster import validate_r33_roster
from services.r33_rank_pool import IDENTITY_FIELDS, validate_rank_pool

MODEL_SCHEMA = "r33-roster-equal-z-isotonic-v1"
RECIPE = "r33-roster-isotonic-v1"
FEATURE_SCHEMA = "r33-roster-ranks-and-availability-v1"


def feature_names(models) -> tuple[str, ...]:
    """Each roster model's z and availability, then the mean score (the Worker derives the same)."""
    return (*(f"{m}_{k}" for m in validate_r33_roster(models) for k in ("z", "available")), "score")


UTILITY_SEMANTIC = "five_session_relative_pool_decimal"
_EVIDENCE_FIELDS = ("role", "held", "z", "available", "score", "expected_excess", "unscored_reason")


def is_r33_bundle(bundle) -> bool:
    return ((bundle or {}).get("model") or {}).get("schema_version") == MODEL_SCHEMA


def build_bundle(*, l3_identity: dict, ensemble: dict, training_label_known_max: str) -> dict:
    """Unreleased bundle; the paper release is attached by the release owner."""
    validate_ensemble(ensemble)
    if any(l3_identity.get(k) != ensemble.get(k) for k in IDENTITY_FIELDS):
        raise ValueError("r33_bundle_l3_identity")
    roster = tuple(ensemble["model_order"])
    model = dict(schema_version=MODEL_SCHEMA, recipe_version=RECIPE, model_order=list(roster),
                 feature_names=list(feature_names(roster)), ensemble_payload_checksum=ensemble["payload_checksum"],
                 calibration_checksum=ensemble["serving_calibration"]["payload_checksum"])
    return dict(schema_version=SCHEMA, feature_schema=FEATURE_SCHEMA, label_schema=LABEL_SCHEMA, horizon_sessions=5,
                l3_identity=dict(l3_identity), training_label_known_max=training_label_known_max,
                model=model, model_checksum=digest(model))


def validate(bundle: dict, *, l3_identity: dict, signal_date: str) -> None:
    model = bundle.get("model") or {}
    try:
        names = list(feature_names(model.get("model_order")))
    except ValueError:
        raise ValueError("r33_bundle_contract") from None
    if (not is_r33_bundle(bundle) or bundle.get("schema_version") != SCHEMA
            or bundle.get("feature_schema") != FEATURE_SCHEMA or bundle.get("label_schema") != LABEL_SCHEMA
            or bundle.get("horizon_sessions") != 5 or model.get("recipe_version") != RECIPE
            or model.get("feature_names") != names
            or set(model) != {"schema_version", "recipe_version", "model_order", "feature_names",
                              "ensemble_payload_checksum", "calibration_checksum"}):
        raise ValueError("r33_bundle_contract")
    if not l3_identity or bundle.get("l3_identity") != l3_identity:
        raise ValueError("r33_bundle_l3_identity")
    if model["ensemble_payload_checksum"] != l3_identity.get("payload_checksum"):
        raise ValueError("r33_bundle_ensemble_mismatch")
    if bundle.get("model_checksum") != digest(model):
        raise ValueError("r33_bundle_model_checksum")
    if date.fromisoformat(bundle["training_label_known_max"]) >= date.fromisoformat(signal_date):
        raise ValueError("r33_bundle_training_after_signal")


SCHEME_UNAVAILABLE_PREFIXES = (
    "r33_family_equal_family_absent:",
    "r33_score_weighting_unavailable:",
    "r33_score_weighting_warm_start_past_only_missing:",
)


def is_scheme_unavailable_error(exc: Exception) -> bool:
    msg = str(exc)
    return msg == "r33_pool_no_score_dispersion" or any(msg.startswith(p) for p in SCHEME_UNAVAILABLE_PREFIXES)


def scheme_availability(snapshot: dict, *, score_weighting: str, score_weighting_calibrations: dict | None,
                        models: list[str]) -> tuple[bool, str | None]:
    """Check whether `score_weighting` is available on `snapshot` without raising for data gaps (SPEC §8 #5).

    Contract/config mismatches still raise ValueError (fail closed); data availability gaps
    (absent/uninformative family, zero score dispersion, missing warm-start past-only curve)
    return `(False, reason)` so selection excludes ONLY that arm.
    """
    try:
        _scheme_values(snapshot, score_weighting=score_weighting,
                       score_weighting_calibrations=score_weighting_calibrations, models=models)
        return True, None
    except ValueError as exc:
        if is_scheme_unavailable_error(exc):
            return False, str(exc)
        raise


def _scheme_values(snapshot: dict, *, score_weighting: str, score_weighting_calibrations: dict | None,
                   models: list[str]) -> tuple[dict[str, tuple[float | None, float | None]], str]:
    """Resolve (symbol -> (score, expected_excess), calibration_checksum) for an alternative weighting scheme.

    Uses pre-computed `snapshot['weighting_schemes'][score_weighting]` when present; on a
    warm-start snapshot (SPEC §8 #7 / CR r1 F4), refuses to fall back to the full-sample
    `scheme_cal` and requires a stored past-only curve (`ehat_source == 'past_only_purged_hinge_v1'`).
    When a scheme is unavailable on this day (absent/uninformative family or zero dispersion),
    raises a scheme-unavailable ValueError so callers exclude ONLY this arm (SPEC §8 #5 / F3).
    """
    import numpy as np
    from services.r33_crossfit_serving import serving_expected_excess, validate_serving
    from services.r33_isotonic_calibration import family_equal_weights

    if score_weighting != "family_equal":
        raise ValueError("r33_score_weighting_unknown:" + str(score_weighting))
    scheme_cal = (score_weighting_calibrations or {}).get(score_weighting)
    if not isinstance(scheme_cal, dict):
        raise ValueError("r33_score_weighting_calibration_missing:" + score_weighting)
    if (scheme_cal.get("variant") != snapshot.get("variant")
            or list(scheme_cal.get("model_order") or ()) != list(models)
            or (scheme_cal.get("inputs") or {}).get("score_weighting") != score_weighting):
        raise ValueError("r33_score_weighting_calibration_mismatch:" + score_weighting)
    cal_checksum = scheme_cal["payload_checksum"]
    source_checksum = snapshot.get("source_calibration_checksum")
    # Always verify serving calibration contract & source_checksum before checking availability.
    validate_serving(scheme_cal, source_checksum=source_checksum)

    stored = (snapshot.get("weighting_schemes") or {}).get(score_weighting)
    is_warm = isinstance(snapshot.get("warm_start"), dict)
    if is_warm:
        if not isinstance(stored, dict):
            raise ValueError("r33_score_weighting_warm_start_past_only_missing:" + score_weighting)
        if stored.get("available") is False:
            raise ValueError("r33_score_weighting_unavailable:" + str(stored.get("unavailable_reason") or "unavailable"))
        if stored.get("ehat_source") != "past_only_purged_hinge_v1":
            raise ValueError("r33_score_weighting_warm_start_past_only_missing:" + score_weighting)
        out = {}
        for sym, vals in (stored.get("rows") or {}).items():
            out[sym] = (vals.get("score"), vals.get("expected_excess"))
        return out, str(stored.get("calibration_checksum") or cal_checksum)

    if isinstance(stored, dict):
        if stored.get("calibration_checksum") != cal_checksum:
            raise ValueError("r33_score_weighting_snapshot_calibration_mismatch:" + score_weighting)
        if stored.get("available") is False:
            raise ValueError("r33_score_weighting_unavailable:" + str(stored.get("unavailable_reason") or "unavailable"))
        # Also confirm family presence against snapshot metadata (defense in depth).
        uninformative = set(snapshot.get("uninformative_models") or ())
        by_model = (snapshot.get("coverage") or {}).get("by_model") or {}
        informative = [m for m in models if int(by_model.get(m, 0)) > 0 and m not in uninformative]
        family_equal_weights(models, available_models=informative)
        out = {}
        for sym, vals in (stored.get("rows") or {}).items():
            out[sym] = (vals.get("score"), vals.get("expected_excess"))
        return out, cal_checksum

    # Fail-closed check: every family in the roster must have at least one informative pool model today.
    uninformative = set(snapshot.get("uninformative_models") or ())
    by_model = (snapshot.get("coverage") or {}).get("by_model") or {}
    informative = [m for m in models if int(by_model.get(m, 0)) > 0 and m not in uninformative]
    weights = family_equal_weights(models, available_models=informative)

    # Compute deterministically from attested per-model z when replaying an older non-warm snapshot.
    w_vec = np.asarray(weights, dtype=float)
    pool_scored = [r for r in snapshot["rows"] if r["role"] == "pool" and r["score"] is not None]
    out_scored = [r for r in snapshot["rows"] if r["role"] != "pool" and r["score"] is not None]
    if not pool_scored:
        raise ValueError("r33_rank_pool_no_scored_rows")
    pool_z = np.array([[float(r["z"][m]) for m in models] for r in pool_scored], dtype=float)
    pool_s = pool_z @ w_vec
    out_z = (np.array([[float(r["z"][m]) for m in models] for r in out_scored], dtype=float)
             if out_scored else np.zeros((0, len(models)), dtype=float))
    out_s = out_z @ w_vec
    if snapshot["variant"] == "mean_z_restandardized":
        spread = pool_s.std()
        if not spread > 0:
            raise ValueError("r33_pool_no_score_dispersion")
        mean = pool_s.mean()
        pool_s = (pool_s - mean) / spread
        if len(out_scored):
            out_s = (out_s - mean) / spread
    ehat = serving_expected_excess(scheme_cal, np.r_[pool_s, out_s], source_checksum=source_checksum)
    values: dict[str, tuple[float | None, float | None]] = {
        r["symbol"]: (None, None) for r in snapshot["rows"]
    }
    for i, r in enumerate(pool_scored):
        values[r["symbol"]] = (float(pool_s[i]), float(ehat[i]))
    for i, r in enumerate(out_scored):
        values[r["symbol"]] = (float(out_s[i]), float(ehat[len(pool_scored) + i]))
    return values, cal_checksum


def project(snapshot: dict, *, bundle: dict, identity: dict, signal_date: str, candidates, holdings, predictions,
            score_weighting: str | None = None, score_weighting_calibrations: dict | None = None):
    """Allocator inputs from the attested rank pool.

    Returns (feature_rows, outputs, unscored, evidence, projection). Scored candidates are
    modeled; a candidate the pool did not score, or never saw, is unavailable for
    this day with its reason (never the whole plan). Held names keep their E-hat
    in outputs whether or not they are candidates, for the decay exit; evidence
    carries each name's z/score/E-hat (or its unscored reason) into the plan.

    When `score_weighting` is None, output is byte-identical to pre-OT-3 R33 projection.
    When `score_weighting` is set (e.g. 'family_equal'), every output/evidence/projection
    row carries that arm's score and E-hat so entry, rotation, and decay exit read one E-hat.
    """
    validate_rank_pool(snapshot, predictions)
    model = bundle["model"]
    if (snapshot["signal_date"] != signal_date or snapshot["l3_identity"] != identity
            or snapshot["model_order"] != model["model_order"]
            or snapshot["calibration_checksum"] != model["calibration_checksum"]):
        raise ValueError("r33_rank_pool_identity_mismatch")
    scheme_map, scheme_cal_checksum = (
        _scheme_values(snapshot, score_weighting=score_weighting,
                       score_weighting_calibrations=score_weighting_calibrations,
                       models=model["model_order"])
        if score_weighting is not None else (None, None)
    )
    rows = {row["symbol"]: row for row in snapshot["rows"]}
    feature_rows, outputs, unscored, evidence = [], {}, {}, {}
    for symbol in sorted(set(candidates) | set(holdings)):
        row = rows.get(symbol)
        if row is None:
            evidence[symbol] = None
            unscored[symbol] = ["r33_rank_pool_missing"]
            continue
        if scheme_map is not None:
            s_val, e_val = scheme_map.get(symbol, (None, None))
            ev_row = {k: row[k] for k in _EVIDENCE_FIELDS}
            ev_row["score"] = s_val
            ev_row["expected_excess"] = e_val
            ev_row["score_weighting"] = score_weighting
            evidence[symbol] = ev_row
        else:
            s_val, e_val = row["score"], row["expected_excess"]
            evidence[symbol] = {k: row[k] for k in _EVIDENCE_FIELDS}
        if e_val is None:
            reason = "r33_unscored:" + str(row["unscored_reason"])
            unscored[symbol] = [reason]
            continue
        features = {**{f"{m}_z": row["z"][m] for m in model["model_order"]},
                    **{f"{m}_available": int(row["available"][m]) for m in model["model_order"]}, "score": s_val}
        out_entry = dict(expected_return_gross=e_val, expected_return_semantic=UTILITY_SEMANTIC,
                         score=s_val, role=row["role"], mean_policy=RECIPE,
                         model_checksum=bundle["model_checksum"])
        if score_weighting is not None:
            out_entry["score_weighting"] = score_weighting
        outputs[symbol] = out_entry
        if symbol in candidates:
            feature_rows.append(dict(symbol=symbol, features={k: features[k] for k in model["feature_names"]}))
    projection = dict(schema_version="r33-rank-pool-projection-v1", recipe=RECIPE, signal_date=signal_date,
                      pool_checksum=snapshot["pool_checksum"], rank_pool_checksum=snapshot["checksum"],
                      calibration_checksum=model["calibration_checksum"],
                      ensemble_payload_checksum=model["ensemble_payload_checksum"], model_checksum=bundle["model_checksum"],
                      coverage=snapshot["coverage"], unscored=unscored, forecasts_checksum=digest(outputs))
    if score_weighting is not None:
        projection["score_weighting"] = score_weighting
        projection["weighting_calibration_checksum"] = scheme_cal_checksum
    return feature_rows, outputs, unscored, evidence, {**projection, "checksum": digest(projection)}

