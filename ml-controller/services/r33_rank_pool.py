"""R33 daily rank pool: per-model z over the ensemble's roster, equal-weight score and serving E-hat (R33-NEW-02).

The roster is the validated ensemble's model_order, never this checkout's constant.

The pool is the calibration's pool (latest screener run's final_selection that day),
so serving ranks exactly where the isotonic table was fit. Per model, raw scores are
re-ranked among the pool stocks that model scored (#78 pool_scores). A holding outside
the pool takes the position it would have if inserted, against the pool's positions,
so it never moves the pool. A row no model scored (no prediction, or stale bar) gets no
score and no E-hat: it is reported, never guessed.
"""
from __future__ import annotations

import math

import numpy as np
from scipy.stats import rankdata

from services.active8_score_semantics import MODEL_SCORE_LINEAGE_SCHEMA_VERSION, MODEL_TARGET_SEMANTIC_VERSION
from services.r33_calibration_job import POOL_SOURCE, load_l2_pool
from services.r33_crossfit_serving import serving_expected_excess
from services.r33_ensemble import EVIDENCE_KEY, validate_ensemble
from services.r33_isotonic_calibration import checksum, family_equal_weights, pool_scores

SNAPSHOT_SCHEMA = "r33-attested-rank-pool-v1"
EVIDENCE_SCHEMA = "r33-rank-evidence-v1"


def load_serving_pool(ops_query, *, signal_date: str, screener_run_id: str) -> tuple[list[str], dict]:
    """The calibration pool for one day; the pipeline's screener run must be the run that pool came from."""
    seen: list[dict] = []

    def recording(sql, params):
        rows = ops_query(sql, params)
        seen.extend(rows)
        return rows

    pool, receipt = load_l2_pool(recording, start=signal_date, end=signal_date)
    members = pool.get(signal_date)
    if not members:
        raise ValueError("r33_rank_pool_empty")
    # Same choice as load_l2_pool: the latest (created_at, run_id) of the day.
    latest = max((str(r["created_at"]), str(r["run_id"])) for r in seen if r["date"] == signal_date)[1]
    if latest != screener_run_id:
        raise ValueError("r33_rank_pool_screener_run_mismatch")
    return sorted(members), dict(receipt, signal_date=signal_date, screener_run_id=screener_run_id)


def _raw_scores(prediction: dict | None, *, signal_date: str, versions: dict[str, str],
                models: tuple[str, ...]) -> dict[str, float]:
    """Finite raw scores from the attested lineage; a lineage that disagrees with this run fails closed."""
    lineage = (prediction or {}).get("model_score_lineage")
    if not isinstance(lineage, dict):
        return {}
    raw = lineage.get("raw_scores") or {}
    scores = {m: float(v) for m in models if isinstance(v := raw.get(m), (int, float, np.integer, np.floating))
              and not isinstance(v, bool) and math.isfinite(v)}
    if not scores:
        return {}
    if (lineage.get("schema_version") != MODEL_SCORE_LINEAGE_SCHEMA_VERSION
            or lineage.get("target_semantic_version") != MODEL_TARGET_SEMANTIC_VERSION
            or lineage.get("run_date") != signal_date or tuple(lineage.get("model_order") or ()) != models):
        raise ValueError("r33_rank_pool_lineage_mismatch")
    stray = [m for m in scores if (lineage.get("artifact_versions") or {}).get(m) != versions[m]]
    if stray:
        raise ValueError("r33_rank_pool_artifact_version_mismatch:" + ",".join(stray))
    return scores


def _matrix(rows: list[dict[str, float]], models: tuple[str, ...]) -> tuple[np.ndarray, np.ndarray]:
    raw = np.array([[r.get(m, np.nan) for m in models] for r in rows], dtype=float).reshape(len(rows), len(models))
    return raw, np.isfinite(raw)


def _outside_z(pool_raw, pool_available, raw, available, uninformative, models) -> np.ndarray:
    """Insertion position against the pool's positions; the pool's statistics are unchanged."""
    z = np.zeros(raw.shape)
    for i, model in enumerate(models):
        column = pool_raw[pool_available[:, i], i]
        if model in uninformative or not len(column):
            continue
        positions = rankdata(column, method="average")
        mean, spread = positions.mean(), positions.std()
        for row in np.flatnonzero(available[:, i]):
            x = raw[row, i]
            position = 0.5 + np.sum(column < x) + 0.5 * np.sum(column == x)
            z[row, i] = (position - mean) / spread
    return z


_ROW_FIELDS = ("role", "held", "z", "available", "score", "expected_excess", "unscored_reason")


def _evidence(row: dict, *, signal_date: str, pool_checksum: str, calibration_checksum: str) -> dict:
    return dict(schema_version=EVIDENCE_SCHEMA, signal_date=signal_date, pool_checksum=pool_checksum,
                calibration_checksum=calibration_checksum, **{k: row[k] for k in _ROW_FIELDS})


IDENTITY_FIELDS = ("artifact_id", "cohort_id", "payload_checksum", "base_artifact_set_checksum")


def _is_scheme_data_unavailable(exc: ValueError) -> bool:
    msg = str(exc)
    return msg.startswith("r33_family_equal_family_absent:") or msg == "r33_pool_no_score_dispersion"


def _scheme_rows(*, scheme: str, scheme_cal: dict, models: tuple[str, ...], variant: str, source_checksum: str,
                 pool_raw, pool_available, z, out_z, scored: list[str], out_scored: list[str],
                 all_symbols: list[str]) -> dict:
    if scheme != "family_equal":
        raise ValueError("r33_rank_pool_score_weighting_unknown:" + str(scheme))
    if not isinstance(scheme_cal, dict) or scheme_cal.get("variant") != variant or tuple(scheme_cal.get("model_order") or ()) != models:
        raise ValueError("r33_rank_pool_weighting_calibration_mismatch:" + scheme)
    if (scheme_cal.get("inputs") or {}).get("score_weighting") != scheme:
        raise ValueError("r33_rank_pool_weighting_calibration_mismatch:" + scheme)
    # Always validate serving calibration contract & source_checksum up front (config mismatch fails closed).
    from services.r33_crossfit_serving import validate_serving
    validate_serving(scheme_cal, source_checksum=source_checksum)
    weights = family_equal_weights(models)
    w_vec = np.asarray(weights, dtype=float)
    try:
        scheme_score, _, _ = pool_scores(pool_raw, pool_available, variant=variant, models=models,
                                         weights=w_vec, require_all_families=True)
        scheme_out = out_z @ w_vec
        if variant == "mean_z_restandardized" and len(out_scored):
            plain = z @ w_vec
            spread = plain.std()
            if not spread > 0:
                raise ValueError("r33_pool_no_score_dispersion")
            scheme_out = (scheme_out - plain.mean()) / spread
    except ValueError as exc:
        if not _is_scheme_data_unavailable(exc):
            raise
        # SPEC §8 #5 / CR r1 F3: scheme unavailability (e.g. single-member family absent/uninformative)
        # marks ONLY this scheme unavailable in the snapshot so base and other arms still run cleanly.
        return {
            "score_weighting": scheme,
            "available": False,
            "unavailable_reason": str(exc),
            "weights": {m: float(weights[i]) for i, m in enumerate(models)},
            "calibration_checksum": scheme_cal["payload_checksum"],
            "rows": {},
        }
    scheme_ehat = serving_expected_excess(scheme_cal, np.r_[scheme_score, scheme_out], source_checksum=source_checksum)
    computed = {s: (float(scheme_score[i]), float(scheme_ehat[i])) for i, s in enumerate(scored)}
    computed.update({s: (float(scheme_out[i]), float(scheme_ehat[len(scored) + i])) for i, s in enumerate(out_scored)})
    return {
        "score_weighting": scheme,
        "available": True,
        "unavailable_reason": None,
        "weights": {m: float(weights[i]) for i, m in enumerate(models)},
        "calibration_checksum": scheme_cal["payload_checksum"],
        "rows": {
            s: ({"score": computed[s][0], "expected_excess": computed[s][1]}
                if s in computed else {"score": None, "expected_excess": None})
            for s in all_symbols
        },
    }


def build_rank_pool(*, signal_date: str, pool: tuple[list[str], dict], predictions: dict[str, dict],
                    holdings, ensemble: dict, l3_identity: dict, stale: dict[str, str] | None = None,
                    score_weighting_calibrations: dict[str, dict] | None = None) -> dict:
    """Attach r33_rank_evidence to every pool and holding prediction; return the attested snapshot.

    l3_identity is the pipeline's baseline_model_identity; it must name this ensemble."""
    symbols, receipt = pool
    validate_ensemble(ensemble)
    if any(l3_identity.get(k) != ensemble.get(k) for k in IDENTITY_FIELDS):
        raise ValueError("r33_rank_pool_l3_identity_mismatch")
    calibration = ensemble["serving_calibration"]
    source_checksum = ensemble["source_bundle"]["source_calibration_checksum"]
    variant = calibration["variant"]
    if variant != ensemble.get("variant") or receipt.get("source") != POOL_SOURCE or receipt.get("signal_date") != signal_date:
        raise ValueError("r33_rank_pool_contract_mismatch")
    models = tuple(ensemble["model_order"])
    versions = {m: ensemble["base_artifacts"][m]["version"] for m in models}
    stale = dict(stale or {})
    in_pool = set(symbols)
    outside = sorted(set(holdings) - in_pool)
    held = set(holdings)

    def scores_of(symbol):
        return {} if symbol in stale else _raw_scores(predictions.get(symbol), signal_date=signal_date, versions=versions,
                                                              models=models)

    pool_rows = {s: scores_of(s) for s in symbols}
    scored = [s for s in symbols if pool_rows[s]]
    if not scored:
        raise ValueError("r33_rank_pool_no_scored_rows")
    pool_raw, pool_available = _matrix([pool_rows[s] for s in scored], models)
    score, z, uninformative = pool_scores(pool_raw, pool_available, variant=variant, models=models)
    out_rows = {s: scores_of(s) for s in outside}
    out_scored = [s for s in outside if out_rows[s]]
    out_raw, out_available = _matrix([out_rows[s] for s in out_scored], models)
    out_z = _outside_z(pool_raw, pool_available, out_raw, out_available, uninformative, models)
    out_score = out_z.sum(axis=1) / len(models)
    if variant == "mean_z_restandardized" and len(out_scored):
        plain = z.sum(axis=1) / len(models)
        out_score = (out_score - plain.mean()) / plain.std()
    ehat = serving_expected_excess(calibration, np.r_[score, out_score], source_checksum=source_checksum)
    computed = {s: (z[i], pool_available[i], score[i], ehat[i]) for i, s in enumerate(scored)}
    computed.update({s: (out_z[i], out_available[i], out_score[i], ehat[len(scored) + i]) for i, s in enumerate(out_scored)})

    pool_checksum = checksum({"signal_date": signal_date, "screener_run_id": receipt["screener_run_id"],
                              "membership_sha256": receipt["membership_sha256"]})
    calibration_checksum = calibration["payload_checksum"]
    rows, evidence = [], {}
    for symbol in sorted(in_pool | set(outside)):
        role = "pool" if symbol in in_pool else "holding_outside_pool"
        if symbol in computed:
            zs, avail, value, expected = computed[symbol]
            row = dict(z={m: float(zs[i]) for i, m in enumerate(models)},
                       available={m: bool(avail[i]) for i, m in enumerate(models)},
                       score=float(value), expected_excess=float(expected), unscored_reason=None)
        else:
            reason = ("stale:" + str(stale[symbol])) if symbol in stale else (
                "prediction_missing" if symbol not in predictions else "no_model_available")
            row = dict(z={m: 0.0 for m in models}, available={m: False for m in models},
                       score=None, expected_excess=None, unscored_reason=reason)
        row.update(symbol=symbol, role=role, held=symbol in held)
        rows.append(row)
        evidence[symbol] = _evidence(row, signal_date=signal_date, pool_checksum=pool_checksum,
                                     calibration_checksum=calibration_checksum)
    for prediction in predictions.values():
        if isinstance(prediction, dict):
            prediction.pop(EVIDENCE_KEY, None)    # a rebuild never inherits an earlier run's rows
    for symbol, item in evidence.items():
        if symbol in predictions:
            predictions[symbol][EVIDENCE_KEY] = item
    snapshot = dict(
        schema_version=SNAPSHOT_SCHEMA, signal_date=signal_date, screener_run_id=receipt["screener_run_id"],
        pool_source=POOL_SOURCE, pool_membership_sha256=receipt["membership_sha256"], pool_checksum=pool_checksum,
        l3_identity=dict(l3_identity),
        model_order=list(models), variant=variant, calibration_checksum=calibration_checksum,
        source_calibration_checksum=source_checksum, rows=rows, uninformative_models=list(uninformative),
        coverage=dict(pool_rows=len(symbols), pool_scored_rows=len(scored), holdings_outside_pool=len(outside),
                      by_model={m: int(pool_available[:, i].sum()) for i, m in enumerate(models)},
                      unscored={r["symbol"]: r["unscored_reason"] for r in rows if r["unscored_reason"]}),
        predictions_checksum=checksum(evidence))
    if score_weighting_calibrations:
        all_symbols = sorted(in_pool | set(outside))
        snapshot["weighting_schemes"] = {
            scheme: _scheme_rows(
                scheme=scheme, scheme_cal=scheme_cal, models=models, variant=variant,
                source_checksum=source_checksum, pool_raw=pool_raw, pool_available=pool_available,
                z=z, out_z=out_z, scored=scored, out_scored=out_scored, all_symbols=all_symbols)
            for scheme, scheme_cal in sorted(score_weighting_calibrations.items())
        }
    snapshot["checksum"] = checksum(snapshot)
    return snapshot


def validate_rank_pool(snapshot: dict, predictions: dict[str, dict] | None = None) -> dict:
    """Checksums, and (given the predictions) that each row's prediction carries exactly its attested evidence."""
    body = {k: v for k, v in snapshot.items() if k != "checksum"}
    if snapshot.get("schema_version") != SNAPSHOT_SCHEMA or snapshot.get("checksum") != checksum(body):
        raise ValueError("r33_rank_pool_checksum_invalid")
    if "weighting_schemes" in snapshot:
        schemes = snapshot["weighting_schemes"]
        expected_symbols = {row["symbol"] for row in snapshot["rows"]}
        if not isinstance(schemes, dict) or not schemes:
            raise ValueError("r33_rank_pool_weighting_schemes_invalid")
        for scheme, entry in schemes.items():
            if (scheme != "family_equal" or not isinstance(entry, dict)
                    or entry.get("score_weighting") != scheme
                    or not isinstance(entry.get("weights"), dict)
                    or set(entry["weights"]) != set(snapshot["model_order"])
                    or not isinstance(entry.get("rows"), dict)):
                raise ValueError("r33_rank_pool_weighting_schemes_invalid")
            avail = entry.get("available", True)
            if type(avail) is not bool:
                raise ValueError("r33_rank_pool_weighting_schemes_invalid")
            if avail:
                if set(entry["rows"]) != expected_symbols:
                    raise ValueError("r33_rank_pool_weighting_schemes_invalid")
            else:
                reason = entry.get("unavailable_reason")
                if not isinstance(reason, str) or not reason.strip() or entry["rows"]:
                    raise ValueError("r33_rank_pool_weighting_schemes_invalid")
    evidence = {row["symbol"]: _evidence(row, signal_date=snapshot["signal_date"], pool_checksum=snapshot["pool_checksum"],
                                         calibration_checksum=snapshot["calibration_checksum"])
                for row in snapshot["rows"]}
    if checksum(evidence) != snapshot.get("predictions_checksum"):
        raise ValueError("r33_rank_pool_predictions_checksum_invalid")
    if predictions is not None:
        for symbol, prediction in predictions.items():
            attached = prediction.get(EVIDENCE_KEY) if isinstance(prediction, dict) else None
            if attached is None and symbol not in evidence:
                continue
            if attached != evidence.get(symbol):
                raise ValueError("r33_rank_pool_evidence_mismatch:" + symbol)
    return snapshot
