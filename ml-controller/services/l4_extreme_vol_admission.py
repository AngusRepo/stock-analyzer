"""L4 risk overlay: evidence floor E* that lets an extreme-vol name back into the optimizer
(plan A, Wei 2026-11-29).

The overlay used to skip an extreme-vol name unless confidence >= 0.70. R33 has no confidence
(always 0), so every extreme-vol name was skipped. The skip stays; what lifts it is evidence:
on the cohort's OOF pool rows whose overlay volatility is extreme, take the serving table's own
E-hat of each row's OOF score (the function serving compares with E*, so the rows measured are
the rows serving would admit; it is monotone in the OOF score, so the outcomes enter only
through the curve's knot and slope) and the realized pool-relative excess net of the round
trip. The candidate floors c are quantiles (from trading:config; "lower", so each is an E-hat
a row attains) of the E-hat of the extreme rows whose E-hat clears the round trip (v3). An
E-hat at or below the round trip does not pay for its own trade, so the optimizer has no reason
to buy the name and admitting it measures rows that do not trade. The hinge puts most extreme
rows on its flat part (one E-hat, the intercept, below the round trip), so v2's row quantiles
over every extreme row collapsed onto that one value and its only candidate was "admit every
extreme name" (no E* on the served cohort, 2026-05-21..10-29, for that reason). The names
with E-hat >= c form one portfolio per day (days weigh one each, so a day's names are one date
cluster); its daily net excess has an equal-weighted cosine (EWC) long-run variance with
B = floor(ewc_bandwidth * days^(2/3)) cosine terms (Lazarus, Lewis, Stock & Watson 2018, "HAR
inference: recommendations for practice", JBES 36(4); their recommended rule is 0.4). E* is the
lowest c whose one-sided lower bound (Student t with B df, the EWC reference distribution,
Bonferroni-adjusted over the distinct candidates) is above zero with at least min_days days and
min_rows rows. The five-session labels overlap four sessions, so the daily series is
autocorrelated: a Newey-West (Bartlett) SE with lag 4 and t(days-1) rejected a true zero mean
about 8-12% of the time at a nominal 5% in a null simulation of this series (60-250 days); EWC
holds it at about 5-6% (v2 of this schema). No such c, no extreme row above the round trip, or
a subset below the sample floor, gives no E* (status != admitted): serving then skips every
extreme-vol name, the behavior before this change.

Every number comes from the sealed OOF, pool and price receipts, so the cutover switch
rebuilds the gate byte for byte. The statistical parameters are read from
trading:config.alphaFramework.riskOverlay (single owner) and recorded; serving treats a gate
whose parameters, threshold or cost differ from today's config as invalid (fail closed).
"""
from __future__ import annotations

import bisect
import math
import numpy as np

from services.r33_isotonic_calibration import canonical_json, checksum

SCHEMA = "l4-extreme-vol-admission-v4"  # v4: adjusted closes (adj_close); v3: floors above the round trip; v2: all extreme rows; v1: Newey-West
VIEW_SCHEMA = "l4-extreme-vol-admission-view-v1"
VOL_DEFINITION = "alpha_framework.overlay_volatility(adj_close through the signal date)"
EHAT_SOURCE = "serving_curve_on_oof_scores"
TARGET = "daily_pool_centered_excess_minus_round_trip_cost"
INFERENCE = "ewc_cosine_t_b_lazarus_lewis_stock_watson_2018"
ADMITTED = "admitted"
STATUSES = (ADMITTED, "insufficient_evidence", "no_floor_lower_bound_positive")
PARAM_KEYS = ("extreme_vol_threshold", "confidence", "min_days", "min_rows", "ewc_bandwidth", "quantiles")
# Same domain as worker validateTradingConfig (alphaFramework.riskOverlay.extremeVolAdmission*).
MAX_MIN_DAYS, MAX_MIN_ROWS, MAX_EWC_BANDWIDTH = 10_000, 1_000_000, 2.0
MAX_EXTREME_VOL_THRESHOLD = 0.50  # worker: > highVolThreshold and <= 0.50


def params_from_policy(policy: dict | None) -> dict:
    """The gate's parameters from trading:config.alphaFramework. A missing key takes the KV
    default; a present value outside the Worker's domain raises (never a silent default), so
    calibration refuses to seal it and serving treats the gate as invalid."""
    from services.alpha_framework import normalize_alpha_policy, raw_risk_overlay
    overlay = normalize_alpha_policy(policy)["risk_overlay"]
    # normalize_alpha_policy keeps an out-of-domain stored threshold as stored (the overlay
    # classifies it at the default); the gate checks it against the Worker's domain.
    raw_overlay = raw_risk_overlay(policy)          # the Worker's riskOverlay ?? risk_overlay
    stored = raw_overlay.get("extremeVolThreshold")
    stored = raw_overlay.get("extreme_vol_threshold") if stored is None else stored    # the Worker's `??`
    if stored is not None and (isinstance(stored, bool) or not isinstance(stored, (int, float))
                               or not math.isfinite(stored)):
        raise ValueError("extreme_vol_admission_params_invalid")
    if not overlay["high_vol_threshold"] < overlay["extreme_vol_threshold"] <= MAX_EXTREME_VOL_THRESHOLD:
        raise ValueError("extreme_vol_admission_params_invalid")
    return _validate_params(dict(extreme_vol_threshold=overlay["extreme_vol_threshold"],
                                 confidence=overlay["extreme_vol_admission_confidence"],
                                 min_days=overlay["extreme_vol_admission_min_days"],
                                 min_rows=overlay["extreme_vol_admission_min_rows"],
                                 ewc_bandwidth=overlay["extreme_vol_admission_ewc_bandwidth"],
                                 quantiles=overlay["extreme_vol_admission_quantiles"]))


def policy_params_or_none(policy: dict | None) -> dict | None:
    """params_from_policy, or None when today's trading:config holds an invalid value."""
    try:
        return params_from_policy(policy)
    except ValueError:
        return None


def _validate_params(params: dict) -> dict:
    if not isinstance(params, dict) or set(params) != set(PARAM_KEYS):
        raise ValueError("extreme_vol_admission_params_invalid")
    threshold, confidence, bandwidth = params["extreme_vol_threshold"], params["confidence"], params["ewc_bandwidth"]
    ints = (params["min_days"], params["min_rows"])
    quantiles = params["quantiles"]
    if (not all(isinstance(v, float) and math.isfinite(v) for v in (threshold, confidence, bandwidth))
            or not threshold > 0 or not 0.5 < confidence < 1 or not 0 < bandwidth <= MAX_EWC_BANDWIDTH
            or not all(isinstance(v, int) and not isinstance(v, bool) for v in ints)
            or not 2 <= params["min_days"] <= MAX_MIN_DAYS or not 1 <= params["min_rows"] <= MAX_MIN_ROWS
            or not isinstance(quantiles, list) or not quantiles
            or not all(isinstance(q, float) and 0 <= q < 1 for q in quantiles)
            or quantiles != sorted(set(quantiles))):
        raise ValueError("extreme_vol_admission_params_invalid")
    return params


def row_volatility(dates, symbols, prices) -> np.ndarray:
    """Serving's overlay volatility for each (date, symbol), from canonical adj_close on or
    before the date (same definition as alpha_framework.build_risk_overlay).

    `prices` must have date, symbol, adj_close (the cohort's sealed capture; never falls back to
    raw close). A name without an adj_close on or before the date, or with any missing/invalid
    adj_close inside the 11-bar overlay-volatility window, is NaN and never enters the gate."""
    from services.alpha_framework import OVERLAY_VOL_REQUIRED_WINDOW, overlay_volatility
    if "adj_close" not in prices.columns:
        raise ValueError("extreme_vol_admission_adj_close_required")
    series: dict[str, tuple[list[str], list[float | None]]] = {}
    for date, symbol, adj_close in zip(prices["date"].to_list(), prices["symbol"].to_list(),
                                       prices["adj_close"].to_list()):
        valid = (adj_close is not None and not isinstance(adj_close, bool)
                 and math.isfinite(float(adj_close)) and float(adj_close) > 0)
        series.setdefault(str(symbol), ([], []))
        series[str(symbol)][0].append(str(date)[:10])
        series[str(symbol)][1].append(float(adj_close) if valid else None)
    for symbol, (ds, cs) in list(series.items()):
        order = sorted(range(len(ds)), key=ds.__getitem__)
        series[symbol] = ([ds[i] for i in order], [cs[i] for i in order])
    out = np.full(len(dates), np.nan)
    for i, (date, symbol) in enumerate(zip(dates, symbols)):
        found = series.get(str(symbol))
        if not found:
            continue
        end = bisect.bisect_right(found[0], str(date)[:10])
        if not end:
            continue
        # Match alpha_framework._extract_adj_closes_for_volatility: missing adj_close anywhere in
        # the required 11-bar window (vol_10d / vol_3d) yields NaN, never bridges across gaps.
        required = found[1][max(0, end - OVERLAY_VOL_REQUIRED_WINDOW):end]
        if any(v is None for v in required):
            continue
        window: list[float] = []
        for v in reversed(found[1][max(0, end - 21):end]):
            if v is None:
                break
            window.append(v)
        window.reverse()
        out[i] = overlay_volatility(window)[0]
    return out


def ewc_terms(n: int, bandwidth: float) -> int:
    """B, the number of cosine terms (and the t degrees of freedom), for n days: at least 1 and
    at most n - 1 (the cosine basis beyond n - 1 repeats)."""
    return max(1, min(n - 1, int(math.floor(bandwidth * n ** (2.0 / 3.0)))))


def ewc_mean_se(values, bandwidth: float) -> tuple[float, float | None, int | None]:
    """Mean, EWC standard error and its t degrees of freedom B of a daily series (LLSW 2018):
    Omega = mean over j = 1..B of (sqrt(2/n) * sum_t x_t cos(pi j (t - 1/2) / n))^2."""
    a = np.asarray(values, dtype=float)
    n = len(a)
    if n < 2:
        return (float(a.mean()) if n else math.nan), None, None
    terms = ewc_terms(n, bandwidth)
    c = a - a.mean()
    t = np.arange(1, n + 1, dtype=float)
    basis = np.cos(np.pi * np.outer(np.arange(1, terms + 1, dtype=float), t - 0.5) / n)
    lam = math.sqrt(2.0 / n) * (basis @ c)
    return float(a.mean()), math.sqrt(float(lam @ lam) / terms / n), terms


def _candidate(table, rows_by_day, ehat, floor, cost, bandwidth, tail) -> dict:
    from scipy.stats import t as student_t
    daily, count = [], 0
    for rows in rows_by_day:
        picked = rows[ehat[rows] >= floor]
        if len(picked):
            daily.append(float(table["excess"][picked].mean()) - cost)
            count += len(picked)
    mean, se, df = ewc_mean_se(daily, bandwidth)
    # Rounded: the gate is sealed bytes, and the last ulp of t.ppf may move with the scipy build.
    critical = None if se is None else round(float(student_t.ppf(1 - tail, df)), 10)
    lower = None if se is None else mean - critical * se
    return dict(ehat_floor=float(floor), days=len(daily), rows=count,
                mean_net_excess=None if not daily else mean, ewc_se=se, ewc_df=df, critical_value=critical,
                lower_bound=lower)


def fit_admission(*, table: dict, ehat, vol, params: dict, round_trip_cost: float, cohort: dict,
                  price_receipt: dict, serving_estimator: str) -> dict:
    """E* on the table's pool rows. `ehat` is the serving curve's E-hat of each row's OOF score
    and `vol` the overlay volatility, both aligned to the table's rows."""
    params = _validate_params(dict(params))
    if not (isinstance(round_trip_cost, float) and math.isfinite(round_trip_cost) and 0 < round_trip_cost < 1):
        raise ValueError("extreme_vol_admission_cost_invalid")
    ehat, vol = np.asarray(ehat, dtype=float), np.asarray(vol, dtype=float)
    if ehat.shape != table["score"].shape or vol.shape != table["score"].shape:
        raise ValueError("extreme_vol_admission_alignment_invalid")
    days = sorted(table["day_rows"])
    pool_rows = np.concatenate([table["day_rows"][d] for d in days]) if days else np.array([], dtype=int)
    extreme = np.zeros(len(vol), dtype=bool)
    extreme[pool_rows] = np.isfinite(vol[pool_rows]) & (vol[pool_rows] >= params["extreme_vol_threshold"])
    usable = extreme & np.isfinite(ehat)
    rows_by_day = [rows[usable[rows]] for rows in (table["day_rows"][d] for d in days)]
    rows_by_day = [rows for rows in rows_by_day if len(rows)]
    subset = dict(pool_rows=int(len(pool_rows)), rows_without_vol=int((~np.isfinite(vol[pool_rows])).sum()),
                  extreme_rows=int(extreme.sum()), extreme_rows_without_ehat=int((extreme & ~usable).sum()),
                  extreme_rows_used=int(usable.sum()), extreme_days=len(rows_by_day))
    # Only E-hat that clears the round trip can trade, so only those values are floors. "lower"
    # quantiles are E-hat values a row attains: distinct floors admit distinct subsets, and the
    # Bonferroni count is the number of subsets tested.
    values = ehat[usable]
    values = values[values > round_trip_cost]
    subset["extreme_rows_above_cost"] = int(len(values))
    floors = (sorted(set(float(v) for v in np.quantile(values, params["quantiles"], method="lower")))
              if len(values) else [])
    tail = (1 - params["confidence"]) / max(1, len(floors))
    candidates = [_candidate(table, rows_by_day, ehat, f, round_trip_cost, params["ewc_bandwidth"], tail) for f in floors]
    for item in candidates:
        item["sample_sufficient"] = item["days"] >= params["min_days"] and item["rows"] >= params["min_rows"]
        item["passed"] = bool(item["sample_sufficient"] and item["lower_bound"] is not None and item["lower_bound"] > 0)
    passed = [item for item in candidates if item["passed"]]
    if passed:
        status, floor = ADMITTED, passed[0]["ehat_floor"]
    elif not any(item["sample_sufficient"] for item in candidates):
        status, floor = "insufficient_evidence", None
    else:
        status, floor = "no_floor_lower_bound_positive", None
    body = dict(schema_version=SCHEMA, status=status, ehat_floor=floor, params=params,
                round_trip_cost=round_trip_cost, serving_estimator=serving_estimator, ehat_source=EHAT_SOURCE,
                target=TARGET, inference=INFERENCE, vol_definition=VOL_DEFINITION, horizon_sessions=int(table["horizon"]),
                cohort=dict(cohort), price_receipt=dict(price_receipt), subset=subset,
                bonferroni_candidates=len(floors), one_sided_tail=float(tail), candidates=candidates)
    payload = dict(body, checksum=checksum(body))
    return validate_admission(payload)


def validate_admission(payload: dict) -> dict:
    if not isinstance(payload, dict) or payload.get("schema_version") != SCHEMA:
        raise ValueError("extreme_vol_admission_schema_invalid")
    body = {k: v for k, v in payload.items() if k != "checksum"}
    canonical_json(body)  # finite numbers only
    if payload.get("checksum") != checksum(body):
        raise ValueError("extreme_vol_admission_checksum_invalid")
    _validate_params(payload.get("params"))
    # The checksum seals bytes, not shape: every field serving_view reads is checked here, so a
    # gate this code cannot read is invalid (extreme-vol names skipped), never an exception
    # raised out of attach_ensemble_v2 that stops the whole day.
    if payload.get("status") not in STATUSES:
        raise ValueError("extreme_vol_admission_status_invalid")
    cost = payload.get("round_trip_cost")
    if not (isinstance(cost, float) and math.isfinite(cost) and 0 < cost < 1):
        raise ValueError("extreme_vol_admission_cost_invalid")
    floor = payload.get("ehat_floor")
    if payload.get("status") == ADMITTED:
        if not (isinstance(floor, float) and math.isfinite(floor)):
            raise ValueError("extreme_vol_admission_floor_invalid")
    elif floor is not None:
        raise ValueError("extreme_vol_admission_floor_invalid")
    if payload.get("vol_definition") != VOL_DEFINITION:
        raise ValueError("extreme_vol_admission_vol_definition_invalid")
    cohort = payload.get("cohort")
    if not isinstance(cohort, dict) or not all(isinstance(cohort.get(k), str) and len(cohort[k]) == 10
               for k in ("prediction_date_min", "prediction_date_max", "label_known_date_max")):
        raise ValueError("extreme_vol_admission_cohort_invalid")
    return payload


def serving_view(calibration: dict, *, round_trip_cost: float, signal_date: str | None) -> dict:
    """What the overlay reads: E* (or why there is none) and the identity it came from.

    The serving table's checksum covers the gate; a gate built at another round trip is
    invalid because E* was measured net of that cost."""
    gate = calibration.get("extreme_vol_admission")
    # Compact: it rides on every R33 prediction (the overlay reads it), so only what decide needs.
    view = dict(schema_version=VIEW_SCHEMA, calibration_checksum=calibration.get("payload_checksum"),
                ehat_floor=None, params_checksum=None, label_known_date_max=None, gate_checksum=None,
                signal_date=signal_date)
    if gate is None:
        return dict(view, status="invalid", reason="gate_missing")
    try:
        validate_admission(gate)
    except ValueError as exc:
        return dict(view, status="invalid", reason=str(exc))
    view.update(params_checksum=checksum(gate["params"]), gate_checksum=gate["checksum"],
                label_known_date_max=gate["cohort"]["label_known_date_max"])
    if gate["round_trip_cost"] != round_trip_cost:
        return dict(view, status="invalid", reason="round_trip_cost_changed")
    if gate["status"] != ADMITTED:
        return dict(view, status="invalid", reason=gate["status"])
    return dict(view, status="valid", reason=None, ehat_floor=gate["ehat_floor"])


def gate_block(view, *, policy_params: dict | None) -> str | None:
    """Why this gate admits no name under today's parameters (None when E-hat decides).

    policy_params None means today's trading:config holds an invalid parameter. The pipeline
    summary reports the same verdict, so a gate never shows valid while decide blocks it."""
    if not isinstance(view, dict) or view.get("schema_version") != VIEW_SCHEMA:
        return "blocked_gate_missing"
    if view.get("status") != "valid":
        return "blocked_gate_invalid:" + str(view.get("reason"))
    if policy_params is None:
        return "blocked_gate_invalid:params_invalid"
    if view.get("params_checksum") != checksum(policy_params):
        return "blocked_gate_invalid:params_changed"
    if not str(view.get("label_known_date_max") or "9999") < str(view.get("signal_date") or "")[:10]:
        return "blocked_gate_invalid:labels_not_before_signal"
    floor = view.get("ehat_floor")
    if isinstance(floor, bool) or not isinstance(floor, float) or not math.isfinite(floor):
        return "blocked_gate_invalid:floor_invalid"
    return None


def decide(view, *, ehat, policy_params: dict | None) -> dict:
    """Admission of one extreme-vol name: admitted only with a valid gate whose labels all
    precede the name's signal date, today's parameters, and E-hat >= E*."""
    finite = (isinstance(ehat, (int, float)) and not isinstance(ehat, bool) and math.isfinite(ehat))
    record = dict(status=None, ehat=float(ehat) if finite else None, ehat_floor=None, gate_checksum=None)
    if isinstance(view, dict) and view.get("schema_version") == VIEW_SCHEMA:
        record["gate_checksum"] = view.get("gate_checksum")
    blocked = gate_block(view, policy_params=policy_params)
    if blocked is not None:
        return dict(record, status=blocked)
    record["ehat_floor"] = view["ehat_floor"]
    if record["ehat"] is None:
        return dict(record, status="blocked_ehat_missing")
    return dict(record, status="admitted" if record["ehat"] >= record["ehat_floor"] else "blocked_below_floor")


def cutover_preflight(calibration: dict, *, policy: dict | None, round_trip_cost: float) -> dict:
    """What serving will make of this table's gate under today's trading:config (printed by the
    cutover switch; it never blocks the switch, the gate fails closed on its own)."""
    view = serving_view(calibration, round_trip_cost=round_trip_cost, signal_date=None)
    gate = calibration.get("extreme_vol_admission") or {}
    params = policy_params_or_none(policy)
    return dict(status=view["status"], reason=view["reason"], gate_status=gate.get("status"),
                ehat_floor=gate.get("ehat_floor"), extreme_days=(gate.get("subset") or {}).get("extreme_days"),
                params_valid=params is not None,
                params_match=params is not None and view["params_checksum"] == checksum(params),
                round_trip_cost_match=gate.get("round_trip_cost") == round_trip_cost)
