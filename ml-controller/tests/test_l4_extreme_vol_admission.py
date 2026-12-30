"""Plan A: the extreme-vol skip is lifted only by the E* evidence floor, never by confidence."""
import json
import math
import numpy as np
import polars as pl
import pytest
from scipy.stats import t as student_t

from services import l4_extreme_vol_admission as gate
from services.alpha_framework import build_alpha_context, build_liquidity_pool, normalize_alpha_policy, overlay_volatility

COST = 0.005
COHORT = dict(prediction_date_min="2026-06-01", prediction_date_max="2026-08-31", label_known_date_max="2026-09-07")
RECEIPT = {"price_capture_manifest": "p/manifest.json", "manifest_sha256": "0" * 64,
           "adj_close_sha256": "a" * 64, "price_basis": "adj_close", "rows": 1, "start": "2026-04-01"}


def _params(**over):
    return {**gate.params_from_policy({}), **over}


def _table(days=40, per_day=10, low_excess=-0.03, high_excess=0.03, seed=3, high_ehat=0.01):
    """Every row extreme-vol; E-hat 0.0 (below COST, never a floor) for the first half of each
    day, high_ehat (a scalar or one value per row of the second half) for the rest."""
    rng = np.random.default_rng(seed)
    n = days * per_day
    excess = np.empty(n)
    ehat = np.empty(n)
    day_rows = {}
    for d in range(days):
        rows = np.arange(d * per_day, (d + 1) * per_day)
        day_rows[f"2026-07-{d + 1:02d}" if d < 31 else f"2026-08-{d - 30:02d}"] = rows
        half = per_day // 2
        ehat[rows[:half]], ehat[rows[half:]] = 0.0, high_ehat
        excess[rows[:half]] = low_excess + rng.normal(0, 0.002, half)
        excess[rows[half:]] = high_excess + rng.normal(0, 0.002, per_day - half)
    table = dict(score=np.zeros(n), excess=excess, weight=np.ones(n) / per_day, day_rows=day_rows, horizon=5,
                 calendar_index={d: i for i, d in enumerate(sorted(day_rows))})
    return table, ehat, np.full(n, 0.10)


def _fit(table, ehat, vol, **params):
    return gate.fit_admission(table=table, ehat=ehat, vol=vol, params=_params(**params), round_trip_cost=COST,
                              cohort=COHORT, price_receipt=RECEIPT, serving_estimator="r33-purged-cv-hinge-v1")


def _calibration(admission=None):
    body = {"payload_checksum": "c" * 64}
    if admission is not None:
        body["extreme_vol_admission"] = admission
    return body


def _view(admission, *, signal_date="2026-12-07", cost=COST):
    return gate.serving_view(_calibration(admission), round_trip_cost=cost, signal_date=signal_date)


# ---------- numerics ----------

def test_ewc_matches_the_cosine_formula():
    # n = 4, B = 1: lambda_1 = sqrt(2/4) * sum_t (x_t - 2.5) cos(pi (t - 1/2) / 4)
    x = [1.0, 2.0, 3.0, 4.0]
    lam = math.sqrt(0.5) * sum((v - 2.5) * math.cos(math.pi * (t - 0.5) / 4) for t, v in enumerate(x, 1))
    mean, se, df = gate.ewc_mean_se(x, bandwidth=0.4)
    assert mean == 2.5 and df == 1 and se == pytest.approx(math.sqrt(lam * lam / 4))
    # B = floor(0.4 n^(2/3)), at least 1, at most n - 1 (LLSW 2018 rule).
    assert [gate.ewc_terms(n, 0.4) for n in (2, 8, 60, 120, 250)] == [1, 1, 6, 9, 15]
    assert gate.ewc_terms(5, 2.0) == 4
    # Hand-rolled Omega = (1/B) sum_j lambda_j^2 on a longer series.
    rng = np.random.default_rng(1)
    y = rng.normal(size=50)
    terms = gate.ewc_terms(50, 0.4)
    lams = [math.sqrt(2 / 50) * sum((v - y.mean()) * math.cos(math.pi * j * (t - 0.5) / 50) for t, v in enumerate(y, 1))
            for j in range(1, terms + 1)]
    assert gate.ewc_mean_se(y, 0.4)[1] == pytest.approx(math.sqrt(sum(l * l for l in lams) / terms / 50))
    assert gate.ewc_mean_se([0.3], 0.4)[1:] == (None, None)


def test_floor_is_the_lowest_candidate_whose_bonferroni_lower_bound_is_positive():
    table, ehat, vol = _table(high_ehat=(0.01, 0.01, 0.02, 0.02, 0.02))
    payload = _fit(table, ehat, vol)
    # Floors are quantiles 0 / 0.5 / 0.75 / 0.9 of the E-hat above COST only, {0.01 x80, 0.02 x120}:
    # 0.01, 0.02, 0.02, 0.02, so two floors. The 200 rows at E-hat 0.0 (below COST) are no floor.
    assert [c["ehat_floor"] for c in payload["candidates"]] == [0.01, 0.02]
    assert payload["bonferroni_candidates"] == 2 and payload["subset"]["extreme_rows_above_cost"] == 200
    assert payload["one_sided_tail"] == pytest.approx(0.05 / 2)
    high, top = payload["candidates"]
    # Floor 0.01 admits the high half: daily net excess = mean(high excess) - cost.
    daily = [float(table["excess"][r[5:]].mean()) - COST for r in table["day_rows"].values()]
    mean, se, df = gate.ewc_mean_se(daily, 0.4)
    assert df == 4                          # floor(0.4 * 40^(2/3))
    critical = student_t.ppf(1 - 0.05 / 2, df)  # one-sided t with B df (EWC), Bonferroni over 2
    assert high["rows"] == 200 and high["days"] == 40 and high["mean_net_excess"] == pytest.approx(mean)
    assert high["critical_value"] == pytest.approx(critical) and high["ewc_df"] == df
    assert high["ewc_se"] == pytest.approx(se) and high["lower_bound"] == pytest.approx(mean - critical * se)
    assert top["rows"] == 120 and top["days"] == 40
    assert payload["inference"] == gate.INFERENCE and payload["schema_version"] == gate.SCHEMA
    assert high["passed"] and payload["status"] == gate.ADMITTED and payload["ehat_floor"] == 0.01
    assert payload["subset"]["extreme_rows_used"] == 400 and payload["cohort"] == COHORT
    assert gate.validate_admission(json.loads(json.dumps(payload))) == payload


def test_a_flat_hinge_segment_below_cost_never_becomes_the_only_floor():
    # The v2 defect on the served cohort: 92-97% of extreme rows sat on the hinge's flat part
    # (one E-hat, the intercept, below the round trip), so every row quantile was that value and
    # the only candidate was "admit every extreme name", measured on rows the optimizer never buys.
    table, ehat, vol = _table(per_day=20)
    intercept = -0.00114
    for d, rows in enumerate(table["day_rows"].values()):
        ehat[rows[:19]] = intercept                       # 95% on the flat part
        ehat[rows[19]] = 0.008 if d % 2 else 0.012        # above COST, two distinct values
    payload = _fit(table, ehat, vol, min_rows=20)
    floors = [c["ehat_floor"] for c in payload["candidates"]]
    # Floors are E-hat values a row attains (lower quantiles), so distinct floors admit distinct subsets.
    assert floors == [0.008, 0.012] and payload["bonferroni_candidates"] == 2
    assert payload["subset"]["extreme_rows_above_cost"] == 40
    assert [(c["rows"], c["days"]) for c in payload["candidates"]] == [(40, 40), (20, 20)]
    assert payload["status"] == gate.ADMITTED and payload["ehat_floor"] == 0.008
    # v2's candidate set on the same rows: row quantiles of every extreme E-hat, all the intercept.
    assert set(np.quantile(ehat, _params()["quantiles"]).tolist()) == {intercept}


def test_no_extreme_row_above_cost_has_no_candidate_and_no_floor():
    table, ehat, vol = _table(high_ehat=COST)   # E-hat equal to the round trip does not clear it
    payload = _fit(table, ehat, vol)
    assert payload["candidates"] == [] and payload["bonferroni_candidates"] == 0
    assert payload["subset"]["extreme_rows_above_cost"] == 0 and payload["subset"]["extreme_rows_used"] == 400
    assert payload["status"] == "insufficient_evidence" and payload["ehat_floor"] is None
    assert gate.decide(_view(payload), ehat=0.5, policy_params=_params())["status"] == \
        "blocked_gate_invalid:insufficient_evidence"


def test_non_extreme_rows_never_enter_the_gate():
    table, ehat, vol = _table()
    vol[::2] = 0.01                       # below the 0.07 threshold
    vol[1] = np.nan                       # no close history
    payload = _fit(table, ehat, vol)
    assert payload["subset"]["extreme_rows"] == 199 and payload["subset"]["rows_without_vol"] == 1


def test_threshold_is_inclusive_and_only_extreme_rows_count():
    # vol == threshold is extreme (serving: vol >= extreme_vol_threshold); just below is not.
    table, ehat, vol = _table()
    vol[:] = 0.07
    vol[::2] = np.nextafter(0.07, 0)
    payload = _fit(table, ehat, vol)
    assert payload["subset"]["extreme_rows"] == 200
    # The low-E-hat rows are made non-extreme: the one floor admits only high-E-hat rows and passes.
    table, ehat, vol = _table()
    vol[ehat == 0.0] = 0.01
    payload = _fit(table, ehat, vol)
    assert payload["subset"]["extreme_rows"] == 200
    assert [(c["ehat_floor"], c["rows"]) for c in payload["candidates"]] == [(0.01, 200)]
    assert payload["status"] == gate.ADMITTED and payload["ehat_floor"] == 0.01


def test_rows_outside_the_pool_never_enter_the_gate():
    # Rows in the table's arrays but in no day's pool (day_rows) must not be extreme rows.
    table, ehat, vol = _table()
    table["day_rows"] = {d: rows[2:] for d, rows in table["day_rows"].items()}
    payload = _fit(table, ehat, vol)
    assert payload["subset"]["pool_rows"] == 320 and payload["subset"]["extreme_rows"] == 320
    assert payload["candidates"][0]["rows"] == 200     # the five high-E-hat rows of each day


# ---------- fail closed ----------

def test_insufficient_sample_has_no_floor_and_skips_every_extreme_name():
    table, ehat, vol = _table(days=10)
    payload = _fit(table, ehat, vol)  # min_days 20 by default
    assert payload["status"] == "insufficient_evidence" and payload["ehat_floor"] is None
    view = _view(payload)
    assert view["status"] == "invalid" and view["ehat_floor"] is None
    record = gate.decide(view, ehat=0.5, policy_params=_params())
    assert record["status"] == "blocked_gate_invalid:insufficient_evidence"


def test_evidence_against_every_floor_has_no_floor():
    table, ehat, vol = _table(high_excess=-0.01)
    payload = _fit(table, ehat, vol)
    assert payload["status"] == "no_floor_lower_bound_positive" and payload["ehat_floor"] is None


def test_a_positive_mean_is_not_evidence_without_a_positive_lower_bound():
    # Mean net excess just above zero, day noise far larger: no floor (a mean test would admit).
    table, ehat, vol = _table(high_excess=COST - 0.003, seed=5)   # the day noise below adds about +0.005
    rng = np.random.default_rng(6)
    for rows in table["day_rows"].values():
        table["excess"][rows[5:]] += rng.normal(0, 0.03)
    payload = _fit(table, ehat, vol)
    high = payload["candidates"][0]
    assert high["mean_net_excess"] > 0 and high["lower_bound"] < 0 and not high["passed"]
    assert payload["status"] == "no_floor_lower_bound_positive" and payload["ehat_floor"] is None


def test_min_rows_alone_can_reject_a_floor():
    # The one floor (0.01) has 200 rows on 40 days: min_rows 201 rejects it although its bound is positive.
    table, ehat, vol = _table()
    payload = _fit(table, ehat, vol, min_rows=201)
    high = payload["candidates"][0]
    assert high["lower_bound"] > 0 and high["sample_sufficient"] is False and not high["passed"]
    # It is the only floor, so no candidate has the sample: insufficient evidence, no E*.
    assert payload["status"] == "insufficient_evidence" and payload["ehat_floor"] is None


def test_missing_stale_or_late_gates_are_invalid():
    table, ehat, vol = _table()
    payload = _fit(table, ehat, vol)
    assert gate.decide(None, ehat=0.05, policy_params=_params())["status"] == "blocked_gate_missing"
    assert _view(None)["reason"] == "gate_missing"
    assert _view(payload, cost=0.006)["reason"] == "round_trip_cost_changed"
    tampered = dict(payload, ehat_floor=-1.0)
    assert _view(tampered)["reason"] == "extreme_vol_admission_checksum_invalid"
    view = _view(payload)
    assert gate.decide(view, ehat=0.05, policy_params=_params(min_days=30))["status"] == \
        "blocked_gate_invalid:params_changed"
    assert gate.decide(view, ehat=0.05, policy_params=_params(extreme_vol_threshold=0.08))["status"] == \
        "blocked_gate_invalid:params_changed"
    # Every OOF label must be known before the signal date (no look-ahead into serving).
    late = _view(payload, signal_date="2026-09-07")
    assert gate.decide(late, ehat=0.05, policy_params=_params())["status"] == \
        "blocked_gate_invalid:labels_not_before_signal"
    assert gate.decide(_view(payload, signal_date=None), ehat=0.05, policy_params=_params())["status"] == \
        "blocked_gate_invalid:labels_not_before_signal"
    assert gate.decide(view, ehat=None, policy_params=_params())["status"] == "blocked_ehat_missing"
    # A bool is not an E-hat (True >= 0.01 would otherwise admit).
    assert gate.decide(view, ehat=True, policy_params=_params())["status"] == "blocked_ehat_missing"
    for floor in (None, 1, True, "0.01", math.inf):
        assert gate.decide(dict(view, ehat_floor=floor), ehat=0.05, policy_params=_params())["status"] == \
            "blocked_gate_invalid:floor_invalid"
    assert gate.decide(dict(view, schema_version="x"), ehat=0.05, policy_params=_params())["status"] == \
        "blocked_gate_missing"



def test_a_sealed_gate_of_the_wrong_shape_is_invalid_not_an_exception():
    # A checksum-valid gate missing a field serving reads (or of the wrong type) must block only
    # the extreme-vol names; an exception here would leave attach_ensemble_v2 and stop the day.
    from services.r33_isotonic_calibration import checksum
    table, ehat, vol = _table()
    body = {k: v for k, v in _fit(table, ehat, vol).items() if k != "checksum"}
    changes = (dict(round_trip_cost=None), dict(round_trip_cost=0.0), dict(round_trip_cost="0.005"),
               dict(status=None, ehat_floor=None), dict(status="admitted_v2"), dict(cohort=["2026-09-07"]),
               dict(cohort=None))
    for change in changes:
        broken = {k: v for k, v in {**body, **change}.items() if v is not None or k == "ehat_floor"}
        view = _view(dict(broken, checksum=checksum(broken)))
        assert view["status"] == "invalid" and view["ehat_floor"] is None, change
        assert gate.decide(view, ehat=0.5, policy_params=_params())["status"].startswith("blocked_gate_invalid:"), change
        preflight = gate.cutover_preflight(_calibration(dict(broken, checksum=checksum(broken))), policy={},
                                           round_trip_cost=COST)
        assert preflight["status"] == "invalid", change

# ---------- serving: the overlay reads E*, never confidence ----------

def _extreme_payload():
    closes = [100.0]
    for i in range(30):
        closes.append(closes[-1] * (1.12 if i % 2 else 0.9))
    return {"symbol": "3265", "prices": [{"date": f"2026-11-{i + 1:02d}", "close": c, "adj_close": c, "volume": 3_000_000}
                                         for i, c in enumerate(closes)], "indicators": [{}], "chips": []}


def _pool(*payloads):
    """The day's liquidity pool (the relative ban): a lone name is its own median, so admitted."""
    return build_liquidity_pool(list(payloads))


def _ml(view, ehat, confidence):
    return {"signal": "BUY", "confidence": confidence, "forecast_pct": ehat,
            "r33_expected_excess": ehat, "extreme_vol_admission": view}


@pytest.mark.parametrize("confidence", [0.0, 0.99])
def test_skip_does_not_depend_on_confidence(confidence):
    table, ehat, vol = _table()
    view = _view(_fit(table, ehat, vol))
    rec = {"chip_score": 10.0, "tech_score": 10.0, "current_price": 0.0}
    payload = _extreme_payload()
    pool = _pool(payload)
    below = build_alpha_context(rec, _ml(view, 0.009, confidence), payload, "bull", liquidity_pool=pool)
    above = build_alpha_context(rec, _ml(view, 0.01, confidence), payload, "bull", liquidity_pool=pool)
    no_gate = build_alpha_context(rec, _ml(None, 0.5, confidence), payload, "bull", liquidity_pool=pool)
    for ctx in (below, above, no_gate):
        assert ctx.risk_overlay.volatility_level == "extreme" and ctx.risk_overlay.liquidity_level == "normal"
    assert below.risk_overlay.skip is True
    assert below.risk_overlay.extreme_vol_admission["status"] == "blocked_below_floor"
    assert above.risk_overlay.skip is False
    record = above.risk_overlay.to_dict()["extreme_vol_admission"]
    assert record["status"] == "admitted" and record["ehat"] == 0.01 and record["ehat_floor"] == 0.01
    assert record["gate_checksum"] == view["gate_checksum"]
    assert no_gate.risk_overlay.skip is True


def test_low_liquidity_still_skips_and_normal_vol_has_no_admission_record():
    table, ehat, vol = _table()
    view = _view(_fit(table, ehat, vol))
    thin = _extreme_payload()
    for row in thin["prices"]:
        row["volume"] = 1_000
    # Below the median of a pool with one liquid peer: admitted by the gate, banned for liquidity.
    ctx = build_alpha_context({"current_price": 0.0}, _ml(view, 0.5, 0.0), thin, "bull",
                              liquidity_pool=_pool(thin, _extreme_payload()))
    assert ctx.risk_overlay.extreme_vol_admission["status"] == "admitted" and ctx.risk_overlay.skip is True
    assert ctx.risk_overlay.liquidity_gate["reason"] == "lots20_below_pool_median_ratio"
    calm = {"symbol": "2330", "prices": [{"date": f"2026-11-{i + 1:02d}", "close": 100.0 + i * 0.1,
                                          "adj_close": 100.0 + i * 0.1, "volume": 3_000_000}
                                         for i in range(30)], "indicators": [{}]}
    ctx = build_alpha_context({"current_price": 0.0}, _ml(None, None, 0.0), calm, "bull", liquidity_pool=_pool(calm))
    assert ctx.risk_overlay.skip is False and ctx.risk_overlay.extreme_vol_admission is None


def test_policy_parameters_are_read_from_trading_config():
    params = gate.params_from_policy({"riskOverlay": {
        "extremeVolThreshold": 0.08, "extremeVolAdmissionConfidence": 0.9, "extremeVolAdmissionMinDays": 30,
        "extremeVolAdmissionMinRows": 90, "extremeVolAdmissionEwcBandwidth": 0.3,
        "extremeVolAdmissionQuantiles": [0, 0.8]}})
    assert params == dict(extreme_vol_threshold=0.08, confidence=0.9, min_days=30, min_rows=90, ewc_bandwidth=0.3,
                          quantiles=[0.0, 0.8])
    assert gate.params_from_policy({}) == dict(extreme_vol_threshold=0.07, confidence=0.95, min_days=20,
                                               min_rows=60, ewc_bandwidth=0.4, quantiles=[0.0, 0.5, 0.75, 0.9])
    # A null is absent (the Worker's ??): the default.
    assert gate.params_from_policy({"riskOverlay": {"extremeVolAdmissionMinDays": None}}) == gate.params_from_policy({})
    assert "extreme_vol_skip_confidence_min" not in normalize_alpha_policy({})["risk_overlay"]


CAMEL_SNAKE = [("extremeVolThreshold", "extreme_vol_threshold", 0.08, "extreme_vol_threshold"),
               ("extremeVolAdmissionConfidence", "extreme_vol_admission_confidence", 0.9, "confidence"),
               ("extremeVolAdmissionMinDays", "extreme_vol_admission_min_days", 30, "min_days"),
               ("extremeVolAdmissionMinRows", "extreme_vol_admission_min_rows", 90, "min_rows"),
               ("extremeVolAdmissionEwcBandwidth", "extreme_vol_admission_ewc_bandwidth", 0.3, "ewc_bandwidth"),
               ("extremeVolAdmissionQuantiles", "extreme_vol_admission_quantiles", [0, 0.8], "quantiles")]


@pytest.mark.parametrize("camel,snake,value,key", CAMEL_SNAKE)
def test_a_null_camel_value_falls_through_to_snake_like_the_worker(camel, snake, value, key):
    # worker mergeAlphaFrameworkConfig: rawOverlay.camel ?? rawOverlay.snake ?? default.
    expected = [float(v) for v in value] if isinstance(value, list) else value
    assert gate.params_from_policy({"riskOverlay": {camel: None, snake: value}})[key] == expected
    assert gate.params_from_policy({"riskOverlay": {snake: value}})[key] == expected
    other = [0, 0.9] if isinstance(value, list) else (0.09 if key == "extreme_vol_threshold" else
                                                      0.8 if key == "confidence" else 0.2 if key == "ewc_bandwidth" else 40)
    assert gate.params_from_policy({"riskOverlay": {camel: other, snake: value}})[key] == (
        [float(v) for v in other] if isinstance(other, list) else other)          # camel wins when it holds a value
    default = gate.params_from_policy({})[key]
    assert gate.params_from_policy({"riskOverlay": {camel: None, snake: None}})[key] == default
    if key == "extreme_vol_threshold":
        assert normalize_alpha_policy({"riskOverlay": {camel: None, snake: value}})["risk_overlay"][
            "extreme_vol_threshold"] == value
    # An invalid value behind a null camel is still rejected, never defaulted.
    bad = {"riskOverlay": {camel: None, snake: "invalid"}}
    with pytest.raises(ValueError, match="extreme_vol_admission_params_invalid"):
        gate.params_from_policy(bad)
    assert gate.policy_params_or_none(bad) is None



@pytest.mark.parametrize("bad", [True, "0.2", 0.9, 0.6, math.nan, math.inf, 0, -0.1])
def test_an_out_of_domain_threshold_classifies_at_the_default_and_the_gate_is_invalid(bad):
    # Never a coerced True->1.0 / "0.2" / 0.9 classification threshold (that would stop every
    # extreme-vol skip): the overlay classifies at the 0.07 default, the gate rejects the value.
    from services.alpha_framework import stored_extreme_vol_threshold
    for overlay in ({"extremeVolThreshold": bad}, {"extremeVolThreshold": None, "extreme_vol_threshold": bad}):
        policy = {"riskOverlay": overlay}
        normalized = normalize_alpha_policy(policy)
        assert stored_extreme_vol_threshold(normalized["risk_overlay"]["extreme_vol_threshold"]) == 0.07
        assert gate.policy_params_or_none(policy) is None
        # backtest_engine hands the gate an already-normalized policy: still rejected, never 0.07.
        assert gate.policy_params_or_none(normalized) is None
        assert gate.policy_params_or_none(normalize_alpha_policy(normalized)) is None
    assert normalize_alpha_policy({"riskOverlay": {"extremeVolThreshold": 0.5}})["risk_overlay"][
        "extreme_vol_threshold"] == 0.5
    assert gate.params_from_policy(normalize_alpha_policy({"riskOverlay": {"extremeVolThreshold": 0.09}}))[
        "extreme_vol_threshold"] == 0.09

INVALID_OVERLAYS = [
    {"extremeVolAdmissionConfidence": 1.0}, {"extremeVolAdmissionConfidence": 0.5},
    {"extremeVolAdmissionConfidence": "0.95"}, {"extremeVolAdmissionConfidence": True},
    {"extremeVolAdmissionMinDays": 2.5}, {"extremeVolAdmissionMinDays": 1}, {"extremeVolAdmissionMinDays": 10001},
    {"extremeVolAdmissionMinRows": 0}, {"extremeVolAdmissionMinRows": 1_000_001}, {"extremeVolAdmissionMinRows": "60"},
    {"extremeVolAdmissionEwcBandwidth": 0}, {"extremeVolAdmissionEwcBandwidth": 2.5},
    {"extremeVolAdmissionEwcBandwidth": True}, {"extremeVolAdmissionQuantiles": [0.5, 0.5]},
    {"extremeVolAdmissionQuantiles": [0.9, 0.5]}, {"extremeVolAdmissionQuantiles": []},
    {"extremeVolAdmissionQuantiles": [0, 1]}, {"extremeVolAdmissionQuantiles": "0,0.5"},
    {"extremeVolThreshold": "x"}, {"extremeVolThreshold": True}, {"extremeVolThreshold": 0.6},
    {"extremeVolThreshold": 0.03}, {"extreme_vol_threshold": "x"},  # 0.03: not above highVolThreshold 0.035
]


@pytest.mark.parametrize("overlay", INVALID_OVERLAYS)
def test_an_invalid_kv_value_is_rejected_not_defaulted(overlay):
    # Same domain as worker validateTradingConfig: never a silent default, so calibration refuses
    # to seal it and serving skips every extreme-vol name.
    policy = {"riskOverlay": overlay}
    with pytest.raises(ValueError, match="extreme_vol_admission_params_invalid"):
        gate.params_from_policy(policy)
    assert gate.policy_params_or_none(policy) is None
    table, ehat, vol = _table()
    payload = _fit(table, ehat, vol)
    view = _view(payload)
    assert gate.decide(view, ehat=0.5, policy_params=None)["status"] == "blocked_gate_invalid:params_invalid"
    ctx = build_alpha_context({"current_price": 0.0}, _ml(view, 0.5, 0.0), _extreme_payload(), "bull",
                              policy=policy)
    # Unconditional: an out-of-domain threshold must never make the name non-extreme (fail open).
    assert ctx.risk_overlay.volatility_level == "extreme"
    assert ctx.risk_overlay.skip is True
    assert ctx.risk_overlay.extreme_vol_admission["status"] == "blocked_gate_invalid:params_invalid"
    preflight = gate.cutover_preflight(_calibration(payload), policy=policy, round_trip_cost=COST)
    assert preflight["params_valid"] is False and preflight["params_match"] is False


def test_row_volatility_matches_the_overlay_definition():
    closes = [100.0, 104.0, 99.0, 108.0, 101.0, 111.0, 103.0, 99.0, 115.0, 102.0, 118.0, 120.0, 90.0]
    dates = [f"2026-10-{i + 1:02d}" for i in range(len(closes))]
    prices = pl.DataFrame({"date": dates, "symbol": ["6290"] * len(closes), "adj_close": closes})
    vol = gate.row_volatility(["2026-10-12", "2026-10-13", "2026-10-31", "2026-09-01"], ["6290", "6290", "6290", "6290"],
                              prices)
    assert vol[0] == overlay_volatility(closes[:12])[0] and vol[1] == overlay_volatility(closes)[0]
    assert vol[2] == vol[1]               # last adj_close on or before the date
    assert math.isnan(vol[3])             # nothing on or before the date


def test_row_volatility_requires_adj_close_and_handles_missing_window_values():
    raw_only = pl.DataFrame({"date": ["2026-10-01", "2026-10-02", "2026-10-03"],
                             "symbol": ["2330", "2330", "2330"], "close": [100.0, 101.0, 102.0]})
    with pytest.raises(ValueError, match="extreme_vol_admission_adj_close_required"):
        gate.row_volatility(["2026-10-03"], ["2330"], raw_only)
    # Missing adj_close inside the 11-bar window yields NaN (never bridges across missing bar or falls back to close).
    adj = [100.0 + i * 0.5 for i in range(15)]
    adj_with_gap = list(adj)
    adj_with_gap[10] = None
    dates = [f"2026-10-{i + 1:02d}" for i in range(15)]
    prices = pl.DataFrame({"date": dates, "symbol": ["2330"] * 15, "close": [100.0] * 15, "adj_close": adj_with_gap})
    vol = gate.row_volatility(["2026-10-10", "2026-10-15"], ["2330", "2330"], prices)
    assert vol[0] == overlay_volatility(adj[:10])[0]
    assert math.isnan(vol[1])             # 2026-10-11 (index 10) is None inside last 11 bars of 2026-10-15
    # Ex-div jump in raw close is ignored when adj_close is steady.
    raw_drop = [100.0] * 12 + [75.0, 75.5, 76.0]
    ex_div = pl.DataFrame({"date": dates, "symbol": ["2330"] * 15, "close": raw_drop, "adj_close": adj})
    vol_ex = gate.row_volatility(["2026-10-15"], ["2330"], ex_div)
    assert vol_ex[0] == overlay_volatility(adj)[0] and vol_ex[0] < 0.01


# ---------- serving table and ensemble wiring ----------

def _crossfit_fixtures():
    import importlib.util
    from pathlib import Path
    spec = importlib.util.spec_from_file_location("_crossfit_fixtures", Path(__file__).with_name("test_r33_crossfit_serving.py"))
    fixtures = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixtures)  # ml-service's `tests` package can shadow ours on the CI path
    oof = fixtures._oof()
    rows = []
    for j, symbol in enumerate(fixtures.SYMBOLS):
        close = 100.0
        for i, day in enumerate(["2026-05-%02d" % d for d in range(1, 29)] + fixtures.DATES):
            close *= (1.1 if i % 2 else 0.92) if j % 3 == 0 else 1.001
            rows.append((day, symbol, close))
    prices = pl.DataFrame(rows, schema=["date", "symbol", "adj_close"], orient="row")
    return fixtures, oof, fixtures._source(oof), prices


def test_cutover_rebuild_reproduces_the_gate_from_its_recorded_inputs(monkeypatch):
    # rebuild_and_check(admission_of=table) must rebuild the gate (else the byte compare at the
    # cutover passes only for gate-less tables) and refuse a price capture other than the one sealed.
    from services import r33_crossfit_serving as serving
    fixtures, oof, source, prices = _crossfit_fixtures()
    admission = dict(prices=prices, price_receipt=RECEIPT, params=_params(min_days=2, min_rows=1),
                     round_trip_cost=0.0018)
    table = serving.build_serving_table(source=source, oof=oof, pool_by_date=fixtures.POOL, admission=admission)
    monkeypatch.setattr(serving, "load_bundle_inputs", lambda bundle, **_: (source, oof, fixtures.POOL))
    seen = {}

    def prices_for(bundle, *, bucket, oof, start=None):
        seen["start"] = start
        return prices, dict(RECEIPT)
    monkeypatch.setattr(serving, "load_admission_prices", prices_for)
    rebuilt, _sanity = serving.rebuild_and_check({}, bucket=None, ops_query=None, round_trip_cost=COST,
                                                 admission_of=table)
    assert serving.table_bytes(rebuilt) == serving.table_bytes(table) and seen["start"] == RECEIPT["start"]
    plain, _ = serving.rebuild_and_check({}, bucket=None, ops_query=None, round_trip_cost=COST)
    assert "extreme_vol_admission" not in plain and serving.table_bytes(plain) != serving.table_bytes(table)
    monkeypatch.setattr(serving, "load_admission_prices",
                        lambda bundle, **_: (prices, dict(RECEIPT, manifest_sha256="1" * 64)))
    with pytest.raises(ValueError, match="extreme_vol_admission_price_receipt_mismatch"):
        serving.rebuild_and_check({}, bucket=None, ops_query=None, round_trip_cost=COST, admission_of=table)
    assert serving.admission_inputs_like({}, bundle={}, bucket=None, oof=oof) is None


def test_serving_table_carries_a_reproducible_gate():
    from services import r33_crossfit_serving as serving
    fixtures, oof, source, prices = _crossfit_fixtures()
    DATES, POOL, SYMBOLS = fixtures.DATES, fixtures.POOL, fixtures.SYMBOLS
    admission = dict(prices=prices, price_receipt=RECEIPT, params=_params(), round_trip_cost=0.0018)
    table = serving.build_serving_table(source=source, oof=oof, pool_by_date=POOL, admission=admission)
    again = serving.build_serving_table(source=source, oof=oof, pool_by_date=POOL, admission=admission)
    assert serving.table_bytes(table) == serving.table_bytes(again)
    assert serving.validate_serving(table, source_checksum=source["payload_checksum"]) is table
    payload = table["extreme_vol_admission"]
    assert payload["serving_estimator"] == serving.HINGE_ESTIMATOR and payload["round_trip_cost"] == 0.0018
    # Every third symbol swings 10%/day: those pool rows are the extreme subset.
    extreme_symbols = {s for j, s in enumerate(SYMBOLS[:20]) if j % 3 == 0}
    pool_rows = sum(1 for d in DATES[:-5] for s in POOL[d] if s in extreme_symbols)
    assert payload["subset"]["extreme_rows"] == pool_rows
    assert payload["cohort"]["label_known_date_max"] == DATES[-1]
    assert payload["ehat_source"] == gate.EHAT_SOURCE
    # The gate's rows are the rows serving would admit: E-hat of the full-fit serving curve, the
    # function serving compares with E*, not the purged held-out estimate.
    pool_table = serving.pool_score_table(oof, POOL, models=source["model_order"], variant=source["variant"])
    curve, _cv = serving.fit_hinge(pool_table)
    assert serving._extreme_vol_admission(pool_table, serving.hinge_value(curve, pool_table["score"]), oof,
                                          admission) == payload
    plain = serving.build_serving_table(source=source, oof=oof, pool_by_date=POOL)
    assert "extreme_vol_admission" not in plain
    with pytest.raises(ValueError, match="requires_hinge"):
        serving.build_serving_table(source=source, oof=oof, pool_by_date=POOL, estimator=serving.ESTIMATOR,
                                    admission=admission)
    broken = json.loads(serving.table_bytes(table))
    broken["extreme_vol_admission"]["ehat_floor"] = 0.0
    with pytest.raises(ValueError):
        serving.validate_serving(broken)


def test_effective_view_and_pipeline_summary_carry_the_gate():
    from graphs.daily_pipeline_v2 import extreme_vol_admission_summary
    from services.recommendation_service import _effective_prediction_view
    table, ehat, vol = _table()
    view = _view(_fit(table, ehat, vol))
    # attach_ensemble_v2 puts the view beside ensemble_v2 (forecast_data persists ensemble_v2).
    eff = _effective_prediction_view({"ensemble_v2": {"signal": "HOLD", "r33": {"expected_excess": 0.012}},
                                      "extreme_vol_admission": view})
    assert eff["extreme_vol_admission"] == view and eff["r33_expected_excess"] == 0.012
    payload = _extreme_payload()
    rows = []
    for ehat in (0.02, 0.011, 0.0):
        ctx = build_alpha_context({"current_price": 0.0}, _ml(view, ehat, 0.0), payload, "bull",
                                  liquidity_pool=_pool(payload))
        rows.append({"alpha_context": ctx.to_dict()})
    rows.append({"alpha_context": {"risk_overlay": {"skip": False, "extreme_vol_admission": None}}})
    # Admitted by the gate but still skipped for low liquidity.
    rows.append({"alpha_context": {"risk_overlay": {"skip": True, "extreme_vol_admission": {"status": "admitted"}}}})
    predictions = {"3265": {"extreme_vol_admission": view}, "2330": {"extreme_vol_admission": view}, "1101": {}}
    summary = extreme_vol_admission_summary(rows, predictions)
    assert summary["extreme_names"] == 4 and summary["gate_admitted"] == 3
    assert summary["admitted_not_skipped"] == 2 and summary["skipped"] == 2
    assert summary["by_status"] == {"admitted": 3, "blocked_below_floor": 1}
    assert summary["gates"] == [{"source": "serving_calibration.extreme_vol_admission", "status": "valid",
                                 "reason": None, "sealed_status": "valid", "sealed_reason": None,
                                 "ehat_floor": 0.01, "calibration_checksum": "c" * 64,
                                 "gate_checksum": view["gate_checksum"], "params_checksum": view["params_checksum"],
                                 "label_known_date_max": COHORT["label_known_date_max"]}]
    # A day without extreme-vol names still reports E* and why it is (not) valid.
    quiet = extreme_vol_admission_summary([], {"9999": {"extreme_vol_admission": _view(None)}})
    assert quiet["extreme_names"] == 0 and quiet["gates"][0]["reason"] == "gate_missing"
    # The summary gives decide's verdict: a sealed-valid gate under changed (or invalid) KV
    # parameters shows invalid, never valid while every extreme-vol name is skipped.
    for policy, reason in (({"riskOverlay": {"extremeVolAdmissionMinDays": 30}}, "params_changed"),
                           ({"riskOverlay": {"extremeVolAdmissionConfidence": 1.0}}, "params_invalid")):
        moved = extreme_vol_admission_summary([], predictions, policy=policy)["gates"][0]
        assert moved["status"] == "invalid" and moved["reason"] == reason, policy
        assert moved["sealed_status"] == "valid" and moved["sealed_reason"] is None
    late = extreme_vol_admission_summary([], {"3265": {"extreme_vol_admission": _view(
        _fit(*_table()), signal_date="2026-09-07")}})["gates"][0]
    assert late["status"] == "invalid" and late["reason"] == "labels_not_before_signal"


def test_gate_module_is_in_both_source_identities():
    # It decides forbidden_buys and the pre-allocation skip: a change to it is a new grant.
    from services.paired_nav_collection import allocator_runtime_source_identity
    from services.paired_nav_recommendation_path import recommendation_source_identity
    assert "l4_extreme_vol_admission.py" in allocator_runtime_source_identity()
    assert "l4_extreme_vol_admission.py" in recommendation_source_identity()


def test_cutover_preflight_reports_what_serving_will_do():
    table, ehat, vol = _table()
    calibration = _calibration(_fit(table, ehat, vol))
    ok = gate.cutover_preflight(calibration, policy={}, round_trip_cost=COST)
    assert ok["status"] == "valid" and ok["ehat_floor"] == 0.01 and ok["params_match"] and ok["round_trip_cost_match"]
    moved = gate.cutover_preflight(calibration, policy={"riskOverlay": {"extremeVolThreshold": 0.08}},
                                   round_trip_cost=0.006)
    assert moved["status"] == "invalid" and not moved["params_match"] and not moved["round_trip_cost_match"]
    assert ok["params_valid"] and moved["params_valid"]
    none = gate.cutover_preflight(_calibration(), policy={}, round_trip_cost=COST)
    assert none["reason"] == "gate_missing" and none["ehat_floor"] is None and not none["params_match"]


@pytest.mark.parametrize("old", ["l4-extreme-vol-admission-v1", "l4-extreme-vol-admission-v2", "l4-extreme-vol-admission-v3"])
def test_an_older_schema_gate_is_invalid_under_v4(old):
    # v1: Newey-West lag; v2: floors from every extreme row; v3: raw closes; v4: canonical adj_close.
    from services.r33_isotonic_calibration import checksum
    table, ehat, vol = _table()
    body = {k: v for k, v in _fit(table, ehat, vol).items() if k != "checksum"}
    stale = dict(body, schema_version=old)
    view = _view(dict(stale, checksum=checksum(stale)))
    assert view["status"] == "invalid" and view["reason"].startswith("extreme_vol_admission_")
    # A v4 payload carrying the old raw-close VOL_DEFINITION must also fail closed.
    raw_def = dict(body, vol_definition="alpha_framework.overlay_volatility(raw closes through the signal date)")
    view_raw = _view(dict(raw_def, checksum=checksum(raw_def)))
    assert view_raw["status"] == "invalid" and view_raw["reason"] == "extreme_vol_admission_vol_definition_invalid"


def test_sealed_gate_does_not_move_with_the_last_ulp_of_scipy(monkeypatch):
    import scipy.stats
    table, ehat, vol = _table()
    before = _fit(table, ehat, vol)
    real = scipy.stats.t.ppf
    monkeypatch.setattr(scipy.stats.t, "ppf", lambda q, df: real(q, df) * (1 + 4e-16))
    assert _fit(table, ehat, vol) == before


@pytest.mark.parametrize("fees,reason", [({"commission": "0.001425", "tax": 0.003}, "r33_gate_cost_fees_invalid"),
                                         ({"commission": 0.4, "tax": 0.3}, "r33_round_trip_cost_invalid"),
                                         (None, "r33_gate_cost_fees_missing")])
def test_out_refuses_fees_outside_the_gate_cost_domain(monkeypatch, tmp_path, fees, reason):
    # --out seals the gate at this cost: fees of the wrong type or a round trip >= 1 never reach it.
    import sys
    import types
    from services import r33_crossfit_serving as serving
    from services import d1_domain_client, trading_config_loader
    fixtures, oof, source, _prices = _crossfit_fixtures()
    blob = types.SimpleNamespace(download_as_bytes=lambda: b"{}")
    client = types.SimpleNamespace(bucket=lambda name: types.SimpleNamespace(blob=lambda path: blob))
    google = types.ModuleType("google")
    cloud = types.ModuleType("google.cloud")
    cloud.storage = types.SimpleNamespace(Client=lambda: client)
    google.cloud = cloud
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.cloud", cloud)
    monkeypatch.setattr(d1_domain_client, "client_proxy_for_domain", lambda domain: types.SimpleNamespace(query=None))
    monkeypatch.setattr(serving, "load_bundle_inputs", lambda bundle, **_: (source, oof, fixtures.POOL))
    config = {"alphaFramework": {}} if fees is None else {"fees": fees, "alphaFramework": {}}
    loaded = types.SimpleNamespace(config=config, contract=types.SimpleNamespace(degraded=False, source="kv"))
    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: loaded)
    monkeypatch.setattr(serving, "build_serving_table", lambda **_: pytest.fail("built with invalid fees"))
    with pytest.raises(ValueError, match=reason):
        serving.main(["--bundle", "b.json", "--out", str(tmp_path / "t.json")])


def test_load_admission_prices_reads_sealed_adj_close_and_verifies_checksum(monkeypatch):
    import hashlib
    import io
    import types
    from services import active8_oof_cohort_materializer as materializer
    from services import r33_crossfit_serving as serving
    from services import training_source_preflight as preflight

    close_df = pl.DataFrame({"date": ["2026-05-01", "2026-05-02"], "2330": [100.0, 80.0], "2317": [50.0, 51.0]})
    adj_df = pl.DataFrame({"date": ["2026-05-01", "2026-05-02"], "2330": [80.0, 80.0], "2317": [50.0, None]})
    close_buf, adj_buf = io.BytesIO(), io.BytesIO()
    close_df.write_parquet(close_buf)
    adj_df.write_parquet(adj_buf)
    close_bytes, adj_bytes = close_buf.getvalue(), adj_buf.getvalue()
    close_sha = hashlib.sha256(close_bytes).hexdigest()
    adj_sha = hashlib.sha256(adj_bytes).hexdigest()
    manifest_bytes = json.dumps({"checksums": {"close": close_sha, "adj_close": adj_sha}}).encode("utf-8")

    blobs = {
        "captures/p1/manifest.json": manifest_bytes,
        "captures/p1/close.parquet": close_bytes,
        "captures/p1/adj_close.parquet": adj_bytes,
    }
    bucket = types.SimpleNamespace(
        name="stockvision-models",
        blob=lambda path: types.SimpleNamespace(download_as_bytes=lambda p=path: blobs[p]),
    )
    monkeypatch.setattr(
        materializer,
        "load_verified_oof_manifest",
        lambda path, **_: ({"sequence_gcs_prefix": "seq/c1"}, b""),
    )
    monkeypatch.setattr(
        preflight,
        "_sealed_manifest",
        lambda b, prefix, name, compact=True: {
            "lane_reports": [{
                "lane": "daily_price",
                "source_uri": {
                    "close": "gs://stockvision-models/captures/p1/close.parquet",
                    "checksums": {"close": close_sha, "adj_close": adj_sha},
                },
            }]
        },
    )
    oof = pl.DataFrame({"prediction_date": ["2026-06-01"]})
    prices, receipt = serving.load_admission_prices({"manifest_path": "m.json"}, bucket=bucket, oof=oof, start="2026-05-01")
    assert prices.columns == ["date", "symbol", "adj_close"]
    assert receipt["price_basis"] == "adj_close" and receipt["adj_close_sha256"] == adj_sha
    by_key = {(r["date"], r["symbol"]): r["adj_close"] for r in prices.to_dicts()}
    assert by_key[("2026-05-01", "2330")] == 80.0 and by_key[("2026-05-02", "2330")] == 80.0
    assert by_key[("2026-05-01", "2317")] == 50.0 and by_key[("2026-05-02", "2317")] is None  # never raw close

    # Tampered adj_close.parquet must fail closed on checksum mismatch.
    blobs["captures/p1/adj_close.parquet"] = adj_bytes + b"tamper"
    with pytest.raises(ValueError, match="r33_price_capture_checksum_mismatch:adj_close"):
        serving.load_admission_prices({"manifest_path": "m.json"}, bucket=bucket, oof=oof, start="2026-05-01")


def test_r33_crossfit_serving_cli_out_and_verify_report_v4_metadata(monkeypatch, tmp_path, capsys):
    import sys
    import types
    from services import d1_domain_client, r33_crossfit_serving as serving, trading_config_loader

    fixtures, oof, source, prices = _crossfit_fixtures()
    blob = types.SimpleNamespace(download_as_bytes=lambda: b"{}")
    client = types.SimpleNamespace(bucket=lambda name: types.SimpleNamespace(blob=lambda path: blob))
    google = types.ModuleType("google")
    cloud = types.ModuleType("google.cloud")
    cloud.storage = types.SimpleNamespace(Client=lambda: client)
    google.cloud = cloud
    monkeypatch.setitem(sys.modules, "google", google)
    monkeypatch.setitem(sys.modules, "google.cloud", cloud)
    monkeypatch.setattr(d1_domain_client, "client_proxy_for_domain", lambda domain: types.SimpleNamespace(query=None))
    monkeypatch.setattr(serving, "load_bundle_inputs", lambda bundle, **_: (source, oof, fixtures.POOL))
    monkeypatch.setattr(serving, "load_admission_prices", lambda bundle, **_: (prices, dict(RECEIPT)))
    loaded = types.SimpleNamespace(
        config={
            "fees": {"commission": 0.0005, "tax": 0.0008},
            "alphaFramework": {"riskOverlay": {"extremeVolAdmissionMinDays": 2, "extremeVolAdmissionMinRows": 1}},
        },
        contract=types.SimpleNamespace(degraded=False, source="worker_admin_config"),
    )
    monkeypatch.setattr(trading_config_loader, "load_merged_trading_config_with_contract", lambda: loaded)

    out_path = tmp_path / "v4_table.json"
    rc = serving.main(["--bundle", "b.json", "--out", str(out_path)])
    assert rc == 0 and out_path.is_file()
    out_summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    eva = out_summary["extreme_vol_admission"]
    assert eva["schema_version"] == gate.SCHEMA
    assert eva["vol_definition"] == gate.VOL_DEFINITION
    assert eva["price_basis"] == "adj_close"
    assert eva["status"] == gate.ADMITTED
    assert eva["preflight"]["status"] == "valid"

    rc_verify = serving.main(["--bundle", "b.json", "--verify", str(out_path)])
    assert rc_verify == 0
    verify_summary = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert verify_summary["byte_identical"] is True
    assert verify_summary["payload_checksum"] == out_summary["payload_checksum"]
    assert verify_summary["extreme_vol_admission"]["schema_version"] == gate.SCHEMA
    assert verify_summary["extreme_vol_admission"]["price_basis"] == "adj_close"


def test_overlay_volatility_075_multiplier_exact_numeric_regression():
    """CR r3 suggestion #2: pin the exact 0.75 * vol_3d multiplier (mutating 0.75 -> 0.5 fails)."""
    from services.alpha_framework import volatility_tier

    # 8 flat bars (0% return) followed by 3 sharp bars (+9%, -9%, +9%):
    # vol_10d stays < 0.07 while 0.75 * vol_3d exceeds 0.07 (and 0.5 * vol_3d stays < 0.07).
    closes = [100.0] * 8
    for r in (0.09, -0.09, 0.09):
        closes.append(closes[-1] * (1.0 + r))
    vol, detail = overlay_volatility(closes)
    assert detail["vol_10d"] < 0.07
    assert detail["vol_3d"] * 0.5 < 0.07
    assert detail["vol_3d"] * 0.75 > 0.07
    assert vol == pytest.approx(detail["vol_3d"] * 0.75, rel=0.0, abs=1e-12)
    assert vol == pytest.approx(0.07794225, abs=1e-5)
    payload = {"prices": [{"date": f"2026-10-{i + 1:02d}", "close": c, "adj_close": c} for i, c in enumerate(closes)]}
    level, _penalty, flags, _detail, missing = volatility_tier(payload, normalize_alpha_policy({})["risk_overlay"])
    assert level == "extreme" and "extreme_volatility" in flags and missing is False


def test_extreme_vol_admission_alert_payload_filters_statistical_no_evidence_and_propagates(monkeypatch):
    """CR r3 required #3: alert on non-statistical invalid gate; suppress valid and statistical no-evidence."""
    import asyncio
    import pipeline_job_main
    from graphs import daily_pipeline_v2 as graph

    table, ehat, vol = _table()
    valid_view = _view(_fit(table, ehat, vol))
    valid_summary = graph.extreme_vol_admission_summary([], {"3265": {"extreme_vol_admission": valid_view}})
    assert graph.extreme_vol_admission_alert_payload(valid_summary) is None

    # Normal statistical outcomes must NOT produce an alert.
    t_small, e_small, v_small = _table(days=10, high_excess=0.03, high_ehat=0.02)
    insuff_view = _view(_fit(t_small, e_small, v_small))
    insuff_summary = graph.extreme_vol_admission_summary([], {"3265": {"extreme_vol_admission": insuff_view}})
    assert insuff_summary["gates"][0]["status"] == "invalid"
    assert insuff_summary["gates"][0]["reason"] == "insufficient_evidence"
    assert graph.extreme_vol_admission_alert_payload(insuff_summary) is None

    t_neg, e_neg, v_neg = _table(days=40, high_excess=-0.01, high_ehat=0.02)
    no_floor_view = _view(_fit(t_neg, e_neg, v_neg))
    no_floor_summary = graph.extreme_vol_admission_summary([], {"3265": {"extreme_vol_admission": no_floor_view}})
    assert no_floor_summary["gates"][0]["status"] == "invalid"
    assert no_floor_summary["gates"][0]["reason"] == "no_floor_lower_bound_positive"
    assert graph.extreme_vol_admission_alert_payload(no_floor_summary) is None

    # Missing gate / old schema / wrong vol_definition / changed params MUST produce an alert payload.
    missing_summary = graph.extreme_vol_admission_summary([], {"3265": {"extreme_vol_admission": _view(None)}})
    missing_alert = graph.extreme_vol_admission_alert_payload(missing_summary)
    assert missing_alert is not None
    assert missing_alert["status"] == "invalid"
    assert missing_alert["reasons"] == ["gate_missing"]
    assert missing_alert["gate_count"] == 1

    from services.r33_isotonic_calibration import checksum
    body = {k: v for k, v in _fit(table, ehat, vol).items() if k != "checksum"}
    v3_body = dict(body, schema_version="l4-extreme-vol-admission-v3")
    v3_view = _view(dict(v3_body, checksum=checksum(v3_body)))
    v3_summary = graph.extreme_vol_admission_summary([], {"3265": {"extreme_vol_admission": v3_view}})
    v3_alert = graph.extreme_vol_admission_alert_payload(v3_summary)
    assert v3_alert is not None
    assert v3_alert["reasons"] == ["extreme_vol_admission_schema_invalid"]

    # Terminal result propagation.
    terminal_with_alert = graph._pipeline_terminal_result(
        {"metrics": {"extreme_vol_admission": v3_summary}, "l4_extreme_vol_admission_alert": v3_alert},
        run_date="2027-01-11",
        elapsed=1.0,
    )
    assert terminal_with_alert["l4_extreme_vol_admission_alert"] == v3_alert
    terminal_no_alert = graph._pipeline_terminal_result(
        {"metrics": {"extreme_vol_admission": insuff_summary}},
        run_date="2027-01-11",
        elapsed=1.0,
    )
    assert "l4_extreme_vol_admission_alert" not in terminal_no_alert

    # pipeline_job_main callback payload propagation (both alerting and suppressed).
    callbacks: list[dict] = []

    async def fake_callback(payload, **kwargs):
        callbacks.append(dict(payload))

    monkeypatch.setenv("PIPELINE_RUN_DATE", "2027-01-11")
    monkeypatch.setenv("PIPELINE_PARENT_RUN_ID", "run-1015-alert")
    monkeypatch.delenv("PIPELINE_PREMARKET_MODE", raising=False)
    monkeypatch.delenv("PIPELINE_MODAL_CALLBACK_GCS_URI", raising=False)
    monkeypatch.delenv("PIPELINE_SNAPSHOT_RECOVERY_GCS_URI", raising=False)
    monkeypatch.setattr(pipeline_job_main, "_callback_worker", fake_callback)
    monkeypatch.setattr(pipeline_job_main, "_emit_subtask_callbacks", lambda *a, **kw: asyncio.sleep(0))

    async def run_returning(res):
        callbacks.clear()
        monkeypatch.setattr(graph, "run_pipeline_v2", lambda **kw: asyncio.sleep(0, result=res))
        rc = await pipeline_job_main._run()
        assert rc == 0
        return callbacks[-1]

    cb_alert = asyncio.run(run_returning({
        "status": "completed",
        "metrics": {"extreme_vol_admission": v3_summary},
        "l4_extreme_vol_admission_alert": v3_alert,
    }))
    assert cb_alert["l4_extreme_vol_admission_alert"] == v3_alert
    assert "extreme_vol_gate=invalid(extreme_vol_admission_schema_invalid)" in cb_alert["summary"]

    cb_suppressed = asyncio.run(run_returning({
        "status": "completed",
        "metrics": {"extreme_vol_admission": insuff_summary},
    }))
    assert "l4_extreme_vol_admission_alert" not in cb_suppressed
    assert "extreme_vol_gate=" not in cb_suppressed["summary"]


def test_extreme_vol_admission_alert_payload_alerts_on_blocked_gate_missing_without_gates():
    """CR r4 suggestion #3: when predictions carry no extreme_vol_admission data at all,
    gates is empty while by_status has blocked_gate_missing -> must still emit an alert."""
    from graphs import daily_pipeline_v2 as graph

    payload = _extreme_payload()
    ctx = build_alpha_context({"current_price": 0.0}, {"signal": "HOLD"}, payload, "bull",
                              liquidity_pool=_pool(payload))
    rows = [{"alpha_context": ctx.to_dict()}]
    # Predictions completely omit `extreme_vol_admission` -> gates=[] and by_status={'blocked_gate_missing': 1}.
    summary = graph.extreme_vol_admission_summary(rows, predictions={"3265": {"signal": "HOLD"}})
    assert summary["gates"] == []
    assert summary["by_status"] == {"blocked_gate_missing": 1}

    alert = graph.extreme_vol_admission_alert_payload(summary)
    assert alert is not None
    assert alert["status"] == "invalid"
    assert alert["reasons"] == ["blocked_gate_missing"]
    assert alert["extreme_names"] == 1
    assert alert["skipped"] == 1
    assert alert["gate_count"] == 0

    # Zero count or unrelated by_status does NOT alert.
    assert graph.extreme_vol_admission_alert_payload({
        "extreme_names": 1, "skipped": 0,
        "by_status": {"admitted": 1, "blocked_gate_missing": 0},
        "gates": [],
    }) is None
