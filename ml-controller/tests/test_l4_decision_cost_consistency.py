"""L4-COST-0371 (Wei 12/2): one decision round trip for the L4 objective, E* admission and R33 serving.

The decision cost is the commission times trading:config.fees.commissionDiscountFactor on both legs plus the sell
tax. The factor is written by the policy-chain fees link (0.25, the broker's 2.5 discount): 0.37125% at the prod
fees. Absent (before the link) is the full commission, 0.585%: deploying the code changes no decision.
- L4 objective: the Worker's account fees (tradingConfig.decisionFees) -> objective_costs entry = buy + sell.
- R33 serving: r33_ensemble.round_trip_cost(fees), the E-hat BUY threshold.
- E* admission: the gate is measured at round_trip_cost and serving compares it exactly (round_trip_cost_changed).
The three must be the same float, or the gate is invalid and the allocator and serving disagree on Ê > cost.
Paper fills keep the full commission (the Worker test tradingConfigDecisionFees.test.ts checks calcCommission).
"""
import json
import os
import subprocess
from pathlib import Path

import numpy as np
import pytest

from services import l4_extreme_vol_admission as gate
from services import r33_ensemble
from services.l4_opb_selection import ROUND_TRIP_COST, objective_costs, risk_envelope
from services.strategy_ab import FEE_TERMS

WORKER = Path(__file__).resolve().parents[2] / "worker"
PROD = {"commission": 0.001425, "tax": 0.003, "dayTradeTax": 0.0015, "minCommission": 20}
LINKED = {**PROD, "commissionDiscountFactor": FEE_TERMS["discount_factor"]}
CASES = [PROD, LINKED, {**PROD, "commissionDiscountFactor": None}, {**PROD, "commissionDiscountFactor": 0.5},
         {**PROD, "commissionDiscountFactor": 1}, {**PROD, "commission": 0.0005, "tax": 0.0015},
         {**PROD, "commission": 0.001425 * 0.6, "tax": 0.001, "commissionDiscountFactor": 0.3}]


def _worker_decision_fees(cases):
    """The Worker's own decisionFees, bundled with esbuild (as test_alpha_framework_worker_merge does)."""
    source = """
const esbuild = require('esbuild');
const code = `import { decisionFees } from './src/lib/tradingConfig';
console.log(JSON.stringify(JSON.parse(process.env.FEE_CASES).map(f => decisionFees(f))));`;
const built = esbuild.buildSync({stdin:{contents:code,resolveDir:process.cwd(),loader:'ts'},
  bundle:true,platform:'node',format:'cjs',write:false});
eval(built.outputFiles[0].text);
"""
    done = subprocess.run(["node", "-e", source], cwd=WORKER, env={**os.environ, "FEE_CASES": json.dumps(cases)},
                          capture_output=True, encoding="utf-8", check=True, timeout=60)
    return json.loads(done.stdout)


def test_decision_round_trip_is_full_until_the_fees_link_writes_the_rebate():
    assert FEE_TERMS["discount_factor"] == 0.25
    assert r33_ensemble.round_trip_cost(PROD) == pytest.approx(0.00585)
    assert r33_ensemble.round_trip_cost({**PROD, "commissionDiscountFactor": None}) == r33_ensemble.round_trip_cost(PROD)
    assert r33_ensemble.round_trip_cost({**PROD, "commissionDiscountFactor": 1}) == r33_ensemble.round_trip_cost(PROD)
    assert r33_ensemble.round_trip_cost(LINKED) == pytest.approx(2 * 0.001425 * 0.25 + 0.003) == pytest.approx(0.0037125)
    assert r33_ensemble.round_trip_cost({**PROD, "commissionDiscountFactor": 0.5}) == pytest.approx(0.004425)


@pytest.mark.parametrize("factor", [0, -0.25, 1.5, float("nan"), float("inf"), "0.25", True])
def test_an_invalid_factor_fails_closed(factor):
    with pytest.raises(ValueError, match="^r33_commission_discount_factor_invalid$"):
        r33_ensemble.round_trip_cost({**PROD, "commissionDiscountFactor": factor})


def test_l4_objective_e_star_and_r33_serving_use_one_float():
    worker = _worker_decision_fees(CASES)
    for fees, account_fees in zip(CASES, worker):
        serving = r33_ensemble.round_trip_cost(fees)
        # L4 objective: the account fees are the envelope's costs; entry pays buy + sell once.
        envelope = risk_envelope({"risk_limits": {"exposure_cap": .5, "name_cap": .1, "max_positions": 5,
                                                  "min_trade_value": 1000}, "fees": account_fees}, 1_000_000.)
        entry, reduce = objective_costs([envelope["buy_cost"]], [envelope["sell_cost"]], ROUND_TRIP_COST)
        assert entry == [serving] and reduce == [0.], fees            # exact, not approx
        assert account_fees["buy_cost"] == fees["commission"] * r33_ensemble.commission_discount_factor(fees)
        # E*: a gate measured at the serving round trip stays valid under that day's fees.
        calibration = {"payload_checksum": "c" * 64, "extreme_vol_admission": _gate(serving)}
        view = gate.serving_view(calibration, round_trip_cost=serving, signal_date="2026-12-08")
        assert view["status"] == "valid" and view["ehat_floor"] is not None, fees
        assert gate.cutover_preflight(calibration, policy={}, round_trip_cost=serving)["round_trip_cost_match"]


def test_a_gate_measured_before_the_fees_link_is_round_trip_cost_changed_after_it():
    # The serving table's gate built at 0.585% is invalid once the link writes 0.25 (and vice versa on rollback):
    # extreme-vol names are skipped until r33_crossfit_serving --out rebuilds the table at the decision cost.
    full, linked = r33_ensemble.round_trip_cost(PROD), r33_ensemble.round_trip_cost(LINKED)
    for built, served in ((full, linked), (linked, full)):
        calibration = {"payload_checksum": "c" * 64, "extreme_vol_admission": _gate(built)}
        view = gate.serving_view(calibration, round_trip_cost=served, signal_date="2026-12-08")
        assert view["status"] == "invalid" and view["reason"] == "round_trip_cost_changed"


def test_the_worker_has_no_code_default_for_the_factor():
    ts = (WORKER / "src/lib/tradingConfig.ts").read_text(encoding="utf-8")
    assert "fees.commissionDiscountFactor ?? 1" in ts and "COMMISSION_DISCOUNT_FACTOR_DEFAULT" not in ts
    contract = (WORKER / "src/lib/strategyAbContract.ts").read_text(encoding="utf-8")
    assert "tag.fee_terms?.discount_factor !== .25" in contract


def _gate(cost):
    """An admitted E* gate fit at `cost` (every row extreme-vol, half the rows clear any cost here)."""
    rng = np.random.default_rng(3)
    days, per_day = 40, 10
    n = days * per_day
    excess, ehat, day_rows = np.empty(n), np.empty(n), {}
    for d in range(days):
        rows = np.arange(d * per_day, (d + 1) * per_day)
        day_rows[f"2026-07-{d + 1:02d}" if d < 31 else f"2026-08-{d - 30:02d}"] = rows
        ehat[rows[:5]], ehat[rows[5:]] = 0.0, 0.02
        excess[rows[:5]] = -0.03 + rng.normal(0, 0.002, 5)
        excess[rows[5:]] = 0.03 + rng.normal(0, 0.002, 5)
    table = dict(score=np.zeros(n), excess=excess, weight=np.ones(n) / per_day, day_rows=day_rows, horizon=5,
                 calendar_index={d: i for i, d in enumerate(sorted(day_rows))})
    payload = gate.fit_admission(
        table=table, ehat=ehat, vol=np.full(n, 0.10), params=gate.params_from_policy({}), round_trip_cost=cost,
        cohort=dict(prediction_date_min="2026-06-01", prediction_date_max="2026-08-31", label_known_date_max="2026-09-07"),
        price_receipt={"price_capture_manifest": "p/manifest.json", "manifest_sha256": "0" * 64, "rows": 1,
                       "start": "2026-04-01"},
        serving_estimator="r33-purged-cv-hinge-v1")
    assert payload["status"] == gate.ADMITTED and payload["round_trip_cost"] == cost
    return payload
