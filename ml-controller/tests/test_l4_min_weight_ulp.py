"""Card #739: L4 planner min_weight 1 ULP bump so exact-30k targets never land below minPositionValue.

Verifies:
- `min_weight_for_value` satisfies `w * nav >= min_trade_value` across a broad NAV sweep
  (900k-1.1M, prod NAV 946458.33, fractional and edge NAVs) and JSON round-trip.
- Both v2/v3 (`risk_envelope`) and v1 (`l4_distribution_runtime.run`) emit planned weights
  whose exact IEEE-754 double product with NAV is >= min_trade_value (zero tolerance).
- `l4_portfolio.allocate` + `l4_quadratic_refinement.refine` preserve the bumped floor even
  when the minimum-weight constraint binds tightly (no solver-tolerance undershoot).
"""
from __future__ import annotations

from copy import deepcopy
import json
import math
import numpy as np
import pytest

from services.l4_distribution_runtime import run
from services.l4_opb_selection import min_weight_for_value, risk_envelope
from services.l4_portfolio import allocate
from test_l4_distribution_runtime import fixture as v1_fixture
from test_l4_opb_v2 import v2_fixture

PROD_CLIFF_NAV = 946_458.33
MIN_TRADE_VALUE = 30_000.0


def test_min_weight_for_value_nav_sweep_and_json_roundtrip():
    # Precondition: raw IEEE-754 division drops below 30,000 at prod NAV 946,458.33.
    raw_prod = MIN_TRADE_VALUE / PROD_CLIFF_NAV
    assert raw_prod * PROD_CLIFF_NAV < MIN_TRADE_VALUE

    # Full integer sweep 900k..1.1M plus prod NAV and fractional NAVs.
    navs = [PROD_CLIFF_NAV]
    navs.extend(float(v) for v in range(900_000, 1_100_001))
    navs.extend(900_000.01 + i * 0.37 for i in range(5_000))

    bumped_count = 0
    for nav in navs:
        w = min_weight_for_value(MIN_TRADE_VALUE, nav)
        assert 0.0 < w <= 1.0, f"out of range for nav={nav}: {w}"
        assert w * nav >= MIN_TRADE_VALUE, f"nav={nav}: {w!r} * {nav} = {w * nav!r} < {MIN_TRADE_VALUE}"
        if (MIN_TRADE_VALUE / nav) * nav < MIN_TRADE_VALUE:
            bumped_count += 1
            assert w > MIN_TRADE_VALUE / nav

    # ~6.8% of NAVs in 900k..1.1M require the upward bump.
    assert bumped_count > 10_000

    # JSON serialization round-trip preserves exact IEEE-754 double.
    w_prod = min_weight_for_value(MIN_TRADE_VALUE, PROD_CLIFF_NAV)
    roundtripped = json.loads(json.dumps(w_prod))
    assert roundtripped == w_prod
    assert roundtripped * PROD_CLIFF_NAV >= MIN_TRADE_VALUE


def test_min_weight_for_value_edge_cases():
    # Zero min_trade_value stays 0.0 (never bumped above zero).
    assert min_weight_for_value(0.0, PROD_CLIFF_NAV) == 0.0
    # Exact boundary min_trade_value == nav stays 1.0.
    assert min_weight_for_value(MIN_TRADE_VALUE, MIN_TRADE_VALUE) == 1.0
    # Just above min_trade_value: never pushed above 1.0, still satisfies w * nav >= min_trade_value.
    just_above = math.nextafter(MIN_TRADE_VALUE, math.inf)
    w_near_one = min_weight_for_value(MIN_TRADE_VALUE, just_above)
    assert 0.0 < w_near_one <= 1.0
    assert w_near_one * just_above >= MIN_TRADE_VALUE
    # Custom min_trade_value values (e.g. 50k).
    for nav in (946_458.33, 912_345.67, 1_000_003.0):
        w50 = min_weight_for_value(50_000.0, nav)
        assert w50 * nav >= 50_000.0
    # min_trade_value > nav still satisfies w * nav >= min_trade_value (caller validates <= 1).
    assert min_weight_for_value(50_000.0, 20_000.0) * 20_000.0 >= 50_000.0
    # Negative min_trade_value passes through so envelope/allocator validation rejects it.
    assert min_weight_for_value(-1.0, PROD_CLIFF_NAV) < 0.0
    # Non-positive or non-finite NAV fails closed.
    for bad_nav in (0.0, -100.0, float('nan'), float('inf')):
        with pytest.raises(ValueError):
            min_weight_for_value(MIN_TRADE_VALUE, bad_nav)


def test_risk_envelope_bumps_min_weight_for_prod_cliff_nav():
    account = {
        'risk_limits': {
            'exposure_cap': 0.10,
            'name_cap': min_weight_for_value(MIN_TRADE_VALUE, PROD_CLIFF_NAV),
            'max_positions': 5,
            'min_trade_value': MIN_TRADE_VALUE,
        },
        'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
    }
    env = risk_envelope(account, PROD_CLIFF_NAV)
    assert env['min_weight'] * PROD_CLIFF_NAV >= MIN_TRADE_VALUE
    assert env['min_weight'] == env['name_cap']


@pytest.mark.parametrize('policy_version', ['v2', 'v1'])
def test_l4_distribution_runtime_emits_weights_meeting_min_trade_value_at_prod_nav(policy_version):
    if policy_version == 'v2':
        recs, policy, history = v2_fixture()
    else:
        recs, policy, history = v1_fixture()
        policy['constraints']['min_weight'] = 0.0
        policy['runtime']['account']['risk_limits'] = {
            'exposure_cap': 0.8,
            'name_cap': 0.3,
            'max_positions': 2,
            'min_trade_value': MIN_TRADE_VALUE,
            'buys_halted': False,
        }
        policy['runtime']['account']['fees'] = {'buy_cost': 0.001425, 'sell_cost': 0.004425}

    # Case 1: Red+P5 30k cliff where riskNameCap lifts name_cap == bumped floor.
    bumped_floor = min_weight_for_value(MIN_TRADE_VALUE, PROD_CLIFF_NAV)
    policy['runtime']['account']['nav'] = PROD_CLIFF_NAV
    policy['runtime']['account']['available_cash'] = PROD_CLIFF_NAV
    policy['runtime']['account']['risk_limits'].update(
        exposure_cap=0.10,
        name_cap=bumped_floor,
        max_positions=5,
        min_trade_value=MIN_TRADE_VALUE,
    )

    output = run(deepcopy(recs), deepcopy(policy), return_history=history)
    plan = output[0]['_l4_portfolio_plan']
    assert plan['constraints']['min_weight'] * PROD_CLIFF_NAV >= MIN_TRADE_VALUE

    # JSON round-trip as Worker receives it.
    wire_plan = json.loads(json.dumps(plan))
    active = {s: t['weight'] for s, t in wire_plan['targets'].items() if t['weight'] > 1e-7}
    assert active, 'expected at least one selected position at 30k floor'
    for sym, w in active.items():
        assert w * PROD_CLIFF_NAV >= MIN_TRADE_VALUE, (
            f"{policy_version} {sym}: {w!r} * {PROD_CLIFF_NAV} = {w * PROD_CLIFF_NAV!r} < {MIN_TRADE_VALUE}"
        )


def test_allocate_binding_min_weight_preserves_ulp_bump_across_cliff_navs():
    # Collect 50 cliff NAVs (including prod 946,458.33) where raw (30000/nav)*nav < 30000.
    cliff_navs = [PROD_CLIFF_NAV]
    for v in range(900_000, 1_100_000):
        if (MIN_TRADE_VALUE / float(v)) * float(v) < MIN_TRADE_VALUE:
            cliff_navs.append(float(v))
            if len(cliff_navs) >= 50:
                break

    # Pick expected_gross / covariance so symbol "2317" is selected right at the binding min_weight floor
    # (unconstrained optimum ~0.025 < min_weight ~0.0317, positive utility at min_weight).
    for nav in cliff_navs:
        mw = min_weight_for_value(MIN_TRADE_VALUE, nav)
        res = allocate(
            symbols=['2330', '2317'],
            expected_gross=[0.05, 0.026425],
            covariance=np.array([[0.04, 0.0], [0.0, 0.25]]),
            current_weights=[0.0, 0.0],
            exposure_cap=0.50,
            name_cap=0.25,
            min_weight=mw,
            max_positions=5,
            buy_cost=0.001425,
            sell_cost=0.004425,
            risk_aversion=2.0,
        )
        w = json.loads(json.dumps(res['weights']['2317']))
        assert w >= mw, f"nav={nav}: solver dropped active weight {w!r} below min_weight {mw!r}"
        assert w * nav >= MIN_TRADE_VALUE, f"nav={nav}: {w!r} * {nav} = {w * nav!r} < {MIN_TRADE_VALUE}"
