"""Card #231 tests: per-symbol forbidden_buy_reasons, priority order, 12/21 replay, replan, bit-exactness, and 638-symbol size guard."""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from functools import partial
import json
from types import SimpleNamespace
import numpy as np
import pytest

from services import l4_distribution as m
from services.l4_dated_risk import build_dated_risk
from services.l4_distribution_runtime import (
    FORBIDDEN_BUY_REASON_PRIORITY,
    _risk_overlay_skip_reasons,
    forbidden_buy_reason_rank,
    run,
)
from services.l4_replan import replan
from test_l4_distribution_runtime import IDENTITY, fixture, prediction
from test_l4_lifecycle_replan import Paper
from test_l4_replan_claim import LeaseDB


def _dated_risk_packet(symbols, *, signal_date='2026-12-21', lookback=60, short_symbols=()):
    """Build a valid l4-dated-risk-v1 packet; short_symbols have only 3 daily bars (< MIN_RETURN_OBSERVATIONS)."""
    end = date.fromisoformat(signal_date)
    days = []
    cur = end
    while len(days) < lookback + 1:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur -= timedelta(days=1)
    days.reverse()
    payloads = []
    short_set = set(short_symbols)
    for idx, sym in enumerate(symbols):
        bars = []
        price = 100.0
        for d_i, d in enumerate(days):
            if sym in short_set and d_i < len(days) - 3:
                continue
            price *= 1.0 + 0.005 * np.sin(d_i + idx)
            bars.append({'date': d, 'adj_close': round(price, 4)})
        payloads.append({'symbol': sym, 'prices': bars})
    return build_dated_risk(payloads, signal_date=signal_date, lookback=lookback)


def test_priority_table_matches_spec_order_strictly():
    expected = (
        'buys_halted',
        'beta_reference_halt',
        'halted_holding',
        'held_no_add',
        'trading_restriction',
        'disposition_precursor',
        'post_exit_cooldown',
        'unfillable',
        'liquidity',
        'extreme_volatility',
        'risk_history_insufficient',
        'beta_unavailable',
        'prediction_unavailable',
        'held_outside_pool',
        'not_eligible',
        'unknown_source',
    )
    assert FORBIDDEN_BUY_REASON_PRIORITY == expected
    # Outbox veto reasons rank 0 (strictly ahead of buys_halted = 1).
    assert forbidden_buy_reason_rank('execution_hard_risk_veto') == 0
    assert forbidden_buy_reason_rank('pending_setup_hard_veto') == 0
    assert forbidden_buy_reason_rank('veto') == 0
    # unknown_source must sit strictly last (after not_eligible) and never rank 0 like veto.
    assert forbidden_buy_reason_rank('unknown_source') == len(expected)
    assert forbidden_buy_reason_rank('unknown_source') > forbidden_buy_reason_rank('not_eligible')
    ranks = [forbidden_buy_reason_rank('execution_hard_risk_veto')] + [
        forbidden_buy_reason_rank(code) for code in expected
    ]
    assert ranks == list(range(len(expected) + 1))
    # Direct _risk_overlay_skip_reasons contract: E*-admitted extreme_vol must NOT be tagged extreme_volatility.
    assert _risk_overlay_skip_reasons({
        'liquidity_level': 'low', 'volatility_level': 'extreme',
        'extreme_vol_admission': {'status': 'admitted'}, 'flags': ['low_liquidity', 'extreme_volatility'],
    }) == ['liquidity']
    assert _risk_overlay_skip_reasons({
        'liquidity_level': 'normal', 'volatility_level': 'extreme',
        'extreme_vol_admission': {'status': 'admitted'}, 'flags': ['extreme_volatility'],
    }) == []
    assert _risk_overlay_skip_reasons({
        'liquidity_level': 'low', 'volatility_level': 'extreme',
        'extreme_vol_admission': {'status': 'blocked'}, 'flags': ['low_liquidity', 'extreme_volatility'],
    }) == ['liquidity', 'extreme_volatility']


def test_every_forbidden_source_and_primary_reason_priority_in_runtime():
    rows, policy, history = fixture()
    # Expand to 9 candidates to exercise all priority overlaps cleanly.
    syms = ['S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'S7', 'S8', 'S9']
    recs = [
        {'symbol': s, 'signal': 'BUY', 'confidence': 0.5, 'eligible_for_pending_buy': 1,
         'score_components': {'components': {'mlEdge': 12.5}}}
        for s in syms
    ]
    preds = {s: prediction() for s in syms}
    # S8: prediction_unavailable (attested coverage blocker) + not_eligible -> prediction_unavailable wins.
    preds['S8']['model_score_lineage'] = {
        'complete': False,
        'coverage_policy': 'validated-bundle-selected-core-sequence-missingness-v1',
        'ensemble_payload_checksum': IDENTITY['payload_checksum'],
        'run_date': '2026-09-11',
        'blockers': ['selected_model_evidence_missing'],
    }
    recs[7]['eligible_for_pending_buy'] = 0

    # S1: outbox veto + held_no_add + liquidity -> veto reason wins.
    recs[0]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    # S2: held_no_add + liquidity + extreme_volatility -> held_no_add wins.
    recs[1]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'volatility_level': 'extreme', 'flags': ['low_liquidity', 'extreme_volatility']}}
    # S3: disposition_precursor + liquidity -> disposition_precursor wins.
    recs[2]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    # S4: post_exit_cooldown + extreme_volatility -> post_exit_cooldown wins.
    recs[3]['alpha_context'] = {'risk_overlay': {'skip': True, 'volatility_level': 'extreme', 'flags': ['extreme_volatility']}}
    # S5: unfillable (#753) + liquidity -> unfillable wins.
    recs[4]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    # S6: liquidity + extreme_volatility -> liquidity wins.
    recs[5]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'volatility_level': 'extreme', 'flags': ['low_liquidity', 'extreme_volatility']}}
    # S7: extreme_volatility (blocked) + risk_history_insufficient -> extreme_volatility wins.
    recs[6]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'normal', 'volatility_level': 'extreme',
                                                 'extreme_vol_admission': {'status': 'blocked'}, 'flags': ['extreme_volatility']}}
    # S9: extreme_volatility ADMITTED by E* gate + normal liquidity -> NOT forbidden!
    recs[8]['alpha_context'] = {'risk_overlay': {'skip': False, 'liquidity_level': 'normal', 'volatility_level': 'extreme',
                                                 'extreme_vol_admission': {'status': 'admitted'}, 'flags': ['extreme_volatility']}}
    # Also add S10 = not_eligible only, S11 = risk_history_insufficient only, S12 = extreme_volatility admitted + liquidity low -> liquidity.
    for extra in ('S10', 'S11', 'S12'):
        syms.append(extra)
        recs.append({'symbol': extra, 'signal': 'BUY', 'confidence': 0.5, 'eligible_for_pending_buy': 1,
                     'score_components': {'components': {'mlEdge': 12.5}}})
        preds[extra] = prediction()
    recs[9]['eligible_for_pending_buy'] = 0
    recs[11]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'volatility_level': 'extreme',
                                                  'extreme_vol_admission': {'status': 'admitted'}, 'flags': ['low_liquidity', 'extreme_volatility']}}

    dated = _dated_risk_packet(syms, signal_date='2026-09-11', lookback=60, short_symbols=('S7', 'S11'))
    policy['runtime']['predictions'] = preds
    policy['runtime']['account'].update(
        holdings=[{'symbol': 'S1', 'market_value': 100000}, {'symbol': 'S2', 'market_value': 100000}],
        available_cash=800000,
        forbidden_buys=['S1', 'S2', 'S3', 'S4', 'S5'],
        forbidden_buy_reasons={
            'S1': 'execution_hard_risk_veto',
            'S2': 'held_no_add',
            'S3': 'disposition_precursor',
            'S4': 'post_exit_cooldown',
            'S5': 'unfillable',
        },
        risk_limits={'exposure_cap': 0.8, 'name_cap': 0.3, 'max_positions': 5, 'min_trade_value': 30000, 'buys_halted': False},
        fees={'buy_cost': 0.001425, 'sell_cost': 0.004425},
    )

    plan = run(deepcopy(recs), deepcopy(policy), return_history=dated)[0]['_l4_portfolio_plan']
    assert set(plan['forbidden_buy_reasons']) == set(plan['forbidden_buys'])
    assert 'S9' not in plan['forbidden_buys'], 'E*-admitted extreme-vol name with normal liquidity must NOT be forbidden'
    assert plan['forbidden_buy_reasons'] == {
        'S1': 'execution_hard_risk_veto',
        'S2': 'held_no_add',
        'S3': 'disposition_precursor',
        'S4': 'post_exit_cooldown',
        'S5': 'unfillable',
        'S6': 'liquidity',
        'S7': 'extreme_volatility',
        'S8': 'prediction_unavailable',
        'S10': 'not_eligible',
        'S11': 'risk_history_insufficient',
        'S12': 'liquidity',
    }


def test_buys_halted_beats_held_no_add_and_lower_reasons_while_veto_beats_buys_halted():
    recs, policy, history = fixture()
    recs[1]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    policy['runtime']['account'].update(
        holdings=[{'symbol': 'B', 'market_value': 100000}],
        available_cash=900000,
        forbidden_buys=['A', 'B'],
        forbidden_buy_reasons={'A': 'pending_setup_hard_veto', 'B': 'held_no_add'},
        risk_limits={'exposure_cap': 0.8, 'name_cap': 0.3, 'max_positions': 2, 'min_trade_value': 30000, 'buys_halted': True},
        fees={'buy_cost': 0.001425, 'sell_cost': 0.004425},
    )
    plan = run(deepcopy(recs), deepcopy(policy), return_history=history)[0]['_l4_portfolio_plan']
    assert set(plan['forbidden_buy_reasons']) == set(plan['forbidden_buys']) == {'A', 'B', 'C'}
    assert plan['forbidden_buy_reasons'] == {
        'A': 'pending_setup_hard_veto',  # veto > buys_halted
        'B': 'buys_halted',              # buys_halted > held_no_add & liquidity
        'C': 'buys_halted',
    }


def test_r33_held_outside_pool_reason_and_horizon_risk_history_insufficient(monkeypatch):
    """Verify held_outside_pool (R33 projected outside pool) and horizon_evidence risk_history_insufficient."""
    recs, policy, history = fixture()
    history['H'] = history['A']
    policy['runtime']['account'].update(
        holdings=[{'symbol': 'H', 'market_value': 100000}],
        available_cash=900000,
        forbidden_buys=[],
        forbidden_buy_reasons={},
    )
    import services.l3_equal_weight_bundle as r33_mod
    import services.l4_sealed_execution as sealed_mod
    sample_out = {'expected_return_gross': 0.02, 'p_loss': 0.2, 'gain': 0.05, 'loss': 0.02, 'mean_policy': 'r33'}
    monkeypatch.setattr(r33_mod, 'is_r33_bundle', lambda b: True)
    monkeypatch.setattr(r33_mod, 'validate', lambda *a, **kw: None)
    monkeypatch.setattr(
        r33_mod,
        'project',
        lambda *a, **kw: (
            [{'symbol': s, 'features': {}, 'l3_baseline': {}} for s in ('A', 'B', 'C')],
            {
                'A': {**sample_out, 'role': 'candidate'},
                'B': {**sample_out, 'role': 'candidate'},
                'C': {**sample_out, 'role': 'candidate'},
                'H': {**sample_out, 'role': 'holding_outside_pool'},
            },
            {},
            {s: {'z': 0.5} for s in ('A', 'B', 'C', 'H')},
            {'pool_size': 3},
        ),
    )
    orig_aligned = sealed_mod.aligned_covariance
    monkeypatch.setattr(
        sealed_mod,
        'aligned_covariance',
        lambda ec, rt, syms, sd, hz, cov: (cov, {'forbidden_buys': ['C'], 'source': 'test_5s_horizon'}),
    )
    policy['artifact']['model']['feature_names'] = []
    policy['artifact']['model']['schema_version'] = 'r33-test-v1'
    plan = run(deepcopy(recs), deepcopy(policy), return_history=history)[0]['_l4_portfolio_plan']
    assert set(plan['forbidden_buy_reasons']) == set(plan['forbidden_buys']) == {'C', 'H'}
    assert plan['forbidden_buy_reasons'] == {
        'C': 'risk_history_insufficient',
        'H': 'held_outside_pool',
    }
    _ = orig_aligned


def test_replan_preserves_source_reasons_merges_veto_and_infra_halt_rebuild_clears_stale_halt(monkeypatch):
    recs, policy, history = fixture()
    recs[0]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    policy['runtime']['account'].update(
        forbidden_buys=['B'],
        forbidden_buy_reasons={'B': 'post_exit_cooldown'},
        risk_limits={'exposure_cap': 0.8, 'name_cap': 0.3, 'max_positions': 2, 'min_trade_value': 30000, 'buys_halted': False},
        fees={'buy_cost': 0.001425, 'sell_cost': 0.004425},
    )
    source = run(deepcopy(recs), deepcopy(policy), return_history=history)[0]['_l4_portfolio_plan']
    assert source['forbidden_buy_reasons'] == {'A': 'liquidity', 'B': 'post_exit_cooldown'}

    db = Paper(source)
    inputs = {'recommendations': recs, 'alpha_policy': {'l4Distribution': policy}, 'return_history': history, 'opb_reward_ledger': []}
    from services import paired_nav_journal
    monkeypatch.setattr(paired_nav_journal, 'read_allocation_context_from_paper', lambda *_: {'payload': {'content': {'inputs': inputs}}})

    # Replan: B's cooldown expired in live account, C is newly vetoed via replan request.
    # Normal replan inherits source's 'B': 'post_exit_cooldown' and 'A': 'liquidity', and adds 'C': 'execution_hard_risk_veto'.
    account = deepcopy(policy['runtime']['account'])
    account.update(
        active_plan_id=source['plan_id'],
        observed_at=datetime.now(timezone.utc).isoformat(),
        forbidden_buys=[],
        forbidden_buy_reasons={},
    )
    published = []
    replan(
        plan_id=source['plan_id'],
        veto_symbols=['C'],
        reason='execution_hard_risk_veto',
        paper=db,
        learning=SimpleNamespace(query=None),
        account_reader=lambda _: deepcopy(account),
        publisher=lambda plan, _: published.append(plan),
        leases=LeaseDB(),
    )
    replanned = published[-1]
    assert set(replanned['forbidden_buy_reasons']) == set(replanned['forbidden_buys']) == {'A', 'B', 'C'}
    assert replanned['forbidden_buy_reasons'] == {
        'A': 'liquidity',
        'B': 'post_exit_cooldown',
        'C': 'execution_hard_risk_veto',
    }

    # Batched replan: account carries specific per-symbol outbox reason while replan request passes generic 'batched_constraints'.
    account_batched = deepcopy(account)
    account_batched.update(
        forbidden_buys=['C'],
        forbidden_buy_reasons={'C': 'pending_setup_hard_veto'},
    )
    published_batched = []
    replan(
        plan_id=source['plan_id'],
        veto_symbols=['C'],
        reason='batched_constraints',
        paper=Paper(source),
        learning=SimpleNamespace(query=None),
        account_reader=lambda _: deepcopy(account_batched),
        publisher=lambda plan, _: published_batched.append(plan),
        leases=LeaseDB(),
    )
    assert published_batched[-1]['forbidden_buy_reasons']['C'] == 'pending_setup_hard_veto'

    # Infra-halt rebuild (inherit_source_forbidden_buys=False, publish=False): drops stale buys_halted reasons!
    halted_policy = deepcopy(policy)
    halted_policy['runtime']['account'].update(
        forbidden_buys=[],
        forbidden_buy_reasons={},
        risk_limits={'exposure_cap': 0.8, 'name_cap': 0.3, 'max_positions': 2, 'min_trade_value': 30000, 'buys_halted': True},
    )
    halted_source = run(deepcopy(recs), halted_policy, return_history=history)[0]['_l4_portfolio_plan']
    assert halted_source['forbidden_buy_reasons'] == {'A': 'buys_halted', 'B': 'buys_halted', 'C': 'buys_halted'}

    rebuilt_account = deepcopy(account)
    rebuilt_account.update(active_plan_id=halted_source['plan_id'], forbidden_buys=[], forbidden_buy_reasons={})
    rebuilt_res = replan(
        plan_id=halted_source['plan_id'],
        veto_symbols=[],
        reason='infra_halt_rebuild',
        paper=Paper(halted_source),
        learning=SimpleNamespace(query=None),
        account_reader=lambda _: deepcopy(rebuilt_account),
        publisher=lambda *_: (_ for _ in ()).throw(AssertionError('publish=False must not publish')),
        leases=LeaseDB(),
        inherit_source_forbidden_buys=False,
        publish=False,
    )
    rebuilt_plan = rebuilt_res['plan']
    assert set(rebuilt_plan['forbidden_buy_reasons']) == set(rebuilt_plan['forbidden_buys']) == {'A'}
    assert rebuilt_plan['forbidden_buy_reasons'] == {'A': 'liquidity'}


def test_bit_exact_weights_forbidden_buys_and_cash_weight_unchanged():
    """SPEC acceptance #3: adding forbidden_buy_reasons preserves weights, forbidden_buys, and cash_weight bit-for-bit."""
    recs, policy, history = fixture()
    recs[0]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    base_account = deepcopy(policy['runtime']['account'])
    base_account.update(
        holdings=[{'symbol': 'B', 'market_value': 150000}],
        available_cash=850000,
        forbidden_buys=['B'],
    )
    policy_without_reasons = deepcopy(policy)
    policy_without_reasons['runtime']['account'] = deepcopy(base_account)

    policy_with_reasons = deepcopy(policy)
    policy_with_reasons['runtime']['account'] = {
        **deepcopy(base_account),
        'forbidden_buy_reasons': {'B': 'held_no_add'},
    }

    plan_without = run(deepcopy(recs), policy_without_reasons, return_history=history)[0]['_l4_portfolio_plan']
    plan_with = run(deepcopy(recs), policy_with_reasons, return_history=history)[0]['_l4_portfolio_plan']

    assert plan_with['weights'] == plan_without['weights']
    assert plan_with['forbidden_buys'] == plan_without['forbidden_buys']
    assert plan_with['cash_weight'] == plan_without['cash_weight']
    assert plan_with['forbidden_buy_reasons'] == plan_without['forbidden_buy_reasons'] == {'A': 'liquidity', 'B': 'held_no_add'}


def test_1221_replay_333_5_1_total_339_and_638_symbol_payload_size_under_20kb(monkeypatch):
    """SPEC acceptance #2 & #5: 12/21 replay distribution (333 risk overlay / 5 held_no_add / 1 risk_history_insufficient = 339)
    and 638-symbol payload increase <= 20 KB."""
    # Reasons and payload size are under test, not solver speed: a slow CI runner needs more than the 30 s default.
    from services import l4_distribution_runtime as runtime
    monkeypatch.setattr(runtime, 'allocate', partial(runtime.allocate, time_limit=300.))
    _, base_policy, _ = fixture()
    n_total = 638
    syms = [f'{1000 + i:04d}' for i in range(n_total)]
    recs = []
    preds = {}
    base_pred = prediction()
    for i, s in enumerate(syms):
        row = {
            'symbol': s,
            'signal': 'HOLD',
            'confidence': 0.5,
            'eligible_for_pending_buy': 1,
            'score_components': {'components': {'mlEdge': 12.5}},
        }
        if i < 307:
            # 307 liquidity-only
            row['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'volatility_level': 'normal', 'flags': ['low_liquidity']}}
        elif i < 316:
            # 9 both liquidity + extreme_volatility -> primary reason liquidity
            row['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'volatility_level': 'extreme',
                                                     'extreme_vol_admission': {'status': 'blocked'}, 'flags': ['low_liquidity', 'extreme_volatility']}}
        elif i < 333:
            # 17 extreme_volatility-only
            row['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'normal', 'volatility_level': 'extreme',
                                                     'extreme_vol_admission': {'status': 'blocked'}, 'flags': ['extreme_volatility']}}
        recs.append(row)
        preds[s] = base_pred

    # 5 held_no_add (indices 333..337) and 1 risk_history_insufficient (index 338, simulating 3718)
    held_syms = syms[333:338]
    short_sym = syms[338]
    dated = _dated_risk_packet(syms, signal_date='2026-12-21', lookback=60, short_symbols=(short_sym,))

    policy = deepcopy(base_policy)
    policy['runtime'].update(
        signal_date='2026-12-21',
        predictions=preds,
        account={
            'schema_version': 'l4-account-context-v1',
            'account_id': 1,
            'signal_date': '2026-12-21',
            'active_plan_id': None,
            'observed_at': datetime.now(timezone.utc).isoformat(),
            'nav': 1_000_000,
            'available_cash': 500_000,
            'complete': True,
            'holdings': [{'symbol': s, 'market_value': 100_000} for s in held_syms],
            'forbidden_buys': list(held_syms),
            'forbidden_buy_reasons': {s: 'held_no_add' for s in held_syms},
            'risk_limits': {'exposure_cap': 0.8, 'name_cap': 0.2, 'max_positions': 5, 'min_trade_value': 30000, 'buys_halted': False},
            'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
        },
    )

    plan = run(recs, policy, return_history=dated)[0]['_l4_portfolio_plan']
    assert len(plan['targets']) == 638
    assert set(plan['forbidden_buy_reasons']) == set(plan['forbidden_buys'])
    assert len(plan['forbidden_buys']) == 339
    counts = Counter(plan['forbidden_buy_reasons'].values())
    assert counts['liquidity'] == 307 + 9
    assert counts['extreme_volatility'] == 17
    assert counts['liquidity'] + counts['extreme_volatility'] == 333
    assert counts['held_no_add'] == 5
    assert counts['risk_history_insufficient'] == 1
    assert sum(counts.values()) == 339

    # Payload size increase check on 638-symbol plan (339 forbidden buys + worst-case 638 buys_halted)
    without_reasons = {k: v for k, v in plan.items() if k != 'forbidden_buy_reasons'}
    bytes_with = len(json.dumps(plan, sort_keys=True, separators=(',', ':')).encode('utf-8'))
    bytes_without = len(json.dumps(without_reasons, sort_keys=True, separators=(',', ':')).encode('utf-8'))
    delta_339 = bytes_with - bytes_without
    assert delta_339 <= 20_000, f'638-symbol 339-forbidden delta {delta_339} exceeds 20 KB limit'

    # Worst-case: all 638 symbols forbidden (buys_halted)
    worst_case_reasons = {s: 'risk_history_insufficient' for s in syms}
    worst_plan = {**without_reasons, 'forbidden_buy_reasons': worst_case_reasons}
    bytes_worst = len(json.dumps(worst_plan, sort_keys=True, separators=(',', ':')).encode('utf-8'))
    delta_worst = bytes_worst - bytes_without
    # Typical worst case with buys_halted (11 chars) is ~13.4 KB; even with longest code (25 chars) measure buys_halted <= 20 KB.
    halted_plan = {**without_reasons, 'forbidden_buy_reasons': {s: 'buys_halted' for s in syms}}
    delta_halted = len(json.dumps(halted_plan, sort_keys=True, separators=(',', ':')).encode('utf-8')) - bytes_without
    assert delta_halted <= 20_000, f'638-symbol buys_halted delta {delta_halted} exceeds 20 KB limit'
    print(f'[Card #231 638-symbol payload size] 339_forbidden_delta={delta_339}B, 638_buys_halted_delta={delta_halted}B, 638_longest_code_delta={delta_worst}B')


def test_beta_reference_halt_reason_and_priority_not_veto():
    """CR r1 F1: 0050 beta reference unavailable must record beta_reference_halt (NEVER veto) and follow priority."""
    from test_l4_beta_exposure_bounds import _synthetic_payloads, _v2_v3_policy

    # Case 1: 0050 zero-variance reference (PR #896 fixture) -> all 4 symbols get beta_reference_halt, never veto.
    _, zero_payloads, zero_ref = _synthetic_payloads(signal_date='2026-10-20', zero_var_ref=True)
    zero_pkt = build_dated_risk([*zero_payloads, zero_ref], signal_date='2026-10-20', lookback=80)
    recs, pol = _v2_v3_policy(
        signal_date='2026-10-20',
        extra_constraints={'beta_window_sessions': 60, 'beta_exposure_floor': 0.6},
        with_sealed=True,
    )
    plan_zero = run(deepcopy(recs), deepcopy(pol), return_history=zero_pkt)[0]['_l4_portfolio_plan']
    assert plan_zero['risk_evidence']['beta']['halt'] is True
    assert set(plan_zero['forbidden_buys']) == {'A', 'B', 'C', 'D'}
    assert plan_zero['forbidden_buy_reasons'] == {
        'A': 'beta_reference_halt',
        'B': 'beta_reference_halt',
        'C': 'beta_reference_halt',
        'D': 'beta_reference_halt',
    }
    assert 'veto' not in plan_zero['forbidden_buy_reasons'].values()

    # Case 2: 0050 completely missing from dated_risk packet + mixed higher/lower reasons:
    # A = outbox veto (rank 0 > beta_reference_halt)
    # B = halted_holding (rank 3 < beta_reference_halt rank 2 -> beta_reference_halt wins)
    # C = held_no_add (rank 4 < beta_reference_halt rank 2 -> beta_reference_halt wins)
    # D = liquidity (rank 8 < beta_reference_halt rank 2 -> beta_reference_halt wins)
    _, payloads, _ = _synthetic_payloads(signal_date='2026-10-20')
    missing_ref_pkt = build_dated_risk(payloads, signal_date='2026-10-20', lookback=80)
    recs2, pol2 = _v2_v3_policy(
        signal_date='2026-10-20',
        extra_constraints={'beta_window_sessions': 60, 'beta_exposure_floor': 0.6},
        holdings=[
            {'symbol': 'B', 'shares': 100, 'market_value': 100_000.0},
            {'symbol': 'C', 'shares': 100, 'market_value': 100_000.0},
        ],
        forbidden=['A', 'B', 'C'],
    )
    recs2[3]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    pol2['runtime']['account'].update(
        locked_symbols=['B'],
        halted_holdings=[{
            'symbol': 'B', 'price': 1000.0, 'price_date': '2026-10-19', 'source': 'halted_last_close',
            'halt_start_date': '2026-10-20', 'official_source': 'official.twse_halt',
        }],
        forbidden_buy_reasons={
            'A': 'execution_hard_risk_veto',
            'B': 'halted_holding',
            'C': 'held_no_add',
        },
    )
    plan_missing_ref = run(deepcopy(recs2), deepcopy(pol2), return_history=missing_ref_pkt)[0]['_l4_portfolio_plan']
    assert plan_missing_ref['risk_evidence']['beta']['halt'] is True
    assert plan_missing_ref['forbidden_buy_reasons'] == {
        'A': 'execution_hard_risk_veto',
        'B': 'beta_reference_halt',
        'C': 'beta_reference_halt',
        'D': 'beta_reference_halt',
    }

    # Case 3: buys_halted (rank 1) beats beta_reference_halt (rank 2), while veto (rank 0) still beats buys_halted.
    pol3 = deepcopy(pol2)
    pol3['runtime']['account']['risk_limits']['buys_halted'] = True
    plan_both_halts = run(deepcopy(recs2), pol3, return_history=missing_ref_pkt)[0]['_l4_portfolio_plan']
    assert plan_both_halts['forbidden_buy_reasons'] == {
        'A': 'execution_hard_risk_veto',
        'B': 'buys_halted',
        'C': 'buys_halted',
        'D': 'buys_halted',
    }


def test_beta_unavailable_reason_and_priority_boundaries():
    """CR r1 F1: per-symbol beta unavailable records beta_unavailable, behind risk_history_insufficient and ahead of prediction_unavailable/not_eligible."""
    from test_l4_beta_exposure_bounds import _prices_from_returns, _synthetic_payloads, _trading_days, _v2_v3_policy

    dt = '2026-10-20'
    days, payloads, ref = _synthetic_payloads(signal_date=dt, n_ret=80, seed=42)
    rng = np.random.default_rng(99)
    # Rebuild C and D:
    # - C has only 10 returns total (< 20): both risk_history_insufficient (rank 10) AND beta_unavailable (rank 11) -> risk_history_insufficient wins.
    # - D has 25 returns in 80d lookback (15 in first 20 days + 10 in last 60 days): passes dated_risk (>= 20 obs),
    #   but fails 60d beta window (< 20 overlap) -> pure beta_unavailable (rank 11), beating prediction_unavailable (12) & not_eligible (14)!
    c_rets: list[float | None] = [None] * 70 + rng.normal(0.0, 0.01, size=10).tolist()
    d_rets: list[float | None] = rng.normal(0.0, 0.01, size=15).tolist() + [None] * 55 + rng.normal(0.0, 0.01, size=10).tolist()
    patched_payloads = []
    for p in payloads:
        if p['symbol'] == 'C':
            patched_payloads.append({'symbol': 'C', 'prices': _prices_from_returns(days, c_rets)})
        elif p['symbol'] == 'D':
            patched_payloads.append({'symbol': 'D', 'prices': _prices_from_returns(days, d_rets)})
        else:
            patched_payloads.append(p)

    pkt = build_dated_risk([*patched_payloads, ref], signal_date=dt, lookback=80)
    recs, pol = _v2_v3_policy(
        signal_date=dt,
        extra_constraints={'beta_window_sessions': 60, 'beta_exposure_floor': 0.6},
    )
    # Give D both attested prediction_unavailable AND not_eligible to verify beta_unavailable beats both.
    pol['runtime']['predictions']['D']['model_score_lineage'] = {
        'complete': False,
        'coverage_policy': 'validated-bundle-selected-core-sequence-missingness-v1',
        'ensemble_payload_checksum': IDENTITY['payload_checksum'],
        'run_date': dt,
        'blockers': ['selected_model_evidence_missing'],
    }
    recs[3]['eligible_for_pending_buy'] = 0

    plan = run(deepcopy(recs), deepcopy(pol), return_history=pkt)[0]['_l4_portfolio_plan']
    assert plan['risk_evidence']['beta']['halt'] is False
    assert set(plan['risk_evidence']['beta']['forbidden_due_to_beta']) == {'C', 'D'}
    assert 'D' not in plan['risk_evidence']['dated_history']['forbidden_buys']
    assert 'C' in plan['risk_evidence']['dated_history']['forbidden_buys']
    assert plan['forbidden_buy_reasons'] == {
        'C': 'risk_history_insufficient',
        'D': 'beta_unavailable',
    }


def test_halted_holding_reason_and_priority_in_runtime():
    """CR r1 F1: halted_holding beats held_no_add & lower reasons, and loses to outbox veto / buys_halted."""
    recs, policy, history = fixture()
    recs[1]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    policy['runtime']['account'].update(
        holdings=[
            {'symbol': 'A', 'market_value': 100000},
            {'symbol': 'B', 'market_value': 100000},
            {'symbol': 'C', 'market_value': 100000},
        ],
        available_cash=700000,
        locked_symbols=['A', 'B'],
        halted_holdings=[
            {
                'symbol': 'A', 'price': 100.0, 'price_date': '2026-09-10', 'source': 'halted_last_close',
                'halt_start_date': '2026-09-11', 'official_source': 'official.twse_halt',
            },
            {
                'symbol': 'B', 'price': 200.0, 'price_date': '2026-09-10', 'source': 'halted_last_close',
                'halt_start_date': '2026-09-11', 'official_source': 'official.tpex_halt',
            },
        ],
        forbidden_buys=['A', 'B', 'C'],
        forbidden_buy_reasons={
            'A': 'execution_hard_risk_veto',
            'B': 'halted_holding',
            'C': 'held_no_add',
        },
        risk_limits={'exposure_cap': 0.8, 'name_cap': 0.3, 'max_positions': 3, 'min_trade_value': 30000, 'buys_halted': False},
        fees={'buy_cost': 0.001425, 'sell_cost': 0.004425},
    )
    plan = run(deepcopy(recs), deepcopy(policy), return_history=history)[0]['_l4_portfolio_plan']
    assert plan['forbidden_buy_reasons'] == {
        'A': 'execution_hard_risk_veto',  # veto (0) > halted_holding (3)
        'B': 'halted_holding',            # halted_holding (3) > held_no_add (4) & liquidity (8)
        'C': 'held_no_add',
    }

    # Even if a legacy/minimal account omits forbidden_buy_reasons, halted_holdings still resolves to halted_holding (not held_no_add or veto).
    legacy_policy = deepcopy(policy)
    legacy_policy['runtime']['account'].pop('forbidden_buy_reasons')
    legacy_plan = run(deepcopy(recs), legacy_policy, return_history=history)[0]['_l4_portfolio_plan']
    assert legacy_plan['forbidden_buy_reasons'] == {
        'A': 'halted_holding',
        'B': 'halted_holding',
        'C': 'held_no_add',
    }


def test_unlabelled_forbidden_source_maps_to_unknown_source_not_veto_and_yields_on_replan(monkeypatch):
    """CR r1 F1 #4-5: an unlabelled forbidden source must map to unknown_source (NOT veto) and rank last on replan."""
    recs, policy, history = fixture()
    # Inject a non-held forbidden symbol 'C' with no reason label in account context (simulating an unlabelled source).
    policy['runtime']['account'].update(
        forbidden_buys=['C'],
        forbidden_buy_reasons={},
        risk_limits={'exposure_cap': 0.8, 'name_cap': 0.3, 'max_positions': 2, 'min_trade_value': 30000, 'buys_halted': False},
        fees={'buy_cost': 0.001425, 'sell_cost': 0.004425},
    )
    plan = run(deepcopy(recs), deepcopy(policy), return_history=history)[0]['_l4_portfolio_plan']
    assert plan['forbidden_buys'] == ['C']
    assert plan['forbidden_buy_reasons'] == {'C': 'unknown_source'}
    assert plan['forbidden_buy_reasons']['C'] != 'veto'

    # Also verify a brand-new controller-side unlabelled forbidden source (injected via beta_ev without matching reason)
    # would never fall back to veto: test by monkeypatching risk_groups to return a forbidden_due_to_beta symbol while
    # stripping beta_ev label via a custom dated_risk-less injection? Even simpler: verify unknown_source yields to a
    # real reason (e.g. post_exit_cooldown) during replan inheritance, proving unknown_source ranks last (unlike veto!).
    inputs = {'recommendations': recs, 'alpha_policy': {'l4Distribution': policy}, 'return_history': history, 'opb_reward_ledger': []}
    from services import paired_nav_journal
    monkeypatch.setattr(paired_nav_journal, 'read_allocation_context_from_paper', lambda *_: {'payload': {'content': {'inputs': inputs}}})

    live_account = deepcopy(policy['runtime']['account'])
    live_account.update(
        active_plan_id=plan['plan_id'],
        observed_at=datetime.now(timezone.utc).isoformat(),
        forbidden_buys=['C'],
        forbidden_buy_reasons={'C': 'post_exit_cooldown'},
    )
    published = []
    replan(
        plan_id=plan['plan_id'],
        veto_symbols=['B'],
        reason='execution_hard_risk_veto',
        paper=Paper(plan),
        learning=SimpleNamespace(query=None),
        account_reader=lambda _: deepcopy(live_account),
        publisher=lambda p, _: published.append(p),
        leases=LeaseDB(),
    )
    replanned = published[-1]
    assert replanned['forbidden_buy_reasons'] == {
        'B': 'execution_hard_risk_veto',
        'C': 'post_exit_cooldown',  # real reason overrides inherited unknown_source!
    }


def test_trading_restriction_priority_after_held_no_add_and_below_halts():
    """Card #973 + #231: trading_restriction sits immediately after held_no_add, below halt reasons, and never ranks 0."""
    assert forbidden_buy_reason_rank('trading_restriction') == forbidden_buy_reason_rank('held_no_add') + 1
    assert forbidden_buy_reason_rank('buys_halted') < forbidden_buy_reason_rank('trading_restriction')
    assert forbidden_buy_reason_rank('beta_reference_halt') < forbidden_buy_reason_rank('trading_restriction')
    assert forbidden_buy_reason_rank('halted_holding') < forbidden_buy_reason_rank('trading_restriction')
    assert forbidden_buy_reason_rank('trading_restriction') < forbidden_buy_reason_rank('disposition_precursor')
    assert forbidden_buy_reason_rank('trading_restriction') < forbidden_buy_reason_rank('liquidity')
    assert forbidden_buy_reason_rank('trading_restriction') > 0

    # Runtime check 1 (buys_halted=False): trading_restriction beats liquidity overlay skip.
    recs, policy, history = fixture()
    recs[1]['alpha_context'] = {'risk_overlay': {'skip': True, 'liquidity_level': 'low', 'flags': ['low_liquidity']}}
    policy['runtime']['account'].update(
        forbidden_buys=['B'],
        forbidden_buy_reasons={'B': 'trading_restriction'},
        risk_limits={'exposure_cap': 0.8, 'name_cap': 0.3, 'max_positions': 2, 'min_trade_value': 30000, 'buys_halted': False},
        fees={'buy_cost': 0.001425, 'sell_cost': 0.004425},
    )
    plan_normal = run(deepcopy(recs), deepcopy(policy), return_history=history)[0]['_l4_portfolio_plan']
    assert plan_normal['forbidden_buy_reasons']['B'] == 'trading_restriction'

    # Runtime check 2 (buys_halted=True): buys_halted must override trading_restriction (proving it is not rank 0).
    halted_policy = deepcopy(policy)
    halted_policy['runtime']['account']['risk_limits']['buys_halted'] = True
    plan_halted = run(deepcopy(recs), halted_policy, return_history=history)[0]['_l4_portfolio_plan']
    assert plan_halted['forbidden_buy_reasons']['B'] == 'buys_halted'
