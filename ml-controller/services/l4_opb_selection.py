"""Policy v2: risk owns the envelope, OPB learns relative arms from replays.

OPB v2 (`l4-opb-relative-arms-v2`): every arm is a fraction of the risk
envelope, so no arm can be clipped into another. Selection reads the
full-information arm-replay ledger: an arm leaves base only when its decayed
paired edge over base minus its HAC standard error is positive.

OPB v3 (`l4-opb-selection-arms-v3`): risk owns the exposure; an arm may not
scale it. Arms differ only in how the allocator selects and weights names
(name concentration, risk aversion, ridge, cluster and sector caps, turnover).
The reward is exposure-normalized (each arm's return per unit of invested
weight, at base's exposure, minus base), so a market move no longer rewards a
smaller book. An arm leaves base only when its decayed edge minus a calibrated
critical value times its HAC standard error is positive; the critical value
controls the family-wise false-leave rate over all arms by simulation of the
same estimator on overlapping five-session null series.

Both: no exploration bonus, no prior samples, no string tie-break, and no
reward from another L3 or allocator identity (the context keys the ledger).
"""
from __future__ import annotations

from copy import deepcopy
from datetime import date
from functools import lru_cache
import math
import re
import sys

import numpy as np

from services.l4_distribution import digest, finite

POLICY_SCHEMA = 'l4-distribution-policy-v2'
OPB_SCHEMA = 'l4-opb-relative-arms-v2'
# Objective-only entry/reduce cost semantics; both are part of the policy identity.
SINGLE_SIDE_COST = 'single_side_v1'  # each trade leg pays its own fee (the v1 objective)
ROUND_TRIP_COST = 'entry_round_trip_v1'  # entry pays buy+sell once, a later reduction pays 0
COST_OBJECTIVES = (SINGLE_SIDE_COST, ROUND_TRIP_COST)
LEDGER_SCHEMA = 'l4-opb-arm-replay-v1'
REWARD_SCOPE = 'full_information_arm_replay_paired_with_base'
OPB_SCHEMA_V3 = 'l4-opb-selection-arms-v3'
LEDGER_SCHEMA_V2 = 'l4-opb-arm-replay-v2'
LEDGER_SCHEMA_V3 = 'l4-opb-arm-replay-v3'
# One row per (signal day, arm, session of the five-session hold). The piece is the
# session's contribution to the five-session label (entry open -> exit close sums
# exactly; entry/rebalance cost on session 1). delta = arm_piece * base_exposure /
# arm_exposure - base_piece. Selection regresses the session-averaged delta on the
# same session's market-proxy piece and tests the intercept: return per unit of invested
# weight, net of market beta, i.e. selection and weighting, not exposure timing.
REWARD_EXPOSURE_NORMALIZED = 'exposure_normalized_market_neutral_daily_v1'
# Execution-aware v3 reward (O4): entry gate + intraday exit rules (E1-E5, E7) over
# PIT exit window H = exit.swingMaxHoldSessions + 1 (bounded by MAX_EXIT_WINDOW).
REWARD_EXECUTION_AWARE = 'execution_aware_exposure_normalized_market_neutral_daily_v1'
V3_REWARDS = (REWARD_EXPOSURE_NORMALIZED, REWARD_EXECUTION_AWARE)
# Engineering upper bound on PIT exit_window (CHECK(exit_window BETWEEN 1 AND 20)).
MAX_EXIT_WINDOW = 20
# Market proxy of the v3 reward (its piece in the market-neutral regression, and the
# replay's session calendar): KV trading:config l4Distribution.opb.market_proxy, owner
# trading:config, never searched by Optuna (config/kv/manifest.json). This is the
# schema default when the field is absent; an explicit value equal to it is the same
# policy, so neither the ledger context nor the approved policy identity moves.
MARKET_PROXY_DEFAULT = '0050'
# TW ETF codes only (00 + 2-4 digits): the five-session label calendar
# (forward_net_return) stays on 0050, and a single stock's halt days would put the
# replay calendar out of step with it.
MARKET_PROXY_PATTERN = r'00[0-9]{2,4}'
# Row kinds of the v2 ledger. Only `live_context` rows are unconditional evidence;
# the other two count only when the policy's own KV switch admits them.
ROW_LIVE = 'live_context'
ROW_COUNTERFACTUAL_INERT = 'counterfactual_inert'
ROW_CUTOVER_WARM_START = 'cutover_warm_start'
ROW_KINDS = (ROW_LIVE, ROW_COUNTERFACTUAL_INERT, ROW_CUTOVER_WARM_START)
# v3 arms override allocator selection parameters only. Exposure and the
# single-name cap stay with risk (a smaller name cap would shrink a 5-slot book).
# OT-3 (#871): adds score_weighting ("family_equal") and max_per_sector (bounded by
# trading:risk_config.position.maxPerSectorRange; absent range = current maxPerSector only).
PRIOR_SCHEMA = 'l4-opb-prior-v1'
LIVE_BLEED_GUARD_K_MAX = 10.0
SCORE_WEIGHTING_SCHEMES = ('family_equal',)
_HEX64 = re.compile(r'^[0-9a-f]{64}$')
V3_ARM_KEYS = ('risk_aversion', 'l2_penalty', 'max_cluster_weight', 'sector_concentration_cap', 'turnover_penalty',
               'score_weighting', 'max_per_sector')
V3_CONFIG_KEYS = frozenset({'schema_version', 'enabled', 'reward_window_observations', 'reward_half_life_observations',
    'arms', 'migration', 'approved_policy_identity', 'reward', 'family_error_rate', 'critical_value_simulations',
    'inert_counterfactual', 'cutover_warm_start', 'hac_lag_sessions', 'min_exposure_ratio', 'market_proxy',
    'arm_reference_exposure_cap', 'prior', 'score_weighting_calibrations'})
# D1b (Wei 2026-12-08): the v3 objective per unit of exposure is mu'x - (ra*E) x'Sigma x and
# name_cap scales with E, so an arm's fixed risk_aversion / l2_penalty is a different
# rule under every risk light. With KV trading:config l4Distribution.opb.
# arm_reference_exposure_cap = E_ref (owner trading:config, never searched by Optuna), every
# challenger's effective risk_aversion / l2_penalty (its own override or the value it
# inherits from base) is the value at E_ref and is scaled by E_ref/E at the plan's
# exposure cap E > 0, so the arm's ra*E is the same rule under every light. Base keeps
# its raw values. Absent: no scaling (the pre-D1b arms); there is no code default.
ARM_EXPOSURE_NORMALIZED_KEYS = ('risk_aversion', 'l2_penalty')
# Fixed simulation stream: the critical value is a pure function of its inputs,
# so a replayed plan reproduces the same choice. Not a trading parameter.
CRITICAL_VALUE_SEED = 20261124
# Monte Carlo runs in chunks of at most this many cells (paths x arms x sessions:
# bounded memory in the plan path); simulations x arms x window above the cell
# budget is rejected at validation.
CRITICAL_VALUE_CHUNK_CELLS = 2_000_000
MAX_SIMULATION_CELLS = 60_000_000
# Five-session label contract (five_session_gross_decimal): open d+1 -> close d+5.
HORIZON_SESSIONS = 5
# Degrees of freedom the market-neutral regression spends: alpha (intercept) and beta
# (market slope). An estimate needs more effective sessions than HAC lag + these two
# (market_neutral_edge, critical_value). A mathematical bound, not a trading parameter:
# no KV entry.
REGRESSION_PARAMETERS = 2
# An arm row whose replayed book (targets and pre-trade holdings, NAV fractions) matches
# base's row of the same signal day and session within this absolute tolerance per name
# is the same book: its delta is exactly 0, not the ~1e-19 residue of
# arm_piece*E_b/E_a - base_piece. Identical solves agree to the last bit (12/07 ledger:
# max |w_arm - w_base| = 0); 1e-12 of NAV is far below one share at any NAV the
# account holds and five orders below WEIGHT_SUPPORT (1e-7), so no book that trades
# differently is absorbed. Numerical, not a trading parameter: no KV entry.
IDENTICAL_BOOK_TOLERANCE = 1e-12

ALLOCATOR_KEYS = frozenset({'alpha_strength', 'risk_aversion', 'turnover_penalty', 'l2_penalty',
    'max_cluster_weight', 'cluster_edge_threshold', 'cluster_threshold_quantile',
    'sector_concentration_cap', 'covariance_horizon_sessions',
    'return_history_lookback_sessions', 'cost_objective'})
ENVELOPE_KEYS = frozenset({'exposure_cap', 'name_cap', 'max_positions', 'min_weight', 'buy_cost', 'sell_cost'})
# Policy-only keys the optimizer never receives.
NON_OPTIMIZER_KEYS = frozenset({'return_history_lookback_sessions', 'cost_objective'})


def market_proxy(policy):
    """The v3 market proxy of an l4Distribution policy (or its opb block); fail closed."""
    import re
    config = (policy.get('opb') if 'opb' in policy else policy) or {}
    value = config.get('market_proxy', MARKET_PROXY_DEFAULT)
    if not isinstance(value, str) or not re.fullmatch(MARKET_PROXY_PATTERN, value):
        raise ValueError('l4_distribution_opb_market_proxy_invalid')
    return value


def arm_reference_exposure_cap(policy):
    """E_ref of an l4Distribution policy (or its opb block), or None when D1b is off; fail closed."""
    config = (policy.get('opb') if 'opb' in policy else policy) or {}
    if 'arm_reference_exposure_cap' not in config:
        return None
    value = config['arm_reference_exposure_cap']
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value <= 1:
        raise ValueError('l4_distribution_opb_v3_arm_reference_exposure_cap_invalid')
    return float(value)


def canonical_opb(config):
    """The opb block as identities see it: a market proxy equal to the default is the
    same as an absent one (writing the default into KV later moves nothing)."""
    if isinstance(config, dict) and config.get('market_proxy') == MARKET_PROXY_DEFAULT:
        return {k: v for k, v in config.items() if k != 'market_proxy'}
    return config


def canonical_policy(policy):
    """canonical_opb applied to a whole l4Distribution policy (other fields untouched)."""
    if isinstance(policy, dict) and isinstance(policy.get('opb'), dict) and canonical_opb(policy['opb']) is not policy['opb']:
        return {**policy, 'opb': canonical_opb(policy['opb'])}
    return policy


def is_v2(policy):
    return (policy or {}).get('policy_schema') == POLICY_SCHEMA


def allocator_return_history_lookback(l4_policy):
    """The v2 L4 policy owns its risk window; v1 (S) is retired and fails closed."""
    if is_v2(l4_policy):
        return validate_constraints(l4_policy['constraints'])['return_history_lookback_sessions']
    raise ValueError('l4_policy_v1_retired')


def validate_constraints(constraints):
    if not isinstance(constraints, dict) or set(constraints) - ALLOCATOR_KEYS:
        raise ValueError('l4_policy_v2_constraints_not_allocator_owned')
    if constraints.get('cost_objective') not in COST_OBJECTIVES:
        raise ValueError('l4_policy_v2_cost_objective_invalid')
    lookback = constraints.get('return_history_lookback_sessions')
    if type(lookback) is not int or not 60 <= lookback <= 504:
        raise ValueError('l4_policy_v2_lookback_invalid')
    if finite(constraints.get('risk_aversion'), 'risk_aversion') < 0:
        raise ValueError('l4_policy_v2_risk_aversion_invalid')
    # NEW-H1f: the v2 policy is the only owner of the objective knobs; each must be written out.
    for key in ('alpha_strength', 'turnover_penalty', 'l2_penalty'):
        if finite(constraints.get(key), key) < 0:
            raise ValueError('l4_policy_v2_' + key + '_invalid')
    return constraints


def min_weight_for_value(min_trade_value, nav):
    """Smallest weight whose IEEE-754 double product with nav reaches min_trade_value.

    Mirrors worker/src/lib/riskPositionSizing.ts (riskNameCap floor): when min_trade_value / nav
    rounds down so floor * nav < min_trade_value (e.g. 30000 / 946458.33 * 946458.33 ==
    29999.999999999996), nudge upward by 1 + eps so Worker's strict `budget < minPosVal` check
    never blocks an exact-minimum plan target as `allocator_budget_below_min`.
    """
    min_value = finite(min_trade_value, 'min_trade')
    nav_value = finite(nav, 'nav')
    if nav_value <= 0:
        raise ValueError('l4_distribution_account_value_invalid')
    if min_value <= 0:
        return min_value / nav_value
    floor = min_value / nav_value
    if floor * nav_value < min_value:
        bumped = floor * (1.0 + sys.float_info.epsilon)
        floor = 1.0 if min_value <= nav_value and bumped > 1.0 else bumped
    return floor


def risk_envelope(account, nav):
    """The account risk limits and fees are the only envelope owner."""
    hard, fees = account.get('risk_limits'), account.get('fees')
    if not hard or not fees:
        raise ValueError('l4_distribution_canonical_risk_context_missing')
    envelope = {'exposure_cap': finite(hard['exposure_cap'], 'risk_exposure'),
        'name_cap': finite(hard['name_cap'], 'risk_name'),
        'max_positions': hard['max_positions'],
        'min_weight': min_weight_for_value(hard['min_trade_value'], nav),
        'buy_cost': finite(fees['buy_cost'], 'buy_cost'), 'sell_cost': finite(fees['sell_cost'], 'sell_cost')}
    if (not 0 <= envelope['exposure_cap'] <= 1 or not 0 <= envelope['name_cap'] <= 1
            or type(envelope['max_positions']) is not int or envelope['max_positions'] < 1
            or not 0 <= envelope['min_weight'] or not 0 <= envelope['buy_cost'] < 1
            or not 0 <= envelope['sell_cost'] < 1):
        raise ValueError('l4_distribution_risk_envelope_invalid')
    return envelope


def objective_costs(buy_costs, sell_costs, cost_objective):
    """(entry, reduce) objective costs; None keeps the single-side v1 objective."""
    if cost_objective == SINGLE_SIDE_COST:
        return None
    if cost_objective != ROUND_TRIP_COST:
        raise ValueError('l4_policy_v2_cost_objective_invalid')
    # Entry pays the full round trip once; a later reduction pays nothing.
    entry = [b + s for b, s in zip(buy_costs, sell_costs, strict=True)]
    return entry, [0.] * len(entry)


def is_v3(policy):
    return ((policy or {}).get('opb') or {}).get('schema_version') == OPB_SCHEMA_V3


def is_exec_aware_reward(policy):
    return is_v3(policy) and ((policy or {}).get('opb') or {}).get('reward') == REWARD_EXECUTION_AWARE


def _unit_interval(value, field):
    number = finite(value, field)
    if not 0 < number <= 1:
        raise ValueError('l4_distribution_opb_v3_arm_invalid:' + field)
    return number


def _non_negative(value, field):
    number = finite(value, field)
    if number < 0:
        raise ValueError('l4_distribution_opb_v3_arm_invalid:' + field)
    return number


def _score_weighting(value, field):
    if not isinstance(value, str) or value not in SCORE_WEIGHTING_SCHEMES:
        raise ValueError('l4_distribution_opb_v3_arm_invalid:' + field)
    return value


def _positive_int(value, field):
    if type(value) is not int or value < 1:
        raise ValueError('l4_distribution_opb_v3_arm_invalid:' + field)
    return value


V3_ARM_VALIDATORS = {'risk_aversion': _non_negative, 'l2_penalty': _non_negative,
                     'max_cluster_weight': _unit_interval, 'sector_concentration_cap': _unit_interval,
                     'turnover_penalty': _non_negative, 'score_weighting': _score_weighting,
                     'max_per_sector': _positive_int}


def validate_prior(prior):
    """Validate KV trading:config.l4Distribution.opb.prior (l4-opb-prior-v1).

    Structural validation only: a reward mismatch against opb.reward, an
    `arm_reference_exposure_cap` mismatch against opb.arm_reference_exposure_cap,
    or an `evidence_through` date not strictly before `signal_date` is intentionally
    allowed through schema validation so selection fails closed by ignoring the
    prior and recording the exact rejection reason instead of aborting the daily plan.
    """
    required = {
        'schema', 'evidence_sha256', 'evidence_through', 'reward',
        'arm_reference_exposure_cap', 'allocator_note', 'equivalent_sessions',
        'live_bleed_guard_k', 'arms',
    }
    if not isinstance(prior, dict) or set(prior) != required:
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    if prior['schema'] != PRIOR_SCHEMA:
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    if not isinstance(prior['evidence_sha256'], str) or _HEX64.fullmatch(prior['evidence_sha256']) is None:
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    et = prior['evidence_through']
    if not isinstance(et, str) or len(et) != 10:
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    try:
        if date.fromisoformat(et).isoformat() != et:
            raise ValueError('l4_distribution_opb_v3_prior_invalid')
    except ValueError:
        raise ValueError('l4_distribution_opb_v3_prior_invalid') from None
    if not isinstance(prior['reward'], str) or not prior['reward'].strip():
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    eref = prior['arm_reference_exposure_cap']
    if isinstance(eref, bool) or not isinstance(eref, (int, float)) or not math.isfinite(eref) or not 0 < eref <= 1:
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    if not isinstance(prior['allocator_note'], str) or not prior['allocator_note'].strip():
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    eq = prior['equivalent_sessions']
    if type(eq) is not int or not 1 <= eq <= 10_000:
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    guard_k = prior['live_bleed_guard_k']
    if (isinstance(guard_k, bool) or not isinstance(guard_k, (int, float))
            or not math.isfinite(guard_k) or not 0 < guard_k <= LIVE_BLEED_GUARD_K_MAX):
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    arms = prior['arms']
    if not isinstance(arms, dict):
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    for arm_digest, entry in arms.items():
        if not isinstance(arm_digest, str) or _HEX64.fullmatch(arm_digest) is None or not isinstance(entry, dict):
            raise ValueError('l4_distribution_opb_v3_prior_invalid')
        if set(entry) != {'mean', 'standard_error', 'sessions', 'residual_std'}:
            raise ValueError('l4_distribution_opb_v3_prior_invalid')
        mean = entry['mean']
        se = entry['standard_error']
        sessions = entry['sessions']
        rs = entry['residual_std']
        if (isinstance(mean, bool) or not isinstance(mean, (int, float)) or not math.isfinite(mean)
                or isinstance(se, bool) or not isinstance(se, (int, float)) or not math.isfinite(se) or se <= 0
                or type(sessions) is not int or sessions < 1
                or isinstance(rs, bool) or not isinstance(rs, (int, float)) or not math.isfinite(rs) or rs <= 0):
            raise ValueError('l4_distribution_opb_v3_prior_invalid')
    return prior


def check_score_weighting_calibrations_against_ensemble(
    calibrations,
    *,
    model_order,
    source_calibration_checksum,
    variant,
):
    """Verify every sealed score_weighting calibration matches the active R33 ensemble's
    model_order, variant, and source_calibration_checksum (SPEC §8 #6 / CR r1 F2)."""
    validate_score_weighting_calibrations(calibrations)
    roster = list(model_order)
    for scheme, cal in sorted(calibrations.items()):
        if list(cal.get('model_order') or ()) != roster:
            raise ValueError('l4_distribution_opb_v3_score_weighting_roster_mismatch:' + scheme)
        if cal.get('variant') != variant:
            raise ValueError('l4_distribution_opb_v3_score_weighting_variant_mismatch:' + scheme)
        if (cal.get('inputs') or {}).get('source_calibration_checksum') != source_calibration_checksum:
            raise ValueError('l4_distribution_opb_v3_score_weighting_source_mismatch:' + scheme)
    return calibrations


def validate_score_weighting_calibrations(calibrations):
    """Validate optional opb.score_weighting_calibrations (scheme -> sealed hinge payload)."""
    if not isinstance(calibrations, dict) or not calibrations or set(calibrations) - set(SCORE_WEIGHTING_SCHEMES):
        raise ValueError('l4_distribution_opb_v3_score_weighting_calibrations_invalid')
    from services.r33_crossfit_serving import HINGE_SCHEMA, validate_serving
    for scheme, payload in calibrations.items():
        if not isinstance(payload, dict) or payload.get('schema_version') != HINGE_SCHEMA:
            raise ValueError('l4_distribution_opb_v3_score_weighting_calibrations_invalid')
        try:
            validate_serving(payload)
        except ValueError as exc:
            raise ValueError('l4_distribution_opb_v3_score_weighting_calibrations_invalid') from exc
        if (payload.get('inputs') or {}).get('score_weighting') != scheme:
            raise ValueError('l4_distribution_opb_v3_score_weighting_calibrations_invalid')
    return calibrations


def max_per_sector_bounds(risk_limits):
    """Allowed [lo, hi] for arm max_per_sector from trading:risk_config.position.

    Absent max_per_sector_range => only the current max_per_sector value is allowed (SPEC §2).
    """
    if not isinstance(risk_limits, dict):
        return None
    base_cap = risk_limits.get('max_per_sector')
    if base_cap is not None and (type(base_cap) is not int or base_cap < 1):
        raise ValueError('l4_distribution_opb_max_per_sector_range_invalid')
    if 'max_per_sector_range' not in risk_limits or risk_limits['max_per_sector_range'] is None:
        return None if base_cap is None else (base_cap, base_cap)
    raw = risk_limits['max_per_sector_range']
    if (not isinstance(raw, (list, tuple)) or len(raw) != 2
            or type(raw[0]) is not int or type(raw[1]) is not int
            or raw[0] < 1 or raw[0] > raw[1]):
        raise ValueError('l4_distribution_opb_max_per_sector_range_invalid')
    if base_cap is not None and not raw[0] <= base_cap <= raw[1]:
        raise ValueError('l4_distribution_opb_max_per_sector_range_invalid')
    return (raw[0], raw[1])


def arm_definition_v3(arm):
    """Only the overrides an arm declares; base declares none."""
    if set(arm) - {'id', *V3_ARM_KEYS}:
        raise ValueError('l4_distribution_opb_forbidden_override')
    return {key: V3_ARM_VALIDATORS[key](arm[key], key) for key in V3_ARM_KEYS if key in arm}


def policy_arm_definition(policy, arm):
    return arm_definition_v3(arm) if is_v3(policy) else arm_definition(arm)


def arm_definition(arm):
    body = {'exposure_fraction': finite(arm.get('exposure_fraction', 1.), 'opb_exposure_fraction'),
            'name_fraction': finite(arm.get('name_fraction', 1.), 'opb_name_fraction')}
    if 'risk_aversion' in arm:
        body['risk_aversion'] = finite(arm['risk_aversion'], 'opb_risk_aversion')
    if (not 0 < body['exposure_fraction'] <= 1 or not 0 < body['name_fraction'] <= 1
            or body.get('risk_aversion', 0.) < 0):
        raise ValueError('l4_distribution_opb_arm_outside_envelope')
    return body


def validate_v3_config(config):
    """The v3 knobs are explicit KV fields; none has a code default."""
    if set(config) - V3_CONFIG_KEYS:
        raise ValueError('l4_distribution_opb_unknown_field')
    reward = config.get('reward')
    if reward not in V3_REWARDS:
        raise ValueError('l4_distribution_opb_v3_reward_invalid')
    market_proxy(config)
    arm_reference_exposure_cap(config)
    alpha = config.get('family_error_rate')
    if isinstance(alpha, bool) or not isinstance(alpha, (int, float)) or not 0 < alpha <= .5:
        raise ValueError('l4_distribution_opb_v3_family_error_rate_invalid')
    lag = config.get('hac_lag_sessions')
    max_lag = MAX_EXIT_WINDOW - 1 if reward == REWARD_EXECUTION_AWARE else 10
    if type(lag) is not int or not 0 <= lag <= max_lag:
        raise ValueError('l4_distribution_opb_v3_hac_lag_invalid')
    simulations = config.get('critical_value_simulations')
    if type(simulations) is not int or not 1000 <= simulations <= 200000:
        raise ValueError('l4_distribution_opb_v3_simulations_invalid')
    ratio = config.get('min_exposure_ratio')
    if isinstance(ratio, bool) or not isinstance(ratio, (int, float)) or not 0 < ratio <= 1:
        raise ValueError('l4_distribution_opb_v3_min_exposure_ratio_invalid')
    if config['critical_value_simulations'] * len(config.get('arms') or ()) * config['reward_window_observations'] > MAX_SIMULATION_CELLS:
        raise ValueError('l4_distribution_opb_v3_simulation_budget_exceeded')
    inert = config.get('inert_counterfactual')
    keys = ('reference_exposure_cap', 'reference_name_cap')
    if (not isinstance(inert, dict) or set(inert) != {'enabled', *keys}
            or not isinstance(inert['enabled'], bool)):
        raise ValueError('l4_distribution_opb_v3_inert_counterfactual_invalid')
    if inert['enabled']:
        if any(isinstance(inert[k], bool) or not isinstance(inert[k], (int, float)) or not 0 < inert[k] <= 1
               for k in keys) or inert['reference_name_cap'] > inert['reference_exposure_cap']:
            raise ValueError('l4_distribution_opb_v3_inert_counterfactual_invalid')
    elif any(inert[k] is not None for k in keys):
        raise ValueError('l4_distribution_opb_v3_inert_counterfactual_invalid')
    warm = config.get('cutover_warm_start')
    if (not isinstance(warm, dict) or set(warm) != {'enabled', 'max_observations'}
            or not isinstance(warm['enabled'], bool) or type(warm['max_observations']) is not int
            or not 0 <= warm['max_observations'] <= config['reward_window_observations']):
        raise ValueError('l4_distribution_opb_v3_cutover_warm_start_invalid')
    if 'prior' in config:
        validate_prior(config['prior'])
    if 'score_weighting_calibrations' in config:
        validate_score_weighting_calibrations(config['score_weighting_calibrations'])


def validate_arms(policy):
    """Validate the OPB block (v2 or v3) and every arm, dormant ones too."""
    config = policy.get('opb') or {}
    v3 = config.get('schema_version') == OPB_SCHEMA_V3
    if config.get('schema_version') != OPB_SCHEMA and not v3:
        raise ValueError('l4_distribution_opb_schema_invalid')
    if not v3 and set(config) - {'schema_version', 'enabled', 'reward_window_observations',
                                 'reward_half_life_observations', 'arms', 'migration', 'approved_policy_identity'}:
        raise ValueError('l4_distribution_opb_unknown_field')
    window, half_life = config.get('reward_window_observations'), config.get('reward_half_life_observations')
    if (type(window) is not int or window < 1 or isinstance(half_life, bool)
            or not isinstance(half_life, (int, float)) or not half_life > 0):
        raise ValueError('l4_distribution_opb_reward_window_invalid')
    if v3:
        validate_v3_config(config)
    arms = config.get('arms') or []
    ids = [arm.get('id') for arm in arms]
    if not arms or ids[0] != 'base' or set(arms[0]) != {'id'}:
        raise ValueError('l4_distribution_opb_base_arm_required')
    if len(ids) != len(set(ids)) or any(not isinstance(key, str) or not key for key in ids):
        raise ValueError('l4_distribution_opb_duplicate_arm')
    allowed = {'id', *V3_ARM_KEYS} if v3 else {'id', 'exposure_fraction', 'name_fraction', 'risk_aversion'}
    if any(set(arm) - allowed for arm in arms):
        raise ValueError('l4_distribution_opb_forbidden_override')
    resolved, definitions = [], set()
    calibrations = config.get('score_weighting_calibrations') or {} if v3 else {}
    for arm in arms:
        definition = arm_definition_v3(arm) if v3 else arm_definition(arm)
        if v3 and 'score_weighting' in definition and definition['score_weighting'] not in calibrations:
            raise ValueError('l4_distribution_opb_v3_score_weighting_calibration_missing:' + definition['score_weighting'])
        definition_digest = digest(definition)
        if definition_digest in definitions:
            raise ValueError('l4_distribution_opb_duplicate_arm_definition')
        definitions.add(definition_digest)
        resolved.append((arm['id'], definition, definition_digest))
    return resolved


def arm_policies(policy, envelope, *, risk_limits=None, strict_sector_range=True):
    """Resolve each validated arm's effective limits inside the risk envelope.

    When `strict_sector_range=True` (live daily plan), any arm declaring `max_per_sector`
    outside `max_per_sector_bounds(risk_limits)` fails closed immediately.
    When `strict_sector_range=False` (replay of pre-OT-3 frozen snapshots that lack
    `max_per_sector_range`, SPEC §8 #5 / CR r1 F7), out-of-range arms are flagged with
    `sector_range_unavailable=True` so `base` and other arms still resolve cleanly while
    forcing the out-of-range arm itself still raises `l4_distribution_opb_max_per_sector_out_of_range`.
    """
    allocator = {k: v for k, v in policy['constraints'].items() if k not in NON_OPTIMIZER_KEYS}
    resolved = []
    if is_v3(policy):
        reference, exposure = arm_reference_exposure_cap(policy), envelope['exposure_cap']
        sector_bounds = max_per_sector_bounds(risk_limits) if risk_limits is not None else None
        for arm_id, definition, definition_digest in validate_arms(policy):
            sector_out_of_range = False
            if 'max_per_sector' in definition:
                if sector_bounds is None or not sector_bounds[0] <= definition['max_per_sector'] <= sector_bounds[1]:
                    if strict_sector_range:
                        raise ValueError('l4_distribution_opb_max_per_sector_out_of_range')
                    sector_out_of_range = True
            effective = {**deepcopy(allocator), **envelope, **definition}
            # D1b: E <= 0 is the halt/inert envelope (select_arm stays on base), no scaling.
            if reference is not None and arm_id != 'base' and exposure > 0:
                for key in ARM_EXPOSURE_NORMALIZED_KEYS:
                    effective[key] = effective[key] * reference / exposure
            entry = {'id': arm_id, 'definition': definition, 'definition_digest': definition_digest,
                     'constraints': effective, 'effective_digest': digest(effective)}
            if sector_out_of_range:
                entry['sector_range_unavailable'] = True
            resolved.append(entry)
        return resolved
    for arm_id, definition, definition_digest in validate_arms(policy):
        effective = {**deepcopy(allocator), **envelope,
            'exposure_cap': envelope['exposure_cap'] * definition['exposure_fraction'],
            'name_cap': envelope['name_cap'] * definition['name_fraction']}
        if 'risk_aversion' in definition:
            effective['risk_aversion'] = definition['risk_aversion']
        resolved.append({'id': arm_id, 'definition': definition, 'definition_digest': definition_digest,
                         'constraints': effective, 'effective_digest': digest(effective)})
    return resolved


DECISION_INPUTS_SCHEMA = 'l4-opb-decision-inputs-v1'


def decision_inputs_digest(recommendations, policy, return_history, reward_ledger):
    """Digest of what a v3 plan's arm choice and arm targets are a function of, code aside.

    The plan stores it at decision time; the replay recomputes it from the frozen
    allocation snapshot (the same inputs, JSON round-tripped) and compares only
    this, so the check holds across any deploy between the plan and its replay.
    None when the inputs are not JSON-encodable (no snapshot could hold them).
    """
    import json
    body = {'schema_version': DECISION_INPUTS_SCHEMA, 'recommendations': recommendations,
            'policy': {k: v for k, v in policy.items() if k != '_account_rewards'},
            'return_history': return_history or {}, 'reward_ledger': list(reward_ledger or ())}
    try:
        return digest(json.loads(json.dumps(body, sort_keys=True, allow_nan=False)))
    except (TypeError, ValueError):
        return None


def context_identity(policy, l3_identity):
    """What a replayed arm outcome depends on, except the arm list itself."""
    from services.paired_nav_collection import allocator_source_identity
    body = {'policy_schema': POLICY_SCHEMA, 'model': policy['artifact']['model_checksum'],
            'l3': l3_identity, 'constraints': policy['constraints'],
            'sealed_execution': policy.get('sealedExecution'),
            'allocator_source_identity': digest(allocator_source_identity())}
    if is_v3(policy):
        # The reward semantic and the counterfactual envelope change what a row means.
        config = policy['opb']
        body.update(opb_schema=OPB_SCHEMA_V3, reward=config['reward'],
                    inert_counterfactual=config['inert_counterfactual'])
        # The proxy is what the market piece of every row is; another proxy is another
        # ledger. Only a non-default proxy enters the body, so the default keeps the
        # identity every existing context already has (absent == explicit default).
        proxy = market_proxy(config)
        if proxy != MARKET_PROXY_DEFAULT:
            body['market_proxy'] = proxy
        # D1b changes what an arm's row means; absent keeps every existing context.
        reference = arm_reference_exposure_cap(config)
        if reference is not None:
            body['arm_reference_exposure_cap'] = reference
        # Alternative score-weighting hinge curves change what a weighting arm's row means;
        # absent keeps every existing context bit-identical. Prior is NOT part of context_identity
        # because prior binds arm definition_digest across L3 retrains (SPEC §4.1).
        if 'score_weighting_calibrations' in config:
            body['score_weighting_calibrations'] = {
                scheme: cal['payload_checksum']
                for scheme, cal in sorted(config['score_weighting_calibrations'].items())
            }
    return digest(body)


def decayed_paired_edge(values, *, window, half_life, lag):
    """Decayed mean with a Bartlett HAC standard error, floored at iid.

    Observations overlap by `lag` sessions (five-session outcomes), so adjacent
    deltas are dependent. Weights follow the reward window/half-life policy.
    """
    recent = list(values)[-window:]
    n = len(recent)
    if not n:
        return {'samples': 0, 'effective_samples': 0., 'mean': None, 'standard_error': None, 'lower_bound': None}
    decay = math.log(2.) / half_life
    weights = [math.exp(-decay * age) for age in reversed(range(n))]
    total = sum(weights)
    shares = [w / total for w in weights]
    mean = sum(a * x for a, x in zip(shares, recent, strict=True))
    errors = [a * (x - mean) for a, x in zip(shares, recent, strict=True)]
    iid = sum(e * e for e in errors)
    hac = iid + sum(2. * (1. - k / (lag + 1.)) * sum(errors[i] * errors[i - k] for i in range(k, n))
                    for k in range(1, min(lag, n - 1) + 1))
    effective = 1. / sum(a * a for a in shares)
    stats = {'samples': n, 'effective_samples': effective, 'mean': mean,
             'standard_error': math.sqrt(max(hac, iid)), 'lower_bound': None}
    if effective > lag + 1:
        stats['lower_bound'] = mean - stats['standard_error']
    return stats


def _decay_shares(m, half_life):
    decay = math.log(2.) / half_life
    weights = np.exp(-decay * np.arange(m - 1, -1, -1, dtype=float))
    return weights / weights.sum()


def _intercept_statistics(series, market, shares, lag):
    """Weighted LS of series on [1, market]; Bartlett HAC (floored at iid) for both coefficients.

    `series` is (..., m) and `market` (..., m) broadcastable; returns intercept,
    slope and the intercept's standard error, all shaped (...).
    """
    a = shares
    sw = a.sum()
    mx = (a * market).sum(axis=-1, keepdims=True) / sw
    my = (a * series).sum(axis=-1, keepdims=True) / sw
    dx = market - mx
    sxx = (a * dx * dx).sum(axis=-1, keepdims=True)
    slope = np.where(sxx > 0, (a * dx * (series - my)).sum(axis=-1, keepdims=True) / np.where(sxx > 0, sxx, 1.), 0.)
    intercept = my - slope * mx
    resid = series - intercept - slope * market
    # Scores of the two normal equations; (X'AX)^-1 maps them to the coefficients.
    g0, g1 = a * resid, a * market * resid
    s00, s01, s11 = sw, (a * market).sum(axis=-1, keepdims=True), (a * market * market).sum(axis=-1, keepdims=True)
    det = s00 * s11 - s01 * s01
    inv00 = np.where(det > 0, s11 / np.where(det > 0, det, 1.), 1. / s00)
    inv01 = np.where(det > 0, -s01 / np.where(det > 0, det, 1.), 0.)
    h = inv00 * g0 + inv01 * g1          # influence of each session on the intercept
    iid = (h * h).sum(axis=-1)
    hac = iid.copy()
    m = series.shape[-1]
    for k in range(1, min(lag, m - 1) + 1):
        hac = hac + 2. * (1. - k / (lag + 1.)) * (h[..., k:] * h[..., :-k]).sum(axis=-1)
    return intercept[..., 0], slope[..., 0], np.sqrt(np.maximum(hac, iid))


def market_neutral_edge(deltas, market, *, window, half_life, lag):
    """Decayed, market-neutral intercept of a session series (oldest first)."""
    recent, proxy = list(deltas)[-window:], list(market)[-window:]
    n = len(recent)
    if not n:
        return {'samples': 0, 'effective_samples': 0., 'mean': None, 'beta': None, 'standard_error': None}
    shares = _decay_shares(n, half_life)
    effective = 1. / float((shares * shares).sum())
    if effective <= lag + REGRESSION_PARAMETERS:
        return {'samples': n, 'effective_samples': effective, 'mean': None, 'beta': None, 'standard_error': None}
    alpha, beta, error = _intercept_statistics(np.asarray(recent, float), np.asarray(proxy, float), shares, lag)
    return {'samples': n, 'effective_samples': effective, 'mean': float(alpha), 'beta': float(beta),
            'standard_error': float(error)}


def _live_residual_std(series, market, shares):
    """Weighted residual standard deviation of series regressed on [1, market]."""
    a = shares
    sw = float(a.sum())
    mx = float((a * market).sum()) / sw
    my = float((a * series).sum()) / sw
    dx = market - mx
    sxx = float((a * dx * dx).sum())
    slope = float((a * dx * (series - my)).sum()) / sxx if sxx > 0 else 0.0
    intercept = my - slope * mx
    resid = series - intercept - slope * market
    return float(math.sqrt(max(0.0, float((a * resid * resid).sum()) / sw)))


def prior_effective_se(prior_arm, *, equivalent_sessions, live_residual_std=None):
    """Effective prior SD s0 = max(standard_error, residual_std / sqrt(equivalent_sessions)).

    Conservative residual_std rule (SPEC §8 #9): takes max(prior_residual_std, live_residual_std)
    whenever live_residual_std is finite and positive.
    """
    se_prior = float(prior_arm['standard_error'])
    sessions = int(prior_arm['sessions'])
    implied_std = (float(prior_arm['residual_std']) if 'residual_std' in prior_arm
                   else se_prior * math.sqrt(float(sessions)))
    if live_residual_std is not None and math.isfinite(live_residual_std) and live_residual_std > 0:
        resid_std = max(implied_std, float(live_residual_std))
    else:
        resid_std = implied_std
    s0 = max(se_prior, resid_std / math.sqrt(float(equivalent_sessions)))
    return float(s0), float(resid_std)


def overlap_se_factor(shares, overlap_sessions):
    """Theoretical SE multiplier sqrt(sum_i sum_j w_i w_j max(0, 1 - |i - j| / H)) under MA(H-1).

    `shares` is a 1D non-negative weight vector (normalized to sum to 1); `overlap_sessions`
    is H >= 1. Computed via the exact banded diagonal sum in O(n * min(H, n)) time and O(n)
    memory so it handles both short live windows (n <= 60) and ten-year series (n > 2000).
    """
    overlap = int(overlap_sessions)
    if overlap < 1:
        raise ValueError('l4_distribution_opb_v3_overlap_invalid')
    w = np.asarray(shares, dtype=float)
    if w.ndim != 1 or w.size < 1 or not np.isfinite(w).all() or (w < 0.0).any():
        raise ValueError('l4_distribution_opb_live_shares_invalid')
    total = float(w.sum())
    if not math.isfinite(total) or total <= 0.0:
        raise ValueError('l4_distribution_opb_live_shares_invalid')
    w = w / total
    n = w.size
    quad = float(np.dot(w, w))
    max_k = min(overlap - 1, n - 1)
    for k in range(1, max_k + 1):
        quad += 2.0 * (1.0 - float(k) / float(overlap)) * float(np.dot(w[k:], w[:-k]))
    return float(math.sqrt(max(0.0, quad)))


def overlap_floored_live_se(hac_se, residual_std, shares, overlap_sessions):
    """Overlap-aware SE floor shared by merge_prior_and_live, critical_value_with_prior, and opb_prior.

    SPEC §14 #1 (correcting §13 #1):
        f = overlap_se_factor(shares, overlap_sessions)
        live_se = max(hac_se, (residual_std / sqrt(1 - f^2)) * f)
    When f >= 1.0 (or 1 - f^2 <= 0, e.g. too few live sessions relative to H), MUST NOT
    divide by zero or return NaN: returns +inf (zero live precision => treated as no live
    evidence by merge_prior_and_live, critical_value_with_prior, _select_v3, and opb_prior).
    Supports both scalar floats (live merge / prior build & append) and numpy ndarrays
    (vectorized Monte Carlo calibration in critical_value_with_prior).
    """
    factor = overlap_se_factor(shares, overlap_sessions)
    is_array = isinstance(hac_se, np.ndarray) or isinstance(residual_std, np.ndarray)
    denom_sq = 1.0 - factor * factor
    if not math.isfinite(factor) or factor >= 1.0 or denom_sq <= 0.0:
        if is_array:
            shape = np.broadcast_shapes(np.shape(hac_se), np.shape(residual_std))
            return np.full(shape, np.inf, dtype=float)
        return math.inf
    scale = factor / math.sqrt(denom_sq)
    if is_array:
        hac_arr = np.asarray(hac_se, dtype=float)
        rs_arr = np.asarray(residual_std, dtype=float)
        floor = np.where(np.isfinite(rs_arr) & (rs_arr > 0.0), rs_arr * scale, 0.0)
        return np.maximum(hac_arr, floor)
    hac_val = float(hac_se)
    if residual_std is not None:
        rs_val = float(residual_std)
        if math.isfinite(rs_val) and rs_val > 0.0:
            return max(hac_val, rs_val * scale)
    return hac_val


def merge_prior_and_live(prior_arm, live_stats, *, equivalent_sessions, live_residual_std=None,
                         live_shares=None, overlap_sessions=1):
    """Precision-weighted combination of prior and live market-neutral edge (SPEC §4.1, §8 #4/#9, §13 #1).

    When live samples are insufficient to estimate SE, or live SE is zero / non-positive
    (e.g. all live sessions had the same book as base so deltas are 0), posterior = prior.
    Applies the overlap-aware SE floor (`overlap_floored_live_se`) to `live_se` using the
    exact same helper called by `critical_value_with_prior`.
    """
    prior_mean = float(prior_arm['mean'])
    se_prior = float(prior_arm['standard_error'])
    sessions = int(prior_arm['sessions'])
    prior_resid_std = (float(prior_arm['residual_std']) if 'residual_std' in prior_arm
                       else se_prior * math.sqrt(float(sessions)))
    s0, resid_std = prior_effective_se(prior_arm, equivalent_sessions=equivalent_sessions,
                                       live_residual_std=live_residual_std)
    live_mean = live_stats.get('mean')
    live_se = live_stats.get('standard_error')
    if live_mean is None or live_se is None or not math.isfinite(live_se) or live_se <= 0:
        return {'mean': prior_mean, 'standard_error': s0, 's0': s0,
                'prior_residual_std': prior_resid_std, 'residual_std': resid_std,
                'residual_std_rule': 'max_prior_live_conservative', 'live_used': False,
                'live_standard_error': None, 'live_hac_standard_error': None}
    overlap = int(overlap_sessions)
    if overlap < 1:
        raise ValueError('l4_distribution_opb_v3_overlap_invalid')
    raw_live_se = float(live_se)
    if live_shares is not None:
        eff_live_se = overlap_floored_live_se(raw_live_se, live_residual_std, live_shares, overlap)
    elif overlap > 1:
        raise ValueError('l4_distribution_opb_live_shares_required')
    else:
        eff_n = live_stats.get('effective_samples')
        if (live_residual_std is not None and math.isfinite(float(live_residual_std)) and float(live_residual_std) > 0.0
                and eff_n is not None and math.isfinite(float(eff_n)) and float(eff_n) > 0.0):
            eff_n_val = float(eff_n)
            if eff_n_val <= 1.0:
                eff_live_se = math.inf
            else:
                eff_live_se = max(raw_live_se, float(live_residual_std) / math.sqrt(eff_n_val - 1.0))
        else:
            eff_live_se = raw_live_se
    if not math.isfinite(eff_live_se) or eff_live_se <= 0:
        return {'mean': prior_mean, 'standard_error': s0, 's0': s0,
                'prior_residual_std': prior_resid_std, 'residual_std': resid_std,
                'residual_std_rule': 'max_prior_live_conservative', 'live_used': False,
                'live_standard_error': None, 'live_hac_standard_error': None}
    p0 = 1.0 / (s0 * s0)
    p1 = 1.0 / (eff_live_se * eff_live_se)
    post_mean = (prior_mean * p0 + float(live_mean) * p1) / (p0 + p1)
    post_se = 1.0 / math.sqrt(p0 + p1)
    return {'mean': float(post_mean), 'standard_error': float(post_se), 's0': s0,
            'prior_residual_std': prior_resid_std, 'residual_std': resid_std,
            'residual_std_rule': 'max_prior_live_conservative', 'live_used': True,
            'live_standard_error': float(eff_live_se), 'live_hac_standard_error': raw_live_se}


def prior_s0_unit(merged, *, live_residual_std, live_shares, overlap_sessions, equivalent_sessions):
    """Unit-scale prior SD s0 / sigma_hat for `critical_value_with_prior` calibration.

    For an overlapping MA(H-1) live series with marginal std sigma, E[weighted_var] = sigma^2 * (1 - f^2)
    where f = overlap_se_factor(w, H). Dividing live_residual_std by sqrt(1 - f^2) removes the small-sample
    MA(H-1) downward bias in live_residual_std so s0_unit matches critical_value_with_prior's unit-variance
    null without double-penalizing short windows (n ~ H) while still adapting to live volatility regimes.
    """
    if merged is None:
        return None
    if live_residual_std is not None and live_residual_std > 0:
        if live_shares is not None:
            f = overlap_se_factor(live_shares, overlap_sessions)
            dof = 1.0 - f * f
            if not math.isfinite(f) or f >= 1.0 or dof <= 0.0:
                return (round(merged['s0'] / merged['residual_std'], 6)
                        if merged['residual_std'] > 0 else round(1.0 / math.sqrt(equivalent_sessions), 6))
            sigma_hat = live_residual_std / math.sqrt(dof)
        else:
            sigma_hat = live_residual_std
        return round(merged['s0'] / sigma_hat, 6)
    return (round(merged['s0'] / merged['residual_std'], 6)
            if merged['residual_std'] > 0 else round(1.0 / math.sqrt(equivalent_sessions), 6))


def evaluate_live_bleed_guard(live_mean, live_se, *, live_used, guard_k, sessions=0):
    """SPEC §15 F1 / §16 F1 / §17: disqualify a prior-matched arm when live_mean + k * live_se < 0.

    `live_se` MUST be computed by `_compute_guard_live_inputs` using the arm's required prior
    `residual_std` multiplied by the overlap autocorrelation factor `f = overlap_se_factor(shares,
    overlap_sessions)` on the guard's 60-day same-context series (live + admitted warm-start rows,
    without excluding `known_date <= evidence_through`, SPEC §16 + §17).
    Not applied when there is insufficient evidence in that guard window
    (`live_used` is False, i.e. f >= 1 or insufficient effective sessions).
    `guard_k` comes strictly from `opb.prior['live_bleed_guard_k']` (no runtime default).
    """
    k_val = float(guard_k)
    n_sessions = int(sessions)
    if (not live_used or live_mean is None or live_se is None
            or not math.isfinite(float(live_mean)) or not math.isfinite(float(live_se))
            or float(live_se) <= 0.0):
        return {
            'evaluated': False,
            'blocked': False,
            'reason': None,
            'live_mean': (float(live_mean) if live_mean is not None and math.isfinite(float(live_mean)) else None),
            'live_se': None,
            'k': k_val,
            'upper_bound': None,
            'sessions': n_sessions,
        }
    lm = float(live_mean)
    ls = float(live_se)
    upper = lm + k_val * ls
    blocked = bool(upper < 0.0)
    return {
        'evaluated': True,
        'blocked': blocked,
        'reason': 'live_bleed_guard' if blocked else None,
        'live_mean': lm,
        'live_se': ls,
        'k': k_val,
        'upper_bound': upper,
        'sessions': n_sessions,
    }


def _compute_guard_live_inputs(deltas, market, *, window, half_life, lag, overlap_sessions, prior_residual_std):
    """Compute `(live_mean, live_se, live_used, sessions)` for the SPEC §15/§16/§17 live-bleed guard.

    SPEC §17: uses the exact same 60-day unexcluded same-context window (`live` + admitted
    `cutover_warm_start` rows), same market-neutral regression intercept `live_mean`, same
    effective-sessions gate (`effective > lag + REGRESSION_PARAMETERS`), and same overlap
    autocorrelation factor `f = overlap_se_factor(shares, overlap_sessions)`, while taking
    volatility from the arm's required prior `residual_std` (`live_se = prior_residual_std * f`).
    Fails closed (`l4_distribution_opb_v3_prior_invalid`) if `prior_residual_std` is missing,
    non-numeric, bool, non-finite, or <= 0.
    """
    if (isinstance(prior_residual_std, bool)
            or not isinstance(prior_residual_std, (int, float))
            or not math.isfinite(prior_residual_std)
            or float(prior_residual_std) <= 0.0):
        raise ValueError('l4_distribution_opb_v3_prior_invalid')
    prior_rs = float(prior_residual_std)
    stats = market_neutral_edge(deltas, market, window=window, half_life=half_life, lag=lag)
    sessions = int(stats['samples'])
    raw_mean = stats['mean']
    if raw_mean is None or not math.isfinite(float(raw_mean)):
        return None, None, False, sessions
    recent = np.asarray(list(deltas)[-window:], float)
    shares = _decay_shares(len(recent), half_life)
    factor = overlap_se_factor(shares, overlap_sessions)
    if not math.isfinite(factor) or factor >= 1.0 or (1.0 - factor * factor) <= 0.0:
        return float(raw_mean), None, False, sessions
    eff_se = prior_rs * factor
    if not math.isfinite(eff_se) or eff_se <= 0.0:
        return float(raw_mean), None, False, sessions
    return float(raw_mean), float(eff_se), True, sessions


@lru_cache(maxsize=512)
def critical_value_with_prior(observations, prior_s0_units, family_error_rate, window, half_life, lag,
                              simulations, overlap_sessions=1):
    """(1 - alpha) quantile of max arm posterior t-stat under zero edge (prior + live combined).

    `prior_s0_units`: tuple of per-challenger s0 / sigma (float > 0) or None for challengers
    without a matched prior. When every entry is None, delegates directly to `critical_value`.
    Under zero edge, each arm's prior draw is conservatively N(0, s0_j^2) (since s0 >= SE_prior)
    and its live series follows the same null (iid or MA(overlap - 1)) as `critical_value`.
    Prior-matched arms apply the exact same `overlap_floored_live_se` helper as
    `merge_prior_and_live` (SPEC §13 #1).
    """
    arms = len(prior_s0_units)
    if arms < 1:
        return None
    if all(v is None for v in prior_s0_units):
        return critical_value(observations, arms, family_error_rate, window, half_life, lag,
                              simulations, overlap_sessions=overlap_sessions)
    overlap = int(overlap_sessions)
    if overlap < 1:
        raise ValueError('l4_distribution_opb_v3_overlap_invalid')
    m = min(int(observations), int(window))
    has_live = False
    shares = None
    if m >= 1:
        shares = _decay_shares(m, half_life)
        has_live = (1. / float((shares * shares).sum()) > lag + REGRESSION_PARAMETERS)
        if has_live:
            f = overlap_se_factor(shares, overlap)
            if not math.isfinite(f) or f >= 1.0 or (1.0 - f * f) <= 0.0:
                has_live = False
    rng = np.random.Generator(np.random.PCG64(CRITICAL_VALUE_SEED))
    statistic, left = [], int(simulations)
    if not has_live:
        prior_arms = sum(1 for v in prior_s0_units if v is not None)
        while left:
            size = min(left, max(1, CRITICAL_VALUE_CHUNK_CELLS // max(1, prior_arms)))
            draws = rng.standard_normal((size, prior_arms))
            statistic.append(draws.max(axis=1))
            left -= size
        return float(np.quantile(np.concatenate(statistic), 1. - float(family_error_rate)))
    s0_arr = np.array([0.0 if v is None else float(v) for v in prior_s0_units], dtype=float)[None, :]
    p0_arr = np.array([0.0 if v is None else 1.0 / (float(v) * float(v)) for v in prior_s0_units], dtype=float)[None, :]
    span = m + overlap - 1
    scale = 1. / math.sqrt(overlap)
    while left:
        if overlap == 1:
            size = min(left, max(1, CRITICAL_VALUE_CHUNK_CELLS // (arms * m)))
            series = rng.standard_normal((size, arms, m))
        else:
            size = min(left, max(1, CRITICAL_VALUE_CHUNK_CELLS // (arms * span)))
            innovations = rng.standard_normal((size, arms, span))
            cs = np.concatenate([np.zeros((size, arms, 1)), np.cumsum(innovations, axis=-1)], axis=-1)
            series = (cs[..., overlap:] - cs[..., :-overlap]) * scale
        market = rng.standard_normal((size, 1, m))
        alpha, beta, error = _intercept_statistics(series, market, shares, lag)
        resid = series - alpha[..., None] - beta[..., None] * market
        resid_std = np.sqrt(np.maximum(0.0, (shares * resid * resid).sum(axis=-1) / shares.sum()))
        error = overlap_floored_live_se(error, resid_std, shares, overlap)
        prior_draw = rng.standard_normal((size, arms)) * s0_arr
        finite_pos = np.isfinite(error) & (error > 0.0)
        p1 = np.where(finite_pos, 1.0 / np.where(finite_pos, error * error, 1.0), 0.0)
        prec = p0_arr + p1
        t_stat = np.where(prec > 0.0, (prior_draw * p0_arr + alpha * p1) / np.sqrt(np.where(prec > 0.0, prec, 1.0)), -np.inf)
        statistic.append(t_stat.max(axis=1))
        left -= size
    return float(np.quantile(np.concatenate(statistic), 1. - float(family_error_rate)))


@lru_cache(maxsize=512)
def critical_value(observations, arms, family_error_rate, window, half_life, lag, simulations, overlap_sessions=1):
    """(1 - alpha) quantile of the largest arm intercept t-statistic under no edge, or None.

    Null: when overlap_sessions == 1 (v2 default), each arm's session delta and the
    market piece are iid normal, arms independent of each other (conservative when arms
    are positively correlated). When overlap_sessions == H > 1 (execution-aware v3),
    each arm's session series is an H-period overlapping moving average MA(H-1) of iid
    normal innovations (matching H overlapping tranches sharing up to H-1 sessions),
    while the market piece stays single-session iid normal. The statistic is the exact
    estimator selection uses, so its small-sample behaviour (few effective sessions,
    HAC lag bias/noise) is calibrated.

    The guarantee is per plan: on any one day, P(some zero-edge arm clears the
    bar) <= alpha. The test re-runs daily, so over months a zero-edge arm will
    be chosen on some days (about alpha of them, fewer when deltas are
    negatively autocorrelated); a zero-edge arm costs nothing in expectation.
    """
    m = min(int(observations), int(window))
    overlap = int(overlap_sessions)
    if overlap < 1:
        raise ValueError('l4_distribution_opb_v3_overlap_invalid')
    if m < 1 or arms < 1:
        return None
    shares = _decay_shares(m, half_life)
    if 1. / float((shares * shares).sum()) <= lag + REGRESSION_PARAMETERS:
        return None
    rng = np.random.Generator(np.random.PCG64(CRITICAL_VALUE_SEED))
    statistic, left = [], int(simulations)
    if overlap == 1:
        while left:
            size = min(left, max(1, CRITICAL_VALUE_CHUNK_CELLS // (int(arms) * m)))
            series = rng.standard_normal((size, int(arms), m))
            market = rng.standard_normal((size, 1, m))
            alpha, _, error = _intercept_statistics(series, market, shares, lag)
            statistic.append((alpha / error).max(axis=1))
            left -= size
    else:
        span = m + overlap - 1
        scale = 1. / math.sqrt(overlap)
        while left:
            size = min(left, max(1, CRITICAL_VALUE_CHUNK_CELLS // (int(arms) * span)))
            innovations = rng.standard_normal((size, int(arms), span))
            cs = np.concatenate([np.zeros((size, int(arms), 1)), np.cumsum(innovations, axis=-1)], axis=-1)
            series = (cs[..., overlap:] - cs[..., :-overlap]) * scale
            market = rng.standard_normal((size, 1, m))
            alpha, _, error = _intercept_statistics(series, market, shares, lag)
            statistic.append((alpha / error).max(axis=1))
            left -= size
    return float(np.quantile(np.concatenate(statistic), 1. - float(family_error_rate)))


def _book(row, parsed):
    """(weights, current) of a v2 ledger row, or None when the row carries no book (a
    reward ledger frozen before the reader selected them: its rows keep their deltas)."""
    import json
    texts = (row.get('weights_json'), row.get('current_json'))
    if texts[0] is None and texts[1] is None:
        return None
    book = []
    for text in texts:
        if text not in parsed:
            value = json.loads(text) if isinstance(text, str) else None
            if (not isinstance(value, dict) or not all(isinstance(k, str) for k in value)
                    or not all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
                               for v in value.values())):
                raise ValueError('l4_distribution_opb_reward_contract_invalid')
            parsed[text] = value
        book.append(parsed[text])
    return tuple(book)


def _same_book(left, right):
    return all(set(a) == set(b) and all(abs(a[k] - b[k]) <= IDENTICAL_BOOK_TOLERANCE for k in a)
               for a, b in zip(left, right, strict=True))


def _v3_series(config, arms, ledger, *, context, signal_date, after_known_date=None):
    """Session series per arm from admitted, complete v2- or v3-ledger rows.

    For each session, the arm's delta is the mean over the signal days whose
    hold covers it. Warm-start rows (the new L3's fold-OOF replay of
    pre-cutover days, same context) count only when admitted, and only for
    the most recent `max_observations` signal days. When `after_known_date`
    is set (SPEC §10 #2, active ten-year prior), rows with `known_date <=
    after_known_date` are excluded so live and cutover_warm_start evidence
    cannot be double-counted with the prior.

    Each value is (deltas, market pieces, session dates, identical flags). For v2
    rows, a row whose S-day book equals base's row of the same signal day and
    session (IDENTICAL_BOOK_TOLERANCE) has delta exactly 0; for execution-aware v3
    rows, `exec_identical` (cumulative execution-path equality) is authoritative
    and never falls back to S-day-only `_same_book`.
    """
    exec_aware = config.get('reward') == REWARD_EXECUTION_AWARE
    expected_schema = LEDGER_SCHEMA_V3 if exec_aware else LEDGER_SCHEMA_V2
    expected_reward = REWARD_EXECUTION_AWARE if exec_aware else REWARD_EXPOSURE_NORMALIZED
    admitted = {ROW_LIVE}
    if config['inert_counterfactual']['enabled']:
        admitted.add(ROW_COUNTERFACTUAL_INERT)
    if config['cutover_warm_start']['enabled']:
        admitted.add(ROW_CUTOVER_WARM_START)
    digests = {arm['definition_digest']: arm['id'] for arm in arms}
    floor = config['min_exposure_ratio']
    base_digest = next((arm['definition_digest'] for arm in arms if arm['id'] == 'base'), None)
    parsed, base_books = {}, {}
    if not exec_aware:
        for row in ledger:
            if (row.get('context_identity') == context and row.get('status') == 'complete'
                    and base_digest is not None and row.get('arm_digest') == base_digest):
                base_books[(row.get('signal_date'), row.get('session_offset'))] = _book(row, parsed)
    kept, seen, market, conflicts = [], set(), {}, set()
    excluded_by_prior_cutoff = 0
    for row in ledger:
        if row.get('context_identity') != context or row.get('status') != 'complete':
            continue
        known, day, arm_digest = row.get('known_date'), row.get('signal_date'), row.get('arm_digest')
        offset = row.get('session_offset')
        if exec_aware:
            row_exit_window = row.get('exit_window')
            raw_exec_identical = row.get('exec_identical')
            valid_window = (type(row_exit_window) is int and 1 <= row_exit_window <= MAX_EXIT_WINDOW)
            valid_offset = (type(offset) is int and valid_window and 1 <= offset <= row_exit_window)
            valid_ident = (type(raw_exec_identical) is bool
                           or (type(raw_exec_identical) is int and raw_exec_identical in (0, 1)))
        else:
            row_exit_window = HORIZON_SESSIONS
            raw_exec_identical = None
            valid_offset = (type(offset) is int and 1 <= offset <= HORIZON_SESSIONS)
            valid_ident = True
        if (row.get('schema_version') != expected_schema or row.get('reward_semantic') != expected_reward
                or row.get('row_kind') not in ROW_KINDS or not valid_offset or not valid_ident
                or not all(isinstance(value, str) for value in (known, day, arm_digest))
                or not day < known <= signal_date):
            raise ValueError('l4_distribution_opb_reward_contract_invalid')
        date.fromisoformat(known)
        date.fromisoformat(day)
        key = (arm_digest, day, offset)
        if key in seen:
            raise ValueError('l4_distribution_opb_duplicate_reward')
        seen.add(key)
        piece = finite(row['market_piece'], 'opb_market_piece')
        # Every arm of one signal day shares the same market-proxy piece and session date per
        # offset (pieces are scaled by that day's entry open, so tranches differ).
        # A mismatch (re-adjusted prices, a back-filled calendar row) drops that
        # signal day from the evidence instead of failing every later plan.
        if market.setdefault((day, offset), (known, piece)) != (known, piece):
            conflicts.add(day)
        arm_id = digests.get(arm_digest)
        arm_exposure = finite(row['arm_exposure'], 'opb_arm_exposure')
        base_exposure = finite(row['base_exposure'], 'opb_base_exposure')
        # A barely invested arm would have its piece multiplied by E_base/E_arm.
        thin = not base_exposure > 0 or arm_exposure < floor * base_exposure
        if row['row_kind'] in admitted and arm_id is not None and not thin:
            if after_known_date is not None and known <= after_known_date:
                excluded_by_prior_cutoff += 1
                continue
            if exec_aware:
                identical = bool(raw_exec_identical)
            else:
                book, base_book = _book(row, parsed), base_books.get((day, offset))
                # None: no book to compare (a reward ledger frozen before the reader selected it).
                identical = None if book is None or base_book is None else _same_book(book, base_book)
            value = 0. if identical else finite(row['delta'], 'opb_delta')
            kept.append((row['row_kind'], arm_id, day, known, offset, value, piece, identical, row_exit_window))
    kept = [item for item in kept if item[2] not in conflicts]
    warm = sorted({day for kind, _, day, *_ in kept if kind == ROW_CUTOVER_WARM_START})
    limit = config['cutover_warm_start']['max_observations']
    allowed_warm = set(warm[max(0, len(warm) - limit):]) if limit else set()
    sessions = {arm['id']: {} for arm in arms}
    counted = {kind: 0 for kind in ROW_KINDS}
    counted['conflicting_signal_days'] = len(conflicts)
    if after_known_date is not None:
        counted['excluded_by_prior_evidence_through'] = excluded_by_prior_cutoff
    admitted_exit_windows = []
    for kind, arm_id, day, known, offset, value, piece, identical, row_exit_window in kept:
        if kind == ROW_CUTOVER_WARM_START and day not in allowed_warm:
            continue
        counted[kind] += 1
        if exec_aware:
            admitted_exit_windows.append(row_exit_window)
        # Session 1 is open->close and session 2..H close->close; the market piece
        # follows the same convention, so average both within the session.
        bucket = sessions[arm_id].setdefault(known, [[], [], []])
        bucket[0].append(value)
        bucket[1].append(piece)
        bucket[2].append(identical)
    if exec_aware:
        counted['max_exit_window'] = max(admitted_exit_windows) if admitted_exit_windows else None
    series = {}
    for arm_id, by_session in sessions.items():
        ordered = sorted(by_session)
        series[arm_id] = ([sum(by_session[d][0]) / len(by_session[d][0]) for d in ordered],
                          [sum(by_session[d][1]) / len(by_session[d][1]) for d in ordered], ordered,
                          [None if None in by_session[d][2] else all(by_session[d][2]) for d in ordered])
    return series, bool(kept), counted


def select_arm(policy, arms, ledger, *, identity, context, signal_date, envelope, forced_arm=None,
               unavailable_arms=None):
    """Return (effective constraints, opb evidence) for the plan."""
    date.fromisoformat(signal_date)
    config = policy.get('opb') or {}
    if (config.get('enabled') or forced_arm is not None) and config.get('approved_policy_identity') != identity:
        raise ValueError('l4_distribution_opb_policy_identity_missing')
    by_id = {arm['id']: arm for arm in arms}
    window = config['reward_window_observations']
    half_life = config['reward_half_life_observations']
    lag = HORIZON_SESSIONS - 1
    evidence = {'enabled': bool(config.get('enabled')), 'schema_version': config.get('schema_version', OPB_SCHEMA),
        'reward_scope': REWARD_SCOPE, 'context_identity': context,
        'cost_objective': policy['constraints']['cost_objective'],
        'window_observations': window, 'half_life_observations': half_life, 'hac_lag': lag,
        'arm_inert': envelope['exposure_cap'] == 0, 'fabricated_prior_samples': 0}
    if is_v3(policy) and arm_reference_exposure_cap(policy) is not None:
        # D1b on: every arm's effective_constraints below already carry the scaled values.
        evidence['arm_reference_exposure_cap'] = arm_reference_exposure_cap(policy)

    def chosen(arm_id, status, statistics=None):
        arm = by_id[arm_id]
        return deepcopy(arm['constraints']), {**evidence, 'status': status, 'arm_id': arm_id,
            'definition_digest': arm['definition_digest'], 'effective_digest': arm['effective_digest'],
            'effective_constraints': deepcopy(arm['constraints']),
            'effective_groups': sorted({a['effective_digest'] for a in arms}),
            'arm_statistics': statistics or {}}

    if forced_arm is not None:
        if forced_arm not in by_id:
            raise ValueError('l4_distribution_opb_forced_arm_unknown')
        if by_id[forced_arm].get('sector_range_unavailable'):
            raise ValueError('l4_distribution_opb_max_per_sector_out_of_range')
        return chosen(forced_arm, 'forced_counterfactual')
    if not config.get('enabled'):
        return chosen('base', 'fixed_policy')
    if evidence['arm_inert']:
        return chosen('base', 'arm_inert')
    if is_v3(policy):
        return _select_v3(config, arms, ledger, evidence, chosen, context=context, signal_date=signal_date,
                          window=window, half_life=half_life, lag=lag, unavailable_arms=unavailable_arms)
    digests = {arm['definition_digest']: arm['id'] for arm in arms}
    deltas, seen = {arm['id']: [] for arm in arms}, set()
    for row in ledger:
        if row.get('context_identity') != context or row.get('status') != 'complete':
            continue
        known, day, arm_digest = row.get('known_date'), row.get('signal_date'), row.get('arm_digest')
        if (row.get('schema_version') != LEDGER_SCHEMA
                or not all(isinstance(value, str) for value in (known, day, arm_digest))
                or not day < known <= signal_date):
            raise ValueError('l4_distribution_opb_reward_contract_invalid')
        date.fromisoformat(known)
        date.fromisoformat(day)
        arm_id = digests.get(arm_digest)
        # A replay of an arm since removed from the policy carries no evidence.
        if arm_id is None:
            continue
        key = (row['arm_digest'], row['signal_date'])
        if key in seen:
            raise ValueError('l4_distribution_opb_duplicate_reward')
        seen.add(key)
        deltas[arm_id].append((row['signal_date'], finite(row['delta'], 'opb_delta')))
    statistics = {}
    for arm in arms:
        series = [value for _, value in sorted(deltas[arm['id']])]
        statistics[arm['id']] = {**decayed_paired_edge(series, window=window, half_life=half_life, lag=lag),
            'definition_digest': arm['definition_digest'], 'effective_digest': arm['effective_digest']}
    if not seen:
        return chosen('base', 'cold_start_base', statistics)
    bounds = [(stat['lower_bound'], arm_id) for arm_id, stat in statistics.items()
              if arm_id != 'base' and stat['lower_bound'] is not None and stat['lower_bound'] > 0]
    if not bounds:
        return chosen('base', 'no_positive_paired_edge', statistics)
    best = max(bound for bound, _ in bounds)
    leaders = [arm_id for bound, arm_id in bounds if bound == best]
    if len(leaders) != 1:
        return chosen('base', 'tied_paired_edge', statistics)
    return chosen(leaders[0], 'learned_policy', statistics)


def _select_v3(config, arms, ledger, evidence, chosen, *, context, signal_date, window, half_life, lag,
               unavailable_arms=None):
    exec_aware = config.get('reward') == REWARD_EXECUTION_AWARE
    unavailable = {k: str(v) for k, v in (unavailable_arms or {}).items() if k != 'base'}
    prior_cfg = config.get('prior')
    after_known_date = None
    if prior_cfg is not None:
        reward_matches = (prior_cfg['reward'] == config['reward'])
        policy_eref = arm_reference_exposure_cap(config)
        prior_eref = float(prior_cfg['arm_reference_exposure_cap'])
        eref_matches = (policy_eref is not None and float(policy_eref) == prior_eref)
        evidence_through = prior_cfg['evidence_through']
        evidence_through_ok = (evidence_through < signal_date)
        prior_global_ok = bool(reward_matches and eref_matches and evidence_through_ok)
        prior_arms_map = prior_cfg['arms'] if prior_global_ok else {}
        if prior_global_ok and any(
            arm['id'] != 'base' and arm['id'] not in unavailable and arm['definition_digest'] in prior_arms_map
            for arm in arms
        ):
            # SPEC §10 #2: when merging with a matched ten-year prior, exclude live & warm rows
            # with known_date <= evidence_through so the same sessions are never counted twice.
            after_known_date = evidence_through
    series, any_rows, counted = _v3_series(
        config, arms, ledger, context=context, signal_date=signal_date,
        after_known_date=after_known_date,
    )
    if exec_aware:
        exit_window = counted.get('max_exit_window')
        if exit_window is None:
            exit_window = int(config['hac_lag_sessions']) + 1
        lag = exit_window - 1
        overlap_sessions = exit_window
    else:
        lag = config['hac_lag_sessions']
        overlap_sessions = 1
    # Per challenger, over the sessions the statistic reads: how many are base's book.
    # Without a matched prior, an arm that is base's book in every session has no edge to
    # test, so it is no candidate and does not widen the family-wise critical value (an arm
    # with no sessions yet still counts, as before). With a matched prior (SPEC §8 #4 / F1),
    # identical live days contribute delta 0 and do NOT discard the prior.
    overlap = {}
    for arm in arms:
        flags = series[arm['id']][3][-window:]
        if arm['id'] != 'base' and None not in flags:
            overlap[arm['id']] = {'identical_sessions': sum(flags), 'distinct_sessions': len(flags) - sum(flags),
                                  'identical_to_base': bool(flags) and all(flags)}
    alpha = float(config['family_error_rate'])
    evidence.update(reward=config['reward'], reward_scope=config['reward'], market_proxy=market_proxy(config),
                    family_error_rate=alpha, min_exposure_ratio=config['min_exposure_ratio'],
                    hac_lag=lag, hac_lag_sessions=lag, rows_counted=counted,
                    critical_value_simulations=config['critical_value_simulations'],
                    inert_counterfactual=deepcopy(config['inert_counterfactual']),
                    cutover_warm_start=deepcopy(config['cutover_warm_start']))
    if exec_aware:
        evidence.update(exit_window=exit_window, overlap_sessions=overlap_sessions)
    if unavailable:
        evidence['unavailable_arms'] = dict(sorted(unavailable.items()))
    if prior_cfg is None:
        challengers = [arm for arm in arms
                       if arm['id'] != 'base' and arm['id'] not in unavailable
                       and not overlap.get(arm['id'], {}).get('identical_to_base')]
        statistics = {}
        for arm in arms:
            deltas, market, sessions, _ = series[arm['id']]
            stats = market_neutral_edge(deltas, market, window=window, half_life=half_life, lag=lag)
            candidate = (arm['id'] != 'base' and arm['id'] not in unavailable
                         and not overlap.get(arm['id'], {}).get('identical_to_base'))
            if candidate and stats['mean'] is not None:
                critical = (critical_value(stats['samples'], len(challengers), alpha, window, half_life, lag,
                                           config['critical_value_simulations'], overlap_sessions=overlap_sessions)
                            if exec_aware else
                            critical_value(stats['samples'], len(challengers), alpha, window, half_life, lag,
                                           config['critical_value_simulations']))
            else:
                critical = None
            stats.update(critical_value=critical, last_session=sessions[-1] if sessions else None,
                         lower_bound=(stats['mean'] - critical * stats['standard_error'] if critical is not None else None),
                         **overlap.get(arm['id'], {}))
            if arm['id'] in unavailable:
                stats.update(available=False, unavailable_reason=unavailable[arm['id']])
            statistics[arm['id']] = {**stats, 'definition_digest': arm['definition_digest'],
                                     'effective_digest': arm['effective_digest']}
        if not any_rows:
            return chosen('base', 'cold_start_base', statistics)
        bounds = [(stat['lower_bound'], arm_id) for arm_id, stat in statistics.items()
                  if arm_id != 'base' and arm_id not in unavailable
                  and stat['lower_bound'] is not None and stat['lower_bound'] > 0]
        if not bounds:
            return chosen('base', 'no_calibrated_edge', statistics)
        best = max(bound for bound, _ in bounds)
        leaders = [arm_id for bound, arm_id in bounds if bound == best]
        if len(leaders) != 1:
            return chosen('base', 'tied_paired_edge', statistics)
        return chosen(leaders[0], 'learned_policy', statistics)

    # Prior path (SPEC §4.1, §8 #1/#4/#5/#9, §10 #2, §15 F1): fail-closed on reward, evidence_through, or digest mismatch.
    eq_sessions = int(prior_cfg['equivalent_sessions'])
    guard_k = float(prior_cfg['live_bleed_guard_k'])

    # Available non-base arms with a matched prior stay candidates even if all live days were identical_to_base (F1).
    def _is_prior_candidate(arm):
        arm_id = arm['id']
        if arm_id == 'base' or arm_id in unavailable:
            return False
        if prior_global_ok and arm['definition_digest'] in prior_arms_map:
            return True
        return not overlap.get(arm_id, {}).get('identical_to_base')

    challengers = [arm for arm in arms if _is_prior_candidate(arm)]
    live_by_arm = {}
    live_resid_by_arm = {}
    live_shares_by_arm = {}
    for arm in arms:
        deltas, market, sessions, _ = series[arm['id']]
        live_stats = market_neutral_edge(deltas, market, window=window, half_life=half_life, lag=lag)
        live_by_arm[arm['id']] = (live_stats, sessions)
        if live_stats['mean'] is not None:
            recent = np.asarray(list(deltas)[-window:], float)
            proxy_arr = np.asarray(list(market)[-window:], float)
            arm_shares = _decay_shares(len(recent), half_life)
            live_shares_by_arm[arm['id']] = arm_shares
            live_resid_by_arm[arm['id']] = _live_residual_std(recent, proxy_arr, arm_shares)
        else:
            live_shares_by_arm[arm['id']] = None
            live_resid_by_arm[arm['id']] = None

    matched_arms, unmatched_arms = [], []
    merged_by_arm = {}
    for arm in challengers:
        arm_id = arm['id']
        prior_arm = prior_arms_map.get(arm['definition_digest'])
        if prior_global_ok and prior_arm is not None:
            matched_arms.append(arm_id)
            merged_by_arm[arm_id] = merge_prior_and_live(
                prior_arm, live_by_arm[arm_id][0], equivalent_sessions=eq_sessions,
                live_residual_std=live_resid_by_arm[arm_id],
                live_shares=live_shares_by_arm[arm_id],
                overlap_sessions=overlap_sessions)
        else:
            unmatched_arms.append(arm_id)
            merged_by_arm[arm_id] = None

    prior_used = bool(prior_global_ok and matched_arms)
    prior_reason = ('applied' if prior_used
                    else 'reward_semantic_mismatch' if not reward_matches
                    else 'arm_reference_exposure_cap_mismatch' if not eref_matches
                    else 'evidence_through_not_before_signal' if not evidence_through_ok
                    else 'all_arms_unavailable' if (unavailable and not challengers)
                    else 'definition_digest_mismatch')
    evidence['prior'] = {
        'schema': prior_cfg['schema'],
        'evidence_sha256': prior_cfg['evidence_sha256'],
        'evidence_through': evidence_through,
        'reward': prior_cfg['reward'],
        'arm_reference_exposure_cap': prior_eref,
        'allocator_note': prior_cfg['allocator_note'],
        'equivalent_sessions': eq_sessions,
        'live_bleed_guard_k': guard_k,
        'used': prior_used,
        'reason': prior_reason,
        'matched_arms': sorted(matched_arms),
        'unmatched_arms': sorted(unmatched_arms),
    }

    # Build per-challenger unit-scale s0 vector for joint family-wise critical value calibration.
    def _s0_unit_for(arm):
        arm_id = arm['id']
        return prior_s0_unit(
            merged_by_arm.get(arm_id),
            live_residual_std=live_resid_by_arm.get(arm_id),
            live_shares=live_shares_by_arm.get(arm_id),
            overlap_sessions=overlap_sessions,
            equivalent_sessions=eq_sessions,
        )

    prior_s0_units = tuple(_s0_unit_for(arm) for arm in challengers)
    # SPEC §16 F1: feed the live-bleed guard the same context, same 60-day window (live + admitted
    # warm-start rows) WITHOUT excluding `known_date <= evidence_through`, while keeping posterior
    # merge, critical value, and `evidence_through` filtering completely untouched (zero double-count).
    if prior_used and counted.get('excluded_by_prior_evidence_through', 0) > 0:
        guard_series, _, guard_counted = _v3_series(
            config, arms, ledger, context=context, signal_date=signal_date,
            after_known_date=None,
        )
        if exec_aware:
            guard_exit_window = guard_counted.get('max_exit_window')
            if guard_exit_window is None:
                guard_exit_window = int(config['hac_lag_sessions']) + 1
            guard_lag = guard_exit_window - 1
            guard_overlap = guard_exit_window
        else:
            guard_lag = config['hac_lag_sessions']
            guard_overlap = 1
    else:
        guard_series = series
        guard_lag = lag
        guard_overlap = overlap_sessions

    bleed_blocked_arms = {}
    statistics = {}
    for arm in arms:
        arm_id = arm['id']
        live_stats, sessions = live_by_arm[arm_id]
        candidate = _is_prior_candidate(arm)
        merged = merged_by_arm.get(arm_id) if candidate else None
        prior_arm = prior_arms_map.get(arm['definition_digest']) if (prior_global_ok and candidate) else None
        bleed_guard = None
        if merged is not None:
            eff_mean = merged['mean']
            eff_se = merged['standard_error']
            obs_for_c = live_stats['samples'] if merged['live_used'] else 0
            critical = critical_value_with_prior(
                obs_for_c, prior_s0_units, alpha, window, half_life, lag,
                config['critical_value_simulations'], overlap_sessions=overlap_sessions)
            lower = eff_mean - critical * eff_se if critical is not None else None
            g_deltas, g_market, _, _ = guard_series[arm_id]
            g_mean, g_se, g_used, g_sessions = _compute_guard_live_inputs(
                g_deltas, g_market, window=window, half_life=half_life,
                lag=guard_lag, overlap_sessions=guard_overlap,
                prior_residual_std=prior_arm.get('residual_std'),
            )
            bleed_guard = evaluate_live_bleed_guard(
                g_mean,
                g_se,
                live_used=g_used,
                guard_k=guard_k,
                sessions=g_sessions,
            )
            if bleed_guard['blocked']:
                bleed_blocked_arms[arm_id] = {
                    'reason': bleed_guard['reason'],
                    'live_mean': bleed_guard['live_mean'],
                    'live_se': bleed_guard['live_se'],
                    'k': bleed_guard['k'],
                    'upper_bound': bleed_guard['upper_bound'],
                    'sessions': bleed_guard['sessions'],
                }
            prior_ev = {'used': True, 'mean': float(prior_arm['mean']),
                        'standard_error': float(prior_arm['standard_error']),
                        's0': merged['s0'], 'sessions': int(prior_arm['sessions']),
                        'prior_residual_std': merged['prior_residual_std'],
                        'residual_std': merged['residual_std'],
                        'residual_std_rule': merged['residual_std_rule'],
                        'reason': None}
        else:
            eff_mean = live_stats['mean']
            eff_se = live_stats['standard_error']
            if (prior_used and candidate and live_stats['mean'] is not None
                    and eff_se is not None and math.isfinite(eff_se) and eff_se > 0
                    and live_shares_by_arm[arm_id] is not None):
                eff_se = overlap_floored_live_se(
                    eff_se, live_resid_by_arm[arm_id], live_shares_by_arm[arm_id], overlap_sessions)
                if not math.isfinite(eff_se) or eff_se <= 0:
                    eff_mean = None
                    eff_se = None
            if candidate and eff_mean is not None and eff_se is not None:
                critical = critical_value_with_prior(
                    live_stats['samples'], prior_s0_units, alpha, window, half_life, lag,
                    config['critical_value_simulations'], overlap_sessions=overlap_sessions)
                lower = eff_mean - critical * eff_se if critical is not None else None
            else:
                critical = None
                lower = None
            prior_ev = {'used': False,
                        'reason': ('base_arm' if arm_id == 'base'
                                   else 'arm_unavailable' if arm_id in unavailable
                                   else 'reward_semantic_mismatch' if not reward_matches
                                   else 'arm_reference_exposure_cap_mismatch' if not eref_matches
                                   else 'evidence_through_not_before_signal' if not evidence_through_ok
                                   else 'identical_to_base' if not candidate
                                   else 'definition_digest_mismatch')}
        live_ev = {**live_stats, 'residual_std': live_resid_by_arm[arm_id]}
        if merged is not None and merged['live_used']:
            live_ev['effective_standard_error'] = merged['live_standard_error']
        elif prior_used and candidate and live_stats['mean'] is not None and eff_se is not None:
            live_ev['effective_standard_error'] = eff_se
        post_ev = {'mean': eff_mean, 'standard_error': eff_se, 'critical_value': critical, 'lower_bound': lower}
        stats = {**live_stats, 'mean': eff_mean, 'standard_error': eff_se,
                 'critical_value': critical, 'last_session': sessions[-1] if sessions else None,
                 'lower_bound': lower, 'prior': prior_ev, 'live': live_ev, 'posterior': post_ev,
                 **overlap.get(arm_id, {})}
        if bleed_guard is not None:
            stats['live_bleed_guard'] = bleed_guard
            if bleed_guard['blocked']:
                stats['disqualified'] = True
                stats['disqualified_reason'] = bleed_guard['reason']
        if arm_id in unavailable:
            stats.update(available=False, unavailable_reason=unavailable[arm_id])
        statistics[arm_id] = {**stats, 'definition_digest': arm['definition_digest'],
                              'effective_digest': arm['effective_digest']}

    evidence['prior']['live_bleed_blocked_arms'] = dict(sorted(bleed_blocked_arms.items()))

    if not any_rows and not prior_used:
        evidence['decision_reason'] = f'prior_rejected_{prior_reason}:cold_start_base'
        return chosen('base', 'cold_start_base', statistics)
    bounds = [(stat['lower_bound'], arm_id) for arm_id, stat in statistics.items()
              if arm_id != 'base' and arm_id not in unavailable
              and not stat.get('disqualified')
              and stat['lower_bound'] is not None and stat['lower_bound'] > 0]
    if not bounds:
        blocked_would_win = any(
            statistics[arm_id]['lower_bound'] is not None and statistics[arm_id]['lower_bound'] > 0
            for arm_id in bleed_blocked_arms
        )
        evidence['decision_reason'] = (
            'live_bleed_guard_fallback_base' if (prior_used and blocked_would_win)
            else 'posterior_below_threshold' if prior_used
            else f'prior_rejected_{prior_reason}:no_calibrated_edge'
        )
        return chosen('base', 'no_calibrated_edge', statistics)
    best = max(bound for bound, _ in bounds)
    leaders = [arm_id for bound, arm_id in bounds if bound == best]
    if len(leaders) != 1:
        evidence['decision_reason'] = 'tied_paired_edge'
        return chosen('base', 'tied_paired_edge', statistics)
    winner = leaders[0]
    winner_merged = merged_by_arm.get(winner)
    if winner_merged is not None:
        if winner_merged['live_used']:
            evidence['decision_reason'] = 'posterior_edge'
        elif overlap.get(winner, {}).get('identical_to_base'):
            evidence['decision_reason'] = 'prior_only_identical_live'
        else:
            evidence['decision_reason'] = 'prior_only_edge'
    else:
        evidence['decision_reason'] = 'live_only_edge'
    return chosen(winner, 'learned_policy', statistics)
