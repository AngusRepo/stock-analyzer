"""One full-L3 -> L4 -> portfolio boundary with replayable account evidence."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import math
import time
import numpy as np

from services.l4_distribution import MODELS, OWNER, SCHEMA, digest, finite, features, predict, validate_bundle
from services.alpha_model_roster import model_order, validate_order
from services.l4_portfolio import allocate
from services.l4_l3_baseline import native_baseline, attach_baseline
from services.similarity_evidence import ledoit_wolf_covariance
from services.l4_numeric_contract import DAILY_VOL_FLOOR, MIN_RETURN_OBSERVATIONS, WEIGHT_SUPPORT
from services.l4_opb_selection import (POLICY_SCHEMA, arm_policies, context_identity, decision_inputs_digest, is_v2,
    is_v3, market_proxy, min_weight_for_value, objective_costs, risk_envelope, select_arm, validate_arms, validate_constraints)

PLAN_SCHEMA = 'l4-portfolio-plan-v1'
# Card #927: plans carrying compact `excluded_pairs_v2` use v2 schema_version so pre-927 Workers
# (which read `c.excluded_pairs ?? []`) fail closed with `l4_plan_contract_invalid` instead of
# silently treating v2 plans as having zero pair constraints on rollback or misordered deploy.
# `distribution_policy_identity` keeps PLAN_SCHEMA so policy_identity stays unchanged.
PLAN_SCHEMA_V2 = 'l4-portfolio-plan-v2'

# Card #231 (SPEC 12/24 + CR r1 F1): fixed primary-reason priority (lower rank wins).
# Any outbox veto reason outside this table has rank 0 (highest priority).
# `unknown_source` sits last so any unlabelled forbidden source never masquerades as `veto`.
FORBIDDEN_BUY_REASON_PRIORITY = (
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
_FORBIDDEN_BUY_REASON_RANK = {code: idx + 1 for idx, code in enumerate(FORBIDDEN_BUY_REASON_PRIORITY)}


def forbidden_buy_reason_rank(reason: str) -> int:
    """Return priority rank for a forbidden_buy reason (lower wins; outbox vetoes rank 0)."""
    return _FORBIDDEN_BUY_REASON_RANK.get(reason, 0)


def _risk_overlay_skip_reasons(overlay) -> list[str]:
    if not isinstance(overlay, dict):
        return []
    reasons: list[str] = []
    flags = set(overlay.get('flags') or ())
    admission = overlay.get('extreme_vol_admission')
    admission_admitted = isinstance(admission, dict) and admission.get('status') == 'admitted'
    if overlay.get('liquidity_level') == 'low' or 'low_liquidity' in flags:
        reasons.append('liquidity')
    if (overlay.get('volatility_level') == 'extreme' or 'extreme_volatility' in flags) and not admission_admitted:
        reasons.append('extreme_volatility')
    return reasons


def native_features(row, prediction, identity=None):
    if identity is not None:
        ensemble = prediction.get("ensemble_v2") or {}
        for key, source in (("artifact_id","artifact_id"),("payload_checksum","artifact_checksum"),
                            ("cohort_id","cohort_id"),("base_artifact_set_checksum","base_artifact_set_checksum")):
            if ensemble.get(source) != identity.get(key):
                raise ValueError("l4_distribution_prediction_lineage_mismatch:" + key)
        if (ensemble.get("avg_rank_semantic") != "compatibility_alias_probability_positive_net_return"
                or ensemble.get("lineage_status") != "complete"):
            raise ValueError("l4_distribution_native_ensemble_semantic_mismatch")
    from services.recommendation_service import _per_model_signal_payload
    from services.l4_alpha_ev_producer import _feature_value
    declared = prediction.get("ensemble_v2", {}).get("model_order")
    order = validate_order(declared) if declared else model_order(prediction.get("rank_scores") or {})
    result = {}
    optional = (prediction.get('l3_model_eligibility') or {}).get('sequence_models') or {}
    lineage = prediction.get('model_score_lineage') or {}
    selected = lineage.get('selected_models')
    selection_attested = (isinstance(selected,list) and bool(selected) and set(selected)<=set(order)
        and lineage.get('coverage_policy')=='validated-bundle-selected-core-sequence-missingness-v1'
        and lineage.get('ensemble_payload_checksum')==prediction.get('ensemble_v2',{}).get('artifact_checksum')
        and lineage.get('complete') is True)
    for model in order:
        payload = _per_model_signal_payload(prediction, model)
        raw, rank = payload.get('raw_score'), payload.get('rank_score')
        available = raw is not None and rank is not None
        if not available:
            missing = optional.get(model) or {}
            excluded_by_l3 = selection_attested and model not in selected
            optional_history_missing = (model in order[5:] and missing.get('eligible') is False
                and missing.get('reason') == 'active8_sequence_history_contract_unmet_optional_masked')
            optional_rank_missing = (selection_attested and model in order[5:]
                and model in lineage.get('optional_missing_models',[]))
            if not (excluded_by_l3 or optional_history_missing or optional_rank_missing):
                raise ValueError('l4_distribution_native_model_missing:' + model)
            raw = rank = None
        result.update({f'{model}_raw': raw, f'{model}_rank': rank, f'{model}_available': int(available)})
    for key in ('ml_edge_norm','ensemble_directional_margin'):
        result[key] = _feature_value(key,row,prediction)
    if identity is not None:
        from services.recommendation_service import calculate_ml_score, _rescale_score
        expected_edge = _rescale_score(calculate_ml_score(prediction['ensemble_v2'],prediction),30,25)/25
        if abs(result['ml_edge_norm']-expected_edge)>1e-10:
            raise ValueError('l4_distribution_ml_edge_semantic_mismatch')
    return features(result)


def missing_l3_evidence(prediction, identity, signal_date):
    """Only attested coverage gaps may abstain locally; integrity errors still fail."""
    lineage = prediction.get('model_score_lineage') or {}
    blockers = lineage.get('blockers') or []
    if (lineage.get('complete') is False and blockers
            and lineage.get('coverage_policy') == 'validated-bundle-selected-core-sequence-missingness-v1'
            and lineage.get('ensemble_payload_checksum') == identity['payload_checksum']
            and lineage.get('run_date') == signal_date
            and all(reason == 'selected_model_evidence_missing' or reason.startswith('rank_missing:')
                    for reason in blockers)):
        return list(blockers)
    return None


def distribution_policy_identity(policy,identity):
    from services.l4_opb_selection import canonical_opb
    # A default market proxy written into KV is the same policy (identity unchanged).
    opb={k:v for k,v in canonical_opb(policy.get('opb') or {'enabled':False}).items() if k!='approved_policy_identity'}
    body={'model':policy['artifact']['model_checksum'],'l3':identity,
          'constraints':policy['constraints'],'opb_policy':opb,'schema':PLAN_SCHEMA}
    if policy.get('sealedExecution') is not None:body['sealed_execution']=policy['sealedExecution']
    # Absent on the v1 shape, so v1 identities stay byte-identical.
    if policy.get('policy_schema') is not None:body['policy_schema']=policy['policy_schema']
    return digest(body)


def choose_opb(policy, ledger, identity, signal_date):
    """Native nonstationary reward estimator, backed by this policy's account.

    Reuse the existing 60-observation / 20-observation half-life estimator and
    effective-sample UCB. No fabricated prior observations or stock truncation.
    Validate every arm before cold-start or selection, including dormant arms.
    """
    from datetime import date
    from services.online_portfolio_bandit import (
        _decayed_reward_stats, _ucb_score, REWARD_WINDOW_DAYS, REWARD_HALF_LIFE_DAYS,
    )
    date.fromisoformat(signal_date)
    base = deepcopy(policy['constraints'])
    config = policy.get('opb') or {}
    if not config.get('enabled'):
        return base, {'enabled': False, 'status': 'fixed_policy', 'arm_id': 'base'}
    arms = config.get('arms') or []
    if not arms or config.get('approved_policy_identity') != identity:
        raise ValueError('l4_distribution_opb_policy_identity_missing')
    ids = [arm['id'] for arm in arms]
    if 'base' not in ids or next(arm for arm in arms if arm['id']=='base').get('constraints'):
        raise ValueError('l4_distribution_opb_base_arm_required')
    if len(ids) != len(set(ids)) or any(not isinstance(key,str) or not key for key in ids):
        raise ValueError('l4_distribution_opb_duplicate_arm')
    exploration = finite(config.get('exploration',0.), 'opb_exploration')
    if not 0 <= exploration <= 1:
        raise ValueError('l4_distribution_opb_exploration_invalid')
    policies = {}
    for arm in arms:
        overrides = arm.get('constraints') or {}
        if set(overrides) - {'risk_aversion','exposure_cap','name_cap','min_weight'}:
            raise ValueError('l4_distribution_opb_forbidden_override')
        updated = {**base, **overrides}
        for key in overrides:
            updated[key] = finite(overrides[key], 'opb_'+key)
        if (not 0 <= updated['exposure_cap'] <= base['exposure_cap']
                or not 0 < updated['name_cap'] <= base['name_cap']
                or not 0 <= updated['min_weight'] <= 1
                or finite(updated.get('risk_aversion',2.),'risk_aversion') < 0):
            raise ValueError('l4_distribution_opb_exceeds_hard_risk')
        policies[arm['id']] = updated
    rewards, seen = {key: [] for key in ids}, set()
    for item in ledger:
        if item.get('policy_identity') != identity or item.get('complete') is not True:
            continue
        known = item.get('known_date')
        if (not isinstance(known,str) or not known < signal_date
                or item.get('reward_kind') != 'complete_policy_account_net_return'
                or item.get('arm_id') not in rewards):
            raise ValueError('l4_distribution_opb_reward_contract_invalid')
        date.fromisoformat(known)
        # One closed account interval per arm/day; never count duplicate reads.
        key = (item['arm_id'],known)
        if key in seen:
            raise ValueError('l4_distribution_opb_duplicate_reward')
        seen.add(key)
        rewards[item['arm_id']].append({'known_date':known,'reward':finite(item['reward'],'opb_reward')})
    stats = {}
    for arm_id, history in rewards.items():
        stat = _decayed_reward_stats(sorted(history,key=lambda r:r['known_date']))
        stats[arm_id] = stat or {'samples':0.,'effective_samples':0.,'reward_mean':0.}
    total = sum(stat['effective_samples'] for stat in stats.values())
    evidence = {'enabled':True, 'reward_scope':'complete_policy_account',
        'reward_estimator':'sliding_window_exponential_decay',
        'window_observations':REWARD_WINDOW_DAYS, 'half_life_observations':REWARD_HALF_LIFE_DAYS,
        'samples':sum(int(stat['samples']) for stat in stats.values()),
        'effective_samples':total, 'arm_statistics':stats, 'fabricated_prior_samples':0}
    if not total:
        return base, {**evidence,'status':'cold_start_base','arm_id':'base'}
    for stat in stats.values():
        stat['ucb_score'] = _ucb_score(
            {'samples':stat['effective_samples'],'reward_mean':stat['reward_mean']},total,exploration)
    selected = max(ids,key=lambda key:(stats[key]['ucb_score'],key))
    return policies[selected], {**evidence,'status':'learned_policy','arm_id':selected}


def validate_opb_policy(policy, identity, signal_date):
    """Release-time validation for either policy shape; reads no rewards."""
    if not is_v2(policy):
        choose_opb(policy, [], identity, signal_date)
        return
    validate_constraints(policy['constraints'])
    validate_arms(policy)
    if policy['opb'].get('enabled') and policy['opb'].get('approved_policy_identity') != identity:
        raise ValueError('l4_distribution_opb_policy_identity_missing')


def _ehat_missing_reason(evidence, scored):
    if scored:
        return None
    return 'r33_rank_pool_missing' if evidence is None else evidence['unscored_reason']


def _build_base_forbidden(symbols, account, by_symbol, holdings, unavailable, held_outside_projected, halted_locked, dated_risk, hard):
    symbol_set = set(symbols)
    account_forbidden = set(account.get('forbidden_buys', [])) & symbol_set
    forbidden = account_forbidden | set(unavailable) | held_outside_projected
    forbidden_reasons: dict[str, str] = {}

    def record_forbidden_reason(symbol: str, reason: str) -> None:
        if symbol not in symbol_set:
            return
        cleaned = reason.strip() if isinstance(reason, str) else ''
        if not cleaned:
            return
        existing = forbidden_reasons.get(symbol)
        if existing is None or forbidden_buy_reason_rank(cleaned) < forbidden_buy_reason_rank(existing):
            forbidden_reasons[symbol] = cleaned

    raw_account_reasons = account.get('forbidden_buy_reasons')
    account_reasons = raw_account_reasons if isinstance(raw_account_reasons, dict) else {}
    for symbol in sorted(account_forbidden):
        account_reason = account_reasons.get(symbol)
        if isinstance(account_reason, str) and account_reason.strip():
            record_forbidden_reason(symbol, account_reason)
        elif symbol in halted_locked:
            record_forbidden_reason(symbol, 'halted_holding')
        elif symbol in holdings:
            # Legacy pre-231 snapshot without forbidden_buy_reasons: held account bans are held_no_add.
            record_forbidden_reason(symbol, 'held_no_add')
    for symbol in sorted(unavailable):
        record_forbidden_reason(symbol, 'prediction_unavailable')
    for symbol in sorted(held_outside_projected):
        record_forbidden_reason(symbol, 'held_outside_pool')
    if dated_risk is not None:
        forbidden.update(dated_risk['forbidden_buys'])
        for symbol in sorted(dated_risk['forbidden_buys']):
            record_forbidden_reason(symbol, 'risk_history_insufficient')
    if hard.get('buys_halted'):
        forbidden.update(symbols)
        for symbol in symbols:
            record_forbidden_reason(symbol, 'buys_halted')
    for symbol, row in by_symbol.items():
        context = row.get('alpha_context')
        overlay = context.get('risk_overlay') if isinstance(context, dict) else None
        not_eligible = row.get('eligible_for_pending_buy') not in (1, True)
        risk_skipped = row.get('risk_skip') is True or (isinstance(overlay, dict) and overlay.get('skip') is True)
        if not_eligible or risk_skipped:
            forbidden.add(symbol)
            if risk_skipped:
                overlay_reasons = _risk_overlay_skip_reasons(overlay)
                for r in overlay_reasons:
                    record_forbidden_reason(symbol, r)
                if not overlay_reasons and not not_eligible:
                    record_forbidden_reason(symbol, 'not_eligible')
            if not_eligible:
                record_forbidden_reason(symbol, 'not_eligible')
    return forbidden, forbidden_reasons


def prepare_replay_day_context(recommendations, policy, *, return_history):
    """Precompute read-only, arm-invariant day inputs once across all OPB replay arms.

    Never used on the formal allocation path (`run()` admits it only with `forced_arm`
    and no `evidence_sink`). Every computation is identical to `run()` and numpy arrays
    are marked read-only so no arm can mutate shared state.
    """
    from services.l4_opb_replay_timing import current_day_timing
    _timing = current_day_timing()
    _t_prep = time.perf_counter() if _timing is not None else 0.0
    runtime = policy.get('runtime') or {}
    if not is_v2(policy):
        raise ValueError('l4_distribution_shared_context_not_admitted')
    if policy.get('policy_schema') not in (None, POLICY_SCHEMA):
        raise ValueError('l4_distribution_policy_schema_invalid')
    if policy.get('scope') != 'paper':
        raise ValueError('l4_distribution_scope_invalid')
    signal_date = runtime['signal_date']
    identity = runtime['l3_identity']
    bundle = policy['artifact']
    from services.l3_equal_weight_bundle import is_r33_bundle, UTILITY_SEMANTIC as R33_UTILITY
    r33_bundle = is_r33_bundle(bundle)
    validate_bundle(bundle, l3_identity=identity, signal_date=signal_date, require_paper_release=True)
    account = runtime['account']
    if account.get('schema_version') != 'l4-account-context-v1' or account.get('account_id') != 1:
        raise ValueError('l4_distribution_account_contract_invalid')
    if account.get('signal_date') != signal_date or account.get('complete') is not True:
        raise ValueError('l4_distribution_account_stale_or_incomplete')
    nav = finite(account['nav'], 'nav')
    available_cash = finite(account['available_cash'], 'available_cash')
    if nav <= 0 or available_cash < 0:
        raise ValueError('l4_distribution_account_value_invalid')
    by_symbol = {row['symbol']: row for row in recommendations}
    if len(by_symbol) != len(recommendations):
        raise ValueError('l4_distribution_duplicate_candidate')
    holdings = {position['symbol']: position for position in account['holdings']}
    if len(holdings) != len(account['holdings']):
        raise ValueError('l4_distribution_duplicate_holding')
    held_outside = set(holdings) - set(by_symbol)
    halted_holdings = account.get('halted_holdings') or []
    halted_locked = {str(item['symbol']) for item in halted_holdings if isinstance(item, dict) and item.get('symbol') in holdings}
    locked = set(account.get('locked_symbols') or []) | halted_locked | (set() if r33_bundle else held_outside)
    symbols = sorted(set(by_symbol) | set(holdings))
    predictions = runtime['predictions']
    r33_evidence = r33_projection = None
    held_outside_projected = set()
    if r33_bundle:
        from services.l3_equal_weight_bundle import project
        feature_rows, outputs, r33_unscored, r33_evidence, r33_projection = project(
            runtime.get('r33_rank_pool') or {}, bundle=bundle, identity=identity, signal_date=signal_date,
            candidates=by_symbol, holdings=holdings, predictions=predictions)
        unavailable = {s: reasons for s, reasons in r33_unscored.items() if s in by_symbol}
        held_outside_projected = {s for s in held_outside & set(outputs)
                                  if outputs[s].get('role') == 'holding_outside_pool'}
        locked.update(held_outside - held_outside_projected)
    else:
        unavailable = {s: reasons for s in sorted(by_symbol)
            if (reasons := missing_l3_evidence(predictions[s], identity, signal_date))}
    locked.update(set(unavailable) & set(holdings))
    modeled = sorted(set(by_symbol) - set(unavailable))
    if not r33_bundle:
        feature_rows = [{'symbol': s, 'features': native_features(by_symbol[s], predictions[s], identity),
                         'l3_baseline': native_baseline(predictions[s], identity)} for s in modeled]
        outputs = dict(zip(modeled,
            [attach_baseline(output, row['l3_baseline']) for row, output in
             zip(feature_rows, predict(feature_rows, bundle['model']) if feature_rows else [], strict=True)], strict=True))
    allocation_model_checksum = bundle['model_checksum']
    policy_identity = distribution_policy_identity(policy, identity)
    validate_constraints(policy['constraints'])
    envelope = risk_envelope(account, nav)
    hard = account['risk_limits']
    resolved_arm_policies = arm_policies(policy, envelope)
    context_id = context_identity(policy, identity)
    from services.l4_dated_risk import is_dated_risk, estimate_risk
    dated_risk = None
    if is_dated_risk(return_history):
        if return_history['signal_date'] != signal_date:
            raise ValueError('l4_risk_packet_date_mismatch')
        if return_history.get('checksum') != digest({k: v for k, v in return_history.items() if k != 'checksum'}):
            raise ValueError('l4_risk_packet_checksum_invalid')
        dated_risk = estimate_risk(return_history, symbols) if symbols else None
        if any(dated_risk['coverage'][s]['observations'] < MIN_RETURN_OBSERVATIONS for s in holdings if s not in halted_locked):
            raise ValueError('l4_risk_held_observations_insufficient')
    else:
        for symbol in symbols:
            history = return_history.get(symbol) or []
            if len(history) < MIN_RETURN_OBSERVATIONS or any(not math.isfinite(float(v)) for v in history):
                raise ValueError('l4_distribution_risk_history_missing:' + symbol)
    horizon = policy['constraints'].get('covariance_horizon_sessions', 5)
    if type(horizon) is not int or horizon not in (1, 5):
        raise ValueError('l4_covariance_horizon_invalid')
    base_covariance = np.asarray(
        (dated_risk or ledoit_wolf_covariance(symbols, return_history, daily_vol_floor=DAILY_VOL_FLOOR))['covariance']
    ).reshape(len(symbols), len(symbols)) * horizon
    dated_history = ({k: v for k, v in dated_risk.items() if k not in ('covariance', 'graph_correlation')}
                     if dated_risk is not None else None)
    current = [finite(holdings[s]['market_value'], 'holding_value') / nav if s in holdings else 0. for s in symbols]
    gross = [outputs[s]['expected_return_gross'] if s in outputs else 0. for s in symbols]
    capital = min(1., sum(current) + available_cash / nav)
    base_forbidden, base_forbidden_reasons = _build_base_forbidden(
        symbols, account, by_symbol, holdings, unavailable, held_outside_projected, halted_locked, dated_risk, hard)
    from services.l4_position_constraints import position_constraints
    membership_groups, excluded_pairs = position_constraints(symbols, by_symbol, holdings, return_history, hard)
    from services.l4_sealed_execution import execution_inputs, aligned_covariance
    execution_config, trade_uncertainty, buy_extra, sell_extra = execution_inputs(
        policy, runtime, symbols, allocation_model_checksum, signal_date, horizon)
    exec_runtime = runtime
    if execution_config and execution_config.get('require_matched_risk_horizon') and 'five_session_risk_evidence' not in runtime:
        from services.l4_execution_evidence import measured_five_session_covariance, policy_covariance_estimator
        exec_runtime = {**runtime, 'five_session_risk_evidence': measured_five_session_covariance(
            return_history, symbols, execution_config['minimum_covariance_windows'],
            estimator=policy_covariance_estimator(execution_config))}
    covariance, horizon_evidence = aligned_covariance(execution_config, exec_runtime, symbols, signal_date, horizon, base_covariance)
    if horizon_evidence is not None:
        horizon_forbidden = set(horizon_evidence.get('forbidden_buys', []))
        if horizon_forbidden & (set(holdings) - halted_locked):
            raise ValueError('l4_five_session_held_observations_insufficient')
    for arr in (covariance, trade_uncertainty, buy_extra, sell_extra):
        arr.setflags(write=False)
    from services.l4_allocation_contract import full_l3_attribution
    if _timing is not None:
        _t_attr = time.perf_counter()
        _timing.build_model_s += _t_attr - _t_prep
    else:
        _t_attr = 0.0
    attribution = full_l3_attribution(
        by_symbol, predictions, outputs, feature_rows,
        model_feature_names=bundle['model']['feature_names'] if r33_bundle else bundle['model']['recipe']['names'],
        unavailable=unavailable,
        utility_semantic=R33_UTILITY if r33_bundle else 'five_session_gross_decimal')
    if _timing is not None:
        _timing.post_calc_s += time.perf_counter() - _t_attr
    return {
        'signal_date': signal_date,
        'l3_identity': identity,
        'rec_count': len(recommendations),
        'bundle': bundle,
        'r33_bundle': r33_bundle,
        'account': account,
        'account_checksum': digest(account),
        'nav': nav,
        'by_symbol': by_symbol,
        'holdings': holdings,
        'halted_holdings': halted_holdings,
        'halted_locked': frozenset(halted_locked),
        'locked': frozenset(locked),
        'symbols': symbols,
        'predictions': predictions,
        'r33_evidence': r33_evidence,
        'r33_projection': r33_projection,
        'unavailable': unavailable,
        'modeled': modeled,
        'feature_rows': feature_rows,
        'outputs': outputs,
        'allocation_model_checksum': allocation_model_checksum,
        'policy_identity': policy_identity,
        'envelope': envelope,
        'hard': hard,
        'arm_policies': resolved_arm_policies,
        'context_id': context_id,
        'dated_risk': dated_risk,
        'dated_history': dated_history,
        'horizon': horizon,
        'current': current,
        'gross': gross,
        'capital': capital,
        'base_forbidden': frozenset(base_forbidden),
        'base_forbidden_reasons': base_forbidden_reasons,
        'membership_groups': membership_groups,
        'pair_exclusions': excluded_pairs,
        'execution_config': execution_config,
        'trade_uncertainty': trade_uncertainty,
        'buy_extra': buy_extra,
        'sell_extra': sell_extra,
        'covariance': covariance,
        'horizon_evidence': horizon_evidence,
        'attribution': attribution,
        'risk_groups_cache': {},
    }


def run(recommendations, policy, *, return_history, reward_ledger=(), evidence_sink=None, private_research=False, r2_shadow=None, forced_arm=None, shared_day_context=None, plan_only=False):
    runtime = policy.get('runtime') or {}
    v2 = is_v2(policy)
    if policy.get('policy_schema') not in (None, POLICY_SCHEMA):
        raise ValueError('l4_distribution_policy_schema_invalid')
    # A forced arm only replays a counterfactual; it is never a formal capture.
    if forced_arm is not None and (not v2 or evidence_sink is not None):
        raise ValueError('l4_distribution_forced_arm_not_admitted')
    if shared_day_context is not None and (forced_arm is None or not v2 or evidence_sink is not None or r2_shadow is not None or private_research):
        raise ValueError('l4_distribution_shared_context_not_admitted')
    if plan_only and (forced_arm is None or evidence_sink is not None):
        raise ValueError('l4_distribution_plan_only_not_admitted')
    signal_date = runtime['signal_date']
    identity = runtime['l3_identity']
    from services.l3_equal_weight_bundle import UTILITY_SEMANTIC as R33_UTILITY
    from services.l4_allocation_contract import risk_groups, full_l3_attribution
    from services.l4_sealed_execution import execution_inputs, seal_execution_evidence, aligned_covariance
    from services.l4_opb_replay_timing import current_day_timing
    _timing = current_day_timing()
    _t_run_start = time.perf_counter() if _timing is not None else 0.0
    _milp_before = _timing.highs_milp_s if _timing is not None else 0.0
    if shared_day_context is not None:
        if (shared_day_context['signal_date'] != signal_date
                or shared_day_context['l3_identity'] != identity
                or shared_day_context['rec_count'] != len(recommendations)
                or shared_day_context['policy_identity'] != distribution_policy_identity(policy, identity)):
            raise ValueError('l4_distribution_shared_context_mismatch')
        research = False
        inputs_digest = None
        bundle = shared_day_context['bundle']
        r33_bundle = shared_day_context['r33_bundle']
        account = shared_day_context['account']
        account_checksum = shared_day_context['account_checksum']
        nav = shared_day_context['nav']
        by_symbol = shared_day_context['by_symbol']
        holdings = shared_day_context['holdings']
        halted_holdings = shared_day_context['halted_holdings']
        halted_locked = shared_day_context['halted_locked']
        locked = shared_day_context['locked']
        symbols = shared_day_context['symbols']
        r33_evidence = shared_day_context['r33_evidence']
        r33_projection = shared_day_context['r33_projection']
        unavailable = shared_day_context['unavailable']
        modeled = shared_day_context['modeled']
        outputs = shared_day_context['outputs']
        allocation_model_checksum = shared_day_context['allocation_model_checksum']
        policy_identity = shared_day_context['policy_identity']
        constraints, opb = select_arm(
            policy, shared_day_context['arm_policies'], reward_ledger,
            identity=policy_identity, context=shared_day_context['context_id'],
            signal_date=signal_date, envelope=shared_day_context['envelope'], forced_arm=forced_arm)
        beta_ref = market_proxy(policy)
        constraints, groups, pressure, horizon, risk_evidence = risk_groups(
            symbols, return_history, by_symbol, holdings, constraints,
            dated_covariance_packet=shared_day_context['dated_risk'], beta_reference=beta_ref,
            shared_cache=shared_day_context['risk_groups_cache'])
        if horizon != shared_day_context['horizon']:
            raise ValueError('l4_distribution_shared_context_horizon_mismatch')
        if shared_day_context['dated_history'] is not None:
            risk_evidence['dated_history'] = dict(shared_day_context['dated_history'])
        current = shared_day_context['current']
        gross = shared_day_context['gross']
        capital = shared_day_context['capital']
        symbol_set = set(symbols)
        forbidden = set(shared_day_context['base_forbidden'])
        forbidden_reasons = dict(shared_day_context['base_forbidden_reasons'])

        def record_forbidden_reason(symbol: str, reason: str) -> None:
            if symbol not in symbol_set:
                return
            cleaned = reason.strip() if isinstance(reason, str) else ''
            if not cleaned:
                return
            existing = forbidden_reasons.get(symbol)
            if existing is None or forbidden_buy_reason_rank(cleaned) < forbidden_buy_reason_rank(existing):
                forbidden_reasons[symbol] = cleaned

        beta_ev = risk_evidence.get('beta')
        if beta_ev:
            if beta_ev.get('halt'):
                forbidden.update(symbols)
                for symbol in symbols:
                    record_forbidden_reason(symbol, 'beta_reference_halt')
            beta_forbidden = beta_ev.get('forbidden_due_to_beta') or ()
            forbidden.update(beta_forbidden)
            if not beta_ev.get('halt'):
                for symbol in sorted(beta_forbidden):
                    record_forbidden_reason(symbol, 'beta_unavailable')
        membership_groups = shared_day_context['membership_groups']
        excluded_pairs = shared_day_context['pair_exclusions']
        execution_config = shared_day_context['execution_config']
        trade_uncertainty = shared_day_context['trade_uncertainty']
        buy_extra = shared_day_context['buy_extra']
        sell_extra = shared_day_context['sell_extra']
        covariance = shared_day_context['covariance']
        horizon_evidence = shared_day_context['horizon_evidence']
        objective = objective_costs(
            constraints['buy_cost'] + buy_extra, constraints['sell_cost'] + sell_extra,
            policy['constraints']['cost_objective'])
        if horizon_evidence is not None:
            horizon_forbidden = set(horizon_evidence.get('forbidden_buys', []))
            forbidden.update(horizon_forbidden)
            for symbol in sorted(horizon_forbidden):
                record_forbidden_reason(symbol, 'risk_history_insufficient')
            risk_evidence['measured_covariance_horizon'] = horizon_evidence
        for symbol in sorted(halted_locked & forbidden):
            record_forbidden_reason(symbol, 'halted_holding')
        for symbol in sorted(forbidden - set(forbidden_reasons)):
            record_forbidden_reason(symbol, 'unknown_source')
        result = allocate(symbols=symbols, expected_gross=gross, covariance=covariance,
                          membership_groups=membership_groups, excluded_pairs=excluded_pairs,
                          trade_uncertainty=trade_uncertainty,
                          buy_cost_adjustments=buy_extra, sell_cost_adjustments=sell_extra,
                          current_weights=current, capital_available=capital,
                          name_caps={s: min(v, constraints['name_cap']) for s, v in (account.get('name_caps') or {}).items()},
                          locked_symbols=locked, forbidden_buys=forbidden, exposure_groups=groups, turnover_pressure=pressure,
                          objective_costs=objective, **constraints)
        for i, symbol in enumerate(symbols):
            if symbol in forbidden and result['weights'][symbol] > current[i] + WEIGHT_SUPPORT:
                raise ValueError('l4_plan_selected_non_executable:' + symbol)
        if _timing is not None:
            _t_post_start = time.perf_counter()
            _timing.build_model_s += max(0.0, (_t_post_start - _t_run_start) - (_timing.highs_milp_s - _milp_before))
        else:
            _t_post_start = 0.0
        attribution = shared_day_context['attribution']
        rows = None if plan_only else deepcopy(recommendations)
    else:
        # v3: the replay verifies the frozen snapshot against this, whatever was deployed since.
        inputs_digest = (decision_inputs_digest(recommendations, policy, return_history, reward_ledger)
                         if is_v3(policy) and forced_arm is None else None)
        bundle = policy['artifact']
        from services.l3_equal_weight_bundle import is_r33_bundle
        r33_bundle = is_r33_bundle(bundle)
        if r33_bundle and r2_shadow is not None:
            raise ValueError('r33_multiple_model_owners')
        research = private_research and policy.get('scope') == 'private_research'
        if r2_shadow is not None and not research:
            raise ValueError('l4_r2_formal_promotion_not_admitted')
        if policy.get('scope') != 'paper' and not research:
            raise ValueError('l4_distribution_scope_invalid')
        validate_bundle(bundle,l3_identity=identity,signal_date=signal_date,require_paper_release=not research)
        account = runtime['account']
        if account.get('schema_version') != 'l4-account-context-v1' or account.get('account_id') != 1:
            raise ValueError('l4_distribution_account_contract_invalid')
        if account.get('signal_date') != signal_date or account.get('complete') is not True:
            raise ValueError('l4_distribution_account_stale_or_incomplete')
        nav = finite(account['nav'], 'nav')
        available_cash = finite(account['available_cash'], 'available_cash')
        if nav <= 0 or available_cash < 0:
            raise ValueError('l4_distribution_account_value_invalid')
        rows = deepcopy(recommendations)
        by_symbol = {row['symbol']:row for row in rows}
        if len(by_symbol) != len(rows):
            raise ValueError('l4_distribution_duplicate_candidate')
        holdings = {position['symbol']:position for position in account['holdings']}
        if len(holdings) != len(account['holdings']):
            raise ValueError('l4_distribution_duplicate_holding')
        # Held names outside the routed pool have no alpha on the legacy path, so they
        # stay locked there. Missing alpha is never fake zero.
        held_outside = set(holdings)-set(by_symbol)
        halted_holdings = account.get('halted_holdings') or []
        halted_locked = {str(item['symbol']) for item in halted_holdings if isinstance(item, dict) and item.get('symbol') in holdings}
        locked = set(account.get('locked_symbols') or []) | halted_locked | (set() if r33_bundle else held_outside)
        symbols = sorted(set(by_symbol)|set(holdings))
        predictions = runtime['predictions']
        r33_evidence = r33_projection = None
        held_outside_projected = set()
        if r33_bundle:
            # R33: the attested rank pool owns z/score/E-hat. A name it did not score
            # is unavailable today with its reason; a missing model is z=0, not a drop.
            from services.l3_equal_weight_bundle import project
            feature_rows, outputs, r33_unscored, r33_evidence, r33_projection = project(
                runtime.get('r33_rank_pool') or {}, bundle=bundle, identity=identity, signal_date=signal_date,
                candidates=by_symbol, holdings=holdings, predictions=predictions)
            unavailable = {s: reasons for s, reasons in r33_unscored.items() if s in by_symbol}
            # The pool projects E-hat for held names outside it (role holding_outside_pool):
            # those enter the optimizer and may be trimmed or exited, never added. A held
            # name without E-hat, or one the pool scored under another role, stays locked
            # at its current weight (the Worker receipt admits only this role unserved).
            held_outside_projected = {s for s in held_outside & set(outputs)
                                      if outputs[s].get('role') == 'holding_outside_pool'}
            locked.update(held_outside - held_outside_projected)
        else:
            unavailable = {s: reasons for s in sorted(by_symbol)
                if (reasons := missing_l3_evidence(predictions[s], identity, signal_date))}
        # Missing evidence never authorizes liquidation or new buying. Its utility
        # coefficient is inert because zero/new or existing/held weights are fixed.
        locked.update(set(unavailable) & set(holdings))
        modeled = sorted(set(by_symbol) - set(unavailable))
        if r33_bundle:
            pass
        elif r2_shadow is None:
            feature_rows = [{'symbol':s,'features':native_features(by_symbol[s],predictions[s],identity),
                             'l3_baseline':native_baseline(predictions[s],identity)} for s in modeled]
            outputs = dict(zip(modeled,
                [attach_baseline(output,row['l3_baseline']) for row,output in
                 zip(feature_rows,predict(feature_rows,bundle['model']) if feature_rows else [],strict=True)],strict=True))
        else:
            from services.l4_r2_allocation import inputs
            feature_rows,outputs=inputs(r2_shadow,identity=identity,day=signal_date,baseline=bundle,policy=policy,symbols=modeled)
        allocation_model_checksum=bundle['model_checksum'] if r2_shadow is None else r2_shadow['forecast']['model_checksum']
        if r2_shadow is not None and r2_shadow.get('comparison_arm')=='baseline':
            allocation_model_checksum=r2_shadow['forecast']['baseline_model_checksum']
        policy_identity = distribution_policy_identity(policy,identity)
        if r2_shadow is not None:
            policy_identity=digest(dict(base_policy_identity=policy_identity,r2_model=allocation_model_checksum,
                evaluation_policy=r2_shadow['forecast']['policy_checksum'],comparison_arm=r2_shadow.get('comparison_arm','candidate')))
            # The explicit private packet grants this isolated policy identity only;
            # existing formal rewards do not acquire a new-model identity.
            policy={**policy,'opb':{**(policy.get('opb') or {}),'approved_policy_identity':policy_identity}}
        if v2:
            # Risk owns the envelope; the arm only scales it. No clip, no fallback.
            validate_constraints(policy['constraints'])
            envelope=risk_envelope(account,nav)
            hard=account['risk_limits']
            constraints, opb = select_arm(policy,arm_policies(policy,envelope),reward_ledger,
                identity=policy_identity,context=context_identity(policy,identity),
                signal_date=signal_date,envelope=envelope,forced_arm=forced_arm)
        else:
            constraints, opb = choose_opb(policy,reward_ledger,policy_identity,signal_date)
            # v1 is reachable from frozen v1 contexts only; it keeps the knob defaults it was solved with.
            from services.l4_allocation_contract import V1_ALLOCATOR_DEFAULTS
            constraints={**V1_ALLOCATOR_DEFAULTS,**constraints}
            hard=account.get('risk_limits') or {}
            if hard:
                constraints['exposure_cap']=min(constraints['exposure_cap'],finite(hard['exposure_cap'],'risk_exposure'))
                constraints['name_cap']=min(constraints['name_cap'],finite(hard['name_cap'],'risk_name'))
                constraints['max_positions']=min(constraints['max_positions'] or len(symbols),int(hard['max_positions']))
                constraints['min_weight']=max(constraints['min_weight'],min_weight_for_value(hard['min_trade_value'],nav))
                constraints.update(account['fees'])
        from services.l4_dated_risk import is_dated_risk,estimate_risk
        dated_risk=None
        if is_dated_risk(return_history):
            if return_history['signal_date']!=signal_date:raise ValueError('l4_risk_packet_date_mismatch')
            if return_history.get('checksum') != digest({k:v for k,v in return_history.items() if k!='checksum'}):
                raise ValueError('l4_risk_packet_checksum_invalid')
            dated_risk=estimate_risk(return_history,symbols) if symbols else None
            if any(dated_risk['coverage'][s]['observations']<MIN_RETURN_OBSERVATIONS for s in holdings if s not in halted_locked):
                raise ValueError('l4_risk_held_observations_insufficient')
        else:
            for symbol in symbols:
                history = return_history.get(symbol) or []
                if len(history)<MIN_RETURN_OBSERVATIONS or any(not math.isfinite(float(v)) for v in history):
                    raise ValueError('l4_distribution_risk_history_missing:'+symbol)
        beta_ref = market_proxy(policy) if (v2 or isinstance(policy.get('opb'), dict)) else None
        constraints,groups,pressure,horizon,risk_evidence = risk_groups(
            symbols,return_history,by_symbol,holdings,constraints,
            dated_covariance_packet=dated_risk,beta_reference=beta_ref)
        covariance = np.asarray((dated_risk or ledoit_wolf_covariance(symbols,return_history,daily_vol_floor=DAILY_VOL_FLOOR))['covariance']).reshape(len(symbols),len(symbols))*horizon
        if dated_risk is not None:
            risk_evidence['dated_history']={k:v for k,v in dated_risk.items() if k not in ('covariance','graph_correlation')}

        current = [finite(holdings[s]['market_value'],'holding_value')/nav if s in holdings else 0. for s in symbols]
        # A locked holding's utility is constant, so its alpha coefficient is inert.
        gross = [outputs[s]['expected_return_gross'] if s in outputs else 0. for s in symbols]
        capital = min(1.,sum(current)+available_cash/nav)
        symbol_set = set(symbols)
        forbidden, forbidden_reasons = _build_base_forbidden(
            symbols, account, by_symbol, holdings, unavailable, held_outside_projected, halted_locked, dated_risk, hard)

        def record_forbidden_reason(symbol: str, reason: str) -> None:
            if symbol not in symbol_set:
                return
            cleaned = reason.strip() if isinstance(reason, str) else ''
            if not cleaned:
                return
            existing = forbidden_reasons.get(symbol)
            if existing is None or forbidden_buy_reason_rank(cleaned) < forbidden_buy_reason_rank(existing):
                forbidden_reasons[symbol] = cleaned

        beta_ev = risk_evidence.get('beta')
        if beta_ev:
            if beta_ev.get('halt'):
                forbidden.update(symbols)
                for symbol in symbols:
                    record_forbidden_reason(symbol, 'beta_reference_halt')
            beta_forbidden = beta_ev.get('forbidden_due_to_beta') or ()
            forbidden.update(beta_forbidden)
            if not beta_ev.get('halt'):
                for symbol in sorted(beta_forbidden):
                    record_forbidden_reason(symbol, 'beta_unavailable')
        from services.l4_position_constraints import position_constraints
        membership_groups,excluded_pairs=position_constraints(symbols,by_symbol,holdings,return_history,hard)
        execution_config,trade_uncertainty,buy_extra,sell_extra=execution_inputs(policy,runtime,symbols,allocation_model_checksum,signal_date,horizon)
        if execution_config and execution_config.get('require_matched_risk_horizon') and 'five_session_risk_evidence' not in runtime:
            from services.l4_execution_evidence import measured_five_session_covariance, policy_covariance_estimator
            runtime={**runtime,'five_session_risk_evidence':measured_five_session_covariance(
                return_history,symbols,execution_config['minimum_covariance_windows'],
                estimator=policy_covariance_estimator(execution_config))}
        covariance,horizon_evidence=aligned_covariance(execution_config,runtime,symbols,signal_date,horizon,covariance)
        objective=None
        if v2:
            objective=objective_costs(constraints['buy_cost']+buy_extra,constraints['sell_cost']+sell_extra,
                                      policy['constraints']['cost_objective'])
        if horizon_evidence is not None:
            horizon_forbidden=set(horizon_evidence.get('forbidden_buys',[]))
            if horizon_forbidden & (set(holdings) - halted_locked):raise ValueError('l4_five_session_held_observations_insufficient')
            forbidden.update(horizon_forbidden)
            for symbol in sorted(horizon_forbidden):
                record_forbidden_reason(symbol, 'risk_history_insufficient')
            risk_evidence['measured_covariance_horizon']=horizon_evidence
        for symbol in sorted(halted_locked & forbidden):
            record_forbidden_reason(symbol, 'halted_holding')
        # Fallback for any unlabelled forbidden source (legacy snapshot or newly added source):
        # tag as unknown_source (lowest priority) instead of veto so missing reason mappings stay visible.
        for symbol in sorted(forbidden - set(forbidden_reasons)):
            record_forbidden_reason(symbol, 'unknown_source')
        result = allocate(symbols=symbols,expected_gross=gross,covariance=covariance,
                          membership_groups=membership_groups,excluded_pairs=excluded_pairs,
                          trade_uncertainty=trade_uncertainty,
                          buy_cost_adjustments=buy_extra,sell_cost_adjustments=sell_extra,
                          current_weights=current,capital_available=capital,name_caps={s:min(v,constraints['name_cap']) for s,v in (account.get('name_caps') or {}).items()},
                          locked_symbols=locked,forbidden_buys=forbidden,exposure_groups=groups,turnover_pressure=pressure,
                          objective_costs=objective,**constraints)
        for i,symbol in enumerate(symbols):
            if symbol in forbidden and result['weights'][symbol]>current[i]+WEIGHT_SUPPORT:
                raise ValueError('l4_plan_selected_non_executable:'+symbol)
        if _timing is not None:
            _t_post_start = time.perf_counter()
            _timing.build_model_s += max(0.0, (_t_post_start - _t_run_start) - (_timing.highs_milp_s - _milp_before))
        else:
            _t_post_start = 0.0
        attribution=full_l3_attribution(by_symbol,predictions,outputs,feature_rows,
            model_feature_names=bundle['model']['feature_names'] if r33_bundle else bundle['model']['recipe']['names'],unavailable=unavailable,
            utility_semantic=R33_UTILITY if r33_bundle else 'five_session_gross_decimal')
        account_checksum = digest(account)
    plan = {'schema_version':PLAN_SCHEMA_V2,'owner':OWNER,'signal_date':signal_date,
            'execution_scope':'counterfactual' if forced_arm is not None else 'private_research' if research else 'paper',
            'account_id':1,'account_anchor':account.get('account_anchor'),'parent_plan_id':account.get('active_plan_id'),'account_checksum':account_checksum,'policy_identity':policy_identity,
            'model_checksum':allocation_model_checksum,'l3_identity':identity,'nav_at_decision':nav,
            'opb':{**opb,'candidate_feature_summary':attribution['opb_candidate_summary'],
                   **({'decision_inputs_digest':inputs_digest} if is_v3(policy) and forced_arm is None else {})},
            'input_attribution':attribution,'risk_evidence':risk_evidence,
            'prediction_coverage':{'available':len(modeled),'candidate_count':len(by_symbol),
                                   'unavailable':unavailable},
            'forbidden_buys':sorted(forbidden),
            'forbidden_buy_reasons':{s:forbidden_reasons[s] for s in sorted(forbidden)},
            **result,'targets':{s:{'weight':result['weights'][s],
                'current_weight':current[i],'locked':s in locked,
                'expected_return_gross':outputs[s]['expected_return_gross'] if s in outputs else None,
                'distribution':outputs.get(s)}
                for i,s in enumerate(symbols)}}
    if r33_bundle:
        # Held names carry E-hat (or why it is missing) for the decay exit.
        for s in symbols:
            plan['targets'][s].update(r33=r33_evidence.get(s),ehat_missing_reason=_ehat_missing_reason(r33_evidence.get(s),s in outputs))
        plan['r33_projection']=r33_projection
    sealed_costs={'_buy_cost':constraints['buy_cost'],'_sell_cost':constraints['sell_cost'],
         '_buy_costs':constraints['buy_cost']+buy_extra,'_sell_costs':constraints['sell_cost']+sell_extra,
         '_turnover_pressure':pressure}
    if objective is not None:
        sealed_costs.update(_objective_entry_costs=objective[0],_objective_reduce_costs=objective[1])
    execution=seal_execution_evidence(execution_config,symbols,current,gross,covariance,
        {**result,**sealed_costs},nav,trade_uncertainty,locked)
    if execution is not None:plan['sealed_execution']=execution
    if r2_shadow is not None:
        plan['r2_evidence']={'forecast_checksum':digest(r2_shadow['forecast']),
            'policy_checksum':r2_shadow['forecast']['policy_checksum'],
            'comparison_arm':r2_shadow.get('comparison_arm','candidate'),
            'pool_mean_owner':'complete_native_pool_before_routing','promotion_allowed':False}
    if runtime.get('hmm_lineage') is not None:
        plan['hmm_lineage'] = dict(runtime['hmm_lineage'])
    if halted_holdings:
        plan['halted_holdings'] = deepcopy(halted_holdings)
    plan['plan_id']=digest(plan)
    if r2_shadow is not None:
        plan.update(strategy_role='B',strategy_mode='r2_shadow_private_v1')
        plan['plan_id']=digest({k:v for k,v in plan.items() if k!='plan_id'})
    elif policy.get('operating_mode') is not None:
        from services.paper_strategy_mode import validate_model_mode
        validate_model_mode(policy)
        if policy.get('strategy_role')!='B':
            raise ValueError('l4_distribution_strategy_mode_invalid')
        plan.update(strategy_role='B',strategy_mode=policy['operating_mode'])
        plan['plan_id']=digest({k:v for k,v in plan.items() if k!='plan_id'})
    if plan_only:
        if _timing is not None:
            _timing.post_calc_s += time.perf_counter() - _t_post_start
        return [{'_l4_portfolio_plan': plan}] if recommendations else []
    rank = {s:i+1 for i,s in enumerate(sorted(symbols,key=lambda s:(-result['weights'][s],s)))}
    for row in rows:
        symbol=row['symbol'];weight=result['weights'][symbol]
        old_advice=row.get('ml_advisory') or {'signal':row.get('signal'),'role':'advisory_only'}
        selected=weight>WEIGHT_SUPPORT and symbol not in unavailable
        output=outputs.get(symbol)
        expected=output['expected_return_gross'] if output else None
        row.update(ml_advisory=old_advice, signal='BUY' if selected else 'HOLD',
                   signal_source='sparse_tangent_inverse_risk',has_buy_signal=int(selected),
                   sparse_tangent_selected=selected,allocation_weight=weight,
                   l4_distribution=output)
        row['alpha_allocation']={'engine':'sparse_tangent_inverse_risk','schema_version':PLAN_SCHEMA,
            'expected_return_owner':OWNER,'expected_return':expected,
            'expected_return_semantic':R33_UTILITY if r33_bundle else 'five_session_gross_decimal' if r2_shadow is None or r2_shadow.get('comparison_arm')=='baseline' else 'five_session_relative_pool_decimal',
            'expected_return_source':bundle['model']['schema_version'] if r33_bundle else SCHEMA if r2_shadow is None else 'l4-r2-daily-shadow-v1',
            'selected':selected,'allocation_weight':weight,'allocation_rank':rank[symbol],
            'selection_reason':'l3_evidence_unavailable' if symbol in unavailable else 'portfolio_target' if selected else 'portfolio_cash_or_other_assets',
            'prediction_blockers':unavailable.get(symbol,[]),
            'plan_id':plan['plan_id'],'policy_identity':policy_identity,'opb_controller':opb,
            'l4_distribution':output}
        if runtime.get('hmm_lineage') is not None:
            row['alpha_allocation']['hmm_lineage'] = dict(runtime['hmm_lineage'])
        if r33_bundle:
            row['alpha_allocation'].update(r33=r33_evidence.get(symbol),
                ehat_missing_reason=_ehat_missing_reason(r33_evidence.get(symbol),output is not None))
        row.setdefault('score_components',{})['mlAdvisory']=old_advice
    if rows:
        rows[0]['_l4_portfolio_plan']=plan
    if evidence_sink:
        evidence_sink({'schema_version':'formal-sparse-allocation-capture-v1',
                       'effective_weights':result['weights'],'portfolio_plan':plan,
                       'candidate_symbols':symbols,'expected_return_owner':OWNER,
                       'inherited_state':{},'status':'allocated'})
    if _timing is not None:
        _timing.post_calc_s += time.perf_counter() - _t_post_start
    return rows


run._supports_shared_day_context = True
