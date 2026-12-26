"""One full-L3 -> L4 -> portfolio boundary with replayable account evidence."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import math
import numpy as np

from services.l4_distribution import MODELS, OWNER, SCHEMA, digest, finite, features, predict, validate_bundle
from services.alpha_model_roster import model_order, validate_order
from services.l4_portfolio import allocate
from services.l4_l3_baseline import native_baseline, attach_baseline
from services.similarity_evidence import ledoit_wolf_covariance
from services.l4_numeric_contract import DAILY_VOL_FLOOR, MIN_RETURN_OBSERVATIONS, WEIGHT_SUPPORT
from services.l4_opb_selection import (POLICY_SCHEMA, arm_policies, context_identity, decision_inputs_digest, is_v2,
    is_v3, min_weight_for_value, objective_costs, risk_envelope, select_arm, validate_arms, validate_constraints)

PLAN_SCHEMA = 'l4-portfolio-plan-v1'
# Card #927: plans carrying compact `excluded_pairs_v2` use v2 schema_version so pre-927 Workers
# (which read `c.excluded_pairs ?? []`) fail closed with `l4_plan_contract_invalid` instead of
# silently treating v2 plans as having zero pair constraints on rollback or misordered deploy.
# `distribution_policy_identity` keeps PLAN_SCHEMA so policy_identity stays unchanged.
PLAN_SCHEMA_V2 = 'l4-portfolio-plan-v2'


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


def validate_opb_policy(policy, identity, signal_date, *, ensemble=None):
    """Release-time validation for either policy shape; reads no rewards.

    When `opb.score_weighting_calibrations` is present (SPEC §8 #6 / CR r2 N2),
    requires the live `ensemble` matching `policy['artifact']` and fails closed if any
    calibration's roster, variant, or source checksum disagrees.
    """
    if not is_v2(policy):
        choose_opb(policy, [], identity, signal_date)
        return
    validate_constraints(policy['constraints'])
    validate_arms(policy)
    opb = policy['opb']
    if opb.get('enabled') and opb.get('approved_policy_identity') != identity:
        raise ValueError('l4_distribution_opb_policy_identity_missing')
    if 'score_weighting_calibrations' in opb:
        from services.l3_equal_weight_bundle import is_r33_bundle
        from services.l4_opb_selection import check_score_weighting_calibrations_against_ensemble
        artifact = policy.get('artifact')
        if artifact is not None and not is_r33_bundle(artifact):
            raise ValueError('l4_distribution_opb_v3_score_weighting_requires_r33')
        if not isinstance(ensemble, dict):
            raise ValueError('l4_distribution_opb_v3_score_weighting_ensemble_required')
        if artifact is not None:
            model = artifact.get('model') or {}
            l3_id = artifact.get('l3_identity') or {}
            if (ensemble.get('payload_checksum') != model.get('ensemble_payload_checksum')
                    or ensemble.get('artifact_id') != l3_id.get('artifact_id')
                    or ensemble.get('cohort_id') != l3_id.get('cohort_id')
                    or ensemble.get('base_artifact_set_checksum') != l3_id.get('base_artifact_set_checksum')
                    or list(ensemble.get('model_order') or ()) != list(model.get('model_order') or ())
                    or (ensemble.get('serving_calibration') or {}).get('payload_checksum') != model.get('calibration_checksum')):
                raise ValueError('l4_distribution_opb_v3_score_weighting_ensemble_mismatch')
        exp_source = (ensemble.get('source_bundle') or {}).get('source_calibration_checksum')
        exp_variant = ensemble.get('variant')
        exp_roster = list(ensemble.get('model_order') or ())
        if not exp_roster or not exp_source or not exp_variant:
            raise ValueError('l4_distribution_opb_v3_score_weighting_ensemble_required')
        check_score_weighting_calibrations_against_ensemble(
            opb['score_weighting_calibrations'],
            model_order=exp_roster,
            source_calibration_checksum=exp_source,
            variant=exp_variant,
        )


def _redecide_extreme_vol_for_arm(rows, *, outputs, predictions, alpha_policy=None):
    """Re-evaluate extreme-vol admission using the selected arm's E-hat (SPEC §8 #8 / CR r1 F8).

    Only called when a non-base `score_weighting` arm is selected (base keeps its upstream
    decision byte-identically). Updates `alpha_context.risk_overlay.{extreme_vol_admission,skip}`
    and matching `risk_skip` on the copied recommendation rows so both `forbidden` and downstream
    pipeline outputs reflect the selected arm's single E-hat.
    """
    from services.l4_extreme_vol_admission import decide, policy_params_or_none
    params = policy_params_or_none(alpha_policy) if alpha_policy is not None else None
    for row in rows:
        context = row.get('alpha_context')
        overlay = context.get('risk_overlay') if isinstance(context, dict) else None
        if not isinstance(overlay, dict) or overlay.get('volatility_level') != 'extreme':
            continue
        symbol = row['symbol']
        arm_ehat = (outputs.get(symbol) or {}).get('expected_return_gross')
        old_skip = overlay.get('skip')
        view = (predictions.get(symbol) or {}).get('extreme_vol_admission') if isinstance(predictions, dict) else None
        if alpha_policy is not None and isinstance(view, dict):
            record = decide(view, ehat=arm_ehat, policy_params=params)
        else:
            prev = overlay.get('extreme_vol_admission')
            if (isinstance(prev, dict)
                    and prev.get('status') in ('admitted', 'blocked_below_floor', 'blocked_ehat_missing')
                    and isinstance(prev.get('ehat_floor'), (int, float))
                    and not isinstance(prev.get('ehat_floor'), bool)
                    and math.isfinite(prev['ehat_floor'])):
                finite_ehat = (isinstance(arm_ehat, (int, float))
                               and not isinstance(arm_ehat, bool) and math.isfinite(arm_ehat))
                ehat_val = float(arm_ehat) if finite_ehat else None
                status = ('blocked_ehat_missing' if ehat_val is None
                          else 'admitted' if ehat_val >= prev['ehat_floor']
                          else 'blocked_below_floor')
                record = {**prev, 'ehat': ehat_val, 'status': status}
            else:
                continue
        overlay['extreme_vol_admission'] = record
        new_skip = overlay.get('liquidity_level') == 'low' or record['status'] != 'admitted'
        overlay['skip'] = new_skip
        if 'risk_skip' in row and row['risk_skip'] == old_skip:
            row['risk_skip'] = new_skip


def _ehat_missing_reason(evidence, scored):
    if scored:
        return None
    return 'r33_rank_pool_missing' if evidence is None else evidence['unscored_reason']


def run(recommendations, policy, *, return_history, reward_ledger=(), evidence_sink=None, private_research=False, r2_shadow=None, forced_arm=None):
    runtime = policy.get('runtime') or {}
    v2 = is_v2(policy)
    if policy.get('policy_schema') not in (None, POLICY_SCHEMA):
        raise ValueError('l4_distribution_policy_schema_invalid')
    # A forced arm only replays a counterfactual; it is never a formal capture.
    if forced_arm is not None and (not v2 or evidence_sink is not None):
        raise ValueError('l4_distribution_forced_arm_not_admitted')
    signal_date = runtime['signal_date']
    identity = runtime['l3_identity']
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
    locked = set(account.get('locked_symbols') or []) | (set() if r33_bundle else held_outside)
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
    arm_max_per_sector = None
    arm_score_weighting = None
    if v2:
        # Risk owns the envelope; the arm only scales it. No clip, no fallback.
        validate_constraints(policy['constraints'])
        envelope=risk_envelope(account,nav)
        hard=account['risk_limits']
        # Live plan enforces maxPerSectorRange strictly across all arms; replay (forced_arm)
        # only rejects the out-of-range arm itself so pre-OT-3 snapshots still replay base & other arms (F7).
        resolved_arms = arm_policies(policy, envelope, risk_limits=hard, strict_sector_range=(forced_arm is None))
        unavailable_arms = {}
        if forced_arm is None and r33_bundle:
            from services.l3_equal_weight_bundle import scheme_availability
            calibrations = (policy.get('opb') or {}).get('score_weighting_calibrations')
            rank_pool_snap = runtime.get('r33_rank_pool') or {}
            scheme_cache = {}
            for arm in resolved_arms:
                scheme = (arm.get('definition') or {}).get('score_weighting')
                if scheme is None:
                    continue
                if scheme not in scheme_cache:
                    scheme_cache[scheme] = scheme_availability(
                        rank_pool_snap, score_weighting=scheme,
                        score_weighting_calibrations=calibrations,
                        models=bundle['model']['model_order'])
                avail, reason = scheme_cache[scheme]
                if not avail:
                    unavailable_arms[arm['id']] = reason
        ctx_id = context_identity(policy, identity)
        # Selection + optional score_weighting projection; if a chosen weighting arm fails
        # projection due to scheme unavailability (SPEC §8 #5 / F3), exclude ONLY that arm
        # and re-select so base and other available arms still produce a valid daily plan.
        from services.l3_equal_weight_bundle import is_scheme_unavailable_error, project
        for _ in range(len(resolved_arms) + 1):
            constraints, opb = select_arm(
                policy, resolved_arms, reward_ledger,
                identity=policy_identity, context=ctx_id,
                signal_date=signal_date, envelope=envelope, forced_arm=forced_arm,
                unavailable_arms=unavailable_arms or None)
            arm_max_per_sector = constraints.pop('max_per_sector', None)
            arm_score_weighting = constraints.pop('score_weighting', None)
            if arm_score_weighting is None:
                break
            if not r33_bundle:
                raise ValueError('l4_distribution_score_weighting_requires_r33')
            try:
                feature_rows, outputs, r33_unscored, r33_evidence, r33_projection = project(
                    runtime.get('r33_rank_pool') or {}, bundle=bundle, identity=identity, signal_date=signal_date,
                    candidates=by_symbol, holdings=holdings, predictions=predictions,
                    score_weighting=arm_score_weighting,
                    score_weighting_calibrations=(policy.get('opb') or {}).get('score_weighting_calibrations'))
            except ValueError as exc:
                if forced_arm is not None or opb['arm_id'] == 'base' or not is_scheme_unavailable_error(exc):
                    raise
                unavailable_arms[opb['arm_id']] = str(exc)
                continue
            unavailable = {s: reasons for s, reasons in r33_unscored.items() if s in by_symbol}
            held_outside_projected = {s for s in held_outside & set(outputs)
                                      if outputs[s].get('role') == 'holding_outside_pool'}
            locked = set(account.get('locked_symbols') or []) | (held_outside - held_outside_projected) | (set(unavailable) & set(holdings))
            modeled = sorted(set(by_symbol) - set(unavailable))
            _redecide_extreme_vol_for_arm(rows, outputs=outputs, predictions=predictions,
                                          alpha_policy=runtime.get('alpha_policy'))
            break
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
        if any(dated_risk['coverage'][s]['observations']<MIN_RETURN_OBSERVATIONS for s in holdings):
            raise ValueError('l4_risk_held_observations_insufficient')
    else:
        for symbol in symbols:
            history = return_history.get(symbol) or []
            if len(history)<MIN_RETURN_OBSERVATIONS or any(not math.isfinite(float(v)) for v in history):
                raise ValueError('l4_distribution_risk_history_missing:'+symbol)
    from services.l4_allocation_contract import risk_groups,full_l3_attribution
    constraints,groups,pressure,horizon,risk_evidence = risk_groups(symbols,return_history,by_symbol,holdings,constraints,dated_covariance_packet=dated_risk)
    covariance = np.asarray((dated_risk or ledoit_wolf_covariance(symbols,return_history,daily_vol_floor=DAILY_VOL_FLOOR))['covariance']).reshape(len(symbols),len(symbols))*horizon
    if dated_risk is not None:
        risk_evidence['dated_history']={k:v for k,v in dated_risk.items() if k not in ('covariance','graph_correlation')}

    current = [finite(holdings[s]['market_value'],'holding_value')/nav if s in holdings else 0. for s in symbols]
    # A locked holding's utility is constant, so its alpha coefficient is inert.
    gross = [outputs[s]['expected_return_gross'] if s in outputs else 0. for s in symbols]
    capital = min(1.,sum(current)+available_cash/nav)
    forbidden = (set(account.get('forbidden_buys', [])) & set(symbols)) | set(unavailable) | held_outside_projected
    if dated_risk is not None:forbidden.update(dated_risk['forbidden_buys'])
    if hard.get('buys_halted'):
        forbidden.update(symbols)
    for symbol, row in by_symbol.items():
        context = row.get('alpha_context')
        overlay = context.get('risk_overlay') if isinstance(context, dict) else None
        if (row.get('eligible_for_pending_buy') not in (1, True)
                or row.get('risk_skip') is True
                or isinstance(overlay, dict) and overlay.get('skip') is True):
            forbidden.add(symbol)
    from services.l4_position_constraints import position_constraints
    effective_hard = {**hard, 'max_per_sector': arm_max_per_sector} if arm_max_per_sector is not None else hard
    membership_groups,excluded_pairs=position_constraints(symbols,by_symbol,holdings,return_history,effective_hard)
    from services.l4_sealed_execution import execution_inputs,seal_execution_evidence,aligned_covariance
    execution_config,trade_uncertainty,buy_extra,sell_extra=execution_inputs(policy,runtime,symbols,allocation_model_checksum,signal_date,horizon)
    if execution_config and execution_config.get('require_matched_risk_horizon') and 'five_session_risk_evidence' not in runtime:
        from services.l4_execution_evidence import measured_five_session_covariance
        runtime={**runtime,'five_session_risk_evidence':measured_five_session_covariance(
            return_history,symbols,execution_config['minimum_covariance_windows'])}
    covariance,horizon_evidence=aligned_covariance(execution_config,runtime,symbols,signal_date,horizon,covariance)
    objective=None
    if v2:
        objective=objective_costs(constraints['buy_cost']+buy_extra,constraints['sell_cost']+sell_extra,
                                  policy['constraints']['cost_objective'])
    if horizon_evidence is not None:
        horizon_forbidden=set(horizon_evidence.get('forbidden_buys',[]))
        if horizon_forbidden & set(holdings):raise ValueError('l4_five_session_held_observations_insufficient')
        forbidden.update(horizon_forbidden)
        risk_evidence['measured_covariance_horizon']=horizon_evidence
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
    from services.l3_equal_weight_bundle import UTILITY_SEMANTIC as R33_UTILITY
    attribution=full_l3_attribution(by_symbol,predictions,outputs,feature_rows,
        model_feature_names=bundle['model']['feature_names'] if r33_bundle else bundle['model']['recipe']['names'],unavailable=unavailable,
        utility_semantic=R33_UTILITY if r33_bundle else 'five_session_gross_decimal')
    plan = {'schema_version':PLAN_SCHEMA_V2,'owner':OWNER,'signal_date':signal_date,
            'execution_scope':'counterfactual' if forced_arm is not None else 'private_research' if research else 'paper',
            'account_id':1,'account_anchor':account.get('account_anchor'),'parent_plan_id':account.get('active_plan_id'),'account_checksum':digest(account),'policy_identity':policy_identity,
            'model_checksum':allocation_model_checksum,'l3_identity':identity,'nav_at_decision':nav,
            'opb':{**opb,'candidate_feature_summary':attribution['opb_candidate_summary'],
                   **({'decision_inputs_digest':inputs_digest} if is_v3(policy) and forced_arm is None else {})},
            'input_attribution':attribution,'risk_evidence':risk_evidence,
            'prediction_coverage':{'available':len(modeled),'candidate_count':len(by_symbol),
                                   'unavailable':unavailable},
            'forbidden_buys':sorted(forbidden),**result,'targets':{s:{'weight':result['weights'][s],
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
    return rows
