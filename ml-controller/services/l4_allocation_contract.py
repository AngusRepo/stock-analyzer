"""Preserve native sparse controls and full L3 evidence at the new boundary."""
from copy import deepcopy
from collections import defaultdict
from services.l4_distribution import finite,digest
from services.similarity_evidence import similarity_components
from services.l4_numeric_contract import DAILY_VOL_FLOOR, MIN_RETURN_OBSERVATIONS

UNKNOWN = {'','UNKNOWN','UNCLASSIFIED','NONE','NULL'}
# What a v1 policy (frozen-context replays only) was solved with when its constraints left a knob out.
V1_ALLOCATOR_DEFAULTS = {'risk_aversion':2.,'alpha_strength':1.,'turnover_penalty':0.,'l2_penalty':0.}

def risk_groups(symbols,history,rows,holdings,constraints, *, dated_covariance_packet=None, beta_reference=None, shared_cache=None):
    knobs = deepcopy(constraints)
    cluster_cap = finite(knobs.pop('max_cluster_weight',.55),'max_cluster_weight')
    sector_cap = knobs.pop('sector_concentration_cap',.5)
    threshold = knobs.pop('cluster_edge_threshold',None)
    quantile = finite(knobs.pop('cluster_threshold_quantile',.9),'cluster_threshold_quantile')
    beta_window = knobs.pop('beta_window_sessions',None)
    beta_floor = knobs.pop('beta_exposure_floor',None)
    if not 0 <= cluster_cap <= 1 or not 0 <= quantile <= 1:
        raise ValueError('l4_native_cluster_controls_invalid')
    if threshold is not None and not 0 <= finite(threshold,'cluster_threshold') <= 1:
        raise ValueError('l4_native_cluster_controls_invalid')
    if sector_cap is not None and not 0 <= finite(sector_cap,'sector_cap') <= 1:
        raise ValueError('l4_native_sector_control_invalid')
    sim_key = ('similarity', threshold, quantile)
    if shared_cache is not None and sim_key in shared_cache:
        similarity = shared_cache[sim_key]
    else:
        similarity = similarity_components(symbols,history,edge_threshold=threshold,
            threshold_quantile=quantile,daily_vol_floor=DAILY_VOL_FLOOR,min_observations=MIN_RETURN_OBSERVATIONS,dated_covariance_packet=dated_covariance_packet)
        if shared_cache is not None:
            shared_cache[sim_key] = similarity
    groups = {'cluster:'+group['cluster_id']:{'symbols':list(group['symbols']),'cap':cluster_cap}
              for group in similarity['clusters']}
    if shared_cache is not None and 'sectors_pressure' in shared_cache:
        sectors, unknown, pressure, sector_by_symbol, pressure_by_symbol = shared_cache['sectors_pressure']
    else:
        sectors,unknown = defaultdict(list),[]
        for symbol in symbols:
            sector = str((rows.get(symbol) or holdings.get(symbol) or {}).get('sector') or '').strip().upper()
            if sector in UNKNOWN:unknown.append(symbol)
            else:sectors[sector].append(symbol)
        pressure=[]
        for symbol in symbols:
            row=rows.get(symbol) or {}
            value=next((row[k] for k in ('turnover_pressure','turnover','expected_turnover') if row.get(k) is not None),0.)
            pressure.append(max(0.,finite(value,'turnover_pressure')))
        sector_by_symbol = {s:k for k,v in sectors.items() for s in v}
        pressure_by_symbol = dict(zip(symbols,pressure))
        if shared_cache is not None:
            shared_cache['sectors_pressure'] = (sectors, unknown, pressure, sector_by_symbol, pressure_by_symbol)
    if sector_cap is not None:
        groups.update({'sector:'+sector:{'symbols':list(members),'cap':sector_cap} for sector,members in sectors.items()})
    # The policy owns every objective knob (v2: l4Distribution.constraints, NEW-H1f); no code default stands in.
    missing=[key for key in V1_ALLOCATOR_DEFAULTS if key not in knobs]
    if missing:
        raise ValueError('l4_allocator_knob_missing:'+','.join(missing))
    horizon=knobs.pop('covariance_horizon_sessions',5)
    if type(horizon) is not int or horizon not in (1,5):
        raise ValueError('l4_covariance_horizon_invalid')
    evidence={'similarity':similarity,'sector_by_symbol':dict(sector_by_symbol),
        'sector_unknown_symbols':list(unknown),'max_cluster_weight':cluster_cap,'sector_concentration_cap':sector_cap,
        'covariance_horizon_sessions':horizon,'constraints_owner':'same_full_pool_optimizer',
        'turnover_pressure_by_symbol':dict(pressure_by_symbol)}
    if beta_floor is not None:
        from services.l4_dated_risk import is_dated_risk, estimate_beta
        if isinstance(beta_floor, bool) or not 0 < finite(beta_floor, 'beta_exposure_floor') <= 2:
            raise ValueError('l4_policy_v2_beta_exposure_floor_invalid')
        if type(beta_window) is not int or beta_window < MIN_RETURN_OBSERVATIONS:
            raise ValueError('l4_policy_v2_beta_window_missing')
        if not is_dated_risk(history):
            raise ValueError('l4_beta_requires_dated_risk')
        if not symbols:
            evidence['beta'] = {
                'window': beta_window, 'reference_symbol': beta_reference, 'floor': float(beta_floor),
                'by_symbol': {}, 'unavailable': [], 'beta_missing_held_treated_as_zero': [],
                'forbidden_due_to_beta': [], 'halt': False,
            }
        else:
            beta_key = ('beta', beta_window, beta_reference)
            if shared_cache is not None and beta_key in shared_cache:
                est = shared_cache[beta_key]
            else:
                est = estimate_beta(history, symbols, reference_symbol=beta_reference, window=beta_window)
                if shared_cache is not None:
                    shared_cache[beta_key] = est
            if not est['reference_available']:
                evidence['beta'] = {
                    'window': beta_window, 'reference_symbol': beta_reference, 'floor': float(beta_floor),
                    'by_symbol': {}, 'unavailable': list(est['unavailable']),
                    'beta_missing_held_treated_as_zero': [],
                    'forbidden_due_to_beta': sorted(symbols), 'halt': True,
                }
            else:
                unavailable = list(est['unavailable'])
                missing_held = sorted(s for s in unavailable if s in holdings)
                loadings = dict(est['beta'])
                for s in missing_held:
                    loadings[s] = 0.0
                if loadings:
                    groups['beta:floor'] = {
                        'loadings': loadings,
                        'lower': float(beta_floor),
                        'upper': None,
                        'basis': 'invested_weight',
                    }
                evidence['beta'] = {
                    'window': beta_window, 'reference_symbol': beta_reference, 'floor': float(beta_floor),
                    'by_symbol': dict(est['beta']), 'unavailable': unavailable,
                    'beta_missing_held_treated_as_zero': missing_held,
                    'forbidden_due_to_beta': sorted(unavailable), 'halt': False,
                }
    return knobs,groups,list(pressure),horizon,evidence


def full_l3_attribution(rows,predictions,outputs,feature_rows,*,model_feature_names,unavailable=None,utility_semantic='five_session_gross_decimal'):
    """Preserve full upstream packets; modeling and audit roles stay explicit."""
    ordered=sorted(rows)
    feature_by_symbol={row['symbol']:row['features'] for row in feature_rows}
    packet={'schema_version':'l4-full-l3-input-attribution-v1',
        'model_feature_names':list(model_feature_names),'model_feature_count':len(model_feature_names),
        'unmodeled_fields_role':'retained_for_audit_no_implicit_extra_alpha',
        'candidates':{s:{'native_prediction':deepcopy(predictions.get(s)),
            'model_features':deepcopy(feature_by_symbol.get(s)),
            'prediction_blockers':(unavailable or {}).get(s,[]),
            'l4_distribution':deepcopy(outputs.get(s)),
            'candidate_metadata':{k:deepcopy(rows[s].get(k)) for k in
                ('sector','allocator_edge_quality_score','conditional_admission_allowed','s12_target_quality_state',
                 'turnover_pressure','market_segment','recommendation_lane','eligible_for_pending_buy')}} for i,s in enumerate(ordered)}}
    from services.online_portfolio_bandit import _candidate_feature_summary
    candidates=[{**rows[s],'expected_return':outputs[s]['expected_return_gross']} for s in ordered if s in outputs]
    packet['opb_candidate_summary']=_candidate_feature_summary(candidates,utility_field='expected_return',
        utility_semantic=utility_semantic)
    # Full packets are already sealed in the chunked allocation snapshot.
    # Keep a verifiable index in the Paper plan instead of duplicating megabytes.
    packet['upstream_snapshot_path']='content.inputs.alpha_policy.l4Distribution.runtime.predictions'
    packet['candidate_input_checksums']={symbol:digest(value) for symbol,value in packet.pop('candidates').items()}
    packet['native_predictions_checksum']=digest({s:predictions.get(s) for s in ordered})
    packet['checksum']=digest(packet)
    return packet


def inherited_sparse_controls(config):
    """Resolve the original allocation controls before evaluating a cutover.

    Daily covariance is explicit for matched-config comparisons. A five-session
    covariance change requires its own evaluated configuration, never a default.
    """
    allocation=(config.get('alphaFramework') or {}).get('allocation') or {}
    aliases={'alpha_strength':('alphaStrength',1.),'risk_aversion':('riskAversion',2.),
        'turnover_penalty':('turnoverPenalty',0.),'l2_penalty':('l2Penalty',0.),
        'max_cluster_weight':('maxClusterWeight',allocation.get('max_weight',allocation.get('maxWeight',.55))),
        'cluster_edge_threshold':('clusterEdgeThreshold',None),
        'cluster_threshold_quantile':('clusterThresholdQuantile',.9),
        'sector_concentration_cap':('sectorConcentrationCap',.5)}
    values={}
    for key,(alias,default) in aliases.items():
        raw=allocation.get(key,allocation.get(alias,default))
        values[key]=None if raw is None and key in ('cluster_edge_threshold','sector_concentration_cap') else finite(raw,key)
    values['covariance_horizon_sessions']=1
    return values


def native_opb_policy(constraints):
    """Migrate ALL native arm knobs, with a neutral cold-start base and no priors.

    Cash/name/floor constraints enter the same optimizer. Legacy candidate caps
    stay descriptive; post-optimization rescaling and stock truncation are gone.
    """
    from services.online_portfolio_bandit import DEFAULT_ARMS
    return {'enabled':True,'exploration':.05,'arms':[{'id':'base','constraints':{}}]+[
        {'id':arm.arm_id,'constraints':{
            'exposure_cap':min(constraints['exposure_cap'],1-arm.cash_buffer),
            'name_cap':min(constraints['name_cap'],arm.max_weight),
            'min_weight':max(constraints['min_weight'],arm.min_trade_weight)}} for arm in DEFAULT_ARMS],
        'migration':{'source':'online_portfolio_bandit.DEFAULT_ARMS','source_arm_count':len(DEFAULT_ARMS),
            'legacy_candidate_caps_ignored':{arm.arm_id:arm.candidate_cap for arm in DEFAULT_ARMS},
            'static_and_old_owner_prior_samples_imported':0,'hard_risk_overrides_arm_caps':True,
            'cash_buffer_role':'exposure_ceiling_not_forced_investment',
            'minimum_weight_role':'joint_optimizer_constraint_not_posthoc_pool_truncation'}}


def policy_v2_from_v1(l4, *, lookback, cost_objective):
    """Pure v1 -> v2 policy migration; the packet and the activation validator share it.

    Risk-owned fields leave `constraints`. Each arm keeps its v1 cap as a
    fraction of the v1 base cap; min_weight leaves the arms (risk owns the
    floor). Arms equal to base after conversion are dropped. No value is new.
    """
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_opb_selection import (ALLOCATOR_KEYS, NON_OPTIMIZER_KEYS,
        OPB_SCHEMA, POLICY_SCHEMA, arm_definition, validate_constraints)
    from services.online_portfolio_bandit import REWARD_HALF_LIFE_DAYS, REWARD_WINDOW_DAYS
    if l4.get('policy_schema') is not None:
        raise ValueError('l4_policy_v2_source_not_v1')
    old, opb = l4['constraints'], l4.get('opb') or {}
    if not 0 < finite(old['exposure_cap'], 'exposure_cap') or not 0 < finite(old['name_cap'], 'name_cap'):
        raise ValueError('l4_policy_v2_base_envelope_invalid')
    constraints = {k: deepcopy(v) for k, v in old.items() if k in ALLOCATOR_KEYS - NON_OPTIMIZER_KEYS}
    constraints.update(return_history_lookback_sessions=lookback, cost_objective=cost_objective)
    validate_constraints(constraints)
    arms, dropped, seen = [{'id': 'base'}], [], {digest(arm_definition({}))}
    for arm in opb.get('arms') or []:
        if arm['id'] == 'base':
            continue
        overrides = arm.get('constraints') or {}
        converted = {'id': arm['id']}
        for key, field in (('exposure_cap', 'exposure_fraction'), ('name_cap', 'name_fraction')):
            converted[field] = finite(overrides[key], key) / finite(old[key], key) if key in overrides else 1.
        if 'risk_aversion' in overrides:
            converted['risk_aversion'] = finite(overrides['risk_aversion'], 'risk_aversion')
        definition = digest(arm_definition(converted))
        if definition in seen:
            dropped.append(arm['id'])
            continue
        seen.add(definition)
        arms.append(converted)
    policy = {**deepcopy(l4), 'policy_schema': POLICY_SCHEMA, 'constraints': constraints,
        'opb': {'schema_version': OPB_SCHEMA, 'enabled': bool(opb.get('enabled')),
            'reward_window_observations': REWARD_WINDOW_DAYS,
            'reward_half_life_observations': REWARD_HALF_LIFE_DAYS, 'arms': arms,
            'migration': {'source_policy_identity': opb.get('approved_policy_identity'),
                'arm_semantic': 'fraction_of_risk_envelope', 'arms_equivalent_to_kept_arm_dropped': dropped,
                'arm_min_weight_owner': 'risk_min_trade_value', 'exploration_removed': opb.get('exploration'),
                'v1_migration': deepcopy(opb.get('migration'))}}}
    policy['opb']['approved_policy_identity'] = distribution_policy_identity(
        policy, policy['artifact']['l3_identity'])
    return policy


def initial_paper_constraints(config):
    """Preserve live risk limits, evaluated against actual NAV on every plan.

    A neutral policy envelope must not freeze one day's exposure or a 30k
    minimum as an arbitrary 3% forever. Account risk limits tighten it at run.
    """
    return {**inherited_sparse_controls(config), 'exposure_cap':1.,
        'name_cap':finite(config['position']['maxPctOfPortfolio'],'configured_name_cap'),
        'min_weight':0.,'max_positions':config['position']['maxPositions'],
        'buy_cost':config['fees']['commission'],
        'sell_cost':config['fees']['commission']+config['fees']['tax']}
