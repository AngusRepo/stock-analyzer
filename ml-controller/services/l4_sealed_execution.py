"""Pre-seal decision evidence and conditional exits; never reallocate a live plan."""
import re
from datetime import date
import numpy as np
from services.l4_distribution import digest
from services.l4_excluded_pairs import decode_excluded_pairs
from services.l4_execution_evidence import (
    COVARIANCE_ESTIMATOR_R1,
    expected_covariance_packet_estimators,
    policy_covariance_estimator,
)
from services.l4_numeric_contract import WEIGHT_SUPPORT

SCHEMA='l4-sealed-execution-v1'
# A reduction worth at most this much NAV (NT$) is not an exit: no rule is sealed for it, and the
# stress scenarios treat it as held. One predicate for both, so a 1-ulp target below current
# (11/27 9925 at a 2.8 fee discount: NT$6.6e-12) can never reach a missing rule.
REDUCTION_TOLERANCE=1e-8

def reduction_value(current_weight, target_weight, nav):
    return max(0.,current_weight-target_weight)*nav

def is_reduction(current_weight, target_weight, nav):
    return reduction_value(current_weight,target_weight,nav)>REDUCTION_TOLERANCE

def execution_inputs(policy, runtime, symbols, model_checksum, signal_date, covariance_horizon):
    config=policy.get('sealedExecution')
    if config is None:return None,np.zeros(len(symbols)),np.zeros(len(symbols)),np.zeros(len(symbols))
    keys={'schema_version','rotation_mode','expiry','require_matched_risk_horizon','uncertainty_calibration_checksum',
          'minimum_calibration_dates','execution_cost_calibration_checksum','minimum_cost_observations',
          'minimum_covariance_windows','covariance_estimator'}
    if not isinstance(config,dict) or set(config)-keys:raise ValueError('l4_sealed_execution_policy_invalid')
    if (config.get('schema_version')!=SCHEMA or config.get('rotation_mode')!='selected_ready_or_filled'
        or config.get('expiry')!='retain_until_next_seal'):
        raise ValueError('l4_sealed_execution_policy_invalid')
    if (policy_covariance_estimator(config)==COVARIANCE_ESTIMATOR_R1
        and config.get('require_matched_risk_horizon') is not True):
        # R1 only exists for the matched five-session matrix; never fall back to the daily one silently.
        raise ValueError('l4_sealed_execution_policy_invalid')
    if config.get('require_matched_risk_horizon') and covariance_horizon!=5:
        raise ValueError('l4_sealed_risk_horizon_not_matched')
    uncertainty=np.zeros(len(symbols))
    calibration=config.get('uncertainty_calibration_checksum')
    date.fromisoformat(signal_date)
    if calibration is not None:
        if not isinstance(calibration,str) or not re.fullmatch('[a-f0-9]{64}',calibration):raise ValueError('l4_uncertainty_calibration_identity_invalid')
        evidence=runtime.get('sealed_execution_evidence') or {}
        minimum=config.get('minimum_calibration_dates')
        if (type(minimum) is not int or minimum<1 or evidence.get('schema_version')!='l4-oos-trade-uncertainty-v1'
            or evidence.get('calibration_checksum')!=calibration or evidence.get('model_checksum')!=model_checksum
            or evidence.get('signal_date')!=signal_date or evidence.get('horizon_sessions')!=5
            or evidence.get('known_date_max','9999-12-31')>signal_date
            or evidence.get('independent_dates',0)<minimum or evidence.get('status')!='validated_oos'
            or not evidence.get('source_reference')
            or evidence.get('checksum')!=digest({k:v for k,v in evidence.items() if k!='checksum'})):
            raise ValueError('l4_oos_uncertainty_evidence_missing')
        date.fromisoformat(evidence['known_date_max'])
        by_symbol=evidence.get('absolute_return_error_by_symbol') or {}
        if set(symbols)-set(by_symbol):raise ValueError('l4_oos_uncertainty_coverage_missing')
        uncertainty=np.array([by_symbol[s] for s in symbols],float)
        if not np.isfinite(uncertainty).all() or (uncertainty<0).any():raise ValueError('l4_oos_uncertainty_invalid')
    buy_extra=np.zeros(len(symbols));sell_extra=np.zeros(len(symbols))
    if config.get('execution_cost_calibration_checksum') is not None:
        if not re.fullmatch('[a-f0-9]{64}',str(config['execution_cost_calibration_checksum'])):raise ValueError('l4_cost_calibration_identity_invalid')
        evidence=runtime.get('sealed_execution_cost_evidence') or {};minimum=config.get('minimum_cost_observations')
        if (type(minimum) is not int or minimum<1 or evidence.get('schema_version')!='l4-observed-execution-cost-v1'
            or evidence.get('calibration_checksum')!=config['execution_cost_calibration_checksum']
            or evidence.get('signal_date')!=signal_date or evidence.get('known_date_max','9999-12-31')>signal_date
            or evidence.get('status')!='verified_execution_receipts' or evidence.get('observations',0)<minimum
            or not evidence.get('source_reference')
            or evidence.get('checksum')!=digest({k:v for k,v in evidence.items() if k!='checksum'})):
            raise ValueError('l4_execution_cost_evidence_missing')
        date.fromisoformat(evidence['known_date_max'])
        for field,target in [('additional_buy_cost_by_symbol',buy_extra),('additional_sell_cost_by_symbol',sell_extra)]:
            values=evidence.get(field) or {}
            if set(symbols)-set(values):raise ValueError('l4_execution_cost_coverage_missing')
            target[:]=[values[s] for s in symbols]
            if not np.isfinite(target).all() or (target<0).any():raise ValueError('l4_execution_cost_invalid')
    return config,uncertainty,buy_extra,sell_extra

def aligned_covariance(config,runtime,symbols,signal_date,horizon,existing):
    if config is None or not config.get('require_matched_risk_horizon'):return existing,None
    requested_estimator=policy_covariance_estimator(config)
    evidence=runtime.get('five_session_risk_evidence') or {};minimum=config.get('minimum_covariance_windows')
    if (horizon!=5 or type(minimum) is not int or minimum<2
        or evidence.get('schema_version')!='l4-measured-horizon-covariance-v1' or evidence.get('horizon_sessions')!=5
        or evidence.get('symbols')!=symbols or evidence.get('signal_date')!=signal_date
        or evidence.get('known_date_max','9999-12-31')>signal_date or evidence.get('observed_windows',0)<minimum
        or evidence.get('method') not in ['observed_nonoverlapping_five_session_returns','autocovariance_adjusted_five_session_returns',
                                         'observed_pairwise_nonoverlapping_five_session_returns']
        or not evidence.get('source_reference')
        or evidence.get('checksum')!=digest({k:v for k,v in evidence.items() if k!='checksum'})):
        raise ValueError('l4_measured_five_session_covariance_missing')
    date.fromisoformat(evidence['known_date_max'])
    allowed_estimators=expected_covariance_packet_estimators(requested_estimator)
    packet_estimator=evidence.get('estimator')
    legacy_untagged_ok=(
        packet_estimator is None
        and 'covariance_estimator' not in config
        and evidence.get('method')!='observed_pairwise_nonoverlapping_five_session_returns'
    )
    if not legacy_untagged_ok and packet_estimator not in allowed_estimators:
        raise ValueError('l4_measured_covariance_estimator_mismatch')
    if requested_estimator==COVARIANCE_ESTIMATOR_R1:
        shrinkage=evidence.get('shrinkage')
        if type(shrinkage) not in (int,float) or not np.isfinite(shrinkage) or not 0.0<=float(shrinkage)<=1.0:
            raise ValueError('l4_measured_covariance_invalid')
    if evidence['method']=='observed_pairwise_nonoverlapping_five_session_returns':
        coverage=evidence.get('coverage') or {};counts=np.asarray(evidence.get('pair_observation_counts'))
        if (evidence.get('minimum_windows')!=minimum or set(coverage)!=set(symbols)
                or counts.shape!=(len(symbols),len(symbols)) or not np.issubdtype(counts.dtype,np.integer)
                or (counts<0).any() or not np.array_equal(counts,counts.T)
                or (counts>np.minimum.outer(np.diag(counts),np.diag(counts))).any()
                or any(coverage[s].get('observed_windows')!=int(counts[i,i])
                       or coverage[s].get('new_buys_allowed') is not bool(counts[i,i]>=minimum)
                       for i,s in enumerate(symbols))
                or evidence.get('forbidden_buys')!=[s for s in symbols if counts[symbols.index(s),symbols.index(s)]<minimum]
                or not any(counts[i,i]>=minimum for i in range(len(symbols)))):
            raise ValueError('l4_measured_covariance_coverage_invalid')
    matrix=np.asarray(evidence.get('covariance'),float)
    if matrix.shape!=(len(symbols),len(symbols)) or not np.isfinite(matrix).all() or (len(symbols) and (
        np.max(abs(matrix-matrix.T))>1e-10 or np.linalg.eigvalsh(matrix)[0]<-1e-10)):
        raise ValueError('l4_measured_covariance_invalid')
    return matrix,{k:v for k,v in evidence.items() if k not in ('covariance','pair_observation_counts')}

def forced_reductions(symbols, current, targets, mu, constraints, locked=()):
    """Per-name constraint-excess weight reductions in fixed a->e order (Card #643 A2-2).

    min_weight and excluded_pairs are never forced (min_weight is an order floor, not a risk cap;
    excluded_pairs are grandfathered on hold). Raises l4_sealed_forced_uncovered if targets fail
    to absorb constraint excess (fail-closed).
    """
    symbols = list(symbols)
    w = np.asarray(current, float).copy()
    targets = np.asarray(targets, float)
    mu = np.asarray(mu, float)
    locked_set = set(locked or ())
    sym_to_idx = {s: i for i, s in enumerate(symbols)}
    cap = np.array([0.0 if symbols[i] in locked_set else max(0.0, float(w[i] - targets[i]))
                    for i in range(len(symbols))], float)
    forced = np.zeros(len(symbols), float)
    reasons = [[] for _ in symbols]

    def _take(idx, amount, tag):
        avail = max(0.0, float(cap[idx] - forced[idx]))
        take = min(float(amount), avail)
        if take > 1e-12:
            forced[idx] += take
            w[idx] = max(0.0, float(w[idx] - take))
            if tag not in reasons[idx]:
                reasons[idx].append(tag)
        return take

    # a. name_cap (per-name only)
    name_caps = constraints.get('name_caps') or {}
    base_name_cap = float(constraints['name_cap'])
    for i, s in enumerate(symbols):
        if s in locked_set:
            continue
        sym_cap = min(base_name_cap, float(name_caps[s])) if s in name_caps else base_name_cap
        excess = max(0.0, float(w[i]) - sym_cap)
        if excess > 1e-12:
            taken = _take(i, excess, 'name_cap')
            if excess - taken > 1e-8:
                raise ValueError('l4_sealed_forced_uncovered')

    # b. exposure_groups (mu ascending, symbol tiebreak; weighted ratio groups are non-monotonic and not forced caps)
    for _, group in sorted((constraints.get('exposure_groups') or {}).items()):
        if 'loadings' in group:
            continue
        g_idx = [sym_to_idx[s] for s in group['symbols'] if s in sym_to_idx]
        excess = max(0.0, float(sum(w[i] for i in g_idx)) - float(group['effective_cap']))
        if excess > 1e-12:
            cands = sorted((i for i in g_idx if cap[i] - forced[i] > 1e-12), key=lambda i: (float(mu[i]), symbols[i]))
            for i in cands:
                if excess <= 1e-12:
                    break
                excess -= _take(i, excess, 'exposure_group')
            if excess > 1e-8:
                raise ValueError('l4_sealed_forced_uncovered')

    # c. exposure_cap (mu ascending, symbol tiebreak)
    locked_sum = sum(float(current[i]) for i, s in enumerate(symbols) if s in locked_set)
    effective_e = max(float(constraints['exposure_cap']), locked_sum)
    excess_e = max(0.0, float(w.sum()) - effective_e)
    if excess_e > 1e-12:
        cands = sorted((i for i in range(len(symbols)) if cap[i] - forced[i] > 1e-12), key=lambda i: (float(mu[i]), symbols[i]))
        for i in cands:
            if excess_e <= 1e-12:
                break
            excess_e -= _take(i, excess_e, 'exposure_cap')
        if excess_e > 1e-8:
            raise ValueError('l4_sealed_forced_uncovered')

    # d. max_positions (target=0 reductions, mu ascending, symbol tiebreak)
    max_pos = constraints.get('max_positions')
    if max_pos is not None:
        active = [i for i in range(len(symbols)) if w[i] > WEIGHT_SUPPORT]
        excess_cnt = len(active) - int(max_pos)
        if excess_cnt > 0:
            cands = sorted(
                (i for i in active if targets[i] <= WEIGHT_SUPPORT and symbols[i] not in locked_set and cap[i] - forced[i] > 1e-12),
                key=lambda i: (float(mu[i]), symbols[i]),
            )
            if len(cands) < excess_cnt:
                raise ValueError('l4_sealed_forced_uncovered')
            for i in cands[:excess_cnt]:
                _take(i, float(cap[i] - forced[i]), 'max_positions')

    # e. membership_groups effective_count (target=0 reductions inside group, mu ascending)
    for _, group in sorted((constraints.get('membership_groups') or {}).items()):
        g_idx = [sym_to_idx[s] for s in group['symbols'] if s in sym_to_idx]
        active = [i for i in g_idx if w[i] > WEIGHT_SUPPORT]
        excess_cnt = len(active) - int(group['effective_count'])
        if excess_cnt > 0:
            cands = sorted(
                (i for i in active if targets[i] <= WEIGHT_SUPPORT and symbols[i] not in locked_set and cap[i] - forced[i] > 1e-12),
                key=lambda i: (float(mu[i]), symbols[i]),
            )
            if len(cands) < excess_cnt:
                raise ValueError('l4_sealed_forced_uncovered')
            for i in cands[:excess_cnt]:
                _take(i, float(cap[i] - forced[i]), 'membership_count')

    return {symbols[i]: (float(forced[i]), list(reasons[i])) for i in range(len(symbols)) if forced[i] > 1e-12}


def seal_execution_evidence(config, symbols, current, gross, covariance, result, nav, uncertainty, locked_symbols=()):
    if config is None:return None
    current=np.asarray(current,float);mu=np.asarray(gross,float)
    targets=np.array([result['weights'][s] for s in symbols]);c=result['constraints']
    parameters=result['utility_parameters']
    sym_idx={s:idx for idx,s in enumerate(symbols)}
    decoded_excluded_pairs=decode_excluded_pairs(c,symbols)
    excluded_pair_indices=[(sym_idx[a],sym_idx[b]) for a,b in decoded_excluded_pairs]
    def feasible(w):
        if w.sum()>max(c['exposure_cap'],sum(current[i] for i,s in enumerate(symbols) if s in locked_symbols))+1e-8 or (w>WEIGHT_SUPPORT).sum()>(c['max_positions'] or len(symbols)):return False
        if any(w[i]>min(c['name_cap'],c.get('name_caps',{}).get(s,1.))+1e-8 for i,s in enumerate(symbols) if s not in locked_symbols):return False
        if any(WEIGHT_SUPPORT<w[i]<c['min_weight']-1e-8 for i,s in enumerate(symbols) if s not in locked_symbols):return False
        for group in c.get('membership_groups',{}).values():
            if sum(w[sym_idx[s]]>WEIGHT_SUPPORT for s in group['symbols'])>group['effective_count']:return False
        for group in c.get('exposure_groups',{}).values():
            if 'loadings' in group:
                loadings=group['loadings']
                member_w=sum(w[sym_idx[s]] for s in loadings)
                weighted_sum=sum(float(val)*w[sym_idx[s]] for s,val in loadings.items())
                if group.get('lower') is not None:
                    r_l=group['effective_lower_rhs'] if group.get('effective_lower_rhs') is not None else 0.0
                    if weighted_sum-float(group['lower'])*member_w<r_l-1e-8:return False
                if group.get('upper') is not None:
                    r_u=group['effective_upper_rhs'] if group.get('effective_upper_rhs') is not None else 0.0
                    if weighted_sum-float(group['upper'])*member_w>r_u+1e-8:return False
            else:
                if sum(w[sym_idx[s]] for s in group['symbols'])>group['effective_cap']+1e-8:return False
        for i,j in excluded_pair_indices:
            if w[i]>WEIGHT_SUPPORT and w[j]>WEIGHT_SUPPORT and not (current[i]>WEIGHT_SUPPORT and current[j]>WEIGHT_SUPPORT and w[i]<=current[i]+1e-8 and w[j]<=current[j]+1e-8):return False
        return True
    # Costed target and hold/cash candidates use the SAME sealed inputs.
    def utility(w):
        delta=w-current
        # Hold/cash exits must price trades exactly as the MILP objective did.
        buy_costs=np.asarray(result.get('_objective_entry_costs',result.get('_buy_costs',np.full(len(symbols),result['_buy_cost']))))
        sell_costs=np.asarray(result.get('_objective_reduce_costs',result.get('_sell_costs',np.full(len(symbols),result['_sell_cost']))))
        costs=buy_costs@np.maximum(delta,0)+sell_costs@np.maximum(-delta,0)
        pressure=np.asarray(result.get('_turnover_pressure',np.zeros(len(symbols))),float)
        score=(parameters['alpha_strength']*mu-parameters['turnover_penalty']*pressure)@w
        risk=parameters['risk_aversion']*(w@covariance@w)+parameters['l2_penalty']*(w@w)
        ambiguity=uncertainty@abs(delta)
        return {'feasible':feasible(w),'utility':float(score-risk-costs-ambiguity),'exposure':float(w.sum()),
                'gross':float(mu@w),'risk':float(risk),'costs':float(costs),'uncertainty_penalty':float(ambiguity)}
    cash_weights=np.array([current[i] if s in locked_symbols else 0. for i,s in enumerate(symbols)])
    hold=utility(current);cash=utility(cash_weights)
    forced_map=forced_reductions(symbols,current,targets,mu,c,locked=locked_symbols)
    buy_capacity={s:max(0.,targets[i]-current[i])*nav for i,s in enumerate(symbols)}
    corr_partners={}
    for a,b in decoded_excluded_pairs:
        corr_partners.setdefault(a,set()).add(b)
        corr_partners.setdefault(b,set()).add(a)
    cond_legs=[]
    rules={}
    for i,s in enumerate(symbols):
        if not is_reduction(current[i],targets[i],nav):continue
        reduction_w=max(0.,float(current[i]-targets[i]))
        # Per-name unconditional check: only E-hat <= 0 exits unconditionally in full (matches decay).
        if mu[i]<=0:
            rules[s]={'mode':'unconditional','reason':'ehat_nonpositive'};continue
        forced_w,f_constraints=forced_map.get(s,(0.0,[]))
        if forced_w>=reduction_w-1e-12:
            rules[s]={'mode':'unconditional','reason':'constraint_excess','forced_constraints':list(f_constraints)};continue
        cond_val=max(0.,reduction_w-forced_w)*nav
        # Sell and buy fees consume part of a funded rotation. Do not demand
        # that a replacement reinvest the gross pre-fee sale value.
        sell_rate=result.get('_sell_costs',[result['_sell_cost']]*len(symbols))[i]
        buy_rate=max(result.get('_buy_costs',[result['_buy_cost']]*len(symbols)),default=result['_buy_cost'])
        cond_legs.append((i,s,forced_w,f_constraints,cond_val*(1-sell_rate)/(1+buy_rate)))
    corr_buy_to_sellers={}
    for i,s,_,_,need in cond_legs:
        if targets[i]>WEIGHT_SUPPORT or need<=1e-8:continue
        for b in corr_partners.get(s,()):
            if buy_capacity.get(b,0.0)>1e-8:
                corr_buy_to_sellers.setdefault(b,[]).append(s)
    buy_order=sorted(symbols,key=lambda v:(-mu[sym_idx[v]],v))
    if not corr_buy_to_sellers:
        used={s:0. for s in symbols}
        for i,s,forced_w,f_constraints,remaining in cond_legs:
            saved_used=dict(used)
            credits=[]
            for candidate in buy_order:
                available=buy_capacity[candidate]-used[candidate]
                take=min(remaining,available)
                if take<=1e-8:continue
                start=used[candidate]
                end=start+take
                if end<=start:continue
                credits.append({'symbol':candidate,'credit_start':start,'credit_end':end})
                used[candidate]=end;remaining-=take
                if remaining<=1e-8:break
            if remaining>1e-8:
                used=saved_used
                credits=[]
            rule={'mode':'selected_ready_or_filled' if remaining<=1e-8 else 'retain_until_next_seal',
                  'credits':credits,'expiry':'retain_until_next_seal','reason':'positive_incumbent_conditional_rotation',
                  'release':'proportional_v1'}
            if forced_w*nav>REDUCTION_TOLERANCE:
                rule['forced_weight']=float(forced_w)
                rule['forced_constraints']=list(f_constraints)
            rules[s]=rule
    else:
        # Card #916 D4 + D5: fixed-point over blocked_buys (when a correlated target-0 sell leg
        # falls back to retain_until_next_seal, its correlated buy legs cannot be bought that day
        # and must not be bound to other sell legs); rollback restores exact saved snapshots
        # without subtraction drift and intervals advance monotonically.
        blocked_buys=set()
        while True:
            rem_buy={sym:0.0 if sym in blocked_buys else float(buy_capacity[sym]) for sym in symbols}
            rem_sell={s:need for _,s,_,_,need in cond_legs}
            phase1_alloc={s:[] for _,s,_,_,_ in cond_legs}
            phase2_alloc={s:[] for _,s,_,_,_ in cond_legs}
            # Phase 1: correlated target-0 sell legs pair with their excluded_pairs buy legs first.
            # Buy legs are processed in (-mu, symbol) order (1-to-many follows expected return descending);
            # many-to-1 splits buy capacity equally via max-min fair share so every correlated sell leg
            # receives credit on the blocked buy leg.
            for b in buy_order:
                if b in blocked_buys or rem_buy[b]<=1e-8:continue
                sellers=[s for s in corr_buy_to_sellers.get(b,()) if rem_sell.get(s,0.0)>1e-8]
                if not sellers:continue
                active=list(sellers)
                avail=rem_buy[b]
                alloc_b={}
                while active and avail>1e-8:
                    share=avail/len(active)
                    small=[s for s in active if rem_sell[s]<=share+1e-12]
                    if small:
                        for s in small:
                            take=rem_sell[s]
                            if take>1e-8:
                                alloc_b[s]=take
                                avail-=take
                        active=[s for s in active if s not in small]
                    else:
                        for s in active:
                            if share>1e-8:alloc_b[s]=share
                        avail=0.0
                        break
                for s in sellers:
                    take=alloc_b.get(s,0.0)
                    if take<=1e-8:continue
                    phase1_alloc[s].append((b,take))
                    rem_sell[s]=max(0.0,rem_sell[s]-take)
                    rem_buy[b]=max(0.0,rem_buy[b]-take)
            # Phase 2: allocate any remaining sell demand in normal (-mu, symbol) order.
            for _,s,_,_,_ in cond_legs:
                if rem_sell[s]>1e-8:
                    saved_rem_buy=dict(rem_buy)
                    for candidate in buy_order:
                        if candidate in blocked_buys:continue
                        take=min(rem_sell[s],rem_buy[candidate])
                        if take<=1e-8:continue
                        phase2_alloc[s].append((candidate,take))
                        rem_buy[candidate]=max(0.0,rem_buy[candidate]-take)
                        rem_sell[s]=max(0.0,rem_sell[s]-take)
                        if rem_sell[s]<=1e-8:break
                    if rem_sell[s]>1e-8:
                        rem_buy=saved_rem_buy
                        phase2_alloc[s]=[]
                        if phase1_alloc[s]:
                            phase1_alloc[s]=[]
                            rem_buy={sym:0.0 if sym in blocked_buys else float(buy_capacity[sym]) for sym in symbols}
                            for alloc_map in (phase1_alloc,phase2_alloc):
                                for entries in alloc_map.values():
                                    for b,t in entries:
                                        rem_buy[b]=max(0.0,rem_buy[b]-t)
            newly_blocked=set()
            for i,s,_,_,_ in cond_legs:
                if rem_sell[s]>1e-8 and targets[i]<=WEIGHT_SUPPORT:
                    for b in corr_partners.get(s,()):
                        if buy_capacity.get(b,0.0)>1e-8 and b not in blocked_buys:
                            newly_blocked.add(b)
            if not newly_blocked:
                break
            blocked_buys|=newly_blocked
        used={sym:0.0 for sym in symbols}
        credits_by_sell={s:[] for _,s,_,_,_ in cond_legs}
        for alloc_map in (phase1_alloc,phase2_alloc):
            for _,s,_,_,_ in cond_legs:
                if rem_sell[s]>1e-8:continue
                for b,take in alloc_map[s]:
                    start=used[b]
                    clamped=min(take,max(0.0,buy_capacity[b]-start))
                    if clamped<=1e-8:continue
                    end=min(buy_capacity[b],start+clamped)
                    if end<=start:continue
                    credits_by_sell[s].append({'symbol':b,'credit_start':start,'credit_end':end})
                    used[b]=end
        for _,s,forced_w,f_constraints,_ in cond_legs:
            credits=credits_by_sell[s]
            satisfied=rem_sell[s]<=1e-8 and len(credits)>0
            rule={'mode':'selected_ready_or_filled' if satisfied else 'retain_until_next_seal',
                  'credits':credits if satisfied else [],'expiry':'retain_until_next_seal',
                  'reason':'positive_incumbent_conditional_rotation','release':'proportional_v1'}
            if forced_w*nav>REDUCTION_TOLERANCE:
                rule['forced_weight']=float(forced_w)
                rule['forced_constraints']=list(f_constraints)
            rules[s]=rule
    scenarios={'hold_current':hold,'cash_after_exit':cash,'ideal_targets':utility(targets)}
    def _credit_coverage(rule_credits,fills_map):
        total=sum(r['credit_end']-r['credit_start'] for r in rule_credits)
        if total<=1e-12:return 0.0
        covered=sum(max(0.0,min(buy_capacity[r['symbol']]*fills_map.get(r['symbol'],0.0)-r['credit_start'],
                                r['credit_end']-r['credit_start'])) for r in rule_credits)
        return max(0.0,min(1.0,covered/total))
    # Deterministic stress cases are not invented fill probabilities or forecasts.
    w_forced=current.copy()
    for i,s in enumerate(symbols):
        if not is_reduction(current[i],targets[i],nav):continue
        rule=rules[s]
        if rule['mode']=='unconditional':w_forced[i]=targets[i]
        elif rule.get('forced_weight'):w_forced[i]=max(targets[i],current[i]-float(rule['forced_weight']))
    scenarios['forced_only']=utility(w_forced)
    for name,fills in [('no_new_fills',{}),('all_new_fills',{s:1. for s in symbols})]+[
        ('missing_'+s,{v:float(v!=s) for v in symbols}) for s in symbols if buy_capacity[s]>0]:
        w=current+np.maximum(targets-current,0)*np.array([fills.get(s,0.) for s in symbols])
        for i,s in enumerate(symbols):
            if not is_reduction(current[i],targets[i],nav):continue
            rule=rules[s]
            if rule['mode']=='unconditional':
                w[i]=targets[i]
            else:
                fw=float(rule.get('forced_weight') or 0.0)
                cov=_credit_coverage(rule.get('credits') or [],fills) if rule['mode']=='selected_ready_or_filled' else 0.0
                red=max(0.0,float(current[i]-targets[i]))
                sold=min(red,fw+max(0.0,red-fw)*cov)
                w[i]=max(targets[i],current[i]-sold)
        scenarios[name]=utility(w)
    return {'schema_version':SCHEMA,'rotation_mode':config['rotation_mode'],'expiry':config['expiry'],
            'exit_rules':rules,'decision_comparisons':scenarios,'scenario_probability_policy':'stress_only_no_invented_probabilities',
            'uncertainty_calibration_checksum':config.get('uncertainty_calibration_checksum'),
            'execution_cost_calibration_checksum':config.get('execution_cost_calibration_checksum')}
