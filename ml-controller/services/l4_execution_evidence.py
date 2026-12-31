"""Measured pre-seal evidence; never impute returns or fit an alpha model."""
from datetime import date
import numpy as np
from services.l4_distribution import digest
from services.l4_dated_risk import is_dated_risk


COVARIANCE_ESTIMATOR_LEGACY = 'pairwise_fallback_v1'
COVARIANCE_ESTIMATOR_R1 = 'constant_correlation_lw_v1'
COVARIANCE_ESTIMATORS = (COVARIANCE_ESTIMATOR_LEGACY, COVARIANCE_ESTIMATOR_R1)
LEGACY_ESTIMATOR_NAMES = (
    'ledoit_wolf_on_compounded_five_session_returns',
    'pairwise_compounded_returns_conservative_unknown_pairs_psd_spectral',
)
R1_ESTIMATOR_NAME = 'universal_pairwise_ledoit_wolf_constant_correlation_psd_spectral'
_R1_VAR_FLOOR = 1e-8
_R1_PSD_EIG_FLOOR = 1e-8


def resolve_covariance_estimator(estimator=None):
    """Resolve the five-session covariance estimator switch; fail closed on unknown values."""
    if estimator is None:
        return COVARIANCE_ESTIMATOR_LEGACY
    if type(estimator) is str and estimator in COVARIANCE_ESTIMATORS:
        return estimator
    raise ValueError('l4_measured_risk_estimator_invalid')


def policy_covariance_estimator(sealed_config):
    """Single owner for reading sealedExecution.covariance_estimator (absent => legacy; invalid/null => fail closed)."""
    if not isinstance(sealed_config, dict) or 'covariance_estimator' not in sealed_config:
        return COVARIANCE_ESTIMATOR_LEGACY
    est = sealed_config['covariance_estimator']
    if type(est) is not str or est not in COVARIANCE_ESTIMATORS:
        raise ValueError('l4_sealed_execution_policy_invalid')
    return est


def expected_covariance_packet_estimators(estimator=None):
    """Allowed evidence-packet `estimator` strings for the requested policy switch value."""
    mode = resolve_covariance_estimator(estimator)
    if mode == COVARIANCE_ESTIMATOR_R1:
        return frozenset({R1_ESTIMATOR_NAME})
    return frozenset(LEGACY_ESTIMATOR_NAMES)


def _constant_correlation_lw_covariance(samples, observed, counts, eligible, minimum_windows):
    """Universal analytical pairwise Constant-Correlation Ledoit-Wolf shrinkage (Ledoit & Wolf 2004).

    Exact production port of Card #1016 `estimate_r1` (no tunable parameters):
    - Single uniform analytical shrinkage formula on every day (including all-complete days).
    - Shrinkage target F_CC preserves per-stock variances (F_ii = S_ii) and average pairwise
      correlation (F_ij = r_bar * sqrt(S_ii * S_jj)).
    - Unsupported eligible pairs receive Cauchy-Schwarz conservative diagonal loading and
      spectral eigenvalue flooring at 1e-8 for strict positive definiteness.
    """
    n = samples.shape[1]
    diag_counts = np.diag(counts)

    # Pairwise centered sample covariance (ddof=1 on common observed blocks, matching prod)
    safe = np.where(observed, samples, 0.0)
    obs_f = observed.astype(np.float64)
    totals = safe.T @ obs_f
    supported = counts >= minimum_windows
    s_pair = np.divide(
        safe.T @ safe - np.divide(totals * totals.T, counts, out=np.zeros_like(counts), where=counts > 0),
        counts - 1.0,
        out=np.zeros((n, n), dtype=np.float64),
        where=supported,
    )
    s_pair = 0.5 * (s_pair + s_pair.T)

    elig_outer = np.outer(eligible, eligible)
    elig_pair_mask = supported & elig_outer
    off_mask = elig_pair_mask.copy()
    np.fill_diagonal(off_mask, False)

    raw_var = np.maximum(np.diag(s_pair), _R1_VAR_FLOOR)
    std = np.sqrt(raw_var)
    denom = np.outer(std, std)
    corr = np.divide(s_pair, denom, out=np.zeros((n, n), dtype=np.float64), where=elig_pair_mask & (denom > 0.0))
    corr = np.clip(corr, -1.0, 1.0)
    np.fill_diagonal(corr, 1.0)

    n_elig = int(eligible.sum())
    r_bar_raw = float(np.mean(corr[off_mask])) if off_mask.any() else 0.0
    # Bound r_bar strictly inside (-1/(n_elig-1), 0.99] so constant-correlation target is strictly PD
    r_bar_lo = -0.95 / max(1, n_elig - 1) if n_elig > 1 else 0.0
    r_bar = float(np.clip(r_bar_raw, r_bar_lo, 0.99))

    target_cc = r_bar * denom
    np.fill_diagonal(target_cc, raw_var)

    # Analytical Ledoit & Wolf (2004, JPM Appendix B) optimal shrinkage intensity over supported eligible pairs:
    # Center each stock on its own observed mean (masked algebra, zero imputation) for 4th-moment estimates.
    means = np.divide(safe.sum(axis=0), diag_counts, out=np.zeros(n, dtype=np.float64), where=diag_counts > 0)
    y = np.where(observed, samples - means[None, :], 0.0)
    s_mle = np.divide(y.T @ y, counts, out=np.zeros((n, n), dtype=np.float64), where=elig_pair_mask)
    var_mle = np.maximum(np.diag(s_mle), _R1_VAR_FLOOR)
    std_mle = np.sqrt(var_mle)
    y2 = y * y
    y3 = y2 * y

    # pi_var[i, j] = Var_hat(S_ij) = (1/C_ij^2) * sum_w (y_{wi} y_{wj} - s_mle_{ij})^2
    pi_var = np.zeros((n, n), dtype=np.float64)
    np.divide(y2.T @ y2, counts * counts, out=pi_var, where=elig_pair_mask)
    sub_pi = np.zeros((n, n), dtype=np.float64)
    np.divide(s_mle * s_mle, counts, out=sub_pi, where=elig_pair_mask)
    pi_var = np.maximum(0.0, pi_var - sub_pi)
    pi_hat = float(np.sum(np.where(elig_pair_mask, pi_var, 0.0)))

    # rho_hat = sum_i Var_hat(S_ii) + sum_{i != j} (r_bar/2) * (sqrt(s_jj/s_ii)*Cov(S_ii, S_ij) + sqrt(s_ii/s_jj)*Cov(S_jj, S_ij))
    cov_sii_sij = np.zeros((n, n), dtype=np.float64)
    np.divide(y3.T @ y, counts * counts, out=cov_sii_sij, where=off_mask)
    sub_rho = np.zeros((n, n), dtype=np.float64)
    np.divide(var_mle[:, None] * s_mle, counts, out=sub_rho, where=off_mask)
    cov_sii_sij = cov_sii_sij - sub_rho

    ratio_ji = np.divide(std_mle[None, :], std_mle[:, None], out=np.zeros((n, n), dtype=np.float64), where=std_mle[:, None] > 0.0)
    rho_off = 0.5 * r_bar * (ratio_ji * cov_sii_sij + ratio_ji.T * cov_sii_sij.T)
    rho_hat = float(np.sum(np.diag(pi_var)[eligible]) + np.sum(np.where(off_mask, rho_off, 0.0)))

    gamma_hat = float(np.sum(np.where(elig_pair_mask, (target_cc - s_pair) ** 2, 0.0)))
    shrinkage = 0.0 if gamma_hat <= 1e-16 else float(np.clip((pi_hat - rho_hat) / gamma_hat, 0.0, 1.0))

    # Apply universal constant-correlation shrinkage on supported eligible block
    shrunk = (1.0 - shrinkage) * s_pair + shrinkage * target_cc
    # Keep supported eligible entries; unsupported off-diagonal pairs remain 0 before CS diagonal loading
    cov = np.where(elig_pair_mask, shrunk, 0.0)
    for i in range(n):
        if not eligible[i]:
            cov[i, i] = max(float(raw_var[i]), _R1_VAR_FLOOR)

    # Diagonal floor + Cauchy-Schwarz conservative loading on unsupported eligible pairs
    diag_after = np.maximum(np.diag(cov), _R1_VAR_FLOOR)
    unknown = (~supported) & elig_outer
    np.fill_diagonal(unknown, False)
    loading = (np.sqrt(np.outer(diag_after, diag_after)) * unknown).sum(axis=1)
    np.fill_diagonal(cov, diag_after + loading)

    cov = 0.5 * (cov + cov.T)
    eigs, vecs = np.linalg.eigh(cov)
    pre_psd_min_eig = float(eigs[0])
    neg_count = int((eigs < 0.0).sum())
    correction = float(np.linalg.norm(np.minimum(eigs, 0.0)))
    if pre_psd_min_eig < _R1_PSD_EIG_FLOOR:
        cov = (vecs * np.maximum(eigs, _R1_PSD_EIG_FLOOR)) @ vecs.T
        cov = 0.5 * (cov + cov.T)

    return cov, shrinkage, loading, neg_count, correction


def measured_five_session_covariance(history, symbols, minimum_windows, estimator=None):
    """Compound disjoint five-session windows, masking missing names individually.

    The universe is unchanged. Insufficient per-name history prohibits new buys;
    missing pair observations carry conservative risk, never zero-risk credit.
    """
    selected_estimator = resolve_covariance_estimator(estimator)
    if (not is_dated_risk(history)
            or history.get('checksum') != digest({k:v for k,v in history.items() if k!='checksum'})
            or type(minimum_windows) is not int or minimum_windows < 2
            or not symbols or len(symbols)!=len(set(symbols))
            or set(symbols)-set(history['returns'])):
        raise ValueError('l4_measured_risk_source_invalid')
    signal_date=history['signal_date'];date.fromisoformat(signal_date)
    intervals=history['intervals']
    previous=None
    for start,end in intervals:
        date.fromisoformat(start);date.fromisoformat(end)
        if start>=end or end>signal_date or previous is not None and start!=previous:
            raise ValueError('l4_measured_risk_calendar_invalid')
        previous=end
    x=np.asarray([[np.nan if v is None else v for v in history['returns'][s]] for s in symbols],float).T
    if x.shape!=(len(intervals),len(symbols)) or np.isinf(x).any() or np.any(x<=-1):
        raise ValueError('l4_measured_risk_returns_invalid')
    samples=[];windows=[];missing=[]
    # Anchor backwards to the signal date. Every sample covers five returns.
    for start in range(len(intervals)%5,len(intervals)-4,5):
        block=x[start:start+5]
        span=[intervals[start][0],intervals[start+4][1]]
        if not np.isfinite(block).all():missing.append(span)
        samples.append(np.prod(1+block,axis=0)-1);windows.append(span)
    if len(samples)<minimum_windows:
        raise ValueError(f'l4_measured_risk_complete_windows_insufficient:{len(samples)}:{minimum_windows}')
    samples=np.asarray(samples);observed=np.isfinite(samples)
    counts=observed.astype(float).T@observed.astype(float)
    eligible=np.diag(counts)>=minimum_windows
    if not eligible.any():raise ValueError('l4_measured_risk_per_name_windows_insufficient')
    coverage={s:{'observed_windows':int(counts[i,i]),'missing_windows':len(windows)-int(counts[i,i]),
        'new_buys_allowed':bool(eligible[i])} for i,s in enumerate(symbols)}
    correction=0.;loading=np.zeros(len(symbols));negative=0
    if selected_estimator == COVARIANCE_ESTIMATOR_R1:
        covariance, shrinkage, loading, negative, correction = _constant_correlation_lw_covariance(
            samples, observed, counts, eligible, minimum_windows)
        method='observed_pairwise_nonoverlapping_five_session_returns'
        estimator_name=R1_ESTIMATOR_NAME
    elif observed.all():
        # Shrink actual compounded observations, never a daily covariance proxy.
        from sklearn.covariance import LedoitWolf
        fit=LedoitWolf().fit(samples);covariance=fit.covariance_;shrinkage=float(fit.shrinkage_)
        method='observed_nonoverlapping_five_session_returns'
        estimator_name='ledoit_wolf_on_compounded_five_session_returns'
    else:
        # Zeros below are masked algebra, not synthetic return observations.
        safe=np.where(observed,samples,0.);totals=safe.T@observed.astype(float)
        supported=counts>=minimum_windows
        covariance=np.divide(safe.T@safe-np.divide(totals*totals.T,counts,
            out=np.zeros_like(counts),where=counts>0),counts-1,
            out=np.zeros_like(counts),where=supported)
        variance=np.maximum(np.diag(covariance),1e-8)
        unknown=~supported;np.fill_diagonal(unknown,False)
        # Cauchy-Schwarz bounds missing cross terms; forbidden names have zero
        # feasible weight (runtime rejects insufficient-history holdings).
        loading=(np.sqrt(np.outer(variance,variance))*unknown*np.outer(eligible,eligible)).sum(axis=1)
        np.fill_diagonal(covariance,variance+loading)
        values,vectors=np.linalg.eigh(covariance)
        negative=int((values<0).sum());correction=float(np.linalg.norm(np.minimum(values,0.)))
        if negative:covariance=(vectors*np.maximum(values,0.))@vectors.T
        covariance=(covariance+covariance.T)*.5
        shrinkage=None;method='observed_pairwise_nonoverlapping_five_session_returns'
        estimator_name='pairwise_compounded_returns_conservative_unknown_pairs_psd_spectral'
    packet={'schema_version':'l4-measured-horizon-covariance-v1','horizon_sessions':5,
        'symbols':list(symbols),'signal_date':signal_date,'known_date_max':windows[-1][1],
        'observed_windows':int(np.diag(counts)[eligible].min()),'method':method,
        'source_reference':'l4-dated-risk-v1:'+history['checksum'],
        'source_checksum':history['checksum'],'windows':windows,'incomplete_windows':missing,
        'total_windows':len(windows),'minimum_windows':minimum_windows,'coverage':coverage,
        'forbidden_buys':[s for s in symbols if not coverage[s]['new_buys_allowed']],
        'pair_observation_counts':counts.astype(int).tolist(),
        'unknown_pair_diagonal_loading':loading.tolist(),'psd_correction_frobenius':correction,
        'negative_eigenvalues':negative,'estimator':estimator_name,
        'shrinkage':shrinkage,'covariance':covariance.tolist()}
    packet['checksum']=digest(packet)
    return packet


def bind_calibration_packets(policy, signal_date):
    """Bind previously reviewed immutable calibration summaries to today's seal.

    No forward filling, cross-model reuse, or fabrication when evidence is absent.
    The calibrated artifact checksum is static; only signal_date is contextual.
    """
    config=policy.get('sealedExecution') or {}
    saved=policy.get('sealedExecutionCalibration') or {}
    result={}
    for checksum_key, runtime_key in (
        ('uncertainty_calibration_checksum','sealed_execution_evidence'),
        ('execution_cost_calibration_checksum','sealed_execution_cost_evidence'),
    ):
        expected=config.get(checksum_key)
        if expected is None:continue
        packet=saved.get(runtime_key)
        if (not isinstance(packet,dict) or packet.get('checksum')!=expected
                or expected!=digest({k:v for k,v in packet.items() if k!='checksum'})
                or not packet.get('known_date_max') or packet['known_date_max']>=signal_date
                or 'signal_date' in packet or 'calibration_checksum' in packet):
            raise ValueError('l4_sealed_calibration_artifact_missing_or_invalid')
        dated={**{k:v for k,v in packet.items() if k!='checksum'},
               'calibration_checksum':expected,'signal_date':signal_date}
        dated['checksum']=digest(dated)
        result[runtime_key]=dated
    return result


def calibrate_trade_uncertainty(records, *, model_checksum, symbols, as_of, minimum_dates, source_reference):
    """Summarize actual held-out errors; no model fitting or seed dispersion."""
    date.fromisoformat(as_of)
    if type(minimum_dates) is not int or minimum_dates<1 or not source_reference:
        raise ValueError('l4_uncertainty_calibration_configuration_invalid')
    by_date={};seen=set()
    for row in records:
        key=(row['symbol'],row['prediction_date'])
        if (key in seen or row.get('checksum')!=digest({k:v for k,v in row.items() if k!='checksum'})
                or row.get('model_checksum')!=model_checksum or row.get('horizon_sessions')!=5
                or row.get('return_semantic')!='canonical_adjusted_five_session_gross_decimal'
                or not row['training_label_known_max']<row['prediction_date']<row['label_end_date']<=row['known_date']<as_of
                or not row.get('prediction_source') or not row.get('label_source')):
            raise ValueError('l4_uncertainty_observation_lineage_invalid')
        for field in ('training_label_known_max','prediction_date','label_end_date','known_date'):date.fromisoformat(row[field])
        values=np.asarray([row['expected_return_gross'],row['actual_return_gross']],float)
        if not np.isfinite(values).all():raise ValueError('l4_uncertainty_observation_nonfinite')
        seen.add(key);by_date.setdefault(row['prediction_date'],[]).append(row)
    chosen=[];end=None
    for day,cohort in sorted(by_date.items()):
        if end is not None and day<end:continue
        chosen.extend(cohort);end=max(r['label_end_date'] for r in cohort)
    errors={};counts={}
    for symbol in symbols:
        rows=[r for r in chosen if r['symbol']==symbol]
        if len(rows)<minimum_dates:raise ValueError('l4_uncertainty_independent_coverage_insufficient:'+symbol)
        counts[symbol]=len(rows)
        errors[symbol]=float(np.mean([abs(r['expected_return_gross']-r['actual_return_gross']) for r in rows]))
    if not errors:raise ValueError('l4_uncertainty_calibration_empty')
    packet={'schema_version':'l4-oos-trade-uncertainty-v1','model_checksum':model_checksum,
        'horizon_sessions':5,'known_date_max':max(r['known_date'] for r in chosen),
        'independent_dates':min(counts.values()),'independent_dates_by_symbol':counts,
        'status':'validated_oos','source_reference':source_reference,'source_records_checksum':digest(records),
        'method':'mean_absolute_heldout_error_disjoint_label_windows',
        'absolute_return_error_by_symbol':errors}
    packet['checksum']=digest(packet)
    return packet


def calibrate_execution_cost(records, *, symbols, as_of, minimum_observations, source_reference, max_quote_age_ms):
    """Additional adverse slippage only; existing commission/tax remain separate."""
    from datetime import datetime,timezone
    date.fromisoformat(as_of)
    if (type(minimum_observations) is not int or minimum_observations<1 or not source_reference
            or type(max_quote_age_ms) is not int or max_quote_age_ms<1):
        raise ValueError('l4_execution_calibration_configuration_invalid')
    costs={};seen=set();days=[]
    for row in records:
        key=row.get('execution_id')
        if (not key or key in seen or row.get('checksum')!=digest({k:v for k,v in row.items() if k!='checksum'})
                or row.get('side') not in ('buy','sell') or not row.get('execution_source') or not row.get('quote_source')
                or not row['known_date']<as_of):
            raise ValueError('l4_execution_observation_lineage_invalid')
        date.fromisoformat(row['known_date'])
        at=datetime.fromisoformat(row['executed_at'].replace('Z','+00:00'))
        quote=datetime.fromisoformat(row['quote_observed_at'].replace('Z','+00:00'))
        if (at.tzinfo is None or quote.tzinfo is None or not 0<=(at-quote).total_seconds()*1000<=max_quote_age_ms
                or at.astimezone(timezone.utc).date().isoformat()>row['known_date']):
            raise ValueError('l4_execution_quote_not_point_in_time')
        price=float(row['fill_price']);reference=float(row['arrival_mid_price'])
        if not np.isfinite([price,reference]).all() or min(price,reference)<=0:
            raise ValueError('l4_execution_observation_price_invalid')
        seen.add(key);days.append(row['known_date'])
        adverse=(price/reference-1)*(1 if row['side']=='buy' else -1)
        costs.setdefault((row['symbol'],row['side']),[]).append(max(0.,adverse))
    packet={'schema_version':'l4-observed-execution-cost-v1','status':'verified_execution_receipts',
        'source_reference':source_reference,'source_records_checksum':digest(records),
        'method':'mean_adverse_fill_vs_observed_arrival_mid_excluding_commission_tax',
        'observations':len(records),'known_date_max':max(days) if days else None,'observations_by_symbol_side':{}}
    for side in ('buy','sell'):
        values={}
        for symbol in symbols:
            observations=costs.get((symbol,side),[])
            if len(observations)<minimum_observations:
                raise ValueError('l4_execution_observed_coverage_insufficient:'+symbol+':'+side)
            values[symbol]=float(np.mean(observations))
            packet['observations_by_symbol_side'][symbol+':'+side]=len(observations)
        packet['additional_'+side+'_cost_by_symbol']=values
    if not symbols:raise ValueError('l4_execution_calibration_empty')
    packet['checksum']=digest(packet)
    return packet
