"""OPB v3 cutover warm start (F-B): replay pre-cutover days under the new L3's context.

A cutover changes the L3 identity, so the OPB context (and its evidence) starts
empty. The new bundle's walk-forward purged OOF already scored the recent
pre-cutover days with fold models that never saw them, so those days can be
replayed under the new context without leaking the full-fit model's training:

* scores: the OOF raw score of each model for that day, only from the fold whose
  test range contains the day (walk-forward, purged);
* E-hat: the bundle's hinge refit on OOF days whose labels were known strictly
  before the day (past-only, purged), so calibration never sees the day either;
* pool: the same L2 final_selection run the original plan used (L0-L2 checked
  against the frozen rank pool, no re-screening);
* holdings, risk envelope, fees, return history: the frozen day's own (paired:
  every arm starts from the old model's holdings, so arm deltas stay paired).

The artifact keeps its model checksum (context identity) but declares the warm
scorer's label horizon, so the runtime's training-after-signal guard still
holds. Rows are `cutover_warm_start` with score_source `fold_oof`; selection
admits them only under KV `cutover_warm_start.enabled`, newest
`max_observations` days only. Research evidence only: never a live plan.
"""
from __future__ import annotations

from bisect import bisect_right
from copy import deepcopy
from datetime import date, timedelta
import logging

import numpy as np

from services.r33_crossfit_serving import fit_hinge, hinge_value
from services.r33_ensemble import EVIDENCE_KEY, r33_artifact_id, validate_ensemble
from services.r33_isotonic_calibration import checksum, pool_scores
from services.r33_rank_pool import (IDENTITY_FIELDS, POOL_SOURCE, SNAPSHOT_SCHEMA, _evidence, _matrix, _outside_z,
                                    validate_rank_pool)

logger = logging.getLogger(__name__)

WARM_SCHEMA = 'l4-opb-cutover-warm-start-v1'
EHAT_SOURCE = 'past_only_purged_hinge_v1'
WARM_RISK_SOURCE = 'warm_rebuilt_canonical'
WARM_INPUT_FP_SCHEMA = 'l4-opb-warm-input-fp-v1'
_WARM_RISK_BIND_CHUNK = 60
_CROSS_SECTIONAL_MANIFEST_FAMILIES = {
    'ExtraTrees': ('tree_result', 'ExtraTrees'),
    'LightGBM': ('tree_result', 'LightGBM'),
    'TabM': ('TabM_result', None),
    'GNN': ('GNN_result', None),
    'ALSTM': ('ALSTM_result', None),
}
_SEQUENCE_MANIFEST_FAMILIES = {
    'TimeXer': 'TimeXer_result',
    'PatchTST': 'PatchTST_result',
    'iTransformer': 'iTransformer_result',
}
_NF_MANIFEST_FAMILIES = frozenset({'PatchTST', 'iTransformer'})


def _is_iso_date(value) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _family_split_label_known_max(
    split,
    *,
    allow_sequence_purged_method: bool = False,
    horizon: int = 5,
    require_nf_complete_horizon: bool = False,
) -> str | None:
    """Return attested ISO label_known_max from a family split metadata dict, or None (fail-closed)."""
    if not isinstance(split, dict):
        return None
    known = split.get('train_label_known_max')
    if known is None and allow_sequence_purged_method:
        known = split.get('training_label_known_max')
    if not _is_iso_date(known):
        return None
    purge_method = split.get('purge_method')
    if purge_method is not None:
        return known if purge_method == 'actual_label_known_date' else None
    if allow_sequence_purged_method:
        purge_horizon = split.get('purge_horizon')
        nf_ok = (not require_nf_complete_horizon) or (split.get('nf_require_complete_horizon') is True)
        if (split.get('method') == 'outer_train_fixed_dense_test_purged_rank_ic'
                and split.get('refit_inside_test') is False
                and type(purge_horizon) is int
                and purge_horizon == int(horizon)
                and nf_ok):
            return known
    return None


def extract_window_label_known_max(window: dict, *, model_set=None, horizon: int = 5) -> str | None:
    """Extract max(family train_label_known_max) for one OOF manifest window, or None (fail-closed).

    Cross-sectional families require `purge_method == 'actual_label_known_date'` and ISO
    `train_label_known_max`. Sequence/NF families (TimeXer/PatchTST/iTransformer) accept either
    that exact `purge_method` or their purged outer-train attestation (`refit_inside_test=False`,
    `purge_horizon == horizon`, `method='outer_train_fixed_dense_test_purged_rank_ic'`, plus
    `nf_require_complete_horizon=True` for NF families PatchTST/iTransformer). Any missing or
    non-conforming family returns None so `fold_trained_before` falls back to `train_end + horizon`.
    """
    if not isinstance(window, dict):
        return None
    # Explicit simplified `families` mapping (used in synthetic manifests / unit tests).
    if isinstance(window.get('families'), dict):
        fams = window['families']
        if not fams:
            return None
        dates = []
        for meta in fams.values():
            known = _family_split_label_known_max(meta, allow_sequence_purged_method=False, horizon=horizon)
            if known is None:
                return None
            dates.append(known)
        return max(dates)
    models = list(model_set or ())
    if not models:
        return None
    dates = []
    for name in models:
        if name in _CROSS_SECTIONAL_MANIFEST_FAMILIES:
            res_key, tree_model = _CROSS_SECTIONAL_MANIFEST_FAMILIES[name]
            res = window.get(res_key)
            if not isinstance(res, dict):
                return None
            if tree_model is not None:
                split = (((res.get('artifact_registrations') or {}).get(tree_model) or {})
                         .get('metadata') or {}).get('validation_split')
            else:
                split = ((res.get('oof_artifact') or {}).get('split_metadata')
                         or (res.get('metadata') or {}).get('validation_split'))
            known = _family_split_label_known_max(split, allow_sequence_purged_method=False, horizon=horizon)
            if known is None:
                return None
            dates.append(known)
        elif name in _SEQUENCE_MANIFEST_FAMILIES:
            res = window.get(_SEQUENCE_MANIFEST_FAMILIES[name])
            if not isinstance(res, dict):
                return None
            split = (res.get('oof_artifact') or {}).get('split_metadata')
            known = _family_split_label_known_max(
                split,
                allow_sequence_purged_method=True,
                horizon=horizon,
                require_nf_complete_horizon=(name in _NF_MANIFEST_FAMILIES),
            )
            if known is None:
                return None
            dates.append(known)
        else:
            return None
    return max(dates) if dates else None


def _load_verified_oof_checks_fold_max(bundle: dict, manifest: dict, roster_models, *, bucket) -> dict[str, str] | None:
    """Read SHA-256-verified `bundle.oof_checks` fold receipts for `roster_models` (covers challengers)."""
    import hashlib
    import json
    checks_ref = bundle.get('oof_checks') if isinstance(bundle, dict) else None
    if not isinstance(checks_ref, dict) or not checks_ref.get('path') or not checks_ref.get('checksum'):
        return None
    try:
        raw = bucket.blob(str(checks_ref['path'])).download_as_bytes()
    except Exception:
        return None
    if hashlib.sha256(raw).hexdigest() != str(checks_ref['checksum']):
        return None
    try:
        report = json.loads(raw)
    except Exception:
        return None
    if report.get('manifest_checksum') != manifest.get('manifest_checksum'):
        return None
    if (((report.get('result') or {}).get('checks') or {}).get('leakage') or {}).get('passed') is not True:
        return None
    required = list(roster_models or ())
    if not required:
        return None
    out: dict[str, str] = {}
    for receipt in report.get('fold_receipts') or []:
        if not isinstance(receipt, dict):
            continue
        fid = str(receipt.get('fold_id') or '')
        per_model = receipt.get('per_model')
        if not fid or not isinstance(per_model, dict):
            continue
        vals = [per_model.get(m) for m in required]
        if all(_is_iso_date(v) for v in vals):
            out[fid] = max(vals)
    return out


def warm_input_fingerprint(*, context_identity: str, frozen_plan_digest: str,
                           risk_evidence_checksum: str, fold_label_known: str | None) -> str:
    """Deterministic fingerprint of every input that determines one warm day's replay outcome."""
    return checksum({
        'schema_version': WARM_INPUT_FP_SCHEMA,
        'context_identity': str(context_identity),
        'frozen_plan_digest': str(frozen_plan_digest),
        'risk_evidence_checksum': str(risk_evidence_checksum),
        'fold_label_known': fold_label_known,
    })


def fold_label_known_value(windows, fold_ids, table) -> str:
    """Deterministic string describing the fold label-known bound applied to `fold_ids`."""
    horizon = table['horizon'] if isinstance(table, dict) and 'horizon' in table else None
    parts = []
    for fold in sorted(set(fold_ids)):
        w = windows.get(fold) or {}
        actual = w.get('train_label_known_max')
        attested = (w.get('label_known_attested') is True or w.get('purge_method') == 'actual_label_known_date')
        if attested and _is_iso_date(actual):
            parts.append(f'{fold}:attested:{actual}')
        else:
            parts.append(f"{fold}:fallback:{w.get('train_end', '')}+h{horizon}")
    return ','.join(parts) if parts else 'none'


def fold_scores(oof_rows, day, windows, models):
    """{symbol: {model: raw}} for `day`, each from the fold whose test range holds the day.

    oof_rows: dicts with prediction_date, symbol, model_name, raw_score, fold_id.
    windows: {fold_id: {'train_end', 'test_start', 'test_end'}}. A day scored by a
    fold that does not test it, or that trained on or after it, fails closed (see
    fold_trained_before for the label-horizon purge).
    """
    scores = {}
    for row in oof_rows:
        if row['prediction_date'] != day or row['model_name'] not in models:
            continue
        window = windows.get(row['fold_id'])
        if (window is None or not window['train_end'] < window['test_start'] <= day <= window['test_end']):
            raise ValueError('l4_opb_warm_start_fold_not_out_of_sample:' + str(row['fold_id']))
        value = float(row['raw_score'])
        if not np.isfinite(value):
            continue
        cell = scores.setdefault(str(row['symbol']), {})
        if row['model_name'] in cell and cell[row['model_name']] != value:
            raise ValueError('l4_opb_warm_start_duplicate_score')
        cell[row['model_name']] = value
    return scores


def fold_trained_before(windows, fold_ids, day, table):
    """Every fold used for `day` saw labels known strictly before it.

    Uses the manifest's attested `train_label_known_max` when every family/model in the fold
    was explicitly label-purged; otherwise fails closed to `index(train_end) + horizon < index(day)`.
    """
    index, horizon = table['calendar_index'], table['horizon']
    calendar = sorted(index, key=index.get)
    for fold in fold_ids:
        window = windows[fold]
        actual_known = window.get('train_label_known_max')
        attested = (window.get('label_known_attested') is True
                    or window.get('purge_method') == 'actual_label_known_date')
        if attested and _is_iso_date(actual_known):
            if not actual_known < day:
                raise ValueError('l4_opb_warm_start_fold_labels_not_before_day:' + str(fold))
            continue
        end = window['train_end']
        # A train end before the OOF calendar: its labels are known within `horizon`
        # sessions of the calendar start at the latest.
        if end < calendar[0]:
            known = horizon - 1
        else:
            # Last OOF session on or before the train end (it may be a holiday).
            known = index[calendar[bisect_right(calendar, end) - 1]] + horizon
        if not known < index[day]:
            raise ValueError('l4_opb_warm_start_fold_labels_not_before_day:' + str(fold))


def past_only_curve(table, day):
    """Hinge refit on OOF days whose labels were known strictly before `day`."""
    index, horizon = table['calendar_index'], table['horizon']
    if day not in index:
        raise ValueError('l4_opb_warm_start_day_outside_oof_calendar')
    train = sorted(d for d in table['day_rows'] if index[d] + horizon < index[day])
    curve, _ = fit_hinge(table, train)
    calendar = sorted(index, key=index.get)
    known = index[train[-1]] + horizon
    if known >= len(calendar):
        raise ValueError('l4_opb_warm_start_label_date_outside_calendar')
    return curve, {'estimator': EHAT_SOURCE, 'train_days': len(train), 'train_first': train[0],
                   'train_last': train[-1], 'label_known_date': calendar[known]}


def warm_rank_pool(*, day, scores, pool, holdings, ensemble, l3_identity, curve, ehat_receipt,
                   scheme_curves=None):
    """An attested rank pool for `day` from fold scores and the past-only hinge.

    Same construction as r33_rank_pool.build_rank_pool (pool z, insertion z for
    held names outside the pool, equal-weight score); only the raw scores and the
    E-hat curve differ, and the snapshot says so in `warm_start`.
    When `scheme_curves` (`{scheme: (curve, ehat_receipt)}`) is provided (SPEC §8 #7 / F4),
    each weighting scheme uses its OWN past-only purged hinge curve and stores it under
    `snapshot['weighting_schemes'][scheme]` with `ehat_source=EHAT_SOURCE`.
    pool: (sorted members, receipt) from r33_rank_pool.load_serving_pool.
    """
    symbols, receipt = pool
    validate_ensemble(ensemble)
    if any(l3_identity.get(k) != ensemble.get(k) for k in IDENTITY_FIELDS):
        raise ValueError('l4_opb_warm_start_l3_identity_mismatch')
    if receipt.get('source') != POOL_SOURCE or receipt.get('signal_date') != day:
        raise ValueError('l4_opb_warm_start_pool_contract_mismatch')
    calibration = ensemble['serving_calibration']
    variant, models = calibration['variant'], tuple(ensemble['model_order'])
    in_pool, held = set(symbols), set(holdings)
    outside = sorted(held - in_pool)
    scored = [s for s in symbols if scores.get(s)]
    if not scored:
        raise ValueError('l4_opb_warm_start_no_scored_rows')
    pool_raw, pool_available = _matrix([scores[s] for s in scored], models)
    score, z, uninformative = pool_scores(pool_raw, pool_available, variant=variant, models=models)
    out_scored = [s for s in outside if scores.get(s)]
    out_raw, out_available = _matrix([scores[s] for s in out_scored], models)
    out_z = _outside_z(pool_raw, pool_available, out_raw, out_available, uninformative, models)
    out_score = out_z.sum(axis=1) / len(models)
    if variant == 'mean_z_restandardized' and len(out_scored):
        plain = z.sum(axis=1) / len(models)
        out_score = (out_score - plain.mean()) / plain.std()
    ehat = hinge_value(curve, np.r_[score, out_score])
    computed = {s: (z[i], pool_available[i], score[i], ehat[i]) for i, s in enumerate(scored)}
    computed.update({s: (out_z[i], out_available[i], out_score[i], ehat[len(scored) + i])
                     for i, s in enumerate(out_scored)})
    pool_checksum = checksum({'signal_date': day, 'screener_run_id': receipt['screener_run_id'],
                              'membership_sha256': receipt['membership_sha256']})
    calibration_checksum = calibration['payload_checksum']
    rows, evidence = [], {}
    all_symbols = sorted(in_pool | set(outside))
    for symbol in all_symbols:
        if symbol in computed:
            zs, avail, value, expected = computed[symbol]
            row = dict(z={m: float(zs[i]) for i, m in enumerate(models)},
                       available={m: bool(avail[i]) for i, m in enumerate(models)},
                       score=float(value), expected_excess=float(expected), unscored_reason=None)
        else:
            row = dict(z={m: 0.0 for m in models}, available={m: False for m in models},
                       score=None, expected_excess=None, unscored_reason='fold_oof_missing')
        row.update(symbol=symbol, role='pool' if symbol in in_pool else 'holding_outside_pool', held=symbol in held)
        rows.append(row)
        evidence[symbol] = _evidence(row, signal_date=day, pool_checksum=pool_checksum,
                                     calibration_checksum=calibration_checksum)
    snapshot = dict(
        schema_version=SNAPSHOT_SCHEMA, signal_date=day, screener_run_id=receipt['screener_run_id'],
        pool_source=POOL_SOURCE, pool_membership_sha256=receipt['membership_sha256'], pool_checksum=pool_checksum,
        l3_identity=dict(l3_identity), model_order=list(models), variant=variant,
        calibration_checksum=calibration_checksum,
        source_calibration_checksum=ensemble['source_bundle']['source_calibration_checksum'],
        rows=rows, uninformative_models=list(uninformative),
        coverage=dict(pool_rows=len(symbols), pool_scored_rows=len(scored), holdings_outside_pool=len(outside),
                      by_model={m: int(pool_available[:, i].sum()) for i, m in enumerate(models)},
                      unscored={r['symbol']: r['unscored_reason'] for r in rows if r['unscored_reason']}),
        warm_start=dict(schema_version=WARM_SCHEMA, score_source='fold_oof', ehat=dict(ehat_receipt, curve=curve)),
        predictions_checksum=checksum(evidence))
    if scheme_curves:
        from services.r33_isotonic_calibration import family_equal_weights
        from services.r33_rank_pool import _is_scheme_data_unavailable
        weighting_schemes = {}
        for scheme, pair in sorted(scheme_curves.items()):
            if scheme != 'family_equal':
                raise ValueError('l4_opb_warm_start_score_weighting_unknown:' + str(scheme))
            weights = family_equal_weights(models)
            if pair is None:
                weighting_schemes[scheme] = {
                    'score_weighting': scheme,
                    'available': False,
                    'unavailable_reason': 'past_only_curve_unavailable',
                    'ehat_source': EHAT_SOURCE,
                    'weights': {m: float(weights[i]) for i, m in enumerate(models)},
                    'calibration_checksum': None,
                    'rows': {},
                }
                continue
            s_curve, s_receipt = pair
            w_vec = np.asarray(weights, dtype=float)
            s_ehat_meta = dict(s_receipt, curve=s_curve)
            s_cal_cs = checksum(s_ehat_meta)
            try:
                s_score, _, _ = pool_scores(pool_raw, pool_available, variant=variant, models=models,
                                            weights=w_vec, require_all_families=True)
                s_out = out_z @ w_vec
                if variant == 'mean_z_restandardized' and len(out_scored):
                    plain_s = z @ w_vec
                    spread_s = plain_s.std()
                    if not spread_s > 0:
                        raise ValueError('r33_pool_no_score_dispersion')
                    s_out = (s_out - plain_s.mean()) / spread_s
            except ValueError as exc:
                if not _is_scheme_data_unavailable(exc):
                    raise
                weighting_schemes[scheme] = {
                    'score_weighting': scheme,
                    'available': False,
                    'unavailable_reason': str(exc),
                    'ehat_source': EHAT_SOURCE,
                    'ehat': s_ehat_meta,
                    'weights': {m: float(weights[i]) for i, m in enumerate(models)},
                    'calibration_checksum': s_cal_cs,
                    'rows': {},
                }
                continue
            s_ehat = hinge_value(s_curve, np.r_[s_score, s_out])
            s_comp = {s: (float(s_score[i]), float(s_ehat[i])) for i, s in enumerate(scored)}
            s_comp.update({s: (float(s_out[i]), float(s_ehat[len(scored) + i])) for i, s in enumerate(out_scored)})
            weighting_schemes[scheme] = {
                'score_weighting': scheme,
                'available': True,
                'unavailable_reason': None,
                'ehat_source': EHAT_SOURCE,
                'ehat': s_ehat_meta,
                'weights': {m: float(weights[i]) for i, m in enumerate(models)},
                'calibration_checksum': s_cal_cs,
                'rows': {
                    s: ({'score': s_comp[s][0], 'expected_excess': s_comp[s][1]}
                        if s in s_comp else {'score': None, 'expected_excess': None})
                    for s in all_symbols
                },
            }
        snapshot['weighting_schemes'] = weighting_schemes
    snapshot['checksum'] = checksum(snapshot)
    return validate_rank_pool(snapshot), evidence


def warm_artifact(bundle, *, day, label_known_max):
    """The new bundle declaring the warm scorer's label horizon (model checksum unchanged)."""
    if not date.fromisoformat(label_known_max) < date.fromisoformat(day):
        raise ValueError('l4_opb_warm_start_labels_not_before_day')
    return {**deepcopy(bundle), 'training_label_known_max': label_known_max}


def redecide_extreme_vol(recommendations, *, day, evidence, calibration, alpha_policy, round_trip_cost):
    """The frozen day's extreme-vol skips under the E* gate, as live serving decides them (plan A).

    The frozen skip came from the rule in force that day; the warm day is judged by the new L3's
    gate at the day's own signal date (alpha_framework.build_risk_overlay: skip unless admitted,
    and always for low liquidity). That gate's OOF labels run past every warm day, so decide
    blocks it (labels_not_before_signal) and every extreme-vol name is skipped: a gate is never
    used on a day its labels did not precede. Returns the view attached to the predictions."""
    from services.l4_extreme_vol_admission import decide, policy_params_or_none, serving_view
    view = serving_view(calibration, round_trip_cost=round_trip_cost, signal_date=day)
    params = policy_params_or_none(alpha_policy)
    for row in recommendations:
        overlay = (row.get('alpha_context') or {}).get('risk_overlay') if isinstance(row, dict) else None
        if not isinstance(overlay, dict) or overlay.get('volatility_level') != 'extreme':
            continue
        record = decide(view, ehat=(evidence.get(row.get('symbol')) or {}).get('expected_excess'),
                        policy_params=params)
        overlay['extreme_vol_admission'] = record
        overlay['skip'] = overlay.get('liquidity_level') == 'low' or record['status'] != 'admitted'
    return view


# Calendar days of volume read per warm day: 20 sessions plus the longest TW closure (Lunar New Year).
WARM_LIQUIDITY_CALENDAR_DAYS = 60
_WARM_BIND_CHUNK = 90


def load_pool_volumes(market_query, symbols, *, day) -> list[dict]:
    """The pool's FinLab volumes for the sessions up to the day, as payloads for build_liquidity_pool
    (one per symbol, in order). PK (stock_id, date, source) range reads, no scan."""
    start = (date.fromisoformat(day) - timedelta(days=WARM_LIQUIDITY_CALENDAR_DAYS)).isoformat()
    bars: dict[str, list[dict]] = {symbol: [] for symbol in symbols}
    ordered = list(symbols)
    for i in range(0, len(ordered), _WARM_BIND_CHUNK):
        chunk = ordered[i:i + _WARM_BIND_CHUNK]
        rows = market_query(
            "SELECT stock_id, date, volume FROM canonical_market_daily WHERE stock_id IN ("
            + ",".join("?" * len(chunk)) + ") AND source='finlab.price' AND date>=? AND date<=? ORDER BY stock_id, date",
            [*chunk, start, day])
        for row in rows:
            if str(row['stock_id']) in bars:
                bars[str(row['stock_id'])].append({'date': str(row['date'])[:10], 'volume': row.get('volume')})
    return [{'symbol': symbol, 'prices': bars[symbol]} for symbol in ordered]


def redecide_liquidity(recommendations, *, day, pool_symbols, payloads, alpha_policy):
    """The frozen day's low-liquidity skips under the relative ban, as live decides them (overlay A):
    lots20 below liquidityPoolMedianRatio x the median of the day's scored pool (pool_symbols, the
    frozen run's members with a warm score; payloads from load_pool_volumes). A name that was low only under the
    retired absolute rule goes back to thin / normal on its frozen 1280-row median volume.
    Level, penalty and flags follow alpha_framework.liquidity_tier; the rest of the frozen
    alpha_context (score, confidence, sizing) stays the frozen day's, and L4 reads only skip."""
    from services.alpha_framework import (LIQUIDITY_FLAGS, build_liquidity_pool, liquidity_gate, liquidity_tier,
                                          normalize_alpha_policy)
    overlay_policy = normalize_alpha_policy(alpha_policy)['risk_overlay']
    tier_penalty = {'low': overlay_policy['low_liquidity_penalty'], 'thin': overlay_policy['thin_liquidity_penalty']}
    by_symbol = {p['symbol']: p for p in payloads}
    pool = build_liquidity_pool([by_symbol.get(s) for s in pool_symbols], signal_date=day)
    for row in recommendations:
        overlay = (row.get('alpha_context') or {}).get('risk_overlay') if isinstance(row, dict) else None
        if not isinstance(overlay, dict):
            continue
        gate = liquidity_gate(by_symbol.get(row.get('symbol')), pool, overlay_policy['liquidity_pool_median_ratio'])
        overlay['liquidity_gate'] = gate
        before = overlay.get('liquidity_level')
        median_volume = (overlay.get('liquidity_detail') or {}).get('median_volume')
        if gate['status'] == 'admitted' and before in ('thin', 'normal') and not isinstance(median_volume, (int, float)):
            # No frozen detail: keep its tier.
            median_volume = 0.0 if before == 'thin' else float(overlay_policy['liquidity_thin_volume'])
        level, penalty, flag = liquidity_tier(gate, median_volume, overlay_policy)
        # Penalty and flags as live sets them: the frozen tier's share swapped for the new one's,
        # the liquidity flag kept in live's place (after the volatility flags).
        flags = list(overlay.get('flags') or [])
        tier_flags = {f for f in LIQUIDITY_FLAGS.values() if f}
        at = next((i for i, f in enumerate(flags) if f in tier_flags),
                  next((i for i, f in enumerate(flags) if f in ('extended_above_fair_value', 'fragile_structure')),
                       len(flags)))
        flags = [f for f in flags if f not in tier_flags]
        if flag:
            flags.insert(min(at, len(flags)), flag)
        overlay['flags'] = flags
        overlay['penalty'] = round(float(overlay.get('penalty') or 0.0) - tier_penalty.get(before, 0.0) + penalty, 2)
        overlay['liquidity_level'] = level
        record = overlay.get('extreme_vol_admission')
        overlay['skip'] = overlay['liquidity_level'] == 'low' or (
            overlay.get('volatility_level') == 'extreme'
            and not (isinstance(record, dict) and record.get('status') == 'admitted'))
    return pool


def _is_r33_identity(l3_identity) -> bool:
    """True when `l3_identity` is an R33 roster identity (same derivation as ensemble_v2/paired_nav)."""
    return (isinstance(l3_identity, dict)
            and bool(l3_identity.get('cohort_id'))
            and bool(l3_identity.get('payload_checksum'))
            and l3_identity.get('artifact_id') == r33_artifact_id(l3_identity))


def load_latest_pool(ops_query, day: str) -> tuple[list[str], dict]:
    """Latest final_selection L2 pool for `day` (same latest-(created_at, run_id) rule as load_l2_pool)."""
    from services.r33_calibration_job import load_l2_pool
    seen: list[dict] = []

    def recording(sql, params):
        rows = ops_query(sql, params)
        seen.extend(rows)
        return rows

    pool, receipt = load_l2_pool(recording, start=day, end=day)
    members = pool.get(day)
    if not members:
        raise ValueError('r33_rank_pool_empty')
    latest = max((str(r['created_at']), str(r['run_id'])) for r in seen if r['date'] == day)[1]
    return sorted(members), dict(receipt, signal_date=day, screener_run_id=latest)


def load_canonical_risk_payloads(market_query, symbols, *, day, lookback, proxy=None) -> list[dict]:
    """Read [day - (lookback + 1) sessions, day] adj_close from canonical_market_daily (finlab.price > rotc_price).

    Two PK-indexed range reads (no table scan):
      1. market proxy calendar window (`lookback + 1` sessions <= `day`) -> `start_date`;
      2. chunked IN-list range read on `(stock_id, date, source)` for `[start_date, day]`.
    Missing prices stay absent (None); never forward-fills or bridges across gaps.
    """
    from services.l4_opb_selection import MARKET_PROXY_DEFAULT
    proxy = MARKET_PROXY_DEFAULT if proxy is None else proxy
    date.fromisoformat(day)
    if type(lookback) is not int or not 20 <= lookback <= 504:
        raise ValueError('l4_opb_warm_start_risk_lookback_invalid')
    cal_rows = market_query(
        "SELECT date FROM canonical_market_daily WHERE stock_id=? AND source='finlab.price' "
        "AND date<=? ORDER BY date DESC LIMIT ?",
        [proxy, day, lookback + 1],
    )
    cal_dates = sorted({str(r['date'])[:10] for r in cal_rows if r.get('date')})
    if len(cal_dates) < 21:
        raise ValueError('l4_opb_warm_start_risk_calendar_insufficient')
    start_date = cal_dates[0]
    ordered = sorted(set(symbols))
    best: dict[tuple[str, str], tuple[int, float | None]] = {}
    for i in range(0, len(ordered), _WARM_RISK_BIND_CHUNK):
        chunk = ordered[i:i + _WARM_RISK_BIND_CHUNK]
        marks = ','.join('?' for _ in chunk)
        rows = market_query(
            f"SELECT stock_id, date, source, adj_close FROM canonical_market_daily "
            f"WHERE stock_id IN ({marks}) AND date>=? AND date<=? "
            f"AND source IN ('finlab.price','finlab.rotc_price') ORDER BY stock_id, date",
            [*chunk, start_date, day],
        )
        for row in rows:
            sym = str(row['stock_id'])
            d = str(row['date'])[:10]
            if d < start_date or d > day:
                continue
            src = str(row.get('source') or '')
            if src == 'finlab.price':
                prio = 0
            elif src == 'finlab.rotc_price':
                prio = 1
            else:
                continue
            raw = row.get('adj_close')
            try:
                val = float(raw) if raw is not None else float('nan')
            except (TypeError, ValueError):
                val = float('nan')
            clean = val if np.isfinite(val) and val > 0 else None
            key = (sym, d)
            prev = best.get(key)
            if prev is None or prio < prev[0] or (prio == prev[0] and prev[1] is None and clean is not None):
                best[key] = (prio, clean)
            elif prio == prev[0] and clean is not None and prev[1] is not None and abs(prev[1] - clean) > 1e-12:
                raise ValueError('l4_opb_warm_start_conflicting_risk_price')
    by_sym: dict[str, dict[str, float | None]] = {s: {} for s in ordered}
    for (sym, d), (_, val) in best.items():
        if sym in by_sym:
            by_sym[sym][d] = val
    cal_set = set(cal_dates)
    return [
        {'symbol': s, 'prices': [{'date': d, 'adj_close': by_sym[s].get(d)} for d in sorted(cal_set | set(by_sym[s]))]}
        for s in ordered
    ]


def rebuild_five_session_risk_evidence(market_query, symbols, *, day, lookback, minimum_windows, proxy=None):
    """Rebuild five-session measured covariance from current D1 canonical prices via unmodified owners."""
    from services.l4_dated_risk import build_dated_risk
    from services.l4_execution_evidence import measured_five_session_covariance
    ordered = sorted(set(symbols))
    payloads = load_canonical_risk_payloads(market_query, ordered, day=day, lookback=lookback, proxy=proxy)
    packet = build_dated_risk(payloads, signal_date=day, lookback=lookback)
    try:
        evidence = measured_five_session_covariance(packet, ordered, minimum_windows)
    except Exception as exc:
        setattr(exc, 'warm_risk_evidence_checksum', packet['checksum'])
        setattr(exc, 'warm_risk_source', WARM_RISK_SOURCE)
        raise
    return packet, evidence


def frozen_override(*, day, scores, pool=None, ensemble, l3_identity, curve, ehat_receipt, alpha_policy=None,
                    round_trip_cost=None, market_query=None, load_pool=None, load_latest=None,
                    risk_lookback=None, minimum_covariance_windows=None, market_proxy=None,
                    scheme_curves=None):
    """runtime/recommendations of the frozen day -> the same day under the new L3.

    The rank pool is built against the frozen day's own holdings, and the frozen
    plan's rank pool must come from the same L2 run (no re-screening). Extreme-vol
    skips are re-decided under the new L3's E* gate (alpha_policy: trading:config
    alphaFramework after the switch; round_trip_cost from its fees), and low-liquidity
    skips under the relative ban over that L2 pool (market_query reads its volumes).
    When `risk_lookback` and `minimum_covariance_windows` are supplied (live v3 matched-horizon
    policies), five-session measured risk evidence is rebuilt from current D1 `canonical_market_daily`
    through unmodified `build_dated_risk` and `measured_five_session_covariance` and injected into
    `runtime['five_session_risk_evidence']` without forward filling or gap bridging.
    `load_pool(screener_run_id)` instead of `pool` loads that run from the frozen runtime
    itself, so the day's snapshot is read once (by the replay), not once more for the run id.
    For pre-R33 days (frozen runtime lacks `r33_rank_pool` and `l3_identity` is not R33),
    `load_latest()` loads the day's latest final_selection L2 pool and proves strict set
    equality (`universe == members`) without relaxing R33 or leakage guards."""
    if market_query is None:
        raise ValueError('l4_opb_warm_start_liquidity_volumes_unavailable')
    if (pool is None) == (load_pool is None and load_latest is None):
        raise ValueError('l4_opb_warm_start_pool_source_invalid')

    def apply(runtime, recommendations):
        apply.pool_proof = None
        apply.risk_source = None
        apply.risk_evidence_checksum = None
        frozen_pool = runtime.get('r33_rank_pool')
        if frozen_pool is None and not _is_r33_identity(runtime.get('l3_identity')):
            if runtime.get('signal_date') != day:
                raise ValueError('l4_opb_warm_start_l2_pool_mismatch')
            active_pool = pool
            if active_pool is None:
                if load_latest is None:
                    raise ValueError('l4_opb_warm_start_l2_pool_mismatch')
                active_pool = load_latest()
            if any(not isinstance(r, dict) or not r.get('symbol') for r in recommendations):
                raise ValueError('l4_opb_warm_start_l2_pool_mismatch')
            members = set(active_pool[0])
            universe = {r['symbol'] for r in recommendations}
            if universe != members:
                raise ValueError('l4_opb_warm_start_l2_pool_mismatch')
            holdings = [h['symbol'] for h in runtime['account']['holdings']]
            snapshot, evidence = warm_rank_pool(day=day, scores=scores, pool=active_pool, holdings=holdings,
                                                ensemble=ensemble, l3_identity=l3_identity, curve=curve,
                                                ehat_receipt=ehat_receipt, scheme_curves=scheme_curves)
            pool_proof = 'membership_match'
        else:
            active_pool = pool
            if active_pool is None:
                run_id = (frozen_pool or {}).get('screener_run_id')
                if not run_id or load_pool is None:
                    raise ValueError('l4_opb_warm_start_l2_pool_mismatch')
                active_pool = load_pool(run_id)
            holdings = [h['symbol'] for h in runtime['account']['holdings']]
            snapshot, evidence = warm_rank_pool(day=day, scores=scores, pool=active_pool, holdings=holdings,
                                                ensemble=ensemble, l3_identity=l3_identity, curve=curve,
                                                ehat_receipt=ehat_receipt, scheme_curves=scheme_curves)
            fp = frozen_pool or {}
            if (runtime['signal_date'] != day or fp.get('screener_run_id') != snapshot['screener_run_id']
                    or fp.get('pool_membership_sha256') != snapshot['pool_membership_sha256']):
                raise ValueError('l4_opb_warm_start_l2_pool_mismatch')
            pool_proof = 'recorded_run'
        predictions = {}
        for symbol, prediction in (runtime.get('predictions') or {}).items():
            body = {k: v for k, v in (prediction or {}).items() if k != EVIDENCE_KEY}
            if symbol in evidence:
                body[EVIDENCE_KEY] = deepcopy(evidence[symbol])
            predictions[symbol] = body
        for symbol in set(evidence) - set(predictions):
            predictions[symbol] = {EVIDENCE_KEY: deepcopy(evidence[symbol])}
        # The scored pool, as live forms it (alpha_framework.liquidity_pool_member).
        from services.alpha_framework import liquidity_pool_member
        pool_symbols = [s for s in active_pool[0] if liquidity_pool_member(evidence.get(s))]
        symbols = sorted(set(pool_symbols) | {r.get('symbol') for r in recommendations if isinstance(r, dict)} - {None})
        redecide_liquidity(recommendations, day=day, pool_symbols=pool_symbols,
                           payloads=load_pool_volumes(market_query, symbols, day=day), alpha_policy=alpha_policy)
        view = redecide_extreme_vol(recommendations, day=day, evidence=evidence,
                                    calibration=ensemble['serving_calibration'], alpha_policy=alpha_policy,
                                    round_trip_cost=round_trip_cost)
        for body in predictions.values():
            body['extreme_vol_admission'] = deepcopy(view)
        validate_rank_pool(snapshot, predictions)
        out_runtime = {**runtime, 'l3_identity': dict(l3_identity), 'r33_rank_pool': snapshot,
                       'predictions': predictions}
        if risk_lookback is not None and minimum_covariance_windows is not None:
            risk_symbols = sorted(
                {r['symbol'] for r in recommendations if isinstance(r, dict) and r.get('symbol')}
                | {h['symbol'] for h in runtime['account']['holdings'] if isinstance(h, dict) and h.get('symbol')}
            )
            _, risk_evidence = rebuild_five_session_risk_evidence(
                market_query, risk_symbols, day=day, lookback=risk_lookback,
                minimum_windows=minimum_covariance_windows, proxy=market_proxy,
            )
            out_runtime['five_session_risk_evidence'] = risk_evidence
            apply.risk_source = WARM_RISK_SOURCE
            apply.risk_evidence_checksum = risk_evidence['checksum']
        apply.pool_proof = pool_proof
        return out_runtime, recommendations

    apply.pool_proof = None
    apply.risk_source = None
    apply.risk_evidence_checksum = None
    return apply


def business_date_after(cutover_signal_date):
    """The business date of the first plan under the new L3 (holds must close before it)."""
    return (date.fromisoformat(cutover_signal_date) + timedelta(days=1)).isoformat()


def hold_status(market_query, live, day, business_date, *, horizon=None):
    """None when the day's hold closed before `business_date`, else its receipt.

    `immature`: the hold's sessions are not all in the calendar yet (retry later);
    `skipped hold_not_closed_before_cutover`: the hold runs past the cutover (final).
    One indexed calendar read (canonical_market_daily PK prefix of the market proxy)."""
    from services.l4_opb_selection import HORIZON_SESSIONS, market_proxy
    span = HORIZON_SESSIONS if horizon is None else int(horizon)
    sessions = [str(r['date'])[:10] for r in market_query(
        "SELECT date FROM canonical_market_daily WHERE stock_id=? AND source='finlab.price' "
        "AND date>? ORDER BY date LIMIT ?", [market_proxy(live), day, span])]
    if len(sessions) < span:
        return {'status': 'immature', 'sessions': len(sessions)}
    if sessions[-1] >= business_date:
        # After cutover the nightly job never continues an old-L3 day, so only
        # holds that closed before the cutover are booked (complete pieces).
        return {'status': 'skipped', 'reason': 'hold_not_closed_before_cutover'}
    return None


def _exec_horizon(live, raw_config=None, exit_window=None):
    from services.l4_opb_selection import HORIZON_SESSIONS, MAX_EXIT_WINDOW, is_exec_aware_reward
    if not is_exec_aware_reward(live):
        return HORIZON_SESSIONS
    if exit_window is not None:
        return int(exit_window)
    raw_hold = ((raw_config or {}).get('exit') or {}).get('swingMaxHoldSessions')
    if type(raw_hold) is int and 0 <= raw_hold <= MAX_EXIT_WINDOW - 1:
        return raw_hold + 1
    return MAX_EXIT_WINDOW


def replay_warm_day(*, live, day, cutover_business_date, oof_rows, windows, table, ensemble, clients, pool=None,
                    load_pool=None, load_latest=None, run=None, alpha_policy=None, round_trip_cost=None,
                    raw_config=None, raw_risk_config=None, bucket=None, research_fetch=None, usage_fetch=None,
                    cli_runner=None, session_counter=None, exit_window=None, snapshot_loader=None,
                    scheme_tables=None):
    """One pre-cutover day under the new context (row_kind cutover_warm_start); see hold_status."""
    from services.l4_opb_arm_replay import replay_day_v3
    from services.l4_opb_selection import ROW_CUTOVER_WARM_START, is_exec_aware_reward, market_proxy
    exec_aware = is_exec_aware_reward(live)
    horizon = _exec_horizon(live, raw_config=raw_config, exit_window=exit_window)
    held = hold_status(clients['market'].query, live, day, cutover_business_date, horizon=horizon)
    if held is not None:
        return held
    identity = live['artifact']['l3_identity']
    models = tuple(ensemble['model_order'])
    sealed = live.get('sealedExecution') if isinstance(live.get('sealedExecution'), dict) else {}
    rebuild_risk = bool(sealed.get('require_matched_risk_horizon'))
    risk_lookback = int((live.get('constraints') or {}).get('return_history_lookback_sessions', 252)) if rebuild_risk else None
    min_cov_windows = int(sealed['minimum_covariance_windows']) if rebuild_risk else None
    proxy_sym = market_proxy(live)
    declared_schemes = sorted({
        arm['score_weighting'] for arm in (live.get('opb') or {}).get('arms') or ()
        if isinstance(arm, dict) and arm.get('score_weighting')
    })

    def _warm_override(target_day, *, use_ops_day_loaders: bool = False):
        day_scores = fold_scores(oof_rows, target_day, windows, models)
        day_fids = sorted({r['fold_id'] for r in oof_rows if r['prediction_date'] == target_day and r['model_name'] in models})
        fold_trained_before(windows, day_fids, target_day, table)
        day_curve, day_receipt = past_only_curve(table, target_day)
        day_known = day_receipt['label_known_date']
        day_scheme_curves = None
        if declared_schemes and scheme_tables:
            day_scheme_curves = {}
            for scheme in declared_schemes:
                stbl = scheme_tables.get(scheme)
                if stbl is None:
                    day_scheme_curves[scheme] = None
                    continue
                try:
                    sc, sr = past_only_curve(stbl, target_day)
                    day_scheme_curves[scheme] = (sc, sr)
                    day_known = max(day_known, sr['label_known_date'])
                except ValueError:
                    day_scheme_curves[scheme] = None
        day_attested = [
            windows[f]['train_label_known_max'] for f in day_fids
            if (windows[f].get('label_known_attested') is True
                or windows[f].get('purge_method') == 'actual_label_known_date')
            and _is_iso_date(windows[f].get('train_label_known_max'))
        ]
        if day_attested:
            day_known = max(day_known, max(day_attested))
        if use_ops_day_loaders:
            from services.r33_rank_pool import load_serving_pool
            ops_client = clients.get('ops')
            day_pool = pool if ops_client is None else None
            day_load_pool = ((lambda run_id, d=target_day: load_serving_pool(ops_client.query, signal_date=d, screener_run_id=run_id))
                             if ops_client is not None else (load_pool if pool is None else None))
            day_load_latest = ((lambda d=target_day: load_latest_pool(ops_client.query, d))
                               if ops_client is not None else (load_latest if pool is None else None))
        else:
            day_pool, day_load_pool, day_load_latest = pool, load_pool, load_latest
        ov = frozen_override(day=target_day, scores=day_scores,
                             pool=day_pool, load_pool=day_load_pool, load_latest=day_load_latest, ensemble=ensemble,
                             l3_identity=identity, curve=day_curve, ehat_receipt=day_receipt, alpha_policy=alpha_policy,
                             round_trip_cost=round_trip_cost, market_query=clients['market'].query,
                             risk_lookback=risk_lookback, minimum_covariance_windows=min_cov_windows,
                             market_proxy=proxy_sym, scheme_curves=day_scheme_curves)
        return ov, day_known

    override, label_known_max = _warm_override(day, use_ops_day_loaders=False)
    warm_art = warm_artifact(live['artifact'], day=day, label_known_max=label_known_max)
    try:
        if exec_aware:
            from services.l4_opb_exec_replay import replay_day_exec_v3

            def resolve_override_factory(prev_day):
                ov, prev_known = _warm_override(prev_day, use_ops_day_loaders=True)
                return ov, warm_artifact(live['artifact'], day=prev_day, label_known_max=prev_known)

            out = replay_day_exec_v3(
                live=live, signal_date=day, business_date=cutover_business_date,
                paper=clients['paper'], learning=clients['learning'], market=clients['market'],
                raw_config=raw_config, raw_risk_config=raw_risk_config, run=run,
                row_kind=ROW_CUTOVER_WARM_START, frozen_override=override,
                resolve_override_factory=resolve_override_factory, score_source='fold_oof',
                artifact=warm_art, bucket=bucket, research_fetch=research_fetch,
                usage_fetch=usage_fetch, cli_runner=cli_runner, session_counter=session_counter,
                snapshot_loader=snapshot_loader,
            )
        else:
            out = replay_day_v3(live=live, signal_date=day, business_date=cutover_business_date, paper=clients['paper'],
                                learning=clients['learning'], market=clients['market'], run=run,
                                row_kind=ROW_CUTOVER_WARM_START, frozen_override=override, score_source='fold_oof',
                                artifact=warm_art)
    except Exception as exc:
        if override.risk_evidence_checksum is not None and not getattr(exc, 'warm_risk_evidence_checksum', None):
            setattr(exc, 'warm_risk_evidence_checksum', override.risk_evidence_checksum)
            if override.risk_source is not None and not getattr(exc, 'warm_risk_source', None):
                setattr(exc, 'warm_risk_source', override.risk_source)
        raise
    if isinstance(out, dict):
        extra = {}
        if override.pool_proof is not None:
            extra['pool_proof'] = override.pool_proof
        if override.risk_source is not None:
            extra['risk_source'] = override.risk_source
        if override.risk_evidence_checksum is not None:
            extra['risk_evidence_checksum'] = override.risk_evidence_checksum
        if extra:
            return {**out, **extra}
    return out


# --- Inputs shared by the manual tool (tools/opb_cutover_warm_start.py) and the nightly owner ---

def admission_inputs(raw_config):
    """Extreme-vol and liquidity re-decisions read the raw trading:config (the switch packet's `after`)."""
    from services.alpha_framework import raw_alpha_framework
    from services.r33_ensemble import round_trip_cost
    return dict(alpha_policy=raw_alpha_framework(raw_config), round_trip_cost=round_trip_cost(raw_config['fees']))


def load_warm_inputs(bundle, *, bucket, ops_query, score_weighting_schemes=()):
    """The new bundle's fold-OOF rows, fold windows and pool score table (one load per run)."""
    from services.active8_oof_cohort_materializer import load_verified_oof_manifest
    from services.alpha_model_roster import R33_CHALLENGER_BASE
    from services.r33_calibration_job import pool_score_table
    from services.r33_crossfit_serving import load_bundle_inputs
    source, oof, pool_by_date = load_bundle_inputs(bundle, bucket=bucket, ops_query=ops_query)
    table = pool_score_table(oof, pool_by_date, models=source['model_order'], variant=source['variant'])
    scheme_tables = {}
    for scheme in sorted(set(score_weighting_schemes or ())):
        try:
            scheme_tables[scheme] = pool_score_table(
                oof, pool_by_date, models=source['model_order'], variant=source['variant'],
                score_weighting=scheme)
        except ValueError:
            scheme_tables[scheme] = None
    manifest, _ = load_verified_oof_manifest(bundle['manifest_path'], bucket=bucket, require_formal_lineage=True)
    roster_models = tuple(source.get('model_order') or ())
    has_challengers = any(m in R33_CHALLENGER_BASE for m in roster_models)
    checks_fold_max = (_load_verified_oof_checks_fold_max(bundle, manifest, roster_models, bucket=bucket)
                       if has_challengers else None)
    model_set = manifest.get('model_set')
    horizon = int(table['horizon'])
    windows = {}
    for w in manifest['windows']:
        fid = f"w{w['window_id']}"
        manifest_known = extract_window_label_known_max(w, model_set=model_set, horizon=horizon)
        if manifest_known is not None and has_challengers:
            challenger_known = (checks_fold_max or {}).get(fid)
            actual_known = max(manifest_known, challenger_known) if _is_iso_date(challenger_known) else None
        else:
            actual_known = manifest_known
        windows[fid] = {
            'train_end': str(w['train_range'][1]),
            'test_start': str(w['test_range'][0]),
            'test_end': str(w['test_range'][1]),
            'train_label_known_max': actual_known,
            'purge_method': 'actual_label_known_date' if actual_known is not None else None,
            'label_known_attested': actual_known is not None,
        }
    oof_rows = oof.select('prediction_date', 'symbol', 'model_name', 'raw_score', 'fold_id').to_dicts()
    return {'table': table, 'scheme_tables': scheme_tables, 'windows': windows, 'oof_rows': oof_rows,
            'oof_days': sorted({r['prediction_date'] for r in oof_rows})}


def book_warm_day(*, live, day, cutover_signal_date, inputs, ensemble, clients, admission, **exec_kwargs):
    """One candidate day, the same way from either path (so both write the same rows).

    `cutover_signal_date` is the signal date of the first plan under the new L3: only holds
    whose sessions closed on or before it are warmed. The frozen plan's L2 run is read
    from its snapshot inside the replay (one snapshot read per day, none for a booked day)."""
    from services.r33_rank_pool import load_serving_pool
    if day not in set(inputs['oof_days']):
        return {'status': 'skipped', 'reason': 'outside_new_bundle_oof'}
    return replay_warm_day(live=live, day=day, cutover_business_date=business_date_after(cutover_signal_date), oof_rows=inputs['oof_rows'],
                           windows=inputs['windows'], table=inputs['table'], ensemble=ensemble, clients=clients,
                           load_pool=lambda run_id: load_serving_pool(clients['ops'].query, signal_date=day,
                                                                      screener_run_id=run_id),
                           load_latest=lambda: load_latest_pool(clients['ops'].query, day),
                           scheme_tables=inputs.get('scheme_tables'),
                           **admission, **exec_kwargs)


# --- Nightly owner: warm start without a switch packet (l4_opb_replay_dispatch.independent_replay) ---
#
# Every input the switch packet gave the tool is live state once the cutover is deployed:
#   policy       trading:config l4Distribution (raw KV; must equal the merged config the
#                nightly replay keys its context with, else fail closed);
#   alpha/fees   raw trading:config alphaFramework and fees (the packet's `after`);
#   ensemble     LEARNING active8_ensemble_artifacts_v1 row of l3_identity.artifact_id,
#                every identity field and its payload checksum equal to the live l3_identity;
#   bundle       GCS ensemble.source_bundle.path, sha256 equal to ensemble.source_bundle.sha256;
#   cutover      the first signal day of the newest run of formal plans carrying the live L3
#                (none yet: the pipeline date, i.e. the signal date of the next plan; provisional,
#                so a hold past it is retried, never final).
# A new context (L3 re-pin, allocator source or policy change) has no warm rows, so it is
# warmed again; a context with max_observations booked warm days costs two indexed reads.

# Retry-queue namespace of warm days (l4_opb_arm_replay_retry_v1 is the replay's work queue,
# ordering only; the live context reads only its own key, so the namespaces never mix).
WARM_QUEUE_PREFIX = 'warm:'
# Attempts of a warm day that failed for a non-deterministic reason, or took the process down
# (each attempt is recorded before the day runs), before it is left alone.
# Deterministic outcomes (outside the OOF, hold past a confirmed cutover, leakage or contract
# guard) are terminal at once. Engineering bound, not a trading parameter.
WARM_MAX_ATTEMPTS = 3
# Plan days scanned below the cutover per wanted warm day (the tool's LIMIT 4 x days).
WARM_CANDIDATE_FACTOR = 4
# Days that solve per execution, on top of the live replay's own budget (a warm day costs one
# live day: snapshot read and every arm solved). Engineering bound.
WARM_DATES_PER_RUN = 10
# Wall-time bounds from the execution's start (engineering bounds, not trading parameters):
# the bundle inputs (GCS OOF, prices, manifest; ~0.57M OPS rows for the L2 pool, ~14 s) are
# not loaded later than WARM_INPUT_LOAD_DEADLINE_SECONDS, and no day starts later than
# WARM_START_DEADLINE_SECONDS (checked again after the load), so the last day (~4 min worst,
# as a live day) ends well inside the job's 3600 s task timeout (deploy_ml_controller.sh
# OOF_MATERIALIZE_JOB_TIMEOUT). The live receipt is written before the warm start
# (l4_opb_replay_dispatch.independent_replay), so a timeout here never loses it.
WARM_INPUT_LOAD_DEADLINE_SECONDS = 30 * 60
WARM_START_DEADLINE_SECONDS = 40 * 60
# Plans read per scanned day (an activated replan shares the day). Engineering bound.
_PLANS_PER_DAY = 3


def live_ensemble(learning_query, l3_identity):
    """The live L3's R33 object from the learning DB, identical to the l3_identity the policy names."""
    import json
    rows = learning_query('SELECT payload_json,payload_checksum FROM active8_ensemble_artifacts_v1 '
                          'WHERE artifact_id=?', [l3_identity.get('artifact_id')])
    if len(rows) != 1:
        raise ValueError('l4_opb_warm_start_ensemble_missing')
    ensemble = validate_ensemble(json.loads(rows[0]['payload_json']))
    if (rows[0]['payload_checksum'] != ensemble['payload_checksum']
            or any(l3_identity.get(k) != ensemble.get(k) for k in IDENTITY_FIELDS)):
        raise ValueError('l4_opb_warm_start_ensemble_identity_mismatch')
    return ensemble


def verify_live_bundle_bytes(raw, ensemble):
    """Verify raw bundle bytes against the live R33 ensemble's sealed source_bundle (sha256 + identity)."""
    import hashlib
    import json
    source = ensemble['source_bundle']
    if hashlib.sha256(raw).hexdigest() != source['sha256']:
        raise ValueError('l4_opb_warm_start_bundle_checksum_mismatch')
    bundle = json.loads(raw)
    if (bundle.get('cohort_id') != ensemble['cohort_id'] or bundle.get('manifest_checksum') != source['manifest_checksum']
            or (bundle.get('calibration') or {}).get('payload_checksum') != source['source_calibration_checksum']):
        raise ValueError('l4_opb_warm_start_bundle_identity_mismatch')
    return bundle


def live_bundle(ensemble, *, bucket):
    """The sealed monthly bundle the ensemble was built from, byte-checked against the ensemble."""
    raw = bucket.blob(ensemble['source_bundle']['path']).download_as_bytes()
    return verify_live_bundle_bytes(raw, ensemble)


def _cutover_plan_with_digests(paper_query, l3_identity, *, through, scan_days, cover_days=None):
    """Like cutover_plan, also returning earliest-plan digests & plan_ids without transferring full payload_json.

    Note: replay's `first_formal_plan` additionally filters `execution_scope=='paper'` and pre-09:00 entry
    creation; any mismatch here can only cause an extra fingerprint recompute, never a stale skip."""
    import json
    rows = paper_query(
        "SELECT signal_date,plan_id,allocation_snapshot_id,"
        "json_extract(payload_json,'$.l3_identity') AS l3,"
        "json_extract(payload_json,'$.opb.decision_inputs_digest') AS decision_inputs_digest "
        "FROM l4_portfolio_plans_v1 "
        "WHERE account_id=1 AND activated=1 AND signal_date<=? "
        "ORDER BY signal_date DESC, created_at ASC, plan_id ASC LIMIT ?",
        [through, scan_days * _PLANS_PER_DAY],
    )
    by_day = {}
    plan_digests = {}
    plan_ids = {}
    for row in rows:
        day = str(row['signal_date'])
        l3 = row['l3']
        by_day.setdefault(day, []).append(json.loads(l3) if isinstance(l3, str) else l3)
        # ORDER BY created_at ASC, plan_id ASC puts the earliest activated plan first per day
        # (aligned with replay's first_formal_plan).
        if day not in plan_digests:
            pid = str(row.get('plan_id') or '')
            plan_ids[day] = pid
            plan_digests[day] = checksum({
                'plan_id': pid,
                'allocation_snapshot_id': str(row.get('allocation_snapshot_id') or ''),
                'decision_inputs_digest': str(row.get('decision_inputs_digest') or ''),
            })
    days = sorted(by_day, reverse=True)
    live_run = 0
    while live_run < len(days) and all(l3 == l3_identity for l3 in by_day[days[live_run]]):
        live_run += 1
    if days and (live_run >= (scan_days if cover_days is None else cover_days) or live_run == len(days)):
        return None, [], False, {}, {}
    cutover = days[live_run - 1] if live_run else through
    old_days = [d for d in days[live_run:] if all(l3 != l3_identity for l3 in by_day[d])]
    return cutover, old_days, not live_run, plan_digests, plan_ids


def _load_plan_target_symbols(paper_query, plan_id: str) -> list[str]:
    """Read target symbol keys for one formal plan via json_each (PK seek on plan_id, no full payload transfer)."""
    if not plan_id:
        return []
    rows = paper_query(
        "SELECT je.key AS symbol FROM l4_portfolio_plans_v1 p, json_each(p.payload_json, '$.targets') je "
        "WHERE p.plan_id=?",
        [plan_id],
    )
    return sorted({str(r['symbol']) for r in rows if r.get('symbol')})


def _recompute_day_risk_checksum(live, *, day: str, plan_id: str, clients) -> str | None:
    """Recompute live canonical risk evidence checksum for a previously failed day on the real path.

    Returns the exact checksum `rebuild_five_session_risk_evidence` produces (`evidence['checksum']`
    when covariance succeeds, or `packet['checksum']` when `measured_five_session_covariance` rejects
    deterministically), or None if target symbols are unavailable (fail-open to recompute). Transient
    D1/transport errors propagate so callers keep the day retryable rather than silently skipping it.
    """
    from services.l4_opb_selection import market_proxy
    sealed = live.get('sealedExecution') if isinstance(live.get('sealedExecution'), dict) else {}
    if not sealed.get('require_matched_risk_horizon'):
        return None
    symbols = _load_plan_target_symbols(clients['paper'].query, plan_id)
    if not symbols:
        return None
    lookback = int((live.get('constraints') or {}).get('return_history_lookback_sessions', 252))
    min_windows = int(sealed['minimum_covariance_windows'])
    try:
        _, evidence = rebuild_five_session_risk_evidence(
            clients['market'].query,
            symbols,
            day=day,
            lookback=lookback,
            minimum_windows=min_windows,
            proxy=market_proxy(live),
        )
        return str(evidence['checksum'])
    except Exception as exc:
        if _is_transient_warm_error(exc):
            raise
        cs = getattr(exc, 'warm_risk_evidence_checksum', None)
        return str(cs) if cs else None


def cutover_plan(paper_query, l3_identity, *, through, scan_days, cover_days=None):
    """(cutover signal date, old plan days newest first, provisional) from the formal plans up to `through`.

    The cutover is the first day of the newest run of plan days whose every activated plan
    carries the live L3. With no such plan yet it is `through` (the next plan's signal date)
    and provisional: a hold that runs past it is not final, since the first plan may come later.
    None when that run spans `cover_days` (default: the scan): live evidence then fills the
    reward window and warm days could never be selected."""
    import json
    rows = paper_query("SELECT signal_date,json_extract(payload_json,'$.l3_identity') AS l3 FROM l4_portfolio_plans_v1 "
                       "WHERE account_id=1 AND activated=1 AND signal_date<=? ORDER BY signal_date DESC LIMIT ?",
                       [through, scan_days * _PLANS_PER_DAY])
    by_day = {}
    for row in rows:
        l3 = row['l3']
        by_day.setdefault(str(row['signal_date']), []).append(json.loads(l3) if isinstance(l3, str) else l3)
    days = sorted(by_day, reverse=True)
    live_run = 0
    while live_run < len(days) and all(l3 == l3_identity for l3 in by_day[days[live_run]]):
        live_run += 1
    if days and (live_run >= (scan_days if cover_days is None else cover_days) or live_run == len(days)):
        return None, [], False
    cutover = days[live_run - 1] if live_run else through
    # Days that carry the live L3 belong to the live replay, never to the warm start.
    return cutover, [d for d in days[live_run:] if all(l3 != l3_identity for l3 in by_day[d])], not live_run


def _queue_body(outcome, detail):
    import json
    return json.dumps({'outcome': outcome, **{k: str(v)[:200] for k, v in detail.items()}},
                      sort_keys=True, separators=(',', ':'))


def _parse_queue_detail(row) -> dict:
    import json
    if not row:
        return {}
    try:
        parsed = json.loads(str(row.get('detail_json') or '{}'))
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def _settle_statement(key, day, *, reason, outcome, detail, terminal, at, attempts_count=None):
    """The outcome of a day whose attempt was recorded before it ran (the attempt is not counted twice)."""
    if attempts_count is not None:
        return ('UPDATE l4_opb_arm_replay_retry_v1 SET reason=?,detail_json=?,attempts=?,last_attempt_at=? '
                'WHERE context_identity=? AND signal_date=?',
                [reason, _queue_body(outcome, detail), WARM_MAX_ATTEMPTS if terminal else attempts_count, at, key, day])
    return ('UPDATE l4_opb_arm_replay_retry_v1 SET reason=?,detail_json=?,attempts=max(attempts,?),last_attempt_at=? '
            'WHERE context_identity=? AND signal_date=?',
            [reason, _queue_body(outcome, detail), WARM_MAX_ATTEMPTS if terminal else 1, at, key, day])


def _queue_statement(key, day, *, reason, outcome, detail, terminal, at, reset_attempts=False):
    body = _queue_body(outcome, detail)
    initial = WARM_MAX_ATTEMPTS if terminal else 1
    if reset_attempts:
        return ('INSERT INTO l4_opb_arm_replay_retry_v1(context_identity,signal_date,reason,detail_json,attempts,'
                'last_attempt_at) VALUES(?,?,?,?,?,?) ON CONFLICT(context_identity,signal_date) DO UPDATE SET '
                'reason=excluded.reason,detail_json=excluded.detail_json,'
                'attempts=excluded.attempts,last_attempt_at=excluded.last_attempt_at',
                [key, day, reason, body, initial, at])
    return ('INSERT INTO l4_opb_arm_replay_retry_v1(context_identity,signal_date,reason,detail_json,attempts,'
            'last_attempt_at) VALUES(?,?,?,?,?,?) ON CONFLICT(context_identity,signal_date) DO UPDATE SET '
            'reason=excluded.reason,detail_json=excluded.detail_json,'
            'attempts=max(l4_opb_arm_replay_retry_v1.attempts+1,excluded.attempts),last_attempt_at=excluded.last_attempt_at',
            [key, day, reason, body, initial, at])


def _classify(result, *, provisional):
    """(outcome, terminal) of one book_warm_day receipt.

    `pending`: not bookable yet and not an attempt (the hold has not closed, or it runs past a
    provisional cutover); the day keeps no slot tonight and is asked again on a later night."""
    status = result.get('status')
    if status == 'already_materialized' or (status == 'materialized' and 'missing_price' not in result):
        return 'booked', False
    if status in ('materialized', 'missing_price'):
        return 'missing_price', False
    if status == 'immature' or (provisional and result.get('reason') == 'hold_not_closed_before_cutover'):
        return 'pending', False
    # skipped (outside the OOF, hold past a confirmed cutover), no_formal_plan, not_applicable:
    # fixed for this context.
    return 'skipped', True


def _is_transient_warm_error(exc: BaseException, _depth: int = 0) -> bool:
    """True only for input-independent transport/timeout/D1-transient exceptions (typed, no error-code whitelist)."""
    import http.client
    import urllib.error
    from services.d1_client import is_transient_d1_error
    if is_transient_d1_error(exc):
        return True
    if isinstance(exc, (TimeoutError, ConnectionError, OSError, urllib.error.URLError, http.client.HTTPException)):
        return True
    try:
        import requests
        if isinstance(exc, requests.exceptions.RequestException):
            return True
    except Exception:
        pass
    try:
        from google.api_core import exceptions as gexc
        transient_types = tuple(
            t for t in (
                getattr(gexc, 'ServiceUnavailable', None),
                getattr(gexc, 'TooManyRequests', None),
                getattr(gexc, 'DeadlineExceeded', None),
                getattr(gexc, 'InternalServerError', None),
                getattr(gexc, 'GatewayTimeout', None),
                getattr(gexc, 'RetryError', None),
            ) if t is not None
        )
        if transient_types and isinstance(exc, transient_types):
            return True
    except Exception:
        pass
    if _depth < 4:
        for linked in (exc.__cause__, exc.__context__):
            if linked is not None and linked is not exc and _is_transient_warm_error(linked, _depth + 1):
                return True
    return False


def _classify_error(exc):
    """(outcome, terminal) by exception type: only input-independent transient errors retry.

    Every deterministic exception (ValueError, KeyError, contract/guard failure, etc.) is terminal
    for the day's current input fingerprint without maintaining an error-code string whitelist.
    """
    if _is_transient_warm_error(exc):
        return 'failed', False
    return 'rejected', True


def _day_fold_label_known(inputs_bundle, day: str) -> str:
    """Deterministic fold label-known component for `day` from loaded warm inputs."""
    inner = (inputs_bundle or {}).get('inputs') if isinstance(inputs_bundle, dict) else None
    if not isinstance(inner, dict):
        return 'none'
    if 'fold_label_known' in inner and isinstance(inner['fold_label_known'], dict):
        return str(inner['fold_label_known'].get(day, 'none'))
    if not isinstance(inner.get('table'), dict) or 'oof_rows' not in inner or 'windows' not in inner:
        return 'none'
    if day not in set(inner.get('oof_days') or ()):
        return 'outside_oof'
    ensemble = (inputs_bundle or {}).get('ensemble') or {}
    models = set(ensemble.get('model_order') or ())
    fold_ids = sorted({
        r['fold_id'] for r in inner['oof_rows']
        if r.get('prediction_date') == day and (not models or r.get('model_name') in models)
    })
    return fold_label_known_value(inner['windows'], fold_ids, inner['table'])


def auto_warm_start(config, through, *, clients, started=None, raw_config=None, bucket=None,
                    load_inputs=None, book_day=None, risk_checksum=None, budget=WARM_DATES_PER_RUN,
                    deadline_seconds=WARM_START_DEADLINE_SECONDS, load_deadline_seconds=WARM_INPUT_LOAD_DEADLINE_SECONDS,
                    now=None, clock=None):
    """Book the live context's missing warm days, newest first, until max_observations are booked.

    `through` is the nightly run's pipeline date S. Research evidence only: rows go to
    l4_opb_arm_replay_v2 through book_warm_day (insert-or-verify, the rows the manual tool
    writes for the same day) and attempts to the warm queue keyed by input fingerprint
    (context_identity + frozen plan digest + rebuilt risk evidence checksum + fold label-known);
    never a plan, an account or a Paper decision. Days left by `budget` or the deadlines (from
    `started`, the execution's start) are deferred to the next execution or night."""
    import time
    from datetime import datetime, timezone
    from services.l4_opb_arm_replay import _arms
    from services.l4_opb_selection import HORIZON_SESSIONS, ROW_CUTOVER_WARM_START, context_identity, is_exec_aware_reward, is_v3
    clock = time.monotonic if clock is None else clock
    started = clock() if started is None else started
    live = config.get('l4Distribution')
    if not is_v3(live):
        return {'status': 'skipped', 'reason': 'policy_not_v3', 'progress': 0}
    warm = live['opb']['cutover_warm_start']
    wanted = warm['max_observations']
    if not live['opb'].get('enabled') or not warm['enabled'] or wanted <= 0:
        return {'status': 'skipped', 'reason': 'warm_start_disabled', 'progress': 0}
    date.fromisoformat(through)
    l3 = live['artifact']['l3_identity']
    context = context_identity(live, l3)
    digests = {d for _, d in _arms(live)}
    exec_aware = is_exec_aware_reward(live)
    horizon = _exec_horizon(live, raw_config=raw_config if raw_config is not None else config)
    cover_days = live['opb']['reward_window_observations'] + horizon
    cutover, old_days, provisional, plan_digests, plan_ids = _cutover_plan_with_digests(
        clients['paper'].query, l3, through=through,
        scan_days=cover_days + WARM_CANDIDATE_FACTOR * wanted,
        cover_days=cover_days,
    )
    receipt = {'context_identity': context, 'cutover_signal_date': cutover, 'cutover_provisional': provisional,
               'max_observations': wanted, 'booked_days': 0, 'progress': 0, 'risk_source': WARM_RISK_SOURCE,
               'risk_evidence_checksums': {}, 'deferred_dates': [], 'failed_dates': [], 'rejected_dates': [],
               'pending_dates': [], 'membership_match_dates': []}
    if cutover is None:
        return {**receipt, 'status': 'skipped', 'reason': 'live_evidence_covers_window'}
    candidates = old_days[:WARM_CANDIDATE_FACTOR * wanted]
    if not candidates:
        return {**receipt, 'status': 'ok', 'reason': 'no_pre_cutover_plan'}
    key = WARM_QUEUE_PREFIX + context
    learning = clients['learning']
    # PK-prefix range read only (context, signal_date): no scan. A day is complete when every
    # arm of the CURRENT policy has all its sessions as warm rows (a removed arm's rows do
    # not count; an added arm makes the day due once, for that arm only).
    sessions, owned = {}, set()
    if exec_aware:
        for row in learning.query('SELECT signal_date,row_kind,arm_digest,COUNT(*) AS n,MAX(exit_window) AS ew '
                                  'FROM l4_opb_arm_replay_v3 '
                                  'WHERE context_identity=? AND signal_date>=? AND signal_date<=? '
                                  'GROUP BY signal_date,row_kind,arm_digest', [context, candidates[-1], candidates[0]]):
            day = str(row['signal_date'])
            if row['row_kind'] != ROW_CUTOVER_WARM_START:
                owned.add(day)
            else:
                sessions.setdefault(day, {})[row['arm_digest']] = (int(row['n']), int(row['ew']))
        complete = {d for d, by_arm in sessions.items()
                    if all(a in by_arm and by_arm[a][1] > 0 and by_arm[a][0] == by_arm[a][1] for a in digests)}
    else:
        for row in learning.query('SELECT signal_date,row_kind,arm_digest,COUNT(*) AS n FROM l4_opb_arm_replay_v2 '
                                  'WHERE context_identity=? AND signal_date>=? AND signal_date<=? '
                                  'GROUP BY signal_date,row_kind,arm_digest', [context, candidates[-1], candidates[0]]):
            day = str(row['signal_date'])
            if row['row_kind'] != ROW_CUTOVER_WARM_START:
                owned.add(day)                  # booked by the live replay: never warmed
            else:
                sessions.setdefault(day, {})[row['arm_digest']] = int(row['n'])
        complete = {d for d, by_arm in sessions.items() if all(by_arm.get(a) == HORIZON_SESSIONS for a in digests)}
    queue = {str(r['signal_date']): r for r in learning.query(
        'SELECT signal_date,reason,detail_json,attempts FROM l4_opb_arm_replay_retry_v1 WHERE context_identity=?', [key])}
    queue_details = {d: _parse_queue_detail(r) for d, r in queue.items()}

    def elapsed():
        return clock() - started

    book_day = book_warm_day if book_day is None else book_day
    at = (now or datetime.now(timezone.utc)).isoformat()
    business = business_date_after(cutover)
    delete = 'DELETE FROM l4_opb_arm_replay_retry_v1 WHERE context_identity=? AND signal_date=?'

    def write(statements):
        try:
            learning.batch_execute(statements)
            return True
        except Exception:
            logger.exception('[L4 OPB warm start] queue write failed')
            return False

    inputs, setup_error = None, None
    slots = booked = progress = spent = 0
    prior_rejected_terminal = 0
    results, deferred, failed, rejected, pending, membership_match = {}, [], [], [], [], []
    risk_evidence_checksums: dict[str, str] = {}
    # The newest `wanted` candidates that can still book hold the slots (selection reads the
    # newest max_observations warm days). A booked day or one that may still book (retry)
    # keeps its slot; a terminal or pending outcome hands it to the next older candidate.
    for day in candidates:
        if slots >= wanted:
            break
        if day in owned:
            continue                    # the live replay's day
        if day in complete:
            # Booked; a queue row left by an execution that died before its delete goes now.
            slots += 1
            booked += 1
            if day in queue:
                write([(delete, [key, day])])
            continue
        qrow = queue.get(day)
        qdetail = queue_details.get(day) or {}
        plan_digest = plan_digests.get(day, '')
        stored_fp = qdetail.get('input_fingerprint')
        # Fast-path skip for a calendar-only confirmed cutover skip with the same fingerprint.
        if (qrow is not None and int(qrow['attempts']) >= WARM_MAX_ATTEMPTS
                and stored_fp and qdetail.get('outcome') == 'skipped'
                and qdetail.get('reason') == 'hold_not_closed_before_cutover'
                and stored_fp == warm_input_fingerprint(
                    context_identity=context, frozen_plan_digest=plan_digest,
                    risk_evidence_checksum='hold_status', fold_label_known=f'cutover:{cutover}')):
            continue
        if setup_error is not None:
            slots += 1
            failed.append(day)
            continue
        # One calendar read first: a hold not closed yet (or past the cutover) is decided
        # before the bundle inputs (GCS OOF, prices, manifest, ~0.57M-row L2 pool) are loaded.
        result = hold_status(clients['market'].query, live, day, business, horizon=horizon)
        attempts = None                 # set when this run recorded an attempt for the day
        same_fp_prior = False
        day_fold_known = None
        if result is not None:
            slots += 1
            outcome, final = _classify(result, provisional=provisional)
            fp = warm_input_fingerprint(
                context_identity=context, frozen_plan_digest=plan_digest,
                risk_evidence_checksum='hold_status', fold_label_known=f'cutover:{cutover}',
            )
            detail = {'status': result.get('status'), 'reason': result.get('reason', ''),
                      'input_fingerprint': fp, 'frozen_plan_digest': plan_digest,
                      'risk_evidence_checksum': 'hold_status', 'fold_label_known': f'cutover:{cutover}'}
        else:
            if inputs is None:
                if spent >= budget or elapsed() >= min(load_deadline_seconds, deadline_seconds):
                    slots += 1
                    deferred.append(day)
                    continue
                try:
                    inputs = (_load_live_inputs if load_inputs is None else load_inputs)(
                        live, clients=clients, raw_config=raw_config, bucket=bucket)
                except Exception as exc:
                    logger.exception('[L4 OPB warm start] inputs unavailable')
                    setup_error = f'{type(exc).__name__}:{str(exc)[:200]}'
                    slots += 1
                    failed.append(day)
                    continue
            day_fold_known = _day_fold_label_known(inputs, day)
            # Check whether this day already settled terminally for the EXACT current input fingerprint.
            # Legacy rows (missing input_fingerprint or non-canonical risk_source) have a different
            # fingerprint and recompute automatically once C1/C3/C4 deploy. On the real path
            # (risk_checksum=None), previously risk-evaluated days recompute their live canonical risk
            # checksum from D1 so a later price backfill automatically breaks the fingerprint match.
            probe_risk_cs = None
            if risk_checksum is not None:
                probe_risk_cs = str(risk_checksum(day))
            elif qrow is not None and stored_fp and qdetail.get('risk_source') == WARM_RISK_SOURCE:
                stored_risk_cs = qdetail.get('risk_evidence_checksum')
                if stored_risk_cs in ('not_computed', 'pending'):
                    probe_risk_cs = str(stored_risk_cs)
                elif stored_risk_cs and stored_risk_cs != 'hold_status':
                    if (live.get('sealedExecution') or {}).get('require_matched_risk_horizon'):
                        try:
                            probe_risk_cs = _recompute_day_risk_checksum(
                                live, day=day, plan_id=plan_ids.get(day, ''), clients=clients,
                            )
                        except Exception as exc:
                            logger.exception('[L4 OPB warm start] %s live risk checksum probe failed', day)
                            results[day] = {'status': 'failed', 'error_type': type(exc).__name__,
                                            'reason': str(exc)[:200]}
                            slots += 1
                            failed.append(day)
                            continue
                    else:
                        probe_risk_cs = str(stored_risk_cs)
            expected_fp = (warm_input_fingerprint(
                context_identity=context, frozen_plan_digest=plan_digest,
                risk_evidence_checksum=probe_risk_cs, fold_label_known=day_fold_known,
            ) if probe_risk_cs is not None else None)
            same_fp_prior = bool(stored_fp and expected_fp and stored_fp == expected_fp)
            if qrow is not None and int(qrow['attempts']) >= WARM_MAX_ATTEMPTS and same_fp_prior:
                if qdetail.get('outcome') == 'rejected':
                    prior_rejected_terminal += 1
                continue                # terminal for this exact input fingerprint
            slots += 1
            # Checked after the load as well: the load itself may have spent the time.
            if spent >= budget or elapsed() >= deadline_seconds:
                deferred.append(day)
                continue
            # The attempt is durable before the day runs: a day that kills the process (OOM on
            # its snapshot, task timeout) still counts, so it is terminal after
            # WARM_MAX_ATTEMPTS executions for the same fingerprint instead of looping forever.
            attempts = int(qrow['attempts']) if (qrow is not None and same_fp_prior) else 0
            pre_risk_cs = probe_risk_cs if probe_risk_cs is not None else 'pending'
            pre_fp = warm_input_fingerprint(
                context_identity=context, frozen_plan_digest=plan_digest,
                risk_evidence_checksum=pre_risk_cs, fold_label_known=day_fold_known,
            )
            started_detail = {'input_fingerprint': pre_fp, 'frozen_plan_digest': plan_digest,
                              'risk_evidence_checksum': pre_risk_cs, 'risk_source': WARM_RISK_SOURCE,
                              'fold_label_known': day_fold_known}
            if not write([_queue_statement(key, day, reason='failed', outcome='started', detail=started_detail,
                                           terminal=attempts + 1 >= WARM_MAX_ATTEMPTS, at=at,
                                           reset_attempts=not same_fp_prior)]):
                deferred.append(day)    # no attempt recorded: not run tonight
                continue
            spent += 1
            try:
                extra_exec = (dict(raw_config=raw_config if raw_config is not None else config,
                                   bucket=bucket, exit_window=horizon)
                              if exec_aware and book_day is book_warm_day else {})
                result = book_day(live=live, day=day, cutover_signal_date=cutover, inputs=inputs['inputs'],
                                  ensemble=inputs['ensemble'], clients=inputs['clients'],
                                  admission=inputs['admission'], **extra_exec)
                outcome, final = _classify(result, provisional=provisional)
                actual_risk_cs = str(
                    result.get('risk_evidence_checksum')
                    or (probe_risk_cs if probe_risk_cs is not None else 'not_computed')
                )
                actual_risk_source = str(result.get('risk_source') or WARM_RISK_SOURCE)
                fp = warm_input_fingerprint(
                    context_identity=context, frozen_plan_digest=plan_digest,
                    risk_evidence_checksum=actual_risk_cs, fold_label_known=day_fold_known,
                )
                detail = {'status': result.get('status'), 'reason': result.get('reason', ''),
                          'input_fingerprint': fp, 'frozen_plan_digest': plan_digest,
                          'risk_evidence_checksum': actual_risk_cs, 'risk_source': actual_risk_source,
                          'fold_label_known': day_fold_known}
            except Exception as exc:
                logger.exception('[L4 OPB warm start] %s failed', day)
                result = {'status': 'failed', 'error_type': type(exc).__name__, 'reason': str(exc)[:200]}
                outcome, final = _classify_error(exc)
                actual_risk_cs = str(
                    getattr(exc, 'warm_risk_evidence_checksum', None)
                    or (probe_risk_cs if probe_risk_cs is not None else 'not_computed')
                )
                actual_risk_source = str(getattr(exc, 'warm_risk_source', None) or WARM_RISK_SOURCE)
                fp = warm_input_fingerprint(
                    context_identity=context, frozen_plan_digest=plan_digest,
                    risk_evidence_checksum=actual_risk_cs, fold_label_known=day_fold_known,
                )
                detail = {'error_type': type(exc).__name__, 'reason': str(exc),
                          'input_fingerprint': fp, 'frozen_plan_digest': plan_digest,
                          'risk_evidence_checksum': actual_risk_cs, 'risk_source': actual_risk_source,
                          'fold_label_known': day_fold_known}
        results[day] = result
        day_risk_cs = detail.get('risk_evidence_checksum') if isinstance(detail, dict) else None
        if day_risk_cs and day_risk_cs not in ('not_computed', 'hold_status', 'pending'):
            risk_evidence_checksums[day] = str(day_risk_cs)
        if result.get('status') == 'materialized':
            progress += int(result.get('rows') or 0)
            if result.get('pool_proof') == 'membership_match':
                membership_match.append(day)
        if outcome == 'pending':
            # Not bookable yet: not a budget day, not an attempt (the recorded one is undone).
            pending.append(day)
            slots -= 1
            if attempts is not None:
                spent -= 1
                prior = queue.get(day)
                write([(delete, [key, day])] if prior is None else [(
                    'UPDATE l4_opb_arm_replay_retry_v1 SET reason=?,detail_json=?,attempts=? '
                    'WHERE context_identity=? AND signal_date=?',
                    [prior['reason'], prior['detail_json'], int(prior['attempts']), key, day])])
            continue
        if outcome == 'booked':
            booked += 1
            if attempts is not None or day in queue:
                write([(delete, [key, day])])
            continue
        reason = 'missing_price' if outcome == 'missing_price' else 'failed'
        if attempts is None:
            # Decided by the calendar alone (a hold past a confirmed cutover): terminal at once.
            write([_queue_statement(key, day, reason=reason, outcome=outcome, detail=detail, terminal=final, at=at,
                                    reset_attempts=True)])
        else:
            final = final or attempts + 1 >= WARM_MAX_ATTEMPTS
            write([_settle_statement(key, day, reason=reason, outcome=outcome, detail=detail, terminal=final, at=at,
                                     attempts_count=attempts + 1)])
        if outcome == 'rejected':
            rejected.append(day)
        elif outcome == 'failed':
            failed.append(day)
        if final:
            slots -= 1                  # terminal: the next older candidate takes the slot
    receipt['rejected_total'] = prior_rejected_terminal + len(rejected)
    return {**receipt, 'status': 'failed' if setup_error else 'ok',
            **({'reason': setup_error} if setup_error else {}), 'booked_days': booked, 'progress': progress,
            'risk_evidence_checksums': {d: risk_evidence_checksums[d] for d in sorted(risk_evidence_checksums)},
            'days': results, 'deferred_dates': sorted(deferred), 'failed_dates': sorted(failed),
            'rejected_dates': sorted(rejected), 'pending_dates': sorted(pending),
            'membership_match_dates': sorted(membership_match)}


def _load_live_inputs(live, *, clients, raw_config=None, bucket=None):
    """Everything the switch packet and --bundle gave the tool, from live state (fail closed)."""
    if raw_config is None:
        from services.trading_config_loader import get_raw_trading_config
        raw_config = get_raw_trading_config()
    if not isinstance(raw_config, dict) or raw_config.get('l4Distribution') != live:
        # Rows are keyed by the merged config's context; the alpha policy comes from the raw KV.
        raise ValueError('l4_opb_warm_start_raw_config_mismatch')
    if bucket is None:
        from services.walk_forward_retrain import _get_bucket
        bucket = _get_bucket()
        if bucket is None:
            raise ValueError('l4_opb_warm_start_bucket_unavailable')
    clients = dict(clients)
    if 'ops' not in clients:
        from services.d1_domain_client import client_proxy_for_domain
        clients['ops'] = client_proxy_for_domain('ops')
    ensemble = live_ensemble(clients['learning'].query, live['artifact']['l3_identity'])
    bundle = live_bundle(ensemble, bucket=bucket)
    schemes = sorted({
        arm['score_weighting'] for arm in (live.get('opb') or {}).get('arms') or ()
        if isinstance(arm, dict) and arm.get('score_weighting')
    })
    return {'ensemble': ensemble, 'admission': admission_inputs(raw_config), 'clients': clients,
            'inputs': load_warm_inputs(bundle, bucket=bucket, ops_query=clients['ops'].query,
                                       score_weighting_schemes=schemes)}
