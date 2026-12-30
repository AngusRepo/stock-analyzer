"""Capture the REAL daily allocator boundary, not a reconstruction from picks.

No alternate configuration owner, ML retraining, promotion, or orders here.
Allocation replay is useful evidence but never claims execution parity/NAV.
"""
from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import Any

from services.paired_nav_journal import Query, Writer, digest, encode, freeze_snapshot, read_snapshot

logger = logging.getLogger(__name__)


def shadow_failure(stage: str, exc: Exception) -> dict[str, Any]:
    # Provider exceptions can contain credentials/URLs. Only publish our codes.
    reason = str(exc)
    if not re.fullmatch(r'(?:paired_nav_|native_|paired_native_|strategy_nav_|l4_)[a-z0-9_]+', reason):
        reason = 'paired_nav_source_or_capture_failed'
    return {'status': 'failed', 'stage': stage, 'reason': reason,
            'error_type': type(exc).__name__, 'production_effect': False,
            'promotion_allowed': False, 'nav_maturity_credit': 0}


def baseline_model_identity(manifest: dict[str, Any]) -> dict[str, Any]:
    """Project only stable identity from the pipeline's already-verified manifest."""
    authority = manifest.get('active8_action_authority') or {}
    ensemble = manifest.get('active8_ensemble') or {}
    if ensemble and not ensemble.get('artifact_id'):
        from services.ensemble_v2 import ensemble_artifact_id
        ensemble = {**ensemble, 'artifact_id': ensemble_artifact_id(ensemble)}
    fields = ('artifact_id', 'cohort_id', 'payload_checksum', 'base_artifact_set_checksum')
    paper = (authority.get('mode') == 'paper_ensemble' and authority.get('execution_scope') == 'paper'
        and authority.get('buy_authorized') is False and authority.get('live_buy_authorized') is False
        and authority.get('paper_buy_authorized') is True)
    if ((authority.get('buy_authorized') is not True and not paper) or authority.get('production_effect') is not True
            or any(not isinstance(ensemble.get(key), str) or not ensemble[key] for key in fields)
            or any(authority.get(key) != ensemble.get(key) for key in fields[:3])):
        raise ValueError('paired_nav_formal_baseline_identity_missing_or_mismatched')
    for key in fields[2:]:
        value = ensemble[key]
        if len(value) != 64 or any(char not in '0123456789abcdef' for char in value):
            raise ValueError('paired_nav_formal_baseline_checksum_invalid')
    return {'schema_version': 'paired-nav-formal-ml-baseline-v1', **{key: ensemble[key] for key in fields}}


def allocator_runtime_source_identity() -> dict[str, str]:
    import hashlib
    base = Path(__file__).parent
    names = ('recommendation_service.py', 'portfolio_allocation.py', 'online_portfolio_bandit.py',
             'alpha_framework.py', 'l4_alpha_ev_producer.py', 'allocator_ev_fusion.py',
             'paired_nav_intervention.py', 'strategy_nav_distribution.py', 'expected_return_numeric.py', 'active_model_policy.py',
             'paired_nav_collection.py', 'paired_nav_opb_prior.py', 'opb_nav_control.py',
             'opb_nav_serving_source.json', 'l4_distribution.py', 'l4_model_cutover.py','l4_mlp_weights.py','l4_mlp_median.py','l4_residual_mlp.py','l4_residual_tabpack.py', 'l4_tabpack_weights.py', 'l4_tabpack_budget_protocol.py', 'l4_tabpack_median.py', 'paper_strategy_mode.py', 'l4_portfolio.py',
             'l4_distribution_runtime.py', 'l4_distribution_context.py', 'l4_risk_history.py', 'l4_dated_risk.py', 'l4_allocation_contract.py', 'similarity_evidence.py',
             'l4_position_constraints.py','l4_excluded_pairs.py','l4_sealed_execution.py','l4_execution_evidence.py',
             'l4_opb_selection.py','l4_numeric_contract.py','l4_opb_arm_replay.py','forward_net_return.py',
             'l3_equal_weight_bundle.py','r33_rank_pool.py','r33_isotonic_calibration.py','r33_crossfit_serving.py',
             'r33_ensemble.py',
             # The overlay's extreme-vol E* gate decides forbidden_buys (plan A).
             'l4_extreme_vol_admission.py')
    return {name: hashlib.sha256((base / name).read_bytes()).hexdigest() for name in names}


def allocator_source_identity() -> dict[str, str]:
    """Economic comparison identity; retain actual runtime bytes separately.

    Only one audited, EXACT whole-source vector is equivalent to its predecessor.
    Any unknown code change retains its new fingerprint and cannot borrow dates.
    The certificate is release evidence, not an efficacy threshold or a wildcard.
    """
    actual = allocator_runtime_source_identity()
    certificate = json.loads(Path(__file__).with_name('allocator_source_equivalence.json').read_text(encoding='utf-8'))
    if (certificate.get('schema_version') != 'allocator-source-equivalence-v1'
            or certificate.get('scope') != 'frozen_allocation_economics_unchanged'
            or any(not isinstance(certificate.get(key), dict) or not certificate[key]
                   or set(certificate[key]) != set(certificate.get('runtime_source_identity') or {})
                   or any(not isinstance(v, str) or len(v) != 64 or any(c not in '0123456789abcdef' for c in v)
                          for v in certificate[key].values())
                   for key in ('policy_source_identity', 'runtime_source_identity'))):
        raise ValueError('paired_nav_source_equivalence_certificate_invalid')
    return (dict(certificate['policy_source_identity'])
            if actual == certificate['runtime_source_identity'] else actual)


def allocation_projection(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted([{'symbol': row['symbol'], 'signal': row.get('signal'),
                    'has_buy_signal': row.get('has_buy_signal'),
                    'allocation_weight': row.get('allocation_weight'),
                    'selected': (row.get('alpha_allocation') or {}).get('selected'),
                    'owner': (row.get('alpha_allocation') or {}).get('expected_return_owner'),
                    'blocked_reason': row.get('promotion_blocked_reason')}
                   for row in rows], key=lambda row: row['symbol'])


def _with_beta_reference(payloads, held_payloads, beta_reference_payload):
    rows = [*payloads, *held_payloads]
    if beta_reference_payload is None:
        return rows
    existing = {str(p.get('symbol') or p.get('stock_id') or '') for p in rows}
    if str(beta_reference_payload.get('symbol') or '') not in existing:
        rows.append(beta_reference_payload)
    return rows


def capture_allocator_return_history(*, payloads, signal_date, saved=None, held_payloads=None, canonical_risk_payloads=None, lookback=None, beta_reference_payload=None):
    """Freeze the original risk-window owner once; never infer it from length."""
    from services.recommendation_service import build_return_history_from_payloads
    if saved is not None:
        replay_allocator_return_history(saved, payloads=payloads, signal_date=signal_date)
        return json.loads(encode(saved))
    if lookback is None or isinstance(lookback, bool):
        raise ValueError('allocator_return_history_lookback_required')
    body = {'schema_version': 'allocator-return-history-context-v1', 'signal_date': signal_date,
        'lookback': lookback, 'payload_checksum': digest(payloads),
        'source_identity': allocator_source_identity(),
        'return_history': build_return_history_from_payloads(payloads, lookback=lookback),
        'production_effect': False, 'promotion_allowed': False, 'nav_maturity_credit': 0}
    if held_payloads is not None:
        from services.l4_dated_risk import build_dated_risk
        if beta_reference_payload is not None:
            body.update(schema_version='allocator-return-history-context-v4', held_payloads=held_payloads,
                        beta_reference_payload=beta_reference_payload)
            if canonical_risk_payloads is not None:
                body['canonical_risk_payloads'] = canonical_risk_payloads
            body['return_history'] = build_dated_risk(
                canonical_risk_payloads if canonical_risk_payloads is not None
                else _with_beta_reference(payloads, held_payloads, beta_reference_payload),
                signal_date=signal_date, lookback=lookback)
        else:
            body.update(schema_version='allocator-return-history-context-v3', held_payloads=held_payloads)
            if canonical_risk_payloads is not None:
                body['canonical_risk_payloads']=canonical_risk_payloads
            body['return_history'] = build_dated_risk(
                canonical_risk_payloads if canonical_risk_payloads is not None else [*payloads, *held_payloads],
                signal_date=signal_date, lookback=lookback)
    elif beta_reference_payload is not None:
        raise ValueError('l4_risk_beta_reference_requires_dated_context')
    context = {**body, 'content_checksum': digest(body)}
    replay_allocator_return_history(context, payloads=payloads, signal_date=signal_date)
    return context


def replay_allocator_return_history(context, *, payloads, signal_date, beta_reference_symbol=None):
    from datetime import date
    from services.recommendation_service import build_return_history_from_payloads
    if (not isinstance(context, dict) or context.get('schema_version') not in (
                'allocator-return-history-context-v1', 'allocator-return-history-context-v2',
                'allocator-return-history-context-v3', 'allocator-return-history-context-v4')
            or context.get('content_checksum') != digest({k:v for k,v in context.items() if k != 'content_checksum'})
            or context.get('source_identity') != allocator_source_identity()
            or context.get('signal_date') != signal_date or context.get('payload_checksum') != digest(payloads)
            or type(context.get('lookback')) is not int or not 2 <= context['lookback'] <= 504):
        raise ValueError('paired_nav_allocator_history_context_invalid')
    cutoff = date.fromisoformat(signal_date)
    for payload in payloads:
        for row in payload.get('prices') or []:
            if date.fromisoformat(str(row.get('date') or '')[:10]) > cutoff:
                raise ValueError('paired_nav_allocator_history_future_price')
    if context['schema_version'] in ('allocator-return-history-context-v2','allocator-return-history-context-v3','allocator-return-history-context-v4'):
        from services.l4_risk_history import aligned_dated_history
        held = context.get('held_payloads')
        if not isinstance(held, list) or any(p.get('role') != 'held_only_risk_not_l3_candidate'
                or p.get('source') != 'market.stock_prices.adj_close' or p.get('as_of_date') != signal_date for p in held):
            raise ValueError('l4_risk_held_provenance_invalid')
        if context['schema_version'] in ('allocator-return-history-context-v3', 'allocator-return-history-context-v4'):
            from services.l4_dated_risk import build_dated_risk
            beta_ref = None
            expected_syms = {p['symbol'] for p in [*payloads, *held]}
            if context['schema_version'] == 'allocator-return-history-context-v4':
                from services.l4_opb_selection import MARKET_PROXY_PATTERN
                beta_ref = context.get('beta_reference_payload')
                if (not isinstance(beta_ref, dict)
                        or beta_ref.get('role') != 'beta_reference_not_l3_candidate'
                        or beta_ref.get('source') != 'market.stock_prices.adj_close'
                        or beta_ref.get('as_of_date') != signal_date
                        or not isinstance(beta_ref.get('symbol'), str)
                        or not re.fullmatch(MARKET_PROXY_PATTERN, beta_ref['symbol'])
                        or (beta_reference_symbol is not None and beta_ref['symbol'] != beta_reference_symbol)):
                    raise ValueError('l4_risk_beta_reference_provenance_invalid')
                for row in beta_ref.get('prices') or []:
                    if date.fromisoformat(str(row.get('date') or '')[:10]) > cutoff:
                        raise ValueError('paired_nav_allocator_history_future_price')
                expected_syms = expected_syms | {beta_ref['symbol']}
            risk_payloads=context.get('canonical_risk_payloads')
            if risk_payloads is not None:
                if (not isinstance(risk_payloads,list) or {p['symbol'] for p in risk_payloads}!=expected_syms
                        or any(not _canonical_risk_provenance(p) or p.get('role')!='canonical_risk_only'
                            or p.get('as_of_date')!=signal_date for p in risk_payloads)):
                    raise ValueError('l4_risk_canonical_provenance_invalid')
                captures = [p['price_capture'] for p in risk_payloads if 'price_capture' in p]
                if captures and (len(captures) != len(risk_payloads) or any(p != captures[0] for p in captures)):
                    raise ValueError('l4_risk_capture_identity_mismatch')
            source_payloads = (risk_payloads if risk_payloads is not None
                               else _with_beta_reference(payloads, held, beta_ref))
            result=build_dated_risk(source_payloads,signal_date=signal_date,lookback=context['lookback'])
        else:
            result, intervals = aligned_dated_history([*payloads, *held], signal_date=signal_date, lookback=context['lookback'])
            if intervals != context.get('return_intervals'):
                raise ValueError('l4_risk_interval_replay_mismatch')
    else:
        result = build_return_history_from_payloads(payloads, lookback=context['lookback'])
    if result != context.get('return_history'):
        raise ValueError('paired_nav_allocator_history_replay_mismatch')
    return result


def _canonical_risk_provenance(payload):
    """Replay the actual canonical producer, including its sealed price capture."""
    if payload.get('source') == 'market.canonical_market_daily.adj_close':
        return 'price_capture' not in payload
    if (payload.get('source') != 'finlab.full_adjustment_capture.adj_close'
            or payload.get('legacy_price_fallback') is not False):
        return False
    proof = payload.get('price_capture')
    hashes = {'capture_manifest_sha256', 'adj_close_sha256',
              'sequence_manifest_checksum', 'feature_receipt_checksum'}
    return (isinstance(proof, dict) and set(proof) == hashes | {'capture_id'}
            and isinstance(proof['capture_id'], str) and bool(proof['capture_id'])
            and all(isinstance(proof[key], str) and re.fullmatch('[0-9a-f]{64}', proof[key])
                    for key in hashes))


def run_and_capture_allocation(*, recommendations: list[dict[str, Any]], ranking_config: dict[str, Any],
                               ensemble_v2_cfg: dict[str, Any], regime_label: str,
                               regime_surface: dict[str, Any], alpha_policy: dict[str, Any],
                               return_history: dict[str, Any], opb_reward_ledger: list[dict[str, Any]],
                               trading_config: dict[str, Any], risk_config: dict[str, Any] | None,
                               signal_date: str, source_run_id: str, query: Query, writer: Writer,
                               model_predictions: dict[str, Any] | None = None,
                               formal_model_manifest: dict[str, Any] | None = None,
                               recommendation_context: dict[str, Any] | None = None,
                               allocator_history_context: dict[str, Any] | None = None,
                               atomic_recommendation_inputs: dict[str, Any] | None = None,
                               atomic_recommendation_result: dict[str, Any] | None = None,
                               risk_capture_source=None,
                               risk_config_reader=None,
                               execution_environment_reader=None,
                               run_allocation=None,
                               paper_query: Query | None = None,
                               paper_writer: Writer | None = None,
                               store=None,
                               outbox_client=None) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    from services.recommendation_service import apply_sparse_tangent_allocation
    from services.paired_nav_journal import read_allocation_context_from_paper
    from services.opb_nav_control import (
        needs_nav_control, capture_nav_control, restore_captured_nav_control, control_scope,
        verify_control_inputs, control_execution,
    )

    def _lookup_existing_allocation_context(identity_id: str):
        if paper_query is not None and paper_writer is not None:
            found = paper_query(
                'SELECT snapshot_id FROM allocation_context_manifests_v1 WHERE snapshot_id=?',
                [identity_id],
            )
            if not found:
                return found, None
            return found, read_allocation_context_from_paper(paper_query, identity_id, store=store)['payload']['content']
        found = query('SELECT snapshot_id FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=?', [identity_id])
        return found, (read_snapshot(query, identity_id)['payload']['content'] if found else None)

    failure = None
    control_grant, control_parent = None, None
    try:
        inputs = json.loads(encode({'recommendations': recommendations, 'ranking_config': ranking_config,
            'ensemble_v2_cfg': ensemble_v2_cfg, 'regime_label': regime_label, 'regime_surface': regime_surface,
            'alpha_policy': alpha_policy, 'return_history': return_history, 'opb_reward_ledger': opb_reward_ledger}))
        baseline_identity = baseline_model_identity(formal_model_manifest) if formal_model_manifest is not None else None
        if risk_config_reader is not None:
            risk_config = risk_config_reader()
        if allocator_history_context is not None:
            l4_pol = (alpha_policy or {}).get('l4Distribution') or (trading_config or {}).get('l4Distribution')
            beta_sym = None
            if allocator_history_context.get('schema_version') == 'allocator-return-history-context-v4' and isinstance(l4_pol, dict):
                from services.l4_opb_selection import market_proxy
                beta_sym = market_proxy(l4_pol)
            original_history = replay_allocator_return_history(allocator_history_context,
                payloads=recommendation_context['inputs']['payloads'], signal_date=signal_date,
                beta_reference_symbol=beta_sym)
            if original_history != return_history:
                raise ValueError('paired_nav_allocator_history_input_mismatch')
        if trading_config.get('l4Distribution') is None and needs_nav_control(trading_config):
            identity = digest(['allocation_context', signal_date, source_run_id])
            existing, previous = _lookup_existing_allocation_context(identity)
            control_parent = identity, existing, previous
            if previous is None:
                control_context, control_grant = capture_nav_control(query=query,
                    trading_config=trading_config, risk_config=risk_config)
                inputs['nav_control_context'] = control_context
            elif 'nav_control_context' in previous['inputs']:
                control_context = previous['inputs']['nav_control_context']
                control_grant = restore_captured_nav_control(control_context,
                    query=query, trading_config=trading_config, risk_config=risk_config)
                inputs['nav_control_context'] = control_context
            # Legacy frozen inputs are not retroactively granted NAV authority.
            verify_control_inputs(control_grant, alpha_policy, baseline_identity, ranking_config, ensemble_v2_cfg)
    except Exception as exc:
        control_grant = None
        failure = shadow_failure('allocation_context_inputs', exc)
    captured = []
    # Deep-copy in the callback: later diagnostic annotation must not mutate the seal.
    def sink(packet):
        nonlocal failure
        if failure is None:
            try:
                captured.append(json.loads(encode(packet)))
            except Exception as exc:
                failure = shadow_failure('allocation_evidence_sink', exc)
    # Preserve the production function's existing mutation semantics. Only the
    # archived inputs are copied; shadow recording must not change live behavior.
    with control_scope(control_grant):
        output = (run_allocation or apply_sparse_tangent_allocation)(
            recommendations=recommendations, ranking_config=ranking_config,
            ensemble_v2_cfg=ensemble_v2_cfg, regime_label=regime_label,
            regime_surface=regime_surface, alpha_policy=alpha_policy,
            return_history=return_history, opb_reward_ledger=opb_reward_ledger,
            allocation_evidence_sink=sink)
    # Only observation failures are isolated. An exception from the formal
    # allocator above still propagates; never retry it or invent its output.
    if recommendation_context is not None and recommendation_context.get('status') == 'failed':
        return output, recommendation_context
    if failure is not None:
        return output, failure
    if not captured and (not ranking_config or not ranking_config.get('enabled', True)):
        captured.append({'schema_version': 'formal-sparse-allocation-capture-v1',
                         'status': 'allocation_disabled_by_frozen_config', 'effective_weights': None})
    if len(captured) != 1:
        return output, shadow_failure('allocation_evidence_sink',
            RuntimeError('paired_nav_allocation_capture_missing_or_multiple'))
    try:
        extra = {}
        control_result = control_execution(control_grant, captured[0])
        if control_result is not None:
            extra['opb_control_execution'] = control_result
        if control_parent is None:
            identity = digest(['allocation_context', signal_date, source_run_id])
            existing, previous = _lookup_existing_allocation_context(identity)
        else:
            identity, existing, previous = control_parent
        if previous is None:
            extra['l4_forward_capture_source'] = risk_capture_source
        elif 'l4_forward_capture_source' in previous:
            extra['l4_forward_capture_source'] = previous['l4_forward_capture_source']
        if previous is None:
            extra['allocator_runtime_source_identity'] = allocator_runtime_source_identity()
        elif 'allocator_runtime_source_identity' in previous:
            extra['allocator_runtime_source_identity'] = previous['allocator_runtime_source_identity']
        if previous is not None:
            if 'ev_candidate_selection' in previous:
                extra['ev_candidate_selection'] = previous['ev_candidate_selection']
            if 'opb_candidate_selection' in previous:
                extra['opb_candidate_selection'] = previous['opb_candidate_selection']
        elif (baseline_identity is not None and trading_config.get('l4Distribution') is None
                and (recommendation_context or {}).get('l3_candidate_selection',{}).get('comparison_unit')!='complete_l3_l4_strategy'):
            # Fix the denominator before any candidate artifact read/inference.
            # A source failure is retained, not changed to zero candidates or
            # allowed to suppress the incumbent/other independent shadow owners.
            from services.paired_nav_ev_selection import select_ev_candidates
            try:
                extra['ev_candidate_selection'] = select_ev_candidates(
                    snapshot_id=identity, signal_date=signal_date, query=query)
            except Exception as exc:
                extra['ev_candidate_selection'] = shadow_failure('ev_candidate_selection', exc)
            from services.paired_nav_opb_candidate import select_opb_candidates
            try:
                extra['opb_candidate_selection'] = select_opb_candidates(query=query, signal_date=signal_date)
            except Exception as exc:
                extra['opb_candidate_selection'] = shadow_failure('opb_candidate_selection', exc)
        if atomic_recommendation_inputs is not None:
            extra['atomic_recommendation_inputs'] = json.loads(encode(atomic_recommendation_inputs))
            extra['atomic_recommendation_result'] = json.loads(encode(atomic_recommendation_result))
            if trading_config.get('l4Distribution') is not None:
                from services.strategy_nav_distribution import enabled, capture_history
                if enabled(trading_config, signal_date=signal_date):
                    if previous is not None:
                        extra['atomic_distribution_history'] = previous['atomic_distribution_history']
                    else:
                        from services.l4_opb_selection import allocator_return_history_lookback
                        extra['atomic_distribution_history'] = capture_history(atomic_recommendation_inputs,
                            formal_payloads=recommendation_context['inputs']['payloads'],
                            signal_date=signal_date, capture_source=risk_capture_source,
                            lookback=allocator_return_history_lookback(trading_config['l4Distribution']))
        if allocator_history_context is not None:
            extra['allocator_history_context'] = json.loads(encode(allocator_history_context))
        if execution_environment_reader is not None:
            # A same-parent retry uses the first seal, not today's refreshed
            # Worker response. Legacy immutable captures must remain byte-identical.
            if existing:
                if 'native_execution_environment' in previous:
                    extra['native_execution_environment'] = previous['native_execution_environment']
            else:
                from services.paired_nav_execution_environment import execution_policy
                environment = execution_environment_reader()
                execution_policy(environment)
                extra['native_execution_environment'] = environment
        selection=(recommendation_context or {}).get('l3_candidate_selection') or {}
        if any(c.get('strategy_bundle') is not None for c in selection.get('candidates',[])):
            if previous is not None:
                keys=('strategy_bundle_account','strategy_bundle_native_holdings','strategy_bundle_risk_context')
                previous_context = previous.get('strategy_bundle_context')
                if all(key in previous for key in keys) and previous_context is None:
                    extra.update({key:previous[key] for key in keys})
                elif (not any(key in previous for key in keys)
                        and isinstance(previous_context, dict)
                        and previous_context.get('status') == 'failed'
                        and previous_context.get('stage') == 'strategy_bundle_context'):
                    extra['strategy_bundle_context'] = previous_context
                else:
                    raise ValueError('paired_nav_strategy_original_account_missing')
            else:
                from services.paired_nav_strategy_bundle import capture_strategy_context
                from services.l4_opb_selection import allocator_return_history_lookback
                try:
                    extra.update(capture_strategy_context(selection=selection,recommendation_context=recommendation_context,
                        signal_date=signal_date,query=query,writer=writer,
                        formal_risk_context=allocator_history_context, capture_source=risk_capture_source,
                        lookback=allocator_return_history_lookback(trading_config.get('l4Distribution')),
                        outbox_client=outbox_client))
                except Exception as exc:
                    strategy_failure = shadow_failure('strategy_bundle_context', exc)
                    extra['strategy_bundle_context'] = strategy_failure
                    logger.warning(
                        'paired_nav_strategy_bundle_context_failed stage=%s reason=%s error_type=%s',
                        strategy_failure['stage'],
                        strategy_failure['reason'],
                        strategy_failure['error_type'],
                    )
        learning_defer_events: list[dict[str, Any]] = []
        receipt = freeze_snapshot(signal_date=signal_date, source_run_id=source_run_id,
            snapshot_kind='allocation_context', query=query, writer=writer,
            paper_query=paper_query, paper_writer=paper_writer, store=store,
            outbox_client=outbox_client, learning_defer_sink=learning_defer_events.append,
            content={
                **extra,
                'allocator_source_identity': allocator_source_identity(), 'inputs': inputs,
                'trading_config': trading_config, 'risk_config': risk_config,
                'model_predictions': model_predictions,
                'recommendation_context': recommendation_context,
                'formal_baseline_identity': baseline_identity,
                'capture': captured[0], 'formal_output': allocation_projection(output),
                'production_effect': False, 'promotion_allowed': False,
                'execution_evidence_status': 'awaiting_paired_execution_owner',
                'nav_maturity_credit': 0,
            })
    except Exception as exc:
        return output, shadow_failure('allocation_context_seal', exc)
    if control_result is not None and control_result['status'] == 'failed':
        return output, {**shadow_failure('opb_control_execution',
            ValueError(control_result['reason'])), 'snapshot_id': receipt['snapshot_id'],
            'opb_control_execution': control_result}
    return output, {'status': 'allocation_context_frozen', 'snapshot_id': receipt['snapshot_id'],
                    **({'opb_control_execution': control_result} if control_result is not None else {}),
                    **({'learning_projection': learning_defer_events[0]} if learning_defer_events else {}),
                    'prospective': bool(receipt['prospective']), 'nav_maturity_credit': 0,
                    'execution_evidence_status': 'awaiting_paired_execution_owner'}


def replay_frozen_allocation(*, snapshot_id: str, query: Query, run_allocation=None) -> dict[str, Any]:
    from services.recommendation_service import apply_sparse_tangent_allocation

    frozen = read_snapshot(query, snapshot_id)
    if frozen['manifest']['snapshot_kind'] != 'allocation_context':
        raise ValueError('paired_nav_allocation_context_required')
    packet = frozen['payload']['content']
    if packet.get('status') == 'not_applicable_no_formal_ml_ensemble':
        return {'snapshot_id': snapshot_id, 'allocation_replay_decision': 'NOT_APPLICABLE',
                'reason': packet['status'], 'execution_parity_decision': 'MISSING',
                'nav_maturity_credit': 0, 'promotion_allowed': False}
    if packet['allocator_source_identity'] != allocator_source_identity():
        raise ValueError('paired_nav_allocator_source_changed')
    if packet['inputs']['alpha_policy'].get('l4Distribution') is not None:
        replay = allocation_projection(apply_sparse_tangent_allocation(**packet['inputs']))
    elif run_allocation is not None and 'nav_control_context' not in packet['inputs']:
        replay = allocation_projection(run_allocation(**packet['inputs']))
    else:
        from services.paired_nav_intervention import run_isolated_allocation
        replay = run_isolated_allocation(inputs=packet['inputs'],
            inherited_state=packet['capture'].get('inherited_state') or {})['output']
    matches = replay == packet['formal_output']
    return {'snapshot_id': snapshot_id, 'allocation_replay_decision': 'PASS' if matches else 'FAIL',
            'expected_checksum': digest(packet['formal_output']), 'actual_checksum': digest(replay),
            'execution_parity_decision': 'MISSING', 'nav_maturity_credit': 0, 'promotion_allowed': False}


# ---------------------------------------------------------------------------
# Card #1046 (cloudsql-migration): PG-native SQL equivalent matching existing
# paper registry entry byte-for-byte (additive only).
# ---------------------------------------------------------------------------
PG_LOOKUP_EXISTING_ALLOCATION_CONTEXT_SQL = (
    "SELECT snapshot_id FROM paper.allocation_context_manifests_v1 WHERE snapshot_id = $1"
)

