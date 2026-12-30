"""Freeze every executable candidate bundle before dispatch; no latest-only cut.

Registry candidates remain the admission owner. This does not retire a running
NAV experiment or grant serving authority when the registry changes state.
"""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json

from services.alpha_model_roster import model_order
from services.active_model_policy import ACTIVE_ALPHA_MODELS
from services.active8_score_semantics import normalize_active8_challenger_scores
from services.paired_nav_journal import digest, _timestamp, read_snapshot
from services.paired_nav_l3_candidate import _identity, _validate_payload_identity


def registered_candidate_pins(*, signal_date, query):
    """A mutable registry status cannot silently end a registered NAV account.

    Read the latest immutable registration per pair, not a mutable latest-model
    pointer. Retirement must be resolved by the NAV lifecycle owner, not by a
    training job replacing a base artifact. No retirement is inferred here.
    """
    from services.paired_nav_lifecycle import registered_pairs
    manifests = [entry['execution']['manifest']
                 for entry in registered_pairs(signal_date=signal_date, query=query)]
    pins = []
    for row in manifests:
        execution = read_snapshot(query, row['snapshot_id'])
        packet = execution['payload']['content']
        if packet.get('owner') != 'ensemble':
            continue
        allocation = read_snapshot(query, packet['allocation_snapshot_id'])
        plan = allocation['payload']['content']
        if (allocation['manifest']['snapshot_kind'] != 'allocation_pair'
                or allocation['manifest']['prospective'] != 1
                or allocation['manifest']['signal_date'] != execution['manifest']['signal_date']
                or any(packet.get(k) != plan.get(k) for k in
                       ('pair_id', 'owner', 'candidate_checksum', 'baseline_checksum'))):
            raise ValueError('paired_nav_l3_registered_pin_parent_mismatch')
        parent = read_snapshot(query, plan['allocation_context_snapshot_id'])
        selection = parent['payload']['content']['recommendation_context']['l3_candidate_selection']
        matches = [c for c in selection['candidates']
                   if c['artifact']['payload_checksum'] == plan['candidate_checksum']]
        if len(matches) != 1:
            raise ValueError('paired_nav_l3_registered_pin_candidate_missing')
        candidate = deepcopy(matches[0])
        _validate_payload_identity(candidate['registry'], candidate['artifact'])
        candidate['registered_pair'] = {k: plan[k] for k in
            ('pair_id', 'baseline_checksum', 'configuration_checksum')}
        candidate['registered_pair']['execution_snapshot_id'] = row['snapshot_id']
        pins.append(candidate)
    return pins



def freeze_candidate_selection_context(*, signal_date, universe_frozen_at, declarations, saved=None, now=None):
    """Freeze the model inventory when it is selected, after the L1.5 universe.

    The universe timestamp is not rewritten. Retry uses its first declaration
    and clock, so a later registry/model change cannot enter an in-flight trial.
    """
    clock = now or datetime.now(timezone.utc)
    if clock.tzinfo is None:
        raise ValueError('paired_nav_l3_selection_clock_naive')
    universe = _timestamp(universe_frozen_at)
    if saved is not None:
        if (saved.get('schema_version') != 'paired-nav-l3-selection-context-v1'
                or saved.get('context_checksum') != digest({k:v for k,v in saved.items() if k != 'context_checksum'})
                or saved.get('signal_date') != signal_date
                or saved.get('universe_frozen_at') != universe_frozen_at
                or not universe <= _timestamp(saved['candidate_frozen_at']) <= clock):
            raise ValueError('paired_nav_l3_selection_context_changed')
        return deepcopy(saved)
    if declarations is None:
        return None
    if not universe <= clock:
        raise ValueError('paired_nav_l3_selection_before_universe')
    if (clock.astimezone(timezone(timedelta(hours=8))).date().isoformat() < signal_date
            or clock.astimezone(timezone.utc).date().isoformat() > signal_date):
        raise ValueError('paired_nav_l3_selection_outside_prospective_window')
    body = {'schema_version': 'paired-nav-l3-selection-context-v1', 'signal_date': signal_date,
        'universe_frozen_at': universe_frozen_at, 'candidate_frozen_at': clock.isoformat(),
        'declarations': deepcopy(declarations), 'production_effect': False}
    return {**body, 'context_checksum': digest(body)}

def prepare_candidate_requests(*, signal_date, decision_cutoff, sequence_series,
                               query, project, subsets, strategy_bundles=None):
    cutoff = _timestamp(decision_cutoff)
    if (cutoff.astimezone(timezone(timedelta(hours=8))).date().isoformat() < signal_date
            or cutoff.date().isoformat() > signal_date):
        raise ValueError('paired_nav_l3_dispatch_cutoff_invalid')
    selected = query("SELECT * FROM active8_ensemble_artifacts_v1 WHERE state='candidate' "
        "AND production_effect=0 AND julianday(created_at)<=julianday(?) "
        "AND knowledge_cutoff_date<=? ORDER BY created_at,artifact_id", [decision_cutoff, signal_date])
    registered = registered_candidate_pins(signal_date=signal_date, query=query)
    packets = {row['payload_checksum']: {'registry': row, 'artifact': json.loads(row['payload_json'])}
               for row in selected}
    for candidate in registered:
        key = candidate['artifact']['payload_checksum']
        if key in packets:
            if packets[key]['artifact'] != candidate['artifact']:
                raise ValueError('paired_nav_l3_registered_artifact_changed')
            packets[key].setdefault('registered_pairs', []).append(candidate['registered_pair'])
        else:
            packets[key] = {**candidate, 'registered_pairs': [candidate['registered_pair']]}
    bundles, candidates = {}, []
    for packet in packets.values():
        row, artifact = packet['registry'], packet['artifact']
        _validate_payload_identity(row, artifact)
        created = datetime.fromisoformat(row['created_at'].replace('Z', '+00:00'))
        created = created.replace(tzinfo=timezone.utc) if created.tzinfo is None else created
        if (created > cutoff or row['state'] != 'candidate' or row['production_effect'] != 0
                or artifact['knowledge_cutoff_date'] > signal_date):
            raise ValueError('paired_nav_l3_dispatch_candidate_time_invalid')
        base = artifact['observation_artifacts']
        try:
            order = model_order(base, complete=True)
        except ValueError as exc:
            raise ValueError('paired_nav_l3_dispatch_base_set_invalid') from exc
        key = digest(base)
        candidates.append({'registry': deepcopy(row), 'artifact': artifact, 'bundle_key': key,
            'registered_pairs': packet.get('registered_pairs') or []})
        if key in bundles:
            continue
        ids = [base[name]['artifact_id'] for name in order]
        rows = query('SELECT * FROM model_artifact_registry WHERE artifact_id IN ('
                     + ','.join('?' for _ in ids) + ')', ids)
        by_model = {row['model_name']: row for row in rows}
        if len(rows) != len(ids) or set(by_model) != set(base):
            raise ValueError('paired_nav_l3_dispatch_base_registry_missing')
        for name, expected in base.items():
            if _identity(by_model[name]) != expected:
                raise ValueError('paired_nav_l3_dispatch_base_identity_mismatch')
        projection = project({'selected': rows, 'suppressed': []})
        projected = projection['candidates']
        suppressed = [r for r in projection['suppressions']
                      if r.get('schema_version') != 'active8-shadow-suppression-summary-v1'
                      or r.get('total_count') != 0]
        if suppressed or len(projected) != len(ids):
            raise ValueError('paired_nav_l3_dispatch_base_contract_invalid')
        contracts = {r['model']: {**r['schema']['sequence_contract'], 'artifact_path': r['artifact_path']}
            for r in projected if r['model'] in set(order[5:])}
        usable, _ = subsets(sequence_series, contracts=contracts)
        bundles[key] = {'bundle_key': key, 'candidates': projected,
            'sequence_series_by_model': usable, 'sequence_contracts': contracts}
    requests = list(bundles.values())
    selection = {'schema_version': 'paired-nav-l3-candidate-selection-v2',
        'signal_date': signal_date, 'decision_cutoff': decision_cutoff,
        'status': 'candidate_ensembles_frozen' if candidates else 'awaiting_matching_executable_ensemble',
        'candidates': candidates, 'requests': requests, 'request_checksum': digest(requests),
        'production_effect': False}
    from services.paired_nav_strategy_bundle import attach_strategy_bundles
    return attach_strategy_bundles(selection,declarations=strategy_bundles,registered=registered)


def capture_candidate_selection(*, state, predictions):
    selection = deepcopy(state['paired_nav_l3_dispatch'])
    if selection.get('status') == 'failed':
        raise ValueError('paired_nav_l3_dispatch_failed')
    if selection.get('signal_date') != state['run_date']:
        raise ValueError('paired_nav_l3_dispatch_date_mismatch')
    requests = selection['requests']
    if digest(requests) != selection['request_checksum']:
        raise ValueError('paired_nav_l3_dispatch_checksum_invalid')
    inference = (state.get('modal_prediction_bundle') or {}).get('paired_nav_l3_inference') or {}
    if (inference.get('schema_version') != 'paired-nav-l3-inference-v1'
            or inference.get('request_checksum') != selection['request_checksum']
            or inference.get('production_effect') is not False or inference.get('status') != 'complete'
            or set(inference.get('bundles') or {}) != {r['bundle_key'] for r in requests}):
        raise ValueError('paired_nav_l3_dispatch_inference_missing_or_failed')
    maps = {}
    context = state['pipeline_modal_serving_context']
    for request in requests:
        key = request['bundle_key']
        record = inference['bundles'][key]
        bundle = record.get('result') or {}
        manifest = deepcopy(context['serving_manifest'])
        manifest['active8_shadow_candidates'] = request['candidates']
        manifest['active8_shadow_suppressions'] = []
        identities = {r['model']: {k: r[k] for k in (
            'version', 'artifact_id', 'artifact_path', 'metadata_path', 'checksum')}
            for r in request['candidates']}
        if (record.get('status') != 'complete' or bundle.get('serving_manifest_digest') != digest(manifest)
                or bundle.get('active8_shadow_artifact_identities') != identities
                or bundle.get('run_date') != state['run_date']
                or bundle.get('run_id') != state.get('producer_run_id')
                or bundle.get('modal_source_sha') != context['expected_source_sha']):
            raise ValueError('paired_nav_l3_dispatch_result_identity_mismatch')
        rows = bundle.get('predict_batch_v2_results') or []
        by_symbol = {r.get('symbol'): r for r in rows}
        if len(rows) != len(by_symbol) or set(by_symbol) != set(predictions):
            raise ValueError('paired_nav_l3_dispatch_feature_universe_mismatch')
        arm = deepcopy(predictions)
        for symbol, pred in arm.items():
            row = by_symbol[symbol]
            if row.get('error'):
                raise ValueError('paired_nav_l3_dispatch_feature_failed')
            for field in ('challenger_raw_model_scores', 'challenger_model_score_lineage'):
                pred.pop(field, None)
            pred['challenger_rank_scores'] = deepcopy(row.get('challenger_rank_scores') or {})
            pred['challenger_model_signals'] = {}
        sequences = (bundle.get('active8_sequence_shadow_raw') or {}).get('candidates') or {}
        for name in request['sequence_contracts']:
            seq = sequences.get(name) or {}
            expected = {str(r.get('symbol') or r.get('stock_id'))
                        for r in request['sequence_series_by_model'][name]}
            results = seq.get('results') or []
            expected_status = 'complete' if expected else 'insufficient_sequence_input'
            if (seq.get('status') != expected_status or seq.get('identity') != identities[name]
                    or len(results) != len(expected) or {r.get('symbol') for r in results} != expected):
                raise ValueError('paired_nav_l3_dispatch_sequence_incomplete')
            for row in results:
                if row.get('error'):
                    raise ValueError('paired_nav_l3_dispatch_sequence_failed')
                arm[row['symbol']]['challenger_model_signals'][name] = deepcopy(row)
        normalize_active8_challenger_scores(arm,
            candidate_rows={r['model']: r for r in request['candidates']}, run_date=state['run_date'])
        maps[key] = arm
    selection['predictions_by_bundle'] = maps
    return selection


# ── Card #954 (P1 learning Batch 954-ng-2): PG-native SQL (additive; D1 unchanged) ──

_PAIRED_NAV_L3_ENSEMBLE_ARTIFACT_COLS = (
    "artifact_id, cohort_id, training_run_id, knowledge_cutoff_date, schema_version, "
    "payload_json, payload_checksum, base_artifact_set_checksum, validation_decision, "
    "validation_json, archive_uri, state, production_effect, created_at, updated_at"
)

_PAIRED_NAV_L3_MODEL_REGISTRY_COLS = (
    "artifact_id, model_name, version, candidate_type, state, artifact_path, metadata_path, "
    "training_run_id, training_manifest_path, trained_from_snapshot, evaluation_baseline_version, "
    "final_compared_to, feature_policy_version, checksum, source_run_date, is_monthly, "
    "offline_gate_status, offline_gate_decision, offline_gate_failed_gates, offline_evidence_json, "
    "live_gate_status, live_evidence_json, promotion_decision, approval_state, created_at, updated_at"
)

PAIRED_NAV_L3_DISPATCH_CANDIDATE_ENSEMBLES_PG_SQL = f"""
SELECT {_PAIRED_NAV_L3_ENSEMBLE_ARTIFACT_COLS}
  FROM learning.active8_ensemble_artifacts_v1
 WHERE state = 'candidate'
   AND production_effect = 0
   AND sv_compat.julianday(created_at) <= sv_compat.julianday($1::text)
   AND knowledge_cutoff_date <= $2
 ORDER BY created_at ASC, artifact_id ASC
""".strip()


def build_paired_nav_l3_dispatch_base_registry_pg_sql(count: int) -> str:
    if not isinstance(count, int) or count < 1:
        raise ValueError("paired_nav_l3_dispatch_base_registry_count_invalid")
    slots = ", ".join(f"${idx}" for idx in range(1, count + 1))
    return (
        f"SELECT {_PAIRED_NAV_L3_MODEL_REGISTRY_COLS} "
        f"FROM learning.model_artifact_registry "
        f"WHERE artifact_id IN ({slots}) "
        f"ORDER BY artifact_id ASC"
    )
