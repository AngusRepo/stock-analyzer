"""Concurrency and lost-ACK recovery for the original Active-8 atomic publisher.

No efficacy evaluator, promotion permission, new table or alternate publisher.
Guards execute inside the same D1 batch as the original pointer/history writes.
"""
import json
import re


TABLES = frozenset({'model_artifact_registry', 'model_champion_pointers', 'model_champion_history',
                   'active8_ensemble_artifacts_v1', 'active8_ensemble_pointer_v1',
                   'paired_nav_review_records_v1', 'paired_nav_review_parts_v1'})
BASE_IDENTITY = ('artifact_id', 'model_name', 'version', 'checksum', 'candidate_type',
                 'training_run_id', 'artifact_path', 'metadata_path', 'offline_evidence_json')
ENSEMBLE_IDENTITY = ('artifact_id', 'cohort_id', 'training_run_id', 'payload_json',
                     'payload_checksum', 'base_artifact_set_checksum', 'validation_decision')


def _snapshot_guards(table, where, params, rows):
    """NULL-safe exact source snapshots; malformed JSON aborts the whole batch.

    Identifiers and predicates are internal constants, never request input.
    Separate row statements stay below D1's per-statement binding limit.
    """
    if table not in TABLES:
        raise ValueError('active8_bundle_guard_table_invalid')
    failure = "json('active8_bundle_concurrent_change')"
    guards = [(f'SELECT CASE WHEN (SELECT COUNT(*) FROM {table} WHERE {where})=? '
               f'THEN 1 ELSE {failure} END', [*params, len(rows)])]
    for row in rows:
        columns = sorted(row)
        if not columns or any(not re.fullmatch(r'[a-z][a-z0-9_]*', key) for key in columns):
            raise ValueError('active8_bundle_guard_columns_invalid')
        condition = ' AND '.join(f'{key} IS ?' for key in columns)
        guards.append((f'SELECT CASE WHEN EXISTS(SELECT 1 FROM {table} WHERE {condition}) '
                       f'THEN 1 ELSE {failure} END', [row[key] for key in columns]))
    return guards


def _read_source_set(query, reads, columns=None):
    """Two complete observations, each from one SQL snapshot instead of five HTTP reads.

    Every column is preserved, including unknown added columns and NULLs. The
    second observation remains fresh; this is no cache or weaker CAS guard.
    """
    if columns is None:
        schema = query("SELECT t.value AS table_name,p.name AS column_name "
            "FROM json_each(?) t JOIN pragma_table_info(t.value) p ORDER BY t.value,p.cid",
            [json.dumps([table for table, _, _ in reads])])
        columns = {table: [] for table, _, _ in reads}
        for row in schema:
            name = row['column_name']
            if row['table_name'] not in columns or not re.fullmatch(r'[a-z][a-z0-9_]*', name):
                raise RuntimeError('active8_bundle_source_schema_invalid')
            columns[row['table_name']].append(name)
        if any(not names for names in columns.values()):
            raise RuntimeError('active8_bundle_source_schema_missing')
        columns = {table: sorted(names) for table, names in columns.items()}
    selects, bindings = [], []
    for table, where, params in reads:
        # Scalar json_quote concatenation avoids D1's 32-argument function cap.
        fields = ["'\"" + name + "\":' || json_quote(\"" + name + "\")" for name in columns[table]]
        packed = "'{' || " + " || ',' || ".join(fields) + " || '}'"
        selects.append(f"SELECT '{table}' AS source_table,{packed} AS source_row FROM {table} WHERE {where}")
        bindings.extend(params)
    result = {table: [] for table, _, _ in reads}
    for row in query(' UNION ALL '.join(selects), bindings):
        result[row['source_table']].append(json.loads(row['source_row']))
    return [result[table] for table, _, _ in reads], columns


def _expected_promotion_receipt(ensemble_row, selected_models):
    return {
        'schema_version': 'active8-ensemble-atomic-promotion-evidence-v1',
        'training_run_id': ensemble_row['training_run_id'],
        'ensemble_artifact_id': ensemble_row['artifact_id'],
        'ensemble_payload_checksum': ensemble_row['payload_checksum'],
        'base_artifact_set_checksum': ensemble_row['base_artifact_set_checksum'],
        'selected_models': list(selected_models),
        'validation': json.loads(ensemble_row['payload_json'])['validation'],
    }


def _verify_reinstate_eligibility(*, live_ensemble, live_base, selected_models, all_histories):
    """Fail-closed reinstate check: archived only, prior production with complete exact receipt, unchanged identity."""
    if live_ensemble['state'] == 'rejected':
        raise RuntimeError('active8_bundle_reinstate_ensemble_rejected')
    if any(live_base[name]['state'] == 'rejected' for name in sorted(live_base)):
        raise RuntimeError('active8_bundle_reinstate_base_rejected')
    if live_ensemble['state'] == 'candidate':
        raise RuntimeError('active8_bundle_reinstate_never_production')
    if live_ensemble['state'] != 'archived' or live_ensemble['production_effect'] != 0:
        raise RuntimeError('active8_bundle_reinstate_ensemble_not_archived')
    if any(live_base[name]['state'] not in {'archived', 'production'} for name in selected_models):
        raise RuntimeError('active8_bundle_reinstate_never_production')
    try:
        payload = json.loads(live_ensemble['payload_json'])
        expected_receipt = _expected_promotion_receipt(live_ensemble, selected_models)
    except (ValueError, TypeError, KeyError) as exc:
        raise RuntimeError('active8_bundle_reinstate_identity_changed') from exc
    base_artifacts = payload.get('base_artifacts') if isinstance(payload, dict) else None
    if not isinstance(base_artifacts, dict) or set(base_artifacts) != set(selected_models):
        raise RuntimeError('active8_bundle_reinstate_identity_changed')
    for name in selected_models:
        expected_base = base_artifacts.get(name) or {}
        live_row = live_base[name]
        if (str(live_row.get('artifact_id') or '') != str(expected_base.get('artifact_id') or '')
                or str(live_row.get('version') or '') != str(expected_base.get('version') or '')
                or str(live_row.get('checksum') or '').lower() != str(expected_base.get('checksum') or '').lower()):
            raise RuntimeError('active8_bundle_reinstate_identity_changed')
    if not selected_models:
        raise RuntimeError('active8_bundle_reinstate_history_receipt_missing')

    ensemble_id = live_ensemble['artifact_id']
    parsed_rows = []
    for row in all_histories:
        try:
            receipt = json.loads(row.get('evidence_json') or '')
        except (ValueError, TypeError):
            receipt = None
        parsed_rows.append((row, receipt if isinstance(receipt, dict) else None))

    ensemble_rows = [
        (row, receipt) for row, receipt in parsed_rows
        if receipt is not None and receipt.get('ensemble_artifact_id') == ensemble_id
    ]
    if not ensemble_rows:
        base_ids = {name: live_base[name]['artifact_id'] for name in selected_models}
        base_rows = [
            (row, receipt) for row, receipt in parsed_rows
            if row.get('model_name') in base_ids and row.get('artifact_id') == base_ids[row['model_name']]
        ]
        if any(row.get('evidence_grade') != 'exact' or row.get('source') != 'model_champion_history'
               or receipt is None or not receipt
               for row, receipt in base_rows):
            raise RuntimeError('active8_bundle_reinstate_receipt_not_exact')
        raise RuntimeError('active8_bundle_reinstate_history_receipt_missing')

    by_effective = {}
    for row, receipt in ensemble_rows:
        eff = row.get('effective_at')
        if isinstance(eff, str) and eff:
            by_effective.setdefault(eff, []).append((row, receipt))

    identity_mismatch_seen = False
    for effective_at in sorted(by_effective, reverse=True):
        group = by_effective[effective_at]
        if len(group) != len(selected_models):
            continue
        by_name = {row['model_name']: (row, receipt) for row, receipt in group}
        if set(by_name) != set(selected_models):
            continue
        if not all(row.get('source') == 'model_champion_history' and row.get('evidence_grade') == 'exact'
                   for row, _ in group):
            continue
        first_receipt = group[0][1]
        if not all(receipt == first_receipt for _, receipt in group):
            continue
        if first_receipt.get('schema_version') != expected_receipt['schema_version']:
            continue
        receipt_identity_ok = all(first_receipt.get(k) == v for k, v in expected_receipt.items())
        base_identity_ok = all(
            by_name[name][0].get('artifact_id') == live_base[name]['artifact_id']
            and by_name[name][0].get('version') == live_base[name]['version']
            for name in selected_models
        )
        if receipt_identity_ok and base_identity_ok:
            return effective_at
        identity_mismatch_seen = True

    if identity_mismatch_seen:
        raise RuntimeError('active8_bundle_reinstate_identity_changed')
    raise RuntimeError('active8_bundle_reinstate_receipt_not_exact')


def prepare_bundle_transaction(*, query, by_model, supplied_pointers, ensemble_row, selected_models, reinstate=False):
    """Re-read source state, return transaction guards or a verified old commit."""
    model_names = sorted(by_model)
    placeholders = ','.join('?' for _ in model_names)
    sel_placeholders = ','.join('?' for _ in selected_models)
    if reinstate:
        history_read = (
            'model_champion_history',
            f'model_name IN ({sel_placeholders}) AND (retired_at IS NULL OR artifact_id IN ({sel_placeholders}))',
            [*selected_models, *[by_model[name]['artifact_id'] for name in selected_models]],
        )
    else:
        history_read = ('model_champion_history', f'retired_at IS NULL AND model_name IN ({sel_placeholders})', selected_models)
    reads = [
        ('model_artifact_registry', f'artifact_id IN ({placeholders})',
         [by_model[name]['artifact_id'] for name in model_names]),
        ('model_champion_pointers', f'model_name IN ({placeholders})', model_names),
        ('active8_ensemble_artifacts_v1', 'artifact_id=?', [ensemble_row['artifact_id']]),
        ('active8_ensemble_pointer_v1', 'singleton_id=1', []),
        history_read,
    ]
    observations, source_columns = _read_source_set(query, reads)
    snapshots = [(table, where, params, rows) for (table, where, params), rows in zip(reads, observations)]
    base_rows, pointers, ensembles, ensemble_pointers, all_histories = [item[3] for item in snapshots]
    histories = [row for row in all_histories if row.get('retired_at') is None] if reinstate else all_histories
    live_base = {row['model_name']: row for row in base_rows}
    live_pointers = {row['model_name']: row for row in pointers}
    expected_pointers = {row['model_name']: row for row in supplied_pointers if row['model_name'] in by_model}
    if (len(live_base) != len(base_rows) or set(live_base) != set(by_model)
            or len(ensembles) != 1 or len(ensemble_pointers) > 1
            or len(expected_pointers) != len([p for p in supplied_pointers if p['model_name'] in by_model])):
        raise RuntimeError('active8_bundle_current_source_cardinality')
    live_ensemble = ensembles[0]
    if (any(live_ensemble.get(k) != ensemble_row.get(k) for k in ENSEMBLE_IDENTITY)
            or any(live_base[name].get(k) != by_model[name].get(k)
                   for name in model_names for k in BASE_IDENTITY)):
        raise RuntimeError('active8_bundle_current_artifact_changed')
    pointer = ensemble_pointers[0] if ensemble_pointers else None
    same_owner = pointer is not None and pointer['artifact_id'] == ensemble_row['artifact_id']
    if same_owner:
        # Recovery must prove the old commit, never re-authorize or repair a
        # partial/corrupt record by mutating history a second time.
        try:
            receipt = json.loads(pointer['promotion_evidence_json'])
        except (ValueError, TypeError) as exc:
            raise RuntimeError('active8_bundle_committed_receipt_invalid') from exc
        expected_receipt = _expected_promotion_receipt(ensemble_row, selected_models)
        valid = (isinstance(receipt, dict) and all(receipt.get(k) == v for k, v in expected_receipt.items())
                 and live_ensemble['state'] == 'production' and live_ensemble['production_effect'] == 1
                 and all(pointer.get(k) == ensemble_row[k] for k in ('cohort_id', 'payload_checksum', 'base_artifact_set_checksum'))
                 and bool(pointer.get('promoted_at')) and len(histories) == len(selected_models))
        for name in selected_models:
            base, current = live_base[name], live_pointers.get(name, {})
            history = [row for row in histories if row['model_name'] == name]
            valid = valid and (base['state'] == 'production'
                and current.get('champion_artifact_id') == base['artifact_id']
                and current.get('champion_version') == base['version']
                and len(history) == 1 and history[0]['artifact_id'] == base['artifact_id']
                and history[0]['version'] == base['version'] and history[0]['evidence_grade'] == 'exact')
            try:
                valid = valid and json.loads(current.get('promotion_evidence_json', '{}')) == receipt
                valid = valid and json.loads(history[0]['evidence_json']) == receipt
            except (ValueError, TypeError, IndexError):
                valid = False
        if not valid:
            raise RuntimeError('active8_bundle_committed_receipt_invalid')
        # A concurrent writer after the initial reads must not produce a mixed
        # recovery receipt. No D1/KV writes are used for recovery.
        def ordered(rows):
            return sorted(json.dumps(row, sort_keys=True, allow_nan=False) for row in rows)
        repeated, repeated_columns = _read_source_set(query, reads)
        if repeated_columns != source_columns:
            raise RuntimeError('active8_bundle_recovery_source_changed')
        if any(ordered(observed) != ordered(rows) for observed, (_, _, _, rows) in zip(repeated, snapshots)):
            raise RuntimeError('active8_bundle_recovery_source_changed')
        return {'guards': [], 'recovered_existing_commit': True, 'confirmed_at': pointer['promoted_at'],
                'promotion_evidence': receipt}
    reinstated_from_effective_at = None
    if reinstate:
        reinstated_from_effective_at = _verify_reinstate_eligibility(
            live_ensemble=live_ensemble, live_base=live_base,
            selected_models=selected_models, all_histories=all_histories,
        )
    elif live_ensemble['state'] != 'candidate' or live_ensemble['production_effect'] != 0:
        raise RuntimeError('active8_bundle_current_candidate_not_adoptable')
    if any(live_base[name]['state'] != by_model[name]['state'] for name in model_names):
        raise RuntimeError('active8_bundle_current_base_lifecycle_changed')
    if set(expected_pointers) != set(live_pointers) or any(
            live_pointers[name].get(key) != expected_pointers[name].get(key)
            for name in live_pointers for key in ('champion_artifact_id', 'champion_version')):
        raise RuntimeError('active8_bundle_current_baseline_changed')
    guards = [guard for table, where, params, rows in snapshots
              for guard in _snapshot_guards(table, where, params, rows)]
    result = {'guards': guards, 'recovered_existing_commit': False,
              'current_pointers': [dict(row) for row in pointers]}
    if reinstate:
        result['reinstated_from_effective_at'] = reinstated_from_effective_at
    return result
