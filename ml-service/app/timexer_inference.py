"""Version-bound TimeXer inference over the shared immutable PIT feature prep.

Read one feature shard at a time and generate at most 64 window tensors. Neither
the controller nor Modal RPC transports the five-year 137-column matrix.
"""
from __future__ import annotations

import hashlib
import io
import json
import time
import numpy as np

from .sequence_training import (
    SERVING_CALENDAR_LOOKBACK_SESSIONS,
    canonical_session_calendar,
    dropped_window_sessions,
    validate_serving_calendar,
)
from .timexer_contract import metadata_contract, SCORE_SEMANTIC, canonical_checksum
from .timexer_runtime import load_checkpoint, predict_asof


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def feature_receipt(bucket, reference, signal_date, *, expected_semantic="formal137-pit-asof-source-quality-v3"):
    from .formal_feature_contract import validate_feature_names, FEATURE131_SEMANTIC
    if (reference.get('schema_version') != 'timexer-feature-source-v1'
            or reference.get('signal_date') != signal_date
            or reference.get('status') != 'ready'
            or reference.get('training_dispatched') is not False):
        raise ValueError('timexer_feature_reference_invalid')
    prefix = reference['source_gcs_prefix'].rstrip('/')
    if not prefix.startswith('universal/oof_forward_prep_v2/') or '..' in prefix.split('/'):
        raise ValueError('timexer_feature_prefix_invalid')
    receipt = json.loads(bucket.blob(prefix+'/prep/immutable_receipt.json').download_as_bytes())
    unsigned = {k:v for k,v in receipt.items() if k != 'receipt_checksum'}
    digest = _sha(json.dumps(unsigned, sort_keys=True).encode('utf-8'))
    if (digest != receipt.get('receipt_checksum')
            or digest != reference.get('source_receipt_checksum')
            or receipt.get('business_date') != signal_date
            or receipt.get('output_gcs_prefix') != prefix
            or receipt.get('status') != 'ready'
            or receipt.get('training_dispatched') is not False
            or receipt.get('feature_semantic_version') != expected_semantic
            or receipt.get('feature_imputation_semantic') != 'prior_252_row_median_then_zero_v2'):
        raise ValueError('timexer_feature_receipt_mismatch')
    count = receipt.get('batch_count')
    batch_paths = (
        {f'{prefix}/prep/batch_{i}.npz' for i in range(count)}
        if isinstance(count, int) and count > 0 else set()
    )
    names_path = f'{prefix}/prep/feature_names.json'
    checksums = receipt.get('output_checksums') or {}
    # Synchronous prep seals shards; event-driven prep also seals feature names.
    if (not batch_paths or receipt.get('feature_names_path') != names_path
            or set(checksums) not in (batch_paths, batch_paths | {names_path})):
        raise ValueError('timexer_feature_inventory_invalid')
    from .features import FEATURE_COLS
    names_raw = bucket.blob(names_path).download_as_bytes()
    if expected_semantic == FEATURE131_SEMANTIC and names_path not in checksums:
        raise ValueError("formal131_feature_names_checksum_required")
    if names_path in checksums and _sha(names_raw) != checksums[names_path]:
        raise ValueError('timexer_feature_names_checksum_mismatch')
    names = json.loads(names_raw)
    validate_feature_names(names, expected_semantic, FEATURE_COLS)
    return receipt


def batch_predict(*, series_list, artifact_identity, feature_source, signal_date,
                  version, horizon_used=5, bucket=None, pit_feature_sources=None,
                  expected_sessions=None, receipt_out=None):
    import torch
    from .model_store import _get_bucket
    started = time.monotonic()
    identity = artifact_identity or {}
    if (identity.get('model') != 'TimeXer' or identity.get('version') != version
            or horizon_used != 5 or any(not identity.get(k) for k in
                ('artifact_id','artifact_path','metadata_path','checksum'))):
        raise ValueError('timexer_serving_identity_invalid')
    if not torch.cuda.is_available():
        raise ValueError('timexer_verified_cuda_runtime_required')
    bucket = bucket if bucket is not None else _get_bucket()
    metadata = json.loads(bucket.blob(identity['metadata_path']).download_as_bytes())
    config = metadata_contract(metadata)
    if (any(metadata.get(k) != identity[k] for k in ('version','artifact_path'))
            or canonical_checksum(metadata.get('checksum')) != canonical_checksum(identity['checksum'])):
        raise ValueError('timexer_metadata_identity_mismatch')
    from .pit_contract import artifact_contract_version
    pit_version = artifact_contract_version(metadata)
    if pit_version is not None:
        # A PIT-trained artifact reads only the prep built under its own contract (C28-02 P2 T1);
        # the receipt check below still requires the exact version.
        feature_source = (pit_feature_sources or {}).get(pit_version)
        if not isinstance(feature_source, dict):
            raise ValueError('timexer_pit_feature_source_missing')
    if feature_source.get('schema_version') == 'timexer-feature-source-set-v1':
        feature_source = (feature_source.get('sources') or {}).get(config['feature_history_schema'])
        if not isinstance(feature_source, dict):
            raise ValueError('timexer_feature_version_source_missing')
    from .formal_feature_contract import FEATURE131_SEMANTIC, LEGACY_SEMANTIC, FEATURES131, FEATURES131_SHA256
    projection = None
    expected_source_semantic = config['feature_history_schema']
    if feature_source.get('schema_version') == 'timexer-feature-projection-v1':
        projection = feature_source
        if (config['feature_history_schema'] != FEATURE131_SEMANTIC
                or projection.get('target_semantic') != FEATURE131_SEMANTIC
                or projection.get('feature_names_sha256') != FEATURES131_SHA256
                or not isinstance(projection.get('source'), dict)):
            raise ValueError('timexer_feature_projection_invalid')
        feature_source = projection['source']
        expected_source_semantic = LEGACY_SEMANTIC
    receipt = feature_receipt(bucket, feature_source, signal_date, expected_semantic=expected_source_semantic)
    if pit_version != receipt.get('pit_contract_version'):
        raise ValueError('pit_contract_version_serving_mismatch')
    if projection and receipt['feature_names_path'] not in receipt['output_checksums']:
        raise ValueError('timexer_projection_names_checksum_required')
    histories = {}
    for row in series_list:
        symbol = str(row.get('symbol') or row.get('stock_id') or '')
        if (not symbol or symbol in histories or row.get('price_basis') != 'finlab_adjusted_close'
                or not row.get('dates') or row['dates'][-1] > signal_date):
            raise ValueError('timexer_price_history_identity_invalid')
        histories[symbol] = (row['dates'], row['prices'])
    union_calendar = sorted({str(d)[:10] for dates, _ in histories.values() for d in dates if d})
    calendar = canonical_session_calendar([{'dates': dates} for dates, _ in histories.values()])
    window_len = int((config.get('architecture') or {}).get('seq_len') or 168)
    dropped_sessions = dropped_window_sessions(
        union_calendar=union_calendar,
        canonical_calendar=calendar,
        window_sessions=window_len,
    )
    cal_check = validate_serving_calendar(
        calendar=calendar,
        expected_sessions=expected_sessions,
        signal_date=signal_date,
        lookback_sessions=SERVING_CALENDAR_LOOKBACK_SESSIONS,
    )
    common_meta = {
        'model': 'TimeXer',
        'version': version,
        'horizon_used': 5,
        'score_semantic_version': SCORE_SEMANTIC,
        'artifact_id': identity['artifact_id'],
        'artifact_checksum': identity['checksum'],
        'feature_receipt_checksum': receipt['receipt_checksum'],
        **({'feature_projection': {'source_semantic': LEGACY_SEMANTIC,
            'target_semantic': FEATURE131_SEMANTIC, 'feature_names_sha256': FEATURES131_SHA256}} if projection else {}),
        'inference_device': 'cuda',
        'matmul_precision': 'high',
    }
    if not cal_check['ok']:
        batch_reason = cal_check['reason']
        missing_sessions = list(cal_check['missing_sessions'])
        results = [
            {
                'symbol': symbol,
                'raw_score': None,
                'forecast_pct': None,
                'available': False,
                'reason': batch_reason,
                'error': batch_reason,
                **({'missing_sessions': missing_sessions} if missing_sessions else {}),
                **common_meta,
            }
            for symbol in histories
        ]
        calendar_receipt = {
            'calendar_sessions': len(calendar),
            'union_sessions': len(union_calendar),
            'dropped_sessions': dropped_sessions,
            'missing_sessions': missing_sessions,
            'calendar_status': batch_reason,
            'reason_counts': {batch_reason: len(results)} if results else {},
            'scored': 0,
            'unavailable': len(results),
            'expected_window_sessions': cal_check['expected_window_sessions'],
            'signal_session_present': bool(calendar and calendar[-1] == str(signal_date)[:10]),
        }
        print('TIMEXER_INFERENCE', config['variant'], len(results), 0,
              round(time.monotonic() - started, 3),
              json.dumps(calendar_receipt, sort_keys=True), flush=True)
        if isinstance(receipt_out, dict):
            receipt_out.clear()
            receipt_out.update(calendar_receipt)
        return results
    torch.set_float32_matmul_precision('high')
    model, settings = load_checkpoint(bucket.blob(identity['artifact_path']).download_as_bytes(),
        expected_checksum=identity['checksum'], expected_variant=config['variant'], device='cuda')
    outputs, seen = {}, set()
    prefix = feature_source['source_gcs_prefix'].rstrip('/')
    for index in range(receipt['batch_count']):
        path = f'{prefix}/prep/batch_{index}.npz'
        digest = receipt['output_checksums'][path]
        raw = bucket.blob(path).download_as_bytes()
        if _sha(raw) != digest:
            raise ValueError('timexer_feature_shard_checksum_mismatch')
        with np.load(io.BytesIO(raw), allow_pickle=True) as shard:
            symbols = shard['symbols'].astype(str)
            dates = shard['dates'].astype(str)
            matrix = shard['X'].astype(np.float32)
        if projection:
            from .features import FEATURE_COLS
            if matrix.ndim != 2 or matrix.shape[1] != len(FEATURE_COLS):
                raise ValueError('timexer_projection_width_invalid')
            matrix = matrix[:, [FEATURE_COLS.index(name) for name in FEATURES131]]
        del raw
        features = {}
        for symbol in set(symbols) & set(histories):
            if symbol in seen:
                raise ValueError('timexer_duplicate_feature_symbol')
            seen.add(symbol)
            mask = (symbols == symbol) & (dates <= signal_date)
            order = np.argsort(dates[mask], kind='stable')
            features[symbol] = (dates[mask][order], matrix[mask][order])
        predictions = predict_asof(model, settings=settings, exogenous=config['variant'] in ('exo137','exo131'),
            histories=histories, feature_histories=features, calendar=calendar,
            symbols=sorted(features), signal_date=signal_date, device='cuda')
        outputs.update({row['symbol']: row for row in predictions})
        del matrix, features
    results = []
    reason_counts = {}
    for symbol in histories:
        row = outputs.get(symbol, {'symbol':symbol, 'raw_score':None, 'available':False,
                                  'reason':'timexer_causal_context_unavailable'})
        if not row.get('available'):
            reason_key = str(row.get('reason') or 'timexer_causal_context_unavailable')
            reason_counts[reason_key] = reason_counts.get(reason_key, 0) + 1
        results.append({**row, 'forecast_pct':row['raw_score'], **common_meta})
    del model
    torch.cuda.empty_cache()
    n_scored = sum(1 for r in results if r.get('available') is True)
    calendar_receipt = {
        'calendar_sessions': len(calendar),
        'union_sessions': len(union_calendar),
        'dropped_sessions': dropped_sessions,
        'missing_sessions': [],
        'calendar_status': 'ok',
        'reason_counts': dict(sorted(reason_counts.items())),
        'scored': n_scored,
        'unavailable': len(results) - n_scored,
        'expected_window_sessions': cal_check['expected_window_sessions'],
        'signal_session_present': True,
    }
    print('TIMEXER_INFERENCE', config['variant'], len(results),
          n_scored, round(time.monotonic()-started,3),
          json.dumps(calendar_receipt, sort_keys=True), flush=True)
    if isinstance(receipt_out, dict):
        receipt_out.clear()
        receipt_out.update(calendar_receipt)
    return results


def batch_predict_with_receipt(*, series_list, artifact_identity, feature_source, signal_date,
                               version, horizon_used=5, bucket=None, pit_feature_sources=None,
                               expected_sessions=None):
    receipt_out = {}
    results = batch_predict(
        series_list=series_list,
        artifact_identity=artifact_identity,
        feature_source=feature_source,
        signal_date=signal_date,
        version=version,
        horizon_used=horizon_used,
        bucket=bucket,
        pit_feature_sources=pit_feature_sources,
        expected_sessions=expected_sessions,
        receipt_out=receipt_out,
    )
    return results, receipt_out
