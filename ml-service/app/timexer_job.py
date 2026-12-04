"""TimeXer OOF/full-fit adapter. Publishes immutable candidate files only."""
from __future__ import annotations

from datetime import date, timedelta
import hashlib
import io
import json
from pathlib import Path
import tempfile
import time

from .timexer_contract import ARCHITECTURE, OFFICIAL_COMMIT, SCHEMA, SCORE_SEMANTIC


def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()


def materialize_inputs(bucket, payload, directory):
    """Verify identities before fitting; downloads one compressed shard at a time."""
    from .formal_feature_contract import timexer_semantic, validate_feature_names
    semantic = timexer_semantic(payload.get('settings') or {})
    snapshot = payload['dataset_snapshot']
    manifest = json.loads(bucket.blob(snapshot['manifest_path']).download_as_bytes())
    from .canonical_adjusted_prep import _manifest_checksum, _sequence_manifest_checksum
    if (manifest.get('manifest_checksum') != _manifest_checksum(manifest)
            or manifest['manifest_checksum'] != snapshot['manifest_checksum']
            or manifest.get('schema_version') != 'active8-canonical-adjusted-prep-v3'
            or manifest.get('status') != 'ready'):
        raise ValueError('timexer_training_manifest_invalid')
    from .timexer_cutoff import input_scope
    input_scope(manifest, payload)
    feature_prefix = manifest['source_gcs_prefix']
    receipt = json.loads(bucket.blob(feature_prefix+'/prep/immutable_receipt.json').download_as_bytes())
    raw = json.dumps({k:v for k,v in receipt.items() if k != 'receipt_checksum'}, sort_keys=True).encode()
    if (hashlib.sha256(raw).hexdigest() != manifest['source_receipt_checksum']
            or receipt.get('receipt_checksum') != manifest['source_receipt_checksum']
            or receipt.get('output_checksums') != manifest['source_checksums']
            or receipt.get('feature_semantic_version') != semantic
            or manifest.get('feature_semantic_version') != semantic):
        raise ValueError('timexer_training_feature_source_invalid')
    from .features import FEATURE_COLS
    names_path = feature_prefix+'/prep/feature_names.json'
    names_raw = bucket.blob(names_path).download_as_bytes()
    if hashlib.sha256(names_raw).hexdigest() != manifest['source_checksums'].get(names_path):
        raise ValueError('timexer_training_feature_names_changed')
    names = json.loads(names_raw)
    validate_feature_names(names, semantic, FEATURE_COLS)
    sequence_prefix = manifest['sequence_gcs_prefix']
    sequence = json.loads(bucket.blob(sequence_prefix+'/prep/sequence_manifest.json').download_as_bytes())
    if (sequence.get('manifest_checksum') != _sequence_manifest_checksum(sequence)
            or sequence['manifest_checksum'] != manifest['sequence_manifest_checksum']
            or sequence.get('contract') != 'sequence_records_v3'
            or sequence.get('status') != 'ready'):
        raise ValueError('timexer_training_sequence_source_invalid')
    # Shards may come from the shared training input cache (performance only, STOCKVISION_GCS_BATCH_CACHE_DIR);
    # every shard is still checked against its manifest checksum here, cached or not.
    from .gcs_batch_io import download_verified_blob
    for local, source in [('features-ready',receipt),('sequence',sequence)]:
        for path, checksum in source['output_checksums'].items():
            if not path.endswith('.npz'):
                continue
            raw = download_verified_blob(bucket, path, checksum)
            if hashlib.sha256(raw).hexdigest() != checksum:
                raise ValueError('timexer_training_shard_changed:'+path)
            target = directory/local/'prep'/Path(path).name
            target.parent.mkdir(parents=True,exist_ok=True)
            target.write_bytes(raw)
    # The canonical target owner fixes market membership; derive it from its
    # checksum-bound output, not a mutable market-map side file.
    import numpy as np
    import polars as pl
    markets, eligible_by_date, eligible_market_dates = {}, {}, {}
    for path, checksum in manifest['output_checksums'].items():
        if not path.endswith('.npz'):
            continue
        raw = download_verified_blob(bucket, path, checksum)
        if hashlib.sha256(raw).hexdigest() != checksum:
            raise ValueError('timexer_training_canonical_shard_changed')
        with np.load(io.BytesIO(raw),allow_pickle=True) as shard:
            symbols, values = shard['symbols'].astype(str), shard['markets'].astype(str)
            row_dates = shard['dates'].astype(str)
            days, counts = np.unique(row_dates,return_counts=True)
            panel_counts = pl.DataFrame({'date': row_dates, 'market': values}).group_by('date', 'market').len()
            for day, label, size in panel_counts.iter_rows():
                target_counts = eligible_market_dates.setdefault(day, {})
                target_counts[label] = target_counts.get(label, 0) + size
            for day, count in zip(days,counts):
                eligible_by_date[day] = eligible_by_date.get(day,0)+int(count)
        for symbol, market in set(zip(symbols,values)):
            if symbol in markets and markets[symbol] != market:
                raise ValueError('timexer_training_market_membership_changed')
            markets[symbol] = market
    target = directory/'canonical/prep/symbol_market.json'
    target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text(json.dumps(markets),encoding='utf-8')
    (target.parent/'eligible_market_dates.json').write_text(json.dumps(eligible_market_dates),encoding='utf-8')
    return manifest, eligible_by_date


def run(payload, *, bucket=None):
    import torch
    from .model_store import _get_bucket
    from .timexer_training import train
    from .training_policy import build_model_feature_policy_metadata, build_model_training_config_attestation
    from .sequence_training import SEQUENCE_RETURN_SEMANTIC_VERSION
    bucket = bucket if bucket is not None else _get_bucket()
    started = time.monotonic()
    from .oof_lineage import _runtime_source_sha
    source_sha = _runtime_source_sha()
    full_fit = payload.get('candidate_type') == 'oof_full_fit_release'
    if not full_fit and payload.get('generation_mode') != 'purged_oof':
        raise ValueError('timexer_explicit_oof_or_full_fit_required')
    # A research arm (app.research_arms) writes only under research_ab/<cohort>/ with its alias; a formal run
    # (research None) keeps every path, name and return field.
    from . import research_arms
    research = research_arms.spec_of(payload)
    market = research_arms.market_conditioner(payload)
    if research is not None and full_fit:
        raise ValueError('research_arm_requires_purged_oof_fold')
    if full_fit:
        from .training_policy import validate_release_training_dataset_binding
        contract=payload.get('release_training_contract')
        if not isinstance(contract,dict) or contract.get('producer_source_sha') != source_sha:
            raise ValueError('timexer_release_source_contract_mismatch')
        validate_release_training_dataset_binding(contract,payload.get('dataset_snapshot'))
    version = payload.get('output_model_version') or payload['version']
    if not version or any(c not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_' for c in version):
        raise ValueError('timexer_version_invalid')
    with tempfile.TemporaryDirectory(prefix='timexer-') as temp:
        manifest, eligible_by_date = materialize_inputs(bucket,payload,Path(temp))
        cutoff = payload['run_date']
        from .timexer_cutoff import input_scope
        scope = input_scope(manifest, payload)
        if (not full_fit and not (payload['train_start'] <= payload['train_end'] < payload['test_start'] <= payload['test_end'] <= cutoff)):
            raise ValueError('timexer_oof_date_split_invalid')
        job = {'name':version, 'settings':payload['settings'], 'exogenous':payload['exogenous'],
               'train_start':payload.get('train_start') or manifest['source_feature_date_min'],
               'train_end':payload.get('train_end') or (scope['signal_date_max'] if full_fit and scope else cutoff),
               'test_start':(date.fromisoformat(cutoff)+timedelta(days=1)).isoformat() if full_fit else payload['test_start'],
               'test_end':cutoff if full_fit else payload['test_end'],
               'expected_market_dates':json.loads((Path(temp)/'canonical/prep/eligible_market_dates.json').read_text(encoding='utf-8'))}
        if scope is not None:
            job['input_scope'] = scope
        if market is not None:
            job['market_conditioner'] = market
        result = train(job,Path(temp),device='cuda',full_fit=full_fit)
    report = result['report']
    effective = {'settings':job['settings'], 'exogenous':job['exogenous'], 'device':report['device'],
        'target_semantic_version':SEQUENCE_RETURN_SEMANTIC_VERSION,
        'torch_float32_matmul_precision':report['torch_float32_matmul_precision'],
        'checkpoint_selection':report['checkpoint_selection']}
    attestation = build_model_training_config_attestation('TimeXer',payload,effective)
    from .formal_feature_contract import timexer_semantic, FEATURE131_SEMANTIC, prep_feature_names
    semantic = timexer_semantic(job['settings'])
    variant = ('exo131' if job['exogenous'] else 'price131') if semantic == FEATURE131_SEMANTIC else ('exo137' if job['exogenous'] else 'price')
    from .features import FEATURE_COLS
    from .sequence_semantic_contract import RANK_IC_SEMANTIC_VERSION
    metadata = {**report, 'schema_version':SCHEMA+'-metadata', 'model_name':'TimeXer',
        'rank_ic_semantic_version':RANK_IC_SEMANTIC_VERSION,
        'version':version,'model_pool_version':version, 'seq_len':168,'pred_len':5,
        'target_semantic_version':SEQUENCE_RETURN_SEMANTIC_VERSION,
        'raw_score_semantic_version':SCORE_SEMANTIC,
        'timexer':{'variant':variant,'official_commit':OFFICIAL_COMMIT,'architecture':ARCHITECTURE,
            'inference_device':'cuda','matmul_precision':'high',
            'feature_history_schema':semantic,
            'max_exogenous_staleness_sessions':1},
        'train_range':[report['training_signal_date_min'],report['training_signal_date_max']],
        'deployment_fit':{'performed':True,'method':'purged_inner_epoch_then_full_train_refit',
            'train_rows':report['train_rows'],'selected_epochs':report['selected_epochs'],
            'training_label_known_max':report['training_label_known_max'],'validation_models_are_not_served':True},
        'source_manifest_checksum':manifest['manifest_checksum'],
        'input_scope':scope,
        'model_training_config_attestation':attestation,
        'producer_source_sha':source_sha,
        **build_model_feature_policy_metadata('TimeXer', [*(job['exogenous_names'] if market is not None else
             prep_feature_names(semantic, FEATURE_COLS)),'close'] if job['exogenous'] else ['close'],
             feature_release_mode='timexer_'+variant),
        **({'research_arm': research, 'runtime_packages': research_arms.runtime_packages()} if research is not None else {}),
        'elapsed_s':round(time.monotonic()-started,3)}
    buffer = io.BytesIO()
    torch.save(result['checkpoint'],buffer)
    raw = buffer.getvalue()
    sha = hashlib.sha256(raw).hexdigest()
    # Content-addressed writes cannot replace an already-registered checkpoint.
    prefix = f"{research_arms.artifact_folder(payload, 'universal/timexer')}/{version}/{sha}"
    metadata.update(checksum=sha,artifact_path=prefix+'/model.pt',metadata_path=prefix+'/metadata.json')
    _write_immutable(bucket,metadata['artifact_path'],raw,'application/octet-stream')
    # Elapsed time is operational telemetry, not an immutable model identity.
    immutable_metadata = {k:v for k,v in metadata.items() if k != 'elapsed_s'}
    _write_immutable(bucket,metadata['metadata_path'],json.dumps(immutable_metadata,sort_keys=True).encode(),'application/json')
    saved = {'weights_path':metadata['artifact_path'],'metadata_path':metadata['metadata_path'],
             'checksum':sha,'metadata':metadata}
    oof_artifact, tracking = None, {}
    if not full_fit:
        import numpy as np
        from .oof_lineage import save_oof_prediction_artifact
        rows = result['oof_rows']
        split_metadata = {
                'score_semantic_version':SCORE_SEMANTIC,'checkpoint_selection':report['checkpoint_selection'],
                'method':'outer_train_fixed_dense_test_purged_rank_ic',
                'train_start':job['train_start'],'train_end':job['train_end'],
                'test_start':job['test_start'],'test_end':job['test_end'],
                'training_label_known_max':report['training_label_known_max'],
                'purge_horizon':5,'refit_inside_test':False,
                'source_manifest_checksum':manifest['manifest_checksum']}
        oof_artifact = save_oof_prediction_artifact(feature_semantic_version=semantic, bucket=bucket,
            gcs_prefix=research_arms.oof_output_prefix(payload, payload['gcs_prefix']),
            cohort_id=payload['cohort_id'],fold_id=payload.get('fold_id') or payload['window_id'],
            model_name=research_arms.oof_model_name(payload, 'TimeXer'),artifact_version=version,raw_scores=result['oof_scores'],
            targets=np.asarray([r['target'] for r in rows]),dates=[r['date'] for r in rows],
            symbols=[r['symbol'] for r in rows],markets=[r['market'] for r in rows],
            label_known_dates=[r['label_known_date'] for r in rows],split_metadata=split_metadata)
        from .oof_lineage import date_market_rank_ic_evidence
        from .model_validation import build_model_cpcv_evidence
        dates=np.asarray([r['date'] for r in rows])
        daily=[]
        for day in sorted(set(dates)):
            mask=dates==day
            subset=[r for r in rows if r['date']==day]
            evidence=date_market_rank_ic_evidence(raw_scores=result['oof_scores'][mask],
                targets=np.asarray([r['target'] for r in subset]),dates=dates[mask],
                markets=np.asarray([r['market'] for r in subset]))
            daily.append({'fold_id':day,'oos_ic':evidence['fold_oos_ic'],
                'date_cluster_ics':evidence['date_cluster_ics'],'test_rows':len(subset),
                'coverage':len(subset)/max(1,eligible_by_date.get(day,0))})
        validation=build_model_cpcv_evidence(model='TimeXer',fold_metrics=daily[::5],
            policy=payload.get('model_cpcv_policy'),family='learned_sequence',
            coverage_mode='sequence_window',method='outer_train_fixed_dense_test_purged_rank_ic')
        tracking={'TimeXer':{'model_cpcv':validation,'oos_ic':float(np.mean(
            [r['oos_ic'] for r in daily if r['oos_ic'] is not None])) if any(r['oos_ic'] is not None for r in daily) else None}}
        save_fold_evidence(bucket, payload=payload, version=version, oof_artifact=oof_artifact,
                           model_cpcv=validation, oos_ic=tracking['TimeXer']['oos_ic'], saved=saved,
                           split_metadata=split_metadata, producer_source_sha=source_sha)
    out = {'saved':saved,'metadata':metadata,'version':version,'elapsed_s':metadata['elapsed_s'],
            'ic_tracking':tracking,'oof_artifact':oof_artifact,'type':'timexer_universal'}
    if research is not None:  # what research_ab_runner.result_receipt_fields reads
        out.update(model=research['alias'], oos_ic=(tracking.get('TimeXer') or {}).get('oos_ic'),
                   **({'research_market': report['research_market']} if report.get('research_market') else {}))
    return out


def save_fold_evidence(bucket, *, payload, version, oof_artifact, model_cpcv, oos_ic, saved, split_metadata,
                       producer_source_sha):
    """Immutable fold evidence (validation + checkpoint identity) so a rerun can recover the fold."""
    from .neuralforecast_sequence_runtime import OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION, _save_immutable_oof_fold_evidence
    from .oof_lineage import OOF_TARGET_SEMANTIC_VERSION
    from . import research_arms
    cohort_id = str(payload['cohort_id'])
    fold_id = str(payload.get('fold_id') or payload['window_id'])
    prefix = research_arms.oof_output_prefix(payload, str(payload['gcs_prefix']))
    name = research_arms.oof_model_name(payload, 'TimeXer')
    return _save_immutable_oof_fold_evidence(
        bucket, path=f"{prefix.rstrip('/')}/oof/{cohort_id}/{fold_id}/{name.lower()}.evidence.json",
        evidence={'schema_version': OOF_FOLD_MODEL_EVIDENCE_SCHEMA_VERSION, 'generation_mode': 'purged_oof',
                  'cohort_id': cohort_id, 'fold_id': fold_id, 'model_name': name, 'version': version,
                  'target_semantic_version': OOF_TARGET_SEMANTIC_VERSION, 'model_cpcv': model_cpcv,
                  'oos_ic': oos_ic, 'oos_samples': int(oof_artifact['rows']), 'oos_dates': int(oof_artifact['dates']),
                  'oof_artifact': oof_artifact['path'], 'oof_artifact_checksum': oof_artifact['payload_checksum'],
                  'model_metadata_path': saved['metadata_path'], 'model_checksum': saved['checksum'],
                  'producer_source_sha': producer_source_sha, 'split_metadata': split_metadata})


def _write_immutable(bucket,path,raw,content_type):
    blob=bucket.blob(path)
    if not blob.exists():
        try:
            blob.upload_from_string(raw,content_type=content_type,if_generation_match=0)
        except Exception:
            if not blob.exists():
                raise
    if blob.download_as_bytes() != raw:
        raise ValueError('timexer_immutable_artifact_conflict:'+path)
