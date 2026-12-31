"""Durable weekly/monthly L4 candidate job. Does not promote serving pointers."""
import json
import os
from datetime import date
from pathlib import Path
import hashlib
from services.l4_distribution_dataset import build_native_oof_rows, validate_sequence_oof_lineage
from services.l4_distribution_lifecycle import refresh_candidate,persist_candidate
from services.l4_distribution import digest


def training_recipe_signature():
    services=Path(__file__).resolve().parents[1]/'services'
    names=('l4_distribution.py','l4_distribution_dataset.py','l4_native_meta_replica.py',
        'l4_distribution_lifecycle.py','active8_oof_stacker.py','active8_ensemble_artifact.py','ensemble_v2.py',
        'active8_score_semantics.py','active8_oof_cohort_materializer.py',
        'l4_distribution_runtime.py','l4_l3_baseline.py','recommendation_service.py','l4_alpha_ev_producer.py',
        'alpha_model_roster.py','l4_residual_mlp.py','l4_prediction_evaluation.py',
        'l4_mlp_median.py','l4_residual_tabpack.py','l4_tabpack_weights.py','l4_tabpack_dispatch.py',
        'l4_mlp_export.py','l4_mlp_dispatch.py','l4_mlp_weights.py','paper_strategy_mode.py',
        'l4_tabpack_budget_protocol.py','l4_tabpack_median.py','l4_tabpack_median_dispatch.py',
        'l4_r2_monthly.py','l4_r2_dispatch.py','l4_r2_matrices.py','l4_r2_sources.py',
        'l4_r2_selection.py','l4_r2_shadow.py','l4_r2_protocol.json')
    names+=('l4_forward_training.py','l4_forward_materialization.py','l4_forward_refresh.py','r33_forward_projection.py',
        'l4_native_source_registry.py','l4_native_observation.py','l4_instrument_classification.py')
    sources={name:hashlib.sha256((services/name).read_bytes()).hexdigest() for name in names}
    sources['scripts/l4_distribution_refresh_job.py']=hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    return digest(sources)


def load_target_parent(artifact_id,client):
    from services.active8_ensemble_artifact import payload_checksum,ARTIFACT_SCHEMA_VERSION
    rows=client.query('SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?',[artifact_id])
    if len(rows)!=1:raise ValueError('l4_refresh_target_l3_missing')
    row=rows[0];parent=json.loads(row['payload_json'])
    if (parent.get('schema_version')!=ARTIFACT_SCHEMA_VERSION
            or payload_checksum({k:v for k,v in parent.items() if k!='payload_checksum'})!=row['payload_checksum']
            or parent['payload_checksum']!=row['payload_checksum']
            or parent['cohort_id']!=row['cohort_id']
            or parent['base_artifact_set_checksum']!=row['base_artifact_set_checksum']
            or row.get('state') not in ('candidate','production')):
        raise ValueError('l4_refresh_target_l3_integrity_failed')
    identity={'schema_version':'paired-nav-formal-ml-baseline-v1',
        **{key:row[key] for key in ('artifact_id','cohort_id','payload_checksum','base_artifact_set_checksum')}}
    return parent,identity


def execute(*,as_of,cadence,target_l3_artifact_id=None,strategy_role="A",completed_run_key=None,model_family=None):
    if strategy_role not in ("A","B"):
        raise ValueError("l4_refresh_strategy_role_invalid")
    if strategy_role == 'B' and not target_l3_artifact_id:
        raise ValueError('l4_B_requires_explicit_exo_parent')
    if model_family is None and strategy_role == 'B':
        from services.trading_config_loader import load_merged_trading_config_with_contract
        from services.paper_strategy_mode import refresh_family
        model_family=refresh_family(load_merged_trading_config_with_contract().config)
    if model_family not in (None,'tabpack','tabpack_median16','full_mlp_median','tabpack_r2') or (strategy_role!='B' and model_family is not None):
        raise ValueError('l4_refresh_model_family_invalid')
    if model_family=='tabpack_r2' and cadence not in ('monthly','manual'):
        return dict(status='not_requested',reason='l4_r2_neural_training_monthly_only',
            model_family=model_family,cadence=cadence,training_dispatched=False,promoted=False)
    from graphs.daily_pipeline_v2 import _load_active8_serving_pool,_load_active8_ensemble_snapshot,_active8_action_authority
    from services.paired_nav_collection import baseline_model_identity
    from services.active8_oof_cohort_materializer import load_verified_oof_manifest,load_oof_prediction_rows
    from services.walk_forward_retrain import _get_bucket
    date.fromisoformat(as_of)
    if target_l3_artifact_id:
        from services.d1_domain_client import client_proxy_for_domain
        parent,identity=load_target_parent(target_l3_artifact_id,client_proxy_for_domain('learning'))
    else:
        _,pool=_load_active8_serving_pool()
        parent=_load_active8_ensemble_snapshot(pool)
        if parent is None:raise ValueError('l4_refresh_parent_l3_missing')
        identity=baseline_model_identity({'active8_ensemble':parent,'active8_action_authority':_active8_action_authority(parent)})
    bucket=_get_bucket()
    if bucket is None:
        raise ValueError('l4_refresh_bucket_missing')
    source=f"walk_forward/oof_cohorts/{parent['cohort_id']}/manifest.json"
    manifest,_=load_verified_oof_manifest(source,bucket=bucket,require_formal_lineage=True)
    from services.training_source_preflight import require_oof_training_sources
    require_oof_training_sources(bucket, manifest)
    if completed_run_key is not None:
        if strategy_role != 'B' or cadence != 'monthly':
            raise ValueError('completed_run_reuse_requires_monthly_B')
        from services.l4_monthly_closure import completed_candidate
        return completed_candidate(bucket, completed_run_key, identity=identity,
            manifest_checksum=manifest['manifest_checksum'], as_of=as_of,expected_family=model_family)
    recipe=training_recipe_signature()
    if strategy_role == "B":
        from services.alpha_model_roster import TIMEXER_MODELS,validate_order
        from services.active8_release_model_profiles import TIMEXER_EXO_PROFILE_SCHEMA
        from services.formal_feature_contract import EXO131_PROFILE
        if validate_order(parent["model_order"]) != TIMEXER_MODELS:
            raise ValueError("l4_tabpack_requires_timexer_roster")
        if manifest.get('model_profile_schema_version') not in (TIMEXER_EXO_PROFILE_SCHEMA, EXO131_PROFILE):
            raise ValueError('l4_tabpack_requires_exogenous_B_oof_profile')
        source_sha = os.environ.get('STOCKVISION_SOURCE_SHA','')
        if len(source_sha) != 40 or any(c not in '0123456789abcdef' for c in source_sha):
            raise ValueError('l4_tabpack_training_source_sha_missing')
        if model_family=='tabpack_r2':
            from services.l4_r2_monthly import RECIPE
        elif model_family=='full_mlp_median':
            from services.l4_mlp_dispatch import RECIPE
        elif model_family=='tabpack_median16':
            from services.l4_tabpack_median_dispatch import RECIPE
        else:
            from services.l4_tabpack_dispatch import RECIPE
        recipe=digest({'anchor_recipe':recipe,'B_source_sha':source_sha,'recipe':RECIPE})
    if model_family=='tabpack_r2':
        from services.trading_config_loader import load_merged_trading_config_with_contract
        config=load_merged_trading_config_with_contract().config['l4R2Learning']['monthly']
        recipe=digest({'source_recipe':recipe,'r2_preparation_config':config})
    run_key=digest({'source':manifest['manifest_checksum'],'identity':identity,'as_of':as_of,'cadence':cadence,'training_recipe':recipe,**({'strategy_role':'B'} if strategy_role=='B' else {})})
    if model_family=='tabpack_r2':
        from services.l4_r2_dispatch import dispatch
        from services.l4_r2_monthly import prepare
        def prepare_current():
            # Register the current monthly L3 OOF source before dynamic discovery.
            # This computes CPU Anchors only, never retrains any L3 base model.
            _,_,receipt=prepare_anchor(manifest,bucket,parent,identity,as_of,cadence,source,recipe)
            return prepare(bucket,identity=identity,feature_schema=receipt['feature_schema'],as_of=as_of,
                config=config,provenance=dict(cadence=cadence,source_manifest_checksum=manifest['manifest_checksum'],
                    training_recipe_signature=recipe,expected_source_sha=source_sha))
        return {**dispatch(bucket,run_key,prepare_current),'as_of':as_of,'cadence':cadence,
                'training_recipe_signature':recipe,'model_family':model_family}
    if strategy_role == 'B':
        if model_family=='full_mlp_median':
            from services.l4_mlp_dispatch import dispatch
        elif model_family=='tabpack_median16':
            from services.l4_tabpack_median_dispatch import dispatch
        else:
            from services.l4_tabpack_dispatch import dispatch
        def make_payload():
            stored, candidate, receipt = prepare_anchor(manifest, bucket, parent, identity, as_of, cadence, source, recipe)
            return {'dataset_path':receipt['dataset_path'], 'rows_checksum':receipt['rows_checksum'],
                    'anchor_path':stored['artifact_path'], 'anchor_checksum':digest(candidate),
                    'as_of':as_of, 'expected_source_sha':source_sha}
        return {**dispatch(bucket, run_key, make_payload), 'as_of':as_of, 'cadence':cadence,
                'training_recipe_signature':recipe,'model_family':model_family}
    receipt_path=f'l4_distribution/refresh/{run_key}.json'
    receipt_blob=bucket.blob(receipt_path)
    if receipt_blob.exists():
        return json.loads(receipt_blob.download_as_text())
    stored, candidate, receipt = prepare_anchor(manifest, bucket, parent, identity, as_of, cadence, source, recipe)
    result={**stored,'run_key':run_key,'as_of':as_of,'cadence':cadence,'dataset_receipt':receipt,'training_recipe_signature':recipe}
    receipt_blob.upload_from_string(json.dumps(result,sort_keys=True),content_type='application/json',if_generation_match=0)
    return result


def prepare_anchor(manifest, bucket, parent, identity, as_of, cadence, source, recipe):
    from services.active8_oof_cohort_materializer import load_oof_prediction_rows
    predictions=load_oof_prediction_rows(manifest,bucket=bucket)
    sequence_lineage=validate_sequence_oof_lineage(predictions)
    rows,receipt=build_native_oof_rows(predictions,manifest=manifest,
        parent_l3=parent,parent_identity=identity,as_of=as_of)
    receipt['sequence_score_lineage']=sequence_lineage
    receipt['source_pointer']=source
    receipt['training_recipe_signature']=recipe
    dataset_path=f"l4_distribution/native_datasets/{receipt['rows_checksum']}.json"
    receipt['dataset_path']=dataset_path
    candidate=refresh_candidate(rows,dataset_receipt=receipt,l3_identity=identity,as_of=as_of,cadence=cadence)
    dataset_blob=bucket.blob(dataset_path)
    if not dataset_blob.exists():
        dataset_blob.upload_from_string(json.dumps(rows,sort_keys=True,allow_nan=False),content_type='application/json',if_generation_match=0)
    if digest(json.loads(dataset_blob.download_as_text()))!=receipt['rows_checksum']:
        raise ValueError('l4_refresh_dataset_readback_mismatch')
    stored=persist_candidate(candidate,bucket=bucket)
    return stored, candidate, receipt

def _lazy_job_pg_connect():
    from pg_mirror import connect as _pg_connect

    return _pg_connect.connect(purpose="runtime")


def main() -> None:
    from pg_mirror.hook import install as install_pg_mirror_hook
    from services.pg_d1_adapter import controller_db_routing_scope, register_default_pg_connect_fn

    install_pg_mirror_hook(source="controller:l4-distribution-refresh")
    register_default_pg_connect_fn(_lazy_job_pg_connect)
    # Card #1057 #3: freeze DB routing ONCE at job start so mid-run KV switches
    # never split reads/writes across D1 and PG.
    with controller_db_routing_scope("job:l4-distribution-refresh"):
        print(json.dumps(execute(as_of=os.environ['L4_REFRESH_DATE'],cadence=os.environ['L4_REFRESH_CADENCE'],target_l3_artifact_id=os.environ.get('L4_PARENT_ARTIFACT_ID'),strategy_role=os.environ['L4_STRATEGY_ROLE'],model_family=os.environ.get('L4_MODEL_FAMILY')),sort_keys=True))


if __name__=='__main__':
    main()
