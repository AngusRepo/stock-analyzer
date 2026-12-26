"""Retain native L3 OOF/full-fit cadence without old EV/Fusion materializers."""
from .formal_feature_contract import PROFILES131, EXO131_PROFILE
import asyncio
import json
from services.l4_distribution import digest


def uses_native_l4(manifest):
    from services.active8_release_model_profiles import TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA
    return manifest.get('model_profile_schema_version') in (TIMEXER_PRICE_PROFILE_SCHEMA, TIMEXER_EXO_PROFILE_SCHEMA, *PROFILES131)


def persist_base_index(*,manifest,predictions,client,dry_run):
    from services.active8_oof_cohort_materializer import build_oof_fold_artifact_rows
    from services.ev_lineage_contract import build_model_set_signature
    from services.l4_distribution_dataset import NET_LABEL_SCHEMA
    from services.l4_distribution import MODELS as LEGACY_MODELS
    from services.alpha_model_roster import validate_order
    MODELS = validate_order(manifest.get("model_set") or LEGACY_MODELS)
    cohort=manifest['cohort_id']
    folds=build_oof_fold_artifact_rows(manifest,predictions)
    if len(folds)!=len(manifest['windows'])*len(MODELS):
        raise ValueError('l4_native_base_fold_coverage_incomplete')
    dates=sorted({row['prediction_date'] for row in predictions})
    receipt={'scope':'native_l3_base_only','cohort_id':cohort,'source_manifest_checksum':manifest['manifest_checksum'],
        'prediction_rows':len(predictions),'prediction_dates':len(dates),'fold_artifact_rows':len(folds),
        'legacy_ev_rows_written':0,'min_date':dates[0],'max_date':dates[-1]}
    if dry_run:return {'status':'dry_run',**receipt}
    existing=client.query('SELECT status,artifact_manifest_checksum FROM active8_oof_cohorts WHERE cohort_id=?',[cohort])
    if existing and existing[0]['artifact_manifest_checksum']!=manifest['manifest_checksum']:
        raise ValueError('l4_native_base_cohort_collision')
    if not existing:
        signature=build_model_set_signature({name:f'cohort:{cohort}' for name in MODELS},list(MODELS))
        client.execute("""INSERT INTO active8_oof_cohorts(cohort_id,generation_mode,status,target_semantic_version,
            score_semantic_version,model_set_signature,expected_models,expected_folds,artifact_manifest_path,
            artifact_manifest_checksum,prediction_storage_mode) VALUES(?,'purged_oof','building',?,?,?,?,?,?,?,'gcs_indexed_v1')""",
            [cohort,NET_LABEL_SCHEMA,'same-market-same-date-average-tie-percentile-rank-v2',signature,len(MODELS),
             len(manifest['windows']),f'walk_forward/oof_cohorts/{cohort}/manifest.json',manifest['manifest_checksum']])
    columns=('cohort_id','fold_id','source_cohort_id','source_manifest_checksum','model_name','artifact_path',
        'artifact_checksum','artifact_rows','prediction_dates','train_start','train_end','test_start','test_end',
        'target_semantic_version','score_semantic_version')
    result=client.batch_execute([('INSERT INTO active8_oof_fold_artifacts('+','.join(columns)+') VALUES('+','.join('?' for _ in columns)+') ON CONFLICT(cohort_id,fold_id,model_name) DO NOTHING',
        [r[k] for k in columns]) for r in folds])
    if result.get('error_count'):raise ValueError('l4_native_base_index_write_failed')
    saved=client.query('SELECT * FROM active8_oof_fold_artifacts WHERE cohort_id=?',[cohort])
    expected={(r['fold_id'],r['model_name']):r['artifact_checksum'] for r in folds}
    actual={(r['fold_id'],r['model_name']):r['artifact_checksum'] for r in saved}
    if expected!=actual:raise ValueError('l4_native_base_index_readback_failed')
    client.execute("UPDATE active8_oof_cohorts SET status='ready',completed_folds=expected_folds,prediction_rows=?,prediction_dates=?,ready_at=COALESCE(ready_at,CURRENT_TIMESTAMP),updated_at=CURRENT_TIMESTAMP WHERE cohort_id=?",
        [len(predictions),len(dates),cohort])
    return {'status':'ready',**receipt}


def _prepare_native_base_sync(*, manifest_path, cohort_id, cadence, dry_run, bucket, client):
    from services.active8_oof_cohort_materializer import load_verified_oof_manifest, load_oof_prediction_rows
    manifest, _ = load_verified_oof_manifest(manifest_path, bucket=bucket, require_formal_lineage=True)
    if manifest['cohort_id'] != cohort_id:
        raise ValueError('l4_native_base_manifest_mismatch')
    if cadence in ('weekly', 'monthly'):
        from services.training_source_preflight import require_oof_training_sources
        require_oof_training_sources(bucket, manifest)
    from services.l4_oof_index_receipt import reuse_index, seal_index
    index = None if dry_run else reuse_index(manifest, bucket, client)
    if index is None:
        predictions = load_oof_prediction_rows(manifest, bucket=bucket)
        index = persist_base_index(manifest=manifest, predictions=predictions, client=client, dry_run=dry_run)
        del predictions
        if not dry_run:
            seal_index(manifest, index, bucket, client)
    return manifest, index


def _finalize_native_base_sync(*, manifest, index, full_fit, cohort_id, as_of, cadence, dry_run, bucket, client, calendar, model_family):
    from routers.walk_forward import _materialize_nav_with_reviews
    # Training closure attests saved candidates. Model qualification and the
    # paired L3/L4 release govern publication; daily NAV remains accounting.
    nav = ({'status': 'not_requested', 'owner': 'daily_nav',
            'reason': 'training_candidate_does_not_require_account_nav',
            'accounting_verified': False, 'promotion_allowed': False}
           if cadence in ('weekly', 'monthly') else
           None if dry_run else _materialize_nav_with_reviews(business_date=as_of, learning_client=client))
    refresh = None
    if cadence in ('weekly', 'monthly') and not dry_run and not full_fit.get('retry_required'):
        from scripts.l4_distribution_refresh_job import execute
        registry = full_fit.get('release_registry') or {}
        target = (registry.get('ensemble_candidate') or {}).get('artifact_id')
        if not target:
            refresh = {'status': 'awaiting_l3_candidate', 'promoted': False, 'reason': 'full_fit_has_no_usable_ensemble_candidate'}
        else:
            from services.active8_release_model_profiles import TIMEXER_EXO_PROFILE_SCHEMA
            options = {'strategy_role': 'B'} if manifest.get('model_profile_schema_version') in (TIMEXER_EXO_PROFILE_SCHEMA, EXO131_PROFILE) else {}
            family_binding = {}
            if options.get('strategy_role') == 'B' and model_family is not None:
                if model_family not in ('full_mlp_median', 'tabpack', 'tabpack_median16', 'tabpack_r2'):
                    raise ValueError('l4_oof_model_family_invalid')
                options['model_family'] = model_family
                if model_family in ('full_mlp_median', 'tabpack_median16', 'tabpack_r2'):
                    family_binding = {'model_family': model_family}
            binding = None
            if cadence == 'monthly' and options.get('strategy_role') == 'B':
                import os
                binding = bucket.blob('l4_distribution/monthly_candidate_bindings/' + digest({
                    'cohort_id': cohort_id, 'manifest_checksum': manifest['manifest_checksum'],
                    'as_of': as_of, 'target_l3_artifact_id': target, **family_binding}) + '.json')
                recovery_key = os.environ.get('OOF_COMPLETED_L4_RUN_KEY')
                if binding.exists():
                    bound = json.loads(binding.download_as_bytes())
                    if recovery_key and recovery_key != bound['run_key']:
                        raise ValueError('monthly_candidate_binding_conflict')
                    recovery_key = bound['run_key']
                if recovery_key:
                    options['completed_run_key'] = recovery_key
            refresh = execute(as_of=as_of, cadence=cadence, target_l3_artifact_id=target, **options)
            if binding is not None and refresh.get('status') == 'validated':
                bound = {'run_key': refresh['run_key'], 'artifact_checksum': refresh['artifact_checksum']}
                if not binding.exists():
                    binding.upload_from_string(json.dumps(bound, sort_keys=True), content_type='application/json', if_generation_match=0)
                if json.loads(binding.download_as_bytes()) != bound:
                    raise ValueError('monthly_candidate_binding_readback_failed')
    refresh_status = (refresh or {}).get('status')
    pending = bool(full_fit.get('retry_required')) or refresh_status in ('pending', 'awaiting_l3_candidate')
    failed = refresh_status == 'failed'
    result = {'status': 'dry_run' if dry_run else 'failed' if failed else 'pending' if pending else 'materialized',
        'dependency_retry_required': pending and not failed, 'calendar': calendar or {},
        'cadence': cadence, 'knowledge_cutoff_date': as_of, 'materialization_owner': 'native_l3_new_l4',
        'cohort_id': cohort_id, 'persistence': index, 'full_fit_dispatch': full_fit,
        'full_fit_retry_required': bool(full_fit.get('retry_required')), 'paired_nav_maturity': nav,
        **({'reason': (refresh or {}).get('reason') or 'awaiting_l4_candidate'} if pending or failed else {}),
        'l4_distribution_refresh': refresh, 'promoted': False, 'promotion_allowed': False,
        'promotion_reason': 'paired_l3_l4_paper_release_required',
        'physical_prediction_coverage': {'date_count': index['prediction_dates'], 'min_date': index['min_date'],
            'max_date': index['max_date'], 'base_max_date': index['max_date'],
            'manifest_declared_end_date': manifest.get('end_date'), 'declared_end_matches_physical': index['max_date'] == manifest.get('end_date')}}
    if not dry_run and cadence == 'monthly' and result['status'] == 'materialized':
        from services.l4_monthly_closure import seal
        result['monthly_training_closure'] = seal(result, manifest, bucket, client)
    if not dry_run:
        key = 'l4_distribution/native_base_receipts/' + digest(result) + '.json'
        blob = bucket.blob(key)
        if not blob.exists():
            blob.upload_from_string(json.dumps(result, sort_keys=True), content_type='application/json', if_generation_match=0)
        result['receipt_path'] = key
    return result


async def materialize_native_base(*,manifest_path,cohort_id,as_of,cadence,dry_run,dispatch_full_fit,poll_only,bucket,client,calendar=None,model_family=None):
    from routers.walk_forward import dispatch_oof_full_fit_training
    manifest, index = await asyncio.to_thread(
        _prepare_native_base_sync,
        manifest_path=manifest_path,
        cohort_id=cohort_id,
        cadence=cadence,
        dry_run=dry_run,
        bucket=bucket,
        client=client,
    )
    full_fit={'status':'not_requested','retry_required':False}
    if dispatch_full_fit and not dry_run:
        full_fit=await dispatch_oof_full_fit_training(manifest=manifest,knowledge_cutoff_date=as_of,
            bucket=bucket,lifecycle_cadence=cadence,allow_new_dispatch=not poll_only)
    return await asyncio.to_thread(
        _finalize_native_base_sync,
        manifest=manifest,
        index=index,
        full_fit=full_fit,
        cohort_id=cohort_id,
        as_of=as_of,
        cadence=cadence,
        dry_run=dry_run,
        bucket=bucket,
        client=client,
        calendar=calendar,
        model_family=model_family,
    )


class L4DailyPlanPending(ValueError):
    """The original signal-date Paper plan has not been activated yet."""


def daily_plan_closure(config,as_of,paper):
    from services.l4_distribution import validate_bundle
    rows=paper.query('SELECT p.payload_json FROM l4_portfolio_head_v1 h JOIN l4_portfolio_plans_v1 p ON h.plan_id=p.plan_id WHERE h.account_id=1 AND p.activated=1',[])
    if len(rows)!=1:raise L4DailyPlanPending('l4_daily_plan_missing')
    plan=json.loads(rows[0]['payload_json'])
    successor=None
    if plan['signal_date']>as_of:
        plan,successor=_superseded_signal_plan(plan,as_of,paper)
    elif plan['signal_date']!=as_of:
        raise L4DailyPlanPending('l4_daily_plan_pending_for_signal_date')
    bundle=config['l4Distribution']['artifact']
    closure={'schema_version':'l4-daily-plan-closure-v1','signal_date':as_of,'plan_id':plan['plan_id'],
        'model_checksum':plan['model_checksum'],'legacy_oof_maturity_requested':False,
        'training_dispatched':False,'promoted':False}
    if successor is not None:
        closure.update(superseded_by_plan_id=successor['plan_id'],superseded_by_signal_date=successor['signal_date'])
    if plan['model_checksum']!=bundle['model_checksum']:
        superseded=_superseded_by_cutover(plan,as_of,bundle['model_checksum'])
        if superseded is None:
            raise ValueError('l4_daily_plan_model_changed')
        return {**closure,'superseded_by_cutover':superseded}
    validate_bundle(bundle,l3_identity=plan['l3_identity'],signal_date=as_of)
    return closure


def _superseded_signal_plan(head,as_of,paper):
    """A late repair closes the signal date's own plan only if it was activated and the head descends from it."""
    rows=paper.query('SELECT plan_id,payload_json FROM l4_portfolio_plans_v1 WHERE account_id=1 AND signal_date=? AND activated=1',[as_of])
    if not rows:raise ValueError('l4_daily_superseded_plan_missing')
    if len(rows)!=1:raise ValueError('l4_daily_superseded_plan_ambiguous')
    original=json.loads(rows[0]['payload_json'])
    if original.get('plan_id')!=rows[0]['plan_id'] or original.get('signal_date')!=as_of:
        raise ValueError('l4_daily_superseded_plan_lineage_mismatch')
    successor=head
    # plan_id seals parent_plan_id, so the activated chain cannot cycle; every hop stays after as_of.
    while successor.get('parent_plan_id')!=original['plan_id']:
        parent=paper.query('SELECT payload_json FROM l4_portfolio_plans_v1 WHERE plan_id=? AND account_id=1 AND activated=1',[successor.get('parent_plan_id')])
        if len(parent)!=1:raise ValueError('l4_daily_superseded_plan_lineage_mismatch')
        step=json.loads(parent[0]['payload_json'])
        if step.get('plan_id')!=successor.get('parent_plan_id') or not as_of<step['signal_date']<=successor['signal_date']:
            raise ValueError('l4_daily_superseded_plan_lineage_mismatch')
        successor=step
    return original,successor


def _superseded_by_cutover(plan,as_of,current_model_checksum):
    """R3: the approved R33 cutover's first night closes the old model's plan instead of failing."""
    from services import kv_client
    from services.active8_paper_admission import KEY, verify_active_approval
    from services.r33_cutover import superseded_plan_closure
    try:
        admission=kv_client.get_json(KEY,default=None,strict=True)
        if not isinstance(admission,dict):
            return None
        return superseded_plan_closure(plan,as_of,approval=verify_active_approval(admission),admission=admission,
                                       current_model_checksum=current_model_checksum)
    except Exception as exc:
        raise ValueError('l4_daily_plan_model_changed') from exc


def verified_paper_closure_with_incomplete_comparison(nav, closure, clients):
    """Keep failed historical research visible; certify only the current Paper plan.

    No accounting gap, current source failure, promotion, or live order is waived.
    """
    failures = (nav.get('family_reviews') or {}).get('failures') or []
    if (nav.get('status') != 'failed' or nav.get('journal_chain_verified') is not True
            or nav.get('accounting_status') not in {'awaiting_execution_pairs', 'up_to_date', 'materialized'}
            or nav.get('error_type') or not failures):
        return False
    for failure in failures:
        counts = failure.get('counts') or {}
        if (failure.get('reason') != 'nav_daily_population_unresolved' or not counts
                or set(counts) - {'unmaterialized_selections', 'unresolved_selection_sources'}
                or any(type(n) is not int or n <= 0 for n in counts.values())):
            return False
    if any(not isinstance(nav.get(key), dict) or nav[key].get('failures') != [] for key in ('candidate_decisions',
            'opb_candidate_decisions', 'l3_candidate_decisions', 'atomic_candidate_decisions')):
        return False
    route = nav.get('route_candidate_decisions')
    if not isinstance(route, dict) or not isinstance(route.get('failures'), list):
        return False
    evidence = nav.get('paired_nav_evidence') or {}
    population = evidence.get('candidate_population') or {}
    for failure in route['failures']:
        checksum = failure.get('candidate_checksum')
        # Missing allocation is the same unobserved comparison, not a route
        # evaluation error. Match the original, fully verified population.
        if (failure.get('owner') != 'l15_route' or failure.get('stage') != 'original_source'
                or failure.get('reason') != 'nav_policy_original_allocation_missing'
                or failure.get('error_type') != 'ValueError' or not checksum
                or evidence.get('schema') != 'paired-nav-verified-evidence-v1'
                or evidence.get('as_of_date') != nav.get('as_of_date')
                or not population.get('population_checksum')
                or population['population_checksum'] != nav['family_reviews'].get('source_population_checksum')
                or not any(item.get('owner') == 'l15_route' and item.get('candidate_checksum') == checksum
                    for item in population.get('unmaterialized_selections', []))
                or any(item.get('owner') == 'l15_route' and item.get('candidate_checksum') == checksum
                    for item in population.get('pairs', []))):
            return False
    paper = clients('paper')
    rows = paper.query('SELECT allocation_snapshot_id,payload_json FROM l4_portfolio_plans_v1 WHERE plan_id=? AND activated=1', [closure['plan_id']])
    if len(rows) != 1:
        return False
    plan = json.loads(rows[0]['payload_json'])
    if (plan.get('plan_id') != closure['plan_id'] or plan.get('execution_scope') != 'paper' or plan.get('signal_date') != closure['signal_date']
            or plan.get('model_checksum') != closure['model_checksum']):
        return False
    manifests = clients('learning').query('SELECT signal_date,source_run_id FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=? AND snapshot_kind=?',
        [rows[0]['allocation_snapshot_id'], 'allocation_context'])
    if len(manifests) != 1 or manifests[0]['signal_date'] != closure['signal_date']:
        return False
    stages = clients('ops').query('SELECT canonical_run_id,status FROM pipeline_stage_runs WHERE business_date=? AND stage=?',
        [closure['signal_date'], 'pipeline_execution'])
    return (len(stages) == 1 and stages[0]['status'] == 'success'
        and stages[0]['canonical_run_id'] == manifests[0]['source_run_id'])


# ── Card #954 (P1 learning Batch 3): PG-native SQL & locks (additive; D1 unchanged) ──
#
# Shared writers on `learning.active8_oof_cohorts` and `learning.active8_oof_fold_artifacts`:
#   - ml-controller/services/l4_oof_lifecycle.py (954-b3):
#     L4_OOF_COHORT_INSERT_PG_SQL, L4_OOF_FOLD_ARTIFACTS_INSERT_PG_SQL,
#     L4_OOF_COHORT_MARK_READY_PG_SQL
#   - ml-controller/services/active8_oof_cohort_materializer.py (954-b5)
#
# Transaction lock sequence (READ COMMITTED):
#   1. L4_OOF_LIFECYCLE_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
#   2. L4_OOF_LIFECYCLE_ADVISORY_LOCK_PG_SQL (`learning:active8_oof_cohort:<cohort_id>`)
#   3. L4_OOF_LIFECYCLE_ROW_LOCK_COHORT_PG_SQL (`SELECT cohort_id ... FOR UPDATE`)
#      before `L4_OOF_COHORT_MARK_READY_PG_SQL`

_PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

L4_OOF_LIFECYCLE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

L4_OOF_LIFECYCLE_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:active8_oof_cohort:' || $1::text, 0))"
)

L4_OOF_LIFECYCLE_ROW_LOCK_COHORT_PG_SQL = """
SELECT cohort_id
  FROM learning.active8_oof_cohorts
 WHERE cohort_id = $1
 ORDER BY cohort_id ASC
   FOR UPDATE
""".strip()

L4_OOF_FOLD_ARTIFACT_INSERT_COLUMNS_PG: tuple[str, ...] = (
    "cohort_id",
    "fold_id",
    "source_cohort_id",
    "source_manifest_checksum",
    "model_name",
    "artifact_path",
    "artifact_checksum",
    "artifact_rows",
    "prediction_dates",
    "train_start",
    "train_end",
    "test_start",
    "test_end",
    "target_semantic_version",
    "score_semantic_version",
)

L4_OOF_FOLD_ARTIFACT_SELECT_COLUMNS_PG = (
    "cohort_id, fold_id, source_cohort_id, source_manifest_checksum, model_name, "
    "artifact_path, artifact_checksum, artifact_rows, prediction_dates, "
    "train_start, train_end, test_start, test_end, "
    "target_semantic_version, score_semantic_version, created_at"
)

L4_OOF_COHORT_EXISTING_PG_SQL = """
SELECT status, artifact_manifest_checksum
  FROM learning.active8_oof_cohorts
 WHERE cohort_id = $1
""".strip()

L4_OOF_COHORT_INSERT_PG_SQL = """
INSERT INTO learning.active8_oof_cohorts (
  cohort_id, generation_mode, status, target_semantic_version,
  score_semantic_version, model_set_signature, expected_models, expected_folds,
  artifact_manifest_path, artifact_manifest_checksum, prediction_storage_mode
) VALUES (
  $1, 'purged_oof', 'building', $2, $3, $4, $5, $6, $7, $8, 'gcs_indexed_v1'
)
""".strip()

L4_OOF_FOLD_ARTIFACTS_INSERT_PG_SQL = (
    f"INSERT INTO learning.active8_oof_fold_artifacts ({', '.join(L4_OOF_FOLD_ARTIFACT_INSERT_COLUMNS_PG)})\n"
    f"VALUES ({', '.join(f'${i}' for i in range(1, len(L4_OOF_FOLD_ARTIFACT_INSERT_COLUMNS_PG) + 1))})\n"
    "ON CONFLICT (cohort_id, fold_id, model_name) DO NOTHING"
)

L4_OOF_FOLD_ARTIFACTS_SELECT_PG_SQL = (
    f"SELECT {L4_OOF_FOLD_ARTIFACT_SELECT_COLUMNS_PG}\n"
    "  FROM learning.active8_oof_fold_artifacts\n"
    " WHERE cohort_id = $1"
)

L4_OOF_COHORT_MARK_READY_PG_SQL = f"""
UPDATE learning.active8_oof_cohorts
   SET status = 'ready',
       completed_folds = expected_folds,
       prediction_rows = $1,
       prediction_dates = $2,
       ready_at = COALESCE(ready_at, {_PG_NOW_UTC_EXPR}),
       updated_at = {_PG_NOW_UTC_EXPR}
 WHERE cohort_id = $3
""".strip()

L4_DAILY_PLAN_HEAD_PG_SQL = """
SELECT p.payload_json
  FROM paper.l4_portfolio_head_v1 h
  JOIN paper.l4_portfolio_plans_v1 p ON h.plan_id = p.plan_id
 WHERE h.account_id = 1
   AND p.activated = 1
""".strip()

L4_SUPERSEDED_SIGNAL_PLAN_BY_DATE_PG_SQL = """
SELECT plan_id, payload_json
  FROM paper.l4_portfolio_plans_v1
 WHERE account_id = 1
   AND signal_date = $1
   AND activated = 1
""".strip()

L4_SUPERSEDED_SIGNAL_PLAN_BY_ID_PG_SQL = """
SELECT payload_json
  FROM paper.l4_portfolio_plans_v1
 WHERE plan_id = $1
   AND account_id = 1
   AND activated = 1
""".strip()

L4_VERIFIED_PLAN_BY_ID_PG_SQL = """
SELECT allocation_snapshot_id, payload_json
  FROM paper.l4_portfolio_plans_v1
 WHERE plan_id = $1
   AND activated = 1
""".strip()

L4_VERIFIED_MANIFEST_BY_ID_PG_SQL = """
SELECT signal_date, source_run_id
  FROM learning.paired_nav_frozen_manifests_v1
 WHERE snapshot_id = $1
   AND snapshot_kind = $2
""".strip()

L4_VERIFIED_PIPELINE_STAGE_RUN_PG_SQL = """
SELECT canonical_run_id, status
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = $2
""".strip()
