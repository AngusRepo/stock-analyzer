"""Small, immutable serving receipt independent of subsequent after-close research."""
from datetime import datetime, timezone
import json
from google.api_core.exceptions import NotFound
from services import premarket_pipeline as owner

# Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants (not wired into live flow).
PG_PREMARKET_ALLOCATION_MANIFEST_BY_ID_SQL = (
    "SELECT snapshot_id, signal_date, source_run_id, snapshot_kind "
    "FROM paper.allocation_context_manifests_v1 WHERE snapshot_id = $1"
)
PG_PREMARKET_SERVING_PREDICTIONS_BY_RUN_SQL = (
    "SELECT stock_id, entry_price, stop_loss, target1, target2, forecast_data "
    "FROM paper.premarket_serving_predictions_v1 "
    "WHERE prediction_date = $1 AND producer_run_id = $2 "
    "ORDER BY stock_id ASC"
)

def read(day, run_id, *, client=None):
    b = owner.bucket(client)
    try:
        result = json.loads(b.blob(owner.prefix(day,run_id)+'/serving-publication.json').download_as_bytes())
    except NotFound:
        return None
    l3 = owner.read_seal(day,run_id,client=client)
    if (result.get('checksum') != owner.digest({k:v for k,v in result.items() if k!='checksum'})
            or not l3 or result.get('l3_checksum') != l3['checksum']
            or result.get('run_id') != run_id or result.get('signal_date') != day):
        raise ValueError('premarket_publication_receipt_corrupt')
    return result

def record(state, *, client=None, paper_query=None):
    from graphs.daily_pipeline_v2 import classify_pipeline_terminal_invariants, classify_pipeline_terminal_errors
    metrics = state.get('metrics') or {}
    published = metrics.get('l4_plan_publication')
    if published is None:
        # Legacy checkpoints did not capture the readback; keep their existing
        # completion checks. Never manufacture a receipt for an old publication.
        return None
    if classify_pipeline_terminal_invariants(metrics) or classify_pipeline_terminal_errors(state.get('errors'))['critical']:
        raise ValueError('premarket_publication_closure_incomplete')
    plan = state.get('l4_pending_plan') or {}
    allocation = state.get('paired_nav_collection') or {}
    context = state.get('premarket_context') or {}
    if (published.get('status') != 'stored' or published.get('plan_id') != plan.get('plan_id')
            or not plan.get('plan_id') or plan.get('execution_scope') != 'paper'
            or allocation.get('status') != 'allocation_context_frozen'
            or not allocation.get('snapshot_id') or not context.get('checksum')):
        raise ValueError('premarket_publication_source_unverified')
    day,run_id = state['run_date'],state['producer_run_id']
    b = owner.bucket(client); root = owner.prefix(day,run_id)
    if not b.blob(root+'/phases/node_write_d1.json.gz').exists():
        raise ValueError('premarket_publication_checkpoint_missing')
    l3 = owner.read_seal(day,run_id,client=client)
    if not l3 or plan['signal_date'] != day:
        raise ValueError('premarket_publication_l3_mismatch')
    serving_closure: dict = {}
    has_serving_fields = any(
        k in metrics for k in ('serving_predictions_checksum', 'serving_predictions_count', 'predictions_persistence')
    )
    if has_serving_fields:
        persistence = metrics.get('predictions_persistence')
        serving_count = metrics.get('serving_predictions_count')
        serving_checksum = metrics.get('serving_predictions_checksum')
        if (persistence not in ('learning', 'outbox')
                or type(serving_count) is not int or serving_count <= 0
                or not isinstance(serving_checksum, str) or len(serving_checksum) != 64
                or any(c not in '0123456789abcdef' for c in serving_checksum)):
            raise ValueError('premarket_publication_serving_predictions_invalid')
        if paper_query is None and client is None:
            from services.d1_domain_client import D1DataDomain, client_for_domain
            paper_query = client_for_domain(D1DataDomain.PAPER).query
        if paper_query is not None:
            manifest_rows = paper_query(
                'SELECT snapshot_id,signal_date,source_run_id,snapshot_kind '
                'FROM allocation_context_manifests_v1 WHERE snapshot_id=?',
                [allocation['snapshot_id']],
            )
            if (len(manifest_rows) != 1
                    or manifest_rows[0].get('signal_date') != day
                    or manifest_rows[0].get('source_run_id') != run_id
                    or manifest_rows[0].get('snapshot_kind') != 'allocation_context'):
                raise ValueError('premarket_publication_paper_manifest_missing')
            from services.recommendation_service import serving_predictions_checksum as compute_serving_checksum
            pred_rows = paper_query(
                'SELECT stock_id,entry_price,stop_loss,target1,target2,forecast_data '
                'FROM premarket_serving_predictions_v1 '
                'WHERE prediction_date=? AND producer_run_id=? ORDER BY stock_id',
                [day, run_id],
            )
            if len(pred_rows) != serving_count or compute_serving_checksum(pred_rows) != serving_checksum:
                raise ValueError('premarket_publication_paper_predictions_mismatch')
        serving_closure = {
            'serving_predictions_checksum': serving_checksum,
            'serving_predictions_count': serving_count,
            'predictions_persistence': persistence,
        }
    keys = ('prediction_seed_symbols','prediction_symbols','predictions_written',
            'prediction_symbol_closure_passed','incomplete_active_model_symbols',
            'recommendation_seed_rows','recommendation_closed_rows','recommendation_row_closure_passed')
    body = dict(schema_version='premarket-serving-publication-v1',run_id=run_id,signal_date=day,
        trade_date=context['trade_date'],context_checksum=context['checksum'],l3_checksum=l3['checksum'],
        plan_id=plan['plan_id'],policy_identity=plan['policy_identity'],
        allocation_snapshot_id=allocation['snapshot_id'],target_count=len(plan['targets']),
        closure={**{k:metrics[k] for k in keys},
                 **serving_closure,
                 # R33 only (absent or zero otherwise, so other closures are unchanged)
                 **{k:metrics[k] for k in ('r33_unscored_missing_prediction_count',
                                           'r33_held_outside_seed_prediction_symbols') if metrics.get(k)}},research_status='separate_owner_pending',nav_maturity_credit=0)
    old = read(day,run_id,client=client)
    if old:
        if {k:old[k] for k in body} != body:
            raise ValueError('premarket_publication_identity_changed')
        return old
    body['recorded_at'] = datetime.now(timezone.utc).isoformat()
    sealed = {**body,'checksum':owner.digest(body)}
    owner.immutable(b.blob(root+'/serving-publication.json'),owner.json_bytes(sealed))
    verified = read(day,run_id,client=client)
    if verified != sealed:
        raise ValueError('premarket_publication_readback_failed')
    return verified
