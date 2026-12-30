"""Cold prediction history with hot-row precedence and explicit incomplete-release errors.

Dates are never shortened to the online retention window. Reads are bounded by
one immutable chunk, and only successful exact deletion receipts are accepted.
"""
from __future__ import annotations
import json,hashlib
from services.retention_history_keys import history_keys
from services.retention_archive import download_archive,verify_archive
from services.d1_domain_client import client_proxy_for_domain
from services.predictions_run_contract import hydrate_rows
OPS=client_proxy_for_domain('ops')
LEARNING=client_proxy_for_domain('learning')

def archived_predictions(start_date, end_date, *, date_column='prediction_date', model_name=None,
                         stock_ids=None, hot_ids=(), query_ops=None, query_hot=None, download=None):
    if date_column not in {'prediction_date','generated_at'}:
        raise ValueError('retention_prediction_date_column_invalid')
    ops=query_ops or OPS.query;hot=query_hot or LEARNING.query;fetch=download or (lambda m: download_archive(m, require_restore_schema=False))
    known=set(hot_ids);last=''
    wanted_stocks=None if stock_ids is None else set(stock_ids)
    coverage = 'coverage' if date_column == 'prediction_date' else 'generated_coverage'
    with history_keys() as remember:
        while True:
            manifests=ops(f"""SELECT a.artifact_id,a.domain,a.schema_version,a.checksum,a.row_count,
               a.metadata_json,a.created_at,
               (SELECT MAX(i.completed_at) FROM data_retention_run_items i
                 WHERE i.status='success' AND i.deleted_rows=a.row_count
                   AND CASE WHEN json_valid(i.evidence_json) THEN json_extract(i.evidence_json,'$.artifact_id') END=+a.artifact_id
                   AND CASE WHEN json_valid(i.evidence_json) THEN json_extract(i.evidence_json,'$.checksum') END=a.checksum) release_verified_at
               FROM run_artifacts a
               WHERE a.domain='retention_learning_lineage_v1_predictions'
                 AND a.schema_version='d1-retention-hot-window-drain-v1'
                 AND a.retention_class='ten_year_cold_archive' AND a.status='ready'
                 AND a.payload_deleted_at IS NULL AND a.artifact_id>?
                 AND COALESCE(CASE WHEN json_valid(a.metadata_json) THEN json_extract(a.metadata_json,'$.{coverage}_end') END,'9999-12-31')>=?
                 AND COALESCE(CASE WHEN json_valid(a.metadata_json) THEN json_extract(a.metadata_json,'$.{coverage}_start') END,'0000-01-01')<=?
               ORDER BY a.artifact_id LIMIT 100""",[last,start_date,end_date])
            if not manifests:return
            for manifest in manifests:
                last=manifest['artifact_id']
                metadata=json.loads(manifest.get('metadata_json') or '{}')
                if date_column=='prediction_date' and metadata.get('coverage_start') and metadata.get('coverage_end'):
                    if metadata['coverage_start']>end_date[:10] or metadata['coverage_end']<start_date[:10]:continue
                payload=verify_archive(fetch(manifest),manifest,require_restore_schema=False)
                if payload['dataset_id']!='predictions' or payload['source_domain']!='learning':
                    raise ValueError('retention_prediction_source_mismatch')
                relevant=[]
                for row in payload['rows']:
                    when=str(row.get(date_column) or '')
                    # SQL BETWEEN on generated_at uses the exact caller bounds.
                    if not start_date<=when<=end_date:continue
                    if model_name is not None and row.get('model_name')!=model_name:continue
                    if wanted_stocks is not None and row.get('stock_id') not in wanted_stocks:continue
                    if type(row.get('id')) is not int or row['id']!=row['__cursor_key']:
                        raise ValueError('retention_prediction_identity_invalid')
                    if row['id'] not in known:relevant.append(row)
                if not relevant:continue
                present={r['id'] for r in hot('SELECT id FROM predictions WHERE id IN (SELECT value FROM json_each(?))',
                                            [json.dumps([r['id'] for r in relevant])])}
                for row in relevant:
                    if row['id'] in present:continue  # Updated/recovered online data remains authoritative.
                    if not manifest.get('release_verified_at'):
                        # Receipt table present but no receipt: the delete never committed (the receipt
                        # shares its batch), so this orphan released nothing. A missing table or a wrong
                        # receipt is still an error.
                        if (hot("SELECT name FROM sqlite_master WHERE type='table' AND name=?", ['learning_retention_releases_v1'])
                                and not hot('SELECT 1 AS ok FROM learning_retention_releases_v1 WHERE artifact_id=?', [manifest['artifact_id']])):
                            break
                        if not source_release_verified(hot, manifest, 'learning', 'predictions'):
                            raise RuntimeError('retention_prediction_release_receipt_incomplete:'+manifest['artifact_id'])
                        manifest['release_verified_at'] = 'source_transaction'
                    clean={k:v for k,v in row.items() if k not in {'__cursor_key','__archive_date'}}
                    key=row['id']
                    encoded=hashlib.sha256(json.dumps(clean,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).digest()
                    if not remember(key,encoded):continue
                    # M2: cold rows keep the compact text; the contract is a ten-year artifact.
                    yield hydrate_rows([clean])[0]
            if len(manifests)<100:return


def source_release_verified(query, manifest, domain, dataset):
    if domain not in {'learning', 'market', 'execution', 'ops', 'research'}:
        raise ValueError('retention_source_release_domain_invalid')
    table=domain+'_retention_releases_v1'
    # Migration absence cannot be interpreted as proof. Legacy archives still
    # require their existing successful OPS receipt.
    present=query("SELECT name FROM sqlite_master WHERE type='table' AND name=?",[table])
    if not present:return False
    rows=query(f'SELECT checksum,dataset_id,row_count FROM {table} WHERE artifact_id=?',[manifest['artifact_id']])
    return len(rows)==1 and rows[0]=={'checksum':manifest['checksum'],'dataset_id':dataset,'row_count':manifest['row_count']}


# ── Card #954 (P1 learning Batch 4): PG-native SQL (additive; D1 unchanged) ──

_PG_SOURCE_RELEASE_DOMAINS = frozenset({'learning', 'market', 'execution', 'ops', 'research'})
_PG_COVERAGE_KEYS = frozenset({'coverage', 'generated_coverage'})


def build_archived_predictions_manifests_pg_sql(coverage: str = 'coverage') -> str:
    if coverage not in _PG_COVERAGE_KEYS:
        raise ValueError(f'retention_prediction_coverage_invalid:{coverage}')
    return f"""
WITH item_ev AS MATERIALIZED (
  SELECT i.completed_at,
         i.deleted_rows,
         CASE WHEN sv_compat.json_valid(i.evidence_json) THEN i.evidence_json::jsonb END AS ev
    FROM ops.data_retention_run_items i
   WHERE i.status = 'success'
),
art_meta AS MATERIALIZED (
  SELECT a.artifact_id,
         a.domain,
         a.schema_version,
         a.checksum,
         a.row_count,
         a.metadata_json,
         a.created_at,
         CASE WHEN sv_compat.json_valid(a.metadata_json) THEN a.metadata_json::jsonb END AS meta
    FROM ops.run_artifacts a
   WHERE a.domain = 'retention_learning_lineage_v1_predictions'
     AND a.schema_version = 'd1-retention-hot-window-drain-v1'
     AND a.retention_class = 'ten_year_cold_archive'
     AND a.status = 'ready'
     AND a.payload_deleted_at IS NULL
     AND a.artifact_id > $1
)
SELECT a.artifact_id,
       a.domain,
       a.schema_version,
       a.checksum,
       a.row_count,
       a.metadata_json,
       a.created_at,
       (SELECT MAX(ie.completed_at)
          FROM item_ev ie
         WHERE ie.deleted_rows = a.row_count
           AND ie.ev ->> 'artifact_id' = a.artifact_id
           AND ie.ev ->> 'checksum' = a.checksum) AS release_verified_at
  FROM art_meta a
 WHERE COALESCE(a.meta ->> '{coverage}_end', '9999-12-31') >= $2
   AND COALESCE(a.meta ->> '{coverage}_start', '0000-01-01') <= $3
 ORDER BY a.artifact_id ASC
 LIMIT 100
""".strip()


ARCHIVED_PREDICTIONS_HOT_IDS_PG_SQL = """
SELECT id
  FROM learning.predictions
 WHERE id IN (
   SELECT value::bigint
     FROM jsonb_array_elements_text($1::text::jsonb) AS t(value)
 )
""".strip()

LEARNING_RETENTION_RELEASE_TABLE_EXISTS_PG_SQL = """
SELECT tablename AS name
  FROM pg_catalog.pg_tables
 WHERE schemaname = 'learning'
   AND tablename = $1
""".strip()

LEARNING_RETENTION_RELEASE_OK_PG_SQL = """
SELECT 1 AS ok
  FROM learning.learning_retention_releases_v1
 WHERE artifact_id = $1
""".strip()


def build_source_release_table_exists_pg_sql(domain: str) -> str:
    if domain not in _PG_SOURCE_RELEASE_DOMAINS:
        raise ValueError('retention_source_release_domain_invalid')
    return (
        "SELECT tablename AS name\n"
        "  FROM pg_catalog.pg_tables\n"
        f" WHERE schemaname = '{domain}'\n"
        "   AND tablename = $1"
    )


def build_source_release_lookup_pg_sql(domain: str) -> str:
    if domain not in _PG_SOURCE_RELEASE_DOMAINS:
        raise ValueError('retention_source_release_domain_invalid')
    table = f"{domain}_retention_releases_v1"
    return (
        "SELECT checksum, dataset_id, row_count\n"
        f"  FROM {domain}.{table}\n"
        " WHERE artifact_id = $1"
    )
