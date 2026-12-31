import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'

export type PipelineBatchProgress = { stage_id:string;phase:'input_prep'|'prepare_prediction_request';completed:number;total:number;observed_at:string }
export function validPipelineBatchProgress(p: any): p is PipelineBatchProgress {
  return Boolean(p && /^[a-f0-9]{64}$/.test(p.stage_id) && ['input_prep','prepare_prediction_request'].includes(p.phase)
    && Number.isSafeInteger(p.total) && p.total>0 && p.total<=10000 && Number.isSafeInteger(p.completed)
    && p.completed>=0 && p.completed<=p.total && typeof p.observed_at==='string'
    && /(Z|[+-]\d{2}:\d{2})$/.test(p.observed_at) && Number.isFinite(Date.parse(p.observed_at)))
}
export async function recordPipelineBatchProgress(db:D1Database, date:string, run:string, p:PipelineBatchProgress) {
  if (!validPipelineBatchProgress(p) || !/^\d{4}-\d{2}-\d{2}$/.test(date) || !run) throw new Error('invalid_pipeline_batch_progress')
  return Boolean(await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:pipeline_execution_stage:${date}`)],
    () => db.prepare(`INSERT INTO pipeline_stage_runs
    (business_date,stage,canonical_run_id,status,cursor_key,updated_at)
    SELECT business_date,?,canonical_run_id,'running',?,? FROM pipeline_stage_runs
     WHERE business_date=? AND stage='pipeline_execution' AND canonical_run_id=? AND status IN ('running','waiting')
    ON CONFLICT(business_date,stage) DO UPDATE SET canonical_run_id=excluded.canonical_run_id,
      status='running',completed_at=NULL,cursor_key=excluded.cursor_key,updated_at=excluded.updated_at
    WHERE pipeline_stage_runs.canonical_run_id<>excluded.canonical_run_id
       OR (pipeline_stage_runs.updated_at<excluded.updated_at
         AND json_extract(pipeline_stage_runs.cursor_key,'$.stage_id')=json_extract(excluded.cursor_key,'$.stage_id')
         AND json_extract(pipeline_stage_runs.cursor_key,'$.total')=json_extract(excluded.cursor_key,'$.total')
         AND json_extract(pipeline_stage_runs.cursor_key,'$.completed')<=json_extract(excluded.cursor_key,'$.completed'))
    RETURNING canonical_run_id`).bind('pipeline_batches:'+p.phase,JSON.stringify(p),new Date(p.observed_at).toISOString(),date,run).first(),
  ))
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL & concurrency lock contract (D1 runtime untouched).
// Shared advisory-lock writers on `ops:pipeline_execution_stage:<business_date>`:
//   - worker/src/lib/pipelineBatchProgress.ts (956-b3): recordPipelineBatchProgress
//   - worker/src/lib/pipelineL3SealAcceptance.ts (956-b3): acceptPipelineL3Seal, acceptEveningRootL3Wait
//   - worker/src/lib/pipelineProgress.ts (956-b4): coordinate on same advisory lock when migrated
// Note: worker/src/lib/pipelineStageLease.ts (956-batch1 / PR #904) does NOT acquire this advisory
// lock; concurrent access against `pipeline_execution` serializes via row-level locks (`FOR SHARE`
// here vs `UPDATE` row lock in PR #904) on the same `(business_date, 'pipeline_execution')` row.
// Every PG transaction executing `recordPipelineBatchProgress` MUST run as standalone statements
// BEFORE the INSERT ... SELECT:
//   1. `PIPELINE_BATCH_PROGRESS_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
//   2. `PIPELINE_BATCH_PROGRESS_LOCK_PG_SQL` (bound to `$1 = business_date`)
//   3. `PIPELINE_BATCH_PROGRESS_GUARD_FOR_SHARE_PG_SQL` (`FOR SHARE` on parent `(business_date, 'pipeline_execution')`)
export const PIPELINE_BATCH_PROGRESS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const PIPELINE_BATCH_PROGRESS_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:pipeline_execution_stage:' || $1::text, 0))"
export const PIPELINE_BATCH_PROGRESS_GUARD_FOR_SHARE_PG_SQL = `SELECT business_date, stage, canonical_run_id, status
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $2
   AND status IN ('running', 'waiting')
 FOR SHARE`

export const PIPELINE_BATCH_PROGRESS_PG_SQL = {
  recordPipelineBatchProgress: {
    statementKey: 'ops:write:f68490a4a64a776e',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status, cursor_key, updated_at
)
SELECT business_date, $1, canonical_run_id, 'running', $2, $3
  FROM ops.pipeline_stage_runs
 WHERE business_date = $4
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $5
   AND status IN ('running', 'waiting')
   FOR SHARE
ON CONFLICT (business_date, stage) DO UPDATE SET
  canonical_run_id = EXCLUDED.canonical_run_id,
  status = 'running',
  completed_at = NULL,
  cursor_key = EXCLUDED.cursor_key,
  updated_at = EXCLUDED.updated_at
WHERE ops.pipeline_stage_runs.canonical_run_id <> EXCLUDED.canonical_run_id
   OR (
     ops.pipeline_stage_runs.updated_at < EXCLUDED.updated_at
     AND CASE
           WHEN sv_compat.json_valid(ops.pipeline_stage_runs.cursor_key)
            AND sv_compat.json_valid(EXCLUDED.cursor_key)
           THEN EXISTS (
             SELECT 1
               FROM (
                 SELECT ops.pipeline_stage_runs.cursor_key::jsonb AS cur_j,
                        EXCLUDED.cursor_key::jsonb AS exc_j
               ) AS _j
              WHERE (_j.cur_j ->> 'stage_id') = (_j.exc_j ->> 'stage_id')
                AND (_j.cur_j -> 'total') = (_j.exc_j -> 'total')
                AND jsonb_typeof(_j.cur_j -> 'completed') = 'number'
                AND jsonb_typeof(_j.exc_j -> 'completed') = 'number'
                AND (_j.cur_j ->> 'completed')::numeric <= (_j.exc_j ->> 'completed')::numeric
           )
           ELSE FALSE
         END
   )
RETURNING canonical_run_id`,
  },
} as const
