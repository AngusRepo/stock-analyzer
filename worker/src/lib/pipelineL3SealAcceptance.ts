import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'

/** Upstream evening-chain DAG stages that must complete before L3 seal and overnight retention. */
export const EVENING_CHAIN_UPSTREAM_STAGES = [
  'finlab_market',
  'finlab_sequence',
  'screener_v2',
  'post_screener_continuation',
] as const

/**
 * Evening-chain DAG stages that must reach evening-terminal state before overnight retention writes:
 * the upstream evening stages plus `pipeline_execution` (L3-sealed `waiting/awaiting_premarket` or terminal).
 * Downstream research stages (`post_pipeline_chain`, `verify_v2`, `post_verify_chain`) run on D+1 afternoon.
 */
export const EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES = [
  ...EVENING_CHAIN_UPSTREAM_STAGES,
  'pipeline_execution',
] as const

const EVENING_CHAIN_UPSTREAM_STAGE_SQL_LIST = EVENING_CHAIN_UPSTREAM_STAGES.map((stage) => `'${stage}'`).join(',')

/** Accept an authenticated, validated L3 seal for the current canonical run.
 * Release drift and an earlier unfinished input attempt can be false failures
 * after recovery. Only these exact errors yield to a genuine same-run L3 seal.
 */
export async function acceptPipelineL3Seal(db: D1Database, businessDate: string, runId: string): Promise<boolean> {
  const saved = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:pipeline_execution_stage:${businessDate}`)],
    () => db.prepare(`UPDATE pipeline_stage_runs
    SET status='waiting',last_error='awaiting_premarket',updated_at=CURRENT_TIMESTAMP
    WHERE business_date=? AND stage='pipeline_execution' AND canonical_run_id=?
      AND (status IN ('running','waiting') OR
        (status='error' AND last_error IN ('pipeline_modal_recovery_source_changed',
          'pipeline_input_continuation_unfinished:failed',
          'pipeline_input_continuation_unfinished:succeeded')))
    RETURNING canonical_run_id`).bind(businessDate, runId).first(),
  )
  return Boolean(saved)
}

/** Reconcile the physical root only after the current authenticated L3 handoff.
 * The root remains nonterminal until L4 and its downstream DAG complete.
 */
export async function acceptEveningRootL3Wait(
  db: D1Database, businessDate: string, runId: string, checksum: string,
): Promise<boolean> {
  const saved = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:pipeline_execution_stage:${businessDate}`)],
    () => db.prepare(`UPDATE scheduler_execution_tickets_v1
    SET status='triggered',status_authority='durable_pipeline_stage',
      metadata_json=json_set(metadata_json,
        '$.l3_previous_error',COALESCE(last_error,json_extract(metadata_json,'$.l3_previous_error')),
        '$.l3_previous_summary',CASE WHEN status='error' THEN last_summary
          ELSE json_extract(metadata_json,'$.l3_previous_summary') END,
        '$.l3_run_id',?,'$.l3_checksum',?),
      last_summary=?,last_error=NULL,completed_at=NULL,updated_at=CURRENT_TIMESTAMP
    WHERE ticket_id=(SELECT ticket_id FROM scheduler_execution_tickets_v1
      WHERE scheduler_job_id='evening-chain' AND business_date=? AND ticket_kind='physical_root'
      ORDER BY updated_at DESC,ticket_id DESC LIMIT 1)
      AND (status IN ('accepted','queued','running','triggered') OR
        (status='error' AND last_error LIKE 'pipeline_execution:error%'
          AND NOT EXISTS (SELECT 1 FROM json_each('[' || replace(json_quote(last_error),',','","') || ']')
            WHERE value<>'pipeline_execution:error' AND value NOT LIKE '%:missing')))
      AND EXISTS (SELECT 1 FROM pipeline_stage_runs WHERE business_date=?
        AND stage='pipeline_execution' AND canonical_run_id=?
        AND status='waiting' AND last_error='awaiting_premarket')
      AND (SELECT COUNT(*) FROM pipeline_stage_runs WHERE business_date=?
        AND stage IN (${EVENING_CHAIN_UPSTREAM_STAGE_SQL_LIST})
        AND status='success')=${EVENING_CHAIN_UPSTREAM_STAGES.length}
      AND NOT EXISTS (SELECT 1 FROM pipeline_stage_runs WHERE business_date=?
        AND canonical_run_id=? AND stage IN ('post_pipeline_chain','verify_v2','post_verify_chain')
        AND status IN ('error','blocked','skipped'))
    RETURNING ticket_id`).bind(runId,checksum,
      `awaiting_premarket l3_sealed=true cloud_compute_stopped=true run_id=${runId}`,
      businessDate,businessDate,runId,businessDate,businessDate,runId).first(),
  )
  return Boolean(saved)
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL & concurrency lock contract (D1 runtime untouched).
// Shared advisory-lock writers on `ops:pipeline_execution_stage:<business_date>`:
//   - worker/src/lib/pipelineBatchProgress.ts (956-b3): recordPipelineBatchProgress
//   - worker/src/lib/pipelineL3SealAcceptance.ts (956-b3): acceptPipelineL3Seal, acceptEveningRootL3Wait
//   - worker/src/lib/pipelineProgress.ts (956-b4): coordinate on same advisory lock when migrated
// Note: worker/src/lib/pipelineStageLease.ts (956-batch1 / PR #904) does NOT acquire this advisory
// lock; concurrent access against `pipeline_execution` serializes via row-level locks on the same
// `(business_date, 'pipeline_execution')` row.
// Every PG transaction executing `acceptPipelineL3Seal` or `acceptEveningRootL3Wait` MUST run as
// standalone statements BEFORE the UPDATE:
//   1. `PIPELINE_L3_SEAL_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
//   2. `PIPELINE_L3_SEAL_LOCK_PG_SQL` (bound to `$1 = business_date`)
//   3. For `acceptEveningRootL3Wait`:
//      - `PIPELINE_L3_SEAL_STAGE_GUARD_FOR_SHARE_PG_SQL` (`FOR SHARE` on inspected `ops.pipeline_stage_runs` rows)
//      - `PIPELINE_L3_SEAL_ROOT_ROW_LOCK_PG_SQL` (`FOR UPDATE` on latest `evening-chain` physical_root ticket)
export const PIPELINE_L3_SEAL_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const PIPELINE_L3_SEAL_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:pipeline_execution_stage:' || $1::text, 0))"
export const PIPELINE_L3_SEAL_STAGE_GUARD_FOR_SHARE_PG_SQL = `SELECT business_date, stage, status, last_error
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage IN (
     'pipeline_execution',
     'finlab_market',
     'finlab_sequence',
     'screener_v2',
     'post_screener_continuation',
     'post_pipeline_chain',
     'verify_v2',
     'post_verify_chain'
   )
 ORDER BY stage ASC
 FOR SHARE`
export const PIPELINE_L3_SEAL_ROOT_ROW_LOCK_PG_SQL = `SELECT ticket_id
  FROM ops.scheduler_execution_tickets_v1
 WHERE scheduler_job_id = 'evening-chain'
   AND business_date = $1
   AND ticket_kind = 'physical_root'
 ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
 LIMIT 1
 FOR UPDATE`

export const PIPELINE_L3_SEAL_ACCEPTANCE_PG_SQL = {
  acceptPipelineL3Seal: {
    statementKey: 'ops:write:46dfc93da8208475',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'waiting',
       last_error = 'awaiting_premarket',
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $1
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $2
   AND (
     status IN ('running', 'waiting')
     OR (
       status = 'error'
       AND last_error IN (
         'pipeline_modal_recovery_source_changed',
         'pipeline_input_continuation_unfinished:failed',
         'pipeline_input_continuation_unfinished:succeeded'
       )
     )
   )
 RETURNING canonical_run_id`,
  },
  acceptEveningRootL3Wait: {
    statementKey: 'ops:write:c423ced8601e1ecd',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'triggered',
       status_authority = 'durable_pipeline_stage',
       metadata_json = CASE
         WHEN metadata_json IS NULL THEN NULL
         ELSE (
           SELECT (_m.doc || jsonb_build_object(
             'l3_previous_error', COALESCE(to_jsonb(last_error), COALESCE(_m.doc -> 'l3_previous_error', 'null'::jsonb)),
             'l3_previous_summary', CASE
               WHEN status = 'error' THEN COALESCE(to_jsonb(last_summary), 'null'::jsonb)
               ELSE COALESCE(_m.doc -> 'l3_previous_summary', 'null'::jsonb)
             END,
             'l3_run_id', to_jsonb($1::text),
             'l3_checksum', to_jsonb($2::text)
           ))::text
             FROM (SELECT metadata_json::jsonb AS doc) AS _m
         )
       END,
       last_summary = $3,
       last_error = NULL,
       completed_at = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = (
   SELECT ticket_id
     FROM ops.scheduler_execution_tickets_v1
    WHERE scheduler_job_id = 'evening-chain'
      AND business_date = $4
      AND ticket_kind = 'physical_root'
    ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
    LIMIT 1
 )
   AND (
     status IN ('accepted', 'queued', 'running', 'triggered')
     OR (
       status = 'error'
       AND last_error ILIKE 'pipeline_execution:error%'
       AND NOT EXISTS (
         SELECT 1
           FROM jsonb_array_elements_text(('[' || replace(to_json(last_error)::text, ',', '","') || ']')::jsonb) AS tok(value)
          WHERE tok.value <> 'pipeline_execution:error'
            AND tok.value NOT ILIKE '%:missing'
       )
     )
   )
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs
      WHERE business_date = $5
        AND stage = 'pipeline_execution'
        AND canonical_run_id = $6
        AND status = 'waiting'
        AND last_error = 'awaiting_premarket'
   )
   AND (
     SELECT COUNT(*)
       FROM ops.pipeline_stage_runs
      WHERE business_date = $7
        AND stage IN (${EVENING_CHAIN_UPSTREAM_STAGE_SQL_LIST})
        AND status = 'success'
   ) = ${EVENING_CHAIN_UPSTREAM_STAGES.length}
   AND NOT EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs
      WHERE business_date = $8
        AND canonical_run_id = $9
        AND stage IN ('post_pipeline_chain', 'verify_v2', 'post_verify_chain')
        AND status IN ('error', 'blocked', 'skipped')
   )
 RETURNING ticket_id`,
  },
} as const
