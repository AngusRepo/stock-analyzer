import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'

/**
 * Settle only dispatch acknowledgements waiting on this exact daily owner.
 * Stage receipts remain the business authority; this never dispatches work.
 */
export async function settlePremarketReadinessTickets(db: D1Database, date: string): Promise<void> {
  await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:premarket_readiness_settle:${date}`)],
    async () => {
      await db.prepare(`UPDATE scheduler_execution_tickets_v1 AS ticket
    SET status='success',status_authority='durable_queue',
        last_summary='status=success premarket_event_chain publication_and_health_complete',
        last_error=NULL,completed_at=CURRENT_TIMESTAMP,updated_at=CURRENT_TIMESTAMP,
        metadata_json=json_set(COALESCE(metadata_json,'{}'),'$.premarket_completion_run_id',?)
    WHERE task='pre-market-warmup' AND business_date=? AND status='triggered'
      AND instr(last_summary,'status=pending premarket_event_chain ')=1
      AND EXISTS (
        SELECT 1 FROM pipeline_stage_runs AS publication
        JOIN pipeline_stage_runs AS health ON health.business_date=publication.business_date
          AND health.canonical_run_id=publication.canonical_run_id AND health.stage='premarket_v3:market-health'
        JOIN pipeline_stage_runs AS allocation ON allocation.business_date=publication.business_date
          AND allocation.canonical_run_id=publication.canonical_run_id AND allocation.stage='premarket_v3:allocate'
        WHERE publication.business_date=ticket.business_date AND publication.canonical_run_id=?
          AND publication.stage='premarket_v3:publish:0'
          AND publication.status='success' AND health.status='success' AND allocation.status='success'
          AND json_extract(publication.cursor_key,'$.output.ready')=1
          AND json_extract(publication.cursor_key,'$.output.pending_status') IN ('ready','empty','halted')
          AND json_extract(publication.cursor_key,'$.input.l3_receipt.run_id')
            =json_extract(allocation.cursor_key,'$.input.l3_receipt.run_id')
          AND json_extract(publication.cursor_key,'$.input.l3_receipt.checksum')
            =json_extract(allocation.cursor_key,'$.input.l3_receipt.checksum')
          AND length(json_extract(publication.cursor_key,'$.input.l3_receipt.checksum'))=64
          AND json_extract(publication.cursor_key,'$.input.l3_receipt.checksum') NOT GLOB '*[^a-f0-9]*'
          AND json_extract(publication.cursor_key,'$.input.signal_date')
            =json_extract(allocation.cursor_key,'$.input.signal_date')
          AND julianday(allocation.updated_at)<=julianday(publication.updated_at)
          AND julianday(ticket.updated_at)<=MAX(julianday(publication.updated_at),julianday(health.updated_at))
      )`).bind(`${date}:premarket-v3`,date,`${date}:premarket-v3`).run()
    },
  )
}

// Card #956 (P3 ops 956-b2): Additive PG-native SQL constants & standalone advisory lock
// (SPEC concurrency rules #2-#4; D1 runtime untouched).
// `settlePremarketReadinessTickets` inspects 3 `ops.pipeline_stage_runs` rows (`publish:0`,
// `market-health`, `allocate`) in an EXISTS guard before updating `scheduler_execution_tickets_v1`;
// MUST run inside a transaction prefixed by these two lock statements keyed by `business_date`.
// Note: `worker/src/lib/premarketEventChain.ts` transitions `premarket_v3:*` stages monotonically
// into `'success'` (`WHERE ... AND status != 'success'`), so concurrent settlement calls serialize
// on `ops:premarket_readiness_settle:<business_date>`; any future non-monotonic stage reset MUST
// also acquire this exact lock key.
export const PREMARKET_READINESS_SETTLE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const PREMARKET_READINESS_SETTLE_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:premarket_readiness_settle:' || $1::text, 0))"

export const PREMARKET_READINESS_TICKETS_PG_SQL = {
  settlePremarketReadinessTickets: {
    statementKey: 'ops:write:308e16b4dfb6130a',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1 AS ticket
   SET status = 'success',
       status_authority = 'durable_queue',
       last_summary = 'status=success premarket_event_chain publication_and_health_complete',
       last_error = NULL,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       metadata_json = jsonb_set(COALESCE(metadata_json, '{}')::jsonb, '{premarket_completion_run_id}', to_jsonb($1::text), true)::text
 WHERE task = 'pre-market-warmup'
   AND business_date = $2
   AND status = 'triggered'
   AND strpos(last_summary, 'status=pending premarket_event_chain ') = 1
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs AS publication
       JOIN ops.pipeline_stage_runs AS health
         ON health.business_date = publication.business_date
        AND health.canonical_run_id = publication.canonical_run_id
        AND health.stage = 'premarket_v3:market-health'
       JOIN ops.pipeline_stage_runs AS allocation
         ON allocation.business_date = publication.business_date
        AND allocation.canonical_run_id = publication.canonical_run_id
        AND allocation.stage = 'premarket_v3:allocate'
      WHERE publication.business_date = ticket.business_date
        AND publication.canonical_run_id = $3
        AND publication.stage = 'premarket_v3:publish:0'
        AND publication.status = 'success'
        AND health.status = 'success'
        AND allocation.status = 'success'
        AND (publication.cursor_key::jsonb #> '{output,ready}') IN ('1'::jsonb, 'true'::jsonb)
        AND (publication.cursor_key::jsonb #>> '{output,pending_status}') IN ('ready', 'empty', 'halted')
        AND (publication.cursor_key::jsonb #>> '{input,l3_receipt,run_id}')
          = (allocation.cursor_key::jsonb #>> '{input,l3_receipt,run_id}')
        AND (publication.cursor_key::jsonb #>> '{input,l3_receipt,checksum}')
          = (allocation.cursor_key::jsonb #>> '{input,l3_receipt,checksum}')
        AND length(publication.cursor_key::jsonb #>> '{input,l3_receipt,checksum}') = 64
        AND (publication.cursor_key::jsonb #>> '{input,l3_receipt,checksum}') ~ '^[a-f0-9]+$'
        AND (publication.cursor_key::jsonb #>> '{input,signal_date}')
          = (allocation.cursor_key::jsonb #>> '{input,signal_date}')
        AND (CASE WHEN allocation.updated_at ~ '(Z|[+-][0-9]{2}:[0-9]{2})$'
                  THEN allocation.updated_at::timestamptz
                  ELSE (allocation.updated_at::timestamp AT TIME ZONE 'UTC') END)
          <= (CASE WHEN publication.updated_at ~ '(Z|[+-][0-9]{2}:[0-9]{2})$'
                   THEN publication.updated_at::timestamptz
                   ELSE (publication.updated_at::timestamp AT TIME ZONE 'UTC') END)
        AND (CASE WHEN ticket.updated_at ~ '(Z|[+-][0-9]{2}:[0-9]{2})$'
                  THEN ticket.updated_at::timestamptz
                  ELSE (ticket.updated_at::timestamp AT TIME ZONE 'UTC') END)
          <= GREATEST(
               CASE WHEN publication.updated_at ~ '(Z|[+-][0-9]{2}:[0-9]{2})$'
                    THEN publication.updated_at::timestamptz
                    ELSE (publication.updated_at::timestamp AT TIME ZONE 'UTC') END,
               CASE WHEN health.updated_at ~ '(Z|[+-][0-9]{2}:[0-9]{2})$'
                    THEN health.updated_at::timestamptz
                    ELSE (health.updated_at::timestamp AT TIME ZONE 'UTC') END
             )
   )`,
  },
} as const
