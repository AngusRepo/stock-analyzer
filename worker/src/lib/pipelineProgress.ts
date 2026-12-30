import { recordChainStage } from './opsChainStageState'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'

/** Observability only: no dispatch lease, continuation, or terminal mutation. */
export type PipelinePhaseReceipt = { phase: string; elapsed_ms: number; status: 'completed' | 'failed' | 'blocked' | 'waiting'; started_at?: string | null; completed_at?: string }
export type PipelineProgress = {
  phase: string; status: 'running' | 'waiting' | 'completed' | 'failed' | 'blocked'
  started_at: string; phase_started_at: string; observed_at: string; execution_id: string
  completed: PipelinePhaseReceipt[]
  executions?: Record<string, PipelinePhaseReceipt[]>
  phase_rank?: number
}

export function validPipelineProgress(value: unknown): value is PipelineProgress {
  const p = value as PipelineProgress
  const phase = (v: unknown) => typeof v === 'string' && /^[a-z][a-z0-9_]{0,79}$/.test(v)
  const stamp = (v: unknown) => typeof v === 'string' && /(Z|[+-]\d{2}:\d{2})$/.test(v) && Number.isFinite(Date.parse(v))
  return Boolean(p && phase(p.phase) && ['running','waiting','completed','failed','blocked'].includes(p.status)
    && stamp(p.started_at) && stamp(p.phase_started_at) && stamp(p.observed_at)
    && Date.parse(p.started_at) <= Date.parse(p.phase_started_at) && Date.parse(p.phase_started_at) <= Date.parse(p.observed_at)
    && typeof p.execution_id === 'string' && p.execution_id.length <= 200
    && Array.isArray(p.completed) && p.completed.length <= 32 && p.completed.every(row => row && phase(row.phase)
      && Number.isSafeInteger(row.elapsed_ms) && row.elapsed_ms >= 0 && ['completed','failed','blocked','waiting'].includes(row.status)
      && (row.started_at == null || (stamp(row.started_at) && stamp(row.completed_at)
        && Date.parse(row.started_at) <= Date.parse(row.completed_at!) && Date.parse(row.completed_at!) <= Date.parse(p.observed_at)))))
}

export async function recordPipelineProgress(db: D1Database, runDate: string, runId: string, progress: PipelineProgress) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(runDate) || !runId || !validPipelineProgress(progress)) throw new Error('invalid_pipeline_progress')
  const observed = new Date(progress.observed_at).toISOString()
  // Each execution sends a cumulative local history. Merge it atomically in D1;
  // a new process must not replace receipts from previous continuations.
  const rank = ({startup:0,node_load_inputs:10,node_load_market_env:10,node_capture_atomic_inputs:10,node_attach_serving_context:10,node_prepare_l2_inputs:15,
    node_build_payloads:20,input_snapshot:20,input_prep:20,feature_preparation:20,node_resume_l2_inputs:20,
    node_l2_timesfm_enrich:30,node_prepare_sequence_inputs:30,seal_l2_inputs:30,prepare_prediction_request:30,
    dispatch_prediction:40,modal_prediction:40,modal_inference:41,node_l3_formal_predict:42,seal_l3_results:43} as Record<string,number>)[progress.phase] ?? 50
  const payload = { ...progress, phase_rank:rank, executions: { [progress.execution_id]: progress.completed } }
  const accepted = Boolean(await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:pipeline_execution_stage:${runDate}`)],
    () => db.prepare(`INSERT INTO pipeline_stage_runs
    (business_date,stage,canonical_run_id,status,cursor_key,started_at,updated_at)
    SELECT business_date,'pipeline_progress',canonical_run_id,'running',?,?,?
      FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution'
       AND canonical_run_id=? AND status IN ('running','waiting')
    ON CONFLICT(business_date,stage) DO UPDATE SET canonical_run_id=excluded.canonical_run_id,
      status='running',completed_at=NULL,
      cursor_key=CASE WHEN pipeline_stage_runs.canonical_run_id=excluded.canonical_run_id
        THEN json_set(CASE WHEN COALESCE(json_extract(pipeline_stage_runs.cursor_key,'$.phase_rank'),0)>json_extract(excluded.cursor_key,'$.phase_rank')
          THEN pipeline_stage_runs.cursor_key ELSE excluded.cursor_key END,
          '$.started_at', min(json_extract(pipeline_stage_runs.cursor_key,'$.started_at'),json_extract(excluded.cursor_key,'$.started_at')),
          '$.executions', json_patch(COALESCE(json_extract(pipeline_stage_runs.cursor_key,'$.executions'),
            json_object(json_extract(pipeline_stage_runs.cursor_key,'$.execution_id'),json_extract(pipeline_stage_runs.cursor_key,'$.completed'))),
            json_extract(excluded.cursor_key,'$.executions')))
        ELSE excluded.cursor_key END,
      started_at=CASE WHEN pipeline_stage_runs.canonical_run_id=excluded.canonical_run_id
        THEN min(pipeline_stage_runs.started_at,excluded.started_at) ELSE excluded.started_at END,
      updated_at=excluded.updated_at
    WHERE pipeline_stage_runs.canonical_run_id<>excluded.canonical_run_id
       OR pipeline_stage_runs.updated_at<excluded.updated_at
    RETURNING canonical_run_id`).bind(JSON.stringify(payload), progress.started_at, observed, runDate, runId).first(),
  ))
  // Chain stage state: the pipeline runs on Cloud Run, so record its execution name (liveness is
  // judged from Cloud Run, never a D1 heartbeat). Never throws.
  if (accepted) {
    await recordChainStage({ stageId: 'pipeline', businessDate: runDate, status: 'running', runId,
      executionName: progress.execution_id || null, summary: `pipeline phase=${progress.phase} ${progress.status}` })
  }
  return accepted
}

export function pipelineProgressForDisplay(parent: { canonical_run_id: string; status: string } | undefined,
  row?: { canonical_run_id: string; cursor_key: string | null },
  handoff?: { runId: string; observedAt: string; phase: string }) {
  if (!parent || !row || row.canonical_run_id !== parent.canonical_run_id) return null
  try {
    const progress: unknown = JSON.parse(row.cursor_key ?? '')
    if (!validPipelineProgress(progress)) return null
    // A finished producer can hand off without phase telemetry (older Jobs).
    // Do not let its earlier node hide a newer, same-run dependency receipt.
    if (handoff?.runId === parent.canonical_run_id && handoff.phase !== progress.phase
      && !(handoff.phase === 'modal_prediction' && ['modal_inference','node_l3_formal_predict','seal_l3_results'].includes(progress.phase))
      && Date.parse(handoff.observedAt) > Date.parse(progress.observed_at)) {
      return { ...progress, phase: progress.phase === 'prepare_prediction_request' && handoff.phase === 'input_prep' ? progress.phase : handoff.phase, status: 'waiting' as const,
        phase_started_at: handoff.observedAt, observed_at: handoff.observedAt,
        execution_id: '', evidence_source: 'scheduler_handoff' }
    }
    return progress
  } catch { return null }
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL & concurrency lock contract
// (SPEC concurrency rules #2-#4; D1 runtime untouched).
// Shared advisory-lock writers on `ops:pipeline_execution_stage:<business_date>`:
//   - worker/src/lib/pipelineBatchProgress.ts (956-b3): recordPipelineBatchProgress
//   - worker/src/lib/pipelineL3SealAcceptance.ts (956-b3): acceptPipelineL3Seal, acceptEveningRootL3Wait
//   - worker/src/lib/pipelineProgress.ts (956-b4): recordPipelineProgress
// Note: worker/src/lib/pipelineStageLease.ts (956-batch1 / PR #904) does NOT acquire this advisory
// lock; concurrent access against `pipeline_execution` serializes via row-level locks (`FOR SHARE`
// here vs `UPDATE` row lock in PR #904) on the same `(business_date, 'pipeline_execution')` row.
// Every PG transaction executing `recordPipelineProgress` MUST run as standalone statements
// BEFORE the INSERT ... SELECT:
//   1. `PIPELINE_PROGRESS_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
//   2. `PIPELINE_PROGRESS_LOCK_PG_SQL` (bound to `$1 = business_date`)
//   3. `PIPELINE_PROGRESS_GUARD_FOR_SHARE_PG_SQL` (`FOR SHARE` on parent `(business_date, 'pipeline_execution')`)
// Uses RFC 7396 `sv_compat.json_patch_jsonb(...)` (never shallow `||`), NULL-propagating SQLite
// `min(a, b)` semantics, and single-parse `sv_compat.json_valid(...)`-guarded `::jsonb` casts.
export const PIPELINE_PROGRESS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const PIPELINE_PROGRESS_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:pipeline_execution_stage:' || $1::text, 0))"
export const PIPELINE_PROGRESS_GUARD_FOR_SHARE_PG_SQL = `SELECT business_date, stage, canonical_run_id, status
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $2
   AND status IN ('running', 'waiting')
 FOR SHARE`

export const PIPELINE_PROGRESS_PG_SQL = {
  recordPipelineProgress: {
    statementKey: 'ops:write:b10f547a583c9248',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status, cursor_key, started_at, updated_at
)
SELECT business_date, 'pipeline_progress', canonical_run_id, 'running', $1, $2, $3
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
  cursor_key = CASE
    WHEN ops.pipeline_stage_runs.canonical_run_id = EXCLUDED.canonical_run_id
    THEN (
      SELECT CASE
               WHEN _j.cur_j IS NULL OR _j.exc_j IS NULL THEN EXCLUDED.cursor_key
               ELSE jsonb_set(
                 jsonb_set(
                   CASE
                     WHEN COALESCE(
                            CASE WHEN jsonb_typeof(_j.cur_j -> 'phase_rank') = 'number'
                                 THEN (_j.cur_j ->> 'phase_rank')::numeric
                            END,
                            0
                          ) > CASE WHEN jsonb_typeof(_j.exc_j -> 'phase_rank') = 'number'
                                   THEN (_j.exc_j ->> 'phase_rank')::numeric
                              END
                     THEN _j.cur_j
                     ELSE _j.exc_j
                   END,
                   '{started_at}',
                   CASE
                     WHEN (_j.cur_j ->> 'started_at') IS NULL
                       OR (_j.exc_j ->> 'started_at') IS NULL
                     THEN 'null'::jsonb
                     ELSE to_jsonb(LEAST(_j.cur_j ->> 'started_at', _j.exc_j ->> 'started_at'))
                   END,
                   true
                 ),
                 '{executions}',
                 COALESCE(
                   sv_compat.json_patch_jsonb(
                     CASE
                       WHEN (_j.cur_j -> 'executions') IS NOT NULL
                        AND jsonb_typeof(_j.cur_j -> 'executions') <> 'null'
                       THEN (_j.cur_j -> 'executions')
                       WHEN (_j.cur_j ->> 'execution_id') IS NOT NULL
                       THEN jsonb_build_object(
                         _j.cur_j ->> 'execution_id',
                         COALESCE(_j.cur_j -> 'completed', 'null'::jsonb)
                       )
                       ELSE NULL
                     END,
                     CASE
                       WHEN (_j.exc_j -> 'executions') IS NOT NULL
                        AND jsonb_typeof(_j.exc_j -> 'executions') <> 'null'
                       THEN (_j.exc_j -> 'executions')
                       ELSE NULL
                     END
                   ),
                   'null'::jsonb
                 ),
                 true
               )::text
             END
        FROM (
          SELECT CASE
                   WHEN sv_compat.json_valid(ops.pipeline_stage_runs.cursor_key)
                   THEN ops.pipeline_stage_runs.cursor_key::jsonb
                   ELSE NULL
                 END AS cur_j,
                 CASE
                   WHEN sv_compat.json_valid(EXCLUDED.cursor_key)
                   THEN EXCLUDED.cursor_key::jsonb
                   ELSE NULL
                 END AS exc_j
        ) AS _j
    )
    ELSE EXCLUDED.cursor_key
  END,
  started_at = CASE
    WHEN ops.pipeline_stage_runs.canonical_run_id = EXCLUDED.canonical_run_id
    THEN CASE
           WHEN ops.pipeline_stage_runs.started_at IS NULL
             OR EXCLUDED.started_at IS NULL
           THEN NULL
           ELSE LEAST(ops.pipeline_stage_runs.started_at, EXCLUDED.started_at)
         END
    ELSE EXCLUDED.started_at
  END,
  updated_at = EXCLUDED.updated_at
WHERE ops.pipeline_stage_runs.canonical_run_id <> EXCLUDED.canonical_run_id
   OR ops.pipeline_stage_runs.updated_at < EXCLUDED.updated_at
RETURNING canonical_run_id`,
  },
} as const
