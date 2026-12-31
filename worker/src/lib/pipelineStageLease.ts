import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'

export type PipelineStageStatus = 'queued' | 'running' | 'waiting' | 'success' | 'error'

export type PipelineStageRow = {
  business_date: string
  stage: string
  canonical_run_id: string
  status: PipelineStageStatus
  cursor_key: string | null
  processed_count: number
  expected_count: number | null
  persisted_count: number
  attempt_count: number
  lease_owner: string | null
  lease_expires_at: string | null
}

const leaseModifier = (seconds: number) => `+${Math.max(30, Math.floor(seconds))} seconds`

export const PIPELINE_STAGE_LEASE_SECONDS = 900

/**
 * Margin after a live foreign lease before the delivery retries: the update queue's own retry_delay
 * (wrangler.toml, 30 s), which also covers D1 CURRENT_TIMESTAMP's one-second resolution and clock skew.
 */
export const PIPELINE_STAGE_BUSY_RETRY_MARGIN_SECONDS = 30
const PIPELINE_STAGE_LEASE_BUSY_PREFIX = 'pipeline_stage_lease_busy:'

/** Delivery blocked by another owner's live lease: retry it after the lease (never ack it away). */
export class PipelineStageLeaseBusyError extends Error {
  constructor(readonly delaySeconds: number, detail: string) {
    super(`${PIPELINE_STAGE_LEASE_BUSY_PREFIX}${detail}:retry_in=${delaySeconds}s`)
  }
}

export function isPipelineStageLeaseBusy(error: unknown): error is PipelineStageLeaseBusyError {
  return error instanceof PipelineStageLeaseBusyError
}

/**
 * Lease remaining + margin. A lease is set to now + PIPELINE_STAGE_LEASE_SECONDS by claim or heartbeat, so the
 * delay is at most 900 + 30 s, far under the Queues delivery-delay limit (12 h). Every retry spends one of the
 * consumer's max_retries (8) deliveries.
 */
export function pipelineStageBusyRetryDelaySeconds(remainingSeconds: number): number {
  const margin = PIPELINE_STAGE_BUSY_RETRY_MARGIN_SECONDS
  return Math.min(PIPELINE_STAGE_LEASE_SECONDS + margin, Math.max(margin, Math.ceil(remainingSeconds) + margin))
}

/** The running stage row's lease, if any: owner and whole seconds left (D1 clock; negative once expired). */
export async function readPipelineStageRunningLease(
  db: D1Database,
  input: { businessDate: string; stage: string },
): Promise<{ canonical_run_id: string; lease_owner: string; remaining_seconds: number } | null> {
  const row = await db.prepare(`
    SELECT canonical_run_id, lease_owner,
           CAST(ROUND((julianday(lease_expires_at) - julianday('now')) * 86400) AS INTEGER) AS remaining_seconds
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage=? AND status='running' AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL
  `).bind(input.businessDate, input.stage).first<{ canonical_run_id: string; lease_owner: string; remaining_seconds: number }>()
  return row ?? null
}

export type PipelineStageLeaseIdentity = {
  businessDate: string
  stage: string
  canonicalRunId: string
  leaseOwner: string
}

const PIPELINE_STAGE_LEASE_LOST_PREFIX = 'pipeline_stage_lease_lost:'

function pipelineStageLeaseLost(input: PipelineStageLeaseIdentity): Error {
  return new Error(
    `${PIPELINE_STAGE_LEASE_LOST_PREFIX}${input.businessDate}:${input.stage}:${input.canonicalRunId}:${input.leaseOwner}`,
  )
}

export function isPipelineStageLeaseLost(error: unknown): boolean {
  const reason = error instanceof Error ? error.message : String(error)
  return reason.startsWith(PIPELINE_STAGE_LEASE_LOST_PREFIX)
}

export const PIPELINE_EXECUTION_CALLBACK_SECONDS = 7_200
export const PIPELINE_EXECUTION_RESERVATION_SECONDS = PIPELINE_EXECUTION_CALLBACK_SECONDS

export async function reservePipelineExecutionDispatch(
  db: D1Database,
  input: { businessDate: string; attemptId: string; leaseSeconds?: number; expectedFailedRunId?: string },
): Promise<PipelineStageRow | null> {
  const attemptId = input.attemptId.trim()
  if (!attemptId) throw new Error(`pipeline_execution_reservation_identity_missing:${input.businessDate}`)
  return db.prepare(`
    INSERT INTO pipeline_stage_runs (
      business_date, stage, canonical_run_id, status,
      lease_owner, lease_expires_at, queued_at, started_at, updated_at
    ) VALUES (
      ?, 'pipeline_execution', ?, 'running', ?, datetime('now', ?),
      CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
    )
    ON CONFLICT(business_date, stage) DO UPDATE SET
      canonical_run_id=excluded.canonical_run_id,
      status='running', cursor_key=NULL,
      processed_count=0, expected_count=NULL, persisted_count=0,
      attempt_count=pipeline_stage_runs.attempt_count+1,
      lease_owner=excluded.lease_owner, lease_expires_at=excluded.lease_expires_at,
      queued_at=CURRENT_TIMESTAMP, started_at=CURRENT_TIMESTAMP, completed_at=NULL,
      last_error=NULL, updated_at=CURRENT_TIMESTAMP
    WHERE pipeline_stage_runs.status='error'
      AND (? IS NULL OR pipeline_stage_runs.canonical_run_id=?)
    RETURNING business_date, stage, canonical_run_id, status, cursor_key,
              processed_count, expected_count, persisted_count, attempt_count,
              lease_owner, lease_expires_at
  `).bind(
    input.businessDate,
    attemptId,
    attemptId,
    leaseModifier(input.leaseSeconds ?? PIPELINE_EXECUTION_RESERVATION_SECONDS),
    input.expectedFailedRunId ?? null,
    input.expectedFailedRunId ?? null,
  ).first<PipelineStageRow>()
}

export async function commitPipelineExecutionDispatch(
  db: D1Database,
  input: {
    businessDate: string
    attemptId: string
    runId: string
    callbackLeaseSeconds?: number
    executionName?: string
  },
): Promise<PipelineStageRow | null> {
  const runId = input.runId.trim()
  if (!runId || runId === 'unknown') {
    throw new Error(`pipeline_execution_dispatch_identity_missing:${input.businessDate}`)
  }
  return db.prepare(`
    UPDATE pipeline_stage_runs
       SET canonical_run_id=?, status='waiting', cursor_key=?,
           lease_expires_at=datetime('now', ?), updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage='pipeline_execution'
       AND canonical_run_id=? AND status='running'
       AND lease_owner=? AND lease_expires_at >= CURRENT_TIMESTAMP
    RETURNING business_date, stage, canonical_run_id, status, cursor_key,
              processed_count, expected_count, persisted_count, attempt_count,
              lease_owner, lease_expires_at
  `).bind(
    runId,
    input.executionName?.trim() || null,
    leaseModifier(input.callbackLeaseSeconds ?? PIPELINE_EXECUTION_CALLBACK_SECONDS),
    input.businessDate,
    input.attemptId,
    input.attemptId,
  ).first<PipelineStageRow>()
}

/**
 * Observability rows (pipeline_progress, pipeline_batches:*) are written as 'running' and have no terminal
 * writer of their own. Run in the same batch right after the pipeline_execution UPDATE: the EXISTS guard
 * reads the post-update parent, so a stale callback that did not move the parent leaves them alone.
 */
function closePipelineExecutionChildRows(
  db: D1Database,
  input: { businessDate: string; canonicalRunId: string; status: Extract<PipelineStageStatus, 'success' | 'error'> },
): D1PreparedStatement {
  return db.prepare(`
    UPDATE pipeline_stage_runs
       SET status=?, completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND stage IN ('pipeline_progress', 'pipeline_batches:input_prep', 'pipeline_batches:prepare_prediction_request')
       AND EXISTS (SELECT 1 FROM pipeline_stage_runs e
                    WHERE e.business_date=? AND e.stage='pipeline_execution'
                      AND e.canonical_run_id=? AND e.status=?)
  `).bind(
    input.status,
    input.businessDate,
    input.canonicalRunId,
    input.businessDate,
    input.canonicalRunId,
    input.status,
  )
}

export async function failPipelineExecutionDispatch(
  db: D1Database,
  input: { businessDate: string; attemptId: string; error: string },
): Promise<boolean> {
  const [closed] = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:pipeline_execution_stage:${input.businessDate}`)],
    () => db.batch<{ status: PipelineStageStatus }>([
      db.prepare(`
    UPDATE pipeline_stage_runs
       SET status='error', last_error=?, lease_owner=NULL, lease_expires_at=NULL,
           completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage='pipeline_execution'
       AND canonical_run_id=? AND status='running' AND lease_owner=?
    RETURNING status
  `).bind(
        input.error.slice(0, 1000),
        input.businessDate,
        input.attemptId,
        input.attemptId,
      ),
      closePipelineExecutionChildRows(db, { businessDate: input.businessDate, canonicalRunId: input.attemptId, status: 'error' }),
    ]),
  )
  return Boolean(closed?.results?.[0])
}

/**
 * An execution parked by acceptPipelineL3Seal can only resume inside its premarket window. Once the caller
 * has decided that window is over, the exact parked run closes as error; any other state or run is left alone.
 */
export async function expirePremarketWaitingExecution(
  db: D1Database,
  input: { businessDate: string; canonicalRunId: string; error: string },
): Promise<boolean> {
  const [closed] = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:pipeline_execution_stage:${input.businessDate}`)],
    () => db.batch<{ status: PipelineStageStatus }>([
      db.prepare(`
    UPDATE pipeline_stage_runs
       SET status='error', last_error=?, lease_owner=NULL, lease_expires_at=NULL,
           completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage='pipeline_execution'
       AND canonical_run_id=? AND status='waiting' AND last_error='awaiting_premarket'
    RETURNING status
  `).bind(input.error.slice(0, 1000), input.businessDate, input.canonicalRunId),
      closePipelineExecutionChildRows(db, { businessDate: input.businessDate, canonicalRunId: input.canonicalRunId, status: 'error' }),
    ]),
  )
  return Boolean(closed?.results?.[0])
}

/** A premarket resume failure the controller will relaunch keeps the parked run non-terminal. */
export async function deferPremarketResumeFailure(
  db: D1Database,
  input: { businessDate: string; runId: string },
): Promise<boolean> {
  const row = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage='pipeline_execution'
       AND canonical_run_id=? AND status='waiting' AND last_error='awaiting_premarket'
    RETURNING business_date
  `).bind(input.businessDate, input.runId).first<{ business_date: string }>()
  return Boolean(row)
}

export async function acceptPipelineExecutionCallback(
  db: D1Database,
  input: {
    businessDate: string
    runId: string
    status: Extract<PipelineStageStatus, 'success' | 'error'>
    error?: string | null
  },
): Promise<PipelineStageRow | null> {
  const [accepted] = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:pipeline_execution_stage:${input.businessDate}`)],
    () => db.batch<PipelineStageRow>([
      db.prepare(`
    UPDATE pipeline_stage_runs
       SET status=?, last_error=?, lease_owner=NULL, lease_expires_at=NULL,
           completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage='pipeline_execution'
       AND canonical_run_id=?
       AND status IN ('running', 'waiting', ?)
    RETURNING business_date, stage, canonical_run_id, status, cursor_key,
              processed_count, expected_count, persisted_count, attempt_count,
              lease_owner, lease_expires_at
  `).bind(
        input.status,
        input.error?.slice(0, 1000) ?? null,
        input.businessDate,
        input.runId,
        input.status,
      ),
      closePipelineExecutionChildRows(db, { businessDate: input.businessDate, canonicalRunId: input.runId, status: input.status }),
    ]),
  )
  return accepted?.results?.[0] ?? null
}

export async function isPipelineStageCanonicalState(
  db: D1Database,
  input: { businessDate: string; stage: string; canonicalRunId: string; status?: PipelineStageStatus },
): Promise<boolean> {
  const row = await db.prepare(`
    SELECT 1 AS ok
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage=? AND canonical_run_id=?
       AND (? IS NULL OR status=?)
  `).bind(
    input.businessDate,
    input.stage,
    input.canonicalRunId,
    input.status ?? null,
    input.status ?? null,
  ).first<{ ok: number }>()
  return Boolean(row)
}

export async function heartbeatPipelineStageLease(
  db: D1Database,
  input: PipelineStageLeaseIdentity & { leaseSeconds?: number },
): Promise<boolean> {
  const renewed = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET lease_expires_at=datetime('now', ?), updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
    RETURNING business_date
  `).bind(
    leaseModifier(input.leaseSeconds ?? PIPELINE_STAGE_LEASE_SECONDS),
    input.businessDate,
    input.stage,
    input.canonicalRunId,
    input.leaseOwner,
  ).first<{ business_date: string }>()
  return Boolean(renewed)
}

type PipelineStageHeartbeatTimer = number

export type PipelineStageLeaseHeartbeatController = {
  assertActive: (boundary?: string) => Promise<void>
  stop: () => Promise<void>
  leaseError: () => Error | null
}

export function startPipelineStageLeaseHeartbeat(
  db: D1Database,
  input: PipelineStageLeaseIdentity & { leaseSeconds?: number },
  options: {
    intervalMs?: number
    heartbeat?: () => Promise<boolean>
    setIntervalFn?: (callback: () => void, intervalMs: number) => PipelineStageHeartbeatTimer
    clearIntervalFn?: (timer: PipelineStageHeartbeatTimer) => void
  } = {},
): PipelineStageLeaseHeartbeatController {
  const intervalMs = Math.max(1_000, Math.floor(options.intervalMs ?? 60_000))
  const heartbeat = options.heartbeat ?? (() => heartbeatPipelineStageLease(db, input))
  const setIntervalFn = options.setIntervalFn
    ?? ((callback, delayMs) => globalThis.setInterval(callback, delayMs) as unknown as number)
  const clearIntervalFn = options.clearIntervalFn ?? ((timer) => globalThis.clearInterval(timer))
  let stopped = false
  let lostError: Error | null = null
  let heartbeatInFlight: Promise<void> | null = null

  const pulse = (): Promise<void> => {
    if (lostError) return Promise.reject(lostError)
    if (heartbeatInFlight) return heartbeatInFlight
    const current = (async () => {
      try {
        if (!(await heartbeat())) throw pipelineStageLeaseLost(input)
      } catch (error) {
        lostError = isPipelineStageLeaseLost(error) ? error as Error : pipelineStageLeaseLost(input)
        throw lostError
      }
    })()
    heartbeatInFlight = current
    void current.finally(() => {
      if (heartbeatInFlight === current) heartbeatInFlight = null
    }).catch(() => {})
    return current
  }

  const timer = setIntervalFn(() => {
    if (stopped || lostError) return
    void pulse().catch(() => {})
  }, intervalMs)

  return {
    assertActive: async () => {
      if (stopped) throw pipelineStageLeaseLost(input)
      await pulse()
    },
    stop: async () => {
      if (stopped) return
      stopped = true
      clearIntervalFn(timer)
      if (heartbeatInFlight) await heartbeatInFlight.catch(() => {})
    },
    leaseError: () => lostError,
  }
}

export async function enqueuePipelineStage(
  db: D1Database,
  input: {
    businessDate: string
    stage: string
    runId: string
    resumeWaiting?: boolean
    adoptRunIdOnResume?: boolean
    supersedeSuccess?: boolean
    expectedCanonicalRunId?: string
  },
): Promise<{ shouldEnqueue: boolean; row: PipelineStageRow }> {
  const expectedCanonicalRunId = input.expectedCanonicalRunId?.trim() || null
  const liveStrategyLearningGuardSql = input.stage === 'post_verify_chain'
    ? `AND (
         pipeline_stage_runs.canonical_run_id=?
         OR NOT EXISTS (
           SELECT 1
             FROM strategy_learning_runs strategy_learning
            WHERE strategy_learning.business_date=pipeline_stage_runs.business_date
              AND strategy_learning.canonical_run_id=pipeline_stage_runs.canonical_run_id
              AND strategy_learning.status IN ('running', 'success')
              AND strategy_learning.lease_owner IS NOT NULL
              AND strategy_learning.lease_expires_at >= CURRENT_TIMESTAMP
         )
       )`
    : ''
  const liveStrategyLearningGuardBindings = input.stage === 'post_verify_chain'
    ? [input.runId]
    : []
  const noForeignLiveStrategyLearningSql = input.stage === 'post_verify_chain'
    ? `NOT EXISTS (
         SELECT 1
           FROM strategy_learning_runs strategy_learning
          WHERE strategy_learning.business_date=?
            AND strategy_learning.canonical_run_id<>?
            AND strategy_learning.status IN ('running', 'success')
            AND strategy_learning.lease_owner IS NOT NULL
            AND strategy_learning.lease_expires_at >= CURRENT_TIMESTAMP
       )`
    : '1=1'
  const noForeignLiveStrategyLearningBindings = input.stage === 'post_verify_chain'
    ? [input.businessDate, input.runId]
    : []
  const locks = input.stage === 'post_verify_chain'
    ? [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)]
    : []
  return withDomainTransaction(db, 'ops', locks, async () => {
  // A callback/queue continuation with an expected owner is not authorized to
  // create a missing stage. The canonical producer must establish it first.
  if (!expectedCanonicalRunId) {
    const inserted = await db.prepare(`
      INSERT INTO pipeline_stage_runs (
        business_date, stage, canonical_run_id, status, queued_at, updated_at
      )
      SELECT ?, ?, ?, 'queued', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
       WHERE ${noForeignLiveStrategyLearningSql}
      ON CONFLICT(business_date, stage) DO NOTHING
      RETURNING business_date, stage, canonical_run_id, status, cursor_key,
                processed_count, expected_count, persisted_count, attempt_count,
                lease_owner, lease_expires_at
    `).bind(
      input.businessDate,
      input.stage,
      input.runId,
      ...noForeignLiveStrategyLearningBindings,
    ).first<PipelineStageRow>()
    if (inserted) return { shouldEnqueue: true, row: inserted }
  }

  if (input.adoptRunIdOnResume && !expectedCanonicalRunId) {
    const adopted = await db.prepare(`
      UPDATE pipeline_stage_runs
         SET canonical_run_id=?, status='queued', cursor_key=NULL,
             processed_count=0, expected_count=NULL, persisted_count=0,
             attempt_count=0, lease_owner=NULL, lease_expires_at=NULL,
             queued_at=CURRENT_TIMESTAMP, started_at=NULL, completed_at=NULL,
             last_error=NULL, updated_at=CURRENT_TIMESTAMP
       WHERE business_date=? AND stage=?
         AND canonical_run_id<>?
         ${liveStrategyLearningGuardSql}
         AND (
           status IN ('waiting', 'error')
           OR (status='running' AND lease_expires_at < CURRENT_TIMESTAMP)
         )
      RETURNING business_date, stage, canonical_run_id, status, cursor_key,
                processed_count, expected_count, persisted_count, attempt_count,
                lease_owner, lease_expires_at
    `).bind(
      input.runId,
      input.businessDate,
      input.stage,
      input.runId,
      ...liveStrategyLearningGuardBindings,
    ).first<PipelineStageRow>()
    if (adopted) return { shouldEnqueue: true, row: adopted }
  }

  if (input.resumeWaiting) {
    const canonicalFenceSql = expectedCanonicalRunId ? 'AND canonical_run_id=?' : ''
    const resumeBindings = expectedCanonicalRunId
      ? [input.businessDate, input.stage, expectedCanonicalRunId]
      : [input.businessDate, input.stage]
    const resumed = await db.prepare(`
      UPDATE pipeline_stage_runs
         SET status='queued', queued_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP,
             lease_owner=NULL, lease_expires_at=NULL, completed_at=NULL, last_error=NULL
       WHERE business_date=? AND stage=?
         ${canonicalFenceSql}
         AND (
           status IN ('waiting', 'error')
           OR (status='running' AND lease_expires_at < CURRENT_TIMESTAMP)
         )
      RETURNING business_date, stage, canonical_run_id, status, cursor_key,
                processed_count, expected_count, persisted_count, attempt_count,
                lease_owner, lease_expires_at
    `).bind(...resumeBindings).first<PipelineStageRow>()
    if (resumed) return { shouldEnqueue: true, row: resumed }
  }

  if (input.supersedeSuccess && !expectedCanonicalRunId) {
    const superseded = await db.prepare(`
      UPDATE pipeline_stage_runs
         SET canonical_run_id=?,
             status='queued',
             cursor_key=NULL,
             processed_count=0,
             expected_count=NULL,
             persisted_count=0,
             attempt_count=0,
             lease_owner=NULL,
             lease_expires_at=NULL,
             queued_at=CURRENT_TIMESTAMP,
             started_at=NULL,
             completed_at=NULL,
             last_error=NULL,
             updated_at=CURRENT_TIMESTAMP
       WHERE business_date=? AND stage=?
         AND status='success'
         AND canonical_run_id<>?
         ${liveStrategyLearningGuardSql}
      RETURNING business_date, stage, canonical_run_id, status, cursor_key,
                processed_count, expected_count, persisted_count, attempt_count,
                lease_owner, lease_expires_at
    `).bind(
      input.runId,
      input.businessDate,
      input.stage,
      input.runId,
      ...liveStrategyLearningGuardBindings,
    ).first<PipelineStageRow>()
    if (superseded) return { shouldEnqueue: true, row: superseded }
  }

  const row = await db.prepare(`
    SELECT business_date, stage, canonical_run_id, status, cursor_key,
           processed_count, expected_count, persisted_count, attempt_count,
           lease_owner, lease_expires_at
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage=?
  `).bind(input.businessDate, input.stage).first<PipelineStageRow>()
  if (!row) throw new Error(`pipeline_stage_state_missing:${input.businessDate}:${input.stage}`)
  return { shouldEnqueue: false, row }
  })
}


export type PipelineStageAuthority = {
  stage: string
  canonicalRunId: string
  status?: PipelineStageStatus | null
  cursorKey?: string | null
  leaseOwner?: string | null
}

export async function enqueuePipelineStageAuthorized(
  db: D1Database,
  input: {
    businessDate: string
    stage: string
    runId: string
    authority: PipelineStageAuthority
  },
): Promise<{ shouldEnqueue: boolean; row: PipelineStageRow }> {
  const authority = input.authority
  const authoritySql = `EXISTS (
    SELECT 1 FROM pipeline_stage_runs authority
     WHERE authority.business_date=?
       AND authority.stage=?
       AND authority.canonical_run_id=?
       AND (? IS NULL OR authority.status=?)
       AND (? IS NULL OR authority.cursor_key=?)
       AND (? IS NULL OR (
         authority.status='running'
         AND authority.lease_owner=?
         AND authority.lease_expires_at >= CURRENT_TIMESTAMP
       ))
  )`
  const authorityBindings = [
    input.businessDate,
    authority.stage,
    authority.canonicalRunId,
    authority.status ?? null,
    authority.status ?? null,
    authority.cursorKey ?? null,
    authority.cursorKey ?? null,
    authority.leaseOwner ?? null,
    authority.leaseOwner ?? null,
  ]
  const liveStrategyLearningGuardSql = input.stage === 'post_verify_chain'
    ? `AND (
         canonical_run_id=?
         OR NOT EXISTS (
           SELECT 1
             FROM strategy_learning_runs strategy_learning
            WHERE strategy_learning.business_date=pipeline_stage_runs.business_date
              AND strategy_learning.canonical_run_id=pipeline_stage_runs.canonical_run_id
              AND strategy_learning.status IN ('running', 'success')
              AND strategy_learning.lease_owner IS NOT NULL
              AND strategy_learning.lease_expires_at >= CURRENT_TIMESTAMP
         )
       )`
    : ''
  const liveStrategyLearningGuardBindings = input.stage === 'post_verify_chain'
    ? [input.runId]
    : []
  const noForeignLiveStrategyLearningSql = input.stage === 'post_verify_chain'
    ? `NOT EXISTS (
         SELECT 1
           FROM strategy_learning_runs strategy_learning
          WHERE strategy_learning.business_date=?
            AND strategy_learning.canonical_run_id<>?
            AND strategy_learning.status IN ('running', 'success')
            AND strategy_learning.lease_owner IS NOT NULL
            AND strategy_learning.lease_expires_at >= CURRENT_TIMESTAMP
       )`
    : '1=1'
  const noForeignLiveStrategyLearningBindings = input.stage === 'post_verify_chain'
    ? [input.businessDate, input.runId]
    : []
  const locks = input.stage === 'post_verify_chain'
    ? [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)]
    : []
  return withDomainTransaction(db, 'ops', locks, async () => {
  const inserted = await db.prepare(`
    INSERT INTO pipeline_stage_runs (
      business_date, stage, canonical_run_id, status, queued_at, updated_at
    )
    SELECT ?, ?, ?, 'queued', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
     WHERE ${authoritySql}
       AND ${noForeignLiveStrategyLearningSql}
    ON CONFLICT(business_date, stage) DO NOTHING
    RETURNING business_date, stage, canonical_run_id, status, cursor_key,
              processed_count, expected_count, persisted_count, attempt_count,
              lease_owner, lease_expires_at
  `).bind(
    input.businessDate,
    input.stage,
    input.runId,
    ...authorityBindings,
    ...noForeignLiveStrategyLearningBindings,
  ).first<PipelineStageRow>()
  if (inserted) return { shouldEnqueue: true, row: inserted }

  const transitioned = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET canonical_run_id=?, status='queued', cursor_key=NULL,
           processed_count=0, expected_count=NULL, persisted_count=0,
           attempt_count=0, lease_owner=NULL, lease_expires_at=NULL,
           queued_at=CURRENT_TIMESTAMP, started_at=NULL, completed_at=NULL,
           last_error=NULL, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=?
       AND ${authoritySql}
       ${liveStrategyLearningGuardSql}
       AND (
         (
           canonical_run_id=?
           AND (
             status IN ('waiting', 'error')
             OR (status='running' AND lease_expires_at < CURRENT_TIMESTAMP)
           )
         )
         OR (
           canonical_run_id<>?
           AND (
             status IN ('waiting', 'error', 'success')
             OR (status='running' AND lease_expires_at < CURRENT_TIMESTAMP)
           )
         )
       )
    RETURNING business_date, stage, canonical_run_id, status, cursor_key,
              processed_count, expected_count, persisted_count, attempt_count,
              lease_owner, lease_expires_at
  `).bind(
    input.runId,
    input.businessDate,
    input.stage,
    ...authorityBindings,
    ...liveStrategyLearningGuardBindings,
    input.runId,
    input.runId,
  ).first<PipelineStageRow>()
  if (transitioned) return { shouldEnqueue: true, row: transitioned }

  const row = await db.prepare(`
    SELECT business_date, stage, canonical_run_id, status, cursor_key,
           processed_count, expected_count, persisted_count, attempt_count,
           lease_owner, lease_expires_at
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage=?
  `).bind(input.businessDate, input.stage).first<PipelineStageRow>()
  if (!row) {
    throw new Error(
      `pipeline_stage_authority_rejected:${input.businessDate}:${input.stage}:${authority.canonicalRunId}`,
    )
  }
  return { shouldEnqueue: false, row }
  })
}

export async function claimPipelineStage(
  db: D1Database,
  input: {
    businessDate: string
    stage: string
    ownerId: string
    leaseSeconds?: number
    canonicalRunId?: string
  },
): Promise<PipelineStageRow | null> {
  const canonicalRunId = input.canonicalRunId?.trim() || null
  return db.prepare(`
    UPDATE pipeline_stage_runs
       SET status='running', lease_owner=?, lease_expires_at=datetime('now', ?),
           started_at=COALESCE(started_at, CURRENT_TIMESTAMP),
           attempt_count=attempt_count+1, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=?
       AND (? IS NULL OR canonical_run_id=?)
       AND (
         status='queued'
         OR (status='running' AND lease_expires_at < CURRENT_TIMESTAMP)
       )
    RETURNING business_date, stage, canonical_run_id, status, cursor_key,
              processed_count, expected_count, persisted_count, attempt_count,
              lease_owner, lease_expires_at
  `).bind(
    input.ownerId,
    leaseModifier(input.leaseSeconds ?? 900),
    input.businessDate,
    input.stage,
    canonicalRunId,
    canonicalRunId,
  ).first<PipelineStageRow>()
}


/** Hands a live lease back to the queue for a continuation delivery. The hop is not a new attempt, so the claim's
 * increment is undone: lifecycle recovery reads attempt_count as the number of real dispatches. */
export async function requeuePipelineStageFenced(
  db: D1Database,
  input: {
    businessDate: string
    stage: string
    canonicalRunId: string
    leaseOwner: string
  },
): Promise<boolean> {
  const updated = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET status='queued', lease_owner=NULL, lease_expires_at=NULL,
           attempt_count=MAX(0, attempt_count-1),
           queued_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=?
       AND canonical_run_id=?
       AND status='running'
       AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
    RETURNING status
  `).bind(
    input.businessDate,
    input.stage,
    input.canonicalRunId,
    input.leaseOwner,
  ).first<{ status: PipelineStageStatus }>()
  return Boolean(updated)
}

export async function setPipelineStageCursorFenced(
  db: D1Database,
  input: {
    businessDate: string
    stage: string
    canonicalRunId: string
    leaseOwner: string
    cursorKey: string
  },
): Promise<boolean> {
  const updated = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET cursor_key=?, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=?
       AND canonical_run_id=?
       AND status='running'
       AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
    RETURNING cursor_key
  `).bind(
    input.cursorKey,
    input.businessDate,
    input.stage,
    input.canonicalRunId,
    input.leaseOwner,
  ).first<{ cursor_key: string }>()
  return Boolean(updated)
}

export async function markPipelineStage(
  db: D1Database,
  input: {
    businessDate: string
    stage: string
    status: Extract<PipelineStageStatus, 'waiting' | 'success' | 'error'>
    error?: string | null
  },
): Promise<void> {
  await db.prepare(`
    UPDATE pipeline_stage_runs
       SET status=?, last_error=?, lease_owner=NULL, lease_expires_at=NULL,
           completed_at=CASE WHEN ? IN ('success', 'error') THEN CURRENT_TIMESTAMP ELSE NULL END,
           updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=?
  `).bind(
    input.status,
    input.error?.slice(0, 1000) ?? null,
    input.status,
    input.businessDate,
    input.stage,
  ).run()
}

export async function markPipelineStageFenced(
  db: D1Database,
  input: {
    businessDate: string
    stage: string
    canonicalRunId: string
    status: Extract<PipelineStageStatus, 'waiting' | 'success' | 'error'>
    cursorKey?: string | null
    leaseOwner?: string | null
    nextCursorKey?: string | null
    expectedStatus?: PipelineStageStatus | null
    requireUnleased?: boolean
    error?: string | null
  },
): Promise<boolean> {
  const updated = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET status=?, last_error=?, lease_owner=NULL, lease_expires_at=NULL,
           cursor_key=COALESCE(?, cursor_key),
           completed_at=CASE WHEN ? IN ('success', 'error') THEN CURRENT_TIMESTAMP ELSE NULL END,
           updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND stage=? AND canonical_run_id=?
       AND (? IS NULL OR cursor_key=?)
       AND (? IS NULL OR (
         status='running' AND lease_owner=? AND lease_expires_at >= CURRENT_TIMESTAMP
       ))
       AND (? IS NULL OR status=?)
       AND (?=0 OR lease_owner IS NULL)
       AND (status<>'success' OR ?='success')
    RETURNING status
  `).bind(
    input.status,
    input.error?.slice(0, 1000) ?? null,
    input.nextCursorKey ?? null,
    input.status,
    input.businessDate,
    input.stage,
    input.canonicalRunId,
    input.cursorKey ?? null,
    input.cursorKey ?? null,
    input.leaseOwner ?? null,
    input.leaseOwner ?? null,
    input.expectedStatus ?? null,
    input.expectedStatus ?? null,
    input.requireUnleased ? 1 : 0,
    input.status,
  ).first<{ status: PipelineStageStatus }>()
  return Boolean(updated)
}

export async function queuePostPipelineStage(
  env: Pick<Bindings, 'DB' | 'UPDATE_QUEUE'> & Partial<Bindings>,
  input: {
    businessDate: string
    runId: string
    resumeWaiting?: boolean
    adoptRunIdOnResume?: boolean
    supersedeSuccess?: boolean
    expectedCanonicalRunId?: string
    authority?: PipelineStageAuthority
    attempt?: number
  },
): Promise<{ queued: boolean; canonicalRunId: string; status: PipelineStageStatus }> {
  // Verification is research: it waits for the serving receipt and the session close.
  const { postPipelineResearchAllowed } = await import('./premarketResearchGate')
  if (!await postPipelineResearchAllowed(env, input.businessDate, input.runId))
    return { queued: false, canonicalRunId: input.runId, status: 'waiting' }
  const opsDb = databaseForDataDomain(env, 'ops')
  const state = input.authority
    ? await enqueuePipelineStageAuthorized(opsDb, {
        businessDate: input.businessDate,
        stage: 'post_pipeline_chain',
        runId: input.runId,
        authority: input.authority,
      })
    : await enqueuePipelineStage(opsDb, {
        businessDate: input.businessDate,
        stage: 'post_pipeline_chain',
        runId: input.runId,
        resumeWaiting: input.resumeWaiting,
        adoptRunIdOnResume: input.adoptRunIdOnResume,
        supersedeSuccess: input.supersedeSuccess,
        expectedCanonicalRunId: input.expectedCanonicalRunId,
      })
  if (input.expectedCanonicalRunId && state.row.canonical_run_id !== input.expectedCanonicalRunId) {
    return { queued: false, canonicalRunId: state.row.canonical_run_id, status: state.row.status }
  }
  if (!state.shouldEnqueue) {
    return { queued: false, canonicalRunId: state.row.canonical_run_id, status: state.row.status }
  }
  try {
    await env.UPDATE_QUEUE.send({
      type: 'post_pipeline_chain',
      cursor: 0,
      triggerTime: input.businessDate,
      runId: state.row.canonical_run_id,
      attempt: Math.max(0, Math.floor(input.attempt ?? state.row.attempt_count)),
    })
  } catch (error) {
    await markPipelineStageFenced(opsDb, {
      businessDate: input.businessDate,
      stage: 'post_pipeline_chain',
      canonicalRunId: state.row.canonical_run_id,
      status: 'error',
      expectedStatus: 'queued',
      requireUnleased: true,
      error: error instanceof Error ? error.message : String(error),
    })
    throw error
  }
  return { queued: true, canonicalRunId: state.row.canonical_run_id, status: 'queued' }
}


export async function queuePostVerifyStage(
  env: Pick<Bindings, 'DB' | 'UPDATE_QUEUE'> & Partial<Bindings>,
  input: {
    businessDate: string
    runId: string
    resumeWaiting?: boolean
    adoptRunIdOnResume?: boolean
    supersedeSuccess?: boolean
    expectedCanonicalRunId?: string
    authority?: PipelineStageAuthority
    attempt?: number
  },
): Promise<{ queued: boolean; canonicalRunId: string; status: PipelineStageStatus }> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const state = input.authority
    ? await enqueuePipelineStageAuthorized(opsDb, {
        businessDate: input.businessDate,
        stage: 'post_verify_chain',
        runId: input.runId,
        authority: input.authority,
      })
    : await enqueuePipelineStage(opsDb, {
    businessDate: input.businessDate,
    stage: 'post_verify_chain',
    runId: input.runId,
    resumeWaiting: input.resumeWaiting,
    adoptRunIdOnResume: input.adoptRunIdOnResume,
    supersedeSuccess: input.supersedeSuccess,
    expectedCanonicalRunId: input.expectedCanonicalRunId,
  })
  if (input.expectedCanonicalRunId && state.row.canonical_run_id !== input.expectedCanonicalRunId) {
    return { queued: false, canonicalRunId: state.row.canonical_run_id, status: state.row.status }
  }
  if (!state.shouldEnqueue) {
    return { queued: false, canonicalRunId: state.row.canonical_run_id, status: state.row.status }
  }
  try {
    await env.UPDATE_QUEUE.send({
      type: 'post_verify_chain',
      cursor: 0,
      triggerTime: input.businessDate,
      runId: state.row.canonical_run_id,
      attempt: Math.max(0, Math.floor(input.attempt ?? state.row.attempt_count)),
    })
  } catch (error) {
    await markPipelineStageFenced(opsDb, {
      businessDate: input.businessDate,
      stage: 'post_verify_chain',
      canonicalRunId: state.row.canonical_run_id,
      status: 'error',
      expectedStatus: 'queued',
      requireUnleased: true,
      error: error instanceof Error ? error.message : String(error),
    })
    throw error
  }
  return { queued: true, canonicalRunId: state.row.canonical_run_id, status: 'queued' }
}

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1, CR r3 / PR #928 F2): Standalone PG advisory lock for
 * cross-table `(ops.pipeline_stage_runs, ops.strategy_learning_runs)` serialization per
 * `business_date` (SPEC concurrency rules #2-#4; D1 runtime untouched).
 *
 * Shared writers that MUST execute `STRATEGY_LEARNING_STAGE_LOCK_TIMEOUT_PG_SQL` followed by
 * `STRATEGY_LEARNING_STAGE_LOCK_PG_SQL` as the first statements in the same PG transaction:
 * - `worker/src/lib/pipelineStageLease.ts` (all 5 `post_verify_chain` writes):
 *   1. `PIPELINE_STAGE_LEASE_PG_SQL.enqueueInsertPostVerify` (`ops:write:45d7c13df156a31e`)
 *   2. `PIPELINE_STAGE_LEASE_PG_SQL.enqueueAdoptPostVerify` (`ops:write:de00c4e7ac553c57`)
 *   3. `PIPELINE_STAGE_LEASE_PG_SQL.enqueueSupersedePostVerify` (`ops:write:346190a979cf8043`)
 *   4. `PIPELINE_STAGE_LEASE_PG_SQL.enqueueAuthorizedInsertPostVerify` (`ops:write:b3f2dd3560f2d2ea`)
 *   5. `PIPELINE_STAGE_LEASE_PG_SQL.enqueueAuthorizedTransitionPostVerify` (`ops:write:ce5d773bd5ae4aee`)
 * - `worker/src/lib/strategyLearningRunState.ts` (PR #928, all 8 cross-table writes:
 *   `propagateTerminalFailure`, `resumeRepairedStrategyLearningRun` stmts 1 & 2,
 *   `markStrategyLearningRunFinalized`, `closeStrategyLearningPostVerifyStage`,
 *   `adoptStrategyLearningPostVerifyAuthority`, `reclaimStrategyLearningFinalizedLease`,
 *   `releaseStrategyLearningFinalizedLease`).
 */
export const STRATEGY_LEARNING_STAGE_LOCK_NAMESPACE = 'ops:strategy_learning_stage:'
export const STRATEGY_LEARNING_STAGE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const STRATEGY_LEARNING_STAGE_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:strategy_learning_stage:' || $1::text, 0))"

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1): Named PostgreSQL-native SQL constants.
 * Phase 1 ONLY — NOT wired into live execution flow; D1 SQL above remains byte-for-byte unchanged.
 */
export const PIPELINE_STAGE_LEASE_PG_SQL = {
  readRunningLease: {
    statementKey: 'ops:read:86b0d1efaff3f722',
    pgSql: `SELECT canonical_run_id,
       lease_owner,
       CAST(ROUND((sv_compat.julianday(lease_expires_at) - ((EXTRACT(EPOCH FROM statement_timestamp()) / 86400.0) + 2440587.5)) * 86400.0) AS BIGINT) AS remaining_seconds
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = $2
   AND status = 'running'
   AND lease_owner IS NOT NULL
   AND lease_expires_at IS NOT NULL`,
  },
  reserveExecutionDispatch: {
    statementKey: 'ops:write:a97ae6931ddc7389',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status,
  lease_owner, lease_expires_at, queued_at, started_at, updated_at
) VALUES (
  $1, 'pipeline_execution', $2, 'running', $3,
  to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($4::text)::interval, 'YYYY-MM-DD HH24:MI:SS'),
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (business_date, stage) DO UPDATE SET
  canonical_run_id = EXCLUDED.canonical_run_id,
  status = 'running',
  cursor_key = NULL,
  processed_count = 0,
  expected_count = NULL,
  persisted_count = 0,
  attempt_count = pipeline_stage_runs.attempt_count + 1,
  lease_owner = EXCLUDED.lease_owner,
  lease_expires_at = EXCLUDED.lease_expires_at,
  queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  started_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  completed_at = NULL,
  last_error = NULL,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
WHERE pipeline_stage_runs.status = 'error'
  AND ($5::text IS NULL OR pipeline_stage_runs.canonical_run_id = $6::text)
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  commitExecutionDispatch: {
    statementKey: 'ops:write:776c7fbf91c7f10e',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'waiting',
       cursor_key = $2,
       lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($3::text)::interval, 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $4
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $5
   AND status = 'running'
   AND lease_owner = $6
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  closeExecutionChildRows: {
    statementKey: 'ops:write:b0b9a4d49c226866',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = $1,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND canonical_run_id = $3
   AND stage IN ('pipeline_progress', 'pipeline_batches:input_prep', 'pipeline_batches:prepare_prediction_request')
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs e
      WHERE e.business_date = $4
        AND e.stage = 'pipeline_execution'
        AND e.canonical_run_id = $5
        AND e.status = $6
   )`,
  },
  failExecutionDispatch: {
    statementKey: 'ops:write:196c210b04274b8b',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'error',
       last_error = $1,
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $3
   AND status = 'running'
   AND lease_owner = $4
RETURNING status`,
  },
  expirePremarketWaiting: {
    statementKey: 'ops:write:98bd213a07cf2d42',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'error',
       last_error = $1,
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $3
   AND status = 'waiting'
   AND last_error = 'awaiting_premarket'
RETURNING status`,
  },
  deferPremarketResumeFailure: {
    statementKey: 'ops:write:00a28c29e81ec6d3',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $1
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $2
   AND status = 'waiting'
   AND last_error = 'awaiting_premarket'
RETURNING business_date`,
  },
  acceptExecutionCallback: {
    statementKey: 'ops:write:0ca416e5c7c6e5c7',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = $1,
       last_error = $2,
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $3
   AND stage = 'pipeline_execution'
   AND canonical_run_id = $4
   AND status IN ('running', 'waiting', $5::text)
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  isCanonicalState: {
    statementKey: 'ops:read:5f185ecd6f113b0d',
    pgSql: `SELECT 1 AS ok
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = $2
   AND canonical_run_id = $3
   AND ($4::text IS NULL OR status = $5::text)`,
  },
  heartbeatLease: {
    statementKey: 'ops:write:d5d0de991b0119b7',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($1::text)::interval, 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND canonical_run_id = $4
   AND status = 'running'
   AND lease_owner = $5
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING business_date`,
  },
  enqueueInsert: {
    statementKey: 'ops:write:45d7c13df156a31e',
    variant: 'default',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status, queued_at, updated_at
)
SELECT $1::text, $2::text, $3::text, 'queued',
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE 1 = 1
ON CONFLICT (business_date, stage) DO NOTHING
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueInsertPostVerify: {
    statementKey: 'ops:write:45d7c13df156a31e',
    variant: 'post_verify',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status, queued_at, updated_at
)
SELECT $1::text, $2::text, $3::text, 'queued',
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE NOT EXISTS (
   SELECT 1
     FROM ops.strategy_learning_runs strategy_learning
    WHERE strategy_learning.business_date = $4
      AND strategy_learning.canonical_run_id <> $5
      AND strategy_learning.status IN ('running', 'success')
      AND strategy_learning.lease_owner IS NOT NULL
      AND strategy_learning.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 )
ON CONFLICT (business_date, stage) DO NOTHING
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueAdopt: {
    statementKey: 'ops:write:de00c4e7ac553c57',
    variant: 'default',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'queued',
       cursor_key = NULL,
       processed_count = 0,
       expected_count = NULL,
       persisted_count = 0,
       attempt_count = 0,
       lease_owner = NULL,
       lease_expires_at = NULL,
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND canonical_run_id <> $4
   AND (
     status IN ('waiting', 'error')
     OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueAdoptPostVerify: {
    statementKey: 'ops:write:de00c4e7ac553c57',
    variant: 'post_verify',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'queued',
       cursor_key = NULL,
       processed_count = 0,
       expected_count = NULL,
       persisted_count = 0,
       attempt_count = 0,
       lease_owner = NULL,
       lease_expires_at = NULL,
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND canonical_run_id <> $4
   AND (
     pipeline_stage_runs.canonical_run_id = $5
     OR NOT EXISTS (
       SELECT 1
         FROM ops.strategy_learning_runs strategy_learning
        WHERE strategy_learning.business_date = pipeline_stage_runs.business_date
          AND strategy_learning.canonical_run_id = pipeline_stage_runs.canonical_run_id
          AND strategy_learning.status IN ('running', 'success')
          AND strategy_learning.lease_owner IS NOT NULL
          AND strategy_learning.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
     )
   )
   AND (
     status IN ('waiting', 'error')
     OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueResume: {
    statementKey: 'ops:write:d4ef9e8ef19c2424',
    variant: 'unscoped',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'queued',
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = NULL,
       last_error = NULL
 WHERE business_date = $1
   AND stage = $2
   AND (
     status IN ('waiting', 'error')
     OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueResumeFenced: {
    statementKey: 'ops:write:d4ef9e8ef19c2424',
    variant: 'fenced',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'queued',
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = NULL,
       last_error = NULL
 WHERE business_date = $1
   AND stage = $2
   AND canonical_run_id = $3
   AND (
     status IN ('waiting', 'error')
     OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueSupersede: {
    statementKey: 'ops:write:346190a979cf8043',
    variant: 'default',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'queued',
       cursor_key = NULL,
       processed_count = 0,
       expected_count = NULL,
       persisted_count = 0,
       attempt_count = 0,
       lease_owner = NULL,
       lease_expires_at = NULL,
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND status = 'success'
   AND canonical_run_id <> $4
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueSupersedePostVerify: {
    statementKey: 'ops:write:346190a979cf8043',
    variant: 'post_verify',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'queued',
       cursor_key = NULL,
       processed_count = 0,
       expected_count = NULL,
       persisted_count = 0,
       attempt_count = 0,
       lease_owner = NULL,
       lease_expires_at = NULL,
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND status = 'success'
   AND canonical_run_id <> $4
   AND (
     pipeline_stage_runs.canonical_run_id = $5
     OR NOT EXISTS (
       SELECT 1
         FROM ops.strategy_learning_runs strategy_learning
        WHERE strategy_learning.business_date = pipeline_stage_runs.business_date
          AND strategy_learning.canonical_run_id = pipeline_stage_runs.canonical_run_id
          AND strategy_learning.status IN ('running', 'success')
          AND strategy_learning.lease_owner IS NOT NULL
          AND strategy_learning.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
     )
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueReadRow: {
    statementKey: 'ops:read:ef4e6fc1f4b32a7e',
    pgSql: `SELECT business_date, stage, canonical_run_id, status, cursor_key,
       processed_count, expected_count, persisted_count, attempt_count,
       lease_owner, lease_expires_at
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = $2`,
  },
  enqueueAuthorizedInsert: {
    statementKey: 'ops:write:b3f2dd3560f2d2ea',
    variant: 'default',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status, queued_at, updated_at
)
SELECT $1::text, $2::text, $3::text, 'queued',
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE EXISTS (
   SELECT 1
     FROM ops.pipeline_stage_runs authority
    WHERE authority.business_date = $4
      AND authority.stage = $5
      AND authority.canonical_run_id = $6
      AND ($7::text IS NULL OR authority.status = $8::text)
      AND ($9::text IS NULL OR authority.cursor_key = $10::text)
      AND ($11::text IS NULL OR (
        authority.status = 'running'
        AND authority.lease_owner = $12::text
        AND authority.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
      ))
 )
   AND 1 = 1
ON CONFLICT (business_date, stage) DO NOTHING
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueAuthorizedInsertPostVerify: {
    statementKey: 'ops:write:b3f2dd3560f2d2ea',
    variant: 'post_verify',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
  business_date, stage, canonical_run_id, status, queued_at, updated_at
)
SELECT $1::text, $2::text, $3::text, 'queued',
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE EXISTS (
   SELECT 1
     FROM ops.pipeline_stage_runs authority
    WHERE authority.business_date = $4
      AND authority.stage = $5
      AND authority.canonical_run_id = $6
      AND ($7::text IS NULL OR authority.status = $8::text)
      AND ($9::text IS NULL OR authority.cursor_key = $10::text)
      AND ($11::text IS NULL OR (
        authority.status = 'running'
        AND authority.lease_owner = $12::text
        AND authority.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
      ))
 )
   AND NOT EXISTS (
     SELECT 1
       FROM ops.strategy_learning_runs strategy_learning
      WHERE strategy_learning.business_date = $13
        AND strategy_learning.canonical_run_id <> $14
        AND strategy_learning.status IN ('running', 'success')
        AND strategy_learning.lease_owner IS NOT NULL
        AND strategy_learning.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   )
ON CONFLICT (business_date, stage) DO NOTHING
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueAuthorizedTransition: {
    statementKey: 'ops:write:ce5d773bd5ae4aee',
    variant: 'default',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'queued',
       cursor_key = NULL,
       processed_count = 0,
       expected_count = NULL,
       persisted_count = 0,
       attempt_count = 0,
       lease_owner = NULL,
       lease_expires_at = NULL,
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs authority
      WHERE authority.business_date = $4
        AND authority.stage = $5
        AND authority.canonical_run_id = $6
        AND ($7::text IS NULL OR authority.status = $8::text)
        AND ($9::text IS NULL OR authority.cursor_key = $10::text)
        AND ($11::text IS NULL OR (
          authority.status = 'running'
          AND authority.lease_owner = $12::text
          AND authority.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        ))
   )
   AND (
     (
       canonical_run_id = $13
       AND (
         status IN ('waiting', 'error')
         OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
       )
     )
     OR (
       canonical_run_id <> $14
       AND (
         status IN ('waiting', 'error', 'success')
         OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
       )
     )
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueAuthorizedTransitionPostVerify: {
    statementKey: 'ops:write:ce5d773bd5ae4aee',
    variant: 'post_verify',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET canonical_run_id = $1,
       status = 'queued',
       cursor_key = NULL,
       processed_count = 0,
       expected_count = NULL,
       persisted_count = 0,
       attempt_count = 0,
       lease_owner = NULL,
       lease_expires_at = NULL,
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs authority
      WHERE authority.business_date = $4
        AND authority.stage = $5
        AND authority.canonical_run_id = $6
        AND ($7::text IS NULL OR authority.status = $8::text)
        AND ($9::text IS NULL OR authority.cursor_key = $10::text)
        AND ($11::text IS NULL OR (
          authority.status = 'running'
          AND authority.lease_owner = $12::text
          AND authority.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
        ))
   )
   AND (
     canonical_run_id = $13
     OR NOT EXISTS (
       SELECT 1
         FROM ops.strategy_learning_runs strategy_learning
        WHERE strategy_learning.business_date = pipeline_stage_runs.business_date
          AND strategy_learning.canonical_run_id = pipeline_stage_runs.canonical_run_id
          AND strategy_learning.status IN ('running', 'success')
          AND strategy_learning.lease_owner IS NOT NULL
          AND strategy_learning.lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
     )
   )
   AND (
     (
       canonical_run_id = $14
       AND (
         status IN ('waiting', 'error')
         OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
       )
     )
     OR (
       canonical_run_id <> $15
       AND (
         status IN ('waiting', 'error', 'success')
         OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
       )
     )
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  enqueueAuthorizedReadRow: {
    statementKey: 'ops:read:282a6449e34ce5ce',
    pgSql: `SELECT business_date, stage, canonical_run_id, status, cursor_key,
       processed_count, expected_count, persisted_count, attempt_count,
       lease_owner, lease_expires_at
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = $2`,
  },
  claimStage: {
    statementKey: 'ops:write:5d2a8828e5640d9e',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'running',
       lease_owner = $1,
       lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($2::text)::interval, 'YYYY-MM-DD HH24:MI:SS'),
       started_at = COALESCE(started_at, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')),
       attempt_count = attempt_count + 1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $3
   AND stage = $4
   AND ($5::text IS NULL OR canonical_run_id = $6::text)
   AND (
     status = 'queued'
     OR (status = 'running' AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
   )
RETURNING business_date, stage, canonical_run_id, status, cursor_key,
          processed_count, expected_count, persisted_count, attempt_count,
          lease_owner, lease_expires_at`,
  },
  requeueFenced: {
    statementKey: 'ops:write:dc49979c0ef8461b',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'queued',
       lease_owner = NULL,
       lease_expires_at = NULL,
       attempt_count = GREATEST(0, attempt_count - 1),
       queued_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $1
   AND stage = $2
   AND canonical_run_id = $3
   AND status = 'running'
   AND lease_owner = $4
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING status`,
  },
  setCursorFenced: {
    statementKey: 'ops:write:76364c2e3d7fac75',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET cursor_key = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND canonical_run_id = $4
   AND status = 'running'
   AND lease_owner = $5
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING cursor_key`,
  },
  markStage: {
    statementKey: 'ops:write:dac550016d180826',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = $1,
       last_error = $2,
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = CASE WHEN $3::text IN ('success', 'error') THEN to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') ELSE NULL END,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $4 AND stage = $5`,
  },
  markStageFenced: {
    statementKey: 'ops:write:6f5f644db2fcf7ed',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = $1,
       last_error = $2,
       lease_owner = NULL,
       lease_expires_at = NULL,
       cursor_key = COALESCE($3::text, cursor_key),
       completed_at = CASE WHEN $4::text IN ('success', 'error') THEN to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') ELSE NULL END,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $5
   AND stage = $6
   AND canonical_run_id = $7
   AND ($8::text IS NULL OR cursor_key = $9::text)
   AND ($10::text IS NULL OR (
     status = 'running'
     AND lease_owner = $11::text
     AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   ))
   AND ($12::text IS NULL OR status = $13::text)
   AND ($14::integer = 0 OR lease_owner IS NULL)
   AND (status <> 'success' OR $15::text = 'success')
RETURNING status`,
  },
} as const
