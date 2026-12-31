import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'

export type StrategyLearningRunRow = {
  business_date: string
  canonical_run_id: string
  producer_run_id: string | null
  status: 'queued' | 'running' | 'success' | 'error'
  cursor_symbol: string | null
  expected_candidates: number | null
  processed_candidates: number
  strategy_count: number | null
  expected_decision_rows: number | null
  persisted_decision_rows: number
  lease_owner: string | null
  lease_expires_at: string | null
  completed_at: string | null
  production_authority_intent: number
  policy_closure_status: 'pending' | 'materialized' | 'evidence_only'
  policy_closure_reason: string | null
  policy_closure_completed_at: string | null
}

export const STRATEGY_LEARNING_LEASE_SECONDS = 900

export function isStrategyLearningTerminalFailure(error: unknown): boolean {
  // The finalizer wraps stage errors as strategy_learning_finalizer_stage_failed:<stage>:<reason>; judge the reason.
  const message = (error instanceof Error ? error.message : String(error))
    .replace(/^strategy_learning_finalizer_stage_failed:[a-z_]+:/, '')
  return message.startsWith('strategy_learning_production_authority_denied:')
    || message.startsWith('strategy_learning_live_policy_closure_missing:')
    || message.startsWith('strategy_learning_durable_production_authority_intent_required:')
    || (message.startsWith('evening_chain_formal_evidence_backlog:')
      && message.includes('formal_canonical_head_missing'))
}

export type TerminalFailurePropagationOptions = {
  /** The caller writes its own post-verify-chain error entry right after; skip ours (KV allows one write per key per second). */
  postVerifyEntryWrittenByCaller?: boolean
}

export async function propagateStrategyLearningTerminalFailure(
  db: D1Database,
  input: { businessDate: string; canonicalRunId: string },
  kv?: KVNamespace,
  options: TerminalFailurePropagationOptions = {},
): Promise<void> {
  const { results: closed } = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)],
    () => db.prepare(`
    UPDATE pipeline_stage_runs SET status='error', completed_at=CURRENT_TIMESTAMP,
      updated_at=CURRENT_TIMESTAMP,
      last_error=(SELECT last_error FROM strategy_learning_runs WHERE business_date=?)
    WHERE business_date=? AND stage='post_verify_chain' AND canonical_run_id=?
      AND status IN ('waiting','running') AND lease_owner IS NULL
      AND EXISTS (SELECT 1 FROM strategy_learning_runs l
        WHERE l.business_date=pipeline_stage_runs.business_date
          AND l.canonical_run_id=pipeline_stage_runs.canonical_run_id AND l.status='error')
    RETURNING last_error
  `).bind(input.businessDate, input.businessDate, input.canonicalRunId).all<{ last_error: string | null }>(),
  )
  // RETURNING names only the row this statement closed (writer-epoch triggers make meta.changes unsafe).
  // Without this the post-verify-chain scheduler entry stays at its last 'running' (waiting for queued
  // strategy-learning) write while the stage row is error.
  if (kv && closed.length > 0 && !options.postVerifyEntryWrittenByCaller) {
    const error = closed[0].last_error ?? 'strategy_learning_error'
    const { logSchedulerRunResult } = await import('./schedulerRunLogger')
    await logSchedulerRunResult(kv, 'post-verify-chain', {
      status: 'error', duration_ms: 0,
      summary: `status=failed post-verify-chain closed by strategy-learning terminal failure date=${input.businessDate} error=${error}`,
      run_id: input.canonicalRunId, run_date: input.businessDate, error, strict: false,
    })
  }
  const { closeEveningChainRootAndLog, closeEveningChainRootIfComplete } = await import('./eveningChainRootClosure')
  // The failure itself is the outcome here, so a lost receipt must not mask it with a KV error.
  if (kv) await closeEveningChainRootAndLog(kv, db, { ...input, strict: false })
  else await closeEveningChainRootIfComplete(db, input)
}

/**
 * PV1105: a learning run that failed while post-verify still held its lease left the propagation above
 * a no-op (11/17, 11/18). Post-verify calls this right after its unleased 'waiting' write; a failure
 * recorded later finds 'waiting' and propagates itself, so one of the two always closes the stage.
 * Returns the learning error when the stage is now closed as error.
 */
export async function propagateStrategyLearningFailureAfterWaiting(
  db: D1Database,
  input: { businessDate: string; canonicalRunId: string },
  kv?: KVNamespace,
  options: TerminalFailurePropagationOptions = {},
): Promise<string | null> {
  const learning = await db.prepare(`
    SELECT status, canonical_run_id, last_error FROM strategy_learning_runs WHERE business_date=?
  `).bind(input.businessDate).first<{ status: string; canonical_run_id: string; last_error: string | null }>()
  if (learning?.status !== 'error' || learning.canonical_run_id !== input.canonicalRunId) return null
  await propagateStrategyLearningTerminalFailure(db, input, kv, options)
  const stage = await db.prepare(`
    SELECT status FROM pipeline_stage_runs
     WHERE business_date=? AND stage='post_verify_chain' AND canonical_run_id=?
  `).bind(input.businessDate, input.canonicalRunId).first<{ status: string }>()
  return stage?.status === 'error' ? learning.last_error ?? 'strategy_learning_error' : null
}

export type StrategyLearningLeaseIdentity = {
  businessDate: string
  canonicalRunId: string
  leaseOwner: string
}

const STRATEGY_LEARNING_LEASE_LOST_PREFIX = 'strategy_learning_lease_lost:'

export function isStrategyLearningLeaseLost(error: unknown): boolean {
  const reason = error instanceof Error ? error.message : String(error)
  return reason.startsWith(STRATEGY_LEARNING_LEASE_LOST_PREFIX)
}

function strategyLearningLeaseLost(input: StrategyLearningLeaseIdentity): Error {
  return new Error(`${STRATEGY_LEARNING_LEASE_LOST_PREFIX}${input.businessDate}:${input.canonicalRunId}:${input.leaseOwner}`)
}

type UniverseRow = {
  producer_run_id: string | null
  expected_candidates: number
}

export async function inspectCanonicalStrategyUniverse(
  db: D1Database,
  businessDate: string,
  canonicalProducerRunId?: string | null,
): Promise<UniverseRow> {
  if (canonicalProducerRunId) {
    const row = await db.prepare(`
      SELECT ? AS producer_run_id, COUNT(*) AS expected_candidates
        FROM selection_reference_snapshots_v1
       WHERE signal_date=?
         AND producer_run_id=?
         AND hard_gate_passed=1
         AND strategy_labeled=1
         AND strategy_matrix_status='ready'
    `).bind(canonicalProducerRunId, businessDate, canonicalProducerRunId).first<UniverseRow>()
    return {
      producer_run_id: canonicalProducerRunId,
      expected_candidates: Math.max(0, Number(row?.expected_candidates ?? 0)),
    }
  }
  const row = await db.prepare(`
    SELECT MAX(r.producer_run_id) AS producer_run_id,
           COUNT(*) AS expected_candidates
      FROM selection_reference_snapshots_v1 r
     WHERE r.signal_date=?
       AND r.hard_gate_passed=1
       AND r.strategy_labeled=1
       AND r.strategy_matrix_status='ready'
       AND EXISTS (
         SELECT 1
           FROM canonical_run_heads h
          WHERE h.logical_run_key='screener:' || r.signal_date || ':TW:production:market_screener'
            AND h.run_id=r.producer_run_id
       )
  `).bind(businessDate).first<UniverseRow>()
  return {
    producer_run_id: row?.producer_run_id ?? null,
    expected_candidates: Math.max(0, Number(row?.expected_candidates ?? 0)),
  }
}

export async function initializeStrategyLearningRun(
  db: D1Database,
  input: {
    businessDate: string
    runId: string
    strategyCount: number
    universeDb?: D1Database
    canonicalProducerRunId?: string | null
    productionAuthorityIntent?: boolean
  },
): Promise<StrategyLearningRunRow> {
  const universe = await inspectCanonicalStrategyUniverse(
    input.universeDb ?? db, input.businessDate, input.canonicalProducerRunId,
  )
  if (!universe.producer_run_id || universe.expected_candidates <= 0) {
    throw new Error(`strategy_learning_reference_universe_missing:${input.businessDate}`)
  }
  const expectedRows = universe.expected_candidates * Math.max(0, Math.floor(input.strategyCount))
  const row = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)],
    async () => {
      await db.prepare(`
    INSERT INTO strategy_learning_runs (
      business_date, canonical_run_id, producer_run_id, status,
      expected_candidates, strategy_count, expected_decision_rows,
      production_authority_intent, policy_closure_status, updated_at
    ) VALUES (?, ?, ?, 'queued', ?, ?, ?, ?, 'pending', CURRENT_TIMESTAMP)
    ON CONFLICT(business_date) DO UPDATE SET
      canonical_run_id=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id
          THEN excluded.canonical_run_id
        ELSE strategy_learning_runs.canonical_run_id
      END,
      producer_run_id=excluded.producer_run_id,
      status=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN 'queued'
        ELSE strategy_learning_runs.status
      END,
      cursor_symbol=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN NULL
        ELSE strategy_learning_runs.cursor_symbol
      END,
      processed_candidates=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN 0
        ELSE strategy_learning_runs.processed_candidates
      END,
      persisted_decision_rows=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN 0
        ELSE strategy_learning_runs.persisted_decision_rows
      END,
      expected_candidates=excluded.expected_candidates,
      strategy_count=excluded.strategy_count,
      expected_decision_rows=excluded.expected_decision_rows,
      production_authority_intent=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id
          THEN excluded.production_authority_intent
        ELSE MAX(strategy_learning_runs.production_authority_intent, excluded.production_authority_intent)
      END,
      policy_closure_status=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN 'pending'
        ELSE strategy_learning_runs.policy_closure_status
      END,
      policy_closure_reason=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN NULL
        ELSE strategy_learning_runs.policy_closure_reason
      END,
      policy_closure_completed_at=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN NULL
        ELSE strategy_learning_runs.policy_closure_completed_at
      END,
      lease_owner=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN NULL
        ELSE strategy_learning_runs.lease_owner
      END,
      lease_expires_at=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN NULL
        ELSE strategy_learning_runs.lease_expires_at
      END,
      completed_at=CASE
        WHEN strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id THEN NULL
        ELSE strategy_learning_runs.completed_at
      END,
      updated_at=CURRENT_TIMESTAMP
    WHERE strategy_learning_runs.status<>'success'
      AND (strategy_learning_runs.status<>'error'
        OR strategy_learning_runs.producer_run_id IS NOT excluded.producer_run_id)
  `).bind(
        input.businessDate,
        input.runId,
        universe.producer_run_id,
        universe.expected_candidates,
        input.strategyCount,
        expectedRows,
        input.productionAuthorityIntent ? 1 : 0,
      ).run()
      return loadStrategyLearningRun(db, input.businessDate)
    },
  )
  if (!row) throw new Error(`strategy_learning_run_init_failed:${input.businessDate}`)
  return row
}

export async function loadStrategyLearningRun(
  db: D1Database,
  businessDate: string,
): Promise<StrategyLearningRunRow | null> {
  return db.prepare(`
    SELECT business_date, canonical_run_id, producer_run_id, status, cursor_symbol,
           expected_candidates, processed_candidates, strategy_count,
           expected_decision_rows, persisted_decision_rows,
           lease_owner, lease_expires_at, completed_at,
           production_authority_intent, policy_closure_status,
           policy_closure_reason, policy_closure_completed_at
      FROM strategy_learning_runs
     WHERE business_date=?
  `).bind(businessDate).first<StrategyLearningRunRow>()
}

/**
 * Operator-only continuation after source/parity verification. Never reset progress.
 * A repair that changes the runtime registry (for example un-retiring a spec) passes the
 * repaired coverage expectation: queue redelivery never rewrites an errored run's counts.
 */
export async function resumeRepairedStrategyLearningRun(
  db: D1Database,
  input: {
    businessDate: string
    canonicalRunId: string
    producerRunId: string
    expectedCoverage?: { expectedCandidates: number; strategyCount: number }
  },
): Promise<boolean> {
  const receipt = `explicit_repair_resume:${crypto.randomUUID()}`
  const coverage = input.expectedCoverage
  if (coverage && !(coverage.expectedCandidates > 0 && coverage.strategyCount > 0)) {
    throw new Error(`strategy_learning_repair_coverage_invalid:${input.businessDate}`)
  }
  const row = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)],
    async () => {
      await db.batch([
    db.prepare(`UPDATE strategy_learning_runs SET status='queued',last_error=NULL,
      policy_closure_reason=?,updated_at=CURRENT_TIMESTAMP,
      expected_candidates=COALESCE(?,expected_candidates),strategy_count=COALESCE(?,strategy_count),
      expected_decision_rows=COALESCE(?,expected_decision_rows)
      WHERE business_date=? AND canonical_run_id=? AND producer_run_id=?
        AND status='error' AND lease_owner IS NULL AND lease_expires_at IS NULL
        AND EXISTS (SELECT 1 FROM pipeline_stage_runs p
          WHERE p.business_date=strategy_learning_runs.business_date
            AND p.stage='post_verify_chain' AND p.canonical_run_id=strategy_learning_runs.canonical_run_id
            AND p.status IN ('error','waiting') AND p.lease_owner IS NULL)
        AND EXISTS (SELECT 1 FROM pipeline_stage_runs p
          WHERE p.business_date=strategy_learning_runs.business_date
            AND p.stage='pipeline_execution' AND p.canonical_run_id=strategy_learning_runs.canonical_run_id
            AND p.status='success')
    `).bind(
      receipt,
      coverage ? Math.floor(coverage.expectedCandidates) : null,
      coverage ? Math.floor(coverage.strategyCount) : null,
      coverage ? Math.floor(coverage.expectedCandidates) * Math.floor(coverage.strategyCount) : null,
      input.businessDate,input.canonicalRunId,input.producerRunId,
    ),
    db.prepare(`UPDATE pipeline_stage_runs SET status='waiting',completed_at=NULL,last_error=NULL,
      updated_at=CURRENT_TIMESTAMP
      WHERE business_date=? AND stage='post_verify_chain' AND canonical_run_id=?
        AND status IN ('error','waiting') AND lease_owner IS NULL
        AND EXISTS (SELECT 1 FROM strategy_learning_runs l WHERE l.business_date=pipeline_stage_runs.business_date
          AND l.canonical_run_id=pipeline_stage_runs.canonical_run_id AND l.status='queued'
          AND l.policy_closure_reason=?)
    `).bind(input.businessDate,input.canonicalRunId,receipt),
      ])
      return loadStrategyLearningRun(db,input.businessDate)
    },
  )
  return row?.canonical_run_id === input.canonicalRunId && row?.status === 'queued'
    && row?.policy_closure_reason === receipt
}

export async function claimStrategyLearningPage(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { cursorSymbol: string; leaseSeconds?: number },
): Promise<StrategyLearningRunRow | null> {
  const modifier = `+${Math.max(30, Math.floor(input.leaseSeconds ?? STRATEGY_LEARNING_LEASE_SECONDS))} seconds`
  return db.prepare(`
    UPDATE strategy_learning_runs
       SET status='running', lease_owner=?, lease_expires_at=datetime('now', ?),
           attempt_count=attempt_count+1, updated_at=CURRENT_TIMESTAMP, last_error=NULL
     WHERE business_date=? AND canonical_run_id=?
       AND status IN ('queued', 'running')
       AND COALESCE(cursor_symbol, '')=?
       AND (
         lease_owner IS NULL
         OR lease_expires_at < CURRENT_TIMESTAMP
         OR lease_owner=?
       )
    RETURNING business_date, canonical_run_id, producer_run_id, status, cursor_symbol,
              expected_candidates, processed_candidates, strategy_count,
              expected_decision_rows, persisted_decision_rows,
              lease_owner, lease_expires_at, completed_at,
              production_authority_intent, policy_closure_status,
              policy_closure_reason, policy_closure_completed_at
  `).bind(
    input.leaseOwner,
    modifier,
    input.businessDate,
    input.canonicalRunId,
    input.cursorSymbol,
    input.leaseOwner,
  ).first<StrategyLearningRunRow>()
}

export async function heartbeatStrategyLearningLease(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { leaseSeconds?: number },
): Promise<boolean> {
  const modifier = `+${Math.max(30, Math.floor(input.leaseSeconds ?? STRATEGY_LEARNING_LEASE_SECONDS))} seconds`
  const row = await db.prepare(`
    UPDATE strategy_learning_runs
       SET lease_expires_at=datetime('now', ?), updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND status IN ('running', 'success') AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
    RETURNING 1 AS renewed
  `).bind(
    modifier,
    input.businessDate,
    input.canonicalRunId,
    input.leaseOwner,
  ).first<{ renewed: number }>()
  return Number(row?.renewed ?? 0) === 1
}

export async function assertStrategyLearningLease(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { leaseSeconds?: number },
): Promise<void> {
  if (!(await heartbeatStrategyLearningLease(db, input))) {
    throw strategyLearningLeaseLost(input)
  }
}

type StrategyLearningHeartbeatTimer = number

export type StrategyLearningLeaseHeartbeatController = {
  assertActive: () => Promise<void>
  stop: () => Promise<void>
  leaseError: () => Error | null
}

export function startStrategyLearningLeaseHeartbeat(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { leaseSeconds?: number },
  options: {
    intervalMs?: number
    heartbeat?: () => Promise<boolean>
    setIntervalFn?: (callback: () => void, intervalMs: number) => StrategyLearningHeartbeatTimer
    clearIntervalFn?: (timer: StrategyLearningHeartbeatTimer) => void
  } = {},
): StrategyLearningLeaseHeartbeatController {
  const intervalMs = Math.max(1_000, Math.floor(options.intervalMs ?? 60_000))
  const heartbeat = options.heartbeat
    ?? (() => heartbeatStrategyLearningLease(db, input))
  const setIntervalFn = options.setIntervalFn
    ?? ((callback, delayMs) => globalThis.setInterval(callback, delayMs) as unknown as number)
  const clearIntervalFn = options.clearIntervalFn
    ?? ((timer) => globalThis.clearInterval(timer))
  let stopped = false
  let lostError: Error | null = null
  let heartbeatInFlight: Promise<void> | null = null

  const pulse = (): Promise<void> => {
    if (lostError) return Promise.reject(lostError)
    if (heartbeatInFlight) return heartbeatInFlight
    const current = (async () => {
      try {
        if (!(await heartbeat())) throw strategyLearningLeaseLost(input)
      } catch (error) {
        lostError = isStrategyLearningLeaseLost(error)
          ? error as Error
          : strategyLearningLeaseLost(input)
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
      if (stopped) throw strategyLearningLeaseLost(input)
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

export async function checkpointStrategyLearningPage(
  db: D1Database,
  input: {
    businessDate: string
    canonicalRunId: string
    leaseOwner: string
    previousCursor: string
    nextCursor: string
    processedCandidates: number
    persistedRows: number
  },
): Promise<boolean> {
  const row = await db.prepare(`
    UPDATE strategy_learning_runs
       SET status='queued', cursor_symbol=?,
           processed_candidates=processed_candidates+?,
           persisted_decision_rows=persisted_decision_rows+?,
           lease_owner=NULL, lease_expires_at=NULL, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
       AND COALESCE(cursor_symbol, '')=?
    RETURNING 1 AS checkpointed
  `).bind(
    input.nextCursor,
    input.processedCandidates,
    input.persistedRows,
    input.businessDate,
    input.canonicalRunId,
    input.leaseOwner,
    input.previousCursor,
  ).first<{ checkpointed: number }>()
  return Number(row?.checkpointed ?? 0) === 1
}

export async function completeStrategyLearningRun(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { leaseSeconds?: number; evidenceDb?: D1Database },
): Promise<{ candidateRows: number; decisionRows: number; expectedCandidates: number; expectedRows: number } | null> {
  const state = await loadStrategyLearningRun(db, input.businessDate)
  if (!state) throw new Error(`strategy_learning_run_missing:${input.businessDate}`)
  if (
    state.canonical_run_id !== input.canonicalRunId
    || state.status !== 'running'
    || state.lease_owner !== input.leaseOwner
  ) return null
  const expectedCandidates = Math.max(0, Number(state.expected_candidates ?? 0))
  const expectedRows = Math.max(0, Number(state.expected_decision_rows ?? 0))
  const durableCoverageComplete = expectedCandidates > 0
    && expectedRows > 0
    && Boolean(state.cursor_symbol)
    && Math.max(0, Number(state.processed_candidates ?? 0)) === expectedCandidates
    && Math.max(0, Number(state.persisted_decision_rows ?? 0)) === expectedRows
  let candidateRows = Math.max(0, Number(state.processed_candidates ?? 0))
  let decisionRows = Math.max(0, Number(state.persisted_decision_rows ?? 0))
  if (!durableCoverageComplete) {
    const coverage = await (input.evidenceDb ?? db).prepare(`
      SELECT COUNT(DISTINCT d.symbol) AS candidate_rows,
             COUNT(*) AS decision_rows
        FROM strategy_decision_log d
        JOIN strategy_spec_registry s
          ON s.strategy_id=d.strategy_id AND s.version=d.strategy_version
       WHERE d.date=? AND s.status <> 'retired'
    `).bind(input.businessDate).first<{ candidate_rows: number; decision_rows: number }>()
    candidateRows = Math.max(0, Number(coverage?.candidate_rows ?? 0))
    decisionRows = Math.max(0, Number(coverage?.decision_rows ?? 0))
  }
  if (candidateRows !== expectedCandidates || decisionRows !== expectedRows) {
    const error = `strategy_learning_incomplete:candidates=${candidateRows}/${expectedCandidates}:rows=${decisionRows}/${expectedRows}`
    throw new Error(error)
  }
  const modifier = `+${Math.max(30, Math.floor(input.leaseSeconds ?? STRATEGY_LEARNING_LEASE_SECONDS))} seconds`
  const row = await db.prepare(`
    UPDATE strategy_learning_runs
       SET status='running', processed_candidates=?, persisted_decision_rows=?,
            lease_expires_at=datetime('now', ?), completed_at=NULL,
           updated_at=CURRENT_TIMESTAMP, last_error=NULL
     WHERE business_date=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
    RETURNING 1 AS completed
  `).bind(
    candidateRows, decisionRows, modifier, input.businessDate, input.canonicalRunId, input.leaseOwner,
  ).first<{ completed: number }>()
  if (Number(row?.completed ?? 0) !== 1) return null
  return { candidateRows, decisionRows, expectedCandidates, expectedRows }
}

export async function markStrategyLearningRunFinalized(
  db: D1Database,
  input: StrategyLearningLeaseIdentity,
): Promise<boolean> {
  const row = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)],
    () => db.prepare(`
    UPDATE strategy_learning_runs
       SET status='success', completed_at=CURRENT_TIMESTAMP,
           updated_at=CURRENT_TIMESTAMP, last_error=NULL
     WHERE business_date=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
       AND processed_candidates=expected_candidates
       AND persisted_decision_rows=expected_decision_rows
       AND policy_closure_status IN ('materialized', 'evidence_only')
       AND (
         production_authority_intent=0
         OR policy_closure_status='materialized'
       )
       AND EXISTS (
         SELECT 1
           FROM pipeline_stage_runs p
          WHERE p.business_date=strategy_learning_runs.business_date
            AND p.stage='post_verify_chain'
            AND p.canonical_run_id=strategy_learning_runs.canonical_run_id
            AND p.status IN ('running', 'waiting', 'success')
       )
    RETURNING 1 AS finalized
  `).bind(input.businessDate, input.canonicalRunId, input.leaseOwner).first<{ finalized: number }>(),
  )
  return Number(row?.finalized ?? 0) === 1
}

export async function recordStrategyLearningPolicyClosure(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & {
    status: 'materialized' | 'evidence_only'
    reason: string
  },
): Promise<boolean> {
  const row = await db.prepare(`
    UPDATE strategy_learning_runs
       SET policy_closure_status=?, policy_closure_reason=?,
           policy_closure_completed_at=CURRENT_TIMESTAMP,
           updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
       AND processed_candidates=expected_candidates
       AND persisted_decision_rows=expected_decision_rows
       AND (
         production_authority_intent=0
         OR ?='materialized'
       )
    RETURNING 1 AS recorded
  `).bind(
    input.status,
    input.reason.slice(0, 1000),
    input.businessDate,
    input.canonicalRunId,
    input.leaseOwner,
    input.status,
  ).first<{ recorded: number }>()
  return Number(row?.recorded ?? 0) === 1
}

export async function closeStrategyLearningPostVerifyStage(
  db: D1Database,
  input: Pick<StrategyLearningLeaseIdentity, 'businessDate' | 'canonicalRunId'>,
): Promise<boolean> {
  // Evidence-only recovery closes execution bookkeeping, never policy promotion.
  // A recovered downstream chain may finish despite its parent's Atomic failure.
  // Verify and post-pipeline must then have independently succeeded for this owner;
  // the root closure still requires pipeline_execution itself to succeed.
  const policyClosureFence = `(
              (strategy_learning.production_authority_intent=1
                AND strategy_learning.policy_closure_status='materialized')
              OR (
                strategy_learning.production_authority_intent=0
                AND strategy_learning.policy_closure_status='evidence_only'
                AND strategy_learning.completed_at IS NOT NULL
                AND strategy_learning.policy_closure_completed_at IS NOT NULL
                AND strategy_learning.expected_candidates>0
                AND strategy_learning.processed_candidates=strategy_learning.expected_candidates
                AND strategy_learning.expected_decision_rows>0
                AND strategy_learning.persisted_decision_rows=strategy_learning.expected_decision_rows
                AND EXISTS (
                  SELECT 1 FROM pipeline_stage_runs execution
                   WHERE execution.business_date=pipeline_stage_runs.business_date
                     AND execution.stage='pipeline_execution'
                     AND execution.canonical_run_id=pipeline_stage_runs.canonical_run_id
                     AND (execution.status='success' OR (
                       execution.status='error'
                       AND (
                         SELECT COUNT(*) FROM pipeline_stage_runs upstream
                          WHERE upstream.business_date=pipeline_stage_runs.business_date
                            AND upstream.canonical_run_id=pipeline_stage_runs.canonical_run_id
                            AND upstream.stage IN ('post_pipeline_chain','verify_v2')
                            AND upstream.status='success'
                            AND upstream.completed_at IS NOT NULL
                       )=2
                     ))
                )
                AND EXISTS (
                  SELECT 1 FROM scheduler_execution_tickets_v1 root
                   WHERE root.business_date=pipeline_stage_runs.business_date
                     AND root.scheduler_job_id='evening-chain'
                     AND root.ticket_kind='physical_root'
                )
              )
            )`

  return withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)],
    async () => {
  const alreadyClosed = await db.prepare(`
    SELECT 1 AS closed
      FROM pipeline_stage_runs
     WHERE business_date=? AND stage='post_verify_chain'
       AND canonical_run_id=? AND status='success'
       AND EXISTS (
         SELECT 1
           FROM strategy_learning_runs strategy_learning
          WHERE strategy_learning.business_date=pipeline_stage_runs.business_date
            AND strategy_learning.canonical_run_id=pipeline_stage_runs.canonical_run_id
            AND strategy_learning.status='success'
            AND ${policyClosureFence}
       )
     LIMIT 1
  `).bind(input.businessDate, input.canonicalRunId).first<{ closed: number }>()
  if (Number(alreadyClosed?.closed ?? 0) === 1) return true

  const row = await db.prepare(`
    UPDATE pipeline_stage_runs
       SET status='success', completed_at=CURRENT_TIMESTAMP,
           updated_at=CURRENT_TIMESTAMP, last_error=NULL
     WHERE business_date=? AND stage='post_verify_chain'
       AND canonical_run_id=? AND status='waiting'
       AND lease_owner IS NULL
       AND EXISTS (
         SELECT 1
           FROM strategy_learning_runs strategy_learning
          WHERE strategy_learning.business_date=pipeline_stage_runs.business_date
            AND strategy_learning.canonical_run_id=pipeline_stage_runs.canonical_run_id
            AND strategy_learning.status='success'
            AND ${policyClosureFence}
       )
    RETURNING 1 AS closed
  `).bind(input.businessDate, input.canonicalRunId).first<{ closed: number }>()
  return Number(row?.closed ?? 0) === 1
    },
  )
}

export async function hasStrategyLearningPostVerifyAuthority(
  db: D1Database,
  input: Pick<StrategyLearningLeaseIdentity, 'businessDate' | 'canonicalRunId'>,
): Promise<boolean> {
  const row = await db.prepare(`
    SELECT 1 AS authorized
      FROM pipeline_stage_runs
     WHERE business_date=?
       AND stage='post_verify_chain'
       AND canonical_run_id=?
       AND status IN ('running', 'waiting', 'success')
     LIMIT 1
  `).bind(input.businessDate, input.canonicalRunId).first<{ authorized: number }>()
  return Number(row?.authorized ?? 0) === 1
}

export async function adoptStrategyLearningPostVerifyAuthority(
  db: D1Database,
  input: Pick<StrategyLearningLeaseIdentity, 'businessDate' | 'canonicalRunId'>,
): Promise<boolean> {
  const row = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)],
    () => db.prepare(`
    UPDATE strategy_learning_runs
       SET canonical_run_id=?, last_error=NULL, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=?
       AND canonical_run_id<>?
       AND status='queued'
       AND lease_owner IS NULL AND lease_expires_at IS NULL
       AND expected_candidates>0
       AND processed_candidates=expected_candidates
       AND expected_decision_rows>0
       AND persisted_decision_rows=expected_decision_rows
       AND last_error LIKE 'strategy_learning_finalize_authority_lost:%'
       AND EXISTS (
         SELECT 1
           FROM pipeline_stage_runs p
          WHERE p.business_date=strategy_learning_runs.business_date
            AND p.stage='post_verify_chain'
            AND p.canonical_run_id=?
            AND p.status IN ('running', 'waiting', 'success')
       )
    RETURNING 1 AS adopted
  `).bind(
    input.canonicalRunId,
    input.businessDate,
    input.canonicalRunId,
    input.canonicalRunId,
  ).first<{ adopted: number }>(),
  )
  return Number(row?.adopted ?? 0) === 1
}

export async function reclaimStrategyLearningFinalizedLease(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { leaseSeconds?: number },
): Promise<boolean> {
  const modifier = `+${Math.max(30, Math.floor(input.leaseSeconds ?? STRATEGY_LEARNING_LEASE_SECONDS))} seconds`
  const row = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)],
    () => db.prepare(`
    UPDATE strategy_learning_runs
       SET lease_expires_at=datetime('now', ?), updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND status='success' AND completed_at IS NOT NULL
       AND lease_owner IS NOT NULL AND lease_owner=?
       AND lease_expires_at IS NOT NULL
       AND lease_expires_at < CURRENT_TIMESTAMP
       AND EXISTS (
         SELECT 1
           FROM pipeline_stage_runs p
          WHERE p.business_date=strategy_learning_runs.business_date
            AND p.stage='post_verify_chain'
            AND p.canonical_run_id=strategy_learning_runs.canonical_run_id
            AND p.status IN ('running', 'waiting', 'success')
       )
    RETURNING 1 AS reclaimed
  `).bind(
    modifier,
    input.businessDate,
    input.canonicalRunId,
    input.leaseOwner,
  ).first<{ reclaimed: number }>(),
  )
  return Number(row?.reclaimed ?? 0) === 1
}

export async function releaseStrategyLearningFinalizedLease(
  db: D1Database,
  input: StrategyLearningLeaseIdentity,
): Promise<boolean> {
  const row = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:strategy_learning_stage:${input.businessDate}`)],
    () => db.prepare(`
    UPDATE strategy_learning_runs
       SET lease_owner=NULL, lease_expires_at=NULL, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND status='success' AND completed_at IS NOT NULL
       AND lease_owner=? AND lease_expires_at >= CURRENT_TIMESTAMP
       AND EXISTS (
         SELECT 1
           FROM pipeline_stage_runs p
          WHERE p.business_date=strategy_learning_runs.business_date
            AND p.stage='post_verify_chain'
            AND p.canonical_run_id=strategy_learning_runs.canonical_run_id
            AND p.status IN ('running', 'waiting', 'success')
       )
    RETURNING 1 AS released
  `).bind(input.businessDate, input.canonicalRunId, input.leaseOwner).first<{ released: number }>(),
  )
  return Number(row?.released ?? 0) === 1
}

export async function deferStrategyLearningFinalizer(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { error: string },
): Promise<boolean> {
  const row = await db.prepare(`
    UPDATE strategy_learning_runs
       SET status='queued', lease_owner=NULL, lease_expires_at=NULL, completed_at=NULL,
           policy_closure_status='pending', policy_closure_reason=?,
           policy_closure_completed_at=NULL, last_error=?, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
       AND processed_candidates=expected_candidates
       AND persisted_decision_rows=expected_decision_rows
    RETURNING 1 AS deferred
  `).bind(
    input.error.slice(0, 1000), input.error.slice(0, 1000),
    input.businessDate, input.canonicalRunId, input.leaseOwner,
  ).first<{ deferred: number }>()
  return Number(row?.deferred ?? 0) === 1
}

export const STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX = 'strategy_learning_materialize_transient_retry:'

/** Hands a page that hit a transient D1 error back unleased at its durable cursor; progress is untouched. */
export async function releaseStrategyLearningPageForRetry(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { error: string },
): Promise<boolean> {
  const row = await db.prepare(`
    UPDATE strategy_learning_runs
       SET status='queued', lease_owner=NULL, lease_expires_at=NULL,
           last_error=?, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
    RETURNING 1 AS released
  `).bind(
    input.error.slice(0, 1000), input.businessDate, input.canonicalRunId, input.leaseOwner,
  ).first<{ released: number }>()
  return Number(row?.released ?? 0) === 1
}

export async function failStrategyLearningRun(
  db: D1Database,
  input: StrategyLearningLeaseIdentity & { error: string },
): Promise<boolean> {
  const row = await db.prepare(`
    UPDATE strategy_learning_runs
       SET status='error', lease_owner=NULL, lease_expires_at=NULL, completed_at=NULL,
           policy_closure_status='pending', policy_closure_reason=?,
           policy_closure_completed_at=NULL, last_error=?, updated_at=CURRENT_TIMESTAMP
     WHERE business_date=? AND canonical_run_id=?
       AND status='running' AND lease_owner=?
       AND lease_expires_at >= CURRENT_TIMESTAMP
    RETURNING 1 AS failed
  `).bind(
    input.error.slice(0, 1000), input.error.slice(0, 1000),
    input.businessDate, input.canonicalRunId, input.leaseOwner,
  ).first<{ failed: number }>()
  return Number(row?.failed ?? 0) === 1
}

// Card #956 (P3 ops 956-b2, CR r1 F2): Additive PG-native SQL constants & standalone advisory lock
// (SPEC concurrency rules #2-#4; D1 runtime untouched).
// Shared lock key `ops:strategy_learning_stage:<business_date>` MUST be acquired first in the
// same PG transaction by ALL 13 cross-table writers contesting `(ops.strategy_learning_runs,
// ops.pipeline_stage_runs)` on a `business_date` so concurrent failure propagation, repair resume,
// finalization, post-verify close/transition, authority adoption, and finalized-lease
// reclaim/release serialize cleanly without split-brain:
//   - `worker/src/lib/strategyLearningRunState.ts` (8 writes, 956-b2):
//       1. `propagateTerminalFailure` (`ops:write:f1714bdf0ba51206`)
//       2. `resumeRepairedStrategyLearningRun` stmt 1 (`ops:write:1951db278888c7b0`)
//       3. `resumeRepairedStrategyLearningRun` stmt 2 (`ops:write:2e632a41793bb8fb`)
//       4. `markStrategyLearningRunFinalized` (`ops:write:c03537e84af6e1ec`)
//       5. `closeStrategyLearningPostVerifyStage` (`ops:write:2fefde628605a924`)
//       6. `adoptStrategyLearningPostVerifyAuthority` (`ops:write:7d39022c0aa7e3c6`)
//       7. `reclaimStrategyLearningFinalizedLease` (`ops:write:c28472db191701fb`)
//       8. `releaseStrategyLearningFinalizedLease` (`ops:write:f7ee92fbb4501956`)
//   - `worker/src/lib/pipelineStageLease.ts` (5 `post_verify_chain` writes, PR #904 / 956-b1):
//       9. `enqueueInsertPostVerify`
//      10. `enqueueAdoptPostVerify`
//      11. `enqueueSupersedePostVerify`
//      12. `enqueueAuthorizedInsertPostVerify`
//      13. `enqueueAuthorizedTransitionPostVerify`
export const STRATEGY_LEARNING_STAGE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const STRATEGY_LEARNING_STAGE_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:strategy_learning_stage:' || $1::text, 0))"

const STRATEGY_LEARNING_POLICY_CLOSURE_FENCE_PG_SQL = `(
  (strategy_learning.production_authority_intent = 1
    AND strategy_learning.policy_closure_status = 'materialized')
  OR (
    strategy_learning.production_authority_intent = 0
    AND strategy_learning.policy_closure_status = 'evidence_only'
    AND strategy_learning.completed_at IS NOT NULL
    AND strategy_learning.policy_closure_completed_at IS NOT NULL
    AND strategy_learning.expected_candidates > 0
    AND strategy_learning.processed_candidates = strategy_learning.expected_candidates
    AND strategy_learning.expected_decision_rows > 0
    AND strategy_learning.persisted_decision_rows = strategy_learning.expected_decision_rows
    AND EXISTS (
      SELECT 1 FROM ops.pipeline_stage_runs execution
       WHERE execution.business_date = ops.pipeline_stage_runs.business_date
         AND execution.stage = 'pipeline_execution'
         AND execution.canonical_run_id = ops.pipeline_stage_runs.canonical_run_id
         AND (execution.status = 'success' OR (
           execution.status = 'error'
           AND (
             SELECT COUNT(*) FROM ops.pipeline_stage_runs upstream
              WHERE upstream.business_date = ops.pipeline_stage_runs.business_date
                AND upstream.canonical_run_id = ops.pipeline_stage_runs.canonical_run_id
                AND upstream.stage IN ('post_pipeline_chain', 'verify_v2')
                AND upstream.status = 'success'
                AND upstream.completed_at IS NOT NULL
           ) = 2
         ))
    )
    AND EXISTS (
      SELECT 1 FROM ops.scheduler_execution_tickets_v1 root
       WHERE root.business_date = ops.pipeline_stage_runs.business_date
         AND root.scheduler_job_id = 'evening-chain'
         AND root.ticket_kind = 'physical_root'
    )
  )
)`

export const STRATEGY_LEARNING_RUN_STATE_PG_SQL = {
  propagateTerminalFailure: {
    statementKey: 'ops:write:f1714bdf0ba51206',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'error',
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       last_error = (SELECT last_error FROM ops.strategy_learning_runs WHERE business_date = $1)
 WHERE business_date = $2
   AND stage = 'post_verify_chain'
   AND canonical_run_id = $3
   AND status IN ('waiting', 'running')
   AND lease_owner IS NULL
   AND EXISTS (
     SELECT 1 FROM ops.strategy_learning_runs l
      WHERE l.business_date = ops.pipeline_stage_runs.business_date
        AND l.canonical_run_id = ops.pipeline_stage_runs.canonical_run_id
        AND l.status = 'error'
   )
RETURNING last_error`,
  },
  loadLearningStatusForFailurePropagation: {
    statementKey: 'ops:read:1f7277cef402583f',
    pgSql: `SELECT status, canonical_run_id, last_error
  FROM ops.strategy_learning_runs
 WHERE business_date = $1`,
  },
  loadPostVerifyStageStatusForFailurePropagation: {
    statementKey: 'ops:read:b25caac1a20652c1',
    pgSql: `SELECT status
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'post_verify_chain' AND canonical_run_id = $2`,
  },
  inspectCanonicalStrategyUniverse: {
    statementKey: 'multi_domain:read:f0a08ac84d506c74',
    pgSql: `SELECT MAX(r.producer_run_id) AS producer_run_id,
       COUNT(*)::bigint AS expected_candidates
  FROM learning.selection_reference_snapshots_v1 r
 WHERE r.signal_date = $1
   AND r.hard_gate_passed = 1
   AND r.strategy_labeled = 1
   AND r.strategy_matrix_status = 'ready'
   AND EXISTS (
     SELECT 1
       FROM ops.canonical_run_heads h
      WHERE h.logical_run_key = 'screener:' || r.signal_date || ':TW:production:market_screener'
        AND h.run_id = r.producer_run_id
   )`,
  },
  initializeStrategyLearningRun: {
    statementKey: 'ops:write:81a2846c38eb89fd',
    pgSql: `INSERT INTO ops.strategy_learning_runs (
  business_date, canonical_run_id, producer_run_id, status,
  expected_candidates, strategy_count, expected_decision_rows,
  production_authority_intent, policy_closure_status, updated_at
) VALUES ($1, $2, $3, 'queued', $4, $5, $6, $7, 'pending',
          to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
ON CONFLICT (business_date) DO UPDATE SET
  canonical_run_id = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id
      THEN EXCLUDED.canonical_run_id
    ELSE strategy_learning_runs.canonical_run_id
  END,
  producer_run_id = EXCLUDED.producer_run_id,
  status = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN 'queued'
    ELSE strategy_learning_runs.status
  END,
  cursor_symbol = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN NULL
    ELSE strategy_learning_runs.cursor_symbol
  END,
  processed_candidates = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN 0
    ELSE strategy_learning_runs.processed_candidates
  END,
  persisted_decision_rows = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN 0
    ELSE strategy_learning_runs.persisted_decision_rows
  END,
  expected_candidates = EXCLUDED.expected_candidates,
  strategy_count = EXCLUDED.strategy_count,
  expected_decision_rows = EXCLUDED.expected_decision_rows,
  production_authority_intent = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id
      THEN EXCLUDED.production_authority_intent
    ELSE GREATEST(strategy_learning_runs.production_authority_intent, EXCLUDED.production_authority_intent)
  END,
  policy_closure_status = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN 'pending'
    ELSE strategy_learning_runs.policy_closure_status
  END,
  policy_closure_reason = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN NULL
    ELSE strategy_learning_runs.policy_closure_reason
  END,
  policy_closure_completed_at = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN NULL
    ELSE strategy_learning_runs.policy_closure_completed_at
  END,
  lease_owner = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN NULL
    ELSE strategy_learning_runs.lease_owner
  END,
  lease_expires_at = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN NULL
    ELSE strategy_learning_runs.lease_expires_at
  END,
  completed_at = CASE
    WHEN strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id THEN NULL
    ELSE strategy_learning_runs.completed_at
  END,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
WHERE strategy_learning_runs.status <> 'success'
  AND (strategy_learning_runs.status <> 'error'
    OR strategy_learning_runs.producer_run_id IS DISTINCT FROM EXCLUDED.producer_run_id)`,
  },
  loadStrategyLearningRun: {
    statementKey: 'ops:read:b035d160967d57a7',
    pgSql: `SELECT business_date, canonical_run_id, producer_run_id, status, cursor_symbol,
       expected_candidates, processed_candidates, strategy_count,
       expected_decision_rows, persisted_decision_rows,
       lease_owner, lease_expires_at, completed_at,
       production_authority_intent, policy_closure_status,
       policy_closure_reason, policy_closure_completed_at
  FROM ops.strategy_learning_runs
 WHERE business_date = $1`,
  },
  resumeRepairedLearningRun: {
    statementKey: 'ops:write:1951db278888c7b0',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET status = 'queued',
       last_error = NULL,
       policy_closure_reason = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       expected_candidates = COALESCE($2::bigint, expected_candidates),
       strategy_count = COALESCE($3::bigint, strategy_count),
       expected_decision_rows = COALESCE($4::bigint, expected_decision_rows)
 WHERE business_date = $5
   AND canonical_run_id = $6
   AND producer_run_id = $7
   AND status = 'error'
   AND lease_owner IS NULL
   AND lease_expires_at IS NULL
   AND EXISTS (
     SELECT 1 FROM ops.pipeline_stage_runs p
      WHERE p.business_date = ops.strategy_learning_runs.business_date
        AND p.stage = 'post_verify_chain'
        AND p.canonical_run_id = ops.strategy_learning_runs.canonical_run_id
        AND p.status IN ('error', 'waiting')
        AND p.lease_owner IS NULL
   )
   AND EXISTS (
     SELECT 1 FROM ops.pipeline_stage_runs p
      WHERE p.business_date = ops.strategy_learning_runs.business_date
        AND p.stage = 'pipeline_execution'
        AND p.canonical_run_id = ops.strategy_learning_runs.canonical_run_id
        AND p.status = 'success'
   )`,
  },
  resumeRepairedPostVerifyStage: {
    statementKey: 'ops:write:2e632a41793bb8fb',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'waiting',
       completed_at = NULL,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $1
   AND stage = 'post_verify_chain'
   AND canonical_run_id = $2
   AND status IN ('error', 'waiting')
   AND lease_owner IS NULL
   AND EXISTS (
     SELECT 1 FROM ops.strategy_learning_runs l
      WHERE l.business_date = ops.pipeline_stage_runs.business_date
        AND l.canonical_run_id = ops.pipeline_stage_runs.canonical_run_id
        AND l.status = 'queued'
        AND l.policy_closure_reason = $3
   )`,
  },
  claimStrategyLearningPage: {
    statementKey: 'ops:write:6904585200be0de0',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET status = 'running',
       lease_owner = $1,
       lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($2::text)::interval, 'YYYY-MM-DD HH24:MI:SS'),
       attempt_count = attempt_count + 1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       last_error = NULL
 WHERE business_date = $3
   AND canonical_run_id = $4
   AND status IN ('queued', 'running')
   AND COALESCE(cursor_symbol, '') = $5
   AND (
     lease_owner IS NULL
     OR lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
     OR lease_owner = $6
   )
RETURNING business_date, canonical_run_id, producer_run_id, status, cursor_symbol,
          expected_candidates, processed_candidates, strategy_count,
          expected_decision_rows, persisted_decision_rows,
          lease_owner, lease_expires_at, completed_at,
          production_authority_intent, policy_closure_status,
          policy_closure_reason, policy_closure_completed_at`,
  },
  heartbeatStrategyLearningLease: {
    statementKey: 'ops:write:393dabcdf874e74d',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($1::text)::interval, 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND canonical_run_id = $3
   AND status IN ('running', 'success')
   AND lease_owner = $4
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING 1::bigint AS renewed`,
  },
  checkpointStrategyLearningPage: {
    statementKey: 'ops:write:34c80c76660ab5fc',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET status = 'queued',
       cursor_symbol = $1,
       processed_candidates = processed_candidates + $2,
       persisted_decision_rows = persisted_decision_rows + $3,
       lease_owner = NULL,
       lease_expires_at = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $4
   AND canonical_run_id = $5
   AND status = 'running'
   AND lease_owner = $6
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND COALESCE(cursor_symbol, '') = $7
RETURNING 1::bigint AS checkpointed`,
  },
  countStrategyDecisionCoverage: {
    statementKey: 'learning:read:e962523d27ef6a80',
    pgSql: `SELECT COUNT(DISTINCT d.symbol)::bigint AS candidate_rows,
       COUNT(*)::bigint AS decision_rows
  FROM learning.strategy_decision_log d
  JOIN learning.strategy_spec_registry s
    ON s.strategy_id = d.strategy_id AND s.version = d.strategy_version
 WHERE d.date = $1 AND s.status <> 'retired'`,
  },
  completeStrategyLearningRun: {
    statementKey: 'ops:write:5ae5ce84709e213b',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET status = 'running',
       processed_candidates = $1,
       persisted_decision_rows = $2,
       lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($3::text)::interval, 'YYYY-MM-DD HH24:MI:SS'),
       completed_at = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       last_error = NULL
 WHERE business_date = $4
   AND canonical_run_id = $5
   AND status = 'running'
   AND lease_owner = $6
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING 1::bigint AS completed`,
  },
  markStrategyLearningRunFinalized: {
    statementKey: 'ops:write:c03537e84af6e1ec',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET status = 'success',
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       last_error = NULL
 WHERE business_date = $1
   AND canonical_run_id = $2
   AND status = 'running'
   AND lease_owner = $3
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND processed_candidates = expected_candidates
   AND persisted_decision_rows = expected_decision_rows
   AND policy_closure_status IN ('materialized', 'evidence_only')
   AND (
     production_authority_intent = 0
     OR policy_closure_status = 'materialized'
   )
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs p
      WHERE p.business_date = ops.strategy_learning_runs.business_date
        AND p.stage = 'post_verify_chain'
        AND p.canonical_run_id = ops.strategy_learning_runs.canonical_run_id
        AND p.status IN ('running', 'waiting', 'success')
   )
RETURNING 1::bigint AS finalized`,
  },
  recordStrategyLearningPolicyClosure: {
    statementKey: 'ops:write:070498e61eff35d3',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET policy_closure_status = $1,
       policy_closure_reason = $2,
       policy_closure_completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $3
   AND canonical_run_id = $4
   AND status = 'running'
   AND lease_owner = $5
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND processed_candidates = expected_candidates
   AND persisted_decision_rows = expected_decision_rows
   AND (
     production_authority_intent = 0
     OR $6::text = 'materialized'
   )
RETURNING 1::bigint AS recorded`,
  },
  checkPostVerifyStageAlreadyClosed: {
    statementKey: 'ops:read:df1067b508f9763b',
    pgSql: `SELECT 1::bigint AS closed
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'post_verify_chain'
   AND canonical_run_id = $2 AND status = 'success'
   AND EXISTS (
     SELECT 1
       FROM ops.strategy_learning_runs strategy_learning
      WHERE strategy_learning.business_date = ops.pipeline_stage_runs.business_date
        AND strategy_learning.canonical_run_id = ops.pipeline_stage_runs.canonical_run_id
        AND strategy_learning.status = 'success'
        AND ${STRATEGY_LEARNING_POLICY_CLOSURE_FENCE_PG_SQL}
   )
 LIMIT 1`,
  },
  closePostVerifyStageSuccess: {
    statementKey: 'ops:write:2fefde628605a924',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'success',
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       last_error = NULL
 WHERE business_date = $1 AND stage = 'post_verify_chain'
   AND canonical_run_id = $2 AND status = 'waiting'
   AND lease_owner IS NULL
   AND EXISTS (
     SELECT 1
       FROM ops.strategy_learning_runs strategy_learning
      WHERE strategy_learning.business_date = ops.pipeline_stage_runs.business_date
        AND strategy_learning.canonical_run_id = ops.pipeline_stage_runs.canonical_run_id
        AND strategy_learning.status = 'success'
        AND ${STRATEGY_LEARNING_POLICY_CLOSURE_FENCE_PG_SQL}
   )
RETURNING 1::bigint AS closed`,
  },
  hasStrategyLearningPostVerifyAuthority: {
    statementKey: 'ops:read:a552ea9995be3f1f',
    pgSql: `SELECT 1::bigint AS authorized
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = 'post_verify_chain'
   AND canonical_run_id = $2
   AND status IN ('running', 'waiting', 'success')
 LIMIT 1`,
  },
  adoptStrategyLearningPostVerifyAuthority: {
    statementKey: 'ops:write:7d39022c0aa7e3c6',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET canonical_run_id = $1,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND canonical_run_id <> $3
   AND status = 'queued'
   AND lease_owner IS NULL AND lease_expires_at IS NULL
   AND expected_candidates > 0
   AND processed_candidates = expected_candidates
   AND expected_decision_rows > 0
   AND persisted_decision_rows = expected_decision_rows
   AND last_error LIKE 'strategy_learning_finalize_authority_lost:%'
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs p
      WHERE p.business_date = ops.strategy_learning_runs.business_date
        AND p.stage = 'post_verify_chain'
        AND p.canonical_run_id = $4
        AND p.status IN ('running', 'waiting', 'success')
   )
RETURNING 1::bigint AS adopted`,
  },
  reclaimStrategyLearningFinalizedLease: {
    statementKey: 'ops:write:c28472db191701fb',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($1::text)::interval, 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2 AND canonical_run_id = $3
   AND status = 'success' AND completed_at IS NOT NULL
   AND lease_owner IS NOT NULL AND lease_owner = $4
   AND lease_expires_at IS NOT NULL
   AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs p
      WHERE p.business_date = ops.strategy_learning_runs.business_date
        AND p.stage = 'post_verify_chain'
        AND p.canonical_run_id = ops.strategy_learning_runs.canonical_run_id
        AND p.status IN ('running', 'waiting', 'success')
   )
RETURNING 1::bigint AS reclaimed`,
  },
  releaseStrategyLearningFinalizedLease: {
    statementKey: 'ops:write:f7ee92fbb4501956',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET lease_owner = NULL,
       lease_expires_at = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $1 AND canonical_run_id = $2
   AND status = 'success' AND completed_at IS NOT NULL
   AND lease_owner = $3
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs p
      WHERE p.business_date = ops.strategy_learning_runs.business_date
        AND p.stage = 'post_verify_chain'
        AND p.canonical_run_id = ops.strategy_learning_runs.canonical_run_id
        AND p.status IN ('running', 'waiting', 'success')
   )
RETURNING 1::bigint AS released`,
  },
  deferStrategyLearningFinalizer: {
    statementKey: 'ops:write:40a3e80fdbf8456e',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET status = 'queued',
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = NULL,
       policy_closure_status = 'pending',
       policy_closure_reason = $1,
       policy_closure_completed_at = NULL,
       last_error = $2,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $3 AND canonical_run_id = $4
   AND status = 'running' AND lease_owner = $5
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND processed_candidates = expected_candidates
   AND persisted_decision_rows = expected_decision_rows
RETURNING 1::bigint AS deferred`,
  },
  releaseStrategyLearningPageForRetry: {
    statementKey: 'ops:write:19f7164a93bd7354',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET status = 'queued',
       lease_owner = NULL,
       lease_expires_at = NULL,
       last_error = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2 AND canonical_run_id = $3
   AND status = 'running' AND lease_owner = $4
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING 1::bigint AS released`,
  },
  failStrategyLearningRun: {
    statementKey: 'ops:write:80259403e3d5a6a4',
    pgSql: `UPDATE ops.strategy_learning_runs
   SET status = 'error',
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = NULL,
       policy_closure_status = 'pending',
       policy_closure_reason = $1,
       policy_closure_completed_at = NULL,
       last_error = $2,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $3 AND canonical_run_id = $4
   AND status = 'running' AND lease_owner = $5
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
RETURNING 1::bigint AS failed`,
  },
} as const

// Additional PG-native SQL constant for `inspectCanonicalStrategyUniverse` (explicit producerRunId branch,
// `SELECT ? AS producer_run_id, COUNT(*) ...` omitted by the SQLite inventory regex but covered live).
export const STRATEGY_LEARNING_RUN_STATE_EXTRA_PG_SQL = {
  inspectCanonicalStrategyUniverseByProducerRunId: {
    statementKey: 'extra:learning:read:strategyLearningRunState.inspectCanonicalStrategyUniverseByProducerRunId',
    pgSql: `SELECT $1::text AS producer_run_id, COUNT(*)::bigint AS expected_candidates
  FROM learning.selection_reference_snapshots_v1
 WHERE signal_date = $2
   AND producer_run_id = $3
   AND hard_gate_passed = 1
   AND strategy_labeled = 1
   AND strategy_matrix_status = 'ready'`,
  },
} as const
