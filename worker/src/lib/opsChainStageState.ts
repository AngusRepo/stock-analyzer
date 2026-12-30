/**
 * Writer for ops_chain_stage_state_v1 / ops_chain_stage_transitions_v1 (observability only).
 * - A row is written only when its status changes; the transition log gets one row per change.
 * - Status never regresses: a terminal stage goes back to running only when the attempt increases.
 * - Heartbeat: running, non-Cloud-Run stages only, at most once per 5 minutes, state table only.
 * - Repeating stages (catalog `repeat`): worst result of the day, last result refreshed at most once
 *   per 5 minutes (state table only), never running, never a heartbeat.
 * - Waiting: the status column has no waiting value (0027 CHECK), so a run that waits by design (run
 *   status waiting, or running with a future wait_until) is stored as running with a summary that
 *   starts with `status=waiting [wait_until=<ISO>]` (chainStageWaitSummary). A running row whose
 *   waiting changes (parked → dispatched) gets its summary rewritten; readers derive the wait from it.
 * - Chains other than daily_readiness are created on their period's first write (rows all pending).
 * - Every failure is caught and warned: a write failure never breaks the business flow.
 * - Rollback: wrangler var OPS_CHAIN_STAGE_STATE_WRITES = "0" stops every write.
 * Contract: audits/grafana-obs-eval-20261124/p2p3_contract.md.
 */
import type { Bindings } from '../types'
import { shadowDatabaseForDataDomain } from './dataDomainRegistry'
import {
  DAILY_READINESS_CHAIN_ID,
  DAILY_READINESS_STAGE_CATALOG,
  type ChainDefinition,
  type ChainStageCatalogEntry,
  chainDefinition,
  chainStage,
  chainsOfStage,
  periodKeyFor,
  stageExpectedByUtc,
  twDateOfUtc,
} from './opsChainStageCatalog'
import { opsRuntimeEnv, opsRuntimeTicket } from './opsRuntimeScope'
import type { SchedulerRunLogEntry } from './schedulerRunLogger'

export type ChainStageStatus = 'pending' | 'running' | 'success' | 'error' | 'skipped' | 'blocked'
const TERMINAL = new Set<ChainStageStatus>(['success', 'error', 'skipped', 'blocked'])
export const CHAIN_STAGE_HEARTBEAT_MIN_MS = 5 * 60_000
/** Longest TW market closure (Lunar New Year) is 9 calendar days; T→X lookups search this far back. */
export const CHAIN_STAGE_TRADE_DATE_LOOKBACK_DAYS = 12
const TEXT_MAX = 500
const DATE = /^\d{4}-\d{2}-\d{2}$/

const STATE = 'ops_chain_stage_state_v1'
const TRANSITIONS = 'ops_chain_stage_transitions_v1'

/**
 * A row entering running from another status starts a new run (retry): it takes the new values as
 * they are, so a retry never inherits the previous attempt's execution_name / run / ticket ids.
 * Any other change keeps an old value the new write does not name.
 */
const carry = (column: string) => `CASE WHEN excluded.status='running' AND ${STATE}.status<>'running'
        THEN excluded.${column} ELSE COALESCE(excluded.${column}, ${STATE}.${column}) END`

/** Statements, exported so the EXPLAIN QUERY PLAN test checks exactly what runs. */
export const CHAIN_STAGE_SQL = {
  read: `SELECT status, attempt, run_id, execution_name, summary, started_at, heartbeat_at, updated_at
    FROM ${STATE} WHERE business_date=? AND chain_id=? AND stage_id=?`,
  // Insert only into a chain that was pre-created (trading day); otherwise update with a
  // compare-and-set on the status/attempt read just before, plus the no-regression rule.
  upsert: `INSERT INTO ${STATE} (business_date, chain_id, stage_id, status, optional, expected_by, attempt,
      root_ticket_id, ticket_id, run_id, execution_name, summary, error, started_at, completed_at, heartbeat_at, updated_at)
    SELECT ?1, ?2, ?3, ?4, ?5, NULL, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, NULL, ?15
     WHERE EXISTS (SELECT 1 FROM ${STATE} WHERE business_date=?1 AND chain_id=?2 AND stage_id=?18)
    ON CONFLICT(business_date, chain_id, stage_id) DO UPDATE SET
      status=excluded.status,
      attempt=max(${STATE}.attempt, excluded.attempt),
      root_ticket_id=${carry('root_ticket_id')},
      ticket_id=${carry('ticket_id')},
      run_id=${carry('run_id')},
      execution_name=${carry('execution_name')},
      summary=${carry('summary')},
      error=excluded.error,
      started_at=CASE WHEN excluded.status='running' THEN excluded.started_at
        ELSE COALESCE(${STATE}.started_at, excluded.started_at) END,
      completed_at=excluded.completed_at,
      heartbeat_at=NULL,
      updated_at=excluded.updated_at
    WHERE ${STATE}.status=?16 AND ${STATE}.attempt=?17
      AND NOT (excluded.status='running' AND ${STATE}.status IN ('success','error','skipped','blocked')
        AND excluded.attempt<=${STATE}.attempt)
    RETURNING status`,
  transition: `INSERT OR IGNORE INTO ${TRANSITIONS} (business_date, chain_id, stage_id, transition_at, to_status,
      from_status, attempt, ticket_id, run_id, summary) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
  // Repeating stage, status unchanged: last result only, throttled in SQL like the heartbeat.
  refresh: `UPDATE ${STATE} SET summary=?4, error=COALESCE(?5, error), run_id=COALESCE(?6, run_id),
      ticket_id=COALESCE(?7, ticket_id), completed_at=?8, updated_at=?8
    WHERE business_date=?1 AND chain_id=?2 AND stage_id=?3 AND status=?9 AND updated_at<?10`,
  // Throttled in SQL too: rows_written is 0 unless the last beat (or start) is older than 5 minutes.
  heartbeat: `UPDATE ${STATE} SET heartbeat_at=?4
    WHERE business_date=?1 AND chain_id=?2 AND stage_id=?3 AND status='running' AND execution_name IS NULL
      AND COALESCE(heartbeat_at, started_at, '')<?5`,
  // A running row whose wait changed (parked on a dispatch → running, or a new wait_until): compare-and-set on
  // the summary read just before; the heartbeat restarts with the new phase.
  waitChange: `UPDATE ${STATE} SET summary=?4, heartbeat_at=NULL, updated_at=?5
    WHERE business_date=?1 AND chain_id=?2 AND stage_id=?3 AND status='running' AND COALESCE(summary, '')=?6`,
  executionName: `UPDATE ${STATE} SET execution_name=?4, updated_at=?5
    WHERE business_date=?1 AND chain_id=?2 AND stage_id=?3 AND status='running'
      AND COALESCE(execution_name, '')<>?4`,
  tradeDateChain: `SELECT business_date, expected_by FROM ${STATE}
    WHERE business_date>=? AND business_date<? AND chain_id=? AND stage_id=?
    ORDER BY business_date DESC LIMIT 1`,
  // Re-anchor one next-trading-day deadline of a chain whose T+1 moved (closure after pre-create).
  reanchor: `UPDATE ${STATE} SET expected_by=?4
    WHERE business_date=?1 AND chain_id=?2 AND stage_id=?3 AND COALESCE(expected_by, '')<>?4`,
  precreate: `INSERT OR IGNORE INTO ${STATE} (business_date, chain_id, stage_id, status, optional, expected_by, attempt, updated_at)
    VALUES (?, ?, ?, 'pending', ?, ?, 0, ?)`,
  // Retention, per chain: one oldest business date of that chain per creation (a PK range walk that
  // stops at the first row of the chain), so a long closure's catch-up never turns one day into a
  // burst of deletes; each creation adds one date of the chain and removes at most one.
  retainState: `DELETE FROM ${STATE} WHERE chain_id=?2 AND business_date=(SELECT business_date FROM ${STATE}
    WHERE business_date<?1 AND chain_id=?2 ORDER BY business_date LIMIT 1)`,
  retainTransitions: `DELETE FROM ${TRANSITIONS} WHERE chain_id=?2 AND business_date=(SELECT business_date FROM ${TRANSITIONS}
    WHERE business_date<?1 AND chain_id=?2 ORDER BY business_date LIMIT 1)`,
  // The business date's canonical pipeline run (the evening root closure resolves the same row).
  canonicalRun: `SELECT canonical_run_id FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution' LIMIT 1`,
} as const

/**
 * A historical_replay write is the chain's own result when it carries the date's canonical run: post-verify
 * runs after the next session opens, so its authority scope is historical_replay although it is the date's
 * run. A replay of any other run stays out of the chain. Never throws (false on a D1 error).
 */
export async function isCanonicalChainRun(db: D1Database | undefined, businessDate: string,
  runId: string | null | undefined): Promise<boolean> {
  const id = String(runId ?? '').trim()
  if (!db || !id || !DATE.test(businessDate)) return false
  try {
    const row = await db.prepare(CHAIN_STAGE_SQL.canonicalRun).bind(businessDate).first<{ canonical_run_id?: string | null }>()
    return String(row?.canonical_run_id ?? '').trim() === id
  } catch (error) {
    warn(`canonical run read failed (replay not recorded) date=${businessDate}`, error)
    return false
  }
}

/** A chain's creation anchor: its first catalog stage; its presence marks a created chain/period. */
const anchorStage = (chain: ChainDefinition) => chain.stages[0].stageId

export function chainStageWritesEnabled(env: { OPS_CHAIN_STAGE_STATE_WRITES?: string } | undefined): boolean {
  const flag = String(env?.OPS_CHAIN_STAGE_STATE_WRITES ?? '1').trim().toLowerCase()
  return !['0', 'false', 'off', 'no'].includes(flag)
}

/** Scheduler run status → chain stage status. waiting is stored as running (no waiting value in the 0027
 * CHECK); chainStageWaitSummary keeps the wait in the summary. */
export function chainStageStatusFromRun(status: string): ChainStageStatus | null {
  if (status === 'success' || status === 'error' || status === 'skipped' || status === 'blocked') return status
  if (status === 'running' || status === 'triggered' || status === 'waiting') return 'running'
  return null
}

/** The summary prefix of a stage that waits by design; the monitoring Worker reads it (judgment/stageWait.ts). */
export const CHAIN_STAGE_WAIT_PREFIX = 'status=waiting'
const WAIT_PREFIX = /^status=waiting(?: wait_until=\S+)?(?:\s+|$)/

/**
 * The summary a run is stored with: a run that waits by design (status waiting, or running / triggered with a
 * wait_until still ahead) gets `status=waiting [wait_until=<ISO Z>] ` in front of its own summary (which may
 * already start with status=waiting); any other run keeps its summary. A wait_until is kept even once it has
 * passed: the reader decides whether it is still ahead, so a stale wait cannot hold off stuck forever.
 */
export function chainStageWaitSummary(
  run: { status: string; summary?: string | null; wait_until?: string | null },
  nowMs = Date.now(),
): string | undefined {
  const own = run.summary ?? undefined
  const untilMs = run.wait_until ? Date.parse(run.wait_until) : Number.NaN
  const known = Number.isFinite(untilMs)
  const waiting = run.status === 'waiting' || ((run.status === 'running' || run.status === 'triggered') && known && untilMs > nowMs)
  if (!waiting) return own
  const rest = String(own ?? '').replace(WAIT_PREFIX, '').trim()
  return [CHAIN_STAGE_WAIT_PREFIX, ...(known ? [`wait_until=${new Date(untilMs).toISOString()}`] : []), ...(rest ? [rest] : [])].join(' ')
}

/** The wait a stored summary names: null when it does not wait, else its wait_until token ('' without one). */
function waitKey(summary: string | null | undefined): string | null {
  const match = /^status=waiting(?: wait_until=(\S+))?(?:\s|$)/.exec(String(summary ?? ''))
  return match ? match[1] ?? '' : null
}

type PriorRow = { status: ChainStageStatus; attempt: number; run_id: string | null }

/**
 * Pure transition rule (mirrors resolveMonotonicSchedulerEntry for the KV run log):
 * pending/running → anything; terminal → running only on a higher attempt; the same terminal status
 * only from a newer attempt or run (refresh); success is not
 * replaced by skipped/blocked, and by error only from a newer attempt or run; error is replaced by
 * success, otherwise only from a newer attempt or run; skipped/blocked → any terminal.
 */
export function chainStageTransitionAllowed(
  prev: PriorRow,
  next: { status: ChainStageStatus; attempt: number; runId?: string | null },
): boolean {
  if (next.status === 'pending') return false
  const newer = next.attempt > prev.attempt || Boolean(next.runId && prev.run_id && next.runId !== prev.run_id)
  // The same terminal status from a newer attempt/run refreshes attempt, error, run_id, completed_at.
  if (next.status === prev.status) return TERMINAL.has(next.status) && newer
  if (prev.status === 'pending' || prev.status === 'running') return true
  if (next.status === 'running') return next.attempt > prev.attempt
  if (prev.status === 'success') return next.status === 'error' && newer
  if (prev.status === 'error') return next.status === 'success' || newer
  return true
}

export interface ChainStageWrite {
  businessDate: string
  stageId: string
  status: ChainStageStatus
  chainId?: string
  attempt?: number
  rootTicketId?: string | null
  ticketId?: string | null
  runId?: string | null
  executionName?: string | null
  summary?: string | null
  error?: string | null
  nowMs?: number
  /** A historical_replay of the date's canonical run: it only fills in what the live run left open. */
  replay?: boolean
}

export type ChainStageWriteOutcome =
  | 'written' | 'unchanged' | 'heartbeat' | 'refreshed' | 'execution_name' | 'wait_changed' | 'rejected' | 'not_precreated'
  | 'conflict' | 'invalid'

const clip = (value: string | null | undefined): string | null => {
  const text = String(value ?? '').trim()
  return text ? text.slice(0, TEXT_MAX) : null
}

/** Compare-and-set attempts per write: two writers racing on one stage (progress callback vs run log). */
export const CHAIN_STAGE_CAS_ATTEMPTS = 3

/** Core write against OPS_DB. Throws on D1 errors; callers use recordChainStage (never throws). */
export async function writeChainStageState(db: D1Database, input: ChainStageWrite): Promise<ChainStageWriteOutcome> {
  const chainId = input.chainId ?? DAILY_READINESS_CHAIN_ID
  if (!DATE.test(input.businessDate) || !chainStage(chainId, input.stageId) || input.status === 'pending') return 'invalid'
  for (let round = 1; ; round++) {
    const outcome = await writeChainStageStateOnce(db, input)
    // A lost race re-reads the row and re-decides; the transition rule still applies to the winner's state.
    if (outcome !== 'conflict' || round >= CHAIN_STAGE_CAS_ATTEMPTS) return outcome
  }
}

async function writeChainStageStateOnce(db: D1Database, input: ChainStageWrite): Promise<ChainStageWriteOutcome> {
  const chain = chainDefinition(input.chainId ?? DAILY_READINESS_CHAIN_ID)!
  const entry = chainStage(chain.chainId, input.stageId)!
  const nowMs = input.nowMs ?? Date.now()
  const now = new Date(nowMs).toISOString()
  const attempt = Number.isSafeInteger(input.attempt) && input.attempt! > 0 ? input.attempt! : 0
  const key = [input.businessDate, chain.chainId, input.stageId] as const
  const prior = await db.prepare(CHAIN_STAGE_SQL.read).bind(...key).first<PriorRow & {
    execution_name: string | null; summary: string | null; started_at: string | null; heartbeat_at: string | null; updated_at: string }>()
  const upsert = (write: ChainStageWrite) => upsertChainStage(db, chain, key, entry, write, attempt, now, prior)
  // A replay never reopens a settled row nor replaces a success (an admin re-trigger of the same run carries a
  // higher attempt): KV keeps a same-run success the same way (schedulerRunLogger sameLogicalRun).
  if (input.replay && prior && TERMINAL.has(prior.status) && (input.status === 'running' || prior.status === 'success')) return 'unchanged'

  if (entry.repeat) {
    // Sources report only results; a running write would reopen a settled day (and arm stuck checks).
    if (input.status === 'running') return 'unchanged'
    const summary = clip(`last=${input.status}${input.summary ? ` ${input.summary}` : ''}`)
    if (!prior || REPEAT_SEVERITY[input.status] > REPEAT_SEVERITY[prior.status]) return upsert({ ...input, summary })
    // Not worse than the day so far: keep the status, record the last result at most every 5 minutes.
    const cutoff = new Date(nowMs - CHAIN_STAGE_HEARTBEAT_MIN_MS).toISOString()
    if (prior.updated_at >= cutoff) return 'unchanged'
    const result = await db.prepare(CHAIN_STAGE_SQL.refresh).bind(...key, summary,
      input.status === 'success' ? null : clip(input.error), clip(input.runId), clip(input.ticketId), now, prior.status, cutoff).run()
    return Number(result.meta?.changes ?? 0) > 0 ? 'refreshed' : 'unchanged'
  }

  if (prior && prior.status === input.status) {
    if (input.status !== 'running') {
      if (!chainStageTransitionAllowed(prior, { status: input.status, attempt, runId: input.runId })) return 'unchanged'
      return upsert(input)
    }
    // Still running, but parked on a dispatch (or released from one): the summary says which, so it is rewritten.
    const summary = clip(input.summary)
    if (input.summary !== undefined && waitKey(summary) !== waitKey(prior.summary)) {
      const result = await db.prepare(CHAIN_STAGE_SQL.waitChange).bind(...key, summary, now, prior.summary ?? '').run()
      return Number(result.meta?.changes ?? 0) > 0 ? 'wait_changed' : 'conflict'
    }
    const executionName = clip(input.executionName)
    if (executionName && executionName !== prior.execution_name) {
      const result = await db.prepare(CHAIN_STAGE_SQL.executionName).bind(...key, executionName, now).run()
      return Number(result.meta?.changes ?? 0) > 0 ? 'execution_name' : 'unchanged'
    }
    // Cloud Run stages: liveness comes from the Cloud Run execution, not a D1 heartbeat.
    if (prior.execution_name) return 'unchanged'
    const cutoff = new Date(nowMs - CHAIN_STAGE_HEARTBEAT_MIN_MS).toISOString()
    if ((prior.heartbeat_at ?? prior.started_at ?? '') >= cutoff) return 'unchanged'
    const result = await db.prepare(CHAIN_STAGE_SQL.heartbeat).bind(...key, now, cutoff).run()
    return Number(result.meta?.changes ?? 0) > 0 ? 'heartbeat' : 'unchanged'
  }
  if (prior && !chainStageTransitionAllowed(prior, { status: input.status, attempt, runId: input.runId })) return 'rejected'
  return upsert(input)
}

/**
 * Repeating stages: the day's status only moves to a worse result. skipped < success < blocked <
 * error, so a day that ran shows success, and one error (or block) stays until the day ends.
 */
const REPEAT_SEVERITY: Record<ChainStageStatus, number> = { pending: 0, running: 0, skipped: 1, success: 2, blocked: 3, error: 4 }

async function upsertChainStage(db: D1Database, chain: ChainDefinition, key: readonly [string, string, string],
  entry: ChainStageCatalogEntry, input: ChainStageWrite, attempt: number, now: string, prior: PriorRow | null,
): Promise<ChainStageWriteOutcome> {
  const terminal = TERMINAL.has(input.status)
  const changed = await db.prepare(CHAIN_STAGE_SQL.upsert).bind(
    ...key, input.status, entry.optional ? 1 : 0, attempt,
    clip(input.rootTicketId), clip(input.ticketId), clip(input.runId), clip(input.executionName),
    clip(input.summary), input.status === 'success' ? null : clip(input.error),
    // A repeating stage never runs; started_at keeps its first result of the day (COALESCE in SQL).
    input.status === 'running' || entry.repeat ? now : null, terminal ? now : null, now,
    prior?.status ?? '', prior?.attempt ?? 0, anchorStage(chain),
  ).first<{ status: string }>()
  if (!changed) return prior ? 'conflict' : 'not_precreated'
  await db.prepare(CHAIN_STAGE_SQL.transition).bind(
    ...key, now, input.status, prior?.status ?? null, attempt, clip(input.ticketId), clip(input.runId), clip(input.summary),
  ).run()
  return 'written'
}

function daysBefore(date: string, days: number): string {
  return new Date(Date.parse(`${date}T00:00:00Z`) - days * 86_400_000).toISOString().slice(0, 10)
}

/**
 * The row whose expected_by names chain X's next trading day: the first required stage anchored on
 * T+1 (pipeline). Optional stages have expected_by NULL, so their own rows cannot map a date.
 */
export const TRADE_DATE_ANCHOR_STAGE = DAILY_READINESS_STAGE_CATALOG
  .find(entry => entry.expectedBy?.anchor === 'next_trading_day')!.stageId

/** The existing trading calendar (schedulerPolicy), injected so the resolver stays testable. */
export interface TradeDateCalendar {
  isTradingDay(date: string): Promise<boolean>
  nextTradingDay(date: string): Promise<string | null>
}

/**
 * A stage that stamps the trade date T (pre-market stages) belongs to chain X, the last trading day
 * before T: T must be a trading day (calendar), and the latest chain before T has an anchor row
 * expecting its next trading day on T. When the anchor disagrees (T+1 unresolved at pre-create, or an unplanned closure such as a typhoon day after
 * X), the calendar decides: T must be a trading day and the next trading day after X. Without a
 * calendar the mismatch is refused, so a holiday-stamped run never lands on a chain.
 */
export async function resolveTradeDateChain(db: D1Database, tradeDate: string,
  chainId = DAILY_READINESS_CHAIN_ID, calendar?: TradeDateCalendar): Promise<{ businessDate: string; reanchor: boolean } | null> {
  if (!DATE.test(tradeDate)) return null
  const row = await db.prepare(CHAIN_STAGE_SQL.tradeDateChain)
    .bind(daysBefore(tradeDate, CHAIN_STAGE_TRADE_DATE_LOOKBACK_DAYS), tradeDate, chainId, TRADE_DATE_ANCHOR_STAGE)
    .first<{ business_date: string; expected_by: string | null }>()
  if (!row) return null
  // A run stamped with a closed day (holiday, or a typhoon closure after pre-create) never lands.
  if (calendar && !(await calendar.isTradingDay(tradeDate))) return null
  if (row.expected_by != null && twDateOfUtc(row.expected_by) === tradeDate) return { businessDate: row.business_date, reanchor: false }
  if (!calendar) return null
  return (await calendar.nextTradingDay(row.business_date)) === tradeDate
    ? { businessDate: row.business_date, reanchor: true } : null
}

/**
 * Chain X's T+1 turned out to be T (unresolved at pre-create, or the stored day closed afterwards):
 * rewrite its next-trading-day deadlines once, so overdue judgement uses the real T. ≤ 32 PK updates,
 * only on that rare event; afterwards the anchor matches and this never runs again for X.
 */
export async function reanchorNextTradingDeadlines(db: D1Database, businessDate: string, nextTradingDate: string,
  chainId = DAILY_READINESS_CHAIN_ID): Promise<number> {
  const statements = DAILY_READINESS_STAGE_CATALOG
    .filter(entry => entry.expectedBy?.anchor === 'next_trading_day')
    .map(entry => db.prepare(CHAIN_STAGE_SQL.reanchor).bind(businessDate, chainId, entry.stageId,
      stageExpectedByUtc(businessDate, entry, nextTradingDate)))
  const results = await db.batch(statements)
  return results.reduce((sum, r) => sum + Number(r.meta?.changes ?? 0), 0)
}

async function schedulerTradeDateCalendar(env: Bindings): Promise<TradeDateCalendar> {
  const { resolveTwTradingSession, nextTwTradingDate } = await import('./schedulerPolicy')
  return {
    isTradingDay: async date => (await resolveTwTradingSession(env.KV, date, env)).trading,
    nextTradingDay: date => nextTwTradingDate(env.KV, date),
  }
}

export interface ChainStageRecordInput extends ChainStageWrite {
  /** 'run_date': businessDate is the source's run_date (mapped to X for trade_date stages). */
  dateKind?: 'business_date' | 'run_date'
}

export type ChainStageRecordOutcome = ChainStageWriteOutcome | 'disabled' | 'no_env' | 'no_db' | 'not_cataloged' | 'failed'

function warn(message: string, error?: unknown) {
  const detail = error instanceof Error ? error.message : error == null ? '' : String(error)
  console.warn(`[opsChainStageState] ${message}${detail ? `: ${detail.slice(0, 300)}` : ''}`)
}

/** Safe entry point: resolves env (argument or request scope), flag, date mapping; never throws. */
export async function recordChainStage(input: ChainStageRecordInput, envArg?: Bindings): Promise<ChainStageRecordOutcome> {
  try {
    const env = envArg ?? opsRuntimeEnv()
    if (!env) return 'no_env'
    if (!chainStageWritesEnabled(env)) return 'disabled'
    const db = shadowDatabaseForDataDomain(env, 'ops')
    if (!db) return 'no_db'
    const chain = chainDefinition(input.chainId ?? DAILY_READINESS_CHAIN_ID)
    const entry = chain && chainStage(chain.chainId, input.stageId)
    if (!chain || !entry) return 'not_cataloged'
    // Weekly / monthly: the run's TW date → the period key (weekend runs, Monday re-runs included).
    let businessDate = chain.period === 'trading_day' ? input.businessDate : periodKeyFor(chain.chainId, input.businessDate) ?? input.businessDate
    if (input.dateKind === 'run_date' && entry.sourceDate === 'trade_date') {
      const resolved = await resolveTradeDateChain(db, businessDate, input.chainId, await schedulerTradeDateCalendar(env))
      if (!resolved) return 'not_precreated'
      if (resolved.reanchor) {
        const moved = await reanchorNextTradingDeadlines(db, resolved.businessDate, businessDate, input.chainId)
        warn(`chain ${resolved.businessDate}: next trading day is ${businessDate}; ${moved} deadlines re-anchored`)
      }
      businessDate = resolved.businessDate
    }
    const ticket = opsRuntimeTicket()
    const write = () => writeChainStageState(db, {
      ...input,
      businessDate,
      rootTicketId: input.rootTicketId ?? ticket?.rootTicketId ?? null,
      ticketId: input.ticketId ?? (ticket?.task === input.stageId ? ticket.ticketId : null),
      attempt: input.attempt ?? (ticket?.task === input.stageId ? ticket.attempt : undefined),
    })
    let outcome = await write()
    // The period's first write creates the whole chain (once per period), then lands.
    if (outcome === 'not_precreated' && chain.creation === 'first_write'
      && await createChainOnFirstWrite(env, db, chain, businessDate)) outcome = await write()
    if (outcome === 'written') {
      // L1: one structured line per state change; root_ticket_id joins Worker and Cloud Logging.
      console.log(JSON.stringify({ event: 'ops_chain_stage', chain_id: input.chainId ?? DAILY_READINESS_CHAIN_ID,
        business_date: businessDate, stage_id: input.stageId, status: input.status,
        root_ticket_id: input.rootTicketId ?? ticket?.rootTicketId ?? null, execution_name: input.executionName ?? null }))
    }
    return outcome
  } catch (error) {
    warn(`write failed (ignored) stage=${input.stageId} date=${input.businessDate}`, error)
    return 'failed'
  }
}

function attemptFromId(attemptId: unknown): number | undefined {
  const match = /:attempt:(\d+)$/.exec(String(attemptId ?? ''))
  return match ? Number(match[1]) : undefined
}

export interface SchedulerRunForChain {
  status: string
  summary?: string
  error?: string
  run_id?: string
  attempt_id?: string
  run_date?: string
  run_scope?: string
  timestamp?: string
  duration_ms?: number
  /** A running run parked on a scheduled dispatch (schedulerStatus resolveSchedulerLogStatus reads it the same way). */
  wait_until?: string
}

/**
 * Hook for logSchedulerRunResult: records a cataloged task's state, and for `pipeline` the two
 * children derived exactly as schedulerStatus.ts derives them. Never throws.
 */
export async function recordSchedulerRunChainStage(task: string, entry: SchedulerRunForChain, env?: Bindings): Promise<void> {
  try {
    if (!entry.run_date) return
    const status = chainStageStatusFromRun(entry.status)
    // A task in several chains (none today) is recorded in each.
    const chains = status ? chainsOfStage(task).filter((chainId) => chainStage(chainId, task)!.sources.includes('scheduler_run_log')) : []
    if (!chains.length && task !== 'pipeline') return
    // Cheap checks first: only a cataloged result with writes on costs the canonical read.
    const scoped = env ?? opsRuntimeEnv()
    const replay = entry.run_scope === 'historical_replay'
    const opsDb = scoped ? shadowDatabaseForDataDomain(scoped, 'ops') : null
    if (replay && (!chainStageWritesEnabled(scoped) || !await isCanonicalChainRun(opsDb ?? undefined, entry.run_date, entry.run_id))) return
    for (const chainId of chains) {
      await recordChainStage({ chainId, stageId: task, businessDate: entry.run_date, dateKind: 'run_date', status: status!,
        attempt: attemptFromId(entry.attempt_id), runId: entry.run_id, summary: chainStageWaitSummary(entry), error: entry.error,
        replay }, env)
    }
    if (task === 'pipeline') await recordPipelineChildren(entry, env, replay)
  } catch (error) {
    warn(`scheduler run hook failed (ignored) task=${task}`, error)
  }
}

async function recordPipelineChildren(entry: SchedulerRunForChain, env?: Bindings, replay = false): Promise<void> {
  const { inferPipelineChildLog } = await import('./schedulerStatus')
  const parent = { task: 'pipeline', status: entry.status, summary: entry.summary ?? '', duration_ms: entry.duration_ms ?? 0,
    timestamp: entry.timestamp ?? '', run_id: entry.run_id, run_date: entry.run_date } as SchedulerRunLogEntry
  for (const child of ['ml-predict', 'recommendation'] as const) {
    let derived: { status: string; summary?: string } | undefined = inferPipelineChildLog([parent], child)
    // The authenticated L3 handoff (schedulerPipelinePhase.sealedPremarketDisplay): L3 is done.
    if (!derived && child === 'ml-predict' && entry.status === 'triggered'
      && /\bl3_sealed=true\b/.test(entry.summary ?? '')) derived = { status: 'success', summary: 'derived from pipeline: L3 sealed' }
    const status = derived ? chainStageStatusFromRun(derived.status) : null
    if (!status) continue
    await recordChainStage({ stageId: child, businessDate: entry.run_date!, status, runId: entry.run_id,
      summary: chainStageWaitSummary(derived!), replay }, env)
  }
}

export interface PrecreateResult { inserted: number; deletedState: number; deletedTransitions: number }

/**
 * Create every catalog row of a chain as pending for business date X (idempotent), then trim that
 * chain's retention. `noDeadline` stages get expected_by NULL (a PAUSED scheduler job never runs).
 */
export async function precreateChainRows(db: D1Database, input: {
  chainId: string; businessDate: string; nextTradingDate?: string | null; nowMs?: number
  noDeadline?: (stageId: string) => boolean
}): Promise<PrecreateResult> {
  const chain = chainDefinition(input.chainId)
  if (!chain) throw new Error('chain_precreate_chain_unknown')
  if (!DATE.test(input.businessDate)) throw new Error('chain_precreate_date_invalid')
  const now = new Date(input.nowMs ?? Date.now()).toISOString()
  const statements = chain.stages.map(entry => db.prepare(CHAIN_STAGE_SQL.precreate).bind(
    input.businessDate, chain.chainId, entry.stageId, entry.optional ? 1 : 0,
    input.noDeadline?.(entry.stageId) ? null : stageExpectedByUtc(input.businessDate, entry, input.nextTradingDate), now))
  const results = await db.batch(statements)
  const inserted = results.reduce((sum, r) => sum + Number(r.meta?.changes ?? 0), 0)
  const cutoff = daysBefore(input.businessDate, chain.retentionDays)
  const [state, transitions] = await db.batch([
    db.prepare(CHAIN_STAGE_SQL.retainState).bind(cutoff, chain.chainId),
    db.prepare(CHAIN_STAGE_SQL.retainTransitions).bind(cutoff, chain.chainId),
  ])
  return { inserted, deletedState: Number(state.meta?.changes ?? 0), deletedTransitions: Number(transitions.meta?.changes ?? 0) }
}

/** Pre-create every daily_readiness row as pending for business date X, then trim retention. */
export async function precreateDailyReadinessChain(db: D1Database, input: {
  businessDate: string; nextTradingDate: string | null; nowMs?: number
}): Promise<PrecreateResult> {
  return precreateChainRows(db, { ...input, chainId: DAILY_READINESS_CHAIN_ID })
}

/**
 * First write of a 'first_write' chain's period: a trading-day chain only on a TW trading day (the
 * same resolveTwTradingSession owner, so a holiday's policy skips create nothing); weekly / monthly
 * always (their period key comes from periodKeyFor). Stages the scheduler manifest keeps PAUSED get
 * no deadline, the cadenceReadiness rule. Returns whether the rows now exist.
 */
async function createChainOnFirstWrite(env: Bindings, db: D1Database, chain: ChainDefinition, businessDate: string): Promise<boolean> {
  if (chain.period === 'trading_day') {
    const { resolveTwTradingSession } = await import('./schedulerPolicy')
    if (!(await resolveTwTradingSession(env.KV, businessDate, env)).trading) return false
  }
  const { schedulerJobAccounting } = await import('./schedulerManifestGovernance')
  const result = await precreateChainRows(db, { chainId: chain.chainId, businessDate,
    noDeadline: stageId => schedulerJobAccounting(stageId).desiredState === 'PAUSED' })
  console.log(JSON.stringify({ event: 'ops_chain_created', chain_id: chain.chainId, business_date: businessDate,
    inserted: result.inserted, retention_deleted: result.deletedState + result.deletedTransitions }))
  return true
}

/**
 * market-close-refresh step: trading days only (the existing resolveTwTradingSession owner), next
 * trading day via the existing nextTwTradingDate. Never throws; returns a short receipt.
 */
export async function precreateDailyReadinessChainForDate(env: Bindings, businessDate: string): Promise<string> {
  try {
    if (!chainStageWritesEnabled(env)) return 'chain_state=disabled'
    const opsDb = shadowDatabaseForDataDomain(env, 'ops')
    if (!opsDb) return 'chain_state=no_db'
    const { resolveTwTradingSession, nextTwTradingDate } = await import('./schedulerPolicy')
    const session = await resolveTwTradingSession(env.KV, businessDate, env)
    if (!session.trading) return `chain_state=skipped_non_trading:${session.reason}`
    let next: string | null = null
    try { next = await nextTwTradingDate(env.KV, businessDate) } catch (error) {
      warn(`next trading day unresolved after ${businessDate}; T+1 deadlines left NULL`, error)
    }
    const result = await precreateDailyReadinessChain(opsDb, { businessDate, nextTradingDate: next })
    return `chain_state=precreated:${result.inserted} retention_deleted=${result.deletedState}+${result.deletedTransitions}`
  } catch (error) {
    warn(`pre-create failed (ignored) date=${businessDate}`, error)
    return 'chain_state=failed'
  }
}

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1): Named PostgreSQL-native SQL constants.
 * Phase 1 ONLY — NOT wired into live execution flow; D1 SQL (`CHAIN_STAGE_SQL`) above remains byte-for-byte unchanged.
 */
export const CHAIN_STAGE_PG_SQL = {
  read: {
    statementKey: 'ops:read:d7172fd95584d8ac',
    pgSql: `SELECT status, attempt, run_id, execution_name, summary, started_at, heartbeat_at, updated_at
  FROM ops.ops_chain_stage_state_v1
 WHERE business_date = $1 AND chain_id = $2 AND stage_id = $3`,
  },
  upsert: {
    statementKey: 'ops:write:752393ace7ee9f5a',
    pgSql: `INSERT INTO ops.ops_chain_stage_state_v1 (
  business_date, chain_id, stage_id, status, optional, expected_by, attempt,
  root_ticket_id, ticket_id, run_id, execution_name, summary, error,
  started_at, completed_at, heartbeat_at, updated_at
)
SELECT $1::text, $2::text, $3::text, $4::text, $5::integer, NULL::text, $6::integer,
       $7::text, $8::text, $9::text, $10::text, $11::text, $12::text,
       $13::text, $14::text, NULL::text, $15::text
 WHERE EXISTS (
   SELECT 1
     FROM ops.ops_chain_stage_state_v1
    WHERE business_date = $1 AND chain_id = $2 AND stage_id = $18
 )
ON CONFLICT (business_date, chain_id, stage_id) DO UPDATE SET
  status = EXCLUDED.status,
  attempt = GREATEST(ops_chain_stage_state_v1.attempt, EXCLUDED.attempt),
  root_ticket_id = CASE WHEN EXCLUDED.status = 'running' AND ops_chain_stage_state_v1.status <> 'running'
    THEN EXCLUDED.root_ticket_id ELSE COALESCE(EXCLUDED.root_ticket_id, ops_chain_stage_state_v1.root_ticket_id) END,
  ticket_id = CASE WHEN EXCLUDED.status = 'running' AND ops_chain_stage_state_v1.status <> 'running'
    THEN EXCLUDED.ticket_id ELSE COALESCE(EXCLUDED.ticket_id, ops_chain_stage_state_v1.ticket_id) END,
  run_id = CASE WHEN EXCLUDED.status = 'running' AND ops_chain_stage_state_v1.status <> 'running'
    THEN EXCLUDED.run_id ELSE COALESCE(EXCLUDED.run_id, ops_chain_stage_state_v1.run_id) END,
  execution_name = CASE WHEN EXCLUDED.status = 'running' AND ops_chain_stage_state_v1.status <> 'running'
    THEN EXCLUDED.execution_name ELSE COALESCE(EXCLUDED.execution_name, ops_chain_stage_state_v1.execution_name) END,
  summary = CASE WHEN EXCLUDED.status = 'running' AND ops_chain_stage_state_v1.status <> 'running'
    THEN EXCLUDED.summary ELSE COALESCE(EXCLUDED.summary, ops_chain_stage_state_v1.summary) END,
  error = EXCLUDED.error,
  started_at = CASE WHEN EXCLUDED.status = 'running' THEN EXCLUDED.started_at
    ELSE COALESCE(ops_chain_stage_state_v1.started_at, EXCLUDED.started_at) END,
  completed_at = EXCLUDED.completed_at,
  heartbeat_at = NULL,
  updated_at = EXCLUDED.updated_at
WHERE ops_chain_stage_state_v1.status = $16
  AND ops_chain_stage_state_v1.attempt = $17
  AND NOT (
    EXCLUDED.status = 'running'
    AND ops_chain_stage_state_v1.status IN ('success', 'error', 'skipped', 'blocked')
    AND EXCLUDED.attempt <= ops_chain_stage_state_v1.attempt
  )
RETURNING status`,
  },
  transition: {
    statementKey: 'ops:write:54e2b1abb8e71944',
    pgSql: `INSERT INTO ops.ops_chain_stage_transitions_v1 (
  business_date, chain_id, stage_id, transition_at, to_status,
  from_status, attempt, ticket_id, run_id, summary
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT DO NOTHING`,
  },
  refresh: {
    statementKey: 'ops:write:a436672e00e21672',
    pgSql: `UPDATE ops.ops_chain_stage_state_v1
   SET summary = $4,
       error = COALESCE($5::text, error),
       run_id = COALESCE($6::text, run_id),
       ticket_id = COALESCE($7::text, ticket_id),
       completed_at = $8,
       updated_at = $8
 WHERE business_date = $1
   AND chain_id = $2
   AND stage_id = $3
   AND status = $9
   AND updated_at < $10`,
  },
  heartbeat: {
    statementKey: 'ops:write:efac4c8870debec9',
    pgSql: `UPDATE ops.ops_chain_stage_state_v1
   SET heartbeat_at = $4
 WHERE business_date = $1
   AND chain_id = $2
   AND stage_id = $3
   AND status = 'running'
   AND execution_name IS NULL
   AND COALESCE(heartbeat_at, started_at, '') < $5`,
  },
  waitChange: {
    statementKey: 'ops:write:b2ec0d03455882bd',
    pgSql: `UPDATE ops.ops_chain_stage_state_v1
   SET summary = $4, heartbeat_at = NULL, updated_at = $5
 WHERE business_date = $1
   AND chain_id = $2
   AND stage_id = $3
   AND status = 'running'
   AND COALESCE(summary, '') = $6`,
  },
  executionName: {
    statementKey: 'ops:write:6a420b7622941d2e',
    pgSql: `UPDATE ops.ops_chain_stage_state_v1
   SET execution_name = $4, updated_at = $5
 WHERE business_date = $1
   AND chain_id = $2
   AND stage_id = $3
   AND status = 'running'
   AND COALESCE(execution_name, '') <> $4`,
  },
  tradeDateChain: {
    statementKey: 'ops:read:21310880b0d6eeb6',
    pgSql: `SELECT business_date, expected_by
  FROM ops.ops_chain_stage_state_v1
 WHERE business_date >= $1
   AND business_date < $2
   AND chain_id = $3
   AND stage_id = $4
 ORDER BY business_date DESC NULLS LAST
 LIMIT 1`,
  },
  reanchor: {
    statementKey: 'ops:write:1860c43475f5840f',
    pgSql: `UPDATE ops.ops_chain_stage_state_v1
   SET expected_by = $4
 WHERE business_date = $1
   AND chain_id = $2
   AND stage_id = $3
   AND COALESCE(expected_by, '') <> $4`,
  },
  precreate: {
    statementKey: 'ops:write:9f68565c73d9a694',
    pgSql: `INSERT INTO ops.ops_chain_stage_state_v1 (
  business_date, chain_id, stage_id, status, optional, expected_by, attempt, updated_at
) VALUES ($1, $2, $3, 'pending', $4, $5, 0, $6)
ON CONFLICT DO NOTHING`,
  },
  retainState: {
    statementKey: 'ops:write:c3ddf941cc1b0238',
    pgSql: `DELETE FROM ops.ops_chain_stage_state_v1
 WHERE chain_id = $2
   AND business_date = (
     SELECT business_date
       FROM ops.ops_chain_stage_state_v1
      WHERE business_date < $1 AND chain_id = $2
      ORDER BY business_date ASC NULLS FIRST
      LIMIT 1
   )`,
  },
  retainTransitions: {
    statementKey: 'ops:write:641c1f23ce4a6245',
    pgSql: `DELETE FROM ops.ops_chain_stage_transitions_v1
 WHERE chain_id = $2
   AND business_date = (
     SELECT business_date
       FROM ops.ops_chain_stage_transitions_v1
      WHERE business_date < $1 AND chain_id = $2
      ORDER BY business_date ASC NULLS FIRST
      LIMIT 1
   )`,
  },
  canonicalRun: {
    statementKey: 'ops:read:d5e4cfb5aebbbb3a',
    pgSql: `SELECT canonical_run_id
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'pipeline_execution'
 LIMIT 1`,
  },
} as const
