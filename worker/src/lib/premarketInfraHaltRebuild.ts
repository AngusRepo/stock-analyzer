import type { Bindings } from '../types'
import { controllerJson } from './controllerClient'
import { databaseForDataDomain, databaseForTable } from './dataDomainRegistry'
import {
  assertL4PlanPayloadWithinMaxBytes,
  L4_PLAN_PAYLOAD_MAX_BYTES,
  planIdFromWatchPoints,
  utf8ByteLength,
  validateL4PortfolioPlan,
  warnIfL4PlanPayloadExceedsThreshold,
  type L4PortfolioPlan,
} from './l4PortfolioPlan'
import { isMaintenanceLeaseBusy, runWithMaintenanceLease } from './maintenanceLease'
import { verifyDailyReview, type DailyPlanReview, type RiskRestriction } from './paperDailyPlan'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'
import { paperExecutionNow } from './paperExecutionScope'
import { checkCircuitBreakersForDomains, setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { premarketPublicationCutoff } from './premarketPublicationWindow'
import { getTradingConfig } from './tradingConfig'

export const PREMARKET_INFRA_REBUILD_AUDIT_CRON = 'premarket_infra_halt_rebuild'

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants (not wired into live flow;
// includes this file's single ops.system_logs audit write per multi-domain single-pass rule).
//
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4, PR #903 CR r1 F1):
// Under PG READ COMMITTED, multi-statement CAS checks across tables can interleave with
// concurrent buy/exit/order writers and split l4_portfolio_head_v1 vs paper_daily_plan_heads_v1.
// Every PG transaction in the following 4 writer families MUST execute
// `PAPER_ACCOUNT_MUTATION_LOCK_TIMEOUT_PG_SQL` and `PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL`
// as standalone first statements BEFORE any CAS UPDATE/INSERT/DELETE (NEVER folded into UPDATE):
//   1. Plan swap & rollback writers (`premarketInfraHaltRebuild.ts`, `paperDailyPlan.ts`)
//   2. Buy intent registration & recovery (`paperOrderIntent.ts` — wired in next batch)
//   3. Exit intent reservation & updates (`paper_exit_intents` writers — next batch)
//   4. Direct `paper_orders` & P5 recovery writers (`p5Recovery.ts`, `paperEntryTasks.ts`, `paperExitTasks.ts`)
// Lock timeout is capped at 5s (timeout = write failure; trading path halts new buys & retries next cycle).
// Multi-domain lock acquisition order: ops -> paper -> learning, ascending key within each domain.
export const PAPER_ACCOUNT_MUTATION_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PAPER_REBUILD_INSERT_PLAN_PG_SQL = `INSERT INTO paper.l4_portfolio_plans_v1
  (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
  VALUES ($1, $2, $3, $4, 0, $5, $6)
  ON CONFLICT (plan_id) DO NOTHING`

export const PAPER_REBUILD_CAS_SWAP_L4_HEAD_PG_SQL = `UPDATE paper.l4_portfolio_head_v1
  SET plan_id = $1
  WHERE account_id = 1 AND plan_id = $2
    AND EXISTS (SELECT 1 FROM paper.l4_portfolio_plans_v1 WHERE plan_id = $3 AND payload_json = $4 AND allocation_snapshot_id = $5)
    AND EXISTS (
      SELECT 1 FROM paper.paper_daily_plan_heads_v1
      WHERE account_id = 1 AND trade_date = $6 AND checksum = $7 AND plan_id = $8
    )
    AND NOT EXISTS (SELECT 1 FROM paper.paper_order_intents WHERE account_id = 1 AND status = 'running')
    AND NOT EXISTS (SELECT 1 FROM paper.paper_exit_intents WHERE account_id = 1 AND state = 'SUBMITTING')
    AND (SELECT COALESCE(MAX(id), 0) FROM paper.paper_orders WHERE account_id = 1) = $9
    AND (SELECT cash FROM paper.paper_accounts WHERE id = 1) = $10
    AND (SELECT COUNT(*) FROM paper.paper_positions WHERE account_id = 1 AND shares > 0) = sv_compat.json_array_length($11)
    AND NOT EXISTS (
      SELECT 1 FROM jsonb_array_elements($12::jsonb) AS j(value)
      LEFT JOIN paper.paper_positions p ON p.account_id = 1 AND p.symbol = (j.value ->> 'symbol')
      WHERE p.shares IS NULL OR p.shares <> CAST(j.value ->> 'shares' AS BIGINT)
    )
    AND (SELECT COALESCE(SUM(amount), 0) FROM paper.paper_settlements WHERE account_id = 1 AND settled = 0 AND side = 'buy') = $13
    AND (SELECT COALESCE(SUM(amount), 0) FROM paper.paper_settlements WHERE account_id = 1 AND settled = 0 AND side = 'sell') = $14`

export const PAPER_REBUILD_DEACTIVATE_OLD_PLAN_PG_SQL = `UPDATE paper.l4_portfolio_plans_v1
  SET activated = 0
  WHERE plan_id = $1 AND EXISTS (SELECT 1 FROM paper.l4_portfolio_head_v1 WHERE account_id = 1 AND plan_id = $2)`

export const PAPER_REBUILD_ACTIVATE_NEW_PLAN_PG_SQL = `UPDATE paper.l4_portfolio_plans_v1
  SET activated = 1
  WHERE plan_id = $1 AND EXISTS (SELECT 1 FROM paper.l4_portfolio_head_v1 WHERE account_id = 1 AND plan_id = $2)`

export const PAPER_REBUILD_INSERT_REVIEW_PG_SQL = `INSERT INTO paper.paper_daily_plan_reviews_v1
  (account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json)
  SELECT $1, $2, $3, $4, $5, $6, $7
  WHERE EXISTS (SELECT 1 FROM paper.l4_portfolio_head_v1 WHERE account_id = 1 AND plan_id = $8)
    AND EXISTS (
      SELECT 1 FROM paper.paper_daily_plan_heads_v1
      WHERE account_id = $9 AND trade_date = $10 AND checksum = $11 AND plan_id = $12
    )
    AND NOT EXISTS (SELECT 1 FROM paper.paper_order_intents WHERE account_id = $13 AND status = 'running')
  ON CONFLICT (account_id, trade_date, checksum) DO NOTHING`

export const PAPER_REBUILD_CAS_SWAP_DAILY_HEAD_PG_SQL = `UPDATE paper.paper_daily_plan_heads_v1
  SET checksum = $1, plan_id = $2
  WHERE account_id = $3 AND trade_date = $4 AND checksum = $5 AND plan_id = $6
    AND EXISTS (SELECT 1 FROM paper.l4_portfolio_head_v1 WHERE account_id = 1 AND plan_id = $7)
    AND EXISTS (
      SELECT 1 FROM paper.paper_daily_plan_reviews_v1
      WHERE account_id = $8 AND trade_date = $9 AND checksum = $10 AND plan_id = $11 AND payload_json = $12
    )
    AND NOT EXISTS (SELECT 1 FROM paper.paper_order_intents WHERE account_id = $13 AND status = 'running')`

export const PAPER_REBUILD_COMPLETE_OUTBOX_PG_SQL = `UPDATE paper.l4_replan_outbox_v1
  SET status = 'completed', result_plan_id = $1
  WHERE request_id = $2 AND status = 'pending'
    AND EXISTS (
      SELECT 1 FROM paper.paper_daily_plan_heads_v1
      WHERE account_id = 1 AND trade_date = $3 AND checksum = $4 AND plan_id = $5
    )`

export const PAPER_REBUILD_READ_L4_HEAD_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = 1'

export const PAPER_REBUILD_READ_PLAN_ACTIVATED_PG_SQL =
  'SELECT activated FROM paper.l4_portfolio_plans_v1 WHERE plan_id = $1'

export const PAPER_REBUILD_READ_DAILY_HEAD_BY_ACCOUNT_PG_SQL =
  'SELECT checksum, plan_id FROM paper.paper_daily_plan_heads_v1 WHERE account_id = $1 AND trade_date = $2'

export const PAPER_REBUILD_READ_REVIEW_PAYLOAD_PG_SQL =
  'SELECT payload_json FROM paper.paper_daily_plan_reviews_v1 WHERE account_id = $1 AND trade_date = $2 AND checksum = $3'

export const PAPER_REBUILD_ROLLBACK_DAILY_HEAD_CAS_PG_SQL = `UPDATE paper.paper_daily_plan_heads_v1
  SET checksum = $1, plan_id = $2
  WHERE account_id = 1 AND trade_date = $3 AND checksum = $4 AND plan_id = $5
    AND EXISTS (SELECT 1 FROM paper.l4_portfolio_head_v1 WHERE account_id = 1 AND plan_id = $6)`

export const PAPER_REBUILD_ROLLBACK_L4_HEAD_PG_SQL = `UPDATE paper.l4_portfolio_head_v1
  SET plan_id = $1
  WHERE account_id = 1 AND plan_id = $2
    AND EXISTS (SELECT 1 FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = $3 AND checksum = $4 AND plan_id = $5)`

export const PAPER_REBUILD_ROLLBACK_REACTIVATE_OLD_PLAN_PG_SQL = `UPDATE paper.l4_portfolio_plans_v1
  SET activated = 1
  WHERE plan_id = $1
    AND EXISTS (SELECT 1 FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = $2 AND checksum = $3 AND plan_id = $4)`

export const PAPER_REBUILD_ROLLBACK_DEACTIVATE_NEW_PLAN_PG_SQL = `UPDATE paper.l4_portfolio_plans_v1
  SET activated = 0
  WHERE plan_id = $1
    AND EXISTS (SELECT 1 FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = $2 AND checksum = $3 AND plan_id = $4)`

export const PAPER_REBUILD_ROLLBACK_DELETE_NEW_REVIEW_PG_SQL = `DELETE FROM paper.paper_daily_plan_reviews_v1
  WHERE account_id = 1 AND trade_date = $1 AND checksum = $2 AND plan_id = $3
    AND EXISTS (SELECT 1 FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = $4 AND checksum = $5 AND plan_id = $6)`

export const PAPER_REBUILD_ROLLBACK_REOPEN_OUTBOX_PG_SQL = `UPDATE paper.l4_replan_outbox_v1
  SET status = 'pending', result_plan_id = NULL
  WHERE request_id = $1 AND status = 'completed' AND result_plan_id = $2
    AND EXISTS (SELECT 1 FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = $3 AND checksum = $4 AND plan_id = $5)`

export const PAPER_REBUILD_ROLLBACK_SUPERSEDE_PENDING_GATED_PG_SQL = `UPDATE paper.pending_buy_runs
  SET status = 'superseded', updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE trade_date = $1 AND id > $2
    AND EXISTS (SELECT 1 FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = $3 AND checksum = $4 AND plan_id = $5)`

export const PAPER_REBUILD_ROLLBACK_HALT_OLD_PENDING_GATED_PG_SQL = `UPDATE paper.pending_buy_runs
  SET status = 'halted', updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE id = $1
    AND EXISTS (SELECT 1 FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = $2 AND checksum = $3 AND plan_id = $4)`

export const PAPER_REBUILD_READ_DAILY_HEAD_ACCOUNT1_PG_SQL =
  'SELECT checksum, plan_id FROM paper.paper_daily_plan_heads_v1 WHERE account_id = 1 AND trade_date = $1'

export const PAPER_REBUILD_ROLLBACK_SUPERSEDE_PENDING_UNGATED_PG_SQL =
  "UPDATE paper.pending_buy_runs SET status = 'superseded', " +
  "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') " +
  'WHERE trade_date = $1 AND id > $2'

export const PAPER_REBUILD_ROLLBACK_HALT_OLD_PENDING_UNGATED_PG_SQL =
  "UPDATE paper.pending_buy_runs SET status = 'halted', " +
  "updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') " +
  'WHERE id = $1'

export const OPS_REBUILD_INSERT_AUDIT_LOG_PG_SQL = `INSERT INTO ops.system_logs
  (level, cron_name, message, meta, created_at)
  VALUES ($1, $2, $3, $4, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))`

export const PAPER_REBUILD_COUNT_RUNNING_BUY_INTENTS_PG_SQL =
  "SELECT COUNT(*) AS n FROM paper.paper_order_intents WHERE account_id = 1 AND status = 'running'"

export const PAPER_REBUILD_COUNT_SUBMITTING_EXIT_INTENTS_PG_SQL =
  "SELECT COUNT(*) AS n FROM paper.paper_exit_intents WHERE account_id = 1 AND state = 'SUBMITTING'"

export const PAPER_REBUILD_LATEST_PENDING_RUN_PG_SQL = `SELECT id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message
  FROM paper.pending_buy_runs
  WHERE trade_date = $1 AND status <> 'superseded'
  ORDER BY id DESC LIMIT 1`

export const PAPER_REBUILD_DAILY_HEAD_WITH_REVIEW_PG_SQL = `SELECT h.checksum, h.plan_id, r.payload_json
  FROM paper.paper_daily_plan_heads_v1 h
  JOIN paper.paper_daily_plan_reviews_v1 r
    ON r.account_id = h.account_id AND r.trade_date = h.trade_date AND r.checksum = h.checksum
  WHERE h.account_id = 1 AND h.trade_date = $1`

export const PAPER_REBUILD_ACTIVE_PLAN_HEAD_PG_SQL = `SELECT p.plan_id, p.activated, p.payload_json, p.allocation_snapshot_id
  FROM paper.l4_portfolio_head_v1 h
  JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = h.plan_id
  WHERE h.account_id = 1`

export const PAPER_REBUILD_PENDING_NON_DEBATE_OUTBOX_PG_SQL = `SELECT request_id, request_json
  FROM paper.l4_replan_outbox_v1
  WHERE source_plan_id = $1 AND status = 'pending'
    AND substr(sv_compat.json_extract(request_json, '$.reason'), 1, 7) <> 'debate_'
  ORDER BY request_id ASC`

export type PremarketRebuildFailureOutcome =
  | 'rejected'
  | 'rolled_back'
  | 'rollback_skipped'
  | 'commit_ambiguous'

export interface PremarketRebuildObservedHeads {
  l4_plan_id: string | null
  daily_plan_id: string | null
  daily_checksum: string | null
}

export class PremarketRebuildError extends Error {
  readonly status: number
  readonly code: string
  outcome?: PremarketRebuildFailureOutcome
  observed?: PremarketRebuildObservedHeads
  constructor(
    status: number,
    code: string,
    detail?: string,
    options?: {
      cause?: unknown
      outcome?: PremarketRebuildFailureOutcome
      observed?: PremarketRebuildObservedHeads
    },
  ) {
    super(detail ? `${code}:${detail}` : code, options?.cause !== undefined ? { cause: options.cause } : undefined)
    this.name = 'PremarketRebuildError'
    this.status = status
    this.code = code
    if (options?.outcome !== undefined) this.outcome = options.outcome
    if (options?.observed !== undefined) this.observed = options.observed
  }
}

export function premarketRebuildErrorPayload(error: PremarketRebuildError): {
  error: string
  detail: string
  outcome?: PremarketRebuildFailureOutcome
  observed?: PremarketRebuildObservedHeads
} {
  return {
    error: error.code,
    detail: error.message,
    ...(error.outcome ? { outcome: error.outcome } : {}),
    ...(error.observed ? { observed: error.observed } : {}),
  }
}

export interface PremarketInfraRebuildRequest {
  /** Self-reported operator identifier (body caller/triggered_by or X-Admin-Actor) under shared service-token auth. */
  caller: string
  reason: string
  tradeDate?: string
}

export interface ControllerRecomputeEnvelope {
  status: string
  plan?: unknown
  canonical_payload?: string
  allocation_snapshot_id?: string
  request_id?: string
}

export interface PremarketInfraRebuildAuditRecord {
  event: 'premarket_infra_halt_rebuild'
  status: 'rebuilt' | 'rolled_back' | 'rollback_skipped' | 'commit_ambiguous' | 'rejected'
  trade_date: string
  signal_date: string | null
  /** Self-reported under shared service-token auth. */
  caller: string
  caller_self_reported: true
  reason: string
  halt_reason: string | null
  old_plan_id: string | null
  new_plan_id: string | null
  old_review_checksum: string | null
  new_review_checksum: string | null
  old_revision: number | null
  new_revision: number | null
  old_pending_run_id: number | null
  new_pending_run_id: number | null
  pending_status: string | null
  pending_symbols: string[]
  observed_l4_plan_id?: string | null
  observed_daily_plan_id?: string | null
  observed_daily_checksum?: string | null
  completed_at: string
  error_code?: string
  error?: string
  rollback_error?: string
}

export interface PremarketInfraRebuildResult {
  status: 'rebuilt'
  trade_date: string
  signal_date: string
  old_plan_id: string
  new_plan_id: string
  old_review_checksum: string
  new_review_checksum: string
  old_revision: number
  new_revision: number
  old_pending_run_id: number
  new_pending_run_id: number | null
  pending_status: string
  pending_symbols: string[]
  audit_pending: boolean
  audit: PremarketInfraRebuildAuditRecord
}

export interface DualHeadSwapInput {
  paperDb: D1Database
  newPlan: L4PortfolioPlan
  newPlanPayload: string
  allocationSnapshotId: string
  oldPlan: L4PortfolioPlan
  oldReview: DailyPlanReview
  newReview: DailyPlanReview
  outboxRequestIds: string[]
}

export interface PremarketInfraRebuildDeps {
  nowMs?: () => number
  checkRisk?: typeof checkCircuitBreakersForDomains
  recomputePlan?: (env: Bindings, input: { planId: string; signalDate: string }) => Promise<ControllerRecomputeEnvelope>
  setupPendingBuys?: (env: Bindings) => Promise<void>
  commitDualHeadSwap?: (input: DualHeadSwapInput) => Promise<void>
}

function stable(value: unknown): string {
  if (Array.isArray(value)) return '[' + value.map(stable).join(',') + ']'
  if (value !== null && typeof value === 'object') {
    const obj = value as Record<string, unknown>
    return '{' + Object.keys(obj).sort().map((k) => JSON.stringify(k) + ':' + stable(obj[k])).join(',') + '}'
  }
  return JSON.stringify(value)
}

async function sha256Hex(raw: string): Promise<string> {
  const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(raw))
  return Array.from(new Uint8Array(bytes)).map((b) => b.toString(16).padStart(2, '0')).join('')
}

function twDateFromMs(nowMs: number): string {
  return new Date(nowMs + 8 * 3600_000).toISOString().slice(0, 10)
}

/**
 * Returns true ONLY when every halting layer recorded in pending_buy_runs.error_message
 * is an infrastructure `risk check unavailable` failure. Any genuine risk halt
 * (P3 black-light, S1 kill switch, P1 MDD, real P7 streak, P8 daily PnL, etc.) — even
 * when combined with an infra failure — MUST return false.
 */
export function isInfraUnavailableHaltReason(reason: string | null | undefined): boolean {
  const text = String(reason ?? '').trim()
  if (!text) return false

  const segments = text
    .split(/\s*\|\s*(?=\[(?:S1|P[1-8])\])/)
    .map((part) => part.trim())
    .filter(Boolean)
  if (!segments.length) return false

  for (const segment of segments) {
    // Composite P3/P4 entry produced by canonicalMarketRestriction.ts:
    // "[P3] P3: P3 risk check unavailable: ... | P4: P4 risk check unavailable: ..."
    // Rejects "[P3] P3: canonical market risk black: ..." even if another component is unavailable.
    if (/^\[P3\]\s+P[34]:/i.test(segment)) {
      const body = segment.replace(/^\[P3\]\s+/, '')
      const subParts = body.split(/\s*\|\s*(?=P[34]:\s*)/).map((s) => s.trim()).filter(Boolean)
      if (!subParts.length) return false
      let sawUnavailable = false
      for (const sub of subParts) {
        if (/^P([34]):\s*P\1\s+risk check unavailable:\s*\S/.test(sub)) {
          sawUnavailable = true
          continue
        }
        // Non-halting informational sibling inside canonicalMarketRestriction (e.g. orange/red/breadth)
        // is allowed ONLY if another sibling halted due to `risk check unavailable`; black-light is NEVER allowed.
        if (/^P3:\s*canonical market risk (?:orange|red):\s*/.test(sub) || /^P4:\s*breadth\s+/i.test(sub)) {
          continue
        }
        return false
      }
      if (!sawUnavailable) return false
      continue
    }

    const match = /^(?:\[(S1|P[1-8])\]\s+)?(S1|P[1-8])\s+risk check unavailable:\s*\S/.exec(segment)
    if (!match) return false
    if (match[1] && match[1] !== match[2]) return false
  }
  return true
}

function defaultRecomputePlan(
  env: Bindings,
  input: { planId: string; signalDate: string },
): Promise<ControllerRecomputeEnvelope> {
  return controllerJson<ControllerRecomputeEnvelope>(env, '/l4_distribution/replan', {
    method: 'POST',
    timeoutMs: 180_000,
    jsonBody: {
      plan_id: input.planId,
      veto_symbols: [],
      weight_caps: {},
      reason: 'infra_halt_rebuild',
      inherit_source_forbidden_buys: false,
      publish: false,
    },
  })
}

async function validateRecomputedEnvelope(
  envelope: ControllerRecomputeEnvelope,
  oldPlan: L4PortfolioPlan,
): Promise<{ plan: L4PortfolioPlan; allocationSnapshotId: string; payloadJson: string }> {
  if (envelope?.status === 'in_progress') {
    throw new PremarketRebuildError(503, 'premarket_rebuild_controller_in_progress')
  }
  if (envelope?.status !== 'computed') {
    throw new PremarketRebuildError(503, 'premarket_rebuild_controller_unexpected_status', String(envelope?.status ?? 'missing'))
  }
  const snapshotId = String(envelope.allocation_snapshot_id ?? '')
  if (!/^[a-f0-9]{64}$/.test(snapshotId)) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', 'l4_plan_source_snapshot_missing')
  }
  if (typeof envelope.canonical_payload !== 'string') {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', 'l4_plan_canonical_payload_missing')
  }
  let plan: L4PortfolioPlan
  try {
    plan = validateL4PortfolioPlan(envelope.plan)
  } catch (error) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', error instanceof Error ? error.message : String(error), { cause: error })
  }
  if (plan.execution_review) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', 'l4_execution_view_cannot_publish_as_optimizer_plan')
  }
  const sealed = JSON.parse(envelope.canonical_payload)
  const { plan_id, ...unsigned } = plan
  const computedChecksum = await sha256Hex(envelope.canonical_payload)
  if (computedChecksum !== plan_id || stable(sealed) !== stable(unsigned)) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', 'l4_plan_checksum_mismatch')
  }
  if (plan.signal_date !== oldPlan.signal_date) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', 'signal_date_mismatch')
  }
  if (plan.parent_plan_id !== oldPlan.plan_id) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', 'parent_plan_id_mismatch')
  }
  if (plan.policy_identity !== oldPlan.policy_identity || plan.model_checksum !== oldPlan.model_checksum) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', 'policy_or_model_changed')
  }
  if (plan.plan_id === oldPlan.plan_id) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_unchanged')
  }
  const anchor = plan.account_anchor
  if (!anchor || !Number.isSafeInteger(anchor.order_watermark) || !Number.isFinite(anchor.cash) || !Array.isArray(anchor.positions)) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_invalid', 'l4_plan_account_anchor_missing')
  }
  return { plan, allocationSnapshotId: snapshotId, payloadJson: JSON.stringify(plan) }
}

async function sealRebuiltDailyReview(input: {
  newPlan: L4PortfolioPlan
  oldReview: DailyPlanReview
  tradeDate: string
  nowMs: number
  restrictions: RiskRestriction[]
}): Promise<DailyPlanReview> {
  const weights: Record<string, number> = { ...input.newPlan.weights }
  const reasons: Record<string, string[]> = Object.fromEntries(Object.keys(weights).map((symbol) => [symbol, []]))
  for (const cap of input.restrictions) {
    const target = input.newPlan.targets[cap.symbol]
    if (!target || !Number.isFinite(cap.maxWeight) || cap.maxWeight < 0 || cap.maxWeight > target.weight || !cap.reason.trim()) {
      throw new PremarketRebuildError(409, 'premarket_rebuild_restriction_invalid', cap.symbol)
    }
    if (target.locked && cap.maxWeight < target.weight) {
      throw new PremarketRebuildError(409, 'premarket_rebuild_locked_target', cap.symbol)
    }
    weights[cap.symbol] = Math.min(weights[cap.symbol], cap.maxWeight)
    if (!reasons[cap.symbol].includes(cap.reason)) reasons[cap.symbol].push(cap.reason)
  }
  for (const list of Object.values(reasons)) list.sort()

  const body = {
    schema: 'paper-daily-review-v1' as const,
    tradeDate: input.tradeDate,
    planId: input.newPlan.plan_id,
    contextHash: input.oldReview.contextHash,
    finalizedAtMs: input.nowMs,
    weights,
    reasons,
    revision: input.oldReview.revision + 1,
    previousHash: input.oldReview.checksum,
  }
  const review: DailyPlanReview = {
    ...body,
    checksum: await sha256Hex(stable(body)),
  }
  await verifyDailyReview(input.newPlan, review)
  return review
}

/**
 * Atomically swaps l4_portfolio_head_v1, l4_portfolio_plans_v1.activated (retaining old row with activated=0),
 * paper_daily_plan_reviews_v1 (revision+1), paper_daily_plan_heads_v1, and pending non-debate outbox rows
 * inside a single paper D1 transaction so the two heads can never diverge.
 */
async function defaultCommitDualHeadSwap(input: DualHeadSwapInput): Promise<void> {
  const { paperDb, newPlan, newPlanPayload, allocationSnapshotId, oldPlan, oldReview, newReview, outboxRequestIds } = input
  const payloadBytes = utf8ByteLength(newPlanPayload)
  if (payloadBytes > L4_PLAN_PAYLOAD_MAX_BYTES) {
    throw new PremarketRebuildError(409, 'l4_plan_payload_too_large', String(payloadBytes))
  }
  const anchor = newPlan.account_anchor
  const reviewPayload = JSON.stringify(newReview)

  await withDomainTransaction(
    paperDb,
    'paper',
    [paperAccountHeadLock(newPlan.account_id)],
    async () => {
  const statements: D1PreparedStatement[] = [
    paperDb.prepare(`
      INSERT INTO l4_portfolio_plans_v1(plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
      VALUES(?, ?, ?, ?, 0, ?, ?)
      ON CONFLICT(plan_id) DO NOTHING
    `).bind(newPlan.plan_id, newPlan.account_id, newPlan.signal_date, newPlan.policy_identity, allocationSnapshotId, newPlanPayload),
    paperDb.prepare(`
      UPDATE l4_portfolio_head_v1
         SET plan_id=?
       WHERE account_id=1 AND plan_id=?
         AND EXISTS(SELECT 1 FROM l4_portfolio_plans_v1 WHERE plan_id=? AND payload_json=? AND allocation_snapshot_id=?)
         AND EXISTS(
           SELECT 1 FROM paper_daily_plan_heads_v1
            WHERE account_id=1 AND trade_date=? AND checksum=? AND plan_id=?
         )
         AND NOT EXISTS(SELECT 1 FROM paper_order_intents WHERE account_id=1 AND status='running')
         AND NOT EXISTS(SELECT 1 FROM paper_exit_intents WHERE account_id=1 AND state='SUBMITTING')
         AND (SELECT COALESCE(MAX(id),0) FROM paper_orders WHERE account_id=1)=?
         AND (SELECT cash FROM paper_accounts WHERE id=1)=?
         AND (SELECT COUNT(*) FROM paper_positions WHERE account_id=1 AND shares>0)=json_array_length(?)
         AND NOT EXISTS(
           SELECT 1 FROM json_each(?) j
           LEFT JOIN paper_positions p ON p.account_id=1 AND p.symbol=json_extract(j.value,'$.symbol')
           WHERE p.shares IS NULL OR p.shares<>json_extract(j.value,'$.shares')
         )
         AND (SELECT COALESCE(SUM(amount),0) FROM paper_settlements WHERE account_id=1 AND settled=0 AND side='buy')=?
         AND (SELECT COALESCE(SUM(amount),0) FROM paper_settlements WHERE account_id=1 AND settled=0 AND side='sell')=?
    `).bind(
      newPlan.plan_id,
      oldPlan.plan_id,
      newPlan.plan_id,
      newPlanPayload,
      allocationSnapshotId,
      newReview.tradeDate,
      oldReview.checksum,
      oldPlan.plan_id,
      anchor.order_watermark,
      anchor.cash,
      JSON.stringify(anchor.positions),
      JSON.stringify(anchor.positions),
      anchor.settlement.unsettledBuyAmount,
      anchor.settlement.unsettledSellAmount,
    ),
    // Keep old plan row permanently (activated=0, never delete).
    paperDb.prepare(`
      UPDATE l4_portfolio_plans_v1
         SET activated=0
       WHERE plan_id=? AND EXISTS(SELECT 1 FROM l4_portfolio_head_v1 WHERE account_id=1 AND plan_id=?)
    `).bind(oldPlan.plan_id, newPlan.plan_id),
    paperDb.prepare(`
      UPDATE l4_portfolio_plans_v1
         SET activated=1
       WHERE plan_id=? AND EXISTS(SELECT 1 FROM l4_portfolio_head_v1 WHERE account_id=1 AND plan_id=?)
    `).bind(newPlan.plan_id, newPlan.plan_id),
    paperDb.prepare(`
      INSERT INTO paper_daily_plan_reviews_v1(account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json)
      SELECT ?, ?, ?, ?, ?, ?, ?
       WHERE EXISTS(SELECT 1 FROM l4_portfolio_head_v1 WHERE account_id=1 AND plan_id=?)
         AND EXISTS(
           SELECT 1 FROM paper_daily_plan_heads_v1
            WHERE account_id=? AND trade_date=? AND checksum=? AND plan_id=?
         )
         AND NOT EXISTS(SELECT 1 FROM paper_order_intents WHERE account_id=? AND status='running')
      ON CONFLICT(account_id, trade_date, checksum) DO NOTHING
    `).bind(
      newPlan.account_id,
      newReview.tradeDate,
      newReview.checksum,
      newReview.planId,
      newReview.previousHash,
      newReview.revision,
      reviewPayload,
      newPlan.plan_id,
      newPlan.account_id,
      newReview.tradeDate,
      oldReview.checksum,
      oldPlan.plan_id,
      newPlan.account_id,
    ),
    paperDb.prepare(`
      UPDATE paper_daily_plan_heads_v1
         SET checksum=?, plan_id=?
       WHERE account_id=? AND trade_date=? AND checksum=? AND plan_id=?
         AND EXISTS(SELECT 1 FROM l4_portfolio_head_v1 WHERE account_id=1 AND plan_id=?)
         AND EXISTS(
           SELECT 1 FROM paper_daily_plan_reviews_v1
            WHERE account_id=? AND trade_date=? AND checksum=? AND plan_id=? AND payload_json=?
         )
         AND NOT EXISTS(SELECT 1 FROM paper_order_intents WHERE account_id=? AND status='running')
    `).bind(
      newReview.checksum,
      newReview.planId,
      newPlan.account_id,
      newReview.tradeDate,
      oldReview.checksum,
      oldPlan.plan_id,
      newPlan.plan_id,
      newPlan.account_id,
      newReview.tradeDate,
      newReview.checksum,
      newReview.planId,
      reviewPayload,
      newPlan.account_id,
    ),
    ...outboxRequestIds.map((requestId) =>
      paperDb.prepare(`
        UPDATE l4_replan_outbox_v1
           SET status='completed', result_plan_id=?
         WHERE request_id=? AND status='pending'
           AND EXISTS(
             SELECT 1 FROM paper_daily_plan_heads_v1
              WHERE account_id=1 AND trade_date=? AND checksum=? AND plan_id=?
           )
      `).bind(newPlan.plan_id, requestId, newReview.tradeDate, newReview.checksum, newPlan.plan_id),
    ),
  ]

  await paperDb.batch(statements)

  const swappedL4Head = await paperDb.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').first<{ plan_id: string }>()
  const swappedOld = await paperDb.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?').bind(oldPlan.plan_id).first<{ activated: number }>()
  const swappedNew = await paperDb.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?').bind(newPlan.plan_id).first<{ activated: number }>()
  const swappedDailyHead = await paperDb.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=? AND trade_date=?')
    .bind(newPlan.account_id, newReview.tradeDate).first<{ checksum: string; plan_id: string }>()
  const savedReview = await paperDb.prepare('SELECT payload_json FROM paper_daily_plan_reviews_v1 WHERE account_id=? AND trade_date=? AND checksum=?')
    .bind(newPlan.account_id, newReview.tradeDate, newReview.checksum).first<{ payload_json: string }>()
  if (
    swappedL4Head?.plan_id !== newPlan.plan_id
    || Number(swappedOld?.activated) !== 0
    || Number(swappedNew?.activated) !== 1
    || swappedDailyHead?.checksum !== newReview.checksum
    || swappedDailyHead?.plan_id !== newPlan.plan_id
    || savedReview?.payload_json !== reviewPayload
  ) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_plan_swap_conflict')
  }
    },
    { onLockTimeout: 'fail_fast' },
  )
}

interface RollbackDualHeadOutcome {
  rolledBack: boolean
  unknown: boolean
  currentL4PlanId: string | null
  currentDailyChecksum: string | null
  currentDailyPlanId: string | null
  rollbackError?: string
}

/**
 * Atomically rolls back both heads, activated flags, rebuilt review row, outbox rows, and pending runs.
 * The daily-head CAS runs FIRST inside the batch gated on BOTH daily head AND L4 head still pointing
 * at newPlan/newReview, and EVERY subsequent statement is gated on EXISTS matching the restored old
 * daily head, preventing TOCTOU split-head or partial-rollback states if either head moved concurrently.
 */
async function rollbackDualHeadAndPending(input: {
  paperDb: D1Database
  pendingDb: D1Database
  env: Bindings
  tradeDate: string
  oldPlan: L4PortfolioPlan
  newPlan: L4PortfolioPlan
  oldReview: DailyPlanReview
  newReview: DailyPlanReview
  oldRunId: number
  outboxRequestIds: string[]
  oldKvPendingRaw: string | null
}): Promise<RollbackDualHeadOutcome> {
  const { paperDb, pendingDb, env, tradeDate, oldPlan, newPlan, oldReview, newReview, oldRunId, outboxRequestIds, oldKvPendingRaw } = input
  const pendingKvKey = `paper:pending_buys:${tradeDate}`
  const restoredDailyHeadExistsSql =
    'EXISTS(SELECT 1 FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=? AND checksum=? AND plan_id=?)'
  const restoredDailyHeadArgs = [tradeDate, oldReview.checksum, oldPlan.plan_id] as const

  await withDomainTransaction(
    paperDb,
    'paper',
    [paperAccountHeadLock(oldPlan.account_id)],
    async () => {
  const paperStatements: D1PreparedStatement[] = [
    // 1. Double-head CAS MUST execute first; if a concurrent revision moved EITHER daily head OR L4 head
    //    off newPlan/newReview, this updates 0 rows and every subsequent statement below becomes a no-op.
    paperDb.prepare(`
      UPDATE paper_daily_plan_heads_v1
         SET checksum=?, plan_id=?
       WHERE account_id=1 AND trade_date=? AND checksum=? AND plan_id=?
         AND EXISTS(SELECT 1 FROM l4_portfolio_head_v1 WHERE account_id=1 AND plan_id=?)
    `).bind(oldReview.checksum, oldPlan.plan_id, tradeDate, newReview.checksum, newPlan.plan_id, newPlan.plan_id),
    paperDb.prepare(`
      UPDATE l4_portfolio_head_v1
         SET plan_id=?
       WHERE account_id=1 AND plan_id=?
         AND ${restoredDailyHeadExistsSql}
    `).bind(oldPlan.plan_id, newPlan.plan_id, ...restoredDailyHeadArgs),
    paperDb.prepare(`
      UPDATE l4_portfolio_plans_v1
         SET activated=1
       WHERE plan_id=?
         AND ${restoredDailyHeadExistsSql}
    `).bind(oldPlan.plan_id, ...restoredDailyHeadArgs),
    paperDb.prepare(`
      UPDATE l4_portfolio_plans_v1
         SET activated=0
       WHERE plan_id=?
         AND ${restoredDailyHeadExistsSql}
    `).bind(newPlan.plan_id, ...restoredDailyHeadArgs),
    paperDb.prepare(`
      DELETE FROM paper_daily_plan_reviews_v1
       WHERE account_id=1 AND trade_date=? AND checksum=? AND plan_id=?
         AND ${restoredDailyHeadExistsSql}
    `).bind(tradeDate, newReview.checksum, newPlan.plan_id, ...restoredDailyHeadArgs),
    ...outboxRequestIds.map((requestId) =>
      paperDb.prepare(`
        UPDATE l4_replan_outbox_v1
           SET status='pending', result_plan_id=NULL
         WHERE request_id=? AND status='completed' AND result_plan_id=?
           AND ${restoredDailyHeadExistsSql}
      `).bind(requestId, newPlan.plan_id, ...restoredDailyHeadArgs),
    ),
  ]

  if (pendingDb === paperDb) {
    const gatedPendingStatements: D1PreparedStatement[] = [
      paperDb.prepare(`
        UPDATE pending_buy_runs
           SET status='superseded', updated_at=datetime('now')
         WHERE trade_date=? AND id>?
           AND ${restoredDailyHeadExistsSql}
      `).bind(tradeDate, oldRunId, ...restoredDailyHeadArgs),
      paperDb.prepare(`
        UPDATE pending_buy_runs
           SET status='halted', updated_at=datetime('now')
         WHERE id=?
           AND ${restoredDailyHeadExistsSql}
      `).bind(oldRunId, ...restoredDailyHeadArgs),
    ]
    await paperDb.batch([...paperStatements, ...gatedPendingStatements])
  } else {
    await paperDb.batch(paperStatements)
  }
    },
    // The swap is already live: a busy account lock must not leave it half undone. The CAS makes a retry safe.
    { onLockTimeout: 'retry' },
  )

  let currentL4PlanId: string | null = null
  let currentDailyChecksum: string | null = null
  let currentDailyPlanId: string | null = null
  try {
    const [l4Row, dailyRow] = await Promise.all([
      paperDb.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').first<{ plan_id: string }>(),
      paperDb.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
        .bind(tradeDate).first<{ checksum: string; plan_id: string }>(),
    ])
    currentL4PlanId = l4Row?.plan_id ?? null
    currentDailyChecksum = dailyRow?.checksum ?? null
    currentDailyPlanId = dailyRow?.plan_id ?? null
  } catch (readErr) {
    return {
      rolledBack: false,
      unknown: true,
      currentL4PlanId: null,
      currentDailyChecksum: null,
      currentDailyPlanId: null,
      rollbackError: readErr instanceof Error ? readErr.message : String(readErr),
    }
  }

  const rolledBack = currentL4PlanId === oldPlan.plan_id
    && currentDailyChecksum === oldReview.checksum
    && currentDailyPlanId === oldPlan.plan_id

  if (rolledBack) {
    if (pendingDb !== paperDb) {
      try {
        await withDomainTransaction(
          pendingDb,
          'paper',
          [paperAccountHeadLock(oldPlan.account_id)],
          async () => {
            await pendingDb.batch([
              pendingDb.prepare("UPDATE pending_buy_runs SET status='superseded', updated_at=datetime('now') WHERE trade_date=? AND id>?")
                .bind(tradeDate, oldRunId),
              pendingDb.prepare("UPDATE pending_buy_runs SET status='halted', updated_at=datetime('now') WHERE id=?")
                .bind(oldRunId),
            ])
          },
          { onLockTimeout: 'retry' },
        )
      } catch (pendingErr) {
        return {
          rolledBack: false,
          unknown: true,
          currentL4PlanId,
          currentDailyChecksum,
          currentDailyPlanId,
          rollbackError: pendingErr instanceof Error ? pendingErr.message : String(pendingErr),
        }
      }
    }
    try {
      if (oldKvPendingRaw != null) {
        await env.KV.put(pendingKvKey, oldKvPendingRaw, { expirationTtl: 7 * 86400 })
      } else {
        await env.KV.delete(pendingKvKey)
      }
    } catch (kvErr) {
      console.warn('[PremarketRebuild] rollback KV restore failed (D1 rollback already committed):', kvErr)
    }
  }

  return { rolledBack, unknown: false, currentL4PlanId, currentDailyChecksum, currentDailyPlanId }
}

async function writeRebuildAudit(
  env: Bindings,
  level: 'info' | 'warn',
  record: PremarketInfraRebuildAuditRecord,
): Promise<void> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const message = record.status === 'rebuilt'
    ? `Premarket infra-halt rebuild succeeded for ${record.trade_date}: caller=${record.caller} ${String(record.old_plan_id).slice(0, 12)}->${String(record.new_plan_id).slice(0, 12)} rev=${record.old_revision}->${record.new_revision}`
    : record.status === 'rolled_back'
      ? `Premarket infra-halt rebuild rolled back for ${record.trade_date}: caller=${record.caller} old_plan=${String(record.old_plan_id).slice(0, 12)} error=${record.error ?? 'unknown'}`
      : record.status === 'rollback_skipped'
        ? `Premarket infra-halt rebuild rollback skipped (concurrent head advance) for ${record.trade_date}: caller=${record.caller} observed_l4=${String(record.observed_l4_plan_id ?? 'null').slice(0, 12)} observed_daily=${String(record.observed_daily_plan_id ?? 'null').slice(0, 12)}`
        : record.status === 'commit_ambiguous'
          ? `Premarket infra-halt rebuild commit state ambiguous for ${record.trade_date}: caller=${record.caller} new_plan=${String(record.new_plan_id ?? 'null').slice(0, 12)} error=${record.error ?? 'unknown'}${record.rollback_error ? ` rollback_error=${record.rollback_error}` : ''}`
          : `Premarket infra-halt rebuild rejected for ${record.trade_date}: caller=${record.caller || 'missing'} code=${record.error_code ?? 'unknown'}`
  await opsDb.prepare(`
    INSERT INTO system_logs (level, cron_name, message, meta, created_at)
    VALUES (?, ?, ?, ?, datetime('now'))
  `).bind(level, PREMARKET_INFRA_REBUILD_AUDIT_CRON, message, JSON.stringify(record)).run()
}

export async function rebuildPremarketAfterInfraHalt(
  env: Bindings,
  request: PremarketInfraRebuildRequest,
  overrides: PremarketInfraRebuildDeps = {},
): Promise<PremarketInfraRebuildResult> {
  const nowMs = overrides.nowMs ?? paperExecutionNow
  const checkRisk = overrides.checkRisk ?? checkCircuitBreakersForDomains
  const recomputePlan = overrides.recomputePlan ?? defaultRecomputePlan
  const setupPendingBuys = overrides.setupPendingBuys ?? setupMorningPendingBuys
  const commitDualHeadSwap = overrides.commitDualHeadSwap ?? defaultCommitDualHeadSwap

  const caller = String(request?.caller ?? '').trim()
  const reason = String(request?.reason ?? '').trim()
  const startMs = nowMs()
  const today = twDateFromMs(startMs)
  const tradeDate = request?.tradeDate ? String(request.tradeDate).trim() : today

  const auditCtx: {
    signalDate: string | null
    haltReason: string | null
    oldPlanId: string | null
    oldReviewChecksum: string | null
    oldRevision: number | null
    oldPendingRunId: number | null
  } = {
    signalDate: null,
    haltReason: null,
    oldPlanId: null,
    oldReviewChecksum: null,
    oldRevision: null,
    oldPendingRunId: null,
  }

  const recordRejectedAttempt = async (error: unknown) => {
    const code = error instanceof PremarketRebuildError ? error.code : 'premarket_rebuild_error'
    const record: PremarketInfraRebuildAuditRecord = {
      event: 'premarket_infra_halt_rebuild',
      status: 'rejected',
      trade_date: tradeDate || today,
      signal_date: auditCtx.signalDate,
      caller: caller || '(missing)',
      caller_self_reported: true,
      reason: reason || '(missing)',
      halt_reason: auditCtx.haltReason,
      old_plan_id: auditCtx.oldPlanId,
      new_plan_id: null,
      old_review_checksum: auditCtx.oldReviewChecksum,
      new_review_checksum: null,
      old_revision: auditCtx.oldRevision,
      new_revision: null,
      old_pending_run_id: auditCtx.oldPendingRunId,
      new_pending_run_id: null,
      pending_status: null,
      pending_symbols: [],
      completed_at: new Date(nowMs()).toISOString(),
      error_code: code,
      error: error instanceof Error ? error.message : String(error),
    }
    await writeRebuildAudit(env, 'warn', record).catch((auditErr) => {
      console.warn('[PremarketRebuild] rejected-attempt audit write failed:', auditErr)
    })
  }

  const failBeforeSwap = async (error: PremarketRebuildError): Promise<never> => {
    error.outcome = 'rejected'
    await recordRejectedAttempt(error)
    throw error
  }

  if (!caller || caller.length > 120) {
    return failBeforeSwap(new PremarketRebuildError(400, 'premarket_rebuild_caller_required'))
  }
  if (!reason || reason.length > 500) {
    return failBeforeSwap(new PremarketRebuildError(400, 'premarket_rebuild_reason_required'))
  }
  if (!/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) {
    return failBeforeSwap(new PremarketRebuildError(400, 'premarket_rebuild_trade_date_invalid'))
  }
  if (tradeDate !== today) {
    return failBeforeSwap(new PremarketRebuildError(409, 'premarket_rebuild_wrong_trade_date', `${tradeDate}!=${today}`))
  }

  const cutoffMs = premarketPublicationCutoff(tradeDate)
  if (startMs >= cutoffMs) {
    return failBeforeSwap(new PremarketRebuildError(409, 'premarket_rebuild_past_cutoff', `cutoff=${new Date(cutoffMs).toISOString()}`))
  }

  const leaseResult = await runWithMaintenanceLease(databaseForDataDomain(env, 'ops'), {
    taskName: PREMARKET_INFRA_REBUILD_AUDIT_CRON,
    leaseGroup: `${PREMARKET_INFRA_REBUILD_AUDIT_CRON}:${tradeDate}`,
    leaseSeconds: 300,
    run: async (): Promise<PremarketInfraRebuildResult> => {
      const paperDb = paperDomainDatabase(env)
      const pendingDb = databaseForTable(env, 'pending_buy_runs')

      // 1. Refuse while any order or exit intent is in flight.
      const [runningBuy, runningExit] = await Promise.all([
        paperDb.prepare("SELECT COUNT(*) AS n FROM paper_order_intents WHERE account_id=1 AND status='running'").first<{ n: number }>(),
        paperDb.prepare("SELECT COUNT(*) AS n FROM paper_exit_intents WHERE account_id=1 AND state='SUBMITTING'").first<{ n: number }>(),
      ])
      if (Number(runningBuy?.n ?? 0) > 0 || Number(runningExit?.n ?? 0) > 0) {
        return failBeforeSwap(new PremarketRebuildError(409, 'premarket_rebuild_in_flight_orders'))
      }

      // 2. Require today's published premarket pending_buy_runs to be `halted` due to `risk check unavailable`.
      const oldRun = await pendingDb.prepare(`
        SELECT id, trade_date, source_reco_date, status, debate_status, candidate_count, error_message
          FROM pending_buy_runs
         WHERE trade_date=? AND status!='superseded'
         ORDER BY id DESC
         LIMIT 1
      `).bind(tradeDate).first<{
        id: number
        trade_date: string
        source_reco_date: string | null
        status: string
        debate_status: string
        candidate_count: number
        error_message: string | null
      }>()
      if (oldRun) {
        auditCtx.oldPendingRunId = oldRun.id
        auditCtx.haltReason = oldRun.error_message
      }
      if (!oldRun || oldRun.status !== 'halted') {
        return failBeforeSwap(new PremarketRebuildError(409, 'premarket_rebuild_not_halted', `status=${oldRun?.status ?? 'missing'}`))
      }
      if (!isInfraUnavailableHaltReason(oldRun.error_message)) {
        return failBeforeSwap(
          new PremarketRebuildError(
            409,
            'premarket_rebuild_not_infra_halt',
            String(oldRun.error_message ?? 'empty').slice(0, 200),
          ),
        )
      }

      // 3. Require today's sealed daily review and matching active L4 portfolio plan at head.
      const dailyHeadRow = await paperDb.prepare(`
        SELECT h.checksum, h.plan_id, r.payload_json
          FROM paper_daily_plan_heads_v1 h
          JOIN paper_daily_plan_reviews_v1 r
            ON r.account_id=h.account_id AND r.trade_date=h.trade_date AND r.checksum=h.checksum
         WHERE h.account_id=1 AND h.trade_date=?
      `).bind(tradeDate).first<{ checksum: string; plan_id: string; payload_json: string }>()
      if (!dailyHeadRow) {
        return failBeforeSwap(new PremarketRebuildError(409, 'premarket_rebuild_daily_head_missing'))
      }
      const oldReview = JSON.parse(dailyHeadRow.payload_json) as DailyPlanReview
      auditCtx.oldReviewChecksum = oldReview.checksum
      auditCtx.oldRevision = oldReview.revision

      const planHeadRow = await paperDb.prepare(`
        SELECT p.plan_id, p.activated, p.payload_json, p.allocation_snapshot_id
          FROM l4_portfolio_head_v1 h
          JOIN l4_portfolio_plans_v1 p ON p.plan_id=h.plan_id
         WHERE h.account_id=1
      `).first<{ plan_id: string; activated: number; payload_json: string; allocation_snapshot_id: string }>()
      if (!planHeadRow || Number(planHeadRow.activated) !== 1 || planHeadRow.plan_id !== oldReview.planId) {
        return failBeforeSwap(new PremarketRebuildError(409, 'premarket_rebuild_plan_head_mismatch'))
      }
      const oldPlan = validateL4PortfolioPlan(JSON.parse(planHeadRow.payload_json))
      auditCtx.oldPlanId = oldPlan.plan_id
      auditCtx.signalDate = oldPlan.signal_date
      await verifyDailyReview(oldPlan, oldReview)

      // 4. Confirm live risk checks are currently healthy (not still halted by P3/P7/etc.) before calling controller.
      const cfg = await getTradingConfig(env.KV)
      const liveRisk = await checkRisk(env, cfg, env.KV)
      if (liveRisk.halt) {
        return failBeforeSwap(
          new PremarketRebuildError(
            409,
            'premarket_rebuild_risk_still_halted',
            String(liveRisk.reason ?? 'unknown').slice(0, 200),
          ),
        )
      }

      // Snapshot previous KV pending_buys entry for full restoration if mid-rebuild fails.
      const pendingKvKey = `paper:pending_buys:${tradeDate}`
      const oldKvPendingRaw = await env.KV.get(pendingKvKey)

      // 5. Recompute fresh L4 plan on Controller WITHOUT inheriting old halted plan's forbidden_buys and WITHOUT publishing.
      let envelope: ControllerRecomputeEnvelope
      try {
        envelope = await recomputePlan(env, { planId: oldPlan.plan_id, signalDate: oldPlan.signal_date })
      } catch (error) {
        const wrapped = error instanceof PremarketRebuildError
          ? error
          : new PremarketRebuildError(
              503,
              'premarket_rebuild_controller_failed',
              error instanceof Error ? error.message : String(error),
              { cause: error },
            )
        return failBeforeSwap(wrapped)
      }

      let newPlan: L4PortfolioPlan
      let allocationSnapshotId: string
      let newPlanPayload: string
      try {
        const validated = await validateRecomputedEnvelope(envelope, oldPlan)
        newPlan = validated.plan
        allocationSnapshotId = validated.allocationSnapshotId
        newPlanPayload = validated.payloadJson
      } catch (error) {
        if (error instanceof PremarketRebuildError) return failBeforeSwap(error)
        throw error
      }

      let newPlanPayloadBytes: number
      try {
        newPlanPayloadBytes = await assertL4PlanPayloadWithinMaxBytes(env, newPlan, newPlanPayload, 'premarket_infra_halt_rebuild')
      } catch (error) {
        const msg = error instanceof Error ? error.message : String(error)
        if (msg.startsWith('l4_plan_payload_too_large:')) {
          return failBeforeSwap(
            new PremarketRebuildError(409, 'l4_plan_payload_too_large', msg.slice('l4_plan_payload_too_large:'.length), { cause: error }),
          )
        }
        throw error
      }

      // 6. Re-check cutoff AFTER controller recompute (never extend 08:45 cutoff).
      const sealNowMs = nowMs()
      if (sealNowMs >= cutoffMs) {
        return failBeforeSwap(new PremarketRebuildError(409, 'premarket_rebuild_past_cutoff', `cutoff=${new Date(cutoffMs).toISOString()}`))
      }

      // 7. Carry any pending non-debate risk restrictions from outbox (if any) and seal review revision+1 IN MEMORY first.
      const outboxRows = (await paperDb.prepare(`
        SELECT request_id, request_json
          FROM l4_replan_outbox_v1
         WHERE source_plan_id=? AND status='pending' AND substr(json_extract(request_json,'$.reason'),1,7)!='debate_'
         ORDER BY request_id
      `).bind(oldPlan.plan_id).all<{ request_id: string; request_json: string }>()).results ?? []
      const outboxRequestIds = outboxRows.map((row) => row.request_id)
      const restrictions: RiskRestriction[] = outboxRows.flatMap((row) => {
        const parsed = JSON.parse(row.request_json)
        return [
          ...(parsed.veto_symbols ?? []).map((symbol: string) => ({ symbol, maxWeight: 0, reason: parsed.reason })),
          ...Object.entries(parsed.weight_caps ?? {}).map(([symbol, maxWeight]) => ({
            symbol,
            maxWeight: Number(maxWeight),
            reason: parsed.reason,
          })),
        ]
      })

      const newReview = await sealRebuiltDailyReview({
        newPlan,
        oldReview,
        tradeDate,
        nowMs: sealNowMs,
        restrictions,
      })

      // 8. Single atomic dual-head swap + pending buys regeneration, with atomic dual-head rollback on any failure.
      // Post-commit ops audit runs AFTER `committed = true` as strictly best-effort and can NEVER trigger rollback.
      let headsSwapped = false
      let committed = false
      let pendingStatus = ''
      let newPendingRunId: number | null = null
      let pendingSymbols: string[] = []

      try {
        // 8a. Atomically switch BOTH l4_portfolio_head_v1 and paper_daily_plan_heads_v1 (plus activated flags,
        // revision+1 review, and outbox completion) in ONE paper D1 batch — zero split-head window.
        await commitDualHeadSwap({
          paperDb,
          newPlan,
          newPlanPayload,
          allocationSnapshotId,
          oldPlan,
          oldReview,
          newReview,
          outboxRequestIds,
        })
        headsSwapped = true

        // 8b. Regenerate today's pending buys against the newly activated & sealed plan.
        await setupPendingBuys(env)
        const pendingState = await loadPendingBuySnapshot(env, tradeDate, { allowFallbackRecent: false })
        pendingStatus = String(pendingState.meta?.status ?? '')
        if (!['ready', 'empty'].includes(pendingStatus)) {
          throw new PremarketRebuildError(409, 'premarket_rebuild_pending_not_ready', `status=${pendingStatus || 'missing'}`)
        }
        if (pendingState.pendingBuys.some((item) => planIdFromWatchPoints(item.watch_points) !== newPlan.plan_id)) {
          throw new PremarketRebuildError(409, 'premarket_rebuild_pending_plan_mismatch')
        }

        // 8c. Final cutoff guard before declaring rebuild committed.
        if (nowMs() >= cutoffMs) {
          throw new PremarketRebuildError(409, 'premarket_rebuild_past_cutoff', `cutoff=${new Date(cutoffMs).toISOString()}`)
        }

        newPendingRunId = pendingState.meta?.run_id == null ? null : Number(pendingState.meta.run_id)
        pendingSymbols = pendingState.pendingBuys.map((item) => item.symbol)
        committed = true
      } catch (error) {
        let failureOutcome: PremarketRebuildFailureOutcome = 'commit_ambiguous'
        let failureObserved: PremarketRebuildObservedHeads = {
          l4_plan_id: null,
          daily_plan_id: null,
          daily_checksum: null,
        }
        if (!committed) {
          let observedL4PlanId: string | null = null
          let observedDailyChecksum: string | null = null
          let observedDailyPlanId: string | null = null
          let readbackFailed = false
          try {
            const [l4Row, dailyRow] = await Promise.all([
              paperDb.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').first<{ plan_id: string }>(),
              paperDb.prepare('SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?')
                .bind(tradeDate).first<{ checksum: string; plan_id: string }>(),
            ])
            observedL4PlanId = l4Row?.plan_id ?? null
            observedDailyChecksum = dailyRow?.checksum ?? null
            observedDailyPlanId = dailyRow?.plan_id ?? null
          } catch {
            readbackFailed = true
          }

          failureObserved = {
            l4_plan_id: observedL4PlanId,
            daily_plan_id: observedDailyPlanId,
            daily_checksum: observedDailyChecksum,
          }

          const buildFailureAudit = (
            status: PremarketRebuildFailureOutcome,
            extra: Partial<PremarketInfraRebuildAuditRecord> = {},
          ): PremarketInfraRebuildAuditRecord => ({
            event: 'premarket_infra_halt_rebuild',
            status,
            trade_date: tradeDate,
            signal_date: oldPlan.signal_date,
            caller,
            caller_self_reported: true,
            reason,
            halt_reason: String(oldRun.error_message ?? ''),
            old_plan_id: oldPlan.plan_id,
            new_plan_id: status === 'rejected' ? null : newPlan.plan_id,
            old_review_checksum: oldReview.checksum,
            new_review_checksum: null,
            old_revision: oldReview.revision,
            new_revision: null,
            old_pending_run_id: oldRun.id,
            new_pending_run_id: null,
            pending_status: null,
            pending_symbols: [],
            observed_l4_plan_id: observedL4PlanId,
            observed_daily_plan_id: observedDailyPlanId,
            observed_daily_checksum: observedDailyChecksum,
            completed_at: new Date(nowMs()).toISOString(),
            error_code: error instanceof PremarketRebuildError ? error.code : `premarket_rebuild_${status}`,
            error: error instanceof Error ? error.message : String(error),
            ...extra,
          })

          if (!headsSwapped) {
            const definitelyNotSwapped = !readbackFailed
              && observedL4PlanId === oldPlan.plan_id
              && observedDailyPlanId === oldPlan.plan_id
              && observedDailyChecksum !== newReview.checksum
            failureOutcome = definitelyNotSwapped ? 'rejected' : 'commit_ambiguous'
            await writeRebuildAudit(env, 'warn', buildFailureAudit(failureOutcome)).catch((auditErr) => {
              console.warn('[PremarketRebuild] failure audit write failed:', auditErr)
            })
          } else {
            // headsSwapped === true: rollbackDualHeadAndPending is self-protected by a double-head gated CAS
            // (both daily head and L4 head must still match newPlan/newReview), so ALWAYS attempt rollback
            // even when pre-rollback readback failed, and never allow a rollback error to mask the original error.
            let rb: RollbackDualHeadOutcome | null = null
            let rbErrMsg: string | undefined
            try {
              rb = await rollbackDualHeadAndPending({
                paperDb,
                pendingDb,
                env,
                tradeDate,
                oldPlan,
                newPlan,
                oldReview,
                newReview,
                oldRunId: oldRun.id,
                outboxRequestIds,
                oldKvPendingRaw,
              })
            } catch (rbErr) {
              rbErrMsg = rbErr instanceof Error ? rbErr.message : String(rbErr)
              console.warn('[PremarketRebuild] rollback batch failed:', rbErr)
            }

            if (rb?.rolledBack) {
              failureOutcome = 'rolled_back'
              failureObserved = {
                l4_plan_id: rb.currentL4PlanId,
                daily_plan_id: rb.currentDailyPlanId,
                daily_checksum: rb.currentDailyChecksum,
              }
              const outcomeAudit = buildFailureAudit('rolled_back', {
                pending_status: 'halted',
                observed_l4_plan_id: rb.currentL4PlanId,
                observed_daily_plan_id: rb.currentDailyPlanId,
                observed_daily_checksum: rb.currentDailyChecksum,
              })
              await writeRebuildAudit(env, 'warn', outcomeAudit).catch((auditErr) => {
                console.warn('[PremarketRebuild] rollback audit write failed:', auditErr)
              })
            } else if (rb && !rb.unknown) {
              failureOutcome = 'rollback_skipped'
              failureObserved = {
                l4_plan_id: rb.currentL4PlanId,
                daily_plan_id: rb.currentDailyPlanId,
                daily_checksum: rb.currentDailyChecksum,
              }
              const outcomeAudit = buildFailureAudit('rollback_skipped', {
                observed_l4_plan_id: rb.currentL4PlanId,
                observed_daily_plan_id: rb.currentDailyPlanId,
                observed_daily_checksum: rb.currentDailyChecksum,
              })
              await writeRebuildAudit(env, 'warn', outcomeAudit).catch((auditErr) => {
                console.warn('[PremarketRebuild] rollback_skipped audit write failed:', auditErr)
              })
            } else {
              failureOutcome = 'commit_ambiguous'
              if (rb) {
                failureObserved = {
                  l4_plan_id: rb.currentL4PlanId,
                  daily_plan_id: rb.currentDailyPlanId,
                  daily_checksum: rb.currentDailyChecksum,
                }
              }
              const rollbackError = rb?.rollbackError ?? rbErrMsg
              const outcomeAudit = buildFailureAudit('commit_ambiguous', {
                observed_l4_plan_id: failureObserved.l4_plan_id,
                observed_daily_plan_id: failureObserved.daily_plan_id,
                observed_daily_checksum: failureObserved.daily_checksum,
                ...(rollbackError ? { rollback_error: rollbackError } : {}),
              })
              await writeRebuildAudit(env, 'warn', outcomeAudit).catch((auditErr) => {
                console.warn('[PremarketRebuild] commit_ambiguous audit write failed:', auditErr)
              })
            }
          }
        }
        if (error instanceof PremarketRebuildError) {
          error.outcome = failureOutcome
          error.observed = failureObserved
          throw error
        }
        throw new PremarketRebuildError(
          500,
          `premarket_rebuild_${failureOutcome}`,
          error instanceof Error ? error.message : String(error),
          {
            cause: error,
            outcome: failureOutcome,
            observed: failureObserved,
          },
        )
      }

      // 9. Post-commit audit write (ops DB) is strictly best-effort and MUST NEVER roll back a committed rebuild.
      const audit: PremarketInfraRebuildAuditRecord = {
        event: 'premarket_infra_halt_rebuild',
        status: 'rebuilt',
        trade_date: tradeDate,
        signal_date: oldPlan.signal_date,
        caller,
        caller_self_reported: true,
        reason,
        halt_reason: String(oldRun.error_message ?? ''),
        old_plan_id: oldPlan.plan_id,
        new_plan_id: newPlan.plan_id,
        old_review_checksum: oldReview.checksum,
        new_review_checksum: newReview.checksum,
        old_revision: oldReview.revision,
        new_revision: newReview.revision,
        old_pending_run_id: oldRun.id,
        new_pending_run_id: newPendingRunId,
        pending_status: pendingStatus,
        pending_symbols: pendingSymbols,
        completed_at: new Date(nowMs()).toISOString(),
      }
      let auditPending = false
      try {
        await writeRebuildAudit(env, 'info', audit)
      } catch (auditErr) {
        auditPending = true
        console.warn('[PremarketRebuild] post-commit audit write failed (rebuild remains committed):', auditErr)
      }
      // Best-effort post-commit payload size warning (>1.6MB); runs AFTER commit so slow ops D1 never delays swap.
      await warnIfL4PlanPayloadExceedsThreshold(env, newPlan, newPlanPayloadBytes, 'premarket_infra_halt_rebuild')

      return {
        status: 'rebuilt',
        trade_date: tradeDate,
        signal_date: oldPlan.signal_date,
        old_plan_id: oldPlan.plan_id,
        new_plan_id: newPlan.plan_id,
        old_review_checksum: oldReview.checksum,
        new_review_checksum: newReview.checksum,
        old_revision: oldReview.revision,
        new_revision: newReview.revision,
        old_pending_run_id: oldRun.id,
        new_pending_run_id: newPendingRunId,
        pending_status: pendingStatus,
        pending_symbols: pendingSymbols,
        audit_pending: auditPending,
        audit,
      }
    },
  })

  if (isMaintenanceLeaseBusy(leaseResult)) {
    return failBeforeSwap(new PremarketRebuildError(409, 'premarket_rebuild_in_progress'))
  }
  return leaseResult
}
