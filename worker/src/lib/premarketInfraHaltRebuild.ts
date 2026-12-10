import type { Bindings } from '../types'
import { controllerJson } from './controllerClient'
import { databaseForDataDomain, databaseForTable } from './dataDomainRegistry'
import { validateL4PortfolioPlan, planIdFromWatchPoints, type L4PortfolioPlan } from './l4PortfolioPlan'
import { isMaintenanceLeaseBusy, runWithMaintenanceLease } from './maintenanceLease'
import { verifyDailyReview, type DailyPlanReview, type RiskRestriction } from './paperDailyPlan'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperExecutionNow } from './paperExecutionScope'
import { checkCircuitBreakersForDomains, setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { premarketPublicationCutoff } from './premarketPublicationWindow'
import { getTradingConfig } from './tradingConfig'

export const PREMARKET_INFRA_REBUILD_AUDIT_CRON = 'premarket_infra_halt_rebuild'

export class PremarketRebuildError extends Error {
  readonly status: number
  readonly code: string
  constructor(status: number, code: string, detail?: string, options?: { cause?: unknown }) {
    super(detail ? `${code}:${detail}` : code, options)
    this.name = 'PremarketRebuildError'
    this.status = status
    this.code = code
  }
}

export interface PremarketInfraRebuildRequest {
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
  status: 'rebuilt' | 'rolled_back'
  trade_date: string
  signal_date: string
  caller: string
  reason: string
  halt_reason: string
  old_plan_id: string
  new_plan_id: string | null
  old_review_checksum: string
  new_review_checksum: string | null
  old_revision: number
  new_revision: number | null
  old_pending_run_id: number
  new_pending_run_id: number | null
  pending_status: string | null
  pending_symbols: string[]
  completed_at: string
  error?: string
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
  audit: PremarketInfraRebuildAuditRecord
}

export interface PremarketInfraRebuildDeps {
  nowMs?: () => number
  checkRisk?: typeof checkCircuitBreakersForDomains
  recomputePlan?: (env: Bindings, input: { planId: string; signalDate: string }) => Promise<ControllerRecomputeEnvelope>
  setupPendingBuys?: (env: Bindings) => Promise<void>
  commitDailySeal?: (
    paperDb: D1Database,
    newPlan: L4PortfolioPlan,
    oldPlan: L4PortfolioPlan,
    oldReview: DailyPlanReview,
    newReview: DailyPlanReview,
  ) => Promise<void>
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

async function defaultCommitDailySeal(
  paperDb: D1Database,
  newPlan: L4PortfolioPlan,
  oldPlan: L4PortfolioPlan,
  oldReview: DailyPlanReview,
  newReview: DailyPlanReview,
): Promise<void> {
  const payload = JSON.stringify(newReview)
  await paperDb.batch([
    paperDb.prepare(`
      INSERT INTO paper_daily_plan_reviews_v1(account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json)
      SELECT ?, ?, ?, ?, ?, ?, ?
       WHERE EXISTS(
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
      payload,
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
      newPlan.account_id,
      newReview.tradeDate,
      newReview.checksum,
      newReview.planId,
      payload,
      newPlan.account_id,
    ),
  ])

  const head = await paperDb.prepare(
    'SELECT checksum, plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=? AND trade_date=?',
  ).bind(newPlan.account_id, newReview.tradeDate).first<{ checksum: string; plan_id: string }>()
  if (head?.checksum !== newReview.checksum || head.plan_id !== newReview.planId) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_seal_conflict')
  }
  const saved = await paperDb.prepare(
    'SELECT payload_json FROM paper_daily_plan_reviews_v1 WHERE account_id=? AND trade_date=? AND checksum=?',
  ).bind(newPlan.account_id, newReview.tradeDate, newReview.checksum).first<{ payload_json: string }>()
  if (saved?.payload_json !== payload) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_seal_immutable_conflict')
  }
}

async function writeRebuildAudit(
  env: Bindings,
  level: 'info' | 'warn',
  record: PremarketInfraRebuildAuditRecord,
): Promise<void> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const message = record.status === 'rebuilt'
    ? `Premarket infra-halt rebuild succeeded for ${record.trade_date}: caller=${record.caller} ${record.old_plan_id.slice(0, 12)}->${String(record.new_plan_id).slice(0, 12)} rev=${record.old_revision}->${record.new_revision}`
    : `Premarket infra-halt rebuild rolled back for ${record.trade_date}: caller=${record.caller} old_plan=${record.old_plan_id.slice(0, 12)} error=${record.error ?? 'unknown'}`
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
  const commitDailySeal = overrides.commitDailySeal ?? defaultCommitDailySeal

  const caller = String(request?.caller ?? '').trim()
  const reason = String(request?.reason ?? '').trim()
  if (!caller || caller.length > 120) {
    throw new PremarketRebuildError(400, 'premarket_rebuild_caller_required')
  }
  if (!reason || reason.length > 500) {
    throw new PremarketRebuildError(400, 'premarket_rebuild_reason_required')
  }

  const startMs = nowMs()
  const today = twDateFromMs(startMs)
  const tradeDate = request?.tradeDate ? String(request.tradeDate).trim() : today
  if (!/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) {
    throw new PremarketRebuildError(400, 'premarket_rebuild_trade_date_invalid')
  }
  if (tradeDate !== today) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_wrong_trade_date', `${tradeDate}!=${today}`)
  }

  const cutoffMs = premarketPublicationCutoff(tradeDate)
  if (startMs >= cutoffMs) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_past_cutoff', `cutoff=${new Date(cutoffMs).toISOString()}`)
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
        throw new PremarketRebuildError(409, 'premarket_rebuild_in_flight_orders')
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
      if (!oldRun || oldRun.status !== 'halted') {
        throw new PremarketRebuildError(409, 'premarket_rebuild_not_halted', `status=${oldRun?.status ?? 'missing'}`)
      }
      if (!isInfraUnavailableHaltReason(oldRun.error_message)) {
        throw new PremarketRebuildError(
          409,
          'premarket_rebuild_not_infra_halt',
          String(oldRun.error_message ?? 'empty').slice(0, 200),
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
        throw new PremarketRebuildError(409, 'premarket_rebuild_daily_head_missing')
      }
      const oldReview = JSON.parse(dailyHeadRow.payload_json) as DailyPlanReview

      const planHeadRow = await paperDb.prepare(`
        SELECT p.plan_id, p.activated, p.payload_json, p.allocation_snapshot_id
          FROM l4_portfolio_head_v1 h
          JOIN l4_portfolio_plans_v1 p ON p.plan_id=h.plan_id
         WHERE h.account_id=1
      `).first<{ plan_id: string; activated: number; payload_json: string; allocation_snapshot_id: string }>()
      if (!planHeadRow || Number(planHeadRow.activated) !== 1 || planHeadRow.plan_id !== oldReview.planId) {
        throw new PremarketRebuildError(409, 'premarket_rebuild_plan_head_mismatch')
      }
      const oldPlan = validateL4PortfolioPlan(JSON.parse(planHeadRow.payload_json))
      await verifyDailyReview(oldPlan, oldReview)

      // 4. Confirm live risk checks are currently healthy (not still halted by P3/P7/etc.) before calling controller.
      const cfg = await getTradingConfig(env.KV)
      const liveRisk = await checkRisk(env, cfg, env.KV)
      if (liveRisk.halt) {
        throw new PremarketRebuildError(
          409,
          'premarket_rebuild_risk_still_halted',
          String(liveRisk.reason ?? 'unknown').slice(0, 200),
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
        if (error instanceof PremarketRebuildError) throw error
        throw new PremarketRebuildError(
          503,
          'premarket_rebuild_controller_failed',
          error instanceof Error ? error.message : String(error),
          { cause: error },
        )
      }

      const { plan: newPlan, allocationSnapshotId, payloadJson: newPlanPayload } = await validateRecomputedEnvelope(envelope, oldPlan)

      // 6. Re-check cutoff AFTER controller recompute (never extend 08:45 cutoff).
      const sealNowMs = nowMs()
      if (sealNowMs >= cutoffMs) {
        throw new PremarketRebuildError(409, 'premarket_rebuild_past_cutoff', `cutoff=${new Date(cutoffMs).toISOString()}`)
      }

      // 7. Carry any pending non-debate risk restrictions from outbox (if any) and seal review revision+1 IN MEMORY first.
      const outboxRows = (await paperDb.prepare(`
        SELECT request_id, request_json
          FROM l4_replan_outbox_v1
         WHERE source_plan_id=? AND status='pending' AND substr(json_extract(request_json,'$.reason'),1,7)!='debate_'
         ORDER BY request_id
      `).bind(oldPlan.plan_id).all<{ request_id: string; request_json: string }>()).results ?? []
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

      // 8. Swap plan + regenerate pending buys + re-seal daily plan, with full rollback on any mid-rebuild error.
      let planSwapped = false
      try {
        const anchor = newPlan.account_anchor
        await paperDb.batch([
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
        ])

        const swappedHead = await paperDb.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').first<{ plan_id: string }>()
        const swappedOld = await paperDb.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?').bind(oldPlan.plan_id).first<{ activated: number }>()
        const swappedNew = await paperDb.prepare('SELECT activated FROM l4_portfolio_plans_v1 WHERE plan_id=?').bind(newPlan.plan_id).first<{ activated: number }>()
        if (swappedHead?.plan_id !== newPlan.plan_id || Number(swappedOld?.activated) !== 0 || Number(swappedNew?.activated) !== 1) {
          throw new PremarketRebuildError(409, 'premarket_rebuild_plan_swap_conflict')
        }
        planSwapped = true

        // 8b. Regenerate today's pending buys against the new activated plan.
        await setupPendingBuys(env)
        const pendingState = await loadPendingBuySnapshot(env, tradeDate, { allowFallbackRecent: false })
        const pendingStatus = String(pendingState.meta?.status ?? '')
        if (!['ready', 'empty'].includes(pendingStatus)) {
          throw new PremarketRebuildError(409, 'premarket_rebuild_pending_not_ready', `status=${pendingStatus || 'missing'}`)
        }
        if (pendingState.pendingBuys.some((item) => planIdFromWatchPoints(item.watch_points) !== newPlan.plan_id)) {
          throw new PremarketRebuildError(409, 'premarket_rebuild_pending_plan_mismatch')
        }

        // 8c. Final cutoff guard immediately before committing the new daily seal.
        if (nowMs() >= cutoffMs) {
          throw new PremarketRebuildError(409, 'premarket_rebuild_past_cutoff', `cutoff=${new Date(cutoffMs).toISOString()}`)
        }

        await commitDailySeal(paperDb, newPlan, oldPlan, oldReview, newReview)

        if (outboxRows.length) {
          await paperDb.batch(
            outboxRows.map((row) =>
              paperDb.prepare("UPDATE l4_replan_outbox_v1 SET status='completed', result_plan_id=? WHERE request_id=? AND status='pending'")
                .bind(newPlan.plan_id, row.request_id),
            ),
          )
        }

        const newPendingRunId = pendingState.meta?.run_id == null ? null : Number(pendingState.meta.run_id)
        const pendingSymbols = pendingState.pendingBuys.map((item) => item.symbol)
        const audit: PremarketInfraRebuildAuditRecord = {
          event: 'premarket_infra_halt_rebuild',
          status: 'rebuilt',
          trade_date: tradeDate,
          signal_date: oldPlan.signal_date,
          caller,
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
        await writeRebuildAudit(env, 'info', audit)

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
          audit,
        }
      } catch (error) {
        if (planSwapped) {
          // Compensating rollback: restore old active plan at head, deactivate new plan,
          // supersede any newly created pending_buy_runs, restore old halted run and KV snapshot.
          // paper_daily_plan_heads_v1 & paper_daily_plan_reviews_v1 stay at oldReview.
          await paperDb.batch([
            paperDb.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1 AND plan_id=?')
              .bind(oldPlan.plan_id, newPlan.plan_id),
            paperDb.prepare('UPDATE l4_portfolio_plans_v1 SET activated=1 WHERE plan_id=?')
              .bind(oldPlan.plan_id),
            paperDb.prepare('UPDATE l4_portfolio_plans_v1 SET activated=0 WHERE plan_id=?')
              .bind(newPlan.plan_id),
          ])
          await pendingDb.batch([
            pendingDb.prepare("UPDATE pending_buy_runs SET status='superseded', updated_at=datetime('now') WHERE trade_date=? AND id>?")
              .bind(tradeDate, oldRun.id),
            pendingDb.prepare("UPDATE pending_buy_runs SET status='halted', updated_at=datetime('now') WHERE id=?")
              .bind(oldRun.id),
          ])
          if (oldKvPendingRaw != null) {
            await env.KV.put(pendingKvKey, oldKvPendingRaw, { expirationTtl: 7 * 86400 })
          } else {
            await env.KV.delete(pendingKvKey)
          }
          const rollbackAudit: PremarketInfraRebuildAuditRecord = {
            event: 'premarket_infra_halt_rebuild',
            status: 'rolled_back',
            trade_date: tradeDate,
            signal_date: oldPlan.signal_date,
            caller,
            reason,
            halt_reason: String(oldRun.error_message ?? ''),
            old_plan_id: oldPlan.plan_id,
            new_plan_id: newPlan.plan_id,
            old_review_checksum: oldReview.checksum,
            new_review_checksum: null,
            old_revision: oldReview.revision,
            new_revision: null,
            old_pending_run_id: oldRun.id,
            new_pending_run_id: null,
            pending_status: 'halted',
            pending_symbols: [],
            completed_at: new Date(nowMs()).toISOString(),
            error: error instanceof Error ? error.message : String(error),
          }
          await writeRebuildAudit(env, 'warn', rollbackAudit).catch(() => {})
        }
        throw error
      }
    },
  })

  if (isMaintenanceLeaseBusy(leaseResult)) {
    throw new PremarketRebuildError(409, 'premarket_rebuild_in_progress')
  }
  return leaseResult
}
