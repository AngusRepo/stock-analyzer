import { paperExecutionNow } from './paperExecutionScope'
import { premarketPublicationCutoff } from './premarketPublicationWindow'
/** A sealed daily execution view; never forges the original optimizer proof. */
import { isSymbolExposureGroup, validateL4PortfolioPlan, type L4ExposureGroup, type L4PortfolioPlan } from './l4PortfolioPlan'
import { decodeExcludedPairs } from './l4ExcludedPairs'
import { WEIGHT_SUPPORT } from './l4NumericContract'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'

export interface PlanBackfillTransfer {
  fromSymbol: string
  toSymbol: string
  weight: number
  cutoff: string
  atMs: number
  expectedReturnGross: number
  roundTripCost: number
}

export type L4BackfillBlockedReason =
  | 'plan_forbidden_buys_missing'
  | 'risk_limits_buys_halted'

export interface L4BackfillSelectionDiagnostics {
  /** Non-null when backfill was aborted before candidate selection (missing forbidden_buys or risk_limits halt). */
  blockedReason: L4BackfillBlockedReason | null
  /** Count of structural backup candidates excluded by plan.forbidden_buys or runtime blockedSymbols. */
  excludedBackupsCount: number
  /** Per-reason-code count of excluded backup candidates (sorted keys). */
  excludedReasonCounts: Record<string, number>
  /** Sorted distinct reason codes for excluded backups (or [blockedReason] when aborted). */
  excludedReasonCodes: string[]
}

export interface L4BackfillSelectionResult {
  transfers: PlanBackfillTransfer[]
  diagnostics: L4BackfillSelectionDiagnostics
}

export interface SelectL4InPlanBackfillsInput {
  plan: L4PortfolioPlan
  review: DailyPlanReview
  tradeDate: string
  nowMs: number
  backfillCutoff: string | null
  roundTripCost: number
  donorSymbolsWithoutFirstSignal: ReadonlySet<string>
  candidatesWithFirstSignal: ReadonlySet<string>
  activePositionSymbols?: ReadonlySet<string>
  blockedSymbols?: ReadonlySet<string>
  maxPositions?: number
  /** Optional live/plan risk_limits guard; when buys_halted is true, backfill is aborted. */
  riskLimits?: { buys_halted?: boolean | null } | null
}

export function hasValidPlanForbiddenBuys(plan: Pick<L4PortfolioPlan, 'forbidden_buys'>): boolean {
  return Object.hasOwn(plan, 'forbidden_buys')
    && Array.isArray(plan.forbidden_buys)
    && plan.forbidden_buys.every((s) => typeof s === 'string' && s.trim().length > 0)
}

export function checkL4BackfillPlanGuard(
  plan: Pick<L4PortfolioPlan, 'forbidden_buys' | 'risk_limits'>,
  riskLimits?: { buys_halted?: boolean | null } | null,
): L4BackfillBlockedReason | null {
  if (riskLimits?.buys_halted === true || plan.risk_limits?.buys_halted === true) {
    return 'risk_limits_buys_halted'
  }
  if (!hasValidPlanForbiddenBuys(plan)) {
    return 'plan_forbidden_buys_missing'
  }
  return null
}

export interface DailyPlanReview {
  schema: 'paper-daily-review-v1'; tradeDate: string; planId: string; contextHash: string;
  finalizedAtMs: number; weights: Record<string, number>; reasons: Record<string, string[]>;
  revision: number; previousHash: string | null; checksum: string;
  /** board#249 Arm ①: opt-in in-plan backfill transfers (absent when backfillCutoff is null/unused). */
  backfills?: PlanBackfillTransfer[];
}
export type RiskRestriction = { symbol: string; maxWeight: number; reason: string }
const finite = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v)
function exposureGroupViolated(group: L4ExposureGroup, weights: Record<string, number>, candidate?: string): boolean {
  if (isSymbolExposureGroup(group)) {
    if (candidate !== undefined && !group.symbols.includes(candidate)) return false
    return group.symbols.reduce((acc, s) => acc + (weights[s] ?? 0), 0) > group.effective_cap + 1e-8
  }
  const entries = Object.entries(group.loadings)
  if (group.lower !== null && group.lower !== undefined) {
    const rLower = group.effective_lower_rhs ?? 0
    const lhsLower = entries.reduce((acc, [s, val]) => acc + (val - group.lower!) * (weights[s] ?? 0), 0)
    if (lhsLower < rLower - 1e-8) return true
  }
  if (group.upper !== null && group.upper !== undefined) {
    const rUpper = group.effective_upper_rhs ?? 0
    const lhsUpper = entries.reduce((acc, [s, val]) => acc + (val - group.upper!) * (weights[s] ?? 0), 0)
    if (lhsUpper > rUpper + 1e-8) return true
  }
  return false
}
function stable(v: any): string {
  if (Array.isArray(v)) return '[' + v.map(stable).join(',') + ']'
  if (v && typeof v === 'object') return '{' + Object.keys(v).sort().map(k => JSON.stringify(k) + ':' + stable(v[k])).join(',') + '}'
  return JSON.stringify(v)
}
async function digest(v: unknown): Promise<string> {
  return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(stable(v)))))
    .map(v=>v.toString(16).padStart(2,'0')).join('')
}
export function validateDailyReview(plan: L4PortfolioPlan, review: DailyPlanReview): DailyPlanReview {
  validateL4PortfolioPlan(plan)
  if (review.schema !== 'paper-daily-review-v1' || review.planId !== plan.plan_id
    || !/^\d{4}-\d{2}-\d{2}$/.test(review.tradeDate) || review.tradeDate <= plan.signal_date
    || !/^[a-f0-9]{64}$/.test(review.contextHash) || !/^[a-f0-9]{64}$/.test(review.checksum)
    || !Number.isSafeInteger(review.revision) || review.revision < 0
    || (review.revision === 0 ? review.previousHash !== null : !/^[a-f0-9]{64}$/.test(review.previousHash ?? ''))
    || !finite(review.finalizedAtMs) || review.finalizedAtMs < Date.parse(review.tradeDate+'T00:00:00+08:00')
    || review.finalizedAtMs >= premarketPublicationCutoff(review.tradeDate)
    || !review.weights || !review.reasons || Object.keys(review.weights).length !== Object.keys(plan.weights).length)
    throw new Error('daily_plan_review_invalid')
  const backfilledCapBySymbol = new Map<string, number>()
  if (review.backfills !== undefined) {
    if (!Array.isArray(review.backfills) || review.backfills.length === 0) throw new Error('daily_plan_backfill_invalid')
    if (!hasValidPlanForbiddenBuys(plan)) throw new Error('daily_plan_backfill_invalid')
    if (plan.risk_limits?.buys_halted === true) throw new Error('daily_plan_backfill_constraint_violation')
    const planForbidden = new Set(plan.forbidden_buys!)
    const seenFrom = new Set<string>()
    const seenTo = new Set<string>()
    for (const b of review.backfills) {
      if (!b || typeof b !== 'object' || typeof b.fromSymbol !== 'string' || typeof b.toSymbol !== 'string'
        || b.fromSymbol === b.toSymbol || seenFrom.has(b.fromSymbol) || seenTo.has(b.toSymbol)
        || !finite(b.weight) || b.weight <= WEIGHT_SUPPORT || typeof b.cutoff !== 'string' || !/^\d{2}:\d{2}$/.test(b.cutoff)
        || !finite(b.atMs) || !finite(b.expectedReturnGross) || !finite(b.roundTripCost) || b.roundTripCost < 0
        || b.expectedReturnGross <= b.roundTripCost)
        throw new Error('daily_plan_backfill_invalid')
      if (planForbidden.has(b.toSymbol)) throw new Error('daily_plan_backfill_constraint_violation')
      const fromTarget = plan.targets[b.fromSymbol]
      const toTarget = plan.targets[b.toSymbol]
      const cutoffMs = Date.parse(`${review.tradeDate}T${b.cutoff}:00+08:00`)
      if (!fromTarget || !toTarget || fromTarget.locked || toTarget.locked
        || fromTarget.current_weight > 0 || toTarget.current_weight > 0
        || fromTarget.weight <= WEIGHT_SUPPORT || toTarget.weight > WEIGHT_SUPPORT
        || !Number.isFinite(cutoffMs) || b.atMs < cutoffMs
        || b.weight > fromTarget.weight + 1e-8 || b.weight < plan.constraints.min_weight - 1e-8
        || review.weights[b.fromSymbol] !== 0)
        throw new Error('daily_plan_backfill_invalid')
      seenFrom.add(b.fromSymbol)
      seenTo.add(b.toSymbol)
      backfilledCapBySymbol.set(b.toSymbol, b.weight)
    }
  }
  for (const [symbol, weight] of Object.entries(review.weights)) {
    const target=plan.targets[symbol]
    const maxAllowed = backfilledCapBySymbol.has(symbol) ? backfilledCapBySymbol.get(symbol)! : target?.weight
    if (!target || !finite(weight) || weight<0 || weight > maxAllowed + 1e-8
      || (target.locked && weight !== target.weight)
      || !Array.isArray(review.reasons[symbol]) || review.reasons[symbol].some(r=>typeof r!=='string' || !r.trim()))
      throw new Error('daily_plan_review_expands_or_unlocks')
  }
  if (review.backfills !== undefined) {
    const c = plan.constraints
    let sum = 0
    let count = 0
    const lockedExposure = Object.values(plan.targets).reduce((acc, t) => acc + (t.locked ? t.current_weight : 0), 0)
    for (const [symbol, weight] of Object.entries(review.weights)) {
      const target = plan.targets[symbol]
      const cap = Math.min(c.name_cap, c.name_caps?.[symbol] ?? 1)
      if (!target.locked && weight > cap + 1e-8) throw new Error('daily_plan_backfill_constraint_violation')
      sum += weight
      if (weight > WEIGHT_SUPPORT) count += 1
    }
    if (sum > Math.max(c.exposure_cap, lockedExposure) + 1e-8 || (c.max_positions !== null && count > c.max_positions))
      throw new Error('daily_plan_backfill_constraint_violation')
    for (const group of Object.values(c.exposure_groups ?? {})) {
      if (exposureGroupViolated(group, review.weights)) throw new Error('daily_plan_backfill_constraint_violation')
    }
    for (const group of Object.values(c.membership_groups ?? {})) {
      const active = group.symbols.filter((s) => (review.weights[s] ?? 0) > WEIGHT_SUPPORT).length
      if (active > group.effective_count) throw new Error('daily_plan_backfill_constraint_violation')
    }
    for (const pair of decodeExcludedPairs(c, Object.keys(plan.targets))) {
      if ((review.weights[pair[0]] ?? 0) > WEIGHT_SUPPORT && (review.weights[pair[1]] ?? 0) > WEIGHT_SUPPORT)
        throw new Error('daily_plan_backfill_constraint_violation')
    }
  }
  return review
}
export async function verifyDailyReview(plan:L4PortfolioPlan,review:DailyPlanReview) {
  validateDailyReview(plan,review)
  const {checksum,...body}=review
  if (await digest(body)!==checksum) throw new Error('daily_plan_review_checksum')
  return review
}
/** Caps are absolute weights; duplicate delivery is idempotent, not another multiplier. */
export async function sealDailyReview(input:{plan:L4PortfolioPlan;tradeDate:string;contextHash:string;nowMs:number;
  restrictions:RiskRestriction[];previous?:DailyPlanReview}):Promise<DailyPlanReview> {
  const p=validateL4PortfolioPlan(input.plan), previous=input.previous
  if (previous) {
    await verifyDailyReview(p,previous)
    if (previous.tradeDate!==input.tradeDate || previous.contextHash!==input.contextHash)
      throw new Error('daily_plan_identity_changed')
    if (!finite(input.nowMs) || input.nowMs < previous.finalizedAtMs
      || input.nowMs>=Date.parse(input.tradeDate+'T24:00:00+08:00')) throw new Error('daily_plan_revision_time_invalid')
  }
  const weights={...(previous?.weights ?? p.weights)}
  const reasons:Record<string,string[]>=Object.fromEntries(Object.keys(weights).map(s=>[s,[...(previous?.reasons[s]??[])]]))
  for(const cap of input.restrictions) {
    const target=p.targets[cap.symbol]
    const ceiling = previous ? Math.max(target?.weight ?? 0, previous.weights[cap.symbol] ?? 0) : (target?.weight ?? 0)
    if (!target || !finite(cap.maxWeight) || cap.maxWeight<0 || cap.maxWeight>ceiling + 1e-8 || !cap.reason.trim())
      throw new Error('daily_plan_restriction_invalid')
    if (target.locked && cap.maxWeight<target.weight) throw new Error('daily_plan_locked_target')
    weights[cap.symbol]=Math.min(weights[cap.symbol],cap.maxWeight)
    if (!reasons[cap.symbol].includes(cap.reason)) reasons[cap.symbol].push(cap.reason)
  }
  for(const list of Object.values(reasons)) list.sort()
  if(previous && stable(weights)===stable(previous.weights) && stable(reasons)===stable(previous.reasons)) return previous
  const body={schema:'paper-daily-review-v1' as const,tradeDate:input.tradeDate,planId:p.plan_id,contextHash:input.contextHash,
    finalizedAtMs:previous?.finalizedAtMs ?? input.nowMs,weights,reasons,
    revision:previous ? previous.revision+1 : 0,previousHash:previous?.checksum ?? null,
    ...(previous?.backfills?.length ? { backfills: previous.backfills } : {})}
  const review={...body,checksum:await digest(body)}
  return validateDailyReview(p,review)
}

/**
 * board#249 Arm ① + board#998: pure L4 plan in-plan backfill evaluator (owned exclusively by L4 plan / DailyPlanReview;
 * never calls fiveSlotCapitalAllocator.replaceSymbol). When backfillCutoff is null or nowMs < cutoffMs,
 * returns empty transfers/diagnostics (no behavior change). Otherwise enforces risk_limits.buys_halted,
 * fail-closed plan.forbidden_buys presence, excludes plan.forbidden_buys and blockedSymbols while recording
 * excluded counts and reason codes, and transfers unused weight from targets without a first signal to ranked
 * eligible backup candidates in the same plan that already have a first signal, E-hat > roundTripCost,
 * and pass all L4 constraints.
 */
export function evaluateL4InPlanBackfills(input: SelectL4InPlanBackfillsInput): L4BackfillSelectionResult {
  const emptyDiagnostics = (blockedReason: L4BackfillBlockedReason | null = null): L4BackfillSelectionDiagnostics => ({
    blockedReason,
    excludedBackupsCount: 0,
    excludedReasonCounts: {},
    excludedReasonCodes: blockedReason ? [blockedReason] : [],
  })

  if (!input.backfillCutoff) return { transfers: [], diagnostics: emptyDiagnostics(null) }
  const cutoffMs = Date.parse(`${input.tradeDate}T${input.backfillCutoff}:00+08:00`)
  if (!Number.isFinite(cutoffMs) || !Number.isFinite(input.nowMs) || input.nowMs < cutoffMs) {
    return { transfers: [], diagnostics: emptyDiagnostics(null) }
  }
  if (!finite(input.roundTripCost) || input.roundTripCost < 0) {
    return { transfers: [], diagnostics: emptyDiagnostics(null) }
  }

  const plan = validateL4PortfolioPlan(input.plan)
  const review = validateDailyReview(plan, input.review)

  const guardBlockedReason = checkL4BackfillPlanGuard(plan, input.riskLimits)
  if (guardBlockedReason !== null) {
    return { transfers: [], diagnostics: emptyDiagnostics(guardBlockedReason) }
  }

  const alreadyFrom = new Set((review.backfills ?? []).map((b) => b.fromSymbol))
  const alreadyTo = new Set((review.backfills ?? []).map((b) => b.toSymbol))
  const held = input.activePositionSymbols ?? new Set<string>()
  const blocked = input.blockedSymbols ?? new Set<string>()
  const planForbidden = new Set(plan.forbidden_buys!)
  const planForbiddenReasons = plan.forbidden_buy_reasons ?? {}
  const workingWeights: Record<string, number> = { ...review.weights }

  const donors = [...input.donorSymbolsWithoutFirstSignal]
    .filter((sym) => {
      const target = plan.targets[sym]
      const w = workingWeights[sym] ?? 0
      return Boolean(target && !target.locked && target.current_weight === 0 && w > WEIGHT_SUPPORT && !held.has(sym) && !alreadyFrom.has(sym))
    })
    .sort((a, b) => (workingWeights[b] - workingWeights[a]) || a.localeCompare(b))
  if (donors.length === 0) return { transfers: [], diagnostics: emptyDiagnostics(null) }

  let excludedBackupsCount = 0
  const rawExcludedReasonCounts: Record<string, number> = {}
  const backups: [string, L4PortfolioPlan['targets'][string]][] = []
  for (const [sym, t] of Object.entries(plan.targets)) {
    if (
      t.locked
      || t.current_weight !== 0
      || t.weight > WEIGHT_SUPPORT
      || (workingWeights[sym] ?? 0) > WEIGHT_SUPPORT
      || held.has(sym)
      || alreadyTo.has(sym)
      || !finite(t.expected_return_gross)
      || (t.expected_return_gross as number) <= input.roundTripCost
    ) {
      continue
    }
    const isPlanForbidden = planForbidden.has(sym)
    const isRuntimeBlocked = blocked.has(sym)
    if (isPlanForbidden || isRuntimeBlocked) {
      const rawReason = isPlanForbidden ? planForbiddenReasons[sym] : undefined
      const reasonCode = typeof rawReason === 'string' && rawReason.trim().length > 0
        ? rawReason.trim()
        : (isPlanForbidden ? 'plan_forbidden_buy' : 'execution_blocked')
      excludedBackupsCount += 1
      rawExcludedReasonCounts[reasonCode] = (rawExcludedReasonCounts[reasonCode] ?? 0) + 1
      continue
    }
    if (!input.candidatesWithFirstSignal.has(sym)) continue
    backups.push([sym, t])
  }
  const excludedReasonCodes = Object.keys(rawExcludedReasonCounts).sort()
  const excludedReasonCounts: Record<string, number> = Object.fromEntries(
    excludedReasonCodes.map((code) => [code, rawExcludedReasonCounts[code]]),
  )
  const diagnostics: L4BackfillSelectionDiagnostics = {
    blockedReason: null,
    excludedBackupsCount,
    excludedReasonCounts,
    excludedReasonCodes,
  }

  backups.sort((a, b) => ((b[1].expected_return_gross as number) - (a[1].expected_return_gross as number)) || a[0].localeCompare(b[0]))
  if (backups.length === 0) return { transfers: [], diagnostics }

  const c = plan.constraints
  const excludedPairNeighbors = new Map<string, Set<string>>()
  for (const [a, b] of decodeExcludedPairs(c, Object.keys(plan.targets))) {
    let sa = excludedPairNeighbors.get(a)
    if (!sa) { sa = new Set<string>(); excludedPairNeighbors.set(a, sa) }
    sa.add(b)
    let sb = excludedPairNeighbors.get(b)
    if (!sb) { sb = new Set<string>(); excludedPairNeighbors.set(b, sb) }
    sb.add(a)
  }
  const lockedExposure = Object.values(plan.targets).reduce((acc, t) => acc + (t.locked ? t.current_weight : 0), 0)
  const maxAllowedPositions = Math.min(c.max_positions ?? Infinity, input.maxPositions ?? Infinity)
  const usedBackups = new Set<string>()
  const transfers: PlanBackfillTransfer[] = []

  for (const donor of donors) {
    const donorWeight = workingWeights[donor]
    for (const [cand, candTarget] of backups) {
      if (usedBackups.has(cand)) continue
      const nameCap = Math.min(c.name_cap, c.name_caps?.[cand] ?? 1)
      const transferWeight = Math.min(donorWeight, nameCap)
      if (transferWeight <= WEIGHT_SUPPORT || transferWeight < c.min_weight - 1e-8) continue

      const candidateWeights = { ...workingWeights, [donor]: 0, [cand]: transferWeight }
      const totalExposure = Object.values(candidateWeights).reduce((acc, w) => acc + w, 0)
      if (totalExposure > Math.max(c.exposure_cap, lockedExposure) + 1e-8) continue

      const activeNames = new Set<string>([
        ...held,
        ...Object.entries(candidateWeights).filter(([, w]) => w > WEIGHT_SUPPORT).map(([s]) => s),
      ])
      if (activeNames.size > maxAllowedPositions) continue

      const exposureGroupFail = Object.values(c.exposure_groups ?? {}).some((group) =>
        exposureGroupViolated(group, candidateWeights, cand),
      )
      if (exposureGroupFail) continue

      const membershipGroupFail = Object.values(c.membership_groups ?? {}).some((group) =>
        group.symbols.includes(cand)
        && group.symbols.filter((s) => (candidateWeights[s] ?? 0) > WEIGHT_SUPPORT || held.has(s)).length > group.effective_count,
      )
      if (membershipGroupFail) continue

      const neighbors = excludedPairNeighbors.get(cand)
      let excludedPairFail = false
      if (neighbors) {
        for (const other of neighbors) {
          if ((candidateWeights[other] ?? 0) > WEIGHT_SUPPORT || held.has(other)) {
            excludedPairFail = true
            break
          }
        }
      }
      if (excludedPairFail) continue

      workingWeights[donor] = 0
      workingWeights[cand] = transferWeight
      usedBackups.add(cand)
      transfers.push({
        fromSymbol: donor,
        toSymbol: cand,
        weight: transferWeight,
        cutoff: input.backfillCutoff,
        atMs: input.nowMs,
        expectedReturnGross: candTarget.expected_return_gross as number,
        roundTripCost: input.roundTripCost,
      })
      break
    }
  }
  return { transfers, diagnostics }
}

/**
 * board#249 Arm ① + board#998: pure L4 plan in-plan backfill selector returning transfers only.
 * Shared single-owner entrypoint used by both live execution and OPB replay.
 */
export function selectL4InPlanBackfills(input: SelectL4InPlanBackfillsInput): PlanBackfillTransfer[] {
  return evaluateL4InPlanBackfills(input).transfers
}

/** Seal a new DailyPlanReview revision applying validated L4 in-plan backfill transfers. */
export async function applyBackfillsToDailyReview(input: {
  plan: L4PortfolioPlan
  previous: DailyPlanReview
  tradeDate: string
  nowMs: number
  transfers: PlanBackfillTransfer[]
}): Promise<DailyPlanReview> {
  const p = validateL4PortfolioPlan(input.plan)
  const previous = await verifyDailyReview(p, input.previous)
  if (input.transfers.length === 0) return previous
  if (previous.tradeDate !== input.tradeDate) throw new Error('daily_plan_identity_changed')
  if (!finite(input.nowMs) || input.nowMs < previous.finalizedAtMs || input.nowMs >= Date.parse(input.tradeDate + 'T24:00:00+08:00'))
    throw new Error('daily_plan_revision_time_invalid')

  const weights = { ...previous.weights }
  const reasons: Record<string, string[]> = Object.fromEntries(
    Object.keys(weights).map((s) => [s, [...(previous.reasons[s] ?? [])]]),
  )
  for (const t of input.transfers) {
    if (weights[t.fromSymbol] <= WEIGHT_SUPPORT || weights[t.toSymbol] > WEIGHT_SUPPORT || t.weight > weights[t.fromSymbol] + 1e-8)
      throw new Error('daily_plan_backfill_invalid')
    weights[t.fromSymbol] = 0
    weights[t.toSymbol] = t.weight
    const outReason = `in_plan_backfill_out:${t.toSymbol}`
    const inReason = `in_plan_backfill_in:${t.fromSymbol}`
    if (!reasons[t.fromSymbol].includes(outReason)) reasons[t.fromSymbol].push(outReason)
    if (!reasons[t.toSymbol].includes(inReason)) reasons[t.toSymbol].push(inReason)
  }
  for (const list of Object.values(reasons)) list.sort()
  const backfills = [...(previous.backfills ?? []), ...input.transfers]
  const body = {
    schema: 'paper-daily-review-v1' as const,
    tradeDate: previous.tradeDate,
    planId: p.plan_id,
    contextHash: previous.contextHash,
    finalizedAtMs: previous.finalizedAtMs,
    weights,
    reasons,
    revision: previous.revision + 1,
    previousHash: previous.checksum,
    backfills,
  }
  const review = { ...body, checksum: await digest(body) }
  return validateDailyReview(p, review)
}

/** Raw optimizer plan is retained; consumers use this target only for execution. */
export function reviewedTarget(plan:L4PortfolioPlan,review:DailyPlanReview,symbol:string) {
  validateDailyReview(plan,review)
  const target=plan.targets[symbol]
  return !target ? null : {...target,weight:review.weights[symbol]}
}

export async function persistDailyReview(db:D1Database,plan:L4PortfolioPlan,review:DailyPlanReview, nowMs=paperExecutionNow()) {
  await verifyDailyReview(plan,review)
  const payload=JSON.stringify(review)
  return await withDomainTransaction(
    db,
    'paper',
    [paperAccountHeadLock(plan.account_id)],
    async () => {
  if(review.revision===0) {
    const existing=await db.prepare('SELECT checksum FROM paper_daily_plan_heads_v1 WHERE account_id=? AND trade_date=?')
      .bind(plan.account_id,review.tradeDate).first<{checksum:string}>()
    // An old sealed object cannot be first-published after the cutoff.
    if (existing?.checksum!==review.checksum && (!finite(nowMs) || nowMs<review.finalizedAtMs
      || nowMs>=premarketPublicationCutoff(review.tradeDate))) throw new Error('daily_plan_publication_cutoff')
    await db.batch([
      db.prepare(`INSERT INTO paper_daily_plan_reviews_v1(account_id,trade_date,checksum,plan_id,previous_hash,revision,payload_json)
        VALUES(?,?,?,?,NULL,0,?) ON CONFLICT(account_id,trade_date,checksum) DO NOTHING`)
        .bind(plan.account_id,review.tradeDate,review.checksum,review.planId,payload),
      db.prepare(`INSERT INTO paper_daily_plan_heads_v1(account_id,trade_date,checksum,plan_id)
        SELECT ?,?,?,? WHERE NOT EXISTS(SELECT 1 FROM paper_order_intents WHERE account_id=? AND status='running')
        ON CONFLICT(account_id,trade_date) DO NOTHING`)
        .bind(plan.account_id,review.tradeDate,review.checksum,review.planId,plan.account_id),
    ])
  } else {
    const parent=await db.prepare(`SELECT r.payload_json FROM paper_daily_plan_heads_v1 h
      JOIN paper_daily_plan_reviews_v1 r ON r.account_id=h.account_id AND r.trade_date=h.trade_date AND r.checksum=h.checksum
      WHERE h.account_id=? AND h.trade_date=?`).bind(plan.account_id,review.tradeDate).first<{payload_json:string}>()
    if(!parent) throw new Error('daily_plan_parent_missing')
    const old=await verifyDailyReview(plan,JSON.parse(parent.payload_json))
    if(old.checksum===review.checksum) return review
    const oldBackfills = old.backfills ?? []
    const newBackfills = review.backfills ?? []
    if (newBackfills.length < oldBackfills.length || oldBackfills.some((b, idx) => stable(b) !== stable(newBackfills[idx])))
      throw new Error('daily_plan_revision_conflict')
    const newlyBackfilledWeight = new Map<string, number>()
    for (const b of newBackfills.slice(oldBackfills.length)) {
      if ((old.weights[b.fromSymbol] ?? 0) <= WEIGHT_SUPPORT || review.weights[b.fromSymbol] !== 0 || b.weight > old.weights[b.fromSymbol] + 1e-8)
        throw new Error('daily_plan_revision_conflict')
      newlyBackfilledWeight.set(b.toSymbol, b.weight)
    }
    if(old.checksum!==review.previousHash || review.revision!==old.revision+1 || old.contextHash!==review.contextHash
      || old.finalizedAtMs!==review.finalizedAtMs
      || Object.keys(old.weights).some(s=>review.weights[s]>(newlyBackfilledWeight.has(s) ? newlyBackfilledWeight.get(s)! : old.weights[s]) + 1e-8
        || old.reasons[s].some(reason=>!review.reasons[s].includes(reason)))) throw new Error('daily_plan_revision_conflict')
    await db.batch([
      db.prepare(`INSERT INTO paper_daily_plan_reviews_v1(account_id,trade_date,checksum,plan_id,previous_hash,revision,payload_json)
        SELECT ?,?,?,?,?,?,? WHERE EXISTS(SELECT 1 FROM paper_daily_plan_heads_v1 WHERE account_id=? AND trade_date=? AND checksum=?)
        ON CONFLICT(account_id,trade_date,checksum) DO NOTHING`)
        .bind(plan.account_id,review.tradeDate,review.checksum,review.planId,review.previousHash,review.revision,payload,
          plan.account_id,review.tradeDate,review.previousHash),
      db.prepare(`UPDATE paper_daily_plan_heads_v1 SET checksum=? WHERE account_id=? AND trade_date=? AND checksum=?
        AND EXISTS(SELECT 1 FROM paper_daily_plan_reviews_v1 WHERE account_id=? AND trade_date=? AND checksum=? AND payload_json=?)
        AND NOT EXISTS(SELECT 1 FROM paper_order_intents WHERE account_id=? AND status='running')`)
        .bind(review.checksum,plan.account_id,review.tradeDate,review.previousHash,plan.account_id,review.tradeDate,review.checksum,payload,plan.account_id),
    ])
  }
  const head=await db.prepare(`SELECT checksum,plan_id FROM paper_daily_plan_heads_v1 WHERE account_id=? AND trade_date=?`)
    .bind(plan.account_id,review.tradeDate).first<{checksum:string;plan_id:string}>()
  if(head?.checksum!==review.checksum || head.plan_id!==review.planId) throw new Error('daily_plan_already_frozen_or_raced')
  const saved=await db.prepare(`SELECT payload_json FROM paper_daily_plan_reviews_v1 WHERE account_id=? AND trade_date=? AND checksum=?`)
    .bind(plan.account_id,review.tradeDate,review.checksum).first<{payload_json:string}>()
  if(saved?.payload_json!==payload) throw new Error('daily_plan_immutable_conflict')
  return review
    },
    { onLockTimeout: 'fail_fast' },
  )
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG transaction writing `paper.paper_daily_plan_reviews_v1` / `paper.paper_daily_plan_heads_v1`
// MUST execute `PAPER_DAILY_PLAN_LOCK_TIMEOUT_PG_SQL` and `PAPER_DAILY_PLAN_HEAD_FOR_UPDATE_PG_SQL`
// as standalone first statements (fail closed if 0 rows) and re-read head checksum inside the lock.
export const PAPER_DAILY_PLAN_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_DAILY_PLAN_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PAPER_DAILY_PLAN_HEAD_CHECKSUM_PG_SQL =
  'SELECT checksum FROM paper.paper_daily_plan_heads_v1 WHERE account_id = $1 AND trade_date = $2'

export const PAPER_DAILY_PLAN_INSERT_INITIAL_REVIEW_PG_SQL =
  'INSERT INTO paper.paper_daily_plan_reviews_v1 ' +
  '(account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json) ' +
  'VALUES ($1, $2, $3, $4, NULL, 0, $5) ON CONFLICT (account_id, trade_date, checksum) DO NOTHING'

export const PAPER_DAILY_PLAN_INSERT_INITIAL_HEAD_PG_SQL = `INSERT INTO paper.paper_daily_plan_heads_v1
  (account_id, trade_date, checksum, plan_id)
  SELECT $1, $2, $3, $4
  WHERE NOT EXISTS (SELECT 1 FROM paper.paper_order_intents WHERE account_id = $5 AND status = 'running')
  ON CONFLICT (account_id, trade_date) DO NOTHING`

export const PAPER_DAILY_PLAN_READ_HEAD_REVIEW_PAYLOAD_PG_SQL =
  'SELECT r.payload_json FROM paper.paper_daily_plan_heads_v1 h ' +
  'JOIN paper.paper_daily_plan_reviews_v1 r ' +
  'ON r.account_id = h.account_id AND r.trade_date = h.trade_date AND r.checksum = h.checksum ' +
  'WHERE h.account_id = $1 AND h.trade_date = $2'

export const PAPER_DAILY_PLAN_INSERT_REVISION_REVIEW_PG_SQL = `INSERT INTO paper.paper_daily_plan_reviews_v1
  (account_id, trade_date, checksum, plan_id, previous_hash, revision, payload_json)
  SELECT $1, $2, $3, $4, $5, $6, $7
  WHERE EXISTS (
    SELECT 1 FROM paper.paper_daily_plan_heads_v1
    WHERE account_id = $8 AND trade_date = $9 AND checksum = $10
  )
  ON CONFLICT (account_id, trade_date, checksum) DO NOTHING`

export const PAPER_DAILY_PLAN_CAS_ADVANCE_HEAD_PG_SQL = `UPDATE paper.paper_daily_plan_heads_v1
  SET checksum = $1
  WHERE account_id = $2 AND trade_date = $3 AND checksum = $4
    AND EXISTS (
      SELECT 1 FROM paper.paper_daily_plan_reviews_v1
      WHERE account_id = $5 AND trade_date = $6 AND checksum = $7 AND payload_json = $8
    )
    AND NOT EXISTS (SELECT 1 FROM paper.paper_order_intents WHERE account_id = $9 AND status = 'running')`

export const PAPER_DAILY_PLAN_HEAD_CHECKSUM_AND_PLAN_PG_SQL =
  'SELECT checksum, plan_id FROM paper.paper_daily_plan_heads_v1 WHERE account_id = $1 AND trade_date = $2'

export const PAPER_DAILY_PLAN_REVIEW_PAYLOAD_BY_CHECKSUM_PG_SQL =
  'SELECT payload_json FROM paper.paper_daily_plan_reviews_v1 WHERE account_id = $1 AND trade_date = $2 AND checksum = $3'
