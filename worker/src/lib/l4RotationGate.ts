import type { Bindings } from '../types'
import { isSymbolExposureGroup, type L4PortfolioPlan, type L4SymbolExposureGroup } from './l4PortfolioPlan'
import {
  executionQuoteMaxAgeMs,
  l4EntryDeadlineMs,
  l5MinDepthLevels,
  resolveL4RotationConfig,
  resolveSwingEntryConfig,
  type TradingConfig,
} from './tradingConfig'
import { quoteQualityFromL5 } from './finlabL5MarketData'
import { shioajiBookObservation, validatedBookL5 } from './paperExecutionBook'
import {
  isTradingRestrictionEvidenceComplete,
  loadConsecutiveAttentionSymbols,
  loadTradingRestrictionBuckets,
  notifyTradingRestrictionEvidenceIncomplete,
} from './tradingRestrictions'
import { isOnCooldown, listActiveCooldownSymbols } from './postExit'
import type { CircuitBreakerState } from './riskTypes'
import { paperAccountId,paperExecutionNow } from './paperExecutionScope'
import { paperDomainDatabase } from './paperDomainDatabase'
import { databaseForDataDomain } from './dataDomainRegistry'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { createSwingEntryAssessor } from './paperSwingAssessment'
import { swingExecutionAuthorization } from './paperSwingExecution'
import { batchGetExecutionOrderbooks,batchGetIntradayOHLC,isCallAuctionDiagnosticText,type IntradayOHLC } from './paperIntradayData'
import { executionBookQuoteAgeMs,executionBookSourceFromLotType,type ExecutionBookSource } from './executionBookTiming'
import { resolveAuthoritativeBuyExecutionSnapshot } from './authoritativeExecutionSnapshot'
import { matchPaperOrderAgainstAuthoritativeDepth } from './paperOrderBookMatcher'
import { normalizeTwLimitPrice } from './twMarketRules'
import { loadMarketPriceHistoryBySymbols } from './stockIdentityMarketBridge'
import { assessPositionCorrelation, loadCanonicalCorrelationPriceRows } from './positionRiskDistribution'
import {
  correlationHoldingSymbolsForRotationGate,
  evaluateCorrelatedFullExitTrigger,
} from './l4CorrelatedExitGuard'
import { validateOrder } from './validateOrder'
import { getRiskConfig } from './riskConfig'
import { getAvailableCash, getSettlementDate } from './dateUtils'
import { calcCommission, calcTax } from './paperTradeMath'
import { riskNameCap } from './riskPositionSizing'
import { readL4EntryCappedCompletion,readL4EntryContinuation } from './l4EntryContinuation'
import { parseSellOrderNote as parsePaperOrderNote } from './paperOrderAccounting'
import { l4ExecutionTargetValue, minOrderTopUpBudget } from './l4PortfolioPlan'

export type RotationSkipStage =
  | 'replacement_entry_not_allowed'
  | 'kill_switch'
  | 'no_pending_candidate'
  | 'already_held_no_continuation'
  | 'position_or_order_cap'
  | 'sector_cap'
  | 'board_book_unavailable'
  | 'board_book_unavailable_odd_lot_fallback_failed'
  | 'odd_lot_book_unavailable'
  | 'no_entry_authorization'
  | 'authorization_expired'
  | 'below_min_position_value'
  | 'above_max_buy_price'
  | 'zero_target_shares'
  | 'board_snapshot_not_ready'
  | 'odd_lot_snapshot_not_ready'
  | 'correlation_blocked'
  | 'order_validation_rejected'
  | 'board_fresh_book_unavailable'
  | 'odd_lot_fresh_book_unavailable'
  | 'board_fresh_snapshot_not_ready'
  | 'odd_lot_fresh_snapshot_not_ready'
  | 'no_matchable_depth'
  | 'restricted_hard_blocked'
  | 'forbidden_buy'
  | 'consecutive_attention_excluded'
  | 'simtrade_or_call_auction'
  | 'l4_hard_risk_veto'
  | 'l5_quality_veto'

export interface RotationCandidateEvidence {
  grossCredit:number
  preparedGross:number
  validUntilMs?:number
  book_source?:ExecutionBookSource|null
  signal_book_source?:ExecutionBookSource|null
  quote_age_ms?:number|null
  skip_stage?:RotationSkipStage|null
}
export function summarizeRotationGateBookTelemetry(
  evidence?: Record<string, RotationCandidateEvidence>,
): {
  book_source: ExecutionBookSource | null
  signal_book_source: ExecutionBookSource | null
  quote_age_ms: number | null
  skip_stage: RotationSkipStage | null
} {
  if (!evidence) return { book_source: null, signal_book_source: null, quote_age_ms: null, skip_stage: null }
  const entries = Object.values(evidence)
  const observed = entries.filter((e) => e.book_source != null)
  const sources = [...new Set(observed.map((e) => e.book_source!))]
  const signalSources = [...new Set(entries.map((e) => e.signal_book_source).filter((s): s is ExecutionBookSource => s != null))]
  const skipStages = [...new Set(entries.map((e) => e.skip_stage).filter((s): s is RotationSkipStage => s != null))]
  return {
    book_source: sources.length === 1 ? sources[0] : null,
    signal_book_source: signalSources.length === 1 ? signalSources[0] : null,
    quote_age_ms: observed.length === 1 ? (observed[0].quote_age_ms ?? null) : null,
    skip_stage: skipStages.length === 1 ? skipStages[0] : null,
  }
}

export interface L4RotationReplacementSizingInput {
  plan: Pick<L4PortfolioPlan, 'nav_at_decision' | 'constraints'>
  targetWeight: number
  nav: number
  afterValue: number
  availableCash: number
  dailyBuyLimit: number
  dailySpent: number
  groupBudget: number[]
  heldShares: number
  lastPrice: number
  askPrice: number | null | undefined
  configuredSingleNameCap: number
  greenTargetExposure: number
  targetExposurePct: number | null | undefined
  halt: boolean
  newBuyNameScale?: number | null
  minPositionValue: number
  commissionRate: number
  minCommission: number
  continuationRemainingShares?: number | null
}

/**
 * Pure replacement-leg budget & share simulation shared by checkL4RotationGate and parity tests (board#741 v1.2).
 * Uses the exact same `l4ExecutionTargetValue` and `minOrderTopUpBudget` helpers as `paperEntryTasks.ts`.
 */
export function simulateL4RotationReplacementSizing(input: L4RotationReplacementSizingInput): {
  nameCap: number
  targetValue: number
  budget: number
  headroom: number
  quantity: number
  lotType: 'board_lot' | 'odd_lot'
  executableShares: number
} {
  const minPositionValue = input.minPositionValue
  const nameCap = riskNameCap({
    configuredSingleNameCap: input.configuredSingleNameCap,
    greenTargetExposure: input.greenTargetExposure,
    totalExposure: input.targetExposurePct,
    halt: input.halt,
    newBuyScale: input.newBuyNameScale ?? 1,
    newBuyMinValue: { minPositionValue, nav: input.nav },
  })
  const targetValue = l4ExecutionTargetValue({
    plan: input.plan,
    target: { weight: input.targetWeight },
    nav: input.nav,
    nameCap,
    hardNameCap: input.configuredSingleNameCap,
    minPositionValue,
  })
  const accountRoom = [
    ...input.groupBudget,
    Math.min(input.plan.constraints.exposure_cap, input.targetExposurePct ?? 0) * input.nav - input.afterValue,
    (input.availableCash - input.minCommission) / (1 + input.commissionRate),
    (input.dailyBuyLimit - input.dailySpent - input.minCommission) / (1 + input.commissionRate),
  ]
  const heldValue = input.heldShares * input.lastPrice
  const rawBudget = Math.min(targetValue - heldValue, ...accountRoom)
  const headroom = input.configuredSingleNameCap >= 0
    ? Math.max(0, Math.min(input.configuredSingleNameCap * input.nav - heldValue, ...accountRoom))
    : 0
  const ask = input.askPrice != null && input.askPrice > 0 ? input.askPrice : null
  const isNewBuy = input.heldShares <= 0 && input.continuationRemainingShares == null
  const budget = isNewBuy && ask != null
    ? minOrderTopUpBudget({ budget: rawBudget, minPositionValue, limitPrice: ask, askPrice: ask, headroom })
    : rawBudget
  let quantity = ask != null ? Math.floor(budget / ask) : 0
  if (input.continuationRemainingShares != null) quantity = Math.min(quantity, input.continuationRemainingShares)
  const oddLotOnly = input.continuationRemainingShares != null && input.continuationRemainingShares < 1000
  const lotType: 'board_lot' | 'odd_lot' = oddLotOnly || quantity < 1000 ? 'odd_lot' : 'board_lot'
  const executableShares = (!input.heldShares && budget < minPositionValue) || quantity < 1
    ? 0
    : lotType === 'board_lot'
      ? Math.floor(quantity / 1000) * 1000
      : Math.min(999, quantity)
  return { nameCap, targetValue, budget, headroom, quantity, lotType, executableShares }
}
/** Fraction in [0, 1] of sealed rotation credits covered by confirmed fills plus unexpired prepared buys. */
export function rotationCreditCoverage(
  credits:Array<{symbol:string;credit_start:number;credit_end:number}>,
  evidence:Record<string,RotationCandidateEvidence>,
  nowMs:number,
): number {
  if(!credits.length) return 0
  let total=0, covered=0
  for(const c of credits) {
    const span=c.credit_end-c.credit_start
    if(!(span>0)) continue
    total+=span
    const e=evidence[c.symbol]
    if(!e) continue
    const avail=e.grossCredit+(e.validUntilMs!=null && nowMs<e.validUntilMs ? e.preparedGross : 0)
    covered+=Math.max(0,Math.min(avail-c.credit_start,span))
  }
  return total>0 ? Math.max(0,Math.min(1,covered/total)) : 0
}
/** Credits are disjoint and sealed. One completed replacement is not an unlimited sell grant. */
export function rotationCreditsSatisfied(credits:Array<{symbol:string;credit_start:number;credit_end:number}>,evidence:Record<string,RotationCandidateEvidence>,nowMs:number) {
  return credits.length>0 && rotationCreditCoverage(credits,evidence,nowMs)>=1-1e-9
}

export interface PooledRotationAllocationItem {
  leg: string
  amount: number
}

export interface PooledRotationRuleAllocation {
  incumbent: string
  quota: number
  primaryCoverage: number
  pooled: PooledRotationAllocationItem[]
  pooledAmount: number
  totalCoverage: number
}

export interface L4RotationGateResult {
  satisfied: boolean
  coverage: number
  reason: string
  validUntilMs?: number
  evidence?: Record<string, RotationCandidateEvidence>
  pooled?: PooledRotationAllocationItem[]
  pooled_enabled?: boolean
}

/** Indexed query for same-day buy fills (hits idx_paper_orders_account_side_created; 0 SCAN). */
export const POOLED_ROTATION_ORDERS_SQL = `SELECT symbol,shares,price,note FROM paper_orders WHERE account_id=? AND side='buy' AND created_at>=? AND created_at<? ORDER BY id`

/** Indexed query for recent simtrade / call-auction / hard-veto events (hits idx_paper_execution_events_symbol; 0 SCAN). */
export const RECENT_SIMTRADE_OR_VETO_SQL = `SELECT account_id,trade_date,event_type,reason,detail_json,created_at FROM paper_execution_events WHERE symbol=? AND created_at>=? AND trade_date=? ORDER BY created_at DESC LIMIT 100`

/**
 * board#802 (v1.2 R2, CR F10 / SA Ruling): load today's active intraday forbidden_buys set
 * from KV post-exit cooldowns + non-expired l4_replan_outbox_v1 vetoes for this plan's
 * signal_date (matching l4AccountContext.ts:75-78). Fail-open on transient DB/KV error.
 */
export async function loadIntradayRotationForbiddenBuys(
  env: Bindings,
  plan: L4PortfolioPlan | null,
): Promise<Set<string>> {
  const out = new Set<string>()
  if (!plan) return out
  try {
    if (env.KV) {
      for (const sym of await listActiveCooldownSymbols(env.KV)) {
        const clean = String(sym ?? '').trim().toUpperCase()
        if (clean) out.add(clean)
      }
    }
  } catch {
    // fail-open
  }
  try {
    const { results } = await paperDomainDatabase(env).prepare(
      "SELECT o.request_json FROM l4_replan_outbox_v1 o JOIN l4_portfolio_plans_v1 p ON p.plan_id=o.source_plan_id WHERE p.signal_date=? AND o.status<>'expired'",
    ).bind(plan.signal_date).all<{ request_json: string }>()
    for (const row of results ?? []) {
      try {
        const parsed = JSON.parse(row.request_json) as { veto_symbols?: unknown }
        if (Array.isArray(parsed.veto_symbols)) {
          for (const sym of parsed.veto_symbols) {
            const clean = String(sym ?? '').trim().toUpperCase()
            if (clean) out.add(clean)
          }
        }
      } catch {
        // ignore malformed row
      }
    }
  } catch {
    // fail-open
  }
  return out
}

function isSimtradeDiagOrText(value: unknown): boolean {
  return isCallAuctionDiagnosticText(value)
}

function optionalPositiveEnvNum(raw: unknown, fallback: number): number {
  const n = Number(raw)
  return Number.isFinite(n) && n > 0 ? n : fallback
}

type ExitRule = NonNullable<L4PortfolioPlan['sealed_execution']>['exit_rules'][string]

function compareAscii(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0
}

/**
 * board#802 (Wei 12/21 AQ, A2 + v1.2 R3): deterministic ordered set of same-plan buy legs eligible
 * to contribute excess confirmed fills to the shared rotation pool.
 *
 * Includes every symbol with active review/plan target weight > current_weight PLUS every in-plan
 * backfill destination (`plan.execution_review.backfills[].toSymbol`), minus any `excludedLegs`
 * (e.g. R1 effective disposition stocks, R3 >= N consecutive attention stocks), deduplicated and
 * sorted by `expected_return_gross` DESC (non-finite last), tie-break `symbol` ASC.
 */
export function pooledRotationLegSymbols(
  plan: L4PortfolioPlan,
  excludedLegs?: ReadonlySet<string>,
): string[] {
  const reviewWeights = plan.execution_review?.weights ?? plan.weights ?? {}
  const legs = new Set<string>()
  for (const [sym, rawWeight] of Object.entries(reviewWeights)) {
    if (excludedLegs?.has(sym)) continue
    const targetWeight = Number(rawWeight ?? 0)
    const currentWeight = Number(plan.targets?.[sym]?.current_weight ?? 0)
    if (Number.isFinite(targetWeight) && targetWeight > (Number.isFinite(currentWeight) ? currentWeight : 0) + 1e-12) {
      legs.add(sym)
    }
  }
  for (const backfill of plan.execution_review?.backfills ?? []) {
    if (backfill?.toSymbol && !excludedLegs?.has(backfill.toSymbol)) legs.add(backfill.toSymbol)
  }
  return [...legs].sort((a, b) => {
    const ea = plan.targets?.[a]?.expected_return_gross
    const eb = plan.targets?.[b]?.expected_return_gross
    const fa = typeof ea === 'number' && Number.isFinite(ea)
    const fb = typeof eb === 'number' && Number.isFinite(eb)
    if (fa && fb && ea !== eb) return eb - ea
    if (fa !== fb) return fa ? -1 : 1
    return compareAscii(a, b)
  })
}

/**
 * board#802 (Wei 12/21 AQ, A2): pure, deterministic, clock-free pooled rotation allocation across
 * all `selected_ready_or_filled` exit rules of the same plan using CONFIRMED buy fills only.
 *
 * Semantics:
 * - Each leg's pool contribution is `max(0, confirmedFill(leg) - maxSealedCreditEndAcrossAllRules(leg))`,
 *   preventing double-counting with primary sealed credits.
 * - Exit rules are processed in ascending incumbent `expected_return_gross` order (worst incumbent exits
 *   first; tie-break `symbol` ASC) and draw from legs sorted by `expected_return_gross` DESC (`symbol` ASC).
 * - Guarantees `sum(allocated across all rules) <= sum(remaining pool across all legs)` and order-invariant
 *   results regardless of which incumbent invokes `checkL4RotationGate`.
 * - Conservative notes (CR S3 / S4):
 *   (S3) An incumbent that already exited earlier (e.g. via hard stop) still retains its sealed rule slot
 *        during pure deterministic recomputation, which is conservative (may release later rules slightly
 *        later, never over-releases).
 *   (S4) Add-on fills on positions held prior to today (`entry_date !== date`) contribute 0 confirmed fill
 *        credit in `checkL4RotationGate`, matching existing primary-leg `entry_date === date` semantics.
 *
 * Stress-scenario note (SPEC §5 A2 / T1): `ml-controller/services/l4_portfolio_execution.py` sealed stress
 * scenarios model only each rule's primary bound leg credits without pooled fallback, so under pooled
 * fallback the controller stress model slightly underestimates conditional exit release capacity while
 * keeping `allocator_runtime_source_identity` and OPB context untouched.
 */
export function pooledRotationAllocation(
  plan: L4PortfolioPlan,
  rules: Record<string, ExitRule>,
  fillsByLeg: Record<string, number>,
  options?: { excludedLegs?: ReadonlySet<string> },
): Record<string, PooledRotationRuleAllocation> {
  const conditionalEntries = Object.entries(rules).filter(
    ([, r]) => r != null && r.mode === 'selected_ready_or_filled' && Array.isArray(r.credits) && r.credits.length > 0,
  )
  const pooledLegs = pooledRotationLegSymbols(plan, options?.excludedLegs)

  const maxSealedEndByLeg: Record<string, number> = {}
  for (const [, r] of conditionalEntries) {
    for (const c of r.credits!) {
      if (Number.isFinite(c.credit_end)) {
        maxSealedEndByLeg[c.symbol] = Math.max(maxSealedEndByLeg[c.symbol] ?? 0, c.credit_end)
      }
    }
  }

  const remainingByLeg: Record<string, number> = {}
  for (const leg of pooledLegs) {
    const rawFill = Number(fillsByLeg[leg] ?? 0)
    const confirmedFill = Number.isFinite(rawFill) && rawFill > 0 ? rawFill : 0
    const reserved = maxSealedEndByLeg[leg] ?? 0
    remainingByLeg[leg] = Math.max(0, confirmedFill - reserved)
  }

  const fillsOnlyEvidence: Record<string, RotationCandidateEvidence> = {}
  for (const [sym, rawFill] of Object.entries(fillsByLeg)) {
    const confirmedFill = Number.isFinite(rawFill) && rawFill > 0 ? rawFill : 0
    fillsOnlyEvidence[sym] = { grossCredit: confirmedFill, preparedGross: 0 }
  }

  conditionalEntries.sort(([symA], [symB]) => {
    const ea = plan.targets?.[symA]?.expected_return_gross
    const eb = plan.targets?.[symB]?.expected_return_gross
    const fa = typeof ea === 'number' && Number.isFinite(ea)
    const fb = typeof eb === 'number' && Number.isFinite(eb)
    if (fa && fb && ea !== eb) return ea - eb
    if (fa !== fb) return fa ? -1 : 1
    return compareAscii(symA, symB)
  })

  const out: Record<string, PooledRotationRuleAllocation> = {}
  for (const [incumbent, r] of conditionalEntries) {
    const quota = r.credits!.reduce((sum, c) => sum + Math.max(0, c.credit_end - c.credit_start), 0)
    const primaryCoverage = rotationCreditCoverage(r.credits!, fillsOnlyEvidence, 0)
    let deficit = quota > 0 ? Math.max(0, (1 - primaryCoverage) * quota) : 0
    const pooled: PooledRotationAllocationItem[] = []
    for (const leg of pooledLegs) {
      if (deficit <= 1e-9) break
      const avail = remainingByLeg[leg] ?? 0
      if (avail <= 1e-9) continue
      const take = Math.min(deficit, avail)
      remainingByLeg[leg] = Math.max(0, avail - take)
      deficit -= take
      pooled.push({ leg, amount: take })
    }
    const pooledAmount = pooled.reduce((sum, item) => sum + item.amount, 0)
    const totalCoverage = quota > 0 ? Math.min(1, primaryCoverage + pooledAmount / quota) : primaryCoverage
    out[incumbent] = {
      incumbent,
      quota,
      primaryCoverage,
      pooled,
      pooledAmount,
      totalCoverage,
    }
  }
  return out
}

function trimPooledToDeficit(
  items: PooledRotationAllocationItem[],
  maxDeficit: number,
): PooledRotationAllocationItem[] {
  if (!(maxDeficit > 1e-9) || items.length === 0) return []
  const trimmed: PooledRotationAllocationItem[] = []
  let rem = maxDeficit
  for (const item of items) {
    if (rem <= 1e-9) break
    const take = Math.min(rem, item.amount)
    if (take > 1e-9) {
      trimmed.push({ leg: item.leg, amount: take })
      rem -= take
    }
  }
  return trimmed
}

/** Check only preselected legs. This does NOT optimize, create an order, or find a replacement. */
export async function checkL4RotationGate(env:Bindings,input:{plan:L4PortfolioPlan;symbol:string;reduceShares:number;
  positions:any[];prices:Map<string,number>;nav:number;cfg:TradingConfig;risk:CircuitBreakerState;
  forbiddenBuys?:ReadonlySet<string>}):Promise<L4RotationGateResult> {
  const {plan,symbol,cfg,risk}=input,rule=plan.sealed_execution?.exit_rules[symbol]
  if(!rule || rule.mode==='unconditional')return {satisfied:true,coverage:1,reason:'unconditional'}
  if(rule.mode==='retain_until_next_seal' || !plan.execution_review)return {satisfied:false,coverage:0,reason:'retain_until_next_seal'}
  const rotationCfg=resolveL4RotationConfig(cfg)
  if(rotationCfg.warnings.length>0) {
    console.warn('[L4Rotation] invalid position.l4Rotation fields degraded:', rotationCfg.warnings)
  }
  const pooledEnabled=rotationCfg.values.pooledFallback
  const db=paperDomainDatabase(env),date=plan.execution_review.tradeDate,evidence:Record<string,RotationCandidateEvidence>={}
  const targets=[...new Set(rule.credits!.map(c=>c.symbol))]
  const allPlanLegs=[...new Set([...targets,...pooledRotationLegSymbols(plan)])]
  let restrictionLoadError: string | null = null
  const [restrictionPolicy, consecutiveAttentionSymbols] = await Promise.all([
    loadTradingRestrictionBuckets(env, date, { refreshOfficialIfStale: false }).catch((error) => {
      restrictionLoadError = error instanceof Error ? error.message : String(error)
      return null
    }),
    loadConsecutiveAttentionSymbols(env, date, rotationCfg.values.consecutiveAttentionDays, allPlanLegs).catch(() => new Set<string>()),
  ])
  const restrictionsComplete = Boolean(
    restrictionPolicy && isTradingRestrictionEvidenceComplete(restrictionPolicy.evidenceStatus),
  )
  const restrictionsUnavailableReason = restrictionLoadError
    ?? (!restrictionPolicy ? 'restriction_policy_missing' : (restrictionPolicy.evidenceStatus.reason ?? restrictionPolicy.evidenceStatus.completeness))
  const hardBlockedSymbols = restrictionPolicy?.hardBlockedSymbols ?? new Set<string>()
  const excludedRotationLegs = new Set<string>([...hardBlockedSymbols, ...consecutiveAttentionSymbols])
  for(const replacement of targets) {
    const {results:orders}=await db.prepare(`SELECT shares,price,note FROM paper_orders WHERE account_id=? AND symbol=? AND side='buy'
      AND created_at>=? AND created_at<? ORDER BY id`).bind(paperAccountId(),replacement,date+' 00:00:00',date+' 23:59:59')
      .all<{shares:number;price:number;note:string}>()
    const fills=orders.filter(o=>parsePaperOrderNote(o.note).l4_plan_id===plan.plan_id)
    const qty=fills.reduce((n,o)=>n+Number(o.shares),0),gross=fills.reduce((n,o)=>n+Number(o.shares)*Number(o.price),0)
    const holding=input.positions.find(p=>p.symbol===replacement && p.entry_date===date)
    // Credits disappear if the replacement has since exited. Price appreciation is not a fill.
    const retained=Math.min(qty,Number(holding?.shares ?? 0))
    evidence[replacement]={
      grossCredit:qty>0?gross*retained/qty:0,
      preparedGross:0,
      book_source:null,
      signal_book_source:null,
      quote_age_ms:null,
      skip_stage:null,
    }
    const auth=fills.length?parsePaperOrderNote(fills[0].note).entry_authorization as {id:string;requestedShares:number;maxPrice:number}|undefined:null
    // A completed entry (its whole target, or a target capped short by budget or caps) earns the allowance.
    if(auth && retained===qty && (qty===auth.requestedShares || await readL4EntryCappedCompletion(env,date,replacement,auth.id,qty)))
      evidence[replacement].grossCredit+=Number(auth.maxPrice) // One legal-share rounding allowance, once per leg.
  }
  const markUnfilledSkip=(stage:RotationSkipStage)=>{
    for(const replacement of targets){
      const maxEnd=Math.max(...rule.credits!.filter(c=>c.symbol===replacement).map(c=>c.credit_end))
      if(evidence[replacement].grossCredit<maxEnd)evidence[replacement].skip_stage=stage
    }
  }
  const applyPooledFallback = async (
    baseCoverage: number,
    baseReason: string,
    baseDeadline: number,
    primaryConfirmedCoverage: number,
  ): Promise<L4RotationGateResult> => {
    const pooledLegs = pooledRotationLegSymbols(plan, excludedRotationLegs)
    const allRuleCreditSymbols = Object.values(plan.sealed_execution?.exit_rules ?? {})
      .flatMap((r) => (r?.mode === 'selected_ready_or_filled' ? (r.credits ?? []).map((c) => c.symbol) : []))
    const neededLegs = [...new Set([...pooledLegs, ...allRuleCreditSymbols])]
    const fillsByLeg: Record<string, number> = {}
    for (const sym of targets) {
      fillsByLeg[sym] = evidence[sym]?.grossCredit ?? 0
    }
    const extraLegs = neededLegs.filter((leg) => !Object.hasOwn(fillsByLeg, leg))
    if (extraLegs.length > 0) {
      const extraSet = new Set(extraLegs)
      const { results: dayOrders } = await db.prepare(POOLED_ROTATION_ORDERS_SQL)
        .bind(paperAccountId(), date + ' 00:00:00', date + ' 23:59:59')
        .all<{ symbol: string; shares: number; price: number; note: string }>()
      const byLeg = new Map<string, Array<{ shares: number; price: number; note: string }>>()
      for (const order of dayOrders ?? []) {
        if (!extraSet.has(order.symbol)) continue
        if (parsePaperOrderNote(order.note).l4_plan_id !== plan.plan_id) continue
        let list = byLeg.get(order.symbol)
        if (!list) {
          list = []
          byLeg.set(order.symbol, list)
        }
        list.push(order)
      }
      for (const leg of extraLegs) {
        const fills = byLeg.get(leg) ?? []
        const qty = fills.reduce((n, o) => n + Number(o.shares), 0)
        const gross = fills.reduce((n, o) => n + Number(o.shares) * Number(o.price), 0)
        const holding = input.positions.find((p) => p.symbol === leg && p.entry_date === date)
        const retained = Math.min(qty, Number(holding?.shares ?? 0))
        let credit = qty > 0 ? (gross * retained) / qty : 0
        const auth = fills.length
          ? (parsePaperOrderNote(fills[0].note).entry_authorization as { id: string; requestedShares: number; maxPrice: number } | undefined)
          : null
        if (auth && retained === qty && (qty === auth.requestedShares || await readL4EntryCappedCompletion(env, date, leg, auth.id, qty))) {
          credit += Number(auth.maxPrice)
        }
        fillsByLeg[leg] = credit
      }
    }
    const allocations = pooledRotationAllocation(plan, plan.sealed_execution?.exit_rules ?? {}, fillsByLeg, {
      excludedLegs: excludedRotationLegs,
    })
    const ruleAlloc = allocations[symbol]
    const quota = ruleAlloc?.quota ?? 0
    // board#802 (F1/R0): if confirmed fills alone (primary fills + pooled confirmed fills) cover >= 1,
    // use the confirmed-only allocation and OMIT validUntilMs (confirmed fills never expire!).
    const confirmedOnlyTotal = quota > 0 ? Math.min(1, primaryConfirmedCoverage + (ruleAlloc?.pooledAmount ?? 0) / quota) : primaryConfirmedCoverage
    const confirmedOnlySatisfied = confirmedOnlyTotal >= 1 - 1e-9
    const effectiveBaseCoverage = confirmedOnlySatisfied ? primaryConfirmedCoverage : baseCoverage
    const remainingDeficit = quota > 0 ? Math.max(0, (1 - effectiveBaseCoverage) * quota) : 0
    const pooled = trimPooledToDeficit(ruleAlloc?.pooled ?? [], remainingDeficit)
    const pooledAmount = pooled.reduce((sum, item) => sum + item.amount, 0)
    const totalCoverage = quota > 0 ? Math.min(1, effectiveBaseCoverage + pooledAmount / quota) : effectiveBaseCoverage
    const satisfied = totalCoverage >= 1 - 1e-9
    const effectiveDeadline = confirmedOnlySatisfied ? Infinity : baseDeadline
    return {
      satisfied,
      coverage: totalCoverage,
      ...(Number.isFinite(effectiveDeadline) ? { validUntilMs: effectiveDeadline } : {}),
      reason: satisfied && pooledAmount > 0 ? 'pooled_same_plan_fills_confirmed' : baseReason,
      evidence,
      pooled,
      pooled_enabled: true,
    }
  }
  const filledNowMs=paperExecutionNow()
  const filledCoverage=rotationCreditCoverage(rule.credits!,evidence,filledNowMs)
  const filledCorrelatedTrigger=evaluateCorrelatedFullExitTrigger({
    plan,
    symbol,
    credits: rule.credits!,
    evidence,
    nowMs: filledNowMs,
    minPositionValue: cfg.position.minPositionValue ?? 30_000,
  })
  if(filledCoverage>=1-1e-9 || filledCorrelatedTrigger.triggered) {
    const reason=filledCoverage>=1-1e-9 ? 'selected_fills_confirmed' : 'correlated_pair_buy_filled_full_exit'
    return pooledEnabled
      ? {satisfied:true,coverage:1,reason,evidence,pooled:[],pooled_enabled:true}
      : {satisfied:true,coverage:1,reason,evidence}
  }
  if(!restrictionsComplete){
    await notifyTradingRestrictionEvidenceIncomplete(
      env,
      date,
      'l4_rotation_gate',
      restrictionsUnavailableReason,
      restrictionPolicy?.evidenceStatus.completeness ?? 'READ_ERROR',
    )
    markUnfilledSkip('restricted_hard_blocked')
    return pooledEnabled
      ? await applyPooledFallback(filledCoverage, 'trading_restrictions_unavailable', Infinity, filledCoverage)
      : {satisfied:false,coverage:filledCoverage,reason:'trading_restrictions_unavailable',evidence}
  }
  if(risk.halt || env.PAPER_INTRADAY_ENTRY_OWNER!=='or15-5m-orl8-20-v1'){
    markUnfilledSkip('replacement_entry_not_allowed')
    return pooledEnabled
      ? await applyPooledFallback(filledCoverage, 'replacement_entry_not_allowed', Infinity, filledCoverage)
      : {satisfied:false,coverage:filledCoverage,reason:'replacement_entry_not_allowed',evidence}
  }
  const riskCfg=await getRiskConfig(env.KV)
  if(riskCfg.system.killSwitch){
    markUnfilledSkip('kill_switch')
    return pooledEnabled
      ? await applyPooledFallback(filledCoverage, 'kill_switch', Infinity, filledCoverage)
      : {satisfied:false,coverage:filledCoverage,reason:'kill_switch',evidence}
  }
  const pending=(await loadPendingBuySnapshot(env,date,{allowFallbackRecent:false})).pendingBuys
  // L4-FILL-WINDOW-EXTEND: a held replacement's continuation keeps the deadline fixed at its first fill.
  const continuationDeadlines=new Map<string,number>()
  // PAPER-EXEC-FILL-GAP E3: the same chase cap, entry deadline and quote ages as the entry path. Both assessors latch
  // one shared second-breakout authorization, so a different cap here would set that day's maxBuyPrice for both.
  const entryDeadlineMs=l4EntryDeadlineMs(date,cfg),quoteMaxAgeMs=executionQuoteMaxAgeMs(cfg),swingEntry=resolveSwingEntryConfig(cfg)
  const assessor=createSwingEntryAssessor(env,date,cfg.position.strongBreakoutMaxEntryChasePct,
    {entryDeadlineMs,quoteMaxAgeMs:quoteMaxAgeMs.signal,swingEntry,
      betaRiskLimits:{correlationWindow:riskCfg.position.correlationWindow,minCorrelationOverlap:riskCfg.position.minCorrelationOverlap}},
    async pending=>continuationDeadlines.get(pending.symbol)??null)
  const after=input.positions.map(p=>({...p,shares:Number(p.shares)-(p.symbol===symbol?input.reduceShares:0)})).filter(p=>p.shares>0)
  const simulationPrices=new Map(input.prices)
  let afterValue=after.reduce((n,p)=>n+p.shares*(simulationPrices.get(p.symbol)??NaN),0)
  const exitValue=input.reduceShares*(input.prices.get(symbol)??NaN)
  const exitHolding=input.positions.find(p=>p.symbol===symbol)
  const validExit=Number.isFinite(exitValue) && exitValue>0 && Number.isSafeInteger(input.reduceShares) && input.reduceShares>0
  const exitCommission=validExit?calcCommission(exitValue,cfg,input.reduceShares):input.reduceShares===0?0:NaN
  const exitTax=validExit?calcTax(exitValue,cfg,exitHolding?.entry_date===date):input.reduceShares===0?0:NaN
  const exitProceeds=validExit?exitValue-exitCommission-exitTax:input.reduceShares===0?0:NaN
  let nav=input.nav-exitCommission-exitTax
  const settlementDate=await getSettlementDate(date,env.KV)
  let available=Number.isFinite(exitProceeds)
    ? await getAvailableCash(db,paperAccountId(),{
        settlementDate,
        simulatedSettlements:exitProceeds>0?[{settlementDate,amount:exitProceeds,side:'sell'}]:[],
      })
    : NaN
  const limits=await db.prepare("SELECT COUNT(DISTINCT COALESCE(CASE WHEN json_valid(note) THEN json_extract(note,'$.entry_authorization.id') END,'order:'||id)) AS n,COALESCE(SUM(total_cost),0) AS spent FROM paper_orders WHERE account_id=? AND side='buy' AND created_at>=?")
    .bind(paperAccountId(),date).first<{n:number;spent:number}>()
  let entryCount=limits?.n??0,spent=limits?.spent??0
  const stocks=await databaseForDataDomain(env,'core').prepare(`SELECT symbol,sector FROM stocks WHERE symbol IN (${[...after.map(p=>p.symbol),...targets].map(()=>'?').join(',')})`)
    .bind(...after.map(p=>p.symbol),...targets).all<{symbol:string;sector:string|null}>()
  const sectors=new Map(stocks.results.map(p=>[p.symbol,p.sector??'UNKNOWN']))
  const minDepthLevelsCfg=l5MinDepthLevels(cfg)
  const l5Thresholds={
    maxQuoteAgeMs: quoteMaxAgeMs.l5Board,
    maxOddLotQuoteAgeMs: quoteMaxAgeMs.l5OddLot,
    maxSpreadPct: optionalPositiveEnvNum(env.FINLAB_L5_MAX_SPREAD_PCT, 0.006),
    maxOddLotSpreadPct: null as null,
    minDepthLevels: minDepthLevelsCfg.boardLot,
    minOddLotDepthLevels: minDepthLevelsCfg.oddLot,
    minTopAskVolume: optionalPositiveEnvNum(env.FINLAB_L5_MIN_TOP_ASK_VOLUME, 1),
    minOrderBookImbalance: Number.isFinite(Number(env.FINLAB_L5_MIN_ORDER_BOOK_IMBALANCE))
      ? Number(env.FINLAB_L5_MIN_ORDER_BOOK_IMBALANCE)
      : -0.7,
  }
  const simtradeSinceUtc=new Date(paperExecutionNow()-rotationCfg.values.simtradeLookbackMinutes*60_000)
    .toISOString().replace('T',' ').slice(0,19)
  let deadline=Infinity
  for(const replacement of targets) {
    const recordSkip=(stage:RotationSkipStage|null)=>{evidence[replacement].skip_stage=stage}
    if(evidence[replacement].grossCredit>=Math.max(...rule.credits!.filter(c=>c.symbol===replacement).map(c=>c.credit_end))){recordSkip(null);continue}
    // board#802 (v1.2/v1.3 R1/R2/R3, CR F3/F4/F5): exclude hard-blocked disposition/halt, consecutive attention,
    // forbidden_buys / active cooldown, and recent simtrade / call_auction / l4_hard_risk_veto legs from readiness.
    if(hardBlockedSymbols.has(replacement)){recordSkip('restricted_hard_blocked');continue}
    if(consecutiveAttentionSymbols.has(replacement)){recordSkip('consecutive_attention_excluded');continue}
    if(input.forbiddenBuys?.has(replacement) || (env.KV && await isOnCooldown(env.KV,replacement).catch(()=>false))){recordSkip('forbidden_buy');continue}
    const recentEvents = await db.prepare(RECENT_SIMTRADE_OR_VETO_SQL)
      .bind(replacement, simtradeSinceUtc, date)
      .all<{account_id:number;trade_date:string;event_type:string;reason:string|null;detail_json:string|null;created_at:string}>()
      .then((res) => res.results ?? [])
      .catch(() => [])
    let recentSimtrade = false
    let recentHardVeto = false
    for (const evt of recentEvents) {
      if (Number(evt.account_id) !== paperAccountId() || evt.trade_date !== date) continue
      if (evt.reason === 'market_in_call_auction' || isSimtradeDiagOrText(evt.detail_json)) {
        recentSimtrade = true
        break
      }
      if (evt.reason === 'l4_hard_risk_veto') {
        recentHardVeto = true
      }
    }
    if (recentSimtrade) { recordSkip('simtrade_or_call_auction'); continue }
    if (recentHardVeto) { recordSkip('l4_hard_risk_veto'); continue }
    const candidate=pending.find(p=>p.symbol===replacement && p.watch_points.includes('l4_plan:'+plan.plan_id))
    if(!candidate || (plan.execution_review.weights[replacement] ?? 0)<=0){recordSkip('no_pending_candidate');continue}
    const held=after.find(p=>p.symbol===replacement)
    const continuation=held?await readL4EntryContinuation(env,date,replacement,plan.plan_id,plan.execution_review.checksum):null
    if(held && !continuation){recordSkip('already_held_no_continuation');continue}
    if(continuation && continuation.remainingShares>0)continuationDeadlines.set(replacement,continuation.continuationUntilMs)
    if(!held && (after.length>=Math.min(cfg.position.maxPositions,plan.constraints.max_positions??Infinity) || entryCount>=riskCfg.order.maxDailyBuyOrders)){recordSkip('position_or_order_cap');continue}
    const sector=sectors.get(replacement)??'UNKNOWN'
    if(!held && after.filter(p=>(sectors.get(p.symbol)??'UNKNOWN')===sector).length>=riskCfg.position.maxPerSector){recordSkip('sector_cap');continue}
    const groupBudget=Object.values(plan.constraints.exposure_groups??{})
      .filter((g): g is L4SymbolExposureGroup => isSymbolExposureGroup(g) && g.symbols.includes(replacement))
      .map(g=>g.effective_cap*nav-after.filter(p=>g.symbols.includes(p.symbol)).reduce((n,p)=>n+p.shares*(simulationPrices.get(p.symbol)??NaN),0))
    // Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E; a replacement is a new buy, so P7 multiplies on top,
    // down to the minimum order on this leg's NAV and no further (Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買).
    // board#741 v1.2: share the exact l4ExecutionTargetValue + minOrderTopUpBudget sizing with paperEntryTasks.ts.
    const minPositionValue=cfg.position.minPositionValue ?? 30_000
    const rawSharesForBook=(b:{last:number;ask?:number})=>{
      const sized=simulateL4RotationReplacementSizing({
        plan,targetWeight:plan.execution_review!.weights[replacement]??0,nav,afterValue,
        availableCash:available,dailyBuyLimit:cfg.position.dailyBuyLimit,dailySpent:spent,groupBudget,
        heldShares:held?.shares??0,lastPrice:b.last,askPrice:b.ask,
        configuredSingleNameCap:riskCfg.position.maxSingleNamePct,greenTargetExposure:riskCfg.portfolio.greenTargetExposure,
        targetExposurePct:risk.targetExposurePct,halt:risk.halt,newBuyNameScale:risk.newBuyNameScale??1,
        minPositionValue,commissionRate:cfg.fees.commission,minCommission:cfg.fees.minCommission,
        continuationRemainingShares:continuation?.remainingShares??null,
      })
      return {budget:sized.budget,quantity:sized.quantity}
    }
    let liveSimtradeDetected=false
    const onOrderbookDiagnostic=(_sym:string,diag:string)=>{
      if(isSimtradeDiagOrText(diag))liveSimtradeDetected=true
    }
    const oddLotProxyThresholds = {
      oddLotBookMaxAgeMs: quoteMaxAgeMs.l5OddLot,
      oddLotConnectionAliveMaxAgeMs: quoteMaxAgeMs.oddLotConnectionAlive,
      oddLotStaleBoardPriceMaxTicks: quoteMaxAgeMs.oddLotStaleBoardPriceMaxTicks,
    }
    const readExecBook=async(lot:'board_lot'|'odd_lot')=>{
      const b=(await batchGetExecutionOrderbooks([replacement],{
        ...env,
        ...(lot==='odd_lot'?oddLotProxyThresholds:{}),
        marketDataLotType:lot,
        onOrderbookDiagnostic,
      })).get(replacement)
      return b && (b.lotType??'board_lot')===lot && b.ask!=null && b.last>0 ? b : undefined
    }
    // #240(a)/(b) + ROTGATE-ODDLOT-QUOTE-1129:
    // - A continuation with < 1,000 remaining shares is strictly odd-lot: read only the odd-lot book (fail closed if 503).
    // - Otherwise start on the board-lot book (matching paperEntryTasks) so an odd-lot 503 never skips a >= 1,000-share
    //   whole-lot leg (#240(b)). If sized < 1,000 shares (or if board-lot is unavailable for a genuinely < 1,000-share leg),
    //   evaluate and re-size strictly on the odd-lot book (#240(a)); never relabel a board-lot quote for an odd-lot leg
    //   or execute a >= 1,000-share target on an odd-lot book.
    const recordBookEvidence=(lot:'board_lot'|'odd_lot',bookObs:IntradayOHLC|undefined,explicitAgeMs?:number|null)=>{
      evidence[replacement].book_source=executionBookSourceFromLotType(lot)
      evidence[replacement].quote_age_ms=explicitAgeMs!==undefined?explicitAgeMs:executionBookQuoteAgeMs(bookObs,paperExecutionNow())
    }
    const recordSignalBookSource=(obs:IntradayOHLC|undefined)=>{
      evidence[replacement].signal_book_source=executionBookSourceFromLotType(obs?.lotType)
    }
    const oddLotOnly=continuation!=null && continuation.remainingShares<1000
    let lotType:'board_lot'|'odd_lot'=oddLotOnly?'odd_lot':'board_lot'
    let signalBook=(await batchGetIntradayOHLC([replacement],{...env,...(lotType==='odd_lot'?oddLotProxyThresholds:{}),marketDataLotType:lotType,requireBrokerQuote:true,onOrderbookDiagnostic})).get(replacement)
    if(liveSimtradeDetected){recordSkip('simtrade_or_call_auction');continue}
    recordSignalBookSource(signalBook)
    let book=signalBook && signalBook.ask!=null && signalBook.last>0 ? await readExecBook(lotType) : undefined
    if(liveSimtradeDetected){recordSkip('simtrade_or_call_auction');continue}
    recordBookEvidence(lotType,book)
    if(!oddLotOnly && !book) {
      lotType='odd_lot'
      signalBook=(await batchGetIntradayOHLC([replacement],{...env,...oddLotProxyThresholds,marketDataLotType:'odd_lot',requireBrokerQuote:true})).get(replacement)
      recordSignalBookSource(signalBook)
      if(!signalBook || signalBook.ask==null || signalBook.last<=0){recordBookEvidence('odd_lot',undefined);recordSkip('board_book_unavailable_odd_lot_fallback_failed');continue}
      book=await readExecBook('odd_lot')
      recordBookEvidence('odd_lot',book)
      if(!book){recordSkip('board_book_unavailable_odd_lot_fallback_failed');continue}
      const probe=rawSharesForBook(book)
      if((!held && probe.budget<cfg.position.minPositionValue) || probe.quantity<1 || probe.quantity>=1000){
        recordSkip(!held && probe.budget<cfg.position.minPositionValue?'below_min_position_value':probe.quantity<1?'zero_target_shares':'board_book_unavailable')
        continue
      }
    }
    // Only oddLotOnly can reach here without a book; !oddLotOnly && !book always entered the fallback above.
    if(!signalBook || signalBook.ask==null || signalBook.last<=0 || !book){
      recordSkip('odd_lot_book_unavailable')
      continue
    }
    const assessment=(await assessor(candidate,signalBook.last,signalBook)).assessment,auth=swingExecutionAuthorization(assessment)
    if(!auth || paperExecutionNow()>=(continuation?.continuationUntilMs??auth.submitUntilMs)){
      recordSkip(!auth?'no_entry_authorization':'authorization_expired')
      continue
    }
    let {budget,quantity}=rawSharesForBook(book)
    if(!held && budget<cfg.position.minPositionValue){recordSkip('below_min_position_value');continue}
    if(lotType==='board_lot' && quantity<1000) {
      lotType='odd_lot'
      book=await readExecBook('odd_lot')
      recordBookEvidence('odd_lot',book)
      if(!book){recordSkip('odd_lot_book_unavailable');continue}
      ;({budget,quantity}=rawSharesForBook(book))
    }
    if(book.ask==null || book.ask>auth.maxBuyPrice){recordSkip('above_max_buy_price');continue}
    if(!held && budget<cfg.position.minPositionValue){recordSkip('below_min_position_value');continue}
    quantity=lotType==='board_lot'?Math.floor(quantity/1000)*1000:Math.min(999,quantity)
    if(quantity<1){recordSkip('zero_target_shares');continue}
    const ceiling=Math.min(auth.maxBuyPrice,continuation?.authorization.maxPrice??Infinity)
    const limitPrice=normalizeTwLimitPrice(Math.min(ceiling,book.ask),'buy')
    const sourceMaxAgeMs={
      boardLot:quoteMaxAgeMs.l5Board,
      oddLot:quoteMaxAgeMs.l5OddLot,
      oddLotConnectionAlive:quoteMaxAgeMs.oddLotConnectionAlive,
      oddLotStaleBoardPriceMaxTicks:quoteMaxAgeMs.oddLotStaleBoardPriceMaxTicks,
    }
    const snapshot=resolveAuthoritativeBuyExecutionSnapshot({limitPrice,lotType,
      maxAgeMs:quoteMaxAgeMs.book,sourceMaxAgeMs,observations:[shioajiBookObservation(book)]})
    if(snapshot.status==='ready' && snapshot.ageMs!=null)recordBookEvidence(lotType,book,snapshot.ageMs)
    if(snapshot.status!=='ready'){
      recordSkip(lotType==='odd_lot'?'odd_lot_snapshot_not_ready':'board_snapshot_not_ready')
      continue
    }
    const correlationHoldings = correlationHoldingSymbolsForRotationGate({
      plan,
      replacementSymbol: replacement,
      afterHoldingSymbols: after.map(p=>p.symbol),
    })
    const corrRows=correlationHoldings.length>0
      ? await loadCanonicalCorrelationPriceRows(env,[replacement,...correlationHoldings],{beforeDate:date,rowsPerSymbol:riskCfg.position.correlationWindow+1})
      : []
    if(assessPositionCorrelation({candidateSymbol:replacement,holdingSymbols:correlationHoldings,
      priceRows:corrRows,threshold:riskCfg.position.correlationThreshold,minimumOverlappingReturns:riskCfg.position.minCorrelationOverlap,
      window:riskCfg.position.correlationWindow}).status==='blocked'){recordSkip('correlation_blocked');continue}
    const volumeRows=await loadMarketPriceHistoryBySymbols(env,[replacement],{beforeDate:date,rowsPerSymbol:20})
    const avg=volumeRows.filter(r=>r.symbol===replacement && r.volume!=null).sort((a,b)=>b.date.localeCompare(a.date)).slice(0,20)
    // PAPER-EXEC-FILL-GAP E5: G6 is the same price collar as the swing entry path, around the live ready ask.
    const validation=await validateOrder({symbol:replacement,side:'buy',shares:quantity,limitPrice,refClose:snapshot.ask,
      avgVolume20d:avg.length?avg.reduce((n,r)=>n+Number(r.volume),0)/avg.length:null,
      sizingAuthorization:{owner:'sparse_allocator',authorizedValue:budget,portfolioValue:nav}},riskCfg)
    if(!validation.approved){recordSkip('order_validation_rejected');continue}
    quantity=Math.min(quantity,validation.adjustedOrder?.shares??quantity)
    quantity=lotType==='board_lot'?Math.floor(quantity/1000)*1000:Math.min(999,quantity)
    if(quantity<1){recordSkip('zero_target_shares');continue}
    const fresh=(await batchGetExecutionOrderbooks([replacement],{...env,...(lotType==='odd_lot'?oddLotProxyThresholds:{}),marketDataLotType:lotType,onOrderbookDiagnostic})).get(replacement)
    if(liveSimtradeDetected){recordSkip('simtrade_or_call_auction');continue}
    const freshLotMatches=fresh!=null && (fresh.lotType??'board_lot')===lotType
    recordBookEvidence(lotType,freshLotMatches?fresh:undefined)
    if(!fresh){
      recordSkip(lotType==='odd_lot'?'odd_lot_fresh_book_unavailable':'board_fresh_book_unavailable')
      continue
    }
    const current=resolveAuthoritativeBuyExecutionSnapshot({limitPrice,lotType,
      maxAgeMs:quoteMaxAgeMs.book,sourceMaxAgeMs,observations:[shioajiBookObservation(fresh)]})
    if(current.status==='ready' && current.ageMs!=null)recordBookEvidence(lotType,fresh,current.ageMs)
    if(current.status!=='ready'){
      recordSkip(!freshLotMatches
        ? (lotType==='odd_lot'?'odd_lot_fresh_book_unavailable':'board_fresh_book_unavailable')
        : (lotType==='odd_lot'?'odd_lot_fresh_snapshot_not_ready':'board_fresh_snapshot_not_ready'))
      continue
    }
    const depth=matchPaperOrderAgainstAuthoritativeDepth({snapshot:current,requestedShares:quantity,limitPrice})
    if(depth.filledShares<=0 || depth.averageFillPrice==null) {
      evidence[replacement].preparedGross=0
      recordSkip('no_matchable_depth')
      continue
    }
    // board#802 (v1.3 R2, CR F3): enforce the same L5 quote quality hardVeto as paperEntryTasks.ts:1745-1765
    // (checked after matchable depth so empty-ask books keep their existing no_matchable_depth telemetry).
    const validatedL5=validatedBookL5(replacement,fresh,quoteMaxAgeMs.book,sourceMaxAgeMs)
    const l5Quality=quoteQualityFromL5(validatedL5.quote,l5Thresholds,validatedL5.quote?null:validatedL5.reason)
    if(l5Quality.status!=='pass'){
      evidence[replacement].preparedGross=0
      recordSkip('l5_quality_veto')
      continue
    }
    // board#802 (v1.3 R0, CR F1): sell submission deadline uses entry authorization deadline, NEVER 1-2s book
    // residual age (pre-commit gate recheck guards freshness); and never set deadline when filledShares===0.
    const expires=continuation?.continuationUntilMs??auth.submitUntilMs
    evidence[replacement].preparedGross=depth.filledShares*depth.averageFillPrice
    // Reserve every prepared leg against the same simulated post-sale account.
    // Independent checks must not spend the same cash, exposure or sector slot.
    evidence[replacement].validUntilMs=expires;deadline=Math.min(deadline,expires)
    recordSkip(null)
    const value=evidence[replacement].preparedGross,fee=Math.max(cfg.fees.minCommission,value*cfg.fees.commission)
    available-=value+fee;spent+=value+fee;nav-=fee
    simulationPrices.set(replacement,depth.averageFillPrice)
    if(held)held.shares+=depth.filledShares
    else {after.push({symbol:replacement,shares:depth.filledShares,entry_date:date});entryCount++}
    afterValue=after.reduce((n,p)=>n+p.shares*(simulationPrices.get(p.symbol)??NaN),0)
  }
  const evalNowMs=paperExecutionNow()
  const coverage=rotationCreditCoverage(rule.credits!,evidence,evalNowMs)
  const correlatedTrigger=evaluateCorrelatedFullExitTrigger({
    plan,
    symbol,
    credits: rule.credits!,
    evidence,
    nowMs: evalNowMs,
    minPositionValue: cfg.position.minPositionValue ?? 30_000,
  })
  if (correlatedTrigger.triggered && coverage < 1 - 1e-9) {
    return {
      satisfied: true,
      coverage: 1,
      ...(correlatedTrigger.validUntilMs !== undefined ? { validUntilMs: correlatedTrigger.validUntilMs } : {}),
      reason: correlatedTrigger.confirmedOnly ? 'correlated_pair_buy_filled_full_exit' : 'correlated_pair_buy_ready_full_exit',
      evidence,
      ...(pooledEnabled ? { pooled: [], pooled_enabled: true } : {}),
    }
  }
  if (!pooledEnabled) {
    return {satisfied:coverage>=1-1e-9,coverage,
      ...(Number.isFinite(deadline)?{validUntilMs:deadline}:{}),reason:'sealed_selected_entry_readiness',evidence}
  }
  return await applyPooledFallback(coverage, 'sealed_selected_entry_readiness', deadline, filledCoverage)
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & builder (additive only; D1 runtime untouched).
export const L4_ROTATION_BUY_ORDERS_WINDOW_PG_SQL =
  "SELECT symbol, shares, price, note FROM paper.paper_orders WHERE account_id = $1 AND side = 'buy' " +
  'AND created_at >= $2 AND created_at < $3 ORDER BY id ASC'

export const L4_ROTATION_EXECUTION_EVENTS_RECENT_PG_SQL =
  'SELECT account_id, trade_date, event_type, reason, detail_json, created_at ' +
  'FROM paper.paper_execution_events WHERE symbol = $1 AND created_at >= $2 AND trade_date = $3 ' +
  'ORDER BY created_at DESC, id ASC LIMIT 100'

export const L4_ROTATION_ACTIVE_REPLAN_REQUESTS_PG_SQL =
  'SELECT o.request_json FROM paper.l4_replan_outbox_v1 o ' +
  'JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = o.source_plan_id ' +
  "WHERE p.signal_date = $1 AND o.status <> 'expired'"

export const L4_ROTATION_SYMBOL_BUY_ORDERS_WINDOW_PG_SQL =
  "SELECT shares, price, note FROM paper.paper_orders WHERE account_id = $1 AND symbol = $2 AND side = 'buy' " +
  'AND created_at >= $3 AND created_at < $4 ORDER BY id ASC'

export const L4_ROTATION_POOLED_BUY_SPEND_PG_SQL =
  'SELECT COUNT(DISTINCT COALESCE(CASE WHEN sv_compat.json_valid(note) ' +
  "THEN sv_compat.json_extract(note, '$.entry_authorization.id') END, 'order:' || id::text)) AS n, " +
  'COALESCE(SUM(total_cost), 0.0) AS spent ' +
  "FROM paper.paper_orders WHERE account_id = $1 AND side = 'buy' AND created_at >= $2"

export function buildL4RotationStockSectorsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const params = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `SELECT symbol, sector FROM core.stocks WHERE symbol IN (${params})`
}
