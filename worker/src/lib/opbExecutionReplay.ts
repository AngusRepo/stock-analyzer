import type { IntradayRollingBar } from './intradayTechnicalSnapshot'
import { WEIGHT_SUPPORT } from './l4NumericContract'
import { validateL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { rotationCreditCoverage, type RotationCandidateEvidence } from './l4RotationGate'
import { buildAtrPriorWarmupFromBars } from './atrPriorWarmup'
import { atrPriorBlocksNeeded } from './paperAtrOnce'
import {
  applyBackfillsToDailyReview,
  sealDailyReview,
  selectL4InPlanBackfills,
  validateDailyReview,
  type DailyPlanReview,
  type PlanBackfillTransfer,
} from './paperDailyPlan'
import {
  entryMinPositionGate,
  isEligibleBackfillCandidate,
  isEligibleBackfillDonor,
} from './paperEntryTasks'
import { parseExecutionParams, type ParsedExecutionParamsMeta } from './paperExecutionParamsDaily'
import type { ExitDecision } from './paperExitPolicy'
import { l4ExitShares } from './paperExitTasks'
import {
  assessSecondBreakout,
  authorizeSecondBreakout,
  authorizeSecondWaitingDeadline,
  recoverSecondBreakout,
  recoveryDeadline,
  type SecondBreakoutEvidence,
} from './paperSecondBreakout'
import {
  SWING_LAST_ENTRY_MINUTE_FROM_OPEN,
  SWING_POLICY_VERSION,
  swingDecayEvidence,
  swingExitRules,
  type SwingEntryInput,
  type SwingPositionState,
} from './paperSwingPolicy'
import { stepSwingExit } from './paperSwingRuntime'
import { buildPortfolioDeRiskPlan, type PortfolioDeRiskHolding } from './portfolioDeRisk'
import { resolvePositionExit, type PositionExitOwner } from './positionExitArbiter'
import { s12ResearchKbarRowToBar, type S12KbarRow } from './s12ResearchKbarParser'
import { decisionFees, l4EntryDeadlineMs } from './tradingConfig'
import { resolveTwEquityPriceBand } from './twEquityMarketContract'
import { normalizeTwLimitPrice } from './twMarketRules'

const MIN = 60_000
const TW_OFFSET_MS = 8 * 3600_000

export function formatTwMinute(ms: number): string {
  return new Date(ms + TW_OFFSET_MS).toISOString().slice(11, 16)
}

/**
 * Build a continuous Taiwan intraday 1-minute bar grid for `tradeDate` (09:00..13:29, skipping 13:25..13:28).
 * Matches #249 flat-open fill rule (`FLAT_OPEN=1`): opening gaps before the first print are filled flat at
 * the first bar's open; interior missing minutes are filled flat at the previous bar's close.
 */
export function sessionBars(
  rows: IntradayRollingBar[],
  tradeDate: string,
  options?: { flatOpen?: boolean },
): { bars: IntradayRollingBar[]; flat: number; unpatched: number } {
  const flatOpen = options?.flatOpen !== false
  const open = Date.parse(`${tradeDate}T09:00:00+08:00`)
  const last = open + 269 * MIN
  const filtered = rows.filter((b) => b.startMs >= open && b.startMs <= last)
  const by = new Map(filtered.map((b) => [b.startMs, b]))
  const out: IntradayRollingBar[] = []
  let flat = 0
  let unpatched = 0
  for (let t = open; t <= last; t += MIN) {
    const b = by.get(t)
    if (b) {
      out.push(b)
      continue
    }
    if (t >= open + 265 * MIN && t < last) continue // 13:25-13:28: no continuous trading
    if (!out.length) {
      const first = filtered.filter((x) => x.startMs > t && x.startMs <= last).sort((a, c) => a.startMs - c.startMs)[0]
      if (flatOpen && first) {
        out.push({
          startMs: t,
          open: first.open,
          high: first.open,
          low: first.open,
          close: first.open,
          volume: 0,
        })
        flat += 1
        continue
      }
      unpatched += 1
      continue
    }
    const c = out[out.length - 1].close
    out.push({ startMs: t, open: c, high: c, low: c, close: c, volume: 0 })
    flat += 1
  }
  return { bars: out, flat, unpatched }
}

export interface ComputedOpeningRange {
  orHigh: number
  orLow: number
  barCount: number
  flatOpenMinutes: number
  unpatchedMinutes: number
}

/**
 * Single owner for SPEC §2.1 opening-range computation from 1-minute session bars
 * (`[09:00, 09:00 + orWindowMinutes)` Taiwan time). Shared by `replayEntrySession`
 * and `mode='or15'` pre-12/04 incumbent OR15 reconstruction (Wei 12/18 AQ Q2(b)).
 */
export function computeOpeningRangeFromSessionBars(
  todayBars: IntradayRollingBar[],
  tradeDate: string,
  orWindowMinutes: number,
  flatOpenMinutes = 0,
  unpatchedMinutes = 0,
): ComputedOpeningRange | null {
  const open = Date.parse(`${tradeDate}T09:00:00+08:00`)
  if (!Number.isFinite(open) || !Number.isFinite(orWindowMinutes) || orWindowMinutes <= 0) {
    return null
  }
  const orBars = todayBars.filter((b) => b.startMs >= open && b.startMs < open + orWindowMinutes * MIN)
  if (orBars.length === 0) return null
  const orHigh = Math.max(...orBars.map((b) => b.high))
  const orLow = Math.min(...orBars.map((b) => b.low))
  if (!Number.isFinite(orHigh) || !Number.isFinite(orLow) || orHigh <= 0 || orLow <= 0) {
    return null
  }
  return { orHigh, orLow, barCount: orBars.length, flatOpenMinutes, unpatchedMinutes }
}

export interface OpeningRangeRequest {
  mode?: 'or15'
  tradeDate: string
  rawTradingConfig: Record<string, unknown>
  rawRiskConfig?: Record<string, unknown> | null
  targets: Array<{ symbol: string; rawKbars: S12KbarRow[] }>
  flatOpen?: boolean
}

export interface OpeningRangeResponse {
  meta: ParsedExecutionParamsMeta
  results: Record<string, ComputedOpeningRange | null>
}

export async function computeOpeningRangeBatch(req: OpeningRangeRequest): Promise<OpeningRangeResponse> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(req.tradeDate)) {
    throw new Error('opb_exec_or15_trade_date_invalid')
  }
  if (!Array.isArray(req.targets)) {
    throw new Error('opb_exec_or15_targets_invalid')
  }
  const meta = await parseExecutionParams(req.rawTradingConfig, req.rawRiskConfig)
  const flatOpen = req.flatOpen !== false
  const results: Record<string, ComputedOpeningRange | null> = {}
  for (const target of req.targets) {
    const sym = String(target.symbol)
    const parsed = (target.rawKbars ?? [])
      .map(s12ResearchKbarRowToBar)
      .filter((b): b is IntradayRollingBar => b != null)
    const today = sessionBars(parsed, req.tradeDate, { flatOpen })
    results[sym] = computeOpeningRangeFromSessionBars(
      today.bars,
      req.tradeDate,
      meta.gateParams.orWindowMinutes,
      today.flat,
      today.unpatched,
    )
  }
  return { meta, results }
}

export interface EntryReplayTargetInput {
  symbol: string
  deltaWeight: number
  targetWeight: number
  currentWeight: number
  previousClose: number | null
  rawPreviousClose?: number | null
  rawKbars: S12KbarRow[]
  isAdd?: boolean
  beta?: number | null
  /** Optional latched opening range override (omitted in live OPB replay so OR15 is computed from bars). */
  orRange?: { high: number; low: number } | null
}

export interface EntryReplayBackfillCandidateInput {
  symbol: string
  previousClose: number | null
  rawPreviousClose?: number | null
  rawKbars: S12KbarRow[]
  beta?: number | null
  orRange?: { high: number; low: number } | null
}

export interface EntryReplayRequest {
  mode?: 'entry'
  tradeDate: string
  previousSession: string
  rawTradingConfig: Record<string, unknown>
  rawRiskConfig?: Record<string, unknown> | null
  nav: number
  benchmark: {
    symbol?: string
    previousClose: number | null
    rawKbars: S12KbarRow[]
  }
  targets: EntryReplayTargetInput[]
  flatOpen?: boolean
  /** Optional L4 portfolio plan (required when swingEntry.backfillCutoff !== null). */
  plan?: L4PortfolioPlan | null
  /** Optional backup candidates from plan.targets (weight <= WEIGHT_SUPPORT) for backfillCutoff evaluation. */
  backfillCandidates?: EntryReplayBackfillCandidateInput[]
  /** Optional active position symbols held at cutoff (defaults to plan targets with current_weight > WEIGHT_SUPPORT). */
  activePositionSymbols?: string[]
  /** Optional execution-blocked symbols excluded from backfill promotion. */
  blockedSymbols?: string[]
}

export interface EntryReplayTargetResult {
  symbol: string
  status: 'filled' | 'unfilled' | 'execution_unknown' | 'exec_unavailable'
  filled: boolean
  fillMs: number | null
  fillMinute: string | null
  fillPrice: number | null
  reason: string
  evidenceStatus: 'passed' | 'weak_waiting' | 'rejected' | 'none'
  firstSignalMs: number | null
  triggerMs: number | null
  triggerKind: 'first' | 'second' | null
  orHigh: number | null
  orLow: number | null
  flatOpenMinutes: number
  unpatchedMinutes: number
}

export interface EntryReplayResponse {
  meta: ParsedExecutionParamsMeta
  results: Record<string, EntryReplayTargetResult>
  /** Present only when swingEntry.backfillCutoff !== null (omitted when OFF for bit-for-bit parity). */
  backfills?: PlanBackfillTransfer[]
  /** Present only when backfills is non-empty: DailyPlanReview sealed with those transfers. */
  executionReview?: DailyPlanReview
}

function assessSecondBreakoutWithPriorWarmup(
  evalInput: SwingEntryInput,
  prevBars: IntradayRollingBar[],
  previousSession: string,
  rawPrevClose: number,
  pc: number,
): SecondBreakoutEvidence {
  let ev = assessSecondBreakout(evalInput)
  if (ev.reason === 'swing_atr_warmup_missing') {
    const neededBlocks = atrPriorBlocksNeeded(evalInput, ev.firstSignalMs)
    if (neededBlocks > 0) {
      const prior = buildAtrPriorWarmupFromBars(
        prevBars,
        previousSession,
        rawPrevClose,
        pc,
        'research_kbars',
        neededBlocks,
      )
      if (prior) {
        ev = assessSecondBreakout(evalInput, prior)
      }
    }
  }
  return ev
}

function simulateTargetExecutionFromEvidence(params: {
  sym: string
  tradeDate: string
  pc: number
  baseInput: SwingEntryInput
  ev: SecondBreakoutEvidence
  todayBars: IntradayRollingBar[]
  flatOpenMinutes: number
  unpatchedMinutes: number
  orHigh: number
  orLow: number
  entryDeadlineMs: number
  secondWaitingDeadlineFill: boolean
  earliestFillMs: number | null
}): EntryReplayTargetResult {
  const {
    sym,
    tradeDate,
    pc,
    baseInput,
    ev,
    todayBars,
    flatOpenMinutes,
    unpatchedMinutes,
    orHigh,
    orLow,
    entryDeadlineMs,
    secondWaitingDeadlineFill,
    earliestFillMs,
  } = params

  const evidenceStatus: EntryReplayTargetResult['evidenceStatus'] =
    ev.status === 'passed' ? 'passed'
      : ev.status === 'weak_waiting' ? 'weak_waiting'
        : ev.status === 'unknown' ? 'rejected'
          : 'none'

  const baseOut = {
    symbol: sym,
    evidenceStatus,
    firstSignalMs: ev.firstSignalMs ?? null,
    triggerMs: ev.triggerMs ?? null,
    triggerKind: ev.triggerKind ?? null,
    orHigh,
    orLow,
    flatOpenMinutes,
    unpatchedMinutes,
  }

  const barOpenByMs = new Map(todayBars.map((b) => [b.startMs, b.open]))

  if (ev.status === 'passed' && ev.triggerMs != null) {
    const start = earliestFillMs != null ? Math.max(ev.triggerMs, earliestFillMs) : ev.triggerMs
    const deadline = recoveryDeadline(tradeDate, ev.triggerMs, entryDeadlineMs)
    const auth = authorizeSecondBreakout(
      { ...baseInput, nowMs: start + 30_000, quote: { price: pc, observedAtMs: start + 30_000 } },
      ev,
    )
    if (!auth.authorization) {
      return {
        ...baseOut,
        status: 'unfilled',
        filled: false,
        fillMs: null,
        fillMinute: null,
        fillPrice: null,
        reason: 'authorization_unavailable',
      }
    }
    let lastReason = 'no_minute'
    for (let m = start; m < deadline; m += MIN) {
      const q = barOpenByMs.get(m)
      if (q == null) continue
      const r = recoverSecondBreakout(auth, {
        nowMs: m + 30_000,
        price: q,
        observedAtMs: m + 30_000,
        planReady: true,
        candidateAllowed: true,
        quoteMaxAgeMs: 10 * MIN,
      })
      if (r?.action === 'pass') {
        return {
          ...baseOut,
          status: 'filled',
          filled: true,
          fillMs: m,
          fillMinute: formatTwMinute(m),
          fillPrice: q,
          reason: ev.triggerKind === 'second' ? 'second_breakout' : 'first_signal',
        }
      }
      lastReason = r?.reason ?? 'null'
    }
    return {
      ...baseOut,
      status: 'unfilled',
      filled: false,
      fillMs: null,
      fillMinute: null,
      fillPrice: null,
      reason: lastReason,
    }
  }

  if (
    ev.status === 'weak_waiting'
    && secondWaitingDeadlineFill
    && (earliestFillMs == null || entryDeadlineMs >= earliestFillMs)
  ) {
    const m = entryDeadlineMs
    const q = barOpenByMs.get(m)
    if (q != null) {
      const d = authorizeSecondWaitingDeadline(
        { ...baseInput, nowMs: m + 30_000, quote: { price: q, observedAtMs: m + 30_000 } },
        ev,
      )
      if (d.action === 'pass') {
        return {
          ...baseOut,
          status: 'filled',
          filled: true,
          fillMs: m,
          fillMinute: formatTwMinute(m),
          fillPrice: q,
          reason: 'deadline_fill',
        }
      }
      return {
        ...baseOut,
        status: 'unfilled',
        filled: false,
        fillMs: null,
        fillMinute: null,
        fillPrice: null,
        reason: `deadline_${d.reason}`,
      }
    }
  }

  return {
    ...baseOut,
    status: 'unfilled',
    filled: false,
    fillMs: null,
    fillMinute: null,
    fillPrice: null,
    reason: ev.reason,
  }
}

export async function replayEntrySession(req: EntryReplayRequest): Promise<EntryReplayResponse> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(req.tradeDate) || !/^\d{4}-\d{2}-\d{2}$/.test(req.previousSession)) {
    throw new Error('opb_exec_entry_dates_invalid')
  }
  if (typeof req.nav !== 'number' || !Number.isFinite(req.nav) || req.nav <= 0) {
    throw new Error('opb_exec_entry_nav_invalid')
  }
  if (!Array.isArray(req.targets)) {
    throw new Error('opb_exec_entry_targets_invalid')
  }

  const meta = await parseExecutionParams(req.rawTradingConfig, req.rawRiskConfig)
  const { gateParams } = meta
  const entryConfig: NonNullable<SwingEntryInput['entryConfig']> = {
    orWindowMinutes: gateParams.orWindowMinutes,
    rsThreshold: gateParams.rsThreshold,
    atrMultiplier: gateParams.atrMultiplier,
    firstSignalStart: gateParams.firstSignalStart,
    firstSignalOffsetMinutes: gateParams.firstSignalOffsetMinutes,
    orTouchToleranceTicks: gateParams.orTouchToleranceTicks,
    rsBetaAdjusted: gateParams.rsBetaAdjusted,
    backfillCutoff: gateParams.backfillCutoff,
  }
  const unsupportedReasons: string[] = []
  if (entryConfig.rsBetaAdjusted) unsupportedReasons.push('rs_beta_adjusted_unsupported')

  const backfillCutoff = entryConfig.backfillCutoff
  const cutoffMs = backfillCutoff !== null ? Date.parse(`${req.tradeDate}T${backfillCutoff}:00+08:00`) : null
  const normalizedPlan = normalizeReplayPlan(req.plan)
  let validatedPlan: L4PortfolioPlan | null = null
  let baseReview: DailyPlanReview | null = null
  if (backfillCutoff !== null) {
    if (!Number.isFinite(cutoffMs)) {
      unsupportedReasons.push('backfill_cutoff_invalid')
    } else if (!normalizedPlan) {
      unsupportedReasons.push('backfill_plan_missing')
    } else {
      try {
        validatedPlan = validateL4PortfolioPlan(normalizedPlan)
        baseReview = validatedPlan.execution_review
          ? validateDailyReview(validatedPlan, validatedPlan.execution_review)
          : await sealDailyReview({
              plan: validatedPlan,
              tradeDate: req.tradeDate,
              contextHash: '0'.repeat(64),
              nowMs: Date.parse(`${req.tradeDate}T00:00:00+08:00`),
              restrictions: [],
            })
      } catch {
        unsupportedReasons.push('backfill_plan_invalid')
      }
    }
  }

  const flatOpen = req.flatOpen !== false

  const benchParsed = (req.benchmark?.rawKbars ?? [])
    .map(s12ResearchKbarRowToBar)
    .filter((b): b is IntradayRollingBar => b != null)
  const benchToday = sessionBars(benchParsed, req.tradeDate, { flatOpen })
  const benchPrevClose = req.benchmark?.previousClose

  const open = Date.parse(`${req.tradeDate}T09:00:00+08:00`)
  const end = open + SWING_LAST_ENTRY_MINUTE_FROM_OPEN * MIN
  const entryDeadlineMs = l4EntryDeadlineMs(req.tradeDate, {
    position: { l4EntryContinuationDeadline: gateParams.entryDeadlineTime },
  } as any)

  const results: Record<string, EntryReplayTargetResult> = {}

  interface PreparedEntryContext {
    sym: string
    target: EntryReplayTargetInput
    today: { bars: IntradayRollingBar[]; flat: number; unpatched: number }
    prev: { bars: IntradayRollingBar[]; flat: number; unpatched: number }
    pc: number
    rawPrevClose: number
    orHigh: number
    orLow: number
    baseInput: SwingEntryInput
  }

  const preparedTargets: PreparedEntryContext[] = []
  const donorSymbolsWithoutFirstSignal = new Set<string>()

  for (const target of req.targets) {
    const sym = String(target.symbol)
    const symParsed = (target.rawKbars ?? [])
      .map(s12ResearchKbarRowToBar)
      .filter((b): b is IntradayRollingBar => b != null)
    const today = sessionBars(symParsed, req.tradeDate, { flatOpen })
    const prev = sessionBars(symParsed, req.previousSession, { flatOpen })

    if (unsupportedReasons.length > 0) {
      results[sym] = {
        symbol: sym,
        status: 'exec_unavailable',
        filled: false,
        fillMs: null,
        fillMinute: null,
        fillPrice: null,
        reason: `exec_unavailable:${unsupportedReasons.join(',')}`,
        evidenceStatus: 'none',
        firstSignalMs: null,
        triggerMs: null,
        triggerKind: null,
        orHigh: null,
        orLow: null,
        flatOpenMinutes: today.flat,
        unpatchedMinutes: today.unpatched,
      }
      continue
    }

    const pc = target.previousClose
    const rawPrevClose = target.rawPreviousClose ?? pc

    if (
      pc == null || !Number.isFinite(pc) || pc <= 0
      || rawPrevClose == null || !Number.isFinite(rawPrevClose) || rawPrevClose <= 0
      || benchPrevClose == null || !Number.isFinite(benchPrevClose) || benchPrevClose <= 0
      || today.bars.length === 0
      || benchToday.bars.length === 0
    ) {
      results[sym] = {
        symbol: sym,
        status: 'execution_unknown',
        filled: false,
        fillMs: null,
        fillMinute: null,
        fillPrice: null,
        reason: 'execution_unknown',
        evidenceStatus: 'none',
        firstSignalMs: null,
        triggerMs: null,
        triggerKind: null,
        orHigh: null,
        orLow: null,
        flatOpenMinutes: today.flat,
        unpatchedMinutes: today.unpatched,
      }
      continue
    }

    const budget = target.deltaWeight * req.nav
    const isAdd = target.isAdd ?? (target.currentWeight > 0)
    const l4TargetContinuation = isAdd && (target.targetWeight * req.nav >= gateParams.minPositionValue)
    const minGate = entryMinPositionGate({
      txValue: budget,
      minPositionValue: gateParams.minPositionValue,
      authorizedL4Partial: false,
      l4TargetContinuation,
      l4DailyPlanFirstWholeLot: false,
      authorizedTotalValue: budget,
    })
    if (minGate === 'below_min') {
      results[sym] = {
        symbol: sym,
        status: 'unfilled',
        filled: false,
        fillMs: null,
        fillMinute: null,
        fillPrice: null,
        reason: 'allocator_budget_below_min',
        evidenceStatus: 'none',
        firstSignalMs: null,
        triggerMs: null,
        triggerKind: null,
        orHigh: null,
        orLow: null,
        flatOpenMinutes: today.flat,
        unpatchedMinutes: today.unpatched,
      }
      continue
    }

    const computedOr = computeOpeningRangeFromSessionBars(
      today.bars,
      req.tradeDate,
      gateParams.orWindowMinutes,
      today.flat,
      today.unpatched,
    )
    if (!target.orRange && !computedOr) {
      results[sym] = {
        symbol: sym,
        status: 'execution_unknown',
        filled: false,
        fillMs: null,
        fillMinute: null,
        fillPrice: null,
        reason: 'execution_unknown',
        evidenceStatus: 'none',
        firstSignalMs: null,
        triggerMs: null,
        triggerKind: null,
        orHigh: null,
        orLow: null,
        flatOpenMinutes: today.flat,
        unpatchedMinutes: today.unpatched,
      }
      continue
    }

    const orHigh = target.orRange?.high ?? computedOr!.orHigh
    const orLow = target.orRange?.low ?? computedOr!.orLow
    const orRange: { high: number; low: number } | undefined = target.orRange
      ? { high: target.orRange.high, low: target.orRange.low }
      : undefined
    const benchmarkBars = benchToday.bars

    const limitUp = resolveTwEquityPriceBand(pc).limitUp ?? Number.NaN
    const maxBuyPrice = normalizeTwLimitPrice(orHigh * (1 + gateParams.strongBreakoutMaxEntryChasePct), 'buy')

    const baseInput: SwingEntryInput = {
      tradeDate: req.tradeDate,
      nowMs: 0,
      label: 'start',
      bars: today.bars,
      benchmarkBars,
      previousClose: pc,
      benchmarkPreviousClose: benchPrevClose,
      benchmarkPriorCloses: [{ date: req.previousSession, close: benchPrevClose }],
      previousSession: req.previousSession,
      quote: { price: pc, observedAtMs: 0 },
      limitUp,
      maxBuyPrice,
      boughtToday: false,
      alreadyHeld: false,
      planReady: true,
      candidateAllowed: true,
      orRange,
      quoteMaxAgeMs: 10 * MIN,
      entryDeadlineMs,
      entryConfig,
    }

    if (backfillCutoff === null) {
      const evalInput: SwingEntryInput = {
        ...baseInput,
        nowMs: end + 30_000,
        quote: { price: pc, observedAtMs: end + 30_000 },
      }
      const ev = assessSecondBreakoutWithPriorWarmup(evalInput, prev.bars, req.previousSession, rawPrevClose, pc)
      results[sym] = simulateTargetExecutionFromEvidence({
        sym,
        tradeDate: req.tradeDate,
        pc,
        baseInput,
        ev,
        todayBars: today.bars,
        flatOpenMinutes: today.flat,
        unpatchedMinutes: today.unpatched,
        orHigh,
        orLow,
        entryDeadlineMs,
        secondWaitingDeadlineFill: gateParams.secondWaitingDeadlineFill,
        earliestFillMs: null,
      })
      continue
    }

    preparedTargets.push({ sym, target, today, prev, pc, rawPrevClose, orHigh, orLow, baseInput })
    if (!isAdd && target.currentWeight === 0 && target.deltaWeight > WEIGHT_SUPPORT) {
      const cutoffInput: SwingEntryInput = {
        ...baseInput,
        nowMs: cutoffMs! + 30_000,
        quote: { price: pc, observedAtMs: cutoffMs! + 30_000 },
      }
      const evAtCutoff = assessSecondBreakoutWithPriorWarmup(cutoffInput, prev.bars, req.previousSession, rawPrevClose, pc)
      if (isEligibleBackfillDonor({ action: evAtCutoff.status === 'passed' ? 'pass' : 'defer', reason: evAtCutoff.reason, policy: SWING_POLICY_VERSION, atrOnce: evAtCutoff }, null)) {
        donorSymbolsWithoutFirstSignal.add(sym)
      }
    }
  }

  if (backfillCutoff === null) {
    return { meta, results }
  }

  if (unsupportedReasons.length > 0 || !validatedPlan || !baseReview || cutoffMs === null) {
    return { meta, results }
  }

  const feeLegs = decisionFees((req.rawTradingConfig as any).fees)
  const roundTripCost = feeLegs.buy_cost + feeLegs.sell_cost
  const heldSet = new Set<string>(
    req.activePositionSymbols !== undefined
      ? req.activePositionSymbols.map(String)
      : Object.entries(validatedPlan.targets)
          .filter(([, t]) => t.current_weight > WEIGHT_SUPPORT)
          .map(([s]) => s),
  )
  const blockedSet = new Set<string>((req.blockedSymbols ?? []).map(String))

  interface PreparedBackupContext {
    sym: string
    today: { bars: IntradayRollingBar[]; flat: number; unpatched: number }
    prev: { bars: IntradayRollingBar[]; flat: number; unpatched: number }
    pc: number
    rawPrevClose: number
    orHigh: number
    orLow: number
    baseInput: SwingEntryInput
  }

  const preparedBackups = new Map<string, PreparedBackupContext>()
  const candidatesWithFirstSignal = new Set<string>()
  // Statically eligible backups whose bars / previous close are absent from the replay archive.
  const candidatesDataMissing = new Set<string>()

  if (
    donorSymbolsWithoutFirstSignal.size > 0
    && benchPrevClose != null
    && Number.isFinite(benchPrevClose)
    && benchPrevClose > 0
    && benchToday.bars.length > 0
  ) {
    for (const cand of req.backfillCandidates ?? []) {
      const sym = String(cand.symbol)
      const planTarget = validatedPlan.targets[sym]
      if (
        !planTarget
        || planTarget.locked
        || planTarget.current_weight !== 0
        || planTarget.weight > WEIGHT_SUPPORT
        || (baseReview.weights[sym] ?? 0) > WEIGHT_SUPPORT
        || heldSet.has(sym)
        || blockedSet.has(sym)
        || typeof planTarget.expected_return_gross !== 'number'
        || !Number.isFinite(planTarget.expected_return_gross)
        || planTarget.expected_return_gross <= roundTripCost
      ) {
        continue
      }
      const pc = cand.previousClose
      const rawPrevClose = cand.rawPreviousClose ?? pc
      if (
        pc == null || !Number.isFinite(pc) || pc <= 0
        || rawPrevClose == null || !Number.isFinite(rawPrevClose) || rawPrevClose <= 0
      ) {
        candidatesDataMissing.add(sym)
        continue
      }
      const symParsed = (cand.rawKbars ?? [])
        .map(s12ResearchKbarRowToBar)
        .filter((b): b is IntradayRollingBar => b != null)
      const today = sessionBars(symParsed, req.tradeDate, { flatOpen })
      if (today.bars.length === 0) {
        candidatesDataMissing.add(sym)
        continue
      }
      const prev = sessionBars(symParsed, req.previousSession, { flatOpen })
      const computedOr = computeOpeningRangeFromSessionBars(
        today.bars,
        req.tradeDate,
        gateParams.orWindowMinutes,
        today.flat,
        today.unpatched,
      )
      if (!cand.orRange && !computedOr) continue
      const orHigh = cand.orRange?.high ?? computedOr!.orHigh
      const orLow = cand.orRange?.low ?? computedOr!.orLow
      const orRange: { high: number; low: number } | undefined = cand.orRange
        ? { high: cand.orRange.high, low: cand.orRange.low }
        : undefined
      const limitUp = resolveTwEquityPriceBand(pc).limitUp ?? Number.NaN
      const maxBuyPrice = normalizeTwLimitPrice(orHigh * (1 + gateParams.strongBreakoutMaxEntryChasePct), 'buy')
      const baseInput: SwingEntryInput = {
        tradeDate: req.tradeDate,
        nowMs: 0,
        label: 'start',
        bars: today.bars,
        benchmarkBars: benchToday.bars,
        previousClose: pc,
        benchmarkPreviousClose: benchPrevClose,
        benchmarkPriorCloses: [{ date: req.previousSession, close: benchPrevClose }],
        previousSession: req.previousSession,
        quote: { price: pc, observedAtMs: 0 },
        limitUp,
        maxBuyPrice,
        boughtToday: false,
        alreadyHeld: false,
        planReady: true,
        candidateAllowed: true,
        orRange,
        quoteMaxAgeMs: 10 * MIN,
        entryDeadlineMs,
        entryConfig,
      }
      const cutoffInput: SwingEntryInput = {
        ...baseInput,
        nowMs: cutoffMs + 30_000,
        quote: { price: pc, observedAtMs: cutoffMs + 30_000 },
      }
      const evAtCutoff = assessSecondBreakoutWithPriorWarmup(cutoffInput, prev.bars, req.previousSession, rawPrevClose, pc)
      if (isEligibleBackfillCandidate({ action: evAtCutoff.status === 'passed' ? 'pass' : 'defer', reason: evAtCutoff.reason, policy: SWING_POLICY_VERSION, atrOnce: evAtCutoff }, null, cutoffMs)) {
        candidatesWithFirstSignal.add(sym)
        preparedBackups.set(sym, { sym, today, prev, pc, rawPrevClose, orHigh, orLow, baseInput })
      }
    }
  }

  const selectBackfills = (withFirstSignal: ReadonlySet<string>) => selectL4InPlanBackfills({
    plan: validatedPlan!,
    review: baseReview!,
    tradeDate: req.tradeDate,
    nowMs: cutoffMs,
    backfillCutoff,
    roundTripCost,
    donorSymbolsWithoutFirstSignal,
    candidatesWithFirstSignal: withFirstSignal,
    activePositionSymbols: heldSet,
    blockedSymbols: blockedSet,
    maxPositions: meta.exitParams.maxPositions,
  })
  const transfers = selectBackfills(candidatesWithFirstSignal)

  // Fail closed like original targets do: if a backup without data would have been promoted had it signalled,
  // prod's choice is unknowable. Backups that could not win under the same prod selector never block the day.
  if (candidatesDataMissing.size > 0) {
    const undecidable = selectBackfills(new Set([...candidatesWithFirstSignal, ...candidatesDataMissing]))
      .map((t) => t.toSymbol)
      .filter((sym) => candidatesDataMissing.has(sym))
      .sort()
    if (undecidable.length > 0) {
      for (const target of req.targets) {
        const sym = String(target.symbol)
        const ctx = preparedTargets.find((p) => p.sym === sym)
        results[sym] = {
          symbol: sym,
          status: 'exec_unavailable',
          filled: false,
          fillMs: null,
          fillMinute: null,
          fillPrice: null,
          reason: `exec_unavailable:backfill_candidate_data_missing:${undecidable.join(',')}`,
          evidenceStatus: 'none',
          firstSignalMs: null,
          triggerMs: null,
          triggerKind: null,
          orHigh: null,
          orLow: null,
          flatOpenMinutes: ctx?.today.flat ?? 0,
          unpatchedMinutes: ctx?.today.unpatched ?? 0,
        }
      }
      return { meta, results }
    }
  }

  const backfilledFromSet = new Set(transfers.map((t) => t.fromSymbol))

  for (const ctx of preparedTargets) {
    if (backfilledFromSet.has(ctx.sym)) {
      results[ctx.sym] = {
        symbol: ctx.sym,
        status: 'unfilled',
        filled: false,
        fillMs: null,
        fillMinute: null,
        fillPrice: null,
        reason: 'l4_in_plan_backfilled',
        evidenceStatus: 'none',
        firstSignalMs: null,
        triggerMs: null,
        triggerKind: null,
        orHigh: ctx.orHigh,
        orLow: ctx.orLow,
        flatOpenMinutes: ctx.today.flat,
        unpatchedMinutes: ctx.today.unpatched,
      }
      continue
    }
    const evalInput: SwingEntryInput = {
      ...ctx.baseInput,
      nowMs: end + 30_000,
      quote: { price: ctx.pc, observedAtMs: end + 30_000 },
    }
    const ev = assessSecondBreakoutWithPriorWarmup(evalInput, ctx.prev.bars, req.previousSession, ctx.rawPrevClose, ctx.pc)
    results[ctx.sym] = simulateTargetExecutionFromEvidence({
      sym: ctx.sym,
      tradeDate: req.tradeDate,
      pc: ctx.pc,
      baseInput: ctx.baseInput,
      ev,
      todayBars: ctx.today.bars,
      flatOpenMinutes: ctx.today.flat,
      unpatchedMinutes: ctx.today.unpatched,
      orHigh: ctx.orHigh,
      orLow: ctx.orLow,
      entryDeadlineMs,
      secondWaitingDeadlineFill: gateParams.secondWaitingDeadlineFill,
      earliestFillMs: null,
    })
  }

  for (const transfer of transfers) {
    const ctx = preparedBackups.get(transfer.toSymbol)
    if (!ctx) continue
    const budget = transfer.weight * req.nav
    const minGate = entryMinPositionGate({
      txValue: budget,
      minPositionValue: gateParams.minPositionValue,
      authorizedL4Partial: false,
      l4TargetContinuation: false,
      l4DailyPlanFirstWholeLot: false,
      authorizedTotalValue: budget,
    })
    if (minGate === 'below_min') {
      results[ctx.sym] = {
        symbol: ctx.sym,
        status: 'unfilled',
        filled: false,
        fillMs: null,
        fillMinute: null,
        fillPrice: null,
        reason: 'allocator_budget_below_min',
        evidenceStatus: 'none',
        firstSignalMs: null,
        triggerMs: null,
        triggerKind: null,
        orHigh: ctx.orHigh,
        orLow: ctx.orLow,
        flatOpenMinutes: ctx.today.flat,
        unpatchedMinutes: ctx.today.unpatched,
      }
      continue
    }
    const evalInput: SwingEntryInput = {
      ...ctx.baseInput,
      nowMs: end + 30_000,
      quote: { price: ctx.pc, observedAtMs: end + 30_000 },
    }
    const ev = assessSecondBreakoutWithPriorWarmup(evalInput, ctx.prev.bars, req.previousSession, ctx.rawPrevClose, ctx.pc)
    results[ctx.sym] = simulateTargetExecutionFromEvidence({
      sym: ctx.sym,
      tradeDate: req.tradeDate,
      pc: ctx.pc,
      baseInput: ctx.baseInput,
      ev,
      todayBars: ctx.today.bars,
      flatOpenMinutes: ctx.today.flat,
      unpatchedMinutes: ctx.today.unpatched,
      orHigh: ctx.orHigh,
      orLow: ctx.orLow,
      entryDeadlineMs,
      secondWaitingDeadlineFill: gateParams.secondWaitingDeadlineFill,
      earliestFillMs: cutoffMs,
    })
  }

  const executionReview = transfers.length > 0
    ? await applyBackfillsToDailyReview({
        plan: validatedPlan,
        previous: baseReview,
        tradeDate: req.tradeDate,
        nowMs: cutoffMs,
        transfers,
      })
    : undefined

  return {
    meta,
    results,
    backfills: transfers,
    ...(executionReview ? { executionReview } : {}),
  }
}

export type ExitReplayNormalizedReason =
  | 'l4_unconditional'
  | 'l4_conditional'
  | 'ehat_decay'
  | 'hard_stop'
  | 'time_stop'
  | 'portfolio_risk'

export interface ExitReplayPositionInput {
  symbol: string
  shares: number
  originalShares: number
  entryDate: string
  entryPrice: number
  entryOrLow: number
  entryFillMs?: number | null
  swingState?: SwingPositionState | null
  priceAdjustments?: Array<{ effectiveDate: string; factor: number }>
  priorCloses?: Array<{ date: string; close: number }>
  rawKbars: S12KbarRow[]
  adjFactor?: number
  weakness?: number
}

export interface ExitReplayReplacementFillInput {
  symbol: string
  filled: boolean
  fillMs: number | null
  fillMinute?: string | null
  grossValue: number
  maxPrice?: number | null
}

export interface ExitReplayPortfolioRiskEventInput {
  minuteMs: number
  minute?: string
  targetExposure: number
  reason?: string
}

export interface ExitReplayRequest {
  mode?: 'exit'
  tradeDate: string
  signalDate?: string | null
  calendar: string[]
  rawTradingConfig: Record<string, unknown>
  rawRiskConfig?: Record<string, unknown> | null
  trancheNav: number
  plan: L4PortfolioPlan | null
  positions: ExitReplayPositionInput[]
  replacementFills?: ExitReplayReplacementFillInput[]
  portfolioRiskEvents?: ExitReplayPortfolioRiskEventInput[]
  flatOpen?: boolean
}

export interface ExitReplayEvent {
  symbol: string
  minuteMs: number
  minute: string
  shares: number
  rawPrice: number
  adjPrice: number
  reason: ExitReplayNormalizedReason
  rawReason: string
  selectedOwner: PositionExitOwner
}

export interface ExitReplayClosingPosition {
  symbol: string
  shares: number
  swingState: SwingPositionState
}

export interface ExitReplayResponse {
  meta: ParsedExecutionParamsMeta
  executionUnknownSymbols: string[]
  events: ExitReplayEvent[]
  closingPositions: Record<string, ExitReplayClosingPosition>
}

function normalizeReplayPlan(plan: L4PortfolioPlan | null | undefined): L4PortfolioPlan | null {
  if (!plan) return null
  // Counterfactual OPB arm re-solve plans carry execution_scope='counterfactual' (blocked from prod publish
  // by validateL4PortfolioPlan). Normalize only inside offline replay so prod guards stay untouched.
  if ((plan as any).execution_scope === 'counterfactual') {
    return { ...plan, execution_scope: 'paper' }
  }
  return plan
}

function normalizeExitReason(
  owner: PositionExitOwner,
  rawReason: string,
  exitRuleMode?: string,
): ExitReplayNormalizedReason {
  if (owner === 'portfolio_risk') return 'portfolio_risk'
  if (owner === 'l4_target') {
    return exitRuleMode && exitRuleMode !== 'unconditional' ? 'l4_conditional' : 'l4_unconditional'
  }
  if (rawReason === 'swing_ehat_decay') return 'ehat_decay'
  if (rawReason === 'swing_20_sessions') return 'time_stop'
  return 'hard_stop'
}

export async function replayExitSession(req: ExitReplayRequest): Promise<ExitReplayResponse> {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(req.tradeDate)) {
    throw new Error('opb_exec_exit_trade_date_invalid')
  }
  if (typeof req.trancheNav !== 'number' || !Number.isFinite(req.trancheNav) || req.trancheNav <= 0) {
    throw new Error('opb_exec_exit_nav_invalid')
  }
  if (!Array.isArray(req.positions) || !Array.isArray(req.calendar)) {
    throw new Error('opb_exec_exit_inputs_invalid')
  }

  const meta = await parseExecutionParams(req.rawTradingConfig, req.rawRiskConfig)
  const rules = swingExitRules(req.rawTradingConfig)
  const { exitParams } = meta
  const flatOpen = req.flatOpen !== false
  const normalizedPlan = normalizeReplayPlan(req.plan)

  const open = Date.parse(`${req.tradeDate}T09:00:00+08:00`)
  const last = open + 269 * MIN
  const minutes: number[] = []
  for (let t = open; t <= last; t += MIN) {
    if (t >= open + 265 * MIN && t < last) continue // 13:25-13:28
    minutes.push(t)
  }

  const executionUnknownSymbols: string[] = []
  const events: ExitReplayEvent[] = []
  const closingPositions: Record<string, ExitReplayClosingPosition> = {}

  interface LivePos {
    symbol: string
    shares: number
    originalShares: number
    entryDate: string
    entryFillMs: number | null
    swingState: SwingPositionState
    priorCloses: Array<{ date: string; close: number }>
    barByMs: Map<number, IntradayRollingBar>
    adjFactor: number
    weakness: number
    decayEvidence: ReturnType<typeof swingDecayEvidence> | null
    l4CacheKey: string | null
    l4CachedDecision: ExitDecision | null
  }

  const activePositions: LivePos[] = []
  for (const pos of req.positions) {
    const sym = String(pos.symbol)
    const swingState: SwingPositionState = pos.swingState
      ? { ...pos.swingState }
      : {
          policy: SWING_POLICY_VERSION,
          entryDate: pos.entryDate,
          entryPrice: pos.entryPrice,
          entryOrLow: pos.entryOrLow,
          ...(Array.isArray(pos.priceAdjustments) && pos.priceAdjustments.length > 0
            ? {
                priceAdjustments: pos.priceAdjustments.map((adj) => {
                  if (
                    !adj || typeof adj.effectiveDate !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(adj.effectiveDate)
                    || typeof adj.factor !== 'number' || !Number.isFinite(adj.factor) || adj.factor <= 0
                  ) {
                    throw new Error(`opb_exec_price_adjustment_invalid:${sym}`)
                  }
                  return { effectiveDate: adj.effectiveDate, factor: adj.factor }
                }),
              }
            : {}),
        }
    const parsed = (pos.rawKbars ?? [])
      .map(s12ResearchKbarRowToBar)
      .filter((b): b is IntradayRollingBar => b != null)
    const sb = sessionBars(parsed, req.tradeDate, { flatOpen })
    if (sb.bars.length === 0) {
      executionUnknownSymbols.push(sym)
      closingPositions[sym] = { symbol: sym, shares: pos.shares, swingState }
      continue
    }

    const decayEvidence = (
      rules.decay
      && pos.entryFillMs == null
      && normalizedPlan != null
      && req.signalDate != null
      && req.signalDate >= pos.entryDate
    )
      ? swingDecayEvidence(normalizedPlan as any, sym, req.signalDate)
      : null

    activePositions.push({
      symbol: sym,
      shares: pos.shares,
      originalShares: pos.originalShares,
      entryDate: pos.entryDate,
      entryFillMs: pos.entryFillMs ?? null,
      swingState,
      priorCloses: pos.priorCloses ?? [],
      barByMs: new Map(sb.bars.map((b) => [b.startMs, b])),
      adjFactor: pos.adjFactor != null && Number.isFinite(pos.adjFactor) && pos.adjFactor > 0 ? pos.adjFactor : 1.0,
      weakness: pos.weakness != null && Number.isFinite(pos.weakness) ? pos.weakness : 0,
      decayEvidence,
      l4CacheKey: null,
      l4CachedDecision: null,
    })
  }

  const riskEventsByMs = new Map<number, ExitReplayPortfolioRiskEventInput[]>()
  for (const ev of req.portfolioRiskEvents ?? []) {
    const list = riskEventsByMs.get(ev.minuteMs) ?? []
    list.push(ev)
    riskEventsByMs.set(ev.minuteMs, list)
  }

  const replacementFills = req.replacementFills ?? []

  for (const m of minutes) {
    // E7 portfolio de-risk events at minute m (if any).
    const riskEvents = riskEventsByMs.get(m)
    const riskDecisionsBySymbol = new Map<string, ExitDecision>()
    if (riskEvents && riskEvents.length > 0) {
      // Pick the tightest targetExposure if multiple events fire on the same minute.
      const riskEv = riskEvents.reduce((best, next) => next.targetExposure < best.targetExposure ? next : best)
      const holdingsAtM: PortfolioDeRiskHolding[] = []
      for (const p of activePositions) {
        if (p.shares <= 0) continue
        if (p.entryFillMs != null && m < p.entryFillMs) continue
        const bar = p.barByMs.get(m)
        if (!bar) continue
        holdingsAtM.push({ symbol: p.symbol, shares: p.shares, price: bar.close, weakness: p.weakness })
      }
      if (holdingsAtM.length > 0) {
        const deRisk = buildPortfolioDeRiskPlan({
          totalPortfolio: req.trancheNav,
          targetExposure: riskEv.targetExposure,
          holdings: holdingsAtM,
          minTradeValue: exitParams.minPositionValue,
        })
        for (const [sym, sellShares] of Object.entries(deRisk.reductions)) {
          const p = activePositions.find((x) => x.symbol === sym)
          if (!p || sellShares <= 0) continue
          riskDecisionsBySymbol.set(sym, {
            action: sellShares === p.shares ? 'full_sell' : 'partial_sell',
            sellShares,
            exitIntentKind: 'risk_stop',
            reason: riskEv.reason || '[PortfolioRisk] portfolio_derisk',
          })
        }
      }
    }

    for (const p of activePositions) {
      if (p.shares <= 0) continue
      if (p.entryFillMs != null && m < p.entryFillMs) continue
      const bar = p.barByMs.get(m)
      if (!bar) continue
      const price = bar.close

      // 1. Position policy (E3 decay, E4 hard stop, E5 time stop, or non-R33 ORL).
      const step = stepSwingExit(
        p.swingState,
        {
          closes: p.entryFillMs != null ? [] : p.priorCloses,
          calendar: req.calendar,
          decayEvidence: p.entryFillMs != null ? null : p.decayEvidence,
          signalDate: req.signalDate ?? null,
          date: req.tradeDate,
          nowMs: m,
          price,
        },
        rules,
      )
      p.swingState = step.state
      const positionDecision = step.decision

      // 2. E7 portfolio risk decision (if any).
      const riskDecision = riskDecisionsBySymbol.get(p.symbol) ?? null

      // 3. L4 target decision (E1 unconditional / E2 conditional), skipped on protective full sell or risk decision.
      let l4Decision: ExitDecision | null = null
      const exitRule = normalizedPlan?.sealed_execution?.exit_rules[p.symbol]
      if (!riskDecision && positionDecision.action !== 'full_sell' && normalizedPlan != null) {
        const planTarget = normalizedPlan.targets[p.symbol]
        const reviewedWeight = normalizedPlan.execution_review?.weights[p.symbol] ?? planTarget?.weight
        if (planTarget && !planTarget.locked) {
          let gate = { satisfied: true, coverage: 1 }
          if (exitRule && exitRule.mode === 'retain_until_next_seal') {
            gate = { satisfied: false, coverage: 0 }
          } else if (exitRule && exitRule.mode === 'selected_ready_or_filled') {
            const evidenceAtM: Record<string, RotationCandidateEvidence> = {}
            for (const rf of replacementFills) {
              if (!rf.filled || rf.fillMs == null || rf.fillMs > m) continue
              const prevCredit = evidenceAtM[rf.symbol]?.grossCredit ?? 0
              evidenceAtM[rf.symbol] = {
                grossCredit: prevCredit + rf.grossValue,
                preparedGross: 0,
              }
            }
            const coverage = rotationCreditCoverage(exitRule.credits ?? [], evidenceAtM, m)
            gate = { satisfied: coverage >= 1 - 1e-9, coverage }
          }
          const minSharesRatio = exitParams.minPositionValue > 0 ? exitParams.minPositionValue / price : 0
          const nearBoundary = Math.abs(minSharesRatio - Math.round(minSharesRatio)) < 1e-9
          const minSharesKey = nearBoundary ? `p:${price}` : `m:${Math.ceil(minSharesRatio)}`
          const desiredKey = normalizedPlan.execution_review
            ? 'rev'
            : `d:${Math.floor(req.trancheNav * (reviewedWeight ?? 0) / price)}`
          const l4Key = `${p.shares}|${gate.satisfied ? 1 : 0}|${gate.coverage}|${desiredKey}|${minSharesKey}`
          if (p.l4CacheKey === l4Key) {
            l4Decision = p.l4CachedDecision
          } else {
            const l4Res = l4ExitShares({
              plan: normalizedPlan,
              symbol: p.symbol,
              shares: p.shares,
              originalShares: p.originalShares,
              price,
              nav: req.trancheNav,
              minTradeValue: exitParams.minPositionValue,
              gate,
            })
            l4Decision = l4Res.decision
            p.l4CacheKey = l4Key
            p.l4CachedDecision = l4Decision
          }
        }
      }

      // 4. Prod exit arbitration.
      const resolution = resolvePositionExit({
        positionShares: p.shares,
        positionDecision,
        l4Decision,
        riskDecision,
      })

      if (resolution.decision.action !== 'hold') {
        const sellShares = resolution.decision.action === 'full_sell'
          ? p.shares
          : (resolution.decision.sellShares ?? 0)
        if (sellShares > 0) {
          events.push({
            symbol: p.symbol,
            minuteMs: m,
            minute: formatTwMinute(m),
            shares: sellShares,
            rawPrice: price,
            adjPrice: price * p.adjFactor,
            reason: normalizeExitReason(
              resolution.evidence.selected_owner,
              resolution.decision.reason,
              exitRule?.mode,
            ),
            rawReason: resolution.decision.reason,
            selectedOwner: resolution.evidence.selected_owner,
          })
          p.shares -= sellShares
        }
      }
    }
  }

  for (const p of activePositions) {
    closingPositions[p.symbol] = {
      symbol: p.symbol,
      shares: p.shares,
      swingState: p.swingState,
    }
  }

  return {
    meta,
    executionUnknownSymbols,
    events,
    closingPositions,
  }
}
