import { createSwingEntryAssessor } from './paperSwingAssessment'
import { shioajiBookObservation, validatedBookL5 } from './paperExecutionBook'
import { getPrevTradingDay } from './paperMarketData'
import { SWING_POLICY_VERSION, SWING_LAST_ENTRY_MINUTE_FROM_OPEN, swingExitRules, type SwingEntryDecision } from './paperSwingPolicy'
import { executeContinuousPaperBatch } from './paperContinuousExecution'
import { assertPgPositionUnchanged } from './paperSellTransaction'
import {
  isPgLockTimeoutError,
  paperAccountHeadLock,
  withDomainTransaction,
  withIndependentDomainTransaction,
} from './pgDomainTransaction'
import { writeSwingState, readSwingFillExit } from './paperSwingLifecycle'
import { swingExecutionAuthorization, swingExecutionRejection } from './paperSwingExecution'
import { applyBackfillsToDailyExecutionPlan, dailyPlanOwner, readL4ExecutionPlan as readL4PortfolioPlan } from './paperDailyPlanRuntime'
import { checkL4BackfillPlanGuard, evaluateL4InPlanBackfills } from './paperDailyPlan'
import { requestL4Replan, flushL4Replans } from './l4Replan'
import { getPrevTradingDay as getL4PreviousSession } from './paperMarketData'
import { assertL4PlanCurrentPolicy, planIdFromWatchPoints, l4ExecutionTargetForSymbol, l4TargetExecutionDecision, minOrderTopUpBudget, type L4PortfolioPlan } from './l4PortfolioPlan'
import { isCorrelationWaitingForPairedExit } from './l4CorrelatedExitGuard'
export { isCorrelationWaitingForPairedExit } from './l4CorrelatedExitGuard'
import { paperExecutionDate, paperExecutionNow, paperAccountId, paperExecutionFetch, paperExecutionUUID } from './paperExecutionScope'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sendDiscordNotification, writeSystemLog } from './notify'
import { decisionFees, executionQuoteMaxAgeMs, getCurrentRegime as getCurrentSltpRegime, getTradingConfig, L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT, l4EntryContinuationDeadlineMs, l4EntryDeadlineMs, l4SecondWaitingDeadlineFillEnabled, l5MinDepthLevels, resolveSltpForRegime, resolveSwingEntryConfig, type TradingConfig } from './tradingConfig'
import { batchGetExecutionOrderbooks, batchGetIntradayOHLC, batchGetIntradayPrices, isCallAuctionOrderbookStatus, orderbookDiagnosticFields, type IntradayOHLC } from './paperIntradayData'
import { executionBookQuoteAgeMs, executionBookSourceFromLotType, executionBookTimingAges, intradayQuoteObservedAtMs } from './executionBookTiming'
import { INTRADAY_PRICE_DISPLAY_MAX_AGE_MS, putIntradayPrice } from './paperIntradayPriceCache'
import { batchGetAtrByDomain } from './paperMarketDomainData'
import { calcCommission, calcTax, resolveLimitBuyFill } from './paperTradeMath'
import { matchPaperOrderAgainstAuthoritativeDepth } from './paperOrderBookMatcher'
import { forceDayTradeClose, pollIntradayStopLoss, type IntradayStopLossPollResult } from './paperExitTasks'
import {
  loadPendingBuySnapshot,
  markPendingBuyExecutionEvents,
  orderPendingBuysForExecution,
  persistPendingBuyActiveState,
  recordPendingBuyAuditOnly,
  type PendingBuy,
  type PendingBuyWeightOf,
} from './pendingBuyStore'
import type { PendingBuyExecutionEvent, PendingBuyTerminalExecutionStatus } from './pendingBuyExecutionState'
import { checkCircuitBreakersForDomains } from './pendingBuyOrchestrator'
import { mergeIntradayPortfolioRisk, readP9IntradayHalt, checkP9IntradayDrawdown } from './intradayPortfolioRisk'
import { checkP8DailyPnl } from './riskChecks/p8DailyPnl'
import { riskNameCap } from './riskPositionSizing'
import { acquirePaperBuyIntent, completePaperBuyIntent, l4BuySettlementStatements } from './paperOrderIntent'
import { L4_ENTRY_CONTINUATION_UNTIL_NOTE, l4ContinuationUntilMs, readL4EntryContinuation, recordL4EntryCappedCompletion, validateEntryAuthorization, type L4EntryAuthorization, type L4EntryContinuation } from './l4EntryContinuation'
import { evaluatePreTradeExecution, type PreTradeMomentumContext, type PreTradeOhlcvTradePlan } from './preTradeExecutionPolicy'
import { resolveAdaptiveExecutionPolicy } from './executionAdaptivePolicy'
import {
  buildFinLabL5MarketDataDetail,
  evaluateL5OrderBookPersistence,
  fetchFinLabL5MarketDataSnapshot,
  normalizeFinLabL5Quote,
  quoteQualityFromL5,
  type FinLabL5Quote,
  type L5QuoteQuality,
} from './finlabL5MarketData'
import { fetchFinLabExecutionPreview } from './finlabExecutionPreviewClient'
import { buildStockVisionOrderIntent } from './stockvisionOrderIntent'
import { buildPaperBrokerReconciliation } from './paperBrokerReconciliation'
import { resolveAuthoritativeBuyExecutionSnapshot, type AuthoritativeSourceMaxAgeMs } from './authoritativeExecutionSnapshot'
import { buildTwOrderLegs, getTwTickSize, normalizeTwFilledSharesForRequestedOrder, normalizeTwLimitPrice } from './twMarketRules'
import {
  normalizeTwEquityStopPrice,
  normalizeTwEquityTargetPrice,
  resolveTwEquityExecutionGate,
  resolveTwEquityPriceBand,
} from './twEquityMarketContract'
import {
  buildIntradayTechnicalSnapshot,
  resolveIntradayTechnicalDecision,
} from './intradayTechnicalSnapshot'
import { buildCanonicalTradeLifecycle, serializeCanonicalTradeLifecycle } from './canonicalTradeLifecycle'
import {
  acquireIntradayExecutionLeaseYieldingToEod,
  refreshIntradayExecutionLease,
  releaseIntradayExecutionLease,
} from './intradayExecutionLease'
import { loadIntradayTechnicalRollingBars, loadOr15AuthoritativeMinuteBars, rollingBarsToOhlcvRows } from './s12RuntimeBars'
import { assessOr15NetRewardRisk } from './or15PaperPricePolicy'
import { buildOr15ExecutionPlan, capOr15PlanByCosts } from './or15ExecutionPlan'
import { getTwClockParts, isTwIntradayTradingMinute } from './twMarketSession'
import {
  appendPendingBuyExecutionNote,
  applyPendingBuyExecutionStatusUpdates,
  extractPartialFillRemaining,
  type PendingBuyActiveExecutionStatus,
} from './pendingBuyExecutionState'
import { evaluatePartialFillRemainingPolicy } from './partialFillRemainingPolicy'
import { formatExecutionStatusEvent } from './executionEvent'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { runLiveExecutionShadow } from './liveExecutionShadow'
import { computeProjectedVolumeRatio } from './preTradeMomentum'
import { computePaperPositionValuation, computePaperTotalValue, getUnsettledSettlementSummary, requireCompletePaperPositionValue } from './paperAccountValue'
import { corporateAccountRiskBounds } from './paperCorporateActions'
import { loadTradingRestrictionBuckets } from './tradingRestrictions'
import { checkSymbolCooldown, createEnvCooldownAlertHandler } from './postExit'
import {
  recordHaltedHoldingNoOrderEventOnce,
  resolveConfirmedHaltedHoldings,
  type HaltedHoldingRecord,
} from './haltedHoldings'
import {
  computeP9UpperBoundProofNav,
  recordSubstituteValuationAuditOnce,
  resolveHoldingValuations,
} from './holdingValuation'
import { readScoreV2Snapshot } from './scoreV2Taxonomy'
import {
  buildFiveSlotCapitalPlan,
  buildFiveSlotExecutionDecision,
  formatFiveSlotDecisionWatchPoint,
  type FiveSlotDecision,
  type FiveSlotCandidate,
  type FiveSlotHolding,
} from './fiveSlotCapitalAllocator'
import { l4SparseSizingFromWatchPoints, resolveL4SparseBudgetFloor } from './l4SparseAllocationSizing'
import { withD1ReadRetry } from './d1TransientRetry'
import { getRiskConfig, riskConfigUnavailable } from './riskConfig'
import { normalizeCanonicalMarketRiskLevel } from './marketRiskRuntime'

/** L2 medium-risk sizing scale for a canonical level; levels outside medium_risk_levels (default none) get 1. */
export function mediumRiskScaleFor(level: unknown, l2: { medium_risk_scale?: number; medium_risk_levels?: unknown }): number {
  const canonical = normalizeCanonicalMarketRiskLevel(level)
  const levels = Array.isArray(l2?.medium_risk_levels) ? l2.medium_risk_levels : []
  const scale = l2?.medium_risk_scale
  if (!canonical || !levels.includes(canonical)) return 1.0
  return typeof scale === 'number' && Number.isFinite(scale) ? Math.min(1, Math.max(0, scale)) : 1.0
}
import { validateOrder } from './validateOrder'
import { assessPositionCorrelation, loadCanonicalCorrelationPriceRows } from './positionRiskDistribution'
import {
  batchLoadOhlcvTradePlanLevels,
  formatOhlcvTradePlanWatchPoint,
  resolveOhlcvEntryPlan,
} from './ohlcvTradePlanLevels'
import { buildEntryPriceModelV2FromOhlcvPlan, buildVolumeProfileV2 } from './entryPriceModelV2'
import { buildPriceActionStructure } from './priceActionStructure'
import { assessOr15VwapEntry, type Or15VwapDecision } from './or15VwapEntry'
import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'
import { databaseForTable } from './dataDomainRegistry'
import {
  loadAverageMarketVolumeBySymbols,
  loadCoreStockIdentitiesBySymbols,
  loadPreviousMarketCloseBySymbols,
} from './stockIdentityMarketBridge'

const EXECUTION_RESTRICTED_REFRESH_TTL_MS = 30 * 60_000

function truthyFlag(value: unknown): boolean {
  const normalized = String(value ?? '').trim().toLowerCase()
  return normalized === '1' || normalized === 'true' || normalized === 'yes'
}

function enabledFlag(value: unknown, fallback = false): boolean {
  const normalized = String(value ?? '').trim().toLowerCase()
  if (!normalized) return fallback
  if (['0', 'false', 'no', 'off'].includes(normalized)) return false
  if (['1', 'true', 'yes', 'on'].includes(normalized)) return true
  return fallback
}

function optionalPositiveNumber(value: unknown, fallback: number): number {
  const n = Number(value)
  return Number.isFinite(n) && n > 0 ? n : fallback
}

function minutesSinceTwMarketOpen(hour: number, minute: number): number {
  return hour * 60 + minute - 9 * 60
}

function finiteNumber(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function positiveNumber(value: unknown): number | null {
  const n = finiteNumber(value)
  return n != null && n > 0 ? n : null
}

async function loadExecutionBlockedSymbols(env: Bindings, tradeDate: string): Promise<Set<string>> {
  const policy = await loadTradingRestrictionBuckets(env, tradeDate, {
    refreshOfficialIfStale: true,
    refreshTtlMs: EXECUTION_RESTRICTED_REFRESH_TTL_MS,
  }).catch(() => null)
  return policy?.hardBlockedSymbols ?? new Set<string>()
}

export interface IntradayTechnicalBaseline {
  obvTemperature60: number | null
  adaptiveRsiUpper50: number | null
}

// D1 caps bound parameters at 100 per query; 90 stock IDs + 1 beforeDate = 91 <= 100.
export const INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE = 90

export function buildIntradayTechnicalBaselineSql(chunkSize: number): string {
  if (!Number.isInteger(chunkSize) || chunkSize < 1 || chunkSize > INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE) {
    throw new RangeError(`invalid_intraday_technical_baseline_chunk_size:${chunkSize}`)
  }
  const valueRows = Array.from({ length: chunkSize }, () => '(?)').join(',')
  return `
      WITH s(id) AS (VALUES ${valueRows})
      SELECT ti.stock_id,
             ti.obv_temperature_60 AS obvTemperature60,
             ti.adaptive_rsi_upper_50 AS adaptiveRsiUpper50
        FROM s
        JOIN technical_indicators ti
          ON ti.stock_id = s.id
         AND ti.date = (
           SELECT t2.date
             FROM technical_indicators t2
            WHERE t2.stock_id = s.id
              AND t2.date < ?
            ORDER BY t2.date DESC
            LIMIT 1
         )
    `
}

export async function batchGetIntradayTechnicalBaselines(
  env: Bindings,
  symbols: string[],
  beforeDate: string,
): Promise<Map<string, IntradayTechnicalBaseline>> {
  const identities = await loadCoreStockIdentitiesBySymbols(env, symbols)
  const byId = new Map([...identities.values()].map((row) => [Number(row.id), row.symbol]))
  const out = new Map<string, IntradayTechnicalBaseline>()
  const ids = [...byId.keys()]
  for (let offset = 0; offset < ids.length; offset += INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE) {
    const chunk = ids.slice(offset, offset + INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE)
    const { results } = await databaseForDataDomain(env, 'market')
      .prepare(buildIntradayTechnicalBaselineSql(chunk.length))
      .bind(...chunk, beforeDate)
      .all<any>()
    for (const row of results ?? []) {
      const symbol = byId.get(Number(row.stock_id))
      if (!symbol || out.has(symbol)) continue
      out.set(symbol, {
        obvTemperature60: row.obvTemperature60 == null ? null : finiteNumber(row.obvTemperature60),
        adaptiveRsiUpper50: row.adaptiveRsiUpper50 == null ? null : finiteNumber(row.adaptiveRsiUpper50),
      })
    }
  }
  return out
}

function parseFinLabL5EventQuote(symbol: string, row: { created_at?: string | null; detail_json?: string | null }): FinLabL5Quote | null {
  try {
    const detail = row.detail_json ? JSON.parse(row.detail_json) : null
    if (!detail || typeof detail !== 'object') return null
    return normalizeFinLabL5Quote(symbol, {
      provider: detail.provider,
      price: detail.last_price,
      best_bid: detail.best_bid,
      best_ask: detail.best_ask,
      bid_prices: detail.bid_prices,
      ask_prices: detail.ask_prices,
      bid_volumes: detail.bid_volumes,
      ask_volumes: detail.ask_volumes,
      source_time: detail.source_time,
      received_at: detail.received_at ?? row.created_at,
      status: detail.status,
    }, row.created_at ? new Date(row.created_at) : paperExecutionDate())
  } catch {
    return null
  }
}

async function loadRecentFinLabL5QuoteHistory(
  env: Pick<Bindings, 'DB'>,
  tradeDate: string,
  symbol: string,
  currentQuote: FinLabL5Quote | null,
  limit = 5,
): Promise<FinLabL5Quote[]> {
  const cleanSymbol = String(symbol ?? '').trim()
  if (!cleanSymbol) return currentQuote ? [currentQuote] : []
  try {
    const previousLimit = Math.max(0, Math.min(20, Math.floor(limit)) - (currentQuote ? 1 : 0))
    const previousQuotes: FinLabL5Quote[] = []
    if (previousLimit > 0) {
      const { results } = await paperDomainDatabase(env).prepare(`
        SELECT detail_json, created_at
          FROM paper_execution_events
         WHERE trade_date = ?
           AND symbol = ?
           AND side = 'buy'
           AND event_type = 'finlab_l5_market_data'
         ORDER BY created_at DESC
         LIMIT ?
      `).bind(tradeDate, cleanSymbol, previousLimit).all<{ detail_json?: string | null; created_at?: string | null }>()
      for (const row of [...(results ?? [])].reverse()) {
        const quote = parseFinLabL5EventQuote(cleanSymbol, row)
        if (quote) previousQuotes.push(quote)
      }
    }
    return currentQuote ? [...previousQuotes, currentQuote] : previousQuotes
  } catch {
    return currentQuote ? [currentQuote] : []
  }
}

async function loadPreTradeMomentum(
  env: Bindings,
  cfg: Awaited<ReturnType<typeof getTradingConfig>>,
  symbol: string,
  price: number,
): Promise<PreTradeMomentumContext> {
  const proxyUrl = (env as any).SHIOAJI_PROXY_URL as string | undefined
  if (!proxyUrl) return { error: 'no_shioaji_proxy' }

  try {
    const auth = { Authorization: `Bearer ${(env as any).PROXY_SERVICE_TOKEN ?? ''}` }
    const snapRes = await paperExecutionFetch(`${proxyUrl}/snapshot/${symbol}`, {
      headers: auth,
      signal: AbortSignal.timeout(5000),
    })
    const snapData = snapRes.ok ? ((await snapRes.json()) as any)?.data : null
    if (!snapData) return { error: `snapshot_http_${snapRes.status}` }

    const trendRes = await paperExecutionFetch(`${proxyUrl}/trend/${symbol}?minutes=5`, {
      headers: auth,
      signal: AbortSignal.timeout(5000),
    })
    const trendData = trendRes.ok ? ((await trendRes.json()) as any) : null

    const avgVolumeLookbackDays = Math.max(1, Math.floor(Number(cfg.momentum?.avgVolumeLookbackDays ?? 20)))
    const avgVolume = await loadAverageMarketVolumeBySymbols(env, [symbol], undefined, avgVolumeLookbackDays)
    const avgVol = avgVolume.get(symbol) ?? 0
    const twNow = new Date(paperExecutionNow() + 8 * 3600_000)
    const minutesSinceOpen = Math.max(1, twNow.getUTCHours() * 60 + twNow.getUTCMinutes() - 9 * 60)
    const tradingMin = cfg.momentum?.tradingDayMinutes ?? 270
    const minutesFloor = cfg.momentum?.minutesFractionFloor ?? 0.1
    const timePct = Math.max(minutesFloor, minutesSinceOpen / tradingMin)
    const volumeRatio = computeProjectedVolumeRatio({
      intradayTotalVolume: snapData.total_volume,
      avgDailyVolumeShares: avgVol,
      elapsedSessionFraction: timePct,
      intradayVolumeLotSize: cfg.momentum?.intradayVolumeLotSize ?? 1000,
    })
    const rangePosition = snapData.high > snapData.low
      ? (price - snapData.low) / (snapData.high - snapData.low)
      : null

    return {
      volumeRatio,
      minVolumeRatio: cfg.momentum?.minVolumeRatio ?? 0.8,
      strongBreakoutVolumeRatio: cfg.momentum?.strongBreakoutVolumeRatio ?? 1.5,
      slope5min: trendData?.slope_5min ?? null,
      rangePosition,
      minRangePosition: cfg.momentum?.minRangePosition ?? 0.3,
      strongBreakoutRangePosition: cfg.momentum?.strongBreakoutRangePosition ?? 0.7,
      error: trendData ? null : `trend_http_${trendRes.status}`,
    }
  } catch (error) {
    return { error: error instanceof Error ? error.message : String(error) }
  }
}

async function hasFilledBuyToday(env: Bindings, symbol: string, today: string): Promise<boolean> {
  const existing = await paperDomainDatabase(env).prepare(
    "SELECT id FROM paper_orders WHERE account_id=? AND symbol=? AND side='buy' AND created_at >= ? LIMIT 1",
  ).bind(paperAccountId(), symbol, today).first<{ id: number }>()
  return Boolean(existing?.id)
}

function quoteAgeMs(quoteTime?: string): number | null {
  if (!quoteTime) return null
  const normalized = quoteTime.includes('T') ? quoteTime : quoteTime.replace(' ', 'T')
  const ts = new Date(normalized).getTime()
  if (!Number.isFinite(ts)) return null
  return Math.max(0, paperExecutionNow() - ts)
}

function bookConfirmationAgeMs(quote: IntradayOHLC): number | null {
  return quote.timingReceipt
    ? executionBookTimingAges(quote.timingReceipt, paperExecutionNow())?.quoteAgeMs ?? null
    : quoteAgeMs(quote.confirmationTime) ?? quote.quoteAgeMs ?? null
}

function pendingRunIdFromMeta(meta: Record<string, unknown> | undefined): number | null {
  const runId = Number(meta?.run_id)
  return Number.isFinite(runId) ? runId : null
}

const RETRYABLE_SIGNAL_RECHECK_STATUSES = new Set(['waiting_callback', 'stale_depth'])

/** board#249 Part C(a) / board#822: true when proxy diagnostic reports a call-auction / stabilization trial match. */
export function isCallAuctionDiagnostic(diagnostic: string | undefined): boolean {
  if (!diagnostic) return false
  return isCallAuctionOrderbookStatus(orderbookDiagnosticFields(diagnostic).status)
}

/** board#249 Part C(b): true only for transient waiting_callback / stale_depth orderbook misses (never call-auction statuses). */
export function isRetryableOrderbookDiagnostic(diagnostic: string | undefined): boolean {
  if (!diagnostic) return false
  return RETRYABLE_SIGNAL_RECHECK_STATUSES.has(orderbookDiagnosticFields(diagnostic).status)
}

/**
 * board#249 Arm ①: positive evidence that a pending target has no first signal before cutoff.
 * Fails closed on any assessor/data error, missing atrOnce, unknown status, or already-signaled state.
 */
export function isEligibleBackfillDonor(
  decision: SwingEntryDecision | undefined,
  barError: string | null | undefined,
): boolean {
  if (barError || !decision || decision.action !== 'defer') return false
  if (
    decision.reason === 'or15_market_data_unavailable'
    || decision.reason === 'swing_entry_config_invalid'
    || decision.reason === 'swing_opening_range_unverified'
  ) {
    return false
  }
  const atr = decision.atrOnce
  return Boolean(atr && atr.status === 'waiting' && atr.firstSignalMs == null)
}

/**
 * board#249 Arm ①: candidate eligibility matching replay249/replay.mts — requires positive
 * passed or weak_waiting evidence with firstSignalMs <= cutoffMs (never status:'unknown').
 */
export function isEligibleBackfillCandidate(
  decision: SwingEntryDecision | undefined,
  barError: string | null | undefined,
  cutoffMs: number,
): boolean {
  if (barError || !decision || !Number.isFinite(cutoffMs)) return false
  const atr = decision.atrOnce
  if (!atr) return false
  if (atr.status !== 'passed' && atr.status !== 'weak_waiting') return false
  return typeof atr.firstSignalMs === 'number' && Number.isFinite(atr.firstSignalMs) && atr.firstSignalMs <= cutoffMs
}

const BACKFILL_EVAL_CONCURRENCY = 4

export interface SignalBoundaryRecheckResult {
  recovered: Map<string, IntradayOHLC>
  retriesExecuted: number
  totalWaitMs: number
}

/**
 * board#249 Part C(b): bounded retry loop at the signal boundary minute for symbols whose
 * streaming orderbook returned waiting_callback or stale_depth. Never retries call-auction statuses
 * or terminal errors, and strictly enforces both maxRetries and maxWaitMs.
 */
export async function recheckSignalBoundaryOrderbooks(input: {
  symbols: string[]
  maxRetries: number
  maxWaitMs: number
  fetchOrderbooks: (symbols: string[]) => Promise<Map<string, IntradayOHLC>>
  getDiagnostic: (symbol: string) => string | undefined
  nowMs?: () => number
  sleep?: (ms: number) => Promise<void>
}): Promise<SignalBoundaryRecheckResult> {
  const recovered = new Map<string, IntradayOHLC>()
  if (input.symbols.length === 0) return { recovered, retriesExecuted: 0, totalWaitMs: 0 }
  const now = input.nowMs ?? paperExecutionNow
  const sleepFn = input.sleep ?? ((ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms)))
  const maxRetries = Math.max(0, Math.floor(input.maxRetries))
  const maxWaitMs = Math.max(0, Math.floor(input.maxWaitMs))
  const startedAtMs = now()

  const initial = await input.fetchOrderbooks(input.symbols)
  for (const [symbol, quote] of initial) recovered.set(symbol, quote)

  let retriesExecuted = 0
  let totalWaitMs = 0
  for (let retry = 1; retry <= maxRetries; retry += 1) {
    const remaining = input.symbols.filter(
      (symbol) => !recovered.has(symbol) && isRetryableOrderbookDiagnostic(input.getDiagnostic(symbol)),
    )
    if (remaining.length === 0) break
    const elapsedMs = Math.max(0, now() - startedAtMs)
    const remainingBudgetMs = maxWaitMs - elapsedMs
    if (remainingBudgetMs <= 0) break
    const stepMs = Math.min(remainingBudgetMs, Math.max(1, Math.floor(maxWaitMs / maxRetries)))
    await sleepFn(stepMs)
    totalWaitMs += stepMs
    retriesExecuted += 1
    const attempt = await input.fetchOrderbooks(remaining)
    for (const [symbol, quote] of attempt) recovered.set(symbol, quote)
  }
  return { recovered, retriesExecuted, totalWaitMs }
}

function shouldPersistActiveExecutionStatus(status: PendingBuyActiveExecutionStatus): boolean {
  return status === 'checked_waiting' ||
    status === 'requoted' ||
    status === 'partially_filled' ||
    status === 'quote_unavailable'
}

// Live's buy denominator. A repeat for an order is a no-op; an invalid value throws (CHECK).
export const PAPER_ORDER_SIZING_INSERT =
  'INSERT INTO paper_order_sizing_v1 (order_id, portfolio_value) VALUES (?, ?) ON CONFLICT(order_id) DO NOTHING'

async function runIntradayCheckUnlocked(env: Bindings, leaseRunId: string): Promise<IntradayStopLossPollResult> {
  const paperSwingOwner = env.PAPER_INTRADAY_ENTRY_OWNER === SWING_POLICY_VERSION
  const paperOr15Owner = paperSwingOwner || String(env.PAPER_INTRADAY_ENTRY_OWNER ?? '').trim() === 'or15_vwap_v1'
  const opsDb = databaseForDataDomain(env, 'ops')
  const { sendDailyDedupedDiscordAlert } = await import('./riskAudit')
  let cfg: TradingConfig
  try {
    cfg = await getTradingConfig(env.KV)
  } catch (err) {
    await sendDailyDedupedDiscordAlert(
      env,
      'trading_config_unreadable:intraday_check',
      '[TradingConfig/Alert] trading:config unreadable in runIntradayCheck: buys and sells halted until KV recovers.',
    )
    throw err
  }
  const riskCfg = await getRiskConfig(env.KV)
  const configuredMaxSingleNamePct = riskCfg.position.maxSingleNamePct
  const { hour: twHour, minute: twMin } = getTwClockParts()
  const minutesSinceOpen = minutesSinceTwMarketOpen(twHour, twMin)
  const isMarketOpen = isTwIntradayTradingMinute()

  if (!isMarketOpen) return { status: 'healthy_empty', positions: 0, quoted: 0, missing_symbols: [] }
  const {
    DomainRoutingConfigError,
    PgExecutionError,
    PgTransportUnavailableError,
    freezeFlowRouting,
  } = await import('./pgNativeRouting')
  let executionRouting: import('./pgNativeRouting').FlowRoutingContext | null = null
  let executionRoutingError: unknown = null
  try {
    executionRouting = await freezeFlowRouting(env, ['execution'])
  } catch (err) {
    // F8 (Wei 12/25 AQ「買停，賣照常」): capture routing error so pollIntradayStopLoss
    // still runs stop-loss/de-risk sells, then halt BEFORE any new-buy evaluation below!
    executionRoutingError = err
  }
  const today = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  if (!await refreshIntradayExecutionLease(opsDb, leaseRunId)) {
    throw new Error('intraday_execution_lease_lost_after_precheck')
  }

  const cancelUnfilledPendingBuysBeforeClose = async (): Promise<void> => {
    const pendingSnapshot = await withD1ReadRetry(
      'close_pending_snapshot',
      'pending_buy_state',
      () => loadPendingBuySnapshot(env, today, { allowFallbackRecent: false }),
    )
    if (pendingSnapshot.pendingBuys.length > 0) {
      const pendingBuys = pendingSnapshot.pendingBuys
      const cancelled = pendingBuys.map((b) => b.symbol).join(', ')
      console.log(`[Intraday] cancelling unfilled pending buys before close: ${cancelled}`)
      void sendDiscordNotification(
        (env as any).DISCORD_WEBHOOK_URL,
        `Cancel unfilled pending buys before close\n${pendingBuys.map((b) => `- ${b.symbol} ${b.name} @ $${b.ml_entry_price}`).join('\n')}`,
      )
      await markPendingBuyExecutionEvents(
        env,
        today,
        pendingBuys,
        pendingBuys.map((item) => ({ symbol: item.symbol, status: 'cancelled', reason: 'rod_cancelled' })),
        { stage: 'intraday_close', reason: 'rod_cancelled' },
      )
    }
  }
  const baseCb = await checkCircuitBreakersForDomains(env, cfg, env.KV)
  // board#802 (v1.3 R0b, CR F2): isolate pollIntradayStopLoss errors so new-buy evaluation still runs
  // for this minute (never swallow global lease_lost or paper_execution_scope errors).
  const { ExitPreconditionUnreadableError } = await import('./paperExitTasks')
  let holdingPoll: Awaited<ReturnType<typeof pollIntradayStopLoss>>
  try {
    holdingPoll = await pollIntradayStopLoss(env, baseCb, executionRouting, {
      routingError: executionRoutingError,
      haltOnBrokerDisconnect: true,
    })
  } catch (error) {
    // F3 (Card #953 CR r3) + CR r5 Polish #1: Never swallow unreadable holdings/broker-quote preconditions
    // into board#802 catch — halt both sells AND new buys immediately, while still cancelling unfilled
    // pending buys after 13:21/13:25 before rethrowing!
    if (
      error instanceof ExitPreconditionUnreadableError ||
      error instanceof DomainRoutingConfigError ||
      error instanceof PgTransportUnavailableError ||
      error instanceof PgExecutionError
    ) {
      if (twHour === 13 && twMin >= (paperSwingOwner ? 21 : 25)) {
        await cancelUnfilledPendingBuysBeforeClose().catch((cancelErr) => {
          console.error(
            '[Intraday/F8] 13:25 cancel unfilled pending buys failed:',
            cancelErr instanceof Error ? cancelErr.message : String(cancelErr),
          )
        })
      }
      throw error
    }
    const msg = error instanceof Error ? error.message : String(error)
    if (/lease_lost|paper_execution_scope/i.test(msg)) throw error
    console.error(`[Intraday] pollIntradayStopLoss failed (continuing to new-buy evaluation): ${msg}`)
    await recordPaperExecutionEvent(env, {
      tradeDate: today,
      side: 'sell',
      eventType: 'paper_order',
      status: 'error',
      reason: 'poll_intraday_stop_loss_failed',
      detail: { stage: 'poll_intraday_stop_loss', error: msg },
      source: 'run_intraday_check',
    }).catch(() => {})
    holdingPoll = { status: 'error', positions: 0, quoted: 0, missing_symbols: [] } as any
  }
  // F8 (Wei 12/25 AQ「買停，賣照常」): sell phase finished above.
  // Suggestion 4: still cancel unfilled pending buys at 13:25 before throwing!
  // Suggestion 1: emit daily-deduped Discord alert when buys halt due to unreadable routing config.
  if (executionRoutingError !== null || executionRouting === null) {
    if (twHour === 13 && twMin >= (paperSwingOwner ? 21 : 25)) {
      await cancelUnfilledPendingBuysBeforeClose().catch((err) => {
        console.error(
          '[Intraday/F8] 13:25 cancel unfilled pending buys failed:',
          err instanceof Error ? err.message : String(err),
        )
      })
    }
    const routingErr = executionRoutingError ?? new DomainRoutingConfigError('routing_not_frozen', 'execution')
    const reasonCode = routingErr instanceof DomainRoutingConfigError ? routingErr.code : 'routing_unavailable'
    await sendDailyDedupedDiscordAlert(
      env,
      `routing_unreadable_buy_halt:intraday:${reasonCode}`,
      `[Intraday/F8] New buys HALTED because execution routing config is unreadable (${reasonCode}); stop-loss/de-risk sells remain active.`,
    )
    throw routingErr
  }
  // After the buy window, cancelled pending rows no longer carry a plan reference.
  // Holding exits have already checked their own L4 target; do not revalidate a buy batch.
  if (cfg.l4Distribution && minutesSinceOpen < (paperSwingOwner ? SWING_LAST_ENTRY_MINUTE_FROM_OPEN+1 : 265)) {
    const signalDate = await getL4PreviousSession(databaseForDataDomain(env, 'core'), env.KV)
    if (!await flushL4Replans(env, signalDate)) return holdingPoll
    const latest = await readL4PortfolioPlan(env).catch(error=>{
      if(dailyPlanOwner(env) && String(error).includes('daily_plan_not_finalized'))return null
      throw error
    })
    if(dailyPlanOwner(env) && !latest)return holdingPoll
    if (!dailyPlanOwner(env) && latest && latest.signal_date===signalDate) {
      // Same cap as the plan's (l4AccountContext): share x E (with E-layer 30k cliff floor), without P7.
      const nameCap=riskNameCap({configuredSingleNameCap:configuredMaxSingleNamePct,greenTargetExposure:riskCfg.portfolio.greenTargetExposure,
        totalExposure:baseCb.targetExposurePct,halt:baseCb.halt,
        newBuyMinValue:{minPositionValue:cfg.position.minPositionValue,nav:latest.nav_at_decision}})
      if (latest.constraints.exposure_cap>(baseCb.targetExposurePct ?? 0)+1e-8 || latest.constraints.name_cap>nameCap+1e-8) {
        await requestL4Replan(env,latest.plan_id,[],'account_risk_changed')
        return holdingPoll
      }
    }
    const pendingState = await loadPendingBuySnapshot(env, today, { allowFallbackRecent: false })
    const allPlanIds = new Set(pendingState.pendingBuys.map(item => planIdFromWatchPoints(item.watch_points)))
    if (latest && (allPlanIds.size !== 1 || !allPlanIds.has(latest.plan_id))
      && pendingState.meta?.l4_plan_id !== latest.plan_id) {
      if (dailyPlanOwner(env)) {
        // Filled or cancelled items leave the snapshot: today's run with nothing
        // active has nothing left to execute. A missing run is still a mismatch.
        if (pendingState.source === 'none' || pendingState.pendingBuys.length > 0) throw new Error('daily_plan_pending_reference_mismatch')
      } else {
        const { setupMorningPendingBuys } = await import('./pendingBuyOrchestrator')
        await setupMorningPendingBuys(env)
      }
    }
  }

  const cb = mergeIntradayPortfolioRisk(
    baseCb,
    await readP9IntradayHalt(paperDomainDatabase(env), env.KV, paperAccountId(), today, {
      defaults: baseCb,
      effectiveBuy: baseCb.buyConfThreshold,
      effectiveSell: baseCb.sellConfThreshold,
    }),
  )
  if (!await refreshIntradayExecutionLease(opsDb, leaseRunId)) {
    throw new Error('intraday_execution_lease_lost_after_holding_poll')
  }

  if (twHour === 13 && twMin === 24) await forceDayTradeClose(env, cfg, today)
  if (twHour === 13 && twMin >= (paperSwingOwner ? 21 : 25)) {
    await cancelUnfilledPendingBuysBeforeClose()
    return holdingPoll
  }

  const pendingSnapshot = await withD1ReadRetry(
    'active_pending_snapshot',
    'pending_buy_state',
    () => loadPendingBuySnapshot(env, today, { allowFallbackRecent: false }),
  )
  let pendingBuys: PendingBuy[] = pendingSnapshot.pendingBuys
  if (pendingBuys.length === 0) return holdingPoll
  const pendingRunId = pendingRunIdFromMeta(pendingSnapshot.meta)
  let pendingSymbols = pendingBuys.map((b) => b.symbol)
  const quoteDiagnostics = new Map<string, string>()
  const onOrderbookDiagnostic = (symbol: string, diagnostic: string) => quoteDiagnostics.set(symbol, diagnostic)
  // Display quotes are observation data. Keep them fresh even when today's
  // portfolio risk gate blocks every buy.
  const ohlcMap = await batchGetIntradayOHLC(pendingSymbols, {
    SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
    PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
    requireBrokerQuote: true,
    onOrderbookDiagnostic,
  })
  const priceMap = new Map<string, number>()
  for (const [s, o] of ohlcMap) priceMap.set(s, o.last)
  await Promise.allSettled([...ohlcMap].map(([symbol, quote]) => {
    const ageMs = quoteAgeMs(quote.quoteTime)
    return quote.source === 'shioaji' && ageMs != null && ageMs <= INTRADAY_PRICE_DISPLAY_MAX_AGE_MS
      ? putIntradayPrice(env.KV, symbol, quote.last, undefined, {
        source: 'shioaji', quoteTime: quote.quoteTime, referencePrice: quote.referencePrice,
      })
      : Promise.resolve()
  }))

  {
    const { writeAuditEntry } = await import('./riskAudit')
    await writeAuditEntry(databaseForDataDomain(env, 'execution'), {
      triggerEvent: 'intraday_buy',
      decision: cb.halt ? 'halt' : 'executed',
      side: 'buy',
      riskState: cb,
    }, executionRouting, {
      policy: 'halt_on_failure',
      env,
    })
  }
  // board#249 Part B/C: resolve per-field swing entry constants & recheck limits without failing getTradingConfig.
  const swingEntryResolution = resolveSwingEntryConfig(cfg)
  if (paperSwingOwner && !swingEntryResolution.ok) {
    console.error(
      `[Intraday] swingEntry config invalid (fail-closed): ${swingEntryResolution.errors.map((e) => `${e.field}:${e.reason}`).join('; ')}`,
    )
  } else if (paperSwingOwner) {
    if (swingEntryResolution.warnings.length > 0) {
      const warnKey = `paper:alert:swing-entry-kv-warnings:${today}`
      console.warn(
        `[Intraday] swingEntry auxiliary/unknown KV fields degraded: ${swingEntryResolution.warnings.map((w) => `${w.field}:${w.reason}`).join('; ')}`,
      )
      const alreadyWarned = await env.KV.get(warnKey).catch(() => null)
      if (!alreadyWarned) {
        await env.KV.put(
          warnKey,
          JSON.stringify({
            tradeDate: today,
            warnings: swingEntryResolution.warnings,
            values: swingEntryResolution.values,
            recordedAt: paperExecutionDate().toISOString(),
          }),
          { expirationTtl: 86400 },
        ).catch(() => {})
        if ((env as any).DISCORD_WEBHOOK_URL) {
          void sendDiscordNotification(
            (env as any).DISCORD_WEBHOOK_URL,
            `⚠️ **trading:config position.swingEntry 欄位降級告警**（${today}）：以下輔助／未知欄位已降級為安全值，未阻斷核心進場：${swingEntryResolution.warnings.map((w) => `${w.field}(${w.reason})`).join(', ')}`,
          )
        }
      }
    }
    if (swingEntryResolution.missingFields.length > 0) {
      const alertKey = `paper:alert:swing-entry-kv-defaults:${today}`
      console.warn(`[Intraday] swingEntry KV fields absent, using defaults: ${swingEntryResolution.missingFields.join(',')}`)
      const alreadyAlerted = await env.KV.get(alertKey).catch(() => null)
      if (!alreadyAlerted) {
        await env.KV.put(
          alertKey,
          JSON.stringify({
            tradeDate: today,
            missingFields: swingEntryResolution.missingFields,
            defaults: swingEntryResolution.values,
            recordedAt: paperExecutionDate().toISOString(),
          }),
          { expirationTtl: 86400 },
        ).catch(() => {})
        if ((env as any).DISCORD_WEBHOOK_URL) {
          void sendDiscordNotification(
            (env as any).DISCORD_WEBHOOK_URL,
            `⚠️ **trading:config position.swingEntry 缺值告警**（${today}）：以下欄位未寫入 KV，暫以程式預設值執行：${swingEntryResolution.missingFields.join(', ')}`,
          )
        }
      }
    }
  }

  // Re-read the live stream book at the signal boundary after the initial quote pass.
  const sinceOpen = paperExecutionNow() - Date.parse(`${today}T09:00:00+08:00`)
  const firstSignalOffsetMs = swingEntryResolution.values.firstSignalOffsetMinutes * 60_000
  const signalWindowOpen = paperSwingOwner && sinceOpen >= firstSignalOffsetMs
    && sinceOpen < (SWING_LAST_ENTRY_MINUTE_FROM_OPEN + 1) * 60_000
    && sinceOpen % (5 * 60_000) < 60_000
  const quoteStreamRecheckAttempted = new Set<string>()
  let quoteStreamRecheckRetries = 0
  let quoteStreamRecheckWaitMs = 0
  if (signalWindowOpen && swingEntryResolution.ok) {
    const signalMs = paperExecutionNow() - sinceOpen % (5 * 60_000)
    const unconfirmed = pendingSymbols.filter((symbol) => {
      const quote = ohlcMap.get(symbol)
      return !quote || quote.bid == null || quote.ask == null
        || !Number.isFinite(Date.parse(quote.quoteTime ?? ''))
        || Date.parse(quote.quoteTime ?? '') < signalMs
    })
    if (unconfirmed.length > 0) {
      for (const symbol of unconfirmed) quoteStreamRecheckAttempted.add(symbol)
      const recheck = await recheckSignalBoundaryOrderbooks({
        symbols: unconfirmed,
        maxRetries: swingEntryResolution.values.signalRecheckMaxRetries,
        maxWaitMs: swingEntryResolution.values.signalRecheckMaxWaitMs,
        fetchOrderbooks: (batchSymbols) => batchGetExecutionOrderbooks(batchSymbols, {
          SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
          PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
          marketDataLotType: 'board_lot',
          onOrderbookDiagnostic,
        }),
        getDiagnostic: (symbol) => quoteDiagnostics.get(symbol),
      })
      quoteStreamRecheckRetries = recheck.retriesExecuted
      quoteStreamRecheckWaitMs = recheck.totalWaitMs
      const recovered = recheck.recovered
      for (const [symbol, quote] of recovered) {
        ohlcMap.set(symbol, quote)
        priceMap.set(symbol, quote.last)
      }
      await Promise.allSettled([...recovered].map(([symbol, quote]) => {
        const tradeMs = Date.parse(quote.lastTradeTime ?? '')
        return Number.isFinite(tradeMs) && tradeMs >= signalMs && tradeMs <= paperExecutionNow()
          ? putIntradayPrice(env.KV, symbol, quote.last, undefined, {
            source: 'shioaji', quoteTime: quote.lastTradeTime, referencePrice: quote.referencePrice,
          })
          : Promise.resolve()
      }))
    }
  }

  const swingSidecars = new Map<string,SwingEntryDecision>()
  const or15Sidecars = new Map<string, Or15VwapDecision>()
  const or15BarSources = new Map<string, string>()
  const or15BarErrors = new Map<string, string>()
  // PAPER-EXEC-FILL-GAP E1/E3: one entry deadline and one set of quote ages from trading:config, read once per tick.
  const entryDeadlineMs = l4EntryDeadlineMs(today, cfg)
  const quoteMaxAgeMs = executionQuoteMaxAgeMs(cfg)
  const sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs = {
    boardLot: quoteMaxAgeMs.l5Board,
    oddLot: quoteMaxAgeMs.l5OddLot,
    oddLotConnectionAlive: quoteMaxAgeMs.oddLotConnectionAlive,
    oddLotStaleBoardPriceMaxTicks: quoteMaxAgeMs.oddLotStaleBoardPriceMaxTicks,
  }
  const minDepthLevelsCfg = l5MinDepthLevels(cfg)
  const secondWaitingDeadlineFill = l4SecondWaitingDeadlineFillEnabled(cfg)
  const swingEntryAssessor = paperSwingOwner
    ? createSwingEntryAssessor(
      env,
      today,
      cfg.position.strongBreakoutMaxEntryChasePct,
      {
        entryDeadlineMs,
        quoteMaxAgeMs: quoteMaxAgeMs.signal,
        secondWaitingDeadlineFill,
        swingEntry: swingEntryResolution,
        betaRiskLimits: {
          correlationWindow: riskCfg.position.correlationWindow,
          minCorrelationOverlap: riskCfg.position.minCorrelationOverlap,
        },
      },
      async (pending, plan) => {
        if (!plan.execution_review || planIdFromWatchPoints(pending.watch_points) !== plan.plan_id) return null
        const continuation = await readL4EntryContinuation(env, today, pending.symbol, plan.plan_id, plan.execution_review.checksum)
        return continuation && continuation.remainingShares > 0 ? continuation.continuationUntilMs : null
      },
    )
    : null
  if (swingEntryAssessor) {
    // L4-FILL-WINDOW-EXTEND: the assessor asks for the deadline only once a signal's recovery window has passed.
    await Promise.all(pendingBuys.map(async pending => {
      const ohlc = ohlcMap.get(pending.symbol)
      const receipt = await swingEntryAssessor(pending,priceMap.get(pending.symbol) ?? NaN,ohlc)
      const a = receipt.assessment
      swingSidecars.set(pending.symbol,a)
      or15Sidecars.set(pending.symbol,{action:a.action,reason:a.reason,signalMs:a.signalMs??null,
        orHigh:a.orHigh??null,orLow:a.orLow??null,vwap:a.vwap??null,latestBarMs:a.signalMs??null})
      or15BarSources.set(pending.symbol,receipt.barSource)
      if(receipt.barError)or15BarErrors.set(pending.symbol,receipt.barError)
      await recordPaperExecutionEvent(env,{
        tradeDate:today,symbol:pending.symbol,side:'buy',eventType:'intraday_technical_decision',
        status:a.action,reason:a.reason,detail:{owner:SWING_POLICY_VERSION,signal:a,
          bar_source:receipt.barSource,bar_error:receipt.barError,
          ...(receipt.barDiagnostics?{bar_diagnostics:receipt.barDiagnostics}:{}),
          deadline_fill:receipt.deadlineFill ?? {eligible:false,reason:secondWaitingDeadlineFill?'not_evaluated':'deadline_fill_disabled'},
          book_source:executionBookSourceFromLotType(ohlc?.lotType),
          quote_age_ms:executionBookQuoteAgeMs(ohlc,paperExecutionNow()),
          s12_role:'not_in_entry_path',paper_only:true},
        pendingRunId,source:SWING_POLICY_VERSION,
      })
    }))
  }
  // PAPER-EXEC-FILL-GAP E4 / PAPER-HOLDING-QUOTE-GATE (Wei 11/30): a holding without a live quote no longer blocks
  // every new buy here. The AUD-20 valuation below owns it: such a holding is marked at the previous session's exact
  // close, and only a holding with neither mark blocks new exposure (intraday_nav_marks_missing).

  if (cb.halt) {
    const detail = [
      `status=${cb.marketRiskStatus ?? 'unknown'}`,
      `date=${cb.marketRiskDate ?? 'missing'}`,
      `level=${cb.marketRiskLevel ?? 'unknown'}`,
      `blockers=${(cb.marketRiskBlockers ?? []).join('|') || 'none'}`,
      `reason=${cb.reason ?? 'circuit_breaker'}`,
    ].join(';')
    const transition = applyPendingBuyExecutionStatusUpdates(
      pendingBuys,
      pendingBuys.map((item) => ({
        symbol: item.symbol,
        status: 'checked_waiting' as const,
        reason: 'portfolio_risk_halt',
        detail,
      })),
    )
    await persistPendingBuyActiveState(
      env,
      today,
      transition.activeItems as PendingBuy[],
      { stage: 'intraday_risk_gate', reason: 'portfolio_risk_halt', detail },
    )
    await Promise.all(pendingBuys.map((item) => recordPaperExecutionEvent(env, {
      tradeDate: today,
      symbol: item.symbol,
      side: 'buy',
      eventType: 'paper_order',
      status: 'blocked',
      reason: 'portfolio_risk_halt',
      detail: { circuit_breaker: cb },
      pendingRunId,
      source: 'canonical_market_risk_runtime_v1',
    })))
    return holdingPoll
  }

  const zeroPriceSymbols = pendingSymbols.filter((s) => !priceMap.has(s) || priceMap.get(s) === 0)
  // Card #208 §2.3 & r1 F1/F7: confirmed halted symbols on the pending buy list must not trigger quote errors
  // or orders; emit at most one daily halted-no-order event and skip them cleanly (even if non-held symbol is
  // not in held corporate-action coverage).
  const pendingHaltedResolution = zeroPriceSymbols.length > 0
    ? await resolveConfirmedHaltedHoldings(env, {
      sessionDate: today,
      symbols: zeroPriceSymbols,
      mode: 'intraday',
      liveQuotes: ohlcMap,
      reuseIntradayCache: true,
      refreshIfStale: true,
    })
    : {
      sessionDate: today,
      halted: new Map<string, HaltedHoldingRecord>(),
      confirmedHaltSymbols: new Set<string>(),
      confirmedHaltMeta: new Map(),
      blockers: [],
      cacheHit: false,
    }
  const haltedPendingSymbols = pendingHaltedResolution.confirmedHaltSymbols
  if (haltedPendingSymbols.size > 0) {
    await Promise.all([...haltedPendingSymbols].map((symbol) => {
      const meta = pendingHaltedResolution.halted.get(symbol) ?? pendingHaltedResolution.confirmedHaltMeta.get(symbol)
      if (!meta) return Promise.resolve(false)
      return recordHaltedHoldingNoOrderEventOnce(env, {
        tradeDate: today,
        symbol,
        haltedRecord: meta,
        source: 'intraday_entry',
        skippedPaths: ['intraday_buy'],
      })
    }))
  }
  const nonHaltedZeroPriceSymbols = zeroPriceSymbols.filter((symbol) => !haltedPendingSymbols.has(symbol))
  // board#249 Part C(a) / board#822: call-auction statuses (simtrade_active / simtrade_only) record defer/market_in_call_auction,
  // never error, and never submit an order.
  const simtradeSymbols = nonHaltedZeroPriceSymbols.filter((symbol) => isCallAuctionDiagnostic(quoteDiagnostics.get(symbol)))
  const simtradeSymbolSet = new Set(simtradeSymbols)
  const errorPriceSymbols = nonHaltedZeroPriceSymbols.filter((symbol) => !simtradeSymbolSet.has(symbol))
  if (simtradeSymbols.length > 0) {
    await Promise.all(simtradeSymbols.map((symbol) => {
      const diag = quoteDiagnostics.get(symbol)
      const simtradeStatus = orderbookDiagnosticFields(diag ?? '').status.trim().toLowerCase()
      return recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol,
        side: 'buy',
        eventType: paperOr15Owner ? 'intraday_technical_decision' : 's12_intraday_structure',
        status: 'defer',
        reason: 'market_in_call_auction',
        detail: {
          stage: 'authoritative_market_data',
          broker_quote_required: true,
          contract_bypass_allowed: false,
          simtrade_status: simtradeStatus,
          ...(simtradeStatus === 'simtrade_active' ? { simtrade_active: true } : {}),
          orderbook_diagnostic: diag ?? simtradeStatus,
          stream_recheck_attempted: quoteStreamRecheckAttempted.has(symbol),
          stream_recheck_retries: quoteStreamRecheckRetries,
          stream_recheck_wait_ms: quoteStreamRecheckWaitMs,
        },
        pendingRunId,
        source: paperOr15Owner ? 'or15_vwap_entry_v1' : 's12_intraday_structure',
      })
    }))
  }
  if (errorPriceSymbols.length > 0) {
    const errMsg = `Shioaji quote anomaly: ${errorPriceSymbols.join(',')}`
    console.error(`[Intraday] error ${errMsg}`)
    await env.KV.put(
      `scheduler:run:intraday-error:${today}`,
      JSON.stringify({ error: errMsg, symbols: errorPriceSymbols, timestamp: paperExecutionDate().toISOString() }),
      { expirationTtl: 86400 },
    )
    if ((env as any).DISCORD_WEBHOOK_URL) {
      void sendDiscordNotification(
        (env as any).DISCORD_WEBHOOK_URL,
        `Error **Shioaji quote missing** ${errMsg} (${errorPriceSymbols.length}/${pendingSymbols.length} symbols)`,
      )
    }
    await Promise.all(errorPriceSymbols.map((symbol) => recordPaperExecutionEvent(env, {
      tradeDate: today,
      symbol,
      side: 'buy',
      eventType: paperOr15Owner ? 'intraday_technical_decision' : 's12_intraday_structure',
      status: 'error',
      reason: paperOr15Owner ? 'or15_market_data_unavailable' : 's12_market_data_unavailable',
      detail: {
        stage: 'authoritative_market_data',
        broker_quote_required: true,
        contract_bypass_allowed: false,
        orderbook_diagnostic: quoteDiagnostics.get(symbol) ?? 'unavailable_without_proxy_diagnostic',
        stream_recheck_attempted: quoteStreamRecheckAttempted.has(symbol),
        stream_recheck_retries: quoteStreamRecheckRetries,
        stream_recheck_wait_ms: quoteStreamRecheckWaitMs,
      },
      pendingRunId,
      source: paperOr15Owner ? 'or15_vwap_entry_v1' : 's12_intraday_structure',
    })))
  }
  if (priceMap.size === 0) {
    if (errorPriceSymbols.length === 0 && simtradeSymbols.length === 0 && haltedPendingSymbols.size > 0) {
      return holdingPoll
    }
    if (errorPriceSymbols.length === 0 && simtradeSymbols.length > 0) {
      const callAuctionTransition = applyPendingBuyExecutionStatusUpdates(
        pendingBuys,
        pendingBuys.map((item) => ({
          symbol: item.symbol,
          status: 'checked_waiting' as const,
          reason: 'market_in_call_auction',
        })),
      )
      const simtradeStatuses = [...new Set(
        simtradeSymbols
          .map((symbol) => orderbookDiagnosticFields(quoteDiagnostics.get(symbol) ?? '').status.trim().toLowerCase())
          .filter(Boolean),
      )]
      const singleSimtradeStatus = simtradeStatuses.length === 1 ? simtradeStatuses[0] : 'mixed'
      await persistPendingBuyActiveState(
        env,
        today,
        callAuctionTransition.activeItems as PendingBuy[],
        {
          stage: 'authoritative_market_data',
          reason: 'market_in_call_auction',
          simtrade_status: singleSimtradeStatus,
          ...(singleSimtradeStatus === 'simtrade_active' ? { simtrade_active: true } : {}),
        },
      )
      return holdingPoll
    }
    const quoteUnavailableTransition = applyPendingBuyExecutionStatusUpdates(
      pendingBuys,
      pendingBuys.map((item) => ({
        symbol: item.symbol,
        status: 'quote_unavailable' as const,
        reason: 'authoritative_market_data_unavailable',
      })),
    )
    await persistPendingBuyActiveState(
      env,
      today,
      quoteUnavailableTransition.activeItems as PendingBuy[],
      { stage: 'authoritative_market_data', broker_quote_required: true },
    )
    throw new Error('intraday_authoritative_market_data_unavailable_all_symbols')
  }

  const acc = await withD1ReadRetry(
    'account_snapshot',
    'paper_accounts',
    () => paperDomainDatabase(env).prepare('SELECT cash, initial_cash FROM paper_accounts WHERE id=?').bind(paperAccountId()).first<any>(),
  )
  if (!acc) return holdingPoll
  const settledCash = Number(acc.cash ?? 0)
  const { getAvailableCash: getAvailCash } = await import('./dateUtils')
  const availableCash = await getAvailCash(paperDomainDatabase(env), paperAccountId(), { tradeDate: today, kv: env.KV })
  ;(acc as any).cash = availableCash
  if (availableCash < cfg.position.minCashToTrade) return holdingPoll

  const { results: positions } = await withD1ReadRetry(
    'position_snapshot',
    'paper_positions',
    () => paperDomainDatabase(env).prepare(
      'SELECT symbol, shares FROM paper_positions WHERE account_id=? AND shares>0',
    ).bind(paperAccountId()).all<any>(),
  )
  const posSymbols = (positions ?? []).map((p: any) => p.symbol)
  const posQuoteMap = await batchGetIntradayOHLC(posSymbols, {
    SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
    PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
    requireBrokerQuote: true,
  })
  const posQuotePriceMap = new Map<string, number>()
  // PAPER-EXEC-FILL-GAP E4(a): a holding quote older than the signal quote age (trading:config) is no live mark; the
  // holding is valued at the previous session's close below, as when its quote is missing.
  const holdingQuoteNowMs = paperExecutionNow()
  for (const [symbol, quote] of posQuoteMap) {
    const price = positiveNumber(quote.last)
    const observedAtMs = intradayQuoteObservedAtMs(quote, holdingQuoteNowMs)
    if (price != null && Number.isFinite(observedAtMs) && holdingQuoteNowMs - observedAtMs <= quoteMaxAgeMs.signal)
      posQuotePriceMap.set(symbol, price)
  }
  const previousSession = await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV, today)
  // Card #1023 #1: share ONE unified holding valuation resolver with paperExitTasks.ts
  // (live quote [fresh within quoteMaxAgeMs.signal] -> confirmed halted -> today's intraday_last -> prev_close -> resume-day pre-halt close).
  const entryHoldingValuation = await resolveHoldingValuations(env, {
    sessionDate: today,
    positions: (positions ?? []).map((pos: any) => ({
      symbol: String(pos.symbol ?? ''),
      shares: Number(pos.shares ?? 0),
    })),
    quoteMap: posQuoteMap,
    liveQuotePrices: posQuotePriceMap,
    requireExecutableLiveQuoteForSubstitutes: false,
    prevTradingDay: previousSession,
    useD1RetryForPrevClose: true,
    logPrefix: '[Allocator]',
  })
  const posHaltedResolution = entryHoldingValuation.haltedResult
  if (posHaltedResolution.halted.size > 0) {
    await Promise.all([...posHaltedResolution.halted.values()].map((record) => recordHaltedHoldingNoOrderEventOnce(env, {
      tradeDate: today,
      symbol: record.symbol,
      haltedRecord: record,
      source: 'intraday_nav_valuation',
      skippedPaths: ['intraday_buy'],
    })))
  }
  const positionValuation = computePaperPositionValuation({
    positions: (positions ?? []).map((pos: any) => ({
      symbol: String(pos.symbol ?? ''),
      shares: Number(pos.shares ?? 0),
    })),
    quotePrices: entryHoldingValuation.liveQuotePrices,
    fallbackPrices: entryHoldingValuation.fallbackPrices,
  })
  const posValueMap = positionValuation.symbolPrices
  if (positionValuation.missingSymbols.length > 0) {
    // No live quote and no dated previous-session close (or halted valuation blocker): the NAV is unknown,
    // so no new buy may be sized against it. Exits are unaffected.
    const relevantBlockers = posHaltedResolution.blockers.filter((b) => positionValuation.missingSymbols.includes(b.symbol))
    const detail = JSON.stringify({ missing_symbols: positionValuation.missingSymbols,
      fallback_price_date: previousSession, fallback_symbols: positionValuation.fallbackSymbols,
      ...(relevantBlockers.length > 0 ? { halted_valuation_blockers: relevantBlockers } : {}) })
    await persistPendingBuyActiveState(env, today, pendingBuys,
      { stage: 'intraday_nav_valuation', reason: 'intraday_nav_marks_missing', detail })
    await Promise.all(pendingBuys.map(item => recordPaperExecutionEvent(env, { tradeDate: today, symbol: item.symbol,
      side: 'buy', eventType: 'paper_order', status: 'blocked', reason: 'intraday_nav_marks_missing',
      detail: { missing_symbols: positionValuation.missingSymbols, fallback_price_date: previousSession,
        ...(relevantBlockers.length > 0 ? { halted_valuation_blockers: relevantBlockers } : {}) },
      pendingRunId, source: 'intraday_nav_valuation' })))
    return holdingPoll
  }
  const positionValue = requireCompletePaperPositionValue(positions ?? [], posValueMap)
  if (positionValuation.fallbackSymbols.length > 0 || positionValuation.missingSymbols.length > 0) {
    console.warn(
      `[Allocator] position valuation fallback=${positionValuation.fallbackSymbols.join(',') || '-'} ` +
      `missing=${positionValuation.missingSymbols.join(',') || '-'}`,
    )
  }
  const settlement = await withD1ReadRetry(
    'settlement_snapshot',
    'paper_settlement_ledger',
    () => getUnsettledSettlementSummary(paperDomainDatabase(env), paperAccountId()),
  )
  const corporateBounds = await corporateAccountRiskBounds(env, paperAccountId(), posValueMap)
  const totalPortfolio = computePaperTotalValue({
    settledCash,
    positionsValue: positionValue,
    netUnsettledSettlement: settlement.netUnsettledSettlement,
    corporateReceivablesValue: corporateBounds.lower,
  })
  // New-buy sizing (Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E，E 是唯一降風險 owner), times P7 here
  // only (cb.newBuyNameScale, Wei 11/30); E and the plan's name_cap stay without P7. Wei 12/07：P7 只縮新買，縮到最小下單額
  // 為止，不得變成停買: the floor is minPositionValue on this NAV (riskNameCap newBuyMinValue).
  // One reading of trading:config position.minPositionValue for the new-buy floor, the sizer and the minimum-position gate.
  const minPositionValue = cfg.position.minPositionValue ?? 30_000
  const effectiveMaxPositionPct = riskNameCap({ configuredSingleNameCap: configuredMaxSingleNamePct,
    greenTargetExposure: riskCfg.portfolio.greenTargetExposure, totalExposure: cb.targetExposurePct,
    halt: cb.halt, newBuyScale: cb.newBuyNameScale ?? 1,
    newBuyMinValue: { minPositionValue, nav: totalPortfolio } })
  const dailyLoss = await checkP8DailyPnl(paperDomainDatabase(env),riskCfg,
    {defaults:cb,effectiveBuy:cb.buyConfThreshold,effectiveSell:cb.sellConfThreshold},
    {tradeDate:today,previousSession,
      currentNav:totalPortfolio,netExternalFlow:0})
  if(dailyLoss?.halt) {
    // A missing/invalid previous-session baseline is a fail-closed block, not a measured loss.
    const p8Reason=dailyLoss.reason.startsWith('P8 risk check unavailable:') ? 'p8_fail_closed' : 'p8_daily_loss'
    await persistPendingBuyActiveState(env,today,pendingBuys,{stage:'intraday_risk_gate',reason:p8Reason,detail:dailyLoss.reason})
    await Promise.all(pendingBuys.map(item=>recordPaperExecutionEvent(env,{tradeDate:today,symbol:item.symbol,
      side:'buy',eventType:'paper_order',status:'blocked',reason:p8Reason,detail:{risk:dailyLoss},pendingRunId,
      source:'p8_daily_nav'})))
    return holdingPoll
  }
  {
    // Seed/evaluate NAV before ANY new entry, including empty accounts and uncertain retained rights.
    // Card #1017 + Card #1023: whenever any holding uses `prev_close` (including resume-day
    // `prior_session_halted_close`) or `intraday_last` KV read failed:
    //  1) NEVER seed or raise today's peak (`allowPeakUpdate = false`).
    //  2) NEVER newly trigger P9 unless a committed peak already exists AND the conservative
    //     upper-bound NAV (missing `prev_close` holdings at TWSE/OTC daily limit-up) still
    //     proves drawdown >= threshold. Already-latched P9 (`halted=1`) stays latched.
    const prevCloseGuardActive = entryHoldingValuation.usesPrevCloseFallback
      || entryHoldingValuation.usesStaleIntradayQuoteFallback
      || entryHoldingValuation.intradayCacheReadFailed
    const proof = prevCloseGuardActive
      ? await computeP9UpperBoundProofNav(env, {
        positions: (positions ?? []).map((pos: any) => ({
          symbol: String(pos.symbol ?? ''),
          shares: Number(pos.shares ?? 0),
        })),
        valuation: entryHoldingValuation,
        settledCash,
        netUnsettledSettlement: settlement.netUnsettledSettlement,
        corporateReceivablesUpper: corporateBounds.upper,
      })
      : null
    const risk = await checkP9IntradayDrawdown(
      paperDomainDatabase(env),
      env.KV,
      paperAccountId(),
      today,
      totalPortfolio,
      riskCfg,
      { defaults: cb, effectiveBuy: cb.buyConfThreshold, effectiveSell: cb.sellConfThreshold },
      {
        allowPeakUpdate: !prevCloseGuardActive,
        currentNavUpperBound: totalPortfolio + corporateBounds.upper - corporateBounds.lower,
        ...(prevCloseGuardActive ? { newTriggerProofNav: proof?.upperBoundNav ?? null } : {}),
      },
    )
    if (risk.newTriggerDeferred) {
      const deferredSymbols = [...new Set([
        ...entryHoldingValuation.prevCloseSymbols,
        ...entryHoldingValuation.staleIntradayQuoteSymbols,
        ...entryHoldingValuation.intradayCacheFailedSymbols,
        ...entryHoldingValuation.substituteValuations.map((v) => v.symbol),
      ])].sort()
      console.warn(
        `[Allocator] P9 new trigger deferred due to prev_close fallback: `
        + `symbols=${deferredSymbols.join(',')} substitutes=${entryHoldingValuation.substituteValuations.map((v) => `${v.symbol}:${v.source}@${v.price}`).join(',') || 'none'}`,
      )
      await recordSubstituteValuationAuditOnce(env, {
        kind: 'p9_deferred',
        sessionDate: today,
        symbols: deferredSymbols,
        side: 'buy',
        status: 'p9_deferred_prev_close',
        reason: 'p9_new_trigger_deferred_prev_close',
        detail: {
          mode: 'intraday_entry',
          p9_triggered: false,
          p9_new_trigger_deferred: true,
          prev_close_symbols: entryHoldingValuation.prevCloseSymbols,
          stale_intraday_quote_symbols: entryHoldingValuation.staleIntradayQuoteSymbols,
          intraday_cache_read_failed: entryHoldingValuation.intradayCacheReadFailed,
          intraday_cache_failed_symbols: entryHoldingValuation.intradayCacheFailedSymbols,
          substitute_prices: entryHoldingValuation.substituteValuations,
          locked_symbols: [...entryHoldingValuation.lockedSymbols].sort(),
          peak_nav: risk.deferredDetail?.peakNav ?? null,
          current_nav: risk.deferredDetail?.currentNav ?? totalPortfolio,
          upper_bound_nav: proof?.upperBoundNav ?? null,
          upper_bound_computable: proof?.computable ?? false,
          upper_bound_reason: proof?.reason ?? null,
          uncomputable_symbols: proof?.uncomputableSymbols ?? [],
          apparent_drawdown: risk.deferredDetail?.apparentDrawdown ?? null,
          proof_drawdown: risk.deferredDetail?.proofDrawdown ?? null,
          threshold: risk.deferredDetail?.threshold ?? riskCfg.portfolio.intradayDrawdownHalt,
        },
        source: 'paper_entry_p9_guard',
      })
    }
    if (risk.state?.halt) {
      const reason = risk.evaluation ? 'p9_intraday_drawdown_halt' : 'p9_state_unavailable'
      const detail = JSON.stringify({ lower: totalPortfolio,
        upper: totalPortfolio + corporateBounds.upper - corporateBounds.lower,
        uncertain_rights: corporateBounds.unpricedRights, drawdown_bound: risk.evaluation?.drawdown ?? null })
      const transition = applyPendingBuyExecutionStatusUpdates(pendingBuys, pendingBuys.map(item => ({
        symbol: item.symbol, status: 'checked_waiting' as const, reason, detail,
      })))
      await persistPendingBuyActiveState(env, today, transition.activeItems as PendingBuy[],
        { stage: 'intraday_risk_gate', reason, detail })
      await Promise.all(pendingBuys.map(item => recordPaperExecutionEvent(env, {
        tradeDate: today, symbol: item.symbol, side: 'buy', eventType: 'paper_order', status: 'blocked',
        reason, detail: { bounds: corporateBounds, evaluation: risk.evaluation }, pendingRunId,
        source: 'p9_intraday_drawdown',
      })))
      return holdingPoll
    }
  }
  const currentPositionCount = (positions ?? []).length

  const maxPos = cfg.position.maxPositions

  const marketRisk: { risk_level: string; change_rate?: number | null; risk_reasons?: string[]; [key: string]: unknown } = {
    risk_level: cb.marketRiskLevel ?? 'unknown',
    risk_score: cb.marketRiskScore ?? null,
    change_rate: cb.marketRiskDailyChangePct ?? null,
    risk_reasons: cb.marketRiskReasons ?? [],
    regime_family: cb.marketRiskRegimeFamily ?? null,
    source: 'canonical_market_risk_runtime_v1',
    source_date: cb.marketRiskDate ?? null,
    target_exposure_cap: cb.targetExposurePct ?? null,
  }
  const allocatorMarketContext = {
    marketRiskLevel: marketRisk.risk_level,
    riskScore: finiteNumber(marketRisk.risk_score ?? marketRisk.riskScore),
    marketOutlookUpsidePct: finiteNumber(
      (marketRisk.market_outlook as any)?.upside_pct ??
        (marketRisk.marketOutlook as any)?.upside_pct ??
        marketRisk.market_outlook_upside_pct ??
        marketRisk.marketOutlookUpsidePct,
    ),
    regimeFamily: String(marketRisk.regime_family ?? (marketRisk.regimeState as any)?.family ?? '').trim() || null,
    regimeExposureAdjustment: cfg.regimePolicy?.exposureAdjustment ?? null,
    targetExposureCap: cb.targetExposurePct ?? null,
    blackTargetExposure: riskCfg.portfolio.blackTargetExposure,
    slotFloorCapByLevel: riskCfg.portfolio.slotFloorCapByLevel,
  }

  const distributionEnabled = Boolean((cfg as any).l4Distribution)
  if (distributionEnabled && pendingBuys.some(item => !planIdFromWatchPoints(item.watch_points))) {
    throw new Error('l4_distribution_pending_plan_missing')
  }
  const blockedSymbols = await loadExecutionBlockedSymbols(env, today)
  // board#249 Part B Arm ①: one-shot in-plan L4 backfill at cutoff C (default OFF: backfillCutoff === null).
  // Rotation owner is strictly L4 DailyPlanReview (never fiveSlotCapitalAllocator.replaceSymbol).
  const backfilledTransfers: { fromSymbol: string; toSymbol: string; weight: number; cutoff: string }[] = []
  if (
    paperSwingOwner
    && distributionEnabled
    && swingEntryAssessor
    && swingEntryResolution.ok
    && swingEntryResolution.values.backfillCutoff !== null
  ) {
    const backfillCutoff = swingEntryResolution.values.backfillCutoff
    const cutoffMs = Date.parse(`${today}T${backfillCutoff}:00+08:00`)
    const nowMs = paperExecutionNow()
    // One-shot evaluation strictly inside cutoff minute C (matching replay249/replay.mts); never re-runs after C.
    if (Number.isFinite(cutoffMs) && nowMs >= cutoffMs && nowMs < cutoffMs + 60_000) {
      const activePlan = await readL4PortfolioPlan(env).catch(() => null)
      const evalKey = activePlan ? `paper:l4-backfill-evaluated:${today}:${activePlan.plan_id}` : null
      const alreadyEvaluated = evalKey
        ? Boolean((activePlan?.execution_review?.backfills?.length ?? 0) > 0 || await env.KV.get(evalKey).catch(() => null))
        : true
      if (activePlan?.execution_review && !alreadyEvaluated) {
        const feeLegs = decisionFees(cfg.fees)
        const roundTripCost = feeLegs.buy_cost + feeLegs.sell_cost
        const heldSet = new Set<string>((positions ?? []).map((p: any) => String(p.symbol)))
        const pendingSet = new Set(pendingBuys.map((b) => b.symbol))
        const donorSymbols = pendingBuys
          .filter((b) =>
            planIdFromWatchPoints(b.watch_points) === activePlan.plan_id
            && !heldSet.has(b.symbol)
            && isEligibleBackfillDonor(swingSidecars.get(b.symbol), or15BarErrors.get(b.symbol)),
          )
          .map((b) => b.symbol)
        if (donorSymbols.length > 0) {
          const backfillRiskLimits = {
            buys_halted: Boolean(cb.halt || riskCfg.system.killSwitch || riskConfigUnavailable(riskCfg)),
          }
          const guardBlockedReason = checkL4BackfillPlanGuard(activePlan, backfillRiskLimits)
          const planForbiddenSet = guardBlockedReason === null
            ? new Set(activePlan.forbidden_buys!)
            : new Set<string>()
          const backupCandidates = guardBlockedReason === null
            ? Object.entries(activePlan.targets as Record<string, {
              locked?: boolean
              current_weight: number
              weight: number
              expected_return_gross?: number | null
            }>)
              .filter(([sym, target]) =>
                !target.locked
                && target.current_weight === 0
                && target.weight <= 1e-8
                && (activePlan.execution_review!.weights[sym] ?? 0) <= 1e-8
                && !heldSet.has(sym)
                && !blockedSymbols.has(sym)
                && !planForbiddenSet.has(sym)
                && !pendingSet.has(sym)
                && Number.isFinite(target.expected_return_gross)
                && (target.expected_return_gross as number) > roundTripCost,
              )
              .map(([sym]) => sym)
            : []
          const candidatesWithFirstSignal = new Set<string>()
          const evaluatedBackups = new Map<string, {
            quote: IntradayOHLC
            receipt: Awaited<ReturnType<typeof swingEntryAssessor>>
          }>()
          if (guardBlockedReason === null && backupCandidates.length > 0) {
            const backupQuotes = await batchGetIntradayOHLC(backupCandidates, {
              SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
              PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
              requireBrokerQuote: true,
            })
            // Bounded concurrency + noLatch=true so unselected backup candidates never write D1 latches.
            for (let i = 0; i < backupCandidates.length; i += BACKFILL_EVAL_CONCURRENCY) {
              const chunk = backupCandidates.slice(i, i + BACKFILL_EVAL_CONCURRENCY)
              await Promise.all(chunk.map(async (sym) => {
                const quote = backupQuotes.get(sym)
                if (!quote || !(quote.last > 0)) return
                const syntheticPending: PendingBuy = {
                  symbol: sym,
                  name: sym,
                  signal: 'BUY',
                  confidence: 0.8,
                  ml_entry_price: quote.last,
                  ml_stop_loss: null,
                  ml_target1: null,
                  ml_target2: null,
                  reason: 'l4_in_plan_backfill_candidate',
                  watch_points: [`l4_plan:${activePlan.plan_id}`],
                  debate_verdict: 'l4_distribution',
                  risk_pct: 0,
                  kelly_pct: null,
                }
                const receipt = await swingEntryAssessor(syntheticPending, quote.last, quote, { noLatch: true })
                evaluatedBackups.set(sym, { quote, receipt })
                if (isEligibleBackfillCandidate(receipt.assessment, receipt.barError, cutoffMs)) {
                  candidatesWithFirstSignal.add(sym)
                }
              }))
            }
          }
          const { transfers, diagnostics } = evaluateL4InPlanBackfills({
            plan: activePlan,
            review: activePlan.execution_review,
            tradeDate: today,
            nowMs,
            backfillCutoff,
            donorSymbolsWithoutFirstSignal: new Set(donorSymbols),
            candidatesWithFirstSignal,
            roundTripCost,
            maxPositions: maxPos,
            activePositionSymbols: heldSet,
            blockedSymbols,
            riskLimits: backfillRiskLimits,
          })
          if (evalKey && (guardBlockedReason !== null || backupCandidates.length > 0 || diagnostics.excludedBackupsCount > 0)) {
            await env.KV.put(
              evalKey,
              JSON.stringify({
                tradeDate: today,
                planId: activePlan.plan_id,
                cutoff: backfillCutoff,
                evaluatedAtMs: nowMs,
                donors: donorSymbols,
                eligibleCandidates: [...candidatesWithFirstSignal],
                transfersCount: transfers.length,
                blockedReason: diagnostics.blockedReason,
                excludedBackupsCount: diagnostics.excludedBackupsCount,
                excludedReasonCounts: diagnostics.excludedReasonCounts,
                excludedReasonCodes: diagnostics.excludedReasonCodes,
              }),
              { expirationTtl: 86400 },
            ).catch(() => {})
          }
          if (transfers.length > 0) {
            await applyBackfillsToDailyExecutionPlan(env, activePlan.plan_id, transfers, today)
            const promotedSymbols = transfers.map((t) => t.toSymbol)
            const nameMap = new Map<string, string>()
            if (promotedSymbols.length > 0) {
              const placeholders = promotedSymbols.map(() => '?').join(',')
              const { results: nameRows } = await databaseForDataDomain(env, 'core')
                .prepare(`SELECT symbol, name FROM stocks WHERE symbol IN (${placeholders})`)
                .bind(...promotedSymbols)
                .all<{ symbol: string; name: string | null }>()
                .catch(() => ({ results: [] as { symbol: string; name: string | null }[] }))
              for (const row of nameRows ?? []) {
                if (row.name) nameMap.set(String(row.symbol), String(row.name))
              }
            }
            for (const transfer of transfers) {
              const evaluated = evaluatedBackups.get(transfer.toSymbol)
              if (!evaluated) continue
              const { quote } = evaluated
              const promotedPending: PendingBuy = {
                symbol: transfer.toSymbol,
                name: nameMap.get(transfer.toSymbol) ?? transfer.toSymbol,
                signal: 'BUY',
                confidence: 0.8,
                ml_entry_price: quote.last,
                ml_stop_loss: null,
                ml_target1: null,
                ml_target2: null,
                reason: `l4_in_plan_backfill_from:${transfer.fromSymbol}`,
                watch_points: [`l4_plan:${activePlan.plan_id}`, `l4_backfill_from:${transfer.fromSymbol}`],
                debate_verdict: 'l4_distribution',
                risk_pct: 0,
                kelly_pct: null,
                source: 'l4_in_plan_backfill',
              }
              // Only selected promoted winners write D1 latches (unselected backups stayed noLatch=true).
              const receipt = await swingEntryAssessor(promotedPending, quote.last, quote)
              const a = receipt.assessment
              ohlcMap.set(transfer.toSymbol, quote)
              priceMap.set(transfer.toSymbol, quote.last)
              swingSidecars.set(transfer.toSymbol, a)
              or15Sidecars.set(transfer.toSymbol, {
                action: a.action,
                reason: a.reason,
                signalMs: a.signalMs ?? null,
                orHigh: a.orHigh ?? null,
                orLow: a.orLow ?? null,
                vwap: a.vwap ?? null,
                latestBarMs: a.signalMs ?? null,
              })
              or15BarSources.set(transfer.toSymbol, receipt.barSource)
              if (receipt.barError) or15BarErrors.set(transfer.toSymbol, receipt.barError)
              pendingBuys.push(promotedPending)
              backfilledTransfers.push({
                fromSymbol: transfer.fromSymbol,
                toSymbol: transfer.toSymbol,
                weight: transfer.weight,
                cutoff: transfer.cutoff,
              })
              await recordPaperExecutionEvent(env, {
                tradeDate: today,
                symbol: transfer.toSymbol,
                side: 'buy',
                eventType: 'pending_buy',
                status: 'backfilled',
                reason: 'l4_in_plan_first_signal_backfill',
                detail: {
                  from_symbol: transfer.fromSymbol,
                  to_symbol: transfer.toSymbol,
                  weight: transfer.weight,
                  cutoff: transfer.cutoff,
                  expected_return_gross: transfer.expectedReturnGross,
                  round_trip_cost: transfer.roundTripCost,
                  plan_id: activePlan.plan_id,
                  excluded_backups_count: diagnostics.excludedBackupsCount,
                  excluded_backup_reasons: diagnostics.excludedReasonCounts,
                  excluded_backup_reason_codes: diagnostics.excludedReasonCodes,
                },
                pendingRunId,
                source: SWING_POLICY_VERSION,
              })
              await recordPaperExecutionEvent(env, {
                tradeDate: today,
                symbol: transfer.toSymbol,
                side: 'buy',
                eventType: 'intraday_technical_decision',
                status: a.action,
                reason: a.reason,
                detail: {
                  owner: SWING_POLICY_VERSION,
                  signal: a,
                  bar_source: receipt.barSource,
                  bar_error: receipt.barError,
                  ...(receipt.barDiagnostics ? { bar_diagnostics: receipt.barDiagnostics } : {}),
                  deadline_fill: receipt.deadlineFill ?? { eligible: false, reason: secondWaitingDeadlineFill ? 'not_evaluated' : 'deadline_fill_disabled' },
                  s12_role: 'not_in_entry_path',
                  paper_only: true,
                  l4_backfill_from: transfer.fromSymbol,
                },
                pendingRunId,
                source: SWING_POLICY_VERSION,
              })
            }
            pendingSymbols = pendingBuys.map((b) => b.symbol)
          } else if (diagnostics.blockedReason !== null || diagnostics.excludedBackupsCount > 0) {
            await recordPaperExecutionEvent(env, {
              tradeDate: today,
              symbol: null,
              side: 'buy',
              eventType: 'pending_buy',
              status: 'skipped',
              reason: diagnostics.blockedReason
                ? `l4_in_plan_backfill_${diagnostics.blockedReason}`
                : 'l4_in_plan_backfill_no_eligible_backup',
              detail: {
                cutoff: backfillCutoff,
                plan_id: activePlan.plan_id,
                donors: donorSymbols,
                blocked_reason: diagnostics.blockedReason,
                excluded_backups_count: diagnostics.excludedBackupsCount,
                excluded_backup_reasons: diagnostics.excludedReasonCounts,
                excluded_backup_reason_codes: diagnostics.excludedReasonCodes,
              },
              pendingRunId,
              source: SWING_POLICY_VERSION,
            })
          }
        }
      }
    }
  }
  // Wei 2026-11-30: the legacy auto-swap (sell the weakest holding to make room) is removed. Without an
  // L4 distribution plan a full book is never rotated and no sell is issued here. A pending buy for a
  // name not yet held is recorded as skipped once per trade date (the position cap below keeps it from
  // filling); an add to a held name is left to the allocator as before.
  if (!distributionEnabled && currentPositionCount >= maxPos && pendingBuys.length > 0) {
    const heldSymbols = new Set((positions ?? []).map((pos: any) => String(pos.symbol)))
    const newNames = pendingBuys.filter((item) => !heldSymbols.has(item.symbol))
    if (newNames.length > 0) {
      console.warn(`[Intraday] position cap ${currentPositionCount}/${maxPos} without l4Distribution: no replacement`)
      const { results: recorded } = await paperDomainDatabase(env).prepare(
        `SELECT symbol FROM paper_execution_events
         WHERE account_id=? AND event_type='pending_buy' AND trade_date=? AND reason='l4_distribution_required_for_replacement'`,
      ).bind(paperAccountId(), today).all<{ symbol: string }>()
      const alreadyRecorded = new Set((recorded ?? []).map((row) => String(row.symbol)))
      await Promise.all(newNames.filter((item) => !alreadyRecorded.has(item.symbol)).map((item) => recordPaperExecutionEvent(env, {
        tradeDate: today, symbol: item.symbol, side: 'buy', eventType: 'pending_buy', status: 'skipped',
        reason: 'l4_distribution_required_for_replacement',
        detail: { position_count: currentPositionCount, max_positions: maxPos },
        pendingRunId,
        source: 'intraday_entry',
      })))
    }
  }

  const atrMap = await batchGetAtrByDomain(env, pendingSymbols, today)
  const technicalBaselineMap = await batchGetIntradayTechnicalBaselines(env, pendingSymbols, today).catch((error) => {
    console.warn('[Intraday] technical baselines unavailable:', error)
    return new Map<string, IntradayTechnicalBaseline>()
  })
  const ohlcvLevelsBySymbol = await (async () => {
    const identities = await loadCoreStockIdentitiesBySymbols(env, pendingSymbols)
    const levelsById = await batchLoadOhlcvTradePlanLevels(
      databaseForDataDomain(env, 'market'),
      [...identities.values()].map((row) => Number(row.id)),
      today,
    )
    return new Map([...identities].flatMap(([symbol, row]) => {
      const levels = levelsById.get(Number(row.id))
      return levels ? [[symbol, levels] as const] : []
    }))
  })().catch((error) => {
    console.warn('[Intraday] OHLCV trade plan levels unavailable:', error)
    return new Map()
  })

  const recentSells = await paperDomainDatabase(env).prepare(
    "SELECT SUM(total_cost) as unsettled FROM paper_orders WHERE account_id=? AND side='sell' AND created_at > datetime('now', '-2 days')",
  ).bind(paperAccountId()).first<any>()
  if (recentSells?.unsettled > 0) {
    console.warn(`[Paper] T+2 warning: $${recentSells.unsettled} unsettled from recent sells`)
  }

  const DAILY_BUY_LIMIT = cfg.position.dailyBuyLimit
  const todayBought = await paperDomainDatabase(env).prepare(
    "SELECT COALESCE(SUM(total_cost), 0) as total, COUNT(DISTINCT COALESCE(CASE WHEN json_valid(note) THEN json_extract(note,'$.entry_authorization.id') END,'order:'||id)) as order_count FROM paper_orders WHERE account_id=? AND side='buy' AND created_at >= ?",
  ).bind(paperAccountId(), today).first<any>()
  let dailyBuyTotal = Number(todayBought?.total ?? 0)
  let dailyBuyOrderCount = Number(todayBought?.order_count ?? 0)

  const { results: capitalPositionRows } = await paperDomainDatabase(env).prepare(
    'SELECT symbol, shares, avg_cost, entry_date, tp1_hit, initial_stop, trailing_stop, highest_since_entry FROM paper_positions WHERE account_id=? AND shares>0',
  ).bind(paperAccountId()).all<any>()
  const capitalPositionSymbols = (capitalPositionRows ?? []).map((p: any) => p.symbol).filter(Boolean)
  const correlationSymbols = [...new Set([...pendingSymbols, ...capitalPositionSymbols])]
  const positionPriceRows = correlationSymbols.length >= 2
    ? await loadCanonicalCorrelationPriceRows(
        env,
        correlationSymbols,
        { beforeDate: today, rowsPerSymbol: riskCfg.position.correlationWindow + 1 },
      ).catch((error) => {
        console.warn('[Intraday] position correlation history unavailable:', error)
        return []
      })
    : []

  const sectorCountMap = new Map<string, number>()
  if (capitalPositionSymbols.length > 0) {
    const sectorPlaceholders = capitalPositionSymbols.map(() => '?').join(',')
    const { results: sectorRows } = await databaseForDataDomain(env, 'core').prepare(
      `SELECT symbol, sector FROM stocks WHERE symbol IN (${sectorPlaceholders})`,
    ).bind(...capitalPositionSymbols).all<{ symbol: string; sector: string | null }>()
    for (const row of sectorRows ?? []) {
      const sec = row.sector ?? 'UNKNOWN'
      sectorCountMap.set(sec, (sectorCountMap.get(sec) ?? 0) + 1)
    }
  }

  const previousMarketClose = await loadPreviousMarketCloseBySymbols(env, pendingSymbols, today)
  const prevCloseMap = new Map([...previousMarketClose].map(([symbol, row]) => [symbol, row.close]))
  const lookback = Math.max(1, Math.floor(Number(cfg.momentum?.avgVolumeLookbackDays ?? 20)))
  const avgVolume20dMap = await loadAverageMarketVolumeBySymbols(env, pendingSymbols, today, lookback)

  const toCapitalHolding = (pos: any): FiveSlotHolding => {
    const symbol = String(pos.symbol)
    return {
      symbol,
      shares: Number(pos.shares ?? 0),
      avgCost: Number(pos.avg_cost ?? 0),
      lastPrice: priceMap.get(symbol) ?? posValueMap.get(symbol) ?? Number(pos.avg_cost ?? 0),
      initialStop: finiteNumber(pos.initial_stop),
      trailingStop: finiteNumber(pos.trailing_stop),
      highestSinceEntry: finiteNumber(pos.highest_since_entry),
      daysHeld: pos.entry_date
        ? Math.floor((paperExecutionNow() + 8 * 3600_000 - new Date(String(pos.entry_date).slice(0, 10) + 'T00:00:00+08:00').getTime()) / 86400_000)
        : 0,
      tp1Hit: Boolean(pos.tp1_hit),
    }
  }
  const loadCurrentCapitalHoldings = async (): Promise<FiveSlotHolding[]> => {
    const { results } = await paperDomainDatabase(env).prepare(`
      SELECT symbol, name, shares, avg_cost, entry_date, tp1_hit, initial_stop, trailing_stop, highest_since_entry
      FROM paper_positions WHERE account_id=? AND shares>0
    `).bind(paperAccountId()).all<any>()
    return (results ?? []).map(toCapitalHolding)
  }
  const buildExecutionAllocatorEvaluation = async (
    pending: PendingBuy,
    l5Quality: L5QuoteQuality | null,
    l5GateForLotSizingOnly = false,
  ): Promise<{
    decision: FiveSlotDecision | null
    plan: L4PortfolioPlan | null
    context: Record<string, unknown>
  }> => {
    const candidate: FiveSlotCandidate = {
      symbol: pending.symbol,
      confidence: pending.confidence,
      score_v2: pending.score_v2 ?? null,
      riskPct: pending.risk_pct,
      buySignal: true,
      s12Ready: false,
      s12Advisory: false,
      s12HardVeto: false,
      s12VwapFastAcceptance: false,
      l5Pass: l5GateForLotSizingOnly || l5Quality?.status === 'pass',
    }
    const holdings = await loadCurrentCapitalHoldings()
    const account = {
      cash: Number((acc as any).cash ?? 0),
      totalPortfolio,
      dailyRemaining: Math.max(0, DAILY_BUY_LIMIT - dailyBuyTotal),
    }
    const config = {
      maxPositions: maxPos,
      maxPctOfPortfolio: effectiveMaxPositionPct,
      maxPctOfCash: cfg.position.maxPctOfCash,
      dailyBuyLimit: DAILY_BUY_LIMIT,
      minPositionValue,
      swapThreshold: cfg.position.swapThreshold,
    }
    const planId = planIdFromWatchPoints(pending.watch_points)
    const plan = planId ? await readL4PortfolioPlan(env, planId) : null
    if (planId && (await readL4PortfolioPlan(env))?.plan_id!==planId) throw new Error('l4_distribution_execution_head_changed')
    if (planId && !plan) throw new Error('l4_distribution_execution_plan_not_found')
    if (plan && plan.signal_date !== await getL4PreviousSession(databaseForDataDomain(env, 'core'), env.KV)) {
      throw new Error('l4_distribution_execution_plan_expired')
    }
    if (plan) await assertL4PlanCurrentPolicy(env,plan,cfg)
    const continuation=plan?.execution_review ? await readL4EntryContinuation(env,today,pending.symbol,plan.plan_id,plan.execution_review.checksum) : null
    const planTargetFloor = plan ? l4ExecutionTargetForSymbol({
      plan, symbol: pending.symbol, nav: account.totalPortfolio,
      nameCap: effectiveMaxPositionPct, hardNameCap: configuredMaxSingleNamePct, minPositionValue,
    }) : null
    const decision = plan ? l4TargetExecutionDecision({
      plan, symbol: pending.symbol, holdings, nav: account.totalPortfolio, cash: account.cash,
      dailyRemaining: account.dailyRemaining, riskExposureCap: cb.targetExposurePct ?? 0,
      nameCap: effectiveMaxPositionPct, maxPositions: maxPos, hardNameCap: configuredMaxSingleNamePct, minPositionValue,
      hardVeto: !l5GateForLotSizingOnly && l5Quality?.status !== 'pass',
      feeRate: cfg.fees.commission, minCommission: cfg.fees.minCommission,
      continuation,
    }) : buildFiveSlotExecutionDecision({ account, marketRiskLevel: marketRisk.risk_level,
      marketContext: allocatorMarketContext, config, holdings, candidate })

    return {
      decision,
      plan,
      context: {
        daily_review_checksum: plan?.execution_review?.checksum ?? null,
        l4_entry_continuation: continuation,
        plan_min_floor: planTargetFloor ? (planTargetFloor.planMinFloor ? 1 : 0) : null,
        nav_at_decision: plan ? Math.round(plan.nav_at_decision * 100) / 100 : null,
        settled_cash: Math.round(settledCash),
        available_cash: Math.round(account.cash),
        safe_buying_power: Math.round(account.cash),
        buying_power_source: 'internal_settlement_ledger',
        total_portfolio: Math.round(totalPortfolio),
        positions_value: Math.round(positionValue),
        unsettled_buy_amount: Math.round(settlement.unsettledBuyAmount),
        unsettled_sell_amount: Math.round(settlement.unsettledSellAmount),
        net_unsettled_settlement: Math.round(settlement.netUnsettledSettlement),
        valuation_quote_symbols: positionValuation.quoteSymbols.join(','),
        valuation_fallback_symbols: positionValuation.fallbackSymbols.join(','),
        valuation_fallback_price_date: positionValuation.fallbackSymbols.length > 0 ? previousSession : null,
        valuation_missing_symbols: positionValuation.missingSymbols.join(','),
        positions: holdings.length,
        max_positions: maxPos,
        daily_buy_limit: DAILY_BUY_LIMIT,
        daily_buy_total: Math.round(dailyBuyTotal),
        daily_remaining: Math.round(account.dailyRemaining),
        min_position_value: config.minPositionValue,
        max_pct_cash: config.maxPctOfCash,
        cash_cap: Math.round(account.cash),
        cash_pacing_pct: config.maxPctOfCash,
        max_pct_portfolio: config.maxPctOfPortfolio,
        portfolio_cap: Math.round(totalPortfolio * config.maxPctOfPortfolio),
        market_risk_level: marketRisk.risk_level,
        market_risk_score: allocatorMarketContext.riskScore ?? null,
        s12_ready: false,
        s12_advisory: false,
        s12_hard_veto: false,
        s12_vwap_fast_acceptance: false,
        l5_status: l5Quality?.status ?? null,
        l5_reasons: l5Quality?.reasons.join('|') ?? null,
        l5_quote_age_ms: l5Quality?.metrics.quoteAgeMs ?? null,
        l5_max_quote_age_ms: l5Quality?.metrics.maxQuoteAgeMs ?? null,
        nav_slot_floor_ratio: decision?.slotFloorRatio ?? null,
        nav_slot_floor_budget: decision == null ? null : Math.round(decision.slotFloorBudget),
        nav_slot_floor_reasons: decision?.slotFloorReasons.join('|') ?? null,
      },
    }
  }
  const buildExecutionAllocatorPlan = async (
    pending: PendingBuy,
    l5Quality: L5QuoteQuality | null,
    l5GateForLotSizingOnly = false,
  ): Promise<{
    decision: FiveSlotDecision | null
    plan: L4PortfolioPlan | null
    context: Record<string, unknown>
  }> => {
    return buildExecutionAllocatorEvaluation(pending, l5Quality, l5GateForLotSizingOnly)
  }
  const capitalHoldings: FiveSlotHolding[] = (capitalPositionRows ?? []).map(toCapitalHolding)
  const capitalPlanPreview = buildFiveSlotCapitalPlan({
    account: {
      cash: Number((acc as any).cash ?? 0),
      totalPortfolio,
      dailyRemaining: Math.max(0, DAILY_BUY_LIMIT - dailyBuyTotal),
    },
    marketRiskLevel: marketRisk.risk_level,
    marketContext: allocatorMarketContext,
    config: {
      maxPositions: maxPos,
      maxPctOfPortfolio: effectiveMaxPositionPct,
      maxPctOfCash: cfg.position.maxPctOfCash,
      dailyBuyLimit: DAILY_BUY_LIMIT,
      minPositionValue,
      swapThreshold: cfg.position.swapThreshold,
    },
    holdings: capitalHoldings,
    candidates: [],
  })
  console.log(
    `[Allocator] 5-slot exposure=${(capitalPlanPreview.targetExposure * 100).toFixed(0)}% ` +
    `slot=${Math.round(capitalPlanPreview.targetSlotValue)} holdings=${capitalHoldings.length}/${maxPos}`,
  )

  let stateChanged = backfilledTransfers.length > 0
  const l4HardVetoes = new Set<string>()
  const l4HardVetoReasons = new Map<string, string>()
  const executionEvents: PendingBuyExecutionEvent[] = []
  const cappedL4Completions: { symbol: string; detail: string }[] = []
  const executionAuditEvents: { symbol: string; status: string; reason: string; detail?: string | null }[] = []
  const recordExecutionEvent = (
    symbol: string,
    status: PendingBuyTerminalExecutionStatus,
    reason: string,
    detail?: string | null,
  ) => {
    executionEvents.push({ symbol, status, reason, detail: detail ?? null })
    executionAuditEvents.push({ symbol, status, reason, detail: detail ?? null })
  }
  for (const transfer of backfilledTransfers) {
    recordExecutionEvent(
      transfer.fromSymbol,
      'cancelled',
      'l4_in_plan_backfilled',
      `to=${transfer.toSymbol};weight=${transfer.weight};cutoff=${transfer.cutoff}`,
    )
  }
  const recordExecutionNote = (symbol: string, status: string, reason: string, detail?: string | null) => {
    executionAuditEvents.push({ symbol, status, reason, detail: detail ?? null })
  }
  const recordActiveExecutionStatus = (
    symbol: string,
    status: PendingBuyActiveExecutionStatus,
    reason: string,
    detail?: string | null,
  ) => {
    recordExecutionNote(symbol, status, reason, detail)
    if (paperSwingOwner && ['checked_waiting','quote_unavailable','submitted'].includes(status)
      && !reason.startsWith('swing_waiting_') && !['swing_entry_window_not_open','swing_entry_window_closed','swing_opening_range_unverified'].includes(reason)) {
      recordExecutionNote(symbol,'execution_blocked',reason,detail)
    }
    // PAPER-EXEC-FILL-GAP E5: an order-level block (validateOrder G5/G6/G7/G14) defers only this order and retries on
    // the next tick; it never vetoes the symbol from the L4 plan for the rest of the day.
    if (['position_sector_cap', 'position_correlation_cap'].includes(reason)) { l4HardVetoes.add(symbol); l4HardVetoReasons.set(symbol, formatL4HardVetoReason(reason, detail)) }
    if (!shouldPersistActiveExecutionStatus(status)) return
    const transition = applyPendingBuyExecutionStatusUpdates(pendingBuys, [{ symbol, status, reason, detail }])
    pendingBuys = transition.allItems as PendingBuy[]
    if (transition.changed) stateChanged = true
  }
  const recordAllocatorDecision = (
    symbol: string,
    decision: FiveSlotDecision,
    context?: Record<string, unknown>,
  ) => {
    const contextDetail = context
      ? Object.entries(context)
        .filter(([, value]) => value != null && value !== '')
        .map(([key, value]) => `${key}=${String(value).replace(/[;:=\s]+/g, '_')}`)
        .join(';')
      : ''
    recordExecutionNote(
      symbol,
      `allocator_${decision.action}`,
      decision.reason,
      [
        formatFiveSlotDecisionWatchPoint(decision),
        `target=${Math.round(decision.targetPositionValue)}`,
        `current=${Math.round(decision.currentPositionValue)}`,
        `budget=${Math.round(decision.budgetCap)}`,
        `replace=${decision.replaceSymbol ?? 'none'}`,
        `required=${decision.replaceRequiredRank == null ? 'none' : Math.round(decision.replaceRequiredRank * 10) / 10}`,
        contextDetail,
      ].filter(Boolean).join(';'),
    )
  }
  const runOr15Sidecar = async (pending: PendingBuy): Promise<void> => {
    if (!paperOr15Owner || paperSwingOwner) return
    try {
      const minute = await loadOr15AuthoritativeMinuteBars(env, pending.symbol, today)
      or15BarSources.set(pending.symbol, minute.source)
      if (minute.error) or15BarErrors.set(pending.symbol, minute.error)
      or15Sidecars.set(pending.symbol, assessOr15VwapEntry({
        bars: minute.bars,
        tradeDate: today,
        nowMs: paperExecutionNow(),
      }))
    } catch (error) {
      const reason = 'or15_market_data_unavailable'
      const detail = error instanceof Error ? error.message : String(error)
      recordExecutionNote(pending.symbol, 'checked_waiting', reason, detail)
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pending.symbol,
        side: 'buy',
        eventType: 'intraday_technical_decision',
        status: 'error',
        reason,
        detail: { error: detail, sidecar_stage: 'pre_allocator', always_run: true, paper_owner: 'or15_vwap_v1' },
        pendingRunId,
        source: 'or15_vwap_entry_v1',
      })
    }
  }
  let weightOf: PendingBuyWeightOf | undefined
  if (distributionEnabled) {
    const planIds = new Set(
      pendingBuys
        .map((item) => planIdFromWatchPoints(item.watch_points))
        .filter((id): id is string => Boolean(id)),
    )
    if (planIds.size === 1) {
      const [onlyPlanId] = planIds
      const executionPlan = await readL4PortfolioPlan(env, onlyPlanId).catch(() => null)
      if (executionPlan && executionPlan.plan_id === onlyPlanId) {
        weightOf = (item) => planIdFromWatchPoints(item.watch_points) === executionPlan.plan_id
          ? (executionPlan.execution_review ? executionPlan.execution_review.weights[item.symbol] : executionPlan.targets[item.symbol]?.weight)
          : null
      }
    }
  }
  const backfilledFromSet = new Set(backfilledTransfers.map((t) => t.fromSymbol))
  for (const pending of orderPendingBuysForExecution(pendingBuys, weightOf)) {
    if (backfilledFromSet.has(pending.symbol)) continue
    const price = priceMap.get(pending.symbol)
    if (!price) {
      // Swing signal evidence was already recorded independently of the executable book.
      continue
    }
    // L4 partials re-enter all risk/quote checks against the current signed target.
    // Legacy keep-state only parks the remainder; it never submits another Paper fill.
    if (pending.execution_status === 'partially_filled' && !planIdFromWatchPoints(pending.watch_points)) {
      const partial = extractPartialFillRemaining(pending)
      const decision = evaluatePartialFillRemainingPolicy({
        requestedShares: partial?.requested ?? 0,
        filledShares: partial?.filled ?? 0,
        remainingShares: partial?.remaining ?? 0,
        lastPrice: price,
        minPositionValue,
        intradayOpen: isTwIntradayTradingMinute(),
      })
      if (decision.action === 'keep') {
        recordExecutionNote(
          pending.symbol,
          'partially_filled',
          decision.reason,
          partial ? `remaining=${partial.remaining}` : null,
        )
        continue
      } else {
        recordExecutionEvent(
          pending.symbol,
          decision.action === 'cancel' ? 'cancelled' : 'expired',
          decision.reason,
          partial ? `remaining=${partial.remaining}` : null,
        )
        stateChanged = true
      }
      continue
    }

    if (haltedPendingSymbols.has(pending.symbol) || posHaltedResolution.halted.has(pending.symbol)) {
      const haltedRecord = pendingHaltedResolution.halted.get(pending.symbol) ?? posHaltedResolution.halted.get(pending.symbol)
      if (haltedRecord) {
        await recordHaltedHoldingNoOrderEventOnce(env, {
          tradeDate: today,
          symbol: pending.symbol,
          haltedRecord,
          source: 'intraday_entry',
          skippedPaths: ['intraday_buy'],
        })
      }
      continue
    }

    if (blockedSymbols.has(pending.symbol)) {
      console.warn(`[Intraday] ${pending.symbol} restricted execution gate`)
      recordExecutionEvent(pending.symbol, 'skipped', 'restricted_execution_gate', 'delisting_or_execution_block')
      stateChanged = true
      continue
    }

    // Card #1013 A.2 + A.2 補充: share the exact same trading-day cooldown evaluator as L4 premarket
    // forbidden_buys, and fail-closed (+ alert) if the cooldown KV record is unreadable/malformed.
    const cooldownCheck = await checkSymbolCooldown(env.KV, pending.symbol, {
      today,
      nowMs: paperExecutionNow(),
      onAlert: createEnvCooldownAlertHandler(env, 'intraday_entry_cooldown_gate', today),
    })
    if (cooldownCheck.blocked) {
      const isReadErr = cooldownCheck.reason === 'kv_read_error' || cooldownCheck.reason === 'record_malformed'
      console.warn(
        `[Intraday] ${pending.symbol} blocked by post-exit cooldown gate (${cooldownCheck.reason}`
        + `${cooldownCheck.blockedUntilTradingDate ? ` until=${cooldownCheck.blockedUntilTradingDate}` : ''})`,
      )
      if (isReadErr) {
        recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'post_exit_cooldown_read_failed')
      } else {
        recordExecutionEvent(
          pending.symbol,
          'skipped',
          'post_exit_cooldown_active',
          `cooldown_until_${cooldownCheck.blockedUntilTradingDate ?? 'legacy_ttl'}`,
        )
        stateChanged = true
      }
      continue
    }

    let currentOhlc = ohlcMap.get(pending.symbol)
    await runOr15Sidecar(pending)
    const or15Assessment = paperOr15Owner ? or15Sidecars.get(pending.symbol) ?? null : null
    if (paperOr15Owner) {
      if (!paperSwingOwner) await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pending.symbol,
        side: 'buy',
        eventType: 'intraday_technical_decision',
        status: or15Assessment?.action ?? 'defer',
        reason: or15Assessment?.reason ?? 'or15_market_data_unavailable',
        detail: { owner: paperSwingOwner ? SWING_POLICY_VERSION : 'or15_vwap_v1', signal: paperSwingOwner ? swingSidecars.get(pending.symbol) : or15Assessment,
          bar_source: or15BarSources.get(pending.symbol) ?? 'unavailable',
          bar_error: or15BarErrors.get(pending.symbol) ?? null,
          s12_role: 'not_in_entry_path', paper_only: true },
        pendingRunId,
        source: paperSwingOwner ? SWING_POLICY_VERSION : 'or15_vwap_entry_v1',
      })
      if (or15Assessment?.action !== 'pass') {
        recordActiveExecutionStatus(pending.symbol, 'checked_waiting', or15Assessment?.reason ?? 'or15_market_data_unavailable')
        continue
      }
    }
    // Fetch executable depth only after the entry signal has passed.
    const finLabL5MarketDataSnapshot = paperSwingOwner
      ? {quotes:new Map<string,FinLabL5Quote>(),status:'direct_authoritative_book',blockedReasons:[],envMissing:[],liveSubmitEnabled:false,canSubmitRealOrder:false}
      : await fetchFinLabL5MarketDataSnapshot(env as any, [pending.symbol])
    let finLabL5Quote = finLabL5MarketDataSnapshot.quotes.get(pending.symbol) ?? null
    let finLabL5MissingReason: string | null = null
    if (paperSwingOwner || !finLabL5Quote) {
      const book=(await batchGetExecutionOrderbooks([pending.symbol],{
        SHIOAJI_PROXY_URL:env.SHIOAJI_PROXY_URL,PROXY_SERVICE_TOKEN:env.PROXY_SERVICE_TOKEN,marketDataLotType:'board_lot',
      })).get(pending.symbol)
      const validated = validatedBookL5(pending.symbol, book, quoteMaxAgeMs.book, sourceMaxAgeMs)
      finLabL5Quote = validated.quote
      finLabL5MissingReason = validated.quote ? null : validated.reason
      if(book && finLabL5Quote)currentOhlc={...currentOhlc,...book}
    }
    const l5Thresholds={
        maxQuoteAgeMs: quoteMaxAgeMs.l5Board,
        maxOddLotQuoteAgeMs: quoteMaxAgeMs.l5OddLot,
        maxSpreadPct: optionalPositiveNumber(env.FINLAB_L5_MAX_SPREAD_PCT, 0.006),
        // PAPER-EXEC-FILL-GAP E2 (Wei 11/30): under the swing owner an odd-lot book is not spread-gated; every fill and
        // its limit stay at or below the authorization's maxBuyPrice (swingExecutionRejection), which bounds the price.
        // Other owners have no such ceiling and keep the board-lot spread limit.
        maxOddLotSpreadPct: paperSwingOwner ? null : undefined,
        minDepthLevels: minDepthLevelsCfg.boardLot,
        minOddLotDepthLevels: minDepthLevelsCfg.oddLot,
        minTopAskVolume: optionalPositiveNumber(env.FINLAB_L5_MIN_TOP_ASK_VOLUME, 1),
        minOrderBookImbalance: Number.isFinite(Number(env.FINLAB_L5_MIN_ORDER_BOOK_IMBALANCE))
          ? Number(env.FINLAB_L5_MIN_ORDER_BOOK_IMBALANCE)
          : -0.7
    }
    let finLabL5Quality = quoteQualityFromL5(finLabL5Quote, l5Thresholds, finLabL5MissingReason)
    const l4PlanId = planIdFromWatchPoints(pending.watch_points)
    const fetchOddLotL5 = async () => {
      const odd = (await batchGetExecutionOrderbooks([pending.symbol], {
        SHIOAJI_PROXY_URL: env.SHIOAJI_PROXY_URL, PROXY_SERVICE_TOKEN: env.PROXY_SERVICE_TOKEN,
        marketDataLotType: 'odd_lot',
        oddLotBookMaxAgeMs: quoteMaxAgeMs.l5OddLot,
        oddLotConnectionAliveMaxAgeMs: quoteMaxAgeMs.oddLotConnectionAlive,
        oddLotStaleBoardPriceMaxTicks: quoteMaxAgeMs.oddLotStaleBoardPriceMaxTicks,
      })).get(pending.symbol)
      const validated = !odd
        ? { quote: null, reason: 'no_book' as const }
        : odd.lotType !== 'odd_lot'
          ? { quote: null, reason: 'execution_book_unavailable' as const }
          : validatedBookL5(pending.symbol, odd, quoteMaxAgeMs.book, sourceMaxAgeMs)
      const oddL5 = validated.quote
      return { odd, oddL5, quality: quoteQualityFromL5(oddL5, l5Thresholds, validated.quote ? null : validated.reason) }
    }
    const fetchBoardLotL5 = async () => {
      const book = (await batchGetExecutionOrderbooks([pending.symbol], {
        SHIOAJI_PROXY_URL: env.SHIOAJI_PROXY_URL, PROXY_SERVICE_TOKEN: env.PROXY_SERVICE_TOKEN,
        marketDataLotType: 'board_lot',
      })).get(pending.symbol)
      const validated = !book
        ? { quote: null, reason: 'no_book' as const }
        : (book.lotType ?? 'board_lot') !== 'board_lot'
          ? { quote: null, reason: 'execution_book_unavailable' as const }
          : validatedBookL5(pending.symbol, book, quoteMaxAgeMs.book, sourceMaxAgeMs)
      const l5 = validated.quote
      return { book, l5, quality: quoteQualityFromL5(l5, l5Thresholds, validated.quote ? null : validated.reason) }
    }
    let oddLotBookChecked = false
    let sizingReason: string | null = null
    let sizingBudgetCap: number | null = null
    if (l4PlanId && finLabL5Quality?.status !== 'pass') {
      // Size the L4 target without the board-lot L5 veto; this decision cannot execute.
      const sizing = await buildExecutionAllocatorPlan(pending, finLabL5Quality, true)
      sizingReason = sizing.decision?.reason ?? null
      sizingBudgetCap = sizing.decision && ['buy', 'add'].includes(sizing.decision.action) ? sizing.decision.budgetCap : null
      if (sizing.decision && ['buy', 'add'].includes(sizing.decision.action)
        && sizing.decision.budgetCap < pending.ml_entry_price * 1000) {
        const { odd, oddL5, quality } = await fetchOddLotL5()
        oddLotBookChecked = true
        finLabL5Quote = oddL5
        finLabL5Quality = quality
        if (odd && quality.status === 'pass') currentOhlc = { ...currentOhlc, ...odd }
      }
    }
    const allocatorPlan = await buildExecutionAllocatorPlan(pending, finLabL5Quality)
    const allocatorDecision = allocatorPlan.decision
    if (allocatorDecision) recordAllocatorDecision(pending.symbol, allocatorDecision, allocatorPlan.context)
    // L4-FILL-LOT-REMAINDER: a continuation whose price and deadline still hold, but whose budget or caps
    // (name cap, G14, fees, cash) cannot buy one more share, is a completed entry, not a waiting remainder.
    // A price above the original max price or a passed deadline keeps the original behaviour.
    const entryContinuation = allocatorPlan.context.l4_entry_continuation as L4EntryContinuation | null
    const completeCappedL4Entry = async (cause: string, entryPrice: number) => {
      const continuation = entryContinuation
      if (!continuation || continuation.remainingShares <= 0 || !(entryPrice > 0)
        || entryPrice > continuation.authorization.maxPrice || paperExecutionNow() >= continuation.continuationUntilMs) return false
      const detail = l4CappedEntryDetail(continuation, cause)
      recordExecutionEvent(pending.symbol, 'filled', L4_TARGET_CAPPED_REASON, detail)
      // The rotation gate's evidence is written only after this terminal state is persisted (end of tick).
      cappedL4Completions.push({ symbol: pending.symbol, detail })
      stateChanged = true
      return true
    }
    // A budget cap below one share at the current price (at most the limit price) cannot buy at any book,
    // so a spent continuation completes here, before odd-lot books or other gates can hold it waiting.
    const budgetCapBeforeBooks = allocatorDecision && ['buy', 'add'].includes(allocatorDecision.action)
      ? allocatorDecision.budgetCap : sizingBudgetCap
    if (budgetCapBeforeBooks != null && price > 0 && Math.floor(budgetCapBeforeBooks / price) < 1
      && await completeCappedL4Entry('budget_below_one_share', price)) continue
    if (!allocatorDecision || allocatorDecision.action === 'skip' || allocatorDecision.action === 'hold') {
      const reason = allocatorDecision?.reason ?? 'allocator_no_plan'
      // A board-lot L5 veto must not hide a spent budget: that entry is complete whatever the book shows.
      const budgetSpent = reason === 'l4_target_met_or_cash_reserved'
        || (reason === 'l4_hard_risk_veto' && sizingReason === 'l4_target_met_or_cash_reserved')
      if (budgetSpent && await completeCappedL4Entry('l4_target_met_or_cash_reserved', price)) continue
      recordActiveExecutionStatus(
        pending.symbol,
        'checked_waiting',
        reason,
        allocatorDecision
          ? [
            `target=${Math.round(allocatorDecision.targetPositionValue)}`,
            `current=${Math.round(allocatorDecision.currentPositionValue)}`,
            ...Object.entries(allocatorPlan.context).map(([key, value]) => `${key}=${String(value).replace(/[;:=\s]+/g, '_')}`),
          ].join(';')
          : null,
      )
      console.log(`[Allocator] ${pending.symbol}: ${reason}`)
      continue
    }

    if (l4PlanId && allocatorDecision.budgetCap < pending.ml_entry_price * 1000 && !oddLotBookChecked) {
      // A small target gap requires the actual odd-lot book; never relabel a board-lot quote.
      const { odd, oddL5, quality } = await fetchOddLotL5()
      if (!odd || quality.status !== 'pass') {
        recordActiveExecutionStatus(pending.symbol, 'quote_unavailable', 'l4_odd_lot_book_not_ready', JSON.stringify(quality))
        continue
      }
      currentOhlc = { ...currentOhlc, ...odd }
      finLabL5Quote = oddL5
      finLabL5Quality = quality
    }

    if (currentOhlc?.source !== 'shioaji') {
      const reason = `broker_quote_required:${currentOhlc?.source ?? 'missing'}`
      recordActiveExecutionStatus(pending.symbol, 'quote_unavailable', reason)
      console.log(`[Intraday] ${pending.symbol}: ${reason}`)
      continue
    }
    const ohlcvTradePlan = resolveOhlcvEntryPlan(ohlcvLevelsBySymbol.get(pending.symbol), { latestPrice: price })
    let entryModelV2 = ohlcvTradePlan
      ? buildEntryPriceModelV2FromOhlcvPlan(ohlcvTradePlan)
      : null
    let executionEntryPrice = pending.ml_entry_price
    let executionStopLoss = pending.ml_stop_loss
    if (ohlcvTradePlan) {
      executionEntryPrice = ohlcvTradePlan.entryPrice
      executionStopLoss = ohlcvTradePlan.stopLoss
      recordExecutionNote(
        pending.symbol,
        'ohlcv_trade_plan',
        'intraday_execution_plan',
        formatOhlcvTradePlanWatchPoint(ohlcvTradePlan),
      )
    }
    let intradayTechnicalSnapshot: ReturnType<typeof buildIntradayTechnicalSnapshot> | null = null
    const previousCloseForSnapshot = prevCloseMap.get(pending.symbol) ?? null
    if (previousCloseForSnapshot != null && previousCloseForSnapshot > 0) {
      try {
        const technicalBaseline = technicalBaselineMap.get(pending.symbol) ?? null
        const currentTotalVolume = Number(currentOhlc?.totalVolume ?? 0)
        const rollingBars = await loadIntradayTechnicalRollingBars(
          env,
          pending.symbol,
          today,
          price,
          currentTotalVolume,
        )
        if (ohlcvTradePlan) {
          const intradayRows = rollingBarsToOhlcvRows(today, rollingBars)
          const intradayProfile = buildVolumeProfileV2(intradayRows, {
            binCount: Math.max(12, Math.min(48, intradayRows.length * 4)),
            valueAreaPct: 0.7,
          })
          if (intradayProfile.poc != null && intradayProfile.vah != null && intradayProfile.val != null) {
            entryModelV2 = buildEntryPriceModelV2FromOhlcvPlan(ohlcvTradePlan, {
              anchorSource: 'intraday_volume_profile',
              profile: intradayProfile,
              priceActionStructure: buildPriceActionStructure(intradayRows, {
                latestPrice: price,
                breakLookback: 5,
                structureLookback: 5,
              }),
            })
            recordExecutionNote(
              pending.symbol,
              'entry_model_v2_intraday_profile',
              'intraday_volume_profile_active',
              [
                `poc=${intradayProfile.poc}`,
                `vah=${intradayProfile.vah}`,
                `val=${intradayProfile.val}`,
                `value_area=${intradayProfile.valueAreaVolumePct}`,
                `bars=${intradayRows.length}`,
              ].join(';'),
            )
          } else {
            recordExecutionNote(
              pending.symbol,
              'entry_model_v2_daily_proxy_fallback',
              'intraday_volume_profile_unavailable',
              `bars=${intradayRows.length}`,
            )
          }
        }
        intradayTechnicalSnapshot = buildIntradayTechnicalSnapshot({
          symbol: pending.symbol,
          previousClose: previousCloseForSnapshot,
          previousAtr14: atrMap.get(pending.symbol) ?? price * cfg.exit.fallbackAtrPct,
          previousObvTemperature60: technicalBaseline?.obvTemperature60 ?? null,
          previousAdaptiveRsiUpper50: technicalBaseline?.adaptiveRsiUpper50 ?? null,
          sessionHigh: currentOhlc?.high ?? null,
          sessionLow: currentOhlc?.low ?? null,
          sessionTotalVolume: currentTotalVolume,
          rollingBars,
        })
        await recordPaperExecutionEvent(env, {
          tradeDate: today,
          symbol: pending.symbol,
          side: 'buy',
          eventType: 'intraday_technical_decision',
          status: intradayTechnicalSnapshot.adaptiveRsiState,
          reason: 'intraday_dynamic_decision',
          detail: {
            ...intradayTechnicalSnapshot,
            guard_enabled: enabledFlag(env.INTRADAY_DYNAMIC_TECHNICAL_GUARD_ENABLED, true),
            previous_close: previousCloseForSnapshot,
            previous_obv_temperature_60: technicalBaseline?.obvTemperature60 ?? null,
            previous_adaptive_rsi_upper_50: technicalBaseline?.adaptiveRsiUpper50 ?? null,
          },
          pendingRunId,
          source: 'intraday_dynamic_technical_decision',
        })
      } catch (error) {
        recordExecutionNote(
          pending.symbol,
          'intraday_technical_decision_error',
          'intraday_dynamic_decision_failed',
          error instanceof Error ? error.message : String(error),
        )
      }
    }
    const technicalGuardEnabled = enabledFlag(env.INTRADAY_DYNAMIC_TECHNICAL_GUARD_ENABLED, true)
    const effectiveOhlcvTradePlan = ohlcvTradePlan && intradayTechnicalSnapshot && technicalGuardEnabled
      ? {
        ...ohlcvTradePlan,
        atrDefense: Math.max(ohlcvTradePlan.atrDefense ?? 0, intradayTechnicalSnapshot.atrDefense),
      }
      : ohlcvTradePlan
    let effectivePreTradePlan: PreTradeOhlcvTradePlan | null = effectiveOhlcvTradePlan
    const finLabL5MarketDataEnabled = truthyFlag(env.FINLAB_L5_MARKET_DATA_ENABLED)
    const finLabL5Persistence = finLabL5MarketDataEnabled
      ? evaluateL5OrderBookPersistence(
        await loadRecentFinLabL5QuoteHistory(env, today, pending.symbol, finLabL5Quote, 5),
      )
      : null
    const finLabL5ControllerRaw = (finLabL5MarketDataSnapshot.raw ?? {}) as Record<string, unknown>
    if (finLabL5MarketDataEnabled) {
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pending.symbol,
        side: 'buy',
        eventType: 'finlab_l5_market_data',
        status: finLabL5Quality?.status ?? 'missing',
        reason: finLabL5Quality?.reasons.join(',') || (finLabL5Quote ? 'l5_market_data_pass' : 'l5_market_data_missing'),
        detail: {
          ...buildFinLabL5MarketDataDetail(finLabL5Quote),
          controller_status: finLabL5MarketDataSnapshot.status,
          controller_source: finLabL5ControllerRaw.source ?? null,
          controller_blocked_reasons: finLabL5MarketDataSnapshot.blockedReasons,
          controller_env_missing: finLabL5MarketDataSnapshot.envMissing,
          controller_live_submit_enabled: finLabL5MarketDataSnapshot.liveSubmitEnabled,
          controller_can_submit_real_order: finLabL5MarketDataSnapshot.canSubmitRealOrder,
          controller_fallback_used: finLabL5ControllerRaw.fallback_used ?? null,
          controller_fallback_attempted: finLabL5ControllerRaw.fallback_attempted ?? null,
          controller_fallback_reason: finLabL5ControllerRaw.fallback_reason ?? null,
          controller_fallback_errors: finLabL5ControllerRaw.fallback_errors ?? [],
          controller_error_type: finLabL5ControllerRaw.error_type ?? null,
          controller_error: finLabL5ControllerRaw.error ?? null,
          controller_account_error_type: finLabL5ControllerRaw.account_error_type ?? null,
          controller_account_error: finLabL5ControllerRaw.account_error ?? null,
          quality: finLabL5Quality,
          persistence: finLabL5Persistence,
          production_grade_market_data: finLabL5MarketDataEnabled,
          live_submit_enabled: false,
        },
        pendingRunId,
        source: 'finlab_sinopac_l5_market_data',
      })
      if (finLabL5Persistence) {
        recordExecutionNote(
          pending.symbol,
          `l5_persistence_${finLabL5Persistence.status}`,
          finLabL5Persistence.reasons.join(',') || 'l5_persistence_neutral',
          JSON.stringify(finLabL5Persistence.metrics),
        )
      }
    }
    const baseMomentum = await loadPreTradeMomentum(env, cfg, pending.symbol, price)
    const adaptivePolicy = resolveAdaptiveExecutionPolicy({
      strategyMode: effectiveOhlcvTradePlan?.mode ?? null,
      marketRiskLevel: marketRisk.risk_level,
      l5Quality: finLabL5Quality,
      base: {
        minVolumeRatio: cfg.momentum?.minVolumeRatio ?? 0.8,
        minRangePosition: cfg.momentum?.minRangePosition ?? 0.3,
        maxEntryChasePct: cfg.position.maxEntryChasePct,
        strongBreakoutMaxEntryChasePct: cfg.position.strongBreakoutMaxEntryChasePct,
        strongBreakoutVolumeRatio: cfg.momentum?.strongBreakoutVolumeRatio ?? 1.5,
        strongBreakoutRangePosition: cfg.momentum?.strongBreakoutRangePosition ?? 0.7,
      },
    })
    recordExecutionNote(
      pending.symbol,
      paperSwingOwner ? 'advisory' : 'adaptive_gate_live',
      paperSwingOwner ? 'legacy_adaptive_policy_advisory' : 'adaptive_execution_policy',
      [
        paperSwingOwner ? `execution_owner=${SWING_POLICY_VERSION};applied=false;chase_source=swing_assessment` : null,
        `volume_min=${adaptivePolicy.momentum.minVolumeRatio}`,
        `range_min=${adaptivePolicy.momentum.minRangePosition}`,
        `chase_max=${adaptivePolicy.policy.maxEntryChasePct}`,
        `strong_chase_max=${adaptivePolicy.policy.strongBreakoutMaxEntryChasePct}`,
        finLabL5Quality ? `l5=${finLabL5Quality.status}` : null,
        adaptivePolicy.notes.join('|'),
      ].filter(Boolean).join(';'),
    )
    const closeWindowVolumeFloor = optionalPositiveNumber(env.EXECUTION_CLOSE_WINDOW_MIN_VOLUME_RATIO, 0.9)
    const closeWindowVolumeBridge =
      twHour === 13 &&
      Number(baseMomentum.volumeRatio ?? 0) >= closeWindowVolumeFloor &&
      adaptivePolicy.momentum.minVolumeRatio > closeWindowVolumeFloor
    const intradayTechnicalDecision = intradayTechnicalSnapshot && technicalGuardEnabled
      ? resolveIntradayTechnicalDecision({
        snapshot: intradayTechnicalSnapshot,
        strategyMode: effectiveOhlcvTradePlan?.mode ?? null,
        marketRiskLevel: marketRisk.risk_level,
        minRangePosition: adaptivePolicy.momentum.minRangePosition,
        minDistributionSkipBarCount: optionalPositiveNumber(env.INTRADAY_TECHNICAL_DISTRIBUTION_SKIP_MIN_BARS, 60),
      })
      : null
    if (intradayTechnicalDecision) {
      recordExecutionNote(
        pending.symbol,
        intradayTechnicalDecision.action === 'pass' ? 'technical_pass' : 'pending',
        intradayTechnicalDecision.reason,
        intradayTechnicalDecision.detail,
      )
    }
    if (paperOr15Owner) {
      executionEntryPrice = Math.max(price, finLabL5Quote?.bestAsk ?? price)
      // Entry, stop and targets are assigned together by the signal-time plan below.
      executionStopLoss = null
      effectivePreTradePlan = null
      entryModelV2 = null
    }
    let or15PricePlan = paperOr15Owner && !paperSwingOwner ? buildOr15ExecutionPlan({
      signalMs: or15Assessment?.signalMs ?? 0,
      entry: executionEntryPrice,
      orHigh: or15Assessment?.orHigh ?? 0,
      orLow: or15Assessment?.orLow ?? 0,
      vwap: or15Assessment?.vwap ?? 0,
      support: ohlcvLevelsBySymbol.get(pending.symbol)?.support,
      resistance: ohlcvLevelsBySymbol.get(pending.symbol)?.resistance,
      atr: atrMap.get(pending.symbol) ?? price * cfg.exit.fallbackAtrPct,
      maxChasePct: Math.min(cfg.position.strongBreakoutMaxEntryChasePct,
        adaptivePolicy.policy.strongBreakoutMaxEntryChasePct),
    }) : null
    if (or15PricePlan?.action === 'defer') {
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', or15PricePlan.reason,
        JSON.stringify({ ...or15PricePlan, selection_reference: pending.original_entry ?? pending.ml_entry_price }))
      continue
    }
    if (or15PricePlan) {
      executionStopLoss = or15PricePlan.stop
      recordExecutionNote(pending.symbol, 'or15_price_plan', 'or15_unified_execution_plan', JSON.stringify(or15PricePlan))
    }
    const swingAssessment = swingSidecars.get(pending.symbol)
    const swingAuthorization = paperSwingOwner ? swingExecutionAuthorization(swingAssessment, entryDeadlineMs) : null
    const swingMaxBuyPrice = swingAuthorization?.maxBuyPrice ?? null
    const or15QuoteAboveStructure = paperSwingOwner ? swingAssessment?.action === 'pass' : or15Assessment?.action === 'pass' &&
      or15Assessment.orHigh != null && or15Assessment.vwap != null &&
      price > or15Assessment.orHigh && price > or15Assessment.vwap
    // Under an L4 plan, market risk is owned by the plan exposure cap and the black halt, so no
    // level gate is repeated here. Pendings without a plan keep the legacy level guard.
    const or15MarketRiskAllowed = Boolean(l4PlanId) || !['high', 'red', 'black', 'extreme']
      .includes(String(marketRisk.risk_level ?? '').toLowerCase())
    const or15TechnicalDecision = paperOr15Owner ? {
      action: or15QuoteAboveStructure && or15MarketRiskAllowed ? 'pass' as const : 'defer' as const,
      reason: !or15MarketRiskAllowed ? 'or15_market_risk_guard'
        : or15Assessment?.action === 'pass' && !or15QuoteAboveStructure ? 'or15_quote_below_breakout_or_vwap'
        : or15Assessment?.reason ?? 'or15_market_data_unavailable',
      detail: or15Assessment ? JSON.stringify(or15Assessment) : 'source=authoritative_minute_bars',
    } : null
    const effectiveTechnicalDecision = paperOr15Owner ? or15TechnicalDecision : intradayTechnicalDecision
    const effectivePreTradeMomentum = paperOr15Owner ? null : baseMomentum
    const closeWindowTechnicalPass = !technicalGuardEnabled ||
      intradayTechnicalDecision?.action === 'pass'
    const effectiveMomentumMinVolumeRatio =
      closeWindowVolumeBridge &&
      closeWindowTechnicalPass
        ? closeWindowVolumeFloor
        : adaptivePolicy.momentum.minVolumeRatio
    if (effectiveMomentumMinVolumeRatio !== adaptivePolicy.momentum.minVolumeRatio) {
      recordExecutionNote(
        pending.symbol,
        'closing_window_volume_bridge',
        'volume_near_miss_after_technical_pass',
        `volume_ratio=${baseMomentum.volumeRatio ?? 'na'};min=${adaptivePolicy.momentum.minVolumeRatio}->${effectiveMomentumMinVolumeRatio}`,
      )
    }
    if (adaptivePolicy.envelopeBlockReason && truthyFlag(env.FINLAB_L5_ENVELOPE_GUARD_ENABLED)) {
      recordActiveExecutionStatus(
        pending.symbol,
        'checked_waiting',
        adaptivePolicy.envelopeBlockReason,
        'finlab_l5_envelope_guard',
      )
      continue
    }
    const openingFastPath = {
      enabled: !paperOr15Owner && enabledFlag(env.ENTRY_MODEL_V2_OPENING_FAST_PATH_ENABLED, true),
      minutesSinceOpen,
      maxMinutes: optionalPositiveNumber(env.ENTRY_MODEL_V2_OPENING_FAST_PATH_MAX_MINUTES, 10),
      allowTrendUnavailable: enabledFlag(env.ENTRY_MODEL_V2_OPENING_FAST_PATH_ALLOW_TREND_UNAVAILABLE, true),
      maxPremiumPct: optionalPositiveNumber(env.ENTRY_MODEL_V2_OPENING_FAST_PATH_MAX_PREMIUM_PCT, 0.012),
      l5Status: finLabL5Quality?.status ?? null,
    }
    if (openingFastPath.enabled && minutesSinceOpen >= 0 && minutesSinceOpen <= openingFastPath.maxMinutes) {
      recordExecutionNote(
        pending.symbol,
        'opening_fast_path_context',
        'entry_model_v2_opening_fast_path',
        [
          `minutes_since_open=${minutesSinceOpen}`,
          `max_minutes=${openingFastPath.maxMinutes}`,
          `max_premium=${openingFastPath.maxPremiumPct}`,
          `l5=${openingFastPath.l5Status ?? 'na'}`,
        ].join(';'),
      )
    }
    const effectiveMaxEntryChasePct =
      paperOr15Owner ? 0 : adaptivePolicy.policy.maxEntryChasePct
    const effectiveStrongBreakoutMaxEntryChasePct =
      paperOr15Owner ? 0 : adaptivePolicy.policy.strongBreakoutMaxEntryChasePct
    // An L4 entry continuation's deadline was fixed at its first fill; a first entry keeps the signal's window.
    if (paperSwingOwner && paperExecutionNow() >= (entryContinuation?.continuationUntilMs ?? swingSidecars.get(pending.symbol)?.submitUntilMs ?? 0)) {
      recordActiveExecutionStatus(pending.symbol,'checked_waiting','swing_next_bar_submission_missed')
      continue
    }
    const preTrade = evaluatePreTradeExecution({
      symbol: pending.symbol,
      currentPrice: price,
      entryPrice: executionEntryPrice,
      bestAsk: currentOhlc?.ask,
      stopLoss: executionStopLoss,
      originalEntry: paperOr15Owner ? executionEntryPrice : effectiveOhlcvTradePlan?.entryPrice ?? (pending as any).original_entry ?? pending.ml_entry_price,
      retryCount: (pending as any).retry_count ?? 0,
      previousClose: currentOhlc?.referencePrice ?? prevCloseMap.get(pending.symbol) ?? null,
      quoteAgeMs: currentOhlc ? bookConfirmationAgeMs(currentOhlc) : null,
      quoteSource: currentOhlc?.source === 'shioaji' ? 'shioaji' : currentOhlc?.source === 'yahoo' ? 'yahoo' : 'none',
      marketRiskLevel: marketRisk.risk_level,
      marketRiskOwner: l4PlanId ? 'l4_plan' : null,
      momentum: paperOr15Owner ? null : {
        ...effectivePreTradeMomentum,
        minVolumeRatio: effectiveMomentumMinVolumeRatio,
        minRangePosition: adaptivePolicy.momentum.minRangePosition,
        strongBreakoutVolumeRatio: adaptivePolicy.momentum.strongBreakoutVolumeRatio,
        strongBreakoutRangePosition: adaptivePolicy.momentum.strongBreakoutRangePosition,
      },
      entryModelV2,
      openingFastPath,
      tradePlan: !paperOr15Owner && effectivePreTradePlan
        ? {
          source: effectivePreTradePlan.source,
          mode: effectivePreTradePlan.mode,
          confirmation: effectivePreTradePlan.confirmation,
          resistance: effectivePreTradePlan.resistance,
          support: effectivePreTradePlan.support,
          atrDefense: effectivePreTradePlan.atrDefense,
          volumeNode: effectivePreTradePlan.volumeNode,
          buyReferenceLow: effectivePreTradePlan.buyReferenceLow,
          buyReferenceHigh: effectivePreTradePlan.buyReferenceHigh,
          optimisticLow: effectivePreTradePlan.optimisticLow,
          optimisticHigh: effectivePreTradePlan.optimisticHigh,
        }
        : null,
      technical: effectiveTechnicalDecision,
      policy: {
        limitUpPct: cfg.circuit.limitUpPct ?? 0.10,
        requoteDeviationMax: cfg.position.requoteDeviationMax,
        requoteDiscount: cfg.position.requoteDiscount,
        requoteStopFallback: cfg.position.requoteStopFallback,
        maxQuoteAgeMs: cfg.position.maxQuoteAgeMs,
        maxEntryChasePct: effectiveMaxEntryChasePct,
        strongBreakoutMaxEntryChasePct: effectiveStrongBreakoutMaxEntryChasePct,
      },
    })

    if (preTrade.action === 'REQUOTE') {
      const idx = pendingBuys.findIndex((b) => b.symbol === pending.symbol)
      if (idx >= 0 && preTrade.nextEntryPrice != null) {
        ;(pendingBuys[idx] as any).original_entry = (pending as any).original_entry ?? pending.ml_entry_price
        ;(pendingBuys[idx] as any).retry_count = preTrade.retryCount ?? ((pending as any).retry_count ?? 0) + 1
        pendingBuys[idx].ml_entry_price = preTrade.nextEntryPrice
        pendingBuys[idx].ml_stop_loss = preTrade.nextStopLoss ?? executionStopLoss
        pendingBuys[idx] = appendPendingBuyExecutionNote(
          pendingBuys[idx],
          formatExecutionStatusEvent('requoted', preTrade.reason, `${executionEntryPrice}->${preTrade.nextEntryPrice}`),
        ) as PendingBuy
        recordActiveExecutionStatus(pending.symbol, 'requoted', preTrade.reason, `${executionEntryPrice}->${preTrade.nextEntryPrice}`)
      }
      console.log(`[PreTrade] requote ${pending.symbol}: ${executionEntryPrice} -> ${preTrade.nextEntryPrice} (${preTrade.reason})`)
      stateChanged = true
      continue
    }
    if (preTrade.action === 'DEFER') {
      const activeStatus: PendingBuyActiveExecutionStatus = preTrade.reason.startsWith('stale_quote:')
        ? 'stale_quote'
        : preTrade.reason.startsWith('untrusted_quote_source:')
          ? 'quote_unavailable'
          : 'checked_waiting'
      recordActiveExecutionStatus(pending.symbol, activeStatus, preTrade.reason, preTrade.detail ?? null)
      console.log(`[PreTrade] defer ${pending.symbol}: ${preTrade.reason}`)
      continue
    }
    if (preTrade.action === 'SKIP') {
      console.log(`[PreTrade] skip ${pending.symbol}: ${preTrade.reason}`)
      recordExecutionEvent(pending.symbol, 'skipped', preTrade.reason, preTrade.detail ?? null)
      stateChanged = true
      continue
    }

    const rawLimitPrice = preTrade.limitPrice ?? executionEntryPrice
    const limitPrice = normalizeTwLimitPrice(rawLimitPrice, 'buy')
    if (paperSwingOwner && swingMaxBuyPrice != null && limitPrice > swingMaxBuyPrice) {
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'swing_chase_limit',
        `limit=${limitPrice};max_buy=${swingMaxBuyPrice};submit_until=${swingAuthorization?.submitUntilMs}`)
      continue
    }
    if (paperOr15Owner && or15PricePlan?.maxBuyPrice != null && limitPrice > or15PricePlan.maxBuyPrice) {
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'or15_limit_above_structure_max_buy',
        `limit=${limitPrice};max_buy=${or15PricePlan.maxBuyPrice}`)
      continue
    }
    const executionLotType = currentOhlc.lotType ?? 'board_lot'
    const executionBook = (await batchGetExecutionOrderbooks([pending.symbol], {
      SHIOAJI_PROXY_URL: env.SHIOAJI_PROXY_URL,
      PROXY_SERVICE_TOKEN: env.PROXY_SERVICE_TOKEN,
      marketDataLotType: executionLotType,
      ...(executionLotType === 'odd_lot'
        ? {
          oddLotBookMaxAgeMs: quoteMaxAgeMs.l5OddLot,
          oddLotConnectionAliveMaxAgeMs: quoteMaxAgeMs.oddLotConnectionAlive,
          oddLotStaleBoardPriceMaxTicks: quoteMaxAgeMs.oddLotStaleBoardPriceMaxTicks,
        }
        : {}),
    })).get(pending.symbol)
    if (!executionBook || executionBook.source !== 'shioaji') {
      recordActiveExecutionStatus(pending.symbol, 'quote_unavailable', 'execution_book_unavailable')
      continue
    }
    currentOhlc = { ...currentOhlc, ...executionBook }
    let authoritativeSnapshot = resolveAuthoritativeBuyExecutionSnapshot({
      limitPrice,
      lotType: currentOhlc.lotType ?? 'board_lot',
      maxAgeMs: quoteMaxAgeMs.book,
      sourceMaxAgeMs,
      maxDisagreementTicks: optionalPositiveNumber((env as any).EXECUTION_BOOK_MAX_DISAGREEMENT_TICKS, 1),
      observations: [
        currentOhlc ? shioajiBookObservation(currentOhlc) : null,
        finLabL5Quote && finLabL5Quote.provider !== 'shioaji_proxy_live_stream_book'
          ? {
            source: 'finlab_l5',
            lotType: finLabL5Quote.lotType ?? 'board_lot',
            bid: finLabL5Quote.bestBid ?? null,
            ask: finLabL5Quote.bestAsk ?? null,
            bidVolume: finLabL5Quote.bidVolumes[0] ?? null,
            askVolume: finLabL5Quote.askVolumes[0] ?? null,
            bidPrices: finLabL5Quote.bidPrices,
            askPrices: finLabL5Quote.askPrices,
            bidVolumes: finLabL5Quote.bidVolumes,
            askVolumes: finLabL5Quote.askVolumes,
            volumeUnit: finLabL5Quote.lotType === 'board_lot' ? 'lots' : 'shares',
            sourceTime: finLabL5Quote.sourceTime ?? null,
            receivedAt: finLabL5Quote.receivedAt ?? null,
            ageMs: finLabL5Quote.quoteAgeMs ?? null,
          }
          : null,
      ],
    })
    if (authoritativeSnapshot.status !== 'ready') {
      const unavailable = ['execution_book_unavailable', 'execution_book_stale_or_incomplete'].includes(authoritativeSnapshot.reason)
      recordActiveExecutionStatus(
        pending.symbol,
        unavailable ? 'quote_unavailable' : 'submitted',
        authoritativeSnapshot.reason,
        JSON.stringify(authoritativeSnapshot),
      )
      console.warn(`[ExecutionSnapshot] ${pending.symbol} blocked: ${authoritativeSnapshot.reason}`)
      continue
    }
    const fill = resolveLimitBuyFill({
      currentPrice: price,
      limitPrice,
      bestAsk: authoritativeSnapshot.ask,
      bestBid: authoritativeSnapshot.bid,
      intradayLow: currentOhlc?.low,
      intradayHigh: currentOhlc?.high,
      slippageTicks: cfg.position.fillSlippageTicks ?? 1,
      requireBestAsk: true,
    })
    if (!fill.fillable || fill.fillPrice == null) {
      recordActiveExecutionStatus(
        pending.symbol,
        'submitted',
        fill.reason,
        `price=${price};limit=${limitPrice};low=${currentOhlc?.low ?? 'na'};high=${currentOhlc?.high ?? 'na'}`,
      )
      console.log(`[Intraday] ${pending.symbol}: limit not filled (${fill.reason}) price=${price} limit=${limitPrice} low=${currentOhlc?.low ?? 'na'} high=${currentOhlc?.high ?? 'na'}`)
      continue
    }
    const fillPriceOverride = fill.fillPrice

    if ((!cfg.l4Distribution || swingAuthorization?.triggerKind === 'deadline_second_waiting') && await hasFilledBuyToday(env, pending.symbol, today)) {
      console.log(`[Intraday] ${pending.symbol}: already filled today, removing stale pending buy`)
      recordExecutionEvent(pending.symbol, 'filled', 'already_filled_today')
      stateChanged = true
      continue
    }

    const currentCount = await paperDomainDatabase(env).prepare(
      'SELECT COUNT(*) as cnt FROM paper_positions WHERE account_id=? AND shares>0',
    ).bind(paperAccountId()).first<any>()
    if ((currentCount?.cnt ?? 0) >= maxPos && allocatorDecision.action !== 'add') {
      console.log(`[Intraday] ${pending.symbol}: position cap (${maxPos}) reached, skip`)
      recordActiveExecutionStatus(
        pending.symbol,
        'checked_waiting',
        allocatorDecision.action === 'replace' ? 'allocator_replace_requires_sell_first' : 'allocator_full_requires_replacement',
        allocatorDecision.replaceSymbol
          ? `replace=${allocatorDecision.replaceSymbol};weakness=${allocatorDecision.replaceWeaknessScore ?? 'na'};required=${allocatorDecision.replaceRequiredRank ?? 'na'};rank=${allocatorDecision.candidateRank ?? 'na'}`
          : null,
      )
      continue
    }

    if (riskCfg.system.killSwitch) {
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'risk_kill_switch_active', 'trading:risk_config')
      continue
    }
    if (dailyBuyOrderCount >= riskCfg.order.maxDailyBuyOrders && !entryContinuation) {
      recordActiveExecutionStatus(
        pending.symbol,
        'checked_waiting',
        'max_daily_buy_orders_reached',
        `orders=${dailyBuyOrderCount};cap=${riskCfg.order.maxDailyBuyOrders}`,
      )
      break
    }
    if (dailyBuyTotal >= DAILY_BUY_LIMIT) {
      if (await completeCappedL4Entry('daily_buy_limit_reached', limitPrice)) continue
      break
    }
    if (acc.cash < cfg.position.minCashToTrade) {
      if (await completeCappedL4Entry('cash_below_min_to_trade', limitPrice)) continue
      break
    }

    const recSector = (await databaseForDataDomain(env, 'core').prepare('SELECT sector FROM stocks WHERE symbol=?').bind(pending.symbol).first<any>())?.sector ?? 'UNKNOWN'
    if ((sectorCountMap.get(recSector) ?? 0) >= riskCfg.position.maxPerSector && allocatorDecision.action!=='add') {
      const detail = `sector=${recSector};holdings=${sectorCountMap.get(recSector) ?? 0};cap=${riskCfg.position.maxPerSector}`
      console.log(`[Intraday] ${pending.symbol}: sector cap reached, skip (${detail})`)
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'position_sector_cap', detail)
      continue
    }

    const currentRiskHoldings = await loadCurrentCapitalHoldings()
    const correlationRisk = assessPositionCorrelation({
      candidateSymbol: pending.symbol,
      holdingSymbols: currentRiskHoldings.map((holding) => holding.symbol),
      priceRows: positionPriceRows,
      threshold: riskCfg.position.correlationThreshold,
      minimumOverlappingReturns: riskCfg.position.minCorrelationOverlap,
      window: riskCfg.position.correlationWindow,
    })
    if (correlationRisk.status === 'blocked') {
      const detail = JSON.stringify(correlationRisk)
      const waitingExit = isCorrelationWaitingForPairedExit({
        candidateSymbol: pending.symbol,
        blockingPeers: correlationRisk.blocking_peers,
        plan: allocatorPlan.plan,
      })
      if (waitingExit) {
        console.log(`[Intraday] ${pending.symbol}: correlated peer exiting via paired rule, defer (${detail})`)
        recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'position_correlation_waiting_exit', detail)
        continue
      }
      console.log(`[Intraday] ${pending.symbol}: correlation cap reached, skip (${detail})`)
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'position_correlation_cap', detail)
      continue
    }
    if (correlationRisk.status === 'fallback_insufficient_data') {
      recordExecutionNote(
        pending.symbol,
        'position_risk_fallback',
        'correlation_history_insufficient',
        JSON.stringify(correlationRisk),
      )
    }

    const atr14 = atrMap.get(pending.symbol) ?? price * cfg.exit.fallbackAtrPct
    const dailyRemaining = DAILY_BUY_LIMIT - dailyBuyTotal
    // The canonical levels in L2_formula.medium_risk_levels (default none) scale the kelly / risk_pct path;
    // backtest_engine reads the same field. The L4 sparse-weight path is not scaled.
    const mediumRiskDampen = mediumRiskScaleFor(marketRisk.risk_level, cfg.L2_formula)
    // Swing: the sizing stop distance is the armed stop (trading:config.exit.swingHardStopPct), so the
    // recorded stop_pct is the stop the position carries.
    const swingRules = paperSwingOwner ? swingExitRules(cfg) : null
    const stopPct = swingRules ? -swingRules.hardStopPct : Math.max(
      cfg.position.minStopPct,
      paperOr15Owner && executionStopLoss != null
        ? (executionEntryPrice - executionStopLoss) / executionEntryPrice
        : (atr14 * 2) / price,
    )

    const sparseSizing = l4SparseSizingFromWatchPoints(pending.watch_points)
    let budget: number
    let sizingMode: 'kelly_cap' | 'risk_parity' | 'l4_sparse_weight' | 'nav_slot_floor'
    let allocationTargetBudget: number | null = null
    let navSlotFloorBudget: number | null = null
    if (planIdFromWatchPoints(pending.watch_points)) {
      allocationTargetBudget = allocatorDecision.targetPositionValue
      budget = allocatorDecision.budgetCap
      sizingMode = 'l4_sparse_weight'
    } else if (pending.kelly_pct != null && pending.kelly_pct > 0) {
      const kellyAdj = pending.kelly_pct * mediumRiskDampen
      const kellyBudget = totalPortfolio * kellyAdj
      const sparseFloor = resolveL4SparseBudgetFloor({
        totalPortfolio,
        baseBudget: kellyBudget,
        allocationWeight: sparseSizing?.weight,
      })
      allocationTargetBudget = sparseFloor.allocationTarget
      const requestedBaseBudget = Math.max(sparseFloor.budget, allocatorDecision.slotFloorBudget)
      navSlotFloorBudget = allocatorDecision.slotFloorBudget > sparseFloor.budget
        && allocatorDecision.slotFloorBudget <= kellyBudget
        ? allocatorDecision.slotFloorBudget
        : null
      const baseBudget = Math.min(requestedBaseBudget, kellyBudget)
      budget = Math.min(baseBudget, allocatorDecision.budgetCap, totalPortfolio * effectiveMaxPositionPct, acc.cash, dailyRemaining)
      sizingMode = requestedBaseBudget > kellyBudget
        ? 'kelly_cap'
        : navSlotFloorBudget != null ? 'nav_slot_floor' : sparseFloor.sizingMode
      console.log(`[Sizing] ${pending.symbol} Kelly cap ${(kellyAdj * 100).toFixed(1)}% requested=${requestedBaseBudget.toFixed(0)} capped=${budget.toFixed(0)}`)
    } else {
      const riskPctAdj = pending.risk_pct * mediumRiskDampen
      const riskBudget = totalPortfolio * riskPctAdj / stopPct
      const sparseFloor = resolveL4SparseBudgetFloor({
        totalPortfolio,
        baseBudget: riskBudget,
        allocationWeight: sparseSizing?.weight,
      })
      allocationTargetBudget = sparseFloor.allocationTarget
      navSlotFloorBudget = allocatorDecision.slotFloorBudget > sparseFloor.budget
        ? allocatorDecision.slotFloorBudget
        : null
      const baseBudget = Math.max(sparseFloor.budget, allocatorDecision.slotFloorBudget)
      budget = Math.min(baseBudget, allocatorDecision.budgetCap, totalPortfolio * effectiveMaxPositionPct, acc.cash, dailyRemaining)
      sizingMode = navSlotFloorBudget != null ? 'nav_slot_floor' : sparseFloor.sizingMode
    }

    if (paperOr15Owner && !paperSwingOwner) {
      const structuralRiskBudget = totalPortfolio * Math.max(0, pending.risk_pct * mediumRiskDampen) / stopPct
      budget = Math.min(budget, structuralRiskBudget)
    }
    const minPosVal = minPositionValue
    const l4TargetContinuation = Boolean(entryContinuation && entryContinuation.remainingShares>0)
      || Boolean(!dailyPlanOwner(env) && planIdFromWatchPoints(pending.watch_points)
        && allocatorDecision.currentPositionValue>0 && allocatorDecision.targetPositionValue>=minPosVal)
    if (budget < minPosVal && !l4TargetContinuation) {
      recordActiveExecutionStatus(
        pending.symbol,
        'checked_waiting',
        'allocator_budget_below_min',
        `budget=${Math.round(budget)};min=${minPosVal};action=${allocatorDecision.action}`,
      )
      continue
    }

    let fillPrice = fillPriceOverride
    if (paperOr15Owner && executionStopLoss != null && fillPrice <= executionStopLoss) {
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'or15_fill_below_structural_stop')
      continue
    }
    // Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買. An L4 new buy (not an add) whose budget reaches minPositionValue but
    // rounds to an order under it is topped up to the fewest shares worth minPositionValue (minOrderTopUpBudget), within
    // the account room the L4 decision reports (cash, E, exposure groups, daily limit, maxSingleNamePct).
    if (!entryContinuation && allocatorDecision.action === 'buy' && allocatorDecision.minOrderHeadroom !== undefined)
      budget = minOrderTopUpBudget({ budget, minPositionValue: minPosVal, limitPrice, askPrice: authoritativeSnapshot.ask,
        headroom: allocatorDecision.minOrderHeadroom })
    // G5 checks an order's value at its limit price, so every entry is sized at the limit price (PAPER-EXEC-FILL-GAP
    // E5(b): a first entry sized at the fill price could exceed its budget at the limit and be blocked on every tick).
    // A continuation's budget is what the original has left.
    // Its fees must also fit cash and the daily buy limit, or the final cost check skips it on every tick.
    const continuationLot = entryContinuation ? entryContinuationLot(budget, limitPrice, entryContinuation.remainingShares,
      Math.min(acc.cash, dailyRemaining), (value, n) => calcCommission(value, cfg, n)) : null
    let { shares, isOddLot } = continuationLot ?? entrySizingLot(budget, limitPrice, null)
    if (shares < 1) {
      if (await completeCappedL4Entry(continuationLot?.feeLimited ? 'fees_exceed_cash_or_daily_limit' : 'budget_below_one_share', limitPrice)) continue
      console.log('[Intraday] shares<1, skip', pending.symbol)
      continue
    }
    const paperRiskValidation = await validateOrder({
      symbol: pending.symbol,
      side: 'buy',
      shares,
      limitPrice,
      // PAPER-EXEC-FILL-GAP E5: for the swing owner, whose price ceiling is the authorization's maxBuyPrice, G6 is a
      // fat-finger collar around the live ready ask, not the previous close: a breakout 7% above yesterday is the
      // market. Other owners keep the previous-close reference as their only chase bound.
      refClose: paperSwingOwner ? authoritativeSnapshot.ask : prevCloseMap.get(pending.symbol) ?? null,
      avgVolume20d: avgVolume20dMap.get(pending.symbol) ?? null,
      sizingAuthorization: {
        owner: 'sparse_allocator',
        authorizedValue: budget,
        portfolioValue: totalPortfolio,
      },
    }, riskCfg)
    if (!paperRiskValidation.approved) {
      recordActiveExecutionStatus(
        pending.symbol,
        'checked_waiting',
        'paper_order_risk_blocked',
        JSON.stringify(paperRiskValidation),
      )
      continue
    }
    if (paperRiskValidation.adjustedOrder) {
      const cappedShares = Math.min(shares, paperRiskValidation.adjustedOrder.shares)
      // A continuation cut below one board lot by G14 continues as an odd lot (AUD-5), not a completion.
      if (entryContinuation && !isOddLot && cappedShares >= 1 && cappedShares < 1000) isOddLot = true
      // This execution path consumes one authoritative lot book at a time.
      // Preserve the selected lot type when applying G14 participation caps.
      shares = isOddLot ? Math.min(999, cappedShares) : Math.floor(cappedShares / 1000) * 1000
      if (shares < 1) {
        if (await completeCappedL4Entry('paper_order_risk_adjustment_below_lot', limitPrice)) continue
        recordActiveExecutionStatus(
          pending.symbol,
          'checked_waiting',
          'paper_order_risk_adjustment_below_lot',
          JSON.stringify(paperRiskValidation),
        )
        continue
      }
    }
    if(entryContinuation) {
      if(limitPrice>entryContinuation.authorization.maxPrice || paperExecutionNow()>=entryContinuation.continuationUntilMs) {
        recordActiveExecutionStatus(pending.symbol,'checked_waiting','l4_original_entry_price_or_deadline')
        continue
      }
      shares=Math.min(shares,entryContinuation.remainingShares)
      if(!isOddLot) shares=Math.floor(shares/1000)*1000
      if(shares<1) continue
    }
    const lotType = isOddLot ? 'odd_lot' : 'board_lot'
    if (authoritativeSnapshot.lotType !== lotType) {
      // AUD-5: the lot type is decided once, here, from the budget sized at the limit price (E5(b)).
      // When the book checked earlier is the other lot, fetch the matching book once and size under
      // the locked lot type; the decision price and the order price are then the same book's.
      const relock = await relockEntryLot({
        lotType, previousLotType: authoritativeSnapshot.lotType, currentOhlc, price, limitPrice,
        authorizedShares: shares, budget, slippageTicks: cfg.position.fillSlippageTicks ?? 1,
        maxAgeMs: quoteMaxAgeMs.book,
        sourceMaxAgeMs,
        maxDisagreementTicks: optionalPositiveNumber((env as any).EXECUTION_BOOK_MAX_DISAGREEMENT_TICKS, 1),
        fetchBook: (lot) => lot === 'odd_lot'
          ? fetchOddLotL5().then(({ odd, oddL5, quality }) => ({ book: odd, l5: oddL5, quality }))
          : fetchBoardLotL5(),
      })
      if (relock.status !== 'locked') {
        if (relock.reason === 'entry_lot_locked_budget_below_odd_share' && await completeCappedL4Entry(relock.reason, limitPrice)) continue
        recordActiveExecutionStatus(pending.symbol, relock.status, relock.reason, relock.detail)
        continue
      }
      currentOhlc = relock.ohlc
      finLabL5Quote = relock.l5
      finLabL5Quality = relock.quality
      authoritativeSnapshot = relock.snapshot
      fillPrice = relock.fillPrice
      shares = relock.shares
      recordExecutionNote(pending.symbol, 'entry_lot_relocked', `lot_type=${lotType}`,
        `fill=${fillPrice};shares=${shares}`)
    }
    const requestedShares = shares
    const twExecutionGate = resolveTwEquityExecutionGate({
      lotType,
      marketDataLotType: finLabL5Quote?.lotType ?? 'board_lot',
      bookSourceTime: authoritativeSnapshot.selectedSourceTime,
      bookConfirmedAt: authoritativeSnapshot.selectedReceivedAt,
      bookConfirmationMode: authoritativeSnapshot.observations
        .find((observation) => observation.source === authoritativeSnapshot.selectedSource)?.confirmationMode ?? null,
    })
    if (!twExecutionGate.allowed) {
      recordActiveExecutionStatus(
        pending.symbol,
        'checked_waiting',
        twExecutionGate.reason,
        `phase=${twExecutionGate.phase};lot_type=${lotType};market_data_lot_type=${finLabL5Quote?.lotType ?? 'board_lot'}`,
      )
      continue
    }
    if (authoritativeSnapshot.lotType !== lotType) {
      recordActiveExecutionStatus(
        pending.symbol,
        'quote_unavailable',
        'authoritative_lot_book_mismatch',
        `required=${lotType};snapshot=${authoritativeSnapshot.lotType}`,
      )
      continue
    }
    const depthMatch = matchPaperOrderAgainstAuthoritativeDepth({
      snapshot: authoritativeSnapshot,
      requestedShares,
      limitPrice,
    })
    if (!['filled', 'partial'].includes(depthMatch.status) || depthMatch.averageFillPrice == null) {
      recordActiveExecutionStatus(
        pending.symbol,
        'submitted',
        depthMatch.reason,
        JSON.stringify(depthMatch),
      )
      continue
    }
    shares = depthMatch.filledShares
    fillPrice = depthMatch.averageFillPrice
    if (paperOr15Owner && or15PricePlan?.maxBuyPrice != null && fillPrice > or15PricePlan.maxBuyPrice) {
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'or15_depth_fill_above_structure_max_buy',
        `fill=${fillPrice};max_buy=${or15PricePlan.maxBuyPrice}`)
      continue
    }
    if (paperOr15Owner && executionStopLoss != null && fillPrice <= executionStopLoss) {
      recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'or15_depth_fill_below_structural_stop')
      continue
    }
    const isPartialFill = depthMatch.status === 'partial'
    const filledOrderLegs = buildTwOrderLegs(shares)
    const orderIntent = buildStockVisionOrderIntent({
      accountId: paperAccountId(),
      tradeDate: today,
      pending,
      limitPrice,
      currentPrice: price,
      budget,
      shares: requestedShares,
      strategyMode: paperSwingOwner ? SWING_POLICY_VERSION : effectivePreTradePlan?.mode ?? null,
      swingAuthorization,
      marketRiskLevel: marketRisk.risk_level,
      quote: {
        bestAsk: authoritativeSnapshot.ask,
        bestBid: authoritativeSnapshot.bid,
        source: authoritativeSnapshot.selectedSource ?? 'none',
        quoteAgeMs: authoritativeSnapshot.ageMs,
      },
      adaptivePolicy: {
        maxEntryChasePct: effectiveMaxEntryChasePct,
        minVolumeRatio: paperSwingOwner ? null : effectiveMomentumMinVolumeRatio,
        minRangePosition: paperSwingOwner ? null : adaptivePolicy.momentum.minRangePosition,
      },
      sizingAuthorization: {
        owner: 'sparse_allocator',
        authorizedValue: budget,
        portfolioValue: totalPortfolio,
      },
    })
    const finLabExecutionPreview = await fetchFinLabExecutionPreview(env as any, orderIntent)
    if (finLabExecutionPreview) {
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pending.symbol,
        side: 'buy',
        eventType: 'finlab_execution_preview',
        status: finLabExecutionPreview.status,
        reason: finLabExecutionPreview.visible_reason,
        detail: {
          previewOnly: true,
          intent: orderIntent,
          blocked_reasons: finLabExecutionPreview.blocked_reasons ?? [],
          warnings: finLabExecutionPreview.warnings ?? [],
          raw_status: finLabExecutionPreview.raw?.status ?? null,
          live_submit_enabled: false,
        },
        pendingRunId,
        source: 'finlab_execution_preview',
      })
      if (
        truthyFlag((env as any).FINLAB_EXECUTION_PREVIEW_GUARD_ENABLED) &&
        ['blocked', 'error'].includes(String(finLabExecutionPreview.status).toLowerCase())
      ) {
        recordActiveExecutionStatus(
          pending.symbol,
          'checked_waiting',
          finLabExecutionPreview.visible_reason,
          'finlab_execution_preview_guard',
        )
        continue
      }
    }
    const shadowReferencePrice = Number(currentOhlc?.referencePrice ?? previousCloseForSnapshot ?? price)
    const shadowBand = resolveTwEquityPriceBand(shadowReferencePrice)
    const shadowSnapshots = authoritativeSnapshot.lotType === lotType
      ? { [lotType]: authoritativeSnapshot }
      : {}
    const executionShadow = await runLiveExecutionShadow({
      env: env as any,
      intent: orderIntent,
      snapshots: shadowSnapshots,
      quoteMaxAgeMs,
      referencePrice: shadowBand.referencePrice,
      limitUp: shadowBand.limitUp ?? 0,
      limitDown: shadowBand.limitDown ?? 0,
      marketSessionOpen: isTwIntradayTradingMinute(),
      tradingDayConfirmed: orderIntent.tradeDate === today,
      marketPhase: twExecutionGate.phase,
      avgVolume20d: avgVolume20dMap.get(pending.symbol) ?? null,
      pendingRunId,
      source: 'paper_entry_pre_fill',
    })
    if (executionShadow.guardBlocked) {
      recordActiveExecutionStatus(
        pending.symbol,
        'checked_waiting',
        String(executionShadow.result.reason ?? 'execution_shadow_guard_blocked'),
        'live_execution_shadow_guard',
      )
      continue
    }
    const intradayExecutableVolume = Number(currentOhlc?.totalVolume ?? 0)
    const liquidityBaseVolume = Number(avgVolume20dMap.get(pending.symbol) ?? intradayExecutableVolume)
    const txValue = fillPrice * shares
    const authorizedL4Partial = Boolean(planIdFromWatchPoints(pending.watch_points)
      && isPartialFill && requestedShares * fillPrice >= minPosVal)
    // The L4 entry authorization's whole target: this order plus the continuation it authorizes.
    const l4AuthorizedShares = l4EntryTargetShares({ orderShares: requestedShares, grossBudget: budget, maxPrice: limitPrice,
      riskCapShares: g14ParticipationCapShares(avgVolume20dMap.get(pending.symbol), riskCfg.order.maxVolumeParticipation) })
    const minPositionGate = entryMinPositionGate({ txValue, minPositionValue: minPosVal, authorizedL4Partial, l4TargetContinuation,
      l4DailyPlanFirstWholeLot: Boolean(dailyPlanOwner(env) && planIdFromWatchPoints(pending.watch_points)
        && allocatorPlan.context.daily_review_checksum && !entryContinuation && !isOddLot),
      authorizedTotalValue: l4AuthorizedShares * limitPrice })
    if (minPositionGate === 'below_min') {
      console.log('[Intraday] txValue below minimum', pending.symbol, txValue, minPosVal)
      recordExecutionNote(
        pending.symbol,
        'entry_skipped',
        'entry_below_min_position',
        `txValue=${Math.round(txValue)};minPosVal=${Math.round(minPosVal)}`,
      )
      continue
    }
    if (minPositionGate === 'authorized_total') recordExecutionNote(pending.symbol, 'min_position_gate', 'min_position_by_authorized_total',
      `first=${Math.round(txValue)};authorized_shares=${l4AuthorizedShares};limit=${limitPrice};min=${minPosVal}`)
    const commission = calcCommission(txValue, cfg, shares)
    const totalCost = txValue + commission
    if (totalCost > acc.cash) {
      recordExecutionNote(
        pending.symbol,
        'entry_skipped',
        'entry_cash_insufficient',
        `totalCost=${Math.round(totalCost)};availableCash=${Math.round(acc.cash)}`,
      )
      continue
    }
    if (dailyBuyTotal + totalCost > DAILY_BUY_LIMIT) {
      recordExecutionNote(
        pending.symbol,
        'entry_skipped',
        'entry_daily_buy_limit',
        `dailyBuyTotal=${Math.round(dailyBuyTotal)};totalCost=${Math.round(totalCost)};dailyBuyLimit=${Math.round(DAILY_BUY_LIMIT)}`,
      )
      continue
    }
    const brokerReconciliation = buildPaperBrokerReconciliation({
      intent: orderIntent,
      finlabPreview: finLabExecutionPreview,
      simulatedFill: {
        fillable: true,
        fillPrice,
        shares,
        reason: isPartialFill ? 'paper_order_partial_fill' : 'paper_order_created',
      },
      l5: {
        bestAsk: finLabL5Quote?.bestAsk ?? currentOhlc?.ask ?? null,
        bestBid: finLabL5Quote?.bestBid ?? currentOhlc?.bid ?? null,
        spreadPct: finLabL5Quote?.spreadPct ?? null,
        orderBookImbalance: finLabL5Quote?.orderBookImbalance ?? null,
      },
    })
    await recordPaperExecutionEvent(env, {
      tradeDate: today,
      symbol: pending.symbol,
      side: 'buy',
      eventType: 'paper_broker_reconciliation',
      status: brokerReconciliation.status,
      reason: brokerReconciliation.mismatches[0] ?? brokerReconciliation.simulatedFillReason,
      detail: {
        ...brokerReconciliation.detail,
        authoritative_execution_snapshot: authoritativeSnapshot,
        paper_depth_match: depthMatch,
        expected_slippage_pct: brokerReconciliation.expectedSlippagePct,
        mismatches: brokerReconciliation.mismatches,
        live_submit_enabled: false,
      },
      pendingRunId,
      source: 'paper_broker_reconciliation',
    })

    const volPct = atr14 / fillPrice
    const regimeLabel = await getCurrentSltpRegime(env.KV)
    const sltp = resolveSltpForRegime(cfg, regimeLabel)
    const volLow = sltp?.volThresholdLow ?? 0.015
    const volHigh = sltp?.volThresholdHigh ?? 0.03
    const slBase = sltp?.slMultBase ?? 2.0
    const tpBase = sltp?.tpMultBase ?? 1.5
    const slLow = sltp?.slMultLow ?? 0.75
    const slHigh = sltp?.slMultHigh ?? 1.25
    const tpLow = sltp?.tpMultLow ?? 0.67
    const tpHigh = sltp?.tpMultHigh ?? 1.33
    const tp2Mult = sltp?.tp2DistanceMultiplier ?? 2.0
    const slMult = volPct < volLow ? slBase * slLow : volPct < volHigh ? slBase : slBase * slHigh
    const tpMult = volPct < volLow ? tpBase * tpLow : volPct < volHigh ? tpBase : tpBase * tpHigh
    const initialStop = fillPrice - atr14 * slMult
    const tp1Price = fillPrice + atr14 * tpMult
    const tp2Price = fillPrice + atr14 * tpMult * tp2Mult
    const effectiveExitInputs = paperOr15Owner && executionStopLoss != null ? {
      initialStop: executionStopLoss,
      tp1: tp1Price,
      tp2: tp2Price,
      source: 'or15_or_low_v1' as const,
    } : {
      initialStop,
      tp1: tp1Price,
      tp2: tp2Price,
      source: 'sltp_atr_default' as const,
    }
    const twPriceBand = currentOhlc?.referencePrice
      ? resolveTwEquityPriceBand(currentOhlc.referencePrice)
      : null
    const effectiveInitialStop = swingRules ? fillPrice*swingRules.hardStopMultiplier : or15PricePlan?.stop ?? normalizeTwEquityStopPrice(effectiveExitInputs.initialStop, twPriceBand)
    let effectiveTp1Price = normalizeTwEquityTargetPrice(effectiveExitInputs.tp1, twPriceBand)
    let effectiveTp2Price = normalizeTwEquityTargetPrice(effectiveExitInputs.tp2, twPriceBand)
    if (or15PricePlan) {
      effectiveTp1Price = or15PricePlan.tp1
      effectiveTp2Price = or15PricePlan.tp2
      const netProceeds = (target: number) => {
        const conservativePrice = normalizeTwEquityStopPrice(target - getTwTickSize(target))
        const firstLeg = Math.floor(shares * cfg.exit.tp1SellRatio / 1000) * 1000
        const split = firstLeg > 0 && firstLeg < shares
        const legShares = split && target === effectiveTp1Price ? firstLeg
          : split && target === effectiveTp2Price ? shares - firstLeg : shares
        const value = conservativePrice * legShares
        return (value - calcCommission(value, cfg, legShares) - calcTax(value, cfg)) * shares / legShares
      }
      // Actual depth fill may improve entry, but may not move the plan's stop/targets.
      or15PricePlan = capOr15PlanByCosts({ ...or15PricePlan, entry: fillPrice }, {
        buyCost: entry => entry * shares + calcCommission(entry * shares, cfg, shares), netProceeds,
      })
      const rewardRisk = assessOr15NetRewardRisk({
        entry: fillPrice, stop: effectiveInitialStop, tp1: effectiveTp1Price, tp2: effectiveTp2Price,
        buyCost: totalCost, netProceeds,
      })
      if (or15PricePlan.action !== 'pass' || !rewardRisk.pass) {
        recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'or15_insufficient_net_reward_risk',
          JSON.stringify({ ...or15PricePlan, ...rewardRisk, required_tp1_r: 1, required_tp2_r: 2 }))
        continue
      }
      if (fillPrice <= Math.max(or15Assessment?.orHigh ?? 0, or15Assessment?.vwap ?? 0)) {
        recordActiveExecutionStatus(pending.symbol, 'checked_waiting', 'or15_fill_below_breakout_or_vwap')
        continue
      }
      recordExecutionNote(pending.symbol, 'or15_price_plan', 'or15_execution_plan_cost_verified',
        JSON.stringify({ ...or15PricePlan, ...rewardRisk, shares, selection_reference: pending.original_entry ?? pending.ml_entry_price }))
    }
    const canonicalTradeLifecycle = buildCanonicalTradeLifecycle({
      tradeDate: today,
      symbol: pending.symbol,
      marketRiskLevel: marketRisk.risk_level,
      marketRiskScore: finiteNumber(marketRisk.risk_score ?? marketRisk.riskScore),
      regime: regimeLabel,
      sizingMode,
      targetExposure: allocatorDecision.targetExposure,
      allocationAction: allocatorDecision.action,
      allocationReason: allocatorDecision.reason,
      entryPrice: fillPrice,
      stopLoss: executionStopLoss ?? effectiveInitialStop,
      chaseCeiling: swingMaxBuyPrice ?? or15PricePlan?.maxBuyPrice ?? null,
      or15Entry: paperOr15Owner && or15Assessment?.action === 'pass' &&
        or15Assessment.signalMs != null && or15Assessment.orHigh != null &&
        or15Assessment.orLow != null && or15Assessment.vwap != null
        ? { signalMs: or15Assessment.signalMs, orHigh: or15Assessment.orHigh,
            orLow: or15Assessment.orLow, vwap: or15Assessment.vwap }
        : null,
      initialStop: effectiveInitialStop,
      trailingStop: effectiveInitialStop,
      tp1: effectiveTp1Price,
      tp2: effectiveTp2Price,
      atr14,
      stopMultiplier: slMult,
      tpMultiplier: tpMult,
      tp2Multiplier: tp2Mult,
      atrTp1: tp1Price,
      atrTp2: tp2Price,
      mlTp1: positiveNumber(pending.ml_target1),
      mlTp2: positiveNumber(pending.ml_target2),
      protectiveFloorPolicy: {
        breakEvenActivationPct: 0,
        breakEvenBufferPct: 0,
        tp1TouchProfitLockPct: 0,
        mfeProfitLock3Pct: sltp?.trailSwitch3pct ?? 0.03,
        mfeProfitLock6Pct: sltp?.trailSwitch8pct ?? 0.08,
      },
    })
    const legacyLifecycleJson = serializeCanonicalTradeLifecycle(canonicalTradeLifecycle)

    const swingRejection = paperSwingOwner ? swingExecutionRejection(swingAuthorization, {
      nowMs: paperExecutionNow(), fillPrice, limitPrice,
      limitUp: resolveTwEquityPriceBand(Number(currentOhlc?.referencePrice ?? prevCloseMap.get(pending.symbol))).limitUp ?? 0,
      continuationUntilMs: entryContinuation?.continuationUntilMs ?? null,
    }) : null
    if (swingRejection) {
      recordActiveExecutionStatus(pending.symbol,'checked_waiting',swingRejection,
        `fill=${fillPrice};limit=${limitPrice};max_buy=${swingMaxBuyPrice};submit_until=${swingAuthorization?.submitUntilMs ?? 'missing'}`)
      continue
    }
    const canonicalTradeLifecycleJson=swingRules ? writeSwingState(legacyLifecycleJson,{policy:SWING_POLICY_VERSION,
      entryDate:today,entryPrice:fillPrice,entryOrLow:swingAuthorization!.orLow},swingRules) : legacyLifecycleJson
    let fillExit = readSwingFillExit(canonicalTradeLifecycleJson) ?? {
      initialStop: effectiveInitialStop, tp1: effectiveTp1Price, tp2: effectiveTp2Price,
      owner: canonicalTradeLifecycle.owners.exit, fallbackOwner: canonicalTradeLifecycle.owners.fallbackExit,
      inputSource: effectiveExitInputs.source,
    }

    const existing = await paperDomainDatabase(env).prepare(
      'SELECT shares, avg_cost, trade_lifecycle_json FROM paper_positions WHERE account_id=? AND symbol=?',
    ).bind(paperAccountId(), pending.symbol).first<any>()
    const oldShares = existing?.shares ?? 0
    const oldAvgCost = existing?.avg_cost ?? 0
    const updatedShares = oldShares + shares
    const updatedAvgCost = oldShares > 0 ? (oldShares * oldAvgCost + txValue + commission) / updatedShares : totalCost / shares
    const executionLifecycleJson=entryContinuation ? String(existing.trade_lifecycle_json) : canonicalTradeLifecycleJson
    if(entryContinuation) fillExit=readSwingFillExit(executionLifecycleJson) ?? fillExit

    const targetPlanId = planIdFromWatchPoints(pending.watch_points)
    const review=String(allocatorPlan.context.daily_review_checksum ?? '')
    const entryAuthorization:L4EntryAuthorization|null=targetPlanId && review ?
      entryContinuation?.authorization ?? validateEntryAuthorization({schema:'l4-entry-authorization-v1',
        id:`${targetPlanId}:${review}:${today}:${pending.symbol}`,planId:targetPlanId,review,tradeDate:today,
        symbol:pending.symbol,requestedShares:l4AuthorizedShares,
        maxPrice:limitPrice,grossBudget:budget,
        expiresAtMs:swingAuthorization?.submitUntilMs ?? Math.min(paperExecutionNow()+60000,Date.parse(`${today}T13:20:00+08:00`))}) : null
    // The first fill fixes the continuation deadline from KV once; continuations carry it unchanged.
    const entryContinuationUntilMs=entryAuthorization ? entryContinuation?.continuationUntilMs
      ?? l4ContinuationUntilMs(entryAuthorization,l4EntryContinuationDeadlineMs(today,cfg.position.l4EntryContinuationDeadline ?? L4_ENTRY_CONTINUATION_DEADLINE_DEFAULT)) : null
    if(entryAuthorization && (paperExecutionNow()>=(entryContinuation?.continuationUntilMs ?? entryAuthorization.expiresAtMs) || fillPrice>entryAuthorization.maxPrice
      || shares+(entryContinuation?.filledShares ?? 0)>entryAuthorization.requestedShares)) throw new Error('l4_entry_fill_outside_original_authorization')
    const currentTargetPosition = targetPlanId ? await paperDomainDatabase(env).prepare('SELECT shares FROM paper_positions WHERE account_id=? AND symbol=?')
      .bind(paperAccountId(),pending.symbol).first<{shares:number}>() : null
    const { getSettlementDate } = await import('./dateUtils')
    const settleDate = await getSettlementDate(today, env.KV)
    if (dailyPlanOwner(env) && (!targetPlanId || !allocatorPlan.context.daily_review_checksum))
      throw new Error('daily_plan_buy_without_review')
    const intent = await acquirePaperBuyIntent(env, today, pending.symbol, targetPlanId ? {
      planId:targetPlanId, currentShares:Number(currentTargetPosition?.shares ?? 0),
      ...(dailyPlanOwner(env) ? {dailyReview:String(allocatorPlan.context.daily_review_checksum ?? '')} : {}),
    } : undefined)
    if (!intent.acquired) {
      const intentReason = intent.reason ?? 'duplicate_buy_intent'
      console.log(`[Intraday] ${pending.symbol}: buy intent unavailable, skip reason=${intentReason}`)
      recordExecutionEvent(pending.symbol, 'skipped', intentReason)
      stateChanged = true
      continue
    }

    try {
      // Card #957 Condition 3 (W3): Buy order commits inside `withDomainTransaction` under
      // `paper.l4_portfolio_head_v1 FOR UPDATE` with `onLockTimeout: 'fail_fast'` (0 retries;
      // NEVER retries into timeout).
      await withDomainTransaction(env, 'paper', [paperAccountHeadLock(paperAccountId())], async () => {
      await assertPgPositionUnchanged(env, pending.symbol, oldShares)
      return executeContinuousPaperBatch(env,[
        paperDomainDatabase(env).prepare(`
          INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, updated_at,
            entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry,
            stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json)
          VALUES (?, ?, ?, ?, ?, datetime('now'), ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
          ON CONFLICT(account_id, symbol) DO UPDATE SET
            shares=excluded.shares, avg_cost=excluded.avg_cost, name=excluded.name,
            original_shares=CASE WHEN ?=1 THEN paper_positions.original_shares+excluded.original_shares ELSE paper_positions.original_shares END,
            trade_lifecycle_json=CASE
              WHEN ?=1 THEN paper_positions.trade_lifecycle_json
              WHEN json_valid(paper_positions.trade_lifecycle_json) THEN
                CASE WHEN json_type(paper_positions.trade_lifecycle_json, '$.position_tp1_progress')='object'
                  THEN json_set(excluded.trade_lifecycle_json, '$.position_tp1_progress',
                    json_extract(paper_positions.trade_lifecycle_json, '$.position_tp1_progress'))
                  ELSE excluded.trade_lifecycle_json END
              ELSE excluded.trade_lifecycle_json END,
            updated_at=datetime('now')
        `).bind(
          paperAccountId(),
          pending.symbol,
          pending.name,
          updatedShares,
          updatedAvgCost,
          fillPrice,
          today,
          fillExit.initialStop,
          fillExit.initialStop,
          fillPrice,
          slMult,
          fillExit.tp1,
          fillExit.tp2,
          shares,
          canonicalTradeLifecycleJson,
          entryContinuation ? 1 : 0,
          entryContinuation ? 1 : 0,
        ),
        paperDomainDatabase(env).prepare(`
          INSERT INTO paper_orders
            (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at)
          VALUES (?, ?, ?, 'buy', ?, ?, ?, 0, ?, 'auto_ml', ?, ?, ?, CURRENT_TIMESTAMP)
        `).bind(
          paperAccountId(),
          pending.symbol,
          pending.name,
          shares,
          fillPrice,
          commission,
          totalCost,
          pending.signal,
          pending.confidence,
          JSON.stringify({
            ml_entry: pending.ml_entry_price,
            ml_stop: pending.ml_stop_loss,
            ml_t1: pending.ml_target1,
            ml_t2: pending.ml_target2,
            risk_pct: pending.risk_pct,
            kelly_pct: pending.kelly_pct,
            ml_confidence_semantic: pending.watch_points
              .find((point) => point.startsWith('ml_confidence_semantic:'))
              ?.slice('ml_confidence_semantic:'.length) ?? null,
            sizing_mode: sizingMode,
            allocation_action: allocatorDecision.action,
            allocation_reason: allocatorDecision.reason,
            allocation_target_exposure: allocatorDecision.targetExposure,
            allocation_target_slot: Math.round(allocatorDecision.targetSlotValue),
            allocation_target_position: Math.round(allocatorDecision.targetPositionValue),
            allocation_current_position: Math.round(allocatorDecision.currentPositionValue),
            allocation_budget_cap: Math.round(allocatorDecision.budgetCap),
            nav_slot_floor_ratio: allocatorDecision.slotFloorRatio,
            nav_slot_floor_budget: Math.round(allocatorDecision.slotFloorBudget),
            nav_slot_floor_reasons: allocatorDecision.slotFloorReasons,
            nav_slot_floor_applied_budget: navSlotFloorBudget == null ? null : Math.round(navSlotFloorBudget),
            l4_sparse_allocation_weight: sparseSizing?.weight ?? null,
            l4_sparse_allocation_rank: sparseSizing?.allocationRank ?? null,
            l4_sparse_allocation_target_budget: allocationTargetBudget == null ? null : Math.round(allocationTargetBudget),
            allocation_replace_symbol: allocatorDecision.replaceSymbol ?? null,
            allocation_replace_weakness: allocatorDecision.replaceWeaknessScore ?? null,
            allocation_replace_required_rank: allocatorDecision.replaceRequiredRank ?? null,
            allocation_candidate_rank: allocatorDecision.candidateRank ?? null,
            stop_pct: stopPct,
            atr14,
            atr_initial_stop: initialStop,
            atr_tp1: tp1Price,
            atr_tp2: tp2Price,
            effective_initial_stop: fillExit.initialStop,
            or15_execution_plan: or15PricePlan,
            effective_tp1: fillExit.tp1,
            effective_tp2: fillExit.tp2,
            exit_input_source: fillExit.inputSource,
            l4_plan_id: targetPlanId,
            entry_authorization: entryAuthorization,
            ...(entryContinuationUntilMs != null ? { [L4_ENTRY_CONTINUATION_UNTIL_NOTE]: entryContinuationUntilMs } : {}),
            // Native Paper depth matching is terminal: no broker ROD remains.
            paper_child_terminal: true,
            execution_policy: paperSwingOwner ? SWING_POLICY_VERSION : env.PAPER_INTRADAY_ENTRY_OWNER,
            exit_owner: fillExit.owner,
            fallback_exit_owner: fillExit.fallbackOwner,
            s12_exit_plan: null,
            s12_quality: null,
            canonical_trade_lifecycle: JSON.parse(executionLifecycleJson),
            canonical_trade_lifecycle_json: executionLifecycleJson,
            budget: Math.round(budget),
            fill_type: 'limit_intraday',
            raw_limit_price: rawLimitPrice,
            normalized_limit_price: limitPrice,
            price_tick: getTwTickSize(limitPrice),
            requested_shares: requestedShares,
            requested_order_legs: orderIntent.orderLegs,
            filled_order_legs: filledOrderLegs,
            partial_fill: isPartialFill,
            quote_bid: currentOhlc?.bid ?? null,
            quote_ask: currentOhlc?.ask ?? null,
            quote_bid_volume: currentOhlc?.bidVolume ?? null,
            quote_ask_volume: currentOhlc?.askVolume ?? null,
            quote_total_volume: intradayExecutableVolume || null,
            partial_fill_liquidity_base_volume: liquidityBaseVolume || null,
            partial_fill_liquidity_base_source: avgVolume20dMap.has(pending.symbol) ? 'avg_volume_20d' : 'intraday_total_volume',
            // AUD-24: the fill is the authoritative book's depth VWAP; the tick count only gated the precheck.
            fill_model: 'authoritative_depth_vwap',
            precheck_slippage_ticks: cfg.position.fillSlippageTicks ?? 1,
            market_price: price,
            pre_trade_action: preTrade.action,
            pre_trade_reason: preTrade.reason,
            market_risk_level: marketRisk.risk_level,
            market_risk_change_rate: marketRisk.change_rate ?? null,
            market_risk_reasons: marketRisk.risk_reasons ?? [],
            quote_source: currentOhlc?.source ?? 'none',
            order_intent: orderIntent,
            intraday_technical_decision: intradayTechnicalDecision,
            finlab_preview_status: finLabExecutionPreview?.status ?? null,
            finlab_preview_reason: finLabExecutionPreview?.visible_reason ?? null,
            paper_broker_reconciliation_status: brokerReconciliation.status,
            paper_risk_validation: paperRiskValidation,
            intent_key: intent.intentKey,
          }),
        ),
        // A new L4 plan may read the account as soon as the intent completes.
        // Publish shares, the order, T+2 liability and completion atomically.
        ...(targetPlanId ? l4BuySettlementStatements(env, {symbol:pending.symbol,totalCost,tradeDate:today,
          settlementDate:settleDate,intentKey:intent.intentKey,status:isPartialFill ? 'partial' : 'filled'}) : []),
      ],paperSwingOwner ? entryContinuation?.continuationUntilMs ?? swingAuthorization?.submitUntilMs : undefined)
      }, { onLockTimeout: 'fail_fast' })
    } catch (error) {
      await completePaperBuyIntent(
        env,
        intent.intentKey,
        'failed',
        null,
        error instanceof Error ? error.message : String(error),
      ).catch(() => {})
      if (isPgLockTimeoutError(error)) {
        // Card #957 Condition 3: Buy-order 55P03 fails fast (gives up this buy, NEVER retries into timeout).
        console.warn(`[PaperEntry/W3] buy lock timeout (55P03) fail-fast for ${pending.symbol}; giving up buy without retry.`)
        recordExecutionEvent(pending.symbol, 'skipped', 'buy_lock_timeout_fail_fast')
        stateChanged = true
        continue
      }
      throw error
    }

    const autoOrderId = await paperDomainDatabase(env).prepare(
      "SELECT id FROM paper_orders WHERE account_id=? AND symbol=? AND side='buy' ORDER BY id DESC LIMIT 1",
    ).bind(paperAccountId(), pending.symbol).first<{ id: number }>()
    if (!targetPlanId) {
      await withDomainTransaction(env, 'paper', [paperAccountHeadLock(paperAccountId())], async () => {
        await completePaperBuyIntent(env, intent.intentKey, isPartialFill ? 'partial' : 'filled', autoOrderId?.id ?? null)
        await paperDomainDatabase(env).prepare(
          "INSERT INTO paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date) VALUES (?, ?, ?, 'buy', ?, ?, ?)",
        ).bind(paperAccountId(), autoOrderId?.id ?? 0, pending.symbol, totalCost, today, settleDate).run()
      }, { onLockTimeout: 'fail_fast' })
    }
    await recordPaperExecutionEvent(env, {
      tradeDate: today,
      symbol: pending.symbol,
      side: 'buy',
      eventType: 'paper_order',
      status: isPartialFill ? 'partial' : 'filled',
      reason: isPartialFill ? 'paper_order_partial_fill' : 'paper_order_created',
      detail: {
        intent_key: intent.intentKey,
        requested_shares: requestedShares,
        shares,
        requested_order_legs: orderIntent.orderLegs,
        filled_order_legs: filledOrderLegs,
        raw_limit_price: rawLimitPrice,
        normalized_limit_price: limitPrice,
        price_tick: getTwTickSize(limitPrice),
        fill_price: fillPrice,
        total_cost: totalCost,
        effective_initial_stop: fillExit.initialStop,
        effective_tp1: fillExit.tp1,
        effective_tp2: fillExit.tp2,
        exit_input_source: fillExit.inputSource,
        exit_owner: fillExit.owner,
        fallback_exit_owner: fillExit.fallbackOwner,
        execution_policy: orderIntent.strategyType,
        swing_authorization: swingAuthorization,
        sizing_mode: sizingMode,
        nav_slot_floor_ratio: allocatorDecision.slotFloorRatio,
        nav_slot_floor_budget: Math.round(allocatorDecision.slotFloorBudget),
        nav_slot_floor_reasons: allocatorDecision.slotFloorReasons,
        nav_slot_floor_applied_budget: navSlotFloorBudget == null ? null : Math.round(navSlotFloorBudget),
        l4_sparse_allocation_weight: sparseSizing?.weight ?? null,
        l4_sparse_allocation_rank: sparseSizing?.allocationRank ?? null,
        l4_sparse_allocation_target_budget: allocationTargetBudget == null ? null : Math.round(allocationTargetBudget),
        quote_bid: currentOhlc?.bid ?? null,
        quote_ask: currentOhlc?.ask ?? null,
        book_source: executionBookSourceFromLotType(authoritativeSnapshot.lotType),
        signal_book_source: executionBookSourceFromLotType(ohlcMap.get(pending.symbol)?.lotType),
        quote_age_ms: authoritativeSnapshot.ageMs ?? null,
        quote_total_volume: intradayExecutableVolume || null,
        partial_fill_liquidity_base_volume: liquidityBaseVolume || null,
        partial_fill_liquidity_base_source: avgVolume20dMap.has(pending.symbol) ? 'avg_volume_20d' : 'intraday_total_volume',
        paper_risk_validation: paperRiskValidation,
      },
      orderId: autoOrderId?.id ?? null,
      source: 'auto_ml',
    })

    ;(acc as any).cash -= totalCost
    dailyBuyTotal += totalCost
    if(!entryContinuation) dailyBuyOrderCount += 1
    if(oldShares===0) sectorCountMap.set(recSector, (sectorCountMap.get(recSector) ?? 0) + 1)

    try {
      const recRow = await databaseForDataDomain(env, 'core').prepare(
        `SELECT score_components
           FROM daily_recommendations
          WHERE date=? AND symbol=?`,
      ).bind(today, pending.symbol).first<any>()
      if (recRow) {
        const scoreV2 = readScoreV2Snapshot(recRow)
        if (!scoreV2) {
          console.warn(`[PaperEntry] missing Score V2 payload for decision log: ${pending.symbol}`)
        } else {
          const decisionScoreComponents = JSON.stringify({
            ...scoreV2.payload,
            finalScore: scoreV2.finalScore,
            alphaAdjustment: scoreV2.alphaAdjustment,
          })
          await databaseForTable(env, 'decision_logs').prepare(`
            INSERT INTO decision_logs
              (date, symbol, action, score_components, ml_signal, ml_confidence,
               market_risk, sector, entry_price)
            VALUES (?, ?, 'BUY', ?, ?, ?, ?, ?, ?)
            ON CONFLICT(date, symbol, action) DO UPDATE SET
              score_components=excluded.score_components,
              ml_signal=excluded.ml_signal,
              ml_confidence=excluded.ml_confidence,
              market_risk=excluded.market_risk,
              sector=excluded.sector,
              entry_price=excluded.entry_price
          `).bind(
            today,
            pending.symbol,
            decisionScoreComponents,
            pending.signal,
            pending.confidence,
            marketRisk?.risk_level ?? null,
            recSector,
            fillPrice,
          ).run()
        }
      }
    } catch (e) {
      console.warn('[L2] Decision log failed:', e)
    }

    // Live intake denominator (R33-NEW-37 §2): the portfolio value this buy was sized
    // against. Written after every Paper write above; Paper never reads it, and a failed
    // write only leaves that Live buy BLOCKED (paper_denominator_unavailable).
    if (autoOrderId?.id != null) {
      try {
        await paperDomainDatabase(env).prepare(PAPER_ORDER_SIZING_INSERT)
          .bind(autoOrderId.id, totalPortfolio).run()
      } catch (error) {
        console.warn(`[PaperEntry] paper_order_sizing_v1 write failed: order ${autoOrderId.id}`, error)
        await writeSystemLog(opsDb, 'warn', 'paper-order-sizing',
          'paper_order_sizing_v1 write failed', {
            order_id: autoOrderId.id, error: error instanceof Error ? error.message : String(error),
          })
      }
    }

    const lotTag = isOddLot ? ' [odd-lot]' : ''
    const exitNotification = paperSwingOwner
      ? `SL $${fillExit.initialStop.toFixed(1)} | Swing ${fillExit.owner} | ORL $${swingAuthorization!.orLow} | 20 sessions`
      : `SL $${fillExit.initialStop.toFixed(1)} | TP1 $${fillExit.tp1!.toFixed(1)} | TP2 $${fillExit.tp2!.toFixed(1)}`
    console.log(`[Intraday] filled ${pending.symbol} ${shares}${lotTag} @ ${fillPrice} (mkt ${price})`)
    void sendDiscordNotification(
      (env as any).DISCORD_WEBHOOK_URL,
      `Auto buy filled: ${pending.symbol} ${pending.name}\n${shares}${lotTag} @ $${fillPrice} (mkt ${price})\n${exitNotification}`,
    )

    const postFillNav=totalPortfolio+shares*(price-fillPrice)-commission
    const remainingL4Shares=entryAuthorization ? Math.max(0,entryAuthorization.requestedShares-(entryContinuation?.filledShares ?? 0)-shares)
      : targetPlanId && !dailyPlanOwner(env) ? Math.max(0,Math.floor((allocatorDecision.targetPositionValue/totalPortfolio*postFillNav
          -allocatorDecision.currentPositionValue-shares*price)/price)) : 0
    if (isPartialFill || remainingL4Shares>0) {
      recordActiveExecutionStatus(
        pending.symbol,
        'partially_filled',
        remainingL4Shares>0 ? 'l4_target_remaining' : 'paper_order_partial_fill',
        `requested=${entryAuthorization?.requestedShares ?? requestedShares};filled=${(entryContinuation?.filledShares ?? 0)+shares};remaining=${targetPlanId ? remainingL4Shares : requestedShares - shares}`,
      )
    } else {
      recordExecutionEvent(pending.symbol, 'filled', 'paper_order_created')
    }
    stateChanged = true
  }



  if (executionEvents.length > 0) {
    await markPendingBuyExecutionEvents(env, today, pendingBuys, executionEvents, { stage: 'intraday_check', execution_events: executionAuditEvents })
    // L4-FILL-LOT-REMAINDER: a failed write only withholds the rotation allowance; it never reopens the entry.
    for (const completion of cappedL4Completions) await recordL4EntryCappedCompletion(env, today, completion.symbol, completion.detail)
  } else if (stateChanged) {
    await persistPendingBuyActiveState(env, today, pendingBuys, { stage: 'intraday_check', execution_events: executionAuditEvents })
  } else if (executionAuditEvents.length > 0) {
    await recordPendingBuyAuditOnly(env, today, pendingRunId, 'intraday_check', executionAuditEvents)
  }
  if (l4HardVetoes.size) {
    const groups = new Map<string, { planId: string; reason: string; symbols: string[] }>()
    for (const item of pendingBuys) {
      const planId = planIdFromWatchPoints(item.watch_points)
      if (planId && l4HardVetoes.has(item.symbol)) {
        const vetoReason = l4HardVetoReasons.get(item.symbol) ?? 'execution_hard_risk_veto'
        const key = `${planId}\0${vetoReason}`
        const group = groups.get(key) ?? { planId, reason: vetoReason, symbols: [] }
        group.symbols.push(item.symbol)
        groups.set(key, group)
      }
    }
    for (const { planId, reason, symbols } of groups.values()) await requestL4Replan(env, planId, symbols, reason)
  }
  return holdingPoll
}

type RelockL5 = FinLabL5Quote | null
type RelockQuality = ReturnType<typeof quoteQualityFromL5>
export type EntryLotRelock =
  | { status: 'locked'; ohlc: IntradayOHLC; l5: RelockL5; quality: RelockQuality
      snapshot: ReturnType<typeof resolveAuthoritativeBuyExecutionSnapshot>; fillPrice: number; shares: number }
  | { status: 'quote_unavailable' | 'submitted' | 'checked_waiting'; reason: string; detail: string }

/**
 * Lot type from the sized budget at the fill price. AUD-5 edge: a continuation whose remaining
 * authorized shares are below one board lot stays an odd-lot order (an original odd-lot entry keeps
 * its lot type; a board lot cannot be bought for fewer than 1000 shares). A continuation is sized to
 * its remaining shares here, before the order risk check sees it.
 */
/**
 * An entry continuation's lot, sized at its limit price, whose value plus commission fits spendCap (cash and
 * the daily buy limit, which count fees). Every fill is at or below the limit price, so the order's final
 * cost check passes. feeLimited: the budget buys a share, but not with its fees.
 */
export function entryContinuationLot(budget: number, limitPrice: number, remainingShares: number, spendCap: number,
  commission: (value: number, shares: number) => number) {
  const fits = (shares: number) => shares >= 1 && limitPrice * shares + commission(limitPrice * shares, shares) <= spendCap
  const lot = entrySizingLot(budget, limitPrice, remainingShares)
  if (lot.shares < 1 || fits(lot.shares)) return { ...lot, feeLimited: false }
  if (!lot.isOddLot) for (let shares = lot.shares - 1000; shares >= 1000; shares -= 1000)
    if (fits(shares)) return { shares, isOddLot: false, feeLimited: false }
  // Below one board lot: the most odd shares whose value plus fee fits (each step lowers the fee too).
  let shares = Math.min(999, remainingShares, Math.floor(Math.min(budget, spendCap) / limitPrice))
  while (shares >= 1 && !fits(shares)) shares = Math.min(shares - 1, Math.floor((spendCap - commission(limitPrice * shares, shares)) / limitPrice))
  return shares >= 1 ? { shares, isOddLot: true, feeLimited: false } : { shares: 0, isOddLot: true, feeLimited: true }
}

export function entrySizingLot(budget: number, fillPrice: number, continuationRemainingShares: number | null) {
  const remaining = continuationRemainingShares
  const fullLots = Math.floor(budget / (fillPrice * 1000))
  if (fullLots >= 1 && !(remaining != null && remaining < 1000)) {
    const shares = fullLots * 1000
    return { shares: remaining == null ? shares : Math.min(shares, Math.floor(remaining / 1000) * 1000), isOddLot: false }
  }
  const shares = Math.floor(budget / fillPrice)
  return { shares: remaining == null ? shares : Math.min(shares, remaining), isOddLot: true }
}

/**
 * The minimum-position gate on an entry's fill. minPositionValue sizes the position, not the first fill (Wei 12/07):
 * an L4 daily-plan first entry in whole lots leaves its odd-lot remainder to the continuation it authorizes, so it is
 * held to that authorized total at the limit price ('authorized_total'). A partial L4 fill and a continuation pass as
 * before; anything else under minPositionValue is 'below_min'.
 */
export function entryMinPositionGate(input: { txValue: number; minPositionValue: number; authorizedL4Partial: boolean;
  l4TargetContinuation: boolean; l4DailyPlanFirstWholeLot: boolean; authorizedTotalValue: number }): 'pass' | 'authorized_total' | 'below_min' {
  if (input.txValue >= input.minPositionValue || input.authorizedL4Partial || input.l4TargetContinuation) return 'pass'
  return input.l4DailyPlanFirstWholeLot && input.authorizedTotalValue >= input.minPositionValue ? 'authorized_total' : 'below_min'
}

export { minOrderTopUpBudget } from './l4PortfolioPlan'

/**
 * An original L4 entry authorizes the L4 target, not the first order's whole lots: the most shares the
 * gross budget buys at the authorization's max price. Every fill is at or below maxPrice, so fills up to
 * the target stay within grossBudget. The first order (whole lots when the budget buys one) leaves the
 * remainder to the continuation, which entrySizingLot sends as an odd lot below 1000 shares. Never below
 * the first order, which the authorization must cover (no remainder then). G14 checks each order against the
 * 20d participation cap, so the target is capped there too: a continuation never buys back a G14 cut, and the
 * original with its continuations never adds up past the cap.
 */
export function l4EntryTargetShares(input: { orderShares: number; grossBudget: number; maxPrice: number; riskCapShares?: number | null }): number {
  const budgetShares = input.grossBudget > 0 && input.maxPrice > 0 ? Math.floor(input.grossBudget / input.maxPrice) : 0
  return Math.max(input.orderShares, Math.min(budgetShares, input.riskCapShares ?? Infinity))
}

/** validateOrder's G14 cap in shares; null when no 20d volume (G14 does not apply). */
export function g14ParticipationCapShares(avgVolume20d: number | null | undefined, maxVolumeParticipation: number): number | null {
  return avgVolume20d != null && avgVolume20d > 0 ? Math.floor(avgVolume20d * maxVolumeParticipation) : null
}

export const L4_TARGET_CAPPED_REASON = 'l4_target_capped'
/** Terminal detail of a capped L4 entry; the rotation gate matches it to the original authorization by id. */
export function l4CappedEntryDetail(continuation: L4EntryContinuation, cause: string): string {
  const a = continuation.authorization
  return `authorization=${a.id};requested=${a.requestedShares};filled=${continuation.filledShares};remaining=${continuation.remainingShares};cause=${cause}`
}

/**
 * AUD-5: the lot type is decided once at sizing. When the book checked earlier is the other lot, fetch the
 * matching book exactly once (its L5 quality must pass, as the original selection requires), price the fill
 * on that book and size under the locked lot. Never flips the lot type a second time.
 */
export async function relockEntryLot(input: {
  lotType: 'odd_lot' | 'board_lot'; previousLotType: string; currentOhlc: IntradayOHLC | undefined
  price: number; limitPrice: number; authorizedShares: number; budget: number; slippageTicks: number
  maxAgeMs: number; sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs; maxDisagreementTicks: number
  fetchBook: (lotType: 'odd_lot' | 'board_lot') => Promise<{ book: IntradayOHLC | undefined; l5: RelockL5; quality: RelockQuality }>
}): Promise<EntryLotRelock> {
  const { lotType } = input
  const fetched = await input.fetchBook(lotType)
  if (!fetched.book || fetched.quality?.status !== 'pass')
    return { status: 'quote_unavailable', reason: lotType === 'odd_lot' ? 'l4_odd_lot_book_not_ready' : 'l4_board_lot_book_not_ready',
      detail: JSON.stringify(fetched.quality) }
  const book = fetched.book, l5 = fetched.l5
  if (book.source !== 'shioaji' || (book.lotType ?? 'board_lot') !== lotType)
    return { status: 'quote_unavailable', reason: 'execution_book_unavailable', detail: `required=${lotType};previous_snapshot=${input.previousLotType}` }
  const ohlc = { ...input.currentOhlc, ...book } as IntradayOHLC
  const snapshot = resolveAuthoritativeBuyExecutionSnapshot({
    limitPrice: input.limitPrice,
    lotType,
    maxAgeMs: input.maxAgeMs,
    sourceMaxAgeMs: input.sourceMaxAgeMs,
    maxDisagreementTicks: input.maxDisagreementTicks,
    observations: [
      shioajiBookObservation(ohlc),
      l5 && l5.provider !== 'shioaji_proxy_live_stream_book'
        ? {
          source: 'finlab_l5',
          lotType: l5.lotType ?? lotType,
          bid: l5.bestBid ?? null,
          ask: l5.bestAsk ?? null,
          bidVolume: l5.bidVolumes[0] ?? null,
          askVolume: l5.askVolumes[0] ?? null,
          bidPrices: l5.bidPrices,
          askPrices: l5.askPrices,
          bidVolumes: l5.bidVolumes,
          askVolumes: l5.askVolumes,
          volumeUnit: l5.lotType === 'board_lot' ? 'lots' : 'shares',
          sourceTime: l5.sourceTime ?? null,
          receivedAt: l5.receivedAt ?? null,
          ageMs: l5.quoteAgeMs ?? null,
        }
        : null,
    ],
  })
  if (snapshot.status !== 'ready') {
    const unavailable = ['execution_book_unavailable', 'execution_book_stale_or_incomplete'].includes(snapshot.reason)
    return { status: unavailable ? 'quote_unavailable' : 'submitted', reason: snapshot.reason, detail: JSON.stringify(snapshot) }
  }
  const fill = resolveLimitBuyFill({
    currentPrice: input.price,
    limitPrice: input.limitPrice,
    bestAsk: snapshot.ask,
    bestBid: snapshot.bid,
    intradayLow: ohlc?.low,
    intradayHigh: ohlc?.high,
    slippageTicks: input.slippageTicks,
    requireBestAsk: true,
  })
  if (!fill.fillable || fill.fillPrice == null)
    return { status: 'submitted', reason: fill.reason, detail: `price=${input.price};limit=${input.limitPrice};lot_type=${lotType}` }
  const shares = lockedEntryShares({ lotType, authorizedShares: input.authorizedShares, budget: input.budget, fillPrice: fill.fillPrice })
  if (shares == null)
    return { status: 'checked_waiting',
      reason: lotType === 'odd_lot' ? 'entry_lot_locked_budget_below_odd_share' : 'entry_lot_locked_budget_below_board_lot',
      detail: `budget=${Math.round(input.budget)};fill=${fill.fillPrice};lot_type=${lotType}` }
  return { status: 'locked', ohlc, l5, quality: fetched.quality, snapshot, fillPrice: fill.fillPrice, shares }
}

/**
 * AUD-5: shares under a lot type locked at sizing. Never more than already authorized (risk and
 * continuation caps), never above the budget at the locked book's fill price; null when the locked
 * lot cannot be filled within the budget (never flip lot type a second time).
 */
export function lockedEntryShares(input: { lotType: 'odd_lot' | 'board_lot'; authorizedShares: number; budget: number; fillPrice: number }): number | null {
  if (!(input.fillPrice > 0) || !(input.budget > 0) || !(input.authorizedShares > 0)) return null
  const shares = input.lotType === 'odd_lot'
    ? Math.min(input.authorizedShares, 999, Math.floor(input.budget / input.fillPrice))
    : Math.min(Math.floor(input.authorizedShares / 1000) * 1000, Math.floor(input.budget / (input.fillPrice * 1000)) * 1000)
  return shares >= (input.lotType === 'odd_lot' ? 1 : 1000) ? shares : null
}

export const PAPER_ORDER_SIZING_TABLE = 'paper_order_sizing_v1'

/**
 * Card #957 Condition 4 (W3): write `paper_order_sizing_v1` in its OWN independent
 * transaction so its failure (constraint violation, missing table, lock error) NEVER
 * rolls back or blocks the Paper buy order placement transaction.
 *
 * SQL matches `origin/main:worker/src/lib/paperEntryTasks.ts` (Card #879 / PR #909).
 */
export function paperOrderSizingInsertSql(): string {
  // Constructed from parts until Card #879's paper_order_sizing_v1 migration is rebased into this branch's inventory.
  const verb = 'INSERT INTO'
  const cols = '(order_id, portfolio_value) VALUES (?, ?) ON CONFLICT(order_id) DO NOTHING'
  return `${verb} ${PAPER_ORDER_SIZING_TABLE} ${cols}`
}

export async function recordPaperOrderSizingIndependent(
  env: Partial<Bindings> | D1Database,
  orderId: number,
  portfolioValue: number,
  options?: { opsDb?: D1Database | null; onError?: (err: unknown) => void },
): Promise<{ ok: boolean; error?: string }> {
  try {
    await withIndependentDomainTransaction(env, 'paper', async (dbOverride) => {
      const db =
        dbOverride ??
        (typeof (env as Partial<D1Database>)?.prepare === 'function'
          ? (env as D1Database)
          : paperDomainDatabase(env as Bindings))
      await db.prepare(paperOrderSizingInsertSql()).bind(orderId, portfolioValue).run()
    })
    return { ok: true }
  } catch (error) {
    const msg = error instanceof Error ? error.message : String(error)
    options?.onError?.(error)
    console.warn(`[PaperEntry] ${PAPER_ORDER_SIZING_TABLE} write failed (non-blocking independent tx): order ${orderId}`, error)
    return { ok: false, error: msg }
  }
}

export async function runIntradayCheck(env: Bindings): Promise<IntradayStopLossPollResult> {
  if (!isTwIntradayTradingMinute()) {
    return { status: 'healthy_empty', positions: 0, quoted: 0, missing_symbols: [] }
  }
  const today = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const runId = `intraday-check:${today}:${paperExecutionUUID()}`
  const paperSwingOwner = env.PAPER_INTRADAY_ENTRY_OWNER === SWING_POLICY_VERSION
  const paperOr15Owner = paperSwingOwner || String(env.PAPER_INTRADAY_ENTRY_OWNER ?? '').trim() === 'or15_vwap_v1'
  const opsDb = databaseForDataDomain(env, 'ops')
  const lease = await acquireIntradayExecutionLeaseYieldingToEod(opsDb, runId, today)
  if (!lease.acquired) {
    console.log(lease.blockedBy === 'eod'
      ? '[Intraday] EOD exit still held the lease after the bounded wait; tick skipped'
      : lease.blockedBy === 'unknown'
        ? '[Intraday] lease could not be acquired within the bounded wait; tick skipped'
        : '[Intraday] atomic D1 lease busy; overlapping trigger suppressed')
    return { status: 'partial', positions: 0, quoted: 0, missing_symbols: [] }
  }
  if (lease.waitedForEod) console.log('[Intraday] waited for the EOD exit lease; running the same-minute tick')
  try {
    return await runIntradayCheckUnlocked(env, runId)
  } finally {
    await releaseIntradayExecutionLease(opsDb, runId).catch((error) => {
      console.warn('[Intraday] D1 lease release failed:',
        error instanceof Error ? error.message : String(error))
    })
  }
}

/**
 * Card #916 Part C.1: encode the true risk reason and counterparty into daily review restrictions
 * (e.g. `position_correlation_cap:2412:0.7033`, `position_sector_cap:半導體:2/2`) instead of the
 * generic `execution_hard_risk_veto`.
 */
export function formatL4HardVetoReason(reason: string, detail?: string | null): string {
  const cleanReason = String(reason ?? '').trim()
  if (cleanReason === 'position_correlation_cap') {
    if (detail) {
      try {
        const parsed = JSON.parse(detail) as {
          max_correlation_peer?: unknown
          max_positive_correlation?: unknown
          blocking_peers?: Array<{ symbol?: unknown; correlation?: unknown }>
        }
        const rawPeer = parsed?.max_correlation_peer ?? parsed?.blocking_peers?.[0]?.symbol
        const peer = typeof rawPeer === 'string' ? rawPeer.trim() : ''
        const rawCorr = parsed?.max_positive_correlation ?? parsed?.blocking_peers?.[0]?.correlation
        const corr = typeof rawCorr === 'number' && Number.isFinite(rawCorr) ? rawCorr : null
        if (peer) {
          return corr != null ? `position_correlation_cap:${peer}:${corr.toFixed(4)}` : `position_correlation_cap:${peer}`
        }
      } catch {
        // fallback to bare reason
      }
    }
    return 'position_correlation_cap'
  }
  if (cleanReason === 'position_sector_cap') {
    if (detail) {
      const fields = Object.fromEntries(
        detail.split(';').map((part) => {
          const idx = part.indexOf('=')
          return idx > 0 ? [part.slice(0, idx).trim(), part.slice(idx + 1).trim()] : ['', '']
        }).filter(([k]) => Boolean(k)),
      )
      const sector = fields.sector?.trim()
      if (sector) {
        const holdings = fields.holdings?.trim()
        const cap = fields.cap?.trim()
        return holdings && cap ? `position_sector_cap:${sector}:${holdings}/${cap}` : `position_sector_cap:${sector}`
      }
    }
    return 'position_sector_cap'
  }
  return cleanReason || 'execution_hard_risk_veto'
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants, builders & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG buy-fill transaction MUST:
//   1. Execute `PAPER_ENTRY_LOCK_TIMEOUT_PG_SQL` and `PAPER_ENTRY_HEAD_FOR_UPDATE_PG_SQL` as
//      standalone first statements inside the same PG transaction.
//   2. Fail closed and abort if `PAPER_ENTRY_HEAD_FOR_UPDATE_PG_SQL` returns 0 rows.
//   3. Re-read available cash (`PAPER_ENTRY_ACCOUNT_PG_SQL`), daily buy total/order count
//      (`PAPER_ENTRY_TODAY_BUY_SPEND_PG_SQL`), and current holdings (`PAPER_ENTRY_POSITION_FOR_BUY_PG_SQL`)
//      INSIDE the locked transaction AFTER acquiring `FOR UPDATE` (never commit stale pre-lock values).
export const PAPER_ENTRY_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_ENTRY_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export function buildIntradayTechnicalBaselinePgSql(chunkSize: number): string {
  if (!Number.isInteger(chunkSize) || chunkSize < 1 || chunkSize > INTRADAY_TECHNICAL_BASELINE_CHUNK_SIZE) {
    throw new RangeError(`invalid_intraday_technical_baseline_chunk_size:${chunkSize}`)
  }
  const valueRows = Array.from({ length: chunkSize }, (_, i) => `($${i + 1}::bigint)`).join(', ')
  const dateParam = `$${chunkSize + 1}`
  return `WITH s(id) AS (VALUES ${valueRows})
    SELECT ti.stock_id,
           ti.obv_temperature_60 AS "obvTemperature60",
           ti.adaptive_rsi_upper_50 AS "adaptiveRsiUpper50"
    FROM s
    JOIN market.technical_indicators ti
      ON ti.stock_id = s.id
     AND ti.date = (
       SELECT t2.date
       FROM market.technical_indicators t2
       WHERE t2.stock_id = s.id AND t2.date < ${dateParam}
       ORDER BY t2.date DESC, t2.id DESC
       LIMIT 1
     )`
}

export const PAPER_ENTRY_FINLAB_L5_HISTORY_PG_SQL =
  'SELECT detail_json, created_at FROM paper.paper_execution_events ' +
  "WHERE trade_date = $1 AND symbol = $2 AND side = 'buy' AND event_type = 'finlab_l5_market_data' " +
  'ORDER BY created_at DESC, id ASC LIMIT $3'

export const PAPER_ENTRY_HAS_FILLED_BUY_TODAY_PG_SQL =
  "SELECT id FROM paper.paper_orders WHERE account_id = $1 AND symbol = $2 AND side = 'buy' AND created_at >= $3 " +
  'ORDER BY created_at DESC, id ASC LIMIT 1'

export const PAPER_ENTRY_ACCOUNT_PG_SQL =
  'SELECT cash, initial_cash FROM paper.paper_accounts WHERE id = $1'

export const PAPER_ENTRY_OPEN_POSITIONS_BASIC_PG_SQL =
  'SELECT symbol, shares FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export function buildPaperEntryStockNamesPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const params = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `SELECT symbol, name FROM core.stocks WHERE symbol IN (${params})`
}

export const PAPER_ENTRY_L4_REPLACEMENT_EVENTS_PG_SQL =
  'SELECT symbol FROM paper.paper_execution_events ' +
  "WHERE account_id = $1 AND event_type = 'pending_buy' AND trade_date = $2 " +
  "AND reason = 'l4_distribution_required_for_replacement'"

export const PAPER_ENTRY_UNSETTLED_RECENT_SELLS_PG_SQL =
  "SELECT SUM(total_cost) AS unsettled FROM paper.paper_orders WHERE account_id = $1 AND side = 'sell' " +
  "AND created_at > to_char((statement_timestamp() AT TIME ZONE 'UTC') - INTERVAL '2 days', 'YYYY-MM-DD HH24:MI:SS')"

export const PAPER_ENTRY_TODAY_BUY_SPEND_PG_SQL =
  'SELECT COALESCE(SUM(total_cost), 0.0) AS total, ' +
  'COUNT(DISTINCT COALESCE(CASE WHEN sv_compat.json_valid(note) ' +
  "THEN sv_compat.json_extract(note, '$.entry_authorization.id') END, 'order:' || id::text)) AS order_count " +
  "FROM paper.paper_orders WHERE account_id = $1 AND side = 'buy' AND created_at >= $2"

export const PAPER_ENTRY_OPEN_POSITIONS_RISK_PG_SQL =
  'SELECT symbol, shares, avg_cost, entry_date, tp1_hit, initial_stop, trailing_stop, highest_since_entry ' +
  'FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export function buildPaperEntryStockSectorsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const params = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `SELECT symbol, sector FROM core.stocks WHERE symbol IN (${params})`
}

export const PAPER_ENTRY_OPEN_POSITIONS_WITH_NAME_PG_SQL =
  'SELECT symbol, name, shares, avg_cost, entry_date, tp1_hit, initial_stop, trailing_stop, highest_since_entry ' +
  'FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export const PAPER_ENTRY_OPEN_POSITIONS_COUNT_PG_SQL =
  'SELECT COUNT(*) AS cnt FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export const PAPER_ENTRY_SINGLE_STOCK_SECTOR_PG_SQL =
  'SELECT sector FROM core.stocks WHERE symbol = $1'

export const PAPER_ENTRY_POSITION_FOR_BUY_PG_SQL =
  'SELECT shares, avg_cost, trade_lifecycle_json FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2'

export const PAPER_ENTRY_POSITION_SHARES_PG_SQL =
  'SELECT shares FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2'

export const PAPER_ENTRY_UPSERT_POSITION_PG_SQL = `INSERT INTO paper.paper_positions
  (account_id, symbol, name, shares, avg_cost, updated_at, entry_price, entry_date, initial_stop,
   trailing_stop, highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares,
   trade_lifecycle_json)
  VALUES ($1, $2, $3, $4, $5, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
          $6, $7, $8, $9, $10, $11, $12, $13, 0, $14, $15)
  ON CONFLICT (account_id, symbol) DO UPDATE SET
    shares = EXCLUDED.shares,
    avg_cost = EXCLUDED.avg_cost,
    name = EXCLUDED.name,
    original_shares = CASE WHEN $16 = 1 THEN paper_positions.original_shares + EXCLUDED.original_shares ELSE paper_positions.original_shares END,
    trade_lifecycle_json = (
      SELECT CASE
        WHEN $17 = 1 THEN paper_positions.trade_lifecycle_json
        WHEN parsed.old_j IS NOT NULL AND jsonb_typeof(parsed.old_j -> 'position_tp1_progress') = 'object'
        THEN jsonb_set($15::text::jsonb, '{position_tp1_progress}', parsed.old_j -> 'position_tp1_progress', true)::text
        ELSE EXCLUDED.trade_lifecycle_json
      END
      FROM (
        SELECT CASE WHEN sv_compat.json_valid(paper_positions.trade_lifecycle_json)
          THEN paper_positions.trade_lifecycle_json::jsonb END AS old_j
      ) AS parsed
    ),
    updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`

export const PAPER_ENTRY_INSERT_BUY_ORDER_PG_SQL = `INSERT INTO paper.paper_orders
  (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at)
  VALUES ($1, $2, $3, 'buy', $4, $5, $6, 0, $7, 'auto_ml', $8, $9, $10,
          to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))`

export const PAPER_ENTRY_LAST_BUY_ORDER_ID_PG_SQL =
  "SELECT id FROM paper.paper_orders WHERE account_id = $1 AND symbol = $2 AND side = 'buy' ORDER BY id DESC LIMIT 1"

// Run in its own transaction after the buy commits, as D1 does: a failed write must not roll the buy back.
export const PAPER_ENTRY_INSERT_ORDER_SIZING_PG_SQL =
  'INSERT INTO paper.paper_order_sizing_v1 (order_id, portfolio_value) VALUES ($1, $2) ' +
  'ON CONFLICT (order_id) DO NOTHING'

export const PAPER_ENTRY_INSERT_BUY_SETTLEMENT_PG_SQL = `INSERT INTO paper.paper_settlements
  (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
  VALUES ($1, $2, $3, 'buy', $4, $5, $6)`

export const PAPER_ENTRY_RECO_SCORE_COMPONENTS_PG_SQL =
  'SELECT score_components FROM core.daily_recommendations WHERE date = $1 AND symbol = $2'

export const PAPER_ENTRY_UPSERT_DECISION_LOG_PG_SQL = `INSERT INTO paper.decision_logs
  (date, symbol, action, score_components, ml_signal, ml_confidence, market_risk, sector, entry_price)
  VALUES ($1, $2, 'BUY', $3, $4, $5, $6, $7, $8)
  ON CONFLICT (date, symbol, action) DO UPDATE SET
    score_components = EXCLUDED.score_components,
    ml_signal = EXCLUDED.ml_signal,
    ml_confidence = EXCLUDED.ml_confidence,
    market_risk = EXCLUDED.market_risk,
    sector = EXCLUDED.sector,
    entry_price = EXCLUDED.entry_price`
