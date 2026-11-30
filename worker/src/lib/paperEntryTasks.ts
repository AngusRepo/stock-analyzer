import { createSwingEntryAssessor } from './paperSwingAssessment'
import { shioajiBookObservation, validatedBookL5 } from './paperExecutionBook'
import { getPrevTradingDay } from './paperMarketData'
import { SWING_POLICY_VERSION, SWING_LAST_ENTRY_MINUTE_FROM_OPEN, swingExitRules, type SwingEntryDecision } from './paperSwingPolicy'
import { executeContinuousPaperBatch } from './paperContinuousExecution'
import { writeSwingState, readSwingFillExit } from './paperSwingLifecycle'
import { swingExecutionAuthorization, swingExecutionRejection } from './paperSwingExecution'
import { dailyPlanOwner, readL4ExecutionPlan as readL4PortfolioPlan } from './paperDailyPlanRuntime'
import { requestL4Replan, flushL4Replans } from './l4Replan'
import { getPrevTradingDay as getL4PreviousSession } from './paperMarketData'
import { assertL4PlanCurrentPolicy, planIdFromWatchPoints, l4TargetExecutionDecision } from './l4PortfolioPlan'
import { paperExecutionDate, paperExecutionNow, paperAccountId, paperExecutionFetch, paperExecutionUUID } from './paperExecutionScope'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sendDiscordNotification } from './notify'
import { getCurrentRegime as getCurrentSltpRegime, getTradingConfig, l4EntryContinuationDeadlineMs, resolveSltpForRegime } from './tradingConfig'
import { batchGetExecutionOrderbooks, batchGetIntradayOHLC, batchGetIntradayPrices, type IntradayOHLC } from './paperIntradayData'
import { executionBookTimingAges } from './executionBookTiming'
import { INTRADAY_PRICE_DISPLAY_MAX_AGE_MS, putIntradayPrice } from './paperIntradayPriceCache'
import { recordSellSettlement } from './paperMarketData'
import { batchGetAtrByDomain, batchGetClosingPricesByDomain } from './paperMarketDomainData'
import { calcCommission, calcTax, resolveFillSlippageTicks, resolveLimitBuyFill, resolveMarketSellFill } from './paperTradeMath'
import { matchPaperOrderAgainstAuthoritativeDepth } from './paperOrderBookMatcher'
import { buildSellOrderNote } from './paperOrderAccounting'
import { forceDayTradeClose, pollIntradayStopLoss, type IntradayStopLossPollResult } from './paperExitTasks'
import {
  loadPendingBuySnapshot,
  markPendingBuyExecutionEvents,
  persistPendingBuyActiveState,
  recordPendingBuyAuditOnly,
  type PendingBuy,
} from './pendingBuyStore'
import type { PendingBuyExecutionEvent, PendingBuyTerminalExecutionStatus } from './pendingBuyExecutionState'
import { checkCircuitBreakersForDomains } from './pendingBuyOrchestrator'
import { mergeIntradayPortfolioRisk, readP9IntradayHalt, checkP9IntradayDrawdown } from './intradayPortfolioRisk'
import { checkP8DailyPnl } from './riskChecks/p8DailyPnl'
import { resolveCircuitAdjustedSingleNameCap } from './riskPositionSizing'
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
import { buildStockVisionOrderIntent, buildStockVisionSellOrderIntent } from './stockvisionOrderIntent'
import { buildPaperBrokerReconciliation } from './paperBrokerReconciliation'
import { resolveAuthoritativeBuyExecutionSnapshot } from './authoritativeExecutionSnapshot'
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
import {
  applyS12TakeoverContinuity,
  assessS12IntradayStructureFromBaseBars,
  isS12ExecutableLongAssessment,
  isS12HardVetoAssessment,
  isS12PrimaryOwnerBlockingAssessment,
  resolveS12UnifiedDecision,
  s12TimingPolicyFromEnv,
  s12PreTradeTechnicalDecision,
  type S12IntradayAssessment,
  type S12IntradayGateMode,
} from './s12IntradayStructure'
import { buildCanonicalTradeLifecycle, serializeCanonicalTradeLifecycle } from './canonicalTradeLifecycle'
import { persistS12StructureSnapshot } from './s12StructureSnapshots'
import {
  acquireIntradayExecutionLease,
  refreshIntradayExecutionLease,
  releaseIntradayExecutionLease,
} from './intradayExecutionLease'
import { loadIntradayTechnicalRollingBars, loadOr15AuthoritativeMinuteBars, loadS12IntradayBaseBars, rollingBarsToOhlcvRows, type S12BaseBarSource } from './s12RuntimeBars'
import { assessOr15NetRewardRisk } from './or15PaperPricePolicy'
import { buildOr15ExecutionPlan, capOr15PlanByCosts } from './or15ExecutionPlan'
import {
  applyS12TwCalibrationArtifact,
  listApprovedS12TwCalibrationArtifacts,
  resolveS12TwCalibrationArtifact,
  type S12TwCalibrationArtifact,
  type S12TwExitCalibration,
} from './s12TwEquityCalibration'
import { migrateCanonicalLifecycleExitFusionV2, resolveTwEquityExitFusionV2 } from './twEquityExitFusion'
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
import { readScoreV2Snapshot } from './scoreV2Taxonomy'
import {
  buildFiveSlotCapitalPlan,
  buildFiveSlotExecutionDecision,
  fiveSlotHoldingWeaknessScore,
  formatFiveSlotDecisionWatchPoint,
  type FiveSlotDecision,
  type FiveSlotCandidate,
  type FiveSlotHolding,
} from './fiveSlotCapitalAllocator'
import { l4SparseSizingFromWatchPoints, resolveL4SparseBudgetFloor } from './l4SparseAllocationSizing'
import { withD1ReadRetry } from './d1TransientRetry'
import { getRiskConfig } from './riskConfig'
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
import { assessPositionCorrelation } from './positionRiskDistribution'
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
  loadMarketPriceHistoryBySymbols,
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

function s12GateMode(value: unknown): S12IntradayGateMode {
  const normalized = String(value ?? '').trim().toLowerCase()
  if (normalized === 'assist_entry' || normalized === 'assist' || normalized === 'entry') return 'assist_entry'
  if (normalized === 'require_ready') return 'require_ready'
  if (normalized === 'block_invalidated' || normalized === 'block') return 'block_invalidated'
  return 'observe'
}

function minutesSinceTwMarketOpen(hour: number, minute: number): number {
  return hour * 60 + minute - 9 * 60
}

function finiteNumber(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

interface S12AssistEntryOverlay {
  entryPrice: number
  sizeMultiplier: number | null
  stopLoss: number | null
  chaseCeiling: number | null
  maxEntryChasePct: number | null
  detail: string
}

interface S12RuntimeSidecar {
  assessment: S12IntradayAssessment
  technicalDecision: { action: 'pass' | 'defer' | 'skip'; reason: string; detail: string } | null
  assistEntryOverlay: S12AssistEntryOverlay | null
  barSource: S12BaseBarSource
  exitCalibration: S12TwExitCalibration | null
  calibrationArtifactId: string | null
}

function positiveNumber(value: unknown): number | null {
  const n = finiteNumber(value)
  return n != null && n > 0 ? n : null
}

export function resolveS12AssistedExitInputs(params: {
  fillPrice: number
  s12Assessment: S12IntradayAssessment | null
  s12AssistApplied: boolean
  atrInitialStop: number
  atrTp1: number
  atrTp2: number
}): {
  initialStop: number
  tp1: number
  tp2: number
  source: 'tw_equity_exit_fusion_v2' | 'sltp_atr_default'
} {
  if (!params.s12AssistApplied || !params.s12Assessment) {
    return {
      initialStop: params.atrInitialStop,
      tp1: params.atrTp1,
      tp2: params.atrTp2,
      source: 'sltp_atr_default',
    }
  }

  const structuralStop =
    positiveNumber(params.s12Assessment.exitPlan.trailingStop.initial) ??
    positiveNumber(params.s12Assessment.execution.stopLoss)
  const initialStop =
    structuralStop != null && structuralStop < params.fillPrice
      ? structuralStop
      : params.atrInitialStop
  return {
    initialStop,
    tp1: params.atrTp1,
    tp2: params.atrTp2,
    source: 'tw_equity_exit_fusion_v2',
  }
}

function roundPct(value: number): number {
  return Math.round(value * 10_000) / 10_000
}

function s12VwapFastAcceptance(assessment: S12IntradayAssessment | null): boolean {
  return /(?:^|[;,\s])vwap_fast_acceptance=(true|1)(?:[;,\s]|$)/i.test(String(assessment?.detail ?? ''))
}

function s12AllocatorAdvisory(assessment: S12IntradayAssessment | null): boolean {
  if (!assessment || assessment.invalidated || isS12HardVetoAssessment(assessment)) return false
  return !isS12ExecutableLongAssessment(assessment)
}

function buildS12AssistEntryOverlay(
  assessment: S12IntradayAssessment | null,
  mode: S12IntradayGateMode,
  maxChasePctCap: number,
): S12AssistEntryOverlay | null {
  if (
    mode !== 'assist_entry' ||
    !assessment?.ready ||
    assessment.maturity.takeoverRole !== 'long_entry'
  ) return null
  const entryPrice = positiveNumber(assessment.execution.entryPrice)
  if (entryPrice == null) return null
  const sizeMultiplier = positiveNumber(assessment.execution.sizeMultiplier)
  if (sizeMultiplier != null && sizeMultiplier > 1) return null
  const stopLoss = positiveNumber(assessment.execution.stopLoss)
  const chaseCeiling = positiveNumber(assessment.execution.chaseCeiling)
  const rawChasePct =
    chaseCeiling != null && chaseCeiling >= entryPrice
      ? (chaseCeiling - entryPrice) / entryPrice
      : null
  const maxEntryChasePct =
    rawChasePct != null
      ? roundPct(maxChasePctCap > 0 ? Math.min(rawChasePct, maxChasePctCap) : rawChasePct)
      : null
  const detail = [
    `state=${assessment.state}`,
    `maturity_tier=${assessment.maturity.tier}`,
    `risk_mode=${assessment.maturity.riskMode}`,
    assessment.setupId ? `setup_id=${assessment.setupId}` : null,
    `entry=${entryPrice}`,
    sizeMultiplier != null ? `size_multiplier=${sizeMultiplier}` : null,
    stopLoss != null ? `stop=${stopLoss}` : null,
    chaseCeiling != null ? `chase_ceiling=${chaseCeiling}` : null,
    maxEntryChasePct != null ? `max_entry_chase_pct=${maxEntryChasePct}` : null,
    assessment.execution.target1 != null ? `t1=${assessment.execution.target1}` : null,
  ].filter(Boolean).join(';')
  return { entryPrice, sizeMultiplier, stopLoss, chaseCeiling, maxEntryChasePct, detail }
}

function buildS12AssistTradePlan(
  overlay: S12AssistEntryOverlay,
  fallbackPlan: PreTradeOhlcvTradePlan | null,
): PreTradeOhlcvTradePlan {
  const chaseCeiling = overlay.chaseCeiling ?? fallbackPlan?.optimisticHigh ?? fallbackPlan?.resistance ?? overlay.entryPrice
  const stopLoss = overlay.stopLoss ?? fallbackPlan?.support ?? fallbackPlan?.atrDefense ?? null
  return {
    source: 'ohlcv',
    mode: 'pullback',
    confirmation: overlay.entryPrice,
    resistance: chaseCeiling,
    support: stopLoss,
    atrDefense: stopLoss,
    volumeNode: overlay.entryPrice,
    buyReferenceLow: Math.min(overlay.entryPrice, positiveNumber(fallbackPlan?.buyReferenceLow) ?? overlay.entryPrice),
    buyReferenceHigh: overlay.entryPrice,
    optimisticLow: overlay.entryPrice,
    optimisticHigh: chaseCeiling,
  }
}

function s12PrimaryMomentumContext(base: PreTradeMomentumContext): PreTradeMomentumContext {
  const hasVolumeRatio = base.volumeRatio != null && Number.isFinite(Number(base.volumeRatio))
  return {
    ...base,
    slope5min: null,
    rangePosition: null,
    error: hasVolumeRatio ? null : base.error ?? null,
  }
}

async function loadExecutionBlockedSymbols(env: Bindings, tradeDate: string): Promise<Set<string>> {
  const policy = await loadTradingRestrictionBuckets(env, tradeDate, {
    refreshOfficialIfStale: true,
    refreshTtlMs: EXECUTION_RESTRICTED_REFRESH_TTL_MS,
  }).catch(() => null)
  return policy?.hardBlockedSymbols ?? new Set<string>()
}

interface IntradayTechnicalBaseline {
  obvTemperature60: number | null
  adaptiveRsiUpper50: number | null
}

async function batchGetIntradayTechnicalBaselines(
  env: Bindings,
  symbols: string[],
  beforeDate: string,
): Promise<Map<string, IntradayTechnicalBaseline>> {
  const identities = await loadCoreStockIdentitiesBySymbols(env, symbols)
  const byId = new Map([...identities.values()].map((row) => [Number(row.id), row.symbol]))
  const out = new Map<string, IntradayTechnicalBaseline>()
  const ids = [...byId.keys()]
  for (let offset = 0; offset < ids.length; offset += 400) {
    const chunk = ids.slice(offset, offset + 400)
    const placeholders = chunk.map(() => '?').join(',')
    const { results } = await databaseForDataDomain(env, 'market').prepare(`
      SELECT ti.stock_id,
             ti.obv_temperature_60 AS obvTemperature60,
             ti.adaptive_rsi_upper_50 AS adaptiveRsiUpper50
        FROM technical_indicators ti
       WHERE ti.stock_id IN (${placeholders})
         AND ti.date < ?
       ORDER BY ti.stock_id, ti.date DESC
    `).bind(...chunk, beforeDate).all<any>()
    for (const row of results ?? []) {
      const symbol = byId.get(Number(row.stock_id))
      if (!symbol || out.has(symbol)) continue
      out.set(symbol, {
        obvTemperature60: finiteNumber(row.obvTemperature60),
        adaptiveRsiUpper50: finiteNumber(row.adaptiveRsiUpper50),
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

function shouldPersistActiveExecutionStatus(status: PendingBuyActiveExecutionStatus): boolean {
  return status === 'checked_waiting' ||
    status === 'requoted' ||
    status === 'partially_filled' ||
    status === 'quote_unavailable'
}

async function runIntradayCheckUnlocked(env: Bindings, leaseRunId: string): Promise<IntradayStopLossPollResult> {
  const paperSwingOwner = env.PAPER_INTRADAY_ENTRY_OWNER === SWING_POLICY_VERSION
  const paperOr15Owner = paperSwingOwner || String(env.PAPER_INTRADAY_ENTRY_OWNER ?? '').trim() === 'or15_vwap_v1'
  const opsDb = databaseForDataDomain(env, 'ops')
  const cfg = await getTradingConfig(env.KV)
  const riskCfg = await getRiskConfig(env.KV)
  const configuredMaxSingleNamePct = riskCfg.position.maxSingleNamePct
  const { hour: twHour, minute: twMin } = getTwClockParts()
  const minutesSinceOpen = minutesSinceTwMarketOpen(twHour, twMin)
  const isMarketOpen = isTwIntradayTradingMinute()

  if (!isMarketOpen) return { status: 'healthy_empty', positions: 0, quoted: 0, missing_symbols: [] }
  const today = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  if (!await refreshIntradayExecutionLease(opsDb, leaseRunId)) {
    throw new Error('intraday_execution_lease_lost_after_precheck')
  }

  const baseCb = await checkCircuitBreakersForDomains(env, cfg, env.KV)
  let holdingPoll = await pollIntradayStopLoss(env, baseCb)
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
      const nameCap=resolveCircuitAdjustedSingleNameCap({configuredSingleNameCap:configuredMaxSingleNamePct,
        circuitBaselinePositionPct:cfg.circuit.maxPositionPct,circuitEffectivePositionPct:baseCb.maxPositionPct})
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
  const effectiveMaxPositionPct = resolveCircuitAdjustedSingleNameCap({
    configuredSingleNameCap: configuredMaxSingleNamePct,
    circuitBaselinePositionPct: cfg.circuit.maxPositionPct,
    circuitEffectivePositionPct: cb.maxPositionPct,
  })
  if (!await refreshIntradayExecutionLease(opsDb, leaseRunId)) {
    throw new Error('intraday_execution_lease_lost_after_holding_poll')
  }

  if (twHour === 13 && twMin === 24) await forceDayTradeClose(env, cfg, today)
  if (twHour === 13 && twMin >= (paperSwingOwner ? 21 : 25)) {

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
  const pendingSymbols = pendingBuys.map((b) => b.symbol)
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
    })
  }
  // Re-read the live stream book at the signal boundary after the initial quote pass.
  const sinceOpen = paperExecutionNow() - Date.parse(`${today}T09:00:00+08:00`)
  const signalWindowOpen = paperSwingOwner && sinceOpen >= 20 * 60_000
    && sinceOpen < (SWING_LAST_ENTRY_MINUTE_FROM_OPEN + 1) * 60_000
    && sinceOpen % (5 * 60_000) < 60_000
  const quoteStreamRecheckAttempted = new Set<string>()
  if (signalWindowOpen) {
    const signalMs = paperExecutionNow() - sinceOpen % (5 * 60_000)
    const unconfirmed = pendingSymbols.filter((symbol) => {
      const quote = ohlcMap.get(symbol)
      return !quote || quote.bid == null || quote.ask == null
        || !Number.isFinite(Date.parse(quote.quoteTime ?? ''))
        || Date.parse(quote.quoteTime ?? '') < signalMs
    })
    if (unconfirmed.length > 0) {
      for (const symbol of unconfirmed) quoteStreamRecheckAttempted.add(symbol)
      const recovered = await batchGetExecutionOrderbooks(unconfirmed, {
        SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
        PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
        marketDataLotType: 'board_lot',
        onOrderbookDiagnostic,
      })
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
  if (paperSwingOwner) {
    // L4-FILL-WINDOW-EXTEND: the assessor asks for the deadline only once a signal's recovery window has passed.
    const assess = createSwingEntryAssessor(env,today,cfg.position.strongBreakoutMaxEntryChasePct,async (pending,plan) => {
      if (!plan.execution_review || planIdFromWatchPoints(pending.watch_points) !== plan.plan_id) return null
      const continuation = await readL4EntryContinuation(env,today,pending.symbol,plan.plan_id,plan.execution_review.checksum)
      return continuation && continuation.remainingShares > 0 ? continuation.continuationUntilMs : null
    })
    await Promise.all(pendingBuys.map(async pending => {
      const receipt = await assess(pending,priceMap.get(pending.symbol) ?? NaN,ohlcMap.get(pending.symbol))
      const a = receipt.assessment
      swingSidecars.set(pending.symbol,a)
      or15Sidecars.set(pending.symbol,{action:a.action,reason:a.reason,signalMs:a.signalMs??null,
        orHigh:a.orHigh??null,orLow:a.orLow??null,vwap:a.vwap??null,latestBarMs:a.signalMs??null})
      or15BarSources.set(pending.symbol,receipt.barSource)
      if(receipt.barError)or15BarErrors.set(pending.symbol,receipt.barError)
      await recordPaperExecutionEvent(env,{
        tradeDate:today,symbol:pending.symbol,side:'buy',eventType:'intraday_technical_decision',
        status:a.action,reason:a.reason,detail:{owner:SWING_POLICY_VERSION,signal:a,
          bar_source:receipt.barSource,bar_error:receipt.barError,s12_role:'not_in_entry_path',paper_only:true},
        pendingRunId,source:SWING_POLICY_VERSION,
      })
    }))
  }
  // Missing holding risk evidence blocks new exposure, never the independent signal receipt.
  if (holdingPoll.status === 'partial' && holdingPoll.missing_symbols.length > 0) {
    const reason = 'holding_risk_evidence_unavailable'
    const detail = JSON.stringify({missing_symbols:holdingPoll.missing_symbols,quoted:holdingPoll.quoted,positions:holdingPoll.positions})
    const transition=applyPendingBuyExecutionStatusUpdates(pendingBuys,pendingBuys.map(item=>({
      symbol:item.symbol,status:'checked_waiting' as const,reason,detail,
    })))
    await persistPendingBuyActiveState(env,today,transition.activeItems as PendingBuy[],{stage:'holding_risk_gate',reason,detail})
    await Promise.all(pendingBuys.map(item=>recordPaperExecutionEvent(env,{
      tradeDate:today,symbol:item.symbol,side:'buy',eventType:'paper_order',status:'blocked',reason,
      detail:{missing_symbols:holdingPoll.missing_symbols},pendingRunId,source:'holding_risk_gate',
    })))
    return holdingPoll
  }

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
  if (zeroPriceSymbols.length > 0) {
    const errMsg = `Shioaji quote anomaly: ${zeroPriceSymbols.join(',')}`
    console.error(`[Intraday] error ${errMsg}`)
    await env.KV.put(
      `scheduler:run:intraday-error:${today}`,
      JSON.stringify({ error: errMsg, symbols: zeroPriceSymbols, timestamp: paperExecutionDate().toISOString() }),
      { expirationTtl: 86400 },
    )
    if ((env as any).DISCORD_WEBHOOK_URL) {
      void sendDiscordNotification(
        (env as any).DISCORD_WEBHOOK_URL,
        `Error **Shioaji quote missing** ${errMsg} (${zeroPriceSymbols.length}/${pendingSymbols.length} symbols)`,
      )
    }
    await Promise.all(zeroPriceSymbols.map((symbol) => recordPaperExecutionEvent(env, {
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
      },
      pendingRunId,
      source: paperOr15Owner ? 'or15_vwap_entry_v1' : 's12_intraday_structure',
    })))
  }
  if (priceMap.size === 0) {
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
  const availableCash = await getAvailCash(paperDomainDatabase(env), paperAccountId())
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
  for (const [symbol, quote] of posQuoteMap) {
    const price = positiveNumber(quote.last)
    if (price != null) posQuotePriceMap.set(symbol, price)
  }
  const quoteMissingPosSymbols = posSymbols.filter((symbol: string) => !posQuotePriceMap.has(symbol))
  const previousSession = await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV, today)
  // AUD-20: a holding without a live quote is marked only at the previous session's exact close.
  const posFallbackPriceMap = quoteMissingPosSymbols.length > 0
    ? await withD1ReadRetry(
      'position_price_fallback',
      'stock_prices_session_close',
      () => batchGetClosingPricesByDomain(env, quoteMissingPosSymbols, previousSession),
    )
    : new Map<string, number>()
  const positionValuation = computePaperPositionValuation({
    positions: (positions ?? []).map((pos: any) => ({
      symbol: String(pos.symbol ?? ''),
      shares: Number(pos.shares ?? 0),
    })),
    quotePrices: posQuotePriceMap,
    fallbackPrices: posFallbackPriceMap,
  })
  const posValueMap = positionValuation.symbolPrices
  if (positionValuation.missingSymbols.length > 0) {
    // No live quote and no dated previous-session close: the NAV is unknown, so no new buy
    // may be sized against it. Exits are unaffected.
    const detail = JSON.stringify({ missing_symbols: positionValuation.missingSymbols,
      fallback_price_date: previousSession, fallback_symbols: positionValuation.fallbackSymbols })
    await persistPendingBuyActiveState(env, today, pendingBuys,
      { stage: 'intraday_nav_valuation', reason: 'intraday_nav_marks_missing', detail })
    await Promise.all(pendingBuys.map(item => recordPaperExecutionEvent(env, { tradeDate: today, symbol: item.symbol,
      side: 'buy', eventType: 'paper_order', status: 'blocked', reason: 'intraday_nav_marks_missing',
      detail: { missing_symbols: positionValuation.missingSymbols, fallback_price_date: previousSession },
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
    const risk = await checkP9IntradayDrawdown(paperDomainDatabase(env), env.KV, paperAccountId(), today, totalPortfolio, riskCfg,
      { defaults: cb, effectiveBuy: cb.buyConfThreshold, effectiveSell: cb.sellConfThreshold },
      totalPortfolio + corporateBounds.upper - corporateBounds.lower)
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

  const maxPos = cfg.position.maxPositions ?? 5
  let dailySwaps = 0
  const maxSwaps = cfg.position.maxDailySwaps ?? 1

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
    targetExposureCap: cb.targetExposurePct ?? null,
    blackTargetExposure: riskCfg.portfolio.blackTargetExposure,
    slotFloorCapByLevel: riskCfg.portfolio.slotFloorCapByLevel,
  }

  const distributionEnabled = Boolean((cfg as any).l4Distribution)
  if (distributionEnabled && pendingBuys.some(item => !planIdFromWatchPoints(item.watch_points))) {
    throw new Error('l4_distribution_pending_plan_missing')
  }
  if (!distributionEnabled && !pendingBuys.some(item => planIdFromWatchPoints(item.watch_points)) && currentPositionCount >= maxPos && pendingBuys.length > 0) {
    console.log(`[Intraday] Position cap ${currentPositionCount}/${maxPos} reached, evaluating replacements...`)

    const { results: fullPositions } = await withD1ReadRetry(
      'replacement_position_snapshot',
      'paper_positions_full',
      () => paperDomainDatabase(env).prepare(`
        SELECT symbol, name, shares, avg_cost, entry_date, entry_price,
               initial_stop, trailing_stop, tp1_price, tp1_hit, highest_since_entry
        FROM paper_positions WHERE account_id=? AND shares>0
      `).bind(paperAccountId()).all<any>(),
    )

    const weaknessScores: { symbol: string; score: number }[] = []
    for (const pos of fullPositions ?? []) {
      const daysHeld = pos.entry_date
        ? Math.floor((paperExecutionNow() + 8 * 3600_000 - new Date(pos.entry_date + 'T00:00:00+08:00').getTime()) / 86400_000)
        : 0
      const score = fiveSlotHoldingWeaknessScore({
        symbol: String(pos.symbol),
        shares: Number(pos.shares ?? 0),
        avgCost: Number(pos.avg_cost ?? 0),
        lastPrice: posValueMap.get(pos.symbol) ?? Number(pos.avg_cost ?? 0),
        initialStop: finiteNumber(pos.initial_stop),
        trailingStop: finiteNumber(pos.trailing_stop),
        highestSinceEntry: finiteNumber(pos.highest_since_entry),
        daysHeld,
        tp1Hit: Boolean(pos.tp1_hit),
      })
      weaknessScores.push({ symbol: pos.symbol, score })
    }
    weaknessScores.sort((a, b) => b.score - a.score)

    const minHoldDays = cfg.position.swapMinHoldDays ?? 3
    const autoSwapPlan = buildFiveSlotCapitalPlan({
      account: {
        cash: Number((acc as any).cash ?? 0),
        totalPortfolio,
        dailyRemaining: cfg.position.dailyBuyLimit,
      },
      marketRiskLevel: marketRisk.risk_level,
      marketContext: allocatorMarketContext,
      config: {
        maxPositions: maxPos,
        maxPctOfPortfolio: effectiveMaxPositionPct,
        maxPctOfCash: cfg.position.maxPctOfCash,
        dailyBuyLimit: cfg.position.dailyBuyLimit,
        minPositionValue: cfg.position.minPositionValue ?? 30_000,
        swapThreshold: cfg.position.swapThreshold,
      },
      holdings: (fullPositions ?? []).map((pos: any) => ({
        symbol: String(pos.symbol),
        shares: Number(pos.shares ?? 0),
        avgCost: Number(pos.avg_cost ?? 0),
        lastPrice: posValueMap.get(pos.symbol) ?? Number(pos.avg_cost ?? 0),
        initialStop: finiteNumber(pos.initial_stop),
        trailingStop: finiteNumber(pos.trailing_stop),
        highestSinceEntry: finiteNumber(pos.highest_since_entry),
        daysHeld: pos.entry_date
          ? Math.floor((paperExecutionNow() + 8 * 3600_000 - new Date(String(pos.entry_date).slice(0, 10) + 'T00:00:00+08:00').getTime()) / 86400_000)
          : 0,
        tp1Hit: Boolean(pos.tp1_hit),
      })),
      candidates: pendingBuys.map((pending) => ({
        symbol: pending.symbol,
        confidence: pending.confidence,
        score_v2: pending.score_v2 ?? null,
        riskPct: pending.risk_pct,
      })),
    })

    const soldSwapSymbols = new Set<string>()
    for (const pending of [...pendingBuys]) {
      if (dailySwaps >= maxSwaps) break
      if ((fullPositions ?? []).length === 0) break

      const replacementDecision = autoSwapPlan.decisions.get(pending.symbol)
      if (replacementDecision?.action !== 'replace' || !replacementDecision.replaceSymbol) {
        console.log(`[Swap] ${pending.symbol} allocator decision=${replacementDecision?.action ?? 'none'}, skip replacement`)
        continue
      }
      const weakest = {
        symbol: replacementDecision.replaceSymbol,
        score: replacementDecision.replaceWeaknessScore ?? 0,
      }
      if (soldSwapSymbols.has(weakest.symbol)) continue
      const weakPos = (fullPositions ?? []).find((p: any) => p.symbol === weakest.symbol)
      if (!weakPos) continue

      const replacementQuote = ohlcMap.get(pending.symbol)
      const replacementPrice = priceMap.get(pending.symbol)
      const replacementFill = resolveLimitBuyFill({
        currentPrice: Number(replacementPrice ?? 0),
        limitPrice: Number(pending.ml_entry_price ?? 0),
        bestAsk: replacementQuote?.ask,
        bestBid: replacementQuote?.bid,
        intradayLow: replacementQuote?.low,
        intradayHigh: replacementQuote?.high,
        slippageTicks: cfg.position.fillSlippageTicks ?? 1,
        requireBestAsk: true,
      })
      if (replacementQuote?.source !== 'shioaji' || !replacementFill.fillable || replacementFill.fillPrice == null) {
        await recordPaperExecutionEvent(env, {
          tradeDate: today,
          symbol: pending.symbol,
          eventType: 'pending_buy',
          status: 'allocator_skip',
          reason: 'auto_swap_replacement_not_executable',
          detail: {
            sell_symbol: weakest.symbol,
            replacement_source: replacementQuote?.source ?? 'missing',
            replacement_price: replacementPrice ?? null,
            replacement_entry: pending.ml_entry_price ?? null,
            fill_reason: replacementFill.reason,
          },
          source: 'auto_swap',
        })
        continue
      }

      const daysHeld = weakPos.entry_date
        ? Math.floor((paperExecutionNow() + 8 * 3600_000 - new Date(weakPos.entry_date).getTime()) / 86400_000)
        : 0
      if (daysHeld < minHoldDays) {
        console.log(`[Swap] ${weakest.symbol} held only ${daysHeld}d < ${minHoldDays}d, skip swap`)
        continue
      }

      const weakPx = posValueMap.get(weakest.symbol) ?? weakPos.avg_cost
      if (weakPos.tp1_price && weakPx >= weakPos.tp1_price * cfg.position.tp1ProximityRatio) {
        console.log(`[Swap] ${weakest.symbol} near TP1 (${weakPx}/${weakPos.tp1_price}), skip swap`)
        continue
      }

      const weakQuote = posQuoteMap.get(weakest.symbol)
      if (!weakQuote) {
        await recordPaperExecutionEvent(env, {
          tradeDate: today,
          symbol: weakest.symbol,
          side: 'sell',
          eventType: 'paper_order',
          status: 'skipped',
          reason: 'auto_swap_quote_unavailable',
          detail: { replaced_by: pending.symbol, weakness_score: Math.round(weakest.score * 10) / 10 },
          source: 'auto_swap',
        })
        continue
      }
      const sellFill = resolveMarketSellFill({
        currentPrice: weakQuote.last,
        bestBid: weakQuote.bid,
        bestAsk: weakQuote.ask,
        intradayLow: weakQuote.low,
        intradayHigh: weakQuote.high,
        slippageTicks: resolveFillSlippageTicks(cfg),
        requireBestBid: true,
      })
      if (!sellFill.fillable || sellFill.fillPrice == null) {
        await recordPaperExecutionEvent(env, {
          tradeDate: today,
          symbol: weakest.symbol,
          side: 'sell',
          eventType: 'paper_order',
          status: 'skipped',
          reason: 'auto_swap_sell_unfillable',
          detail: {
            replaced_by: pending.symbol,
            weakness_score: Math.round(weakest.score * 10) / 10,
            fill_reason: sellFill.reason,
            quote_last: weakQuote.last,
            quote_bid: weakQuote.bid ?? null,
            quote_ask: weakQuote.ask ?? null,
            quote_low: weakQuote.low ?? null,
            quote_high: weakQuote.high ?? null,
            quote_time: weakQuote.quoteTime ?? null,
          },
          source: 'auto_swap',
        })
        continue
      }
      const sellPrice = sellFill.fillPrice
      const sellOrderIntent = buildStockVisionSellOrderIntent({
        accountId: paperAccountId(),
        tradeDate: today,
        symbol: weakest.symbol,
        limitPrice: sellPrice,
        currentPrice: weakQuote.last,
        shares: weakPos.shares,
        reason: 'auto_swap',
        strategyType: 'auto_swap',
        marketRiskLevel: marketRisk.risk_level,
        quote: {
          bestBid: weakQuote.bid ?? null,
          bestAsk: weakQuote.ask ?? null,
          source: weakQuote.source ?? null,
          quoteAgeMs: quoteAgeMs(weakQuote.quoteTime),
        },
      })
      console.log(`[Swap] Replacing ${weakest.symbol}(weakness=${weakest.score.toFixed(1)}) with ${pending.symbol}(rank=${replacementDecision.candidateRank ?? 'na'})`)
      const sellValue = sellPrice * weakPos.shares
      const sellTax = calcTax(sellValue, cfg)
      const sellComm = calcCommission(sellValue, cfg, weakPos.shares)
      const sellProceeds = sellValue - sellTax - sellComm
      const sellNote = buildSellOrderNote({
        reason: 'auto_swap',
        weakness_score: Math.round(weakest.score * 10) / 10,
        candidate_rank: replacementDecision.candidateRank ?? null,
        allocator_reason: replacementDecision.reason,
        replaced_by: pending.symbol,
        entry_date: weakPos.entry_date ?? null,
        order_intent: sellOrderIntent,
        order_legs: sellOrderIntent.orderLegs,
      }, {
        entryPrice: weakPos.entry_price ?? weakPos.avg_cost,
        exitPrice: sellPrice,
        shares: weakPos.shares,
        commission: sellComm,
        tax: sellTax,
      })

      await executeContinuousPaperBatch(env,[
        paperDomainDatabase(env).prepare(`
          INSERT INTO paper_orders (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, note, created_at)
          VALUES (?, ?, ?, 'sell', ?, ?, ?, ?, ?, 'auto_swap', ?, datetime('now'))
        `).bind(
          paperAccountId(),
          weakest.symbol,
          weakPos.name ?? weakest.symbol,
          weakPos.shares,
          sellPrice,
          sellComm,
          sellTax,
          sellProceeds,
          sellNote,
        ),
        paperDomainDatabase(env).prepare('DELETE FROM paper_positions WHERE account_id=? AND symbol=?').bind(paperAccountId(), weakest.symbol),
      ])
      const swapOrderId = await recordSellSettlement(paperDomainDatabase(env), env.KV, paperAccountId(), weakest.symbol, sellProceeds)
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: weakest.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'filled',
        reason: 'auto_swap',
        detail: {
          replaced_by: pending.symbol,
          weakness_score: Math.round(weakest.score * 10) / 10,
          candidate_rank: replacementDecision.candidateRank ?? null,
          allocator_reason: replacementDecision.reason,
          fill_reason: sellFill.reason,
          order_intent: sellOrderIntent,
          order_legs: sellOrderIntent.orderLegs,
          quote_last: weakQuote.last,
          quote_bid: weakQuote.bid ?? null,
          quote_ask: weakQuote.ask ?? null,
          quote_low: weakQuote.low ?? null,
          quote_high: weakQuote.high ?? null,
          quote_time: weakQuote.quoteTime ?? null,
        },
        orderId: swapOrderId,
        source: 'auto_swap',
      })
      acc.cash += sellProceeds

      weaknessScores.shift()
      soldSwapSymbols.add(weakest.symbol)
      dailySwaps++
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
  const positionPriceRows = await loadMarketPriceHistoryBySymbols(
    env,
    [...pendingSymbols, ...capitalPositionSymbols],
    { rowsPerSymbol: riskCfg.position.correlationWindow + 1 },
  ).then((rows) => rows
    .filter((row) => Number.isFinite(Number(row.close)))
    .map((row) => ({ symbol: row.symbol, date: row.date, close: Number(row.close) })))
    .catch((error) => {
      console.warn('[Intraday] position correlation history unavailable:', error)
      return []
    })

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

  const blockedSymbols = await loadExecutionBlockedSymbols(env, today)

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
    s12Sidecar: S12RuntimeSidecar | null,
    l5Quality: L5QuoteQuality | null,
    l5GateForLotSizingOnly = false,
  ): Promise<{
    decision: FiveSlotDecision | null
    context: Record<string, unknown>
  }> => {
    const s12Assessment = s12Sidecar?.assessment ?? null
    const s12Ready = !paperOr15Owner && isS12ExecutableLongAssessment(s12Assessment)
    const s12HardVeto = !paperOr15Owner && isS12HardVetoAssessment(s12Assessment)
    const s12Advisory = !paperOr15Owner && s12AllocatorAdvisory(s12Assessment)
    const s12VwapFast = !paperOr15Owner && s12VwapFastAcceptance(s12Assessment)
    const candidate: FiveSlotCandidate = {
      symbol: pending.symbol,
      confidence: pending.confidence,
      score_v2: pending.score_v2 ?? null,
      riskPct: pending.risk_pct,
      buySignal: true,
      s12Ready,
      s12Advisory,
      s12HardVeto,
      s12VwapFastAcceptance: s12VwapFast,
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
      minPositionValue: cfg.position.minPositionValue ?? 30_000,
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
    const decision = plan ? l4TargetExecutionDecision({
      plan, symbol: pending.symbol, holdings, nav: account.totalPortfolio, cash: account.cash,
      dailyRemaining: account.dailyRemaining, riskExposureCap: cb.targetExposurePct ?? 0,
      nameCap: effectiveMaxPositionPct, maxPositions: maxPos,
      hardVeto: s12HardVeto || (!l5GateForLotSizingOnly && l5Quality?.status !== 'pass'),
      feeRate: cfg.fees.commission, minCommission: cfg.fees.minCommission,
      continuation,
    }) : buildFiveSlotExecutionDecision({ account, marketRiskLevel: marketRisk.risk_level,
      marketContext: allocatorMarketContext, config, holdings, candidate })

    return {
      decision,
      context: {
        daily_review_checksum: plan?.execution_review?.checksum ?? null,
        l4_entry_continuation: continuation,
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
        s12_ready: s12Ready,
        s12_advisory: s12Advisory,
        s12_hard_veto: s12HardVeto,
        s12_vwap_fast_acceptance: s12VwapFast,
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
    s12Sidecar: S12RuntimeSidecar | null,
    l5Quality: L5QuoteQuality | null,
    l5GateForLotSizingOnly = false,
  ): Promise<{
    decision: FiveSlotDecision | null
    context: Record<string, unknown>
  }> => {
    return buildExecutionAllocatorEvaluation(pending, s12Sidecar, l5Quality, l5GateForLotSizingOnly)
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
      minPositionValue: cfg.position.minPositionValue ?? 30_000,
      swapThreshold: cfg.position.swapThreshold,
    },
    holdings: capitalHoldings,
    candidates: [],
  })
  console.log(
    `[Allocator] 5-slot exposure=${(capitalPlanPreview.targetExposure * 100).toFixed(0)}% ` +
    `slot=${Math.round(capitalPlanPreview.targetSlotValue)} holdings=${capitalHoldings.length}/${maxPos}`,
  )

  let stateChanged = false
  const l4HardVetoes = new Set<string>()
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
      && !reason.startsWith('swing_waiting_') && !['swing_entry_window_not_open','swing_entry_window_closed'].includes(reason)) {
      recordExecutionNote(symbol,'execution_blocked',reason,detail)
    }
    if (['position_sector_cap', 'position_correlation_cap', 'paper_order_risk_blocked'].includes(reason)) l4HardVetoes.add(symbol)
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
  const s12Mode = s12GateMode((env as any).S12_INTRADAY_GATE_MODE)
  const s12Enabled = enabledFlag((env as any).S12_INTRADAY_ASSIST_ENABLED, false)
  const s12CalibrationArtifactsPromise = s12Enabled && !paperOr15Owner
    ? listApprovedS12TwCalibrationArtifacts(databaseForDataDomain(env, 'learning')).catch(() => [])
    : Promise.resolve([])
  const s12Sidecars = new Map<string, S12RuntimeSidecar>()
  const runS12Sidecar = async (
    pending: PendingBuy,
    price: number,
    currentOhlc: IntradayOHLC | null | undefined,
  ): Promise<S12RuntimeSidecar | null> => {
    if (!s12Enabled && !paperOr15Owner) return null
    const existing = s12Sidecars.get(pending.symbol)
    if (existing) return existing
    try {
      if (paperSwingOwner) return null

      if (paperOr15Owner) {
        const minute = await loadOr15AuthoritativeMinuteBars(env, pending.symbol, today)
        or15BarSources.set(pending.symbol, minute.source)
        if (minute.error) or15BarErrors.set(pending.symbol, minute.error)
        or15Sidecars.set(pending.symbol, assessOr15VwapEntry({
          bars: minute.bars,
          tradeDate: today,
          nowMs: paperExecutionNow(),
        }))
        return null
      }
      const s12Base = await loadS12IntradayBaseBars(
        env,
        pending.symbol,
        today,
        price,
        Number(currentOhlc?.totalVolume ?? 0),
      )
      const [latestTakeoverEvent, stockRow, calibrationArtifacts] = await Promise.all([
        paperDomainDatabase(env).prepare(`
          SELECT detail_json
            FROM paper_execution_events
           WHERE account_id = ?
             AND symbol = ?
             AND trade_date = ?
             AND event_type = 's12_intraday_structure'
             AND source = 's12_intraday_structure'
           ORDER BY id DESC
           LIMIT 1
        `).bind(paperAccountId(), pending.symbol, today).first<any>(),
        databaseForDataDomain(env, 'core').prepare('SELECT market FROM stocks WHERE symbol = ? LIMIT 1').bind(pending.symbol).first<{ market?: string | null }>(),
        s12CalibrationArtifactsPromise,
      ])
      const twClock = getTwClockParts()
      const minuteOfDay = twClock.hour * 60 + twClock.minute
      const assess = (calibration: S12TwCalibrationArtifact | null) => assessS12IntradayStructureFromBaseBars({
        symbol: pending.symbol,
        baseBars: s12Base.bars,
        fallback15mBars: s12Base.fallback15mBars,
        fallback4hBars: s12Base.fallback4hBars,
        fallbackDailyBars: s12Base.fallbackDailyBars,
        fallback1hBars: s12Base.fallback1hBars,
        nowMs: paperExecutionNow(),
        policy: applyS12TwCalibrationArtifact(s12TimingPolicyFromEnv(env as any), calibration),
        barDiagnostics: {
          ...s12Base.diagnostics,
          calibration_artifact_id: calibration?.artifactId ?? null,
          calibration_scope: calibration?.scope ?? null,
        },
        h4ReferenceDate: s12Base.diagnostics.previous_daily_context_date,
        h4ReferenceClose: currentOhlc?.referencePrice ?? s12Base.diagnostics.previous_daily_raw_close,
      })
      const preliminary = assess(null)
      const calibration = resolveS12TwCalibrationArtifact(calibrationArtifacts, {
        entryCohort: preliminary.state === 'limited_takeover_ready' ? 'limited_takeover_ready' : 'reaction_ready',
        marketSegment: stockRow?.market ?? 'UNKNOWN',
        entryTimeBucket: minuteOfDay < 10 * 60 ? 'opening' : minuteOfDay >= 13 * 60 ? 'close_window' : 'mid_session',
        asOfDate: today,
      })
      const rawAssessment = calibration ? assess(calibration) : preliminary
      const assessment = applyS12TakeoverContinuity(rawAssessment, latestTakeoverEvent?.detail_json)
      const s12PrimaryOwnerEnabled =
        s12Enabled &&
        s12Mode === 'assist_entry' &&
        enabledFlag((env as any).S12_INTRADAY_PRIMARY_OWNER_ENABLED, false)
      const assistEntryOverlay = buildS12AssistEntryOverlay(
        assessment,
        s12Mode,
        optionalPositiveNumber((env as any).S12_INTRADAY_MAX_CHASE_PCT_CAP, 0.012),
      )
      const s12PrimaryOwnerBlocking =
        s12PrimaryOwnerEnabled &&
        isS12PrimaryOwnerBlockingAssessment(assessment)
      const s12GateModeForAssessment: S12IntradayGateMode = s12PrimaryOwnerEnabled
        ? (s12PrimaryOwnerBlocking ? 'require_ready' : 'block_invalidated')
        : s12Mode
      const technicalDecision = s12PreTradeTechnicalDecision(
        assessment,
        s12GateModeForAssessment,
      )
      const sidecar: S12RuntimeSidecar = {
        assessment,
        technicalDecision,
        assistEntryOverlay,
        barSource: s12Base.source,
        exitCalibration: calibration?.exit ?? null,
        calibrationArtifactId: calibration?.artifactId ?? null,
      }
      s12Sidecars.set(pending.symbol, sidecar)
      await persistS12StructureSnapshot(env, {
        tradeDate: today,
        symbol: pending.symbol,
        assessment,
        source: 's12_intraday_structure',
        side: 'buy',
        pendingRunId,
      })
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pending.symbol,
        side: 'buy',
        eventType: 's12_intraday_structure',
        status: assessment.state,
        reason: assessment.reason,
        detail: {
          ...assessment,
          gate_mode: s12Mode,
          assist_only: s12Mode === 'observe',
          assist_entry_applied: assistEntryOverlay != null,
          assist_entry_overlay: assistEntryOverlay,
          primary_owner_blocking: s12PrimaryOwnerBlocking,
          effective_gate_mode: s12GateModeForAssessment,
          bar_source: s12Base.source,
          bar_diagnostics: s12Base.diagnostics,
          calibration_artifact_id: calibration?.artifactId ?? null,
          calibration_scope: calibration?.scope ?? null,
          sidecar_stage: 'pre_allocator',
          always_run: true,
        },
        pendingRunId,
        source: 's12_intraday_structure',
      })
      recordExecutionNote(
        pending.symbol,
        'checked_waiting',
        assessment.reason,
        `${assessment.detail};bar_source=${s12Base.source};sidecar=pre_allocator`,
      )
      if (assessment.maturity?.stale) {
        recordExecutionNote(
          pending.symbol,
          'checked_waiting',
          's12_structure_stale',
          `${assessment.detail};primary_owner=${s12PrimaryOwnerEnabled ? 'true' : 'false'}`,
        )
      } else if (s12PrimaryOwnerEnabled && !assessment.ready && !assessment.invalidated) {
        recordExecutionNote(
          pending.symbol,
          'checked_waiting',
          's12_structure_primary_waiting',
          `${assessment.detail};primary_owner=true;entry_model_v2_allowed=false;blocked=entry_model_v2,intraday_technical_veto`,
        )
      }
      if (technicalDecision) {
        recordExecutionNote(
          pending.symbol,
          technicalDecision.action === 'skip' ? 'pending' : 'checked_waiting',
          technicalDecision.reason,
          technicalDecision.detail,
        )
      }
      if (assistEntryOverlay) {
        recordExecutionNote(
          pending.symbol,
          'checked_waiting',
          's12_assist_entry_ready',
          assistEntryOverlay.detail,
        )
      }
      return sidecar
    } catch (error) {
      const reason = paperOr15Owner ? 'or15_market_data_unavailable' : 's12_data_unavailable'
      const detail = error instanceof Error ? error.message : String(error)
      recordExecutionNote(pending.symbol, 'checked_waiting', reason, detail)
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pending.symbol,
        side: 'buy',
        eventType: paperOr15Owner ? 'intraday_technical_decision' : 's12_intraday_structure',
        status: 'error',
        reason,
        detail: { error: detail, sidecar_stage: 'pre_allocator', always_run: true, paper_owner: paperOr15Owner ? 'or15_vwap_v1' : 's12_intraday_structure_v1' },
        pendingRunId,
        source: paperOr15Owner ? 'or15_vwap_entry_v1' : 's12_intraday_structure',
      })
      return null
    }
  }
  for (const pending of [...pendingBuys]) {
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
        minPositionValue: cfg.position.minPositionValue ?? 30_000,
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

    if (blockedSymbols.has(pending.symbol)) {
      console.warn(`[Intraday] ${pending.symbol} restricted execution gate`)
      recordExecutionEvent(pending.symbol, 'skipped', 'restricted_execution_gate', 'delisting_or_execution_block')
      stateChanged = true
      continue
    }

    let currentOhlc = ohlcMap.get(pending.symbol)
    const s12Sidecar = await runS12Sidecar(pending, price, currentOhlc)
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
    const s12Assessment: S12IntradayAssessment | null = s12Sidecar?.assessment ?? null
    const s12PrimaryOwnerEnabled =
      !paperOr15Owner &&
      s12Enabled &&
      s12Mode === 'assist_entry' &&
      enabledFlag((env as any).S12_INTRADAY_PRIMARY_OWNER_ENABLED, false)
    const s12UnifiedDecision = resolveS12UnifiedDecision(s12Assessment)
    if (s12PrimaryOwnerEnabled && s12UnifiedDecision.action !== 'READY') {
      const reason = `s12_unified_${s12UnifiedDecision.action.toLowerCase()}`
      if (['NO_BUY', 'INVALIDATED'].includes(s12UnifiedDecision.action)) {
        recordExecutionEvent(pending.symbol, 'skipped', reason, s12UnifiedDecision.detail)
        stateChanged = true
      } else {
        recordActiveExecutionStatus(pending.symbol, 'checked_waiting', reason, s12UnifiedDecision.detail)
      }
      continue
    }
    // S12 is the slow structure gate; fetch executable depth only after it is ready.
    const finLabL5MarketDataSnapshot = paperSwingOwner
      ? {quotes:new Map<string,FinLabL5Quote>(),status:'direct_authoritative_book',blockedReasons:[],envMissing:[],liveSubmitEnabled:false,canSubmitRealOrder:false}
      : await fetchFinLabL5MarketDataSnapshot(env as any, [pending.symbol])
    let finLabL5Quote = finLabL5MarketDataSnapshot.quotes.get(pending.symbol) ?? null
    if (paperSwingOwner || !finLabL5Quote) {
      const book=(await batchGetExecutionOrderbooks([pending.symbol],{
        SHIOAJI_PROXY_URL:env.SHIOAJI_PROXY_URL,PROXY_SERVICE_TOKEN:env.PROXY_SERVICE_TOKEN,marketDataLotType:'board_lot',
      })).get(pending.symbol)
      finLabL5Quote=validatedBookL5(pending.symbol,book,optionalPositiveNumber((env as any).EXECUTION_BOOK_MAX_AGE_MS,1500))
      if(book && finLabL5Quote)currentOhlc={...currentOhlc,...book}
    }
    const l5Thresholds={
        maxQuoteAgeMs: optionalPositiveNumber(env.FINLAB_L5_MAX_QUOTE_AGE_MS, Math.min(cfg.position.maxQuoteAgeMs ?? 60_000, 3000)),
        maxOddLotQuoteAgeMs: optionalPositiveNumber(env.FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS, 10_000),
        maxSpreadPct: optionalPositiveNumber(env.FINLAB_L5_MAX_SPREAD_PCT, 0.006),
        minDepthLevels: Math.max(1, Math.floor(optionalPositiveNumber(env.FINLAB_L5_MIN_DEPTH_LEVELS, 5))),
        minTopAskVolume: optionalPositiveNumber(env.FINLAB_L5_MIN_TOP_ASK_VOLUME, 1),
        minOrderBookImbalance: Number.isFinite(Number(env.FINLAB_L5_MIN_ORDER_BOOK_IMBALANCE))
          ? Number(env.FINLAB_L5_MIN_ORDER_BOOK_IMBALANCE)
          : -0.7
    }
    let finLabL5Quality = quoteQualityFromL5(finLabL5Quote,l5Thresholds)
    const l4PlanId = planIdFromWatchPoints(pending.watch_points)
    const fetchOddLotL5 = async () => {
      const odd = (await batchGetExecutionOrderbooks([pending.symbol], {
        SHIOAJI_PROXY_URL: env.SHIOAJI_PROXY_URL, PROXY_SERVICE_TOKEN: env.PROXY_SERVICE_TOKEN,
        marketDataLotType: 'odd_lot',
      })).get(pending.symbol)
      const oddL5 = odd?.lotType === 'odd_lot' ? validatedBookL5(pending.symbol,odd,optionalPositiveNumber((env as any).EXECUTION_BOOK_MAX_AGE_MS,1500)) : null
      return { odd, oddL5, quality: quoteQualityFromL5(oddL5, l5Thresholds) }
    }
    const fetchBoardLotL5 = async () => {
      const book = (await batchGetExecutionOrderbooks([pending.symbol], {
        SHIOAJI_PROXY_URL: env.SHIOAJI_PROXY_URL, PROXY_SERVICE_TOKEN: env.PROXY_SERVICE_TOKEN,
        marketDataLotType: 'board_lot',
      })).get(pending.symbol)
      const l5 = (book?.lotType ?? 'board_lot') === 'board_lot' && book
        ? validatedBookL5(pending.symbol,book,optionalPositiveNumber((env as any).EXECUTION_BOOK_MAX_AGE_MS,1500)) : null
      return { book, l5, quality: quoteQualityFromL5(l5, l5Thresholds) }
    }
    let oddLotBookChecked = false
    let sizingReason: string | null = null
    let sizingBudgetCap: number | null = null
    if (l4PlanId && finLabL5Quality?.status !== 'pass') {
      // Size the L4 target without the board-lot L5 veto; this decision cannot execute.
      const sizing = await buildExecutionAllocatorPlan(pending, s12Sidecar, finLabL5Quality, true)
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
    const allocatorPlan = await buildExecutionAllocatorPlan(pending, s12Sidecar, finLabL5Quality)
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
    const s12TechnicalDecision = s12Sidecar?.technicalDecision ?? null
    const s12AssistEntryOverlay = s12Sidecar?.assistEntryOverlay ?? null
    const s12UnifiedTechnicalDecision = s12PrimaryOwnerEnabled
      ? s12UnifiedDecision.action === 'READY'
        ? (s12TechnicalDecision ?? {
          action: 'pass' as const,
          reason: s12UnifiedDecision.reason,
          detail: `${s12UnifiedDecision.detail};unified_owner=true`,
        })
        : {
          action: ['NO_BUY', 'INVALIDATED'].includes(s12UnifiedDecision.action) ? 'skip' as const : 'defer' as const,
          reason: `s12_unified_${s12UnifiedDecision.action.toLowerCase()}`,
          detail: `${s12UnifiedDecision.detail};unified_owner=true;blocked=entry_model_v2,intraday_technical_veto`,
        }
      : null
    const s12ExecutableOwnerActive =
      s12PrimaryOwnerEnabled &&
      isS12ExecutableLongAssessment(s12Assessment)
    const s12PrimaryStructureOwnerActive = s12PrimaryOwnerEnabled
    if (paperOr15Owner) {
      executionEntryPrice = Math.max(price, finLabL5Quote?.bestAsk ?? price)
      // Entry, stop and targets are assigned together by the signal-time plan below.
      executionStopLoss = null
      effectivePreTradePlan = null
      entryModelV2 = null
    } else if (s12AssistEntryOverlay) {
      executionEntryPrice = s12AssistEntryOverlay.entryPrice
      executionStopLoss = s12AssistEntryOverlay.stopLoss ?? executionStopLoss
      effectivePreTradePlan = buildS12AssistTradePlan(s12AssistEntryOverlay, effectiveOhlcvTradePlan)
      entryModelV2 = null
    } else if (s12ExecutableOwnerActive && s12Assessment) {
      entryModelV2 = null
      recordExecutionNote(
        pending.symbol,
        'checked_waiting',
        's12_primary_structure_owner_ready',
        `${s12Assessment.detail};replaced=entry_model_v2,intraday_technical_veto`,
      )
    } else if (s12PrimaryOwnerEnabled && s12Assessment) {
      entryModelV2 = null
      recordExecutionNote(
        pending.symbol,
        'checked_waiting',
        `s12_unified_${s12UnifiedDecision.action.toLowerCase()}`,
        `${s12Assessment.detail};primary_owner=true;entry_model_v2_allowed=false;unified_action=${s12UnifiedDecision.action}`,
      )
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
    const swingAuthorization = paperSwingOwner ? swingExecutionAuthorization(swingAssessment) : null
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
    const effectiveTechnicalDecision = paperOr15Owner ? or15TechnicalDecision : s12PrimaryStructureOwnerActive
      ? s12UnifiedTechnicalDecision
      : s12TechnicalDecision ?? intradayTechnicalDecision
    const effectivePreTradeMomentum = paperOr15Owner ? null : s12AssistEntryOverlay
      ? s12PrimaryMomentumContext(baseMomentum)
      : baseMomentum
    if (s12AssistEntryOverlay && baseMomentum.error && effectivePreTradeMomentum.error == null) {
      recordExecutionNote(
        pending.symbol,
        'checked_waiting',
        's12_primary_cleared_momentum_directional_gate',
        `cleared=${baseMomentum.error};kept_volume_ratio=${baseMomentum.volumeRatio ?? 'na'}`,
      )
    }
    const closeWindowTechnicalPass = !technicalGuardEnabled ||
      (s12PrimaryStructureOwnerActive ? effectiveTechnicalDecision?.action === 'pass' : intradayTechnicalDecision?.action === 'pass')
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
      paperOr15Owner ? 0 : s12AssistEntryOverlay?.maxEntryChasePct != null
        ? Math.max(adaptivePolicy.policy.maxEntryChasePct, s12AssistEntryOverlay.maxEntryChasePct)
        : adaptivePolicy.policy.maxEntryChasePct
    const effectiveStrongBreakoutMaxEntryChasePct =
      paperOr15Owner ? 0 : s12AssistEntryOverlay?.maxEntryChasePct != null
        ? Math.max(adaptivePolicy.policy.strongBreakoutMaxEntryChasePct, s12AssistEntryOverlay.maxEntryChasePct)
        : adaptivePolicy.policy.strongBreakoutMaxEntryChasePct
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
      originalEntry: paperOr15Owner ? executionEntryPrice : s12AssistEntryOverlay?.entryPrice ?? effectiveOhlcvTradePlan?.entryPrice ?? (pending as any).original_entry ?? pending.ml_entry_price,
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
    const executionBook = (await batchGetExecutionOrderbooks([pending.symbol], {
      SHIOAJI_PROXY_URL: env.SHIOAJI_PROXY_URL,
      PROXY_SERVICE_TOKEN: env.PROXY_SERVICE_TOKEN,
      marketDataLotType: currentOhlc.lotType ?? 'board_lot',
    })).get(pending.symbol)
    if (!executionBook || executionBook.source !== 'shioaji') {
      recordActiveExecutionStatus(pending.symbol, 'quote_unavailable', 'execution_book_unavailable')
      continue
    }
    currentOhlc = { ...currentOhlc, ...executionBook }
    let authoritativeSnapshot = resolveAuthoritativeBuyExecutionSnapshot({
      limitPrice,
      lotType: currentOhlc.lotType ?? 'board_lot',
      maxAgeMs: optionalPositiveNumber((env as any).EXECUTION_BOOK_MAX_AGE_MS, 1500),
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

    if (!cfg.l4Distribution && await hasFilledBuyToday(env, pending.symbol, today)) {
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
    })
    if (correlationRisk.status === 'blocked') {
      const detail = JSON.stringify(correlationRisk)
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
    const stopPct = paperSwingOwner ? .08 : Math.max(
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

    if (s12AssistEntryOverlay?.sizeMultiplier != null) {
      budget *= s12AssistEntryOverlay.sizeMultiplier
      recordExecutionNote(pending.symbol, 's12_limited_takeover_sizing',
        `multiplier=${s12AssistEntryOverlay.sizeMultiplier};budget=${Math.round(budget)}`)
    }
    if (paperOr15Owner && !paperSwingOwner) {
      const structuralRiskBudget = totalPortfolio * Math.max(0, pending.risk_pct * mediumRiskDampen) / stopPct
      budget = Math.min(budget, structuralRiskBudget)
    }
    const minPosVal = cfg.position.minPositionValue ?? 30_000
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
    // G5 checks an order's value at its limit price. A continuation's budget is what the original has left,
    // so size it at the limit price; a fill-price size can exceed that budget and be blocked as a hard risk.
    // Its fees must also fit cash and the daily buy limit, or the final cost check skips it on every tick.
    const continuationLot = entryContinuation ? entryContinuationLot(budget, limitPrice, entryContinuation.remainingShares,
      Math.min(acc.cash, dailyRemaining), (value, n) => calcCommission(value, cfg, n)) : null
    let { shares, isOddLot } = continuationLot ?? entrySizingLot(budget, fillPrice, null)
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
      refClose: prevCloseMap.get(pending.symbol) ?? null,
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
      // AUD-5: the lot type is decided once, here, from the sized budget at the order (fill) price.
      // When the book checked earlier is the other lot, fetch the matching book once and size under
      // the locked lot type; the decision price and the order price are then the same book's.
      const relock = await relockEntryLot({
        lotType, previousLotType: authoritativeSnapshot.lotType, currentOhlc, price, limitPrice,
        authorizedShares: shares, budget, slippageTicks: cfg.position.fillSlippageTicks ?? 1,
        maxAgeMs: optionalPositiveNumber((env as any).EXECUTION_BOOK_MAX_AGE_MS, 1500),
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
    if (txValue < minPosVal && !authorizedL4Partial && !l4TargetContinuation) {
      console.log('[Intraday] txValue below minimum', pending.symbol, txValue, minPosVal)
      continue
    }
    const commission = calcCommission(txValue, cfg, shares)
    const totalCost = txValue + commission
    if (totalCost > acc.cash || dailyBuyTotal + totalCost > DAILY_BUY_LIMIT) continue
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
    } : resolveS12AssistedExitInputs({
      fillPrice,
      s12Assessment,
      s12AssistApplied: s12AssistEntryOverlay != null,
      atrInitialStop: initialStop,
      atrTp1: tp1Price,
      atrTp2: tp2Price,
    })
    const twPriceBand = currentOhlc?.referencePrice
      ? resolveTwEquityPriceBand(currentOhlc.referencePrice)
      : null
    const effectiveInitialStop = paperSwingOwner ? fillPrice*swingExitRules(cfg).hardStopMultiplier : or15PricePlan?.stop ?? normalizeTwEquityStopPrice(effectiveExitInputs.initialStop, twPriceBand)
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
      chaseCeiling: swingMaxBuyPrice ?? or15PricePlan?.maxBuyPrice ?? s12AssistEntryOverlay?.chaseCeiling ?? null,
      s12Assessment: paperOr15Owner ? null : s12Assessment,
      s12AssistApplied: s12AssistEntryOverlay != null,
      or15Entry: paperOr15Owner && or15Assessment?.action === 'pass' &&
        or15Assessment.signalMs != null && or15Assessment.orHigh != null &&
        or15Assessment.orLow != null && or15Assessment.vwap != null
        ? { signalMs: or15Assessment.signalMs, orHigh: or15Assessment.orHigh,
            orLow: or15Assessment.orLow, vwap: or15Assessment.vwap }
        : null,
      s12ExitPrimary: s12PrimaryOwnerEnabled && effectiveExitInputs.source === 'tw_equity_exit_fusion_v2',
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
    const entryFusionTargets = resolveTwEquityExitFusionV2(
      canonicalTradeLifecycle,
      {},
      s12Sidecar?.exitCalibration ?? null,
    )
    effectiveTp1Price = entryFusionTargets.runnerTp1 ?? effectiveTp1Price
    effectiveTp2Price = entryFusionTargets.runnerTp2 ?? effectiveTp2Price
    const legacyLifecycleJson = migrateCanonicalLifecycleExitFusionV2(
      canonicalTradeLifecycle,
      entryFusionTargets,
    ) ?? serializeCanonicalTradeLifecycle(canonicalTradeLifecycle)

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
    const canonicalTradeLifecycleJson=paperSwingOwner ? writeSwingState(legacyLifecycleJson,{policy:SWING_POLICY_VERSION,
      entryDate:today,entryPrice:fillPrice,entryOrLow:swingAuthorization!.orLow},swingExitRules(cfg)) : legacyLifecycleJson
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
        symbol:pending.symbol,requestedShares:l4EntryTargetShares({orderShares:requestedShares,grossBudget:budget,maxPrice:limitPrice,
          riskCapShares:g14ParticipationCapShares(avgVolume20dMap.get(pending.symbol), riskCfg.order.maxVolumeParticipation)}),
        maxPrice:limitPrice,grossBudget:budget,
        expiresAtMs:swingAuthorization?.submitUntilMs ?? Math.min(paperExecutionNow()+60000,Date.parse(`${today}T13:20:00+08:00`))}) : null
    // The first fill fixes the continuation deadline from KV once; continuations carry it unchanged.
    const entryContinuationUntilMs=entryAuthorization ? entryContinuation?.continuationUntilMs
      ?? l4ContinuationUntilMs(entryAuthorization,l4EntryContinuationDeadlineMs(today,cfg.position.l4EntryContinuationDeadline)) : null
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
      await executeContinuousPaperBatch(env,[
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
            debate: pending.debate_verdict,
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
            s12_exit_plan: s12Assessment?.exitPlan ?? null,
            s12_quality: s12Assessment?.quality ?? null,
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
    } catch (error) {
      await completePaperBuyIntent(
        env,
        intent.intentKey,
        'failed',
        null,
        error instanceof Error ? error.message : String(error),
      )
      throw error
    }

    const autoOrderId = await paperDomainDatabase(env).prepare(
      "SELECT id FROM paper_orders WHERE account_id=? AND symbol=? AND side='buy' ORDER BY id DESC LIMIT 1",
    ).bind(paperAccountId(), pending.symbol).first<{ id: number }>()
    if (!targetPlanId) {
      await completePaperBuyIntent(env, intent.intentKey, isPartialFill ? 'partial' : 'filled', autoOrderId?.id ?? null)
      await paperDomainDatabase(env).prepare(
        "INSERT INTO paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date) VALUES (?, ?, ?, 'buy', ?, ?, ?)",
      ).bind(paperAccountId(), autoOrderId?.id ?? 0, pending.symbol, totalCost, today, settleDate).run()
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
               debate_verdict, debate_summary, market_risk, sector, entry_price)
            VALUES (?, ?, 'BUY', ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(date, symbol, action) DO UPDATE SET
              score_components=excluded.score_components,
              ml_signal=excluded.ml_signal,
              ml_confidence=excluded.ml_confidence,
              debate_verdict=excluded.debate_verdict,
              debate_summary=excluded.debate_summary,
              market_risk=excluded.market_risk,
              sector=excluded.sector,
              entry_price=excluded.entry_price
          `).bind(
            today,
            pending.symbol,
            decisionScoreComponents,
            pending.signal,
            pending.confidence,
            pending.debate_verdict ?? null,
            null,
            marketRisk?.risk_level ?? null,
            recSector,
            fillPrice,
          ).run()
        }
      }
    } catch (e) {
      console.warn('[L2] Decision log failed:', e)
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
    const groups = new Map<string, string[]>()
    for (const item of pendingBuys) {
      const planId = planIdFromWatchPoints(item.watch_points)
      if (planId && l4HardVetoes.has(item.symbol)) groups.set(planId, [...(groups.get(planId) ?? []), item.symbol])
    }
    for (const [planId, symbols] of groups) await requestL4Replan(env, planId, symbols, 'execution_hard_risk_veto')
  }
  return holdingPoll
}

type RelockL5 = ReturnType<typeof validatedBookL5>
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
  maxAgeMs: number; maxDisagreementTicks: number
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

export async function runIntradayCheck(env: Bindings): Promise<IntradayStopLossPollResult> {
  if (!isTwIntradayTradingMinute()) {
    return { status: 'healthy_empty', positions: 0, quoted: 0, missing_symbols: [] }
  }
  const today = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const runId = `intraday-check:${today}:${paperExecutionUUID()}`
  const paperSwingOwner = env.PAPER_INTRADAY_ENTRY_OWNER === SWING_POLICY_VERSION
  const paperOr15Owner = paperSwingOwner || String(env.PAPER_INTRADAY_ENTRY_OWNER ?? '').trim() === 'or15_vwap_v1'
  const opsDb = databaseForDataDomain(env, 'ops')
  const acquired = await acquireIntradayExecutionLease(opsDb, runId, today)
  if (!acquired) {
    console.log('[Intraday] atomic D1 lease busy; overlapping trigger suppressed')
    return { status: 'partial', positions: 0, quoted: 0, missing_symbols: [] }
  }
  try {
    return await runIntradayCheckUnlocked(env, runId)
  } finally {
    await releaseIntradayExecutionLease(opsDb, runId).catch((error) => {
      console.warn('[Intraday] D1 lease release failed:',
        error instanceof Error ? error.message : String(error))
    })
  }
}
