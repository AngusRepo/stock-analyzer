import { rotationDecision } from './paperRotationAudit'
import { isSwingDailyEvidenceError, swingExitEvaluator } from './paperSwingRuntime'
import { swingExitRules } from './paperSwingPolicy'
import { readSwingState, writeSwingState } from './paperSwingLifecycle'
import { readL4ExecutionPlan as readL4PortfolioPlan } from './paperDailyPlanRuntime'
import { resolvePositionExit, preparePositionTakeProfit, recordPositionTakeProfitFill } from './positionExitArbiter'
import {
  executePaperSellBatch,
  PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR,
  PaperSellAbortError,
} from './paperSellTransaction'
import { isPaperContinuousSession } from './paperContinuousExecution'
import {
  DEFAULT_LOCK_TIMEOUT_MS,
  DEFAULT_SELL_LOCK_MAX_RETRIES,
  DEFAULT_SELL_PASS1_LOCK_TIMEOUT_MS,
  isPgRetryableLockError,
  paperAccountHeadLock,
  withDomainTransaction,
} from './pgDomainTransaction'
import { assertL4PlanCurrentPolicy, l4TargetExitShares, type L4PortfolioPlan } from './l4PortfolioPlan'
import { paperAccountId, paperExecutionNow, paperExecutionDate } from './paperExecutionScope'
import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'
import { formatTradeNotification, sendDiscordNotification } from './notify'
import { sendDailyDedupedDiscordAlert } from './riskAudit'

export class ExitPreconditionUnreadableError extends Error {
  readonly code: 'holdings_unreadable' | 'prices_unreadable' | 'sell_order_state_unreadable'

  constructor(
    code: 'holdings_unreadable' | 'prices_unreadable' | 'sell_order_state_unreadable',
    cause?: unknown,
  ) {
    const detail = cause instanceof Error ? cause.message : String(cause ?? '')
    super(`exit_precondition_unreadable:${code}${detail ? `:${detail}` : ''}`)
    this.name = 'ExitPreconditionUnreadableError'
    this.code = code
  }
}
import { checkExitConditions, type ExitDecision } from './paperExitPolicy'
import { batchGetExecutionOrderbooks, batchGetIntradayOHLC, orderbookDiagnosticFields, type IntradayOHLC } from './paperIntradayData'
import {
  getPrevTradingDay,
  isDayTradeAllowed,
} from './paperMarketData'
import { batchGetAtrByDomain } from './paperMarketDomainData'
import { loadPreviousMarketCloseBySymbols } from './stockIdentityMarketBridge'
import { databaseForDataDomain } from './dataDomainRegistry'
import { calcCommission, calcTax, resolveFillSlippageTicks, resolveMarketSellFill } from './paperTradeMath'
import { buildSellOrderNote, calcRealizedPnlSnapshot } from './paperOrderAccounting'
import { putIntradayPrice } from './paperIntradayPriceCache'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { buildStockVisionSellOrderIntent } from './stockvisionOrderIntent'
import { resolveTwEquityPriceBand, resolveTwLotFirstMatchGate } from './twEquityMarketContract'
import { buildTwOrderLegs, stepDownTwPriceTicks } from './twMarketRules'
import { resolveAuthoritativeSellExecutionSnapshot, type AuthoritativeExecutionSnapshot, type AuthoritativeSourceMaxAgeMs } from './authoritativeExecutionSnapshot'
import { runLiveExecutionShadow } from './liveExecutionShadow'
import { matchPaperOrderAgainstAuthoritativeDepth } from './paperOrderBookMatcher'
import { resolveTwEquitySessionPhase } from './twEquityMarketContract'
import { checkCircuitBreakersForDomains } from './pendingBuyOrchestrator'
import type { CircuitBreakerState, LegacyLayerDeps, ValuationSubstituteEvidence } from './riskTypes'
import { getRiskConfig } from './riskConfig'
import { checkP9IntradayDrawdown, mergeIntradayPortfolioRisk, readP9IntradayHalt } from './intradayPortfolioRisk'
import { buildPortfolioDeRiskPlan, type PortfolioDeRiskOrderingMode, type PortfolioDeRiskPlan } from './portfolioDeRisk'
import { exitCategory } from './paperExitAttribution'
import { checkL4RotationGate, loadIntradayRotationForbiddenBuys, summarizeRotationGateBookTelemetry } from './l4RotationGate'
import { fiveSlotHoldingWeaknessScore } from './fiveSlotCapitalAllocator'
import { computePaperTotalValue, getUnsettledSettlementSummary } from './paperAccountValue'
import { corporateAccountRiskBounds } from './paperCorporateActions'
import { loadCanonicalIntradayMinuteBars } from './s12RuntimeBars'
import {
  EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT,
  executionQuoteMaxAgeMs,
  getCurrentRegime as getCurrentSltpRegime,
  getTradingConfig,
  resolveDeRiskOpeningGraceMinutes,
  resolveSltpForRegime,
  type ExecutionQuoteMaxAgeMs,
  type ResolvedExecutionQuoteMaxAgeMs,
  type TradingConfig,
} from './tradingConfig'
import { assessOr15VwapHolding } from './or15VwapHolding'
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

function finiteNumber(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function positiveNumber(value: unknown): number | null {
  const n = finiteNumber(value)
  return n != null && n > 0 ? n : null
}

function parseJsonObject(value: unknown): Record<string, any> | null {
  if (!value) return null
  if (typeof value === 'object' && !Array.isArray(value)) return value as Record<string, any>
  if (typeof value !== 'string') return null
  try {
    const parsed = JSON.parse(value)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as Record<string, any>
      : null
  } catch {
    return null
  }
}

function resolveEffectivePositionStop(pos: Record<string, any>, minimumStop?: number | null): number | null {
  const candidates = [
    positiveNumber(pos.trailing_stop),
    positiveNumber(minimumStop),
  ].filter((value): value is number => value != null)
  return candidates.length > 0 ? Math.max(...candidates) : null
}

export function updateLifecycleTrailingStop(
  raw: unknown,
  cfg: Parameters<typeof swingExitRules>[0],
): string | null {
  const swing = readSwingState(raw)
  if (swing) {
    // The swing stop follows its rules owner; a malformed R33 config leaves the lifecycle as stored.
    let rules
    try { rules = swingExitRules(cfg) } catch { return typeof raw === 'string' ? raw : JSON.stringify(raw) }
    return writeSwingState(raw, swing, rules)
  }
  return typeof raw === 'string' ? raw : null
}

function parseTimeMs(value: unknown): number | null {
  if (!value) return null
  const parsed = new Date(String(value).includes('T') ? String(value) : String(value).replace(' ', 'T')).getTime()
  return Number.isFinite(parsed) ? parsed : null
}

function buildPaperSellOrderIntent(params: {
  tradeDate: string
  symbol: string
  shares: number
  // The protective sell limit actually used for matching (never back-derived from the fill).
  limitPrice: number
  quote: IntradayOHLC
  reason: string
  strategyType: string
}) {
  return buildStockVisionSellOrderIntent({
    accountId: paperAccountId(),
    tradeDate: params.tradeDate,
    symbol: params.symbol,
    limitPrice: params.limitPrice,
    currentPrice: params.quote.last,
    shares: params.shares,
    reason: params.reason,
    strategyType: params.strategyType,
    quote: {
      bestBid: params.quote.bid ?? null,
      bestAsk: params.quote.ask ?? null,
      source: params.quote.source ?? null,
      quoteAgeMs: null,
    },
  })
}

async function persistExitPositionUpdate(
  env: Pick<Bindings, 'DB'>,
  tradeDate: string,
  pos: any,
  decision: ExitDecision,
  source: string,
  cfg: Parameters<typeof swingExitRules>[0],
): Promise<void> {
  const nextTrailingStop = decision.newTrailingStop ?? pos.trailing_stop
  const nextHighest = decision.newHighest ?? pos.highest_since_entry
  const nextTp2 = decision.newTp2Price ?? pos.tp2_price
  const nextLifecycleJson = decision.tradeLifecycleJson ?? updateLifecycleTrailingStop(pos.trade_lifecycle_json, cfg)
  const changed =
    nextTrailingStop !== pos.trailing_stop ||
    nextHighest !== pos.highest_since_entry ||
    nextTp2 !== pos.tp2_price ||
    (nextLifecycleJson != null && nextLifecycleJson !== pos.trade_lifecycle_json)

  if (!changed) return

  await withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(paperAccountId())],
    async () => {
      await paperDomainDatabase(env).prepare(`
    UPDATE paper_positions
    SET trailing_stop=?, highest_since_entry=?, tp2_price=?,
        trade_lifecycle_json=COALESCE(?, trade_lifecycle_json),
        updated_at=datetime('now')
    WHERE account_id=? AND symbol=?
  `).bind(
        nextTrailingStop,
        nextHighest,
        nextTp2,
        nextLifecycleJson,
        paperAccountId(),
        pos.symbol,
      ).run()
    },
  )

  await recordPaperExecutionEvent(env, {
    tradeDate,
    symbol: pos.symbol,
    side: null,
    eventType: 'paper_position_update',
    status: 'updated',
    reason: decision.reason,
    detail: {
      previous_trailing_stop: pos.trailing_stop ?? null,
      new_trailing_stop: nextTrailingStop ?? null,
      previous_highest_since_entry: pos.highest_since_entry ?? null,
      new_highest_since_entry: nextHighest ?? null,
      previous_tp2_price: pos.tp2_price ?? null,
      new_tp2_price: nextTp2 ?? null,
    },
    source,
  })
}

function resolveExitSellFill(
  quote: IntradayOHLC,
  slippageTicks: number,
): { fillable: boolean; price?: number; reason: string; detail: Record<string, unknown> } {
  const fill = resolveMarketSellFill({
    currentPrice: quote.last,
    bestBid: quote.bid,
    bestAsk: quote.ask,
    intradayLow: quote.low,
    intradayHigh: quote.high,
    slippageTicks,
    requireBestBid: true,
  })
  return {
    fillable: fill.fillable,
    price: fill.fillPrice,
    reason: fill.reason,
    detail: {
      fill_reason: fill.reason,
      slippage_ticks: slippageTicks,
      quote_last: quote.last,
      quote_bid: quote.bid ?? null,
      quote_ask: quote.ask ?? null,
      quote_low: quote.low ?? null,
      quote_high: quote.high ?? null,
      quote_bid_volume: quote.bidVolume ?? null,
      quote_ask_volume: quote.askVolume ?? null,
      quote_total_volume: quote.totalVolume ?? null,
      quote_time: quote.quoteTime ?? null,
      quote_source: quote.source ?? null,
    },
  }
}

/**
 * #710 T1 / PAPER-EXEC-FILL-GAP E3: exit never waits on an invalid trading:config.position.executionQuoteMaxAgeMs;
 * fall back to the full EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT bundle (book / l5Board / l5OddLot / signal together).
 */
export function resolveExitExecutionQuoteMaxAgeMs(cfg: Pick<TradingConfig, 'position'>): ResolvedExecutionQuoteMaxAgeMs {
  try {
    return executionQuoteMaxAgeMs(cfg)
  } catch (error) {
    console.warn('[Exit] execution quote max age invalid; using default', error instanceof Error ? error.message : String(error))
    return { ...EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT }
  }
}

function buildSellShadowSnapshots(
  shares: number,
  books: { boardLot?: IntradayOHLC | null; oddLot?: IntradayOHLC | null },
  legLimitPrices: Partial<Record<'board_lot' | 'odd_lot', number>>,
  maxAgeMs: number,
  sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs,
): Partial<Record<'board_lot' | 'odd_lot', AuthoritativeExecutionSnapshot>> {
  const snapshots: Partial<Record<'board_lot' | 'odd_lot', AuthoritativeExecutionSnapshot>> = {}
  for (const leg of buildTwOrderLegs(shares)) {
    const quote = leg.lotType === 'odd_lot' ? books.oddLot : books.boardLot
    snapshots[leg.lotType] = resolveAuthoritativeSellExecutionSnapshot({
      limitPrice: legLimitPrices[leg.lotType] ?? 0,
      lotType: leg.lotType,
      maxAgeMs,
      sourceMaxAgeMs,
      observations: quote
        ? [{
            source: 'shioaji_hub',
            lotType: quote.lotType ?? leg.lotType,
            bid: quote.bid ?? null,
            ask: quote.ask ?? null,
            bidVolume: quote.bidVolume ?? null,
            askVolume: quote.askVolume ?? null,
            bidPrices: quote.bidPrices ?? [],
            askPrices: quote.askPrices ?? [],
            bidVolumes: quote.bidVolumes ?? [],
            askVolumes: quote.askVolumes ?? [],
            volumeUnit: quote.volumeUnit,
            sourceTime: quote.quoteTime ?? null,
            receivedAt: quote.confirmationTime ?? null,
            ageMs: quote.confirmationTime ? Math.max(0, paperExecutionNow() - (parseTimeMs(quote.confirmationTime) ?? paperExecutionNow())) : quote.quoteAgeMs ?? null,
            sessionEpoch: quote.sessionEpoch ?? null,
            confirmationMode: quote.confirmationMode ?? null,
            streamHeartbeatAgeMs: quote.streamHeartbeatAgeMs ?? null,
            oddLotConnectionAlive: quote.oddLotConnectionAlive ?? null,
            boardTradePrice: quote.boardTradePrice ?? null,
            boardTradeSourceTime: quote.boardTradeSourceTime ?? null,
            timingReceipt: quote.timingReceipt,
          }]
        : [],
    })
  }
  return snapshots
}

export function resolvePositionExitSellFill(
  shares: number,
  books: { boardLot?: IntradayOHLC | null; oddLot?: IntradayOHLC | null },
  // slippageTicks and sourceMaxAgeMs are required: callers pass trading:config values (or exit fail-open defaults).
  // limitDown (when the band is known) floors the protective limit: no sell below the down-limit price.
  options: { slippageTicks: number; sourceMaxAgeMs: AuthoritativeSourceMaxAgeMs; limitDown?: number | null; maxAgeMs?: number; nowMs?: number },
): {
  fillable: boolean
  price?: number
  filledShares?: number
  complete?: boolean
  // Lowest protective limit among the filled legs; per-leg limits are in legLimitPrices.
  limitPrice?: number
  legLimitPrices: Partial<Record<'board_lot' | 'odd_lot', number>>
  reason: string
  detail: Record<string, unknown>
} {
  const legs = buildTwOrderLegs(shares)
  if (legs.length === 0) return { fillable: false, legLimitPrices: {}, reason: 'invalid_exit_shares', detail: { shares } }

  const nowMs = options.nowMs ?? paperExecutionNow()
  const maxAgeMs = Math.max(100, Number(options.maxAgeMs ?? 1500))
  const rawTicks = Number(options.slippageTicks)
  const slippageTicks = Number.isFinite(rawTicks) ? Math.max(0, Math.floor(rawTicks)) : 1
  const legLimitPrices: Partial<Record<'board_lot' | 'odd_lot', number>> = {}
  const fills: Array<{ lot_type: 'board_lot' | 'odd_lot'; shares: number; price: number; limit_price: number; reason: string; match: unknown; snapshot: AuthoritativeExecutionSnapshot }> = []
  const unfilled: Array<{ lot_type: 'board_lot' | 'odd_lot'; shares: number; reason: string; limit_price?: number; snapshot?: AuthoritativeExecutionSnapshot }> = []
  for (const leg of legs) {
    const quote = leg.lotType === 'odd_lot' ? books.oddLot : books.boardLot
    if (!quote || quote.lotType !== leg.lotType || quote.bookUsable === false) {
      unfilled.push({
        lot_type: leg.lotType,
        shares: leg.shares,
        reason: leg.lotType === 'odd_lot' ? 'tw_equity_odd_lot_book_required' : 'tw_equity_board_lot_book_required',
      })
      continue
    }
    // Pre-match guard: before the lot's first match, or on a book last updated before it, the
    // visible bids are a call-auction queue (e.g. 2072 odd lot at 09:00:59), so nothing fills.
    const firstMatch = resolveTwLotFirstMatchGate({
      lotType: leg.lotType, nowMs, bookSourceTime: quote.quoteTime ?? null,
      bookConfirmationMode: quote.confirmationMode ?? null, bookConfirmedAt: quote.confirmationTime ?? null,
    })
    if (!firstMatch.allowed) {
      unfilled.push({ lot_type: leg.lotType, shares: leg.shares, reason: firstMatch.reason })
      continue
    }
    // Protective limit: best bid minus fillSlippageTicks legal ticks. Bids below it never fill;
    // the unfilled remainder stays in the position for the next poll to retry.
    const bestBid = Number(quote.bid)
    if (!Number.isFinite(bestBid) || bestBid <= 0) {
      unfilled.push({ lot_type: leg.lotType, shares: leg.shares, reason: 'tw_equity_exit_best_bid_missing' })
      continue
    }
    const topBid = Number(quote.bidPrices?.[0])
    if (Number.isFinite(topBid) && topBid > 0 && Math.abs(topBid - bestBid) > 1e-9) {
      unfilled.push({ lot_type: leg.lotType, shares: leg.shares, reason: 'tw_equity_exit_best_bid_depth_mismatch' })
      continue
    }
    // Floor at the down-limit price; a bid below it means the band is not this stock's (no-limit
    // listing, wrong reference), so the floor is skipped rather than freezing the exit.
    const limitDown = Number(options.limitDown)
    const floor = Number.isFinite(limitDown) && limitDown > 0 && limitDown <= bestBid ? limitDown : 0
    const limitPrice = Math.max(stepDownTwPriceTicks(bestBid, slippageTicks), floor)
    legLimitPrices[leg.lotType] = limitPrice
    const snapshot = resolveAuthoritativeSellExecutionSnapshot({
      limitPrice,
      lotType: leg.lotType,
      maxAgeMs,
      sourceMaxAgeMs: options.sourceMaxAgeMs,
      nowMs,
      observations: [{
        source: 'shioaji_hub', lotType: quote.lotType ?? leg.lotType,
        bid: quote.bid ?? null, ask: quote.ask ?? null,
        bidVolume: quote.bidVolume ?? null, askVolume: quote.askVolume ?? null,
        bidPrices: quote.bidPrices ?? [], askPrices: quote.askPrices ?? [],
        bidVolumes: quote.bidVolumes ?? [], askVolumes: quote.askVolumes ?? [],
        volumeUnit: quote.volumeUnit, sourceTime: quote.quoteTime ?? null,
        receivedAt: quote.confirmationTime ?? null,
        ageMs: quote.confirmationTime ? Math.max(0, nowMs - (parseTimeMs(quote.confirmationTime) ?? nowMs)) : quote.quoteAgeMs ?? null,
        sessionEpoch: quote.sessionEpoch ?? null,
        confirmationMode: quote.confirmationMode ?? null,
        streamHeartbeatAgeMs: quote.streamHeartbeatAgeMs ?? null,
        oddLotConnectionAlive: quote.oddLotConnectionAlive ?? null,
        boardTradePrice: quote.boardTradePrice ?? null,
        boardTradeSourceTime: quote.boardTradeSourceTime ?? null,
        timingReceipt: quote.timingReceipt,
      }],
    })
    const match = matchPaperOrderAgainstAuthoritativeDepth({ snapshot, requestedShares: leg.shares, limitPrice })
    if (!['filled', 'partial'].includes(match.status) || match.averageFillPrice == null || match.filledShares <= 0) {
      unfilled.push({ lot_type: leg.lotType, shares: leg.shares, reason: match.reason, limit_price: limitPrice, snapshot })
      continue
    }
    fills.push({ lot_type: leg.lotType, shares: match.filledShares, price: match.averageFillPrice, limit_price: limitPrice, reason: match.reason, match, snapshot })
    if (match.restingShares > 0) unfilled.push({ lot_type: leg.lotType, shares: match.restingShares, reason: match.reason, limit_price: limitPrice, snapshot })
  }
  const limitDetail = {
    limit_price_policy: 'best_bid_minus_fill_slippage_ticks_floored_at_limit_down',
    slippage_ticks: slippageTicks,
    limit_down: Number.isFinite(Number(options.limitDown)) && Number(options.limitDown) > 0 ? Number(options.limitDown) : null,
    leg_limit_prices: legLimitPrices,
  }

  const totalShares = fills.reduce((sum, fill) => sum + fill.shares, 0)
  if (totalShares <= 0) {
    return {
      fillable: false,
      legLimitPrices,
      reason: unfilled[0]?.reason ?? 'no_visible_exit_depth',
      detail: { shares, order_legs: legs, unfilled_legs: unfilled, ...limitDetail, execution_snapshot_at: new Date(nowMs).toISOString(), max_age_ms: maxAgeMs },
    }
  }
  const weightedPrice = fills.reduce((sum, fill) => sum + fill.price * fill.shares, 0) / totalShares
  const complete = totalShares >= shares
  return {
    fillable: true,
    filledShares: totalShares,
    complete,
    price: weightedPrice,
    limitPrice: Math.min(...fills.map((fill) => fill.limit_price)),
    legLimitPrices,
    reason: complete ? (fills.length > 1 ? 'tw_equity_split_lot_sell_fill' : `${fills[0].lot_type}_sell_fill`) : 'tw_equity_visible_depth_partial_exit',
    detail: {
      // AUD-24: exit fills are the authoritative book's depth VWAP (annotation only).
      fill_model: 'authoritative_depth_vwap',
      requested_shares: shares,
      filled_shares: totalShares,
      remaining_shares: shares - totalShares,
      order_legs: legs,
      leg_fills: fills,
      unfilled_legs: unfilled,
      ...limitDetail,
      execution_snapshot_at: new Date(nowMs).toISOString(),
      max_age_ms: maxAgeMs,
    },
  }
}

export function mergePendingExitAttemptDetail(
  previous: Record<string, unknown> | null,
  input: { reason: string; attemptedAt: string; detail: Record<string, unknown> },
): Record<string, unknown> {
  const previousCount = previous
    ? Math.max(1, Math.floor(Number(previous.attempt_count ?? 1)))
    : 0
  const previousHistory = Array.isArray(previous?.attempt_history) ? previous.attempt_history : []
  const unfilledLegs = Array.isArray(input.detail.unfilled_legs) ? input.detail.unfilled_legs : []
  const attempt = {
    attempted_at: input.attemptedAt,
    reason: input.reason,
    snapshot_at: input.detail.execution_snapshot_at ?? null,
    max_age_ms: input.detail.max_age_ms ?? null,
    snapshots: unfilledLegs.map((leg: any) => ({
      lot_type: leg?.lot_type ?? null,
      reason: leg?.reason ?? null,
      snapshot_id: leg?.snapshot?.snapshotId ?? null,
      status: leg?.snapshot?.status ?? null,
      snapshot_reason: leg?.snapshot?.reason ?? null,
      age_ms: leg?.snapshot?.ageMs ?? null,
      source_time: leg?.snapshot?.selectedSourceTime ?? null,
      received_at: leg?.snapshot?.selectedReceivedAt ?? null,
      session_epoch: leg?.snapshot?.sessionEpoch ?? null,
    })),
  }
  return {
    ...(previous ?? {}),
    ...input.detail,
    attempt_count: previousCount + 1,
    first_attempted_at: previous?.first_attempted_at ?? input.attemptedAt,
    last_attempted_at: input.attemptedAt,
    latest_attempt: attempt,
    attempt_history: [...previousHistory, attempt].slice(-20),
  }
}

async function recordPendingExitAttempt(
  env: Bindings,
  input: {
    tradeDate: string
    symbol: string
    reason: string
    source: string
    intentKey: string
    detail: Record<string, unknown>
  },
): Promise<boolean> {
  const supersededAt = paperExecutionDate().toISOString()
  await paperDomainDatabase(env).prepare(`
    UPDATE paper_execution_events
       SET status = 'superseded',
           reason = 'exit_intent_superseded_by_new_stop_version',
           detail_json = json_set(
             COALESCE(detail_json, '{}'),
             '$.resolved_at', ?,
             '$.resolution_status', 'superseded',
             '$.superseded_by_exit_intent_key', ?
           )
     WHERE trade_date = ?
       AND symbol = ?
       AND side = 'sell'
       AND event_type = 'paper_order'
       AND status = 'pending'
       AND source IN ('intraday_exit', 'intraday_tp1', 'intraday_l4_rebalance')
       AND json_extract(detail_json, '$.exit_intent_key') <> ?
  `).bind(
    supersededAt,
    input.intentKey,
    input.tradeDate,
    input.symbol,
    input.intentKey,
  ).run()
  const existing = await paperDomainDatabase(env).prepare(`
    SELECT id, detail_json
      FROM paper_execution_events
     WHERE trade_date = ?
       AND symbol = ?
       AND side = 'sell'
       AND event_type = 'paper_order'
       AND status = 'pending'
       AND json_extract(detail_json, '$.exit_intent_key') = ?
     ORDER BY id DESC
     LIMIT 1
  `).bind(input.tradeDate, input.symbol, input.intentKey).first<{ id: number; detail_json?: string | null }>()
  const attemptedAt = paperExecutionDate().toISOString()
  let previous: Record<string, unknown> | null = null
  try {
    previous = existing?.detail_json ? JSON.parse(existing.detail_json) as Record<string, unknown> : null
  } catch {
    previous = null
  }
  const detail = mergePendingExitAttemptDetail(previous, {
    reason: input.reason,
    attemptedAt,
    detail: { ...input.detail, exit_intent_key: input.intentKey },
  })
  if (existing?.id) {
    await paperDomainDatabase(env).prepare(`
      UPDATE paper_execution_events
         SET reason = ?, detail_json = ?, source = ?
       WHERE id = ? AND status = 'pending'
    `).bind(input.reason, JSON.stringify(detail), input.source, existing.id).run()
    return false
  }
  await recordPaperExecutionEvent(env, {
    tradeDate: input.tradeDate,
    symbol: input.symbol,
    side: 'sell',
    eventType: 'paper_order',
    status: 'pending',
    reason: input.reason,
    detail,
    source: input.source,
  })
  return true
}

async function resolvePendingExitIntent(
  env: Bindings,
  input: { tradeDate: string; symbol: string; intentKey: string; status: 'filled' | 'partial'; orderId: number },
): Promise<void> {
  await paperDomainDatabase(env).prepare(`
    UPDATE paper_execution_events
       SET status = ?, reason = ?, order_id = ?,
           detail_json = json_set(
             COALESCE(detail_json, '{}'),
             '$.resolved_at', ?,
             '$.resolution_status', ?,
             '$.resolution_order_id', ?
           )
     WHERE trade_date = ?
       AND symbol = ?
       AND side = 'sell'
       AND event_type = 'paper_order'
       AND status = 'pending'
       AND json_extract(detail_json, '$.exit_intent_key') = ?
  `).bind(
    input.status,
    `exit_intent_${input.status}`,
    input.orderId,
    paperExecutionDate().toISOString(),
    input.status,
    input.orderId,
    input.tradeDate,
    input.symbol,
    input.intentKey,
  ).run()
  await paperDomainDatabase(env).prepare(`
    UPDATE paper_execution_events
       SET status = 'superseded',
           reason = 'exit_intent_superseded_by_position_resolution',
           detail_json = json_set(
             COALESCE(detail_json, '{}'),
             '$.resolved_at', ?,
             '$.resolution_status', 'superseded',
             '$.superseded_by_exit_intent_key', ?
           )
     WHERE trade_date = ?
       AND symbol = ?
       AND side = 'sell'
       AND event_type = 'paper_order'
       AND status = 'pending'
       AND source IN ('intraday_exit', 'intraday_tp1', 'intraday_l4_rebalance')
       AND json_extract(detail_json, '$.exit_intent_key') <> ?
  `).bind(
    paperExecutionDate().toISOString(),
    input.intentKey,
    input.tradeDate,
    input.symbol,
    input.intentKey,
  ).run()
}

export function buildExitIntentKey(input: {
  accountId: number
  symbol: string
  entryDate: string
  shares: number
  stopVersion: number | null
  action: string
}): string {
  const stop = input.stopVersion == null ? 'none' : Number(input.stopVersion).toFixed(4)
  return [input.accountId, input.symbol, input.entryDate, input.shares, stop, input.action].join(':')
}

async function fetchFreshPositionExitBooks(
  symbol: string,
  shares: number,
  env: {
    SHIOAJI_PROXY_URL?: string
    PROXY_SERVICE_TOKEN?: string
    oddLotBookMaxAgeMs?: number
    oddLotConnectionAliveMaxAgeMs?: number
    oddLotStaleBoardPriceMaxTicks?: number
  },
): Promise<{ boardLot: IntradayOHLC | null; oddLot: IntradayOHLC | null; boardLotNoDepth: boolean; oddLotNoDepth: boolean }> {
  const normalizedShares = Math.max(0, Math.floor(Number(shares)))
  let sawBoardLotNoDepth = false
  let sawOddLotNoDepth = false
  const [boardLotMap, oddLotMap] = await Promise.all([
    normalizedShares >= 1000
      ? batchGetExecutionOrderbooks([symbol], {
        ...env,
        marketDataLotType: 'board_lot',
        onOrderbookDiagnostic: (_sym, diag) => {
          if (orderbookDiagnosticFields(diag).status === 'no_depth') sawBoardLotNoDepth = true
        },
      })
      : Promise.resolve(new Map<string, IntradayOHLC>()),
    normalizedShares % 1000 !== 0
      ? batchGetExecutionOrderbooks([symbol], {
        ...env,
        marketDataLotType: 'odd_lot',
        onOrderbookDiagnostic: (_sym, diag) => {
          if (orderbookDiagnosticFields(diag).status === 'no_depth') sawOddLotNoDepth = true
        },
      })
      : Promise.resolve(new Map<string, IntradayOHLC>()),
  ])
  const boardLot = boardLotMap.get(symbol) ?? null
  const oddLot = oddLotMap.get(symbol) ?? null
  return {
    boardLot,
    oddLot,
    boardLotNoDepth: boardLot == null && sawBoardLotNoDepth,
    oddLotNoDepth: oddLot == null && sawOddLotNoDepth,
  }
}

async function runPostExitDiscipline(
  env: Bindings,
  cfg: TradingConfig,
  symbol: string,
  reason: string,
  stage: 'full_sell',
  logPrefix: 'EODExit' | 'Intraday',
): Promise<void> {
  try {
    const { onPostExit } = await import('./postExit')
    const twToday = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
    const rerankEnabled = env.PAPER_DAILY_PLAN_OWNER!=='premarket_once_v1' && (cfg as any).postExit?.enableRerank === true
    const outcome = await onPostExit(
      {
        env,
        today: twToday,
        soldSymbol: symbol,
        exitReason: reason,
        exitAction: stage,
        accountId: paperAccountId(),
      },
      { enableRerank: rerankEnabled, maxPositions: cfg.position.maxPositions, cooldownDays: cfg.position.cooldownDays },
    )
    console.log(
      `[${logPrefix}] post-exit ${symbol}: category=${outcome.category} cooldown=${outcome.cooldown_days}d rerank=${outcome.rerank_queued} (${outcome.reason ?? ''})`,
    )
  } catch (e) {
    console.warn(`[${logPrefix}] post-exit hook failed (non-fatal):`, e)
  }
}

export const SELL_FAILURE_ALERT_DEDUP_PREFIX = 'paper:sell_failure_alert:v1:'
export const SWING_EVIDENCE_ALERT_DEDUP_PREFIX = 'paper:swing_evidence_alert:v1:'
const SELL_FAILURE_ALERT_DEDUP_TTL_SECONDS = 86_400

async function sendSymbolDiscordAlertOnce(
  env: Bindings,
  dedupPrefix: string,
  tradeDate: string,
  symbol: string,
  message: string,
): Promise<boolean> {
  const dedupKey = `${dedupPrefix}${paperAccountId()}:${tradeDate}:${symbol}`
  try {
    if (await env.KV.get(dedupKey)) return false
  } catch { /* unreadable dedup state must not hide the alert */ }
  // Only a delivered alert uses up the day's one message; a Discord error is tried again on the next failure.
  const delivered = await sendDiscordNotification((env as any).DISCORD_WEBHOOK_URL, message).catch(() => false)
  if (!delivered) return false
  try {
    await env.KV.put(dedupKey, '1', { expirationTtl: SELL_FAILURE_ALERT_DEDUP_TTL_SECONDS })
  } catch { /* worst case: one more alert */ }
  return true
}

/**
 * SPEC §4.1 #4 & #5: Emit a Discord alert for ANY sell failure (lock or non-lock),
 * deduplicated to once per `(accountId, tradeDate, symbol)` per trading day, and
 * ALWAYS awaited so the alert is delivered before the job throws/completes.
 */
export async function sendSellFailureDiscordAlertOnce(
  env: Bindings,
  tradeDate: string,
  symbol: string,
  message: string,
): Promise<boolean> {
  return sendSymbolDiscordAlertOnce(env, SELL_FAILURE_ALERT_DEDUP_PREFIX, tradeDate, symbol, message)
}

/**
 * Separate daily dedup bucket for swing daily-evidence read/write failures so a daily-evidence
 * error never consumes the symbol's once-per-day sell-failure alert.
 */
export async function sendSwingEvidenceFailureDiscordAlertOnce(
  env: Bindings,
  tradeDate: string,
  symbol: string,
  message: string,
): Promise<boolean> {
  return sendSymbolDiscordAlertOnce(env, SWING_EVIDENCE_ALERT_DEDUP_PREFIX, tradeDate, symbol, message)
}

/** A refreshed book is used only when it fills every share the order was built for; otherwise keep the held quote. */
export function completeExitRefillOrNull(
  fill: Pick<ReturnType<typeof resolvePositionExitSellFill>, 'fillable' | 'filledShares' | 'price' | 'limitPrice'>,
  shares: number,
): { price: number; limitPrice: number } | null {
  if (!fill.fillable || fill.price == null || fill.limitPrice == null) return null
  return Number(fill.filledShares) >= shares ? { price: fill.price, limitPrice: fill.limitPrice } : null
}

/**
 * SA decision (PR #983 r2 §6): distinguish a confirmed limit-down lock (last <= limitDown with no
 * usable bid) from a broken/missing quote (null, 0, NaN, timeout). Confirmed limit-down with no bid
 * aborts the retry sell instead of falling back to the stale pre-lock quote.
 */
export function isConfirmedLimitDownNoBid(
  quote: IntradayOHLC | null | undefined,
  fallbackReferencePrice?: number | null,
): boolean {
  if (!quote) return false
  const last = Number(quote.last)
  if (!Number.isFinite(last) || last <= 0) return false
  const ref = Number(quote.referencePrice ?? fallbackReferencePrice ?? 0)
  const limitDown = resolveTwEquityPriceBand(ref).limitDown
  if (limitDown == null || last > limitDown) return false
  // Require an executable book side (ask present) so a degraded snapshot with stripped bid/ask is never mistaken for limit-down no-bid.
  const hasAskPrice = Number.isFinite(Number(quote.ask)) && Number(quote.ask) > 0
  const hasAskLevel = Array.isArray(quote.askPrices) && quote.askPrices.some((p) => Number.isFinite(Number(p)) && Number(p) > 0)
  if (!hasAskPrice && !hasAskLevel) return false
  const bestBid = Number(quote.bid)
  const hasBidPrice = Number.isFinite(bestBid) && bestBid > 0
  const hasBidVolume = quote.bidVolume == null ? true : Number(quote.bidVolume) > 0
  const hasBidLevel = Array.isArray(quote.bidPrices) && quote.bidPrices.some((p, i) => {
    const px = Number(p)
    const vol = quote.bidVolumes?.[i]
    return Number.isFinite(px) && px > 0 && (vol == null || Number(vol) > 0)
  })
  return !(hasBidPrice && hasBidVolume) && !hasBidLevel
}

/**
 * SA decision (PR #983 r3 §6): when a retry orderbook refresh returns proxy 503 `no_depth`
 * (empty bid array on a locked limit-down book) and the pass-1 or refreshed price is already
 * at or below the previous-close limit-down band, treat it identically to confirmed no-bid.
 * Non-limit-down `no_depth`, timeouts, other 5xx, 0 and NaN continue to use the fallback quote.
 */
export function isLimitDownNoDepth(
  noDepth: boolean,
  quotes: ReadonlyArray<Pick<IntradayOHLC, 'last' | 'referencePrice'> | null | undefined>,
  fallbackReferencePrice?: number | null,
): boolean {
  if (!noDepth) return false
  for (const q of quotes) {
    if (!q) continue
    const last = Number(q.last)
    if (!Number.isFinite(last) || last <= 0) continue
    const ref = Number(q.referencePrice ?? fallbackReferencePrice ?? 0)
    const limitDown = resolveTwEquityPriceBand(ref).limitDown
    if (limitDown != null && last <= limitDown) return true
  }
  return false
}

/** SPEC §4.1 #2 + SA r3 §6: Re-fetch a single symbol's quote once on sell retry, preserving proxy `no_depth` signal. */
async function refreshSingleExitQuote(
  env: Bindings,
  symbol: string,
): Promise<{ quote: IntradayOHLC | null; noDepth: boolean }> {
  let sawNoDepth = false
  try {
    const refreshed = await batchGetIntradayOHLC([symbol], {
      SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
      PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
      requireBrokerQuote: true,
      onOrderbookDiagnostic: (_sym, diag) => {
        if (orderbookDiagnosticFields(diag).status === 'no_depth') sawNoDepth = true
      },
    })
    const rawQuote = refreshed.get(symbol)
    const freshQuote = rawQuote && Number.isFinite(rawQuote.last) && rawQuote.last > 0 ? rawQuote : null
    const hasExecutableBook = Boolean(
      freshQuote && (
        (Number.isFinite(Number(freshQuote.bid)) && Number(freshQuote.bid) > 0) ||
        (Number.isFinite(Number(freshQuote.ask)) && Number(freshQuote.ask) > 0)
      ),
    )
    return { quote: freshQuote, noDepth: sawNoDepth && !hasExecutableBook }
  } catch {
    return { quote: null, noDepth: false }
  }
}

export async function forceDayTradeClose(env: Bindings, cfg: TradingConfig, today: string): Promise<void> {
  if (!isPaperContinuousSession()) return
  const { results: sameDayPos } = await paperDomainDatabase(env).prepare(
    'SELECT * FROM paper_positions WHERE account_id=? AND shares>0 AND entry_date=?',
  ).bind(paperAccountId(), today).all<any>()
  if (!sameDayPos?.length) return

  const symbols = sameDayPos.map((p: any) => p.symbol)
  const quoteMap = await batchGetIntradayOHLC(symbols, {
    SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
    PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
    requireBrokerQuote: true,
  })
  const quoteFetchedAtMs = paperExecutionNow()
  const missingDayTradeSymbols = symbols.filter((s: string) => !quoteMap.has(s))
  const haltedDayTradeRes = missingDayTradeSymbols.length > 0
    ? await resolveConfirmedHaltedHoldings(env, {
      sessionDate: today,
      symbols: missingDayTradeSymbols,
      mode: 'intraday',
      liveQuotes: quoteMap,
      reuseIntradayCache: true,
      refreshIfStale: true,
    })
    : { halted: new Map<string, HaltedHoldingRecord>(), confirmedHaltMeta: new Map() }
  const atrMap = await batchGetAtrByDomain(env, symbols)
  const failedSymbols: string[] = []
  const failureAlerts: Promise<boolean>[] = []
  const pass2RetryPositions: any[] = []
  const runDayTradeCloseForPosition = async (pos: any, pass: 1 | 2): Promise<void> => {
    let sold = false
    try {
    const haltedRecord = haltedDayTradeRes.halted.get(pos.symbol) ?? haltedDayTradeRes.confirmedHaltMeta.get(pos.symbol)
    if (haltedRecord) {
      await recordHaltedHoldingNoOrderEventOnce(env, {
        tradeDate: today,
        symbol: pos.symbol,
        haltedRecord,
        source: 'force_day_trade_close',
        skippedPaths: ['force_day_trade_close'],
      })
      return
    }
    const quote = quoteMap.get(pos.symbol)
    if (!quote) return
    const price = quote.last
    const atr = atrMap.get(pos.symbol) ?? price * cfg.exit.fallbackAtrPct

    const previousClose = await loadPreviousMarketCloseBySymbols(env, [pos.symbol])
    const prevCloseRow = previousClose.get(pos.symbol) ?? null
    if (prevCloseRow && prevCloseRow.close > 0) {
      const referencePrice = quote.referencePrice ?? prevCloseRow.close
      const priceBand = resolveTwEquityPriceBand(referencePrice)
      if (priceBand.limitDown != null && price <= priceBand.limitDown) {
        await recordPaperExecutionEvent(env, {
          tradeDate: today,
          symbol: pos.symbol,
          side: 'sell',
          eventType: 'paper_order',
          status: 'pending',
          reason: 'tw_equity_limit_down_unfilled',
          detail: { current_price: price, reference_price: referencePrice, limit_down: priceBand.limitDown },
          source: 'force_day_trade_close',
        })
        return
      }
    }

    let decision = checkExitConditions(
      pos,
      price,
      atr,
      false,
      false,
      cfg,
      resolveSltpForRegime(cfg, await getCurrentSltpRegime(env.KV)),
    )
    if (decision.action === 'hold') return

    const exitIntentKind = decision.exitIntentKind ?? 'forced_close'
    const dtCheck = await isDayTradeAllowed(pos.symbol, pos.shares, exitIntentKind, env.KV)
    if (!dtCheck.allowed) {
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'blocked',
        reason: dtCheck.reason,
        detail: { shares: pos.shares, exit_reason: decision.reason, exit_intent_kind: exitIntentKind },
        source: 'force_day_trade_close',
      })
      return
    }

    const shares = pos.shares
    if (Math.max(0, Math.floor(Number(shares))) % 1000 !== 0) {
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'pending',
        reason: 'tw_equity_odd_lot_book_required',
        detail: { shares, exit_reason: decision.reason },
        source: 'daytrade_force_close',
      })
      return
    }
    const computeDayTradeSell = (activeQuote: IntradayOHLC) => {
      const sf = resolveExitSellFill(activeQuote, resolveFillSlippageTicks(cfg))
      if (!sf.fillable || sf.price == null) return { fillable: false as const, sellFill: sf }
      const fp = sf.price
      const intent = buildPaperSellOrderIntent({
        tradeDate: today,
        symbol: pos.symbol,
        shares,
        limitPrice: fp, // single-price model: fills at the protective limit
        quote: activeQuote,
        reason: decision.reason,
        strategyType: 'daytrade_force_close',
      })
      const txVal = fp * shares
      const comm = calcCommission(txVal, cfg, shares)
      const txTax = calcTax(txVal, cfg, true)
      const proc = txVal - comm - txTax
      const entryPx = pos.entry_price ?? pos.avg_cost
      const note = buildSellOrderNote({
        reason: `[13:24 daytrade force close] ${decision.reason}`,
        exit_intent_kind:decision.exitIntentKind,exit_category:exitCategory(decision),
        is_day_trade: true,
        entry_date: pos.entry_date,
        order_intent: intent,
        order_legs: intent.orderLegs,
      }, { entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: fp, shares, commission: comm, tax: txTax })
      return {
        fillable: true as const,
        sellFill: sf,
        fillPrice: fp,
        sellOrderIntent: intent,
        commission: comm,
        tax: txTax,
        proceeds: proc,
        entryPrice: entryPx,
        sellNote: note,
      }
    }
    const initialCalc = computeDayTradeSell(quote)
    if (!initialCalc.fillable) {
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'skipped',
        reason: 'daytrade_sell_unfillable',
        detail: { shares, exit_reason: decision.reason, ...initialCalc.sellFill.detail },
        source: 'daytrade_force_close',
      })
      return
    }
    let activeCalc = initialCalc
    const buildDayTradeStatements = (c: typeof initialCalc) => [
      paperDomainDatabase(env).prepare('DELETE FROM paper_positions WHERE account_id=? AND symbol=?').bind(paperAccountId(), pos.symbol),
      paperDomainDatabase(env).prepare(`
        INSERT INTO paper_orders
          (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
        VALUES (?, ?, ?, 'sell', ?, ?, ?, ?, ?, 'daytrade_force_close', 'EXIT', ?, ?)
      `).bind(
        paperAccountId(),
        pos.symbol,
        pos.name,
        shares,
        c.fillPrice,
        c.commission,
        c.tax,
        c.proceeds,
        null,
        c.sellNote,
      ),
    ]
    const proceeds = activeCalc.proceeds
    const orderId = await executePaperSellBatch(env, buildDayTradeStatements(activeCalc), pos.symbol, proceeds, undefined, {
      expectedShares: pos.shares,
      lockTimeoutMs: pass === 1 ? DEFAULT_SELL_PASS1_LOCK_TIMEOUT_MS : DEFAULT_LOCK_TIMEOUT_MS,
      maxRetries: pass === 1 ? 0 : DEFAULT_SELL_LOCK_MAX_RETRIES,
      isRetryPass: pass === 2,
      quoteFetchedAtMs,
      refreshSellOnRetry: async () => {
        const { quote: freshQuote, noDepth } = await refreshSingleExitQuote(env, pos.symbol)
        const fallbackRef = quote.referencePrice ?? prevCloseRow?.close
        if (
          isConfirmedLimitDownNoBid(freshQuote, fallbackRef) ||
          isLimitDownNoDepth(noDepth, [freshQuote, quote], fallbackRef)
        ) {
          throw new PaperSellAbortError(PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR)
        }
        if (!freshQuote) return null
        const refreshedCalc = computeDayTradeSell(freshQuote)
        if (!refreshedCalc.fillable) return null
        return {
          statements: buildDayTradeStatements(refreshedCalc),
          proceeds: refreshedCalc.proceeds,
          apply: () => { activeCalc = refreshedCalc },
        }
      },
    })

    sold = true
    await recordPaperExecutionEvent(env, {
      tradeDate: today,
      symbol: pos.symbol,
      side: 'sell',
      eventType: 'paper_order',
      status: 'filled',
      reason: 'daytrade_force_close',
      detail: { shares, order_intent: activeCalc.sellOrderIntent, order_legs: activeCalc.sellOrderIntent.orderLegs, price: activeCalc.fillPrice, proceeds: activeCalc.proceeds, exit_reason: decision.reason, ...activeCalc.sellFill.detail },
      orderId,
      source: 'daytrade_force_close',
    })
    const pnl = (activeCalc.fillPrice - activeCalc.entryPrice) / activeCalc.entryPrice
    console.log(`[DayTrade] 13:24 force close ${pos.symbol} ${shares} @ ${activeCalc.fillPrice} ${(pnl * 100).toFixed(1)}%`)
    void sendDiscordNotification(
      (env as any).DISCORD_WEBHOOK_URL,
      formatTradeNotification('sell', pos.symbol, pos.name, shares, activeCalc.fillPrice, `13:24 daytrade force close: ${decision.reason}`, pnl),
    )
    } catch (error) {
      // Card #957 Condition 1 + SPEC §4.1 #3/#4/#5: isolate per-symbol failures.
      // Pass 1 defers retryable lock timeouts (`55P03`/`40P01`, max 2s wait) to Pass 2 so one
      // stuck symbol NEVER delays remaining holdings.
      const msg = error instanceof Error ? error.message : String(error)
      if (/lease_lost|paper_execution_scope/i.test(msg)) throw error
      const isLockErr = isPgRetryableLockError(error)
      if (pass === 1 && isLockErr && !sold) {
        console.warn(`[DayTrade/W3] pass 1 lock timeout for ${pos.symbol} (${msg}); deferring to pass 2 so other holdings proceed`)
        pass2RetryPositions.push(pos)
        return
      }
      const alertMsg = `[DayTrade/W3] sell failed for ${pos.symbol} (${sold ? 'sold_but_followup_failed' : isLockErr ? 'lock_timeout_exhausted' : 'holding_exception'}): ${msg}; continuing remaining holdings.`
      console.error(alertMsg)
      failedSymbols.push(pos.symbol)
      failureAlerts.push(sendSellFailureDiscordAlertOnce(env, today, pos.symbol, alertMsg)) // awaited after every sell
      await recordPaperExecutionEvent(env, {
        tradeDate: today,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'error',
        reason: isLockErr ? 'daytrade_force_close_lock_timeout_exhausted' : 'daytrade_force_close_holding_exception',
        detail: { symbol: pos.symbol, error: msg, retryable_lock_error: isLockErr, pass },
        source: 'force_day_trade_close',
      }).catch(() => {})
    }
  }
  // SPEC §4.1 #3: Pass 1 tries each symbol once (lock_timeout=2s); Pass 2 retries only lock-deferred symbols.
  for (const pos of sameDayPos) await runDayTradeCloseForPosition(pos, 1)
  for (const pos of pass2RetryPositions) await runDayTradeCloseForPosition(pos, 2)
  await Promise.all(failureAlerts)
  // Every other holding was tried; the task itself must still end as an error (card #957 + SPEC §4.1 #5).
  if (failedSymbols.length) throw new Error('paper_daytrade_close_incomplete:' + failedSymbols.join(','))
}

export interface PortfolioExitRiskEvaluation {
  effectivePriceMap: Map<string, number>
  effectivePortfolioRisk: CircuitBreakerState
  deRiskPlan: PortfolioDeRiskPlan | null
  deRiskOrderingMode: PortfolioDeRiskOrderingMode | null
  deRiskOpeningGraceDeferred: boolean
  /** A.4: rebuild this round's lamp de-risk plan on the same snapshot after allocator retries were attempted. */
  rebuildDeRiskPlan: ((pendingAllocatorSells: Readonly<Record<string, number>>) => PortfolioDeRiskPlan) | null
  deRiskSymbols: Set<string>
  deRiskEvidenceMissing: boolean
  l4CurrentNav: number | null
  p9Triggered: boolean
  p9Latched: boolean
  p9NewlyTriggered: boolean
  lockedSymbols: Set<string>
  substituteValuations: ValuationSubstituteEvidence[]
  missingValuationSymbols: string[]
  haltedResult: Awaited<ReturnType<typeof resolveConfirmedHaltedHoldings>>
  haltedQuotePositions: any[]
  missingQuotePositions: any[]
}

function buildPortfolioDeRiskExitDecision(params: {
  shares: number
  sellShares: number
  risk: CircuitBreakerState
  plan: PortfolioDeRiskPlan
  p9Triggered: boolean
  substituteValuations: ValuationSubstituteEvidence[]
  unvaluedMissingSymbols?: string[]
}): ExitDecision {
  const ownerTag = params.p9Triggered ? 'owner=p9_intraday_drawdown' : 'owner=canonical_market_risk_runtime_v1'
  const level = params.risk.marketRiskLevel ?? (params.p9Triggered ? 'p9' : 'unknown')
  const substituteSuffix = params.substituteValuations.length > 0
    ? ` substitute_prices=${params.substituteValuations.map((v) => `${v.symbol}:${v.source}@${v.price}`).join(',')}`
    : ''
  const unvaluedSuffix = params.unvaluedMissingSymbols && params.unvaluedMissingSymbols.length > 0
    ? ` unvalued_locked=${params.unvaluedMissingSymbols.join(',')}`
    : ''
  return {
    action: params.sellShares === params.shares ? 'full_sell' : 'partial_sell',
    sellShares: params.sellShares,
    exitIntentKind: 'risk_stop',
    reason: `[PortfolioRisk] ${level} current=${(params.plan.currentExposure * 100).toFixed(1)}% target=${(params.plan.targetExposure * 100).toFixed(1)}% ${ownerTag}${substituteSuffix}${unvaluedSuffix}`,
  }
}

async function loadUnreliableAllocatorSellSymbolsToday(
  env: Bindings,
  tradeDate: string,
  symbols: string[],
): Promise<Set<string>> {
  const unique = [...new Set(symbols.filter(Boolean))]
  if (unique.length === 0) return new Set()
  try {
    const placeholders = unique.map(() => '?').join(',')
    const { results } = await paperDomainDatabase(env).prepare(`
      SELECT DISTINCT symbol FROM paper_execution_events
      WHERE +account_id=CAST(? AS INTEGER) AND trade_date=? AND side='sell' AND symbol IN (${placeholders})
        AND (
          (event_type='paper_order' AND status IN ('pending','skipped','partial','blocked','error')
            AND COALESCE(reason, '') != 'l4_rotation_waiting_selected_leg')
          OR (event_type='live_execution_shadow' AND status NOT IN ('pass','partial'))
        )
    `).bind(paperAccountId(), tradeDate, ...unique).all<{ symbol: string }>()
    return new Set((results ?? []).map((row) => String(row.symbol)))
  } catch (error) {
    console.warn('[PortfolioRisk:intraday] failed to inspect prior sell attempts; skipping allocator deduction (fail-closed):', error)
    return new Set(unique)
  }
}

async function loadApplicableL4PlanForExit(
  env: Bindings,
  cfg: TradingConfig,
  prevTradingDay?: string,
): Promise<L4PortfolioPlan | null> {
  if (!cfg.l4Distribution) return null
  try {
    const plan = await readL4PortfolioPlan(env)
    const expectedSignalDate = prevTradingDay ?? await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV)
    if (plan?.signal_date === expectedSignalDate) {
      await assertL4PlanCurrentPolicy(env, plan, cfg)
      return plan
    }
  } catch {
    console.warn('[L4Target] target unavailable; holding risk exits remain active')
  }
  return null
}

function buildDeRiskHoldingsInput(
  positions: any[],
  priceMap: Map<string, number>,
  applicableL4Plan?: L4PortfolioPlan | null,
) {
  const nowTwMs = paperExecutionNow() + 8 * 3600_000
  return positions.map((position: any) => {
    const symbol = String(position.symbol)
    const daysHeld = position.entry_date
      ? Math.max(0, Math.floor((nowTwMs - Date.parse(`${String(position.entry_date).slice(0, 10)}T00:00:00+08:00`)) / 86400_000))
      : 0
    const planTarget = applicableL4Plan?.targets?.[symbol]
    const expectedReturnGross = planTarget && typeof planTarget.expected_return_gross === 'number' && Number.isFinite(planTarget.expected_return_gross)
      ? planTarget.expected_return_gross
      : null
    return {
      symbol,
      shares: Number(position.shares ?? 0),
      price: Number(priceMap.get(symbol) ?? 0),
      expectedReturnGross,
      weakness: fiveSlotHoldingWeaknessScore({
        symbol,
        shares: Number(position.shares ?? 0),
        avgCost: Number(position.avg_cost ?? position.entry_price ?? 0),
        lastPrice: Number(priceMap.get(symbol) ?? 0),
        initialStop: finiteNumber(position.initial_stop),
        trailingStop: finiteNumber(position.trailing_stop),
        highestSinceEntry: finiteNumber(position.highest_since_entry),
        daysHeld,
        tp1Hit: Boolean(position.tp1_hit),
      }),
    }
  })
}

/**
 * Unified holding valuation + P9 latch/drawdown + portfolio de-risk planner shared by
 * both intraday (`pollIntradayStopLoss`) and close (`runEODExit`) exit paths (Card #1017, SPEC §E).
 *
 * Rules:
 * - E.1/E.3: Missing live-quote holdings (when at least one holding has an executable live quote)
 *   are valued using today's last successful traded price (`intraday_last`), else yesterday's close
 *   (`prev_close`), else prior-session halted close (Card #208). Never use limit-down or 0.
 *   Only if none exist is the holding counted as missing valuation evidence.
 * - E.2: Missing-quote holdings are added to `lockedSymbols` (not sold this round; retried next round)
 *   while all other quoted holdings de-risk / liquidate normally.
 * - E.4: P9 evaluation uses the same valuation; rounds using substitute prices explicitly record
 *   every substitute symbol & fallback source in logs, `risk_audit_log`, `paper_execution_events`, and order notes.
 * - E.5: Always reads today's P9 halt lock (`readP9IntradayHalt`) so once P9 triggers, every subsequent
 *   round continues liquidating quoted holdings until cleared — even if NAV rebounds.
 * - E.6: If ALL holdings lack live quotes, preserve fail-closed halt + alert (no E.1 substitute valuation).
 */
export async function evaluatePortfolioExitRisk(
  env: Bindings,
  params: {
    mode: 'intraday' | 'eod'
    sessionDate: string
    positions: any[]
    quoteMap: Map<string, IntradayOHLC>
    cfg: TradingConfig
    baseRisk: CircuitBreakerState
    prevTradingDay?: string
    executionRouting: import('./pgNativeRouting').FlowRoutingContext | null
    executionRoutingError?: unknown
    onAuditAlert?: (alert: import('./riskAudit').RiskAuditAlertEvent) => void
    applicableL4Plan?: L4PortfolioPlan | null
    /** Card #1013 A.4: allocator's pending/unfilled planned sell shares for this round (symbol -> shares). */
    pendingAllocatorSells?: Readonly<Record<string, number>>
    /** Card #1013 A.4: lazy resolver invoked only when lamp/exposure de-risk (`!p9Triggered && targetExposure > 0`) runs. */
    resolvePendingAllocatorSells?: (ctx: {
      effectivePriceMap: Map<string, number>
      effectivePortfolioRisk: CircuitBreakerState
      l4CurrentNav: number | null
      lockedSymbols: ReadonlySet<string>
      applicableL4Plan: L4PortfolioPlan | null
    }) => Promise<Readonly<Record<string, number>> | undefined>
  },
): Promise<PortfolioExitRiskEvaluation> {
  const { mode, sessionDate, positions, quoteMap, cfg } = params
  // F8 (Card #953): a missing/unreadable execution routing buffers the audit row and never blocks a sell.
  const auditOptions: import('./riskAudit').RiskAuditWriteOptions = {
    policy: 'buffer_and_continue',
    env,
    routingError: params.executionRoutingError,
    onAlert: params.onAuditAlert,
  }
  // Card #1023 #1: unified holding valuation shared with paperEntryTasks.ts
  // (live quote -> confirmed halted -> today's intraday_last -> prev_close -> resume-day pre-halt close).
  const valuation = await resolveHoldingValuations(env, {
    sessionDate,
    positions,
    quoteMap,
    requireExecutableLiveQuoteForSubstitutes: true,
    prevTradingDay: params.prevTradingDay,
    useD1RetryForPrevClose: false,
    logPrefix: `[PortfolioRisk:${mode}]`,
  })
  const {
    effectivePriceMap,
    lockedSymbols,
    substituteValuations,
    missingValuationSymbols,
    hasExecutableLiveQuote,
    haltedResult,
    haltedQuotePositions,
    missingQuotePositions,
  } = valuation

  // E.6: When NO holding has any usable price (e.g. all holdings lack live quotes), preserve halt + alert.
  if (effectivePriceMap.size === 0) {
    const deRiskEvidenceMissing = Boolean(params.baseRisk.deRiskExistingPositions)
    if (mode === 'eod') {
      const { writeAuditEntry } = await import('./riskAudit')
      await writeAuditEntry(databaseForDataDomain(env, 'execution'), {
        triggerEvent: 'eod_exit',
        decision: deRiskEvidenceMissing ? 'deferred' : params.baseRisk.halt ? 'halt' : 'executed',
        riskState: params.baseRisk,
      }, params.executionRouting, auditOptions)
    }
    return {
      effectivePriceMap,
      effectivePortfolioRisk: params.baseRisk,
      deRiskPlan: null,
      deRiskOrderingMode: null,
      deRiskOpeningGraceDeferred: false,
      rebuildDeRiskPlan: null,
      deRiskSymbols: new Set<string>(),
      deRiskEvidenceMissing,
      l4CurrentNav: null,
      p9Triggered: false,
      p9Latched: false,
      p9NewlyTriggered: false,
      lockedSymbols,
      substituteValuations,
      missingValuationSymbols,
      haltedResult,
      haltedQuotePositions,
      missingQuotePositions,
    }
  }

  // E.5: Exit path MUST read today's P9 halt lock (`readP9IntradayHalt`) so once triggered,
  // every subsequent round continues liquidating quoted holdings even if NAV bounced.
  const p9Deps: LegacyLayerDeps = {
    defaults: params.baseRisk,
    effectiveBuy: params.baseRisk.buyConfThreshold,
    effectiveSell: params.baseRisk.sellConfThreshold,
  }
  const latchedP9State = await readP9IntradayHalt(
    paperDomainDatabase(env),
    env.KV,
    paperAccountId(),
    sessionDate,
    p9Deps,
  )
  const p9Latched = Boolean(latchedP9State?.deRiskExistingPositions && latchedP9State.targetExposurePct === 0)
  let effectivePortfolioRisk = mergeIntradayPortfolioRisk(params.baseRisk, latchedP9State)
  let p9Triggered = p9Latched
  let p9NewlyTriggered = false
  let p9NewTriggerDeferred = false
  let p9DeferredAuditDetail: Record<string, unknown> | null = null
  let p9StatePresent = latchedP9State != null
  let l4CurrentNav: number | null = null
  let deRiskPlan: PortfolioDeRiskPlan | null = null
  let deRiskOrderingMode: PortfolioDeRiskOrderingMode | null = null
  let deRiskOpeningGraceDeferred = false
  let rebuildDeRiskPlan: PortfolioExitRiskEvaluation['rebuildDeRiskPlan'] = null
  const allValued = effectivePriceMap.size === positions.length
  const canRunLatchedP9PartialLiquidation = !allValued && p9Latched && hasExecutableLiveQuote
  let deRiskEvidenceMissing = Boolean(
    effectivePortfolioRisk.deRiskExistingPositions && !allValued && !canRunLatchedP9PartialLiquidation,
  )

  const shouldComputeValuation = allValued
    ? (mode === 'intraday' || Boolean(effectivePortfolioRisk.deRiskExistingPositions && effectivePortfolioRisk.targetExposurePct != null))
    : canRunLatchedP9PartialLiquidation

  if (shouldComputeValuation) {
    const account = await paperDomainDatabase(env).prepare(
      'SELECT cash FROM paper_accounts WHERE id=?',
    ).bind(paperAccountId()).first<{ cash: number }>()
    if (!account) {
      if (mode === 'intraday') throw new Error('paper_account_missing_for_intraday_risk')
      deRiskEvidenceMissing = true
    } else {
      const valuedPositions = allValued
        ? positions
        : positions.filter((position: any) => effectivePriceMap.has(String(position.symbol)))
      const positionsValue = valuedPositions.reduce((sum: number, position: any) => (
        sum + Number(position.shares ?? 0) * Number(effectivePriceMap.get(position.symbol) ?? 0)
      ), 0)
      const settlement = await getUnsettledSettlementSummary(paperDomainDatabase(env), paperAccountId())
      const corporateBounds = await corporateAccountRiskBounds(env, paperAccountId(), effectivePriceMap)
      const totalPortfolio = computePaperTotalValue({
        settledCash: Number(account.cash ?? 0),
        positionsValue,
        netUnsettledSettlement: settlement.netUnsettledSettlement,
        corporateReceivablesValue: corporateBounds.lower,
      })

      if (allValued && mode === 'intraday') {
        const hasNonHaltedSubstitutes = substituteValuations.some((v) => v.via !== 'prior_session_halted_close')
        if (corporateBounds.complete && !hasNonHaltedSubstitutes) {
          l4CurrentNav = totalPortfolio
        }
        // Card #1017 + Card #1023: whenever any holding uses `prev_close` (including resume-day
        // `prior_session_halted_close`) or `intraday_last` KV lookup failed:
        //  1) NEVER seed or raise today's P9 peak (`allowPeakUpdate = false`).
        //  2) NEVER newly trigger P9 unless a committed peak already exists AND the conservative
        //     upper-bound NAV (missing `prev_close` holdings at TWSE/OTC daily limit-up) still
        //     proves drawdown >= threshold. Already-latched P9 (`halted=1`) stays latched.
        const prevCloseGuardActive = valuation.usesPrevCloseFallback
          || valuation.usesStaleIntradayQuoteFallback
          || valuation.intradayCacheReadFailed
        const proof = prevCloseGuardActive
          ? await computeP9UpperBoundProofNav(env, {
            positions: valuedPositions.map((p: any) => ({ symbol: String(p.symbol), shares: Number(p.shares ?? 0) })),
            valuation,
            settledCash: Number(account.cash ?? 0),
            netUnsettledSettlement: settlement.netUnsettledSettlement,
            corporateReceivablesUpper: corporateBounds.upper,
          })
          : null
        const riskConfig = await getRiskConfig(env.KV)
        const p9 = await checkP9IntradayDrawdown(
          paperDomainDatabase(env),
          env.KV,
          paperAccountId(),
          sessionDate,
          totalPortfolio,
          riskConfig,
          p9Deps,
          {
            allowPeakUpdate: !prevCloseGuardActive,
            currentNavUpperBound: totalPortfolio + corporateBounds.upper - corporateBounds.lower,
            ...(prevCloseGuardActive ? { newTriggerProofNav: proof?.upperBoundNav ?? null } : {}),
          },
        )
        const p9CheckTriggered = Boolean(p9.state?.deRiskExistingPositions && p9.state.targetExposurePct === 0)
        p9StatePresent = p9Latched || p9.state != null
        p9NewlyTriggered = !p9Latched && p9CheckTriggered
        p9Triggered = p9Latched || p9CheckTriggered
        if (p9.newTriggerDeferred) {
          p9NewTriggerDeferred = true
          p9DeferredAuditDetail = {
            mode,
            p9_triggered: false,
            p9_new_trigger_deferred: true,
            prev_close_symbols: valuation.prevCloseSymbols,
            intraday_cache_read_failed: valuation.intradayCacheReadFailed,
            intraday_cache_failed_symbols: valuation.intradayCacheFailedSymbols,
            substitute_prices: substituteValuations,
            locked_symbols: [...lockedSymbols].sort(),
            peak_nav: p9.deferredDetail?.peakNav ?? null,
            current_nav: p9.deferredDetail?.currentNav ?? totalPortfolio,
            upper_bound_nav: proof?.upperBoundNav ?? null,
            upper_bound_computable: proof?.computable ?? false,
            upper_bound_reason: proof?.reason ?? null,
            uncomputable_symbols: proof?.uncomputableSymbols ?? [],
            apparent_drawdown: p9.deferredDetail?.apparentDrawdown ?? null,
            proof_drawdown: p9.deferredDetail?.proofDrawdown ?? null,
            threshold: p9.deferredDetail?.threshold ?? riskConfig.portfolio.intradayDrawdownHalt,
          }
        }
        // The check re-reads the latch, so its state replaces the earlier read (one P9 reason, as before Card #1017).
        // Only a failed check keeps the latch that was already read.
        effectivePortfolioRisk = mergeIntradayPortfolioRisk(
          p9.evaluation || !p9Latched ? params.baseRisk : effectivePortfolioRisk, p9.state)
      }

      if (effectivePortfolioRisk.deRiskExistingPositions && effectivePortfolioRisk.targetExposurePct != null) {
        const effectiveTargetExposure = canRunLatchedP9PartialLiquidation ? 0 : effectivePortfolioRisk.targetExposurePct
        const grace = resolveDeRiskOpeningGraceMinutes(cfg.exit)
        if (grace.warning) {
          console.warn(`[PortfolioRisk:${mode}] ${grace.warning}`)
        }
        const marketOpenMs = Date.parse(`${sessionDate}T09:00:00+08:00`)
        const nowMs = paperExecutionNow()
        const withinOpeningGraceWindow =
          mode === 'intraday'
          && !p9Triggered
          && effectiveTargetExposure > 0
          && grace.minutes > 0
          && Number.isFinite(marketOpenMs)
          && nowMs >= marketOpenMs
          && nowMs < marketOpenMs + grace.minutes * 60_000
          && missingQuotePositions.length > 0
        if (withinOpeningGraceWindow) {
          deRiskOpeningGraceDeferred = true
          console.warn(
            `[PortfolioRisk:intraday] deferring lamp de-risk during opening grace window `
            + `(graceMinutes=${grace.minutes}, missing=${missingQuotePositions.map((p: any) => String(p.symbol)).sort().join(',')})`,
          )
        } else {
          const resolvedPlan = params.applicableL4Plan !== undefined
            ? params.applicableL4Plan
            : await loadApplicableL4PlanForExit(env, cfg, params.prevTradingDay)
          const pendingAllocatorSells = !p9Triggered && effectiveTargetExposure > 0
            ? (params.pendingAllocatorSells ?? (params.resolvePendingAllocatorSells
              ? await params.resolvePendingAllocatorSells({
                effectivePriceMap,
                effectivePortfolioRisk,
                l4CurrentNav,
                lockedSymbols,
                applicableL4Plan: resolvedPlan,
              })
              : undefined))
            : undefined
          deRiskOrderingMode = resolvedPlan != null ? 'plan_ehat' : 'weakness_fallback'
          const deRiskInput = {
            totalPortfolio,
            targetExposure: effectiveTargetExposure,
            minTradeValue: cfg.position.minPositionValue,
            lockedSymbols: lockedSymbols.size > 0 ? lockedSymbols : undefined,
            orderingMode: deRiskOrderingMode,
            holdings: buildDeRiskHoldingsInput(valuedPositions, effectivePriceMap, resolvedPlan),
          }
          deRiskPlan = buildPortfolioDeRiskPlan({ ...deRiskInput, pendingAllocatorSells })
          rebuildDeRiskPlan = (pending) => buildPortfolioDeRiskPlan({ ...deRiskInput, pendingAllocatorSells: pending })
          if (deRiskOrderingMode === 'weakness_fallback' && deRiskPlan.required) {
            // Persisted through risk_audit_log.risk_state_json, so a fallback day can be found afterwards.
            effectivePortfolioRisk = {
              ...effectivePortfolioRisk,
              evidenceNotes: [...(effectivePortfolioRisk.evidenceNotes ?? []), 'derisk_ordering:weakness_fallback'],
            }
            console.warn(
              `[PortfolioRisk:${mode}] no active L4 plan for today; de-risk ordering fell back to weakness score `
              + `(reductions=${JSON.stringify(deRiskPlan.reductions)})`,
            )
          }
        }
      }
    }
  }

  // E.4 & Card #1023 #3/#4: Explicitly record substitute price usage (with split dedup namespaces
  // `derisk` vs `p9` vs `p9_deferred` so de-risk / deferral never suppresses a P9 audit).
  const auditSubstituteNotes: string[] = substituteValuations.map(
    (v) => `substitute_valuation:${v.symbol}=${v.source}@${v.price}${v.priceDate ? `(${v.priceDate})` : v.asOf ? `(${v.asOf})` : ''}`,
  )
  if (canRunLatchedP9PartialLiquidation && missingValuationSymbols.length > 0) {
    auditSubstituteNotes.push(`p9_latched_unvalued_locked:${missingValuationSymbols.join(',')}`)
  }
  if (auditSubstituteNotes.length > 0) {
    effectivePortfolioRisk = {
      ...effectivePortfolioRisk,
      evidenceNotes: [...(effectivePortfolioRisk.evidenceNotes ?? []), ...auditSubstituteNotes],
      ...(substituteValuations.length > 0 ? { valuationSubstitutes: substituteValuations } : {}),
    }
    console.warn(
      `[PortfolioRisk:${mode}] evaluated with substitute/partial prices: `
      + `p9_triggered=${p9Triggered} p9_newly_triggered=${p9NewlyTriggered} p9_latched=${p9Latched} `
      + `p9_deferred=${p9NewTriggerDeferred} `
      + `substitutes=${substituteValuations.map((v) => `${v.symbol}:${v.source}@${v.price}`).join(',') || 'none'}`
      + (missingValuationSymbols.length > 0 ? ` unvalued_locked=${missingValuationSymbols.join(',')}` : ''),
    )
    const substituteAuditSymbols = [...new Set([
      ...substituteValuations.map((v) => v.symbol),
      ...(canRunLatchedP9PartialLiquidation ? missingValuationSymbols : []),
    ])].sort()
    const auditSource = mode === 'eod' ? 'run_eod_exit' : 'poll_intraday_stop_loss'
    if (p9Triggered) {
      await recordSubstituteValuationAuditOnce(env, {
        kind: 'p9',
        sessionDate,
        symbols: substituteAuditSymbols,
        side: 'sell',
        status: 'p9_substitute_valuation',
        reason: 'p9_evaluated_with_substitute_prices',
        detail: {
          mode,
          p9_triggered: p9Triggered,
          p9_newly_triggered: p9NewlyTriggered,
          p9_latched: p9Latched,
          substitute_prices: substituteValuations,
          locked_symbols: [...lockedSymbols].sort(),
          unvalued_missing_symbols: missingValuationSymbols,
          de_risk_required: Boolean(deRiskPlan?.required),
          de_risk_reductions: deRiskPlan?.reductions ?? {},
        },
        source: auditSource,
      })
    } else if (deRiskPlan?.required) {
      await recordSubstituteValuationAuditOnce(env, {
        kind: 'derisk',
        sessionDate,
        symbols: substituteAuditSymbols,
        side: 'sell',
        status: 'derisk_substitute_valuation',
        reason: 'derisk_evaluated_with_substitute_prices',
        detail: {
          mode,
          p9_triggered: false,
          p9_newly_triggered: false,
          p9_latched: p9Latched,
          substitute_prices: substituteValuations,
          locked_symbols: [...lockedSymbols].sort(),
          unvalued_missing_symbols: missingValuationSymbols,
          de_risk_required: true,
          de_risk_reductions: deRiskPlan?.reductions ?? {},
        },
        source: auditSource,
      })
    }
  }
  if (p9NewTriggerDeferred && p9DeferredAuditDetail) {
    const deferredSymbols = [...new Set([
      ...valuation.prevCloseSymbols,
      ...valuation.intradayCacheFailedSymbols,
      ...substituteValuations.map((v) => v.symbol),
    ])].sort()
    console.warn(
      `[PortfolioRisk:${mode}] P9 new trigger deferred due to prev_close fallback: `
      + `symbols=${deferredSymbols.join(',')} substitutes=${substituteValuations.map((v) => `${v.symbol}:${v.source}@${v.price}`).join(',') || 'none'}`,
    )
    await recordSubstituteValuationAuditOnce(env, {
      kind: 'p9_deferred',
      sessionDate,
      symbols: deferredSymbols,
      side: 'sell',
      status: 'p9_deferred_prev_close',
      reason: 'p9_new_trigger_deferred_prev_close',
      detail: p9DeferredAuditDetail,
      source: mode === 'eod' ? 'run_eod_exit' : 'poll_intraday_stop_loss',
    })
  }

  if (mode === 'eod') {
    const { writeAuditEntry } = await import('./riskAudit')
    await writeAuditEntry(databaseForDataDomain(env, 'execution'), {
      triggerEvent: 'eod_exit',
      decision: deRiskEvidenceMissing
        ? 'deferred'
        : deRiskPlan?.required
          ? 'adjusted'
          : effectivePortfolioRisk.halt ? 'halt' : 'executed',
      riskState: effectivePortfolioRisk,
    }, params.executionRouting, auditOptions)
  } else if (p9Triggered || p9StatePresent || deRiskPlan?.required || deRiskOpeningGraceDeferred) {
    const { writeAuditEntry } = await import('./riskAudit')
    await writeAuditEntry(databaseForDataDomain(env, 'execution'), {
      triggerEvent: 'intraday_exit',
      decision: deRiskOpeningGraceDeferred
        ? 'deferred'
        : deRiskPlan?.required
          ? 'adjusted'
          : effectivePortfolioRisk.halt ? 'halt' : 'executed',
      side: 'sell',
      riskState: effectivePortfolioRisk,
    }, params.executionRouting, auditOptions)
  }

  return {
    effectivePriceMap,
    effectivePortfolioRisk,
    deRiskPlan,
    deRiskOrderingMode,
    deRiskOpeningGraceDeferred,
    rebuildDeRiskPlan,
    deRiskSymbols: new Set(Object.keys(deRiskPlan?.reductions ?? {})),
    deRiskEvidenceMissing,
    l4CurrentNav,
    p9Triggered,
    p9Latched,
    p9NewlyTriggered,
    lockedSymbols,
    substituteValuations,
    missingValuationSymbols,
    haltedResult,
    haltedQuotePositions,
    missingQuotePositions,
  }
}

/**
 * Card #1013 §H #5 + 12/28 SA #2: TWSE continuous matching runs 09:00–13:24:59.999
 * (13:25–13:30 is closing auction). Align live shadow with paper so 13:00–13:24
 * continuous-session exits classify as `'continuous'`, while `13:25+` stays `'close_window'`.
 */
export function resolveIntradaySellShadowPhase(nowMs = paperExecutionNow()) {
  const rawPhase = resolveTwEquitySessionPhase(new Date(nowMs))
  return rawPhase === 'close_window' && isPaperContinuousSession(nowMs) ? 'continuous' : rawPhase
}

export async function runEODExit(
  env: Bindings,
  options?: { onAuditAlert?: (alert: import('./riskAudit').RiskAuditAlertEvent) => void },
): Promise<void> {
  console.log('[EODExit] Starting...')
  const { freezeFlowRouting } = await import('./pgNativeRouting')
  let executionRouting: import('./pgNativeRouting').FlowRoutingContext | null = null
  let executionRoutingError: unknown = null
  try {
    executionRouting = await freezeFlowRouting(env, ['execution'])
  } catch (err) {
    // F8 (Wei 12/25 AQ「買停，賣照常」): missing/unreadable execution routing MUST NOT
    // block EOD exit or de-risk sells as long as holdings, prices, and sell-order state are readable.
    executionRoutingError = err
  }
  let cfg: TradingConfig
  try {
    cfg = await getTradingConfig(env.KV)
  } catch (err) {
    await sendDailyDedupedDiscordAlert(
      env,
      'trading_config_unreadable:eod_exit',
      '[TradingConfig/Alert] trading:config unreadable in runEODExit: buys and sells halted until KV recovers.',
    )
    throw err
  }

  const eodHoldingsSql =
    `SELECT symbol, shares, avg_cost, name, entry_price, entry_date,
            initial_stop, trailing_stop, highest_since_entry, stop_multiplier,
            tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json,
            (SELECT note FROM paper_orders po
              WHERE po.account_id=paper_positions.account_id
                AND po.symbol=paper_positions.symbol AND po.side='buy'
              ORDER BY po.id DESC LIMIT 1) AS entry_order_note
     FROM paper_positions WHERE account_id=? AND shares>0`
  let exitPositions: any[] | null = null
  try {
    const res = await paperDomainDatabase(env).prepare(eodHoldingsSql).bind(paperAccountId()).all<any>()
    exitPositions = res.results ?? []
  } catch (err) {
    // F8 precondition: unreadable holdings/sell-order state -> HALT, retry next cycle, immediate alert!
    await sendDiscordNotification(
      (env as any).DISCORD_WEBHOOK_URL,
      '[EODExit/F8] HALTED: holdings or sell-order state unreadable (cannot verify duplicate sell safety); retrying next cycle.',
    ).catch(() => {})
    throw new ExitPreconditionUnreadableError('holdings_unreadable', err)
  }

  if (!exitPositions || exitPositions.length === 0) {
    console.log('[EODExit] no open positions')
    return
  }

  const exitSymbols = exitPositions.map((p: any) => p.symbol)
  let exitQuoteMap: Map<string, IntradayOHLC>
  try {
    exitQuoteMap = await batchGetIntradayOHLC(exitSymbols, {
      SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
      PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
      requireBrokerQuote: true,
    })
  } catch (err) {
    await sendDiscordNotification(
      (env as any).DISCORD_WEBHOOK_URL,
      '[EODExit/F8] HALTED: market prices unreadable for open positions; retrying next cycle.',
    ).catch(() => {})
    throw new ExitPreconditionUnreadableError('prices_unreadable', err)
  }
  const exitQuoteFetchedAtMs = paperExecutionNow()
  const eodToday = new Date(exitQuoteFetchedAtMs + 8 * 3600_000).toISOString().slice(0, 10)
  const prevDay = await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV)
  const exitAtrMap = await batchGetAtrByDomain(env, exitSymbols)
  const cb = await checkCircuitBreakersForDomains(env, cfg, env.KV)
  const eodApplicableL4Plan = await loadApplicableL4PlanForExit(env, cfg, prevDay)
  const eodRiskEval = await evaluatePortfolioExitRisk(env, {
    mode: 'eod',
    sessionDate: eodToday,
    positions: exitPositions,
    quoteMap: exitQuoteMap,
    cfg,
    baseRisk: cb,
    prevTradingDay: prevDay,
    executionRouting,
    executionRoutingError,
    onAuditAlert: options?.onAuditAlert,
    applicableL4Plan: eodApplicableL4Plan,
  })
  const eodHaltedRes = eodRiskEval.haltedResult
  const eodHaltedMap = eodHaltedRes.halted
  const eodHaltedSymbols = new Set<string>(eodHaltedMap.keys())
  const eodEffectiveRisk = eodRiskEval.effectivePortfolioRisk
  const eodDeRiskPlan = eodRiskEval.deRiskPlan
  const eodDeRiskSymbols = eodRiskEval.deRiskSymbols

  const sellRecMap = new Map<string, any>()
  if (exitSymbols.length > 0) {
    const placeholders = exitSymbols.map(() => '?').join(',')
    const { results: sellRecs } = await databaseForDataDomain(env, 'core').prepare(`
      SELECT symbol, signal, confidence FROM daily_recommendations
      WHERE date=? AND symbol IN (${placeholders})
        AND signal IN ('SELL','STRONG_SELL') AND confidence >= ?
    `).bind(prevDay, ...exitSymbols, cb.sellConfThreshold).all<any>()
    for (const r of sellRecs ?? []) sellRecMap.set(r.symbol, r)
  }

  const evaluateSwingExit=swingExitEvaluator(env,exitPositions,eodToday,cfg)
  const failedSymbols: string[] = []
  const failureAlerts: Promise<boolean>[] = []
  const pass2RetryPositions: any[] = []
  // Broker quotes carry no reference price; the pass-2 refresh needs the last close to know the limit-down price.
  let pass2PrevCloses: Awaited<ReturnType<typeof loadPreviousMarketCloseBySymbols>> = new Map()
  const runEodExitForPosition = async (pos: any, pass: 1 | 2): Promise<void> => {
    let sold = false
    try {
    const haltedRecord = eodHaltedMap.get(pos.symbol) ?? eodHaltedRes.confirmedHaltMeta.get(pos.symbol)
    if (haltedRecord) {
      await recordHaltedHoldingNoOrderEventOnce(env, {
        tradeDate: eodToday,
        symbol: pos.symbol,
        haltedRecord,
        source: 'run_eod_exit',
        skippedPaths: ['eod_exit', 'eod_derisk'],
      })
      return
    }
    const quote = exitQuoteMap.get(pos.symbol)
    if (!quote) return
    const currentPrice = quote.last

    const atr14 = exitAtrMap.get(pos.symbol) ?? currentPrice * cfg.exit.fallbackAtrPct
    let decision = await evaluateSwingExit(pos,currentPrice,{
      riskSellPending: eodDeRiskSymbols.has(String(pos.symbol)),
      ...(pass === 1 ? { lockTimeoutMs: DEFAULT_SELL_PASS1_LOCK_TIMEOUT_MS, maxRetries: 0 } : {}),
    }) ?? checkExitConditions(
      pos,
      currentPrice,
      atr14,
      sellRecMap.has(pos.symbol),
      true,
      cfg,
      resolveSltpForRegime(cfg, await getCurrentSltpRegime(env.KV)),
    )
    if (eodDeRiskSymbols.has(String(pos.symbol)) && decision.action !== 'full_sell') {
      decision = buildPortfolioDeRiskExitDecision({
        shares: Number(pos.shares),
        sellShares: eodDeRiskPlan!.reductions[String(pos.symbol)],
        risk: eodEffectiveRisk,
        plan: eodDeRiskPlan!,
        p9Triggered: eodRiskEval.p9Triggered,
        substituteValuations: eodRiskEval.substituteValuations,
        unvaluedMissingSymbols: eodRiskEval.missingValuationSymbols,
      })
    }

    const positionTakeProfit = preparePositionTakeProfit({ lifecycle: pos.trade_lifecycle_json,
      entryDate: String(pos.entry_date), tp1Hit: Boolean(pos.tp1_hit),
      positionShares: Number(pos.shares), decision })
    decision = positionTakeProfit.decision

    if (decision.action !== 'hold' && !isPaperContinuousSession()) {
      // Pass 1 started in session and could not get the lock: running out of time is a failed sell.
      if (pass === 2) throw new Error('paper_outside_continuous_session')
      await recordPaperExecutionEvent(env, {
        tradeDate: eodToday, symbol: pos.symbol, side: 'sell', eventType: 'paper_order',
        status: 'pending', reason: 'paper_outside_continuous_session',
        detail: { exit_reason: decision.reason, shares: pos.shares }, source: 'eod_exit',
      })
      return
    }
    let dayTradeSell = false
    if (pos.entry_date === eodToday && decision.action !== 'hold') {
      const exitIntentKind = decision.exitIntentKind ?? 'risk_stop'
      const dtCheck = await isDayTradeAllowed(pos.symbol, pos.shares, exitIntentKind, env.KV)
      if (!dtCheck.allowed) {
        console.log(`[EODExit] daytrade blocked ${pos.symbol}: ${dtCheck.reason}`)
        await recordPaperExecutionEvent(env, {
          tradeDate: eodToday,
          symbol: pos.symbol,
          side: 'sell',
          eventType: 'paper_order',
          status: 'blocked',
          reason: dtCheck.reason,
          detail: { shares: pos.shares, exit_reason: decision.reason, exit_intent_kind: exitIntentKind },
          source: 'run_eod_exit',
        })
        return
      }
      console.log(`[EODExit] daytrade sell ${pos.symbol}: ${dtCheck.reason}`)
      dayTradeSell = true
    }

    if (decision.action === 'full_sell') {
      const shares = pos.shares
      if (Math.max(0, Math.floor(Number(shares))) % 1000 !== 0) {
        await recordPaperExecutionEvent(env, {
          tradeDate: eodToday,
          symbol: pos.symbol,
          side: 'sell',
          eventType: 'paper_order',
          status: 'pending',
          reason: 'tw_equity_odd_lot_book_required',
          detail: { shares, exit_reason: decision.reason },
          source: 'eod_exit',
        })
        return
      }
      const entryPx = pos.entry_price ?? pos.avg_cost
      const daysHeld = pos.entry_date ? Math.round((paperExecutionNow() - new Date(pos.entry_date).getTime()) / 86400000) : null
      const computeEodFullSell = (activeQuote: IntradayOHLC) => {
        const sf = resolveExitSellFill(activeQuote, resolveFillSlippageTicks(cfg))
        if (!sf.fillable || sf.price == null) return { fillable: false as const, sellFill: sf }
        const fp = sf.price
        const intent = buildPaperSellOrderIntent({
          tradeDate: eodToday,
          symbol: pos.symbol,
          shares,
          limitPrice: fp, // single-price model: fills at the protective limit
          quote: activeQuote,
          reason: decision.reason,
          strategyType: 'eod_exit',
        })
        const txVal = fp * shares
        const comm = calcCommission(txVal, cfg, shares)
        const txTax = calcTax(txVal, cfg, dayTradeSell)
        const proc = txVal - comm - txTax
        const note = buildSellOrderNote({
          reason: decision.reason,
          is_day_trade: dayTradeSell,
          entry_date: pos.entry_date,
          days_held: daysHeld,
          exit_intent_kind:decision.exitIntentKind,exit_category:exitCategory(decision),
          order_intent: intent,
          order_legs: intent.orderLegs,
        }, { entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: fp, shares, commission: comm, tax: txTax })
        return { fillable: true as const, sellFill: sf, fillPrice: fp, sellOrderIntent: intent, commission: comm, tax: txTax, proceeds: proc, sellNote: note }
      }
      const initialCalc = computeEodFullSell(quote)
      if (!initialCalc.fillable) {
        await recordPaperExecutionEvent(env, {
          tradeDate: eodToday,
          symbol: pos.symbol,
          side: 'sell',
          eventType: 'paper_order',
          status: 'skipped',
          reason: 'eod_sell_unfillable',
          detail: { shares, exit_reason: decision.reason, ...initialCalc.sellFill.detail },
          source: 'eod_exit',
        })
        return
      }
      let activeCalc = initialCalc
      const buildEodFullStatements = (c: typeof initialCalc) => [
        paperDomainDatabase(env).prepare('DELETE FROM paper_positions WHERE account_id=? AND symbol=?').bind(paperAccountId(), pos.symbol),
        paperDomainDatabase(env).prepare(`
          INSERT INTO paper_orders
            (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
          VALUES (?, ?, ?, 'sell', ?, ?, ?, ?, ?, 'eod_exit', ?, ?, ?)
        `).bind(
          paperAccountId(),
          pos.symbol,
          pos.name,
          shares,
          c.fillPrice,
          c.commission,
          c.tax,
          c.proceeds,
          sellRecMap.get(pos.symbol)?.signal ?? 'EXIT',
          sellRecMap.get(pos.symbol)?.confidence ?? null,
          c.sellNote,
        ),
      ]
      const proceeds = activeCalc.proceeds
      const orderId = await executePaperSellBatch(
        env,
        buildEodFullStatements(activeCalc),
        pos.symbol,
        proceeds,
        decision.reason==='swing_20_sessions'?Date.parse(eodToday+'T13:25:00+08:00'):undefined,
        {
          expectedShares: pos.shares,
          lockTimeoutMs: pass === 1 ? DEFAULT_SELL_PASS1_LOCK_TIMEOUT_MS : DEFAULT_LOCK_TIMEOUT_MS,
          maxRetries: pass === 1 ? 0 : DEFAULT_SELL_LOCK_MAX_RETRIES,
          isRetryPass: pass === 2,
          quoteFetchedAtMs: exitQuoteFetchedAtMs,
          refreshSellOnRetry: async () => {
            const { quote: freshQuote, noDepth } = await refreshSingleExitQuote(env, pos.symbol)
            const fallbackRef = quote.referencePrice ?? pass2PrevCloses.get(pos.symbol)?.close
            if (
              isConfirmedLimitDownNoBid(freshQuote, fallbackRef) ||
              isLimitDownNoDepth(noDepth, [freshQuote, quote], fallbackRef)
            ) {
              throw new PaperSellAbortError(PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR)
            }
            if (!freshQuote) return null
            const refreshedCalc = computeEodFullSell(freshQuote)
            if (!refreshedCalc.fillable) return null
            return {
              statements: buildEodFullStatements(refreshedCalc),
              proceeds: refreshedCalc.proceeds,
              apply: () => { activeCalc = refreshedCalc },
            }
          },
        },
      )

      sold = true
      await recordPaperExecutionEvent(env, {
        tradeDate: eodToday,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'filled',
        reason: 'eod_exit',
        detail: { shares, order_intent: activeCalc.sellOrderIntent, order_legs: activeCalc.sellOrderIntent.orderLegs, price: activeCalc.fillPrice, proceeds: activeCalc.proceeds, exit_reason: decision.reason, ...activeCalc.sellFill.detail },
        orderId,
        source: 'eod_exit',
      })
      const exitPnl = (activeCalc.fillPrice - entryPx) / entryPx
      console.log(`[EODExit] full sell ${pos.symbol} ${shares} @ ${activeCalc.fillPrice} entry=${entryPx} days=${daysHeld} pnl=${(exitPnl * 100).toFixed(1)}% ${decision.reason}`)
      void sendDiscordNotification(
        (env as any).DISCORD_WEBHOOK_URL,
        formatTradeNotification('sell', pos.symbol, pos.name, shares, activeCalc.fillPrice, `${decision.reason} | entry=${entryPx} held=${daysHeld}d`, exitPnl),
      )
      await runPostExitDiscipline(env, cfg, pos.symbol, decision.reason, 'full_sell', 'EODExit')
    } else if (decision.action === 'partial_sell' && decision.sellShares) {
      const sellShares = decision.sellShares
      const remainingShares = pos.shares - sellShares
      const entryPx = pos.entry_price ?? pos.avg_cost
      const partialTrailingStop = resolveEffectivePositionStop(pos, entryPx) ?? entryPx
      const tp1Fill = recordPositionTakeProfitFill(positionTakeProfit.progress, sellShares, pos.trade_lifecycle_json)
      const partialLifecycleJson = updateLifecycleTrailingStop(tp1Fill.lifecycleJson, cfg)
      const computeEodPartialSell = (activeQuote: IntradayOHLC) => {
        const sf = resolveExitSellFill(activeQuote, resolveFillSlippageTicks(cfg))
        if (!sf.fillable || sf.price == null) return { fillable: false as const, sellFill: sf }
        const fp = sf.price
        const intent = buildPaperSellOrderIntent({
          tradeDate: eodToday,
          symbol: pos.symbol,
          shares: sellShares,
          limitPrice: fp, // single-price model: fills at the protective limit
          quote: activeQuote,
          reason: decision.reason,
          strategyType: 'eod_tp1',
        })
        const txVal = fp * sellShares
        const comm = calcCommission(txVal, cfg, sellShares)
        const txTax = calcTax(txVal, cfg, dayTradeSell)
        const proc = txVal - comm - txTax
        const note = buildSellOrderNote({
          reason: decision.reason,
          is_day_trade: dayTradeSell,
          entry_date: pos.entry_date,
          days_held: pos.entry_date ? Math.round((paperExecutionNow() - new Date(pos.entry_date).getTime()) / 86400000) : null,
          exit_intent_kind:decision.exitIntentKind,exit_category:exitCategory(decision),
          order_intent: intent,
          order_legs: intent.orderLegs,
        }, { entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: fp, shares: sellShares, commission: comm, tax: txTax })
        return { fillable: true as const, sellFill: sf, fillPrice: fp, sellOrderIntent: intent, commission: comm, tax: txTax, proceeds: proc, sellNote: note }
      }
      const initialCalc = computeEodPartialSell(quote)
      if (!initialCalc.fillable) {
        await recordPaperExecutionEvent(env, {
          tradeDate: eodToday,
          symbol: pos.symbol,
          side: 'sell',
          eventType: 'paper_order',
          status: 'skipped',
          reason: 'eod_tp1_unfillable',
          detail: { shares: sellShares, exit_reason: decision.reason, ...initialCalc.sellFill.detail },
          source: 'eod_tp1',
        })
        return
      }
      let activeCalc = initialCalc
      const buildEodPartialStatements = (c: typeof initialCalc) => [
        paperDomainDatabase(env).prepare(`
          UPDATE paper_positions SET shares=?, tp1_hit=1,
            trailing_stop=CASE WHEN ? > COALESCE(trailing_stop, 0) THEN ? ELSE trailing_stop END,
            trade_lifecycle_json=COALESCE(?, trade_lifecycle_json),
            updated_at=datetime('now')
          WHERE account_id=? AND symbol=?
        `).bind(remainingShares, partialTrailingStop, partialTrailingStop, partialLifecycleJson, paperAccountId(), pos.symbol),
        paperDomainDatabase(env).prepare(`
          INSERT INTO paper_orders
            (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
          VALUES (?, ?, ?, 'sell', ?, ?, ?, ?, ?, 'eod_tp1', 'TP1', ?, ?)
        `).bind(paperAccountId(), pos.symbol, pos.name, sellShares, c.fillPrice, c.commission, c.tax, c.proceeds, null, c.sellNote),
      ]
      const proceeds = activeCalc.proceeds
      const orderId = await executePaperSellBatch(env, buildEodPartialStatements(activeCalc), pos.symbol, proceeds, undefined, {
        expectedShares: pos.shares,
        lockTimeoutMs: pass === 1 ? DEFAULT_SELL_PASS1_LOCK_TIMEOUT_MS : DEFAULT_LOCK_TIMEOUT_MS,
        maxRetries: pass === 1 ? 0 : DEFAULT_SELL_LOCK_MAX_RETRIES,
        isRetryPass: pass === 2,
        quoteFetchedAtMs: exitQuoteFetchedAtMs,
        refreshSellOnRetry: async () => {
          const { quote: freshQuote, noDepth } = await refreshSingleExitQuote(env, pos.symbol)
          const fallbackRef = quote.referencePrice ?? pass2PrevCloses.get(pos.symbol)?.close
          if (
            isConfirmedLimitDownNoBid(freshQuote, fallbackRef) ||
            isLimitDownNoDepth(noDepth, [freshQuote, quote], fallbackRef)
          ) {
            throw new PaperSellAbortError(PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR)
          }
          if (!freshQuote) return null
          const refreshedCalc = computeEodPartialSell(freshQuote)
          if (!refreshedCalc.fillable) return null
          return {
            statements: buildEodPartialStatements(refreshedCalc),
            proceeds: refreshedCalc.proceeds,
            apply: () => { activeCalc = refreshedCalc },
          }
        },
      })

      sold = true
      await recordPaperExecutionEvent(env, {
        tradeDate: eodToday,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'filled',
        reason: 'eod_tp1',
        detail: { shares: sellShares, order_intent: activeCalc.sellOrderIntent, order_legs: activeCalc.sellOrderIntent.orderLegs, remaining_shares: remainingShares, price: activeCalc.fillPrice, proceeds: activeCalc.proceeds, exit_reason: decision.reason, ...activeCalc.sellFill.detail },
        orderId,
        source: 'eod_tp1',
      })
      const tp1Pnl = (activeCalc.fillPrice - entryPx) / entryPx
      console.log(`[EODExit] TP1 ${pos.symbol} ${sellShares} @ ${activeCalc.fillPrice}`)
      void sendDiscordNotification(
        (env as any).DISCORD_WEBHOOK_URL,
        formatTradeNotification('sell', pos.symbol, pos.name, sellShares, activeCalc.fillPrice, `TP1 已觸發，剩餘 ${remainingShares} 股`, tp1Pnl),
      )
    } else if (decision.action === 'hold') {
      await persistExitPositionUpdate(env, eodToday, pos, decision, 'eod_exit_hold_update', cfg)
    }
    } catch (error) {
      // Card #957 Condition 1 + SPEC §4.1 #3/#4/#5: isolate per-symbol failures.
      // Pass 1 defers retryable lock timeouts (`55P03`/`40P01`, max 2s wait) to Pass 2 so one
      // stuck symbol NEVER delays remaining holdings.
      const msg = error instanceof Error ? error.message : String(error)
      if (/lease_lost|paper_execution_scope/i.test(msg)) throw error
      const isLockErr = isPgRetryableLockError(error)
      if (pass === 1 && isLockErr && !sold) {
        console.warn(`[EODExit/W3] pass 1 lock timeout for ${pos.symbol} (${msg}); deferring to pass 2 so other holdings proceed`)
        pass2RetryPositions.push(pos)
        return
      }
      const isSwingEvidenceErr = isSwingDailyEvidenceError(error)
      const alertMsg = isSwingEvidenceErr
        ? `[EODExit/W3] swing daily evidence failed for ${pos.symbol} (${isLockErr ? 'lock_timeout_exhausted' : 'holding_exception'}): ${msg}; continuing remaining holdings.`
        : `[EODExit/W3] sell failed for ${pos.symbol} (${sold ? 'sold_but_followup_failed' : isLockErr ? 'lock_timeout_exhausted' : 'holding_exception'}): ${msg}; continuing remaining holdings.`
      console.error(alertMsg)
      failedSymbols.push(pos.symbol)
      failureAlerts.push(
        isSwingEvidenceErr
          ? sendSwingEvidenceFailureDiscordAlertOnce(env, eodToday, pos.symbol, alertMsg)
          : sendSellFailureDiscordAlertOnce(env, eodToday, pos.symbol, alertMsg),
      ) // awaited after every sell
      await recordPaperExecutionEvent(env, {
        tradeDate: eodToday,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'error',
        reason: isLockErr ? 'eod_exit_lock_timeout_exhausted' : 'eod_exit_holding_exception',
        detail: { symbol: pos.symbol, error: msg, retryable_lock_error: isLockErr, pass },
        source: 'run_eod_exit',
      }).catch(() => {})
    }
  }
  // SPEC §4.1 #3: Pass 1 tries each symbol once (lock_timeout=2s); Pass 2 retries only lock-deferred symbols.
  for (const pos of exitPositions) await runEodExitForPosition(pos, 1)
  if (pass2RetryPositions.length) {
    pass2PrevCloses = await loadPreviousMarketCloseBySymbols(env, pass2RetryPositions.map((pos) => pos.symbol), eodToday)
      .catch((error) => {
        console.warn(`[EODExit/W3] previous close unavailable; limit-down cannot be confirmed on retry: ${error instanceof Error ? error.message : String(error)}`)
        return new Map()
      })
  }
  for (const pos of pass2RetryPositions) await runEodExitForPosition(pos, 2)
  await Promise.all(failureAlerts)

  const missingEodQuotes = exitSymbols.filter(symbol => {
    if (eodHaltedSymbols.has(symbol)) return false
    const quote = exitQuoteMap.get(symbol)
    return !quote || !Number.isFinite(quote.last) || quote.last <= 0
  })
  if (missingEodQuotes.length) {
    if (exitQuoteMap.size === 0) {
      // F2 (Card #953 CR r4): Alert at the existing missing-quote throw site (after eod_exit audit
      // is written, matching main, and compatible with PR #896 halted-holding filtering on rebase).
      await sendDiscordNotification(
        (env as any).DISCORD_WEBHOOK_URL,
        '[EODExit/F8] HALTED: zero broker quotes readable for open positions; no sell orders sent.',
      ).catch(() => {})
    }
    throw new Error('paper_eod_quote_coverage_incomplete:' + missingEodQuotes.join(','))
  }
  // Every other holding was tried; the task itself must still end as an error (card #957 contract).
  if (failedSymbols.length) throw new Error('paper_eod_exit_incomplete:' + failedSymbols.join(','))
  console.log('[EODExit] Done.')
}

export type IntradayStopLossPollResult = {
  status: 'healthy_empty' | 'ok' | 'partial'
  positions: number
  quoted: number
  missing_symbols: string[]
}

export async function pollIntradayStopLoss(
  env: Bindings,
  portfolioRisk?: CircuitBreakerState,
  flowRouting?: import('./pgNativeRouting').FlowRoutingContext | null,
  options?: {
    routingError?: unknown
    onAuditAlert?: (alert: import('./riskAudit').RiskAuditAlertEvent) => void
    /**
     * When true (passed by `runIntradayCheck`), if all non-halted holdings have no live quote
     * due to broker disconnect/outage (including dead-connection read-only odd-lot fallback quotes
     * where `effectivePriceMap.size > 0`), finish stop-loss / TP / P9 / NAV evaluation FIRST
     * ("賣照常") and then emit alert + throw `ExitPreconditionUnreadableError('prices_unreadable', 'broker_unreachable')`
     * so new buys halt ("停買").
     */
    haltOnBrokerDisconnect?: boolean
  },
): Promise<IntradayStopLossPollResult> {
  let executionRouting: import('./pgNativeRouting').FlowRoutingContext | null = flowRouting ?? null
  let executionRoutingError: unknown = options?.routingError ?? null
  if (flowRouting === undefined) {
    try {
      executionRouting = await (await import('./pgNativeRouting')).freezeFlowRouting(env, ['execution'])
    } catch (err) {
      // F8 (Wei 12/25 AQ「買停，賣照常」): missing/unreadable execution routing MUST NOT
      // block stop-loss or intraday de-risk sells when holdings, prices, and sell-order state are readable.
      executionRouting = null
      executionRoutingError = err
    }
  }
  let cfg: TradingConfig
  try {
    cfg = await getTradingConfig(env.KV)
  } catch (err) {
    await sendDailyDedupedDiscordAlert(
      env,
      'trading_config_unreadable:intraday_stop_loss',
      '[TradingConfig/Alert] trading:config unreadable in pollIntradayStopLoss: buys and sells halted until KV recovers.',
    )
    throw err
  }
  let effectivePortfolioRisk = portfolioRisk ?? await checkCircuitBreakersForDomains(env, cfg, env.KV)
  const stopLossHoldingsSql =
    `SELECT symbol, shares, avg_cost, name, entry_price, entry_date,
            initial_stop, trailing_stop, highest_since_entry, stop_multiplier,
            tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json,
            (SELECT note FROM paper_orders po
              WHERE po.account_id=paper_positions.account_id
                AND po.symbol=paper_positions.symbol AND po.side='buy'
              ORDER BY po.id DESC LIMIT 1) AS entry_order_note
     FROM paper_positions WHERE account_id=? AND shares>0`
  let positions: any[] | null = null
  try {
    const res = await paperDomainDatabase(env).prepare(stopLossHoldingsSql).bind(paperAccountId()).all<any>()
    positions = res.results ?? []
  } catch (err) {
    // F3 + F8 precondition: unreadable holdings or sell-order state -> HALT sells AND new buys, retry next cycle, alert!
    await sendDailyDedupedDiscordAlert(
      env,
      'stop_loss:holdings_unreadable',
      '[IntradayStopLoss/F8] HALTED: holdings or sell-order state unreadable (cannot verify duplicate sell safety); retrying next cycle.',
    )
    throw new ExitPreconditionUnreadableError('holdings_unreadable', err)
  }

  if (!positions || positions.length === 0) {
    return { status: 'healthy_empty', positions: 0, quoted: 0, missing_symbols: [] }
  }

  const symbols = positions.map((p: any) => p.symbol)
  const boardLotSymbols = positions
    .filter((p: any) => Math.max(0, Math.floor(Number(p.shares ?? 0))) >= 1000)
    .map((p: any) => p.symbol)
  const oddLotSymbols = positions
    .filter((p: any) => Math.max(0, Math.floor(Number(p.shares ?? 0))) % 1000 !== 0)
    .map((p: any) => p.symbol)
  // HOLDING-ODDLOT-503-DIAG-1130: the proxy's reason a holding has no broker quote (the orderbook 503 body, then the
  // monitoring tick fallback), per symbol. Diagnostics only: coverage and the fail-closed result are unchanged.
  const holdingQuoteDiagnostics = new Map<string, string[]>()
  const noteHoldingQuoteDiagnostic = (symbol: string, diagnostic: string) => {
    const seen = holdingQuoteDiagnostics.get(symbol) ?? []
    if (!seen.includes(diagnostic) && seen.length < 8) holdingQuoteDiagnostics.set(symbol, [...seen, diagnostic])
  }
  // PAPER-EXEC-FILL-GAP E3 / #710 T1 / board#816: one owner with the entry path. An exit never waits on a config error:
  // an invalid KV value (rejected at write by validateTradingConfig) falls back to the full default bundle and is logged.
  const executionQuoteAges = resolveExitExecutionQuoteMaxAgeMs(cfg)
  const executionMaxAgeMs = executionQuoteAges.book
  const exitSourceMaxAgeMs: AuthoritativeSourceMaxAgeMs = {
    boardLot: executionQuoteAges.l5Board,
    oddLot: executionQuoteAges.l5OddLot,
    oddLotConnectionAlive: executionQuoteAges.oddLotConnectionAlive,
    oddLotStaleBoardPriceMaxTicks: executionQuoteAges.oddLotStaleBoardPriceMaxTicks,
  }
  const quoteEnv = {
    SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
    PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
    requireBrokerQuote: true,
    oddLotBookMaxAgeMs: executionQuoteAges.l5OddLot,
    oddLotConnectionAliveMaxAgeMs: executionQuoteAges.oddLotConnectionAlive,
    oddLotStaleBoardPriceMaxTicks: executionQuoteAges.oddLotStaleBoardPriceMaxTicks,
    onOrderbookDiagnostic: noteHoldingQuoteDiagnostic,
    onMonitoringQuoteDiagnostic: noteHoldingQuoteDiagnostic,
  }
  let boardLotQuoteMap: Map<string, IntradayOHLC>
  let oddLotQuoteMap: Map<string, IntradayOHLC>
  try {
    ;[boardLotQuoteMap, oddLotQuoteMap] = await Promise.all([
      batchGetIntradayOHLC(boardLotSymbols, { ...quoteEnv, marketDataLotType: 'board_lot' }),
      batchGetIntradayOHLC(oddLotSymbols, { ...quoteEnv, marketDataLotType: 'odd_lot' }),
    ])
  } catch (err) {
    await sendDailyDedupedDiscordAlert(
      env,
      'stop_loss:prices_unreadable',
      '[IntradayStopLoss/F8] HALTED: broker prices unreadable for held positions; retrying next cycle.',
    )
    throw new ExitPreconditionUnreadableError('prices_unreadable', err)
  }
  const quoteMap = new Map<string, IntradayOHLC>()
  for (const pos of positions) {
    const shares = Math.max(0, Math.floor(Number(pos.shares ?? 0)))
    const quote = shares >= 1000 ? boardLotQuoteMap.get(pos.symbol) : oddLotQuoteMap.get(pos.symbol)
    if (quote) quoteMap.set(pos.symbol, quote)
  }
  const intradayToday = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const applicableL4Plan = await loadApplicableL4PlanForExit(env, cfg)
  let intradayForbiddenBuysPromise: Promise<Set<string>> | null = null
  const getIntradayForbiddenBuys = (): Promise<Set<string>> | undefined => {
    if (!applicableL4Plan) return undefined
    if (!intradayForbiddenBuysPromise) {
      intradayForbiddenBuysPromise = loadIntradayRotationForbiddenBuys(env, applicableL4Plan)
    }
    return intradayForbiddenBuysPromise
  }
  const preEvaluatedL4Decisions = new Map<string, ExitDecision | null>()
  // A.4: allocator sells credited up front, and earlier-failed ones that are retried before risk covers for them.
  const creditedAllocatorSells: Record<string, number> = {}
  const allocatorRetrySymbols = new Set<string>()
  const intradayRiskEval = await evaluatePortfolioExitRisk(env, {
    mode: 'intraday',
    sessionDate: intradayToday,
    positions,
    quoteMap,
    cfg,
    baseRisk: effectivePortfolioRisk,
    executionRouting,
    executionRoutingError,
    onAuditAlert: options?.onAuditAlert,
    applicableL4Plan,
    resolvePendingAllocatorSells: async (ctx) => {
      if (!ctx.applicableL4Plan || ctx.l4CurrentNav == null) return undefined
      const candidatePositions = positions.filter((pos: any) => {
        const sym = String(pos.symbol)
        const q = quoteMap.get(sym)
        return Boolean(q && Number.isFinite(q.last) && q.last > 0 && !ctx.lockedSymbols.has(sym))
      })
      if (candidatePositions.length === 0) return undefined
      const unreliableSymbols = await loadUnreliableAllocatorSellSymbolsToday(
        env,
        intradayToday,
        candidatePositions.map((pos: any) => String(pos.symbol)),
      )
      const holdDecision: ExitDecision = { action: 'hold', reason: 'derisk_allocator_precheck' }
      for (const pos of candidatePositions) {
        const sym = String(pos.symbol)
        const quote = quoteMap.get(sym)!
        let l4Decision: ExitDecision | null
        try {
          l4Decision = await evaluateL4ExitDecision(env, {
            tradeDate: intradayToday,
            symbol: sym,
            shares: Number(pos.shares),
            originalShares: Number(pos.original_shares),
            currentPrice: quote.last,
            l4CurrentNav: ctx.l4CurrentNav,
            applicableL4Plan: ctx.applicableL4Plan,
            riskDecision: null,
            positionDecision: holdDecision,
            positions,
            prices: ctx.effectivePriceMap,
            cfg,
            risk: ctx.effectivePortfolioRisk,
            forbiddenBuys: ctx.applicableL4Plan.sealed_execution?.exit_rules[sym]
              ? await getIntradayForbiddenBuys()
              : undefined,
          })
        } catch (error) {
          // One bad holding must not abort the poll (board#802): no credit here, the per-holding loop isolates it.
          // Global lease/scope errors are never swallowed.
          if (/lease_lost|paper_execution_scope/i.test(error instanceof Error ? error.message : String(error))) throw error
          console.warn(`[PortfolioRisk:intraday] allocator precheck failed for ${sym}; not credited:`, error)
          continue
        }
        preEvaluatedL4Decisions.set(sym, l4Decision)
        if (!l4Decision || l4Decision.action === 'hold') continue
        const plannedShares = l4Decision.action === 'full_sell'
          ? Number(pos.shares)
          : Number(l4Decision.sellShares ?? 0)
        if (plannedShares <= 0) continue
        if (unreliableSymbols.has(sym)) allocatorRetrySymbols.add(sym)
        else creditedAllocatorSells[sym] = plannedShares
      }
      return Object.keys(creditedAllocatorSells).length > 0 ? creditedAllocatorSells : undefined
    },
  })
  const confirmedHaltedMap = intradayRiskEval.haltedResult.halted
  const confirmedHaltedSymbols = new Set<string>(confirmedHaltedMap.keys())
  const haltedQuotePositions = intradayRiskEval.haltedQuotePositions
  const missingQuotePositions = intradayRiskEval.missingQuotePositions
  if (haltedQuotePositions.length > 0) {
    await Promise.all(haltedQuotePositions.map((pos: any) => recordHaltedHoldingNoOrderEventOnce(env, {
      tradeDate: intradayToday,
      symbol: String(pos.symbol),
      haltedRecord: confirmedHaltedMap.get(String(pos.symbol))!,
      source: 'poll_intraday_stop_loss',
      skippedPaths: ['intraday_stop_loss', 'intraday_l4_exit', 'intraday_p9_derisk'],
    })))
  }
  const effectivePriceMap = intradayRiskEval.effectivePriceMap
  const recordMissingHoldingQuote = async (pos: any): Promise<void> => {
    const shares = Math.max(0, Math.floor(Number(pos.shares ?? 0)))
    const recent = await paperDomainDatabase(env).prepare(`
      SELECT id FROM paper_execution_events
      WHERE account_id=? AND trade_date=? AND symbol=?
        AND event_type='s12_intraday_structure'
        AND reason='holding_authoritative_market_data_unavailable'
        AND created_at >= datetime('now', '-10 minutes')
      LIMIT 1
    `).bind(paperAccountId(), intradayToday, pos.symbol).first<{ id: number }>()
    if (recent) return
    const requiredLotType = shares >= 1000 ? 'board_lot' : 'odd_lot'
    const quoteDiagnostics = holdingQuoteDiagnostics.get(String(pos.symbol)) ?? []
    const parsed = quoteDiagnostics.map(orderbookDiagnosticFields)
    // The last orderbook answer for the lot the holding needs (the single-symbol retry follows the batch read).
    const book = [...parsed].reverse().find(fields => fields.lot_type === requiredLotType && !fields.status.startsWith('monitoring_'))
    const monitoring = [...parsed].reverse().find(fields => fields.status.startsWith('monitoring_'))
    await recordPaperExecutionEvent(env, {
      tradeDate: intradayToday,
      symbol: pos.symbol,
      side: 'sell',
      eventType: 's12_intraday_structure',
      status: 'blocked',
      reason: 'holding_authoritative_market_data_unavailable',
      detail: {
        stage: 'authoritative_holding_market_data',
        shares,
        required_lot_type: requiredLotType,
        broker_quote_required: true,
        contract_bypass_allowed: false,
        proxy_reason: book?.status ?? null,
        proxy_confirmation_mode: book?.confirmation_mode ?? null,
        monitoring_reason: monitoring?.status ?? null,
        quote_diagnostics: quoteDiagnostics,
      },
      source: 's12_holding_defense',
    })
  }
  const atrMap = await batchGetAtrByDomain(env, symbols)
  const isBrokerGatewayStatus = (status: string | undefined): boolean =>
    status === 'http_502' || status === 'http_504' || status === 'http_530'
  const isMonitoringUnreachableStatus = (status: string): boolean =>
    /^monitoring_(?:snapshots|quotes)_(?:fetch_failed|http_(?:502|503|504|530))$/.test(status)

  // R2 + SA Decision (Card #953 CR r6/r8) + SA Supplement (`stream_heartbeat_stale`) + board#816 odd-lot disconnect:
  // Check that NO quote in `quoteMap` has a live connection (`connectionAlive !== false`) so neither
  // a halted holding's last_close NOR a dead-connection read-only odd-lot board_trade_price
  // (`connectionAlive === false`) masks a broker outage.
  // Halt buys + alert ONLY when every non-halted missing holding hit broker disconnect
  // (`batch_fetch_failed` / `proxy_disconnected` / `stream_heartbeat_stale` / dead odd-lot connection)
  // or gateway outage (`http_502` / `http_504` / `http_530`, or unstructured `http_503` where monitoring
  // endpoints also failed with 502/503/504/530 or fetch error — keeping single-lot 503 while proxy
  // `/snapshots` & `/quotes` respond 200, `simtrade_active`, `simtrade_only`, `stale_depth` with alive
  // connection, zero quote, and missing-symbol responses on the prior-close buy path).
  const hasLiveHoldingQuote = [...quoteMap.values()].some((quote) => quote.connectionAlive !== false)
  const allBrokerDisconnected = !hasLiveHoldingQuote && missingQuotePositions.length > 0 && missingQuotePositions.every((pos: any) => {
    const shares = Math.max(0, Math.floor(Number(pos.shares ?? 0)))
    const requiredLotType = shares >= 1000 ? 'board_lot' : 'odd_lot'
    const parsed = (holdingQuoteDiagnostics.get(String(pos.symbol)) ?? []).map(orderbookDiagnosticFields)
    const book = [...parsed].reverse().find(fields => fields.lot_type === requiredLotType && !fields.status.startsWith('monitoring_'))
    if (
      book?.status === 'batch_fetch_failed'
      || book?.status === 'proxy_disconnected'
      || book?.status === 'stream_heartbeat_stale'
      || book?.confirmation_mode === 'proxy_disconnected'
      // A board-lot book turns heartbeat-stale after 10 s; the proxy's 60 s connection flag decides whether it is a disconnect.
      || (book?.confirmation_mode === 'stream_heartbeat_stale' && book?.odd_lot_connection_alive !== 'true')
      || book?.odd_lot_connection_alive === 'false'
      || isBrokerGatewayStatus(book?.status)
    ) {
      return true
    }
    if (book?.status === 'http_503') {
      const monitoring = parsed.filter(fields => fields.status.startsWith('monitoring_'))
      return monitoring.length === 0 || monitoring.every(fields => isMonitoringUnreachableStatus(fields.status))
    }
    return false
  })

  // Early-return ONLY when NO position has a usable price at all (do not short-circuit when positions
  // have dead-connection read-only prices, confirmed halted last closes, or resume-day valuation marks,
  // so stop-loss / TP / P9 evaluation still runs — board#816 CR r3 F1 & "賣照常").
  if (effectivePriceMap.size === 0) {
    await Promise.all(missingQuotePositions.map(recordMissingHoldingQuote))
    if (allBrokerDisconnected) {
      await sendDailyDedupedDiscordAlert(
        env,
        'stop_loss:zero_quotes',
        '[IntradayStopLoss/F8] HALTED: broker connection unreachable for held positions; retrying next cycle.',
      )
      throw new ExitPreconditionUnreadableError('prices_unreadable', 'broker_unreachable')
    }
    return {status:'partial',positions:positions.length,quoted:0,missing_symbols:missingQuotePositions.map((pos:any)=>String(pos.symbol))}
  }

  effectivePortfolioRisk = intradayRiskEval.effectivePortfolioRisk
  const l4CurrentNav = intradayRiskEval.l4CurrentNav
  let intradayDeRiskPlan = intradayRiskEval.deRiskPlan
  const p9Triggered = intradayRiskEval.p9Triggered
  let intradayDeRiskSymbols = intradayRiskEval.deRiskSymbols

  await Promise.allSettled(
    [...quoteMap].map(([symbol, quote]) => putIntradayPrice(env.KV, symbol, quote.last, undefined, {
      source: quote.source ?? 'shioaji',
      quoteTime: quote.quoteTime ?? null,
      referencePrice: quote.referencePrice,
    })),
  )

  const evaluateSwingExit=swingExitEvaluator(env,positions,intradayToday,cfg)
  const previousMarketCloseSell = await loadPreviousMarketCloseBySymbols(env, symbols, intradayToday)
  const prevCloseMapSell = new Map([...previousMarketCloseSell].map(([symbol, row]) => [symbol, row.close]))

  const failureAlerts: Promise<boolean>[] = []
  // A.4: an allocator sell that failed earlier today is not credited, so risk would cover it in full. When it fills on
  // this round's retry, both would sell. Try those first, then size the risk reductions on what actually filled.
  // SA 12/28: cross-round cumulative over-deleveraging (risk covers the shortfall on round 1 while the allocator sell
  // is unfillable, then the allocator sell succeeds on a later round) is intentionally accepted — that allocator sell
  // was already part of today's plan, and subsequent rounds recompute exposure from the updated holdings.
  const retryFirst = new Set(intradayDeRiskPlan?.required && !p9Triggered
    ? [...allocatorRetrySymbols].filter(symbol => !intradayDeRiskSymbols.has(symbol)) : [])
  const retryFilledShares: Record<string, number> = {}
  let rebuildAfterRetries = retryFirst.size > 0
  const orderedPositions = retryFirst.size === 0 ? positions : [
    ...positions.filter((pos: any) => retryFirst.has(String(pos.symbol))),
    ...positions.filter((pos: any) => !retryFirst.has(String(pos.symbol))),
  ]
  for (const pos of orderedPositions) {
    if (rebuildAfterRetries && !retryFirst.has(String(pos.symbol))) {
      rebuildAfterRetries = false
      if (Object.keys(retryFilledShares).length > 0 && intradayRiskEval.rebuildDeRiskPlan) {
        intradayDeRiskPlan = intradayRiskEval.rebuildDeRiskPlan({ ...creditedAllocatorSells, ...retryFilledShares })
        intradayDeRiskSymbols = new Set(Object.keys(intradayDeRiskPlan.reductions))
      }
    }
    let holdingStage = 'quote_lookup'
    try {
    if (confirmedHaltedSymbols.has(String(pos.symbol))) continue
    const quote = quoteMap.get(pos.symbol)
    if (!quote) continue
    const currentPrice = quote.last
    holdingStage = 'or15_advisory'

    const entryLifecycle = parseJsonObject(pos.trade_lifecycle_json)
    if (!readSwingState(pos.trade_lifecycle_json) && entryLifecycle?.entry?.source === 'or15_vwap_entry') {
      try {
        const minute = await loadCanonicalIntradayMinuteBars(env, pos.symbol, intradayToday)
        const advice = assessOr15VwapHolding(minute.bars, paperExecutionNow())
        if (advice) {
          // `+account_id` keeps the planner off idx_paper_execution_events_account_created: paper D1 has no
          // sqlite_stat1, and account 1 is the whole table (~337K rows per call on 2026-12-04). With it the
          // query searches the symbol index (106–717 rows for the 12/04 holdings). The CAST keeps a
          // string-bound account id matching, since `+` drops the column's INTEGER affinity.
          const latest = await paperDomainDatabase(env).prepare(`
            SELECT detail_json FROM paper_execution_events
             WHERE +account_id=CAST(? AS INTEGER) AND trade_date=? AND symbol=? AND source='or15_vwap_holding_v1'
             ORDER BY id DESC LIMIT 1
          `).bind(paperAccountId(), intradayToday, pos.symbol).first<{ detail_json: string | null }>()
          if (Number(parseJsonObject(latest?.detail_json)?.barCloseMs) !== advice.barCloseMs) {
            await recordPaperExecutionEvent(env, {
              tradeDate: intradayToday,
              symbol: pos.symbol,
              side: 'sell',
              eventType: 'intraday_technical_decision',
              status: 'advisory',
              reason: `or15_vwap_${advice.reason}`,
              detail: { owner: 'or15_vwap_holding_v1', ...advice,
                tp1: pos.tp1_price ?? null, tp2: pos.tp2_price ?? null,
                stop: pos.trailing_stop ?? pos.initial_stop ?? null,
                action: advice.reason === 'healthy_reclaim_hold' ? 'hold' : 'review_or_tighten_stop',
                automatic_exit: false, source: 'canonical_completed_1m' },
              source: 'or15_vwap_holding_v1',
            })
          }
        }
      } catch (error) {
        console.warn('[Or15Holding] advisory unavailable:', error)
      }
    }

    holdingStage = 'evaluate_exit'
    const atr14 = atrMap.get(pos.symbol) ?? currentPrice * cfg.exit.fallbackAtrPct
    let decision = await evaluateSwingExit(pos,currentPrice,{ riskSellPending: intradayDeRiskSymbols.has(String(pos.symbol)) }) ?? checkExitConditions(
      pos,
      currentPrice,
      atr14,
      false,
      false,
      cfg,
      resolveSltpForRegime(cfg, await getCurrentSltpRegime(env.KV)),
    )
    let riskDecision: ExitDecision | null = null
    if (intradayDeRiskSymbols.has(String(pos.symbol))) {
      riskDecision = buildPortfolioDeRiskExitDecision({
        shares: Number(pos.shares),
        sellShares: intradayDeRiskPlan!.reductions[String(pos.symbol)],
        risk: effectivePortfolioRisk,
        plan: intradayDeRiskPlan!,
        p9Triggered,
        substituteValuations: intradayRiskEval.substituteValuations,
        unvaluedMissingSymbols: intradayRiskEval.missingValuationSymbols,
      })
    }
    const positionTakeProfit = intradayDeRiskSymbols.has(String(pos.symbol))
      ? { decision, progress: null }
      : preparePositionTakeProfit({ lifecycle: pos.trade_lifecycle_json,
        entryDate: String(pos.entry_date), tp1Hit: Boolean(pos.tp1_hit),
        positionShares: Number(pos.shares), decision })
    decision = positionTakeProfit.decision
    holdingStage = 'l4_rotation_gate'
    const l4Decision = !riskDecision && decision.action !== 'full_sell' && preEvaluatedL4Decisions.has(String(pos.symbol))
      ? (preEvaluatedL4Decisions.get(String(pos.symbol)) ?? null)
      : await evaluateL4ExitDecision(env, {
        tradeDate: intradayToday, symbol: pos.symbol,
        shares: Number(pos.shares), originalShares: Number(pos.original_shares),
        currentPrice, l4CurrentNav, applicableL4Plan, riskDecision, positionDecision: decision,
        positions, prices: effectivePriceMap,
        cfg, risk: effectivePortfolioRisk,
        forbiddenBuys: applicableL4Plan?.sealed_execution?.exit_rules[pos.symbol] && !riskDecision && decision.action !== 'full_sell'
          ? await getIntradayForbiddenBuys()
          : undefined,
      })
    const exitResolution = resolvePositionExit({
      positionShares: Number(pos.shares), positionDecision: decision, l4Decision, riskDecision,
    })
    decision = exitResolution.decision

    if (decision.action !== 'hold') {
      const prevC = prevCloseMapSell.get(pos.symbol)
      if (prevC && prevC > 0) {
        const referencePrice = quote.referencePrice ?? prevC
        const priceBand = resolveTwEquityPriceBand(referencePrice)
        if (priceBand.limitDown != null && currentPrice <= priceBand.limitDown) {
          await recordPaperExecutionEvent(env, {
            tradeDate: intradayToday,
            symbol: pos.symbol,
            side: 'sell',
            eventType: 'paper_order',
            status: 'pending',
            reason: 'tw_equity_limit_down_unfilled',
            detail: { current_price: currentPrice, reference_price: referencePrice, limit_down: priceBand.limitDown },
            source: 'poll_intraday_stop_loss',
          })
          continue
        }
      }
    }

    if (decision.action !== 'hold' && !isPaperContinuousSession()) {
      await recordPendingExitAttempt(env, {
        tradeDate: intradayToday, symbol: pos.symbol, reason: 'paper_outside_continuous_session',
        intentKey: buildExitIntentKey({ accountId: paperAccountId(), symbol: pos.symbol,
          entryDate: pos.entry_date, shares: decision.sellShares ?? pos.shares,
          stopVersion: resolveEffectivePositionStop(pos, pos.entry_price ?? pos.avg_cost), action: decision.action }),
        detail: { exit_reason: decision.reason, shares: decision.sellShares ?? pos.shares }, source: 'intraday_exit',
      })
      continue
    }
    let dayTradeSell = false
    if (pos.entry_date === intradayToday && decision.action !== 'hold') {
      const exitIntentKind = decision.exitIntentKind ?? 'risk_stop'
      const dtCheck = await isDayTradeAllowed(pos.symbol, pos.shares, exitIntentKind, env.KV)
      if (!dtCheck.allowed) {
        if (paperExecutionDate().getUTCMinutes() % 10 === 0) {
          console.log(`[Intraday] daytrade blocked ${pos.symbol}: ${dtCheck.reason}`)
        }
        await recordPaperExecutionEvent(env, {
          tradeDate: intradayToday,
          symbol: pos.symbol,
          side: 'sell',
          eventType: 'paper_order',
          status: 'blocked',
          reason: dtCheck.reason,
          detail: { shares: pos.shares, exit_reason: decision.reason, exit_intent_kind: exitIntentKind },
          source: 'poll_intraday_stop_loss',
        })
        continue
      }
      dayTradeSell = true
    }

    if (decision.action === 'full_sell') {
      holdingStage = 'full_sell_books_and_fill'
      const requestedExitShares = pos.shares
      const exitIntentKey = buildExitIntentKey({
        accountId: paperAccountId(),
        symbol: pos.symbol,
        entryDate: pos.entry_date,
        shares: requestedExitShares,
        stopVersion: resolveEffectivePositionStop(pos, pos.entry_price ?? pos.avg_cost),
        action: decision.action,
      })
      const freshExecutionBooks = await fetchFreshPositionExitBooks(pos.symbol, requestedExitShares, quoteEnv)
      const executionSnapshotAtMs = paperExecutionNow()
      const sellFill = resolvePositionExitSellFill(requestedExitShares, freshExecutionBooks, {
        slippageTicks: resolveFillSlippageTicks(cfg),
        limitDown: resolveTwEquityPriceBand(Number((freshExecutionBooks.boardLot ?? freshExecutionBooks.oddLot)?.referencePrice
          ?? quote.referencePrice ?? prevCloseMapSell.get(pos.symbol) ?? 0)).limitDown,
        maxAgeMs: executionMaxAgeMs,
        sourceMaxAgeMs: exitSourceMaxAgeMs,
        nowMs: executionSnapshotAtMs,
      })
      if (!sellFill.fillable || sellFill.price == null || sellFill.limitPrice == null) {
        await recordPendingExitAttempt(env, {
          tradeDate: intradayToday,
          symbol: pos.symbol,
          reason: sellFill.reason,
          intentKey: exitIntentKey,
          detail: { shares: requestedExitShares, exit_reason: decision.reason, ...sellFill.detail },
          source: 'intraday_exit',
        })
        continue
      }
      const shares = Math.max(0, Math.floor(sellFill.filledShares ?? requestedExitShares))
      const remainingExitShares = Math.max(0, requestedExitShares - shares)
      const sellFillPrice = sellFill.price
      const executionQuote = freshExecutionBooks.boardLot ?? freshExecutionBooks.oddLot ?? quote
      const sellOrderIntent = buildPaperSellOrderIntent({
        tradeDate: intradayToday,
        symbol: pos.symbol,
        shares,
        limitPrice: sellFill.limitPrice,
        quote: executionQuote,
        reason: decision.reason,
        strategyType: 'intraday_exit',
      })
      const shadowReferencePrice = Number(executionQuote.referencePrice ?? quote.referencePrice ?? prevCloseMapSell.get(pos.symbol) ?? currentPrice)
      const shadowBand = resolveTwEquityPriceBand(shadowReferencePrice)
      const shadowPhase = resolveIntradaySellShadowPhase()
      holdingStage = 'full_sell_execution_shadow'
      const executionShadow = await runLiveExecutionShadow({
        env: env as any,
        intent: sellOrderIntent,
        snapshots: buildSellShadowSnapshots(
          shares,
          {
            boardLot: freshExecutionBooks.boardLot,
            oddLot: freshExecutionBooks.oddLot,
          },
          sellFill.legLimitPrices,
          executionMaxAgeMs,
          exitSourceMaxAgeMs,
        ),
        quoteMaxAgeMs: executionQuoteAges,
        referencePrice: shadowBand.referencePrice,
        limitUp: shadowBand.limitUp ?? 0,
        limitDown: shadowBand.limitDown ?? 0,
        marketSessionOpen: shadowPhase === 'continuous',
        tradingDayConfirmed: sellOrderIntent.tradeDate === intradayToday,
        marketPhase: shadowPhase,
        source: 'paper_intraday_full_exit_pre_fill',
      })
      if (executionShadow.guardBlocked) continue
      holdingStage = 'full_sell_pre_commit_recheck'
      const preCommit = await recheckL4RotationBeforeSell(env, {
        tradeDate: intradayToday,
        symbol: pos.symbol,
        shares: Number(pos.shares),
        originalShares: Number(pos.original_shares),
        sellShares: shares,
        currentPrice,
        l4CurrentNav,
        applicableL4Plan,
        decision,
        positions,
        prices: effectivePriceMap,
        cfg,
        risk: effectivePortfolioRisk,
        forbiddenBuys: applicableL4Plan ? await loadIntradayRotationForbiddenBuys(env, applicableL4Plan) : undefined,
      })
      if (!preCommit.proceed) continue
      const txValue = sellFillPrice * shares
      const commission = calcCommission(txValue, cfg, shares)
      const tax = calcTax(txValue, cfg, dayTradeSell)
      const proceeds = txValue - commission - tax
      const entryPx = pos.entry_price ?? pos.avg_cost
      const sellNote = buildSellOrderNote({
        execution_policy:readSwingState(pos.trade_lifecycle_json)?.policy ?? 'legacy',
        l4_rotation:rotationDecision(decision.reason,pos,currentPrice),
        reason: `[intraday] ${decision.reason} (mkt=${currentPrice}, limit=${sellFill.limitPrice} depth fill)`,
        exit_intent_kind:decision.exitIntentKind,exit_category:exitCategory(decision),
        is_day_trade: dayTradeSell,
        entry_date: pos.entry_date,
        order_intent: sellOrderIntent,
        order_legs: sellOrderIntent.orderLegs,
        fill_model: 'authoritative_depth_vwap',
      }, { entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: sellFillPrice, shares, commission, tax })

      const tp1Fill = recordPositionTakeProfitFill(positionTakeProfit.progress, shares, pos.trade_lifecycle_json)
      const satisfiedPositionTp1 = tp1Fill.complete
      const filledTrailingStop = satisfiedPositionTp1
        ? resolveEffectivePositionStop(pos, entryPx) ?? entryPx : Number(pos.trailing_stop ?? 0)
      const filledLifecycleJson = satisfiedPositionTp1
        ? updateLifecycleTrailingStop(tp1Fill.lifecycleJson, cfg) : tp1Fill.lifecycleJson
      holdingStage = 'full_sell_execute_batch'
      let activeSellFillPrice = sellFillPrice
      let activeCommission = commission
      let activeTax = tax
      let activeProceeds = proceeds
      let activeSellNote = sellNote
      const buildIntradayFullStatements = (fp: number, comm: number, txTax: number, proc: number, note: string) => [
        remainingExitShares === 0
          ? paperDomainDatabase(env).prepare('DELETE FROM paper_positions WHERE account_id=? AND symbol=?').bind(paperAccountId(), pos.symbol)
          : paperDomainDatabase(env).prepare(`UPDATE paper_positions SET shares=?, tp1_hit=?,
              trailing_stop=CASE WHEN ? > COALESCE(trailing_stop, 0) THEN ? ELSE trailing_stop END,
              trade_lifecycle_json=COALESCE(?, trade_lifecycle_json), updated_at=datetime('now')
              WHERE account_id=? AND symbol=?`)
            .bind(remainingExitShares, satisfiedPositionTp1 ? 1 : (pos.tp1_hit ?? 0),
              filledTrailingStop, filledTrailingStop, filledLifecycleJson, paperAccountId(), pos.symbol),
        paperDomainDatabase(env).prepare(`
          INSERT INTO paper_orders
            (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
          VALUES (?, ?, ?, 'sell', ?, ?, ?, ?, ?, 'intraday_exit', 'EXIT', ?, ?)
        `).bind(
          paperAccountId(),
          pos.symbol,
          pos.name,
          shares,
          fp,
          comm,
          txTax,
          proc,
          null,
          note,
        ),
      ]
      const orderId = await executePaperSellBatch(
        env,
        buildIntradayFullStatements(activeSellFillPrice, activeCommission, activeTax, activeProceeds, activeSellNote),
        pos.symbol,
        proceeds,
        preCommit.notAfterMs ?? (decision.reason==='swing_20_sessions'?Date.parse(intradayToday+'T13:25:00+08:00'):undefined),
        {
          expectedShares: pos.shares,
          quoteFetchedAtMs: executionSnapshotAtMs,
          refreshSellOnRetry: async () => {
            const refreshedBooks = await fetchFreshPositionExitBooks(pos.symbol, shares, quoteEnv)
            const fallbackRef = quote.referencePrice ?? prevCloseMapSell.get(pos.symbol)
            if (
              isConfirmedLimitDownNoBid(refreshedBooks.boardLot, fallbackRef) ||
              isConfirmedLimitDownNoBid(refreshedBooks.oddLot, fallbackRef) ||
              isLimitDownNoDepth(refreshedBooks.boardLotNoDepth, [freshExecutionBooks.boardLot, quote], fallbackRef) ||
              isLimitDownNoDepth(refreshedBooks.oddLotNoDepth, [freshExecutionBooks.oddLot, quote], fallbackRef)
            ) {
              throw new PaperSellAbortError(PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR)
            }
            const refreshedFill = completeExitRefillOrNull(resolvePositionExitSellFill(shares, refreshedBooks, {
              slippageTicks: resolveFillSlippageTicks(cfg),
              limitDown: resolveTwEquityPriceBand(Number((refreshedBooks.boardLot ?? refreshedBooks.oddLot)?.referencePrice
                ?? quote.referencePrice ?? prevCloseMapSell.get(pos.symbol) ?? 0)).limitDown,
              maxAgeMs: executionMaxAgeMs,
              sourceMaxAgeMs: exitSourceMaxAgeMs,
              nowMs: paperExecutionNow(),
            }), shares)
            if (!refreshedFill) return null
            const fp = refreshedFill.price
            const txVal = fp * shares
            const comm = calcCommission(txVal, cfg, shares)
            const txTax = calcTax(txVal, cfg, dayTradeSell)
            const proc = txVal - comm - txTax
            const note = buildSellOrderNote({
              execution_policy:readSwingState(pos.trade_lifecycle_json)?.policy ?? 'legacy',
              l4_rotation:rotationDecision(decision.reason,pos,currentPrice),
              reason: `[intraday] ${decision.reason} (mkt=${currentPrice}, limit=${refreshedFill.limitPrice} depth fill)`,
              exit_intent_kind:decision.exitIntentKind,exit_category:exitCategory(decision),
              is_day_trade: dayTradeSell,
              entry_date: pos.entry_date,
              order_intent: sellOrderIntent,
              order_legs: sellOrderIntent.orderLegs,
              fill_model: 'authoritative_depth_vwap',
            }, { entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: fp, shares, commission: comm, tax: txTax })
            return {
              statements: buildIntradayFullStatements(fp, comm, txTax, proc, note),
              proceeds: proc,
              apply: () => {
                activeSellFillPrice = fp
                activeCommission = comm
                activeTax = txTax
                activeProceeds = proc
                activeSellNote = note
              },
            }
          },
        },
      )
      if (retryFirst.has(String(pos.symbol))) retryFilledShares[String(pos.symbol)] = shares
      holdingStage = 'full_sell_post_exit_audit'

      await recordPaperExecutionEvent(env, {
        tradeDate: intradayToday,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: remainingExitShares === 0 ? 'filled' : 'partial',
        reason: remainingExitShares === 0 ? 'intraday_exit' : 'intraday_exit_partial_depth',
        detail: { shares, requested_shares: requestedExitShares, remaining_shares: remainingExitShares, exit_arbitration: exitResolution.evidence, exit_intent_key: exitIntentKey, order_intent: sellOrderIntent, order_legs: sellOrderIntent.orderLegs, fill_price: activeSellFillPrice, market_price: currentPrice, proceeds: activeProceeds, exit_reason: decision.reason, ...sellFill.detail },
        orderId,
        source: 'intraday_exit',
      })
      await resolvePendingExitIntent(env, {
        tradeDate: intradayToday,
        symbol: pos.symbol,
        intentKey: exitIntentKey,
        status: remainingExitShares === 0 ? 'filled' : 'partial',
        orderId,
      })
      console.warn(`[Intraday] full sell ${pos.symbol} ${shares} @ ${activeSellFillPrice} (mkt ${currentPrice}) ${decision.reason}`)
      const intradayPnl = calcRealizedPnlSnapshot({ entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: activeSellFillPrice, shares, commission: activeCommission, tax: activeTax }).realized_pnl_pct / 100
      void sendDiscordNotification(
        env.DISCORD_WEBHOOK_URL,
        formatTradeNotification('sell', pos.symbol, pos.name, shares, activeSellFillPrice, `盤中賣出: ${decision.reason}`, intradayPnl),
      )
      if (remainingExitShares === 0) {
        await runPostExitDiscipline(env, cfg, pos.symbol, decision.reason, 'full_sell', 'Intraday')
      }
    } else if (decision.action === 'partial_sell' && decision.sellShares) {
      holdingStage = 'partial_sell_books_and_fill'
      const requestedSellShares = Math.min(pos.shares, decision.sellShares)
      const exitIntentKey = buildExitIntentKey({
        accountId: paperAccountId(),
        symbol: pos.symbol,
        entryDate: pos.entry_date,
        shares: requestedSellShares,
        stopVersion: resolveEffectivePositionStop(pos, pos.entry_price ?? pos.avg_cost),
        action: decision.action,
      })
      const isL4Rebalance = decision.reason.startsWith('[L4Target]')
      const partialSource = isL4Rebalance ? 'intraday_l4_rebalance' : 'intraday_tp1'
      const freshExecutionBooks = await fetchFreshPositionExitBooks(pos.symbol, requestedSellShares, quoteEnv)
      const executionSnapshotAtMs = paperExecutionNow()
      const sellFill = resolvePositionExitSellFill(requestedSellShares, freshExecutionBooks, {
        slippageTicks: resolveFillSlippageTicks(cfg),
        limitDown: resolveTwEquityPriceBand(Number((freshExecutionBooks.boardLot ?? freshExecutionBooks.oddLot)?.referencePrice
          ?? quote.referencePrice ?? prevCloseMapSell.get(pos.symbol) ?? 0)).limitDown,
        maxAgeMs: executionMaxAgeMs,
        sourceMaxAgeMs: exitSourceMaxAgeMs,
        nowMs: executionSnapshotAtMs,
      })
      if (!sellFill.fillable || sellFill.price == null || sellFill.limitPrice == null) {
        await recordPendingExitAttempt(env, {
          tradeDate: intradayToday,
          symbol: pos.symbol,
          reason: sellFill.reason,
          intentKey: exitIntentKey,
          detail: { shares: requestedSellShares, exit_reason: decision.reason, ...sellFill.detail },
          source: partialSource,
        })
        continue
      }
      const sellShares = Math.max(0, Math.floor(sellFill.filledShares ?? requestedSellShares))
      if (sellShares <= 0) continue
      const tp1Complete = sellShares >= requestedSellShares
      const fillPrice = sellFill.price
      const executionQuote = freshExecutionBooks.boardLot ?? freshExecutionBooks.oddLot ?? quote
      const sellOrderIntent = buildPaperSellOrderIntent({
        tradeDate: intradayToday,
        symbol: pos.symbol,
        shares: sellShares,
        limitPrice: sellFill.limitPrice,
        quote: executionQuote,
        reason: decision.reason,
        strategyType: partialSource,
      })
      const shadowReferencePrice = Number(executionQuote.referencePrice ?? quote.referencePrice ?? prevCloseMapSell.get(pos.symbol) ?? currentPrice)
      const shadowBand = resolveTwEquityPriceBand(shadowReferencePrice)
      const shadowPhase = resolveIntradaySellShadowPhase()
      holdingStage = 'partial_sell_execution_shadow'
      const executionShadow = await runLiveExecutionShadow({
        env: env as any,
        intent: sellOrderIntent,
        snapshots: buildSellShadowSnapshots(
          sellShares,
          {
            boardLot: freshExecutionBooks.boardLot,
            oddLot: freshExecutionBooks.oddLot,
          },
          sellFill.legLimitPrices,
          executionMaxAgeMs,
          exitSourceMaxAgeMs,
        ),
        quoteMaxAgeMs: executionQuoteAges,
        referencePrice: shadowBand.referencePrice,
        limitUp: shadowBand.limitUp ?? 0,
        limitDown: shadowBand.limitDown ?? 0,
        marketSessionOpen: shadowPhase === 'continuous',
        tradingDayConfirmed: sellOrderIntent.tradeDate === intradayToday,
        marketPhase: shadowPhase,
        source: 'paper_intraday_partial_exit_pre_fill',
      })
      if (executionShadow.guardBlocked) continue
      holdingStage = 'partial_sell_pre_commit_recheck'
      const preCommit = await recheckL4RotationBeforeSell(env, {
        tradeDate: intradayToday,
        symbol: pos.symbol,
        shares: Number(pos.shares),
        originalShares: Number(pos.original_shares),
        sellShares,
        currentPrice,
        l4CurrentNav,
        applicableL4Plan,
        decision,
        positions,
        prices: effectivePriceMap,
        cfg,
        risk: effectivePortfolioRisk,
        forbiddenBuys: applicableL4Plan ? await loadIntradayRotationForbiddenBuys(env, applicableL4Plan) : undefined,
      })
      if (!preCommit.proceed) continue
      const txValue = fillPrice * sellShares
      const commission = calcCommission(txValue, cfg, sellShares)
      const tax = calcTax(txValue, cfg, dayTradeSell)
      const proceeds = txValue - commission - tax
      const remainingShares = pos.shares - sellShares
      const entryPx = pos.entry_price ?? pos.avg_cost
      const tp1Fill = recordPositionTakeProfitFill(positionTakeProfit.progress, sellShares, pos.trade_lifecycle_json)
      const satisfiedPositionTp1 = tp1Fill.complete
      const applyPositionLifecycle = satisfiedPositionTp1 || (!positionTakeProfit.progress && !isL4Rebalance)
      const partialTrailingStop = applyPositionLifecycle
        ? resolveEffectivePositionStop(pos, entryPx) ?? entryPx : Number(pos.trailing_stop ?? 0)
      const partialLifecycleJson = applyPositionLifecycle
        ? updateLifecycleTrailingStop(tp1Fill.lifecycleJson, cfg) : tp1Fill.lifecycleJson
      const sellNote = buildSellOrderNote({
        execution_policy:readSwingState(pos.trade_lifecycle_json)?.policy ?? 'legacy',
        l4_rotation:rotationDecision(decision.reason,pos,currentPrice),
        reason: `[intraday] ${decision.reason}`,
        exit_intent_kind:decision.exitIntentKind,exit_category:exitCategory(decision),
        is_day_trade: dayTradeSell,
        entry_date: pos.entry_date,
        order_intent: sellOrderIntent,
        order_legs: sellOrderIntent.orderLegs,
        // AUD-24: resolvePositionExitSellFill above is the authoritative depth VWAP (annotation only).
        fill_model: 'authoritative_depth_vwap',
      }, { entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: fillPrice, shares: sellShares, commission, tax })

      holdingStage = 'partial_sell_execute_batch'
      let activeFillPrice = fillPrice
      let activeCommission = commission
      let activeTax = tax
      let activeProceeds = proceeds
      let activeSellNote = sellNote
      const buildIntradayPartialStatements = (fp: number, comm: number, txTax: number, proc: number, note: string) => [
        paperDomainDatabase(env).prepare(`
          UPDATE paper_positions SET shares=?, tp1_hit=?,
            trailing_stop=CASE WHEN ? > COALESCE(trailing_stop, 0) THEN ? ELSE trailing_stop END,
            trade_lifecycle_json=COALESCE(?, trade_lifecycle_json),
            updated_at=datetime('now')
          WHERE account_id=? AND symbol=?
        `).bind(remainingShares, (!isL4Rebalance && tp1Complete) || satisfiedPositionTp1 ? 1 : (pos.tp1_hit ?? 0), partialTrailingStop, partialTrailingStop, partialLifecycleJson, paperAccountId(), pos.symbol),
        paperDomainDatabase(env).prepare(`
          INSERT INTO paper_orders
            (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
          VALUES (?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?, ?, ?)
        `).bind(
          paperAccountId(),
          pos.symbol,
          pos.name,
          sellShares,
          fp,
          comm,
          txTax,
          proc,
          partialSource,
          isL4Rebalance ? 'REBALANCE' : 'TP1',
          null,
          note,
        ),
      ]
      const orderId = await executePaperSellBatch(
        env,
        buildIntradayPartialStatements(activeFillPrice, activeCommission, activeTax, activeProceeds, activeSellNote),
        pos.symbol,
        proceeds,
        preCommit.notAfterMs,
        {
          expectedShares: pos.shares,
          quoteFetchedAtMs: executionSnapshotAtMs,
          refreshSellOnRetry: async () => {
            const refreshedBooks = await fetchFreshPositionExitBooks(pos.symbol, sellShares, quoteEnv)
            const fallbackRef = quote.referencePrice ?? prevCloseMapSell.get(pos.symbol)
            if (
              isConfirmedLimitDownNoBid(refreshedBooks.boardLot, fallbackRef) ||
              isConfirmedLimitDownNoBid(refreshedBooks.oddLot, fallbackRef) ||
              isLimitDownNoDepth(refreshedBooks.boardLotNoDepth, [freshExecutionBooks.boardLot, quote], fallbackRef) ||
              isLimitDownNoDepth(refreshedBooks.oddLotNoDepth, [freshExecutionBooks.oddLot, quote], fallbackRef)
            ) {
              throw new PaperSellAbortError(PAPER_SELL_LIMIT_DOWN_NO_BID_ERROR)
            }
            const refreshedFill = completeExitRefillOrNull(resolvePositionExitSellFill(sellShares, refreshedBooks, {
              slippageTicks: resolveFillSlippageTicks(cfg),
              limitDown: resolveTwEquityPriceBand(Number((refreshedBooks.boardLot ?? refreshedBooks.oddLot)?.referencePrice
                ?? quote.referencePrice ?? prevCloseMapSell.get(pos.symbol) ?? 0)).limitDown,
              maxAgeMs: executionMaxAgeMs,
              sourceMaxAgeMs: exitSourceMaxAgeMs,
              nowMs: paperExecutionNow(),
            }), sellShares)
            if (!refreshedFill) return null
            const fp = refreshedFill.price
            const txVal = fp * sellShares
            const comm = calcCommission(txVal, cfg, sellShares)
            const txTax = calcTax(txVal, cfg, dayTradeSell)
            const proc = txVal - comm - txTax
            const note = buildSellOrderNote({
              execution_policy:readSwingState(pos.trade_lifecycle_json)?.policy ?? 'legacy',
              l4_rotation:rotationDecision(decision.reason,pos,currentPrice),
              reason: `[intraday] ${decision.reason}`,
              exit_intent_kind:decision.exitIntentKind,exit_category:exitCategory(decision),
              is_day_trade: dayTradeSell,
              entry_date: pos.entry_date,
              order_intent: sellOrderIntent,
              order_legs: sellOrderIntent.orderLegs,
              fill_model: 'authoritative_depth_vwap',
            }, { entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: fp, shares: sellShares, commission: comm, tax: txTax })
            return {
              statements: buildIntradayPartialStatements(fp, comm, txTax, proc, note),
              proceeds: proc,
              apply: () => {
                activeFillPrice = fp
                activeCommission = comm
                activeTax = txTax
                activeProceeds = proc
                activeSellNote = note
              },
            }
          },
        },
      )
      if (retryFirst.has(String(pos.symbol))) retryFilledShares[String(pos.symbol)] = sellShares
      holdingStage = 'partial_sell_post_exit_audit'

      await recordPaperExecutionEvent(env, {
        tradeDate: intradayToday,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: tp1Complete ? 'filled' : 'partial',
        reason: tp1Complete ? partialSource : `${partialSource}_partial_depth`,
        detail: { shares: sellShares, requested_shares: requestedSellShares, exit_arbitration: exitResolution.evidence, exit_intent_key: exitIntentKey, order_intent: sellOrderIntent, order_legs: sellOrderIntent.orderLegs, remaining_shares: remainingShares, price: activeFillPrice, proceeds: activeProceeds, exit_reason: decision.reason, ...sellFill.detail },
        orderId,
        source: partialSource,
      })
      await resolvePendingExitIntent(env, {
        tradeDate: intradayToday,
        symbol: pos.symbol,
        intentKey: exitIntentKey,
        status: tp1Complete ? 'filled' : 'partial',
        orderId,
      })
      console.log(`[Intraday] ${partialSource} ${pos.symbol} ${sellShares} 股 @ ${activeFillPrice} | ${decision.reason}`)
      const tp1IntradayPnl = calcRealizedPnlSnapshot({ entryPrice: entryPx, costBasisPerShare: pos.avg_cost, exitPrice: activeFillPrice, shares: sellShares, commission: activeCommission, tax: activeTax }).realized_pnl_pct / 100
      void sendDiscordNotification(
        env.DISCORD_WEBHOOK_URL,
        formatTradeNotification('sell', pos.symbol, pos.name, sellShares, activeFillPrice, `${isL4Rebalance ? 'L4 目標減倉' : '盤中 TP1'}，剩餘 ${remainingShares} 股`, tp1IntradayPnl),
      )
    } else if (decision.action === 'hold') {
      holdingStage = 'hold_update'
      await persistExitPositionUpdate(env, intradayToday, pos, decision, 'intraday_exit_hold_update', cfg)
    }
    } catch (error) {
      // board#802 (v1.3 R0b, CR F2) + Card #957 Condition 1 (W3) + SPEC §4.1 #4: isolate per-holding
      // exceptions (lock OR non-lock), emit daily-deduped Discord alert (once/symbol/trading day),
      // and continue remaining holdings.
      const msg = error instanceof Error ? error.message : String(error)
      if (/lease_lost|paper_execution_scope/i.test(msg)) throw error
      const isLockErr = isPgRetryableLockError(error)
      const isSwingEvidenceErr = isSwingDailyEvidenceError(error)
      console.error(`[Intraday] holding exit exception for ${pos.symbol} at ${holdingStage}: ${msg}`)
      const alertMsg = isSwingEvidenceErr
        ? `[Intraday/W3] swing daily evidence failed for ${pos.symbol} at ${holdingStage}: ${msg}; continuing remaining holdings.`
        : isLockErr
          ? `[Intraday/W3] sell lock timeout exhausted for ${pos.symbol} at ${holdingStage}: ${msg}; continuing remaining holdings.`
          : `[Intraday/W3] sell failed for ${pos.symbol} at ${holdingStage} (holding_exception): ${msg}; continuing remaining holdings.`
      // A failed high-water-mark write is not a missed sell; it must not use up the symbol's one alert today.
      // Likewise, swing daily-evidence failures use a separate dedup key so they never consume the sell-failure alert.
      if (holdingStage !== 'hold_update') {
        failureAlerts.push(
          isSwingEvidenceErr
            ? sendSwingEvidenceFailureDiscordAlertOnce(env, intradayToday, pos.symbol, alertMsg)
            : sendSellFailureDiscordAlertOnce(env, intradayToday, pos.symbol, alertMsg),
        )
      }
      await recordPaperExecutionEvent(env, {
        tradeDate: intradayToday,
        symbol: pos.symbol,
        side: 'sell',
        eventType: 'paper_order',
        status: 'error',
        reason: isLockErr ? 'intraday_exit_lock_timeout_exhausted' : 'intraday_exit_holding_exception',
        detail: { symbol: pos.symbol, stage: holdingStage, error: msg, retryable_lock_error: isLockErr },
        source: 'poll_intraday_stop_loss',
      }).catch(() => {})
      continue
    }
  }
  await Promise.all(failureAlerts)

  if (missingQuotePositions.length > 0) {
    await Promise.all(missingQuotePositions.map(recordMissingHoldingQuote))
    console.warn(`[Intraday] partial holding quote coverage: missing=${missingQuotePositions.map((pos: any) => pos.symbol).join(',')}`)
  }

  const liveQuotedCount = positions.filter((pos: any) => {
    const quote = quoteMap.get(pos.symbol)
    return quote != null && quote.connectionAlive !== false
  }).length
  console.log(`[Intraday] checked ${positions.length} positions with ${quoteMap.size} quotes (live=${liveQuotedCount})`)
  if (allBrokerDisconnected && options?.haltOnBrokerDisconnect) {
    // Card #953 CR r8 + SA Supplement + board#816: stop-loss / TP / P9 / NAV finished above using
    // read-only fallback or halted marks ("賣照常"); now halt new buys + alert ("停買").
    await sendDailyDedupedDiscordAlert(
      env,
      'stop_loss:zero_quotes',
      '[IntradayStopLoss/F8] HALTED: broker connection unreachable for held positions; retrying next cycle.',
    )
    throw new ExitPreconditionUnreadableError('prices_unreadable', 'broker_unreachable')
  }
  return {
    status: missingQuotePositions.length > 0 ? 'partial' : 'ok',
    positions: positions.length,
    quoted: liveQuotedCount,
    missing_symbols: missingQuotePositions.map((pos: any) => String(pos.symbol)),
  }
}

/**
 * board#802 (v1.3 R0, CR F1): right before committing a conditional L4 rotation sell to D1,
 * re-run `checkL4RotationGate` rather than relying on a 1-2s book residual deadline.
 * - Non-conditional sells pass through with `decision.authorizationExpiresAtMs`.
 * - Conditional L4 rotation sells re-verify gate coverage; if recheck fails or no longer covers
 *   `sellShares`, emit an audit event and skip cleanly (`proceed: false`, never throw).
 */
export async function recheckL4RotationBeforeSell(
  env: Bindings,
  args: {
    tradeDate: string
    symbol: string
    shares: number
    originalShares: number
    sellShares: number
    currentPrice: number
    l4CurrentNav: number | null
    applicableL4Plan: L4PortfolioPlan | null
    decision: ExitDecision
    positions: any[]
    prices: Map<string, number>
    cfg: TradingConfig
    risk: CircuitBreakerState
    forbiddenBuys?: ReadonlySet<string>
    checkGate?: typeof checkL4RotationGate
    recordEvent?: typeof recordPaperExecutionEvent
  },
): Promise<{ proceed: boolean; notAfterMs?: number; reason?: string }> {
  const exitRule = args.applicableL4Plan?.sealed_execution?.exit_rules[args.symbol]
  if (
    !args.decision.reason.startsWith('[L4Target]')
    || !args.applicableL4Plan
    || !exitRule
    || exitRule.mode !== 'selected_ready_or_filled'
    || !(args.l4CurrentNav && args.l4CurrentNav > 0)
  ) {
    return { proceed: true, notAfterMs: args.decision.authorizationExpiresAtMs }
  }
  const runGate = args.checkGate ?? checkL4RotationGate
  const emitEvent = args.recordEvent ?? recordPaperExecutionEvent
  const forbiddenBuys = args.forbiddenBuys ?? await loadIntradayRotationForbiddenBuys(env, args.applicableL4Plan)
  const targetInput = {
    plan: args.applicableL4Plan,
    symbol: args.symbol,
    shares: args.shares,
    originalShares: args.originalShares,
    price: args.currentPrice,
    nav: args.l4CurrentNav,
    minTradeValue: args.cfg.position.minPositionValue ?? 30_000,
  }
  const requested = l4TargetExitShares({ ...targetInput, rotationSatisfied: true, rotationCoverage: 1 })
  let recheckGate: Awaited<ReturnType<typeof checkL4RotationGate>>
  try {
    recheckGate = await runGate(env, {
      plan: args.applicableL4Plan,
      symbol: args.symbol,
      reduceShares: requested,
      positions: args.positions,
      prices: args.prices,
      nav: args.l4CurrentNav,
      cfg: args.cfg,
      risk: args.risk,
      forbiddenBuys,
    })
  } catch (error) {
    const msg = error instanceof Error ? error.message : String(error)
    console.warn(`[L4Rotation] pre-commit gate recheck failed for ${args.symbol}: ${msg}`)
    await emitEvent(env, {
      tradeDate: args.tradeDate,
      symbol: args.symbol,
      side: 'sell',
      eventType: 'paper_order',
      status: 'pending',
      reason: 'l4_rotation_pre_commit_recheck_failed',
      source: 'l4_sealed_rotation_v1',
      detail: { plan_id: args.applicableL4Plan.plan_id, sell_shares: args.sellShares, error: msg },
    }).catch(() => {})
    return { proceed: false, reason: 'l4_rotation_pre_commit_recheck_failed' }
  }
  const allowedShares = l4TargetExitShares({
    ...targetInput,
    rotationSatisfied: recheckGate.satisfied,
    rotationCoverage: recheckGate.coverage,
  })
  if (allowedShares < args.sellShares) {
    await emitEvent(env, {
      tradeDate: args.tradeDate,
      symbol: args.symbol,
      side: 'sell',
      eventType: 'paper_order',
      status: 'pending',
      reason: 'l4_rotation_pre_commit_recheck_unsatisfied',
      source: 'l4_sealed_rotation_v1',
      detail: {
        plan_id: args.applicableL4Plan.plan_id,
        sell_shares: args.sellShares,
        allowed_shares: allowedShares,
        gate: recheckGate,
        coverage: recheckGate.coverage,
        pooled_enabled: recheckGate.pooled_enabled === true,
        pooled: recheckGate.pooled ?? [],
      },
    }).catch(() => {})
    return { proceed: false, reason: 'l4_rotation_pre_commit_recheck_unsatisfied' }
  }
  return { proceed: true, notAfterMs: recheckGate.validUntilMs }
}

export async function evaluateL4ExitDecision(
  env: Bindings,
  args: {
    tradeDate: string
    symbol: string
    shares: number
    originalShares: number
    currentPrice: number
    l4CurrentNav: number | null
    applicableL4Plan: L4PortfolioPlan | null
    riskDecision: ExitDecision | null
    positionDecision: ExitDecision
    positions: Array<{ symbol: string; shares: number; entry_date?: string }>
    prices: Map<string, number>
    cfg: TradingConfig
    risk: CircuitBreakerState
    forbiddenBuys?: ReadonlySet<string>
    checkGate?: typeof checkL4RotationGate
    recordEvent?: typeof recordPaperExecutionEvent
  },
): Promise<ExitDecision | null> {
  // Protective full exits never wait on allocator reconciliation.
  if (args.riskDecision || args.positionDecision.action === 'full_sell' || !args.applicableL4Plan || args.l4CurrentNav == null) {
    return null
  }
  const { applicableL4Plan, l4CurrentNav } = args
  const targetInput = {
    plan: applicableL4Plan, symbol: args.symbol,
    shares: args.shares, originalShares: args.originalShares, price: args.currentPrice, nav: l4CurrentNav,
    minTradeValue: args.cfg.position.minPositionValue ?? 30_000,
  }
  const requested = l4TargetExitShares({ ...targetInput, rotationSatisfied: true, rotationCoverage: 1 })
  const exitRule = applicableL4Plan.sealed_execution?.exit_rules[args.symbol]
  const runGate = args.checkGate ?? checkL4RotationGate
  const forbiddenBuys = requested > 0 && exitRule
    ? (args.forbiddenBuys ?? await loadIntradayRotationForbiddenBuys(env, applicableL4Plan))
    : undefined
  const gate = requested > 0 && exitRule
    ? await runGate(env, {
        plan: applicableL4Plan, symbol: args.symbol, reduceShares: requested,
        positions: args.positions, prices: args.prices, nav: l4CurrentNav, cfg: args.cfg, risk: args.risk,
        forbiddenBuys,
      }).catch(error => {
        console.warn('[L4Rotation] readiness unavailable; defer soft rotation', error)
        return { satisfied: false, coverage: 0, reason: 'readiness_unavailable', validUntilMs: undefined }
      })
    : { satisfied: true, coverage: 1, reason: 'legacy_unconditional', validUntilMs: undefined }
  const reduceShares = l4TargetExitShares({ ...targetInput, rotationSatisfied: gate.satisfied, rotationCoverage: gate.coverage })
  const forcedShares = exitRule?.release === 'proportional_v1'
    ? l4TargetExitShares({ ...targetInput, rotationSatisfied: false, rotationCoverage: 0 })
    : 0
  if (requested > 0 && exitRule && (!gate.satisfied || exitRule.mode === 'selected_ready_or_filled')) {
    const emitEvent = args.recordEvent ?? recordPaperExecutionEvent
    const bookTelemetry = summarizeRotationGateBookTelemetry('evidence' in gate ? gate.evidence : undefined)
    await emitEvent(env, {
      tradeDate: args.tradeDate, symbol: args.symbol, side: 'sell', eventType: 'paper_order',
      status: gate.satisfied ? 'ready' : 'pending',
      reason: gate.satisfied ? 'l4_rotation_selected_leg_satisfied' : 'l4_rotation_waiting_selected_leg',
      source: 'l4_sealed_rotation_v1',
      detail: {
        plan_id: applicableL4Plan.plan_id, rule: exitRule,
        gate, coverage: gate.coverage, forced_shares: forcedShares, released_shares: reduceShares,
        weights_unchanged: reduceShares === 0,
        book_source: bookTelemetry.book_source,
        signal_book_source: bookTelemetry.signal_book_source,
        quote_age_ms: bookTelemetry.quote_age_ms,
        skip_stage: bookTelemetry.skip_stage,
        pooled_enabled: 'pooled_enabled' in gate ? gate.pooled_enabled === true : false,
        pooled: 'pooled' in gate && Array.isArray(gate.pooled) ? gate.pooled : [],
      },
    }).catch(error => console.warn('[L4Rotation] telemetry unavailable', error))
  }
  if (reduceShares <= 0) return null
  return {
    action: reduceShares === args.shares ? 'full_sell' : 'partial_sell',
    sellShares: reduceShares, exitIntentKind: 'model_exit',
    authorizationExpiresAtMs: gate.validUntilMs,
    reason: `[L4Target] plan=${applicableL4Plan.plan_id};target=${applicableL4Plan.execution_review?.weights[args.symbol] ?? applicableL4Plan.weights[args.symbol]}`,
  }
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants, builders & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG exit transaction mutating `paper.paper_positions` or `paper.paper_orders` MUST:
//   1. Execute `PAPER_EXIT_LOCK_TIMEOUT_PG_SQL` and `PAPER_EXIT_HEAD_FOR_UPDATE_PG_SQL` as
//      standalone first statements inside the same PG transaction.
//   2. Fail closed and abort if `PAPER_EXIT_HEAD_FOR_UPDATE_PG_SQL` returns 0 rows.
//   3. Re-read holdings (`PAPER_EXIT_POSITIONS_WITH_ENTRY_NOTE_PG_SQL`) INSIDE the locked transaction
//      AFTER acquiring `FOR UPDATE` (buy-halt / sell-continues invariant preserved).
//   4. A lock wait must never drop a sell. On SQLSTATE 55P03 (5s lock timeout) or 40P01 (deadlock): ROLLBACK,
//      then retry the whole transaction for the same symbol from step 1 (re-reading holdings), at least twice
//      while the sell window is open. If it still fails: record the error event, alert, CONTINUE with the next
//      symbol, and raise only after the loop. `forceDayTradeClose` and `runEODExit` have no per-symbol
//      try/catch today, so the PG wiring must add it; `pollIntradayStopLoss` already isolates each holding
//      and evaluates it again on the next poll.
// The three pending exit-event UPDATEs keep `status = 'pending'` on the UPDATE target row (no CTE), so an
// event that was filled/superseded while the statement waited is not overwritten.
export const PAPER_EXIT_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_EXIT_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PAPER_EXIT_UPDATE_POSITION_TRAIL_PG_SQL = `UPDATE paper.paper_positions
  SET trailing_stop = $1,
      highest_since_entry = $2,
      tp2_price = $3,
      trade_lifecycle_json = COALESCE($4, trade_lifecycle_json),
      updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE account_id = $5 AND symbol = $6`

export const PAPER_EXIT_SUPERSEDE_PENDING_BY_NEW_STOP_PG_SQL = `UPDATE paper.paper_execution_events
  SET status = 'superseded',
      reason = 'exit_intent_superseded_by_new_stop_version',
      detail_json = (detail_json::jsonb || jsonb_build_object(
        'resolved_at', $1::text,
        'resolution_status', 'superseded',
        'superseded_by_exit_intent_key', $2::text
      ))::text
  WHERE trade_date = $3 AND symbol = $4 AND side = 'sell'
    AND event_type = 'paper_order' AND status = 'pending'
    AND source IN ('intraday_exit', 'intraday_tp1', 'intraday_l4_rebalance')
    AND CASE WHEN sv_compat.json_valid(detail_json) THEN detail_json::jsonb ->> 'exit_intent_key' END <> $5`

export const PAPER_EXIT_FIND_PENDING_INTENT_PG_SQL =
  'SELECT id, detail_json FROM paper.paper_execution_events ' +
  "WHERE trade_date = $1 AND symbol = $2 AND side = 'sell' AND event_type = 'paper_order' " +
  "AND status = 'pending' AND sv_compat.json_extract(detail_json, '$.exit_intent_key') = $3 " +
  'ORDER BY id DESC LIMIT 1'

export const PAPER_EXIT_UPDATE_PENDING_INTENT_PG_SQL =
  "UPDATE paper.paper_execution_events SET reason = $1, detail_json = $2, source = $3 WHERE id = $4 AND status = 'pending'"

export const PAPER_EXIT_RESOLVE_PENDING_INTENT_PG_SQL = `UPDATE paper.paper_execution_events
  SET status = $1,
      reason = $2,
      order_id = $3,
      detail_json = (detail_json::jsonb || jsonb_build_object(
        'resolved_at', $4::text,
        'resolution_status', $5::text,
        'resolution_order_id', $6::bigint
      ))::text
  WHERE trade_date = $7 AND symbol = $8 AND side = 'sell'
    AND event_type = 'paper_order' AND status = 'pending'
    AND CASE WHEN sv_compat.json_valid(detail_json) THEN detail_json::jsonb ->> 'exit_intent_key' END = $9`

export const PAPER_EXIT_SUPERSEDE_PENDING_BY_RESOLUTION_PG_SQL = `UPDATE paper.paper_execution_events
  SET status = 'superseded',
      reason = 'exit_intent_superseded_by_position_resolution',
      detail_json = (detail_json::jsonb || jsonb_build_object(
        'resolved_at', $1::text,
        'resolution_status', 'superseded',
        'superseded_by_exit_intent_key', $2::text
      ))::text
  WHERE trade_date = $3 AND symbol = $4 AND side = 'sell'
    AND event_type = 'paper_order' AND status = 'pending'
    AND source IN ('intraday_exit', 'intraday_tp1', 'intraday_l4_rebalance')
    AND CASE WHEN sv_compat.json_valid(detail_json) THEN detail_json::jsonb ->> 'exit_intent_key' END <> $5`

export const PAPER_EXIT_DAYTRADE_POSITIONS_PG_SQL =
  'SELECT * FROM paper.paper_positions WHERE account_id = $1 AND shares > 0 AND entry_date = $2'

export const PAPER_EXIT_DELETE_POSITION_PG_SQL =
  'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2'

export const PAPER_EXIT_INSERT_DAYTRADE_SELL_ORDER_PG_SQL = `INSERT INTO paper.paper_orders
  (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
  VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, 'daytrade_force_close', 'EXIT', $9, $10)`

export const PAPER_EXIT_POSITIONS_WITH_ENTRY_NOTE_PG_SQL = `SELECT
    symbol, shares, avg_cost, name, entry_price, entry_date, initial_stop, trailing_stop,
    highest_since_entry, stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares,
    trade_lifecycle_json,
    (SELECT note FROM paper.paper_orders po
      WHERE po.account_id = paper_positions.account_id
        AND po.symbol = paper_positions.symbol
        AND po.side = 'buy'
      ORDER BY po.id DESC
      LIMIT 1) AS entry_order_note
  FROM paper.paper_positions
  WHERE account_id = $1 AND shares > 0`

export const PAPER_EXIT_ACCOUNT_CASH_PG_SQL =
  'SELECT cash FROM paper.paper_accounts WHERE id = $1'

export function buildPaperExitSellRecommendationsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const params = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  const confParam = `$${symbolCount + 2}`
  return `SELECT symbol, signal, confidence FROM core.daily_recommendations
    WHERE date = $1 AND symbol IN (${params}) AND signal IN ('SELL', 'STRONG_SELL') AND confidence >= ${confParam}`
}

export function buildPaperExitUnreliableAllocatorSellSymbolsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const params = Array.from({ length: symbolCount }, (_, i) => `$${i + 3}`).join(', ')
  return `SELECT DISTINCT symbol FROM paper.paper_execution_events
    WHERE account_id = CAST($1 AS BIGINT) AND trade_date = $2 AND side = 'sell' AND symbol IN (${params})
      AND (
        (event_type = 'paper_order' AND status IN ('pending', 'skipped', 'partial', 'blocked', 'error')
          AND COALESCE(reason, '') != 'l4_rotation_waiting_selected_leg')
        OR (event_type = 'live_execution_shadow' AND status NOT IN ('pass', 'partial'))
      )`
}

export const PAPER_EXIT_INSERT_EOD_SELL_ORDER_PG_SQL = `INSERT INTO paper.paper_orders
  (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
  VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, 'eod_exit', $9, $10, $11)`

export const PAPER_EXIT_UPDATE_POSITION_EOD_TP1_PG_SQL = `UPDATE paper.paper_positions
  SET shares = $1,
      tp1_hit = 1,
      trailing_stop = CASE WHEN $2 > COALESCE(trailing_stop, 0) THEN $3 ELSE trailing_stop END,
      trade_lifecycle_json = COALESCE($4, trade_lifecycle_json),
      updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE account_id = $5 AND symbol = $6`

export const PAPER_EXIT_INSERT_EOD_TP1_SELL_ORDER_PG_SQL = `INSERT INTO paper.paper_orders
  (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
  VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, 'eod_tp1', 'TP1', $9, $10)`

export const PAPER_EXIT_RECENT_QUOTE_UNAVAILABLE_EVENT_PG_SQL =
  'SELECT id FROM paper.paper_execution_events ' +
  "WHERE account_id = $1 AND trade_date = $2 AND symbol = $3 AND event_type = 's12_intraday_structure' " +
  "AND reason = 'holding_authoritative_market_data_unavailable' " +
  "AND created_at >= to_char((statement_timestamp() AT TIME ZONE 'UTC') - INTERVAL '10 minutes', 'YYYY-MM-DD HH24:MI:SS') " +
  'ORDER BY id ASC LIMIT 1'

export const PAPER_EXIT_LATEST_OR15_VWAP_HOLDING_EVENT_PG_SQL =
  'SELECT detail_json FROM paper.paper_execution_events ' +
  "WHERE account_id = CAST($1 AS BIGINT) AND trade_date = $2 AND symbol = $3 AND source = 'or15_vwap_holding_v1' " +
  'ORDER BY id DESC LIMIT 1'

export const PAPER_EXIT_UPDATE_POSITION_INTRADAY_PARTIAL_PG_SQL = `UPDATE paper.paper_positions
  SET shares = $1,
      tp1_hit = $2,
      trailing_stop = CASE WHEN $3 > COALESCE(trailing_stop, 0) THEN $4 ELSE trailing_stop END,
      trade_lifecycle_json = COALESCE($5, trade_lifecycle_json),
      updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
  WHERE account_id = $6 AND symbol = $7`

export const PAPER_EXIT_INSERT_INTRADAY_EXIT_SELL_ORDER_PG_SQL = `INSERT INTO paper.paper_orders
  (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
  VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, 'intraday_exit', 'EXIT', $9, $10)`

export const PAPER_EXIT_INSERT_GENERIC_SELL_ORDER_PG_SQL = `INSERT INTO paper.paper_orders
  (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
  VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, $9, $10, $11, $12)`
