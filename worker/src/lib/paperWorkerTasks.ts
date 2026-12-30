import { paperExecutionNow, paperAccountId, scopedPaperAccountId } from './paperExecutionScope'
import { executeContinuousPaperBatch, isPaperContinuousSession } from './paperContinuousExecution'
import type { Bindings } from '../types'
import { formatDailySummary, sendDiscordNotification } from './notify'
import { recordSellSettlement, getPrevTradingDay } from './paperMarketData'
import { batchGetClosingMarksByDomain, batchGetClosingPricesByDomain } from './paperMarketDomainData'
import { batchGetIntradayPrices, type IntradayOHLC } from './paperIntradayData'
import { getPostClosePriceMap, refreshOpenPositionPostClosePriceCache } from './paperIntradayPriceCache'
import { quoteBelongsToSession, sessionMarkDateIssues } from './paperValuationDate'
import { calcCommission, calcTax, resolveFillSlippageTicks, resolveMarketSellFill } from './paperTradeMath'
import { buildSellOrderNote } from './paperOrderAccounting'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { computePaperTotalValue, getUnsettledSettlementSummary, requireCompletePaperPositionValue } from './paperAccountValue'
import { buildStockVisionSellOrderIntent } from './stockvisionOrderIntent'
import { writeDailyExecutionPaperClosureArtifacts } from './dailyExecutionPaperLineage'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { outstandingCorporateEntitlements, corporateReceivableBounds } from './paperCorporateActions'
import { resolveSessionTwiiClose } from './paperTwiiMark'
import {
  recordHaltedHoldingNoOrderEventOnce,
  resolveConfirmedHaltedHoldings,
  toHaltedHoldingEvidence,
  type HaltedHoldingBlocker,
  type HaltedHoldingRecord,
} from './haltedHoldings'


export type DailySnapshotOptions = {
  date?: string
  allowUnpricedRights?: boolean
}

function snapshotDate(raw?: string): string {
  const value = String(raw ?? '').trim()
  if (/^\d{4}-\d{2}-\d{2}$/.test(value)) return value
  return new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
}

const YAHOO_POST_CLOSE_SOURCE = 'post_close_yahoo'
const TW_MARKET_CLOSE_SUFFIX = 'T13:30:00+08:00'

function quoteIsAtOrAfterMarketClose(quoteTime: unknown, session: string): boolean {
  if (!quoteBelongsToSession(quoteTime, session)) return false
  if (typeof quoteTime !== 'string') return false
  const trimmed = quoteTime.trim()
  if (!/^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}/.test(trimmed)) return false
  const isoLike = trimmed.replace(' ', 'T')
  const zoned = /(?:Z|[+-]\d{2}:?\d{2})$/i.test(isoLike) ? isoLike : `${isoLike}+08:00`
  const quoteMs = Date.parse(zoned)
  const closeMs = Date.parse(`${session}${TW_MARKET_CLOSE_SUFFIX}`)
  return Number.isFinite(quoteMs) && Number.isFinite(closeMs) && quoteMs >= closeMs
}

export async function runDailySnapshot(env: Bindings, options: DailySnapshotOptions = {}) {
  console.log('[Snapshot] Starting...')
  const today = snapshotDate(options.date)
  const paperDb = paperDomainDatabase(env)
  const weekday = new Date(today + 'T00:00:00Z').getUTCDay()
  const valuationSession = weekday === 0 || weekday === 6 || await env.KV.get(`holiday:${today}`)
    ? await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV, today) : today

  const updatedAcc = await paperDb.prepare('SELECT cash, initial_cash FROM paper_accounts WHERE id=?').bind(paperAccountId()).first<any>()
  if (!updatedAcc) throw new Error('paper_snapshot_account_missing')

  const { results: finalPos } = await paperDb.prepare(
    'SELECT symbol, shares FROM paper_positions WHERE account_id=? AND shares>0',
  ).bind(paperAccountId()).all<any>()

  const corporateRights = await outstandingCorporateEntitlements(paperDb, paperAccountId())
  const stockRights = corporateRights.filter(row => row.shares_due > 0 || row.kind === 'subscription').map(row => row.symbol)
  const finalSymbols = [...new Set([...(finalPos ?? []).map((p: any) => p.symbol), ...stockRights])]
  const postCloseRefresh = await refreshOpenPositionPostClosePriceCache(env, { tradeDate: valuationSession, additionalSymbols: stockRights })
  // Mark order: broker quote (populated only when refresh runs inside the broker quote window),
  // then the stock_prices exact session close, then the Yahoo fallback (used post-close only when
  // the exact close is not written yet).
  const markQuotes = new Map([...postCloseRefresh.prices].filter(([, snapshot]) => snapshot.source !== YAHOO_POST_CLOSE_SOURCE))
  const finalPriceMap = new Map<string, number>([...markQuotes].map(([symbol, snapshot]) => [symbol, snapshot.price]))
  const missingFinalSymbols = finalSymbols.filter((symbol: string) => !finalPriceMap.has(symbol))
  const eodMarks = await batchGetClosingMarksByDomain(env, missingFinalSymbols, valuationSession)
  for (const [symbol, mark] of eodMarks) finalPriceMap.set(symbol, mark.price)
  for (const [symbol, snapshot] of postCloseRefresh.prices) {
    if (finalPriceMap.has(symbol)) continue
    finalPriceMap.set(symbol, snapshot.price)
    markQuotes.set(symbol, snapshot)
  }
  // 14:20 fallback: if fresh post-close fetch missed a symbol and exact close is not yet in
  // stock_prices, reuse same-session cached postclose:price:<symbol> (e.g. written at 13:40)
  // only when its trade_date and quote_time both belong to valuationSession AND quote_time is
  // at or after Taiwan market close (13:30:00+08:00), so pre-close intraday prices are never
  // promoted into verified snapshots or L4 account rewards.
  const quoteFailures = new Map<string, Record<string, unknown>>(
    [...postCloseRefresh.failures.entries()].map(([symbol, failure]) => [symbol, { ...failure }]),
  )
  const missingAfterRefresh = finalSymbols.filter((symbol: string) => !finalPriceMap.has(symbol))
  if (missingAfterRefresh.length > 0) {
    const cachedPostClose = await getPostClosePriceMap(env.KV, missingAfterRefresh, valuationSession)
    for (const [symbol, snapshot] of cachedPostClose) {
      if (finalPriceMap.has(symbol)) continue
      if (snapshot.trade_date !== valuationSession) continue
      if (!quoteBelongsToSession(snapshot.quote_time, valuationSession)) continue
      if (!quoteIsAtOrAfterMarketClose(snapshot.quote_time, valuationSession)) {
        const priorFailure = quoteFailures.get(symbol)
        quoteFailures.set(symbol, {
          ...(priorFailure ?? {}),
          reason: 'cache_before_close',
          ...(typeof priorFailure?.reason === 'string' ? { refresh_reason: priorFailure.reason } : {}),
          cache_quote_time: snapshot.quote_time ?? null,
        })
        continue
      }
      finalPriceMap.set(symbol, snapshot.price)
      markQuotes.set(symbol, {
        ...snapshot,
        source: snapshot.source.endsWith('_cache') ? snapshot.source : `${snapshot.source}_cache`,
      })
    }
  }
  const heldSymbols = (finalPos ?? []).filter((p: any) => Number(p.shares) > 0).map((p: any) => String(p.symbol))
  const missingHeldSymbols = heldSymbols.filter((symbol) => !finalPriceMap.has(symbol))
  const haltedMarkRecords = new Map<string, HaltedHoldingRecord>()
  let haltedBlockers: HaltedHoldingBlocker[] = []
  if (missingHeldSymbols.length > 0) {
    const haltedResolution = await resolveConfirmedHaltedHoldings(env, {
      sessionDate: valuationSession,
      symbols: missingHeldSymbols,
      mode: 'eod',
      eodCloseMarks: eodMarks,
      reuseIntradayCache: false,
    })
    haltedBlockers = haltedResolution.blockers
    for (const [symbol, record] of haltedResolution.halted) {
      finalPriceMap.set(symbol, record.last_close)
      haltedMarkRecords.set(symbol, record)
    }
  }
  const confirmedHaltedSymbols = new Set(haltedMarkRecords.keys())
  const haltedHoldingsEvidence = [...haltedMarkRecords.values()]
    .sort((a, b) => a.symbol.localeCompare(b.symbol))
    .map(toHaltedHoldingEvidence)
  const markEvidence = Object.fromEntries(finalSymbols.filter(s => finalPriceMap.has(s)).map(symbol => {
    const halted = haltedMarkRecords.get(symbol)
    if (halted) {
      return [symbol, {
        price: halted.last_close,
        price_date: halted.price_date,
        source: halted.source,
        quote_time: null,
        observed_at: null,
        halt_start_date: halted.halt_start_date,
        official_source: halted.official_source,
        halted_trading_days: halted.halted_trading_days,
      }]
    }
    const quote = markQuotes.get(symbol)
    // price_date comes from the row that supplied the price, never from the session we asked for.
    return [symbol, { price: finalPriceMap.get(symbol), price_date: quote?.trade_date ?? eodMarks.get(symbol)?.date ?? null,
      source: quote?.source ?? 'stock_prices.exact_session_close',
      quote_time: quote?.quote_time ?? null, observed_at: quote?.updated_at ?? null }]
  }))

  // Never persist a partial valuation as a genuine account loss. Retrying after
  // prices arrive is safe; no snapshot/closure has been written at this point.
  // O04: every held mark must be dated the valuation session. Record the pending valuation before
  // failing so the gap is visible; a price from another day never stands in.
  // Card #208 §2.2: only confirmed halted holdings are exempted here with their real prior price_date.
  const markIssues = sessionMarkDateIssues(heldSymbols, markEvidence, valuationSession, postCloseRefresh.rejected, confirmedHaltedSymbols)
  if (markIssues.length > 0) {
    const dateMismatch = markIssues.filter(issue => issue.issue !== 'missing')
    const reason = dateMismatch.length ? 'paper_snapshot_mark_date_mismatch' : 'paper_snapshot_held_marks_missing'
    await recordPaperExecutionEvent(env, {
      tradeDate: today, eventType: 'snapshot_audit', status: 'pending_valuation', reason,
      detail: { valuation_session: valuationSession, mark_issues: markIssues,
        missing_symbols: markIssues.filter(issue => issue.issue === 'missing').map(issue => issue.symbol),
        positions: Object.fromEntries((finalPos ?? []).map((p: any) => [p.symbol, p.shares])),
        marks: Object.fromEntries(finalPriceMap), mark_evidence: markEvidence,
        rejected_quotes: Object.fromEntries(postCloseRefresh.rejected),
        quote_failures: Object.fromEntries(quoteFailures),
        ...(haltedBlockers.length > 0 ? { halted_valuation_blockers: haltedBlockers } : {}) },
      source: 'daily-snapshot',
    })
    if (dateMismatch.length) {
      throw new Error(`${reason}:${valuationSession}:` + dateMismatch.map(issue => `${issue.symbol}@${issue.price_date ?? 'undated'}`).join(','))
    }
    if (haltedBlockers.length > 0) {
      const blockerSummary = haltedBlockers.map(b => `${b.symbol}:${b.reason}`).join(',')
      throw new Error(`paper_snapshot_held_marks_missing:${markIssues.map(i => i.symbol).join(',')}:${blockerSummary}`)
    }
  }
  const finalPosValue = requireCompletePaperPositionValue(finalPos ?? [], finalPriceMap)

  const settlement = await getUnsettledSettlementSummary(paperDb, paperAccountId())
  const bounds = corporateReceivableBounds(corporateRights, finalPriceMap)
  const corporateValue = bounds.lower
  const totalValue = computePaperTotalValue({
    settledCash: updatedAcc.cash,
    positionsValue: finalPosValue,
    netUnsettledSettlement: settlement.netUnsettledSettlement,
    corporateReceivablesValue: corporateValue,
  })
  const valuation = {
    settled_cash: updatedAcc.cash, cash: updatedAcc.cash + settlement.netUnsettledSettlement,
    positions: Object.fromEntries((finalPos ?? []).map((p: any) => [p.symbol, p.shares])),
    corporate_receivables: corporateRights,
    corporate_receivables_value: bounds.complete ? corporateValue : null,
    marks: Object.fromEntries(finalPriceMap), mark_evidence: markEvidence, nav: bounds.complete ? totalValue : null,
    nav_lower_bound: totalValue, nav_upper_bound: totalValue + bounds.upper - bounds.lower,
    unpriced_rights: bounds.unpricedRights, valuation_complete: bounds.complete,
    ...(haltedHoldingsEvidence.length > 0 ? { halted_holdings: haltedHoldingsEvidence } : {}),
  }
  if (!bounds.complete) {
    if (!options.allowUnpricedRights || scopedPaperAccountId() === null) {
      // Persist uncertainty, never an invented exact NAV or green closure.
      // Exits, settlements and rights expiry have independent cron owners.
      await recordPaperExecutionEvent(env, {
        tradeDate: today, eventType: 'snapshot_audit', status: 'pending_valuation',
        reason: 'paper_subscription_fair_value_unobservable', detail: valuation,
        source: 'daily-snapshot',
      })
      throw new Error('paper_subscription_fair_value_unobservable:' + bounds.unpricedRights.join(','))
    }
    // Only the isolated native runner owns accounting-only continuation. Do
    // not write an invented NAV into formal snapshots or a green closure.
    return { date: today, valuation }
  }
  const pnl = totalValue - updatedAcc.initial_cash
  const pnlPct = updatedAcc.initial_cash > 0 ? pnl / updatedAcc.initial_cash * 100 : 0

  // AUD-20: benchmarks are the valuation session's exact closes; a gap stays null, never an older close.
  // TWII: market_risk(D) is only written by the evening chain, after both snapshot runs; see paperTwiiMark.
  const [benchmarkPrices, twiiMark] = await Promise.all([
    batchGetClosingPricesByDomain(env, ['0050'], valuationSession),
    resolveSessionTwiiClose(env, valuationSession),
  ])
  const normalizedBenchmarkValue: number | null = benchmarkPrices.get('0050') ?? null
  const twiiValue: number | null = twiiMark.value
  if (normalizedBenchmarkValue == null || twiiValue == null) {
    await recordPaperExecutionEvent(env, {
      tradeDate: today, eventType: 'snapshot_audit', status: 'warn', reason: 'benchmark_mark_missing',
      detail: { valuation_session: valuationSession, benchmark_0050: normalizedBenchmarkValue, twii: twiiValue, twii_source: twiiMark.source },
      source: 'daily-snapshot',
    })
  }

  const { results: allSnapshots } = await paperDb.prepare(
    'SELECT total_value FROM paper_daily_snapshots WHERE account_id=? AND date < ? ORDER BY date ASC',
  ).bind(paperAccountId(), today).all<any>()
  let maxDrawdownToDate: number | null = null
  if (allSnapshots && allSnapshots.length > 0) {
    let peak = updatedAcc.initial_cash
    let maxDd = 0
    for (const s of allSnapshots) {
      const value = s.total_value as number
      if (value > peak) peak = value
      const dd = peak > 0 ? (peak - value) / peak : 0
      if (dd > maxDd) maxDd = dd
    }
    maxDrawdownToDate = Math.max(maxDd, peak > 0 ? (peak - totalValue) / peak : 0)
  }

  let sharpe30d: number | null = null
  let sortino30d: number | null = null
  let cagr: number | null = null
  let calmar: number | null = null

  const { results: recent30 } = await paperDb.prepare(
    'SELECT total_value FROM paper_daily_snapshots WHERE account_id=? AND date < ? ORDER BY date DESC LIMIT 30',
  ).bind(paperAccountId(), today).all<any>()
  if (recent30 && recent30.length >= 9) {
    const values = [...recent30.map((s: any) => s.total_value as number).reverse(), totalValue]
    const returns: number[] = []
    for (let i = 1; i < values.length; i += 1) {
      if (values[i - 1] > 0) returns.push((values[i] - values[i - 1]) / values[i - 1])
    }
    if (returns.length >= 5) {
      const mean = returns.reduce((a, b) => a + b, 0) / returns.length
      const n = returns.length
      const std = Math.sqrt(returns.reduce((a, b) => a + (b - mean) ** 2, 0) / (n - 1))
      sharpe30d = std > 0 ? (mean / std) * Math.sqrt(252) : null

      const downStd = Math.sqrt(returns.reduce((a, r) => a + (r < 0 ? r ** 2 : 0), 0) / n)
      sortino30d = downStd > 0 ? (mean / downStd) * Math.sqrt(252) : null
    }
  }

  const firstSnapshot = await paperDb.prepare(
    'SELECT date FROM paper_daily_snapshots WHERE account_id=? ORDER BY date ASC LIMIT 1',
  ).bind(paperAccountId()).first<any>()
  if (firstSnapshot?.date && updatedAcc.initial_cash > 0 && totalValue > 0) {
    const d0 = new Date(firstSnapshot.date)
    const d1 = new Date(today)
    const years = Math.max((d1.getTime() - d0.getTime()) / (365.25 * 86400_000), 0.01)
    cagr = Math.pow(totalValue / updatedAcc.initial_cash, 1 / years) - 1
  }
  if (cagr != null && maxDrawdownToDate != null && maxDrawdownToDate > 0) {
    calmar = cagr / maxDrawdownToDate
  }

  const snapshotWrite = paperDb.prepare(`
    INSERT INTO paper_daily_snapshots
      (account_id, date, cash, positions_value, total_value, pnl, pnl_pct,
       benchmark_value, twii_value, max_drawdown_to_date, sharpe_30d,
       sortino_30d, calmar, cagr)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(account_id, date) DO UPDATE SET
      cash=excluded.cash, positions_value=excluded.positions_value,
      total_value=excluded.total_value, pnl=excluded.pnl, pnl_pct=excluded.pnl_pct,
      benchmark_value=excluded.benchmark_value,
      -- Same row date, same session: a later run that cannot see the close keeps the one already stored.
      twii_value=COALESCE(excluded.twii_value, paper_daily_snapshots.twii_value),
      max_drawdown_to_date=excluded.max_drawdown_to_date,
      sharpe_30d=excluded.sharpe_30d,
      sortino_30d=excluded.sortino_30d, calmar=excluded.calmar, cagr=excluded.cagr
  `).bind(
    paperAccountId(),
    today,
    updatedAcc.cash,
    finalPosValue,
    totalValue,
    pnl,
    pnlPct,
    normalizedBenchmarkValue,
    twiiValue,
    maxDrawdownToDate,
    sharpe30d,
    sortino30d,
    calmar,
    cagr,
  )
  // The TW 18:25 settle run re-marks the same session on the exact close once
  // stock_prices has it; only the first write of a session notifies.
  const priorSnapshot = await paperDb.prepare(
    'SELECT 1 AS present FROM paper_daily_snapshots WHERE account_id=? AND date=?',
  ).bind(paperAccountId(), today).first<any>()
  // Persist per-symbol marks atomically with the NAV that used them. This is
  // necessary to explain historical valuation; aggregate NAV alone cannot.
  const saved = await paperDb.batch([snapshotWrite, paperDb.prepare(`
    INSERT INTO paper_execution_events(account_id,trade_date,event_type,status,reason,detail_json,source)
    VALUES(?,?,'snapshot_audit','verified','dated_marks_complete',?,'daily-snapshot')
  `).bind(paperAccountId(), today, JSON.stringify(valuation))])
  if (saved.some(result => !result.success)) throw new Error('paper_snapshot_mark_receipt_write_failed')

  const { auditPaperSnapshotConsistency } = await import('./paperSnapshotAudit')
  await auditPaperSnapshotConsistency(env, {
    date: today,
    cash: updatedAcc.cash,
    positionsValue: finalPosValue,
    totalValue,
  })
  const { reconcilePaperNavCashFlow } = await import('./paperSnapshotAudit')
  await reconcilePaperNavCashFlow(env, { date: today, valuation, notify: !priorSnapshot })
  const { freezeFlowRouting } = await import('./pgNativeRouting')
  const executionRouting = await freezeFlowRouting(env, ['execution'])
  await writeDailyExecutionPaperClosureArtifacts(env, today, executionRouting)
  const { recordL4AccountReward } = await import('./l4AccountReward')
  const l4Reward = await recordL4AccountReward(env, today, totalValue)
  if (l4Reward.status === 'unavailable') console.warn('[Snapshot] L4 reward unavailable:', l4Reward.reason)
  const {updateRotationAudit}=await import('./paperRotationAudit')
  await updateRotationAudit(env,today)

  console.log(
    `[Snapshot] total_value=NT$${Math.round(totalValue).toLocaleString()} pnl=${pnlPct.toFixed(2)}% ` +
    `valuation_session=${valuationSession} marks=${finalPriceMap.size}/${finalSymbols.length} rerun=${Boolean(priorSnapshot)}`,
  )

  const todayOrderCount = await paperDb.prepare(
    "SELECT COUNT(*) as cnt FROM paper_orders WHERE account_id=? AND created_at >= ?",
  ).bind(paperAccountId(), today).first<any>()
  if (!priorSnapshot) {
    void sendDiscordNotification(
      (env as any).DISCORD_WEBHOOK_URL,
      formatDailySummary(totalValue, pnlPct / 100, todayOrderCount?.cnt ?? 0, maxDrawdownToDate, sharpe30d),
    )
  }

  return { date: today, valuation, l4Reward, valuation_session: valuationSession, rerun: Boolean(priorSnapshot) }
}

export async function runPaperAutoTrade(env: Bindings): Promise<void> {
  await setupMorningPendingBuys(env)
}

export interface RescoreSellParams {
  symbol: string
  shares: number
  price: number
  quote?: IntradayOHLC
  reason: string
  source: string
}

export async function executeRescoreSell(env: Bindings, params: RescoreSellParams): Promise<{ filled: boolean; price?: number; reason?: string }> {
  if (!isPaperContinuousSession()) return { filled: false, reason: 'paper_outside_continuous_session' }
  const { resolvePaperExitRuntime } = await import('./paperKvOutageSnapshot')
  const tradeDate = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const runtime = await resolvePaperExitRuntime(env, { today: tradeDate, caller: 'executeRescoreSell' })
  const exitEnv = runtime.exitEnv
  const cfg = runtime.tradingConfig
  const snapshotAudit = runtime.snapshot ? { kv_outage_snapshot: runtime.snapshot.auditMarker } : {}
  const { symbol, shares, price, quote, reason, source } = params
  const hasLiveRescoreQuote = Boolean(
    quote && ((Number.isFinite(Number(quote.last)) && Number(quote.last) > 0)
      || (Number.isFinite(Number(quote.bid)) && Number(quote.bid) > 0)),
  )
  if (!hasLiveRescoreQuote) {
    const rescoreTradeDate = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
    const rescoreHalted = await resolveConfirmedHaltedHoldings(exitEnv, {
      sessionDate: rescoreTradeDate,
      symbols: [symbol],
      mode: 'intraday',
      liveQuotes: quote ? new Map([[symbol, quote]]) : undefined,
      reuseIntradayCache: true,
      refreshIfStale: true,
    })
    const haltedRecord = rescoreHalted.halted.get(symbol) ?? rescoreHalted.confirmedHaltMeta.get(symbol)
    if (haltedRecord) {
      await recordHaltedHoldingNoOrderEventOnce(exitEnv, {
        tradeDate: rescoreTradeDate,
        symbol,
        haltedRecord,
        source,
        skippedPaths: ['rescore_sell'],
      })
      return { filled: false, reason: 'halted_holding_no_order' }
    }
  }
  const paperDb = paperDomainDatabase(exitEnv)

  const fill = resolveMarketSellFill({
    currentPrice: quote?.last ?? price,
    bestBid: quote?.bid,
    bestAsk: quote?.ask,
    intradayLow: quote?.low,
    intradayHigh: quote?.high,
    slippageTicks: resolveFillSlippageTicks(cfg),
    requireBestBid: true,
  })
  if (!fill.fillable || fill.fillPrice == null) {
    await recordPaperExecutionEvent(env, {
      symbol,
      side: 'sell',
      eventType: 'paper_order',
      status: 'skipped',
      reason: 'rescore_sell_unfillable',
      detail: {
        shares,
        requested_price: price,
        exit_reason: reason,
        fill_reason: fill.reason,
        quote_last: quote?.last ?? null,
        quote_bid: quote?.bid ?? null,
        quote_ask: quote?.ask ?? null,
        quote_low: quote?.low ?? null,
        quote_high: quote?.high ?? null,
        quote_time: quote?.quoteTime ?? null,
        quote_source: quote?.source ?? null,
      },
      source,
    })
    return { filled: false, reason: fill.reason }
  }

  const sellPrice = fill.fillPrice
  const txValue = sellPrice * shares
  const commission = calcCommission(txValue, cfg, shares)
  const tax = calcTax(txValue, cfg, false)
  const proceeds = txValue - commission - tax

  const pos = await paperDb.prepare(
    'SELECT name, shares, entry_price, entry_date, avg_cost FROM paper_positions WHERE account_id=? AND symbol=?',
  ).bind(paperAccountId(), symbol).first<any>()

  if (!pos || !Number.isSafeInteger(Number(pos.shares)) || Number(pos.shares) <= 0
    || !Number.isSafeInteger(shares) || shares <= 0 || shares > Number(pos.shares)) {
    throw new Error('rescore_sell_position_or_quantity_invalid')
  }

  const name = pos?.name ?? symbol
  const entryPrice = pos?.entry_price ?? pos?.avg_cost ?? price
  const daysHeld = pos?.entry_date ? Math.round((paperExecutionNow() - new Date(pos.entry_date).getTime()) / 86400000) : 0
  const sellOrderIntent = buildStockVisionSellOrderIntent({
    accountId: paperAccountId(),
    tradeDate,
    symbol,
    limitPrice: sellPrice,
    currentPrice: quote?.last ?? price,
    shares,
    reason,
    strategyType: 'rescore_sell',
    quote: {
      bestBid: quote?.bid ?? null,
      bestAsk: quote?.ask ?? null,
      source: quote?.source ?? null,
      quoteAgeMs: null,
    },
  })
  const sellNote = buildSellOrderNote(
    { reason, is_day_trade: false, entry_date: pos?.entry_date, days_held: daysHeld, order_intent: sellOrderIntent, order_legs: sellOrderIntent.orderLegs, ...snapshotAudit },
    { entryPrice, costBasisPerShare: pos?.avg_cost, exitPrice: sellPrice, shares, commission, tax },
  )

  if (runtime.snapshot) {
    const {
      getActiveKvOutageLeaseOwner,
      verifyPaperKvOutageLeaseStillOwned,
    } = await import('./paperKvOutageSnapshot')
    const leaseOwner = getActiveKvOutageLeaseOwner(exitEnv)
    if (leaseOwner) {
      const leaseCheck = await verifyPaperKvOutageLeaseStillOwned(tradeDate, leaseOwner)
      if (!leaseCheck.owned) {
        throw new Error(`kv_outage_lease_lost_before_sell:${leaseCheck.reason}`)
      }
    }
  }

  const batchRes = await executeContinuousPaperBatch(exitEnv,[
    shares === Number(pos.shares)
      ? paperDb.prepare('DELETE FROM paper_positions WHERE account_id=? AND symbol=? AND shares=?').bind(paperAccountId(), symbol, Number(pos.shares))
      : paperDb.prepare('UPDATE paper_positions SET shares=shares-? WHERE account_id=? AND symbol=? AND shares=?')
          .bind(shares, paperAccountId(), symbol, Number(pos.shares)),
    paperDb.prepare(`
      INSERT INTO paper_orders
        (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
      VALUES (?, CASE WHEN changes() = 1 THEN ? ELSE NULL END, ?, 'sell', ?, ?, ?, ?, ?, ?, 'EXIT', NULL, ?)
    `).bind(
      paperAccountId(),
      symbol,
      name,
      shares,
      sellPrice,
      commission,
      tax,
      proceeds,
      source,
      sellNote,
    ),
  ])
  if (batchRes.length !== 2 || batchRes.some((r) => r.success !== true)
    || Number(batchRes[0]?.meta?.changes) !== 1
    || Number(batchRes[1]?.meta?.changes) !== 1) {
    throw new Error('paper_sell_position_contention')
  }
  const orderId = await recordSellSettlement(paperDb, exitEnv.KV, paperAccountId(), symbol, proceeds)
  await recordPaperExecutionEvent(exitEnv, {
    symbol,
    side: 'sell',
    eventType: 'paper_order',
    status: 'filled',
    reason,
    detail: {
      shares,
      order_intent: sellOrderIntent,
      order_legs: sellOrderIntent.orderLegs,
      sell_price: sellPrice,
      proceeds,
      days_held: daysHeld,
      fill_reason: fill.reason,
      quote_last: quote?.last ?? null,
      quote_bid: quote?.bid ?? null,
      quote_ask: quote?.ask ?? null,
      quote_low: quote?.low ?? null,
      quote_high: quote?.high ?? null,
      quote_time: quote?.quoteTime ?? null,
      quote_source: quote?.source ?? null,
      ...snapshotAudit,
    },
    orderId,
    source,
  })

  console.log(`[Rescore-Sell] ${symbol} ${shares} 股 @ ${sellPrice} | entry=${entryPrice} | held=${daysHeld}d | ${reason}`)
  return { filled: true, price: sellPrice, reason: fill.reason }
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG daily-snapshot or rescore-sell transaction MUST execute `PAPER_WORKER_LOCK_TIMEOUT_PG_SQL`
// and `PAPER_WORKER_HEAD_FOR_UPDATE_PG_SQL` as standalone first statements (fail closed if 0 rows)
// and re-read account cash / holdings INSIDE the locked transaction before mutating positions/orders/snapshots.
export const PAPER_WORKER_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_WORKER_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const PAPER_WORKER_SNAPSHOT_ACCOUNT_PG_SQL =
  'SELECT cash, initial_cash FROM paper.paper_accounts WHERE id = $1'

export const PAPER_WORKER_SNAPSHOT_POSITIONS_PG_SQL =
  'SELECT symbol, shares FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export const PAPER_WORKER_SNAPSHOT_HISTORY_ASC_PG_SQL =
  'SELECT total_value FROM paper.paper_daily_snapshots WHERE account_id = $1 AND date < $2 ORDER BY date ASC'

export const PAPER_WORKER_SNAPSHOT_RECENT_30_PG_SQL =
  'SELECT total_value FROM paper.paper_daily_snapshots WHERE account_id = $1 AND date < $2 ORDER BY date DESC LIMIT 30'

export const PAPER_WORKER_SNAPSHOT_FIRST_DATE_PG_SQL =
  'SELECT date FROM paper.paper_daily_snapshots WHERE account_id = $1 ORDER BY date ASC LIMIT 1'

export const PAPER_WORKER_UPSERT_DAILY_SNAPSHOT_PG_SQL = `INSERT INTO paper.paper_daily_snapshots
  (account_id, date, cash, positions_value, total_value, pnl, pnl_pct, benchmark_value, twii_value,
   max_drawdown_to_date, sharpe_30d, sortino_30d, calmar, cagr)
  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
  ON CONFLICT (account_id, date) DO UPDATE SET
    cash = EXCLUDED.cash,
    positions_value = EXCLUDED.positions_value,
    total_value = EXCLUDED.total_value,
    pnl = EXCLUDED.pnl,
    pnl_pct = EXCLUDED.pnl_pct,
    benchmark_value = EXCLUDED.benchmark_value,
    twii_value = COALESCE(EXCLUDED.twii_value, paper_daily_snapshots.twii_value),
    max_drawdown_to_date = EXCLUDED.max_drawdown_to_date,
    sharpe_30d = EXCLUDED.sharpe_30d,
    sortino_30d = EXCLUDED.sortino_30d,
    calmar = EXCLUDED.calmar,
    cagr = EXCLUDED.cagr`

export const PAPER_WORKER_SNAPSHOT_PRESENT_PG_SQL =
  'SELECT 1 AS present FROM paper.paper_daily_snapshots WHERE account_id = $1 AND date = $2'

export const PAPER_WORKER_SNAPSHOT_AUDIT_EVENT_INSERT_PG_SQL =
  'INSERT INTO paper.paper_execution_events (account_id, trade_date, event_type, status, reason, detail_json, source) ' +
  "VALUES ($1, $2, 'snapshot_audit', 'verified', 'dated_marks_complete', $3, 'daily-snapshot')"

export const PAPER_WORKER_ORDERS_COUNT_SINCE_PG_SQL =
  'SELECT COUNT(*) AS cnt FROM paper.paper_orders WHERE account_id = $1 AND created_at >= $2'

export const PAPER_WORKER_RESCORE_POSITION_PG_SQL =
  'SELECT name, shares, entry_price, entry_date, avg_cost FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2'

// Card #965 (CR r4 Required #1): PG rescore-sell position mutations enforce `AND shares = $N`.
// Every PG sell transaction MUST verify `rowCount === 1` before inserting `paper.paper_orders` / `paper.paper_settlements`
// and ROLLBACK immediately on 0 rows (PG equivalent of SQLite's `changes() = 1` batch guard).
export const PAPER_WORKER_RESCORE_DELETE_POSITION_PG_SQL =
  'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2 AND shares = $3'

export const PAPER_WORKER_RESCORE_DECREMENT_POSITION_PG_SQL =
  'UPDATE paper.paper_positions SET shares = shares - $1 WHERE account_id = $2 AND symbol = $3 AND shares = $4'

export const PAPER_WORKER_RESCORE_INSERT_SELL_ORDER_PG_SQL = `INSERT INTO paper.paper_orders
  (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
  VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, $9, 'EXIT', NULL, $10)`
