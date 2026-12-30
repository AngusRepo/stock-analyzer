import { getPrevTradingDay } from './paperMarketData'
import { getAvailableCash, getSettlementDate, twToday } from './dateUtils'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperExecutionDate, paperExecutionNow, privateL4ResearchAllowed, scopedPaperAccountId } from './paperExecutionScope'
import {
  decisionFees,
  getTradingConfig,
  resolveDispositionPrecursorConfig,
  resolveL4UnfillableFeedbackConfig,
} from './tradingConfig'
import { getRiskConfig, riskConfigUnavailable } from './riskConfig'
import { checkCircuitBreakersForDomains } from './pendingBuyOrchestrator'
import { riskNameCap } from './riskPositionSizing'
import { isTwIntradayTradingMinute } from './twMarketSession'
import { fetchFinLabL5MarketDataSnapshot } from './finlabL5MarketData'
import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'
import { loadMarketPriceHistoryBySymbols } from './stockIdentityMarketBridge'
import { computePaperTotalValue, getUnsettledSettlementSummary, requireCompletePaperPositionValue } from './paperAccountValue'
import { corporateAccountRiskBounds } from './paperCorporateActions'
import { dailyPlanOwner, hasFinalizedDailyPlanForDate } from './paperDailyPlanRuntime'
import { listActiveCooldownSymbols } from './postExit'
import { listUnfillableBuys } from './l4UnfillableFeedback'
import {
  isTradingRestrictionEvidenceComplete,
  loadDispositionPrecursorHits,
  loadTradingRestrictionBuckets,
  notifyTradingRestrictionEvidenceIncomplete,
  PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS,
  PREMARKET_PRE_L4_RESTRICTION_REFRESH_TTL_MS,
  readPremarketRestrictionsDeadlineState,
  readPremarketRestrictionsHaltRun,
  refreshPremarketOfficialRestrictions,
  retryTradingRestrictionBucketsPastDeadline,
  type TradingRestrictionBuckets,
} from './tradingRestrictions'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import {
  resolveConfirmedHaltedHoldings,
  toHaltedHoldingEvidence,
  type HaltedHoldingRecord,
} from './haltedHoldings'

/** Use the same legal share, settlement and corporate-action owners as Paper. */
export async function captureL4AccountContext(
  env: Bindings,
  signalDate: string,
  options?: {
    includeUnfillableFeedback?: boolean
    /** Allow live premarket official restriction refresh inside scoped test harnesses (never in privateL4ResearchAllowed). */
    refreshOfficialRestrictions?: boolean
    /** Override wall-clock timeout cap (ms) for premarket official restriction refresh (default 12_000). */
    restrictionRefreshTimeoutMs?: number
    /** Override staleness TTL (ms) for pre-L4 restriction refresh (default 30 min). */
    restrictionRefreshTtlMs?: number
  },
) {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(signalDate)) throw new Error('l4_account_date_invalid')
  const todayTw = twToday()
  if (![todayTw,await getPrevTradingDay(databaseForDataDomain(env,'core'),env.KV)].includes(signalDate)) throw new Error('l4_account_signal_expired')
  // Card #973 (SPEC Part A + Claude 12/26 rulings) + Card #1018 (SA 12/28 ruling):
  // - Skip restriction refresh & load on evening calls (`signalDate === todayTw`, used by
  //   `node_load_market_env` only for current holdings; avoids adding latency to the evening 45s budget).
  // - On morning premarket calls (`signalDate !== todayTw`), refresh official disposition/halt feeds
  //   with a 30-minute staleness interval (so a post-midnight 00:30 fetch does not mask 07:20 premarket),
  //   bounded (8s per source / 12s wall-clock cap), never in sealed replay, BEFORE reading account state.
  // - If official refresh times out / fails while D1 remains readable (`COMPLETE`), keep using D1.
  // - If D1 restriction evidence itself is unreadable or incomplete, mark `risk_data_unavailable` so
  //   premarket L4 retries (capped, <= 08:45) instead of allocating capital into restricted symbols.
  const isPremarketAllocationRead = signalDate !== todayTw
  const refreshTimeoutMs = options?.restrictionRefreshTimeoutMs ?? PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS
  let preL4RefreshTimedOut = false
  let preL4RefreshElapsedMs = 0
  let restrictionPolicy: TradingRestrictionBuckets | null = null
  let restrictionsUnavailable = false
  let restrictionsUnavailableReason: string | null = null
  let restrictionsUnavailableCompleteness = 'READ_ERROR'
  if (isPremarketAllocationRead) {
    const allowOfficialRestrictionRefresh = !privateL4ResearchAllowed(env.KV)
      && (options?.refreshOfficialRestrictions ?? scopedPaperAccountId() === null)
    if (allowOfficialRestrictionRefresh) {
      const refreshStartedAt = performance.now()
      const refreshRes = await refreshPremarketOfficialRestrictions(env, todayTw, {
        timeoutMs: refreshTimeoutMs,
        refreshTtlMs: options?.restrictionRefreshTtlMs ?? PREMARKET_PRE_L4_RESTRICTION_REFRESH_TTL_MS,
      }).catch(() => ({ ok: false, counts: {}, timedOut: false }))
      preL4RefreshElapsedMs = Math.ceil(performance.now() - refreshStartedAt)
      preL4RefreshTimedOut = Boolean(refreshRes.timedOut)
    }
    try {
      restrictionPolicy = await loadTradingRestrictionBuckets(env, todayTw, {
        refreshOfficialIfStale: false,
      })
      if (!isTradingRestrictionEvidenceComplete(restrictionPolicy.evidenceStatus)) {
        restrictionsUnavailable = true
        restrictionsUnavailableReason = restrictionPolicy.evidenceStatus.reason ?? restrictionPolicy.evidenceStatus.completeness
        restrictionsUnavailableCompleteness = restrictionPolicy.evidenceStatus.completeness
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      restrictionsUnavailable = true
      restrictionsUnavailableReason = message
      restrictionsUnavailableCompleteness = 'READ_ERROR'
      console.warn(`[L4AccountContext] trading restriction load failed: ${message}`)
      restrictionPolicy = null
    }
  }
  const cfg=await getTradingConfig(env.KV)
  const risk=await getRiskConfig(env.KV)
  // P7 is skipped here, not just ignored: this read uses only halt and E, yet P7 put its cohort SQL (≈15s, learning
  // DB) on the pipeline's 45s account read (12/10 timeout) and its fail-closed halt zeroed the 12/09 plan.
  const cb=await checkCircuitBreakersForDomains(env,cfg,env.KV,{newBuyScale:false})
  const db = paperDomainDatabase(env)
  const initialHead = await db.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').first<{plan_id:string|null}>()
  const startOrder=await db.prepare('SELECT COALESCE(MAX(id),0) AS id FROM paper_orders WHERE account_id=1').first<{id:number}>()
  const account = await db.prepare('SELECT cash FROM paper_accounts WHERE id=1').first<{ cash: number }>()
  if (!account) throw new Error('l4_account_missing')
  const { results: positions } = await db.prepare(
    'SELECT symbol, shares FROM paper_positions WHERE account_id=1 AND shares>0',
  ).all<{ symbol: string; shares: number }>()
  const prices = await loadMarketPriceHistoryBySymbols(env, positions.map(row => row.symbol),
    { onOrBeforeDate: signalDate, rowsPerSymbol: 1 })
  const priceBySymbol = new Map(prices.map(row => [row.symbol, row]))
  let marks = new Map(prices.map(row => [row.symbol, Number(row.close)]))
  const intraday=isTwIntradayTradingMinute()
  const liveQuoteMap = new Map<string, { lastPrice?: number | null }>()
  if (intraday && positions.length) {
    const snapshot=await fetchFinLabL5MarketDataSnapshot(env,positions.map(row=>row.symbol))
    marks=new Map()
    for (const row of positions) {
      const quote=snapshot.quotes.get(row.symbol)
      if (quote) liveQuoteMap.set(row.symbol, { lastPrice: quote.lastPrice })
      if (quote?.lastPrice!=null && quote.quoteAgeMs!=null && quote.quoteAgeMs<=cfg.position.maxQuoteAgeMs) marks.set(row.symbol,quote.lastPrice)
    }
  }
  // Card #208 §2.1-2.3: resolve confirmed halted holdings only for positions missing a session mark.
  const missingMarkSymbols = intraday
    ? positions.filter(row => !marks.has(row.symbol)).map(row => row.symbol)
    : positions.filter(row => {
      const priceRow = priceBySymbol.get(row.symbol)
      return !priceRow || priceRow.date !== signalDate || !(Number(priceRow.close) > 0)
    }).map(row => row.symbol)
  const confirmedHalted = new Map<string, HaltedHoldingRecord>()
  if (missingMarkSymbols.length > 0) {
    const remainingHaltRefreshBudgetMs = Math.max(0, Math.floor(refreshTimeoutMs - preL4RefreshElapsedMs))
    const haltedResolution = await resolveConfirmedHaltedHoldings(env, {
      sessionDate: intraday ? todayTw : signalDate,
      symbols: missingMarkSymbols,
      mode: intraday ? 'intraday' : 'eod',
      liveQuotes: intraday ? liveQuoteMap : undefined,
      eodCloseMarks: intraday ? undefined : new Map(
        prices
          .filter(row => row.date === signalDate && Number(row.close) > 0)
          .map(row => [row.symbol, { price: Number(row.close), date: row.date }]),
      ),
      reuseIntradayCache: intraday,
      // Card #208 (r1 F1 / SPEC Appendix #2 & #3) + Card #973 (CR r1 suggestion #4):
      // Monday/post-holiday mornings may have expired 24h refresh_status; refresh halt sources
      // within the remaining bounded budget so halt refreshes never stack beyond the 12s cap.
      refreshIfStale: !preL4RefreshTimedOut && remainingHaltRefreshBudgetMs > 0,
      refreshTradeDate: todayTw,
      refreshTimeoutMs: remainingHaltRefreshBudgetMs,
    })
    for (const [symbol, record] of haltedResolution.halted) {
      confirmedHalted.set(symbol, record)
      marks.set(symbol, record.last_close)
    }
  }
  const haltedHoldings = [...confirmedHalted.values()]
    .sort((a, b) => a.symbol.localeCompare(b.symbol))
    .map(toHaltedHoldingEvidence)
  const lockedSymbols = haltedHoldings.map(row => row.symbol)
  const heldValue = requireCompletePaperPositionValue(positions, marks)
  const settlement = await getUnsettledSettlementSummary(db, 1)
  const corporate = await corporateAccountRiskBounds(env, 1, marks)
  const targetSettlementDate = await getSettlementDate(todayTw, env.KV)
  const cash = await getAvailableCash(db, 1, { settlementDate: targetSettlementDate })
  // An in-flight writer has not committed its final shares/cash yet. Never seal
  // a torn account or guess its reservation. A retry takes a fresh snapshot.
  const pending = await db.prepare("SELECT COUNT(*) AS n FROM paper_order_intents WHERE account_id=1 AND status='running'")
    .first<{ n: number }>()
  const exitPending = await db.prepare("SELECT COUNT(*) AS n FROM paper_exit_intents WHERE account_id=1 AND state='SUBMITTING'")
    .first<{ n: number }>()
  const nav = computePaperTotalValue({ settledCash: Number(account.cash), positionsValue: heldValue,
    netUnsettledSettlement: settlement.netUnsettledSettlement, corporateReceivablesValue: corporate.lower })
  const finalAccount = await db.prepare('SELECT cash FROM paper_accounts WHERE id=1').first<{cash:number}>()
  const { results: finalPositions } = await db.prepare('SELECT symbol,shares FROM paper_positions WHERE account_id=1 AND shares>0 ORDER BY symbol').all<{symbol:string;shares:number}>()
  const finalHead = await db.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').first<{plan_id:string|null}>()
  const finalOrder=await db.prepare('SELECT COALESCE(MAX(id),0) AS id FROM paper_orders WHERE account_id=1').first<{id:number}>()
  const unchanged = startOrder?.id===finalOrder?.id && Number(finalAccount?.cash)===Number(account.cash)
    && JSON.stringify([...positions].sort((a,b)=>a.symbol.localeCompare(b.symbol)))===JSON.stringify(finalPositions)
    && initialHead?.plan_id===finalHead?.plan_id
    && JSON.stringify(settlement)===JSON.stringify(await getUnsettledSettlementSummary(db,1))
    && cash===await getAvailableCash(db,1,{ settlementDate: targetSettlementDate })
  const { results: vetoRows } = await db.prepare(
    "SELECT o.request_json FROM l4_replan_outbox_v1 o JOIN l4_portfolio_plans_v1 p ON p.plan_id=o.source_plan_id WHERE p.signal_date=? AND o.status<>'expired'",
  ).bind(signalDate).all<{request_json:string}>()
  const parsedVetoRows = vetoRows.map(row => JSON.parse(row.request_json) as {
    veto_symbols?: string[]
    weight_caps?: Record<string, number>
    reason?: unknown
  })
  const vetoes: string[] = []
  const vetoSet = new Set<string>()
  const vetoReasons = new Map<string, string>()
  const nameCaps: Record<string,number> = {}
  for (const parsed of parsedVetoRows) {
    const rawReason = typeof parsed.reason === 'string' ? parsed.reason.trim() : ''
    const vetoReason = rawReason.length > 0 ? rawReason : 'veto'
    for (const symbol of parsed.veto_symbols ?? []) {
      if (!vetoSet.has(symbol)) {
        vetoSet.add(symbol)
        vetoes.push(symbol)
      }
      if (!vetoReasons.has(symbol)) vetoReasons.set(symbol, vetoReason)
    }
    for (const [symbol,cap] of Object.entries(parsed.weight_caps ?? {})) {
      if (typeof cap!=='number' || !Number.isFinite(cap) || cap<0 || cap>1) throw new Error('l4_account_name_cap_invalid')
      nameCaps[symbol]=Math.min(nameCaps[symbol] ?? 1,cap)
    }
  }
  const currentPrices = intraday
    ? positions.every(row=>marks.has(row.symbol))
    : positions.every(row=>confirmedHalted.has(row.symbol) || (priceBySymbol.get(row.symbol)?.date===signalDate && Number(priceBySymbol.get(row.symbol)?.close)>0))
  const sectors = new Map<string,string>()
  if (positions.length) {
    const {results}=await databaseForDataDomain(env,'core').prepare(`SELECT symbol,sector FROM stocks WHERE symbol IN (${positions.map(()=>'?').join(',')})`).bind(...positions.map(row=>row.symbol)).all<{symbol:string;sector:string|null}>()
    for (const row of results) if (row.sector) sectors.set(row.symbol,row.sector)
  }
  const holdings = positions.map(row => ({ symbol: row.symbol, sector:sectors.get(row.symbol) ?? null, shares: row.shares,
    price: marks.get(row.symbol)!, market_value: row.shares * marks.get(row.symbol)! }))
  const heldExposure = nav > 0 ? Math.min(1, Math.max(0, heldValue / nav)) : 0
  const maxHeldWeight = nav > 0 ? Math.min(1, Math.max(0, ...holdings.map((h) => h.market_value / nav))) : 0
  // E (merge A) is riskChain's targetExposurePct. Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E，E 是
  // 唯一降風險 owner. P7 (newBuyNameScale) stays out: the plan caps holdings with name_cap too, and P7 shrinks new
  // buys only (the entry sizer applies it).
  // Wei 12/11 (#555): a halt stops new buys (buys_halted) and never sells holdings by itself; known E already carries
  // every de-risk that should sell (black target 0, P1 drawdown haltExposureScale, P5/P6 scales).
  // Wei 12/11 (#600 AQ 「只減不加、續抱」+ r2 「P1 照做減碼」+ r3 F2 「不比紅燈嚴」): when E is unknown under a halt
  // (e.g. market domain D1 read failure), or when trading:risk_config is unavailable (FAIL_CLOSED_RISK_CONFIG sets
  // maxSingleNamePct=0) on a non-black day, hold existing positions instead of sealing 0 and liquidating: when E is
  // unknown, apply P1 drawdown scale reduce-only and never stricter than red+P1:
  // min(heldExposure, max(heldExposure, redTargetExposure) * p1Scale); when E is known, bound by min(heldExposure, E)
  // so black E=0 still liquidates and orange/red still de-risks; name_cap is max(maxHeldWeight, maxSingleNamePct),
  // and buys_halted stays true.
  const unknownEHalt = cb.targetExposurePct == null && cb.halt
  const riskConfigOutage = riskConfigUnavailable(risk)
  const riskConfigOutageHoldOnly = riskConfigOutage && cb.targetExposurePct !== 0
  const holdOnly = unknownEHalt || riskConfigOutageHoldOnly
  // SA #2 + SA 12/28 + SA 12/29 #1/#3/#4 rulings:
  // - Distinguish unreadable risk/restriction inputs from a genuine halt (black market or killSwitch).
  // - `l4AccountContext` is strictly READ-ONLY for restriction-deadline halts: it reads today's
  //   `pending_buy_runs` `halted` row from D1, NEVER writes halt state, and NEVER sends the
  //   "今天停買" deadline alert (so strategy candidates or post-seal reads cannot mutate live state).
  // - Before the configured deadline (default 08:30 TW), unreadable restrictions mark
  //   `risk_data_unavailable` so premarket controller retries instead of sealing `buys_halted`.
  // - At/after that deadline on a live normal non-finalized day (never in privateL4ResearchAllowed
  //   paired eval, never after today's plan is already finalized), retry up to 3 reads (5s apart);
  //   if any read succeeds, proceed normally; if all 3 fail, return `buys_halted: true` without
  //   `risk_data_unavailable` so L4 publishes a formal zero-buy plan (finalize backfills D1 `halted` + alert).
  const hasGenuineHalt = Boolean(cb.halt && !cb.dataUnavailable)
  const isPrivateResearch = privateL4ResearchAllowed(env.KV)
  const priorRestrictionsDeadlineHalt = isPremarketAllocationRead && !isPrivateResearch && !hasGenuineHalt
    ? await readPremarketRestrictionsHaltRun(env, todayTw)
    : null
  const alreadyFinalizedToday = isPremarketAllocationRead && !isPrivateResearch && !hasGenuineHalt && !priorRestrictionsDeadlineHalt
    ? await hasFinalizedDailyPlanForDate(env, todayTw)
    : false
  let restrictionsDeadlineHalted = Boolean(priorRestrictionsDeadlineHalt)
  let restrictionsDataUnavailable = false
  if (restrictionsUnavailable && !priorRestrictionsDeadlineHalt) {
    if (hasGenuineHalt) {
      await notifyTradingRestrictionEvidenceIncomplete(
        env, todayTw, 'l4_account_context', restrictionsUnavailableReason ?? 'incomplete', restrictionsUnavailableCompleteness,
      )
    } else if (isPremarketAllocationRead && !isPrivateResearch && !alreadyFinalizedToday) {
      const deadlineState = await readPremarketRestrictionsDeadlineState(env.KV, todayTw, paperExecutionNow())
      if (deadlineState.past) {
        const retried = await retryTradingRestrictionBucketsPastDeadline(env, todayTw, {
          reason: restrictionsUnavailableReason ?? 'incomplete',
          completeness: restrictionsUnavailableCompleteness,
        })
        if (retried.ok) {
          restrictionPolicy = retried.policy
          restrictionsUnavailable = false
        } else {
          // Read-only deadline halt: return buys_halted=true without D1/KV writes or Discord alerts.
          restrictionsDeadlineHalted = true
        }
      } else {
        restrictionsDataUnavailable = true
        await notifyTradingRestrictionEvidenceIncomplete(
          env, todayTw, 'l4_account_context', restrictionsUnavailableReason ?? 'incomplete', restrictionsUnavailableCompleteness,
        )
      }
    } else {
      restrictionsDataUnavailable = true
      if (!alreadyFinalizedToday) {
        await notifyTradingRestrictionEvidenceIncomplete(
          env, todayTw, 'l4_account_context', restrictionsUnavailableReason ?? 'incomplete', restrictionsUnavailableCompleteness,
        )
      }
    }
  }
  const riskDataUnavailable = Boolean(cb.halt && cb.dataUnavailable)
    || (riskConfigOutage && !hasGenuineHalt)
    || restrictionsDataUnavailable
  const riskUnavailableLayers = riskDataUnavailable
    ? [...new Set([
        ...(cb.unavailableLayers ?? []),
        ...(riskConfigOutage ? ['risk_config'] : []),
        ...(restrictionsDataUnavailable ? ['trading_restrictions'] : []),
      ])]
    : []
  const riskUnavailableReason = (
    (cb.halt && cb.dataUnavailable ? cb.reason : null)
    ?? (riskConfigOutage ? 'risk_config_unavailable' : null)
    ?? (restrictionsDataUnavailable
      ? `trading_restrictions_unavailable:${restrictionsUnavailableReason ?? 'incomplete'}`
      : null)
    ?? 'risk_config_unavailable'
  ).slice(0, 180)
  const p1Scale = typeof cb.exposureInputs?.P1 === 'number' && Number.isFinite(cb.exposureInputs.P1)
    ? Math.min(1, Math.max(0, cb.exposureInputs.P1))
    : 1
  const unknownEExposure = Math.min(heldExposure, Math.max(heldExposure, risk.portfolio.redTargetExposure) * p1Scale)
  const exposureCap = holdOnly
    ? (cb.targetExposurePct == null ? unknownEExposure : Math.min(heldExposure, cb.targetExposurePct))
    : cb.targetExposurePct
  const nameCap = holdOnly
    ? Math.max(maxHeldWeight, risk.position.maxSingleNamePct)
    : riskNameCap({
        configuredSingleNameCap: risk.position.maxSingleNamePct,
        greenTargetExposure: risk.portfolio.greenTargetExposure,
        totalExposure: cb.targetExposurePct,
        halt: false,
        newBuyMinValue: { minPositionValue: cfg.position.minPositionValue, nav },
      })
  const riskLimits = {
    exposure_cap: exposureCap,
    name_cap: nameCap,
    max_positions: cfg.position.maxPositions,
    min_trade_value: cfg.position.minPositionValue,
    buys_halted: cb.halt || risk.system.killSwitch || holdOnly || restrictionsDataUnavailable || restrictionsDeadlineHalted,
    max_per_sector: risk.position.maxPerSector,
    correlation_threshold: risk.position.correlationThreshold,
    correlation_window: risk.position.correlationWindow,
    min_correlation_overlap: risk.position.minCorrelationOverlap,
  }
  if (![riskLimits.exposure_cap,riskLimits.name_cap,riskLimits.max_positions,riskLimits.min_trade_value,riskLimits.min_correlation_overlap].every(v=>typeof v==='number' && Number.isFinite(v)))
    throw new Error('l4_account_risk_limits_incomplete')
  const cooldownSymbols = await listActiveCooldownSymbols(env.KV)
  const unfillableCfg = resolveL4UnfillableFeedbackConfig(cfg)
  if (unfillableCfg.warnings.length > 0) {
    console.warn('[L4AccountContext] invalid position.l4UnfillableFeedback fields degraded:', unfillableCfg.warnings)
  }
  const heldSymbolSet = new Set(positions.map(row => row.symbol))
  const unfillableBlocked = options?.includeUnfillableFeedback !== false && unfillableCfg.values.enabled
    ? (await listUnfillableBuys(env, signalDate, unfillableCfg.values, heldSymbolSet)).blocked
    : []
  const precursorCfg = resolveDispositionPrecursorConfig(cfg)
  if (precursorCfg.warnings.length > 0) {
    console.warn('[L4AccountContext] invalid screener.dispositionPrecursor fields degraded:', precursorCfg.warnings)
  }
  let heldPrecursorForbidden: string[] = []
  if (precursorCfg.values.enabled && heldSymbolSet.size > 0) {
    try {
      const precursorHits = await loadDispositionPrecursorHits(env, signalDate, precursorCfg.values, {
        candidateSymbols: [...heldSymbolSet],
      })
      heldPrecursorForbidden = [...precursorHits.keys()].sort()
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      console.warn(`[L4AccountContext] disposition precursor attention read failed (fail-open): ${message}`)
      await recordPaperExecutionEvent(env, {
        tradeDate: signalDate,
        side: 'buy',
        eventType: 'paper_order',
        status: 'warning',
        reason: 'disposition_precursor_attention_read_failed',
        source: 'l4_account_context_v1',
        detail: { signal_date: signalDate, held_symbols: [...heldSymbolSet], fail_open: true, error: message },
      }).catch(() => {})
    }
  }
  const restrictedNonHeld = restrictionPolicy?.hardBlockedSymbols.size
    ? [...restrictionPolicy.hardBlockedSymbols].filter((symbol) => !heldSymbolSet.has(symbol)).sort()
    : []
  const heldNoAddSymbols = dailyPlanOwner(env) ? positions.map(row => row.symbol) : []
  const forbiddenBuys = [...new Set([...vetoes,...cooldownSymbols,...unfillableBlocked,...heldPrecursorForbidden,...restrictedNonHeld,...heldNoAddSymbols,...lockedSymbols])]
  // Primary reason priority (board#231 SPEC 12/24 + CR r1 F1 + Card #973):
  // veto original reason -> (buys_halted / beta_reference_halt in controller) -> halted_holding -> held_no_add -> trading_restriction -> disposition_precursor -> post_exit_cooldown -> unfillable -> unknown_source
  const forbiddenBuyReasonsMap = new Map<string, string>()
  const setForbiddenReason = (symbol: string, reason: string) => {
    if (!forbiddenBuyReasonsMap.has(symbol)) forbiddenBuyReasonsMap.set(symbol, reason)
  }
  for (const [symbol, reason] of vetoReasons) setForbiddenReason(symbol, reason)
  for (const symbol of lockedSymbols) setForbiddenReason(symbol, 'halted_holding')
  for (const symbol of heldNoAddSymbols) setForbiddenReason(symbol, 'held_no_add')
  for (const symbol of restrictedNonHeld) setForbiddenReason(symbol, 'trading_restriction')
  for (const symbol of heldPrecursorForbidden) setForbiddenReason(symbol, 'disposition_precursor')
  for (const symbol of cooldownSymbols) setForbiddenReason(symbol, 'post_exit_cooldown')
  for (const symbol of unfillableBlocked) setForbiddenReason(symbol, 'unfillable')
  for (const symbol of forbiddenBuys) setForbiddenReason(symbol, 'unknown_source')
  const forbiddenBuyReasons: Record<string, string> = Object.fromEntries(
    [...forbiddenBuyReasonsMap.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
  )
  return { execution_policy:env.PAPER_INTRADAY_ENTRY_OWNER ?? 'legacy',schema_version: 'l4-account-context-v1', account_id: 1, signal_date: signalDate,
    active_plan_id: finalHead?.plan_id ?? null, observed_at: paperExecutionDate().toISOString(), nav, available_cash: cash,
    complete: unchanged && currentPrices && corporate.complete && Number(pending?.n ?? 0) === 0 && Number(exitPending?.n ?? 0) === 0,
    holdings,
    locked_symbols: lockedSymbols, forbidden_buys: forbiddenBuys, forbidden_buy_reasons: forbiddenBuyReasons, name_caps:nameCaps,
    ...(haltedHoldings.length > 0 ? { halted_holdings: haltedHoldings } : {}),
    ...(riskDataUnavailable
      ? {
          risk_data_unavailable: true as const,
          risk_unavailable_layers: riskUnavailableLayers,
          risk_unavailable_reason: riskUnavailableReason,
        }
      : {}),
    risk_limits:riskLimits, fees:decisionFees(cfg.fees),
    account_anchor:{order_watermark:Number(finalOrder?.id ?? 0),cash:Number(account.cash),positions:finalPositions,settlement},
    valuation_source:intraday?'authoritative_intraday_quotes':'canonical_signal_close',
    settlement, corporate_receivables: corporate, in_flight_orders: Number(pending?.n ?? 0) + Number(exitPending?.n ?? 0) }
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & builder (additive only; D1 runtime untouched).
export const L4_ACCOUNT_CONTEXT_HEAD_PLAN_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = 1'

export const L4_ACCOUNT_CONTEXT_MAX_ORDER_ID_PG_SQL =
  'SELECT COALESCE(MAX(id), 0) AS id FROM paper.paper_orders WHERE account_id = 1'

export const L4_ACCOUNT_CONTEXT_CASH_PG_SQL =
  'SELECT cash FROM paper.paper_accounts WHERE id = 1'

export const L4_ACCOUNT_CONTEXT_POSITIONS_PG_SQL =
  'SELECT symbol, shares FROM paper.paper_positions WHERE account_id = 1 AND shares > 0'

export const L4_ACCOUNT_CONTEXT_POSITIONS_ORDERED_PG_SQL =
  'SELECT symbol, shares FROM paper.paper_positions WHERE account_id = 1 AND shares > 0 ORDER BY symbol ASC'

export const L4_ACCOUNT_CONTEXT_RUNNING_BUY_INTENTS_COUNT_PG_SQL =
  "SELECT COUNT(*) AS n FROM paper.paper_order_intents WHERE account_id = 1 AND status = 'running'"

export const L4_ACCOUNT_CONTEXT_SUBMITTING_EXIT_INTENTS_COUNT_PG_SQL =
  "SELECT COUNT(*) AS n FROM paper.paper_exit_intents WHERE account_id = 1 AND state = 'SUBMITTING'"

export const L4_ACCOUNT_CONTEXT_ACTIVE_REPLAN_REQUESTS_PG_SQL =
  'SELECT o.request_json FROM paper.l4_replan_outbox_v1 o ' +
  'JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = o.source_plan_id ' +
  "WHERE p.signal_date = $1 AND o.status <> 'expired'"

export function buildL4AccountContextStockSectorsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const params = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `SELECT symbol, sector FROM core.stocks WHERE symbol IN (${params})`
}
