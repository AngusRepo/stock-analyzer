import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { withD1ReadRetry } from './d1TransientRetry'
import { intradayQuoteObservedAtMs, twDateAt } from './executionBookTiming'
import {
  resolveConfirmedHaltedHoldings,
  resolvePriorSessionHaltedValuationFallback,
  type ConfirmedHaltedHoldingsResult,
  type HaltedHoldingBlocker,
  type HaltedHoldingRecord,
} from './haltedHoldings'
import { computePaperTotalValue } from './paperAccountValue'
import { recordPaperExecutionEvent } from './paperExecutionEvents'
import { paperAccountId, paperExecutionNow } from './paperExecutionScope'
import type { IntradayOHLC } from './paperIntradayData'
import { getIntradayPriceMap } from './paperIntradayPriceCache'
import { getPrevTradingDay } from './paperMarketData'
import { batchGetClosingPricesByDomain } from './paperMarketDomainData'
import { quoteSessionDate } from './paperValuationDate'
import type { ValuationSubstituteEvidence } from './riskTypes'
import { loadCoreStockIdentitiesBySymbols, resolveVenue } from './stockIdentityMarketBridge'
import { resolveTwEquityPriceBand } from './twEquityMarketContract'

function positiveNumber(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) && n > 0 ? n : null
}

/**
 * Extracts a same-session broker quote when the quote was not fresh enough to be a live mark
 * (e.g., entry-side >90s quote from earlier today, Card #1023 SA #3). Rejects prior-session
 * or undated quotes so they still fall through to `prev_close`.
 */
function sameSessionStaleBrokerQuote(
  quote: IntradayOHLC | undefined,
  sessionDate: string,
  nowMs: number,
): { price: number; asOf: string; referencePrice: number | null } | null {
  if (!quote) return null
  const price = positiveNumber(quote.last)
  if (price == null) return null
  if (quote.lastTradeTime != null && quoteSessionDate(quote.lastTradeTime) !== sessionDate) return null
  const staticBook = quote.confirmationMode === 'quote_session_static_book'
  const explicitTs = staticBook
    ? (quote.confirmationTime ?? null)
    : (quote.lastTradeTime ?? quote.quoteTime ?? null)
  if (explicitTs != null) {
    if (quoteSessionDate(explicitTs) !== sessionDate) return null
    return { price, asOf: explicitTs, referencePrice: positiveNumber(quote.referencePrice) }
  }
  if (!quote.timingReceipt) return null
  const observedAtMs = intradayQuoteObservedAtMs(quote, nowMs)
  if (!Number.isFinite(observedAtMs) || twDateAt(observedAtMs) !== sessionDate) return null
  return {
    price,
    asOf: new Date(observedAtMs).toISOString(),
    referencePrice: positiveNumber(quote.referencePrice),
  }
}

const HALTED_VALUATION_BLOCKER_REASONS = new Set<HaltedHoldingBlocker['reason']>([
  'halt_corporate_action_during_suspension',
  'halt_missing_prior_trading_day',
  'halt_corporate_action_check_failed',
  'halt_post_exchange_valuation_uncomputable',
])

const STANDARD_TW_PRICE_BAND_VENUES = new Set(['TWSE', 'LISTED', 'OTC', 'TPEX'])

export interface ResolveHoldingValuationsParams<T extends { symbol: string }> {
  sessionDate: string
  positions: T[]
  /** Raw intraday broker quotes (passed to halted-holding resolution and live quote checks). */
  quoteMap: ReadonlyMap<string, IntradayOHLC>
  /**
   * Optional pre-filtered live quote prices (e.g. entry-side freshness gate `<= quoteMaxAgeMs.signal`).
   * When omitted, any positive finite `quote.last` in `quoteMap` is treated as live (exit semantics).
   */
  liveQuotePrices?: ReadonlyMap<string, number>
  /**
   * When `true` (exit path, Card #1017 E.6), `intraday_last` / `prev_close` substitutes only run when
   * at least one holding has an executable live quote (`connectionAlive !== false`).
   * Confirmed halted marks and resume-day prior-session halted marks still resolve for NAV valuation.
   */
  requireExecutableLiveQuoteForSubstitutes: boolean
  prevTradingDay?: string
  /** Wrap D1 previous-session close lookup in `withD1ReadRetry` (entry path) instead of swallowing errors. */
  useD1RetryForPrevClose?: boolean
  logPrefix?: string
}

export interface HoldingValuationsResult<T extends { symbol: string }> {
  effectivePriceMap: Map<string, number>
  liveQuotePrices: Map<string, number>
  liveQuoteSymbols: Set<string>
  fallbackPrices: Map<string, number>
  lockedSymbols: Set<string>
  substituteValuations: ValuationSubstituteEvidence[]
  /** Symbols valued via `prev_session_close` or `prior_session_halted_close` (not today's traded price). */
  prevCloseSymbols: string[]
  /** True whenever any holding used `prev_close` or resume-day `prior_session_halted_close`. */
  usesPrevCloseFallback: boolean
  /** Symbols valued via an in-hand earlier same-session broker quote (>signal max age) when KV lacked `intraday_last` (SA #3). */
  staleIntradayQuoteSymbols: string[]
  /** True whenever any holding used an earlier same-session broker quote fallback (must not trigger P9 or raise peak). */
  usesStaleIntradayQuoteFallback: boolean
  /** True when reading today's `intraday_last` KV cache failed and fell through to `prev_close`. */
  intradayCacheReadFailed: boolean
  intradayCacheFailedSymbols: string[]
  /** Resume-day prior-session halted records keyed by symbol (for upper-bound inspection). */
  priorHaltedRecords: Map<string, HaltedHoldingRecord>
  /** Intraday cache reference prices (if present) for holdings valued via `intraday_last`. */
  intradayReferencePrices: Map<string, number>
  missingValuationSymbols: string[]
  hasExecutableLiveQuote: boolean
  haltedResult: ConfirmedHaltedHoldingsResult
  haltedBlockedSymbols: Set<string>
  haltedQuotePositions: T[]
  missingQuotePositions: T[]
  prevTradingDayUsed: string | null
}

/**
 * Single unified holding valuation resolver shared by BOTH entry (`paperEntryTasks.ts`)
 * and exit (`paperExitTasks.ts`) paths (Card #1017 + Card #1023).
 *
 * Strict valuation priority for every holding:
 *   1. Live quote (`liveQuotePrices` / `quoteMap`)
 *   2. Confirmed halted holding prior last close (`resolveConfirmedHaltedHoldings`)
 *   3. Today's last traded price (`intraday_last` from KV cache, same `sessionDate` only)
 *   4. Previous session's exact close (`prev_close` from D1 `stock_prices`)
 *   5. Resume-day prior-session halted close (`resolvePriorSessionHaltedValuationFallback`)
 */
export async function resolveHoldingValuations<T extends { symbol: string }>(
  env: Bindings,
  params: ResolveHoldingValuationsParams<T>,
): Promise<HoldingValuationsResult<T>> {
  const {
    sessionDate,
    positions,
    quoteMap,
    requireExecutableLiveQuoteForSubstitutes,
    useD1RetryForPrevClose = false,
    logPrefix = '[HoldingValuation]',
  } = params

  const liveQuotePrices = new Map<string, number>()
  const liveQuoteSymbols = new Set<string>()
  const effectivePriceMap = new Map<string, number>()
  const fallbackPrices = new Map<string, number>()
  const lockedSymbols = new Set<string>()

  const getLivePrice = (symbol: string): number | null => {
    if (params.liveQuotePrices) {
      return positiveNumber(params.liveQuotePrices.get(symbol))
    }
    const quote = quoteMap.get(symbol)
    return quote ? positiveNumber(quote.last) : null
  }

  for (const pos of positions) {
    const symbol = String(pos.symbol)
    const livePrice = getLivePrice(symbol)
    if (livePrice != null) {
      liveQuotePrices.set(symbol, livePrice)
      liveQuoteSymbols.add(symbol)
      effectivePriceMap.set(symbol, livePrice)
      const rawQuote = quoteMap.get(symbol)
      if (rawQuote?.connectionAlive === false) {
        lockedSymbols.add(symbol)
      }
    }
  }

  const hasExecutableLiveQuote = positions.some((pos) => {
    const symbol = String(pos.symbol)
    const livePrice = liveQuotePrices.get(symbol)
    if (livePrice == null) return false
    const rawQuote = quoteMap.get(symbol)
    return rawQuote?.connectionAlive !== false
  })

  const rawMissingQuotePositions = positions.filter((pos) => !liveQuoteSymbols.has(String(pos.symbol)))
  const rawMissingQuoteSymbols = rawMissingQuotePositions.map((pos) => String(pos.symbol))

  const haltedResult: ConfirmedHaltedHoldingsResult = rawMissingQuoteSymbols.length > 0
    ? await resolveConfirmedHaltedHoldings(env, {
      sessionDate,
      symbols: rawMissingQuoteSymbols,
      mode: 'intraday',
      liveQuotes: quoteMap,
      reuseIntradayCache: true,
      refreshIfStale: true,
    })
    : {
      sessionDate,
      halted: new Map<string, HaltedHoldingRecord>(),
      confirmedHaltSymbols: new Set<string>(),
      confirmedHaltMeta: new Map(),
      blockers: [],
      cacheHit: false,
    }

  const confirmedHaltedMap = haltedResult.halted
  const confirmedHaltedSymbols = new Set<string>(confirmedHaltedMap.keys())
  const haltedBlockedSymbols = new Set<string>(
    haltedResult.blockers
      .filter((b) => HALTED_VALUATION_BLOCKER_REASONS.has(b.reason))
      .map((b) => b.symbol),
  )

  const haltedQuotePositions = rawMissingQuotePositions.filter((pos) => confirmedHaltedSymbols.has(String(pos.symbol)))
  const missingQuotePositions = positions.filter((pos) => {
    const symbol = String(pos.symbol)
    if (!liveQuoteSymbols.has(symbol)) {
      return !confirmedHaltedSymbols.has(symbol)
    }
    const rawQuote = quoteMap.get(symbol)
    return rawQuote?.connectionAlive === false
  })

  for (const [symbol, record] of confirmedHaltedMap) {
    effectivePriceMap.set(symbol, record.last_close)
    fallbackPrices.set(symbol, record.last_close)
    lockedSymbols.add(symbol)
  }
  for (const pos of missingQuotePositions) {
    lockedSymbols.add(String(pos.symbol))
  }

  const substituteValuations: ValuationSubstituteEvidence[] = []
  const prevCloseSymbolSet = new Set<string>()
  const staleIntradayQuoteSymbolSet = new Set<string>()
  const priorHaltedRecords = new Map<string, HaltedHoldingRecord>()
  const intradayReferencePrices = new Map<string, number>()
  let intradayCacheReadFailed = false
  let intradayCacheFailedSymbols: string[] = []
  let prevTradingDayUsed: string | null = params.prevTradingDay ?? null

  // A holding halted during today's session may have traded this morning: that trade is newer than the halt record's
  // close (dated before today). No trade seen today keeps the halted close; an unreadable cache cannot tell the two
  // apart, so the round is treated like any other previous-close round (no new P9 trigger, no peak update).
  const haltedToday = [...confirmedHaltedMap.values()].filter((record) => record.halt_start_date === sessionDate)
  if (haltedToday.length > 0) {
    const symbols = haltedToday.map((record) => record.symbol)
    try {
      const cached = await getIntradayPriceMap(env.KV, symbols)
      for (const symbol of symbols) {
        const snap = cached.get(symbol)
        const price = positiveNumber(snap?.price)
        if (!snap || price == null || quoteSessionDate(snap.quote_time ?? snap.as_of) !== sessionDate) continue
        effectivePriceMap.set(symbol, price)
        fallbackPrices.set(symbol, price)
      }
    } catch (error) {
      intradayCacheReadFailed = true
      intradayCacheFailedSymbols = [...symbols]
      for (const symbol of symbols) prevCloseSymbolSet.add(symbol)
      console.warn(`${logPrefix} intraday price cache lookup failed for holdings halted today:`, error)
    }
  }

  // Only a halt whose valuation is known to be unsafe blocks the previous-session close. A halt check that merely failed
  // (e.g. a transient D1 error) keeps it, so new buys are not stopped (as on main).
  const valuationCandidates = rawMissingQuoteSymbols.filter(
    (symbol) => !effectivePriceMap.has(symbol) && !haltedBlockedSymbols.has(symbol),
  )

  const allowSubstitutes = !requireExecutableLiveQuoteForSubstitutes || hasExecutableLiveQuote

  if (valuationCandidates.length > 0) {
    // Tier 1: Today's last traded price (`intraday_last`) from KV cache (same sessionDate only).
    if (allowSubstitutes) {
      const cachedIntraday = await getIntradayPriceMap(env.KV, valuationCandidates).catch((error) => {
        intradayCacheReadFailed = true
        intradayCacheFailedSymbols = [...new Set([...intradayCacheFailedSymbols, ...valuationCandidates])]
        console.warn(`${logPrefix} intraday price cache lookup failed (continuing to prev_close):`, error)
        return new Map<string, { price: number; quote_time: string | null; as_of: string; reference_price?: number | null }>()
      })
      for (const symbol of valuationCandidates) {
        const snap = cachedIntraday.get(symbol)
        if (!snap) continue
        const snapDate = snap.quote_time != null
          ? quoteSessionDate(snap.quote_time)
          : quoteSessionDate(snap.as_of)
        const price = positiveNumber(snap.price)
        if (snapDate === sessionDate && price != null) {
          effectivePriceMap.set(symbol, price)
          fallbackPrices.set(symbol, price)
          lockedSymbols.add(symbol)
          const refPrice = positiveNumber(snap.reference_price)
          if (refPrice != null) intradayReferencePrices.set(symbol, refPrice)
          substituteValuations.push({
            symbol,
            source: 'intraday_last',
            price,
            asOf: snap.quote_time ?? snap.as_of,
            via: 'intraday_price_cache',
          })
        }
      }

      // Tier 1b (Card #1023 SA #3): if KV lacked today's `intraday_last` (or KV read failed),
      // prefer an in-hand earlier same-session broker quote over `prev_close` for valuation,
      // while flagging `staleIntradayQuoteSymbols` so P9 neither newly triggers nor raises peak.
      const nowMs = paperExecutionNow()
      for (const symbol of valuationCandidates) {
        if (effectivePriceMap.has(symbol)) continue
        const stale = sameSessionStaleBrokerQuote(quoteMap.get(symbol), sessionDate, nowMs)
        if (!stale) continue
        effectivePriceMap.set(symbol, stale.price)
        fallbackPrices.set(symbol, stale.price)
        lockedSymbols.add(symbol)
        staleIntradayQuoteSymbolSet.add(symbol)
        if (stale.referencePrice != null) intradayReferencePrices.set(symbol, stale.referencePrice)
        substituteValuations.push({
          symbol,
          source: 'intraday_last',
          price: stale.price,
          asOf: stale.asOf,
        })
      }
    }

    // Tier 2: Previous session's exact close (`prev_close`), followed by Tier 3: resume-day prior-session halted close.
    const remainingCandidates = valuationCandidates.filter((symbol) => !effectivePriceMap.has(symbol))
    if (remainingCandidates.length > 0) {
      const resolvePrevCloseAndResume = async () => {
        const prevTradingDay = prevTradingDayUsed
          ?? await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV, sessionDate)
        prevTradingDayUsed = prevTradingDay
        const prevCloses = useD1RetryForPrevClose
          ? await withD1ReadRetry(
            'position_price_fallback',
            'stock_prices_session_close',
            () => batchGetClosingPricesByDomain(env, remainingCandidates, prevTradingDay),
          )
          : await batchGetClosingPricesByDomain(env, remainingCandidates, prevTradingDay)
            .catch(() => new Map<string, number>())
        if (allowSubstitutes) {
          for (const symbol of remainingCandidates) {
            const close = positiveNumber(prevCloses.get(symbol))
            if (close != null) {
              effectivePriceMap.set(symbol, close)
              fallbackPrices.set(symbol, close)
              lockedSymbols.add(symbol)
              prevCloseSymbolSet.add(symbol)
              substituteValuations.push({
                symbol,
                source: 'prev_close',
                price: close,
                priceDate: prevTradingDay,
                via: 'prev_session_close',
              })
            }
          }
        }
        const noPrevCloseSymbols = remainingCandidates.filter(
          (symbol) => !effectivePriceMap.has(symbol) && !prevCloses.has(symbol),
        )
        if (noPrevCloseSymbols.length > 0) {
          const priorHalted = await resolvePriorSessionHaltedValuationFallback(env, {
            previousSession: prevTradingDay,
            symbols: noPrevCloseSymbols,
            refreshTradeDate: sessionDate,
          })
          for (const [symbol, record] of priorHalted) {
            const price = positiveNumber(record.last_close)
            if (price != null) {
              effectivePriceMap.set(symbol, price)
              fallbackPrices.set(symbol, price)
              lockedSymbols.add(symbol)
              priorHaltedRecords.set(symbol, record)
              // Card #1023 #4: pre-halt close on a resume day is NOT today's traded price,
              // so BOTH entry and exit must treat it as a prev_close fallback (never seed/raise P9 peak).
              prevCloseSymbolSet.add(symbol)
              if (allowSubstitutes) {
                substituteValuations.push({
                  symbol,
                  source: 'prev_close',
                  price,
                  priceDate: record.price_date,
                  via: 'prior_session_halted_close',
                })
              }
            }
          }
        }
      }

      if (useD1RetryForPrevClose) {
        await resolvePrevCloseAndResume()
      } else {
        try {
          await resolvePrevCloseAndResume()
        } catch (error) {
          console.warn(`${logPrefix} prev_close / resume-day fallback failed (fail-closed):`, error)
        }
      }
    }
  }

  const missingValuationSymbols = positions
    .map((pos) => String(pos.symbol))
    .filter((symbol) => !effectivePriceMap.has(symbol))
  const prevCloseSymbols = [...prevCloseSymbolSet].sort()
  const staleIntradayQuoteSymbols = [...staleIntradayQuoteSymbolSet].sort()

  return {
    effectivePriceMap,
    liveQuotePrices,
    liveQuoteSymbols,
    fallbackPrices,
    lockedSymbols,
    substituteValuations,
    prevCloseSymbols,
    usesPrevCloseFallback: prevCloseSymbols.length > 0,
    staleIntradayQuoteSymbols,
    usesStaleIntradayQuoteFallback: staleIntradayQuoteSymbols.length > 0,
    intradayCacheReadFailed,
    intradayCacheFailedSymbols,
    priorHaltedRecords,
    intradayReferencePrices,
    missingValuationSymbols,
    hasExecutableLiveQuote,
    haltedResult,
    haltedBlockedSymbols,
    haltedQuotePositions,
    missingQuotePositions,
    prevTradingDayUsed,
  }
}

export interface P9UpperBoundProofResult {
  computable: boolean
  upperBoundNav: number | null
  reason: string | null
  uncomputableSymbols: string[]
  symbolUpperBounds: Record<string, number>
}

/**
 * Computes a conservative upper-bound portfolio NAV when any holding used `prev_close`
 * (or `intraday_last` KV lookup failed) so P9 may ONLY newly trigger if drawdown still
 * exceeds the threshold even when every `prev_close`-valued holding is at today's
 * maximum possible price (TWSE/OTC daily +10% limit-up).
 *
 * Returns `computable: false, upperBoundNav: null` whenever ANY `prev_close` holding's
 * daily upper bound cannot be proven (e.g., ROTC/emerging/unknown venue, post-exchange
 * resume day, missing band, or core stock identity read failure) — fail-safe against
 * false P9 triggers.
 */
export async function computeP9UpperBoundProofNav(
  env: Bindings,
  params: {
    positions: Array<{ symbol: string; shares: number }>
    valuation: Pick<
      HoldingValuationsResult<any>,
      'effectivePriceMap' | 'liveQuoteSymbols' | 'haltedResult' | 'prevCloseSymbols' | 'priorHaltedRecords' | 'intradayReferencePrices'
    > & { staleIntradayQuoteSymbols?: string[] }
    settledCash: number
    netUnsettledSettlement: number
    corporateReceivablesUpper: number
  },
): Promise<P9UpperBoundProofResult> {
  const { positions, valuation, settledCash, netUnsettledSettlement, corporateReceivablesUpper } = params
  const prevCloseSet = new Set(valuation.prevCloseSymbols)
  const staleQuoteSet = new Set(valuation.staleIntradayQuoteSymbols ?? [])
  const symbolsToCheckVenue = [...new Set([
    ...valuation.prevCloseSymbols,
    ...staleQuoteSet,
    ...valuation.intradayReferencePrices.keys(),
  ])]

  let identities = new Map<string, { market: string | null; listing_market?: string | null }>()
  if (symbolsToCheckVenue.length > 0) {
    try {
      identities = await loadCoreStockIdentitiesBySymbols(env, symbolsToCheckVenue, { requireQuerySuccess: true })
    } catch {
      return {
        computable: false,
        upperBoundNav: null,
        reason: 'stock_venue_lookup_failed',
        uncomputableSymbols: [...new Set([...valuation.prevCloseSymbols, ...staleQuoteSet])].sort(),
        symbolUpperBounds: {},
      }
    }
  }

  const symbolUpperBounds: Record<string, number> = {}
  const uncomputableSymbols: string[] = []
  let upperPositionsValue = 0

  for (const pos of positions) {
    const symbol = String(pos.symbol)
    const shares = Number(pos.shares ?? 0)
    if (!Number.isFinite(shares) || shares <= 0) continue

    const basePrice = positiveNumber(valuation.effectivePriceMap.get(symbol))
    if (basePrice == null) {
      uncomputableSymbols.push(symbol)
      continue
    }

    // Live quotes and confirmed halted holdings have exact intraday prices.
    if (valuation.liveQuoteSymbols.has(symbol) || (valuation.haltedResult.halted.has(symbol) && !prevCloseSet.has(symbol))) {
      symbolUpperBounds[symbol] = basePrice
      upperPositionsValue += basePrice * shares
      continue
    }

    if (prevCloseSet.has(symbol)) {
      // Post-exchange corporate-action resume days may carry special reference/band rules: uncomputable.
      const priorHalted = valuation.priorHaltedRecords.get(symbol)
      if (priorHalted && priorHalted.exchange_ratio != null) {
        uncomputableSymbols.push(symbol)
        continue
      }
      const identity = identities.get(symbol)
      const venue = identity ? String(resolveVenue(identity) ?? '').trim().toUpperCase() : ''
      if (!STANDARD_TW_PRICE_BAND_VENUES.has(venue)) {
        uncomputableSymbols.push(symbol)
        continue
      }
      const band = resolveTwEquityPriceBand(basePrice)
      if (band.limitUp == null || !Number.isFinite(band.limitUp) || band.limitUp < basePrice) {
        uncomputableSymbols.push(symbol)
        continue
      }
      symbolUpperBounds[symbol] = band.limitUp
      upperPositionsValue += band.limitUp * shares
      continue
    }

    if (staleQuoteSet.has(symbol)) {
      // Card #1023 SA #3: stale same-session broker quote (>signal max age) must not trigger P9;
      // require a provable standard TWSE/OTC daily limit-up from reference price, else uncomputable.
      const refPrice = valuation.intradayReferencePrices.get(symbol)
      if (refPrice == null) {
        uncomputableSymbols.push(symbol)
        continue
      }
      const identity = identities.get(symbol)
      const venue = identity ? String(resolveVenue(identity) ?? '').trim().toUpperCase() : ''
      if (!STANDARD_TW_PRICE_BAND_VENUES.has(venue)) {
        uncomputableSymbols.push(symbol)
        continue
      }
      const band = resolveTwEquityPriceBand(refPrice)
      if (band.limitUp == null || !Number.isFinite(band.limitUp) || band.limitUp < basePrice) {
        uncomputableSymbols.push(symbol)
        continue
      }
      symbolUpperBounds[symbol] = band.limitUp
      upperPositionsValue += band.limitUp * shares
      continue
    }

    // `intraday_last` substitute in a round where another holding used `prev_close`:
    // widen to daily limit-up if reference price + standard TWSE/OTC venue are known, else keep intraday_last.
    const refPrice = valuation.intradayReferencePrices.get(symbol)
    let upperPrice = basePrice
    if (refPrice != null) {
      const identity = identities.get(symbol)
      const venue = identity ? String(resolveVenue(identity) ?? '').trim().toUpperCase() : ''
      if (STANDARD_TW_PRICE_BAND_VENUES.has(venue)) {
        const band = resolveTwEquityPriceBand(refPrice)
        if (band.limitUp != null && Number.isFinite(band.limitUp) && band.limitUp > upperPrice) {
          upperPrice = band.limitUp
        }
      }
    }
    symbolUpperBounds[symbol] = upperPrice
    upperPositionsValue += upperPrice * shares
  }

  if (uncomputableSymbols.length > 0) {
    return {
      computable: false,
      upperBoundNav: null,
      reason: 'price_band_uncomputable',
      uncomputableSymbols: [...new Set(uncomputableSymbols)].sort(),
      symbolUpperBounds,
    }
  }

  const upperBoundNav = computePaperTotalValue({
    settledCash,
    positionsValue: upperPositionsValue,
    netUnsettledSettlement,
    corporateReceivablesValue: corporateReceivablesUpper,
  })
  return {
    computable: true,
    upperBoundNav,
    reason: null,
    uncomputableSymbols: [],
    symbolUpperBounds,
  }
}

export type SubstituteValuationAuditKind = 'derisk' | 'p9' | 'p9_deferred'

/**
 * Deduplicated substitute-valuation audit key with split namespace per kind
 * (`derisk` vs `p9` vs `p9_deferred`, Card #1023 #3 & #4) so a de-risk or deferred
 * audit never suppresses a subsequent P9 trigger audit for the same missing symbol set.
 */
export function buildSubstituteValuationAuditDedupKey(params: {
  kind: SubstituteValuationAuditKind
  accountId: number
  sessionDate: string
  symbols: readonly string[]
}): string {
  const sortedSymbols = [...new Set(params.symbols.map((s) => String(s).trim()).filter(Boolean))].sort()
  return `paper:substitute_valuation_audit:${params.kind}:${params.accountId}:${params.sessionDate}:${sortedSymbols.join(',')}`
}

/**
 * Records a deduplicated `snapshot_audit` event for substitute-price evaluation or
 * P9 prev_close deferral. KV read/write errors are caught and ignored so dedup KV
 * outages NEVER block sell/buy execution (Card #1023 #4).
 */
export async function recordSubstituteValuationAuditOnce(
  env: Bindings,
  params: {
    kind: SubstituteValuationAuditKind
    sessionDate: string
    symbols: readonly string[]
    side: 'buy' | 'sell'
    status: string
    reason: string
    detail: Record<string, unknown>
    source: string
  },
): Promise<boolean> {
  const dedupKey = buildSubstituteValuationAuditDedupKey({
    kind: params.kind,
    accountId: paperAccountId(),
    sessionDate: params.sessionDate,
    symbols: params.symbols,
  })
  const alreadyRecorded = await env.KV.get(dedupKey).catch(() => null)
  if (alreadyRecorded) return false
  await recordPaperExecutionEvent(env, {
    tradeDate: params.sessionDate,
    symbol: null,
    side: params.side,
    eventType: 'snapshot_audit',
    status: params.status,
    reason: params.reason,
    detail: params.detail,
    source: params.source,
  })
  await env.KV.put(dedupKey, '1', { expirationTtl: 36 * 3600 }).catch(() => undefined)
  return true
}
