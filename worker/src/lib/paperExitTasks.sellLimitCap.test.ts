import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { resolvePositionExitSellFill } from './paperExitTasks'
import { resolveFillSlippageTicks, resolveMarketSellFill } from './paperTradeMath'
import { stepDownTwPriceTicks } from './twMarketRules'
import { resolveAuthoritativeSellExecutionSnapshot } from './authoritativeExecutionSnapshot'
import {
  resolveTwEquityExecutionGate,
  resolveTwEquitySessionPhase,
  resolveTwLotFirstMatchGate,
  twLotFirstMatchMinute,
} from './twEquityMarketContract'
import type { IntradayOHLC } from './paperIntradayData'

const tw = (text: string) => Date.parse(`${text}+08:00`)
const iso = (ms: number) => new Date(ms).toISOString()
const MATCHED_NOW = tw('2026-11-30T09:20:00')
const BIDS_2072 = { bidPrices: [72.5, 72.2, 71.9, 68.9, 68], bidVolumes: [78, 26, 1, 1, 450] }

// 2072 odd-lot book as recorded at the incident (paper_orders id 114): source 09:00:59,
// confirmed 09:01:18 as quote_session_static_book, i.e. before the 09:10 odd-lot first match.
function incidentBook2072(): IntradayOHLC {
  return {
    last: 75, bid: 72.5, ask: 75.6, lotType: 'odd_lot', source: 'shioaji',
    quoteTime: iso(tw('2026-11-30T09:00:59')), confirmationTime: iso(tw('2026-11-30T09:01:18')),
    confirmationMode: 'quote_session_static_book', sessionEpoch: 1, streamHeartbeatAgeMs: 400,
    ...BIDS_2072, askPrices: [75.6], askVolumes: [100], volumeUnit: 'shares',
  } as IntradayOHLC
}

// Same bids on a book that has been through the first match (static, confirmed by a live stream).
function matchedOddBook(overrides: Partial<IntradayOHLC> = {}, nowMs = MATCHED_NOW): IntradayOHLC {
  return {
    last: 75, bid: 72.5, ask: 75.6, lotType: 'odd_lot', source: 'shioaji',
    quoteTime: iso(nowMs - 10_000), confirmationTime: iso(nowMs - 100),
    confirmationMode: 'quote_session_static_book', sessionEpoch: 1, streamHeartbeatAgeMs: 400,
    ...BIDS_2072, askPrices: [75.6], askVolumes: [100], volumeUnit: 'shares',
    ...overrides,
  } as IntradayOHLC
}

function boardBook(bid: number, bidPrices: number[], bidLots: number[], nowMs = MATCHED_NOW): IntradayOHLC {
  return {
    last: bid, bid, ask: bidPrices[0] + 1, lotType: 'board_lot', source: 'shioaji',
    quoteTime: iso(nowMs - 200), bidPrices, bidVolumes: bidLots,
    askPrices: [bidPrices[0] + 1], askVolumes: [10], volumeUnit: 'lots',
  } as IntradayOHLC
}

const DEFAULT_SOURCE_MAX_AGE_MS = { boardLot: 3_000, oddLot: 600_000 }
const exitFill = (shares: number, books: Parameters<typeof resolvePositionExitSellFill>[1], slippageTicks = 1, extra: { limitDown?: number | null; nowMs?: number } = {}) =>
  resolvePositionExitSellFill(shares, books, { slippageTicks, sourceMaxAgeMs: DEFAULT_SOURCE_MAX_AGE_MS, nowMs: extra.nowMs ?? MATCHED_NOW, limitDown: extra.limitDown })

test('2072 incident book (pre-match static odd-lot book) fills nothing', () => {
  const fill = exitFill(486, { oddLot: incidentBook2072() }, 1, { nowMs: tw('2026-11-30T09:01:18') })
  assert.equal(fill.fillable, false)
  assert.equal(fill.filledShares, undefined)
  assert.equal(fill.reason, 'tw_equity_odd_lot_waiting_first_match')
  // Still the 09:00:59 book confirmed at 09:01:18, read after 09:10: nothing proves it survived the first match.
  const later = exitFill(486, { oddLot: incidentBook2072() }, 1, { nowMs: tw('2026-11-30T09:12:00') })
  assert.equal(later.fillable, false)
  assert.equal(later.reason, 'tw_equity_book_predates_first_match')
})

test('carried-over static book: trusted only once re-confirmed after first match + deferral window', () => {
  // board#816 Rule ③ bounds single-symbol odd-lot static books to l5OddLot (default 600s).
  // A pre-first-match book from 09:05:00 (480s old at 09:13:00 <= 600s) tests the 2-minute deferral window:
  const carried = (confirmed: string, source = '2026-11-30T09:05:00') => ({
    ...incidentBook2072(), quoteTime: iso(tw(source)), confirmationTime: iso(tw(confirmed)),
  }) as IntradayOHLC
  const settling = exitFill(486, { oddLot: carried('2026-11-30T09:11:30') }, 1, { nowMs: tw('2026-11-30T09:11:30') })
  assert.equal(settling.reason, 'tw_equity_book_predates_first_match', 'inside the 2-minute deferred-opening window')
  const settled = exitFill(486, { oddLot: carried('2026-11-30T09:13:00') }, 1, { nowMs: tw('2026-11-30T09:13:00') })
  assert.equal(settled.fillable, true, 'residual bids that survived the first match are real')
  assert.deepEqual([settled.limitPrice, settled.filledShares, settled.price], [72.4, 78, 72.5])
  const symbolEvent = exitFill(486, { oddLot: { ...carried('2026-11-30T09:13:00'), confirmationMode: 'symbol_event' } as IntradayOHLC }, 1, { nowMs: tw('2026-11-30T09:13:00') })
  assert.equal(symbolEvent.reason, 'tw_equity_book_predates_first_match', 'only a stream-confirmed static book carries over')
  // A 09:00:59 book read at 09:13:00 is 721s old (>600s single-symbol cap) and now fails closed under Rule ③.
  const overSingleSymbolCap = exitFill(486, { oddLot: carried('2026-11-30T09:13:00', '2026-11-30T09:00:59') }, 1, { nowMs: tw('2026-11-30T09:13:00') })
  assert.equal(overSingleSymbolCap.fillable, false)
  assert.equal(overSingleSymbolCap.reason, 'authoritative_snapshot_not_ready:execution_book_stale_or_incomplete')
})

test('matched static book: protective limit stops the sweep at best bid - fillSlippageTicks', () => {
  const fill = exitFill(486, { oddLot: matchedOddBook() })
  assert.equal(fill.fillable, true)
  assert.equal(fill.limitPrice, 72.4, 'best bid 72.5 minus one 0.1 tick')
  assert.equal(fill.filledShares, 78)
  assert.equal(fill.price, 72.5)
  assert.equal(fill.complete, false)
  assert.equal(fill.detail.remaining_shares, 408)
  assert.equal(fill.detail.slippage_ticks, 1)
  assert.deepEqual(fill.detail.leg_limit_prices, { odd_lot: 72.4 })
})

test('fillSlippageTicks drives the limit: 0, 2 and 3 ticks', () => {
  const zero = exitFill(486, { oddLot: matchedOddBook() }, 0)
  assert.deepEqual([zero.limitPrice, zero.filledShares], [72.5, 78])
  const two = exitFill(486, { oddLot: matchedOddBook() }, 2)
  assert.deepEqual([two.limitPrice, two.filledShares], [72.3, 78], '72.2 is below a 72.3 limit')
  const three = exitFill(486, { oddLot: matchedOddBook() }, 3)
  assert.deepEqual([three.limitPrice, three.filledShares], [72.2, 104])
  assert.ok(Math.abs(three.price! - (72.5 * 78 + 72.2 * 26) / 104) < 1e-9)
})

test('resolveFillSlippageTicks sanitizes trading:config.position.fillSlippageTicks', () => {
  assert.equal(resolveFillSlippageTicks({ position: { fillSlippageTicks: 2 } } as any), 2)
  assert.equal(resolveFillSlippageTicks({ position: { fillSlippageTicks: 0 } } as any), 0)
  assert.equal(resolveFillSlippageTicks({ position: {} } as any), 1, 'missing key falls back to the KV default')
  assert.equal(resolveFillSlippageTicks({ position: { fillSlippageTicks: -3 } } as any), 0)
  assert.equal(resolveFillSlippageTicks({ position: { fillSlippageTicks: '2' } } as any), 2)
  assert.equal(resolveFillSlippageTicks({ position: { fillSlippageTicks: 1.7 } } as any), 1)
  assert.equal(resolveFillSlippageTicks({ position: { fillSlippageTicks: 'x' } } as any), 1)
})

test('tick steps cross band edges with the lower band tick', () => {
  assert.equal(stepDownTwPriceTicks(100, 1), 99.9, '100 -> 99.9, not 99.5')
  assert.equal(stepDownTwPriceTicks(50, 1), 49.95)
  assert.equal(stepDownTwPriceTicks(10, 2), 9.98)
  assert.equal(stepDownTwPriceTicks(500, 1), 499.5)
  assert.equal(stepDownTwPriceTicks(1000, 1), 999)
  assert.equal(stepDownTwPriceTicks(100.5, 2), 99.9, '100.5 -> 100 -> 99.9')
  assert.equal(stepDownTwPriceTicks(0.01, 3), 0.01, 'never below one tick')
  assert.equal(stepDownTwPriceTicks(72.5, 0), 72.5)
  // Single-price sell paths (EOD / 13:24 force close / auto swap / rescore) use the same tick walk.
  assert.equal(resolveMarketSellFill({ currentPrice: 100, bestBid: 100, slippageTicks: 1 }).fillPrice, 99.9)
  assert.equal(resolveMarketSellFill({ currentPrice: 1000, bestBid: 1000, slippageTicks: 1 }).fillPrice, 999)
})

test('board lot: limit crosses the 100 band edge and leaves lower bids unfilled', () => {
  const fill = exitFill(3000, { boardLot: boardBook(100, [100, 99.9, 99.5], [1, 1, 5]) })
  assert.equal(fill.limitPrice, 99.9)
  assert.equal(fill.filledShares, 2000)
  assert.equal(fill.price, 99.95)
  assert.equal(fill.detail.remaining_shares, 1000)
  const full = exitFill(2000, { boardLot: boardBook(71.7, [71.7, 71.6], [3, 5]) })
  assert.deepEqual([full.complete, full.filledShares, full.price, full.reason], [true, 2000, 71.7, 'board_lot_sell_fill'])
})

test('board lot before the 09:00 opening match does not fill', () => {
  const now = tw('2026-11-30T08:59:30')
  const fill = exitFill(1000, { boardLot: boardBook(71.7, [71.7], [3], now) }, 1, { nowMs: now })
  assert.equal(fill.fillable, false)
  assert.equal(fill.reason, 'tw_equity_board_lot_waiting_open_match')
})

test('mixed board + odd lot: each leg uses its own book limit', () => {
  const fill = exitFill(1486, { boardLot: boardBook(73, [73, 72.9, 70], [1, 1, 9]), oddLot: matchedOddBook() })
  assert.deepEqual(fill.detail.leg_limit_prices, { board_lot: 72.9, odd_lot: 72.4 })
  const legs = fill.detail.leg_fills as Array<{ lot_type: string; shares: number; limit_price: number }>
  assert.deepEqual(legs.map((leg) => [leg.lot_type, leg.shares, leg.limit_price]), [['board_lot', 1000, 72.9], ['odd_lot', 78, 72.4]])
  assert.equal(fill.filledShares, 1078)
  assert.equal(fill.limitPrice, 72.4, 'intent limit is the lowest filled-leg limit')
  assert.equal(fill.detail.remaining_shares, 408)
})

test('best bid missing or disagreeing with depth fails closed', () => {
  assert.equal(exitFill(486, { oddLot: matchedOddBook({ bid: undefined }) }).reason, 'tw_equity_exit_best_bid_missing')
  assert.equal(exitFill(486, { oddLot: matchedOddBook({ bid: 0 }) }).fillable, false)
  const mismatch = exitFill(486, { oddLot: matchedOddBook({ bid: 73 }) })
  assert.equal(mismatch.fillable, false)
  assert.equal(mismatch.reason, 'tw_equity_exit_best_bid_depth_mismatch')
})

test('protective limit never goes below the down-limit price', () => {
  const fill = exitFill(486, { oddLot: matchedOddBook() }, 3, { limitDown: 72.4 })
  assert.equal(fill.limitPrice, 72.4)
  assert.equal(fill.filledShares, 78)
  assert.equal(fill.detail.limit_down, 72.4)
  const wrongBand = exitFill(486, { oddLot: matchedOddBook() }, 1, { limitDown: 73 })
  assert.equal(wrongBand.limitPrice, 72.4, 'a band above the best bid is not this stock\'s band: no floor')
})

test('zero-volume depth levels do not shift volumes onto other prices', () => {
  const fill = exitFill(486, { oddLot: matchedOddBook({ bidPrices: [72.5, 72.4, 72.3], bidVolumes: [78, 0, 450] }) }, 2)
  assert.equal(fill.limitPrice, 72.3)
  assert.equal(fill.filledShares, 486)
  assert.ok(Math.abs(fill.price! - (72.5 * 78 + 72.3 * 408) / 486) < 1e-9, 'the 450 shares sit at 72.3, not 72.4')
  const snapshot = resolveAuthoritativeSellExecutionSnapshot({
    limitPrice: 72.3, lotType: 'odd_lot', nowMs: MATCHED_NOW, sourceMaxAgeMs: DEFAULT_SOURCE_MAX_AGE_MS,
    observations: [{ source: 'shioaji_hub', lotType: 'odd_lot', bid: 72.5, ask: 75.6, bidPrices: [72.5, 72.4, 72.3], bidVolumes: [78, 0, 450],
      askPrices: [75.6], askVolumes: [100], volumeUnit: 'shares', sourceTime: iso(MATCHED_NOW - 100), receivedAt: iso(MATCHED_NOW - 50) }],
  })
  assert.deepEqual([snapshot.observations[0].bidPrices, snapshot.observations[0].bidVolumes], [[72.5, 72.3], [78, 450]])
})

test('partial then retry: cumulative sold never exceeds the position', () => {
  const first = exitFill(486, { oddLot: matchedOddBook() })
  const remaining = 486 - first.filledShares!
  // Next poll: the consumed 72.5 level is gone, best bid moved to 72.2.
  const second = exitFill(remaining, { oddLot: matchedOddBook({ bid: 72.2, bidPrices: [72.2, 71.9, 68.9, 68], bidVolumes: [26, 1, 1, 450] }) })
  assert.equal(second.limitPrice, 72.1)
  assert.equal(second.filledShares, 26)
  assert.equal(first.filledShares! + second.filledShares! + (remaining - second.filledShares!), 486)
  assert.equal(remaining - second.filledShares!, 382)
})

test('odd-lot first match is dated: 09:10 until 2026-12-06, 09:00 from 2026-12-07', () => {
  assert.equal(twLotFirstMatchMinute('odd_lot', tw('2026-12-04T09:05:00')), 9 * 60 + 10)
  assert.equal(twLotFirstMatchMinute('odd_lot', tw('2026-12-07T09:05:00')), 9 * 60)
  assert.equal(twLotFirstMatchMinute('board_lot', tw('2026-11-30T09:05:00')), 9 * 60)
  assert.equal(resolveTwEquitySessionPhase(new Date(tw('2026-11-30T09:10:30'))), 'odd_lot_first_match')
  assert.equal(resolveTwEquitySessionPhase(new Date(tw('2026-11-30T09:05:00'))), 'continuous')
  assert.equal(resolveTwEquitySessionPhase(new Date(tw('2026-12-07T09:00:30'))), 'odd_lot_first_match')
  assert.equal(resolveTwEquitySessionPhase(new Date(tw('2026-12-07T09:10:30'))), 'continuous')
  // New regime: 08:30-09:00 is indicative matching only, the first real match is 09:00.
  assert.equal(resolveTwLotFirstMatchGate({ lotType: 'odd_lot', nowMs: tw('2026-12-07T08:45:00'), bookSourceTime: iso(tw('2026-12-07T08:44:55')) }).allowed, false)
  assert.equal(resolveTwLotFirstMatchGate({ lotType: 'odd_lot', nowMs: tw('2026-12-07T09:01:00'), bookSourceTime: iso(tw('2026-12-07T08:59:55')) }).reason, 'tw_equity_book_predates_first_match')
  assert.equal(resolveTwLotFirstMatchGate({ lotType: 'odd_lot', nowMs: tw('2026-12-07T09:01:00'), bookSourceTime: iso(tw('2026-12-07T09:00:30')) }).allowed, true)
  assert.equal(resolveTwLotFirstMatchGate({ lotType: 'odd_lot', nowMs: tw('2026-12-04T09:05:00'), bookSourceTime: iso(tw('2026-12-04T09:04:55')) }).allowed, false)
  assert.equal(resolveTwLotFirstMatchGate({ lotType: 'odd_lot', nowMs: tw('2026-11-30T09:20:00'), bookSourceTime: iso(tw('2026-11-27T13:29:00')) }).reason, 'tw_equity_book_predates_first_match', 'previous-day book')
  assert.equal(resolveTwLotFirstMatchGate({ lotType: 'odd_lot', nowMs: tw('2026-11-30T09:20:00'), bookSourceTime: null }).reason, 'tw_equity_book_source_time_missing')
})

test('entry gate rejects a book that predates the first match', () => {
  const blocked = resolveTwEquityExecutionGate({ now: new Date(tw('2026-11-30T09:12:00')), lotType: 'odd_lot', marketDataLotType: 'odd_lot', bookSourceTime: iso(tw('2026-11-30T09:00:59')) })
  assert.deepEqual([blocked.allowed, blocked.reason], [false, 'tw_equity_book_predates_first_match'])
  const allowed = resolveTwEquityExecutionGate({ now: new Date(tw('2026-11-30T09:12:00')), lotType: 'odd_lot', marketDataLotType: 'odd_lot', bookSourceTime: iso(tw('2026-11-30T09:11:30')) })
  assert.equal(allowed.allowed, true)
  const carried = resolveTwEquityExecutionGate({ now: new Date(tw('2026-11-30T09:13:00')), lotType: 'odd_lot', marketDataLotType: 'odd_lot',
    bookSourceTime: iso(tw('2026-11-30T09:00:59')), bookConfirmationMode: 'quote_session_static_book', bookConfirmedAt: iso(tw('2026-11-30T09:12:59')) })
  assert.equal(carried.allowed, true)
  const legacy = resolveTwEquityExecutionGate({ now: new Date(tw('2026-11-30T09:12:00')), lotType: 'odd_lot', marketDataLotType: 'odd_lot' })
  assert.equal(legacy.allowed, true, 'callers without a book keep the previous gate')
  const entry = readFileSync('src/lib/paperEntryTasks.ts', 'utf8')
  assert.ok(entry.includes('bookSourceTime: authoritativeSnapshot.selectedSourceTime'), 'entry gates on the book that prices the fill')
})

test('exit call sites pass the KV slippage and record the protective limit in the intent', () => {
  const exit = readFileSync('src/lib/paperExitTasks.ts', 'utf8')
  const depthCalls = exit.split('resolvePositionExitSellFill(').slice(1).filter((chunk) => !chunk.startsWith('\n  shares'))
  assert.equal(depthCalls.length, 4, 'full and partial, each with its retry refresh')
  for (const call of depthCalls) {
    assert.ok(call.slice(0, 300).includes('slippageTicks: resolveFillSlippageTicks(cfg)'))
    assert.ok(call.slice(0, 300).includes('limitDown: resolveTwEquityPriceBand('))
  }
  assert.equal(exit.split('resolveExitSellFill(activeQuote, resolveFillSlippageTicks(cfg))').length - 1, 3, 'force close + EOD full + EOD tp1, first try and retry alike')
  assert.ok(!/slippageTicks: \d/.test(exit), 'no hardcoded exit slippage')
  assert.ok(!/visibleBidPrices/.test(exit), 'no min-visible-bid sweep limit')
  assert.ok(!/fillPrice: sellFillPrice/.test(exit), 'intent limit is never back-derived from the fill')
  assert.equal(exit.split('limitPrice: sellFill.limitPrice,').length - 1, 2)
  assert.equal(exit.split('sellFill.legLimitPrices,').length - 1, 2, 'shadow snapshots use per-leg protective limits')
  for (const file of ['src/lib/paperWorkerTasks.ts']) {
    const sells = readFileSync(file, 'utf8').split('resolveMarketSellFill({').slice(1)
    assert.ok(sells.length >= 1)
    for (const call of sells) assert.ok(call.slice(0, 400).includes('slippageTicks: resolveFillSlippageTicks(cfg)'), file)
  }
})
