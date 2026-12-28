import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { advancePaperExecutionClock, paperExecutionNow, withPaperExecutionScope } from './paperExecutionScope'
import { checkL4RotationGate, summarizeRotationGateBookTelemetry } from './l4RotationGate'
import { evaluateL4ExitDecision } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { atrPriorWarmupFromTrs } from './atrPriorWarmup'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { replacePendingBuyState } from './pendingBuyStore'
import { L4_ENTRY_CONTINUATION_UNTIL_NOTE } from './l4EntryContinuation'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { executionBookQuoteAgeMs, executionBookSourceFromLotType } from './executionBookTiming'
import { invalidateConfigCache } from './tradingConfig'

const STALE_ODD_BOOK = {
  status: 'stale_depth', symbol: '2327', lot_type: 'odd_lot', depth_available: false, message: null,
  confirmation_mode: 'stream_book_price_disagrees_with_tick', quote_age_ms: null, symbol_confirmation_age_ms: 4200,
  source_age_ms: 4300, stream_heartbeat_age_ms: 120, max_quote_age_ms: 1500, bidask_subscribed: true,
  bid_levels: 5, ask_levels: 5, bidask_event_count: 812, session_epoch: 7,
}

type TelemetryScenario = {
  nav: number
  creditEnd: number
  requestedShares?: number
  filledShares?: number
  boardAgeMs?: number | null
  oddAgeMs?: number | null
  boardMissingTimestamps?: boolean
  oddMissingTimestamps?: boolean
  boardPrice?: number
  oddPrice?: number
  boardFreshPriceOnCall?: { call: number; price: number }
  boardFreshZeroAskVolOnCall?: number
  oddLot503?: boolean
  boardLot503?: boolean
  oddMislabeled?: boolean
  oddFreshMislabeledOnCall?: number
  oddFreshMislabeledAgeMs?: number
  oddFresh503OnCall?: number
  latchAuthorization?: boolean
  unconditional?: boolean
  skipPendingCandidate?: boolean
  nowClock?: string
  continuationUntilClock?: string
  authDeadlineClock?: string
  advanceClockOnOrderbookFetchTo?: string
  riskHalt?: boolean
  entryOwner?: string
  killSwitch?: boolean
  maxDailyBuyOrders?: number
  maxPerSector?: number
  targetSector?: string
  extraUnfilledTarget?: { symbol: string; creditEnd: number }
  extraHeldPositions?: Array<{ symbol: string; shares: number; price: number; sector?: string }>
  seedPrices?: Array<{ symbol: string; id: number; sector?: string; closes: number[]; volume: number }>
}

async function runRotationTelemetryScenario(opts: TelemetryScenario) {
  const f = l4NativeFixture()
  const day = '2026-10-16'
  const at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
  const id = 'a'.repeat(64)
  const until = at(opts.continuationUntilClock ?? '13:20')
  const boardPx = opts.boardPrice ?? 101
  const oddPx = opts.oddPrice ?? 101
  const boardAge = opts.boardAgeMs === undefined ? 240 : opts.boardAgeMs
  const oddAge = opts.oddAgeMs === undefined ? 510 : opts.oddAgeMs
  let boardOrderbookCalls = 0
  let oddOrderbookCalls = 0
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = opts.entryOwner ?? SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: opts.killSwitch ?? RISK_CONFIG_FIXTURE.system.killSwitch },
    order: { ...RISK_CONFIG_FIXTURE.order, maxDailyBuyOrders: opts.maxDailyBuyOrders ?? RISK_CONFIG_FIXTURE.order.maxDailyBuyOrders },
    position: { ...RISK_CONFIG_FIXTURE.position, maxPerSector: opts.maxPerSector ?? RISK_CONFIG_FIXTURE.position.maxPerSector },
  }))
  if (opts.seedPrices?.length) {
    for (const s of opts.seedPrices) {
      f.sqls.core.prepare('INSERT OR REPLACE INTO stocks(id,symbol,name,market,sector) VALUES(?,?,?,?,?)')
        .run(s.id, s.symbol, 'fixture', 'TWSE', s.sector ?? 'TECH')
      s.closes.forEach((close, idx) => {
        const d = new Date(Date.UTC(2026, 8, 1 + idx)).toISOString().slice(0, 10)
        f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(?,?,?,?,?,?,?,?)')
          .run(s.id, d, close, close, close, close, close, s.volume)
        f.sqls.market.prepare("INSERT OR REPLACE INTO canonical_market_daily(stock_id,date,close,adj_close,volume,source,lineage_json,as_of_date) VALUES(?,?,?,?,?,'finlab.price','{}',?)")
          .run(s.symbol, d, close, close, s.volume, d)
      })
    }
  } else if (opts.targetSector || opts.extraHeldPositions?.some(p => p.sector)) {
    let nextId = 100
    if (opts.targetSector) {
      f.sqls.core.prepare('INSERT OR REPLACE INTO stocks(id,symbol,name,market,sector) VALUES(?,?,?,?,?)')
        .run(nextId++, '2327', 'fixture', 'TWSE', opts.targetSector)
    }
    for (const p of opts.extraHeldPositions ?? []) {
      if (p.sector) {
        f.sqls.core.prepare('INSERT OR REPLACE INTO stocks(id,symbol,name,market,sector) VALUES(?,?,?,?,?)')
          .run(nextId++, p.symbol, 'fixture', 'TWSE', p.sector)
      }
    }
  }
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))

  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const isOrderbookUrl = url.endsWith('/orderbooks') || url.includes('/orderbook/')
    if (isOrderbookUrl && opts.advanceClockOnOrderbookFetchTo) {
      const targetNow = at(opts.advanceClockOnOrderbookFetchTo)
      if (paperExecutionNow() < targetNow) advancePaperExecutionClock(targetNow)
    }
    const effectiveNow = paperExecutionNow()
    const nowIso = new Date(effectiveNow).toISOString()
    if (odd && isOrderbookUrl) oddOrderbookCalls += 1
    if (!odd && isOrderbookUrl) boardOrderbookCalls += 1
    const monitoring = {
      symbol: '2327', last: boardPx, price: boardPx, open: 100, high: boardPx, low: 100,
      reference_price: 100, total_volume: 100000, bid: boardPx - 0.5, ask: boardPx, ts: nowIso,
    }
    if (odd && isOrderbookUrl && (opts.oddLot503 || (opts.oddFresh503OnCall != null && oddOrderbookCalls === opts.oddFresh503OnCall))) {
      return Response.json({
        detail: {
          status: 'empty', count: 0, error_count: 1, data: {},
          errors: { '2327': STALE_ODD_BOOK }, lot_type: 'odd_lot',
        },
      }, { status: 503 })
    }
    if (!odd && opts.boardLot503 && isOrderbookUrl) {
      return Response.json({
        detail: {
          status: 'empty', count: 0, error_count: 1, data: {},
          errors: { '2327': { ...STALE_ODD_BOOK, lot_type: 'board_lot' } }, lot_type: 'board_lot',
        },
      }, { status: 503 })
    }
    const mislabelThisOddCall = odd && isOrderbookUrl && (
      opts.oddMislabeled === true
      || (opts.oddFreshMislabeledOnCall != null && oddOrderbookCalls === opts.oddFreshMislabeledOnCall)
    )
    const px = !odd && isOrderbookUrl && opts.boardFreshPriceOnCall && boardOrderbookCalls === opts.boardFreshPriceOnCall.call
      ? opts.boardFreshPriceOnCall.price
      : (odd ? oddPx : boardPx)
    const age = mislabelThisOddCall && opts.oddFreshMislabeledAgeMs !== undefined
      ? opts.oddFreshMislabeledAgeMs
      : (odd ? oddAge : boardAge)
    const missingTs = odd ? opts.oddMissingTimestamps : opts.boardMissingTimestamps
    const tsIso = missingTs ? null : (age != null ? new Date(effectiveNow - age).toISOString() : nowIso)
    const lotType = odd && !mislabelThisOddCall ? 'odd_lot' : 'board_lot'
    const zeroFreshAskVol = !odd && isOrderbookUrl && opts.boardFreshZeroAskVolOnCall != null && boardOrderbookCalls === opts.boardFreshZeroAskVolOnCall
    const book = {
      symbol: '2327', status: 'ok',
      source_time: tsIso, received_at: tsIso, confirmed_at: tsIso,
      quote_age_ms: age, source_age_ms: age,
      lot_type: lotType, volume_unit: lotType === 'odd_lot' ? 'shares' : 'lots',
      last: px, price: px, bid: px - 0.5, ask: px,
      bid_prices: [px - 0.5, px - 1, px - 1.5, px - 2, px - 2.5],
      ask_prices: [px, px + 0.5, px + 1, px + 1.5, px + 2],
      bid_volumes: Array(5).fill(10000), ask_volumes: zeroFreshAskVol ? Array(5).fill(0) : Array(5).fill(10000),
    }
    if (url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '2327': monitoring } })
    if (url.endsWith('/orderbooks')) return Response.json({ data: { '2327': book } })
    if (url.includes('/orderbook/')) return Response.json({ data: book })
    if (url.includes('/snapshot/')) return Response.json({ data: monitoring })
    if (url.includes('trend')) return Response.json({ slope_5min: .002 })
    throw new Error('unseeded_native_source:' + url)
  }

  const base: any = {
    schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
    signal_date: '2026-10-15', plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
    nav_at_decision: opts.nav,
    account_anchor: { order_watermark: 0, cash: opts.nav, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '3374': 0, '2327': .125, ...(opts.extraUnfilledTarget ? { [opts.extraUnfilledTarget.symbol]: .125 } : {}) },
    targets: {
      '3374': { weight: 0, current_weight: .05, locked: false, expected_return_gross: .01 },
      '2327': { weight: .125, current_weight: 0, locked: false, expected_return_gross: .03 },
      ...(opts.extraUnfilledTarget ? { [opts.extraUnfilledTarget.symbol]: { weight: .125, current_weight: 0, locked: false, expected_return_gross: .02 } } : {}),
    },
    constraints: { exposure_cap: .45, name_cap: .125, min_weight: .03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: opts.extraUnfilledTarget ? 3 : 2, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)

  if (opts.latchAuthorization !== false) {
    const open = at('09:00')
    const bars = [100, 100, 100, 101].flatMap((close, n) =>
      Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })),
    )
    const signal: any = {
      tradeDate: day, nowMs: at('09:20'), label: 'start', bars,
      benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      previousClose: 100, benchmarkPreviousClose: 100, previousSession: '2026-10-15',
      benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
      quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103,
      ...(opts.authDeadlineClock ? { entryDeadlineMs: at(opts.authDeadlineClock) } : {}),
      boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    }
    const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
    await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved))
  }

  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
    pendingBuys: opts.skipPendingCandidate ? [] : [{
      symbol: '2327', name: 'fixture', signal: 'HOLD', confidence: .5, ml_entry_price: 100,
      ml_stop_loss: null, ml_target1: null, ml_target2: null,
      reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
    }],
  }))

  const filled = opts.filledShares ?? 0
  if (filled > 0 && opts.requestedShares) {
    const a = {
      schema: 'l4-entry-authorization-v1', id: `${id}:${review.checksum}:${day}:2327`, planId: id, review: review.checksum,
      tradeDate: day, symbol: '2327', requestedShares: opts.requestedShares, maxPrice: 103,
      grossBudget: opts.requestedShares * 103, expiresAtMs: at('09:50'),
    }
    f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,'2327','buy',?,101,?,?,'${day} 01:25:00')`)
      .run(filled, filled * 101, JSON.stringify({ l4_plan_id: id, entry_authorization: a, paper_child_terminal: true, [L4_ENTRY_CONTINUATION_UNTIL_NOTE]: until }))
  }

  const exitRule = opts.unconditional
    ? { mode: 'unconditional', reason: 'unconditional_test' }
    : {
      mode: 'selected_ready_or_filled',
      reason: 'synthetic_sealed_rotation',
      expiry: 'retain_until_next_seal',
      credits: [
        { symbol: '2327', credit_start: 0, credit_end: opts.creditEnd },
        ...(opts.extraUnfilledTarget ? [{ symbol: opts.extraUnfilledTarget.symbol, credit_start: 0, credit_end: opts.extraUnfilledTarget.creditEnd }] : []),
      ],
    }
  const plan = {
    ...base,
    execution_review: review,
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: { '3374': exitRule },
    },
  }

  f.ports.nowMs = opts.nowClock ? at(opts.nowClock) : (filled > 0 ? at('10:00') : at('09:31'))
  const positions = [
    { symbol: '3374', shares: 2000, entry_date: '2026-10-15' },
    ...(filled > 0 ? [{ symbol: '2327', shares: filled, entry_date: day }] : []),
    ...(opts.extraHeldPositions ?? []).map(p => ({ symbol: p.symbol, shares: p.shares, entry_date: '2026-10-15' })),
  ]
  const prices = new Map<string, number>([
    ['3374', 20],
    ['2327', boardPx],
    ...(opts.extraHeldPositions ?? []).map((p): [string, number] => [p.symbol, p.price]),
  ])
  const risk = {
    halt: opts.riskHalt ?? false, maxPositionPct: f.cfg.circuit.maxPositionPct,
    buyConfThreshold: .6, sellConfThreshold: .65, targetExposurePct: .8,
  } as any

  try {
    const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '3374', reduceShares: 2000, nav: opts.nav, cfg: f.cfg, positions, prices, risk,
    }))).result

    boardOrderbookCalls = 0
    oddOrderbookCalls = 0
    const exitDecision = (await withPaperExecutionScope(f.ports, () => evaluateL4ExitDecision(f.env, {
      tradeDate: day, symbol: '3374', shares: 2000, originalShares: 2000, currentPrice: 20,
      l4CurrentNav: opts.nav, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions, prices, cfg: f.cfg, risk,
    }))).result

    const events = f.sqls.paper.prepare(
      "SELECT symbol, side, event_type, status, reason, source, detail_json FROM paper_execution_events WHERE source='l4_sealed_rotation_v1' ORDER BY id",
    ).all() as Array<{ symbol: string; side: string; event_type: string; status: string; reason: string; source: string; detail_json: string }>

    return {
      gate,
      exitDecision,
      events: events.map((row) => ({ ...row, detail: JSON.parse(row.detail_json) })),
    }
  } finally {
    f.close()
  }
}

test('CARD-761 unit: executionBookSourceFromLotType, executionBookQuoteAgeMs, and summarizeRotationGateBookTelemetry never impute missing values', () => {
  assert.equal(executionBookSourceFromLotType('board_lot'), 'board')
  assert.equal(executionBookSourceFromLotType('odd_lot'), 'odd_lot')
  assert.equal(executionBookSourceFromLotType(null), null)
  assert.equal(executionBookSourceFromLotType(undefined), null)

  const now = Date.parse('2026-10-16T09:30:00.000+08:00')
  assert.equal(executionBookQuoteAgeMs(undefined, now), null)
  assert.equal(executionBookQuoteAgeMs(null, now), null)
  assert.equal(executionBookQuoteAgeMs({}, now), null)
  assert.equal(executionBookQuoteAgeMs({ quoteAgeMs: 0 }, now), 0)
  assert.equal(executionBookQuoteAgeMs({ quoteAgeMs: 325 }, now), 325)
  assert.equal(
    executionBookQuoteAgeMs({
      timingReceipt: { requestStartedAtMs: now - 50, responseReceivedAtMs: now - 10, quoteAgeMs: 200, sourceAgeMs: 220 },
    }, now),
    250,
  )
  assert.equal(executionBookQuoteAgeMs({ quoteTime: new Date(now - 750).toISOString() }, now), 750)
  assert.equal(executionBookQuoteAgeMs({ quoteTime: new Date(now + 100).toISOString() }, now), null)
  // M9 guard: when timingReceipt is present but invalid, MUST return null and NEVER fall back to broker quoteAgeMs/quoteTime.
  assert.strictEqual(
    executionBookQuoteAgeMs({
      timingReceipt: { requestStartedAtMs: now - 10, responseReceivedAtMs: now - 50, quoteAgeMs: 100, sourceAgeMs: 100 },
      quoteAgeMs: 120,
      confirmationTime: new Date(now - 120).toISOString(),
      quoteTime: new Date(now - 120).toISOString(),
    }, now),
    null,
  )
  assert.strictEqual(
    executionBookQuoteAgeMs({
      timingReceipt: { requestStartedAtMs: now - 50, responseReceivedAtMs: now + 10, quoteAgeMs: 100, sourceAgeMs: 100 },
      quoteAgeMs: 80,
      quoteTime: new Date(now - 80).toISOString(),
    }, now),
    null,
  )
  assert.strictEqual(
    executionBookQuoteAgeMs({
      timingReceipt: { requestStartedAtMs: now - 50, responseReceivedAtMs: now - 10, quoteAgeMs: -5, sourceAgeMs: 100 },
      quoteAgeMs: 80,
    }, now),
    null,
  )

  assert.deepEqual(
    summarizeRotationGateBookTelemetry(undefined),
    { book_source: null, signal_book_source: null, quote_age_ms: null, skip_stage: null },
  )
  assert.deepEqual(
    summarizeRotationGateBookTelemetry({ '2327': { grossCredit: 0, preparedGross: 0 } }),
    { book_source: null, signal_book_source: null, quote_age_ms: null, skip_stage: null },
  )
  assert.deepEqual(
    summarizeRotationGateBookTelemetry({ '2327': { grossCredit: 0, preparedGross: 0, skip_stage: 'no_pending_candidate' } }),
    { book_source: null, signal_book_source: null, quote_age_ms: null, skip_stage: 'no_pending_candidate' },
  )
  assert.deepEqual(
    summarizeRotationGateBookTelemetry({
      '2327': {
        grossCredit: 0, preparedGross: 0, book_source: 'odd_lot', signal_book_source: 'board',
        quote_age_ms: null, skip_stage: 'odd_lot_book_unavailable',
      },
    }),
    { book_source: 'odd_lot', signal_book_source: 'board', quote_age_ms: null, skip_stage: 'odd_lot_book_unavailable' },
  )
  assert.deepEqual(
    summarizeRotationGateBookTelemetry({
      '2327': { grossCredit: 0, preparedGross: 100000, book_source: 'board', signal_book_source: 'board', quote_age_ms: 120, skip_stage: null },
      '2330': { grossCredit: 0, preparedGross: 50000, book_source: 'odd_lot', signal_book_source: 'board', quote_age_ms: 480, skip_stage: 'odd_lot_book_unavailable' },
    }),
    { book_source: null, signal_book_source: 'board', quote_age_ms: null, skip_stage: 'odd_lot_book_unavailable' },
  )
  assert.deepEqual(
    summarizeRotationGateBookTelemetry({
      '2327': { grossCredit: 0, preparedGross: 0, book_source: 'board', signal_book_source: 'board', quote_age_ms: 120, skip_stage: 'no_entry_authorization' },
      '2330': { grossCredit: 0, preparedGross: 0, book_source: 'odd_lot', signal_book_source: 'odd_lot', quote_age_ms: null, skip_stage: 'odd_lot_book_unavailable' },
    }),
    { book_source: null, signal_book_source: null, quote_age_ms: null, skip_stage: null },
  )
})

test('CARD-761 (board): rotation gate records book_source=board and exact quote_age_ms on both satisfied and waiting events', async () => {
  // Whole-lot continuation (2,000 shares) with board_lot age=240ms while odd_lot returns 503.
  const satisfiedRun = await runRotationTelemetryScenario({
    nav: 4e6, requestedShares: 3000, filledShares: 1000, creditEnd: 303_000,
    boardAgeMs: 240, oddLot503: true,
  })
  assert.equal(satisfiedRun.gate.satisfied, true)
  assert.equal(satisfiedRun.gate.evidence!['2327'].preparedGross, 2000 * 101)
  assert.equal(satisfiedRun.gate.evidence!['2327'].book_source, 'board')
  assert.equal(satisfiedRun.gate.evidence!['2327'].signal_book_source, 'board')
  assert.equal(satisfiedRun.gate.evidence!['2327'].quote_age_ms, 240)
  assert.strictEqual(satisfiedRun.gate.evidence!['2327'].skip_stage, null)
  assert.equal(satisfiedRun.exitDecision?.action, 'full_sell')
  assert.equal(satisfiedRun.exitDecision?.sellShares, 2000)

  assert.equal(satisfiedRun.events.length, 1)
  assert.equal(satisfiedRun.events[0].status, 'ready')
  assert.equal(satisfiedRun.events[0].reason, 'l4_rotation_selected_leg_satisfied')
  assert.equal(satisfiedRun.events[0].detail.book_source, 'board')
  assert.equal(satisfiedRun.events[0].detail.signal_book_source, 'board')
  assert.equal(satisfiedRun.events[0].detail.quote_age_ms, 240)
  assert.strictEqual(satisfiedRun.events[0].detail.skip_stage, null)
  assert.equal(satisfiedRun.events[0].detail.gate.evidence['2327'].book_source, 'board')
  assert.equal(satisfiedRun.events[0].detail.gate.evidence['2327'].signal_book_source, 'board')
  assert.equal(satisfiedRun.events[0].detail.gate.evidence['2327'].quote_age_ms, 240)
  assert.strictEqual(satisfiedRun.events[0].detail.gate.evidence['2327'].skip_stage, null)

  // Waiting event (no entry authorization yet, mirroring 12/17 8932 prod evaluations) records board + exact age + skip_stage.
  const waitingRun = await runRotationTelemetryScenario({
    nav: 1.5e6, creditEnd: 101_000, boardAgeMs: 315, latchAuthorization: false,
  })
  assert.equal(waitingRun.gate.satisfied, false)
  assert.equal(waitingRun.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(waitingRun.gate.evidence!['2327'].book_source, 'board')
  assert.equal(waitingRun.gate.evidence!['2327'].signal_book_source, 'board')
  assert.equal(waitingRun.gate.evidence!['2327'].quote_age_ms, 315)
  assert.equal(waitingRun.gate.evidence!['2327'].skip_stage, 'no_entry_authorization')
  assert.equal(waitingRun.exitDecision, null)

  assert.equal(waitingRun.events.length, 1)
  assert.equal(waitingRun.events[0].status, 'pending')
  assert.equal(waitingRun.events[0].reason, 'l4_rotation_waiting_selected_leg')
  assert.equal(waitingRun.events[0].detail.book_source, 'board')
  assert.equal(waitingRun.events[0].detail.signal_book_source, 'board')
  assert.equal(waitingRun.events[0].detail.quote_age_ms, 315)
  assert.equal(waitingRun.events[0].detail.skip_stage, 'no_entry_authorization')
  assert.equal(waitingRun.events[0].detail.gate.evidence['2327'].book_source, 'board')
  assert.equal(waitingRun.events[0].detail.gate.evidence['2327'].signal_book_source, 'board')
  assert.equal(waitingRun.events[0].detail.gate.evidence['2327'].quote_age_ms, 315)
  assert.equal(waitingRun.events[0].detail.gate.evidence['2327'].skip_stage, 'no_entry_authorization')

  // Unconditional exit rules emit no rotation gate telemetry events.
  const uncond = await runRotationTelemetryScenario({ nav: 4e6, creditEnd: 100_000, unconditional: true })
  assert.equal(uncond.events.length, 0)
})

test('CARD-761 (odd_lot): rotation gate records book_source=odd_lot, signal_book_source, exact quote_age_ms, and null skip_stage on prepared legs', async () => {
  // Odd-lot continuation (500-share remainder) with odd_lot age=510ms (both signal and execution use odd_lot).
  const contOdd = await runRotationTelemetryScenario({
    nav: 4e6, requestedShares: 1500, filledShares: 1000, creditEnd: 151_500,
    boardAgeMs: 120, oddAgeMs: 510,
  })
  assert.equal(contOdd.gate.satisfied, true)
  assert.equal(contOdd.gate.evidence!['2327'].preparedGross, 500 * 101)
  assert.equal(contOdd.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(contOdd.gate.evidence!['2327'].signal_book_source, 'odd_lot')
  assert.equal(contOdd.gate.evidence!['2327'].quote_age_ms, 510)
  assert.strictEqual(contOdd.gate.evidence!['2327'].skip_stage, null)
  assert.equal(contOdd.events.length, 1)
  assert.equal(contOdd.events[0].reason, 'l4_rotation_selected_leg_satisfied')
  assert.equal(contOdd.events[0].detail.book_source, 'odd_lot')
  assert.equal(contOdd.events[0].detail.signal_book_source, 'odd_lot')
  assert.equal(contOdd.events[0].detail.quote_age_ms, 510)
  assert.strictEqual(contOdd.events[0].detail.skip_stage, null)

  // Fresh sub-1,000-share leg starts on board (signal=board, age=120ms, px=100), switches to odd_lot (execution=odd_lot, age=680ms, px=102).
  // Must record signal_book_source='board', book_source='odd_lot', quote_age_ms=680, skip_stage=null.
  const freshOdd = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 70_000, boardPrice: 100, oddPrice: 102,
    boardAgeMs: 120, oddAgeMs: 680,
  })
  assert.equal(freshOdd.gate.satisfied, true)
  assert.equal(freshOdd.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(freshOdd.gate.evidence!['2327'].signal_book_source, 'board')
  assert.equal(freshOdd.gate.evidence!['2327'].quote_age_ms, 680)
  assert.strictEqual(freshOdd.gate.evidence!['2327'].skip_stage, null)
  assert.equal(freshOdd.events.length, 1)
  assert.equal(freshOdd.events[0].detail.book_source, 'odd_lot')
  assert.equal(freshOdd.events[0].detail.signal_book_source, 'board')
  assert.equal(freshOdd.events[0].detail.quote_age_ms, 680)
  assert.strictEqual(freshOdd.events[0].detail.skip_stage, null)
  assert.equal(freshOdd.events[0].detail.gate.evidence['2327'].book_source, 'odd_lot')
  assert.equal(freshOdd.events[0].detail.gate.evidence['2327'].signal_book_source, 'board')
  assert.equal(freshOdd.events[0].detail.gate.evidence['2327'].quote_age_ms, 680)
  assert.strictEqual(freshOdd.events[0].detail.gate.evidence['2327'].skip_stage, null)
})

test('CARD-761 (odd_lot missing & mislabeled): missing/503/mislabeled odd-lot book records null age and exact skip_stage without backfill', async () => {
  // (a) Fresh sub-1,000-share leg: board book healthy (age=150ms), odd-lot book returns 503.
  // Event MUST record signal_book_source='board', book_source='odd_lot', quote_age_ms=null, skip_stage='odd_lot_book_unavailable'.
  const switched503 = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 50_000, boardAgeMs: 150, oddLot503: true,
  })
  assert.equal(switched503.gate.satisfied, false)
  assert.equal(switched503.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(switched503.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(switched503.gate.evidence!['2327'].signal_book_source, 'board')
  assert.strictEqual(switched503.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(switched503.gate.evidence!['2327'].skip_stage, 'odd_lot_book_unavailable')
  assert.equal(switched503.exitDecision, null)
  assert.equal(switched503.events.length, 1)
  assert.equal(switched503.events[0].reason, 'l4_rotation_waiting_selected_leg')
  assert.equal(switched503.events[0].detail.book_source, 'odd_lot')
  assert.equal(switched503.events[0].detail.signal_book_source, 'board')
  assert.strictEqual(switched503.events[0].detail.quote_age_ms, null)
  assert.equal(switched503.events[0].detail.skip_stage, 'odd_lot_book_unavailable')
  assert.strictEqual(switched503.events[0].detail.gate.evidence['2327'].quote_age_ms, null)

  // (b) Odd-lot continuation (oddLotOnly=true) with odd-lot book 503 -> signal_book_source=null, book_source='odd_lot', quote_age_ms=null.
  const cont503 = await runRotationTelemetryScenario({
    nav: 4e6, requestedShares: 1500, filledShares: 1000, creditEnd: 151_500,
    boardAgeMs: 150, oddLot503: true,
  })
  assert.equal(cont503.gate.satisfied, false)
  assert.equal(cont503.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(cont503.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.strictEqual(cont503.gate.evidence!['2327'].signal_book_source, null)
  assert.strictEqual(cont503.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(cont503.gate.evidence!['2327'].skip_stage, 'odd_lot_book_unavailable')
  assert.equal(cont503.events.length, 1)
  assert.equal(cont503.events[0].detail.book_source, 'odd_lot')
  assert.strictEqual(cont503.events[0].detail.signal_book_source, null)
  assert.strictEqual(cont503.events[0].detail.quote_age_ms, null)
  assert.equal(cont503.events[0].detail.skip_stage, 'odd_lot_book_unavailable')

  // (c) Odd-lot book responds status=ok, lot_type=odd_lot, but quote_age_ms=null and timestamps missing,
  // while board book had quote_age_ms=150. Must record book_source='odd_lot', quote_age_ms=null, skip_stage='odd_lot_snapshot_not_ready'.
  const oddMissingAge = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 50_000, boardAgeMs: 150, oddAgeMs: null, oddMissingTimestamps: true,
  })
  assert.equal(oddMissingAge.gate.satisfied, false)
  assert.equal(oddMissingAge.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(oddMissingAge.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(oddMissingAge.gate.evidence!['2327'].signal_book_source, 'board')
  assert.strictEqual(oddMissingAge.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(oddMissingAge.gate.evidence!['2327'].skip_stage, 'odd_lot_snapshot_not_ready')
  assert.equal(oddMissingAge.events.length, 1)
  assert.equal(oddMissingAge.events[0].detail.book_source, 'odd_lot')
  assert.equal(oddMissingAge.events[0].detail.signal_book_source, 'board')
  assert.strictEqual(oddMissingAge.events[0].detail.quote_age_ms, null)
  assert.equal(oddMissingAge.events[0].detail.skip_stage, 'odd_lot_snapshot_not_ready')

  // (d) Both board-lot and odd-lot books 503 -> fallback signalBook has no ask (:241).
  // Must distinguish from oddLotOnly odd-lot 503 (`cont503`) by recording skip_stage='board_book_unavailable_odd_lot_fallback_failed'.
  const both503 = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 50_000, boardLot503: true, oddLot503: true,
  })
  assert.equal(both503.gate.satisfied, false)
  assert.equal(both503.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(both503.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.strictEqual(both503.gate.evidence!['2327'].signal_book_source, null)
  assert.strictEqual(both503.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(both503.gate.evidence!['2327'].skip_stage, 'board_book_unavailable_odd_lot_fallback_failed')
  assert.equal(both503.events.length, 1)
  assert.equal(both503.events[0].detail.book_source, 'odd_lot')
  assert.strictEqual(both503.events[0].detail.signal_book_source, null)
  assert.strictEqual(both503.events[0].detail.quote_age_ms, null)
  assert.equal(both503.events[0].detail.skip_stage, 'board_book_unavailable_odd_lot_fallback_failed')

  // (d2) Board 503 -> fallback odd-lot signalBook succeeds, then odd-lot exec book returns 503 (:244).
  // Also records skip_stage='board_book_unavailable_odd_lot_fallback_failed' so BOTH fallback exits are distinct from oddLotOnly.
  const board503OddExec503 = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 50_000, boardLot503: true, oddFresh503OnCall: 2,
  })
  assert.equal(board503OddExec503.gate.satisfied, false)
  assert.equal(board503OddExec503.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(board503OddExec503.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(board503OddExec503.gate.evidence!['2327'].signal_book_source, 'odd_lot')
  assert.strictEqual(board503OddExec503.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(board503OddExec503.gate.evidence!['2327'].skip_stage, 'board_book_unavailable_odd_lot_fallback_failed')
  assert.equal(board503OddExec503.events.length, 1)
  assert.equal(board503OddExec503.events[0].detail.skip_stage, 'board_book_unavailable_odd_lot_fallback_failed')

  // (e) M8 part (i): fresh < 1,000-share leg switches to odd_lot, proxy returns mislabeled lot_type='board_lot' with valid age=190ms.
  // Must reject mislabeled book -> book_source='odd_lot', quote_age_ms=null, skip_stage='odd_lot_book_unavailable', preparedGross=0.
  const oddMislabeled = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 50_000, boardAgeMs: 150, oddAgeMs: 190, oddMislabeled: true,
  })
  assert.equal(oddMislabeled.gate.satisfied, false)
  assert.equal(oddMislabeled.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(oddMislabeled.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(oddMislabeled.gate.evidence!['2327'].signal_book_source, 'board')
  assert.strictEqual(oddMislabeled.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(oddMislabeled.gate.evidence!['2327'].skip_stage, 'odd_lot_book_unavailable')
  assert.equal(oddMislabeled.events.length, 1)
  assert.equal(oddMislabeled.events[0].detail.book_source, 'odd_lot')
  assert.equal(oddMislabeled.events[0].detail.signal_book_source, 'board')
  assert.strictEqual(oddMislabeled.events[0].detail.quote_age_ms, null)
  assert.equal(oddMislabeled.events[0].detail.skip_stage, 'odd_lot_book_unavailable')

  // (f) M8 part (ii): initial odd_lot read succeeds (lot_type='odd_lot', age=510ms), second fresh read returns mislabeled lot_type='board_lot' (age=190ms).
  // Kills M8: fresh read lot-match guard MUST record quote_age_ms=null (NOT 190, NOT 510) and skip_stage='odd_lot_fresh_book_unavailable'.
  const oddFreshMislabeled = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 50_000, boardAgeMs: 150, oddAgeMs: 510,
    oddFreshMislabeledOnCall: 2, oddFreshMislabeledAgeMs: 190,
  })
  assert.equal(oddFreshMislabeled.gate.satisfied, false)
  assert.equal(oddFreshMislabeled.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(oddFreshMislabeled.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(oddFreshMislabeled.gate.evidence!['2327'].signal_book_source, 'board')
  assert.strictEqual(oddFreshMislabeled.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(oddFreshMislabeled.gate.evidence!['2327'].skip_stage, 'odd_lot_fresh_book_unavailable')
  assert.equal(oddFreshMislabeled.events.length, 1)
  assert.equal(oddFreshMislabeled.events[0].detail.book_source, 'odd_lot')
  assert.equal(oddFreshMislabeled.events[0].detail.signal_book_source, 'board')
  assert.strictEqual(oddFreshMislabeled.events[0].detail.quote_age_ms, null)
  assert.equal(oddFreshMislabeled.events[0].detail.skip_stage, 'odd_lot_fresh_book_unavailable')

  // (g) Fresh odd_lot read returns 503 after initial odd_lot read succeeded -> quote_age_ms=null, skip_stage='odd_lot_fresh_book_unavailable'.
  const oddFresh503 = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 50_000, boardAgeMs: 150, oddAgeMs: 510, oddFresh503OnCall: 2,
  })
  assert.equal(oddFresh503.gate.satisfied, false)
  assert.equal(oddFresh503.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(oddFresh503.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.strictEqual(oddFresh503.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(oddFresh503.gate.evidence!['2327'].skip_stage, 'odd_lot_fresh_book_unavailable')
  assert.equal(oddFresh503.events[0].detail.skip_stage, 'odd_lot_fresh_book_unavailable')
})

test('CARD-761 (skip_stage coverage): non-odd-lot skip branches record exact skip_stage without altering gate decisions', async () => {
  // Board signal passes authorization (px=101 <= maxBuyPrice=103), switches to odd_lot where ask=105 > maxBuyPrice -> skip_stage='above_max_buy_price'.
  const aboveMax = await runRotationTelemetryScenario({
    nav: 600_000, creditEnd: 50_000, boardPrice: 101, oddPrice: 105, boardAgeMs: 220, oddAgeMs: 410,
  })
  assert.equal(aboveMax.gate.satisfied, false)
  assert.equal(aboveMax.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(aboveMax.gate.evidence!['2327'].signal_book_source, 'board')
  assert.equal(aboveMax.gate.evidence!['2327'].quote_age_ms, 410)
  assert.equal(aboveMax.gate.evidence!['2327'].skip_stage, 'above_max_buy_price')
  assert.equal(aboveMax.events[0].detail.skip_stage, 'above_max_buy_price')
  assert.equal(aboveMax.events[0].detail.signal_book_source, 'board')
  assert.equal(aboveMax.events[0].detail.book_source, 'odd_lot')

  // Whole-lot (>= 1,000-share) leg when board book is 503 while odd-lot book is healthy -> skip_stage='board_book_unavailable'.
  const boardDownWholeLot = await runRotationTelemetryScenario({
    nav: 4e6, creditEnd: 200_000, boardLot503: true, oddAgeMs: 420,
  })
  assert.equal(boardDownWholeLot.gate.satisfied, false)
  assert.equal(boardDownWholeLot.gate.evidence!['2327'].book_source, 'odd_lot')
  assert.equal(boardDownWholeLot.gate.evidence!['2327'].signal_book_source, 'odd_lot')
  assert.equal(boardDownWholeLot.gate.evidence!['2327'].quote_age_ms, 420)
  assert.equal(boardDownWholeLot.gate.evidence!['2327'].skip_stage, 'board_book_unavailable')
  assert.equal(boardDownWholeLot.events[0].detail.skip_stage, 'board_book_unavailable')

  // Missing pending candidate -> skip_stage='no_pending_candidate', book_source/signal_book_source/quote_age_ms all null.
  const noPending = await runRotationTelemetryScenario({
    nav: 1.5e6, creditEnd: 101_000, skipPendingCandidate: true,
  })
  assert.equal(noPending.gate.satisfied, false)
  assert.strictEqual(noPending.gate.evidence!['2327'].book_source, null)
  assert.strictEqual(noPending.gate.evidence!['2327'].signal_book_source, null)
  assert.strictEqual(noPending.gate.evidence!['2327'].quote_age_ms, null)
  assert.equal(noPending.gate.evidence!['2327'].skip_stage, 'no_pending_candidate')
  assert.equal(noPending.events[0].detail.skip_stage, 'no_pending_candidate')
  assert.strictEqual(noPending.events[0].detail.book_source, null)
  assert.strictEqual(noPending.events[0].detail.signal_book_source, null)

  // N6: latched authorization valid until 13:20 while continuation expires at 09:50 mid-round -> auth non-null, clock >= continuationUntilMs -> skip_stage='authorization_expired'.
  const expiredAuth = await runRotationTelemetryScenario({
    nav: 4e6, requestedShares: 3000, filledShares: 1000, creditEnd: 303_000, boardAgeMs: 260,
    authDeadlineClock: '13:20', continuationUntilClock: '09:50',
    nowClock: '09:49:59', advanceClockOnOrderbookFetchTo: '09:50:01',
  })
  assert.equal(expiredAuth.gate.satisfied, false)
  assert.equal(expiredAuth.gate.evidence!['2327'].book_source, 'board')
  assert.equal(expiredAuth.gate.evidence!['2327'].signal_book_source, 'board')
  assert.equal(expiredAuth.gate.evidence!['2327'].skip_stage, 'authorization_expired')
  assert.equal(expiredAuth.events[0].detail.skip_stage, 'authorization_expired')

  // N11 part (i): daily buy order cap hit -> skip_stage='position_or_order_cap'.
  const orderCap = await runRotationTelemetryScenario({
    nav: 1.5e6, creditEnd: 101_000, maxDailyBuyOrders: 0,
  })
  assert.equal(orderCap.gate.satisfied, false)
  assert.equal(orderCap.gate.evidence!['2327'].skip_stage, 'position_or_order_cap')
  assert.equal(orderCap.events[0].detail.skip_stage, 'position_or_order_cap')

  // N11 part (ii): sector cap hit -> skip_stage='sector_cap'.
  const sectorCap = await runRotationTelemetryScenario({
    nav: 1.5e6, creditEnd: 101_000, maxPerSector: 1, targetSector: 'Semiconductor',
    extraHeldPositions: [{ symbol: '2330', shares: 100, price: 100, sector: 'Semiconductor' }],
  })
  assert.equal(sectorCap.gate.satisfied, false)
  assert.equal(sectorCap.gate.evidence!['2327'].skip_stage, 'sector_cap')
  assert.equal(sectorCap.events[0].detail.skip_stage, 'sector_cap')

  // N7 + N18: risk.halt marks unfilled target ('2330') with 'replacement_entry_not_allowed' and leaves already-filled target ('2327') null.
  const halted = await runRotationTelemetryScenario({
    nav: 4e6, requestedShares: 1000, filledShares: 1000, creditEnd: 101_000,
    extraUnfilledTarget: { symbol: '2330', creditEnd: 50_000 }, riskHalt: true,
  })
  assert.equal(halted.gate.satisfied, false)
  assert.equal(halted.gate.reason, 'replacement_entry_not_allowed')
  assert.strictEqual(halted.gate.evidence!['2327'].skip_stage, null)
  assert.equal(halted.gate.evidence!['2330'].skip_stage, 'replacement_entry_not_allowed')
  assert.equal(halted.events[0].detail.skip_stage, 'replacement_entry_not_allowed')

  // N7b + N18: killSwitch marks unfilled target ('2330') with 'kill_switch' and leaves already-filled target ('2327') null.
  const killed = await runRotationTelemetryScenario({
    nav: 4e6, requestedShares: 1000, filledShares: 1000, creditEnd: 101_000,
    extraUnfilledTarget: { symbol: '2330', creditEnd: 50_000 }, killSwitch: true,
  })
  assert.equal(killed.gate.satisfied, false)
  assert.equal(killed.gate.reason, 'kill_switch')
  assert.strictEqual(killed.gate.evidence!['2327'].skip_stage, null)
  assert.equal(killed.gate.evidence!['2330'].skip_stage, 'kill_switch')
  assert.equal(killed.events[0].detail.skip_stage, 'kill_switch')

  // N15: high correlation with held peer ('2330' in a different sector) -> skip_stage='correlation_blocked'.
  const corrSeries = Array.from({ length: 25 }, (_, i) => 100 + (i % 5) * 3 + Math.floor(i / 5))
  const corrBlocked = await runRotationTelemetryScenario({
    nav: 1.5e6, creditEnd: 101_000, boardAgeMs: 210,
    extraHeldPositions: [{ symbol: '2330', shares: 100, price: 100, sector: 'Foundry' }],
    seedPrices: [
      { symbol: '2327', id: 101, sector: 'Passive', closes: corrSeries, volume: 10_000_000 },
      { symbol: '2330', id: 102, sector: 'Foundry', closes: corrSeries, volume: 10_000_000 },
    ],
  })
  assert.equal(corrBlocked.gate.satisfied, false)
  assert.equal(corrBlocked.gate.evidence!['2327'].skip_stage, 'correlation_blocked')
  assert.equal(corrBlocked.events[0].detail.skip_stage, 'correlation_blocked')

  // N16: G14 20d avg volume leaves zero participation capacity -> validateOrder rejects -> skip_stage='order_validation_rejected'.
  const orderRejected = await runRotationTelemetryScenario({
    nav: 1.5e6, creditEnd: 101_000, boardAgeMs: 210,
    seedPrices: [
      { symbol: '2327', id: 101, sector: 'Passive', closes: Array(25).fill(100), volume: 5 },
    ],
  })
  assert.equal(orderRejected.gate.satisfied, false)
  assert.equal(orderRejected.gate.evidence!['2327'].skip_stage, 'order_validation_rejected')
  assert.equal(orderRejected.events[0].detail.skip_stage, 'order_validation_rejected')

  // Fresh board book ask moves above limitPrice (101 -> 102) -> snapshot blocked -> skip_stage='board_fresh_snapshot_not_ready'.
  const freshNotReady = await runRotationTelemetryScenario({
    nav: 1.5e6, creditEnd: 101_000, boardPrice: 101, boardAgeMs: 210,
    boardFreshPriceOnCall: { call: 3, price: 102 },
  })
  assert.equal(freshNotReady.gate.satisfied, false)
  assert.equal(freshNotReady.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(freshNotReady.gate.evidence!['2327'].skip_stage, 'board_fresh_snapshot_not_ready')
  assert.equal(freshNotReady.events[0].detail.skip_stage, 'board_fresh_snapshot_not_ready')

  // N5: fresh board book stays ready (ask=101 <= limitPrice=101) with zero visible ask depth -> skip_stage='no_matchable_depth'.
  const noDepth = await runRotationTelemetryScenario({
    nav: 1.5e6, creditEnd: 101_000, boardPrice: 101, boardAgeMs: 210,
    boardFreshZeroAskVolOnCall: 3,
  })
  assert.equal(noDepth.gate.satisfied, false)
  assert.equal(noDepth.gate.evidence!['2327'].preparedGross, 0)
  assert.equal(noDepth.gate.evidence!['2327'].skip_stage, 'no_matchable_depth')
  assert.equal(noDepth.events[0].detail.skip_stage, 'no_matchable_depth')
})

test('CARD-761 (entry authorization events): intraday_technical_decision and paper_order_created record book_source and quote_age_ms', async () => {
  const day = '2026-10-16'
  const prevDay = '2026-10-15'
  const runEntryCase = async (opts: { cash: number; price: number; boardAgeMs: number; oddAgeMs: number; l4OddLot?: boolean; missingOrderbook?: boolean }) => {
    const f = l4NativeFixture()
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(opts.cash, opts.cash)
    f.cfg.position.minPositionValue = 30_000
    f.cfg.position.dailyBuyLimit = 1_000_000
    f.cfg.position.minCashToTrade = 100
    f.cfg.position.fillSlippageTicks = 0
    const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
    useV2PrivatePolicy(f.cfg, { schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: 'c'.repeat(64), l3_identity: l3 })
    f.ports.allocateL4Private = async () => { throw new Error('unused') }
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    invalidateConfigCache()
    f.kvs.set('trading:risk_config', JSON.stringify({
      ...RISK_CONFIG_FIXTURE,
      position: { ...RISK_CONFIG_FIXTURE.position, maxSingleNamePct: 0.5 },
      order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValuePct: 1, maxSingleOrderValue: 10_000_000 },
    }))
    f.kvs.set('ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS,
      recent_accuracy_30d: .6,
      computed_at: `${prevDay}T14:40:00+08:00`,
      provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
    }))
    f.sqls.core.exec(
      `INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','fixture','TWSE');
       INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('${prevDay}',30000,10,'green'),('2026-10-14',30000,10,'green')`,
    )
    f.sqls.market.exec(
      `INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('${prevDay}',.6,60);
       INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at)
         VALUES('${prevDay}','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','${prevDay}T14:00:00Z');
       INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume)
         VALUES(1,'${prevDay}',${opts.price},${opts.price},${opts.price},${opts.price},${opts.price},10000000)`,
    )
    f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({
      label: 'bull_market', runDate: prevDay, computedAt: `${prevDay}T14:00:00Z`,
    })))
    const checkedIso = new Date(Date.parse(`${day}T08:30:00+08:00`)).toISOString()
    f.kvs.set('market:trading_restrictions:checked_at', checkedIso)
    f.kvs.set('market:trading_restrictions:refresh_status', JSON.stringify({
      status: 'success', trade_date: day, checked_at: checkedIso,
    }))
    f.kvs.set(`market:trading_restrictions:checked_at:${day}`, checkedIso)
    f.kvs.set(`market:trading_restrictions:refresh_status:${day}`, JSON.stringify({
      status: 'success', trade_date: day, checked_at: checkedIso,
    }))
    f.seedRiskQuality(prevDay)
    f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').run('l3-fixture', 'cohort-fixture', 'a'.repeat(64), 'b'.repeat(64))
    f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))

    const id = 'a'.repeat(64)
    const at = (clock: string) => Date.parse(`${day}T${clock}:00+08:00`)
    const weight = opts.l4OddLot ? 0.08 : 0.25
    const base: any = {
      schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
      execution_scope: 'private_research',
      signal_date: prevDay, plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
      l3_identity: l3,
      nav_at_decision: opts.cash,
      account_anchor: { order_watermark: 0, cash: opts.cash, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      weights: { '2330': weight },
      targets: { '2330': { weight, current_weight: 0, locked: false, expected_return_gross: .03 } },
      constraints: { exposure_cap: .8, name_cap: .5, min_weight: .03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    }
    const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(id, prevDay, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
    await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)

    const open = at('09:00')
    const bars = [opts.price, opts.price, opts.price, opts.price + 1].flatMap((close, n) =>
      Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60000, open: close, high: close, low: close, close, volume: 100 })),
    )
    const signal: any = {
      tradeDate: day, nowMs: at('09:20'), label: 'start', bars,
      benchmarkBars: bars.map(b => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      previousClose: opts.price, benchmarkPreviousClose: 100, previousSession: prevDay,
      benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
      quote: { price: opts.price + 1, observedAtMs: at('09:20') }, limitUp: opts.price * 1.1, maxBuyPrice: opts.price + 3,
      boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    }
    const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
    await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2330', saved))

    f.ports.nowMs = at('09:30')
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
      const age = odd ? opts.oddAgeMs : opts.boardAgeMs
      const tsIso = new Date(f.ports.nowMs - age).toISOString()
      const px = opts.price + 1
      const book = {
        symbol: '2330', status: 'ok', source_time: tsIso, received_at: tsIso, confirmed_at: tsIso,
        quote_age_ms: age, source_age_ms: age, lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
        last: px, price: px, open: opts.price, high: px, low: opts.price, reference_price: opts.price, total_volume: 100000,
        bid: px - 0.5, ask: px, bid_prices: [px - 0.5, px - 1, px - 1.5, px - 2, px - 2.5],
        ask_prices: [px, px + 0.5, px + 1, px + 1.5, px + 2],
        bid_volume: 10000, ask_volume: 10000, bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000),
      }
      if (opts.missingOrderbook && (url.includes('orderbooks') || url.includes('/orderbook/'))) {
        return Response.json({
          detail: {
            status: 'empty', count: 0, error_count: 1, data: {},
            errors: { '2330': { ...STALE_ODD_BOOK, symbol: '2330', lot_type: odd ? 'odd_lot' : 'board_lot' } },
            lot_type: odd ? 'odd_lot' : 'board_lot',
          },
        }, { status: 503 })
      }
      if (opts.missingOrderbook && (url.includes('snapshots') || url.includes('/quotes') || url.includes('/snapshot/'))) {
        const snap = { symbol: '2330', last: px, price: px, open: opts.price, high: px, low: opts.price, reference_price: opts.price, total_volume: 100000 }
        return url.includes('/snapshot/') ? Response.json({ data: snap }) : Response.json({ data: { '2330': snap } })
      }
      if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) return Response.json({ data: { '2330': book } })
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: book })
      if (url.includes('trend')) return Response.json({ slope_5min: .002 })
      if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', fields: ['證券代號'], data: [] })
      if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
      return new Response('fixture: no upstream', { status: 503 })
    }

    try {
      await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
        tradeDate: day, sourceRecoDate: prevDay, status: 'ready',
        pendingBuys: [{
          symbol: '2330', name: 'fixture', signal: 'BUY', confidence: .9,
          ml_entry_price: opts.price, ml_stop_loss: opts.price * 0.9, ml_target1: opts.price * 1.1, ml_target2: opts.price * 1.2,
          reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'approve', risk_pct: .1, kelly_pct: null,
        }],
      }))
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      const tech = f.sqls.paper.prepare(
        "SELECT status, reason, detail_json FROM paper_execution_events WHERE event_type='intraday_technical_decision' AND source=? AND symbol='2330' ORDER BY id DESC LIMIT 1",
      ).get(SWING_POLICY_VERSION) as { status: string; reason: string; detail_json: string } | undefined
      const fill = f.sqls.paper.prepare(
        "SELECT status, reason, detail_json FROM paper_execution_events WHERE event_type='paper_order' AND reason IN ('paper_order_created','paper_order_partial_fill') AND symbol='2330' ORDER BY id DESC LIMIT 1",
      ).get() as { status: string; reason: string; detail_json: string } | undefined
      const fillDetail = fill
        ? (() => {
          const parsed = JSON.parse(fill.detail_json)
          return parsed.evidence_pointer ? JSON.parse(f.artifacts.get(parsed.evidence_pointer.r2_key)!).payload.detail : parsed
        })()
        : null
      return {
        techDetail: tech ? JSON.parse(tech.detail_json) : null,
        fillDetail,
        allEvents: f.sqls.paper.prepare('SELECT event_type, status, reason FROM paper_execution_events ORDER BY id').all(),
      }
    } finally {
      f.close()
    }
  }

  // Board-lot entry (1,000 shares @ 101, cash=1,000,000, weight=0.25 -> budget ~250k -> 2,000 shares on board book).
  const boardEntry = await runEntryCase({ cash: 1_000_000, price: 100, boardAgeMs: 180, oddAgeMs: 620, l4OddLot: false })
  assert.ok(boardEntry.techDetail, 'intraday_technical_decision event expected')
  assert.equal(boardEntry.techDetail.book_source, 'board')
  assert.equal(boardEntry.techDetail.quote_age_ms, 180)
  assert.ok(boardEntry.fillDetail, 'paper_order fill event expected: ' + JSON.stringify(boardEntry.allEvents))
  assert.equal(boardEntry.fillDetail.book_source, 'board')
  assert.equal(boardEntry.fillDetail.signal_book_source, 'board')
  assert.equal(boardEntry.fillDetail.quote_age_ms, 180)

  // Odd-lot entry (budget 800k * 0.08 = 64k @ 101 -> ~633 shares on odd-lot book with age=620ms).
  const oddEntry = await runEntryCase({ cash: 800_000, price: 100, boardAgeMs: 180, oddAgeMs: 620, l4OddLot: true })
  assert.ok(oddEntry.techDetail, 'intraday_technical_decision event expected')
  assert.equal(oddEntry.techDetail.book_source, 'board')
  assert.equal(oddEntry.techDetail.quote_age_ms, 180)
  assert.ok(oddEntry.fillDetail, 'paper_order odd-lot fill event expected: ' + JSON.stringify(oddEntry.allEvents))
  assert.equal(oddEntry.fillDetail.book_source, 'odd_lot')
  assert.equal(oddEntry.fillDetail.signal_book_source, 'board')
  assert.equal(oddEntry.fillDetail.quote_age_ms, 620)

  // Missing orderbook (degraded to lot-less monitoring snapshot with no timestamp): records null, never backfills 'board' or 0.
  const missingEntry = await runEntryCase({ cash: 1_000_000, price: 100, boardAgeMs: 180, oddAgeMs: 620, missingOrderbook: true })
  assert.ok(missingEntry.techDetail, 'intraday_technical_decision event expected on missing book')
  assert.strictEqual(missingEntry.techDetail.book_source, null)
  assert.strictEqual(missingEntry.techDetail.quote_age_ms, null)
  assert.strictEqual(missingEntry.fillDetail, null)
})
