// Card #816: Worker l5OddLot + oddLotConnectionAlive KV config, manifest parity, freshness gating, and 12/21 replay.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT,
  ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT,
  STREAM_HEARTBEAT_MAX_AGE_MS,
  oddLotBookBoardDeviationTicks,
  twPriceTickDistance,
  resolveAuthoritativeBuyExecutionSnapshot,
  resolveAuthoritativeSellExecutionSnapshot,
  type ExecutionBookObservation,
} from './authoritativeExecutionSnapshot'
import { shioajiBookObservation } from './paperExecutionBook'
import { batchGetExecutionOrderbooks, batchGetIntradayOHLC } from './paperIntradayData'
import { runIntradayCheck } from './paperEntryTasks'
import {
  DEFAULT_TRADING_CONFIG,
  EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT,
  executionQuoteMaxAgeMs,
  validateTradingConfig,
  type ExecutionQuoteMaxAgeMs,
  type TradingConfig,
} from './tradingConfig'
import { pollIntradayStopLoss } from './paperExitTasks'
import { checkL4RotationGate } from './l4RotationGate'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { atrPriorWarmupFromTrs } from './atrPriorWarmup'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { replacePendingBuyState } from './pendingBuyStore'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { L4_FEATURE_SCHEMA, L4_ACCEPTANCE_CHECKS } from './l4ReleaseEvidence'
import { useV2PrivatePolicy } from './l4NativeFixture.testSupport'

const cfgWith = (executionQuoteMaxAgeMs?: ExecutionQuoteMaxAgeMs): TradingConfig => ({
  ...DEFAULT_TRADING_CONFIG,
  position: {
    ...DEFAULT_TRADING_CONFIG.position,
    ...(executionQuoteMaxAgeMs !== undefined ? { executionQuoteMaxAgeMs } : {}),
  },
})

test('#816 KV manifest parity & backwards compatibility for position.executionQuoteMaxAgeMs', () => {
  const manifest = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
  const entry = manifest.keys['trading:config'].fields['position.executionQuoteMaxAgeMs']
  assert.ok(entry, 'position.executionQuoteMaxAgeMs must be registered in config/kv/manifest.json')
  assert.deepEqual(entry.default, EXECUTION_QUOTE_MAX_AGE_MS_DEFAULT)
  assert.equal(entry.default.l5OddLot, 600_000)
  assert.equal(entry.default.oddLotConnectionAlive, 60_000)
  assert.equal(entry.default.oddLotStaleBoardPriceMaxTicks, 5)
  assert.equal(entry.optional, true)
  // Must stay omitted from DEFAULT_TRADING_CONFIG so Paper grant identity and kv-config-drift stay unchanged.
  assert.equal((DEFAULT_TRADING_CONFIG.position as any).executionQuoteMaxAgeMs, undefined)

  // Legacy 4-key prod KV value remains valid and defaults optional odd-lot fields.
  const legacy4Key = { book: 1500, l5Board: 3000, l5OddLot: 10_000, signal: 90_000 }
  assert.deepEqual(validateTradingConfig(cfgWith(legacy4Key)).filter((e) => e.includes('executionQuoteMaxAgeMs')), [])
  assert.deepEqual(executionQuoteMaxAgeMs(cfgWith(legacy4Key)), {
    ...legacy4Key,
    oddLotConnectionAlive: 60_000,
    oddLotStaleBoardPriceMaxTicks: 5,
  })

  // 5-key and 6-key KV values validate and load cleanly.
  const m1c5Key = { book: 1500, l5Board: 3000, l5OddLot: 600_000, signal: 90_000, oddLotConnectionAlive: 60_000 }
  assert.deepEqual(validateTradingConfig(cfgWith(m1c5Key)).filter((e) => e.includes('executionQuoteMaxAgeMs')), [])
  assert.deepEqual(executionQuoteMaxAgeMs(cfgWith(m1c5Key)), { ...m1c5Key, oddLotStaleBoardPriceMaxTicks: 5 })

  const m1c6Key = { ...m1c5Key, oddLotStaleBoardPriceMaxTicks: 3 }
  assert.deepEqual(validateTradingConfig(cfgWith(m1c6Key)).filter((e) => e.includes('executionQuoteMaxAgeMs')), [])
  assert.deepEqual(executionQuoteMaxAgeMs(cfgWith(m1c6Key)), m1c6Key)

  // Out-of-bounds oddLotConnectionAlive, oddLotStaleBoardPriceMaxTicks, or l5OddLot > 1_800_000 fails closed.
  for (const bad of [
    { ...m1c5Key, l5OddLot: 1_800_001 },
    { ...m1c5Key, oddLotConnectionAlive: 4_999 },
    { ...m1c5Key, oddLotConnectionAlive: 300_001 },
    { ...m1c5Key, oddLotConnectionAlive: 60_000.5 },
    { ...m1c5Key, oddLotStaleBoardPriceMaxTicks: 0 },
    { ...m1c5Key, oddLotStaleBoardPriceMaxTicks: 21 },
    { ...m1c5Key, oddLotStaleBoardPriceMaxTicks: 3.5 },
    { ...m1c5Key, unknownField: 1 } as any,
  ]) {
    assert.throws(() => executionQuoteMaxAgeMs(cfgWith(bad)), /execution_quote_max_age_invalid/)
    assert.ok(validateTradingConfig(cfgWith(bad)).some((e) => e.includes('executionQuoteMaxAgeMs')))
  }
})

test('#816 Rules ②/③/④: odd-lot aged book passes up to 600s when connection alive, fails when dead or >600s; board-lot unchanged', () => {
  const nowMs = Date.parse('2026-12-21T09:41:12.000+08:00')
  const limits = { boardLot: 3_000, oddLot: 600_000, oddLotConnectionAlive: 60_000 }

  const makeOddObs = (
    sourceAgeMs: number,
    heartbeatAgeMs: number | null,
    opts?: { mode?: 'quote_session_static_book' | 'symbol_event'; connAlive?: boolean | null; withReceipt?: boolean },
  ): ExecutionBookObservation => {
    const mode = opts?.mode ?? 'quote_session_static_book'
    const base: ExecutionBookObservation = {
      source: 'shioaji_hub',
      lotType: 'odd_lot',
      bid: 44.2,
      ask: 44.4,
      bidPrices: [44.2, 44.1, 44.0, 43.9, 43.8],
      askPrices: [44.4, 44.5, 44.6, 44.7, 44.8],
      bidVolumes: [200, 200, 200, 200, 200],
      askVolumes: [200, 200, 200, 200, 200],
      volumeUnit: 'shares',
      sourceTime: new Date(nowMs - sourceAgeMs).toISOString(),
      receivedAt: new Date(nowMs - 50).toISOString(),
      ageMs: 50,
      sessionEpoch: 3,
      streamHeartbeatAgeMs: heartbeatAgeMs,
      oddLotConnectionAlive: opts?.connAlive,
      confirmationMode: mode,
    }
    if (opts?.withReceipt !== false) {
      base.timingReceipt = {
        requestStartedAtMs: nowMs - 80,
        responseReceivedAtMs: nowMs,
        quoteAgeMs: 0,
        sourceAgeMs,
      }
    }
    return base
  }

  for (const resolver of [resolveAuthoritativeBuyExecutionSnapshot, resolveAuthoritativeSellExecutionSnapshot]) {
    const limitPrice = resolver === resolveAuthoritativeBuyExecutionSnapshot ? 44.4 : 44.2
    const check = (obs: ExecutionBookObservation, sourceMaxAgeMs = limits) =>
      resolver({ limitPrice, lotType: 'odd_lot', nowMs, maxAgeMs: 1500, sourceMaxAgeMs, observations: [obs] })

    // 300s & 502s aged odd-lot book with 25s stream heartbeat PASSES (both with & without timingReceipt).
    assert.equal(check(makeOddObs(300_000, 25_000, { connAlive: true })).status, 'ready')
    assert.equal(check(makeOddObs(502_000, 25_000, { connAlive: true, withReceipt: false })).status, 'ready')

    // >600s odd-lot book FAILS even when connection is alive (50ms heartbeat).
    assert.equal(check(makeOddObs(601_000, 50, { connAlive: true })).status, 'blocked')
    assert.equal(check(makeOddObs(601_000, 50, { connAlive: true, withReceipt: false })).status, 'blocked')

    // 90s odd-lot book FAILS when connection is dead (>60s heartbeat) or explicit oddLotConnectionAlive=false.
    assert.equal(check(makeOddObs(90_000, 61_000, { connAlive: false })).status, 'blocked')
    assert.equal(check(makeOddObs(90_000, 61_000, { withReceipt: false })).status, 'blocked')
    assert.equal(check(makeOddObs(90_000, 1_000, { connAlive: false })).status, 'blocked')
    assert.equal(check(makeOddObs(90_000, null)).status, 'blocked')

    // Aged odd-lot symbol_event (>10s short threshold) requires connection alive; missing or stale heartbeat fails closed.
    assert.equal(check(makeOddObs(30_000, 20_000, { mode: 'symbol_event' })).status, 'ready')
    assert.equal(check(makeOddObs(30_000, null, { mode: 'symbol_event' })).status, 'blocked')
    assert.equal(check(makeOddObs(30_000, 65_000, { mode: 'symbol_event' })).status, 'blocked')

    // Custom KV thresholds tighten both single-symbol cap and connection-alive window.
    assert.equal(check(makeOddObs(150_000, 25_000), { boardLot: 3_000, oddLot: 120_000, oddLotConnectionAlive: 60_000 }).status, 'blocked')
    assert.equal(check(makeOddObs(90_000, 25_000), { boardLot: 3_000, oddLot: 600_000, oddLotConnectionAlive: 20_000 }).status, 'blocked')
  }

  // Board-lot rules remain 100% unchanged: STREAM_HEARTBEAT_MAX_AGE_MS is still 10_000ms.
  assert.equal(STREAM_HEARTBEAT_MAX_AGE_MS, 10_000)
  assert.equal(ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT, 60_000)
  const boardDead = resolveAuthoritativeBuyExecutionSnapshot({
    limitPrice: 100.5,
    lotType: 'board_lot',
    nowMs,
    maxAgeMs: 1500,
    sourceMaxAgeMs: limits,
    observations: [{
      source: 'shioaji_hub', lotType: 'board_lot', bid: 100, ask: 100.5,
      sourceTime: new Date(nowMs - 20_000).toISOString(),
      receivedAt: new Date(nowMs - 100).toISOString(),
      ageMs: 100, sessionEpoch: 3, streamHeartbeatAgeMs: 11_000,
      confirmationMode: 'quote_session_static_book',
    }],
  })
  assert.equal(boardDead.status, 'blocked', 'board-lot must still fail closed at 11s heartbeat (>10s)')
})

test('#816 end-to-end exit replay (12/21 6199 odd-lot holding): aged static book fills when connection alive, blocks when dead or >600s, and forwards KV thresholds to proxy', async () => {
  const runScenario = async (opts: {
    sourceAgeMs: number
    heartbeatAgeMs: number
    oddLotConnectionAlive?: boolean
    kvOverride?: ExecutionQuoteMaxAgeMs
  }) => {
    const f = l4NativeFixture()
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.ports.nowMs = Date.parse('2026-12-21T09:34:07+08:00')
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    if (opts.kvOverride) {
      f.cfg.position.executionQuoteMaxAgeMs = opts.kvOverride
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
    }
    const orderbookBodies: Array<Record<string, unknown>> = []
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      if (url.endsWith('/orderbooks') && init?.body) {
        orderbookBodies.push(JSON.parse(String(init.body)))
      }
      const srcIso = new Date(f.ports.nowMs - opts.sourceAgeMs).toISOString()
      const recvIso = new Date(f.ports.nowMs - 50).toISOString()
      const quote = {
        symbol: '6199', status: 'ok',
        confirmation_mode: 'quote_session_static_book', session_epoch: 3,
        source_time: srcIso, received_at: recvIso, confirmed_at: recvIso,
        quote_age_ms: 50, source_age_ms: opts.sourceAgeMs,
        stream_heartbeat_age_ms: opts.heartbeatAgeMs,
        odd_lot_connection_alive: opts.oddLotConnectionAlive ?? (opts.heartbeatAgeMs <= 60_000),
        lot_type: 'odd_lot', volume_unit: 'shares',
        last: 38, price: 38, open: 42, high: 42.5, low: 37.5, reference_price: 42, total_volume: 1000,
        bid: 37.95, ask: 38,
        bid_prices: [37.95, 37.9, 37.85, 37.8, 37.75], ask_prices: [38, 38.05, 38.1, 38.15, 38.2],
        bid_volumes: [500, 500, 500, 500, 500], ask_volumes: [500, 500, 500, 500, 500],
      }
      if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '6199': quote } })
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
      return new Response('not seeded', { status: 404 })
    }
    // 12/21 holding: 6199 (244 shares) below initial_stop 45 -> triggers protective exit.
    f.sqls.paper.exec("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop) VALUES(1,'6199','odd holding',244,50,50,'2026-12-18',45)")
    const risk: any = { halt: false, forceLiquidate: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 }
    try {
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))
      const sells = f.sqls.paper.prepare("SELECT shares, price FROM paper_orders WHERE symbol='6199' AND side='sell'").all() as any[]
      return { sells, orderbookBodies }
    } finally {
      f.close()
    }
  }

  // 300s aged odd-lot static book with 25s heartbeat -> fills and forwards default 600s/60s thresholds to proxy.
  const alive = await runScenario({ sourceAgeMs: 300_000, heartbeatAgeMs: 25_000 })
  assert.equal(alive.sells.length, 1, '300s odd-lot static book with live connection must execute protective exit')
  assert.equal(alive.sells[0].shares, 244)
  assert.ok(alive.orderbookBodies.some((b) => b.lot_type === 'odd_lot' && b.odd_lot_book_max_age_ms === 600_000 && b.odd_lot_connection_alive_max_age_ms === 60_000))

  // Dead connection (65s heartbeat) -> blocked!
  const dead = await runScenario({ sourceAgeMs: 90_000, heartbeatAgeMs: 65_000 })
  assert.equal(dead.sells.length, 0, 'dead stream (>60s) must block odd-lot exit fill')

  // Book aged >600s even with 1s heartbeat -> blocked!
  const expired = await runScenario({ sourceAgeMs: 605_000, heartbeatAgeMs: 1_000 })
  assert.equal(expired.sells.length, 0, 'odd-lot book >600s must fail closed even when connection is alive')

  // Custom KV tightening oddLotConnectionAlive to 20s blocks 25s heartbeat and forwards 20s to proxy.
  const customTight = await runScenario({
    sourceAgeMs: 90_000,
    heartbeatAgeMs: 25_000,
    oddLotConnectionAlive: true,
    kvOverride: { book: 1500, l5Board: 3000, l5OddLot: 600_000, signal: 90_000, oddLotConnectionAlive: 20_000, oddLotStaleBoardPriceMaxTicks: 3 },
  })
  assert.equal(customTight.sells.length, 0, 'KV oddLotConnectionAlive=20000 must reject 25s heartbeat')
  assert.ok(customTight.orderbookBodies.some((b) => b.odd_lot_connection_alive_max_age_ms === 20_000 && b.odd_lot_stale_board_price_max_ticks === 3))
})

test('#816 F1: all 3 mismatched board-lot vs stale odd-lot scenarios in pollIntradayStopLoss (6199 244 shares, 300s book 44.20/44.40)', async () => {
  // Reproduces Claude CR r1 F1 table end-to-end with realistic proxy behavior:
  // - Odd-lot book is 300s old at 44.20 / 44.40 (mid 44.30), connection alive (heartbeat 200ms).
  // - When board-lot trade price deviates > X ticks (5 ticks @ 0.05 = 0.25) outside [44.20, 44.40],
  //   proxy returns 503 stale_odd_lot_book_deviates_from_board_price and /quotes serves the fresh board price.
  // - When board-lot trade price is within X ticks (e.g. 44.20), proxy returns 200 with price = board_trade_price (44.20).
  const runF1Case = async (opts: {
    boardPrice: number
    stopPrice: number
    costPrice: number
    maxTicks?: number
  }) => {
    const f = l4NativeFixture()
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.ports.nowMs = Date.parse('2026-12-24T10:15:00+08:00')
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    const maxTicks = opts.maxTicks ?? ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT
    if (opts.maxTicks !== undefined) {
      f.cfg.position.executionQuoteMaxAgeMs = {
        book: 1500, l5Board: 3000, l5OddLot: 600_000, signal: 90_000,
        oddLotConnectionAlive: 60_000, oddLotStaleBoardPriceMaxTicks: opts.maxTicks,
      }
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
    }
    const bid1 = 44.2
    const ask1 = 44.4
    const deviationTicks = oddLotBookBoardDeviationTicks(opts.boardPrice, bid1, ask1)
    const deviatesBeyondX = deviationTicks > maxTicks + 1e-9

    f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
      const url = String(input)
      const srcIso = new Date(f.ports.nowMs - 300_000).toISOString()
      const recvIso = new Date(f.ports.nowMs - 50).toISOString()
      if (url.endsWith('/orderbooks')) {
        if (deviatesBeyondX) {
          return Response.json({
            detail: {
              status: 'empty', count: 0, error_count: 1, data: {}, lot_type: 'odd_lot',
              errors: {
                '6199': {
                  status: 'stale_depth', symbol: '6199', lot_type: 'odd_lot',
                  confirmation_mode: 'stale_odd_lot_book_deviates_from_board_price',
                  source_age_ms: 300_000, stream_heartbeat_age_ms: 200,
                  odd_lot_connection_alive: true, board_trade_price: opts.boardPrice,
                },
              },
            },
          }, { status: 503 })
        }
        return Response.json({
          data: {
            '6199': {
              symbol: '6199', status: 'ok',
              confirmation_mode: 'quote_session_static_book', session_epoch: 7,
              source_time: srcIso, received_at: recvIso, confirmed_at: recvIso,
              quote_age_ms: 50, source_age_ms: 300_000,
              stream_heartbeat_age_ms: 200, odd_lot_connection_alive: true,
              lot_type: 'odd_lot', volume_unit: 'shares',
              // F1: price uses 10s board-lot trade price first!
              last: opts.boardPrice, price: opts.boardPrice,
              price_source: 'streaming_tick', reference_price_source: 'board_lot_tick',
              board_trade_price: opts.boardPrice,
              open: 44.3, high: 44.5, low: Math.min(44.2, opts.boardPrice), reference_price: 44.3, total_volume: 1000,
              bid: bid1, ask: ask1,
              bid_prices: [44.2, 44.15, 44.1, 44.05, 44.0], ask_prices: [44.4, 44.45, 44.5, 44.55, 44.6],
              bid_volumes: [500, 500, 500, 500, 500], ask_volumes: [500, 500, 500, 500, 500],
            },
          },
        })
      }
      if (url.endsWith('/quotes') || url.endsWith('/snapshots')) {
        return Response.json({
          data: {
            '6199': {
              symbol: '6199', status: 'ok',
              price: opts.boardPrice, last: opts.boardPrice,
              open: 44.3, high: 44.5, low: opts.boardPrice, reference_price: 44.3, total_volume: 1000,
              source_time: recvIso, received_at: recvIso, quote_age_ms: 50,
            },
          },
        })
      }
      return new Response('not seeded', { status: 404 })
    }

    f.sqls.paper.exec(
      `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop)
       VALUES(1,'6199','odd holding',244,${opts.costPrice},${opts.costPrice},'2026-12-21',${opts.stopPrice})`,
    )
    const risk: any = { halt: false, forceLiquidate: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 }
    try {
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))
      const sells = f.sqls.paper.prepare("SELECT shares, price, note FROM paper_orders WHERE symbol='6199' AND side='sell'").all() as any[]
      const pendingEvents = f.sqls.paper.prepare("SELECT event_type, status, reason, detail_json FROM paper_execution_events WHERE symbol='6199'").all() as any[]
      return { sells, pendingEvents }
    } finally {
      f.close()
    }
  }

  // (a) Board falls to 40, stop 42, cost 44.1 -> sees 40, triggers stop-loss decision, stale odd-lot book blocked ("等盤口"), NOT silently skipped!
  const caseA = await runF1Case({ boardPrice: 40.0, stopPrice: 42.0, costPrice: 44.1 })
  assert.equal(caseA.sells.length, 0, 'scenario (a) must NOT fill against stale 44.20 odd-lot book when board is 40')
  assert.ok(
    caseA.pendingEvents.some((e) => e.status === 'pending' && e.reason === 'tw_equity_odd_lot_book_required' && String(e.detail_json).includes('停損')),
    `scenario (a) must trigger stop-loss and record pending exit waiting for book; got ${JSON.stringify(caseA.pendingEvents)}`,
  )

  // (b) Board falls to 40, stop 42, cost 43 -> NEVER misclassified as take-profit +3% at 44.20!
  const caseB = await runF1Case({ boardPrice: 40.0, stopPrice: 42.0, costPrice: 43.0 })
  assert.equal(caseB.sells.length, 0, 'scenario (b) must NEVER execute fake take-profit at 44.20')
  assert.ok(
    caseB.pendingEvents.some((e) => e.status === 'pending' && e.reason === 'tw_equity_odd_lot_book_required' && String(e.detail_json).includes('停損')),
    `scenario (b) must classify as stop-loss waiting for book, never take-profit; got ${JSON.stringify(caseB.pendingEvents)}`,
  )
  assert.ok(
    !caseB.pendingEvents.some((e) => String(e.detail_json).includes('停利')),
    'scenario (b) must never record a take-profit decision',
  )

  // (c) Board 44.20, stop 44.25 -> sees 44.20, triggers stop-loss and executes sell fill at 44.20!
  const caseC = await runF1Case({ boardPrice: 44.2, stopPrice: 44.25, costPrice: 44.5 })
  assert.equal(caseC.sells.length, 1, 'scenario (c) must trigger stop-loss and fill when board is 44.20 <= stop 44.25')
  assert.equal(caseC.sells[0].shares, 244)
  assert.equal(caseC.sells[0].price, 44.2)
})

test('#816 F1/F2 defense-in-depth + mutation gaps #2/#4: timingReceipt deviation, 100-500 tick ladder, and boardTradeSourceTime eligibility', () => {
  const nowMs = Date.parse('2026-12-24T10:15:00.000+08:00')
  const makeObs = (
    sourceAgeMs: number,
    boardTradePrice: number | null,
    opts?: {
      bid?: number
      ask?: number
      withReceipt?: boolean
      boardTradeSourceTime?: string | null
    },
  ): ExecutionBookObservation => {
    const bid = opts?.bid ?? 44.2
    const ask = opts?.ask ?? 44.4
    const obs: ExecutionBookObservation = {
      source: 'shioaji_hub',
      lotType: 'odd_lot',
      bid,
      ask,
      bidPrices: [bid, Math.round((bid - 0.05) * 100) / 100],
      askPrices: [ask, Math.round((ask + 0.05) * 100) / 100],
      bidVolumes: [300, 300],
      askVolumes: [300, 300],
      volumeUnit: 'shares',
      sourceTime: new Date(nowMs - sourceAgeMs).toISOString(),
      receivedAt: new Date(nowMs - 50).toISOString(),
      ageMs: 50,
      sessionEpoch: 7,
      streamHeartbeatAgeMs: 200,
      oddLotConnectionAlive: true,
      boardTradePrice,
      boardTradeSourceTime: opts?.boardTradeSourceTime,
      confirmationMode: 'quote_session_static_book',
    }
    if (opts?.withReceipt) {
      obs.timingReceipt = {
        requestStartedAtMs: nowMs - 80,
        responseReceivedAtMs: nowMs,
        quoteAgeMs: 0,
        sourceAgeMs,
      }
    }
    return obs
  }

  // Mutation gap #4: Taiwan 100-500 price band tick ladder (0.5 tick size).
  assert.equal(twPriceTickDistance(100.0, 103.0), 6)
  assert.equal(twPriceTickDistance(100.5, 103.0), 5)
  assert.equal(oddLotBookBoardDeviationTicks(103.0, 100.0, 100.5), 5)
  assert.equal(oddLotBookBoardDeviationTicks(103.5, 100.0, 100.5), 6)

  for (const resolver of [resolveAuthoritativeBuyExecutionSnapshot, resolveAuthoritativeSellExecutionSnapshot]) {
    for (const withReceipt of [false, true]) {
      const limitPrice = resolver === resolveAuthoritativeBuyExecutionSnapshot ? 44.4 : 44.2
      const run = (obs: ExecutionBookObservation, maxTicks = 5, customLimit = limitPrice) => resolver({
        limitPrice: customLimit,
        lotType: 'odd_lot',
        nowMs,
        maxAgeMs: 1500,
        sourceMaxAgeMs: { boardLot: 3_000, oddLot: 600_000, oddLotConnectionAlive: 60_000, oddLotStaleBoardPriceMaxTicks: maxTicks },
        observations: [obs],
      })
      // 5 ticks below 44.20 (43.95) -> allowed at X=5, blocked at X=4.
      assert.equal(run(makeObs(300_000, 43.95, { withReceipt }), 5).status, 'ready')
      assert.equal(run(makeObs(300_000, 43.95, { withReceipt }), 4).status, 'blocked')
      // Mutation gap #2: timingReceipt path MUST reject stale (>10s) odd-lot book deviating > X ticks!
      assert.equal(run(makeObs(300_000, 43.90, { withReceipt }), 5).status, 'blocked')
      assert.equal(run(makeObs(300_000, 43.90, { withReceipt }), 6).status, 'ready')
      // Fresh <= 10s odd-lot book is NOT blocked even when board price is far away.
      assert.equal(run(makeObs(5_000, 40.0, { withReceipt }), 5).status, 'ready')

      // Mutation gap #4 in execution snapshot across 100-500 band (tick=0.5):
      // bid=100.0, ask=100.5 -> board=103.0 is 5 ticks (ready at X=5), board=103.5 is 6 ticks (blocked at X=5).
      const bandLimit = resolver === resolveAuthoritativeBuyExecutionSnapshot ? 100.5 : 100.0
      assert.equal(run(makeObs(300_000, 103.0, { bid: 100.0, ask: 100.5, withReceipt }), 5, bandLimit).status, 'ready')
      assert.equal(run(makeObs(300_000, 103.5, { bid: 100.0, ask: 100.5, withReceipt }), 5, bandLimit).status, 'blocked')

      // F2 (SPEC Supplement #4): board-lot trade 12s & 60s old newer than 300s odd-lot book -> BLOCKED;
      // board-lot trade 60s old OLDER than 20s odd-lot book -> READY (must not reject fresher book).
      assert.equal(
        run(makeObs(300_000, 40.0, { withReceipt, boardTradeSourceTime: new Date(nowMs - 12_000).toISOString() }), 5).status,
        'blocked',
      )
      assert.equal(
        run(makeObs(300_000, 40.0, { withReceipt, boardTradeSourceTime: new Date(nowMs - 60_000).toISOString() }), 5).status,
        'blocked',
      )
      assert.equal(
        run(makeObs(20_000, 40.0, { withReceipt, boardTradeSourceTime: new Date(nowMs - 60_000).toISOString() }), 5).status,
        'ready',
      )
    }
  }
})

test('#816 mutation gap #3: paperIntradayData preserves proxy board_trade_price & board_trade_source_time into authoritative snapshot', async () => {
  const f = l4NativeFixture()
  const nowMs = Date.parse('2026-12-24T10:15:00.000+08:00')
  f.ports.nowMs = nowMs
  const srcIso = new Date(nowMs - 300_000).toISOString()
  const recvIso = new Date(nowMs - 50).toISOString()
  const boardTradeIso = new Date(nowMs - 12_000).toISOString()
  f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
    const url = String(input)
    if (url.endsWith('/orderbooks')) {
      return Response.json({
        status: 'ok',
        data: {
          '6199': {
            status: 'ok', symbol: '6199', lot_type: 'odd_lot',
            price: 40.0, board_trade_price: 40.0, board_trade_source_time: boardTradeIso, board_trade_age_ms: 12_000,
            bid_prices: [44.2, 44.15], ask_prices: [44.4, 44.45],
            bid_volumes: [300, 300], ask_volumes: [300, 300],
            source_time: srcIso, received_at: recvIso, confirmed_at: recvIso,
            confirmation_mode: 'quote_session_static_book', session_epoch: 7,
            stream_heartbeat_age_ms: 200, odd_lot_connection_alive: true,
            quote_age_ms: 50, source_age_ms: 300_000,
          },
        },
      })
    }
    return new Response('not found', { status: 404 })
  }
  try {
    const books = (await withPaperExecutionScope(f.ports, () => batchGetExecutionOrderbooks(['6199'], {
      SHIOAJI_PROXY_URL: 'https://fixture.invalid',
      marketDataLotType: 'odd_lot',
    }))).result
    const book = books.get('6199')
    assert.ok(book, 'expected normalized odd-lot book')
    assert.equal(book.boardTradePrice, 40.0, 'paperIntradayData must read board_trade_price from proxy payload')
    assert.equal(book.boardTradeSourceTime, boardTradeIso, 'paperIntradayData must read board_trade_source_time from proxy payload')
    assert.equal(book.boardTradeAgeMs, 12_000)
    const snap = resolveAuthoritativeSellExecutionSnapshot({
      limitPrice: 44.2,
      lotType: 'odd_lot',
      nowMs,
      maxAgeMs: 1500,
      sourceMaxAgeMs: { boardLot: 3_000, oddLot: 600_000, oddLotConnectionAlive: 60_000, oddLotStaleBoardPriceMaxTicks: 5 },
      observations: [shioajiBookObservation(book)],
    })
    assert.equal(snap.status, 'blocked', 'dropping board_trade_price in paperIntradayData would allow stale 44.20 book to pass!')
  } finally {
    f.close()
  }
})

test('#816 F1 (SPEC Supplement #3 + CR r3 F1): odd-lot 503 carrying board_trade_price evaluates stop-loss & P9/NAV; alive-connection reports ok while dead-connection reports partial + missing_symbols + unavailable event', async () => {
  const modes = [
    { name: 'deviates_gt_5_ticks', status: 'stale_depth', confirmation_mode: 'stale_odd_lot_book_deviates_from_board_price', source_age_ms: 300_000, stream_heartbeat_age_ms: 200, odd_lot_connection_alive: true, bid_levels: 5, ask_levels: 5, dead: false },
    { name: 'over_600s', status: 'stale_depth', confirmation_mode: 'odd_lot_book_max_age_exceeded', source_age_ms: 601_000, stream_heartbeat_age_ms: 200, odd_lot_connection_alive: true, bid_levels: 5, ask_levels: 5, dead: false },
    { name: 'one_sided_book', status: 'no_depth', confirmation_mode: 'symbol_event', source_age_ms: 500, stream_heartbeat_age_ms: 200, odd_lot_connection_alive: true, bid_levels: 0, ask_levels: 5, dead: false },
    { name: 'connection_dead_hb', status: 'stale_depth', confirmation_mode: 'stream_heartbeat_stale', source_age_ms: 90_000, stream_heartbeat_age_ms: 65_000, odd_lot_connection_alive: false, bid_levels: 5, ask_levels: 5, dead: true },
    { name: 'connection_dead_disconnected', status: 'proxy_disconnected', confirmation_mode: null, source_age_ms: 90_000, stream_heartbeat_age_ms: 200, odd_lot_connection_alive: false, bid_levels: 5, ask_levels: 5, dead: true },
  ] as const

  for (const boardAgeSec of [3, 8]) {
    for (const mode of modes) {
      const f = l4NativeFixture()
      const day = '2026-12-24'
      f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
      f.ports.nowMs = Date.parse(`${day}T10:30:00.000+08:00`)
      f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
      const boardTradeIso = new Date(f.ports.nowMs - boardAgeSec * 1000).toISOString()
      const recvIso = new Date(f.ports.nowMs - 50).toISOString()
      const oddError = {
        status: mode.status, symbol: '6199', lot_type: 'odd_lot', depth_available: false,
        confirmation_mode: mode.confirmation_mode,
        source_time: new Date(f.ports.nowMs - mode.source_age_ms).toISOString(),
        received_at: recvIso, confirmed_at: null,
        source_age_ms: mode.source_age_ms, stream_heartbeat_age_ms: mode.stream_heartbeat_age_ms,
        odd_lot_connection_alive: mode.odd_lot_connection_alive,
        bid_levels: mode.bid_levels, ask_levels: mode.ask_levels,
        board_trade_price: 40.0, board_trade_source_time: boardTradeIso, board_trade_age_ms: boardAgeSec * 1000,
        session_epoch: 17,
      }
      f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        const body = init?.body ? JSON.parse(String(init.body)) : {}
        if (url.endsWith('/orderbooks') && body.lot_type === 'odd_lot') {
          return Response.json({
            detail: { status: 'empty', count: 0, error_count: 1, data: {}, errors: { '6199': oddError }, lot_type: 'odd_lot' },
          }, { status: 503 })
        }
        if (url.endsWith('/orderbooks') && body.lot_type === 'board_lot') {
          return Response.json({
            status: 'ok', count: 1, error_count: 0, errors: {}, lot_type: 'board_lot',
            data: {
              '2330': {
                status: 'ok', symbol: '2330', lot_type: 'board_lot',
                price: 100.0, last: 100.0, bid_prices: [99.5, 99.0], ask_prices: [100.0, 100.5],
                bid_volumes: [50, 50], ask_volumes: [50, 50],
                source_time: recvIso, received_at: recvIso, confirmed_at: recvIso,
                confirmation_mode: 'symbol_event', session_epoch: 17,
                quote_age_ms: 50, source_age_ms: 50, stream_heartbeat_age_ms: 50,
              },
            },
          })
        }
        if (url.endsWith('/quotes') || url.endsWith('/snapshots')) {
          // Real proxy behavior in 1.5s-10s gap: /quotes & /snapshots return EMPTY for 6199!
          return Response.json({
            status: 'empty', count: 0, error_count: 1, data: {},
            errors: { '6199': { status: 'stale_tick', quote_age_ms: boardAgeSec * 1000, max_quote_age_ms: 1500, session_epoch: 17 } },
          })
        }
        return new Response('not seeded', { status: 404 })
      }

      // 2 positions in account so P9 / NAV requires BOTH to be quoted!
      f.sqls.paper.exec(
        "INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop) VALUES"
        + "(1,'6199','odd holding',244,44.1,44.1,'2026-12-21',42.0),"
        + "(1,'2330','board holding',1000,100.0,100.0,'2026-12-21',90.0)",
      )
      const risk: any = { halt: false, forceLiquidate: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 }
      try {
        // Execution-only path MUST still return empty Map on 503 (never executable!).
        const execBooks = (await withPaperExecutionScope(f.ports, () => batchGetExecutionOrderbooks(['6199'], {
          SHIOAJI_PROXY_URL: 'https://fixture.invalid', marketDataLotType: 'odd_lot',
        }))).result
        assert.equal(execBooks.size, 0, `${mode.name}@${boardAgeSec}s: execution orderbook must remain empty on 503`)

        // Read-only evaluation in pollIntradayStopLoss MUST evaluate stop-loss + compute & write P9/NAV, with 0 fills!
        const result = (await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))).result
        if (mode.dead) {
          assert.equal(result.status, 'partial', `${mode.name}@${boardAgeSec}s: dead connection must report status='partial'`)
          assert.equal(result.quoted, 1, `${mode.name}@${boardAgeSec}s: only live-quoted position counts in quoted`)
          assert.deepEqual(result.missing_symbols, ['6199'], `${mode.name}@${boardAgeSec}s: dead-connection symbol must be listed in missing_symbols`)
        } else {
          assert.equal(result.status, 'ok', `${mode.name}@${boardAgeSec}s: alive connection with stale odd-lot book must report status='ok'`)
          assert.equal(result.quoted, 2)
          assert.deepEqual(result.missing_symbols, [])
        }

        const sells = f.sqls.paper.prepare("SELECT shares, price FROM paper_orders WHERE symbol='6199' AND side='sell'").all() as any[]
        assert.equal(sells.length, 0, `${mode.name}@${boardAgeSec}s: MUST NOT fill against blocked 503 odd-lot book`)

        const events = f.sqls.paper.prepare("SELECT status, reason, detail_json FROM paper_execution_events WHERE symbol='6199'").all() as any[]
        assert.ok(
          events.some((e) => e.status === 'pending' && e.reason === 'tw_equity_odd_lot_book_required' && String(e.detail_json).includes('停損')),
          `${mode.name}@${boardAgeSec}s: MUST record pending stop-loss waiting for odd-lot book; got ${JSON.stringify(events)}`,
        )
        if (mode.dead) {
          assert.ok(
            events.some((e) => e.reason === 'holding_authoritative_market_data_unavailable'),
            `${mode.name}@${boardAgeSec}s: dead connection MUST write holding_authoritative_market_data_unavailable; got ${JSON.stringify(events)}`,
          )
        } else {
          assert.ok(
            !events.some((e) => e.reason === 'holding_authoritative_market_data_unavailable'),
            `${mode.name}@${boardAgeSec}s: alive connection MUST NOT write holding_authoritative_market_data_unavailable`,
          )
        }

        // P9 / NAV MUST be computed using 40.0 for 6199 (cash 1_000_000 + 244*40 + 1000*100 = 1_109_760) and written!
        const p9Row = f.sqls.paper.prepare('SELECT trade_date, last_nav, peak_nav FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date=?').get(day) as any
        assert.ok(p9Row, `${mode.name}@${boardAgeSec}s: P9 row MUST be written to paper_intraday_nav_risk_v1`)
        assert.equal(p9Row.last_nav, 1_000_000 + 244 * 40 + 1000 * 100, `${mode.name}@${boardAgeSec}s: P9 NAV must include 6199 @ 40.0`)
        assert.ok(f.kvs.get(`risk:p9:1:${day}`), `${mode.name}@${boardAgeSec}s: P9 KV mirror must be written`)
      } finally {
        f.close()
      }
    }
  }
})

test('#816 F1 single /orderbook/{symbol} 503 fallback preserves read-only board_trade_price for batchGetIntradayOHLC', async () => {
  const f = l4NativeFixture()
  const nowMs = Date.parse('2026-12-24T10:30:00.000+08:00')
  f.ports.nowMs = nowMs
  const boardTradeIso = new Date(nowMs - 8_000).toISOString()
  f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
    const url = String(input)
    if (url.endsWith('/orderbooks')) return new Response('Not Found', { status: 404 })
    if (url.includes('/orderbook/6199')) {
      return Response.json({
        detail: {
          status: 'stale_depth', symbol: '6199', lot_type: 'odd_lot',
          confirmation_mode: 'odd_lot_book_max_age_exceeded',
          board_trade_price: 40.0, board_trade_source_time: boardTradeIso, board_trade_age_ms: 8_000,
        },
      }, { status: 503 })
    }
    if (url.endsWith('/quotes') || url.endsWith('/snapshots')) {
      return Response.json({ status: 'empty', count: 0, error_count: 1, data: {}, errors: { '6199': { status: 'stale_tick' } } })
    }
    return new Response('not found', { status: 404 })
  }
  try {
    const quotes = (await withPaperExecutionScope(f.ports, () => batchGetIntradayOHLC(['6199'], {
      SHIOAJI_PROXY_URL: 'https://fixture.invalid', requireBrokerQuote: true, marketDataLotType: 'odd_lot',
    }))).result
    const q = quotes.get('6199')
    assert.ok(q, 'single /orderbook 503 with board_trade_price must yield read-only reference quote')
    assert.equal(q.last, 40.0)
    assert.equal(q.bookUsable, false)
    assert.equal(q.bid, undefined)
    assert.equal(q.ask, undefined)
    assert.equal(q.boardTradeSourceTime, boardTradeIso)
    assert.equal(q.connectionAlive, undefined, 'alive connection 503 must not mark connectionAlive=false')
  } finally {
    f.close()
  }
})

test('#816 CR r3 F1: all-positions dead connection does NOT early-return (still checks stop-loss & P9/NAV) while reporting partial + missing_symbols + unavailable event; alive stale-book only reports ok', async () => {
  const runSingleOddLot = async (opts: { dead: boolean; status: string; confirmationMode: string | null; oddLotConnectionAlive?: boolean }) => {
    const f = l4NativeFixture()
    const day = '2026-12-24'
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.ports.nowMs = Date.parse(`${day}T10:30:00.000+08:00`)
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    const boardTradeIso = new Date(f.ports.nowMs - 8_000).toISOString()
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const body = init?.body ? JSON.parse(String(init.body)) : {}
      if (url.endsWith('/orderbooks') && body.lot_type === 'odd_lot') {
        const err: Record<string, unknown> = {
          status: opts.status, symbol: '6199', lot_type: 'odd_lot', depth_available: false,
          confirmation_mode: opts.confirmationMode,
          board_trade_price: 40.0, board_trade_source_time: boardTradeIso, board_trade_age_ms: 8_000,
          session_epoch: 17,
        }
        if (opts.oddLotConnectionAlive !== undefined) err.odd_lot_connection_alive = opts.oddLotConnectionAlive
        return Response.json({
          detail: { status: 'empty', count: 0, error_count: 1, data: {}, errors: { '6199': err }, lot_type: 'odd_lot' },
        }, { status: 503 })
      }
      if (url.endsWith('/quotes') || url.endsWith('/snapshots')) {
        return Response.json({ status: 'empty', count: 0, error_count: 1, data: {}, errors: { '6199': { status: 'stale_tick' } } })
      }
      return new Response('not seeded', { status: 404 })
    }
    // Only 1 position in account (so missingQuotePositions.length === positions.length when dead!).
    f.sqls.paper.exec(
      "INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop) "
      + "VALUES(1,'6199','odd holding',244,44.1,44.1,'2026-12-21',42.0)",
    )
    const risk: any = { halt: false, forceLiquidate: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 }
    try {
      const poll = (await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))).result
      const sells = f.sqls.paper.prepare("SELECT shares, price FROM paper_orders WHERE symbol='6199' AND side='sell'").all() as any[]
      const events = f.sqls.paper.prepare("SELECT status, reason, detail_json FROM paper_execution_events WHERE symbol='6199'").all() as any[]
      const p9Row = f.sqls.paper.prepare('SELECT trade_date, last_nav FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date=?').get(day) as any
      return { poll, sells, events, p9Row, p9Kv: Boolean(f.kvs.get(`risk:p9:1:${day}`)) }
    } finally {
      f.close()
    }
  }

  // Case 1: ALL positions have dead connection (proxy_disconnected, odd_lot_connection_alive omitted) ->
  // MUST NOT early-return at L1290: stop-loss & P9/NAV MUST still execute, AND status='partial' + missing_symbols + unavailable event!
  for (const deadCase of [
    { dead: true, status: 'proxy_disconnected', confirmationMode: null },
    { dead: true, status: 'stale_depth', confirmationMode: 'stream_heartbeat_stale' },
    { dead: true, status: 'stale_depth', confirmationMode: 'quote_session_static_book', oddLotConnectionAlive: false },
  ]) {
    const res = await runSingleOddLot(deadCase)
    assert.deepEqual(res.poll, { status: 'partial', positions: 1, quoted: 0, missing_symbols: ['6199'] })
    assert.equal(res.sells.length, 0)
    assert.ok(
      res.events.some((e) => e.status === 'pending' && e.reason === 'tw_equity_odd_lot_book_required' && String(e.detail_json).includes('停損')),
      `all-dead (${deadCase.status}/${deadCase.confirmationMode}) MUST still evaluate stop-loss (no early return): ${JSON.stringify(res.events)}`,
    )
    assert.ok(
      res.events.some((e) => e.reason === 'holding_authoritative_market_data_unavailable'),
      `all-dead (${deadCase.status}/${deadCase.confirmationMode}) MUST write holding_authoritative_market_data_unavailable`,
    )
    assert.ok(res.p9Row, `all-dead (${deadCase.status}) MUST still compute & persist P9/NAV`)
    assert.equal(res.p9Row.last_nav, 1_000_000 + 244 * 40.0)
    assert.equal(res.p9Kv, true)
  }

  // Case 2: Connection alive, ONLY odd-lot book stale (>600s) -> status='ok', empty missing_symbols, NO unavailable event!
  const aliveStale = await runSingleOddLot({
    dead: false, status: 'stale_depth', confirmationMode: 'odd_lot_book_max_age_exceeded', oddLotConnectionAlive: true,
  })
  assert.deepEqual(aliveStale.poll, { status: 'ok', positions: 1, quoted: 1, missing_symbols: [] })
  assert.equal(aliveStale.sells.length, 0)
  assert.ok(
    aliveStale.events.some((e) => e.status === 'pending' && e.reason === 'tw_equity_odd_lot_book_required' && String(e.detail_json).includes('停損')),
  )
  assert.ok(
    !aliveStale.events.some((e) => e.reason === 'holding_authoritative_market_data_unavailable'),
    'alive connection with stale odd-lot book MUST NOT write holding_authoritative_market_data_unavailable',
  )
  assert.equal(aliveStale.p9Row?.last_nav, 1_000_000 + 244 * 40.0)
})

test('#816 CR r3 S1: odd-lot 503 board_trade_price from yesterday (TW date) is rejected by paperIntradayData.ts', async () => {
  const runWithBoardTradeIso = async (boardTradeIso: string) => {
    const f = l4NativeFixture()
    // 2026-12-24 09:05:00+08:00 (TW date = 2026-12-24)
    f.ports.nowMs = Date.parse('2026-12-24T09:05:00.000+08:00')
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const body = init?.body ? JSON.parse(String(init.body)) : {}
      if (url.endsWith('/orderbooks') && body.lot_type === 'odd_lot') {
        return Response.json({
          detail: {
            status: 'empty', count: 0, error_count: 1, data: {}, lot_type: 'odd_lot',
            errors: {
              '6199': {
                status: 'stale_depth', symbol: '6199', lot_type: 'odd_lot',
                confirmation_mode: 'odd_lot_book_max_age_exceeded',
                odd_lot_connection_alive: true,
                board_trade_price: 40.0,
                board_trade_source_time: boardTradeIso,
              },
            },
          },
        }, { status: 503 })
      }
      if (url.endsWith('/quotes') || url.endsWith('/snapshots')) {
        return Response.json({ status: 'empty', count: 0, error_count: 1, data: {}, errors: { '6199': { status: 'stale_tick' } } })
      }
      return new Response('not seeded', { status: 404 })
    }
    try {
      return (await withPaperExecutionScope(f.ports, () => batchGetIntradayOHLC(['6199'], {
        SHIOAJI_PROXY_URL: 'https://fixture.invalid', requireBrokerQuote: true, marketDataLotType: 'odd_lot',
      }))).result
    } finally {
      f.close()
    }
  }

  // Yesterday's TW trading close (2026-12-23 13:29:59+08:00) -> MUST be rejected!
  const yesterdayClose = await runWithBoardTradeIso('2026-12-23T13:29:59.000+08:00')
  assert.equal(yesterdayClose.size, 0, 'yesterday TW date board_trade_source_time must be rejected')

  // Just before TW midnight (2026-12-23T23:59:59+08:00 = 2026-12-23T15:59:59Z) -> still yesterday TW date, MUST be rejected!
  const beforeTwMidnight = await runWithBoardTradeIso('2026-12-23T15:59:59.000Z')
  assert.equal(beforeTwMidnight.size, 0, '23:59:59+08:00 of previous TW day must be rejected')

  // Same TW date (2026-12-24 09:01:00+08:00) -> accepted as read-only reference quote!
  const todayTrade = await runWithBoardTradeIso('2026-12-24T09:01:00.000+08:00')
  assert.equal(todayTrade.size, 1, 'same TW date board_trade_source_time must be accepted')
  assert.equal(todayTrade.get('6199')?.last, 40.0)
  assert.equal(todayTrade.get('6199')?.bookUsable, false)
})

test('#816 mutation gap #5: final buy execution path in paperEntryTasks.ts forwards KV odd-lot thresholds', async () => {
  const f = l4NativeFixture()
  const day = '2026-10-16'
  const at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
  const id = 'e'.repeat(64)
  f.env.PAPER_INTRADAY_ENTRY_OWNER = 'or15_vwap_v1'
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  const signalDate = '2026-10-15'
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS, recent_accuracy_30d: 0.6,
    computed_at: `${signalDate}T14:40:00+08:00`,
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green'),(?,30000,10,'green')").run(signalDate, '2026-10-14')
  f.sqls.market.prepare('INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,0.6,60)').run(signalDate)
  f.sqls.market.prepare("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)")
    .run(signalDate, `${signalDate}T14:00:00Z`)
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: signalDate, computedAt: `${signalDate}T14:00:00Z` })))
  f.seedRiskQuality(signalDate)
  const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)')
    .run(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum)
  const modelChecksum = 'c'.repeat(64)
  const receipt = {
    schema_version: 'l4-paper-acceptance-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    model_checksum: modelChecksum,
    checks: Object.fromEntries(L4_ACCEPTANCE_CHECKS.map((key) => [key, true])),
    acceptance_mode: 'paper_experiment',
    efficacy_status: 'unproven',
    experiment_authorization: { approved: true, scope: 'paper', model_checksum: modelChecksum, source_reference: 'synthetic-test-only' },
  }
  useV2PrivatePolicy(f.cfg, {
    schema_version: 'l4-distribution-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    model_checksum: modelChecksum,
    l3_identity: l3,
    release: {
      scope: 'paper',
      decision: 'PASS',
      model_checksum: modelChecksum,
      acceptance_mode: 'paper_experiment',
      efficacy_status: 'unproven',
      validation_receipt: receipt,
      validation_receipt_checksum: 'f'.repeat(64),
    },
  })
  ;(f.cfg as any).l4Distribution.scope = 'paper'
  f.cfg.position.executionQuoteMaxAgeMs = {
    book: 1500, l5Board: 3000, l5OddLot: 180_000, signal: 90_000,
    oddLotConnectionAlive: 20_000, oddLotStaleBoardPriceMaxTicks: 3,
  }
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.sqls.ops.prepare(
    "INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES(?,'pipeline_execution',?,'success'),(?,'pipeline_execution',?,'success')",
  ).run('2026-10-15', 'fixture-2026-10-15', day, 'fixture-' + day)

  const oddLotOrderbookBodies: Array<Record<string, unknown>> = []
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const body = init?.body ? JSON.parse(String(init.body)) : {}
    const odd = url.includes('lot_type=odd_lot') || body.lot_type === 'odd_lot'
    if (url.endsWith('/orderbooks') && odd) oddLotOrderbookBodies.push(body)
    if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', count: 1, symbols: ['2327'], lot_type: odd ? 'odd_lot' : 'board_lot' })
    const nowIso = new Date(f.ports.nowMs).toISOString()
    const recvIso = new Date(f.ports.nowMs - 50).toISOString()
    const srcIso = new Date(f.ports.nowMs - 50_000).toISOString()
    const book = {
      symbol: '2327', status: 'ok',
      confirmation_mode: 'quote_session_static_book', session_epoch: 7,
      source_time: odd ? srcIso : recvIso, received_at: recvIso, confirmed_at: recvIso,
      quote_age_ms: 50, source_age_ms: odd ? 50_000 : 50,
      stream_heartbeat_age_ms: 100, odd_lot_connection_alive: true,
      lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: 100.5, price: 100.5, open: 100, high: 101.0, low: 99.5, reference_price: 100, total_volume: 10000,
      bid: 100.0, ask: 100.5,
      bid_prices: [100.0, 99.5, 99.0, 98.5, 98.0], ask_prices: [100.5, 101.0, 101.5, 102.0, 102.5],
      bid_volumes: [5000, 5000, 5000, 5000, 5000], ask_volumes: [5000, 5000, 5000, 5000, 5000],
    }
    if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
      return Response.json({ data: { '2327': book } })
    }
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: book })
    if (url.includes('/kbars')) {
      const px = url.includes('/0050') ? 100 : 100
      const open = at('09:00')
      const rows = Array.from({ length: 30 }, (_, i) => {
        const c = px === 100 && !url.includes('/0050') ? (i >= 28 ? 100.5 : i >= 15 ? 99.5 : 100) : 100
        return { ts: new Date(open + i * 60_000).toISOString(), open: c, high: c, low: i < 15 ? 92.0 : c, close: c, volume: 100 }
      })
      return Response.json({
        status: 'ok', source: 'streaming_tick_accumulator', completed_only: true,
        subscribed_at: new Date(at('08:55')).toISOString(),
        data: rows,
      })
    }
    if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', fields: ['證券代號', '證券名稱', '公布日期', '處置起迄時間', '日期', '暫停交易日期', '恢復交易日期', '恢復交易時間'], data: [] })
    if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/')) return Response.json([])
    if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
    return new Response('not seeded', { status: 404 })
  }

  // Seed market history for 2327 and 0050 so correlation & volume validation pass.
  const insertPrice = f.sqls.market.prepare(
    'INSERT OR IGNORE INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(?,?,?,?,?,?,?)',
  )
  for (let i = 0; i < 60; i++) {
    const d = new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10)
    insertPrice.run(1, d, 100, 130, 90, 100, 500_000)
    insertPrice.run(2, d, 100, 101, 99, i === 59 ? 100 : 98, 500_000)
  }
  f.sqls.core.exec("INSERT OR IGNORE INTO stocks(id,symbol,name,market) VALUES(1,'2327','Yageo','TWSE'),(2,'0050','Taiwan50','TWSE')")
  const l4Plan: any = {
    schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', execution_scope: 'paper', account_id: 1,
    signal_date: '2026-10-15', plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: modelChecksum,
    l3_identity: l3,
    nav_at_decision: 1e6, account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '2327': 0.04 }, targets: { '2327': { weight: 0.04, current_weight: 0, locked: false, expected_return_gross: 0.03 } },
    constraints: { exposure_cap: 0.45, name_cap: 0.125, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, l4Plan.signal_date, l4Plan.policy_identity, 'f'.repeat(64), JSON.stringify(l4Plan))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
    pendingBuys: [{
      symbol: '2327', name: 'Yageo', signal: 'STRONG_BUY', confidence: 0.9, ml_entry_price: 100,
      ml_stop_loss: 92, ml_target1: 120, ml_target2: 135, reason: 'fixture',
      watch_points: ['l4_plan:' + id], debate_verdict: 'BUY', risk_pct: 0.02, kelly_pct: 0.1,
    }],
  }))

  f.ports.nowMs = at('09:30')
  try {
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    const buys = f.sqls.paper.prepare("SELECT shares, price FROM paper_orders WHERE symbol='2327' AND side='buy'").all() as any[]
    const evs = f.sqls.paper.prepare("SELECT status, reason, detail_json FROM paper_execution_events WHERE symbol='2327'").all() as any[]
    assert.equal(buys.length, 1, `expected odd-lot buy order to fill via final execution path; bodies=${JSON.stringify(oddLotOrderbookBodies)} events=${JSON.stringify(evs)}`)
    assert.ok(buys[0].shares > 0 && buys[0].shares < 1000, `expected odd-lot share count <1000, got ${buys[0].shares}`)
    assert.ok(
      oddLotOrderbookBodies.length >= 2,
      `expected both odd-lot L5 check and final buy execution /orderbooks calls; got ${oddLotOrderbookBodies.length}`,
    )
    const finalExecutionBody = oddLotOrderbookBodies[oddLotOrderbookBodies.length - 1]
    assert.equal(finalExecutionBody.odd_lot_book_max_age_ms, 180_000, 'final buy execution must forward KV l5OddLot')
    assert.equal(finalExecutionBody.odd_lot_connection_alive_max_age_ms, 20_000, 'final buy execution must forward KV oddLotConnectionAlive')
    assert.equal(finalExecutionBody.odd_lot_stale_board_price_max_ticks, 3, 'final buy execution must forward KV oddLotStaleBoardPriceMaxTicks')
  } finally {
    f.close()
  }
})

test('#816 S3(b): buy path (checkL4RotationGate) forwards KV oddLotConnectionAlive & oddLotStaleBoardPriceMaxTicks to proxy and authoritative snapshot', async () => {
  const runBuyGate = async (heartbeatAgeMs: number) => {
    const f = l4NativeFixture()
    const day = '2026-10-16'
    const at = (clock: string) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)
    const id = 'b'.repeat(64)
    const until = at('13:20')
    f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    // Tighten KV oddLotConnectionAlive to 20_000ms & oddLotStaleBoardPriceMaxTicks to 3.
    f.cfg.position.executionQuoteMaxAgeMs = {
      book: 1500, l5Board: 3000, l5OddLot: 600_000, signal: 90_000,
      oddLotConnectionAlive: 20_000, oddLotStaleBoardPriceMaxTicks: 3,
    }
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))

    const orderbookBodies: Array<Record<string, unknown>> = []
    f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      if (url.endsWith('/orderbooks') && init?.body) {
        orderbookBodies.push(JSON.parse(String(init.body)))
      }
      const srcIso = new Date(f.ports.nowMs - 50_000).toISOString()
      const recvIso = new Date(f.ports.nowMs - 50).toISOString()
      const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
      if (!odd && (url.endsWith('/orderbooks') || url.includes('/orderbook/'))) {
        return Response.json({
          detail: { status: 'empty', count: 0, error_count: 1, data: {}, errors: { '2327': { status: 'stale_depth', lot_type: 'board_lot' } }, lot_type: 'board_lot' },
        }, { status: 503 })
      }
      const book = {
        symbol: '2327', status: 'ok',
        confirmation_mode: 'quote_session_static_book', session_epoch: 7,
        source_time: srcIso, received_at: recvIso, confirmed_at: recvIso,
        quote_age_ms: 50, source_age_ms: 50_000,
        stream_heartbeat_age_ms: heartbeatAgeMs,
        odd_lot_connection_alive: true,
        lot_type: 'odd_lot', volume_unit: 'shares',
        last: 101, price: 101, open: 100, high: 101.5, low: 100, reference_price: 100, total_volume: 10000,
        bid: 100.5, ask: 101,
        bid_prices: [100.5, 100, 99.5, 99, 98.5], ask_prices: [101, 101.5, 102, 102.5, 103],
        bid_volumes: Array(5).fill(10000), ask_volumes: Array(5).fill(10000),
      }
      if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '2327': book } })
      if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: book })
      if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
      throw new Error('unseeded_native_source:' + url)
    }

    const base: any = {
      schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
      signal_date: '2026-10-15', plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
      nav_at_decision: 1e6, account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      weights: { '2327': 0.04 }, targets: { '2327': { weight: 0.04, current_weight: 0, locked: false, expected_return_gross: 0.03 } },
      constraints: { exposure_cap: 0.45, name_cap: 0.125, min_weight: 0.03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    }
    const review = await sealDailyReview({
      plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [],
    })
    f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
      .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
    f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
    await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)
    const open = at('09:00')
    const bars = [100, 100, 100, 101].flatMap((close, n) => Array.from({ length: 5 }, (_, i) => ({
      startMs: open + (n * 5 + i) * 60_000, open: close, high: close, low: close, close, volume: 100,
    })))
    const signal: any = {
      tradeDate: day, nowMs: at('09:20'), label: 'start', bars,
      benchmarkBars: bars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      previousClose: 100, benchmarkPreviousClose: 100, previousSession: '2026-10-15',
      benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
      quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103,
      boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    }
    const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, atrPriorWarmupFromTrs([0, 0, 0, 0])))
    await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved))
    await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
      tradeDate: day, sourceRecoDate: '2026-10-15', status: 'ready',
      pendingBuys: [{
        symbol: '2327', name: 'fixture', signal: 'HOLD', confidence: 0.5, ml_entry_price: 100,
        ml_stop_loss: null, ml_target1: null, ml_target2: null, reason: 'fixture',
        watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
      }],
    }))
    const plan = {
      ...base,
      execution_review: review,
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1', rotation_mode: 'selected_ready_or_filled', expiry: 'retain_until_next_seal',
        exit_rules: { '3374': { mode: 'selected_ready_or_filled', reason: 'synthetic_sealed_rotation', credits: [{ symbol: '2327', credit_start: 0, credit_end: 30_000 }] } },
      },
    }
    f.ports.nowMs = at('09:30')
    try {
      const checked = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan, symbol: '3374', reduceShares: 30, nav: 1_000_000, cfg: f.cfg,
        positions: [{ symbol: '3374', shares: 30, entry_date: '2026-10-15' }],
        prices: new Map([['3374', 20], ['2327', 101]]),
        risk: { halt: false, maxPositionPct: f.cfg.circuit.maxPositionPct, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.8 } as any,
      }))).result
      return { checked, orderbookBodies }
    } finally {
      f.close()
    }
  }

  // 25s heartbeat > KV oddLotConnectionAlive=20s -> buy gate MUST reject odd-lot snapshot AND forward KV thresholds to proxy!
  const blocked = await runBuyGate(25_000)
  assert.equal(blocked.checked.satisfied, false, `buy gate must reject 25s heartbeat under KV oddLotConnectionAlive=20000: ${JSON.stringify(blocked.checked)}`)
  assert.equal(blocked.checked.evidence?.['2327']?.skip_stage, 'odd_lot_snapshot_not_ready')
  assert.ok(
    blocked.orderbookBodies.some((b) => b.lot_type === 'odd_lot' && b.odd_lot_connection_alive_max_age_ms === 20_000 && b.odd_lot_stale_board_price_max_ticks === 3),
    `buy gate must forward KV oddLotConnectionAlive=20000 & oddLotStaleBoardPriceMaxTicks=3 to proxy; got ${JSON.stringify(blocked.orderbookBodies)}`,
  )

  // 15s heartbeat <= KV oddLotConnectionAlive=20s -> buy gate MUST pass!
  const allowed = await runBuyGate(15_000)
  assert.equal(allowed.checked.satisfied, true, `buy gate must pass 15s heartbeat under KV oddLotConnectionAlive=20000: ${JSON.stringify(allowed.checked)}`)
})
