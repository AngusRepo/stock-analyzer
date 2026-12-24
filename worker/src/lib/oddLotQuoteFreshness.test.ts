// Card #816: Worker l5OddLot + oddLotConnectionAlive KV config, manifest parity, freshness gating, and 12/21 replay.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT,
  ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS_DEFAULT,
  STREAM_HEARTBEAT_MAX_AGE_MS,
  oddLotBookBoardDeviationTicks,
  resolveAuthoritativeBuyExecutionSnapshot,
  resolveAuthoritativeSellExecutionSnapshot,
  type ExecutionBookObservation,
} from './authoritativeExecutionSnapshot'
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

test('#816 F1 defense-in-depth: authoritativeExecutionSnapshot enforces oddLotStaleBoardPriceMaxTicks boundary', () => {
  const nowMs = Date.parse('2026-12-24T10:15:00.000+08:00')
  const makeObs = (sourceAgeMs: number, boardTradePrice: number | null): ExecutionBookObservation => ({
    source: 'shioaji_hub',
    lotType: 'odd_lot',
    bid: 44.2,
    ask: 44.4,
    bidPrices: [44.2, 44.15],
    askPrices: [44.4, 44.45],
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
    confirmationMode: 'quote_session_static_book',
  })

  for (const resolver of [resolveAuthoritativeBuyExecutionSnapshot, resolveAuthoritativeSellExecutionSnapshot]) {
    const limitPrice = resolver === resolveAuthoritativeBuyExecutionSnapshot ? 44.4 : 44.2
    const run = (obs: ExecutionBookObservation, maxTicks = 5) => resolver({
      limitPrice,
      lotType: 'odd_lot',
      nowMs,
      maxAgeMs: 1500,
      sourceMaxAgeMs: { boardLot: 3_000, oddLot: 600_000, oddLotConnectionAlive: 60_000, oddLotStaleBoardPriceMaxTicks: maxTicks },
      observations: [obs],
    })
    // 5 ticks below 44.20 (43.95) -> allowed at X=5, blocked at X=4.
    assert.equal(run(makeObs(300_000, 43.95), 5).status, 'ready')
    assert.equal(run(makeObs(300_000, 43.95), 4).status, 'blocked')
    // 6 ticks below 44.20 (43.90) -> blocked at X=5, allowed at X=6.
    assert.equal(run(makeObs(300_000, 43.90), 5).status, 'blocked')
    assert.equal(run(makeObs(300_000, 43.90), 6).status, 'ready')
    // Fresh <= 10s odd-lot book is NOT blocked even when board price is far away.
    assert.equal(run(makeObs(5_000, 40.0), 5).status, 'ready')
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
