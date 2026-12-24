// Card #816: Worker l5OddLot + oddLotConnectionAlive KV config, manifest parity, freshness gating, and 12/21 replay.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS_DEFAULT,
  STREAM_HEARTBEAT_MAX_AGE_MS,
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
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'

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
  assert.equal(entry.optional, true)
  // Must stay omitted from DEFAULT_TRADING_CONFIG so Paper grant identity and kv-config-drift stay unchanged.
  assert.equal((DEFAULT_TRADING_CONFIG.position as any).executionQuoteMaxAgeMs, undefined)

  // Legacy 4-key prod KV value remains valid and defaults oddLotConnectionAlive to 60_000.
  const legacy4Key = { book: 1500, l5Board: 3000, l5OddLot: 10_000, signal: 90_000 }
  assert.deepEqual(validateTradingConfig(cfgWith(legacy4Key)).filter((e) => e.includes('executionQuoteMaxAgeMs')), [])
  assert.deepEqual(executionQuoteMaxAgeMs(cfgWith(legacy4Key)), { ...legacy4Key, oddLotConnectionAlive: 60_000 })

  // 5-key KV with M1-c 12/24 recommended values validates and loads cleanly.
  const m1c5Key = { book: 1500, l5Board: 3000, l5OddLot: 600_000, signal: 90_000, oddLotConnectionAlive: 60_000 }
  assert.deepEqual(validateTradingConfig(cfgWith(m1c5Key)).filter((e) => e.includes('executionQuoteMaxAgeMs')), [])
  assert.deepEqual(executionQuoteMaxAgeMs(cfgWith(m1c5Key)), m1c5Key)

  // Out-of-bounds oddLotConnectionAlive or l5OddLot > 1_800_000 fails closed.
  for (const bad of [
    { ...m1c5Key, l5OddLot: 1_800_001 },
    { ...m1c5Key, oddLotConnectionAlive: 4_999 },
    { ...m1c5Key, oddLotConnectionAlive: 300_001 },
    { ...m1c5Key, oddLotConnectionAlive: 60_000.5 },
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
    kvOverride: { book: 1500, l5Board: 3000, l5OddLot: 600_000, signal: 90_000, oddLotConnectionAlive: 20_000 },
  })
  assert.equal(customTight.sells.length, 0, 'KV oddLotConnectionAlive=20000 must reject 25s heartbeat')
  assert.ok(customTight.orderbookBodies.some((b) => b.odd_lot_connection_alive_max_age_ms === 20_000))
})
