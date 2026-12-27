import assert from 'node:assert/strict'
import test from 'node:test'
import { resolveAuthoritativeBuyExecutionSnapshot } from './authoritativeExecutionSnapshot'
import { signExecutionPacket } from './liveExecutionGatewayClient'
import { runLiveExecutionShadow } from './liveExecutionShadow'
import { advancePaperExecutionClock, withPaperExecutionScope } from './paperExecutionScope'
import { buildStockVisionOrderIntent } from './stockvisionOrderIntent'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'

function createFakeEnv(kvStore: Record<string, unknown>) {
  const insertedEvents: any[] = []
  const db = {
    prepare: () => ({
      bind: (...args: unknown[]) => ({
        run: async () => {
          insertedEvents.push(args)
          return { meta: { changes: 1 } }
        },
        first: async () => null,
        all: async () => ({ results: [] }),
      }),
    }),
  }
  const kv = {
    get: async (key: string, type?: string) => {
      const value = kvStore[key]
      if (value === undefined) return null
      if (type === 'json') return value
      return typeof value === 'string' ? value : JSON.stringify(value)
    },
    put: async () => {},
  }
  return {
    insertedEvents,
    env: {
      DB: db as any,
      KV: kv as any,
      ML_CONTROLLER_URL: 'https://controller.invalid',
      ML_CONTROLLER_SECRET: 'controller-token',
      LIVE_EXECUTION_HMAC_SECRET: 'shadow-hmac-secret',
      LIVE_EXECUTION_SHADOW_CLIENT_ENABLED: '1',
      LIVE_EXECUTION_SHADOW_GUARD_ENABLED: '0',
      LIVE_EXECUTION_SHADOW_SCOPE: 'paper-parity-v1',
    },
  }
}

const CUSTOM_QUOTE_MAX_AGE = {
  book: 2000,
  l5Board: 4000,
  l5OddLot: 300_000,
  signal: 60_000,
  oddLotConnectionAlive: 45_000,
  oddLotStaleBoardPriceMaxTicks: 4,
}

const VALID_RISK_CONFIG = {
  system: { killSwitch: false },
  order: {
    maxSingleOrderValue: 300_000,
    maxDailyBuyOrders: 5,
    maxDailySellOrders: 10,
    maxPriceDeviationPct: 0.07,
    maxVolumeParticipation: 0.05,
    enforceRegularLots: true,
  },
  position: { maxSingleNamePct: 0.25, maxPerSector: 2, correlationThreshold: 0.7, correlationWindow: 60 },
  portfolio: { dailyPnlLossLimit: -30_000, dailyPnlLossLimitPct: -0.03, intradayDrawdownHalt: 0.05 },
}

const intent = buildStockVisionOrderIntent({
  accountId: 1,
  tradeDate: '2026-12-21',
  pending: { symbol: '1216', confidence: 0.88, risk_pct: 0.01 },
  limitPrice: 80.6,
  currentPrice: 80.6,
  budget: 40_300,
  shares: 500,
  quote: { bestBid: 80.5, bestAsk: 80.6, source: 'shioaji_hub', quoteAgeMs: 1200 },
  adaptivePolicy: { maxEntryChasePct: 0.006 },
})

test('runLiveExecutionShadow embeds KV executionQuoteMaxAgeMs and rebuilds fresh packet on cold-start timeout', async () => {
  const { env } = createFakeEnv({
    'trading:risk_config': VALID_RISK_CONFIG,
    'trading:config': {
      ...DEFAULT_TRADING_CONFIG,
      exit: {
        ...DEFAULT_TRADING_CONFIG.exit,
        swingHardStopPct: -0.05,
        swingMaxHoldSessions: 20,
      },
      position: {
        ...DEFAULT_TRADING_CONFIG.position,
        executionQuoteMaxAgeMs: CUSTOM_QUOTE_MAX_AGE,
      },
    },
  })

  let clockMs = Date.parse('2026-12-21T02:15:00.000Z')
  const snapshot = resolveAuthoritativeBuyExecutionSnapshot({
    limitPrice: 80.6,
    lotType: 'odd_lot',
    maxAgeMs: CUSTOM_QUOTE_MAX_AGE.book,
    nowMs: clockMs,
    sourceMaxAgeMs: {
      boardLot: CUSTOM_QUOTE_MAX_AGE.l5Board,
      oddLot: CUSTOM_QUOTE_MAX_AGE.l5OddLot,
      oddLotConnectionAlive: CUSTOM_QUOTE_MAX_AGE.oddLotConnectionAlive,
      oddLotStaleBoardPriceMaxTicks: CUSTOM_QUOTE_MAX_AGE.oddLotStaleBoardPriceMaxTicks,
    },
    observations: [{
      source: 'shioaji_hub',
      lotType: 'odd_lot',
      bid: 80.5,
      ask: 80.6,
      bidVolume: 1000,
      askVolume: 800,
      ageMs: 1200,
      sessionEpoch: 7,
      confirmationMode: 'quote_session_static_book',
      streamHeartbeatAgeMs: 500,
      sourceTime: '2026-12-21T02:14:35.000Z',
      receivedAt: '2026-12-21T02:14:58.800Z',
    }],
  })
  assert.equal(snapshot.status, 'ready')

  const packets: any[] = []
  const signatures: string[] = []
  const scoped = await withPaperExecutionScope(
    {
      environment: env as any,
      accountId: 1,
      nowMs: clockMs,
      databases: { paper: env.DB, execution: env.DB, ops: env.DB, core: env.DB, market: env.DB, learning: env.DB, research: env.DB },
      fetchFrozen: async () => new Response('{}', { status: 200 }),
    },
    () => runLiveExecutionShadow({
      env,
      intent,
      snapshots: { odd_lot: snapshot },
      referencePrice: 80.0,
      limitUp: 88.0,
      limitDown: 72.0,
      marketSessionOpen: true,
      tradingDayConfirmed: true,
      marketPhase: 'continuous',
      source: 'paper_entry_pre_fill',
      fetchFn: async (_input, init) => {
        packets.push(JSON.parse(String(init?.body)).packet)
        signatures.push(String(new Headers(init?.headers).get('X-Execution-Signature')))
        if (packets.length === 1) {
          clockMs += 4_400 // cold start timeout after 4.4s
          advancePaperExecutionClock(clockMs)
          throw new DOMException('gateway cold start', 'TimeoutError')
        }
        return new Response(JSON.stringify({
          status: 'partial',
          reason: 'broker_truth_shadow_disabled',
          market_risk_snapshot_passed: true,
        }), { status: 200, headers: { 'Content-Type': 'application/json' } })
      },
    }),
  )
  const outcome = scoped.result

  assert.equal(packets.length, 2, 'shadow must rebuild packet and retry once on cold-start timeout')
  assert.deepEqual(packets[0].execution_quote_max_age_ms, {
    book: 2000,
    l5_board: 4000,
    l5_odd_lot: 300_000,
    odd_lot_connection_alive: 45_000,
    odd_lot_stale_board_price_max_ticks: 4,
  })
  assert.deepEqual(packets[1].execution_quote_max_age_ms, packets[0].execution_quote_max_age_ms)
  assert.equal(packets[0].generated_at, '2026-12-21T02:15:00.000Z')
  assert.equal(packets[1].generated_at, '2026-12-21T02:15:04.400Z')
  assert.equal(packets[1].expires_at, '2026-12-21T02:15:07.400Z')
  assert.notEqual(signatures[0], signatures[1])
  assert.equal(signatures[1], await signExecutionPacket(packets[1], 'shadow-hmac-secret'))
  assert.equal(outcome.result.status, 'partial')
  assert.equal(outcome.result.shadow_attempts, 2)
  assert.equal(outcome.result.shadow_cold_start_retry, true)
  assert.equal((outcome.result.first_attempt as any).status, 'unknown')
  assert.equal(outcome.guardBlocked, false)
})

test('runLiveExecutionShadow fails closed when KV executionQuoteMaxAgeMs is invalid', async () => {
  const { env } = createFakeEnv({
    'trading:risk_config': VALID_RISK_CONFIG,
    'trading:config': {
      ...DEFAULT_TRADING_CONFIG,
      exit: {
        ...DEFAULT_TRADING_CONFIG.exit,
        swingHardStopPct: -0.05,
        swingMaxHoldSessions: 20,
      },
      position: {
        ...DEFAULT_TRADING_CONFIG.position,
        executionQuoteMaxAgeMs: { book: 100, l5Board: 3000, l5OddLot: 600_000, signal: 90_000 },
      },
    },
  })
  const snapshot = resolveAuthoritativeBuyExecutionSnapshot({
    limitPrice: 80.6,
    lotType: 'odd_lot',
    maxAgeMs: 1500,
    sourceMaxAgeMs: { boardLot: 3000, oddLot: 600_000 },
    observations: [{ source: 'shioaji_hub', lotType: 'odd_lot', bid: 80.5, ask: 80.6, ageMs: 100 }],
  })
  let fetched = false
  const outcome = await runLiveExecutionShadow({
    env,
    intent,
    snapshots: { odd_lot: snapshot },
    referencePrice: 80.0,
    limitUp: 88.0,
    limitDown: 72.0,
    marketSessionOpen: true,
    tradingDayConfirmed: true,
    marketPhase: 'continuous',
    source: 'paper_entry_pre_fill',
    fetchFn: async () => {
      fetched = true
      return new Response('{}')
    },
  })
  assert.equal(fetched, false)
  assert.equal(outcome.result.status, 'blocked')
  assert.match(String(outcome.result.reason), /executionQuoteMaxAgeMs|execution_quote_max_age_invalid/)

  // Also fail-closed when explicit quoteMaxAgeMs violates bounds
  const directBad = await runLiveExecutionShadow({
    env,
    intent,
    snapshots: { odd_lot: snapshot },
    quoteMaxAgeMs: { ...CUSTOM_QUOTE_MAX_AGE, book: 100 },
    referencePrice: 80.0,
    limitUp: 88.0,
    limitDown: 72.0,
    marketSessionOpen: true,
    tradingDayConfirmed: true,
    marketPhase: 'continuous',
    source: 'paper_entry_pre_fill',
    fetchFn: async () => {
      fetched = true
      return new Response('{}')
    },
  })
  assert.equal(fetched, false)
  assert.equal(directBad.result.status, 'blocked')
  assert.equal(directBad.result.reason, 'execution_quote_max_age_invalid')
})
