import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { isOnCooldown, onPostExit } from './postExit'
import { captureL4AccountContext } from './l4AccountContext'
import { pollIntradayStopLoss } from './paperExitTasks'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { OFFICIAL_RESTRICTION_CHECKED_AT_KEY, OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY } from './tradingRestrictions'

const TRADE_DATE = '2026-09-14'
const PREV_DATE = '2026-09-11'

function seedFixtureForHardStop(f: ReturnType<typeof l4NativeFixture>, opts?: { liveShadow?: boolean }) {
  const nowMs = Date.parse(`${TRADE_DATE}T10:15:00+08:00`)
  f.ports.nowMs = nowMs
  f.kvs.set('trading:risk_config', JSON.stringify({
    ...RISK_CONFIG_FIXTURE,
    system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: false },
    order: { ...RISK_CONFIG_FIXTURE.order, maxOrderValue: 1_000_000 },
  }))
  f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS, computed_at: `${PREV_DATE}T15:00:00+08:00` }))
  f.kvs.set('market:regime_state:current', JSON.stringify(buildMarketRegimeState({
    label: 'bull_market',
    runDate: PREV_DATE,
  })))
  f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, `${TRADE_DATE}T08:30:00+08:00`)
  f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
    date: TRADE_DATE,
    ok: true,
    checked_at: `${TRADE_DATE}T08:30:00+08:00`,
    sources: { twse: 'ok', tpex: 'ok' },
  }))
  f.kvs.set('market:risk_context:current', JSON.stringify({
    asOf: PREV_DATE,
    level: 'green',
    score: 10,
    targetExposureCap: 0.8,
    deRiskExistingPositions: false,
    reasons: ['healthy'],
    provenance: fixtureProvenance(PREV_DATE),
    quality: fixtureQuality(PREV_DATE, 10),
  }))

  f.sqls.core.exec(`
    INSERT OR REPLACE INTO stocks(id, symbol, name, sector, market)
    VALUES (1, '2330', 'TSMC', 'Semiconductor', 'TWSE'),
           (2, '2317', 'HonHai', 'Electronics', 'TWSE')
  `)
  f.sqls.market.exec(`
    INSERT OR REPLACE INTO stock_prices(stock_id, date, open, high, low, close, volume)
    VALUES (1, '${PREV_DATE}', 95, 97, 94, 95, 10000),
           (2, '${PREV_DATE}', 50, 51, 49, 50, 10000)
  `)
  f.sqls.paper.exec(`
    UPDATE paper_accounts SET cash = 800000 WHERE id = 1;
    INSERT INTO paper_positions(
      account_id, symbol, name, shares, avg_cost, entry_price, entry_date,
      initial_stop, trailing_stop, highest_since_entry, stop_multiplier,
      tp1_price, tp2_price, tp1_hit, original_shares, trade_lifecycle_json
    ) VALUES (
      1, '2330', 'TSMC', 2000, 100, 100, '${PREV_DATE}',
      92, 92, 100, 1, 105, 110, 0, 2000,
      '${JSON.stringify({
        swing: { policy: 'or15-5m-orl8-20-v1', entryDate: PREV_DATE, entryPrice: 100, entryOrLow: 98 },
      })}'
    )
  `)

  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  const quoteTime = new Date(nowMs).toISOString()
  const quotePayload = {
    symbol: '2330',
    status: 'ok',
    source_time: quoteTime,
    received_at: quoteTime,
    confirmed_at: quoteTime,
    quote_age_ms: 0,
    source_age_ms: 0,
    lot_type: 'board_lot',
    volume_unit: 'lots',
    last: 91,
    price: 91,
    open: 94,
    high: 95,
    low: 91,
    reference_price: 95,
    total_volume: 50000,
    bid: 91,
    ask: 91.5,
    bid_volume: 100,
    ask_volume: 100,
    bid_prices: [91, 90.9, 90.8, 90.7, 90.6],
    bid_volumes: [50, 50, 50, 50, 50],
    ask_prices: [91.5, 91.6, 91.7, 91.8, 91.9],
    ask_volumes: [50, 50, 50, 50, 50],
    session_epoch: 'continuous',
    confirmation_mode: 'stream',
    stream_heartbeat_age_ms: 500,
  }

  const shadowPackets: any[] = []
  if (opts?.liveShadow) {
    ;(f.env as any).LIVE_EXECUTION_SHADOW_CLIENT_ENABLED = '1'
    ;(f.env as any).LIVE_EXECUTION_SHADOW_GUARD_ENABLED = '0'
    ;(f.env as any).LIVE_EXECUTION_SHADOW_SCOPE = 'paper-parity-v1'
    ;(f.env as any).LIVE_EXECUTION_HMAC_SECRET = 'test-hmac-secret'
    ;(f.env as any).ML_CONTROLLER_URL = 'https://gateway.test'
    ;(f.env as any).ML_CONTROLLER_SECRET = 'test-controller-secret'
  }

  f.ports.fetchFrozen = async (input, init) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url
    if (url.includes('gateway.test')) {
      shadowPackets.push(JSON.parse(String(init?.body ?? '{}')))
      return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
    }
    if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
      return Response.json({ data: { '2330': quotePayload } })
    }
    if (/\/(orderbook|snapshot)\/2330/.test(url)) {
      return Response.json({ data: quotePayload })
    }
    return new Response('not_found', { status: 404 })
  }

  return { shadowPackets }
}

test('Card #1013 A.1: stop-day freeze functions, KV reads/writes, and UI hint are completely removed', () => {
  const postExitSrc = readFileSync(new URL('./postExit.ts', import.meta.url), 'utf8')
  const orchestratorSrc = readFileSync(new URL('./pendingBuyOrchestrator.ts', import.meta.url), 'utf8')
  const accountRiskSrc = readFileSync(new URL('./accountRiskState.ts', import.meta.url), 'utf8')
  const panelSrc = readFileSync(new URL('../../../frontend/src/components/AccountRiskPanel.tsx', import.meta.url), 'utf8')

  for (const [name, src] of [
    ['postExit.ts', postExitSrc],
    ['pendingBuyOrchestrator.ts', orchestratorSrc],
    ['accountRiskState.ts', accountRiskSrc],
    ['AccountRiskPanel.tsx', panelSrc],
  ] as const) {
    assert.ok(!src.includes('markStopDayFreeze'), `${name} must not reference markStopDayFreeze`)
    assert.ok(!src.includes('isStopDayFrozen'), `${name} must not reference isStopDayFrozen`)
    assert.ok(!src.includes('paper:stop_day_freeze:'), `${name} must not read or write paper:stop_day_freeze:*`)
  }
  assert.ok(!panelSrc.includes('停損當日凍結'), 'AccountRiskPanel.tsx must not render stop-day freeze UI hint')
})

test('Card #1013 A.1 parity: HardStop exit produces 100% identical sell/cooldown/L4-context outputs (paper + live shadow) and leaves pre-existing KV keys untouched', async () => {
  async function runScenario(opts: { preSeedOldFreezeKey: boolean; liveShadow: boolean }) {
    const f = l4NativeFixture()
    const freezeKeyOps: string[] = []
    try {
      const { shadowPackets } = seedFixtureForHardStop(f, { liveShadow: opts.liveShadow })
      const legacyFreezeKey = `paper:stop_day_freeze:${TRADE_DATE}`
      const legacyFreezeVal = JSON.stringify({ date: TRADE_DATE, trigger_symbol: '2330', category: 'HardStop' })
      if (opts.preSeedOldFreezeKey) {
        f.kvs.set(legacyFreezeKey, legacyFreezeVal)
      }

      const origGet = f.env.KV.get.bind(f.env.KV)
      const origPut = f.env.KV.put.bind(f.env.KV)
      const origDel = f.env.KV.delete.bind(f.env.KV)
      ;(f.env.KV as any).get = async (key: string, ...rest: any[]) => {
        if (key.startsWith('paper:stop_day_freeze:')) freezeKeyOps.push(`get:${key}`)
        return origGet(key, ...(rest as [any]))
      }
      ;(f.env.KV as any).put = async (key: string, val: any, ...rest: any[]) => {
        if (key.startsWith('paper:stop_day_freeze:')) freezeKeyOps.push(`put:${key}`)
        return origPut(key, val, ...(rest as [any]))
      }
      ;(f.env.KV as any).delete = async (key: string) => {
        if (key.startsWith('paper:stop_day_freeze:')) freezeKeyOps.push(`delete:${key}`)
        return origDel(key)
      }

      const poll = (await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, {
        halt: false,
        maxPositionPct: 0.25,
        buyConfThreshold: 0.6,
        sellConfThreshold: 0.65,
        targetExposurePct: 0.8,
        deRiskExistingPositions: false,
        marketRiskLevel: 'green',
      }))).result

      const orders = f.sqls.paper.prepare('SELECT symbol, side, shares, price, source FROM paper_orders ORDER BY id').all()
      const positions = f.sqls.paper.prepare('SELECT symbol, shares FROM paper_positions ORDER BY symbol').all()
      const onCooldown2330 = (await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2330'))).result
      const onCooldown2317 = (await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2317'))).result
      const postExitOutcome = (await withPaperExecutionScope(f.ports, () => onPostExit(
        { env: f.env, today: TRADE_DATE, soldSymbol: '2330', exitReason: 'swing_hard_stop_8', exitAction: 'full_sell', accountId: 1 },
        { enableRerank: false, maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays },
      ))).result
      const l4Ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, PREV_DATE))).result

      const shadowEvents = f.sqls.paper.prepare(
        "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE event_type='live_execution_shadow' ORDER BY id",
      ).all() as any[]
      // Old KV key (if present) must NOT be deleted (expires naturally per SPEC A.1)
      const legacyKeyStillPresent = f.kvs.has(legacyFreezeKey)
      return {
        poll,
        orders,
        positions,
        onCooldown2330,
        onCooldown2317,
        postExitOutcome,
        forbiddenBuys: l4Ctx.forbidden_buys,
        freezeKeyOps,
        legacyKeyStillPresent,
        shadowEvents,
        shadowOrderCount: shadowPackets.length,
        shadowIntentSymbols: shadowPackets.map((p) => p?.packet?.intent?.symbol),
      }
    } finally {
      f.close()
    }
  }

  const cleanPaper = await runScenario({ preSeedOldFreezeKey: false, liveShadow: false })
  const withStaleFreezePaper = await runScenario({ preSeedOldFreezeKey: true, liveShadow: false })
  const withLiveShadow = await runScenario({ preSeedOldFreezeKey: true, liveShadow: true })

  // Zero reads, writes, or deletes of paper:stop_day_freeze:*
  assert.deepEqual(cleanPaper.freezeKeyOps, [])
  assert.deepEqual(withStaleFreezePaper.freezeKeyOps, [])
  assert.deepEqual(withLiveShadow.freezeKeyOps, [])

  // Pre-existing KV key is left untouched (expires naturally)
  assert.equal(withStaleFreezePaper.legacyKeyStillPresent, true)

  // HardStop sold 2330 and set 5d cooldown
  assert.equal(cleanPaper.orders.length, 1)
  assert.equal((cleanPaper.orders[0] as any).symbol, '2330')
  assert.equal((cleanPaper.orders[0] as any).side, 'sell')
  assert.equal(cleanPaper.positions.length, 0)
  assert.equal(cleanPaper.onCooldown2330, true)
  assert.equal(cleanPaper.onCooldown2317, false)
  assert.ok(cleanPaper.forbiddenBuys.includes('2330'))
  assert.equal(cleanPaper.postExitOutcome.cooldown_days, 5)
  assert.equal(cleanPaper.postExitOutcome.rerank_queued, false)

  // 100% parity between clean state and state with leftover stop-day freeze KV key
  assert.deepEqual(withStaleFreezePaper.orders, cleanPaper.orders)
  assert.deepEqual(withStaleFreezePaper.positions, cleanPaper.positions)
  assert.deepEqual(withStaleFreezePaper.forbiddenBuys, cleanPaper.forbiddenBuys)
  assert.deepEqual(withStaleFreezePaper.postExitOutcome, cleanPaper.postExitOutcome)

  // Live shadow path produces identical sell order & relays to execution gateway
  assert.deepEqual(withLiveShadow.orders, cleanPaper.orders)
  assert.equal(withLiveShadow.shadowOrderCount, 1, `shadowEvents=${JSON.stringify(withLiveShadow.shadowEvents)}`)
  assert.deepEqual(withLiveShadow.shadowIntentSymbols, ['2330'])
})
