import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  checkSymbolCooldown,
  classifyExitReason,
  computeBlockedUntilTradingDate,
  filterOutCooldowns,
  isOnCooldown,
  listActiveCooldownSymbols,
  onPostExit,
  setCooldown,
  type CooldownAlert,
} from './postExit'
import { captureL4AccountContext } from './l4AccountContext'
import { runIntradayCheck } from './paperEntryTasks'
import { persistPendingBuyActiveState } from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { OFFICIAL_RESTRICTION_CHECKED_AT_KEY, OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY } from './tradingRestrictions'

function makeMemoryKv(initial?: Record<string, string>) {
  const store = new Map<string, { value: string; expiration?: number }>()
  for (const [k, v] of Object.entries(initial ?? {})) {
    store.set(k, { value: v })
  }
  const kv = {
    get: async (key: string) => store.get(key)?.value ?? null,
    put: async (key: string, value: string, opts?: { expirationTtl?: number }) => {
      const exp = opts?.expirationTtl ? Math.floor(Date.now() / 1000) + opts.expirationTtl : undefined
      store.set(key, { value, expiration: exp })
    },
    delete: async (key: string) => { store.delete(key) },
    list: async (opts?: { prefix?: string }) => {
      const prefix = opts?.prefix ?? ''
      const keys = [...store.entries()]
        .filter(([k]) => k.startsWith(prefix))
        .map(([name, entry]) => ({ name, ...(entry.expiration != null ? { expiration: entry.expiration } : {}) }))
      return { keys, list_complete: true }
    },
  } as unknown as KVNamespace
  return { kv, store }
}

test('Card #1013 A.2: swing_20_sessions maps to TimeStop (1 trading day)', () => {
  assert.equal(classifyExitReason('swing_20_sessions'), 'TimeStop')
  assert.equal(classifyExitReason('swing-20-sessions'), 'TimeStop')
})

test('Card #1013 A.2: Friday 5d HardStop blocks through next Friday inclusive; 1d blocks Monday whole day; 0d no block', async () => {
  const { kv, store } = makeMemoryKv()
  // 2026-09-18 is Friday
  const fridayMs = Date.parse('2026-09-18T10:30:00+08:00')
  const f = l4NativeFixture()
  try {
    f.ports.nowMs = fridayMs
    await withPaperExecutionScope(f.ports, async () => {
      assert.equal(await setCooldown(kv, '2330', 'HardStop', undefined, { today: '2026-09-18' }), 5)
      assert.equal(await setCooldown(kv, '2317', 'TimeStop', undefined, { today: '2026-09-18' }), 1)
      assert.equal(await setCooldown(kv, '2454', 'ModelRebalance', undefined, { today: '2026-09-18' }), 0)
    })

    const rec2330 = JSON.parse(store.get('paper:cooldown:2330')!.value)
    const rec2317 = JSON.parse(store.get('paper:cooldown:2317')!.value)
    assert.equal(rec2330.blocked_until_trading_date, '2026-09-25') // Next Friday inclusive
    assert.equal(rec2317.blocked_until_trading_date, '2026-09-21') // Monday
    assert.equal(store.has('paper:cooldown:2454'), false)

    // Monday 2026-09-21: both 2330 and 2317 blocked
    assert.equal(await isOnCooldown(kv, '2330', { today: '2026-09-21', nowMs: Date.parse('2026-09-21T09:05:00+08:00') }), true)
    assert.equal(await isOnCooldown(kv, '2317', { today: '2026-09-21', nowMs: Date.parse('2026-09-21T13:20:00+08:00') }), true)
    assert.equal(await isOnCooldown(kv, '2454', { today: '2026-09-21', nowMs: Date.parse('2026-09-21T09:05:00+08:00') }), false)

    // Tuesday 2026-09-22: 2317 cleared, 2330 still blocked
    assert.equal(await isOnCooldown(kv, '2317', { today: '2026-09-22', nowMs: Date.parse('2026-09-22T09:05:00+08:00') }), false)
    assert.equal(await isOnCooldown(kv, '2330', { today: '2026-09-22', nowMs: Date.parse('2026-09-22T09:05:00+08:00') }), true)
    assert.deepEqual(
      await listActiveCooldownSymbols(kv, { today: '2026-09-22', nowMs: Date.parse('2026-09-22T08:00:00+08:00') }),
      ['2330'],
    )

    // Next Friday 2026-09-25: 2330 STILL blocked (inclusive)
    assert.equal(await isOnCooldown(kv, '2330', { today: '2026-09-25', nowMs: Date.parse('2026-09-25T13:20:00+08:00') }), true)
    assert.deepEqual(
      await listActiveCooldownSymbols(kv, { today: '2026-09-25', nowMs: Date.parse('2026-09-25T08:00:00+08:00') }),
      ['2330'],
    )

    // Following Monday 2026-09-28: 2330 cleared (even though KV TTL buffer keeps key present!)
    assert.equal(store.has('paper:cooldown:2330'), true)
    assert.equal(await isOnCooldown(kv, '2330', { today: '2026-09-28', nowMs: Date.parse('2026-09-28T09:05:00+08:00') }), false)
    assert.deepEqual(
      await listActiveCooldownSymbols(kv, { today: '2026-09-28', nowMs: Date.parse('2026-09-28T08:00:00+08:00') }),
      [],
    )
  } finally {
    f.close()
  }
})

test('Card #1013 A.2: pre-long-weekend and pre-Spring-Festival holidays extend cooldown accurately; unreadable holiday:* falls back to weekends-only + alert', async () => {
  // 1) Pre-long-weekend: Thu 2026-10-08, holidays Fri 10-09 & Mon 10-12 -> 1d blocks Tue 10-13; 5d blocks Mon 10-19
  const { kv: longWeekendKv } = makeMemoryKv({
    'holiday:2026-10-09': 'Double Ten Holiday',
    'holiday:2026-10-12': 'Double Ten Observed',
  })
  const lw1 = await computeBlockedUntilTradingDate(longWeekendKv, '2026-10-08', 1)
  const lw5 = await computeBlockedUntilTradingDate(longWeekendKv, '2026-10-08', 5)
  assert.equal(lw1.blockedUntilTradingDate, '2026-10-13')
  assert.equal(lw1.holidayCalendarDegraded, false)
  assert.equal(lw5.blockedUntilTradingDate, '2026-10-19')

  // 2) Pre-Spring-Festival: Wed 2026-02-11, holidays 02-12, 02-13, 02-16..02-20, plus 02-27 Peace Memorial Day
  // First open day is Mon 2026-02-23 -> 02-23(1), 02-24(2), 02-25(3), 02-26(4), skip 02-27 + weekend -> Mon 2026-03-02(5)
  const { kv: cnyKv } = makeMemoryKv({
    'holiday:2026-02-12': 'CNY',
    'holiday:2026-02-13': 'CNY',
    'holiday:2026-02-16': 'CNY',
    'holiday:2026-02-17': 'CNY',
    'holiday:2026-02-18': 'CNY',
    'holiday:2026-02-19': 'CNY',
    'holiday:2026-02-20': 'CNY',
    'holiday:2026-02-27': '228 Holiday',
  })
  const cny5 = await computeBlockedUntilTradingDate(cnyKv, '2026-02-11', 5)
  assert.equal(cny5.blockedUntilTradingDate, '2026-03-02')
  assert.equal(cny5.holidayCalendarDegraded, false)
  // During 2026-02-23..03-02, still blocked!
  await setCooldown(cnyKv, '2330', 'HardStop', undefined, { today: '2026-02-11' })
  assert.equal(await isOnCooldown(cnyKv, '2330', { today: '2026-02-23', nowMs: Date.parse('2026-02-23T09:05:00+08:00') }), true)
  assert.equal(await isOnCooldown(cnyKv, '2330', { today: '2026-03-02', nowMs: Date.parse('2026-03-02T13:20:00+08:00') }), true)
  assert.equal(await isOnCooldown(cnyKv, '2330', { today: '2026-03-03', nowMs: Date.parse('2026-03-03T09:05:00+08:00') }), false)

  // 3) Holiday calendar unreadable -> weekends-only fallback + alert (NEVER no-block!)
  const alerts: CooldownAlert[] = []
  const brokenHolidayKv = {
    get: async (key: string) => {
      if (key.startsWith('holiday:')) throw new Error('kv_holiday_503')
      return null
    },
  } as unknown as KVNamespace
  const degraded = await computeBlockedUntilTradingDate(brokenHolidayKv, '2026-09-18', 5, {
    onAlert: (a) => { alerts.push(a) },
  })
  assert.equal(degraded.holidayCalendarDegraded, true)
  assert.equal(degraded.blockedUntilTradingDate, '2026-09-25') // Fri -> next Fri (weekends excluded)
  assert.equal(alerts.length, 1)
  assert.equal(alerts[0].code, 'cooldown_holiday_calendar_unreadable')
})

test('Card #1013 A.2: deploy-day mixed old TTL format + new trading-day format stay consistent across L4 forbidden_buys and intraday checks', async () => {
  const nowMs = Date.parse('2026-09-14T08:30:00+08:00')
  const { kv } = makeMemoryKv({
    // Old format, still active (set_at 2026-09-11 + 5 * 1.5d = 7.5d > 2026-09-14)
    'paper:cooldown:2330': JSON.stringify({
      symbol: '2330',
      category: 'HardStop',
      days: 5,
      set_at: '2026-09-11T04:00:00.000Z',
    }),
    // Old format, already expired (set_at 2026-09-01 + 1 * 1.5d < 2026-09-14)
    'paper:cooldown:2303': JSON.stringify({
      symbol: '2303',
      category: 'TrailStop',
      days: 1,
      set_at: '2026-09-01T04:00:00.000Z',
    }),
    // New format, active today
    'paper:cooldown:2317': JSON.stringify({
      symbol: '2317',
      category: 'TimeStop',
      days: 1,
      sold_date: '2026-09-11',
      blocked_until_trading_date: '2026-09-14',
      set_at: '2026-09-11T05:15:00.000Z',
    }),
    // New format, expired (still in KV TTL buffer)
    'paper:cooldown:2454': JSON.stringify({
      symbol: '2454',
      category: 'TimeStop',
      days: 1,
      sold_date: '2026-09-10',
      blocked_until_trading_date: '2026-09-11',
      set_at: '2026-09-10T05:15:00.000Z',
    }),
  })

  const activeListed = await listActiveCooldownSymbols(kv, { today: '2026-09-14', nowMs })
  assert.deepEqual(activeListed, ['2317', '2330'])

  // Shared helper agrees symbol-by-symbol
  for (const [sym, expected] of [['2330', true], ['2317', true], ['2303', false], ['2454', false]] as const) {
    assert.equal(await isOnCooldown(kv, sym, { today: '2026-09-14', nowMs }), expected, `mismatch for ${sym}`)
  }
  const filtered = await filterOutCooldowns(kv, ['2330', '2317', '2303', '2454'], { today: '2026-09-14', nowMs })
  assert.deepEqual(filtered, ['2303', '2454'])
})

test('Card #1013 A.2: sold twice same day never shortens an existing longer cooldown and extends when second exit is stricter', async () => {
  const { kv, store } = makeMemoryKv()
  // Case 1: HardStop (5d -> 2026-09-25) then TrailStop (1d -> 2026-09-21) then ModelRebalance (0d)
  await setCooldown(kv, '2330', 'HardStop', undefined, { today: '2026-09-18' })
  await setCooldown(kv, '2330', 'TrailStop', undefined, { today: '2026-09-18' })
  await setCooldown(kv, '2330', 'ModelRebalance', undefined, { today: '2026-09-18' })
  assert.equal(JSON.parse(store.get('paper:cooldown:2330')!.value).blocked_until_trading_date, '2026-09-25')

  // Case 2: TrailStop (1d -> 2026-09-21) then HardStop (5d -> 2026-09-25) -> extends to 09-25
  await setCooldown(kv, '2317', 'TrailStop', undefined, { today: '2026-09-18' })
  assert.equal(JSON.parse(store.get('paper:cooldown:2317')!.value).blocked_until_trading_date, '2026-09-21')
  await setCooldown(kv, '2317', 'HardStop', undefined, { today: '2026-09-18' })
  assert.equal(JSON.parse(store.get('paper:cooldown:2317')!.value).blocked_until_trading_date, '2026-09-25')
})

test('Card #1013 A.2 補充: unreadable or malformed cooldown KV fails closed (+ alert) across helpers, paper intraday buy, and live shadow path', async () => {
  // 1) Pure helpers fail closed + emit alerts on KV throw & corrupt JSON
  const alerts: CooldownAlert[] = []
  const failingKv = {
    get: async (key: string) => {
      if (key === 'paper:cooldown:2330') throw new Error('kv_cooldown_503')
      if (key === 'paper:cooldown:2317') return '{corrupt_json'
      return null
    },
    list: async () => ({
      keys: [{ name: 'paper:cooldown:2330' }, { name: 'paper:cooldown:2317' }],
      list_complete: true,
    }),
  } as unknown as KVNamespace

  const c1 = await checkSymbolCooldown(failingKv, '2330', { today: '2026-09-14', onAlert: (a) => { alerts.push(a) } })
  const c2 = await checkSymbolCooldown(failingKv, '2317', { today: '2026-09-14', onAlert: (a) => { alerts.push(a) } })
  const c3 = await checkSymbolCooldown(failingKv, '2454', { today: '2026-09-14', onAlert: (a) => { alerts.push(a) } })
  assert.equal(c1.blocked, true)
  assert.equal(c1.reason, 'kv_read_error')
  assert.equal(c2.blocked, true)
  assert.equal(c2.reason, 'record_malformed')
  assert.equal(c3.blocked, false)
  assert.deepEqual(await filterOutCooldowns(failingKv, ['2330', '2317', '2454'], { today: '2026-09-14' }), ['2454'])
  assert.deepEqual(await listActiveCooldownSymbols(failingKv, { today: '2026-09-14' }), ['2317', '2330'])
  assert.ok(alerts.some((a) => a.code === 'cooldown_kv_read_failed' && a.symbol === '2330'))
  assert.ok(alerts.some((a) => a.code === 'cooldown_record_malformed' && a.symbol === '2317'))

  // 2) Full runIntradayCheck integration (both paper & live shadow): unreadable cooldown KV blocks buy + emits alert + 0 orders + 0 live shadow packets
  for (const liveShadow of [false, true]) {
    const f = l4NativeFixture()
    try {
      const TRADE_DATE = '2026-09-14'
      const PREV_DATE = '2026-09-11'
      const nowMs = Date.parse(`${TRADE_DATE}T09:20:00+08:00`)
      f.ports.nowMs = nowMs
      f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
      f.kvs.set('trading:risk_config', JSON.stringify({
        ...RISK_CONFIG_FIXTURE,
        system: { ...RISK_CONFIG_FIXTURE.system, killSwitch: false },
      }))
      f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS, computed_at: `${PREV_DATE}T15:00:00+08:00` }))
      f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: PREV_DATE, computedAt: `${PREV_DATE}T14:00:00Z` })))
      f.sqls.core.prepare("INSERT OR REPLACE INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green')").run(PREV_DATE)
      f.sqls.market.prepare('INSERT OR REPLACE INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,.6,60)').run(PREV_DATE)
      f.sqls.market.prepare("INSERT OR REPLACE INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)")
        .run(PREV_DATE, `${PREV_DATE}T14:00:00Z`)
      f.seedRiskQuality(PREV_DATE, 10)
      f.sqls.learning.exec(`
        CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
          singleton_id INTEGER PRIMARY KEY,
          artifact_id TEXT,
          cohort_id TEXT,
          payload_checksum TEXT,
          base_artifact_set_checksum TEXT
        );
        INSERT OR REPLACE INTO active8_ensemble_pointer_v1(singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum)
        VALUES (1, 'art-1', 'coh-1', 'p1', 'b1');
      `)
      f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, `${TRADE_DATE}T08:30:00+08:00`)
      f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
        date: TRADE_DATE, ok: true, checked_at: `${TRADE_DATE}T08:30:00+08:00`, sources: { twse: 'ok', tpex: 'ok' },
      }))
      f.sqls.core.prepare("INSERT OR REPLACE INTO stocks(id,symbol,name,sector,market) VALUES(1,'2330','TSMC','Semi','TWSE')").run()
      f.sqls.market.prepare("INSERT OR REPLACE INTO stock_prices(stock_id,date,open,high,low,close,volume) VALUES(1,?,100,101,99,100,50000)").run(PREV_DATE)
      f.sqls.paper.prepare('UPDATE paper_accounts SET cash=1000000 WHERE id=1').run()
      f.sqls.paper.prepare("INSERT OR REPLACE INTO paper_daily_snapshots(account_id,date,total_value,cash,positions_value,pnl,pnl_pct) VALUES(1,'2026-09-09',1000000,1000000,0,0,0),(1,'2026-09-10',1000000,1000000,0,0,0),(1,?,1000000,1000000,0,0,0)").run(PREV_DATE)

      await withPaperExecutionScope(f.ports, () => persistPendingBuyActiveState(f.env, TRADE_DATE, [{
        symbol: '2330',
        name: 'TSMC',
        signal: 'BUY',
        confidence: 0.8,
        ml_entry_price: 100,
        ml_stop_loss: 92,
        ml_target1: 110,
        ml_target2: 120,
        reason: 'test',
        debate_verdict: 'skipped',
        risk_pct: 0.015,
        kelly_pct: null,
        watch_points: [],
      } as any], { status: 'ready', prev_day: PREV_DATE }))

      // Inject KV failure ONLY for paper:cooldown:2330
      const origGet = f.env.KV.get.bind(f.env.KV)
      ;(f.env.KV as any).get = async (key: string, ...rest: any[]) => {
        if (key === 'paper:cooldown:2330') throw new Error('kv_cooldown_outage_503')
        return origGet(key, ...(rest as [any]))
      }

      const shadowCalls: any[] = []
      if (liveShadow) {
        ;(f.env as any).LIVE_EXECUTION_SHADOW_CLIENT_ENABLED = '1'
        ;(f.env as any).LIVE_EXECUTION_SHADOW_GUARD_ENABLED = '0'
        ;(f.env as any).LIVE_EXECUTION_SHADOW_SCOPE = 'paper-parity-v1'
        ;(f.env as any).LIVE_EXECUTION_HMAC_SECRET = 'test-hmac-secret'
        ;(f.env as any).ML_CONTROLLER_URL = 'https://gateway.test'
        ;(f.env as any).ML_CONTROLLER_SECRET = 'test-controller-secret'
      }
      const quoteTime = new Date(nowMs).toISOString()
      const q = {
        symbol: '2330', status: 'ok', source_time: quoteTime, received_at: quoteTime, confirmed_at: quoteTime,
        quote_age_ms: 0, source_age_ms: 0, lot_type: 'board_lot', volume_unit: 'lots',
        last: 100, price: 100, open: 100, high: 101, low: 99.5, reference_price: 100, total_volume: 50000,
        bid: 99.9, ask: 100, bid_volume: 100, ask_volume: 100,
        bid_prices: [99.9, 99.8, 99.7, 99.6, 99.5], ask_prices: [100, 100.1, 100.2, 100.3, 100.4],
        bid_volumes: [50, 50, 50, 50, 50], ask_volumes: [50, 50, 50, 50, 50],
      }
      f.ports.fetchFrozen = async (input, init) => {
        const url = String(input)
        if (url.includes('/finlab/execution/shadow-relay')) {
          shadowCalls.push(JSON.parse(String(init?.body ?? '{}')))
          return Response.json({ status: 'pass', reason: 'shadow_ok', can_submit_real_order: false })
        }
        if (url.includes('gateway.test')) {
          return Response.json({ status: 'ok' })
        }
        if (url.endsWith('/orderbooks') || url.endsWith('/snapshots') || url.endsWith('/quotes')) {
          return Response.json({ data: { '2330': q } })
        }
        return Response.json({ data: q })
      }

      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))

      const buyOrders = f.sqls.paper.prepare("SELECT * FROM paper_orders WHERE side='buy'").all()
      assert.equal(buyOrders.length, 0, `liveShadow=${liveShadow}: unreadable cooldown KV must block buy`)
      assert.equal(shadowCalls.length, 0, `liveShadow=${liveShadow}: must not relay live shadow buy when cooldown KV unreadable`)
      const events = f.sqls.paper.prepare(
        "SELECT symbol, status, reason FROM paper_execution_events WHERE symbol='2330' AND reason IN ('cooldown_kv_read_failed','post_exit_cooldown_read_failed')",
      ).all() as any[]
      assert.ok(events.length > 0, `liveShadow=${liveShadow}: must record fail-closed cooldown alert event`)
      const opsLogs = f.sqls.ops.prepare(
        "SELECT level, cron_name, message FROM system_logs WHERE message LIKE '%cooldown_kv_read_failed%'",
      ).all() as any[]
      assert.ok(opsLogs.length > 0, `liveShadow=${liveShadow}: must emit ops system_logs alert`)
    } finally {
      f.close()
    }
  }
})

test('Card #1013 cleanup: listActiveCooldownSymbols preserves already-read symbols if KV pagination fails mid-way', async () => {
  const alerts: CooldownAlert[] = []
  const partialFailKv = {
    get: async (key: string) => {
      if (key === 'paper:cooldown:2330') {
        return JSON.stringify({
          symbol: '2330',
          category: 'HardStop',
          days: 5,
          sold_date: '2026-09-14',
          blocked_until_trading_date: '2026-09-21',
          set_at: '2026-09-14T02:15:00.000Z',
        })
      }
      if (key === 'paper:cooldown:2317') {
        return JSON.stringify({
          symbol: '2317',
          category: 'TimeStop',
          days: 1,
          sold_date: '2026-09-10',
          blocked_until_trading_date: '2026-09-11', // expired -> must NOT be included
          set_at: '2026-09-10T05:15:00.000Z',
        })
      }
      return null
    },
    list: async (opts?: { cursor?: string }) => {
      if (!opts?.cursor) {
        return {
          keys: [{ name: 'paper:cooldown:2330' }, { name: 'paper:cooldown:2317' }],
          list_complete: false,
          cursor: 'page-2',
        }
      }
      throw new Error('kv_list_page2_503')
    },
  } as unknown as KVNamespace

  const listed = await listActiveCooldownSymbols(partialFailKv, {
    today: '2026-09-14',
    nowMs: Date.parse('2026-09-14T10:00:00+08:00'),
    onAlert: (a) => { alerts.push(a) },
  })
  assert.deepEqual(listed, ['2330'], 'must preserve active symbols read on page 1 instead of discarding to []')
  assert.equal(alerts.length, 1)
  assert.equal(alerts[0].code, 'cooldown_kv_list_failed')
  assert.equal(alerts[0].detail?.preserved_symbols, 1)
})
