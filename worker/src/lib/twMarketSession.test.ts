import assert from 'node:assert/strict'
import test from 'node:test'
import { withPaperExecutionScope } from './paperExecutionScope'
import { brokerQuoteWindow, isTwIntradayTradingMinute } from './twMarketSession'

test('isTwIntradayTradingMinute enforces intraday bounds, weekends, holidays and delayed close', () => {
  assert.equal(isTwIntradayTradingMinute(new Date('2026-04-29T01:00:00.000Z')), true, '09:00 TW should be inside intraday trading')
  assert.equal(isTwIntradayTradingMinute(new Date('2026-04-29T05:30:00.000Z')), true, '13:30 TW should still be inside intraday trading')
  assert.equal(isTwIntradayTradingMinute(new Date('2026-04-29T05:31:00.000Z')), false, '13:31 TW should not overwrite intraday trading logs')
  assert.equal(isTwIntradayTradingMinute(new Date('2026-04-29T05:59:00.000Z')), false, '13:59 TW should be heartbeat only, not intraday trading')
  assert.equal(isTwIntradayTradingMinute(new Date('2026-05-02T02:00:00.000Z')), false, 'Saturday must never be treated as an open market')
  assert.equal(isTwIntradayTradingMinute(new Date('2026-04-29T02:00:00.000Z'), { holiday: true }), false, 'exchange holiday must fail closed')
  assert.equal(isTwIntradayTradingMinute(new Date('2026-04-29T05:32:00.000Z'), { delayedClose: true }), true, 'delayed close may extend through 13:33')
})

function makeCountingKv(entries: Record<string, string> = {}) {
  const store = new Map(Object.entries(entries))
  let getCalls = 0
  const kv: Pick<KVNamespace, 'get'> = {
    async get(key: string, type?: string): Promise<any> {
      getCalls += 1
      const raw = store.get(key) ?? null
      if (raw == null) return null
      return type === 'json' ? JSON.parse(raw) : raw
    },
  } as Pick<KVNamespace, 'get'>
  return { kv, getCalls: () => getCalls }
}

test('brokerQuoteWindow: post-close trading day clocks return closed_phase with 0 KV reads', async () => {
  const date = '2026-12-10' // Thursday
  for (const clock of ['13:40:00', '14:20:00', '18:10:00', '18:25:00']) {
    const { kv, getCalls } = makeCountingKv()
    const nowMs = Date.parse(`${date}T${clock}+08:00`)
    const result = await brokerQuoteWindow(kv, date, nowMs)
    assert.deepEqual(result, { open: false, reason: 'closed_phase' }, `expected closed_phase at ${clock}`)
    assert.equal(getCalls(), 0, `expected 0 KV reads at ${clock}`)
  }
})

test('brokerQuoteWindow: 08:29 is closed_phase (0 KV reads); 08:30 and 10:00 are open', async () => {
  const date = '2026-12-10'
  {
    const { kv, getCalls } = makeCountingKv()
    const result = await brokerQuoteWindow(kv, date, Date.parse(`${date}T08:29:00+08:00`))
    assert.deepEqual(result, { open: false, reason: 'closed_phase' })
    assert.equal(getCalls(), 0)
  }
  for (const clock of ['08:30:00', '10:00:00']) {
    const { kv, getCalls } = makeCountingKv()
    const result = await brokerQuoteWindow(kv, date, Date.parse(`${date}T${clock}+08:00`))
    assert.deepEqual(result, { open: true, reason: 'open' }, `expected open at ${clock}`)
    assert.equal(getCalls(), 3, `expected 3 closure KV reads at ${clock}`)
  }
})

test('brokerQuoteWindow: Saturday (including makeup workday) returns closed_phase with 0 KV reads', async () => {
  const saturday = '2026-12-12'
  const { kv, getCalls } = makeCountingKv()
  const result = await brokerQuoteWindow(kv, saturday, Date.parse(`${saturday}T10:00:00+08:00`))
  assert.deepEqual(result, { open: false, reason: 'closed_phase' })
  assert.equal(getCalls(), 0)
})

test('brokerQuoteWindow: recorded closures during trading hours return closed_day', async () => {
  const date = '2026-12-10'
  const nowMs = Date.parse(`${date}T10:00:00+08:00`)
  {
    // Ad-hoc typhoon closure stored as JSON string under holiday:<date>
    const { kv, getCalls } = makeCountingKv({
      [`holiday:${date}`]: JSON.stringify({ reason: 'typhoon_adhoc_closure', source: 'twse' }),
    })
    const result = await brokerQuoteWindow(kv, date, nowMs)
    assert.deepEqual(result, { open: false, reason: 'closed_day' })
    assert.equal(getCalls(), 1)
  }
  {
    const { kv, getCalls } = makeCountingKv({
      [`market:twse_adhoc_closure_check:v1:${date}`]: 'closed',
    })
    const result = await brokerQuoteWindow(kv, date, nowMs)
    assert.deepEqual(result, { open: false, reason: 'closed_day' })
    assert.equal(getCalls(), 2)
  }
  {
    const { kv, getCalls } = makeCountingKv({
      'market:twse_holiday_schedule:v2:2026': JSON.stringify({ dates: ['2026-01-01', date] }),
    })
    const result = await brokerQuoteWindow(kv, date, nowMs)
    assert.deepEqual(result, { open: false, reason: 'closed_day' })
    assert.equal(getCalls(), 3)
  }
})

test('brokerQuoteWindow: past tradeDate returns past_session with 0 KV reads and uses paperExecutionNow by default', async () => {
  const { kv, getCalls } = makeCountingKv()
  const scoped = await withPaperExecutionScope(
    {
      environment: {} as any,
      accountId: 1,
      databases: {},
      nowMs: Date.parse('2026-12-10T10:00:00+08:00'),
      fetchFrozen: async () => new Response('', { status: 500 }),
    },
    () => brokerQuoteWindow(kv, '2026-12-09'),
  )
  assert.deepEqual(scoped.result, { open: false, reason: 'past_session' })
  assert.equal(getCalls(), 0)
})
