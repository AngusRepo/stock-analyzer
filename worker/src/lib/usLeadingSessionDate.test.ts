import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { fetchAndStoreUSLeading, usSessionDate } from './usLeading'

// US-DATE-ALIGN: the TW pre-open row records the US session it holds and when it was captured.
const migration = readFileSync(new URL('../../domain-migrations/market/0014_us_market_signals_session_date.sql', import.meta.url), 'utf8')

function chart(times: string[], closes: number[]) {
  return { chart: { result: [{ timestamp: times.map(t => Date.parse(t) / 1000), indicators: { quote: [{ close: closes }] } }] } }
}

test('Yahoo daily bar timestamps map to their US trading date', () => {
  assert.equal(usSessionDate('2026-11-24T14:30:00.000Z'), '2026-11-24')  // ^GSPC bar (09:30 ET)
  assert.equal(usSessionDate('2026-07-24T13:30:00.000Z'), '2026-07-24')  // EDT
  assert.equal(usSessionDate('2026-11-24T08:00:00.000Z'), '2026-11-24')  // ^VIX bar
  assert.equal(usSessionDate(null), null)
  assert.equal(usSessionDate('not-a-time'), null)
})

test('usLeading writes us_session_date < TW date, available_at and source_times to D1', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.market.exec(migration)
    // TW 2026-11-25 (Wed) 06:30 = 2026-11-24 22:30Z; the last US session is Tue 2026-11-24.
    f.ports.nowMs = Date.parse('2026-11-24T22:30:00Z')
    const bars = (hour: string) => ['2026-11-20', '2026-11-23', '2026-11-24'].map(d => `${d}T${hour}:00Z`)
    f.ports.fetchFrozen = async (input: any) => {
      const url = String(input)
      if (url.includes('%5EVIX')) return Response.json(chart(bars('08:00').slice(0, 3), [18, 19, 21]))
      return Response.json(chart(bars('14:30'), [100, 101, 102]))
    }
    const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(f.env))).result
    assert.equal(signal.date, '2026-11-25')
    assert.equal(signal.us_session_date, '2026-11-24')
    assert.ok(signal.us_session_date < signal.date)
    const row: any = f.sqls.market.prepare('SELECT date, us_session_date, available_at, source_times FROM us_market_signals').get()
    assert.equal(row.date, '2026-11-25')
    assert.equal(row.us_session_date, '2026-11-24')
    assert.equal(row.available_at, '2026-11-24T22:30:00.000Z')
    const times = JSON.parse(row.source_times)
    assert.equal(times.gspc, '2026-11-24T14:30:00.000Z')
    assert.equal(times.vix, '2026-11-24T08:00:00.000Z')
    assert.equal(times.hy, null)
  } finally { f.close() }
})
