import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { fetchAndStoreUSLeading, fetchHYSpreadKeyless, parseFredHyOasCsvForUSLeading } from './usLeading'

const migration = readFileSync(new URL('../../domain-migrations/market/0014_us_market_signals_session_date.sql', import.meta.url), 'utf8')

const FRED_CSV_FIXTURE = [
  'observation_date,BAMLH0A0HYM2',
  '2026-12-03,3.48',
  '2026-12-04,3.55',
  '2026-12-05,.',
  '2026-12-07,3.63',
].join('\n')

const FRED_API_FIXTURE = {
  observations: [
    { date: '2026-12-07', value: '3.63' },
    { date: '2026-12-05', value: '.' },
    { date: '2026-12-04', value: '3.55' },
  ],
}

function chart(times: string[], closes: number[]) {
  return { chart: { result: [{ timestamp: times.map(t => Date.parse(t) / 1000), indicators: { quote: [{ close: closes }] } }] } }
}

function makeBars(hour: string) {
  return ['2026-12-03', '2026-12-04', '2026-12-07'].map(d => `${d}T${hour}:00Z`)
}

test('PR-B (5.1 + 5.2): keyless CSV succeeds without FRED_API_KEY, sends no User-Agent, and does not call API when key is set', async () => {
  for (const apiKey of [undefined, 'test-fred-key']) {
    const f = l4NativeFixture()
    try {
      f.sqls.market.exec(migration)
      f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
      ;(f.env as any).FRED_API_KEY = apiKey
      const env = f.env
      const urls: string[] = []
      let fredInit: RequestInit | undefined
      f.ports.fetchFrozen = async (input: any, init?: RequestInit) => {
        const url = String(input)
        urls.push(url)
        if (url.includes('fredgraph.csv')) {
          fredInit = init
          return new Response(FRED_CSV_FIXTURE, { status: 200, headers: { 'content-type': 'text/csv' } })
        }
        if (url.includes('api.stlouisfed.org')) {
          throw new Error('FRED API must NOT be called when keyless CSV succeeds')
        }
        if (url.includes('%5EVIX')) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
        return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
      }

      const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(env))).result
      assert.equal(signal.hy_spread, 3.63)
      assert.equal(Math.round(signal.hy_spread_chg * 100) / 100, 0.08)
      assert.equal(signal.source_times.hy, '2026-12-07')
      assert.ok(urls.some(u => u.includes('fredgraph.csv?id=BAMLH0A0HYM2&cosd=2026-11-07')))
      assert.ok(!urls.some(u => u.includes('api.stlouisfed.org')), 'API must not be called when CSV succeeds')
      // Claude C1: no spoofed User-Agent on FRED CSV
      const hdrs = new Headers(fredInit?.headers)
      assert.equal(hdrs.get('user-agent'), null)

      const row: any = f.sqls.market.prepare('SELECT hy_spread, hy_spread_chg, source_times FROM us_market_signals').get()
      assert.equal(row.hy_spread, 3.63)
      assert.equal(Math.round(row.hy_spread_chg * 100) / 100, 0.08)
      assert.equal(JSON.parse(row.source_times).hy, '2026-12-07')
    } finally {
      f.close()
    }
  }
})

test('PR-B (5.2): keyless CSV failure falls back to FRED API when key is set and matches CSV output identically', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.market.exec(migration)
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
    ;(f.env as any).FRED_API_KEY = 'fallback-key'
    const env = f.env
    let apiCalls = 0
    f.ports.fetchFrozen = async (input: any) => {
      const url = String(input)
      if (url.includes('fredgraph.csv')) {
        return new Response('<!DOCTYPE html><html>blocked</html>', { status: 200, headers: { 'content-type': 'text/html' } })
      }
      if (url.includes('api.stlouisfed.org')) {
        apiCalls += 1
        return Response.json(FRED_API_FIXTURE)
      }
      if (url.includes('%5EVIX')) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
      return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
    }

    const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(env))).result
    assert.equal(apiCalls, 1)
    assert.equal(signal.hy_spread, 3.63)
    assert.equal(Math.round(signal.hy_spread_chg * 100) / 100, 0.08)
    assert.equal(signal.source_times.hy, '2026-12-07')
  } finally {
    f.close()
  }
})

test('PR-B (5.2): keyless CSV failure without FRED_API_KEY sets hy_spread=null without failing us-leading', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.market.exec(migration)
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
    ;(f.env as any).FRED_API_KEY = undefined
    const env = f.env
    f.ports.fetchFrozen = async (input: any) => {
      const url = String(input)
      if (url.includes('fredgraph.csv')) return new Response('forbidden', { status: 403 })
      if (url.includes('%5EVIX')) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
      return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
    }

    const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(env))).result
    assert.equal(signal.hy_spread, null)
    assert.equal(signal.hy_spread_chg, null)
    assert.equal(signal.source_times.hy, null)
  } finally {
    f.close()
  }
})

test('PR-B parser & isolation contracts: legacy DATE header, failure rejection, no creditSpreadFree import', async () => {
  assert.deepEqual(
    parseFredHyOasCsvForUSLeading('\uFEFFDATE,BAMLH0A0HYM2\r\n2026-12-04,3.55\r\n2026-12-05,.\r\n2026-12-07,3.63'),
    { value: 3.63, prevValue: 3.55, observedAt: '2026-12-07' },
  )
  assert.equal(parseFredHyOasCsvForUSLeading('<!DOCTYPE html><html>challenge</html>'), null)
  assert.equal(parseFredHyOasCsvForUSLeading('observation_date,OTHER\n2026-12-04,3.55\n2026-12-07,3.63'), null)
  assert.equal(parseFredHyOasCsvForUSLeading('observation_date,BAMLH0A0HYM2\n2026-12-07,3.63'), null)
  assert.equal(parseFredHyOasCsvForUSLeading('observation_date,BAMLH0A0HYM2\n2026-12-04,0.4\n2026-12-07,0.45'), null)
  assert.equal(parseFredHyOasCsvForUSLeading('observation_date,BAMLH0A0HYM2\n2026-12-04,3.5\n2026-12-07,7.0'), null)

  // Verify fetchHYSpreadKeyless rejects text/html content-type even with CSV body
  const f = l4NativeFixture()
  try {
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
    f.ports.fetchFrozen = async () => new Response(FRED_CSV_FIXTURE, { status: 200, headers: { 'content-type': 'text/html' } })
    const res = (await withPaperExecutionScope(f.ports, () => fetchHYSpreadKeyless())).result
    assert.equal(res, null)
  } finally {
    f.close()
  }

  const src = readFileSync('src/lib/usLeading.ts', 'utf8')
  assert.ok(!src.includes('creditSpreadFree'), 'usLeading.ts must NEVER import creditSpreadFree.ts (keeps PR-A outside native closure)')
  assert.ok(!src.includes('TWD') && !src.includes('usd_twd') && !src.includes('usdTwdRate'), 'must preserve usdTwdRate isolation contract')
})
