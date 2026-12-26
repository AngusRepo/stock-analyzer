import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { parseFredHyOasCsv } from './creditSpreadFree'
import {
  fetchAndStoreUSLeading,
  fetchHYSpreadKeyless,
  fetchHYSpreadWithFallback,
  parseFredHyOasCsvForUSLeading,
} from './usLeading'

const migration = readFileSync(new URL('../../domain-migrations/market/0014_us_market_signals_session_date.sql', import.meta.url), 'utf8')

// Real 2026-12-09 FRED BAMLH0A0HYM2 CSV tail fixture (12/04=3.55, 12/07=3.63)
const FRED_CSV_FIXTURE = [
  'observation_date,BAMLH0A0HYM2',
  '2026-11-27,3.68',
  '2026-11-30,3.60',
  '2026-12-01,3.51',
  '2026-12-02,3.48',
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

function isFredCsvUrl(raw: string): boolean {
  const u = new URL(raw)
  return u.hostname === 'fred.stlouisfed.org' && u.pathname.endsWith('/fredgraph.csv')
}

function isFredApiUrl(raw: string): boolean {
  return new URL(raw).hostname === 'api.stlouisfed.org'
}

function isYahooVixUrl(raw: string): boolean {
  const u = new URL(raw)
  return u.hostname === 'query1.finance.yahoo.com' && u.pathname.includes('%5EVIX')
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
        if (isFredCsvUrl(url)) {
          fredInit = init
          return new Response(FRED_CSV_FIXTURE, { status: 200, headers: { 'content-type': 'text/csv' } })
        }
        if (isFredApiUrl(url)) {
          throw new Error('FRED API must NOT be called when keyless CSV succeeds')
        }
        if (isYahooVixUrl(url)) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
        return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
      }

      const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(env))).result
      assert.equal(signal.hy_spread, 3.63)
      assert.equal(Math.round(signal.hy_spread_chg * 100) / 100, 0.08)
      assert.equal(signal.hy_source, 'fred_csv')
      assert.equal(signal.source_times.hy, '2026-12-07')
      const fredUrl = urls.find(isFredCsvUrl)
      assert.ok(fredUrl, 'must fetch FRED keyless CSV')
      const parsedFredUrl = new URL(fredUrl)
      assert.equal(parsedFredUrl.searchParams.get('id'), 'BAMLH0A0HYM2')
      assert.equal(parsedFredUrl.searchParams.get('cosd'), '2026-11-07')
      assert.ok(!urls.some(isFredApiUrl), 'API must not be called when CSV succeeds')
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
      if (isFredCsvUrl(url)) {
        return new Response('<!DOCTYPE html><html>blocked</html>', { status: 200, headers: { 'content-type': 'text/html' } })
      }
      if (isFredApiUrl(url)) {
        apiCalls += 1
        return Response.json(FRED_API_FIXTURE)
      }
      if (isYahooVixUrl(url)) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
      return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
    }

    const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(env))).result
    assert.equal(apiCalls, 1)
    assert.equal(signal.hy_spread, 3.63)
    assert.equal(Math.round(signal.hy_spread_chg * 100) / 100, 0.08)
    assert.equal(signal.hy_source, 'fred_api')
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
      if (isFredCsvUrl(url)) return new Response('forbidden', { status: 403 })
      if (isYahooVixUrl(url)) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
      return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
    }

    const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(env))).result
    assert.equal(signal.hy_spread, null)
    assert.equal(signal.hy_spread_chg, null)
    assert.equal(signal.hy_source, 'none')
    assert.equal(signal.source_times.hy, null)
  } finally {
    f.close()
  }
})

test('12/24 SA: fetchHYSpreadWithFallback reports source fred_csv, fred_api, and none explicitly', async () => {
  const f = l4NativeFixture()
  try {
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')

    f.ports.fetchFrozen = async (input: any) => {
      if (isFredCsvUrl(String(input))) return new Response(FRED_CSV_FIXTURE, { status: 200, headers: { 'content-type': 'text/csv' } })
      throw new Error('API should not be called when CSV succeeds')
    }
    const csvRes = (await withPaperExecutionScope(f.ports, () => fetchHYSpreadWithFallback('k'))).result
    assert.equal(csvRes.source, 'fred_csv')
    assert.equal(csvRes.data?.value, 3.63)

    f.ports.fetchFrozen = async (input: any) => {
      if (isFredCsvUrl(String(input))) return new Response('forbidden', { status: 403 })
      if (isFredApiUrl(String(input))) return Response.json(FRED_API_FIXTURE)
      return new Response('unexpected', { status: 404 })
    }
    const apiRes = (await withPaperExecutionScope(f.ports, () => fetchHYSpreadWithFallback('k'))).result
    assert.equal(apiRes.source, 'fred_api')
    assert.equal(apiRes.data?.value, 3.63)

    f.ports.fetchFrozen = async () => new Response('down', { status: 503 })
    const noneWithKey = (await withPaperExecutionScope(f.ports, () => fetchHYSpreadWithFallback('k'))).result
    assert.deepEqual(noneWithKey, { data: null, source: 'none' })
    const noneNoKey = (await withPaperExecutionScope(f.ports, () => fetchHYSpreadWithFallback(undefined))).result
    assert.deepEqual(noneNoKey, { data: null, source: 'none' })
  } finally {
    f.close()
  }
})

test('PR-B F1 (SPEC D7): usLeading and creditSpreadFree CSV parsers produce identical outputs on all fixtures', () => {
  const cases: Array<[string, string]> = [
    ['real_1209_fred_csv_tail', FRED_CSV_FIXTURE],
    ['legacy_DATE_with_bom_and_dots', '\uFEFFDATE,BAMLH0A0HYM2\r\n2026-12-04,3.55\r\n2026-12-05,.\r\n2026-12-07,3.63'],
    ['html_challenge', '<!DOCTYPE html><html>challenge</html>'],
    ['wrong_header', 'observation_date,OTHER\n2026-12-04,3.55\n2026-12-07,3.63'],
    ['only_one_valid_row', 'observation_date,BAMLH0A0HYM2\n2026-12-04,.\n2026-12-07,3.63'],
    ['value_below_min', 'observation_date,BAMLH0A0HYM2\n2026-12-04,0.40\n2026-12-07,0.45'],
    ['value_above_max', 'observation_date,BAMLH0A0HYM2\n2026-12-04,24.5\n2026-12-07,26.0'],
    ['abs_change_above_3', 'observation_date,BAMLH0A0HYM2\n2026-12-04,3.50\n2026-12-07,7.00'],
    ['empty_body', ''],
    ['invalid_calendar_date', 'observation_date,BAMLH0A0HYM2\n2026-02-30,3.55\n2026-12-07,3.63'],
  ]

  for (const [name, csv] of cases) {
    const freeRes = parseFredHyOasCsv(csv)
    const leadingRes = parseFredHyOasCsvForUSLeading(csv)
    if ('value' in freeRes) {
      assert.deepEqual(
        leadingRes,
        { value: freeRes.value, prevValue: freeRes.prev_value, observedAt: freeRes.observation_date },
        `parser parity mismatch on valid case: ${name}`,
      )
    } else {
      assert.equal(leadingRes, null, `parser parity mismatch on failure case: ${name}`)
    }
  }
})

test('PR-B parser & isolation contracts: text/html rejection and no creditSpreadFree import in usLeading.ts', async () => {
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
