import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  fetchAndStoreUSLeading,
  fetchHYSpreadFromFredApi,
  parseFredHyOasApiPayload,
  type FredHySpreadFetchResult,
} from './usLeading'

const migration = readFileSync(new URL('../../domain-migrations/market/0014_us_market_signals_session_date.sql', import.meta.url), 'utf8')

const FRED_API_FIXTURE = {
  observations: [
    { date: '2026-12-07', value: '3.63' },
    { date: '2026-12-06', value: '.' },
    { date: '2026-12-05', value: '.' },
    { date: '2026-12-04', value: '3.55' },
  ],
}

function chart(times: string[], closes: number[]) {
  return { chart: { result: [{ timestamp: times.map((t) => Date.parse(t) / 1000), indicators: { quote: [{ close: closes }] } }] } }
}

function makeBars(hour: string) {
  return ['2026-12-03', '2026-12-04', '2026-12-07'].map((d) => `${d}T${hour}:00Z`)
}

function isFredApiUrl(raw: string): boolean {
  return new URL(raw).hostname === 'api.stlouisfed.org'
}

function isYahooVixUrl(raw: string): boolean {
  const u = new URL(raw)
  return u.hostname === 'query1.finance.yahoo.com' && u.pathname.includes('%5EVIX')
}

test('12/28 #1: FRED API fails attempts 1 & 2, succeeds on attempt 3 with [2s, 5s] backoff and uses 3rd value', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.market.exec(migration)
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
    ;(f.env as any).FRED_API_KEY = 'fred-secret-retry-3'

    let fredCalls = 0
    const sleeps: number[] = []
    let capturedFredResult: FredHySpreadFetchResult | undefined
    f.ports.fetchFrozen = async (input: any, init?: RequestInit) => {
      const url = String(input)
      if (url.includes('fredgraph.csv')) {
        throw new Error('FRED CSV must never be called')
      }
      if (isFredApiUrl(url)) {
        assert.ok(init?.signal instanceof AbortSignal, 'per-attempt timeout signal required')
        fredCalls += 1
        if (fredCalls === 1) return new Response('server error', { status: 500 })
        if (fredCalls === 2) return new Response('bad gateway', { status: 502 })
        return Response.json({
          observations: [
            { date: '2026-12-07', value: '3.88' },
            { date: '2026-12-04', value: '3.60' },
          ],
        })
      }
      if (isYahooVixUrl(url)) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
      return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
    }

    const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(f.env, {
      fredDeps: { sleep: async (ms) => { sleeps.push(ms) } },
      onFredResult: (r) => { capturedFredResult = r },
    }))).result

    assert.equal(fredCalls, 3)
    assert.deepEqual(sleeps, [2000, 5000])
    assert.equal(signal.hy_spread, 3.88)
    assert.equal(Math.round(signal.hy_spread_chg * 100) / 100, 0.28)
    assert.equal(signal.hy_source, 'fred_api')
    assert.equal(signal.source_times.hy, '2026-12-07')
    assert.deepEqual(capturedFredResult, {
      data: { value: 3.88, prevValue: 3.6, observedAt: '2026-12-07' },
      source: 'fred_api',
      reason: null,
      attempts: 3,
    })

    const row: any = f.sqls.market.prepare('SELECT hy_spread, hy_spread_chg, source_times FROM us_market_signals').get()
    assert.equal(row.hy_spread, 3.88)
    assert.equal(Math.round(row.hy_spread_chg * 100) / 100, 0.28)
    assert.equal(JSON.parse(row.source_times).hy, '2026-12-07')
  } finally {
    f.close()
  }
})

test('12/28 #1: FRED API HTTP 400, 401, 403 do NOT retry (strictly 1 attempt, 0 sleep)', async () => {
  for (const status of [400, 401, 403]) {
    const f = l4NativeFixture()
    try {
      f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
      let calls = 0
      const sleeps: number[] = []
      f.ports.fetchFrozen = async () => {
        calls += 1
        return new Response('client error', { status })
      }
      const res = (await withPaperExecutionScope(f.ports, () => fetchHYSpreadFromFredApi('key-no-retry', {
        sleep: async (ms) => { sleeps.push(ms) },
      }))).result

      assert.equal(calls, 1, `HTTP ${status} must not retry`)
      assert.deepEqual(sleeps, [], `HTTP ${status} must not sleep`)
      assert.deepEqual(res, {
        data: null,
        source: 'none',
        reason: `fred_http_${status}`,
        attempts: 1,
      })
    } finally {
      f.close()
    }
  }
})

test('12/28 #1: FRED API respects per-attempt timeout (8s) and <=30s total budget', async () => {
  const originalFetch = globalThis.fetch
  try {
    let fakeNowMs = Date.parse('2026-12-07T22:30:00Z')
    let calls = 0
    const sleeps: number[] = []
    // Simulate each attempt consuming 14s on the clock; total budget 30s allows attempt 1 (14s) + 2s sleep + attempt 2 (14s -> 30s) and stops before 5s sleep
    globalThis.fetch = (async () => {
      calls += 1
      fakeNowMs += 14_000
      return new Response('down', { status: 503 })
    }) as typeof fetch
    const res = await fetchHYSpreadFromFredApi('key-budget', {
      now: () => fakeNowMs,
      sleep: async (ms) => { sleeps.push(ms); fakeNowMs += ms },
    })

    assert.equal(calls, 2, 'budget cap must stop before 3rd attempt when remaining <= 5s backoff')
    assert.deepEqual(sleeps, [2000])
    assert.equal(res.source, 'none')
    assert.equal(res.reason, 'fred_http_503')

    // Real AbortSignal.timeout fires on hanging request (attempt 1 & 2 timeout -> attempt 3 succeeds)
    let timeoutCount = 0
    fakeNowMs = Date.parse('2026-12-07T22:30:00Z')
    globalThis.fetch = ((_input: RequestInfo | URL, init?: RequestInit) => {
      timeoutCount += 1
      if (timeoutCount <= 2) {
        return new Promise<Response>((_resolve, reject) => {
          const keepAlive = setTimeout(() => {}, 5_000)
          init?.signal?.addEventListener('abort', () => {
            clearTimeout(keepAlive)
            reject(init.signal?.reason ?? new DOMException('timed out', 'TimeoutError'))
          }, { once: true })
        })
      }
      return Promise.resolve(Response.json(FRED_API_FIXTURE))
    }) as typeof fetch
    const recoverRes = await fetchHYSpreadFromFredApi('key-timeout-recover', {
      now: () => fakeNowMs,
      attemptTimeoutMs: 25,
      totalBudgetMs: 500,
      backoffMs: [1, 1],
      sleep: async () => {},
    })
    assert.equal(timeoutCount, 3)
    assert.equal(recoverRes.source, 'fred_api')
    assert.equal(recoverRes.data?.value, 3.63)
    assert.equal(recoverRes.attempts, 3)

    // All 3 attempts timeout -> fails with fred_timeout
    let allTimeoutAborts = 0
    globalThis.fetch = ((_input: RequestInfo | URL, init?: RequestInit) => new Promise<Response>((_resolve, reject) => {
      const keepAlive = setTimeout(() => {}, 5_000)
      init?.signal?.addEventListener('abort', () => {
        allTimeoutAborts += 1
        clearTimeout(keepAlive)
        reject(init.signal?.reason ?? new DOMException('timed out', 'TimeoutError'))
      }, { once: true })
    })) as typeof fetch
    const timeoutRes = await fetchHYSpreadFromFredApi('key-timeout', {
      now: () => fakeNowMs,
      attemptTimeoutMs: 20,
      totalBudgetMs: 500,
      backoffMs: [1, 1],
      sleep: async () => {},
    })
    assert.equal(allTimeoutAborts, 3)
    assert.equal(timeoutRes.source, 'none')
    assert.equal(timeoutRes.reason, 'fred_timeout')
    assert.equal(timeoutRes.attempts, 3)
  } finally {
    globalThis.fetch = originalFetch
  }
})

test('12/28 #1: every attempt hanging uses 8s/8s/7s timeouts and stops at the 30s budget', async () => {
  const originalFetch = globalThis.fetch
  const originalTimeout = AbortSignal.timeout
  const timeouts: number[] = []
  const sleeps: number[] = []
  const startedAt = Date.parse('2026-12-07T22:30:00Z')
  let clock = startedAt
  try {
    AbortSignal.timeout = ((ms: number) => { timeouts.push(ms); return new AbortController().signal }) as typeof AbortSignal.timeout
    globalThis.fetch = (async () => {
      clock += timeouts[timeouts.length - 1]
      throw new DOMException('timed out', 'TimeoutError')
    }) as typeof fetch
    const res = await fetchHYSpreadFromFredApi('key-hang', {
      now: () => clock,
      sleep: async (ms) => { sleeps.push(ms); clock += ms },
    })
    assert.deepEqual(timeouts, [8_000, 8_000, 7_000])
    assert.deepEqual(sleeps, [2_000, 5_000])
    assert.equal(clock - startedAt, 30_000)
    assert.equal(res.reason, 'fred_timeout')
  } finally {
    globalThis.fetch = originalFetch
    AbortSignal.timeout = originalTimeout
  }
})

test('12/28 #1: FRED API failing all 3 attempts sets hy_spread=null, hy_source=none and completes premarket normally', async () => {
  const f = l4NativeFixture()
  try {
    f.sqls.market.exec(migration)
    f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z')
    ;(f.env as any).FRED_API_KEY = 'key-all-fail'
    let fredCalls = 0
    const sleeps: number[] = []
    f.ports.fetchFrozen = async (input: any) => {
      const url = String(input)
      if (isFredApiUrl(url)) {
        fredCalls += 1
        return new Response('unavailable', { status: 503 })
      }
      if (isYahooVixUrl(url)) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
      return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
    }

    const signal: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(f.env, {
      fredDeps: { sleep: async (ms) => { sleeps.push(ms) } },
    }))).result

    assert.equal(fredCalls, 3)
    assert.deepEqual(sleeps, [2000, 5000])
    assert.equal(signal.hy_spread, null)
    assert.equal(signal.hy_spread_chg, null)
    assert.equal(signal.hy_source, 'none')
    assert.equal(signal.source_times.hy, null)
    assert.equal(signal.gspc_close, 102)
    assert.equal(signal.vix_close, 21)

    const kvStored = JSON.parse((await f.env.KV.get('us:leading:2026-12-08'))!)
    assert.equal(kvStored.hy_spread, null)
    assert.equal(kvStored.hy_source, 'none')
    const row: any = f.sqls.market.prepare('SELECT hy_spread, hy_spread_chg FROM us_market_signals').get()
    assert.equal(row.hy_spread, null)
    assert.equal(row.hy_spread_chg, null)
  } finally {
    f.close()
  }
})

test('12/28 #3: FRED API validation rejects out-of-range, jump >3, invalid date, stale (>7d) and never carries forward yesterday', () => {
  const today = '2026-12-08'

  // Valid normal payload (skips '.' weekend dots)
  assert.deepEqual(parseFredHyOasApiPayload(FRED_API_FIXTURE, today), {
    ok: true,
    data: { value: 3.63, prevValue: 3.55, observedAt: '2026-12-07' },
  })

  // Boundary: exactly 7 days old -> valid
  assert.equal(
    parseFredHyOasApiPayload({
      observations: [
        { date: '2026-12-01', value: '3.63' },
        { date: '2026-11-30', value: '3.55' },
      ],
    }, today).ok,
    true,
  )

  // Boundary: 8 days old (>7 days) -> stale failure
  const stale = parseFredHyOasApiPayload({
    observations: [
      { date: '2026-11-30', value: '3.63' },
      { date: '2026-11-27', value: '3.55' },
    ],
  }, today)
  assert.deepEqual(stale, { ok: false, reason: 'fred_stale_observation' })

  // Range boundaries: 0.5 and 25 valid; <0.5 or >25 invalid
  assert.equal(parseFredHyOasApiPayload({
    observations: [
      { date: '2026-12-07', value: '0.5' },
      { date: '2026-12-04', value: '0.6' },
    ],
  }, today).ok, true)
  assert.equal(parseFredHyOasApiPayload({
    observations: [
      { date: '2026-12-07', value: '25' },
      { date: '2026-12-04', value: '23' },
    ],
  }, today).ok, true)
  assert.deepEqual(parseFredHyOasApiPayload({
    observations: [
      { date: '2026-12-07', value: '0.49' },
      { date: '2026-12-04', value: '0.55' },
    ],
  }, today), { ok: false, reason: 'fred_value_out_of_range' })
  assert.deepEqual(parseFredHyOasApiPayload({
    observations: [
      { date: '2026-12-07', value: '25.01' },
      { date: '2026-12-04', value: '23.5' },
    ],
  }, today), { ok: false, reason: 'fred_value_out_of_range' })

  // Trailing garbage that parseFloat would accept must fail Number() validation
  assert.deepEqual(parseFredHyOasApiPayload({
    observations: [
      { date: '2026-12-07', value: '3.63abc' },
      { date: '2026-12-04', value: '3.55' },
    ],
  }, today), { ok: false, reason: 'fred_value_out_of_range' })

  // Single-day change <= 3 valid; > 3 invalid
  assert.equal(parseFredHyOasApiPayload({
    observations: [
      { date: '2026-12-07', value: '6.50' },
      { date: '2026-12-04', value: '3.50' },
    ],
  }, today).ok, true)
  assert.deepEqual(parseFredHyOasApiPayload({
    observations: [
      { date: '2026-12-07', value: '6.51' },
      { date: '2026-12-04', value: '3.50' },
    ],
  }, today), { ok: false, reason: 'fred_change_out_of_range' })

  // Invalid date formats / impossible calendar date / unsorted / future date
  // IMPORTANT: even when valid older rows exist below, invalid latest row MUST fail (never carry forward yesterday!)
  for (const badDate of ['2026-02-30', 'not-a-date', '2026/12/07', '2026-12-15']) {
    const res = parseFredHyOasApiPayload({
      observations: [
        { date: badDate, value: '3.63' },
        { date: '2026-12-04', value: '3.55' },
        { date: '2026-12-03', value: '3.50' },
      ],
    }, today)
    assert.deepEqual(res, { ok: false, reason: 'fred_invalid_date' }, `date ${badDate} must fail`)
  }
  assert.deepEqual(parseFredHyOasApiPayload({
    observations: [
      { date: '2026-12-04', value: '3.55' },
      { date: '2026-12-07', value: '3.63' },
    ],
  }, today), { ok: false, reason: 'fred_invalid_date' })
})

test('12/28 #2 + #8: FRED CSV completely removed from usLeading.ts and logs never leak API key or full URL', async () => {
  const src = readFileSync('src/lib/usLeading.ts', 'utf8')
  assert.ok(!src.includes('fredgraph.csv'), 'FRED CSV URL must be removed from usLeading.ts')
  assert.ok(!src.includes('fred_csv'), 'fred_csv source value must be removed from usLeading.ts')
  assert.ok(!src.includes('parseFredHyOasCsv'), 'CSV parser must be removed from usLeading.ts')
  assert.ok(!src.includes('fetchHYSpreadKeyless'), 'keyless CSV fetcher must be removed from usLeading.ts')
  assert.ok(!src.includes('creditSpreadFree'), 'usLeading.ts must NEVER import creditSpreadFree.ts')
  assert.ok(!src.includes('TWD') && !src.includes('usd_twd') && !src.includes('usdTwdRate'), 'must preserve usdTwdRate isolation contract')

  const secretKey = 'SECRET_FRED_API_KEY_XYZ_42'
  const originalFetch = globalThis.fetch
  const logs: string[] = []
  const origLog = console.log
  const origWarn = console.warn
  const origError = console.error
  console.log = (...args: unknown[]) => { logs.push(args.map(String).join(' ')) }
  console.warn = (...args: unknown[]) => { logs.push(args.map(String).join(' ')) }
  console.error = (...args: unknown[]) => { logs.push(args.map(String).join(' ')) }
  try {
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      throw new Error(`ECONNRESET fetching ${String(input)}`)
    }) as typeof fetch
    const res = await fetchHYSpreadFromFredApi(secretKey, {
      now: () => Date.parse('2026-12-07T22:30:00Z'),
      sleep: async () => {},
    })

    assert.equal(res.source, 'none')
    assert.equal(res.reason, 'fred_fetch_error')
    const combined = logs.join('\n') + '\n' + JSON.stringify(res)
    assert.ok(!combined.includes(secretKey), `API key leaked in logs: ${combined}`)
    assert.ok(!combined.includes('api_key='), `api_key param leaked in logs: ${combined}`)
    assert.ok(!/stlouisfed/i.test(combined), `FRED URL leaked in logs: ${combined}`)
    assert.ok(!combined.includes('https://'), `URL leaked in logs: ${combined}`)
  } finally {
    globalThis.fetch = originalFetch
    console.log = origLog
    console.warn = origWarn
    console.error = origError
  }
})

test('SA #3: watchdog retry failing FRED preserves same-day morning KV (never yesterday KV) and D1 COALESCE guards morning hy_spread', async () => {
  // 1. Yesterday's KV record must NEVER be carried forward when today's FRED fails
  {
    const f = l4NativeFixture()
    try {
      f.sqls.market.exec(migration)
      f.ports.nowMs = Date.parse('2026-12-07T22:30:00Z') // TW 2026-12-08
      ;(f.env as any).FRED_API_KEY = 'key-yesterday-guard'
      f.kvs.set('market:credit:hy_oas:latest', JSON.stringify({
        schema_version: 'credit-hy-oas-v1',
        series: 'BAMLH0A0HYM2',
        value: 3.55,
        prev_value: 3.50,
        change: 0.05,
        observation_date: '2026-12-04',
        source: 'fred:api',
        fetched_at: '2026-12-06T22:30:00.000Z', // TW 2026-12-07 (YESTERDAY!)
      }))
      f.ports.fetchFrozen = async (input: any) => {
        const url = String(input)
        if (isFredApiUrl(url)) return new Response('down', { status: 503 })
        if (isYahooVixUrl(url)) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
        return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
      }
      const sig: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(f.env, {
        fredDeps: { sleep: async () => {} },
      }))).result
      assert.equal(sig.hy_spread, null, 'Yesterday KV must NEVER be carried forward into today hy_spread')
      assert.equal(sig.hy_source, 'none')
    } finally {
      f.close()
    }
  }

  // 2. Same-day 06:30 KV record IS preserved on watchdog retry when FRED fails
  {
    const f = l4NativeFixture()
    try {
      f.sqls.market.exec(migration)
      f.ports.nowMs = Date.parse('2026-12-07T22:45:00Z') // TW 2026-12-08
      ;(f.env as any).FRED_API_KEY = 'key-sameday-guard'
      f.kvs.set('market:credit:hy_oas:latest', JSON.stringify({
        schema_version: 'credit-hy-oas-v1',
        series: 'BAMLH0A0HYM2',
        value: 3.63,
        prev_value: 3.55,
        change: 0.08,
        observation_date: '2026-12-07',
        source: 'fred:api',
        fetched_at: '2026-12-07T22:30:00.000Z', // TW 2026-12-08 (TODAY 06:30!)
      }))
      f.ports.fetchFrozen = async (input: any) => {
        const url = String(input)
        if (isFredApiUrl(url)) return new Response('down', { status: 503 })
        if (isYahooVixUrl(url)) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
        return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
      }
      const sig: any = (await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(f.env, {
        fredDeps: { sleep: async () => {} },
      }))).result
      assert.equal(sig.hy_spread, 3.63)
      assert.equal(sig.hy_source, 'fred_api')
      const d1Row: any = f.sqls.market.prepare('SELECT hy_spread FROM us_market_signals WHERE date = ?').get('2026-12-08')
      assert.equal(d1Row.hy_spread, 3.63)
    } finally {
      f.close()
    }
  }

  // 3. Even if KV is empty, D1 ON CONFLICT COALESCE prevents NULL from overwriting same-date morning row
  {
    const f = l4NativeFixture()
    try {
      f.sqls.market.exec(migration)
      f.sqls.market.prepare('INSERT INTO us_market_signals (date, hy_spread, hy_spread_chg) VALUES (?, ?, ?)').run('2026-12-08', 3.71, 0.09)
      f.ports.nowMs = Date.parse('2026-12-07T22:45:00Z') // TW 2026-12-08
      ;(f.env as any).FRED_API_KEY = 'key-d1-coalesce'
      f.ports.fetchFrozen = async (input: any) => {
        const url = String(input)
        if (isFredApiUrl(url)) return new Response('down', { status: 503 })
        if (isYahooVixUrl(url)) return Response.json(chart(makeBars('08:00'), [18, 19, 21]))
        return Response.json(chart(makeBars('14:30'), [100, 101, 102]))
      }
      await withPaperExecutionScope(f.ports, () => fetchAndStoreUSLeading(f.env, {
        fredDeps: { sleep: async () => {} },
      }))
      const d1Row: any = f.sqls.market.prepare('SELECT hy_spread, hy_spread_chg FROM us_market_signals WHERE date = ?').get('2026-12-08')
      assert.equal(d1Row.hy_spread, 3.71)
      assert.equal(d1Row.hy_spread_chg, 0.09)
    } finally {
      f.close()
    }
  }
})
