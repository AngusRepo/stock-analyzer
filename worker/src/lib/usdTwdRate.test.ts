import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  USD_TWD_KV_KEY,
  USD_TWD_KV_TTL_SECONDS,
  USD_TWD_SCHEMA_VERSION,
  USD_TWD_SOURCE_YAHOO,
  readUsdTwdRate,
  refreshUsdTwdRate,
  resolveUsdTwd,
  type UsdTwdRateRecord,
} from './usdTwdRate'

interface PutCall {
  key: string
  value: string
  options?: { expirationTtl?: number }
}

function createMemoryKv(initial?: Record<string, string>) {
  const store = new Map<string, string>(Object.entries(initial ?? {}))
  const puts: PutCall[] = []
  return {
    store,
    puts,
    async get(key: string): Promise<string | null> {
      return store.get(key) ?? null
    },
    async put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void> {
      puts.push({ key, value, options })
      store.set(key, value)
    },
  }
}

function yahooFixture(overrides?: {
  symbol?: string
  currency?: string
  regularMarketTime?: number | null
  closes?: Array<number | null>
}) {
  return {
    chart: {
      result: [
        {
          meta: {
            symbol: overrides?.symbol ?? 'TWD=X',
            currency: overrides?.currency ?? 'TWD',
            instrumentType: 'CURRENCY',
            regularMarketPrice: 33.015,
            chartPreviousClose: 32.9627,
            previousClose: null,
            regularMarketTime: overrides && 'regularMarketTime' in overrides ? overrides.regularMarketTime : 1796810516,
          },
          timestamp: [1796256000, 1796342400, 1796428800, 1796688000, 1796774400],
          indicators: {
            quote: [
              {
                close: overrides?.closes ?? [32.9627, 32.918, 33.0398, 32.9648, 33.015],
              },
            ],
          },
        },
      ],
      error: null,
    },
  }
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  })
}

const VALID_EXISTING_RECORD: UsdTwdRateRecord = {
  schema_version: USD_TWD_SCHEMA_VERSION,
  rate: 32.85,
  prev_rate: 32.8,
  change_pct: 0.15,
  source: USD_TWD_SOURCE_YAHOO,
  observed_at: '2026-12-08T10:00:00.000Z',
  source_date: '2026-12-08',
  fetched_at: '2026-12-08T22:30:00.000Z',
}

test('refreshUsdTwdRate (a): Yahoo TWD=X success writes KV with 14d TTL and UTC+8 source_date', async () => {
  const kv = createMemoryKv()
  const requests: Array<{ url: string; init?: RequestInit }> = []
  const fakeFetch: typeof fetch = async (input, init) => {
    requests.push({ url: String(input), init })
    return jsonResponse(yahooFixture())
  }
  const fixedNow = Date.parse('2026-12-09T22:30:04.000Z')

  const res = await refreshUsdTwdRate({ KV: kv }, { fetch: fakeFetch, now: () => fixedNow })

  assert.equal(res.status, 'yahoo')
  assert.deepEqual(res.reasons, [])
  assert.equal(requests.length, 1)
  assert.equal(requests[0].url, 'https://query1.finance.yahoo.com/v8/finance/chart/TWD%3DX?interval=1d&range=5d')
  assert.equal((requests[0].init?.headers as Record<string, string>)?.['User-Agent'], 'Mozilla/5.0')
  assert.ok(requests[0].init?.signal instanceof AbortSignal)

  assert.equal(kv.puts.length, 1)
  assert.equal(kv.puts[0].key, USD_TWD_KV_KEY)
  assert.equal(kv.puts[0].options?.expirationTtl, 1209600)
  assert.equal(USD_TWD_KV_TTL_SECONDS, 14 * 86400)

  const stored = JSON.parse(kv.puts[0].value) as UsdTwdRateRecord
  assert.deepEqual(stored, res.record)
  assert.equal(stored.schema_version, 'usd-twd-rate-v1')
  assert.equal(stored.rate, 33.015)
  assert.equal(stored.prev_rate, 32.9648)
  assert.equal(stored.change_pct, 0.15)
  assert.equal(stored.source, 'yahoo:TWD=X')
  assert.equal(stored.observed_at, '2026-12-09T10:01:56.000Z')
  assert.equal(stored.source_date, '2026-12-09')
  assert.equal(stored.fetched_at, '2026-12-09T22:30:04.000Z')
})

test('refreshUsdTwdRate (a2): source_date converts regularMarketTime to UTC+8 date across midnight', async () => {
  const kv = createMemoryKv()
  // 2026-12-09T18:00:00Z = 2026-12-10T02:00:00+08:00
  const utc18 = Math.floor(Date.parse('2026-12-09T18:00:00.000Z') / 1000)
  const fakeFetch: typeof fetch = async () => jsonResponse(yahooFixture({ regularMarketTime: utc18 }))

  const res = await refreshUsdTwdRate({ KV: kv }, { fetch: fakeFetch, now: () => Date.parse('2026-12-09T22:30:00.000Z') })
  assert.equal(res.status, 'yahoo')
  assert.equal(res.record?.observed_at, '2026-12-09T18:00:00.000Z')
  assert.equal(res.record?.source_date, '2026-12-10')
})

test('refreshUsdTwdRate (b): Yahoo failure modes retain previous KV value without throwing or calling fallback', async () => {
  const existingJson = JSON.stringify(VALID_EXISTING_RECORD)
  const badCases: Array<{ name: string; respond: () => Response }> = [
    { name: '404', respond: () => new Response('not found', { status: 404 }) },
    { name: 'currency=USD', respond: () => jsonResponse(yahooFixture({ currency: 'USD' })) },
    { name: 'symbol=USD=X', respond: () => jsonResponse(yahooFixture({ symbol: 'USD=X' })) },
    { name: 'closes all null', respond: () => jsonResponse(yahooFixture({ closes: [null, null, null] })) },
    { name: 'rate out of range (3.3)', respond: () => jsonResponse(yahooFixture({ closes: [3.29, 3.3] })) },
    { name: 'change_pct > 5%', respond: () => jsonResponse(yahooFixture({ closes: [30.0, 32.0] })) },
    { name: 'missing regularMarketTime', respond: () => jsonResponse(yahooFixture({ regularMarketTime: null })) },
  ]

  for (const tc of badCases) {
    const kv = createMemoryKv({ [USD_TWD_KV_KEY]: existingJson })
    let fetchCount = 0
    const fakeFetch: typeof fetch = async () => {
      fetchCount += 1
      return tc.respond()
    }

    const res = await refreshUsdTwdRate({ KV: kv }, { fetch: fakeFetch })
    assert.equal(res.status, 'failed', `case ${tc.name} should fail`)
    assert.ok(res.reasons.length > 0, `case ${tc.name} should report reason`)
    assert.equal(fetchCount, 1, `case ${tc.name} should only call Yahoo once (no BOT fallback)`)
    assert.equal(kv.puts.length, 0, `case ${tc.name} must not overwrite KV`)
    assert.equal(kv.store.get(USD_TWD_KV_KEY), existingJson, `case ${tc.name} must preserve previous KV value`)
  }
})

test('refreshUsdTwdRate (c): network throw returns failed, preserves KV, and never throws', async () => {
  const existingJson = JSON.stringify(VALID_EXISTING_RECORD)
  const kv = createMemoryKv({ [USD_TWD_KV_KEY]: existingJson })
  const fakeFetch: typeof fetch = async () => {
    throw new Error('ECONNRESET')
  }

  const res = await refreshUsdTwdRate({ KV: kv }, { fetch: fakeFetch })
  assert.equal(res.status, 'failed')
  assert.ok(res.reasons[0]?.includes('yahoo_fetch_error:ECONNRESET'))
  assert.equal(kv.puts.length, 0)
  assert.equal(kv.store.get(USD_TWD_KV_KEY), existingJson)
})

test('readUsdTwdRate (d): returns valid record and rejects malformed records', async () => {
  const validKv = createMemoryKv({ [USD_TWD_KV_KEY]: JSON.stringify(VALID_EXISTING_RECORD) })
  assert.deepEqual(await readUsdTwdRate(validKv), VALID_EXISTING_RECORD)

  assert.equal(await readUsdTwdRate(null), null)
  assert.equal(await readUsdTwdRate(createMemoryKv()), null)

  const invalidPayloads: Array<{ name: string; raw: string }> = [
    { name: 'invalid JSON', raw: '{not-json' },
    { name: 'wrong schema_version', raw: JSON.stringify({ ...VALID_EXISTING_RECORD, schema_version: 'v0' }) },
    { name: 'non-finite rate', raw: JSON.stringify({ ...VALID_EXISTING_RECORD, rate: '33.0' }) },
    { name: 'rate below 20', raw: JSON.stringify({ ...VALID_EXISTING_RECORD, rate: 19.99 }) },
    { name: 'rate above 50', raw: JSON.stringify({ ...VALID_EXISTING_RECORD, rate: 50.01 }) },
    { name: 'unsupported source (bot)', raw: JSON.stringify({ ...VALID_EXISTING_RECORD, source: 'bot:flcsv' }) },
    { name: 'bad source_date format', raw: JSON.stringify({ ...VALID_EXISTING_RECORD, source_date: '2026/12/09' }) },
    { name: 'missing observed_at', raw: JSON.stringify({ ...VALID_EXISTING_RECORD, observed_at: '' }) },
  ]

  for (const tc of invalidPayloads) {
    const kv = createMemoryKv({ [USD_TWD_KV_KEY]: tc.raw })
    assert.equal(await readUsdTwdRate(kv), null, `expected null for ${tc.name}`)
  }
})

test('resolveUsdTwd (e): KV > FinLab world_index > null priority', () => {
  const finlabContext = {
    usdTwd: 32.5,
    usdTwdChangePct: -0.2,
    factors: [{ id: 'usd_twd', source_date: '2026-12-07' }],
  }

  // 1. Both present -> KV wins
  assert.deepEqual(resolveUsdTwd(VALID_EXISTING_RECORD, finlabContext), {
    usdTwd: 32.85,
    usdTwdChangePct: 0.15,
    source: 'yahoo:TWD=X',
    sourceDate: '2026-12-08',
    fxStatus: '穩定',
  })

  // 2. KV null, FinLab present -> FinLab fallback
  assert.deepEqual(resolveUsdTwd(null, finlabContext), {
    usdTwd: 32.5,
    usdTwdChangePct: -0.2,
    source: 'canonical_regime_context_daily.world_index',
    sourceDate: '2026-12-07',
    fxStatus: '穩定',
  })

  // 3. Both null -> all null
  assert.deepEqual(resolveUsdTwd(null, null), {
    usdTwd: null,
    usdTwdChangePct: null,
    source: null,
    sourceDate: null,
    fxStatus: null,
  })
})

test('source isolation & wiring contracts (f)', () => {
  const adminTriggerSrc = readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
  const handlerStart = adminTriggerSrc.indexOf("'us-leading': async () => {")
  const handlerEnd = adminTriggerSrc.indexOf('    adapt: async () => {', handlerStart)
  assert.ok(handlerStart >= 0 && handlerEnd > handlerStart, "'us-leading' admin trigger handler must exist")
  const handler = adminTriggerSrc.slice(handlerStart, handlerEnd)
  assert.ok(handler.includes('refreshUsdTwdRate'), "'us-leading' admin trigger handler must invoke refreshUsdTwdRate")
  assert.ok(handler.includes('c.executionCtx.waitUntil'), "'us-leading' admin trigger handler must isolate FX refresh via waitUntil")
  assert.ok(
    handler.includes("r.status !== 'yahoo'") && handler.includes("console.warn('[usd-twd] refresh failed:'"),
    "'us-leading' admin trigger handler must warn when refreshUsdTwdRate returns non-yahoo status",
  )
  assert.ok(!handler.includes('await c.executionCtx.waitUntil'), 'waitUntil must not be awaited so us-leading duration/summary stay unchanged')
  assert.ok(handler.includes('return signal'), "'us-leading' handler must preserve its original return value")

  const usLeadingSrc = readFileSync('src/lib/usLeading.ts', 'utf8')
  assert.ok(!usLeadingSrc.includes('TWD'), 'usLeading.ts must not mention TWD')
  assert.ok(!usLeadingSrc.includes('usd_twd'), 'usLeading.ts must not mention usd_twd')
  assert.ok(!usLeadingSrc.includes('usdTwdRate'), 'usLeading.ts must not mention usdTwdRate')

  const rateSrc = readFileSync('src/lib/usdTwdRate.ts', 'utf8')
  assert.ok(!rateSrc.includes("from './usLeading'"), 'usdTwdRate.ts must not import usLeading')
  assert.ok(!rateSrc.includes("from './paperExecutionScope'"), 'usdTwdRate.ts must not import paperExecutionScope')
  assert.ok(!rateSrc.includes('rate.bot.com.tw'), 'usdTwdRate.ts must not fetch Bank of Taiwan (Wei 12/09 decision)')
  assert.ok(!rateSrc.includes('bot:flcsv'), 'usdTwdRate.ts must not define bot:flcsv source (Wei 12/09 decision)')

  const otherSrc = readFileSync('src/routes/other.ts', 'utf8')
  const packetStart = otherSrc.indexOf('async function loadMarketRiskPacket')
  const packetEnd = otherSrc.indexOf("// GET /api/market/risk/history", packetStart)
  assert.ok(packetStart >= 0 && packetEnd > packetStart)
  const packetSection = otherSrc.slice(packetStart, packetEnd)
  assert.ok(packetSection.includes('readUsdTwdRate'), 'loadMarketRiskPacket must call readUsdTwdRate')
  assert.ok(packetSection.includes('resolveUsdTwd'), 'loadMarketRiskPacket must call resolveUsdTwd')
  assert.ok(otherSrc.includes('Yahoo TWD=X'), 'other.ts must surface Yahoo TWD=X source label and date in detail')
})
