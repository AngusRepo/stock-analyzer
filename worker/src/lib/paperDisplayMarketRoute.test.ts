// GET /paper/display-quotes 把 proxy 的 market（加權／櫃買／台指期）帶回；舊版 proxy 沒有 market 時三格 null，個股 prices 不變。
import assert from 'node:assert/strict'
import test, { mock } from 'node:test'

const INTRADAY = Date.parse('2026-12-02T10:00:00+08:00') // Wed 10:00 Taipei

async function callDisplayQuotes(proxyPayload: unknown, opts: { cached?: unknown; proxyStatus?: number } = {}) {
  const { paper } = await import('../routes/paper')
  const fetchCalls: string[] = []
  const puts: unknown[] = []
  const originalFetch = globalThis.fetch
  const originalCaches = (globalThis as any).caches
  globalThis.fetch = (async (url: string) => {
    fetchCalls.push(String(url))
    return new Response(JSON.stringify(proxyPayload), { status: opts.proxyStatus ?? 200, headers: { 'Content-Type': 'application/json' } })
  }) as typeof fetch
  ;(globalThis as any).caches = {
    open: async () => ({
      match: async () => opts.cached === undefined ? undefined : new Response(JSON.stringify(opts.cached)),
      put: async (_key: Request, response: Response) => { puts.push(await response.json()) },
    }),
  }
  mock.timers.enable({ apis: ['Date'], now: INTRADAY })
  const waits: Promise<unknown>[] = []
  try {
    const env: any = {
      STOCKVISION_AUTH_TOKEN: 'fixture-only',
      SHIOAJI_PROXY_URL: 'https://proxy.example.test',
      PROXY_SERVICE_TOKEN: 'proxy-fixture',
      KV: { get: async () => null },
    }
    const ctx: any = { waitUntil: (p: Promise<unknown>) => { waits.push(p) }, passThroughOnException: () => {} }
    const res = await paper.request('/display-quotes?symbols=0050,2330', { headers: { Authorization: 'Bearer fixture-only' } }, env, ctx)
    await Promise.all(waits)
    return { status: res.status, body: await res.json() as any, fetchCalls, puts }
  } finally {
    mock.timers.reset()
    globalThis.fetch = originalFetch
    ;(globalThis as any).caches = originalCaches
  }
}

const iso = (ms: number) => new Date(ms).toISOString()

test('display-quotes forwards market tickers in the same proxy call and cache entry', async () => {
  const out = await callDisplayQuotes({
    data: { '2330': { price: 1000, price_chg: 5, change_rate: 0.5, timestamp: iso(INTRADAY - 2000), source_time: iso(INTRADAY - 2000) } },
    market: {
      taiex: { code: 'IX0001', price: 23456.78, price_chg: 123.45, change_rate: 0.53, source_time: iso(INTRADAY - 3000) },
      otc: null,
      txf: { code: 'TXFL6', price: 23450, price_chg: -30, change_rate: -0.13, source_time: iso(INTRADAY - 120_000) },
    },
  })
  assert.equal(out.status, 200)
  assert.equal(out.fetchCalls.length, 1, 'market rides the existing proxy call; no extra request')
  assert.equal(out.body.prices['2330'].price, 1000)
  assert.equal(out.body.prices['2330'].reference_price, 995)
  assert.deepEqual(out.body.market.taiex, { price: 23456.78, change: 123.45, change_pct: 0.53, as_of: iso(INTRADAY - 3000), code: 'IX0001' })
  assert.equal(out.body.market.otc, null)
  assert.equal(out.body.market.txf.change, -30)
  assert.deepEqual((out.puts[0] as any).market, out.body.market, 'market is cached with prices (same 10s TTL)')
})

test('old proxy without market keeps prices and returns null tickers', async () => {
  const out = await callDisplayQuotes({
    data: { '2330': { price: 1000, price_chg: 5, source_time: iso(INTRADAY - 2000) } },
  })
  assert.equal(out.status, 200)
  assert.equal(out.body.prices['2330'].price, 1000)
  assert.deepEqual(out.body.market, { taiex: null, otc: null, txf: null })
})

test('proxy failure returns market null with the existing 503 shape', async () => {
  const out = await callDisplayQuotes({}, { proxyStatus: 503 })
  assert.equal(out.status, 503)
  assert.deepEqual(out.body, { prices: {}, market: null, status: 'unavailable' })
})
