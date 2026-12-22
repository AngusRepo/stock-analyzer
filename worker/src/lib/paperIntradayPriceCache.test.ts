import test from 'node:test'
import assertStrict from 'node:assert/strict'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  clearOpenPositionIntradayPriceCache,
  getFreshIntradayPriceMap,
  getIntradayPriceMap,
  getPostClosePriceMap,
  putIntradayPrice,
  putPostClosePrice,
  refreshOpenPositionPostClosePriceCache,
} from './paperIntradayPriceCache'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

class FakeKV {
  deleted: string[] = []
  putCalls: Array<{ key: string; value: string; ttl?: number }> = []
  getCalls: string[] = []
  store = new Map<string, string>()

  async delete(key: string): Promise<void> {
    this.deleted.push(key)
    this.store.delete(key)
  }

  async put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void> {
    this.putCalls.push({ key, value, ttl: options?.expirationTtl })
    this.store.set(key, value)
  }

  async get(key: string, type?: string): Promise<any> {
    this.getCalls.push(key)
    const raw = this.store.get(key) ?? null
    if (raw == null) return null
    return type === 'json' ? JSON.parse(raw) : raw
  }
}

class FakeStatement {
  bind(): FakeStatement {
    return this
  }

  async all(): Promise<{ results: Array<{ symbol: string }> }> {
    return {
      results: [
        { symbol: '4953' },
        { symbol: '2330' },
        { symbol: '4953' },
      ],
    }
  }
}

class FakeDB {
  prepare(sql: string): FakeStatement {
    assert(sql.includes('paper_positions'), 'cache cleanup should read open paper positions')
    return new FakeStatement()
  }
}

test('intraday and post-close price cache read/write/clear behaviors', async () => {
  const writeKv = new FakeKV()
  await putIntradayPrice(writeKv as unknown as KVNamespace, '4953', 134.5, 123)
  assert(writeKv.putCalls.length === 1, 'intraday price cache should write one key')
  assert(writeKv.putCalls[0]?.key === 'intraday:price:4953', 'intraday price cache key should be stable')
  const intradaySnapshot = JSON.parse(writeKv.putCalls[0]?.value ?? '{}')
  assert(intradaySnapshot.price === 134.5, 'intraday price cache should persist the price')
  assert(Boolean(intradaySnapshot.updated_at), 'intraday price cache must persist an as-of timestamp')
  assert(Boolean(intradaySnapshot.as_of), 'intraday price cache must persist the effective source timestamp')
  assert(writeKv.putCalls[0]?.ttl === 123, 'intraday price cache should preserve ttl')
  const freshIntraday = await getFreshIntradayPriceMap(
    writeKv as unknown as KVNamespace,
    ['4953'],
    90_000,
    Date.parse(intradaySnapshot.updated_at) + 1_000,
  )
  assert(freshIntraday.get('4953')?.price === 134.5, 'fresh timestamped intraday snapshots should be readable')
  const staleIntraday = await getFreshIntradayPriceMap(
    writeKv as unknown as KVNamespace,
    ['4953'],
    90_000,
    Date.parse(intradaySnapshot.updated_at) + 91_000,
  )
  assert(staleIntraday.size === 0, 'stale intraday snapshots must not be presented as realtime')
  const displayIntraday = await getIntradayPriceMap(
    writeKv as unknown as KVNamespace,
    ['4953'],
    10 * 60_000,
    Date.parse(intradaySnapshot.updated_at) + 91_000,
  )
  assert(displayIntraday.get('4953')?.price === 134.5, 'timestamped intraday last-known price should remain available for display with stale status')

  const delayedKv = new FakeKV()
  const receivedAt = '2026-07-15T03:20:00.000Z'
  const sourceTime = '2026-07-15T03:00:00.000Z'
  await putIntradayPrice(delayedKv as unknown as KVNamespace, '4123', 37.75, undefined, {
    quoteTime: sourceTime,
    updatedAt: receivedAt,
  })
  assert(delayedKv.putCalls[0]?.ttl === 18 * 60 * 60, 'intraday last-known storage should survive the full trading session')
  const delayedFresh = await getFreshIntradayPriceMap(
    delayedKv as unknown as KVNamespace,
    ['4123'],
    90_000,
    Date.parse(receivedAt),
  )
  assert(delayedFresh.size === 0, 'freshness must use broker source time instead of cache receipt time')
  const delayedDisplay = await getIntradayPriceMap(
    delayedKv as unknown as KVNamespace,
    ['4123'],
    18 * 60 * 60_000,
    Date.parse(receivedAt),
  )
  assert(delayedDisplay.get('4123')?.as_of === sourceTime, 'display should preserve the broker source timestamp')

  await putPostClosePrice(writeKv as unknown as KVNamespace, {
    symbol: '4953',
    price: 136,
    source: 'post_close_shioaji',
    trade_date: '2026-06-30',
    updated_at: '2026-06-30T06:00:00.000Z',
  }, 456)
  const lastPut = writeKv.putCalls[writeKv.putCalls.length - 1]
  assert(lastPut?.key === 'postclose:price:4953', 'post-close cache key should be stable')
  assert(lastPut?.ttl === 456, 'post-close cache should preserve ttl')
  const postClose = await getPostClosePriceMap(writeKv as unknown as KVNamespace, ['4953'], '2026-06-30')
  assert(postClose.get('4953')?.price === 136, 'post-close cache should read same-day price')
  const stalePostClose = await getPostClosePriceMap(writeKv as unknown as KVNamespace, ['4953'], '2026-07-01')
  assert(stalePostClose.size === 0, 'post-close cache should reject stale trade dates')

  const cleanupKv = new FakeKV()
  const result = await clearOpenPositionIntradayPriceCache({
    DB: new FakeDB(),
    KV: cleanupKv,
  } as any)
  assert(cleanupKv.deleted.length === 2, 'cache cleanup should delete unique open-position symbols')
  assert(cleanupKv.deleted.includes('intraday:price:4953'), 'cache cleanup should delete 4953 intraday key')
  assert(cleanupKv.deleted.includes('intraday:price:2330'), 'cache cleanup should delete 2330 intraday key')
  assert(result === 'intraday_price_cache_cleared=2/2', 'cache cleanup summary should be auditable')
})

function makePositionsDb(symbols: string[]) {
  return {
    prepare(sql: string) {
      assert(sql.includes('paper_positions'), 'refresh should read open paper positions')
      return {
        bind: () => ({
          all: async () => ({ results: symbols.map((symbol) => ({ symbol })) }),
        }),
      }
    },
  }
}

function makeCoreStocksDb(markets: Record<string, { market?: string | null; listing_market?: string | null }>) {
  return {
    prepare(sql: string) {
      assert(sql.includes('COALESCE(listing_market, market)'), 'core lookup must read COALESCE(listing_market, market)')
      return {
        bind: (...bound: string[]) => ({
          all: async () => ({
            results: bound
              .filter((symbol) => Object.prototype.hasOwnProperty.call(markets, symbol))
              .map((symbol) => {
                const row = markets[symbol]
                return { symbol, market: row.listing_market ?? row.market ?? null }
              }),
          }),
        }),
      }
    },
  }
}

test('refreshOpenPositionPostClosePriceCache skips proxy at 13:40/14:20/18:10/18:25 TW and falls back to Yahoo', async () => {
  const tradeDate = '2026-12-10'
  const yahooTime = Date.parse(`${tradeDate}T13:30:00+08:00`) / 1000
  for (const clock of ['13:40:00', '14:20:00', '18:10:00', '18:25:00']) {
    const kv = new FakeKV()
    const db = makePositionsDb(['2330']) as unknown as D1Database
    const coreDb = makeCoreStocksDb({ '2330': { market: 'TWSE', listing_market: 'TWSE' } }) as unknown as D1Database
    const env = {
      DB: db,
      KV: kv,
      SHIOAJI_PROXY_URL: 'https://proxy.invalid',
      PROXY_SERVICE_TOKEN: 'tok',
    } as any
    const fetchedUrls: string[] = []
    const scoped = await withPaperExecutionScope(
      {
        environment: env,
        accountId: 1,
        databases: { paper: db, core: coreDb },
        nowMs: Date.parse(`${tradeDate}T${clock}+08:00`),
        fetchFrozen: async (input) => {
          const url = String(input)
          fetchedUrls.push(url)
          if (new URL(url).hostname === 'query1.finance.yahoo.com') {
            return Response.json({ chart: { result: [{ meta: { regularMarketPrice: 980, regularMarketTime: yahooTime } }] } })
          }
          throw new Error(`unexpected proxy call at ${clock}: ${url}`)
        },
      },
      () => refreshOpenPositionPostClosePriceCache(env, { tradeDate }),
    )
    const proxyCalls = fetchedUrls.filter((u) => new URL(u).hostname === 'proxy.invalid')
    const yahooCalls = fetchedUrls.filter((u) => new URL(u).hostname === 'query1.finance.yahoo.com')
    assertStrict.equal(proxyCalls.length, 0, `proxy must not be called at ${clock}`)
    assertStrict.ok(yahooCalls.length > 0, `Yahoo must be called at ${clock}`)
    assertStrict.equal(kv.getCalls.length, 0, `guard must not read KV at ${clock}`)
    assertStrict.equal(scoped.result.prices.get('2330')?.source, 'post_close_yahoo')
    assertStrict.match(scoped.result.summary, /\bbroker_quote=skipped:closed_phase$/)
  }
})

test('refreshOpenPositionPostClosePriceCache uses proxy inside broker window (10:00) and skips on recorded holiday', async () => {
  const tradeDate = '2026-12-10'
  const yahooTime = Date.parse(`${tradeDate}T10:00:00+08:00`) / 1000
  // Inside broker window on an open trading day -> proxy is called.
  {
    const kv = new FakeKV()
    const db = makePositionsDb(['2330']) as unknown as D1Database
    const coreDb = makeCoreStocksDb({ '2330': { market: 'TWSE', listing_market: 'TWSE' } }) as unknown as D1Database
    const env = {
      DB: db,
      KV: kv,
      SHIOAJI_PROXY_URL: 'https://proxy.invalid',
      PROXY_SERVICE_TOKEN: 'tok',
    } as any
    const fetchedUrls: string[] = []
    const scoped = await withPaperExecutionScope(
      {
        environment: env,
        accountId: 1,
        databases: { paper: db, core: coreDb },
        nowMs: Date.parse(`${tradeDate}T10:00:00+08:00`),
        fetchFrozen: async (input) => {
          const url = String(input)
          fetchedUrls.push(url)
          if (url.endsWith('/snapshots')) {
            return Response.json({ data: { '2330': { last: 995, ts: `${tradeDate} 10:00:00` } } })
          }
          return new Response('', { status: 404 })
        },
      },
      () => refreshOpenPositionPostClosePriceCache(env, { tradeDate }),
    )
    assertStrict.ok(fetchedUrls.some((u) => new URL(u).hostname === 'proxy.invalid'), 'proxy must be called at 10:00')
    assertStrict.equal(scoped.result.prices.get('2330')?.source, 'post_close_shioaji')
    assertStrict.match(scoped.result.summary, /\bbroker_quote=used$/)
  }
  // 10:00 on a trading day with holiday:<date> in KV -> proxy fetch 0 times.
  {
    const kv = new FakeKV()
    kv.store.set(`holiday:${tradeDate}`, JSON.stringify({ reason: 'typhoon' }))
    const db = makePositionsDb(['2330']) as unknown as D1Database
    const coreDb = makeCoreStocksDb({ '2330': { market: 'TWSE', listing_market: 'TWSE' } }) as unknown as D1Database
    const env = {
      DB: db,
      KV: kv,
      SHIOAJI_PROXY_URL: 'https://proxy.invalid',
      PROXY_SERVICE_TOKEN: 'tok',
    } as any
    const fetchedUrls: string[] = []
    const scoped = await withPaperExecutionScope(
      {
        environment: env,
        accountId: 1,
        databases: { paper: db, core: coreDb },
        nowMs: Date.parse(`${tradeDate}T10:00:00+08:00`),
        fetchFrozen: async (input) => {
          const url = String(input)
          fetchedUrls.push(url)
          if (new URL(url).hostname === 'query1.finance.yahoo.com') {
            return Response.json({ chart: { result: [{ meta: { regularMarketPrice: 980, regularMarketTime: yahooTime } }] } })
          }
          throw new Error(`unexpected proxy call on holiday: ${url}`)
        },
      },
      () => refreshOpenPositionPostClosePriceCache(env, { tradeDate }),
    )
    assertStrict.equal(fetchedUrls.filter((u) => new URL(u).hostname === 'proxy.invalid').length, 0)
    assertStrict.match(scoped.result.summary, /\bbroker_quote=skipped:closed_day$/)
  }
})
