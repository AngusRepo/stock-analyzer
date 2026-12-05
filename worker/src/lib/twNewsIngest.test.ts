import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { Miniflare } from 'miniflare'
import {
  CNYES_LIST_URL, TPEX_MATERIAL_DATASET, TWSE_MATERIAL_URL, TW_NEWS_INSERT_SQL,
  formatTwNewsStats, parseCnyesPage, parseOfficialMaterialRows, previousTwTradingDay, probeTwNewsSources,
  resolveTwNewsIngestBusinessDate, rocDateTimeToIso, runTwNewsBackfill, runTwNewsIngest, twNewsFailures,
} from './twNewsIngest'
import { NEWS_EVIDENCE_SQL } from './newsEvidence'
import { NEWS_BUZZ_SQL } from './newsBuzz'
import { schedulerLastErrorZh, schedulerSummaryZh } from './schedulerSummaryZh'

// Fri 2026-12-04 21:30 TW (evening slot); Mon 2026-12-07 06:25 TW (premarket slot).
const FRI_EVENING = Date.parse('2026-12-04T21:30:00+08:00')
const MON_MORNING = Date.parse('2026-12-07T06:25:00+08:00')

function memoryKv(seed: Record<string, string> = {}) {
  const data = new Map(Object.entries(seed))
  return { get: async (key: string) => data.get(key) ?? null } as unknown as KVNamespace
}

function cnyesItem(id: number, title: string, publishAt: number, codes: Array<[string, string]>, stock: string[] = []) {
  return {
    newsId: id, title, summary: 'AI&#10;營收成長 &amp; 訂單', publishAt,
    market: codes.map(([code, prefix]) => ({ code, name: code, symbol: `${prefix}:${code}:STOCK` })), stock,
  }
}

const TWSE_ROWS = [
  { 出表日期: '1151204', 發言日期: '1151203', 發言時間: '90620', 公司代號: '2330', 公司名稱: '台積電', '主旨 ': '公告本公司董事會決議配息',
    符合條款: '第14款', 事實發生日: '1151203', 說明: '1.財務報表\r\n2.其他' },
  { 出表日期: '1151204', 發言日期: '1151203', 發言時間: '160000', 公司代號: '9999', 公司名稱: '未上市', '主旨 ': '不在 stocks 的公司',
    符合條款: '第51款', 事實發生日: '1151203', 說明: '說明' },
]
const TPEX_ROWS = [
  { Date: '1151204', 發言日期: '1151203', 發言時間: '70004', SecuritiesCompanyCode: '6488', CompanyName: '環球晶', 主旨: '公告更名',
    符合條款: '第53款', 事實發生日: '1151103', 說明: '說明' },
]

type Route = (url: string) => Response | Promise<Response>
function fakeFetch(routes: { cnyes?: Route; twse?: Route; tpex?: Route }) {
  const calls: string[] = []
  const fetcher = async (input: RequestInfo | URL) => {
    const url = String(input)
    calls.push(url)
    if (url.startsWith(CNYES_LIST_URL)) return (routes.cnyes ?? (() => Response.json({ items: { data: [], last_page: 1, total: 0 } })))(url)
    if (url === TWSE_MATERIAL_URL) return (routes.twse ?? (() => Response.json(TWSE_ROWS)))(url)
    if (url.endsWith(`/${TPEX_MATERIAL_DATASET}`)) return (routes.tpex ?? (() => Response.json(TPEX_ROWS)))(url)
    throw new Error(`unexpected fetch ${url}`)
  }
  return { fetcher, calls }
}

const cnyesPages: Route = (url) => {
  const page = Number(new URL(url).searchParams.get('page'))
  const at = Math.floor(Date.parse('2026-12-04T10:00:00+08:00') / 1000)
  const data = page === 1
    ? [cnyesItem(101, '神盾擬收購創星', at, [['6462', 'TWS'], ['8054', 'TWS'], ['7898', 'TWG']]),
      cnyesItem(102, '台積電營收創高', at - 60, [], ['2330']),
      cnyesItem(103, '美股 NVDA', at - 120, [['NVDA', 'USS']])]
    : [cnyesItem(104, '鴻海擴產', at - 600, [['2317', 'TWS']]),
      cnyesItem(101, '神盾擬收購創星（重複頁）', at, [['6462', 'TWS']])]
  return Response.json({ items: { total: 5, per_page: 30, current_page: page, last_page: 2, data } })
}

async function withDb<T>(run: (db: D1Database) => Promise<T>): Promise<T> {
  const mf = new Miniflare({ modules: true, script: 'export default { fetch() { return new Response("local") } }', d1Databases: ['DB'] })
  try {
    const db = await mf.getD1Database('DB')
    const market = readFileSync('domain-schemas/market.sql', 'utf8')
    const news = market.slice(market.indexOf('CREATE TABLE IF NOT EXISTS news ('), market.indexOf('CREATE TABLE IF NOT EXISTS factor_scores'))
    await db.exec(news.replace(/\s*\n\s*/g, ' '))
    await db.prepare(`CREATE TABLE stocks (id INTEGER PRIMARY KEY, symbol TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
      market TEXT NOT NULL DEFAULT 'TWSE', listing_market TEXT, sector TEXT)`).run()
    for (const [id, symbol, market] of [[1, '6462', 'TWSE'], [2, '8054', 'OTC'], [3, '2330', 'TWSE'], [4, '2317', 'TWSE'], [5, '6488', 'OTC'], [6, 'NVDA', 'US']] as const) {
      await db.prepare('INSERT INTO stocks (id, symbol, name, market) VALUES (?, ?, ?, ?)').bind(id, symbol, symbol, market).run()
    }
    return await run(db)
  } finally {
    await mf.dispose()
  }
}

test('cnyes page: TW codes from market[] and stock[], entities decoded, stable article URL', () => {
  const page = parseCnyesPage({ items: { last_page: 4, total: 110, data: [
    cnyesItem(6680686, '神盾 &amp; 創星', 1796388733, [['6462', 'TWS'], ['7898', 'TWG'], ['AAPL', 'USS']], ['8054']),
    { newsId: 'x', title: 'bad id', publishAt: 1 },
  ] } })
  assert.equal(page.lastPage, 4)
  assert.equal(page.articles.length, 1)
  const [a] = page.articles
  assert.deepEqual([a.title, a.url, a.publishedAt, a.codes], ['神盾 & 創星', 'https://news.cnyes.com/news/id/6680686',
    new Date(1796388733 * 1000).toISOString(), ['6462', '7898', '8054']])
  assert.equal(a.summary, 'AI 營收成長 & 訂單')
  assert.throws(() => parseCnyesPage({ items: {} }), /schema/)
})

test('official rows: ROC date/time in Taiwan time, TWSE trailing-space key, URN dedupe key, subject-only sentiment', async () => {
  assert.equal(rocDateTimeToIso('1151203', '70004'), '2026-12-02T23:00:04.000Z')
  assert.equal(rocDateTimeToIso('1151203', '160000'), '2026-12-03T08:00:00.000Z')
  assert.equal(rocDateTimeToIso('1151303', '160000'), null)
  assert.equal(rocDateTimeToIso('', '1'), null)
  const twse = await parseOfficialMaterialRows(TWSE_ROWS, 'twse')
  assert.deepEqual(twse.map((a) => [a.source, a.codes, a.title, a.publishedAt]), [
    ['TWSE重大訊息', ['2330'], '公告本公司董事會決議配息', '2026-12-03T01:06:20.000Z'],
    ['TWSE重大訊息', ['9999'], '不在 stocks 的公司', '2026-12-03T08:00:00.000Z'],
  ])
  assert.match(twse[0].url, /^urn:stockvision:twse-t187ap04:2330:1151203:090620:[0-9a-f]{16}$/)
  assert.equal(twse[0].sentimentText, '公告本公司董事會決議配息', '說明 boilerplate (財務報表) must not drive sentiment')
  const again = await parseOfficialMaterialRows(TWSE_ROWS, 'twse')
  assert.equal(again[0].url, twse[0].url, 'the same announcement keeps the same key across runs')
  const tpex = await parseOfficialMaterialRows(TPEX_ROWS, 'tpex')
  assert.deepEqual(tpex.map((a) => [a.source, a.codes, a.publishedAt]), [['TPEx重大訊息', ['6488'], '2026-12-02T23:00:04.000Z']])
  await assert.rejects(parseOfficialMaterialRows({}, 'tpex'), /schema:not_array/)
})

test('calendar: window starts on the previous trading day; premarket logs on that business date', async () => {
  const kv = memoryKv({ 'holiday:2026-12-03': 'closure' })
  assert.equal(await previousTwTradingDay(kv, '2026-12-07'), '2026-12-04')
  assert.equal(await previousTwTradingDay(kv, '2026-12-04'), '2026-12-02')
  const env = { KV: kv }
  assert.equal(await resolveTwNewsIngestBusinessDate(env, 'tw-news-ingest', undefined, 'premarket', MON_MORNING), '2026-12-04')
  assert.equal(await resolveTwNewsIngestBusinessDate(env, 'tw-news-ingest', undefined, 'evening', FRI_EVENING), undefined)
  assert.equal(await resolveTwNewsIngestBusinessDate(env, 'tw-news-ingest', '2026-12-01', 'premarket', MON_MORNING), '2026-12-01')
  assert.equal(await resolveTwNewsIngestBusinessDate(env, 'news-analyst', undefined, 'premarket', MON_MORNING), undefined)
})

test('ingest: every page, one row per article x mapped stock, US and unknown codes skipped, re-run writes nothing', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const { fetcher, calls } = fakeFetch({ cnyes: cnyesPages })
    const first = await runTwNewsIngest(env, { slot: 'premarket', nowMs: MON_MORNING, fetcher })
    // Monday 06:25: the window opens Friday 00:00 TW so the weekend is covered.
    const cnyesCalls = calls.filter((url) => url.startsWith(CNYES_LIST_URL)).map((url) => new URL(url).searchParams)
    assert.deepEqual(cnyesCalls.map((p) => [p.get('page'), p.get('limit')]), [['1', '30'], ['2', '30']])
    assert.equal(Number(cnyesCalls[0].get('startAt')), Date.parse('2026-12-04T00:00:00+08:00') / 1000)
    assert.equal(Number(cnyesCalls[0].get('endAt')), Math.floor(MON_MORNING / 1000))
    assert.deepEqual(first.failures, [])
    assert.deepEqual(first.stats.map((s) => [s.source, s.http, s.articles, s.mapped, s.rows, s.written]), [
      ['cnyes', 200, 4, 3, 4, 4], // 101 -> 6462+8054 (7898 not in stocks), 102 -> 2330, 103 US-only unmapped, 104 -> 2317
      ['twse', 200, 2, 1, 1, 1],
      ['tpex', 200, 1, 1, 1, 1],
    ])
    const rows = (await db.prepare('SELECT stock_id, source, url, sentiment, published_at, created_at FROM news ORDER BY stock_id, url').all<any>()).results
    assert.deepEqual(rows.map((r: any) => [r.stock_id, r.source]), [
      [1, '鉅亨網'], [2, '鉅亨網'], [3, '鉅亨網'], [3, 'TWSE重大訊息'], [4, '鉅亨網'], [5, 'TPEx重大訊息'],
    ])
    assert.equal(rows.filter((r: any) => r.url === 'https://news.cnyes.com/news/id/101').length, 2, 'one article, two stocks')
    assert.ok(rows.every((r: any) => /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(r.created_at)), 'created_at is the first ingest time')
    assert.match(first.summary, /^tw_news_ingest slot=premarket trading_day=true window=2026-12-03T16:00:00.000Z\.\./)
    assert.match(first.summary, /cnyes=http200 articles=4 mapped=3 rows=4 written=4 pages=2/)
    const again = await runTwNewsIngest(env, { slot: 'evening', nowMs: MON_MORNING + 3600_000, fetcher: fakeFetch({ cnyes: cnyesPages }).fetcher })
    assert.deepEqual(again.stats.map((s) => s.written), [0, 0, 0])
    assert.equal(((await db.prepare('SELECT COUNT(*) AS n FROM news').first<any>())).n, 6)
  })
})

test('ingest: a failed source still lets the others write, and fails the run; zero articles fail only on a trading day', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const { fetcher } = fakeFetch({ cnyes: cnyesPages, tpex: () => new Response('blocked', { status: 403 }), twse: () => Response.json([]) })
    const result = await runTwNewsIngest(env, { slot: 'evening', nowMs: FRI_EVENING, fetcher })
    assert.deepEqual(result.failures, ['twse:zero_articles', 'tpex:http_403'])
    assert.equal(result.stats[0].written, 4)
    assert.equal(result.stats[2].http, 403)
    assert.match(result.summary, /tpex=http403 articles=0 mapped=0 rows=0 written=0 error=http_403/)
    const zh = schedulerLastErrorZh('tw-news-ingest', `Error: tw_news_ingest_failed ${result.failures.join(',')} | ${result.summary}`)
    assert.ok(zh?.startsWith('台股新聞抓取失敗（晚盤）：上市重大訊息交易日 0 篇、上櫃重大訊息 HTTP 403'), zh)
    // Transport failure and a non-JSON body are failures too (never an empty success).
    const broken = fakeFetch({ cnyes: () => { throw new Error('dns') }, twse: () => new Response('<html>', { status: 200 }) })
    const failed = await runTwNewsIngest(env, { slot: 'evening', nowMs: FRI_EVENING, fetcher: broken.fetcher })
    assert.deepEqual(failed.failures.map((f) => f.split(':').slice(0, 2).join(':')), ['cnyes:transport', 'twse:non_json'])
    assert.equal(failed.stats[0].http, null)
  })
  // Saturday (forced run): zero articles is not an error; a 5xx still is.
  assert.deepEqual(twNewsFailures([{ source: 'twse', http: 200, articles: 0, mapped: 0, rows: 0, written: 0 }], false), [])
  assert.deepEqual(twNewsFailures([{ source: 'cnyes', http: 503, articles: 0, mapped: 0, rows: 0, written: 0, error: 'http_503' }], false), ['cnyes:http_503'])
})

test('ingest: TPEx goes through the controller proxy when configured', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv(), ML_CONTROLLER_URL: 'https://controller.test', ML_CONTROLLER_SECRET: 's' } as any
    const { fetcher, calls } = fakeFetch({ cnyes: cnyesPages })
    const result = await runTwNewsIngest(env, { slot: 'evening', nowMs: FRI_EVENING, fetcher })
    assert.deepEqual(result.failures, [])
    assert.ok(calls.includes(`https://controller.test/tpex/openapi/${TPEX_MATERIAL_DATASET}`))
  })
})

test('cnyes page cap is a failure, not a silent truncation', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const { fetcher } = fakeFetch({ cnyes: () => Response.json({ items: { last_page: 999, total: 1, data: [] } }) })
    const result = await runTwNewsIngest(env, { slot: 'evening', nowMs: FRI_EVENING, fetcher })
    assert.match(result.failures[0], /^cnyes:page_cap:999>60$/)
  })
})

test('backfill: cnyes only, `:backfill` source, bounded range', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const { fetcher, calls } = fakeFetch({ cnyes: cnyesPages })
    const result = await runTwNewsBackfill(env, { from: '2026-11-20', to: '2026-11-21', fetcher })
    assert.deepEqual(result.failures, [])
    assert.ok(calls.every((url) => url.startsWith(CNYES_LIST_URL)))
    const sources = (await db.prepare('SELECT DISTINCT source FROM news').all<any>()).results.map((r: any) => r.source)
    assert.deepEqual(sources, ['鉅亨網:backfill'])
    await assert.rejects(runTwNewsBackfill(env, { from: '2026-11-01', to: '2026-11-30', fetcher }), /over_14_days/)
    await assert.rejects(runTwNewsBackfill(env, { from: '2026-11-30', to: '2026-11-01', fetcher }), /range_invalid/)
  })
})

test('probe: HTTP status and counts per source, never touches D1', async () => {
  const { fetcher } = fakeFetch({ cnyes: cnyesPages, tpex: (url) => url.startsWith('https://controller.test')
    ? Response.json(TPEX_ROWS) : new Response('forbidden', { status: 403 }) })
  const out = await probeTwNewsSources({ ML_CONTROLLER_URL: 'https://controller.test', ML_CONTROLLER_SECRET: 's' }, fetcher, FRI_EVENING)
  assert.deepEqual(out.sources.map((s) => [s.source, s.http, s.articles, s.with_codes, s.error ?? null]), [
    ['cnyes', 200, 3, 2, null], // the NVDA story carries no TW code
    ['twse', 200, 2, 2, null],
    ['tpex_direct', 403, 0, 0, 'http_403'],
    ['tpex_controller_proxy', 200, 1, 1, null],
  ])
  const unset = await probeTwNewsSources({}, fetcher, FRI_EVENING)
  assert.equal(unset.sources[3].error, 'controller_url_unset')
})

test('zh summary for a successful run', () => {
  const stats = [{ source: 'cnyes' as const, http: 200, articles: 110, mapped: 90, rows: 120, written: 40, pages: 4 }]
  assert.equal(schedulerSummaryZh('tw-news-ingest', `tw_news_ingest slot=premarket trading_day=true window=a..b | ${formatTwNewsStats(stats)}`),
    '台股新聞抓取完成（盤前）：鉅亨 110 篇（對到個股 90、新寫入 40）')
})

test('EXPLAIN QUERY PLAN: news reads and the ingest lookups seek indexes (node:sqlite, production schema)', () => {
  const migrated = (domain: string) => {
    const db = new DatabaseSync(':memory:')
    for (const file of readdirSync(`domain-migrations/${domain}`).filter((f) => f.endsWith('.sql')).sort()) {
      db.exec(readFileSync(`domain-migrations/${domain}/${file}`, 'utf8'))
    }
    return db
  }
  const sql = migrated('market')
  // Core: the schema plus the stocks listing columns (its migration chain is not replayable from empty).
  const core = new DatabaseSync(':memory:')
  core.exec(readFileSync('domain-schemas/core.sql', 'utf8'))
  core.exec(readFileSync('domain-migrations/core/0007_stock_listing_source.sql', 'utf8'))
  const planOn = (db: DatabaseSync, query: string, binds: unknown[]) =>
    (db.prepare(`EXPLAIN QUERY PLAN ${query}`).all(...(binds as any[])) as Array<{ detail: string }>).map((row) => row.detail)
  const plan = (query: string, binds: unknown[]) => planOn(sql, query, binds)
  const at = '2026-12-07T22:45:00.000Z'
  for (const [name, query, n] of [['newsEvidence', NEWS_EVIDENCE_SQL, 4], ['newsBuzz', NEWS_BUZZ_SQL, 4]] as const) {
    const details = plan(query, Array(n).fill(at))
    assert.ok(details.some((d) => d.startsWith('SEARCH news USING INDEX idx_news_published_id')), `${name}: ${details}`)
    assert.ok(!details.some((d) => d.startsWith('SCAN news') || d.includes('TEMP B-TREE')), `${name}: ${details}`)
  }
  // stockIdentityMarketBridge.loadCoreStockIdentitiesBySymbols (code -> stock id).
  const lookup = planOn(core, 'SELECT id, symbol, name, market, listing_market, sector FROM stocks WHERE symbol IN (?,?,?)', ['2330', '6462', '8054'])
  assert.ok(lookup.every((d) => d.startsWith('SEARCH stocks USING')), String(lookup))
  // INSERT OR IGNORE dedupes on UNIQUE(stock_id, url): the second insert changes nothing.
  const insert = sql.prepare(TW_NEWS_INSERT_SQL)
  const row = [3, 't', 'https://news.cnyes.com/news/id/1', '鉅亨網', 'neutral', '2026-12-04T02:00:00.000Z', null]
  assert.equal(Number(insert.run(...(row as any[])).changes), 1)
  assert.equal(Number(insert.run(...(row as any[])).changes), 0)
  const probe = plan('SELECT 1 FROM news WHERE stock_id = ? AND url = ?', [3, 'x'])
  assert.ok(probe.some((d) => d.startsWith('SEARCH news USING') && d.includes('stock_id=? AND url=?')), String(probe))
})
