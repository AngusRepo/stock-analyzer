import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { Miniflare } from 'miniflare'
import {
  CNYES_LIST_URL, TPEX_MATERIAL_DATASET, TWSE_MATERIAL_URL, TW_NEWS_INSERT_SQL,
  formatTwNewsStats, officialReportDate, parseCnyesPage, parseOfficialMaterialRows, previousTwTradingDay,
  probeTwNewsSources, rocDateTimeToIso, runTwNewsBackfill, runTwNewsIngest, twNewsFailures, twNewsHealthContext,
  type SourceStats, type TwNewsHealthContext,
} from './twNewsIngest'
import { NEWS_EVIDENCE_SQL, gatherNewsEvidence } from './newsEvidence'
import { crawlAndStoreNews } from './news'
import { newsAnalystRunSummary } from './newsAnalyst'
import { NEWS_BUZZ_SQL, detectNewsBuzz } from './newsBuzz'
import { schedulerLastErrorZh, schedulerSummaryZh } from './schedulerSummaryZh'

// Fri 2026-12-04 21:30 TW (evening); Mon 2026-12-07 06:25 TW (premarket); Sun 2026-12-06 22:25 UTC = Mon 06:25.
const FRI_EVENING = Date.parse('2026-12-04T21:30:00+08:00')
const MON_MORNING = Date.parse('2026-12-07T06:25:00+08:00')
const SAT_MORNING = Date.parse('2026-12-05T06:25:00+08:00')
const SUN_MORNING = Date.parse('2026-12-06T06:25:00+08:00')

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

const twseRows = (report: string) => TWSE_ROWS.map((row) => ({ ...row, 出表日期: report }))
const tpexRows = (report: string) => TPEX_ROWS.map((row) => ({ ...row, Date: report }))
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

test('calendar: window starts on the previous trading day; freshness floors per source', async () => {
  const kv = memoryKv({ 'holiday:2026-12-03': 'closure' })
  assert.equal(await previousTwTradingDay(kv, '2026-12-07'), '2026-12-04')
  assert.equal(await previousTwTradingDay(kv, '2026-12-04'), '2026-12-02')
  const plain = memoryKv()
  // Friday evening: today's TWSE file (made ~05:24), TPEx up to two trading days behind.
  assert.deepEqual(await twNewsHealthContext(plain, FRI_EVENING),
    { tradingDay: true, twseMinReport: '2026-12-04', tpexMinReport: '2026-12-02', twseEmptyAllowed: false })
  // Before 06:00 the floor is still yesterday's file.
  assert.equal((await twNewsHealthContext(plain, Date.parse('2026-12-04T05:30:00+08:00'))).twseMinReport, '2026-12-03')
  // Saturday: TWSE still publishes (Friday's announcements), so an empty file is not verifiable.
  assert.deepEqual(await twNewsHealthContext(plain, SAT_MORNING),
    { tradingDay: false, twseMinReport: '2026-12-05', tpexMinReport: '2026-12-03', twseEmptyAllowed: false })
  // Sunday: the file covers Saturday (closed), so it may be empty.
  assert.equal((await twNewsHealthContext(plain, SUN_MORNING)).twseEmptyAllowed, true)
  // Holidays push the TPEx floor back.
  assert.equal((await twNewsHealthContext(kv, FRI_EVENING)).tpexMinReport, '2026-12-01')
})

test('official freshness: judged by the report date, not the row count', () => {
  const ctx: TwNewsHealthContext = { tradingDay: false, twseMinReport: '2026-12-05', tpexMinReport: '2026-12-03', twseEmptyAllowed: false }
  const official = (source: 'twse' | 'tpex', rawRows: number, reportDate: string | null): SourceStats =>
    ({ source, http: 200, articles: rawRows, mapped: 0, rows: 0, written: 0, rawRows, reportDate })
  assert.deepEqual(twNewsFailures([official('twse', 3, '2026-12-05'), official('tpex', 2, '2026-12-03')], ctx), [])
  // Zero mapped rows with a fresh report is fine (all announcements from companies outside `stocks`).
  assert.deepEqual(twNewsFailures([official('twse', 1, '2026-12-05')], ctx), [])
  assert.deepEqual(twNewsFailures([official('twse', 3, '2026-12-04'), official('tpex', 2, '2026-12-02')], ctx),
    ['twse:stale_report:2026-12-04<2026-12-05', 'tpex:stale_report:2026-12-02<2026-12-03'])
  assert.deepEqual(twNewsFailures([official('twse', 0, null), official('tpex', 0, null)], ctx),
    ['twse:empty_unverifiable', 'tpex:empty_unverifiable'])
  assert.deepEqual(twNewsFailures([official('twse', 0, null), official('tpex', 0, null)], { ...ctx, twseEmptyAllowed: true }),
    ['tpex:empty_unverifiable'], 'only TWSE after a closed day may be empty')
  assert.deepEqual(twNewsFailures([official('twse', 2, null)], ctx), ['twse:report_date_missing'])
  assert.deepEqual(twNewsFailures([{ source: 'tpex', http: 503, articles: 0, mapped: 0, rows: 0, written: 0, error: 'http_503' }], ctx),
    ['tpex:http_503'])
  assert.equal(officialReportDate(twseRows('1151205')), '2026-12-05')
  assert.equal(officialReportDate(tpexRows('1151203')), '2026-12-03')
  assert.equal(officialReportDate([]), null)
  // cnyes: on a trading day zero articles, zero mapped or zero rows are errors; off days anything goes.
  const cnyes = (articles: number, mapped: number, rows: number): SourceStats =>
    ({ source: 'cnyes', http: 200, articles, mapped, rows, written: 0, pages: 1 })
  const trading = { ...ctx, tradingDay: true }
  assert.deepEqual(twNewsFailures([cnyes(0, 0, 0)], trading), ['cnyes:zero_articles'])
  assert.deepEqual(twNewsFailures([cnyes(30, 0, 0)], trading), ['cnyes:zero_mapped'])
  assert.deepEqual(twNewsFailures([cnyes(30, 5, 0)], trading), ['cnyes:zero_rows'])
  assert.deepEqual(twNewsFailures([cnyes(30, 5, 6)], trading), [])
  assert.deepEqual(twNewsFailures([cnyes(0, 0, 0)], ctx), [])
})

test('ingest: every page, one row per article x mapped stock, US and unknown codes skipped, re-run writes nothing', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const { fetcher, calls } = fakeFetch({ cnyes: cnyesPages, twse: () => Response.json(twseRows('1151207')) })
    const first = await runTwNewsIngest(env, { mode: 'premarket', nowMs: MON_MORNING, fetcher })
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
    assert.match(first.summary, /^tw_news_ingest mode=premarket trading_day=true window=2026-12-03T16:00:00.000Z\.\./)
    assert.match(first.summary, /cnyes=http200 articles=4 mapped=3 rows=4 written=4 pages=2/)
    assert.match(first.summary, /twse=http200 articles=2 mapped=1 rows=1 written=1 report=2026-12-07 \| tpex=http200 articles=1 mapped=1 rows=1 written=1 report=2026-12-04$/)
    const again = await runTwNewsIngest(env, { mode: 'evening', nowMs: MON_MORNING + 3600_000,
      fetcher: fakeFetch({ cnyes: cnyesPages, twse: () => Response.json(twseRows('1151207')) }).fetcher })
    assert.deepEqual(again.stats.map((s) => s.written), [0, 0, 0])
    assert.equal(((await db.prepare('SELECT COUNT(*) AS n FROM news').first<any>())).n, 6)
  })
})

test('ingest: a failed source still lets the others write, and fails the run', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    // Friday evening: an empty TWSE file cannot be told apart from a stale one (Thursday was open).
    const { fetcher } = fakeFetch({ cnyes: cnyesPages, tpex: () => new Response('blocked', { status: 403 }), twse: () => Response.json([]) })
    const result = await runTwNewsIngest(env, { mode: 'evening', nowMs: FRI_EVENING, fetcher })
    assert.deepEqual(result.failures, ['twse:empty_unverifiable', 'tpex:http_403'])
    assert.equal(result.stats[0].written, 4)
    assert.equal(result.stats[2].http, 403)
    assert.match(result.summary, /tpex=http403 articles=0 mapped=0 rows=0 written=0 error=http_403/)
    const zh = schedulerLastErrorZh('tw-news-ingest', `Error: tw_news_ingest_failed ${result.failures.join(',')} | ${result.summary}`)
    assert.ok(zh?.startsWith('台股新聞抓取失敗（晚盤）：上市重大訊息檔案為空且無法確認是否已更新、上櫃重大訊息 HTTP 403'), zh)
    // A stale TWSE file fails even though it has rows.
    const stale = await runTwNewsIngest(env, { mode: 'evening', nowMs: FRI_EVENING,
      fetcher: fakeFetch({ cnyes: cnyesPages, twse: () => Response.json(twseRows('1151203')) }).fetcher })
    assert.deepEqual(stale.failures, ['twse:stale_report:2026-12-03<2026-12-04'])
    const staleZh = schedulerLastErrorZh('tw-news-ingest', `Error: tw_news_ingest_failed ${stale.failures.join(',')} | ${stale.summary}`)
    assert.ok(staleZh?.startsWith('台股新聞抓取失敗（晚盤）：上市重大訊息檔案過期（出表 2026-12-03，應不早於 2026-12-04）'), staleZh)
    // A trading day whose cnyes stories map to no stock is a failure.
    const unmapped = await runTwNewsIngest(env, { mode: 'evening', nowMs: FRI_EVENING, fetcher: fakeFetch({
      cnyes: () => Response.json({ items: { last_page: 1, total: 1, data: [cnyesItem(900, 'US', 1796388733, [['NVDA', 'USS']])] } }) }).fetcher })
    assert.deepEqual(unmapped.failures, ['cnyes:zero_mapped'])
    // Transport failure and a non-JSON body are failures too (never an empty success).
    const broken = fakeFetch({ cnyes: () => { throw new Error('dns') }, twse: () => new Response('<html>', { status: 200 }) })
    const failed = await runTwNewsIngest(env, { mode: 'evening', nowMs: FRI_EVENING, fetcher: broken.fetcher })
    assert.deepEqual(failed.failures.map((f) => f.split(':').slice(0, 2).join(':')), ['cnyes:transport', 'twse:non_json'])
    assert.equal(failed.stats[0].http, null)
  })
})

test('official_daily: no-op on trading days; official sources only on weekends and holidays', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const weekday = fakeFetch({})
    const skipped = await runTwNewsIngest(env, { mode: 'official_daily', nowMs: FRI_EVENING - 15 * 3600_000, fetcher: weekday.fetcher })
    assert.equal(skipped.summary, 'tw_news_ingest mode=official_daily trading_day=true skipped=covered_by_premarket')
    assert.deepEqual([skipped.failures, weekday.calls], [[], []])
    assert.equal(schedulerSummaryZh('tw-news-official-daily', skipped.summary), '交易日由盤前抓取涵蓋，每日官方重大訊息不另抓')
    // Sunday 06:25: the TWSE file of Saturday (closed) is empty and that is fine; TPEx still has Thursday's file.
    const sunday = fakeFetch({ twse: () => Response.json([]), tpex: () => Response.json(tpexRows('1151204')) })
    const sun = await runTwNewsIngest(env, { mode: 'official_daily', nowMs: SUN_MORNING, fetcher: sunday.fetcher })
    assert.deepEqual(sun.failures, [])
    assert.deepEqual(sun.stats.map((s) => s.source), ['twse', 'tpex'])
    assert.ok(!sunday.calls.some((url) => url.startsWith(CNYES_LIST_URL)), 'cnyes stays with the trading-day jobs')
    assert.match(sun.summary, /^tw_news_ingest mode=official_daily trading_day=false \| twse=http200 articles=0 mapped=0 rows=0 written=0 report=none/)
    // Saturday 06:25: Friday's announcements must be there.
    const saturday = await runTwNewsIngest(env, { mode: 'official_daily', nowMs: SAT_MORNING,
      fetcher: fakeFetch({ twse: () => Response.json([]), tpex: () => Response.json(tpexRows('1151204')) }).fetcher })
    assert.deepEqual(saturday.failures, ['twse:empty_unverifiable'])
    const ok = await runTwNewsIngest(env, { mode: 'official_daily', nowMs: SAT_MORNING,
      fetcher: fakeFetch({ twse: () => Response.json(twseRows('1151205')), tpex: () => Response.json(tpexRows('1151204')) }).fetcher })
    assert.deepEqual(ok.failures, [])
    assert.equal(schedulerSummaryZh('tw-news-official-daily', ok.summary),
      '台股新聞抓取完成（每日官方重大訊息）：上市重大訊息 2 篇（對到個股 1、新寫入 1、出表 2026-12-05）、上櫃重大訊息 1 篇（對到個股 1、新寫入 0、出表 2026-12-04）')
  })
})

test('ingest: TPEx goes through the controller proxy when configured', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv(), ML_CONTROLLER_URL: 'https://controller.test', ML_CONTROLLER_SECRET: 's' } as any
    const { fetcher, calls } = fakeFetch({ cnyes: cnyesPages })
    const result = await runTwNewsIngest(env, { mode: 'evening', nowMs: FRI_EVENING, fetcher })
    assert.deepEqual(result.failures, [])
    assert.ok(calls.includes(`https://controller.test/tpex/openapi/${TPEX_MATERIAL_DATASET}`))
  })
})

test('cnyes page cap is a failure, not a silent truncation', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const { fetcher } = fakeFetch({ cnyes: () => Response.json({ items: { last_page: 999, total: 1, data: [] } }) })
    const result = await runTwNewsIngest(env, { mode: 'evening', nowMs: FRI_EVENING, fetcher })
    assert.match(result.failures[0], /^cnyes:page_cap:999>60$/)
  })
})

test('backfill: cnyes only, `:backfill` source, bounded range', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const { fetcher, calls } = fakeFetch({ cnyes: cnyesPages })
    const now = Date.parse('2026-11-25T10:00:00+08:00')
    const result = await runTwNewsBackfill(env, { from: '2026-11-20', to: '2026-11-21', fetcher, nowMs: now })
    assert.deepEqual(result.failures, [])
    assert.ok(calls.every((url) => url.startsWith(CNYES_LIST_URL)))
    const sources = (await db.prepare('SELECT DISTINCT source FROM news').all<any>()).results.map((r: any) => r.source)
    assert.deepEqual(sources, ['鉅亨網:backfill'])
    await assert.rejects(runTwNewsBackfill(env, { from: '2026-11-01', to: '2026-11-20', fetcher, nowMs: now }), /over_14_days/)
    await assert.rejects(runTwNewsBackfill(env, { from: '2026-11-21', to: '2026-11-01', fetcher, nowMs: now }), /range_invalid/)
    // `to` may not reach today (TW): today's rows belong to the scheduled ingest, not `:backfill`.
    await assert.rejects(runTwNewsBackfill(env, { from: '2026-11-20', to: '2026-11-25', fetcher, nowMs: now }), /range_includes_today/)
    // 16:30 UTC on 11-24 is already 11-25 in Taiwan.
    await assert.rejects(runTwNewsBackfill(env, { from: '2026-11-25', to: '2026-11-25', fetcher,
      nowMs: Date.parse('2026-11-24T16:30:00Z') }), /range_includes_today/, 'TW date, not UTC')
  })
})

test('probe: HTTP status and counts per source, never touches D1', async () => {
  const { fetcher } = fakeFetch({ cnyes: cnyesPages, tpex: (url) => url.startsWith('https://controller.test')
    ? Response.json(TPEX_ROWS) : new Response('forbidden', { status: 403 }) })
  const out = await probeTwNewsSources({ ML_CONTROLLER_URL: 'https://controller.test', ML_CONTROLLER_SECRET: 's' }, fetcher, FRI_EVENING)
  assert.deepEqual(out.sources.map((s) => [s.source, s.http, s.articles, s.with_codes, s.report_date, s.error ?? null]), [
    ['cnyes', 200, 3, 2, undefined, null], // the NVDA story carries no TW code
    ['twse', 200, 2, 2, '2026-12-04', null],
    ['tpex_direct', 403, 0, 0, undefined, 'http_403'],
    ['tpex_controller_proxy', 200, 1, 1, '2026-12-04', null],
  ])
  const unset = await probeTwNewsSources({}, fetcher, FRI_EVENING)
  assert.equal(unset.sources[3].error, 'controller_url_unset')
})

test('zh summary for a successful run', () => {
  const stats = [{ source: 'cnyes' as const, http: 200, articles: 110, mapped: 90, rows: 120, written: 40, pages: 4 }]
  assert.equal(schedulerSummaryZh('tw-news-ingest-premarket', `tw_news_ingest mode=premarket trading_day=true window=a..b | ${formatTwNewsStats(stats)}`),
    '台股新聞抓取完成（盤前）：鉅亨 110 篇（對到個股 90、新寫入 40）')
  assert.equal(schedulerSummaryZh('tw-news-ingest', `tw_news_ingest mode=evening trading_day=true window=a..b | ${formatTwNewsStats(stats)}`),
    '台股新聞抓取完成（晚盤）：鉅亨 110 篇（對到個股 90、新寫入 40）')
})

test('newsBuzz: cnyes rows are left to anueBuzz; one article on several stocks is one mention', async () => {
  await withDb(async (db) => {
    const add = (stock: number, title: string, url: string, source: string, sentiment = 'positive') => db.prepare(
      `INSERT INTO news (stock_id, title, url, source, sentiment, published_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`)
      .bind(stock, title, url, source, sentiment, '2026-12-04T02:00:00.000Z', '2026-12-04 02:05:00').run()
    await add(1, 'AI 伺服器出貨', 'https://news.cnyes.com/news/id/1', '鉅亨網')
    await add(2, 'AI 伺服器出貨', 'https://news.cnyes.com/news/id/1', '鉅亨網')
    await add(3, 'AI 擴產回補', 'https://news.cnyes.com/news/id/2', '鉅亨網:backfill')
    for (const stock of [1, 2, 3]) await add(stock, 'AI 供應鏈合作', 'https://example.test/a', 'Yahoo')
    await add(4, 'AI 訂單', 'urn:stockvision:twse-t187ap04:2317:x', 'TWSE重大訊息', 'negative')
    const result = await detectNewsBuzz(db, { AI: ['AI'] }, { signalDate: '2026-12-04', observedAt: '2026-12-04T13:00:00Z' })
    assert.deepEqual(result.map((r) => [r.concept, r.mentionCount, r.sentimentAvg]), [['AI', 2, 0]])
    assert.deepEqual(result[0].topPosts.sort(), ['AI 供應鏈合作', 'AI 訂單'])
  })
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

test('news-analyst: a failed US macro feed is a run-summary warning, stored TW news still used', async () => {
  await withDb(async (db) => {
    await db.prepare(`INSERT INTO news (stock_id, title, url, source, sentiment, published_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`)
      .bind(3, '台積電營收創高', 'https://news.cnyes.com/news/id/1', '鉅亨網', 'positive',
        new Date(Date.now() - 3600_000).toISOString(), new Date(Date.now() - 3500_000).toISOString().replace('T', ' ').slice(0, 19)).run()
    const realFetch = globalThis.fetch
    const urls: string[] = []
    globalThis.fetch = (async (input: RequestInfo | URL) => { urls.push(String(input)); return new Response('busy', { status: 503 }) }) as typeof fetch
    const error = console.error
    console.error = () => {}
    try {
      const out = await gatherNewsEvidence({ DB: db } as any)
      assert.deepEqual(out.warnings, ['us_macro_feed_failed:yahoo_rss_http_503:TSM,^GSPC'])
      assert.deepEqual(out.evidence.map((e) => e.source), ['鉅亨網'])
      assert.deepEqual(urls, ['https://finance.yahoo.com/rss/headline?s=TSM%2C%5EGSPC'])
    } finally { globalThis.fetch = realFetch; console.error = error }
    const summary = newsAnalystRunSummary({ bias: 'bullish', confidence: 0.6, key_factors: ['a'],
      macro_evidence: { evidence_warnings: ['us_macro_feed_failed:yahoo_rss_http_503:TSM,^GSPC'] } } as any)
    assert.equal(summary, 'bias=bullish conf=0.60 factors=1 warnings=us_macro_feed_failed:yahoo_rss_http_503:TSM,^GSPC')
    assert.equal(schedulerSummaryZh('news-analyst', summary),
      '新聞分析：市場情緒偏多（信心 0.60），1 個關鍵因素；警告：美股總經新聞來源抓取失敗，只用已存的台股新聞')
    assert.equal(newsAnalystRunSummary({ bias: 'neutral', confidence: 0.5, key_factors: [] } as any), 'bias=neutral conf=0.50 factors=0')
  })
})

test('per-stock news: US keeps the Yahoo API + RSS path; TW is left to the market-wide ingest', async () => {
  await withDb(async (db) => {
    const realFetch = globalThis.fetch
    const urls: string[] = []
    const now = Math.floor(Date.now() / 1000)
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      const url = String(input)
      urls.push(url)
      if (url.startsWith('https://query2.finance.yahoo.com/')) {
        return Response.json({ news: [{ title: 'Nvidia beats', link: 'https://finance.yahoo.com/n/1', providerPublishTime: now, publisher: 'Reuters' }] })
      }
      return new Response(`<rss><item><title>Nvidia rally</title><link>https://finance.yahoo.com/n/2</link>
        <pubDate>${new Date().toUTCString()}</pubDate></item></rss>`)
    }) as typeof fetch
    try {
      assert.deepEqual(await crawlAndStoreNews(db, { id: 3, symbol: '2330', market: 'TWSE' }), { count: 0, skipped: 'tw_news_market_wide_ingest' })
      assert.deepEqual(urls, [], 'TW stocks never fetch per stock')
      const us = await crawlAndStoreNews(db, { id: 6, symbol: 'NVDA', market: 'US' })
      assert.equal(us.count, 2)
      assert.deepEqual(urls.map((url) => new URL(url).host).sort(), ['finance.yahoo.com', 'query2.finance.yahoo.com'])
    } finally { globalThis.fetch = realFetch }
    const rows = (await db.prepare('SELECT stock_id, source FROM news ORDER BY url').all<any>()).results
    assert.deepEqual(rows.map((r: any) => [r.stock_id, r.source]), [[6, 'Reuters'], [6, 'Yahoo Finance RSS']])
  })
})
