import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { createLocalBindings } from './sqliteTestHarness.testSupport'
import {
  TPEX_MATERIAL_DATASET, TWSE_MATERIAL_URL, TW_NEWS_INSERT_SQL,
  TW_NEWS_OGDL_ATTRIBUTION, TW_NEWS_OGDL_LICENSE_URL, TW_NEWS_SOURCE,
  formatTwNewsStats, officialReportDate, parseOfficialMaterialRows, previousTwTradingDay,
  probeTwNewsSources, rocDateTimeToIso, runTwNewsIngest, twNewsFailures, twNewsHealthContext,
  type SourceStats, type TwNewsHealthContext,
} from './twNewsIngest'
import { NEWS_EVIDENCE_SQL, gatherNewsEvidence } from './newsEvidence'
import { crawlAndStoreNews } from './news'
import { newsAnalystRunSummary } from './newsAnalyst'
import { NEWS_BUZZ_SQL, detectNewsBuzz } from './newsBuzz'
import { schedulerLastErrorZh, schedulerSummaryZh } from './schedulerSummaryZh'

// Fri 2026-12-04 21:30 TW (evening); Mon 2026-12-07 06:25 TW (premarket); Sat/Sun 06:25 TW.
const FRI_EVENING = Date.parse('2026-12-04T21:30:00+08:00')
const MON_MORNING = Date.parse('2026-12-07T06:25:00+08:00')
const SAT_MORNING = Date.parse('2026-12-05T06:25:00+08:00')
const SUN_MORNING = Date.parse('2026-12-06T06:25:00+08:00')

function memoryKv(seed: Record<string, string> = {}) {
  const data = new Map(Object.entries(seed))
  return { get: async (key: string) => data.get(key) ?? null } as unknown as KVNamespace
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
const twseRows = (report: string) => TWSE_ROWS.map((row) => ({ ...row, 出表日期: report }))
const tpexRows = (report: string) => TPEX_ROWS.map((row) => ({ ...row, Date: report }))

type Route = (url: string) => Response | Promise<Response>
function fakeFetch(routes: { twse?: Route; tpex?: Route }) {
  const calls: string[] = []
  const fetcher = async (input: RequestInfo | URL) => {
    const url = String(input)
    calls.push(url)
    if (url === TWSE_MATERIAL_URL) return (routes.twse ?? (() => Response.json(TWSE_ROWS)))(url)
    if (url.endsWith(`/${TPEX_MATERIAL_DATASET}`)) return (routes.tpex ?? (() => Response.json(TPEX_ROWS)))(url)
    throw new Error(`unexpected fetch ${url}`)
  }
  return { fetcher, calls }
}

async function withDb<T>(run: (db: D1Database) => Promise<T>): Promise<T> {
  const mf = createLocalBindings({ d1Databases: ['DB'] })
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

test('official rows: ROC date/time in Taiwan time, TWSE trailing-space key, URN dedupe key, OGDL attribution, subject-only sentiment', async () => {
  assert.equal(rocDateTimeToIso('1151203', '70004'), '2026-12-02T23:00:04.000Z')
  assert.equal(rocDateTimeToIso('1151203', '160000'), '2026-12-03T08:00:00.000Z')
  assert.equal(rocDateTimeToIso('1151303', '160000'), null)
  assert.equal(rocDateTimeToIso('', '1'), null)

  // OGDL v1 attribution matches board#617 D8 (agency, dataset + data.gov.tw ID, license URL).
  for (const [venue, id, dataset] of [
    ['twse', 'data.gov.tw 18415', '上市公司每日重大訊息'],
    ['tpex', 'data.gov.tw 18418', '上櫃公司每日重大訊息'],
  ] as const) {
    assert.ok(TW_NEWS_SOURCE[venue].includes('金融監督管理委員會證券期貨局'))
    assert.ok(TW_NEWS_SOURCE[venue].includes(dataset))
    assert.ok(TW_NEWS_SOURCE[venue].includes(id))
    assert.ok(TW_NEWS_SOURCE[venue].includes(TW_NEWS_OGDL_LICENSE_URL))
    assert.ok(TW_NEWS_OGDL_ATTRIBUTION[venue].includes('此開放資料依政府資料開放授權條款 (Open Government Data License) 進行公眾釋出'))
    assert.ok(TW_NEWS_OGDL_ATTRIBUTION[venue].includes(id))
  }

  const twse = await parseOfficialMaterialRows(TWSE_ROWS, 'twse')
  assert.deepEqual(twse.map((a) => [a.source, a.codes, a.title, a.publishedAt]), [
    [TW_NEWS_SOURCE.twse, ['2330'], '公告本公司董事會決議配息', '2026-12-03T01:06:20.000Z'],
    [TW_NEWS_SOURCE.twse, ['9999'], '不在 stocks 的公司', '2026-12-03T08:00:00.000Z'],
  ])
  assert.match(twse[0].url, /^urn:stockvision:twse-t187ap04:2330:1151203:090620:[0-9a-f]{16}$/)
  assert.equal(twse[0].sentimentText, '公告本公司董事會決議配息', '說明 boilerplate (財務報表) must not drive sentiment')
  const again = await parseOfficialMaterialRows(TWSE_ROWS, 'twse')
  assert.equal(again[0].url, twse[0].url, 'the same announcement keeps the same key across runs')

  const tpex = await parseOfficialMaterialRows(TPEX_ROWS, 'tpex')
  assert.deepEqual(tpex.map((a) => [a.source, a.codes, a.publishedAt]), [[TW_NEWS_SOURCE.tpex, ['6488'], '2026-12-02T23:00:04.000Z']])
  await assert.rejects(parseOfficialMaterialRows({}, 'tpex'), /schema:not_array/)
  await assert.rejects(parseOfficialMaterialRows('bad', 'twse'), /schema:not_array/)
})

test('calendar: previous trading day and freshness floors per official source', async () => {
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

test('official freshness & failure rules: report date, empty, bad schema, non-2xx judged independently', () => {
  const ctx: TwNewsHealthContext = { tradingDay: true, twseMinReport: '2026-12-05', tpexMinReport: '2026-12-03', twseEmptyAllowed: false }
  const official = (source: 'twse' | 'tpex', rawRows: number, reportDate: string | null, articles = rawRows): SourceStats =>
    ({ source, http: 200, articles, mapped: 0, rows: 0, written: 0, rawRows, reportDate })
  assert.deepEqual(twNewsFailures([official('twse', 3, '2026-12-05'), official('tpex', 2, '2026-12-03')], ctx), [])
  // Zero mapped rows with a fresh report is fine (all announcements from companies outside `stocks`).
  assert.deepEqual(twNewsFailures([official('twse', 1, '2026-12-05')], ctx), [])
  // Stale report dates fail each source independently.
  assert.deepEqual(twNewsFailures([official('twse', 3, '2026-12-04'), official('tpex', 2, '2026-12-02')], ctx),
    ['twse:stale_report:2026-12-04<2026-12-05', 'tpex:stale_report:2026-12-02<2026-12-03'])
  // 0 rows on a trading day fails both sources.
  assert.deepEqual(twNewsFailures([official('twse', 0, null), official('tpex', 0, null)], ctx),
    ['twse:empty_unverifiable', 'tpex:empty_unverifiable'])
  // Only TWSE after a closed calendar day may be empty; TPEx never may.
  assert.deepEqual(twNewsFailures([official('twse', 0, null), official('tpex', 0, null)], { ...ctx, twseEmptyAllowed: true }),
    ['tpex:empty_unverifiable'])
  // Non-empty array with 0 parseable announcements is a schema/format failure for either source.
  assert.deepEqual(twNewsFailures([official('twse', 2, '2026-12-05', 0), official('tpex', 1, '2026-12-03', 0)], ctx),
    ['twse:schema:no_valid_rows', 'tpex:schema:no_valid_rows'])
  assert.deepEqual(twNewsFailures([official('twse', 2, null)], ctx), ['twse:report_date_missing'])
  assert.deepEqual(twNewsFailures([
    { source: 'twse', http: 500, articles: 0, mapped: 0, rows: 0, written: 0, error: 'http_500' },
    { source: 'tpex', http: 503, articles: 0, mapped: 0, rows: 0, written: 0, error: 'http_503' },
  ], ctx), ['twse:http_500', 'tpex:http_503'])
  assert.equal(officialReportDate(twseRows('1151205')), '2026-12-05')
  assert.equal(officialReportDate(tpexRows('1151203')), '2026-12-03')
  assert.equal(officialReportDate([]), null)
})

test('ingest: TWSE and TPEx write OGDL-attributed rows, unknown codes skipped, re-run writes nothing', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const { fetcher, calls } = fakeFetch({ twse: () => Response.json(twseRows('1151207')) })
    const first = await runTwNewsIngest(env, { mode: 'premarket', nowMs: MON_MORNING, fetcher })
    assert.equal(calls.length, 2, 'fetches only TWSE and TPEx')
    assert.deepEqual(first.failures, [])
    assert.deepEqual(first.stats.map((s) => [s.source, s.http, s.articles, s.mapped, s.rows, s.written]), [
      ['twse', 200, 2, 1, 1, 1], // 2330 mapped, 9999 not in stocks
      ['tpex', 200, 1, 1, 1, 1], // 6488 mapped
    ])
    const rows = (await db.prepare('SELECT stock_id, source, url, sentiment, published_at, created_at FROM news ORDER BY stock_id, url').all<any>()).results
    assert.deepEqual(rows.map((r: any) => [r.stock_id, r.source]), [
      [3, TW_NEWS_SOURCE.twse],
      [5, TW_NEWS_SOURCE.tpex],
    ])
    assert.ok(rows.every((r: any) => /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(r.created_at)), 'created_at is the first ingest time')
    assert.match(first.summary, /^tw_news_ingest mode=premarket trading_day=true \| twse=http200 articles=2 mapped=1 rows=1 written=1 report=2026-12-07 \| tpex=http200 articles=1 mapped=1 rows=1 written=1 report=2026-12-04$/)

    // Re-running with the same announcements must not insert duplicate rows for either source.
    const again = await runTwNewsIngest(env, { mode: 'evening', nowMs: MON_MORNING + 3600_000,
      fetcher: fakeFetch({ twse: () => Response.json(twseRows('1151207')) }).fetcher })
    assert.deepEqual(again.failures, [])
    assert.deepEqual(again.stats.map((s) => s.written), [0, 0])
    assert.equal(((await db.prepare('SELECT COUNT(*) AS n FROM news').first<any>())).n, 2)
  })
})

test('ingest: independent failure isolation — TWSE failure never blocks TPEx write and vice versa, run fails red', async () => {
  // Case 1: TWSE returns HTTP 500 -> TPEx still writes; run reports twse:http_500.
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const res = await runTwNewsIngest(env, {
      mode: 'evening',
      nowMs: FRI_EVENING,
      fetcher: fakeFetch({ twse: () => new Response('err', { status: 500 }) }).fetcher,
    })
    assert.deepEqual(res.failures, ['twse:http_500'])
    assert.equal(res.stats[0].written, 0)
    assert.equal(res.stats[1].written, 1, 'TPEx still writes when TWSE fails')
    assert.equal(((await db.prepare('SELECT COUNT(*) AS n FROM news').first<any>())).n, 1)
  })

  // Case 2: TPEx returns HTTP 403 -> TWSE still writes; run reports tpex:http_403.
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const res = await runTwNewsIngest(env, {
      mode: 'evening',
      nowMs: FRI_EVENING,
      fetcher: fakeFetch({ tpex: () => new Response('blocked', { status: 403 }) }).fetcher,
    })
    assert.deepEqual(res.failures, ['tpex:http_403'])
    assert.equal(res.stats[0].written, 1, 'TWSE still writes when TPEx fails')
    assert.equal(res.stats[1].http, 403)
    assert.match(res.summary, /tpex=http403 articles=0 mapped=0 rows=0 written=0 error=http_403/)
    assert.equal(((await db.prepare('SELECT COUNT(*) AS n FROM news').first<any>())).n, 1)
  })

  // Case 3: Both empty on a trading day, stale report, malformed payload, non-JSON, invalid JSON, transport failure.
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv() } as any
    const emptyBoth = await runTwNewsIngest(env, {
      mode: 'evening',
      nowMs: FRI_EVENING,
      fetcher: fakeFetch({ twse: () => Response.json([]), tpex: () => Response.json([]) }).fetcher,
    })
    assert.deepEqual(emptyBoth.failures, ['twse:empty_unverifiable', 'tpex:empty_unverifiable'])
    const emptyZh = schedulerLastErrorZh('tw-news-ingest', `Error: tw_news_ingest_failed ${emptyBoth.failures.join(',')} | ${emptyBoth.summary}`)
    assert.ok(emptyZh?.startsWith('台股重大訊息抓取失敗（晚盤）：上市重大訊息檔案為空且無法確認是否已更新、上櫃重大訊息檔案為空且無法確認是否已更新'), emptyZh)

    const stale = await runTwNewsIngest(env, {
      mode: 'evening',
      nowMs: FRI_EVENING,
      fetcher: fakeFetch({ twse: () => Response.json(twseRows('1151203')), tpex: () => Response.json(tpexRows('1151201')) }).fetcher,
    })
    assert.deepEqual(stale.failures, ['twse:stale_report:2026-12-03<2026-12-04', 'tpex:stale_report:2026-12-01<2026-12-02'])
    const staleZh = schedulerLastErrorZh('tw-news-ingest', `Error: tw_news_ingest_failed ${stale.failures.join(',')} | ${stale.summary}`)
    assert.ok(staleZh?.startsWith('台股重大訊息抓取失敗（晚盤）：上市重大訊息檔案過期（出表 2026-12-03，應不早於 2026-12-04）'), staleZh)

    const badFormat = await runTwNewsIngest(env, {
      mode: 'evening',
      nowMs: FRI_EVENING,
      fetcher: fakeFetch({
        twse: () => new Response('<html>blocked</html>', { status: 200 }),
        tpex: () => Response.json({ unexpected: true }),
      }).fetcher,
    })
    assert.deepEqual(badFormat.failures.map((f) => f.split(':').slice(0, 2).join(':')), ['twse:non_json', 'tpex:schema'])

    const badRows = await runTwNewsIngest(env, {
      mode: 'evening',
      nowMs: FRI_EVENING,
      fetcher: fakeFetch({
        twse: () => Response.json([{ 出表日期: '1151204', bad: true }]),
        tpex: () => new Response('[invalid-json', { status: 200 }),
      }).fetcher,
    })
    assert.deepEqual(badRows.failures, ['twse:schema:no_valid_rows', 'tpex:invalid_json'])

    const transport = await runTwNewsIngest(env, {
      mode: 'evening',
      nowMs: FRI_EVENING,
      fetcher: fakeFetch({
        twse: () => { throw new Error('dns_fail') },
        tpex: () => { throw new Error('timeout') },
      }).fetcher,
    })
    assert.deepEqual(transport.failures.map((f) => f.split(':').slice(0, 2).join(':')), ['twse:transport', 'tpex:transport'])
    assert.deepEqual(transport.stats.map((s) => s.http), [null, null])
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
    assert.match(sun.summary, /^tw_news_ingest mode=official_daily trading_day=false \| twse=http200 articles=0 mapped=0 rows=0 written=0 report=none/)
    // Saturday 06:25: Friday's announcements must be there.
    const saturday = await runTwNewsIngest(env, { mode: 'official_daily', nowMs: SAT_MORNING,
      fetcher: fakeFetch({ twse: () => Response.json([]), tpex: () => Response.json(tpexRows('1151204')) }).fetcher })
    assert.deepEqual(saturday.failures, ['twse:empty_unverifiable'])
    const ok = await runTwNewsIngest(env, { mode: 'official_daily', nowMs: SAT_MORNING,
      fetcher: fakeFetch({ twse: () => Response.json(twseRows('1151205')), tpex: () => Response.json(tpexRows('1151204')) }).fetcher })
    assert.deepEqual(ok.failures, [])
    assert.equal(schedulerSummaryZh('tw-news-official-daily', ok.summary),
      '台股重大訊息抓取完成（每日官方重大訊息）：上市重大訊息 2 篇（對到個股 1、新寫入 1、出表 2026-12-05）、上櫃重大訊息 1 篇（對到個股 1、新寫入 0、出表 2026-12-04）')
  })
})

test('ingest: TPEx goes through the controller proxy when configured', async () => {
  await withDb(async (db) => {
    const env = { DB: db, KV: memoryKv(), ML_CONTROLLER_URL: 'https://controller.test', ML_CONTROLLER_SECRET: 's' } as any
    const { fetcher, calls } = fakeFetch({})
    const result = await runTwNewsIngest(env, { mode: 'evening', nowMs: FRI_EVENING, fetcher })
    assert.deepEqual(result.failures, [])
    assert.ok(calls.includes(`https://controller.test/tpex/openapi/${TPEX_MATERIAL_DATASET}`))
  })
})

test('probe: HTTP status and counts for official sources only, never touches D1, preserves failure HTTP status', async () => {
  const { fetcher } = fakeFetch({
    tpex: (url) => new URL(url).origin === 'https://controller.test'
      ? Response.json(TPEX_ROWS) : new Response('forbidden', { status: 403 }),
  })
  const out = await probeTwNewsSources({ ML_CONTROLLER_URL: 'https://controller.test', ML_CONTROLLER_SECRET: 's' }, fetcher, FRI_EVENING)
  assert.deepEqual(out.sources.map((s) => [s.source, s.http, s.articles, s.with_codes, s.report_date, s.error ?? null]), [
    ['twse', 200, 2, 2, '2026-12-04', null],
    ['tpex_direct', 403, 0, 0, undefined, 'http_403'],
    ['tpex_controller_proxy', 200, 1, 1, '2026-12-04', null],
  ])
  const unset = await probeTwNewsSources({}, fetcher, FRI_EVENING)
  assert.equal(unset.sources[2].error, 'controller_url_unset')

  // CR S5: TWSE non-2xx failure preserves its HTTP status in probe output.
  const twseFail = await probeTwNewsSources(
    {},
    fakeFetch({ twse: () => new Response('unavailable', { status: 503 }) }).fetcher,
    FRI_EVENING,
  )
  assert.equal(twseFail.sources[0].http, 503)
  assert.equal(twseFail.sources[0].error, 'http_503')
})

test('zh summary for a successful official run', () => {
  const stats: SourceStats[] = [
    { source: 'twse', http: 200, articles: 40, mapped: 35, rows: 35, written: 12, reportDate: '2026-12-04' },
    { source: 'tpex', http: 200, articles: 20, mapped: 18, rows: 18, written: 5, reportDate: '2026-12-04' },
  ]
  assert.equal(schedulerSummaryZh('tw-news-ingest-premarket', `tw_news_ingest mode=premarket trading_day=true | ${formatTwNewsStats(stats)}`),
    '台股重大訊息抓取完成（盤前）：上市重大訊息 40 篇（對到個股 35、新寫入 12、出表 2026-12-04）、上櫃重大訊息 20 篇（對到個股 18、新寫入 5、出表 2026-12-04）')
  assert.equal(schedulerSummaryZh('tw-news-ingest', `tw_news_ingest mode=evening trading_day=true | ${formatTwNewsStats(stats)}`),
    '台股重大訊息抓取完成（晚盤）：上市重大訊息 40 篇（對到個股 35、新寫入 12、出表 2026-12-04）、上櫃重大訊息 20 篇（對到個股 18、新寫入 5、出表 2026-12-04）')
})

test('newsBuzz: official material rows count; legacy Anue rows excluded; one URL on several stocks is one mention', async () => {
  await withDb(async (db) => {
    const add = (stock: number, title: string, url: string, source: string, sentiment = 'positive') => db.prepare(
      `INSERT INTO news (stock_id, title, url, source, sentiment, published_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`)
      .bind(stock, title, url, source, sentiment, '2026-12-04T02:00:00.000Z', '2026-12-04 02:05:00').run()
    await add(1, 'AI 伺服器出貨', 'https://example.test/legacy/1', '鉅亨網')
    await add(2, 'AI 擴產回補', 'https://example.test/legacy/2', '鉅亨網:backfill')
    for (const stock of [1, 2, 3]) await add(stock, 'AI 供應鏈合作', 'https://example.test/a', 'Yahoo')
    await add(4, 'AI 訂單', 'urn:stockvision:twse-t187ap04:2317:x', TW_NEWS_SOURCE.twse, 'negative')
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
  // Core: domain-schemas/core.sql already includes listed_date_source on main.
  const core = new DatabaseSync(':memory:')
  core.exec(readFileSync('domain-schemas/core.sql', 'utf8'))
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
  const row = [3, 't', 'urn:stockvision:twse-t187ap04:2330:1151203:090620:0123456789abcdef', TW_NEWS_SOURCE.twse, 'neutral', '2026-12-04T02:00:00.000Z', null]
  assert.equal(Number(insert.run(...(row as any[])).changes), 1)
  assert.equal(Number(insert.run(...(row as any[])).changes), 0)
  const probe = plan('SELECT 1 FROM news WHERE stock_id = ? AND url = ?', [3, 'x'])
  assert.ok(probe.some((d) => d.startsWith('SEARCH news USING') && d.includes('stock_id=? AND url=?')), String(probe))
})

test('news-analyst: a failed US macro feed is a run-summary warning, stored news still used', async () => {
  await withDb(async (db) => {
    await db.prepare(`INSERT INTO news (stock_id, title, url, source, sentiment, published_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`)
      .bind(6, 'TSM revenue beat', 'https://example.test/news/1', 'Reuters', 'positive',
        new Date(Date.now() - 3600_000).toISOString(), new Date(Date.now() - 3500_000).toISOString().replace('T', ' ').slice(0, 19)).run()
    const realFetch = globalThis.fetch
    const urls: string[] = []
    globalThis.fetch = (async (input: RequestInfo | URL) => { urls.push(String(input)); return new Response('busy', { status: 503 }) }) as typeof fetch
    const error = console.error
    console.error = () => {}
    try {
      const out = await gatherNewsEvidence({ DB: db } as any)
      assert.deepEqual(out.warnings, ['us_macro_feed_failed:yahoo_rss_http_503:TSM,^GSPC'])
      assert.deepEqual(out.evidence.map((e) => e.source), ['Reuters'])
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

test('per-stock news: US keeps the Yahoo API + RSS path; TW is left to the market-wide official ingest', async () => {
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
