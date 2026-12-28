import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import {
  fetchOfficialJson,
  fetchTpexDispositionSnapshot,
  OfficialSourceError,
  rocToIso,
  snapshotSymbols,
  tpexAttentionSnapshot,
  tpexDispositionSnapshot,
  tpexHaltSnapshot,
  twseAttentionSnapshot,
  twseAttentionUrl,
  twseDispositionSnapshot,
  twseDispositionUrl,
  twseHaltSnapshot,
  twseHaltUrl,
} from './officialRestrictionSources'
import {
  OFFICIAL_KV_LIST_TTL_SECONDS,
  loadTradingRestrictionBuckets,
  loadTradingRestrictionSet,
  refreshOfficialTradingRestrictions,
  evaluateKvRestrictionFallbackFreshness,
} from './tradingRestrictions'
import { readOfficialRestrictionReadiness } from './tradingRestrictionReadiness'
import { alertOfficialRestrictionFailures, officialTradingRestrictionsRefreshComplete } from './updateOrchestrator'

// Real exchange responses recorded 2026-12-03 (Asia/Taipei).
const FIXTURES = new URL('../../test-fixtures/official-restrictions/', import.meta.url)
const raw = (name: string) => readFileSync(new URL(name, FIXTURES), 'utf8')
const json = (name: string) => JSON.parse(raw(name)) as unknown
/** True when `url` parses to exactly `host` and its path starts with `pathPrefix` (no substring match on the URL). */
const urlOn = (url: string, host: string, pathPrefix = '/') => {
  const parsed = new URL(url)
  return parsed.protocol === 'https:' && parsed.host === host && parsed.pathname.startsWith(pathPrefix)
}

function rejects(fn: () => unknown, pattern: RegExp): void {
  assert.throws(fn, (error: unknown) => error instanceof OfficialSourceError && pattern.test(error.message))
}

test('ROC dates parse in every official spelling and reject impossible days', () => {
  assert.equal(rocToIso('115/12/03'), '2026-12-03')
  assert.equal(rocToIso('115.12.02'), '2026-12-02')
  assert.equal(rocToIso('1151203'), '2026-12-03')
  assert.equal(rocToIso('115/2/30'), null)
  assert.equal(rocToIso(''), null)
})

test('TWSE disposition keeps the official 處置起迄時間 period, not an open-ended row', () => {
  const snapshot = twseDispositionSnapshot(json('twse-punish-20261203.json'), '2026-12-03')
  assert.equal(snapshot.type, 'disposition')
  assert.deepEqual(snapshotSymbols(snapshot).sort(), ['3653', '6225', '7827', '9103'])
  const jiance = snapshot.rows.find((row) => row.symbol === '3653')!
  assert.deepEqual([jiance.announcedDate, jiance.startDate, jiance.endDate], ['2026-12-02', '2026-12-03', '2026-12-09'])
  // 7827's period ends 12/03: in force today, gone tomorrow.
  assert.ok(!twseDispositionSnapshot(json('twse-punish-20261203.json'), '2026-12-04').rows.some((row) => row.symbol === '7827'))
  assert.deepEqual(twseDispositionSnapshot(json('twse-punish-empty-20261203.json'), '2026-12-03').rows, [])
  assert.match(twseDispositionUrl('2026-12-03'), /startDate=20261203&endDate=20270102$/)
})

test('TWSE attention uses the latest published notice day, so a 09:00 run is not empty', () => {
  const snapshot = twseAttentionSnapshot(json('twse-notice-20261123-20261203.json'), '2026-12-03')
  assert.equal(snapshot.rows.length, 23)
  assert.ok(snapshot.rows.every((row) => row.announcedDate === '2026-12-02' && row.endDate === null))
  // The same-day query before the evening publication is the 12/03 09:01 zero-row incident.
  rejects(() => twseAttentionSnapshot(json('twse-notice-empty-20261203.json'), '2026-12-03'), /empty_window/)
  assert.match(twseAttentionUrl('2026-12-03'), /startDate=20261113&endDate=20261203$/)
})

test('TWSE halts (TWTAWU) map to periods ending the day before an 08:00/09:00 resumption', () => {
  const body = json('twse-twtawu-20251203-20261203.json')
  const onHaltDay = twseHaltSnapshot(body, '2026-11-10')
  const taiyang = onHaltDay.rows.find((row) => row.symbol === '2314')!
  assert.deepEqual([taiyang.startDate, taiyang.endDate], ['2026-11-10', '2026-11-10'])
  assert.equal(onHaltDay.type, 'halted')
  const today = twseHaltSnapshot(body, '2026-12-03')
  assert.ok(!today.rows.some((row) => row.symbol === '2314'), 'resumed halts drop out')
  assert.deepEqual(snapshotSymbols(today).sort(), ['040421', '044197', '044284'], 'open-ended halts stay')
  assert.ok(today.rows.every((row) => row.endDate === null))
  assert.equal(today.coverageStart, '2025-12-03')
  const juteng = twseHaltSnapshot(body, '2026-05-01').rows.find((row) => row.symbol === '9136')!
  assert.deepEqual([juteng.startDate, juteng.endDate], ['2026-04-23', '2026-05-18'])
  assert.deepEqual(twseHaltSnapshot(json('twse-twtawu-empty-20261201-20261203.json'), '2026-12-03').rows, [])
  rejects(() => twseHaltSnapshot(json('twse-twtawu-future-date-error.json'), '2026-12-03'), /stat:查詢日期大於今日/)
  assert.match(twseHaltUrl('2026-12-03'), /startDate=20251203&endDate=20261203$/)
})

test('TPEX disposition parses DispositionPeriod and drops periods that already ended', () => {
  const snapshot = tpexDispositionSnapshot(json('tpex-disposal-20261203.json'), '2026-12-03')
  assert.equal(snapshot.market, 'OTC')
  assert.deepEqual(snapshotSymbols(snapshot).sort(), ['3259', '36913', '3691', '5013', '61828', '68301', '711809', '7856'].sort())
  const shuohe = snapshot.rows.find((row) => row.symbol === '3691')!
  assert.deepEqual([shuohe.announcedDate, shuohe.startDate, shuohe.endDate], ['2026-12-02', '2026-12-03', '2026-12-09'])
  assert.ok(!snapshot.rows.some((row) => row.symbol === '4577'), '4577 ended 12/02')
})

test('TPEX attention keeps every listed code with its latest announcement day regardless of input order', () => {
  const rawList = json('tpex-warning-20261203.json') as Array<Record<string, unknown>>
  const snapshot = tpexAttentionSnapshot(rawList, '2026-12-03')
  const reversed = tpexAttentionSnapshot([...rawList].reverse(), '2026-12-03')
  // 36 raw rows contain 7 symbols appearing on both 1151201 and 1151202 -> 29 unique symbols.
  assert.equal(snapshot.rows.length, 29)
  assert.deepEqual(snapshot.rows, reversed.rows, 'deduplication must be independent of API return order')
  for (const sym of ['15952', '3441', '3491', '3691', '711809', '7717', '80426']) {
    assert.equal(
      snapshot.rows.find((row) => row.symbol === sym)?.announcedDate,
      '2026-12-02',
      `${sym} must keep latest announced_date 2026-12-02 over 2026-12-01`,
    )
  }
  assert.deepEqual([...new Set(snapshot.rows.map((row) => row.announcedDate))].sort(), ['2026-12-01', '2026-12-02'])
  assert.ok(snapshotSymbols(snapshot).includes('3081'))
})

test('TPEX halt history pairs each halt with the next resumption of the same code', () => {
  const body = json('tpex-spendi-history-20261203.json')
  const june = tpexHaltSnapshot(body, '2026-06-19')
  const xingchang = june.rows.find((row) => row.symbol === '1788')!
  assert.deepEqual([xingchang.startDate, xingchang.endDate], ['2026-06-18', '2026-06-21'])
  assert.equal(june.coverageStart, '2026-01-01')
  assert.deepEqual(tpexHaltSnapshot(body, '2026-12-03').rows, [], 'no OTC halt is open on 12/03')
  const open = tpexHaltSnapshot([
    { Date: '115', Serial: '1', SecuritiesCompanyCode: '8888', CompanyName: 'x', DateOfSuspendedTrading: '1151201', TimeOfSuspendedTrading: '080000', DateOfResumedTrading: '', TimeOfResumedTrading: '' },
  ], '2026-12-03')
  assert.deepEqual(open.rows.map((row) => [row.symbol, row.startDate, row.endDate]), [['8888', '2026-12-01', null]])
})

test('schema drift and placeholder rows are distinguished', () => {
  assert.deepEqual(tpexAttentionSnapshot([{ Date: '', SecuritiesCompanyCode: '', CompanyName: '' }], '2026-12-03').rows, [])
  rejects(() => tpexAttentionSnapshot([{ Date: '1151202', Code: '3081' }], '2026-12-03'), /schema_missing:SecuritiesCompanyCode/)
  rejects(() => tpexDispositionSnapshot({ message: 'maintenance' }, '2026-12-03'), /body_not_array/)
  rejects(() => tpexDispositionSnapshot([{ Date: '1151202', SecuritiesCompanyCode: '3691', DispositionPeriod: '' }], '2026-12-03'), /period_unparseable/)
  rejects(() => twseDispositionSnapshot({ stat: 'OK', fields: ['證券代號'], data: [] }, '2026-12-03'), /schema_missing/)
  rejects(() => twseDispositionSnapshot({ stat: '查詢日期大於今日，請重新查詢!' }, '2026-12-03'), /^official_source_failed:official\.twse_punish:stat:/)
})

test('HTTP, redirect and HTML failures throw instead of reading as an empty list', async () => {
  const html = raw('tpex-302-redirect-20261203.html')
  const reply = (body: string, init: ResponseInit) => async () => new Response(body, init)
  await assert.rejects(fetchOfficialJson('https://x.invalid', 's', { fetcher: reply(html, { status: 200 }) }), /non_json:<html>/)
  await assert.rejects(fetchOfficialJson('https://x.invalid', 's', { fetcher: reply(html, { status: 302 }) }), /http_302/)
  await assert.rejects(fetchOfficialJson('https://x.invalid', 's', { fetcher: reply('{"stat":', { status: 200 }) }), /invalid_json/)
  await assert.rejects(fetchOfficialJson('https://x.invalid', 's', {
    fetcher: async () => { throw new TypeError('Too many redirects') },
  }), /transport:Too many redirects/)
  const redirected = new Response('[]', { status: 200 })
  Object.defineProperty(redirected, 'redirected', { value: true })
  Object.defineProperty(redirected, 'url', { value: 'https://www.tpex.org.tw/' })
  await assert.rejects(fetchOfficialJson('https://x.invalid', 's', { fetcher: async () => redirected }), /redirected:/)
})

test('TPEX goes through the controller proxy with the controller token when configured', async () => {
  const seen: Array<{ url: string; token: string | null }> = []
  const snapshot = await fetchTpexDispositionSnapshot('2026-12-03', {
    controllerUrl: 'https://controller.fixture.invalid',
    controllerSecret: 'fixture-token',
    fetcher: async (input, init) => {
      seen.push({ url: String(input), token: new Headers(init?.headers).get('X-Controller-Token') })
      return new Response(raw('tpex-disposal-20261203.json'), { status: 200 })
    },
  })
  assert.deepEqual(seen, [{ url: 'https://controller.fixture.invalid/tpex/openapi/tpex_disposal_information', token: 'fixture-token' }])
  assert.equal(snapshot.rows.length, 8)
})

// ─── refresh against the real canonical_trading_restrictions DDL ─────────────

function marketFixture(extraEnv: Record<string, unknown> = {}) {
  const db = new DatabaseSync(':memory:')
  const statements: string[] = []
  const schema = readFileSync('domain-schemas/market.sql', 'utf8')
  for (const table of ['canonical_trading_restrictions', 'canonical_market_daily']) {
    const ddl = schema.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))
    assert.ok(ddl, table)
    db.exec(ddl[0])
  }
  const prepare = (sql: string) => {
    statements.push(sql)
    let params: unknown[] = []
    return {
      bind(...values: unknown[]) { params = values; return this },
      async all() { return { results: db.prepare(sql).all(...(params as any[])) } },
      async first() { return db.prepare(sql).get(...(params as any[])) ?? null },
      async run() { return { success: true, meta: { changes: Number(db.prepare(sql).run(...(params as any[])).changes) } } },
    }
  }
  const adapter = {
    prepare,
    async batch(statements: Array<{ run(): Promise<unknown> }>) {
      db.exec('BEGIN')
      try { const out = []; for (const s of statements) out.push(await s.run()); db.exec('COMMIT'); return out }
      catch (error) { db.exec('ROLLBACK'); throw error }
    },
  }
  const kv = new Map<string, string>()
  const kvTtls = new Map<string, number | undefined>()
  const kvWrittenAt = new Map<string, number>()
  let kvNowSeconds = 0
  const advanceKvClock = (seconds: number) => { kvNowSeconds += seconds }
  const env = {
    ...extraEnv,
    DB: adapter,
    KV: {
      async get(key: string, type?: string) {
        const v = kv.get(key)
        if (v == null) return null
        const ttl = kvTtls.get(key)
        const writtenAt = kvWrittenAt.get(key) ?? 0
        if (ttl != null && writtenAt + ttl < kvNowSeconds) return null
        return type === 'json' ? JSON.parse(v) : v
      },
      async put(key: string, value: string, opts?: { expirationTtl?: number }) {
        kv.set(key, value)
        kvTtls.set(key, opts?.expirationTtl)
        kvWrittenAt.set(key, kvNowSeconds)
      },
    },
  } as any
  return { db, env, kv, kvTtls, advanceKvClock, statements }
}

const kvSymbols = (value: string | undefined) => (JSON.parse(value!) as Array<string | { symbol: string }>)
  .map((entry) => typeof entry === 'string' ? entry : entry.symbol)

const OFFICIAL_RESPONSES: Array<[RegExp, string]> = [
  [/announcement\/punish/, 'twse-punish-20261203.json'],
  [/announcement\/notice/, 'twse-notice-20261123-20261203.json'],
  [/afterTrading\/TWTAWU/, 'twse-twtawu-20251203-20261203.json'],
  [/tpex_disposal_information/, 'tpex-disposal-20261203.json'],
  [/tpex_trading_warning_information/, 'tpex-warning-20261203.json'],
  [/tpex_spendi_history/, 'tpex-spendi-history-20261203.json'],
]

async function withOfficialFetch<T>(override: (url: string) => Response | null, run: () => Promise<T>): Promise<T> {
  const original = globalThis.fetch
  globalThis.fetch = (async (input: RequestInfo | URL) => {
    const url = String(input instanceof Request ? input.url : input)
    const forced = override(url)
    if (forced) return forced
    const hit = OFFICIAL_RESPONSES.find(([pattern]) => pattern.test(url))
    return hit ? new Response(raw(hit[1]), { status: 200 }) : new Response('not found', { status: 404 })
  }) as typeof fetch
  try { return await run() } finally { globalThis.fetch = original }
}

test('refresh writes official periods, closes legacy open-ended rows and hard-blocks TPEX disposition', async () => {
  const { db, env, kv } = marketFixture()
  // The pre-fix fallback row shape: keyed by the check date, end_date NULL.
  db.prepare(`INSERT INTO canonical_trading_restrictions
    (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, lineage_json, active)
    VALUES ('7827','disposition','LISTED','2026-12-02',NULL,'official.twse_punish','2026-12-02','{}',1)`).run()
  const counts = await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-03'))
  assert.deepEqual(counts, {
    'official.twse_punish': 4, 'official.twse_notice': 23, 'official.tpex_punish': 8,
    'official.tpex_notice': 29, 'official.twse_halt': 3, 'official.tpex_halt': 0,
  })
  const shuohe = db.prepare(`SELECT start_date, end_date, source_date, active FROM canonical_trading_restrictions
    WHERE symbol='3691' AND restriction_type='disposition'`).get() as any
  assert.deepEqual({ ...shuohe }, { start_date: '2026-12-03', end_date: '2026-12-09', source_date: '2026-12-02', active: 1 })
  const legacy = db.prepare(`SELECT active, end_date FROM canonical_trading_restrictions
    WHERE symbol='7827' AND source_date='2026-12-02'`).get() as any
  assert.deepEqual({ ...legacy }, { active: 0, end_date: '2026-12-02' })
  const current7827 = db.prepare(`SELECT start_date, end_date, active FROM canonical_trading_restrictions
    WHERE symbol='7827' AND source_date='2026-11-26'`).get() as any
  assert.deepEqual({ ...current7827 }, { start_date: '2026-11-27', end_date: '2026-12-03', active: 1 })
  assert.deepEqual(kvSymbols(kv.get('market:tpex_punished_stocks')).sort(), ['3259', '36913', '3691', '5013', '61828', '68301', '711809', '7856'].sort())
  assert.equal(JSON.parse(kv.get('market:attention_stocks')!).length, 23)
  assert.equal(JSON.parse(kv.get('market:trading_restrictions:refresh_status')!).status, 'success')

  const buckets = await loadTradingRestrictionBuckets(env, '2026-12-03', { evidenceMode: 'historical_replay' })
  for (const symbol of ['3691', '3653', '7827', '040421']) assert.ok(buckets.hardBlockedSymbols.has(symbol), `${symbol} hard-blocked on 12/03`)
  assert.ok(!buckets.hardBlockedSymbols.has('3081'), 'attention stays soft')
  const after = await loadTradingRestrictionBuckets(env, '2026-12-10', { evidenceMode: 'historical_replay' })
  assert.ok(!after.hardBlockedSymbols.has('3691'), 'the disposition expires after its official end date')
})

test('a failing feed keeps its last good rows and KV list and the refresh reports error', async () => {
  const { db, env, kv } = marketFixture()
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-03'))
  const html = raw('tpex-302-redirect-20261203.html')
  await assert.rejects(
    withOfficialFetch(
      (url) => url.includes('tpex_disposal_information') ? new Response(html, { status: 200 }) : null,
      () => refreshOfficialTradingRestrictions(env, '2026-12-04'),
    ),
    /official_trading_restrictions_incomplete:official\.tpex_punish$/,
  )
  const status = JSON.parse(kv.get('market:trading_restrictions:refresh_status')!)
  assert.equal(status.status, 'error')
  assert.match(status.failed_sources[0].error, /non_json/)
  assert.equal(status.source_counts['official.twse_punish'], 3, 'healthy sources still refresh')
  assert.equal(JSON.parse(kv.get('market:tpex_punished_stocks')!).length, 8, 'last good TPEX list is kept')
  const tpexActive = db.prepare(`SELECT COUNT(*) AS n FROM canonical_trading_restrictions
    WHERE source='official.tpex_punish' AND active=1`).get() as any
  assert.equal(tpexActive.n, 8, 'TPEX disposition rows are not closed by a failed fetch')
})

test('a later partial failure on the same trade date does not downgrade that day\'s success', async () => {
  const { env, kv } = marketFixture()
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-03'))
  const first = JSON.parse(kv.get('market:trading_restrictions:refresh_status')!)
  // Wave2 re-runs the refresh after ensureTradingRestrictionsDailyReadiness succeeded.
  await assert.rejects(
    withOfficialFetch(
      (url) => url.includes('tpex_') ? new Response('upstream', { status: 503 }) : null,
      () => refreshOfficialTradingRestrictions(env, '2026-12-03'),
    ),
    /official_trading_restrictions_incomplete:official\.tpex_punish,official\.tpex_notice,official\.tpex_halt$/,
  )
  const { checkedAt, refresh } = await readOfficialRestrictionReadiness(env.KV, '2026-12-03')
  assert.equal(refresh!.status, 'success')
  assert.equal(refresh!.checked_at, first.checked_at)
  assert.equal((refresh as any).last_failed_attempt.status, 'error')
  assert.equal((refresh as any).last_failed_attempt.failed_sources.length, 3)
  assert.ok(officialTradingRestrictionsRefreshComplete(refresh, checkedAt, '2026-12-03'), 'evening readiness still passes')
  assert.equal(kvSymbols(kv.get('market:tpex_punished_stocks')).length, 8, 'last good TPEX list is kept')

  // A different trade date has no success to keep: the failure is the record.
  await assert.rejects(withOfficialFetch(
    (url) => url.includes('tpex_') ? new Response('upstream', { status: 503 }) : null,
    () => refreshOfficialTradingRestrictions(env, '2026-12-04'),
  ))
  const next = await readOfficialRestrictionReadiness(env.KV, '2026-12-04')
  assert.equal(next.refresh!.status, 'error')
  assert.ok(!officialTradingRestrictionsRefreshComplete(next.refresh, next.checkedAt, '2026-12-04'))
})

test('a Worker deployed before the controller /tpex/openapi route falls back to direct TPEX', async () => {
  const controller = { ML_CONTROLLER_URL: 'https://controller.fixture.invalid', ML_CONTROLLER_SECRET: 'fixture-token' }
  const missingRoute = (url: string) => urlOn(url, 'controller.fixture.invalid', '/tpex/openapi/')
    ? Response.json({ detail: 'Not Found' }, { status: 404 })
    : null
  const seen: string[] = []
  const { env, kv } = marketFixture(controller)
  const counts = await withOfficialFetch((url) => { seen.push(url); return missingRoute(url) },
    () => refreshOfficialTradingRestrictions(env, '2026-12-03'))
  assert.equal(counts['official.tpex_punish'], 8)
  assert.equal(counts['official.tpex_notice'], 29)
  assert.ok(seen.some((url) => url === 'https://www.tpex.org.tw/openapi/v1/tpex_disposal_information'), 'direct TPEX after the 404')
  assert.equal(JSON.parse(kv.get('market:trading_restrictions:refresh_status')!).status, 'success')

  // Old controller and TPEX blocking the Worker egress (302 to an HTML page): fail closed, name both.
  const blocked = marketFixture(controller)
  await assert.rejects(withOfficialFetch(
    (url) => missingRoute(url) ?? (urlOn(url, 'www.tpex.org.tw')
      ? new Response(raw('tpex-302-redirect-20261203.html'), { status: 302, headers: { location: '/' } })
      : null),
    () => refreshOfficialTradingRestrictions(blocked.env, '2026-12-03'),
  ), /official_trading_restrictions_incomplete:official\.tpex_punish,official\.tpex_notice,official\.tpex_halt$/)
  const status = JSON.parse(blocked.kv.get('market:trading_restrictions:refresh_status')!)
  assert.equal(status.status, 'error')
  assert.match(status.failed_sources[0].error, /controller_route_missing;direct:http_302/)
})

test('a halt that started in an earlier year closes on its resumption', async () => {
  const { db, env } = marketFixture()
  const seed = db.prepare(`INSERT INTO canonical_trading_restrictions
    (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, lineage_json, active)
    VALUES (?, 'halted', ?, ?, NULL, ?, ?, '{}', 1)`)
  seed.run('6111', 'OTC', '2025-10-20', 'official.tpex_halt', '2025-10-20') // resumed 2026-11-24 08:00
  seed.run('6222', 'OTC', '2025-11-05', 'official.tpex_halt', '2025-11-05') // still halted, not in 2026 list
  seed.run('6333', 'OTC', '2026-02-10', 'official.tpex_halt', '2026-02-10') // 2026 halt, resumed 2026-03-02 13:30
  seed.run('1234', 'LISTED', '2024-06-03', 'official.twse_halt', '2024-06-03') // > 365 days, resumed 2026-11-20
  const tpexList = [
    { Date: '115', Serial: '1', SecuritiesCompanyCode: '6333', CompanyName: 'c', DateOfSuspendedTrading: '1150210', TimeOfSuspendedTrading: '080000', DateOfResumedTrading: '', TimeOfResumedTrading: '' },
    { Date: '115', Serial: '2', SecuritiesCompanyCode: '6333', CompanyName: 'c', DateOfSuspendedTrading: '', TimeOfSuspendedTrading: '', DateOfResumedTrading: '1150302', TimeOfResumedTrading: '133000' },
    { Date: '115', Serial: '3', SecuritiesCompanyCode: '6111', CompanyName: 'a', DateOfSuspendedTrading: '', TimeOfSuspendedTrading: '', DateOfResumedTrading: '1151124', TimeOfResumedTrading: '080000' },
  ]
  const twse = json('twse-twtawu-20251203-20261203.json') as { data: unknown[][] }
  const twseBody = { ...twse, data: [...twse.data, [400, '1234', '長停股', '113/06/03', '8:00', '115/11/20', '8:00']] }
  const urls: string[] = []
  await withOfficialFetch((url) => {
    urls.push(url)
    if (url.includes('tpex_spendi_history')) return Response.json(tpexList)
    if (url.includes('afterTrading/TWTAWU')) return Response.json(twseBody)
    return null
  }, () => refreshOfficialTradingRestrictions(env, '2026-12-03'))

  const row = (symbol: string) => ({ ...db.prepare(`SELECT end_date, active FROM canonical_trading_restrictions
    WHERE symbol = ? AND restriction_type = 'halted'`).get(symbol) as any })
  assert.deepEqual(row('6111'), { end_date: '2026-11-23', active: 0 }, 'previous-year OTC halt ends the day before an 08:00 resumption')
  assert.deepEqual(row('6222'), { end_date: null, active: 1 }, 'no resumption published: still halted')
  assert.deepEqual(row('6333'), { end_date: '2026-03-02', active: 0 }, 'exact end date, not the refresh date')
  assert.deepEqual(row('1234'), { end_date: '2026-11-19', active: 0 }, 'TWSE window reached back to the 2024 halt')
  assert.ok(urls.some((url) => /afterTrading\/TWTAWU\?response=json&startDate=20240603&endDate=20261203$/.test(url)))

  const buckets = await loadTradingRestrictionBuckets(env, '2026-12-03', { evidenceMode: 'historical_replay' })
  assert.ok(buckets.hardBlockedSymbols.has('6222'))
  for (const symbol of ['6111', '6333', '1234']) assert.ok(!buckets.hardBlockedSymbols.has(symbol), `${symbol} tradable again`)
})

test('an evening disposition list for D does not block D+1 once the official period ended', async () => {
  const { env } = marketFixture()
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-03'))
  // 7827's period is 11/27-12/03; the 12/03 evening write still lists it.
  const sameDay = await loadTradingRestrictionSet(env, '2026-12-03')
  assert.ok(sameDay.symbols.has('7827'))
  const nextMorning = await loadTradingRestrictionBuckets(env, '2026-12-04', { refreshOfficialIfStale: false })
  assert.ok(!nextMorning.hardBlockedSymbols.has('7827'), 'KV entry past its end_date is dropped')
  assert.ok(nextMorning.hardBlockedSymbols.has('3653'), 'a disposition still in force stays blocked')
})

test('every refresh statement seeks its own source on the source index, never the FinLab rows', async () => {
  const { db, env, statements } = marketFixture()
  db.prepare(`INSERT INTO canonical_market_daily (stock_id, date, close, source, lineage_json, as_of_date)
    VALUES ('2317', '2026-12-02', 200, 'finlab.price', '{}', '2026-12-02')`).run()
  db.prepare(`INSERT INTO canonical_trading_restrictions
    (symbol, restriction_type, start_date, source, source_date, lineage_json, active)
    VALUES ('040421', 'halted', '2026-05-13', 'official.twse_halt', '2026-05-13', '{}', 1)`).run()
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-03'))
  const distinct = [...new Set(statements.filter((sql) => /^\s*(UPDATE|SELECT)/.test(sql)))]
  const refreshReads = distinct.filter((sql) => !sql.includes('canonical_market_daily'))
  const universeReads = distinct.filter((sql) => sql.includes('canonical_market_daily'))
  assert.ok(refreshReads.length >= 4)
  assert.ok(universeReads.length >= 2)
  const plan = (db: DatabaseSync, sql: string) => db.prepare('EXPLAIN QUERY PLAN ' + sql).all().map((row: any) => String(row.detail)).join('\n')
  const schema = readFileSync('domain-schemas/market.sql', 'utf8')
  const migration = /CREATE INDEX IF NOT EXISTS idx_canonical_trading_restrictions_source_active[^;]*;/
  assert.match(schema, migration, 'schema mirrors migration 0017')
  const before = new DatabaseSync(':memory:')
  before.exec(schema.replace(migration, ''))
  const after = new DatabaseSync(':memory:')
  after.exec(schema.replace(migration, ''))
  after.exec(readFileSync('domain-migrations/market/0017_canonical_trading_restrictions_source_index.sql', 'utf8'))
  for (const sql of refreshReads) {
    // Pre-0017: every source-wide statement walks all active rows (per-symbol ones seek the symbol).
    assert.match(plan(before, sql), sql.includes('AND symbol = ?')
      ? /idx_canonical_trading_restrictions_symbol \(symbol=\?\)/
      : /idx_canonical_trading_restrictions_active \(active=\?/, 'pre-0017 plan')
    const detail = plan(after, sql)
    assert.doesNotMatch(detail, /SCAN/, sql)
    assert.match(detail, /idx_canonical_trading_restrictions_source_active \(source=\? AND active=\?/, sql)
  }
  // The traded-universe check: one seek for the latest date, one PK seek per code.
  assert.deepEqual([...new Set(universeReads.map((sql) => plan(after, sql)))], [
    'SEARCH canonical_market_daily USING INDEX idx_canonical_market_date_stock (date>? AND date<?)',
    'SEARCH canonical_market_daily USING COVERING INDEX sqlite_autoindex_canonical_market_daily_1 (stock_id=? AND date>? AND date<?)',
  ])
})

test('halts are tracked only for traded codes: expired warrants and delisted stocks close, a halted stock stays', async () => {
  const { db, env } = marketFixture()
  const price = db.prepare(`INSERT INTO canonical_market_daily (stock_id, date, close, volume, source, lineage_json, as_of_date)
    VALUES (?, ?, ?, ?, 'finlab.price', '{}', ?)`)
  for (const date of ['2026-11-27', '2026-11-30', '2026-12-01', '2026-12-02']) {
    price.run('2330', date, null, 0, date) // halted since 11/20: FinLab keeps a null-close row
    price.run('2317', date, 200, 1000, date)
  }
  price.run('1101', '2026-08-03', 30, 1000, '2026-08-03') // delisted in August: no row since
  const halt = db.prepare(`INSERT INTO canonical_trading_restrictions
    (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, lineage_json, active)
    VALUES (?, 'halted', 'LISTED', ?, NULL, 'official.twse_halt', ?, '{}', 1)`)
  halt.run('033926', '2019-07-30', '2019-07-30') // expired warrant, never resumed (TWTAWU 10-year list)
  halt.run('1101', '2026-06-01', '2026-06-01')
  halt.run('2330', '2026-11-20', '2026-11-20')
  const twse = json('twse-twtawu-20251203-20261203.json') as { data: unknown[][] }
  const twseBody = { ...twse, data: [...twse.data, [400, '2330', '台積電', '115/11/20', '8:00', '', '']] }
  const urls: string[] = []
  const counts = await withOfficialFetch((url) => {
    urls.push(url)
    return url.includes('afterTrading/TWTAWU') ? Response.json(twseBody) : null
  }, () => refreshOfficialTradingRestrictions(env, '2026-12-03'))

  assert.equal(counts['official.twse_halt'], 1, 'open warrant halts 040421/044197/044284 are not tracked')
  assert.ok(urls.some((url) => /TWTAWU\?response=json&startDate=20251203&endDate=20261203$/.test(url)),
    'the 2019 warrant halt no longer stretches the query window')
  const rows = Object.fromEntries((db.prepare(`SELECT symbol, end_date, active FROM canonical_trading_restrictions
    WHERE source = 'official.twse_halt'`).all() as any[]).map((row) => [row.symbol, [row.end_date, row.active]]))
  assert.deepEqual(rows, {
    '033926': ['2026-12-02', 0],
    '1101': ['2026-12-02', 0],
    '2330': [null, 1],
  })
  const buckets = await loadTradingRestrictionBuckets(env, '2026-12-03', { evidenceMode: 'historical_replay' })
  assert.ok(buckets.hardBlockedSymbols.has('2330'), 'a halted common stock stays blocked')
  for (const symbol of ['033926', '040421', '1101']) assert.ok(!buckets.hardBlockedSymbols.has(symbol))
})

test('source failures page the operator once per trade date and source', async () => {
  const { env, kv } = marketFixture({ DISCORD_WEBHOOK_URL: 'https://discord.fixture.invalid/hook' })
  const posts: string[] = []
  const failing = (url: string) => url.includes('tpex_') ? new Response('upstream', { status: 503 }) : null
  const run = async (tradeDate: string, override = failing) => {
    const original = globalThis.fetch
    const error = await withOfficialFetch(override, () => refreshOfficialTradingRestrictions(env, tradeDate)).catch((e) => e)
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      posts.push(JSON.parse(String(init?.body)).content)
      return new Response(null, { status: 204 })
    }) as typeof fetch
    try { await alertOfficialRestrictionFailures(env, tradeDate, error) } finally { globalThis.fetch = original }
  }
  await run('2026-12-03')
  assert.equal(posts.length, 1, 'one alert for the three failed TPEX sources')
  assert.match(posts[0], /official-trading-restrictions.*trade_date=2026-12-03.*official\.tpex_punish \(official_source_failed:official\.tpex_punish:http_503\).*official\.tpex_notice.*official\.tpex_halt/)
  assert.equal(JSON.parse(kv.get('operator-alert:official-restrictions:2026-12-03:official.tpex_punish')!).state, 'sent')

  await run('2026-12-03') // Wave2 after the readiness refresh: same date, same sources
  assert.equal(posts.length, 1, 'no second alert for the same date and sources')

  await run('2026-12-03', (url) => url.includes('tpex_') || url.includes('TWTAWU') ? new Response('upstream', { status: 503 }) : null)
  assert.equal(posts.length, 2)
  assert.match(posts[1], /official\.twse_halt/)
  assert.doesNotMatch(posts[1], /tpex/, 'only the newly failed source')

  await run('2026-12-04')
  assert.equal(posts.length, 3, 'a new trade date alerts again')
})

test('fresh paper-benchmark rows alone are a price-data gap: every halt stays tracked', async () => {
  const { db, env } = marketFixture()
  const price = db.prepare(`INSERT INTO canonical_market_daily (stock_id, date, close, volume, source, lineage_json, as_of_date)
    VALUES (?, ?, ?, ?, ?, '{}', ?)`)
  price.run('2317', '2026-10-30', 200, 1000, 'finlab.price', '2026-10-30') // FinLab price stopped in October
  for (const date of ['2026-12-01', '2026-12-02']) price.run('0050', date, 180, 1000, 'finlab.price.paper_benchmark', date)
  db.prepare(`INSERT INTO canonical_trading_restrictions
    (symbol, restriction_type, market_segment, start_date, end_date, source, source_date, lineage_json, active)
    VALUES ('033926', 'halted', 'LISTED', '2019-07-30', NULL, 'official.twse_halt', '2019-07-30', '{}', 1)`).run()
  const urls: string[] = []
  const counts = await withOfficialFetch((url) => { urls.push(url); return null },
    () => refreshOfficialTradingRestrictions(env, '2026-12-03'))
  assert.equal(counts['official.twse_halt'], 3, 'halts are not judged untraded on benchmark rows')
  const open = db.prepare(`SELECT symbol FROM canonical_trading_restrictions
    WHERE source = 'official.twse_halt' AND active = 1 AND end_date IS NULL ORDER BY symbol`).all().map((row: any) => row.symbol)
  assert.deepEqual(open, ['033926', '040421', '044197', '044284'], 'nothing is closed as untraded during the gap')
  assert.ok(urls.some((url) => /TWTAWU\?response=json&startDate=20231203&endDate=20261203$/.test(url)), 'window capped at 1096 days')
})

test('official KV fallback list keys use 14-day TTL while status and checked_at keep short TTLs', async () => {
  const { env, kvTtls } = marketFixture()
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-03'))
  for (const key of [
    'market:punished_stocks',
    'market:attention_stocks',
    'market:tpex_punished_stocks',
    'market:tpex_attention_stocks',
  ]) {
    assert.equal(kvTtls.get(key), OFFICIAL_KV_LIST_TTL_SECONDS, `${key} must use OFFICIAL_KV_LIST_TTL_SECONDS`)
    assert.ok((kvTtls.get(key) ?? 0) >= 10 * 86400, `${key} TTL must be at least 10 days`)
  }
  assert.equal(kvTtls.get('market:trading_restrictions:refresh_status'), 86400)
  assert.equal(kvTtls.get('market:trading_restrictions:checked_at'), 86400)
  assert.equal(kvTtls.get('market:restricted_execution_checked_at'), 3600)
})

test('Friday KV list survives weekend to Monday 09:30 when D1 fails, filtering expired end_date entries', async () => {
  const { env, advanceKvClock } = marketFixture()
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-04'))
  // Friday 18:10 -> Monday 09:30 (~2d 15h = 226,800s)
  advanceKvClock(2 * 86400 + 15 * 3600)
  const failingD1Env = {
    ...env,
    DB: {
      prepare() { throw new Error('d1 unavailable') },
    },
  } as any
  const buckets = await loadTradingRestrictionBuckets(failingD1Env, '2026-12-07', { refreshOfficialIfStale: false })
  // 3691 (TPEX 12/03-12/09) and 3653 (TWSE 12/03-12/09) remain blocked on Monday 12/07
  assert.ok(buckets.hardBlockedSymbols.has('3691'), 'TPEX disposition 3691 covering 12/07 must remain hard-blocked via KV fallback')
  assert.ok(buckets.hardBlockedSymbols.has('3653'), 'TWSE disposition 3653 covering 12/07 must remain hard-blocked via KV fallback')
  // 5013 (TPEX 11/30-12/04, present in Friday KV) and 7827 (TWSE 11/27-12/03) ended before 12/07
  assert.ok(!buckets.hardBlockedSymbols.has('5013'), 'TPEX disposition 5013 ended 12/04 must be filtered out on 12/07')
  assert.ok(!buckets.hardBlockedSymbols.has('7827'), 'TWSE disposition 7827 ended 12/03 must not be blocked on 12/07')
  assert.equal(buckets.evidenceStatus.completeness, 'DEGRADED_KV_FALLBACK')
})

test('KV list dates are per list: a halt-only refresh does not date the disposition lists, and Friday dates survive the weekend', async () => {
  const { env, advanceKvClock } = marketFixture()
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-04'))
  advanceKvClock(2 * 86400 + 15 * 3600)
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-07', {
    sources: ['official.twse_halt', 'official.tpex_halt'] }))
  assert.equal((await evaluateKvRestrictionFallbackFreshness(env.KV, '2026-12-04')).snapshotDate, '2026-12-04')
  assert.equal((await evaluateKvRestrictionFallbackFreshness(env.KV, '2026-12-04')).valid, true)
  assert.equal((await evaluateKvRestrictionFallbackFreshness(env.KV, '2026-12-07')).valid, false)
  await withOfficialFetch(() => null, () => refreshOfficialTradingRestrictions(env, '2026-12-07', { sources: ['official.tpex_punish'] }))
  assert.equal((await evaluateKvRestrictionFallbackFreshness(env.KV, '2026-12-07')).valid, false, 'the older board decides')
})

test('official KV list survives a 10-day Lunar New Year closure when D1 fails', async () => {
  const { env, advanceKvClock } = marketFixture()
  const tpexRows = (json('tpex-disposal-20261203.json') as Array<Record<string, string>>).map((row) =>
    row.SecuritiesCompanyCode === '3691' ? { ...row, DispositionPeriod: '1151203~1151218' } : row,
  )
  await withOfficialFetch(
    (url) => url.includes('tpex_disposal_information') ? Response.json(tpexRows) : null,
    () => refreshOfficialTradingRestrictions(env, '2026-12-04'),
  )
  advanceKvClock(10 * 86400)
  const failingD1Env = {
    ...env,
    DB: {
      prepare() { throw new Error('d1 unavailable') },
    },
  } as any
  const buckets = await loadTradingRestrictionBuckets(failingD1Env, '2026-12-14', { refreshOfficialIfStale: false })
  assert.ok(buckets.hardBlockedSymbols.has('3691'), 'disposition covering 12/14 must stay hard-blocked 10 days after last refresh')
  assert.ok(!buckets.hardBlockedSymbols.has('3653'), 'disposition ended 12/09 must be filtered out on 12/14')
  assert.equal(buckets.evidenceStatus.completeness, 'DEGRADED_KV_FALLBACK')
})
