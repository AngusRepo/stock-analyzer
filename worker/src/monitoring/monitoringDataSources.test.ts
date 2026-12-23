import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import { createMonitoringHandler, OPB_TTL_S } from './index'
import { QUALITY_TAIL_IDS, expectedRevenueMonth, foldFinlab, qualityStatus, singleSource, tradingDaysBack, tradingLag } from './dataSources'
import { day, domainDdl, insertRows, startFixture, tableScans, tempSorts, weekdays, type Fixture } from './monitoringFixture.testSupport'
import { toSingleLineExecSql } from '../lib/sqliteTestHarness.testSupport'
import type { ExecutedQuery } from './readOnlyD1'
import { accessHeaders, accessKeys, TEST_AUD, TEST_TEAM, TEST_TOKEN } from './monitoringAuth.testSupport'

// Fri 2026-11-27 09:00 TW: FinLab (22:45) and the screener (23:30) last finished Thu 11/26.
const NOW = Date.parse('2026-11-27T01:00:00Z')
const X = '2026-11-26'
const TABLES: Record<string, { binding: string; tables: string[] }> = {
  market: { binding: 'MARKET_DB', tables: ['concept_buzz', 'news', 'theme_signals', 'canonical_chip_daily', 'canonical_revenue_monthly'] },
  ops: { binding: 'OPS_DB', tables: ['finlab_backfill_runs', 'gap_fill_candidates', 'source_diff_report'] },
}
const STOCKS = Array.from({ length: 100 }, (_, i) => String(2300 + i))

let fx: Fixture
const queries: ExecutedQuery[] = []
let env: any
let keys: Awaited<ReturnType<typeof accessKeys>>

const quality = (source: string, dataset: string, asOf: string, freshness: string, extra: Record<string, unknown> = {}) => ({
  source, dataset, as_of_date: asOf, freshness_status: freshness, missing_rate: 0, duplicate_rate: 0, latest_materialization: `${asOf}T14:55:08Z`,
  metrics_json: '{}', ...extra })

async function seed() {
  const market = fx.raw.MARKET_DB
  const ops = fx.raw.OPS_DB
  // concept_buzz: PTT rows on the three trading days up to X.
  await insertRows(market, 'concept_buzz', weekdays(X, 3).flatMap((date) => Array.from({ length: 50 }, (_, i) => ({ date, concept: `c${i}`, source: 'ptt' }))))
  // news in UTC ISO as news.ts writes it: the newest is 05-18 17:30 UTC = 05-19 01:30 TW.
  await insertRows(market, 'news', [{ stock_id: 2317, title: 't', url: 'u2', published_at: '2026-05-18T01:00:00.000Z' },
    { stock_id: 2330, title: 't', url: 'u1', published_at: '2026-05-18T17:30:00.000Z' }])
  await insertRows(market, 'theme_signals', Array.from({ length: 30 }, (_, i) => ({ date: X, concept: `t${i}`, source: 'finlab_taxonomy', score: i, generated_at: `${X}T15:00:00Z` })))
  // Quality: 200 older rows first (outside the tail), then 11/25 and 11/26.
  const old = Array.from({ length: 200 }, (_, i) => quality('finlab', `old_${i}`, '2026-10-01', 'fail', { missing_rate: 1 }))
  const finlab = (asOf: string) => [
    quality('finlab', 'daily_price', asOf, 'ok'),
    quality('finlab', 'chip_diversity', asOf, 'ok', { missing_rate: 0.2 }),
    quality('finlab', 'regime_context', asOf, 'degraded_partial', { missing_rate: 0.1, duplicate_rate: 0.05 }),
    // A future period date in latest_materialization: OBS's string max picked this row.
    quality('finlab', 'tw_monetary_aggregates', asOf, 'ok', { latest_materialization: '2026-11-30' }),
  ]
  await insertRows(market, 'source_quality_metrics', [...old, ...finlab('2026-11-25'), ...finlab(X),
    quality('official_rss', 'official_event_evidence', X, 'present', { metrics_json: JSON.stringify({ root_cause: 'ok', rows: 12 }) }),
    quality('company_ir_rss', 'company_first_party_feed', X, 'disabled_pending_allowlist', { missing_rate: 1,
      metrics_json: JSON.stringify({ root_cause: 'disabled_pending_allowlist', rows: 0 }) }),
    quality('gdelt_events', 'global_event_pressure', X, 'degraded_context_only', { missing_rate: 0.5,
      metrics_json: JSON.stringify({ root_cause: 'formal_shadow_fetch_failed', rows: 1 }) })])
  // Canonical: market through X, chip one day behind, revenue monthly.
  const daily = (date: string) => STOCKS.map((stock_id) => ({ stock_id, date, source: 'finlab', lineage_json: '{}', as_of_date: date }))
  await insertRows(market, 'canonical_market_daily', [...daily(day(X, -1)), ...daily(X)])
  await insertRows(market, 'canonical_chip_daily', [...daily(day(X, -2)), ...daily(day(X, -1))])
  // revenue_month is the publication month: '2026-11' is October revenue, published by 11/10.
  await insertRows(market, 'canonical_revenue_monthly', [...STOCKS.map((stock_id) => ({ stock_id, revenue_month: '2026-10', source: 'finlab', lineage_json: '{}', as_of_date: '2026-10-10' })),
    ...STOCKS.slice(0, 80).map((stock_id) => ({ stock_id, revenue_month: '2026-11', source: 'finlab', lineage_json: '{}', as_of_date: '2026-11-10' }))])
  // Two backfill runs; only the newest one is read.
  await insertRows(ops, 'finlab_backfill_runs', [
    { run_id: 'run-a', generated_at: '2026-11-25T15:00:00Z', dataset_count: 9, finlab_rows: 100, gap_fill_rows: 50, value_conflicts: 4, checksum: 'a', status: 'ready' },
    { run_id: 'run-b', generated_at: '2026-11-26T15:00:00Z', dataset_count: 9, finlab_rows: 120, gap_fill_rows: 5, value_conflicts: 1, checksum: 'b', status: 'ready' }])
  const candidate = (run_id: string, decision: string, i: number) => ({ run_id, dataset_lane: `lane${i % 3}`, canonical_table: 'canonical_market_daily',
    stock_id: String(2300 + i), date: X, field: 'close', lineage_json: '{}', decision })
  await insertRows(ops, 'gap_fill_candidates', [...Array.from({ length: 50 }, (_, i) => candidate('run-a', 'candidate', i)),
    ...[0, 1, 2].map((i) => candidate('run-b', 'candidate', i)), ...[3, 4].map((i) => candidate('run-b', 'quarantine', i))])
  const diff = (run_id: string, lane: string, missing: number, conflicts: number) => ({ run_id, dataset_lane: lane, generated_at: X, missing_in_stockvision: missing,
    value_conflicts: conflicts, report_json: '{}', checksum: lane })
  // run-b's third lane has no StockVision counterpart: its zeros are flagged unobserved.
  await insertRows(ops, 'source_diff_report', [diff('run-a', 'p', 99, 9), diff('run-b', 'p', 5, 1), diff('run-b', 'c', 7, 0),
    { ...diff('run-b', 'r', 0, 0), report_json: JSON.stringify({ summary: { stockvision_observed: false } }) }])
}

/** Serves only memo entries, so every request misses the route cache and the memo is what is measured. */
function memoOnlyCache() {
  const store = new Map<string, Response>()
  return {
    match: async (request: RequestInfo) => {
      const url = typeof request === 'string' ? request : request.url
      return url.includes('/__memo/') ? store.get(url)?.clone() : undefined
    },
    put: async (request: RequestInfo, response: Response) => {
      const url = typeof request === 'string' ? request : request.url
      if (url.includes('/__memo/')) store.set(url, response.clone())
    },
  } as unknown as Pick<Cache, 'match' | 'put'>
}

async function call(cache: Pick<Cache, 'match' | 'put'> | null = null, nowMs = NOW) {
  const start = queries.length
  const handler = createMonitoringHandler({ now: () => nowMs, fetch: keys.fetcher, cache, onQuery: (query) => queries.push(query) })
  const response = await handler(new Request('https://monitoring.test/v1/data-quality/sources', { headers: await accessHeaders(keys, nowMs) }), env)
  const body = await response.json() as any
  assert.equal(response.status, 200, JSON.stringify(body))
  assert.equal(body.cache_ttl_s, OPB_TTL_S)
  assert.equal(body.rows_read, queries.slice(start).reduce((sum, q) => sum + q.rowsRead, 0))
  return { body, queries: queries.slice(start) }
}

before(async () => {
  fx = await startFixture()
  for (const [domain, { binding, tables }] of Object.entries(TABLES)) {
    const ddl = toSingleLineExecSql(domainDdl(domain, tables))
    if (ddl) await fx.raw[binding].exec(`${ddl};`)
  }
  await seed()
  keys = await accessKeys()
  env = { ...fx.env, ACCESS_TEAM_DOMAIN: TEST_TEAM, ACCESS_AUD: TEST_AUD, MONITORING_READ_TOKEN: TEST_TOKEN }
})

after(async () => { await fx?.mf.dispose() })

test('/v1/data-quality/sources: each source where it is stored, finlab folded to its worst dataset', async () => {
  const { body } = await call()
  assert.equal(body.finlab_target_date, X)
  assert.equal(body.screener_target_date, X)
  const by = Object.fromEntries(body.rows.map((row: any) => [row.source, row]))
  assert.deepEqual(body.rows.map((row: any) => row.source), ['ptt', 'anue', 'd1_news', 'finlab', 'official_rss', 'company_ir_rss', 'gdelt_events'])
  assert.deepEqual([by.ptt.status, by.ptt.rows, by.ptt.latest_date, by.ptt.lag_trading_days], ['ok', 50, X, 0])
  assert.deepEqual([by.anue.status, by.anue.reason], ['off', 'not_persisted'])
  assert.deepEqual([by.d1_news.status, by.d1_news.latest_date, by.d1_news.lag_trading_days], ['fail', '2026-05-19', 5])
  // Worst status first (degraded), not the largest missing rate or the future-dated row; the rates are the day's maxima.
  assert.deepEqual([by.finlab.status, by.finlab.dataset, by.finlab.rows, by.finlab.latest_date, by.finlab.missing_rate, by.finlab.duplicate_rate],
    ['warn', 'regime_context', 4, X, 0.2, 0.05])
  assert.deepEqual([by.official_rss.status, by.official_rss.rows, by.official_rss.reason], ['ok', 12, 'present'])
  assert.deepEqual([by.company_ir_rss.status, by.company_ir_rss.reason], ['off', 'disabled_pending_allowlist'])
  assert.deepEqual([by.gdelt_events.status, by.gdelt_events.missing_rate, by.gdelt_events.reason], ['warn', 0.5, 'formal_shadow_fetch_failed'])
  assert.equal(body.status, undefined, 'no roll-up: d1_news would keep it red forever')
  assert.equal(body.expected_revenue_month, '2026-11')
  assert.deepEqual(body.canonical.map((row: any) => [row.table, row.latest_date, row.rows_on_latest, row.status]), [
    ['canonical_market_daily', X, 100, 'ok'], ['canonical_chip_daily', day(X, -1), 100, 'warn'], ['canonical_revenue_monthly', '2026-11', 80, 'ok']])
  assert.deepEqual(body.theme_signals, { latest_date: X, rows_on_latest: 30, lag_trading_days: 0, status: 'ok' })
  assert.deepEqual(body.gap_fill, { run_id: 'run-b', generated_at: '2026-11-26T15:00:00.000Z', status: 'ready', dataset_count: 9, finlab_rows: 120,
    gap_fill_rows: 5, value_conflicts: 1, candidates_total: 5, candidates: 3, quarantined: 2, diff_lanes: 3, diff_unobserved_lanes: 1, diff_missing_in_stockvision: 12, diff_value_conflicts: 1 })
})

test('/v1/data-quality/sources: every query is an index or primary-key seek without a temp B-tree', async () => {
  const { body, queries: run } = await call()
  for (const query of run) {
    const label = `${query.db}: ${query.sql.replace(/\s+/g, ' ')}`
    assert.deepEqual(await tableScans(fx.raw[query.db], query), [], label)
    assert.deepEqual(await tempSorts(fx.raw[query.db], query), [], label)
  }
  // Tail of QUALITY_TAIL_IDS quality rows plus the per-date counts (100 + 100 + 80 + 50 + 30) and the run reads.
  assert.ok(body.rows_read <= QUALITY_TAIL_IDS + 400 + 40, `rows_read=${body.rows_read}`)
})

test('/v1/data-quality/sources: the counts re-run only after an insert', async () => {
  const cache = memoOnlyCache()
  const cold = await call(cache)
  const warm = await call(cache)
  const counts = (run: ExecutedQuery[]) => run.filter((query) => /COUNT\(\*\) AS n FROM/.test(query.sql)).length
  assert.equal(counts(cold.queries), 5)
  assert.equal(counts(warm.queries), 0)
  assert.ok(warm.body.rows_read < cold.body.rows_read - 300, `warm ${warm.body.rows_read} cold ${cold.body.rows_read}`)
  assert.deepEqual(warm.body.canonical, cold.body.canonical)
  await insertRows(fx.raw.MARKET_DB, 'concept_buzz', [{ date: day(X, 1), concept: 'new', source: 'ptt' }])
  const after = await call(cache, Date.parse('2026-11-28T01:00:00Z'))
  assert.equal(counts(after.queries), 1, 'only concept_buzz changed')
  assert.equal(after.body.rows.find((row: any) => row.source === 'ptt').rows, 1)
})

const row = (source: string, asOf: string, freshness = 'ok') => ({ id: 1, source, dataset: 'd', as_of_date: asOf, freshness_status: freshness,
  missing_rate: 0, duplicate_rate: 0, latest_materialization: null, metrics_json: '{}' })
// Thu 11/26 back: Wed, Tue, Mon, Fri 11/20.
const CAL = ['2026-11-26', '2026-11-25', '2026-11-24', '2026-11-23', '2026-11-20']

test('qualityStatus and foldFinlab: unknown states are warn; no FinLab rows in the tail is a failure', () => {
  assert.deepEqual(['ok', 'present', 'disabled_x', 'missing', 'something_new'].map(qualityStatus), ['ok', 'ok', 'off', 'fail', 'warn'])
  const none = foldFinlab([], CAL)
  assert.equal(none.status, 'fail')
  assert.equal(none.reason, 'no_recent_quality_rows')
  // On time by its own status but a trading day late against the target: warn.
  const late = foldFinlab([row('finlab', day(X, -1))], CAL)
  assert.deepEqual([late.status, late.lag_trading_days], ['warn', 1])
})

test('tradingLag counts trading days: a Monday or post-holiday miss is one day late, not three', async () => {
  // Mon 11/30 target, Fri 11/27 data: one trading day.
  const monday = ['2026-11-30', '2026-11-27', '2026-11-26']
  assert.deepEqual(tradingLag('2026-11-27', monday), { status: 'warn', lag_trading_days: 1 })
  assert.deepEqual(tradingLag('2026-11-28', monday), { status: 'warn', lag_trading_days: 1 }, 'a weekend date counts as the Friday')
  assert.deepEqual(tradingLag('2026-11-30', monday), { status: 'ok', lag_trading_days: 0 })
  assert.deepEqual(tradingLag('2026-12-01', monday), { status: 'ok', lag_trading_days: 0 })
  assert.deepEqual(tradingLag('2026-11-26', monday), { status: 'fail', lag_trading_days: 2 })
  assert.deepEqual(tradingLag('2026-05-19', monday), { status: 'fail', lag_trading_days: 3 }, 'older than the calendar: its length')
  assert.deepEqual(tradingLag(null, monday), { status: 'fail', lag_trading_days: null })
  // Holiday Wed 11/25 and the weekend are skipped.
  const kv = { get: async (key: string) => (key === 'holiday:2026-11-25' ? '1' : null) } as unknown as KVNamespace
  assert.deepEqual(await tradingDaysBack(kv, '2026-11-30', 4), ['2026-11-30', '2026-11-27', '2026-11-26', '2026-11-24'])
})

test('singleSource: a stopped writer turns amber then red; a disabled source stays off', () => {
  assert.deepEqual([singleSource([row('official_rss', X, 'present')], 'official_rss', CAL).status], ['ok'])
  const stale = singleSource([row('official_rss', '2026-11-25', 'present')], 'official_rss', CAL)
  assert.deepEqual([stale.status, stale.lag_trading_days], ['warn', 1])
  assert.equal(singleSource([row('official_rss', '2026-11-23', 'present')], 'official_rss', CAL).status, 'fail')
  assert.equal(singleSource([row('company_ir_rss', '2026-11-20', 'disabled_pending_allowlist')], 'company_ir_rss', CAL).status, 'off')
})

test('expectedRevenueMonth: the publication month, due by the 10th', () => {
  assert.deepEqual(['2026-11-29', '2026-11-10', '2026-11-11', '2026-01-05'].map(expectedRevenueMonth), ['2026-11', '2026-10', '2026-11', '2025-12'])
})
