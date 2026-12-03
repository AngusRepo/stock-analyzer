import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { DatabaseSync } from 'node:sqlite'
import { evaluateOrRangeAudit, runPaperOrRangeAudit, type OrRangeAuditRow } from './paperOrRangeAudit'

const DATE = '2026-12-02'
const row = (symbol: string, patch: Partial<OrRangeAuditRow> = {}): OrRangeAuditRow => ({ symbol, or_high: 54.3, or_low: 53.5,
  source: 'streaming_start_label', revisions_json: '[]', subscribed_at: '2026-12-02T08:55:01.000+08:00', ...patch })
const daily = (stock_id: string, open: number, high: number, low: number, source = 'finlab.price') => ({ stock_id, open, high, low, source })

test('a consistent latch passes', () => {
  const r = evaluateOrRangeAudit(DATE, [row('8932')], [daily('8932', 54.3, 54.3, 53.1)])
  assert.equal(r.ok, true)
  assert.equal(r.summary, 'paper_or_range_audit date=2026-12-02 rows=1 violations=0 revised=0 late_subscription=0 missing_daily=0')
})

test('12/02 8932: an ORH of 54 below the 54.3 open fails', () => {
  const r = evaluateOrRangeAudit(DATE, [row('8932', { or_high: 54 })], [daily('8932', 54.3, 54.3, 53.1)])
  assert.equal(r.ok, false)
  assert.match(r.summary, /violations=1/); assert.match(r.summary, /8932:orh_below_open\(54<54\.3\)/)
})

test('ORL above the open, ORH above the high and a missing daily bar are violations', () => {
  const r = evaluateOrRangeAudit(DATE, [row('1101', { or_high: 55, or_low: 54.5 }), row('2330')],
    [daily('1101', 54, 54.8, 53), daily('1101', 1, 1, 1, 'other.source')])
  assert.equal(r.ok, false)
  assert.match(r.summary, /1101:orh_above_high\(55>54\.8\),orl_above_open\(54\.5>54\)/, 'finlab.price is preferred over another source')
  assert.match(r.summary, /2330:daily_missing/); assert.match(r.summary, /missing_daily=1/)
})

test('late or unknown subscriptions and revisions are flagged', () => {
  const revisions = JSON.stringify([{ at_ms: 1, kind: 'widened', from: { h: 54, l: 53.5, source: 's' }, to: { h: 54.3, l: 53.5, source: 'r' } }])
  const r = evaluateOrRangeAudit(DATE, [
    row('9958', { subscribed_at: '2026-12-02T09:00:24.000+08:00' }),
    row('2543', { subscribed_at: null }),
    row('8932', { revisions_json: revisions }),
  ], ['9958', '2543', '8932'].map(s => daily(s, 54, 54.5, 53)))
  assert.equal(r.ok, false)
  assert.match(r.summary, /late_subscription=2/); assert.match(r.summary, /revised=1/)
  assert.match(r.summary, /9958:late_subscription\(2026-12-02T09:00:24\.000\+08:00\)/)
  assert.match(r.summary, /2543:subscription_unknown/); assert.match(r.summary, /8932:revised\(1:widened\)/)
  assert.equal(evaluateOrRangeAudit(DATE, [row('9958', { subscribed_at: '2026-12-02T09:00:00.000+08:00' })], [daily('9958', 54, 54.5, 53)]).ok, true,
    'a subscription exactly at 09:00:00 is not late')
})

test('subscription time is only checked for a streaming-sourced latch', () => {
  const r = evaluateOrRangeAudit(DATE, [row('9958', { source: 'research_end_label_normalized', subscribed_at: null })], [daily('9958', 54.3, 54.5, 53)])
  assert.equal(r.ok, true, 'a research-sourced latch does not depend on the Tick subscription')
})

test('a missing daily bar is daily-not-ready, not a range violation', () => {
  const r = evaluateOrRangeAudit(DATE, [row('8932')], [])
  assert.equal(r.ok, false); assert.equal(r.dailyNotReady, true)
  assert.match(r.summary, /violations=0 .*missing_daily=1/)
  const mixed = evaluateOrRangeAudit(DATE, [row('8932'), row('9958', { or_high: 54 })], [daily('9958', 54.3, 54.5, 53)])
  assert.equal(mixed.dailyNotReady, false, 'a real violation is reported as such even when another bar is missing')
})

function sqliteD1(files: string[], sqls: string[]) {
  const sql = new DatabaseSync(':memory:')
  for (const file of files) sql.exec(fs.readFileSync(new URL(file, import.meta.url), 'utf8'))
  const statement = (query: string, args: unknown[] = []): any => ({
    bind: (...values: unknown[]) => statement(query, values),
    all: async () => { sqls.push(query); return { success: true, results: sql.prepare(query).all(...(args as any[])) } },
  })
  return { sql, db: { prepare: statement } as unknown as D1Database }
}

test('runPaperOrRangeAudit reads by index only and throws on a finding', async () => {
  const sqls: string[] = []
  const paper = sqliteD1(['../../domain-migrations/paper/0013_or_range.sql'], sqls)
  const market = sqliteD1(['../../domain-migrations/market/0001_market_baseline.sql', '../../domain-migrations/market/0002_runtime_owned_tables.sql'], sqls)
  paper.sql.prepare(`INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms,subscribed_at)
    VALUES(1,?,?,?,?,?,?,?)`).run(DATE, '8932', 54, 53.5, 'streaming_start_label', 1, '2026-12-02T09:00:24.000+08:00')
  market.sql.prepare(`INSERT INTO canonical_market_daily(stock_id,date,open,high,low,close,source,lineage_json,as_of_date)
    VALUES(?,?,?,?,?,?,?,?,?)`).run('8932', DATE, 54.3, 54.3, 53.1, 53.8, 'finlab.price', '{}', DATE)
  const env = { DB: market.db, PAPER_DB: paper.db, MARKET_DB: market.db, MULTI_D1_ACTIVE_DOMAINS: 'market,paper', MULTI_D1_STRICT: 'true' } as any
  await assert.rejects(runPaperOrRangeAudit(env, { date: DATE }), /orh_below_open.*late_subscription/)
  paper.sql.exec(`UPDATE paper_or_range_v1 SET or_high=54.3, subscribed_at='2026-12-02T08:55:01.000+08:00'`)
  assert.match(await runPaperOrRangeAudit(env, { date: DATE }), /rows=1 violations=0/)
  // Missing daily data fails with its own wording.
  paper.sql.prepare(`INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) VALUES(1,'2026-11-30','8932',54,53,'research_end_label_normalized',1)`).run()
  await assert.rejects(runPaperOrRangeAudit(env, { date: '2026-11-30' }), /^Error: paper_or_range_audit_daily_not_ready canonical daily bars not yet available/)
  // More than 90 symbols are read in IN-list chunks of at most 90 parameters.
  const many = Array.from({ length: 95 }, (_, i) => String(1000 + i))
  for (const symbol of many) {
    paper.sql.prepare(`INSERT INTO paper_or_range_v1(account_id,trade_date,symbol,or_high,or_low,source,latched_ms) VALUES(1,'2026-11-27',?,10,9,'research_end_label_normalized',1)`).run(symbol)
    market.sql.prepare(`INSERT INTO canonical_market_daily(stock_id,date,open,high,low,close,source,lineage_json,as_of_date) VALUES(?,'2026-11-27',10,10.5,9,10,'finlab.price','{}','2026-11-27')`).run(symbol)
  }
  const before = sqls.length
  assert.match(await runPaperOrRangeAudit(env, { date: '2026-11-27' }), /rows=95 violations=0/)
  const inLists = sqls.slice(before).filter(q => q.includes('canonical_market_daily')).map(q => (q.match(/\?/g) ?? []).length - 1)
  assert.deepEqual(inLists, [90, 5])
  assert.equal(await runPaperOrRangeAudit(env, { date: '2026-12-01' }), 'paper_or_range_audit date=2026-12-01 rows=0 violations=0 revised=0 late_subscription=0 missing_daily=0')
  // No table scans: every query must SEARCH an index (D1 read-cost rule).
  for (const query of new Set(sqls)) {
    const db = query.includes('paper_or_range_v1') ? paper.sql : market.sql
    const args = query.includes('paper_or_range_v1') ? [1, DATE] : [DATE, ...Array((query.match(/\?/g) ?? []).length - 1).fill('8932')]
    const plan = db.prepare('EXPLAIN QUERY PLAN ' + query).all(...args).map((r: any) => String(r.detail))
    assert.ok(plan.every(d => !/^SCAN /.test(d)), `${query}\n${plan.join('\n')}`)
    assert.ok(plan.some(d => /^SEARCH /.test(d)), plan.join('\n'))
  }
})

test('scheduler Chinese text tells missing daily data apart from a bad range', async () => {
  const { schedulerLastErrorZh } = await import('./schedulerSummaryZh')
  const head = 'paper_or_range_audit date=2026-12-02 rows=1 violations=0 revised=0 late_subscription=0 missing_daily=1 | 8932:daily_missing'
  const notReady = schedulerLastErrorZh('paper-or-range-audit', 'Error: paper_or_range_audit_daily_not_ready canonical daily bars not yet available | ' + head)
  assert.match(notReady ?? '', /2026-12-02 的日 K 尚未到位（1 檔）/)
  const bad = schedulerLastErrorZh('paper-or-range-audit', 'Error: paper_or_range_audit date=2026-12-02 rows=1 violations=1 revised=0 late_subscription=0 missing_daily=0 | 8932:orh_below_open(54<54.3)')
  assert.match(bad ?? '', /開盤區間檢查發現問題.*1 檔超出日 K 範圍.*涉及 8932/)
})
