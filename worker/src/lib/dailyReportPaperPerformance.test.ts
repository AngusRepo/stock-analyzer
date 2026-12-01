import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { loadPaperReportPerformance } from './dailyReport'

// DAILYREPORT-PAPER-COLS: the report read cumulative_return/daily_return/max_drawdown/trade_count, which
// paper_daily_snapshots never had; the error was swallowed and the Paper block never rendered.
function paperDb() {
  const sqlite = new DatabaseSync(':memory:')
  const dir = new URL('../../domain-migrations/paper/', import.meta.url)
  for (const file of readdirSync(dir).filter(name => name.endsWith('.sql')).sort()) {
    sqlite.exec(readFileSync(new URL(file, dir), 'utf8'))
  }
  const sql: string[] = []
  const db = { prepare(text: string) {
    sql.push(text)
    let args: unknown[] = []
    const statement = {
      bind(...values: unknown[]) { args = values; return statement },
      async first() { return sqlite.prepare(text).get(...(args as any[])) ?? null },
      async all() { return { results: sqlite.prepare(text).all(...(args as any[])), success: true } },
    }
    return statement
  } } as unknown as D1Database
  return { sqlite, db, sql }
}

function seed(sqlite: DatabaseSync) {
  sqlite.prepare(`INSERT INTO paper_accounts(id, name, initial_cash, cash) VALUES (1, 'main', 1000000, 0)`).run()
  const snap = sqlite.prepare(`INSERT INTO paper_daily_snapshots
    (account_id, date, cash, positions_value, total_value, pnl, pnl_pct, max_drawdown_to_date, sharpe_30d)
    VALUES (?, ?, 0, 0, ?, ?, ?, ?, ?)`)
  snap.run(1, '2026-11-26', 1_040_000, 40_000, 4, 0.02, 1.1)
  snap.run(1, '2026-11-27', 1_050_400, 50_400, 5.04, 0.03, 1.25)
  const order = sqlite.prepare(`INSERT INTO paper_orders(account_id, symbol, side, shares, price, total_cost, created_at)
    VALUES (1, '2330', 'buy', 1000, 100, 100000, ?)`)
  order.run('2026-11-26 15:59:59') // TW 11/26 23:59:59
  order.run('2026-11-26 16:00:00') // TW 11/27 00:00:00
  order.run('2026-11-27 01:05:00') // TW 11/27 09:05
  order.run('2026-11-27 16:00:00') // TW 11/28 00:00:00
}

test('reads the columns paper_daily_snapshots actually has', async () => {
  const { sqlite, db } = paperDb()
  seed(sqlite)
  const perf = await loadPaperReportPerformance(db, '2026-11-27', 1)
  assert.ok(perf)
  assert.equal(perf.total_value, 1_050_400)
  assert.equal(perf.cumulative_return, 0.0504, 'pnl_pct is percent of initial cash; the report keeps fractions')
  assert.ok(Math.abs((perf.daily_return ?? 0) - 0.01) < 1e-12, 'day return comes from the previous snapshot')
  assert.equal(perf.max_drawdown, 0.03)
  assert.equal(perf.sharpe_30d, 1.25)
  assert.equal(perf.trade_count, 2, 'orders counted on the TW business date, created_at is UTC')
})

test('no snapshot for the date returns null instead of a neighbouring day', async () => {
  const { sqlite, db } = paperDb()
  seed(sqlite)
  assert.equal(await loadPaperReportPerformance(db, '2026-11-28', 1), null)
  assert.equal(await loadPaperReportPerformance(db, '2026-11-27', 2), null, 'other accounts are not read')
})

test('first snapshot has no day return', async () => {
  const { sqlite, db } = paperDb()
  seed(sqlite)
  const perf = await loadPaperReportPerformance(db, '2026-11-26', 1)
  assert.equal(perf?.daily_return, null)
})

test('a schema error is thrown to the caller, not swallowed', async () => {
  const { sqlite, db } = paperDb()
  sqlite.exec('DROP TABLE paper_daily_snapshots')
  await assert.rejects(loadPaperReportPerformance(db, '2026-11-27', 1), /no such table/)
  const report = readFileSync(new URL('./dailyReport.ts', import.meta.url), 'utf8')
  const block = report.slice(report.indexOf('loadPaperReportPerformance(paperDomainDatabase'), report.indexOf('loadPendingBuySnapshot(env, reportDate'))
  assert.ok(block.includes('console.error'), 'read failures must be logged')
  assert.ok(!/\.catch\(\(\) => null\)/.test(block), 'read failures must not be swallowed')
})

test('both queries seek an index (no table scan)', () => {
  const { sqlite, db, sql } = paperDb()
  seed(sqlite)
  return loadPaperReportPerformance(db, '2026-11-27', 1).then(() => {
    assert.equal(sql.length, 2)
    for (const text of sql) {
      const args = [1, '2026-11-27', '2026-11-27'].slice(0, (text.match(/\?/g) ?? []).length)
      const plan = (sqlite.prepare(`EXPLAIN QUERY PLAN ${text}`).all(...args) as Array<{ detail: string }>)
        .map(row => row.detail).join(' | ')
      assert.match(plan, /USING (COVERING )?INDEX/, plan)
      assert.doesNotMatch(plan, /^SCAN paper_/m, plan)
    }
  })
})
