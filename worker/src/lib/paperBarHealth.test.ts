import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { BAR_HEALTH_SQL, OR_RANGE_SUBSCRIBED_SQL, barSourceClass, buildBarHealth, loadBarHealth, type BarHealthEventRow } from './paperBarHealth'

// Prod rows (read-only pull 12/03) of BAR_HEALTH_SQL: every minute-bar feed row of 2376/2543/9958 that day
// (2376 switched streaming -> research at 09:55) plus saved_signal / unavailable / null rows to be ignored.
const fixture = JSON.parse(readFileSync('test-fixtures/paper-bar-health-20261203.json', 'utf8')) as {
  trade_date: string
  columns: string[]
  rows: unknown[][]
}
const ROWS = fixture.rows.map((row) => Object.fromEntries(fixture.columns.map((column, i) => [column, row[i]])) as unknown as BarHealthEventRow)

function sqliteD1(sql: DatabaseSync): D1Database {
  const prepare = (query: string) => {
    let args: unknown[] = []
    const stmt = {
      bind(...values: unknown[]) { args = values; return stmt },
      async all() { return { results: sql.prepare(query).all(...(args as any[])), success: true } },
    }
    return stmt
  }
  return { prepare } as unknown as D1Database
}

function openPaper(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(readFileSync('domain-schemas/paper.sql', 'utf8'))
  return db
}

/** Rebuilds detail_json from the extracted columns so the SQL json_extract paths are exercised. */
function seed(db: DatabaseSync) {
  db.exec('INSERT INTO paper_accounts(id) VALUES (1)')
  const event = db.prepare(`INSERT INTO paper_execution_events(id, account_id, trade_date, symbol, event_type, status, reason, source, detail_json, created_at)
    VALUES (?, ?, ?, ?, ?, 'defer', NULL, ?, ?, ?)`)
  for (const e of ROWS) {
    const signal: Record<string, unknown> = {}
    if (e.assessed_at_ms != null) signal.assessedAtMs = e.assessed_at_ms
    if (e.quote_observed_at_ms != null) signal.quoteObservedAtMs = e.quote_observed_at_ms
    if (e.bars_complete != null) signal.conditions = { bars: Boolean(e.bars_complete), plan: true }
    const detail = JSON.stringify({ bar_source: e.bar_source, bar_error: e.bar_error, ...(Object.keys(signal).length ? { signal } : {}) })
    event.run(e.id, 1, fixture.trade_date, e.symbol, 'intraday_technical_decision', 'or15-5m-orl8-20-v1', detail, e.created_at)
  }
  // Not today's entry checks: another source, another event type, another date, another account.
  const noise = `{"bar_source":"streaming_start_label"}`
  event.run(9_000_001, 1, fixture.trade_date, '2376', 'intraday_technical_decision', 'intraday_dynamic_technical_decision', noise, '2026-12-03 05:20:00')
  db.prepare(`INSERT INTO paper_execution_events(id, account_id, trade_date, symbol, event_type, status, source, detail_json, created_at)
    VALUES (9000002, 1, '2026-12-03', '2376', 'pending_buy', 'checked_waiting', 'or15-5m-orl8-20-v1', ?, '2026-12-03 05:20:00')`).run(noise)
  event.run(9_000_003, 1, '2026-12-02', '2376', 'intraday_technical_decision', 'or15-5m-orl8-20-v1', noise, '2026-12-02 05:20:00')
}

test('real 12/03 rows: 2376 switched from streaming to research at 09:55; subscribed_at comes from today paper_or_range_v1', async () => {
  const sql = openPaper()
  seed(sql)
  const insertRange = sql.prepare(`INSERT INTO paper_or_range_v1(account_id, trade_date, symbol, or_high, or_low, source, latched_ms, subscribed_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
  insertRange.run(1, '2026-12-03', '2376', 320, 315, 'streaming_start_label', 1764724500000, '2026-12-03T08:55:00.730+08:00')
  insertRange.run(1, '2026-12-03', '2543', 100, 98, 'research_end_label_normalized', 1764724500000, null)
  // Noise: previous day and another account must not affect today's result for account 1.
  insertRange.run(1, '2026-12-02', '2376', 310, 305, 'streaming_start_label', 1764638100000, '2026-12-02T08:55:00.000+08:00')
  insertRange.run(2, '2026-12-03', '2376', 320, 315, 'streaming_start_label', 1764724500000, '2026-12-03T09:01:00.000+08:00')
  try {
    const result = await loadBarHealth(sqliteD1(sql), { accountId: 1, today: '2026-12-03' })
    assert.equal(result.trade_date, '2026-12-03')
    assert.deepEqual(result.symbols.map((row) => [row.symbol, row.feed_checks, row.latest_bar_class]), [
      ['2376', 48, 'research'], ['2543', 7, 'research'], ['9958', 2, 'research'],
    ])
    const h2376 = result.symbols[0]
    assert.deepEqual(h2376.switches, [{
      at: '2026-12-03T01:55:12.000Z', from: 'streaming_start_label', to: 'research_end_label_normalized', from_class: 'streaming', to_class: 'research',
    }])
    assert.equal(h2376.first_bar_source_at, '2026-12-03T01:20:15.000Z')
    assert.deepEqual([h2376.max_quote_age_s, h2376.latest_quote_age_s], [3.8, 2.1])
    assert.equal(h2376.or_bars_complete, true)
    assert.equal(h2376.last_bar_error, null)
    assert.equal(h2376.subscribed_at, '2026-12-03T08:55:00.730+08:00')
    assert.equal(result.symbols[1].subscribed_at, null)
    assert.equal(result.symbols[2].subscribed_at, null)
    assert.equal('subscribed_at_note' in result, false)
  } finally {
    sql.close()
  }
})

test('ignores saved_signal / unavailable rows and reports the last bar error and incomplete OR checks', () => {
  const row = (id: number, bar_source: string | null, extra: Partial<BarHealthEventRow> = {}): BarHealthEventRow => ({
    id, symbol: '2330', created_at: `2026-12-03 01:${String(10 + id).padStart(2, '0')}:00`, bar_source, bar_error: null,
    assessed_at_ms: 2000 + id, quote_observed_at_ms: 1000, bars_complete: null, ...extra,
  })
  const health = buildBarHealth('2026-12-03', [
    row(1, 'unavailable'), row(2, 'streaming_start_label', { bars_complete: 0 }), row(3, 'saved_signal'),
    row(4, 'research_end_label_normalized', { bar_error: 'research_bars_timeout', bars_complete: 1 }), row(5, 'streaming_start_label'),
  ])
  const h = health.symbols[0]
  assert.equal(h.feed_checks, 3)
  assert.deepEqual(h.switches.map((s) => `${s.from_class}>${s.to_class}`), ['streaming>research', 'research>streaming'])
  assert.equal(h.last_bar_error, 'research_bars_timeout')
  assert.equal(h.last_bar_error_at, '2026-12-03T01:14:00.000Z')
  assert.equal(h.or_bars_complete, true)
  assert.equal(h.or_bars_incomplete_checks, 1)
  assert.equal(h.max_quote_age_s, 1)
  assert.equal(barSourceClass('streaming_start_label'), 'streaming')
  assert.equal(barSourceClass('research_end_label_normalized'), 'research')
  assert.equal(barSourceClass('other_feed'), 'other')
  assert.deepEqual(buildBarHealth('2026-12-03', []).symbols, [])
})

test('the query seeks (account, event_type, trade_date); no SCAN and no trade_date BETWEEN', () => {
  const sql = openPaper()
  try {
    const plan = sql.prepare(`EXPLAIN QUERY PLAN ${BAR_HEALTH_SQL}`).all(1, '2026-12-03').map((row) => String(row.detail))
    assert.ok(plan.some((d) => /SEARCH paper_execution_events USING INDEX idx_paper_execution_events_account_type_date \(account_id=\? AND event_type=\? AND trade_date=\?\)/.test(d)), plan.join(' | '))
    assert.ok(!plan.some((d) => /^SCAN paper_execution_events\b/.test(d)), plan.join(' | '))
    assert.doesNotMatch(BAR_HEALTH_SQL, /trade_date\s+BETWEEN/i)
  } finally {
    sql.close()
  }
})

test('OR_RANGE_SUBSCRIBED_SQL seeks (account_id, trade_date) via primary key index; no SCAN', () => {
  const sql = openPaper()
  try {
    const plan = sql.prepare(`EXPLAIN QUERY PLAN ${OR_RANGE_SUBSCRIBED_SQL}`).all(1, '2026-12-03').map((row) => String(row.detail))
    assert.ok(plan.some((d) => /SEARCH paper_or_range_v1 USING INDEX sqlite_autoindex_paper_or_range_v1_1 \(account_id=\? AND trade_date=\?\)/.test(d)), plan.join(' | '))
    assert.ok(!plan.some((d) => /^SCAN paper_or_range_v1\b/.test(d)), plan.join(' | '))
  } finally {
    sql.close()
  }
})
