import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { PAPER_GATE_CHECKS_SQL, PAPER_GATE_FILLED_SQL, buildPaperGateCalibration, gateWindowUtcBounds } from './paperGateCalibration'

function sqliteD1(sql: DatabaseSync, onPrepare?: (query: string) => void): D1Database {
  return {
    prepare(query: string) {
      onPrepare?.(query)
      let args: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) { args = values; return stmt },
        async all() { return { results: sql.prepare(query).all(...(args as any[])) } },
        async first() { return sql.prepare(query).get(...(args as any[])) ?? null },
      }
      return stmt
    },
  } as unknown as D1Database
}

function assertIntradayInvariants(result: Awaited<ReturnType<typeof buildPaperGateCalibration>>) {
  const { intraday } = result
  assert.equal(intraday.schema_version, 'paper-gate-intraday-v1')
  assert.equal(intraday.timezone, 'Asia/Taipei')
  assert.equal(intraday.bucket_minutes, 15)
  assert.equal(intraday.session_start, '09:00')
  assert.equal(intraday.session_end, '13:30')
  assert.equal(intraday.buckets.length, 18)
  assert.equal(intraday.buckets[0].start, '09:00')
  assert.equal(intraday.buckets[17].start, '13:15')
  assert.equal(intraday.buckets[17].end, '13:30')
  const groups = [
    ...intraday.buckets,
    intraday.outside_session.before,
    intraday.outside_session.after,
    intraday.outside_session.unknown,
  ]
  for (const g of groups) {
    assert.equal(g.total, g.filled + g.deferred + g.blocked + g.skipped)
  }
  const sumKey = (k: 'filled' | 'deferred' | 'blocked' | 'skipped' | 'total') =>
    groups.reduce((acc, g) => acc + g[k], 0)
  assert.equal(sumKey('filled'), result.filled_events)
  assert.equal(sumKey('deferred'), result.deferred_events)
  assert.equal(sumKey('blocked'), result.blocked_events)
  assert.equal(sumKey('skipped'), result.skipped_events)
  assert.equal(sumKey('total'), result.total_events)
}

function openPaper(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(readFileSync('domain-schemas/paper.sql', 'utf8'))
  return db
}

test('one outcome per check, filled from paper_orders, and the four outcomes sum to total', async () => {
  const sql = openPaper()
  try {
    sql.exec('INSERT INTO paper_accounts(id) VALUES (1), (2)')
    const event = sql.prepare(`INSERT INTO paper_execution_events(account_id, trade_date, symbol, event_type, status, reason, source, created_at)
      VALUES (?, ?, ?, ?, ?, ?, 'intraday_check', ?)`)
    // Check 1 (2330, 01:15): technical defer + pending_buy checked_waiting -> 1 deferred.
    event.run(1, '2026-11-25', '2330', 'intraday_technical_decision', 'defer', 'swing_waiting_next_bar', '2026-11-25 01:15:02')
    event.run(1, '2026-11-25', '2330', 'pending_buy', 'checked_waiting', 'swing_waiting_next_bar', '2026-11-25 01:15:02')
    // Check 2 (2317, 01:15): technical defer + checked_waiting + execution_blocked companion -> 1 blocked.
    event.run(1, '2026-11-25', '2317', 'intraday_technical_decision', 'defer', 'swing_recovery_expired', '2026-11-25 01:15:03')
    event.run(1, '2026-11-25', '2317', 'pending_buy', 'checked_waiting', 'swing_recovery_expired', '2026-11-25 01:15:03')
    event.run(1, '2026-11-25', '2317', 'pending_buy', 'execution_blocked', 'swing_recovery_expired', '2026-11-25 01:15:03')
    // Check 3 (2317, 01:16): quote_unavailable + companion -> 1 blocked.
    event.run(1, '2026-11-25', '2317', 'pending_buy', 'quote_unavailable', 'shioaji_quote_missing', '2026-11-25 01:16:00')
    event.run(1, '2026-11-25', '2317', 'pending_buy', 'execution_blocked', 'shioaji_quote_missing', '2026-11-25T01:16:01Z')
    // Check 4 (2454): allocator skip -> skipped; check 5 (2603): cancelled -> skipped.
    event.run(1, '2026-11-24', '2454', 'pending_buy', 'allocator_skip', 'l4_hard_risk_veto', '2026-11-24 02:00:00')
    event.run(1, '2026-11-24', '2603', 'pending_buy', 'cancelled', 'pending_expired', '2026-11-24 05:30:00')
    // Terminal gate skip (restricted execution) -> skipped; 'expired' is not counted yet.
    event.run(1, '2026-11-24', '3008', 'pending_buy', 'skipped', 'restricted_execution_gate', '2026-11-24 02:10:00')
    event.run(1, '2026-11-24', '3008', 'pending_buy', 'expired', 'pending_expired', '2026-11-24 05:31:00')
    // Check 6 (1101): primary and companion straddle a minute -> still 1 blocked.
    event.run(1, '2026-11-25', '1101', 'pending_buy', 'checked_waiting', 'swing_market_below_ma60', '2026-11-25 01:16:59')
    event.run(1, '2026-11-25', '1101', 'pending_buy', 'execution_blocked', 'swing_market_below_ma60', '2026-11-25 01:17:00')
    // Checks 7 and 8 (1216): two separate checks in the same minute -> 2 deferred.
    event.run(1, '2026-11-25', '1216', 'pending_buy', 'checked_waiting', 'swing_waiting_next_bar', '2026-11-25 01:18:01')
    event.run(1, '2026-11-25', '1216', 'pending_buy', 'checked_waiting', 'swing_waiting_next_bar', '2026-11-25 01:18:40')
    // Check 9 (2412): checked_waiting, then a submitted note with the same reason and the submitted
    // note's own companion -> the checked_waiting stays deferred.
    event.run(1, '2026-11-25', '2412', 'pending_buy', 'checked_waiting', 'swing_breakout_confirmed', '2026-11-25 01:19:00')
    event.run(1, '2026-11-25', '2412', 'pending_buy', 'submitted', 'swing_breakout_confirmed', '2026-11-25 01:19:01')
    event.run(1, '2026-11-25', '2412', 'pending_buy', 'execution_blocked', 'swing_breakout_confirmed', '2026-11-25 01:19:01')
    // A companion of another symbol or reason does not mark a check blocked.
    event.run(1, '2026-11-25', '2603', 'pending_buy', 'execution_blocked', 'other_reason', '2026-11-25 01:18:41')
    // Not gate outcomes / out of scope: lifecycle note, audit rows, other account, outside the window.
    event.run(1, '2026-11-25', '2330', 'pending_buy', 'submitted', 'order_sent', '2026-11-25 01:20:00')
    event.run(1, '2026-11-25', null, 'snapshot_audit', 'warn', 'benchmark_mark_missing', '2026-11-25 06:00:00')
    event.run(2, '2026-11-25', '2330', 'pending_buy', 'checked_waiting', 'x', '2026-11-25 01:15:00')
    event.run(1, '2026-11-18', '2330', 'pending_buy', 'checked_waiting', 'x', '2026-11-18 01:15:00')
    const order = sql.prepare(`INSERT INTO paper_orders(account_id, symbol, side, shares, price, total_cost, source, created_at) VALUES (?, ?, ?, 1000, 10, 10000, ?, ?)`)
    order.run(1, '2330', 'buy', 'auto_ml', '2026-11-25 01:20:05')
    order.run(1, '2330', 'buy', 'auto_ml', '2026-11-18T16:30:00Z') // 2026-11-19 00:30 TW: inside the window
    order.run(1, '2330', 'buy', 'auto_ml', '2026-11-18T15:59:59Z') // 2026-11-18 TW: outside
    order.run(1, '2330', 'sell', 'auto_ml', '2026-11-25 02:00:00')
    order.run(2, '2330', 'buy', 'auto_ml', '2026-11-25 02:00:00')
    // Manual POST /api/paper/buy orders never passed the gate.
    order.run(1, '2454', 'buy', 'manual', '2026-11-25 03:00:00')

    let prepareCount = 0
    const result = await buildPaperGateCalibration(sqliteD1(sql, () => { prepareCount += 1 }), { accountId: 1, days: 7, windowStart: '2026-11-19', windowEnd: '2026-11-25' })
    assert.equal(prepareCount, 2, 'intraday bucketing must stay within the 2 existing SQL queries')
    assert.deepEqual(
      [result.filled_events, result.deferred_events, result.blocked_events, result.skipped_events, result.total_events],
      [2, 4, 3, 3, 12],
    )
    assert.equal(result.total_events, result.filled_events + result.deferred_events + result.blocked_events + result.skipped_events)
    assert.equal(result.cancelled_events, 1)
    assert.deepEqual([result.window_start, result.window_end], ['2026-11-19', '2026-11-25'])
    assert.ok(result.rows.every((row) => row.event_type === 'pending_buy'))
    assert.ok(!result.rows.some((row) => row.status === 'defer' || row.status === 'submitted'))
    const blocked = result.rows.filter((row) => row.outcome === 'blocked').map((row) => `${row.status}:${row.reason}`).sort()
    assert.deepEqual(blocked, ['checked_waiting:swing_market_below_ma60', 'checked_waiting:swing_recovery_expired', 'quote_unavailable:shioaji_quote_missing'])
    assert.ok(!result.rows.some((row) => row.status === 'execution_blocked'), 'companions are never counted on their own')
    assert.ok(result.rows.some((row) => row.outcome === 'deferred' && row.reason === 'swing_breakout_confirmed'), 'a submitted note companion is not paired with the earlier checked_waiting')

    // Exact regression lock against pre-change origin/main rows output.
    assert.deepEqual(result.rows, [
      { outcome: 'deferred', event_type: 'pending_buy', status: 'checked_waiting', reason: 'swing_waiting_next_bar', source: 'intraday_check', count: 3, last_seen: '2026-11-25 01:18:40' },
      { outcome: 'deferred', event_type: 'pending_buy', status: 'checked_waiting', reason: 'swing_breakout_confirmed', source: 'intraday_check', count: 1, last_seen: '2026-11-25 01:19:00' },
      { outcome: 'blocked', event_type: 'pending_buy', status: 'checked_waiting', reason: 'swing_market_below_ma60', source: 'intraday_check', count: 1, last_seen: '2026-11-25 01:16:59' },
      { outcome: 'blocked', event_type: 'pending_buy', status: 'quote_unavailable', reason: 'shioaji_quote_missing', source: 'intraday_check', count: 1, last_seen: '2026-11-25 01:16:00' },
      { outcome: 'blocked', event_type: 'pending_buy', status: 'checked_waiting', reason: 'swing_recovery_expired', source: 'intraday_check', count: 1, last_seen: '2026-11-25 01:15:03' },
      { outcome: 'skipped', event_type: 'pending_buy', status: 'cancelled', reason: 'pending_expired', source: 'intraday_check', count: 1, last_seen: '2026-11-24 05:30:00' },
      { outcome: 'skipped', event_type: 'pending_buy', status: 'skipped', reason: 'restricted_execution_gate', source: 'intraday_check', count: 1, last_seen: '2026-11-24 02:10:00' },
      { outcome: 'skipped', event_type: 'pending_buy', status: 'allocator_skip', reason: 'l4_hard_risk_veto', source: 'intraday_check', count: 1, last_seen: '2026-11-24 02:00:00' },
    ])

    // Intraday 18-bucket + outside_session exact counts & D2 invariants.
    assertIntradayInvariants(result)
    const byStart = new Map(result.intraday.buckets.map((b) => [b.start, b]))
    assert.deepEqual(byStart.get('09:15'), { start: '09:15', end: '09:30', filled: 1, deferred: 4, blocked: 3, skipped: 0, total: 8 })
    assert.deepEqual(byStart.get('10:00'), { start: '10:00', end: '10:15', filled: 0, deferred: 0, blocked: 0, skipped: 2, total: 2 })
    for (const bucket of result.intraday.buckets) {
      if (bucket.start === '09:15' || bucket.start === '10:00') continue
      assert.equal(bucket.total, 0, `unexpected count in ${bucket.start}: ${JSON.stringify(bucket)}`)
    }
    // 2026-11-18T16:30:00Z -> 2026-11-19 00:30 TW (ISO 'Z' format, before 09:00)
    assert.deepEqual(result.intraday.outside_session.before, { filled: 1, deferred: 0, blocked: 0, skipped: 0, total: 1 })
    // 2026-11-24 05:30:00 -> 13:30 TW (cancelled, >= 13:30)
    assert.deepEqual(result.intraday.outside_session.after, { filled: 0, deferred: 0, blocked: 0, skipped: 1, total: 1 })
    assert.deepEqual(result.intraday.outside_session.unknown, { filled: 0, deferred: 0, blocked: 0, skipped: 0, total: 0 })
  } finally {
    sql.close()
  }
})

test('intraday buckets keep fixed 18 zero slots when empty, aggregate same reason across slots, parse ISO Z, and place unparseable created_at into unknown', async () => {
  const sql = openPaper()
  try {
    sql.exec('INSERT INTO paper_accounts(id) VALUES (1)')
    const empty = await buildPaperGateCalibration(sqliteD1(sql), { accountId: 1, days: 7, windowStart: '2026-11-19', windowEnd: '2026-11-25' })
    assert.equal(empty.total_events, 0)
    assertIntradayInvariants(empty)
    assert.ok(empty.intraday.buckets.every((b) => b.total === 0))

    const event = sql.prepare(`INSERT INTO paper_execution_events(account_id, trade_date, symbol, event_type, status, reason, source, created_at)
      VALUES (1, '2026-11-25', ?, 'pending_buy', 'checked_waiting', 'swing_waiting_next_bar', 'intraday_check', ?)`)
    // Same reason across 2 slots (09:15 & 09:30, incl. ISO Z format) -> rows aggregates to 1 row count=2, last_seen=max.
    event.run('2330', '2026-11-25 01:15:00')
    event.run('2317', '2026-11-25T01:30:00Z')
    // Unparseable created_at -> outside_session.unknown, still preserves total invariants.
    event.run('2454', 'not-a-timestamp')
    const order = sql.prepare(`INSERT INTO paper_orders(account_id, symbol, side, shares, price, total_cost, source, created_at) VALUES (1, '2330', 'buy', 1000, 10, 10000, 'auto_ml', ?)`)
    order.run('2026-11-25T02:45:00Z') // 10:45 TW

    const res = await buildPaperGateCalibration(sqliteD1(sql), { accountId: 1, days: 7, windowStart: '2026-11-19', windowEnd: '2026-11-25' })
    assertIntradayInvariants(res)
    assert.equal(res.rows.length, 1, 'same reason across multiple slots must aggregate into a single row')
    assert.equal(res.rows[0].count, 3)
    const byStart = new Map(res.intraday.buckets.map((b) => [b.start, b]))
    assert.equal(byStart.get('09:15')?.deferred, 1)
    assert.equal(byStart.get('09:30')?.deferred, 1)
    assert.equal(byStart.get('10:45')?.filled, 1)
    assert.deepEqual(res.intraday.outside_session.unknown, { filled: 0, deferred: 1, blocked: 0, skipped: 0, total: 1 })
  } finally {
    sql.close()
  }
})

test('Taiwan trading-date window maps to UTC bounds', () => {
  assert.deepEqual(gateWindowUtcBounds('2026-11-19', '2026-11-25'), {
    coarseStart: '2026-11-18', coarseEnd: '2026-11-26', startUtc: '2026-11-18 16:00:00', endUtc: '2026-11-25 16:00:00',
  })
})

test('gate checks seek the trading-date index and rowid ranges; filled seeks (account_id, side, created_at)', () => {
  const sql = openPaper()
  try {
    const plan = (query: string, ...params: Array<string | number>) =>
      sql.prepare(`EXPLAIN QUERY PLAN ${query}`).all(...params).map((row) => String(row.detail))
    const checks = plan(PAPER_GATE_CHECKS_SQL, '2026-11-19', '2026-11-25', 1)
    assert.ok(checks.some((d) => /^SEARCH p USING INDEX idx_paper_execution_events_date \(trade_date>\? AND trade_date<\?\)/.test(d)), checks.join(' | '))
    assert.ok(checks.some((d) => /SEARCH b USING INTEGER PRIMARY KEY \(rowid>\? AND rowid<\?\)/.test(d)), checks.join(' | '))
    assert.ok(checks.some((d) => /SEARCH m USING INTEGER PRIMARY KEY \(rowid>\? AND rowid<\?\)/.test(d)), checks.join(' | '))
    assert.ok(!checks.some((d) => /^SCAN (p|b|m|paper_execution_events)\b|idx_paper_execution_events_account_created/.test(d)), checks.join(' | '))
    const filled = plan(PAPER_GATE_FILLED_SQL, 1, '2026-11-18', '2026-11-26', '2026-11-18 16:00:00', '2026-11-25 16:00:00')
    assert.ok(filled.some((d) => /^SEARCH paper_orders USING INDEX idx_paper_orders_account_side_created \(account_id=\? AND side=\? AND created_at>\? AND created_at<\?\)/.test(d)), filled.join(' | '))
    assert.ok(!filled.some((d) => /^SCAN paper_orders\b/.test(d)), filled.join(' | '))
  } finally {
    sql.close()
  }
})
