import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  HISTORY_MONTHS, MIN_HISTORY, MOMENTUM_POOL_DEFINITION,
  assessZone, loadOversoldHistory, readCurrentZone, writeMomentumSnapshot,
} from './momentumZone'

// Wei 10/29 Q3 (MOMENTUM-POOL-DEF): the percentile compares only snapshots of one candidate-pool definition.
const MIGRATIONS = ['0002_runtime_owned_tables.sql', '0015_momentum_pool_definition.sql']

function marketDb(): DatabaseSync {
  const sql = new DatabaseSync(':memory:')
  for (const file of MIGRATIONS) sql.exec(readFileSync(`domain-migrations/market/${file}`, 'utf8'))
  return sql
}

function d1(sql: DatabaseSync): any {
  const statement = (query: string, args: any[] = []): any => ({
    bind: (...values: any[]) => statement(query, values),
    all: async () => ({ results: sql.prepare(query).all(...args) }),
    first: async () => sql.prepare(query).get(...args) ?? null,
    run: async () => sql.prepare(query).run(...args),
  })
  return { prepare: (query: string) => statement(query) }
}

const day = (i: number) => new Date(Date.UTC(2026, 0, 5) + i * 86_400_000).toISOString().slice(0, 10)

function seed(sql: DatabaseSync, rows: Array<[date: string, count: number, oversold: number | null, zone: string, pool: string | null]>) {
  const put = sql.prepare(`INSERT INTO screener_momentum_snapshots
    (date, candidate_count, pct_oversold, percentile_rank, zone, pool_definition) VALUES (?, ?, ?, 0.5, ?, ?)`)
  for (const row of rows) put.run(...row)
}

const indicator = (pct_oversold: number, candidate_count: number) => ({
  avg_5d_return: 0, pct_oversold, pct_overbought: 0, avg_dist_from_high: 0, breadth_score: 0, candidate_count,
})

// The pre-MOMENTUM-POOL-DEF reads, kept to prove a single-pool table gives the same result.
const FORMER_HISTORY_SQL = `SELECT pct_oversold FROM screener_momentum_snapshots
  WHERE date < ? AND date >= date(?, '-${HISTORY_MONTHS} months') AND pct_oversold IS NOT NULL ORDER BY date DESC`
const FORMER_CURRENT_SQL = 'SELECT date, zone, percentile_rank FROM screener_momentum_snapshots ORDER BY date DESC LIMIT 1'

test('history and the current zone never mix candidate pools', async () => {
  const sql = marketDb()
  const db = d1(sql)
  // 70 old 25-name rows (unlabelled, heavily oversold) then 70 current-pool rows.
  seed(sql, Array.from({ length: 140 }, (_, i) => i < 70
    ? [day(i), 25, 0.9, 'RED', null]
    : [day(i), 640, 0.1 + (i - 70) / 1000, 'GREEN', MOMENTUM_POOL_DEFINITION]))
  seed(sql, [[day(140), 25, 0.95, 'RED', 'screener-v1.top25']])
  const today = day(141)

  const history = await loadOversoldHistory(db, today)
  assert.equal(history.length, 70, 'NULL (pre-backfill) and other-pool rows are excluded')
  assert(history.every(value => value < 0.2), 'only the current pool definition contributes')
  assert.equal((await loadOversoldHistory(db, today, 'screener-v1.top25')).length, 1)
  const mixed = (sql.prepare(FORMER_HISTORY_SQL).all(today, today) as any[]).map(r => Number(r.pct_oversold))
  assert.equal(mixed.length, 141, 'the former read mixed all three pools')
  // 0.3 is crowded against the current pool alone but ordinary against the mixed history.
  assert.equal(assessZone(0.3, history).zone, 'RED')
  assert.equal(assessZone(0.3, mixed).zone, 'GREEN')

  // A later row of another pool (or no pool) is not the current zone.
  const current = await readCurrentZone(db)
  assert.deepEqual(current, { zone: 'GREEN', date: day(139), percentile_rank: 0.5 })
  assert.equal((sql.prepare(FORMER_CURRENT_SQL).get() as any).zone, 'RED', 'the former read took the other pool')
})

test('a pool change starts a new history: GREEN until MIN_HISTORY comparable rows exist', async () => {
  const sql = marketDb()
  const db = d1(sql)
  // 100 rows of the old definition, all RED-crowded, then a bump to a new definition.
  seed(sql, Array.from({ length: 100 }, (_, i) => [day(i), 640, 0.2 + i / 1000, i === 99 ? 'RED' : 'GREEN', MOMENTUM_POOL_DEFINITION]))
  const NEXT = 'screener-v2.final-candidates.v2'
  await assert.rejects(
    () => readCurrentZone(db, NEXT),
    /momentum_zone_snapshot_missing/,
    'SPEC §F.1: missing snapshot of the new definition must throw (fail closed in P6), not return GREEN or the old pool\'s RED',
  )

  for (let i = 100; i < 100 + MIN_HISTORY + 1; i++) {
    const date = day(i)
    const history = await loadOversoldHistory(db, date, NEXT)
    assert.equal(history.length, i - 100)
    const assessment = assessZone(0.99, history)
    if (history.length < MIN_HISTORY) {
      assert.equal(assessment.zone, 'GREEN', `${date}: ${history.length} comparable rows stay GREEN even when extreme`)
      assert.match(assessment.reason, /^insufficient_history/)
    } else {
      assert.equal(assessment.zone, 'RED', `${date}: ${MIN_HISTORY} comparable rows enable the percentile`)
    }
    await writeMomentumSnapshot(db, date, indicator(i < 100 + MIN_HISTORY ? 0.1 : 0.99, 700), assessment, NEXT)
  }
  const current = await readCurrentZone(db, NEXT)
  assert.equal(current.zone, 'RED'); assert.equal(current.date, day(100 + MIN_HISTORY))
  assert.equal((await loadOversoldHistory(db, day(200))).length, 100, 'the old definition keeps its own history')
})

test('a table of one pool gives the same history, zone and current row as before', async () => {
  const sql = marketDb()
  const db = d1(sql)
  // Deterministic, unevenly spaced values with ties, all of the current definition, ~40 months long.
  const rows: Array<[string, number, number | null, string, string]> = []
  for (let i = 0; i < 300; i++) {
    const value = i % 17 === 0 ? null : ((i * 37) % 101) / 100
    rows.push([new Date(Date.UTC(2023, 6, 1) + i * 4 * 86_400_000).toISOString().slice(0, 10), 600 + (i % 50), value,
      ['GREEN', 'YELLOW', 'RED'][i % 3], MOMENTUM_POOL_DEFINITION])
  }
  seed(sql, rows)
  for (const today of ['2025-01-01', '2026-02-10', '2026-10-30', rows.at(-1)![0], '2027-01-01']) {
    const filtered = await loadOversoldHistory(db, today)
    const former = (sql.prepare(FORMER_HISTORY_SQL).all(today, today) as any[]).map(r => Number(r.pct_oversold))
    assert.deepEqual(filtered, former, today)
    for (const metric of [0, 0.3, 0.5, 0.86, 1]) assert.deepEqual(assessZone(metric, filtered), assessZone(metric, former))
  }
  const former = sql.prepare(FORMER_CURRENT_SQL).get() as any
  assert.deepEqual(await readCurrentZone(db), { zone: former.zone, date: former.date, percentile_rank: former.percentile_rank })
})

test('every write carries the current definition, a rewrite relabels the row', async () => {
  const sql = marketDb()
  const db = d1(sql)
  const today = '2026-12-01'
  await writeMomentumSnapshot(db, today, indicator(0.3, 600), assessZone(0.3, []))
  const read = () => sql.prepare('SELECT pool_definition, candidate_count FROM screener_momentum_snapshots WHERE date=?').get(today) as any
  assert.deepEqual({ ...read() }, { pool_definition: MOMENTUM_POOL_DEFINITION, candidate_count: 600 })
  sql.prepare("UPDATE screener_momentum_snapshots SET pool_definition=NULL WHERE date=?").run(today)
  await writeMomentumSnapshot(db, today, indicator(0.3, 610), assessZone(0.3, []))
  assert.deepEqual({ ...read() }, { pool_definition: MOMENTUM_POOL_DEFINITION, candidate_count: 610 })
})

test('both reads seek idx_momentum_snapshots_pool_date in the migrated and the generated schema', () => {
  const generated = new DatabaseSync(':memory:')
  generated.exec(readFileSync('domain-schemas/market.sql', 'utf8'))
  for (const sql of [marketDb(), generated]) {
    const plan = (query: string, ...binds: string[]) =>
      sql.prepare('EXPLAIN QUERY PLAN ' + query).all(...binds).map(row => String(row.detail)).join('\n')
    const history = plan(`SELECT pct_oversold FROM screener_momentum_snapshots WHERE pool_definition = ? AND date < ?
      AND date >= date(?, '-${HISTORY_MONTHS} months') AND pct_oversold IS NOT NULL ORDER BY date DESC`, 'p', '2026-12-01', '2026-12-01')
    const current = plan('SELECT date, zone, percentile_rank FROM screener_momentum_snapshots WHERE pool_definition = ? ORDER BY date DESC LIMIT 1', 'p')
    for (const detail of [history, current]) {
      assert.match(detail, /SEARCH screener_momentum_snapshots USING INDEX idx_momentum_snapshots_pool_date \(pool_definition=\?/)
      assert.doesNotMatch(detail, /TEMP B-TREE/)
    }
  }
  const source = readFileSync('src/lib/momentumZone.ts', 'utf8')
  assert.equal((source.match(/WHERE pool_definition = \?/g) ?? []).length, 2, 'history and current zone both filter on the pool')
})
