import assert from 'node:assert/strict'
import fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { Miniflare } from 'miniflare'
import { loadLatestSchedulerRootTicket, loadLatestSchedulerRootTickets, loadSchedulerExecutionTickets } from './schedulerExecutionTickets'

// ops 0028: the 7-day scheduler status reads seek the business_date index instead of scanning the
// ticket table, and the existing job/status index reads keep their plans. Rows are Miniflare D1 meta.rows_read.
const MIGRATION = '0028_scheduler_ticket_business_date_index.sql'
const DAYS = 60
const PER_DAY = 50

function opsSchema(withIndex: boolean): string[] {
  const sql = new DatabaseSync(':memory:')
  const dir = 'domain-migrations/ops/'
  for (const file of fs.readdirSync(dir).filter((name) => name.endsWith('.sql') && (withIndex || name !== MIGRATION)).sort()) {
    sql.exec(fs.readFileSync(dir + file, 'utf8'))
  }
  const rows = sql.prepare("SELECT sql FROM sqlite_master WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY rowid").all() as Array<{ sql: string }>
  sql.close()
  return rows.map((row) => row.sql)
}

const day = (index: number) => new Date(Date.UTC(2026, 10, 25) - index * 86_400_000).toISOString().slice(0, 10)
const WEEK = Array.from({ length: 7 }, (_, index) => day(index))

// The fixture rows go in as one statement: each prepare(), .bind lookup and bind() on Miniflare's D1 binding is a
// synchronous proxy round trip (about 9000 per fixture for row-by-row inserts), and CI failed once on a proxy
// message-id assertion while building them.
const FIXTURE_ROWS = `WITH RECURSIVE days(d) AS (SELECT 0 UNION ALL SELECT d + 1 FROM days WHERE d + 1 < ?1),
  slots(k) AS (SELECT 0 UNION ALL SELECT k + 1 FROM slots WHERE k + 1 < ?2),
  grid AS (SELECT d, k, date(?3, '-' || d || ' days') AS business_date FROM days, slots),
  ids AS (SELECT d, k, business_date, 't-' || business_date || '-' || k AS id FROM grid)
INSERT INTO scheduler_execution_tickets_v1
  (ticket_id,dedupe_key,root_ticket_id,scheduler_job_id,task,business_date,run_id,attempt_id,ticket_kind,status,status_authority,payload_checksum,updated_at)
SELECT id, 'd-' || id, id, 'job-' || k, 'task-' || k, business_date, 'r-' || id, 'a-' || id, 'physical_root',
  CASE WHEN k % 5 THEN 'success' ELSE 'error' END, 'scheduler_http', 'x', business_date || 'T10:' || printf('%02d', k) || ':00.000Z'
FROM ids ORDER BY d, k`

async function ticketDb(withIndex: boolean) {
  const mf = new Miniflare({ modules: true, script: 'export default { fetch() { return new Response("ok") } }', d1Databases: ['OPS_DB'] })
  try {
    const db = await mf.getD1Database('OPS_DB')
    const ddl = opsSchema(withIndex)
      .map((stmt) => stmt.replace(/--[^\n]*/g, ' ').replace(/\s+/g, ' ').trim().replace(/;$/, ''))
      .filter(Boolean)
      .join(';\n')
    if (ddl) await db.exec(`${ddl};`)
    await db.prepare(FIXTURE_ROWS).bind(DAYS, PER_DAY, day(0)).run()
    return { mf, db }
  } catch (error) {
    await mf.dispose()
    throw error
  }
}

async function rowsRead(db: D1Database, run: (db: D1Database) => Promise<unknown>): Promise<number> {
  let rows = 0
  const wrap = (statement: any): any => ({
    bind: (...values: unknown[]) => wrap(statement.bind(...values)),
    all: async () => { const result = await statement.all(); rows += Number(result.meta?.rows_read ?? 0); return result },
    first: async () => { const result = await statement.all(); rows += Number(result.meta?.rows_read ?? 0); return result.results?.[0] ?? null },
  })
  await run({ prepare: (query: string) => wrap(db.prepare(query)) } as unknown as D1Database)
  return rows
}

async function plan(db: D1Database, query: string, ...binds: unknown[]): Promise<string> {
  const result = await db.prepare(`EXPLAIN QUERY PLAN ${query}`).bind(...binds).all<{ detail: string }>()
  return (result.results ?? []).map((row) => row.detail).join(' | ')
}

const WEEK_IN = WEEK.map(() => '?').join(', ')

test('ops 0028: 7-day scheduler status reads seek the business_date index', async () => {
  // Every fixture opened is disposed, even when a later one fails to build: a live Miniflare keeps the file
  // running until the node:test timeout.
  const open: Array<{ mf: Miniflare }> = []
  const fixture = async (withIndex: boolean) => { const made = await ticketDb(withIndex); open.push(made); return made }
  try {
    const before = await fixture(false)
    const after = await fixture(true)
    const readAll = (db: D1Database) => loadSchedulerExecutionTickets(db, WEEK)
    const readRoots = (db: D1Database) => loadLatestSchedulerRootTickets(db, WEEK)
    // Same rows in the same order (the two fixtures differ only in their default timestamps).
    const ids = async (rows: Promise<Array<{ ticket_id: string }>>) => (await rows).map((row) => row.ticket_id)
    assert.equal((await readAll(after.db)).length, WEEK.length * PER_DAY)
    assert.deepEqual(await ids(readAll(after.db)), await ids(readAll(before.db)))
    assert.deepEqual(await ids(readRoots(after.db)), await ids(readRoots(before.db)))

    const scanAll = await rowsRead(before.db, readAll)
    const seekAll = await rowsRead(after.db, readAll)
    const scanRoots = await rowsRead(before.db, readRoots)
    const seekRoots = await rowsRead(after.db, readRoots)
    assert.ok(scanAll >= DAYS * PER_DAY, `before: ${scanAll}`)
    // An index seek counts the index entry and the table row, so the bound is twice the window plus the seeks.
    const bound = 2 * WEEK.length * PER_DAY + 2 * WEEK.length
    assert.ok(seekAll <= bound, `after: ${seekAll}`)
    // The ranked read re-counts the window rows in its co-routines; the seek still halves it.
    assert.ok(seekRoots * 2 <= scanRoots, `roots after: ${seekRoots} (before ${scanRoots})`)
    console.log(`rows_read 7-day all: ${scanAll} -> ${seekAll}; roots: ${scanRoots} -> ${seekRoots}`)

    const allPlan = await plan(after.db, `SELECT * FROM scheduler_execution_tickets_v1 WHERE business_date IN (${WEEK_IN}) ORDER BY updated_at DESC, ticket_id DESC`, ...WEEK)
    assert.match(allPlan, /SEARCH scheduler_execution_tickets_v1 USING INDEX idx_scheduler_execution_tickets_business_date \(business_date=\?\)/)
    assert.doesNotMatch(allPlan, /SCAN scheduler_execution_tickets_v1/)
    const rootsPlan = await plan(after.db, `SELECT scheduler_job_id FROM scheduler_execution_tickets_v1 tickets WHERE scheduler_job_id IS NOT NULL AND business_date IN (${WEEK_IN})`, ...WEEK)
    assert.match(rootsPlan, /SEARCH tickets USING INDEX idx_scheduler_execution_tickets_business_date \(business_date=\?\)/)
  } finally {
    for (const { mf } of open) await mf.dispose()
  }
})

test('ops 0028: job and status index reads keep their plans', async () => {
  const { mf, db } = await ticketDb(true)
  try {
    assert.match(await plan(db, `SELECT * FROM scheduler_execution_tickets_v1 WHERE scheduler_job_id=? AND business_date=? AND ticket_kind='physical_root' ORDER BY updated_at DESC, ticket_id DESC LIMIT 1`, 'job-1', WEEK[0]),
      /USING INDEX idx_scheduler_execution_tickets_job_date \(scheduler_job_id=\? AND business_date=\?\)/)
    assert.match(await plan(db, `SELECT business_date, task FROM scheduler_execution_tickets_v1 WHERE status=? AND business_date>=? AND business_date<=?`, 'error', WEEK[6], WEEK[0]),
      /USING INDEX idx_scheduler_execution_tickets_status \(status=\? AND business_date>\? AND business_date<\?\)/)
    const root = await loadLatestSchedulerRootTicket(db, { schedulerJobId: 'job-1', businessDate: WEEK[0] })
    assert.equal(root?.ticket_id, `t-${WEEK[0]}-1`)
  } finally {
    await mf.dispose()
  }
})
