import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { test } from 'node:test'
import {
  AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
  buildAuditJsonCandidateQuery,
  buildAuditJsonPendingProbe,
  runAuditJsonArchiveRetention,
} from './auditJsonArchive'
import type { RetentionCursor } from './retentionRunLedger'

// HC-D2 MIG-1 (Board #508): locks paper migration 0014.
// paper_execution_events previously lacked pendingIndexMinBlobBytes and walked the trade_date index
// across up to ~213k rows on every audit-json retention run even after backlog drain.
const paperSchema = readFileSync('domain-schemas/paper.sql', 'utf8')
const opsSchema = readFileSync('domain-schemas/ops.sql', 'utf8')
const learningSchema = readFileSync('domain-schemas/learning.sql', 'utf8')
const migration = readFileSync('domain-migrations/paper/0014_paper_execution_events_audit_json_pending_index.sql', 'utf8')
const INDEX = 'idx_paper_execution_events_audit_json_pending'
const TARGET = 'paper_execution_events' as const

function ddl(name: string): string {
  const match = [paperSchema, opsSchema, learningSchema]
    .join('\n')
    .match(new RegExp(`CREATE TABLE IF NOT EXISTS ${name} \\([\\s\\S]*?\\n\\);`))
  assert.ok(match, name)
  return match[0]
}

const PAPER_EVENT_INDEXES = [
  ...paperSchema.matchAll(/CREATE (?:UNIQUE )?INDEX IF NOT EXISTS (\w+)\s+ON paper_execution_events\b[^;]*;/g),
]

function openDb(withPendingIndex: boolean): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec('PRAGMA foreign_keys=OFF')
  for (const name of [
    'paper_execution_events',
    'dataset_snapshots',
    'data_retention_policies',
    'data_retention_runs',
    'data_retention_run_items',
    'data_retention_cursors',
  ]) {
    db.exec(ddl(name))
  }
  for (const [statement, name] of PAPER_EVENT_INDEXES) {
    if (withPendingIndex || name !== INDEX) db.exec(statement)
  }
  return db
}

const big = (tag: string) => JSON.stringify({ tag, payload: '執行明細'.repeat(300) + 'x'.repeat(600) })
const small = (tag: string) => JSON.stringify({ tag })
const archivedPointer = (tag: string) => JSON.stringify({
  schema_version: 'd1-audit-json-pointer-v1',
  archived_to_r2: true,
  tag,
  pad: 'x'.repeat(1200),
})

function addEvent(
  db: DatabaseSync,
  tradeDate: string,
  symbol: string,
  eventType: string,
  detailJson: string,
): void {
  db.prepare(
    `INSERT INTO paper_execution_events(account_id, trade_date, symbol, side, event_type, status, reason, detail_json, source, created_at)
     VALUES ('main', ?, ?, 'BUY', ?, 'ok', 'test', ?, 'unit', ?)`,
  ).run(tradeDate, symbol, eventType, detailJson, `${tradeDate}T09:05:00Z`)
}

test('paper 0014 and domain-schemas/paper.sql define the exact same pending partial index', () => {
  const pick = (text: string) => text.match(new RegExp(`CREATE INDEX IF NOT EXISTS ${INDEX}\\b[^;]*;`))?.[0].replace(/\s+/g, ' ')
  assert.ok(pick(migration), 'pending index missing from paper 0014')
  assert.equal(pick(migration), pick(paperSchema))
})

test('paper candidate queries and probes use idx_paper_execution_events_audit_json_pending for minBlobBytes >= 1024 and fall back cleanly at 512', () => {
  const db = openDb(true)
  try {
    for (const cursor of [null, { cursor_date: '2026-06-15', cursor_key: '42' } as RetentionCursor]) {
      for (const query of [
        buildAuditJsonCandidateQuery(TARGET, '2026-07-01', 250, 1024, cursor),
        buildAuditJsonPendingProbe(TARGET, '2026-07-01', 1024, cursor),
        buildAuditJsonCandidateQuery(TARGET, '2026-07-01', 250, 4096, cursor),
      ]) {
        const plan = db.prepare(`EXPLAIN QUERY PLAN ${query.sql}`).all(...query.binds as SQLInputValue[]).map((r) => String(r.detail))
        const joined = plan.join(' | ')
        const range = cursor ? /\(trade_date>\? AND trade_date<\?\)$/ : /\(trade_date<\?\)$/
        assert.ok(
          plan.some((detail) => detail.startsWith(`SEARCH paper_execution_events USING INDEX ${INDEX} `) && range.test(detail)),
          `expected ${INDEX} seek: ${joined}`,
        )
        assert.ok(!plan.some((detail) => /^SCAN paper_execution_events\b/.test(detail)), `unexpected SCAN: ${joined}`)
        assert.ok(!plan.some((detail) => /TEMP B-TREE FOR LAST TERM OF ORDER BY/.test(detail)), `unexpected TEMP B-TREE: ${joined}`)
      }
    }

    // Threshold below index literal (512 < 1024): falls back to date walk and still executes cleanly.
    addEvent(db, '2026-05-01', '2330', 'pending_buy', JSON.stringify({ pad: 'a'.repeat(700) }))
    const below = buildAuditJsonCandidateQuery(TARGET, '2026-07-01', 250, 512, null)
    const belowPlan = db.prepare(`EXPLAIN QUERY PLAN ${below.sql}`).all(...below.binds as SQLInputValue[]).map((r) => String(r.detail))
    assert.ok(!belowPlan.some((detail) => detail.includes(INDEX)), `minBlobBytes=512 must not use ${INDEX}: ${belowPlan.join(' | ')}`)
    const belowRows = db.prepare(below.sql).all(...below.binds as SQLInputValue[])
    assert.equal(belowRows.length, 1)
  } finally {
    db.close()
  }
})

function copyFor(withIndex: boolean) {
  const db = openDb(withIndex)
  const adapter = {
    prepare(sql: string) {
      let params: SQLInputValue[] = []
      return {
        sql,
        bind(...values: SQLInputValue[]) { params = values; return this },
        async all() { return { results: db.prepare(sql).all(...params), meta: {} } },
        async first() { return db.prepare(sql).get(...params) ?? null },
        async run() { return { meta: { changes: Number(db.prepare(sql).run(...params).changes) } } },
      }
    },
    async batch(statements: Array<{ run(): Promise<unknown> }>) {
      db.exec('BEGIN')
      try {
        const results = []
        for (const statement of statements) results.push(await statement.run())
        db.exec('COMMIT')
        return results
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    },
  }
  const objects = new Map<string, string>()
  const env = {
    DB: adapter,
    KV: { async get() { return null } },
    ARTIFACTS: {
      async get(key: string) { const body = objects.get(key); return body == null ? null : { text: async () => body } },
      async put(key: string, body: string) { objects.set(key, body) },
    },
  }
  return { db, env }
}

const snapshot = (db: DatabaseSync) => new Map(
  (db.prepare('SELECT id, event_type, detail_json FROM paper_execution_events').all() as Array<{ id: number; event_type: string; detail_json: string }>)
    .map((row) => [String(row.id), { event_type: row.event_type, detail_json: row.detail_json }]),
)

test('runAuditJsonArchiveRetention scrubs identical ids with and without paper 0014 and never touches ledger rows', async () => {
  const copies = [copyFor(true), copyFor(false)]
  try {
    const fixtures: Array<[string, string, string, string]> = [
      // Archivable types: large (must scrub), small (skip), already archived pointer (skip), hot-window large (skip)
      ['2026-05-01', '2330', 'pending_buy', big('arch-1')],
      ['2026-05-05', '2317', 'intraday_technical_decision', big('arch-2')],
      ['2026-05-10', '2454', 'pending_buy', small('small-1')],
      ['2026-05-12', '2308', 'finlab_l5_market_data', archivedPointer('ptr-1')],
      ['2026-08-25', '2330', 'pending_buy', big('hot-1')],
      // Ledger types: large rows below cutoff MUST NEVER be archived or modified
      ['2026-05-02', '2330', 'corporate_opening_basis', big('ledger-opening')],
      ['2026-05-03', '2317', 'paper_order', big('ledger-order')],
      ['2026-05-04', '2454', 'snapshot_audit', big('ledger-audit')],
    ]
    for (const copy of copies) {
      for (const [d, sym, type, payload] of fixtures) addEvent(copy.db, d, sym, type, payload)
    }

    const before = copies.map((copy) => snapshot(copy.db))
    const results = []
    for (const copy of copies) {
      results.push(await runAuditJsonArchiveRetention(copy.env as any, {
        businessDate: '2026-09-01',
        runId: 'paper-pending-eq-test',
        targets: [TARGET],
        retentionDays: 90,
        limitPerTable: 50,
        minBlobBytes: 1024,
        dryRun: false,
        confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
      }))
    }
    for (const res of results) assert.notEqual(res.tables[0].status, 'failed', JSON.stringify(res.tables[0]))

    const scrubbedIds = copies.map((copy, idx) => {
      const after = snapshot(copy.db)
      return [...after.keys()].filter((id) => after.get(id)!.detail_json !== before[idx].get(id)!.detail_json).sort()
    })
    assert.deepEqual(scrubbedIds[0], scrubbedIds[1], 'scrubbed id sets must match with and without index')
    assert.equal(scrubbedIds[0].length, 2, `expected exactly 2 archivable large rows scrubbed, got ${scrubbedIds[0]}`)

    // Verify all ledger rows remain completely untouched in both copies.
    for (const [idx, copy] of copies.entries()) {
      const after = snapshot(copy.db)
      for (const [id, entry] of after.entries()) {
        if (['corporate_opening_basis', 'paper_order', 'snapshot_audit'].includes(entry.event_type)) {
          assert.equal(entry.detail_json, before[idx].get(id)!.detail_json, `ledger row ${entry.event_type} must not be modified`)
          assert.ok(!entry.detail_json.includes('"archived_to_r2":true'))
        }
      }
    }
  } finally {
    for (const copy of copies) copy.db.close()
  }
})
