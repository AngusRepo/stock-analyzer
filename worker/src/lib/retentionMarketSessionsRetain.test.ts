// Card #874 (#733 HMM v4 shadow): market_trading_sessions retained in hot D1 (excluded from
// default 730-day hot-window drain, explicit drain fails closed, R2 cold archive continues).
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import { replayDomainMigrations } from '../../scripts/build-domain-schemas.mjs'
import type { Bindings } from '../types'
import { sha256Text } from './datasetSnapshots'
import { readDomainSchema, replayDomainUntil } from './domainSchemaReplay.testSupport'
import {
  RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS,
  runRetentionArchiveOnly,
} from './retentionArchiveOnly'
import {
  RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  RETENTION_HOT_WINDOW_DRAIN_DEFAULT_POLICY_IDS,
  RETENTION_HOT_WINDOW_DRAIN_POLICY_IDS,
  runRetentionHotWindowDrain,
} from './retentionHotWindowDrain'

const WORKER_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')
const MIGRATION_0035 = '0035_market_sessions_retain.sql'
const MIGRATION_0035_SQL = readFileSync(
  path.join(WORKER_ROOT, 'domain-migrations/ops', MIGRATION_0035),
  'utf8',
)
const OVERRIDES = JSON.parse(
  readFileSync(path.join(WORKER_ROOT, '../scripts/d1/overrides.json'), 'utf8'),
)

function wrapSqlite(db: DatabaseSync): D1Database {
  const prep = (sql: string) => {
    let binds: unknown[] = []
    const stmt: any = {
      bind: (...args: unknown[]) => { binds = args; return stmt },
      first: async (col?: string) => {
        const row = db.prepare(sql).get(...(binds as any[])) as Record<string, unknown> | undefined
        if (!row) return null
        return col ? row[col] ?? null : row
      },
      all: async () => {
        const isWrite = /^\s*(INSERT|UPDATE|DELETE|WITH\b[\s\S]*?\bDELETE\b)/i.test(sql)
        if (isWrite && !/\bRETURNING\b/i.test(sql)) {
          const r = db.prepare(sql).run(...(binds as any[]))
          return { success: true, results: [], meta: { changes: Number(r.changes ?? 0) } }
        }
        const results = db.prepare(sql).all(...(binds as any[]))
        return { success: true, results, meta: { changes: results.length } }
      },
      run: async () => {
        const r = db.prepare(sql).run(...(binds as any[]))
        return { success: true, meta: { changes: Number(r.changes ?? 0) } }
      },
      _sql: () => sql,
      _binds: () => binds,
    }
    return stmt
  }
  return {
    prepare: prep,
    batch: async (stmts: any[]) => {
      db.exec('BEGIN')
      try {
        const out = []
        for (const s of stmts) {
          const sql = s._sql()
          const binds = s._binds()
          if (/\bRETURNING\b/i.test(sql)) {
            const results = db.prepare(sql).all(...(binds as any[]))
            out.push({ success: true, results, meta: { changes: results.length } })
          } else if (/^\s*SELECT\b/i.test(sql)) {
            const results = db.prepare(sql).all(...(binds as any[]))
            out.push({ success: true, results, meta: { changes: 0 } })
          } else {
            const r = db.prepare(sql).run(...(binds as any[]))
            out.push({ success: true, results: [], meta: { changes: Number(r.changes ?? 0) } })
          }
        }
        db.exec('COMMIT')
        return out
      } catch (err) {
        if (db.isTransaction) db.exec('ROLLBACK')
        throw err
      }
    },
    exec: async (sql: string) => { db.exec(sql); return { count: 0, duration: 0 } },
    dump: async () => new ArrayBuffer(0),
  } as unknown as D1Database
}

function createMemoryR2() {
  const objects = new Map<string, string>()
  const bucket = {
    async put(key: string, body: string | ArrayBuffer, opts?: { onlyIf?: { etagDoesNotMatch?: string } }) {
      if (opts?.onlyIf?.etagDoesNotMatch === '*' && objects.has(key)) throw new Error('precondition_failed')
      objects.set(key, typeof body === 'string' ? body : new TextDecoder().decode(body))
      return { key }
    },
    async get(key: string) {
      const raw = objects.get(key)
      if (raw === undefined) return null
      return {
        size: Buffer.byteLength(raw),
        text: async () => raw,
        arrayBuffer: async () => new TextEncoder().encode(raw).buffer,
      }
    },
    async delete(key: string | string[]) {
      for (const k of Array.isArray(key) ? key : [key]) objects.delete(k)
    },
  }
  return { objects, bucket }
}

function createMultiDomainFixture() {
  const ops = replayDomainMigrations(WORKER_ROOT, 'ops')
  const market = new DatabaseSync(':memory:')
  const learning = new DatabaseSync(':memory:')
  const execution = new DatabaseSync(':memory:')
  const research = new DatabaseSync(':memory:')
  market.exec(readDomainSchema('market'))
  learning.exec(readDomainSchema('learning'))
  execution.exec(readDomainSchema('execution'))
  research.exec(readDomainSchema('research'))

  const sessionDates = [
    '2020-05-04',
    '2020-05-05',
    '2022-06-15',
    '2024-12-30',
    '2026-12-21',
  ]
  const insSession = market.prepare(
    `INSERT INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'twse_calendar', 1800)`,
  )
  for (const d of sessionDates) insSession.run(d)

  // Seed one expired row and one hot row in another default policy (price_horizon_ops_v1, 504d)
  // to verify other default policies continue archiving & deleting normally.
  ops.prepare(`
    INSERT INTO price_horizon_projection_runs (
      run_id, start_date, end_date, outcome_as_of_date,
      eligible_signal_dates, processed_signal_dates, skipped_complete_dates,
      candidate_count, materialized_count, rejected_count, status
    ) VALUES (?, ?, ?, ?, 1, 1, 0, 1, 1, 0, 'success')
  `).run('proj-old-2024', '2024-01-01', '2024-01-05', '2024-01-05')
  ops.prepare(`
    INSERT INTO price_horizon_projection_runs (
      run_id, start_date, end_date, outcome_as_of_date,
      eligible_signal_dates, processed_signal_dates, skipped_complete_dates,
      candidate_count, materialized_count, rejected_count, status
    ) VALUES (?, ?, ?, ?, 1, 1, 0, 1, 1, 0, 'success')
  `).run('proj-hot-2026', '2026-12-01', '2026-12-10', '2026-12-10')

  const r2 = createMemoryR2()
  const env = {
    MULTI_D1_ACTIVE_DOMAINS: 'ops,market,learning,execution,research',
    MULTI_D1_STRICT: 'true',
    OPS_DB: wrapSqlite(ops),
    MARKET_DB: wrapSqlite(market),
    LEARNING_DB: wrapSqlite(learning),
    EXECUTION_DB: wrapSqlite(execution),
    RESEARCH_DB: wrapSqlite(research),
    ARTIFACTS: r2.bucket,
  } as unknown as Bindings

  const close = () => {
    ops.close()
    market.close()
    learning.close()
    execution.close()
    research.close()
  }

  return { ops, market, learning, execution, research, env, r2, sessionDates, close }
}

test('ops 0035 migration is idempotent, probe returns 0 before and 1 after, and fresh replay ends in retain', () => {
  const probeSql = OVERRIDES.probes?.ops?.[MIGRATION_0035]
  assert.equal(typeof probeSql, 'string', `overrides.json must define probes.ops[${MIGRATION_0035}]`)

  // Pre-0035 state (replay 0001..0034)
  const db = replayDomainUntil('ops', MIGRATION_0035, { inclusive: false })
  try {
    const before = db.prepare(
      `SELECT action, version, hot_retention_days, cold_retention_days, archive_store, status
         FROM data_retention_policies WHERE policy_id = 'market_sessions_hot_v1'`,
    ).get() as any
    assert.equal(before.action, 'archive_delete')
    assert.equal(before.hot_retention_days, 730)
    assert.equal(before.cold_retention_days, 3650)
    assert.equal(before.archive_store, 'r2')
    assert.equal(before.status, 'active')
    const versionBefore = Number(before.version)

    const probeBefore = db.prepare(probeSql).get() as { ok: number }
    assert.equal(probeBefore.ok, 0, 'probe must return 0 before 0035 is applied')

    // First application: changes 1 row
    const firstRun = db.prepare(MIGRATION_0035_SQL).run()
    assert.equal(Number(firstRun.changes), 1)
    const afterFirst = db.prepare(
      `SELECT action, version, approved_reason FROM data_retention_policies WHERE policy_id = 'market_sessions_hot_v1'`,
    ).get() as any
    assert.equal(afterFirst.action, 'retain')
    assert.equal(Number(afterFirst.version), versionBefore + 1)
    assert.match(String(afterFirst.approved_reason), /2020-05-04/)

    const probeAfter = db.prepare(probeSql).get() as { ok: number }
    assert.equal(probeAfter.ok, 1, 'probe must return 1 after 0035 is applied')

    // Second application (idempotency): changes 0 rows and keeps version unchanged
    const secondRun = db.prepare(MIGRATION_0035_SQL).run()
    assert.equal(Number(secondRun.changes), 0, 're-running 0035 must change 0 rows')
    const afterSecond = db.prepare(
      `SELECT action, version FROM data_retention_policies WHERE policy_id = 'market_sessions_hot_v1'`,
    ).get() as any
    assert.equal(afterSecond.action, 'retain')
    assert.equal(Number(afterSecond.version), versionBefore + 1)
  } finally {
    db.close()
  }

  // Fresh ops DB full replay ends in 'retain' without modifying 0001_ops_baseline.sql
  const fullOps = replayDomainMigrations(WORKER_ROOT, 'ops')
  try {
    const row = fullOps.prepare(
      `SELECT action FROM data_retention_policies WHERE policy_id = 'market_sessions_hot_v1'`,
    ).get() as { action: string }
    assert.equal(row.action, 'retain')
  } finally {
    fullOps.close()
  }

  // Contract checks: 0001 baseline untouched; schema.sql synced to 'retain'
  const baseline = readFileSync(path.join(WORKER_ROOT, 'domain-migrations/ops/0001_ops_baseline.sql'), 'utf8')
  assert.match(baseline, /\('market_sessions_hot_v1',\s*'market',\s*'market_trading_sessions',\s*730,\s*3650,\s*'r2',\s*'archive_delete'/)
  const legacySchema = readFileSync(path.join(WORKER_ROOT, 'schema.sql'), 'utf8')
  assert.match(legacySchema, /\('market_sessions_hot_v1',\s*'market',\s*'market_trading_sessions',\s*730,\s*3650,\s*'r2',\s*'retain'/)
})

test('default confirmed hot-window drain preserves market_trading_sessions from 2020-05-04 without throwing and still drains other policies', async () => {
  assert.ok(
    !(RETENTION_HOT_WINDOW_DRAIN_DEFAULT_POLICY_IDS as readonly string[]).includes('market_sessions_hot_v1'),
    'market_sessions_hot_v1 must be excluded from RETENTION_HOT_WINDOW_DRAIN_DEFAULT_POLICY_IDS',
  )
  assert.ok(
    RETENTION_HOT_WINDOW_DRAIN_POLICY_IDS.includes('market_sessions_hot_v1'),
    'market_sessions_hot_v1 stays in RETENTION_HOT_WINDOW_DRAIN_POLICY_IDS so explicit calls hit loadPolicy fail-closed guard',
  )

  const f = createMultiDomainFixture()
  try {
    const result = await runRetentionHotWindowDrain(f.env, {
      businessDate: '2026-12-22',
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(result.dry_run, false)
    assert.equal(result.status, 'success')
    assert.deepEqual(result.failed_policies, [])
    assert.ok(
      !result.policies.some((p) => p.policy_id === 'market_sessions_hot_v1'),
      'default drain must not execute market_sessions_hot_v1',
    )

    // All 5 market_trading_sessions rows (including 2020-05-04) remain untouched
    const remainingSessions = (
      f.market.prepare('SELECT session_date FROM market_trading_sessions ORDER BY session_date ASC').all() as Array<{ session_date: string }>
    ).map((r) => r.session_date)
    assert.deepEqual(remainingSessions, f.sessionDates)

    // Another default policy (price_horizon_ops_v1) still archived & deleted its expired 2024 row
    const opsPolicy = result.policies.find((p) => p.policy_id === 'price_horizon_ops_v1')
    assert.ok(opsPolicy, 'price_horizon_ops_v1 must still run in default drain')
    assert.equal(opsPolicy.status, 'success')
    assert.equal(opsPolicy.deleted_rows, 1)
    const remainingRuns = (
      f.ops.prepare('SELECT run_id FROM price_horizon_projection_runs ORDER BY run_id ASC').all() as Array<{ run_id: string }>
    ).map((r) => r.run_id)
    assert.deepEqual(remainingRuns, ['proj-hot-2026'])
  } finally {
    f.close()
  }
})

test('explicit hot-window drain of market_sessions_hot_v1 fails closed with retention_hot_drain_action_not_archive_delete and deletes 0 rows', async () => {
  const f = createMultiDomainFixture()
  try {
    await assert.rejects(
      runRetentionHotWindowDrain(f.env, {
        policyIds: ['market_sessions_hot_v1'],
        businessDate: '2026-12-22',
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      }),
      /retention_hot_drain_action_not_archive_delete:market_sessions_hot_v1:retain/,
    )

    const remainingSessions = (
      f.market.prepare('SELECT session_date FROM market_trading_sessions ORDER BY session_date ASC').all() as Array<{ session_date: string }>
    ).map((r) => r.session_date)
    assert.deepEqual(remainingSessions, f.sessionDates)
    assert.equal(f.r2.objects.size, 0, 'failed-closed drain must not write any R2 archive')
  } finally {
    f.close()
  }
})

test('retentionArchiveOnly continues archiving market_trading_sessions to R2 when action=retain and deletes 0 rows', async () => {
  assert.ok(
    RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS.includes('market_sessions_hot_v1'),
    'market_sessions_hot_v1 must remain in RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS',
  )

  const f = createMultiDomainFixture()
  try {
    const result = await runRetentionArchiveOnly(f.env, {
      policyIds: ['market_sessions_hot_v1'],
      businessDate: '2026-12-22',
    })
    assert.equal(result.status, 'success')
    assert.equal(result.deleted_rows, 0)
    // Cutoff = 2026-12-22 - 730d = 2024-12-22 -> 3 rows (< 2024-12-22): 2020-05-04, 2020-05-05, 2022-06-15
    assert.equal(result.archived_rows, 3)
    assert.equal(result.policies.length, 1)
    assert.equal(result.policies[0].policy_id, 'market_sessions_hot_v1')
    assert.equal(result.policies[0].status, 'success')
    assert.equal(result.policies[0].deleted_rows, 0)

    // Verify R2 artifact payload & checksum
    assert.equal(f.r2.objects.size, 1)
    const raw = [...f.r2.objects.values()][0]
    const envelope = JSON.parse(raw)
    assert.equal(envelope.payload.policy_id, 'market_sessions_hot_v1')
    assert.equal(envelope.payload.dataset_id, 'market_trading_sessions')
    assert.equal(envelope.payload.deleted_rows, 0)
    assert.deepEqual(
      envelope.payload.rows.map((r: any) => r.session_date),
      ['2020-05-04', '2020-05-05', '2022-06-15'],
    )
    const artifactRow = f.ops.prepare(
      `SELECT checksum, checksum_verified_at, retention_class
         FROM run_artifacts WHERE domain = 'retention_market_sessions_hot_v1_market_trading_sessions'`,
    ).get() as any
    assert.ok(artifactRow)
    assert.equal(artifactRow.retention_class, 'ten_year_cold_archive')
    assert.equal(artifactRow.checksum, await sha256Text(raw))
    assert.ok(artifactRow.checksum_verified_at)

    // D1 market_trading_sessions retains all 5 rows
    const remainingSessions = (
      f.market.prepare('SELECT session_date FROM market_trading_sessions ORDER BY session_date ASC').all() as Array<{ session_date: string }>
    ).map((r) => r.session_date)
    assert.deepEqual(remainingSessions, f.sessionDates)
  } finally {
    f.close()
  }
})
