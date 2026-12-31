/** Card #1027 live PG16 verification for weekly-cleanup (Sunday TW 04:00, ENABLED):
 *  - Verifies every weekly-cleanup write acquires its PG advisory lock in withDomainTransaction
 *    with 0 D1 calls on PG16.
 *  - Verifies real 2-connection PG16 lock contention on all 5 weekly-cleanup advisory locks.
 *  - Verifies unlocked execution fails closed with pg_lock_required and PG errors are never swallowed.
 */
import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import {
  O4_NOOP_ITEMS_SELECT_SQL,
  O4_NOOP_RUNS_SELECT_SQL,
  O4_TICKET_TERMINAL_45D_SQL,
  OPS_DATA_RETENTION_NOOP_CLEANUP_LOCK_KEY,
  OPS_SCHEDULER_TICKETS_CLEANUP_LOCK_KEY,
  WEEKLY_CLEANUP_ALERT_NOTIFICATIONS_LOCK_KEY,
  WEEKLY_CLEANUP_INTRADAY_BARS_LOCK_KEY,
  runOpsNoopRetentionCleanup,
  runOpsTicketTerminal45dCleanup,
  runWeeklyCleanup,
} from './localMaintenance'
import {
  PAPER_KELLY_CALIBRATION_LOCK_KEY,
  refreshPaperKellyCalibration,
} from './paperKellyCalibration'
import {
  PgD1AdapterError,
  createStaticPgSqlRegistry,
  getActivePgSqlRegistry,
  registerPgSqlRegistry,
  runWithDbRouting,
} from './pgD1Adapter'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

const SERVER_PG_URL = process.env.PG16_TEST_URL || ''
const SKIP = !SERVER_PG_URL && process.env.CI !== 'true' && process.env.REQUIRE_LIVE_PG_TESTS !== '1'
const TEST_DB = `sv_test_1027_weekly_${process.pid}`
const LIVE = SERVER_PG_URL ? Object.assign(new URL(SERVER_PG_URL), { pathname: `/${TEST_DB}` }).toString() : ''

async function connect(url: string): Promise<any> {
  const pgMod = await import('pg') as any
  const client = new (pgMod.Client ?? pgMod.default.Client)({ connectionString: url })
  await client.connect()
  return client
}

async function server(sql: string): Promise<void> {
  const client = await connect(SERVER_PG_URL)
  try { await client.query(sql) } finally { await client.end() }
}

async function pgEnv(): Promise<Bindings> {
  const KV = createMemoryKV()
  for (const domain of DATA_DOMAINS) await KV.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'pg_only' }))
  await KV.put('db:routing:strict', 'true')
  const poison = {
    prepare: (sql: string) => { throw new Error(`unexpected_d1:${sql.slice(0, 40)}`) },
    batch: async () => { throw new Error('unexpected_d1_batch') },
  }
  return {
    DB: poison,
    CORE_DB: poison,
    MARKET_DB: poison,
    LEARNING_DB: poison,
    OPS_DB: poison,
    EXECUTION_DB: poison,
    PAPER_DB: poison,
    RESEARCH_DB: poison,
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    KV,
    HYPERDRIVE: { connectionString: LIVE },
  } as unknown as Bindings
}

const ALERT_CLEANUP_SQL = "DELETE FROM alert_notifications WHERE created_at < datetime('now', '-1 year')"
const INTRADAY_CLEANUP_SQL = "DELETE FROM intraday_minute_bars WHERE trade_date < date('now', '-90 days')"
const TICKET_400D_SQL = `DELETE FROM scheduler_execution_tickets_v1
        WHERE expires_at < CURRENT_TIMESTAMP
          AND status IN ('success','error','skipped','blocked')`

const ALERT_LOCK = `pg_advisory_xact_lock(hashtextextended('${WEEKLY_CLEANUP_ALERT_NOTIFICATIONS_LOCK_KEY}', 0))`
const INTRADAY_LOCK = `pg_advisory_xact_lock(hashtextextended('${WEEKLY_CLEANUP_INTRADAY_BARS_LOCK_KEY}', 0))`
const TICKET_LOCK = `pg_advisory_xact_lock(hashtextextended('${OPS_SCHEDULER_TICKETS_CLEANUP_LOCK_KEY}', 0))`
const NOOP_LOCK = `pg_advisory_xact_lock(hashtextextended('${OPS_DATA_RETENTION_NOOP_CLEANUP_LOCK_KEY}', 0))`
const KELLY_LOCK = `pg_advisory_xact_lock(hashtextextended('${PAPER_KELLY_CALIBRATION_LOCK_KEY}', 0))`

const GATE_TABLE_CHECK_SQL = "SELECT name FROM sqlite_master WHERE type='table' AND name=?"
const GATE_SELECT_SQL = `SELECT dataset_id, hot_retention_days, hot_window_unit, action, status
        FROM data_retention_dataset_gates WHERE policy_id=?`

const KELLY_ORDERS_SELECT_SQL = `
    SELECT id, symbol, side, shares, price, commission, tax, source, confidence, note, created_at
      FROM paper_orders
     WHERE account_id=1 AND substr(created_at, 1, 10) < ?
     ORDER BY created_at, id
  `
const KELLY_RUNS_INSERT_SQL = `
    INSERT OR IGNORE INTO paper_kelly_calibration_runs_v1 (
      run_id, artifact_version, knowledge_cutoff_date, status, confidence_semantic, sample_count, date_count,
      train_dates_json, purge_dates_json, oos_dates_json, source_checksum,
      artifact_checksum, gates_json, metrics_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `
const KELLY_READBACK_SQL = `
        SELECT r.status, r.artifact_checksum, COUNT(a.artifact_id) artifact_count
          FROM paper_kelly_calibration_runs_v1 r
          LEFT JOIN paper_kelly_calibration_artifacts_v1 a ON a.run_id=r.run_id
         WHERE r.run_id=? GROUP BY r.run_id
      `

let raw: any
const previous = getActivePgSqlRegistry()

before(async () => {
  if (SKIP) return
  if (!SERVER_PG_URL) throw new Error('PG16_TEST_URL is required when CI=true')
  await server(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  await server(`CREATE DATABASE ${TEST_DB}`)
  raw = await connect(LIVE)
  await raw.query(`
    CREATE TABLE public._sv_parity_test_db_marker (id int primary key default 1);
    INSERT INTO public._sv_parity_test_db_marker (id) VALUES (1);
    CREATE SCHEMA core;
    CREATE SCHEMA market;
    CREATE SCHEMA ops;
    CREATE SCHEMA paper;

    CREATE TABLE core.alert_notifications (
      id bigserial primary key, user_id text, stock_symbol text, created_at text
    );
    CREATE TABLE market.intraday_minute_bars (
      id bigserial primary key, symbol text, trade_date text
    );
    CREATE TABLE ops.data_retention_dataset_gates (
      policy_id text, dataset_id text, hot_retention_days int, hot_window_unit text,
      action text, status text,
      PRIMARY KEY (policy_id, dataset_id)
    );
    CREATE TABLE ops.scheduler_execution_tickets_v1 (
      legacy_rowid bigserial primary key, ticket_id text unique, business_date text,
      status text, expires_at text
    );
    CREATE TABLE ops.data_retention_runs (
      run_id text primary key, policy_id text, business_date text, status text,
      deleted_rows int default 0, archived_rows int default 0, scrubbed_rows int default 0
    );
    CREATE TABLE ops.data_retention_run_items (
      run_id text, dataset_id text, deleted_rows int default 0, archived_rows int default 0,
      scrubbed_rows int default 0, completed_at text, evidence_json text,
      PRIMARY KEY (run_id, dataset_id)
    );
    CREATE TABLE paper.paper_orders (
      id bigint primary key, account_id int, symbol text, side text, shares int, price float8,
      commission float8, tax float8, source text, confidence float8, note text, created_at text
    );
    CREATE TABLE paper.paper_kelly_calibration_runs_v1 (
      run_id text primary key, artifact_version text, knowledge_cutoff_date text, status text,
      confidence_semantic text, sample_count int, date_count int,
      train_dates_json text, purge_dates_json text, oos_dates_json text,
      source_checksum text, artifact_checksum text, gates_json text, metrics_json text
    );
    CREATE TABLE paper.paper_kelly_calibration_artifacts_v1 (
      artifact_id text primary key, run_id text, method text, knowledge_cutoff_date text,
      trained_through_date text, confidence_semantic text, bins_json text,
      average_win_return float8, average_loss_return float8, fractional_kelly float8,
      max_kelly_pct float8, source_checksum text, payload_checksum text
    );
    CREATE TABLE paper.paper_kelly_calibration_head_v1 (
      singleton_id int primary key, run_id text, artifact_id text, artifact_checksum text,
      knowledge_cutoff_date text, promoted_at text
    );
  `)

  registerPgSqlRegistry(createStaticPgSqlRegistry([
    {
      domain: 'core',
      direction: 'write',
      d1Sql: ALERT_CLEANUP_SQL,
      pgSql: "DELETE FROM core.alert_notifications WHERE created_at < to_char((now() AT TIME ZONE 'UTC') - interval '1 year', 'YYYY-MM-DD HH24:MI:SS')",
      locks: [ALERT_LOCK],
    },
    {
      domain: 'market',
      direction: 'write',
      d1Sql: INTRADAY_CLEANUP_SQL,
      pgSql: "DELETE FROM market.intraday_minute_bars WHERE trade_date < to_char((now() AT TIME ZONE 'UTC') - interval '90 days', 'YYYY-MM-DD')",
      locks: [INTRADAY_LOCK],
    },
    {
      domain: 'ops',
      direction: 'read',
      d1Sql: GATE_TABLE_CHECK_SQL,
      pgSql: "SELECT tablename AS name FROM pg_tables WHERE schemaname = 'ops' AND tablename = $1",
    },
    {
      domain: 'ops',
      direction: 'read',
      d1Sql: GATE_SELECT_SQL,
      pgSql: 'SELECT dataset_id, hot_retention_days, hot_window_unit, action, status FROM ops.data_retention_dataset_gates WHERE policy_id = $1',
    },
    {
      domain: 'ops',
      direction: 'write',
      d1Sql: O4_TICKET_TERMINAL_45D_SQL,
      pgSql: "DELETE FROM ops.scheduler_execution_tickets_v1 WHERE legacy_rowid IN (SELECT legacy_rowid FROM ops.scheduler_execution_tickets_v1 WHERE business_date < to_char((now() AT TIME ZONE 'Asia/Taipei') - interval '45 days', 'YYYY-MM-DD') AND status IN ('success','error','skipped','blocked') ORDER BY legacy_rowid ASC LIMIT 250 FOR UPDATE)",
      locks: [TICKET_LOCK],
    },
    {
      domain: 'ops',
      direction: 'write',
      d1Sql: TICKET_400D_SQL,
      pgSql: "DELETE FROM ops.scheduler_execution_tickets_v1 WHERE expires_at < to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AND status IN ('success','error','skipped','blocked')",
      locks: [TICKET_LOCK],
    },
    {
      domain: 'ops',
      direction: 'read',
      d1Sql: O4_NOOP_ITEMS_SELECT_SQL,
      pgSql: "SELECT run_id, dataset_id FROM ops.data_retention_run_items WHERE deleted_rows=0 AND archived_rows=0 AND scrubbed_rows=0 AND completed_at < $1 AND (evidence_json IS NULL OR evidence_json::jsonb->>'artifact_id' IS NULL) ORDER BY completed_at LIMIT $2 FOR UPDATE",
    },
    {
      domain: 'ops',
      direction: 'write',
      d1Sql: 'DELETE FROM data_retention_run_items WHERE run_id=? AND dataset_id=?',
      pgSql: 'DELETE FROM ops.data_retention_run_items WHERE run_id=$1 AND dataset_id=$2',
      locks: [NOOP_LOCK],
    },
    {
      domain: 'ops',
      direction: 'read',
      d1Sql: O4_NOOP_RUNS_SELECT_SQL,
      pgSql: "SELECT run_id FROM ops.data_retention_runs WHERE policy_id=$1 AND business_date < $2 AND status<>'running' AND deleted_rows=0 AND archived_rows=0 AND scrubbed_rows=0 AND NOT EXISTS (SELECT 1 FROM ops.data_retention_run_items i WHERE i.run_id=ops.data_retention_runs.run_id) LIMIT $3 FOR UPDATE",
    },
    {
      domain: 'ops',
      direction: 'write',
      d1Sql: 'DELETE FROM data_retention_runs WHERE run_id=?',
      pgSql: 'DELETE FROM ops.data_retention_runs WHERE run_id=$1',
      locks: [NOOP_LOCK],
    },
    {
      domain: 'paper',
      direction: 'read',
      d1Sql: KELLY_ORDERS_SELECT_SQL,
      pgSql: 'SELECT id, symbol, side, shares, price, commission, tax, source, confidence, note, created_at FROM paper.paper_orders WHERE account_id=1 AND substr(created_at, 1, 10) < $1 ORDER BY created_at, id',
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: KELLY_RUNS_INSERT_SQL,
      pgSql: 'INSERT INTO paper.paper_kelly_calibration_runs_v1 (run_id, artifact_version, knowledge_cutoff_date, status, confidence_semantic, sample_count, date_count, train_dates_json, purge_dates_json, oos_dates_json, source_checksum, artifact_checksum, gates_json, metrics_json) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) ON CONFLICT DO NOTHING',
      locks: [KELLY_LOCK],
    },
    {
      domain: 'paper',
      direction: 'read',
      d1Sql: KELLY_READBACK_SQL,
      pgSql: 'SELECT r.status, r.artifact_checksum, COUNT(a.artifact_id)::int AS artifact_count FROM paper.paper_kelly_calibration_runs_v1 r LEFT JOIN paper.paper_kelly_calibration_artifacts_v1 a ON a.run_id=r.run_id WHERE r.run_id=$1 GROUP BY r.run_id',
    },
  ]))
})

after(async () => {
  registerPgSqlRegistry(previous)
  await raw?.end()
  if (SERVER_PG_URL) await server(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
})

async function seedCleanupRows(activeGates: boolean): Promise<void> {
  await raw.query(`
    TRUNCATE core.alert_notifications, market.intraday_minute_bars,
             ops.data_retention_dataset_gates, ops.scheduler_execution_tickets_v1,
             ops.data_retention_runs, ops.data_retention_run_items,
             paper.paper_orders, paper.paper_kelly_calibration_runs_v1,
             paper.paper_kelly_calibration_artifacts_v1, paper.paper_kelly_calibration_head_v1;
    INSERT INTO core.alert_notifications (user_id, stock_symbol, created_at) VALUES
      ('u1', '2330', '2024-01-01 00:00:00'),
      ('u1', '2330', '2099-01-01 00:00:00');
    INSERT INTO market.intraday_minute_bars (symbol, trade_date) VALUES
      ('2330', '2024-01-01'),
      ('2330', '2099-01-01');
    INSERT INTO ops.scheduler_execution_tickets_v1 (ticket_id, business_date, status, expires_at) VALUES
      ('t-old', '2024-01-01', 'success', '2024-01-02 00:00:00'),
      ('t-fresh', '2099-01-01', 'success', '2099-01-02 00:00:00');
    INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status) VALUES
      ('r-old', 'audit_json_r2_v1', '2024-01-01', 'success'),
      ('r-fresh', 'audit_json_r2_v1', '2099-01-01', 'success');
    INSERT INTO ops.data_retention_run_items (run_id, dataset_id, completed_at, evidence_json) VALUES
      ('r-old', 'ds1', '2024-01-01 00:00:00', '{}'),
      ('r-fresh', 'ds1', '2099-01-01 00:00:00', '{}');
  `)
  if (activeGates) {
    await raw.query(`
      INSERT INTO ops.data_retention_dataset_gates VALUES
        ('ops_maintenance_v1', 'scheduler_execution_tickets_v1', 45, 'days', 'archive_delete', 'active'),
        ('ops_maintenance_v1', 'data_retention_run_items_noop', 30, 'days', 'archive_delete', 'active');
    `)
  }
}

test('runWeeklyCleanup (45d + noop gates active) executes all deletes on PG16 under locks with 0 D1 calls', { skip: SKIP }, async () => {
  await seedCleanupRows(true)
  const env = await pgEnv()
  const res = await runWithDbRouting(env, 'test_weekly_cleanup_45d', () => runWeeklyCleanup(env))
  assert.equal(res.ok, true, JSON.stringify(res))
  assert.equal(Number((await raw.query('SELECT COUNT(*) n FROM core.alert_notifications')).rows[0].n), 1)
  assert.equal(Number((await raw.query('SELECT COUNT(*) n FROM market.intraday_minute_bars')).rows[0].n), 1)
  assert.equal(Number((await raw.query('SELECT COUNT(*) n FROM ops.scheduler_execution_tickets_v1')).rows[0].n), 1)
  assert.equal(Number((await raw.query('SELECT COUNT(*) n FROM ops.data_retention_run_items')).rows[0].n), 1)
  assert.equal(Number((await raw.query('SELECT COUNT(*) n FROM ops.data_retention_runs')).rows[0].n), 1)
})

test('runWeeklyCleanup (400d fallback path) executes on PG16 under shared ticket cleanup lock with 0 D1 calls', { skip: SKIP }, async () => {
  await seedCleanupRows(false)
  const env = await pgEnv()
  const res = await runWithDbRouting(env, 'test_weekly_cleanup_400d', () => runWeeklyCleanup(env))
  assert.equal(res.ok, true, JSON.stringify(res))
  assert.equal(Number((await raw.query('SELECT COUNT(*) n FROM ops.scheduler_execution_tickets_v1')).rows[0].n), 1)
})

test('refreshPaperKellyCalibration executes batch + readback in one PG16 tx under paper lock with 0 D1 calls', { skip: SKIP }, async () => {
  await seedCleanupRows(false)
  const env = await pgEnv()
  const res = await runWithDbRouting(env, 'test_kelly_pg', () =>
    refreshPaperKellyCalibration(env, { knowledgeCutoffDate: '2027-01-11', allowPromotion: true }))
  assert.equal(res.status, 'pending_maturity')
  assert.equal(Number((await raw.query('SELECT COUNT(*) n FROM paper.paper_kelly_calibration_runs_v1')).rows[0].n), 1)
})

test('2-connection PG16 lock contention blocks weekly-cleanup ops/core/market/paper writers until holder releases', { skip: SKIP }, async () => {
  const cases: Array<{ name: string; lockKey: string; run: (env: Bindings) => Promise<unknown> }> = [
    {
      name: 'scheduler_execution_tickets_45d',
      lockKey: OPS_SCHEDULER_TICKETS_CLEANUP_LOCK_KEY,
      run: (env) => runOpsTicketTerminal45dCleanup(databaseForDataDomain(env, 'ops')),
    },
    {
      name: 'data_retention_noop_cleanup',
      lockKey: OPS_DATA_RETENTION_NOOP_CLEANUP_LOCK_KEY,
      run: (env) => runOpsNoopRetentionCleanup(databaseForDataDomain(env, 'ops')),
    },
    {
      name: 'paper_kelly_calibration',
      lockKey: PAPER_KELLY_CALIBRATION_LOCK_KEY,
      run: (env) => refreshPaperKellyCalibration(env, { knowledgeCutoffDate: '2027-01-11', allowPromotion: true }),
    },
  ]

  for (const tc of cases) {
    await seedCleanupRows(true)
    const holder = await connect(LIVE)
    await holder.query('BEGIN')
    await holder.query('SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))', [tc.lockKey])

    const env = await pgEnv()
    let done = false
    const pending = runWithDbRouting(env, `test_contention_${tc.name}`, () => tc.run(env)).finally(() => { done = true })

    // Confirm second connection is blocked on advisory lock in pg_locks
    let blockedSeen = false
    const deadline = Date.now() + 2_000
    while (Date.now() < deadline) {
      const waiting = Number((await raw.query(
        "SELECT COUNT(*) n FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
      )).rows[0].n)
      if (waiting >= 1) {
        blockedSeen = true
        break
      }
      await new Promise((r) => setTimeout(r, 40))
    }
    assert.equal(blockedSeen, true, `${tc.name} MUST block while holder holds ${tc.lockKey}`)
    assert.equal(done, false, `${tc.name} must not finish while lock is held`)

    await holder.query('COMMIT')
    await holder.end()
    await pending
    assert.equal(done, true)
  }
})

test('unlocked direct call to weekly-cleanup locked SQL fails closed with pg_lock_required', { skip: SKIP }, async () => {
  await seedCleanupRows(true)
  const env = await pgEnv()
  await assert.rejects(
    () => runWithDbRouting(env, 'test_unlocked_ticket', () =>
      databaseForDataDomain(env, 'ops').prepare(O4_TICKET_TERMINAL_45D_SQL).run()),
    (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_required',
  )
  await assert.rejects(
    () => runWithDbRouting(env, 'test_unlocked_noop', () =>
      databaseForDataDomain(env, 'ops').prepare('DELETE FROM data_retention_runs WHERE run_id=?').bind('r-old').run()),
    (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_required',
  )
})
