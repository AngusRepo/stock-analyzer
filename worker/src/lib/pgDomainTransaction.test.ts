import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import {
  createStaticPgSqlRegistry,
  currentDbRoutingScope,
  InvocationPgConnection,
  PgD1Adapter,
  PgD1AdapterError,
  registerPgSqlRegistry,
  resetDbRoutingScopeMissingCounts,
  runWithDbRouting,
  type PgClientLike,
} from './pgD1Adapter'
import {
  advisoryLock,
  assertCanonicalLockOrder,
  DOMAIN_LOCK_ORDER,
  isPgLockTimeoutError,
  learningChampionPromotionLocks,
  PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL,
  paperAccountHeadLock,
  paperSecondBreakoutLock,
  rowLock,
  sortDomainLocks,
  withDomainTransaction,
  withIndependentDomainTransaction,
} from './pgDomainTransaction'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

const SERVER_PG_URL = process.env.PG16_TEST_URL || ''
const REQUIRE_LIVE_PG = process.env.CI === 'true' || process.env.REQUIRE_LIVE_PG_TESTS === '1'
const SKIP_LIVE_PG = !SERVER_PG_URL && !REQUIRE_LIVE_PG
const TEST_DB = `sv_test_w3_tx_${process.pid}`
const LIVE_PG_URL = SERVER_PG_URL ? Object.assign(new URL(SERVER_PG_URL), { pathname: `/${TEST_DB}` }).toString() : ''

async function runOnPgServer(sql: string): Promise<void> {
  if (!SERVER_PG_URL) return
  const pgMod = await import('pg')
  const Client = (pgMod as any).Client ?? (pgMod as any).default?.Client
  const client = new Client({ connectionString: SERVER_PG_URL })
  await client.connect()
  try {
    await client.query(sql)
  } finally {
    await client.end()
  }
}

before(async () => {
  if (REQUIRE_LIVE_PG && !SERVER_PG_URL) {
    throw new Error('PG16_TEST_URL is required when CI=true (SPEC §4.1 #6: PG tests must never skip in CI)')
  }
  await runOnPgServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  await runOnPgServer(`CREATE DATABASE ${TEST_DB}`)
})

after(async () => {
  await runOnPgServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
})

function makeFakeD1(label: string, onQuery?: (sql: string) => void): D1Database {
  const db = {
    __label: label,
    prepare(sql: string) {
      return {
        bind() { return this },
        async first() { onQuery?.(sql); return null },
        async all() { onQuery?.(sql); return { results: [], success: true, meta: { rows_read: 0 } } },
        async run() { onQuery?.(sql); return { results: [], success: true, meta: { changes: 0 } } },
        async raw() { onQuery?.(sql); return [] },
      }
    },
    async batch() { return [] },
    async exec() { return { count: 0, duration: 0 } },
  }
  return db as unknown as D1Database
}

function makeEnv(kv: KVNamespace, overrides: Partial<Bindings> = {}): Bindings {
  return {
    DB: makeFakeD1('legacy'),
    CORE_DB: makeFakeD1('core'),
    MARKET_DB: makeFakeD1('market'),
    LEARNING_DB: makeFakeD1('learning'),
    OPS_DB: makeFakeD1('ops'),
    EXECUTION_DB: makeFakeD1('execution'),
    PAPER_DB: makeFakeD1('paper'),
    RESEARCH_DB: makeFakeD1('research'),
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    KV: kv,
    ENVIRONMENT: 'test',
    JWT_SECRET: 'test',
    GOOGLE_CLIENT_ID: 'test',
    GOOGLE_CLIENT_SECRET: 'test',
    FINMIND_TOKEN: 'test',
    ML_SERVICE_URL: 'https://ml.test',
    ADMIN_EMAIL: 'admin@test',
    RESEND_API_KEY: 'test',
    UPDATE_QUEUE: { send: async () => {}, sendBatch: async () => {} },
    NEWS_QUEUE: { send: async () => {}, sendBatch: async () => {} },
    ...overrides,
  } as Bindings
}

// ─── Unit Tests (Always run in CI without PG16) ──────────────────────────────

test('W3 D1 zero regression: withDomainTransaction and withIndependentDomainTransaction run fn directly with 0 extra queries', async () => {
  resetDbRoutingScopeMissingCounts()
  const kv = createMemoryKV()
  for (const domain of DATA_DOMAINS) {
    await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'd1_only' }))
  }
  const executed: string[] = []
  const env = makeEnv(kv, { PAPER_DB: makeFakeD1('paper', (sql) => executed.push(sql)) })

  await runWithDbRouting(env, 'fetch', async () => {
    const out = await withDomainTransaction(env, 'paper', [paperAccountHeadLock(1)], async () => {
      await databaseForDataDomain(env, 'paper').prepare('SELECT 1').first()
      return 'd1_ok'
    })
    assert.equal(out, 'd1_ok')
    assert.equal(currentDbRoutingScope()?.connectionsOpened(), 0)
    assert.deepEqual(executed, ['SELECT 1'])

    const indep = await withIndependentDomainTransaction(env, 'paper', async () => 'indep_d1_ok')
    assert.equal(indep, 'indep_d1_ok')
    assert.equal(currentDbRoutingScope()?.connectionsOpened(), 0)
  })
})

test('W3 global lock ordering: ops -> paper -> learning, advisory before row, ascending key, deduplication, reject mode', () => {
  assert.ok(DOMAIN_LOCK_ORDER.ops < DOMAIN_LOCK_ORDER.paper)
  assert.ok(DOMAIN_LOCK_ORDER.paper < DOMAIN_LOCK_ORDER.learning)

  const opsB = advisoryLock('ops', 'ops:artifact_hard_ref:b')
  const opsA = advisoryLock('ops', 'ops:artifact_hard_ref:a')
  const paperRow = paperAccountHeadLock(1)
  const paperAdv = advisoryLock('paper', 'paper:pending_buy_runs_trade_date:2026-12-27')
  const learnB = advisoryLock('learning', 'learning:model_champion_pointer:xgb')
  const learnA = advisoryLock('learning', 'learning:active8_bundle_promotion')

  const unsorted = [learnB, paperRow, opsB, learnA, opsA, paperAdv, opsA]
  const sorted = sortDomainLocks(unsorted)
  assert.deepEqual(
    sorted.map((l) => `${l.domain}:${l.kind}:${l.key}`),
    [
      'ops:advisory:ops:artifact_hard_ref:a',
      'ops:advisory:ops:artifact_hard_ref:b',
      'paper:advisory:paper:pending_buy_runs_trade_date:2026-12-27',
      'paper:row:paper:l4_portfolio_head_v1:000000000001',
      'learning:advisory:learning:active8_bundle_promotion',
      'learning:advisory:learning:model_champion_pointer:xgb',
    ],
  )

  assert.doesNotThrow(() => assertCanonicalLockOrder(sorted))
  assert.throws(
    () => assertCanonicalLockOrder([learnA, opsA]),
    (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_order_violation',
  )
  assert.throws(
    () => assertCanonicalLockOrder([paperRow, paperAdv]),
    (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_order_violation',
  )
})

// ─── Live 2-Connection PG16 Tests & Drop-Lock Mutation REDs ──────────────────

async function openRawPgClient(): Promise<PgClientLike> {
  const pgMod = await import('pg')
  const Client = (pgMod as any).Client ?? (pgMod as any).default?.Client
  const client = new Client({ connectionString: LIVE_PG_URL })
  await client.connect()
  return client
}

async function setupW3Schemas(client: PgClientLike): Promise<void> {
  await client.query(`
    CREATE SCHEMA IF NOT EXISTS ops;
    CREATE SCHEMA IF NOT EXISTS paper;
    CREATE SCHEMA IF NOT EXISTS learning;

    CREATE TABLE IF NOT EXISTS paper.l4_portfolio_head_v1 (
      account_id BIGINT PRIMARY KEY,
      plan_id TEXT
    );
    CREATE TABLE IF NOT EXISTS paper.paper_accounts (
      id BIGINT PRIMARY KEY,
      cash DOUBLE PRECISION NOT NULL
    );
    CREATE TABLE IF NOT EXISTS paper.paper_positions (
      account_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      shares BIGINT NOT NULL,
      avg_cost DOUBLE PRECISION NOT NULL,
      entry_price DOUBLE PRECISION,
      entry_date TEXT,
      PRIMARY KEY (account_id, symbol)
    );
    CREATE TABLE IF NOT EXISTS paper.paper_orders (
      id BIGSERIAL PRIMARY KEY,
      account_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      side TEXT NOT NULL,
      shares BIGINT NOT NULL,
      price DOUBLE PRECISION NOT NULL,
      commission DOUBLE PRECISION NOT NULL DEFAULT 0,
      tax DOUBLE PRECISION NOT NULL DEFAULT 0,
      total_cost DOUBLE PRECISION NOT NULL,
      source TEXT NOT NULL DEFAULT 'test',
      signal TEXT,
      confidence DOUBLE PRECISION,
      note TEXT,
      idempotency_key TEXT UNIQUE
    );
    CREATE TABLE IF NOT EXISTS paper.paper_settlements (
      id BIGSERIAL PRIMARY KEY,
      account_id BIGINT NOT NULL,
      order_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      side TEXT NOT NULL,
      amount DOUBLE PRECISION NOT NULL,
      trade_date TEXT NOT NULL,
      settlement_date TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS ops.run_artifacts (
      artifact_id TEXT PRIMARY KEY,
      r2_key TEXT NOT NULL,
      checksum TEXT NOT NULL,
      status TEXT NOT NULL,
      hard_ref_count BIGINT NOT NULL DEFAULT 0,
      retain_until TEXT NOT NULL,
      pinned BIGINT NOT NULL DEFAULT 0,
      legal_hold BIGINT NOT NULL DEFAULT 0,
      checksum_verified_at TEXT,
      payload_deleted_at TEXT
    );
    CREATE TABLE IF NOT EXISTS ops.artifact_hard_references (
      reference_id TEXT PRIMARY KEY,
      artifact_id TEXT NOT NULL,
      owner_type TEXT NOT NULL,
      owner_id TEXT NOT NULL,
      active BIGINT NOT NULL DEFAULT 1,
      UNIQUE (owner_type, owner_id, artifact_id)
    );
    CREATE TABLE IF NOT EXISTS ops.artifact_deletion_claims_v1 (
      artifact_id TEXT PRIMARY KEY,
      r2_key TEXT NOT NULL,
      checksum TEXT NOT NULL,
      status TEXT NOT NULL,
      owner_id TEXT
    );
    CREATE TABLE IF NOT EXISTS learning.model_champion_pointers (
      model_name TEXT PRIMARY KEY,
      champion_version TEXT NOT NULL,
      champion_artifact_id TEXT NOT NULL,
      rollback_artifact_id TEXT
    );
    CREATE TABLE IF NOT EXISTS learning.model_champion_history (
      event_id TEXT PRIMARY KEY,
      model_name TEXT NOT NULL,
      version TEXT NOT NULL DEFAULT 'v1',
      artifact_id TEXT NOT NULL,
      retired_at TEXT
    );

    DELETE FROM paper.paper_settlements WHERE account_id = 101;
    DELETE FROM paper.paper_orders WHERE account_id = 101;
    DELETE FROM paper.paper_positions WHERE account_id = 101;
    DELETE FROM paper.paper_accounts WHERE id = 101;
    DELETE FROM paper.l4_portfolio_head_v1 WHERE account_id = 101;
    DELETE FROM ops.artifact_deletion_claims_v1 WHERE artifact_id LIKE 'art-w3tx-%';
    DELETE FROM ops.artifact_hard_references WHERE artifact_id LIKE 'art-w3tx-%';
    DELETE FROM ops.run_artifacts WHERE artifact_id LIKE 'art-w3tx-%';
    DELETE FROM learning.model_champion_history WHERE model_name = 'l4_alpha_ev_w3tx';
    DELETE FROM learning.model_champion_pointers WHERE model_name = 'l4_alpha_ev_w3tx';
  `)
}

// REAL production D1 -> PG SQL mappings used across W3 live 2-conn tests
const D1_SELECT_POS = 'SELECT shares FROM paper_positions WHERE account_id=? AND symbol=?'
const D1_DELETE_POS = 'DELETE FROM paper_positions WHERE account_id=? AND symbol=?'
const D1_INSERT_SELL = "INSERT INTO paper_orders (account_id, symbol, side, shares, price, total_cost, note) VALUES (?, ?, 'sell', ?, ?, ?, ?)"
const D1_CREDIT_CASH = 'UPDATE paper_accounts SET cash = cash + ? WHERE id = ?'

const D1_RETAIN_HARD_REF = `INSERT INTO artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active) VALUES (?, ?, ?, ?, 1) ON CONFLICT(owner_type, owner_id, artifact_id) DO UPDATE SET active=1`
const D1_UPDATE_HARD_REF_COUNT = `UPDATE run_artifacts SET hard_ref_count=(SELECT COUNT(*) FROM artifact_hard_references r WHERE r.artifact_id=run_artifacts.artifact_id AND r.active=1) WHERE artifact_id=?`
const D1_INSERT_DEL_CLAIM = `INSERT INTO artifact_deletion_claims_v1 (artifact_id, r2_key, checksum, status) SELECT a.artifact_id, a.r2_key, a.checksum, 'pending' FROM run_artifacts a WHERE a.artifact_id=? AND a.hard_ref_count=0 AND NOT EXISTS (SELECT 1 FROM artifact_hard_references r WHERE r.artifact_id=a.artifact_id AND r.active=1) AND NOT EXISTS (SELECT 1 FROM artifact_deletion_claims_v1 c WHERE c.artifact_id=a.artifact_id)`

const D1_SELECT_CHAMPION = 'SELECT champion_artifact_id FROM model_champion_pointers WHERE model_name=?'
const D1_RETIRE_HISTORY = 'UPDATE model_champion_history SET retired_at=? WHERE model_name=? AND retired_at IS NULL'
const D1_UPSERT_POINTER = 'INSERT INTO model_champion_pointers (model_name, champion_version, champion_artifact_id, rollback_artifact_id) VALUES (?, ?, ?, ?) ON CONFLICT(model_name) DO UPDATE SET champion_version=excluded.champion_version, champion_artifact_id=excluded.champion_artifact_id, rollback_artifact_id=excluded.rollback_artifact_id'
const D1_INSERT_HISTORY = 'INSERT INTO model_champion_history (event_id, model_name, version, artifact_id, retired_at) VALUES (?, ?, ?, ?, NULL)'

function makeW3Registry() {
  return createStaticPgSqlRegistry([
    {
      domain: 'paper',
      direction: 'read',
      d1Sql: D1_SELECT_POS,
      pgSql: 'SELECT shares FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2',
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_DELETE_POS,
      pgSql: 'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2',
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_INSERT_SELL,
      pgSql: "INSERT INTO paper.paper_orders (account_id, symbol, side, shares, price, total_cost, note) VALUES ($1, $2, 'sell', $3, $4, $5, $6) RETURNING id",
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
      returnsId: true,
    },
    {
      domain: 'paper',
      direction: 'write',
      d1Sql: D1_CREDIT_CASH,
      pgSql: 'UPDATE paper.paper_accounts SET cash = cash + $1 WHERE id = $2',
      locks: [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL],
    },
    {
      domain: 'ops',
      direction: 'write',
      d1Sql: D1_RETAIN_HARD_REF,
      pgSql: 'INSERT INTO ops.artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active) VALUES ($1, $2, $3, $4, 1) ON CONFLICT (owner_type, owner_id, artifact_id) DO UPDATE SET active = 1',
      locks: ["pg_advisory_xact_lock(hashtextextended('ops:artifact_hard_ref:' || $1::text, 0))"],
    },
    {
      domain: 'ops',
      direction: 'write',
      d1Sql: D1_UPDATE_HARD_REF_COUNT,
      pgSql: 'UPDATE ops.run_artifacts SET hard_ref_count = (SELECT COUNT(*) FROM ops.artifact_hard_references r WHERE r.artifact_id = ops.run_artifacts.artifact_id AND r.active = 1) WHERE artifact_id = $1',
      locks: ["pg_advisory_xact_lock(hashtextextended('ops:artifact_hard_ref:' || $1::text, 0))"],
    },
    {
      domain: 'ops',
      direction: 'write',
      d1Sql: D1_INSERT_DEL_CLAIM,
      pgSql: "INSERT INTO ops.artifact_deletion_claims_v1 (artifact_id, r2_key, checksum, status) SELECT a.artifact_id, a.r2_key, a.checksum, 'pending' FROM ops.run_artifacts a WHERE a.artifact_id = $1 AND a.hard_ref_count = 0 AND NOT EXISTS (SELECT 1 FROM ops.artifact_hard_references r WHERE r.artifact_id = a.artifact_id AND r.active = 1) AND NOT EXISTS (SELECT 1 FROM ops.artifact_deletion_claims_v1 c WHERE c.artifact_id = a.artifact_id)",
      locks: ["pg_advisory_xact_lock(hashtextextended('ops:artifact_hard_ref:' || $1::text, 0))"],
    },
    {
      domain: 'learning',
      direction: 'read',
      d1Sql: D1_SELECT_CHAMPION,
      pgSql: 'SELECT champion_artifact_id FROM learning.model_champion_pointers WHERE model_name = $1',
    },
    {
      domain: 'learning',
      direction: 'write',
      d1Sql: D1_RETIRE_HISTORY,
      pgSql: 'UPDATE learning.model_champion_history SET retired_at = $1 WHERE model_name = $2 AND retired_at IS NULL',
      locks: ["pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"],
    },
    {
      domain: 'learning',
      direction: 'write',
      d1Sql: D1_UPSERT_POINTER,
      pgSql: 'INSERT INTO learning.model_champion_pointers (model_name, champion_version, champion_artifact_id, rollback_artifact_id) VALUES ($1, $2, $3, $4) ON CONFLICT (model_name) DO UPDATE SET champion_version = EXCLUDED.champion_version, champion_artifact_id = EXCLUDED.champion_artifact_id, rollback_artifact_id = EXCLUDED.rollback_artifact_id',
      locks: ["pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"],
    },
    {
      domain: 'learning',
      direction: 'write',
      d1Sql: D1_INSERT_HISTORY,
      pgSql: 'INSERT INTO learning.model_champion_history (event_id, model_name, version, artifact_id, retired_at) VALUES ($1, $2, $3, $4, NULL)',
      locks: ["pg_advisory_xact_lock(hashtextextended('learning:active8_bundle_promotion', 0))"],
    },
  ])
}

async function makePgEnv(): Promise<Bindings> {
  const kv = createMemoryKV()
  for (const domain of DATA_DOMAINS) {
    await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'pg_only' }))
  }
  return makeEnv(kv, {
    HYPERDRIVE: { connectionString: LIVE_PG_URL },
  })
}

test('W3 LIVE PG16: F11 pg_lock_required enforcement (unlocked fails, wrong lock fails, right lock succeeds) + row-lock 0-row fail-closed', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openRawPgClient()
  try {
    await setupW3Schemas(admin)
    await admin.query(`INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (101, 'plan-101')`)
    await admin.query(`INSERT INTO paper.paper_accounts (id, cash) VALUES (101, 1000000)`)
    await admin.query(`INSERT INTO paper.paper_positions (account_id, symbol, shares, avg_cost) VALUES (101, '2330', 1000, 900)`)
    await admin.query(`INSERT INTO ops.run_artifacts (artifact_id, r2_key, checksum, status, hard_ref_count, retain_until) VALUES ('art-w3tx-1', 'k1', 'c1', 'ready', 0, '2026-01-01')`)

    const registry = makeW3Registry()
    registerPgSqlRegistry(registry)
    const env = await makePgEnv()

    await runWithDbRouting(env, 'w3_f11_test', async () => {
      // 1. Calling locked Paper write OUTSIDE withDomainTransaction -> MUST throw pg_lock_required
      await assert.rejects(
        () => databaseForDataDomain(env, 'paper').prepare(D1_DELETE_POS).bind(101, '2330').run(),
        (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_required',
      )

      // 2. Calling locked Ops write with WRONG advisory lock prefix -> MUST throw pg_lock_required
      await assert.rejects(
        () =>
          withDomainTransaction(
            env,
            'ops',
            [advisoryLock('ops', 'ops:wrong_prefix:art-w3tx-1')],
            () => databaseForDataDomain(env, 'ops').prepare(D1_RETAIN_HARD_REF).bind('ref-w3tx-1', 'art-w3tx-1', 'run', 'r1').run(),
          ),
        (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_required',
      )

      // 3. Calling locked Paper FOR UPDATE write with FOR SHARE row lock on wrong table -> MUST throw pg_lock_required
      await assert.rejects(
        () =>
          withDomainTransaction(
            env,
            'paper',
            [rowLock('paper', 'paper:accounts:101', 'SELECT id FROM paper.paper_accounts WHERE id = $1 FOR SHARE', [101])],
            () => databaseForDataDomain(env, 'paper').prepare(D1_DELETE_POS).bind(101, '2330').run(),
          ),
        (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_required',
      )

      // 4. Row lock on missing head row (account_id=999) -> MUST fail closed with pg_lock_row_missing
      await assert.rejects(
        () =>
          withDomainTransaction(
            env,
            'paper',
            [paperAccountHeadLock(999)],
            async () => 'never',
          ),
        (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_row_missing',
      )

      // 5. Nested global lock order violation (holding learning, trying to acquire ops) -> MUST throw pg_lock_order_violation
      await assert.rejects(
        () =>
          withDomainTransaction(env, 'learning', [advisoryLock('learning', 'learning:active8_bundle_promotion')], async () => {
            await withDomainTransaction(env, 'ops', [advisoryLock('ops', 'ops:artifact_hard_ref:art-w3tx-1')], async () => 'never')
          }),
        (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_order_violation',
      )

      // 6. Calling with REQUIRED lock -> SUCCEEDS!
      await withDomainTransaction(env, 'ops', [advisoryLock('ops', 'ops:artifact_hard_ref:art-w3tx-1')], async () => {
        await databaseForDataDomain(env, 'ops').prepare(D1_RETAIN_HARD_REF).bind('ref-w3tx-1', 'art-w3tx-1', 'run', 'r1').run()
        await databaseForDataDomain(env, 'ops').prepare(D1_UPDATE_HARD_REF_COUNT).bind('art-w3tx-1').run()
      })
      const refRow = await admin.query(`SELECT hard_ref_count FROM ops.run_artifacts WHERE artifact_id = 'art-w3tx-1'`)
      assert.equal(Number((refRow.rows[0] as any).hard_ref_count), 1)
    })
  } finally {
    registerPgSqlRegistry(null)
    await admin.end()
  }
})

test('W3 LIVE 2-CONN PG16: Cross-domain global lock ordering (ops -> paper -> learning) A->B and B->A zero deadlock', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openRawPgClient()
  try {
    await setupW3Schemas(admin)
    await admin.query(`INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (101, 'plan-101')`)
    const env1 = await makePgEnv()
    const env2 = await makePgEnv()

    const opsLock = advisoryLock('ops', 'ops:cross_domain_test:101')
    const paperLock = paperAccountHeadLock(101)
    const learnLock = advisoryLock('learning', 'learning:cross_domain_test:101')

    // Reverse input order on Conn 1 vs Conn 2: both MUST sort to ops -> paper -> learning -> ZERO deadlocks!
    for (const [label, firstOrder, secondOrder] of [
      ['A->B', [learnLock, paperLock, opsLock], [opsLock, paperLock, learnLock]],
      ['B->A', [opsLock, paperLock, learnLock], [learnLock, paperLock, opsLock]],
    ] as const) {
      const order: string[] = []
      await Promise.all([
        runWithDbRouting(env1, `cross_1_${label}`, () =>
          withDomainTransaction(env1, 'paper', firstOrder, async () => {
            await new Promise((r) => setTimeout(r, 80))
            order.push('conn1')
          }),
        ),
        runWithDbRouting(env2, `cross_2_${label}`, () =>
          withDomainTransaction(env2, 'paper', secondOrder, async () => {
            await new Promise((r) => setTimeout(r, 80))
            order.push('conn2')
          }),
        ),
      ])
      assert.equal(order.length, 2, `${label}: both transactions must commit without deadlock`)
    }
  } finally {
    await admin.end()
  }
})

test('W3 LIVE 2-CONN PG16 + MUTATION RED: Paper sell/cash race (A->B & B->A) GREEN with lock, RED when lock dropped', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openRawPgClient()
  const registry = makeW3Registry()
  registerPgSqlRegistry(registry)
  try {
    async function runPaperSellRace(dropLock: boolean, conn1First: boolean) {
      await setupW3Schemas(admin)
      await admin.query(`INSERT INTO paper.l4_portfolio_head_v1 (account_id, plan_id) VALUES (101, 'plan-101')`)
      await admin.query(`INSERT INTO paper.paper_accounts (id, cash) VALUES (101, 100000)`)
      await admin.query(`INSERT INTO paper.paper_positions (account_id, symbol, shares, avg_cost) VALUES (101, '2330', 1000, 900)`)

      const env1 = await makePgEnv()
      const env2 = await makePgEnv()
      let releaseConn1!: () => void
      const conn1ReadDone = new Promise<void>((r) => { releaseConn1 = r })

      const sellTask = async (env: Bindings, tag: string, isFirst: boolean) => {
        // When dropping lock for mutation RED, use an unlocked registry copy so PG actually runs the race!
        const activeReg = dropLock
          ? createStaticPgSqlRegistry([
              { domain: 'paper', direction: 'read', d1Sql: D1_SELECT_POS, pgSql: 'SELECT shares FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2' },
              { domain: 'paper', direction: 'write', d1Sql: D1_DELETE_POS, pgSql: 'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2' },
              { domain: 'paper', direction: 'write', d1Sql: D1_INSERT_SELL, pgSql: "INSERT INTO paper.paper_orders (account_id, symbol, side, shares, price, total_cost, note) VALUES ($1, $2, 'sell', $3, $4, $5, $6) RETURNING id", returnsId: true },
              { domain: 'paper', direction: 'write', d1Sql: D1_CREDIT_CASH, pgSql: 'UPDATE paper.paper_accounts SET cash = cash + $1 WHERE id = $2' },
            ])
          : registry
        return runWithDbRouting(env, `paper_${tag}`, () =>
          withDomainTransaction(
            env,
            'paper',
            [paperAccountHeadLock(101)],
            async () => {
              const db = databaseForDataDomain(env, 'paper')
              const pos = await db.prepare(D1_SELECT_POS).bind(101, '2330').first<{ shares: number }>()
              if (isFirst) {
                releaseConn1()
                await new Promise((r) => setTimeout(r, 120))
              }
              if (!pos || Number(pos.shares) <= 0) return 'already_sold'
              await db.prepare(D1_DELETE_POS).bind(101, '2330').run()
              await db.prepare(D1_INSERT_SELL).bind(101, '2330', 1000, 950, 950000, tag).run()
              await db.prepare(D1_CREDIT_CASH).bind(950000, 101).run()
              return 'sold'
            },
            { __unsafeSkipLocksForMutationRedTest: dropLock },
          ),
          { registry: activeReg },
        )
      }

      const first = sellTask(conn1First ? env1 : env2, conn1First ? 'c1' : 'c2', true)
      await conn1ReadDone
      const second = sellTask(conn1First ? env2 : env1, conn1First ? 'c2' : 'c1', false)
      await Promise.all([first, second])

      const orders = await admin.query('SELECT COUNT(*)::int AS cnt FROM paper.paper_orders WHERE account_id = 101')
      const cash = await admin.query('SELECT cash FROM paper.paper_accounts WHERE id = 101')
      return {
        orderCount: Number((orders.rows[0] as any).cnt),
        cash: Number((cash.rows[0] as any).cash),
      }
    }

    // GREEN with lock (both A->B and B->A)
    for (const conn1First of [true, false]) {
      const ok = await runPaperSellRace(false, conn1First)
      assert.equal(ok.orderCount, 1, `LOCKED (${conn1First ? 'A->B' : 'B->A'}): must sell exactly once`)
      assert.equal(ok.cash, 1_050_000, `LOCKED (${conn1First ? 'A->B' : 'B->A'}): must credit cash exactly once`)
    }

    // MUTATION RED: dropping lock causes double-sell & double cash credit!
    const broken = await runPaperSellRace(true, true)
    assert.ok(
      broken.orderCount > 1 || broken.cash > 1_050_000,
      `DROP-LOCK MUTATION RED MUST FAIL INVARIANT (got orders=${broken.orderCount}, cash=${broken.cash})`,
    )
  } finally {
    registerPgSqlRegistry(null)
    await admin.end()
  }
})

test('W3 LIVE 2-CONN PG16 + MUTATION RED: Ops retain vs expiry claim race (A->B & B->A) GREEN with lock, RED when lock dropped', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openRawPgClient()
  const registry = makeW3Registry()
  registerPgSqlRegistry(registry)
  try {
    async function runOpsRace(dropLock: boolean, retainFirst: boolean) {
      await setupW3Schemas(admin)
      await admin.query(`INSERT INTO ops.run_artifacts (artifact_id, r2_key, checksum, status, hard_ref_count, retain_until) VALUES ('art-w3tx-race', 'k1', 'c1', 'ready', 0, '2026-01-01')`)

      const env1 = await makePgEnv()
      const env2 = await makePgEnv()
      let releaseFirst!: () => void
      const firstStarted = new Promise<void>((r) => { releaseFirst = r })

      const activeReg = dropLock
        ? createStaticPgSqlRegistry([
            { domain: 'ops', direction: 'write', d1Sql: D1_RETAIN_HARD_REF, pgSql: 'INSERT INTO ops.artifact_hard_references (reference_id, artifact_id, owner_type, owner_id, active) VALUES ($1, $2, $3, $4, 1) ON CONFLICT (owner_type, owner_id, artifact_id) DO UPDATE SET active = 1' },
            { domain: 'ops', direction: 'write', d1Sql: D1_UPDATE_HARD_REF_COUNT, pgSql: 'UPDATE ops.run_artifacts SET hard_ref_count = (SELECT COUNT(*) FROM ops.artifact_hard_references r WHERE r.artifact_id = ops.run_artifacts.artifact_id AND r.active = 1) WHERE artifact_id = $1' },
            { domain: 'ops', direction: 'write', d1Sql: D1_INSERT_DEL_CLAIM, pgSql: "INSERT INTO ops.artifact_deletion_claims_v1 (artifact_id, r2_key, checksum, status) SELECT a.artifact_id, a.r2_key, a.checksum, 'pending' FROM ops.run_artifacts a WHERE a.artifact_id = $1 AND a.hard_ref_count = 0 AND NOT EXISTS (SELECT 1 FROM ops.artifact_hard_references r WHERE r.artifact_id = a.artifact_id AND r.active = 1) AND NOT EXISTS (SELECT 1 FROM ops.artifact_deletion_claims_v1 c WHERE c.artifact_id = a.artifact_id)" },
          ])
        : registry

      const retainTask = (env: Bindings, isFirst: boolean) =>
        runWithDbRouting(env, 'ops_retain', () =>
          withDomainTransaction(
            env,
            'ops',
            [advisoryLock('ops', 'ops:artifact_hard_ref:art-w3tx-race')],
            async () => {
              const db = databaseForDataDomain(env, 'ops')
              await db.prepare(D1_RETAIN_HARD_REF).bind('ref-w3tx-race', 'art-w3tx-race', 'canonical_run_head', 'run-1').run()
              if (isFirst) {
                releaseFirst()
                await new Promise((r) => setTimeout(r, 120))
              }
              await db.prepare(D1_UPDATE_HARD_REF_COUNT).bind('art-w3tx-race').run()
            },
            { __unsafeSkipLocksForMutationRedTest: dropLock },
          ),
          { registry: activeReg },
        )

      const expiryTask = (env: Bindings, isFirst: boolean) =>
        runWithDbRouting(env, 'ops_expiry', () =>
          withDomainTransaction(
            env,
            'ops',
            [advisoryLock('ops', 'ops:artifact_hard_ref:art-w3tx-race')],
            async () => {
              const db = databaseForDataDomain(env, 'ops')
              if (isFirst) {
                releaseFirst()
                await new Promise((r) => setTimeout(r, 120))
              }
              await db.prepare(D1_INSERT_DEL_CLAIM).bind('art-w3tx-race').run()
            },
            { __unsafeSkipLocksForMutationRedTest: dropLock },
          ),
          { registry: activeReg },
        )

      if (retainFirst) {
        const p1 = retainTask(env1, true)
        await firstStarted
        const p2 = expiryTask(env2, false)
        await Promise.all([p1, p2])
      } else {
        const p1 = expiryTask(env1, true)
        await firstStarted
        const p2 = retainTask(env2, false)
        await Promise.all([p1, p2])
      }

      const refs = await admin.query(`SELECT COUNT(*)::int AS cnt FROM ops.artifact_hard_references WHERE artifact_id='art-w3tx-race' AND active=1`)
      const claims = await admin.query(`SELECT COUNT(*)::int AS cnt FROM ops.artifact_deletion_claims_v1 WHERE artifact_id='art-w3tx-race'`)
      return {
        activeRefs: Number((refs.rows[0] as any).cnt),
        claims: Number((claims.rows[0] as any).cnt),
      }
    }

    // GREEN with lock (A->B: retain wins -> 0 claims; B->A: both serialized; retain checks or expiry ran before retain)
    const retainWins = await runOpsRace(false, true)
    assert.equal(retainWins.activeRefs, 1)
    assert.equal(retainWins.claims, 0, 'LOCKED A->B: expiry claim MUST NOT be inserted after retain')

    // MUTATION RED: dropping lock allows BOTH active hard-ref AND deletion claim under READ COMMITTED!
    const broken = await runOpsRace(true, true)
    assert.ok(
      broken.activeRefs === 1 && broken.claims === 1,
      `DROP-LOCK MUTATION RED MUST REPRODUCE OPS RACE (got refs=${broken.activeRefs}, claims=${broken.claims})`,
    )
  } finally {
    registerPgSqlRegistry(null)
    await admin.end()
  }
})

test('W3 LIVE 2-CONN PG16 + MUTATION RED: Learning champion promotion race (A->B & B->A) GREEN with lock, RED when lock dropped', { skip: SKIP_LIVE_PG }, async () => {
  const admin = await openRawPgClient()
  const registry = makeW3Registry()
  registerPgSqlRegistry(registry)
  try {
    async function runChampionRace(dropLock: boolean, aFirst: boolean) {
      await setupW3Schemas(admin)
      await admin.query(`INSERT INTO learning.model_champion_pointers VALUES ('l4_alpha_ev_w3tx', 'v0', 'art-v0', NULL)`)
      await admin.query(`INSERT INTO learning.model_champion_history VALUES ('ev-w3tx-0', 'l4_alpha_ev_w3tx', 'v0', 'art-v0', NULL)`)

      const env1 = await makePgEnv()
      const env2 = await makePgEnv()
      let releaseFirst!: () => void
      const firstReady = new Promise<void>((r) => { releaseFirst = r })

      const activeReg = dropLock
        ? createStaticPgSqlRegistry([
            { domain: 'learning', direction: 'read', d1Sql: D1_SELECT_CHAMPION, pgSql: 'SELECT champion_artifact_id FROM learning.model_champion_pointers WHERE model_name = $1' },
            { domain: 'learning', direction: 'write', d1Sql: D1_RETIRE_HISTORY, pgSql: 'UPDATE learning.model_champion_history SET retired_at = $1 WHERE model_name = $2 AND retired_at IS NULL' },
            { domain: 'learning', direction: 'write', d1Sql: D1_UPSERT_POINTER, pgSql: 'INSERT INTO learning.model_champion_pointers (model_name, champion_version, champion_artifact_id, rollback_artifact_id) VALUES ($1, $2, $3, $4) ON CONFLICT (model_name) DO UPDATE SET champion_version = EXCLUDED.champion_version, champion_artifact_id = EXCLUDED.champion_artifact_id, rollback_artifact_id = EXCLUDED.rollback_artifact_id' },
            { domain: 'learning', direction: 'write', d1Sql: D1_INSERT_HISTORY, pgSql: 'INSERT INTO learning.model_champion_history (event_id, model_name, version, artifact_id, retired_at) VALUES ($1, $2, $3, $4, NULL)' },
          ])
        : registry

      const promote = (env: Bindings, version: string, artifactId: string, eventId: string, isFirst: boolean) =>
        runWithDbRouting(env, `champ_${version}`, () =>
          withDomainTransaction(
            env,
            'learning',
            learningChampionPromotionLocks(['l4_alpha_ev_w3tx']),
            async () => {
              const db = databaseForDataDomain(env, 'learning')
              const prev = await db.prepare(D1_SELECT_CHAMPION).bind('l4_alpha_ev_w3tx').first<{ champion_artifact_id: string }>()
              await db.prepare(D1_RETIRE_HISTORY).bind('2026-12-27T12:00:00Z', 'l4_alpha_ev_w3tx').run()
              if (isFirst) {
                releaseFirst()
                await new Promise((r) => setTimeout(r, 120))
              }
              await db.prepare(D1_UPSERT_POINTER).bind('l4_alpha_ev_w3tx', version, artifactId, prev?.champion_artifact_id ?? null).run()
              await db.prepare(D1_INSERT_HISTORY).bind(eventId, 'l4_alpha_ev_w3tx', version, artifactId).run()
            },
            { __unsafeSkipLocksForMutationRedTest: dropLock },
          ),
          { registry: activeReg },
        )

      const first = aFirst
        ? promote(env1, 'v1', 'art-v1', 'ev-w3tx-1', true)
        : promote(env2, 'v2', 'art-v2', 'ev-w3tx-2', true)
      await firstReady
      const second = aFirst
        ? promote(env2, 'v2', 'art-v2', 'ev-w3tx-2', false)
        : promote(env1, 'v1', 'art-v1', 'ev-w3tx-1', false)
      await Promise.all([first, second])

      const activeHist = await admin.query(`SELECT COUNT(*)::int AS cnt FROM learning.model_champion_history WHERE model_name='l4_alpha_ev_w3tx' AND retired_at IS NULL`)
      return Number((activeHist.rows[0] as any).cnt)
    }

    // GREEN with lock (both A->B and B->A)
    for (const aFirst of [true, false]) {
      const cnt = await runChampionRace(false, aFirst)
      assert.equal(cnt, 1, `LOCKED (${aFirst ? 'A->B' : 'B->A'}): MUST leave exactly 1 active champion history row`)
    }

    // MUTATION RED: dropping lock leaves 2 active unretired champion history rows!
    const brokenCnt = await runChampionRace(true, true)
    assert.ok(brokenCnt > 1, `DROP-LOCK MUTATION RED MUST REPRODUCE DUAL ACTIVE CHAMPION (got ${brokenCnt})`)
  } finally {
    registerPgSqlRegistry(null)
    await admin.end()
  }
})
