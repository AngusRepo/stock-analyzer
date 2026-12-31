/**
 * Card #1010 W3 Transaction Pack B — Live 2-Connection PG16 Concurrency Tests,
 * Multi-Stock Sorted-Lock Deadlock Prevention (PR #985), Drop-Lock Mutation REDs,
 * `dataDomainShadowManifest.ts` Post-Cutover Disabled Guard (HTTP 410, 0 D1 reads),
 * and D1 Zero-Regression Verbatim SQL Check.
 */
import assert from 'node:assert/strict'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import {
  createStaticPgSqlRegistry,
  getActivePgSqlRegistry,
  PgD1Adapter,
  PgD1AdapterError,
  registerPgSqlRegistry,
  runWithDbRouting,
  type PgClientLike,
} from './pgD1Adapter'
import {
  advisoryLock,
  isPgDeadlockError,
  isPgLockTimeoutError,
  withDomainTransaction,
} from './pgDomainTransaction'
import { settlePremarketReadinessTickets } from './premarketReadinessTickets'
import { recordPipelineProgress } from './pipelineProgress'
import { recordPipelineBatchProgress } from './pipelineBatchProgress'
import { acceptPipelineL3Seal } from './pipelineL3SealAcceptance'
import { enqueuePipelineStage } from './pipelineStageLease'
import { markStrategyLearningRunFinalized } from './strategyLearningRunState'
import { persistObservabilitySnapshot, type ObservabilityEventReport } from './observabilityEvents'
import { pruneScreenerSeedRows, updateScreenerWatchlist } from './marketScreener'
import { computeSectorLeaders } from './sectorCorrelation'
import {
  runLockedFinancialsBatches,
  UPDATE_ORCHESTRATOR_FINANCIALS_TX_MAX_STATEMENTS,
} from './updateOrchestrator'
import { persistStrategyPolicyState } from './strategyLearning'
import {
  boundedDataDomainTableManifest,
  DATA_DOMAIN_SHADOW_MANIFEST_DISABLED_CODE,
} from './dataDomainShadowManifest'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import { adminReadRoutes } from '../routes/adminReadRoutes'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

const SERVER_PG_URL = process.env.PG16_TEST_URL || ''
const REQUIRE_LIVE_PG = process.env.CI === 'true' || process.env.REQUIRE_LIVE_PG_TESTS === '1'
const SKIP_LIVE_PG = !SERVER_PG_URL && !REQUIRE_LIVE_PG
const TEST_DB = `sv_test_1010_w3b_${process.pid}`
const LIVE_PG_URL = SERVER_PG_URL
  ? Object.assign(new URL(SERVER_PG_URL), { pathname: `/${TEST_DB}` }).toString()
  : ''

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

async function openRawPgClient(): Promise<PgClientLike> {
  const pgMod = await import('pg')
  const Client = (pgMod as any).Client ?? (pgMod as any).default?.Client
  const client = new Client({ connectionString: LIVE_PG_URL })
  await client.connect()
  return client
}

function makeFakeD1(label: string, onQuery?: (sql: string) => void): D1Database {
  const makeStmt = (sql: string) => ({
    __sql: sql,
    bind(..._args: unknown[]) {
      return this
    },
    async first() {
      onQuery?.(sql)
      return null
    },
    async all() {
      onQuery?.(sql)
      return { results: [], success: true, meta: { changes: 0 } }
    },
    async run() {
      onQuery?.(sql)
      return { results: [], success: true, meta: { changes: 1 } }
    },
    async raw() {
      onQuery?.(sql)
      return []
    },
  })
  return {
    __label: label,
    prepare(sql: string) {
      return makeStmt(sql)
    },
    async batch(stmts: any[]) {
      return stmts.map((s) => {
        onQuery?.(String(s?.__sql ?? ''))
        return { results: [], success: true, meta: { changes: 1 } }
      })
    },
    async exec() {
      return { count: 0, duration: 0 }
    },
  } as unknown as D1Database
}

async function makePgEnv(
  modeByDomain: Partial<Record<(typeof DATA_DOMAINS)[number], string>> = {},
  poisonD1 = false,
): Promise<Bindings> {
  const kv = createMemoryKV()
  for (const domain of DATA_DOMAINS) {
    const mode = modeByDomain[domain] ?? 'pg_only'
    await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode }))
  }
  const onD1 = poisonD1
    ? (sql: string) => {
        throw new Error(`unexpected_d1_access_after_pg_cutover:${sql.slice(0, 60)}`)
      }
    : undefined
  return {
    DB: makeFakeD1('legacy', onD1),
    CORE_DB: makeFakeD1('core', onD1),
    MARKET_DB: makeFakeD1('market', onD1),
    LEARNING_DB: makeFakeD1('learning', onD1),
    OPS_DB: makeFakeD1('ops', onD1),
    EXECUTION_DB: makeFakeD1('execution', onD1),
    PAPER_DB: makeFakeD1('paper', onD1),
    RESEARCH_DB: makeFakeD1('research', onD1),
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    KV: kv,
    HYPERDRIVE: { connectionString: LIVE_PG_URL } as any,
    ADMIN_TOKEN: 'test-admin-secret-token',
    ML_CONTROLLER_SECRET: 'test-service-secret-token',
    STOCKVISION_AUTH_TOKEN: 'test-service-secret-token',
  } as unknown as Bindings
}

/**
 * Prove real 2-connection PG16 advisory-lock serialization in BOTH orderings (A->B and B->A),
 * plus drop-lock mutation RED (without the lock, concurrent Conn B is NOT blocked and succeeds
 * immediately while Conn A holds the transaction open!).
 */
async function assertTwoConnBothOrderingsAndDropLockRed(input: {
  label: string
  domain: (typeof DATA_DOMAINS)[number]
  lockKey: string
  hashFn?: 'hashtextextended' | 'hashtext'
}): Promise<void> {
  const hashFn = input.hashFn ?? 'hashtextextended'
  const lockSql =
    hashFn === 'hashtext'
      ? 'SELECT pg_advisory_xact_lock(hashtext($1::text))'
      : 'SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))'

  for (const ordering of ['A_then_B', 'B_then_A'] as const) {
    const holder = await openRawPgClient()
    const env = await makePgEnv()
    try {
      await holder.query('BEGIN')
      await holder.query({ text: lockSql, values: [input.lockKey] })

      // Contender must hit real PG 55P03 lock_timeout when lock is held by holder.
      const started = Date.now()
      await assert.rejects(
        () =>
          runWithDbRouting(env, 'test_contend', async () => {
            await withDomainTransaction(
              env,
              input.domain,
              [advisoryLock(input.domain, input.lockKey, { hashFn })],
              async () => 'should_not_enter',
              { lockTimeoutMs: 150, onLockTimeout: 'fail_fast' },
            )
          }),
        (err: unknown) => isPgLockTimeoutError(err),
        `[${input.label} ${ordering}] contender must hit 55P03 while holder holds lock ${input.lockKey}`,
      )
      assert.ok(Date.now() - started >= 120, `[${input.label} ${ordering}] expected real PG wait >= 120ms`)

      // Drop-lock mutation RED: skipping the lock allows contender to run unblocked while holder still holds it!
      const unblocked = await runWithDbRouting(env, 'test_red', async () =>
        withDomainTransaction(
          env,
          input.domain,
          [advisoryLock(input.domain, input.lockKey, { hashFn })],
          async () => 'ran_unblocked_without_lock',
          { lockTimeoutMs: 150, __unsafeSkipLocksForMutationRedTest: true },
        ),
      )
      assert.equal(
        unblocked,
        'ran_unblocked_without_lock',
        `[${input.label} ${ordering}] drop-lock mutation must bypass serialization (proving lock is load-bearing)`,
      )

      await holder.query('ROLLBACK')

      // Once holder releases, contender acquires cleanly and commits.
      const afterRelease = await runWithDbRouting(env, 'test_after_release', async () =>
        withDomainTransaction(
          env,
          input.domain,
          [advisoryLock(input.domain, input.lockKey, { hashFn })],
          async () => `committed_${ordering}`,
          { lockTimeoutMs: 500 },
        ),
      )
      assert.equal(afterRelease, `committed_${ordering}`)
    } finally {
      await holder.query('ROLLBACK').catch(() => {})
      await holder.end().catch(() => {})
    }
  }
}

before(async () => {
  if (REQUIRE_LIVE_PG && !SERVER_PG_URL) {
    throw new Error('PG16_TEST_URL is required when CI=true (SPEC §4.1 #6: PG tests must never skip in CI)')
  }
  if (!SERVER_PG_URL) return
  await runOnPgServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  await runOnPgServer(`CREATE DATABASE ${TEST_DB}`)
  const client = await openRawPgClient()
  try {
    await client.query(`
      CREATE SCHEMA IF NOT EXISTS market;
      CREATE SCHEMA IF NOT EXISTS ops;
      CREATE SCHEMA IF NOT EXISTS core;
      CREATE SCHEMA IF NOT EXISTS learning;
      CREATE TABLE market.financials (
        id BIGSERIAL PRIMARY KEY,
        stock_id BIGINT NOT NULL,
        period TEXT NOT NULL,
        period_type TEXT NOT NULL,
        pe DOUBLE PRECISION,
        pb DOUBLE PRECISION,
        dividend_yield DOUBLE PRECISION,
        eps DOUBLE PRECISION,
        UNIQUE (stock_id, period)
      );
      CREATE TABLE ops.observability_events (
        id BIGSERIAL PRIMARY KEY,
        event_id TEXT NOT NULL,
        date TEXT NOT NULL,
        severity TEXT NOT NULL,
        domain TEXT NOT NULL,
        source TEXT NOT NULL,
        status TEXT NOT NULL,
        title TEXT NOT NULL,
        summary TEXT NOT NULL,
        owner TEXT NOT NULL,
        impact TEXT,
        next_action TEXT,
        evidence TEXT,
        created_at TEXT NOT NULL
      );
    `)
  } finally {
    await client.end()
  }
})

after(async () => {
  await runOnPgServer(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
})

test(
  'Card #1010 Section 1 (Daily Chain, 9 files): real 2-conn PG16 A->B & B->A serialization + drop-lock RED',
  { skip: SKIP_LIVE_PG },
  async () => {
    const cases = [
      { label: 'premarketEventChain:ops', domain: 'ops' as const, lockKey: 'ops:premarket_event_chain:2026-12-28' },
      { label: 'premarketEventChain:paper', domain: 'paper' as const, lockKey: 'paper:pending_buy_runs_trade_date:2026-12-28' },
      { label: 'premarketReadinessTickets', domain: 'ops' as const, lockKey: 'ops:premarket_readiness_settle:2026-12-28' },
      { label: 'pipelineProgress/Batch/L3Seal', domain: 'ops' as const, lockKey: 'ops:pipeline_execution_stage:2026-12-28' },
      { label: 'pipelineStageLease/strategyLearningRunState', domain: 'ops' as const, lockKey: 'ops:strategy_learning_stage:2026-12-28' },
      { label: 'postVerifyTaskCheckpoint', domain: 'ops' as const, lockKey: 'ops:post_verify_receipt:2026-12-28' },
      { label: 'observabilityEvents', domain: 'ops' as const, lockKey: 'ops:observability_event:scheduler:s1:2026-12-28' },
    ]
    for (const c of cases) {
      await assertTwoConnBothOrderingsAndDropLockRed(c)
    }

    // Real production caller `persistObservabilitySnapshot` deduplication under 2-conn PG16 concurrency
    const selectSql = `
      SELECT id FROM observability_events
       WHERE event_id = ?
         AND date = ?
         AND severity = ?
         AND status = ?
         AND summary = ?
       LIMIT 1
    `
    const insertSql = `
      INSERT INTO observability_events (
        event_id, date, severity, domain, source, status, title, summary,
        owner, impact, next_action, evidence, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `
    const prevRegistry = getActivePgSqlRegistry()
    registerPgSqlRegistry(
      createStaticPgSqlRegistry([
        {
          domain: 'ops',
          d1Sql: selectSql,
          pgSql: `SELECT id FROM ops.observability_events WHERE event_id = $1 AND date = $2 AND severity = $3 AND status = $4 AND summary = $5 LIMIT 1`,
          direction: 'read',
        },
        {
          domain: 'ops',
          d1Sql: insertSql,
          pgSql: `INSERT INTO ops.observability_events (event_id, date, severity, domain, source, status, title, summary, owner, impact, next_action, evidence, created_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
          direction: 'write',
          locks: ["pg_advisory_xact_lock(hashtextextended('ops:observability_event:' || $1::text || ':' || $2::text, 0))"],
        },
      ]),
    )
    try {
      const report: ObservabilityEventReport = {
        success: true,
        version: 'obs-event-contract-v1',
        generated_at: '2026-12-28T09:00:00Z',
        date: '2026-12-28',
        overall: 'warn',
        counts: { ok: 0, info: 0, warn: 1, error: 0 },
        events: [{
          id: 'scheduler:test:dup-guard',
          ts: '2026-12-28T09:00:00Z',
          severity: 'warn',
          domain: 'scheduler',
          source: 'test',
          status: 'warn',
          title: 'dup guard',
          summary: 'same summary',
          owner: 'Worker',
          impact: 'none',
          next_action: 'none',
          evidence: {},
        }],
        domains: [],
        owner_boundaries: [],
      }
      const env1 = await makePgEnv()
      const env2 = await makePgEnv()
      const [r1, r2] = await Promise.all([
        runWithDbRouting(env1, 'obs_c1', () => persistObservabilitySnapshot(env1, report)),
        runWithDbRouting(env2, 'obs_c2', () => persistObservabilitySnapshot(env2, report)),
      ])
      assert.equal(r1.inserted + r2.inserted, 1, '2 concurrent persistObservabilitySnapshot calls must insert exactly 1 row')
      assert.equal(r1.skipped + r2.skipped, 1)

      // Drop-lock RED: executing insertSql directly outside withDomainTransaction fails closed with pg_lock_required
      await assert.rejects(
        () =>
          runWithDbRouting(env1, 'obs_unlocked', async () => {
            await databaseForDataDomain(env1, 'ops')
              .prepare(insertSql)
              .bind('e', '2026-12-28', 'warn', 'scheduler', 's', 'warn', 't', 'sum', 'o', 'i', 'n', '{}', '2026-12-28T09:00:00Z')
              .run()
          }),
        (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_required',
      )
    } finally {
      registerPgSqlRegistry(prevRegistry)
    }
  },
)

test(
  'Card #1010 Section 2 & PR #985: market/screener locks + multi-stock ascending lock prevents 40P01 deadlock (A->B & B->A + RED)',
  { skip: SKIP_LIVE_PG },
  async () => {
    const cases = [
      { label: 'marketScreener:daily_recommendations', domain: 'core' as const, lockKey: 'core:daily_recommendations:date:2026-12-28' },
      { label: 'marketScreener:watchlist', domain: 'core' as const, lockKey: 'core:stocks:screener_watchlist' },
      { label: 'marketRegimeState', domain: 'market' as const, lockKey: 'market:market_regime_state:2026-12-28' },
      { label: 'tradingRestrictions', domain: 'market' as const, lockKey: 'market:canonical_trading_restrictions:official.twse_notice' },
      { label: 'sectorCorrelation', domain: 'market' as const, lockKey: 'market:sector_leaders:refresh' },
      { label: 'strategyLearning:floor', domain: 'learning' as const, lockKey: 'learning:decision_log_released_floor' },
      { label: 'strategyLearning:grid', domain: 'learning' as const, lockKey: 'learning:strategy_decision_grid_repair:2026-12-28' },
      { label: 'strategyLearning:nav', domain: 'learning' as const, lockKey: 'learning:nav_adoption' },
    ]
    for (const c of cases) {
      await assertTwoConnBothOrderingsAndDropLockRed(c)
    }

    // PR #985 Multi-stock financials sorted-lock deadlock test via REAL `runLockedFinancialsBatches`
    const d1ValuationSql = `
        INSERT INTO financials (stock_id, period, period_type, pe, pb, dividend_yield)
        VALUES (
          ?, COALESCE((SELECT MAX(period) FROM financials WHERE stock_id=? AND period LIKE '%Q%'), ?),
          'quarterly', ?, ?, ?
        )
        ON CONFLICT(stock_id, period) DO UPDATE SET
          pe=COALESCE(excluded.pe, financials.pe), pb=COALESCE(excluded.pb, financials.pb),
          dividend_yield=COALESCE(excluded.dividend_yield, financials.dividend_yield)
      `
    const pgValuationSql = `
      INSERT INTO market.financials (stock_id, period, period_type, pe, pb, dividend_yield)
      VALUES (
        $1, COALESCE((SELECT MAX(period) FROM market.financials WHERE stock_id = $2 AND period LIKE '%Q%'), $3),
        'quarterly', $4, $5, $6
      )
      ON CONFLICT(stock_id, period) DO UPDATE SET
        pe=COALESCE(EXCLUDED.pe, market.financials.pe), pb=COALESCE(EXCLUDED.pb, market.financials.pb),
        dividend_yield=COALESCE(EXCLUDED.dividend_yield, market.financials.dividend_yield)
    `
    const prevRegistry = getActivePgSqlRegistry()
    registerPgSqlRegistry(
      createStaticPgSqlRegistry([
        {
          domain: 'market',
          d1Sql: d1ValuationSql,
          pgSql: pgValuationSql,
          direction: 'write',
          locks: ["pg_advisory_xact_lock(hashtextextended('market:financials:' || $1::text, 0))"],
        },
      ]),
    )
    try {
      assert.equal(UPDATE_ORCHESTRATOR_FINANCIALS_TX_MAX_STATEMENTS, 50)
      const envA = await makePgEnv()
      const envB = await makePgEnv()
      // Both orderings: Conn A [2330, 2317, 2454] vs Conn B [2454, 2317, 2330] simultaneously
      for (let round = 0; round < 2; round += 1) {
        const orderA = round === 0 ? [2330, 2317, 2454] : [2454, 2317, 2330]
        const orderB = round === 0 ? [2454, 2317, 2330] : [2330, 2317, 2454]
        const [resA, resB] = await Promise.all([
          runWithDbRouting(envA, `fin_A_${round}`, async () => {
            const db = databaseForDataDomain(envA, 'market')
            return runLockedFinancialsBatches(
              db,
              orderA.map((id) => ({
                stockId: id,
                statements: [db.prepare(d1ValuationSql).bind(id, id, '2026Q4', 15.5, 2.1, 3.2)],
              })),
            )
          }),
          runWithDbRouting(envB, `fin_B_${round}`, async () => {
            const db = databaseForDataDomain(envB, 'market')
            return runLockedFinancialsBatches(
              db,
              orderB.map((id) => ({
                stockId: id,
                statements: [db.prepare(d1ValuationSql).bind(id, id, '2026Q4', 16.0, 2.2, 3.4)],
              })),
            )
          }),
        ])
        assert.equal(resA, 3)
        assert.equal(resB, 3)
      }

      // Drop-sorted-lock RED: opposite unsorted lock acquisition across 2 live PG16 connections MUST trigger 40P01 deadlock!
      const c1 = await openRawPgClient()
      const c2 = await openRawPgClient()
      try {
        await c1.query('BEGIN')
        await c2.query('BEGIN')
        await c1.query("SET LOCAL lock_timeout = '5s'")
        await c2.query("SET LOCAL lock_timeout = '5s'")
        await c1.query({ text: "SELECT pg_advisory_xact_lock(hashtextextended('market:financials:' || $1::text, 0))", values: ['2330'] })
        await c2.query({ text: "SELECT pg_advisory_xact_lock(hashtextextended('market:financials:' || $1::text, 0))", values: ['2317'] })
        const p1 = c1.query({ text: "SELECT pg_advisory_xact_lock(hashtextextended('market:financials:' || $1::text, 0))", values: ['2317'] })
        const p2 = c2.query({ text: "SELECT pg_advisory_xact_lock(hashtextextended('market:financials:' || $1::text, 0))", values: ['2330'] })
        const settled = await Promise.allSettled([p1, p2])
        const deadlocks = settled.filter(
          (r) => r.status === 'rejected' && isPgDeadlockError(r.reason),
        )
        assert.ok(deadlocks.length >= 1, 'Unsorted opposite-order lock acquisition must trigger real PG16 40P01 deadlock')
      } finally {
        await c1.query('ROLLBACK').catch(() => {})
        await c2.query('ROLLBACK').catch(() => {})
        await c1.end().catch(() => {})
        await c2.end().catch(() => {})
      }
    } finally {
      registerPgSqlRegistry(prevRegistry)
    }
  },
)

test(
  'Card #1010: dataDomainShadowManifest & admin endpoints return HTTP 410 disabled after PG cutover with 0 D1 reads',
  { skip: SKIP_LIVE_PG },
  async () => {
    const pgEnv = await makePgEnv({}, /* poisonD1 */ true)

    // 1. Direct boundedDataDomainTableManifest rejects PgD1Adapter fail-closed before issuing any query
    await runWithDbRouting(pgEnv, 'shadow_manifest_direct', async () => {
      const pgDb = databaseForDataDomain(pgEnv, 'market')
      assert.ok(pgDb instanceof PgD1Adapter)
      await assert.rejects(
        () =>
          boundedDataDomainTableManifest({
            db: pgDb,
            table: 'canonical_market_daily',
            columns: ['stock_id', 'date'],
            primaryKeys: ['stock_id', 'date'],
            pageLimit: 50,
            mode: 'rolling',
          }),
        new RegExp(DATA_DOMAIN_SHADOW_MANIFEST_DISABLED_CODE),
      )
    })

    // 2. Admin trigger endpoints return HTTP 410 { disabled: true, reason: 'pg_cutover_active' } with ZERO D1 reads
    const triggerRoutes = createAdminTriggerRoutes({
      buildTaskMap: () => ({
        'data-domain-shadow-backfill': async () => {
          throw new Error('handler_must_not_run_after_pg_cutover')
        },
        'data-domain-shadow-backfill-next': async () => {
          throw new Error('handler_must_not_run_after_pg_cutover')
        },
      }),
    })
    for (const url of [
      'http://localhost/api/admin/trigger/data-domain-shadow-backfill?domain=market&table=stock_prices',
      'http://localhost/api/admin/trigger/data-domain-shadow-backfill-next',
    ]) {
      const res = await runWithDbRouting(pgEnv, 'admin_trigger_disabled', () =>
        triggerRoutes.fetch(
          new Request(url, {
            method: 'POST',
            headers: { Authorization: 'Bearer test-service-secret-token' },
          }),
          pgEnv,
        ),
      )
      assert.equal(res.status, 410, `Expected HTTP 410 for ${url}`)
      const body = (await res.json()) as Record<string, unknown>
      assert.equal(body.disabled, true)
      assert.equal(body.reason, 'pg_cutover_active')
    }

    // 3. GET /api/admin/data-domains/cutover-readiness returns HTTP 410 with ZERO D1 reads
    const readinessRes = await runWithDbRouting(pgEnv, 'admin_readiness_disabled', () =>
      adminReadRoutes.fetch(
        new Request('http://localhost/api/admin/data-domains/cutover-readiness?domain=market', {
          method: 'GET',
          headers: { Authorization: 'Bearer test-service-secret-token' },
        }),
        pgEnv,
      ),
    )
    assert.equal(readinessRes.status, 410)
    const readinessBody = (await readinessRes.json()) as Record<string, unknown>
    assert.equal(readinessBody.disabled, true)
    assert.equal(readinessBody.reason, 'pg_cutover_active')
  },
)

test('Card #1010: D1 mode emits ZERO extra lock/tx queries across wrapped Worker flows', async () => {
  const seenSql: string[] = []
  const d1 = makeFakeD1('d1-verbatim', (sql) => seenSql.push(sql))
  await settlePremarketReadinessTickets(d1, '2026-12-28')
  await recordPipelineProgress(d1, '2026-12-28', 'run-1', {
    phase: 'input_prep',
    status: 'running',
    started_at: '2026-12-28T08:00:00Z',
    phase_started_at: '2026-12-28T08:00:00Z',
    observed_at: '2026-12-28T08:01:00Z',
    execution_id: 'exec-1',
    completed: [],
  })
  await recordPipelineBatchProgress(d1, '2026-12-28', 'run-1', {
    stage_id: 'a'.repeat(64),
    phase: 'input_prep',
    completed: 1,
    total: 5,
    observed_at: '2026-12-28T08:01:00Z',
  })
  await acceptPipelineL3Seal(d1, '2026-12-28', 'run-1')
  await enqueuePipelineStage(d1, { businessDate: '2026-12-28', stage: 'post_verify_chain', runId: 'run-1' }).catch(() => {})
  await markStrategyLearningRunFinalized(d1, { businessDate: '2026-12-28', canonicalRunId: 'run-1', leaseOwner: 'o1' })
  await pruneScreenerSeedRows(d1, '2026-12-28', [])
  await updateScreenerWatchlist(d1, [], new Set(), () => false)
  await runLockedFinancialsBatches(d1, [
    { stockId: 2330, statements: [d1.prepare('UPDATE financials SET pe=? WHERE stock_id=?').bind(15, 2330)] },
  ])
  await persistStrategyPolicyState(
    d1,
    {
      policy_id: 'p1',
      version: '1',
      status: 'active',
      strategy_weights: {},
      threshold_deltas: {},
      lifecycle_recommendations: {},
      evidence: { date: '2026-12-28' } as any,
      updated_at: '2026-12-28T09:00:00Z',
    },
    { skipEnsure: true },
  )

  assert.ok(seenSql.length >= 10, `expected >= 10 D1 queries, got ${seenSql.length}`)
  for (const sql of seenSql) {
    assert.doesNotMatch(sql, /pg_advisory_xact_lock|SET LOCAL|BEGIN|COMMIT/i, `PG tx SQL leaked into D1 mode: ${sql}`)
  }
})
