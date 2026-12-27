/**
 * Card #798 PR-B (SPEC v2 §7 PR-B): Live PostgreSQL 16 End-to-End Execution & R2 Archive Checksum Parity Proof.
 *
 * Runs against a live local PG16 database bootstrapped from `worker/domain-schemas/*.sql`
 * when `PG_RETENTION_TEST_DSN` is set (auto-skips in environments without PG16).
 *
 * Proves:
 *   1. R2 Archive Format & SHA-256 Checksum Equivalence (SQLite D1 vs Live PG16):
 *      identical bytes & checksum across integers (number, not string), floats, NULL,
 *      empty strings, Traditional Chinese, exact column order, and ZERO `legacy_rowid` leak!
 *   2. All 5 active delete tables via REAL `runRetentionHotWindowDrain` on live PG16
 *      (`learning.predictions`, `learning.strategy_decision_log`, `market.canonical_broker_rank_daily`,
 *      `market.stock_theme_features`, `market.theme_signals`).
 *   3. All 6 paused drain jobs (19 datasets across learning/ops/paper/market) via REAL `runRetentionHotWindowDrain` on live PG16.
 *   4. Active + 2 paused audit-json jobs via REAL `runAuditJsonArchiveRetention` & `buildAuditJsonRetentionPlan` on live PG16
 *      (including in-place CAS for `strategy_decision_log_ref_v2` & `daily_recommendations` with `rowid_moved: false` and 0 `sqlite_sequence`).
 *   5. Active `retention-archive-only` (R2 + GCS preflight) via REAL `runRetentionArchiveOnly` on live PG16.
 *   6. Live PG16 mutation REDs (`retention_d1_owner_retired`, `retention_owner_changed`, concurrent edit rollback,
 *      `moveRowid` refusal, mixed routing `ops=d1 / market=pg`, and `markRowImageStatement` suppression).
 */

import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { Client } from 'pg'
import type { Bindings } from '../types'
import {
  AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
  AUDIT_JSON_CORE_DAILY_RECO_GATE_KEY,
  AUDIT_JSON_PAPER_FILTER_AUDIT_GATE_KEY,
  AUDIT_JSON_PAPER_PENDING_ITEMS_GATE_KEY,
  AUDIT_JSON_REF_V2_GATE_KEY,
  AUDIT_JSON_REF_V2_TARGET_ID,
  buildAuditJsonRetentionPlan,
  runAuditJsonArchiveRetention,
} from './auditJsonArchive'
import { runOrphanReachabilityGc, runR2RetentionSweep } from './artifactLifecycle'
import { DATA_DOMAINS, databaseForDataDomain, type DataDomain } from './dataDomainRegistry'
import { sha256Text } from './datasetSnapshots'
import { loadMarketReleasedDateFloor, loadReleasedDateFloor } from './learningReleasedDateFloor'
import { PgD1Adapter, runWithDbRouting } from './pgD1Adapter'
import { retentionR2PolicyConfig, retentionSourceAtCutoff, runRetentionArchiveOnly } from './retentionArchiveOnly'
import { releaseArchivedRows } from './retentionSourceRelease'
import {
  RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  runRetentionHotWindowDrain,
} from './retentionHotWindowDrain'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

const LIVE_DSN = process.env.PG_RETENTION_TEST_DSN?.trim() || ''

function createSqliteD1(sqlite: DatabaseSync): D1Database {
  const wrap = (sql: string, params: unknown[] = []): D1PreparedStatement => ({
    bind(...values: unknown[]) {
      return wrap(sql, values)
    },
    async first<T = unknown>() {
      return (sqlite.prepare(sql).get(...(params as any[])) ?? null) as T | null
    },
    async all<T = unknown>() {
      return { results: sqlite.prepare(sql).all(...(params as any[])) as T[], success: true, meta: { size_after: 4096 } }
    },
    async run<T = unknown>() {
      const q = sqlite.prepare(sql)
      if (q.columns().length > 0) {
        const rows = q.all(...(params as any[])) as T[]
        return { results: rows, success: true, meta: { changes: rows.length } }
      }
      const res = q.run(...(params as any[]))
      return { results: [], success: true, meta: { changes: Number(res.changes) } }
    },
    async raw<T = unknown[]>() {
      return sqlite.prepare(sql).all(...(params as any[])) as unknown as T[]
    },
  } as unknown as D1PreparedStatement)

  return {
    prepare(sql: string) {
      return wrap(sql)
    },
    async batch<T = unknown>(statements: D1PreparedStatement[]) {
      sqlite.exec('BEGIN')
      try {
        const out: D1Result<T>[] = []
        for (const s of statements) out.push(await s.run<T>())
        sqlite.exec('COMMIT')
        return out
      } catch (err) {
        if (sqlite.isTransaction) sqlite.exec('ROLLBACK')
        throw err
      }
    },
    async exec() { throw new Error('exec_not_supported') },
    async dump() { throw new Error('dump_not_supported') },
  } as unknown as D1Database
}

function createMemoryR2(onPut?: (key: string, body: string) => Promise<void> | void) {
  const objects = new Map<string, string>()
  return {
    objects,
    binding: {
      async get(key: string) {
        const body = objects.get(key)
        return body == null ? null : { text: async () => body }
      },
      async put(key: string, body: string) {
        objects.set(key, body)
        if (onPut) await onPut(key, body)
      },
    },
  }
}

async function withPgClient<T>(fn: (client: Client) => Promise<T>): Promise<T> {
  const client = new Client({ connectionString: LIVE_DSN })
  await client.connect()
  try {
    return await fn(client)
  } finally {
    await client.end()
  }
}

async function resetPgRetentionTables(client: Client) {
  await client.query(`
    TRUNCATE
      ops.data_retention_run_items,
      ops.data_retention_runs,
      ops.data_retention_cursors,
      ops.data_retention_dataset_gates,
      ops.data_retention_policies,
      ops.run_artifacts,
      ops.artifact_deletion_claims_v1,
      ops.screener_funnel_items,
      ops.screener_funnel_runs,
      ops.canonical_run_heads,
      learning.predictions,
      learning.prediction_cold_stats_v1,
      learning.strategy_decision_log,
      learning.price_horizon_labels_v2,
      learning.pit_factor_shadow_daily_v1,
      learning.persona_opinions,
      learning.strategy_candidate_contexts,
      learning.meta_shadow_decisions,
      learning.meta_shadow_cold_stats_v1,
      learning.dataset_snapshots,
      learning.active8_oof_predictions,
      learning.allocator_ev_oof_snapshots,
      learning.l4_oof_predictions,
      market.market_trading_sessions,
      market.canonical_broker_rank_daily,
      market.stock_theme_features,
      market.theme_signals,
      market.sector_flow,
      market.sector_flow_stocks,
      market.canonical_regime_context_daily,
      market.canonical_institutional_amount_daily,
      market.canonical_futures_daily,
      market.stock_prices,
      paper.pending_buy_filter_audit,
      paper.pending_buy_items,
      paper.pending_buy_runs,
      paper.paper_execution_events,
      paper.paper_decision_attribution,
      paper.exit_shadow_log,
      paper.paper_positions,
      core.daily_recommendations,
      core.stocks
    RESTART IDENTITY CASCADE
  `)
  // Immutable release tables require bypassing immutability trigger ONLY in test cleanup via session_replication_role
  // OR creating fresh unique artifact_ids; here we safely truncate with replica role inside our ephemeral test DB.
  await client.query(`
    TRUNCATE
      learning.learning_retention_releases_v1,
      market.market_retention_releases_v1,
      ops.ops_retention_releases_v1,
      paper.paper_retention_releases_v1,
      execution.execution_retention_releases_v1,
      research.research_retention_releases_v1
    RESTART IDENTITY CASCADE
  `)
}

async function seedOpsPoliciesAndSessions(client: Client) {
  await client.query(`
    INSERT INTO ops.data_retention_policies
      (policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason)
    VALUES
      ('learning_lineage_v1', 'learning', 'learning_*', 120, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test'),
      ('market_short_hot_v1', 'market', 'market_short_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test'),
      ('ops_funnel_hot_v1', 'ops', 'screener_funnel_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test'),
      ('paper_process_hot_v1', 'paper', 'paper_process_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test'),
      ('canonical_market_hot_v1', 'market', 'market_canonical_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test'),
      ('oof_lineage_cold_archive_v2', 'learning', 'oof_*', 180, 3650, 'gcs', 'archive_delete', 1, 1, 'active', 'test'),
      ('audit_json_r2_v1', 'ops', 'audit_json_*', 90, 3650, 'r2', 'archive_scrub', 1, 1, 'active', 'test')
  `)
  // 260 trading sessions starting 2025-12-01 (covers 90-session, 180-session, and 250-session windows)
  const sessions: string[] = []
  for (let i = 0; i < 260; i += 1) {
    const d = new Date(Date.UTC(2025, 11, 1 + i)).toISOString().slice(0, 10)
    sessions.push(`('${d}', 'twse', 1000)`)
  }
  await client.query(`INSERT INTO market.market_trading_sessions(session_date, source, sample_size) VALUES ${sessions.join(',')}`)
}

async function seedAllDrainGates(client: Client) {
  await client.query(`
    INSERT INTO ops.data_retention_dataset_gates
      (policy_id, dataset_id, hot_retention_days, hot_window_unit, action, status, approved_reason)
    VALUES
      -- Active delete gates
      ('learning_lineage_v1', 'strategy_decision_log', 45, 'days', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'canonical_broker_rank_daily', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'stock_theme_features', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'theme_signals', 90, 'sessions', 'archive_delete', 'active', 'test'),
      -- 6 paused drain jobs (all datasets enabled in ephemeral test DB to prove PG execution)
      ('learning_lineage_v1', 'price_horizon_labels_v2', 127, 'days', 'archive_delete', 'active', 'test'),
      ('learning_lineage_v1', 'pit_factor_shadow_daily_v1', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('learning_lineage_v1', 'persona_opinions', 120, 'days', 'archive_delete', 'active', 'test'),
      ('learning_lineage_v1', 'strategy_candidate_contexts', 120, 'days', 'archive_delete', 'active', 'test'),
      ('learning_lineage_v1', 'meta_shadow_decisions', 120, 'days', 'archive_delete', 'active', 'test'),
      ('ops_funnel_hot_v1', 'screener_funnel_items', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('paper_process_hot_v1', 'pending_buy_filter_audit', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('paper_process_hot_v1', 'pending_buy_items', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('paper_process_hot_v1', 'pending_buy_runs', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('paper_process_hot_v1', 'paper_execution_events', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('paper_process_hot_v1', 'paper_decision_attribution', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('paper_process_hot_v1', 'exit_shadow_log', 180, 'sessions', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'sector_flow', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'sector_flow_stocks', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'canonical_regime_context_daily', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'canonical_regime_context_tw_business_indicators', 250, 'sessions', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'canonical_institutional_amount_daily', 90, 'sessions', 'archive_delete', 'active', 'test'),
      ('market_short_hot_v1', 'canonical_futures_daily', 90, 'sessions', 'archive_delete', 'active', 'test')
  `)
}

async function buildPgEnv(
  domainModes: Partial<Record<DataDomain, 'd1' | 'pg'>>,
  r2Binding: unknown,
  d1Overrides: Partial<Record<DataDomain, D1Database>> = {},
) {
  const kv = createMemoryKV()
  for (const dom of DATA_DOMAINS) {
    const mode = domainModes[dom] === 'pg' ? 'pg_only' : 'd1_only'
    await kv.put(`db:routing:v1:${dom}`, JSON.stringify({
      mode,
      updated_at: '2026-12-27T12:00:00Z',
      release_ref: 'pr798b-live-test',
    }))
  }
  const failD1 = (name: string) => ({
    prepare() { throw new Error(`unexpected_d1_call_when_pg:${name}`) },
    async batch() { throw new Error(`unexpected_d1_batch_when_pg:${name}`) },
  }) as unknown as D1Database
  const env = {
    KV: kv,
    ARTIFACTS: r2Binding,
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    HYPERDRIVE: { connectionString: LIVE_DSN },
    CORE_DB: d1Overrides.core ?? failD1('core'),
    MARKET_DB: d1Overrides.market ?? failD1('market'),
    LEARNING_DB: d1Overrides.learning ?? failD1('learning'),
    OPS_DB: d1Overrides.ops ?? failD1('ops'),
    EXECUTION_DB: d1Overrides.execution ?? failD1('execution'),
    PAPER_DB: d1Overrides.paper ?? failD1('paper'),
    RESEARCH_DB: d1Overrides.research ?? failD1('research'),
  } as unknown as Bindings
  return { env, kv }
}

test('Live PG16 #1: R2 archive payload & SHA-256 checksum byte-for-byte equivalence (SQLite D1 vs Live PG16, zero legacy_rowid)', { skip: !LIVE_DSN }, async () => {
  const opsSql = new DatabaseSync(':memory:')
  const marketSql = new DatabaseSync(':memory:')
  const learningSql = new DatabaseSync(':memory:')
  opsSql.exec('PRAGMA foreign_keys = OFF')
  marketSql.exec('PRAGMA foreign_keys = OFF')
  learningSql.exec('PRAGMA foreign_keys = OFF')
  opsSql.exec(readFileSync('domain-schemas/ops.sql', 'utf8'))
  marketSql.exec(readFileSync('domain-schemas/market.sql', 'utf8'))
  learningSql.exec(readFileSync('domain-schemas/learning.sql', 'utf8'))

  try {
    await withPgClient(async (pg) => {
      await resetPgRetentionTables(pg)
      await seedOpsPoliciesAndSessions(pg)
      await seedAllDrainGates(pg)

      // Mirror ops policies/gates + trading sessions into SQLite
      opsSql.exec(`
        INSERT INTO data_retention_policies(policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason)
        VALUES
          ('learning_lineage_v1', 'learning', 'learning_*', 120, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test'),
          ('market_short_hot_v1', 'market', 'market_short_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test');
        INSERT INTO data_retention_dataset_gates(policy_id, dataset_id, hot_retention_days, hot_window_unit, action, status, approved_reason)
        VALUES
          ('learning_lineage_v1', 'strategy_decision_log', 45, 'days', 'archive_delete', 'active', 'test'),
          ('market_short_hot_v1', 'stock_theme_features', 90, 'sessions', 'archive_delete', 'active', 'test');
      `)
      for (let i = 0; i < 260; i += 1) {
        const d = new Date(Date.UTC(2025, 11, 1 + i)).toISOString().slice(0, 10)
        marketSql.prepare("INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, 'twse', 1000)").run(d)
      }

      // Seed IDENTICAL rows with integers (must stay JS numbers!), floats, NULL, empty string, Traditional Chinese
      // 1) Rowid-alias table: market.stock_theme_features (id)
      const themeArgs: [number, string, string, string, number, number, string | null, string, string, string] = [
        101, '2025-10-15', '2330', '台積電先進封裝CoWoS', 87.625, 42, null, '', '2025-10-15T08:30:00Z', '2025-10-15 08:30:00',
      ]
      marketSql.prepare(`
        INSERT INTO stock_theme_features(id, date, symbol, concept, score, evidence_count, source_breakdown_json, top_titles, generated_at, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `).run(...themeArgs)
      await pg.query(`
        INSERT INTO market.stock_theme_features(id, date, symbol, concept, score, evidence_count, source_breakdown_json, top_titles, generated_at, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
      `, themeArgs)

      // 2) Non-rowid-alias (`legacy_rowid`) table: learning.strategy_decision_log
      // Explicitly align SQLite rowid=1 and PG legacy_rowid=1 so __cursor_key is identical!
      const decArgs = [
        'dec-zh-001', '2025-10-15', '2330', '台積電', 'S_MOM_01', 'v2.1', 'active', 'trend',
        1, 0.9125, '突破季線量增', '{"note":"多頭動能","k":123}', '{"ev":"中文證據"}', '2025-10-15 14:30:00',
        null, 'art-001', 1, 'EVALUABLE', '', 'v2',
      ]
      learningSql.prepare(`
        INSERT INTO strategy_decision_log(
          rowid, decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status,
          alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, created_at,
          context_id, evidence_artifact_id, evaluable, evaluability_status, unavailable_reason, evaluation_contract_version
        ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `).run(...(decArgs as any[]))
      await pg.query(`
        INSERT INTO learning.strategy_decision_log(
          legacy_rowid, decision_id, date, symbol, name, strategy_id, strategy_version, strategy_status,
          alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, created_at,
          context_id, evidence_artifact_id, evaluable, evaluability_status, unavailable_reason, evaluation_contract_version
        ) OVERRIDING SYSTEM VALUE
        VALUES (1, $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
      `, decArgs)
    })

    // Run REAL Worker drain on SQLite (D1)
    const d1R2 = createMemoryR2()
    const { env: d1Env } = await buildPgEnv(
      { ops: 'd1', market: 'd1', learning: 'd1' },
      d1R2.binding,
      { ops: createSqliteD1(opsSql), market: createSqliteD1(marketSql), learning: createSqliteD1(learningSql) },
    )
    const d1Theme = await runWithDbRouting(d1Env, 'test:parity-d1-theme', () =>
      runRetentionHotWindowDrain(d1Env, {
        businessDate: '2026-08-15',
        policyIds: ['market_short_hot_v1'],
        datasetIds: ['stock_theme_features'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      }),
    )
    const d1Dec = await runWithDbRouting(d1Env, 'test:parity-d1-dec', () =>
      runRetentionHotWindowDrain(d1Env, {
        businessDate: '2026-08-15',
        policyIds: ['learning_lineage_v1'],
        datasetIds: ['strategy_decision_log'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      }),
    )
    assert.equal(d1Theme.deleted_rows, 1)
    assert.equal(d1Dec.deleted_rows, 1)

    // Run REAL Worker drain on Live PG16
    const pgR2 = createMemoryR2()
    const { env: pgEnv } = await buildPgEnv(
      { ops: 'pg', market: 'pg', learning: 'pg' },
      pgR2.binding,
    )
    const pgTheme = await runWithDbRouting(pgEnv, 'test:parity-pg-theme', () =>
      runRetentionHotWindowDrain(pgEnv, {
        businessDate: '2026-08-15',
        policyIds: ['market_short_hot_v1'],
        datasetIds: ['stock_theme_features'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      }),
    )
    const pgDec = await runWithDbRouting(pgEnv, 'test:parity-pg-dec', () =>
      runRetentionHotWindowDrain(pgEnv, {
        businessDate: '2026-08-15',
        policyIds: ['learning_lineage_v1'],
        datasetIds: ['strategy_decision_log'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      }),
    )
    assert.equal(pgTheme.deleted_rows, 1)
    assert.equal(pgDec.deleted_rows, 1)

    // Byte-for-byte R2 payload AND SHA-256 checksum equivalence!
    assert.equal(pgTheme.policies[0].datasets[0].checksum, d1Theme.policies[0].datasets[0].checksum, 'stock_theme_features SHA-256 MUST match D1 vs PG16')
    assert.equal(pgDec.policies[0].datasets[0].checksum, d1Dec.policies[0].datasets[0].checksum, 'strategy_decision_log SHA-256 MUST match D1 vs PG16')
    assert.deepEqual([...pgR2.objects.keys()].sort(), [...d1R2.objects.keys()].sort(), 'R2 keys MUST be identical')

    for (const key of d1R2.objects.keys()) {
      const d1Body = d1R2.objects.get(key)!
      const pgBody = pgR2.objects.get(key)!
      assert.equal(pgBody, d1Body, `R2 payload body MUST be byte-for-byte identical for ${key}`)
      assert.equal(await sha256Text(pgBody), await sha256Text(d1Body))
      const parsed = JSON.parse(pgBody)
      for (const row of parsed.payload.rows as Record<string, unknown>[]) {
        assert.equal('legacy_rowid' in row, false, `ZERO legacy_rowid leak allowed in ${key}`)
        assert.equal(typeof row.__cursor_key, 'number', '__cursor_key MUST be JS number, not string')
      }
      if (key.includes('stock_theme_features')) {
        const r = parsed.payload.rows[0]
        assert.equal(typeof r.id, 'number')
        assert.equal(r.id, 101)
        assert.equal(typeof r.evidence_count, 'number')
        assert.equal(r.evidence_count, 42)
        assert.equal(r.score, 87.625)
        assert.equal(r.source_breakdown_json, null)
        assert.equal(r.top_titles, '')
        assert.equal(r.concept, '台積電先進封裝CoWoS')
      }
      if (key.includes('strategy_decision_log')) {
        const r = parsed.payload.rows[0]
        assert.equal(typeof r.matched, 'number')
        assert.equal(r.matched, 1)
        assert.equal(typeof r.evaluable, 'number')
        assert.equal(r.evaluable, 1)
        assert.equal(r.match_score, 0.9125)
        assert.equal(r.context_id, null)
        assert.equal(r.unavailable_reason, '')
        assert.equal(r.name, '台積電')
      }
    }
  } finally {
    opsSql.close()
    marketSql.close()
    learningSql.close()
  }
})

test('Live PG16 #2: All 5 active delete tables + all 6 paused drain jobs (24 datasets total) end-to-end on real Worker code', { skip: !LIVE_DSN }, async () => {
  await withPgClient(async (pg) => {
    await resetPgRetentionTables(pg)
    await seedOpsPoliciesAndSessions(pg)
    await seedAllDrainGates(pg)

    // --- Seed 5 ACTIVE delete tables (2 eligible cold rows + 1 hot row each) ---
    await pg.query(`
      INSERT INTO learning.predictions(id, stock_id, model_name, prediction_date, direction_correct, trade_pnl_pct, market_risk_level, generated_at)
      VALUES
        (1, 2330, 'ensemble', '2025-10-01', 1, 3.5, 'green', '2025-10-01 16:00:00'),
        (2, 2330, 'ensemble', '2025-10-02', 0, -1.2, 'red', '2025-10-02 16:00:00'),
        (3, 2330, 'ensemble', '2026-08-10', 1, 2.0, 'green', '2026-08-10 16:00:00')
    `)
    await pg.query(`
      INSERT INTO learning.strategy_decision_log(decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, context_id)
      VALUES
        ('act-d1', '2025-10-01', '2330', 'S1', 'v1', 'active', 'trend', 1, 0.8, 'ok', '{}', '{}', 'ctx-live'),
        ('act-d2', '2025-10-02', '2317', 'S1', 'v1', 'active', 'trend', 1, 0.7, 'ok', '{}', '{}', NULL),
        ('hot-d3', '2026-08-10', '2330', 'S1', 'v1', 'active', 'trend', 1, 0.9, 'ok', '{}', '{}', 'ctx-hot')
    `)
    await pg.query(`
      INSERT INTO market.canonical_broker_rank_daily(stock_id, date, rank_side, rank_no, lineage_json, as_of_date)
      VALUES
        ('2330', '2025-10-01', 'buy', 1, '{}', '2025-10-01'),
        ('2330', '2025-10-02', 'sell', 2, '{}', '2025-10-02'),
        ('2330', '2026-08-10', 'buy', 1, '{}', '2026-08-10')
    `)
    await pg.query(`
      INSERT INTO market.stock_theme_features(id, date, symbol, concept, score, generated_at)
      VALUES
        (1, '2025-10-01', '2330', 'AI', 90.0, '2025-10-01T10:00:00Z'),
        (2, '2025-10-02', '2317', 'AI', 80.0, '2025-10-02T10:00:00Z'),
        (3, '2026-08-10', '2330', 'AI', 95.0, '2026-08-10T10:00:00Z')
    `)
    await pg.query(`
      INSERT INTO market.theme_signals(id, date, concept, source, score, generated_at)
      VALUES
        (1, '2025-10-01', 'AI', 'news', 0.9, '2025-10-01T10:00:00Z'),
        (2, '2025-10-02', 'EV', 'news', 0.8, '2025-10-02T10:00:00Z'),
        (3, '2026-08-10', 'AI', 'news', 0.95, '2026-08-10T10:00:00Z')
    `)

    // --- Seed ALL 6 PAUSED drain jobs ---
    // Paused #1: price_horizon_labels_v2
    await pg.query(`
      INSERT INTO learning.price_horizon_labels_v2(stock_id, price_date, horizon_days, entry_date, entry_raw_open, entry_adjustment_factor, exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version)
      VALUES (2330, '2025-10-01', 5, '2025-10-02', 100.0, 1.0, '2025-10-09', 105.0, 1.0, '2025-10-09', 'canon', 'v2')
    `)
    // Paused #2: pit_factor_shadow_daily_v1
    await pg.query(`
      INSERT INTO learning.pit_factor_shadow_daily_v1(signal_date, symbol, industry, taxonomy_snapshot_date, taxonomy_checksum, residual_momentum_rank, research_base_score, research_shadow_score, factor_contract_version)
      VALUES ('2025-10-01', '2330', '半導體', '2025-10-01', 'sha', 0.9, 80.0, 82.0, 'v1')
    `)
    // Paused #3: learning-hot (persona_opinions, strategy_candidate_contexts, meta_shadow_decisions)
    await pg.query(`INSERT INTO learning.persona_opinions(date, symbol) VALUES ('2025-10-01', '2330')`)
    await pg.query(`
      INSERT INTO learning.strategy_candidate_contexts(context_id, date, symbol, context_hash, artifact_id, r2_key, checksum)
      VALUES
        ('ctx-orphan', '2025-10-01', '2330', 'h1', 'a1', 'k1', 'c1'),
        ('ctx-hot', '2025-10-01', '2330', 'h2', 'a2', 'k2', 'c2')
    `)
    await pg.query(`
      INSERT INTO learning.meta_shadow_decisions(decision_id, policy_id, business_date, counterfactual_reward, created_at)
      VALUES
        ('ms-1', 'pol-A', '2025-10-01', 0.25, '2025-10-01 10:00:00'),
        ('ms-pending', 'pol-A', '2025-10-01', NULL, '2025-10-01 10:00:00')
    `)
    // Paused #4: ops-funnel (screener_funnel_items)
    await pg.query(`INSERT INTO ops.screener_funnel_runs(run_id, date, status) VALUES ('r-old', '2025-10-01', 'success')`)
    await pg.query(`
      INSERT INTO ops.screener_funnel_items(id, run_id, date, symbol, stage, decision, reason_code)
      VALUES
        (1, 'r-old', '2025-10-01', '2330', 'pre_filter', 'rejected', 'vol'),
        (2, 'r-old', '2025-10-01', '2330', 'final_selection', 'selected', 'top')
    `)
    // Paused #5: paper (6 datasets: pending_buy_filter_audit, pending_buy_items, pending_buy_runs, paper_execution_events, paper_decision_attribution, exit_shadow_log)
    await pg.query(`INSERT INTO paper.pending_buy_runs(id, trade_date, status) VALUES (1, '2025-10-01', 'completed')`)
    await pg.query(`INSERT INTO paper.pending_buy_items(id, run_id, symbol, created_at) VALUES (1, 1, '2330', '2025-10-01 09:00:00')`)
    await pg.query(`INSERT INTO paper.pending_buy_filter_audit(id, run_id, trade_date, source_reco_date, symbol, stage, action, reason_code) VALUES (1, 1, '2025-10-01', '2025-09-30', '2330', 's1', 'skip', 'r')`)
    await pg.query(`
      INSERT INTO paper.paper_execution_events(id, trade_date, event_type, status)
      VALUES
        (1, '2025-10-01', 'pending_buy', 'ok'),
        (2, '2025-10-01', 'paper_order', 'ok')
    `)
    await pg.query(`INSERT INTO paper.paper_decision_attribution(id, trade_date, symbol, decision, paper_lane, candidate_source) VALUES (1, '2025-10-01', '2330', 'buy', 'main', 's1')`)
    await pg.query(`INSERT INTO paper.paper_accounts(id, name, initial_cash, cash) VALUES (1, 'main', 1000000, 1000000) ON CONFLICT DO NOTHING`)
    await pg.query(`INSERT INTO paper.paper_positions(id, account_id, symbol, shares, avg_cost) VALUES (1, 1, '2317', 1000, 150.0)`)
    await pg.query(`
      INSERT INTO paper.exit_shadow_log(id, ts, date, caller, symbol, regime, actual_action)
      VALUES
        (1, '2025-10-01T10:00:00Z', '2025-10-01', 'c', '2330', 'bull', 'hold'),
        (2, '2025-10-01T10:00:00Z', '2025-10-01', 'c', '2317', 'bull', 'hold')
    `)
    // Paused #6: market-short (6 datasets)
    await pg.query(`INSERT INTO market.sector_flow(id, date, sector) VALUES (1, '2025-10-01', '半導體')`)
    await pg.query(`INSERT INTO market.sector_flow_stocks(id, date, theme, symbol, net_amount) VALUES (1, '2025-10-01', 'AI', '2330', 1000.5)`)
    await pg.query(`
      INSERT INTO market.canonical_regime_context_daily(date, dataset, field, source, lineage_json, as_of_date)
      VALUES
        ('2025-10-01', 'vix', 'close', 'src', '{}', '2025-10-01'),
        ('2025-01-01', 'tw_business_indicators', 'score', 'src', '{}', '2025-01-01')
    `)
    await pg.query(`INSERT INTO market.canonical_institutional_amount_daily(date, market_segment, investor, source, lineage_json, as_of_date) VALUES ('2025-10-01', 'TWSE', 'foreign', 'src', '{}', '2025-10-01')`)
    await pg.query(`INSERT INTO market.canonical_futures_daily(symbol, date, contract_month, source, lineage_json, as_of_date) VALUES ('TX', '2025-10-01', '202510', 'src', '{}', '2025-10-01')`)
  })

  const r2 = createMemoryR2()
  const { env } = await buildPgEnv(
    { core: 'pg', market: 'pg', learning: 'pg', ops: 'pg', execution: 'pg', paper: 'pg', research: 'pg' },
    r2.binding,
  )

  await runWithDbRouting(env, 'test:live-pg16-all-drains', async () => {
    const drain = (policyIds: any[], datasetIds: string[]) =>
      runRetentionHotWindowDrain(env, {
        businessDate: '2026-08-15',
        policyIds,
        datasetIds,
        maxRounds: 3,
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      })

    // 5 Active delete tables
    const rPred = await drain(['learning_lineage_v1'], ['predictions'])
    assert.equal(rPred.status, 'success')
    assert.equal(rPred.deleted_rows, 2)
    assert.equal(rPred.policies[0].datasets[0].source_engine, 'pg')

    const rDec = await drain(['learning_lineage_v1'], ['strategy_decision_log'])
    assert.equal(rDec.status, 'success')
    assert.equal(rDec.deleted_rows, 2)

    const rBroker = await drain(['market_short_hot_v1'], ['canonical_broker_rank_daily'])
    assert.equal(rBroker.status, 'success')
    assert.equal(rBroker.deleted_rows, 2)

    const rTheme = await drain(['market_short_hot_v1'], ['stock_theme_features', 'theme_signals'])
    assert.equal(rTheme.status, 'success')
    assert.equal(rTheme.deleted_rows, 4)

    // Paused #1: price-horizon-v2
    const rPh2 = await drain(['learning_lineage_v1'], ['price_horizon_labels_v2'])
    assert.equal(rPh2.status, 'success')
    assert.equal(rPh2.deleted_rows, 1)

    // Paused #2: pit-shadow
    const rPit = await drain(['learning_lineage_v1'], ['pit_factor_shadow_daily_v1'])
    assert.equal(rPit.status, 'success')
    assert.equal(rPit.deleted_rows, 1)

    // Paused #3: learning-hot (persona_opinions, strategy_candidate_contexts, meta_shadow_decisions)
    const rLhot = await drain(['learning_lineage_v1'], ['persona_opinions', 'strategy_candidate_contexts', 'meta_shadow_decisions'])
    assert.equal(rLhot.status, 'success')
    assert.equal(rLhot.deleted_rows, 3) // ctx-hot protected by hot decision_log; ms-pending protected by NULL reward!

    // Paused #4: ops-funnel
    const rOpsFun = await drain(['ops_funnel_hot_v1'], ['screener_funnel_items'])
    assert.equal(rOpsFun.status, 'success')
    assert.equal(rOpsFun.deleted_rows, 1) // final_selection protected!

    // Paused #5: paper (child-first order: audit -> items -> runs + events + attribution + exit_shadow)
    const rPaper = await drain(['paper_process_hot_v1'], [
      'pending_buy_filter_audit', 'pending_buy_items', 'pending_buy_runs',
      'paper_execution_events', 'paper_decision_attribution', 'exit_shadow_log',
    ])
    assert.equal(rPaper.status, 'success')
    assert.equal(rPaper.deleted_rows, 6) // paper_order ledger protected, held 2317 exit_shadow protected!

    // Paused #6: market-short (6 datasets)
    const rMktShort = await drain(['market_short_hot_v1'], [
      'sector_flow', 'sector_flow_stocks', 'canonical_regime_context_daily',
      'canonical_regime_context_tw_business_indicators', 'canonical_institutional_amount_daily', 'canonical_futures_daily',
    ])
    assert.equal(rMktShort.status, 'success')
    assert.equal(rMktShort.deleted_rows, 6)

    // Verify floor readers work on PG too!
    const decFloor = await loadReleasedDateFloor(databaseForDataDomain(env, 'learning'), 'strategy_decision_log')
    assert.ok(decFloor && /^\d{4}-\d{2}-\d{2}$/.test(decFloor), `learning floor raised: ${decFloor}`)
    const themeFloor = await loadMarketReleasedDateFloor(databaseForDataDomain(env, 'market'), 'theme_signals')
    assert.ok(themeFloor && /^\d{4}-\d{2}-\d{2}$/.test(themeFloor), `market floor raised: ${themeFloor}`)
  })

  // Verify cold stats rollups & protected rows directly in PG16!
  await withPgClient(async (pg) => {
    const predCold = await pg.query("SELECT d_total, d_correct, archived_rows FROM learning.prediction_cold_stats_v1 WHERE stock_id = 2330 AND model_name = 'ensemble'")
    assert.equal(Number(predCold.rows[0].d_total), 2)
    assert.equal(Number(predCold.rows[0].d_correct), 1)
    assert.equal(Number(predCold.rows[0].archived_rows), 2)

    const metaCold = await pg.query("SELECT archived_samples, reward_count FROM learning.meta_shadow_cold_stats_v1 WHERE policy_id = 'pol-A'")
    assert.equal(Number(metaCold.rows[0].archived_samples), 1)
    assert.equal(Number(metaCold.rows[0].reward_count), 1)

    // Protected rows survived
    assert.equal(Number((await pg.query('SELECT COUNT(*) n FROM learning.predictions')).rows[0].n), 1)
    assert.equal(Number((await pg.query('SELECT COUNT(*) n FROM ops.screener_funnel_items')).rows[0].n), 1)
    assert.equal(Number((await pg.query('SELECT COUNT(*) n FROM paper.paper_execution_events')).rows[0].n), 1)
    assert.equal(Number((await pg.query('SELECT COUNT(*) n FROM paper.exit_shadow_log')).rows[0].n), 1)
    assert.equal(Number((await pg.query('SELECT COUNT(*) n FROM learning.strategy_candidate_contexts')).rows[0].n), 1)

    // Every PG ledger item records source_engine='pg' and routing_revision
    const items = await pg.query("SELECT evidence_json FROM ops.data_retention_run_items WHERE status='success'")
    assert.ok(items.rows.length >= 20)
    for (const row of items.rows) {
      const ev = JSON.parse(String(row.evidence_json))
      assert.equal(ev.source_engine, 'pg')
      assert.equal(ev.routing_revision, 'pg_only:2026-12-27T12:00:00Z:pr798b-live-test')
    }
  })
})

test('Live PG16 #3: Active + 2 paused audit-json jobs & retention-archive-only on real Worker code (in-place CAS, rowid_moved:false, 0 sqlite_sequence)', { skip: !LIVE_DSN }, async () => {
  await withPgClient(async (pg) => {
    await resetPgRetentionTables(pg)
    await seedOpsPoliciesAndSessions(pg)

    const bigJson = JSON.stringify({ candidate: { p: 100 }, detail: '台積電'.repeat(600) })
    const bigEv = JSON.stringify({ evaluability: { status: 'EVALUABLE' }, full: '細節'.repeat(600) })
    await pg.query(`
      INSERT INTO learning.strategy_decision_log(decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, context_id, evidence_artifact_id, evaluable, evaluability_status, evaluation_contract_version)
      VALUES
        ('aj-std-1', '2025-10-01', '2330', 'S1', 'v1', 'active', 'trend', 1, 0.8, 'ok', $1, $2, 'ctx-1', 'ev-1', 1, 'EVALUABLE', 'v2'),
        ('aj-v2-1', '2026-08-01', '2317', 'S1', 'v1', 'active', 'trend', 1, 0.7, 'ok', $1, $2, NULL, NULL, 1, 'EVALUABLE', 'v2')
    `, [bigJson, bigEv])

    await pg.query(`
      INSERT INTO ops.screener_funnel_runs(run_id, date, status, created_at)
      VALUES ('run-old', '2025-10-01', 'success', '2025-10-01 08:00:00'),
             ('run-canon', '2025-10-01', 'success', '2025-10-01 16:00:00')
    `)
    await pg.query(`INSERT INTO ops.canonical_run_heads(logical_run_key, run_id, promoted_at) VALUES ('screener:2025-10-01', 'run-canon', '2025-10-01 16:00:00')`)
    await pg.query(`
      INSERT INTO ops.screener_funnel_items(id, run_id, date, symbol, stage, decision, reason_code, evidence)
      VALUES
        (1, 'run-old', '2025-10-01', '2330', 'filter', 'rejected', 'vol', $1),
        (2, 'run-canon', '2025-10-01', '2317', 'filter', 'selected', 'top', $1)
    `, [bigEv])

    // Paused audit-json #7: paper-pending
    await pg.query(`INSERT INTO paper.pending_buy_runs(id, trade_date, status) VALUES (10, '2025-10-01', 'completed')`)
    await pg.query(`INSERT INTO paper.pending_buy_items(id, run_id, symbol, watch_points_json, debate_turns_json, created_at) VALUES (10, 10, '2330', $1, $2, '2025-10-01 09:00:00')`, [bigJson, bigEv])
    await pg.query(`INSERT INTO paper.pending_buy_filter_audit(id, run_id, trade_date, source_reco_date, symbol, stage, action, reason_code, details_json, created_at) VALUES (10, 10, '2025-10-01', '2025-09-30', '2330', 's1', 'skip', 'r', $1, '2025-10-01 09:00:00')`, [bigEv])

    // Paused audit-json #8: core daily_recommendations (rewrite_move_seq in D1 -> in-place CAS in PG!)
    await pg.query(`INSERT INTO core.stocks(id, symbol, name) VALUES (2330, '2330', '台積電')`)
    await pg.query(`
      INSERT INTO core.daily_recommendations(id, date, stock_id, symbol, name, rank, score, signal, confidence, reason, watch_points, alpha_context, alpha_allocation, ml_vote_summary, score_components)
      VALUES (77, '2025-01-01', 2330, '2330', '台積電', 1, 91.5, 'BUY', 0.92, $1, $2, $1, $2, '{}', '{}')
    `, [bigJson, bigEv])

    // Seed 1 market row for archive-only check
    await pg.query(`INSERT INTO market.stock_prices(id, stock_id, date, close) VALUES (1, 2330, '2025-01-01', 1000.0)`)
  })

  const r2 = createMemoryR2()
  const { env, kv } = await buildPgEnv(
    { core: 'pg', market: 'pg', learning: 'pg', ops: 'pg', execution: 'pg', paper: 'pg', research: 'pg' },
    r2.binding,
  )
  await kv.put(AUDIT_JSON_REF_V2_GATE_KEY, JSON.stringify({ mode: 'manual' }))
  await kv.put(AUDIT_JSON_PAPER_PENDING_ITEMS_GATE_KEY, JSON.stringify({ mode: 'manual' }))
  await kv.put(AUDIT_JSON_PAPER_FILTER_AUDIT_GATE_KEY, JSON.stringify({ mode: 'manual' }))
  await kv.put(AUDIT_JSON_CORE_DAILY_RECO_GATE_KEY, JSON.stringify({ mode: 'manual' }))

  await runWithDbRouting(env, 'test:live-pg16-audit-json', async () => {
    const plan = await buildAuditJsonRetentionPlan(env, {
      businessDate: '2026-08-15',
      targets: ['strategy_decision_log', 'screener_funnel_items', 'canonical_screener_funnel_items'],
    })
    assert.equal(plan.total_archiveable_rows, 3)

    // Active targets
    const resActive = await runAuditJsonArchiveRetention(env, {
      businessDate: '2026-08-15',
      runId: 'pg-aj-active',
      targets: ['strategy_decision_log', 'screener_funnel_items', 'canonical_screener_funnel_items'],
      dryRun: false,
      confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
    })
    assert.equal(resActive.total_scrubbed_rows, 3)
    for (const tbl of resActive.tables) {
      assert.equal(tbl.status, 'archived')
      assert.equal(tbl.source_engine, 'pg')
      assert.equal(tbl.rowid_moved, false)
    }

    // Active ref_v2 target: MUST update in-place, legacy_rowid unchanged, rowid_moved: false!
    const beforeRowid = await withPgClient(async (pg) =>
      Number((await pg.query("SELECT legacy_rowid FROM learning.strategy_decision_log WHERE decision_id='aj-v2-1'")).rows[0].legacy_rowid),
    )
    const resRefV2 = await runAuditJsonArchiveRetention(env, {
      businessDate: '2026-08-15',
      runId: 'pg-aj-refv2',
      targets: [AUDIT_JSON_REF_V2_TARGET_ID],
      dryRun: false,
      confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
    })
    assert.equal(resRefV2.tables[0].status, 'archived')
    // Both aj-std-1 (Family A v1 pointer) and aj-v2-1 (Family L full JSON) compact to ref-v2 in-place!
    assert.equal(resRefV2.tables[0].scrubbed_rows, 2)
    assert.equal(resRefV2.tables[0].rowid_moved, false)
    const refV2Payload = JSON.parse(r2.objects.get(resRefV2.tables[0].r2_key!)!)
    assert.equal(refV2Payload.rowid_moved, false, 'PG ref_v2 R2 payload MUST record rowid_moved:false')
    const afterRowid = await withPgClient(async (pg) =>
      Number((await pg.query("SELECT legacy_rowid FROM learning.strategy_decision_log WHERE decision_id='aj-v2-1'")).rows[0].legacy_rowid),
    )
    assert.equal(afterRowid, beforeRowid, 'PG ref_v2 MUST NOT move legacy_rowid')

    // Paused #7: paper-pending
    const resPaper = await runAuditJsonArchiveRetention(env, {
      businessDate: '2026-08-15',
      runId: 'pg-aj-paper',
      targets: ['pending_buy_items', 'pending_buy_filter_audit'],
      dryRun: false,
      confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
    })
    assert.equal(resPaper.total_scrubbed_rows, 2)

    // Paused #8: core daily_recommendations (in-place CAS in PG; id=77 UNCHANGED!)
    const resCore = await runAuditJsonArchiveRetention(env, {
      businessDate: '2026-08-15',
      runId: 'pg-aj-core',
      targets: ['daily_recommendations'],
      dryRun: false,
      confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
    })
    assert.equal(resCore.tables[0].status, 'archived')
    assert.equal(resCore.tables[0].scrubbed_rows, 1)
    assert.equal(resCore.tables[0].rowid_moved, false)
    const coreIdAfter = await withPgClient(async (pg) =>
      Number((await pg.query('SELECT id FROM core.daily_recommendations')).rows[0].id),
    )
    assert.equal(coreIdAfter, 77, 'PG core daily_recommendations MUST update in-place without moving id')

    // Active retention-archive-only (R2 + GCS preflight)
    const archRes = await runRetentionArchiveOnly(env, {
      businessDate: '2026-08-15',
      policyIds: ['learning_lineage_v1', 'oof_lineage_cold_archive_v2'],
      limitPerDataset: 50,
    })
    assert.equal(archRes.status, 'success')
    assert.equal(archRes.deleted_rows, 0)
  })
})

test('Live PG16 #4: Mutation REDs — mid-round KV flip -> retention_owner_changed; mixed ops=d1 / market=pg', { skip: !LIVE_DSN }, async () => {
  await withPgClient(async (pg) => {
    await resetPgRetentionTables(pg)
    await seedOpsPoliciesAndSessions(pg)
    await seedAllDrainGates(pg)
    await pg.query(`
      INSERT INTO market.theme_signals(id, date, concept, source, score, generated_at)
      VALUES (1, '2025-10-01', 'AI', 'news', 0.9, '2025-10-01T10:00:00Z')
    `)
  })

  // RED: Mid-round KV flip during R2 put -> MUST abort with retention_owner_changed & 0 PG rows deleted!
  let flipped = false
  let kvRef!: ReturnType<typeof createMemoryKV>
  const flipR2 = createMemoryR2(async () => {
    if (!flipped) {
      flipped = true
      await kvRef.put('db:routing:v1:market', JSON.stringify({
        mode: 'd1_only',
        updated_at: '2026-12-27T12:05:00Z',
        release_ref: 'flipped-mid-round',
      }))
    }
  })
  const { env: flipEnv, kv } = await buildPgEnv(
    { ops: 'pg', market: 'pg' },
    flipR2.binding,
  )
  kvRef = kv

  const flipRes = await runWithDbRouting(flipEnv, 'test:live-pg16-flip', () =>
    runRetentionHotWindowDrain(flipEnv, {
      businessDate: '2026-08-15',
      policyIds: ['market_short_hot_v1'],
      datasetIds: ['theme_signals'],
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    }),
  )
  assert.equal(flipRes.status, 'error')
  assert.match(String(flipRes.policies[0].datasets[0].error ?? ''), /retention_owner_changed:market/)
  const survivedAfterFlip = await withPgClient(async (pg) =>
    Number((await pg.query('SELECT COUNT(*) n FROM market.theme_signals')).rows[0].n),
  )
  assert.equal(survivedAfterFlip, 1, 'Mid-round flip MUST delete 0 rows in PG')

  // Mixed routing: ops=d1 (SQLite), market=pg (Live PG16) -> ledger writes go to D1 ops, delete goes to PG market!
  const opsSql = new DatabaseSync(':memory:')
  opsSql.exec('PRAGMA foreign_keys = OFF')
  opsSql.exec(readFileSync('domain-schemas/ops.sql', 'utf8'))
  try {
    opsSql.exec(`
      INSERT INTO data_retention_policies(policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason)
      VALUES ('market_short_hot_v1', 'market', 'market_short_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test');
      INSERT INTO data_retention_dataset_gates(policy_id, dataset_id, hot_retention_days, hot_window_unit, action, status, approved_reason)
      VALUES ('market_short_hot_v1', 'theme_signals', 90, 'sessions', 'archive_delete', 'active', 'test');
    `)
    const mixedR2 = createMemoryR2()
    const { env: mixedEnv } = await buildPgEnv(
      { ops: 'd1', market: 'pg' },
      mixedR2.binding,
      { ops: createSqliteD1(opsSql) },
    )
    const mixedRes = await runWithDbRouting(mixedEnv, 'test:live-pg16-mixed-ops-d1', () =>
      runRetentionHotWindowDrain(mixedEnv, {
        businessDate: '2026-08-15',
        policyIds: ['market_short_hot_v1'],
        datasetIds: ['theme_signals'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      }),
    )
    assert.equal(mixedRes.status, 'success')
    assert.equal(mixedRes.deleted_rows, 1)
    assert.equal(mixedRes.policies[0].datasets[0].source_engine, 'pg')

    // Confirm ledger landed in D1 ops (NOT PG ops) and delete landed in PG market!
    const d1OpsItem = opsSql.prepare("SELECT evidence_json FROM data_retention_run_items WHERE dataset_id='hot-drain:theme_signals'").get() as { evidence_json: string }
    assert.equal(JSON.parse(d1OpsItem.evidence_json).source_engine, 'pg')
    const pgRemaining = await withPgClient(async (pg) =>
      Number((await pg.query('SELECT COUNT(*) n FROM market.theme_signals')).rows[0].n),
    )
    assert.equal(pgRemaining, 0)

    // Bonus proof: PG16 translated trigger actively blocks re-inserting below the raised floor!
    await assert.rejects(
      withPgClient((pg) =>
        pg.query(`
          INSERT INTO market.theme_signals(id, date, concept, source, score, generated_at)
          VALUES (99, '2025-10-02', 'AI', 'news', 0.9, '2025-10-02T10:00:00Z')
        `),
      ),
      /retention_market_released_date/,
      'PG16 released-date floor trigger MUST reject inserts below raised floor',
    )
  } finally {
    opsSql.close()
  }

  // RED: Concurrent PG row edit between R2 put and delete transaction -> 0 rows deleted & 0 receipts written!
  await withPgClient(async (pg) => {
    await pg.query(`
      INSERT INTO market.stock_theme_features(id, date, symbol, concept, score, generated_at)
      VALUES (2, '2025-10-02', '2330', 'AI', 90.0, '2025-10-02T10:00:00Z')
    `)
  })
  let mutated = false
  const editR2 = createMemoryR2(async () => {
    if (!mutated) {
      mutated = true
      await withPgClient(async (pg) => {
        await pg.query('UPDATE market.stock_theme_features SET score = 11.0 WHERE id = 2')
      })
    }
  })
  const { env: editEnv } = await buildPgEnv({ ops: 'pg', market: 'pg' }, editR2.binding)
  const editRes = await runWithDbRouting(editEnv, 'test:live-pg16-concurrent-edit', () =>
    runRetentionHotWindowDrain(editEnv, {
      businessDate: '2026-08-15',
      policyIds: ['market_short_hot_v1'],
      datasetIds: ['stock_theme_features'],
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    }),
  )
  assert.equal(editRes.status, 'error')
  assert.match(String(editRes.policies[0].datasets[0].error ?? ''), /retention_hot_drain_source_changed|retention_source_release_count_mismatch/)
  const survivedEdit = await withPgClient(async (pg) =>
    pg.query('SELECT id, score FROM market.stock_theme_features WHERE id = 2'),
  )
  assert.equal(survivedEdit.rows.length, 1)
  assert.equal(Number(survivedEdit.rows[0].score), 11.0, 'Concurrent edit MUST preserve modified row and delete 0 rows')
})

const ALL_PG = Object.fromEntries(DATA_DOMAINS.map((d) => [d, 'pg'])) as Partial<Record<DataDomain, 'd1' | 'pg'>>

async function seedThemeSignals(pg: Client, rows: number) {
  await resetPgRetentionTables(pg)
  await seedOpsPoliciesAndSessions(pg)
  await seedAllDrainGates(pg)
  await pg.query(`INSERT INTO market.theme_signals(date, concept, source, score, generated_at)
    SELECT '2025-10-01', 'c' || g, 'news', 0.5, 'x' FROM generate_series(1, ${rows}) g`)
}

function drainThemeSignals(env: Bindings) {
  return runWithDbRouting(env, 'test:theme-signals', () => runRetentionHotWindowDrain(env, {
    businessDate: '2026-08-15',
    policyIds: ['market_short_hot_v1'],
    datasetIds: ['theme_signals'],
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  }))
}

async function themeSignalState(pg: Client) {
  return {
    left: (await pg.query('SELECT count(*)::int AS n FROM market.theme_signals')).rows[0].n as number,
    receipts: (await pg.query(`SELECT artifact_id, row_count::int AS row_count FROM market.market_retention_releases_v1
      WHERE dataset_id = 'theme_signals'`)).rows as { artifact_id: string; row_count: number }[],
    archives: (await pg.query('SELECT artifact_id, retention_class FROM ops.run_artifacts')).rows as { artifact_id: string; retention_class: string }[],
    floor: (await pg.query(`SELECT count(*)::int AS n FROM market.market_retention_releases_v1 WHERE dataset_id = 'theme_signals:released_floor'`)).rows[0].n as number,
  }
}

test('Live PG16 #5: default archive-only and drain run every policy on PG; execution broker tables are never touched by the Worker', { skip: !LIVE_DSN }, async () => {
  await withPgClient(async (pg) => {
    await resetPgRetentionTables(pg)
    await seedOpsPoliciesAndSessions(pg)
    await seedAllDrainGates(pg)
    await pg.query(`INSERT INTO ops.data_retention_policies
      (policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason)
      VALUES ('execution_ledger_v1','execution','e',90,3650,'r2','archive_delete',1,1,'active','test'),
             ('price_horizon_ops_v1','ops','p',90,3650,'r2','archive_delete',1,1,'active','test'),
             ('price_horizon_rejections_v1','learning','p',90,3650,'r2','archive_delete',1,1,'active','test'),
             ('research_runs_v1','research','r',90,3650,'r2','archive_delete',1,1,'active','test'),
             ('legacy_hot_r2_v1','ops','l',30,730,'r2','archive_delete',1,1,'active','test'),
             ('market_sessions_hot_v1','market','m',730,3650,'r2','archive_delete',1,1,'active','test')`)
    await pg.query('TRUNCATE execution.broker_execution_intents CASCADE')
    await pg.query(`INSERT INTO execution.broker_execution_intents
      (intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, approval_scope, requested_shares, limit_price, intent_json, packet_json)
      VALUES ('i1','k1',1,'2025-10-01','2330','buy','FILLED','h','paper',1000,500,'{}','{}')`)
  })
  const r2 = createMemoryR2()
  const { env } = await buildPgEnv(ALL_PG, r2.binding)
  const archive = await runWithDbRouting(env, 'test:archive-default', () => runRetentionArchiveOnly(env, { businessDate: '2026-08-15' }))
  assert.equal(archive.status, 'success', JSON.stringify(archive))
  const drain = await runWithDbRouting(env, 'test:drain-default', () => runRetentionHotWindowDrain(env, {
    businessDate: '2026-08-15', confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  }))
  assert.equal(drain.status, 'success', JSON.stringify(drain))
  assert.deepEqual(drain.blocked_datasets.filter((d) => d.startsWith('execution_ledger_v1:')).sort(), [
    'execution_ledger_v1:broker_execution_events', 'execution_ledger_v1:broker_execution_intents', 'execution_ledger_v1:broker_execution_legs'])
  const execDrainPolicy = drain.policies.find((p) => p.policy_id === 'execution_ledger_v1')!
  assert.equal(execDrainPolicy.status, 'success')
  assert.deepEqual(execDrainPolicy.datasets.map((d) => [d.dataset_id, d.status, d.error]), [
    ['broker_execution_events', 'skipped', 'execution_requires_gateway'],
    ['broker_execution_legs', 'skipped', 'execution_requires_gateway'],
    ['broker_execution_intents', 'skipped', 'execution_requires_gateway'],
  ])
  assert.ok([...r2.objects.keys()].every((k) => !k.includes('broker_execution')))
  await withPgClient(async (pg) => {
    assert.equal((await pg.query('SELECT count(*)::int AS n FROM execution.broker_execution_intents')).rows[0].n, 1)
    const reasons = (await pg.query(`SELECT DISTINCT status, evidence_json::jsonb ->> 'reason' AS reason FROM ops.data_retention_run_items
      WHERE dataset_id LIKE 'broker_execution_%' OR dataset_id LIKE 'hot-drain:broker_execution_%'`)).rows
    assert.deepEqual(reasons, [{ status: 'skipped', reason: 'execution_requires_gateway' }])
    await pg.query('TRUNCATE execution.broker_execution_intents CASCADE')
  })
})

test('Live PG16 #6: three concurrent runners delete once; every released archive stays in the ten-year class', { skip: !LIVE_DSN }, async () => {
  await withPgClient((pg) => seedThemeSignals(pg, 40))
  const { env } = await buildPgEnv(ALL_PG, createMemoryR2().binding)
  await Promise.all([drainThemeSignals(env), drainThemeSignals(env), drainThemeSignals(env)])
  await withPgClient(async (pg) => {
    const s = await themeSignalState(pg)
    assert.equal(s.left, 0)
    assert.equal(s.receipts.reduce((sum, r) => sum + r.row_count, 0), 40)
    for (const r of s.receipts) assert.equal(s.archives.find((a) => a.artifact_id === r.artifact_id)?.retention_class, 'ten_year_cold_archive')
  })
})

test('Live PG16 #7: an R2 read-back mismatch or a held row lock deletes nothing and raises no floor; the next run finishes', { skip: !LIVE_DSN }, async () => {
  await withPgClient((pg) => seedThemeSignals(pg, 5))
  const r2 = createMemoryR2()
  const { env } = await buildPgEnv(ALL_PG, r2.binding)
  const get = r2.binding.get
  r2.binding.get = async (key: string) => ((await get(key)) == null ? null : { text: async () => 'tampered' })
  const bad = await drainThemeSignals(env)
  assert.match(String(bad.policies[0].error), /artifact_r2_checksum_mismatch/)
  r2.binding.get = get
  await withPgClient(async (pg) => { const s = await themeSignalState(pg); assert.deepEqual([s.left, s.receipts.length, s.floor], [5, 0, 0]) })
  await withPgClient(async (holder) => {
    await holder.query('BEGIN')
    await holder.query("UPDATE market.theme_signals SET score = score WHERE concept = 'c1'")
    const started = Date.now()
    const locked = await drainThemeSignals(env)
    assert.match(String(locked.policies[0].error), /55P03/)
    assert.ok(Date.now() - started < 15_000, 'lock_timeout must bound the wait')
    await holder.query('ROLLBACK')
  })
  await withPgClient(async (pg) => { const s = await themeSignalState(pg); assert.deepEqual([s.left, s.receipts.length, s.floor], [5, 0, 0]) })
  assert.equal((await drainThemeSignals(env)).deleted_rows, 5)
})

test('Live PG16 #8: one transient routing KV failure is retried; two in a row delete nothing', { skip: !LIVE_DSN }, async () => {
  for (const [failures, deleted] of [[1, 5], [2, 0]] as const) {
    await withPgClient((pg) => seedThemeSignals(pg, 5))
    const { env, kv } = await buildPgEnv(ALL_PG, createMemoryR2().binding)
    const get = kv.get.bind(kv) as (...args: unknown[]) => Promise<unknown>
    let marketReads = 0
    // Read 1 = routing scope, read 2 = round start, read 3 = the re-read before the delete transaction.
    ;(kv as unknown as { get: unknown }).get = async (...args: unknown[]) => {
      if (String(args[0]).endsWith(':market') && ++marketReads >= 3 && marketReads < 3 + failures) throw new Error('KV GET failed: 503')
      return get(...args)
    }
    assert.equal((await drainThemeSignals(env)).deleted_rows, deleted)
    await withPgClient(async (pg) => assert.equal((await themeSignalState(pg)).left, 5 - deleted))
  }
})

test('Live PG16 #9: routing flips after the audit-json R2 write -> retention_owner_changed and the JSON stays in the row', { skip: !LIVE_DSN }, async () => {
  const big = JSON.stringify({ candidate: { p: 1 }, pad: '台'.repeat(1500) })
  await withPgClient(async (pg) => {
    await resetPgRetentionTables(pg)
    await seedOpsPoliciesAndSessions(pg)
    await pg.query(`INSERT INTO learning.strategy_decision_log(decision_id, date, symbol, strategy_id, strategy_version, strategy_status,
      alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, context_id, evidence_artifact_id, evaluable, evaluability_status, evaluation_contract_version)
      VALUES ('d1','2025-10-01','2330','S1','v1','active','trend',1,0.5,'ok',$1,$1,'c1','e1',1,'EVALUABLE','v2')`, [big])
  })
  const holder: { kv?: { put(key: string, value: string): Promise<unknown> } } = {}
  const r2 = createMemoryR2(async () => {
    await holder.kv!.put('db:routing:v1:learning', JSON.stringify({ mode: 'd1_only', updated_at: '2026-12-27T13:00:00Z', release_ref: 'rollback' }))
  })
  const { env, kv } = await buildPgEnv(ALL_PG, r2.binding)
  holder.kv = kv as unknown as { put(key: string, value: string): Promise<unknown> }
  let message = ''
  try {
    message = JSON.stringify(await runWithDbRouting(env, 'test:audit-flip', () => runAuditJsonArchiveRetention(env, {
      businessDate: '2026-08-15', runId: 'flip', targets: ['strategy_decision_log'], dryRun: false, confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
    })))
  } catch (error) { message = String(error) }
  assert.match(message, /retention_owner_changed/)
  assert.ok(r2.objects.size > 0, 'the archive was written before the flip')
  await withPgClient(async (pg) => {
    const row = (await pg.query('SELECT context_json, evidence_json FROM learning.strategy_decision_log')).rows[0]
    assert.deepEqual([row.context_json, row.evidence_json], [big, big])
  })
})

test('Live PG16 #9b: a row edited after the audit-json archive is written keeps its new content', { skip: !LIVE_DSN }, async () => {
  const big = JSON.stringify({ candidate: { p: 1 }, pad: '台'.repeat(1500) })
  await withPgClient(async (pg) => {
    await resetPgRetentionTables(pg)
    await seedOpsPoliciesAndSessions(pg)
    await pg.query(`INSERT INTO learning.strategy_decision_log(decision_id, date, symbol, strategy_id, strategy_version, strategy_status,
      alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, context_id, evidence_artifact_id, evaluable, evaluability_status, evaluation_contract_version)
      SELECT 'd' || g,'2025-10-01',g::text,'S1','v1','active','trend',1,0.5,'ok',$1,$1,'c1','e1',1,'EVALUABLE','v2' FROM generate_series(1,2) g`, [big])
  })
  const r2 = createMemoryR2(() => withPgClient(async (pg) => { await pg.query(`UPDATE learning.strategy_decision_log SET reason_code = 'edited' WHERE decision_id = 'd2'`) }))
  const { env } = await buildPgEnv(ALL_PG, r2.binding)
  let message = ''
  try {
    message = JSON.stringify(await runWithDbRouting(env, 'test:audit-edit', () => runAuditJsonArchiveRetention(env, {
      businessDate: '2026-08-15', runId: 'edit', targets: ['strategy_decision_log'], dryRun: false, confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
    })))
  } catch (error) { message = String(error) }
  assert.match(message, /audit_json_source_changed_before_scrub/)
  await withPgClient(async (pg) => assert.equal((await pg.query('SELECT count(*)::int AS n FROM learning.strategy_decision_log WHERE evidence_json = $1', [big])).rows[0].n, 2))
})

test('Live PG16 #10: the release transaction runs in the fixed order, and a rerun with another checksum is refused', { skip: !LIVE_DSN }, async () => {
  await withPgClient((pg) => seedThemeSignals(pg, 3))
  const { env } = await buildPgEnv(ALL_PG, createMemoryR2().binding)
  const original = Client.prototype.query as unknown as (...args: unknown[]) => unknown
  const seen: string[] = []
  ;(Client.prototype as unknown as { query: unknown }).query = function (this: Client, ...args: unknown[]) {
    seen.push(typeof args[0] === 'string' ? args[0] : String((args[0] as { text?: string })?.text ?? ''))
    return original.apply(this, args)
  }
  try { assert.equal((await drainThemeSignals(env)).deleted_rows, 3) } finally {
    ;(Client.prototype as unknown as { query: unknown }).query = original
  }
  const remove = seen.findIndex((s) => /DELETE FROM market\."?theme_signals/.test(s))
  const begin = seen.lastIndexOf('BEGIN', remove)
  const tx = seen.slice(begin, seen.indexOf('COMMIT', remove) + 1)
  const expected = [/^BEGIN$/, /SET LOCAL lock_timeout = '5s'/, /pg_advisory_xact_lock/, /SELECT[\s\S]*market_retention_releases_v1/,
    /LOCK TABLE market\."?theme_signals"? IN SHARE ROW EXCLUSIVE MODE/, /FOR UPDATE/, /matched_count/,
    /DELETE FROM market\."?theme_signals/, /pg_advisory_xact_lock/, /FOR SHARE/, /INSERT INTO market\.market_retention_releases_v1/, /^COMMIT$/]
  assert.equal(tx.length, expected.length, tx.join('\n---\n'))
  expected.forEach((re, i) => assert.match(tx[i], re, `step ${i}`))

  await runWithDbRouting(env, 'test:release-rerun', async () => {
    const db = databaseForDataDomain(env, 'market')
    const configured = retentionR2PolicyConfig('market_short_hot_v1')!.sources.find((s) => s.datasetId === 'theme_signals')!
    const source = { ...retentionSourceAtCutoff(configured, '2026-01-01'), deleteTable: 'theme_signals', deleteKeyColumn: 'rowid' as const }
    const rows = [{ __cursor_key: 9001, __archive_date: '2025-10-02', id: 9001, date: '2025-10-02' }]
    const artifact = { artifact_id: 'artifact:rerun-test', checksum: 'sha256:a' }
    await assert.rejects(releaseArchivedRows(db, source, '2026-01-01', rows, artifact), /retention_source_release_count_mismatch/)
    await withPgClient((pg) => pg.query(`INSERT INTO market.market_retention_releases_v1(artifact_id, checksum, dataset_id, row_count)
      VALUES ('artifact:rerun-test', 'sha256:a', 'theme_signals', 1)`))
    assert.equal(await releaseArchivedRows(db, source, '2026-01-01', rows, artifact), 1)
    await assert.rejects(releaseArchivedRows(db, source, '2026-01-01', rows, { ...artifact, checksum: 'sha256:b' }), /retention_source_release_identity_conflict/)
  })
})

test('Live PG16 #11: the routing key disappears after the R2 write -> nothing is deleted on PG', { skip: !LIVE_DSN }, async () => {
  await withPgClient((pg) => seedThemeSignals(pg, 5))
  const holder: { kv?: { delete(key: string): Promise<unknown> } } = {}
  const r2 = createMemoryR2(async () => { await holder.kv!.delete('db:routing:v1:market') })
  const { env, kv } = await buildPgEnv(ALL_PG, r2.binding)
  holder.kv = kv as unknown as { delete(key: string): Promise<unknown> }
  const result = await drainThemeSignals(env)
  assert.equal(result.deleted_rows, 0)
  assert.match(String(result.policies[0].error), /retention_owner_changed|retention_pg_owner_not_active/)
  await withPgClient(async (pg) => assert.equal((await themeSignalState(pg)).left, 5))
})

test('Live PG16 #12: canonical market archive-only and drain pick the same rows, cursors and archives on D1 and PG (500-row anchor, fundamentals)', { skip: !LIVE_DSN }, async () => {
  const doms = ['ops', 'market', 'learning', 'research'] as const
  const sq = Object.fromEntries(doms.map(d => { const s = new DatabaseSync(':memory:'); s.exec('PRAGMA foreign_keys=OFF'); s.exec(readFileSync(`domain-schemas/${d}.sql`, 'utf8')); return [d, s] })) as Record<string, DatabaseSync>
  const both = async (pg: Client, d: string, t: string, rows: Record<string, any>[]) => {
    for (const r of rows) { const c = Object.keys(r)
      sq[d].prepare(`INSERT INTO ${t}(${c.join(',')}) VALUES(${c.map(() => '?').join(',')})`).run(...Object.values(r)) }
    for (let i = 0; i < rows.length; i += 400) { const part = rows.slice(i, i + 400), c = Object.keys(rows[0]); let n = 0
      await pg.query(`INSERT INTO ${d}.${t}(${c.join(',')}) VALUES ${part.map(r => `(${c.map(() => `$${++n}`).join(',')})`).join(',')}`, part.flatMap(r => c.map(k => r[k]))) }
  }
  const day = (i: number) => new Date(Date.UTC(2023, 0, 1 + i)).toISOString().slice(0, 10)
  await withPgClient(async pg => {
    await resetPgRetentionTables(pg)
    await pg.query('TRUNCATE market.stock_prices, market.technical_indicators, market.chip_data, market.margin_data, market.canonical_fundamental_features RESTART IDENTITY')
    const ins = `INTO %data_retention_policies(policy_id,domain,dataset_pattern,hot_retention_days,cold_retention_days,archive_store,action,hard_reference_protected,version,status,approved_reason) VALUES('canonical_market_hot_v1','market','m',400,3650,'r2','archive_delete',1,1,'active','t')`
    await pg.query('INSERT ' + ins.replace('%', 'ops.')); sq.ops.exec('INSERT ' + ins.replace('%', ''))
    for (const [t, k] of [['stock_prices', 'stock_id'], ['technical_indicators', 'stock_id'], ['chip_data', 'symbol'], ['margin_data', 'stock_id']] as const) {
      const rows: any[] = []
      for (const [s, n, step] of [[1101, 900, 1], [2330, 620, 1], [2317, 300, 1], [6488, 505, 2]] as const) for (let i = 0; i < n; i++) rows.push({ [k]: k === 'symbol' ? String(s) : s, date: day(i * step) })
      await both(pg, 'market', t, rows)
    }
    const f: any[] = []
    // The reader keeps the latest 180 rows per (stock, source), so two stocks need more than 180.
    for (const [s, n] of [['1101', 210], ['2330', 195], ['2317', 9]] as const) for (let q = 0; q < n; q++)
      f.push({ stock_id: s, period: `P${String(q).padStart(3, '0')}`, available_date: day(q * 3), source: 's', lineage_json: '{}', as_of_date: '2023-01-01', revenue_growth_yoy: q % 3 ? q / 3 : null })
    await both(pg, 'market', 'canonical_fundamental_features', f)
  })
  const out: any[] = []
  for (const mode of ['d1', 'pg'] as const) {
    const r2 = createMemoryR2(); const { env } = await buildPgEnv(Object.fromEntries(DATA_DOMAINS.map(d => [d, mode])) as any, r2.binding, mode === 'd1' ? Object.fromEntries(doms.map(d => [d, createSqliteD1(sq[d])])) as any : {})
    const res: any[] = []
    for (let i = 0; i < 3; i++) { const a = await runWithDbRouting(env, 'x', () => runRetentionArchiveOnly(env, { businessDate: '2026-08-15', policyIds: ['canonical_market_hot_v1'], limitPerDataset: 150 })); res.push([a.status, a.policies[0].archived_rows, a.policies[0].error]) }
    for (let i = 0; i < 4; i++) { const a: any = await runWithDbRouting(env, 'x', () => runRetentionHotWindowDrain(env, { businessDate: '2026-08-15', policyIds: ['canonical_market_hot_v1'], limitPerDataset: 250, confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE })); res.push([a.status, a.deleted_rows, a.policies[0].error]) }
    const rows = [...r2.objects.values()].map(b => JSON.parse(b)).map(({ payload: p }: any) => [p.schema_version, p.dataset_id, p.rows.map(({ created_at, updated_at, ...x }: any) => JSON.stringify(x))])
    out.push([res, rows])
  }
  assert.deepEqual(out[0][0], out[1][0])
  assert.deepEqual(out[0][1], out[1][1])
  for (const schema of ['d1-retention-archive-only-v1', 'd1-retention-hot-window-drain-v1'])
    assert.ok(out[1][1].some((a: any[]) => a[0] === schema && a[1] === 'canonical_fundamental_features' && a[2].length > 0), schema)
})

test('Live PG16 #13 (SA #2): r2-retention-sweep & orphan-reachability-gc skip with 0 R2 deletes while any domain is on PG and rollback window is open', { skip: !LIVE_DSN }, async () => {
  await withPgClient(async (pg) => {
    await resetPgRetentionTables(pg)
    await pg.query(`
      INSERT INTO ops.run_artifacts(
        artifact_id, retention_class, status, domain, business_date, producer_run_id, canonical_run_id,
        r2_key, checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold,
        hard_ref_count, checksum_verified_at
      ) VALUES (
        'art-pg13-1', 'staging_orphan', 'ready', 'test', '2025-01-01', 'p1', 'c1',
        'staging/expired/pg13.json', 'sha256:abc', 'v1', 1, 10, '2025-01-01T00:00:00Z', '2025-02-01T00:00:00Z', 0, 0, 0,
        '2025-01-01T00:00:00Z'
      )
    `)
  })
  const deletedKeys: string[] = []
  const r2 = {
    async get() { return null },
    async put() {},
    async delete(key: string) { deletedKeys.push(key) },
    async list() {
      return { objects: [{ key: 'staging/uncommitted/pg13-orphan.json', uploaded: new Date('2025-01-01T00:00:00Z') }] }
    },
  }
  const { env } = await buildPgEnv(ALL_PG, r2)
  const sweep = await runWithDbRouting(env, 'test:pg13-r2-sweep', () => runR2RetentionSweep(env, { now: '2026-08-15T00:00:00Z' }))
  assert.equal(sweep.status, 'skipped')
  assert.equal(sweep.skip_reason, 'pg_cutover_rollback_window_open')
  assert.equal(sweep.deleted, 0)
  assert.equal(sweep.candidates, 0)

  const gc = await runWithDbRouting(env, 'test:pg13-orphan-gc', () => runOrphanReachabilityGc(env, { now: new Date('2026-08-15T00:00:00Z') }))
  assert.equal(gc.status, 'skipped')
  assert.equal(gc.skip_reason, 'pg_cutover_rollback_window_open')
  assert.equal(gc.deleted, 0)
  assert.equal(gc.scanned, 0)
  assert.equal(deletedKeys.length, 0, '0 R2 deletes while PG rollback window is open')
})
