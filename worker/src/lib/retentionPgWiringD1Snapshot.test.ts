import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import type { Bindings } from '../types'
import {
  AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
  AUDIT_JSON_CORE_DAILY_RECO_GATE_KEY,
  AUDIT_JSON_REF_V2_GATE_KEY,
  AUDIT_JSON_REF_V2_TARGET_ID,
  buildAuditJsonCandidateQueryPgSql,
  buildAuditJsonCompareAndSwapPgSql,
  buildAuditJsonPendingProbePgSql,
  runAuditJsonArchiveRetention,
} from './auditJsonArchive'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import { sha256Text } from './datasetSnapshots'
import { LearningMirrorRecorder, createLearningMirrorD1 } from './learningMirrorRecorder'
import { PgD1Adapter, resetDbRoutingScopeMissingCounts, runWithDbRouting } from './pgD1Adapter'
import { PG_RETENTION_KEY_COLUMN_BY_TABLE } from './retentionExactRows'
import {
  RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  runRetentionHotWindowDrain,
} from './retentionHotWindowDrain'
import {
  R2_DELETE_PAUSED_PG_ROLLBACK_OPEN_REASON,
  RETENTION_EXECUTION_REQUIRES_GATEWAY,
  RETENTION_ROLLBACK_CLOSED_KV_KEY,
  RetentionOwnerError,
  readRetentionOwnerAtRoundStart,
  verifyRetentionOwnerBeforeTransaction,
} from './retentionOwnerGuard'
import { runOrphanReachabilityGc, runR2RetentionSweep } from './artifactLifecycle'
import { runRetentionArchiveOnly, type RetentionArchiveSource } from './retentionArchiveOnly'
import {
  PG_RETENTION_RESTORE_SCHEMA_BODY_BY_TABLE,
  resolveRetentionRestoreSchemaSql,
} from './retentionRestoreSchemaRegistry'
import {
  buildRetentionSourceReleasePlanPg,
  releaseArchivedRows,
} from './retentionSourceRelease'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

function createRecordingSqliteD1(sqlite: DatabaseSync, log: string[]): D1Database {
  const wrap = (sql: string, params: unknown[] = []): D1PreparedStatement => ({
    bind(...values: unknown[]) {
      return wrap(sql, values)
    },
    async first<T = unknown>() {
      log.push(`FIRST:${sql}`)
      return (sqlite.prepare(sql).get(...(params as any[])) ?? null) as T | null
    },
    async all<T = unknown>() {
      log.push(`ALL:${sql}`)
      return {
        results: sqlite.prepare(sql).all(...(params as any[])) as T[],
        success: true,
        meta: { size_after: 4096 },
      }
    },
    async run<T = unknown>() {
      log.push(`RUN:${sql}`)
      const q = sqlite.prepare(sql)
      if (q.columns().length > 0) {
        const rows = q.all(...(params as any[])) as T[]
        return { results: rows, success: true, meta: { changes: rows.length } }
      }
      const res = q.run(...(params as any[]))
      return { results: [], success: true, meta: { changes: Number(res.changes) } }
    },
    async raw<T = unknown[]>() {
      log.push(`RAW:${sql}`)
      return sqlite.prepare(sql).all(...(params as any[])) as unknown as T[]
    },
  } as unknown as D1PreparedStatement)

  return {
    prepare(sql: string) {
      return wrap(sql)
    },
    async batch<T = unknown>(statements: D1PreparedStatement[]) {
      log.push(`BATCH_BEGIN:${statements.length}`)
      sqlite.exec('BEGIN')
      try {
        const results: D1Result<T>[] = []
        for (const stmt of statements) {
          results.push(await stmt.run<T>())
        }
        sqlite.exec('COMMIT')
        log.push(`BATCH_COMMIT:${statements.length}`)
        return results
      } catch (err) {
        if (sqlite.isTransaction) sqlite.exec('ROLLBACK')
        log.push('BATCH_ROLLBACK')
        throw err
      }
    },
    async exec() {
      throw new Error('exec_not_supported')
    },
    async dump() {
      throw new Error('dump_not_supported')
    },
  } as unknown as D1Database
}

function createMemoryR2() {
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
      },
    },
  }
}

function loadDomainSchema(domain: string): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec('PRAGMA foreign_keys = OFF')
  db.exec(readFileSync(`domain-schemas/${domain}.sql`, 'utf8'))
  return db
}

test('G5 restore schema registry matches worker/domain-schemas/*.sql sqlite_master.sql byte-for-byte for all 48 tables', () => {
  const byDomain = new Map<string, DatabaseSync>()
  const entries = Object.keys(PG_RETENTION_RESTORE_SCHEMA_BODY_BY_TABLE)
  assert.equal(entries.length, 48)
  try {
    for (const fullKey of entries) {
      const [domain, table] = fullKey.split('.')
      let db = byDomain.get(domain)
      if (!db) {
        db = loadDomainSchema(domain)
        byDomain.set(domain, db)
      }
      const row = db
        .prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name=?")
        .get(table) as { sql?: string } | undefined
      assert.ok(row?.sql, `sqlite_master missing ${fullKey}`)
      assert.equal(
        resolveRetentionRestoreSchemaSql(domain, table),
        row.sql,
        `restore schema DDL drift on ${fullKey}`,
      )
    }
    assert.throws(
      () => resolveRetentionRestoreSchemaSql('market', 'nonexistent_table_xyz'),
      /retention_restore_schema_missing:market\.nonexistent_table_xyz/,
    )
  } finally {
    for (const db of byDomain.values()) db.close()
  }
})

test('G5 + PR #936 r3: audit-json PG builders refuse moveRowid/rewrite_move_seq and use length() never char_length()', () => {
  for (const target of [
    'strategy_decision_log',
    'screener_funnel_items',
    'canonical_screener_funnel_items',
    'paper_execution_events',
    AUDIT_JSON_REF_V2_TARGET_ID,
    'pending_buy_items',
    'pending_buy_filter_audit',
    'daily_recommendations',
  ] as const) {
    assert.throws(
      () => buildAuditJsonCompareAndSwapPgSql(target, { moveRowid: true }),
      /audit_json_pg_move_rowid_unsupported_use_in_place_cas/,
    )
    assert.throws(
      () => buildAuditJsonCompareAndSwapPgSql(target, { moveAutoincrementSeqOffset: 10 }),
      /audit_json_pg_rewrite_move_seq_unsupported_use_in_place_cas/,
    )
    const candSql = buildAuditJsonCandidateQueryPgSql(target, false)
    const probeSql = buildAuditJsonPendingProbePgSql(target, false)
    assert.doesNotMatch(candSql, /\bchar_length\s*\(/i, `${target} candidate must not use char_length`)
    assert.doesNotMatch(probeSql, /\bchar_length\s*\(/i, `${target} probe must not use char_length`)
    if (target !== AUDIT_JSON_REF_V2_TARGET_ID) {
      assert.match(candSql, /\blength\(COALESCE\(/i, `${target} candidate must use length() matching PG partial index`)
      assert.match(probeSql, /\blength\(COALESCE\(/i, `${target} probe must use length() matching PG partial index`)
    }
  }
})

test('PR #927 single canonical builder: zero duplicate PG key-column maps across retention modules', () => {
  assert.equal(Object.keys(PG_RETENTION_KEY_COLUMN_BY_TABLE).length, 48)
  for (const file of [
    'src/lib/retentionArchiveOnly.ts',
    'src/lib/retentionHotWindowDrain.ts',
    'src/lib/retentionSourceRelease.ts',
  ]) {
    const src = readFileSync(file, 'utf8')
    assert.doesNotMatch(src, /PG_RETENTION_ARCHIVE_KEY_COLUMN_BY_TABLE/, `${file} must not duplicate key map`)
    assert.doesNotMatch(src, /PG_SOURCE_RELEASE_KEY_COL_BY_TABLE/, `${file} must not duplicate key map`)
    assert.match(src, /from '\.\/retentionExactRows'/, `${file} must reuse retentionExactRows.ts`)
  }
})

test('D1 byte-identical snapshot: hot-window drain & audit-json in D1 mode preserve exact SQL order, receipts, and rowid_moved:true', async () => {
  const opsSql = loadDomainSchema('ops')
  const marketSql = loadDomainSchema('market')
  const learningSql = loadDomainSchema('learning')
  const coreSql = loadDomainSchema('core')
  try {
    opsSql.exec(`
      INSERT INTO data_retention_policies(policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason)
      VALUES ('market_short_hot_v1', 'market', 'market_short_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test');
      INSERT INTO data_retention_dataset_gates(policy_id, dataset_id, hot_retention_days, hot_window_unit, action, status, approved_reason)
      VALUES ('market_short_hot_v1', 'theme_signals', 90, 'sessions', 'archive_delete', 'active', 'test');
    `)
    for (let i = 0; i < 95; i += 1) {
      const d = new Date(Date.UTC(2026, 0, 1 + i)).toISOString().slice(0, 10)
      marketSql.prepare("INSERT INTO market_trading_sessions(session_date, source, sample_size) VALUES (?, 'twse', 1000)").run(d)
    }
    marketSql.prepare(`
      INSERT INTO theme_signals(id, date, concept, source, score, generated_at)
      VALUES (1, '2025-12-01', 'AI', 'news', 0.9, '2025-12-01T10:00:00Z')
    `).run()
    learningSql.prepare(`
      INSERT INTO strategy_decision_log(decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket, matched, match_score, reason_code, context_json, evidence_json, context_id, evidence_artifact_id, evaluable, evaluability_status, evaluation_contract_version)
      VALUES ('d-1', '2026-01-01', '2330', 'S1', 'v1', 'active', 'trend', 1, 0.8, 'ok', ?, ?, 'ctx-1', 'ev-1', 1, 'EVALUABLE', 'v2')
    `).run(JSON.stringify({ candidate: { p: 1 }, pad: 'x'.repeat(1500) }), JSON.stringify({ full: 'y'.repeat(1500) }))
    coreSql.prepare(`
      INSERT INTO daily_recommendations(id, date, stock_id, symbol, name, rank, score, signal, confidence, reason, watch_points, alpha_context, alpha_allocation, ml_vote_summary, score_components)
      VALUES (1, '2025-01-01', 2330, '2330', '台積電', 1, 90.5, 'BUY', 0.9, ?, ?, ?, ?, ?, ?)
    `).run('r'.repeat(1200), 'w'.repeat(1200), JSON.stringify({ a: 'x'.repeat(1200) }), JSON.stringify({ b: 'y'.repeat(1200) }), '{}', '{}')

    const marketLog: string[] = []
    const learningLog: string[] = []
    const coreLog: string[] = []
    const opsLog: string[] = []
    const kv = createMemoryKV()
    for (const dom of DATA_DOMAINS) {
      await kv.put(`db:routing:v1:${dom}`, JSON.stringify({ mode: 'd1_only', updated_at: '2026-12-27T00:00:00Z' }))
    }
    await kv.put(AUDIT_JSON_REF_V2_GATE_KEY, JSON.stringify({ mode: 'manual' }))
    await kv.put(AUDIT_JSON_CORE_DAILY_RECO_GATE_KEY, JSON.stringify({ mode: 'manual' }))
    const r2 = createMemoryR2()
    const env = {
      KV: kv,
      ARTIFACTS: r2.binding,
      MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
      MULTI_D1_STRICT: 'true',
      OPS_DB: createRecordingSqliteD1(opsSql, opsLog),
      MARKET_DB: createRecordingSqliteD1(marketSql, marketLog),
      LEARNING_DB: createRecordingSqliteD1(learningSql, learningLog),
      CORE_DB: createRecordingSqliteD1(coreSql, coreLog),
      EXECUTION_DB: createRecordingSqliteD1(opsSql, []),
      PAPER_DB: createRecordingSqliteD1(opsSql, []),
      RESEARCH_DB: createRecordingSqliteD1(opsSql, []),
    } as unknown as Bindings

    await runWithDbRouting(env, 'test:d1-snapshot', async () => {
      const drain = await runRetentionHotWindowDrain(env, {
        businessDate: '2026-04-06',
        policyIds: ['market_short_hot_v1'],
        datasetIds: ['theme_signals'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      })
      assert.equal(drain.status, 'success')
      assert.equal(drain.deleted_rows, 1)
      assert.equal(drain.policies[0].datasets[0].source_engine, 'd1')
      assert.equal(drain.policies[0].datasets[0].routing_revision, 'd1_only:2026-12-27T00:00:00Z')

      // Verify exact verbatim D1 SQL sequence & order for hot-window drain (SA #3: NO whitespace collapsing!)
      assert.ok(marketLog.includes('ALL:SELECT name FROM pragma_table_info(?)'), 'D1 drain keeps verbatim pragma_table_info')
      assert.ok(marketLog.includes("FIRST:SELECT sql FROM sqlite_master WHERE type='table' AND name=?"), 'D1 drain keeps verbatim sqlite_master')
      const batchBegin = marketLog.indexOf('BATCH_BEGIN:3')
      const batchCommit = marketLog.indexOf('BATCH_COMMIT:3')
      assert.ok(batchBegin >= 0 && batchCommit === batchBegin + 4, 'D1 release keeps 3-stmt atomic batch (DELETE + receipt + floor)')
      assert.ok(marketLog[batchBegin + 1].startsWith('RUN:WITH expected AS MATERIALIZED ('), 'D1 release stmt 1 verbatim prefix')
      assert.equal(
        marketLog[batchBegin + 2],
        `RUN:INSERT INTO market_retention_releases_v1(artifact_id,checksum,dataset_id,row_count)\n      VALUES(?,?,?,CASE WHEN changes()=? THEN ? ELSE -1 END)`,
        'D1 release stmt 2 verbatim SQL',
      )
      assert.equal(
        marketLog[batchBegin + 3],
        `RUN:INSERT INTO market_retention_releases_v1(artifact_id,checksum,dataset_id,row_count)\n    SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM market_retention_releases_v1\n      WHERE dataset_id=? AND artifact_id>=?)`,
        'D1 release stmt 3 verbatim SQL',
      )

      // Source release receipt row in D1 is byte-identical (exact 5 columns, unchanged)
      const receipt = marketSql.prepare("SELECT * FROM market_retention_releases_v1 WHERE dataset_id='theme_signals'").get() as Record<string, unknown>
      assert.deepEqual(Object.keys(receipt).sort(), ['artifact_id', 'checksum', 'dataset_id', 'released_at', 'row_count'])
      assert.equal(receipt.row_count, 1)
      assert.equal(receipt.dataset_id, 'theme_signals')

      // Run item evidence in D1 only adds §5 fields `source_engine` & `routing_revision` (SA #3).
      const runItemRow = opsSql.prepare("SELECT evidence_json FROM data_retention_run_items WHERE dataset_id='hot-drain:theme_signals'").get() as { evidence_json: string }
      const runItemEvidence = JSON.parse(runItemRow.evidence_json) as Record<string, unknown>
      assert.equal(runItemEvidence.source_engine, 'd1')
      assert.equal(runItemEvidence.routing_revision, 'd1_only:2026-12-27T00:00:00Z')

      // Audit JSON ref_v2 in D1 keeps rowid_moved:true and rowid move SQL
      const refV2Res = await runAuditJsonArchiveRetention(env, {
        businessDate: '2026-04-06',
        runId: 'd1-snap-refv2',
        targets: [AUDIT_JSON_REF_V2_TARGET_ID],
        dryRun: false,
        confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
      })
      assert.equal(refV2Res.tables[0].status, 'archived')
      assert.equal(refV2Res.tables[0].source_engine, 'd1')
      assert.equal(refV2Res.tables[0].routing_revision, 'd1_only:2026-12-27T00:00:00Z')
      const refV2Payload = JSON.parse(r2.objects.get(refV2Res.tables[0].r2_key!)!)
      assert.equal(refV2Payload.rowid_moved, true, 'D1 ref_v2 keeps rowid_moved:true')
      assert.ok(learningLog.some((s) => s.includes('rowid=(SELECT MAX(rowid) FROM strategy_decision_log)')), 'D1 ref_v2 keeps rowid move SQL')

      // Audit JSON core rewrite_move_seq in D1 keeps sqlite_sequence SQL
      const coreRes = await runAuditJsonArchiveRetention(env, {
        businessDate: '2026-04-06',
        runId: 'd1-snap-core',
        targets: ['daily_recommendations'],
        dryRun: false,
        confirmPhrase: AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE,
      })
      assert.equal(coreRes.tables[0].status, 'archived')
      assert.ok(coreLog.some((s) => s.includes('UPDATE sqlite_sequence')), 'D1 rewrite_move_seq keeps UPDATE sqlite_sequence')
      assert.ok(coreLog.some((s) => s.includes('SELECT seq FROM sqlite_sequence WHERE name=?')), 'D1 rewrite_move_seq keeps SELECT sqlite_sequence')
    })
  } finally {
    opsSql.close()
    marketSql.close()
    learningSql.close()
    coreSql.close()
  }
})

test('G6 mutation REDs: D1 delete while PG routed -> retention_d1_owner_retired; PG delete while D1 routed -> retention_pg_owner_not_active; mid-round flip -> retention_owner_changed', async () => {
  const marketSql = loadDomainSchema('market')
  try {
    marketSql.prepare(`
      INSERT INTO theme_signals(id, date, concept, source, score, generated_at)
      VALUES (1, '2025-12-01', 'AI', 'news', 0.9, '2025-12-01T10:00:00Z')
    `).run()
    const rows = marketSql.prepare("SELECT rowid AS __cursor_key, date AS __archive_date, * FROM theme_signals").all() as Record<string, unknown>[]
    const source: RetentionArchiveSource = {
      datasetId: 'theme_signals',
      sourceDomain: 'market',
      fromSql: 'theme_signals',
      selectSql: 'theme_signals.*',
      dateExpression: 'theme_signals.date',
      keyExpression: 'theme_signals.rowid',
      eligibilitySql: '1=1',
      deleteTable: 'theme_signals',
      deleteKeyColumn: 'rowid',
    }
    const d1Handle = createRecordingSqliteD1(marketSql, [])
    const kv = createMemoryKV()
    for (const dom of DATA_DOMAINS) {
      await kv.put(`db:routing:v1:${dom}`, JSON.stringify({ mode: dom === 'market' ? 'pg_only' : 'd1_only', updated_at: '2026-12-27T01:00:00Z' }))
    }
    const env = {
      KV: kv,
      MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
      MULTI_D1_STRICT: 'true',
      MARKET_DB: d1Handle,
      HYPERDRIVE: { connectionString: ['postgres://u', 'p@127.0.0.1:55551/sv_test_798prb'].join(':') },
    } as unknown as Bindings
    const artifact = { artifact_id: 'art-g6-1', checksum: `sha256:${'b'.repeat(64)}` }

    // RED 1: D1 handle passed to releaseArchivedRows while market is routed to PG -> retention_d1_owner_retired!
    await runWithDbRouting(env, 'test:g6-d1-retired', async () => {
      await assert.rejects(
        releaseArchivedRows(d1Handle, source, '2026-01-01', rows, artifact),
        (err: unknown) => err instanceof RetentionOwnerError && err.code === 'retention_d1_owner_retired',
      )
      assert.equal(Number((marketSql.prepare('SELECT COUNT(*) n FROM theme_signals').get() as any).n), 1, '0 rows deleted on D1')
    })

    // RED 2: PG handle passed while market is routed to D1 -> retention_pg_owner_not_active!
    let capturedPgAdapter: D1Database | null = null
    await runWithDbRouting(env, 'test:g6-capture-pg', async () => {
      capturedPgAdapter = databaseForDataDomain(env, 'market')
      assert.ok(capturedPgAdapter instanceof PgD1Adapter)
    })
    await kv.put('db:routing:v1:market', JSON.stringify({ mode: 'd1_only', updated_at: '2026-12-27T02:00:00Z' }))
    resetDbRoutingScopeMissingCounts() // drop the 30s per-isolate routing cache (#988) so the new scope sees the flip
    await runWithDbRouting(env, 'test:g6-pg-inactive', async () => {
      await assert.rejects(
        releaseArchivedRows(capturedPgAdapter!, source, '2026-01-01', rows, artifact),
        (err: unknown) => err instanceof RetentionOwnerError && err.code === 'retention_pg_owner_not_active',
      )
    })

    // RED 3: Mid-round KV routing flip between round start and transaction entry -> retention_owner_changed!
    const roundOwner = await readRetentionOwnerAtRoundStart(env, 'market', d1Handle)
    assert.equal(roundOwner.engine, 'd1')
    await kv.put('db:routing:v1:market', JSON.stringify({ mode: 'pg_only', updated_at: '2026-12-27T03:00:00Z' }))
    await assert.rejects(
      verifyRetentionOwnerBeforeTransaction(d1Handle, { env, roundOwner }),
      (err: unknown) => err instanceof RetentionOwnerError && err.code === 'retention_owner_changed',
    )
    await assert.rejects(
      releaseArchivedRows(d1Handle, source, '2026-01-01', rows, artifact, undefined, { env, roundOwner }),
      (err: unknown) => err instanceof RetentionOwnerError && err.code === 'retention_owner_changed',
    )
    assert.equal(Number((marketSql.prepare('SELECT COUNT(*) n FROM theme_signals').get() as any).n), 1, '0 rows deleted on mid-round flip')
  } finally {
    marketSql.close()
  }
})

test('G1/G2 fail-closed: s12_replay_trade_outcomes throws in PG mode and markRowImageStatement is NOT invoked in PG mode', async () => {
  const s12Source: RetentionArchiveSource = {
    datasetId: 's12_replay_trade_outcomes',
    sourceDomain: 'learning',
    fromSql: 's12_replay_trade_outcomes',
    selectSql: 's12_replay_trade_outcomes.*',
    dateExpression: 's12_replay_trade_outcomes.trade_date',
    keyExpression: 's12_replay_trade_outcomes.rowid',
    eligibilitySql: '1=1',
    deleteTable: 's12_replay_trade_outcomes',
    deleteKeyColumn: 'rowid',
  }
  assert.throws(
    () => buildRetentionSourceReleasePlanPg(s12Source, [{ __cursor_key: 1, __archive_date: '2025-01-01', id: 1 }]),
    /retention_source_release_pg_projection_missing:s12_replay_trade_outcomes/,
  )

  // Verify markRowImageStatement is suppressed when learning is routed to PG (0 unmirrored_context hits).
  const learningSql = loadDomainSchema('learning')
  try {
    const rawD1 = createRecordingSqliteD1(learningSql, [])
    let unmirroredCount = 0
    const sinkCalls: unknown[] = []
    const recorder = new LearningMirrorRecorder({
      source: 'worker',
      contextTables: ['predictions', 'prediction_cold_stats_v1'],
      sink: {
        async sendFlush(payload) {
          sinkCalls.push(payload)
          return { ok: true, status: 'applied' }
        },
        async onUnmirroredContext() {
          unmirroredCount += 1
        },
      },
    })
    const mirroredD1 = createLearningMirrorD1(rawD1, recorder)
    // Mock PG client that succeeds on all retention release steps
    const executedPgSql: string[] = []
    const kv = createMemoryKV()
    for (const dom of DATA_DOMAINS) {
      await kv.put(`db:routing:v1:${dom}`, JSON.stringify({ mode: dom === 'learning' ? 'pg_only' : 'd1_only', updated_at: '2026-12-27T04:00:00Z' }))
    }
    const env = {
      KV: kv,
      MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
      MULTI_D1_STRICT: 'true',
      LEARNING_DB: mirroredD1,
      HYPERDRIVE: { connectionString: ['postgres://u', 'p@127.0.0.1:55551/sv_test_798prb'].join(':') },
    } as unknown as Bindings

    await runWithDbRouting(env, 'test:pg-no-mirror', async () => {
      const pgLearningDb = databaseForDataDomain(env, 'learning')
      assert.ok(pgLearningDb instanceof PgD1Adapter)
      const predSource: RetentionArchiveSource = {
        datasetId: 'predictions',
        sourceDomain: 'learning',
        fromSql: 'predictions',
        selectSql: 'predictions.*',
        dateExpression: 'predictions.prediction_date',
        keyExpression: 'predictions.rowid',
        eligibilitySql: '1=1',
        deleteTable: 'predictions',
        deleteKeyColumn: 'rowid',
      }
      const deleted = await releaseArchivedRows(
        pgLearningDb,
        predSource,
        '2026-01-01',
        [{ __cursor_key: 1, __archive_date: '2025-01-01', id: 1, stock_id: 2330, model_name: 'm1', prediction_date: '2025-01-01' }],
        { artifact_id: 'art-pred-1', checksum: `sha256:${'c'.repeat(64)}` },
      )
      assert.equal(deleted, 1)
    }, {
      clientFactory: () => ({
        async connect() {},
        async end() {},
        async query(cfg: string | { text: string; name?: string }) {
          const text = typeof cfg === 'string' ? cfg : cfg.text
          if (typeof cfg !== 'string') {
            assert.equal(cfg.name, undefined, 'PR #936 S1: PG queries MUST be unnamed')
          }
          executedPgSql.push(text)
          if (text.includes('AS expected_count')) return { rows: [{ expected_count: 1, matched_count: 1 }], rowCount: 1 }
          if (text.includes('INSERT INTO learning.learning_retention_releases_v1')) {
            return { rows: [{ artifact_id: 'art-pred-1', checksum: `sha256:${'c'.repeat(64)}`, dataset_id: 'predictions', row_count: 1, released_at: '2026-12-27 00:00:00' }], rowCount: 1 }
          }
          return { rows: [], rowCount: 0 }
        },
      }),
    })

    // Confirm PREDICTION_COLD_STATS_UPSERT_PG_SQL ran on PG and mirror recorder captured ZERO entries!
    assert.ok(executedPgSql.some((s) => s.includes('INSERT INTO learning.prediction_cold_stats_v1')), 'PG cold stats ran')
    await recorder.flush()
    assert.equal(sinkCalls.length, 0, '0 mirror apply requests when learning=pg')
    assert.equal(unmirroredCount, 0, '0 unmirrored outbox writes when learning=pg')
  } finally {
    learningSql.close()
  }
})

test('SA #1 (Card #798): execution domain routed to PG skips all 3 broker_execution_* tables with reason and whole round succeeds (0 PG queries on execution)', async () => {
  const opsSql = loadDomainSchema('ops')
  const marketSql = loadDomainSchema('market')
  try {
    opsSql.exec(`
      INSERT INTO data_retention_policies(policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store, action, hard_reference_protected, version, status, approved_reason)
      VALUES ('execution_ledger_v1', 'execution', 'broker_execution_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test'),
             ('market_short_hot_v1', 'market', 'market_short_*', 90, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'test');
      INSERT INTO data_retention_dataset_gates(policy_id, dataset_id, hot_retention_days, hot_window_unit, action, status, approved_reason)
      VALUES ('market_short_hot_v1', 'theme_signals', 90, 'sessions', 'archive_delete', 'active', 'test');
    `)
    const kv = createMemoryKV()
    for (const dom of DATA_DOMAINS) {
      await kv.put(`db:routing:v1:${dom}`, JSON.stringify({ mode: dom === 'execution' ? 'pg_only' : 'd1_only', updated_at: '2026-12-27T14:00:00Z' }))
    }
    const r2 = createMemoryR2()
    let pgConnectCount = 0
    const env = {
      KV: kv,
      ARTIFACTS: r2.binding,
      MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
      MULTI_D1_STRICT: 'true',
      OPS_DB: createRecordingSqliteD1(opsSql, []),
      MARKET_DB: createRecordingSqliteD1(marketSql, []),
      LEARNING_DB: createRecordingSqliteD1(opsSql, []),
      CORE_DB: createRecordingSqliteD1(opsSql, []),
      EXECUTION_DB: createRecordingSqliteD1(opsSql, []),
      PAPER_DB: createRecordingSqliteD1(opsSql, []),
      RESEARCH_DB: createRecordingSqliteD1(opsSql, []),
      HYPERDRIVE: { connectionString: ['postgres://u', 'p@127.0.0.1:55565/sv_test_984r2'].join(':') },
    } as unknown as Bindings

    await runWithDbRouting(env, 'test:sa1-execution-skip', async () => {
      const archive = await runRetentionArchiveOnly(env, {
        businessDate: '2026-08-15',
        policyIds: ['execution_ledger_v1', 'market_short_hot_v1'],
      })
      assert.equal(archive.status, 'success', 'whole archive-only round MUST succeed when execution is skipped')
      assert.equal(archive.policies.find((p) => p.policy_id === 'execution_ledger_v1')?.status, 'success')

      const drain = await runRetentionHotWindowDrain(env, {
        businessDate: '2026-08-15',
        policyIds: ['execution_ledger_v1', 'market_short_hot_v1'],
        confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
      })
      assert.equal(drain.status, 'success', 'whole drain round MUST succeed when execution is skipped')
      const execPolicy = drain.policies.find((p) => p.policy_id === 'execution_ledger_v1')!
      assert.equal(execPolicy.status, 'success')
      assert.deepEqual(execPolicy.datasets.map((d) => [d.dataset_id, d.status, d.error]), [
        ['broker_execution_events', 'skipped', RETENTION_EXECUTION_REQUIRES_GATEWAY],
        ['broker_execution_legs', 'skipped', RETENTION_EXECUTION_REQUIRES_GATEWAY],
        ['broker_execution_intents', 'skipped', RETENTION_EXECUTION_REQUIRES_GATEWAY],
      ])
    }, {
      clientFactory: () => {
        pgConnectCount += 1
        throw new Error('PG execution table MUST NOT be queried by Worker')
      },
    })

    assert.equal(pgConnectCount, 0, 'Worker MUST NEVER open PG client for execution broker tables')
    const archivedItems = opsSql.prepare(
      "SELECT dataset_id, status, evidence_json FROM data_retention_run_items WHERE dataset_id LIKE 'broker_execution_%' ORDER BY dataset_id",
    ).all() as Array<{ dataset_id: string; status: string; evidence_json: string }>
    assert.equal(archivedItems.length, 3)
    for (const item of archivedItems) {
      assert.equal(item.status, 'skipped')
      assert.equal(JSON.parse(item.evidence_json).reason, RETENTION_EXECUTION_REQUIRES_GATEWAY)
    }
    const drainItems = opsSql.prepare(
      "SELECT dataset_id, status, evidence_json FROM data_retention_run_items WHERE dataset_id LIKE 'hot-drain:broker_execution_%' ORDER BY dataset_id",
    ).all() as Array<{ dataset_id: string; status: string; evidence_json: string }>
    assert.equal(drainItems.length, 3)
    for (const item of drainItems) {
      assert.equal(item.status, 'skipped')
      assert.equal(JSON.parse(item.evidence_json).reason, RETENTION_EXECUTION_REQUIRES_GATEWAY)
    }
  } finally {
    opsSql.close()
    marketSql.close()
  }
})

test('SA #2 (Card #798): two-layer pause for r2-retention-sweep & orphan-reachability-gc (code guard + PAUSED scheduler manifest)', async () => {
  // Layer 2: scheduler manifest marks both jobs PAUSED so scheduler sync cannot re-enable them.
  const manifest = JSON.parse(readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')) as {
    jobs: Array<{ id: string; desiredState?: string }>
  }
  for (const jobId of ['r2-retention-sweep', 'orphan-reachability-gc']) {
    const job = manifest.jobs.find((j) => j.id === jobId)
    assert.ok(job, `${jobId} must exist in infra/gcp-scheduler-jobs.json`)
    assert.equal(job.desiredState, 'PAUSED', `${jobId} MUST be PAUSED in scheduler manifest`)
  }

  // Layer 1: code guard skips with 0 R2 deletes whenever ANY domain is routed to PG and rollback-end is not declared.
  const opsSql = loadDomainSchema('ops')
  try {
    opsSql.exec(`
      INSERT INTO run_artifacts(
        artifact_id, retention_class, status, domain, business_date, producer_run_id, canonical_run_id,
        r2_key, checksum, schema_version, row_count, byte_size, created_at, retain_until, pinned, legal_hold,
        hard_ref_count, checksum_verified_at
      ) VALUES (
        'art-exp-1', 'staging_orphan', 'ready', 'test', '2025-01-01', 'p1', 'c1',
        'staging/expired/1.json', 'sha256:abc', 'v1', 1, 10, '2025-01-01T00:00:00Z', '2025-02-01T00:00:00Z', 0, 0, 0,
        '2025-01-01T00:00:00Z'
      )
    `)
    const deletedKeys: string[] = []
    const r2 = {
      async delete(key: string) { deletedKeys.push(key) },
      async list() {
        return {
          objects: [{ key: 'staging/uncommitted/old.json', uploaded: new Date('2025-01-01T00:00:00Z') }],
        }
      },
    }
    const kv = createMemoryKV()
    for (const dom of DATA_DOMAINS) {
      await kv.put(`db:routing:v1:${dom}`, JSON.stringify({ mode: dom === 'market' ? 'pg_only' : 'd1_only', updated_at: '2026-12-27T14:00:00Z' }))
    }
    const opsDb = createRecordingSqliteD1(opsSql, [])
    const env = {
      KV: kv,
      DB: opsDb,
      OPS_DB: opsDb,
      ARTIFACTS: r2,
      MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
      MULTI_D1_STRICT: 'true',
    } as unknown as Bindings

    // 1. Any domain on PG + rollback_closed unset -> BOTH immediately return skipped with 0 R2 deletes!
    const sweepPaused = await runR2RetentionSweep(env, { now: '2026-08-15T00:00:00Z' })
    assert.equal(sweepPaused.status, 'skipped')
    assert.equal(sweepPaused.skip_reason, R2_DELETE_PAUSED_PG_ROLLBACK_OPEN_REASON)
    assert.deepEqual(sweepPaused.pg_domains, ['market'])
    assert.equal(sweepPaused.deleted, 0)
    assert.equal(sweepPaused.candidates, 0)

    const gcPaused = await runOrphanReachabilityGc(env, { now: new Date('2026-08-15T00:00:00Z') })
    assert.equal(gcPaused.status, 'skipped')
    assert.equal(gcPaused.skip_reason, R2_DELETE_PAUSED_PG_ROLLBACK_OPEN_REASON)
    assert.deepEqual(gcPaused.pg_domains, ['market'])
    assert.equal(gcPaused.deleted, 0)
    assert.equal(gcPaused.scanned, 0)
    assert.equal(deletedKeys.length, 0, '0 R2 deletes while rollback window is open')

    // 2. Explicit {"closed": false} -> still paused, 0 R2 deletes!
    await kv.put(RETENTION_ROLLBACK_CLOSED_KV_KEY, JSON.stringify({ closed: false }))
    assert.equal((await runR2RetentionSweep(env, { now: '2026-08-15T00:00:00Z' })).status, 'skipped')
    assert.equal((await runOrphanReachabilityGc(env, { now: new Date('2026-08-15T00:00:00Z') })).status, 'skipped')
    assert.equal(deletedKeys.length, 0)

    // 3. Explicit rollback-closed declaration -> BOTH proceed and delete eligible objects!
    await kv.put(RETENTION_ROLLBACK_CLOSED_KV_KEY, JSON.stringify({ closed: true, declared_at: '2027-02-28T00:00:00Z' }))
    const sweepAllowed = await runR2RetentionSweep(env, { now: '2026-08-15T00:00:00Z' })
    assert.equal(sweepAllowed.status, undefined)
    assert.equal(sweepAllowed.deleted, 1)

    const gcAllowed = await runOrphanReachabilityGc(env, { now: new Date('2026-08-15T00:00:00Z') })
    assert.equal(gcAllowed.status, undefined)
    assert.equal(gcAllowed.deleted, 1)
    assert.deepEqual(deletedKeys.sort(), ['staging/expired/1.json', 'staging/uncommitted/old.json'])
  } finally {
    opsSql.close()
  }
})
