import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { buildLayer1WithAtomicSource } from './atomicStrategyShadow'
import { sha256Text } from './datasetSnapshots'
import {
  buildSelectionEvidenceV4,
  persistSelectionEvidenceV4,
  strategyRegistryFingerprintPayload,
  type StrategyLabelMatrixRowV4,
} from './selectionReferenceEvidence'
import {
  NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
  STRATEGY_0193_ID,
} from './strategyNeutralRelabel'
import {
  LEGACY_STRATEGY_PRODUCTION_FIREWALL_POLICY_ID,
  sha256StrategyProductionPolicyPayload,
} from './strategyProductionPolicyStore'
import {
  DEFAULT_STRATEGY_SPECS,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  type StrategySpec,
} from './strategySpec'
import {
  assertReadOnlySql,
  createReadOnlyAuditStats,
  createReadOnlyD1Database,
  createReadOnlyKVNamespace,
  createReadOnlyQueue,
  createReadOnlyR2Bucket,
  DISCOVER_NEUTRAL_SIGNAL_DATES_SQL,
  discoverNeutralSignalDatesSince,
  formatDryRunMarkdown,
  LEARNING_FREEZE_WINDOW_ABORT_REASON,
  parseCliArgs,
  parseWranglerReadOnlyConfig,
  runLocalNeutralRelabelDryRun,
} from '../../scripts/dryrun-strategy-neutral-relabel'

const readText = (relPath: string) => readFileSync(new URL(relPath, import.meta.url), 'utf8')
const LEARNING_SCHEMA = readText('../../domain-schemas/learning.sql')
const OPS_SCHEMA = readText('../../domain-schemas/ops.sql')
const CORE_SCHEMA = readText('../../domain-schemas/core.sql')

function createSqliteD1(db: DatabaseSync): D1Database {
  return {
    prepare(sql: string) {
      let params: unknown[] = []
      const values = () => params.map((value) => (value === undefined ? null : value)) as never[]
      const statement = {
        bind(...bound: unknown[]) {
          params = bound
          return statement
        },
        async all() {
          return { success: true, results: db.prepare(sql).all(...values()), meta: {} }
        },
        async first() {
          return db.prepare(sql).get(...values()) ?? null
        },
        async run() {
          const info = db.prepare(sql).run(...values())
          return { success: true, meta: { changes: Number(info.changes) } }
        },
        async raw() {
          return db.prepare(sql).all(...values())
        },
      }
      return statement
    },
    async batch(statements: Array<{ run(): Promise<unknown> }>) {
      const out = []
      for (const s of statements) out.push(await s.run())
      return out
    },
    async exec(sql: string) {
      db.exec(sql)
      return { count: 1, duration: 0 }
    },
  } as unknown as D1Database
}

function buildCliSpecs(s0193SupportedRegimes: string[] = ['bull', 'sideways', 'volatile', 'bear']): StrategySpec[] {
  const base = DEFAULT_STRATEGY_SPECS[0]
  return [
    {
      ...base,
      id: STRATEGY_0193_ID,
      name: 'Strategy 0193 CLI Test',
      status: 'active',
      ownerType: 'strategy',
      variantId: 'nsga3_novelty_0193',
      promotionStatus: 'production',
      supportedRegimes: s0193SupportedRegimes as StrategySpec['supportedRegimes'],
      thresholds: {
        minPrice: 10,
        minVolumeExpansion20: 0.5,
        featureRefs: {
          weightedScore: {
            min: 0.58,
            terms: [
              { featureRef: 'us_sentiment_score', signal: 'factorSignals.us_sentiment_score', weight: 0.479025 },
              { featureRef: 'margin_balance', signal: 'factorSignals.margin_balance', weight: 0.520975 },
            ],
          },
        },
      },
    },
    {
      ...base,
      id: 'strat_trend_alpha',
      name: 'Trend Alpha CLI Test',
      status: 'active',
      ownerType: 'strategy',
      variantId: 'trend_alpha',
      promotionStatus: 'production',
      supportedRegimes: ['bull', 'sideways', 'volatile', 'bear'],
      thresholds: {
        minPrice: 10,
        minVolumeExpansion20: 0.8,
        minReturn20d: 0.05,
      },
    },
  ]
}

async function seedCliDryRunFixture(options: {
  signalDate: string
  includeAtomicSource: boolean
  regime?: 'bull' | 'sideways'
  s0193SupportedRegimes?: string[]
}) {
  const { signalDate, includeAtomicSource } = options
  const regime = options.regime ?? 'bull'
  const producerRunId = `screener-${signalDate}-cli`
  const artifactId = `artifact:screener_funnel:${signalDate}:cli`
  const indexKey = `evidence/class=canonical_model_evidence/domain=screener_funnel/business_date=${signalDate}/index.json`

  const learningSql = new DatabaseSync(':memory:')
  const opsSql = new DatabaseSync(':memory:')
  const coreSql = new DatabaseSync(':memory:')
  learningSql.exec(LEARNING_SCHEMA)
  opsSql.exec(OPS_SCHEMA)
  coreSql.exec(CORE_SCHEMA)

  // Seed with writable D1 handles first, then create FRESH read-only handles (cold WeakSets!)
  const seedLearningDb = createSqliteD1(learningSql)
  const seedCoreDb = createSqliteD1(coreSql)
  const specs = buildCliSpecs(options.s0193SupportedRegimes)
  const registryChecksum = await sha256Text(JSON.stringify(strategyRegistryFingerprintPayload(specs)))

  const universe = [
    {
      symbol: '2330',
      name: 'TSMC',
      sector: 'Semiconductors',
      industry: 'Semiconductors',
      market_segment: 'listed_otc',
      score: 82,
      current_price: 1000,
      score_components: JSON.stringify({ version: 'score_v2', chip: 25 }),
      raw_signals: {
        currentPrice: 1000,
        volumeExpansion20: 1.5,
        return20d: 0.12,
        marginBalance: 50000,
        factorSignals: { us_sentiment_score: 0.5, margin_balance: 50000, finlabCsMarginBalanceRank: 0.72 },
      },
    },
    {
      symbol: '2317',
      name: 'HonHai',
      sector: 'Electronics',
      industry: 'Electronics',
      market_segment: 'listed_otc',
      score: 76,
      current_price: 200,
      score_components: JSON.stringify({ version: 'score_v2', chip: 20 }),
      raw_signals: {
        currentPrice: 200,
        volumeExpansion20: 1.2,
        return20d: 0.02,
        marginBalance: 45000,
        factorSignals: { us_sentiment_score: 0.5, margin_balance: 45000, finlabCsMarginBalanceRank: 0.70 },
      },
    },
    {
      symbol: '2454',
      name: 'MediaTek',
      sector: 'Semiconductors',
      industry: 'Semiconductors',
      market_segment: 'listed_otc',
      score: 70,
      current_price: 1200,
      score_components: JSON.stringify({ version: 'score_v2', chip: 18 }),
      raw_signals: {
        currentPrice: 1200,
        volumeExpansion20: 1.1,
        return20d: 0.08,
        marginBalance: 1000,
        factorSignals: { us_sentiment_score: 0.5, margin_balance: 1000, finlabCsMarginBalanceRank: 0.15 },
      },
    },
    {
      symbol: '2303',
      name: 'UMC',
      sector: 'Semiconductors',
      industry: 'Semiconductors',
      market_segment: 'listed_otc',
      score: 65,
      current_price: 55,
      score_components: JSON.stringify({ version: 'score_v2', chip: 15 }),
      raw_signals: {
        currentPrice: 55,
        volumeExpansion20: 1.0,
        return20d: 0.01,
        marginBalance: 42000,
        factorSignals: { us_sentiment_score: 0.5, margin_balance: 42000, finlabCsMarginBalanceRank: 0.68 },
      },
    },
    {
      symbol: '2882',
      name: 'Cathay',
      sector: 'Financials',
      industry: 'Financials',
      market_segment: 'listed_otc',
      score: 60,
      current_price: 62,
      score_components: JSON.stringify({ version: 'score_v2', chip: 12 }),
      raw_signals: {
        currentPrice: 62,
        volumeExpansion20: 0.9,
        return20d: 0.02,
        marginBalance: 2000,
        factorSignals: { us_sentiment_score: 0.5, margin_balance: 2000, finlabCsMarginBalanceRank: 0.25 },
      },
    },
  ]

  universe.forEach((u, idx) => {
    coreSql.prepare(
      `INSERT INTO stocks (id, symbol, name, market, sector, in_current_watchlist) VALUES (?, ?, ?, 'TWSE', ?, 1)`,
    ).run(idx + 1, u.symbol, u.name, u.sector)
  })

  for (const spec of specs) {
    learningSql.prepare(`
      INSERT INTO strategy_spec_registry (
        strategy_id, version, name, status, owner, alpha_bucket, family_id, variant_id,
        owner_type, promotion_status, supported_regimes_json, thesis,
        thresholds_json, candidate_policy_json, risk_notes_json, source_refs_json, updated_at
      ) VALUES (?, ?, ?, ?, 'strategy', ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', '[]', '2026-10-01T00:00:00Z')
    `).run(
      spec.id, spec.version, spec.name, spec.status, spec.alphaBucket,
      spec.familyId ?? 'TREND_RECLAIM_CONTINUATION', spec.variantId ?? spec.id,
      spec.ownerType ?? 'strategy', spec.promotionStatus ?? 'production',
      JSON.stringify(spec.supportedRegimes ?? ['bull']), spec.thesis ?? 'test',
      JSON.stringify(spec.thresholds ?? {}), JSON.stringify(spec.candidatePolicy ?? {}),
    )
  }

  const strategyWeights = { [STRATEGY_0193_ID]: 1, strat_trend_alpha: 1 }
  const policyEvidence = {
    production_effect: true,
    safety_reducing_only: true,
    raw_labels_preserved: true,
    experimental_threshold_deltas_applied: false,
    complete_non_retired_weight_map: true,
  }
  const policyState = {
    policy_id: LEGACY_STRATEGY_PRODUCTION_FIREWALL_POLICY_ID,
    version: 1,
    knowledge_cutoff_date: '2026-11-10',
    status: 'active' as const,
    strategy_weights: strategyWeights,
    quarantined_strategy_ids: [],
    candidate_ready_strategy_ids: [],
    base_weight_source: 'adaptive_policy',
    base_weight_run_id: null,
    evidence: policyEvidence,
  }
  const canonicalPolicyPayload = JSON.stringify(policyState)
  const policyChecksum = await sha256StrategyProductionPolicyPayload(canonicalPolicyPayload)
  learningSql.prepare(`
    INSERT INTO strategy_production_policy_history_v1 (
      policy_id, knowledge_cutoff_date, version, status,
      strategy_weights_json, quarantined_strategy_ids_json, candidate_ready_strategy_ids_json,
      base_weight_source, base_weight_run_id, evidence_json, canonical_payload, checksum
    ) VALUES (?, ?, 1, 'active', ?, '[]', '[]', 'adaptive_policy', NULL, ?, ?, ?)
  `).run(
    policyState.policy_id, policyState.knowledge_cutoff_date,
    JSON.stringify(strategyWeights), JSON.stringify(policyEvidence), canonicalPolicyPayload, policyChecksum,
  )

  learningSql.prepare(`
    INSERT INTO learning_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count)
    VALUES ('released-floor:strategy_decision_log:2026-10-30',
            'sha256:0000000000000000000000000000000000000000000000000000000000000000',
            'strategy_decision_log:released_floor', 1)
  `).run()
  coreSql.exec(`
    CREATE TABLE IF NOT EXISTS market_trading_sessions (
      session_date TEXT PRIMARY KEY,
      source TEXT NOT NULL DEFAULT 'test',
      sample_size INTEGER NOT NULL DEFAULT 100
    );
  `)
  for (let ms = Date.parse('2026-10-20T00:00:00Z'); ms <= Date.parse('2026-12-10T00:00:00Z'); ms += 86_400_000) {
    const d = new Date(ms)
    const dow = d.getUTCDay()
    if (dow !== 0 && dow !== 6) {
      coreSql.prepare(`INSERT OR IGNORE INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'test', 100)`)
        .run(d.toISOString().slice(0, 10))
    }
  }

  // Seed v3 baseline where us_sentiment_score was stripped on neutral day
  const v3Universe = universe.map((item) => ({
    ...item,
    raw_signals: {
      ...item.raw_signals,
      factorSignals: {
        margin_balance: item.raw_signals.factorSignals.margin_balance,
        finlabCsMarginBalanceRank: item.raw_signals.factorSignals.finlabCsMarginBalanceRank,
      },
    },
  }))
  const routingOptions = {
    targetSize: universe.length,
    coarseMlQueueSize: universe.length,
    regime,
    evidenceMode: 'historical_replay' as const,
    strategyWeights,
    productionStrategyWeights: strategyWeights,
  }
  const v3Capture = await buildLayer1WithAtomicSource({
    universe: v3Universe as any,
    specs,
    signalDate,
    producerRunId,
    observedAt: `${signalDate}T08:00:00Z`,
    options: routingOptions,
  })
  const v3Built = buildSelectionEvidenceV4({
    signalDate,
    producerRunId,
    candidates: v3Capture.plan.l0Annotated as any[],
    specs,
    strategyRegistryChecksum: registryChecksum,
  })
  const v3Matrix: StrategyLabelMatrixRowV4[] = v3Built.matrix.map((row) => ({
    ...row,
    labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    unavailable_reason: row.strategy_id === STRATEGY_0193_ID
      ? NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON
      : row.unavailable_reason,
  }))
  await persistSelectionEvidenceV4(seedLearningDb, {
    signalDate,
    producerRunId,
    references: v3Built.references.map((r) => ({ ...r, strategy_labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION })),
    matrix: v3Matrix,
    strategyCount: v3Built.strategyCount,
    strategyRegistryChecksum: registryChecksum,
    labelerVersion: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    evidenceArtifactId: artifactId,
  }, seedCoreDb)

  const objects = new Map<string, string>()
  const chunkBody = JSON.stringify({
    domain: 'screener_funnel_chunk',
    business_date: signalDate,
    schema_version: 'screener-funnel-evidence-chunk-v1',
    payload: {
      storage_mode: 'chunked_r2_child_v1',
      logical_domain: 'screener_funnel',
      logical_schema_version: 'screener-funnel-evidence-v3',
      chunk_index: 0,
      chunk_count: 1,
      row_start: 0,
      row_end_exclusive: universe.length,
      items: universe.map((item) => ({
        symbol: item.symbol,
        name: item.name,
        stage: 'scoring',
        decision: 'pass',
        reasonCode: 'base_score_computed',
        scoreAfter: item.score,
        evidence: { score_components: item.score_components, raw_signals: item.raw_signals },
      })),
    },
  })
  const chunkKey = `evidence/class=canonical_model_evidence/domain=screener_funnel_chunk/business_date=${signalDate}/chunk_0.json`
  const chunkChecksum = await sha256Text(chunkBody)
  objects.set(chunkKey, chunkBody)

  let atomicRef: Record<string, unknown> | undefined
  if (includeAtomicSource) {
    const atomicCapture = await buildLayer1WithAtomicSource({
      universe: universe as any,
      specs,
      signalDate,
      producerRunId,
      observedAt: `${signalDate}T08:00:00Z`,
      options: routingOptions,
    })
    const atomicJson = JSON.stringify(atomicCapture.source)
    const fragKey = `evidence/class=canonical_model_evidence/domain=screener_funnel_chunk/business_date=${signalDate}/atomic_0.json`
    const fragBody = JSON.stringify({
      domain: 'screener_funnel_chunk',
      business_date: signalDate,
      schema_version: 'screener-funnel-evidence-chunk-v1',
      payload: {
        collection: 'atomic_strategy_source_json_v1',
        storage_mode: 'chunked_r2_child_v1',
        logical_domain: 'screener_funnel',
        logical_schema_version: 'screener-funnel-evidence-v3',
        chunk_index: 0,
        chunk_count: 1,
        row_start: 0,
        row_end_exclusive: 1,
        items: [atomicJson],
      },
    })
    const fragChecksum = await sha256Text(fragBody)
    objects.set(fragKey, fragBody)
    atomicRef = {
      schema_version: 'atomic-strategy-source-chunks-v1',
      byte_size: new TextEncoder().encode(atomicJson).length,
      json_checksum: await sha256Text(atomicJson),
      fragments: [{
        artifact_id: `artifact:atomic:${signalDate}:0`,
        domain: 'screener_funnel_chunk',
        status: 'ready',
        schema_version: 'screener-funnel-evidence-chunk-v1',
        business_date: signalDate,
        producer_run_id: producerRunId,
        row_count: 1,
        created_at: `${signalDate}T08:02:00Z`,
        r2_key: fragKey,
        checksum: fragChecksum,
      }],
    }
  }

  const indexBody = JSON.stringify({
    domain: 'screener_funnel',
    business_date: signalDate,
    schema_version: 'screener-funnel-evidence-index-v1',
    payload: {
      storage_mode: 'chunked_r2_manifest_v1',
      logical_schema_version: 'screener-funnel-evidence-v3',
      item_count: universe.length,
      chunks: [{
        artifact_id: `artifact:chunk:${signalDate}:0`,
        r2_key: chunkKey,
        checksum: chunkChecksum,
        schema_version: 'screener-funnel-evidence-chunk-v1',
        chunk_index: 0,
        row_count: universe.length,
        row_start: 0,
        row_end_exclusive: universe.length,
      }],
      payload_header: {
        metadata: { strategyCandidatePool: { strategy_portfolio_metrics: { regime } } },
        ...(atomicRef ? { atomic_strategy_source: atomicRef } : {}),
      },
    },
  })
  const indexChecksum = await sha256Text(indexBody)
  objects.set(indexKey, indexBody)

  opsSql.prepare(`
    INSERT INTO canonical_run_heads (logical_run_key, run_id, promoted_at, updated_at)
    VALUES (?, ?, ?, ?)
  `).run(`screener:${signalDate}:TW:production:market_screener`, producerRunId, `${signalDate}T08:05:00Z`, `${signalDate}T08:05:00Z`)

  opsSql.prepare(`
    INSERT INTO run_artifacts (
      artifact_id, domain, business_date, producer_run_id, retention_class,
      status, r2_key, checksum, schema_version, row_count, checksum_verified_at, created_at
    ) VALUES (?, 'screener_funnel', ?, ?, 'canonical_model_evidence', 'ready', ?, ?,
      'screener-funnel-evidence-index-v1', ?, ?, ?)
  `).run(artifactId, signalDate, producerRunId, indexKey, indexChecksum, universe.length, `${signalDate}T08:04:00Z`, `${signalDate}T08:03:00Z`)

  opsSql.prepare(`
    INSERT INTO pipeline_runs (
      run_id, logical_run_key, domain, business_date, stage, status,
      input_fingerprint, code_version, config_version, artifact_id, canonical_at
    ) VALUES (?, ?, 'screener', ?, 'market_screener', 'canonical', 'fp', 'v1', 'v1', ?, ?)
  `).run(producerRunId, `screener:${signalDate}:TW:production:market_screener`, signalDate, artifactId, `${signalDate}T08:05:00Z`)

  // Create BRAND-NEW D1 wrappers (never seen by any WeakSet -> guarantees cold DDL check!)
  return {
    learningSql,
    env: {
      LEARNING_DB: createSqliteD1(learningSql),
      OPS_DB: createSqliteD1(opsSql),
      MARKET_DB: createSqliteD1(coreSql),
      ARTIFACTS: {
        async get(key: string) {
          const body = objects.get(key)
          if (body == null) return null
          return { key, size: body.length, async text() { return body } }
        },
      },
      KV: {
        async get() { return null },
      },
      MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
      MULTI_D1_STRICT: 'true',
    },
  }
}

test('assertReadOnlySql allows SELECT/WITH-SELECT and blocks every DDL/DML/PRAGMA/multi-statement', () => {
  // Allowed read-only queries
  assert.doesNotThrow(() => assertReadOnlySql('SELECT 1'))
  assert.doesNotThrow(() => assertReadOnlySql('SELECT * FROM strategy_label_matrix_v4 WHERE signal_date = ?;'))
  assert.doesNotThrow(() => assertReadOnlySql('/* header */ -- line\n SELECT REPLACE(a, \'x\', \'y\') FROM t'))
  assert.doesNotThrow(() => assertReadOnlySql('WITH cte AS (SELECT 1 AS a) SELECT * FROM cte'))
  assert.doesNotThrow(() => assertReadOnlySql("SELECT 'INSERT INTO t; DROP TABLE x' AS literal_only"))

  // Forbidden writes / DDL / admin / multi-statement
  const forbidden = [
    '',
    '   -- comment only',
    'INSERT INTO strategy_label_matrix_v4 VALUES (1)',
    'UPDATE strategy_label_matrix_v4 SET evaluable = 1',
    'DELETE FROM strategy_label_matrix_v4',
    'REPLACE INTO strategy_label_matrix_v4 VALUES (1)',
    'CREATE TABLE IF NOT EXISTS foo (id INTEGER)',
    'CREATE INDEX IF NOT EXISTS idx_foo ON foo(id)',
    'DROP TABLE strategy_label_matrix_v4',
    'ALTER TABLE strategy_label_matrix_v4 ADD COLUMN x TEXT',
    'PRAGMA user_version = 1',
    'VACUUM',
    'BEGIN TRANSACTION',
    'SELECT 1; DELETE FROM strategy_label_matrix_v4',
    'WITH cte AS (SELECT 1) DELETE FROM strategy_label_matrix_v4',
    'WITH cte AS (SELECT 1) UPDATE strategy_label_matrix_v4 SET evaluable = 1',
    '/* sneaky */ INSERT INTO t VALUES (1)',
  ]
  for (const sql of forbidden) {
    assert.throws(
      () => assertReadOnlySql(sql),
      /readonly_d1_write_forbidden:/,
      `Expected assertReadOnlySql to reject: ${sql}`,
    )
  }
})

test('read-only D1, R2, KV, and Queue wrappers fail closed on every write method', async () => {
  const stats = createReadOnlyAuditStats()
  const memDb = new DatabaseSync(':memory:')
  const roD1 = createReadOnlyD1Database(createSqliteD1(memDb), stats)

  const row = await roD1.prepare('SELECT 42 AS answer').first<{ answer: number }>()
  assert.equal(row?.answer, 42)
  assert.equal(stats.d1SelectQueries, 1)

  assert.throws(() => roD1.prepare('CREATE TABLE IF NOT EXISTS x (id INT)'), /readonly_d1_write_forbidden/)
  assert.throws(() => roD1.prepare('INSERT INTO x VALUES (1)'), /readonly_d1_write_forbidden/)
  await assert.rejects(() => roD1.prepare('SELECT 1').run(), /readonly_d1_write_forbidden:d1_run_forbidden/)
  await assert.rejects(() => roD1.batch([]), /readonly_d1_write_forbidden:d1_batch_forbidden/)
  await assert.rejects(() => roD1.exec('SELECT 1'), /readonly_d1_write_forbidden:d1_exec_forbidden/)
  assert.equal(stats.d1BlockedWrites, 5)

  const roR2 = createReadOnlyR2Bucket({
    async get(key) { return key === 'ok' ? { key, size: 2, async text() { return 'hi' } } : null },
    async head(key) { return key === 'ok' ? { key, size: 2 } : null },
  }, stats)
  assert.equal(await (await (roR2 as any).get('ok')).text(), 'hi')
  assert.deepEqual(await (roR2 as any).head('ok'), { key: 'ok', size: 2 })
  await assert.rejects(() => (roR2 as any).put('k', 'v'), /readonly_r2_write_forbidden:put/)
  await assert.rejects(() => (roR2 as any).delete('k'), /readonly_r2_write_forbidden:delete/)
  await assert.rejects(() => (roR2 as any).list(), /readonly_r2_write_forbidden:list/)
  await assert.rejects(() => (roR2 as any).createMultipartUpload('k'), /readonly_r2_write_forbidden:createMultipartUpload/)
  assert.equal(stats.r2GetCalls, 1)
  assert.equal(stats.r2HeadCalls, 1)
  assert.equal(stats.r2BlockedWrites, 4)

  const roKv = createReadOnlyKVNamespace({ async get() { return 'val' } } as any, stats)
  assert.equal(await roKv.get('k'), 'val')
  await assert.rejects(() => roKv.put('k', 'v'), /readonly_kv_write_forbidden:put/)
  await assert.rejects(() => roKv.delete('k'), /readonly_kv_write_forbidden:delete/)
  assert.equal(stats.kvBlockedWrites, 2)

  const roQueue = createReadOnlyQueue()
  await assert.rejects(() => roQueue.send({}), /readonly_queue_write_forbidden:send/)
  await assert.rejects(() => roQueue.sendBatch([]), /readonly_queue_write_forbidden:sendBatch/)
})

test('discoverNeutralSignalDatesSince uses indexed EXISTS query (zero LIKE/GLOB, zero matrix table scan)', async () => {
  assert.doesNotMatch(DISCOVER_NEUTRAL_SIGNAL_DATES_SQL, /\bLIKE\b|\bGLOB\b/i)

  const f = await seedCliDryRunFixture({ signalDate: '2026-11-18', includeAtomicSource: true })
  const planRows = f.learningSql
    .prepare(`EXPLAIN QUERY PLAN ${DISCOVER_NEUTRAL_SIGNAL_DATES_SQL}`)
    .all('2026-10-30', STRATEGY_0193_ID, NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON) as Array<{ detail?: string }>
  const planText = planRows.map((r) => String(r.detail ?? '')).join('\n')
  assert.match(planText, /idx_strategy_label_matrix_v4_evaluable/, `Expected indexed matrix lookup, got:\n${planText}`)
  assert.doesNotMatch(planText, /SCAN m\b/, `Must not full-scan strategy_label_matrix_v4:\n${planText}`)

  const roLearning = createReadOnlyD1Database(f.env.LEARNING_DB)
  const discovered = await discoverNeutralSignalDatesSince(roLearning, '2026-10-30')
  assert.deepEqual(discovered, ['2026-11-18'])
})

test('E2E local read-only dry-run executes 0 non-SELECT SQL on BOTH cold Tier 1 and cold Tier 2 fixtures', async () => {
  // 1. Cold Tier 1 (atomic_strategy_source) with auto-discovery
  const tier1 = await seedCliDryRunFixture({
    signalDate: '2026-11-18',
    includeAtomicSource: true,
    regime: 'bull',
  })
  const tier1Summary = await runLocalNeutralRelabelDryRun(tier1.env, {
    allNeutralSince: '2026-10-30',
    r2Transport: 'injected',
    nowMs: () => Date.parse('2026-12-14T04:00:00Z'), // TW 12:00 (outside 01:00-07:00 freeze)
  })
  assert.equal(tier1Summary.ok, true, JSON.stringify(tier1Summary))
  assert.equal(tier1Summary.freeze_window_aborted, false)
  assert.deepEqual(tier1Summary.skipped_dates, [])
  assert.deepEqual(tier1Summary.signal_dates, ['2026-11-18'])
  assert.equal(tier1Summary.days[0].raw_signal_source, 'atomic_strategy_source')
  assert.equal(tier1Summary.totals.s0193_newly_evaluable, 5)
  assert.equal(tier1Summary.totals.s0193_new_hits, 3)
  assert.equal(tier1Summary.totals.other_strategy_diffs, 0)
  assert.equal(tier1Summary.read_only_audit.d1_blocked_writes, 0)
  assert.equal(tier1Summary.read_only_audit.r2_blocked_writes, 0)
  assert.equal(tier1Summary.read_only_audit.kv_blocked_writes, 0)
  assert.ok(tier1Summary.read_only_audit.d1_select_queries > 0)
  assert.ok(tier1Summary.read_only_audit.r2_get_calls > 0)

  // 2. Cold Tier 2 (screener_funnel_chunks, NO atomic_strategy_source) -> S9 proves ZERO DDL on policy store & spec registry!
  const tier2 = await seedCliDryRunFixture({
    signalDate: '2026-11-16',
    includeAtomicSource: false,
    regime: 'sideways',
    s0193SupportedRegimes: ['bull'], // Also exercises F1 regime-ineligible neutral day on Tier 2!
  })
  const tier2Summary = await runLocalNeutralRelabelDryRun(tier2.env, {
    signalDates: ['2026-11-16'],
    r2Transport: 'injected',
    nowMs: () => Date.parse('2026-12-14T04:00:00Z'), // TW 12:00 (outside 01:00-07:00 freeze)
  })
  assert.equal(tier2Summary.ok, true, JSON.stringify(tier2Summary))
  assert.equal(tier2Summary.days[0].raw_signal_source, 'screener_funnel_chunks')
  assert.equal(tier2Summary.totals.s0193_newly_evaluable, 5)
  assert.equal(tier2Summary.totals.s0193_new_hits, 0)
  assert.equal(tier2Summary.totals.selected_symbols_changed, 0)
  assert.equal(tier2Summary.totals.other_strategy_diffs, 0)
  assert.equal(tier2Summary.read_only_audit.d1_blocked_writes, 0)
  assert.equal(tier2Summary.read_only_audit.r2_blocked_writes, 0)
  assert.ok(tier2Summary.read_only_audit.d1_select_queries > 0)

  // Sanitized Markdown output check (no secrets, account IDs, or bucket names)
  const md = formatDryRunMarkdown(tier2Summary)
  assert.match(md, /\| 2026-11-16 \| OK \| screener_funnel_chunks \| 5 \| 0 \| 0 \| 0 \|/)
  assert.doesNotMatch(md, /stockvision-artifacts|Bearer |CF_API_TOKEN|CF_ACCOUNT_ID/)
})

test('CLI arg parsing and wrangler.toml read-only config parsing work cleanly', () => {
  const parsed = parseCliArgs([
    '--dates', '2026-11-16,2026-12-03',
    '--all-neutral-since', '2026-10-30',
    '--out', '/tmp/a.json',
    '--md-out', '/tmp/a.md',
    '--r2-transport', 'worker',
  ])
  assert.deepEqual(parsed.dates, ['2026-11-16', '2026-12-03'])
  assert.equal(parsed.allNeutralSince, '2026-10-30')
  assert.equal(parsed.outPath, '/tmp/a.json')
  assert.equal(parsed.mdOutPath, '/tmp/a.md')
  assert.equal(parsed.r2Transport, 'worker')

  const wranglerCfg = parseWranglerReadOnlyConfig(readText('../../wrangler.toml'))
  assert.ok(wranglerCfg.d1Databases.LEARNING_DB)
  assert.ok(wranglerCfg.d1Databases.OPS_DB)
  assert.ok(wranglerCfg.d1Databases.MARKET_DB)
  assert.ok(wranglerCfg.kvNamespaces.KV)
  assert.ok(wranglerCfg.r2Buckets.ARTIFACTS)
})

test('CR r2 F1: local dry-run CLI aborts with 0 D1 queries during TW 01:00-07:00 and halts mid-loop if window is entered', async () => {
  const f = await seedCliDryRunFixture({ signalDate: '2026-11-18', includeAtomicSource: true })

  // 1. Start at TW 02:00 (2026-12-14T18:00:00Z) -> 0 D1 queries, ok=false, freeze_window_aborted=true
  const blockedStart = await runLocalNeutralRelabelDryRun(f.env, {
    signalDates: ['2026-11-18', '2026-11-19'],
    allNeutralSince: '2026-10-30',
    nowMs: () => Date.parse('2026-12-14T18:00:00Z'), // TW 02:00
  })
  assert.equal(blockedStart.ok, false)
  assert.equal(blockedStart.freeze_window_aborted, true)
  assert.equal(blockedStart.abort_reason, LEARNING_FREEZE_WINDOW_ABORT_REASON)
  assert.equal(blockedStart.read_only_audit.d1_select_queries, 0)
  assert.equal(blockedStart.days.length, 0)
  assert.deepEqual(blockedStart.skipped_dates, ['2026-11-18', '2026-11-19'])
  assert.equal(blockedStart.totals.skipped_days, 2)

  // 2. Clock crosses into TW 01:00 before day 2 -> day 1 completes, day 2 skipped, ok=false
  const ticks = [
    Date.parse('2026-12-14T16:58:00Z'), // before discovery: TW 00:58 (ok)
    Date.parse('2026-12-14T16:59:00Z'), // before day 1: TW 00:59 (ok)
    Date.parse('2026-12-14T17:00:00Z'), // before day 2: TW 01:00 (FREEZE!)
  ]
  let tickIdx = 0
  const midLoopStop = await runLocalNeutralRelabelDryRun(f.env, {
    signalDates: ['2026-11-18', '2026-11-19'],
    nowMs: () => ticks[Math.min(tickIdx++, ticks.length - 1)],
  })
  assert.equal(midLoopStop.ok, false)
  assert.equal(midLoopStop.freeze_window_aborted, true)
  assert.equal(midLoopStop.abort_reason, LEARNING_FREEZE_WINDOW_ABORT_REASON)
  assert.equal(midLoopStop.days.length, 1)
  assert.equal(midLoopStop.days[0].signal_date, '2026-11-18')
  assert.equal(midLoopStop.days[0].ok, true)
  assert.deepEqual(midLoopStop.skipped_dates, ['2026-11-19'])
  assert.equal(midLoopStop.totals.skipped_days, 1)

  const md = formatDryRunMarkdown(midLoopStop)
  assert.match(md, /Freeze Window Guard/)
  assert.match(md, /\| 2026-11-19 \| SKIPPED_FREEZE_WINDOW \|/)
})

test('CR r2 S13: runLocalNeutralRelabelDryRun wraps EVERY binding (kills C3 bypass mutation)', async () => {
  const f = await seedCliDryRunFixture({ signalDate: '2026-11-18', includeAtomicSource: true })
  const writeErrors: string[] = []

  const summary = await runLocalNeutralRelabelDryRun(f.env, {
    signalDates: ['2026-11-18'],
    nowMs: () => Date.parse('2026-12-14T04:00:00Z'), // TW 12:00
    // Stub ignores dryRun=true and attempts a write on EVERY binding in env!
    relabelRunner: async (env: any, opts) => {
      const attempt = async (label: string, fn: () => unknown) => {
        try {
          await fn()
          throw new Error(`UNWRAPPED_BINDING:${label}`)
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err)
          if (msg.startsWith('UNWRAPPED_BINDING:')) throw err
          writeErrors.push(`${label}:${msg}`)
        }
      }
      await attempt('LEARNING_DB', () => env.LEARNING_DB.prepare('DELETE FROM strategy_label_matrix_v4').run())
      await attempt('OPS_DB', () => env.OPS_DB.prepare('DELETE FROM canonical_run_heads').run())
      await attempt('MARKET_DB', () => env.MARKET_DB.prepare('INSERT INTO x VALUES (1)').run())
      await attempt('ARTIFACTS', () => env.ARTIFACTS.put('evil', 'data'))
      await attempt('KV', () => env.KV.put('evil', 'data'))
      await attempt('UPDATE_QUEUE', () => env.UPDATE_QUEUE.send({ evil: true }))
      return {
        ok: true,
        aborted: false,
        abort_reason: null,
        signal_date: opts.signalDate,
        dry_run: true,
        producer_run_id: 'stub',
        raw_signal_source: 'atomic_strategy_source',
        chunk_count: 0,
        r2_read_bytes: 0,
        recomputed_cells: 0,
        s0193_newly_evaluable: 0,
        s0193_new_hits: 0,
        s0193_hit_changed_symbols: 0,
        other_strategy_diffs: 0,
        selection_delta: {
          before_selected_count: 0,
          after_selected_count: 0,
          selected_symbols_changed: 0,
          added_symbols: [],
          removed_symbols: [],
        },
        estimated_write_rows: { matrix: 0, references: 0, decisions: 0, total: 0 },
        invariant_violations: [],
        backup_r2_key: null,
        applied: false,
        rebuild_v5_marked_pending: false,
        daily_stats_rows: 0,
        learning_head_rows: 0,
      } as any
    },
  })

  assert.equal(summary.ok, true)
  assert.equal(writeErrors.length, 6)
  assert.match(writeErrors[0], /^LEARNING_DB:readonly_d1_write_forbidden/)
  assert.match(writeErrors[1], /^OPS_DB:readonly_d1_write_forbidden/)
  assert.match(writeErrors[2], /^MARKET_DB:readonly_d1_write_forbidden/)
  assert.match(writeErrors[3], /^ARTIFACTS:readonly_r2_write_forbidden/)
  assert.match(writeErrors[4], /^KV:readonly_kv_write_forbidden/)
  assert.match(writeErrors[5], /^UPDATE_QUEUE:readonly_queue_write_forbidden/)
  assert.equal(summary.read_only_audit.d1_blocked_writes, 3)
  assert.equal(summary.read_only_audit.r2_blocked_writes, 1)
  assert.equal(summary.read_only_audit.kv_blocked_writes, 1)
  assert.equal(summary.read_only_audit.queue_blocked_writes, 1)
})

test('CR r2 S15: discoverNeutralSignalDatesSince excludes dates where only a non-canonical run has neutral 0193 rows', async () => {
  const f = await seedCliDryRunFixture({ signalDate: '2026-11-18', includeAtomicSource: true })
  // Seed a second date 2026-11-20 whose canonical run has NO neutral 0193 rows,
  // while an older non-canonical ready run on 2026-11-20 DOES have a neutral 0193 row.
  await f.env.OPS_DB.prepare(`
    INSERT INTO canonical_run_heads (logical_run_key, run_id, promoted_at, updated_at)
    VALUES (?, ?, '2026-11-20T08:05:00Z', '2026-11-20T08:05:00Z')
  `).bind('screener:2026-11-20:TW:production:market_screener', 'run-2026-11-20-canonical').run()
  f.learningSql.prepare(`
    INSERT INTO strategy_label_matrix_runs_v4 (
      producer_run_id, signal_date, status, reference_candidate_count, strategy_count,
      expected_cell_count, persisted_cell_count, strategy_registry_checksum,
      labeler_version, reference_contract_version
    ) VALUES (?, '2026-11-20', 'ready', 1, 1, 1, 1, 'chk', ?, 'v4')
  `).run('run-2026-11-20-stale', STRATEGY_FORMAL_LABELER_PRIOR_VERSION)
  f.learningSql.prepare(`
    INSERT INTO strategy_label_matrix_v4 (
      signal_date, symbol, producer_run_id, strategy_id, strategy_version, strategy_status,
      alpha_bucket, family_id, production_owner, strategy_hit, pre_regime_setup_hit, regime_eligible,
      formal_veto_reason, counterfactual_affinity, counterfactual_production_effect,
      weak_label, affinity, affinity_version, match_strength, threshold_margin, affinity_evidence_count,
      position_weight, challenger_affinity, challenger_affinity_version, challenger_position_weight,
      overlap, evaluable, evaluability_status, unavailable_reason, labeler_version,
      strategy_registry_checksum, reference_contract_version
    ) VALUES (
      '2026-11-20', '2330', 'run-2026-11-20-stale', ?, 'v1', 'active',
      'trend', 'trend_family', 1, 0, 0, 1,
      NULL, 0, 0,
      0, 0, 'v1', 0, 0, 0,
      0, 0, 'v1', 0,
      0, 0, 'MISSING_SOURCE', ?, ?, 'chk', 'v4'
    )
  `).run(STRATEGY_0193_ID, NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON, STRATEGY_FORMAL_LABELER_PRIOR_VERSION)

  const roLearning = createReadOnlyD1Database(f.env.LEARNING_DB)
  const roOps = createReadOnlyD1Database(f.env.OPS_DB)
  const discovered = await discoverNeutralSignalDatesSince(roLearning, '2026-10-30', roOps)
  assert.deepEqual(discovered, ['2026-11-18'])
})

test('CR r4 below_floor & F1/F2 reporting: below-floor date classified as below_floor with aborted_days=0 and Markdown renders day-level & violation breakdowns', async () => {
  const f = await seedCliDryRunFixture({ signalDate: '2026-11-18', includeAtomicSource: true })
  // Seed released floor at 2026-10-31 so 2026-10-30 < 2026-10-31 is classified below_floor
  f.learningSql.prepare(`
    INSERT INTO learning_retention_releases_v1 (
      artifact_id, checksum, dataset_id, row_count, released_at
    ) VALUES (?, ?, 'strategy_decision_log:released_floor', 1, '2026-11-01T00:00:00Z')
  `).run('released-floor:strategy_decision_log:2026-10-31', 'a'.repeat(64))

  const summary = await runLocalNeutralRelabelDryRun(f.env, {
    signalDates: ['2026-10-30', '2026-11-18'],
    nowMs: () => Date.parse('2026-12-14T04:00:00Z'), // TW 12:00
  })

  assert.equal(summary.ok, true)
  assert.equal(summary.totals.days, 2)
  assert.equal(summary.totals.ok_days, 1)
  assert.equal(summary.totals.below_floor_days, 1)
  assert.equal(summary.totals.aborted_days, 0)
  assert.deepEqual(summary.below_floor_dates, ['2026-10-30'])
  assert.equal(summary.days[0].status, 'below_floor')
  assert.equal(summary.days[1].status, 'ok')

  const md = formatDryRunMarkdown(summary)
  assert.match(md, /\*\*Overall\*\*: `PASS` \(1\/2 days ok, 1 below_floor, 0 aborted\)/)
  assert.match(md, /\| 2026-10-30 \| BELOW_FLOOR \|/)
  assert.match(md, /\| 2026-11-18 \| OK \|/)

  // Verify formatDryRunMarkdown renders day_level_position_weight_recomputed_strategies & invariant_violation_counts_by_field
  const decoratedSummary = {
    ...summary,
    ok: false,
    totals: { ...summary.totals, aborted_days: 1 },
    days: [
      {
        ...summary.days[1],
        day_level_position_weight_recomputed_strategies: ['strat_flow_prod', 'strat_trend_alpha'],
      },
      {
        ...summary.days[1],
        signal_date: '2026-11-19',
        status: 'aborted' as const,
        ok: false,
        aborted: true,
        abort_reason: 'neutral_relabel_invariant_violation:2026-11-19:field_changed',
        invariant_violation_count: 35,
        invariant_violation_counts_by_field: { affinity: 30, weak_label: 5 },
        invariant_violations: ['sample1'],
      },
    ],
  }
  const decoratedMd = formatDryRunMarkdown(decoratedSummary)
  assert.match(decoratedMd, /position_weight=\[strat_flow_prod, strat_trend_alpha\]/)
  assert.match(decoratedMd, /total=`35` \(affinity=30, weak_label=5\)/)
})

test('CR r5 S20/S22 (CLI): real ABORT day fails summary (not classified below_floor), and all-below_floor fails summary (ok_days=0)', async () => {
  const f = await seedCliDryRunFixture({ signalDate: '2026-11-18', includeAtomicSource: true })
  f.learningSql.prepare(`
    INSERT INTO learning_retention_releases_v1 (
      artifact_id, checksum, dataset_id, row_count, released_at
    ) VALUES (?, ?, 'strategy_decision_log:released_floor', 1, '2026-11-01T00:00:00Z')
  `).run('released-floor:strategy_decision_log:2026-10-31', 'a'.repeat(64))

  // S20: mixed batch [below_floor, ok, real ABORT] -> ok_days=1, aborted_days=1, ok=false (kills M8b & M10)
  const mixedSummary = await runLocalNeutralRelabelDryRun(f.env, {
    signalDates: ['2026-10-30', '2026-11-18', '2026-11-19'],
    nowMs: () => Date.parse('2026-12-14T04:00:00Z'),
  })
  assert.equal(mixedSummary.ok, false, 'CLI summary must fail when any real ABORT day is present')
  assert.equal(mixedSummary.totals.days, 3)
  assert.equal(mixedSummary.totals.ok_days, 1)
  assert.equal(mixedSummary.totals.below_floor_days, 1)
  assert.equal(mixedSummary.totals.aborted_days, 1)
  assert.deepEqual(mixedSummary.below_floor_dates, ['2026-10-30'])
  assert.equal(mixedSummary.days[0].status, 'below_floor')
  assert.equal(mixedSummary.days[1].status, 'ok')
  assert.equal(mixedSummary.days[2].status, 'aborted')
  assert.match(String(mixedSummary.days[2].abort_reason), /^neutral_relabel_/)
  assert.match(formatDryRunMarkdown(mixedSummary), /\*\*Overall\*\*: `ABORTED`/)

  // S22: all dates below_floor -> ok_days=0, aborted_days=0 -> ok MUST be false (never PASS)
  const allBelowSummary = await runLocalNeutralRelabelDryRun(f.env, {
    signalDates: ['2026-10-30'],
    nowMs: () => Date.parse('2026-12-14T04:00:00Z'),
  })
  assert.equal(allBelowSummary.ok, false, 'CLI summary must not report PASS when all dates are below_floor')
  assert.equal(allBelowSummary.totals.ok_days, 0)
  assert.equal(allBelowSummary.totals.below_floor_days, 1)
  assert.equal(allBelowSummary.totals.aborted_days, 0)
  assert.deepEqual(allBelowSummary.below_floor_dates, ['2026-10-30'])
  assert.match(formatDryRunMarkdown(allBelowSummary), /\*\*Overall\*\*: `ABORTED`/)

  // Real invariant violation ABORT (tamper stored non-0193 affinity on 2454) -> aborted, NOT below_floor
  f.learningSql.prepare(`
    UPDATE strategy_label_matrix_v4
       SET affinity = affinity + 25
     WHERE signal_date = '2026-11-18' AND symbol = '2454' AND strategy_id != '0193'
  `).run()
  const invSummary = await runLocalNeutralRelabelDryRun(f.env, {
    signalDates: ['2026-10-30', '2026-11-18'],
    nowMs: () => Date.parse('2026-12-14T04:00:00Z'),
  })
  assert.equal(invSummary.ok, false)
  assert.equal(invSummary.totals.ok_days, 0)
  assert.equal(invSummary.totals.below_floor_days, 1)
  assert.equal(invSummary.totals.aborted_days, 1)
  assert.deepEqual(invSummary.below_floor_dates, ['2026-10-30'])
  assert.equal(invSummary.days[1].status, 'aborted')
  assert.match(String(invSummary.days[1].abort_reason), /^neutral_relabel_invariant_violation:/)
  assert.match(formatDryRunMarkdown(invSummary), /\*\*Overall\*\*: `ABORTED`/)
})
