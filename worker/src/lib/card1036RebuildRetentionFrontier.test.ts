/**
 * Board #1036: Relabel retention-frontier safety guard, pending-rebuild drain hold,
 * explicit released-pending closure error, and 2026-11-11 proposal-only recovery tests.
 */
import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import type { Bindings } from '../types'
import { adminWriteRoutes } from '../routes/adminWriteRoutes'
import { createReadOnlyAuditStats, createReadOnlyD1Database } from '../../scripts/dryrun-strategy-neutral-relabel'
import {
  formatReleasedPendingRecoveryMarkdown,
  parseVerifyCliArgs,
  runLocalReleasedPendingRecoveryVerify,
} from '../../scripts/verify-released-pending-evidence-recovery'
import { buildLayer1WithAtomicSource } from './atomicStrategyShadow'
import { sha256Text } from './datasetSnapshots'
import { auditFormalStrategyEvidenceFrontier } from './eveningChainEvidenceClosure'
import {
  DECISION_LOG_FLOOR_DATASET,
  loadReleasedDateFloor,
  raiseReleasedDateFloorStatement,
} from './learningReleasedDateFloor'
import {
  loadPendingStrategyEvidenceRebuildHold,
  RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER,
  runRetentionHotWindowDrain,
  summarizeRetentionHotWindowDrain,
} from './retentionHotWindowDrain'
import { classifySchedulerSummary } from './schedulerRunLogger'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import {
  buildSelectionEvidenceV4,
  persistSelectionEvidenceV4,
  SELECTION_REFERENCE_CONTRACT_VERSION,
  strategyRegistryFingerprintPayload,
} from './selectionReferenceEvidence'
import {
  auditReleasedPendingEvidenceClosure,
  REBUILD_LEDGER_SNAPSHOT_COLUMNS,
  serializeRebuildLedgerRowSnapshot,
  type RebuildLedgerRowSnapshot,
} from './strategyEvidenceReleasedPendingRecovery'
import {
  materializeStrategyDecisionDailyStats,
  rebuildHistoricalStrategyEvidenceV5,
} from './strategyLearning'
import {
  checkNeutralRelabelReleasedFloorGuard,
  isDeterministicNeutralRelabelAbort,
  NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
  NEUTRAL_RELABEL_MIN_TRADING_DAYS_ABOVE_FLOOR,
  runStrategyNeutralRelabelForDate,
  runStrategyNeutralRestoreForDate,
  STRATEGY_0193_ID,
  type NeutralRelabelRestorePayload,
} from './strategyNeutralRelabel'
import {
  PREVIOUS_STRATEGY_ALLOCATION_ELIGIBILITY_CONTRACT_VERSION,
  PREVIOUS_STRATEGY_PRODUCTION_FIREWALL_POLICY_ID,
  PREVIOUS_STRATEGY_PRODUCTION_FIREWALL_VERSION,
  sha256StrategyProductionPolicyPayload,
} from './strategyProductionPolicyStore'
import {
  buildLayer1StrategyBreadthPlan,
} from './strategyCandidatePool'
import {
  DEFAULT_STRATEGY_SPECS,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_VERSION,
  STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
  type StrategySpec,
} from './strategySpec'

const LEARNING_MIGRATIONS = new URL('../../domain-migrations/learning/', import.meta.url)
const OPS_MIGRATIONS = new URL('../../domain-migrations/ops/', import.meta.url)
const CORE_SCHEMA = readFileSync(new URL('../../domain-schemas/core.sql', import.meta.url), 'utf8')
const MARKET_SCHEMA = readFileSync(new URL('../../domain-schemas/market.sql', import.meta.url), 'utf8')

function loadMigratedSqlite(dir: URL): DatabaseSync {
  const sql = new DatabaseSync(':memory:')
  for (const file of readdirSync(dir).filter((name) => name.endsWith('.sql')).sort()) {
    sql.exec(readFileSync(new URL(file, dir), 'utf8'))
  }
  return sql
}

function createD1FromSqlite(sql: DatabaseSync): D1Database {
  function prepare(query: string, params: unknown[] = []): any {
    return {
      query,
      get params() { return params },
      bind(...values: unknown[]) {
        return prepare(query, values)
      },
      async first<T = unknown>() {
        const row = sql.prepare(query).get(...(params as any[]))
        return (row ?? null) as T | null
      },
      async all<T = unknown>() {
        return { results: sql.prepare(query).all(...(params as any[])) as T[] }
      },
      async run() {
        const res = sql.prepare(query).run(...(params as any[]))
        return { success: true, meta: { changes: Number(res.changes) } }
      },
    }
  }
  return {
    prepare,
    async batch(statements: any[]) {
      sql.exec('BEGIN')
      try {
        const out = statements.map((stmt) => {
          const q = sql.prepare(stmt.query)
          if (q.columns().length) {
            const results = q.all(...(stmt.params as any[]))
            return { success: true, results, meta: { changes: results.length } }
          }
          const res = q.run(...(stmt.params as any[]))
          return { success: true, results: [], meta: { changes: Number(res.changes) } }
        })
        sql.exec('COMMIT')
        return out
      } catch (error) {
        if (sql.isTransaction) sql.exec('ROLLBACK')
        throw error
      }
    },
  } as unknown as D1Database
}

function createMemoryR2(onPut?: (key: string) => void | Promise<void>, onGet?: (key: string) => void | Promise<void>) {
  const objects = new Map<string, string>()
  const bucket = {
    async put(key: string, value: string | Uint8Array | ArrayBuffer) {
      const text = typeof value === 'string'
        ? value
        : new TextDecoder().decode(value instanceof Uint8Array ? value : new Uint8Array(value))
      await onPut?.(key)
      objects.set(key, text)
      return { key, size: new TextEncoder().encode(text).byteLength }
    },
    async get(key: string) {
      await onGet?.(key)
      const text = objects.get(key)
      if (text === undefined) return null
      const bytes = new TextEncoder().encode(text)
      return {
        key,
        size: bytes.byteLength,
        async text() { return text },
        async arrayBuffer() { return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) },
      }
    },
    async head(key: string) {
      const text = objects.get(key)
      if (text === undefined) return null
      return { key, size: new TextEncoder().encode(text).byteLength }
    },
    async delete(key: string | string[]) {
      const keys = Array.isArray(key) ? key : [key]
      for (const k of keys) objects.delete(k)
    },
  } as unknown as Bindings['ARTIFACTS']
  return { bucket, objects }
}

function createMemoryKv(initial: Record<string, string> = {}): KVNamespace {
  const store = new Map(Object.entries(initial))
  return {
    async get(key: string) { return store.get(key) ?? null },
    async put(key: string, value: string) { store.set(key, value) },
    async delete(key: string) { store.delete(key) },
  } as unknown as KVNamespace
}

function seedTradingSessions(marketSql: DatabaseSync, dates: string[]): void {
  const ins = marketSql.prepare(`INSERT OR IGNORE INTO market_trading_sessions (session_date, source, sample_size) VALUES (?, 'test', 100)`)
  for (const date of dates) ins.run(date)
}

function testSpecs(): StrategySpec[] {
  const base = DEFAULT_STRATEGY_SPECS[0]
  return [
    {
      ...base,
      id: STRATEGY_0193_ID,
      name: 'Strategy 0193 Neutral Sentiment Test',
      status: 'active',
      ownerType: 'strategy',
      variantId: 'nsga3_novelty_0193',
      promotionStatus: 'production',
      supportedRegimes: ['bull', 'sideways', 'volatile', 'bear'],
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
      name: 'Trend Alpha Test',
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

function testUniverse() {
  return [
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
      score: 68,
      current_price: 1200,
      score_components: JSON.stringify({ version: 'score_v2', chip: 18 }),
      raw_signals: {
        currentPrice: 1200,
        volumeExpansion20: 1.1,
        return20d: 0.04,
        marginBalance: 2000,
        factorSignals: { us_sentiment_score: 0.5, margin_balance: 2000, finlabCsMarginBalanceRank: 0.25 },
      },
    },
  ]
}

async function seedPolicyAndRegistry(
  learningSql: DatabaseSync,
  specs: StrategySpec[],
  knowledgeCutoffDate = '2026-11-01',
) {
  for (const spec of specs) {
    learningSql.prepare(`
      INSERT OR REPLACE INTO strategy_spec_registry (
        strategy_id, version, name, status, owner, alpha_bucket, family_id, variant_id,
        owner_type, promotion_status, supported_regimes_json, thesis,
        thresholds_json, candidate_policy_json, risk_notes_json, source_refs_json, updated_at
      ) VALUES (?, ?, ?, ?, 'strategy', ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', '[]', '2026-10-01T00:00:00Z')
    `).run(
      spec.id, spec.version, spec.name, spec.status, spec.alphaBucket,
      spec.familyId ?? 'TREND', spec.variantId ?? spec.id,
      spec.ownerType ?? 'strategy', spec.promotionStatus ?? 'production',
      JSON.stringify(spec.supportedRegimes ?? ['bull']), spec.thesis ?? 'test',
      JSON.stringify(spec.thresholds ?? {}), JSON.stringify(spec.candidatePolicy ?? {}),
    )
  }
  const strategyWeights = Object.fromEntries(specs.map((s) => [s.id, 1]))
  const policyEvidence = {
    production_effect: true,
    safety_reducing_only: true,
    raw_labels_preserved: true,
    experimental_threshold_deltas_applied: false,
    complete_non_retired_weight_map: true,
    allocation_eligibility_contract_version: PREVIOUS_STRATEGY_ALLOCATION_ELIGIBILITY_CONTRACT_VERSION,
  }
  const policyState = {
    policy_id: PREVIOUS_STRATEGY_PRODUCTION_FIREWALL_POLICY_ID,
    version: PREVIOUS_STRATEGY_PRODUCTION_FIREWALL_VERSION,
    knowledge_cutoff_date: knowledgeCutoffDate,
    status: 'active' as const,
    strategy_weights: strategyWeights,
    quarantined_strategy_ids: [],
    candidate_ready_strategy_ids: [],
    base_weight_source: 'adaptive_strategy_policy_v2',
    base_weight_run_id: null,
    evidence: policyEvidence,
  }
  const canonicalPolicyPayload = JSON.stringify(policyState)
  const policyChecksum = await sha256StrategyProductionPolicyPayload(canonicalPolicyPayload)
  learningSql.prepare(`
    INSERT OR REPLACE INTO strategy_production_policy_history_v1 (
      policy_id, knowledge_cutoff_date, version, status,
      strategy_weights_json, quarantined_strategy_ids_json, candidate_ready_strategy_ids_json,
      base_weight_source, base_weight_run_id, evidence_json, canonical_payload, checksum
    ) VALUES (?, ?, ?, 'active', ?, '[]', '[]', 'adaptive_strategy_policy_v2', NULL, ?, ?, ?)
  `).run(
    policyState.policy_id,
    policyState.knowledge_cutoff_date,
    policyState.version,
    JSON.stringify(strategyWeights),
    JSON.stringify(policyEvidence),
    canonicalPolicyPayload,
    policyChecksum,
  )
  return { strategyWeights, policyState, policyChecksum }
}

async function seedFullDay(input: {
  signalDate: string
  learningSql: DatabaseSync
  opsSql: DatabaseSync
  coreSql: DatabaseSync
  r2Bucket: Bindings['ARTIFACTS']
  specs: StrategySpec[]
  strategyWeights: Record<string, number>
  policyState: { policy_id: string; knowledge_cutoff_date: string }
  policyChecksum: string
  labelerMode: 'v3_neutral' | 'v4_relabeled'
  rebuildStatus: 'success' | 'pending' | 'failed' | 'blocked'
}) {
  const { signalDate, learningSql, opsSql, coreSql, r2Bucket, specs, strategyWeights } = input
  const learningDb = createD1FromSqlite(learningSql)
  const coreDb = createD1FromSqlite(coreSql)
  const producerRunId = `screener-${signalDate}-run`
  const artifactId = `artifact-screener-${signalDate}`
  const universe = testUniverse()
  const registryChecksum = await sha256Text(JSON.stringify(strategyRegistryFingerprintPayload(specs)))

  universe.forEach((u, idx) => {
    coreSql.prepare(`
      INSERT OR IGNORE INTO stocks (id, symbol, name, market, sector, in_current_watchlist)
      VALUES (?, ?, ?, 'TWSE', ?, 1)
    `).run(idx + 1, u.symbol, u.name, u.sector)
  })

  const routingOptions = {
    targetSize: universe.length,
    coarseMlQueueSize: universe.length,
    regime: 'bull' as const,
    evidenceMode: 'historical_replay' as const,
    strategyWeights,
    productionStrategyWeights: strategyWeights,
  }

  // Persist chunked atomic_strategy_source + screener-funnel-evidence-index-v1 in R2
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
  await (r2Bucket as any).put(fragKey, fragBody)
  const r2Key = `evidence/class=canonical_model_evidence/domain=screener_funnel/business_date=${signalDate}/index.json`
  const rawPayload = JSON.stringify({
    domain: 'screener_funnel',
    business_date: signalDate,
    schema_version: 'screener-funnel-evidence-index-v1',
    payload: {
      storage_mode: 'chunked_r2_manifest_v1',
      logical_schema_version: 'screener-funnel-evidence-v3',
      item_count: universe.length,
      chunks: [],
      payload_header: {
        metadata: {
          strategyCandidatePool: {
            strategy_portfolio_metrics: { regime: 'bull' },
          },
        },
        atomic_strategy_source: {
          schema_version: 'atomic-strategy-source-chunks-v1',
          byte_size: new TextEncoder().encode(atomicJson).length,
          json_checksum: await sha256Text(atomicJson),
          fragments: [
            {
              artifact_id: `artifact:screener_funnel_chunk:${signalDate}:atomic:0`,
              domain: 'screener_funnel_chunk',
              status: 'ready',
              schema_version: 'screener-funnel-evidence-chunk-v1',
              business_date: signalDate,
              producer_run_id: producerRunId,
              row_count: 1,
              created_at: `${signalDate}T08:02:00Z`,
              r2_key: fragKey,
              checksum: fragChecksum,
            },
          ],
        },
      },
    },
  })
  const payloadChecksum = await sha256Text(rawPayload)
  await (r2Bucket as any).put(r2Key, rawPayload)

  const logicalKey = `screener:${signalDate}:TW:production:market_screener`
  opsSql.prepare(`
    INSERT OR REPLACE INTO canonical_run_heads (logical_run_key, run_id, promoted_at)
    VALUES (?, ?, ?)
  `).run(logicalKey, producerRunId, `${signalDate}T08:05:00Z`)
  opsSql.prepare(`
    INSERT OR REPLACE INTO pipeline_runs (
      run_id, logical_run_key, domain, business_date, stage, status,
      input_fingerprint, code_version, config_version, artifact_id, canonical_at
    ) VALUES (?, ?, 'screener', ?, 'market_screener', 'canonical', 'fp', 'v1', 'v1', ?, ?)
  `).run(producerRunId, logicalKey, signalDate, artifactId, `${signalDate}T08:05:00Z`)
  opsSql.prepare(`
    INSERT OR REPLACE INTO run_artifacts (
      artifact_id, retention_class, status, domain, business_date, producer_run_id,
      r2_key, checksum, schema_version, row_count, byte_size, created_at, checksum_verified_at
    ) VALUES (?, 'canonical_model_evidence', 'ready', 'screener_funnel', ?, ?, ?, ?, 'screener-funnel-evidence-index-v1', ?, ?, ?, ?)
  `).run(
    artifactId, signalDate, producerRunId, r2Key, payloadChecksum, universe.length,
    new TextEncoder().encode(rawPayload).byteLength, `${signalDate}T08:03:00Z`, `${signalDate}T08:04:00Z`,
  )

  const labelUniverse = input.labelerMode === 'v3_neutral'
    ? universe.map((item) => ({
        ...item,
        raw_signals: {
          ...item.raw_signals,
          factorSignals: Object.fromEntries(
            Object.entries(item.raw_signals.factorSignals).filter(([k]) => k !== 'us_sentiment_score'),
          ),
        },
      }))
    : universe
  const plan = buildLayer1StrategyBreadthPlan(labelUniverse as any, specs, routingOptions)
  const built = buildSelectionEvidenceV4({
    signalDate,
    producerRunId,
    candidates: plan.l0Annotated as any[],
    specs,
    strategyRegistryChecksum: registryChecksum,
  })
  const labelerVersion = input.labelerMode === 'v3_neutral'
    ? STRATEGY_FORMAL_LABELER_PRIOR_VERSION
    : STRATEGY_FORMAL_LABELER_VERSION
  const matrix = built.matrix.map((row) => ({
    ...row,
    labeler_version: labelerVersion,
    ...(input.labelerMode === 'v3_neutral' && row.strategy_id === STRATEGY_0193_ID
      ? { unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON }
      : {}),
  }))
  const references = built.references.map((row) => ({
    ...row,
    strategy_labeler_version: labelerVersion,
  }))

  await persistSelectionEvidenceV4(learningDb, {
    signalDate,
    producerRunId,
    strategyCount: specs.length,
    strategyRegistryChecksum: registryChecksum,
    labelerVersion,
    evidenceArtifactId: artifactId,
    references,
    matrix,
  }, coreDb)

  const insDec = learningSql.prepare(`
    INSERT INTO strategy_decision_log (
      decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket,
      evaluable, evaluability_status, unavailable_reason, evaluation_contract_version,
      matched, match_score, reason_code, evidence_json
    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
  `)
  let evalRows = 0
  let unavailRows = 0
  for (const row of matrix) {
    const matched = row.evaluable === 1 && row.strategy_hit === 1 ? 1 : 0
    if (row.evaluability_status === 'EVALUABLE' && row.evaluable === 1) evalRows += 1
    else if (row.evaluable === 0) unavailRows += 1
    const evidenceObj: Record<string, unknown> = { seeded: true }
    if (input.labelerMode === 'v4_relabeled' && row.strategy_id === STRATEGY_0193_ID) {
      evidenceObj.neutral_relabel = {
        from_labeler: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
        to_labeler: STRATEGY_FORMAL_LABELER_VERSION,
        run_id: `relabel-${signalDate}`,
      }
    }
    insDec.run(
      `dec:${signalDate}:${row.symbol}:${row.strategy_id}:${row.strategy_version}`,
      signalDate,
      row.symbol,
      row.strategy_id,
      row.strategy_version,
      row.strategy_status,
      row.alpha_bucket,
      row.evaluable,
      row.evaluability_status,
      row.unavailable_reason,
      'strategy-evaluation-v2',
      matched,
      matched ? row.match_strength : null,
      row.evaluable !== 1 ? `strategy_spec_unavailable:${row.unavailable_reason ?? row.evaluability_status}` : matched ? 'strategy_spec_matched' : 'strategy_spec_no_match',
      JSON.stringify(evidenceObj),
    )
  }

  await materializeStrategyDecisionDailyStats(learningDb, signalDate, { canonicalProducerRunId: producerRunId })

  learningSql.prepare(`
    INSERT OR REPLACE INTO strategy_evidence_rebuild_runs_v5 (
      signal_date, status, candidate_count, strategy_count, decision_rows,
      evaluable_rows, unavailable_rows, matrix_rows, labeler_version,
      evaluation_contract_version, source_checksum, producer_run_id,
      source_reference_contract_version, production_policy_id,
      production_policy_knowledge_cutoff_date, production_policy_checksum,
      production_policy_source_contract, blocker_reason, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'strategy-evaluation-v2', ?, ?, ?, ?, ?, ?, ?, NULL, ?)
  `).run(
    signalDate,
    input.rebuildStatus,
    references.length,
    specs.length,
    matrix.length,
    evalRows,
    unavailRows,
    matrix.length,
    STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION,
    registryChecksum,
    producerRunId,
    SELECTION_REFERENCE_CONTRACT_VERSION,
    input.policyState.policy_id,
    input.policyState.knowledge_cutoff_date,
    input.policyChecksum,
    'persisted_strategy_production_policy_v1',
    `${signalDate}T14:00:00Z`,
  )

  return { producerRunId, registryChecksum, expectedCells: matrix.length }
}

function enableDecisionLogRetentionGate(opsSql: DatabaseSync) {
  opsSql.prepare(`
    INSERT OR REPLACE INTO data_retention_policies (
      policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days, archive_store,
      action, hard_reference_protected, version, status, approved_reason
    ) VALUES ('learning_lineage_v1', 'learning', 'strategy_decision_log', 120, 3650, 'r2', 'archive_delete', 1, 2, 'active', 'test')
  `).run()
  opsSql.prepare(`
    UPDATE data_retention_dataset_gates
       SET hot_retention_days = 45, hot_window_unit = 'days', action = 'archive_delete', status = 'active'
     WHERE policy_id = 'learning_lineage_v1' AND dataset_id = 'strategy_decision_log'
  `).run()
}

test('1. Relabel 5-trading-day floor guard: rejects <5 sessions (accounting for holidays), allows >=5, and fails closed when floor unreadable', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  const learningDb = createD1FromSqlite(learningSql)
  const marketDb = createD1FromSqlite(marketSql)

  // Fail closed when floor marker is missing (table exists, 0 rows)
  const missingMarker = await checkNeutralRelabelReleasedFloorGuard(learningDb, marketDb, '2026-11-18')
  assert.equal(missingMarker.ok, false)
  assert.equal(missingMarker.kind, 'floor_unavailable')
  assert.match(missingMarker.reason, /^neutral_relabel_released_floor_unavailable:2026-11-18:floor_marker_missing/)
  assert.equal(isDeterministicNeutralRelabelAbort(missingMarker.reason), true)

  // Fail closed when learning_retention_releases_v1 table does not exist
  const emptySql = new DatabaseSync(':memory:')
  const missingTable = await checkNeutralRelabelReleasedFloorGuard(createD1FromSqlite(emptySql), marketDb, '2026-11-18')
  assert.equal(missingTable.ok, false)
  assert.equal(missingTable.kind, 'floor_unavailable')
  assert.match(missingTable.reason, /^neutral_relabel_released_floor_unavailable:2026-11-18:receipts_table_missing/)
  emptySql.close()

  // Fail closed when DB query throws
  const brokenDb = {
    prepare() {
      return {
        bind() { return this },
        async first() { throw new Error('simulated_d1_error') },
        async all() { throw new Error('simulated_d1_error') },
      }
    },
  } as unknown as D1Database
  const readFailed = await checkNeutralRelabelReleasedFloorGuard(brokenDb, marketDb, '2026-11-18')
  assert.equal(readFailed.ok, false)
  assert.equal(readFailed.kind, 'floor_unavailable')
  assert.match(readFailed.reason, /^neutral_relabel_released_floor_unavailable:2026-11-18:simulated_d1_error/)

  // Seed floor at 2026-11-10 and trading sessions (with 2026-11-12 omitted to simulate a holiday)
  await learningDb.batch([
    raiseReleasedDateFloorStatement(learningDb, '2026-11-10', { checksum: 'sha256:' + 'a'.repeat(64), rowCount: 10 }),
  ])
  seedTradingSessions(marketSql, [
    '2026-11-09',
    '2026-11-10', // 1
    '2026-11-11', // 2
    // 2026-11-12 holiday!
    '2026-11-13', // 3
    '2026-11-16', // 4
    '2026-11-17', // 5
    '2026-11-18', // 6
  ])

  // Below floor (< 2026-11-10)
  const below = await checkNeutralRelabelReleasedFloorGuard(learningDb, marketDb, '2026-11-09')
  assert.equal(below.ok, false)
  assert.equal(below.kind, 'below_floor')
  assert.match(below.reason, /^neutral_relabel_date_below_released_floor:2026-11-09:floor=2026-11-10/)

  // 1 trading day above floor (11/11 incident scenario) -> rejected!
  const tooClose1 = await checkNeutralRelabelReleasedFloorGuard(learningDb, marketDb, '2026-11-11')
  assert.equal(tooClose1.ok, false)
  assert.equal(tooClose1.kind, 'too_close_to_floor')
  assert.equal(tooClose1.tradingDaysAboveFloor, 1)
  assert.match(
    tooClose1.reason,
    new RegExp(`^neutral_relabel_too_close_to_released_floor:2026-11-11:floor=2026-11-10:trading_days=1:min_required=${NEUTRAL_RELABEL_MIN_TRADING_DAYS_ABOVE_FLOOR}$`),
  )
  assert.equal(isDeterministicNeutralRelabelAbort(tooClose1.reason), true)

  // 4 trading days above floor (holiday on 11/12 means 11/17 only has 4 sessions in [11/10, 11/17)) -> rejected!
  const tooClose4 = await checkNeutralRelabelReleasedFloorGuard(learningDb, marketDb, '2026-11-17')
  assert.equal(tooClose4.ok, false)
  assert.equal(tooClose4.kind, 'too_close_to_floor')
  assert.equal(tooClose4.tradingDaysAboveFloor, 4)

  // 5 trading days above floor ([11/10, 11/11, 11/13, 11/16, 11/17] before 11/18) -> allowed!
  const ok5 = await checkNeutralRelabelReleasedFloorGuard(learningDb, marketDb, '2026-11-18')
  assert.equal(ok5.ok, true)
  assert.equal(ok5.floor, '2026-11-10')
  assert.equal(ok5.tradingDaysAboveFloor, 5)

  // Market sessions query failure -> fail closed!
  const marketFailed = await checkNeutralRelabelReleasedFloorGuard(learningDb, brokenDb, '2026-11-18')
  assert.equal(marketFailed.ok, false)
  assert.equal(marketFailed.kind, 'floor_unavailable')
  assert.match(marketFailed.reason, /^neutral_relabel_released_floor_buffer_unavailable:2026-11-18:floor=2026-11-10:/)

  learningSql.close()
  marketSql.close()
})

test('2. Relabel re-reads live released floor right before write and aborts cleanly with 0 D1 mutations if floor moved mid-flight', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')

  seedTradingSessions(marketSql, [
    '2026-11-06', '2026-11-09', '2026-11-10', '2026-11-11',
    '2026-11-12', '2026-11-13', '2026-11-16', '2026-11-17', '2026-11-18',
  ])
  await learningDb.batch([
    raiseReleasedDateFloorStatement(learningDb, '2026-11-06', { checksum: 'sha256:' + '1'.repeat(64), rowCount: 1 }),
  ])

  let raceTriggered = false
  const { bucket } = createMemoryR2(undefined, async (key) => {
    if (!raceTriggered && key.includes('2026-11-18')) {
      raceTriggered = true
      // Concurrent retention drain advances floor from 2026-11-06 to 2026-11-16 mid-flight!
      await learningDb.batch([
        raiseReleasedDateFloorStatement(learningDb, '2026-11-16', { checksum: 'sha256:' + '2'.repeat(64), rowCount: 5 }),
      ])
    }
  })

  await seedFullDay({
    signalDate: '2026-11-18',
    learningSql,
    opsSql,
    coreSql,
    r2Bucket: bucket,
    specs,
    strategyWeights,
    policyState,
    policyChecksum,
    labelerMode: 'v3_neutral',
    rebuildStatus: 'success',
  })

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    KV: createMemoryKv({ 'market:regime:latest': JSON.stringify({ regime: 'bull', date: '2026-11-18' }) }),
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const report = await runStrategyNeutralRelabelForDate(env, { signalDate: '2026-11-18', dryRun: false })
  assert.equal(raceTriggered, true)
  assert.equal(report.ok, false)
  assert.equal(report.aborted, true)
  assert.match(String(report.abort_reason), /^neutral_relabel_too_close_to_released_floor:2026-11-18:floor=2026-11-16:trading_days=2:min_required=5$/)

  // Verify ZERO mutations occurred in learning DB (matrix still v3, rebuild ledger still success)
  const runHeader = learningSql.prepare(`SELECT labeler_version FROM strategy_label_matrix_runs_v4 WHERE signal_date='2026-11-18'`).get() as any
  assert.equal(runHeader.labeler_version, STRATEGY_FORMAL_LABELER_PRIOR_VERSION)
  const rebuildRow = learningSql.prepare(`SELECT status FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date='2026-11-18'`).get() as any
  assert.equal(rebuildRow.status, 'success')

  // Admin write route also blocks HTTP 400 and sends 0 queue messages for too-close date
  const queued: unknown[] = []
  const routeRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: 'Bearer test-service-token',
      'X-Confirm-Strategy-Learning': 'true',
    },
    body: JSON.stringify({ signal_dates: ['2026-11-18'], dry_run: false }),
  }, {
    ...env,
    STOCKVISION_AUTH_TOKEN: 'test-service-token',
    __TEST_NOW_MS: Date.parse('2026-12-29T04:00:00Z'), // TW 12:00 (outside freeze window)
    UPDATE_QUEUE: { async sendBatch(items: unknown[]) { queued.push(...items) } },
  } as any)
  assert.equal(routeRes.status, 400)
  const routeBody = await routeRes.json() as any
  assert.equal(routeBody.success, false)
  assert.match(String(routeBody.error), /^neutral_relabel_too_close_to_released_floor:2026-11-18/)
  assert.equal(queued.length, 0)

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('3. End-to-end 11/11 recurrence prevention (relabel -> drain tries to advance past pending -> held & logged -> V5 rebuild succeeds -> drain releases)', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')

  seedTradingSessions(marketSql, [
    '2026-11-02', '2026-11-03', '2026-11-04', '2026-11-05', '2026-11-06',
    '2026-11-09', '2026-11-10', '2026-11-11', '2026-11-12', '2026-11-13',
  ])
  await learningDb.batch([
    raiseReleasedDateFloorStatement(learningDb, '2026-11-02', { checksum: 'sha256:' + 'a'.repeat(64), rowCount: 1 }),
  ])

  const day10 = await seedFullDay({
    signalDate: '2026-11-10',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })
  const day11 = await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v3_neutral', rebuildStatus: 'success',
  })
  const day12 = await seedFullDay({
    signalDate: '2026-11-12',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    KV: createMemoryKv({ 'market:regime:latest': JSON.stringify({ regime: 'bull', date: '2026-11-11' }) }),
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  // Step A: Relabel 2026-11-11 while floor=2026-11-02 (7 trading days >= 5) -> succeeds and sets rebuild_runs_v5='pending'
  const relabelReport = await runStrategyNeutralRelabelForDate(env, { signalDate: '2026-11-11', dryRun: false })
  assert.equal(relabelReport.ok, true)
  assert.equal(relabelReport.persisted?.rebuild_v5_marked_pending, true)
  assert.equal(
    (learningSql.prepare(`SELECT status FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date='2026-11-11'`).get() as any).status,
    'pending',
  )

  // Verify EXPLAIN QUERY PLAN for unclosed rebuild hold uses PRIMARY KEY range index (no table SCAN, no temp B-tree)
  const plan = learningSql.prepare(`
    EXPLAIN QUERY PLAN
    SELECT signal_date, status, updated_at
      FROM strategy_evidence_rebuild_runs_v5
     WHERE signal_date >= ? AND signal_date < ?
       AND (status IS NULL OR status != 'success')
     ORDER BY signal_date ASC
  `).all('2026-11-02', '2026-11-13') as Array<{ detail: string }>
  assert.ok(
    plan.some((p) => /SEARCH strategy_evidence_rebuild_runs_v5 USING INDEX sqlite_autoindex_strategy_evidence_rebuild_runs_v5_1/i.test(p.detail)),
    `expected PK index range search plan, got: ${JSON.stringify(plan)}`,
  )
  assert.ok(
    !plan.some((p) => /\bSCAN\b|USE TEMP B-TREE/i.test(p.detail)),
    `unexpected table scan or temp sort in plan: ${JSON.stringify(plan)}`,
  )

  // Step B: Retention drain runs on 2026-12-28 (45d cutoff = 2026-11-13 > 2026-11-11)!
  // Must drain 2026-11-10 at most up to floor 2026-11-11, NEVER delete 2026-11-11 or push floor past 2026-11-11!
  const drainPass1 = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(drainPass1.status, 'success')
  assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-11')
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-10'`).get() as any).n,
    0,
    '2026-11-10 (< 2026-11-11) should drain cleanly',
  )
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-11'`).get() as any).n,
    day11.expectedCells,
    '2026-11-11 (pending rebuild) MUST remain hot in strategy_decision_log',
  )
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-12'`).get() as any).n,
    day12.expectedCells,
    '2026-11-12 (>= pending hold) MUST remain hot in strategy_decision_log',
  )
  const dsResult = drainPass1.policies[0].datasets[0]
  assert.equal(dsResult.status, 'skipped')
  assert.equal(dsResult.cutoff_date, '2026-11-11')
  assert.equal(dsResult.requested_cutoff_date, '2026-11-13')
  assert.deepEqual(dsResult.held_for_pending_rebuild_dates, ['2026-11-11'])
  assert.equal(dsResult.backlog_remaining, true)
  const summaryPass1 = summarizeRetentionHotWindowDrain(drainPass1)
  assert.match(summaryPass1, /held_rebuild=2026-11-11\(pending,2td,est=66-96MB\)/)

  // Verify durable OPS ledger recorded the skip & reason
  const opsItems = opsSql.prepare(`
    SELECT status, backlog_remaining, last_error, evidence_json
      FROM data_retention_run_items
     WHERE dataset_id='hot-drain:strategy_decision_log'
     ORDER BY completed_at DESC
  `).all() as Array<{ status: string; backlog_remaining: number; last_error: string | null; evidence_json: string }>
  assert.ok(opsItems.some((item) => {
    const ev = JSON.parse(item.evidence_json)
    return item.status === 'skipped'
      && item.backlog_remaining === 1
      && ev.reason === 'held_for_pending_rebuild'
      && ev.requested_cutoff_date === '2026-11-13'
      && ev.cutoff_date === '2026-11-11'
      && Array.isArray(ev.held_for_pending_rebuild_dates)
      && ev.held_for_pending_rebuild_dates[0] === '2026-11-11'
  }), `expected held_for_pending_rebuild item in OPS ledger: ${JSON.stringify(opsItems)}`)

  // Step C: V5 rebuild runs -> 2026-11-11 is still hot (>= floor 2026-11-11), so rebuild succeeds!
  const canonicalRunIds = {
    '2026-11-10': day10.producerRunId,
    '2026-11-11': day11.producerRunId,
    '2026-11-12': day12.producerRunId,
  }
  const rebuilt = await rebuildHistoricalStrategyEvidenceV5(learningDb, {
    asOfDate: '2026-12-28',
    maxDates: 5,
    skipEnsure: true,
    identityDb: createD1FromSqlite(coreSql),
    resolveCanonicalScreenerRunIds: async () => canonicalRunIds,
    resolveHistoricalRegime: async () => 'bull',
  })
  assert.equal(rebuilt.attemptedDates, 1)
  assert.equal(rebuilt.successfulDates, 1)
  assert.equal(
    (learningSql.prepare(`SELECT status FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date='2026-11-11'`).get() as any).status,
    'success',
  )

  // Step D: Retention drain runs again -> 2026-11-11 is now 'success', so drain releases 11/11 and 11/12 and raises floor to 2026-11-13!
  const drainPass2 = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(drainPass2.status, 'success')
  assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-13')
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date IN ('2026-11-11','2026-11-12')`).get() as any).n,
    0,
  )

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('4. Pre-delete race guard: if a date becomes pending mid-drain, drain aborts before delete/floor-raise and keeps rows hot', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')

  let raceFired = false
  const { bucket } = createMemoryR2(async (key) => {
    if (!raceFired && key.includes('retention_learning_lineage_v1_strategy_decision_log')) {
      raceFired = true
      learningSql.prepare(`UPDATE strategy_evidence_rebuild_runs_v5 SET status='pending' WHERE signal_date='2026-11-11'`).run()
    }
  })

  const day11 = await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: createD1FromSqlite(marketSql),
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drain = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 1,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(raceFired, true)
  assert.equal(drain.status, 'error')
  assert.match(String(drain.policies[0].error), /retention_hot_drain_pending_rebuild_hold_appeared:2026-11-11:2026-11-13/)
  assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), null)
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-11'`).get() as any).n,
    day11.expectedCells,
  )

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('5. Closure check does NOT relax: pending date past released floor reports explicit Chinese + floor diagnostic; already-released pending does not wedge later drains', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')

  // Restrict frontier test dates to just 11/11 and 11/16
  seedTradingSessions(marketSql, ['2026-11-11', '2026-11-16'])
  await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'pending',
  })
  await seedFullDay({
    signalDate: '2026-11-16',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'pending',
  })
  await learningDb.batch([
    raiseReleasedDateFloorStatement(learningDb, '2026-11-13', { checksum: 'sha256:' + 'b'.repeat(64), rowCount: 6 }),
  ])

  const audit = await auditFormalStrategyEvidenceFrontier(learningDb, opsDb, marketDb, '2026-11-16')
  assert.deepEqual(audit.readyDates, [])
  assert.equal(audit.backlog.length, 2)
  assert.deepEqual(audit.backlog[0], {
    date: '2026-11-11',
    blockers: ['formal_ledger_pending_past_released_floor(已過放行界線，無法自動補建;floor=2026-11-13)'],
  })
  assert.deepEqual(audit.backlog[1], {
    date: '2026-11-16',
    blockers: ['formal_ledger_not_closed'],
  })

  // Already-released 2026-11-11 (< floor 2026-11-13) does NOT wedge draining of 2026-11-13..2026-11-15,
  // while still-hot 2026-11-16 (>= floor 2026-11-13) DOES hold cutoffs > 2026-11-16!
  const holdAt15 = await loadPendingStrategyEvidenceRebuildHold(learningDb, '2026-11-15')
  assert.equal(holdAt15.currentFloor, '2026-11-13')
  assert.deepEqual(holdAt15.pendingDates, [])
  assert.equal(holdAt15.holdDate, null)

  const holdAt20 = await loadPendingStrategyEvidenceRebuildHold(learningDb, '2026-11-20')
  assert.deepEqual(holdAt20.pendingDates, ['2026-11-16'])
  assert.equal(holdAt20.holdDate, '2026-11-16')

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('6. Proposal-only 2026-11-11 recovery verifier: strictly read-only, verifies R2 cold archive + hot matrix/stats parity, closes & rolls back cleanly, fails closed on mismatch, and is unwired in prod', async () => {
  // Static check: proposal helper MUST NOT be imported by any live Worker route, orchestrator, or entrypoint!
  const liveFiles = [
    '../index.ts',
    './updateOrchestrator.ts',
    './strategyLearning.ts',
    './eveningChainEvidenceClosure.ts',
    './strategyNeutralRelabel.ts',
    './retentionHotWindowDrain.ts',
    '../routes/adminWriteRoutes.ts',
    '../routes/adminTriggerRoutes.ts',
  ]
  for (const rel of liveFiles) {
    const src = readFileSync(new URL(rel, import.meta.url), 'utf8')
    assert.doesNotMatch(
      src,
      /strategyEvidenceReleasedPendingRecovery/,
      `${rel} must NEVER import proposal-only 2026-11-11 recovery helper`,
    )
  }

  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket, objects } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-11'])

  // Seed 2026-11-11 as relabeled v4, archive it via real retention drain so R2 archive + SHA-256 + receipt are 100% genuine,
  // then set rebuild ledger to 'pending' to reproduce the exact prod 2026-11-11 state.
  await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drained = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(drained.status, 'success')
  assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-13')
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-11'`).get() as any).n,
    0,
  )

  // Reproduce 2026-11-11 stuck in 'pending' after released floor moved to 2026-11-13
  learningSql.prepare(`
    UPDATE strategy_evidence_rebuild_runs_v5
       SET status = 'pending', blocker_reason = NULL, updated_at = '2026-12-27T06:00:00Z'
     WHERE signal_date = '2026-11-11'
  `).run()

  // Before recovery: formal closure audit is RED with explicit released-floor diagnostic
  const beforeAudit = await auditFormalStrategyEvidenceFrontier(learningDb, opsDb, marketDb, '2026-11-11')
  assert.deepEqual(beforeAudit.readyDates, [])
  assert.equal(beforeAudit.backlog.length, 1)
  assert.match(beforeAudit.backlog[0].blockers[0], /已過放行界線，無法自動補建/)

  // Run proposal verifier under STRICT read-only D1 wrappers -> proves 0 writes!
  const roStats = createReadOnlyAuditStats()
  const roEnv = {
    ...env,
    LEARNING_DB: createReadOnlyD1Database(learningDb, roStats),
    OPS_DB: createReadOnlyD1Database(opsDb, roStats),
  } as unknown as Bindings
  const auditRes = await auditReleasedPendingEvidenceClosure(roEnv, { signalDate: '2026-11-11' })
  assert.equal(roStats.d1BlockedWrites, 0)
  assert.ok(roStats.d1SelectQueries > 0)
  assert.equal(auditRes.ok, true, `expected ok audit, got: ${auditRes.abort_reason}`)
  assert.equal(auditRes.read_only, true)
  assert.equal(auditRes.checks.date_past_released_floor, true)
  assert.equal(auditRes.checks.ledger_row_pending, true)
  assert.equal(auditRes.checks.matrix_and_references_complete, true)
  assert.equal(auditRes.checks.archived_decision_log_parity_ok, true)
  assert.equal(auditRes.checks.archived_s0193_relabel_stamp_ok, true)
  assert.equal(auditRes.checks.daily_stats_parity_ok, true)
  assert.equal(auditRes.checks.production_policy_lineage_ok, true)
  assert.equal(auditRes.checks.archived_artifact_ids.length, 1)
  assert.ok(auditRes.closure_plan)
  assert.ok(auditRes.rollback_plan)
  assert.equal(auditRes.closure_plan.affected_rows, 1)
  assert.equal(auditRes.closure_plan.target_table, 'strategy_evidence_rebuild_runs_v5')
  assert.equal(auditRes.closure_plan.set.status, 'success')

  // Still untouched in D1!
  assert.equal(
    (learningSql.prepare(`SELECT status FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date='2026-11-11'`).get() as any).status,
    'pending',
  )

  // Verify proposal doc version names & rollback requirements (F2/F3 regression guard)
  const proposalDoc = readFileSync(
    new URL('../../../docs/operations/card-1036-20261111-evidence-recovery-proposal.md', import.meta.url),
    'utf8',
  )
  assert.doesNotMatch(proposalDoc, /strategy-decision-log-pit-reconstruction-v6/)
  assert.match(proposalDoc, /strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1/)
  assert.doesNotMatch(proposalDoc, /strategy-labeler-v4(?!-neutral-sentiment-v1)/)
  assert.match(proposalDoc, /strategy-labeler-v4-neutral-sentiment-v1/)
  assert.match(proposalDoc, /目前沒有工具，要另外開卡/)
  assert.match(proposalDoc, /pg_mirror_activate\.py mark-dirty --table strategy_evidence_rebuild_runs_v5 --execute/)

  // Simulate M1-c applying the 1-row closure plan with CAS updated_at guard after Wei's explicit approval
  assert.equal(auditRes.closure_plan.where.expected_updated_at, '2026-12-27T06:00:00Z')
  assert.equal(auditRes.rollback_plan.where.expected_status, 'success')
  assert.equal(auditRes.rollback_plan.snapshot_columns.length, REBUILD_LEDGER_SNAPSHOT_COLUMNS.length)
  const c = auditRes.closure_plan.set
  const upd = learningSql.prepare(`
    UPDATE strategy_evidence_rebuild_runs_v5
       SET status = ?, candidate_count = ?, strategy_count = ?, decision_rows = ?,
           evaluable_rows = ?, unavailable_rows = ?, matrix_rows = ?, source_checksum = ?,
           labeler_version = ?, evaluation_contract_version = ?, producer_run_id = ?,
           source_reference_contract_version = ?, production_policy_id = ?,
           production_policy_knowledge_cutoff_date = ?, production_policy_checksum = ?,
           production_policy_source_contract = ?, blocker_reason = ?, updated_at = CURRENT_TIMESTAMP
     WHERE signal_date = ? AND status = ? AND updated_at = ?
  `).run(
    c.status, c.candidate_count, c.strategy_count, c.decision_rows,
    c.evaluable_rows, c.unavailable_rows, c.matrix_rows, c.source_checksum,
    c.labeler_version, c.evaluation_contract_version, c.producer_run_id,
    c.source_reference_contract_version, c.production_policy_id,
    c.production_policy_knowledge_cutoff_date, c.production_policy_checksum,
    c.production_policy_source_contract, c.blocker_reason,
    auditRes.closure_plan.where.signal_date,
    auditRes.closure_plan.where.expected_status,
    auditRes.closure_plan.where.expected_updated_at,
  )
  assert.equal(Number(upd.changes), 1)
  const appliedUpdatedAt = (learningSql.prepare(
    `SELECT updated_at FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date='2026-11-11'`,
  ).get() as any).updated_at as string
  assert.ok(appliedUpdatedAt && appliedUpdatedAt !== '2026-12-27T06:00:00Z')

  // After applying 1-row closure plan: formal frontier audit is GREEN!
  const afterAudit = await auditFormalStrategyEvidenceFrontier(learningDb, opsDb, marketDb, '2026-11-11')
  assert.deepEqual(afterAudit.backlog, [])
  assert.deepEqual(afterAudit.readyDates, ['2026-11-11'])

  // Simulate rollback plan with CAS guard: mismatched updated_at affects 0 rows; exact applied updated_at restores 1 row
  const rb = auditRes.rollback_plan.restore_fields
  const staleRb = learningSql.prepare(`
    UPDATE strategy_evidence_rebuild_runs_v5
       SET status = ?
     WHERE signal_date = ? AND status = ? AND updated_at = ?
  `).run(rb.status, auditRes.rollback_plan.where.signal_date, auditRes.rollback_plan.where.expected_status, '1999-01-01T00:00:00Z')
  assert.equal(Number(staleRb.changes), 0, 'CAS rollback must refuse mismatched updated_at')

  const okRb = learningSql.prepare(`
    UPDATE strategy_evidence_rebuild_runs_v5
       SET status = ?, candidate_count = ?, strategy_count = ?, decision_rows = ?,
           evaluable_rows = ?, unavailable_rows = ?, matrix_rows = ?, labeler_version = ?,
           evaluation_contract_version = ?, source_checksum = ?, producer_run_id = ?,
           source_reference_contract_version = ?, production_policy_id = ?,
           production_policy_knowledge_cutoff_date = ?, production_policy_checksum = ?,
           production_policy_source_contract = ?, blocker_reason = ?, updated_at = ?
     WHERE signal_date = ? AND status = ? AND updated_at = ?
  `).run(
    rb.status, rb.candidate_count, rb.strategy_count, rb.decision_rows,
    rb.evaluable_rows, rb.unavailable_rows, rb.matrix_rows, rb.labeler_version,
    rb.evaluation_contract_version, rb.source_checksum, rb.producer_run_id,
    rb.source_reference_contract_version, rb.production_policy_id,
    rb.production_policy_knowledge_cutoff_date, rb.production_policy_checksum,
    rb.production_policy_source_contract, rb.blocker_reason, rb.updated_at,
    auditRes.rollback_plan.where.signal_date,
    auditRes.rollback_plan.where.expected_status,
    appliedUpdatedAt,
  )
  assert.equal(Number(okRb.changes), 1)
  const restoredRow = learningSql.prepare(`
    SELECT signal_date, status, candidate_count, strategy_count, decision_rows,
           evaluable_rows, unavailable_rows, matrix_rows, labeler_version,
           evaluation_contract_version, source_checksum, producer_run_id,
           source_reference_contract_version, production_policy_id,
           production_policy_knowledge_cutoff_date, production_policy_checksum,
           production_policy_source_contract, blocker_reason, updated_at
      FROM strategy_evidence_rebuild_runs_v5
     WHERE signal_date = '2026-11-11'
  `).get() as RebuildLedgerRowSnapshot
  assert.equal(await sha256Text(serializeRebuildLedgerRowSnapshot(restoredRow)), auditRes.rollback_plan.pre_change_row_sha256)
  // Also prove serializeRebuildLedgerRowSnapshot produces the same hash even when input object keys come from SELECT * in physical table order
  const selectStarRow = learningSql.prepare(
    `SELECT * FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date = '2026-11-11'`,
  ).get() as RebuildLedgerRowSnapshot
  assert.equal(await sha256Text(serializeRebuildLedgerRowSnapshot(selectStarRow)), auditRes.rollback_plan.pre_change_row_sha256)

  // Negative fail-closed tests:
  // (a) Daily stats drift -> fails closed
  learningSql.prepare(`UPDATE strategy_learning_daily_stats SET matched = matched + 1 WHERE date='2026-11-11' AND strategy_id=?`)
    .run(STRATEGY_0193_ID)
  const driftRes = await auditReleasedPendingEvidenceClosure(roEnv, { signalDate: '2026-11-11' })
  assert.equal(driftRes.ok, false)
  assert.equal(driftRes.closure_plan, null)
  assert.match(String(driftRes.abort_reason), /^released_pending_recovery_daily_stats_mismatch:/)
  learningSql.prepare(`UPDATE strategy_learning_daily_stats SET matched = matched - 1 WHERE date='2026-11-11' AND strategy_id=?`)
    .run(STRATEGY_0193_ID)

  // (b) Matrix cell disagrees with archived decision log (e.g., archive was pre-relabel v3) -> fails closed
  learningSql.prepare(`
    UPDATE strategy_label_matrix_v4 SET strategy_hit = CASE WHEN strategy_hit = 1 THEN 0 ELSE 1 END
     WHERE signal_date='2026-11-11' AND symbol='2330' AND strategy_id=?
  `).run(STRATEGY_0193_ID)
  const mismatchRes = await auditReleasedPendingEvidenceClosure(roEnv, { signalDate: '2026-11-11' })
  assert.equal(mismatchRes.ok, false)
  assert.equal(mismatchRes.closure_plan, null)
  assert.match(String(mismatchRes.abort_reason), /^released_pending_recovery_archive_parity_failed:/)
  learningSql.prepare(`
    UPDATE strategy_label_matrix_v4 SET strategy_hit = CASE WHEN strategy_hit = 1 THEN 0 ELSE 1 END
     WHERE signal_date='2026-11-11' AND symbol='2330' AND strategy_id=?
  `).run(STRATEGY_0193_ID)

  // (c) Tampered R2 archive object (checksum mismatch) -> fails closed
  const archiveKey = [...objects.keys()].find((k) => k.includes('retention_learning_lineage_v1_strategy_decision_log'))!
  const originalArchive = objects.get(archiveKey)!
  objects.set(archiveKey, originalArchive.replace('2330', '9999'))
  const tamperedRes = await auditReleasedPendingEvidenceClosure(roEnv, { signalDate: '2026-11-11' })
  assert.equal(tamperedRes.ok, false)
  assert.equal(tamperedRes.closure_plan, null)
  assert.match(String(tamperedRes.abort_reason), /^released_pending_recovery_cold_archive_read_failed:retention_learning_checksum_mismatch/)
  objects.set(archiveKey, originalArchive)

  // (d) Date still hot (>= released floor) -> fails closed
  const hotRes = await auditReleasedPendingEvidenceClosure(roEnv, { signalDate: '2026-11-16' })
  assert.equal(hotRes.ok, false)
  assert.equal(hotRes.closure_plan, null)
  assert.match(String(hotRes.abort_reason), /^released_pending_recovery_date_still_hot:2026-11-16:floor=2026-11-13/)

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('7a. F1: failed rebuild status holds retention drain (never deletes or advances floor) and reports past-floor closure diagnostic', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-10', '2026-11-11', '2026-11-12', '2026-11-13'])

  const day10 = await seedFullDay({
    signalDate: '2026-11-10',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })
  const day11 = await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'failed',
  })

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drain = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-11')
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-10'`).get() as any).n,
    0,
  )
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-11'`).get() as any).n,
    day11.expectedCells,
    '2026-11-11 (failed rebuild) MUST remain hot in strategy_decision_log',
  )
  assert.equal(day10.expectedCells > 0, true)
  assert.equal(drain.policies[0].datasets[0].cutoff_date, '2026-11-11')

  await learningDb.batch([
    raiseReleasedDateFloorStatement(learningDb, '2026-11-13', { checksum: 'sha256:' + 'c'.repeat(64), rowCount: 6 }),
  ])
  const audit = await auditFormalStrategyEvidenceFrontier(learningDb, opsDb, marketDb, '2026-11-11')
  assert.deepEqual(audit.readyDates, ['2026-11-10'])
  const day11Backlog = audit.backlog.find((b) => b.date === '2026-11-11')
  assert.ok(day11Backlog)
  assert.match(day11Backlog.blockers[0], /formal_ledger_failed_past_released_floor\(已過放行界線，無法自動補建;floor=2026-11-13\)/)

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('7b. F1: blocked rebuild status holds retention drain (never deletes or advances floor) and reports past-floor closure diagnostic', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-10', '2026-11-11', '2026-11-12', '2026-11-13'])

  await seedFullDay({
    signalDate: '2026-11-10',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })
  const day11 = await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'blocked',
  })

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drain = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-11')
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-11'`).get() as any).n,
    day11.expectedCells,
    '2026-11-11 (blocked rebuild) MUST remain hot in strategy_decision_log',
  )
  assert.equal(drain.policies[0].datasets[0].cutoff_date, '2026-11-11')

  await learningDb.batch([
    raiseReleasedDateFloorStatement(learningDb, '2026-11-13', { checksum: 'sha256:' + 'd'.repeat(64), rowCount: 6 }),
  ])
  const audit = await auditFormalStrategyEvidenceFrontier(learningDb, opsDb, marketDb, '2026-11-11')
  const day11Backlog = audit.backlog.find((b) => b.date === '2026-11-11')
  assert.ok(day11Backlog)
  assert.match(day11Backlog.blockers[0], /formal_ledger_blocked_past_released_floor\(已過放行界線，無法自動補建;floor=2026-11-13\)/)

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('7c. SA Decision: any unrecognized non-success rebuild status also holds drain (only success releases)', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-11', '2026-11-12', '2026-11-13'])

  const day11 = await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'pending',
  })
  // Simulate an unseen future status (e.g. 'stalled_v2') via PRAGMA ignore_check_constraints
  learningSql.exec('PRAGMA ignore_check_constraints = ON')
  learningSql.prepare(`UPDATE strategy_evidence_rebuild_runs_v5 SET status='stalled_v2' WHERE signal_date='2026-11-11'`).run()
  learningSql.exec('PRAGMA ignore_check_constraints = OFF')

  const hold = await loadPendingStrategyEvidenceRebuildHold(learningDb, '2026-11-13')
  assert.equal(hold.holdDate, '2026-11-11')
  assert.equal(hold.holdStatus, 'stalled_v2')
  assert.deepEqual(hold.pendingDates, ['2026-11-11'])

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drain = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 2,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-11'`).get() as any).n,
    day11.expectedCells,
    'unrecognized non-success status MUST hold drain',
  )
  assert.match(summarizeRetentionHotWindowDrain(drain), /held_rebuild=2026-11-11\(stalled_v2,2td,est=66-96MB\)/)

  await learningDb.batch([
    raiseReleasedDateFloorStatement(learningDb, '2026-11-13', { checksum: 'sha256:' + 'e'.repeat(64), rowCount: 6 }),
  ])
  const audit = await auditFormalStrategyEvidenceFrontier(learningDb, opsDb, marketDb, '2026-11-11')
  assert.match(
    audit.backlog[0].blockers[0],
    /formal_ledger_stalled_v2_past_released_floor\(已過放行界線，無法自動補建;floor=2026-11-13\)/,
  )

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('8. SA Decision: holding same date >3 trading days never auto-releases, alerts with date/status/days/est capacity, and marks run non-success', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  // 4 trading sessions in [2026-11-09, 2026-11-13): 11/09, 11/10, 11/11, 11/12
  seedTradingSessions(marketSql, ['2026-11-09', '2026-11-10', '2026-11-11', '2026-11-12', '2026-11-13'])

  const day09 = await seedFullDay({
    signalDate: '2026-11-09',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'failed',
  })

  // Capture Discord operator alerts without real network I/O
  const alertPayloads: string[] = []
  const kvStore = new Map<string, string>()
  const kv = {
    async get(key: string) { return kvStore.get(key) ?? null },
    async put(key: string, value: string) { kvStore.set(key, value) },
    async delete(key: string) { kvStore.delete(key) },
  }
  const origFetch = globalThis.fetch
  globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
    const body = typeof init?.body === 'string' ? init.body : ''
    try {
      const parsed = JSON.parse(body)
      alertPayloads.push(String(parsed.content ?? body))
    } catch {
      alertPayloads.push(body)
    }
    return new Response(JSON.stringify({ ok: true }), { status: 200 })
  }) as typeof fetch

  try {
    const env = {
      DB: createD1FromSqlite(coreSql),
      LEARNING_DB: learningDb,
      OPS_DB: opsDb,
      MARKET_DB: marketDb,
      ARTIFACTS: bucket,
      KV: kv,
      DISCORD_WEBHOOK_URL: 'https://discord.test/webhook-card1036',
      MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
    } as unknown as Bindings

    // Day 3: businessDate 2026-12-27 -> cutoff 2026-11-12 -> 3 trading days held (11/09, 11/10, 11/11) -> NOT overdue yet
    const day3Drain = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-27',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 2,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(day3Drain.status, 'success')
    assert.equal(alertPayloads.length, 0)
    const summary3 = summarizeRetentionHotWindowDrain(day3Drain)
    assert.match(summary3, /held_rebuild=2026-11-09\(failed,3td,est=99-144MB\)/)
    assert.doesNotMatch(summary3, /overdue/)

    // Day 4: businessDate 2026-12-28 -> cutoff 2026-11-13 -> 4 trading days held (> 3) -> OVERDUE ALERT + non-success!
    const day4Drain = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-28',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 2,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(day4Drain.status, 'error', 'overdue rebuild hold (>3 trading days) must NOT report success')
    assert.equal(day4Drain.policies[0].status, 'error')
    assert.equal(
      (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-09'`).get() as any).n,
      day09.expectedCells,
      'overdue hold MUST NEVER auto-release 2026-11-09',
    )
    const summary4 = summarizeRetentionHotWindowDrain(day4Drain)
    assert.match(summary4, /status=error/)
    assert.match(summary4, /held_rebuild=2026-11-09\(failed,4td,overdue,est=132-192MB\)/)
    assert.equal(classifySchedulerSummary(summary4), 'error')
    assert.equal(alertPayloads.length, 1)
    assert.match(alertPayloads[0], /2026-11-09/)
    assert.match(alertPayloads[0], /status=failed/)
    assert.match(alertPayloads[0], /held_trading_days=4/)
    assert.match(alertPayloads[0], /132-192 MB/)

    // OPS data_retention_runs must record status='error' for the overdue day4 businessDate
    const lastRun = opsSql.prepare(
      `SELECT status, last_error FROM data_retention_runs WHERE business_date = '2026-12-28' ORDER BY rowid DESC LIMIT 1`,
    ).get() as { status: string; last_error: string | null }
    assert.equal(lastRun.status, 'error')
    assert.match(String(lastRun.last_error), /retention_hot_drain_rebuild_hold_overdue:2026-11-09/)
  } finally {
    globalThis.fetch = origFetch
    learningSql.close()
    opsSql.close()
    coreSql.close()
    marketSql.close()
  }
})

test('9. SA Decision: M1-c-only manual release entry requires service token + X-Actor:m1c + Wei verbatim approval, writes verifiable receipt, and unblocks drain', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket, objects } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-06', '2026-11-09', '2026-11-10', '2026-11-11', '2026-11-12', '2026-11-13', '2026-11-16', '2026-11-17'])

  // Seed 2026-11-06 as already released (< floor 2026-11-09) and 2026-11-09 as stuck failed (>3td before cutoff)
  await seedFullDay({
    signalDate: '2026-11-06',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'pending',
  })
  const day09 = await seedFullDay({
    signalDate: '2026-11-09',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'failed',
  })
  await learningDb.batch([
    raiseReleasedDateFloorStatement(learningDb, '2026-11-09', { checksum: 'sha256:' + 'f'.repeat(64), rowCount: 6 }),
  ])

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    STOCKVISION_AUTH_TOKEN: 'm1c-service-secret-token',
    JWT_SECRET: 'jwt-secret-for-test',
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const postRelease = (headers: Record<string, string>, body: Record<string, unknown>) =>
    adminWriteRoutes.fetch(
      new Request('http://localhost/api/admin/retention/rebuild-hold/release', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...headers },
        body: JSON.stringify(body),
      }),
      env,
    )

  // (a) No auth token -> 401
  assert.equal((await postRelease({}, { signal_date: '2026-11-09', wei_approval_verbatim: 'Wei 同意放行 2026-11-09' })).status, 401)
  // (b) Wrong actor (not m1c) -> 403
  const nonM1c = await postRelease(
    {
      Authorization: 'Bearer m1c-service-secret-token',
      'X-Actor': 'dashboard-admin',
      [RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER]: 'true',
    },
    { signal_date: '2026-11-09', wei_approval_verbatim: 'Wei 同意放行 2026-11-09' },
  )
  assert.equal(nonM1c.status, 403)
  assert.equal((await nonM1c.json() as any).error, 'retention_hold_release_m1c_only')

  // (c) Missing Wei verbatim approval text -> 400
  const noApproval = await postRelease(
    {
      Authorization: 'Bearer m1c-service-secret-token',
      'X-Actor': 'm1c',
      [RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER]: 'true',
    },
    { signal_date: '2026-11-09', wei_approval_verbatim: '   ' },
  )
  assert.equal(noApproval.status, 400)
  assert.equal((await noApproval.json() as any).error, 'retention_hold_release_wei_approval_required')

  // (d) Already-released 2026-11-06 (< floor 2026-11-09) -> 409 refused
  const alreadyRel = await postRelease(
    {
      Authorization: 'Bearer m1c-service-secret-token',
      'X-Actor': 'm1c',
      [RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER]: 'true',
    },
    { signal_date: '2026-11-06', wei_approval_verbatim: 'Wei 同意放行 2026-11-06（測試應被拒）' },
  )
  assert.equal(alreadyRel.status, 409)
  assert.match((await alreadyRel.json() as any).error, /^retention_hold_release_date_already_released:2026-11-06/)

  // (e) Valid M1-c request with Wei verbatim approval -> 200 + immutable R2 & ops.run_artifacts receipt
  const okRes = await postRelease(
    {
      Authorization: 'Bearer m1c-service-secret-token',
      'X-Actor': 'm1c',
      [RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER]: 'true',
    },
    {
      signal_date: '2026-11-09',
      wei_approval_verbatim: 'Wei 2026-12-30：2026-11-09 補建已確認放棄，同意手動放行清理熱窗',
      approval_ref: 'AngusRepo/stockvision-board#1036',
    },
  )
  assert.equal(okRes.status, 200)
  const okJson = await okRes.json() as any
  assert.equal(okJson.ok, true)
  assert.equal(okJson.receipt.signal_date, '2026-11-09')
  assert.equal(okJson.receipt.actor, 'm1c')
  assert.equal(okJson.receipt.ledger_status, 'failed')
  assert.ok(typeof okJson.receipt.expires_at === 'string' && okJson.receipt.expires_at.length > 0)
  assert.match(okJson.receipt.wei_approval_sha256, /^sha256:[a-f0-9]{64}$/)

  // Tamper R2 receipt -> fail-closed (hold stays active!)
  const receiptKey = okJson.receipt.r2_key as string
  const origReceiptBody = objects.get(receiptKey)!
  objects.set(receiptKey, origReceiptBody.replace('2026-11-09', '2026-11-19'))
  const holdWhenTampered = await loadPendingStrategyEvidenceRebuildHold(learningDb, '2026-11-15', {
    opsDb,
    artifacts: bucket,
  })
  assert.equal(holdWhenTampered.holdDate, '2026-11-09', 'tampered manual release receipt must NOT release hold')
  objects.set(receiptKey, origReceiptBody)

  // With intact verified receipt -> drain honors manual release and drains 2026-11-09!
  const drained = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-30', // cutoff = 2026-11-15
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(drained.status, 'success')
  assert.equal(day09.expectedCells > 0, true)
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-09'`).get() as any).n,
    0,
    '2026-11-09 should drain once M1-c manual release receipt with Wei approval is verified',
  )
  assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-15')
  assert.ok(summarizeRetentionHotWindowDrain(drained).includes('manual_release=2026-11-09'))

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('10. Mutation kill #1: retention drain fails closed when learning_retention_releases_v1 receipts table does not exist', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-11'])

  const day11 = await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })

  // Drop the receipts table (and triggers referencing it) to simulate missing learning 0050/0079
  learningSql.exec(`
    DROP TRIGGER IF EXISTS learning_decision_log_no_insert_released_v1;
    DROP TRIGGER IF EXISTS learning_decision_log_no_update_released_v1;
    DROP TRIGGER IF EXISTS learning_retention_release_floor_monotonic_v1;
    DROP TABLE learning_retention_releases_v1;
  `)

  await assert.rejects(
    () => loadPendingStrategyEvidenceRebuildHold(learningDb, '2026-11-13'),
    /retention_hot_drain_pending_rebuild_check_failed:receipts_table_missing/,
  )

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drain = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 1,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(drain.status, 'error')
  assert.match(String(drain.policies[0].error), /receipts_table_missing/)
  assert.equal(drain.deleted_rows, 0)
  assert.equal(
    (learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-11'`).get() as any).n,
    day11.expectedCells,
    'hot rows must remain untouched when receipts table is missing',
  )

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('11. Mutation kill #2: restore mode re-reads live released floor right before D1 write and aborts with 0 mutations if floor advanced mid-flight', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)

  const baseLearningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-13', '2026-11-26'])

  // Seed 2026-11-26 currently at v4_relabeled
  const day26 = await seedFullDay({
    signalDate: '2026-11-26',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'pending',
  })
  await baseLearningDb.batch([
    raiseReleasedDateFloorStatement(baseLearningDb, '2026-11-13', { checksum: 'sha256:' + 'a'.repeat(64), rowCount: 6 }),
  ])

  // Build valid restore payload targeting v3 prior labeler
  const currentRunHeader = learningSql.prepare(`
    SELECT producer_run_id, signal_date, reference_candidate_count, strategy_count,
           expected_cell_count, strategy_registry_checksum, labeler_version,
           reference_contract_version, evidence_artifact_id
      FROM strategy_label_matrix_runs_v4
     WHERE signal_date='2026-11-26' AND producer_run_id=?
  `).get(day26.producerRunId) as Record<string, unknown>
  const currentMatrixRows = learningSql.prepare(`
    SELECT *
      FROM strategy_label_matrix_v4
     WHERE signal_date='2026-11-26' AND producer_run_id=?
  `).all(day26.producerRunId) as Array<Record<string, unknown>>
  const current0193Decs = learningSql.prepare(`
    SELECT date, symbol, strategy_id, strategy_version, evaluable, evaluability_status,
           unavailable_reason, evaluation_contract_version, matched, match_score,
           reason_code, evidence_json
      FROM strategy_decision_log
     WHERE date='2026-11-26' AND strategy_id=?
  `).all(STRATEGY_0193_ID) as Array<Record<string, unknown>>

  const restorePayload: NeutralRelabelRestorePayload = {
    run_header: {
      producer_run_id: String(currentRunHeader.producer_run_id),
      signal_date: String(currentRunHeader.signal_date),
      reference_candidate_count: Number(currentRunHeader.reference_candidate_count),
      strategy_count: Number(currentRunHeader.strategy_count),
      expected_cell_count: Number(currentRunHeader.expected_cell_count),
      strategy_registry_checksum: String(currentRunHeader.strategy_registry_checksum),
      labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
      reference_contract_version: String(currentRunHeader.reference_contract_version),
      evidence_artifact_id: String(currentRunHeader.evidence_artifact_id),
    },
    matrix_rows: currentMatrixRows.map((row) => ({
      ...row,
      labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    })) as any,
    decision_log_rows: current0193Decs as any,
  }

  // Advance released floor past 2026-11-26 right after entry floor check (when matrix run header is read)
  let floorReadCount = 0
  let midFlightRaised = false
  const racingLearningDb = {
    prepare(sql: string) {
      if (sql.includes('FROM learning_retention_releases_v1')) {
        floorReadCount += 1
      }
      if (!midFlightRaised && floorReadCount >= 1 && sql.includes('FROM strategy_label_matrix_runs_v4')) {
        midFlightRaised = true
        learningSql.prepare(`
          INSERT INTO learning_retention_releases_v1(artifact_id, checksum, dataset_id, row_count)
          VALUES ('released-floor:strategy_decision_log:2026-11-27', ?, 'strategy_decision_log:released_floor', 6)
        `).run('sha256:' + '9'.repeat(64))
      }
      return baseLearningDb.prepare(sql)
    },
    batch: (stmts: D1PreparedStatement[]) => baseLearningDb.batch(stmts),
    exec: (sql: string) => baseLearningDb.exec(sql),
  } as unknown as D1Database

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: racingLearningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const report = await runStrategyNeutralRestoreForDate(env, {
    signalDate: '2026-11-26',
    dryRun: false,
    restorePayload,
  })
  assert.equal(midFlightRaised, true)
  assert.ok(floorReadCount >= 2, `expected restore to re-read floor before write, saw ${floorReadCount} reads`)
  assert.equal(report.ok, false)
  assert.equal(report.aborted, true)
  assert.match(String(report.abort_reason), /^neutral_restore_date_below_released_floor:2026-11-26:floor=2026-11-27/)
  assert.equal(report.persisted, undefined)
  // Verify 0 D1 mutations: matrix run header stays on v4
  assert.equal(
    (learningSql.prepare(
      `SELECT labeler_version FROM strategy_label_matrix_runs_v4 WHERE signal_date='2026-11-26' AND producer_run_id=?`,
    ).get(day26.producerRunId) as any).labeler_version,
    STRATEGY_FORMAL_LABELER_VERSION,
  )

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('12. Mutation kill #3: proposal verifier rejects archived 0193 rows missing v4 neutral_relabel stamp even when all cell values & daily stats match', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-11'])

  await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })
  // Strip neutral_relabel stamp from Strategy 0193 decision rows BEFORE archiving so parity & daily stats stay 100% identical!
  learningSql.prepare(`
    UPDATE strategy_decision_log
       SET evidence_json = '{"seeded":true}'
     WHERE date = '2026-11-11' AND strategy_id = ?
  `).run(STRATEGY_0193_ID)

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drained = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(drained.status, 'success')
  learningSql.prepare(`UPDATE strategy_evidence_rebuild_runs_v5 SET status='pending' WHERE signal_date='2026-11-11'`).run()

  // Default requireNeutralRelabelStamp (true for v4 matrix): parity passes, stamp check FAILS CLOSED!
  const stampedAudit = await auditReleasedPendingEvidenceClosure(env, { signalDate: '2026-11-11' })
  assert.equal(stampedAudit.ok, false)
  assert.equal(stampedAudit.closure_plan, null)
  assert.equal(stampedAudit.checks.archived_decision_log_parity_ok, true, 'cell parity must pass so stamp check is the sole blocker')
  assert.equal(stampedAudit.checks.archived_s0193_relabel_stamp_ok, false)
  assert.match(String(stampedAudit.abort_reason), /^released_pending_recovery_s0193_relabel_stamp_incomplete:0\//)

  // Explicit opt-out requireNeutralRelabelStamp: false -> passes
  const unstampedAudit = await auditReleasedPendingEvidenceClosure(env, {
    signalDate: '2026-11-11',
    requireNeutralRelabelStamp: false,
  })
  assert.equal(unstampedAudit.ok, true)

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('13. SA Decision #4 & Suggestion 1: executable read-only CLI wrapper verifies 2026-11-11 with 0 writes, enforces TW freeze window, and keeps transient D1 floor errors retryable', async () => {
  // Suggestion 1: deterministic vs retryable floor errors
  assert.equal(
    isDeterministicNeutralRelabelAbort('neutral_relabel_released_floor_unavailable:2026-11-26:receipts_table_missing'),
    true,
  )
  assert.equal(
    isDeterministicNeutralRelabelAbort('neutral_relabel_released_floor_unavailable:2026-11-26:floor_marker_missing'),
    true,
  )
  assert.equal(
    isDeterministicNeutralRelabelAbort('neutral_relabel_released_floor_buffer_unavailable:2026-11-26:floor=2026-11-13:invalid_session_count'),
    true,
  )
  assert.equal(
    isDeterministicNeutralRelabelAbort('neutral_restore_released_floor_unavailable:2026-11-26:receipts_table_missing'),
    true,
  )
  assert.equal(
    isDeterministicNeutralRelabelAbort('neutral_relabel_released_floor_unavailable:2026-11-26:D1_ERROR: database is locked'),
    false,
    'transient D1 lock/read error must remain retryable',
  )
  assert.equal(
    isDeterministicNeutralRelabelAbort('neutral_relabel_released_floor_buffer_unavailable:2026-11-26:floor=2026-11-13:SQLITE_BUSY'),
    false,
    'transient market_trading_sessions read error must remain retryable',
  )
  assert.equal(
    isDeterministicNeutralRelabelAbort('neutral_restore_released_floor_unavailable:2026-11-26:read_failed'),
    false,
    'transient restore floor read error must remain retryable',
  )

  // CLI arg parsing
  const parsedArgs = parseVerifyCliArgs([
    '--date', '2026-11-11',
    '--r2-transport', 'worker',
    '--out', '/tmp/v.json',
    '--md-out', '/tmp/v.md',
  ])
  assert.equal(parsedArgs.date, '2026-11-11')
  assert.equal(parsedArgs.r2Transport, 'worker')
  assert.equal(parsedArgs.allowUnstamped0193, false)
  assert.equal(parsedArgs.outPath, '/tmp/v.json')
  assert.equal(parsedArgs.mdOutPath, '/tmp/v.md')

  // Setup full released pending 2026-11-11 fixture
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-11'])

  await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drained = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(drained.status, 'success')
  learningSql.prepare(`UPDATE strategy_evidence_rebuild_runs_v5 SET status='pending' WHERE signal_date='2026-11-11'`).run()

  // Freeze window guard (TW 03:30 = UTC 19:30): aborts before issuing any D1 query
  const frozenSummary = await runLocalReleasedPendingRecoveryVerify(
    { LEARNING_DB: learningDb, OPS_DB: opsDb, ARTIFACTS: bucket },
    { signalDate: '2026-11-11', nowMs: () => Date.parse('2026-12-29T19:30:00Z') },
  )
  assert.equal(frozenSummary.ok, false)
  assert.equal(frozenSummary.freeze_window_aborted, true)
  assert.equal(frozenSummary.read_only_audit.d1_select_queries, 0)

  // Normal daytime window (TW 15:00 = UTC 07:00): passes with 0 writes and valid closure/rollback plans
  const okSummary = await runLocalReleasedPendingRecoveryVerify(
    { LEARNING_DB: learningDb, OPS_DB: opsDb, ARTIFACTS: bucket },
    { signalDate: '2026-11-11', nowMs: () => Date.parse('2026-12-29T07:00:00Z') },
  )
  assert.equal(okSummary.ok, true)
  assert.equal(okSummary.read_only, true)
  assert.equal(okSummary.read_only_audit.d1_blocked_writes, 0)
  assert.equal(okSummary.read_only_audit.r2_blocked_writes, 0)
  assert.ok(okSummary.read_only_audit.d1_select_queries > 0)
  assert.ok(okSummary.read_only_audit.r2_get_calls > 0)
  const md = formatReleasedPendingRecoveryMarkdown(okSummary)
  assert.match(md, /PASS \(READY FOR WEI APPROVAL\)/)
  assert.match(md, /strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1/)

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('14. CR r2 F5: read-only 2026-11-11 verifier matches production daily stats on NOT_APPLICABLE_OWNER (s12_formal_intraday_snapshot) candidate strategies', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const baseSpecs = testSpecs()
  const s12CandidateSpec: StrategySpec = {
    ...DEFAULT_STRATEGY_SPECS[0],
    id: 'strat_s12_formal_intraday_v2',
    name: 'S12 Formal Intraday Snapshot Candidate',
    status: 'candidate',
    ownerType: 'strategy',
    variantId: 's12_formal_intraday_snapshot',
    promotionStatus: 'candidate',
    supportedRegimes: ['bull', 'sideways', 'volatile', 'bear'],
    thresholds: { minPrice: 10 },
  }
  const specs = [...baseSpecs, s12CandidateSpec]
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, ['2026-11-11'])

  await seedFullDay({
    signalDate: '2026-11-11',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })

  // Confirm production materializeStrategyDecisionDailyStats wrote decisions=0 for the NOT_APPLICABLE_OWNER strategy
  const s12Stats = learningSql.prepare(`
    SELECT decisions, evaluable_decisions, unavailable_decisions, matched
      FROM strategy_learning_daily_stats
     WHERE date = '2026-11-11' AND strategy_id = 'strat_s12_formal_intraday_v2'
  `).get() as { decisions: number; evaluable_decisions: number; unavailable_decisions: number; matched: number }
  assert.deepEqual(
    { ...s12Stats },
    { decisions: 0, evaluable_decisions: 0, unavailable_decisions: 0, matched: 0 },
  )

  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const drained = await runRetentionHotWindowDrain(env, {
    businessDate: '2026-12-28',
    policyIds: ['learning_lineage_v1'],
    datasetIds: ['strategy_decision_log'],
    limitPerDataset: 250,
    maxRounds: 5,
    confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
  })
  assert.equal(drained.status, 'success')
  learningSql.prepare(`UPDATE strategy_evidence_rebuild_runs_v5 SET status='pending' WHERE signal_date='2026-11-11'`).run()

  // F5 verification: read-only verifier MUST pass with ok=true when NOT_APPLICABLE_OWNER strategy is present!
  const audit = await auditReleasedPendingEvidenceClosure(env, { signalDate: '2026-11-11' })
  assert.equal(audit.ok, true, `expected ok=true with s12_formal_intraday_snapshot, got: ${audit.abort_reason}`)
  assert.equal(audit.checks.daily_stats_parity_ok, true)
  assert.deepEqual(audit.checks.daily_stats_mismatches, [])
  assert.equal(audit.checks.archived_decision_log_parity_ok, true)
  assert.ok(audit.closure_plan != null)
  assert.ok(audit.rollback_plan != null)

  learningSql.close()
  opsSql.close()
  coreSql.close()
  marketSql.close()
})

test('15. CR r2 SA Decision #1: trading day with strategy_decision_log rows but NO strategy_evidence_rebuild_runs_v5 row is held, alerted after >3td, excludes empty days, and supports M1-c manual release', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const kv = createMemoryKv()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')

  // Seed trading sessions including a holiday gap (2026-11-11 absent from sessions to test holiday trading-day count)
  seedTradingSessions(marketSql, ['2026-11-05', '2026-11-06', '2026-11-09', '2026-11-10', '2026-11-12', '2026-11-13'])

  // 2026-11-05: closed (status='success') -> should drain
  await seedFullDay({
    signalDate: '2026-11-05',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })
  // 2026-11-06: NO decision rows and NO ledger row (empty day) -> MUST NOT block drain!
  // 2026-11-09: HAS decision rows, then DELETE its ledger row so strategy_evidence_rebuild_runs_v5 has NO row!
  const day09 = await seedFullDay({
    signalDate: '2026-11-09',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'pending',
  })
  learningSql.prepare(`DELETE FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date = '2026-11-09'`).run()

  const alertPayloads: string[] = []
  const origFetch = globalThis.fetch
  globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
    alertPayloads.push(String(init?.body ?? ''))
    return new Response(null, { status: 204 })
  }) as typeof fetch

  try {
    const env = {
      DB: createD1FromSqlite(coreSql),
      LEARNING_DB: learningDb,
      OPS_DB: opsDb,
      MARKET_DB: marketDb,
      ARTIFACTS: bucket,
      KV: kv,
      DISCORD_WEBHOOK_URL: 'https://discord.test/webhook-missing-ledger',
      STOCKVISION_AUTH_TOKEN: 'm1c-service-secret-token',
      JWT_SECRET: 'jwt-secret-for-test',
      MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
    } as unknown as Bindings

    // businessDate=2026-12-28 -> requestedCutoff=2026-11-13
    // Trading sessions in [2026-11-09, 2026-11-13): 11/09, 11/10, 11/12 = 3 trading days (11/11 holiday skipped!) -> NOT overdue yet
    const day3 = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-28',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 5,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(day3.status, 'success', '3 trading days (skipping 11/11 holiday) must not be overdue yet')
    assert.equal(alertPayloads.length, 0)
    // 2026-11-05 drained, empty day 2026-11-06 did not block, 2026-11-09 held as missing_ledger!
    assert.equal((learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-05'`).get() as any).n, 0)
    assert.equal((learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-09'`).get() as any).n, day09.expectedCells)
    assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-09')
    assert.equal(day3.held_rebuilds[0].hold_date, '2026-11-09')
    assert.equal(day3.held_rebuilds[0].status, 'missing_ledger')
    assert.equal(day3.held_rebuilds[0].held_trading_days, 3)

    // businessDate=2026-12-29 -> requestedCutoff=2026-11-14 -> 4 trading days (11/09, 11/10, 11/12, 11/13) -> OVERDUE!
    const day4Dry = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-29',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 2,
      confirmPhrase: null, // dry-run MUST NOT send alert
    })
    assert.equal(day4Dry.status, 'dry_run')
    assert.equal(alertPayloads.length, 0, 'dry-run must never send operator alert')

    const day4Run1 = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-29',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 2,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(day4Run1.status, 'error')
    assert.equal(alertPayloads.length, 1)
    assert.match(alertPayloads[0], /status=missing_ledger/)
    assert.equal((learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-09'`).get() as any).n, day09.expectedCells)

    // Same-day repeat run -> alert deduped (still 1 alert total)
    const day4Run2 = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-29',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 2,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(day4Run2.status, 'error')
    assert.equal(alertPayloads.length, 1, 'same-day overdue alert must be deduplicated')

    // Next-day run -> sends 1 fresh alert (total 2)
    seedTradingSessions(marketSql, ['2026-11-14'])
    const day5Run = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-30',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 2,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(day5Run.status, 'error')
    assert.equal(alertPayloads.length, 2, 'next-day overdue alert must fire once')

    // Dashboard Chinese summary shows held_rebuild date when summary string is parsed
    const zh = schedulerSummaryZh('retention-hot-window-drain', summarizeRetentionHotWindowDrain(day4Run1))
    assert.ok(zh && zh.includes('2026-11-09（帳本缺列，已擋 4 交易日，超時'), `expected zh summary to include held date, got: ${zh}`)

    // M1-c manual release refuses empty day 2026-11-06 (neither ledger nor decision rows),
    // refuses missing confirm header, refuses already-success day, and accepts missing_ledger 2026-11-09!
    const postRelease = (headers: Record<string, string>, body: Record<string, unknown>) =>
      adminWriteRoutes.fetch(
        new Request('http://localhost/api/admin/retention/rebuild-hold/release', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', ...headers },
          body: JSON.stringify(body),
        }),
        env,
      )
    const noConfirm = await postRelease(
      { Authorization: 'Bearer m1c-service-secret-token', 'X-Actor': 'm1c' },
      { signal_date: '2026-11-09', wei_approval_verbatim: 'Wei 同意放行 2026-11-09' },
    )
    assert.equal(noConfirm.status, 400)
    assert.equal((await noConfirm.json() as any).error, 'retention_hold_release_confirm_header_required')

    const emptyDayRes = await postRelease(
      {
        Authorization: 'Bearer m1c-service-secret-token',
        'X-Actor': 'm1c',
        [RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER]: 'true',
      },
      { signal_date: '2026-11-11', wei_approval_verbatim: 'Wei 同意放行 2026-11-11（空日測試）' },
    )
    assert.equal(emptyDayRes.status, 409)
    assert.match((await emptyDayRes.json() as any).error, /retention_hold_release_no_active_hold:2026-11-11:missing/)

    // Seed a success day >= floor and confirm manual release refuses already-success date
    learningSql.prepare(`INSERT INTO strategy_evidence_rebuild_runs_v5(signal_date, status) VALUES('2026-11-12', 'success')`).run()
    const successDayRes = await postRelease(
      {
        Authorization: 'Bearer m1c-service-secret-token',
        'X-Actor': 'm1c',
        [RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER]: 'true',
      },
      { signal_date: '2026-11-12', wei_approval_verbatim: 'Wei 同意放行 2026-11-12（已成功測試）' },
    )
    assert.equal(successDayRes.status, 409)
    assert.match((await successDayRes.json() as any).error, /retention_hold_release_no_active_hold:2026-11-12:success/)

    // Valid M1-c release for missing_ledger 2026-11-09 -> 200 and unblocks drain!
    const okRes = await postRelease(
      {
        Authorization: 'Bearer m1c-service-secret-token',
        'X-Actor': 'm1c',
        [RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER]: 'true',
      },
      { signal_date: '2026-11-09', wei_approval_verbatim: 'Wei 2026-12-30：確認 2026-11-09 帳本缺列可放行清理' },
    )
    assert.equal(okRes.status, 200)
    const okBody = await okRes.json() as any
    assert.equal(okBody.receipt.ledger_status, 'missing_ledger')

    const releasedDrain = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-29',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 5,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(releasedDrain.status, 'success')
    assert.equal((learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-09'`).get() as any).n, 0)
  } finally {
    globalThis.fetch = origFetch
    learningSql.close()
    opsSql.close()
    coreSql.close()
    marketSql.close()
  }
})

test('16. CR r2 SA Decision #2: overdue hold drains earlier eligible rows across normal maxRounds (not 1-round 250-row cap) and catches up at normal cap after release', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const kv = createMemoryKv()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')

  seedTradingSessions(marketSql, ['2026-11-05', '2026-11-06', '2026-11-09', '2026-11-10', '2026-11-11', '2026-11-12'])

  // Seed 2 earlier closed days (6 rows each = 12 rows total) BEFORE an overdue failed day (2026-11-09)
  const day05 = await seedFullDay({
    signalDate: '2026-11-05',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })
  const day06 = await seedFullDay({
    signalDate: '2026-11-06',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })
  const day09 = await seedFullDay({
    signalDate: '2026-11-09',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'failed',
  })
  const day10 = await seedFullDay({
    signalDate: '2026-11-10',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'success',
  })

  const alertPayloads: string[] = []
  const origFetch = globalThis.fetch
  globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
    alertPayloads.push(String(init?.body ?? ''))
    return new Response(null, { status: 204 })
  }) as typeof fetch

  try {
    const env = {
      DB: createD1FromSqlite(coreSql),
      LEARNING_DB: learningDb,
      OPS_DB: opsDb,
      MARKET_DB: marketDb,
      ARTIFACTS: bucket,
      KV: kv,
      DISCORD_WEBHOOK_URL: 'https://discord.test/webhook-catchup',
      MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
    } as unknown as Bindings

    // businessDate=2026-12-28 -> cutoff=2026-11-13 -> 2026-11-09 held 4 trading days (overdue!).
    // With limitPerDataset=2, maxRounds=10: MUST NOT stop at 1 round (2 rows); must drain ALL 12 rows of 11/05 + 11/06!
    const whileOverdue = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-28',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 2,
      maxRounds: 10,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(whileOverdue.status, 'error', 'overdue hold must still report status=error')
    assert.equal(
      whileOverdue.deleted_rows,
      day05.expectedCells + day06.expectedCells,
      'must drain all eligible rows before the overdue hold across multiple rounds instead of stopping at 1 round',
    )
    assert.ok(whileOverdue.policy_attempts > 1, `expected >1 rounds, got ${whileOverdue.policy_attempts}`)
    assert.equal(alertPayloads.length, 1, 'alert must still fire once even across multiple catch-up rounds')
    assert.equal((learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date IN ('2026-11-05','2026-11-06')`).get() as any).n, 0)
    assert.equal((learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-09'`).get() as any).n, day09.expectedCells)
    assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-09')

    // Now release the hold (rebuild succeeds) and confirm post-hold catch-up drains all 11/09 + 11/10 rows at normal cap!
    learningSql.prepare(`UPDATE strategy_evidence_rebuild_runs_v5 SET status='success' WHERE signal_date='2026-11-09'`).run()
    const afterRelease = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-28',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 2,
      maxRounds: 10,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(afterRelease.status, 'success')
    assert.equal(afterRelease.deleted_rows, day09.expectedCells + day10.expectedCells)
    assert.ok(afterRelease.policy_attempts > 1)
    assert.equal((learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date IN ('2026-11-09','2026-11-10')`).get() as any).n, 0)
    assert.equal(await loadReleasedDateFloor(learningDb, DECISION_LOG_FLOOR_DATASET), '2026-11-13')
  } finally {
    globalThis.fetch = origFetch
    learningSql.close()
    opsSql.close()
    coreSql.close()
    marketSql.close()
  }
})

test('17. CR r3 F6: manual release enforces active overdue hold list, string approval with matching date, 24h expiry, status-change invalidation, summary & alert', async () => {
  const learningSql = loadMigratedSqlite(LEARNING_MIGRATIONS)
  const opsSql = loadMigratedSqlite(OPS_MIGRATIONS)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec(CORE_SCHEMA)
  const marketSql = new DatabaseSync(':memory:')
  marketSql.exec(MARKET_SCHEMA)
  enableDecisionLogRetentionGate(opsSql)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const marketDb = createD1FromSqlite(marketSql)
  const { bucket } = createMemoryR2()
  const specs = testSpecs()
  const { strategyWeights, policyState, policyChecksum } = await seedPolicyAndRegistry(learningSql, specs, '2026-11-01')
  seedTradingSessions(marketSql, [
    '2026-11-05', '2026-11-06', '2026-11-09', '2026-11-10', '2026-11-11',
    '2026-11-12', '2026-11-13', '2026-11-16', '2026-11-17', '2026-12-20',
  ])

  // Seed 2026-11-09 (failed, >3td overdue before 2026-11-15 cutoff),
  // 2026-11-13 (failed, only 1td before 2026-11-15 -> NOT overdue!),
  // and 2026-12-20 (missing_ledger, AFTER 2026-11-15 cutoff -> NOT eligible!).
  const day09 = await seedFullDay({
    signalDate: '2026-11-09',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'failed',
  })
  await seedFullDay({
    signalDate: '2026-11-13',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'failed',
  })
  await seedFullDay({
    signalDate: '2026-12-20',
    learningSql, opsSql, coreSql, r2Bucket: bucket, specs, strategyWeights, policyState, policyChecksum,
    labelerMode: 'v4_relabeled', rebuildStatus: 'pending',
  })
  learningSql.prepare(`DELETE FROM strategy_evidence_rebuild_runs_v5 WHERE signal_date='2026-12-20'`).run()

  const alertPayloads: string[] = []
  const origFetch = globalThis.fetch
  globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
    alertPayloads.push(String(init?.body ?? ''))
    return new Response(JSON.stringify({ ok: true }), { status: 200 })
  }) as typeof fetch

  const kvStore = new Map<string, string>()
  const fakeKv = {
    get: async (k: string) => kvStore.get(k) ?? null,
    put: async (k: string, v: string) => { kvStore.set(k, v) },
  }
  const env = {
    DB: createD1FromSqlite(coreSql),
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: marketDb,
    ARTIFACTS: bucket,
    KV: fakeKv,
    DISCORD_WEBHOOK_URL: 'https://discord.example.test/webhook',
    STOCKVISION_AUTH_TOKEN: 'm1c-service-secret-token',
    JWT_SECRET: 'jwt-secret-for-test',
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
  } as unknown as Bindings

  const m1cHeaders = {
    Authorization: 'Bearer m1c-service-secret-token',
    'X-Actor': 'm1c',
    [RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER]: 'true',
  }
  const postRelease = (body: Record<string, unknown>) =>
    adminWriteRoutes.fetch(
      new Request('http://localhost/api/admin/retention/rebuild-hold/release', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...m1cHeaders },
        body: JSON.stringify(body),
      }),
      env,
    )

  try {
    // Repro #3: non-string wei_approval_verbatim ({}, number, array, null) -> 400 refused!
    for (const badVerbatim of [{}, 1234567890, ['2026-11-09'], null]) {
      const res = await postRelease({ signal_date: '2026-11-09', wei_approval_verbatim: badVerbatim })
      assert.equal(res.status, 400, `expected 400 for non-string verbatim ${JSON.stringify(badVerbatim)}`)
      assert.equal((await res.json() as any).error, 'retention_hold_release_wei_approval_required')
    }

    // Repro #1a: date mismatch between approval text and signal_date -> 400 refused!
    const mismatchDate = await postRelease({
      signal_date: '2026-11-09',
      wei_approval_verbatim: 'Wei 同意放行 2026-11-05 熱窗清理',
    })
    assert.equal(mismatchDate.status, 400)
    assert.match((await mismatchDate.json() as any).error, /^retention_hold_release_approval_date_mismatch:2026-11-09/)

    // Repro #1b: recent date NOT before today's drain cutoff -> 409 refused!
    const recentDate = await postRelease({
      signal_date: '2026-12-20',
      wei_approval_verbatim: 'Wei 同意放行 2026-12-20 熱窗清理',
    })
    assert.equal(recentDate.status, 409)
    assert.match((await recentDate.json() as any).error, /not_before_cutoff/)

    // Repro #1c: held date with <= 3 trading days (not overdue) -> 409 refused!
    const notOverdue = await postRelease({
      signal_date: '2026-11-13',
      wei_approval_verbatim: 'Wei 同意放行 2026-11-13 熱窗清理',
    })
    assert.equal(notOverdue.status, 409)
    assert.match((await notOverdue.json() as any).error, /^retention_hold_release_not_overdue:2026-11-13/)

    // Valid release for overdue 2026-11-09 -> 200
    const okRes = await postRelease({
      signal_date: '2026-11-09',
      wei_approval_verbatim: 'Wei 2026-12-30 確認同意手動放行 2026-11-09 補建卡住清理',
    })
    assert.equal(okRes.status, 200)

    // Repro #2a: receipt expired after >24h -> IGNORED (hold stays active!)
    const expiredHold = await loadPendingStrategyEvidenceRebuildHold(learningDb, '2026-11-15', {
      opsDb,
      artifacts: bucket,
      nowIso: new Date(Date.now() + 25 * 60 * 60 * 1000).toISOString(),
    })
    assert.equal(expiredHold.holdDate, '2026-11-09', 'receipt older than 24h must NOT release hold')

    // Repro #2b: status transitions failed -> success -> pending -> old receipt invalidated!
    learningSql.prepare(`UPDATE strategy_evidence_rebuild_runs_v5 SET status='pending' WHERE signal_date='2026-11-09'`).run()
    const statusChangedHold = await loadPendingStrategyEvidenceRebuildHold(learningDb, '2026-11-15', {
      opsDb,
      artifacts: bucket,
    })
    assert.equal(statusChangedHold.holdDate, '2026-11-09', 'status change failed->pending must invalidate old receipt')

    // Normal valid release still works when status stays 'failed' even if updated_at advances from daily retries!
    learningSql.prepare(`UPDATE strategy_evidence_rebuild_runs_v5 SET status='failed', updated_at='2026-12-30 03:00:00' WHERE signal_date='2026-11-09'`).run()
    const drainRes = await runRetentionHotWindowDrain(env, {
      businessDate: '2026-12-30',
      policyIds: ['learning_lineage_v1'],
      datasetIds: ['strategy_decision_log'],
      limitPerDataset: 250,
      maxRounds: 5,
      confirmPhrase: RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE,
    })
    assert.equal(day09.expectedCells > 0, true)
    assert.equal((learningSql.prepare(`SELECT COUNT(*) n FROM strategy_decision_log WHERE date='2026-11-09'`).get() as any).n, 0)
    assert.ok(drainRes.manually_released_rebuilds.some((item) => item.signal_date === '2026-11-09'))
    const summaryText = summarizeRetentionHotWindowDrain(drainRes)
    assert.ok(summaryText.includes('manual_release=2026-11-09'), `expected summary to include manual_release=2026-11-09, got: ${summaryText}`)
    assert.ok(alertPayloads.some((p) => p.includes('Manual Release Honored') && p.includes('2026-11-09')), 'operator alert must fire when manual release is honored')
  } finally {
    globalThis.fetch = origFetch
    learningSql.close()
    opsSql.close()
    coreSql.close()
    marketSql.close()
  }
})
