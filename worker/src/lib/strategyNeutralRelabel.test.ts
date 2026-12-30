import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { adminWriteRoutes } from '../routes/adminWriteRoutes'
import { buildLayer1WithAtomicSource } from './atomicStrategyShadow'
import { CANONICAL_DIRTY_COHORTS_SQL } from './canonicalSelectionLabels'
import { sha256Text } from './datasetSnapshots'
import { loadMatureStrategyOofReturns } from './marketScreener'
import { STRATEGY_AFFINITY_CHALLENGER_VERSION } from './multiStrategyPleRouter'
import {
  buildSelectionEvidenceV4,
  persistSelectionEvidenceV4,
  SELECTION_REFERENCE_CONTRACT_VERSION,
  strategyRegistryFingerprintPayload,
  type StrategyLabelMatrixRowV4,
} from './selectionReferenceEvidence'
import {
  assertCanonicalStrategyDecisionGridParity,
  buildStrategyLearningSummary,
  listHistoricalStrategyEvidenceV5Dates,
  listStrategyRewardSourceRows,
  materializeStrategyDecisionDailyStats,
  refreshStrategyLearningHeads,
  refreshStrategyRewardLedger,
} from './strategyLearning'
import { refreshStrategyMarginalEdgeV4 } from './strategyMarginalEdgeV4'
import {
  evaluateNeutralRelabelInvariants,
  isDeterministicNeutralRelabelAbort,
  isLearningWriteFreezeWindowTw,
  loadStrategySpecsReadOnly,
  NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
  runStrategyNeutralRelabelForDate,
  runStrategyNeutralRestoreForDate,
  STRATEGY_0193_ID,
  type NeutralRelabelRestorePayload,
} from './strategyNeutralRelabel'
import { refreshStrategyRouteCalibration } from './strategyRouteCalibration'
import {
  LEGACY_STRATEGY_PRODUCTION_FIREWALL_POLICY_ID,
  sha256StrategyProductionPolicyPayload,
} from './strategyProductionPolicyStore'
import { processUpdateBatch } from './updateOrchestrator'
import {
  DEFAULT_STRATEGY_SPECS,
  STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  STRATEGY_FORMAL_LABELER_VERSION,
  type StrategySpec,
} from './strategySpec'
import { readMatrixRunSummary } from './strategyLabelMatrixRunSummary'

const readSchema = (path: string) => readFileSync(new URL(path, import.meta.url), 'utf8')
const LEARNING_SCHEMA = readSchema('../../domain-schemas/learning.sql')
const OPS_SCHEMA = readSchema('../../domain-schemas/ops.sql')
const CORE_SCHEMA = readSchema('../../domain-schemas/core.sql')

const SIGNAL_DATE = '2026-11-18'
const PRODUCER_RUN_ID = 'screener-2026-11-18-neutral-test'
const ARTIFACT_ID = 'artifact:screener_funnel:2026-11-18:neutral-test'
const R2_INDEX_KEY = 'evidence/class=canonical_model_evidence/domain=screener_funnel/business_date=2026-11-18/index.json'

function createD1FromSqlite(db: DatabaseSync): D1Database {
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
      }
      return statement
    },
    async batch(statements: Array<{ run(): Promise<unknown> }>) {
      db.exec('BEGIN')
      try {
        const out = []
        for (const statement of statements) out.push(await statement.run())
        db.exec('COMMIT')
        return out
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    },
  } as unknown as D1Database
}

function createR2Mock() {
  const objects = new Map<string, string>()
  return {
    objects,
    binding: {
      async get(key: string) {
        const body = objects.get(key)
        if (body == null) return null
        return {
          key,
          async text() {
            return body
          },
        }
      },
      async put(key: string, body: string) {
        objects.set(key, String(body))
      },
    },
  }
}

function createKvMock(initial: Record<string, string> = {}) {
  const store = new Map<string, string>(Object.entries(initial))
  return {
    async get(key: string, type?: string) {
      const val = store.get(key)
      if (val == null) return null
      return type === 'json' ? JSON.parse(val) : val
    },
    async put(key: string, value: string) {
      store.set(key, String(value))
    },
  }
}

function testSpecs(options: { s0193SupportedRegimes?: string[] } = {}): StrategySpec[] {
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
      supportedRegimes: (options.s0193SupportedRegimes ?? ['bull', 'sideways', 'volatile', 'bear']) as StrategySpec['supportedRegimes'],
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
    {
      ...base,
      id: 'strat_flow_beta',
      name: 'Flow Beta Candidate',
      status: 'candidate',
      ownerType: 'strategy',
      variantId: 'flow_beta',
      promotionStatus: 'candidate',
      supportedRegimes: ['bull', 'sideways', 'volatile', 'bear'],
      thresholds: {
        minPrice: 10,
        minVolumeExpansion20: 0.5,
        minBrokerCount: 4,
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
      score_components: JSON.stringify({ version: 'score_v2', chip: 25, tech: 25, momentum: 22 }),
      raw_signals: {
        currentPrice: 1000,
        volumeExpansion20: 1.5,
        return20d: 0.12,
        brokerCount: 6,
        marginBalance: 50000,
        factorSignals: {
          us_sentiment_score: 0.5,
          margin_balance: 50000,
          finlabCsMarginBalanceRank: 0.72,
        },
      },
    },
    {
      symbol: '2317',
      name: 'HonHai',
      sector: 'Electronics',
      industry: 'Electronics',
      market_segment: 'listed_otc',
      score: 74,
      current_price: 200,
      score_components: JSON.stringify({ version: 'score_v2', chip: 20, tech: 20, momentum: 18 }),
      raw_signals: {
        currentPrice: 200,
        volumeExpansion20: 1.2,
        return20d: 0.01, // does NOT hit strat_trend_alpha
        brokerCount: 2,  // does NOT hit strat_flow_beta
        marginBalance: 45000,
        factorSignals: {
          us_sentiment_score: 0.5,
          margin_balance: 45000,
          finlabCsMarginBalanceRank: 0.7,
        },
      },
    },
    {
      symbol: '2454',
      name: 'MediaTek',
      sector: 'Semiconductors',
      industry: 'Semiconductors',
      market_segment: 'listed_otc',
      score: 78,
      current_price: 1200,
      score_components: JSON.stringify({ version: 'score_v2', chip: 22, tech: 22, momentum: 20 }),
      raw_signals: {
        currentPrice: 1200,
        volumeExpansion20: 1.4,
        return20d: 0.1, // hits strat_trend_alpha
        brokerCount: 5, // hits strat_flow_beta
        marginBalance: 30000,
        factorSignals: {
          us_sentiment_score: 0.5,
          margin_balance: 30000,
          finlabCsMarginBalanceRank: 0.5, // neutral + 0.5 margin => score 0.50 < 0.58 => evaluable but NO hit
        },
      },
    },
    {
      symbol: '2308',
      name: 'Delta',
      sector: 'Electronics',
      industry: 'Electronics',
      market_segment: 'listed_otc',
      score: 76,
      current_price: 380,
      score_components: JSON.stringify({ version: 'score_v2', chip: 21, tech: 21, momentum: 19 }),
      raw_signals: {
        currentPrice: 380,
        volumeExpansion20: 1.3,
        return20d: 0.09, // hits strat_trend_alpha
        brokerCount: 3,  // does NOT hit strat_flow_beta
        marginBalance: 42000,
        factorSignals: {
          us_sentiment_score: 0.5,
          margin_balance: 42000,
          finlabCsMarginBalanceRank: 0.75, // 3rd 0193 hit so loadMatureStrategyOofReturns >= 3 triggers!
        },
      },
    },
    {
      symbol: '2881',
      name: 'Fubon',
      sector: 'Financial',
      industry: 'Financial',
      market_segment: 'listed_otc',
      score: 65,
      current_price: 85,
      score_components: JSON.stringify({ version: 'score_v2', chip: 18, tech: 16, momentum: 15 }),
      raw_signals: {
        currentPrice: 85,
        volumeExpansion20: 1.1,
        return20d: 0.02,
        brokerCount: 1,
        factorSignals: {
          us_sentiment_score: 0.5,
          // missing margin_balance rank => stays evaluable=0 (missing_feature_ref:margin_balance)
        },
      },
    },
  ]
}

function testPortfolioMetrics() {
  const ready = {
    strategy_metric_status: 'ready' as const,
    metric_reason: 'immutable_strategy_performance_metrics_loaded',
    metric_sample_count: 50,
    metric_sources: ['strategy_reward_ledger'],
    rolling_sharpe: 1.1,
    max_drawdown: 0.08,
    recent_alpha: 0.02,
    return_correlation: 0.1,
    holding_overlap: 0.15,
    turnover: 0.2,
    factor_return: 0.01,
    factor_crowding: 0.12,
    centrality: 0.1,
    ic: 0.05,
    rank_ic: 0.06,
    shapley_contribution: 0.02,
    regime_performance: 0.01,
    live_backtest_divergence: 0.05,
    reliability: 0.72,
    crowding_score: 0.14,
    diversification_value: 0.82,
    prior_weight: 1.0,
  }
  return {
    [STRATEGY_0193_ID]: { ...ready },
    strat_trend_alpha: { ...ready },
    strat_flow_beta: { ...ready },
  }
}

async function seedNeutralRelabelFixture(options: {
  includeAtomicSource?: boolean
  dropRawSignalSymbol?: string
  releasedFloor?: string
  signalDate?: string
  regime?: 'bull' | 'sideways' | 'volatile' | 'bear'
  s0193SupportedRegimes?: string[]
  testNowMs?: number
} = {}) {
  const signalDate = options.signalDate ?? SIGNAL_DATE
  const regime = options.regime ?? 'bull'
  const producerRunId = `screener-${signalDate}-neutral-test`
  const learningSql = new DatabaseSync(':memory:')
  const opsSql = new DatabaseSync(':memory:')
  const coreSql = new DatabaseSync(':memory:')
  learningSql.exec(LEARNING_SCHEMA)
  opsSql.exec(OPS_SCHEMA)
  coreSql.exec(CORE_SCHEMA)

  const learningDb = createD1FromSqlite(learningSql)
  const opsDb = createD1FromSqlite(opsSql)
  const coreDb = createD1FromSqlite(coreSql)
  const r2 = createR2Mock()
  const kv = createKvMock({
    'market:regime:latest': JSON.stringify({ regime, date: signalDate }),
  })

  const specs = testSpecs({ s0193SupportedRegimes: options.s0193SupportedRegimes })
  const universe = testUniverse()
  const registryChecksum = await sha256Text(JSON.stringify(strategyRegistryFingerprintPayload(specs)))

  // Seed stocks in core DB
  universe.forEach((u, idx) => {
    coreSql.prepare(`
      INSERT INTO stocks (id, symbol, name, market, sector, in_current_watchlist)
      VALUES (?, ?, ?, 'TWSE', ?, 1)
    `).run(idx + 1, u.symbol, u.name, u.sector)
  })

  // Seed strategy_spec_registry in learning DB
  for (const spec of specs) {
    learningSql.prepare(`
      INSERT INTO strategy_spec_registry (
        strategy_id, version, name, status, owner, alpha_bucket, family_id, variant_id,
        owner_type, promotion_status, supported_regimes_json, thesis,
        thresholds_json, candidate_policy_json, risk_notes_json, source_refs_json,
        updated_at
      ) VALUES (?, ?, ?, ?, 'strategy', ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', '[]', ?)
    `).run(
      spec.id, spec.version, spec.name, spec.status, spec.alphaBucket,
      spec.familyId ?? 'TREND_RECLAIM_CONTINUATION', spec.variantId ?? spec.id,
      spec.ownerType ?? 'strategy', spec.promotionStatus ?? 'production',
      JSON.stringify(spec.supportedRegimes ?? ['bull']), spec.thesis ?? 'test',
      JSON.stringify(spec.thresholds ?? {}), JSON.stringify(spec.candidatePolicy ?? {}),
      '2026-10-01T00:00:00Z',
    )
  }

  // Seed pre-date production policy for Tier 2 fallback
  const strategyWeights = {
    [STRATEGY_0193_ID]: 1,
    strat_trend_alpha: 1,
    strat_flow_beta: 1,
  }
  const productionWeights = {
    [STRATEGY_0193_ID]: 1,
    strat_trend_alpha: 1,
    strat_flow_beta: 0,
  }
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
    knowledge_cutoff_date: '2026-11-17',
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

  // Seed released floor (2026-10-30 in prod), trading sessions, and NAV replacement authority
  const floor = options.releasedFloor ?? '2026-10-30'
  learningSql.prepare(`
    INSERT INTO learning_retention_releases_v1 (
      artifact_id, checksum, dataset_id, row_count
    ) VALUES (?, 'sha256:0000000000000000000000000000000000000000000000000000000000000000',
      'strategy_decision_log:released_floor', 1)
  `).run(`released-floor:strategy_decision_log:${floor}`)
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
  learningSql.prepare(`
    INSERT OR IGNORE INTO strategy_replacement_authority_v1 (singleton_id, owner, reason)
    VALUES (1, 'original_paired_daily_nav', 'paper_nav_governance_cutover')
  `).run()

  // Build ORIGINAL v3 baseline by temporarily removing us_sentiment_score from 0193's view
  // (simulating pre-PR-A v3 behavior where neutral us_sentiment_score made 0193 non-evaluable!).
  const v3Universe = universe.map((item) => ({
    ...item,
    raw_signals: {
      ...item.raw_signals,
      factorSignals: Object.fromEntries(
        Object.entries(item.raw_signals.factorSignals).filter(([k]) => k !== 'us_sentiment_score'),
      ),
    },
  }))
  const routingOptions = options.includeAtomicSource === false
    ? {
        targetSize: universe.length,
        coarseMlQueueSize: universe.length,
        regime,
        evidenceMode: 'historical_replay' as const,
        strategyWeights,
        productionStrategyWeights: strategyWeights,
      }
    : {
        targetSize: 20,
        coarseMlQueueSize: 20,
        regime,
        evidenceMode: 'historical_replay' as const,
        strategyWeights,
        productionStrategyWeights: productionWeights,
        performanceWeightOwner: 'formal_evidence_owner' as const,
        strategyPortfolioMetrics: testPortfolioMetrics(),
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
  // Stamp exact pre-PR-A v3 labeler version & exact neutral unavailable reason on 0193 cells
  // that had margin_balance rank (2330, 2317, 2454); leave 2881 with missing_feature_ref:margin_balance.
  const v3References = v3Built.references.map((ref) => ({
    ...ref,
    strategy_labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  }))
  const v3Matrix: StrategyLabelMatrixRowV4[] = v3Built.matrix.map((row) => {
    const is0193 = row.strategy_id === STRATEGY_0193_ID
    const isMissingMargin = row.symbol === '2881'
    return {
      ...row,
      labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
      unavailable_reason: is0193
        ? (isMissingMargin
          ? `missing_feature_ref:margin_balance|${NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON}`
          : NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
        : row.unavailable_reason,
    }
  })

  await persistSelectionEvidenceV4(learningDb, {
    signalDate,
    producerRunId,
    references: v3References,
    matrix: v3Matrix,
    strategyCount: v3Built.strategyCount,
    strategyRegistryChecksum: registryChecksum,
    labelerVersion: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    evidenceArtifactId: ARTIFACT_ID,
  }, coreDb)

  // Stamp reconciled historical ML/paper columns on selection_reference_snapshots_v1
  // to prove relabel preserves historical observed decisions!
  learningSql.prepare(`
    UPDATE selection_reference_snapshots_v1
       SET ml_evaluated = 1,
           final_signal = 'BUY',
           allocation_selected = 1,
           pending_buy_candidate = 1,
           decision_evidence_reconciled_at = '2026-11-18 14:30:00'
     WHERE signal_date = ? AND producer_run_id = ? AND symbol = '2330'
  `).run(signalDate, producerRunId)

  // Backdate matrix run header updated_at to verify relabel strictly advances it
  learningSql.prepare(`
    UPDATE strategy_label_matrix_runs_v4
       SET updated_at = '2026-11-18 15:00:00'
     WHERE producer_run_id = ?
  `).run(producerRunId)

  // Seed strategy_decision_log rows matching the v3 matrix (exact parity!)
  for (const cell of v3Matrix) {
    const matched = cell.evaluable === 1 && cell.strategy_hit === 1 ? 1 : 0
    const matchScore = matched ? Math.min(1, Math.max(0, cell.match_strength)) : null
    const reasonCode = cell.evaluable !== 1
      ? `strategy_spec_unavailable:${cell.unavailable_reason ?? cell.evaluability_status}`
      : (matched ? 'strategy_spec_matched' : 'strategy_spec_no_match')
    learningSql.prepare(`
      INSERT INTO strategy_decision_log (
        decision_id, date, symbol, name, strategy_id, strategy_version,
        strategy_status, alpha_bucket, matched, match_score, reason_code,
        context_json, evidence_json, evaluable, unavailable_reason,
        evaluation_contract_version, evaluability_status
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '{}', ?, ?, ?, 'strategy-evaluation-v2', ?)
    `).run(
      `dec:${producerRunId}:${cell.symbol}:${cell.strategy_id}:${cell.strategy_version}`,
      signalDate, cell.symbol, cell.symbol, cell.strategy_id, cell.strategy_version,
      cell.strategy_status, cell.alpha_bucket, matched, matchScore, reasonCode,
      JSON.stringify({ original_source: 'screener_v3', symbol: cell.symbol }),
      cell.evaluable, cell.unavailable_reason, cell.evaluability_status,
    )
  }

  // Seed existing V5 rebuild ledger row with status='success' BEFORE relabel
  learningSql.prepare(`
    INSERT INTO strategy_evidence_rebuild_runs_v5 (
      signal_date, status, candidate_count, strategy_count, decision_rows,
      evaluable_rows, unavailable_rows, matrix_rows, labeler_version,
      evaluation_contract_version, source_checksum, producer_run_id,
      source_reference_contract_version, production_policy_id,
      production_policy_knowledge_cutoff_date, production_policy_checksum,
      production_policy_source_contract, updated_at
    ) VALUES (?, 'success', ?, ?, ?, ?, ?, ?, 'strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1',
      'strategy-evaluation-v2', ?, ?, ?, ?, ?, ?, 'persisted-v1', '2026-11-18 16:00:00')
  `).run(
    signalDate, universe.length, specs.length, v3Matrix.length,
    v3Matrix.filter((c) => c.evaluable === 1).length,
    v3Matrix.filter((c) => c.evaluable === 0).length,
    v3Matrix.length, registryChecksum, producerRunId,
    SELECTION_REFERENCE_CONTRACT_VERSION,
    policyState.policy_id, policyState.knowledge_cutoff_date, policyChecksum,
  )

  // Seed mature canonical_selection_labels_v4 + price_horizon_labels_v1 for downstream consumer tests
  universe.forEach((u, idx) => {
    const absRet = u.symbol === '2330' ? 0.04 : u.symbol === '2317' ? 0.03 : -0.01
    const resRet = absRet - 0.01
    learningSql.prepare(`
      INSERT INTO price_horizon_labels_v1 (
        stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor,
        exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date,
        source, projection_version
      ) VALUES (?, ?, '2026-11-19', 100, 1, '2026-11-25', ?, 1, '2026-11-25',
        'price_horizon_labels_v1:finlab_canonical_adjusted_price_lineage_v4', 'price-horizon-v1')
    `).run(idx + 1, signalDate, 100 * (1 + absRet + 0.0018))
    learningSql.prepare(`
      INSERT INTO canonical_selection_labels_v4 (
        signal_date, symbol, label_schema_version, producer_run_id,
        market_segment, sector, entry_date, exit_date, outcome_known_date,
        entry_raw_open, exit_raw_close, entry_adjustment_factor, exit_adjustment_factor,
        gross_return, transaction_cost_bps, absolute_return_net,
        benchmark_return_net, benchmark_scope, residual_return_net, cross_section_rank,
        adjustment_source, reference_contract_version
      ) VALUES (?, ?, 'canonical-strategy-selection-label-v4', ?, ?, ?, '2026-11-19', '2026-11-25', '2026-11-25',
        100, ?, 1, 1, ?, 18, ?, 0.01, 'market', ?, 0.5,
        'price_horizon_labels_v1:finlab_canonical_adjusted_price_lineage_v4', ?)
    `).run(
      signalDate, u.symbol, producerRunId, u.market_segment, u.sector,
      100 * (1 + absRet + 0.0018), absRet + 0.0018, absRet, resRet, SELECTION_REFERENCE_CONTRACT_VERSION,
    )
  })

  // Materialize initial v3 daily stats & learning heads
  await materializeStrategyDecisionDailyStats(learningDb, signalDate, { canonicalProducerRunId: producerRunId })
  await refreshStrategyLearningHeads(learningDb)

  // Seed canonical_run_heads + pipeline_runs + run_artifacts in ops DB + R2 index & chunks
  opsSql.prepare(`
    INSERT INTO canonical_run_heads (logical_run_key, run_id, promoted_at, updated_at)
    VALUES (?, ?, ?, ?)
  `).run(`screener:${signalDate}:TW:production:market_screener`, producerRunId, `${signalDate}T08:05:00Z`, `${signalDate}T08:05:00Z`)

  const r2Universe = options.dropRawSignalSymbol
    ? universe.map((u) => (u.symbol === options.dropRawSignalSymbol ? { ...u, raw_signals: undefined } : u))
    : universe

  // Build chunked R2 screener_funnel_chunk items AND optional chunked atomic_strategy_source!
  const chunk1Items = r2Universe.slice(0, 2).map((u) => ({
    symbol: u.symbol,
    name: u.name,
    stage: 'scoring',
    decision: 'pass',
    reasonCode: 'base_score_computed',
    scoreAfter: u.score,
    evidence: { score_components: u.score_components, raw_signals: u.raw_signals },
  }))
  const chunk2Items = r2Universe.slice(2).map((u) => ({
    symbol: u.symbol,
    name: u.name,
    stage: 'scoring',
    decision: 'pass',
    reasonCode: 'base_score_computed',
    scoreAfter: u.score,
    evidence: { score_components: u.score_components, raw_signals: u.raw_signals },
  }))
  const funnelChunksMeta = []
  for (const [idx, chunkItems] of [chunk1Items, chunk2Items].entries()) {
    const key = `evidence/class=canonical_model_evidence/domain=screener_funnel_chunk/business_date=${signalDate}/chunk_${idx}.json`
    const rowStart = idx === 0 ? 0 : chunk1Items.length
    const rowEnd = rowStart + chunkItems.length
    const body = JSON.stringify({
      domain: 'screener_funnel_chunk',
      business_date: signalDate,
      schema_version: 'screener-funnel-evidence-chunk-v1',
      payload: {
        storage_mode: 'chunked_r2_child_v1',
        logical_domain: 'screener_funnel',
        logical_schema_version: 'screener-funnel-evidence-v3',
        chunk_index: idx,
        chunk_count: 2,
        row_start: rowStart,
        row_end_exclusive: rowEnd,
        items: chunkItems,
      },
    })
    const checksum = await sha256Text(body)
    r2.objects.set(key, body)
    funnelChunksMeta.push({
      artifact_id: `artifact:screener_funnel_chunk:${signalDate}:${idx}`,
      r2_key: key,
      checksum,
      schema_version: 'screener-funnel-evidence-chunk-v1',
      chunk_index: idx,
      row_count: chunkItems.length,
      row_start: rowStart,
      row_end_exclusive: rowEnd,
    })
  }

  let atomicChunkedRef: Record<string, unknown> | undefined
  if (options.includeAtomicSource !== false) {
    const atomicCapture = await buildLayer1WithAtomicSource({
      universe: r2Universe as any,
      specs,
      signalDate,
      producerRunId,
      observedAt: `${signalDate}T08:00:00Z`,
      options: routingOptions,
    })
    const atomicJson = JSON.stringify(atomicCapture.source)
    const mid = Math.floor(atomicJson.length / 2)
    const parts = [atomicJson.slice(0, mid), atomicJson.slice(mid)]
    const fragments = []
    for (const [idx, part] of parts.entries()) {
      const fragKey = `evidence/class=canonical_model_evidence/domain=screener_funnel_chunk/business_date=${signalDate}/atomic_${idx}.json`
      const fragBody = JSON.stringify({
        domain: 'screener_funnel_chunk',
        business_date: signalDate,
        schema_version: 'screener-funnel-evidence-chunk-v1',
        payload: {
          collection: 'atomic_strategy_source_json_v1',
          storage_mode: 'chunked_r2_child_v1',
          logical_domain: 'screener_funnel',
          logical_schema_version: 'screener-funnel-evidence-v3',
          chunk_index: idx,
          chunk_count: parts.length,
          row_start: idx,
          row_end_exclusive: idx + 1,
          items: [part],
        },
      })
      const fragChecksum = await sha256Text(fragBody)
      r2.objects.set(fragKey, fragBody)
      fragments.push({
        artifact_id: `artifact:screener_funnel_chunk:${signalDate}:atomic:${idx}`,
        domain: 'screener_funnel_chunk',
        status: 'ready',
        schema_version: 'screener-funnel-evidence-chunk-v1',
        business_date: signalDate,
        producer_run_id: producerRunId,
        row_count: 1,
        created_at: `${signalDate}T08:02:00Z`,
        r2_key: fragKey,
        checksum: fragChecksum,
      })
    }
    atomicChunkedRef = {
      schema_version: 'atomic-strategy-source-chunks-v1',
      byte_size: new TextEncoder().encode(atomicJson).length,
      json_checksum: await sha256Text(atomicJson),
      fragments,
    }
  }

  const indexBody = JSON.stringify({
    domain: 'screener_funnel',
    business_date: signalDate,
    schema_version: 'screener-funnel-evidence-index-v1',
    payload: {
      storage_mode: 'chunked_r2_manifest_v1',
      logical_schema_version: 'screener-funnel-evidence-v3',
      item_count: r2Universe.length,
      chunks: funnelChunksMeta,
      payload_header: {
        metadata: {
          strategyCandidatePool: {
            strategy_portfolio_metrics: { regime },
          },
        },
        ...(atomicChunkedRef ? { atomic_strategy_source: atomicChunkedRef } : {}),
      },
    },
  })
  const indexChecksum = await sha256Text(indexBody)
  r2.objects.set(R2_INDEX_KEY, indexBody)

  opsSql.prepare(`
    INSERT INTO run_artifacts (
      artifact_id, domain, business_date, producer_run_id, retention_class,
      status, r2_key, checksum, schema_version, row_count,
      checksum_verified_at, created_at
    ) VALUES (?, 'screener_funnel', ?, ?, 'canonical_model_evidence', 'ready', ?, ?,
      'screener-funnel-evidence-index-v1', ?, ?, ?)
  `).run(
    ARTIFACT_ID, signalDate, producerRunId, R2_INDEX_KEY, indexChecksum,
    r2Universe.length, `${signalDate}T08:04:00Z`, `${signalDate}T08:03:00Z`,
  )
  opsSql.prepare(`
    INSERT INTO pipeline_runs (
      run_id, logical_run_key, domain, business_date, stage, status,
      input_fingerprint, code_version, config_version, artifact_id, canonical_at
    ) VALUES (?, ?, 'screener', ?, 'market_screener', 'canonical',
      'fp-test', 'v1', 'v1', ?, ?)
  `).run(
    producerRunId, `screener:${signalDate}:TW:production:market_screener`,
    signalDate, ARTIFACT_ID, `${signalDate}T08:05:00Z`,
  )

  const sentQueueBatches: unknown[][] = []
  const env: any = {
    DB: coreDb,
    CORE_DB: coreDb,
    LEARNING_DB: learningDb,
    OPS_DB: opsDb,
    MARKET_DB: coreDb,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops',
    MULTI_D1_STRICT: 'true',
    ARTIFACTS: r2.binding,
    KV: kv,
    STOCKVISION_AUTH_TOKEN: 'test-service-token',
    // Pin to TW 10:00 (outside TW 01:00-07:00 learning write-freeze window) by default
    __TEST_NOW_MS: options.testNowMs ?? Date.parse('2026-11-18T02:00:00Z'),
    UPDATE_QUEUE: {
      async sendBatch(batch: unknown[]) {
        sentQueueBatches.push(batch)
      },
    },
  }

  return {
    env,
    learningSql,
    opsSql,
    coreSql,
    learningDb,
    opsDb,
    coreDb,
    r2,
    signalDate,
    producerRunId,
    registryChecksum,
    v3Matrix,
    sentQueueBatches,
  }
}

test('dry-run relabel computes exact metrics, selection delta, and performs ZERO D1 writes', async () => {
  const f = await seedNeutralRelabelFixture()
  const beforeHeader = f.learningSql.prepare(
    'SELECT labeler_version, updated_at, payload_checksum FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any
  const before0193Decs = f.learningSql.prepare(
    'SELECT symbol, evaluable, matched, evidence_json FROM strategy_decision_log WHERE date=? AND strategy_id=? ORDER BY symbol',
  ).all(f.signalDate, STRATEGY_0193_ID)

  const report = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: true,
  })

  assert.equal(report.ok, true, JSON.stringify(report))
  assert.equal(report.aborted, false)
  assert.equal(report.dry_run, true)
  assert.equal(report.raw_signal_source, 'atomic_strategy_source')
  assert.equal(report.from_labeler_version, STRATEGY_FORMAL_LABELER_PRIOR_VERSION)
  assert.equal(report.to_labeler_version, STRATEGY_FORMAL_LABELER_VERSION)
  assert.equal(report.chunk_count, 2)
  assert.ok(report.r2_read_bytes > 500)
  assert.equal(report.reference_symbols, 5)
  assert.equal(report.recomputed_cells, 15)
  assert.equal(report.s0193_newly_evaluable, 4)
  assert.equal(report.s0193_new_hits, 3)
  assert.equal(report.s0193_hit_changed_symbols, 3)
  assert.equal(report.other_strategy_diffs, 0)
  assert.deepEqual(report.invariant_violations, [])
  assert.deepEqual(report.estimated_write_rows, {
    matrix_rows: 15,
    reference_rows: 5,
    decision_log_0193_rows: 5,
    run_header_rows: 1,
    total: 26,
  })
  // 2317 had no other active strategy hit; 0193 new hit adds it to ml_slate!
  assert.equal(report.selection_delta.selected_symbols_changed, 1)
  assert.deepEqual(report.selection_delta.newly_selected_symbols, ['2317'])
  assert.deepEqual(report.selection_delta.dropped_selected_symbols, [])

  // Verify ZERO D1 mutations in dry-run
  const afterHeader = f.learningSql.prepare(
    'SELECT labeler_version, updated_at, payload_checksum FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any
  assert.deepEqual(afterHeader, beforeHeader)
  const after0193Decs = f.learningSql.prepare(
    'SELECT symbol, evaluable, matched, evidence_json FROM strategy_decision_log WHERE date=? AND strategy_id=? ORDER BY symbol',
  ).all(f.signalDate, STRATEGY_0193_ID)
  assert.deepEqual(after0193Decs, before0193Decs)
})

test('apply relabel atomically updates matrix/refs/0193 decision log, triggers all 6 downstream consumers, and restore roundtrips cleanly', async () => {
  const f = await seedNeutralRelabelFixture()

  // Snapshot pre-image backup BEFORE relabel (as M1-c does per SPEC §5.3 #2)
  const preHeader = f.learningSql.prepare(
    'SELECT * FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any
  const preMatrix = f.learningSql.prepare(
    'SELECT * FROM strategy_label_matrix_v4 WHERE signal_date=? AND producer_run_id=? ORDER BY symbol, strategy_id, strategy_version',
  ).all(f.signalDate, f.producerRunId) as any[]
  const pre0193Decs = f.learningSql.prepare(
    'SELECT date, symbol, strategy_id, strategy_version, evaluable, evaluability_status, unavailable_reason, evaluation_contract_version, matched, match_score, reason_code, evidence_json FROM strategy_decision_log WHERE date=? AND strategy_id=? ORDER BY symbol',
  ).all(f.signalDate, STRATEGY_0193_ID) as any[]
  const preSummary = await buildStrategyLearningSummary(f.learningDb, f.signalDate)
  const pre0193Rolling = preSummary.specs.find((s) => s.id === STRATEGY_0193_ID)!.learning.rolling_evaluable_decisions
  assert.equal(pre0193Rolling, 0)

  const preEdge = await refreshStrategyMarginalEdgeV4(f.learningDb, '2026-11-30', {
    canonicalRunIds: { [f.signalDate]: f.producerRunId },
    pagePauseMs: 0,
  })
  const preRouteCal = await refreshStrategyRouteCalibration(f.learningDb, '2026-11-30', {
    canonicalRunIds: { [f.signalDate]: f.producerRunId },
  })

  // Apply relabel
  const applyReport = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: false,
    runId: 'relabel-apply-001',
  })
  assert.equal(applyReport.ok, true, JSON.stringify(applyReport))
  assert.equal(applyReport.aborted, false)
  assert.ok(applyReport.persisted)
  assert.equal(applyReport.persisted.matrix_rows, 15)
  assert.equal(applyReport.persisted.reference_rows, 5)
  assert.equal(applyReport.persisted.decision_log_0193_updated, 5)
  assert.equal(applyReport.persisted.parity_mismatch_rows, 0)
  assert.equal(applyReport.persisted.rebuild_v5_marked_pending, true)
  assert.ok(
    String(applyReport.persisted.updated_at) > String(preHeader.updated_at),
    `updated_at must advance: ${applyReport.persisted.updated_at} > ${preHeader.updated_at}`,
  )

  // Verify run header + summary_* refreshed atomically
  const postHeader = f.learningSql.prepare(
    'SELECT * FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any
  assert.equal(postHeader.labeler_version, STRATEGY_FORMAL_LABELER_VERSION)
  const postRunSummary = await readMatrixRunSummary(
    f.learningDb, f.signalDate, f.producerRunId, STRATEGY_AFFINITY_CHALLENGER_VERSION,
  )
  assert.ok(postRunSummary)
  assert.equal(postRunSummary.matrixRows, 15)
  assert.equal(postRunSummary.contractRows, 15)
  assert.equal(postRunSummary.evaluableRows, Number(preHeader.summary_evaluable_rows) + 4)
  assert.equal(postRunSummary.matchedRows, Number(preHeader.summary_matched_rows) + 3)

  // Verify historical observed columns on selection_reference_snapshots_v1 are preserved!
  const ref2330 = f.learningSql.prepare(
    `SELECT strategy_labeler_version, ml_evaluated, final_signal, allocation_selected, pending_buy_candidate
       FROM selection_reference_snapshots_v1
      WHERE signal_date=? AND producer_run_id=? AND symbol='2330'`,
  ).get(f.signalDate, f.producerRunId) as any
  assert.equal(ref2330.strategy_labeler_version, STRATEGY_FORMAL_LABELER_VERSION)
  assert.equal(ref2330.ml_evaluated, 1)
  assert.equal(ref2330.final_signal, 'BUY')
  assert.equal(ref2330.allocation_selected, 1)
  assert.equal(ref2330.pending_buy_candidate, 1)

  // Verify cross-strategy position_weight updated on 2330 (0193 co-hit) and unchanged on 2454 (no 0193 hit)
  const pre2330Trend = preMatrix.find((r) => r.symbol === '2330' && r.strategy_id === 'strat_trend_alpha')!
  const post2330Trend = f.learningSql.prepare(
    `SELECT position_weight FROM strategy_label_matrix_v4
      WHERE signal_date=? AND producer_run_id=? AND symbol='2330' AND strategy_id='strat_trend_alpha'`,
  ).get(f.signalDate, f.producerRunId) as any
  assert.ok(post2330Trend.position_weight < pre2330Trend.position_weight, '2330 trend weight should share with 0193')
  const pre2454Trend = preMatrix.find((r) => r.symbol === '2454' && r.strategy_id === 'strat_trend_alpha')!
  const post2454Trend = f.learningSql.prepare(
    `SELECT position_weight FROM strategy_label_matrix_v4
      WHERE signal_date=? AND producer_run_id=? AND symbol='2454' AND strategy_id='strat_trend_alpha'`,
  ).get(f.signalDate, f.producerRunId) as any
  assert.equal(post2454Trend.position_weight, pre2454Trend.position_weight)

  // Verify 0193 strategy_decision_log updated with json_patch neutral_relabel stamp
  const postDec2330 = f.learningSql.prepare(
    `SELECT evaluable, evaluability_status, unavailable_reason, matched, match_score, reason_code, evidence_json
       FROM strategy_decision_log WHERE date=? AND symbol='2330' AND strategy_id=?`,
  ).get(f.signalDate, STRATEGY_0193_ID) as any
  assert.equal(postDec2330.evaluable, 1)
  assert.equal(postDec2330.evaluability_status, 'EVALUABLE')
  assert.equal(postDec2330.unavailable_reason, null)
  assert.equal(postDec2330.matched, 1)
  assert.ok(postDec2330.match_score > 0)
  assert.equal(postDec2330.reason_code, 'strategy_spec_matched')
  const parsedEvidence = JSON.parse(postDec2330.evidence_json)
  assert.equal(parsedEvidence.original_source, 'screener_v3')
  assert.deepEqual(parsedEvidence.neutral_relabel, {
    from_labeler: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    to_labeler: STRATEGY_FORMAL_LABELER_VERSION,
    run_id: 'relabel-apply-001',
  })

  // Parity check passes cleanly
  const parityAfterRelabel = await assertCanonicalStrategyDecisionGridParity(f.learningDb, {
    date: f.signalDate,
    canonicalProducerRunId: f.producerRunId,
  })
  assert.equal(parityAfterRelabel.mismatchRows, 0)

  // === DOWNSTREAM DIRTY DETECTION AUDIT (SPEC §2 PR-B #3 — ALL 6 CONSUMERS!) ===
  // 1. V5 rebuild selector picks up relabeled date cleanly
  const pendingV5Dates = await listHistoricalStrategyEvidenceV5Dates(f.learningDb, {
    asOfDate: '2026-11-30',
    maxDates: 5,
    resolveCanonicalScreenerRunIds: async () => ({ [f.signalDate]: f.producerRunId }),
  })
  assert.deepEqual(pendingV5Dates, [f.signalDate])

  // 2. Promotion gate rolling_evaluable_decisions + daily_stats + head immediately rose (+4)!
  const postSummary = await buildStrategyLearningSummary(f.learningDb, f.signalDate)
  const post0193Learning = postSummary.specs.find((s) => s.id === STRATEGY_0193_ID)!.learning
  assert.equal(post0193Learning.rolling_evaluable_decisions, 4)
  assert.equal(post0193Learning.rolling_matched, 3)

  // 3. Reward ledger picks up the 3 new mature v4 0193 hits
  const rewardSources = await listStrategyRewardSourceRows(f.learningDb, {
    endDate: '2026-11-30',
    canonicalRunIds: { [f.signalDate]: f.producerRunId },
    pagePauseMs: 0,
  })
  assert.equal(rewardSources.filter((r) => r.strategy_id === STRATEGY_0193_ID).length, 3)
  const rewardRefresh = await refreshStrategyRewardLedger(f.learningDb, {
    endDate: '2026-11-30',
    dryRun: false,
    canonicalRunIds: { [f.signalDate]: f.producerRunId },
  })
  assert.ok(rewardRefresh.ledger_rows.some((r) => r.strategy_id === STRATEGY_0193_ID && r.samples === 3))

  // 4. Marginal edge v4 fingerprint changes & recomputes with 0193 v4 hits
  const postEdge = await refreshStrategyMarginalEdgeV4(f.learningDb, '2026-11-30', {
    canonicalRunIds: { [f.signalDate]: f.producerRunId },
    pagePauseMs: 0,
  })
  assert.notEqual(postEdge.runId, preEdge.runId, 'marginal edge v4 fingerprint must change after 0193 relabel')

  // 5. Redundancy OOF return loader picks up the 3 newly relabeled v4 0193 hits!
  const oofReturns = await loadMatureStrategyOofReturns(
    f.learningDb, '2026-11-30', { [f.signalDate]: f.producerRunId },
  )
  assert.equal(oofReturns[STRATEGY_0193_ID]?.length, 1)
  assert.equal(oofReturns[STRATEGY_0193_ID]?.[0]?.signal_date, f.signalDate)
  assert.equal(oofReturns[STRATEGY_0193_ID]?.[0]?.sample_count, 3)

  // 6. canonical_selection_labels_v4 dirty check stays clean on unchanged geometry; route calibration stays intact
  const dirtyCanonical = await f.learningDb.prepare(CANONICAL_DIRTY_COHORTS_SQL).bind(
    '2026-11-30', SELECTION_REFERENCE_CONTRACT_VERSION, 'selection-reference-snapshot-v3',
    'price-horizon-v1', '2026-11-30',
    'price_horizon_labels_v1:finlab_canonical_adjusted_price_lineage_v4', 18,
  ).all()
  assert.equal((dirtyCanonical.results ?? []).length, 0)
  const postRouteCal = await refreshStrategyRouteCalibration(f.learningDb, '2026-11-30', {
    canonicalRunIds: { [f.signalDate]: f.producerRunId },
  })
  assert.equal(postRouteCal.runId, preRouteCal.runId, 'historical observed route scores remain untouched')

  // === RESTORE MODE (SPEC §5.4 ROLLBACK: DRY-RUN + APPLY VIA R2 JSONL BUNDLE) ===
  const restorePayload: NeutralRelabelRestorePayload = {
    run_header: {
      producer_run_id: preHeader.producer_run_id,
      signal_date: preHeader.signal_date,
      reference_candidate_count: Number(preHeader.reference_candidate_count),
      strategy_count: Number(preHeader.strategy_count),
      expected_cell_count: Number(preHeader.expected_cell_count),
      strategy_registry_checksum: preHeader.strategy_registry_checksum,
      labeler_version: preHeader.labeler_version,
      reference_contract_version: preHeader.reference_contract_version,
      evidence_artifact_id: preHeader.evidence_artifact_id,
    },
    matrix_rows: preMatrix,
    decision_log_rows: pre0193Decs,
  }
  // S1: Capture full learning DB state before restore dry-run and prove ZERO writes!
  const snapLearningState = () => ({
    runs: f.learningSql.prepare('SELECT * FROM strategy_label_matrix_runs_v4 ORDER BY signal_date, producer_run_id').all(),
    matrix: f.learningSql.prepare('SELECT * FROM strategy_label_matrix_v4 ORDER BY signal_date, symbol, strategy_id, strategy_version').all(),
    refs: f.learningSql.prepare('SELECT * FROM selection_reference_snapshots_v1 ORDER BY signal_date, symbol').all(),
    decs: f.learningSql.prepare('SELECT * FROM strategy_decision_log ORDER BY date, symbol, strategy_id').all(),
    v5: f.learningSql.prepare('SELECT * FROM strategy_evidence_rebuild_runs_v5 ORDER BY signal_date').all(),
  })
  const beforeRestoreDryRunState = snapLearningState()

  const restoreDryRun = await runStrategyNeutralRestoreForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: true,
    restorePayload,
  })
  assert.equal(restoreDryRun.ok, true, JSON.stringify(restoreDryRun))
  assert.equal(restoreDryRun.dry_run, true)
  assert.equal(restoreDryRun.matrix_cells_to_restore, 15)
  assert.equal(restoreDryRun.s0193_evaluable_to_revert, 4)
  assert.equal(restoreDryRun.s0193_hits_to_revert, 3)
  assert.equal(restoreDryRun.decision_log_rows_to_restore, 5)
  assert.deepEqual(snapLearningState(), beforeRestoreDryRunState, 'restore dry-run MUST perform zero DB writes')

  // Save JSONL backup bundle into R2 and restore from R2 key!
  const jsonlBundle = [
    JSON.stringify({ kind: 'run_header', data: restorePayload.run_header }),
    ...restorePayload.matrix_rows.map((row) => JSON.stringify({ kind: 'matrix_row', data: row })),
    ...restorePayload.decision_log_rows.map((row) => JSON.stringify({ kind: 'decision_log_row', data: row })),
  ].join('\n')
  const restoreKey = `backups/relabel-0193/${f.signalDate}.jsonl`
  f.r2.objects.set(restoreKey, jsonlBundle)

  const restoreApply = await runStrategyNeutralRestoreForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: false,
    runId: 'restore-apply-001',
    restoreR2Key: restoreKey,
  })
  assert.equal(restoreApply.ok, true, JSON.stringify(restoreApply))
  assert.ok(restoreApply.persisted)
  assert.equal(restoreApply.persisted.matrix_rows, 15)
  assert.equal(restoreApply.persisted.decision_log_0193_restored, 5)
  assert.equal(restoreApply.persisted.parity_mismatch_rows, 0)
  assert.ok(
    String(restoreApply.persisted.updated_at) > String(applyReport.persisted.updated_at),
    'restore must also strictly advance updated_at',
  )

  const restoredHeader = f.learningSql.prepare(
    'SELECT labeler_version FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any
  assert.equal(restoredHeader.labeler_version, STRATEGY_FORMAL_LABELER_PRIOR_VERSION)
  const restored0193Decs = f.learningSql.prepare(
    'SELECT date, symbol, strategy_id, strategy_version, evaluable, evaluability_status, unavailable_reason, evaluation_contract_version, matched, match_score, reason_code, evidence_json FROM strategy_decision_log WHERE date=? AND strategy_id=? ORDER BY symbol',
  ).all(f.signalDate, STRATEGY_0193_ID)
  assert.deepEqual(restored0193Decs, pre0193Decs)
  const restoredSummary = await buildStrategyLearningSummary(f.learningDb, f.signalDate)
  assert.equal(restoredSummary.specs.find((s) => s.id === STRATEGY_0193_ID)!.learning.rolling_evaluable_decisions, 0)
})

test('Tier 2 fallback reads verified screener_funnel_chunk items when atomic_strategy_source is absent', async () => {
  const f = await seedNeutralRelabelFixture({ includeAtomicSource: false })
  const report = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: true,
  })
  assert.equal(report.ok, true, JSON.stringify(report))
  assert.equal(report.raw_signal_source, 'screener_funnel_chunks')
  assert.equal(report.chunk_count, 2)
  assert.ok(report.r2_read_bytes > 500)
  assert.equal(report.s0193_newly_evaluable, 4)
  assert.equal(report.s0193_new_hits, 3)
  assert.equal(report.other_strategy_diffs, 0)
})

test('missing raw signals for ANY reference symbol aborts day with 0 writes', async () => {
  const f = await seedNeutralRelabelFixture({ dropRawSignalSymbol: '2454' })
  const beforeLabeler = (f.learningSql.prepare(
    'SELECT labeler_version FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any).labeler_version

  const report = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: false,
  })
  assert.equal(report.ok, false)
  assert.equal(report.aborted, true)
  assert.match(String(report.abort_reason), /^neutral_relabel_missing_raw_signals:.*2454/)

  const afterLabeler = (f.learningSql.prepare(
    'SELECT labeler_version FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any).labeler_version
  assert.equal(afterLabeler, beforeLabeler)
})

test('dates below 2026-10-30 or released floor are rejected with 0 writes', async () => {
  const f = await seedNeutralRelabelFixture({ releasedFloor: '2026-10-30' })
  const report = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: '2026-10-21',
    dryRun: false,
  })
  assert.equal(report.ok, false)
  assert.equal(report.aborted, true)
  assert.match(String(report.abort_reason), /^neutral_relabel_date_below_released_floor:2026-10-21/)
})

test('all 3 strict invariants reject violations and abort day with 0 writes', async () => {
  const f = await seedNeutralRelabelFixture()
  const baseCell = (overrides: Partial<StrategyLabelMatrixRowV4>): StrategyLabelMatrixRowV4 => ({
    signal_date: SIGNAL_DATE,
    symbol: '2330',
    producer_run_id: PRODUCER_RUN_ID,
    strategy_id: 'strat_trend_alpha',
    strategy_version: 'v1',
    strategy_status: 'active',
    alpha_bucket: 'trend',
    family_id: 'trend_family',
    production_owner: 1,
    strategy_hit: 1,
    pre_regime_setup_hit: 1,
    regime_eligible: 1,
    formal_veto_reason: null,
    counterfactual_affinity: 60,
    counterfactual_production_effect: 0,
    weak_label: 0.6,
    affinity: 60,
    affinity_version: 'strategy-raw-quality-affinity-v1',
    match_strength: 0.8,
    threshold_margin: 0.2,
    affinity_evidence_count: 2,
    position_weight: 1,
    challenger_affinity: 80,
    challenger_affinity_version: STRATEGY_AFFINITY_CHALLENGER_VERSION,
    challenger_position_weight: 1,
    overlap: 0.15,
    evaluable: 1,
    evaluability_status: 'EVALUABLE',
    unavailable_reason: null,
    labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    strategy_registry_checksum: 'chk',
    ...overrides,
  })

  // Invariant 1: non-0193 strategy hit flips
  const inv1 = evaluateNeutralRelabelInvariants(
    [baseCell({ symbol: '2330', strategy_id: 'strat_trend_alpha', strategy_hit: 1 })],
    [baseCell({ symbol: '2330', strategy_id: 'strat_trend_alpha', strategy_hit: 0, labeler_version: STRATEGY_FORMAL_LABELER_VERSION })],
  )
  assert.equal(inv1.ok, false)
  assert.equal(inv1.otherStrategyDiffs, 1)
  assert.match(inv1.violations[0], /^other_strategy_evaluable_or_hit_changed:/)

  // Invariant 2a: 0193 non-neutral cell flips 0 -> 1
  const inv2a = evaluateNeutralRelabelInvariants(
    [baseCell({
      symbol: '2881', strategy_id: STRATEGY_0193_ID, evaluable: 0,
      evaluability_status: 'MISSING_SOURCE', unavailable_reason: 'missing_feature_ref:margin_balance', strategy_hit: 0,
    })],
    [baseCell({
      symbol: '2881', strategy_id: STRATEGY_0193_ID, evaluable: 1,
      evaluability_status: 'EVALUABLE', unavailable_reason: null, strategy_hit: 0,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(inv2a.ok, false)
  assert.match(inv2a.violations[0], /^s0193_non_neutral_evaluable_flip:/)

  // Invariant 2b: 0193 evaluable regresses 1 -> 0
  const inv2b = evaluateNeutralRelabelInvariants(
    [baseCell({ symbol: '2330', strategy_id: STRATEGY_0193_ID, evaluable: 1, strategy_hit: 0 })],
    [baseCell({
      symbol: '2330', strategy_id: STRATEGY_0193_ID, evaluable: 0,
      evaluability_status: 'MISSING_SOURCE', unavailable_reason: 'missing_feature_ref:margin_balance', strategy_hit: 0,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(inv2b.ok, false)
  assert.match(inv2b.violations[0], /^s0193_evaluable_regressed:/)

  // Invariant 3: affinity / position_weight changes on symbol where 0193 hit did NOT change
  const inv3 = evaluateNeutralRelabelInvariants(
    [
      baseCell({ symbol: '2454', strategy_id: STRATEGY_0193_ID, evaluable: 0, evaluability_status: 'MISSING_SOURCE', unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON, pre_regime_setup_hit: 0, strategy_hit: 0, counterfactual_affinity: 0, match_strength: 0, affinity: 0, position_weight: 0 }),
      baseCell({ symbol: '2454', strategy_id: 'strat_trend_alpha', strategy_hit: 1, position_weight: 1.0 }),
    ],
    [
      baseCell({ symbol: '2454', strategy_id: STRATEGY_0193_ID, evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, pre_regime_setup_hit: 0, strategy_hit: 0, counterfactual_affinity: 0, match_strength: 0, affinity: 0, position_weight: 0, labeler_version: STRATEGY_FORMAL_LABELER_VERSION }),
      baseCell({ symbol: '2454', strategy_id: 'strat_trend_alpha', strategy_hit: 1, position_weight: 0.75, labeler_version: STRATEGY_FORMAL_LABELER_VERSION }),
    ],
  )
  assert.equal(inv3.ok, false)
  assert.match(inv3.violations[0], /^field_changed_without_s0193_hit_change:2454:strat_trend_alpha:position_weight/)

  // End-to-end tamper in DB: corrupt one non-0193 cell's strategy_hit -> apply aborts with 0 writes!
  f.learningSql.prepare(`
    UPDATE strategy_label_matrix_v4
       SET strategy_hit = 0
     WHERE signal_date = ? AND producer_run_id = ? AND symbol = '2454' AND strategy_id = 'strat_trend_alpha'
  `).run(f.signalDate, f.producerRunId)
  const aborted = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: false,
  })
  assert.equal(aborted.ok, false)
  assert.equal(aborted.aborted, true)
  assert.match(String(aborted.abort_reason), /^neutral_relabel_invariant_violation:/)
  const stillV3 = (f.learningSql.prepare(
    'SELECT labeler_version FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any).labeler_version
  assert.equal(stillV3, STRATEGY_FORMAL_LABELER_PRIOR_VERSION)
})

test('POST /api/admin/strategy/neutral-sentiment-relabel enforces validation, X-Confirm gate, dry-run, queue fan-out, and restore', async () => {
  const f = await seedNeutralRelabelFixture()
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: 'Bearer test-service-token',
  }

  // Unauthenticated rejected
  const unauth = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ signal_dates: [f.signalDate] }),
  }, f.env)
  assert.equal(unauth.status, 401)

  // Validation: empty dates, > 5 dates, invalid format
  const emptyRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: [] }),
  }, f.env)
  assert.equal(emptyRes.status, 400)

  const tooManyRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({
      signal_dates: ['2026-10-30', '2026-11-03', '2026-11-09', '2026-11-11', '2026-11-13', '2026-11-16'],
    }),
  }, f.env)
  assert.equal(tooManyRes.status, 400)

  const badDateRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: ['not-a-date'] }),
  }, f.env)
  assert.equal(badDateRes.status, 400)

  // Default dry_run: true returns 200 with totals & 0 queue sends
  const dryRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: [f.signalDate] }),
  }, f.env)
  assert.equal(dryRes.status, 200)
  const dryBody = await dryRes.json() as any
  assert.equal(dryBody.success, true)
  assert.equal(dryBody.mode, 'dry_run')
  assert.equal(dryBody.totals.s0193_newly_evaluable, 4)
  assert.equal(dryBody.totals.s0193_new_hits, 3)
  assert.equal(dryBody.totals.other_strategy_diffs, 0)
  assert.equal(f.sentQueueBatches.length, 0)

  // Non-dry-run without X-Confirm-Strategy-Learning: true -> 400, 0 queue sends
  const noConfirmRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: [f.signalDate], dry_run: false }),
  }, f.env)
  assert.equal(noConfirmRes.status, 400)
  assert.equal(f.sentQueueBatches.length, 0)

  // Non-dry-run WITH X-Confirm-Strategy-Learning: true -> 202 queued, 1 message per day
  const queuedRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: { ...authHeaders, 'X-Confirm-Strategy-Learning': 'true' },
    body: JSON.stringify({ signal_dates: [f.signalDate, '2026-11-19'], dry_run: false }),
  }, f.env)
  assert.equal(queuedRes.status, 202)
  const queuedBody = await queuedRes.json() as any
  assert.equal(queuedBody.mode, 'queued')
  assert.deepEqual(queuedBody.queued_dates, [f.signalDate, '2026-11-19'])
  assert.equal(f.sentQueueBatches.length, 1)
  assert.equal(f.sentQueueBatches[0].length, 2)
  assert.equal((f.sentQueueBatches[0][0] as any).body.type, 'strategy_neutral_relabel')
  assert.equal((f.sentQueueBatches[0][0] as any).body.triggerTime, f.signalDate)
  assert.equal((f.sentQueueBatches[0][1] as any).body.triggerTime, '2026-11-19')

  // Restore mode with R2 key queues restore message (202)
  const restoreQueueRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: { ...authHeaders, 'X-Confirm-Strategy-Learning': 'true' },
    body: JSON.stringify({
      mode: 'restore',
      signal_date: f.signalDate,
      dry_run: false,
      restore_r2_key: `backups/relabel-0193/${f.signalDate}.jsonl`,
    }),
  }, f.env)
  assert.equal(restoreQueueRes.status, 202)
  assert.equal((f.sentQueueBatches[1][0] as any).body.neutralRelabelMode, 'restore')
  assert.equal(
    (f.sentQueueBatches[1][0] as any).body.neutralRelabelRestoreR2Key,
    `backups/relabel-0193/${f.signalDate}.jsonl`,
  )
})

test('queue message type and orchestrator handler contract for strategy_neutral_relabel', () => {
  const typesSource = readFileSync(new URL('../types.ts', import.meta.url), 'utf8')
  const orchestratorSource = readFileSync(new URL('./updateOrchestrator.ts', import.meta.url), 'utf8')
  const routesSource = readFileSync(new URL('../routes/adminWriteRoutes.ts', import.meta.url), 'utf8')

  assert.match(typesSource, /\|\s*'strategy_neutral_relabel'/)
  assert.match(orchestratorSource, /if \(msg\.type === 'strategy_neutral_relabel'\)/)
  assert.match(orchestratorSource, /runStrategyNeutralRelabelForDate/)
  assert.match(orchestratorSource, /runStrategyNeutralRestoreForDate/)
  assert.match(routesSource, /\/api\/admin\/strategy\/neutral-sentiment-relabel/)
  assert.match(routesSource, /X-Confirm-Strategy-Learning/)
})

test('processUpdateBatch executes strategy_neutral_relabel queue messages for relabel and R2 restore end-to-end', async () => {
  const f = await seedNeutralRelabelFixture()
  const preHeader = f.learningSql.prepare(
    'SELECT * FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?',
  ).get(f.producerRunId) as any
  const preMatrix = f.learningSql.prepare(
    'SELECT * FROM strategy_label_matrix_v4 WHERE signal_date=? AND producer_run_id=? ORDER BY symbol, strategy_id, strategy_version',
  ).all(f.signalDate, f.producerRunId) as any[]
  const pre0193Decs = f.learningSql.prepare(
    'SELECT date, symbol, strategy_id, strategy_version, evaluable, evaluability_status, unavailable_reason, evaluation_contract_version, matched, match_score, reason_code, evidence_json FROM strategy_decision_log WHERE date=? AND strategy_id=? ORDER BY symbol',
  ).all(f.signalDate, STRATEGY_0193_ID) as any[]

  // 1. Queue relabel message
  await processUpdateBatch({
    type: 'strategy_neutral_relabel',
    cursor: 0,
    triggerTime: f.signalDate,
    runId: 'queue-relabel-001',
    neutralRelabelMode: 'relabel',
  }, f.env, {} as any)
  assert.equal(
    (f.learningSql.prepare('SELECT labeler_version FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?').get(f.producerRunId) as any).labeler_version,
    STRATEGY_FORMAL_LABELER_VERSION,
  )

  // 2. Queue restore message via R2 backup key
  const restoreKey = `backups/relabel-0193/${f.signalDate}-queue.json`
  f.r2.objects.set(restoreKey, JSON.stringify({
    run_header: {
      producer_run_id: preHeader.producer_run_id,
      signal_date: preHeader.signal_date,
      reference_candidate_count: Number(preHeader.reference_candidate_count),
      strategy_count: Number(preHeader.strategy_count),
      expected_cell_count: Number(preHeader.expected_cell_count),
      strategy_registry_checksum: preHeader.strategy_registry_checksum,
      labeler_version: preHeader.labeler_version,
      reference_contract_version: preHeader.reference_contract_version,
      evidence_artifact_id: preHeader.evidence_artifact_id,
    },
    matrix_rows: preMatrix,
    decision_log_rows: pre0193Decs,
  }))
  await processUpdateBatch({
    type: 'strategy_neutral_relabel',
    cursor: 0,
    triggerTime: f.signalDate,
    runId: 'queue-restore-001',
    neutralRelabelMode: 'restore',
    neutralRelabelRestoreR2Key: restoreKey,
  }, f.env, {} as any)
  assert.equal(
    (f.learningSql.prepare('SELECT labeler_version FROM strategy_label_matrix_runs_v4 WHERE producer_run_id=?').get(f.producerRunId) as any).labeler_version,
    STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
  )
})

test('F1: regime-ineligible neutral day (0193 regime_eligible=0) passes invariants cleanly while rejecting regime/veto tampering', async () => {
  // Models prod 11/16, 11/19, 11/25 where 0193 does not support the active regime:
  // pre_regime_setup_hit flips 0->1, formal_veto_reason becomes unsupported_regime:sideways,
  // counterfactual_affinity rises > 0, yet strategy_hit stays 0 and selection stays unchanged.
  const f = await seedNeutralRelabelFixture({
    signalDate: '2026-11-16',
    regime: 'sideways',
    s0193SupportedRegimes: ['bull'],
  })

  const dryReport = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: true,
  })
  assert.equal(dryReport.ok, true, JSON.stringify(dryReport))
  assert.equal(dryReport.aborted, false)
  assert.equal(dryReport.s0193_newly_evaluable, 4)
  assert.equal(dryReport.s0193_new_hits, 0)
  assert.equal(dryReport.s0193_hit_changed_symbols, 0)
  assert.equal(dryReport.other_strategy_diffs, 0)
  assert.equal(dryReport.selection_delta.selected_symbols_changed, 0)
  assert.deepEqual(dryReport.invariant_violations, [])

  // Apply on regime-ineligible day persists formal_veto_reason & counterfactual_affinity with strategy_hit=0
  const applyReport = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: false,
    runId: 'relabel-regime-veto-001',
  })
  assert.equal(applyReport.ok, true, JSON.stringify(applyReport))
  const row2330 = f.learningSql.prepare(`
    SELECT evaluable, regime_eligible, pre_regime_setup_hit, strategy_hit, formal_veto_reason, counterfactual_affinity
      FROM strategy_label_matrix_v4
     WHERE signal_date=? AND producer_run_id=? AND symbol='2330' AND strategy_id=?
  `).get(f.signalDate, f.producerRunId, STRATEGY_0193_ID) as any
  assert.equal(row2330.evaluable, 1)
  assert.equal(row2330.regime_eligible, 0)
  assert.equal(row2330.pre_regime_setup_hit, 1)
  assert.equal(row2330.strategy_hit, 0)
  assert.equal(row2330.formal_veto_reason, 'unsupported_regime:sideways')
  assert.ok(Number(row2330.counterfactual_affinity) > 0)

  // Negative invariant assertions on 0193 regime-ineligible cell
  const base0193 = (overrides: Partial<StrategyLabelMatrixRowV4>): StrategyLabelMatrixRowV4 => ({
    signal_date: '2026-11-16',
    symbol: '2330',
    producer_run_id: f.producerRunId,
    strategy_id: STRATEGY_0193_ID,
    strategy_version: 'v1',
    strategy_status: 'active',
    alpha_bucket: 'trend',
    family_id: 'trend_family',
    production_owner: 1,
    strategy_hit: 0,
    pre_regime_setup_hit: 0,
    regime_eligible: 0,
    formal_veto_reason: null,
    counterfactual_affinity: 0,
    counterfactual_production_effect: 0,
    weak_label: 0,
    affinity: 0,
    affinity_version: 'strategy-raw-quality-affinity-v1',
    match_strength: 0,
    threshold_margin: 0,
    affinity_evidence_count: 0,
    position_weight: 0,
    challenger_affinity: 0,
    challenger_affinity_version: STRATEGY_AFFINITY_CHALLENGER_VERSION,
    challenger_position_weight: 0,
    overlap: 0,
    evaluable: 0,
    evaluability_status: 'MISSING_SOURCE',
    unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
    labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    strategy_registry_checksum: 'chk',
    ...overrides,
  })

  // 1. regime_eligible flips 0 -> 1 -> MUST abort!
  const regimeFlip = evaluateNeutralRelabelInvariants(
    [base0193({ regime_eligible: 0 })],
    [base0193({
      evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null,
      regime_eligible: 1, pre_regime_setup_hit: 0, strategy_hit: 0, formal_veto_reason: null,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(regimeFlip.ok, false)
  assert.match(regimeFlip.violations[0], /^s0193_regime_eligible_changed:/)

  // 2. strategy_hit becomes 1 when regime_eligible=0 -> MUST abort!
  const hitOnIneligible = evaluateNeutralRelabelInvariants(
    [base0193({ regime_eligible: 0 })],
    [base0193({
      evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null,
      regime_eligible: 0, pre_regime_setup_hit: 1, strategy_hit: 1, formal_veto_reason: 'unsupported_regime:sideways',
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(hitOnIneligible.ok, false)
  assert.ok(hitOnIneligible.violations.some((v) => v.startsWith('s0193_strategy_hit_regime_inconsistent:')))

  // 3. formal_veto_reason missing/wrong when pre_regime_setup_hit=1 & regime_eligible=0 -> MUST abort!
  const badVeto = evaluateNeutralRelabelInvariants(
    [base0193({ regime_eligible: 0 })],
    [base0193({
      evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null,
      regime_eligible: 0, pre_regime_setup_hit: 1, strategy_hit: 0, formal_veto_reason: 'other_reason',
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(badVeto.ok, false)
  assert.match(badVeto.violations[0], /^s0193_formal_veto_reason_invalid:/)

  // 4. formal_veto_reason unexpected when pre_regime_setup_hit=0 -> MUST abort!
  const unexpectedVeto = evaluateNeutralRelabelInvariants(
    [base0193({ regime_eligible: 0 })],
    [base0193({
      evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null,
      regime_eligible: 0, pre_regime_setup_hit: 0, strategy_hit: 0, formal_veto_reason: 'unsupported_regime:sideways',
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(unexpectedVeto.ok, false)
  assert.match(unexpectedVeto.violations[0], /^s0193_unexpected_formal_veto_reason:/)

  // 5. Non-0193 strategy changing pre_regime_setup_hit / formal_veto_reason STILL aborts!
  const non0193VetoChange = evaluateNeutralRelabelInvariants(
    [base0193({ strategy_id: 'strat_trend_alpha', evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, pre_regime_setup_hit: 0, regime_eligible: 0, formal_veto_reason: null })],
    [base0193({ strategy_id: 'strat_trend_alpha', evaluable: 1, evaluability_status: 'EVALUABLE', unavailable_reason: null, pre_regime_setup_hit: 1, regime_eligible: 0, formal_veto_reason: 'unsupported_regime:sideways', labeler_version: STRATEGY_FORMAL_LABELER_VERSION })],
  )
  assert.equal(non0193VetoChange.ok, false)
  assert.ok(non0193VetoChange.violations.some((v) => v.includes('strat_trend_alpha:pre_regime_setup_hit')))
})

test('S2: updateOrchestrator logs and acks deterministic aborts while throwing transient errors for retry', async () => {
  assert.equal(isDeterministicNeutralRelabelAbort('neutral_relabel_invariant_violation:foo'), true)
  assert.equal(isDeterministicNeutralRelabelAbort('neutral_relabel_date_below_released_floor:2026-10-21'), true)
  assert.equal(isDeterministicNeutralRelabelAbort('neutral_relabel_r2_source_read_failed:r2_cf_api_get_http_503'), false)
  assert.equal(isDeterministicNeutralRelabelAbort('neutral_relabel_r2_source_read_failed:HTTP 429 overloaded'), false)
  assert.equal(isDeterministicNeutralRelabelAbort(null), false)

  const f = await seedNeutralRelabelFixture()

  // Deterministic abort (below released floor): must resolve (ack) without throwing into 8 retries + DLQ
  const logged: string[] = []
  const origError = console.error
  console.error = (...args: unknown[]) => { logged.push(args.map(String).join(' ')) }
  try {
    await processUpdateBatch({
      type: 'strategy_neutral_relabel',
      cursor: 0,
      triggerTime: '2026-10-21',
      runId: 'queue-deterministic-abort',
      neutralRelabelMode: 'relabel',
    }, f.env, {} as any)
  } finally {
    console.error = origError
  }
  assert.ok(logged.some((line) => line.includes('strategy_neutral_relabel_deterministic_abort') && line.includes('2026-10-21')))

  // Transient error (R2 503): must throw so UPDATE_QUEUE retries!
  const transientEnv = {
    ...f.env,
    ARTIFACTS: {
      async get() {
        throw new Error('HTTP 503 overloaded')
      },
    },
  }
  await assert.rejects(
    () => processUpdateBatch({
      type: 'strategy_neutral_relabel',
      cursor: 0,
      triggerTime: f.signalDate,
      runId: 'queue-transient-error',
      neutralRelabelMode: 'relabel',
    }, transientEnv, {} as any),
    /strategy_neutral_relabel_failed:relabel:2026-11-18:neutral_relabel_r2_source_read_failed:2026-11-18:HTTP 503 overloaded/,
  )
})

test('S3: idempotent apply retry preserves from_labeler=v3 and original run_id instead of stamping v4', async () => {
  const f = await seedNeutralRelabelFixture()
  const pre2330 = f.learningSql.prepare(
    `SELECT evaluable, evaluability_status, unavailable_reason, matched, match_score, reason_code, evidence_json
       FROM strategy_decision_log WHERE date=? AND symbol='2330' AND strategy_id=?`,
  ).get(f.signalDate, STRATEGY_0193_ID) as any

  // First apply succeeds
  const firstApply = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: false,
    runId: 'attempt-1',
  })
  assert.equal(firstApply.ok, true)

  // Simulate partial failure after matrix became v4: revert 2330's decision log back to pre-relabel v3 state
  f.learningSql.prepare(`
    UPDATE strategy_decision_log
       SET evaluable=?, evaluability_status=?, unavailable_reason=?, matched=?, match_score=?, reason_code=?, evidence_json=?
     WHERE date=? AND symbol='2330' AND strategy_id=?
  `).run(
    pre2330.evaluable, pre2330.evaluability_status, pre2330.unavailable_reason,
    pre2330.matched, pre2330.match_score, pre2330.reason_code, pre2330.evidence_json,
    f.signalDate, STRATEGY_0193_ID,
  )

  // Retry apply with matrix already at v4
  const retryApply = await runStrategyNeutralRelabelForDate(f.env, {
    signalDate: f.signalDate,
    dryRun: false,
    runId: 'attempt-2',
  })
  assert.equal(retryApply.ok, true, JSON.stringify(retryApply))
  assert.equal(retryApply.from_labeler_version, STRATEGY_FORMAL_LABELER_VERSION)

  // Already-stamped symbol (2317) preserves original from_labeler=v3 AND original run_id=attempt-1
  const dec2317 = JSON.parse((f.learningSql.prepare(
    `SELECT evidence_json FROM strategy_decision_log WHERE date=? AND symbol='2317' AND strategy_id=?`,
  ).get(f.signalDate, STRATEGY_0193_ID) as any).evidence_json)
  assert.deepEqual(dec2317.neutral_relabel, {
    from_labeler: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    to_labeler: STRATEGY_FORMAL_LABELER_VERSION,
    run_id: 'attempt-1',
  })

  // Newly repaired symbol (2330) gets from_labeler=v3 (NEVER v4!) and run_id=attempt-2
  const dec2330 = JSON.parse((f.learningSql.prepare(
    `SELECT evidence_json FROM strategy_decision_log WHERE date=? AND symbol='2330' AND strategy_id=?`,
  ).get(f.signalDate, STRATEGY_0193_ID) as any).evidence_json)
  assert.deepEqual(dec2330.neutral_relabel, {
    from_labeler: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    to_labeler: STRATEGY_FORMAL_LABELER_VERSION,
    run_id: 'attempt-2',
  })
})

test('S4: rebuild_v5 UPDATE error propagates instead of being swallowed so queue retries', async () => {
  const f = await seedNeutralRelabelFixture()
  const basePrepare = f.learningDb.prepare.bind(f.learningDb)
  const failingLearningDb = {
    ...f.learningDb,
    prepare(sql: string) {
      if (sql.includes('UPDATE strategy_evidence_rebuild_runs_v5')) {
        const failStmt = {
          bind() { return failStmt },
          async run() { throw new Error('D1_TRANSIENT_V5_UPDATE_FAILED') },
          async all() { throw new Error('D1_TRANSIENT_V5_UPDATE_FAILED') },
          async first() { throw new Error('D1_TRANSIENT_V5_UPDATE_FAILED') },
        }
        return failStmt as any
      }
      return basePrepare(sql)
    },
  } as unknown as D1Database

  await assert.rejects(
    () => runStrategyNeutralRelabelForDate({ ...f.env, LEARNING_DB: failingLearningDb }, {
      signalDate: f.signalDate,
      dryRun: false,
      runId: 'relabel-v5-fail',
    }),
    /D1_TRANSIENT_V5_UPDATE_FAILED/,
  )
})

test('S5: POST /api/admin/strategy/neutral-sentiment-relabel blocks non-dry-run during TW 01:00-07:00 freeze window (409)', async () => {
  // Boundary checks on helper
  assert.equal(isLearningWriteFreezeWindowTw(new Date('2026-11-18T16:59:00Z')).frozen, false) // TW 00:59
  assert.equal(isLearningWriteFreezeWindowTw(new Date('2026-11-18T17:00:00Z')).frozen, true)  // TW 01:00
  assert.equal(isLearningWriteFreezeWindowTw(new Date('2026-11-18T22:59:00Z')).frozen, true)  // TW 06:59
  assert.equal(isLearningWriteFreezeWindowTw(new Date('2026-11-18T23:00:00Z')).frozen, false) // TW 07:00

  const f = await seedNeutralRelabelFixture({
    testNowMs: Date.parse('2026-11-18T19:30:00Z'), // TW 03:30 (inside freeze window)
  })
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: 'Bearer test-service-token',
    'X-Confirm-Strategy-Learning': 'true',
  }

  // dry_run: true STILL allowed during TW 01:00-07:00
  const dryRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: [f.signalDate], dry_run: true }),
  }, f.env)
  assert.equal(dryRes.status, 200)

  // dry_run: false relabel blocked with 409 and 0 queue sends
  const frozenRelabel = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: [f.signalDate], dry_run: false }),
  }, f.env)
  assert.equal(frozenRelabel.status, 409)
  const frozenBody = await frozenRelabel.json() as any
  assert.equal(frozenBody.error, 'learning_write_freeze_window')
  assert.equal(frozenBody.tw_time, '03:30')
  assert.equal(f.sentQueueBatches.length, 0)

  // dry_run: false restore also blocked with 409
  const frozenRestore = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({
      mode: 'restore',
      signal_date: f.signalDate,
      dry_run: false,
      restore_r2_key: `backups/relabel-0193/${f.signalDate}.jsonl`,
    }),
  }, f.env)
  assert.equal(frozenRestore.status, 409)
  assert.equal(f.sentQueueBatches.length, 0)

  // At TW 07:00 (23:00Z), dry_run: false is allowed again (202)
  const unfrozenEnv = { ...f.env, __TEST_NOW_MS: Date.parse('2026-11-18T23:00:00Z') }
  const unfrozenRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: [f.signalDate], dry_run: false }),
  }, unfrozenEnv)
  assert.equal(unfrozenRes.status, 202)
  assert.equal(f.sentQueueBatches.length, 1)
})

test('CR r2 F2 + S12: F1 relaxation boundary negative cases (kills M1, M7, M3) and flipped-cell state lock', () => {
  const mkCell = (overrides: Partial<StrategyLabelMatrixRowV4> = {}): StrategyLabelMatrixRowV4 => ({
    signal_date: '2026-11-16',
    symbol: '2330',
    producer_run_id: 'prod-run-1',
    strategy_id: STRATEGY_0193_ID,
    strategy_version: 'v1',
    strategy_status: 'active',
    alpha_bucket: 'trend',
    family_id: 'trend_family',
    production_owner: 1,
    strategy_hit: 0,
    pre_regime_setup_hit: 0,
    regime_eligible: 1,
    formal_veto_reason: null,
    counterfactual_affinity: 0,
    counterfactual_production_effect: 0,
    weak_label: 0,
    affinity: 0,
    affinity_version: 'strategy-raw-quality-affinity-v1',
    match_strength: 0.2,
    threshold_margin: 0.1,
    affinity_evidence_count: 3,
    position_weight: 0,
    challenger_affinity: 0,
    challenger_affinity_version: STRATEGY_AFFINITY_CHALLENGER_VERSION,
    challenger_position_weight: 0,
    overlap: 0,
    evaluable: 1,
    evaluability_status: 'EVALUABLE',
    unavailable_reason: null,
    labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    strategy_registry_checksum: 'chk',
    ...overrides,
  })

  // F2(a) — kills M1: already-evaluable 0193 cell (evaluable 1->1, hit 0->0) MUST stay strict on match_strength
  const alreadyEvalMatchChange = evaluateNeutralRelabelInvariants(
    [mkCell({})],
    [mkCell({ match_strength: 0.9, labeler_version: STRATEGY_FORMAL_LABELER_VERSION })],
  )
  assert.equal(alreadyEvalMatchChange.ok, false, JSON.stringify(alreadyEvalMatchChange.violations))
  assert.ok(alreadyEvalMatchChange.violations.some((v) => v.includes('match_strength')))

  // F2(b) — kills M1: non-neutral unevaluable 0193 cell (evaluable 0->0) MUST stay strict on unavailable_reason
  const nonNeutralReasonChange = evaluateNeutralRelabelInvariants(
    [mkCell({ evaluable: 0, evaluability_status: 'MISSING_SOURCE', unavailable_reason: 'other_reason' })],
    [mkCell({
      evaluable: 0,
      evaluability_status: 'MISSING_SOURCE',
      unavailable_reason: 'changed_reason',
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(nonNeutralReasonChange.ok, false, JSON.stringify(nonNeutralReasonChange.violations))
  assert.ok(nonNeutralReasonChange.violations.some((v) => v.includes('unavailable_reason')))

  // F2(c) — kills M7: non-0193 strategy regime_eligible change MUST abort
  const otherStrategyRegimeChange = evaluateNeutralRelabelInvariants(
    [mkCell({ strategy_id: 'strat_trend_alpha', regime_eligible: 1 })],
    [mkCell({ strategy_id: 'strat_trend_alpha', regime_eligible: 0, labeler_version: STRATEGY_FORMAL_LABELER_VERSION })],
  )
  assert.equal(otherStrategyRegimeChange.ok, false, JSON.stringify(otherStrategyRegimeChange.violations))
  assert.ok(otherStrategyRegimeChange.violations.some((v) => v.includes('strat_trend_alpha:regime_eligible')))

  // F2(d) — kills M3: neutral flip with hit 0->1 MUST keep regime_eligible unchanged
  const neutralHitFlipRegimeTamper = evaluateNeutralRelabelInvariants(
    [mkCell({
      evaluable: 0,
      evaluability_status: 'MISSING_SOURCE',
      unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
      regime_eligible: 0,
      match_strength: 0,
      threshold_margin: 0,
      affinity_evidence_count: 0,
    })],
    [mkCell({
      evaluable: 1,
      evaluability_status: 'EVALUABLE',
      unavailable_reason: null,
      regime_eligible: 1,
      pre_regime_setup_hit: 1,
      strategy_hit: 1,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(neutralHitFlipRegimeTamper.ok, false, JSON.stringify(neutralHitFlipRegimeTamper.violations))
  assert.ok(neutralHitFlipRegimeTamper.violations.some((v) => v.startsWith('s0193_regime_eligible_changed:')))

  // S12(a): neutral-flipped evaluable=1 cell MUST have null unavailable_reason
  const nonNullReasonOnEval = evaluateNeutralRelabelInvariants(
    [mkCell({
      evaluable: 0,
      evaluability_status: 'MISSING_SOURCE',
      unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
      regime_eligible: 1,
      match_strength: 0,
      threshold_margin: 0,
      affinity_evidence_count: 0,
    })],
    [mkCell({
      evaluable: 1,
      evaluability_status: 'EVALUABLE',
      unavailable_reason: 'stale_reason',
      regime_eligible: 1,
      pre_regime_setup_hit: 0,
      strategy_hit: 0,
      counterfactual_affinity: 0,
      match_strength: 0,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(nonNullReasonOnEval.ok, false)
  assert.ok(nonNullReasonOnEval.violations.some((v) => v.startsWith('s0193_evaluable_unavailable_reason_non_null:')))

  // S12(b): neutral-flipped cell with pre_regime_setup_hit=0 MUST have counterfactual_affinity=0 and match_strength=0
  const noSetupNonZeroMetrics = evaluateNeutralRelabelInvariants(
    [mkCell({
      evaluable: 0,
      evaluability_status: 'MISSING_SOURCE',
      unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
      regime_eligible: 0,
      match_strength: 0,
      threshold_margin: 0,
      affinity_evidence_count: 0,
    })],
    [mkCell({
      evaluable: 1,
      evaluability_status: 'EVALUABLE',
      unavailable_reason: null,
      regime_eligible: 0,
      pre_regime_setup_hit: 0,
      strategy_hit: 0,
      counterfactual_affinity: 12.5,
      match_strength: 0.4,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    })],
  )
  assert.equal(noSetupNonZeroMetrics.ok, false)
  assert.ok(noSetupNonZeroMetrics.violations.some((v) => v.startsWith('s0193_no_setup_counterfactual_affinity_non_zero:')))
  assert.ok(noSetupNonZeroMetrics.violations.some((v) => v.startsWith('s0193_no_setup_match_strength_non_zero:')))
})

test('CR r2 S11: loadStrategySpecsReadOnly enforces the same fail-closed registry checks as listStrategySpecsForLearning', async () => {
  const f = await seedNeutralRelabelFixture()
  // Valid registry loads cleanly via pure SELECT
  const specs = await loadStrategySpecsReadOnly(f.env.LEARNING_DB)
  assert.ok(specs.length > 0)

  // Empty registry MUST throw strategy_spec_registry_empty_seed_required (parity with apply path)
  f.learningSql.exec('DELETE FROM strategy_spec_registry')
  await assert.rejects(
    () => loadStrategySpecsReadOnly(f.env.LEARNING_DB),
    /strategy_spec_registry_empty_seed_required/,
  )
})

test('CR r4 F1/F2/F3: 0193 new hit crowding shifts position_weight/challenger_position_weight -> PASS; non-position field change -> ABORT; zero-hit day position_weight change -> ABORT; >25 violations preserve exact totals', () => {
  const mkCell = (overrides: Partial<StrategyLabelMatrixRowV4> = {}): StrategyLabelMatrixRowV4 => ({
    signal_date: '2026-11-16',
    symbol: '2330',
    producer_run_id: 'prod-run-1',
    strategy_id: 'strat_trend_alpha',
    strategy_version: 'v1',
    strategy_status: 'active',
    alpha_bucket: 'trend',
    family_id: 'trend_family',
    production_owner: 1,
    strategy_hit: 1,
    pre_regime_setup_hit: 1,
    regime_eligible: 1,
    formal_veto_reason: null,
    counterfactual_affinity: 60,
    counterfactual_production_effect: 0,
    weak_label: 0.6,
    affinity: 60,
    affinity_version: 'strategy-raw-quality-affinity-v1',
    match_strength: 0.8,
    threshold_margin: 0.2,
    affinity_evidence_count: 3,
    position_weight: 0.55,
    challenger_affinity: 75,
    challenger_affinity_version: STRATEGY_AFFINITY_CHALLENGER_VERSION,
    challenger_position_weight: 0.52,
    overlap: 0.15,
    evaluable: 1,
    evaluability_status: 'EVALUABLE',
    unavailable_reason: null,
    labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    strategy_registry_checksum: 'chk',
    ...overrides,
  })

  // (1) F1 PASS: 0193 gains a new hit on 2330 -> crowding/diversification shifts position_weight &
  // challenger_position_weight on non-hit symbol 2454 for strat_trend_alpha & strat_flow_prod.
  const origWithHit: StrategyLabelMatrixRowV4[] = [
    mkCell({
      symbol: '2330',
      strategy_id: STRATEGY_0193_ID,
      strategy_hit: 0,
      pre_regime_setup_hit: 0,
      evaluable: 0,
      evaluability_status: 'MISSING_SOURCE',
      unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
      affinity: 0,
      challenger_affinity: 0,
      position_weight: 0,
      challenger_position_weight: 0,
    }),
    mkCell({ symbol: '2454', strategy_id: 'strat_trend_alpha', position_weight: 0.55, challenger_position_weight: 0.52 }),
    mkCell({ symbol: '2454', strategy_id: 'strat_flow_prod', position_weight: 0.45, challenger_position_weight: 0.48 }),
  ]
  const nextWithHit: StrategyLabelMatrixRowV4[] = [
    mkCell({
      symbol: '2330',
      strategy_id: STRATEGY_0193_ID,
      strategy_hit: 1,
      pre_regime_setup_hit: 1,
      evaluable: 1,
      evaluability_status: 'EVALUABLE',
      unavailable_reason: null,
      affinity: 58,
      challenger_affinity: 70,
      position_weight: 0.4,
      challenger_position_weight: 0.4,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    }),
    // Crowding shifted normalized weights on 2454 (where 0193 did NOT hit)
    mkCell({
      symbol: '2454',
      strategy_id: 'strat_trend_alpha',
      position_weight: 0.51,
      challenger_position_weight: 0.49,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    }),
    mkCell({
      symbol: '2454',
      strategy_id: 'strat_flow_prod',
      position_weight: 0.49,
      challenger_position_weight: 0.51,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    }),
  ]
  const crowdingPass = evaluateNeutralRelabelInvariants(origWithHit, nextWithHit)
  assert.equal(crowdingPass.ok, true, JSON.stringify(crowdingPass.violations))
  assert.equal(crowdingPass.violationCount, 0)
  assert.deepEqual(crowdingPass.violationCountsByField, {})
  assert.deepEqual(crowdingPass.dayLevelPositionWeightRecomputedStrategies, ['strat_flow_prod', 'strat_trend_alpha'])

  // (2) Same 0193-hit-changed fixture, but non-position field (`affinity`) changes on 2454 -> MUST ABORT!
  const nextWithAffinityTamper = nextWithHit.map((row) =>
    row.symbol === '2454' && row.strategy_id === 'strat_trend_alpha'
      ? { ...row, affinity: 61.5 }
      : row,
  )
  const affinityAbort = evaluateNeutralRelabelInvariants(origWithHit, nextWithAffinityTamper)
  assert.equal(affinityAbort.ok, false)
  assert.equal(affinityAbort.violationCount, 1)
  assert.deepEqual(affinityAbort.violationCountsByField, { affinity: 1 })
  assert.deepEqual(affinityAbort.dayLevelPositionWeightRecomputedStrategies, ['strat_flow_prod', 'strat_trend_alpha'])

  // (3) Regression guard: s0193HitChangedSymbols.size === 0 -> position_weight & challenger_position_weight MUST ABORT!
  const origZeroHit: StrategyLabelMatrixRowV4[] = [
    mkCell({
      symbol: '2330',
      strategy_id: STRATEGY_0193_ID,
      strategy_hit: 0,
      pre_regime_setup_hit: 0,
      evaluable: 0,
      evaluability_status: 'MISSING_SOURCE',
      unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
      affinity: 0,
      challenger_affinity: 0,
      counterfactual_affinity: 0,
      match_strength: 0,
      position_weight: 0,
      challenger_position_weight: 0,
    }),
    mkCell({ symbol: '2454', strategy_id: 'strat_trend_alpha', position_weight: 0.55, challenger_position_weight: 0.52 }),
  ]
  const nextZeroHitPwChange: StrategyLabelMatrixRowV4[] = [
    mkCell({
      symbol: '2330',
      strategy_id: STRATEGY_0193_ID,
      strategy_hit: 0,
      pre_regime_setup_hit: 0,
      evaluable: 1,
      evaluability_status: 'EVALUABLE',
      unavailable_reason: null,
      affinity: 0,
      challenger_affinity: 0,
      counterfactual_affinity: 0,
      match_strength: 0,
      position_weight: 0,
      challenger_position_weight: 0,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    }),
    mkCell({
      symbol: '2454',
      strategy_id: 'strat_trend_alpha',
      position_weight: 0.51,
      challenger_position_weight: 0.49,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    }),
  ]
  const zeroHitAbort = evaluateNeutralRelabelInvariants(origZeroHit, nextZeroHitPwChange)
  assert.equal(zeroHitAbort.ok, false)
  assert.equal(zeroHitAbort.s0193HitChangedSymbols.size, 0)
  assert.equal(zeroHitAbort.violationCount, 2)
  assert.deepEqual(zeroHitAbort.violationCountsByField, {
    challenger_position_weight: 1,
    position_weight: 1,
  })
  assert.deepEqual(zeroHitAbort.dayLevelPositionWeightRecomputedStrategies, [])

  // (4) F2 >25 violation truncation: 30 affinity diffs + 5 weak_label diffs = 35 total violations;
  // sample list stays capped at 25 while violationCount & violationCountsByField stay 100% exact.
  const origMany: StrategyLabelMatrixRowV4[] = []
  const nextMany: StrategyLabelMatrixRowV4[] = []
  for (let i = 0; i < 30; i += 1) {
    const sym = String(3000 + i)
    origMany.push(mkCell({ symbol: sym, strategy_id: 'strat_trend_alpha', affinity: 50, weak_label: 0.5 }))
    nextMany.push(mkCell({
      symbol: sym,
      strategy_id: 'strat_trend_alpha',
      affinity: 55,
      weak_label: i < 5 ? 0.8 : 0.5,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    }))
  }
  const manyAudit = evaluateNeutralRelabelInvariants(origMany, nextMany)
  assert.equal(manyAudit.ok, false)
  assert.equal(manyAudit.violations.length, 25)
  assert.equal(manyAudit.violationCount, 35)
  assert.deepEqual(manyAudit.violationCountsByField, {
    affinity: 30,
    weak_label: 5,
  })
})

test('CR r4 E2E: real multiStrategyPleRouter crowding change on 0193 new hit passes relabel and records day_level_position_weight_recomputed_strategies', async () => {
  // Real E2E with 2 production strategies co-hitting 2454 while 0193 newly co-hits 2330 with strat_trend_alpha.
  const f = await seedNeutralRelabelFixture({
    releasedFloor: '2026-10-31',
  })
  const promotedSpecs = testSpecs().map((spec) =>
    spec.id === 'strat_flow_beta'
      ? { ...spec, status: 'active' as const, promotionStatus: 'production' as const }
      : spec,
  )
  // Break symmetry on 2330: strat_trend_alpha hits 2330 & 2454, while strat_flow_beta hits ONLY 2454.
  // When 0193 newly hits 2330, strat_trend_alpha's crowding increases while strat_flow_beta's stays constant,
  // shifting normalized position_weight & challenger_position_weight on non-0193-hit symbol 2454!
  const universe = testUniverse().map((item) =>
    item.symbol === '2330'
      ? { ...item, raw_signals: { ...item.raw_signals, brokerCount: 1 } }
      : item,
  )
  const v3Universe = universe.map((item) => ({
    ...item,
    raw_signals: {
      ...item.raw_signals,
      factorSignals: Object.fromEntries(
        Object.entries(item.raw_signals.factorSignals).filter(([k]) => k !== 'us_sentiment_score'),
      ),
    },
  }))
  const weights = Object.fromEntries(promotedSpecs.map((s) => [s.id, 1]))
  const commonRoutingOpts = {
    targetSize: 20,
    coarseMlQueueSize: 20,
    regime: 'bull' as const,
    evidenceMode: 'historical_replay' as const,
    strategyWeights: weights,
    productionStrategyWeights: weights,
    performanceWeightOwner: 'formal_evidence_owner' as const,
  }
  const v3Cap = await buildLayer1WithAtomicSource({
    universe: v3Universe as any,
    specs: promotedSpecs,
    signalDate: f.signalDate,
    producerRunId: PRODUCER_RUN_ID,
    observedAt: `${f.signalDate}T08:00:00Z`,
    options: commonRoutingOpts,
  })
  const v4Cap = await buildLayer1WithAtomicSource({
    universe: universe as any,
    specs: promotedSpecs,
    signalDate: f.signalDate,
    producerRunId: PRODUCER_RUN_ID,
    observedAt: `${f.signalDate}T08:00:00Z`,
    options: commonRoutingOpts,
  })
  const v3Built = buildSelectionEvidenceV4({
    signalDate: f.signalDate,
    producerRunId: PRODUCER_RUN_ID,
    candidates: v3Cap.plan.l0Annotated as any[],
    specs: promotedSpecs,
    strategyRegistryChecksum: 'chk-crowding',
  })
  const v4Built = buildSelectionEvidenceV4({
    signalDate: f.signalDate,
    producerRunId: PRODUCER_RUN_ID,
    candidates: v4Cap.plan.l0Annotated as any[],
    specs: promotedSpecs,
    strategyRegistryChecksum: 'chk-crowding',
  })
  // Stamp pre-PR-A neutral unavailable reason on 0193 cells
  const v3Matrix: StrategyLabelMatrixRowV4[] = v3Built.matrix.map((row) => {
    const is0193 = row.strategy_id === STRATEGY_0193_ID
    const isMissingMargin = row.symbol === '2881'
    return {
      ...row,
      labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
      unavailable_reason: is0193
        ? (isMissingMargin
          ? `missing_feature_ref:margin_balance|${NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON}`
          : NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
        : row.unavailable_reason,
    }
  })

  // Confirm real multiStrategyPleRouter changed position_weight on 2454 (where 0193 did NOT hit!)
  const v3Row2454 = v3Matrix.find((r) => r.symbol === '2454' && r.strategy_id === 'strat_trend_alpha')!
  const v4Row2454 = v4Built.matrix.find((r) => r.symbol === '2454' && r.strategy_id === 'strat_trend_alpha')!
  assert.notEqual(
    v3Row2454.position_weight,
    v4Row2454.position_weight,
    'fixture must exercise real crowding-induced position_weight change on non-0193-hit symbol 2454',
  )

  const audit = evaluateNeutralRelabelInvariants(v3Matrix, v4Built.matrix, {
    noEvidenceStrategyIds: new Set(promotedSpecs.map((s) => s.id)),
  })
  assert.equal(audit.ok, true, JSON.stringify(audit.violations))
  assert.equal(audit.violationCount, 0)
  assert.ok(audit.s0193HitChangedSymbols.has('2330'))
  assert.equal(audit.s0193HitChangedSymbols.has('2454'), false)
  assert.ok(
    audit.dayLevelPositionWeightRecomputedStrategies.includes('strat_trend_alpha'),
    `expected strat_trend_alpha in ${JSON.stringify(audit.dayLevelPositionWeightRecomputedStrategies)}`,
  )

  // Also verify HTTP dry_run endpoint classifies below_floor cleanly alongside an ok day
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: 'Bearer test-service-token',
    'X-Confirm-Strategy-Learning': 'true',
  }
  const dryRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: ['2026-10-30', f.signalDate], dry_run: true }),
  }, f.env)
  assert.equal(dryRes.status, 200)
  const dryBody = await dryRes.json() as any
  assert.equal(dryBody.success, true)
  assert.equal(dryBody.totals.days, 2)
  assert.equal(dryBody.totals.ok_days, 1)
  assert.equal(dryBody.totals.below_floor_days, 1)
  assert.equal(dryBody.totals.aborted_days, 0)
  assert.deepEqual(dryBody.below_floor_dates, ['2026-10-30'])
  assert.equal(dryBody.days[0].status, 'below_floor')
  assert.equal(dryBody.days[1].status, 'ok')
})

test('CR r5 S21: position_weight/challenger_position_weight [0,1]/finite boundaries, zero-weight preservation, and per-symbol sum preservation', () => {
  const mkCell = (overrides: Partial<StrategyLabelMatrixRowV4> = {}): StrategyLabelMatrixRowV4 => ({
    signal_date: '2026-11-16',
    symbol: '2330',
    producer_run_id: 'prod-run-1',
    strategy_id: 'strat_trend_alpha',
    strategy_version: 'v1',
    strategy_status: 'active',
    alpha_bucket: 'trend',
    family_id: 'trend_family',
    production_owner: 1,
    strategy_hit: 1,
    pre_regime_setup_hit: 1,
    regime_eligible: 1,
    formal_veto_reason: null,
    counterfactual_affinity: 60,
    counterfactual_production_effect: 0,
    weak_label: 0.6,
    affinity: 60,
    affinity_version: 'strategy-raw-quality-affinity-v1',
    match_strength: 0.8,
    threshold_margin: 0.2,
    affinity_evidence_count: 3,
    position_weight: 0.55,
    challenger_affinity: 75,
    challenger_affinity_version: STRATEGY_AFFINITY_CHALLENGER_VERSION,
    challenger_position_weight: 0.52,
    overlap: 0.15,
    evaluable: 1,
    evaluability_status: 'EVALUABLE',
    unavailable_reason: null,
    labeler_version: STRATEGY_FORMAL_LABELER_PRIOR_VERSION,
    strategy_registry_checksum: 'chk',
    ...overrides,
  })

  // 0193 gains a new hit on 2330; 2454 has 2 active strategies (0.55/0.45) + 1 zero-weight strategy (0).
  const origBase: StrategyLabelMatrixRowV4[] = [
    mkCell({
      symbol: '2330',
      strategy_id: STRATEGY_0193_ID,
      strategy_hit: 0,
      pre_regime_setup_hit: 0,
      evaluable: 0,
      evaluability_status: 'MISSING_SOURCE',
      unavailable_reason: NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
      affinity: 0,
      challenger_affinity: 0,
      position_weight: 0,
      challenger_position_weight: 0,
    }),
    mkCell({ symbol: '2454', strategy_id: 'strat_trend_alpha', position_weight: 0.55, challenger_position_weight: 0.52 }),
    mkCell({ symbol: '2454', strategy_id: 'strat_flow_prod', position_weight: 0.45, challenger_position_weight: 0.48 }),
    mkCell({
      symbol: '2454',
      strategy_id: 'strat_inactive_zero',
      production_owner: 0,
      strategy_hit: 0,
      pre_regime_setup_hit: 0,
      affinity: 0,
      challenger_affinity: 0,
      position_weight: 0,
      challenger_position_weight: 0,
    }),
  ]
  const nextValid = (overrides: Record<string, Partial<StrategyLabelMatrixRowV4>> = {}): StrategyLabelMatrixRowV4[] => [
    mkCell({
      symbol: '2330',
      strategy_id: STRATEGY_0193_ID,
      strategy_hit: 1,
      pre_regime_setup_hit: 1,
      evaluable: 1,
      evaluability_status: 'EVALUABLE',
      unavailable_reason: null,
      affinity: 58,
      challenger_affinity: 70,
      position_weight: 0.4,
      challenger_position_weight: 0.4,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
    }),
    mkCell({
      symbol: '2454',
      strategy_id: 'strat_trend_alpha',
      position_weight: 0.51,
      challenger_position_weight: 0.49,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
      ...overrides.strat_trend_alpha,
    }),
    mkCell({
      symbol: '2454',
      strategy_id: 'strat_flow_prod',
      position_weight: 0.49,
      challenger_position_weight: 0.51,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
      ...overrides.strat_flow_prod,
    }),
    mkCell({
      symbol: '2454',
      strategy_id: 'strat_inactive_zero',
      production_owner: 0,
      strategy_hit: 0,
      pre_regime_setup_hit: 0,
      affinity: 0,
      challenger_affinity: 0,
      position_weight: 0,
      challenger_position_weight: 0,
      labeler_version: STRATEGY_FORMAL_LABELER_VERSION,
      ...overrides.strat_inactive_zero,
    }),
  ]

  // Valid crowding shift (0 stays 0, sum stays 1.000, within round3 drift 0.001) -> PASS
  const validRound3 = evaluateNeutralRelabelInvariants(origBase, nextValid({
    strat_trend_alpha: { position_weight: 0.501, challenger_position_weight: 0.491 },
    strat_flow_prod: { position_weight: 0.500, challenger_position_weight: 0.510 },
  }))
  assert.equal(validRound3.ok, true, JSON.stringify(validRound3.violations))

  // M6 (>1), M6b (<0), M6c (NaN / Infinity) for both position_weight and challenger_position_weight.
  // Keep companion unchanged so each assertion directly verifies the cell-level [0,1]/finite guard on strat_trend_alpha.
  for (const field of ['position_weight', 'challenger_position_weight'] as const) {
    const companionOrig = field === 'position_weight' ? 0.45 : 0.48
    for (const [label, badVal] of [
      ['gt_1', 1.05],
      ['lt_0', -0.05],
      ['nan', Number.NaN],
      ['inf', Number.POSITIVE_INFINITY],
    ] as const) {
      const res = evaluateNeutralRelabelInvariants(origBase, nextValid({
        strat_trend_alpha: { [field]: badVal },
        strat_flow_prod: { [field]: companionOrig },
      }))
      assert.equal(res.ok, false, `${field} ${label} must abort`)
      assert.ok(
        res.violations.some((v) => v.startsWith(`field_changed_without_s0193_hit_change:2454:strat_trend_alpha:${field}:`)),
        `${field} ${label} must trigger cell-level boundary violation: ${JSON.stringify(res.violations)}`,
      )
    }
  }

  // S21(a) (Wei 2026-12-15 AQ r6): zero-weight invariance applies ONLY to position_weight.
  const posZeroToNonZero = evaluateNeutralRelabelInvariants(origBase, nextValid({
    strat_trend_alpha: { position_weight: 0.50 },
    strat_flow_prod: { position_weight: 0.45 },
    strat_inactive_zero: { position_weight: 0.05 },
  }))
  assert.equal(posZeroToNonZero.ok, false, 'position_weight 0->0.05 must abort even when sum stays 1.00')
  assert.ok((posZeroToNonZero.violationCountsByField.position_weight ?? 0) >= 1)

  const posNonZeroToZero = evaluateNeutralRelabelInvariants(origBase, nextValid({
    strat_trend_alpha: { position_weight: 1.00 },
    strat_flow_prod: { position_weight: 0 },
  }))
  assert.equal(posNonZeroToZero.ok, false, 'position_weight >0->0 must abort even when sum stays 1.00')
  assert.ok((posNonZeroToZero.violationCountsByField.position_weight ?? 0) >= 1)

  // CR r6 (prod 2026-11-03 stock 2539 cluster representative swap): challenger_position_weight
  // may swap 0 <-> >0 across strategies in the same cluster when per-symbol sum stays preserved -> PASS!
  const challengerClusterSwap = evaluateNeutralRelabelInvariants(origBase, nextValid({
    strat_trend_alpha: { challenger_position_weight: 0.531 },
    strat_flow_prod: { challenger_position_weight: 0 },
    strat_inactive_zero: { challenger_position_weight: 0.469 },
  }))
  assert.equal(
    challengerClusterSwap.ok,
    true,
    `challenger_position_weight cluster representative swap must pass when sum preserved: ${JSON.stringify(challengerClusterSwap.violations)}`,
  )

  // S23: non-finite original weight (NaN / Infinity) on a hit day must abort on both fields
  for (const field of ['position_weight', 'challenger_position_weight'] as const) {
    const origNan = origBase.map((row) =>
      row.symbol === '2454' && row.strategy_id === 'strat_trend_alpha'
        ? { ...row, [field]: Number.NaN }
        : row,
    )
    const nanOrigRes = evaluateNeutralRelabelInvariants(origNan, nextValid())
    assert.equal(nanOrigRes.ok, false, `${field} orig=NaN must abort`)
    assert.ok(
      nanOrigRes.violations.some((v) => v.startsWith(`field_changed_without_s0193_hit_change:2454:strat_trend_alpha:${field}:`)),
      `${field} orig=NaN must produce cell-level violation: ${JSON.stringify(nanOrigRes.violations)}`,
    )
  }

  // S21(b): per-symbol weight sum changes beyond round3 tolerance (all cells still in (0,1] & 0 stays 0) -> MUST ABORT
  for (const field of ['position_weight', 'challenger_position_weight'] as const) {
    const sumDrift = evaluateNeutralRelabelInvariants(origBase, nextValid({
      strat_trend_alpha: { [field]: 0.60 },
      strat_flow_prod: { [field]: 0.48 }, // sum 1.08 vs orig 1.00
    }))
    assert.equal(sumDrift.ok, false, `${field} sum 1.00->1.08 must abort`)
    assert.ok((sumDrift.violationCountsByField[field] ?? 0) >= 1)
    assert.ok(sumDrift.violations.some((v) => v.includes(`symbol_weight_sum_changed:2454:${field}`)))
  }
})

test('CR r5 S20/S22 (HTTP): real ABORT day fails dry-run summary (not below_floor), and all-below_floor fails summary (ok_days=0)', async () => {
  const f = await seedNeutralRelabelFixture({ releasedFloor: '2026-10-31' })
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: 'Bearer test-service-token',
    'X-Confirm-Strategy-Learning': 'true',
  }

  // S20 (mixed batch: 1 below_floor + 1 ok + 1 real ABORT -> ok_days=1, aborted_days=1, success=false; kills M8b & M11b)
  const mixedRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: ['2026-10-30', f.signalDate, '2026-11-19'], dry_run: true }),
  }, f.env)
  assert.equal(mixedRes.status, 200)
  const mixedBody = await mixedRes.json() as any
  assert.equal(mixedBody.success, false, 'HTTP dry_run must fail when any real ABORT day is present')
  assert.equal(mixedBody.totals.days, 3)
  assert.equal(mixedBody.totals.ok_days, 1)
  assert.equal(mixedBody.totals.below_floor_days, 1)
  assert.equal(mixedBody.totals.aborted_days, 1)
  assert.deepEqual(mixedBody.below_floor_dates, ['2026-10-30'])
  assert.equal(mixedBody.days[0].status, 'below_floor')
  assert.equal(mixedBody.days[1].status, 'ok')
  assert.equal(mixedBody.days[2].status, 'aborted')
  assert.match(String(mixedBody.days[2].abort_reason), /^neutral_relabel_/)

  // S22 (all dates below_floor -> ok_days=0, aborted_days=0 -> success MUST be false)
  const allBelowRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: ['2026-10-30'], dry_run: true }),
  }, f.env)
  assert.equal(allBelowRes.status, 200)
  const allBelowBody = await allBelowRes.json() as any
  assert.equal(allBelowBody.success, false, 'HTTP dry_run must not report success when all dates are below_floor')
  assert.equal(allBelowBody.totals.ok_days, 0)
  assert.equal(allBelowBody.totals.below_floor_days, 1)
  assert.equal(allBelowBody.totals.aborted_days, 0)
  assert.deepEqual(allBelowBody.below_floor_dates, ['2026-10-30'])

  // Real invariant violation ABORT (tamper stored non-0193 affinity on 2454) -> aborted, NOT below_floor
  f.learningSql.prepare(`
    UPDATE strategy_label_matrix_v4
       SET affinity = affinity + 25
     WHERE signal_date = ? AND symbol = '2454' AND strategy_id != ?
  `).run(f.signalDate, STRATEGY_0193_ID)
  const invRes = await adminWriteRoutes.request('/api/admin/strategy/neutral-sentiment-relabel', {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ signal_dates: ['2026-10-30', f.signalDate], dry_run: true }),
  }, f.env)
  assert.equal(invRes.status, 200)
  const invBody = await invRes.json() as any
  assert.equal(invBody.success, false)
  assert.equal(invBody.totals.ok_days, 0)
  assert.equal(invBody.totals.below_floor_days, 1)
  assert.equal(invBody.totals.aborted_days, 1)
  assert.deepEqual(invBody.below_floor_dates, ['2026-10-30'])
  assert.equal(invBody.days[1].status, 'aborted')
  assert.match(String(invBody.days[1].abort_reason), /^neutral_relabel_invariant_violation:/)
})
