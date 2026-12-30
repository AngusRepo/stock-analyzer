/**
 * marketScreener.ts — 全市場自動選股 + 族群輪動偵測
 *
 * 每日收盤後執行（14:00 TW = 06:00 UTC cron），從全市場篩選出 ~25 支候選股
 * 自動更新 stocks 表（source='screener'），讓後續 ML pipeline 分析
 *
 * 兩階段漏斗（QuantConnect Coarse+Fine pattern）：
 *   Stage 1: Sector Heat Score → top 5 熱門族群
 *   Stage 2: Individual Stock Filter → 每個族群 top 5-8 支
 */

import type { Bindings } from '../types'
import { macdHistogramLast } from './technicalSignalMath'
import { CANONICAL_SELECTION_ADJUSTMENT_SOURCE } from './canonicalSelectionLabels'
import { databaseForDataDomain } from './dataDomainRegistry'
import { advisoryLock, isPgRetryableLockError, withDomainTransaction } from './pgDomainTransaction'
import { syncFinLabIndustryProjection } from './finlabTaxonomy'
import {
  buildPitResidualCounterfactuals,
  loadPitResidualShadowSnapshot,
  PIT_RESIDUAL_CANDIDATE_SET_MUTATION_ALLOWED,
  PIT_RESIDUAL_DEBATE_VISIBILITY,
  PIT_RESIDUAL_PRIMARY_HORIZON_SESSIONS,
  PIT_RESIDUAL_SHADOW_APPLICATION_MODE,
  PIT_RESIDUAL_SHADOW_WEIGHT,
  requireLearningShadowDatabase,
} from './pitResidualShadow'
import { loadCanonicalScreenerRunIds } from './historicalScreenerArtifactEvidence'
import {
  loadCoreStockIdentitiesBySymbols,
  loadMarketPriceHistoryBySymbols,
} from './stockIdentityMarketBridge'
import { getTradingConfig, resolveDispositionPrecursorConfig, type TradingConfig } from './tradingConfig'
import { buildScreenerSeedRow, buildScreenerSeedUpsertSql } from './screenerSeedQuality'
import { assertScreenerSeedWriteResults, writeScreenerSeedBatches, readScreenerCoreBeforeWrite } from './screenerSeedPersistence'
import { materializeScreenerCoreSeeds, screenerCoreSeedUpsertBindings, type ScreenerCoreSeedContext } from './screenerCoreSeedMaterializer'
import { computeAndStoreIndicators, computeTechnicalIndicators } from './technicalIndicators'
import { applyScreenerTechnicalOverlay } from './screenerTechnicalOverlay'
import { materializePostOverlayStrategySeed, dedupeScreenerCandidatesBySymbol, assertCanonicalL15SeedIdentity, buildScreenerL1MergeItem } from './screenerPostOverlaySeed'
export { dedupeScreenerCandidatesBySymbol, assertCanonicalL15SeedIdentity } from './screenerPostOverlaySeed'
import { applyScreenerNewsSentiment, applyScreenerBuzz, applyScreenerExternalRisk, applyScreenerForeignFlow, applyScreenerSelectionHistory, applyScreenerRecentSessionSafety,
  DELISTING_MONITOR_DEFAULT_MAX_SESSIONS, delistingMonitorWindowWeekdays, resolveDelistingMonitorMaxSessions,
  type OverlayCandidate, type OverlayEvent } from './screenerPostRouteOverlays'
import { readScreenerNewsSentiment, readScreenerForeignFlow } from './screenerOverlayReads'
import { ADJUSTED_GAP_BAR_SOURCE, loadAdjustedGapBars, loadMarketDataFromD1, type CanonicalScreenerChip, type CanonicalScreenerPrice, type ScreenerChipFreshness } from './screenerMarketData'
import { adjustedGapDown, volaCv90dFromCloses, type AdjustedGapBar } from './screenerPriceSignals'
import { evaluatePriceHistoryGate, loadPrepPriceHistoryCounts, MIN_PRICE_ROWS_FOR_SELECTION } from './priceHistoryEligibility'
import {
  annotateCandidatesWithStrategySpecs,
} from './screenerStrategyConsumer'
import {
  adaptiveParamsFreshness,
  describeAdaptiveFreshness,
  getAdaptiveParamsForRegime,
  type AdaptiveParams,
  type AdaptiveParamsFreshness,
} from './adaptiveConfig'
import { l1EmptyPoolReason } from './l1EmptyPoolReason'
import { hmmProvenanceShapeValid, readMarketRegimeState } from './marketRegimeState'
import { HMM_INPUT_CONTRACT } from './marketRiskRuntime'
import { applyRegimePolicyToSpecs, l1VetoConfirmSessions } from './regimePolicyConfig'
import { applyScreenerScoreCalibration, resolveScreenerPolicy, type ScreenerPolicy } from './screenerPolicy'
import { extractBreeze2WatchPoint } from './breeze2Runtime'
import { controllerPostJson } from './controllerClient'
import {
  assertTradingRestrictionPromotionAuthority,
  loadL0DispositionPrecursorGate,
  loadTradingRestrictionBuckets,
  refreshOfficialRestrictionsForL0,
  type ConsecutiveAttentionHit,
} from './tradingRestrictions'
import { isEtfPatternSymbol } from './boardTradability'
import { buildPartialScreenerScoreV2, readScoreV2Snapshot, type ScoreV2StorageRow } from './scoreV2Taxonomy'
import { readExternalEvidenceRiskSnapshot } from './newsThemeRiskOverlay'
import { compareFiniteDesc } from './finiteDescCompare'
import { spearmanRankCorrelation } from './strategyEvidenceMetrics'
import { buildPriceActionStructure } from './priceActionStructure'
import { FINLAB_PORTFOLIO_INTELLIGENCE_VERSION, buildStrategySimilarityEvidencePayload, type StrategySimilarityEvidencePayload } from './multiStrategyPleRouter'
import { coerceModalStrategySimilarityGraphEvidence, modalStrategySimilarityBlockedReason, type StrategySimilarityGraphEvidence } from './strategyPortfolioMetrics'
import { loadRuntimeTeacherEvidence } from './runtimeTeacherEvidence'
import {
  STRATEGY_FORMAL_LABELER_VERSIONS,
  isMonthlyRevenueDerivedSignal,
  resolveLegacyMonthlyRevenueEvidence,
  type MonthlyRevenueEvidence,
  type StrategyEvidenceMode,
  type StrategySpec,
} from './strategySpec'
import {
  materializeFormal137FeatureAliases,
  materializeFormal137UsSentimentScoreRank,
  type Formal137FeatureAliasMaterializationTelemetry,
  type Formal137UsSentimentMaterializationTelemetry,
} from './formal137FeatureMaterialization'
import {
  deriveStockTechnicalDailyFeatures,
  deriveStockTechnicalMarketBenchmark,
  materializeStockTechnicalStrategyScores,
} from './stockTechnicalStrategyMaterialization'
import {
  buildFinLabTaxonomyThemeSignals,
  refreshStockThemeFeaturesFromSignals,
  upsertThemeSignals,
  type FinLabTaxonomyTagRow,
} from './v41DataRuntime'
import { promoteCanonicalRun, registerPipelineRun, writeEvidenceArtifact } from './artifactLifecycle'
import { sha256Text } from './datasetSnapshots'
import { buildL0DropReasonConservation, compactL0DropReasonConservationReceipt } from './screenerFunnelEvidence'
import {
  L05_LIQUIDITY_CAPACITY_POLICY,
  L05_LIQUIDITY_CAPACITY_POLICY_CHECKSUM,
  compactL05LiquidityCapacityReceipt,
  evaluateL05LiquidityCapacity,
  type L05LiquidityCapacityReceipt,
} from './l05LiquidityCapacity'
import { buildStrategyRouteRecoveryPacket } from "./strategyRouteRecoveryPacket"
import { buildLayer1WithAtomicSource, sealAtomicPostOverlaySource, type AtomicStrategySource } from './atomicStrategyShadow'
import { ScreenerOverlayCapture } from './screenerOverlayCapture'
import {
  buildSelectionEvidenceV4,
  buildStrategyFormalMatureCompatibilitySql,
  isStrategyFormalMatureEvidencePair,
  persistSelectionEvidenceV4,
  SELECTION_REFERENCE_CONTRACT_VERSION,
  strategyRegistryFingerprintPayload,
  type SelectionReferenceRowV1,
  type StrategyLabelMatrixRowV4,
} from './selectionReferenceEvidence'

const D1_IN_CHUNK_SIZE = 40
const SCREENER_FUNNEL_MAX_ITEMS = 5000
const SCREENER_PIPELINE_CODE_VERSION = 'market-screener-selection-reference-v4'
const STOCK_TECHNICAL_HISTORY_PRICE_DAYS = 280
const SCREENER_FUNNEL_PIPELINE_SEED_STAGES = new Set([
  'l1_candidate_seed_after_overlay',
  'final_selection',
])
const SCREENER_FUNNEL_AUDIT_CRITICAL_STAGES = new Set([
  // Native PIT consumers require these complete components before formal ML promotion.
  'scoring',
  'l15_ml_slate_queue',
  'layer2_timesfm_enrichment',
  'strategy_pool_ml_queue',
  'pit_residual_momentum_shadow_base',
  'pit_residual_momentum_shadow',
])
// FUNNEL-BACKFILL-16191 (1b): L0/L0.5 universe rows (~2k/day, small evidence) are exempt from the
// soft cap. They still count against the non-critical budget, so every other stage keeps exactly
// the allowance it had while universe was truncated (large-evidence stages stay capped).
const SCREENER_FUNNEL_UNCAPPED_STAGES = new Set(['universe'])

function isEtfHardGateSymbol(symbol: string, info?: { market?: string }): boolean {
  const market = String(info?.market ?? '').trim().toUpperCase()
  return market === 'ETF' || isEtfPatternSymbol(symbol)
}

// ??? Types ???????????????????????????????????????????????????????????????????

export interface SectorHeatScore {
  sector: string
  score: number           // 0-100
  components: {
    chipFlow: number      // 法人資金集中度 (40%)
    relativeStrength: number  // 族群相對強度 (30%)
    volumeExpansion: number   // 成交量擴張 (20%)
    momentum: number      // 動量趨勢 (10%)
  }
  stockCount: number
  topStocks: string[]     // representative symbols
}

export interface ScreenerCandidate {
  symbol: string
  name: string
  sector: string
  score: number
  reason: string
  score_components?: string | null
  strategy_matches?: Array<{ specId: string; alphaBucket: string; status: string; label: string; reason: string }>
  strategy_tags?: string[]
  strategy_watch_points?: string[]
}

export interface ScreenerPerformanceTelemetry {
  total_ms: number
  stages: Record<string, number>
}

// ??? Internal helpers ????????????????????????????????????????????????????????

function today(): string {
  // 用台北時間（UTC+8），確保收盤後取到當天資料
  const tw = new Date(Date.now() + 8 * 3600_000)
  return tw.toISOString().slice(0, 10)
}

export function compareScreenerCandidateScoreDesc(
  a: { score: number; symbol: string },
  b: { score: number; symbol: string },
): number {
  return compareFiniteDesc(a.score, b.score, a.symbol, b.symbol)
}

function resolveScreenerRunDate(runDate?: string | null): string {
  const value = (runDate || '').trim()
  if (!value) return today()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    throw new Error(`Invalid screener run date: ${value}; expected YYYY-MM-DD`)
  }
  return value
}

type L125StrategySimilarityEvidenceLoad = {
  status: 'modal_python' | 'pending_maturity' | 'unavailable_blocked' | 'invalid_blocked' | 'empty_blocked' | 'persist_failed'
  evidence: StrategySimilarityGraphEvidence | null
  error?: string
  payload_strategy_count: number
  artifact_id?: string
}

async function persistStrategyRedundancyArtifact(
  env: Bindings,
  asOfDate: string,
  raw: Record<string, unknown>,
  payloadStrategyCount: number,
): Promise<string> {
  const rawGraphJson = JSON.stringify(raw)
  const checksum = (await sha256Text(rawGraphJson)).slice(0, 20)
  const artifactId = `strategy-redundancy-oof-v1-${asOfDate}-${checksum}`
  const sourceContract = String(raw.input_scope ?? '').trim()
  const pendingMaturity = raw.status === 'blocked'
    && raw.blocked_reason === 'insufficient_paired_mature_oof_residual_returns'
  const pass = raw.status === 'computed'
    && raw.method === 'networkx_connected_components_oof_residual_correlation'
    && sourceContract === 'mature_oof_residual_returns_with_same_day_overlap_diagnostic'
    && Number(raw.eligible_oof_pair_count ?? 0) > 0
  const evidenceManifest = await writeEvidenceArtifact(env, {
    domain: 'strategy_redundancy_oof',
    businessDate: asOfDate,
    producerRunId: artifactId,
    retentionClass: 'canonical_model_evidence',
    schemaVersion: 'strategy-redundancy-oof-evidence-v1',
    payload: raw,
    rowCount: Math.max(0, Math.floor(Number(raw.eligible_oof_pair_count ?? 0) || 0)),
    metadata: {
      source_contract: sourceContract || 'missing',
      oof_max_date: String(raw.oof_max_date ?? '').trim() || null,
      pass,
    },
  })
  const graphJson = JSON.stringify({
    schema_version: raw.schema_version ?? null,
    status: raw.status ?? null,
    method: raw.method ?? null,
    input_scope: raw.input_scope ?? null,
    edge_threshold: raw.edge_threshold ?? null,
    strategy_cluster_id: raw.strategy_cluster_id ?? {},
    strategy_cluster_size: raw.strategy_cluster_size ?? {},
    strategy_cluster_uniqueness_score: raw.strategy_cluster_uniqueness_score ?? {},
    eligible_oof_pair_count: raw.eligible_oof_pair_count ?? 0,
    paired_date_max: raw.paired_date_max ?? 0,
    eligible_paired_date_max: raw.eligible_paired_date_max ?? 0,
    paired_date_requirement: raw.paired_date_requirement ?? 5,
    pair_count_with_any_overlap: raw.pair_count_with_any_overlap ?? 0,
    oof_max_date: raw.oof_max_date ?? null,
    r2_artifact_id: evidenceManifest.artifact_id,
    r2_key: evidenceManifest.r2_key,
    checksum: evidenceManifest.checksum,
  })
  await databaseForDataDomain(env, 'learning').prepare(`
    INSERT INTO strategy_redundancy_artifacts_v1 (
      artifact_id, as_of_date, status, source_contract,
      strategy_count, paired_date_count, oof_max_date,
      edge_count, effective_strategy_count, graph_json,
      evidence_artifact_id, created_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
    ON CONFLICT(artifact_id) DO UPDATE SET
      status=excluded.status,
      source_contract=excluded.source_contract,
      strategy_count=excluded.strategy_count,
      paired_date_count=excluded.paired_date_count,
      oof_max_date=excluded.oof_max_date,
      edge_count=excluded.edge_count,
      effective_strategy_count=excluded.effective_strategy_count,
      graph_json=excluded.graph_json,
      evidence_artifact_id=excluded.evidence_artifact_id,
      created_at=CURRENT_TIMESTAMP
  `).bind(
    artifactId,
    asOfDate,
    pass ? 'pass' : pendingMaturity ? 'pending_maturity' : 'fail',
    sourceContract || 'missing',
    Math.max(0, Math.floor(Number(raw.strategy_count ?? payloadStrategyCount) || 0)),
    Math.max(0, Math.floor(Number(raw.paired_date_max ?? 0) || 0)),
    String(raw.oof_max_date ?? '').trim() || null,
    Math.max(0, Math.floor(Number(raw.edge_count ?? 0) || 0)),
    Number.isFinite(Number(raw.effective_strategy_count)) ? Number(raw.effective_strategy_count) : null,
    graphJson,
    evidenceManifest.artifact_id,
  ).run()
  return artifactId
}

// The screener's own persist retries. The funnel-recorded 11/10-11 failures were HTTP 429 / D1 7429,
// which the REST binding (bda7a75f) already waits out per request (CLOUDFLARE_API_RATE_LIMIT_POLICY:
// up to 330 s, inside the one-shot 900 s process window); these retries mainly cover fast failures
// (5xx, network, a 429 after that window closed). The delays add up to more than D1's 10 s overload
// window. A retry is only scheduled when it would start within STRATEGY_REDUNDANCY_PERSIST_RETRY_WINDOW_MS
// of the first attempt, and deterministic errors are not retried. Each attempt is a new request with a
// fresh 429 budget, so the bound is: attempts start within 60 s, and the last one may still take one
// request's 429 budget (plus short retries), i.e. at most ~60 s + one request (~340 s) in total.
export const STRATEGY_REDUNDANCY_PERSIST_RETRY_DELAYS_MS = [5_000, 12_000] as const
export const STRATEGY_REDUNDANCY_PERSIST_RETRY_WINDOW_MS = 60_000
export const STRATEGY_REDUNDANCY_PERSIST_FAILED_PREFIX = 'strategy_redundancy_artifact_persist_failed'

function sleepMs(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message.slice(0, 300) : String(error).slice(0, 300)
}

export async function loadL125StrategySimilarityGraphEvidence(
  env: Bindings,
  payload: StrategySimilarityEvidencePayload,
  asOfDate: string,
  options: { sleep?: (ms: number) => Promise<void>; now?: () => number } = {},
): Promise<L125StrategySimilarityEvidenceLoad> {
  const payloadStrategyCount = payload.strategies.length
  if (!payloadStrategyCount) {
    return {
      status: 'empty_blocked',
      evidence: null,
      payload_strategy_count: payloadStrategyCount,
      error: 'no_strategy_similarity_payload_strategies',
    }
  }
  if (!env.ML_CONTROLLER_URL) {
    return {
      status: 'unavailable_blocked',
      evidence: null,
      payload_strategy_count: payloadStrategyCount,
      error: 'ML_CONTROLLER_URL not set',
    }
  }
  let raw: Record<string, unknown>
  try {
    raw = await controllerPostJson<Record<string, unknown>>(
      env,
      '/l125/strategy_similarity_evidence',
      payload,
      120_000,
    )
    if (!raw || typeof raw !== 'object') {
      throw new Error('invalid_modal_strategy_similarity_evidence_response')
    }
  } catch (error) {
    const message = error instanceof Error ? error.message.slice(0, 300) : String(error).slice(0, 300)
    console.error(JSON.stringify({
      event: 'strategy_similarity_evidence_unavailable',
      error_type: 'controller_call_failed',
      as_of_date: asOfDate,
      message,
    }))
    return {
      status: 'unavailable_blocked',
      evidence: null,
      payload_strategy_count: payloadStrategyCount,
      error: message,
    }
  }
  // The controller computed the graph; strategy-learning and the evening-chain closure read it only
  // from strategy_redundancy_artifacts_v1. A lost write (2026-11-10/11: learning-db 7429 overload
  // through the REST binding) used to be folded into unavailable_blocked, indistinguishable from a
  // controller outage. A retryable failure is retried up to twice (an idempotent upsert of a
  // content-addressed artifact) within the retry window above; a final failure keeps the candidates,
  // but the run records persist_failed with its error_type and the evening-chain closure names it.
  // The Modal call is not repeated.
  let artifactId: string | null = null
  let persistError: unknown = null
  let attempts = 0
  const now = options.now ?? (() => performance.now())
  const startedAt = now()
  const maxAttempts = STRATEGY_REDUNDANCY_PERSIST_RETRY_DELAYS_MS.length + 1
  while (attempts < maxAttempts) {
    attempts += 1
    try {
      artifactId = await persistStrategyRedundancyArtifact(env, asOfDate, raw, payloadStrategyCount)
      break
    } catch (error) {
      persistError = error
    }
    const message = errorMessage(persistError)
    const failure = classifyStrategyRedundancyPersistError(message)
    if (attempts >= maxAttempts || !failure.retryable) break
    const delayMs = STRATEGY_REDUNDANCY_PERSIST_RETRY_DELAYS_MS[attempts - 1]
    const elapsedMs = now() - startedAt
    // The next attempt must start inside the window, measured from the first attempt.
    if (elapsedMs + delayMs > STRATEGY_REDUNDANCY_PERSIST_RETRY_WINDOW_MS) break
    console.warn(JSON.stringify({
      event: 'strategy_redundancy_artifact_persist_retry',
      error_type: failure.errorType,
      as_of_date: asOfDate,
      failed_attempt: attempts,
      max_attempts: maxAttempts,
      elapsed_ms: Math.round(elapsedMs),
      delay_ms: delayMs,
      message,
    }))
    await (options.sleep ?? sleepMs)(delayMs)
  }
  if (!artifactId) {
    const message = errorMessage(persistError)
    const { errorType, retryable } = classifyStrategyRedundancyPersistError(message)
    console.error(JSON.stringify({
      event: 'strategy_redundancy_artifact_persist_failed',
      error_type: errorType,
      retryable,
      as_of_date: asOfDate,
      attempts,
      elapsed_ms: Math.round(now() - startedAt),
      message,
    }))
    return {
      status: 'persist_failed',
      evidence: null,
      payload_strategy_count: payloadStrategyCount,
      error: `${STRATEGY_REDUNDANCY_PERSIST_FAILED_PREFIX}:${asOfDate}:${errorType}:${message}`.slice(0, 300),
    }
  }
  try {
    const blockedReason = modalStrategySimilarityBlockedReason(raw)
    if (blockedReason) {
      const pendingMaturity = blockedReason === 'insufficient_paired_mature_oof_residual_returns'
      return {
        status: pendingMaturity ? 'pending_maturity' : 'unavailable_blocked',
        evidence: null,
        payload_strategy_count: payloadStrategyCount,
        artifact_id: artifactId,
        error: `strategy_similarity_evidence_blocked:${blockedReason}`,
      }
    }
    const evidence = coerceModalStrategySimilarityGraphEvidence(raw)
    if (!evidence || evidence.source !== 'modal_python') {
      return {
        status: 'invalid_blocked',
        evidence: null,
        payload_strategy_count: payloadStrategyCount,
        artifact_id: artifactId,
        error: 'invalid_modal_strategy_similarity_evidence_contract',
      }
    }
    return { status: 'modal_python', evidence, payload_strategy_count: payloadStrategyCount, artifact_id: artifactId }
  } catch (error) {
    const message = error instanceof Error ? error.message.slice(0, 300) : String(error).slice(0, 300)
    console.error(JSON.stringify({
      event: 'strategy_similarity_evidence_unavailable',
      error_type: 'evidence_contract_invalid',
      as_of_date: asOfDate,
      artifact_id: artifactId,
      message,
    }))
    return {
      status: 'unavailable_blocked',
      evidence: null,
      payload_strategy_count: payloadStrategyCount,
      error: message,
    }
  }
}

// Deterministic failures (contract, schema, client errors) fail the same way on every attempt.
const DETERMINISTIC_PERSIST_ERRORS: Array<[RegExp, string]> = [
  [/SQLITE_CONSTRAINT|constraint failed/i, 'd1_constraint'],
  [/no such (table|column)/i, 'd1_schema_missing'],
  [/artifact domain is not allowed|invalid artifact retentionClass|invalid [^:]*payload|returned invalid manifest/i,
    'evidence_artifact_contract_invalid'],
  [/artifact_r2_binding_missing|artifact_delete_in_progress_or_done/, 'evidence_artifact_unavailable'],
]

export function classifyStrategyRedundancyPersistError(message: string): { errorType: string; retryable: boolean } {
  if (/HTTP 429\b|\b7429\b|overloaded/i.test(message)) return { errorType: 'd1_overloaded', retryable: true }
  for (const [pattern, errorType] of DETERMINISTIC_PERSIST_ERRORS) {
    if (pattern.test(message)) return { errorType, retryable: false }
  }
  const status = /(?:D1 REST|Evidence artifact writer) HTTP (\d{3})\b/.exec(message)
  if (status && Number(status[1]) >= 400 && Number(status[1]) < 500) {
    return { errorType: 'http_client_error', retryable: false }
  }
  if (/D1 REST HTTP \d+/.test(message)) return { errorType: 'd1_rest_http_error', retryable: true }
  if (/D1 REST unsuccessful/.test(message)) return { errorType: 'd1_rest_unsuccessful', retryable: true }
  if (/^artifact_|^Evidence artifact writer/.test(message)) return { errorType: 'evidence_artifact_write_failed', retryable: true }
  if (/fetch failed|network|ECONN|ETIMEDOUT|aborted|timeout/i.test(message)) return { errorType: 'network_error', retryable: true }
  return { errorType: 'unknown', retryable: true }
}

interface PreparedStrategyRedundancyBackfill {
  as_of_date: string
  producer_run_id: string
  strategy_registry_checksum: string
  matrix_rows: number
  strategy_count: number
  oof_strategy_count: number
  payload: StrategySimilarityEvidencePayload
}

export async function prepareStrategyRedundancyBackfill(
  env: Bindings,
  asOfDate: string,
): Promise<PreparedStrategyRedundancyBackfill> {
  const canonical = await databaseForDataDomain(env, 'ops').prepare(`
    SELECT run_id FROM canonical_run_heads
     WHERE logical_run_key=?
     LIMIT 1
  `).bind(`screener:${asOfDate}:TW:production:market_screener`).first<{ run_id?: string }>()
  const canonicalRunId = String(canonical?.run_id ?? '').trim()
  if (!canonicalRunId) throw new Error(`strategy_redundancy_canonical_run_missing:${asOfDate}`)
  const learningDb = databaseForDataDomain(env, 'learning')
  const run = await learningDb.prepare(`
    SELECT mr.producer_run_id, mr.status, mr.strategy_count,
           mr.expected_cell_count, mr.persisted_cell_count,
           mr.strategy_registry_checksum, mr.labeler_version,
           mr.reference_contract_version
     FROM strategy_label_matrix_runs_v4 mr
     WHERE mr.signal_date=? AND mr.producer_run_id=?
     ORDER BY datetime(mr.updated_at) DESC
     LIMIT 1
  `).bind(asOfDate, canonicalRunId).first<{
    producer_run_id: string
    status: string
    strategy_count: number
    expected_cell_count: number
    persisted_cell_count: number
    strategy_registry_checksum: string
    labeler_version: string | null
    reference_contract_version: string | null
  }>()
  if (!run) throw new Error(`strategy_redundancy_matrix_run_missing:${asOfDate}`)
  const expectedCells = Math.max(0, Number(run.expected_cell_count ?? 0))
  const persistedCells = Math.max(0, Number(run.persisted_cell_count ?? 0))
  if (run.status !== 'ready' || expectedCells <= 0 || persistedCells !== expectedCells) {
    throw new Error(`strategy_redundancy_matrix_not_ready:${asOfDate}:${run.status}:${persistedCells}/${expectedCells}`)
  }
  const matrixLabelerVersion = String(run.labeler_version ?? '').trim()
  if (!STRATEGY_FORMAL_LABELER_VERSIONS.some((version) => version === matrixLabelerVersion)) {
    throw new Error(`strategy_redundancy_matrix_labeler_contract_invalid:${asOfDate}:${run.labeler_version ?? 'missing'}`)
  }
  const matrixReferenceContractVersion = String(run.reference_contract_version ?? '').trim()
  if (!isStrategyFormalMatureEvidencePair(matrixReferenceContractVersion, matrixLabelerVersion)) {
    throw new Error(`strategy_redundancy_reference_contract_invalid:${asOfDate}:${run.reference_contract_version ?? 'missing'}`)
  }

  const matrix = await learningDb.prepare(`
    SELECT strategy_id, strategy_version, strategy_status, family_id,
           symbol, evaluable, strategy_hit, affinity,
           strategy_registry_checksum, labeler_version,
           reference_contract_version
      FROM strategy_label_matrix_v4
     WHERE signal_date=? AND producer_run_id=?
     ORDER BY strategy_id, symbol
  `).bind(asOfDate, run.producer_run_id).all<{
    strategy_id: string
    strategy_version: string
    strategy_status: string
    family_id: string
    symbol: string
    evaluable: number
    strategy_hit: number
    affinity: number
    strategy_registry_checksum: string
    labeler_version: string | null
    reference_contract_version: string | null
  }>()
  const rows = matrix.results ?? []
  if (rows.length !== expectedCells) {
    throw new Error(`strategy_redundancy_matrix_count_mismatch:${asOfDate}:${rows.length}/${expectedCells}`)
  }
  const checksums = new Set(rows.map((row) => String(row.strategy_registry_checksum ?? '').trim()).filter(Boolean))
  if (checksums.size !== 1 || !checksums.has(String(run.strategy_registry_checksum ?? '').trim())) {
    throw new Error(`strategy_redundancy_registry_checksum_mismatch:${asOfDate}`)
  }
  if (rows.some((row) => String(row.labeler_version ?? '').trim() !== matrixLabelerVersion)) {
    throw new Error(`strategy_redundancy_matrix_row_labeler_contract_invalid:${asOfDate}`)
  }
  if (rows.some((row) => String(row.reference_contract_version ?? '').trim() !== matrixReferenceContractVersion)) {
    throw new Error(`strategy_redundancy_matrix_row_reference_contract_invalid:${asOfDate}`)
  }

  const strategyRows = new Map<string, {
    family_id: string | null
    version: string
    status: string
    symbols: Set<string>
  }>()
  for (const row of rows) {
    const strategyId = String(row.strategy_id ?? '').trim()
    const version = String(row.strategy_version ?? '').trim()
    const familyId = String(row.family_id ?? '').trim() || null
    const status = String(row.strategy_status ?? '').trim()
    if (!strategyId || !version || !status) {
      throw new Error(`strategy_redundancy_matrix_identity_missing:${asOfDate}`)
    }
    const current = strategyRows.get(strategyId)
    if (current && (current.version !== version || current.family_id !== familyId || current.status !== status)) {
      throw new Error(`strategy_redundancy_matrix_identity_conflict:${asOfDate}:${strategyId}`)
    }
    const state = current ?? { family_id: familyId, version, status, symbols: new Set<string>() }
    if (Number(row.evaluable) === 1 && Number(row.strategy_hit) === 1 && Number(row.affinity) > 0) {
      const symbol = String(row.symbol ?? '').trim().toUpperCase()
      if (symbol) state.symbols.add(symbol)
    }
    strategyRows.set(strategyId, state)
  }
  if (strategyRows.size !== Number(run.strategy_count ?? 0)) {
    throw new Error(`strategy_redundancy_strategy_count_mismatch:${asOfDate}:${strategyRows.size}/${run.strategy_count}`)
  }

  const canonicalRunIds = await loadCanonicalScreenerRunIds(env, asOfDate)
  const oofReturns = await loadMatureStrategyOofReturns(
    databaseForDataDomain(env, 'learning'), asOfDate, canonicalRunIds,
  )
  const strategies = [...strategyRows.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([strategyId, row]) => ({
      strategy_id: strategyId,
      family_id: row.family_id,
      symbols: [...row.symbols].sort(),
      oof_returns: oofReturns[strategyId] ?? [],
    }))
  const payload: StrategySimilarityEvidencePayload = {
    input_scope: 'mature_oof_residual_returns_with_same_day_overlap_diagnostic',
    strategies,
    edge_threshold: null,
    threshold_quantile: null,
    random_state: 0,
  }
  return {
    as_of_date: asOfDate,
    producer_run_id: run.producer_run_id,
    strategy_registry_checksum: run.strategy_registry_checksum,
    matrix_rows: rows.length,
    strategy_count: strategies.length,
    oof_strategy_count: strategies.filter((row) => row.oof_returns.length > 0).length,
    payload,
  }
}

export async function rebuildStrategyRedundancyArtifactForDate(env: Bindings, asOfDate: string) {
  const prepared = await prepareStrategyRedundancyBackfill(env, asOfDate)
  const result = await loadL125StrategySimilarityGraphEvidence(env, prepared.payload, asOfDate)
  if (!['modal_python', 'pending_maturity'].includes(result.status) || !result.artifact_id) {
    throw new Error(`strategy_redundancy_artifact_not_ready:${asOfDate}:${result.status}:${result.error ?? 'unknown'}`)
  }
  return {
    ...prepared,
    payload: undefined,
    status: result.status === 'modal_python' ? 'ready' : 'pending_maturity',
    artifact_id: result.artifact_id,
  }
}

function chunkArray<T>(items: T[], size: number): T[][] {
  const safeSize = Math.max(1, Math.min(D1_IN_CHUNK_SIZE, Math.floor(size || D1_IN_CHUNK_SIZE)))
  const chunks: T[][] = []
  for (let i = 0; i < items.length; i += safeSize) {
    chunks.push(items.slice(i, i + safeSize))
  }
  return chunks
}

export function evaluateL0RestrictionUniverseDrop(
  stockId: string,
  punishedSet: ReadonlySet<string>,
  precursorBlocked: ReadonlyMap<string, ConsecutiveAttentionHit>,
): {
  reasonCode: 'hard_trading_restriction_block' | 'disposition_precursor_block'
  evidence: Record<string, unknown>
} | null {
  if (punishedSet.has(stockId)) {
    return {
      reasonCode: 'hard_trading_restriction_block',
      evidence: { restricted: true, policy: 'hard_block' },
    }
  }
  const precursorHit = precursorBlocked.get(stockId)
  if (precursorHit) {
    return {
      reasonCode: 'disposition_precursor_block',
      evidence: {
        announced_dates: precursorHit.announcedDates,
        clause: precursorHit.clause,
        market: precursorHit.market,
        n: precursorHit.requiredDays,
        consecutive_days: precursorHit.consecutiveDays,
        source: precursorHit.source,
      },
    }
  }
  return null
}

export async function loadRestrictedScreenerSymbols(
  env: Bindings,
  runDate: string,
  evidenceMode: StrategyEvidenceMode,
  cfg?: Pick<TradingConfig, 'screener'> | null,
): Promise<{
  hardBlockedSymbols: Set<string>
  riskEvidenceSymbols: Set<string>
  sourceCounts: Record<string, number>
}> {
  const precursorCfg = resolveDispositionPrecursorConfig(cfg)
  if (precursorCfg.warnings.length > 0) {
    console.warn('[Screener] invalid screener.dispositionPrecursor fields degraded:', precursorCfg.warnings)
  }
  await refreshOfficialRestrictionsForL0(env, runDate, {
    evidenceMode,
    refreshTtlMinutes: precursorCfg.values.refreshTtlMinutes,
  })
  const restricted = await loadTradingRestrictionBuckets(env, runDate, {
    refreshOfficialIfStale: false,
    evidenceMode,
  })
  await env.KV.put(
    `market:trading_restrictions:summary:${runDate}`,
    JSON.stringify({
      count: restricted.riskEvidenceSymbols.size,
      hard_block_count: restricted.hardBlockedSymbols.size,
      risk_evidence_count: [...restricted.riskEvidenceSymbols].filter((symbol) => !restricted.hardBlockedSymbols.has(symbol)).length,
      source_counts: restricted.sourceCounts,
      hard_source_counts: restricted.hardSourceCounts,
      freshness: restricted.freshness,
      evidence_status: restricted.evidenceStatus,
      generated_at: new Date().toISOString(),
    }),
    { expirationTtl: 7 * 86400 },
  ).catch(() => {})
  assertTradingRestrictionPromotionAuthority(runDate, restricted.evidenceStatus)
  return {
    hardBlockedSymbols: restricted.hardBlockedSymbols,
    riskEvidenceSymbols: restricted.riskEvidenceSymbols,
    sourceCounts: restricted.sourceCounts,
  }
}

export interface ScreenerSelectionFlag {
  highFreq: boolean
  newMoney: boolean
  freq20d: number
}

export async function loadSelectionHistoryFlags(
  db: D1Database,
  symbols: string[],
  endDate: string,
  options: { highFreqThreshold?: number } = {},
): Promise<Map<string, ScreenerSelectionFlag>> {
  const uniqueSymbols = [...new Set(symbols.filter(Boolean))]
  const selectionFlagMap = new Map<string, ScreenerSelectionFlag>()
  for (const sym of uniqueSymbols) {
    selectionFlagMap.set(sym, { highFreq: false, newMoney: true, freq20d: 0 })
  }
  if (!uniqueSymbols.length) return selectionFlagMap

  const highFreqThreshold = Math.max(1, Math.floor(options.highFreqThreshold ?? 12))
  const historyRows: Array<{ symbol: string; freq20d: number; freq30d: number }> = []

  for (let i = 0; i < uniqueSymbols.length; i += D1_IN_CHUNK_SIZE) {
    const chunk = uniqueSymbols.slice(i, i + D1_IN_CHUNK_SIZE)
    const placeholders = chunk.map(() => '?').join(',')
    const response = await db.prepare(
      `SELECT
         symbol,
         SUM(CASE WHEN date >= date(?, '-20 days') THEN 1 ELSE 0 END) as freq20d,
         COUNT(*) as freq30d
       FROM screener_selection_history
       WHERE date >= date(?, '-30 days') AND date < ? AND symbol IN (${placeholders})
       GROUP BY symbol`,
    ).bind(endDate, endDate, endDate, ...chunk).all<{ symbol: string; freq20d: number; freq30d: number }>()
    if (!response.success || !Array.isArray(response.results)) throw new Error('selection_history_query_failed')
    historyRows.push(...response.results)
  }

  const historyMap = new Map(historyRows.map(r => [r.symbol, {
    freq20d: Number(r.freq20d ?? 0),
    freq30d: Number(r.freq30d ?? 0),
  }]))
  for (const sym of uniqueSymbols) {
    const history = historyMap.get(sym)
    const freq = history?.freq20d ?? 0
    selectionFlagMap.set(sym, {
      freq20d: freq,
      highFreq: freq >= highFreqThreshold,
      newMoney: (history?.freq30d ?? 0) === 0,
    })
  }
  return selectionFlagMap
}

export async function loadPreviousCanonicalL15Slate(
  db: D1Database,
  endDate: string,
): Promise<{ date: string | null; runId: string | null; symbols: string[] }> {
  const { results } = await db.prepare(`
    WITH previous_run AS (
      SELECT r.run_id, r.date
        FROM screener_funnel_runs r
       WHERE r.date < ?
         AND r.status = 'success'
         AND EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.run_id = r.run_id)
       ORDER BY r.date DESC, r.created_at DESC
       LIMIT 1
    )
    SELECT p.date, p.run_id, i.symbol
      FROM previous_run p
      JOIN screener_funnel_items i ON i.run_id = p.run_id
     WHERE i.stage = 'l1_candidate_seed_after_overlay'
       AND i.decision IN ('selected', 'pass')
     GROUP BY p.date, p.run_id, i.symbol
     ORDER BY i.symbol
  `).bind(endDate).all<{ date: string; run_id: string; symbol: string }>()
  const rows = results ?? []
  return {
    date: rows[0]?.date ?? null,
    runId: rows[0]?.run_id ?? null,
    symbols: [...new Set(rows.map((row) => String(row.symbol ?? '').trim().toUpperCase()).filter(Boolean))],
  }
}

// Joining the matrix by signal_date alone read every cell of the 60 mature dates
// (4.6M rows, 32 s per screener run on 2026-11-06). The strategies of a date are
// enumerated with one index seek each (a recursive MIN(strategy_id) walk over
// idx_strategy_label_matrix_v4_regime_veto), and the hits of each (date, strategy)
// are then an equality seek, so only hit cells are read.
// That form still read 3.7M rows (2026-11-12 insights): every hit cell re-scanned the
// canonical run-id JSON in a correlated EXISTS, and mature_dates read every label row
// of the newest ~65 dates for a DISTINCT. The JSON is expanded once against the 60
// mature dates, and the mature dates are a recursive MAX(signal_date) walk on the
// primary key (one row per mature date; an immature date is still walked to its end,
// ~850 rows per date, which only a backfill with a past as-of date meets). The unary +
// on outcome_known_date keeps the walk on the primary key.
// That form still took 13.4 s and read 453,696 rows for as-of 2026-11-11 (2026-11-14,
// D1 overloaded): ~2,300 canonical hits per date, each reading its index entry, a
// random matrix table row (~450 B, so almost one cold page per hit), its label and its
// matrix run header, plus a GROUP BY sorter row. The run header is now read once per
// canonical date (canonical_runs): producer_run_id is its primary key, so the former
// per-hit EXISTS matched at most that one row, and its compatibility, ready status and
// equality with the cell's contract and labeler versions are the same test. The hit
// seek then names the canonical producer, contract and labeler, and the partial
// covering idx_strategy_label_matrix_v4_oof_hits (learning 0069) answers it without
// touching the matrix table. counterfactual_production_effect is 0 in every row (CHECK): the
// term changes no row, it only matches that index's WHERE, which no other query repeats
// (local 22-date replica: 42,222 -> 5,105 distinct pages read
// cold; prod without the index, as-of 2026-11-11 over 10 dates: 93,545 -> 70,818 rows read,
// identical rows). Without that index the plan falls back to the former
// idx_strategy_label_matrix_v4_evaluable seek. Same rows, same aggregates: a
// JSON.stringify'd object has unique keys, so joining the (date, run id) pairs equals
// the former EXISTS. Bind order: as-of date three times, the canonical run-id JSON,
// the compatibility pairs, then the adjustment source.
export function buildMatureStrategyOofReturnsSql(formalMatureCompatibility: { sql: string }): string {
  return `
    WITH RECURSIVE mature_dates(signal_date, n) AS (
      SELECT (SELECT MAX(signal_date)
                FROM canonical_selection_labels_v4
               WHERE +outcome_known_date <= ?
                 AND signal_date < ?
                 AND label_schema_version = 'canonical-strategy-selection-label-v4'), 1
      UNION ALL
      SELECT (SELECT MAX(l.signal_date)
                FROM canonical_selection_labels_v4 l
               WHERE +l.outcome_known_date <= ?
                 AND l.signal_date < d.signal_date
                 AND l.label_schema_version = 'canonical-strategy-selection-label-v4'), d.n + 1
        FROM mature_dates d
       WHERE d.signal_date IS NOT NULL AND d.n < 60
    ),
    canonical_runs(signal_date, producer_run_id, reference_contract_version, labeler_version) AS MATERIALIZED (
      SELECT DISTINCT d.signal_date, mr.producer_run_id, mr.reference_contract_version, mr.labeler_version
        FROM mature_dates d
        JOIN json_each(?) h ON h.key=d.signal_date
        JOIN strategy_label_matrix_runs_v4 mr ON mr.producer_run_id=h.value
       WHERE d.signal_date IS NOT NULL
         AND mr.status='ready'
         AND ${formalMatureCompatibility.sql}
    ),
    strategies(signal_date, producer_run_id, reference_contract_version, labeler_version, strategy_id) AS (
      SELECT c.signal_date, c.producer_run_id, c.reference_contract_version, c.labeler_version,
             (SELECT MIN(m.strategy_id) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=c.signal_date)
        FROM canonical_runs c
      UNION ALL
      SELECT s.signal_date, s.producer_run_id, s.reference_contract_version, s.labeler_version,
             (SELECT MIN(m.strategy_id) FROM strategy_label_matrix_v4 m
               WHERE m.signal_date=s.signal_date AND m.strategy_id>s.strategy_id)
        FROM strategies s
       WHERE s.strategy_id IS NOT NULL
    )
    SELECT m.strategy_id, m.signal_date,
           AVG(l.residual_return_net) residual_return,
           COUNT(*) sample_count
      FROM strategies s
      CROSS JOIN strategy_label_matrix_v4 m
        ON m.signal_date=s.signal_date
       AND m.strategy_id=s.strategy_id
       AND m.evaluable=1
       AND m.strategy_hit=1
       AND m.producer_run_id=s.producer_run_id
       AND m.reference_contract_version=s.reference_contract_version
       AND m.labeler_version=s.labeler_version
       AND m.counterfactual_production_effect=0
      CROSS JOIN canonical_selection_labels_v4 l
        ON l.signal_date=m.signal_date
       AND l.symbol=m.symbol
       AND l.producer_run_id=m.producer_run_id
       AND l.label_schema_version='canonical-strategy-selection-label-v4'
       AND l.adjustment_source=?
       AND l.reference_contract_version=m.reference_contract_version
     WHERE s.strategy_id IS NOT NULL
     GROUP BY m.strategy_id, m.signal_date
    HAVING COUNT(*) >= 3
     ORDER BY m.strategy_id, m.signal_date
  `
}

// Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
// Shared writers across tables written by marketScreener.ts:
//   - core.daily_recommendations: marketScreener.ts, screenerSeedQuality.ts, auditJsonArchive.ts,
//     ml-controller/services/recommendation_service.py, ml-controller/services/native_paper_state.py,
//     ml-controller/services/screener_core_replay.py
//     [Phase 2 cutover precondition (CR r1 S4): ALL shared writers above MUST also acquire
//      `pg_advisory_xact_lock(hashtextextended('core:daily_recommendations:date:' || $1::text, 0))`
//      with `SET LOCAL lock_timeout = '5s'` before live PG cutover; currently only marketScreener.ts holds it.]
//   - core.stocks: marketScreener.ts, screenerSeedQuality.ts, finlabTaxonomy.ts, worker/src/routes/stocks.ts,
//     ml-controller/services/finlab_canonical_materializer.py, ml-controller/services/native_paper_state.py,
//     ml-controller/services/screener_core_replay.py, tools/finlab_paper_benchmark_backfill.py,
//     tools/finlab_v4_remote_backfill.py, tools/repair_finlab_taxonomy_owner.py
//     [Phase 2 cutover precondition (CR r1 S4): ALL shared watchlist/stocks writers above MUST also acquire
//      `pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))`
//      with `SET LOCAL lock_timeout = '5s'` before live PG cutover; currently only marketScreener.ts holds it.]
//   - ops.pipeline_runs & ops.screener_funnel_runs: marketScreener.ts, artifactLifecycle.ts
//   - ops.screener_funnel_items: marketScreener.ts, artifactLifecycle.ts, auditJsonArchive.ts,
//     pitResidualFunnelEnrichment.ts, datasetSnapshots.ts, legacyHotDataRetirement.ts,
//     retentionExactRows.ts, ml-controller/services/retention_archive.py,
//     ml-controller/services/recommendation_service.py
//   - learning.strategy_redundancy_artifacts_v1: marketScreener.ts (sole writer)
//   - market.sector_heat: marketScreener.ts (sole writer)
//   - market.screener_selection_history: marketScreener.ts (sole writer)
export const MARKET_SCREENER_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PRUNE_SCREENER_SEED_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('core:daily_recommendations:date:' || $1::text, 0))"

export const SCREENER_WATCHLIST_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))"

export const PERSIST_STRATEGY_REDUNDANCY_ARTIFACT_PG_SQL = `INSERT INTO learning.strategy_redundancy_artifacts_v1 (
  artifact_id, as_of_date, status, source_contract, strategy_count,
  paired_date_count, oof_max_date, edge_count, effective_strategy_count,
  graph_json, evidence_artifact_id, created_at
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
  to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (artifact_id) DO UPDATE SET
  status = EXCLUDED.status,
  source_contract = EXCLUDED.source_contract,
  strategy_count = EXCLUDED.strategy_count,
  paired_date_count = EXCLUDED.paired_date_count,
  oof_max_date = EXCLUDED.oof_max_date,
  edge_count = EXCLUDED.edge_count,
  effective_strategy_count = EXCLUDED.effective_strategy_count,
  graph_json = EXCLUDED.graph_json,
  evidence_artifact_id = EXCLUDED.evidence_artifact_id,
  created_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`

export const STRATEGY_REDUNDANCY_CANONICAL_HEAD_PG_SQL =
  'SELECT run_id FROM ops.canonical_run_heads WHERE logical_run_key = $1 ORDER BY logical_run_key ASC LIMIT 1'

export const STRATEGY_REDUNDANCY_MATRIX_RUN_PG_SQL = `SELECT mr.producer_run_id, mr.status, mr.strategy_count, mr.expected_cell_count,
       mr.persisted_cell_count, mr.strategy_registry_checksum, mr.labeler_version,
       mr.reference_contract_version
  FROM learning.strategy_label_matrix_runs_v4 mr
 WHERE mr.signal_date = $1 AND mr.producer_run_id = $2
 ORDER BY sv_compat.sqlite_datetime(mr.updated_at) DESC NULLS LAST, mr.producer_run_id ASC
 LIMIT 1`

export const STRATEGY_REDUNDANCY_MATRIX_CELLS_PG_SQL = `SELECT strategy_id, strategy_version, strategy_status, family_id, symbol,
       evaluable, strategy_hit, affinity, strategy_registry_checksum,
       labeler_version, reference_contract_version
  FROM learning.strategy_label_matrix_v4
 WHERE signal_date = $1 AND producer_run_id = $2
 ORDER BY strategy_id ASC, symbol ASC`

export function buildSelectionHistoryFlagsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error(`selection_history_flags_invalid_symbol_count:${symbolCount}`)
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${4 + i}`).join(', ')
  return `SELECT symbol,
       SUM(CASE WHEN date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($1, '-20 days')) THEN 1 ELSE 0 END)::bigint AS freq20d,
       COUNT(*) AS freq30d
  FROM market.screener_selection_history
 WHERE date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($2, '-30 days'))
   AND date < $3
   AND symbol IN (${placeholders})
 GROUP BY symbol`
}

export const PREVIOUS_CANONICAL_L15_SLATE_PG_SQL = `WITH previous_run AS (
  SELECT r.run_id, r.date
    FROM ops.screener_funnel_runs r
   WHERE r.date < $1
     AND r.status = 'success'
     AND EXISTS (SELECT 1 FROM ops.canonical_run_heads h WHERE h.run_id = r.run_id)
   ORDER BY r.date DESC, r.created_at DESC, r.legacy_rowid ASC
   LIMIT 1
)
SELECT p.date, p.run_id, i.symbol
  FROM previous_run p
  JOIN ops.screener_funnel_items i ON i.run_id = p.run_id
 WHERE i.stage = 'l1_candidate_seed_after_overlay'
   AND i.decision IN ('selected', 'pass')
 GROUP BY p.date, p.run_id, i.symbol
 ORDER BY i.symbol ASC`

/** Convert a real production formal-mature compatibility fragment from `?` to numbered `$N` binds. */
export function convertFormalMatureCompatibilityToPg(
  fragment: { sql: string; binds?: readonly unknown[] },
  startParamIndex: number,
): { sql: string; paramCount: number } {
  const rawSql = String(fragment?.sql ?? '').trim()
  if (!rawSql) throw new Error('mature_strategy_oof_pg_fragment_missing')
  let idx = startParamIndex
  const pgSql = rawSql.replace(/\?/g, () => `$${idx++}`)
  const paramCount = idx - startParamIndex
  if (paramCount < 1) throw new Error('mature_strategy_oof_pg_fragment_has_no_binds')
  return { sql: pgSql, paramCount }
}

/** PG-native OOF return query; fails closed if the real production PG compatibility fragment is missing. */
export function buildMatureStrategyOofReturnsPgSql(
  formalMatureCompatibilityPg: { sql: string; paramCount: number },
): string {
  const fragSql = String(formalMatureCompatibilityPg?.sql ?? '').trim()
  const paramCount = Number(formalMatureCompatibilityPg?.paramCount ?? 0)
  if (!fragSql || !Number.isInteger(paramCount) || paramCount < 1 || fragSql.includes('?')) {
    throw new Error('mature_strategy_oof_pg_compatibility_fragment_invalid')
  }
  const adjSourceParam = 5 + paramCount
  return `
    WITH RECURSIVE mature_dates(signal_date, n) AS (
      SELECT (SELECT MAX(signal_date)
                FROM learning.canonical_selection_labels_v4
               WHERE outcome_known_date <= $1
                 AND signal_date < $2
                 AND label_schema_version = 'canonical-strategy-selection-label-v4'), 1
      UNION ALL
      SELECT (SELECT MAX(l.signal_date)
                FROM learning.canonical_selection_labels_v4 l
               WHERE l.outcome_known_date <= $3
                 AND l.signal_date < d.signal_date
                 AND l.label_schema_version = 'canonical-strategy-selection-label-v4'), d.n + 1
        FROM mature_dates d
       WHERE d.signal_date IS NOT NULL AND d.n < 60
    ),
    canonical_runs(signal_date, producer_run_id, reference_contract_version, labeler_version) AS MATERIALIZED (
      SELECT DISTINCT d.signal_date, mr.producer_run_id, mr.reference_contract_version, mr.labeler_version
        FROM mature_dates d
        JOIN jsonb_each_text($4::text::jsonb) AS h(key, value) ON h.key = d.signal_date
        JOIN learning.strategy_label_matrix_runs_v4 mr ON mr.producer_run_id = h.value
       WHERE d.signal_date IS NOT NULL
         AND mr.status = 'ready'
         AND ${fragSql}
    ),
    strategies(signal_date, producer_run_id, reference_contract_version, labeler_version, strategy_id) AS (
      SELECT c.signal_date, c.producer_run_id, c.reference_contract_version, c.labeler_version,
             (SELECT MIN(m.strategy_id) FROM learning.strategy_label_matrix_v4 m
               WHERE m.signal_date = c.signal_date)
        FROM canonical_runs c
      UNION ALL
      SELECT s.signal_date, s.producer_run_id, s.reference_contract_version, s.labeler_version,
             (SELECT MIN(m.strategy_id) FROM learning.strategy_label_matrix_v4 m
               WHERE m.signal_date = s.signal_date AND m.strategy_id > s.strategy_id)
        FROM strategies s
       WHERE s.strategy_id IS NOT NULL
    )
    SELECT m.strategy_id, m.signal_date,
           AVG(l.residual_return_net) AS residual_return,
           COUNT(*) AS sample_count
      FROM strategies s
      INNER JOIN learning.strategy_label_matrix_v4 m
        ON m.signal_date = s.signal_date
       AND m.strategy_id = s.strategy_id
       AND m.evaluable = 1
       AND m.strategy_hit = 1
       AND m.producer_run_id = s.producer_run_id
       AND m.reference_contract_version = s.reference_contract_version
       AND m.labeler_version = s.labeler_version
       AND m.counterfactual_production_effect = 0
      INNER JOIN learning.canonical_selection_labels_v4 l
        ON l.signal_date = m.signal_date
       AND l.symbol = m.symbol
       AND l.producer_run_id = m.producer_run_id
       AND l.label_schema_version = 'canonical-strategy-selection-label-v4'
       AND l.adjustment_source = $${adjSourceParam}
       AND l.reference_contract_version = m.reference_contract_version
     WHERE s.strategy_id IS NOT NULL
     GROUP BY m.strategy_id, m.signal_date
    HAVING COUNT(*) >= 3
     ORDER BY m.strategy_id ASC, m.signal_date ASC
  `
}

export function buildTopTaxonomyTagsForSymbolsPgSql(symbolCount: number, hasAsOfDate: boolean): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error(`top_taxonomy_tags_invalid_symbol_count:${symbolCount}`)
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  const finlabAsOfClause = hasAsOfDate
    ? ` AND sv_compat.sqlite_date(as_of_date) <= sv_compat.sqlite_date($${symbolCount + 1})`
    : ''
  return `SELECT symbol, tag, tag_type
         FROM (
           SELECT symbol, tag, tag_type, weight, 1 AS priority
             FROM market.finlab_taxonomy_tags
            WHERE ((tag_type = 'industry' AND source = 'finlab.security_categories')
                OR (tag_type IN ('industry_theme', 'subindustry')
                    AND source = 'finlab.security_industry_themes'))
              AND symbol IN (${placeholders})${finlabAsOfClause}
         ) AS tagged
        ORDER BY symbol ASC, priority ASC, weight DESC, tag ASC, tag_type ASC`
}

export const SCREENER_FUNNEL_RUNS_UPSERT_PG_SQL = `INSERT INTO ops.screener_funnel_runs
  (run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata, debug_log)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (run_id) DO UPDATE SET
  status = EXCLUDED.status,
  universe_count = EXCLUDED.universe_count,
  candidate_count = EXCLUDED.candidate_count,
  final_count = EXCLUDED.final_count,
  emerging_count = EXCLUDED.emerging_count,
  metadata = EXCLUDED.metadata,
  debug_log = EXCLUDED.debug_log`

export const SCREENER_FUNNEL_ITEMS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const SCREENER_FUNNEL_ITEMS_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:screener_funnel_items:' || $1::text || ':' || $2::text, 0))"

export const SCREENER_FUNNEL_ITEMS_INSERT_PG_SQL = `INSERT INTO ops.screener_funnel_items
  (run_id, date, symbol, name, stage, decision, reason_code, score_before, score_after, rank, evidence)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`

export const SCREENER_FUNNEL_RUNS_UPSERT_ERROR_PG_SQL = `INSERT INTO ops.screener_funnel_runs
  (run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata, debug_log)
VALUES ($1, $2, 'error', $3, $4, $5, $6, $7, $8)
ON CONFLICT (run_id) DO UPDATE SET
  status = 'error',
  universe_count = EXCLUDED.universe_count,
  candidate_count = EXCLUDED.candidate_count,
  final_count = EXCLUDED.final_count,
  emerging_count = EXCLUDED.emerging_count,
  metadata = EXCLUDED.metadata,
  debug_log = EXCLUDED.debug_log`

export const SCREENER_PIPELINE_RUNS_MARK_READY_PG_SQL = `UPDATE ops.pipeline_runs
   SET status = 'ready',
       artifact_id = $1,
       updated_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE run_id = $2 AND status = 'writing'`

export const SCREENER_PIPELINE_RUNS_MARK_FAILED_PG_SQL = `UPDATE ops.pipeline_runs
   SET status = 'failed',
       error_code = $1,
       updated_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE run_id = $2`

/** Standalone row-level FOR UPDATE locks between advisory lock and daily_recommendations DELETE (Rule #2). */
export const PRUNE_SCREENER_SEED_ALL_ROW_LOCK_PG_SQL =
  'SELECT id FROM core.daily_recommendations WHERE date = $1 ORDER BY id ASC FOR UPDATE'

export const PRUNE_SCREENER_SEED_DELETE_ALL_PG_SQL =
  'DELETE FROM core.daily_recommendations WHERE date = $1'

export const PRUNE_SCREENER_SEED_SELECT_SYMBOLS_PG_SQL =
  'SELECT symbol FROM core.daily_recommendations WHERE date = $1'

export const PRUNE_SCREENER_SEED_SYMBOL_ROW_LOCK_PG_SQL =
  'SELECT id FROM core.daily_recommendations WHERE date = $1 AND symbol = $2 ORDER BY id ASC FOR UPDATE'

export const PRUNE_SCREENER_SEED_DELETE_SYMBOL_PG_SQL =
  'DELETE FROM core.daily_recommendations WHERE date = $1 AND symbol = $2'

export const SCREENER_SECTOR_MAPPING_PG_SQL =
  "SELECT symbol, name, sector, market FROM core.stocks WHERE sector IS NOT NULL AND sector <> ''"

export function buildStrategyRawFundamentalFeaturesPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error(`strategy_raw_fundamentals_invalid_symbol_count:${symbolCount}`)
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  const pAvail = symbolCount + 1
  const pAsOf = symbolCount + 2
  const pDaily = symbolCount + 3
  const canonicalColumns = RAW_FUNDAMENTAL_FIELDS.map(([, column]) => column).join(', ')
  const nonNullPredicate = RAW_FUNDAMENTAL_FIELDS.map(([, column]) => `${column} IS NOT NULL`).join(' OR ')
  return `SELECT stock_id AS symbol,
         available_date,
         period,
         source,
         ${canonicalColumns}
    FROM market.canonical_fundamental_features
   WHERE stock_id IN (${placeholders})
     AND available_date <= $${pAvail}
     AND as_of_date <= $${pAsOf}
     AND source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation')
     AND (
       source = 'finlab.fundamental_factor_diversity'
       OR (source = 'finlab.daily_valuation' AND available_date = $${pDaily})
     )
     AND (${nonNullPredicate})
   ORDER BY stock_id ASC, available_date DESC, period DESC, source ASC`
}

export function buildStrategyRawRevenueMonthlyPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error(`strategy_raw_revenue_invalid_symbol_count:${symbolCount}`)
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  const pEnd1 = symbolCount + 1
  const pEnd2 = symbolCount + 2
  return `SELECT r.stock_id AS symbol, r.yoy, r.mom
    FROM market.canonical_revenue_monthly r
   WHERE r.stock_id IN (${placeholders})
     AND r.revenue_month <= $${pEnd1}
     AND r.revenue_month = (
       SELECT MAX(r2.revenue_month)
         FROM market.canonical_revenue_monthly r2
        WHERE r2.stock_id = r.stock_id
          AND r2.revenue_month <= $${pEnd2}
     )
   ORDER BY r.stock_id ASC, r.revenue_month ASC, r.source ASC`
}

export const SCREENER_LATEST_MARKET_BREADTH_PG_SQL =
  'SELECT advance_ratio FROM market.market_breadth WHERE date <= $1 ORDER BY date DESC LIMIT 1'

export const SCREENER_LATEST_US_SENTIMENT_PG_SQL =
  'SELECT sentiment FROM market.us_market_signals WHERE date <= $1 ORDER BY date DESC LIMIT 1'

export function buildStrategyRawSectorFlowPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error(`strategy_raw_sector_flow_invalid_symbol_count:${symbolCount}`)
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  const pDate = symbolCount + 1
  return `SELECT s.symbol,
         MAX(s.net_amount) AS sector_net_amount,
         MAX(CASE WHEN s.classification IS NULL THEN NULL WHEN s.classification = 'top' THEN 1 ELSE 0 END) AS sector_flow_core,
         MAX(s.volume_ratio) AS sector_volume_ratio,
         MAX(f.rs_ratio) AS sector_rs_ratio,
         MAX(f.rs_momentum) AS sector_rs_momentum,
         MAX(f.turnover_share_delta) AS sector_turnover_share_delta
    FROM market.sector_flow_stocks s
    LEFT JOIN market.sector_flow f
      ON f.date = s.date
     AND f.sector = s.theme
     AND f.classification IN ('theme', 'industry_theme', 'industry', 'subindustry')
   WHERE s.symbol IN (${placeholders})
     AND s.date = $${pDate}
   GROUP BY s.symbol`
}

/** Standalone row-level FOR UPDATE locks between advisory lock and watchlist updates (Rule #2). */
export const SCREENER_WATCHLIST_ALL_ROW_LOCK_PG_SQL =
  "SELECT id FROM core.stocks WHERE source = 'screener' AND COALESCE(pinned, 0) = 0 ORDER BY id ASC FOR UPDATE"

export const SCREENER_WATCHLIST_DEACTIVATE_ALL_PG_SQL =
  "UPDATE core.stocks SET in_current_watchlist = 0 WHERE source = 'screener' AND COALESCE(pinned, 0) = 0"

export const SCREENER_WATCHLIST_SELECT_ACTIVE_PG_SQL =
  "SELECT symbol FROM core.stocks WHERE source = 'screener' AND COALESCE(pinned, 0) = 0 AND in_current_watchlist = 1"

export const SCREENER_WATCHLIST_SYMBOL_ROW_LOCK_PG_SQL =
  "SELECT id FROM core.stocks WHERE source = 'screener' AND COALESCE(pinned, 0) = 0 AND symbol = $1 ORDER BY id ASC FOR UPDATE"

export const SCREENER_WATCHLIST_DEACTIVATE_SYMBOL_PG_SQL =
  "UPDATE core.stocks SET in_current_watchlist = 0 WHERE source = 'screener' AND COALESCE(pinned, 0) = 0 AND symbol = $1"

export const SCREENER_WATCHLIST_UPSERT_STOCK_PG_SQL = `INSERT INTO core.stocks (symbol, name, market, sector, in_current_watchlist, source)
VALUES ($1, $2, $3, $4, 1, 'screener')
ON CONFLICT (symbol) DO UPDATE SET
  in_current_watchlist = 1,
  market = EXCLUDED.market,
  source = CASE WHEN COALESCE(core.stocks.pinned, 0) = 1 THEN core.stocks.source ELSE 'screener' END,
  sector = COALESCE(EXCLUDED.sector, core.stocks.sector),
  updated_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`

export const SCREENER_STORE_SECTOR_HEAT_PG_SQL = `INSERT INTO market.sector_heat
  (date, sector, score, chip_flow, relative_strength, volume_expansion, momentum, top_stocks)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (date, sector) DO UPDATE SET
  score = EXCLUDED.score,
  chip_flow = EXCLUDED.chip_flow,
  relative_strength = EXCLUDED.relative_strength,
  volume_expansion = EXCLUDED.volume_expansion,
  momentum = EXCLUDED.momentum,
  top_stocks = EXCLUDED.top_stocks`

export const SCREENER_INDUSTRY_MAPPING_PG_SQL =
  "SELECT symbol, tag FROM (SELECT symbol, tag, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY sv_compat.sqlite_date(as_of_date) DESC NULLS LAST, tag ASC) AS rn FROM market.finlab_taxonomy_tags WHERE tag_type = 'industry' AND source = 'finlab.security_categories') AS ranked WHERE rn = 1 ORDER BY symbol ASC"

export const SCREENER_MARKET_LATEST_PRICE_DATE_PG_SQL =
  'SELECT MAX(date) AS d FROM market.stock_prices WHERE date <= $1'

export const SCREENER_MARKET_SIXTH_PRICE_DATE_PG_SQL =
  'SELECT date FROM (SELECT DISTINCT date FROM market.stock_prices WHERE date <= $1 ORDER BY date DESC LIMIT 6) AS recent ORDER BY date ASC LIMIT 1'

export const SCREENER_BENCHMARK_CLOSE_PAIR_PG_SQL =
  'SELECT MAX(CASE WHEN date = $1 THEN close END) AS latest, MAX(CASE WHEN date = $2 THEN close END) AS old FROM market.stock_prices WHERE stock_id = $3 AND date IN ($4, $5)'

export const SCREENER_MARKET_PAIR_RETURNS_PG_SQL =
  'SELECT (sp1.close - sp2.close) / sp2.close AS ret FROM market.stock_prices sp1 JOIN market.stock_prices sp2 ON sp1.stock_id = sp2.stock_id WHERE sp1.date = $1 AND sp2.date = $2 AND sp2.close > 0'

export function buildScreenerRecentPriceDaysCountPgSql(stockIdCount: number): string {
  if (!Number.isInteger(stockIdCount) || stockIdCount < 1) {
    throw new Error(`screener_recent_price_days_invalid_count:${stockIdCount}`)
  }
  const ph = Array.from({ length: stockIdCount }, (_, i) => `$${i + 1}`).join(', ')
  const pEnd1 = stockIdCount + 1
  const pEnd2 = stockIdCount + 2
  return `SELECT stock_id, COUNT(date) AS days_count
    FROM market.stock_prices
   WHERE stock_id IN (${ph})
     AND date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($${pEnd1}, '-7 days'))
     AND date <= $${pEnd2}
   GROUP BY stock_id`
}

export function buildScreenerWatchlistEnsureActivePgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount < 1) {
    throw new Error(`screener_watchlist_ensure_active_invalid_count:${symbolCount}`)
  }
  const ph = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(', ')
  return `UPDATE core.stocks SET in_current_watchlist = 1 WHERE symbol IN (${ph})`
}

export const SCREENER_SELECTION_HISTORY_INSERT_IGNORE_PG_SQL = `INSERT INTO market.screener_selection_history (date, stock_id, symbol, score, industry)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (date, symbol) DO NOTHING`

export function buildScreenerMissingTechnicalIndicatorsPgSql(stockIdCount: number): string {
  if (!Number.isInteger(stockIdCount) || stockIdCount < 1) {
    throw new Error(`screener_missing_ti_invalid_count:${stockIdCount}`)
  }
  const ph = Array.from({ length: stockIdCount }, (_, i) => `$${i + 1}`).join(', ')
  const pEnd1 = stockIdCount + 1
  const pEnd2 = stockIdCount + 2
  return `SELECT prices.stock_id
    FROM (SELECT DISTINCT stock_id FROM market.stock_prices WHERE stock_id IN (${ph})) AS prices
   WHERE NOT EXISTS (
     SELECT 1 FROM market.technical_indicators ti
      WHERE ti.stock_id = prices.stock_id
        AND ti.date >= sv_compat.sqlite_date(sv_compat.sqlite_datetime($${pEnd1}, '-3 days'))
        AND ti.date <= $${pEnd2}
   )`
}

export const SCREENER_FACTOR_IC_RECS_PG_SQL = `SELECT r.symbol, r.date, r.score_components
  FROM core.daily_recommendations r
 WHERE r.date >= to_char((CURRENT_TIMESTAMP AT TIME ZONE 'UTC') - INTERVAL '30 days', 'YYYY-MM-DD')
 ORDER BY r.date ASC, r.symbol ASC`

export async function loadMatureStrategyOofReturns(
  db: D1Database,
  asOfDate: string,
  canonicalRunIds: Record<string, string>,
): Promise<Record<string, Array<{ signal_date: string; residual_return: number; sample_count: number }>>> {
  const formalMatureCompatibility = buildStrategyFormalMatureCompatibilitySql('mr')
  const { results } = await db.prepare(buildMatureStrategyOofReturnsSql(formalMatureCompatibility)).bind(
    asOfDate,
    asOfDate,
    asOfDate,
    JSON.stringify(canonicalRunIds),
    ...formalMatureCompatibility.binds,
    CANONICAL_SELECTION_ADJUSTMENT_SOURCE,
  ).all<{
    strategy_id: string
    signal_date: string
    residual_return: number | string
    sample_count: number | string
  }>()
  const output: Record<string, Array<{ signal_date: string; residual_return: number; sample_count: number }>> = {}
  for (const row of results ?? []) {
    const strategyId = String(row.strategy_id ?? '').trim()
    const residualReturn = Number(row.residual_return)
    const sampleCount = Number(row.sample_count)
    if (!strategyId || !Number.isFinite(residualReturn) || !Number.isFinite(sampleCount)) continue
    output[strategyId] ??= []
    output[strategyId].push({
      signal_date: row.signal_date,
      residual_return: residualReturn,
      sample_count: Math.max(0, Math.floor(sampleCount)),
    })
  }
  return output
}


interface ScreenerFunnelItemInput {
  symbol: string
  name?: string | null
  stage: string
  decision: 'pass' | 'drop' | 'selected' | 'observe'
  reasonCode: string
  scoreBefore?: number | null
  scoreAfter?: number | null
  rank?: number | null
  evidence?: Record<string, unknown>
}

function pushFunnelItem(items: ScreenerFunnelItemInput[], item: ScreenerFunnelItemInput): void {
  items.push({
    ...item,
    symbol: String(item.symbol || '').trim(),
    evidence: item.evidence ?? {},
  })
}


export async function queryTopTaxonomyTagsForSymbols(
  db: D1Database,
  symbols: string[],
  chunkSize = 400,
  asOfDate?: string,
): Promise<Array<{ symbol: string; tag: string; tag_type?: string }>> {
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol || '').trim()).filter(Boolean))]
  const safeChunkSize = Math.max(1, Math.min(D1_IN_CHUNK_SIZE, Math.floor(chunkSize || D1_IN_CHUNK_SIZE)))
  const rows: Array<{ symbol: string; tag: string; tag_type?: string }> = []
  const decisionDate = String(asOfDate ?? '').slice(0, 10)
  const finlabAsOfClause = decisionDate ? ' AND date(as_of_date) <= date(?)' : ''

  for (let i = 0; i < uniqueSymbols.length; i += safeChunkSize) {
    const chunk = uniqueSymbols.slice(i, i + safeChunkSize)
    const placeholders = chunk.map(() => '?').join(',')
    const statement = db.prepare(
      `SELECT symbol, tag, tag_type
         FROM (
           SELECT symbol, tag, tag_type, weight, 1 AS priority
             FROM finlab_taxonomy_tags
            WHERE ((tag_type='industry' AND source='finlab.security_categories')
                OR (tag_type IN ('industry_theme','subindustry')
                    AND source='finlab.security_industry_themes'))
              AND symbol IN (${placeholders})${finlabAsOfClause}
         )
        ORDER BY symbol, priority ASC, weight DESC`
    )
    const params = decisionDate
      ? [...chunk, decisionDate]
      : [...chunk]
    const { results } = await statement.bind(...params).all<{ symbol: string; tag: string; tag_type?: string }>()
    rows.push(...(results ?? []))
  }

  return rows
}

async function materializeScreenerThemeRuntime(
  db: D1Database,
  date: string,
  symbols: string[],
): Promise<{ signals: number; tags: number; features: number }> {
  const tags = await queryTopTaxonomyTagsForSymbols(db, symbols, 400, date) as FinLabTaxonomyTagRow[]
  const generatedAt = new Date().toISOString()
  const signals = buildFinLabTaxonomyThemeSignals(tags, date, generatedAt)
  await upsertThemeSignals(db, signals)
  const featureReport = await refreshStockThemeFeaturesFromSignals(db, date)
  return {
    signals: signals.length,
    tags: tags.length,
    features: featureReport.features,
  }
}

interface SymbolTaxonomyProfile {
  industry?: string
  industryTheme?: string
  subindustry?: string
  concepts: string[]
  tags: string[]
}

function rrgClassificationForTagType(tagType: string | null | undefined): string {
  const normalized = String(tagType || '').trim()
  return normalized === 'concept' ? 'theme' : normalized
}

async function loadSymbolTaxonomyProfiles(
  db: D1Database,
  symbols: string[],
  asOfDate?: string,
): Promise<Map<string, SymbolTaxonomyProfile>> {
  const rows = await queryTopTaxonomyTagsForSymbols(db, symbols, 400, asOfDate)
  const profiles = new Map<string, SymbolTaxonomyProfile>()
  for (const row of rows) {
    const symbol = String(row.symbol || '').trim()
    const tag = String(row.tag || '').trim()
    if (!symbol || !tag) continue
    const profile = profiles.get(symbol) ?? { concepts: [], tags: [] }
    const tagType = String(row.tag_type || 'concept')
    if (tagType === 'industry' && !profile.industry) profile.industry = tag
    else if (tagType === 'industry_theme' && !profile.industryTheme) profile.industryTheme = tag
    else if (tagType === 'subindustry' && !profile.subindustry) profile.subindustry = tag
    else if (!profile.concepts.includes(tag)) profile.concepts.push(tag)
    if (!profile.tags.includes(tag)) profile.tags.push(tag)
    profiles.set(symbol, profile)
  }
  return profiles
}

function taxonomyDisplay(profile: SymbolTaxonomyProfile | undefined, fallback: string): string {
  // A scalar compatibility field must use FinLab formal industry. Themes and
  // subindustries remain multi-valued metadata and must not be collapsed into
  // an arbitrary first tag.
  return profile?.industry || fallback
}

function taxonomyWatchPoint(profile: SymbolTaxonomyProfile | undefined): string | null {
  if (!profile) return null
  const parts = [
    profile.industry ? `industry=${profile.industry}` : null,
    profile.industryTheme ? `industry_theme=${profile.industryTheme}` : null,
    profile.subindustry ? `subindustry=${profile.subindustry}` : null,
    profile.concepts.length ? `concept=${profile.concepts.slice(0, 3).join('/')}` : null,
  ].filter(Boolean)
  return parts.length ? `taxonomy:${parts.join(',')}` : null
}

function round1(value: number): number {
  return Math.round(value * 10) / 10
}



export function selectScreenerFunnelItemsForPersistence(items: ScreenerFunnelItemInput[]): ScreenerFunnelItemInput[] {
      const pipelineSeed = items.filter((item) => SCREENER_FUNNEL_PIPELINE_SEED_STAGES.has(item.stage))
      const auditCritical = items.filter((item) =>
        !SCREENER_FUNNEL_PIPELINE_SEED_STAGES.has(item.stage) &&
        SCREENER_FUNNEL_AUDIT_CRITICAL_STAGES.has(item.stage)
      )
      const uncapped = items.filter((item) =>
        !SCREENER_FUNNEL_PIPELINE_SEED_STAGES.has(item.stage) &&
        !SCREENER_FUNNEL_AUDIT_CRITICAL_STAGES.has(item.stage) &&
        SCREENER_FUNNEL_UNCAPPED_STAGES.has(item.stage)
      )
      const nonCritical = items.filter((item) =>
        !SCREENER_FUNNEL_PIPELINE_SEED_STAGES.has(item.stage) &&
        !SCREENER_FUNNEL_AUDIT_CRITICAL_STAGES.has(item.stage) &&
        !SCREENER_FUNNEL_UNCAPPED_STAGES.has(item.stage)
      )
      const nonCriticalBudget = SCREENER_FUNNEL_MAX_ITEMS - pipelineSeed.length - auditCritical.length - uncapped.length
      const persistedItems = [
        ...pipelineSeed,
        ...auditCritical,
        ...uncapped,
        ...nonCritical.slice(0, Math.max(0, nonCriticalBudget)),
      ] // The soft cap must never discard required seed, native PIT evidence or the universe block.
      return persistedItems
}

export async function persistScreenerFunnelItems(
  opsDb: D1Database,
  input: { runId: string; date: string },
  persistedItems: ScreenerFunnelItemInput[],
): Promise<void> {
  const itemsByStage = new Map<string, ScreenerFunnelItemInput[]>()
  for (const item of persistedItems) {
    const list = itemsByStage.get(item.stage)
    if (list) list.push(item)
    else itemsByStage.set(item.stage, [item])
  }
  for (const stage of [...itemsByStage.keys()].sort()) {
    const stageItems = itemsByStage.get(stage) ?? []
    for (let i = 0; i < stageItems.length; i += 50) {
      const slice = stageItems.slice(i, i + 50)
      await withDomainTransaction(
        opsDb,
        'ops',
        [advisoryLock('ops', `ops:screener_funnel_items:${input.runId}:${stage}`)],
        () => opsDb.batch(slice.map((item) =>
          opsDb.prepare(`
                INSERT INTO screener_funnel_items
                  (run_id, date, symbol, name, stage, decision, reason_code, score_before, score_after, rank, evidence)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
              `).bind(
            input.runId,
            input.date,
            item.symbol,
            item.name ?? null,
            item.stage,
            item.decision,
            item.reasonCode,
            item.scoreBefore ?? null,
            item.scoreAfter ?? null,
            item.rank ?? null,
            JSON.stringify(item.evidence ?? {}),
          ),
        )),
      )
    }
  }
}

async function writeScreenerFunnel(
  env: Bindings,
  input: {
    runId: string
    date: string
    status: 'success' | 'skipped' | 'error'
    universeCount: number
    candidateCount: number
    finalCount: number
    emergingCount: number
    metadata: Record<string, unknown>
    debugLog: string[]
    items: ScreenerFunnelItemInput[]
    selectionEvidence: {
      references: SelectionReferenceRowV1[]
      matrix: StrategyLabelMatrixRowV4[]
      strategyCount: number
      strategyRegistryChecksum: string
      labelerVersion: string
    }
    atomicShadowSource?: AtomicStrategySource | null
  },
): Promise<void> {
  const opsDb = databaseForDataDomain(env, 'ops')
  const learningDb = databaseForDataDomain(env, 'learning')
  if (!env.ARTIFACTS && !env.EVIDENCE_ARTIFACT_WRITER) {
    throw new Error('screener_r2_artifact_transport_missing')
  }
  const routeRecoveryPacket = await buildStrategyRouteRecoveryPacket(input.selectionEvidence.references)
  const routeRecoveryArtifact = await writeEvidenceArtifact(env, {
    domain: "strategy_route_recovery",
    businessDate: input.date,
    producerRunId: input.runId,
    retentionClass: "canonical_model_evidence",
    schemaVersion: routeRecoveryPacket.schema_version,
    payload: routeRecoveryPacket,
    rowCount: routeRecoveryPacket.route_score_count,
    metadata: {
      route_version: routeRecoveryPacket.route_version,
      affinity_version: routeRecoveryPacket.affinity_version,
      strategy_registry_checksum: routeRecoveryPacket.strategy_registry_checksum,
      reference_contract_version: routeRecoveryPacket.reference_contract_version,
      input_packet_checksum: routeRecoveryPacket.input_packet_checksum,
      route_score_parity_checksum: routeRecoveryPacket.route_score_parity_checksum,
    },
  })
  const strategyCandidatePool = (
    input.metadata.strategyCandidatePool && typeof input.metadata.strategyCandidatePool === "object"
      ? input.metadata.strategyCandidatePool
      : {}
  ) as Record<string, unknown>
  const metadataWithRouteRecovery = {
    ...input.metadata,
    strategyCandidatePool: {
      ...strategyCandidatePool,
      route_recovery_packet: {
        schema_version: routeRecoveryPacket.schema_version,
        route_version: routeRecoveryPacket.route_version,
        affinity_version: routeRecoveryPacket.affinity_version,
        strategy_registry_checksum: routeRecoveryPacket.strategy_registry_checksum,
        reference_contract_version: routeRecoveryPacket.reference_contract_version,
        candidate_count: routeRecoveryPacket.candidate_count,
        route_score_count: routeRecoveryPacket.route_score_count,
        input_packet_checksum: routeRecoveryPacket.input_packet_checksum,
        route_score_parity_checksum: routeRecoveryPacket.route_score_parity_checksum,
        artifact_id: routeRecoveryArtifact.artifact_id,
        r2_key: routeRecoveryArtifact.r2_key,
        artifact_checksum: routeRecoveryArtifact.checksum,
      },
    },
  }
  const artifactPayload = {
    metadata: metadataWithRouteRecovery,
    debug_log: input.debugLog,
    items: input.items,
    ...(input.atomicShadowSource ? { atomic_strategy_source: input.atomicShadowSource } : {}),
  }
  const inputFingerprint = await sha256Text(JSON.stringify({
    date: input.date,
    status: input.status,
    universe_count: input.universeCount,
    candidate_count: input.candidateCount,
    final_count: input.finalCount,
    emerging_count: input.emergingCount,
    payload: artifactPayload,
  }))
  const logicalRunKey = `screener:${input.date}:TW:production:market_screener`
  const artifact = await writeEvidenceArtifact(env, {
    domain: 'screener_funnel',
    businessDate: input.date,
    producerRunId: input.runId,
    retentionClass: input.status === 'success' ? 'canonical_model_evidence' : 'failed_debug',
    schemaVersion: 'screener-funnel-evidence-v3',
    payload: artifactPayload,
    rowCount: input.items.length,
    metadata: {
      status: input.status,
      universe_count: input.universeCount,
      candidate_count: input.candidateCount,
      final_count: input.finalCount,
    },
  })
  const registry = await registerPipelineRun(opsDb, {
    runId: input.runId,
    logicalRunKey,
    domain: 'screener',
    businessDate: input.date,
    stage: 'market_screener',
    status: input.status === 'success' ? 'writing' : 'failed',
    inputFingerprint,
    codeVersion: SCREENER_PIPELINE_CODE_VERSION,
    configVersion: String((input.metadata as any)?.config_version ?? 'runtime-config'),
  })
  if (registry.status === 'reused') {
    console.log(`[ScreenerFunnel] reused canonical run=${registry.reused_from_run_id} requested_run=${input.runId}`)
    return
  }
  const metadata = JSON.stringify(metadataWithRouteRecovery)
  const debugLog = JSON.stringify(input.debugLog.slice(-80))
  const initialStatus = input.status === 'success' ? 'error' : input.status
  const initialDebugLog = input.status === 'success'
    ? JSON.stringify([...input.debugLog.slice(-79), 'funnel persistence pending item write completion'])
    : debugLog

  try {
    await opsDb.prepare(`
      INSERT INTO screener_funnel_runs
        (run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata, debug_log)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(run_id) DO UPDATE SET
        status=excluded.status,
        universe_count=excluded.universe_count,
        candidate_count=excluded.candidate_count,
        final_count=excluded.final_count,
        emerging_count=excluded.emerging_count,
        metadata=excluded.metadata,
        debug_log=excluded.debug_log
    `).bind(
      input.runId,
      input.date,
      initialStatus,
      input.universeCount,
      input.candidateCount,
      input.finalCount,
      input.emergingCount,
      metadata,
      initialDebugLog,
    ).run()

    if (input.items.length) {
      const persistedItems = selectScreenerFunnelItemsForPersistence(input.items)
      await persistScreenerFunnelItems(opsDb, input, persistedItems)
    }

    await persistSelectionEvidenceV4(learningDb, {
      signalDate: input.date,
      producerRunId: input.runId,
      references: input.selectionEvidence.references,
      matrix: input.selectionEvidence.matrix,
      strategyCount: input.selectionEvidence.strategyCount,
      strategyRegistryChecksum: input.selectionEvidence.strategyRegistryChecksum,
      labelerVersion: input.selectionEvidence.labelerVersion,
      evidenceArtifactId: artifact.artifact_id,
    }, databaseForDataDomain(env, 'core'))

    await opsDb.prepare(`
      INSERT INTO screener_funnel_runs
        (run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata, debug_log)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(run_id) DO UPDATE SET
        status=excluded.status,
        universe_count=excluded.universe_count,
        candidate_count=excluded.candidate_count,
        final_count=excluded.final_count,
        emerging_count=excluded.emerging_count,
        metadata=excluded.metadata,
        debug_log=excluded.debug_log
    `).bind(
      input.runId,
      input.date,
      input.status,
      input.universeCount,
      input.candidateCount,
      input.finalCount,
      input.emergingCount,
      metadata,
      debugLog,
    ).run()
    if (input.status === 'success') {
      await opsDb.prepare(`
        UPDATE pipeline_runs
           SET status='ready', artifact_id=?, updated_at=CURRENT_TIMESTAMP
         WHERE run_id=? AND status='writing'
      `).bind(artifact.artifact_id, input.runId).run()
      await promoteCanonicalRun(opsDb, logicalRunKey, input.runId, artifact.artifact_id)
    }
  } catch (error) {
    await opsDb.prepare(`
      INSERT INTO screener_funnel_runs
        (run_id, date, status, universe_count, candidate_count, final_count, emerging_count, metadata, debug_log)
      VALUES (?, ?, 'error', ?, ?, ?, ?, ?, ?)
      ON CONFLICT(run_id) DO UPDATE SET
        status='error',
        universe_count=excluded.universe_count,
        candidate_count=excluded.candidate_count,
        final_count=excluded.final_count,
        emerging_count=excluded.emerging_count,
        metadata=excluded.metadata,
        debug_log=excluded.debug_log
    `).bind(
      input.runId,
      input.date,
      input.universeCount,
      input.candidateCount,
      input.finalCount,
      input.emergingCount,
      metadata,
      JSON.stringify([
        ...input.debugLog.slice(-79),
        `funnel persistence failed: ${error instanceof Error ? error.message : String(error)}`,
      ]),
    ).run().catch(() => {})
    await opsDb.prepare(`
      UPDATE pipeline_runs
         SET status='failed', error_code=?, updated_at=CURRENT_TIMESTAMP
       WHERE run_id=?
    `).bind(error instanceof Error ? error.message.slice(0, 500) : String(error).slice(0, 500), input.runId).run().catch(() => {})
    throw error
  }
}

// Bounded tx chunking for daily_recommendations seed prune: max 200 symbols per tx, <= 5s lock_timeout.
export const SCREENER_PRUNE_TX_MAX_ROWS = 200

export async function pruneScreenerSeedRows(
  db: D1Database,
  date: string,
  symbols: string[],
): Promise<number> {
  const keep = new Set(symbols.map(symbol => String(symbol || '').trim()).filter(Boolean))
  const lock = advisoryLock('core', `core:daily_recommendations:date:${date}`)
  if (!keep.size) {
    return withDomainTransaction(db, 'core', [lock], async () => {
      const result = await db.prepare('DELETE FROM daily_recommendations WHERE date = ?').bind(date).run()
      assertScreenerSeedWriteResults([result], 1)
      return Number(result.meta?.changes ?? result.meta?.rows_written ?? 0)
    })
  }

  return withDomainTransaction(db, 'core', [lock], async () => {
    const response = await db.prepare(
      'SELECT symbol FROM daily_recommendations WHERE date = ?',
    ).bind(date).all<{ symbol: string }>()
    if (!response.success || !Array.isArray(response.results)) throw new Error('screener_seed_prune_read_failed')
    const stale = response.results
      .map(row => String(row.symbol || '').trim())
      .filter(symbol => symbol && !keep.has(symbol))
    let deleted = 0
    for (const chunk of chunkArray(stale, D1_IN_CHUNK_SIZE)) {
      const batch = chunk.map(symbol => db.prepare(
        'DELETE FROM daily_recommendations WHERE date = ? AND symbol = ?',
      ).bind(date, symbol))
      const batchResults = await db.batch(batch)
      assertScreenerSeedWriteResults(batchResults, batch.length)
      deleted += batchResults.reduce(
        (sum, result) => sum + Number(result.meta?.changes ?? result.meta?.rows_written ?? 0),
        0,
      )
    }
    return deleted
  })
}

/** Clamp value to [min, max] */
function clamp(v: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, v))
}

/** 將原始值線性 normalize 到 [0, maxScore] */
function normalize(value: number, lower: number, upper: number, maxScore: number): number {
  if (upper === lower) return maxScore / 2
  return clamp(((value - lower) / (upper - lower)) * maxScore, 0, maxScore)
}

function interpolateClamped(value: number, lower: number, upper: number, lowerScore: number, upperScore: number): number {
  if (!Number.isFinite(value)) return 0
  if (upper === lower) return (lowerScore + upperScore) / 2
  const t = clamp((value - lower) / (upper - lower), 0, 1)
  return lowerScore + (upperScore - lowerScore) * t
}

function scoreInstitutionalChipIntensity(intensity: number): number {
  if (!Number.isFinite(intensity)) return 0
  const centered = 15 + Math.tanh(intensity / 0.65) * 15
  const participationBonus = intensity > 0 ? clamp(Math.sqrt(Math.max(0, intensity)) * 2, 0, 2) : 0
  return round1(clamp(centered + participationBonus, 0, 32))
}

function scoreRsiTrendQuality(rsi: number): number {
  if (!Number.isFinite(rsi)) return 0
  let score = 0
  if (rsi < 30) score = interpolateClamped(rsi, 15, 30, 0, 2)
  else if (rsi < 45) score = interpolateClamped(rsi, 30, 45, 2, 5)
  else if (rsi < 55) score = interpolateClamped(rsi, 45, 55, 5, 7)
  else if (rsi <= 65) score = interpolateClamped(rsi, 55, 65, 7, 10)
  else if (rsi <= 72) score = interpolateClamped(rsi, 65, 72, 10, 6)
  else if (rsi <= 80) score = interpolateClamped(rsi, 72, 80, 6, 2)
  else score = interpolateClamped(rsi, 80, 95, 2, 0)
  return round1(clamp(score, 0, 10))
}


// ??? Sector mapping ??????????????????????????????????????????????????????????

interface SectorMap {
  [stockId: string]: { name: string; sector: string; market?: string }
}

/**
 * 從 D1 stocks 表取已有的 sector mapping，
 * 再用 FinMind TaiwanStockInfo 補全未知股票的 sector。
 * 結果快取到 KV（每週刷新一次）。
 */
async function getSectorMapping(env: Bindings): Promise<SectorMap> {
  // 先查 KV 快取
  const cacheKey = 'screener:sector-map:v5-finlab'
  const cached = await env.KV.get(cacheKey, 'json') as SectorMap | null
  if (cached) return cached

  // D1 stocks 表（sector 已由 TWSE opendata 在 screener 初始化時填入）
  const { results: dbStocks } = await databaseForDataDomain(env, 'core').prepare(
    "SELECT symbol, name, sector, market FROM stocks WHERE sector IS NOT NULL AND sector != ''"
  ).all<{ symbol: string; name: string; sector: string; market?: string }>()
  const map: SectorMap = {}
  for (const s of dbStocks ?? []) {
    map[s.symbol] = { name: s.name, sector: s.sector, market: s.market }
  }

  // 快取 7 天
  await env.KV.put(cacheKey, JSON.stringify(map), { expirationTtl: 7 * 86400 })
  return map
}

// ??? Stage 1: Sector Heat Detection ?????????????????????????????????????????

export interface ChipDayNet {
  foreign: number | null
  trust: number | null
  dealer?: number | null
  institutionalSource?: string | null
  brokerFlow?: number
  marginBalance?: number | null
  shortBalance?: number | null
  marginPrevBalance?: number | null
  marginLimit?: number | null
  marginUsageRatio?: number | null
  shortBuy?: number | null
  shortSell?: number | null
  shortStockRepayment?: number | null
  shortPrevBalance?: number | null
  shortLimit?: number | null
  shortUsageRatio?: number | null
  securityLendingBorrow?: number | null
  securityLendingReturn?: number | null
  securityLendingDelta?: number | null
  securityLendingBalance?: number | null
  securityLendingSell?: number | null
  securityLendingSellReturn?: number | null
  securityLendingSellBalance?: number | null
  securityLendingSellLimit?: number | null
  source?: string
  marketSegment?: string
  brokerCount?: number | null
  estimatedAmount?: number | null
  concentration?: number | null
}

function hasInstitutionalChip(row: ChipDayNet | undefined): boolean {
  if (!row) return false
  return (
    finiteOrNull(row.foreign) != null
    || finiteOrNull(row.trust) != null
    || finiteOrNull(row.dealer) != null
  )
}

interface StockDailyData {
  prices: Map<string, CanonicalScreenerPrice[]>   // stockId -> sorted prices
  chips: Map<string, Map<string, ChipDayNet>>  // stockId -> date -> net
}

interface StrategyRawFundamentalSignals {
  revenueGrowthYoY?: number | null
  monthlyRevenueYoY?: number | null
  monthlyRevenueMoM?: number | null
  monthlyRevenueEvidence?: MonthlyRevenueEvidence | null
  grossMargin?: number | null
  operatingMargin?: number | null
  roe?: number | null
  eps?: number | null
  pe?: number | null
  pb?: number | null
  dividendYield?: number | null
  operatingCashFlow?: number | null
  roa?: number | null
  ebitda?: number | null
  freeCashFlow?: number | null
  financialCost?: number | null
  operatingExpenses?: number | null
  cashFlowPerShare?: number | null
  pretaxIncomePerShare?: number | null
  propertyPlantEquipment?: number | null
  workingCapital?: number | null
  currentLiabilities?: number | null
  operatingCashFlowStatement?: number | null
  nonCurrentAssets?: number | null
  cashAndCashEquivalentsIncreaseDecrease?: number | null
  otherPayables?: number | null
  capitalAmount?: number | null
  source?: string | null
}

interface StrategyRawFactorSignalPatch {
  factorSignals?: Record<string, number | null>
  source?: string | null
}

interface StrategyRawSignals extends StrategyRawFundamentalSignals {
  close?: number | null
  ma20?: number | null
  ma60?: number | null
  ma10Bias?: number | null
  closeAboveMa20Pct?: number | null
  closeAboveMa60Pct?: number | null
  KLOW2?: number | null
  KSFT?: number | null
  KSFT2?: number | null
  CNTD_20?: number | null
  CNTN_20?: number | null
  VSTD_10?: number | null
  techEmv14?: number | null
  techRoc10?: number | null
  techGapDown?: number | null
  volaCv90d?: number | null
  bestOrderBlockStrength?: number | null
  bbBandwidthPct?: number | null
  vwapBias?: number | null
  vwap5d?: number | null
  vwapBias5d?: number | null
  return5d?: number | null
  volumeExpansion20?: number | null
  return20d?: number | null
  return60d?: number | null
  volShareTurnover21d?: number | null
  foreignNet5d?: number | null
  trustNet5d?: number | null
  dealerNet5d?: number | null
  foreignTrustNet5d?: number | null
  brokerNetShares5d?: number | null
  brokerNetAmount5d?: number | null
  marginBalance?: number | null
  shortBalance?: number | null
  brokerCount?: number | null
  brokerConcentration?: number | null
  technicalIndicators?: Record<string, number | null>
  factorSignals?: Record<string, number | null>
}

const RAW_FUNDAMENTAL_FIELDS = [
  ['revenueGrowthYoY', 'revenue_growth_yoy'],
  ['grossMargin', 'gross_margin'],
  ['operatingMargin', 'operating_margin'],
  ['roe', 'roe'],
  ['eps', 'eps'],
  ['pe', 'pe'],
  ['pb', 'pb'],
  ['dividendYield', 'dividend_yield'],
  ['operatingCashFlow', 'operating_cash_flow'],
  ['roa', 'roa'],
  ['ebitda', 'ebitda'],
  ['freeCashFlow', 'free_cash_flow'],
  ['financialCost', 'financial_cost'],
  ['operatingExpenses', 'operating_expenses'],
  ['cashFlowPerShare', 'cash_flow_per_share'],
  ['pretaxIncomePerShare', 'pretax_income_per_share'],
  ['propertyPlantEquipment', 'property_plant_equipment'],
  ['workingCapital', 'working_capital'],
  ['currentLiabilities', 'current_liabilities'],
  ['operatingCashFlowStatement', 'operating_cash_flow_statement'],
  ['nonCurrentAssets', 'non_current_assets'],
  ['cashAndCashEquivalentsIncreaseDecrease', 'cash_and_cash_equivalents_increase_decrease'],
  ['otherPayables', 'other_payables'],
  ['capitalAmount', 'capital_amount'],
] as const

type RawFundamentalSignalField = typeof RAW_FUNDAMENTAL_FIELDS[number][0]
type RawFundamentalColumn = typeof RAW_FUNDAMENTAL_FIELDS[number][1]

interface StrategyRawFundamentalLoadTelemetry {
  requestedSymbols: number
  symbolsWithAnyFundamental: number
  canonicalRowsScanned: number
  canonicalSymbols: number
  canonicalErrors: string[]
  revenueRows: number
  revenueSymbols: number
  revenueErrors: string[]
  monthlyRevenueEvidenceMode: StrategyEvidenceMode
  monthlyRevenueEvidenceStatus: MonthlyRevenueEvidence['status']
  monthlyRevenueEvidenceReason: string | null
  monthlyRevenueQueryExecuted: boolean
  fieldCoverage: Record<RawFundamentalSignalField, number>
  sourceCoverage: Record<string, number>
}

interface StrategyRawFundamentalLoadResult {
  fundamentals: Map<string, StrategyRawFundamentalSignals>
  telemetry: StrategyRawFundamentalLoadTelemetry
}

interface FinLabStyleFactorNormalizationTelemetry {
  method: 'finlab_style_cs_sector_rank_zscore_winsor_sector_neutral_v2'
  universeCount: number
  sectorCount: number
  fieldCoverage: Record<string, number>
  sectorFieldCoverage: Record<string, number>
  compositeCoverage: Record<string, number>
  allocationCoverage: Record<string, number>
  specialFeatureMaterialization: {
    featureAliases: Formal137FeatureAliasMaterializationTelemetry
    usSentimentScore: Formal137UsSentimentMaterializationTelemetry
  }
}

export function buildStockData(
  allPrices: CanonicalScreenerPrice[],
  allChips: CanonicalScreenerChip[],
): StockDailyData {
  // Group prices by stock_id, sorted by date
  const prices = new Map<string, CanonicalScreenerPrice[]>()
  for (const p of allPrices) {
    if (!prices.has(p.stock_id)) prices.set(p.stock_id, [])
    prices.get(p.stock_id)!.push(p)
  }
  for (const arr of prices.values()) {
    arr.sort((a, b) => a.date.localeCompare(b.date))
  }

  // Group chips by stock_id/date. V4.1 keeps listed/OTC institution nets and
  // emerging broker-flow evidence in the same scoring lane, while preserving source metadata.
  const chips = new Map<string, Map<string, ChipDayNet>>()
  for (const c of allChips) {
    if (!chips.has(c.stock_id)) chips.set(c.stock_id, new Map())
    const dateMap = chips.get(c.stock_id)!
    if (!dateMap.has(c.date)) dateMap.set(c.date, { foreign: null, trust: null })
    const entry = dateMap.get(c.date)!
    const net = c.buy - c.sell
    const chipName = String(c.name ?? '').toLowerCase()
    if (chipName.includes('foreign')) {
      entry.foreign = (entry.foreign ?? 0) + net
      entry.institutionalSource = c.source ?? entry.institutionalSource ?? null
    }
    if (chipName.includes('trust')) {
      entry.trust = (entry.trust ?? 0) + net
      entry.institutionalSource = c.source ?? entry.institutionalSource ?? null
    }
    if (chipName.includes('dealer')) {
      entry.dealer = (entry.dealer ?? 0) + net
      entry.institutionalSource = c.source ?? entry.institutionalSource ?? null
    }
    if (chipName.includes('broker_flow')) {
      entry.brokerFlow = (entry.brokerFlow ?? 0) + net
    }
    if (chipName.includes('margin_balance')) {
      entry.marginBalance = c.margin_balance ?? entry.marginBalance ?? null
      entry.shortBalance = c.short_balance ?? entry.shortBalance ?? null
      entry.marginPrevBalance = c.margin_prev_balance ?? entry.marginPrevBalance ?? null
      entry.marginLimit = c.margin_limit ?? entry.marginLimit ?? null
      entry.marginUsageRatio = c.margin_usage_ratio ?? entry.marginUsageRatio ?? null
      entry.shortBuy = c.short_buy ?? entry.shortBuy ?? null
      entry.shortSell = c.short_sell ?? entry.shortSell ?? null
      entry.shortStockRepayment = c.short_stock_repayment ?? entry.shortStockRepayment ?? null
      entry.shortPrevBalance = c.short_prev_balance ?? entry.shortPrevBalance ?? null
      entry.shortLimit = c.short_limit ?? entry.shortLimit ?? null
      entry.shortUsageRatio = c.short_usage_ratio ?? entry.shortUsageRatio ?? null
      entry.securityLendingBorrow = c.security_lending_borrow ?? entry.securityLendingBorrow ?? null
      entry.securityLendingReturn = c.security_lending_return ?? entry.securityLendingReturn ?? null
      entry.securityLendingDelta = c.security_lending_delta ?? entry.securityLendingDelta ?? null
      entry.securityLendingBalance = c.security_lending_balance ?? entry.securityLendingBalance ?? null
      entry.securityLendingSell = c.security_lending_sell ?? entry.securityLendingSell ?? null
      entry.securityLendingSellReturn = c.security_lending_sell_return ?? entry.securityLendingSellReturn ?? null
      entry.securityLendingSellBalance = c.security_lending_sell_balance ?? entry.securityLendingSellBalance ?? null
      entry.securityLendingSellLimit = c.security_lending_sell_limit ?? entry.securityLendingSellLimit ?? null
    }
    entry.source = c.source ?? entry.source
    entry.marketSegment = c.market_segment ?? entry.marketSegment
    entry.brokerCount = c.broker_count ?? entry.brokerCount ?? null
    entry.estimatedAmount = c.estimated_amount ?? entry.estimatedAmount ?? null
    entry.concentration = c.concentration ?? entry.concentration ?? null
  }

  return { prices, chips }
}

/**
 * 計算大盤 5 日報酬率（用加權指數或全市場平均）
 * 這裡用全市場等權平均近似
 */
function finiteOrNull(value: unknown): number | null {
  if (value == null || value === '') return null
  const n = Number(value)
  return Number.isFinite(n) ? n : null
}

function avg(values: number[]): number | null {
  const clean = values.filter(Number.isFinite)
  return clean.length ? clean.reduce((sum, value) => sum + value, 0) / clean.length : null
}

function stddev(values: number[]): number | null {
  const clean = values.filter(Number.isFinite)
  if (clean.length < 2) return null
  const mean = clean.reduce((sum, value) => sum + value, 0) / clean.length
  const variance = clean.reduce((sum, value) => sum + (value - mean) ** 2, 0) / clean.length
  return Math.sqrt(Math.max(0, variance))
}

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function pctChange(current: number | null | undefined, previous: number | null | undefined): number | null {
  if (current == null || previous == null || previous <= 0) return null
  return (current - previous) / previous
}

function rsi14(closes: number[]): number | null {
  if (closes.length < 15) return null
  let gains = 0
  let losses = 0
  for (let i = closes.length - 14; i < closes.length; i++) {
    const diff = closes[i] - closes[i - 1]
    if (diff >= 0) gains += diff
    else losses += Math.abs(diff)
  }
  if (gains === 0 && losses === 0) return 50
  if (losses === 0) return 100
  const rs = gains / losses
  return 100 - 100 / (1 + rs)
}

function mergeFundamentalSignals(
  map: Map<string, StrategyRawFundamentalSignals>,
  symbol: string,
  patch: StrategyRawFundamentalSignals,
): void {
  const key = String(symbol || '').trim()
  if (!key) return
  const existing = map.get(key) ?? {}
  const next: StrategyRawFundamentalSignals = { ...existing }
  for (const [field, value] of Object.entries(patch) as Array<[keyof StrategyRawFundamentalSignals, unknown]>) {
    if (field === 'source') continue
    if (next[field] == null && value != null && value !== '') {
      ;(next as Record<string, unknown>)[field] = value
    }
  }
  next.source = [...new Set(
    [existing.source, patch.source]
      .flatMap((source) => String(source ?? '').split('+'))
      .map((source) => source.trim())
      .filter(Boolean),
  )].join('+') || null
  map.set(key, next)
}

function emptyRawFundamentalCoverage(): Record<RawFundamentalSignalField, number> {
  return RAW_FUNDAMENTAL_FIELDS.reduce((acc, [field]) => {
    acc[field] = 0
    return acc
  }, {} as Record<RawFundamentalSignalField, number>)
}

function createRawFundamentalTelemetry(
  requestedSymbols: number,
  monthlyRevenue: ReturnType<typeof resolveLegacyMonthlyRevenueEvidence>,
): StrategyRawFundamentalLoadTelemetry {
  return {
    requestedSymbols,
    symbolsWithAnyFundamental: 0,
    canonicalRowsScanned: 0,
    canonicalSymbols: 0,
    canonicalErrors: [],
    revenueRows: 0,
    revenueSymbols: 0,
    revenueErrors: [],
    monthlyRevenueEvidenceMode: monthlyRevenue.evidenceMode,
    monthlyRevenueEvidenceStatus: monthlyRevenue.evidence.status,
    monthlyRevenueEvidenceReason: monthlyRevenue.evidence.reason,
    monthlyRevenueQueryExecuted: monthlyRevenue.queryAllowed && requestedSymbols > 0,
    fieldCoverage: emptyRawFundamentalCoverage(),
    sourceCoverage: {},
  }
}

function finalizeRawFundamentalTelemetry(
  fundamentals: Map<string, StrategyRawFundamentalSignals>,
  telemetry: StrategyRawFundamentalLoadTelemetry,
): StrategyRawFundamentalLoadTelemetry {
  const fieldCoverage = emptyRawFundamentalCoverage()
  const sourceCoverage: Record<string, number> = {}
  const canonicalSymbols = new Set<string>()
  const revenueSymbols = new Set<string>()
  for (const [symbol, signals] of fundamentals.entries()) {
    for (const [field] of RAW_FUNDAMENTAL_FIELDS) {
      if (signals[field] != null) fieldCoverage[field] += 1
    }
    const sources = String(signals.source ?? '').split('+').map((value) => value.trim()).filter(Boolean)
    for (const source of sources) {
      sourceCoverage[source] = (sourceCoverage[source] ?? 0) + 1
      if (source === 'finlab.fundamental_features') canonicalSymbols.add(symbol)
      if (source === 'finlab.monthly_revenue') revenueSymbols.add(symbol)
    }
  }
  return {
    ...telemetry,
    symbolsWithAnyFundamental: fundamentals.size,
    canonicalSymbols: canonicalSymbols.size,
    revenueSymbols: revenueSymbols.size,
    fieldCoverage,
    sourceCoverage,
  }
}

export async function loadStrategyRawFundamentalSignals(
  env: Bindings,
  symbols: string[],
  endDate: string,
  monthlyRevenue: ReturnType<typeof resolveLegacyMonthlyRevenueEvidence>,
): Promise<StrategyRawFundamentalLoadResult> {
  const fundamentals = new Map<string, StrategyRawFundamentalSignals>()
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol || '').trim()).filter(Boolean))]
  const telemetry = createRawFundamentalTelemetry(uniqueSymbols.length, monthlyRevenue)
  if (!uniqueSymbols.length) return { fundamentals, telemetry }

  for (const chunk of chunkArray(uniqueSymbols, D1_IN_CHUNK_SIZE)) {
    const placeholders = chunk.map(() => '?').join(',')
    const canonicalColumns = RAW_FUNDAMENTAL_FIELDS.map(([, column]) => column).join(', ')
    const nonNullPredicate = RAW_FUNDAMENTAL_FIELDS.map(([, column]) => `${column} IS NOT NULL`).join(' OR ')
    try {
      const { results } = await databaseForDataDomain(env, 'market').prepare(`
        SELECT stock_id AS symbol,
               available_date,
               period,
               source,
               ${canonicalColumns}
          FROM canonical_fundamental_features
         WHERE stock_id IN (${placeholders})
           AND available_date <= ?
           AND as_of_date <= ?
           AND source IN ('finlab.fundamental_factor_diversity', 'finlab.daily_valuation')
           AND (
             source = 'finlab.fundamental_factor_diversity'
             OR (source = 'finlab.daily_valuation' AND available_date = ?)
           )
           AND (${nonNullPredicate})
         ORDER BY stock_id, available_date DESC, period DESC
      `).bind(...chunk, endDate, endDate, endDate).all<{
        symbol: string
        available_date: string | null
        period: string | null
        source: string | null
        revenue_growth_yoy: number | null
        gross_margin: number | null
        operating_margin: number | null
        roe: number | null
        eps: number | null
        pe: number | null
        pb: number | null
        dividend_yield: number | null
        operating_cash_flow: number | null
        roa: number | null
        ebitda: number | null
        free_cash_flow: number | null
        financial_cost: number | null
        operating_expenses: number | null
        cash_flow_per_share: number | null
        pretax_income_per_share: number | null
        property_plant_equipment: number | null
        working_capital: number | null
        current_liabilities: number | null
        operating_cash_flow_statement: number | null
        non_current_assets: number | null
        cash_and_cash_equivalents_increase_decrease: number | null
        other_payables: number | null
        capital_amount: number | null
      }>()
      telemetry.canonicalRowsScanned += (results ?? []).length
      for (const row of results ?? []) {
        const patch: StrategyRawFundamentalSignals = { source: row.source }
        const rowRecord = row as Record<RawFundamentalColumn, unknown>
        for (const [field, column] of RAW_FUNDAMENTAL_FIELDS) {
          const value = finiteOrNull(rowRecord[column])
          if (value != null) {
            ;(patch as Record<RawFundamentalSignalField, number | null>)[field] = value
          }
        }
        mergeFundamentalSignals(fundamentals, row.symbol, patch)
      }
    } catch (error) {
      telemetry.canonicalErrors.push(`canonical_fundamental_features:${errorText(error)}`)
    }

    if (monthlyRevenue.queryAllowed) {
    try {
      // revenue_month is FinLab's publication-deadline index (2026-10-12 = September),
      // so the PIT bound is the full signal date, not its YYYY-MM prefix.
      const { results } = await databaseForDataDomain(env, 'market').prepare(`
        SELECT r.stock_id AS symbol, r.yoy, r.mom
          FROM canonical_revenue_monthly r
         WHERE r.stock_id IN (${placeholders})
           AND r.revenue_month <= ?
           AND r.revenue_month = (
             SELECT MAX(r2.revenue_month)
               FROM canonical_revenue_monthly r2
              WHERE r2.stock_id = r.stock_id
                AND r2.revenue_month <= ?
           )
      `).bind(...chunk, endDate, endDate).all<{
        symbol: string
        yoy: number | null
        mom: number | null
      }>()
      telemetry.revenueRows += (results ?? []).length
      for (const row of results ?? []) {
        mergeFundamentalSignals(fundamentals, row.symbol, {
          monthlyRevenueYoY: finiteOrNull(row.yoy),
          monthlyRevenueMoM: finiteOrNull(row.mom),
          source: 'finlab.monthly_revenue',
        })
      }
    } catch (error) {
      telemetry.revenueErrors.push(`canonical_revenue_monthly:${errorText(error)}`)
    }
    }
  }

  return { fundamentals, telemetry: finalizeRawFundamentalTelemetry(fundamentals, telemetry) }
}

async function loadStrategyRawSectorRotationSignals(
  env: Bindings,
  symbols: string[],
  endDate: string,
): Promise<Map<string, StrategyRawFactorSignalPatch>> {
  const out = new Map<string, StrategyRawFactorSignalPatch>()
  const uniqueSymbols = [...new Set(symbols.map((symbol) => String(symbol || '').trim()).filter(Boolean))]
  if (!uniqueSymbols.length) return out

  const mergePatch = (symbol: string, source: string, factorSignals: Record<string, number | null>) => {
    const existing = out.get(symbol)
    out.set(symbol, {
      source: [existing?.source, source].filter(Boolean).join('+') || null,
      factorSignals: {
        ...(existing?.factorSignals ?? {}),
        ...factorSignals,
      },
    })
  }

  let advanceRatio: number | null = null
  try {
    const row = await databaseForDataDomain(env, 'market').prepare(
      'SELECT advance_ratio FROM market_breadth WHERE date <= ? ORDER BY date DESC LIMIT 1',
    ).bind(endDate).first<{ advance_ratio: number | null }>()
    advanceRatio = finiteOrNull(row?.advance_ratio)
  } catch {
    advanceRatio = null
  }

  let usSentimentScore: number | null = null
  try {
    const row = await databaseForDataDomain(env, 'market').prepare(
      'SELECT sentiment FROM us_market_signals WHERE date <= ? ORDER BY date DESC LIMIT 1',
    ).bind(endDate).first<{ sentiment: string | null }>()
    const sentiment = String(row?.sentiment ?? '').toLowerCase()
    usSentimentScore = sentiment === 'bullish' ? 1 : sentiment === 'bearish' ? 0 : sentiment === 'neutral' ? 0.5 : null
  } catch {
    usSentimentScore = null
  }

  if (advanceRatio != null || usSentimentScore != null) {
    for (const symbol of uniqueSymbols) {
      mergePatch(symbol, 'market_breadth+us_market_signals', {
        advance_ratio: advanceRatio,
        advanceRatio,
        us_sentiment_score: usSentimentScore,
        usSentimentScore,
      })
    }
  }

  for (const chunk of chunkArray(uniqueSymbols, D1_IN_CHUNK_SIZE)) {
    const placeholders = chunk.map(() => '?').join(',')
    try {
      const { results } = await databaseForDataDomain(env, 'market').prepare(`
        -- Daily sector evidence must belong to this decision session; missing is not zero.
        SELECT s.symbol,
               MAX(s.net_amount) AS sector_net_amount,
               MAX(CASE WHEN s.classification IS NULL THEN NULL WHEN s.classification = 'top' THEN 1 ELSE 0 END) AS sector_flow_core,
               MAX(s.volume_ratio) AS sector_volume_ratio,
               MAX(f.rs_ratio) AS sector_rs_ratio,
               MAX(f.rs_momentum) AS sector_rs_momentum,
               MAX(f.turnover_share_delta) AS sector_turnover_share_delta
          FROM sector_flow_stocks s
          LEFT JOIN sector_flow f
            ON f.date = s.date
           AND f.sector = s.theme
           AND f.classification IN ('theme', 'industry_theme', 'industry', 'subindustry')
         WHERE s.symbol IN (${placeholders})
           AND s.date = ?
         GROUP BY s.symbol
      `).bind(...chunk, endDate).all<{
        symbol: string
        sector_net_amount: number | null
        sector_flow_core: number | null
        sector_volume_ratio: number | null
        sector_rs_ratio: number | null
        sector_rs_momentum: number | null
        sector_turnover_share_delta: number | null
      }>()
      for (const row of results ?? []) {
        mergePatch(row.symbol, 'sector_flow_stocks+sector_flow', {
          sectorNetAmount: finiteOrNull(row.sector_net_amount),
          sectorFlowCore: finiteOrNull(row.sector_flow_core),
          sectorVolumeRatio: finiteOrNull(row.sector_volume_ratio),
          sectorRsRatio: finiteOrNull(row.sector_rs_ratio),
          sectorRsMomentum: finiteOrNull(row.sector_rs_momentum),
          sectorTurnoverShareDelta: finiteOrNull(row.sector_turnover_share_delta),
        })
      }
    } catch {
      // Older local D1 snapshots may not have sector_flow_stocks yet.
    }
  }
  return out
}

export { deriveStrategyRawSignals as deriveScreenerStrategyRawSignals }

function deriveStrategyRawSignals(
  prices: CanonicalScreenerPrice[],
  chipDates: Map<string, ChipDayNet> | undefined,
  fundamentals?: StrategyRawFundamentalSignals,
  extraFactors?: StrategyRawFactorSignalPatch,
  stockTechnicalPrices?: CanonicalScreenerPrice[],
  monthlyRevenueEvidence?: MonthlyRevenueEvidence,
  adjustedGapBars?: ReadonlyMap<string, AdjustedGapBar>,
): StrategyRawSignals {
  const latest = prices[prices.length - 1]
  const indicatorRows = prices
    .map((price) => ({
      date: price.date,
      open: finiteOrNull(price.open),
      high: finiteOrNull(price.max),
      low: finiteOrNull(price.min),
      close: finiteOrNull(price.close),
      volume: finiteOrNull(price.Trading_Volume) ?? 0,
    }))
    .filter((row): row is { date: string; open: number; high: number; low: number; close: number; volume: number } =>
      row.open != null && row.high != null && row.low != null && row.close != null && row.high >= row.low,
    )
  const closes = indicatorRows.map((row) => row.close)
  const highs = indicatorRows.map((row) => row.high)
  const lows = indicatorRows.map((row) => row.low)
  const volumes = indicatorRows.map((row) => row.volume)
  const close = latest ? finiteOrNull(latest.close) : null
  const ma20 = avg(closes.slice(-20))
  const ma60 = avg(closes.slice(-60))
  const ma10 = avg(closes.slice(-10))
  const avgVol5 = avg(volumes.slice(-5))
  const avgVol20 = avg(volumes.slice(-20))
  const vstd10 = stddev(volumes.slice(-10))
  const sharesOutstanding = fundamentals?.capitalAmount != null && fundamentals.capitalAmount > 0
    ? fundamentals.capitalAmount / 10
    : null
  const volShareTurnover21d = avgVol20 != null && sharesOutstanding != null && sharesOutstanding > 0
    ? avgVol20 / sharesOutstanding
    : null
  const latestIndex = closes.length - 1
  const ma10Bias = pctChange(close, ma10)
  const closeAboveMa20Pct = pctChange(close, ma20)
  const closeAboveMa60Pct = pctChange(close, ma60)
  const volumeExpansion20 = avgVol5 != null && avgVol20 != null && avgVol20 > 0 ? avgVol5 / avgVol20 : null
  const return5d = latestIndex >= 5 ? pctChange(closes[latestIndex], closes[latestIndex - 5]) : null
  const techRoc10 = latestIndex >= 10 ? pctChange(closes[latestIndex], closes[latestIndex - 10]) : null
  const return20d = latestIndex >= 20 ? pctChange(closes[latestIndex], closes[latestIndex - 20]) : null
  const return60d = latestIndex >= 60 ? pctChange(closes[latestIndex], closes[latestIndex - 60]) : null
  const latestOhlcv = indicatorRows[latestIndex]
  const previousOhlcv = latestIndex >= 1 ? indicatorRows[latestIndex - 1] : null
  const techGapDown = adjustedGapDown(adjustedGapBars, latestOhlcv?.date, previousOhlcv?.date)
  const latestTypicalPrice = latestOhlcv ? (latestOhlcv.high + latestOhlcv.low + latestOhlcv.close) / 3 : null
  const vwapBias = pctChange(close, latestTypicalPrice)
  const vwapRows5d = indicatorRows.slice(-5)
  const vwap5dDenominator = vwapRows5d.reduce((sum, row) => sum + Math.max(0, row.volume), 0)
  const vwap5d = vwapRows5d.length >= 5 && vwap5dDenominator > 0
    ? vwapRows5d.reduce((sum, row) => sum + (((row.high + row.low + row.close) / 3) * Math.max(0, row.volume)), 0) / vwap5dDenominator
    : null
  const vwapBias5d = pctChange(close, vwap5d)
  const latestRange = latestOhlcv ? Math.max(1e-8, latestOhlcv.high - latestOhlcv.low) : null
  const latestOpen = latestOhlcv?.open ?? null
  const kLow2 = latestOhlcv && latestRange != null
    ? clamp((Math.min(latestOhlcv.open, latestOhlcv.close) - latestOhlcv.low) / latestRange, 0, 1)
    : null
  const kSft = latestOhlcv && latestOpen != null && Math.abs(latestOpen) > 1e-8
    ? clamp((2 * latestOhlcv.close - latestOhlcv.high - latestOhlcv.low) / latestOpen, -0.2, 0.2)
    : null
  const kSft2 = latestOhlcv && latestRange != null
    ? clamp((2 * latestOhlcv.close - latestOhlcv.high - latestOhlcv.low) / latestRange, -1, 1)
    : null
  const last20Closes = closes.slice(-21)
  const cntp20 = last20Closes.length >= 21
    ? last20Closes.slice(1).filter((value, idx) => value > last20Closes[idx]).length / 20
    : null
  const cntn20 = last20Closes.length >= 21
    ? last20Closes.slice(1).filter((value, idx) => value < last20Closes[idx]).length / 20
    : null
  const cntd20 = cntp20 != null && cntn20 != null ? cntp20 - cntn20 : null
  const technicals = computeTechnicalIndicators(closes, highs, lows, volumes)
  const latestRsi14 = technicals.rsi14 ?? rsi14(closes)
  const bbBandwidthPct = technicals.bbUpper != null && technicals.bbLower != null && technicals.bbMid != null && technicals.bbMid > 0
    ? (technicals.bbUpper - technicals.bbLower) / technicals.bbMid
    : null
  const bbPctB = close != null && technicals.bbUpper != null && technicals.bbLower != null && technicals.bbUpper > technicals.bbLower
    ? (close - technicals.bbLower) / (technicals.bbUpper - technicals.bbLower)
    : null
  const diTrend = technicals.plusDi14 != null && technicals.minusDi14 != null
    ? technicals.plusDi14 - technicals.minusDi14
    : null
  const emvValues: number[] = []
  for (let i = Math.max(1, indicatorRows.length - 14); i < indicatorRows.length; i++) {
    const current = indicatorRows[i]
    const previous = indicatorRows[i - 1]
    const range = current.high - current.low
    if (range <= 0 || current.volume <= 0) continue
    const midpointMove = ((current.high + current.low) / 2) - ((previous.high + previous.low) / 2)
    const boxRatio = current.volume / range
    if (boxRatio > 0) emvValues.push(midpointMove / boxRatio)
  }
  const emv14 = avg(emvValues)
  const ohlcvRows = indicatorRows.map((row) => ({
    date: row.date,
    open: row.open,
    high: row.high,
    low: row.low,
    close: row.close,
    volume: row.volume,
  }))
  const stockTechnicalIndicatorRows = (stockTechnicalPrices?.length ? stockTechnicalPrices : prices)
    .map((price) => ({
      date: price.date,
      open: finiteOrNull(price.open),
      high: finiteOrNull(price.max),
      low: finiteOrNull(price.min),
      close: finiteOrNull(price.close),
      volume: finiteOrNull(price.Trading_Volume) ?? 0,
    }))
    .filter((row): row is { date: string; open: number; high: number; low: number; close: number; volume: number } =>
      row.open != null && row.high != null && row.low != null && row.close != null && row.high >= row.low,
    )
  // The 70-session `prices` window can never hold 90 closes; read them from the 280-session history.
  const volaCv90d = volaCv90dFromCloses(stockTechnicalIndicatorRows.map((row) => row.close))
  const stockTechnicalOhlcvRows = stockTechnicalIndicatorRows.map((row) => ({
    date: row.date,
    open: row.open,
    high: row.high,
    low: row.low,
    close: row.close,
    volume: row.volume,
  }))
  const stockTechnicalDailyFeatures = deriveStockTechnicalDailyFeatures(stockTechnicalOhlcvRows)
  const priceAction = ohlcvRows.length >= 5 ? buildPriceActionStructure(ohlcvRows, { latestPrice: close }) : null
  const bestFvg = priceAction?.bestFvg ?? null
  const bestOrderBlock = priceAction?.bestOrderBlock ?? null
  const bestOrderBlockStrength = priceAction ? bestOrderBlock?.strength ?? 0 : null
  const smc = priceAction?.smc ?? null
  const displacementPct = smc?.bullishDisplacement?.displacementPct ?? 0
  const bosBullish = smc?.bullishBos ? 1 : 0
  const liquiditySweepBullish = smc?.bullishLiquiditySweep ? 1 : 0
  const chochBullish = smc?.bullishChoch ? 1 : 0
  const sortedChipEntries = [...(chipDates?.entries() ?? [])]
    .sort((a, b) => a[0].localeCompare(b[0]))
  const chipRows = sortedChipEntries.slice(-5).map(([, value]) => value)
  // Wei 2026-12-17 AQ Q2(b): use the stock's OWN last 5 active (volume > 0) price sessions (parity with L3 owner).
  // Suspended sessions (missing price row or volume <= 0) are masked without collapsing the 5d net after resumption.
  const activeRecentDates = prices.filter((p) => p.Trading_Volume > 0).slice(-5).map((p) => p.date)
  const hasOverlapWithActive = activeRecentDates.some((d) => chipDates?.has(d))
  const institutionalEntries = hasOverlapWithActive
    ? activeRecentDates
        .map((d) => [d, chipDates?.get(d)] as const)
        .filter((entry): entry is [string, ChipDayNet] => hasInstitutionalChip(entry[1]))
    : sortedChipEntries.slice(-5).filter(([, row]) => hasInstitutionalChip(row))
  const institutionalWindowComplete = institutionalEntries.length > 0
    && (!hasOverlapWithActive || institutionalEntries.length >= activeRecentDates.length)
  const foreignNet5d = institutionalWindowComplete
    ? institutionalEntries.reduce((sum, [, row]) => sum + (finiteOrNull(row.foreign) ?? 0), 0)
    : null
  const trustNet5d = institutionalWindowComplete
    ? institutionalEntries.reduce((sum, [, row]) => sum + (finiteOrNull(row.trust) ?? 0), 0)
    : null
  const dealerNet5d = institutionalWindowComplete
    ? institutionalEntries.reduce((sum, [, row]) => sum + (finiteOrNull(row.dealer) ?? 0), 0)
    : null
  const foreignTrustNet5d = foreignNet5d != null && trustNet5d != null
    ? foreignNet5d + trustNet5d
    : null
  const brokerNetShares5d = chipRows.reduce((sum, row) => sum + (finiteOrNull(row.brokerFlow) ?? 0), 0)
  const brokerNetAmount5d = chipRows.reduce((sum, row) => sum + (finiteOrNull(row.estimatedAmount) ?? 0), 0)
  const latestBroker = [...chipRows].reverse().find((row) => row.brokerCount != null || row.concentration != null)
  const latestMargin = [...chipRows].reverse().find((row) => row.marginBalance != null || row.shortBalance != null)
  const monthlyRevenueUsable = monthlyRevenueEvidence?.status === 'LIVE_CURRENT_ONLY'
  const fundamentalSources = String(fundamentals?.source ?? '')
    .split('+')
    .map((value) => value.trim())
    .filter(Boolean)
    .filter((source) => monthlyRevenueUsable || source !== 'finlab.monthly_revenue')
  const extraFactorSignals = Object.fromEntries(
    Object.entries(extraFactors?.factorSignals ?? {}).filter(
      ([name]) => monthlyRevenueUsable || !isMonthlyRevenueDerivedSignal(name),
    ),
  )
  const base: StrategyRawSignals = {
    close,
    ma10Bias,
    ma20,
    ma60,
    closeAboveMa20Pct,
    closeAboveMa60Pct,
    KLOW2: kLow2,
    KSFT: kSft,
    KSFT2: kSft2,
    CNTD_20: cntd20,
    CNTN_20: cntn20,
    VSTD_10: vstd10,
    techEmv14: emv14,
    techRoc10,
    techGapDown,
    volaCv90d,
    bestOrderBlockStrength,
    bbBandwidthPct,
    vwapBias,
    vwap5d,
    vwapBias5d,
    volumeExpansion20,
    return5d,
    return20d,
    return60d,
    volShareTurnover21d,
    foreignNet5d,
    trustNet5d,
    dealerNet5d,
    foreignTrustNet5d,
    brokerNetShares5d,
    brokerNetAmount5d,
    marginBalance: finiteOrNull(latestMargin?.marginBalance),
    shortBalance: finiteOrNull(latestMargin?.shortBalance),
    brokerCount: finiteOrNull(latestBroker?.brokerCount),
    brokerConcentration: finiteOrNull(latestBroker?.concentration),
    ...(fundamentals ?? {}),
    monthlyRevenueYoY: monthlyRevenueUsable ? fundamentals?.monthlyRevenueYoY ?? null : null,
    monthlyRevenueMoM: monthlyRevenueUsable ? fundamentals?.monthlyRevenueMoM ?? null : null,
    monthlyRevenueEvidence: monthlyRevenueEvidence ?? null,
    source: [
      'finlab.price',
      chipRows.some((row) => String(row.source || '').includes('institutional_investors_trading_summary'))
        ? 'finlab.institutional_investors_trading_summary'
        : null,
      chipRows.some((row) => String(row.source || '') === 'finlab.broker_transactions')
        ? 'finlab.broker_transactions'
        : null,
      chipRows.some((row) => String(row.source || '') === 'finlab.rotc_broker_transactions')
        ? 'finlab.rotc_broker_transactions'
        : null,
      ...fundamentalSources,
      extraFactors?.source ?? null,
    ].filter(Boolean).join('+'),
  }

  return {
    ...base,
    technicalIndicators: {
      closeAboveMa20Pct,
      closeAboveMa60Pct,
      volumeExpansion20,
      VSTD_10: vstd10,
      tech_emv_14: emv14,
      tech_roc_10: techRoc10,
      tech_gap_down: techGapDown,
      vola_cv_90d: volaCv90d,
      ...stockTechnicalDailyFeatures,
      ma10Bias,
      return5d,
      return20d,
      return60d,
      rsi14: latestRsi14,
      macd: technicals.macd,
      macdSignal: technicals.macdSignal,
      macdHist: technicals.macdHist,
      bbUpper: technicals.bbUpper,
      bbMid: technicals.bbMid,
      bbLower: technicals.bbLower,
      bbBandwidthPct,
      vwapBias,
      vwap_5d: vwap5d,
      vwapBias5d,
      vwap_bias: vwapBias,
      vwap_bias_5d: vwapBias5d,
      bbPctB,
      atr14: technicals.atr14,
      plusDi14: technicals.plusDi14,
      minusDi14: technicals.minusDi14,
      adx14: technicals.adx14,
      diTrend,
      cci20: technicals.cci20,
      volumeWeightedRsi14: technicals.volumeWeightedRsi14,
      volumeMomentumDivergence132710: technicals.volumeMomentumDivergence132710,
      squeezeOn: technicals.squeezeOn,
      squeezeRelease: technicals.squeezeRelease,
      squeezeMomentum: technicals.squeezeMomentum,
      obvTemperature60: technicals.obvTemperature60,
      displacementPct,
      bosBullish,
      liquiditySweepBullish,
      chochBullish,
      smcBullishScore: smc?.bullishScore ?? null,
      smcBearishScore: smc?.bearishScore ?? null,
      smcNetScore: smc?.score ?? null,
      smcBiasBullish: smc?.bias === 'bullish' ? 1 : 0,
      smcBiasBearish: smc?.bias === 'bearish' ? 1 : 0,
      bearishBos: smc?.bearishBos ? 1 : 0,
      bearishChoch: smc?.bearishChoch ? 1 : 0,
      bearishLiquiditySweep: smc?.bearishLiquiditySweep ? 1 : 0,
      bestFvgStrength: bestFvg?.strength ?? null,
      bestFvgRetested: bestFvg?.status === 'retested' ? 1 : 0,
      priceActionStructureAvailable: priceAction ? 1 : 0,
      orderBlockDetected: priceAction ? (bestOrderBlock ? 1 : 0) : null,
      bestOrderBlockStrength,
      bestOrderBlockRetested: bestOrderBlock?.status === 'retested' ? 1 : 0,
      KLOW2: kLow2,
      KSFT: kSft,
      KSFT2: kSft2,
      CNTN_20: cntn20,
      CNTD_20: cntd20,
    },
    factorSignals: {
      closeAboveMa20Pct,
      volumeExpansion20,
      KLOW2: kLow2,
      KSFT: kSft,
      KSFT2: kSft2,
      CNTN_20: cntn20,
      CNTD_20: cntd20,
      tech_roc_10: techRoc10,
      tech_gap_down: techGapDown,
      vola_cv_90d: volaCv90d,
      vwap_bias: vwapBias,
      vwap_5d: vwap5d,
      vwap_bias_5d: vwapBias5d,
      vwapBias,
      vwap5d,
      vwapBias5d,
      ma10_bias: ma10Bias,
      ma10Bias,
      return_5d: return5d,
      return5d,
      return20d,
      vol_share_turnover_21d: volShareTurnover21d,
      volShareTurnover21d,
      rsi14: latestRsi14,
      foreignTrustNet5d: base.foreignTrustNet5d ?? null,
      brokerNetShares5d,
      brokerNetAmount5d,
      l1_brokerNetAmount5d: brokerNetAmount5d,
      margin_balance: base.marginBalance ?? null,
      marginBalance: base.marginBalance ?? null,
      short_balance: base.shortBalance ?? null,
      shortBalance: base.shortBalance ?? null,
      brokerCount: base.brokerCount ?? null,
      brokerConcentration: base.brokerConcentration ?? null,
      revenueGrowthYoY: base.revenueGrowthYoY ?? null,
      monthlyRevenueYoY: base.monthlyRevenueYoY ?? null,
      monthlyRevenueMoM: base.monthlyRevenueMoM ?? null,
      grossMargin: base.grossMargin ?? null,
      operatingMargin: base.operatingMargin ?? null,
      roe: base.roe ?? null,
      eps: base.eps ?? null,
      pe: base.pe ?? null,
      pb: base.pb ?? null,
      dividendYield: base.dividendYield ?? null,
      operatingCashFlow: base.operatingCashFlow ?? null,
      roa: base.roa ?? null,
      ebitda: base.ebitda ?? null,
      freeCashFlow: base.freeCashFlow ?? null,
      financialCost: base.financialCost ?? null,
      operatingExpenses: base.operatingExpenses ?? null,
      cashFlowPerShare: base.cashFlowPerShare ?? null,
      pretaxIncomePerShare: base.pretaxIncomePerShare ?? null,
      propertyPlantEquipment: base.propertyPlantEquipment ?? null,
      workingCapital: base.workingCapital ?? null,
      currentLiabilities: base.currentLiabilities ?? null,
      operatingCashFlowStatement: base.operatingCashFlowStatement ?? null,
      nonCurrentAssets: base.nonCurrentAssets ?? null,
      cashAndCashEquivalentsIncreaseDecrease: base.cashAndCashEquivalentsIncreaseDecrease ?? null,
      otherPayables: base.otherPayables ?? null,
      capitalAmount: base.capitalAmount ?? null,
      ...extraFactorSignals,
    },
  }
}

type FinLabNormalizationField = {
  rawField: keyof StrategyRawSignals
  normalizer?: keyof StrategyRawSignals
  signalKey: string
  direction: 'higher_is_better' | 'lower_is_better'
  sectorRank: boolean
}

const FINLAB_STYLE_NORMALIZATION_FIELDS: FinLabNormalizationField[] = [
  { rawField: 'roe', signalKey: 'Roe', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'eps', signalKey: 'Eps', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'grossMargin', signalKey: 'GrossMargin', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'operatingMargin', signalKey: 'OperatingMargin', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'revenueGrowthYoY', signalKey: 'RevenueGrowthYoY', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'monthlyRevenueYoY', signalKey: 'MonthlyRevenueYoY', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'monthlyRevenueMoM', signalKey: 'MonthlyRevenueMoM', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'return5d', signalKey: 'Return5d', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'return20d', signalKey: 'Return20d', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'ma10Bias', signalKey: 'Ma10Bias', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'closeAboveMa60Pct', signalKey: 'CloseAboveMa60Pct', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'volumeExpansion20', signalKey: 'VolumeExpansion20', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'KLOW2', signalKey: 'Klow2Low', direction: 'lower_is_better', sectorRank: false },
  { rawField: 'KSFT', signalKey: 'KsftLow', direction: 'lower_is_better', sectorRank: false },
  { rawField: 'VSTD_10', signalKey: 'Vstd10', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'techEmv14', signalKey: 'TechEmv14', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'techRoc10', signalKey: 'TechRoc10', direction: 'higher_is_better', sectorRank: false },
  // Both techGapDown keys read the raw signal, which uses FinLab adjusted bars (registry tech_gap_down) from the
  // HL1 release (planned 2026-11-03) on; earlier funnel rows hold the unadjusted definition. The key names and
  // directions are kept by Wei's decision (no versioned key). Semantic-v2 uses the correctly directed
  // V2TechGapDownNoGap key.
  { rawField: 'techGapDown', signalKey: 'TechGapDown', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'techGapDown', signalKey: 'V2TechGapDownNoGap', direction: 'lower_is_better', sectorRank: false },
  { rawField: 'volaCv90d', signalKey: 'VolaCv90dLow', direction: 'lower_is_better', sectorRank: false },
  { rawField: 'vwapBias', signalKey: 'VwapBias', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'vwapBias5d', signalKey: 'VwapBias5d', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'brokerNetAmount5d', signalKey: 'BrokerNetAmount5d', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'bestOrderBlockStrength', signalKey: 'BestOrderBlockStrength', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'bbBandwidthPct', signalKey: 'BbBandwidthPct', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'marginBalance', signalKey: 'MarginBalance', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'dividendYield', signalKey: 'DividendYield', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'pe', signalKey: 'PeCheap', direction: 'lower_is_better', sectorRank: true },
  { rawField: 'pb', signalKey: 'PbCheap', direction: 'lower_is_better', sectorRank: true },
  { rawField: 'operatingCashFlow', signalKey: 'OperatingCashFlow', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'roa', signalKey: 'Roa', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'ebitda', signalKey: 'Ebitda', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'freeCashFlow', signalKey: 'FreeCashFlow', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'financialCost', signalKey: 'FinancialCost', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'operatingExpenses', signalKey: 'OperatingExpenses', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'cashFlowPerShare', signalKey: 'CashFlowPerShare', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'pretaxIncomePerShare', signalKey: 'PretaxIncomePerShare', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'propertyPlantEquipment', signalKey: 'PropertyPlantEquipment', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'workingCapital', signalKey: 'WorkingCapital', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'currentLiabilities', signalKey: 'CurrentLiabilities', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'operatingCashFlowStatement', signalKey: 'OperatingCashFlowStatement', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'nonCurrentAssets', signalKey: 'NonCurrentAssets', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'cashAndCashEquivalentsIncreaseDecrease', signalKey: 'CashAndCashEquivalentsIncreaseDecrease', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'otherPayables', signalKey: 'OtherPayables', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'volShareTurnover21d', signalKey: 'VolShareTurnover21d', direction: 'higher_is_better', sectorRank: false },
  { rawField: 'ebitda', normalizer: 'capitalAmount', signalKey: 'V2EbitdaCapital', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'nonCurrentAssets', normalizer: 'capitalAmount', signalKey: 'V2NonCurrentAssetsCapital', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'cashAndCashEquivalentsIncreaseDecrease', normalizer: 'capitalAmount', signalKey: 'V2CashAndCashEquivalentsIncreaseDecreaseCapital', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'otherPayables', normalizer: 'capitalAmount', signalKey: 'V2OtherPayablesCapital', direction: 'lower_is_better', sectorRank: true },
  { rawField: 'currentLiabilities', normalizer: 'capitalAmount', signalKey: 'V2CurrentLiabilitiesCapital', direction: 'lower_is_better', sectorRank: true },
  { rawField: 'propertyPlantEquipment', normalizer: 'capitalAmount', signalKey: 'V2PropertyPlantEquipmentCapital', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'operatingExpenses', normalizer: 'capitalAmount', signalKey: 'V2OperatingExpensesCapital', direction: 'lower_is_better', sectorRank: true },
  { rawField: 'operatingCashFlowStatement', normalizer: 'capitalAmount', signalKey: 'V2OperatingCashFlowStatementCapital', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'workingCapital', normalizer: 'capitalAmount', signalKey: 'V2WorkingCapitalCapital', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'freeCashFlow', normalizer: 'capitalAmount', signalKey: 'V2FreeCashFlowCapital', direction: 'higher_is_better', sectorRank: true },
  { rawField: 'financialCost', normalizer: 'capitalAmount', signalKey: 'V2FinancialCostCapital', direction: 'lower_is_better', sectorRank: true },
]

function finLabNormalizationValue(
  raw: StrategyRawSignals | undefined,
  field: FinLabNormalizationField,
): number | null {
  const value = finiteOrNull(raw?.[field.rawField] ?? raw?.factorSignals?.[String(field.rawField)])
  if (value == null) return null
  if (!field.normalizer) return value
  const denominator = finiteOrNull(raw?.[field.normalizer] ?? raw?.factorSignals?.[String(field.normalizer)])
  if (denominator == null || Math.abs(denominator) < 1e-9) return null
  return value / Math.abs(denominator)
}

function percentileRank(value: number, sortedAsc: number[]): number | null {
  if (!Number.isFinite(value) || !sortedAsc.length) return null
  if (sortedAsc.length === 1) return 1
  let lower = 0
  while (lower < sortedAsc.length && sortedAsc[lower] < value) lower++
  let upper = lower
  while (upper < sortedAsc.length && sortedAsc[upper] <= value) upper++
  const midpointIndex = (lower + Math.max(lower, upper - 1)) / 2
  return clamp(midpointIndex / (sortedAsc.length - 1), 0, 1)
}

function rankKey(prefix: 'finlabCs' | 'finlabSector', signalKey: string): string {
  return `${prefix}${signalKey}Rank`
}

function zScoreKey(prefix: 'finlabCs' | 'finlabSector', signalKey: string): string {
  return `${prefix}${signalKey}ZScore`
}

function winsorizedKey(prefix: 'finlabCs', signalKey: string): string {
  return `${prefix}${signalKey}WinsorizedValue`
}

function sectorNeutralRankKey(signalKey: string): string {
  return `finlabSectorNeutral${signalKey}Rank`
}

function meanStd(sortedAsc: number[]): { mean: number; std: number } | null {
  if (sortedAsc.length < 2) return null
  const mean = sortedAsc.reduce((sum, value) => sum + value, 0) / sortedAsc.length
  const variance = sortedAsc.reduce((sum, value) => sum + (value - mean) ** 2, 0) / (sortedAsc.length - 1)
  const std = Math.sqrt(Math.max(0, variance))
  return std > 0 ? { mean, std } : null
}

function directedZScore(value: number, sortedAsc: number[], direction: FinLabNormalizationField['direction']): number | null {
  const stats = meanStd(sortedAsc)
  if (!stats) return null
  const raw = (value - stats.mean) / stats.std
  const directed = direction === 'lower_is_better' ? -raw : raw
  return Math.round(clamp(directed, -5, 5) * 10000) / 10000
}

function winsorizedValue(value: number, sortedAsc: number[]): number | null {
  if (!sortedAsc.length) return null
  const lower = sortedAsc[Math.floor((sortedAsc.length - 1) * 0.05)]
  const upper = sortedAsc[Math.ceil((sortedAsc.length - 1) * 0.95)]
  return Math.round(clamp(value, lower, upper) * 10000) / 10000
}

export function applyFinLabStyleFactorNormalization<T extends { raw_signals?: StrategyRawSignals; industry?: string | null }>(
  candidates: T[],
): FinLabStyleFactorNormalizationTelemetry {
  const telemetry: FinLabStyleFactorNormalizationTelemetry = {
    method: 'finlab_style_cs_sector_rank_zscore_winsor_sector_neutral_v2',
    universeCount: candidates.length,
    sectorCount: 0,
    fieldCoverage: {},
    sectorFieldCoverage: {},
    compositeCoverage: {},
    allocationCoverage: {},
    specialFeatureMaterialization: {
      featureAliases: {
        method: 'formal137_feature_alias_materialization_v1',
        universeCount: candidates.length,
        materializedCount: 0,
        aliasCoverage: {},
      },
      usSentimentScore: {
        method: 'formal137_us_sentiment_cross_sectional_exposure_rank_v1',
        universeCount: candidates.length,
        sentimentCoverage: 0,
        exposureEligibleCount: 0,
        materializedCount: 0,
        skippedNeutralCount: 0,
        skippedConstantExposureCount: 0,
        componentCoverage: {},
      },
    },
  }
  const sortedByField = new Map<string, number[]>()
  for (const field of FINLAB_STYLE_NORMALIZATION_FIELDS) {
    const values = candidates
      .map((candidate) => finLabNormalizationValue(candidate.raw_signals, field))
      .filter((value): value is number => value != null)
      .sort((a, b) => a - b)
    sortedByField.set(field.signalKey, values)
  }

  const bySector = new Map<string, T[]>()
  for (const candidate of candidates) {
    const sector = String(candidate.industry ?? '').trim() || 'unknown'
    const bucket = bySector.get(sector) ?? []
    bucket.push(candidate)
    bySector.set(sector, bucket)
  }
  telemetry.sectorCount = bySector.size

  const sortedBySectorField = new Map<string, Map<string, number[]>>()
  for (const [sector, sectorCandidates] of bySector.entries()) {
    const fieldMap = new Map<string, number[]>()
    for (const field of FINLAB_STYLE_NORMALIZATION_FIELDS) {
      if (!field.sectorRank) continue
      const values = sectorCandidates
        .map((candidate) => finLabNormalizationValue(candidate.raw_signals, field))
        .filter((value): value is number => value != null)
        .sort((a, b) => a - b)
      fieldMap.set(field.signalKey, values)
    }
    sortedBySectorField.set(sector, fieldMap)
  }

  for (const candidate of candidates) {
    const raw = candidate.raw_signals
    if (!raw) continue
    raw.factorSignals = { ...(raw.factorSignals ?? {}) }
    const sector = String(candidate.industry ?? '').trim() || 'unknown'
    for (const field of FINLAB_STYLE_NORMALIZATION_FIELDS) {
      const value = finLabNormalizationValue(raw, field)
      if (value == null) continue
      const csRankRaw = percentileRank(value, sortedByField.get(field.signalKey) ?? [])
      if (csRankRaw != null) {
        const rank = field.direction === 'lower_is_better' ? 1 - csRankRaw : csRankRaw
        const key = rankKey('finlabCs', field.signalKey)
        const rankValue = Math.round(rank * 10000) / 10000
        raw.factorSignals[key] = rankValue
        telemetry.fieldCoverage[key] = (telemetry.fieldCoverage[key] ?? 0) + 1
        if (field.rawField === 'marginBalance') {
          for (const alias of [
            'formal137MarginBalanceRank',
            'margin_balance_rank',
            'marginBalanceRank',
            'margin_balance_normalized',
          ]) {
            raw.factorSignals[alias] = rankValue
            telemetry.fieldCoverage[alias] = (telemetry.fieldCoverage[alias] ?? 0) + 1
          }
        }
      }
      const csZScore = directedZScore(value, sortedByField.get(field.signalKey) ?? [], field.direction)
      if (csZScore != null) {
        const key = zScoreKey('finlabCs', field.signalKey)
        raw.factorSignals[key] = csZScore
        telemetry.fieldCoverage[key] = (telemetry.fieldCoverage[key] ?? 0) + 1
      }
      const csWinsorized = winsorizedValue(value, sortedByField.get(field.signalKey) ?? [])
      if (csWinsorized != null) {
        const key = winsorizedKey('finlabCs', field.signalKey)
        raw.factorSignals[key] = csWinsorized
        telemetry.fieldCoverage[key] = (telemetry.fieldCoverage[key] ?? 0) + 1
      }
      if (field.sectorRank) {
        const sectorValues = sortedBySectorField.get(sector)?.get(field.signalKey) ?? []
        if (sectorValues.length >= 3) {
          const sectorRankRaw = percentileRank(value, sectorValues)
          if (sectorRankRaw != null) {
            const rank = field.direction === 'lower_is_better' ? 1 - sectorRankRaw : sectorRankRaw
            const key = rankKey('finlabSector', field.signalKey)
            const neutralKey = sectorNeutralRankKey(field.signalKey)
            raw.factorSignals[key] = Math.round(rank * 10000) / 10000
            raw.factorSignals[neutralKey] = raw.factorSignals[key]
            telemetry.sectorFieldCoverage[key] = (telemetry.sectorFieldCoverage[key] ?? 0) + 1
            telemetry.sectorFieldCoverage[neutralKey] = (telemetry.sectorFieldCoverage[neutralKey] ?? 0) + 1
          }
          const sectorZScore = directedZScore(value, sectorValues, field.direction)
          if (sectorZScore != null) {
            const key = zScoreKey('finlabSector', field.signalKey)
            raw.factorSignals[key] = sectorZScore
            telemetry.sectorFieldCoverage[key] = (telemetry.sectorFieldCoverage[key] ?? 0) + 1
          }
        }
      }
    }
    const atrPct = raw.close && raw.technicalIndicators?.atr14
      ? finiteOrNull(raw.technicalIndicators.atr14)! / Math.max(1, Math.abs(raw.close))
      : null
    const volatilityProxy = Math.max(
      0.005,
      Math.abs(atrPct ?? finiteOrNull(raw.return20d) ?? 0.02),
    )
    raw.factorSignals.finlabInverseVolatilityWeight = Math.round(clamp(1 / (1 + volatilityProxy * 25), 0, 1) * 10000) / 10000
    telemetry.allocationCoverage.finlabInverseVolatilityWeight = (telemetry.allocationCoverage.finlabInverseVolatilityWeight ?? 0) + 1
    const sectorSize = bySector.get(sector)?.length ?? 1
    raw.factorSignals.finlabIndustryCapWeight = Math.round((1 / Math.sqrt(Math.max(1, sectorSize))) * 10000) / 10000
    telemetry.allocationCoverage.finlabIndustryCapWeight = (telemetry.allocationCoverage.finlabIndustryCapWeight ?? 0) + 1
    const volumeExpansion = finiteOrNull(raw.volumeExpansion20)
    if (volumeExpansion != null) {
      raw.factorSignals.finlabTurnoverControlWeight = Math.round(clamp(1 / (1 + Math.max(0, volumeExpansion - 1)), 0.2, 1) * 10000) / 10000
      telemetry.allocationCoverage.finlabTurnoverControlWeight = (telemetry.allocationCoverage.finlabTurnoverControlWeight ?? 0) + 1
    }

    const liveMonthlyRevenueCompositeEvidence = raw.monthlyRevenueEvidence?.status === 'LIVE_CURRENT_ONLY'
    if (!liveMonthlyRevenueCompositeEvidence) {
      delete raw.factorSignals.finlabQualityCompositeRank
      delete raw.factorSignals.finlabSectorQualityCompositeRank
    }
    const qualityComposite = liveMonthlyRevenueCompositeEvidence
      ? avg([
          finiteOrNull(raw.factorSignals.finlabCsRoeRank),
          finiteOrNull(raw.factorSignals.finlabCsEpsRank),
          finiteOrNull(raw.factorSignals.finlabCsGrossMarginRank),
          finiteOrNull(raw.factorSignals.finlabCsOperatingMarginRank),
          finiteOrNull(raw.factorSignals.finlabCsRevenueGrowthYoYRank),
          finiteOrNull(raw.factorSignals.finlabCsMonthlyRevenueYoYRank),
        ].filter((value): value is number => value != null))
      : null
    const valueComposite = avg([
      finiteOrNull(raw.factorSignals.finlabCsPeCheapRank),
      finiteOrNull(raw.factorSignals.finlabCsPbCheapRank),
      finiteOrNull(raw.factorSignals.finlabCsDividendYieldRank),
    ].filter((value): value is number => value != null))
    const sectorQualityComposite = liveMonthlyRevenueCompositeEvidence
      ? avg([
          finiteOrNull(raw.factorSignals.finlabSectorRoeRank),
          finiteOrNull(raw.factorSignals.finlabSectorGrossMarginRank),
          finiteOrNull(raw.factorSignals.finlabSectorOperatingMarginRank),
          finiteOrNull(raw.factorSignals.finlabSectorRevenueGrowthYoYRank),
          finiteOrNull(raw.factorSignals.finlabSectorMonthlyRevenueYoYRank),
        ].filter((value): value is number => value != null))
      : null

    if (qualityComposite != null) {
      raw.factorSignals.finlabQualityCompositeRank = Math.round(qualityComposite * 10000) / 10000
      telemetry.compositeCoverage.finlabQualityCompositeRank = (telemetry.compositeCoverage.finlabQualityCompositeRank ?? 0) + 1
    }
    if (valueComposite != null) {
      raw.factorSignals.finlabValueCompositeRank = Math.round(valueComposite * 10000) / 10000
      telemetry.compositeCoverage.finlabValueCompositeRank = (telemetry.compositeCoverage.finlabValueCompositeRank ?? 0) + 1
    }
    if (sectorQualityComposite != null) {
      raw.factorSignals.finlabSectorQualityCompositeRank = Math.round(sectorQualityComposite * 10000) / 10000
      telemetry.compositeCoverage.finlabSectorQualityCompositeRank = (telemetry.compositeCoverage.finlabSectorQualityCompositeRank ?? 0) + 1
    }

  }

  telemetry.specialFeatureMaterialization.featureAliases = materializeFormal137FeatureAliases(candidates)
  telemetry.specialFeatureMaterialization.usSentimentScore = materializeFormal137UsSentimentScoreRank(candidates)
  return telemetry
}

type L0RawSignalAuditField =
  | 'pe'
  | 'pb'
  | 'roe'
  | 'eps'
  | 'dividendYield'
  | 'monthlyRevenueYoY'
  | 'brokerCount'
  | 'brokerConcentration'

interface L0RawSignalCoverageAudit {
  version: 'l0-raw-signal-coverage-audit-v1'
  universeCount: number
  candidateCount: number
  rawCoverage: Record<L0RawSignalAuditField, number>
  canonicalCoverageBaseline: Partial<Record<L0RawSignalAuditField, number>>
  sourceCoverage: Record<string, number>
  brokerFlowMaterializationStatus: 'materialized' | 'not_materialized'
  brokerFlowSources: Record<string, number>
  status: 'pass' | 'warn' | 'fail'
  warnings: string[]
  failures: string[]
  fundamental_loader_error: string[]
}

const L0_RAW_SIGNAL_AUDIT_FIELDS: L0RawSignalAuditField[] = [
  'pe',
  'pb',
  'roe',
  'eps',
  'dividendYield',
  'monthlyRevenueYoY',
  'brokerCount',
  'brokerConcentration',
]

function buildL0RawSignalCoverageAudit<T extends { raw_signals?: StrategyRawSignals }>(
  candidates: T[],
  universeCount: number,
  fundamentalTelemetry: StrategyRawFundamentalLoadTelemetry,
  brokerFlowSources: Record<string, number>,
): L0RawSignalCoverageAudit {
  const rawCoverage = Object.fromEntries(L0_RAW_SIGNAL_AUDIT_FIELDS.map((field) => [field, 0])) as Record<L0RawSignalAuditField, number>
  const sourceCoverage: Record<string, number> = {}
  for (const candidate of candidates) {
    const raw = candidate.raw_signals
    if (!raw) continue
    for (const field of L0_RAW_SIGNAL_AUDIT_FIELDS) {
      if (raw[field] != null) rawCoverage[field] += 1
    }
    for (const source of String(raw.source ?? '').split('+').map((value) => value.trim()).filter(Boolean)) {
      sourceCoverage[source] = (sourceCoverage[source] ?? 0) + 1
    }
  }
  const canonicalCoverageBaseline: Partial<Record<L0RawSignalAuditField, number>> = {
    pe: fundamentalTelemetry.fieldCoverage.pe,
    pb: fundamentalTelemetry.fieldCoverage.pb,
    roe: fundamentalTelemetry.fieldCoverage.roe,
    eps: fundamentalTelemetry.fieldCoverage.eps,
    dividendYield: fundamentalTelemetry.fieldCoverage.dividendYield,
    monthlyRevenueYoY: fundamentalTelemetry.revenueSymbols,
  }
  const failures: string[] = []
  for (const field of ['pe', 'pb', 'roe', 'eps', 'dividendYield', 'monthlyRevenueYoY'] as L0RawSignalAuditField[]) {
    const baseline = canonicalCoverageBaseline[field] ?? 0
    if (baseline > 0 && rawCoverage[field] === 0) failures.push(`${field}:raw_signals_zero_while_canonical_baseline_${baseline}`)
  }
  const hasListedBrokerFlow = (brokerFlowSources['finlab.broker_transactions'] ?? 0) > 0
  const brokerFlowMaterializationStatus = hasListedBrokerFlow ? 'materialized' : 'not_materialized'
  const warnings: string[] = []
  if (!hasListedBrokerFlow) {
    warnings.push('listed_otc_finlab_broker_transactions:not_materialized')
  }
  const fundamentalErrors = [
    ...fundamentalTelemetry.canonicalErrors.map((item) => `fundamental:${item}`),
    ...fundamentalTelemetry.revenueErrors.map((item) => `revenue:${item}`),
  ]
  if (fundamentalErrors.length) warnings.push('fundamental_loader_error')
  return {
    version: 'l0-raw-signal-coverage-audit-v1',
    universeCount,
    candidateCount: candidates.length,
    rawCoverage,
    canonicalCoverageBaseline,
    sourceCoverage,
    brokerFlowMaterializationStatus,
    brokerFlowSources,
    status: failures.length ? 'fail' : warnings.length ? 'warn' : 'pass',
    warnings,
    failures,
    fundamental_loader_error: fundamentalErrors,
  }
}

function calcMarketReturn5d(data: StockDailyData): number {
  let totalReturn = 0
  let count = 0
  for (const prices of data.prices.values()) {
    if (prices.length < 6) continue
    const recent = prices[prices.length - 1].close
    const fiveDaysAgo = prices[prices.length - 6]?.close
    if (recent > 0 && fiveDaysAgo > 0) {
      totalReturn += (recent - fiveDaysAgo) / fiveDaysAgo
      count++
    }
  }
  return count > 0 ? totalReturn / count : 0
}

function latestChipMeta(chipDates: Map<string, ChipDayNet> | undefined): string | null {
  if (!chipDates?.size) return null
  const sortedDates = [...chipDates.keys()].sort()
  const latestDate = sortedDates[sortedDates.length - 1]
  if (!latestDate) return null
  const row = chipDates.get(latestDate)
  if (!row?.source) return null
  const parts = [`chip_source=${row.source}`, `source_date=${latestDate}`]
  if (row.marketSegment) parts.push(`market_segment=${row.marketSegment}`)
  if (row.brokerCount != null) parts.push(`broker_count=${row.brokerCount}`)
  if (row.estimatedAmount != null) parts.push(`estimated_amount=${Math.round(row.estimatedAmount)}`)
  if (row.concentration != null) parts.push(`concentration=${row.concentration.toFixed(3)}`)
  return parts.join(',')
}

interface BrokerFlowSummary {
  netShares5d: number
  estimatedAmount5d: number
  turnoverIntensity5d: number | null
  consecBuyDays: number
  latestBrokerCount: number | null
  latestConcentration: number | null
  latestSource: string
  latestDate: string
  marketSegment: string
}

function normalizeUsageRatio(value: number | null): number | null {
  if (value == null || !Number.isFinite(value)) return null
  return Math.abs(value) > 1.5 ? value / 100 : value
}

function brokerEstimatedAmountTwd(amount: number | null | undefined, shares: number, latestClose: number, source?: string): number {
  const listedBrokerLots = String(source ?? '').includes('finlab.broker_transactions')
    && !String(source ?? '').includes('rotc')
  const unitMultiplier = listedBrokerLots ? 1000 : 1
  const fallback = Number.isFinite(shares) && Number.isFinite(latestClose)
    ? shares * latestClose * unitMultiplier
    : 0
  if (amount == null || !Number.isFinite(amount)) return fallback
  const nominalLotAmount = Math.abs(shares * latestClose)
  if (listedBrokerLots && nominalLotAmount > 0) {
    const ratio = Math.abs(amount) / nominalLotAmount
    if (ratio >= 0.2 && ratio <= 5) return amount * 1000
  }
  return amount
}

function formatAbsTwdAmount(amount: number): string {
  const abs = Math.abs(amount)
  if (abs < 1e8) return `${Math.round(abs / 10_000)}萬`
  return `${(abs / 1e8).toFixed(2)}億`
}

function summarizeBrokerFlowChip(
  chipDates: Map<string, ChipDayNet> | undefined,
  prices: CanonicalScreenerPrice[],
  latestClose: number,
): BrokerFlowSummary | null {
  if (!chipDates?.size) return null
  const sortedDates = [...chipDates.keys()].sort().slice(-5)
  if (!sortedDates.length) return null

  let netShares5d = 0
  let estimatedAmount5d = 0
  let hasBrokerFlow = false
  let consecBuyDays = 0
  let streakBroken = false
  let latestBrokerCount: number | null = null
  let latestConcentration: number | null = null
  let latestSource = ''
  let latestDate = sortedDates[sortedDates.length - 1]
  let marketSegment = ''

  for (let i = sortedDates.length - 1; i >= 0; i--) {
    const date = sortedDates[i]
    const row = chipDates.get(date)
    if (!row) continue
    const shares = row.brokerFlow ?? 0
    const amount = brokerEstimatedAmountTwd(row.estimatedAmount, shares, latestClose, row.source)
    if (shares !== 0 || row.estimatedAmount != null) hasBrokerFlow = true
    netShares5d += shares
    estimatedAmount5d += Number.isFinite(amount) ? amount : 0
    latestBrokerCount = row.brokerCount ?? latestBrokerCount
    latestConcentration = row.concentration ?? latestConcentration
    latestSource = row.source ?? latestSource
    marketSegment = row.marketSegment ?? marketSegment
    if (date > latestDate) latestDate = date
    if (!streakBroken) {
      if (shares > 0) consecBuyDays++
      else streakBroken = true
    }
  }

  if (!hasBrokerFlow) return null
  const avgDailyTurnover = prices.reduce((s, p) => s + p.Trading_Volume * p.close, 0) / Math.max(1, prices.length)
  const windowTurnover = avgDailyTurnover * Math.max(1, sortedDates.length)
  const turnoverIntensity5d = windowTurnover > 0 ? estimatedAmount5d / windowTurnover : null

  return {
    netShares5d,
    estimatedAmount5d,
    turnoverIntensity5d,
    consecBuyDays,
    latestBrokerCount,
    latestConcentration,
    latestSource: latestSource || 'finlab.rotc_broker_transactions',
    latestDate,
    marketSegment: marketSegment || 'EMERGING',
  }
}

function scoreBrokerFlowChip(summary: BrokerFlowSummary): { score: number; reasons: string[] } {
  const amount = summary.estimatedAmount5d
  const amountBillion = amount / 1e8
  const intensity = summary.turnoverIntensity5d
  let score = 0

  if (amount > 0) {
    const amountScore = clamp(Math.log10(1 + Math.abs(amount) / 1_000_000) * 1.7, 1, 7)
    const intensityScore = intensity == null
      ? clamp(amountBillion * 8, 0, 4)
      : clamp(Math.sqrt(Math.abs(intensity)) * 7, 0, 5)
    const breadthScore = summary.latestBrokerCount == null
      ? 1
      : clamp(Math.log2(Math.max(1, summary.latestBrokerCount)) * 0.8, 0.5, 3)
    const concentrationPenalty = summary.latestConcentration == null
      ? 0
      : summary.latestConcentration > 0.85
        ? 3
        : summary.latestConcentration > 0.65
          ? 1.5
          : 0
    score = clamp(amountScore + intensityScore + breadthScore - concentrationPenalty, 0, 12)
  } else if (amount > -1_000_000) {
    score = 0
  } else {
    const sellPressure = clamp(Math.log10(1 + Math.abs(amount) / 1_000_000) * 2.0, 1, 10)
    const concentrationPenalty = summary.latestConcentration == null
      ? 0
      : summary.latestConcentration > 0.85
        ? 2
        : summary.latestConcentration > 0.65
          ? 1
          : 0
    score = -clamp(sellPressure + concentrationPenalty, 0, 12)
  }

  if (summary.consecBuyDays >= 3 && amount > 0) score += summary.consecBuyDays >= 5 ? 3 : 1
  score = round1(clamp(score, -12, 14))

  const direction = amount >= 0 ? 'buy' : 'sell'
  const reasons = [
    `broker_flow_5d_${direction}_${formatAbsTwdAmount(amount)}`,
  ]
  if (intensity != null) reasons.push(`turnover_intensity_${Math.abs(intensity * 100).toFixed(1)}%`)
  if (summary.latestBrokerCount != null) reasons.push(`broker_count_${summary.latestBrokerCount}`)
  if (summary.latestConcentration != null) reasons.push(`broker_concentration_${summary.latestConcentration.toFixed(2)}`)
  return { score, reasons }
}

interface CreditLendingPressureSummary {
  adjustment: number
  marginDelta: number | null
  shortBalanceDelta: number | null
  shortNetSell5d: number | null
  lendingSellNet5d: number | null
  lendingSellBalanceDelta: number | null
  marginUsageRatio: number | null
  shortUsageRatio: number | null
  reasons: string[]
}

function pressureUnitsScore(units: number, latestClose: number, avgDailyTurnover: number, multiplier: number, cap: number): number {
  if (!Number.isFinite(units) || !Number.isFinite(latestClose) || !Number.isFinite(avgDailyTurnover) || avgDailyTurnover <= 0) return 0
  const intensity = Math.abs(units * latestClose) / avgDailyTurnover
  return clamp(Math.sqrt(intensity) * multiplier, 0, cap)
}

function finiteRowValue(row: ChipDayNet | undefined, key: keyof ChipDayNet): number | null {
  if (!row) return null
  return finiteOrNull(row[key])
}

function scoreCreditLendingPressure(
  chipDates: Map<string, ChipDayNet> | undefined,
  prices: CanonicalScreenerPrice[],
  latestClose: number,
): CreditLendingPressureSummary | null {
  if (!chipDates?.size) return null
  const sortedDates = [...chipDates.keys()].sort().slice(-5)
  const rows = sortedDates.map(date => chipDates.get(date)).filter((row): row is ChipDayNet => !!row)
  const creditRows = rows.filter(row =>
    row.marginBalance != null ||
    row.shortBalance != null ||
    row.shortBuy != null ||
    row.shortSell != null ||
    row.securityLendingSell != null ||
    row.securityLendingSellReturn != null ||
    row.securityLendingSellBalance != null ||
    row.securityLendingBalance != null
  )
  if (!creditRows.length) return null

  const first = creditRows[0]
  const latest = creditRows[creditRows.length - 1]
  const avgDailyTurnover = prices.reduce((s, p) => s + p.Trading_Volume * p.close, 0) / Math.max(1, prices.length)
  const close = latestClose > 0 ? latestClose : (prices[prices.length - 1]?.close ?? 0)
  let adjustment = 0
  const reasons: string[] = []

  const marginBalance0 = finiteRowValue(first, 'marginBalance')
  const marginBalance1 = finiteRowValue(latest, 'marginBalance')
  const marginDelta = marginBalance0 != null && marginBalance1 != null ? marginBalance1 - marginBalance0 : null
  if (marginDelta != null && marginDelta !== 0) {
    const score = pressureUnitsScore(marginDelta, close, avgDailyTurnover, 1.2, 1.5)
    if (marginDelta > 0) {
      adjustment += score
      if (score >= 0.3) reasons.push(`margin_balance_rising_${Math.round(marginDelta)}`)
    } else {
      adjustment -= clamp(score, 0, 1.0)
      if (score >= 0.3) reasons.push(`margin_balance_falling_${Math.round(Math.abs(marginDelta))}`)
    }
  }

  const marginUsageRatio = normalizeUsageRatio(finiteRowValue(latest, 'marginUsageRatio'))
  if (marginUsageRatio != null) {
    if (marginUsageRatio > 0.8) { adjustment -= 2; reasons.push('margin_usage_crowded_gt_80pct') }
    else if (marginUsageRatio > 0.6) { adjustment -= 1; reasons.push('margin_usage_crowded_gt_60pct') }
  }

  let shortNetSell5d: number | null = null
  for (const row of creditRows) {
    const sell = finiteRowValue(row, 'shortSell')
    const buy = finiteRowValue(row, 'shortBuy')
    const repay = finiteRowValue(row, 'shortStockRepayment')
    if (sell != null || buy != null || repay != null) {
      shortNetSell5d = (shortNetSell5d ?? 0) + (sell ?? 0) - (buy ?? 0) - (repay ?? 0)
    }
  }
  const shortBalance0 = finiteRowValue(first, 'shortBalance')
  const shortBalance1 = finiteRowValue(latest, 'shortBalance')
  const shortBalanceDelta = shortBalance0 != null && shortBalance1 != null ? shortBalance1 - shortBalance0 : null
  const shortPressure = shortNetSell5d ?? shortBalanceDelta
  if (shortPressure != null && shortPressure !== 0) {
    const score = pressureUnitsScore(shortPressure, close, avgDailyTurnover, 1.8, 2.0)
    if (shortPressure > 0) {
      adjustment -= score
      if (score >= 0.3) reasons.push(`short_pressure_rising_${Math.round(shortPressure)}`)
    } else {
      adjustment += clamp(score, 0, 1.5)
      if (score >= 0.3) reasons.push(`short_covering_${Math.round(Math.abs(shortPressure))}`)
    }
  }

  const shortUsageRatio = normalizeUsageRatio(finiteRowValue(latest, 'shortUsageRatio'))
  if (shortUsageRatio != null) {
    if (shortUsageRatio > 0.75) { adjustment -= 2; reasons.push('short_usage_crowded_gt_75pct') }
    else if (shortUsageRatio > 0.5) { adjustment -= 1; reasons.push('short_usage_crowded_gt_50pct') }
  }

  let lendingSellNet5d: number | null = null
  for (const row of creditRows) {
    const sell = finiteRowValue(row, 'securityLendingSell')
    const ret = finiteRowValue(row, 'securityLendingSellReturn')
    if (sell != null || ret != null) lendingSellNet5d = (lendingSellNet5d ?? 0) + (sell ?? 0) - (ret ?? 0)
  }
  if (lendingSellNet5d != null && lendingSellNet5d !== 0) {
    const score = pressureUnitsScore(lendingSellNet5d, close, avgDailyTurnover, 2.2, 2.5)
    if (lendingSellNet5d > 0) {
      adjustment -= score
      if (score >= 0.3) reasons.push(`lending_sell_pressure_${Math.round(lendingSellNet5d)}`)
    } else {
      adjustment += clamp(score, 0, 1.5)
      if (score >= 0.3) reasons.push(`lending_sell_covering_${Math.round(Math.abs(lendingSellNet5d))}`)
    }
  }

  const lendingSellBalance0 = finiteRowValue(first, 'securityLendingSellBalance')
  const lendingSellBalance1 = finiteRowValue(latest, 'securityLendingSellBalance')
  const lendingSellBalanceDelta = lendingSellBalance0 != null && lendingSellBalance1 != null
    ? lendingSellBalance1 - lendingSellBalance0
    : null
  if (lendingSellBalanceDelta != null && lendingSellBalanceDelta !== 0) {
    const score = pressureUnitsScore(lendingSellBalanceDelta, close, avgDailyTurnover, 1.4, 1.5)
    if (lendingSellBalanceDelta > 0) {
      adjustment -= score
      if (score >= 0.3) reasons.push(`lending_sell_balance_rising_${Math.round(lendingSellBalanceDelta)}`)
    } else {
      adjustment += clamp(score, 0, 1.0)
      if (score >= 0.3) reasons.push(`lending_sell_balance_falling_${Math.round(Math.abs(lendingSellBalanceDelta))}`)
    }
  }

  const roundedAdjustment = Math.round(clamp(adjustment, -6, 4) * 10) / 10
  if (roundedAdjustment === 0 && !reasons.length) return null
  return {
    adjustment: roundedAdjustment,
    marginDelta,
    shortBalanceDelta,
    shortNetSell5d,
    lendingSellNet5d,
    lendingSellBalanceDelta,
    marginUsageRatio,
    shortUsageRatio,
    reasons,
  }
}

// ??? DB Operations ???????????????????????????????????????????????????????????

/** Q03-SCR: stocks.sector belongs to syncFinLabIndustryProjection (owner sector, or a recorded Q03
 * fallback). A candidate without an owner industry carries the screener placeholder sector, so the
 * watchlist upsert binds NULL and `COALESCE(excluded.sector, stocks.sector)` keeps the current value. */
export async function updateScreenerWatchlist(db: D1Database, candidates: ScreenerCandidate[], tpexSymbolSet: Set<string>,
  hasOwnerIndustry: (symbol: string) => boolean): Promise<void> {
  const candidateSymbols = candidates.map(c => c.symbol)
  // Bounded atomic watchlist rotation (~<= 100 symbols total, batched in 40/50 chunks, <= 5s lock_timeout).
  await withDomainTransaction(
    db,
    'core',
    [advisoryLock('core', 'core:stocks:screener_watchlist')],
    async () => {
      // ── Step 1: 停用上一輪的非 pinned screener 股票 ─────────────────────────
      // source='screener' 且非 pinned → 全部先停用，再由 Step 2 重新啟用本輪候選
      // pinned=1（使用者手動加的）永遠不被 screener 輪換影響
      if (!candidates.length) {
        await db.prepare("UPDATE stocks SET in_current_watchlist=0 WHERE source='screener' AND COALESCE(pinned,0)=0").run()
        return
      }

      const keep = new Set(candidateSymbols)
      const { results: currentRows } = await db.prepare(
        "SELECT symbol FROM stocks WHERE source='screener' AND COALESCE(pinned,0)=0 AND in_current_watchlist=1",
      ).all<{ symbol: string }>()
      const staleSymbols = (currentRows ?? [])
        .map(row => String(row.symbol || '').trim())
        .filter(symbol => symbol && !keep.has(symbol))
      for (const chunk of chunkArray(staleSymbols, D1_IN_CHUNK_SIZE)) {
        const batch = chunk.map(symbol => db.prepare(
          "UPDATE stocks SET in_current_watchlist=0 WHERE source='screener' AND COALESCE(pinned,0)=0 AND symbol=?",
        ).bind(symbol))
        await db.batch(batch)
      }

      // ── Step 2: Upsert 候選股票 ────────────────────────────────────────────
      // pinned 股票：只更新 in_current_watchlist=1、sector，不動 source
      // 非 pinned 股票：source 設為 screener，下一輪可被正確輪換
      const batch = candidates.map(c => {
        // 根據資料來源判斷市場：TPEX API 來的是 OTC，其餘為 TWSE
        const market = tpexSymbolSet.has(c.symbol) ? 'OTC' : 'TWSE'
        return db.prepare(`
      INSERT INTO stocks (symbol, name, market, sector, in_current_watchlist, source)
      VALUES (?, ?, ?, ?, 1, 'screener')
      ON CONFLICT(symbol) DO UPDATE SET
        in_current_watchlist=1,
        market=excluded.market,
        source=CASE WHEN COALESCE(stocks.pinned,0)=1 THEN stocks.source ELSE 'screener' END,
        sector=COALESCE(excluded.sector, stocks.sector),
        updated_at=datetime('now')
    `).bind(c.symbol, c.name, market, hasOwnerIndustry(c.symbol) ? c.sector : null)
      })

      const BATCH_SIZE = 50
      for (let i = 0; i < batch.length; i += BATCH_SIZE) {
        await db.batch(batch.slice(i, i + BATCH_SIZE))
      }
    },
    { onLockTimeout: 'retry' },
  )
}

async function storeSectorHeat(
  db: D1Database,
  date: string,
  scores: SectorHeatScore[],
): Promise<void> {
  const batch = scores.slice(0, 20).map(s =>
    db.prepare(`
      INSERT INTO sector_heat (date, sector, score, chip_flow, relative_strength, volume_expansion, momentum, top_stocks)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(date, sector) DO UPDATE SET
        score=excluded.score, chip_flow=excluded.chip_flow,
        relative_strength=excluded.relative_strength,
        volume_expansion=excluded.volume_expansion,
        momentum=excluded.momentum, top_stocks=excluded.top_stocks
    `).bind(
      date, s.sector, s.score,
      s.components.chipFlow, s.components.relativeStrength,
      s.components.volumeExpansion, s.components.momentum,
      JSON.stringify(s.topStocks),
    )
  )

  const BATCH_SIZE = 50
  for (let i = 0; i < batch.length; i += BATCH_SIZE) {
    await db.batch(batch.slice(i, i + BATCH_SIZE))
  }
}

// ??? Main Entry ??????????????????????????????????????????????????????????????

// ═══════════════════════════════════════════════════════════════════════════════
// Bottom-up multi-factor screener v2.
// ═══════════════════════════════════════════════════════════════════════════════

/** FinLab formal industry mapping; no stock_tags or stocks.sector fallback. */
async function getIndustryMapping(db: D1Database, kv: KVNamespace): Promise<Map<string, string>> {
  const cacheKey = 'screener:industry-map:v5-finlab'
  const cached = await kv.get(cacheKey, 'json') as Record<string, string> | null
  if (cached) return new Map(Object.entries(cached))

  const map = new Map<string, string>()
  const { results } = await db.prepare(`
    SELECT symbol, tag
    FROM (
      SELECT symbol, tag,
             ROW_NUMBER() OVER (
               PARTITION BY symbol ORDER BY date(as_of_date) DESC, tag ASC
             ) AS rn
      FROM finlab_taxonomy_tags
      WHERE tag_type='industry' AND source='finlab.security_categories'
    )
    WHERE rn=1
    ORDER BY symbol
  `).all<{ symbol: string; tag: string }>()
  for (const row of results ?? []) map.set(row.symbol, row.tag)

  // 快取 7 天
  await kv.put(cacheKey, JSON.stringify(Object.fromEntries(map)), { expirationTtl: 7 * 86400 })
  return map
}

/**
 * Step 2: 多因子評分（FinLab 優化版）
 *
 * 籌碼(0-40): 用 5 日法人淨買超 / 20 日均成交金額，避免大型股金額偏誤
 * 技術(0-30): 趨勢品質分數；高 RSI 只視為動能，不當成無風險滿分
 * 動能(0-20): 超額報酬 + 量能比 + 價格意圖因子 + RSI 鈍化
 */
// Sprint 6a.7b: exported for cross-runtime parity test
// (ml-controller/tests/test_screener_parity.py)
export function scoreMultiFactor(
  prices: CanonicalScreenerPrice[],
  chipDates: Map<string, ChipDayNet> | undefined,
  marketReturn5d: number,
  latestClose: number,
  config?: TradingConfig,
): {
  base_score: number
  chip_score: number
  tech_score: number
  momentum_score: number
  score_components: string
  reasons: string[]
  chip_evidence: Record<string, unknown>
} {
  const sc = config?.screener
  const reasons: string[] = []
  const latest = prices[prices.length - 1]

  // ── P0-1: 籌碼面 (0-40) — 用相對比例，消除大小型股偏差 ──
  let chip_score = 0
  let canonicalBrokerSummary: BrokerFlowSummary | null = null
  let canonicalBrokerScore = 0
  let creditLendingSummary: CreditLendingPressureSummary | null = null
  let chipEvidenceStatus = 'missing_chip_evidence'
  let chipEvidenceSource = 'none'
  let institutionalStatus: 'complete' | 'partial_window' | 'missing_institutional_chip' = 'missing_institutional_chip'
  let institutionalObservedDays = 0
  let institutionalExpectedDays = prices.slice(-5).filter((p) => p.Trading_Volume > 0).length
  if (chipDates) {
    const brokerSummary = summarizeBrokerFlowChip(chipDates, prices, latestClose)
    canonicalBrokerSummary = brokerSummary
    const isEmergingBrokerFlow = false
    if (isEmergingBrokerFlow) {
      const scoredBroker = scoreBrokerFlowChip(brokerSummary)
      chip_score = scoredBroker.score
      reasons.push(...scoredBroker.reasons)
      reasons.push(`broker_flow:${brokerSummary.latestSource} net=${Math.round(brokerSummary.netShares5d)} source_date=${brokerSummary.latestDate}`)
    } else {
      let netBuyShares = 0  // 5 日淨買超股數
      let consecBuyDays = 0
      // Sprint 6a.7b M11 fix (2026-04-08): count consecutive buy days from the
      // most recent day going back, stopping at the first non-positive day.
      // Previous impl zeroed consecBuyDays when hitting a negative mid-loop,
      // which lost the count entirely — e.g. [-,+,+,+,+] returned 0 instead of 4.
      // Python backtest_engine.score_multi_factor had this semantics already.
      // See memory/mistake.md M11.
      // Wei 2026-12-17 AQ Q2(b): use the stock's OWN last 5 active (volume > 0) price sessions (parity with L3 owner).
      const activeRecentDates = prices.filter((p) => p.Trading_Volume > 0).slice(-5).map((p) => p.date)
      const activeOverlap = activeRecentDates.some((d) => chipDates.has(d))
      const institutionalDates = activeOverlap
        ? activeRecentDates.filter((d) => hasInstitutionalChip(chipDates.get(d)))
        : [...chipDates.keys()].sort().slice(-5).filter((d) => hasInstitutionalChip(chipDates.get(d)))
      institutionalObservedDays = institutionalDates.length
      institutionalExpectedDays = activeOverlap ? activeRecentDates.length : institutionalDates.length

      if (institutionalDates.length === 0) {
        institutionalStatus = 'missing_institutional_chip'
        chipEvidenceStatus = 'missing_institutional_chip'
        reasons.push('missing_institutional_chip')
      } else {
        const isPartialWindow = activeOverlap && institutionalDates.length < activeRecentDates.length
        institutionalStatus = isPartialWindow ? 'partial_window' : 'complete'
        if (isPartialWindow) reasons.push('institutional_chip_partial_window')
        let streakBroken = false
        for (let i = institutionalDates.length - 1; i >= 0; i--) {
          const d = institutionalDates[i]
          const nets = chipDates.get(d)!
          const dayNet = (finiteOrNull(nets.foreign) ?? 0) + (finiteOrNull(nets.trust) ?? 0) + (finiteOrNull(nets.dealer) ?? 0)
          netBuyShares += dayNet
          if (!streakBroken) {
            if (dayNet > 0) consecBuyDays++
            else streakBroken = true
          }
        }

        // chip_intensity = 5 日法人淨買超金額 ÷ 近 70 個交易日（primary window，上市未滿者用實際天數）日均成交金額（比例）
        const netBuyAmount = netBuyShares * latestClose  // 元
        const avgDailyTurnover = prices.reduce((s, p) => s + p.Trading_Volume * p.close, 0) / prices.length
        const chipIntensity = avgDailyTurnover > 0 ? netBuyAmount / avgDailyTurnover : 0

        chip_score = scoreInstitutionalChipIntensity(chipIntensity)

        if (Math.abs(chipIntensity) > 0.03) {
          const side = chipIntensity >= 0 ? '+' : ''
          reasons.push(`institutional_turnover_intensity_${side}${(chipIntensity * 100).toFixed(1)}%`)
        }

        // 連續買超天數 bonus
        const cbBonus = sc?.consecBuyBonusTiers ?? [3, 1]
        const cbDays = sc?.consecBuyDayThresholds ?? [5, 3]
        if (chipIntensity > 0 && consecBuyDays >= cbDays[0]) { chip_score += cbBonus[0]; reasons.push(`consecutive_buy_days_${consecBuyDays}`) }
        else if (chipIntensity > 0 && consecBuyDays >= cbDays[1]) { chip_score += cbBonus[1] }
      }
    }
  }
  if (canonicalBrokerSummary) {
    const scoredBroker = scoreBrokerFlowChip(canonicalBrokerSummary)
    canonicalBrokerScore = scoredBroker.score
    if (Math.abs(canonicalBrokerScore) > 0) {
      reasons.push(...scoredBroker.reasons)
      reasons.push(`broker_flow:${canonicalBrokerSummary.latestSource} net=${Math.round(canonicalBrokerSummary.netShares5d)} source_date=${canonicalBrokerSummary.latestDate}`)
    }
    chip_score += canonicalBrokerScore
    chipEvidenceStatus = chip_score > 0 ? 'materialized_chip_evidence' : 'materialized_neutral_or_bearish_chip_evidence'
    chipEvidenceSource = institutionalStatus === 'missing_institutional_chip'
      ? 'canonical_broker_flow_daily'
      : 'canonical_chip_daily+canonical_broker_flow_daily'
  } else if (chipDates?.size && institutionalStatus !== 'missing_institutional_chip') {
    chipEvidenceStatus = institutionalStatus === 'partial_window'
      ? 'partial_window_institutional_chip'
      : chip_score > 0 ? 'materialized_institutional_only' : 'materialized_neutral_or_bearish_institutional_only'
    chipEvidenceSource = 'canonical_chip_daily'
  }
  creditLendingSummary = scoreCreditLendingPressure(chipDates, prices, latestClose)
  if (creditLendingSummary) {
    chip_score += creditLendingSummary.adjustment
    reasons.push(...creditLendingSummary.reasons)
    if (chipEvidenceSource === 'canonical_chip_daily') chipEvidenceSource = 'canonical_chip_daily+credit_lending'
    else if (chipEvidenceSource === 'canonical_chip_daily+canonical_broker_flow_daily') chipEvidenceSource = 'canonical_chip_daily+canonical_broker_flow_daily+credit_lending'
  }
  chip_score = clamp(chip_score, 0, 40)
  const chip_evidence: Record<string, unknown> = {
    schema_version: 'canonical_chip_evidence_v2',
    evidenceStatus: chipEvidenceStatus,
    evidence_status: chipEvidenceStatus,
    institutionalStatus,
    institutionalObservedDays,
    institutionalExpectedDays,
    source: chipEvidenceSource,
    scoringPolicy: 'continuous_signed_institutional_broker_credit_lending_seed',
    scoring_policy: 'continuous_signed_institutional_broker_credit_lending_seed',
    brokerFlowUsed: canonicalBrokerSummary != null,
    brokerEvidenceStatus: canonicalBrokerSummary == null
      ? 'missing'
      : canonicalBrokerSummary.estimatedAmount5d > 0 && canonicalBrokerScore > 0
        ? 'present_bullish'
        : canonicalBrokerSummary.estimatedAmount5d < 0
          ? 'present_bearish'
          : 'present_neutral',
    broker: canonicalBrokerSummary
      ? {
          score40: round1(clamp(canonicalBrokerScore, 0, 40)),
          signedContribution40: round1(canonicalBrokerScore),
          netShares5d: Math.round(canonicalBrokerSummary.netShares5d),
          estimatedAmount5d: Math.round(canonicalBrokerSummary.estimatedAmount5d),
          turnoverIntensity5d: canonicalBrokerSummary.turnoverIntensity5d == null
            ? null
            : Math.round(canonicalBrokerSummary.turnoverIntensity5d * 10000) / 10000,
          brokerCount: canonicalBrokerSummary.latestBrokerCount,
          concentration: canonicalBrokerSummary.latestConcentration,
          marketSegment: canonicalBrokerSummary.marketSegment,
          source: canonicalBrokerSummary.latestSource,
          sourceDate: canonicalBrokerSummary.latestDate,
        }
      : null,
    creditLending: creditLendingSummary
      ? {
          adjustment: creditLendingSummary.adjustment,
          marginDelta: creditLendingSummary.marginDelta == null ? null : Math.round(creditLendingSummary.marginDelta),
          shortBalanceDelta: creditLendingSummary.shortBalanceDelta == null ? null : Math.round(creditLendingSummary.shortBalanceDelta),
          shortNetSell5d: creditLendingSummary.shortNetSell5d == null ? null : Math.round(creditLendingSummary.shortNetSell5d),
          lendingSellNet5d: creditLendingSummary.lendingSellNet5d == null ? null : Math.round(creditLendingSummary.lendingSellNet5d),
          lendingSellBalanceDelta: creditLendingSummary.lendingSellBalanceDelta == null ? null : Math.round(creditLendingSummary.lendingSellBalanceDelta),
          marginUsageRatio: creditLendingSummary.marginUsageRatio,
          shortUsageRatio: creditLendingSummary.shortUsageRatio,
        }
      : null,
  }

  // ── P0-2: 技術面 (0-30) — 趨勢品質，避免超買股無條件滿分 ──
  let tech_score = 0

  // RSI 14：50-68 是趨勢健康區；75+ 代表動能強但追高風險也升高。
  let rsiValue = 50
  if (prices.length >= 15) {
    const changes14 = prices.slice(-15).map((p, i, arr) =>
      i === 0 ? 0 : p.close - arr[i - 1].close
    ).slice(1)
    const gains = changes14.filter(c => c > 0)
    const losses = changes14.filter(c => c < 0).map(c => -c)
    const avgGain = gains.length > 0 ? gains.reduce((a, b) => a + b, 0) / 14 : 0
    const avgLoss = losses.length > 0 ? losses.reduce((a, b) => a + b, 0) / 14 : 0.001
    const rsi = 100 - 100 / (1 + avgGain / avgLoss)
    rsiValue = rsi

    const rsiScore = scoreRsiTrendQuality(rsi)
    tech_score += rsiScore
    if (rsiScore >= 6) reasons.push(`RSI ${rsi.toFixed(0)}`)
  }

  // MACD(12,26,9)
  if (prices.length >= 35) {
    const macdHistogram = macdHistogramLast(prices.map(p => p.close))
    if (macdHistogram != null && macdHistogram > 0) { tech_score += 6; reasons.push('MACD 多頭') }
    else if (macdHistogram != null && macdHistogram > -(sc?.macdNegativeFactor ?? 0.5) * latestClose / 100) tech_score += 2
  }

  // 均線排列
  if (prices.length >= 5) {
    const ma5 = prices.slice(-5).reduce((s, p) => s + p.close, 0) / 5
    if (latest.close > ma5) tech_score += 1
  }
  if (prices.length >= 20) {
    const ma20 = prices.slice(-20).reduce((s, p) => s + p.close, 0) / 20
    if (latest.close > ma20) { tech_score += 3; reasons.push('站上MA20') }

  }

  // P3-5: NATR 低波動加分（低波動 + 趨勢中 = 穩健上漲）
  if (prices.length >= 14) {
    const trueRanges = prices.slice(-15).map((p, i, arr) => {
      if (i === 0) return p.max - p.min
      const prev = arr[i - 1]
      return Math.max(p.max - p.min, Math.abs(p.max - prev.close), Math.abs(p.min - prev.close))
    }).slice(1)
    const atr14 = trueRanges.reduce((s, v) => s + v, 0) / trueRanges.length
    const natr = latestClose > 0 ? (atr14 / latestClose) * 100 : 0

    // 肯特納通道突破
    const ma20 = prices.slice(-Math.min(20, prices.length)).reduce((s, p) => s + p.close, 0) / Math.min(20, prices.length)
    const keltnerMult = sc?.keltnerMultiplier ?? 1.5
    if (latest.close > ma20 + keltnerMult * atr14 && atr14 > 0) {
      tech_score += 2
      reasons.push('keltner_breakout')
    }

    // NATR 低波動：< threshold 且在均線上方 = 穩健趨勢（FinLab IC 驗證）
    if (natr < (sc?.natrThreshold ?? 3) && latest.close > ma20) tech_score += 1
  }
  tech_score = clamp(tech_score, 0, 30)

  // ── 動能面 (0-20) — 加入價格意圖因子 ──
  let momentum_score = 0

  // 5d excess return vs 大盤 (0-7)
  if (prices.length >= 6) {
    const stockReturn = (latest.close - prices[prices.length - 6].close) / prices[prices.length - 6].close
    const excess = stockReturn - marketReturn5d
    const exRange = sc?.excessReturnRange ?? [-0.03, 0.05]
    momentum_score += normalize(excess, exRange[0], exRange[1], 7)
    if (excess > 0.02) reasons.push(`超額+${(excess * 100).toFixed(1)}%`)
  }

  // 量能比：近 3 日 vs 20 日均量 (0-5)
  if (prices.length >= 5) {
    const recent3 = prices.slice(-3).reduce((s, p) => s + p.Trading_Volume, 0) / 3
    const volumeWindow = prices.slice(-20)
    const avg20 = volumeWindow.reduce((s, p) => s + p.Trading_Volume, 0) / volumeWindow.length
    const volRatio = avg20 > 0 ? recent3 / avg20 : 1
    const vrRange = sc?.volRatioRange ?? [0.7, 2.5]
    momentum_score += normalize(volRatio, vrRange[0], vrRange[1], 5)
    if (volRatio > 1.5) reasons.push(`volume_ratio_${volRatio.toFixed(1)}x`)
  }

  // P1-3: 價格意圖因子 (0-5) — FinLab 線性因子
  // price_intent = N日報酬 / N日每日絕對報酬總和（1=直線上漲，0=震盪）
  if (prices.length >= 15) {
    const n = Math.min(20, prices.length - 1)
    const retN = (latest.close - prices[prices.length - 1 - n].close) / prices[prices.length - 1 - n].close
    let sumAbsRet = 0
    for (let d = prices.length - n; d < prices.length; d++) {
      if (prices[d - 1].close > 0) sumAbsRet += Math.abs((prices[d].close - prices[d - 1].close) / prices[d - 1].close)
    }
    const priceIntent = sumAbsRet > 0 ? retN / sumAbsRet : 0
    // intent > 0.5 = 大部分漲幅是直線上漲（主力護盤訊號）
    if (priceIntent > 0.5) { momentum_score += 5; reasons.push(`意圖${(priceIntent * 100).toFixed(0)}%`) }
    else if (priceIntent > 0.3) momentum_score += 3
    else if (priceIntent > 0.1) momentum_score += 1
  }

  // RSI 鈍化：RSI > 75 連 3+ 天（門檻從 80 降到 75）
  if (rsiValue > 75 && prices.length >= 6) {
    const recentChanges = prices.slice(-6).map((p, i, arr) =>
      i === 0 ? 0 : p.close - arr[i - 1].close
    ).slice(1)
    let consec = 0
    for (let d = recentChanges.length - 1; d >= 0; d--) {
      if (recentChanges[d] > 0) consec++
      else break
    }
    if (consec >= 3) {
      momentum_score += 3
      reasons.push(`rsi_hot_consecutive_up_${consec}d`)
    }
  }
  momentum_score = clamp(momentum_score, 0, 20)

  const scoreV2 = buildPartialScreenerScoreV2({
    chipScore40: chip_score,
    techScore30: tech_score,
    momentumScore20: momentum_score,
    chipEvidence: chip_evidence,
    reasons,
  })
  const base_score = scoreV2.finalScore ?? scoreV2.total
  return {
    base_score,
    chip_score,
    tech_score,
    momentum_score,
    score_components: JSON.stringify(scoreV2),
    reasons,
    chip_evidence,
  } as {
    base_score: number
    chip_score: number
    tech_score: number
    momentum_score: number
    score_components: string
    reasons: string[]
    chip_evidence: Record<string, unknown>
  }
}

// Legacy in-worker rotation math remains retired. The controller-owned sector_flow
// artifact stays available for historical API compatibility, not selection authority.


/**
 * Bottom-up 全市場選股主流程（v2）
 */
export interface BottomUpScreenerRunOptions {
  producerRunId?: string | null
  evidenceMode?: StrategyEvidenceMode
}

/** HL1-4#a: DelistingMonitor threshold. The configured max is KV `trading:config.screener.
 * delistingMonitorMaxRecentSessions` (default 2); the holiday:* KV lowers it after a long closure.
 * An unreadable calendar keeps the configured max, i.e. the pre-HL1-4#a behaviour. */
export async function resolveDelistingMonitorThreshold(env: Pick<Bindings, 'KV'>, endDate: string, sc: unknown, debugLog: string[]): Promise<number> {
  const raw = (sc as { delistingMonitorMaxRecentSessions?: unknown } | null | undefined)?.delistingMonitorMaxRecentSessions
  let configuredMax = DELISTING_MONITOR_DEFAULT_MAX_SESSIONS
  if (raw !== undefined && raw !== null) {
    if (Number.isInteger(raw) && (raw as number) >= 0) configuredMax = raw as number
    else console.warn('[Screener v2] screener.delistingMonitorMaxRecentSessions invalid; using default', raw)
  }
  try {
    const weekdays = delistingMonitorWindowWeekdays(endDate)
    const closed = await Promise.all(weekdays.map(async (date) => Boolean(await env.KV.get(`holiday:${date}`))))
    const expected = closed.filter(isClosed => !isClosed).length
    const threshold = resolveDelistingMonitorMaxSessions(expected, configuredMax)
    if (threshold !== configuredMax) {
      debugLog.push(`[Step 6] DelistingMonitor threshold ${threshold} (expected sessions ${expected}, configured ${configuredMax})`)
    }
    return threshold
  } catch (error) {
    console.warn('[Screener v2] DelistingMonitor holiday calendar unreadable; keeping configured threshold', error)
    return configuredMax
  }
}

function resolveScreenerProducerRunId(runDate: string, value?: string | null): string {
  const candidate = String(value ?? '').trim()
  if (!candidate) return `screener-${runDate}-${Date.now()}`
  if (candidate.length > 200 || !/^[A-Za-z0-9._:-]+$/.test(candidate)) {
    throw new Error('invalid_screener_producer_run_id')
  }
  return candidate
}

function screenerInfrastructureFingerprint(error: unknown): string {
  const candidate = error && typeof error === 'object' ? error as Record<string, unknown> : {}
  const message = error instanceof Error ? error.message : String(error ?? '')
  const errorClass = error instanceof Error && error.name ? error.name : 'unknown_error'
  const statusCandidate = Number(candidate.status ?? (candidate.response as any)?.status)
  const statusMatch = message.match(/(?:HTTP|status)\s*[:=]?\s*(\d{3})/i)
  const codeCandidate = String(candidate.code ?? '').trim()
  const codeMatch = message.match(/(?:code)\s*[:=]?\s*([A-Za-z0-9_-]{1,32})/i)
  const parts = [`class=${errorClass}`]
  if (Number.isFinite(statusCandidate)) parts.push(`status=${Math.floor(statusCandidate)}`)
  else if (statusMatch?.[1]) parts.push(`status=${statusMatch[1]}`)
  if (/^[A-Za-z0-9_-]{1,32}$/.test(codeCandidate)) parts.push(`code=${codeCandidate}`)
  else if (codeMatch?.[1]) parts.push(`code=${codeMatch[1]}`)
  return parts.join(':')
}

export interface MarketScreenerPolicyResolution {
  policy: ScreenerPolicy
  freshness: AdaptiveParamsFreshness
  adaptiveApplied: boolean
  logLine: string
}

export function resolveMarketScreenerPolicy(
  cfg: TradingConfig,
  adaptiveParams: AdaptiveParams | null | undefined,
  nowMs?: number,
): MarketScreenerPolicyResolution {
  const freshness = adaptiveParamsFreshness(
    adaptiveParams ?? { computed_at: '' },
    cfg.L2_formula?.adaptive_params_max_age_days,
    nowMs,
  )
  const adaptiveApplied = freshness.status === 'fresh'
  const policy = resolveScreenerPolicy(cfg, adaptiveApplied ? adaptiveParams : null)
  const logLine =
    `[Screener v2] adaptive screener delta ${adaptiveApplied ? 'applied' : 'retired (baseline)'}: ` +
    `${describeAdaptiveFreshness(freshness)} ` +
    `pool=${policy.sizing.candidatePoolSize} coarse=${policy.sizing.coarseMlQueueSize} shortlist=${policy.sizing.mlShortlistSize}`
  return { policy, freshness, adaptiveApplied, logLine }
}

// Wei 2026-12-05 (board#32 / PR #454): TW news sentiment must not move the screener score (shadow-only).
export const SCREENER_NEWS_SENTIMENT_SCORE_ENABLED = false

export function applyFormalScreenerNewsSentiment(
  scored: OverlayCandidate[],
  overlayEligibleSymbols: Set<string>,
  newsAgg: Array<{ symbol: string; sentiment: string; cnt: number }>,
): OverlayEvent[] {
  return applyScreenerNewsSentiment(scored, overlayEligibleSymbols, newsAgg, {
    enabled: SCREENER_NEWS_SENTIMENT_SCORE_ENABLED,
  })
}

export async function runBottomUpScreener(env: Bindings, runDate?: string | null, options: BottomUpScreenerRunOptions = {}): Promise<{
  hotSectors: SectorHeatScore[]
  candidates: ScreenerCandidate[]
  emergingResearchCandidates?: ScreenerCandidate[]
  debugLog?: string[]
  performance?: ScreenerPerformanceTelemetry
}> {
  const debugLog: string[] = []
  const screenerStartedAt = Date.now()
  let screenerStageStartedAt = screenerStartedAt
  const screenerStageTimings: Record<string, number> = {}
  const markScreenerStage = (stage: string) => {
    const now = Date.now()
    screenerStageTimings[stage] = now - screenerStageStartedAt
    screenerStageStartedAt = now
  }
  const cfg = await getTradingConfig(env.KV)
  const sc = cfg.screener
  const endDate = resolveScreenerRunDate(runDate)
  const monthlyRevenue = resolveLegacyMonthlyRevenueEvidence({
    signalDate: endDate,
    observedTaipeiDate: today(),
    evidenceMode: options.evidenceMode,
  })
  const canonicalRegimeState = await readMarketRegimeState(env.KV)
  if (
    !canonicalRegimeState
    || canonicalRegimeState.source !== 'hmm'
    || canonicalRegimeState.run_date !== endDate
  ) {
    throw new Error(
      'screener_regime_pit_unavailable:expected=' + endDate
      + ':actual=' + (canonicalRegimeState?.run_date ?? 'missing')
      + ':source=' + (canonicalRegimeState?.source ?? 'missing'),
    )
  }
  // Same HMM provenance the risk runtime requires (contract, feature date, model identity): a state tagged hmm
  // without it is not an HMM publication.
  if (!hmmProvenanceShapeValid(canonicalRegimeState, endDate, HMM_INPUT_CONTRACT)) {
    throw new Error('screener_regime_hmm_provenance_unverified:expected=' + endDate)
  }
  const adaptiveParams = await getAdaptiveParamsForRegime(env.KV, canonicalRegimeState.family)
  const {
    policy: screenerPolicy,
    freshness: adaptiveFreshness,
    logLine: adaptiveFreshnessLog,
  } = resolveMarketScreenerPolicy(cfg, adaptiveParams)
  if (adaptiveFreshness.status === 'fresh') {
    console.log(adaptiveFreshnessLog)
  } else {
    console.warn(adaptiveFreshnessLog)
  }
  debugLog.push(adaptiveFreshnessLog)
  const runId = resolveScreenerProducerRunId(endDate, options.producerRunId)
  const funnelItems: ScreenerFunnelItemInput[] = []
  markScreenerStage('bootstrap_config_and_regime')

  // ── 資料抓取（平行）──
  const { detectPttBuzz, storePttBuzz, loadBuzzKeywords } = await import('./pttBuzz')
  const { detectNewsBuzz } = await import('./newsBuzz')
  const { detectAnueBuzz } = await import('./anueBuzz')
  const {
    buzzResultsToThemeEvidence,
    combineMultiSourceThemeEvidence,
    loadRuntimeThemeSignals,
  } = await import('./multiSourceThemeEvidence')

  type BuzzResult = Awaited<ReturnType<typeof detectPttBuzz>>
  let allPrices: CanonicalScreenerPrice[]
  let stockTechnicalLongPrices: CanonicalScreenerPrice[] = []
  let emergingResearchPrices: CanonicalScreenerPrice[]
  let allChips: CanonicalScreenerChip[]
  let tpexSymbolSet = new Set<string>()
  let chipSourceSummary: Record<string, number> = {}
  let chipFreshness: ScreenerChipFreshness | null = null
  let chipReconcileExcludedSet = new Set<string>()
  let combinedBuzz: BuzzResult = []
  let conceptBuzzScore = new Map<string, number>()
  let conceptEvidenceBreakdown = new Map<string, Record<string, number>>()
  const atomicOverlayCapture = new ScreenerOverlayCapture()

  try {
    const buzzKeywords = await atomicOverlayCapture.read('theme_keywords', null,
      () => loadBuzzKeywords(env, env.KV)).catch(() => ({}))
    const themeObservedAt = new Date().toISOString()

    const [marketData, pttBuzz, newsBuzz, anueBuzz, runtimeThemeSignals] = await Promise.all([
      loadMarketDataFromD1(env, STOCK_TECHNICAL_HISTORY_PRICE_DAYS, 5, endDate),
      atomicOverlayCapture.read('theme_ptt', null, () => detectPttBuzz(buzzKeywords, { strict: true })).catch(() => [] as BuzzResult),
      atomicOverlayCapture.read('theme_news', null, () => detectNewsBuzz(databaseForDataDomain(env, 'market'), buzzKeywords,
        { signalDate: endDate, observedAt: themeObservedAt })).catch(() => [] as BuzzResult),
      atomicOverlayCapture.read('theme_anue', null, () => detectAnueBuzz(buzzKeywords, { strict: true })).catch(() => [] as BuzzResult),
      atomicOverlayCapture.read('theme_runtime', null,
        () => loadRuntimeThemeSignals(databaseForDataDomain(env, 'market'), endDate,
          { strict: true, observedAt: themeObservedAt })).catch(() => []),
    ])
    stockTechnicalLongPrices = marketData.allPrices
    const primaryDates = new Set([...new Set(stockTechnicalLongPrices.map((row) => row.date))]
      .sort()
      .slice(-70))
    allPrices = stockTechnicalLongPrices.filter((row) => primaryDates.has(row.date))
    emergingResearchPrices = marketData.emergingResearchPrices
    allChips = marketData.allChips
    tpexSymbolSet = marketData.tpexSymbols
    chipSourceSummary = marketData.chipSourceSummary ?? {}
    chipFreshness = marketData.chipFreshness
    chipReconcileExcludedSet = marketData.chipReconcileExcludedSymbols ?? new Set()

    // 合併 buzz（Z-score 標準化，same as before）
    const themeEvidence = combineMultiSourceThemeEvidence([
      buzzResultsToThemeEvidence('ptt', pttBuzz),
      buzzResultsToThemeEvidence('news', newsBuzz),
      buzzResultsToThemeEvidence('anue', anueBuzz),
      runtimeThemeSignals,
    ])
    combinedBuzz = themeEvidence.combinedBuzz
    conceptBuzzScore = themeEvidence.scoreMap
    conceptEvidenceBreakdown = themeEvidence.sourceBreakdown

    debugLog.push(
      `[Data] prices=${allPrices.length} emerging_research=${emergingResearchPrices.length} ` +
      `stockTechLongPrices=${stockTechnicalLongPrices.length} stockTechPriceDays=${STOCK_TECHNICAL_HISTORY_PRICE_DAYS} ` +
      `chips=${allChips.length} buzz=${combinedBuzz.length} theme_sources=${JSON.stringify(themeEvidence.acceptedSources)} ` +
      `lanes=${JSON.stringify(marketData.laneCounts)} chip_sources=${JSON.stringify(chipSourceSummary)}`,
    )
    // C28-18: observability only; chip scoring keeps using the latest available dates. The stale warn is
    // sent by the Worker screener watchdog from the funnel metadata (this job has no webhook).
    debugLog.push(`[Data] chip_freshness=${JSON.stringify(chipFreshness)}`)
    if (chipReconcileExcludedSet.size > 0) {
      debugLog.push(`[Data] chip_reconcile_excluded=${chipReconcileExcludedSet.size}`)
    }
  } catch (e) {
    throw new Error(
      `screener_market_data_load_failed:run_date=${endDate}:${screenerInfrastructureFingerprint(e)}`,
    )
  }
  // tech_gap_down compares FinLab adjusted bars of the last primary sessions. The loader never throws:
  // a failed read only leaves tech_gap_down null.
  const adjustedGapBarDates = [...new Set(allPrices.map((row) => row.date))].sort().slice(-5)
  const adjustedGapBars = await loadAdjustedGapBars(env, adjustedGapBarDates)
  debugLog.push(
    `[Data] adjusted_gap_bars source=${ADJUSTED_GAP_BAR_SOURCE} dates=${adjustedGapBarDates[0] ?? 'none'}..${adjustedGapBarDates.at(-1) ?? 'none'} ` +
    `rows=${adjustedGapBars.rows} symbols=${adjustedGapBars.bars.size}` +
    (adjustedGapBars.error ? ` error=${adjustedGapBars.error.slice(0, 200)}` : ''),
  )
  // debug_log keeps only the last 80 lines, so a failed read must also reach the Worker / Cloud Run logs.
  if (adjustedGapBars.error) {
    console.warn(`[screener] adjusted_gap_bars_load_failed run_date=${endDate}: ${adjustedGapBars.error.slice(0, 200)}`)
  }

  markScreenerStage('market_data_buzz_and_theme')

  if (!allPrices.length) {
    throw new Error(`screener_market_data_empty:run_date=${endDate}`)
  }

  // ── 處置股排除 ──
  const restrictionPolicy = await loadRestrictedScreenerSymbols(env, endDate, monthlyRevenue.evidenceMode, cfg)
  const punishedSet = restrictionPolicy.hardBlockedSymbols
  const restrictionRiskSet = restrictionPolicy.riskEvidenceSymbols
  const precursorGate = await loadL0DispositionPrecursorGate(env, endDate, cfg)
  debugLog.push(
    `[Guard] trading restriction policy hard_block=${punishedSet.size} risk_evidence=${restrictionRiskSet.size} ` +
    `disposition_precursor_block=${precursorGate.blocked.size} held_preserved=${precursorGate.heldPreserved.size}` +
    (precursorGate.skippedReason ? ` precursor_skipped=${precursorGate.skippedReason}` : '') +
    ` (attention/notice soft; disposition/punish hard)`,
  )

  // ── 讀取官方產業 mapping + 概念標籤 ──
  const projection = await syncFinLabIndustryProjection(env)
  debugLog.push(`[Taxonomy] owner=${projection.owner} projection_updated=${projection.updated} cleared=${projection.cleared}`)
  const industryMap = await getIndustryMapping(databaseForDataDomain(env, 'market'), env.KV)
  const taxonomyUniverse = [...new Set([
    ...allPrices.map((p) => p.stock_id),
    ...emergingResearchPrices.map((p) => p.stock_id),
  ].map((symbol) => String(symbol || '').trim()).filter(Boolean))]
  const taxonomyProfiles = await loadSymbolTaxonomyProfiles(databaseForDataDomain(env, 'market'), taxonomyUniverse, endDate)
  const tagRows = [...taxonomyProfiles.entries()].flatMap(([symbol, profile]) =>
    profile.tags.map((tag) => ({ symbol, tag, weight: 1 })),
  )
  const symbolConceptTags = new Map<string, string[]>()
  const conceptCrowding = new Map<string, number>()
  for (const r of (tagRows ?? [])) {
    if (!symbolConceptTags.has(r.symbol)) symbolConceptTags.set(r.symbol, [])
    symbolConceptTags.get(r.symbol)!.push(r.tag)
    conceptCrowding.set(r.tag, (conceptCrowding.get(r.tag) ?? 0) + 1)
  }
  debugLog.push(`[Taxonomy] FinLab four-layer profiles=${taxonomyProfiles.size}/${taxonomyUniverse.length} tags=${tagRows.length}`)

  // ── 股票名稱 mapping ──
  const sectorMap = await getSectorMapping(env)
  markScreenerStage('restrictions_taxonomy_and_sector')

  // ── 建資料結構 ──
  const data = buildStockData(allPrices, allChips)
  const stockTechnicalLongData = buildStockData(stockTechnicalLongPrices.length ? stockTechnicalLongPrices : allPrices, [])
  // 大盤 5d return：用 D1 的 0050（元大台灣50 ETF）作為 benchmark
  // 0050 追蹤加權指數，是最穩定的大盤代理。若沒有就用加權指數近似
  let marketReturn5d = 0
  try {
    const latestDate = await databaseForDataDomain(env, 'market').prepare(
      'SELECT MAX(date) as d FROM stock_prices WHERE date <= ?',
    ).bind(endDate).first<{ d: string }>()
    const fiveDaysAgoDate = await databaseForDataDomain(env, 'market').prepare(
      `SELECT date
         FROM (SELECT DISTINCT date FROM stock_prices WHERE date <= ? ORDER BY date DESC LIMIT 6)
        ORDER BY date ASC LIMIT 1`,
    ).bind(endDate).first<{ date: string }>()

    if (latestDate?.d && fiveDaysAgoDate?.date) {
      // 嘗試 0050 ETF
      const identity0050 = (await loadCoreStockIdentitiesBySymbols(env, ['0050'])).get('0050')
      const row0050 = identity0050
        ? await databaseForDataDomain(env, 'market').prepare(`
            SELECT
              MAX(CASE WHEN date=? THEN close END) AS latest,
              MAX(CASE WHEN date=? THEN close END) AS old
              FROM stock_prices
             WHERE stock_id=? AND date IN (?, ?)
          `).bind(
            latestDate.d, fiveDaysAgoDate.date, identity0050.id,
            latestDate.d, fiveDaysAgoDate.date,
          ).first<{ latest: number; old: number }>()
        : null

      if (row0050?.latest && row0050?.old && row0050.old > 0) {
        marketReturn5d = (row0050.latest - row0050.old) / row0050.old
      } else {
        // Fallback: 全市場中位數（確定性，不用 LIMIT）
        const { results: allRets } = await databaseForDataDomain(env, 'market').prepare(`
          SELECT (sp1.close - sp2.close) / sp2.close as ret
          FROM stock_prices sp1
          JOIN stock_prices sp2 ON sp1.stock_id = sp2.stock_id
          WHERE sp1.date = ? AND sp2.date = ? AND sp2.close > 0
        `).bind(latestDate.d, fiveDaysAgoDate.date).all<{ ret: number }>()

        if (allRets?.length) {
          const sorted = allRets.map(r => r.ret).sort((a, b) => a - b)
          marketReturn5d = sorted[Math.floor(sorted.length / 2)]  // 中位數
        }
      }
    }
  } catch (e) {
    marketReturn5d = calcMarketReturn5d(data)
    console.warn('[Screener v2] D1 marketReturn 查詢失敗，fallback API:', e)
  }

  // ?? Step 1: Universe hard filter ??
  const universe: { stockId: string; prices: CanonicalScreenerPrice[]; liquidityCapacity: L05LiquidityCapacityReceipt }[] = []
  let skipPriceHistory = 0, skipPrice = 0, skipLiquidity = 0, skipPunish = 0, skipPrecursor = 0, skipVolZero = 0, skipEtf = 0

  // ROSTER-PREP-60: the R33 prep gives a symbol below the contract minimum no row, so it is never
  // selected. Counted in the prep's own source up to the run date (not stock_prices); a stale source or
  // a failed read throws. The latest primary session must already be in the prep source.
  const historySessions = [...new Set(allPrices.map((row) => row.date))].sort()
  const prepHistoryCounts = await loadPrepPriceHistoryCounts(env, [...data.prices.keys()], endDate,
    historySessions[historySessions.length - 1] ?? endDate)
  debugLog.push(`[Universe] prep price history: symbols=${prepHistoryCounts.size} ` +
    `below_${MIN_PRICE_ROWS_FOR_SELECTION}=${[...prepHistoryCounts.values()].filter((n) => n < MIN_PRICE_ROWS_FOR_SELECTION).length}`)

  for (const [stockId, prices] of data.prices) {
    const historyGate = evaluatePriceHistoryGate(prices.length, prepHistoryCounts.get(stockId) ?? 0)
    if (!historyGate.passed) {
      skipPriceHistory++
      pushFunnelItem(funnelItems, {
        symbol: stockId,
        stage: 'universe',
        decision: 'drop',
        reasonCode: 'insufficient_price_history',
        evidence: historyGate.evidence,
      })
      continue
    }
    const latest = prices[prices.length - 1]
    const info = sectorMap[stockId]

    // Hard filters
    if (isEtfHardGateSymbol(stockId, info)) {
      skipEtf++
      pushFunnelItem(funnelItems, { symbol: stockId, name: info?.name, stage: 'universe', decision: 'drop', reasonCode: 'etf_excluded', evidence: { market: info?.market ?? null } })
      continue
    }
    if (latest.close < sc.minPrice || latest.close > sc.maxPrice) {
      skipPrice++
      pushFunnelItem(funnelItems, { symbol: stockId, stage: 'universe', decision: 'drop', reasonCode: 'price_out_of_range', evidence: { close: latest.close, minPrice: sc.minPrice, maxPrice: sc.maxPrice } })
      continue
    }
    if (latest.Trading_Volume === 0) {
      skipVolZero++
      pushFunnelItem(funnelItems, { symbol: stockId, stage: 'universe', decision: 'drop', reasonCode: 'zero_volume', evidence: { volume: latest.Trading_Volume } })
      continue
    }
    const restrictionDrop = evaluateL0RestrictionUniverseDrop(stockId, punishedSet, precursorGate.blocked)
    if (restrictionDrop) {
      if (restrictionDrop.reasonCode === 'hard_trading_restriction_block') skipPunish++
      else skipPrecursor++
      pushFunnelItem(funnelItems, {
        symbol: stockId,
        stage: 'universe',
        decision: 'drop',
        reasonCode: restrictionDrop.reasonCode,
        evidence: restrictionDrop.evidence,
      })
      continue
    }
    if (chipReconcileExcludedSet.has(stockId)) {
      pushFunnelItem(funnelItems, {
        symbol: stockId,
        stage: 'universe',
        decision: 'drop',
        reasonCode: 'chip_institutional_reconcile_excluded',
        evidence: { excluded: true, runDate: endDate },
      })
      continue
    }

    const liquidityCapacity = evaluateL05LiquidityCapacity(prices, sc.minDailyTurnover)
    if (!liquidityCapacity.passed) {
      skipLiquidity++
      pushFunnelItem(funnelItems, {
        symbol: stockId,
        stage: 'universe',
        decision: 'drop',
        reasonCode: liquidityCapacity.reason_code,
        evidence: { ...liquidityCapacity },
      })
      continue
    }

    universe.push({ stockId, prices, liquidityCapacity })
    pushFunnelItem(funnelItems, {
      symbol: stockId,
      stage: 'universe',
      decision: 'pass',
      reasonCode: 'l0_l05_capacity_passed',
      evidence: {
        close: latest.close,
        tradingRestrictionRisk: restrictionRiskSet.has(stockId),
        ...liquidityCapacity,
      },
    })
  }
  const universeMsg = `[Step 1] L0+L0.5: ${universe.length} passed | drops: priceHistory=${skipPriceHistory} price=${skipPrice} liquidityCapacity=${skipLiquidity} restricted=${skipPunish} precursor=${skipPrecursor} zeroVol=${skipVolZero} etf=${skipEtf}`
  debugLog.push(universeMsg)
  if (skipEtf > 0) debugLog.push(`[Step 1] hard gate excluded ETFs=${skipEtf}`)

  // ── Step 2: 多因子評分 ──
  const rawFundamentalLoad = await loadStrategyRawFundamentalSignals(
    env,
    universe.map((row) => row.stockId),
    endDate,
    monthlyRevenue,
  )
  const rawFundamentalSignals = rawFundamentalLoad.fundamentals
  const rawSectorRotationSignals = await loadStrategyRawSectorRotationSignals(
    env,
    universe.map((row) => row.stockId),
    endDate,
  )
  debugLog.push(
    `[Step 1b] raw strategy signals: fundamentals=${rawFundamentalSignals.size}/${universe.length} ` +
    `canonical=${rawFundamentalLoad.telemetry.canonicalSymbols}/${universe.length} ` +
    `revenue=${rawFundamentalLoad.telemetry.revenueSymbols}/${universe.length} ` +
    `coverage=${JSON.stringify(rawFundamentalLoad.telemetry.fieldCoverage)} ` +
    `sector_rotation=${rawSectorRotationSignals.size}/${universe.length} ` +
    `sources=finlab.fundamental_features+finlab.monthly_revenue+sector_flow_stocks`,
  )
  if (rawFundamentalLoad.telemetry.canonicalErrors.length || rawFundamentalLoad.telemetry.revenueErrors.length) {
    debugLog.push(
      `[Step 1b] raw fundamental loader errors: ` +
      [...rawFundamentalLoad.telemetry.canonicalErrors, ...rawFundamentalLoad.telemetry.revenueErrors].slice(0, 4).join(' | '),
    )
  }
  // The L1 hard-veto family (today's HMM family, or its N-session hysteresis when
  // trading:config.regimePolicy.l1VetoConfirmSessions > 1). The stock-technical market filters read the same family.
  const regimePolicy = cfg.regimePolicy
  const vetoConfirmSessions = l1VetoConfirmSessions(regimePolicy)
  const l1Veto = vetoConfirmSessions <= 1
    ? null
    : await (await import('./l1RegimeVeto')).resolveL1VetoRegime(
      databaseForDataDomain(env, 'market'), endDate, canonicalRegimeState.family, vetoConfirmSessions)
  const vetoRegime = l1Veto ? l1Veto.regime : canonicalRegimeState.family
  const stockTechMarketBenchmark = deriveStockTechnicalMarketBenchmark(
    universe.map(({ stockId, prices }) => (stockTechnicalLongData.prices.get(stockId) ?? prices).map((price) => ({
      date: price.date,
      open: price.open,
      high: price.max,
      low: price.min,
      close: price.close,
      volume: price.Trading_Volume,
    }))),
  )

  type ScoredCandidate = ScreenerCandidate & {
    chip_score: number
    tech_score: number
    momentum_score: number
    score_components?: string
    raw_signals?: StrategyRawSignals
    industry: string
    market_segment: string
    current_price: number | null
    taxonomy?: SymbolTaxonomyProfile
  }
  const scored: ScoredCandidate[] = []

  for (const { stockId, prices, liquidityCapacity } of universe) {
    const latest = prices[prices.length - 1]
    const chipDates = data.chips.get(stockId)
    const { base_score, chip_score, tech_score, momentum_score, score_components, reasons } = scoreMultiFactor(
      prices, chipDates, marketReturn5d, latest.close, cfg
    )

    const info = sectorMap[stockId]
    const taxonomy = taxonomyProfiles.get(stockId)
    const industry = taxonomyDisplay(taxonomy, industryMap.get(stockId) ?? '未分類')

    const raw_signals = deriveStrategyRawSignals(
      prices,
      chipDates,
      rawFundamentalSignals.get(stockId),
      rawSectorRotationSignals.get(stockId),
      stockTechnicalLongData.prices.get(stockId),
      monthlyRevenue.evidence,
      adjustedGapBars.bars.get(stockId),
    )

    scored.push({
      symbol: stockId,
      name: info?.name ?? stockId,
      sector: industry,
      score: base_score,
      reason: reasons.slice(0, 3).join(' | ') || 'base_score_candidate',
      chip_score, tech_score, momentum_score,
      score_components,
      raw_signals,
      current_price: finiteOrNull(latest.close),
      industry,
      market_segment: 'listed_otc',
      taxonomy,
    })
    pushFunnelItem(funnelItems, {
      symbol: stockId,
      name: info?.name ?? stockId,
      stage: 'scoring',
      decision: 'pass',
      reasonCode: 'base_score_computed',
      scoreAfter: base_score,
      evidence: {
        chip_score, tech_score, momentum_score, score_components, reasons, taxonomy, raw_signals,
        l05_liquidity_capacity: compactL05LiquidityCapacityReceipt(liquidityCapacity),
      },
    })
  }

  debugLog.push(
    `[Data] tech_gap_down adjusted coverage=${scored.filter((row) => row.raw_signals?.techGapDown != null).length}/${scored.length}`,
  )
  const finLabFactorNormalizationTelemetry = applyFinLabStyleFactorNormalization(scored)
  const stockTechnicalStrategyTelemetry = materializeStockTechnicalStrategyScores(scored, {
    marketBenchmark: stockTechMarketBenchmark,
    hmmRegimeFamily: vetoRegime,
  })
  const l0RawSignalCoverageAudit = buildL0RawSignalCoverageAudit(
    scored,
    universe.length,
    rawFundamentalLoad.telemetry,
    chipSourceSummary,
  )
  debugLog.push(
    `[Step 1c] FinLab-style factor normalization: method=${finLabFactorNormalizationTelemetry.method} ` +
    `cs=${JSON.stringify(finLabFactorNormalizationTelemetry.fieldCoverage)} ` +
    `sector=${JSON.stringify(finLabFactorNormalizationTelemetry.sectorFieldCoverage)} ` +
    `composite=${JSON.stringify(finLabFactorNormalizationTelemetry.compositeCoverage)} ` +
    `allocation=${JSON.stringify(finLabFactorNormalizationTelemetry.allocationCoverage)} ` +
    `special=${JSON.stringify(finLabFactorNormalizationTelemetry.specialFeatureMaterialization)}`,
  )
  debugLog.push(
    `[Step 1c2] stock technical strategy12 materialization: ` +
    `method=${stockTechnicalStrategyTelemetry.method} ` +
    `market=${JSON.stringify(stockTechnicalStrategyTelemetry.marketBenchmark)} ` +
    `regime_gate=${JSON.stringify(stockTechnicalStrategyTelemetry.regimeGate)} ` +
    `scores=${JSON.stringify(stockTechnicalStrategyTelemetry.scoreCoverage)} ` +
    `signals=${JSON.stringify(stockTechnicalStrategyTelemetry.signalCoverage)} ` +
    `unsupported=${JSON.stringify(stockTechnicalStrategyTelemetry.unsupported)}`,
  )
  debugLog.push(
    `[Step 1d] L0 raw signal coverage audit: status=${l0RawSignalCoverageAudit.status} ` +
    `raw=${JSON.stringify(l0RawSignalCoverageAudit.rawCoverage)} ` +
    `canonical=${JSON.stringify(l0RawSignalCoverageAudit.canonicalCoverageBaseline)} ` +
    `broker_flow=${l0RawSignalCoverageAudit.brokerFlowMaterializationStatus} ` +
    `sources=${JSON.stringify(l0RawSignalCoverageAudit.sourceCoverage)} ` +
    `warnings=${JSON.stringify(l0RawSignalCoverageAudit.warnings)} failures=${JSON.stringify(l0RawSignalCoverageAudit.failures)}`,
  )

  applyScreenerScoreCalibration(scored, screenerPolicy.scoreCalibration)
  debugLog.push(
    `[Step 2b] score calibration ${screenerPolicy.scoreCalibration.enabled ? screenerPolicy.scoreCalibration.method : 'disabled'} ` +
    `pool=${screenerPolicy.sizing.candidatePoolSize} coarse_keep_ratio=${screenerPolicy.sizing.coarseMlKeepRatio} ` +
    `shortlist=${screenerPolicy.sizing.mlShortlistSize} ` +
    `emerging=${screenerPolicy.sizing.emergingResearchSize}`,
  )

  // Step 2 debug: top 30 scored
  debugLog.push(`[Step 2] 多因子評分完成: ${scored.length} 檔 | 大盤 5d return=${(marketReturn5d * 100).toFixed(2)}%`)
  const scoredSorted = [...scored].sort(compareScreenerCandidateScoreDesc)
  const featureEnrichedUniverse = dedupeScreenerCandidatesBySymbol(scored)
  debugLog.push(`[Step 2] Top 15 (base_score):`)
  for (const c of scoredSorted.slice(0, 15)) {
    debugLog.push(`  ${c.symbol} ${c.name} ${c.industry} | base=${c.score.toFixed(1)} chip=${c.chip_score} tech=${c.tech_score} mom=${c.momentum_score.toFixed(1)} | ${c.reason}`)
  }

  // Score 分布
  const ranges = [
    { label: '60+', min: 60 }, { label: '50-60', min: 50 }, { label: '40-50', min: 40 },
    { label: '30-40', min: 30 }, { label: '20-30', min: 20 }, { label: '<20', min: 0 },
  ]
  debugLog.push(`[Step 2] 分數分布: ${ranges.map(r => `${r.label}=${scored.filter(c => c.score >= r.min && (r.min === 0 || c.score < r.min + 10)).length}`).join(' ')}`)

  markScreenerStage('universe_and_base_scoring')
  const coarseQueueSize = screenerPolicy.sizing.coarseMlQueueSize
  const maxCandidates = screenerPolicy.sizing.mlShortlistSize
  let strategySelectionTelemetry: Record<string, unknown> | null = null
  let strategySelectionPlan: any | null = null
  const strategySourceUniverse = featureEnrichedUniverse
  let atomicShadowSource: AtomicStrategySource | null = null
  let layer1BreadthPool: ScoredCandidate[] = []
  let layer2CoarseQueueSeed: ScoredCandidate[] = []
  const postL15SafetyExcludedSymbols = new Set<string>()
  let layer1AdaptiveTargetSize = screenerPolicy.sizing.candidatePoolSize
  let overlayEligibleSymbols = new Set<string>()
  let passesLayer1TopUpQualityGuard: ((candidate: any) => boolean) | null = null
  let runtimeStrategySpecs: StrategySpec[] = []
  let runtimeStrategyRegime: string | null = null
  let runtimeStrategyAllocationWeights: Record<string, number> = {}
  let runtimeStrategyRoutingWeights: Record<string, number> = {}
  let runtimeStrategyPerformanceWeightOwner: 'ple_portfolio_metrics' | 'formal_evidence_owner' = 'ple_portfolio_metrics'
  let selectionEvidence: {
    references: SelectionReferenceRowV1[]
    matrix: StrategyLabelMatrixRowV4[]
    strategyCount: number
    strategyRegistryChecksum: string
    labelerVersion: string
  } | null = null
  try {
    const [{ listStrategySpecsForLearning }, strategyCandidatePoolModule, strategyPortfolioMetricsModule] = await Promise.all([
      import('./strategyLearning'),
      import('./strategyCandidatePool'),
      import('./strategyPortfolioMetrics'),
    ])
    // Formal breadth is still computed once by the same kernel; its complete
    // pre-overlay inputs are preserved for genuine one-in/one-out observation.
    const { loadStrategyPortfolioMetricOverrides } = strategyPortfolioMetricsModule
    passesLayer1TopUpQualityGuard = (candidate) => strategyCandidatePoolModule.passesLayer1TopUpQualityGuard(
      candidate,
      monthlyRevenue.evidenceMode,
    )
    const currentRegime = canonicalRegimeState.family
    // REGIME-STRATEGY: trading:config.regimePolicy owns the L1 veto hysteresis N and per-strategy supported
    // regimes. N=1 and no supported-regime map (the defaults) keep today's family and the registry scope.
    // regimePolicy / l1Veto / vetoRegime are resolved before the stock-technical materialization, which shares them.
    if (l1Veto) {
      debugLog.push(`[Step 2c] L1 regime veto hysteresis N=${l1Veto.sessions} hmm=${currentRegime} veto=${vetoRegime} history=${l1Veto.history}`)
    }
    runtimeStrategyRegime = vetoRegime
    const { specs: registrySpecs, source, registryRowCount, activeCount } = await listStrategySpecsForLearning(databaseForDataDomain(env, 'learning'), { asOfDate: endDate })
    const strategyIds = registrySpecs
      .filter((spec: StrategySpec) => spec.status !== 'retired')
      .map((spec: StrategySpec) => spec.id)
    const { loadStrategyProductionPolicyBefore, resolveRuntimeStrategyWeights } = await import('./strategyProductionPolicyStore')
    const [productionPolicyLoad, strategyOofLoad] = await Promise.all([
      loadStrategyProductionPolicyBefore(databaseForDataDomain(env, 'learning'), endDate, strategyIds)
        .then((value) => ({ value, error: null as string | null }))
        .catch((error) => ({
          value: null,
          error: error instanceof Error ? error.message.slice(0, 300) : String(error).slice(0, 300),
        })),
      loadCanonicalScreenerRunIds(env, endDate)
        .then((canonicalRunIds) => loadMatureStrategyOofReturns(
          databaseForDataDomain(env, 'learning'), endDate, canonicalRunIds,
        ))
        .then((returns) => ({ returns, error: null as string | null }))
        .catch((error) => ({
          returns: {} as Record<string, Array<{ signal_date: string; residual_return: number; sample_count: number }>>,
          error: error instanceof Error ? error.message.slice(0, 300) : String(error).slice(0, 300),
        })),
    ])
    const productionPolicyState = productionPolicyLoad.value
    const { resolveStrategyServingSpecs } = await import('./strategyProductionWeightReplay')
    const specs = applyRegimePolicyToSpecs(
      await resolveStrategyServingSpecs(registrySpecs, productionPolicyState, endDate), regimePolicy)
    runtimeStrategySpecs = specs
    const strategyOofReturns = strategyOofLoad.returns
    const runtimeStrategyWeightResolution = resolveRuntimeStrategyWeights(strategyIds, productionPolicyState)
    const evaluationStrategyWeights = runtimeStrategyWeightResolution.evaluationWeights
    runtimeStrategyAllocationWeights = runtimeStrategyWeightResolution.allocationWeights
    runtimeStrategyRoutingWeights = runtimeStrategyWeightResolution.routingWeights
    runtimeStrategyPerformanceWeightOwner = runtimeStrategyWeightResolution.performanceWeightOwner
    const strategySimilarityPayload = buildStrategySimilarityEvidencePayload(
      strategySourceUniverse as any,
      specs,
      {
        regime: vetoRegime,
        evidenceMode: monthlyRevenue.evidenceMode,
        strategyWeights: evaluationStrategyWeights,
      },
      strategyOofReturns,
    )
    const { loadPromotedStrategyRouteCalibration } = await import('./strategyRouteCalibration')
    const researchRouting = monthlyRevenue.evidenceMode === 'live_current'
      ? await (await import('./pgNativeRouting')).freezeFlowRouting(env, ['research'])
      : undefined
    const [strategyPortfolioMetrics, strategySimilarityEvidence, runtimeTeacherEvidence, previousL15SlateLoad, promotedRouteCalibrationLoad] = await Promise.all([
      loadStrategyPortfolioMetricOverrides(databaseForDataDomain(env, 'learning'), {
        // Intentional (board#658 / Wei 12/13 AQ Q3): L1.5 portfolio metric overrides follow the
        // actual HMM regime (currentRegime) rather than the hysteresis-smoothed vetoRegime.
        regime: currentRegime,
        marketSegment: 'all',
        asOfDate: endDate,
        evidenceMode: monthlyRevenue.evidenceMode,
        minSamples: 5,
        knownStrategyIds: specs.map((spec: any) => String(spec.id || '').trim()).filter(Boolean),
        routing: researchRouting,
      }),
      loadL125StrategySimilarityGraphEvidence(env, strategySimilarityPayload, endDate),
      loadRuntimeTeacherEvidence(
        env,
        strategySourceUniverse.map((candidate: any) => String(candidate.symbol || '').trim()).filter(Boolean),
        {
          runDate: endDate,
          lookbackDays: 30,
          verifiedOnly: true,
        },
      ),
      loadPreviousCanonicalL15Slate(databaseForDataDomain(env, 'ops'), endDate)
        .then((value) => ({ value, error: null as string | null }))
        .catch((error) => ({
          value: { date: null, runId: null, symbols: [] as string[] },
          error: error instanceof Error ? error.message.slice(0, 300) : String(error).slice(0, 300),
        })),
      loadPromotedStrategyRouteCalibration(databaseForDataDomain(env, 'learning'))
        .then((value) => ({ value, error: null as string | null }))
        .catch((error) => ({
          value: null,
          error: error instanceof Error ? error.message.slice(0, 300) : String(error).slice(0, 300),
        })),
    ])
    const previousL15Slate = previousL15SlateLoad.value
    const promotedRouteCalibration = promotedRouteCalibrationLoad.value
    const atomicSourceCapture = await buildLayer1WithAtomicSource({
      universe: strategySourceUniverse as any,
      specs, signalDate: endDate, producerRunId: runId, observedAt: new Date().toISOString(),
      productionWeightSource: productionPolicyState?.state.evidence.evidence_owner?.weight_source,
      options: {
        targetSize: screenerPolicy.sizing.candidatePoolSize,
        coarseMlQueueSize: coarseQueueSize,
        regime: vetoRegime,
        evidenceMode: monthlyRevenue.evidenceMode,
        strategyWeights: evaluationStrategyWeights,
        productionStrategyWeights: runtimeStrategyRoutingWeights,
        performanceWeightOwner: runtimeStrategyPerformanceWeightOwner,
        strategyPortfolioMetrics: strategyPortfolioMetrics.metrics,
        strategyPortfolioMetricSource: strategyPortfolioMetrics.telemetry.source,
        strategySimilarityGraphEvidence: strategySimilarityEvidence.evidence,
        runtimeTeacherEvidence: runtimeTeacherEvidence.labels,
        previousSlateSymbols: previousL15Slate.symbols,
        promotedRouteCalibration,
      },
    })
    const layer1BreadthPlan = atomicSourceCapture.plan
    atomicShadowSource = atomicSourceCapture.source
    strategySelectionPlan = layer1BreadthPlan.selection
    layer1BreadthPool = layer1BreadthPlan.breadthPool as ScoredCandidate[]
    layer2CoarseQueueSeed = layer1BreadthPlan.coarseQueue as ScoredCandidate[]
    layer1AdaptiveTargetSize = Number(layer1BreadthPlan.telemetry.adaptive_target_size ?? layer1BreadthPlan.telemetry.target_size ?? screenerPolicy.sizing.candidatePoolSize)
    overlayEligibleSymbols = new Set(layer1BreadthPool.map((candidate) => String(candidate.symbol || '').trim()).filter(Boolean))
    const strategyRegistryChecksum = await sha256Text(JSON.stringify(strategyRegistryFingerprintPayload(specs)))
    const builtSelectionEvidence = buildSelectionEvidenceV4({
      signalDate: endDate,
      producerRunId: runId,
      candidates: layer1BreadthPlan.l0Annotated as any[],
      specs,
      strategyRegistryChecksum,
    })
    selectionEvidence = {
      ...builtSelectionEvidence,
      strategyRegistryChecksum,
      labelerVersion: String(layer1BreadthPlan.telemetry.strategy_labeler_version ?? ''),
    }
    if (!selectionEvidence.labelerVersion) throw new Error('strategy_label_matrix_labeler_version_missing')
    strategySelectionTelemetry = {
      version: layer1BreadthPlan.version,
      candidate_pool_version: strategySelectionPlan.version,
      spec_source: source,
      strategy_registry_row_count: registryRowCount,
      strategy_registry_active_count: activeCount,
      strategy_serving_active_count: specs.filter(spec => spec.status === 'active').length,
      strategy_registry_runtime_count: specs.length,
      // Only when trading:config.regimePolicy departs from the defaults, so default runs keep their telemetry shape.
      ...(l1Veto || regimePolicy?.strategySupportedRegimes ? {
        l1_regime_veto: {
          hmm_family: currentRegime,
          veto_regime: vetoRegime,
          confirm_sessions: vetoConfirmSessions,
          history: l1Veto?.history ?? 'not_read',
          supported_regime_overrides: Object.keys(regimePolicy?.strategySupportedRegimes ?? {}).length,
        },
      } : {}),
      capacity: strategySelectionPlan.capacity,
      telemetry: strategySelectionPlan.telemetry,
      layer1_telemetry: layer1BreadthPlan.telemetry,
      source_universe_count: strategySourceUniverse.length,
      layer1_breadth_count: layer1BreadthPool.length,
      layer2_coarse_queue_seed_count: layer2CoarseQueueSeed.length,
      selection_order: layer1BreadthPlan.telemetry.selection_order,
      strategy_labeler_version: layer1BreadthPlan.telemetry.strategy_labeler_version ?? null,
      finlab_portfolio_intelligence_version: layer1BreadthPlan.telemetry.finlab_portfolio_intelligence_version ?? null,
      l15_router_version: layer1BreadthPlan.telemetry.l15_router_version ?? null,
      l15_router_selection_order: layer1BreadthPlan.telemetry.l15_router_selection_order ?? null,
      l15_router_ml_slate_count: layer1BreadthPlan.telemetry.l15_router_ml_slate_count ?? null,
      l15_router_observe_only_count: layer1BreadthPlan.telemetry.l15_router_observe_only_count ?? null,
      l15_router_capacity_overflow_count: layer1BreadthPlan.telemetry.l15_router_capacity_overflow_count ?? null,
      l15_router_slate_selection_policy: layer1BreadthPlan.telemetry.l15_router_slate_selection_policy ?? null,
      l15_soft_capacity_baseline: layer1BreadthPlan.telemetry.soft_capacity_baseline ?? null,
      l15_adaptive_target_size: layer1BreadthPlan.telemetry.adaptive_target_size ?? null,
      l15_adaptive_capacity_max: layer1BreadthPlan.telemetry.adaptive_capacity_max ?? null,
      l15_adaptive_capacity_policy: layer1BreadthPlan.telemetry.adaptive_capacity_policy ?? null,
      l15_adaptive_capacity_reason: layer1BreadthPlan.telemetry.adaptive_capacity_reason ?? null,
      l15_adaptive_capacity_eligible_count: layer1BreadthPlan.telemetry.adaptive_capacity_eligible_count ?? null,
      l15_adaptive_target_size_before_dynamic_quota: layer1BreadthPlan.telemetry.adaptive_target_size_before_dynamic_quota ?? null,
      l15_dynamic_effective_quota_policy: layer1BreadthPlan.telemetry.dynamic_effective_quota_policy ?? null,
      l15_dynamic_effective_quota_total: layer1BreadthPlan.telemetry.dynamic_effective_quota_total ?? null,
      l15_dynamic_effective_quota_by_strategy: layer1BreadthPlan.telemetry.dynamic_effective_quota_by_strategy ?? null,
      l15_adaptive_strategy_policy_version: layer1BreadthPlan.telemetry.adaptive_strategy_policy_version ?? null,
      l15_adaptive_pool_quota_by_strategy: layer1BreadthPlan.telemetry.adaptive_pool_quota_by_strategy ?? null,
      l15_adaptive_cost_budget_by_strategy: layer1BreadthPlan.telemetry.adaptive_cost_budget_by_strategy ?? null,
      l15_adaptive_max_ml_share_by_strategy: layer1BreadthPlan.telemetry.adaptive_max_ml_share_by_strategy ?? null,
      l15_static_pool_quota_by_strategy: layer1BreadthPlan.telemetry.static_pool_quota_by_strategy ?? null,
      l15_static_cost_budget_by_strategy: layer1BreadthPlan.telemetry.static_cost_budget_by_strategy ?? null,
      l15_static_max_ml_share_by_strategy: layer1BreadthPlan.telemetry.static_max_ml_share_by_strategy ?? null,
      strategy_matrix_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_candidate_count ?? null,
      strategy_matrix_strategy_count: layer1BreadthPlan.telemetry.strategy_matrix_strategy_count ?? null,
      strategy_matrix_cell_count: layer1BreadthPlan.telemetry.strategy_matrix_cell_count ?? null,
      strategy_matrix_expected_cell_count: layer1BreadthPlan.telemetry.strategy_matrix_expected_cell_count ?? null,
      strategy_matrix_coverage_ratio: layer1BreadthPlan.telemetry.strategy_matrix_coverage_ratio ?? null,
      strategy_matrix_matched_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_matched_candidate_count ?? null,
      strategy_matrix_active_labeled_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_active_labeled_candidate_count ?? null,
      min_route_score: layer1BreadthPlan.telemetry.min_route_score ?? null,
      min_route_score_source: layer1BreadthPlan.telemetry.min_route_score_source ?? null,
      route_score_distribution: layer1BreadthPlan.telemetry.route_score_distribution ?? null,
      route_score_above_floor_count: layer1BreadthPlan.telemetry.route_score_above_floor_count ?? null,
      route_score_below_floor_count: layer1BreadthPlan.telemetry.route_score_below_floor_count ?? null,
      route_gate_authority: layer1BreadthPlan.telemetry.route_gate_authority ?? null,
      route_veto_applied: layer1BreadthPlan.telemetry.route_veto_applied ?? null,
      route_veto_candidate_count: layer1BreadthPlan.telemetry.route_veto_candidate_count ?? null,
      route_priority_only_candidate_count: layer1BreadthPlan.telemetry.route_priority_only_candidate_count ?? null,
      previous_l15_slate_date: previousL15Slate.date,
      previous_l15_slate_run_id: previousL15Slate.runId,
      previous_l15_slate_load_error: previousL15SlateLoad.error,
      strategy_oof_return_strategy_count: Object.keys(strategyOofReturns).length,
      strategy_oof_return_load_error: strategyOofLoad.error,
      promoted_route_calibration_run_id: promotedRouteCalibration?.runId ?? null,
      promoted_route_calibration_load_error: promotedRouteCalibrationLoad.error,
      effective_strategy_weight_source: runtimeStrategyWeightResolution.source,
      strategy_production_policy_routing_weights: runtimeStrategyRoutingWeights,
      strategy_performance_weight_owner: runtimeStrategyPerformanceWeightOwner,
      positive_allocation_strategy_count: Object.values(runtimeStrategyAllocationWeights)
        .filter((weight) => weight > 0).length,
      evaluation_strategy_count: Object.keys(evaluationStrategyWeights).length,
      strategy_production_policy_abstained: runtimeStrategyWeightResolution.abstained,
      strategy_production_policy_id: productionPolicyState?.state.policy_id ?? null,
      strategy_production_policy_version: productionPolicyState?.state.version ?? null,
      strategy_production_policy_knowledge_cutoff_date: productionPolicyState?.state.knowledge_cutoff_date ?? null,
      strategy_production_policy_checksum: productionPolicyState?.checksum ?? null,
      strategy_production_policy_quarantined_strategy_ids: productionPolicyState?.state.quarantined_strategy_ids ?? [],
      strategy_production_policy_load_error: productionPolicyLoad.error,
      previous_l15_slate_count: layer1BreadthPlan.telemetry.previous_slate_count ?? null,
      l15_temporal_intersection_count: layer1BreadthPlan.telemetry.temporal_intersection_count ?? null,
      l15_temporal_jaccard: layer1BreadthPlan.telemetry.temporal_jaccard ?? null,
      l15_previous_list_recall: layer1BreadthPlan.telemetry.previous_list_recall ?? null,
      l15_fresh_share: layer1BreadthPlan.telemetry.fresh_share ?? null,
      teacher_label_available_count: layer1BreadthPlan.telemetry.teacher_label_available_count ?? null,
      teacher_label_missing_count: layer1BreadthPlan.telemetry.teacher_label_missing_count ?? null,
      teacher_label_contract: layer1BreadthPlan.telemetry.teacher_label_contract ?? null,
      runtime_teacher_evidence_policy: layer1BreadthPlan.telemetry.runtime_teacher_evidence_policy ?? null,
      runtime_teacher_evidence_available_count: layer1BreadthPlan.telemetry.runtime_teacher_evidence_available_count ?? null,
      runtime_teacher_evidence_missing_count: layer1BreadthPlan.telemetry.runtime_teacher_evidence_missing_count ?? null,
      runtime_teacher_evidence: runtimeTeacherEvidence.telemetry,
      strategy_metric_status_counts: layer1BreadthPlan.telemetry.strategy_metric_status_counts ?? null,
      strategy_metric_ready_count: layer1BreadthPlan.telemetry.strategy_metric_ready_count ?? null,
      strategy_metric_no_evidence_count: layer1BreadthPlan.telemetry.strategy_metric_no_evidence_count ?? null,
      strategy_similarity_evidence_status: strategySimilarityEvidence.status,
      strategy_similarity_evidence_source: layer1BreadthPlan.telemetry.strategy_similarity_evidence_source ?? null,
      strategy_similarity_algorithm_owner: layer1BreadthPlan.telemetry.strategy_similarity_algorithm_owner ?? null,
      strategy_similarity_medoid_algorithm: layer1BreadthPlan.telemetry.strategy_similarity_medoid_algorithm ?? null,
      strategy_similarity_blocked_reason: strategySimilarityEvidence.error ?? layer1BreadthPlan.telemetry.strategy_similarity_blocked_reason ?? null,
      strategy_similarity_payload_strategy_count: strategySimilarityEvidence.payload_strategy_count,
      strategy_similarity_artifact_id: strategySimilarityEvidence.artifact_id ?? null,
      strategy_portfolio_metrics: strategyPortfolioMetrics.telemetry,
      pool_status: strategySelectionPlan.pools.map((pool: any) => ({
        strategy_id: pool.strategy_id,
        status: pool.status,
        daily_match_status: pool.daily_match_status,
        strict_match_count: pool.strict_match_count,
        near_match_count: pool.near_match_count,
        quota: pool.quota,
        static_quota: pool.static_quota,
        cost_budget: pool.cost_budget,
        static_cost_budget: pool.static_cost_budget,
        max_ml_share: pool.max_ml_share,
        static_max_ml_share: pool.static_max_ml_share,
        adaptive_policy: pool.adaptive_policy,
        candidates: pool.candidates.length,
        regime_scope: pool.regime_scope,
        missing_evidence: pool.missing_evidence,
      })),
    }
    debugLog.push(
      `[Step 2c] layer1_breadth=${layer1BreadthPlan.version} source=${source} ` +
      `source_universe=${strategySourceUniverse.length} layer1=${layer1BreadthPool.length}/${layer1AdaptiveTargetSize} baseline=${screenerPolicy.sizing.candidatePoolSize} ` +
      `coarse_seed=${layer2CoarseQueueSeed.length} keep_ratio=${screenerPolicy.sizing.coarseMlKeepRatio} core_ml=${maxCandidates} ` +
      `research_only=${strategySelectionPlan.researchOnlyQueue.length} overflow=${strategySelectionPlan.telemetry.overflow_count} ` +
      `cap=${strategySelectionPlan.capacity.mlQueueCap}/${strategySelectionPlan.capacity.totalCap} mode=${strategySelectionPlan.capacity.mode} ` +
      `l125_metrics=${strategyPortfolioMetrics.telemetry.status}:${strategyPortfolioMetrics.telemetry.metric_count} ` +
      `l125_similarity=${strategySimilarityEvidence.status}:${layer1BreadthPlan.telemetry.strategy_similarity_evidence_source ?? 'unknown'}`,
    )
    layer1BreadthPool.forEach((candidate, index) => {
      const isObserveTopUp = String((candidate as any).strategy_pool_fallback_source ?? '') === 'raw_signal_top_up'
      pushFunnelItem(funnelItems, {
        symbol: candidate.symbol,
        name: candidate.name,
        stage: 'layer1_strategy_breadth_gate',
        decision: isObserveTopUp ? 'observe' : 'pass',
        reasonCode: String((candidate as any).strategy_pool_reason ?? 'strategy_breadth_seed'),
        scoreAfter: candidate.score,
        rank: index + 1,
        evidence: {
          strategy_ids: (candidate as any).strategy_pool_ids ?? [],
          strategy_family_ids: (candidate as any).strategy_family_ids ?? [],
          strategy_variant_ids: (candidate as any).strategy_variant_ids ?? [],
          strategy_owner_types: (candidate as any).strategy_owner_types ?? [],
          research_strategy_ids: (candidate as any).research_strategy_ids ?? [],
          strategy_pool_fallback_source: (candidate as any).strategy_pool_fallback_source ?? null,
          strategy_pool_score: (candidate as any).strategy_pool_score ?? null,
          strategy_labeler_version: (candidate as any).strategy_labeler_version ?? null,
          finlab_portfolio_intelligence_version: layer1BreadthPlan.telemetry.finlab_portfolio_intelligence_version ?? null,
          strategy_router_version: (candidate as any).strategy_router_version ?? null,
          l15_router_slate_selection_policy: layer1BreadthPlan.telemetry.l15_router_slate_selection_policy ?? null,
          strategy_router_score: (candidate as any).strategy_router_score ?? null,
          strategy_router_decision: (candidate as any).strategy_router_decision ?? null,
          strategy_router_reason: (candidate as any).strategy_router_reason ?? null,
          strategy_router_components: (candidate as any).strategy_router_components ?? null,
          l15_route_contrast: (candidate as any).l15_route_contrast ?? null,
          strategy_portfolio_metric_source: strategyPortfolioMetrics.telemetry.source,
          strategy_portfolio_metric_status: strategyPortfolioMetrics.telemetry.status,
          strategy_portfolio_metric_count: strategyPortfolioMetrics.telemetry.metric_count,
          strategy_portfolio_backtest_metric_count: strategyPortfolioMetrics.telemetry.backtest_metric_count ?? null,
          strategy_portfolio_backtest_result_row_count: strategyPortfolioMetrics.telemetry.backtest_result_row_count ?? null,
          strategy_matrix_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_candidate_count ?? null,
          strategy_matrix_strategy_count: layer1BreadthPlan.telemetry.strategy_matrix_strategy_count ?? null,
          strategy_matrix_cell_count: layer1BreadthPlan.telemetry.strategy_matrix_cell_count ?? null,
          strategy_matrix_expected_cell_count: layer1BreadthPlan.telemetry.strategy_matrix_expected_cell_count ?? null,
          strategy_matrix_coverage_ratio: layer1BreadthPlan.telemetry.strategy_matrix_coverage_ratio ?? null,
          strategy_matrix_matched_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_matched_candidate_count ?? null,
          strategy_matrix_active_labeled_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_active_labeled_candidate_count ?? null,
          min_route_score: layer1BreadthPlan.telemetry.min_route_score ?? null,
          min_route_score_source: layer1BreadthPlan.telemetry.min_route_score_source ?? null,
          route_score_distribution: layer1BreadthPlan.telemetry.route_score_distribution ?? null,
          route_score_above_floor_count: layer1BreadthPlan.telemetry.route_score_above_floor_count ?? null,
          route_score_below_floor_count: layer1BreadthPlan.telemetry.route_score_below_floor_count ?? null,
          route_gate_authority: layer1BreadthPlan.telemetry.route_gate_authority ?? null,
          route_veto_applied: layer1BreadthPlan.telemetry.route_veto_applied ?? null,
          route_veto_candidate_count: layer1BreadthPlan.telemetry.route_veto_candidate_count ?? null,
          route_priority_only_candidate_count: layer1BreadthPlan.telemetry.route_priority_only_candidate_count ?? null,
          teacher_label_available_count: layer1BreadthPlan.telemetry.teacher_label_available_count ?? null,
          teacher_label_missing_count: layer1BreadthPlan.telemetry.teacher_label_missing_count ?? null,
          strategy_metric_status_counts: layer1BreadthPlan.telemetry.strategy_metric_status_counts ?? null,
          strategy_similarity_evidence_status: strategySimilarityEvidence.status,
          strategy_similarity_evidence_source: layer1BreadthPlan.telemetry.strategy_similarity_evidence_source ?? null,
          strategy_similarity_algorithm_owner: layer1BreadthPlan.telemetry.strategy_similarity_algorithm_owner ?? null,
          strategy_similarity_medoid_algorithm: layer1BreadthPlan.telemetry.strategy_similarity_medoid_algorithm ?? null,
          strategy_similarity_blocked_reason: strategySimilarityEvidence.error ?? layer1BreadthPlan.telemetry.strategy_similarity_blocked_reason ?? null,
          candidate_route_score: (candidate as any).candidate_route_score ?? null,
          ml_slate_eligibility: (candidate as any).ml_slate_eligibility ?? null,
          family_exposure: (candidate as any).family_exposure ?? null,
          diversity_contribution: (candidate as any).diversity_contribution ?? null,
          risk_adjusted_affinity: (candidate as any).risk_adjusted_affinity ?? null,
          uncertainty: (candidate as any).uncertainty ?? null,
          runtime_teacher_evidence: (candidate as any).runtime_teacher_evidence ?? null,
          runtime_teacher_evidence_source: (candidate as any).runtime_teacher_evidence_source ?? null,
          ml_teacher_labels: (candidate as any).ml_teacher_labels ?? null,
          strategy_affinity_vector: (candidate as any).strategy_affinity_vector ?? null,
          strategy_weak_label_vector: (candidate as any).strategy_weak_label_vector ?? null,
          strategy_hit_vector: (candidate as any).strategy_hit_vector ?? null,
          strategy_position_weight_vector: (candidate as any).strategy_position_weight_vector ?? null,
          strategy_overlap_vector: (candidate as any).strategy_overlap_vector ?? null,
          strategy_family_affinity: (candidate as any).strategy_family_affinity ?? null,
          target_size: layer1BreadthPlan.telemetry.target_size,
          soft_capacity_baseline: layer1BreadthPlan.telemetry.soft_capacity_baseline ?? null,
          adaptive_target_size: layer1BreadthPlan.telemetry.adaptive_target_size ?? null,
          adaptive_capacity_max: layer1BreadthPlan.telemetry.adaptive_capacity_max ?? null,
          adaptive_capacity_policy: layer1BreadthPlan.telemetry.adaptive_capacity_policy ?? null,
          adaptive_capacity_reason: layer1BreadthPlan.telemetry.adaptive_capacity_reason ?? null,
          adaptive_capacity_eligible_count: layer1BreadthPlan.telemetry.adaptive_capacity_eligible_count ?? null,
          adaptive_target_size_before_dynamic_quota: layer1BreadthPlan.telemetry.adaptive_target_size_before_dynamic_quota ?? null,
          dynamic_effective_quota_policy: layer1BreadthPlan.telemetry.dynamic_effective_quota_policy ?? null,
          dynamic_effective_quota_total: layer1BreadthPlan.telemetry.dynamic_effective_quota_total ?? null,
          dynamic_effective_quota_by_strategy: layer1BreadthPlan.telemetry.dynamic_effective_quota_by_strategy ?? null,
          adaptive_strategy_policy_version: layer1BreadthPlan.telemetry.adaptive_strategy_policy_version ?? null,
          adaptive_pool_quota_by_strategy: layer1BreadthPlan.telemetry.adaptive_pool_quota_by_strategy ?? null,
          adaptive_cost_budget_by_strategy: layer1BreadthPlan.telemetry.adaptive_cost_budget_by_strategy ?? null,
          adaptive_max_ml_share_by_strategy: layer1BreadthPlan.telemetry.adaptive_max_ml_share_by_strategy ?? null,
          static_pool_quota_by_strategy: layer1BreadthPlan.telemetry.static_pool_quota_by_strategy ?? null,
          static_cost_budget_by_strategy: layer1BreadthPlan.telemetry.static_cost_budget_by_strategy ?? null,
          static_max_ml_share_by_strategy: layer1BreadthPlan.telemetry.static_max_ml_share_by_strategy ?? null,
          coarse_ml_queue_size_legacy: screenerPolicy.sizing.coarseMlQueueSize,
          coarse_ml_keep_ratio: screenerPolicy.sizing.coarseMlKeepRatio,
          core_ml_shortlist_size: screenerPolicy.sizing.mlShortlistSize,
          chip_score: candidate.chip_score,
          tech_score: candidate.tech_score,
          momentum_score: candidate.momentum_score,
          raw_signals: candidate.raw_signals ?? null,
          market_segment: candidate.market_segment ?? null,
          source_universe: 'full_feature_enriched_universe',
          source_universe_count: strategySourceUniverse.length,
          selection_order: layer1BreadthPlan.telemetry.selection_order,
          layer_contract: 'L1 keeps breadth; news/PTT/heavy ML are not selection owners here',
          formal_l2_queue: !isObserveTopUp,
        },
      })
    })
    layer2CoarseQueueSeed.forEach((candidate, index) => {
      pushFunnelItem(funnelItems, {
        symbol: candidate.symbol,
        name: candidate.name,
        stage: 'l15_ml_slate_queue',
        decision: 'observe',
        reasonCode: 'ml_slate_queue_seed_from_l1_5_router',
        scoreAfter: candidate.score,
        rank: index + 1,
        evidence: {
          worker_seed_only: true,
          layer_contract: 'L1.5 router owns ML slate queue; ml-controller owns L2 TimesFM feature enrichment before L3 8ML',
          downstream_owner: 'ml-controller',
          downstream_stage: 'layer2_timesfm_enrichment',
          strategy_ids: (candidate as any).strategy_pool_ids ?? [],
          strategy_family_ids: (candidate as any).strategy_family_ids ?? [],
          strategy_variant_ids: (candidate as any).strategy_variant_ids ?? [],
          strategy_owner_types: (candidate as any).strategy_owner_types ?? [],
          research_strategy_ids: (candidate as any).research_strategy_ids ?? [],
          strategy_pool_fallback_source: (candidate as any).strategy_pool_fallback_source ?? null,
          strategy_pool_reason: (candidate as any).strategy_pool_reason ?? null,
          strategy_labeler_version: (candidate as any).strategy_labeler_version ?? null,
          finlab_portfolio_intelligence_version: layer1BreadthPlan.telemetry.finlab_portfolio_intelligence_version ?? null,
          strategy_router_version: (candidate as any).strategy_router_version ?? null,
          l15_router_slate_selection_policy: layer1BreadthPlan.telemetry.l15_router_slate_selection_policy ?? null,
          strategy_router_score: (candidate as any).strategy_router_score ?? null,
          strategy_router_decision: (candidate as any).strategy_router_decision ?? null,
          strategy_router_reason: (candidate as any).strategy_router_reason ?? null,
          strategy_router_components: (candidate as any).strategy_router_components ?? null,
          l15_route_contrast: (candidate as any).l15_route_contrast ?? null,
          strategy_portfolio_metric_source: strategyPortfolioMetrics.telemetry.source,
          strategy_portfolio_metric_status: strategyPortfolioMetrics.telemetry.status,
          strategy_portfolio_metric_count: strategyPortfolioMetrics.telemetry.metric_count,
          strategy_portfolio_backtest_metric_count: strategyPortfolioMetrics.telemetry.backtest_metric_count ?? null,
          strategy_portfolio_backtest_result_row_count: strategyPortfolioMetrics.telemetry.backtest_result_row_count ?? null,
          strategy_matrix_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_candidate_count ?? null,
          strategy_matrix_strategy_count: layer1BreadthPlan.telemetry.strategy_matrix_strategy_count ?? null,
          strategy_matrix_cell_count: layer1BreadthPlan.telemetry.strategy_matrix_cell_count ?? null,
          strategy_matrix_expected_cell_count: layer1BreadthPlan.telemetry.strategy_matrix_expected_cell_count ?? null,
          strategy_matrix_coverage_ratio: layer1BreadthPlan.telemetry.strategy_matrix_coverage_ratio ?? null,
          strategy_matrix_matched_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_matched_candidate_count ?? null,
          strategy_matrix_active_labeled_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_active_labeled_candidate_count ?? null,
          min_route_score: layer1BreadthPlan.telemetry.min_route_score ?? null,
          min_route_score_source: layer1BreadthPlan.telemetry.min_route_score_source ?? null,
          route_score_distribution: layer1BreadthPlan.telemetry.route_score_distribution ?? null,
          route_score_above_floor_count: layer1BreadthPlan.telemetry.route_score_above_floor_count ?? null,
          route_score_below_floor_count: layer1BreadthPlan.telemetry.route_score_below_floor_count ?? null,
          route_gate_authority: layer1BreadthPlan.telemetry.route_gate_authority ?? null,
          route_veto_applied: layer1BreadthPlan.telemetry.route_veto_applied ?? null,
          route_veto_candidate_count: layer1BreadthPlan.telemetry.route_veto_candidate_count ?? null,
          route_priority_only_candidate_count: layer1BreadthPlan.telemetry.route_priority_only_candidate_count ?? null,
          teacher_label_available_count: layer1BreadthPlan.telemetry.teacher_label_available_count ?? null,
          teacher_label_missing_count: layer1BreadthPlan.telemetry.teacher_label_missing_count ?? null,
          strategy_metric_status_counts: layer1BreadthPlan.telemetry.strategy_metric_status_counts ?? null,
          candidate_route_score: (candidate as any).candidate_route_score ?? null,
          ml_slate_eligibility: (candidate as any).ml_slate_eligibility ?? null,
          family_exposure: (candidate as any).family_exposure ?? null,
          diversity_contribution: (candidate as any).diversity_contribution ?? null,
          risk_adjusted_affinity: (candidate as any).risk_adjusted_affinity ?? null,
          uncertainty: (candidate as any).uncertainty ?? null,
          runtime_teacher_evidence: (candidate as any).runtime_teacher_evidence ?? null,
          runtime_teacher_evidence_source: (candidate as any).runtime_teacher_evidence_source ?? null,
          ml_teacher_labels: (candidate as any).ml_teacher_labels ?? null,
          strategy_affinity_vector: (candidate as any).strategy_affinity_vector ?? null,
          strategy_weak_label_vector: (candidate as any).strategy_weak_label_vector ?? null,
          strategy_hit_vector: (candidate as any).strategy_hit_vector ?? null,
          strategy_position_weight_vector: (candidate as any).strategy_position_weight_vector ?? null,
          strategy_overlap_vector: (candidate as any).strategy_overlap_vector ?? null,
          strategy_family_affinity: (candidate as any).strategy_family_affinity ?? null,
          raw_signals: candidate.raw_signals ?? null,
          layer1_rank: (candidate as any).strategy_pool_rank ?? index + 1,
          coarse_ml_queue_size_legacy: screenerPolicy.sizing.coarseMlQueueSize,
          coarse_ml_keep_ratio: screenerPolicy.sizing.coarseMlKeepRatio,
          core_ml_shortlist_size: screenerPolicy.sizing.mlShortlistSize,
        },
      })
    })
    const mlQueueAuditLimit = Math.min(D1_IN_CHUNK_SIZE * 2, strategySelectionPlan.mlQueue.length)
    for (const entry of strategySelectionPlan.mlQueue.slice(0, mlQueueAuditLimit)) {
      pushFunnelItem(funnelItems, {
        symbol: String(entry.symbol || ''),
        name: entry.name,
        stage: 'strategy_pool_ml_queue',
        decision: 'observe',
        reasonCode: String(entry.strategy_pool_reason ?? 'selected_by_strategy_pool'),
        scoreAfter: Number(entry.strategy_pool_score ?? entry.score ?? 0),
        rank: entry.strategy_pool_rank ?? null,
        evidence: {
          production_seed_allowed: false,
          audit_lane_only: true,
          layer_contract: 'strategy_pool_ml_queue is strategy evidence audit only; L2 production seed must come from L1.5 router slate',
          strategy_ids: entry.strategy_pool_ids ?? [],
          strategy_family_ids: entry.strategy_family_ids ?? [],
          strategy_variant_ids: entry.strategy_variant_ids ?? [],
          strategy_owner_types: entry.strategy_owner_types ?? [],
          research_strategy_ids: entry.research_strategy_ids ?? [],
          strategy_pool_fallback_source: entry.strategy_pool_fallback_source ?? null,
          strategy_pool_score: entry.strategy_pool_score ?? null,
          strategy_pool_decision: entry.strategy_pool_decision ?? null,
          strategy_labeler_version: entry.strategy_labeler_version ?? null,
          finlab_portfolio_intelligence_version: layer1BreadthPlan.telemetry.finlab_portfolio_intelligence_version ?? null,
          strategy_router_version: entry.strategy_router_version ?? null,
          l15_router_slate_selection_policy: layer1BreadthPlan.telemetry.l15_router_slate_selection_policy ?? null,
          strategy_router_score: entry.strategy_router_score ?? null,
          strategy_router_decision: entry.strategy_router_decision ?? null,
          strategy_router_reason: entry.strategy_router_reason ?? null,
          strategy_router_components: entry.strategy_router_components ?? null,
          l15_route_contrast: entry.l15_route_contrast ?? null,
          strategy_portfolio_metric_source: strategyPortfolioMetrics.telemetry.source,
          strategy_portfolio_metric_status: strategyPortfolioMetrics.telemetry.status,
          strategy_portfolio_metric_count: strategyPortfolioMetrics.telemetry.metric_count,
          strategy_portfolio_backtest_metric_count: strategyPortfolioMetrics.telemetry.backtest_metric_count ?? null,
          strategy_portfolio_backtest_result_row_count: strategyPortfolioMetrics.telemetry.backtest_result_row_count ?? null,
          strategy_matrix_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_candidate_count ?? null,
          strategy_matrix_strategy_count: layer1BreadthPlan.telemetry.strategy_matrix_strategy_count ?? null,
          strategy_matrix_cell_count: layer1BreadthPlan.telemetry.strategy_matrix_cell_count ?? null,
          strategy_matrix_expected_cell_count: layer1BreadthPlan.telemetry.strategy_matrix_expected_cell_count ?? null,
          strategy_matrix_coverage_ratio: layer1BreadthPlan.telemetry.strategy_matrix_coverage_ratio ?? null,
          strategy_matrix_matched_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_matched_candidate_count ?? null,
          strategy_matrix_active_labeled_candidate_count: layer1BreadthPlan.telemetry.strategy_matrix_active_labeled_candidate_count ?? null,
          min_route_score: layer1BreadthPlan.telemetry.min_route_score ?? null,
          min_route_score_source: layer1BreadthPlan.telemetry.min_route_score_source ?? null,
          route_score_distribution: layer1BreadthPlan.telemetry.route_score_distribution ?? null,
          route_score_above_floor_count: layer1BreadthPlan.telemetry.route_score_above_floor_count ?? null,
          route_score_below_floor_count: layer1BreadthPlan.telemetry.route_score_below_floor_count ?? null,
          route_gate_authority: layer1BreadthPlan.telemetry.route_gate_authority ?? null,
          route_veto_applied: layer1BreadthPlan.telemetry.route_veto_applied ?? null,
          route_veto_candidate_count: layer1BreadthPlan.telemetry.route_veto_candidate_count ?? null,
          route_priority_only_candidate_count: layer1BreadthPlan.telemetry.route_priority_only_candidate_count ?? null,
          teacher_label_available_count: layer1BreadthPlan.telemetry.teacher_label_available_count ?? null,
          teacher_label_missing_count: layer1BreadthPlan.telemetry.teacher_label_missing_count ?? null,
          strategy_metric_status_counts: layer1BreadthPlan.telemetry.strategy_metric_status_counts ?? null,
          candidate_route_score: entry.candidate_route_score ?? null,
          ml_slate_eligibility: entry.ml_slate_eligibility ?? null,
          family_exposure: entry.family_exposure ?? null,
          diversity_contribution: entry.diversity_contribution ?? null,
          risk_adjusted_affinity: entry.risk_adjusted_affinity ?? null,
          uncertainty: entry.uncertainty ?? null,
          runtime_teacher_evidence: entry.runtime_teacher_evidence ?? null,
          runtime_teacher_evidence_source: entry.runtime_teacher_evidence_source ?? null,
          ml_teacher_labels: entry.ml_teacher_labels ?? null,
          strategy_affinity_vector: entry.strategy_affinity_vector ?? null,
          strategy_weak_label_vector: entry.strategy_weak_label_vector ?? null,
          strategy_hit_vector: entry.strategy_hit_vector ?? null,
          strategy_position_weight_vector: entry.strategy_position_weight_vector ?? null,
          strategy_overlap_vector: entry.strategy_overlap_vector ?? null,
          strategy_family_affinity: entry.strategy_family_affinity ?? null,
          source_universe: 'post_safety_hard_filter_pre_factor_shadow',
          source_universe_count: strategySourceUniverse.length,
          market_segment: entry.market_segment ?? null,
        },
      })
    }
    const researchOnlyAuditLimit = Math.min(D1_IN_CHUNK_SIZE * 2, strategySelectionPlan.researchOnlyQueue.length)
    for (const entry of strategySelectionPlan.researchOnlyQueue.slice(0, researchOnlyAuditLimit)) {
      pushFunnelItem(funnelItems, {
        symbol: String(entry.symbol || ''),
        name: entry.name,
        stage: 'strategy_pool_research_only',
        decision: 'observe',
        reasonCode: String(entry.strategy_pool_reason ?? 'research_only_queue'),
        scoreAfter: Number(entry.strategy_pool_score ?? entry.score ?? 0),
        rank: entry.strategy_pool_rank ?? null,
        evidence: {
          strategy_ids: entry.strategy_pool_ids ?? [],
          strategy_family_ids: entry.strategy_family_ids ?? [],
          strategy_variant_ids: entry.strategy_variant_ids ?? [],
          strategy_owner_types: entry.strategy_owner_types ?? [],
          research_strategy_ids: entry.research_strategy_ids ?? [],
          strategy_pool_fallback_source: entry.strategy_pool_fallback_source ?? null,
          strategy_pool_score: entry.strategy_pool_score ?? null,
          market_segment: entry.market_segment ?? null,
          source_universe: 'post_safety_hard_filter_pre_factor_shadow',
        },
      })
    }
  } catch (e) {
    debugLog.push(`[Step 2c] layer1 breadth unavailable; strategy registry is required for clean runtime: ${String(e)}`)
    throw new Error(`strategy_registry_required_for_clean_runtime:${String(e)}`)
  }

  // Step 3: prospective PIT residual-momentum challenger.
  const atomicOverlayUniverse = atomicShadowSource?.expected_universe_symbols ?? []
  atomicOverlayCapture.record('theme_context', {
    combinedBuzz, conceptBuzzScore, conceptEvidenceBreakdown, symbolConceptTags, conceptCrowding,
  })
  // Breadth and flow diffusion are confirmation diagnostics only; production score stays unchanged.
  const sectorHeatScores: SectorHeatScore[] = []
  if (scored.length > 0) {
    const eligibleCandidates = scored
      .filter((candidate) => overlayEligibleSymbols.has(candidate.symbol))
      .map((candidate) => ({ symbol: candidate.symbol, name: candidate.name, score: candidate.score }))
    eligibleCandidates.forEach((candidate) => {
      pushFunnelItem(funnelItems, {
        symbol: candidate.symbol,
        name: candidate.name,
        stage: 'pit_residual_momentum_shadow_base',
        decision: 'observe',
        reasonCode: 'pit_residual_shadow_base_receipt',
        scoreBefore: candidate.score,
        scoreAfter: candidate.score,
        evidence: {
          applicationMode: PIT_RESIDUAL_SHADOW_APPLICATION_MODE,
          candidateSetMutationAllowed: PIT_RESIDUAL_CANDIDATE_SET_MUTATION_ALLOWED,
          decisionEffect: 'none',
          baseReceipt: true,
          baseReceiptTiming: 'post_l1_breadth_pre_residual_shadow',
        },
      })
    })
    try {
      const learningDb = requireLearningShadowDatabase(env)
      const snapshot = await loadPitResidualShadowSnapshot(
        learningDb,
        eligibleCandidates.map((candidate) => candidate.symbol),
        endDate,
      )
      const counterfactuals = buildPitResidualCounterfactuals(
        eligibleCandidates.map((candidate) => ({ symbol: candidate.symbol, score: candidate.score })),
        snapshot,
      )
      const candidateBySymbol = new Map(scored.map((candidate) => [candidate.symbol, candidate]))
      for (const row of counterfactuals) {
        const candidate = candidateBySymbol.get(row.symbol)
        if (!candidate) continue
        pushFunnelItem(funnelItems, {
          symbol: candidate.symbol,
          name: candidate.name,
          stage: 'pit_residual_momentum_shadow',
          decision: 'observe',
          reasonCode: row.rankDelta > 0
            ? 'pit_residual_shadow_rank_up'
            : row.rankDelta < 0
              ? 'pit_residual_shadow_rank_down'
              : 'pit_residual_shadow_rank_unchanged',
          scoreBefore: candidate.score,
          scoreAfter: candidate.score,
          rank: row.productionRank,
          evidence: {
            applicationMode: PIT_RESIDUAL_SHADOW_APPLICATION_MODE,
            candidateSetMutationAllowed: PIT_RESIDUAL_CANDIDATE_SET_MUTATION_ALLOWED,
            debateVisibility: PIT_RESIDUAL_DEBATE_VISIBILITY,
            decisionEffect: 'none',
            residualWeight: PIT_RESIDUAL_SHADOW_WEIGHT,
            primaryHorizonSessions: PIT_RESIDUAL_PRIMARY_HORIZON_SESSIONS,
            signalDate: row.signalDate,
            industry: row.industry,
            productionBasePercentile: row.productionBasePercentile,
            residualMomentumRank: row.residualMomentumRank,
            productionShadowScore: row.productionShadowScore,
            productionRank: row.productionRank,
            shadowRank: row.shadowRank,
            rankDelta: row.rankDelta,
            breadthRank: row.breadthRank,
            flowDiffusionRank: row.flowDiffusionRank,
            diagnosticConfirmationRank: row.diagnosticConfirmationRank,
            auxiliaryAuthority: 'diagnostic_only',
            researchBaseScore: row.researchBaseScore,
            researchShadowScore: row.researchShadowScore,
            factorContractVersion: row.factorContractVersion,
            taxonomySnapshotDate: row.taxonomySnapshotDate,
            taxonomyChecksum: row.taxonomyChecksum,
          },
        })
      }
      debugLog.push(
        `[Step 3] PIT residual 10% shadow observed on ${counterfactuals.length}/${eligibleCandidates.length}; `
        + `breadth/flow diagnostic-only; source=${snapshot.signalDate ?? 'missing'}; decision_effect=none`,
      )
    } catch (e) {
      console.warn('[Screener v2] PIT residual shadow failed (non-fatal):', e)
      debugLog.push(`[Step 3] PIT residual shadow skipped (error): ${e}`)
    }
  } else {
    debugLog.push('[Step 3] PIT residual shadow skipped (empty scored)')
  }

  // ── Step 4: 情緒面加分 ──
  // 4a. 新聞情緒（D1 查詢）
  try {
    // 批次查所有候選的近 7 天新聞情緒
    const topSymbols = [...overlayEligibleSymbols]
    { // An explicitly empty universe is a successful empty read, not a missing stage.
      const newsObservedAt = new Date().toISOString()
      // 查 stocks 表拿 stock_id
      const newsRead = await atomicOverlayCapture.partitioned('news_sentiment', topSymbols, atomicOverlayUniverse, async (symbols) => {
        const newsAgg: { symbol: string; sentiment: string; cnt: number }[] = []
        const identities = await loadCoreStockIdentitiesBySymbols(env, symbols, { requireQuerySuccess: true })
        const symbolById = new Map([...identities.values()].map((row) => [row.id, row.symbol]))
        const ids = [...symbolById.keys()]
        for (const chunk of chunkArray(ids, 400)) {
          const results = await readScreenerNewsSentiment(databaseForDataDomain(env, 'market'), chunk, endDate, newsObservedAt)
          for (const row of results) {
            const symbol = symbolById.get(Number(row.stock_id))
            if (symbol) newsAgg.push({ symbol, sentiment: row.sentiment, cnt: Number(row.cnt ?? 0) })
          }
        }

        return { rows: newsAgg, observed_at: newsObservedAt,
          missing_identity_symbols: symbols.filter(symbol => !identities.has(symbol)) }
      })
      const newsAgg = newsRead.rows
      // Wei 2026-12-05 (board#32): TW news sentiment stays fixed off (shadow-only; no KV switch).
      const newsEvents = applyFormalScreenerNewsSentiment(scored, overlayEligibleSymbols, newsAgg)
      for (const event of newsEvents) pushFunnelItem(funnelItems, event)
      const wouldDelta = newsEvents.reduce((sum, event) => sum + Number(event.evidence?.wouldApplyDelta ?? 0), 0)
      debugLog.push(`[Step 4a] news sentiment enabled=${SCREENER_NEWS_SENTIMENT_SCORE_ENABLED} candidates=${newsEvents.length}`
        + ` would_apply_delta_sum=${wouldDelta.toFixed(1)}`
        + ` would_apply_nonzero=${newsEvents.filter(event => Number(event.evidence?.wouldApplyDelta ?? 0) !== 0).length}`)
    }
  } catch (e) {
    console.warn('[Screener v2] News sentiment failed:', e)
  }

  // 4b. PTT buzz → 概念 → 個股加分
  const hotConcepts = new Set(combinedBuzz.slice(0, 10).map(b => b.concept))
  for (const event of applyScreenerBuzz(scored, overlayEligibleSymbols, {
    hotConcepts, symbolConceptTags, conceptBuzzScore, conceptCrowding, conceptEvidenceBreakdown,
  })) pushFunnelItem(funnelItems, event)

  // ── Step 5: 排序 + 過濾 + 去重 ──
  try {
    const riskObservedAt = new Date().toISOString()
    const riskRead = await atomicOverlayCapture.partitioned('external_risk', [...overlayEligibleSymbols], atomicOverlayUniverse,
      symbols => readExternalEvidenceRiskSnapshot(databaseForDataDomain(env, 'market'), endDate, symbols, riskObservedAt))
    const evidenceRisk = riskRead.overlays
    const { vetoed, penalized, events } = applyScreenerExternalRisk(
      scored, overlayEligibleSymbols, evidenceRisk, layer2CoarseQueueSeed, postL15SafetyExcludedSymbols)
    for (const event of events) pushFunnelItem(funnelItems, event)
    if (vetoed || penalized) debugLog.push(`[Step 4c] external evidence risk overlay veto=${vetoed} penalized=${penalized}`)
  } catch (e) {
    console.warn('[Screener v2] external evidence risk overlay failed:', e)
  }

  // Step 4 debug
  debugLog.push(`[Step 4] 情緒面加分完成 | PTT hot concepts: ${[...hotConcepts].join(', ')}`)
  debugLog.push(`[Step 4] Theme evidence now includes PTT/news/Anue plus runtime theme_signals when available`)
  const afterSentiment = [...scored].sort(compareScreenerCandidateScoreDesc)
  debugLog.push(`[Step 4] Top 10 (with sentiment):`)
  for (const c of afterSentiment.slice(0, 10)) {
    debugLog.push(`  ${c.symbol} ${c.name} ${c.industry} | total=${c.score.toFixed(1)} | ${c.reason}`)
  }

  scored.sort(compareScreenerCandidateScoreDesc)

  // ── P2-10: 外資淨買超天數佔比（大盤層級 risk overlay）──
  // P3-11: ATR V 轉指標
  try {
    const { rows: foreignRows, source: foreignSource } =
      await atomicOverlayCapture.read('foreign_flow', null,
        () => readScreenerForeignFlow(databaseForDataDomain(env, 'market'), endDate))

    const foreignBuyRatio = applyScreenerForeignFlow(scored, foreignRows)
    if (foreignBuyRatio !== null) {
      // < 0.4 = 外資持續賣超 → 全體候選扣分
      if (foreignBuyRatio < 0.35) {

        debugLog.push(`[Step 4d] Foreign net weak: source=${foreignSource} buy_ratio=${foreignBuyRatio.toFixed(2)} penalty=-3`)
      } else if (foreignBuyRatio > 0.65) {
        debugLog.push(`[Step 4d] Foreign net supportive: source=${foreignSource} buy_ratio=${foreignBuyRatio.toFixed(2)}`)
      } else {
        debugLog.push(`[Step 4d] Foreign net neutral: source=${foreignSource} buy_ratio=${foreignBuyRatio.toFixed(2)}`)
      }
    }
  } catch (e) {
    console.warn('[Screener v2] 外資天數佔比失敗:', e)
  }

  // ── Step 4c: 趨勢品質 + ADX + 流動性分級（D1 60 天歷史）──
  try {
    const policyPoolSymbols = [...overlayEligibleSymbols]
    { // The bridge performs no SQL for an explicitly empty symbol list.
      const histRows = await atomicOverlayCapture.partitioned('technical_history', policyPoolSymbols, atomicOverlayUniverse,
        symbols => loadMarketPriceHistoryBySymbols(env, symbols, {
          onOrBeforeDate: endDate,
          rowsPerSymbol: 65,
          requireQuerySuccess: true,
        }).then((rows) => rows.map((row) => ({
            symbol: row.symbol,
            date: row.date,
            open: Number(row.open ?? row.close ?? 0),
            high: Number(row.high ?? row.close ?? 0),
            low: Number(row.low ?? row.close ?? 0),
            close: Number(row.close ?? 0),
            volume: Number(row.volume ?? 0),
          }))))
      // Keep the bounded 65-session bridge window; indicator calculations below require at most 60 bars.
      histRows.sort((a, b) => a.symbol.localeCompare(b.symbol) || a.date.localeCompare(b.date))

      // 按 symbol 分組
      const { trendPenalty, intentPenalty, adxPenalty, liqPenalty, p10, p20 } =
        applyScreenerTechnicalOverlay(scored, histRows, policyPoolSymbols)

      debugLog.push(`[Step 4c] 趨勢品質: 距高點=${trendPenalty} intent=${intentPenalty} ADX無趨勢=${adxPenalty} 低流動性=${liqPenalty}`)
      debugLog.push(`[Step 4c] Intent adaptive: p10=${p10.toFixed(3)} p20=${p20.toFixed(3)}`)
    }
  } catch (e) {
    console.warn('[Screener v2] 趨勢品質 filter 失敗:', e)
  }

  // 5a+5b: 同產業上限
  let selectionFlagMap = new Map<string, ScreenerSelectionFlag>()
  try {
    const policyPoolSymbols = [...overlayEligibleSymbols]
    selectionFlagMap = await atomicOverlayCapture.partitioned('selection_history', policyPoolSymbols, atomicOverlayUniverse,
      symbols => loadSelectionHistoryFlags(databaseForDataDomain(env, 'market'), symbols, endDate, {
        highFreqThreshold: (sc as any).highFreq20dThreshold ?? 12,
      }))
    const highFreqPenalty = Number((sc as any).highFreqPenalty ?? 6)
    const newMoneyBonus = Number((sc as any).newMoneyBonus ?? 2)
    const { highFreqAdjusted, newMoneyAdjusted, events } = applyScreenerSelectionHistory(
      scored, selectionFlagMap, highFreqPenalty, newMoneyBonus)
    for (const event of events) pushFunnelItem(funnelItems, event)
    debugLog.push(`[Step 4e] selection diversity: high_freq_penalty=${highFreqAdjusted} new_money_bonus=${newMoneyAdjusted}`)
  } catch (e) {
    console.warn('[Screener v2] selection diversity failed:', e)
  }

  // Sector/taxonomy/correlation concentration is evidence for L4/Fusion and the
  // portfolio risk owner. It must not mutate the L1 decision universe.
  const maxPerIndustry = Number((sc as any).maxPerIndustry ?? 5)
  const selectionTargetSize = Math.max(0, Math.round(layer1AdaptiveTargetSize))
  const dynamicThemeCap = Number((sc as any).maxPerIndustryTheme ?? Math.max(3, Math.ceil(selectionTargetSize * 0.18)))
  const dynamicSubindustryCap = Number((sc as any).maxPerSubindustry ?? Math.max(2, Math.ceil(selectionTargetSize * 0.14)))
  const afterIndustryLimit = [...scored]
  const countExposure = (key: 'industry' | 'industryTheme' | 'subindustry') => {
    const counts = new Map<string, number>()
    for (const candidate of scored) {
      const value = key === 'industry'
        ? String(candidate.industry || 'unknown')
        : String((candidate as any)[key] || (candidate as any).taxonomy?.[key] || 'unknown')
      counts.set(value, (counts.get(value) ?? 0) + 1)
    }
    return Object.fromEntries([...counts.entries()].sort((a, b) => b[1] - a[1]))
  }
  const industryExposure = countExposure('industry')
  const themeExposure = countExposure('industryTheme')
  const subindustryExposure = countExposure('subindustry')
  const countAbove = (exposure: Record<string, number>, threshold: number) =>
    Object.values(exposure).filter((count) => count > threshold).length
  debugLog.push(
    `[Step 5b] concentration evidence only; candidate mutation disabled ` +
    `industry_over_${maxPerIndustry}=${countAbove(industryExposure, maxPerIndustry)} ` +
    `theme_over_${dynamicThemeCap}=${countAbove(themeExposure, dynamicThemeCap)} ` +
    `subindustry_over_${dynamicSubindustryCap}=${countAbove(subindustryExposure, dynamicSubindustryCap)}`,
  )
  // 5d: top N 截斷；strategy pool 已在 Step 2c（安全硬篩後、RRG/去重前）完成。
  let finalCandidates: ScreenerCandidate[] = []
  if (layer1BreadthPool.length > 0) {
    const layer1TargetSize = selectionTargetSize
    const selectedCandidates = materializePostOverlayStrategySeed(
      layer2CoarseQueueSeed, scored, runtimeStrategySpecs, {
        regime: runtimeStrategyRegime,
        evidenceMode: monthlyRevenue.evidenceMode,
      })
    const selectedSymbols = new Set(selectedCandidates.map(candidate => String(candidate.symbol || '').trim()))
    const topUpCandidates = afterIndustryLimit
      .filter((candidate) => {
        const symbol = String(candidate.symbol || '').trim()
        if (selectedSymbols.has(symbol)) return false
        if (passesLayer1TopUpQualityGuard && !passesLayer1TopUpQualityGuard(candidate as any)) return false
        return true
      })
      .slice(0, Math.max(0, layer1TargetSize - selectedCandidates.length))
      .map((candidate, index) => ({
        ...candidate,
        strategy_pool_decision: 'research_only_queue',
        strategy_pool_reason: 'layer1_breadth_after_overlay_top_up_observe',
        strategy_pool_rank: selectedCandidates.length + index + 1,
        strategy_pool_ids: (candidate as any).strategy_pool_ids ?? [],
        strategy_family_ids: (candidate as any).strategy_family_ids ?? [],
        strategy_variant_ids: (candidate as any).strategy_variant_ids ?? [],
        strategy_owner_types: ['observe'],
        research_strategy_ids: (candidate as any).research_strategy_ids ?? [],
        strategy_pool_fallback_source: (candidate as any).strategy_pool_fallback_source ?? 'layer1_breadth',
        strategy_watch_points: [
          ...((candidate as any).strategy_watch_points ?? []),
          'strategy_pool:layer1_breadth_after_overlay_top_up_observe',
          'strategy_pool:not_formal_l2_queue',
        ],
      }))
    topUpCandidates.slice(0, D1_IN_CHUNK_SIZE).forEach((candidate, index) => {
      pushFunnelItem(funnelItems, {
        symbol: candidate.symbol,
        name: candidate.name,
        stage: 'layer1_raw_signal_observe',
        decision: 'observe',
        reasonCode: String((candidate as any).strategy_pool_reason ?? 'raw_signal_observe'),
        scoreAfter: Number((candidate as any).score ?? 0),
        rank: index + 1,
        evidence: {
          strategy_pool_fallback_source: (candidate as any).strategy_pool_fallback_source ?? null,
          strategy_pool_decision: (candidate as any).strategy_pool_decision ?? null,
          formal_l2_queue: false,
          source_universe: 'post_diversity_universe',
        },
      })
    })
    finalCandidates = dedupeScreenerCandidatesBySymbol(
      annotateCandidatesWithStrategySpecs([
        ...(selectedCandidates as any[]),
      ] as ScreenerCandidate[], runtimeStrategySpecs, {
        evidenceMode: monthlyRevenue.evidenceMode,
      }),
    )
    strategySelectionTelemetry = {
      ...(strategySelectionTelemetry ?? {}),
      post_diversity_universe_count: afterIndustryLimit.length,
      sector_concentration_policy: 'evidence_only_no_candidate_mutation',
      layer1_breadth_count: layer1BreadthPool.length,
      coarse_queue_count: layer2CoarseQueueSeed.length,
      top_up_count: 0,
      raw_signal_observe_count: topUpCandidates.length,
      selected_after_overlay_count: selectedCandidates.length,
      l1_seed_count: selectedCandidates.length,
      l15_soft_capacity_baseline: screenerPolicy.sizing.candidatePoolSize,
      l15_adaptive_target_size: layer1TargetSize,
      core_ml_shortlist_size: maxCandidates,
    }
    debugLog.push(
      `[Step 5] layer1 breadth seed applied: selected=${selectedCandidates.length}+observe_topup=${topUpCandidates.length}/${layer1TargetSize} ` +
      `controller_l2_keep_ratio=${screenerPolicy.sizing.coarseMlKeepRatio} core_ml_target=${maxCandidates} post_diversity_universe=${afterIndustryLimit.length}`,
    )
  } else {
    finalCandidates = []
    const emptyPool = l1EmptyPoolReason(selectionEvidence?.matrix ?? null, runtimeStrategyRegime)
    strategySelectionTelemetry = {
      ...(strategySelectionTelemetry ?? {}),
      ...emptyPool,
      post_diversity_universe_count: afterIndustryLimit.length,
      sector_concentration_policy: 'evidence_only_no_candidate_mutation',
      layer1_breadth_count: 0,
      coarse_queue_count: 0,
      top_up_count: 0,
      raw_signal_observe_count: 0,
      selected_after_overlay_count: 0,
      l1_seed_count: 0,
      l15_soft_capacity_baseline: screenerPolicy.sizing.candidatePoolSize,
      l15_adaptive_target_size: selectionTargetSize,
      core_ml_shortlist_size: maxCandidates,
      layer1_breadth_blocked_reason: 'no_formal_strategy_or_observe_evidence',
    }
    debugLog.push(`[Step 5] layer1 breadth empty; blocked score-ranked L1 fallback ${selectionTargetSize} baseline=${screenerPolicy.sizing.candidatePoolSize}`)
    debugLog.push(
      `[Step 5] l1_empty_reason=${emptyPool.l1_empty_reason} regime=${emptyPool.regime_family ?? 'missing'} ` +
      `entry_decision=${emptyPool.entry_decision} in_scope_strategies=${emptyPool.in_scope_strategy_count} ` +
      `in_scope_hits=${JSON.stringify(emptyPool.in_scope_hits_by_strategy)} out_of_scope_setup_hits=${emptyPool.out_of_scope_setup_hits}`,
    )
  }
  const step5Msg = `[Step 5] ${scored.length} 檔 → 同產業≤${maxPerIndustry} → ${afterIndustryLimit.length} 檔 → top ${maxCandidates} → ${finalCandidates.length} 檔`
  debugLog.push(step5Msg)
  debugLog.push(`[Step 5] L1 seed=${finalCandidates.length}; controller L2 keep ratio=${screenerPolicy.sizing.coarseMlKeepRatio}; controller L3 target=${maxCandidates}`)

  // 被產業上限篩掉的
  const removedByIndustry = scored.filter(c => !afterIndustryLimit.includes(c)).slice(0, 10)
  if (removedByIndustry.length) {
    debugLog.push(`[Step 5b] 被同產業上限篩掉（前 10）:`)
    for (const c of removedByIndustry) {
      debugLog.push(`  ${c.symbol} ${c.name} ${c.industry} score=${c.score.toFixed(1)}`)
    }
  }

  // 被去重篩掉的
  const afterDedupSet = new Set(afterIndustryLimit.map(c => c.symbol))
  const removedByDedup = afterIndustryLimit.filter(c => !afterDedupSet.has(c.symbol))
  // 被截斷的
  const selectedAtL1 = new Set(finalCandidates.map((candidate) => String(candidate.symbol || '').trim()))
  const routeFloorRejected = afterIndustryLimit.filter(
    (candidate) => !selectedAtL1.has(String(candidate.symbol || '').trim()),
  )
  const emergingMaxCandidates = screenerPolicy.sizing.emergingResearchSize
  const emergingResearchCandidates: ScreenerCandidate[] = []
  const shouldScoreEmerging = emergingMaxCandidates > 0 && emergingResearchPrices.length > 0
  const emergingData = shouldScoreEmerging
    ? buildStockData(emergingResearchPrices, allChips)
    : { prices: new Map(), chips: new Map() } as StockDailyData
  if (shouldScoreEmerging) {
    try {
      const emergingScored: ScoredCandidate[] = []
      for (const [stockId, prices] of emergingData.prices) {
        if (prices.length < 3) continue
        if (punishedSet.has(stockId)) continue
        if (chipReconcileExcludedSet.has(stockId)) continue
        const latest = prices[prices.length - 1]
        if (latest.close < sc.minPrice || latest.close > sc.maxPrice) continue
        if (latest.Trading_Volume === 0) continue
        const chipMeta = latestChipMeta(emergingData.chips.get(stockId))
        const { base_score, chip_score, tech_score, momentum_score, score_components, reasons } = scoreMultiFactor(
          prices, emergingData.chips.get(stockId), marketReturn5d, latest.close, cfg,
        )
        const info = sectorMap[stockId]
        const taxonomy = taxonomyProfiles.get(stockId)
        const industry = taxonomyDisplay(taxonomy, industryMap.get(stockId) ?? '未分類')
        emergingScored.push({
          symbol: stockId,
          name: info?.name ?? stockId,
          sector: industry,
          score: base_score,
          reason: reasons.slice(0, 3).join(' | ') || 'emerging research watchlist',
          chip_score,
          tech_score,
          momentum_score,
          score_components,
          current_price: finiteOrNull(latest.close),
          industry,
          market_segment: 'emerging',
          taxonomy,
          strategy_watch_points: chipMeta ? [chipMeta] : ['chip_source:missing'],
        })
      }
      applyScreenerScoreCalibration(emergingScored, screenerPolicy.scoreCalibration)
      emergingResearchCandidates.push(...dedupeScreenerCandidatesBySymbol(
        annotateCandidatesWithStrategySpecs(
          emergingScored.sort(compareScreenerCandidateScoreDesc).slice(0, emergingMaxCandidates) as ScreenerCandidate[],
          runtimeStrategySpecs,
          {
            evidenceMode: monthlyRevenue.evidenceMode,
          },
        ),
      ))
      debugLog.push(`[Step 5e] emerging research lane: ${emergingResearchCandidates.length}/${emergingScored.length} top ${emergingMaxCandidates}`)
    } catch (e) {
      console.warn('[Screener v2] Emerging research lane failed:', e)
      debugLog.push(`[Step 5e] emerging research lane skipped (error): ${e}`)
    }
  } else {
    debugLog.push('[Step 5e] emerging research lane retired; skipped')
  }
  if (routeFloorRejected.length) {
    debugLog.push('[Step 5d] route-floor rejected evidence: ' + routeFloorRejected.length + '; first 10')
    for (const c of routeFloorRejected.slice(0, 10)) {
      debugLog.push(`  ${c.symbol} ${c.name} ${c.industry} score=${c.score.toFixed(1)}`)
    }
  }

  // ── Step 6: 資料品質（DelistingMonitor）──
  let delistingMonitorMaxSessions = DELISTING_MONITOR_DEFAULT_MAX_SESSIONS
  try {
    const candSymbols = finalCandidates.map(c => c.symbol)
    { // Preserve an explicit no-hit day without inventing missing market rows.
      const recentRead = await atomicOverlayCapture.partitioned('recent_sessions', candSymbols, atomicOverlayUniverse, async (symbols) => {
        const identities = await loadCoreStockIdentitiesBySymbols(env, symbols, { requireQuerySuccess: true })
        const symbolById = new Map([...identities.values()].map((row) => [row.id, row.symbol]))
        const recentCountBySymbol = new Map(symbols.map((symbol) => [symbol, 0]))
        const ids = [...symbolById.keys()]
        for (const chunk of chunkArray(ids, D1_IN_CHUNK_SIZE)) {
          const ph = chunk.map(() => '?').join(',')
          const response = await databaseForDataDomain(env, 'market').prepare(`
            SELECT stock_id, COUNT(date) AS days_count
              FROM stock_prices
             WHERE stock_id IN (${ph}) AND date >= date(?, '-7 days') AND date <= ?
             GROUP BY stock_id
          `).bind(...chunk, endDate, endDate).all<{ stock_id: number; days_count: number }>()
          if (!response.success || !Array.isArray(response.results)) throw new Error('recent_sessions_query_failed')
          for (const row of response.results) {
            const symbol = symbolById.get(Number(row.stock_id))
            if (symbol) recentCountBySymbol.set(symbol, Number(row.days_count ?? 0))
          }
        }
        return { rows: [...recentCountBySymbol].map(([symbol, days_count]) => ({ symbol, days_count })),
          missing_identity_symbols: symbols.filter(symbol => !identities.has(symbol)) }
      })
      const recentRows = recentRead.rows
      delistingMonitorMaxSessions = await resolveDelistingMonitorThreshold(env, endDate, sc, debugLog)
      const { removed, events } = applyScreenerRecentSessionSafety(finalCandidates, recentRows, postL15SafetyExcludedSymbols, delistingMonitorMaxSessions)
      for (const event of events) pushFunnelItem(funnelItems, event)
      if (removed.length) debugLog.push(`[Step 6] DelistingMonitor removed ${removed.map(c => c.symbol).join(', ')}`)
    }
  } catch (e) {
    console.warn('[Screener v2] DelistingMonitor failed:', e)
  }

  // Capture this stage separately; Core materialization applies another real
  // sector bonus, so canonical sealing must happen AFTER its inputs are read.
  const atomicPostOverlayFinalSeed = structuredClone(finalCandidates)

  // Empty compatibility field for frozen screener packets; provider is retired.
  const breeze2ScreenerContext = new Map<string, any>()

  debugLog.push(`[Final] candidates=${finalCandidates.length}`)
  const canonicalL15BySymbol = new Map(
    layer2CoarseQueueSeed.map((candidate, routeIndex) => [
      String(candidate.symbol),
      { candidate, rank: routeIndex + 1 },
    ] as const),
  )
  assertCanonicalL15SeedIdentity({
    routeSymbols: canonicalL15BySymbol.keys(),
    finalSymbols: finalCandidates.map((candidate) => candidate.symbol),
    safetyExcludedSymbols: postL15SafetyExcludedSymbols,
  })
  finalCandidates.forEach((c, index) => {
    const sc = c as any
    const routeOwner = canonicalL15BySymbol.get(String(c.symbol))
    if (!routeOwner) throw new Error(`l15_canonical_route_missing:${c.symbol}`)
    const routeCandidate = routeOwner.candidate as any
    const flag = selectionFlagMap.get(c.symbol)
    const layer1Telemetry = ((strategySelectionTelemetry as any)?.layer1_telemetry ?? {}) as Record<string, any>
    const mergeItem = buildScreenerL1MergeItem(sc, routeCandidate, index + 1)
    const l1CandidateSeedEvidence = {
      ...mergeItem.evidence,
      semantic_stage: 'l1_candidate_seed_after_overlay',
      legacy_alias_stage: 'final_selection',
      chip_score: sc.chip_score,
      tech_score: sc.tech_score,
      momentum_score: sc.momentum_score,
      highFreq: flag?.highFreq ?? false,
      newMoney: flag?.newMoney ?? false,
      freq20d: flag?.freq20d ?? 0,
      strategy_tags: sc.strategy_tags ?? [],
      strategy_pool_ids: sc.strategy_pool_ids ?? [],
      strategy_family_ids: sc.strategy_family_ids ?? [],
      strategy_variant_ids: sc.strategy_variant_ids ?? [],
      strategy_owner_types: sc.strategy_owner_types ?? [],
      research_strategy_ids: sc.research_strategy_ids ?? [],
      strategy_pool_fallback_source: sc.strategy_pool_fallback_source ?? null,
      strategy_pool_score: sc.strategy_pool_score ?? null,
      strategy_labeler_version: sc.strategy_labeler_version ?? null,
      finlab_portfolio_intelligence_version: FINLAB_PORTFOLIO_INTELLIGENCE_VERSION,
      strategy_router_version: routeCandidate.strategy_router_version ?? null,
      strategy_router_score: routeCandidate.strategy_router_score ?? null,
      strategy_router_decision: routeCandidate.strategy_router_decision ?? null,
      strategy_router_reason: routeCandidate.strategy_router_reason ?? null,
      strategy_router_components: routeCandidate.strategy_router_components ?? null,
      candidate_route_score: routeCandidate.candidate_route_score ?? null,
      ml_slate_eligibility: routeCandidate.ml_slate_eligibility ?? null,
      family_exposure: routeCandidate.family_exposure ?? null,
      diversity_contribution: routeCandidate.diversity_contribution ?? null,
      risk_adjusted_affinity: routeCandidate.risk_adjusted_affinity ?? null,
      uncertainty: routeCandidate.uncertainty ?? null,
      runtime_teacher_evidence: routeCandidate.runtime_teacher_evidence ?? null,
      runtime_teacher_evidence_source: routeCandidate.runtime_teacher_evidence_source ?? null,
      ml_teacher_labels: routeCandidate.ml_teacher_labels ?? null,
      strategy_affinity_vector: routeCandidate.strategy_affinity_vector ?? null,
      strategy_weak_label_vector: routeCandidate.strategy_weak_label_vector ?? null,
      strategy_hit_vector: routeCandidate.strategy_hit_vector ?? null,
      strategy_position_weight_vector: routeCandidate.strategy_position_weight_vector ?? null,
      strategy_overlap_vector: routeCandidate.strategy_overlap_vector ?? null,
      strategy_family_affinity: routeCandidate.strategy_family_affinity ?? null,
      l15_route_rank: routeOwner.rank,
      strategy_matrix_candidate_count: layer1Telemetry.strategy_matrix_candidate_count ?? null,
      strategy_matrix_strategy_count: layer1Telemetry.strategy_matrix_strategy_count ?? null,
      strategy_matrix_cell_count: layer1Telemetry.strategy_matrix_cell_count ?? null,
      strategy_matrix_expected_cell_count: layer1Telemetry.strategy_matrix_expected_cell_count ?? null,
      strategy_matrix_coverage_ratio: layer1Telemetry.strategy_matrix_coverage_ratio ?? null,
      strategy_matrix_matched_candidate_count: layer1Telemetry.strategy_matrix_matched_candidate_count ?? null,
      strategy_matrix_active_labeled_candidate_count: layer1Telemetry.strategy_matrix_active_labeled_candidate_count ?? null,
      l1_breadth_seed_size: finalCandidates.length,
      soft_capacity_baseline: layer1Telemetry.soft_capacity_baseline ?? screenerPolicy.sizing.candidatePoolSize,
      adaptive_target_size: layer1Telemetry.adaptive_target_size ?? layer1AdaptiveTargetSize,
      adaptive_capacity_max: layer1Telemetry.adaptive_capacity_max ?? null,
      adaptive_capacity_policy: layer1Telemetry.adaptive_capacity_policy ?? null,
      adaptive_capacity_reason: layer1Telemetry.adaptive_capacity_reason ?? null,
      adaptive_capacity_eligible_count: layer1Telemetry.adaptive_capacity_eligible_count ?? null,
      adaptive_target_size_before_dynamic_quota: layer1Telemetry.adaptive_target_size_before_dynamic_quota ?? null,
      dynamic_effective_quota_policy: layer1Telemetry.dynamic_effective_quota_policy ?? null,
      dynamic_effective_quota_total: layer1Telemetry.dynamic_effective_quota_total ?? null,
      dynamic_effective_quota_by_strategy: layer1Telemetry.dynamic_effective_quota_by_strategy ?? null,
      adaptive_strategy_policy_version: layer1Telemetry.adaptive_strategy_policy_version ?? null,
      adaptive_pool_quota_by_strategy: layer1Telemetry.adaptive_pool_quota_by_strategy ?? null,
      adaptive_cost_budget_by_strategy: layer1Telemetry.adaptive_cost_budget_by_strategy ?? null,
      adaptive_max_ml_share_by_strategy: layer1Telemetry.adaptive_max_ml_share_by_strategy ?? null,
      static_pool_quota_by_strategy: layer1Telemetry.static_pool_quota_by_strategy ?? null,
      static_cost_budget_by_strategy: layer1Telemetry.static_cost_budget_by_strategy ?? null,
      static_max_ml_share_by_strategy: layer1Telemetry.static_max_ml_share_by_strategy ?? null,
      layer2_owner: 'ml-controller',
      layer2_coarse_queue_size_legacy: coarseQueueSize,
      layer2_coarse_keep_ratio: screenerPolicy.sizing.coarseMlKeepRatio,
      layer3_core_ml_target_size: maxCandidates,
    }
    pushFunnelItem(funnelItems, {
      ...mergeItem,
      evidence: l1CandidateSeedEvidence,
    })
    pushFunnelItem(funnelItems, {
      symbol: c.symbol,
      name: c.name,
      stage: 'final_selection',
      decision: 'observe',
      reasonCode: 'selected_for_l1_breadth_seed',
      scoreAfter: Number(sc.score ?? 0),
      rank: index + 1,
      evidence: {
        ...l1CandidateSeedEvidence,
        deprecated_stage_name: true,
        semantic_stage: 'l1_candidate_seed_after_overlay',
      },
    })
  })

  // ── DB 寫入 ──
  try {
    await updateScreenerWatchlist(databaseForDataDomain(env, 'core'), finalCandidates, tpexSymbolSet,
      (symbol) => Boolean(taxonomyProfiles.get(symbol)?.industry || industryMap.get(symbol)))
  } catch (e) {
    console.error('[Screener v2] Watchlist update failed:', e)
    if (isPgRetryableLockError(e)) throw e // PG lock timeout after retries: never continue with yesterday's watchlist
  }

  // ── #15 Selection frequency tag (dannyquant_tw 啟發, 2026-04-21) ──────────
  // Query 前 20 天 / 30 天的 screener selection history 並為本日候選算兩個 flag:
  //   high_freq: 20d count ??12
  //   new_money: 30d count = 0 (今天首次出現)
  // Forward-only: deploy 日起累積，20d 後 high_freq 才成熟、30d 後 new_money 有信度
  debugLog.push('[Step 4e] selection history flags reused from candidate-pool superset; no final refresh query')

  // ── #16 Sector leader correlation bonus (2026-04-21, dannyquant_tw 啟發) ──
  // sectorLeaderBonus(symbol, sector) ??bonus points if avg 60d corr > threshold.
  // 連動族群 leaders 的候選 = 跟 ETF/基金 flow 同向，加分反映此 edge。
  // Fire-and-forget: table 缺或運算失敗皆 0 bonus 不擋主流程。
  const sectorBonusMap = new Map<string, { bonus: number; avgCorr: number | null }>()
  try {
    const { readSectorLeaderBonusSnapshot } = await import('./sectorCorrelationSource')
    const bonusPoints = sc.sectorLeaderBonusPoints ?? 5
    const corrThreshold = sc.sectorLeaderCorrThreshold ?? 0.7
    const bonusCandidates = atomicShadowSource?.inputs.universe.map(candidate => ({
      symbol: candidate.symbol, sector: taxonomyProfiles.get(candidate.symbol)?.industry ?? null,
    })) ?? finalCandidates.map(candidate => ({ symbol: candidate.symbol, sector: taxonomyProfiles.get(candidate.symbol)?.industry ?? null }))
    const bonusSnapshot = await atomicOverlayCapture.read('sector_bonus', bonusCandidates.map(row => row.symbol),
      () => readSectorLeaderBonusSnapshot(env, {
        signalDate: endDate, observedAt: new Date().toISOString(), candidates: bonusCandidates,
        fullIndustryUniverse: taxonomyUniverse.map(symbol => ({ symbol, sector: taxonomyProfiles.get(symbol)?.industry ?? null })),
        corrThreshold, bonusPoints,
      }))
    const finalSymbols = new Set(finalCandidates.map(candidate => candidate.symbol))
    const bulkBonus = new Map([...bonusSnapshot.output].filter(([symbol]) => finalSymbols.has(symbol)))
    for (const [symbol, value] of bulkBonus) {
      sectorBonusMap.set(symbol, { bonus: value.bonus, avgCorr: value.avgCorr })
    }
    const matched = [...sectorBonusMap.values()].filter(b => b.bonus > 0).length
    debugLog.push(`[Step 4d] sector leader bonus batch: ${matched}/${finalCandidates.length} corr>${corrThreshold} (+${bonusPoints})`)
  } catch (e) {
    console.warn('[Screener v2] #16 sector bonus failed (table missing or cold start):', e)
  }

  // Screener 只負責 seed chip/tech/price；ML-enriched recommendations 由 ml-controller 擁有。
  let themeRuntimeTelemetry: Record<string, unknown> = { status: 'not_started' }
  const atomicCoreSeedReceipts: unknown[] = []
  const coreSourceCandidates = atomicShadowSource?.inputs.universe ?? finalCandidates
  const coreSeedContext: ScreenerCoreSeedContext = {
    prices: new Map(coreSourceCandidates.map(({ symbol }) => {
      const prices = data.prices.get(symbol)
      return [symbol, prices?.length ? prices[prices.length - 1].close : null]
    })),
    selectionFlags: selectionFlagMap, sectorBonus: sectorBonusMap,
    breezeWatchPoints: new Map(coreSourceCandidates.map(({ symbol }) => [symbol, extractBreeze2WatchPoint(breeze2ScreenerContext.get(symbol))])),
    chipMetadata: new Map(coreSourceCandidates.map(({ symbol }) => [symbol, latestChipMeta(data.chips.get(symbol)) ?? null])),
    taxonomyPoints: new Map(coreSourceCandidates.map(candidate => [candidate.symbol, taxonomyWatchPoint((candidate as any).taxonomy)])),
    tpexSymbols: tpexSymbolSet, allocationWeights: runtimeStrategyAllocationWeights,
  }
  atomicOverlayCapture.record('core_seed_context', {
    context: coreSeedContext, taxonomy: [...taxonomyProfiles],
    breeze2ScreenerContext, breeze2Scope: finalCandidates.map(candidate => candidate.symbol),
  })

  try {
    const materializedCoreSeeds = materializeScreenerCoreSeeds(finalCandidates, coreSeedContext)
    atomicCoreSeedReceipts.push(...materializedCoreSeeds)
    await atomicOverlayCapture.read('core_seed_persistence', coreSourceCandidates.map(row => row.symbol), async () => ({
      before: await readScreenerCoreBeforeWrite(databaseForDataDomain(env, 'core'), endDate, coreSourceCandidates.map(row => row.symbol)),
      upsert_sql: buildScreenerSeedUpsertSql(),
      baseline_bindings: materializedCoreSeeds.map(row => screenerCoreSeedUpsertBindings(endDate, row)),
    })).catch(() => { debugLog.push('[Atomic shadow] Core pre-write state unavailable; formal seed write unchanged') })
    const recBatch = materializedCoreSeeds.map(row => databaseForDataDomain(env, 'core')
      .prepare(buildScreenerSeedUpsertSql()).bind(...screenerCoreSeedUpsertBindings(endDate, row)))
    const emergingRecBatch = emergingResearchCandidates.map((c, i) => {
      const sc = c as any
      const latestPrices = emergingData.prices.get(c.symbol)
      const currentPrice = latestPrices?.length ? latestPrices[latestPrices.length - 1].close : null
      const chipMeta = latestChipMeta(emergingData.chips.get(c.symbol))
      const taxPoint = taxonomyWatchPoint((c as any).taxonomy)
      const seed = buildScreenerSeedRow({
        candidate: c as any,
        rank: 100 + i + 1,
        currentPrice,
        tags: [
          'research_only:emerging_not_for_auto_trade',
          'board_lane:emerging_watchlist',
          ...(sc.strategy_tags ?? []),
        ],
      })
      const watchPoints = Array.from(new Set([
        ...seed.watchPoints,
        'research_only:emerging_not_for_auto_trade',
        'board_lane:emerging_watchlist',
        ...(chipMeta ? [chipMeta] : ['chip_source:missing']),
        ...(taxPoint ? [taxPoint] : ['taxonomy:missing']),
        ...(sc.strategy_watch_points ?? []),
      ]))
      return databaseForDataDomain(env, 'core').prepare(buildScreenerSeedUpsertSql()).bind(
        endDate, seed.row.symbol, seed.row.symbol, seed.row.name, seed.row.sector,
        seed.rank, seed.row.seedScore,
        seed.row.chipScore, seed.row.techScore, seed.row.momentumScore,
        seed.row.currentPrice,
        seed.row.reason, JSON.stringify(watchPoints), seed.row.scoreComponents, seed.row.industry,
        'EMERGING',
        'emerging_watchlist',
        1,
        0,
      )
    })
    recBatch.push(...emergingRecBatch)
    const coreDb = databaseForDataDomain(env, 'core')
    const seedSymbols = [
      ...finalCandidates.map(c => c.symbol),
      ...emergingResearchCandidates.map(c => c.symbol),
    ].map(s => String(s || '').trim()).filter(Boolean)
    await withDomainTransaction(
      coreDb,
      'core',
      [advisoryLock('core', `core:daily_recommendations:date:${endDate}`)],
      async () => {
        await writeScreenerSeedBatches(coreDb, recBatch)
        await pruneScreenerSeedRows(coreDb, endDate, seedSymbols)
      },
    )

    // 保證所有候選都 in_current_watchlist=1（防止 updateScreenerWatchlist batch 失敗的邊界情況）
    if (finalCandidates.length > 0) {
      await withDomainTransaction(
        coreDb,
        'core',
        [advisoryLock('core', 'core:stocks:screener_watchlist')],
        async () => {
          for (const chunk of chunkArray(finalCandidates.map(c => c.symbol), D1_IN_CHUNK_SIZE)) {
            const ph = chunk.map(() => '?').join(',')
            const watchlistResult = await coreDb.prepare(
              `UPDATE stocks SET in_current_watchlist=1 WHERE symbol IN (${ph})`
            ).bind(...chunk).run()
            assertScreenerSeedWriteResults([watchlistResult], 1)
          }
        },
      )
    }

    debugLog.push(
      `[DB] daily_recommendations seed/upsert tradable=${finalCandidates.length} ` +
      `emerging_research=${emergingResearchCandidates.length}; ML owner fields preserved`,
    )

    try {
      const themeRuntime = await materializeScreenerThemeRuntime(databaseForDataDomain(env, 'market'), endDate, seedSymbols)
      const themeRuntimeStatus = themeRuntime.signals > 0 && themeRuntime.features > 0
        ? 'ok'
        : themeRuntime.signals > 0
          ? 'partial'
          : 'empty'
      themeRuntimeTelemetry = {
        status: themeRuntimeStatus,
        signals: themeRuntime.signals,
        tags: themeRuntime.tags,
        features: themeRuntime.features,
      }
      debugLog.push(
        `[DB] theme runtime ${themeRuntimeStatus} signals=${themeRuntime.signals} ` +
        `tags=${themeRuntime.tags} features=${themeRuntime.features}`,
      )
    } catch (e) {
      const error = e instanceof Error ? e.message : String(e)
      themeRuntimeTelemetry = { status: 'error', error }
      debugLog.push(`[DB] theme runtime materialization failed: ${error.slice(0, 180)}`)
      console.warn('[Screener v2] theme runtime materialization failed:', e)
    }

    // #15 同步寫 screener_selection_history 供下次 run 計算 freq flag
    try {
      const identities = await loadCoreStockIdentitiesBySymbols(env, finalCandidates.map((row) => row.symbol))
      const marketDb = databaseForDataDomain(env, 'market')
      const histBatch = finalCandidates.flatMap(c => {
        const identity = identities.get(c.symbol)
        if (!identity) return []
        const sc = c as any
        const scoreV2 = readScoreV2Snapshot({ score_components: sc.score_components } as ScoreV2StorageRow)
        const combined = Number.isFinite(Number(sc.score))
          ? Number(sc.score)
          : scoreV2?.finalScore ?? 0
        return [marketDb.prepare(
          `INSERT OR IGNORE INTO screener_selection_history (date, stock_id, symbol, score, industry)
           VALUES (?, ?, ?, ?, ?)`
        ).bind(endDate, identity.id, c.symbol, combined, sc.industry ?? c.sector ?? null)]
      })
      for (let b = 0; b < histBatch.length; b += 50) {
        await marketDb.batch(histBatch.slice(b, b + 50))
      }
      const hiCount = [...selectionFlagMap.values()].filter(f => f.highFreq).length
      const newCount = [...selectionFlagMap.values()].filter(f => f.newMoney).length
      debugLog.push(`[DB] selection history +${finalCandidates.length} rows | high_freq=${hiCount} new_money=${newCount}`)
    } catch (e) {
      console.warn('[Screener v2] #15 history insert failed (table may be missing, skip):', e)
    }

    // 對缺 technical_indicators 的新股立即計算（不等 Queue，避免 ML NO_SIGNAL）
    try {
      const seedSymbolsForIndicators = [
        ...finalCandidates.map(c => c.symbol),
        ...emergingResearchCandidates.map(c => c.symbol),
      ].map(s => String(s || '').trim()).filter(Boolean)
      if (!seedSymbolsForIndicators.length) {
        debugLog.push('[DB] skipped technical_indicators seed backfill: no seed symbols')
      } else {
        const identities = await loadCoreStockIdentitiesBySymbols(env, seedSymbolsForIndicators)
        const marketDb = databaseForDataDomain(env, 'market')
        const noTiStocks: Array<{ id: number; symbol: string }> = []
        const identityRows = [...identities.values()]
        for (const chunk of chunkArray(identityRows, D1_IN_CHUNK_SIZE)) {
          const ids = chunk.map((row) => row.id)
          const symbolById = new Map(chunk.map((row) => [row.id, row.symbol]))
          const ph = ids.map(() => '?').join(',')
          const { results } = await marketDb.prepare(`
            SELECT prices.stock_id
              FROM (SELECT DISTINCT stock_id FROM stock_prices WHERE stock_id IN (${ph})) prices
             WHERE NOT EXISTS (
               SELECT 1 FROM technical_indicators ti
                WHERE ti.stock_id=prices.stock_id AND ti.date >= date(?, '-3 days') AND ti.date <= ?
             )
          `).bind(...ids, endDate, endDate).all<{ stock_id: number }>()
          for (const row of results ?? []) {
            const id = Number(row.stock_id)
            const symbol = symbolById.get(id)
            if (symbol) noTiStocks.push({ id, symbol })
          }
        }

        if (noTiStocks?.length) {
          let computed = 0
          for (const stock of noTiStocks) {
            await computeAndStoreIndicators(databaseForDataDomain(env, 'market'), stock.id, endDate)
            computed++
          }
          debugLog.push(`[DB] backfilled technical_indicators for seed symbols=${computed}: ${noTiStocks.map(s => s.symbol).join(', ')}`)
        }
      }
    } catch (e) {
      console.warn('[Screener v2] 新股 TI 補算失敗 (non-blocking):', e)
    }
  } catch (e) {
    console.warn('[Screener v2] daily_recommendations 寫入失敗:', e)
    throw new Error('screener_seed_persistence_failed', { cause: e })
  }

  try {
    await storeSectorHeat(databaseForDataDomain(env, 'market'), endDate, sectorHeatScores)
  } catch (e) {
    console.warn('[Screener v2] sector_heat write failed:', e)
  }

  // Momentum Crash Zone snapshot (Daniel & Moskowitz 2016)
  // Tracks pool-level crowding and writes today's zone for circuit-breaker Layer 6.
  try {
    const {
      aggregateFromPrices, loadOversoldHistory, assessZone, writeMomentumSnapshot,
    } = await import('./momentumZone')
    const indicator = aggregateFromPrices(finalCandidates, data.prices)
    const history = await loadOversoldHistory(databaseForDataDomain(env, 'market'), endDate)
    const assessment = assessZone(indicator.pct_oversold, history)
    await writeMomentumSnapshot(databaseForDataDomain(env, 'market'), endDate, indicator, assessment)
    debugLog.push(
      `[Screener v2] momentum zone ${assessment.zone} ` +
      `(pct_oversold=${(indicator.pct_oversold * 100).toFixed(1)}%, ` +
      `rank=${(assessment.percentile_rank * 100).toFixed(1)}, history=${assessment.n_history})`
    )
  } catch (e) {
    console.warn('[Screener v2] momentum zone snapshot failed (non-blocking):', e)
  }

  try {
    await storePttBuzz(databaseForDataDomain(env, 'market'), endDate, combinedBuzz)
  } catch (e) {
    console.warn('[Screener v2] buzz write failed:', e)
  }

  // Discord 通知
  try {
    const { sendOperatorAlert } = await import('./operatorAlert')
    // Sector rotation stays outside screener authority; notification keeps no leading-industry inference.
    const leadingIndustries = ''
    const topCands = finalCandidates.slice(0, 5).map(c => `${c.symbol}${c.name}(${c.score.toFixed(0)})`).join(' ')
    const pttTop = combinedBuzz.slice(0, 3).map(b => `${b.concept}(${b.mentionCount})`).join(', ')
    void sendOperatorAlert(env,
      `**Bottom-up screener**\n` +
      `> candidates=${finalCandidates.length}/${maxCandidates}\n` +
      `> leading=${leadingIndustries || 'n/a'}\n` +
      `> top5=${topCands}\n` +
      `> ptt=${pttTop || 'n/a'}`)
  } catch (e) {
    console.warn('[Screener v2] Discord failed:', e)
  }

  // Final debug summary
  markScreenerStage('selection_enrichment_and_side_effects')
  debugLog.push(`[Final] ${finalCandidates.length} 檔:`)
  for (const c of finalCandidates) {
    debugLog.push(`  ${c.symbol} ${(c as any).name ?? ''} ${(c as any).industry ?? c.sector} score=${c.score.toFixed(1)}`)
  }

  try {
    if (!selectionEvidence) throw new Error('canonical_strategy_selection_evidence_missing')
    if (atomicShadowSource) {
      atomicOverlayCapture.record('core_seed_materialization', {
        owner: 'screener_pre_ml_seed_request', write_status: 'acknowledged', rows: atomicCoreSeedReceipts,
      })
      atomicShadowSource = await sealAtomicPostOverlaySource(atomicShadowSource, atomicOverlayCapture.freeze({
        signalDate: endDate, universeSymbols: atomicOverlayUniverse, formalSymbols: [...overlayEligibleSymbols],
        finalSeed: atomicPostOverlayFinalSeed, safetyExcludedSymbols: [...postL15SafetyExcludedSymbols],
        policy: { regime: runtimeStrategyRegime, evidenceMode: monthlyRevenue.evidenceMode,
          highFreqThreshold: (sc as any).highFreq20dThreshold ?? 12,
          highFreqPenalty: Number((sc as any).highFreqPenalty ?? 6),
          newMoneyBonus: Number((sc as any).newMoneyBonus ?? 2),
          technicalRowsPerSymbol: 65, recentSessionsMaxExcluded: delistingMonitorMaxSessions,
          newsSentimentScoreEnabled: SCREENER_NEWS_SENTIMENT_SCORE_ENABLED },
      }))
    }
    const l0DropReasonConservation = buildL0DropReasonConservation({
      sourceUniverseSymbols: data.prices.keys(),
      rows: funnelItems
        .filter((item) => item.stage === 'universe')
        .map((item) => ({
          symbol: item.symbol,
          stage: item.stage,
          decision: item.decision,
          reason_code: item.reasonCode,
          evidence: item.evidence,
        })),
    })
    const l0DropReasonConservationReceipt = compactL0DropReasonConservationReceipt(
      l0DropReasonConservation,
    )
    debugLog.push(
      `[Step 1 conservation] source=${l0DropReasonConservation.source_universe} `
      + `pass=${l0DropReasonConservation.pass} drop=${l0DropReasonConservation.drop} `
      + `reasons=${JSON.stringify(l0DropReasonConservation.primary_reason_counts)}`,
    )
    await writeScreenerFunnel(env, {
      runId,
      date: endDate,
      status: 'success',
      universeCount: universe.length,
      candidateCount: scored.length,
      finalCount: finalCandidates.length,
      emergingCount: emergingResearchCandidates.length,
      metadata: {
        candidatePoolSize: screenerPolicy.sizing.candidatePoolSize,
        coarseMlQueueSize: screenerPolicy.sizing.coarseMlQueueSize,
        coarseMlKeepRatio: screenerPolicy.sizing.coarseMlKeepRatio,
        mlShortlistSize: screenerPolicy.sizing.mlShortlistSize,
        emergingResearchSize: screenerPolicy.sizing.emergingResearchSize,
        strategyCandidatePool: strategySelectionTelemetry,
        themeRuntime: themeRuntimeTelemetry,
        rawFundamentalSignals: rawFundamentalLoad.telemetry,
        fundamental_loader_error: l0RawSignalCoverageAudit.fundamental_loader_error,
        l0RawSignalCoverageAudit,
        finLabFactorNormalization: finLabFactorNormalizationTelemetry,
        restrictedCount: punishedSet.size,
        chipFreshness,
        l05LiquidityCapacityPolicy: {
          ...L05_LIQUIDITY_CAPACITY_POLICY,
          policy_checksum: L05_LIQUIDITY_CAPACITY_POLICY_CHECKSUM,
          min_median_daily_traded_value_twd: sc.minDailyTurnover,
        },
        l0DropReasonConservation: l0DropReasonConservationReceipt,
        buzzConcepts: combinedBuzz.slice(0, 10).map(b => b.concept),
        performance: {
          elapsed_before_funnel_ms: Date.now() - screenerStartedAt,
          stages: { ...screenerStageTimings },
        },
      },
      debugLog,
      items: funnelItems,
      selectionEvidence,
      atomicShadowSource,
    })
  } catch (e) {
    console.warn('[Screener v2] funnel write failed:', e)
    throw e
  }

  markScreenerStage('funnel_persistence')
  const performance: ScreenerPerformanceTelemetry = {
    total_ms: Date.now() - screenerStartedAt,
    stages: { ...screenerStageTimings },
  }
  debugLog.push('[Performance] total_ms=' + performance.total_ms + ' stages=' + JSON.stringify(performance.stages))

  return { hotSectors: sectorHeatScores, candidates: finalCandidates, emergingResearchCandidates, debugLog, performance }
}

// ═══════════════════════════════════════════════════════════════════════════════
// P2-7: IC（Information Coefficient）驗證框架
// P3-6: Z-score 工具
// ═══════════════════════════════════════════════════════════════════════════════

/**
 * P3-6: Z-score 標準化工具
 * 將任意數值陣列轉為 Z-score，截斷 [-3, 3]
 */
function zScore(values: number[]): number[] {
  const mean = values.reduce((a, b) => a + b, 0) / values.length
  const std = Math.sqrt(values.reduce((a, b) => a + (b - mean) ** 2, 0) / values.length) || 0.001
  return values.map(v => Math.max(-3, Math.min(3, (v - mean) / std)))
}

export function spearmanCorr(x: number[], y: number[], minPairs = 3): number | null {
  return spearmanRankCorrelation(x, y, minPairs)
}

/**
 * P2-7: 因子 IC 計算 — 各因子與未來 N 日報酬的 Spearman rank correlation
 * 用於驗證 Score V2 五構面與 finalScore 的預測力
 * 門檻：IC > 0.05 (ML), > 0.01 (Factor)
 */
export async function calcFactorIC(env: Bindings): Promise<{
  factors: { name: string; ic_5d: number; ic_10d: number; ic_20d: number; sample: number }[]
}> {
  // Score V2 payload is canonical; factor IC must not read legacy projection columns.
  const { results: recRows } = await databaseForDataDomain(env, 'core').prepare(`
    SELECT r.symbol, r.date, r.score_components
    FROM daily_recommendations r
    WHERE r.date >= date('now', '-30 days')
    ORDER BY r.date, r.symbol
  `).all<Array<ScoreV2StorageRow & { symbol: string; date: string }>[number]>()

  if (!recRows?.length) return { factors: [] }

  // 查每支股票的未來報酬（5d, 10d, 20d）
  const symbols = [...new Set(recRows.map(r => r.symbol))]
  const priceRows = (await loadMarketPriceHistoryBySymbols(env, symbols, { rowsPerSymbol: 60 }))
    .map((row) => ({ symbol: row.symbol, date: row.date, close: Number(row.close ?? 0) }))
    .filter((row) => Number.isFinite(row.close) && row.close > 0)

  // 建 symbol → date → close map
  const priceMap = new Map<string, Map<string, number>>()
  for (const r of (priceRows ?? [])) {
    if (!priceMap.has(r.symbol)) priceMap.set(r.symbol, new Map())
    priceMap.get(r.symbol)!.set(r.date, r.close)
  }

  // 計算 Score V2 taxonomy 因子的 IC
  const factors = [
    {
      name: 'mlEdge',
      value: (row: ScoreV2StorageRow) => readScoreV2Snapshot(row)?.components.mlEdge ?? null,
    },
    {
      name: 'chipFlow',
      value: (row: ScoreV2StorageRow) => readScoreV2Snapshot(row)?.components.chipFlow ?? null,
    },
    {
      name: 'technicalStructure',
      value: (row: ScoreV2StorageRow) => readScoreV2Snapshot(row)?.components.technicalStructure ?? null,
    },
    {
      name: 'fundamentalQuality',
      value: (row: ScoreV2StorageRow) => readScoreV2Snapshot(row)?.components.fundamentalQuality ?? null,
    },
    {
      name: 'finalScore',
      value: (row: ScoreV2StorageRow) => readScoreV2Snapshot(row)?.finalScore ?? null,
    },
  ] as const
  const results = []

  for (const factor of factors) {
    const ic: { [horizon: string]: number[] } = { '5d': [], '10d': [], '20d': [] }

    // 按日期分組算橫截面 IC
    const byDate = new Map<string, typeof recRows>()
    for (const r of recRows) {
      if (!byDate.has(r.date)) byDate.set(r.date, [])
      byDate.get(r.date)!.push(r)
    }

    for (const [date, recs] of byDate) {
      for (const [horizon, days] of [['5d', 5], ['10d', 10], ['20d', 20]] as const) {
        const factorValues: number[] = []
        const futureReturns: number[] = []

        for (const rec of recs) {
          const prices = priceMap.get(rec.symbol)
          if (!prices) continue
          const dates = [...prices.keys()].sort()
          const dateIdx = dates.indexOf(date)
          if (dateIdx < 0 || dateIdx + days >= dates.length) continue

          const closeNow = prices.get(dates[dateIdx])!
          const closeFuture = prices.get(dates[dateIdx + days])!
          if (closeNow <= 0) continue

          const factorValue = factor.value(rec)
          if (factorValue == null) continue
          factorValues.push(factorValue)
          futureReturns.push((closeFuture - closeNow) / closeNow)
        }

        if (factorValues.length >= 5) {
          const corr = spearmanCorr(factorValues, futureReturns, 5)
          if (corr != null) ic[horizon].push(corr)
        }
      }
    }

    results.push({
      name: factor.name,
      ic_5d: ic['5d'].length ? +(ic['5d'].reduce((a, b) => a + b, 0) / ic['5d'].length).toFixed(4) : 0,
      ic_10d: ic['10d'].length ? +(ic['10d'].reduce((a, b) => a + b, 0) / ic['10d'].length).toFixed(4) : 0,
      ic_20d: ic['20d'].length ? +(ic['20d'].reduce((a, b) => a + b, 0) / ic['20d'].length).toFixed(4) : 0,
      sample: recRows.length,
    })
  }

  return { factors: results }
}
