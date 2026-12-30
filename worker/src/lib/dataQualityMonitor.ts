import { publishedAlphaModelOrder } from './alphaModelRoster'
import { paperExecutionDate } from './paperExecutionScope'
import type { Bindings } from '../types'
import { twNow, twToday } from './dateUtils'
import { databaseForDataDomain } from './dataDomainRegistry'
import { writerDeadlineMinuteTw } from './opsChainStageCatalog'
import {
  HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS,
  resolveConfirmedHaltedHoldings,
  toHaltedHoldingEvidence,
  type HaltedHoldingRecord,
} from './haltedHoldings'

export type DataQualityStatus = 'ok' | 'warn' | 'fail'

export interface DataQualityCheck {
  id: string
  label: string
  status: DataQualityStatus
  summary: string
  metrics?: Record<string, unknown>
}

export interface PredictionCoverageRow {
  model_name: string
  count: number
  stocks: number
}

export interface ModelIcEvidenceRow {
  model_name: string
  count: number
  stocks: number
  latest_date?: string | null
}

interface CountRow {
  count?: number
  total?: number
  latest_date?: string | null
  rows_on_latest?: number
  score_v2_count?: number
  signal_count?: number
  confidence_count?: number
  unclassified?: number
  invalid_scores?: number
  missing_components?: number
  missing_reasons?: number
  missing_industry_tags?: number
  tradable_total?: number
  tradable_missing_industry_tags?: number
  research_total?: number
  research_missing_industry_tags?: number
  current_price_valid?: number
  tradable_count?: number
  emerging_watchlist_count?: number
  eligible_ml_count?: number
  eligible_pending_count?: number
  avg_score?: number
  min_score?: number
  max_score?: number
  high_score_count?: number
  perfect_score_count?: number
  missing_feature_version?: number
  distinct_feature_versions?: number
  run_trade_date?: string | null
  source_reco_date?: string | null
  run_status?: string | null
  run_error_message?: string | null
  candidate_count?: number
  active_count?: number
  l4_sparse_final_buy_count?: number
  pending_buy_invalid_allocator_count?: number
  pending_buy_watch_source_count?: number
  pending_buy_missing_recommendation_count?: number
  emerging_recommendations?: number
  pending_buy_emerging_like?: number
  top_concept_symbols?: number
  top_unmapped_symbols?: number
  top_other_symbols?: number
  latest_theme_rows?: number
  latest_theme_date?: string | null
  funnel_run_id?: string | null
  funnel_status?: string | null
  funnel_final_count?: number
  funnel_emerging_count?: number
  funnel_candidate_count?: number
  funnel_universe_count?: number
  funnel_created_at?: string | null
  manifest_total?: number
  price_hot_window_manifest?: number
  technical_indicator_hot_window_manifest?: number
  chip_hot_window_manifest?: number
  backtest_compute_snapshot_manifest?: number
  price_history_compute_snapshot_manifest?: number
  pipeline_report_manifest?: number
  screener_report_manifest?: number
  latest_d1_serving_manifest_at?: string | null
  latest_gcs_compute_manifest_at?: string | null
  latest_r2_report_manifest_at?: string | null
  awaiting_retrain_followup?: number
  stale_retrain_followup?: number
  oldest_retrain_followup_at?: string | null
  latest_retrain_followup_at?: string | null
  theme_signal_total?: number
  theme_signal_sources?: number
  theme_signal_latest_generated_at?: string | null
  stock_theme_feature_total?: number
  stock_theme_feature_symbols?: number
  stock_theme_feature_latest_generated_at?: string | null
  market_breadth_rows?: number
  turnover_rows?: number
  margin_rows?: number
  short_rows?: number
  freshness_status?: string | null
  latest_materialization?: string | null
  root_cause?: string | null
  observed_days?: number
  upstream_signal_days?: number
  recent_stranded_days?: number
  consecutive_stranded_days?: number
  final_buy_rows?: number
  potential_buy_rows?: number
  latest_upstream_formal_buy_count?: number
  latest_final_buy_count?: number
  latest_potential_buy_count?: number
}

interface MarketDashboardMaterializationSource {
  key: string
  label: string
  source: string
  rows?: number | null
  latestDate?: string | null
  warnLagDays: number
  failLagDays: number
  required?: boolean
  scope?: string
  rootCause?: string | null
}

export const EXPECTED_V2_MODELS = [
  'LightGBM',
  'XGBoost',
  'ExtraTrees',
  'TabM',
  'GNN',
  'DLinear',
  'PatchTST',
  'iTransformer',
] as const

export const DATA_QUALITY_EOD_READY_MINUTE_TW = 18 * 60 + 30
/** Chip data, technical indicators and the market dashboard sources are written by the evening chain, not by the
 * 18:10 close refresh: chip_data by Market update, technical_indicators by Indicator queue, the canonical dashboard
 * tables by FinLab canonical (22:45) and the start of Market update. Today becomes their target only at the
 * writing stage's deadline in the stage catalog (the monitoring Worker's /v1/data-readiness uses the same minutes). */
export const DATA_QUALITY_CHIP_READY_MINUTE_TW = writerDeadlineMinuteTw('update')
export const DATA_QUALITY_TECHNICAL_READY_MINUTE_TW = writerDeadlineMinuteTw('indicator-queue')
export const DATA_QUALITY_MARKET_DASHBOARD_READY_MINUTE_TW = writerDeadlineMinuteTw('update')

export type DataQualityTargetDates = { price: string; chip: string; technical: string; marketDashboard: string }

/** The date each group of checks is judged against. A requested date is judged as is for every group; otherwise
 * each group's latest date that should be complete by now (prices at 18:30, the evening-chain data at its writer's
 * deadline). */
export async function resolveDataQualityTargetDates(
  kv: KVNamespace,
  requested?: string,
  startDate: string = twToday(),
  nowTw: Date = twNow(),
): Promise<DataQualityTargetDates> {
  if (requested) return { price: requested, chip: requested, technical: requested, marketDashboard: requested }
  const [price, chip, technical, marketDashboard] = await Promise.all([
    DATA_QUALITY_EOD_READY_MINUTE_TW, DATA_QUALITY_CHIP_READY_MINUTE_TW,
    DATA_QUALITY_TECHNICAL_READY_MINUTE_TW, DATA_QUALITY_MARKET_DASHBOARD_READY_MINUTE_TW,
  ].map((minute) => resolveExpectedCompletedDataDate(kv, startDate, nowTw, minute)))
  return { price, chip, technical, marketDashboard }
}

const UNCLASSIFIED_LABEL = '\u672a\u5206\u985e'
const UNCLASSIFIED_EN_LABEL = 'Unclassified'

export function summarizeDataQualityChecks(checks: DataQualityCheck[]): DataQualityStatus {
  if (checks.some((check) => check.status === 'fail')) return 'fail'
  if (checks.some((check) => check.status === 'warn')) return 'warn'
  return 'ok'
}

export function daysBetweenDates(fromDate: string | null | undefined, toDate: string): number | null {
  if (!fromDate) return null
  const from = Date.parse(`${fromDate.slice(0, 10)}T00:00:00.000Z`)
  const to = Date.parse(`${toDate.slice(0, 10)}T00:00:00.000Z`)
  if (!Number.isFinite(from) || !Number.isFinite(to)) return null
  return Math.floor((to - from) / 86_400_000)
}

export async function resolveExpectedTradingDate(kv: KVNamespace, startDate: string = twToday()): Promise<string> {
  let cursor = new Date(`${startDate.slice(0, 10)}T00:00:00.000Z`)
  for (let i = 0; i < 14; i += 1) {
    const date = cursor.toISOString().slice(0, 10)
    const dow = cursor.getUTCDay()
    const isWeekend = dow === 0 || dow === 6
    const isHoliday = Boolean(await kv.get(`holiday:${date}`))
    if (!isWeekend && !isHoliday) return date
    cursor = new Date(cursor.getTime() - 86_400_000)
  }
  return startDate.slice(0, 10)
}

export async function resolveExpectedCompletedDataDate(
  kv: KVNamespace,
  startDate: string = twToday(),
  nowTw: Date = twNow(),
  eodReadyMinuteTw: number = DATA_QUALITY_EOD_READY_MINUTE_TW,
): Promise<string> {
  const expectedTradingDate = await resolveExpectedTradingDate(kv, startDate)
  const currentTwDate = nowTw.toISOString().slice(0, 10)
  const currentTwMinute = nowTw.getUTCHours() * 60 + nowTw.getUTCMinutes()

  if (expectedTradingDate === currentTwDate && currentTwMinute < eodReadyMinuteTw) {
    const prev = new Date(`${expectedTradingDate}T00:00:00.000Z`)
    prev.setUTCDate(prev.getUTCDate() - 1)
    return resolveExpectedTradingDate(kv, prev.toISOString().slice(0, 10))
  }

  return expectedTradingDate
}

export function buildFreshnessCheck(input: {
  id: string
  label: string
  latestDate: string | null | undefined
  targetDate: string
  rowsOnLatest?: number | null
  warnLagDays: number
  failLagDays: number
  minRows?: number
}): DataQualityCheck {
  const lagDays = daysBetweenDates(input.latestDate, input.targetDate)
  const rows = Number(input.rowsOnLatest ?? 0)
  if (lagDays == null) {
    return {
      id: input.id,
      label: input.label,
      status: 'fail',
      summary: `${input.label} has no dated rows`,
      metrics: { latest_date: input.latestDate ?? null, rows_on_latest: rows },
    }
  }
  const rowFloor = input.minRows ?? 1
  if (rows < rowFloor) {
    return {
      id: input.id,
      label: input.label,
      status: 'fail',
      summary: `${input.label} latest date has too few rows rows=${rows}/${rowFloor}`,
      metrics: { latest_date: input.latestDate, lag_days: lagDays, rows_on_latest: rows, min_rows: rowFloor },
    }
  }
  const status: DataQualityStatus = lagDays > input.failLagDays
    ? 'fail'
    : lagDays > input.warnLagDays
      ? 'warn'
      : 'ok'
  return {
    id: input.id,
    label: input.label,
    status,
    summary: `${input.label} latest=${input.latestDate} lag=${lagDays}d rows=${rows}`,
    metrics: { latest_date: input.latestDate, lag_days: lagDays, rows_on_latest: rows, min_rows: rowFloor },
  }
}

export function buildThemeSignalCoverageCheck(input: {
  targetDate: string
  themeSignalTotal: number
  themeSignalSources: number
  stockThemeFeatureTotal: number
  stockThemeFeatureSymbols: number
  latestThemeSignalAt?: string | null
  latestStockThemeFeatureAt?: string | null
}): DataQualityCheck {
  const hasThemeSignals = input.themeSignalTotal > 0 && input.themeSignalSources > 0
  const hasStockFeatures = input.stockThemeFeatureTotal > 0 && input.stockThemeFeatureSymbols > 0
  const status: DataQualityStatus = hasThemeSignals && hasStockFeatures ? 'ok' : hasThemeSignals ? 'warn' : 'fail'
  return {
    id: 'theme_signal_runtime',
    label: 'Theme signal runtime',
    status,
    summary: hasThemeSignals
      ? `theme_signals=${input.themeSignalTotal}, stock_theme_features=${input.stockThemeFeatureTotal}`
      : 'theme_signals missing; screener falls back to live PTT/news/Anue only',
    metrics: {
      target_date: input.targetDate,
      theme_signal_total: input.themeSignalTotal,
      theme_signal_sources: input.themeSignalSources,
      stock_theme_feature_total: input.stockThemeFeatureTotal,
      stock_theme_feature_symbols: input.stockThemeFeatureSymbols,
      latest_theme_signal_at: input.latestThemeSignalAt ?? null,
      latest_stock_theme_feature_at: input.latestStockThemeFeatureAt ?? null,
      source_of_truth: 'theme_signals + stock_theme_features',
    },
  }
}

export function buildPredictionCoverageCheck(
  rows: PredictionCoverageRow[],
  expectedModels: readonly string[] = EXPECTED_V2_MODELS,
  minRowsPerModel = 1,
): DataQualityCheck {
  const byModel = new Map(rows.map((row) => [row.model_name, row]))
  const missing = expectedModels.filter((model) => !byModel.has(model))
  const underfilled = expectedModels.filter((model) => {
    const row = byModel.get(model)
    return row != null && Number(row.count ?? 0) < minRowsPerModel
  })
  const status: DataQualityStatus = missing.length > 0
    ? 'fail'
    : underfilled.length > 0
      ? 'warn'
      : 'ok'
  return {
    id: 'prediction_coverage',
    label: 'Prediction coverage',
    status,
    summary: `${expectedModels.length - missing.length}/${expectedModels.length} models present`,
    metrics: {
      expected_models: expectedModels,
      missing_models: missing,
      underfilled_models: underfilled,
      rows_by_model: rows,
      min_rows_per_model: minRowsPerModel,
    },
  }
}

/**
 * Verified rows per model whose date() falls in the last 7 days. date(prediction_date) cannot seek, so
 * the planner walked every verified row of the models (~185k reads per run). Two seeks on the date index
 * cover every TEXT value that date() can place in the window: date() puts a 'YYYY-MM-DD…' value at most
 * 4 days after its text (day overflow 02-31 -> 03-03, then a -14:00 zone), hence the 11-day bound.
 * A Julian-day text that date() places this century sorts above '24' or below '20' ('+2461360',
 * '2.4613e6', leading zeros or spaces). The date() term still decides.
 */
export function modelIcEvidenceSql(modelPlaceholders: string): string {
  const branch = (range: string) => `SELECT model_name, stock_id, verified_at
         FROM predictions INDEXED BY idx_pred_date_model_stock
        WHERE ${range}
          AND model_name IN (${modelPlaceholders})
          AND actual_return_pct IS NOT NULL
          AND verified_at IS NOT NULL
          AND date(prediction_date) >= date('now', '-7 days')`
  return `SELECT model_name,
              COUNT(*) AS count,
              COUNT(DISTINCT stock_id) AS stocks,
              MAX(date(verified_at)) AS latest_date
       FROM (${branch(`prediction_date >= date('now', '-11 days')`)}
        UNION ALL ${branch(`prediction_date < '20'`)})
       GROUP BY model_name
       ORDER BY model_name`
}

export function buildModelIcEvidenceCheck(
  rows: ModelIcEvidenceRow[],
  expectedModels: readonly string[] = EXPECTED_V2_MODELS,
  minSamplesPerModel = 30,
): DataQualityCheck {
  const byModel = new Map(rows.map((row) => [row.model_name, row]))
  const missing = expectedModels.filter((model) => !byModel.has(model))
  const underfilled = expectedModels.filter((model) => {
    const row = byModel.get(model)
    return row != null && Number(row.count ?? 0) < minSamplesPerModel
  })
  const totalSamples = rows.reduce((sum, row) => sum + Number(row.count ?? 0), 0)
  const latestVerifiedDate = rows
    .map((row) => row.latest_date)
    .filter((value): value is string => typeof value === 'string' && value.length > 0)
    .sort()
    .at(-1) ?? null
  const status: DataQualityStatus = missing.length > 0
    ? 'fail'
    : underfilled.length > 0
      ? 'warn'
      : 'ok'

  return {
    id: 'model_ic_evidence',
    label: 'Model IC evidence',
    status,
    summary: `${expectedModels.length - missing.length}/${expectedModels.length} V2 models have verified IC evidence; samples=${totalSamples}`,
    metrics: {
      expected_models: expectedModels,
      missing_models: missing,
      underfilled_models: underfilled,
      rows_by_model: rows,
      min_samples_per_model: minSamplesPerModel,
      latest_verified_date: latestVerifiedDate,
      source_of_truth: 'predictions.verified_at + model_pool.compute_weekly_ic',
    },
  }
}

export function buildRecommendationMlOwnerCheck(input: {
  total: number
  scoreV2Count: number
  signalCount: number
  confidenceCount: number
  predictionRows: number
}): DataQualityCheck {
  const total = Number(input.total ?? 0)
  const scoreV2Count = Number(input.scoreV2Count ?? 0)
  if (total <= 0) {
    return {
      id: 'recommendation_ml_enrichment',
      label: 'Recommendation ML enrichment',
      status: 'fail',
      summary: 'daily_recommendations has no rows for target date',
      metrics: { total },
    }
  }
  const ratio = scoreV2Count / total
  const status: DataQualityStatus = input.predictionRows > 0 && scoreV2Count === 0
    ? 'fail'
    : ratio < 0.5
      ? 'warn'
      : 'ok'
  return {
    id: 'recommendation_ml_enrichment',
    label: 'Recommendation Score V2 enrichment',
    status,
    summary: `${scoreV2Count}/${total} recommendations have canonical Score V2 payloads`,
    metrics: {
      total,
      enriched: scoreV2Count,
      ratio,
      score_v2_count: scoreV2Count,
      signal_count: input.signalCount,
      confidence_count: input.confidenceCount,
      prediction_rows: input.predictionRows,
    },
  }
}

export function buildFeatureVersionParityCheck(input: {
  total: number
  missingFeatureVersion: number
  distinctFeatureVersions: number
}): DataQualityCheck {
  const total = Number(input.total ?? 0)
  const missing = Number(input.missingFeatureVersion ?? 0)
  const distinct = Number(input.distinctFeatureVersions ?? 0)
  if (total <= 0) {
    return {
      id: 'feature_version_parity',
      label: 'Train/serve feature version parity',
      status: 'warn',
      summary: 'no prediction rows to validate feature_version parity',
      metrics: { total },
    }
  }

  const missingRatio = missing / total
  const status: DataQualityStatus = missingRatio >= 1
    ? 'fail'
    : missingRatio > 0 || distinct > 3
      ? 'warn'
      : 'ok'

  return {
    id: 'feature_version_parity',
    label: 'Train/serve feature version parity',
    status,
    summary: `feature_version present=${total - missing}/${total} distinct=${distinct}`,
    metrics: {
      total,
      missing_feature_version: missing,
      missing_ratio: missingRatio,
      distinct_feature_versions: distinct,
    },
  }
}

export function buildScreenerSeedQualityCheck(input: {
  total: number
  unclassified: number
  invalidScores: number
  missingComponents: number
  missingReasons: number
  currentPriceValid?: number
}): DataQualityCheck {
  const total = Number(input.total ?? 0)
  if (total <= 0) {
    return {
      id: 'screener_seed_quality',
      label: 'Screener seed quality',
      status: 'fail',
      summary: 'no daily recommendation seed rows for target date',
      metrics: { total },
    }
  }

  const invalid = Number(input.invalidScores ?? 0)
  const missingComponents = Number(input.missingComponents ?? 0)
  const unclassified = Number(input.unclassified ?? 0)
  const missingReasons = Number(input.missingReasons ?? 0)
  const currentPriceValid = Number(input.currentPriceValid ?? total)
  const unclassifiedRatio = unclassified / total
  const missingReasonRatio = missingReasons / total
  const currentPriceRatio = currentPriceValid / total
  const status: DataQualityStatus = invalid > 0 || missingComponents > 0 || unclassifiedRatio > 0.5 || missingReasonRatio > 0.5 || currentPriceRatio < 0.5
    ? 'fail'
    : unclassifiedRatio > 0.25 || missingReasonRatio > 0.25 || currentPriceRatio < 0.8
      ? 'warn'
      : 'ok'

  return {
    id: 'screener_seed_quality',
    label: 'Screener seed quality',
    status,
    summary: `rows=${total} invalid=${invalid} missing_score_v2_components=${missingComponents} unclassified=${unclassified} price_valid=${currentPriceValid}`,
    metrics: {
      total,
      invalid_scores: invalid,
      missing_score_v2_components: missingComponents,
      unclassified,
      missing_reasons: missingReasons,
      current_price_valid: currentPriceValid,
      current_price_ratio: currentPriceRatio,
      unclassified_ratio: unclassifiedRatio,
      missing_reason_ratio: missingReasonRatio,
    },
  }
}

export function buildScreenerCandidateVolumeCheck(input: {
  total: number
  minCandidates?: number
  warnCandidates?: number
}): DataQualityCheck {
  const total = Number(input.total ?? 0)
  const minCandidates = Number(input.minCandidates ?? 10)
  const warnCandidates = Number(input.warnCandidates ?? Math.max(minCandidates, 20))
  const status: DataQualityStatus = total < minCandidates ? 'fail' : total < warnCandidates ? 'warn' : 'ok'
  return {
    id: 'screener_candidate_volume',
    label: 'Screener candidate volume',
    status,
    summary: `candidates=${total} min=${minCandidates} warn=${warnCandidates}`,
    metrics: { total, min_candidates: minCandidates, warn_candidates: warnCandidates },
  }
}

export function buildScreenerScoreDistributionCheck(input: {
  total: number
  avgScore?: number | null
  minScore?: number | null
  maxScore?: number | null
  highScoreCount?: number | null
  perfectScoreCount?: number | null
}): DataQualityCheck {
  const total = Number(input.total ?? 0)
  if (total <= 0) {
    return {
      id: 'screener_score_distribution',
      label: 'Screener score distribution',
      status: 'fail',
      summary: 'no screener scores to validate distribution',
      metrics: { total },
    }
  }

  const avgScore = Number(input.avgScore ?? 0)
  const minScore = Number(input.minScore ?? 0)
  const maxScore = Number(input.maxScore ?? 0)
  const highScoreCount = Number(input.highScoreCount ?? 0)
  const perfectScoreCount = Number(input.perfectScoreCount ?? 0)
  const highScoreRatio = highScoreCount / total
  const perfectScoreRatio = perfectScoreCount / total
  const scoreRange = maxScore - minScore
  const compressed = highScoreRatio > 0.85 || perfectScoreRatio > 0.1 || (avgScore >= 90 && scoreRange < 15)
  return {
    id: 'screener_score_distribution',
    label: 'Screener score distribution',
    status: compressed ? 'warn' : 'ok',
    summary: `avg=${avgScore.toFixed(1)} range=${minScore.toFixed(1)}~${maxScore.toFixed(1)} high=${highScoreCount}/${total} perfect=${perfectScoreCount}`,
    metrics: {
      total,
      avg_score: avgScore,
      min_score: minScore,
      max_score: maxScore,
      high_score_count: highScoreCount,
      perfect_score_count: perfectScoreCount,
      high_score_ratio: highScoreRatio,
      perfect_score_ratio: perfectScoreRatio,
      score_range: scoreRange,
    },
  }
}

export function buildScreenerSourceOfTruthCheck(input: {
  targetDate: string
  funnelRunId?: string | null
  funnelStatus?: string | null
  funnelFinalCount: number
  funnelEmergingCount: number
  dailyTotal: number
  tradableCount: number
  emergingCount: number
  eligibleMlCount: number
  eligiblePendingCount: number
}): DataQualityCheck {
  const dailyTotal = Number(input.dailyTotal ?? 0)
  const funnelFinalCount = Number(input.funnelFinalCount ?? 0)
  const funnelEmergingCount = Number(input.funnelEmergingCount ?? 0)
  const funnelTotal = funnelFinalCount + funnelEmergingCount
  const tradableCount = Number(input.tradableCount ?? 0)
  const emergingCount = Number(input.emergingCount ?? 0)
  const eligibleMlCount = Number(input.eligibleMlCount ?? 0)
  const eligiblePendingCount = Number(input.eligiblePendingCount ?? 0)
  const funnelStatus = input.funnelStatus ?? null
  const funnelRunId = input.funnelRunId ?? null
  const baseMetrics = {
    target_date: input.targetDate,
    funnel_run_id: funnelRunId,
    funnel_status: funnelStatus,
    funnel_final_count: funnelFinalCount,
    funnel_emerging_count: funnelEmergingCount,
    funnel_total: funnelTotal,
    daily_total: dailyTotal,
    tradable_count: tradableCount,
    emerging_count: emergingCount,
    eligible_ml_count: eligibleMlCount,
    eligible_pending_count: eligiblePendingCount,
    source_of_truth: 'screener_funnel_runs -> daily_recommendations seed rows',
  }

  if (!funnelRunId) {
    return {
      id: 'screener_source_of_truth',
      label: 'Screener source of truth',
      status: 'fail',
      summary: `no screener funnel run for ${input.targetDate}; daily=${dailyTotal}`,
      metrics: baseMetrics,
    }
  }

  if (funnelStatus !== 'success') {
    return {
      id: 'screener_source_of_truth',
      label: 'Screener source of truth',
      status: 'fail',
      summary: `latest screener funnel status=${funnelStatus ?? 'missing'} for ${input.targetDate}`,
      metrics: baseMetrics,
    }
  }

  const aligned =
    dailyTotal === funnelTotal &&
    tradableCount === funnelFinalCount &&
    emergingCount === funnelEmergingCount &&
    eligibleMlCount === dailyTotal &&
    eligiblePendingCount === tradableCount

  return {
    id: 'screener_source_of_truth',
    label: 'Screener source of truth',
    status: aligned ? 'ok' : 'fail',
    summary: aligned
      ? `daily=${dailyTotal} funnel=${funnelTotal} tradable=${tradableCount} emerging=${emergingCount}`
      : `daily=${dailyTotal} funnel=${funnelTotal} tradable=${tradableCount}/${funnelFinalCount} emerging=${emergingCount}/${funnelEmergingCount} eligible_ml=${eligibleMlCount}/${dailyTotal} pending=${eligiblePendingCount}/${tradableCount}`,
    metrics: baseMetrics,
  }
}

export function buildClassificationCoverageCheck(input: {
  total: number
  missingIndustryTags: number
  tradableTotal?: number
  tradableMissingIndustryTags?: number
  researchTotal?: number
  researchMissingIndustryTags?: number
}): DataQualityCheck {
  const total = Number(input.total ?? 0)
  const missing = Number(input.missingIndustryTags ?? 0)
  const tradableTotal = Number(input.tradableTotal ?? total)
  const tradableMissing = Number(input.tradableMissingIndustryTags ?? missing)
  const researchTotal = Number(input.researchTotal ?? Math.max(0, total - tradableTotal))
  const researchMissing = Number(input.researchMissingIndustryTags ?? Math.max(0, missing - tradableMissing))
  if (total <= 0) {
    return {
      id: 'classification_coverage',
      label: 'Classification coverage',
      status: 'fail',
      summary: 'no recommendation rows to validate classification coverage',
      metrics: { total },
    }
  }

  const statusTotal = tradableTotal > 0 ? tradableTotal : total
  const statusMissing = tradableTotal > 0 ? tradableMissing : missing
  const ratio = statusMissing / Math.max(1, statusTotal)
  const status: DataQualityStatus = ratio > 0.5
    ? 'fail'
    : ratio > 0.25
      ? 'warn'
      : 'ok'

  return {
    id: 'classification_coverage',
    label: 'Classification coverage',
    status,
    summary: `tradable_industry_tags=${tradableTotal - tradableMissing}/${tradableTotal} missing=${tradableMissing}; research_missing=${researchMissing}/${researchTotal}`,
    metrics: {
      total,
      missing_industry_tags: missing,
      missing_ratio: ratio,
      tradable_total: tradableTotal,
      tradable_missing_industry_tags: tradableMissing,
      research_total: researchTotal,
      research_missing_industry_tags: researchMissing,
      status_scope: tradableTotal > 0 ? 'tradable_lane' : 'all_recommendations',
    },
  }
}

export function buildFinLabTaxonomyCoverageCheck(input: {
  latestThemeDate?: string | null
  targetDate: string
  latestThemeRows: number
  topConceptSymbols: number
  topUnmappedSymbols: number
  topOtherSymbols: number
  warnUnmappedRatio?: number
}): DataQualityCheck {
  const latestThemeRows = Number(input.latestThemeRows ?? 0)
  const topConceptSymbols = Number(input.topConceptSymbols ?? 0)
  const topUnmappedSymbols = Number(input.topUnmappedSymbols ?? 0)
  const topOtherSymbols = Number(input.topOtherSymbols ?? 0)
  const lagDays = daysBetweenDates(input.latestThemeDate, input.targetDate)
  const unmappedRatio = topConceptSymbols > 0 ? topUnmappedSymbols / topConceptSymbols : 0
  const warnUnmappedRatio = Number(input.warnUnmappedRatio ?? 0.02)
  const status: DataQualityStatus = latestThemeRows <= 0 || lagDays == null || lagDays > 0
    ? 'fail'
    : topUnmappedSymbols > 0 || topOtherSymbols > 0 || unmappedRatio > warnUnmappedRatio
      ? 'warn'
      : 'ok'
  return {
    id: 'finlab_taxonomy_coverage',
    label: 'FinLab taxonomy coverage',
    status,
    summary: `theme_date=${input.latestThemeDate ?? 'none'} lag=${lagDays ?? 'n/a'}d themes=${latestThemeRows} unmapped=${topUnmappedSymbols}/${topConceptSymbols} other=${topOtherSymbols}`,
    metrics: {
      latest_theme_date: input.latestThemeDate ?? null,
      target_date: input.targetDate,
      lag_days: lagDays,
      latest_theme_rows: latestThemeRows,
      top_concept_symbols: topConceptSymbols,
      top_unmapped_symbols: topUnmappedSymbols,
      top_other_symbols: topOtherSymbols,
      unmapped_ratio: unmappedRatio,
      warn_unmapped_ratio: warnUnmappedRatio,
      source_of_truth: 'finlab_taxonomy_tags.industry_theme + latest sector_flow.classification=industry_theme',
    },
  }
}

export function buildPendingBuyDateSanityCheck(input: {
  targetDate: string
  runTradeDate?: string | null
  sourceRecoDate?: string | null
  candidateCount?: number | null
  activeCount?: number | null
  runStatus?: string | null
  errorMessage?: string | null
}): DataQualityCheck {
  const runTradeDate = input.runTradeDate ?? null
  const sourceRecoDate = input.sourceRecoDate ?? null
  const candidateCount = Number(input.candidateCount ?? 0)
  const activeCount = Number(input.activeCount ?? 0)
  const baseMetrics = {
    target_date: input.targetDate,
    run_trade_date: runTradeDate,
    source_reco_date: sourceRecoDate,
    candidate_count: candidateCount,
    active_count: activeCount,
  }

  if (!runTradeDate) {
    return {
      id: 'pending_buy_date_sanity',
      label: 'Pending-buy date sanity',
      status: 'warn',
      summary: `no pending-buy run for ${input.targetDate}`,
      metrics: baseMetrics,
    }
  }

  if (runTradeDate !== input.targetDate) {
    return {
      id: 'pending_buy_date_sanity',
      label: 'Pending-buy date sanity',
      status: 'fail',
      summary: `pending-buy run trade_date=${runTradeDate} does not match target=${input.targetDate}`,
      metrics: baseMetrics,
    }
  }

  // The day's decision is the latest non-superseded run: an error run (setup failure or
  // premarket_no_decision) means the trading day had no executable plan.
  if (input.runStatus === 'error') {
    const reason = String(input.errorMessage ?? '').replace(/\s+/g, ' ').trim().slice(0, 200) || 'unknown'
    return {
      id: 'pending_buy_date_sanity',
      label: 'Pending-buy date sanity',
      status: 'fail',
      summary: `pending-buy run ${runTradeDate} status=error: ${reason}`,
      metrics: { ...baseMetrics, run_status: 'error' },
    }
  }

  const lagDays = daysBetweenDates(sourceRecoDate, runTradeDate)
  if (lagDays == null) {
    return {
      id: 'pending_buy_date_sanity',
      label: 'Pending-buy date sanity',
      status: 'warn',
      summary: `pending-buy run ${runTradeDate} is missing source_reco_date`,
      metrics: baseMetrics,
    }
  }

  if (lagDays <= 0) {
    return {
      id: 'pending_buy_date_sanity',
      label: 'Pending-buy date sanity',
      status: 'fail',
      summary: `pending buys must use prior recommendations; source=${sourceRecoDate} trade=${runTradeDate}`,
      metrics: { ...baseMetrics, lag_days: lagDays },
    }
  }

  if (lagDays > 7) {
    return {
      id: 'pending_buy_date_sanity',
      label: 'Pending-buy date sanity',
      status: 'warn',
      summary: `pending-buy source recommendations are stale by ${lagDays}d`,
      metrics: { ...baseMetrics, lag_days: lagDays },
    }
  }

  return {
    id: 'pending_buy_date_sanity',
    label: 'Pending-buy date sanity',
    status: 'ok',
    summary: `trade_date=${runTradeDate} source_reco_date=${sourceRecoDate} lag=${lagDays}d candidates=${candidateCount} active=${activeCount}`,
    metrics: { ...baseMetrics, lag_days: lagDays },
  }
}

export function buildSurfaceRoleConsistencyCheck(input: {
  recommendationRole?: string | null
  pendingBuyRole?: string | null
}): DataQualityCheck {
  const recommendationRole = input.recommendationRole ?? null
  const pendingBuyRole = input.pendingBuyRole ?? null
  const ok = recommendationRole === 'recommendation_candidate' && pendingBuyRole === 'execution_pool'
  return {
    id: 'surface_role_consistency',
    label: 'Dashboard/Bot source roles',
    status: ok ? 'ok' : 'fail',
    summary: ok
      ? 'recommendation cards and pending-buy cards use distinct source roles'
      : `invalid source roles recommendation=${recommendationRole ?? 'missing'} pending_buy=${pendingBuyRole ?? 'missing'}`,
    metrics: {
      recommendation_role: recommendationRole,
      pending_buy_role: pendingBuyRole,
    },
  }
}

export function buildBoardLaneContractCheck(input: {
  emergingRecommendations: number
  pendingBuyEmergingLike: number
}): DataQualityCheck {
  const emergingRecommendations = Number(input.emergingRecommendations ?? 0)
  const pendingBuyEmergingLike = Number(input.pendingBuyEmergingLike ?? 0)
  return {
    id: 'board_lane_contract',
    label: 'Board lane contract',
    status: pendingBuyEmergingLike > 0 ? 'fail' : 'ok',
    summary: pendingBuyEmergingLike > 0
      ? `${pendingBuyEmergingLike} emerging-style pending buys detected`
      : `emerging watchlist=${emergingRecommendations}; pending buys contain no emerging-style rows`,
    metrics: {
      emerging_recommendations: emergingRecommendations,
      pending_buy_emerging_like: pendingBuyEmergingLike,
    },
  }
}

export function buildPendingBuyAllocatorOwnerCheck(input: {
  activeCount: number
  l4SparseFinalBuyCount: number
  invalidAllocatorCount: number
  watchSourceCount: number
  missingRecommendationCount: number
}): DataQualityCheck {
  const activeCount = Number(input.activeCount ?? 0)
  const l4SparseFinalBuyCount = Number(input.l4SparseFinalBuyCount ?? 0)
  const invalidAllocatorCount = Number(input.invalidAllocatorCount ?? 0)
  const watchSourceCount = Number(input.watchSourceCount ?? 0)
  const missingRecommendationCount = Number(input.missingRecommendationCount ?? 0)
  const failed = invalidAllocatorCount > 0 || watchSourceCount > 0 || missingRecommendationCount > 0
  return {
    id: 'pending_buy_l4_allocator_owner',
    label: 'Pending-buy L4 allocator owner',
    status: failed ? 'fail' : 'ok',
    summary: failed
      ? `pending buys must be L4 sparse final BUY only; invalid=${invalidAllocatorCount} watch=${watchSourceCount} missing_reco=${missingRecommendationCount}`
      : `active=${activeCount}; l4_sparse_final_buy=${l4SparseFinalBuyCount}; no executable watch fallback`,
    metrics: {
      active_count: activeCount,
      l4_sparse_final_buy_count: l4SparseFinalBuyCount,
      pending_buy_invalid_allocator_count: invalidAllocatorCount,
      pending_buy_watch_source_count: watchSourceCount,
      pending_buy_missing_recommendation_count: missingRecommendationCount,
    },
  }
}

export function buildRecommendationDecisionAvailabilityCheck(input: {
  observedDays: number
  upstreamSignalDays: number
  recentStrandedDays: number
  consecutiveStrandedDays: number
  finalBuyRows: number
  potentialBuyRows: number
  latestUpstreamFormalBuyCount: number
  latestFinalBuyCount: number
  latestPotentialBuyCount: number
  latestDate?: string | null
  queryError?: string | null
}): DataQualityCheck {
  const observedDays = Number(input.observedDays ?? 0)
  const upstreamSignalDays = Number(input.upstreamSignalDays ?? 0)
  const recentStrandedDays = Number(input.recentStrandedDays ?? 0)
  const consecutiveStrandedDays = Number(input.consecutiveStrandedDays ?? 0)
  const latestUpstreamFormalBuyCount = Number(input.latestUpstreamFormalBuyCount ?? 0)
  const latestFinalBuyCount = Number(input.latestFinalBuyCount ?? 0)
  const latestPotentialBuyCount = Number(input.latestPotentialBuyCount ?? 0)
  const latestDecisionCount = latestFinalBuyCount + latestPotentialBuyCount
  const status: DataQualityStatus = input.queryError || observedDays <= 0
    ? 'fail'
    : latestUpstreamFormalBuyCount <= 0 || latestDecisionCount > 0
    ? 'ok'
    : consecutiveStrandedDays >= 3
      ? 'fail'
      : 'warn'
  return {
    id: 'recommendation_decision_availability',
    label: 'Recommendation decision availability',
    status,
    summary: input.queryError
      ? `availability query failed: ${input.queryError}`
      : status === 'ok'
      ? `latest=${input.latestDate ?? 'missing'} upstream=${latestUpstreamFormalBuyCount} BUY=${latestFinalBuyCount} potential=${latestPotentialBuyCount}`
      : `formal upstream BUY evidence stranded for ${consecutiveStrandedDays} consecutive sessions; latest decisions=0`,
    metrics: {
      latest_date: input.latestDate ?? null,
      observed_days: observedDays,
      upstream_signal_days: upstreamSignalDays,
      recent_stranded_days: recentStrandedDays,
      consecutive_stranded_days: consecutiveStrandedDays,
      final_buy_rows: Number(input.finalBuyRows ?? 0),
      potential_buy_rows: Number(input.potentialBuyRows ?? 0),
      latest_upstream_formal_buy_count: latestUpstreamFormalBuyCount,
      latest_final_buy_count: latestFinalBuyCount,
      latest_potential_buy_count: latestPotentialBuyCount,
      failure_slo: '3_consecutive_trading_sessions_with_formal_upstream_buy_and_zero_buy_or_potential',
      potential_buy_execution_contract: 'non_executable_has_buy_signal_zero',
      query_error: input.queryError ?? null,
    },
  }
}

function normalizedDate(value: string | null | undefined): string | null {
  const raw = String(value ?? '').trim()
  return raw ? raw.slice(0, 10) : null
}

export function buildMarketDashboardMaterializationCheck(input: {
  targetDate: string
  sources: MarketDashboardMaterializationSource[]
}): DataQualityCheck {
  const items = input.sources.map((source) => {
    const rows = Math.max(0, Math.trunc(Number(source.rows ?? 0)))
    const latestDate = normalizedDate(source.latestDate)
    const lagDays = daysBetweenDates(latestDate, input.targetDate)
    const required = source.required !== false
    let status: DataQualityStatus = 'ok'
    let rootCause = source.rootCause ?? null

    if (rows <= 0 || !latestDate) {
      status = required ? 'fail' : 'warn'
      rootCause = rootCause ?? 'not_materialized'
    } else if (lagDays == null || lagDays > source.failLagDays) {
      status = required ? 'fail' : 'warn'
      rootCause = rootCause ?? 'stale_materialization'
    } else if (lagDays > source.warnLagDays) {
      status = 'warn'
      rootCause = rootCause ?? 'freshness_lag'
    } else if (!required && rootCause && !['ok', 'ready', 'fresh'].includes(String(rootCause).toLowerCase())) {
      status = 'warn'
    }

    return {
      key: source.key,
      label: source.label,
      status,
      rows,
      latest_date: latestDate,
      lag_days: lagDays,
      warn_lag_days: source.warnLagDays,
      fail_lag_days: source.failLagDays,
      required,
      source: source.source,
      scope: source.scope ?? 'market_dashboard',
      root_cause: rootCause,
    }
  })

  const failItems = items.filter((item) => item.status === 'fail')
  const warnItems = items.filter((item) => item.status === 'warn')
  const status: DataQualityStatus = failItems.length ? 'fail' : warnItems.length ? 'warn' : 'ok'

  return {
    id: 'market_dashboard_materialization',
    label: 'Market dashboard materialization',
    status,
    summary: status === 'ok'
      ? 'homepage market dashboard sources are materialized'
      : `market dashboard gaps fail=${failItems.length} warn=${warnItems.length}`,
    metrics: {
      target_date: input.targetDate,
      materialization_checks: items,
      missing_required: failItems.map((item) => item.key),
      stale_or_optional_gaps: warnItems.map((item) => item.key),
      source_of_truth: [
        'canonical_market_daily',
        'canonical_market_index_daily',
        'canonical_futures_daily',
        'canonical_market_summary_daily',
        'canonical_institutional_amount_daily',
        'canonical_regime_context_daily',
        'external_evidence_items',
      ],
    },
  }
}

function buildSchemaCheck(columns: string[]): DataQualityCheck {
  const required = [
    'date',
    'stock_id',
    'symbol',
    'rank',
    'score',
    'signal',
    'confidence',
    'chip_score',
    'tech_score',
    'momentum_score',
    'ml_score',
    'alpha_context',
    'alpha_allocation',
    'ml_vote_summary',
    'score_components',
  ]
  const missing = required.filter((column) => !columns.includes(column))
  return {
    id: 'daily_recommendations_schema',
    label: 'Recommendation schema',
    status: missing.length ? 'fail' : 'ok',
    summary: missing.length ? `missing columns: ${missing.join(', ')}` : 'daily_recommendations schema ok',
    metrics: { required_columns: required, missing_columns: missing },
  }
}

export function buildDatasetSnapshotManifestCheck(input: {
  targetDate: string
  priceHotWindow: number
  technicalHotWindow: number
  chipHotWindow: number
  backtestComputeSnapshot: number
  priceHistoryComputeSnapshot: number
  pipelineReport: number
  screenerReport: number
  total: number
  latestD1ServingManifestAt?: string | null
  latestGcsComputeManifestAt?: string | null
  latestR2ReportManifestAt?: string | null
}): DataQualityCheck {
  const missingServing = [
    input.priceHotWindow > 0 ? null : 'price_hot_window',
    input.technicalHotWindow > 0 ? null : 'technical_indicator_hot_window',
    input.chipHotWindow > 0 ? null : 'chip_hot_window',
  ].filter(Boolean)
  const missingArtifacts = [
    input.backtestComputeSnapshot > 0 ? null : 'backtest_dataset_compute',
    input.priceHistoryComputeSnapshot > 0 ? null : 'price_history_compute',
    input.pipelineReport > 0 ? null : 'pipeline_run_report_r2',
    input.screenerReport > 0 ? null : 'screener_run_report_r2',
  ].filter(Boolean)
  const status: DataQualityStatus = missingServing.length ? 'fail' : missingArtifacts.length ? 'warn' : 'ok'
  const summary = status === 'ok'
    ? `D1 serving manifests and object-store artifacts ready for ${input.targetDate}`
    : missingServing.length
      ? `source-of-truth D1 serving manifests missing: ${missingServing.join(', ')}`
      : `D1 serving manifests ready; object-store artifacts pending: ${missingArtifacts.join(', ')}`

  return {
    id: 'dataset_snapshot_manifest',
    label: 'Dataset snapshot manifest',
    status,
    summary,
    metrics: {
      target_date: input.targetDate,
      manifest_total: input.total,
      missing_serving_manifests: missingServing,
      pending_object_artifacts: missingArtifacts,
      source_snapshot_frequency: {
        d1_serving: 'after indicator queue finalize',
        r2_report: 'after screener/pipeline callback',
        gcs_compute: 'after daily_pipeline_v2 write_d1',
      },
      latest_manifest_at: {
        d1_serving: input.latestD1ServingManifestAt ?? null,
        gcs_compute: input.latestGcsComputeManifestAt ?? null,
        r2_report: input.latestR2ReportManifestAt ?? null,
      },
      price_hot_window_manifest: input.priceHotWindow,
      technical_indicator_hot_window_manifest: input.technicalHotWindow,
      chip_hot_window_manifest: input.chipHotWindow,
      backtest_compute_snapshot_manifest: input.backtestComputeSnapshot,
      price_history_compute_snapshot_manifest: input.priceHistoryComputeSnapshot,
      pipeline_report_manifest: input.pipelineReport,
      screener_report_manifest: input.screenerReport,
    },
  }
}

export function buildRetrainFollowupClosureCheck(input: {
  awaiting: number
  stale: number
  oldestAt?: string | null
  latestAt?: string | null
}): DataQualityCheck {
  const awaiting = Number(input.awaiting ?? 0)
  const stale = Number(input.stale ?? 0)
  const status: DataQualityStatus = stale > 0 ? 'fail' : awaiting > 0 ? 'warn' : 'ok'
  return {
    id: 'retrain_followup_closure',
    label: 'Monthly retrain followup closure',
    status,
    summary: status === 'ok'
      ? 'No monthly retrain run is waiting for Modal followup.'
      : stale > 0
        ? `monthly retrain followup appears orphaned stale=${stale}/${awaiting}`
        : `monthly retrain followup still in flight awaiting=${awaiting}`,
    metrics: {
      awaiting_modal_followup: awaiting,
      stale_4h: stale,
      oldest_awaiting_at: input.oldestAt ?? null,
      latest_awaiting_at: input.latestAt ?? null,
      stale_rule: 'status=orchestrator_dispatched + downstream_notes=await_modal_followup + age>4h',
    },
  }
}

async function firstCount(db: D1Database, sql: string, ...binds: unknown[]): Promise<CountRow> {
  return await db.prepare(sql).bind(...binds).first<CountRow>() ?? {}
}

async function latestTableStats(db: D1Database, table: string, dateColumn = 'date'): Promise<CountRow> {
  const latest = await firstCount(db, `SELECT MAX(${dateColumn}) AS latest_date FROM ${table}`)
  if (!latest.latest_date) return { latest_date: null, rows_on_latest: 0 }
  const count = await firstCount(db, `SELECT COUNT(*) AS count FROM ${table} WHERE ${dateColumn} = ?`, latest.latest_date)
  return { latest_date: latest.latest_date, rows_on_latest: Number(count.count ?? 0) }
}

interface RecommendationClassificationRow {
  symbol: string
  recommendation_lane?: string | null
}

interface PendingBuyAuditRunRow {
  id: number
  trade_date: string
  source_reco_date?: string | null
  candidate_count?: number | null
  status?: string | null
  error_message?: string | null
}

interface PendingBuyAuditItemRow {
  symbol: string
  signal?: string | null
  source?: string | null
}

interface PendingBuyAuditRecommendationRow {
  symbol: string
  has_buy_signal?: number | null
  alpha_allocation?: string | null
}

interface BoardRecommendationRow {
  stock_id?: number | null
  symbol: string
}

interface CoreStockMarketRow {
  id: number
  symbol: string
  market?: string | null
}

interface PendingBuyBoardRow {
  symbol: string
  source_reco_date?: string | null
  trade_date: string
}

export interface PriceShapeRow {
  stock_id: number
  open?: number | null
  avg_price?: number | null
}

async function loadClassificationStats(
  coreDb: D1Database,
  marketDb: D1Database,
  targetDate: string,
): Promise<CountRow> {
  const [recommendationResult, industryTagResult] = await Promise.all([
    coreDb.prepare(`
      SELECT symbol, recommendation_lane
        FROM daily_recommendations
       WHERE date = ?
    `).bind(targetDate).all<RecommendationClassificationRow>(),
    marketDb.prepare(`
      SELECT DISTINCT symbol
        FROM finlab_taxonomy_tags
       WHERE tag_type = 'industry'
         AND source = 'finlab.security_categories'
    `).all<{ symbol: string }>(),
  ])
  const recommendations = recommendationResult.results ?? []
  const taggedSymbols = new Set((industryTagResult.results ?? []).map((row) => row.symbol))
  let missingIndustryTags = 0
  let tradableTotal = 0
  let tradableMissingIndustryTags = 0
  let researchTotal = 0
  let researchMissingIndustryTags = 0
  for (const row of recommendations) {
    const missing = !taggedSymbols.has(row.symbol)
    if (missing) missingIndustryTags += 1
    if (row.recommendation_lane === 'tradable') {
      tradableTotal += 1
      if (missing) tradableMissingIndustryTags += 1
    } else if (row.recommendation_lane != null) {
      researchTotal += 1
      if (missing) researchMissingIndustryTags += 1
    }
  }
  return {
    total: recommendations.length,
    missing_industry_tags: missingIndustryTags,
    tradable_total: tradableTotal,
    tradable_missing_industry_tags: tradableMissingIndustryTags,
    research_total: researchTotal,
    research_missing_industry_tags: researchMissingIndustryTags,
  }
}

function parseJsonRecord(value: unknown): Record<string, unknown> | null {
  if (value && typeof value === 'object' && !Array.isArray(value)) return value as Record<string, unknown>
  if (typeof value !== 'string' || !value.trim()) return null
  try {
    const parsed = JSON.parse(value)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as Record<string, unknown>
      : null
  } catch {
    return null
  }
}

export async function loadPendingBuyStats(
  coreDb: D1Database,
  paperDb: D1Database,
  targetDate: string,
): Promise<CountRow> {
  const run = await paperDb.prepare(`
    SELECT id, trade_date, source_reco_date, candidate_count, status, error_message
      FROM pending_buy_runs
     WHERE trade_date = ?
       AND COALESCE(status, '') <> 'superseded'
     ORDER BY id DESC
     LIMIT 1
  `).bind(targetDate).first<PendingBuyAuditRunRow>()
  if (!run) return {}

  const sourceRecoDate = run.source_reco_date ?? run.trade_date
  const [itemResult, recommendationResult] = await Promise.all([
    paperDb.prepare(`
      SELECT symbol, signal, source
        FROM pending_buy_items
       WHERE run_id = ?
         AND COALESCE(execution_status, 'pending') NOT IN ('filled', 'skipped', 'cancelled', 'expired')
    `).bind(run.id).all<PendingBuyAuditItemRow>(),
    coreDb.prepare(`
      SELECT symbol, has_buy_signal, alpha_allocation
        FROM daily_recommendations
       WHERE date = ?
    `).bind(sourceRecoDate).all<PendingBuyAuditRecommendationRow>(),
  ])
  const items = itemResult.results ?? []
  const recommendationBySymbol = new Map(
    (recommendationResult.results ?? []).map((row) => [row.symbol, row]),
  )
  let l4SparseFinalBuyCount = 0
  let invalidAllocatorCount = 0
  let watchSourceCount = 0
  let missingRecommendationCount = 0
  for (const item of items) {
    const recommendation = recommendationBySymbol.get(item.symbol)
    const allocation = parseJsonRecord(recommendation?.alpha_allocation)
    const validAllocator = recommendation != null
      && Number(recommendation.has_buy_signal ?? 0) === 1
      && Number(allocation?.selected ?? 0) === 1
      && String(allocation?.engine ?? '') === 'sparse_tangent_inverse_risk'
    if (validAllocator) l4SparseFinalBuyCount += 1
    else invalidAllocatorCount += 1
    if (
      String(item.signal ?? '').toUpperCase() === 'WATCH_BUY'
      || String(item.source ?? '').toLowerCase().includes('watch')
    ) watchSourceCount += 1
    if (!recommendation) missingRecommendationCount += 1
  }
  return {
    run_trade_date: run.trade_date,
    source_reco_date: run.source_reco_date ?? null,
    candidate_count: Number(run.candidate_count ?? 0),
    run_status: run.status ?? null,
    run_error_message: run.error_message ?? null,
    active_count: items.length,
    l4_sparse_final_buy_count: l4SparseFinalBuyCount,
    pending_buy_invalid_allocator_count: invalidAllocatorCount,
    pending_buy_watch_source_count: watchSourceCount,
    pending_buy_missing_recommendation_count: missingRecommendationCount,
  }
}

/**
 * Latest stock_prices row on or before the cutoff for each id (binds: JSON array of ids, cutoff).
 * The former ROW_NUMBER() OVER (PARTITION BY stock_id ORDER BY date DESC) read every row of each
 * stock up to the cutoff (~130k reads per run, 17.5B over 31 days); each id is now one backward
 * seek on idx_prices_stock_date plus one rowid lookup (rowid is the id column). UNIQUE(stock_id,
 * date) leaves one row per date, and an id with no row on or before the cutoff yields nothing,
 * as rn = 1 did.
 */
export const LATEST_PRICE_SHAPES_SQL = `
  SELECT sp.stock_id, sp.open, sp.avg_price
    FROM json_each(?) AS ids
    CROSS JOIN stock_prices AS sp
   WHERE sp.rowid = (
           SELECT latest.rowid
             FROM stock_prices AS latest
            WHERE latest.stock_id = ids.value
              AND latest.date <= ?
            ORDER BY latest.date DESC
            LIMIT 1
         )
`

export async function loadLatestPriceShapes(
  marketDb: D1Database,
  cutoffDate: string,
  stockIds: number[],
): Promise<Map<number, PriceShapeRow>> {
  const uniqueIds = [...new Set(stockIds.filter((value) => Number.isFinite(value) && value > 0))]
  const output = new Map<number, PriceShapeRow>()
  if (uniqueIds.length === 0) return output
  const result = await marketDb.prepare(LATEST_PRICE_SHAPES_SQL)
    .bind(JSON.stringify(uniqueIds), cutoffDate)
    .all<PriceShapeRow>()
  for (const row of result.results ?? []) output.set(Number(row.stock_id), row)
  return output
}

export async function loadBoardLaneStats(
  coreDb: D1Database,
  marketDb: D1Database,
  paperDb: D1Database,
  targetDate: string,
): Promise<CountRow> {
  const [recommendationResult, stockResult, pendingBuyResult] = await Promise.all([
    coreDb.prepare(`
      SELECT stock_id, symbol
        FROM daily_recommendations
       WHERE date = ?
    `).bind(targetDate).all<BoardRecommendationRow>(),
    // Exact venue owner first: ROTC is stored as market=OTC.
    coreDb.prepare('SELECT id, symbol, COALESCE(listing_market, market) AS market FROM stocks').all<CoreStockMarketRow>(),
    paperDb.prepare(`
      SELECT i.symbol, r.source_reco_date, r.trade_date
        FROM pending_buy_runs r
        JOIN pending_buy_items i ON i.run_id = r.id
       WHERE r.trade_date = ?
         AND COALESCE(r.status, '') <> 'superseded'
    `).bind(targetDate).all<PendingBuyBoardRow>(),
  ])
  const recommendations = recommendationResult.results ?? []
  const pendingBuys = pendingBuyResult.results ?? []
  const stocks = stockResult.results ?? []
  const stockById = new Map(stocks.map((row) => [Number(row.id), row]))
  const stockBySymbol = new Map(stocks.map((row) => [row.symbol, row]))
  const stockIdsByDate = new Map<string, Set<number>>()
  const addStockId = (date: string, stockId: number | null | undefined) => {
    if (!stockId || !Number.isFinite(stockId)) return
    const ids = stockIdsByDate.get(date) ?? new Set<number>()
    ids.add(Number(stockId))
    stockIdsByDate.set(date, ids)
  }
  for (const row of recommendations) addStockId(targetDate, row.stock_id ?? stockBySymbol.get(row.symbol)?.id)
  for (const row of pendingBuys) {
    addStockId(row.source_reco_date ?? row.trade_date, stockBySymbol.get(row.symbol)?.id)
  }
  const pricesByDate = new Map<string, Map<number, PriceShapeRow>>()
  await Promise.all([...stockIdsByDate.entries()].map(async ([date, ids]) => {
    pricesByDate.set(date, await loadLatestPriceShapes(marketDb, date, [...ids]))
  }))
  const isEmergingLike = (stock: CoreStockMarketRow | undefined, date: string): boolean => {
    if (!stock) return false
    const market = String(stock.market ?? '').toUpperCase()
    if (market === 'EMERGING' || market === 'ESB' || market === 'ROTC') return true
    const price = pricesByDate.get(date)?.get(Number(stock.id))
    return Boolean(price && price.open == null && price.avg_price != null)
  }
  const emergingRecommendations = recommendations.reduce((count, row) => {
    const stock = row.stock_id ? stockById.get(Number(row.stock_id)) : stockBySymbol.get(row.symbol)
    return count + (isEmergingLike(stock, targetDate) ? 1 : 0)
  }, 0)
  const pendingBuyEmergingLike = pendingBuys.reduce((count, row) => {
    const date = row.source_reco_date ?? row.trade_date
    return count + (isEmergingLike(stockBySymbol.get(row.symbol), date) ? 1 : 0)
  }, 0)
  return {
    emerging_recommendations: emergingRecommendations,
    pending_buy_emerging_like: pendingBuyEmergingLike,
  }
}

export function buildLongHaltedHoldingsCheck(
  haltedHoldings: readonly HaltedHoldingRecord[],
  thresholdTradingDays: number = HALTED_HOLDING_LONG_REMINDER_TRADING_DAYS,
): DataQualityCheck {
  const longHalted = haltedHoldings
    .filter((row) => row.halted_trading_days > thresholdTradingDays)
    .sort((a, b) => b.halted_trading_days - a.halted_trading_days || a.symbol.localeCompare(b.symbol))
  const maxDays = haltedHoldings.reduce((max, row) => Math.max(max, row.halted_trading_days), 0)
  if (longHalted.length === 0) {
    return {
      id: 'halted_holdings_duration',
      label: 'Long-halted holdings',
      status: 'ok',
      summary: haltedHoldings.length === 0
        ? 'No confirmed halted holdings'
        : `${haltedHoldings.length} halted holding(s), max ${maxDays} trading days (<= ${thresholdTradingDays})`,
      metrics: {
        threshold_trading_days: thresholdTradingDays,
        halted_count: haltedHoldings.length,
        over_threshold_count: 0,
        max_halted_trading_days: maxDays,
        long_halted_holdings: [],
      },
    }
  }
  const details = longHalted
    .map((row) => `${row.symbol} ${row.halted_trading_days} trading days (since ${row.halt_start_date}, mark ${row.price_date})`)
    .join('; ')
  return {
    id: 'halted_holdings_duration',
    label: 'Long-halted holdings',
    // Reminder only (Card #208 §2.5): never 'fail', never blocks trading.
    status: 'warn',
    summary: `Long-halted holding reminder (> ${thresholdTradingDays} trading days): ${details}`,
    metrics: {
      threshold_trading_days: thresholdTradingDays,
      halted_count: haltedHoldings.length,
      over_threshold_count: longHalted.length,
      max_halted_trading_days: maxDays,
      long_halted_holdings: longHalted.map(toHaltedHoldingEvidence),
    },
  }
}

export async function buildDataQualityReport(env: Bindings, options: { date?: string } = {}) {
  const targets = await resolveDataQualityTargetDates(env.KV, options.date)
  // The report's date: everything but the evening-chain data groups below is judged against it.
  const targetDate = targets.price
  const expectedModels = await publishedAlphaModelOrder(databaseForDataDomain(env, 'learning'))
  const expectedModelPlaceholders = expectedModels.map(() => '?').join(',')
  const coreDb = databaseForDataDomain(env, 'core')
  const marketDb = databaseForDataDomain(env, 'market')
  const learningDb = databaseForDataDomain(env, 'learning')
  const opsDb = databaseForDataDomain(env, 'ops')
  const paperDb = databaseForDataDomain(env, 'paper')

  const [
    priceStats,
    chipStats,
    tiStats,
    recommendationStats,
    screenerSeedStats,
    classificationStats,
    rrgTaxonomyStats,
    screenerFunnelStats,
    pendingBuyStats,
    boardLaneStats,
    predictionGroups,
    featureVersionStats,
    modelIcEvidence,
    schemaRows,
    datasetManifestStats,
    themeSignalStats,
    stockThemeFeatureStats,
    retrainFollowupStats,
    marketIndexTwiiStats,
    marketIndexTwoiiStats,
    futuresDayStats,
    canonicalMarketDailyOverviewStats,
    marketSummaryStats,
    institutionalAmountStats,
    pcrStats,
    largeTraderStats,
    businessSignalStats,
    gdeltStats,
    gdeltQualityStats,
  ] = await Promise.all([
    latestTableStats(marketDb, 'stock_prices'),
    latestTableStats(marketDb, 'chip_data'),
    latestTableStats(marketDb, 'technical_indicators'),
    firstCount(
      coreDb,
      `SELECT COUNT(*) AS total,
              SUM(CASE WHEN score_components LIKE '%score_v2%' THEN 1 ELSE 0 END) AS score_v2_count,
              SUM(CASE WHEN signal IS NOT NULL AND signal <> '' THEN 1 ELSE 0 END) AS signal_count,
              SUM(CASE WHEN confidence IS NOT NULL THEN 1 ELSE 0 END) AS confidence_count
       FROM daily_recommendations WHERE date = ?`,
      targetDate,
    ),
    firstCount(
      coreDb,
      `SELECT COUNT(*) AS total,
              SUM(CASE WHEN sector IS NULL OR TRIM(sector) = '' OR sector IN (?, ?) OR industry IS NULL OR TRIM(industry) = '' OR industry IN (?, ?) THEN 1 ELSE 0 END) AS unclassified,
              SUM(CASE WHEN score IS NULL OR score < 0 OR score > 100 THEN 1 ELSE 0 END) AS invalid_scores,
              SUM(CASE WHEN score_components IS NULL OR score_components NOT LIKE '%score_v2%' THEN 1 ELSE 0 END) AS missing_components,
              SUM(CASE WHEN reason IS NULL OR reason = '' THEN 1 ELSE 0 END) AS missing_reasons,
              SUM(CASE WHEN current_price IS NOT NULL AND current_price > 0 THEN 1 ELSE 0 END) AS current_price_valid,
              SUM(CASE WHEN recommendation_lane = 'tradable' THEN 1 ELSE 0 END) AS tradable_count,
              SUM(CASE WHEN recommendation_lane = 'emerging_watchlist' THEN 1 ELSE 0 END) AS emerging_watchlist_count,
              SUM(CASE WHEN COALESCE(eligible_for_ml, 0) = 1 THEN 1 ELSE 0 END) AS eligible_ml_count,
              SUM(CASE WHEN COALESCE(eligible_for_pending_buy, 0) = 1 THEN 1 ELSE 0 END) AS eligible_pending_count,
              AVG(score) AS avg_score,
              MIN(score) AS min_score,
              MAX(score) AS max_score,
              SUM(CASE WHEN score >= 90 THEN 1 ELSE 0 END) AS high_score_count,
              SUM(CASE WHEN score >= 100 THEN 1 ELSE 0 END) AS perfect_score_count
       FROM daily_recommendations WHERE date = ?`,
      UNCLASSIFIED_LABEL,
      UNCLASSIFIED_EN_LABEL,
      UNCLASSIFIED_LABEL,
      UNCLASSIFIED_EN_LABEL,
      targetDate,
    ),
    loadClassificationStats(coreDb, marketDb, targetDate).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest_theme_date AS (
         SELECT MAX(date) AS latest_theme_date
           FROM sector_flow
          WHERE classification = 'industry_theme'
            AND quadrant IS NOT NULL
       ),
       latest_theme AS (
         SELECT sector
           FROM sector_flow
          WHERE classification = 'industry_theme'
            AND quadrant IS NOT NULL
            AND date = (SELECT latest_theme_date FROM latest_theme_date)
       ),
       ranked_concepts AS (
         SELECT st.symbol,
                st.tag,
                lt.sector AS matched_theme,
                ROW_NUMBER() OVER (
                  PARTITION BY st.symbol
                  ORDER BY CASE WHEN lt.sector IS NOT NULL THEN 0 ELSE 1 END,
                           st.weight DESC,
                           st.tag ASC
                ) AS rn
           FROM finlab_taxonomy_tags st
           LEFT JOIN latest_theme lt ON lt.sector = st.tag
          WHERE st.tag_type = 'industry_theme'
            AND st.source = 'finlab.security_industry_themes'
       )
       SELECT
         (SELECT latest_theme_date FROM latest_theme_date) AS latest_theme_date,
         (SELECT COUNT(*) FROM latest_theme) AS latest_theme_rows,
         COUNT(*) AS top_concept_symbols,
         SUM(CASE WHEN rc.matched_theme IS NULL THEN 1 ELSE 0 END) AS top_unmapped_symbols,
         SUM(CASE WHEN rc.tag = '其他' THEN 1 ELSE 0 END) AS top_other_symbols
        FROM ranked_concepts rc
       WHERE rc.rn = 1`,
    ).catch((): CountRow => ({})),
    firstCount(
      opsDb,
      `SELECT run_id AS funnel_run_id,
              status AS funnel_status,
              final_count AS funnel_final_count,
              emerging_count AS funnel_emerging_count,
              candidate_count AS funnel_candidate_count,
              universe_count AS funnel_universe_count,
              created_at AS funnel_created_at
         FROM screener_funnel_runs
        WHERE date = ?
        ORDER BY created_at DESC
        LIMIT 1`,
      targetDate,
    ).catch((): CountRow => ({})),
    loadPendingBuyStats(coreDb, paperDb, targetDate).catch((): CountRow => ({})),
    loadBoardLaneStats(coreDb, marketDb, paperDb, targetDate).catch((): CountRow => ({})),
    learningDb.prepare(
      `SELECT model_name, COUNT(*) AS count, COUNT(DISTINCT stock_id) AS stocks
       FROM predictions
       WHERE prediction_date = ?
       GROUP BY model_name ORDER BY model_name`,
    ).bind(targetDate).all<PredictionCoverageRow>(),
    firstCount(
      learningDb,
      `SELECT COUNT(*) AS total,
              SUM(CASE WHEN feature_version IS NULL OR TRIM(feature_version) = '' THEN 1 ELSE 0 END) AS missing_feature_version,
              COUNT(DISTINCT CASE WHEN feature_version IS NOT NULL AND TRIM(feature_version) <> '' THEN feature_version END) AS distinct_feature_versions
       FROM predictions
       WHERE prediction_date = ?`,
      targetDate,
    ).catch((): CountRow => ({})),
    learningDb.prepare(modelIcEvidenceSql(expectedModelPlaceholders))
      .bind(...expectedModels, ...expectedModels).all<ModelIcEvidenceRow>(),
    coreDb.prepare('PRAGMA table_info(daily_recommendations)').all<{ name: string }>(),
    firstCount(
      learningDb,
      `SELECT COUNT(*) AS manifest_total,
              SUM(CASE WHEN kind = 'price_hot_window' AND access_tier = 'serving' AND status = 'ready' THEN 1 ELSE 0 END) AS price_hot_window_manifest,
              SUM(CASE WHEN kind = 'technical_indicator_hot_window' AND access_tier = 'serving' AND status = 'ready' THEN 1 ELSE 0 END) AS technical_indicator_hot_window_manifest,
              SUM(CASE WHEN kind = 'chip_hot_window' AND access_tier = 'serving' AND status = 'ready' THEN 1 ELSE 0 END) AS chip_hot_window_manifest,
              SUM(CASE WHEN kind = 'backtest_dataset' AND access_tier = 'compute' AND status = 'ready' THEN 1 ELSE 0 END) AS backtest_compute_snapshot_manifest,
              SUM(CASE WHEN kind = 'price_history' AND access_tier = 'compute' AND status = 'ready' THEN 1 ELSE 0 END) AS price_history_compute_snapshot_manifest,
              SUM(CASE WHEN kind = 'pipeline_run_report' AND access_tier = 'report' AND status = 'ready' THEN 1 ELSE 0 END) AS pipeline_report_manifest,
              SUM(CASE WHEN kind = 'screener_run_report' AND access_tier = 'report' AND status = 'ready' THEN 1 ELSE 0 END) AS screener_report_manifest,
              MAX(CASE WHEN access_tier = 'serving' AND status = 'ready' THEN created_at ELSE NULL END) AS latest_d1_serving_manifest_at,
              MAX(CASE WHEN access_tier = 'compute' AND status = 'ready' THEN created_at ELSE NULL END) AS latest_gcs_compute_manifest_at,
              MAX(CASE WHEN access_tier = 'report' AND status = 'ready' THEN created_at ELSE NULL END) AS latest_r2_report_manifest_at
         FROM dataset_snapshots
        WHERE business_date = ?`,
      targetDate,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `SELECT COUNT(*) AS theme_signal_total,
              COUNT(DISTINCT source) AS theme_signal_sources,
              MAX(generated_at) AS theme_signal_latest_generated_at
         FROM theme_signals
        WHERE date = ?`,
      targetDate,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `SELECT COUNT(*) AS stock_theme_feature_total,
              COUNT(DISTINCT symbol) AS stock_theme_feature_symbols,
              MAX(generated_at) AS stock_theme_feature_latest_generated_at
         FROM stock_theme_features
        WHERE date = ?`,
      targetDate,
    ).catch((): CountRow => ({})),
    firstCount(
      opsDb,
      `SELECT COUNT(*) AS awaiting_retrain_followup,
              SUM(CASE WHEN julianday(received_at) < julianday('now') - (4.0 / 24.0) THEN 1 ELSE 0 END) AS stale_retrain_followup,
              MIN(received_at) AS oldest_retrain_followup_at,
              MAX(received_at) AS latest_retrain_followup_at
         FROM webhook_log
        WHERE action = 'retrain_followup'
          AND status = 'orchestrator_dispatched'
          AND downstream_notes = 'await_modal_followup'`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest AS (
         SELECT MAX(date) AS latest_date
           FROM canonical_market_index_daily
          WHERE symbol IN ('TWII', 'TAIEX')
       )
       SELECT (SELECT latest_date FROM latest) AS latest_date,
              COUNT(*) AS rows_on_latest
         FROM canonical_market_index_daily
        WHERE symbol IN ('TWII', 'TAIEX')
          AND date = (SELECT latest_date FROM latest)`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest AS (
         SELECT MAX(date) AS latest_date
           FROM canonical_market_index_daily
          WHERE symbol IN ('TWOII', 'OTC', 'TPEX')
       )
       SELECT (SELECT latest_date FROM latest) AS latest_date,
              COUNT(*) AS rows_on_latest
         FROM canonical_market_index_daily
        WHERE symbol IN ('TWOII', 'OTC', 'TPEX')
          AND date = (SELECT latest_date FROM latest)`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest AS (
         SELECT MAX(date) AS latest_date
           FROM canonical_futures_daily
          WHERE symbol IN ('TXF', 'TX')
            AND session = 'day'
       )
       SELECT (SELECT latest_date FROM latest) AS latest_date,
              COUNT(*) AS rows_on_latest
         FROM canonical_futures_daily
        WHERE symbol IN ('TXF', 'TX')
          AND session = 'day'
          AND date = (SELECT latest_date FROM latest)`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH ordered_dates AS (
         SELECT date
           FROM canonical_market_daily
          WHERE market_segment = 'LISTED_OTC'
          GROUP BY date
          ORDER BY date DESC
          LIMIT 2
       ),
       latest_date AS (
         SELECT MAX(date) AS date FROM ordered_dates
       ),
       previous_date AS (
         SELECT MIN(date) AS date FROM ordered_dates
       ),
       joined_rows AS (
         SELECT cur.date,
                cur.stock_id,
                cur.close,
                prev.close AS prev_close,
                cur.volume,
                cur.value
           FROM canonical_market_daily cur
           JOIN latest_date ld ON cur.date = ld.date
           LEFT JOIN canonical_market_daily prev
             ON prev.stock_id = cur.stock_id
            AND prev.date = (SELECT date FROM previous_date)
            AND prev.market_segment = cur.market_segment
          WHERE cur.close IS NOT NULL
            AND cur.market_segment = 'LISTED_OTC'
       )
       SELECT (SELECT date FROM latest_date) AS latest_date,
              COUNT(CASE WHEN prev_close IS NOT NULL THEN 1 END) AS market_breadth_rows,
              COUNT(CASE WHEN volume IS NOT NULL OR value IS NOT NULL THEN 1 END) AS turnover_rows,
              COUNT(*) AS rows_on_latest
         FROM joined_rows`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest AS (
         SELECT MAX(date) AS latest_date
           FROM canonical_market_summary_daily
       )
       SELECT (SELECT latest_date FROM latest) AS latest_date,
              COUNT(*) AS rows_on_latest,
              SUM(CASE WHEN advance_count IS NOT NULL AND decline_count IS NOT NULL THEN 1 ELSE 0 END) AS market_breadth_rows,
              SUM(CASE WHEN total_volume IS NOT NULL AND total_value IS NOT NULL THEN 1 ELSE 0 END) AS turnover_rows,
              SUM(CASE WHEN margin_balance_value IS NOT NULL OR margin_balance_units IS NOT NULL THEN 1 ELSE 0 END) AS margin_rows,
              SUM(CASE WHEN short_balance_units IS NOT NULL THEN 1 ELSE 0 END) AS short_rows
         FROM canonical_market_summary_daily
        WHERE date = (SELECT latest_date FROM latest)`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest AS (
         SELECT MAX(date) AS latest_date
           FROM canonical_institutional_amount_daily
       )
       SELECT (SELECT latest_date FROM latest) AS latest_date,
              COUNT(*) AS rows_on_latest
         FROM canonical_institutional_amount_daily
        WHERE date = (SELECT latest_date FROM latest)`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest AS (
         SELECT MAX(date) AS latest_date
           FROM canonical_regime_context_daily
          WHERE dataset = 'tw_option_put_call_ratio'
       )
       SELECT (SELECT latest_date FROM latest) AS latest_date,
              COUNT(*) AS rows_on_latest
         FROM canonical_regime_context_daily
        WHERE dataset = 'tw_option_put_call_ratio'
          AND date = (SELECT latest_date FROM latest)`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest AS (
         SELECT MAX(date) AS latest_date
           FROM canonical_regime_context_daily
          WHERE dataset = 'tw_taifex_futures_large_trader'
       )
       SELECT (SELECT latest_date FROM latest) AS latest_date,
              COUNT(*) AS rows_on_latest
         FROM canonical_regime_context_daily
        WHERE dataset = 'tw_taifex_futures_large_trader'
          AND date = (SELECT latest_date FROM latest)`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `WITH latest AS (
         SELECT MAX(date) AS latest_date
           FROM canonical_regime_context_daily
          WHERE dataset = 'tw_business_indicators'
       )
       SELECT (SELECT latest_date FROM latest) AS latest_date,
              COUNT(*) AS rows_on_latest
         FROM canonical_regime_context_daily
        WHERE dataset = 'tw_business_indicators'
          AND date = (SELECT latest_date FROM latest)`,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `SELECT SUM(CASE WHEN date(published_at) >= date(?, '-14 days') THEN 1 ELSE 0 END) AS rows_on_latest,
              MAX(published_at) AS latest_date
         FROM external_evidence_items
        WHERE source_id = 'gdelt_events'
          AND accepted = 1`,
      targetDate,
    ).catch((): CountRow => ({})),
    firstCount(
      marketDb,
      `SELECT freshness_status,
              latest_materialization,
              CASE WHEN json_valid(metrics_json) THEN json_extract(metrics_json, '$.root_cause') ELSE NULL END AS root_cause
         FROM source_quality_metrics
        WHERE source = 'gdelt_events'
        ORDER BY as_of_date DESC
        LIMIT 1`,
    ).catch((): CountRow => ({})),
  ])

  const recommendationDecisionAvailabilityStats = await firstCount(
    coreDb,
    `WITH latest_days AS (
       SELECT date
         FROM daily_recommendations
        WHERE date <= ?
        GROUP BY date
        ORDER BY date DESC
        LIMIT 5
     ), daily AS (
       SELECT dr.date,
              SUM(CASE WHEN json_valid(dr.score_components)
                         AND json_extract(dr.score_components, '$.mlEdgePolicy.signal') IN ('BUY', 'STRONG_BUY')
                         AND COALESCE(json_extract(dr.score_components, '$.coreFamilyEvidence.formal_model_contract_passed'), 0) = 1
                         AND COALESCE(json_extract(dr.score_components, '$.coreFamilyEvidence.active_family_count'), 0) >= 2
                       THEN 1 ELSE 0 END) AS upstream_formal_buy_count,
              SUM(CASE WHEN COALESCE(dr.has_buy_signal, 0) = 1 AND dr.signal = 'BUY' THEN 1 ELSE 0 END) AS final_buy_count,
              SUM(CASE WHEN dr.signal = 'POTENTIAL_BUY'
                         OR (json_valid(dr.alpha_allocation)
                             AND COALESCE(json_extract(dr.alpha_allocation, '$.potential_buy'), 0) = 1)
                       THEN 1 ELSE 0 END) AS potential_buy_count
         FROM daily_recommendations dr
         JOIN latest_days ld ON ld.date = dr.date
        GROUP BY dr.date
     ), ordered AS (
       SELECT *,
              ROW_NUMBER() OVER (ORDER BY date DESC) AS recency_rank,
              CASE WHEN upstream_formal_buy_count > 0
                         AND final_buy_count + potential_buy_count = 0
                   THEN 1 ELSE 0 END AS stranded
         FROM daily
     )
     SELECT COUNT(*) AS observed_days,
            SUM(CASE WHEN upstream_formal_buy_count > 0 THEN 1 ELSE 0 END) AS upstream_signal_days,
            SUM(stranded) AS recent_stranded_days,
            SUM(final_buy_count) AS final_buy_rows,
            SUM(potential_buy_count) AS potential_buy_rows,
            MAX(CASE WHEN recency_rank = 1 THEN date END) AS latest_date,
            MAX(CASE WHEN recency_rank = 1 THEN upstream_formal_buy_count ELSE 0 END) AS latest_upstream_formal_buy_count,
            MAX(CASE WHEN recency_rank = 1 THEN final_buy_count ELSE 0 END) AS latest_final_buy_count,
            MAX(CASE WHEN recency_rank = 1 THEN potential_buy_count ELSE 0 END) AS latest_potential_buy_count,
            CASE WHEN MAX(CASE WHEN recency_rank = 1 THEN stranded ELSE 0 END) = 0 THEN 0
                 ELSE COALESCE(MIN(CASE WHEN stranded = 0 THEN recency_rank END) - 1, COUNT(*))
            END AS consecutive_stranded_days
       FROM ordered`,
    targetDate,
  ).catch((): CountRow => ({ root_cause: 'recommendation_decision_availability_query_failed' }))

  const predictionRows = (predictionGroups.results ?? []).reduce((sum, row) => sum + Number(row.count ?? 0), 0)
  const checks: DataQualityCheck[] = [
    buildFreshnessCheck({
      id: 'price_freshness',
      label: 'Price data',
      latestDate: priceStats.latest_date,
      targetDate,
      rowsOnLatest: priceStats.rows_on_latest,
      warnLagDays: 0,
      failLagDays: 0,
      minRows: 1000,
    }),
    buildFreshnessCheck({
      id: 'chip_freshness',
      label: 'Chip data',
      latestDate: chipStats.latest_date,
      targetDate: targets.chip,
      rowsOnLatest: chipStats.rows_on_latest,
      warnLagDays: 0,
      failLagDays: 0,
      minRows: 1000,
    }),
    buildFreshnessCheck({
      id: 'technical_indicator_freshness',
      label: 'Technical indicators',
      latestDate: tiStats.latest_date,
      targetDate: targets.technical,
      rowsOnLatest: tiStats.rows_on_latest,
      warnLagDays: 0,
      failLagDays: 0,
      minRows: 1000,
    }),
    buildMarketDashboardMaterializationCheck({
      targetDate: targets.marketDashboard,
      sources: [
        {
          key: 'twii_index',
          label: '加權指數',
          source: 'canonical_market_index_daily symbol=TWII/TAIEX',
          rows: marketIndexTwiiStats.rows_on_latest,
          latestDate: marketIndexTwiiStats.latest_date,
          warnLagDays: 0,
          failLagDays: 1,
          scope: '首頁第一列指數',
        },
        {
          key: 'twoii_index',
          label: '櫃買指數',
          source: 'canonical_market_index_daily symbol=TWOII/OTC/TPEX',
          rows: marketIndexTwoiiStats.rows_on_latest,
          latestDate: marketIndexTwoiiStats.latest_date,
          warnLagDays: 0,
          failLagDays: 1,
          scope: '首頁第一列指數',
        },
        {
          key: 'txf_day_futures',
          label: '台指期貨日盤',
          source: 'canonical_futures_daily symbol=TXF/TX session=day',
          rows: futuresDayStats.rows_on_latest,
          latestDate: futuresDayStats.latest_date,
          warnLagDays: 0,
          failLagDays: 1,
          scope: '首頁第一列指數',
        },
        {
          key: 'market_breadth',
          label: '漲跌家數',
          source: 'canonical_market_daily LISTED_OTC close vs previous close',
          rows: canonicalMarketDailyOverviewStats.market_breadth_rows,
          latestDate: canonicalMarketDailyOverviewStats.latest_date,
          warnLagDays: 0,
          failLagDays: 1,
          scope: '首頁第二列市場概況',
        },
        {
          key: 'market_turnover',
          label: '成交量與成交金額',
          source: 'canonical_market_daily LISTED_OTC volume/value',
          rows: canonicalMarketDailyOverviewStats.turnover_rows,
          latestDate: canonicalMarketDailyOverviewStats.latest_date,
          warnLagDays: 0,
          failLagDays: 1,
          scope: '首頁第二列市場概況',
        },
        {
          key: 'margin_short_balance',
          label: '融資融券',
          source: 'canonical_market_summary_daily margin_balance/short_balance',
          rows: Math.min(Number(marketSummaryStats.margin_rows ?? 0), Number(marketSummaryStats.short_rows ?? 0)),
          latestDate: marketSummaryStats.latest_date,
          warnLagDays: 0,
          failLagDays: 1,
          scope: '首頁第二列市場概況',
        },
        {
          key: 'institutional_amount',
          label: '主要法人資金動向',
          source: 'canonical_institutional_amount_daily',
          rows: institutionalAmountStats.rows_on_latest,
          latestDate: institutionalAmountStats.latest_date,
          warnLagDays: 0,
          failLagDays: 1,
          scope: '首頁資金流',
        },
        {
          key: 'put_call_ratio',
          label: '買賣權量比',
          source: 'canonical_regime_context_daily dataset=tw_option_put_call_ratio',
          rows: pcrStats.rows_on_latest,
          latestDate: pcrStats.latest_date,
          warnLagDays: 2,
          failLagDays: 5,
          scope: '市場避險情緒',
        },
        {
          key: 'large_trader_net',
          label: '期貨大戶淨部位',
          source: 'canonical_regime_context_daily dataset=tw_taifex_futures_large_trader',
          rows: largeTraderStats.rows_on_latest,
          latestDate: largeTraderStats.latest_date,
          warnLagDays: 2,
          failLagDays: 5,
          scope: '市場避險情緒',
        },
        {
          key: 'business_signal',
          label: '景氣對策信號',
          source: 'canonical_regime_context_daily dataset=tw_business_indicators',
          rows: businessSignalStats.rows_on_latest,
          latestDate: businessSignalStats.latest_date,
          warnLagDays: 45,
          failLagDays: 60,
          scope: '景氣月頻資料',
        },
        {
          key: 'gdelt_global_news',
          label: 'GDELT 全球新聞脈絡',
          source: 'external_evidence_items source_id=gdelt_events',
          rows: gdeltStats.rows_on_latest,
          latestDate: gdeltStats.latest_date ?? gdeltQualityStats.latest_materialization,
          warnLagDays: 7,
          failLagDays: 14,
          required: false,
          scope: '最新消息下方全球脈絡',
          rootCause: gdeltQualityStats.root_cause ?? gdeltQualityStats.freshness_status ?? null,
        },
      ],
    }),
    buildPredictionCoverageCheck(predictionGroups.results ?? [], expectedModels),
    buildRecommendationMlOwnerCheck({
      total: Number(recommendationStats.total ?? 0),
      scoreV2Count: Number(recommendationStats.score_v2_count ?? 0),
      signalCount: Number(recommendationStats.signal_count ?? 0),
      confidenceCount: Number(recommendationStats.confidence_count ?? 0),
      predictionRows,
    }),
    buildFeatureVersionParityCheck({
      total: Number(featureVersionStats.total ?? 0),
      missingFeatureVersion: Number(featureVersionStats.missing_feature_version ?? 0),
      distinctFeatureVersions: Number(featureVersionStats.distinct_feature_versions ?? 0),
    }),
    buildScreenerSeedQualityCheck({
      total: Number(screenerSeedStats.total ?? 0),
      unclassified: Number(screenerSeedStats.unclassified ?? 0),
      invalidScores: Number(screenerSeedStats.invalid_scores ?? 0),
      missingComponents: Number(screenerSeedStats.missing_components ?? 0),
      missingReasons: Number(screenerSeedStats.missing_reasons ?? 0),
      currentPriceValid: Number(screenerSeedStats.current_price_valid ?? 0),
    }),
    buildScreenerCandidateVolumeCheck({
      total: Number(screenerSeedStats.total ?? 0),
      minCandidates: 10,
      warnCandidates: 20,
    }),
    buildScreenerScoreDistributionCheck({
      total: Number(screenerSeedStats.total ?? 0),
      avgScore: screenerSeedStats.avg_score,
      minScore: screenerSeedStats.min_score,
      maxScore: screenerSeedStats.max_score,
      highScoreCount: screenerSeedStats.high_score_count,
      perfectScoreCount: screenerSeedStats.perfect_score_count,
    }),
    buildScreenerSourceOfTruthCheck({
      targetDate,
      funnelRunId: screenerFunnelStats.funnel_run_id,
      funnelStatus: screenerFunnelStats.funnel_status,
      funnelFinalCount: Number(screenerFunnelStats.funnel_final_count ?? 0),
      funnelEmergingCount: Number(screenerFunnelStats.funnel_emerging_count ?? 0),
      dailyTotal: Number(screenerSeedStats.total ?? 0),
      tradableCount: Number(screenerSeedStats.tradable_count ?? 0),
      emergingCount: Number(screenerSeedStats.emerging_watchlist_count ?? 0),
      eligibleMlCount: Number(screenerSeedStats.eligible_ml_count ?? 0),
      eligiblePendingCount: Number(screenerSeedStats.eligible_pending_count ?? 0),
    }),
    buildClassificationCoverageCheck({
      total: Number(classificationStats.total ?? 0),
      missingIndustryTags: Number(classificationStats.missing_industry_tags ?? 0),
      tradableTotal: Number(classificationStats.tradable_total ?? 0),
      tradableMissingIndustryTags: Number(classificationStats.tradable_missing_industry_tags ?? 0),
      researchTotal: Number(classificationStats.research_total ?? 0),
      researchMissingIndustryTags: Number(classificationStats.research_missing_industry_tags ?? 0),
    }),
    buildFinLabTaxonomyCoverageCheck({
      latestThemeDate: rrgTaxonomyStats.latest_theme_date,
      targetDate,
      latestThemeRows: Number(rrgTaxonomyStats.latest_theme_rows ?? 0),
      topConceptSymbols: Number(rrgTaxonomyStats.top_concept_symbols ?? 0),
      topUnmappedSymbols: Number(rrgTaxonomyStats.top_unmapped_symbols ?? 0),
      topOtherSymbols: Number(rrgTaxonomyStats.top_other_symbols ?? 0),
    }),
    buildThemeSignalCoverageCheck({
      targetDate,
      themeSignalTotal: Number(themeSignalStats.theme_signal_total ?? 0),
      themeSignalSources: Number(themeSignalStats.theme_signal_sources ?? 0),
      stockThemeFeatureTotal: Number(stockThemeFeatureStats.stock_theme_feature_total ?? 0),
      stockThemeFeatureSymbols: Number(stockThemeFeatureStats.stock_theme_feature_symbols ?? 0),
      latestThemeSignalAt: themeSignalStats.theme_signal_latest_generated_at ?? null,
      latestStockThemeFeatureAt: stockThemeFeatureStats.stock_theme_feature_latest_generated_at ?? null,
    }),
    buildPendingBuyDateSanityCheck({
      targetDate,
      runTradeDate: pendingBuyStats.run_trade_date,
      sourceRecoDate: pendingBuyStats.source_reco_date,
      candidateCount: Number(pendingBuyStats.candidate_count ?? 0),
      activeCount: Number(pendingBuyStats.active_count ?? 0),
      runStatus: pendingBuyStats.run_status == null ? null : String(pendingBuyStats.run_status),
      errorMessage: pendingBuyStats.run_error_message == null ? null : String(pendingBuyStats.run_error_message),
    }),
    buildPendingBuyAllocatorOwnerCheck({
      activeCount: Number(pendingBuyStats.active_count ?? 0),
      l4SparseFinalBuyCount: Number(pendingBuyStats.l4_sparse_final_buy_count ?? 0),
      invalidAllocatorCount: Number(pendingBuyStats.pending_buy_invalid_allocator_count ?? 0),
      watchSourceCount: Number(pendingBuyStats.pending_buy_watch_source_count ?? 0),
      missingRecommendationCount: Number(pendingBuyStats.pending_buy_missing_recommendation_count ?? 0),
    }),
    buildRecommendationDecisionAvailabilityCheck({
      observedDays: Number(recommendationDecisionAvailabilityStats.observed_days ?? 0),
      upstreamSignalDays: Number(recommendationDecisionAvailabilityStats.upstream_signal_days ?? 0),
      recentStrandedDays: Number(recommendationDecisionAvailabilityStats.recent_stranded_days ?? 0),
      consecutiveStrandedDays: Number(recommendationDecisionAvailabilityStats.consecutive_stranded_days ?? 0),
      finalBuyRows: Number(recommendationDecisionAvailabilityStats.final_buy_rows ?? 0),
      potentialBuyRows: Number(recommendationDecisionAvailabilityStats.potential_buy_rows ?? 0),
      latestUpstreamFormalBuyCount: Number(recommendationDecisionAvailabilityStats.latest_upstream_formal_buy_count ?? 0),
      latestFinalBuyCount: Number(recommendationDecisionAvailabilityStats.latest_final_buy_count ?? 0),
      latestPotentialBuyCount: Number(recommendationDecisionAvailabilityStats.latest_potential_buy_count ?? 0),
      latestDate: recommendationDecisionAvailabilityStats.latest_date ?? null,
      queryError: recommendationDecisionAvailabilityStats.root_cause ?? null,
    }),
    buildSurfaceRoleConsistencyCheck({
      recommendationRole: 'recommendation_candidate',
      pendingBuyRole: 'execution_pool',
    }),
    buildBoardLaneContractCheck({
      emergingRecommendations: Number(boardLaneStats.emerging_recommendations ?? 0),
      pendingBuyEmergingLike: Number(boardLaneStats.pending_buy_emerging_like ?? 0),
    }),
    buildModelIcEvidenceCheck(modelIcEvidence.results ?? [], expectedModels),
    buildSchemaCheck((schemaRows.results ?? []).map((row) => row.name)),
    buildDatasetSnapshotManifestCheck({
      targetDate,
      total: Number(datasetManifestStats.manifest_total ?? 0),
      priceHotWindow: Number(datasetManifestStats.price_hot_window_manifest ?? 0),
      technicalHotWindow: Number(datasetManifestStats.technical_indicator_hot_window_manifest ?? 0),
      chipHotWindow: Number(datasetManifestStats.chip_hot_window_manifest ?? 0),
      backtestComputeSnapshot: Number(datasetManifestStats.backtest_compute_snapshot_manifest ?? 0),
      priceHistoryComputeSnapshot: Number(datasetManifestStats.price_history_compute_snapshot_manifest ?? 0),
      pipelineReport: Number(datasetManifestStats.pipeline_report_manifest ?? 0),
      screenerReport: Number(datasetManifestStats.screener_report_manifest ?? 0),
      latestD1ServingManifestAt: datasetManifestStats.latest_d1_serving_manifest_at ?? null,
      latestGcsComputeManifestAt: datasetManifestStats.latest_gcs_compute_manifest_at ?? null,
      latestR2ReportManifestAt: datasetManifestStats.latest_r2_report_manifest_at ?? null,
    }),
    buildRetrainFollowupClosureCheck({
      awaiting: Number(retrainFollowupStats.awaiting_retrain_followup ?? 0),
      stale: Number(retrainFollowupStats.stale_retrain_followup ?? 0),
      oldestAt: retrainFollowupStats.oldest_retrain_followup_at ?? null,
      latestAt: retrainFollowupStats.latest_retrain_followup_at ?? null,
    }),
  ]

  // Card #208 §2.5: daily healthcheck reminder when any confirmed halted holding exceeds 20 trading days.
  // Reminder only (warn, never fail) and fail-open on isolated test fixtures without paper_positions.
  let haltedHoldingsForCheck: HaltedHoldingRecord[] = []
  try {
    const heldRows = await paperDb
      .prepare('SELECT symbol FROM paper_positions WHERE account_id = 1 AND shares > 0')
      .all<{ symbol: string }>()
    const heldSymbols = [...new Set((heldRows.results ?? []).map((r) => String(r.symbol ?? '').trim()).filter(Boolean))]
    if (heldSymbols.length > 0) {
      const resolved = await resolveConfirmedHaltedHoldings(env, {
        sessionDate: targetDate,
        symbols: heldSymbols,
        mode: 'eod',
        reuseIntradayCache: false,
      })
      haltedHoldingsForCheck = [...resolved.halted.values()]
    }
  } catch {
    haltedHoldingsForCheck = []
  }
  checks.push(buildLongHaltedHoldingsCheck(haltedHoldingsForCheck))

  return {
    date: targetDate,
    generated_at: paperExecutionDate().toISOString(),
    overall: summarizeDataQualityChecks(checks),
    checks,
  }
}

// ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL (additive; D1 unchanged) ──

export function buildModelIcEvidencePgSql(modelCount: number): string {
  const n = Math.floor(modelCount)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error('modelCount must be positive')
  const ph1 = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(',')
  const ph2 = Array.from({ length: n }, (_, i) => `$${n + i + 1}`).join(',')
  return `
    SELECT model_name,
           COUNT(*)::BIGINT AS count,
           COUNT(DISTINCT stock_id)::BIGINT AS stocks,
           MAX(sv_compat.sqlite_date(verified_at)) AS latest_date
      FROM (
        SELECT model_name, stock_id, verified_at
          FROM learning.predictions
         WHERE prediction_date >= to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '11 days', 'YYYY-MM-DD')
           AND model_name IN (${ph1})
           AND actual_return_pct IS NOT NULL
           AND verified_at IS NOT NULL
           AND sv_compat.sqlite_date(prediction_date) >= to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '7 days', 'YYYY-MM-DD')
        UNION ALL
        SELECT model_name, stock_id, verified_at
          FROM learning.predictions
         WHERE prediction_date < '20'
           AND model_name IN (${ph2})
           AND actual_return_pct IS NOT NULL
           AND verified_at IS NOT NULL
           AND sv_compat.sqlite_date(prediction_date) >= to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '7 days', 'YYYY-MM-DD')
      ) AS ic_rows
     GROUP BY model_name
     ORDER BY model_name ASC
  `.trim()
}

export const LATEST_TABLE_MAX_DATE_PG_SQL_BY_TABLE: Record<string, string> = {
  stock_prices: 'SELECT MAX(date) AS latest_date FROM market.stock_prices',
  chip_data: 'SELECT MAX(date) AS latest_date FROM market.chip_data',
  technical_indicators: 'SELECT MAX(date) AS latest_date FROM market.technical_indicators',
  predictions: 'SELECT MAX(prediction_date) AS latest_date FROM learning.predictions',
}

export const LATEST_TABLE_COUNT_ON_DATE_PG_SQL_BY_TABLE: Record<string, string> = {
  stock_prices: 'SELECT COUNT(*)::BIGINT AS count FROM market.stock_prices WHERE date = $1',
  chip_data: 'SELECT COUNT(*)::BIGINT AS count FROM market.chip_data WHERE date = $1',
  technical_indicators: 'SELECT COUNT(*)::BIGINT AS count FROM market.technical_indicators WHERE date = $1',
  predictions: 'SELECT COUNT(*)::BIGINT AS count FROM learning.predictions WHERE prediction_date = $1',
}

export const DQ_CLASSIFICATION_RECOMMENDATIONS_PG_SQL = `
SELECT symbol, recommendation_lane
  FROM core.daily_recommendations
 WHERE date = $1
 ORDER BY id ASC
`.trim()

export const DQ_CLASSIFICATION_INDUSTRY_TAGS_PG_SQL = `
SELECT DISTINCT symbol
  FROM market.finlab_taxonomy_tags
 WHERE tag_type = 'industry'
   AND source = 'finlab.security_categories'
 ORDER BY symbol ASC
`.trim()

export const DQ_PENDING_BUY_LATEST_RUN_PG_SQL = `
SELECT id, trade_date, source_reco_date, candidate_count, status, error_message
  FROM paper.pending_buy_runs
 WHERE trade_date = $1
   AND COALESCE(status, '') <> 'superseded'
 ORDER BY id DESC
 LIMIT 1
`.trim()

export const DQ_PENDING_BUY_ACTIVE_ITEMS_PG_SQL = `
SELECT symbol, signal, source
  FROM paper.pending_buy_items
 WHERE run_id = $1
   AND COALESCE(execution_status, 'pending') NOT IN ('filled', 'skipped', 'cancelled', 'expired')
 ORDER BY id ASC
`.trim()

export const DQ_PENDING_BUY_RECOMMENDATIONS_PG_SQL = `
SELECT symbol, has_buy_signal, alpha_allocation
  FROM core.daily_recommendations
 WHERE date = $1
 ORDER BY id ASC
`.trim()

export const LATEST_PRICE_SHAPES_PG_SQL = `
SELECT sp.stock_id, sp.open, sp.avg_price
  FROM jsonb_array_elements_text($1::text::jsonb) AS ids(value)
  CROSS JOIN LATERAL (
    SELECT latest.stock_id, latest.open, latest.avg_price
      FROM market.stock_prices AS latest
     WHERE latest.stock_id = ids.value::bigint
       AND latest.date <= $2
     ORDER BY latest.date DESC
     LIMIT 1
  ) AS sp
 ORDER BY sp.stock_id ASC
`.trim()

export const DQ_BOARD_LANE_RECOMMENDATIONS_PG_SQL = `
SELECT stock_id, symbol
  FROM core.daily_recommendations
 WHERE date = $1
 ORDER BY id ASC
`.trim()

export const DQ_BOARD_LANE_STOCKS_PG_SQL = `
SELECT id, symbol, COALESCE(listing_market, market) AS market
  FROM core.stocks
 ORDER BY id ASC
`.trim()

export const DQ_BOARD_LANE_PENDING_BUYS_PG_SQL = `
SELECT i.symbol, r.source_reco_date, r.trade_date
  FROM paper.pending_buy_runs r
  JOIN paper.pending_buy_items i ON i.run_id = r.id
 WHERE r.trade_date = $1
   AND COALESCE(r.status, '') <> 'superseded'
 ORDER BY i.id ASC
`.trim()

export const DQ_RECOMMENDATION_STATS_PG_SQL = `
SELECT COUNT(*)::BIGINT AS total,
       SUM(CASE WHEN score_components ILIKE '%score_v2%' THEN 1 ELSE 0 END)::BIGINT AS score_v2_count,
       SUM(CASE WHEN signal IS NOT NULL AND signal <> '' THEN 1 ELSE 0 END)::BIGINT AS signal_count,
       SUM(CASE WHEN confidence IS NOT NULL THEN 1 ELSE 0 END)::BIGINT AS confidence_count
  FROM core.daily_recommendations
 WHERE date = $1
`.trim()

export const DQ_SCREENER_SEED_STATS_PG_SQL = `
SELECT COUNT(*)::BIGINT AS total,
       SUM(CASE WHEN sector IS NULL OR TRIM(sector) = '' OR sector IN ($1, $2) OR industry IS NULL OR TRIM(industry) = '' OR industry IN ($3, $4) THEN 1 ELSE 0 END)::BIGINT AS unclassified,
       SUM(CASE WHEN score IS NULL OR score < 0 OR score > 100 THEN 1 ELSE 0 END)::BIGINT AS invalid_scores,
       SUM(CASE WHEN score_components IS NULL OR score_components NOT ILIKE '%score_v2%' THEN 1 ELSE 0 END)::BIGINT AS missing_components,
       SUM(CASE WHEN reason IS NULL OR reason = '' THEN 1 ELSE 0 END)::BIGINT AS missing_reasons,
       SUM(CASE WHEN current_price IS NOT NULL AND current_price > 0 THEN 1 ELSE 0 END)::BIGINT AS current_price_valid,
       SUM(CASE WHEN recommendation_lane = 'tradable' THEN 1 ELSE 0 END)::BIGINT AS tradable_count,
       SUM(CASE WHEN recommendation_lane = 'emerging_watchlist' THEN 1 ELSE 0 END)::BIGINT AS emerging_watchlist_count,
       SUM(CASE WHEN COALESCE(eligible_for_ml, 0) = 1 THEN 1 ELSE 0 END)::BIGINT AS eligible_ml_count,
       SUM(CASE WHEN COALESCE(eligible_for_pending_buy, 0) = 1 THEN 1 ELSE 0 END)::BIGINT AS eligible_pending_count,
       AVG(score)::double precision AS avg_score,
       MIN(score) AS min_score,
       MAX(score) AS max_score,
       SUM(CASE WHEN score >= 90 THEN 1 ELSE 0 END)::BIGINT AS high_score_count,
       SUM(CASE WHEN score >= 100 THEN 1 ELSE 0 END)::BIGINT AS perfect_score_count
  FROM core.daily_recommendations
 WHERE date = $5
`.trim()

export const DQ_RRG_TAXONOMY_STATS_PG_SQL = `
WITH latest_theme_date AS (
  SELECT MAX(date) AS latest_theme_date
    FROM market.sector_flow
   WHERE classification = 'industry_theme'
     AND quadrant IS NOT NULL
),
latest_theme AS (
  SELECT sector
    FROM market.sector_flow
   WHERE classification = 'industry_theme'
     AND quadrant IS NOT NULL
     AND date = (SELECT latest_theme_date FROM latest_theme_date)
),
ranked_concepts AS (
  SELECT st.symbol,
         st.tag,
         lt.sector AS matched_theme,
         ROW_NUMBER() OVER (
           PARTITION BY st.symbol
           ORDER BY CASE WHEN lt.sector IS NOT NULL THEN 0 ELSE 1 END ASC,
                    st.weight DESC NULLS LAST,
                    st.tag ASC
         ) AS rn
    FROM market.finlab_taxonomy_tags st
    LEFT JOIN latest_theme lt ON lt.sector = st.tag
   WHERE st.tag_type = 'industry_theme'
     AND st.source = 'finlab.security_industry_themes'
)
SELECT
  (SELECT latest_theme_date FROM latest_theme_date) AS latest_theme_date,
  (SELECT COUNT(*)::BIGINT FROM latest_theme) AS latest_theme_rows,
  COUNT(*)::BIGINT AS top_concept_symbols,
  SUM(CASE WHEN rc.matched_theme IS NULL THEN 1 ELSE 0 END)::BIGINT AS top_unmapped_symbols,
  SUM(CASE WHEN rc.tag = '其他' THEN 1 ELSE 0 END)::BIGINT AS top_other_symbols
  FROM ranked_concepts rc
 WHERE rc.rn = 1
`.trim()

export const DQ_SCREENER_FUNNEL_STATS_PG_SQL = `
SELECT run_id AS funnel_run_id,
       status AS funnel_status,
       final_count AS funnel_final_count,
       emerging_count AS funnel_emerging_count,
       candidate_count AS funnel_candidate_count,
       universe_count AS funnel_universe_count,
       created_at AS funnel_created_at
  FROM ops.screener_funnel_runs
 WHERE date = $1
 ORDER BY created_at DESC, run_id ASC
 LIMIT 1
`.trim()

export const DQ_PREDICTION_GROUPS_PG_SQL = `
SELECT model_name,
       COUNT(*)::BIGINT AS count,
       COUNT(DISTINCT stock_id)::BIGINT AS stocks
  FROM learning.predictions
 WHERE prediction_date = $1
 GROUP BY model_name
 ORDER BY model_name ASC
`.trim()

export const DQ_FEATURE_VERSION_STATS_PG_SQL = `
SELECT COUNT(*)::BIGINT AS total,
       SUM(CASE WHEN feature_version IS NULL OR TRIM(feature_version) = '' THEN 1 ELSE 0 END)::BIGINT AS missing_feature_version,
       COUNT(DISTINCT CASE WHEN feature_version IS NOT NULL AND TRIM(feature_version) <> '' THEN feature_version END)::BIGINT AS distinct_feature_versions
  FROM learning.predictions
 WHERE prediction_date = $1
`.trim()

export const DQ_DAILY_RECOMMENDATIONS_COLUMNS_PG_SQL = `
SELECT a.attname AS name
  FROM pg_catalog.pg_attribute a
  JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'core'
   AND c.relname = 'daily_recommendations'
   AND a.attnum > 0
   AND NOT a.attisdropped
 ORDER BY a.attnum ASC
`.trim()

export const DQ_DATASET_MANIFEST_STATS_PG_SQL = `
SELECT COUNT(*)::BIGINT AS manifest_total,
       SUM(CASE WHEN kind = 'price_hot_window' AND access_tier = 'serving' AND status = 'ready' THEN 1 ELSE 0 END)::BIGINT AS price_hot_window_manifest,
       SUM(CASE WHEN kind = 'technical_indicator_hot_window' AND access_tier = 'serving' AND status = 'ready' THEN 1 ELSE 0 END)::BIGINT AS technical_indicator_hot_window_manifest,
       SUM(CASE WHEN kind = 'chip_hot_window' AND access_tier = 'serving' AND status = 'ready' THEN 1 ELSE 0 END)::BIGINT AS chip_hot_window_manifest,
       SUM(CASE WHEN kind = 'backtest_dataset' AND access_tier = 'compute' AND status = 'ready' THEN 1 ELSE 0 END)::BIGINT AS backtest_compute_snapshot_manifest,
       SUM(CASE WHEN kind = 'price_history' AND access_tier = 'compute' AND status = 'ready' THEN 1 ELSE 0 END)::BIGINT AS price_history_compute_snapshot_manifest,
       SUM(CASE WHEN kind = 'pipeline_run_report' AND access_tier = 'report' AND status = 'ready' THEN 1 ELSE 0 END)::BIGINT AS pipeline_report_manifest,
       SUM(CASE WHEN kind = 'screener_run_report' AND access_tier = 'report' AND status = 'ready' THEN 1 ELSE 0 END)::BIGINT AS screener_report_manifest,
       MAX(CASE WHEN access_tier = 'serving' AND status = 'ready' THEN created_at ELSE NULL END) AS latest_d1_serving_manifest_at,
       MAX(CASE WHEN access_tier = 'compute' AND status = 'ready' THEN created_at ELSE NULL END) AS latest_gcs_compute_manifest_at,
       MAX(CASE WHEN access_tier = 'report' AND status = 'ready' THEN created_at ELSE NULL END) AS latest_r2_report_manifest_at
  FROM learning.dataset_snapshots
 WHERE business_date = $1
`.trim()

export const DQ_THEME_SIGNAL_STATS_PG_SQL = `
SELECT COUNT(*)::BIGINT AS theme_signal_total,
       COUNT(DISTINCT source)::BIGINT AS theme_signal_sources,
       MAX(generated_at) AS theme_signal_latest_generated_at
  FROM market.theme_signals
 WHERE date = $1
`.trim()

export const DQ_STOCK_THEME_FEATURE_STATS_PG_SQL = `
SELECT COUNT(*)::BIGINT AS stock_theme_feature_total,
       COUNT(DISTINCT symbol)::BIGINT AS stock_theme_feature_symbols,
       MAX(generated_at) AS stock_theme_feature_latest_generated_at
  FROM market.stock_theme_features
 WHERE date = $1
`.trim()

export const DQ_RETRAIN_FOLLOWUP_STATS_PG_SQL = `
SELECT COUNT(*)::BIGINT AS awaiting_retrain_followup,
       SUM(CASE WHEN sv_compat.julianday(received_at) < sv_compat.julianday(to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')) - (4.0 / 24.0) THEN 1 ELSE 0 END)::BIGINT AS stale_retrain_followup,
       MIN(received_at) AS oldest_retrain_followup_at,
       MAX(received_at) AS latest_retrain_followup_at
  FROM ops.webhook_log
 WHERE action = 'retrain_followup'
   AND status = 'orchestrator_dispatched'
   AND downstream_notes = 'await_modal_followup'
`.trim()

export const DQ_MARKET_INDEX_TWII_STATS_PG_SQL = `
WITH latest AS (
  SELECT MAX(date) AS latest_date
    FROM market.canonical_market_index_daily
   WHERE symbol IN ('TWII', 'TAIEX')
)
SELECT (SELECT latest_date FROM latest) AS latest_date,
       COUNT(*)::BIGINT AS rows_on_latest
  FROM market.canonical_market_index_daily
 WHERE symbol IN ('TWII', 'TAIEX')
   AND date = (SELECT latest_date FROM latest)
`.trim()

export const DQ_MARKET_INDEX_TWOII_STATS_PG_SQL = `
WITH latest AS (
  SELECT MAX(date) AS latest_date
    FROM market.canonical_market_index_daily
   WHERE symbol IN ('TWOII', 'OTC', 'TPEX')
)
SELECT (SELECT latest_date FROM latest) AS latest_date,
       COUNT(*)::BIGINT AS rows_on_latest
  FROM market.canonical_market_index_daily
 WHERE symbol IN ('TWOII', 'OTC', 'TPEX')
   AND date = (SELECT latest_date FROM latest)
`.trim()

export const DQ_FUTURES_DAY_STATS_PG_SQL = `
WITH latest AS (
  SELECT MAX(date) AS latest_date
    FROM market.canonical_futures_daily
   WHERE symbol IN ('TXF', 'TX')
     AND session = 'day'
)
SELECT (SELECT latest_date FROM latest) AS latest_date,
       COUNT(*)::BIGINT AS rows_on_latest
  FROM market.canonical_futures_daily
 WHERE symbol IN ('TXF', 'TX')
   AND session = 'day'
   AND date = (SELECT latest_date FROM latest)
`.trim()

export const DQ_CANONICAL_MARKET_DAILY_OVERVIEW_STATS_PG_SQL = `
WITH ordered_dates AS (
  SELECT date
    FROM market.canonical_market_daily
   WHERE market_segment = 'LISTED_OTC'
   GROUP BY date
   ORDER BY date DESC
   LIMIT 2
),
latest_date AS (
  SELECT MAX(date) AS date FROM ordered_dates
),
previous_date AS (
  SELECT MIN(date) AS date FROM ordered_dates
),
joined_rows AS (
  SELECT cur.date,
         cur.stock_id,
         cur.close,
         prev.close AS prev_close,
         cur.volume,
         cur.value
    FROM market.canonical_market_daily cur
    JOIN latest_date ld ON cur.date = ld.date
    LEFT JOIN market.canonical_market_daily prev
      ON prev.stock_id = cur.stock_id
     AND prev.date = (SELECT date FROM previous_date)
     AND prev.market_segment = cur.market_segment
   WHERE cur.close IS NOT NULL
     AND cur.market_segment = 'LISTED_OTC'
)
SELECT (SELECT date FROM latest_date) AS latest_date,
       COUNT(CASE WHEN prev_close IS NOT NULL THEN 1 END)::BIGINT AS market_breadth_rows,
       COUNT(CASE WHEN volume IS NOT NULL OR value IS NOT NULL THEN 1 END)::BIGINT AS turnover_rows,
       COUNT(*)::BIGINT AS rows_on_latest
  FROM joined_rows
`.trim()

export const DQ_MARKET_SUMMARY_STATS_PG_SQL = `
WITH latest AS (
  SELECT MAX(date) AS latest_date
    FROM market.canonical_market_summary_daily
)
SELECT (SELECT latest_date FROM latest) AS latest_date,
       COUNT(*)::BIGINT AS rows_on_latest,
       SUM(CASE WHEN advance_count IS NOT NULL AND decline_count IS NOT NULL THEN 1 ELSE 0 END)::BIGINT AS market_breadth_rows,
       SUM(CASE WHEN total_volume IS NOT NULL AND total_value IS NOT NULL THEN 1 ELSE 0 END)::BIGINT AS turnover_rows,
       SUM(CASE WHEN margin_balance_value IS NOT NULL OR margin_balance_units IS NOT NULL THEN 1 ELSE 0 END)::BIGINT AS margin_rows,
       SUM(CASE WHEN short_balance_units IS NOT NULL THEN 1 ELSE 0 END)::BIGINT AS short_rows
  FROM market.canonical_market_summary_daily
 WHERE date = (SELECT latest_date FROM latest)
`.trim()

export const DQ_INSTITUTIONAL_AMOUNT_STATS_PG_SQL = `
WITH latest AS (
  SELECT MAX(date) AS latest_date
    FROM market.canonical_institutional_amount_daily
)
SELECT (SELECT latest_date FROM latest) AS latest_date,
       COUNT(*)::BIGINT AS rows_on_latest
  FROM market.canonical_institutional_amount_daily
 WHERE date = (SELECT latest_date FROM latest)
`.trim()

export const DQ_PCR_STATS_PG_SQL = `
WITH latest AS (
  SELECT MAX(date) AS latest_date
    FROM market.canonical_regime_context_daily
   WHERE dataset = 'tw_option_put_call_ratio'
)
SELECT (SELECT latest_date FROM latest) AS latest_date,
       COUNT(*)::BIGINT AS rows_on_latest
  FROM market.canonical_regime_context_daily
 WHERE dataset = 'tw_option_put_call_ratio'
   AND date = (SELECT latest_date FROM latest)
`.trim()

export const DQ_LARGE_TRADER_STATS_PG_SQL = `
WITH latest AS (
  SELECT MAX(date) AS latest_date
    FROM market.canonical_regime_context_daily
   WHERE dataset = 'tw_taifex_futures_large_trader'
)
SELECT (SELECT latest_date FROM latest) AS latest_date,
       COUNT(*)::BIGINT AS rows_on_latest
  FROM market.canonical_regime_context_daily
 WHERE dataset = 'tw_taifex_futures_large_trader'
   AND date = (SELECT latest_date FROM latest)
`.trim()

export const DQ_BUSINESS_SIGNAL_STATS_PG_SQL = `
WITH latest AS (
  SELECT MAX(date) AS latest_date
    FROM market.canonical_regime_context_daily
   WHERE dataset = 'tw_business_indicators'
)
SELECT (SELECT latest_date FROM latest) AS latest_date,
       COUNT(*)::BIGINT AS rows_on_latest
  FROM market.canonical_regime_context_daily
 WHERE dataset = 'tw_business_indicators'
   AND date = (SELECT latest_date FROM latest)
`.trim()

export const DQ_GDELT_STATS_PG_SQL = `
SELECT SUM(CASE WHEN sv_compat.sqlite_date(published_at) >= left(sv_compat.sqlite_datetime($1, '-14 days'), 10) THEN 1 ELSE 0 END)::BIGINT AS rows_on_latest,
       MAX(published_at) AS latest_date
  FROM market.external_evidence_items
 WHERE source_id = 'gdelt_events'
   AND accepted = 1
`.trim()

export const DQ_GDELT_QUALITY_STATS_PG_SQL = `
SELECT freshness_status,
       latest_materialization,
       CASE
         WHEN sv_compat.json_valid(metrics_json) THEN metrics_json::jsonb ->> 'root_cause'
         ELSE NULL
       END AS root_cause
  FROM market.source_quality_metrics
 WHERE source = 'gdelt_events'
 ORDER BY as_of_date DESC, id ASC
 LIMIT 1
`.trim()

export const DQ_RECOMMENDATION_DECISION_AVAILABILITY_STATS_PG_SQL = `
WITH latest_days AS (
  SELECT date
    FROM core.daily_recommendations
   WHERE date <= $1
   GROUP BY date
   ORDER BY date DESC
   LIMIT 5
),
parsed_dr AS MATERIALIZED (
  SELECT dr.date,
         dr.signal,
         dr.has_buy_signal,
         CASE
           WHEN sv_compat.json_valid(dr.score_components) THEN dr.score_components::jsonb
           ELSE NULL
         END AS sc_json,
         CASE
           WHEN sv_compat.json_valid(dr.alpha_allocation) THEN dr.alpha_allocation::jsonb
           ELSE NULL
         END AS alloc_json
    FROM core.daily_recommendations dr
    JOIN latest_days ld ON ld.date = dr.date
),
daily AS (
  SELECT date,
         SUM(CASE
               WHEN sc_json IS NOT NULL
                AND sc_json -> 'mlEdgePolicy' ->> 'signal' IN ('BUY', 'STRONG_BUY')
                AND sc_json -> 'coreFamilyEvidence' -> 'formal_model_contract_passed' IN ('true'::jsonb, '1'::jsonb)
                AND CASE
                      WHEN jsonb_typeof(sc_json -> 'coreFamilyEvidence' -> 'active_family_count') = 'number'
                      THEN (sc_json -> 'coreFamilyEvidence' ->> 'active_family_count')::double precision
                      ELSE 0.0
                    END >= 2.0
               THEN 1 ELSE 0
             END)::BIGINT AS upstream_formal_buy_count,
         SUM(CASE WHEN COALESCE(has_buy_signal, 0) = 1 AND signal = 'BUY' THEN 1 ELSE 0 END)::BIGINT AS final_buy_count,
         SUM(CASE
               WHEN signal = 'POTENTIAL_BUY'
                 OR (alloc_json IS NOT NULL AND alloc_json -> 'potential_buy' IN ('true'::jsonb, '1'::jsonb))
               THEN 1 ELSE 0
             END)::BIGINT AS potential_buy_count
    FROM parsed_dr
   GROUP BY date
),
ordered AS (
  SELECT *,
         ROW_NUMBER() OVER (ORDER BY date DESC) AS recency_rank,
         CASE
           WHEN upstream_formal_buy_count > 0 AND final_buy_count + potential_buy_count = 0
           THEN 1 ELSE 0
         END AS stranded
    FROM daily
)
SELECT COUNT(*)::BIGINT AS observed_days,
       SUM(CASE WHEN upstream_formal_buy_count > 0 THEN 1 ELSE 0 END)::BIGINT AS upstream_signal_days,
       SUM(stranded)::BIGINT AS recent_stranded_days,
       SUM(final_buy_count)::BIGINT AS final_buy_rows,
       SUM(potential_buy_count)::BIGINT AS potential_buy_rows,
       MAX(CASE WHEN recency_rank = 1 THEN date END) AS latest_date,
       MAX(CASE WHEN recency_rank = 1 THEN upstream_formal_buy_count ELSE 0 END)::BIGINT AS latest_upstream_formal_buy_count,
       MAX(CASE WHEN recency_rank = 1 THEN final_buy_count ELSE 0 END)::BIGINT AS latest_final_buy_count,
       MAX(CASE WHEN recency_rank = 1 THEN potential_buy_count ELSE 0 END)::BIGINT AS latest_potential_buy_count,
       CASE
         WHEN MAX(CASE WHEN recency_rank = 1 THEN stranded ELSE 0 END) = 0 THEN 0::BIGINT
         ELSE COALESCE(MIN(CASE WHEN stranded = 0 THEN recency_rank END) - 1, COUNT(*))::BIGINT
       END AS consecutive_stranded_days
  FROM ordered
`.trim()

export const DQ_HELD_PAPER_POSITIONS_PG_SQL = `
SELECT symbol
  FROM paper.paper_positions
 WHERE account_id = 1
   AND shares > 0
 ORDER BY symbol ASC
`.trim()
