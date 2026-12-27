import { closeHandedOffIndicatorRun } from './indicatorQueueDispatch'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
import { R33_MONTHLY_PROMOTION_DESIGN_DISABLED } from './designDisabledSteps'
import { readOfficialRestrictionReadiness, type OfficialRefresh } from './tradingRestrictionReadiness'
import { withIndicatorFinalizeLease } from './indicatorFinalizeLease'
import {
  INDICATOR_FINALIZE_STAGES,
  MATURE_EVIDENCE_PHASES,
  isIndicatorFinalizeStage,
  isMatureEvidencePhase,
  markIndicatorFinalizeStageFinished,
  markIndicatorFinalizeStageStarted,
  mergeIndicatorFinalizeProgress,
  nextIndicatorFinalizeStage,
  normalizeIndicatorFinalizeStage,
  parseIndicatorFinalizeProgress,
  readIndicatorFinalizeProgress,
  stageAfter,
  writeIndicatorFinalizeProgress,
  type IndicatorFinalizeProgress,
  type IndicatorFinalizeStage,
  type IndicatorFinalizeStageTime,
  type MatureEvidencePhase,
} from './indicatorFinalizeStages'
import { indicatorQueueDurationMs } from './indicatorQueueTiming'
import { prepareIndicatorRegime } from './indicatorRegimePrerequisite'
import { materializeIndicatorSessions } from './indicatorSessionPrerequisite'
import { brokerDailyReadiness } from './finLabBrokerReadiness'
import {
  ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS,
  active8OofColabContinuationDelay,
  active8OofContinuationDelay,
} from './active8OofContinuationPolicy'
import {
  ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS,
  evaluateColabContinuationBudget,
  formatColabPreAuthReminderMessage,
  formatColabPreAuthTimeoutMessage,
  isActive8OofColabFailClosedError,
  isColabProducerSelection,
  latestAuthorizedAtWithNow,
  parseAuthorizedAtIsoUtc,
  parseOptionalActive8OofProducer,
  parseTicketProducerMetadata,
  type Active8OofProducer,
} from './active8OofProducerPolicy'
import type { Bindings, UpdateQueueMsg } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { loadActiveCoreStockIdentities, loadCoreStockIdentitiesBySymbols } from './stockIdentityMarketBridge'
import { isTwEquityLimitDownClose } from './twEquityMarketContract'
import {
  historicalLearningLineageBlockedMessage,
  historicalLearningLineageDecision,
} from './historicalLearningLineageGuard'
import { checkAlerts } from './localMaintenance'
import { crawlAndStoreNews } from './news'
import {
  buildIndicatorPriceReadStatement,
  type IndicatorPriceRow,
  prepareIndicatorUpsert,
} from './technicalIndicators'
import { fetchAndStoreStockData } from '../routes/stocks'
import { assertMarketDataReady, loadMarketDataReadinessStats } from './marketDataReadiness'
import { runRegimeCompute } from './controllerDailyWorkflows'
import { readMarketRegimeState, restoreMarketRegimeStateFromHistory } from './marketRegimeState'
import {
  FINLAB_DAILY_VALUATION_FIELDS,
  buildFinLabDailyRunId,
  isFinLabDispatchTransportError,
  runFinLabV4Backfill,
} from './controllerResearchWorkflows'
import { runOfficialMarketSummaryRefresh } from './officialMarketSummaryRefresh'
import { enqueuePostScreenerPipelineContinuation } from './postScreenerContinuation'
import {
  claimPipelineStage,
  enqueuePipelineStage,
  markPipelineStage,
  markPipelineStageFenced,
  startPipelineStageLeaseHeartbeat,
} from './pipelineStageLease'
import { classifySchedulerSummary, logSchedulerResult } from './schedulerRunLogger'
import { schedulerTicketStatusForRunLog } from './schedulerExecutionTickets'
import { runFinLabCompletionStage, dispatchFinLabCompletion, rearmFinLabMarketCompletion } from './finlabCompletionOutbox'
import { writeSystemLog } from './notify'
import {
  claimOperatorAlertKeys,
  operatorAlertDelivered,
  recordOperatorAlertNotSent,
  recordOperatorAlertResult,
  sendOperatorAlertBestEffort,
  sendOperatorAlertOnce,
} from './operatorAlert'
import { refreshExpectedReturnServingState } from './expectedReturnServingState'
import {
  resolveEveningChainClosureDurationMs,
  resolveEveningChainRunAuthority,
} from './eveningChainRunAuthority'
import { inspectExpectedReturnLifecycleHealth } from './expectedReturnServingRegistry'
import {
  finLabCanonicalDatasetsForLane,
  finLabContractFlagDefault,
  finLabRequiredFieldsForLane,
  finLabSentinelFieldForLane,
  classifyFinLabLateLaneNotReady,
  classifyFinLabTransientFailure,
  finLabLatePublicationFields,
  finLabLatePublicationFieldsForLane,
  finLabLateRetryCutoffPassed,
  finLabLateRetryCutoffTw,
} from './finlabSourceContract'
import { FINLAB_DISPATCH_ATTEMPT_MAX, finLabStartMarkerKey, resolveFinLabDispatchFence } from './finLabDispatchFence'
import { CONTROLLER_PROXY_TIMEOUT_MS } from './officialRestrictionSources'
import {
  INDICATOR_QUEUE_SHARD_COUNT,
  indicatorFinalizeDeferredKey,
  recordIndicatorQueueBatchProgress,
} from './indicatorQueueRecovery'

const UPDATE_BATCH_SIZE = 40
const UPDATE_SHARD_COUNT = INDICATOR_QUEUE_SHARD_COUNT
const INDICATOR_BATCH_CONCURRENCY = 4
const NEWS_BATCH_CONCURRENCY = 2
const FINALIZE_RECHECK_DELAY_MS = 30_000
const FINALIZE_RECHECK_MAX_ATTEMPTS = 10
// Every finalizer stage is one queue invocation (at most 15 min wall time) that renews the lease on entry, so a
// live owner never needs longer; a killed owner is taken over about a minute after the platform limit.
const FINALIZE_LEASE_TTL_MS = 16 * 60_000
const FINALIZE_CONTINUATION_RETRY_DELAY_SECONDS = 2 * 60
const FINALIZE_CONTINUATION_MAX_ATTEMPTS = 45
const SOURCE_READINESS_RETRY_DELAY_SECONDS = 10 * 60
const SOURCE_READINESS_RETRY_MAX_ATTEMPTS = 9
const SOURCE_READINESS_FINLAB_REFRESH_COOLDOWN_SECONDS = 45 * 60
const FINLAB_PENDING_WATCHDOG_STALE_MS = 15 * 60_000
// The FinLab Modal function keeps its container warm for scaledown_window=60s and works in /tmp/<run_id>; a resend
// of the same run_id landing there finds the previous attempt's output and fails with output_already_exists.
// Worst case after the record is written: three 30s callback POSTs with backoff, a progress POST, then 60s idle ≈ 160s.
const FINLAB_TRANSIENT_RESEND_MIN_AGE_MS = 5 * 60_000
const FINLAB_POST_CANONICAL_WATCHDOG_STALE_MS = 2 * 60_000
const FINLAB_PENDING_WATCHDOG_MAX_ATTEMPTS = 3
/**
 * A FinLab dispatch sent less than this before the contract cutoff (after 22:55:00 TW with the 23:00 cutoff) and
 * never called back gets no watchdog resend (Wei 10/30, r7 Minor 1). One sent at or before it keeps its rescue
 * resend: stale (15 min) by the 23:10 watchdog run at the latest.
 */
const FINLAB_NO_RESEND_BEFORE_CUTOFF_MS = 5 * 60_000
const STRATEGY_LEARNING_QUEUE_CHUNK_SIZE = 80

export function planActive8OofContinuationCollisionRetry(
  summary: string,
  currentAttempt: number,
): { attempt: number; delaySeconds: number } | null {
  const normalized = String(summary ?? '').trim()
  if (
    !normalized.includes('active8_oof_lifecycle status=pending')
    || !normalized.includes('reason=materialization_job_active')
  ) {
    return null
  }
  if (
    !Number.isInteger(currentAttempt)
    || currentAttempt < 1
    || currentAttempt >= ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS
  ) {
    throw new Error(`active8_oof_continuation_collision_exhausted:${currentAttempt}`)
  }
  return {
    attempt: currentAttempt + 1,
    delaySeconds: active8OofContinuationDelay(currentAttempt + 1),
  }
}

export function planActive8OofColabContinuationCollisionRetry(
  summary: string,
  currentAttempt: number,
  authorizedAt: string | null | undefined,
  nowMs?: number,
  acceptedAt?: string | null | undefined,
): { attempt: number; delaySeconds: number } | null {
  const normalized = String(summary ?? '').trim()
  if (
    !normalized.includes('active8_oof_lifecycle status=pending')
    || !normalized.includes('reason=materialization_job_active')
  ) {
    return null
  }
  if (!Number.isInteger(currentAttempt) || currentAttempt < 1) {
    throw new Error(`active8_oof_colab_attempt_invalid:${currentAttempt}`)
  }
  const nextAttempt = currentAttempt + 1
  const budget = evaluateColabContinuationBudget({ authorizedAt, acceptedAt, nowMs, attempt: nextAttempt })
  if (!budget.allowed) {
    throw new Error(budget.reason)
  }
  return {
    attempt: nextAttempt,
    delaySeconds: active8OofColabContinuationDelay(nextAttempt),
  }
}

const FINLAB_CANONICAL_DAILY_CHECKS = [
  {
    key: 'canonical_market_daily:listed_otc',
    table: 'canonical_market_daily',
    minRows: 1000,
  },
  {
    key: 'canonical_chip_daily:listed_otc',
    table: 'canonical_chip_daily',
    minRows: 1000,
  },
  {
    key: 'canonical_institutional_amount_daily:listed_otc',
    table: 'canonical_institutional_amount_daily',
    minRows: 1,
  },
] as const

const UPDATE_UNIVERSE_WHERE = `
  COALESCE(UPPER(market), '') NOT IN ('US', 'NYSE', 'NASDAQ')
  AND COALESCE(UPPER(market), '') NOT LIKE '%ETF%'
  AND COALESCE(UPPER(market), '') NOT LIKE '%WARRANT%'
`

function resolveUpdateDate(runDate?: string | null): string {
  const value = (runDate || '').trim()
  if (!value) return new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    throw new Error(`Invalid update date: ${value}; expected YYYY-MM-DD`)
  }
  return value
}

function isBulkPriceSourceNotReady(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error)
  return /Bulk price source incomplete|TWSE source failed|TPEX source failed|official[_ ]market[_ ]summary|price rows=\d+\/|chip latest=|chip rows=\d+\/|margin rows=\d+\//i.test(message)
}

function isFinLabCanonicalReadinessError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error)
  return /FinLab canonical daily not ready|source readiness not ready after refresh/i.test(message)
}

function currentTaipeiDate(): string {
  return new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
}

/** The exchanges publish ex-dividend forecasts weeks ahead; a day of upstream failure must not blank it. */
const EX_DIVIDEND_FORECAST_TTL_SECONDS = 7 * 86400

function isHistoricalReplayDate(date: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(date) && date < currentTaipeiDate()
}

async function finLabCanonicalTableStats(
  db: D1Database,
  table: string,
  targetDate: string,
): Promise<{ table: string; latestDate: string | null; rowsOnLatest: number; rowsOnTarget: number }> {
  const latest = await db.prepare(`SELECT MAX(date) AS latest_date FROM ${table}`).first<{ latest_date: string | null }>()
  const latestDate = latest?.latest_date ?? null
  if (!latestDate) return { table, latestDate: null, rowsOnLatest: 0, rowsOnTarget: 0 }
  const row = await db.prepare(`SELECT COUNT(*) AS count FROM ${table} WHERE date = ?`).bind(latestDate).first<{ count: number }>()
  const target = await db.prepare(`SELECT COUNT(*) AS count FROM ${table} WHERE date = ?`).bind(targetDate).first<{ count: number }>()
  return {
    table,
    latestDate,
    rowsOnLatest: Number(row?.count ?? 0),
    rowsOnTarget: Number(target?.count ?? 0),
  }
}

async function assertFinLabCanonicalDailyReady(db: D1Database, targetDate: string): Promise<string> {
  const checks = await finLabCanonicalDailyReadinessChecks(db, targetDate)
  const errors = checks.filter((check) => !check.ok).map((check) => check.summary)
  if (errors.length) {
    throw new Error(`FinLab canonical daily not ready: ${errors.join('; ')}`)
  }
  return `FinLab canonical ready for ${targetDate}: ${checks.map((row) => row.summary).join(' ')}`
}

type ReadinessCheck = {
  key: string
  ok: boolean
  summary: string
}

async function finLabCanonicalDailyReadinessChecks(
  db: D1Database,
  targetDate: string,
): Promise<ReadinessCheck[]> {
  const stats = await Promise.all(
    FINLAB_CANONICAL_DAILY_CHECKS.map((check) => finLabCanonicalTableStats(db, check.table, targetDate)),
  )
  const checks: ReadinessCheck[] = []
  for (const stat of stats) {
    const check = FINLAB_CANONICAL_DAILY_CHECKS.find((item) => item.table === stat.table)!
    const parts: string[] = []
    if (!stat.latestDate || stat.latestDate < targetDate) {
      parts.push(`${stat.table} latest=${stat.latestDate ?? 'none'} before expected=${targetDate}`)
    }
    if (stat.rowsOnTarget < check.minRows) {
      parts.push(`${stat.table} target_rows=${stat.rowsOnTarget}/${check.minRows} date=${targetDate}`)
    }
    if (parts.length) {
      checks.push({
        key: check.key,
        ok: false,
        summary: parts.join('; '),
      })
    } else {
      checks.push({
        key: check.key,
        ok: true,
        summary: `${stat.table}=${stat.rowsOnTarget}`,
      })
    }
  }
  return checks
}

type SourceReadinessSnapshot = {
  ok: boolean
  checks: ReadinessCheck[]
  summary: string
  missingKeys: string[]
}

type SchedulerRunSnapshot = {
  status?: string
  summary?: string
  error?: string
  timestamp?: string
  run_id?: string
}

function schedulerSummaryField(entry: SchedulerRunSnapshot | null, field: string): string | null {
  const match = String(entry?.summary ?? '').match(new RegExp(`(?:^|\\s)${field}=([^\\s;]+)`))
  return match?.[1] ?? null
}

// Reservations and unconfirmed dispatches record `function_call_id=unknown`.
// Sending it as a supersede target makes the controller's fail-closed cancel
// reject the retry, so there is no Modal call to cancel in that case.
export function finLabSupersedeCallId(entry: SchedulerRunSnapshot | null): string | null {
  const id = schedulerSummaryField(entry, 'function_call_id')
  return id && id !== 'unknown' ? id : null
}

function isFinLabQuotaLimitLog(entry: SchedulerRunSnapshot | null): boolean {
  const text = `${entry?.summary ?? ''} ${entry?.error ?? ''}`
  return /Usage exceed|quota|VIP program|5000\s*MB\/day/i.test(text)
}

async function readSchedulerRunLogKey(
  env: Bindings,
  key: string,
): Promise<SchedulerRunSnapshot | null> {
  try {
    return await env.KV.get(key, 'json') as SchedulerRunSnapshot | null
  } catch (error) {
    const raw = await env.KV.get(key).catch(() => null)
    console.warn(`[updateOrchestrator] malformed scheduler run log ignored key=${key}:`, error)
    return raw
      ? {
          status: 'error',
          summary: `malformed scheduler run log ignored: ${raw.slice(0, 160)}`,
        }
      : null
  }
}

async function readSchedulerRunLog(
  env: Bindings,
  task: string,
  runDate: string,
): Promise<SchedulerRunSnapshot | null> {
  return (
    await readSchedulerRunLogKey(env, `scheduler:run:${task}:${runDate}`)
  ) ?? (
    await readSchedulerRunLogKey(env, `cron:log:${task}:${runDate}`)
  )
}

async function hasEveningChainSucceeded(env: Bindings, runDate: string): Promise<boolean> {
  const entry = await readSchedulerRunLog(env, 'evening-chain', runDate)
  return entry?.status === 'success'
}

/**
 * In-flight status of today's evening chain. 'waiting' counts only for a FinLab late lane the watchdog
 * still retries before the contract cutoff (C28-25); after the cutoff a manual restart is the fallback.
 */
async function eveningChainInFlightStatus(env: Bindings, runDate: string): Promise<'running' | 'triggered' | 'waiting' | null> {
  const entry = await readSchedulerRunLog(env, 'evening-chain', runDate)
  const status = entry?.status
  if (status === 'running' || status === 'triggered') return status
  return status === 'waiting' && /(?:^|\s)awaiting_late_lane(?:\s|$)/.test(entry?.summary ?? '')
    && !finLabLateRetryCutoffPassed(runDate) ? 'waiting' : null
}

/** Marks a summary whose run log stays with the FinLab late-lane watchdog; trigger routes do not log it. */
export const FINLAB_LATE_LANE_WATCHDOG_OWNER = 'late_lane_owner=finlab_watchdog'

async function countReadinessRows(
  db: D1Database,
  key: string,
  sql: string,
  params: unknown[],
  minRows: number,
): Promise<ReadinessCheck> {
  try {
    const row = await db.prepare(sql).bind(...params).first<{ count: number }>()
    const count = Number(row?.count ?? 0)
    return {
      key,
      ok: count >= minRows,
      summary: count >= minRows ? `${key}=${count}` : `${key} rows=${count}/${minRows}`,
    }
  } catch (e) {
    return {
      key,
      ok: false,
      summary: `${key} query failed: ${e instanceof Error ? e.message : String(e)}`,
    }
  }
}

/**
 * One day of regime context is ~1k rows (large-trader rows kept to d1_category_scope) written in chunks, so a row per dataset does not show the
 * day was materialized. It counts as written once a FinLab daily run for that date left its OPS_DB
 * receipt (inserted only after the market write is acknowledged) and the table holds at least the
 * rows the latest such receipt acknowledged. Latest, not the largest: receipts written before
 * d1_category_scope (MK-1) counted large-trader rows D1 no longer keeps, and MK-4 deletes those rows,
 * so a re-materialized date is judged by the write acknowledged last. Rows are only ever deleted by
 * MK-4, so for a date nothing pruned this asks no less than the largest receipt did.
 */
async function regimeContextDailyReadinessChecks(env: Bindings, targetDate: string): Promise<ReadinessCheck[]> {
  const table = 'canonical_regime_context_daily'
  const runPrefix = `finlab-v4-daily-${targetDate.replace(/-/g, '')}`
  try {
    const [datasets, receipt] = await Promise.all([
      databaseForDataDomain(env, 'market').prepare(
        'SELECT dataset, COUNT(*) AS count FROM canonical_regime_context_daily WHERE date = ? GROUP BY dataset',
      ).bind(targetDate).all<{ dataset: string | null; count: number | null }>(),
      databaseForDataDomain(env, 'ops').prepare(`
        SELECT row_count
          FROM finlab_materialization_receipts_v1
         WHERE run_id >= ? AND run_id < ?
           AND dataset = 'canonical_regime_context_daily'
           AND data_date = ?
           AND status = 'write_acknowledged'
         ORDER BY persisted_at DESC, generated_at DESC, run_id DESC
         LIMIT 1
      `).bind(`${runPrefix}-`, `${runPrefix}.`, targetDate).first<{ row_count: number | null }>(),
    ])
    const rowsByDataset = new Map<string, number>()
    for (const row of datasets.results ?? []) rowsByDataset.set(String(row.dataset ?? ''), Number(row.count ?? 0))
    const datasetCheck = (suffix: string, dataset: string): ReadinessCheck => {
      const key = `${table}:${suffix}`
      const count = rowsByDataset.get(dataset) ?? 0
      return { key, ok: count >= 1, summary: count >= 1 ? `${key}=${count}` : `${key} rows=${count}/1` }
    }
    const key = `${table}:materialized`
    const rows = Array.from(rowsByDataset.values()).reduce((sum, count) => sum + count, 0)
    const receipts = receipt ? 1 : 0
    const acknowledged = Number(receipt?.row_count ?? 0)
    const materialized = receipts > 0 && acknowledged > 0 && rows >= acknowledged
    return [
      datasetCheck('pcr', 'tw_option_put_call_ratio'),
      datasetCheck('large_trader', 'tw_taifex_futures_large_trader'),
      {
        key,
        ok: materialized,
        summary: materialized
          ? `${key}=${rows} receipt_rows=${acknowledged}`
          : `${key} waiting: rows=${rows} receipt_rows=${receipts > 0 ? acknowledged : 'missing'}`,
      },
    ]
  } catch (e) {
    const reason = e instanceof Error ? e.message : String(e)
    return ['pcr', 'large_trader', 'materialized'].map((suffix) => ({
      key: `${table}:${suffix}`,
      ok: false,
      summary: `${table}:${suffix} query failed: ${reason}`,
    }))
  }
}

async function sourceKeyCanonicalParityReadiness(
  sourceDb: D1Database,
  canonicalDb: D1Database,
  options: {
    key: string
    targetDate: string
    lane: string
    field: string
    canonicalSql: string
    canonicalParams: unknown[]
  },
): Promise<ReadinessCheck> {
  try {
    const [sourceKey, canonical] = await Promise.all([
      sourceDb.prepare(`
        SELECT status, target_rows, latest_date
          FROM source_key_report
         WHERE target_date=? AND lane=? AND field=?
         ORDER BY updated_at DESC
         LIMIT 1
      `).bind(options.targetDate, options.lane, options.field).first<{
        status: string | null
        target_rows: number | null
        latest_date: string | null
      }>(),
      canonicalDb.prepare(options.canonicalSql).bind(...options.canonicalParams).first<{ count: number | null }>(),
    ])
    const status = String(sourceKey?.status ?? '').toLowerCase()
    const expected = Number(sourceKey?.target_rows ?? 0)
    const actual = Number(canonical?.count ?? 0)
    const latestDate = sourceKey?.latest_date ?? null
    const sourceReady = (status === 'ok' || status === 'skipped_reused')
      && expected > 0
      && latestDate === options.targetDate
    const parity = sourceReady && actual === expected
    return {
      key: options.key,
      ok: parity,
      summary: parity
        ? `${options.key} canonical=${actual} raw=${expected} parity=exact`
        : `${options.key} waiting: status=${status || 'missing'} latest=${latestDate ?? 'missing'} canonical=${actual} raw=${expected}`,
    }
  } catch (e) {
    return {
      key: options.key,
      ok: false,
      summary: `${options.key} parity query failed: ${e instanceof Error ? e.message : String(e)}`,
    }
  }
}

export function officialTradingRestrictionsRefreshComplete(
  refresh: { status?: string; trade_date?: string; checked_at?: string } | null,
  checkedAt: string | null,
  targetDate: string,
): boolean {
  return refresh?.status === 'success'
    && refresh.trade_date === targetDate
    && Boolean(checkedAt)
    && refresh.checked_at === checkedAt
}

/**
 * board#866: honor #753's 5-minute per-source failure backoff (`OFFICIAL_SOURCE_FAILURE_BACKOFF_MS`)
 * before retrying a full official refresh from evening continuations, so 2-minute continuation ticks
 * do not hammer failing official feeds.
 */
export function officialTradingRestrictionsInFailureBackoff(
  refresh: OfficialRefresh | null,
  targetDate: string,
  nowMs: number,
  backoffMs: number,
): boolean {
  if (!refresh || refresh.trade_date !== targetDate) return false
  const failedTimestamps: string[] = []
  if (refresh.source_failed_at) {
    for (const iso of Object.values(refresh.source_failed_at)) {
      if (iso) failedTimestamps.push(iso)
    }
  }
  if (failedTimestamps.length === 0 && refresh.status === 'error' && refresh.checked_at) {
    failedTimestamps.push(refresh.checked_at)
  }
  return failedTimestamps.some((iso) => {
    const failedAtMs = Date.parse(iso)
    return Number.isFinite(failedAtMs) && nowMs - failedAtMs < backoffMs
  })
}

async function tradingRestrictionsDailyReadinessCheck(
  env: Bindings,
  targetDate: string,
): Promise<ReadinessCheck> {
  const key = 'canonical_trading_restrictions:daily_micro_lane'
  try {
    const [quality, canonical, { checkedAt, refresh: officialRefresh }] = await Promise.all([
      databaseForDataDomain(env, 'market').prepare(`
        SELECT freshness_status, missing_rate, latest_materialization, metrics_json
          FROM source_quality_metrics
         WHERE source = 'finlab'
           AND dataset = 'trading_restrictions'
           AND as_of_date = ?
         ORDER BY latest_materialization DESC
         LIMIT 1
      `).bind(targetDate).first<{
        freshness_status: string | null
        missing_rate: number | null
        latest_materialization: string | null
        metrics_json: string | null
      }>(),
      databaseForDataDomain(env, 'market').prepare(`
        SELECT COUNT(*) AS count,
               MAX(source_date) AS latest_source_date,
               MAX(updated_at) AS latest_materialization
          FROM canonical_trading_restrictions
         WHERE source = 'finlab.trading_attention'
           AND source_date <= ?
           AND (end_date IS NULL OR end_date >= ?)
      `).bind(targetDate, targetDate).first<{
        count: number | null
        latest_source_date: string | null
        latest_materialization: string | null
      }>(),
      readOfficialRestrictionReadiness(env.KV, targetDate),
    ])
    const freshness = String(quality?.freshness_status ?? '').trim().toLowerCase()
    const finlabFresh = Boolean(quality) && !/empty|missing|failed|stale|disabled|error/i.test(freshness)
    if (finlabFresh) {
      return {
        key,
        ok: true,
        summary: `${key} finlab=${quality?.freshness_status ?? 'ok'} materialized=${quality?.latest_materialization ?? 'n/a'}`,
      }
    }
    const refreshComplete = officialTradingRestrictionsRefreshComplete(officialRefresh, checkedAt, targetDate)
    if (refreshComplete) {
      return {
        key,
        ok: true,
        summary: `${key} official_complete checked_at=${checkedAt} sources=${JSON.stringify(officialRefresh?.source_counts ?? {})}`,
      }
    }

    const canonicalRows = Number(canonical?.count ?? 0)
    return {
      key,
      ok: false,
      summary: `${key} waiting: finlab=${quality?.freshness_status ?? 'missing'} official=${officialRefresh?.status ?? 'missing'} checked_at=${checkedAt ?? 'missing'} canonical_active_rows=${canonicalRows} canonical_latest_source_date=${canonical?.latest_source_date ?? 'missing'} canonical_materialized=${canonical?.latest_materialization ?? 'missing'}`,
    }
  } catch (e) {
    return {
      key,
      ok: false,
      summary: `${key} query failed: ${e instanceof Error ? e.message : String(e)}`,
    }
  }
}

/**
 * One operator alert per trade date and official source (`operator-alert:<key>` marker; an
 * undelivered alert is retried by the next refresh of that day, see operatorAlert.ts). Raised
 * from the evening chain's two refreshes; paper entry-time refreshes run in the native bundle
 * and only log. Never throws.
 */
export async function alertOfficialRestrictionFailures(env: Bindings, tradeDate: string, error: unknown): Promise<void> {
  try {
    const failed = (error as { failedSources?: unknown })?.failedSources
    const sources: Array<{ source: string; error: string }> = Array.isArray(failed)
      ? failed as Array<{ source: string; error: string }>
      : [{ source: 'refresh', error: error instanceof Error ? error.message : String(error) }]
    const { due, deferred } = await claimOperatorAlertKeys(env,
      sources.map(({ source }) => ({ key: `official-restrictions:${tradeDate}:${source}` })))
    const message = (rows: typeof sources) => `官方交易限制來源失敗 trade_date=${tradeDate}: `
      + rows.map((row) => `${row.source} (${String(row.error).slice(0, 160)})`).join('; ')
      + '。失敗來源沿用上次成功的 KV／D1 資料，不會當成空清單。'
    if (deferred.length > 0) {
      await recordOperatorAlertNotSent(env, 'official-trading-restrictions', 'not_sent:deferred',
        message(sources.filter(({ source }) => deferred.includes(`official-restrictions:${tradeDate}:${source}`))))
    }
    if (due.length === 0) return
    const dueSources = sources.filter(({ source }) => due.some(({ key }) => key === `official-restrictions:${tradeDate}:${source}`))
    const result = await sendOperatorAlertBestEffort(env, 'official-trading-restrictions', message(dueSources))
    await recordOperatorAlertResult(env, due, result)
  } catch (alertError) {
    console.warn(`[TradingRestrictions] alert failed: ${alertError instanceof Error ? alertError.name : typeof alertError}`)
  }
}

async function ensureTradingRestrictionsDailyReadiness(
  env: Bindings,
  targetDate: string,
): Promise<ReadinessCheck> {
  let readiness = await tradingRestrictionsDailyReadinessCheck(env, targetDate)
  if (readiness.ok || isHistoricalReplayDate(targetDate)) return readiness
  const { OFFICIAL_SOURCE_FAILURE_BACKOFF_MS, refreshOfficialTradingRestrictions } = await import('./tradingRestrictions')
  const { refresh } = await readOfficialRestrictionReadiness(env.KV, targetDate)
  if (officialTradingRestrictionsInFailureBackoff(refresh, targetDate, Date.now(), OFFICIAL_SOURCE_FAILURE_BACKOFF_MS)) {
    return readiness
  }
  try {
    await refreshOfficialTradingRestrictions(env, targetDate)
  } catch (error) {
    await alertOfficialRestrictionFailures(env, targetDate, error)
    throw error
  }
  readiness = await tradingRestrictionsDailyReadinessCheck(env, targetDate)
  if (!readiness.ok) {
    throw new Error(`official trading restrictions refresh did not satisfy readiness: ${readiness.summary}`)
  }
  return readiness
}

async function checkEveningChainSourceReadiness(
  env: Bindings,
  targetDate: string,
): Promise<SourceReadinessSnapshot> {
  const checks: ReadinessCheck[] = []

  checks.push(...await finLabCanonicalDailyReadinessChecks(databaseForDataDomain(env, 'market'), targetDate))
  checks.push(...await brokerDailyReadiness(databaseForDataDomain(env, 'market'), targetDate))
  checks.push(await tradingRestrictionsDailyReadinessCheck(env, targetDate))

  try {
    const ready = await assertMarketDataReady(env, targetDate, { requireIndicators: false })
    checks.push({ key: 'official_supplemental_market_data', ok: true, summary: ready.summary })
  } catch (e) {
    checks.push({
      key: 'official_supplemental_market_data',
      ok: false,
      summary: e instanceof Error ? e.message : String(e),
    })
  }

  const canonicalChecks = await Promise.all([
    countReadinessRows(
      databaseForDataDomain(env, 'market'),
      'canonical_market_index_daily:twii',
      "SELECT COUNT(*) AS count FROM canonical_market_index_daily WHERE date = ? AND symbol IN ('TWII', 'TAIEX')",
      [targetDate],
      1,
    ),
    countReadinessRows(
      databaseForDataDomain(env, 'market'),
      'canonical_market_index_daily:twoii',
      "SELECT COUNT(*) AS count FROM canonical_market_index_daily WHERE date = ? AND symbol IN ('TWOII', 'OTC', 'TPEX')",
      [targetDate],
      1,
    ),
    countReadinessRows(
      databaseForDataDomain(env, 'market'),
      'canonical_futures_daily:txf_day',
      "SELECT COUNT(*) AS count FROM canonical_futures_daily WHERE date = ? AND symbol IN ('TXF', 'TX') AND session = 'day'",
      [targetDate],
      1,
    ),
    countReadinessRows(
      databaseForDataDomain(env, 'market'),
      'canonical_market_summary_daily:listed_otc',
      "SELECT COUNT(DISTINCT market_segment) AS count FROM canonical_market_summary_daily WHERE date = ? AND market_segment IN ('LISTED', 'OTC')",
      [targetDate],
      2,
    ),
    regimeContextDailyReadinessChecks(env, targetDate),
    sourceKeyCanonicalParityReadiness(
      databaseForDataDomain(env, 'ops'),
      databaseForDataDomain(env, 'market'),
      {
      key: 'canonical_fundamental_features:valuation_daily_pe',
      targetDate,
      lane: 'fundamental_factor_diversity',
      field: 'pe',
      canonicalSql: "SELECT COUNT(*) AS count FROM canonical_fundamental_features WHERE available_date=? AND as_of_date<=? AND source='finlab.daily_valuation' AND pe IS NOT NULL",
      canonicalParams: [targetDate, targetDate],
    }),
    sourceKeyCanonicalParityReadiness(
      databaseForDataDomain(env, 'ops'),
      databaseForDataDomain(env, 'market'),
      {
      key: 'canonical_fundamental_features:valuation_daily_pb',
      targetDate,
      lane: 'fundamental_factor_diversity',
      field: 'pb',
      canonicalSql: "SELECT COUNT(*) AS count FROM canonical_fundamental_features WHERE available_date=? AND as_of_date<=? AND source='finlab.daily_valuation' AND pb IS NOT NULL",
      canonicalParams: [targetDate, targetDate],
    }),
  ])
  checks.push(...canonicalChecks.flat())

  const missing = checks.filter((check) => !check.ok)
  return {
    ok: missing.length === 0,
    checks,
    missingKeys: missing.map((check) => check.key),
    summary: missing.length
      ? `source readiness waiting for ${targetDate}: ${missing.map((check) => check.summary).join('; ')}`
      : `source readiness ready for ${targetDate}: ${checks.map((check) => check.summary).join('; ')}`,
  }
}

function readinessDetails(readiness: SourceReadinessSnapshot): string[] {
  return readiness.checks.map((check) => `${check.ok ? 'ok' : 'waiting'} ${check.summary}`)
}

function isOfficialMarketSummaryMissingKey(key: string): boolean {
  return key.startsWith('canonical_market_summary_daily:')
}

function hasOfficialMarketSummaryMissing(readiness: SourceReadinessSnapshot): boolean {
  return readiness.missingKeys.some(isOfficialMarketSummaryMissingKey)
}

function isFinLabRefreshableMissingKey(key: string): boolean {
  return key !== 'official_supplemental_market_data' && !isOfficialMarketSummaryMissingKey(key)
}

function hasFinLabRefreshableMissing(readiness: SourceReadinessSnapshot): boolean {
  return readiness.missingKeys.some(isFinLabRefreshableMissingKey)
}

type FinLabKeyScopeEntry = {
  lane: string
  fields: string[]
}

type FinLabRefreshScope = {
  lanes?: string
  canonicalDatasets?: string
  keyScope?: FinLabKeyScopeEntry[]
  keyScopeJson?: string
}

type FinLabRetryScope = FinLabRefreshScope & {
  requestedLanes: string[]
  skippedFetchedLanes: string[]
  keyScopeJson?: string
  retryKeyCount: number
  skippedReadyKeyCount: number
  sentinelKeyCount: number
  quotaBlockedKeyCount: number
  sourceNotReadyLanes: string[]
  partialFailedLanes: string[]
  fullyReadyLanes: string[]
  blockedDatasets: string[]
  materializedDatasets: string[]
}

type SourceKeyReportRow = {
  lane: string | null
  field: string | null
  api_key: string | null
  required: number | null
  status: string | null
  rows: number | null
  target_rows: number | null
  latest_date: string | null
}

function envFlag(env: Bindings, name: string, fallback: boolean): boolean {
  const raw = String((env as Record<string, unknown>)[name] ?? '').trim().toLowerCase()
  if (!raw) return fallback
  if (['1', 'true', 'yes', 'y', 'on'].includes(raw)) return true
  if (['0', 'false', 'no', 'n', 'off'].includes(raw)) return false
  return fallback
}

function finLabKeyReportEnabled(env: Bindings): boolean {
  return envFlag(env, 'FINLAB_KEY_REPORT_ENABLED', finLabContractFlagDefault('FINLAB_KEY_REPORT_ENABLED'))
}

function finLabKeyLevelRetryEnabled(env: Bindings): boolean {
  return envFlag(env, 'FINLAB_KEY_LEVEL_RETRY_ENABLED', finLabContractFlagDefault('FINLAB_KEY_LEVEL_RETRY_ENABLED'))
}

function finLabArtifactReuseEnabled(env: Bindings): boolean {
  return envFlag(env, 'FINLAB_ARTIFACT_REUSE_ENABLED', finLabContractFlagDefault('FINLAB_ARTIFACT_REUSE_ENABLED'))
}

function emptyFinLabRetryScope(sourceScope: FinLabRefreshScope, requestedLanes: string[]): FinLabRetryScope {
  return {
    ...sourceScope,
    requestedLanes,
    skippedFetchedLanes: [],
    retryKeyCount: 0,
    skippedReadyKeyCount: 0,
    sentinelKeyCount: 0,
    quotaBlockedKeyCount: 0,
    sourceNotReadyLanes: [],
    partialFailedLanes: [],
    fullyReadyLanes: [],
    blockedDatasets: [],
    materializedDatasets: [],
  }
}

function csvList(value: string | undefined): string[] {
  return String(value ?? '')
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean)
}

function csvJoin(values: Iterable<string>): string | undefined {
  const list = Array.from(new Set(Array.from(values).map((item) => item.trim()).filter(Boolean)))
  return list.length ? list.join(',') : undefined
}

function canonicalDatasetsForLanes(lanes: string[]): string | undefined {
  const datasets = new Set<string>()
  for (const lane of lanes) {
    for (const dataset of finLabCanonicalDatasetsForLane(lane)) {
      datasets.add(dataset)
    }
  }
  return csvJoin(datasets)
}

// C28-25 (ii): the tool upserts every canonical_chip_daily column, so a chip retry scoped to foreign_net alone would
// NULL margin/short; the tool refuses that apply with finlab_source_not_ready. A scoped entry for a lane with
// contract late_publication fields therefore always carries them, so the retry fetches them or, once they are ok
// for the target date, reuses them. An empty field list already means every key of the lane.
function withLatePublicationFields(entry: FinLabKeyScopeEntry): FinLabKeyScopeEntry {
  const late = finLabLatePublicationFieldsForLane(entry.lane)
  if (!late.length || !entry.fields.length) return entry
  return { ...entry, fields: Array.from(new Set([...entry.fields, ...late])) }
}

function keyScopeJsonForLanes(sourceScope: FinLabRefreshScope, lanes: string[]): string | undefined {
  const allow = new Set(lanes)
  const entries = (sourceScope.keyScope ?? [])
    .filter((entry) => allow.has(entry.lane))
    .map((entry) => withLatePublicationFields({ lane: entry.lane, fields: entry.fields }))
  return entries.some((entry) => entry.fields.length > 0) ? JSON.stringify(entries) : undefined
}

function finLabRefreshScopeForReadiness(readiness: SourceReadinessSnapshot): FinLabRefreshScope {
  const lanes = new Set<string>()
  const datasets = new Set<string>()
  const keyScope = new Map<string, string[]>()

  const addLane = (lane: string, canonicalDatasets: string[], fields: string[] = []) => {
    lanes.add(lane)
    for (const dataset of canonicalDatasets) datasets.add(dataset)
    if (fields.length || !keyScope.has(lane)) keyScope.set(lane, fields)
  }

  for (const key of readiness.missingKeys) {
    if (!isFinLabRefreshableMissingKey(key)) continue
    if (key === 'finlab_primary_canonical') {
      addLane('daily_price', ['canonical_market_daily'])
      addLane('chip_diversity', ['canonical_chip_daily'])
      addLane('institutional_amount_summary', ['canonical_institutional_amount_daily'])
      continue
    }
    if (key.startsWith('canonical_market_daily:')) {
      addLane('daily_price', ['canonical_market_daily'])
      continue
    }
    if (key.startsWith('canonical_chip_daily:')) {
      addLane('chip_diversity', ['canonical_chip_daily'])
      continue
    }
    if (key.startsWith('canonical_institutional_amount_daily:')) {
      addLane('institutional_amount_summary', ['canonical_institutional_amount_daily'])
      continue
    }
    if (key.startsWith('canonical_market_index_daily:')) {
      addLane('regime_context', ['canonical_market_index_daily'])
      continue
    }
    if (key.startsWith('canonical_futures_daily:')) {
      addLane('regime_context', ['canonical_futures_daily'])
      continue
    }
    if (key.startsWith('canonical_regime_context_daily:')) {
      addLane('regime_context', ['canonical_regime_context_daily'])
      continue
    }
    if (key.startsWith('canonical_broker_flow_daily:') || key.startsWith('canonical_broker_rank_daily:')) {
      addLane('broker_flow_diversity', ['canonical_broker_flow_daily', 'canonical_broker_rank_daily'])
      continue
    }
    if (key.startsWith('canonical_fundamental_features:valuation_daily')) {
      addLane('fundamental_factor_diversity', ['canonical_fundamental_features'], [...FINLAB_DAILY_VALUATION_FIELDS])
      continue
    }
    if (key.startsWith('canonical_trading_restrictions:')) {
      addLane('trading_restrictions', ['canonical_trading_restrictions'])
    }
  }
  const keyScopeEntries = Array.from(lanes)
    .map((lane) => ({ lane, fields: keyScope.get(lane) ?? [] }))
  const keyScopeJson = keyScopeEntries.some((entry) => entry.fields.length > 0)
    ? JSON.stringify(keyScopeEntries)
    : undefined

  return {
    lanes: csvJoin(lanes),
    canonicalDatasets: csvJoin(datasets),
    keyScope: keyScopeEntries,
    keyScopeJson,
  }
}

async function fetchedFinLabSourceLanesForTarget(db: D1Database, targetDate: string): Promise<Set<string>> {
  const runPattern = `finlab-v4-daily-${targetDate.replace(/-/g, '')}-%`
  const rows = await db.prepare(`
    SELECT dataset_lane, MAX(finlab_rows) AS finlab_rows
      FROM source_diff_report
     WHERE source = 'finlab'
       AND run_id LIKE ?
     GROUP BY dataset_lane
  `).bind(runPattern).all<{ dataset_lane: string | null; finlab_rows: number | null }>()
  const lanes = new Set<string>()
  for (const row of rows.results ?? []) {
    const lane = String(row.dataset_lane ?? '').trim()
    if (lane && Number(row.finlab_rows ?? 0) > 0) lanes.add(lane)
  }
  return lanes
}

async function readFinLabSourceKeyReportForTarget(
  db: D1Database,
  targetDate: string,
  lanes: string[],
): Promise<SourceKeyReportRow[]> {
  const requestedLanes = Array.from(new Set(lanes.map((lane) => lane.trim()).filter(Boolean)))
  if (!requestedLanes.length) return []
  const placeholders = requestedLanes.map(() => '?').join(',')
  try {
    const rows = await db.prepare(`
      SELECT lane, field, api_key, required, status, rows, target_rows, latest_date
        FROM source_key_report
       WHERE target_date = ?
         AND lane IN (${placeholders})
    `).bind(targetDate, ...requestedLanes).all<SourceKeyReportRow>()
    return rows.results ?? []
  } catch (error) {
    console.warn('[FinLab] source_key_report unavailable; falling back to lane-level retry scope:', error)
    return []
  }
}

function finLabSourceKeyReady(row: SourceKeyReportRow): boolean {
  const status = String(row.status ?? '').toLowerCase()
  if (status !== 'ok' && status !== 'skipped_reused') return false
  return Number(row.target_rows ?? row.rows ?? 0) > 0
}

function finLabSourceKeyLooksSourceNotReady(row: SourceKeyReportRow): boolean {
  const status = String(row.status ?? '').toLowerCase()
  return status === 'empty' || status === 'missing_target_date' || status === 'source_not_ready'
}

function finLabSourceKeyQuotaBlocked(row: SourceKeyReportRow): boolean {
  return String(row.status ?? '').toLowerCase() === 'quota_blocked'
}

export async function finLabRetryScopeForReadiness(
  env: Bindings,
  targetDate: string,
  readiness: SourceReadinessSnapshot,
  options: { allowFetchedLaneRefetch?: boolean } = {},
): Promise<FinLabRetryScope> {
  const sourceScope = finLabRefreshScopeForReadiness(readiness)
  const requestedLanes = csvList(sourceScope.lanes)
  if (!requestedLanes.length) {
    return emptyFinLabRetryScope(sourceScope, requestedLanes)
  }

  const laneLevelRetryScope = async (): Promise<FinLabRetryScope> => {
    const fetchedLanes = await fetchedFinLabSourceLanesForTarget(databaseForDataDomain(env, 'ops'), targetDate)
    const retryLanes = options.allowFetchedLaneRefetch
      ? requestedLanes
      : requestedLanes.filter((lane) => !fetchedLanes.has(lane))
    const skippedFetchedLanes = options.allowFetchedLaneRefetch
      ? []
      : requestedLanes.filter((lane) => fetchedLanes.has(lane))
    return {
      ...emptyFinLabRetryScope({
        lanes: csvJoin(retryLanes),
        canonicalDatasets: canonicalDatasetsForLanes(retryLanes),
        keyScope: sourceScope.keyScope?.filter((entry) => retryLanes.includes(entry.lane)).map(withLatePublicationFields),
        keyScopeJson: keyScopeJsonForLanes(sourceScope, retryLanes),
      }, requestedLanes),
      skippedFetchedLanes,
    }
  }

  if (!finLabKeyReportEnabled(env) || !finLabKeyLevelRetryEnabled(env)) {
    return laneLevelRetryScope()
  }

  const keyRows = await readFinLabSourceKeyReportForTarget(databaseForDataDomain(env, 'ops'), targetDate, requestedLanes)
  if (keyRows.length) {
    const rowsByLane = new Map<string, SourceKeyReportRow[]>()
    for (const row of keyRows) {
      const lane = String(row.lane ?? '').trim()
      if (!lane) continue
      rowsByLane.set(lane, [...(rowsByLane.get(lane) ?? []), row])
    }

    const retryLanes: string[] = []
    const skippedFetchedLanes: string[] = []
    const keyScope: Array<{ lane: string; fields: string[] }> = []
    const sourceNotReadyLanes: string[] = []
    const partialFailedLanes: string[] = []
    const fullyReadyLanes: string[] = []
    const blockedDatasets = new Set<string>()
    const materializedDatasets = new Set<string>()
    let retryKeyCount = 0
    let skippedReadyKeyCount = 0
    let sentinelKeyCount = 0
    let quotaBlockedKeyCount = 0

    for (const lane of requestedLanes) {
      const laneRows = rowsByLane.get(lane) ?? []
      const contractRequiredFields = finLabRequiredFieldsForLane(lane)
      if (!laneRows.length) {
        retryLanes.push(lane)
        keyScope.push(withLatePublicationFields({ lane, fields: contractRequiredFields }))
        retryKeyCount += contractRequiredFields.length
        partialFailedLanes.push(lane)
        for (const dataset of finLabCanonicalDatasetsForLane(lane)) blockedDatasets.add(dataset)
        continue
      }

      const rowsByField = new Map<string, SourceKeyReportRow>()
      for (const row of laneRows) {
        const field = String(row.field ?? '').trim()
        if (field && !rowsByField.has(field)) rowsByField.set(field, row)
      }
      const requiredRows = contractRequiredFields.length
        ? contractRequiredFields.map((field) => rowsByField.get(field)).filter(Boolean) as SourceKeyReportRow[]
        : laneRows.filter((row) => Number(row.required ?? 0) !== 0)
      const scopedRows = requiredRows.length ? requiredRows : laneRows
      const readyRows = scopedRows.filter(finLabSourceKeyReady)
      const missingRequiredFields = contractRequiredFields.filter((field) => !rowsByField.has(field))
      const retryRows = scopedRows.filter((row) => !finLabSourceKeyReady(row))
      skippedReadyKeyCount += readyRows.length
      quotaBlockedKeyCount += retryRows.filter(finLabSourceKeyQuotaBlocked).length

      if (!retryRows.length && !missingRequiredFields.length) {
        const readyFields = Array.from(new Set(
          scopedRows.map((row) => String(row.field ?? '').trim()).filter(Boolean),
        ))
        fullyReadyLanes.push(lane)
        for (const dataset of finLabCanonicalDatasetsForLane(lane)) materializedDatasets.add(dataset)
        if (finLabArtifactReuseEnabled(env)) {
          retryLanes.push(lane)
          keyScope.push(withLatePublicationFields({ lane, fields: readyFields }))
        }
        continue
      }

      const hasReadyRows = readyRows.length > 0
      const retryableRows = retryRows.filter((row) => !finLabSourceKeyQuotaBlocked(row))
      const entireLaneLooksUnavailable = !hasReadyRows && !missingRequiredFields.length && retryableRows.length > 0 && retryableRows.every(finLabSourceKeyLooksSourceNotReady)
      const fields = entireLaneLooksUnavailable
        ? [finLabSentinelFieldForLane(lane) ?? '']
        : [
            ...retryableRows.map((row) => String(row.field ?? '').trim()).filter(Boolean),
            ...missingRequiredFields,
          ]
      const uniqueFields = Array.from(new Set(fields.filter(Boolean)))

      if (uniqueFields.length) {
        retryLanes.push(lane)
        keyScope.push(withLatePublicationFields({ lane, fields: uniqueFields }))
        retryKeyCount += uniqueFields.length
        partialFailedLanes.push(lane)
        for (const dataset of finLabCanonicalDatasetsForLane(lane)) blockedDatasets.add(dataset)
      } else if (retryRows.some(finLabSourceKeyQuotaBlocked)) {
        partialFailedLanes.push(lane)
        for (const dataset of finLabCanonicalDatasetsForLane(lane)) blockedDatasets.add(dataset)
      }
      if (entireLaneLooksUnavailable) {
        sourceNotReadyLanes.push(lane)
        sentinelKeyCount += uniqueFields.length
      }
    }

    return {
      lanes: csvJoin(retryLanes),
      canonicalDatasets: canonicalDatasetsForLanes(retryLanes),
      requestedLanes,
      skippedFetchedLanes,
      keyScopeJson: retryLanes.length ? JSON.stringify(keyScope) : undefined,
      retryKeyCount,
      skippedReadyKeyCount,
      sentinelKeyCount,
      quotaBlockedKeyCount,
      sourceNotReadyLanes,
      partialFailedLanes,
      fullyReadyLanes,
      blockedDatasets: Array.from(blockedDatasets),
      materializedDatasets: Array.from(materializedDatasets),
    }
  }

  return laneLevelRetryScope()
}

function finLabRetryScopeSuffix(scope: FinLabRetryScope): string {
  const parts: string[] = []
  if (scope.lanes) parts.push(`retry_lanes=${scope.lanes}`)
  if (scope.retryKeyCount) parts.push(`retry_keys=${scope.retryKeyCount}`)
  if (scope.skippedReadyKeyCount) parts.push(`skipped_ok_keys=${scope.skippedReadyKeyCount}`)
  if (scope.sentinelKeyCount) parts.push(`sentinel_keys=${scope.sentinelKeyCount}`)
  if (scope.quotaBlockedKeyCount) parts.push(`quota_blocked_keys=${scope.quotaBlockedKeyCount}`)
  if (scope.skippedFetchedLanes.length) {
    parts.push(`skipped_fetched_lanes=${scope.skippedFetchedLanes.join(',')}`)
  }
  if (scope.sourceNotReadyLanes.length) {
    parts.push(`source_not_ready_lanes=${scope.sourceNotReadyLanes.join(',')}`)
  }
  if (scope.materializedDatasets.length) parts.push(`materialized_datasets=${scope.materializedDatasets.join(',')}`)
  if (scope.blockedDatasets.length) parts.push(`blocked_datasets=${scope.blockedDatasets.join(',')}`)
  return parts.length ? `; ${parts.join('; ')}` : ''
}

function finLabRetryScopeDetails(scope: FinLabRetryScope): string[] {
  const details: string[] = []
  if (scope.retryKeyCount) details.push(`retry_keys=${scope.retryKeyCount}`)
  if (scope.skippedReadyKeyCount) details.push(`skipped_ok_keys=${scope.skippedReadyKeyCount}`)
  if (scope.sentinelKeyCount) details.push(`sentinel_keys=${scope.sentinelKeyCount}`)
  if (scope.quotaBlockedKeyCount) details.push(`quota_blocked_keys=${scope.quotaBlockedKeyCount}`)
  if (scope.materializedDatasets.length) details.push(`materialized_datasets=${scope.materializedDatasets.join(',')}`)
  if (scope.blockedDatasets.length) details.push(`blocked_datasets=${scope.blockedDatasets.join(',')}`)
  return details
}

async function readFinLabRefreshLock(env: Bindings, runDate: string): Promise<string | null> {
  return await env.KV.get(`source-readiness:finlab-refresh:${runDate}`)
}

async function writeFinLabRefreshLock(env: Bindings, runDate: string, summary: string): Promise<void> {
  await env.KV.put(
    `source-readiness:finlab-refresh:${runDate}`,
    summary.slice(0, 500),
    { expirationTtl: SOURCE_READINESS_FINLAB_REFRESH_COOLDOWN_SECONDS },
  )
}

async function assertFinLabCanonicalReadinessReady(env: Bindings, targetDate: string): Promise<string> {
  const readiness = await checkEveningChainSourceReadiness(env, targetDate)
  const missing = readiness.checks.filter((check) =>
    !check.ok &&
    check.key !== 'official_supplemental_market_data' &&
    !isOfficialMarketSummaryMissingKey(check.key)
  )
  if (missing.length) {
    throw new Error(`FinLab canonical daily not ready: ${missing.map((check) => check.summary).join('; ')}`)
  }
  return `FinLab canonical ready for ${targetDate}: ${readiness.checks
    .filter((check) => check.key !== 'official_supplemental_market_data' && !isOfficialMarketSummaryMissingKey(check.key))
    .map((check) => check.summary)
    .join('; ')}`
}

async function refreshOfficialMarketSummaryIfMissing(
  env: Bindings,
  targetDate: string,
  started: number,
): Promise<string | null> {
  const readiness = await checkEveningChainSourceReadiness(env, targetDate)
  if (!hasOfficialMarketSummaryMissing(readiness)) return null

  try {
    const summary = await runOfficialMarketSummaryRefresh(env, targetDate)
    await logSchedulerResult(env.KV, 'official-market-summary-refresh', {
      status: 'success',
      summary,
      duration_ms: Date.now() - started,
      run_date: targetDate,
    })
    return summary
  } catch (e) {
    const message = e instanceof Error ? e.message : String(e)
    await logSchedulerResult(env.KV, 'official-market-summary-refresh', {
      status: 'running',
      summary: `official market summary waiting for ${targetDate}: ${message}`,
      duration_ms: Date.now() - started,
      error: message,
      run_date: targetDate,
    })
    return `official_market_summary_waiting=${message}`
  }
}

async function scheduleSourceReadinessRetry(
  env: Bindings,
  runDate: string,
  attempt: number,
  reason: string,
): Promise<void> {
  const safeAttempt = Math.max(1, Math.floor(attempt))
  const summary = [
    `source waiting for ${runDate}`,
    `attempt=${safeAttempt}/${SOURCE_READINESS_RETRY_MAX_ATTEMPTS}`,
    `retry_in=${SOURCE_READINESS_RETRY_DELAY_SECONDS}s`,
    reason,
  ].join('; ')

  await logSchedulerResult(env.KV, 'update', {
    status: 'running',
    summary,
    duration_ms: 0,
    run_date: runDate,
  })
  await logSchedulerResult(env.KV, 'evening-chain', {
    status: 'running',
    summary: `waiting for same-day TWSE/TPEX supplemental source before indicator queue; ${summary}`,
    duration_ms: 0,
    run_date: runDate,
  })

  if (safeAttempt >= SOURCE_READINESS_RETRY_MAX_ATTEMPTS) {
    await logSchedulerResult(env.KV, 'update', {
      status: 'error',
      summary: `source readiness timeout for ${runDate}; ${reason}`,
      duration_ms: 0,
      error: reason,
      run_date: runDate,
    })
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'error',
      summary: `source readiness timeout before indicator queue for ${runDate}`,
      duration_ms: 0,
      error: reason,
      run_date: runDate,
    })
    throw new Error(`source readiness timeout for ${runDate}: ${reason}`)
  }

  await env.UPDATE_QUEUE.send({
    type: 'source_readiness_retry',
    cursor: 0,
    triggerTime: runDate,
    attempt: safeAttempt + 1,
  }, { delaySeconds: SOURCE_READINESS_RETRY_DELAY_SECONDS } as any)
}

// #38 PR-A r4 N1: Explicit empty array for chip_diversity instructs FinLab remote backfill
// (`spec_keys_for_scope`) to refetch ALL chip_diversity fields (preserving margin/short/lending/
// buy/sell/broker columns in canonical_chip_daily instead of overwriting them with NULL), while
// preventing fallback to env FINLAB_DAILY_*_KEY_SCOPE_JSON and skipping all other lanes.
const CHIP_RECONCILE_FINLAB_KEY_SCOPE_JSON = JSON.stringify({
  chip_diversity: [],
})

/**
 * #38 PR-A F1 + r4 N1: Refetch the full `chip_diversity` lane via `runFinLabV4Backfill`
 * with `reuseSuccessfulArtifacts: false` and `continueEveningChain: false`.
 * Note (S-d): `dailySourceRefresh: true` with `continueEveningChain: false` runs Modal in non-daily
 * mode (does not touch composition or chip_pit). Never calls `runDailyUpdate`, never touches
 * `finlab_market` stage (`rearmFinLabMarketCompletion`), and never triggers `runQueueUpdate`.
 */
export async function dispatchChipReconcileFinLabRefetch(
  env: Bindings,
  twDate: string,
): Promise<string> {
  const runId = `chip-reconcile-${twDate}-${Date.now()}`
  return String(await runFinLabV4Backfill(env, twDate, true, {
    continueEveningChain: false,
    dailySourceRefresh: true,
    lanes: 'chip_diversity',
    canonicalDatasets: 'canonical_chip_daily',
    keyScopeJson: CHIP_RECONCILE_FINLAB_KEY_SCOPE_JSON,
    reuseSuccessfulArtifacts: false,
    canonicalKeepExistingWhenNull: 'canonical_chip_daily',
    postWritebacks: false,
    runId,
  }))
}

export interface ChipReconcileRetryHandlerDeps {
  refetchFinLab?: (env: Bindings, date: string) => Promise<string>
  syncCanonical?: (env: Bindings, date: string) => Promise<unknown>
  reconcile?: (
    env: Bindings,
    date: string,
    deps: { isBackgroundRetry: true; retryAttempt: number },
  ) => Promise<{ status: string; summary: string }>
}

/**
 * #38 Wei AQ Q1(b) + CR r2 F1/S3 + r3 N2: Background 10/20/40m institutional chip reconcile retry.
 * Because Modal FinLab backfill is asynchronous, each retry first syncs canonical -> reconciles
 * (verifying any refetch dispatched on the previous retry), and ONLY dispatches a new chip-lane
 * FinLab refetch when the outcome is still `retrying` (a subsequent retry will verify it; final
 * attempt never dispatches an unverified refetch). Never throws into Queue redelivery.
 */
export async function handleChipReconcileRetryMessage(
  env: Bindings,
  msg: Pick<UpdateQueueMsg, 'triggerTime' | 'attempt' | 'reconcileReason'>,
  deps: ChipReconcileRetryHandlerDeps = {},
): Promise<{ status: string; summary: string; refetched: boolean }> {
  const triggerTime = String(msg.triggerTime ?? '').trim()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
    console.warn(`[Queue] Invalid chip_reconcile_retry date ${triggerTime}, skipping.`)
    return { status: 'skipped_invalid_date', summary: `invalid_date:${triggerTime}`, refetched: false }
  }
  const attempt = Math.max(1, Math.floor(Number(msg.attempt) || 1))
  const reason = msg.reconcileReason === 'official_unavailable' ? 'official_unavailable' : 'canonical_mismatch'
  const refetchFinLab = deps.refetchFinLab ?? dispatchChipReconcileFinLabRefetch
  const syncCanonical = deps.syncCanonical ?? ((e, d) => syncLegacyMarketDataFromFinLabCanonical(e, d))
  let refetched = false

  if (reason === 'canonical_mismatch') {
    try {
      await syncCanonical(env, triggerTime)
    } catch (err) {
      const errMsg = err instanceof Error ? err.message : String(err)
      console.warn(`[Queue] chip_reconcile_retry canonical mirror sync skipped for ${triggerTime} (attempt=${attempt}): ${errMsg}`)
    }
  }

  const runReconcile = deps.reconcile ?? (async (e, d, opts) => {
    const { reconcileDailyInstitutionalChips } = await import('./chipInstitutionalReconcile')
    return reconcileDailyInstitutionalChips(e, d, opts)
  })
  try {
    const outcome = await runReconcile(env, triggerTime, { isBackgroundRetry: true, retryAttempt: attempt })
    // N2: dispatch async chip-lane FinLab refetch ONLY when still `retrying` (next retry verifies it;
    // final attempt transitions to `ok` or `partial_excluded` and must NOT dispatch an unverified refetch).
    if (reason === 'canonical_mismatch' && outcome.status === 'retrying') {
      try {
        const refetchSummary = await refetchFinLab(env, triggerTime)
        refetched = String(refetchSummary ?? '').startsWith('triggered')
      } catch (err) {
        const errMsg = err instanceof Error ? err.message : String(err)
        console.warn(`[Queue] chip_reconcile_retry chip-lane FinLab refetch failed for ${triggerTime} (attempt=${attempt}; next retry will verify): ${errMsg}`)
      }
    }
    return { status: outcome.status, summary: outcome.summary, refetched }
  } catch (err) {
    const errMsg = err instanceof Error ? err.message : String(err)
    console.warn(`[Queue] chip_reconcile_retry reconcile failed for ${triggerTime} (attempt=${attempt}); acknowledged without redelivery:`, errMsg)
    try {
      const { recordChipReconcileUnhandledFailure } = await import('./chipInstitutionalReconcile')
      await recordChipReconcileUnhandledFailure(env, triggerTime, `bg_retry_attempt_${attempt}:${errMsg}`, {
        isBackgroundRetry: true,
        retryAttempt: attempt,
      })
    } catch (recErr) {
      console.warn(`[Queue] chip_reconcile_retry failed to record unhandled failure:`, recErr)
    }
    return { status: 'unreconciled', summary: `chip_reconcile=bg_retry_error err=${errMsg}`, refetched }
  }
}

export async function runChipReconcileIsolatedForBulkFetch(
  env: Bindings,
  twDate: string,
  deps: {
    reconcile?: (env: Bindings, date: string) => Promise<{ proceed: boolean; summary: string }>
    recordFailure?: (env: Bindings, date: string, message: string) => Promise<void>
  } = {},
): Promise<{ proceed: boolean; summary: string }> {
  try {
    const reconcileFn = deps.reconcile ?? (async (e, d) => {
      const { reconcileDailyInstitutionalChips } = await import('./chipInstitutionalReconcile')
      return reconcileDailyInstitutionalChips(e, d)
    })
    const reconcile = await reconcileFn(env, twDate)
    return { proceed: reconcile.proceed, summary: reconcile.summary }
  } catch (reconcileErr) {
    const reconcileMessage = reconcileErr instanceof Error ? reconcileErr.message : String(reconcileErr)
    console.warn(`[Cron] chip reconcile failed for ${twDate}; marking unreconciled and proceeding:`, reconcileMessage)
    try {
      const recordFailure = deps.recordFailure ?? (async (e, d, msg) => {
        const { recordChipReconcileUnhandledFailure } = await import('./chipInstitutionalReconcile')
        await recordChipReconcileUnhandledFailure(e, d, msg)
      })
      await recordFailure(env, twDate, reconcileMessage)
    } catch (recordErr) {
      console.warn(`[Cron] failed to persist chip reconcile error for ${twDate}:`, recordErr)
    }
    return { proceed: true, summary: `chip_reconcile=unreconciled_error err=${reconcileMessage}` }
  }
}

type ProcessUpdateBatchDeps = {
  runMarketScreener: (env: Bindings, runDate?: string) => Promise<any>
  runMarketScreenerAsync?: (
    env: Bindings,
    runDate?: string,
    options?: { chainRunId?: string },
  ) => Promise<any>
  runMLAndRiskV2: (
    env: Bindings,
    runDate?: string,
    options?: { prevalidatedEventChain?: boolean },
  ) => Promise<string>
}

type UpdateStockRow = {
  id: number
  symbol: string
  market?: string | null
  name?: string | null
  in_current_watchlist?: number | null
}

type OfficialSupplementalFetchMode = 'fallback' | 'always' | 'disabled'

export type FinLabLegacyMarketDataSyncSummary = {
  priceRows: number
  chipRows: number
  marginRows: number
  sourceRole: 'finlab_primary_canonical_mirror'
  summary: string
}

export type FinLabLegacyWave2SyncSummary = {
  breadthRows: number
  breadthSampleSize: number
  revenueRows: number
  financialRows: number
  valuationRows: number
  sourceRole: 'finlab_primary_canonical_wave2_mirror'
}

function officialSupplementalFetchMode(env: Bindings): OfficialSupplementalFetchMode {
  const raw = String(env.OFFICIAL_SUPPLEMENTAL_FETCH_MODE ?? 'fallback').trim().toLowerCase()
  if (raw === 'always' || raw === 'disabled') return raw
  return 'fallback'
}

function d1ChangeCount(result: unknown): number {
  const meta = (result as { meta?: { changes?: unknown; rows_written?: unknown } } | null)?.meta
  const value = meta?.changes ?? meta?.rows_written ?? 0
  const n = Number(value)
  return Number.isFinite(n) ? n : 0
}

// Bounded tx chunking for market.financials writes (Card #1010 + PR #985):
// max 50 statements (~25-50 stocks) per PG transaction, <= 5s lock_timeout.
// Acquires advisory locks `market:financials:<stock_id>` for EVERY distinct stock_id
// in the chunk in strict ascending order at tx start (preventing 40P01 cross-connection deadlocks).
export const UPDATE_ORCHESTRATOR_FINANCIALS_TX_MAX_STATEMENTS = 50
export const UPDATE_ORCHESTRATOR_FINANCIALS_TX_MAX_DURATION_MS = 5_000

export async function runLockedFinancialsBatches(
  marketDb: D1Database,
  entries: ReadonlyArray<{ stockId: number; statements: readonly D1PreparedStatement[] }>,
): Promise<number> {
  let changes = 0
  const chunkStatements: D1PreparedStatement[] = []
  const chunkStockIds = new Set<number>()

  const flushChunk = async () => {
    if (!chunkStatements.length) return
    const batch = chunkStatements.splice(0, chunkStatements.length)
    const sortedStockIds = [...chunkStockIds].sort((a, b) => a - b)
    chunkStockIds.clear()
    const locks = sortedStockIds.map((stockId) =>
      advisoryLock('market', `market:financials:${stockId}`),
    )
    const results = await withDomainTransaction(marketDb, 'market', locks, () =>
      marketDb.batch(batch),
    )
    changes += results.reduce((sum, result) => sum + d1ChangeCount(result), 0)
  }

  for (const entry of entries) {
    if (!entry.statements.length) continue
    if (
      chunkStatements.length > 0 &&
      chunkStatements.length + entry.statements.length > UPDATE_ORCHESTRATOR_FINANCIALS_TX_MAX_STATEMENTS
    ) {
      await flushChunk()
    }
    chunkStockIds.add(entry.stockId)
    chunkStatements.push(...entry.statements)
    if (chunkStatements.length >= UPDATE_ORCHESTRATOR_FINANCIALS_TX_MAX_STATEMENTS) {
      await flushChunk()
    }
  }
  await flushChunk()
  return changes
}

async function runMarketStatements(db: D1Database, statements: D1PreparedStatement[]): Promise<number> {
  let changes = 0
  for (let offset = 0; offset < statements.length; offset += 50) {
    const results = await db.batch(statements.slice(offset, offset + 50))
    changes += results.reduce((sum, result) => sum + d1ChangeCount(result), 0)
  }
  return changes
}

// D1 enforces a hard 100 bound-parameter limit per statement: 90 symbols + 2 date binds = 92 <= 100.
export const LEGACY_MIRROR_SYMBOLS_PER_STATEMENT = 90

function activeIdentityChunks(
  identities: Map<string, { id: number; market: string | null }>,
  size = LEGACY_MIRROR_SYMBOLS_PER_STATEMENT,
): Array<Array<[string, { id: number; market: string | null }]>> {
  const rows = [...identities.entries()]
  const chunks: Array<Array<[string, { id: number; market: string | null }]>> = []
  for (let offset = 0; offset < rows.length; offset += size) chunks.push(rows.slice(offset, offset + size))
  return chunks
}

export async function syncLegacyMarketDataFromFinLabCanonical(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  targetDate: string,
): Promise<FinLabLegacyMarketDataSyncSummary> {
  const marketDb = databaseForDataDomain(env, 'market')
  const identities = await loadActiveCoreStockIdentities(env)
  const [{ results: priceRows }, { results: chipRows }] = await Promise.all([
    marketDb.prepare(`
      SELECT stock_id, date, open, high, low, close, adj_close, volume, avg_price
        FROM canonical_market_daily
       WHERE date = ?
         AND source IN ('finlab.price', 'finlab.rotc_price')
         AND close IS NOT NULL
    `).bind(targetDate).all<any>(),
    marketDb.prepare(`
      SELECT stock_id, date,
             MAX(foreign_buy) AS foreign_buy, MAX(foreign_sell) AS foreign_sell,
             MAX(foreign_net) AS foreign_net, MAX(trust_buy) AS trust_buy,
             MAX(trust_sell) AS trust_sell, MAX(trust_net) AS trust_net,
             MAX(dealer_buy) AS dealer_buy, MAX(dealer_sell) AS dealer_sell,
             MAX(dealer_net) AS dealer_net, MAX(margin_balance) AS margin_balance,
             MAX(short_balance) AS short_balance
        FROM canonical_chip_daily
       WHERE date = ? AND source LIKE 'finlab.%'
       GROUP BY stock_id, date
    `).bind(targetDate).all<any>(),
  ])

  const priceStatements = (priceRows ?? []).flatMap((row: any) => {
    const identity = identities.get(String(row.stock_id))
    if (!identity) return []
    return [marketDb.prepare(`
      INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(stock_id, date) DO UPDATE SET
        open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close,
        adj_close=COALESCE(excluded.adj_close, stock_prices.adj_close), volume=excluded.volume,
        avg_price=COALESCE(stock_prices.avg_price, excluded.avg_price)
    `).bind(
      identity.id, row.date, row.open, row.high, row.low, row.close,
      row.adj_close ?? null, Math.round(Number(row.volume ?? 0)), row.avg_price,
    )]
  })
  const chipStatements: D1PreparedStatement[] = []
  const marginStatements: D1PreparedStatement[] = []
  for (const row of chipRows ?? []) {
    const symbol = String(row.stock_id)
    const identity = identities.get(symbol)
    if (!identity) continue
    chipStatements.push(marketDb.prepare(`
      INSERT INTO chip_data (
        symbol, date, foreign_buy, foreign_sell, foreign_net, trust_buy, trust_sell,
        trust_net, dealer_buy, dealer_sell, dealer_net, margin_balance, short_balance
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(symbol, date) DO UPDATE SET
        foreign_buy=COALESCE(excluded.foreign_buy, chip_data.foreign_buy),
        foreign_sell=COALESCE(excluded.foreign_sell, chip_data.foreign_sell),
        foreign_net=COALESCE(excluded.foreign_net, chip_data.foreign_net),
        trust_buy=COALESCE(excluded.trust_buy, chip_data.trust_buy),
        trust_sell=COALESCE(excluded.trust_sell, chip_data.trust_sell),
        trust_net=COALESCE(excluded.trust_net, chip_data.trust_net),
        dealer_buy=COALESCE(excluded.dealer_buy, chip_data.dealer_buy),
        dealer_sell=COALESCE(excluded.dealer_sell, chip_data.dealer_sell),
        dealer_net=COALESCE(excluded.dealer_net, chip_data.dealer_net),
        margin_balance=COALESCE(excluded.margin_balance, chip_data.margin_balance),
        short_balance=COALESCE(excluded.short_balance, chip_data.short_balance)
    `).bind(
      symbol, row.date,
      row.foreign_buy == null ? null : Math.round(Number(row.foreign_buy)),
      row.foreign_sell == null ? null : Math.round(Number(row.foreign_sell)),
      row.foreign_net == null ? null : Math.round(Number(row.foreign_net)),
      row.trust_buy == null ? null : Math.round(Number(row.trust_buy)),
      row.trust_sell == null ? null : Math.round(Number(row.trust_sell)),
      row.trust_net == null ? null : Math.round(Number(row.trust_net)),
      row.dealer_buy == null ? null : Math.round(Number(row.dealer_buy)),
      row.dealer_sell == null ? null : Math.round(Number(row.dealer_sell)),
      row.dealer_net == null ? null : Math.round(Number(row.dealer_net)),
      row.margin_balance == null ? null : Math.round(Number(row.margin_balance)),
      row.short_balance == null ? null : Math.round(Number(row.short_balance)),
    ))
    if (row.margin_balance != null || row.short_balance != null) {
      const margin = row.margin_balance == null ? null : Math.round(Number(row.margin_balance))
      const short = row.short_balance == null ? null : Math.round(Number(row.short_balance))
      const shortRatio = margin == null || Math.abs(margin) < 1 || short == null ? null : short / margin
      marginStatements.push(marketDb.prepare(`
        INSERT INTO margin_data (
          stock_id, date, margin_buy, margin_sell, margin_balance,
          short_buy, short_sell, short_balance, margin_usage_pct, short_ratio
        ) VALUES (?, ?, NULL, NULL, ?, NULL, NULL, ?, NULL, ?)
        ON CONFLICT(stock_id, date) DO UPDATE SET
          margin_balance=COALESCE(excluded.margin_balance, margin_data.margin_balance),
          short_balance=COALESCE(excluded.short_balance, margin_data.short_balance),
          short_ratio=COALESCE(excluded.short_ratio, margin_data.short_ratio)
      `).bind(identity.id, row.date, margin, short, shortRatio))
    }
  }

  const priceCount = await runMarketStatements(marketDb, priceStatements)
  const chipCount = await runMarketStatements(marketDb, chipStatements)
  const marginCount = await runMarketStatements(marketDb, marginStatements)
  return {
    priceRows: priceCount,
    chipRows: chipCount,
    marginRows: marginCount,
    sourceRole: 'finlab_primary_canonical_mirror',
    summary: `FinLab canonical projected to Market owner serving tables for ${targetDate}: stock_prices=${priceCount} chip_data=${chipCount} margin_data=${marginCount}`,
  }
}

// Each stock's previous priced session is one PK seek (stock_id, date DESC LIMIT 1); the former
// MAX(prev.date) GROUP BY plus a stock_id-only rejoin read every stock's full history
// (prod 2026-11-27: 1,387,137 rows -> 11,916, identical pairs).
export const MARKET_BREADTH_PAIRS_SQL = `
    WITH current_prices AS (
      SELECT stock_id, date, close, source
        FROM canonical_market_daily
       WHERE date = ? AND source IN ('finlab.price', 'finlab.rotc_price')
         AND close IS NOT NULL AND close > 0
    ), prev_dates AS (
      SELECT cur.stock_id, cur.close, cur.source, (
        SELECT prev.date FROM canonical_market_daily prev
         WHERE prev.stock_id = cur.stock_id AND prev.date < cur.date
           AND prev.source IN ('finlab.price', 'finlab.rotc_price')
           AND prev.close IS NOT NULL AND prev.close > 0
         ORDER BY prev.date DESC LIMIT 1
      ) AS prev_date
        FROM current_prices cur
    )
    SELECT pd.stock_id, pd.close, pd.source, prev.close AS prev_close
      FROM prev_dates pd
      JOIN canonical_market_daily prev
        ON prev.stock_id = pd.stock_id AND prev.date = pd.prev_date
       AND prev.source IN ('finlab.price', 'finlab.rotc_price')
  `

export async function syncMarketBreadthFromFinLabCanonical(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  targetDate: string,
): Promise<{ rows: number; sampleSize: number; advanceCount: number; declineCount: number; unchangedCount: number; limitDownCount: number }> {
  const marketDb = databaseForDataDomain(env, 'market')
  const identities = await loadActiveCoreStockIdentities(env)
  const { results } = await marketDb.prepare(MARKET_BREADTH_PAIRS_SQL).bind(targetDate).all<any>()
  const paired = (results ?? []).filter((row: any) => identities.has(String(row.stock_id)))
  const sampleSize = paired.length
  let advanceCount = 0
  let declineCount = 0
  let unchangedCount = 0
  let limitDownCount = 0
  for (const row of paired) {
    const close = Number(row.close)
    const previous = Number(row.prev_close)
    if (close > previous) advanceCount++
    else if (close < previous) declineCount++
    else unchangedCount++
    // Limit-down = close at the previous-close band's down limit; emerging (ROTC) rows have no band.
    if (isTwEquityLimitDownClose(close, previous, { unrestricted: row.source === 'finlab.rotc_price' })) limitDownCount++
  }
  if (sampleSize < 1000) return { rows: 0, sampleSize, advanceCount, declineCount, unchangedCount, limitDownCount }
  const result = await marketDb.prepare(`
    INSERT INTO market_breadth (
      date, advance_count, decline_count, unchanged_count, advance_ratio, sample_size, limit_down_count
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(date) DO UPDATE SET
      advance_count=excluded.advance_count, decline_count=excluded.decline_count,
      unchanged_count=excluded.unchanged_count, advance_ratio=excluded.advance_ratio,
      sample_size=excluded.sample_size, limit_down_count=excluded.limit_down_count
  `).bind(
    targetDate, advanceCount, declineCount, unchangedCount,
    advanceCount / sampleSize, sampleSize, limitDownCount,
  ).run()
  return { rows: d1ChangeCount(result), sampleSize, advanceCount, declineCount, unchangedCount, limitDownCount }
}

export async function ensureDailyMarketBreadth(env: Bindings, targetDate: string): Promise<void> {
  const row = await databaseForDataDomain(env, 'market').prepare(
    'SELECT advance_count,decline_count,unchanged_count,sample_size FROM market_breadth WHERE date=?',
  ).bind(targetDate).first<{ advance_count: number | null; decline_count: number | null; unchanged_count: number | null; sample_size: number | null }>()
  if (row && Number(row.sample_size) >= 1000
      && [row.advance_count, row.decline_count, row.unchanged_count].every(n => n != null && Number.isFinite(n) && n >= 0)
      && Number(row.advance_count) + Number(row.decline_count) + Number(row.unchanged_count) === row.sample_size) return
  const result = await syncMarketBreadthFromFinLabCanonical(env, targetDate)
  if (result.sampleSize < 1000 || result.rows < 1) throw new Error(`daily_market_breadth_incomplete:${targetDate}:${result.sampleSize}`)
}

export async function syncLegacyRevenueFromFinLabCanonical(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  targetDate: string,
): Promise<number> {
  const marketDb = databaseForDataDomain(env, 'market')
  const identities = await loadActiveCoreStockIdentities(env)
  const statements: D1PreparedStatement[] = []
  for (const chunk of activeIdentityChunks(identities)) {
    const symbols = chunk.map(([symbol]) => symbol)
    const marks = symbols.map(() => '?').join(',')
    const { results } = await marketDb.prepare(`
      SELECT stock_id, revenue_month, revenue, yoy, mom
        FROM canonical_revenue_monthly
       WHERE stock_id IN (${marks}) AND source LIKE 'finlab.%'
         AND revenue_month >= date(?, 'start of month', '-18 months')
         AND revenue_month <= date(?) AND revenue IS NOT NULL
    `).bind(...symbols, targetDate, targetDate).all<any>()
    for (const row of results ?? []) {
      const identity = identities.get(String(row.stock_id))
      if (!identity) continue
      statements.push(marketDb.prepare(`
        INSERT INTO monthly_revenue (stock_id, date, revenue, revenue_yoy, revenue_mom)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(stock_id, date) DO UPDATE SET
          revenue=excluded.revenue, revenue_yoy=excluded.revenue_yoy, revenue_mom=excluded.revenue_mom
      `).bind(identity.id, row.revenue_month, row.revenue, row.yoy, row.mom))
    }
  }
  return runMarketStatements(marketDb, statements)
}

function quarterFromIsoDate(date: string): string {
  const year = Number(date.slice(0, 4))
  const month = Number(date.slice(5, 7))
  const quarter = Math.max(1, Math.min(4, Math.ceil(month / 3)))
  return `${year}Q${quarter}`
}

export function FINLAB_LEGACY_VALUATION_MIRROR_SQL(placeholders: string): string {
  return `
    SELECT stock_id, pe, pb, dividend_yield
      FROM canonical_fundamental_features
     WHERE stock_id IN (${placeholders}) AND source = 'finlab.daily_valuation'
       AND available_date = ? AND as_of_date <= ?
       AND (pe IS NOT NULL OR pb IS NOT NULL OR dividend_yield IS NOT NULL)
  `
}

// Plan B2 (design D2): canonical period is availability date, not fiscal quarter, so fact
// mirroring is stopped (financialRows=0); official supplemental fetch owns quarterly financials.
export async function syncLegacyFinancialsFromFinLabCanonical(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  targetDate: string,
): Promise<{ financialRows: number; valuationRows: number }> {
  const marketDb = databaseForDataDomain(env, 'market')
  const identities = await loadActiveCoreStockIdentities(env)
  const valuationEntries: Array<{ stockId: number; statements: D1PreparedStatement[] }> = []
  const currentQuarter = quarterFromIsoDate(targetDate)
  // D1 enforces a hard 100 bound-parameter limit per statement: 90 symbols + 2 targetDate binds = 92 <= 100.
  for (const chunk of activeIdentityChunks(identities, LEGACY_MIRROR_SYMBOLS_PER_STATEMENT)) {
    const symbols = chunk.map(([symbol]) => symbol)
    const marks = symbols.map(() => '?').join(',')
    const { results: valuations } = await marketDb
      .prepare(FINLAB_LEGACY_VALUATION_MIRROR_SQL(marks))
      .bind(...symbols, targetDate, targetDate)
      .all<any>()
    for (const row of valuations ?? []) {
      const identity = identities.get(String(row.stock_id))
      if (!identity) continue
      valuationEntries.push({
        stockId: identity.id,
        statements: [marketDb.prepare(`
        INSERT INTO financials (stock_id, period, period_type, pe, pb, dividend_yield)
        VALUES (
          ?, COALESCE((SELECT MAX(period) FROM financials WHERE stock_id=? AND period LIKE '%Q%'), ?),
          'quarterly', ?, ?, ?
        )
        ON CONFLICT(stock_id, period) DO UPDATE SET
          pe=COALESCE(excluded.pe, financials.pe), pb=COALESCE(excluded.pb, financials.pb),
          dividend_yield=COALESCE(excluded.dividend_yield, financials.dividend_yield)
      `).bind(identity.id, identity.id, currentQuarter, row.pe, row.pb, row.dividend_yield)],
      })
    }
  }
  return {
    financialRows: 0,
    valuationRows: await runLockedFinancialsBatches(marketDb, valuationEntries),
  }
}

export async function runFinLabFinancialsMirror(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  today: string,
): Promise<{ financialRows: number; valuationRows: number; error: string | null }> {
  try {
    const { financialRows, valuationRows } = await syncLegacyFinancialsFromFinLabCanonical(env, today)
    return { financialRows, valuationRows, error: null }
  } catch (e) {
    const message = (e instanceof Error ? e.message : String(e)).slice(0, 500)
    console.warn('[Wave2] FinLab financials mirror failed:', e)
    try {
      await writeSystemLog(
        databaseForDataDomain(env, 'ops'),
        'warn',
        'wave2-finlab-financials-mirror',
        message,
        { run_date: today },
      ).catch(() => undefined)
    } catch {
      // Never block official fallback when ops logging fails.
    }
    return { financialRows: 0, valuationRows: 0, error: message }
  }
}

async function runBounded<T>(
  items: T[],
  concurrency: number,
  fn: (item: T, index: number) => Promise<void>,
): Promise<void> {
  const limit = Math.max(1, Math.floor(concurrency))
  let next = 0
  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (next < items.length) {
      const index = next++
      await fn(items[index], index)
    }
  })
  await Promise.all(workers)
}

// Only watchlist stocks call fetchAndStoreStockData; existence of the 20th row is equivalent to count >= 20.
export const WATCHLIST_PRICE_DEPTH_PROBE_SQL =
  'SELECT stock_id FROM stock_prices WHERE stock_id=? ORDER BY date LIMIT 1 OFFSET 19'

export async function loadThinWatchlistStockIds(
  db: D1Database,
  stocks: Array<{ id: number; in_current_watchlist?: number | null }>,
): Promise<Set<number>> {
  const thin = new Set<number>()
  const watchlistIds = [...new Set(
    stocks
      .filter((stock) => Number(stock.in_current_watchlist ?? 0) === 1)
      .map((stock) => Number(stock.id))
      .filter((id) => Number.isFinite(id)),
  )]
  if (!watchlistIds.length) return thin

  const results = await db.batch(
    watchlistIds.map((id) => db.prepare(WATCHLIST_PRICE_DEPTH_PROBE_SQL).bind(id)),
  )
  if (!Array.isArray(results) || results.length !== watchlistIds.length) {
    throw new Error(`indicator_price_probe_incomplete:${Array.isArray(results) ? results.length : 0}/${watchlistIds.length}`)
  }
  for (let i = 0; i < watchlistIds.length; i++) {
    if (results[i]?.success === false) {
      throw new Error(`indicator_price_probe_failed:stock_id=${watchlistIds[i]}`)
    }
    const rows = results[i]?.results
    if (!Array.isArray(rows) || rows.length === 0) {
      thin.add(watchlistIds[i])
    }
  }
  return thin
}

export async function runBulkFetch(env: Bindings, force = false, runDate?: string): Promise<string> {
  const twDate = resolveUpdateDate(runDate)
  const lockKey = `cron:bulk-fetch:${twDate}`
  const supplementalMode = officialSupplementalFetchMode(env)
  let finlabMirrorSummary: string | null = null

  try {
    const mirror = await syncLegacyMarketDataFromFinLabCanonical(env, twDate)
    await ensureDailyMarketBreadth(env, twDate)
    finlabMirrorSummary = mirror.summary
    if (supplementalMode !== 'always') {
      const ready = await assertMarketDataReady(env, twDate, { requireIndicators: false, requireMargin: true })
      // N3: isolate institutional chip reconcile in its own try/catch so a reconcile error NEVER falls
      // into the TWSE/TPEX supplemental fetch fallback below.
      const reconcile = await runChipReconcileIsolatedForBulkFetch(env, twDate)
      if (!reconcile.proceed) {
        return `source waiting; ${reconcile.summary}; ${ready.summary}; ${mirror.summary}`
      }
      await env.KV.put(lockKey, '1', { expirationTtl: 86400 })
      return `${ready.summary}; ${mirror.summary}; ${reconcile.summary}; TWSE/TPEX supplemental bulk fetch skipped; source_role=${mirror.sourceRole}; supplemental_mode=${supplementalMode}`
    }
  } catch (e) {
    const message = e instanceof Error ? e.message : String(e)
    if (supplementalMode === 'disabled') throw e
    console.warn('[Cron] FinLab canonical mirror not ready; falling back to TWSE/TPEX supplemental fetch:', message)
    finlabMirrorSummary = finlabMirrorSummary ?? `FinLab canonical mirror not ready: ${message}`
  }

  if (isHistoricalReplayDate(twDate)) {
    try {
      const ready = await assertMarketDataReady(env, twDate, { requireIndicators: false, requireMargin: true })
      await env.KV.put(lockKey, '1', { expirationTtl: 86400 })
      return `TWSE/TPEX supplemental fetch skipped for historical replay; ${ready.summary}; ${finlabMirrorSummary ?? 'FinLab canonical mirror not applied'}; source_role=legacy_ready_after_finlab_primary_attempt`
    } catch {
      // Historical replay only falls through to source fetch when target-date
      // supplemental rows are genuinely missing or below the production floor.
    }
  }
  if (!force && await env.KV.get(lockKey)) {
    console.log(`[Cron] TWSE/TPEX supplemental fetch already done today (${twDate}), skipping.`)
    const ready = await assertMarketDataReady(env, twDate, { requireIndicators: false, requireMargin: true })
    return `TWSE/TPEX supplemental fetch skipped; ${ready.summary}; ${finlabMirrorSummary ?? 'FinLab canonical mirror not applied'}; source_role=legacy_ready_after_finlab_primary_attempt`
  }

  try {
    const { bulkFetchAndStoreChipData, bulkFetchAndStorePrices } = await import('./twseApi')
    const controllerUrl = env.ML_CONTROLLER_URL ?? env.SHIOAJI_PROXY_URL
    const [{ chipCount, marginCount, canonicalMarginCount }, priceCount] = await Promise.all([
      bulkFetchAndStoreChipData(
        databaseForDataDomain(env, 'market'),
        databaseForDataDomain(env, 'core'),
        twDate,
        controllerUrl,
        env.ML_CONTROLLER_SECRET,
      ),
      bulkFetchAndStorePrices(
        databaseForDataDomain(env, 'market'),
        databaseForDataDomain(env, 'core'),
        twDate,
        controllerUrl,
        env.ML_CONTROLLER_SECRET,
      ),
    ])
    console.log(`[Cron] TWSE/TPEX supplemental: ${priceCount} prices + ${chipCount} chips + ${marginCount} margins + ${canonicalMarginCount} canonical margins`)
    const ready = await assertMarketDataReady(env, twDate, { requireIndicators: false, requireMargin: true })
    await env.KV.put(lockKey, '1', { expirationTtl: 86400 })
    await fetchWave2Data(env, twDate).catch((e) => console.warn('[Wave2] failed:', e))
    return `${ready.summary}; ${finlabMirrorSummary ?? 'FinLab canonical mirror not applied'}; TWSE/TPEX supplemental fetched price=${priceCount} chip=${chipCount} margin=${marginCount} canonical_margin=${canonicalMarginCount}; source_role=official_fallback_after_finlab_primary_attempt`
  } catch (e) {
    console.warn('[Cron] TWSE/TPEX supplemental fetch failed:', e)
    const message = e instanceof Error ? e.message : String(e)
    const sourceWaiting = isBulkPriceSourceNotReady(e)
    const status = sourceWaiting ? 'running' : 'error'
    const summary = sourceWaiting
      ? `source waiting before TWSE/TPEX supplemental fetch can write same-day rows: ${message}`
      : message
    await logSchedulerResult(env.KV, 'update', {
      status,
      summary,
      duration_ms: 0,
      error: sourceWaiting ? undefined : String(e),
      run_date: twDate,
    }).catch((logError) => console.warn('[Cron] Bulk fetch update log failed:', logError))
    await logSchedulerResult(env.KV, 'evening-chain', {
      status,
      summary: sourceWaiting
        ? `waiting for same-day TWSE/TPEX supplemental source before indicator queue: ${message}`
        : `TWSE/TPEX supplemental fetch failed before indicator queue: ${message}`,
      duration_ms: 0,
      error: sourceWaiting ? undefined : String(e),
      run_date: twDate,
    }).catch((logError) => console.warn('[Cron] Bulk fetch evening-chain log failed:', logError))
    throw e
  }
}

export async function runQueueUpdate(env: Bindings, runDate?: string, force = false) {
  const triggerTime = resolveUpdateDate(runDate)
  const lockKey = `cron:queue-update:${triggerTime}`
  if (!force && await env.KV.get(lockKey)) {
    console.log('[Cron] Queue update already triggered today, skipping.')
    return
  }

  console.log('[Cron] Kicking off queue update for full TW market indicator universe...')
  try {
    const { claimIndicatorQueueDispatch } = await import('./indicatorQueueDispatch')
    const runId = await claimIndicatorQueueDispatch(env, triggerTime, force)
    if (!runId) return
    await env.KV.put(
      `cron:indicator-queue:${triggerTime}:${runId}:meta`,
      JSON.stringify({ trigger_time: triggerTime, run_id: runId, shard_count: UPDATE_SHARD_COUNT, started_at: new Date().toISOString() }),
      { expirationTtl: 7 * 86400 },
    )
    await logSchedulerResult(env.KV, 'indicator-queue', {
      status: 'running',
      summary: `indicator queue started for ${triggerTime}; run_id=${runId}; shards=${UPDATE_SHARD_COUNT}`,
      duration_ms: 0,
      run_id: runId,
      run_date: triggerTime,
    })
    await env.UPDATE_QUEUE.sendBatch(
      Array.from({ length: UPDATE_SHARD_COUNT }, (_, shardIndex) => ({
        body: {
          type: 'update_batch' as const,
          cursor: 0,
          triggerTime,
          runId,
          shardIndex,
          shardCount: UPDATE_SHARD_COUNT,
        },
      })),
    )
    await env.KV.put(lockKey, '1', { expirationTtl: 86400 })
  } catch (e) {
    console.warn('[Cron] Queue dispatch failed; preserve its receipt for same-run watchdog recovery:', e)
    throw e
  }
}

async function ensureSameDateRegimeReady(
  env: Bindings,
  triggerTime: string,
  runId: string | undefined,
  source: string,
): Promise<string> {
  const attemptId = `${source}:${Date.now().toString(36)}:${crypto.randomUUID()}`
  await logSchedulerResult(env.KV, 'regime-compute', {
    status: 'running',
    summary: `pre-screener regime-compute started for ${triggerTime}; run_id=${runId ?? 'n/a'}; source=${source}`,
    duration_ms: 0,
    run_id: runId,
    attempt_id: attemptId,
    run_date: triggerTime,
  })
  const startedAt = Date.now()
  try {
    await materializeIndicatorSessions(databaseForDataDomain(env, 'market'), triggerTime)
    await ensureDailyMarketBreadth(env, triggerTime)
    const summary = await prepareIndicatorRegime(env, triggerTime, () => runRegimeCompute(env, triggerTime))
    await logSchedulerResult(env.KV, 'regime-compute', {
      status: 'success',
      summary: `pre-screener ${summary}; source=${source}`,
      duration_ms: Date.now() - startedAt,
      run_id: runId,
      attempt_id: attemptId,
      run_date: triggerTime,
    })
    return summary
  } catch (error) {
    await logSchedulerResult(env.KV, 'regime-compute', {
      status: 'error',
      summary: `pre-screener regime-compute failed for ${triggerTime}; source=${source}`,
      duration_ms: Date.now() - startedAt,
      error: error instanceof Error ? error.message : String(error),
      run_id: runId,
      attempt_id: attemptId,
      run_date: triggerTime,
    })
    throw error
  }
}
async function finalizeUpdateChain(
  env: Bindings,
  deps: ProcessUpdateBatchDeps,
  triggerTime: string,
  runId: string,
  shardCount: number,
  continuationAttempt = 1,
  hop: FinalizeHop | null = null,
  /** Finished-stage record a retry carries, in case the KV checkpoint write failed. */
  carriedProgress: IndicatorFinalizeProgress | null = hop?.progress ?? null,
): Promise<void> {
  const finalKey = `cron:indicator-queue:${triggerTime}:${runId}:finalized`
  if (await env.KV.get(finalKey)) {
    console.log(`[Queue] Finalize continuation already closed for ${triggerTime} ${runId}`)
    return
  }
  if (await closeHandedOffIndicatorRun(env, triggerTime, runId)) return
  if (hop) {
    // The stage before this one passed the source gate and handed over its lease.
    let takeover: Awaited<ReturnType<typeof takeOverFinalizeLock>>
    try {
      takeover = await takeOverFinalizeLock(env, triggerTime, runId, hop.leaseOwner)
    } catch (error) {
      // The handing owner kept its lease for this hop; a plain retry would wait that lease out, so retry the hop.
      await deferFinalizeContinuation(env, triggerTime, runId, shardCount, continuationAttempt,
        error instanceof Error ? error.message : String(error), FINALIZE_CONTINUATION_RETRY_DELAY_SECONDS, { hop })
      return
    }
    if (takeover.status === 'held') {
      // A duplicate delivery, or the platform redelivering a hop that was cut off. In the second case the live
      // owner never acts again, so wait as a lease waiter that resumes the recorded stages once the lease lapses.
      console.log(`[Queue] Finalizer stage ${hop.stage} lease held by another delivery; waiting for ${triggerTime} ${runId}`)
      await deferFinalizeContinuation(env, triggerTime, runId, shardCount, continuationAttempt,
        'finalizer stage lease is held by another delivery', await finalizeLeaseWaitSeconds(env, triggerTime, runId),
        { progress: hop.progress })
      return
    }
    if (takeover.status === 'taken') {
      try {
        await withIndicatorFinalizeLease(env, triggerTime, runId, takeover.owner, () => runFinalizeStageAndHandOff(env, deps, {
          triggerTime, runId, shardCount, continuationAttempt, source: `stage-hop:${hop.stage}`, leaseOwner: takeover.owner,
          entry: { stage: hop.stage, progress: hop.progress },
        }), (outcome) => outcome === 'handed_off')
      } catch (error) {
        await deferFinalizeContinuation(env, triggerTime, runId, shardCount, continuationAttempt,
          error instanceof Error ? error.message : String(error), FINALIZE_CONTINUATION_RETRY_DELAY_SECONDS, { progress: hop.progress })
      }
      return
    }
    console.log(`[Queue] Finalizer hop ${hop.stage} found its lease lapsed; resuming from recorded stages for ${triggerTime} ${runId}`)
  }
  console.log(`[Queue] Finalizer source readiness started date=${triggerTime} run_id=${runId}`)
  const readiness = await checkEveningChainSourceReadiness(env, triggerTime)
  console.log(`[Queue] Finalizer source readiness completed date=${triggerTime} run_id=${runId} ok=${readiness.ok}`)
  if (!readiness.ok) {
    await deferFinalizeContinuation(env, triggerTime, runId, shardCount, continuationAttempt, `canonical source not ready: ${readiness.summary}`)
    return
  }
  try {
    const leaseOwner = await acquireFinalizeLock(env, triggerTime, runId)
    if (!leaseOwner) {
      console.log(`[Queue] Finalize already acquired for ${triggerTime} ${runId}`)
      const repaired = await repairFinalizeContinuationIfNeeded(env, deps, triggerTime, runId, shardCount, carriedProgress)
      if (!repaired) {
        // The owner re-queues itself after a handled failure. A waiter only has to
        // cover an owner that was killed, so it wakes once the lease can have
        // expired; waking every 2 minutes made each shard waiter one more retry
        // chain, and on 2026-11-04 those chains kept learning-db overloaded.
        await deferFinalizeContinuation(env, triggerTime, runId, shardCount, continuationAttempt,
          'finalizer lease is still owned by the original continuation',
          await finalizeLeaseWaitSeconds(env, triggerTime, runId), { progress: carriedProgress })
      }
      return
    }
    await withIndicatorFinalizeLease(env, triggerTime, runId, leaseOwner, () => runFinalizeStageAndHandOff(env, deps, {
      triggerTime, runId, shardCount, continuationAttempt, source: 'lock-acquired', leaseOwner,
      // A hop that found its lease lapsed, or a retry, still carries the newest finished-stage record.
      entry: { progress: carriedProgress },
    }), (outcome) => outcome === 'handed_off')
  } catch (error) {
    await deferFinalizeContinuation(env, triggerTime, runId, shardCount, continuationAttempt,
      error instanceof Error ? error.message : String(error), FINALIZE_CONTINUATION_RETRY_DELAY_SECONDS, { progress: carriedProgress })
  }
}

async function deferFinalizeContinuation(
  env: Bindings,
  triggerTime: string,
  runId: string,
  shardCount: number,
  continuationAttempt: number,
  reason: string,
  delaySeconds = FINALIZE_CONTINUATION_RETRY_DELAY_SECONDS,
  /** A hop to retry as is, or the finished-stage record a plain retry resumes from. */
  carry: { hop?: FinalizeHop; progress?: IndicatorFinalizeProgress | null } = {},
): Promise<void> {
  if (await closeHandedOffIndicatorRun(env, triggerTime, runId)) return
  if (continuationAttempt >= FINALIZE_CONTINUATION_MAX_ATTEMPTS) {
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'error',
      summary: `indicator finalizer continuation exhausted for ${triggerTime}; run_id=${runId}`,
      duration_ms: 0, error: reason, run_id: runId, run_date: triggerTime,
    })
    throw new Error(`indicator finalizer continuation exhausted: ${reason}`)
  }
  const pendingStage = reason.includes('/regime/compute') ? 'HMM regime' : 'indicator finalizer'
  await logSchedulerResult(env.KV, 'evening-chain', {
    status: 'running',
    summary: `${pendingStage} deferred for ${triggerTime}; run_id=${runId}; continuation_attempt=${continuationAttempt}; reason=${reason}`,
    duration_ms: 0, run_id: runId, run_date: triggerTime,
  })
  await env.UPDATE_QUEUE.send({
    type: 'finalize_update', cursor: 0, triggerTime, runId, shardCount, attempt: 1,
    continuationAttempt: continuationAttempt + 1,
    ...(carry.hop ? { finalizeStage: carry.hop.stage, finalizeLeaseOwner: carry.hop.leaseOwner } : {}),
    ...((carry.hop?.progress ?? carry.progress) ? { finalizeProgress: carry.hop?.progress ?? carry.progress } : {}),
  }, { delaySeconds } as any)
  // The lease is released until the delayed retry runs; tell the indicator watchdog this run still has an
  // owner so it does not spend its recovery budget or enqueue a second finalizer chain.
  await env.KV.put(indicatorFinalizeDeferredKey(triggerTime, runId), JSON.stringify({
    continuation_attempt: continuationAttempt + 1, delay_seconds: delaySeconds, reason: reason.slice(0, 300),
  }), { expirationTtl: Math.max(60, Math.ceil(delaySeconds) + 180) })
    .catch((error) => console.warn('[Queue] finalizer deferred marker write failed:', error))
}

async function finalizeLeaseWaitSeconds(env: Bindings, triggerTime: string, runId: string): Promise<number> {
  const lock = await loadFinalizeLock(env, triggerTime, runId)
  const expiresAtMs = lock?.expires_at ? Date.parse(lock.expires_at) : NaN
  if (!Number.isFinite(expiresAtMs)) return FINALIZE_CONTINUATION_RETRY_DELAY_SECONDS
  const untilExpiry = Math.ceil((expiresAtMs - Date.now()) / 1000) + 30
  return Math.min(FINALIZE_LEASE_TTL_MS / 1000 + 30, Math.max(FINALIZE_CONTINUATION_RETRY_DELAY_SECONDS, untilExpiry))
}

/** A failed post-pipeline or post-verify stage is terminal for the root: close its durable ticket now. */
async function closeEveningChainRootAfterStageError(env: Bindings, triggerTime: string, runId: string): Promise<void> {
  const { closeEveningChainRootAndLog } = await import('./eveningChainRootClosure')
  await closeEveningChainRootAndLog(env.KV, databaseForDataDomain(env, 'ops'), {
    businessDate: triggerTime, canonicalRunId: runId, alertEnv: env,
  }).catch((error) => console.warn(`[Queue] evening-chain root closure failed date=${triggerTime} run_id=${runId}:`, error))
}

export type MatureEvidenceRefreshOptions = {
  /** Run only this phase (one indicator finalizer hop); omitted runs all four back to back. */
  phase?: MatureEvidencePhase
  /** Partial summaries of the phases already finished, keyed by phase. */
  finished?: Partial<Record<MatureEvidencePhase, string>>
  /** When the first phase started; the success entry reports the duration from it. */
  startedAt?: string | null
  /** Start/finish of the phases already run (from the finalize progress), listed in the success entry. */
  phaseTimes?: Partial<Record<MatureEvidencePhase, IndicatorFinalizeStageTime>>
}

/** One success-entry detail per phase, e.g. `phase=reward_ledger started_at=… finished_at=… wall_ms=…`. */
export function matureEvidencePhaseTimeDetails(
  phaseTimes: Partial<Record<MatureEvidencePhase, IndicatorFinalizeStageTime>>,
): string[] {
  return MATURE_EVIDENCE_PHASES.flatMap((phase) => {
    const time = phaseTimes[phase]
    if (!time) return []
    const wallMs = time.started_at && time.finished_at ? Date.parse(time.finished_at) - Date.parse(time.started_at) : NaN
    return [`phase=${phase} started_at=${time.started_at ?? 'unknown'} finished_at=${time.finished_at ?? 'unknown'}`
      + (Number.isFinite(wallMs) ? ` wall_ms=${wallMs}` : '')]
  })
}

/**
 * Returns the summary of the phases this call ran: the full mature-evidence summary when it runs all four,
 * that phase's part when it runs one. The success entry is written once the fourth phase finishes.
 */
export async function refreshMatureStrategyEvidenceBeforeScreener(
  env: Bindings,
  asOfDate: string,
  runId: string,
  options: MatureEvidenceRefreshOptions = {},
): Promise<string> {
  const carriedStart = options.startedAt ? Date.parse(options.startedAt) : NaN
  const startedAt = Number.isFinite(carriedStart) ? carriedStart : Date.now()
  const phases: MatureEvidencePhase[] = options.phase ? [options.phase] : [...MATURE_EVIDENCE_PHASES]
  const finished: Partial<Record<MatureEvidencePhase, string>> = { ...options.finished }
  const phaseTimes: Partial<Record<MatureEvidencePhase, IndicatorFinalizeStageTime>> = { ...options.phaseTimes }
  let phase = 'load_modules'
  try {
    // A running entry cannot overwrite an earlier error in KV, so the failing
    // phase also goes into the error summary and the thrown message.
    const progress = async (next: string) => {
      // One call running every phase pauses between them; a hop gets the same pause as its queue delay.
      if (phase !== 'load_modules') await new Promise((resolve) => setTimeout(resolve, MATURE_EVIDENCE_PHASE_PAUSE_MS))
      phase = next
      await logSchedulerResult(env.KV, 'strategy-learning-mature-evidence', {
        status: 'running', summary: `strategy-learning-mature-evidence phase=${phase}; date=${asOfDate}; run_id=${runId}`,
        duration_ms: Date.now() - startedAt, run_id: runId, run_date: asOfDate,
      }, env)
    }
    const learningDb = databaseForDataDomain(env, 'learning')
    let cachedRunIds: Awaited<ReturnType<typeof import('./historicalScreenerArtifactEvidence').loadCanonicalScreenerRunIds>> | undefined
    // Today's screener has not run yet, so the set is the same in every phase; a hop reloads it.
    const runIds = async () => cachedRunIds ??= await (await import('./historicalScreenerArtifactEvidence')).loadCanonicalScreenerRunIds(env, asOfDate)
    for (const next of phases) {
      await progress(next)
      phaseTimes[next] = { started_at: new Date().toISOString(), finished_at: null }
      if (next === 'recover_mature_selection') {
        const { drainMatureSelectionEvidence } = await import('./matureSelectionEvidenceRecovery')
        const recovery = await drainMatureSelectionEvidence(env, asOfDate, {
          maxRecoveryDates: 4,
          maxBatches: 3,
        })
        finished[next] = `mature_recovery=${recovery.summary}`
      } else if (next === 'canonical_selection_labels') {
        const { materializeCanonicalSelectionLabelsV4 } = await import('./canonicalSelectionLabels')
        const canonicalRunIds = await runIds()
        const labels = await materializeCanonicalSelectionLabelsV4(learningDb, { asOfDate, canonicalRunIds })
        finished[next] = `labels=${labels.persisted_rows} pending=${labels.pending_rows} unavailable=${labels.unavailable_rows}`
      } else {
        const { refreshStrategyRewardLedger, STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE } = await import('./strategyLearning')
        const canonicalRunIds = await runIds()
        const rewards = await refreshStrategyRewardLedger(learningDb, {
          endDate: asOfDate, dryRun: false, canonicalRunIds, limit: STRATEGY_REWARD_SOURCE_FINALIZER_PAGE_SIZE,
        })
        finished[next] = `reward_source=${rewards.source_rows} reward_rows=${rewards.persisted_rows}`
      }
      phaseTimes[next] = { started_at: phaseTimes[next]!.started_at, finished_at: new Date().toISOString() }
    }
    const ran = phases.map((name) => finished[name]).join(' ')
    if (!phases.includes('reward_ledger')) return ran
    const summary = MATURE_EVIDENCE_PHASES.map((name) => finished[name] ?? `${name}=unrecorded`).join(' ')
    await logSchedulerResult(env.KV, 'strategy-learning-mature-evidence', {
      status: 'success',
      summary,
      details: matureEvidencePhaseTimeDetails(phaseTimes),
      duration_ms: Date.now() - startedAt,
      run_id: runId,
      run_date: asOfDate,
    }, env)
    return ran
  } catch (error) {
    await logSchedulerResult(env.KV, 'strategy-learning-mature-evidence', {
      status: 'error',
      summary: `mature evidence refresh failed before screener for ${asOfDate}; phase=${phase}`,
      duration_ms: Date.now() - startedAt,
      run_id: runId,
      run_date: asOfDate,
      error: String(error),
    }, env)
    const message = error instanceof Error ? error.message : String(error)
    throw new Error(`mature evidence phase=${phase}: ${message}`, { cause: error })
  }
}

// Let learning-db's 10 s resource window clear between the heavy phases, which
// each read millions of rows; back to back they overloaded it on 2026-11-04.
const MATURE_EVIDENCE_PHASE_PAUSE_MS = 12_000

/** A queued stage delivery: the stage, the owner that handed it its lease, and the finished-stage record. */
type FinalizeHop = { stage: IndicatorFinalizeStage; leaseOwner: string; progress: IndicatorFinalizeProgress | null }
/** Where a finalizer delivery starts: a hop names its stage and carries the finished-stage record. */
type FinalizeStageEntry = { stage?: IndicatorFinalizeStage; progress?: IndicatorFinalizeProgress | null }
/** A finished stage that is not the last: the next stage runs in its own queue delivery. */
type FinalizeStageHandoff = { next: IndicatorFinalizeStage; progress: IndicatorFinalizeProgress }

async function startFinalizeStage(
  env: Bindings, triggerTime: string, runId: string, stage: IndicatorFinalizeStage, progress: IndicatorFinalizeProgress,
): Promise<void> {
  markIndicatorFinalizeStageStarted(progress, stage, new Date().toISOString())
  // Display and resume aid only: the hop carries the same record, so a failed write never stops the chain.
  await writeIndicatorFinalizeProgress(env.KV, triggerTime, runId, progress)
    .catch((error) => console.warn(`[Queue] finalizer progress write failed stage=${stage}:`, error))
}

/** Records the stage; returns the next stage to hand off to, or null after the last one. */
async function finishFinalizeStage(
  env: Bindings, triggerTime: string, runId: string, leaseOwner: string,
  stage: IndicatorFinalizeStage, summary: string, progress: IndicatorFinalizeProgress,
): Promise<FinalizeStageHandoff | null> {
  markIndicatorFinalizeStageFinished(progress, stage, summary, new Date().toISOString())
  await writeIndicatorFinalizeProgress(env.KV, triggerTime, runId, progress)
    .catch((error) => console.warn(`[Queue] finalizer progress write failed stage=${stage}:`, error))
  const next = stageAfter(stage)
  if (!next) return null
  // The hop inherits a full lease, so a queue delay between stages cannot let a waiter take over.
  await assertFinalizeLockRenewed(env, triggerTime, runId, leaseOwner)
  return { next, progress }
}

/**
 * Runs one finalizer stage: the stage a hop names, otherwise the first one not yet done.
 * Returns the hand-off for the next stage, or null when the chain needs no further finalizer stage.
 */
async function runFinalizeContinuation(
  env: Bindings,
  deps: ProcessUpdateBatchDeps,
  triggerTime: string,
  runId: string,
  shardCount: number,
  source: string,
  leaseOwner: string,
  entry: FinalizeStageEntry = {},
): Promise<FinalizeStageHandoff | null> {
  await assertFinalizeLockRenewed(env, triggerTime, runId, leaseOwner)
  if (await closeHandedOffIndicatorRun(env, triggerTime, runId)) return null
  if (await hasPipelineEvidence(env, triggerTime)) {
    console.log('[Queue] Finalizer already reached pipeline; preserving completed stages for ' + triggerTime + ' ' + runId)
    return null
  }
  const progress = mergeIndicatorFinalizeProgress(
    await readIndicatorFinalizeProgress(env.KV, triggerTime, runId).catch(() => null),
    entry.progress ?? null,
  )
  const stage = entry.stage ?? nextIndicatorFinalizeStage(progress.done)
  if (!stage) return null
  console.log(`[Queue] Finalizer stage ${stage} (${INDICATOR_FINALIZE_STAGES.indexOf(stage) + 1}/${INDICATOR_FINALIZE_STAGES.length}) date=${triggerTime} run_id=${runId} source=${source}`)
  await startFinalizeStage(env, triggerTime, runId, stage, progress)

  if (stage === 'pre') {
    console.log('[Queue] All shards done. Running alert check and event-driven pipeline...')
    // A finalizer retry must not turn the indicator completion time into its retry time.
    const indicatorReceipt = await env.KV.get(`scheduler:run:indicator-queue:${triggerTime}`, 'json') as { status?: string; run_id?: string } | null
    if (indicatorReceipt?.status !== 'success' || indicatorReceipt.run_id !== runId) {
      const meta = await env.KV.get(`cron:indicator-queue:${triggerTime}:${runId}:meta`, 'json')
      const elapsed = indicatorQueueDurationMs(meta, triggerTime, runId, Date.now())
      await logSchedulerResult(env.KV, 'indicator-queue', {
        status: 'success',
        summary: `indicator queue complete for ${triggerTime}; run_id=${runId}; shards=${shardCount}; source=${source}`,
        duration_ms: elapsed ?? 0,
        details: [elapsed == null ? 'duration_basis=unavailable' : 'duration_basis=dispatch_to_shards_complete'],
        run_id: runId,
        run_date: triggerTime,
      })
    }
    try {
      const { recordD1HotWindowDatasetManifests } = await import('./datasetSnapshots')
      const manifests = await recordD1HotWindowDatasetManifests(env, triggerTime, runId)
      const summary = manifests
        .map((m) => `${m.kind}:${m.latest_date ?? 'none'}:${m.row_count}`)
        .join(' ')
      console.log(`[Queue] D1 hot-window dataset manifests: ${summary}`)
    } catch (e) {
      await logSchedulerResult(env.KV, 'data-quality', {
        status: 'error',
        summary: `dataset manifest write failed for ${triggerTime}`,
        duration_ms: 0,
        error: String(e),
        run_date: triggerTime,
      })
      console.warn('[Queue] Dataset manifest write failed:', e)
    }
    await checkAlerts(env)
    await assertFinalizeLockRenewed(env, triggerTime, runId, leaseOwner)
    // Produce certified day-t inputs before HMM; fail before expensive evidence work.
    const regimeSummary = await ensureSameDateRegimeReady(env, triggerTime, runId, 'indicator-finalizer')
    console.log(`[Queue] Same-date regime ready before screener: ${regimeSummary}`)
    return finishFinalizeStage(env, triggerTime, runId, leaseOwner, stage, regimeSummary, progress)
  }

  if (isMatureEvidencePhase(stage)) {
    const finished = Object.fromEntries(MATURE_EVIDENCE_PHASES
      .flatMap((phase) => typeof progress.done[phase] === 'string' ? [[phase, progress.done[phase]!]] : []))
    const phaseTimes = Object.fromEntries(MATURE_EVIDENCE_PHASES
      .flatMap((phase) => progress.stage_times?.[phase] ? [[phase, progress.stage_times[phase]!]] : []))
    const matureStrategyEvidence = await refreshMatureStrategyEvidenceBeforeScreener(env, triggerTime, runId, {
      phase: stage, finished, startedAt: progress.mature_started_at, phaseTimes,
    })
    console.log(`[Queue] Mature strategy evidence ${stage} refreshed before screener: ${matureStrategyEvidence}`)
    return finishFinalizeStage(env, triggerTime, runId, leaseOwner, stage, matureStrategyEvidence, progress)
  }

  // stage === 'sector_screener'
  // Needs same-date market_risk from the regime step; the screener reads sector_flow(D).
  const { ensureSameSessionSectorFlow } = await import('./sectorFlowPreScreener')
  const sectorFlowSummary = await ensureSameSessionSectorFlow(env, triggerTime, runId)
  console.log(`[Queue] Same-session sector flow before screener: ${sectorFlowSummary}`)
  await assertFinalizeLockRenewed(env, triggerTime, runId, leaseOwner)

  const runAsyncScreener = deps.runMarketScreenerAsync
  if (runAsyncScreener) {
    // L1: queue-driven dispatch has no admitted ticket; carry the evening chain's root id instead.
    await (await import('./opsRuntimeScope')).bindOpsRuntimeRootTicket(env, triggerTime)
    try {
      const { triggerCanonicalScreenerStage } = await import('./screenerRecoveryWatchdog')
      const screenerResult = await triggerCanonicalScreenerStage(env, {
        businessDate: triggerTime,
        canonicalRunId: runId,
        trigger: runAsyncScreener,
        ownerId: `${runId}:finalizer`,
      })
      const screenerSummary = typeof screenerResult === 'string'
        ? screenerResult
        : JSON.stringify(screenerResult)?.slice(0, 500) ?? ''
      const screenerLocked = screenerSummary.trim().toUpperCase().startsWith('LOCKED')
      const screenerStatus = screenerLocked ? 'triggered' : classifySchedulerSummary(screenerSummary)
      await logSchedulerResult(env.KV, 'screener', {
        status: screenerStatus,
        summary: screenerSummary,
        duration_ms: 0,
        run_date: triggerTime,
      })
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: screenerStatus === 'triggered' || screenerStatus === 'running' ? 'running' : screenerStatus,
        summary: `event-driven chain triggered screener-v2 for ${triggerTime}; ${screenerSummary}`,
        duration_ms: 0,
        run_date: triggerTime,
        run_id: runId,
      })
      console.log(`[Queue] Event-driven: screener-v2 triggered for ${triggerTime}; awaiting callback`)
      await finishFinalizeStage(env, triggerTime, runId, leaseOwner, stage, `${sectorFlowSummary}; ${screenerSummary}`, progress)
    } catch (e) {
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'error',
        summary: `event-driven chain stopped: screener-v2 trigger failed for ${triggerTime}`,
        duration_ms: 0,
        error: String(e),
        run_date: triggerTime,
        run_id: runId,
      })
      await logSchedulerResult(env.KV, 'screener', {
        status: 'error',
        summary: e instanceof Error ? e.message : String(e),
        duration_ms: 0,
        error: String(e),
        run_date: triggerTime,
      })
      console.warn('[Queue] Event-driven screener-v2 trigger failed:', e)
      throw e
    }
    return null
  }

  try {
    const screenerResult = await deps.runMarketScreener(env, triggerTime)
    const screenerSummary = typeof screenerResult === 'string'
      ? screenerResult
      : JSON.stringify(screenerResult)?.slice(0, 500) ?? ''
    await logSchedulerResult(env.KV, 'screener', {
      status: classifySchedulerSummary(screenerSummary),
      summary: screenerSummary,
      duration_ms: 0,
      run_date: triggerTime,
    })
    try {
      const { recordSchedulerRunReportArtifact } = await import('./datasetSnapshots')
      await recordSchedulerRunReportArtifact(env, {
        task: 'screener',
        status: classifySchedulerSummary(screenerSummary),
        businessDate: triggerTime,
        runId,
        summary: screenerSummary,
      })
    } catch (e) {
      console.warn('[Queue] Screener R2 report artifact failed:', e)
    }
    console.log(`[Queue] Event-driven: screener completed for ${triggerTime}`)
  } catch (e) {
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'error',
      summary: `event-driven chain stopped: screener failed for ${triggerTime}`,
      duration_ms: 0,
      error: String(e),
      run_date: triggerTime,
    })
    await logSchedulerResult(env.KV, 'screener', {
      status: 'error',
      summary: e instanceof Error ? e.message : String(e),
      duration_ms: 0,
      error: String(e),
      run_date: triggerTime,
    })
    console.warn('[Queue] Event-driven screener failed:', e)
    throw e
  }

  await enqueuePostScreenerPipelineContinuation(env, {
    triggerTime,
    runId,
    shardCount,
    source,
  })
  return finishFinalizeStage(env, triggerTime, runId, leaseOwner, stage, sectorFlowSummary, progress)
}

async function acquireFinalizeLock(env: Bindings, triggerTime: string, runId: string): Promise<string | null> {
  const lockKey = `indicator-finalize:${triggerTime}:${runId}`
  const now = new Date().toISOString()
  const leaseOwner = `indicator_finalize:${crypto.randomUUID()}`
  const expiresAt = new Date(Date.now() + FINALIZE_LEASE_TTL_MS).toISOString()
  try {
    const result = await databaseForDataDomain(env, 'ops').prepare(`
      INSERT INTO scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
      VALUES (?, ?, ?, ?, ?, ?)
      ON CONFLICT(lock_key) DO UPDATE SET
        owner=excluded.owner,
        run_date=excluded.run_date,
        run_id=excluded.run_id,
        created_at=excluded.created_at,
        expires_at=excluded.expires_at
      WHERE scheduler_locks.expires_at IS NULL
         OR scheduler_locks.expires_at <= excluded.created_at
    `).bind(lockKey, leaseOwner, triggerTime, runId, now, expiresAt).run()
    const changes = Number(result.meta?.changes ?? 0)
    return changes > 0 ? leaseOwner : null
  } catch (error) {
    // Fail closed: without an atomic lock, multiple finalizers can advance the same chain.
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'error',
      summary: `event-driven chain stopped: finalize lock unavailable for ${triggerTime}`,
      duration_ms: 0,
      error: error instanceof Error ? error.message : String(error),
      run_date: triggerTime,
    })
    throw error
  }
}

async function renewFinalizeLock(
  env: Bindings,
  triggerTime: string,
  runId: string,
  leaseOwner: string,
): Promise<boolean> {
  const lockKey = `indicator-finalize:${triggerTime}:${runId}`
  const now = new Date().toISOString()
  const expiresAt = new Date(Date.now() + FINALIZE_LEASE_TTL_MS).toISOString()
  const result = await databaseForDataDomain(env, 'ops').prepare(`
    UPDATE scheduler_locks
       SET expires_at = ?
     WHERE lock_key = ?
       AND owner = ?
       AND run_date = ?
       AND run_id = ?
       AND expires_at > ?
  `).bind(expiresAt, lockKey, leaseOwner, triggerTime, runId, now).run()
  if (Number(result.meta?.changes ?? 0) > 0) return true
  // D1 can report a zero-change metadata result even when the existing lease
  // remains owned and unexpired. Preserve fail-closed ownership semantics by
  // validating the durable row before declaring the lease lost.
  const current = await loadFinalizeLock(env, triggerTime, runId)
  const currentExpiryMs = current?.expires_at ? Date.parse(current.expires_at) : NaN
  return current?.owner === leaseOwner && Number.isFinite(currentExpiryMs) && currentExpiryMs > Date.now()
}

/**
 * A hop takes the lease from the owner that queued it under a fresh owner id, in one conditional write.
 * A duplicate delivery of the same hop then finds a different owner and stops, so one stage never runs twice
 * at once. 'expired' means the handing owner's lease lapsed before the hop arrived (no one owns it now).
 */
async function takeOverFinalizeLock(
  env: Bindings,
  triggerTime: string,
  runId: string,
  fromOwner: string,
): Promise<{ status: 'taken'; owner: string } | { status: 'held' | 'expired' }> {
  const lockKey = `indicator-finalize:${triggerTime}:${runId}`
  const now = new Date().toISOString()
  const owner = `indicator_finalize:${crypto.randomUUID()}`
  const expiresAt = new Date(Date.now() + FINALIZE_LEASE_TTL_MS).toISOString()
  const result = await databaseForDataDomain(env, 'ops').prepare(`
    UPDATE scheduler_locks
       SET owner = ?, expires_at = ?
     WHERE lock_key = ?
       AND owner = ?
       AND run_date = ?
       AND run_id = ?
       AND expires_at > ?
  `).bind(owner, expiresAt, lockKey, fromOwner, triggerTime, runId, now).run()
  if (Number(result.meta?.changes ?? 0) > 0) return { status: 'taken', owner }
  // Same zero-change metadata caveat as renewFinalizeLock: the durable row decides.
  const current = await loadFinalizeLock(env, triggerTime, runId)
  const currentExpiryMs = current?.expires_at ? Date.parse(current.expires_at) : NaN
  const live = Number.isFinite(currentExpiryMs) && currentExpiryMs > Date.now()
  if (current?.owner === owner && live) return { status: 'taken', owner }
  // Still the handing owner's live lease: the write did not land. Throwing defers a retry that resumes after
  // the lease lapses; returning 'held' would leave no delivery to run the stage.
  if (current?.owner === fromOwner && live) throw new Error(`finalizer hop takeover did not apply: ${triggerTime} run_id=${runId}`)
  return { status: live ? 'held' : 'expired' }
}

/** The next stage's own queue delivery; the mature-evidence phases keep their learning-db pause as the delay. */
async function queueFinalizeStage(
  env: Bindings,
  input: { triggerTime: string; runId: string; shardCount: number; continuationAttempt: number; leaseOwner: string; handoff: FinalizeStageHandoff },
): Promise<void> {
  const { next, progress } = input.handoff
  const delaySeconds = isMatureEvidencePhase(next) && next !== MATURE_EVIDENCE_PHASES[0]
    ? Math.ceil(MATURE_EVIDENCE_PHASE_PAUSE_MS / 1000)
    : 0
  await env.UPDATE_QUEUE.send({
    type: 'finalize_update', cursor: 0, triggerTime: input.triggerTime, runId: input.runId, shardCount: input.shardCount,
    attempt: 1, continuationAttempt: input.continuationAttempt,
    finalizeStage: next, finalizeLeaseOwner: input.leaseOwner, finalizeProgress: progress,
  }, { delaySeconds } as any)
}

/** Runs one stage under `leaseOwner`; hands the lease to a queued next stage or closes the finalizer. */
async function runFinalizeStageAndHandOff(
  env: Bindings,
  deps: ProcessUpdateBatchDeps,
  input: {
    triggerTime: string; runId: string; shardCount: number; continuationAttempt: number
    source: string; leaseOwner: string; entry?: FinalizeStageEntry
  },
): Promise<'handed_off' | 'finalized'> {
  const { triggerTime, runId, shardCount, leaseOwner } = input
  const handoff = await runFinalizeContinuation(env, deps, triggerTime, runId, shardCount, input.source, leaseOwner, input.entry)
  if (handoff) {
    await queueFinalizeStage(env, { triggerTime, runId, shardCount, continuationAttempt: input.continuationAttempt, leaseOwner, handoff })
    return 'handed_off'
  }
  await env.KV.put(`cron:indicator-queue:${triggerTime}:${runId}:finalized`, '1', { expirationTtl: 7 * 86400 })
  return 'finalized'
}

async function assertFinalizeLockRenewed(
  env: Bindings,
  triggerTime: string,
  runId: string,
  leaseOwner: string,
): Promise<void> {
  if (!await renewFinalizeLock(env, triggerTime, runId, leaseOwner)) {
    throw new Error(`finalizer lease lost before continuation stage: ${triggerTime} run_id=${runId}`)
  }
}

type FinalizeLockRow = { owner?: string | null; expires_at?: string | null }

async function loadFinalizeLock(env: Bindings, triggerTime: string, runId: string): Promise<FinalizeLockRow | null> {
  const lockKey = `indicator-finalize:${triggerTime}:${runId}`
  return await databaseForDataDomain(env, 'ops').prepare(`
    SELECT owner, expires_at
      FROM scheduler_locks
     WHERE lock_key = ?
     LIMIT 1
  `).bind(lockKey).first<FinalizeLockRow>()
}

function finalizeLockIsRepairable(lock: FinalizeLockRow | null): boolean {
  if (!lock) return true
  const expiresAtMs = lock.expires_at ? Date.parse(lock.expires_at) : NaN
  return !Number.isFinite(expiresAtMs) || expiresAtMs <= Date.now()
}

async function hasSuccessfulScreenerRun(db: D1Database, triggerTime: string): Promise<boolean> {
  const row = await db.prepare(`
    SELECT run_id
      FROM screener_funnel_runs
     WHERE date = ?
       AND status = 'success'
     ORDER BY created_at DESC
     LIMIT 1
  `).bind(triggerTime).first<{ run_id?: string }>()
  return Boolean(row?.run_id)
}

async function hasPipelineEvidence(env: Bindings, triggerTime: string): Promise<boolean> {
  const pipelineLog = await env.KV.get(`scheduler:run:pipeline:${triggerTime}`, 'json') as { status?: string } | null
  if (['running', 'triggered', 'success'].includes(String(pipelineLog?.status ?? ''))) return true

  try {
    const prediction = await databaseForDataDomain(env, 'learning').prepare(`
      SELECT id
        FROM predictions
       WHERE prediction_date = ?
       LIMIT 1
    `).bind(triggerTime).first<{ id?: number }>()
    if (prediction?.id) return true
  } catch {
    // Older/dev databases may not have prediction_date; recommendation evidence is enough.
  }

  const recommendation = await databaseForDataDomain(env, 'core').prepare(`
    SELECT id
      FROM daily_recommendations
     WHERE date = ?
       AND (
         signal IS NOT NULL
         OR COALESCE(ml_score, 0) <> 0
         OR alpha_allocation IS NOT NULL
       )
     LIMIT 1
  `).bind(triggerTime).first<{ id?: number }>()
  return Boolean(recommendation?.id)
}

async function repairFinalizeContinuationIfNeeded(
  env: Bindings,
  deps: ProcessUpdateBatchDeps,
  triggerTime: string,
  runId: string,
  shardCount: number,
  carriedProgress: IndicatorFinalizeProgress | null = null,
): Promise<boolean> {
  const finalKey = `cron:indicator-queue:${triggerTime}:${runId}:finalized`
  if (await env.KV.get(finalKey)) return true

  const lock = await loadFinalizeLock(env, triggerTime, runId)
  if (!finalizeLockIsRepairable(lock)) {
    console.log(`[Queue] Finalize lease is active; waiting for original finalizer ${triggerTime} ${runId}`)
    return false
  }

  const leaseOwner = await acquireFinalizeLock(env, triggerTime, runId)
  if (!leaseOwner) {
    console.log(`[Queue] Finalize repair takeover lost to another continuation ${triggerTime} ${runId}`)
    return false
  }

  const outcome = await withIndicatorFinalizeLease(env, triggerTime, runId, leaseOwner, async (): Promise<'handed_off' | 'finalized'> => {
    if (await hasPipelineEvidence(env, triggerTime)) {
      console.log(`[Queue] Finalize continuation already reached pipeline for ${triggerTime} ${runId}`)
      await env.KV.put(finalKey, '1', { expirationTtl: 7 * 86400 })
      return 'finalized'
    }

    if (await hasSuccessfulScreenerRun(databaseForDataDomain(env, 'ops'), triggerTime)) {
      await logSchedulerResult(env.KV, 'indicator-queue', {
        status: 'success',
        summary: `indicator queue finalizer repaired from existing lock for ${triggerTime}; run_id=${runId}; shards=${shardCount}`,
        duration_ms: 0,
        run_id: runId,
        run_date: triggerTime,
      })
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'running',
        summary: `event-driven chain repaired orphaned post-screener continuation for ${triggerTime}; run_id=${runId}`,
        duration_ms: 0,
        run_date: triggerTime,
      })
      await enqueuePostScreenerPipelineContinuation(env, {
        triggerTime,
        runId,
        shardCount,
        source: 'expired-finalizer-repair',
        summary: `event-driven chain repaired orphaned post-screener continuation for ${triggerTime}; run_id=${runId}`,
      })
      await env.KV.put(finalKey, '1', { expirationTtl: 7 * 86400 })
      return 'finalized'
    }

    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'running',
      summary: `event-driven chain repairing expired finalizer lease before screener for ${triggerTime}; run_id=${runId}`,
      duration_ms: 0,
      run_date: triggerTime,
    })
    // Resumes at the first stage not yet recorded; a stage cut off mid-run is the one that reruns.
    return runFinalizeStageAndHandOff(env, deps, {
      triggerTime, runId, shardCount, continuationAttempt: 1, source: 'expired-lease-repair', leaseOwner,
      entry: { progress: carriedProgress },
    })
  }, (result) => result === 'handed_off')
  return outcome === 'handed_off' || outcome === 'finalized'
}

export async function runDailyAllocatorEvReadiness(
  env: Bindings,
  triggerTime: string,
  options: {
    knowledgeCutoffDate?: string
    runId?: string
    attemptId?: string
  } = {},
): Promise<{
  ok: boolean
  state: 'ready' | 'degraded' | 'safe_abstain' | 'fatal'
  summary: string
}> {
  const started = Date.now()
  const schedulerRunId = options.runId ?? `allocator-ev-readiness:${triggerTime}:${started}`
  const parts: string[] = []
  const knowledgeCutoffDate = options.knowledgeCutoffDate ?? triggerTime
  const servingState = await refreshExpectedReturnServingState(env, knowledgeCutoffDate)
  if (servingState.source_of_truth === 'l4_release+paired_l3_pointer') {
    const ready = servingState.state === 'production_primary'
      && servingState.expected_return_owner === 'l4_distribution'
      && servingState.action_gate === 'expected_return_owner'
      && servingState.hard_alerts.length === 0
    const state = ready ? 'ready' : 'fatal'
    const summary = [
      'L4 allocation readiness before pipeline for ' + triggerTime,
      'knowledge_cutoff_date=' + knowledgeCutoffDate,
      'expected_return_serving_state=' + servingState.state,
      'expected_return_owner=' + (servingState.expected_return_owner ?? 'none'),
      'legacy_ev_oof=retired_incompatible',
      'action_ready=' + (ready ? '1' : '0'),
      'readiness_state=' + state,
      ...(servingState.hard_alerts.length ? ['hard_alerts=' + servingState.hard_alerts.join(',')] : []),
    ].join(' | ')
    await logSchedulerResult(env.KV, 'allocator-ev-readiness', {
      status: ready ? 'success' : 'error',
      strict: true,
      summary,
      duration_ms: Date.now() - started,
      error: ready ? undefined : servingState.hard_alerts.join(',') || 'new_l4_release_or_l3_identity_invalid',
      run_id: schedulerRunId,
      attempt_id: options.attemptId,
      run_date: triggerTime,
    })
    return { ok: ready, state, summary }
  }
  const health = await inspectExpectedReturnLifecycleHealth(env, knowledgeCutoffDate)
  parts.push(`knowledge_cutoff_date=${knowledgeCutoffDate}`)
  const priorOwner = servingState.expected_return_owner
  parts.push(`expected_return_serving_state=${servingState.state}`)
  parts.push(`expected_return_action_gate=${servingState.action_gate}`)
  parts.push(`required_oof_max_date=${health.expected_mature_signal_date ?? 'unresolved'}`)
  parts.push(`newly_mature_signal_date=${health.newly_mature_signal_date ?? 'unresolved'}`)
  parts.push(`oof_snapshot_max=${health.oof_max_dates.allocator_ev_snapshots ?? 'missing'}`)
  parts.push(`oof_l4_max=${health.oof_max_dates.l4_predictions ?? 'missing'}`)
  parts.push(`oof_snapshot_base=${health.oof_base_max_dates.allocator_ev_snapshots ?? 'missing'}`)
  parts.push(`oof_l4_base=${health.oof_base_max_dates.l4_predictions ?? 'missing'}`)
  parts.push(`oof_snapshot_shadow=${health.oof_shadow_max_dates.allocator_ev_snapshots ?? 'missing'}`)
  parts.push(`oof_l4_shadow=${health.oof_shadow_max_dates.l4_predictions ?? 'missing'}`)
  parts.push(`oof_snapshot_not_evaluable=${health.oof_not_evaluable_dates.allocator_ev_snapshots.join(',') || 'none'}`)
  parts.push(`oof_l4_not_evaluable=${health.oof_not_evaluable_dates.l4_predictions.join(',') || 'none'}`)

  for (const owner of ['l4_alpha_ev', 'allocator_ev_fusion'] as const) {
    const artifactState = servingState.artifacts[owner]
    const candidate = health.latest_candidates[owner]
    const candidateDecision = String(candidate?.offline_gate_decision ?? 'missing')
    const candidateVersion = String(candidate?.version ?? 'missing')
    parts.push(`${owner}_serving=${artifactState.artifact_state}:${artifactState.model_version ?? 'none'}`)
    parts.push(`${owner}_latest_candidate=${candidateVersion}:${candidateDecision}`)
    // Inspection is not execution of an artifact refresh. Keep its evidence in
    // this readiness receipt; never replace the original generation/retry log.
  }
  // Readiness observes serving state. Candidate registration belongs to the EV
  // adoption event/its durable continuation, not every readiness callback.
  parts.push('opb_candidate_registration=ev_adoption_event')

  const hardAlerts = [...new Set([...health.alerts, ...servingState.hard_alerts])]
  const warnings = [...new Set([...health.warnings, ...servingState.warnings])]
  const safeProductionLane = servingState.state === 'production_primary'
    && Boolean(priorOwner && servingState.action_gate === 'expected_return_owner')
  const operationallyHealthy = hardAlerts.length === 0
  const state: 'ready' | 'degraded' | 'safe_abstain' | 'fatal' = !operationallyHealthy
    ? 'fatal'
    : !safeProductionLane
      ? 'safe_abstain'
      : warnings.length > 0
      ? 'degraded'
      : 'ready'
  parts.push(`action_ready=${safeProductionLane ? 1 : 0}`)
  parts.push(`readiness_state=${state}`)
  if (hardAlerts.length > 0) parts.push(`hard_alerts=${hardAlerts.join(',')}`)
  if (warnings.length > 0) parts.push(`warnings=${warnings.join(',')}`)
  const summary = `allocator EV model readiness before pipeline for ${triggerTime}; ${parts.join(' | ')}`
  await logSchedulerResult(env.KV, 'allocator-ev-readiness', {
    status: state === 'fatal' ? 'error' : 'success',
    strict: true,
    summary,
    duration_ms: Date.now() - started,
    error: state === 'fatal' ? hardAlerts.join(',') || 'no_validated_expected_return_lane' : undefined,
    run_id: schedulerRunId,
    attempt_id: options.attemptId,
    run_date: triggerTime,
  })
  return { ok: state !== 'fatal', state, summary }
}

async function continuePostScreenerPipeline(
  env: Bindings,
  deps: ProcessUpdateBatchDeps,
  triggerTime: string,
  runId?: string,
  snapshotsReady = false,
  guard: (phase?: string) => Promise<void> = async () => {},
): Promise<void> {
  await guard('post_screener:regime')
  if (!snapshotsReady) {
    await ensureSameDateRegimeReady(env, triggerTime, runId, 'post-screener-callback')

    // Candidate-time S12 is intentionally absent here. Fusion consumes day-t
    // causal L0-L4 evidence; S12 remains the next-session execution policy.
  }

  await guard('post_screener:allocator')
  const evReadiness = await runDailyAllocatorEvReadiness(env, triggerTime)
  if (!evReadiness.ok) {
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'running',
      summary: `allocator EV unavailable for ${triggerTime}; BUY/allocation remains fail-closed while the evidence-only pipeline continues; ${evReadiness.summary}`,
      duration_ms: 0,
      run_id: runId,
      run_date: triggerTime,
    })
  }

  try {
    await guard('post_screener:pipeline_dispatch')
    // L1: carry the evening chain's root id to ml-controller and the pipeline Cloud Run Job.
    await (await import('./opsRuntimeScope')).bindOpsRuntimeRootTicket(env, triggerTime)
    const summary = await deps.runMLAndRiskV2(env, triggerTime, { prevalidatedEventChain: true })
    if (summary.trim().toUpperCase().startsWith('LOCKED')) {
      const lockedSummary = `pipeline already running for ${triggerTime}; existing run lock preserved`
      await logSchedulerResult(env.KV, 'pipeline', {
        status: 'triggered',
        summary: lockedSummary,
        duration_ms: 0,
        run_date: triggerTime,
      })
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'triggered',
        summary: `event-driven chain reached pipeline trigger for ${triggerTime}; ${lockedSummary}`,
        duration_ms: 0,
        run_id: runId,
        run_date: triggerTime,
      })
      console.log(`[Queue] Event-driven: ${lockedSummary}`)
      return
    }
    await logSchedulerResult(env.KV, 'pipeline', {
      status: classifySchedulerSummary(summary),
      summary,
      duration_ms: 0,
      run_date: triggerTime,
    })
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'triggered',
      summary: `event-driven chain reached pipeline trigger for ${triggerTime}; ${summary}`,
      duration_ms: 0,
      run_id: runId,
      run_date: triggerTime,
    })
    console.log(`[Queue] Event-driven: triggered runMLAndRiskV2 after update complete for ${triggerTime}`)
  } catch (e) {
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'error',
      summary: `event-driven chain stopped: pipeline trigger failed for ${triggerTime}`,
      duration_ms: 0,
      error: String(e),
      run_id: runId,
      run_date: triggerTime,
    })
    await logSchedulerResult(env.KV, 'pipeline', {
      status: 'error',
      summary: e instanceof Error ? e.message : String(e),
      duration_ms: 0,
      error: String(e),
      run_date: triggerTime,
    })
    console.warn('[Queue] Event-driven ML trigger failed:', e)
    throw e
  }
}

async function markShardComplete(
  msg: UpdateQueueMsg,
  env: Bindings,
  deps: ProcessUpdateBatchDeps,
): Promise<void> {
  const triggerTime = msg.triggerTime
  const shardIndex = Number.isFinite(msg.shardIndex) ? Number(msg.shardIndex) : 0
  const shardCount = Number.isFinite(msg.shardCount) && Number(msg.shardCount) > 0 ? Number(msg.shardCount) : 1
  const runId = msg.runId || `${triggerTime}-single`
  const { recordIndicatorShardDone } = await import('./indicatorShardLedger')
  // Ops D1 is the count; the shard that completes the set finalizes, so no shard polls with finalize_update.
  const { doneCount, finalizeOwner } = await recordIndicatorShardDone(env, triggerTime, runId, shardIndex, shardCount)
  // Unread now; kept after the ledger row so a rollback to the KV.list readers still sees finished shards.
  await env.KV.put(`cron:indicator-queue:${triggerTime}:${runId}:done:${shardIndex}`, '1', { expirationTtl: 7 * 86400 })

  if (!finalizeOwner) {
    // A full set here belongs to the owner shard, whose finalizer may already have logged its result.
    if (doneCount >= shardCount) return
    await logSchedulerResult(env.KV, 'indicator-queue', {
      status: 'running',
      summary: `indicator queue shards ${doneCount}/${shardCount} complete for ${triggerTime}; run_id=${runId}`,
      duration_ms: 0,
      run_id: runId,
      run_date: triggerTime,
    })
    return
  }

  await finalizeUpdateChain(env, deps, triggerTime, runId, shardCount)
}

async function continueAfterFinLabBackfill(env: Bindings, twDate: string, force = false, runId?: string): Promise<string> {
  return runFinLabCompletionStage(env, {type:'finlab_backfill_complete',triggerTime:twDate,cursor:0,
    runId:runId??`finlab-market:${twDate}`,force}, 'finlab_market',
    guard => continueAfterFinLabBackfillWork(env,twDate,force,runId,guard))
}

async function continueAfterFinLabBackfillWork(
  env: Bindings,
  twDate: string,
  force = false,
  runId?: string,
  guard: (phase?: string) => Promise<void> = async () => {},
): Promise<string> {
  const started = Date.now()
  await guard('before_source_readiness')
  const officialMarketSummary = await refreshOfficialMarketSummaryIfMissing(env, twDate, Date.now())
  if (officialMarketSummary?.startsWith('official_market_summary_waiting=')) {
    return waitForOfficialSourceOrCutoff(env, twDate, officialMarketSummary,
      `source waiting; queued official market summary retry for ${twDate}; ${officialMarketSummary}`)
  }
  // board#866: give official restriction feeds one retry chance (subject to #753's 5m backoff)
  // before assertFinLabCanonicalReadinessReady; failure falls through to waitForFinLabCanonicalOrCutoff.
  try {
    await ensureTradingRestrictionsDailyReadiness(env, twDate)
  } catch (e) {
    console.warn(`[FinLab] Official trading restrictions refresh failed before canonical readiness check for ${twDate}; falling back to readiness wait: ${e instanceof Error ? e.message : String(e)}`)
  }
  let canonicalSummary: string
  try {
    canonicalSummary = await assertFinLabCanonicalReadinessReady(env, twDate)
  } catch (e) {
    if (!isFinLabCanonicalReadinessError(e)) throw e
    return waitForFinLabCanonicalOrCutoff(env, twDate, e)
  }
  let bulkSummary: string
  try {
    await guard('before_bulk_fetch')
    bulkSummary = await runBulkFetch(env, force, twDate)
  } catch (e) {
    if (!isBulkPriceSourceNotReady(e)) throw e
    const message = e instanceof Error ? e.message : String(e)
    return waitForOfficialSourceOrCutoff(env, twDate, message,
      `source waiting; queued same-day market data retry for ${twDate}; ${message}`)
  }
  if (bulkSummary.startsWith('source waiting;')) {
    return bulkSummary
  }
  const readiness = await checkEveningChainSourceReadiness(env, twDate)
  if (!readiness.ok) {
    throw new Error(`source readiness not ready after refresh: ${readiness.summary}`)
  }
  await guard('before_market_success')
  await logSchedulerResult(env.KV, 'update', {
    status: 'success',
    summary: `market data update ready for ${twDate}; FinLab primary canonical ready; official market summary ready; TWSE/TPEX supplemental refresh complete; ${canonicalSummary}; ${officialMarketSummary ?? 'official_market_summary=already_ready'}; ${bulkSummary}`,
    duration_ms: Date.now() - started,
    details: readinessDetails(readiness),
    run_id: runId,
    run_date: twDate,
  })
  await guard('before_indicator_queue')
  await runQueueUpdate(env, twDate, force)
  return `${canonicalSummary}; ${officialMarketSummary ?? 'official_market_summary=already_ready'}; TWSE/TPEX supplemental refresh complete; ${bulkSummary}; indicator queue accepted`
}

/**
 * Canonical lanes still missing after the FinLab callback wait (stage 'waiting' keeps its attempt budget)
 * until the contract late_publication cutoff; after it the continuation fails as before. A canonical
 * lane only fills after a FinLab refetch, so one source readiness retry is queued per retry window
 * while no FinLab dispatch is in flight.
 */
async function waitForFinLabCanonicalOrCutoff(env: Bindings, twDate: string, error: unknown): Promise<string> {
  const message = error instanceof Error ? error.message : String(error)
  if (finLabLateRetryCutoffPassed(twDate)) {
    await finLabCanonicalCutoffTerminal(env, twDate, 'cutoff', message)
    throw error
  }
  const claimKey = `source-readiness:canonical-wait:${twDate}`
  const finlabStatus = (await readSchedulerRunLog(env, 'finlab-v4-backfill', twDate))?.status
  const refetchInFlight = finlabStatus === 'triggered' || finlabStatus === 'running'
  if (!refetchInFlight && !await env.KV.get(claimKey)) {
    await env.KV.put(claimKey, new Date().toISOString(), { expirationTtl: SOURCE_READINESS_RETRY_DELAY_SECONDS })
    await scheduleSourceReadinessRetry(env, twDate, 1, message)
  }
  return `source waiting; FinLab canonical lanes waiting for ${twDate} until ${finLabLateRetryCutoffTw()} TW cutoff; ${message}`
}

type FinLabCutoffTerminalKind = 'cutoff' | 'refetch_cap' | 'official_source'

function finLabCanonicalCutoffTerminalKey(kind: FinLabCutoffTerminalKind, twDate: string): string {
  return kind === 'cutoff'
    ? `source-readiness:canonical-cutoff-logged:${twDate}`
    : kind === 'refetch_cap'
      ? `source-readiness:canonical-refetch-cap-logged:${twDate}`
      : `source-readiness:official-cutoff-logged:${twDate}`
}

async function finLabCanonicalCutoffTerminalRecorded(env: Bindings, twDate: string): Promise<boolean> {
  return Boolean(await env.KV.get(finLabCanonicalCutoffTerminalKey('cutoff', twDate))
    || await env.KV.get(finLabCanonicalCutoffTerminalKey('refetch_cap', twDate))
    || await env.KV.get(finLabCanonicalCutoffTerminalKey('official_source', twDate)))
}

const FINLAB_CONTINUATION_CUTOFF_TERMINAL = 'finlab_continuation_cutoff_terminal'

/** The date's single post-cutoff FinLab refetch; once dispatched, the watchdog does not resend it. */
function finLabPostCutoffRefetchKey(twDate: string): string {
  return `finlab:post-cutoff-refetch:${twDate}`
}

/**
 * Inside the stale threshold before the date's TW midnight no later watchdog run can see a pending FinLab
 * refetch go stale, so this run is the date's last chance to close it. Not for dates already past midnight.
 */
function finLabWatchdogFinalWindow(twDate: string, nowMs: number = Date.now()): boolean {
  const untilDayEnd = Date.parse(`${twDate}T00:00:00+08:00`) + 86_400_000 - nowMs
  return untilDayEnd > 0 && untilDayEnd < FINLAB_PENDING_WATCHDOG_STALE_MS
}

/** No watchdog run is left for the date: its final window, or past its midnight (the watchdog runs the new date). */
function finLabNoWatchdogRunLeft(twDate: string, nowMs: number = Date.now()): boolean {
  return Date.parse(`${twDate}T00:00:00+08:00`) + 86_400_000 - nowMs < FINLAB_PENDING_WATCHDOG_STALE_MS
}

/**
 * The post-cutoff refetch started (start heartbeat) but has not completed by the date's last watchdog run
 * while a canonical lane is still missing: the date ends refetch_cap terminal there. Earlier runs leave it
 * alone (a FinLab capture can run 13-25 min, longer than the pending stale threshold). Null otherwise; with the
 * canonical lanes already ready there (completion callback lost) it writes the date's one lost-callback warn.
 */
async function finLabStartedRefetchTerminal(
  env: Bindings, twDate: string, runId: string | null | undefined, callbackReceived = false,
): Promise<string | null> {
  if (!finLabWatchdogFinalWindow(twDate) || !finLabLateRetryCutoffPassed(twDate)
    || !await env.KV.get(finLabPostCutoffRefetchKey(twDate))) return null
  if (!hasFinLabRefreshableMissing(await checkEveningChainSourceReadiness(env, twDate))) {
    if (!callbackReceived && !await finLabCanonicalCutoffTerminalRecorded(env, twDate)) {
      await warnFinLabLostCallbackCanonicalReadyOnce(env, twDate, runId)
    }
    return null
  }
  await finLabCanonicalCutoffTerminal(env, twDate, 'refetch_cap',
    'FinLab started after the cutoff but did not complete by the last watchdog run of the date; no resend')
  return `skipped: FinLab canonical cutoff terminal already recorded for ${twDate}; post-cutoff refetch started but did not complete`
}

/** Sent strictly after cutoff - 5 min (22:55:00 TW itself keeps the resend); a missing timestamp is not. */
function finLabDispatchedInNoResendWindow(twDate: string, timestamp: string | undefined): boolean {
  const sentAt = timestamp ? Date.parse(timestamp) : Number.NaN
  return Number.isFinite(sentAt)
    && sentAt > Date.parse(`${twDate}T${finLabLateRetryCutoffTw()}:00+08:00`) - FINLAB_NO_RESEND_BEFORE_CUTOFF_MS
}

/**
 * The date's last watchdog run finds a FinLab dispatch past the cutoff that never called back while the canonical
 * lanes are ready: the watchdog neither closes nor continues the chain, so it says so once per date (ops warn).
 */
async function warnFinLabLostCallbackCanonicalReadyOnce(env: Bindings, twDate: string, runId: string | null | undefined): Promise<void> {
  const summary = `FinLab run_id=${runId ?? 'unknown'} past the ${finLabLateRetryCutoffTw()} TW cutoff got no callback by the `
    + `last watchdog run of ${twDate} while the canonical lanes are ready; the watchdog neither closes nor continues the chain`
  // Never throws: a KV or ops-log outage must not fail the watchdog run (same as logFinLabLateLaneFailureOnce).
  let dedupError: string | null = null
  const key = `finlab:lost-callback-canonical-ready-warned:${twDate}`
  try {
    if (await env.KV.get(key)) {
      // Already logged: only an operator alert that failed to send is retried (ALERT-CH).
      await sendOperatorAlertOnce(env, key, 'evening-chain', summary, { retryOnly: true })
      return
    }
    await env.KV.put(key, new Date().toISOString(), { expirationTtl: 2 * 86400 })
  } catch (error) {
    dedupError = error instanceof Error ? error.message : String(error)
  }
  const logged = dedupError == null ? summary : `${summary}; dedup unavailable: ${dedupError}`
  console.warn(`[FinLab] ${logged}`)
  try {
    await writeSystemLog(databaseForDataDomain(env, 'ops'), 'warn', 'evening-chain', logged, { run_date: twDate })
  } catch (error) {
    console.warn(`[FinLab] ${logged}; ops log failed: ${error instanceof Error ? error.message : String(error)}`)
  }
  // The chain is stalled with no scheduler error to alert on; only on a claimed key (a KV outage would page every run).
  if (dedupError == null) await sendOperatorAlertOnce(env, key, 'evening-chain', summary, { newEvent: true })
}

/** A FinLab dispatch writes a reservation with a new run_id first; a skip without one is no dispatch. */
function finLabRunIdAdvanced(before: string | undefined, after: string | undefined): boolean {
  return Boolean(after) && after !== before
}

/**
 * Official market summary or TWSE/TPEX prices still missing: wait (one deduplicated readiness retry per
 * retry window) until the contract cutoff, then end the date terminal instead of rerunning every 120 s.
 */
async function waitForOfficialSourceOrCutoff(env: Bindings, twDate: string, message: string, waiting: string): Promise<string> {
  if (finLabLateRetryCutoffPassed(twDate)) {
    await finLabCanonicalCutoffTerminal(env, twDate, 'official_source', message)
    throw new Error(`${FINLAB_CONTINUATION_CUTOFF_TERMINAL}: ${message}`)
  }
  const claimKey = `source-readiness:official-wait:${twDate}`
  if (!await env.KV.get(claimKey)) {
    await env.KV.put(claimKey, new Date().toISOString(), { expirationTtl: SOURCE_READINESS_RETRY_DELAY_SECONDS })
    await scheduleSourceReadinessRetry(env, twDate, 1, message)
  }
  return waiting
}

function isFinLabContinuationCutoffTerminal(error: unknown): boolean {
  return error instanceof Error && error.message.startsWith(`${FINLAB_CONTINUATION_CUTOFF_TERMINAL}:`)
}

/**
 * Past the cutoff the date ends in a terminal state instead of more readiness retries and FinLab refetches.
 * The system log is written once per date and reason; the chain logs are rewritten so the last state is the error.
 */
async function finLabCanonicalCutoffTerminal(
  env: Bindings, twDate: string, kind: FinLabCutoffTerminalKind, detail: string,
): Promise<string> {
  const summary = kind === 'cutoff'
    ? `FinLab canonical lanes not ready by ${finLabLateRetryCutoffTw()} TW cutoff for ${twDate}; ${detail}`
    : kind === 'refetch_cap'
      ? `FinLab canonical lanes still not ready after the post-cutoff refetch for ${twDate}; no further refetch; ${detail}`
      : `official market source not published by ${finLabLateRetryCutoffTw()} TW cutoff for ${twDate}; ${detail}`
  const loggedKey = finLabCanonicalCutoffTerminalKey(kind, twDate)
  if (!await env.KV.get(loggedKey)) {
    await env.KV.put(loggedKey, new Date().toISOString(), { expirationTtl: 2 * 86400 })
    await writeSystemLog(databaseForDataDomain(env, 'ops'), 'error', 'evening-chain', summary, { run_date: twDate })
  }
  await logSchedulerResult(env.KV, 'evening-chain', { status: 'error', summary, duration_ms: 0, run_date: twDate })
  await logSchedulerResult(env.KV, 'update', {
    status: 'blocked', summary: `status=blocked blocked_by=finlab-v4-backfill executed=false; ${summary}`,
    duration_ms: 0, run_date: twDate,
  })
  console.warn(`[FinLab] ${summary}`)
  return summary
}

/**
 * C28-25: a terminal late-lane failure (cutoff, or a definite resend failure) writes one ops error and one
 * console.warn per date and reason. The key is claimed before the write so a failing insert is not retried
 * every tick. When the KV claim itself fails the row is still written, marked dedup unavailable (so a KV
 * outage logs once per call until KV recovers). Never throws.
 */
async function logFinLabLateLaneFailureOnce(
  env: Bindings, twDate: string, kind: 'cutoff' | 'resend_failed', summary: string, runId: string,
  source: 'late_lane' | 'transient' | 'rescue' = 'late_lane',
): Promise<void> {
  let dedupError: string | null = null
  try {
    const loggedKey = `finlab:${source === 'late_lane' ? 'late-lane' : source}-${kind}-logged:${twDate}`
    if (await env.KV.get(loggedKey)) return
    await env.KV.put(loggedKey, new Date().toISOString(), { expirationTtl: 2 * 86400 })
  } catch (error) {
    dedupError = error instanceof Error ? error.message : String(error)
  }
  const logged = dedupError == null ? summary : `${summary}; dedup unavailable: ${dedupError}`
  console.warn(`[FinLab] ${logged}`)
  try {
    await writeSystemLog(databaseForDataDomain(env, 'ops'), 'error', 'evening-chain', logged, {
      run_date: twDate, run_id: runId, reason: `${source}_${kind}`,
      ...(dedupError == null ? {} : { dedup_unavailable: dedupError }),
    })
  } catch (error) {
    console.warn(`[FinLab] ${logged}; ops log failed: ${error instanceof Error ? error.message : String(error)}`)
  }
}

export async function runMarketCloseRefresh(env: Bindings, force = false, runDate?: string): Promise<string> {
  const twDate = resolveUpdateDate(runDate)
  const lockKey = `cron:market-close-refresh:${twDate}`
  if (!force && await env.KV.get(lockKey)) {
    const stats = await loadMarketDataReadinessStats(env, twDate)
    return `SKIP: market-close-refresh already ran for ${twDate}; price=${stats.priceRowsOnLatest} latest=${stats.priceLatestDate ?? 'none'}`
  }

  const started = Date.now()
  const parts: string[] = []
  // Observability: pre-create today's daily_readiness chain rows (trading days only) and trim
  // retention. Never throws; the receipt is only a summary field.
  {
    const { precreateDailyReadinessChainForDate } = await import('./opsChainStageState')
    parts.push(await precreateDailyReadinessChainForDate(env, twDate))
  }
  let sourceWaiting = false
  const supplementalMode = officialSupplementalFetchMode(env)
  const shouldFetchOfficialPrices = supplementalMode !== 'disabled'

  if (shouldFetchOfficialPrices) {
    try {
      const { bulkFetchAndStorePrices } = await import('./twseApi')
      const controllerUrl = env.ML_CONTROLLER_URL ?? env.SHIOAJI_PROXY_URL
      const priceCount = await bulkFetchAndStorePrices(
        databaseForDataDomain(env, 'market'),
        databaseForDataDomain(env, 'core'),
        twDate,
        controllerUrl,
        env.ML_CONTROLLER_SECRET,
      )
      parts.push(`official_prices=${priceCount}`)
    } catch (e) {
      sourceWaiting = true
      parts.push(`official_prices_waiting=${e instanceof Error ? e.message : String(e)}`)
    }
  } else {
    sourceWaiting = true
    parts.push('official_prices=disabled')
  }

  try {
    await fetchWave2Data(env, twDate, { finLabMirror: false })
    parts.push('wave2=attempted')
  } catch (e) {
    parts.push(`wave2_warn=${e instanceof Error ? e.message : String(e)}`)
  }

  try {
    const { fetchTaifexDayClose, fetchTaifexNightClose } = await import('./twseApi')
    const [dayClose, nightClose] = await Promise.all([
      fetchTaifexDayClose(),
      fetchTaifexNightClose(env.ML_CONTROLLER_URL, env.ML_CONTROLLER_SECRET),
    ])
    if (dayClose) {
      await env.KV.put(`market:taifex_day_close:${twDate}`, JSON.stringify(dayClose), { expirationTtl: 2 * 86400 })
      parts.push(`taifex_day=${dayClose.lastPrice}`)
    } else {
      parts.push('taifex_day=missing')
    }
    if (nightClose) {
      await env.KV.put(`market:taifex_night_close:${twDate}`, JSON.stringify(nightClose), { expirationTtl: 2 * 86400 })
      parts.push(`taifex_night=${nightClose.lastPrice}`)
    } else {
      parts.push('taifex_night=missing')
    }
  } catch (e) {
    parts.push(`taifex_warn=${e instanceof Error ? e.message : String(e)}`)
  }

  try {
    const { refreshOpenPositionPostClosePriceCache } = await import('./paperIntradayPriceCache')
    const result = await refreshOpenPositionPostClosePriceCache(env, { tradeDate: twDate })
    parts.push(result.summary)
  } catch (e) {
    parts.push(`post_close_price_warn=${e instanceof Error ? e.message : String(e)}`)
  }

  const stats = await loadMarketDataReadinessStats(env, twDate)
  const priceReady =
    stats.priceLatestDate === twDate &&
    stats.priceRowsOnLatest >= 1000 &&
    Number(stats.priceTwseRowsOnLatest ?? 0) >= 900 &&
    Number(stats.priceOtcRowsOnLatest ?? 0) >= 700
  const status = priceReady && !sourceWaiting ? 'success' : 'error'
  const summary = [
    status === 'error' ? 'error: market-close refresh incomplete; attempt finished; retry required' : 'market-close refresh complete',
    `date=${twDate}`,
    `price_latest=${stats.priceLatestDate ?? 'none'}`,
    `price_rows=${stats.priceRowsOnLatest}`,
    ...parts,
  ].join('; ')

  await logSchedulerResult(env.KV, 'market-close-refresh', {
    status,
    summary,
    duration_ms: Date.now() - started,
    run_date: twDate,
  })
  if (status === 'success') await env.KV.put(lockKey, '1', { expirationTtl: 86400 })
  if(status==='error') throw new Error(summary)
  return summary
}

export async function runDailyUpdate(env: Bindings, force = false, runDate?: string): Promise<string> {
  try {
    return await runDailyUpdateWork(env, force, runDate)
  } catch (error) {
    // The continuation already ended the date at the cutoff (terminal logs written); report it, don't throw.
    if (isFinLabContinuationCutoffTerminal(error)) return `failed: ${(error as Error).message}`
    throw error
  }
}

async function runDailyUpdateWork(env: Bindings, force = false, runDate?: string): Promise<string> {
  const twDate = resolveUpdateDate(runDate)
  if (runDate && isHistoricalReplayDate(twDate)) {
    const lineageBoundary = await historicalLearningLineageDecision(databaseForDataDomain(env, 'market'), env.KV, 'evening-chain', twDate)
    if (!lineageBoundary.allowed) throw new Error(historicalLearningLineageBlockedMessage(lineageBoundary))
  }
  if (!force && await hasEveningChainSucceeded(env, twDate)) {
    return `full evening chain already succeeded for ${twDate}; evening-chain root suppressed`
  }
  const inFlight = force ? null : await eveningChainInFlightStatus(env, twDate)
  // Keep the late-lane waiting record: the watchdog owns that run until the cutoff. Like any in-flight
  // suppression the summary stays non-terminal ('running') so a scheduler root ticket is not closed as skipped.
  if (inFlight === 'waiting') return `running: full evening chain awaiting FinLab late lane for ${twDate}; evening-chain root suppressed ${FINLAB_LATE_LANE_WATCHDOG_OWNER}`
  if (inFlight) {
    const summary = `running: full evening chain already in flight for ${twDate}; evening-chain root suppressed`
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'running',
      summary,
      duration_ms: 0,
      run_date: twDate,
    })
    return summary
  }
  if (force && runDate && isHistoricalReplayDate(twDate)) {
    try {
      const canonicalSummary = await assertFinLabCanonicalReadinessReady(env, twDate)
      await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
        status: 'skipped',
        summary: `historical replay canonical already ready; skipped duplicate FinLab backfill; ${canonicalSummary}`,
        duration_ms: 0,
        run_date: twDate,
      })
      await rearmFinLabMarketCompletion(env, twDate, `historical-replay-${twDate}`, force)
      const continuation = await continueAfterFinLabBackfill(env, twDate, force, `historical-replay-${twDate}`)
      return `triggered evening-chain: historical replay skipped FinLab backfill; ${continuation}`
    } catch (e) {
      if (!isFinLabCanonicalReadinessError(e)) throw e
    }
  }
  const fallbackReadiness = await checkEveningChainSourceReadiness(env, twDate)
  // Serving tables and the official market summary are written by the continuation itself
  // (runBulkFetch mirror, official summary refresh), so a ready FinLab canonical hands off to it.
  if (fallbackReadiness.ok || !hasFinLabRefreshableMissing(fallbackReadiness)) {
    const stageStatus = await rearmFinLabMarketCompletion(env, twDate, `evening-ready-${twDate}`, force)
    // A completed continuation is not rerun; serving tables still missing after it need a look.
    if (!fallbackReadiness.ok && stageStatus === 'success') {
      const summary = `running: evening-chain root found finlab_market already complete but source readiness still waiting; ${fallbackReadiness.summary}`
      await writeSystemLog(databaseForDataDomain(env, 'ops'), 'warn', 'evening-chain', summary, { run_date: twDate })
      console.warn(`[FinLab] ${summary}`)
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'running', summary, duration_ms: 0, details: readinessDetails(fallbackReadiness), run_date: twDate,
      })
      return summary
    }
    const continuation = await continueAfterFinLabBackfill(env, twDate, force, `evening-ready-${twDate}`)
    const { formatEveningMarketDrainRunwayNote } = await import('./storageCapacityTradingRunway')
    const marketDrainNote = await formatEveningMarketDrainRunwayNote(env, twDate)
    return `triggered evening-chain: ${fallbackReadiness.ok ? 'source readiness already ready' : 'FinLab canonical ready'} for ${twDate}; ${continuation}${marketDrainNote}`
  }
  const finlabLog = await readSchedulerRunLog(env, 'finlab-v4-backfill', twDate)
  if (!force && isFinLabQuotaLimitLog(finlabLog)) {
    const summary = `running: evening-chain root skipped FinLab data.get refetch; quota_exhausted_no_refetch=${finlabLog?.summary ?? finlabLog?.error ?? 'quota limit'}; ${fallbackReadiness.summary}`
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'running',
      summary,
      duration_ms: 0,
      details: readinessDetails(fallbackReadiness),
      run_date: twDate,
    })
    return summary
  }
  const fullCapture = finLabRequiresFullCapture(`${finlabLog?.summary ?? ''} ${finlabLog?.error ?? ''}`)
  if (fullCapture && !await claimFinLabFullCapture(env, twDate)) {
    return finLabFullCaptureExhausted(env, twDate, finlabLog?.run_id ?? schedulerSummaryField(finlabLog, 'run_id') ?? 'unknown')
  }
  const refreshScope = fullCapture ? emptyFinLabRetryScope({}, []) : await finLabRetryScopeForReadiness(env, twDate, fallbackReadiness, {
    allowFetchedLaneRefetch: force,
  })
  if (!fullCapture && !refreshScope.lanes) {
    const summary = `running: evening-chain root skipped FinLab data.get refetch; canonical_apply_pending_no_refetch${finLabRetryScopeSuffix(refreshScope)}; ${fallbackReadiness.summary}`
    await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
      status: 'skipped',
      summary: `evening-chain root skipped FinLab data.get refetch; canonical_apply_pending_no_refetch${finLabRetryScopeSuffix(refreshScope)}`,
      duration_ms: 0,
      details: [...readinessDetails(fallbackReadiness), ...finLabRetryScopeDetails(refreshScope)],
      run_date: twDate,
    })
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'running',
      summary,
      duration_ms: 0,
      details: [...readinessDetails(fallbackReadiness), ...finLabRetryScopeDetails(refreshScope)],
      run_date: twDate,
    })
    return summary
  }
  const { summary: dispatchSummary, startObserved, runId: reservedRunId } = await dispatchEveningFinLabRefresh(env, twDate, force, fullCapture
    ? { reuseSuccessfulArtifacts: false }
    : {
        lanes: refreshScope.lanes,
        canonicalDatasets: refreshScope.canonicalDatasets,
        keyScopeJson: refreshScope.keyScopeJson,
        reuseSuccessfulArtifacts: finLabArtifactReuseEnabled(env) && Boolean(refreshScope.keyScopeJson),
      }, fullCapture ? ' full_capture_retry=1' : '').catch(async (error) => {
    if (fullCapture) await env.KV.delete(finLabFullCaptureKey(twDate))
    throw error
  })
  const finlabSummary = fullCapture ? `${dispatchSummary} full_capture_retry=1` : dispatchSummary
  const finlabStatus = classifySchedulerSummary(finlabSummary)
  // A refused reply carries no run_id; the reservation's still identifies this dispatch.
  const finlabRunId = schedulerSummaryField({ summary: finlabSummary }, 'run_id') ?? reservedRunId
  // A start heartbeat that arrived while the request timed out is newer than this outcome.
  if (!startObserved) {
    await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
      status: finlabStatus,
      summary: `${finlabSummary}${finLabRetryScopeSuffix(refreshScope)}`,
      duration_ms: 0,
      details: [...readinessDetails(fallbackReadiness), ...finLabRetryScopeDetails(refreshScope)],
      run_id: finlabRunId,
      run_date: twDate,
    })
  }
  if (finlabStatus !== 'triggered' && finlabStatus !== 'success') {
    // A refused dispatch never ran the full capture, so it does not use up the date's one.
    if (fullCapture) await env.KV.delete(finLabFullCaptureKey(twDate))
    throw new Error(`FinLab primary backfill did not start: ${finlabSummary}`)
  }
  const { formatEveningMarketDrainRunwayNote } = await import('./storageCapacityTradingRunway')
  const marketDrainNote = await formatEveningMarketDrainRunwayNote(env, twDate)
  if (finlabStatus === 'success') {
    const continuation = await continueAfterFinLabBackfill(env, twDate, force)
    return `triggered evening-chain: ${continuation}${marketDrainNote}`
  }
  const summary = `FinLab canonical refresh triggered for ${twDate}; waiting for finlab-v4-backfill callback before TWSE/TPEX supplemental refresh + indicator queue${marketDrainNote}`
  await logSchedulerResult(env.KV, 'update', {
    status: 'triggered',
    summary,
    duration_ms: 0,
    run_date: twDate,
  })
  await logSchedulerResult(env.KV, 'evening-chain', {
    status: 'triggered',
    summary,
    duration_ms: 0,
    run_date: twDate,
  })
  return `triggered evening-chain: ${finlabSummary}; awaiting FinLab canonical callback${marketDrainNote}`
}

// The controller spawn is not idempotent and a timeout cannot tell whether it ran.
// Reserve first so Modal's start heartbeat or the pending watchdog settles it.
export async function dispatchEveningFinLabRefresh(
  env: Bindings,
  twDate: string,
  force: boolean,
  scope: { lanes?: string, canonicalDatasets?: string, keyScopeJson?: string, reuseSuccessfulArtifacts: boolean },
  reservationNote = '',
): Promise<{ summary: string, startObserved: boolean, runId: string }> {
  const runId = buildFinLabDailyRunId(twDate)
  await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
    status: 'triggered',
    summary: `triggered FinLab dispatch reservation run_id=${runId} function_call_id=unknown dispatch_attempt=1${reservationNote}`,
    duration_ms: 0,
    run_id: runId,
    run_date: twDate,
  })
  try {
    const summary = String(await runFinLabV4Backfill(env, twDate, force, {
      continueEveningChain: true,
      dailySourceRefresh: true,
      callbackMode: 'evening_chain',
      ...scope,
      runId,
    }))
    return { summary, runId, startObserved: await finLabTriggeredOutcomeSuperseded(env, twDate, runId, summary) }
  } catch (error) {
    if (!isFinLabDispatchTransportError(error)) {
      // A deterministic failure must not leave a reservation for the watchdog to resend.
      await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
        status: 'error',
        summary: `failed: FinLab dispatch run_id=${runId}: ${error instanceof Error ? error.message : String(error)}`,
        duration_ms: 0,
        run_id: runId,
        run_date: twDate,
      })
      throw error
    }
    return {
      runId,
      summary: `triggered finlab-v4-backfill dispatch_unconfirmed run_id=${runId} function_call_id=unknown dispatch_attempt=1 error=${(error as Error).name}`,
      startObserved: await finLabStartObserved(env, twDate, runId, 1),
    }
  }
}

async function finLabStartObserved(env: Bindings, twDate: string, runId: string, attempt: unknown): Promise<boolean> {
  const current = await readSchedulerRunLog(env, 'finlab-v4-backfill', twDate)
  // A started head only covers this outcome when it is for the same or a newer attempt: a late start
  // of an older, superseded attempt must not hide a newer dispatch that never started.
  const head = resolveFinLabDispatchFence({ activeRunId: current?.run_id, activeSummary: current?.summary,
    incomingRunId: runId, incomingAttempt: attempt })
  if (current?.run_id === runId && (current.status === 'running' || current.status === 'success')
    && head.activeAttempt >= head.incomingAttempt) return true
  return Boolean(await env.KV.get(finLabStartMarkerKey(twDate, runId, attempt)))
}

/** R33-NEW-32: any `triggered` dispatch outcome (not only dispatch_unconfirmed) is older than a start
 * heartbeat that already arrived for that run and attempt, so it must not be written over it. */
async function finLabTriggeredOutcomeSuperseded(env: Bindings, twDate: string, runId: string, summary: string): Promise<boolean> {
  if (classifySchedulerSummary(summary) !== 'triggered') return false
  const attempt = summary.match(/(?:^|\s)dispatch_attempt=([^\s;]+)/)?.[1] ?? 1
  return finLabStartObserved(env, twDate, runId, attempt)
}

/**
 * R8-a: an unconfirmed (HTML 5xx) dispatch whose start heartbeat already arrived must not overwrite it.
 * Used by the manual trigger route, which logs the dispatch outcome generically.
 */
export async function finLabDispatchSupersededByStart(env: Bindings, runDate: string | undefined, summary: string): Promise<boolean> {
  const runId = summary.match(/(?:^|\s)run_id=([^\s;]+)/)?.[1]
  return Boolean(runId) && await finLabTriggeredOutcomeSuperseded(env, resolveUpdateDate(runDate), runId!, summary)
}

export async function runFinLabBackfillWatchdog(env: Bindings, runDate?: string): Promise<string> {
  const twDate = resolveUpdateDate(runDate)
  // Recover lost sends/expired consumers even when the market/root already finished.
  await dispatchFinLabCompletion(env, twDate)
  if (await hasEveningChainSucceeded(env, twDate)) {
    return `skipped: evening-chain already succeeded for ${twDate}`
  }

  const finlabLog = await readSchedulerRunLog(env, 'finlab-v4-backfill', twDate)
  if (finlabLog?.status === 'running') {
    // The completion handler also writes `running` once the callback came back and only a serving gap remains.
    return await finLabStartedRefetchTerminal(env, twDate, finlabLog.run_id ?? schedulerSummaryField(finlabLog, 'run_id'),
      /^FinLab callback completed\b/.test(finlabLog.summary ?? ''))
      ?? `skipped: FinLab start heartbeat received for ${twDate}`
  }
  // R33-NEW-32: a dispatcher in another colo may have written `triggered` over the start heartbeat.
  const pendingRunId = finlabLog?.status === 'triggered' ? finlabLog.run_id ?? schedulerSummaryField(finlabLog, 'run_id') : null
  if (pendingRunId && await env.KV.get(finLabStartMarkerKey(twDate, pendingRunId,
    schedulerSummaryField(finlabLog!, 'dispatch_attempt') ?? 1))) {
    return await finLabStartedRefetchTerminal(env, twDate, pendingRunId)
      ?? `skipped: FinLab start heartbeat received for ${twDate} (start marker run_id=${pendingRunId})`
  }
  if (finlabLog?.status === 'success') {
    const updateLog = await readSchedulerRunLog(env, 'update', twDate)
    if (updateLog?.status === 'success') {
      return `skipped: FinLab canonical handoff already completed market update for ${twDate}`
    }
    if (updateLog?.status === 'running' || updateLog?.status === 'triggered') {
      return `status=pending FinLab canonical handoff already progressing market update for ${twDate}`
    }
    // The continuation already ended the date at the cutoff; rerunning it would only fail again.
    if (finLabLateRetryCutoffPassed(twDate) && await finLabCanonicalCutoffTerminalRecorded(env, twDate)) {
      return `skipped: FinLab canonical cutoff terminal already recorded for ${twDate}`
    }

    const handoffTimestamp = updateLog?.timestamp ?? finlabLog.timestamp
    const handoffAt = handoffTimestamp ? Date.parse(handoffTimestamp) : Number.NaN
    const handoffAgeMs = Number.isFinite(handoffAt) ? Date.now() - handoffAt : Number.POSITIVE_INFINITY
    if (handoffAgeMs < FINLAB_POST_CANONICAL_WATCHDOG_STALE_MS) {
      return `skipped: FinLab canonical handoff age=${Math.max(0, Math.floor(handoffAgeMs / 1000))}s below watchdog threshold`
    }

    const runId = updateLog?.run_id ?? finlabLog.run_id ?? schedulerSummaryField(finlabLog, 'run_id')
    if (!runId) throw new Error(`FinLab post-canonical watchdog cannot recover ${twDate}: run_id missing`)
    const retryKey = `finlab:post-canonical-watchdog:${twDate}:${runId}`
    if (await env.KV.get(retryKey)) {
      return `skipped: FinLab post-canonical watchdog already claimed run_id=${runId}`
    }
    await env.KV.put(retryKey, new Date().toISOString(), { expirationTtl: 3600 })
    try {
      const summary = await continueAfterFinLabBackfill(env, twDate, false, runId)
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'running',
        summary: `FinLab post-canonical watchdog recovered market continuation for ${twDate}; ${summary}`,
        duration_ms: Number.isFinite(handoffAgeMs) ? Math.max(0, handoffAgeMs) : 0,
        run_id: runId,
        run_date: twDate,
        supersedePrevious: true,
      })
      return `status=triggered FinLab post-canonical watchdog resumed market continuation for ${twDate}; ${summary}`
    } catch (error) {
      if (isFinLabContinuationCutoffTerminal(error)) return `failed: ${(error as Error).message}`
      await env.KV.delete(retryKey)
      throw error
    }
  }
  const retriablePartialFailure = finlabLog?.status === 'error' && (
    /partial_failed/i.test(finlabLog.summary ?? '') ||
    /source_key_blockers/i.test(finlabLog.summary ?? '') ||
    /required_wide_field_incomplete/i.test(finlabLog.summary ?? '') ||
    /materializer_(?:blocked|failed)/i.test(finlabLog.summary ?? '')
  )
  // Late-published fields (contract late_publication) are retried until the cutoff, not by attempt count.
  // A late-lane retry still pending (dispatch_unconfirmed or no callback) keeps that class via its marker.
  const fullCapture = retriablePartialFailure && finLabRequiresFullCapture(`${finlabLog.summary ?? ''} ${finlabLog.error ?? ''}`)
  // A full capture still pending (dispatch_unconfirmed or no callback) is resent as a full capture.
  const fullCapturePending = finlabLog?.status === 'triggered'
    && /(?:^|\s)full_capture_retry=1(?:$|[\s;])/.test(finlabLog.summary ?? '')
  const lateLaneNotReady = finlabLog?.status === 'error' && !retriablePartialFailure
    && classifyFinLabLateLaneNotReady(`${finlabLog.summary ?? ''} ${finlabLog.error ?? ''}`)
  // A capture that died on a transport failure is sent again at once as a full capture, once per date and only
  // before the cutoff. Its own claim leaves the composition-driven full capture available.
  const transientFailure = finlabLog?.status === 'error' && !retriablePartialFailure && !lateLaneNotReady
    && classifyFinLabTransientFailure(`${finlabLog.summary ?? ''} ${finlabLog.error ?? ''}`)
    // At the attempt cap the callback's own error stays the record instead of becoming "watchdog exhausted".
    && Number.parseInt(schedulerSummaryField(finlabLog, 'dispatch_attempt') ?? '1', 10) < FINLAB_PENDING_WATCHDOG_MAX_ATTEMPTS
    && !finLabLateRetryCutoffPassed(twDate) && !(await env.KV.get(finLabTransientRetryKey(twDate)))
  const fullCaptureDispatch = fullCapture || fullCapturePending || transientFailure
  const lateLaneRetryPending = finlabLog?.status === 'triggered'
    && /(?:^|\s)late_lane_retry=1(?:$|[\s;])/.test(finlabLog.summary ?? '')
  const lateLane = lateLaneNotReady || lateLaneRetryPending
  const retriableFailure = retriablePartialFailure || lateLaneNotReady || transientFailure
  // Past the cutoff the watchdog sends no FinLab (late lanes keep their own cutoff path) for a date closed at
  // the cutoff, a date whose one post-cutoff refetch is out, or a dispatch sent after 22:55 TW still pending
  // without a callback (one sent at or before 22:55 keeps its rescue resend).
  // A FinLab that failed or never called back is written back as terminal: refetch_cap only when the
  // post-cutoff refetch went out, otherwise the cutoff terminal.
  const cutoffPassed = finLabLateRetryCutoffPassed(twDate)
  const refetchOut = cutoffPassed && Boolean(await env.KV.get(finLabPostCutoffRefetchKey(twDate)))
  const terminalRecorded = cutoffPassed && await finLabCanonicalCutoffTerminalRecorded(env, twDate)
  // Only a canonical terminal (cutoff or refetch_cap) already says the canonical lanes were missing.
  const canonicalClosed = terminalRecorded && Boolean(await env.KV.get(finLabCanonicalCutoffTerminalKey('cutoff', twDate))
    || await env.KV.get(finLabCanonicalCutoffTerminalKey('refetch_cap', twDate)))
  // Also no resend (none is left to rescue) once its attempts are spent or no watchdog run of the date is left.
  const noResendPending = finlabLog?.status === 'triggered' && (finLabDispatchedInNoResendWindow(twDate, finlabLog.timestamp)
    || finLabNoWatchdogRunLeft(twDate)
    || Number.parseInt(schedulerSummaryField(finlabLog, 'dispatch_attempt') ?? '1', 10) >= FINLAB_PENDING_WATCHDOG_MAX_ATTEMPTS)
  if (!lateLane && cutoffPassed && (terminalRecorded || refetchOut || noResendPending)) {
    const pendingAt = finlabLog?.timestamp ? Date.parse(finlabLog.timestamp) : Number.NaN
    const pendingAged = !Number.isFinite(pendingAt) || Date.now() - pendingAt >= FINLAB_PENDING_WATCHDOG_STALE_MS
    // The date's last watchdog run closes a dispatch still pending, even before it is stale.
    const lastRun = finLabWatchdogFinalWindow(twDate)
    const pendingStale = finlabLog?.status === 'triggered' && (pendingAged || lastRun)
    const closes = finlabLog?.status === 'error' || pendingStale
    // Without a canonical terminal the date is only closed while a FinLab canonical lane is still missing: a lost
    // callback whose data already landed (readiness moved on) must not overwrite the chain with a terminal.
    if (!canonicalClosed && closes && !hasFinLabRefreshableMissing(await checkEveningChainSourceReadiness(env, twDate))) {
      // An official-source terminal already closed the chain (error, blocked): nothing is left stuck to warn about.
      if (lastRun && finlabLog?.status === 'triggered' && !terminalRecorded) {
        await warnFinLabLostCallbackCanonicalReadyOnce(env, twDate, finlabLog.run_id ?? schedulerSummaryField(finlabLog, 'run_id'))
      }
      return `skipped: FinLab ${finlabLog?.status ?? 'unlogged'} past the ${finLabLateRetryCutoffTw()} TW cutoff for ${twDate}`
        + '; canonical lanes ready; no post-cutoff resend'
    }
    if (!canonicalClosed && !closes) {
      return `skipped: FinLab ${finlabLog?.status ?? 'unlogged'} past the ${finLabLateRetryCutoffTw()} TW cutoff for ${twDate}; no post-cutoff resend`
    }
    if (closes) {
      const outcome = finlabLog?.status === 'error' ? 'failed' : 'got no callback'
      const lastRunNote = finlabLog?.status !== 'error' && !pendingAged ? ' (last watchdog run of the date)' : ''
      await finLabCanonicalCutoffTerminal(env, twDate, refetchOut ? 'refetch_cap' : 'cutoff', refetchOut
        ? `FinLab ${outcome} after the cutoff${lastRunNote}; no resend`
        : `FinLab ${outcome}${lastRunNote}; no post-cutoff readiness refetch was sent; no resend`)
    }
    return `skipped: FinLab canonical cutoff terminal already recorded for ${twDate}; no post-cutoff resend`
  }
  if ((finlabLog?.status !== 'triggered' && !retriableFailure) || !finlabLog.timestamp) {
    return `skipped: no pending FinLab trigger for ${twDate}`
  }
  const lateLaneCutoffFailure = async (): Promise<string> => {
    const runId = finlabLog.run_id ?? schedulerSummaryField(finlabLog, 'run_id') ?? 'unknown'
    const attempts = schedulerSummaryField(finlabLog, 'dispatch_attempt') ?? '1'
    const summary = `failed: FinLab late lane not published by ${finLabLateRetryCutoffTw()} TW cutoff `
      + `fields=${finLabLatePublicationFields().join(',')} dispatch_attempt=${attempts} run_id=${runId}`
    const failedAt = Date.parse(finlabLog.timestamp!)
    const durationMs = Number.isFinite(failedAt) ? Math.max(0, Date.now() - failedAt) : 0
    for (const task of ['finlab-v4-backfill', 'evening-chain']) {
      await logSchedulerResult(env.KV, task, {
        status: 'error', summary, duration_ms: durationMs, run_id: runId, run_date: twDate,
      })
    }
    // Same terminal state as a failed FinLab callback.
    await logSchedulerResult(env.KV, 'update', {
      status: 'blocked', summary: `status=blocked blocked_by=finlab-v4-backfill executed=false; ${summary}`,
      duration_ms: durationMs, run_id: runId, run_date: twDate,
    })
    await logFinLabLateLaneFailureOnce(env, twDate, 'cutoff', summary, runId)
    return summary
  }
  // From the cutoff no new attempt is sent; an attempt sent before it may still call back.
  if (lateLaneNotReady && finLabLateRetryCutoffPassed(twDate)) return lateLaneCutoffFailure()

  const triggeredAt = Date.parse(finlabLog.timestamp)
  const ageMs = Number.isFinite(triggeredAt) ? Date.now() - triggeredAt : Number.POSITIVE_INFINITY
  if (ageMs < (transientFailure ? FINLAB_TRANSIENT_RESEND_MIN_AGE_MS : FINLAB_PENDING_WATCHDOG_STALE_MS)) {
    return `skipped: FinLab ${lateLaneNotReady ? 'late lane not ready' : retriablePartialFailure ? 'partial failure' : transientFailure ? 'transient failure' : 'trigger'} age=${Math.max(0, Math.floor(ageMs / 1000))}s below watchdog threshold`
  }
  if (lateLaneRetryPending && finLabLateRetryCutoffPassed(twDate)) return lateLaneCutoffFailure()

  const runId = finlabLog.run_id ?? schedulerSummaryField(finlabLog, 'run_id')
  const functionCallId = finLabSupersedeCallId(finlabLog)
  const previousAttempt = Number.parseInt(schedulerSummaryField(finlabLog, 'dispatch_attempt') ?? '1', 10)
  if (!runId) throw new Error(`FinLab watchdog cannot recover ${twDate}: pending run_id missing`)
  // The controller rejects dispatch_attempt above its protocol limit, so a late lane stops resending
  // there and waits for the cutoff (or a callback from the last attempt) to settle the chain.
  if (lateLane && previousAttempt >= FINLAB_DISPATCH_ATTEMPT_MAX) {
    return `skipped: FinLab late lane at dispatch attempt limit dispatch_attempt=${previousAttempt}; `
      + `awaiting ${finLabLateRetryCutoffTw()} TW cutoff run_id=${runId}`
  }
  if (!lateLane && previousAttempt >= FINLAB_PENDING_WATCHDOG_MAX_ATTEMPTS) {
    const summary = `failed: FinLab pending watchdog exhausted run_id=${runId} dispatch_attempt=${previousAttempt}`
    await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
      status: 'error', summary, duration_ms: ageMs, run_id: runId, run_date: twDate,
    }, env as any)
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'error', summary, duration_ms: ageMs, run_id: runId, run_date: twDate,
    }, env as any)
    return summary
  }

  // One full capture per date: the same composition reason after it is terminal, not another resend.
  if (fullCapture && await env.KV.get(finLabFullCaptureKey(twDate))) return finLabFullCaptureExhausted(env, twDate, runId, previousAttempt)

  const nextAttempt = previousAttempt + 1
  const retryKey = `finlab:pending-watchdog:${twDate}:${runId}:${nextAttempt}`
  if (await env.KV.get(retryKey)) {
    return `skipped: FinLab watchdog retry already claimed run_id=${runId} dispatch_attempt=${nextAttempt}`
  }
  await env.KV.put(retryKey, new Date().toISOString(), { expirationTtl: 3600 })
  if (fullCapture) await claimFinLabFullCapture(env, twDate)
  if (transientFailure) await env.KV.put(finLabTransientRetryKey(twDate), new Date().toISOString(), { expirationTtl: 2 * 86400 })

  try {
    // Scope first: a run with nothing to refetch leaves the pending record and its attempt number as they are.
    const refreshScope = fullCaptureDispatch ? emptyFinLabRetryScope({}, []) : await finLabRetryScopeForReadiness(env, twDate,
      await checkEveningChainSourceReadiness(env, twDate), { allowFetchedLaneRefetch: retriablePartialFailure || lateLane })
    if (!fullCaptureDispatch && !refreshScope.lanes) {
      await env.KV.delete(retryKey)
      return `skipped: FinLab watchdog found no source keys eligible for refetch${finLabRetryScopeSuffix(refreshScope)}`
    }
    // A callback or start heartbeat that landed during the readiness reads is newer than this resend.
    const head = await readSchedulerRunLog(env, 'finlab-v4-backfill', twDate)
    if (head?.status !== finlabLog.status || head?.timestamp !== finlabLog.timestamp) {
      await env.KV.delete(retryKey)
      if (fullCapture) await env.KV.delete(finLabFullCaptureKey(twDate))
      if (transientFailure) await env.KV.delete(finLabTransientRetryKey(twDate))
      return `skipped: FinLab record changed during the watchdog readiness check run_id=${runId} status=${head?.status ?? 'missing'}`
    }
    // Reserve the attempt before cancellation/spawn so a late callback from the
    // superseded call cannot overwrite the active dispatch while HTTP is in flight.
    await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
      status: 'triggered',
      summary: `triggered FinLab watchdog dispatch reservation run_id=${runId} function_call_id=${functionCallId ?? 'unknown'} dispatch_attempt=${nextAttempt}${lateLane ? ' late_lane_retry=1' : ''}${fullCaptureDispatch ? ' full_capture_retry=1' : ''}`,
      duration_ms: 0,
      run_id: runId,
      run_date: twDate,
      supersedePrevious: true,
    })
    const summary = String(await runFinLabV4Backfill(env, twDate, false, {
      continueEveningChain: true,
      dailySourceRefresh: true,
      callbackMode: 'evening_chain',
      lanes: refreshScope.lanes,
      canonicalDatasets: refreshScope.canonicalDatasets,
      keyScopeJson: refreshScope.keyScopeJson,
      reuseSuccessfulArtifacts: !fullCaptureDispatch,
      runId,
      dispatchAttempt: nextAttempt,
      supersedeFunctionCallId: functionCallId ?? undefined,
    }))
    const status = classifySchedulerSummary(summary)
    if (fullCapture && status !== 'triggered' && status !== 'success') await env.KV.delete(finLabFullCaptureKey(twDate))
    if (transientFailure && status !== 'triggered' && status !== 'success') await env.KV.delete(finLabTransientRetryKey(twDate))
    // A start heartbeat that arrived during an unconfirmed (HTML 5xx) dispatch is newer than this outcome.
    const startObserved = await finLabTriggeredOutcomeSuperseded(env, twDate, runId, summary)
    if (!startObserved) await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
      status,
      summary: `${summary}; watchdog_retriggered_from_attempt=${previousAttempt}${lateLane ? ' late_lane_retry=1' : ''}${fullCaptureDispatch ? ' full_capture_retry=1' : ''}`,
      duration_ms: 0,
      run_id: runId,
      run_date: twDate,
    })
    const resendKind = lateLane ? 'late lane'
      : retriablePartialFailure ? 'partial failure' : transientFailure ? 'transient failure' : 'pending dispatch'
    if (status === 'error') {
      // A definite resend failure leaves no callback to wait for: alert now instead of waiting for the cutoff.
      // NEW-1030-21: every class, or the chain stays `triggered` while the next run sees a plain error.
      const failed = `failed: FinLab watchdog ${resendKind} resend failed run_id=${runId} dispatch_attempt=${nextAttempt}; ${summary}`
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'error',
        summary: failed,
        duration_ms: 0,
        run_id: runId,
        run_date: twDate,
        supersedePrevious: true,
      })
      // Same terminal state as the cutoff failure.
      await logSchedulerResult(env.KV, 'update', {
        status: 'blocked', summary: `status=blocked blocked_by=finlab-v4-backfill executed=false; ${failed}`,
        duration_ms: 0, run_id: runId, run_date: twDate,
      })
      await logFinLabLateLaneFailureOnce(env, twDate, 'resend_failed', failed, runId,
        lateLane ? 'late_lane' : transientFailure ? 'transient' : 'rescue')
      return summary
    }
    await logSchedulerResult(env.KV, 'evening-chain', {
      status: 'triggered',
      summary: `FinLab watchdog retriggered ${lateLane ? 'late lane not ready' : resendKind} run_id=${runId} dispatch_attempt=${nextAttempt}; awaiting callback`,
      duration_ms: 0,
      run_id: runId,
      run_date: twDate,
      supersedePrevious: true,
    })
    return summary
  } catch (error) {
    await env.KV.delete(retryKey)
    if (fullCapture) await env.KV.delete(finLabFullCaptureKey(twDate))
    if (transientFailure) await env.KV.delete(finLabTransientRetryKey(twDate))
    throw error
  }
}

const FINLAB_FULL_CAPTURE_REASON = 'daily_inference_composition_requires_full_capture'

/** The FinLab job refused a partial-lane refresh because no sealed composition exists for the date. */
export function finLabRequiresFullCapture(text: string | null | undefined): boolean {
  return new RegExp(`(?:^|[^A-Za-z0-9_])${FINLAB_FULL_CAPTURE_REASON}(?![A-Za-z0-9_])`).test(String(text ?? ''))
}

function finLabFullCaptureKey(twDate: string): string {
  return `finlab:full-capture-retry:${twDate}`
}

function finLabTransientRetryKey(twDate: string): string {
  return `finlab:transient-retry:${twDate}`
}

/** Claims the date's single Worker-initiated full capture; false when it was already used. */
async function claimFinLabFullCapture(env: Bindings, twDate: string): Promise<boolean> {
  const key = finLabFullCaptureKey(twDate)
  if (await env.KV.get(key)) return false
  await env.KV.put(key, new Date().toISOString(), { expirationTtl: 2 * 86400 })
  return true
}

async function finLabFullCaptureExhausted(env: Bindings, twDate: string, runId: string, attempt?: number): Promise<string> {
  const summary = `failed: FinLab full capture already used for ${twDate}; ${FINLAB_FULL_CAPTURE_REASON} again`
    + ` run_id=${runId}${attempt ? ` dispatch_attempt=${attempt}` : ''}`
  for (const task of ['finlab-v4-backfill', 'evening-chain']) {
    await logSchedulerResult(env.KV, task, { status: 'error', summary, duration_ms: 0, run_id: runId, run_date: twDate })
  }
  await logSchedulerResult(env.KV, 'update', {
    status: 'blocked', summary: `status=blocked blocked_by=finlab-v4-backfill executed=false; ${summary}`,
    duration_ms: 0, run_id: runId, run_date: twDate,
  })
  await writeSystemLog(databaseForDataDomain(env, 'ops'), 'error', 'finlab-v4-backfill', summary, { run_date: twDate, run_id: runId })
  console.warn(`[FinLab] ${summary}`)
  return summary
}

export async function fetchWave2Data(
  env: Bindings,
  today: string,
  options: { finLabMirror?: boolean } = {},
): Promise<void> {
  const supplementalMode = officialSupplementalFetchMode(env)
  const forceOfficial = supplementalMode === 'always'
  const officialFallbackAllowed = supplementalMode !== 'disabled'
  const useFinLabMirror = options.finLabMirror !== false
  const {
    fetchTwseMonthlyRevenue,
    fetchTpexMonthlyRevenue,
    fetchMarketBreadth,
  } = await import('./twseApi')
  const { fetchTwseValuation, fetchTwseFinancials } = await import('./twseValuationApi')
  const {
    fetchTpexValuation,
    fetchTpexFinancials,
  } = await import('./tpexFinancialsApi')
  const tpexProxyOptions = {
    controllerUrl: env.ML_CONTROLLER_URL ?? env.SHIOAJI_PROXY_URL,
    controllerSecret: env.ML_CONTROLLER_SECRET,
  }

  let finlabFinancialRows = 0
  let finlabValuationRows = 0

  const fetchOfficialBreadth = async () => {
    const breadth = await fetchMarketBreadth()
    if (breadth) {
      await databaseForDataDomain(env, 'market').prepare(`
        INSERT INTO market_breadth (date, advance_count, decline_count, unchanged_count, advance_ratio)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(date) DO UPDATE SET
          advance_count=excluded.advance_count,
          decline_count=excluded.decline_count,
          unchanged_count=excluded.unchanged_count,
          advance_ratio=excluded.advance_ratio
      `).bind(
        breadth.date,
        breadth.advance_count,
        breadth.decline_count,
        breadth.unchanged_count,
        breadth.advance_ratio,
      ).run()
      console.log(
        `[Wave2] Official fallback market breadth: ${breadth.advance_count}/${breadth.decline_count}/${breadth.unchanged_count} (${(breadth.advance_ratio * 100).toFixed(0)}%)`,
      )
    }
  }

  if (useFinLabMirror) {
    try {
      const finlabBreadth = await syncMarketBreadthFromFinLabCanonical(env, today)
      if (finlabBreadth.sampleSize >= 1000) {
        console.log(
          `[Wave2] FinLab market breadth: ${finlabBreadth.advanceCount}/${finlabBreadth.declineCount}/${finlabBreadth.unchangedCount} sample=${finlabBreadth.sampleSize}`,
        )
      }
      if ((forceOfficial || finlabBreadth.sampleSize < 1000) && officialFallbackAllowed) {
        await fetchOfficialBreadth()
      }
    } catch (e) {
      console.warn('[Wave2] FinLab market breadth failed:', e)
      if (officialFallbackAllowed) {
        try {
          await fetchOfficialBreadth()
        } catch (fallbackError) {
          console.warn('[Wave2] Official fallback market breadth failed:', fallbackError)
        }
      }
    }
  } else if (officialFallbackAllowed) {
    try {
      await fetchOfficialBreadth()
    } catch (fallbackError) {
      console.warn('[Wave2] Official fallback market breadth failed:', fallbackError)
    }
  }

  if (useFinLabMirror) {
    const finlabFinancials = await runFinLabFinancialsMirror(env, today)
    finlabFinancialRows = finlabFinancials.financialRows
    finlabValuationRows = finlabFinancials.valuationRows
    if (!finlabFinancials.error) {
      console.log(
        `[Wave2] FinLab financials mirror: facts=${finlabFinancialRows} valuation=${finlabValuationRows}`,
      )
    }
  }

  if (forceOfficial || (officialFallbackAllowed && finlabValuationRows === 0)) {
    try {
    const [twseVal, tpexVal] = await Promise.allSettled([
      fetchTwseValuation(today),
      fetchTpexValuation(tpexProxyOptions),
    ])
    const valRows = [
      ...(twseVal.status === 'fulfilled' ? twseVal.value : []),
      ...(tpexVal.status === 'fulfilled' ? tpexVal.value : []),
    ]

    if (valRows.length) {
      const twNow = new Date(Date.now() + 8 * 3600_000)
      const currentQ = `${twNow.getFullYear()}Q${Math.ceil((twNow.getMonth() + 1) / 3)}`

      const marketDb = databaseForDataDomain(env, 'market')
      const identities = await loadCoreStockIdentitiesBySymbols(env, valRows.map((row) => row.symbol))
      const entries = valRows
        .filter((v) => v.pe !== null || v.pb !== null || v.dividend_yield !== null)
        .flatMap((v) => {
          const identity = identities.get(v.symbol)
          if (!identity) return []
          return [{
            stockId: identity.id,
            statements: [
              marketDb.prepare(`
              UPDATE financials SET pe=?, pb=?, dividend_yield=?
               WHERE stock_id=?
                 AND period=(SELECT MAX(period) FROM financials WHERE stock_id=? AND period LIKE '%Q%')
            `).bind(v.pe, v.pb, v.dividend_yield, identity.id, identity.id),
              marketDb.prepare(`
              INSERT INTO financials (stock_id, period, period_type, pe, pb, dividend_yield)
              SELECT ?, ?, 'quarterly', ?, ?, ?
               WHERE NOT EXISTS (SELECT 1 FROM financials WHERE stock_id=? AND period LIKE '%Q%')
            `).bind(identity.id, currentQ, v.pe, v.pb, v.dividend_yield, identity.id),
            ],
          }]
        })

      await runLockedFinancialsBatches(marketDb, entries)

      console.log(
        `[Wave2] PER/PBR: ${valRows.length} stocks (TWSE ${twseVal.status === 'fulfilled' ? twseVal.value.length : 0} + TPEX ${tpexVal.status === 'fulfilled' ? tpexVal.value.length : 0})`,
      )
    }
  } catch (e) {
    console.warn('[Wave2] PER/PBR failed:', e)
  }
  }

  const day = parseInt(today.slice(8, 10), 10)
  let finlabRevenueRows = 0
  if (useFinLabMirror && day <= 12) {
    try {
      finlabRevenueRows = await syncLegacyRevenueFromFinLabCanonical(env, today)
      console.log(`[Wave2] FinLab monthly revenue mirror: rows=${finlabRevenueRows}`)
    } catch (e) {
      console.warn('[Wave2] FinLab monthly revenue mirror failed:', e)
    }
  }

  if (day <= 12 && (forceOfficial || (officialFallbackAllowed && finlabRevenueRows === 0))) {
    try {
      const [twseRev, tpexRev] = await Promise.allSettled([fetchTwseMonthlyRevenue(), fetchTpexMonthlyRevenue()])
      const revData = [
        ...(twseRev.status === 'fulfilled' ? twseRev.value : []),
        ...(tpexRev.status === 'fulfilled' ? tpexRev.value : []),
      ]

      if (revData.length) {
        const marketDb = databaseForDataDomain(env, 'market')
        const identities = await loadCoreStockIdentitiesBySymbols(env, revData.map((row) => row.symbol))
        const stmts = revData.flatMap((row) => {
          const identity = identities.get(row.symbol)
          if (!identity) return []
          return [marketDb.prepare(`
            INSERT INTO monthly_revenue (stock_id, date, revenue, revenue_yoy, revenue_mom)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(stock_id, date) DO UPDATE SET
              revenue=excluded.revenue, revenue_yoy=excluded.revenue_yoy, revenue_mom=excluded.revenue_mom
          `).bind(identity.id, row.year_month, row.revenue, row.revenue_yoy, row.revenue_mom)]
        })

        await runMarketStatements(marketDb, stmts)

        console.log(
          `[Wave2] Monthly revenue: ${revData.length} entries (TWSE ${twseRev.status === 'fulfilled' ? twseRev.value.length : 0} + TPEX ${tpexRev.status === 'fulfilled' ? tpexRev.value.length : 0})`,
        )
      }
    } catch (e) {
      console.warn('[Wave2] Monthly revenue failed:', e)
    }
  }

  if (forceOfficial || (officialFallbackAllowed && finlabFinancialRows === 0)) {
    try {
    const [twseFin, tpexFin] = await Promise.allSettled([
      fetchTwseFinancials(),
      fetchTpexFinancials(tpexProxyOptions),
    ])
    const finRows = [
      ...(twseFin.status === 'fulfilled' ? twseFin.value : []),
      ...(tpexFin.status === 'fulfilled' ? tpexFin.value : []),
    ]

    if (finRows.length) {
      const marketDb = databaseForDataDomain(env, 'market')
      const identities = await loadCoreStockIdentitiesBySymbols(env, finRows.map((row) => row.symbol))
      const entries = finRows
        .filter((row) => row.eps !== null)
        .flatMap((row) => {
          const identity = identities.get(row.symbol)
          if (!identity) return []
          const period = `${row.year}Q${row.quarter}`
          return [{
            stockId: identity.id,
            statements: [marketDb.prepare(`
            INSERT INTO financials (
              stock_id, period, period_type, eps, revenue, roe,
              operating_income, net_income, total_assets, total_liabilities
            ) VALUES (?, ?, 'quarterly', ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(stock_id, period) DO UPDATE SET
              eps=COALESCE(excluded.eps, financials.eps),
              revenue=COALESCE(excluded.revenue, financials.revenue),
              roe=COALESCE(excluded.roe, financials.roe),
              operating_income=COALESCE(excluded.operating_income, financials.operating_income),
              net_income=COALESCE(excluded.net_income, financials.net_income),
              total_assets=COALESCE(excluded.total_assets, financials.total_assets),
              total_liabilities=COALESCE(excluded.total_liabilities, financials.total_liabilities)
          `).bind(
              identity.id, period, row.eps, row.revenue, row.roe,
              row.operating_income, row.net_income, row.total_assets, row.total_liabilities,
            )],
          }]
        })

      await runLockedFinancialsBatches(marketDb, entries)

      console.log(
        `[Wave2] Financials: ${finRows.length} entries (TWSE ${twseFin.status === 'fulfilled' ? twseFin.value.length : 0} + TPEX ${tpexFin.status === 'fulfilled' ? tpexFin.value.length : 0})`,
      )
    }
  } catch (e) {
    console.warn('[Wave2] Financials failed:', e)
  }
  }

  if (env.ML_CONTROLLER_URL) {
    const headers: Record<string, string> = { 'Content-Type': 'application/json' }
    if (env.ML_CONTROLLER_SECRET) headers['X-Controller-Token'] = env.ML_CONTROLLER_SECRET

    try {
      const res = await fetch(`${env.ML_CONTROLLER_URL}/twse/ex-dividend`, {
        headers,
        signal: AbortSignal.timeout(CONTROLLER_PROXY_TIMEOUT_MS),
      })
      const exDivRows = res.ok ? await res.json() as unknown : null
      if (!res.ok || !Array.isArray(exDivRows)) {
        // The controller answers 502 when TWSE/TPEX fail; keep the last good forecast.
        throw new Error(`controller /twse/ex-dividend HTTP ${res.status}: ${res.ok ? 'body_not_array' : (await res.text()).slice(0, 200)}`)
      }
      if (exDivRows.length) {
        await env.KV.put('market:ex_dividend_forecast', JSON.stringify(exDivRows), { expirationTtl: EX_DIVIDEND_FORECAST_TTL_SECONDS })
        console.log(`[Wave2] Ex-dividend (via controller): ${exDivRows.length} entries`)
      } else {
        console.warn('[Wave2] Ex-dividend forecast empty; keeping the last good forecast')
      }
    } catch (e) {
      const message = `ex-dividend forecast refresh failed: ${e instanceof Error ? e.message : String(e)}`
      console.error(`[Wave2] ${message}`)
      await writeSystemLog(databaseForDataDomain(env, 'ops'), 'error', 'wave2-ex-dividend', message, { run_date: today })
        .catch(() => undefined)
    }
  }

  // Official 注意／處置／暫停交易: refreshOfficialTradingRestrictions is the single
  // writer of market:*_stocks KV lists and official.* canonical restriction rows.
  if (!isHistoricalReplayDate(today)) {
    try {
      const { refreshOfficialTradingRestrictions } = await import('./tradingRestrictions')
      const counts = await refreshOfficialTradingRestrictions(env, today)
      console.log(`[Wave2] Official trading restrictions: ${JSON.stringify(counts)}`)
    } catch (e) {
      const message = `official trading restrictions refresh failed: ${e instanceof Error ? e.message : String(e)}`
      console.error(`[Wave2] ${message}`)
      await writeSystemLog(databaseForDataDomain(env, 'ops'), 'error', 'wave2-trading-restrictions', message, { run_date: today })
        .catch(() => undefined)
      await alertOfficialRestrictionFailures(env, today, e)
    }
  }
}

export async function processUpdateBatch(
  msg: UpdateQueueMsg,
  env: Bindings,
  deps: ProcessUpdateBatchDeps,
): Promise<void> {
  if (msg.type === 'premarket_stage') {
    const { processPremarketEvent } = await import('./premarketEventChain')
    const { premarketWork } = await import('./premarketEventWork')
    await processPremarketEvent(env, msg, premarketWork(env,msg.triggerTime))
    return
  }

  if (msg.type === 'active8_oof_after_snapshot') {
    const { processActive8AfterDatasetSnapshot } = await import('./active8SnapshotReadyContinuation')
    await processActive8AfterDatasetSnapshot(msg, env)
    return
  }

  if (msg.type === 'active8_callback_settlement') {
    const { processActive8CallbackSettlement } = await import('./active8CallbackSettlement')
    await processActive8CallbackSettlement(msg, env)
    return
  }

  if (msg.type === 'active8_oof_continuation') {
    const cadence = msg.oofCadence === 'daily'
      ? 'daily'
      : msg.oofCadence === 'monthly'
      ? 'monthly'
      : 'weekly'
    const runDate = String(msg.triggerTime ?? '').slice(0, 10)
    const attempt = Number(msg.oofContinuationAttempt)
    const expectedCohortId = String(msg.oofExpectedCohortId ?? '').trim()
    if (!/^\d{4}-\d{2}-\d{2}$/.test(runDate)) {
      throw new Error(`active8_oof_continuation_date_invalid:${runDate}`)
    }
    const schedulerTicketId = String(msg.schedulerTicketId ?? '').trim()
    const schedulerRunId = String(msg.schedulerRunId ?? '').trim()
    if (Boolean(schedulerTicketId) !== Boolean(schedulerRunId)) {
      throw new Error('active8_oof_continuation_scheduler_identity_incomplete')
    }
    const settleColabTerminalError = async (reason: string): Promise<void> => {
      if (!schedulerTicketId) throw new Error(reason)
      const { updateSchedulerExecutionTicket } = await import('./schedulerExecutionTickets')
      await updateSchedulerExecutionTicket(databaseForDataDomain(env, 'ops'), {
        ticketId: schedulerTicketId,
        runId: schedulerRunId,
        status: 'error',
        authority: 'durable_queue',
        summary: reason,
        error: reason,
      })
      await logSchedulerResult(env.KV, `active8-oof-${cadence}`, {
        status: 'error', summary: reason, error: reason, duration_ms: 0,
        run_id: schedulerRunId, run_date: runDate,
      })
    }
    let owner: { ticket_id: string; status: string; metadata_json?: string | null; accepted_at?: string | null } | null = null
    if (schedulerTicketId) {
      // Validate ownership before creating external work. Settlement after
      // dispatch is too late, and pending/spawned results do not settle here.
      owner = await databaseForDataDomain(env, 'ops').prepare(`
        SELECT ticket_id, status, metadata_json, accepted_at FROM scheduler_execution_tickets_v1
         WHERE ticket_id=? AND run_id=? AND business_date=? AND task=?
         LIMIT 1
      `).bind(schedulerTicketId, schedulerRunId, runDate, `active8-oof-${cadence}`)
        .first<{ ticket_id: string; status: string; metadata_json?: string | null; accepted_at?: string | null }>()
      if (!owner) throw new Error('active8_oof_continuation_scheduler_identity_mismatch')
      // Delayed collision retries may arrive after this exact job callback finished.
      // A completed ticket must never dispatch the same durable work again.
      if (['success', 'error', 'blocked', 'skipped'].includes(owner.status)) return
    }
    let effectiveOofProducer: Active8OofProducer | undefined
    let effectiveFullFitProducer: Active8OofProducer | undefined
    let effectiveAuthorizedAt: string | null = null
    let ticketLastAuthReminderAt: string | null = null
    let isColabCohort = false
    const nowMs = Date.now()
    try {
      const ticketMeta = parseTicketProducerMetadata(owner?.metadata_json, { nowMs })
      ticketLastAuthReminderAt = ticketMeta.lastAuthReminderAt
      const msgOofProducer = parseOptionalActive8OofProducer(msg.oofProducer, 'oofProducer')
      const msgFullFitProducer = parseOptionalActive8OofProducer(msg.fullFitProducer, 'fullFitProducer')
      const msgAuthorizedAt = parseAuthorizedAtIsoUtc(msg.oofAuthorizedAt, 'oofAuthorizedAt', { nowMs })
      const ticketIsColab = isColabProducerSelection(ticketMeta)
      const msgIsColab = isColabProducerSelection({
        oofProducer: msgOofProducer,
        fullFitProducer: msgFullFitProducer,
      })
      const hasAuthSignal = Boolean(ticketMeta.authorizedAt || msgAuthorizedAt)
      isColabCohort = ticketIsColab || msgIsColab || hasAuthSignal
      if (isColabCohort && cadence !== 'monthly') {
        throw new Error(`active8_oof_producer_colab_requires_monthly:${cadence}`)
      }
      if (ticketMeta.oofProducer && msgOofProducer && ticketMeta.oofProducer !== msgOofProducer) {
        throw new Error(`active8_oof_producer_mismatch:oof_producer:expected=${ticketMeta.oofProducer}:actual=${msgOofProducer}`)
      }
      if (ticketMeta.fullFitProducer && msgFullFitProducer && ticketMeta.fullFitProducer !== msgFullFitProducer) {
        throw new Error(`active8_oof_producer_mismatch:full_fit_producer:expected=${ticketMeta.fullFitProducer}:actual=${msgFullFitProducer}`)
      }
      if (ticketIsColab) {
        if (ticketMeta.oofProducer === 'colab' && msgOofProducer === undefined) {
          throw new Error('active8_oof_producer_missing:queue_oof_producer')
        }
        if (ticketMeta.fullFitProducer === 'colab' && msgFullFitProducer === undefined) {
          throw new Error('active8_oof_producer_missing:queue_full_fit_producer')
        }
      }
      if (owner && !ticketIsColab && msgIsColab && !ticketMeta.oofProducer && !ticketMeta.fullFitProducer) {
        throw new Error('active8_oof_producer_mismatch:ticket_expected=modal:actual=colab')
      }
      if (hasAuthSignal && !ticketIsColab && !msgIsColab) {
        throw new Error('active8_oof_producer_missing:colab_continuation')
      }
      effectiveOofProducer = msgOofProducer ?? ticketMeta.oofProducer
      effectiveFullFitProducer = msgFullFitProducer ?? ticketMeta.fullFitProducer
      effectiveAuthorizedAt = latestAuthorizedAtWithNow(
        [ticketMeta.authorizedAt, msgAuthorizedAt],
        nowMs,
      )
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error)
      if (!isActive8OofColabFailClosedError(reason)) throw error
      await settleColabTerminalError(reason)
      return
    }
    if (isColabCohort) {
      const colabBudget = evaluateColabContinuationBudget({
        authorizedAt: effectiveAuthorizedAt,
        acceptedAt: owner?.accepted_at,
        lastAuthReminderAt: ticketLastAuthReminderAt,
        nowMs,
        attempt,
      })
      if (!colabBudget.allowed) {
        await settleColabTerminalError(colabBudget.reason)
        if (colabBudget.preAuthTimedOut && colabBudget.acceptedAt && colabBudget.elapsedMs !== null) {
          await sendOperatorAlertBestEffort(
            env,
            'active8-colab-auth-timeout',
            formatColabPreAuthTimeoutMessage({
              cohortId: expectedCohortId,
              ticketId: schedulerTicketId,
              runDate,
              acceptedAt: colabBudget.acceptedAt,
              elapsedMs: colabBudget.elapsedMs,
            }),
          )
        }
        return
      }
      if (
        colabBudget.preAuthReminderDue
        && colabBudget.acceptedAt
        && colabBudget.elapsedMs !== null
        && colabBudget.remainingMs !== null
      ) {
        const reminderResult = await sendOperatorAlertBestEffort(
          env,
          'active8-colab-auth-reminder',
          formatColabPreAuthReminderMessage({
            cohortId: expectedCohortId,
            ticketId: schedulerTicketId,
            runDate,
            acceptedAt: colabBudget.acceptedAt,
            elapsedMs: colabBudget.elapsedMs,
            remainingMs: colabBudget.remainingMs,
          }),
        )
        if (
          (operatorAlertDelivered(reminderResult) || reminderResult === 'not_sent:no_channel_configured')
          && schedulerTicketId
          && schedulerRunId
        ) {
          try {
            await databaseForDataDomain(env, 'ops').prepare(`
              UPDATE scheduler_execution_tickets_v1
                 SET metadata_json=json_set(COALESCE(metadata_json,'{}'),'$.last_auth_reminder_at',?)
               WHERE ticket_id=? AND run_id=?
            `).bind(new Date(nowMs).toISOString(), schedulerTicketId, schedulerRunId).run()
          } catch (reminderPersistError) {
            console.warn('[active8-colab] failed to persist last_auth_reminder_at in queue consumer (best-effort, continuing)', {
              ticketId: schedulerTicketId,
              runId: schedulerRunId,
              error: reminderPersistError instanceof Error ? reminderPersistError.message : String(reminderPersistError),
            })
          }
        }
      }
    } else if (!Number.isInteger(attempt) || attempt < 1 || attempt > ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS) {
      throw new Error(`active8_oof_continuation_exhausted:${cadence}:${runDate}:${attempt}`)
    }
    const { runActive8OofLifecycle } = await import('./controllerWorkflows')
    let summary: string
    try {
      summary = await runActive8OofLifecycle(env, runDate, cadence, {
        expectedCohortId,
        continuationAttempt: attempt,
        continuationOnly: Boolean(expectedCohortId),
        schedulerTicketId: msg.schedulerTicketId,
        schedulerRunId: msg.schedulerRunId,
        ...(effectiveOofProducer ? { oofProducer: effectiveOofProducer } : {}),
        ...(effectiveFullFitProducer ? { fullFitProducer: effectiveFullFitProducer } : {}),
        ...(effectiveAuthorizedAt ? { externalAuthorizedAt: effectiveAuthorizedAt } : {}),
      })
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error)
      if (isActive8OofColabFailClosedError(reason)) {
        await settleColabTerminalError(reason)
        return
      }
      if (!schedulerTicketId || !reason.startsWith('active8_daily_blocked:')) throw error
      // Missing premarket evidence is terminal for this delivery. Settle the
      // exact owner before acknowledging; infrastructure failures still retry.
      const { updateSchedulerExecutionTicket } = await import('./schedulerExecutionTickets')
      await updateSchedulerExecutionTicket(databaseForDataDomain(env, 'ops'), {
        ticketId: schedulerTicketId,
        runId: schedulerRunId,
        status: 'blocked',
        authority: 'durable_queue',
        summary: reason,
        error: reason,
      })
      await logSchedulerResult(env.KV, `active8-oof-${cadence}`, {
        status: 'error', summary: reason, error: reason, duration_ms: 0,
        run_id: schedulerRunId, run_date: runDate,
      })
      return
    }
    const schedulerStatus = classifySchedulerSummary(summary)
    if (schedulerTicketId && schedulerStatus !== 'triggered') {
      const { updateSchedulerExecutionTicket } = await import('./schedulerExecutionTickets')
      await updateSchedulerExecutionTicket(databaseForDataDomain(env, 'ops'), {
        ticketId: schedulerTicketId,
        runId: schedulerRunId,
        status: schedulerTicketStatusForRunLog(schedulerStatus),
        authority: 'durable_queue',
        summary,
      })
    }
    let collisionRetry: { attempt: number; delaySeconds: number } | null
    if (isColabCohort) {
      try {
        collisionRetry = planActive8OofColabContinuationCollisionRetry(
          summary,
          attempt,
          effectiveAuthorizedAt,
          Date.now(),
          owner?.accepted_at,
        )
      } catch (error) {
        const reason = error instanceof Error ? error.message : String(error)
        if (!isActive8OofColabFailClosedError(reason)) throw error
        await settleColabTerminalError(reason)
        if (reason.startsWith('active8_oof_colab_pre_auth_timeout_7d:') && owner?.accepted_at) {
          await sendOperatorAlertBestEffort(
            env,
            'active8-colab-auth-timeout',
            formatColabPreAuthTimeoutMessage({
              cohortId: expectedCohortId,
              ticketId: schedulerTicketId,
              runDate,
              acceptedAt: owner.accepted_at,
              elapsedMs: ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS,
            }),
          )
        }
        return
      }
    } else {
      collisionRetry = planActive8OofContinuationCollisionRetry(summary, attempt)
    }
    if (collisionRetry) {
      await env.UPDATE_QUEUE.send({
        ...msg,
        runId: msg.runId,
        oofCadence: cadence,
        oofExpectedCohortId: expectedCohortId,
        oofContinuationAttempt: collisionRetry.attempt,
        ...(effectiveOofProducer ? { oofProducer: effectiveOofProducer } : {}),
        ...(effectiveFullFitProducer ? { fullFitProducer: effectiveFullFitProducer } : {}),
        ...(effectiveAuthorizedAt ? { oofAuthorizedAt: effectiveAuthorizedAt } : {}),
      }, { delaySeconds: collisionRetry.delaySeconds })
      await logSchedulerResult(env.KV, `active8-oof-${cadence}`, {
        status: 'running',
        summary: [
          'active8_oof_continuation_dispatch_collision',
          `cohort=${expectedCohortId}`,
          isColabCohort
            ? `attempt=${collisionRetry.attempt}/colab-36h-post-auth`
            : `attempt=${collisionRetry.attempt}/${ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS}`,
          `delay_seconds=${collisionRetry.delaySeconds}`,
          ...(effectiveOofProducer ? [`oof_producer=${effectiveOofProducer}`] : []),
          ...(effectiveFullFitProducer ? [`full_fit_producer=${effectiveFullFitProducer}`] : []),
        ].join(' '),
        duration_ms: 0,
        run_id: msg.runId,
        run_date: runDate,
      })
    }
    return
  }

  if (msg.type === 'scheduled_admin_task') {
    const { processDurableSchedulerTask } = await import('./durableSchedulerTask')
    await processDurableSchedulerTask(msg, env)
    return
  }

  if (msg.type === 'data_domain_shadow_backfill') {
    const { processDataDomainShadowBackfillDrain } = await import('./dataDomainShadowBackfillDrain')
    await processDataDomainShadowBackfillDrain(env, msg)
    return
  }

  if (msg.type === 'strategy_evidence_rebuild') {
    const signalDate = String(msg.triggerTime ?? '').trim()
    if (!/^\d{4}-\d{2}-\d{2}$/.test(signalDate)) {
      throw new Error(`strategy_evidence_rebuild_date_invalid:${signalDate}`)
    }
    const {
      rebuildHistoricalStrategyEvidenceV5,
      repairHistoricalStrategyDecisionGrid,
    } = await import('./strategyLearning')
    const { readHistoricalHmmRegimeFamily } = await import('./marketRegimeState')
    const learningDb = databaseForDataDomain(env, 'learning')
    const report = await rebuildHistoricalStrategyEvidenceV5(learningDb, {
      asOfDate: signalDate,
      maxDates: Math.max(1, Math.min(5, Number(msg.strategyEvidenceMaxDates ?? 1))),
      identityDb: databaseForDataDomain(env, 'core'),
      priorityDate: signalDate,
      priorityOnly: true,
      resolveHistoricalRegime: (date) => readHistoricalHmmRegimeFamily(
        env.KV,
        date,
        databaseForDataDomain(env, 'market'),
      ),
      resolveCanonicalScreenerRunIds: async (asOfDate) => {
        const { loadCanonicalScreenerRunIds } = await import('./historicalScreenerArtifactEvidence')
        return loadCanonicalScreenerRunIds(env, asOfDate)
      },
      resolveHistoricalArtifactEvidence: async (date, producerRunId) => {
        const { loadHistoricalScreenerArtifactEvidence } = await import('./historicalScreenerArtifactEvidence')
        return loadHistoricalScreenerArtifactEvidence(env, date, producerRunId)
      },
      repairHistoricalDecisionGrid: (date, producerRunId, pacedDb) => repairHistoricalStrategyDecisionGrid(
        pacedDb ?? learningDb,
        { date, canonicalProducerRunId: producerRunId },
      ),
    })
    if (report.successfulDates !== 1 || report.blockedDates !== 0) {
      throw new Error(`strategy_evidence_rebuild_incomplete:${signalDate}:${JSON.stringify(report)}`)
    }
    return
  }

  if (msg.type === 'strategy_neutral_relabel') {
    const signalDate = String(msg.triggerTime ?? '').trim()
    if (!/^\d{4}-\d{2}-\d{2}$/.test(signalDate)) {
      throw new Error(`strategy_neutral_relabel_date_invalid:${signalDate}`)
    }
    const mode = msg.neutralRelabelMode === 'restore' ? 'restore' : 'relabel'
    const {
      isDeterministicNeutralRelabelAbort,
      runStrategyNeutralRelabelForDate,
      runStrategyNeutralRestoreForDate,
    } = await import('./strategyNeutralRelabel')
    const report = mode === 'restore'
      ? await runStrategyNeutralRestoreForDate(env, {
          signalDate,
          dryRun: false,
          runId: msg.runId,
          restoreR2Key: msg.neutralRelabelRestoreR2Key,
        })
      : await runStrategyNeutralRelabelForDate(env, {
          signalDate,
          dryRun: false,
          runId: msg.runId,
        })
    if (!report.ok || report.aborted) {
      if (isDeterministicNeutralRelabelAbort(report.abort_reason)) {
        console.error(JSON.stringify({
          event: 'strategy_neutral_relabel_deterministic_abort',
          mode,
          signal_date: signalDate,
          run_id: msg.runId ?? null,
          abort_reason: report.abort_reason,
          aborted: report.aborted,
        }))
        return
      }
      throw new Error(`strategy_neutral_relabel_failed:${mode}:${signalDate}:${report.abort_reason ?? 'unknown'}`)
    }
    return
  }

  if (msg.type === 'maintenance_backlog_drain') {
    const { processMaintenanceBacklogDrain } = await import('./maintenanceBacklogDrain')
    await processMaintenanceBacklogDrain(env, msg)
    return
  }

  if (msg.type === 'post_pipeline_chain') {
    const triggerTime = msg.triggerTime
    const runId = msg.runId || `post-pipeline-chain-${triggerTime}`
    const { postPipelineResearchAllowed } = await import('./premarketResearchGate')
    if (!await postPipelineResearchAllowed(env, triggerTime, runId)) {
      console.log(`[Queue] post-pipeline waits for verified after-close publication date=${triggerTime} run_id=${runId}`)
      return
    }
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid post-pipeline chain date ${triggerTime}, skipping.`)
      return
    }
    const {
      PIPELINE_STAGE_LEASE_SECONDS,
      claimPipelineStage,
      enqueuePipelineStage,
      isPipelineStageLeaseLost,
      markPipelineStageFenced,
      startPipelineStageLeaseHeartbeat,
    } = await import('./pipelineStageLease')
    const state = await enqueuePipelineStage(databaseForDataDomain(env, 'ops'), {
      businessDate: triggerTime,
      stage: 'post_pipeline_chain',
      runId,
      resumeWaiting: true,
      expectedCanonicalRunId: runId,
    })
    if (state.row.canonical_run_id !== runId) {
      console.warn(`[Queue] stale post-pipeline message ignored date=${triggerTime} incoming=${runId} canonical=${state.row.canonical_run_id}`)
      return
    }
    const leaseOwner = `${runId}:post-pipeline:${crypto.randomUUID()}`
    const claimed = await claimPipelineStage(databaseForDataDomain(env, 'ops'), {
      businessDate: triggerTime,
      stage: 'post_pipeline_chain',
      ownerId: leaseOwner,
      canonicalRunId: runId,
      leaseSeconds: PIPELINE_STAGE_LEASE_SECONDS,
    })
    if (!claimed) {
      console.log(`[Queue] post-pipeline stage already claimed/closed date=${triggerTime}`)
      return
    }
    const heartbeat = startPipelineStageLeaseHeartbeat(databaseForDataDomain(env, 'ops'), {
      businessDate: triggerTime,
      stage: 'post_pipeline_chain',
      canonicalRunId: runId,
      leaseOwner,
      leaseSeconds: PIPELINE_STAGE_LEASE_SECONDS,
    })
    const { runPostPipelineCallbackChain } = await import('./postMarketChain')
    try {
      await heartbeat.assertActive('post-pipeline:before_chain')
      const status = await runPostPipelineCallbackChain(env, {
        runDate: triggerTime,
        upstreamRunId: runId,
        stageLeaseOwner: leaseOwner,
        assertStageLease: heartbeat.assertActive,
        recoveryAttempt: Math.max(0, Number(msg.attempt ?? 0)),
      })
      await heartbeat.assertActive('post-pipeline:before_finalize')
      const finalized = await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime,
        stage: 'post_pipeline_chain',
        canonicalRunId: runId,
        leaseOwner,
        status,
      })
      if (!finalized) {
        console.warn(`[Queue] stale post-pipeline finalizer ignored date=${triggerTime} run_id=${runId}`)
      } else if (status === 'error') {
        await closeEveningChainRootAfterStageError(env, triggerTime, runId)
      }
    } catch (error) {
      if (isPipelineStageLeaseLost(error) || heartbeat.leaseError()) {
        console.warn(`[Queue] post-pipeline lease lost; stale worker stopped date=${triggerTime} run_id=${runId}`)
        return
      }
      try {
        await heartbeat.assertActive('post-pipeline:before_error_finalize')
      } catch {
        console.warn(`[Queue] post-pipeline lease lost before error finalizer date=${triggerTime} run_id=${runId}`)
        return
      }
      const finalized = await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime,
        stage: 'post_pipeline_chain',
        canonicalRunId: runId,
        leaseOwner,
        status: 'error',
        error: error instanceof Error ? error.message : String(error),
      })
      if (!finalized) {
        console.warn(`[Queue] stale post-pipeline error finalizer ignored date=${triggerTime} run_id=${runId}`)
        return
      }
      // No root closure here: the queue retries this stage (resumeWaiting). A failure that outlives its
      // retries is closed by the root deadline sweep.
      throw error
    } finally {
      await heartbeat.stop()
    }
    return
  }

  if (msg.type === 'post_verify_chain') {
    const triggerTime = msg.triggerTime
    const runId = msg.runId || `post-verify-chain-${triggerTime}`
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid post-verify chain date ${triggerTime}, skipping.`)
      return
    }
    const {
      PIPELINE_STAGE_LEASE_SECONDS,
      PipelineStageLeaseBusyError,
      claimPipelineStage,
      enqueuePipelineStage,
      isPipelineStageCanonicalState,
      isPipelineStageLeaseLost,
      markPipelineStageFenced,
      pipelineStageBusyRetryDelaySeconds,
      readPipelineStageRunningLease,
      requeuePipelineStageFenced,
      startPipelineStageLeaseHeartbeat,
    } = await import('./pipelineStageLease')
    const state = await enqueuePipelineStage(databaseForDataDomain(env, 'ops'), {
      businessDate: triggerTime,
      stage: 'post_verify_chain',
      runId,
      resumeWaiting: true,
      expectedCanonicalRunId: runId,
    })
    if (state.row.canonical_run_id !== runId) {
      console.warn(`[Queue] stale post-verify message ignored date=${triggerTime} incoming=${runId} canonical=${state.row.canonical_run_id}`)
      return
    }
    const leaseOwner = `${runId}:post-verify:${crypto.randomUUID()}`
    const claimed = await claimPipelineStage(databaseForDataDomain(env, 'ops'), {
      businessDate: triggerTime,
      stage: 'post_verify_chain',
      ownerId: leaseOwner,
      canonicalRunId: runId,
      leaseSeconds: PIPELINE_STAGE_LEASE_SECONDS,
    })
    if (!claimed) {
      // NEW-1030-22: another owner holds (or held, if it expired since the claim) this canonical run's lease.
      // Acking here dropped the only driver when that owner died (10/29): retry the delivery once the lease
      // has run out instead (an already expired lease retries after the margin and is then claimable).
      const held = await readPipelineStageRunningLease(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime, stage: 'post_verify_chain',
      })
      if (held && held.canonical_run_id === runId) {
        const delaySeconds = pipelineStageBusyRetryDelaySeconds(held.remaining_seconds)
        console.warn(`[Queue] post-verify stage lease held by ${held.lease_owner} date=${triggerTime} run_id=${runId}; retry in ${delaySeconds}s`)
        throw new PipelineStageLeaseBusyError(delaySeconds, `${triggerTime}:post_verify_chain:${runId}`)
      }
      console.log(`[Queue] post-verify stage already claimed/closed date=${triggerTime}`)
      return
    }
    const heartbeat = startPipelineStageLeaseHeartbeat(databaseForDataDomain(env, 'ops'), {
      businessDate: triggerTime,
      stage: 'post_verify_chain',
      canonicalRunId: runId,
      leaseOwner,
      leaseSeconds: PIPELINE_STAGE_LEASE_SECONDS,
    })
    const { runPostVerifyCallbackChain } = await import('./postMarketChain')
    let continuationSendError: unknown = null
    try {
      await heartbeat.assertActive('post-verify:before_chain')
      const status = await runPostVerifyCallbackChain(env, {
        runDate: triggerTime,
        upstreamRunId: runId,
        stageLeaseOwner: leaseOwner,
        assertStageLease: heartbeat.assertActive,
        recoveryAttempt: Math.max(0, Number(msg.attempt ?? 0)),
      }, { hop: msg.postVerifyHop })
      if (status === 'continue') {
        // EC-F: a heavy producer ran; the rest resumes from its receipts in a fresh invocation budget.
        await heartbeat.assertActive('post-verify:before_continuation')
        const requeued = await requeuePipelineStageFenced(databaseForDataDomain(env, 'ops'), {
          businessDate: triggerTime,
          stage: 'post_verify_chain',
          canonicalRunId: runId,
          leaseOwner,
        })
        if (!requeued) {
          console.warn(`[Queue] stale post-verify continuation ignored date=${triggerTime} run_id=${runId}`)
          return
        }
        try {
          await env.UPDATE_QUEUE.send({ type: 'post_verify_chain', cursor: 0, triggerTime, runId, attempt: msg.attempt,
            postVerifyHop: Math.max(0, Number(msg.postVerifyHop ?? 0)) + 1 })
        } catch (error) {
          continuationSendError = error
          // Same as queuePostVerifyStage: an unsent continuation leaves a recoverable error for the watchdog, and
          // the rethrow below has the queue redeliver this message (which resumes a queued or error stage).
          await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
            businessDate: triggerTime,
            stage: 'post_verify_chain',
            canonicalRunId: runId,
            status: 'error',
            expectedStatus: 'queued',
            requireUnleased: true,
            error: error instanceof Error ? error.message : String(error),
          }).catch(markError => console.error(`[Queue] post-verify continuation error mark failed date=${triggerTime}`, markError))
          throw error
        }
        return
      }
      if (status === 'error') {
        throw new Error('post_verify_chain_returned_error_without_detail')
      }
      await heartbeat.assertActive('post-verify:before_finalize')
      const finalized = await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime,
        stage: 'post_verify_chain',
        canonicalRunId: runId,
        leaseOwner,
        status,
      })
      if (!finalized) {
        console.warn(`[Queue] stale post-verify finalizer ignored date=${triggerTime} run_id=${runId}`)
        return
      }
      if (status === 'waiting') {
        // PV1105: the learning run may already have failed while this stage held its lease.
        const { propagateStrategyLearningFailureAfterWaiting } = await import('./strategyLearningRunState')
        const learningError = await propagateStrategyLearningFailureAfterWaiting(databaseForDataDomain(env, 'ops'), {
          businessDate: triggerTime, canonicalRunId: runId,
        }, env.KV, { postVerifyEntryWrittenByCaller: true })
        if (learningError) {
          await logSchedulerResult(env.KV, 'post-verify-chain', {
            status: 'error',
            summary: `strategy-learning failed before post-verify waited: ${learningError}`,
            error: learningError,
            duration_ms: 0,
            run_id: runId,
            run_date: triggerTime,
          })
          console.warn(`[Queue] post-verify closed as error: strategy-learning already failed date=${triggerTime} run_id=${runId}`)
          return
        }
      }
      const chain = await env.KV.get(`scheduler:run:post-verify-chain:${triggerTime}`, 'json') as {
        status?: 'success' | 'error' | 'running'
        summary?: string
        duration_ms?: number
        run_scope?: 'live_canonical' | 'historical_replay' | 'derived'
      } | null
      const rootStatus = status === 'waiting' ? 'running' : chain?.status ?? status
      const terminalStillCurrent = await isPipelineStageCanonicalState(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime,
        stage: 'post_verify_chain',
        canonicalRunId: runId,
        status,
      })
      if (!terminalStillCurrent) {
        console.warn(`[Queue] post-verify root telemetry skipped after canonical changed date=${triggerTime} run_id=${runId}`)
        return
      }
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: rootStatus,
        summary: rootStatus === 'running'
          ? `root chain waiting for queued strategy-learning: ${chain?.summary ?? 'post-verify continuation'}`
          : `root chain closed after post-verify: ${chain?.summary ?? status}`,
        duration_ms: Number(chain?.duration_ms ?? 0),
        run_id: runId,
        run_date: triggerTime,
        run_scope: chain?.run_scope,
      }, env)
    } catch (error) {
      // The lease was handed back before the send, so redelivery (not the error finalizer) owns the retry.
      if (error === continuationSendError) throw error
      if (isPipelineStageLeaseLost(error) || heartbeat.leaseError()) {
        console.warn(`[Queue] post-verify lease lost; stale worker stopped date=${triggerTime} run_id=${runId}`)
        return
      }
      try {
        await heartbeat.assertActive('post-verify:before_error_finalize')
      } catch {
        console.warn(`[Queue] post-verify lease lost before error finalizer date=${triggerTime} run_id=${runId}`)
        return
      }
      const errorMessage = error instanceof Error ? error.message : String(error)
      const finalized = await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime,
        stage: 'post_verify_chain',
        canonicalRunId: runId,
        leaseOwner,
        status: 'error',
        error: errorMessage,
      })
      if (!finalized) {
        console.warn(`[Queue] stale post-verify error finalizer ignored date=${triggerTime} run_id=${runId}`)
        return
      }
      const terminalStillCurrent = await isPipelineStageCanonicalState(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime,
        stage: 'post_verify_chain',
        canonicalRunId: runId,
        status: 'error',
      })
      if (!terminalStillCurrent) {
        console.warn(`[Queue] stale post-verify error telemetry ignored date=${triggerTime} run_id=${runId}`)
        return
      }
      // Close the durable root first; the KV receipt below then keeps the post-verify error detail.
      await closeEveningChainRootAfterStageError(env, triggerTime, runId)
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'error',
        summary: `root chain stopped in post-verify callback chain: ${errorMessage}`,
        duration_ms: 0,
        error: errorMessage,
        run_id: runId,
        run_date: triggerTime,
      }, env)
      throw error
    } finally {
      await heartbeat.stop()
    }
    return
  }

  if (msg.type === 'allocator_ev_lifecycle_recovery') {
    const triggerTime = msg.triggerTime
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid allocator EV lifecycle recovery date ${triggerTime}, skipping.`)
      return
    }
    const { queuePostPipelineStage } = await import('./pipelineStageLease')
    await queuePostPipelineStage(env, {
      businessDate: triggerTime,
      runId: msg.runId || `allocator-ev-lifecycle-recovery-${triggerTime}`,
      resumeWaiting: true,
      attempt: Math.max(1, Number(msg.attempt ?? 1)),
    })
    return
  }

  if (msg.type === 'finlab_sequence_refresh') {
    await runFinLabCompletionStage(env, msg, 'finlab_sequence', async guard => {
      await guard('before_sequence_dispatch')
      const response = await fetch(`${env.ML_CONTROLLER_URL}/finlab/backfill/sequence-refresh`, {
        method:'POST',headers:{'Content-Type':'application/json','X-Controller-Token':env.ML_CONTROLLER_SECRET!},
        body:JSON.stringify({task:'finlab-v4-backfill',status:'success',run_id:msg.runId,run_date:msg.triggerTime}),
        signal:AbortSignal.timeout(180_000),
      })
      if (!response.ok) throw new Error(`finlab_sequence_refresh_http:${response.status}`)
      const result = await response.json() as {status?:string;reason?:string;error?:string}
      if (result.error || (result.status !== 'spawned' && !(result.status === 'skipped'
        && ['disabled','not_daily_tail_backfill'].includes(result.reason??''))))
        throw new Error(`finlab_sequence_refresh_incomplete:${JSON.stringify(result)}`)
      return `status=success sequence_refresh=${JSON.stringify(result)}`
    })
    return
  }

  if (msg.type === 'finlab_backfill_complete') {
    const triggerTime = msg.triggerTime
    const attempt = Number.isFinite(msg.attempt) ? Number(msg.attempt) : 1
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid FinLab backfill continuation date ${triggerTime}, skipping.`)
      return
    }

    try {
      const summary = await continueAfterFinLabBackfill(env, triggerTime, Boolean(msg.force), msg.runId)
      // A duplicate delivery must not replace a completed chain head with running.
      if (/^status=(?:success|pending) finlab_stage=/.test(summary)) return
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'running',
        summary: `FinLab canonical callback accepted for ${triggerTime}; ${summary}`,
        duration_ms: 0,
        run_id: msg.runId,
        run_date: triggerTime,
      })
    } catch (e) {
      // The continuation already ended the date at the cutoff.
      if (isFinLabContinuationCutoffTerminal(e)) return
      if (isBulkPriceSourceNotReady(e)) {
        const message = e instanceof Error ? e.message : String(e)
        await scheduleSourceReadinessRetry(env, triggerTime, attempt, message)
        return
      }
      if (isFinLabCanonicalReadinessError(e)) {
        const message = e instanceof Error ? e.message : String(e)
        // Past the cutoff a readiness retry would only start another FinLab refetch round. A serving gap
        // found after the refresh ('source readiness not ready after refresh') keeps the bounded retry path.
        if (finLabLateRetryCutoffPassed(triggerTime) && /FinLab canonical daily not ready/i.test(message)) {
          await finLabCanonicalCutoffTerminal(env, triggerTime, 'cutoff', message)
          return
        }
        await logSchedulerResult(env.KV, 'finlab-v4-backfill', {
          status: 'running',
          summary: `FinLab callback completed but target-date canonical lanes are still waiting; ${message}`,
          duration_ms: 0,
          run_id: msg.runId,
          run_date: triggerTime,
        })
        await scheduleSourceReadinessRetry(env, triggerTime, attempt, message)
        return
      }
      throw e
    }
    return
  }

  if (msg.type === 'ga_optimizer_shadow_closure') {
    const triggerTime = msg.triggerTime
    const runId = msg.runId || `ga-shadow-daily-${triggerTime}`
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid GA shadow date ${triggerTime}, skipping.`)
      return
    }
    if (msg.productionAuthorityIntent !== true) {
      throw new Error('ga_shadow_daily_requires_production_authority_intent')
    }
    const authority = await resolveEveningChainRunAuthority(env, {
      businessDate: triggerTime,
      canonicalRunId: runId,
    })
    if (!authority.allowed) {
      throw new Error(`ga_shadow_daily_production_authority_denied:${authority.reason}`)
    }

    const startedAt = Date.now()
    try {
      const { ensureLatestGaShadowEnrolled } = await import('./gaProductionShadow')
      const { runGaProductionShadowDaily } = await import('./controllerResearchWorkflows')
      const enrollmentSummary = await ensureLatestGaShadowEnrolled(env, {
        runDate: triggerTime,
        runId,
      })
      const dispatchSummary = await runGaProductionShadowDaily(env, {
        runDate: triggerTime,
        runId,
      })
      const summary = `${enrollmentSummary} | ${dispatchSummary}`
      await logSchedulerResult(env.KV, 'ga-shadow-daily', {
        status: 'triggered',
        summary,
        duration_ms: Date.now() - startedAt,
        run_id: runId,
        run_date: triggerTime,
      }, env)
    } catch (error: any) {
      const summary = error?.message ?? String(error)
      await logSchedulerResult(env.KV, 'ga-shadow-daily', {
        status: 'error',
        summary,
        duration_ms: Date.now() - startedAt,
        run_id: runId,
        run_date: triggerTime,
        error: String(error),
      }, env)
      throw error
    }
    return
  }

  if (msg.type === 'pg_mirror_parity_continuation') {
    const mode = msg.parityMode === 'weekly' ? 'weekly' : 'daily'
    const runDate = msg.triggerTime
    const runId = msg.runId || `parity-${mode}-${runDate}`
    if (!/^\d{4}-\d{2}-\d{2}$/.test(runDate)) {
      console.log(`[Queue] Invalid pg_mirror parity continuation date ${runDate}, skipping.`)
      return
    }
    const startedAt = Date.now()
    const { isPgMirrorParityTerminalError, runPgMirrorParityTask } = await import('./pgMirrorTriggerTasks')
    try {
      const summary = await runPgMirrorParityTask(env, {
        mode,
        runDate,
        runId,
        cursor: msg.cursorKey || undefined,
        segmentIndex: typeof msg.cursor === 'number' && Number.isFinite(msg.cursor) && msg.cursor > 0 ? msg.cursor : undefined,
        fromContinuation: true,
      })
      const isComplete = /\bstatus=complete\b/.test(summary)
      const isSkippedRoutingOff = /\bstatus=skipped_routing_off\b/.test(summary)
      const isTerminalErrorNoop = /\bnoop=1\b/.test(summary) && /\bstatus=(diff|budget_exhausted|stopped|error)\b/.test(summary)
      await logSchedulerResult(env.KV, 'pg-mirror-parity', {
        status: isComplete ? 'success' : isSkippedRoutingOff ? 'skipped' : isTerminalErrorNoop ? 'error' : 'running',
        summary,
        duration_ms: Date.now() - startedAt,
        run_id: runId,
        run_date: runDate,
        ...(isTerminalErrorNoop ? { error: summary } : {}),
        alert_dedup_scope: mode,
      }, env)
    } catch (error: any) {
      const summary = error?.message ?? String(error)
      await logSchedulerResult(env.KV, 'pg-mirror-parity', {
        status: 'error',
        summary,
        duration_ms: Date.now() - startedAt,
        run_id: runId,
        run_date: runDate,
        error: String(error),
        alert_dedup_scope: mode,
      }, env)
      // SPEC §13-1 (CR r3 H1): Terminal outcomes (diff, budget_exhausted, stopped, non-retryable 4xx)
      // MUST log & alert without rethrowing, so UPDATE_QUEUE never redelivers 8x and corrupts totals.
      // Only transient errors (timeout, network_error, HTTP 5xx/429, continuation_dispatch_failed) rethrow.
      if (!isPgMirrorParityTerminalError(error)) {
        throw error
      }
    }
    return
  }

  if (msg.type === 'meta_learning_shadow_closure') {
    const triggerTime = msg.triggerTime
    const runId = msg.runId || `meta-learning-shadow-${triggerTime}`
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid meta-learning shadow date ${triggerTime}, skipping.`)
      return
    }

    const startedAt = Date.now()
    try {
      const { runMetaLearningShadowClosure } = await import('./postMarketChain')
      const summary = await runMetaLearningShadowClosure(env, {
        runDate: triggerTime,
        upstreamRunId: runId,
      })
      await logSchedulerResult(env.KV, 'meta-learning-shadow', {
        status: 'success',
        summary,
        duration_ms: Date.now() - startedAt,
        run_id: runId,
        run_date: triggerTime,
      }, env)
    } catch (error: any) {
      const summary = error?.message ?? String(error)
      await logSchedulerResult(env.KV, 'meta-learning-shadow', {
        status: 'error',
        summary,
        duration_ms: Date.now() - startedAt,
        run_id: runId,
        run_date: triggerTime,
        error: String(error),
      }, env)
      throw error
    }
    return
  }

  if (msg.type === 'strategy_decision_prefill') {
    const date = msg.triggerTime
    const producerRunId = String(msg.runId ?? '')
    const cursor = String(msg.cursorKey ?? '')
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date) || !producerRunId) {
      throw new Error('strategy_decision_prefill_identity_invalid')
    }
    const opsDb = databaseForDataDomain(env, 'ops')
    const learningDb = databaseForDataDomain(env, 'learning')
    const screener = await opsDb.prepare(`
      SELECT status, cursor_key FROM pipeline_stage_runs
       WHERE business_date=? AND stage='screener_v2'
    `).bind(date).first<{ status: string; cursor_key: string | null }>()
    if (screener?.status !== 'success' || screener.cursor_key !== producerRunId) {
      throw new Error(`strategy_decision_prefill_screener_lineage_invalid:${date}:${producerRunId}`)
    }
    const source = await learningDb.prepare(`
      SELECT reference_candidate_count, strategy_count, expected_cell_count
        FROM strategy_label_matrix_runs_v4
       WHERE signal_date=? AND producer_run_id=? AND status='ready'
    `).bind(date, producerRunId).first<{
      reference_candidate_count: number; strategy_count: number; expected_cell_count: number
    }>()
    if (!source || Number(source.reference_candidate_count) <= 0
      || Number(source.expected_cell_count) !== Number(source.reference_candidate_count) * Number(source.strategy_count)) {
      throw new Error(`strategy_decision_prefill_matrix_unready:${date}:${producerRunId}`)
    }
    const {
      materializeStrategyDecisionLogChunk,
      assertCanonicalStrategyDecisionGridParity,
    } = await import('./strategyLearning')
    const existing = await learningDb.prepare(`
      SELECT COUNT(*) AS row_count
        FROM strategy_decision_log d
       WHERE d.date=? AND EXISTS (
         SELECT 1 FROM selection_reference_snapshots_v1 r
          WHERE r.signal_date=d.date AND r.symbol=d.symbol
            AND r.producer_run_id=? AND r.hard_gate_passed=1
       )
    `).bind(date, producerRunId).first<{ row_count: number }>()
    if (Number(existing?.row_count ?? 0) === Number(source.expected_cell_count)) {
      await assertCanonicalStrategyDecisionGridParity(learningDb, {
        date, canonicalProducerRunId: producerRunId,
      })
      return
    }
    const chunk = await materializeStrategyDecisionLogChunk(learningDb, {
      date,
      afterSymbol: cursor,
      limit: STRATEGY_LEARNING_QUEUE_CHUNK_SIZE,
      candidateReferenceDb: learningDb,
      canonicalProducerRunId: producerRunId,
      artifactEnv: env,
      producerRunId: `strategy-decision-prefill:${producerRunId}:after=${encodeURIComponent(cursor || 'start')}`,
      dryRun: false,
    })
    if (chunk.has_more) {
      if (!chunk.next_cursor_symbol || chunk.next_cursor_symbol === cursor) {
        throw new Error(`strategy_decision_prefill_keyset_stalled:${date}:${cursor}`)
      }
      await env.UPDATE_QUEUE.send({
        type: 'strategy_decision_prefill',
        cursor: 0,
        cursorKey: chunk.next_cursor_symbol,
        triggerTime: date,
        runId: producerRunId,
      })
      return
    }
    await assertCanonicalStrategyDecisionGridParity(learningDb, {
      date, canonicalProducerRunId: producerRunId,
    })
    await logSchedulerResult(env.KV, 'strategy-decision-prefill', {
      status: 'success',
      summary: `canonical screener decisions persisted independently of downstream pipeline; expected_rows=${source.expected_cell_count}`,
      duration_ms: 0,
      run_id: producerRunId,
      run_date: date,
    })
    return
  }

  if (msg.type === 'strategy_learning_materialize') {
    const triggerTime = msg.triggerTime
    const runId = msg.runId || `strategy-learning-${triggerTime}`
    const requestedCursor = String(msg.cursorKey ?? '').trim()
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid strategy-learning date ${triggerTime}, skipping.`)
      return
    }
    const learningDb = databaseForDataDomain(env, 'learning')
    const opsDb = databaseForDataDomain(env, 'ops')
    const runStateDb = opsDb

    const {
      assertStrategyLearningLease,
      checkpointStrategyLearningPage,
      claimStrategyLearningPage,
      completeStrategyLearningRun,
      deferStrategyLearningFinalizer,
      failStrategyLearningRun,
      initializeStrategyLearningRun,
      isStrategyLearningLeaseLost,
      loadStrategyLearningRun,
      markStrategyLearningRunFinalized,
      recordStrategyLearningPolicyClosure,
      startStrategyLearningLeaseHeartbeat,
      STRATEGY_LEARNING_LEASE_SECONDS,
    } = await import('./strategyLearningRunState')
    const { createLearningReadPacingSharedState } = await import('./learningReadPacing')
    const {
      reconcileAndReleaseStrategyLearningFinalizedTelemetry,
      reconcileStrategyLearningFinalizedRetryFastPath,
    } = await import('./strategyLearningFinalizedTelemetry')
    const handleFinalizedRetry = async (
      finalizedState: Awaited<ReturnType<typeof loadStrategyLearningRun>>,
    ): Promise<boolean> => {
      const outcome = await reconcileStrategyLearningFinalizedRetryFastPath(
        runStateDb,
        env.KV,
        finalizedState,
        {
          attemptId: `${finalizedState?.canonical_run_id ?? runId}:telemetry-reconcile:${Date.now().toString(36)}`,
        },
      )
      if (outcome === 'not_finalized') return false
      if (outcome === 'no_live_telemetry_lease') {
        console.warn(
          `[Queue] strategy-learning finalized without live telemetry lease; root telemetry unchanged date=${triggerTime} run_id=${finalizedState?.canonical_run_id ?? runId}`,
        )
      } else if (outcome === 'authority_changed') {
        console.warn(
          `[Queue] strategy-learning finalized telemetry authority changed; root telemetry unchanged date=${triggerTime} run_id=${finalizedState?.canonical_run_id ?? runId}`,
        )
      } else {
        console.log(`[Queue] strategy-learning already complete date=${triggerTime} run_id=${finalizedState?.canonical_run_id ?? runId}`)
      }
      return true
    }

    const existingState = await loadStrategyLearningRun(runStateDb, triggerTime)
    if (await handleFinalizedRetry(existingState)) return

    const {
      finalizeStrategyLearningEvidenceV5,
      listStrategySpecsForLearning,
      materializeStrategyDecisionLogChunk,
      repairHistoricalStrategyDecisionGrid,
      seedDefaultStrategySpecRegistry,
      verifyOrRepairCanonicalStrategyDecisionGrid,
    } = await import('./strategyLearning')
    if (!requestedCursor) {
      await seedDefaultStrategySpecRegistry(learningDb)
    }
    const { specs } = await listStrategySpecsForLearning(learningDb)
    const { loadCanonicalScreenerRunIds } = await import('./historicalScreenerArtifactEvidence')
    const canonicalRunIds = await loadCanonicalScreenerRunIds(env, triggerTime)
    const canonicalProducerRunId = canonicalRunIds[triggerTime] ?? null
    const state = await initializeStrategyLearningRun(runStateDb, {
      businessDate: triggerTime,
      runId,
      strategyCount: specs.length,
      universeDb: learningDb,
      canonicalProducerRunId,
      productionAuthorityIntent: Boolean(msg.productionAuthorityIntent ?? msg.force),
    })
    if (await handleFinalizedRetry(state)) return
    if (state.status === 'error') {
      const { propagateStrategyLearningTerminalFailure } = await import('./strategyLearningRunState')
      await propagateStrategyLearningTerminalFailure(runStateDb, {
        businessDate: triggerTime, canonicalRunId: state.canonical_run_id,
      }, env.KV)
      // Terminal errors require an explicit repaired continuation, not a fresh
      // pagination run on every queue redelivery.
      return
    }
    const expectedCandidates = Math.max(0, Number(state.expected_candidates ?? 0))
    const expectedRows = Math.max(0, Number(state.expected_decision_rows ?? 0))
    const materializationAlreadyComplete = expectedCandidates > 0
      && expectedRows > 0
      && Number(state.processed_candidates) === expectedCandidates
      && Number(state.persisted_decision_rows) === expectedRows
    const durableCursor = String(state.cursor_symbol ?? '')
    if (requestedCursor && requestedCursor !== durableCursor) {
      console.log(`[Queue] stale strategy-learning cursor ignored date=${triggerTime} requested=${requestedCursor} durable=${durableCursor}`)
      return
    }
    const canonicalRunId = state.canonical_run_id
    const finalizerAttemptId = `${canonicalRunId}:finalize:${Date.now().toString(36)}`
    const leaseOwner = `${canonicalRunId}:lease:${crypto.randomUUID()}`
    const leaseIdentity = {
      businessDate: triggerTime,
      canonicalRunId,
      leaseOwner,
    }
    const claimed = await claimStrategyLearningPage(runStateDb, {
      ...leaseIdentity,
      cursorSymbol: durableCursor,
      leaseSeconds: STRATEGY_LEARNING_LEASE_SECONDS,
    })
    if (!claimed) {
      const leaseRetryAttempt = Math.max(0, Number(msg.leaseRetryAttempt ?? 0))
      if (leaseRetryAttempt >= 8) {
        throw new Error(`strategy_learning_lease_retry_exhausted:${triggerTime}:${durableCursor}`)
      }
      const delaySeconds = 60
      await env.UPDATE_QUEUE.send({
        ...msg,
        type: 'strategy_learning_materialize',
        cursor: 0,
        cursorKey: durableCursor,
        triggerTime,
        runId: canonicalRunId,
        leaseRetryAttempt: leaseRetryAttempt + 1,
      }, { delaySeconds } as any)
      // The lease holder owns the scheduler run log; a duplicate must not overwrite its progress.
      console.log(`[Queue] strategy-learning lease busy; durable retry scheduled date=${triggerTime} cursor=${durableCursor} attempt=${leaseRetryAttempt + 1}/8 delay_seconds=${delaySeconds}`)
      return
    }

    let materializationValidated = materializationAlreadyComplete
    let durableFinalized = false
    let finalizerHeartbeat: ReturnType<typeof startStrategyLearningLeaseHeartbeat> | null = null
    try {
      let chunk: Awaited<ReturnType<typeof materializeStrategyDecisionLogChunk>> | null = null
      if (!materializationAlreadyComplete) {
        chunk = await materializeStrategyDecisionLogChunk(learningDb, {
        date: triggerTime,
        afterSymbol: durableCursor,
        limit: STRATEGY_LEARNING_QUEUE_CHUNK_SIZE,
        candidateDb: opsDb,
        candidateReferenceDb: learningDb,
        recommendationDb: databaseForDataDomain(env, 'core'),
        marketDb: databaseForDataDomain(env, 'market'),
        canonicalProducerRunId: state.producer_run_id,
        dryRun: false,
        artifactEnv: env,
        producerRunId: `${canonicalRunId}:after=${encodeURIComponent(durableCursor || 'start')}`,
      })
      if (chunk.has_more && (!chunk.next_cursor_symbol || chunk.next_cursor_symbol === durableCursor)) {
        throw new Error(`strategy_learning_keyset_stalled:${durableCursor}`)
      }
      const checkpointed = await checkpointStrategyLearningPage(runStateDb, {
        ...leaseIdentity,
        previousCursor: durableCursor,
        nextCursor: chunk.next_cursor_symbol,
        processedCandidates: chunk.candidate_count,
        persistedRows: chunk.persisted_rows,
      })
      if (!checkpointed) throw new Error(`strategy_learning_checkpoint_conflict:${durableCursor}`)

      if (chunk.has_more) {
        await logSchedulerResult(env.KV, 'strategy-learning', {
          status: 'running',
          summary: `materialized keyset after=${durableCursor || 'start'} candidates=${chunk.candidate_count} decision_rows=${chunk.persisted_rows}; next=${chunk.next_cursor_symbol}`,
          duration_ms: 0,
          run_id: canonicalRunId,
          run_date: triggerTime,
        })
        await env.UPDATE_QUEUE.send({
          type: 'strategy_learning_materialize',
          cursor: 0,
          cursorKey: chunk.next_cursor_symbol,
          triggerTime,
          runId: canonicalRunId,
          force: Boolean(msg.force),
          policyMutationAllowed: msg.policyMutationAllowed,
          productionAuthorityIntent: state.production_authority_intent === 1,
          leaseRetryAttempt: 0,
        })
        return
      }

      materializationValidated = true
      await logSchedulerResult(env.KV, 'strategy-learning', {
        status: 'running',
        summary: `materialization complete candidates=${state.expected_candidates} decision_rows=${state.expected_decision_rows}; durable finalizer queued`,
        duration_ms: 0,
        run_id: canonicalRunId,
        run_date: triggerTime,
      })
      await env.UPDATE_QUEUE.send({
        type: 'strategy_learning_materialize',
        cursor: 0,
        cursorKey: chunk.next_cursor_symbol,
        triggerTime,
        runId: canonicalRunId,
        force: Boolean(msg.force),
        policyMutationAllowed: msg.policyMutationAllowed,
        productionAuthorityIntent: state.production_authority_intent === 1,
        leaseRetryAttempt: 0,
      })
      return
      }

      const finalizerSharedPacingState = createLearningReadPacingSharedState()
      await verifyOrRepairCanonicalStrategyDecisionGrid(learningDb, {
        date: triggerTime,
        canonicalProducerRunId: state.producer_run_id,
        assertLease: () => assertStrategyLearningLease(runStateDb, {
          ...leaseIdentity,
          leaseSeconds: STRATEGY_LEARNING_LEASE_SECONDS,
        }),
        pacing: { sharedState: finalizerSharedPacingState },
      })
      const coverage = await completeStrategyLearningRun(runStateDb, {
        ...leaseIdentity,
        evidenceDb: learningDb,
        leaseSeconds: STRATEGY_LEARNING_LEASE_SECONDS,
      })
      if (!coverage) {
        throw new Error(`strategy_learning_lease_lost:${triggerTime}:${canonicalRunId}:${leaseOwner}`)
      }
      materializationValidated = true
      finalizerHeartbeat = startStrategyLearningLeaseHeartbeat(runStateDb, {
        ...leaseIdentity,
        leaseSeconds: STRATEGY_LEARNING_LEASE_SECONDS,
      })
      const assertFinalizerLease = async (_stage: string): Promise<void> => finalizerHeartbeat!.assertActive()

      const productionAuthorityIntent = state.production_authority_intent === 1
      const { resolveStrategyLearningCompletionAuthority } = await import('./strategyLearningCompletionAuthority')
      const productionAuthority = productionAuthorityIntent
        ? await resolveStrategyLearningCompletionAuthority(env, {
            businessDate: triggerTime,
            canonicalRunId,
            producerRunId: String(state.producer_run_id ?? ''),
            specs,
          })
        : null
      const currentBusinessDateRun = productionAuthority?.allowed === true
      const runScope = productionAuthority?.runScope ?? 'historical_replay'
      const authorityReason = productionAuthority?.reason ?? 'durable_run_not_marked_production_eligible'
      if (productionAuthorityIntent && !currentBusinessDateRun) {
        throw new Error(`strategy_learning_production_authority_denied:${triggerTime}:${authorityReason}`)
      }
      const policyMutationAllowed = productionAuthorityIntent && currentBusinessDateRun
      const { openStrategyLearningFinalizerCache } = await import('./strategyLearningFinalizerCache')
      const {
        mode: finalizerCacheMode,
        stages: finalizerStageResults,
        persist: persistFinalizerStage,
      } = await openStrategyLearningFinalizerCache(env.KV, { runDate: triggerTime, canonicalRunId, policyMutationAllowed })
      const logFinalizerStage = async (stage: string, status: 'running' | 'cached' | 'success' | 'error', reason?: string): Promise<void> => {
        await logSchedulerResult(env.KV, 'strategy-learning', {
          status: status === 'error' ? 'error' : 'running',
          summary: `finalizer_stage=${stage} stage_status=${status} cache_mode=${finalizerCacheMode}${reason ? ` reason=${reason.slice(0, 500)}` : ''}`,
          duration_ms: 0,
          run_id: canonicalRunId,
          run_date: triggerTime,
          run_scope: runScope,
        })
      }
      const chainDurationMs = await resolveEveningChainClosureDurationMs(databaseForDataDomain(env, 'ops'), triggerTime)
      const {
        auditEveningChainEvidenceClosure,
        resolveExpectedMatureSignalDate,
        summarizeEveningChainEvidenceClosure,
      } = await import('./eveningChainEvidenceClosure')
      const historicalPriorityDate = await resolveExpectedMatureSignalDate(env, triggerTime)
      const { drainMatureSelectionEvidence } = await import('./matureSelectionEvidenceRecovery')
      let matureRecovery: Awaited<ReturnType<typeof drainMatureSelectionEvidence>>
      await assertFinalizerLease('mature_recovery')
      if (Object.prototype.hasOwnProperty.call(finalizerStageResults, 'mature_recovery')) {
        await logFinalizerStage('mature_recovery', 'cached')
        matureRecovery = finalizerStageResults.mature_recovery as typeof matureRecovery
      } else {
        const matureRecoveryStartedAt = Date.now()
        await logFinalizerStage('mature_recovery', 'running')
        matureRecovery = await drainMatureSelectionEvidence(env, triggerTime, {
          maxRecoveryDates: 4,
          maxBatches: 3,
        })
        await assertFinalizerLease('mature_recovery')
        await persistFinalizerStage('mature_recovery', matureRecovery)
        await assertFinalizerLease('mature_recovery')
        await logFinalizerStage(
          'mature_recovery', 'success', `duration_ms=${Date.now() - matureRecoveryStartedAt}`,
        )
      }
      let closureSummary = ''
      const { decisionEvidence, historicalEvidence, labels, marginalEdge, routeBackfillEligibility, rewards, policy, productionPolicy }
        = await finalizeStrategyLearningEvidenceV5(learningDb, triggerTime, {
          allowPromotion: policyMutationAllowed && !productionAuthority?.lateCompletion,
          persistPolicy: policyMutationAllowed,
          historicalPriorityDate,
          identityDb: databaseForDataDomain(env, 'core'),
          cachedStageResults: finalizerStageResults,
          assertLease: assertFinalizerLease,
          pacing: { sharedState: finalizerSharedPacingState },
          onStageTransition: logFinalizerStage,
          onStageComplete: persistFinalizerStage,
          resolveCanonicalScreenerRunIds: async (asOfDate) => {
            const { loadCanonicalScreenerRunIds } = await import('./historicalScreenerArtifactEvidence')
            return loadCanonicalScreenerRunIds(env, asOfDate)
          },
          resolveHistoricalRegime: async (signalDate) => {
            const { readHistoricalHmmRegimeFamily } = await import('./marketRegimeState')
            return readHistoricalHmmRegimeFamily(
              env.KV,
              signalDate,
              databaseForDataDomain(env, 'market'),
            )
          },
          resolveHistoricalArtifactEvidence: async (signalDate, producerRunId) => {
            const { loadHistoricalScreenerArtifactEvidence } = await import('./historicalScreenerArtifactEvidence')
            return loadHistoricalScreenerArtifactEvidence(env, signalDate, producerRunId)
          },
          repairHistoricalDecisionGrid: (signalDate, producerRunId, pacedDb) => repairHistoricalStrategyDecisionGrid(
            pacedDb ?? learningDb,
            {
              date: signalDate,
              canonicalProducerRunId: producerRunId,
            },
          ),
          beforePromotion: async ({ learningDb: pacedLearningDb }) => {
            const closureAudit = await auditEveningChainEvidenceClosure(
              env,
              triggerTime,
              String(state.producer_run_id ?? ''),
              { requireSectorBreadth: policyMutationAllowed, learningDb: pacedLearningDb },
            )
            closureSummary = summarizeEveningChainEvidenceClosure(closureAudit)
            return closureSummary
          },
        })
      if (!closureSummary && typeof finalizerStageResults.before_promotion === 'string') {
        closureSummary = finalizerStageResults.before_promotion
      }
      if (!closureSummary) throw new Error('evening_chain_evidence_closure_callback_missing')
      if (policyMutationAllowed && (!policy || !productionPolicy)) {
        throw new Error(`strategy_learning_live_policy_closure_missing:${triggerTime}`)
      }
      const policyClosureStatus = policyMutationAllowed ? 'materialized' : 'evidence_only'
      const policyClosureReason = policyMutationAllowed
        ? `live_canonical:${authorityReason}`
        : `historical_replay:${authorityReason}`
      await assertFinalizerLease('policy_closure')
      const policyClosureRecorded = await recordStrategyLearningPolicyClosure(runStateDb, {
        ...leaseIdentity,
        status: policyClosureStatus,
        reason: `${policyClosureReason} ${closureSummary.match(/historical_excluded=\S+/)?.[0] ?? 'historical_excluded=none'}`,
      })
      if (!policyClosureRecorded) {
        throw new Error(`strategy_learning_policy_closure_fence_lost:${triggerTime}:${canonicalRunId}`)
      }
      const summary = [
      `materialized_complete candidates=${coverage.candidateRows}/${coverage.expectedCandidates} rows=${coverage.decisionRows}/${coverage.expectedRows}`,
      `last_candidates=${chunk?.candidate_count ?? 0}`,
      `last_decision_rows=${chunk?.persisted_rows ?? 0}`,
      `mature_recovery=${matureRecovery.summary}`,
      `selection_decisions=${decisionEvidence.finalSignalRows}/${decisionEvidence.referenceRows}`,
      `selection_ev_owner=${decisionEvidence.evOwnerRows}`,
      `strategy_pit_rebuild=${historicalEvidence.successfulDates}/${historicalEvidence.attemptedDates}`,
      `strategy_pit_blocked=${historicalEvidence.blockedDates}`,
      `selection_labels=${labels.persisted_rows}`,
      `selection_pending=${labels.pending_rows}`,
      `selection_unavailable=${labels.unavailable_rows}`,
      `strategy_edge=${marginalEdge.status}:eligible=${marginalEdge.eligibleStrategies}:dates=${marginalEdge.sampleDates}`,
      `route_backfill_eligible=${routeBackfillEligibility.filter((row) => row.status === 'eligible').length}`,
      `route_backfill_unavailable=${routeBackfillEligibility.filter((row) => row.status === 'unavailable').length}`,
      `route_backfill_pending=${routeBackfillEligibility.filter((row) => row.status === 'pending_maturity').length}`,
      `reward_source_rows=${rewards.source_rows}`,
      `reward_rows=${rewards.persisted_rows}`,
      `policy=${policy ? policy.policy_state.status : R33_MONTHLY_PROMOTION_DESIGN_DISABLED}`,
      `production_policy=${productionPolicy ? productionPolicy.state.status : R33_MONTHLY_PROMOTION_DESIGN_DISABLED}`,
      `evidence_closure=${closureSummary}`,
      `run_scope=${runScope}`,
      `production_authority=${authorityReason}`,
      `late_completion=${productionAuthority?.lateCompletion === true}`,
      `production_authority_intent=${productionAuthorityIntent}`,
      `policy_mutation=${policyMutationAllowed}`,
      `policy_closure=${policyClosureStatus}`,
      ].join(' ')

      await assertFinalizerLease('finalize')
      const finalized = await markStrategyLearningRunFinalized(runStateDb, leaseIdentity)
      if (!finalized) {
        const deferred = await deferStrategyLearningFinalizer(runStateDb, {
          ...leaseIdentity,
          error: `strategy_learning_finalize_authority_lost:${triggerTime}:${canonicalRunId}`,
        })
        if (!deferred) {
          throw new Error(`strategy_learning_lease_lost:${triggerTime}:${canonicalRunId}:${leaseOwner}`)
        }
        console.warn(`[Queue] strategy-learning finalizer lost post-verify authority date=${triggerTime} run_id=${canonicalRunId}`)
        return
      }
      durableFinalized = true
      const telemetryFinalized = await reconcileAndReleaseStrategyLearningFinalizedTelemetry(
        runStateDb,
        env.KV,
        leaseIdentity,
        {
          runDate: triggerTime,
          canonicalRunId,
          summary,
          durationMs: chainDurationMs,
          attemptId: finalizerAttemptId,
          runScope,
        },
      )
      if (!telemetryFinalized) {
        throw new Error(`strategy_learning_finalized_telemetry_authority_lost:${triggerTime}:${canonicalRunId}`)
      }
      if (currentBusinessDateRun) {
        try {
          const { enqueueNextDataDomainShadowBackfill } = await import('./dataDomainShadowBackfillDrain')
          const next = await enqueueNextDataDomainShadowBackfill(env, { runDate: triggerTime })
          await logSchedulerResult(env.KV, 'data-domain-shadow-backfill-next', {
            status: next.caughtUp ? 'success' : next.queued ? 'triggered' : 'running',
            summary: next.caughtUp
              ? 'post-chain coordinator all_domains_caught_up=true'
              : `post-chain coordinator domain=${next.domain} queued=${next.queued} run_id=${next.runId}`,
            duration_ms: 0,
            run_id: canonicalRunId,
            run_date: triggerTime,
            run_scope: 'derived',
          }, env)
        } catch (backfillError) {
          const backfillMessage = backfillError instanceof Error
            ? backfillError.message
            : String(backfillError)
          console.error('[Queue] post-chain data-domain backfill enqueue failed:', backfillError)
          await logSchedulerResult(env.KV, 'data-domain-shadow-backfill-next', {
            status: 'error',
            summary: `post-chain coordinator enqueue failed: ${backfillMessage}`,
            error: backfillMessage,
            duration_ms: 0,
            run_id: canonicalRunId,
            run_date: triggerTime,
            run_scope: 'derived',
          }, env)
        }
      }
      return
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error)
      if (durableFinalized) throw error
      if (isStrategyLearningLeaseLost(error)) {
        console.warn(`[Queue] strategy-learning lease lost; queue retry required date=${triggerTime} run_id=${canonicalRunId}`)
        throw error
      }
        const { isStrategyLearningTerminalFailure, propagateStrategyLearningTerminalFailure }
          = await import('./strategyLearningRunState')
        const terminalPolicyClosureFailure = isStrategyLearningTerminalFailure(error)
      // PV1105: a page that hit D1 overload (11/17, 11/18) failed the whole run. Hand it back at its
      // durable cursor and retry after a backoff; the budget is per run, counted once the release holds.
      let failureMessage = errorMessage
      if (!materializationValidated && !terminalPolicyClosureFailure) {
        const {
          isTransientD1Overload,
          STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES: maxRetries,
          strategyLearningMaterializeTransientDelaySeconds,
        } = await import('./strategyLearningRecoveryWatchdog')
        if (isTransientD1Overload(error)) {
          const retryKey = `strategy-learning:materialize-transient-retries:${triggerTime}:${canonicalRunId}`
          const retries = Number.parseInt((await env.KV.get(retryKey)) ?? '0', 10) || 0
          if (retries < maxRetries) {
            const retry = retries + 1
            const delaySeconds = strategyLearningMaterializeTransientDelaySeconds(retry)
            const { STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX, releaseStrategyLearningPageForRetry }
              = await import('./strategyLearningRunState')
            // released_at is kept in the error: later deliveries rewrite updated_at, the watchdog gate must not drift.
            const released = await releaseStrategyLearningPageForRetry(runStateDb, {
              ...leaseIdentity,
              error: `${STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX}${retry}/${maxRetries}:at=${Date.now()}:${errorMessage}`,
            })
            if (!released) {
              console.warn(`[Queue] strategy-learning transient release fence lost; queue retry required date=${triggerTime} run_id=${canonicalRunId}`)
              throw error
            }
            await env.KV.put(retryKey, String(retry), { expirationTtl: 7 * 86_400 })
            await env.UPDATE_QUEUE.send({
              type: 'strategy_learning_materialize',
              cursor: 0,
              cursorKey: durableCursor,
              triggerTime,
              runId: canonicalRunId,
              force: Boolean(msg.force),
              policyMutationAllowed: msg.policyMutationAllowed,
              productionAuthorityIntent: state.production_authority_intent === 1,
              leaseRetryAttempt: 0,
            }, { delaySeconds } as any)
            await logSchedulerResult(env.KV, 'strategy-learning', {
              status: 'running',
              summary: `transient D1 error; page released cursor=${durableCursor || 'start'} retry=${retry}/${maxRetries} delay_seconds=${delaySeconds}: ${errorMessage.slice(0, 300)}`,
              duration_ms: 0,
              run_id: canonicalRunId,
              run_date: triggerTime,
            })
            return
          }
          failureMessage = `strategy_learning_materialize_transient_exhausted:retries=${retries}:${errorMessage}`
        }
      }
        const transitioned = materializationValidated && !terminalPolicyClosureFailure
          ? await deferStrategyLearningFinalizer(runStateDb, {
              ...leaseIdentity,
              error: errorMessage,
          })
        : await failStrategyLearningRun(runStateDb, {
            ...leaseIdentity,
          error: failureMessage,
        })
      if (!transitioned) {
        console.warn(`[Queue] strategy-learning terminal fence lost; queue retry required date=${triggerTime} run_id=${canonicalRunId}`)
        throw error
      }
      if (terminalPolicyClosureFailure || !materializationValidated) {
        await propagateStrategyLearningTerminalFailure(runStateDb, {
          businessDate: triggerTime, canonicalRunId,
        }, env.KV, { postVerifyEntryWrittenByCaller: true })
      }
      await Promise.allSettled([
        logSchedulerResult(env.KV, 'strategy-learning', {
          status: 'error', summary: errorMessage, error: errorMessage, duration_ms: 0,
          run_id: canonicalRunId, attempt_id: finalizerAttemptId, run_date: triggerTime,
        }),
        logSchedulerResult(env.KV, 'post-verify-chain', {
          status: 'error', summary: `strategy-learning finalizer blocked: ${errorMessage}`,
          error: errorMessage, duration_ms: 0, run_id: canonicalRunId,
          attempt_id: finalizerAttemptId, run_date: triggerTime,
        }),
        logSchedulerResult(env.KV, 'evening-chain', {
          status: 'error', summary: `root chain blocked by strategy-learning evidence audit: ${errorMessage}`,
          error: errorMessage, duration_ms: 0, run_id: canonicalRunId,
          attempt_id: finalizerAttemptId, run_date: triggerTime,
        }),
      ])
      // The run row now holds the failure, so a queue redelivery would only rerun the
      // finalizer on learning-db; the recovery watchdog owns deferred retries. Outside its
      // lookback nothing would retry, so a manual replay keeps the queue retry.
      const { isStrategyLearningRecoveryWindowDate } = await import('./strategyLearningRecoveryWatchdog')
      if (!(await isStrategyLearningRecoveryWindowDate(env, triggerTime))) throw error
      console.error(`[Queue] strategy-learning ${terminalPolicyClosureFailure || !materializationValidated ? 'failed' : 'deferred to watchdog'}; acknowledged date=${triggerTime} run_id=${canonicalRunId}: ${errorMessage}`)
      return
    } finally {
      await finalizerHeartbeat?.stop()
    }
  }

  if (msg.type === 'source_readiness_retry') {
    const triggerTime = msg.triggerTime
    const attempt = Number.isFinite(msg.attempt) ? Number(msg.attempt) : 1
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid source readiness retry date ${triggerTime}, skipping.`)
      return
    }

    try {
      const officialMarketSummary = await refreshOfficialMarketSummaryIfMissing(env, triggerTime, Date.now())
      if (officialMarketSummary?.startsWith('official_market_summary_waiting=')) {
        throw new Error(officialMarketSummary)
      }
      const readiness = await checkEveningChainSourceReadiness(env, triggerTime)
      if (hasFinLabRefreshableMissing(readiness)) {
        // Past the cutoff one more FinLab refetch per date (a publication just before it), then terminal.
        // The budget is claimed first and given back unless the run actually dispatched FinLab.
        const postCutoff = finLabLateRetryCutoffPassed(triggerTime)
        const refetchKey = finLabPostCutoffRefetchKey(triggerTime)
        let finlabRunBefore: string | undefined
        if (postCutoff) {
          if (await env.KV.get(refetchKey)) {
            await finLabCanonicalCutoffTerminal(env, triggerTime, 'refetch_cap', readiness.summary)
            return
          }
          // No watchdog run is left to close a refetch dispatched this late (the date's last window, or a retry
          // of a date already past its midnight), so the date ends here at the cutoff, with no refetch sent.
          if (finLabNoWatchdogRunLeft(triggerTime)) {
            await finLabCanonicalCutoffTerminal(env, triggerTime, 'cutoff',
              `post-cutoff FinLab refetch not sent ${finLabWatchdogFinalWindow(triggerTime) ? "in the date's last watchdog window" : 'after the date ended'}; ${readiness.summary}`)
            return
          }
          await env.KV.put(refetchKey, new Date().toISOString(), { expirationTtl: 2 * 86400 })
          finlabRunBefore = (await readSchedulerRunLog(env, 'finlab-v4-backfill', triggerTime))?.run_id
        }
        let retrySummary: string
        try {
          retrySummary = await runDailyUpdate(env, true, triggerTime)
        } catch (error) {
          if (!postCutoff) throw error
          const after = await readSchedulerRunLog(env, 'finlab-v4-backfill', triggerTime)
          // Failed before any dispatch (e.g. a transient D1 error): the budget is not spent; the queue retries.
          if (!finLabRunIdAdvanced(finlabRunBefore, after?.run_id)) {
            await env.KV.delete(refetchKey)
            throw error
          }
          // A dispatch was attempted: the date closes here (no queue redelivery loop). A recorded refusal never
          // ran FinLab, gives the budget back and ends at the cutoff; otherwise it may have gone out, so it keeps
          // the budget (refetch_cap) and its callback can still continue.
          const reason = error instanceof Error ? error.message : String(error)
          if (after?.status === 'error') {
            await env.KV.delete(refetchKey)
            await finLabCanonicalCutoffTerminal(env, triggerTime, 'cutoff', `post-cutoff FinLab refetch could not be dispatched: ${reason}`)
          } else {
            await finLabCanonicalCutoffTerminal(env, triggerTime, 'refetch_cap',
              `post-cutoff FinLab refetch run_id=${after?.run_id} not recorded as refused (may have gone out); follow-up failed: ${reason}`)
          }
          return
        }
        if (postCutoff && !finLabRunIdAdvanced(finlabRunBefore, (await readSchedulerRunLog(env, 'finlab-v4-backfill', triggerTime))?.run_id)) {
          await env.KV.delete(refetchKey)
        }
        await logSchedulerResult(env.KV, 'evening-chain', {
          status: 'running',
          summary: `canonical source retry dispatched for ${triggerTime}; ${retrySummary}`,
          duration_ms: 0,
          run_date: triggerTime,
        })
        return
      }
      const bulkSummary = await runBulkFetch(env, false, triggerTime)
      if (bulkSummary.startsWith('source waiting;')) {
        await logSchedulerResult(env.KV, 'evening-chain', {
          status: 'running',
          summary: `source retry still waiting for ${triggerTime}; ${bulkSummary}`,
          duration_ms: 0,
          run_date: triggerTime,
        })
        return
      }
      await runQueueUpdate(env, triggerTime, false)
      await logSchedulerResult(env.KV, 'evening-chain', {
        status: 'running',
        summary: `source became ready for ${triggerTime}; ${bulkSummary}; indicator queue accepted`,
        duration_ms: 0,
        run_date: triggerTime,
      })
    } catch (e) {
      if (!isBulkPriceSourceNotReady(e)) throw e
      const message = e instanceof Error ? e.message : String(e)
      // Past the cutoff a chain started earlier ends here instead of rescheduling.
      if (finLabLateRetryCutoffPassed(triggerTime)) {
        await finLabCanonicalCutoffTerminal(env, triggerTime, 'official_source', message)
        return
      }
      await scheduleSourceReadinessRetry(env, triggerTime, attempt, message)
    }
    return
  }

  if (msg.type === 'chip_reconcile_retry') {
    await handleChipReconcileRetryMessage(env, msg)
    return
  }

  if (msg.type === 'news_batch') {
    const stocks = (msg.newsStocks ?? []).filter((stock) => stock?.id && stock?.symbol)
    if (!stocks.length) {
      console.log(`[Queue] News batch empty for ${msg.triggerTime}, skipping.`)
      return
    }

    let crawled = 0
    await runBounded(stocks, NEWS_BATCH_CONCURRENCY, async (stock) => {
      try {
        await crawlAndStoreNews(databaseForDataDomain(env, 'market'), stock)
        crawled++
      } catch (e) {
        console.warn(`[Queue] News crawl failed ${stock.symbol}:`, e)
      }
    })
    console.log(`[Queue] News batch complete: ${crawled}/${stocks.length} stocks for ${msg.triggerTime}`)
    return
  }

  if (msg.type === 'finalize_update') {
    const triggerTime = msg.triggerTime
    const runId = msg.runId || `${triggerTime}-single`
    const shardCount = Number.isFinite(msg.shardCount) && Number(msg.shardCount) > 0 ? Number(msg.shardCount) : 1
    const attempt = Number.isFinite(msg.attempt) ? Number(msg.attempt) : 1
    const continuationAttempt = Number.isFinite(msg.continuationAttempt)
      ? Number(msg.continuationAttempt)
      : 1
    const { readIndicatorShardsDone } = await import('./indicatorShardLedger')
    const doneCount = (await readIndicatorShardsDone(env, triggerTime, runId, shardCount)).length

    if (doneCount >= shardCount) {
      const carried = parseIndicatorFinalizeProgress(msg.finalizeProgress)
      const hopStage = normalizeIndicatorFinalizeStage(msg.finalizeStage)
      const hop = hopStage && typeof msg.finalizeLeaseOwner === 'string' && msg.finalizeLeaseOwner
        ? { stage: hopStage, leaseOwner: msg.finalizeLeaseOwner, progress: carried }
        : null
      await finalizeUpdateChain(env, deps, triggerTime, runId, shardCount, continuationAttempt, hop, carried)
      return
    }

    await logSchedulerResult(env.KV, 'indicator-queue', {
      status: 'running',
      summary: `indicator queue finalize wait ${doneCount}/${shardCount} for ${triggerTime}; run_id=${runId}; attempt=${attempt}`,
      duration_ms: 0,
      run_id: runId,
      run_date: triggerTime,
    })

    if (attempt < FINALIZE_RECHECK_MAX_ATTEMPTS) {
      await env.UPDATE_QUEUE.send({
        type: 'finalize_update',
        cursor: 0,
        triggerTime,
        runId,
        shardCount,
        attempt: attempt + 1,
        continuationAttempt,
      }, { delaySeconds: Math.ceil(FINALIZE_RECHECK_DELAY_MS / 1000) })
      return
    }

    throw new Error(`indicator queue finalize timed out for ${triggerTime}; run_id=${runId}; done=${doneCount}/${shardCount}`)
  }

  if (msg.type === 'post_screener_pipeline') {
    const triggerTime = msg.triggerTime
    const runId = msg.runId || `${triggerTime}-post-screener`
    if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
      console.log(`[Queue] Invalid post-screener continuation date ${triggerTime}, skipping.`)
      return
    }
    const { POST_SCREENER_CONTINUATION_STAGE } = await import('./postScreenerContinuation')
    const state = await enqueuePipelineStage(databaseForDataDomain(env, 'ops'), {
      businessDate: triggerTime,
      stage: POST_SCREENER_CONTINUATION_STAGE,
      runId,
      resumeWaiting: true,
      adoptRunIdOnResume: false,
    })
    if (state.row.canonical_run_id !== runId) {
      console.warn(
        `[Queue] Ignored stale post-screener continuation date=${triggerTime} incoming=${runId} canonical=${state.row.canonical_run_id}`,
      )
      return
    }
    const ownerId = `${runId}:post-screener:${crypto.randomUUID()}`
    const claimed = await claimPipelineStage(databaseForDataDomain(env, 'ops'), {
      businessDate: triggerTime,
      stage: POST_SCREENER_CONTINUATION_STAGE,
      ownerId,
      canonicalRunId: runId,
      leaseSeconds: 300,
    })
    if (!claimed) {
      console.log(`[Queue] Duplicate post-screener continuation ignored date=${triggerTime} run_id=${runId}`)
      return
    }
    const identity = {businessDate:triggerTime,stage:POST_SCREENER_CONTINUATION_STAGE,canonicalRunId:runId,leaseOwner:ownerId}
    const heartbeat = startPipelineStageLeaseHeartbeat(databaseForDataDomain(env,'ops'),{...identity,leaseSeconds:300})
    const guard = async (phase?: string) => {
      await heartbeat.assertActive(phase)
      await databaseForDataDomain(env,'ops').prepare(`UPDATE pipeline_stage_runs SET cursor_key=?,updated_at=CURRENT_TIMESTAMP
        WHERE business_date=? AND stage=? AND canonical_run_id=? AND lease_owner=? AND lease_expires_at>=CURRENT_TIMESTAMP`)
        .bind(phase??'post_screener',triggerTime,POST_SCREENER_CONTINUATION_STAGE,runId,ownerId).run()
    }
    try {
      await continuePostScreenerPipeline(env, deps, triggerTime, runId, false, guard)
      await guard('post_screener:complete')
      const closed = await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime,
        stage: POST_SCREENER_CONTINUATION_STAGE,
        canonicalRunId: runId,
        leaseOwner: ownerId,
        status: 'success',
      })
      if (!closed) throw new Error('post_screener_completion_stale_owner')
    } catch (error) {
      if (heartbeat.leaseError()) throw error
      await markPipelineStageFenced(databaseForDataDomain(env, 'ops'), {
        businessDate: triggerTime,
        stage: POST_SCREENER_CONTINUATION_STAGE,
        canonicalRunId: runId,
        leaseOwner: ownerId,
        status: 'error',
        error: error instanceof Error ? error.message : String(error),
      })
      throw error
    } finally { await heartbeat.stop() }
    return
  }

  if (msg.type === 's12_intraday_setup_watch_complete') {
    const triggerTime = String(msg.triggerTime ?? '').slice(0, 10)
    const runId = msg.runId || `s12-intraday-setup-watch-${triggerTime}-deprecated`
    console.log(
      `[Queue] Deprecated S12 intraday setup-watch completion drained without serving side effects date=${triggerTime} run_id=${runId}`,
    )
    return
  }


  if (msg.type === 's12_structure_batch_complete') {
    const triggerTime = String(msg.triggerTime ?? '').slice(0, 10)
    const runId = msg.runId || `s12-structure-batch-${triggerTime}-deprecated`
    console.log(
      `[Queue] Deprecated S12 serving batch completion drained without pipeline continuation date=${triggerTime} run_id=${runId}`,
    )
    return
  }

  if (msg.type === 's12_candidate_snapshot_chunk') {
    const triggerTime = String(msg.triggerTime ?? '').slice(0, 10)
    const runId = msg.runId || `s12-candidate-snapshot-${triggerTime}-deprecated`
    console.log(
      `[Queue] Deprecated S12 candidate snapshot message drained without serving side effects date=${triggerTime} run_id=${runId}`,
    )
    return
  }

  if (msg.type === 's12_research_recovery' || msg.type === 's12_replay_backfill_chunk') {
    // S12 research recovery and replay were retired on 2026-12-02. A message queued before that deploy
    // (manual trigger, delayed recovery, lease retry, legacy-L4 lifecycle dispatch) is acknowledged
    // without work, so it neither retries nor writes learning or lifecycle rows.
    const triggerTime = String(msg.triggerTime ?? '').slice(0, 10)
    console.log(`[Queue] Retired S12 ${msg.type} drained without work date=${triggerTime} run_id=${msg.runId || 'missing'}`)
    return
  }

  const { cursor, triggerTime } = msg
  const shardIndex = Number.isFinite(msg.shardIndex) ? Number(msg.shardIndex) : 0
  const shardCount = Number.isFinite(msg.shardCount) && Number(msg.shardCount) > 0 ? Number(msg.shardCount) : 1

  if (!/^\d{4}-\d{2}-\d{2}$/.test(triggerTime)) {
    console.log(`[Queue] Invalid update trigger date ${triggerTime}, skipping.`)
    return
  }

  const { results: batch } = await databaseForDataDomain(env, 'core').prepare(
    `SELECT id, symbol, market, name, in_current_watchlist
       FROM stocks
      WHERE ${UPDATE_UNIVERSE_WHERE}
        AND id > ?
        AND (id % ?) = ?
      ORDER BY id ASC
      LIMIT ?`,
  ).bind(cursor, shardCount, shardIndex, UPDATE_BATCH_SIZE + 1).all<any>()
  const currentBatch = batch.slice(0, UPDATE_BATCH_SIZE)
  const hasMore = batch.length > UPDATE_BATCH_SIZE

  if (currentBatch.length === 0) {
    console.log(`[Queue] Shard ${shardIndex + 1}/${shardCount} complete with no remaining stocks.`)
    await markShardComplete(msg, env, deps)
    return
  }

  console.log(`[Queue] Update batch: ${currentBatch.length} stocks (cursor=${cursor}, shard=${shardIndex + 1}/${shardCount}, hasMore=${hasMore})`)

  const marketDb = databaseForDataDomain(env, 'market')
  const thinWatchlistStockIds = await loadThinWatchlistStockIds(marketDb, currentBatch)
  const watchlistNewsStocks: UpdateStockRow[] = []
  const failedStockIds: number[] = []
  const failedStockIdSet = new Set<number>()
  const preparedUpserts: Array<{ stockId: number; stmt: D1PreparedStatement } | null> =
    new Array(currentBatch.length).fill(null)

  if (thinWatchlistStockIds.size > 0) {
    const thinStocks = currentBatch.filter((stock) => thinWatchlistStockIds.has(Number(stock.id)))
    await runBounded(thinStocks, INDICATOR_BATCH_CONCURRENCY, async (stock) => {
      try {
        await fetchAndStoreStockData(marketDb, env.KV, stock, env.FINMIND_TOKEN)
      } catch (e) {
        const stockId = Number(stock.id)
        failedStockIds.push(stockId)
        failedStockIdSet.add(stockId)
        console.error(`[Queue] Failed ${stock.symbol}:`, e)
      }
    })
  }

  // Batch per-stock AS_OF price reads in one D1 round-trip (same <=70 rows/stock as single reads,
  // avoiding IN+window scan blowup while locking asOfDate=triggerTime for historical backfills).
  const prefetchedPricesByStockId = new Map<number, IndicatorPriceRow[]>()
  const priceReadTargets = currentBatch.filter((stock) => !failedStockIdSet.has(Number(stock.id)))
  if (priceReadTargets.length > 0) {
    try {
      const readResults = await marketDb.batch<IndicatorPriceRow>(
        priceReadTargets.map((stock) => buildIndicatorPriceReadStatement(marketDb, Number(stock.id), triggerTime)),
      )
      if (Array.isArray(readResults) && readResults.length === priceReadTargets.length) {
        for (let i = 0; i < priceReadTargets.length; i++) {
          const res = readResults[i]
          if (res?.success === true && Array.isArray(res.results)) {
            prefetchedPricesByStockId.set(Number(priceReadTargets[i].id), res.results)
          }
        }
      }
    } catch {
      // Fall back to per-stock reads inside runBounded so a single-stock read error stays isolated.
    }
  }

  await runBounded(currentBatch, INDICATOR_BATCH_CONCURRENCY, async (stock, index) => {
    const stockId = Number(stock.id)
    if (failedStockIdSet.has(stockId)) return
    try {
      const stmt = await prepareIndicatorUpsert(
        marketDb,
        stock.id,
        triggerTime,
        prefetchedPricesByStockId.get(stockId),
      )
      if (stmt) {
        preparedUpserts[index] = { stockId, stmt }
      }
      // Per-stock news is the US Yahoo path only; Taiwan news is ingested market-wide by tw-news-ingest.
      if (Number(stock.in_current_watchlist ?? 0) === 1 && String(stock.market ?? '').toUpperCase() === 'US') {
        watchlistNewsStocks.push({
          id: stock.id,
          symbol: stock.symbol,
          market: stock.market ?? null,
          name: stock.name ?? null,
          in_current_watchlist: stock.in_current_watchlist ?? null,
        })
      }
    } catch (e) {
      failedStockIds.push(stockId)
      failedStockIdSet.add(stockId)
      console.error(`[Queue] Failed ${stock.symbol}:`, e)
    }
  })

  const upsertsToWrite = preparedUpserts.filter(
    (entry): entry is { stockId: number; stmt: D1PreparedStatement } => entry !== null,
  )
  if (upsertsToWrite.length > 0) {
    const writeStockIds = upsertsToWrite.map((entry) => entry.stockId).sort((a, b) => a - b)
    let writeResults: D1Result[]
    try {
      writeResults = await marketDb.batch(upsertsToWrite.map((entry) => entry.stmt))
    } catch (e) {
      throw new Error(
        `indicator_batch_write_failed:${writeStockIds.length}:stock_ids=${writeStockIds.join(',')}`,
        { cause: e },
      )
    }
    if (
      !Array.isArray(writeResults)
      || writeResults.length !== upsertsToWrite.length
      || writeResults.some((row) => row?.success !== true)
    ) {
      const ackCause = new Error(
        `indicator_batch_write_ack_incomplete:${Array.isArray(writeResults) ? writeResults.length : 0}/${upsertsToWrite.length}`,
      )
      throw new Error(
        `indicator_batch_write_failed:${writeStockIds.length}:stock_ids=${writeStockIds.join(',')}`,
        { cause: ackCause },
      )
    }
  }

  // Do not advance the shard past failed stocks; retain the existing message failure policy.
  if (failedStockIds.length) {
    throw new Error(`indicator_batch_failed:${failedStockIds.length}:stock_ids=${failedStockIds.sort((a, b) => a - b).join(',')}`)
  }

  const lastId = currentBatch[currentBatch.length - 1].id

  if (watchlistNewsStocks.length) {
    await env.NEWS_QUEUE.send({
      type: 'news_batch',
      cursor: lastId,
      triggerTime,
      runId: msg.runId,
      newsStocks: watchlistNewsStocks,
    })
    console.log(`[Queue] News batch queued: ${watchlistNewsStocks.length} watchlist stocks (shard=${shardIndex + 1}/${shardCount})`)
  }

  await recordIndicatorQueueBatchProgress(env, msg, Number(lastId), hasMore)

  if (hasMore) {
    await env.UPDATE_QUEUE.send({
      type: 'update_batch',
      cursor: lastId,
      triggerTime,
      runId: msg.runId,
      shardIndex,
      shardCount,
    })
    console.log(`[Queue] Next shard batch queued (cursor=${lastId}, shard=${shardIndex + 1}/${shardCount})`)
    return
  }

  await markShardComplete(msg, env, deps)
}

// ============================================================================
// Card #955 Item B (955-wait) — Additive PG-Native SQL Constants & Builders
// (0 deleted lines; D1 execution path untouched byte-for-byte)
//
// Shared write-lock contract (SPEC 12/25 & 12/26):
//   - market.financials (sole repo writer): all 4 writes acquire
//     UPDATE_ORCHESTRATOR_LOCK_TIMEOUT_PG_SQL + UPDATE_ORCHESTRATOR_FINANCIALS_ADVISORY_LOCK_PG_SQL($stock_id)
//     (and standalone UPDATE_ORCHESTRATOR_FINANCIALS_ROW_LOCK_PG_SQL before MAX(period)/NOT EXISTS writes).
//   - runMarketStatements() puts 50 statements (several stocks) in one transaction, in source order. Take every
//     stock's lock first with UPDATE_ORCHESTRATOR_FINANCIALS_BATCH_ADVISORY_LOCK_PG_SQL($1 = JSON array of stock ids);
//     locking per statement deadlocks when two runs list the stocks in a different order (40P01).
//   - The lock parameter is the stock id. It is NOT $1 of the UPDATE (there it is the 4th bind).
// ============================================================================

export const UPDATE_ORCHESTRATOR_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const UPDATE_ORCHESTRATOR_FINANCIALS_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('market:financials:' || $1::text, 0))"

export const UPDATE_ORCHESTRATOR_FINANCIALS_BATCH_ADVISORY_LOCK_PG_SQL = `
SELECT pg_advisory_xact_lock(hashtextextended('market:financials:' || ids.stock_id::text, 0))
  FROM (SELECT DISTINCT value::bigint AS stock_id
          FROM jsonb_array_elements_text($1::jsonb)
         ORDER BY 1 ASC) AS ids
`.trim()

export const UPDATE_ORCHESTRATOR_FINANCIALS_ROW_LOCK_PG_SQL = `
SELECT id, period
  FROM market.financials
 WHERE stock_id = $1
   AND period LIKE '%Q%'
 ORDER BY period ASC, id ASC
 FOR UPDATE
`.trim()

const FINLAB_CANONICAL_LATEST_DATE_PG_SQL_BY_TABLE: Readonly<Record<string, string>> = {
  canonical_market_daily: 'SELECT MAX(date) AS latest_date FROM market.canonical_market_daily',
  canonical_chip_daily: 'SELECT MAX(date) AS latest_date FROM market.canonical_chip_daily',
  canonical_institutional_amount_daily: 'SELECT MAX(date) AS latest_date FROM market.canonical_institutional_amount_daily',
}

const FINLAB_CANONICAL_COUNT_PG_SQL_BY_TABLE: Readonly<Record<string, string>> = {
  canonical_market_daily: 'SELECT COUNT(*) AS count FROM market.canonical_market_daily WHERE date = $1',
  canonical_chip_daily: 'SELECT COUNT(*) AS count FROM market.canonical_chip_daily WHERE date = $1',
  canonical_institutional_amount_daily: 'SELECT COUNT(*) AS count FROM market.canonical_institutional_amount_daily WHERE date = $1',
}

export function buildFinLabCanonicalTableLatestDatePgSql(table: string): string {
  const sql = FINLAB_CANONICAL_LATEST_DATE_PG_SQL_BY_TABLE[table]
  if (!sql) {
    throw new Error(`invalid_finlab_canonical_stats_table:${table}`)
  }
  return sql
}

export function buildFinLabCanonicalTableCountPgSql(table: string): string {
  const sql = FINLAB_CANONICAL_COUNT_PG_SQL_BY_TABLE[table]
  if (!sql) {
    throw new Error(`invalid_finlab_canonical_stats_table:${table}`)
  }
  return sql
}

export const REGIME_CONTEXT_DAILY_COUNTS_PG_SQL =
  'SELECT dataset, COUNT(*) AS count FROM market.canonical_regime_context_daily WHERE date = $1 GROUP BY dataset'

export const REGIME_CONTEXT_RECEIPT_ROW_COUNT_PG_SQL = `
SELECT row_count
  FROM ops.finlab_materialization_receipts_v1
 WHERE run_id >= $1 AND run_id < $2
   AND dataset = 'canonical_regime_context_daily'
   AND data_date = $3
   AND status = 'write_acknowledged'
 ORDER BY persisted_at DESC, generated_at DESC, run_id DESC, receipt_id ASC
 LIMIT 1
`.trim()

export const SOURCE_KEY_CANONICAL_PARITY_READINESS_PG_SQL = `
SELECT status, target_rows, latest_date
  FROM ops.source_key_report
 WHERE target_date = $1 AND lane = $2 AND field = $3
 ORDER BY updated_at DESC, api_key ASC
 LIMIT 1
`.trim()

export const TRADING_RESTRICTIONS_QUALITY_METRICS_READINESS_PG_SQL = `
SELECT freshness_status, missing_rate, latest_materialization, metrics_json
  FROM market.source_quality_metrics
 WHERE source = 'finlab'
   AND dataset = 'trading_restrictions'
   AND as_of_date = $1
 ORDER BY latest_materialization DESC, id ASC
 LIMIT 1
`.trim()

export const TRADING_RESTRICTIONS_CANONICAL_READINESS_PG_SQL = `
SELECT COUNT(*) AS count,
       MAX(source_date) AS latest_source_date,
       MAX(updated_at) AS latest_materialization
  FROM market.canonical_trading_restrictions
 WHERE source = 'finlab.trading_attention'
   AND source_date <= $1
   AND (end_date IS NULL OR end_date >= $2)
`.trim()

export const EVENING_CHAIN_TWII_INDEX_COUNT_PG_SQL =
  "SELECT COUNT(*) AS count FROM market.canonical_market_index_daily WHERE date = $1 AND symbol IN ('TWII', 'TAIEX')"

export const EVENING_CHAIN_TWOII_INDEX_COUNT_PG_SQL =
  "SELECT COUNT(*) AS count FROM market.canonical_market_index_daily WHERE date = $1 AND symbol IN ('TWOII', 'OTC', 'TPEX')"

export const EVENING_CHAIN_FUTURES_COUNT_PG_SQL =
  "SELECT COUNT(*) AS count FROM market.canonical_futures_daily WHERE date = $1 AND symbol IN ('TXF', 'TX') AND session = 'day'"

export const EVENING_CHAIN_MARKET_SUMMARY_COUNT_PG_SQL =
  "SELECT COUNT(DISTINCT market_segment) AS count FROM market.canonical_market_summary_daily WHERE date = $1 AND market_segment IN ('LISTED', 'OTC')"

export const EVENING_CHAIN_FUNDAMENTAL_PE_COUNT_PG_SQL =
  "SELECT COUNT(*) AS count FROM market.canonical_fundamental_features WHERE available_date = $1 AND as_of_date <= $2 AND source = 'finlab.daily_valuation' AND pe IS NOT NULL"

export const EVENING_CHAIN_FUNDAMENTAL_PB_COUNT_PG_SQL =
  "SELECT COUNT(*) AS count FROM market.canonical_fundamental_features WHERE available_date = $1 AND as_of_date <= $2 AND source = 'finlab.daily_valuation' AND pb IS NOT NULL"

export const FETCHED_FINLAB_SOURCE_LANES_PG_SQL = `
SELECT dataset_lane, MAX(finlab_rows) AS finlab_rows
  FROM ops.source_diff_report
 WHERE source = 'finlab'
   AND run_id LIKE $1
 GROUP BY dataset_lane
`.trim()

export function buildFinLabSourceKeyReportForTargetPgSql(laneCount: number): string {
  const placeholders = Array.from({ length: laneCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `
      SELECT lane, field, api_key, required, status, rows, target_rows, latest_date
        FROM ops.source_key_report
       WHERE target_date = $1
         AND lane IN (${placeholders})
    `
}

export const SYNC_LEGACY_MARKET_CANONICAL_PRICES_PG_SQL = `
SELECT stock_id, date, open, high, low, close, adj_close, volume, avg_price
  FROM market.canonical_market_daily
 WHERE date = $1
   AND source IN ('finlab.price', 'finlab.rotc_price')
   AND close IS NOT NULL
 ORDER BY stock_id ASC, source ASC
`.trim()

export const SYNC_LEGACY_MARKET_CANONICAL_CHIPS_PG_SQL = `
SELECT stock_id, date,
       MAX(foreign_buy) AS foreign_buy, MAX(foreign_sell) AS foreign_sell,
       MAX(foreign_net) AS foreign_net, MAX(trust_buy) AS trust_buy,
       MAX(trust_sell) AS trust_sell, MAX(trust_net) AS trust_net,
       MAX(dealer_buy) AS dealer_buy, MAX(dealer_sell) AS dealer_sell,
       MAX(dealer_net) AS dealer_net, MAX(margin_balance) AS margin_balance,
       MAX(short_balance) AS short_balance
  FROM market.canonical_chip_daily
 WHERE date = $1 AND source LIKE 'finlab.%'
 GROUP BY stock_id, date
`.trim()

export const SYNC_LEGACY_STOCK_PRICES_UPSERT_PG_SQL = `
INSERT INTO market.stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT(stock_id, date) DO UPDATE SET
  open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close,
  adj_close=COALESCE(EXCLUDED.adj_close, market.stock_prices.adj_close), volume=EXCLUDED.volume,
  avg_price=COALESCE(market.stock_prices.avg_price, EXCLUDED.avg_price)
`.trim()

export const SYNC_LEGACY_CHIP_DATA_UPSERT_PG_SQL = `
INSERT INTO market.chip_data (
  symbol, date, foreign_buy, foreign_sell, foreign_net, trust_buy, trust_sell,
  trust_net, dealer_buy, dealer_sell, dealer_net, margin_balance, short_balance
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT(symbol, date) DO UPDATE SET
  foreign_buy=COALESCE(EXCLUDED.foreign_buy, market.chip_data.foreign_buy),
  foreign_sell=COALESCE(EXCLUDED.foreign_sell, market.chip_data.foreign_sell),
  foreign_net=COALESCE(EXCLUDED.foreign_net, market.chip_data.foreign_net),
  trust_buy=COALESCE(EXCLUDED.trust_buy, market.chip_data.trust_buy),
  trust_sell=COALESCE(EXCLUDED.trust_sell, market.chip_data.trust_sell),
  trust_net=COALESCE(EXCLUDED.trust_net, market.chip_data.trust_net),
  dealer_buy=COALESCE(EXCLUDED.dealer_buy, market.chip_data.dealer_buy),
  dealer_sell=COALESCE(EXCLUDED.dealer_sell, market.chip_data.dealer_sell),
  dealer_net=COALESCE(EXCLUDED.dealer_net, market.chip_data.dealer_net),
  margin_balance=COALESCE(EXCLUDED.margin_balance, market.chip_data.margin_balance),
  short_balance=COALESCE(EXCLUDED.short_balance, market.chip_data.short_balance)
`.trim()

export const SYNC_LEGACY_MARGIN_DATA_UPSERT_PG_SQL = `
INSERT INTO market.margin_data (
  stock_id, date, margin_buy, margin_sell, margin_balance,
  short_buy, short_sell, short_balance, margin_usage_pct, short_ratio
) VALUES ($1, $2, NULL, NULL, $3, NULL, NULL, $4, NULL, $5)
ON CONFLICT(stock_id, date) DO UPDATE SET
  margin_balance=COALESCE(EXCLUDED.margin_balance, market.margin_data.margin_balance),
  short_balance=COALESCE(EXCLUDED.short_balance, market.margin_data.short_balance),
  short_ratio=COALESCE(EXCLUDED.short_ratio, market.margin_data.short_ratio)
`.trim()

export const SYNC_MARKET_BREADTH_CURRENT_VS_PREV_PG_SQL = `
WITH current_prices AS (
  SELECT stock_id, date, close, source
    FROM market.canonical_market_daily
   WHERE date = $1 AND source IN ('finlab.price', 'finlab.rotc_price')
     AND close IS NOT NULL AND close > 0
), prev_dates AS (
  SELECT cur.stock_id, cur.close, cur.source, (
    SELECT prev.date FROM market.canonical_market_daily prev
     WHERE prev.stock_id = cur.stock_id AND prev.date < cur.date
       AND prev.source IN ('finlab.price', 'finlab.rotc_price')
       AND prev.close IS NOT NULL AND prev.close > 0
     ORDER BY prev.date DESC, prev.stock_id ASC, prev.source ASC LIMIT 1
  ) AS prev_date
    FROM current_prices cur
)
SELECT pd.stock_id, pd.close, pd.source, prev.close AS prev_close
  FROM prev_dates pd
  JOIN market.canonical_market_daily prev
    ON prev.stock_id = pd.stock_id AND prev.date = pd.prev_date
   AND prev.source IN ('finlab.price', 'finlab.rotc_price')
`.trim()

export const SYNC_MARKET_BREADTH_UPSERT_PG_SQL = `
INSERT INTO market.market_breadth (
  date, advance_count, decline_count, unchanged_count, advance_ratio, sample_size, limit_down_count
) VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT(date) DO UPDATE SET
  advance_count=EXCLUDED.advance_count, decline_count=EXCLUDED.decline_count,
  unchanged_count=EXCLUDED.unchanged_count, advance_ratio=EXCLUDED.advance_ratio,
  sample_size=EXCLUDED.sample_size, limit_down_count=EXCLUDED.limit_down_count
`.trim()

export const ENSURE_DAILY_MARKET_BREADTH_READ_PG_SQL =
  'SELECT advance_count, decline_count, unchanged_count, sample_size FROM market.market_breadth WHERE date = $1'

export function buildSyncLegacyRevenueReadPgSql(symbolCount: number): string {
  const placeholders = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 1}`).join(',')
  const pLo = `$${symbolCount + 1}`
  const pHi = `$${symbolCount + 2}`
  return `
      SELECT stock_id, revenue_month, revenue, yoy, mom
        FROM market.canonical_revenue_monthly
       WHERE stock_id IN (${placeholders}) AND source LIKE 'finlab.%'
         AND revenue_month >= sv_compat.sqlite_date(sv_compat.sqlite_datetime(sv_compat.sqlite_datetime(${pLo}, 'start of month'), '-18 months'))
         AND revenue_month <= sv_compat.sqlite_date(${pHi}) AND revenue IS NOT NULL
       ORDER BY stock_id ASC, revenue_month ASC, source ASC
    `
}

export const SYNC_LEGACY_MONTHLY_REVENUE_UPSERT_PG_SQL = `
INSERT INTO market.monthly_revenue (stock_id, date, revenue, revenue_yoy, revenue_mom)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT(stock_id, date) DO UPDATE SET
  revenue=EXCLUDED.revenue, revenue_yoy=EXCLUDED.revenue_yoy, revenue_mom=EXCLUDED.revenue_mom
`.trim()

export function buildFinLabLegacyValuationMirrorPgSql(symbolCount: number): string {
  const placeholders = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 1}`).join(',')
  const pAvail = `$${symbolCount + 1}`
  const pAsof = `$${symbolCount + 2}`
  return `
    SELECT stock_id, pe, pb, dividend_yield
      FROM market.canonical_fundamental_features
     WHERE stock_id IN (${placeholders}) AND source = 'finlab.daily_valuation'
       AND available_date = ${pAvail} AND as_of_date <= ${pAsof}
       AND (pe IS NOT NULL OR pb IS NOT NULL OR dividend_yield IS NOT NULL)
  `
}

export const SYNC_LEGACY_FINANCIALS_VALUATION_UPSERT_PG_SQL = `
INSERT INTO market.financials (stock_id, period, period_type, pe, pb, dividend_yield)
VALUES (
  $1, COALESCE((SELECT MAX(period) FROM market.financials WHERE stock_id = $2 AND period LIKE '%Q%'), $3),
  'quarterly', $4, $5, $6
)
ON CONFLICT(stock_id, period) DO UPDATE SET
  pe=COALESCE(EXCLUDED.pe, market.financials.pe), pb=COALESCE(EXCLUDED.pb, market.financials.pb),
  dividend_yield=COALESCE(EXCLUDED.dividend_yield, market.financials.dividend_yield)
`.trim()

export const WATCHLIST_PRICE_DEPTH_PROBE_PG_SQL =
  'SELECT stock_id FROM market.stock_prices WHERE stock_id = $1 ORDER BY date ASC, id ASC LIMIT 1 OFFSET 19'

export const ACQUIRE_FINALIZE_LOCK_PG_SQL = `
INSERT INTO ops.scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT(lock_key) DO UPDATE SET
  owner=EXCLUDED.owner,
  run_date=EXCLUDED.run_date,
  run_id=EXCLUDED.run_id,
  created_at=EXCLUDED.created_at,
  expires_at=EXCLUDED.expires_at
WHERE ops.scheduler_locks.expires_at IS NULL
   OR ops.scheduler_locks.expires_at <= EXCLUDED.created_at
`.trim()

export const RENEW_FINALIZE_LOCK_PG_SQL = `
UPDATE ops.scheduler_locks
   SET expires_at = $1
 WHERE lock_key = $2
   AND owner = $3
   AND run_date = $4
   AND run_id = $5
   AND expires_at > $6
`.trim()

export const TAKE_OVER_FINALIZE_LOCK_PG_SQL = `
UPDATE ops.scheduler_locks
   SET owner = $1, expires_at = $2
 WHERE lock_key = $3
   AND owner = $4
   AND run_date = $5
   AND run_id = $6
   AND expires_at > $7
`.trim()

export const LOAD_FINALIZE_LOCK_PG_SQL = `
SELECT owner, expires_at
  FROM ops.scheduler_locks
 WHERE lock_key = $1
 ORDER BY lock_key ASC
 LIMIT 1
`.trim()

export const HAS_SUCCESSFUL_SCREENER_RUN_PG_SQL = `
SELECT run_id
  FROM ops.screener_funnel_runs
 WHERE date = $1
   AND status = 'success'
 ORDER BY created_at DESC, run_id ASC
 LIMIT 1
`.trim()

export const HAS_PIPELINE_EVIDENCE_PREDICTIONS_PG_SQL = `
SELECT id
  FROM learning.predictions
 WHERE prediction_date = $1
 ORDER BY id ASC
 LIMIT 1
`.trim()

export const HAS_PIPELINE_EVIDENCE_RECOMMENDATIONS_PG_SQL = `
SELECT id
  FROM core.daily_recommendations
 WHERE date = $1
   AND (
     signal IS NOT NULL
     OR COALESCE(ml_score, 0) <> 0
     OR alpha_allocation IS NOT NULL
   )
 ORDER BY id ASC
 LIMIT 1
`.trim()

export const OFFICIAL_MARKET_BREADTH_UPSERT_PG_SQL = `
INSERT INTO market.market_breadth (date, advance_count, decline_count, unchanged_count, advance_ratio)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT(date) DO UPDATE SET
  advance_count=EXCLUDED.advance_count,
  decline_count=EXCLUDED.decline_count,
  unchanged_count=EXCLUDED.unchanged_count,
  advance_ratio=EXCLUDED.advance_ratio
`.trim()

export const OFFICIAL_FINANCIALS_VALUATION_UPDATE_PG_SQL = `
UPDATE market.financials SET pe = $1, pb = $2, dividend_yield = $3
 WHERE stock_id = $4
   AND period = (SELECT MAX(period) FROM market.financials WHERE stock_id = $5 AND period LIKE '%Q%')
`.trim()

export const OFFICIAL_FINANCIALS_VALUATION_INSERT_IF_MISSING_PG_SQL = `
INSERT INTO market.financials (stock_id, period, period_type, pe, pb, dividend_yield)
SELECT $1, $2, 'quarterly', $3, $4, $5
 WHERE NOT EXISTS (SELECT 1 FROM market.financials WHERE stock_id = $6 AND period LIKE '%Q%')
`.trim()

export const OFFICIAL_MONTHLY_REVENUE_UPSERT_PG_SQL = `
INSERT INTO market.monthly_revenue (stock_id, date, revenue, revenue_yoy, revenue_mom)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT(stock_id, date) DO UPDATE SET
  revenue=EXCLUDED.revenue, revenue_yoy=EXCLUDED.revenue_yoy, revenue_mom=EXCLUDED.revenue_mom
`.trim()

export const OFFICIAL_FINANCIALS_QUARTERLY_UPSERT_PG_SQL = `
INSERT INTO market.financials (
  stock_id, period, period_type, eps, revenue, roe,
  operating_income, net_income, total_assets, total_liabilities
) VALUES ($1, $2, 'quarterly', $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT(stock_id, period) DO UPDATE SET
  eps=COALESCE(EXCLUDED.eps, market.financials.eps),
  revenue=COALESCE(EXCLUDED.revenue, market.financials.revenue),
  roe=COALESCE(EXCLUDED.roe, market.financials.roe),
  operating_income=COALESCE(EXCLUDED.operating_income, market.financials.operating_income),
  net_income=COALESCE(EXCLUDED.net_income, market.financials.net_income),
  total_assets=COALESCE(EXCLUDED.total_assets, market.financials.total_assets),
  total_liabilities=COALESCE(EXCLUDED.total_liabilities, market.financials.total_liabilities)
`.trim()

export const EXECUTION_TICKET_READ_PG_SQL = `
SELECT ticket_id, status, metadata_json, accepted_at
  FROM ops.scheduler_execution_tickets_v1
 WHERE ticket_id = $1 AND run_id = $2 AND business_date = $3 AND task = $4
 ORDER BY ticket_id ASC
 LIMIT 1
`.trim()

export const EXECUTION_TICKET_UPDATE_AUTH_REMINDER_PG_SQL = `
UPDATE ops.scheduler_execution_tickets_v1
   SET metadata_json = jsonb_set(
         COALESCE(NULLIF(metadata_json, ''), '{}')::jsonb,
         '{last_auth_reminder_at}',
         to_jsonb($1::text),
         true
       )::text
 WHERE ticket_id = $2 AND run_id = $3
`.trim()

export const SCREENER_STAGE_STATUS_READ_PG_SQL = `
SELECT status, cursor_key
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'screener_v2'
`.trim()

export const STRATEGY_LABEL_MATRIX_RUN_READ_PG_SQL = `
SELECT reference_candidate_count, strategy_count, expected_cell_count
  FROM learning.strategy_label_matrix_runs_v4
 WHERE signal_date = $1 AND producer_run_id = $2 AND status = 'ready'
`.trim()

export const STRATEGY_DECISION_PREFILL_COUNT_PG_SQL = `
SELECT COUNT(*) AS row_count
  FROM learning.strategy_decision_log d
 WHERE d.date = $1 AND EXISTS (
   SELECT 1 FROM learning.selection_reference_snapshots_v1 r
    WHERE r.signal_date = d.date AND r.symbol = d.symbol
      AND r.producer_run_id = $2 AND r.hard_gate_passed = 1
 )
`.trim()

export const POST_SCREENER_GUARD_CURSOR_UPDATE_PG_SQL = `
UPDATE ops.pipeline_stage_runs
   SET cursor_key = $1,
       updated_at = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $2
   AND stage = $3
   AND canonical_run_id = $4
   AND lease_owner = $5
   AND lease_expires_at >= to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
`.trim()

export const UPDATE_ORCHESTRATOR_SHARD_STOCKS_PG_SQL = `SELECT id, symbol, market, name, in_current_watchlist
       FROM core.stocks
      WHERE ${UPDATE_UNIVERSE_WHERE}
        AND id > $1
        AND (id % $2) = $3
      ORDER BY id ASC
      LIMIT $4`
