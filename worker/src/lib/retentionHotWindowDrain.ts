import { prepareReplayReleaseProjection, type ReplayReleaseProjection } from './retentionS12ReplayProjection'
import { retentionReplayClockMetadata } from './retentionReplayClocks'
import { runRetentionDrainRounds } from './retentionDrainRounds'
import { reconcileRetentionReleases } from './retentionReleaseReconciliation'
import { retireRecentUnreleasedArchives, retireUnreleasedArchive } from './retentionOrphanArchives'
import { releaseArchivedRows } from './retentionSourceRelease'
import type { Bindings } from '../types'
import {
  GATED_DRAIN_POLICY_IDS,
  LEARNING_DRAIN_POLICY_ID,
  POLICY_DRAIN_SPECS,
  loadPolicyDrainGates,
  policyDatasetHotWindow,
  resolvePolicyDrainSource,
  type LearningDrainGate,
} from './retentionLearningDrainGates'
import { resolveSessionCutoffDate } from './retentionSessionCutoff'
import { writeEvidenceArtifact } from './artifactLifecycle'
import { databaseForDataDomain, type DataDomain } from './dataDomainRegistry'
import { DECISION_LOG_FLOOR_DATASET, loadReleasedDateFloorState } from './learningReleasedDateFloor'
import { sha256Text } from './datasetSnapshots'
import {
  buildBoundedRetentionSelect,
  buildBoundedRetentionSelectPg,
  RETENTION_CHUNK_MAX_BYTES,
  buildRetentionBacklogProbe,
  buildRetentionBacklogProbePg,
  resolvePgRetentionDomain,
  retentionCandidateScan,
} from './retentionExactRows'
import {
  buildPgArchiveBoundClause,
  retentionR2PolicyConfig,
  retentionSourceAtCutoff,
  retentionSourceDatabase,
  resolveRetentionPgSourceFragments,
  type RetentionArchiveOnlyPolicyId,
  type RetentionArchiveSource,
} from './retentionArchiveOnly'
import {
  beginRetentionRun,
  checkpointRetentionItem,
  finishRetentionRun,
} from './retentionRunLedger'
import { isPgD1Database, pgExecutorForDatabase } from './pgD1Adapter'
import {
  readRetentionOwnerAtRoundStart,
  RETENTION_EXECUTION_REQUIRES_GATEWAY,
  retentionReceiptOwnerFields,
  retentionSourceRequiresGateway,
  type RetentionOwnerContext,
} from './retentionOwnerGuard'

export const RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE =
  'DRAIN_VERIFIED_D1_HOT_WINDOWS_V1' as const

export const RETENTION_HOT_WINDOW_DRAIN_DEFAULT_POLICY_IDS = [
  'canonical_market_hot_v1',
  'execution_ledger_v1',
  'learning_lineage_v1',
  'price_horizon_ops_v1',
  'price_horizon_rejections_v1',
  'research_runs_v1',
] as const satisfies readonly RetentionArchiveOnlyPolicyId[]

export const RETENTION_HOT_WINDOW_DRAIN_POLICY_IDS = [
  ...RETENTION_HOT_WINDOW_DRAIN_DEFAULT_POLICY_IDS,
  // Card #874: retained in hot D1 (excluded from defaults); explicit calls still hit
  // loadPolicy's fail-closed `retention_hot_drain_action_not_archive_delete` check.
  'market_sessions_hot_v1',
  'paper_process_hot_v1',
  'ops_funnel_hot_v1',
  'market_short_hot_v1',
] as const satisfies readonly RetentionArchiveOnlyPolicyId[]

export type RetentionHotWindowDrainPolicyId =
  typeof RETENTION_HOT_WINDOW_DRAIN_POLICY_IDS[number]

// Longest window a scheduled reader without a cold-archive path reads from D1. The drain
// cutoff never passes it, even when an ops policy row is shortened. Readers with longer
// windows are either retired under l4Distribution or read archives (retention_history.py).
// bufferDays keeps a reader whose run_date is up to that many days older than the drain's
// business date (next-day rerun, retry after a holiday) exact; older windows reach the archive
// and those readers merge it or stop with a named reason (retention_prediction_reads).
export const RETENTION_HOT_READER_FLOORS: Readonly<Record<string, { days: number; bufferDays: number; readers: readonly string[] }>> = {
  predictions: { days: 120, bufferDays: 7, readers: [
    'worker/src/lib/controllerResearchWorkflows.ts:runOpbArmPriorRefresh lookback_days',
    'worker/src/lib/priceHorizonProjection.ts:DEFAULT_LOOKBACK_DAYS',
    'ml-controller/services/s12_trade_ev_bootstrap.py:lookback_days',
    'worker/src/lib/signalStrengthBuckets.ts:SIGNAL_STRENGTH_BUCKETS_LOOKBACK_SESSIONS',
  ] },
  price_horizon_labels_v2: { days: 120, bufferDays: 7, readers: [
    'worker/src/lib/priceHorizonProjection.ts:DEFAULT_LOOKBACK_DAYS',
    'worker/src/lib/strategyMultiHorizonOutcomes.ts:DEFAULT_OUTCOME_LOOKBACK_DAYS',
    'worker/src/lib/postVerifyLabelEvidence.ts:windowStart',
  ] },
}

/**
 * Delete cutoff: rows strictly older stay eligible; the policy and the reader floor both bound it.
 * Floored datasets never count from a future business date, so archived rows are always older
 * than Taipei today minus the floor (ml-controller retention_prediction_reads relies on this).
 */
export function retentionHotDrainCutoff(businessDate: string, hotRetentionDays: number, datasetId: string,
  today = taipeiToday()): string {
  const reader = RETENTION_HOT_READER_FLOORS[datasetId]
  const floor = reader ? reader.days + reader.bufferDays : undefined
  const days = Math.max(hotRetentionDays, floor ?? 0)
  return dateOffset(floor == null || businessDate <= today ? businessDate : today, -days)
}

/**
 * L-3a: a dataset whose delete raises a released-date floor (strategy_decision_log) drains only when
 * the call names it in datasets=. A call without the filter (an old scheduler query, a typo such as
 * `dataset=` that the route rejects anyway) reports it blocked and never reads it, so setting its gate
 * active cannot make an unpinned job (retention-hot-window-drain-predictions) start deleting it.
 */
export function retentionHotDrainExplicitOnly(policyId: string, datasetId: string): boolean {
  const spec = POLICY_DRAIN_SPECS[policyId]?.[datasetId]
  if (!spec) return false
  if (spec.releasedDateFloor === true) return true
  return policyId !== LEARNING_DRAIN_POLICY_ID
}

/** Query keys the retention-hot-window-drain trigger accepts (route-level: sync, date, force, task). */
export const RETENTION_HOT_DRAIN_QUERY_KEYS = [
  'sync', 'date', 'force', 'task', 'policies', 'datasets', 'pilot', 'limit_per_dataset', 'max_rounds', 'budget_ms', 'confirm_drain',
] as const

/** Fail closed on an unknown query key or an empty datasets=; returns the named datasets ([] = none named). */
export function parseRetentionHotDrainQuery(queryKeys: readonly string[], rawDatasets: string | null | undefined): string[] {
  const allowed = new Set<string>(RETENTION_HOT_DRAIN_QUERY_KEYS)
  const unknown = [...new Set(queryKeys)].filter(key => !allowed.has(key)).sort()
  if (unknown.length) throw new Error(`retention_hot_drain_unknown_query:${unknown.join(',')}`)
  if (rawDatasets == null) return []
  const ids = rawDatasets.split(',').map(value => value.trim()).filter(Boolean)
  if (!ids.length) throw new Error('retention_hot_drain_datasets_empty')
  return ids
}

function taipeiToday(): string {
  return new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
}

// NEW-D08: drain size per call comes from Worker vars `<env>_DEFAULT` / `<env>_MAX` instead of
// literals. Unset vars keep 100/250 rows, 1/10 rounds and a 60/120 s budget. The per-pass row
// ceiling stays 250 because buildExactRetentionDelete deletes at most 250 rows per statement.
// Vars alone do not raise nightly throughput (~8.4k predictions rows/night from 2027-01): the
// nightly job is a dry-run preflight (one round) and pins limit_per_dataset in its query. Using
// the vars needs them in wrangler.toml [vars] (dashboard vars are dropped on deploy), a scheduler
// query change, and a separately approved confirm_drain. Budget is checked between passes, so its
// ceiling stays within the default 180 s Cloud Scheduler attempt deadline of a sync job.
const HOT_DRAIN_SETTINGS = {
  limitPerDataset: { env: 'RETENTION_HOT_DRAIN_LIMIT_PER_DATASET', default: 100, max: 250, ceiling: 250 },
  maxRounds: { env: 'RETENTION_HOT_DRAIN_MAX_ROUNDS', default: 1, max: 10, ceiling: 100 },
  budgetMs: { env: 'RETENTION_HOT_DRAIN_BUDGET_MS', default: 60_000, max: 120_000, ceiling: 180_000 },
} as const

export type RetentionHotDrainSettings = Record<keyof typeof HOT_DRAIN_SETTINGS, { default: number; max: number }>

/** Resolve drain settings from Worker vars; a malformed or out-of-range value fails closed. */
export function retentionHotDrainSettings(env: object): RetentionHotDrainSettings {
  const vars = env as Record<string, unknown>
  const read = (name: string, fallback: number, ceiling: number) => {
    const raw = vars[name]
    if (raw === undefined || raw === null || String(raw).trim() === '') return fallback
    const text = String(raw).trim()
    const value = /^\d+$/.test(text) ? Number(text) : NaN
    if (!Number.isSafeInteger(value) || value < 1 || value > ceiling) {
      throw new Error(`retention_hot_drain_setting_invalid:${name}`)
    }
    return value
  }
  const settings = {} as RetentionHotDrainSettings
  for (const key of Object.keys(HOT_DRAIN_SETTINGS) as (keyof typeof HOT_DRAIN_SETTINGS)[]) {
    const spec = HOT_DRAIN_SETTINGS[key]
    const max = read(`${spec.env}_MAX`, spec.max, spec.ceiling)
    settings[key] = { default: read(`${spec.env}_DEFAULT`, Math.min(spec.default, max), max), max }
  }
  return settings
}

type PolicyRow = {
  policy_id: string
  hot_retention_days: number
  cold_retention_days: number | null
  archive_store: string
  action: string
  hard_reference_protected: number
  status: string
}

export const RETENTION_REBUILD_HOLD_ALERT_MAX_TRADING_DAYS = 3
// Calibrated from 2026-11-24 production measurement (~22k rows, 33-48 MB per trading day).
export const ESTIMATED_DECISION_LOG_ROWS_PER_TRADING_DAY = 22_000
export const ESTIMATED_DECISION_LOG_MB_PER_TRADING_DAY_LOW = 33
export const ESTIMATED_DECISION_LOG_MB_PER_TRADING_DAY_HIGH = 48

export const RETENTION_REBUILD_HOLD_MANUAL_RELEASE_DOMAIN =
  'retention_rebuild_hold_manual_release' as const
export const RETENTION_REBUILD_HOLD_MANUAL_RELEASE_SCHEMA_VERSION =
  'retention-rebuild-hold-manual-release-v1' as const
export const RETENTION_REBUILD_HOLD_MANUAL_RELEASE_CONFIRM_HEADER =
  'X-Confirm-Retention-Hold-Release' as const
export const RETENTION_REBUILD_HOLD_MIN_APPROVAL_CHARS = 8
/** Board #1036 CR r3 SA Decision (F6): manual release receipt expires after 24 hours. */
export const RETENTION_REBUILD_HOLD_MANUAL_RELEASE_TTL_MS = 24 * 60 * 60 * 1000

export type HeldRebuildEntry = {
  signal_date: string
  status: string
  updated_at: string | null
}

export type VerifiedManualHoldRelease = {
  signal_date: string
  artifact_id: string
  r2_key: string
  checksum: string
  actor: 'm1c'
  wei_approval_sha256: string
  wei_approval_verbatim: string
  ledger_status_at_release: string
  created_at: string
  expires_at: string
}

export type ManualHoldReleaseSummary = {
  signal_date: string
  artifact_id: string
  wei_approval_sha256: string
  alert_delivery?: string | null
}

export type RebuildHoldSummary = {
  dataset_id: string
  hold_date: string
  status: string
  held_trading_days: number
  estimated_extra_mb_low: number
  estimated_extra_mb_high: number
  estimated_extra_rows: number
  overdue: boolean
  all_dates: string[]
  all_entries: HeldRebuildEntry[]
  alert_delivery?: string | null
}

type DrainDatasetResult = {
  dataset_id: string
  source_domain: string
  source_engine?: 'd1' | 'pg'
  routing_revision?: string
  cutoff_date: string | null
  requested_cutoff_date?: string | null
  held_for_pending_rebuild_dates?: string[]
  held_rebuild?: RebuildHoldSummary
  manually_released_rebuild_dates?: Array<{ signal_date: string; artifact_id: string; wei_approval_sha256: string }>
  candidates: number
  archived_rows: number
  deleted_rows: number
  archived_bytes: number
  artifact_id: string | null
  checksum: string | null
  backlog_remaining: boolean
  status: 'dry_run' | 'success' | 'skipped' | 'blocked' | 'error'
  error?: string
}

export type PendingStrategyEvidenceRebuildHold = {
  currentFloor: string | null
  pendingDates: string[]
  heldEntries: HeldRebuildEntry[]
  holdDate: string | null
  holdStatus: string | null
  manuallyReleasedDates: Array<{ signal_date: string; artifact_id: string; wei_approval_sha256: string }>
}

function normalizeRebuildStatus(raw: unknown): string {
  const trimmed = String(raw ?? '').trim()
  return trimmed || 'unknown'
}

function countWeekdaysBetween(startDate: string, endDate: string): number {
  if (!(startDate < endDate)) return 0
  const start = new Date(`${startDate}T00:00:00.000Z`)
  const end = new Date(`${endDate}T00:00:00.000Z`)
  let count = 0
  for (let ms = start.getTime(); ms < end.getTime(); ms += 86_400_000) {
    const day = new Date(ms).getUTCDay()
    if (day >= 1 && day <= 5) count += 1
  }
  return Math.max(1, count)
}

async function countHeldRebuildTradingDays(
  env: Bindings,
  holdDate: string,
  requestedCutoffDate: string,
): Promise<number> {
  if (!(holdDate < requestedCutoffDate)) return 0
  try {
    const marketDb = databaseForDataDomain(env, 'market')
    const row = await marketDb.prepare(`
      SELECT COUNT(*) AS trading_days
        FROM market_trading_sessions
       WHERE session_date >= ? AND session_date < ?
    `).bind(holdDate, requestedCutoffDate).first<{ trading_days: number | string | null }>()
    const parsed = Number(row?.trading_days)
    if (Number.isFinite(parsed) && parsed > 0) {
      return Math.floor(parsed)
    }
  } catch {
    // Fall back to weekday count when market_trading_sessions is absent in minimal fixtures.
  }
  return countWeekdaysBetween(holdDate, requestedCutoffDate)
}

/**
 * Verify M1-c manual hold-release receipts persisted via `writeEvidenceArtifact` (ops.run_artifacts + R2).
 * Fail-closed: any missing R2 object, checksum mismatch, non-m1c actor, or missing verbatim Wei approval
 * is ignored so the rebuild hold stays active.
 */
async function loadVerifiedRetentionRebuildHoldManualReleases(
  opsDb: D1Database,
  artifacts: Bindings['ARTIFACTS'],
  candidateEntries: readonly HeldRebuildEntry[],
  nowIso: string = new Date().toISOString(),
): Promise<Map<string, VerifiedManualHoldRelease>> {
  const verified = new Map<string, VerifiedManualHoldRelease>()
  if (!candidateEntries.length) return verified
  const nowMs = Date.parse(nowIso)
  if (!Number.isFinite(nowMs)) return verified
  const entryByDate = new Map<string, HeldRebuildEntry>()
  for (const entry of candidateEntries) {
    entryByDate.set(entry.signal_date, entry)
  }
  let rows: Array<{
    artifact_id: string
    business_date: string
    r2_key: string
    checksum: string
    metadata_json: string | null
    created_at: string
  }>
  try {
    // Uses idx_run_artifacts_* on (domain, schema_version, artifact_id); scans only manual release receipts.
    const res = await opsDb.prepare(`
      SELECT artifact_id, business_date, r2_key, checksum, metadata_json, created_at
        FROM run_artifacts
       WHERE domain = ?
         AND schema_version = ?
         AND status = 'ready'
       ORDER BY created_at DESC, artifact_id ASC
    `).bind(
      RETENTION_REBUILD_HOLD_MANUAL_RELEASE_DOMAIN,
      RETENTION_REBUILD_HOLD_MANUAL_RELEASE_SCHEMA_VERSION,
    ).all<{
      artifact_id: string
      business_date: string
      r2_key: string
      checksum: string
      metadata_json: string | null
      created_at: string
    }>()
    rows = res.results ?? []
  } catch (error) {
    console.warn(
      'retention_hot_drain_manual_release_read_failed',
      error instanceof Error ? error.message.slice(0, 160) : String(error).slice(0, 160),
    )
    return verified
  }
  for (const row of rows) {
    const signalDate = String(row.business_date ?? '').slice(0, 10)
    const currentEntry = entryByDate.get(signalDate)
    if (!currentEntry || verified.has(signalDate)) continue
    let meta: Record<string, unknown> | null = null
    try {
      const parsed = JSON.parse(String(row.metadata_json ?? '{}'))
      meta = parsed && typeof parsed === 'object' ? parsed as Record<string, unknown> : null
    } catch {
      continue
    }
    if (
      !meta
      || meta.actor !== 'm1c'
      || meta.dataset_id !== DECISION_LOG_FLOOR_DATASET
      || meta.signal_date !== signalDate
      || typeof meta.wei_approval_sha256 !== 'string'
      || !/^sha256:[a-f0-9]{64}$/.test(meta.wei_approval_sha256)
      || typeof meta.expires_at !== 'string'
      || typeof meta.ledger_status_at_release !== 'string'
    ) {
      continue
    }
    try {
      const obj = await artifacts.get(row.r2_key)
      if (!obj) continue
      const rawBody = await obj.text()
      const actualChecksum = await sha256Text(rawBody)
      if (actualChecksum !== row.checksum) continue
      const envelope = JSON.parse(rawBody) as Record<string, unknown>
      if (
        envelope.schema_version !== RETENTION_REBUILD_HOLD_MANUAL_RELEASE_SCHEMA_VERSION
        || envelope.domain !== RETENTION_REBUILD_HOLD_MANUAL_RELEASE_DOMAIN
        || envelope.business_date !== signalDate
        || !envelope.payload
        || typeof envelope.payload !== 'object'
      ) {
        continue
      }
      const payload = envelope.payload as Record<string, unknown>
      const verbatim = typeof payload.wei_approval_verbatim === 'string' ? payload.wei_approval_verbatim.trim() : ''
      const payloadStatus = typeof payload.ledger_status_at_release === 'string' ? payload.ledger_status_at_release : ''
      const payloadExpiresAt = typeof payload.expires_at === 'string' ? payload.expires_at : ''
      const payloadReleasedAt = typeof payload.released_at === 'string' ? payload.released_at : row.created_at
      const expiresMs = Date.parse(payloadExpiresAt)
      const releasedMs = Date.parse(payloadReleasedAt)
      if (
        payload.schema_version !== RETENTION_REBUILD_HOLD_MANUAL_RELEASE_SCHEMA_VERSION
        || payload.signal_date !== signalDate
        || payload.dataset_id !== DECISION_LOG_FLOOR_DATASET
        || payload.actor !== 'm1c'
        || verbatim.length < RETENTION_REBUILD_HOLD_MIN_APPROVAL_CHARS
        || !verbatim.includes(signalDate)
        || !payloadStatus
        || payloadStatus !== meta.ledger_status_at_release
        || payloadStatus !== currentEntry.status
        || !payloadExpiresAt
        || payloadExpiresAt !== meta.expires_at
        || !Number.isFinite(expiresMs)
        || !Number.isFinite(releasedMs)
        || nowMs > expiresMs
        || (nowMs - releasedMs) > RETENTION_REBUILD_HOLD_MANUAL_RELEASE_TTL_MS
      ) {
        continue
      }
      const verbatimSha = await sha256Text(verbatim)
      if (verbatimSha !== meta.wei_approval_sha256 || verbatimSha !== payload.wei_approval_sha256) continue
      verified.set(signalDate, {
        signal_date: signalDate,
        artifact_id: row.artifact_id,
        r2_key: row.r2_key,
        checksum: row.checksum,
        actor: 'm1c',
        wei_approval_sha256: verbatimSha,
        wei_approval_verbatim: verbatim,
        ledger_status_at_release: payloadStatus,
        created_at: row.created_at,
        expires_at: payloadExpiresAt,
      })
    } catch {
      continue
    }
  }
  return verified
}

export type RetentionRebuildHoldManualReleaseInput = {
  signalDate: string
  weiApprovalVerbatim: string
  actor: string
  approvalRef?: string | null
  reason?: string | null
  businessDate?: string | null
  nowIso?: string | null
}

export type RetentionRebuildHoldManualReleaseReceipt = {
  artifact_id: string
  r2_key: string
  checksum: string
  signal_date: string
  dataset_id: typeof DECISION_LOG_FLOOR_DATASET
  actor: 'm1c'
  ledger_status: string
  held_trading_days: number
  cutoff_date: string
  wei_approval_sha256: string
  wei_approval_verbatim: string
  approval_ref: string | null
  reason: string | null
  created_at: string
  expires_at: string
}

function validateManualReleaseInput(input: RetentionRebuildHoldManualReleaseInput): {
  signalDate: string
  weiApprovalVerbatim: string
  nowMs: number
} {
  const actor = String(input.actor ?? '').trim().toLowerCase()
  if (actor !== 'm1c') {
    throw new Error(`retention_hold_release_m1c_only:${actor || 'missing'}`)
  }
  if (typeof input.signalDate !== 'string') {
    throw new Error('retention_hold_release_invalid_date:non_string')
  }
  const signalDate = input.signalDate.trim()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(signalDate)) {
    throw new Error(`retention_hold_release_invalid_date:${signalDate}`)
  }
  if (typeof input.weiApprovalVerbatim !== 'string') {
    throw new Error('retention_hold_release_wei_approval_required')
  }
  const weiApprovalVerbatim = input.weiApprovalVerbatim.trim()
  if (weiApprovalVerbatim.length < RETENTION_REBUILD_HOLD_MIN_APPROVAL_CHARS) {
    throw new Error('retention_hold_release_wei_approval_required')
  }
  if (!weiApprovalVerbatim.includes(signalDate)) {
    throw new Error(`retention_hold_release_approval_date_mismatch:${signalDate}`)
  }
  const nowMs = input.nowIso ? Date.parse(input.nowIso) : Date.now()
  if (!Number.isFinite(nowMs)) {
    throw new Error('retention_hold_release_invalid_now')
  }
  return { signalDate, weiApprovalVerbatim, nowMs }
}

/**
 * Board #1036 F6 hardened manual release: M1-c-only override for an active, overdue
 * (>3 trading days) rebuild hold with string date-matched Wei approval, 24h expiry, and
 * ledger-status snapshot invalidation.
 */
export async function recordRetentionRebuildHoldManualRelease(
  env: Bindings,
  input: RetentionRebuildHoldManualReleaseInput,
): Promise<RetentionRebuildHoldManualReleaseReceipt> {
  if (!env.ARTIFACTS) throw new Error('retention_hold_release_r2_binding_missing')
  const { signalDate, weiApprovalVerbatim, nowMs } = validateManualReleaseInput(input)
  const learningDb = databaseForDataDomain(env, 'learning')
  const opsDb = databaseForDataDomain(env, 'ops')
  const floorState = await loadReleasedDateFloorState(learningDb, DECISION_LOG_FLOOR_DATASET)
  if (!floorState.receiptsTable) throw new Error('retention_hold_release_receipts_table_missing')
  if (floorState.floor != null && signalDate < floorState.floor) {
    throw new Error(`retention_hold_release_date_already_released:${signalDate}:floor=${floorState.floor}`)
  }
  const effectiveBusinessDate = normalizeBusinessDate(input.businessDate)
  const policy = await loadPolicy(opsDb, LEARNING_DRAIN_POLICY_ID)
  const datasetWindow = policyDatasetHotWindow(LEARNING_DRAIN_POLICY_ID, DECISION_LOG_FLOOR_DATASET, Number(policy.hot_retention_days))
  const cutoffDate = retentionHotDrainCutoff(effectiveBusinessDate, datasetWindow.days, DECISION_LOG_FLOOR_DATASET, effectiveBusinessDate)
  if (!(signalDate < cutoffDate)) {
    throw new Error(`retention_hold_release_no_active_hold:${signalDate}:not_before_cutoff=${cutoffDate}`)
  }
  const ledgerRow = await learningDb.prepare(`
    SELECT signal_date, status, updated_at
      FROM strategy_evidence_rebuild_runs_v5
     WHERE signal_date = ?
     LIMIT 1
  `).bind(signalDate).first<{ signal_date: string; status: string | null; updated_at: string | null }>()
  if (ledgerRow && normalizeRebuildStatus(ledgerRow.status) === 'success') {
    throw new Error(`retention_hold_release_no_active_hold:${signalDate}:success`)
  }
  if (!ledgerRow) {
    const decisionPresent = await learningDb.prepare(`
      SELECT 1 AS present
        FROM strategy_decision_log
       WHERE date = ?
       LIMIT 1
    `).bind(signalDate).first<{ present: number | string }>()
    if (!decisionPresent) {
      throw new Error(`retention_hold_release_no_active_hold:${signalDate}:missing`)
    }
  }
  const activeHold = await loadPendingStrategyEvidenceRebuildHold(learningDb, cutoffDate)
  const matchedEntry = activeHold.heldEntries.find((entry) => entry.signal_date === signalDate)
  if (!matchedEntry) {
    throw new Error(`retention_hold_release_no_active_hold:${signalDate}:not_in_active_hold`)
  }
  const ledgerStatus = matchedEntry.status
  const ledgerUpdatedAt = matchedEntry.updated_at
  const heldTradingDays = await countHeldRebuildTradingDays(env, signalDate, cutoffDate)
  if (heldTradingDays <= RETENTION_REBUILD_HOLD_ALERT_MAX_TRADING_DAYS) {
    throw new Error(
      `retention_hold_release_not_overdue:${signalDate}:${heldTradingDays}td<=${RETENTION_REBUILD_HOLD_ALERT_MAX_TRADING_DAYS}td`,
    )
  }

  const weiApprovalSha256 = await sha256Text(weiApprovalVerbatim)
  const approvalRef = input.approvalRef ? String(input.approvalRef).trim().slice(0, 300) || null : null
  const reason = input.reason ? String(input.reason).trim().slice(0, 500) || null : null
  const releasedAt = new Date(nowMs).toISOString()
  const expiresAt = new Date(nowMs + RETENTION_REBUILD_HOLD_MANUAL_RELEASE_TTL_MS).toISOString()

  const artifact = await writeEvidenceArtifact(env, {
    domain: RETENTION_REBUILD_HOLD_MANUAL_RELEASE_DOMAIN,
    businessDate: signalDate,
    producerRunId: `m1c-manual-release:${signalDate}:${weiApprovalSha256.replace(/^sha256:/, '').slice(0, 12)}`,
    retentionClass: 'incident_pinned',
    schemaVersion: RETENTION_REBUILD_HOLD_MANUAL_RELEASE_SCHEMA_VERSION,
    rowCount: 1,
    payload: {
      schema_version: RETENTION_REBUILD_HOLD_MANUAL_RELEASE_SCHEMA_VERSION,
      signal_date: signalDate,
      dataset_id: DECISION_LOG_FLOOR_DATASET,
      actor: 'm1c',
      ledger_status_at_release: ledgerStatus,
      ledger_updated_at_at_release: ledgerUpdatedAt,
      released_floor_at_release: floorState.floor,
      cutoff_date_at_release: cutoffDate,
      held_trading_days_at_release: heldTradingDays,
      wei_approval_verbatim: weiApprovalVerbatim,
      wei_approval_sha256: weiApprovalSha256,
      approval_ref: approvalRef,
      reason,
      released_at: releasedAt,
      expires_at: expiresAt,
    },
    metadata: {
      signal_date: signalDate,
      dataset_id: DECISION_LOG_FLOOR_DATASET,
      actor: 'm1c',
      ledger_status_at_release: ledgerStatus,
      cutoff_date_at_release: cutoffDate,
      held_trading_days_at_release: heldTradingDays,
      wei_approval_sha256: weiApprovalSha256,
      wei_approval_excerpt: weiApprovalVerbatim.slice(0, 160),
      approval_ref: approvalRef,
      released_at: releasedAt,
      expires_at: expiresAt,
    },
  })

  return {
    artifact_id: artifact.artifact_id,
    r2_key: artifact.r2_key,
    checksum: artifact.checksum,
    signal_date: signalDate,
    dataset_id: DECISION_LOG_FLOOR_DATASET,
    actor: 'm1c',
    ledger_status: ledgerStatus,
    held_trading_days: heldTradingDays,
    cutoff_date: cutoffDate,
    wei_approval_sha256: weiApprovalSha256,
    wei_approval_verbatim: weiApprovalVerbatim,
    approval_ref: approvalRef,
    reason,
    created_at: artifact.created_at,
    expires_at: expiresAt,
  }
}

/**
 * Board #1036 (F1 + SA Decisions): Read ALL unclosed (`status != 'success'`, including
 * `pending`, `failed`, `blocked`, NULL, or any unrecognized status) rows in
 * `strategy_evidence_rebuild_runs_v5` AND any trading day in `[floor, requestedCutoffDate)`
 * that has rows in `strategy_decision_log` but is completely missing from
 * `strategy_evidence_rebuild_runs_v5` (`status = 'missing_ledger'`).
 *
 * Uses PRIMARY KEY range index on `strategy_evidence_rebuild_runs_v5(signal_date)` and
 * per-day B-tree `MIN(date)` skip-seeks on `strategy_decision_log(date)` (SEARCH, no table scan,
 * no temp sort, O(days) row reads instead of O(rows)).
 * Excludes only dates carrying a SHA-256-verified M1-c manual release receipt with verbatim Wei approval.
 * Fails closed on DB/receipts-table errors so retention never advances the floor blindly.
 */
export async function loadPendingStrategyEvidenceRebuildHold(
  learningDb: D1Database,
  requestedCutoffDate: string,
  options?: {
    opsDb?: D1Database | null
    artifacts?: Bindings['ARTIFACTS'] | null
    nowIso?: string | null
  },
): Promise<PendingStrategyEvidenceRebuildHold> {
  const floorState = await loadReleasedDateFloorState(learningDb, DECISION_LOG_FLOOR_DATASET)
  if (!floorState.receiptsTable) {
    throw new Error('retention_hot_drain_pending_rebuild_check_failed:receipts_table_missing')
  }
  const lowerBound = floorState.floor ?? ''
  const { results } = await learningDb.prepare(`
    SELECT signal_date, status, updated_at
      FROM strategy_evidence_rebuild_runs_v5
     WHERE signal_date >= ?
       AND signal_date < ?
     ORDER BY signal_date ASC
  `).bind(lowerBound, requestedCutoffDate).all<{ signal_date: string; status: string | null; updated_at: string | null }>()

  const allLedgerDates = new Set<string>()
  const rawEntries: HeldRebuildEntry[] = []
  for (const row of results ?? []) {
    const signalDate = String(row.signal_date ?? '').slice(0, 10)
    if (!/^\d{4}-\d{2}-\d{2}$/.test(signalDate)) continue
    allLedgerDates.add(signalDate)
    const status = normalizeRebuildStatus(row.status)
    if (status !== 'success') {
      rawEntries.push({
        signal_date: signalDate,
        status,
        updated_at: row.updated_at == null ? null : String(row.updated_at),
      })
    }
  }

  // Board #1036 SA Decision #1 (12/29): a date with strategy_decision_log rows but NO row in
  // strategy_evidence_rebuild_runs_v5 is treated as unbuilt ('missing_ledger') and held/alerted.
  // Skip-scan by MIN(date) so we read 1 index entry per distinct day (not 22k rows/day).
  let decisionCursor = lowerBound
  for (let steps = 0; steps < 400 && decisionCursor < requestedCutoffDate; steps++) {
    const nextRow = await learningDb.prepare(`
      SELECT MIN(date) AS signal_date
        FROM strategy_decision_log
       WHERE date >= ?
         AND date < ?
    `).bind(decisionCursor, requestedCutoffDate).first<{ signal_date: string | null }>()
    const found = String(nextRow?.signal_date ?? '').slice(0, 10)
    if (!/^\d{4}-\d{2}-\d{2}$/.test(found) || found < decisionCursor || found >= requestedCutoffDate) {
      break
    }
    if (!allLedgerDates.has(found)) {
      rawEntries.push({
        signal_date: found,
        status: 'missing_ledger',
        updated_at: null,
      })
    }
    decisionCursor = dateOffset(found, 1)
  }

  rawEntries.sort((left, right) => left.signal_date.localeCompare(right.signal_date))

  const manualReleases = rawEntries.length > 0 && options?.opsDb && options?.artifacts
    ? await loadVerifiedRetentionRebuildHoldManualReleases(
      options.opsDb,
      options.artifacts,
      rawEntries,
      options.nowIso ?? new Date().toISOString(),
    )
    : new Map<string, VerifiedManualHoldRelease>()

  const heldEntries: HeldRebuildEntry[] = []
  const manuallyReleasedDates: Array<{ signal_date: string; artifact_id: string; wei_approval_sha256: string }> = []
  for (const entry of rawEntries) {
    const release = manualReleases.get(entry.signal_date)
    if (release) {
      manuallyReleasedDates.push({
        signal_date: entry.signal_date,
        artifact_id: release.artifact_id,
        wei_approval_sha256: release.wei_approval_sha256,
      })
      continue
    }
    heldEntries.push(entry)
  }

  const pendingDates = heldEntries.map((entry) => entry.signal_date)
  return {
    currentFloor: floorState.floor,
    pendingDates,
    heldEntries,
    holdDate: heldEntries[0]?.signal_date ?? null,
    holdStatus: heldEntries[0]?.status ?? null,
    manuallyReleasedDates,
  }
}

type DrainPolicyResult = {
  policy_id: RetentionHotWindowDrainPolicyId
  status: 'dry_run' | 'success' | 'error'
  cutoff_date: string
  dataset_cutoffs: Record<string, string | null>
  scanned_rows: number
  archived_rows: number
  deleted_rows: number
  archived_bytes: number
  backlog_remaining: boolean
  continue_rounds_despite_error?: boolean
  // Archive-only sources without a verified cold reader: not drained, not a policy error.
  blocked_datasets: string[]
  held_rebuilds: RebuildHoldSummary[]
  manually_released_rebuilds: ManualHoldReleaseSummary[]
  datasets: DrainDatasetResult[]
  error?: string
}

// Pilot: one call drains only the oldest eligible day of each source, so size_after can be
// compared with that day's bytes. The day is pinned for every round of the call.
type PilotDays = Map<string, string>

async function pilotCutoff(db: D1Database, source: RetentionArchiveSource, cutoffDate: string,
  pilot: PilotDays): Promise<string> {
  const key = `${source.sourceDomain}:${source.datasetId}`
  const pinned = pilot.get(key)
  if (pinned) return pinned
  const pg = pgExecutorForDatabase(db)
  let row: { oldest: string | null } | null = null
  if (pg) {
    row = (await pg.query<{ oldest: string | null }>(buildRetentionPilotCutoffPgSql(source), [cutoffDate])).rows[0] ?? null
  } else {
    // Same bounded scan as the candidate select (market sources: archive-only form, not per-symbol anchors).
    const scan = retentionCandidateScan(source)
    row = await db.prepare(`SELECT MIN(${source.dateExpression}) AS oldest FROM ${source.fromSql}
      WHERE (${scan.eligibilitySql}) AND ${source.dateExpression}<${scan.upperBound}`)
      .bind(cutoffDate).first<{ oldest: string | null }>()
  }
  const oldest = String(row?.oldest ?? '').slice(0, 10)
  const next = /^\d{4}-\d{2}-\d{2}$/.test(oldest) ? dateOffset(oldest, 1) : cutoffDate
  const cutoff = next < cutoffDate ? next : cutoffDate
  pilot.set(key, cutoff)
  return cutoff
}

async function rowsRemainBefore(db: D1Database, source: RetentionArchiveSource, from: string, cutoffDate: string) {
  if (from >= cutoffDate) return false
  const pg = pgExecutorForDatabase(db)
  if (pg) {
    const res = await pg.query(buildRetentionRowsRemainBeforePgSql(source), [from, cutoffDate])
    return res.rows.length > 0
  }
  const scan = retentionCandidateScan(source)
  return await db.prepare(`SELECT 1 FROM ${source.fromSql} WHERE (${scan.eligibilitySql})
    AND ${source.dateExpression}>=? AND ${source.dateExpression}<${scan.upperBound} LIMIT 1`).bind(from, cutoffDate).first() != null
}

function normalizeBusinessDate(value?: string | null): string {
  const trimmed = String(value ?? '').trim()
  if (/^\d{4}-\d{2}-\d{2}$/.test(trimmed)) return trimmed
  return taipeiToday()
}

function dateOffset(date: string, days: number): string {
  const base = new Date(`${date}T00:00:00.000Z`)
  return new Date(base.getTime() + days * 86_400_000).toISOString().slice(0, 10)
}

function predictionArchiveKeys(rows: Record<string, unknown>[]) {
  const generated = rows.map(row => String(row.generated_at ?? '')).filter(Boolean).sort()
  // Ensemble stock ids per prediction_date: set readers (price-horizon candidate dates and ids)
  // answer from the manifest without downloading the chunk.
  const ensemble: Record<string, number[]> = {}
  for (const row of rows) {
    if (row.model_name !== 'ensemble' || typeof row.prediction_date !== 'string') continue
    const ids = ensemble[row.prediction_date] ??= []
    if (!ids.includes(Number(row.stock_id))) ids.push(Number(row.stock_id))
  }
  return { stock_keys: [...new Set(rows.map(row => row.stock_id))], ensemble_stock_dates: ensemble,
    ...(generated.length === rows.length ? { generated_coverage_start: generated[0], generated_coverage_end: generated.at(-1) } : {}) }
}

function cleanPart(value: unknown): string {
  return String(value ?? '').replace(/[^A-Za-z0-9_.=-]+/g, '_').slice(0, 140)
}

async function loadPolicy(
  opsDb: D1Database,
  policyId: RetentionHotWindowDrainPolicyId,
): Promise<PolicyRow> {
  const pg = pgExecutorForDatabase(opsDb)
  const row = pg
    ? ((await pg.query<PolicyRow>(RETENTION_HOT_WINDOW_DRAIN_PG_SQL.loadPolicy.pgSql, [policyId])).rows[0] ?? null)
    : await opsDb.prepare(`
    SELECT policy_id, hot_retention_days, cold_retention_days, archive_store,
           action, hard_reference_protected, status
      FROM data_retention_policies
     WHERE policy_id=?
  `).bind(policyId).first<PolicyRow>()
  if (!row) throw new Error(`retention_policy_missing:${policyId}`)
  if (row.status !== 'active') throw new Error(`retention_policy_not_active:${policyId}:${row.status}`)
  if (row.archive_store !== 'r2') {
    throw new Error(`retention_hot_drain_requires_r2:${policyId}:${row.archive_store}`)
  }
  if (row.action !== 'archive_delete') {
    throw new Error(`retention_hot_drain_action_not_archive_delete:${policyId}:${row.action}`)
  }
  if (Number(row.hard_reference_protected) !== 1) {
    throw new Error(`retention_hot_drain_hard_reference_policy_missing:${policyId}`)
  }
  if (Number(row.cold_retention_days ?? 0) <= 0) {
    throw new Error(`retention_hot_drain_cold_window_missing:${policyId}`)
  }
  return row
}

async function loadCandidates(
  db: D1Database,
  source: RetentionArchiveSource,
  cutoffDate: string,
  limit: number,
): Promise<{ rows: Record<string, unknown>[]; hasMore: boolean }> {
  const pg = pgExecutorForDatabase(db)
  if (pg) {
    const domain = resolvePgRetentionDomain(source)
    if (!source.deleteTable) throw new Error('retention_bounded_select_contract_invalid')
    const colRes = await pg.query<{ name: string }>(
      RETENTION_HOT_WINDOW_DRAIN_PG_SQL.readTableColumns.pgSql,
      [domain, source.deleteTable],
    )
    const columns = colRes.rows.map((r) => r.name)
    const sql = buildBoundedRetentionSelectPg(source, columns)
    const res = await pg.query<Record<string, unknown>>(sql, [cutoffDate, limit, RETENTION_CHUNK_MAX_BYTES])
    const rows = res.rows
    const last = rows.at(-1)
    const dateColumn = source.dateExpression.split('.')[1]
    if (!dateColumn || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(dateColumn)) throw new Error('retention_source_date_invalid')
    const binds = !last ? [cutoffDate]
      : source.candidateDayOrder?.length ? [cutoffDate, JSON.stringify(rows.map((row) => row.__cursor_key))]
        : [cutoffDate, last[dateColumn], last[dateColumn], last.__cursor_key]
    const probeRes = await pg.query(buildRetentionBacklogProbePg(source, last != null), binds)
    const hasNext = probeRes.rows.length > 0
    if (!rows.length && hasNext) throw new Error(`retention_row_requires_large_object_path:${source.datasetId}`)
    return { rows, hasMore: hasNext }
  }
  const info = await db.prepare('SELECT name FROM pragma_table_info(?)')
    .bind(source.deleteTable).all<{ name: string }>()
  const sql = buildBoundedRetentionSelect(source, (info.results ?? []).map(row => row.name))
  const result = await db.prepare(sql).bind(cutoffDate, limit, RETENTION_CHUNK_MAX_BYTES).all<Record<string, unknown>>()
  const rows = result.results ?? []
  const last = rows.at(-1)
  const dateColumn = source.dateExpression.split('.')[1]
  if (!dateColumn || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(dateColumn)) throw new Error('retention_source_date_invalid')
  const binds = !last ? [cutoffDate]
    : source.candidateDayOrder?.length ? [cutoffDate, JSON.stringify(rows.map(row => row.__cursor_key))]
      : [cutoffDate, last[dateColumn], last[dateColumn], last.__cursor_key]
  const next = await db.prepare(buildRetentionBacklogProbe(source, last != null)).bind(...binds).first()
  if (!rows.length && next) throw new Error(`retention_row_requires_large_object_path:${source.datasetId}`)
  return { rows, hasMore: next != null }
}

function recheckQuery(source: RetentionArchiveSource, keyCount: number): string {
  const placeholders = Array.from({ length: keyCount }, () => '?').join(',')
  return `
    SELECT * FROM (
      SELECT ${source.keyExpression} AS __cursor_key,
             substr(${source.dateExpression}, 1, 10) AS __archive_date,
             ${source.selectSql}
        FROM ${source.fromSql}
       WHERE (${source.eligibilitySql})
    ) archive_rows
   WHERE __archive_date IS NOT NULL
     AND __archive_date < ?
     AND __cursor_key IN (${placeholders})
   ORDER BY ${source.dateExpression.split('.')[1]} ASC, __cursor_key ASC
  `
}

async function assertRowsUnchanged(
  db: D1Database,
  source: RetentionArchiveSource,
  cutoffDate: string,
  archivedRows: Record<string, unknown>[],
): Promise<void> {
  const pg = pgExecutorForDatabase(db)
  const pgColumns = pg && archivedRows.length
    ? Object.keys(archivedRows[0]).filter((k) => k !== '__cursor_key' && k !== '__archive_date')
    : null
  for (let offset = 0; offset < archivedRows.length; offset += 40) {
    const chunk = archivedRows.slice(offset, offset + 40)
    const keys = chunk.map((row) => row.__cursor_key)
    const currentRows = pg && pgColumns
      ? (await pg.query<Record<string, unknown>>(
        buildRetentionRecheckQueryPgSql(source, keys.length, pgColumns),
        [cutoffDate, ...keys],
      )).rows
      : ((await db.prepare(recheckQuery(source, keys.length))
        .bind(cutoffDate, ...keys)
        .all<Record<string, unknown>>()).results ?? [])
    const [expectedChecksum, currentChecksum] = await Promise.all([
      sha256Text(JSON.stringify(chunk)),
      sha256Text(JSON.stringify(currentRows)),
    ])
    if (currentRows.length !== chunk.length || currentChecksum !== expectedChecksum) {
      throw new Error(
        `retention_hot_drain_source_changed:${source.datasetId}:`
        + `expected=${chunk.length} actual=${currentRows.length}`,
      )
    }
  }
}

async function deleteVerifiedRows(
  db: D1Database,
  source: RetentionArchiveSource,
  cutoffDate: string,
  rows: Record<string, unknown>[],
  artifact: { artifact_id: string; checksum: string },
  projection?: ReplayReleaseProjection,
  ownerContext?: RetentionOwnerContext,
): Promise<number> {
  await assertRowsUnchanged(db, source, cutoffDate, rows)
  return releaseArchivedRows(db, source, cutoffDate, rows, artifact, projection, ownerContext)
}

type CheckpointInput = Parameters<typeof checkpointRetentionItem>[1]
type CursorState = { status: string; backlog_remaining: number; last_error: string | null; updated_today: number }
// A no-op ledger entry (blocked source, or no eligible rows) whose cursor would not change.
type DeferredCheckpoint = { input: CheckpointInput; blocked: boolean; cursorStatus: 'running' | 'cycle_complete' }

async function loadPolicyCursors(opsDb: D1Database, policyId: string): Promise<Map<string, CursorState>> {
  const pg = pgExecutorForDatabase(opsDb)
  if (pg) {
    const res = await pg.query<CursorState & { dataset_id: string }>(
      RETENTION_HOT_WINDOW_DRAIN_PG_SQL.loadPolicyCursors.pgSql,
      [policyId],
    )
    return new Map(res.rows.map((row) => [row.dataset_id, row]))
  }
  // PRIMARY KEY(policy_id, dataset_id) prefix seek; one row per dataset of the policy.
  const { results } = await opsDb.prepare(`
    SELECT dataset_id, status, backlog_remaining, last_error,
           date(updated_at) = date('now') AS updated_today
      FROM data_retention_cursors
     WHERE policy_id=?
  `).bind(policyId).all<CursorState & { dataset_id: string }>()
  return new Map((results ?? []).map((row) => [row.dataset_id, row]))
}

function cursorUnchanged(cursors: Map<string, CursorState>, item: DeferredCheckpoint): boolean {
  const cursor = cursors.get(item.input.datasetId)
  return cursor != null && cursor.status === item.cursorStatus
    && Number(cursor.backlog_remaining) === (item.input.backlogRemaining ? 1 : 0)
    && (cursor.last_error ?? null) === (item.input.error?.slice(0, 1000) ?? null)
}

async function runPolicy(
  env: Bindings,
  opsDb: D1Database,
  policyId: RetentionHotWindowDrainPolicyId,
  businessDate: string,
  limit: number,
  dryRun: boolean,
  pilot: PilotDays | null,
  datasetIds: ReadonlySet<string> | null = null,
): Promise<DrainPolicyResult> {
  const policy = await loadPolicy(opsDb, policyId)
  const config = retentionR2PolicyConfig(policyId)
  if (!config) throw new Error(`retention_hot_drain_r2_config_missing:${policyId}`)
  const cutoffDate = dateOffset(businessDate, -Number(policy.hot_retention_days))
  const runId = `${dryRun ? 'retention-hot-window-preflight' : 'retention-hot-window-drain'}:`
    + `${policyId}:${businessDate}:${Date.now().toString(36)}`
  const datasets: DrainDatasetResult[] = []
  let scannedRows = 0
  let archivedRows = 0
  let deletedRows = 0
  let archivedBytes = 0
  const errors: string[] = []
  let hasFatalError = false
  let hasDeletableMore = false
  const blockedDatasets: string[] = []
  const heldRebuilds: RebuildHoldSummary[] = []
  const manuallyReleasedRebuilds: ManualHoldReleaseSummary[] = []
  const datasetCutoffs: Record<string, string | null> = {}

  // Ledger writes are lazy: a pass that archives nothing and changes no cursor writes no OPS row,
  // except one compact heartbeat a UTC day (readiness wants a drain cursor updated within 2 days;
  // the storage-health closure wants a drain run within 7 days).
  const cursors = dryRun ? new Map<string, CursorState>() : await loadPolicyCursors(opsDb, policyId)
  let runStarted = false
  let runFinished = false
  const startRun = async () => {
    if (dryRun || runStarted) return
    await beginRetentionRun(opsDb, { runId, policyId, businessDate })
    runStarted = true
  }
  const deferred: DeferredCheckpoint[] = []

  try {
    // D1-M3 + Card #631 PR-1 (C-7): gated policies drain only through an active OPS dataset gate.
    // A failed gate read keeps every gated dataset blocked; ungated sources still run.
    const isGatedPolicy = (GATED_DRAIN_POLICY_IDS as readonly string[]).includes(policyId)
    let gates = new Map<string, LearningDrainGate>(), gateReadFailed = false
    if (isGatedPolicy) {
      try { gates = await loadPolicyDrainGates(opsDb, policyId) } catch (error) {
        gateReadFailed = true
        console.error('retention_policy_gate_read_failed', policyId, error instanceof Error ? error.message.slice(0, 160) : 'unknown')
      }
    }
    // A dataset filter (datasets=...) leaves the other sources of the policy untouched: no candidate
    // read, no checkpoint, no cursor change. One job per dataset keeps a gate change from making an
    // existing job of the same policy start deleting (the predictions job pins datasets=predictions).
    const resolved = config.sources.filter(source => !datasetIds || datasetIds.has(source.datasetId)).map(source => {
      if (!datasetIds && retentionHotDrainExplicitOnly(policyId, source.datasetId))
        return { source, hotRetentionDays: null, hotWindowUnit: 'days' as const, blockedReason: 'dataset_requires_explicit_filter' }
      if (source.sourceDomain === 'execution' && retentionSourceRequiresGateway('execution', retentionSourceDatabase(env, 'execution')))
        return { source, hotRetentionDays: null, hotWindowUnit: 'days' as const, blockedReason: RETENTION_EXECUTION_REQUIRES_GATEWAY }
      const item = resolvePolicyDrainSource(policyId, source, gates)
      return gateReadFailed && item.blockedReason === 'gate_missing' ? { ...item, blockedReason: 'gate_read_failed' } : item
    })
    const drainSources = resolved.filter(item => !item.blockedReason && item.source.deleteTable && item.source.deleteKeyColumn)
    for (const { source, blockedReason } of resolved.filter(item => !drainSources.includes(item))) {
      const gatewayRequired = blockedReason === RETENTION_EXECUTION_REQUIRES_GATEWAY
      const message = gatewayRequired
        ? RETENTION_EXECUTION_REQUIRES_GATEWAY
        : `cold_reader_not_verified:${source.datasetId}${blockedReason ? `:${blockedReason}` : ''}`
      if (gatewayRequired) {
        console.warn('retention_hot_drain_skipped_gateway_required', policyId, source.datasetId, RETENTION_EXECUTION_REQUIRES_GATEWAY)
      }
      blockedDatasets.push(source.datasetId)
      const blockedWin = policyDatasetHotWindow(policyId, source.datasetId, Number(policy.hot_retention_days))
      const blockedCutoff = dateOffset(businessDate, -blockedWin.days)
      datasetCutoffs[source.datasetId] = blockedCutoff
      datasets.push({ dataset_id: source.datasetId, source_domain: source.sourceDomain,
        cutoff_date: blockedCutoff, candidates: 0, archived_rows: 0, deleted_rows: 0,
        archived_bytes: 0, artifact_id: null, checksum: null, backlog_remaining: true,
        status: gatewayRequired ? 'skipped' : 'blocked', error: message })
      if (!dryRun) deferred.push({ blocked: true, cursorStatus: 'running', input: {
        runId, policyId, datasetId: `hot-drain:${source.datasetId}`, status: 'skipped',
        backlogRemaining: true, error: message,
        evidence: { delete_executor: false, candidate_count_known: false, dry_run: false, blocked: true, reason: message },
      } })
    }
    const sessionCutoffCache = new Map<number, string | null>()
    for (const { source: configured, hotRetentionDays: datasetHotDays, hotWindowUnit } of drainSources) {
      // A gated dataset carries its own hot window & unit (days or sessions); others use the policy window.
      // The reader floor (predictions / price_horizon_labels_v2: 120 + 7 days) still bounds calendar-day cutoffs.
      const hotDays = datasetHotDays ?? Number(policy.hot_retention_days)
      const unit = hotWindowUnit ?? 'days'
      let floorCutoff: string | null = null
      let sourceDb: D1Database | null = null
      // Set between the R2 archive write and a committed delete; a failure in between leaves an orphan.
      let unreleased: { artifact_id: string; checksum: string } | null = null
      try {
        if (unit === 'sessions') {
          if (sessionCutoffCache.has(hotDays)) {
            floorCutoff = sessionCutoffCache.get(hotDays) ?? null
          } else {
            const marketDb = databaseForDataDomain(env, 'market')
            const effectiveDate = businessDate <= taipeiToday() ? businessDate : taipeiToday()
            floorCutoff = await resolveSessionCutoffDate(marketDb, effectiveDate, hotDays)
            sessionCutoffCache.set(hotDays, floorCutoff)
          }
        } else {
          floorCutoff = retentionHotDrainCutoff(businessDate, hotDays, configured.datasetId)
        }
        datasetCutoffs[configured.datasetId] = floorCutoff
        if (floorCutoff == null) {
          datasets.push({
            dataset_id: configured.datasetId,
            source_domain: configured.sourceDomain,
            cutoff_date: null,
            candidates: 0,
            archived_rows: 0,
            deleted_rows: 0,
            archived_bytes: 0,
            artifact_id: null,
            checksum: null,
            backlog_remaining: false,
            status: dryRun ? 'dry_run' : 'skipped',
          })
          if (!dryRun) {
            deferred.push({ blocked: false, cursorStatus: 'cycle_complete', input: {
              runId,
              policyId,
              datasetId: `hot-drain:${configured.datasetId}`,
              status: 'skipped',
              deletedRows: 0,
              backlogRemaining: false,
              cycleComplete: true,
              evidence: {
                schema_version: 'd1-retention-hot-window-drain-v1',
                delete_executor: true,
                dry_run: false,
                cutoff_date: null,
                hot_window_sessions: hotDays,
                reason: 'insufficient_trading_sessions',
              },
            } })
          }
          continue
        }
        sourceDb = retentionSourceDatabase(env, configured.sourceDomain)
        const requestedFloorCutoff = floorCutoff
        let heldPendingDates: string[] = []
        let heldRebuild: RebuildHoldSummary | undefined
        let manuallyReleasedDates: Array<{ signal_date: string; artifact_id: string; wei_approval_sha256: string }> = []
        if (configured.sourceDomain === 'learning' && configured.datasetId === DECISION_LOG_FLOOR_DATASET) {
          const hold = await loadPendingStrategyEvidenceRebuildHold(sourceDb, floorCutoff, {
            opsDb,
            artifacts: env.ARTIFACTS,
          })
          manuallyReleasedDates = hold.manuallyReleasedDates
          if (manuallyReleasedDates.length > 0) {
            const releasedList = manuallyReleasedDates.map((item) => item.signal_date).join(',')
            console.warn(JSON.stringify({
              event: 'retention_hot_drain_manual_release_honored',
              policy_id: policyId,
              dataset_id: configured.datasetId,
              business_date: businessDate,
              manually_released_dates: manuallyReleasedDates,
            }))
            let releaseAlertDelivery: string | null = null
            if (!dryRun) {
              try {
                const { sendOperatorAlertOnce } = await import('./operatorAlert')
                const dedupKey = `alert:retention-rebuild-hold-manual-release:${releasedList}:${businessDate}`
                const msg = [
                  `[Retention Rebuild Hold Manual Release Honored] dataset=${configured.datasetId}`,
                  `dates=${releasedList} business_date=${businessDate} requested_cutoff=${requestedFloorCutoff}`,
                  `artifacts=${manuallyReleasedDates.map((item) => item.artifact_id).join(',')}`,
                ].join('\n')
                releaseAlertDelivery = await sendOperatorAlertOnce(
                  env,
                  dedupKey,
                  'retention-hot-window-drain',
                  msg,
                )
              } catch (alertErr) {
                releaseAlertDelivery = 'not_sent:delivery_failed'
                console.warn(
                  'retention_hot_drain_manual_release_alert_failed',
                  alertErr instanceof Error ? alertErr.message.slice(0, 160) : String(alertErr).slice(0, 160),
                )
              }
            }
            for (const item of manuallyReleasedDates) {
              manuallyReleasedRebuilds.push({
                ...item,
                ...(releaseAlertDelivery ? { alert_delivery: releaseAlertDelivery } : {}),
              })
            }
          }
          if (hold.holdDate && hold.holdDate < floorCutoff) {
            floorCutoff = hold.holdDate
            heldPendingDates = hold.pendingDates
            datasetCutoffs[configured.datasetId] = floorCutoff
            const heldTradingDays = await countHeldRebuildTradingDays(env, hold.holdDate, requestedFloorCutoff)
            const estimatedExtraMbLow = heldTradingDays * ESTIMATED_DECISION_LOG_MB_PER_TRADING_DAY_LOW
            const estimatedExtraMbHigh = heldTradingDays * ESTIMATED_DECISION_LOG_MB_PER_TRADING_DAY_HIGH
            const estimatedExtraRows = heldTradingDays * ESTIMATED_DECISION_LOG_ROWS_PER_TRADING_DAY
            const overdue = heldTradingDays > RETENTION_REBUILD_HOLD_ALERT_MAX_TRADING_DAYS
            const holdStatus = hold.holdStatus ?? 'unknown'
            heldRebuild = {
              dataset_id: configured.datasetId,
              hold_date: hold.holdDate,
              status: holdStatus,
              held_trading_days: heldTradingDays,
              estimated_extra_mb_low: estimatedExtraMbLow,
              estimated_extra_mb_high: estimatedExtraMbHigh,
              estimated_extra_rows: estimatedExtraRows,
              overdue,
              all_dates: heldPendingDates,
              all_entries: hold.heldEntries,
            }
            heldRebuilds.push(heldRebuild)
            if (overdue) {
              const alertMessage = [
                `[Retention Rebuild Hold Overdue] dataset=${configured.datasetId}`,
                `date=${hold.holdDate} status=${holdStatus} held_trading_days=${heldTradingDays} (threshold=${RETENTION_REBUILD_HOLD_ALERT_MAX_TRADING_DAYS})`,
                `estimated_extra_capacity=${estimatedExtraMbLow}-${estimatedExtraMbHigh} MB (~${estimatedExtraRows} rows)`,
                `requested_cutoff=${requestedFloorCutoff} effective_cutoff=${floorCutoff}`,
                `action=NO_AUTO_RELEASE; fix V5 rebuild or ask Wei for verbatim approval to invoke M1-c manual release (POST /api/admin/retention/rebuild-hold/release).`,
              ].join('\n')
              console.error(JSON.stringify({
                event: 'retention_hot_drain_rebuild_hold_overdue',
                policy_id: policyId,
                dataset_id: configured.datasetId,
                business_date: businessDate,
                requested_cutoff_date: requestedFloorCutoff,
                effective_cutoff_date: floorCutoff,
                current_released_floor: hold.currentFloor,
                hold_date: hold.holdDate,
                rebuild_status: holdStatus,
                held_trading_days: heldTradingDays,
                estimated_extra_mb_low: estimatedExtraMbLow,
                estimated_extra_mb_high: estimatedExtraMbHigh,
                estimated_extra_rows: estimatedExtraRows,
                held_entries: hold.heldEntries,
              }))
              if (!dryRun) {
                try {
                  const { sendOperatorAlertOnce } = await import('./operatorAlert')
                  const dedupKey = `alert:retention-rebuild-hold:${hold.holdDate}:${businessDate}`
                  heldRebuild.alert_delivery = await sendOperatorAlertOnce(
                    env,
                    dedupKey,
                    'retention-hot-window-drain',
                    alertMessage,
                  )
                } catch (alertErr) {
                  heldRebuild.alert_delivery = 'not_sent:delivery_failed'
                  console.warn(
                    'retention_hot_drain_rebuild_hold_alert_failed',
                    alertErr instanceof Error ? alertErr.message.slice(0, 160) : String(alertErr).slice(0, 160),
                  )
                }
              }
            } else {
              console.warn(JSON.stringify({
                event: 'retention_hot_drain_held_for_pending_rebuild',
                policy_id: policyId,
                dataset_id: configured.datasetId,
                business_date: businessDate,
                requested_cutoff_date: requestedFloorCutoff,
                effective_cutoff_date: floorCutoff,
                current_released_floor: hold.currentFloor,
                hold_date: hold.holdDate,
                rebuild_status: holdStatus,
                held_trading_days: heldTradingDays,
                estimated_extra_mb_low: estimatedExtraMbLow,
                estimated_extra_mb_high: estimatedExtraMbHigh,
                estimated_extra_rows: estimatedExtraRows,
                held_pending_dates: heldPendingDates,
                held_entries: hold.heldEntries,
              }))
            }
          }
        }
        const overdueHoldError = heldRebuild?.overdue
          ? `retention_hot_drain_rebuild_hold_overdue:${heldRebuild.hold_date}:status=${heldRebuild.status}`
            + `:held_trading_days=${heldRebuild.held_trading_days}`
            + `:est_mb=${heldRebuild.estimated_extra_mb_low}-${heldRebuild.estimated_extra_mb_high}`
          : undefined
        // G6 single-owner check — SPEC v2 §5 #1-#2. Read domain routing ONCE at round start
        // and verify handle ownership before touching candidates or transactions.
        let roundOwner: Awaited<ReturnType<typeof readRetentionOwnerAtRoundStart>> | null = null
        if (configured.sourceDomain !== 'legacy') {
          roundOwner = await readRetentionOwnerAtRoundStart(env, configured.sourceDomain as DataDomain, sourceDb)
        }
        let ownerFields: Partial<{ readonly source_engine: 'd1' | 'pg'; readonly routing_revision: string }> = {}
        if (roundOwner) ownerFields = retentionReceiptOwnerFields(roundOwner)
        const sourceCutoff = pilot
          ? await pilotCutoff(sourceDb, retentionSourceAtCutoff(configured, floorCutoff), floorCutoff, pilot) : floorCutoff
        const source = retentionSourceAtCutoff(configured, sourceCutoff)
        const reconciliation = dryRun ? null : await reconcileRetentionReleases(env, sourceDb, source, policyId)
        if (!dryRun) await retireRecentUnreleasedArchives(env, sourceDb, source, policyId)
        const candidates = await loadCandidates(sourceDb, source, sourceCutoff, limit)
        const rows = candidates.rows
        const deletableMore = candidates.hasMore || Boolean(reconciliation?.backlog_remaining)
          || (pilot != null && await rowsRemainBefore(sourceDb, source, sourceCutoff, floorCutoff))
        const hasMore = deletableMore || heldPendingDates.length > 0
        scannedRows += rows.length
        if (dryRun) {
          datasets.push({
            dataset_id: source.datasetId,
            source_domain: source.sourceDomain,
            ...ownerFields,
            cutoff_date: sourceCutoff,
            ...(heldPendingDates.length > 0
              ? {
                  requested_cutoff_date: requestedFloorCutoff,
                  held_for_pending_rebuild_dates: heldPendingDates,
                  held_rebuild: heldRebuild,
                }
              : {}),
            ...(manuallyReleasedDates.length > 0 ? { manually_released_rebuild_dates: manuallyReleasedDates } : {}),
            candidates: rows.length,
            archived_rows: 0,
            deleted_rows: 0,
            archived_bytes: 0,
            artifact_id: null,
            checksum: null,
            backlog_remaining: hasMore,
            status: 'dry_run',
            ...(overdueHoldError ? { error: overdueHoldError } : {}),
          })
          continue
        }
        if (!rows.length) {
          const heldReason = overdueHoldError ?? (heldPendingDates.length > 0
            ? `held_for_pending_rebuild:${heldPendingDates.join(',')}`
            : undefined)
          if (overdueHoldError) errors.push(`${source.datasetId}:${overdueHoldError}`)
          datasets.push({
            dataset_id: source.datasetId,
            source_domain: source.sourceDomain,
            ...ownerFields,
            cutoff_date: sourceCutoff,
            ...(heldPendingDates.length > 0
              ? {
                  requested_cutoff_date: requestedFloorCutoff,
                  held_for_pending_rebuild_dates: heldPendingDates,
                  held_rebuild: heldRebuild,
                }
              : {}),
            ...(manuallyReleasedDates.length > 0 ? { manually_released_rebuild_dates: manuallyReleasedDates } : {}),
            candidates: 0,
            archived_rows: 0,
            deleted_rows: 0,
            archived_bytes: 0,
            artifact_id: null,
            checksum: null,
            backlog_remaining: hasMore,
            status: overdueHoldError ? 'error' : 'skipped',
            ...(heldReason ? { error: heldReason } : {}),
          })
          if (overdueHoldError) {
            await startRun()
            await checkpointRetentionItem(opsDb, {
              runId,
              policyId,
              datasetId: `hot-drain:${source.datasetId}`,
              status: 'error',
              deletedRows: 0,
              backlogRemaining: hasMore,
              cycleComplete: false,
              error: overdueHoldError,
              evidence: {
                schema_version: 'd1-retention-hot-window-drain-v1',
                delete_executor: true,
                dry_run: false,
                ...ownerFields,
                cutoff_date: sourceCutoff,
                requested_cutoff_date: requestedFloorCutoff,
                held_for_pending_rebuild_dates: heldPendingDates,
                held_rebuild: heldRebuild,
                reason: 'held_for_unclosed_rebuild_overdue',
              },
            })
          } else {
            deferred.push({ blocked: false, cursorStatus: hasMore ? 'running' : 'cycle_complete', input: {
              runId,
              policyId,
              datasetId: `hot-drain:${source.datasetId}`,
              status: 'skipped',
              deletedRows: 0,
              backlogRemaining: hasMore,
              cycleComplete: !hasMore,
              ...(heldReason ? { error: heldReason } : {}),
              evidence: {
                schema_version: 'd1-retention-hot-window-drain-v1',
                delete_executor: true,
                dry_run: false,
                ...ownerFields,
                cutoff_date: sourceCutoff,
                ...(heldPendingDates.length > 0
                  ? {
                      requested_cutoff_date: requestedFloorCutoff,
                      held_for_pending_rebuild_dates: heldPendingDates,
                      held_rebuild: heldRebuild,
                      reason: 'held_for_pending_rebuild',
                    }
                  : { reason: 'no_eligible_rows' }),
              },
            } })
          }
          continue
        }

        const first = rows[0]
        const last = rows[rows.length - 1]
        const sourceTable = resolveRetentionArchiveSourceTable(source)
        // G5 — SPEC v2 §3 G5 & §7 PR-B. In PG mode read checked-in restore DDL from
        // worker/domain-schemas/*.sql (NEVER query sqlite_master on PG).
        let schemaSql: string | undefined
        if (isPgD1Database(sourceDb)) {
          schemaSql = resolveRetentionRestoreSchemaSql(source.sourceDomain, sourceTable)
        } else {
          const schema = await sourceDb.prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name=?")
            .bind(sourceTable).first<{ sql: string }>()
          schemaSql = schema?.sql
        }
        if (!schemaSql) throw new Error(`retention_restore_schema_missing:${source.datasetId}`)
        if (new TextEncoder().encode(JSON.stringify({ rows, source_schema_sql: schemaSql })).length > 7 * 1024 * 1024)
          throw new Error(`retention_archive_envelope_too_large:${source.datasetId}`)
        const artifact = await writeEvidenceArtifact(env, {
          domain: `retention_${policyId}_${source.datasetId}`,
          businessDate,
          producerRunId: `${runId}:${cleanPart(first.__archive_date)}:`
            + `${cleanPart(first.__cursor_key)}-${cleanPart(last.__cursor_key)}`,
          retentionClass: 'ten_year_cold_archive',
          schemaVersion: 'd1-retention-hot-window-drain-v1',
          rowCount: rows.length,
          payload: {
            schema_version: 'd1-retention-hot-window-drain-v1',
            policy_id: policyId,
            dataset_id: source.datasetId,
            source_table: sourceTable,
            source_domain: source.sourceDomain,
            cutoff_date: sourceCutoff,
            hot_retention_days: hotDays,
            cold_retention_days: Number(policy.cold_retention_days),
            source_schema_sql: schemaSql,
            row_checksum: await sha256Text(JSON.stringify(rows)),
            coverage_start: first.__archive_date,
            coverage_end: last.__archive_date,
            rows,
          },
          metadata: {
            policy_id: policyId,
            dataset_id: source.datasetId,
            source_domain: source.sourceDomain,
            archive_before_delete: true,
            restore_schema_version: 'sqlite-exact-rows-v1',
            ...(source.sourceDomain === 'market' && ['stock_prices', 'technical_indicators', 'chip_data', 'margin_data', 'canonical_fundamental_features'].includes(source.datasetId)
              ? { stock_keys: [...new Set(rows.map(row => row[source.datasetId === 'chip_data' ? 'symbol' : 'stock_id']))] } : {}),
            // Cold predictions readers skip chunks by stock and by generated_at (latest-N reads).
            ...(source.sourceDomain === 'learning' && source.datasetId === 'predictions' ? predictionArchiveKeys(rows) : {}),
            coverage_start: first.__archive_date,
            coverage_end: last.__archive_date,
            ...(source.datasetId === 's12_replay_trade_outcomes' ? retentionReplayClockMetadata(rows) : {}),
            exact_row_key_recheck: true,
            delete_executor: true,
            dry_run: false,
          },
        })
        const compact = source.sourceDomain === 'learning' && source.datasetId === 's12_replay_trade_outcomes'
          ? await prepareReplayReleaseProjection(env, rows, artifact) : undefined
        unreleased = { artifact_id: artifact.artifact_id, checksum: artifact.checksum }
        // Board #1036: Re-check unclosed rebuild runs right before deleting/raising floor so a
        // concurrent relabel/failure mid-pass cannot be pushed past the floor.
        if (source.sourceDomain === 'learning' && source.datasetId === DECISION_LOG_FLOOR_DATASET) {
          const preDeleteHold = await loadPendingStrategyEvidenceRebuildHold(sourceDb, sourceCutoff, {
            opsDb,
            artifacts: env.ARTIFACTS,
          })
          if (preDeleteHold.holdDate && preDeleteHold.holdDate < sourceCutoff) {
            throw new Error(
              `retention_hot_drain_pending_rebuild_hold_appeared:${preDeleteHold.holdDate}:${sourceCutoff}`,
            )
          }
        }
        const ownerContext = roundOwner ? { env, roundOwner } : undefined
        const deleted = await deleteVerifiedRows(sourceDb, source, sourceCutoff, rows, artifact, compact, ownerContext)
        unreleased = null
        const backlogRemaining = hasMore
        if (deleted > 0 && deletableMore) hasDeletableMore = true
        archivedRows += rows.length
        deletedRows += deleted
        await startRun()
        const archiveBytes = Number(artifact.byte_size) + Number(compact?.projection.byte_size ?? 0)
        archivedBytes += archiveBytes
        if (overdueHoldError) errors.push(`${source.datasetId}:${overdueHoldError}`)
        datasets.push({
          dataset_id: source.datasetId,
          source_domain: source.sourceDomain,
          ...ownerFields,
          cutoff_date: sourceCutoff,
          ...(heldPendingDates.length > 0
            ? {
                requested_cutoff_date: requestedFloorCutoff,
                held_for_pending_rebuild_dates: heldPendingDates,
                held_rebuild: heldRebuild,
              }
            : {}),
          ...(manuallyReleasedDates.length > 0 ? { manually_released_rebuild_dates: manuallyReleasedDates } : {}),
          candidates: rows.length,
          archived_rows: rows.length,
          deleted_rows: deleted,
          archived_bytes: archiveBytes,
          artifact_id: artifact.artifact_id,
          checksum: artifact.checksum,
          backlog_remaining: backlogRemaining,
          status: overdueHoldError ? 'error' : 'success',
          ...(overdueHoldError ? { error: overdueHoldError } : {}),
        })
        await checkpointRetentionItem(opsDb, {
          runId,
          policyId,
          datasetId: `hot-drain:${source.datasetId}`,
          status: overdueHoldError ? 'error' : 'success',
          scannedRows: rows.length,
          archivedRows: rows.length,
          deletedRows: deleted,
          archivedBytes: archiveBytes,
          backlogRemaining,
          cycleComplete: !backlogRemaining,
          ...(overdueHoldError ? { error: overdueHoldError } : {}),
          evidence: {
            schema_version: 'd1-retention-hot-window-drain-v1',
            delete_executor: true,
            dry_run: false,
            ...ownerFields,
            artifact_id: artifact.artifact_id,
            r2_key: artifact.r2_key,
            checksum: artifact.checksum,
            checksum_verified_at: artifact.checksum_verified_at,
            ...(pilot ? { pilot_one_day: true, floor_cutoff_date: floorCutoff } : {}),
            ...(heldPendingDates.length > 0
              ? {
                  requested_cutoff_date: requestedFloorCutoff,
                  held_for_pending_rebuild_dates: heldPendingDates,
                  held_rebuild: heldRebuild,
                }
              : {}),
            ...(manuallyReleasedDates.length > 0 ? { manually_released_rebuild_dates: manuallyReleasedDates } : {}),
            ...(compact ? {projection_artifact_id:compact.projection.artifact_id,projection_checksum:compact.projection.checksum,
              projection_bytes:compact.projection.byte_size} : {}),
            cutoff_date: sourceCutoff,
          },
        })
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)
        hasFatalError = true
        errors.push(`${configured.datasetId}:${message}`)
        const orphan = unreleased && sourceDb && !dryRun
          ? await retireUnreleasedArchive(env, sourceDb, configured, policyId, unreleased.artifact_id).catch(() => 'retire_failed')
          : null
        datasets.push({
          dataset_id: configured.datasetId,
          source_domain: configured.sourceDomain,
          cutoff_date: floorCutoff,
          candidates: 0,
          archived_rows: 0,
          deleted_rows: 0,
          archived_bytes: 0,
          artifact_id: null,
          checksum: null,
          backlog_remaining: true,
          status: 'error',
          error: message,
        })
        if (!dryRun) {
          await startRun()
          await checkpointRetentionItem(opsDb, {
            runId,
            policyId,
            datasetId: `hot-drain:${configured.datasetId}`,
            status: 'error',
            deletedRows: 0,
            backlogRemaining: true,
            error: message,
            evidence: {
              schema_version: 'd1-retention-hot-window-drain-v1',
              delete_executor: true,
              dry_run: false,
              cutoff_date: floorCutoff,
              // The next pass retires this archive if it is still unreleased (retireRecentUnreleasedArchives).
              ...(unreleased ? { artifact_id: unreleased.artifact_id, checksum: unreleased.checksum, orphan } : {}),
            },
          })
        }
      }
    }

    if (!dryRun) {
      const changed = deferred.filter((item) => !cursorUnchanged(cursors, item))
      // updated_at is the ops database's UTC CURRENT_TIMESTAMP, so the day is compared there too.
      const heartbeatDue = deferred.some((item) => !item.blocked
        && Number(cursors.get(item.input.datasetId)?.updated_today ?? 0) !== 1)
      if (changed.length || heartbeatDue) await startRun()
      if (runStarted) {
        const quietBlocked = deferred.filter((item) => item.blocked && cursorUnchanged(cursors, item))
        for (const item of deferred) if (!quietBlocked.includes(item)) await checkpointRetentionItem(opsDb, item.input)
        // Unchanged blocked sources share one item (it keeps their backlog visible to the closure
        // check) and leave their cursors as they are.
        if (quietBlocked.length) await checkpointRetentionItem(opsDb, {
          runId, policyId, datasetId: 'hot-drain:blocked-sources', status: 'skipped', backlogRemaining: true,
          preserveCursor: true,
          evidence: { delete_executor: false, dry_run: false, blocked: true, reason: 'cold_reader_not_verified_unchanged',
            datasets: quietBlocked.map((item) => item.input.datasetId.replace(/^hot-drain:/, '')) },
        })
      }
    }
    if (runStarted) {
      await finishRetentionRun(opsDb, {
        runId,
        status: errors.length ? 'error' : 'success',
        scannedRows,
        archivedRows,
        deletedRows,
        archivedBytes,
        error: errors.join('; ') || null,
      })
      runFinished = true
    }
  } catch (error) {
    if (runStarted && !runFinished) {
      const message = error instanceof Error ? error.message : String(error)
      await finishRetentionRun(opsDb, {
        runId,
        status: 'error',
        scannedRows,
        archivedRows,
        deletedRows,
        archivedBytes,
        error: [...errors, message].filter(Boolean).join('; ') || message,
      }).catch(() => {})
    }
    throw error
  }
  return {
    policy_id: policyId,
    status: errors.length ? 'error' : dryRun ? 'dry_run' : 'success',
    cutoff_date: cutoffDate,
    // Per-dataset cutoffs; cutoff_date above is the policy default window.
    dataset_cutoffs: datasetCutoffs,
    scanned_rows: scannedRows,
    archived_rows: archivedRows,
    deleted_rows: deletedRows,
    archived_bytes: archivedBytes,
    backlog_remaining: datasets.some((item) => item.backlog_remaining),
    ...(!hasFatalError && deletedRows > 0 && hasDeletableMore ? { continue_rounds_despite_error: true } : {}),
    blocked_datasets: blockedDatasets,
    held_rebuilds: heldRebuilds,
    manually_released_rebuilds: manuallyReleasedRebuilds,
    datasets,
    ...(errors.length ? { error: errors.join('; ') } : {}),
  }
}

export async function runRetentionHotWindowDrain(
  env: Bindings,
  options: {
    businessDate?: string | null
    policyIds?: readonly RetentionHotWindowDrainPolicyId[]
    limitPerDataset?: number
    maxRounds?: number
    budgetMs?: number
    confirmPhrase?: string | null
    /**
     * Drain only the oldest eligible day of each source; needs exactly one explicit policy.
     * L-2 go-live (predictions): learning migration 0073 (cold stats) and ops migration 0029
     * (generated_at manifest index) before the Worker deploy (the weekly no-lookahead audit reads
     * prediction_cold_stats_v1); then repeat
     * `pilot=one_day&policies=learning_lineage_v1&confirm_drain=...` (manual trigger, outside the
     * LEARNING_DB quiet windows) until the summed `archived_bytes` reaches >= 20 MB; compare
     * `wrangler d1 info` size before / after to calibrate reclaim per archived MB; only then enable
     * the retention-hot-window-drain-predictions scheduler job.
     * L-3a go-live (strategy_decision_log, Wei go at every step): learning migration 0079 -> Worker
     * deploy -> scheduler Sync (the predictions job gains datasets=predictions; the two decision-log
     * jobs are created PAUSED) -> ONLY THEN set the ops gate to active/archive_delete/45 (sync before
     * gate; the code also keeps decision_log out of every call that does not name it in datasets=)
     * -> repeat `pilot=one_day&policies=learning_lineage_v1&datasets=strategy_decision_log&confirm_drain=...`
     * until >= 10-20 MB and calibrate with `wrangler d1 info` -> resume the backlog job per approved
     * window -> enable the nightly decision-log job. date= must not be after Taipei today.
     */
    pilotOneDay?: boolean
    /** Restrict the call to these datasets of the requested policies (exact ids, at least one per policy). */
    datasetIds?: readonly string[]
  } = {},
) {
  if (!env.ARTIFACTS) throw new Error('retention_hot_drain_r2_binding_missing')
  const businessDate = normalizeBusinessDate(options.businessDate)
  const settings = retentionHotDrainSettings(env)
  const limit = Math.max(1, Math.min(Math.floor(options.limitPerDataset ?? settings.limitPerDataset.default),
    settings.limitPerDataset.max))
  const dryRun = options.confirmPhrase !== RETENTION_HOT_WINDOW_DRAIN_CONFIRM_PHRASE
  const policyIds = [...new Set(options.policyIds ?? RETENTION_HOT_WINDOW_DRAIN_DEFAULT_POLICY_IDS)]
  const allowed = new Set<string>(RETENTION_HOT_WINDOW_DRAIN_POLICY_IDS)
  const unknown = policyIds.filter((policyId) => !allowed.has(policyId))
  if (unknown.length) throw new Error(`retention_hot_drain_policy_not_allowed:${unknown.join(',')}`)
  if (options.pilotOneDay && (options.policyIds?.length !== 1 || policyIds.length !== 1))
    throw new Error('retention_hot_drain_pilot_requires_one_policy')
  const pilot: PilotDays | null = options.pilotOneDay ? new Map() : null
  const datasetIds = options.datasetIds?.length ? new Set(options.datasetIds) : null
  if (datasetIds) {
    const known = new Set(policyIds.flatMap(policyId => (retentionR2PolicyConfig(policyId)?.sources ?? []).map(s => s.datasetId)))
    const unknownDatasets = [...datasetIds].filter(id => !known.has(id))
    if (unknownDatasets.length) throw new Error(`retention_hot_drain_dataset_not_in_policies:${unknownDatasets.join(',')}`)
    const empty = policyIds.filter(policyId => !(retentionR2PolicyConfig(policyId)?.sources ?? []).some(s => datasetIds.has(s.datasetId)))
    if (empty.length) throw new Error(`retention_hot_drain_policy_without_dataset:${empty.join(',')}`)
    // A floored dataset's cutoff becomes its permanent released-date floor: a future business date
    // (manual date=2027-06-30) would release hot dates and make the nightly decision writer throw.
    const today = taipeiToday()
    const floored = policyIds.some(policyId => (retentionR2PolicyConfig(policyId)?.sources ?? [])
      .some(s => datasetIds.has(s.datasetId) && retentionHotDrainExplicitOnly(policyId, s.datasetId)))
    if (floored && businessDate > today) throw new Error(`retention_hot_drain_future_business_date:${businessDate}:${today}`)
  }
  const opsDb = databaseForDataDomain(env, 'ops')
  const rounds = await runRetentionDrainRounds({
    policyIds, dryRun,
    maxRounds: options.maxRounds ?? settings.maxRounds.default, roundsCap: settings.maxRounds.max,
    budgetMs: options.budgetMs ?? settings.budgetMs.default, budgetCapMs: settings.budgetMs.max,
    run: policyId => runPolicy(env, opsDb, policyId as RetentionHotWindowDrainPolicyId, businessDate, limit, dryRun, pilot, datasetIds),
  })
  const policies = rounds.latest
  const failed = policies.filter((policy) => policy.status === 'error')
  const manuallyReleasedByKey = new Map<string, ManualHoldReleaseSummary>()
  for (const attempt of rounds.attempts) {
    for (const item of attempt.manually_released_rebuilds) {
      const key = `${item.signal_date}:${item.artifact_id}`
      if (!manuallyReleasedByKey.has(key)) {
        manuallyReleasedByKey.set(key, item)
      }
    }
  }
  return {
    schema_version: 'retention-hot-window-drain-v1' as const,
    status: failed.length ? 'error' as const : dryRun ? 'dry_run' as const : 'success' as const,
    business_date: businessDate,
    dry_run: dryRun,
    pilot_one_day: pilot != null,
    dataset_filter: datasetIds ? [...datasetIds] : null,
    delete_executor: true,
    policy_count: policyIds.length,
    policy_attempts: rounds.attempts.length,
    complete: !dryRun && rounds.pendingPolicyIds.length === 0,
    stop_reason: rounds.stopReason,
    elapsed_ms: rounds.elapsedMs,
    unstarted_policies: rounds.unstartedPolicyIds,
    pending_policies: rounds.pendingPolicyIds,
    failed_policies: failed.map((policy) => policy.policy_id),
    scanned_rows: rounds.attempts.reduce((sum, policy) => sum + policy.scanned_rows, 0),
    archived_rows: rounds.attempts.reduce((sum, policy) => sum + policy.archived_rows, 0),
    deleted_rows: rounds.attempts.reduce((sum, policy) => sum + policy.deleted_rows, 0),
    archived_bytes: rounds.attempts.reduce((sum, policy) => sum + policy.archived_bytes, 0),
    backlog_remaining: rounds.pendingPolicyIds.length > 0,
    blocked_datasets: [...new Set(policies.flatMap((policy) =>
      policy.blocked_datasets.map((dataset) => `${policy.policy_id}:${dataset}`)))],
    held_rebuilds: policies.flatMap((policy) => policy.held_rebuilds),
    manually_released_rebuilds: [...manuallyReleasedByKey.values()],
    policies,
  }
}

export function summarizeRetentionHotWindowDrain(
  result: Awaited<ReturnType<typeof runRetentionHotWindowDrain>>,
): string {
  const heldSummary = result.held_rebuilds.length > 0
    ? [
        `held_rebuild=${result.held_rebuilds.map((item) =>
          `${item.hold_date}(${item.status},${item.held_trading_days}td${item.overdue ? ',overdue' : ''},est=${item.estimated_extra_mb_low}-${item.estimated_extra_mb_high}MB)`).join(',')}`,
      ]
    : []
  const manualReleaseSummary = (result.manually_released_rebuilds?.length ?? 0) > 0
    ? [`manual_release=${[...new Set(result.manually_released_rebuilds.map((item) => item.signal_date))].join(',')}`]
    : []
  return [
    `retention_hot_window_drain status=${result.status}`,
    `dry_run=${result.dry_run}`,
    ...(result.pilot_one_day ? ['pilot_one_day=true'] : []),
    ...(result.dataset_filter ? [`datasets=${result.dataset_filter.join(',')}`] : []),
    `policies=${result.policy_count}`,
    `attempts=${result.policy_attempts} stop=${result.stop_reason}`,
    `pending=${result.pending_policies.join(',') || 'none'}`,
    `scanned=${result.scanned_rows}`,
    `archived=${result.archived_rows}`,
    `deleted=${result.deleted_rows}`,
    // Pilot calibration sums this across calls (L-2 go-live: pilot until >= 20 MB, then d1 info).
    `archived_bytes=${result.archived_bytes}`,
    `backlog=${result.backlog_remaining}`,
    `failed=${result.failed_policies.join(',') || 'none'}`,
    `blocked=${result.blocked_datasets.length}`,
    ...heldSummary,
    ...manualReleaseSummary,
  ].join(' ')
}

// Card #956 (P3 ops 956-b3): Additive PG-native SQL constants & builders (D1 runtime untouched).
const PG_HOT_DRAIN_IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/

/**
 * Card #983: Resolve the physical source table written to the cold archive payload (`source_table`).
 * Split datasets (e.g. `canonical_regime_context_tw_business_indicators`) archive subsets of a shared
 * physical table (`canonical_regime_context_daily`); embedding `source_table` in the archive payload
 * keeps both D1 and PG archives self-describing for `retention_archive.py` restore.
 */
export function resolveRetentionArchiveSourceTable(
  source: Pick<RetentionArchiveSource, 'datasetId' | 'deleteTable' | 'fromSql'>,
): string {
  const table = source.deleteTable ?? (PG_HOT_DRAIN_IDENT_RE.test(source.fromSql) ? source.fromSql : '')
  if (!table || !PG_HOT_DRAIN_IDENT_RE.test(table)) {
    throw new Error(`retention_restore_source_table_missing:${source.datasetId}`)
  }
  return table
}

export function buildRetentionPilotCutoffPgSql(
  source: RetentionArchiveSource,
  options?: { marketAnchorCount?: number },
): string {
  const pg = resolveRetentionPgSourceFragments(source, 'archive', options)
  const { ctePrefix, upperBound } = buildPgArchiveBoundClause(pg.archiveDateBoundSql, '$1')
  return `${ctePrefix}SELECT MIN(${pg.dateExpression}) AS oldest
  FROM ${pg.fromSql}
 WHERE (${pg.eligibilitySql})
   AND ${pg.dateExpression} < ${upperBound}`
}

export function buildRetentionRowsRemainBeforePgSql(
  source: RetentionArchiveSource,
  options?: { marketAnchorCount?: number },
): string {
  const pg = resolveRetentionPgSourceFragments(source, 'archive', options)
  const { ctePrefix, upperBound } = buildPgArchiveBoundClause(pg.archiveDateBoundSql, '$2')
  return `${ctePrefix}SELECT 1 AS "1"
  FROM ${pg.fromSql}
 WHERE (${pg.eligibilitySql})
   AND ${pg.dateExpression} >= $1
   AND ${pg.dateExpression} < ${upperBound}
 LIMIT 1`
}

export function buildRetentionRecheckQueryPgSql(
  source: RetentionArchiveSource,
  keyCount: number,
  columns: readonly string[],
  options?: { marketAnchorCount?: number },
): string {
  if (!Number.isSafeInteger(keyCount) || keyCount < 1 || keyCount > 250) {
    throw new Error(`retention_hot_drain_pg_recheck_key_count_invalid:${keyCount}`)
  }
  if (!columns.length || columns.some((c) => !PG_HOT_DRAIN_IDENT_RE.test(c))) {
    throw new Error('retention_hot_drain_pg_recheck_columns_invalid')
  }
  const pg = resolveRetentionPgSourceFragments(source, 'exact', options)
  const innerSelectCols = columns.map((c) => `${pg.table}."${c}"`).join(', ')
  const outerSelectCols = columns.map((c) => `archive_rows."${c}"`).join(', ')
  const placeholders = Array.from({ length: keyCount }, (_, index) => `$${index + 2}::bigint`).join(', ')
  return `SELECT archive_rows.__cursor_key, archive_rows.__archive_date, ${outerSelectCols}
  FROM (
    SELECT ${pg.keyExpression} AS __cursor_key,
           substr(${pg.dateExpression}, 1, 10) AS __archive_date,
           ${innerSelectCols}
      FROM ${pg.fromSql}
     WHERE (${pg.eligibilitySql})
  ) AS archive_rows
 WHERE archive_rows.__archive_date IS NOT NULL
   AND archive_rows.__archive_date < $1
   AND archive_rows.__cursor_key IN (${placeholders})
 ORDER BY archive_rows."${pg.dateColumn}" ASC, archive_rows.__cursor_key ASC`
}

export const RETENTION_HOT_WINDOW_DRAIN_PG_SQL = {
  loadPolicy: {
    statementKey: 'ops:read:8eee013912c503b9',
    pgSql: `SELECT policy_id, hot_retention_days, cold_retention_days, archive_store,
       action, hard_reference_protected, status
  FROM ops.data_retention_policies
 WHERE policy_id = $1`,
  },
  loadPolicyCursors: {
    statementKey: 'ops:read:fd83b11fbc16a506',
    pgSql: `SELECT dataset_id, status, backlog_remaining, last_error,
       CASE
         WHEN sv_compat.sqlite_date(updated_at) IS NULL THEN NULL
         WHEN sv_compat.sqlite_date(updated_at) = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD') THEN 1
         ELSE 0
       END AS updated_today
  FROM ops.data_retention_cursors
 WHERE policy_id = $1`,
  },
  readTableColumns: {
    statementKey: 'system_meta:read:706685f2288ccb2e',
    pgSql: `SELECT column_name AS name
  FROM information_schema.columns
 WHERE table_schema = $1
   AND table_name = $2
   AND column_name <> 'legacy_rowid'
 ORDER BY ordinal_position ASC`,
  },
  countHeldRebuildTradingDays: {
    statementKey: 'market:read:154813758cc2f1fd',
    pgSql: `SELECT COUNT(*) AS trading_days
  FROM market.market_trading_sessions
 WHERE session_date >= $1
   AND session_date < $2`,
  },
  loadVerifiedRetentionRebuildHoldManualReleases: {
    statementKey: 'ops:read:2ae4d50a7d30e515',
    pgSql: `SELECT artifact_id, business_date, r2_key, checksum, metadata_json, created_at
  FROM ops.run_artifacts
 WHERE domain = $1
   AND schema_version = $2
   AND status = 'ready'
 ORDER BY created_at DESC, artifact_id ASC`,
  },
  loadManualReleaseLedgerRow: {
    statementKey: 'learning:read:0cc96333b8a3081a',
    pgSql: `SELECT signal_date, status, updated_at
  FROM learning.strategy_evidence_rebuild_runs_v5
 WHERE signal_date = $1
 LIMIT 1`,
  },
  checkManualReleaseDecisionLogPresent: {
    statementKey: 'learning:read:904749beb9e147ad',
    pgSql: `SELECT 1 AS present
  FROM learning.strategy_decision_log
 WHERE date = $1
 LIMIT 1`,
  },
  loadRebuildLedgerRangeForHold: {
    statementKey: 'learning:read:ca490b5fd78c5856',
    pgSql: `SELECT signal_date, status, updated_at
  FROM learning.strategy_evidence_rebuild_runs_v5
 WHERE signal_date >= $1
   AND signal_date < $2
 ORDER BY signal_date ASC`,
  },
  findNextDecisionLogDateForHold: {
    statementKey: 'learning:read:1ed394984c570f59',
    pgSql: `SELECT MIN(date) AS signal_date
  FROM learning.strategy_decision_log
 WHERE date >= $1
   AND date < $2`,
  },
} as const

// Card #956 (P3 ops 956-b3 r2 F1): Restore schema SQL MUST NOT be synthesized from pg_catalog
// (which emits schema-qualified names and drops PRIMARY KEY / NOT NULL, causing ml-controller's
// restore_archives to fail with retention_archive_restore_schema_missing). Instead, PG drain
// embeds the exact unqualified SQLite CREATE TABLE DDL synced from worker/domain-schemas/<domain>.sql
// (verified verbatim against domain-schemas/*.sql in offline CI and against real restore_archives live).
export const RETENTION_HOT_WINDOW_DRAIN_DESIGN_CHANGE_SQL = {
  readTableRestoreSchemaSql: {
    statementKey: 'system_meta:read:ea8df28197d9b3b4',
    status: 'design_change_required',
    replacement: 'resolveRetentionRestoreSchemaSql(domain, table)',
    reason: 'Do not synthesize CREATE TABLE from pg_catalog; use exact unqualified SQLite CREATE TABLE DDL from worker/domain-schemas/<domain>.sql so restore_archives preserves PRIMARY KEY and NOT NULL.',
  },
} as const

export const PG_RETENTION_RESTORE_SCHEMA_BODY_BY_TABLE: Readonly<Record<string, string>> = {
  "market.stock_prices": "(\n  id         INTEGER PRIMARY KEY AUTOINCREMENT,\n  stock_id   INTEGER NOT NULL,\n  date       TEXT NOT NULL,\n  open       REAL,\n  high       REAL,\n  low        REAL,\n  close      REAL,\n  adj_close  REAL,\n  volume     INTEGER,\n  created_at TEXT NOT NULL DEFAULT (datetime('now')),\n  avg_price REAL,\n  UNIQUE(stock_id, date)\n)",
  "market.technical_indicators": "(\n  id           INTEGER PRIMARY KEY AUTOINCREMENT,\n  stock_id     INTEGER NOT NULL,\n  date         TEXT NOT NULL,\n  ma5          REAL,\n  ma10 REAL,\n  ma20 REAL,\n  ma60 REAL,\n  rsi14        REAL,\n  macd         REAL,\n  macd_signal REAL,\n  macd_hist REAL,\n  atr14        REAL,\n  plus_di14    REAL,\n  minus_di14 REAL,\n  adx14 REAL,\n  parabolic_sar REAL,\n  cci20        REAL,\n  volume_weighted_rsi14 REAL,\n  volume_momentum_divergence_13_27_10 REAL,\n  squeeze_on REAL,\n  squeeze_release REAL,\n  squeeze_momentum REAL,\n  obv_temperature_60 REAL,\n  adaptive_rsi_midline_50 REAL,\n  adaptive_rsi_upper_50 REAL,\n  adaptive_rsi_lower_50 REAL,\n  adaptive_rsi_overbought REAL,\n  adaptive_rsi_oversold REAL,\n  bb_upper     REAL,\n  bb_mid REAL,\n  bb_lower REAL,\n  created_at   TEXT NOT NULL DEFAULT (datetime('now')),\n  UNIQUE(stock_id, date)\n)",
  "market.chip_data": "(\n  id             INTEGER PRIMARY KEY AUTOINCREMENT,\n  symbol         TEXT NOT NULL,\n  date           TEXT NOT NULL,\n  foreign_buy    INTEGER,\n  foreign_sell INTEGER,\n  foreign_net INTEGER,\n  trust_buy      INTEGER,\n  trust_sell   INTEGER,\n  trust_net   INTEGER,\n  dealer_buy     INTEGER,\n  dealer_sell  INTEGER,\n  dealer_net  INTEGER,\n  margin_balance INTEGER,\n  short_balance  INTEGER,\n  created_at     TEXT NOT NULL DEFAULT (datetime('now')),\n  UNIQUE(symbol, date)\n)",
  "market.margin_data": "(\n  id                    INTEGER PRIMARY KEY AUTOINCREMENT,\n  stock_id              INTEGER NOT NULL,\n  date                  TEXT NOT NULL,\n  margin_buy            INTEGER,\n  margin_sell           INTEGER,\n  margin_balance        INTEGER,\n  short_buy             INTEGER,\n  short_sell            INTEGER,\n  short_balance         INTEGER,\n  margin_usage_pct      REAL,\n  short_ratio           REAL,\n  created_at            TEXT DEFAULT (datetime('now')),\n  UNIQUE(stock_id, date)\n)",
  "market.sector_flow": "(\n  id              INTEGER PRIMARY KEY AUTOINCREMENT,\n  date            TEXT NOT NULL,\n  sector          TEXT NOT NULL,\n  foreign_net     REAL,\n  trust_net       REAL,\n  total_net       REAL,\n  turnover_value  REAL,\n  turnover_share  REAL,\n  turnover_share_delta REAL,\n  avg_rsi         REAL,\n  avg_momentum_5d REAL,\n  stock_count     INTEGER,\n  up_count        INTEGER,\n  llm_summary     TEXT,\n  created_at      TEXT NOT NULL DEFAULT (datetime('now')),\n  updated_at      TEXT,\n  pit_lineage_version TEXT,\n  classification TEXT DEFAULT 'industry',\n  rs_ratio        REAL,\n  rs_momentum     REAL,\n  quadrant        TEXT,\n  rotation_velocity REAL,\n  rotation_acceleration REAL,\n  quadrant_age    INTEGER,\n  transition_path TEXT,\n  rotation_score  REAL,\n  rotation_regime TEXT,\n  rotation_hysteresis TEXT,\n  rotation_window INTEGER,\n  rrg_tail_json   TEXT,\n  taxonomy_snapshot_id TEXT,\n  taxonomy_membership_checksum TEXT,\n  knowledge_cutoff_date TEXT,\n  reconstruction_mode TEXT,\n  UNIQUE(date, sector, classification)\n)",
  "market.sector_flow_stocks": "(\n  id INTEGER PRIMARY KEY AUTOINCREMENT,\n  date TEXT NOT NULL,\n  theme TEXT NOT NULL,\n  symbol TEXT NOT NULL,\n  name TEXT,\n  net_amount REAL NOT NULL,\n  foreign_net REAL DEFAULT 0,\n  trust_net REAL DEFAULT 0,\n  volume_ratio REAL,\n  classification TEXT NOT NULL DEFAULT 'top',\n  created_at TEXT DEFAULT (datetime('now'))\n)",
  "market.stock_theme_features": "(\n  id                    INTEGER PRIMARY KEY AUTOINCREMENT,\n  date                  TEXT NOT NULL,\n  symbol                TEXT NOT NULL,\n  concept               TEXT NOT NULL,\n  score                 REAL NOT NULL,\n  evidence_count        INTEGER NOT NULL DEFAULT 1,\n  source_breakdown_json TEXT,\n  top_titles            TEXT,\n  generated_at          TEXT NOT NULL,\n  created_at            TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  UNIQUE(date, symbol, concept)\n)",
  "market.theme_signals": "(\n  id               INTEGER PRIMARY KEY AUTOINCREMENT,\n  date             TEXT NOT NULL,\n  concept          TEXT NOT NULL,\n  source           TEXT NOT NULL,\n  score            REAL NOT NULL,\n  sentiment_avg    REAL NOT NULL DEFAULT 0,\n  evidence_count   INTEGER NOT NULL DEFAULT 1,\n  symbols_json     TEXT,\n  top_titles       TEXT,\n  allowed_use      TEXT,\n  decision_effect  TEXT,\n  generated_at     TEXT NOT NULL,\n  created_at       TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  UNIQUE(date, concept, source)\n)",
  "market.canonical_broker_rank_daily": "(\n  stock_id       TEXT NOT NULL,\n  date           TEXT NOT NULL,\n  market_segment TEXT NOT NULL DEFAULT 'LISTED_OTC',\n  rank_side      TEXT NOT NULL CHECK(rank_side IN ('buy', 'sell')),\n  rank_no        INTEGER NOT NULL CHECK(rank_no BETWEEN 1 AND 3),\n  broker_code    TEXT,\n  broker_name    TEXT,\n  buy_lots       REAL,\n  sell_lots      REAL,\n  net_lots       REAL,\n  source         TEXT NOT NULL DEFAULT 'finlab.broker_transactions',\n  lineage_json   TEXT NOT NULL,\n  as_of_date     TEXT NOT NULL,\n  created_at     TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  lineage_id TEXT,\n  PRIMARY KEY(stock_id, date, source, rank_side, rank_no)\n)",
  "market.canonical_fundamental_features": "(\n  stock_id TEXT NOT NULL,\n  period TEXT NOT NULL,\n  market_segment TEXT,\n  report_date TEXT,\n  available_date TEXT NOT NULL,\n  revenue_growth_yoy REAL,\n  gross_margin REAL,\n  operating_margin REAL,\n  roe REAL,\n  eps REAL,\n  pe REAL,\n  pb REAL,\n  dividend_yield REAL,\n  debt_ratio REAL,\n  current_ratio REAL,\n  operating_cash_flow REAL,\n  industry_quality_percentile REAL,\n  source TEXT NOT NULL,\n  lineage_json TEXT NOT NULL,\n  as_of_date TEXT NOT NULL,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  roa REAL,\n  free_cash_flow REAL,\n  capital_amount REAL,\n  common_stock_capital REAL,\n  preferred_stock_capital REAL,\n  total_assets REAL,\n  total_liabilities REAL,\n  equity_parent REAL,\n  ebitda REAL,\n  financial_cost REAL,\n  operating_expenses REAL,\n  cash_flow_per_share REAL,\n  pretax_income_per_share REAL,\n  property_plant_equipment REAL,\n  working_capital REAL,\n  current_liabilities REAL,\n  operating_cash_flow_statement REAL,\n  non_current_assets REAL,\n  cash_and_cash_equivalents_increase_decrease REAL,\n  other_payables REAL,\n  roa_comprehensive REAL,\n  roe_comprehensive REAL,\n  ebitda_margin REAL,\n  pretax_margin REAL,\n  net_margin REAL,\n  non_operating_income_revenue_ratio REAL,\n  berry_ratio REAL,\n  operating_expense_ratio REAL,\n  sales_expense_ratio REAL,\n  admin_expense_ratio REAL,\n  rd_expense_ratio REAL,\n  cash_flow_ratio REAL,\n  tax_rate REAL,\n  sales_per_share REAL,\n  operating_income_per_share REAL,\n  comprehensive_income_per_share REAL,\n  liabilities_to_equity REAL,\n  equity_to_assets REAL,\n  gross_margin_growth REAL,\n  operating_income_growth REAL,\n  pretax_income_growth REAL,\n  net_income_growth REAL,\n  recurring_income_growth REAL,\n  total_assets_growth REAL,\n  equity_growth REAL,\n  quick_ratio REAL,\n  interest_expense_ratio REAL,\n  total_asset_turnover REAL,\n  receivables_turnover REAL,\n  inventory_turnover REAL,\n  fixed_asset_turnover REAL,\n  equity_turnover REAL,\n  revenue REAL,\n  operating_income REAL,\n  net_income REAL,\n  lineage_id TEXT,\n  PRIMARY KEY(stock_id, period, source)\n)",
  "market.canonical_futures_daily": "(\n  symbol                 TEXT NOT NULL,\n  date                   TEXT NOT NULL,\n  contract_month         TEXT NOT NULL,\n  session                TEXT NOT NULL DEFAULT 'day',\n  open                   REAL,\n  high                   REAL,\n  low                    REAL,\n  close                  REAL,\n  change                 REAL,\n  change_pct             REAL,\n  volume                 REAL,\n  open_interest          REAL,\n  source                 TEXT NOT NULL,\n  lineage_json           TEXT NOT NULL,\n  as_of_date             TEXT NOT NULL,\n  created_at             TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY(symbol, date, contract_month, session, source)\n)",
  "market.canonical_institutional_amount_daily": "(\n  date                   TEXT NOT NULL,\n  market_segment         TEXT NOT NULL,\n  investor               TEXT NOT NULL,\n  category               TEXT,\n  buy_amount             REAL,\n  sell_amount            REAL,\n  net_amount             REAL,\n  source                 TEXT NOT NULL,\n  lineage_json           TEXT NOT NULL,\n  as_of_date             TEXT NOT NULL,\n  created_at             TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY(date, market_segment, investor, source)\n)",
  "market.canonical_regime_context_daily": "(\n  date                   TEXT NOT NULL,\n  dataset                TEXT NOT NULL,\n  field                  TEXT NOT NULL,\n  category               TEXT NOT NULL DEFAULT 'market',\n  value                  REAL,\n  text_value             TEXT,\n  source                 TEXT NOT NULL,\n  lineage_json           TEXT NOT NULL,\n  as_of_date             TEXT NOT NULL,\n  created_at             TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  lineage_id TEXT,\n  PRIMARY KEY(date, dataset, field, category, source)\n)",
  "market.market_trading_sessions": "(\n  session_date TEXT PRIMARY KEY,\n  source TEXT NOT NULL,\n  sample_size INTEGER NOT NULL,\n  materialized_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  CHECK(sample_size > 0)\n)",
  "learning.predictions": "(\n  id                 INTEGER PRIMARY KEY AUTOINCREMENT,\n  stock_id           INTEGER NOT NULL,\n  model_name         TEXT NOT NULL,\n  generated_at       TEXT NOT NULL DEFAULT (datetime('now')),\n  prediction_date    TEXT,\n  horizon            INTEGER DEFAULT 30,\n  rmse               REAL,\n  mape REAL,\n  direction_accuracy REAL,\n  best_model         INTEGER DEFAULT 0,\n  forecast_data      TEXT,\n  entry_price        REAL,\n  stop_loss REAL,\n  target1            REAL,\n  target2 REAL,\n  trade_signal       TEXT DEFAULT 'hold' CHECK(trade_signal IN ('buy','sell','hold')),\n  predicted_direction TEXT,\n  predicted_price     REAL,\n  actual_direction    TEXT,\n  actual_price        REAL,\n  direction_correct   INTEGER,\n  price_error_pct     REAL,\n  verified_at         TEXT,\n  market_risk_level   TEXT,\n  market_risk_score   INTEGER,\n  feature_version     TEXT,\n  actual_return_pct   REAL,\n  trade_outcome       TEXT,\n  trade_pnl_pct       REAL,\n  trade_pnl_r         REAL,\n  max_favorable_pct   REAL,\n  max_adverse_pct     REAL,\n  verification_label_schema_version TEXT,\n  verification_label_entry_price REAL,\n  verification_label_end_date TEXT,\n  verification_label_known_date TEXT,\n  created_at         TEXT NOT NULL DEFAULT (datetime('now')),\n  signal_raw TEXT\n)",
  "learning.s12_replay_trade_outcomes": "(\n  id                    INTEGER PRIMARY KEY AUTOINCREMENT,\n  symbol                TEXT NOT NULL,\n  market                TEXT,\n  signal_date           TEXT,\n  trade_date            TEXT NOT NULL,\n  assessment_state      TEXT,\n  setup_id              TEXT,\n  entry_ms              INTEGER,\n  exit_ms               INTEGER,\n  entry_price           REAL,\n  stop_price            REAL,\n  target1_price         REAL,\n  target2_price         REAL,\n  target3_price         REAL,\n  exit_price            REAL,\n  pnl_pct               REAL,\n  trade_pnl_r           REAL,\n  max_favorable_pct     REAL,\n  max_adverse_pct       REAL,\n  bars_to_exit          INTEGER,\n  exit_reason           TEXT,\n  sample_eligible       INTEGER NOT NULL DEFAULT 0,\n  source                TEXT NOT NULL DEFAULT 's12_intraday_structure_replay_v1',\n  detail_json           TEXT,\n  created_at            TEXT NOT NULL DEFAULT (datetime('now')),\n  UNIQUE(symbol, trade_date, setup_id)\n)",
  "learning.s12_structure_snapshots": "(\n  id                    INTEGER PRIMARY KEY AUTOINCREMENT,\n  trade_date            TEXT NOT NULL,\n  symbol                TEXT NOT NULL,\n  source                TEXT NOT NULL DEFAULT 's12_intraday_structure_v1',\n  side                  TEXT,\n  state                 TEXT,\n  ready                 INTEGER NOT NULL DEFAULT 0,\n  invalidated           INTEGER NOT NULL DEFAULT 0,\n  setup_id              TEXT,\n  entry_price           REAL,\n  chase_ceiling         REAL,\n  structure_stop        REAL,\n  target1_price         REAL,\n  target2_price         REAL,\n  target3_price         REAL,\n  target4_price         REAL,\n  demand_zone_low       REAL,\n  demand_zone_high      REAL,\n  supply_zone_low       REAL,\n  supply_zone_high      REAL,\n  detail                TEXT,\n  entry_context_json    TEXT,\n  exit_plan_json        TEXT,\n  raw_json              TEXT,\n  pending_run_id        TEXT,\n  created_at            TEXT NOT NULL DEFAULT (datetime('now')),\n  updated_at            TEXT NOT NULL DEFAULT (datetime('now')),\n  UNIQUE(trade_date, symbol, source)\n)",
  "learning.canonical_selection_labels_v4": "(\n  signal_date TEXT NOT NULL,\n  symbol TEXT NOT NULL,\n  label_schema_version TEXT NOT NULL DEFAULT 'canonical-strategy-selection-label-v4',\n  producer_run_id TEXT NOT NULL,\n  market_segment TEXT,\n  sector TEXT,\n  entry_date TEXT NOT NULL,\n  exit_date TEXT NOT NULL,\n  outcome_known_date TEXT NOT NULL,\n  entry_raw_open REAL NOT NULL,\n  exit_raw_close REAL NOT NULL,\n  entry_adjustment_factor REAL NOT NULL,\n  exit_adjustment_factor REAL NOT NULL,\n  gross_return REAL NOT NULL,\n  transaction_cost_bps REAL NOT NULL,\n  absolute_return_net REAL NOT NULL,\n  benchmark_return_net REAL NOT NULL,\n  benchmark_scope TEXT NOT NULL CHECK(benchmark_scope IN ('sector','market_segment','market')),\n  residual_return_net REAL NOT NULL,\n  cross_section_rank REAL NOT NULL,\n  adjustment_source TEXT NOT NULL,\n  reference_contract_version TEXT NOT NULL,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY(signal_date, symbol, producer_run_id, label_schema_version),\n  CHECK(entry_date > signal_date),\n  CHECK(exit_date >= entry_date),\n  CHECK(outcome_known_date = exit_date)\n)",
  "learning.canonical_selection_outcomes_v1": "(\n  signal_date TEXT NOT NULL,\n  symbol TEXT NOT NULL,\n  producer_run_id TEXT NOT NULL,\n  horizon_days INTEGER NOT NULL CHECK(horizon_days IN (3,5,10)),\n  label_schema_version TEXT NOT NULL DEFAULT 'canonical-strategy-selection-outcome-v1',\n  market_segment TEXT,\n  sector TEXT,\n  entry_date TEXT NOT NULL,\n  exit_date TEXT NOT NULL,\n  outcome_known_date TEXT NOT NULL,\n  gross_return REAL NOT NULL,\n  transaction_cost_bps REAL NOT NULL,\n  absolute_return_net REAL NOT NULL,\n  benchmark_return_net REAL NOT NULL,\n  benchmark_scope TEXT NOT NULL CHECK(benchmark_scope IN ('sector','market_segment','market')),\n  residual_return_net REAL NOT NULL,\n  cross_section_rank REAL NOT NULL,\n  adjustment_source TEXT NOT NULL,\n  reference_contract_version TEXT NOT NULL,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY(signal_date, symbol, producer_run_id, horizon_days, label_schema_version),\n  CHECK(entry_date > signal_date),\n  CHECK(exit_date >= entry_date),\n  CHECK(outcome_known_date = exit_date)\n)",
  "learning.dataset_snapshots": "(\n  snapshot_id     TEXT PRIMARY KEY,\n  kind            TEXT NOT NULL,\n  business_date   TEXT NOT NULL,\n  market_segment  TEXT,\n  schema_version  TEXT NOT NULL,\n  row_count       INTEGER NOT NULL DEFAULT 0,\n  checksum        TEXT NOT NULL,\n  primary_store   TEXT NOT NULL CHECK(primary_store IN ('d1','gcs','r2')),\n  access_tier     TEXT NOT NULL CHECK(access_tier IN ('serving','compute','report','preview','archive')),\n  gcs_uri         TEXT,\n  r2_key          TEXT,\n  producer_run_id TEXT NOT NULL,\n  status          TEXT NOT NULL DEFAULT 'ready' CHECK(status IN ('pending','ready','failed','expired')),\n  metadata_json   TEXT,\n  created_at      TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  updated_at      TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP\n)",
  "learning.meta_shadow_decisions": "(\n  decision_id TEXT PRIMARY KEY,\n  policy_id TEXT NOT NULL,\n  business_date TEXT NOT NULL,\n  symbol TEXT,\n  arm_id TEXT,\n  baseline_action TEXT,\n  shadow_action TEXT,\n  counterfactual_reward REAL,\n  context_json TEXT,\n  evidence_json TEXT,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP\n)",
  "learning.persona_opinions": "(\n  date                   TEXT NOT NULL,\n  symbol                 TEXT NOT NULL,\n  trust_signal           TEXT,\n  trust_strength         REAL,\n  trust_reason           TEXT,\n  trust_is_window_dress  INTEGER DEFAULT 0,\n  retail_signal          TEXT,\n  retail_strength        REAL,\n  retail_reason          TEXT,\n  created_at             TEXT DEFAULT (datetime('now')),\n  PRIMARY KEY (date, symbol)\n)",
  "learning.pit_factor_shadow_daily_v1": "(\n  signal_date              TEXT NOT NULL,\n  symbol                   TEXT NOT NULL,\n  industry                 TEXT NOT NULL,\n  taxonomy_snapshot_date   TEXT NOT NULL,\n  taxonomy_checksum        TEXT NOT NULL,\n  residual_momentum_rank   REAL NOT NULL CHECK(residual_momentum_rank BETWEEN 0 AND 1),\n  breadth_rank             REAL CHECK(breadth_rank IS NULL OR breadth_rank BETWEEN 0 AND 1),\n  flow_diffusion_rank      REAL CHECK(flow_diffusion_rank IS NULL OR flow_diffusion_rank BETWEEN 0 AND 1),\n  research_base_score      REAL NOT NULL,\n  research_shadow_score    REAL NOT NULL,\n  residual_weight          REAL NOT NULL DEFAULT 0.10 CHECK(residual_weight = 0.10),\n  primary_horizon_sessions INTEGER NOT NULL DEFAULT 10 CHECK(primary_horizon_sessions = 10),\n  decision_effect          TEXT NOT NULL DEFAULT 'none' CHECK(decision_effect = 'none'),\n  factor_contract_version  TEXT NOT NULL,\n  diagnostics_json         TEXT NOT NULL DEFAULT '{}',\n  created_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  updated_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY(signal_date, symbol)\n)",
  "learning.price_horizon_label_rejections_v1": "(\n  stock_id INTEGER NOT NULL,\n  price_date TEXT NOT NULL,\n  entry_date TEXT NOT NULL,\n  exit_date TEXT NOT NULL,\n  rejection_reason TEXT NOT NULL,\n  source TEXT NOT NULL,\n  projection_version TEXT NOT NULL,\n  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY(stock_id, price_date)\n)",
  "learning.price_horizon_labels_v1": "(\n  stock_id INTEGER NOT NULL,\n  price_date TEXT NOT NULL,\n  entry_date TEXT NOT NULL,\n  entry_raw_open REAL NOT NULL,\n  entry_adjustment_factor REAL NOT NULL,\n  exit_date TEXT NOT NULL,\n  exit_raw_close REAL NOT NULL,\n  exit_adjustment_factor REAL NOT NULL,\n  outcome_known_date TEXT NOT NULL,\n  source TEXT NOT NULL,\n  projection_version TEXT NOT NULL,\n  materialized_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY(stock_id, price_date),\n  CHECK(entry_date > price_date),\n  CHECK(exit_date >= entry_date),\n  CHECK(outcome_known_date = exit_date),\n  CHECK(entry_raw_open > 0),\n  CHECK(exit_raw_close > 0),\n  CHECK(entry_adjustment_factor > 0),\n  CHECK(exit_adjustment_factor > 0)\n)",
  "learning.price_horizon_labels_v2": "(\n  stock_id INTEGER NOT NULL,\n  price_date TEXT NOT NULL,\n  horizon_days INTEGER NOT NULL CHECK(horizon_days IN (3,5,10)),\n  entry_date TEXT NOT NULL,\n  entry_raw_open REAL NOT NULL,\n  entry_adjustment_factor REAL NOT NULL,\n  exit_date TEXT NOT NULL,\n  exit_raw_close REAL NOT NULL,\n  exit_adjustment_factor REAL NOT NULL,\n  outcome_known_date TEXT NOT NULL,\n  source TEXT NOT NULL,\n  projection_version TEXT NOT NULL,\n  materialized_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY(stock_id, price_date, horizon_days),\n  CHECK(entry_date > price_date),\n  CHECK(exit_date >= entry_date),\n  CHECK(outcome_known_date = exit_date),\n  CHECK(entry_raw_open > 0),\n  CHECK(exit_raw_close > 0),\n  CHECK(entry_adjustment_factor > 0),\n  CHECK(exit_adjustment_factor > 0)\n)",
  "learning.selection_reference_snapshots_v1": "(\n  signal_date TEXT NOT NULL,\n  symbol TEXT NOT NULL,\n  producer_run_id TEXT NOT NULL,\n  stock_id INTEGER,\n  name TEXT,\n  market_segment TEXT,\n  sector TEXT,\n  hard_gate_passed INTEGER NOT NULL CHECK(hard_gate_passed IN (0, 1)),\n  hard_gate_reason TEXT NOT NULL,\n  feature_available INTEGER NOT NULL CHECK(feature_available IN (0, 1)),\n  feature_rejection_reason TEXT,\n  strategy_labeled INTEGER NOT NULL CHECK(strategy_labeled IN (0, 1)),\n  strategy_selected INTEGER NOT NULL CHECK(strategy_selected IN (0, 1)),\n  ml_selected INTEGER NOT NULL DEFAULT 0 CHECK(ml_selected IN (0, 1)),\n  l4_selected INTEGER NOT NULL DEFAULT 0 CHECK(l4_selected IN (0, 1)),\n  ev_owner_available INTEGER NOT NULL DEFAULT 0 CHECK(ev_owner_available IN (0, 1)),\n  final_signal TEXT,\n  selection_stage TEXT NOT NULL,\n  rejection_reason TEXT,\n  selection_propensity REAL,\n  score_v2 REAL,\n  score_components TEXT,\n  allocation_selected INTEGER NOT NULL DEFAULT 0 CHECK(allocation_selected IN (0, 1)),\n  decision_evidence_reconciled_at TEXT,\n  strategy_labeler_version TEXT,\n  strategy_affinity_version TEXT,\n  strategy_router_version TEXT,\n  strategy_router_score REAL,\n  strategy_challenger_affinity_version TEXT,\n  strategy_challenger_route_version TEXT,\n  strategy_challenger_route_score REAL,\n  strategy_registry_checksum TEXT NOT NULL,\n  feature_contract_version TEXT NOT NULL,\n  evidence_artifact_id TEXT,\n  reference_source TEXT NOT NULL DEFAULT 'native' CHECK(reference_source IN ('native', 'historical_reconstruction')),\n  strategy_matrix_status TEXT NOT NULL DEFAULT 'ready' CHECK(strategy_matrix_status IN ('ready', 'unavailable')),\n  reconstruction_reason TEXT,\n  source_artifact_checksum TEXT,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  ml_evaluated INTEGER NOT NULL DEFAULT 0 CHECK(ml_evaluated IN (0, 1)),\n  l4_feature_available INTEGER NOT NULL DEFAULT 0 CHECK(l4_feature_available IN (0, 1)),\n  l4_production_eligible INTEGER NOT NULL DEFAULT 0 CHECK(l4_production_eligible IN (0, 1)),\n  fusion_feature_available INTEGER NOT NULL DEFAULT 0 CHECK(fusion_feature_available IN (0, 1)),\n  primary_expected_return_available INTEGER NOT NULL DEFAULT 0 CHECK(primary_expected_return_available IN (0, 1)),\n  pending_buy_eligible INTEGER NOT NULL DEFAULT 0 CHECK(pending_buy_eligible IN (0, 1)),\n  pending_buy_candidate INTEGER NOT NULL DEFAULT 0 CHECK(pending_buy_candidate IN (0, 1)),\n  selection_chain_contract_version TEXT,\n  selection_chain_receipt_json TEXT,\n  PRIMARY KEY(signal_date, symbol, producer_run_id)\n)",
  "learning.strategy_candidate_contexts": "(\n  context_id TEXT PRIMARY KEY,\n  date TEXT NOT NULL,\n  symbol TEXT NOT NULL,\n  context_hash TEXT NOT NULL,\n  raw_signals_json TEXT NOT NULL DEFAULT '{}',\n  current_price REAL,\n  industry TEXT,\n  artifact_id TEXT NOT NULL,\n  r2_key TEXT NOT NULL,\n  checksum TEXT NOT NULL,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  UNIQUE(date, symbol, context_hash)\n)",
  "learning.strategy_decision_log": "(\n  decision_id              TEXT PRIMARY KEY,\n  date                     TEXT NOT NULL,\n  symbol                   TEXT NOT NULL,\n  name                     TEXT,\n  strategy_id              TEXT NOT NULL,\n  strategy_version         TEXT NOT NULL,\n  strategy_status          TEXT NOT NULL,\n  alpha_bucket             TEXT NOT NULL,\n  matched                  INTEGER NOT NULL DEFAULT 0,\n  match_score              REAL,\n  reason_code              TEXT NOT NULL,\n  context_json             TEXT NOT NULL DEFAULT '{}',\n  evidence_json            TEXT NOT NULL DEFAULT '{}',\n  created_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  context_id               TEXT,\n  evidence_artifact_id     TEXT,\n  evaluable                INTEGER NOT NULL DEFAULT 0 CHECK(evaluable IN (0, 1)),\n  unavailable_reason       TEXT,\n  evaluation_contract_version TEXT NOT NULL DEFAULT 'strategy-evaluation-legacy-unverified',\n  evaluability_status TEXT NOT NULL DEFAULT 'UNKNOWN_LEGACY' CHECK(evaluability_status IN ( 'EVALUABLE','NOT_APPLICABLE_PHASE','NOT_APPLICABLE_OWNER','PENDING_AVAILABILITY', 'MISSING_SOURCE','STALE_SOURCE','SOURCE_ERROR','INVALID_SPEC','PIT_VIOLATION','UNKNOWN_LEGACY' )),\n  UNIQUE(date, symbol, strategy_id, strategy_version)\n)",
  "learning.strategy_label_matrix_v4": "(\n  signal_date TEXT NOT NULL,\n  symbol TEXT NOT NULL,\n  producer_run_id TEXT NOT NULL,\n  strategy_id TEXT NOT NULL,\n  strategy_version TEXT NOT NULL,\n  strategy_status TEXT NOT NULL,\n  alpha_bucket TEXT NOT NULL,\n  family_id TEXT NOT NULL,\n  production_owner INTEGER NOT NULL CHECK(production_owner IN (0, 1)),\n  strategy_hit INTEGER NOT NULL CHECK(strategy_hit IN (0, 1)),\n  evaluable INTEGER NOT NULL DEFAULT 0 CHECK(evaluable IN (0, 1)),\n  unavailable_reason TEXT,\n  weak_label REAL NOT NULL,\n  affinity REAL NOT NULL,\n  affinity_version TEXT,\n  match_strength REAL NOT NULL DEFAULT 0,\n  threshold_margin REAL NOT NULL DEFAULT 0,\n  affinity_evidence_count INTEGER NOT NULL DEFAULT 0,\n  position_weight REAL NOT NULL,\n  challenger_affinity REAL NOT NULL DEFAULT 0,\n  challenger_affinity_version TEXT,\n  challenger_position_weight REAL NOT NULL DEFAULT 0,\n  overlap REAL NOT NULL,\n  label_reason TEXT,\n  labeler_version TEXT NOT NULL,\n  strategy_registry_checksum TEXT NOT NULL,\n  reference_contract_version TEXT NOT NULL,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  evaluability_status TEXT NOT NULL DEFAULT 'UNKNOWN_LEGACY' CHECK(evaluability_status IN ( 'EVALUABLE','NOT_APPLICABLE_PHASE','NOT_APPLICABLE_OWNER','PENDING_AVAILABILITY', 'MISSING_SOURCE','STALE_SOURCE','SOURCE_ERROR','INVALID_SPEC','PIT_VIOLATION','UNKNOWN_LEGACY' )),\n  pre_regime_setup_hit INTEGER NOT NULL DEFAULT 0 CHECK(pre_regime_setup_hit IN (0, 1)),\n  regime_eligible INTEGER NOT NULL DEFAULT 1 CHECK(regime_eligible IN (0, 1)),\n  formal_veto_reason TEXT,\n  counterfactual_affinity REAL NOT NULL DEFAULT 0,\n  counterfactual_production_effect INTEGER NOT NULL DEFAULT 0 CHECK(counterfactual_production_effect = 0),\n  PRIMARY KEY(signal_date, symbol, producer_run_id, strategy_id, strategy_version)\n)",
  "ops.screener_funnel_items": "(\n  id            INTEGER PRIMARY KEY AUTOINCREMENT,\n  run_id        TEXT NOT NULL,\n  date          TEXT NOT NULL,\n  symbol        TEXT NOT NULL,\n  name          TEXT,\n  stage         TEXT NOT NULL,\n  decision      TEXT NOT NULL,\n  reason_code   TEXT NOT NULL,\n  score_before  REAL,\n  score_after   REAL,\n  rank          INTEGER,\n  evidence      TEXT,\n  created_at    TEXT NOT NULL DEFAULT (datetime('now')),\n  FOREIGN KEY(run_id) REFERENCES screener_funnel_runs(run_id) ON DELETE CASCADE\n)",
  "ops.price_horizon_projection_runs": "(\n  run_id TEXT PRIMARY KEY,\n  start_date TEXT NOT NULL,\n  end_date TEXT NOT NULL,\n  outcome_as_of_date TEXT NOT NULL,\n  eligible_signal_dates INTEGER NOT NULL DEFAULT 0,\n  processed_signal_dates INTEGER NOT NULL DEFAULT 0,\n  skipped_complete_dates INTEGER NOT NULL DEFAULT 0,\n  candidate_count INTEGER NOT NULL DEFAULT 0,\n  materialized_count INTEGER NOT NULL DEFAULT 0,\n  rejected_count INTEGER NOT NULL DEFAULT 0,\n  status TEXT NOT NULL CHECK(status IN ('running', 'success', 'complete_with_rejections', 'error')),\n  last_error TEXT,\n  started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  completed_at TEXT\n)",
  "execution.broker_execution_events": "(\n  event_id TEXT PRIMARY KEY,\n  intent_id TEXT,\n  leg_id TEXT,\n  broker_order_id TEXT,\n  client_tag TEXT,\n  event_type TEXT NOT NULL CHECK(event_type IN ('INTENT_RESERVED','LEG_CLAIMED','SUBMIT_ACK','SUBMIT_UNKNOWN','SUBMIT_REJECTED','ORDER_CALLBACK','DEAL_CALLBACK','STATUS_RECONCILIATION','CONNECTION_STATE','RECOVERY')),\n  event_status TEXT NOT NULL,\n  event_time TEXT NOT NULL,\n  exchange_sequence TEXT,\n  payload_json TEXT NOT NULL,\n  source TEXT NOT NULL,\n  received_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  FOREIGN KEY(intent_id) REFERENCES broker_execution_intents(intent_id),\n  FOREIGN KEY(leg_id) REFERENCES broker_execution_legs(leg_id)\n)",
  "execution.broker_execution_legs": "(\n  leg_id TEXT PRIMARY KEY,\n  intent_id TEXT NOT NULL REFERENCES broker_execution_intents(intent_id),\n  leg_key TEXT NOT NULL,\n  client_tag TEXT NOT NULL UNIQUE,\n  lot_type TEXT NOT NULL CHECK(lot_type IN ('board_lot','odd_lot')),\n  requested_shares INTEGER NOT NULL,\n  broker_quantity INTEGER NOT NULL,\n  status TEXT NOT NULL CHECK(status IN ('RESERVED','SUBMITTING','ACKNOWLEDGED','PARTIALLY_FILLED','FILLED','CANCELLED','REJECTED','UNKNOWN')),\n  broker_order_id TEXT,\n  submit_attempts INTEGER NOT NULL DEFAULT 0,\n  filled_shares INTEGER NOT NULL DEFAULT 0,\n  average_fill_price REAL,\n  last_error TEXT,\n  claimed_at TEXT,\n  acknowledged_at TEXT,\n  completed_at TEXT,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  UNIQUE(intent_id, leg_key),\n  UNIQUE(broker_order_id)\n)",
  "execution.broker_execution_intents": "(\n  intent_id TEXT PRIMARY KEY,\n  idempotency_key TEXT NOT NULL UNIQUE,\n  account_id INTEGER NOT NULL,\n  trade_date TEXT NOT NULL,\n  symbol TEXT NOT NULL,\n  side TEXT NOT NULL CHECK(side IN ('buy','sell')),\n  status TEXT NOT NULL CHECK(status IN ('RESERVED','REVALIDATED','SUBMITTING','ACKNOWLEDGED','PARTIALLY_FILLED','FILLED','CANCELLED','REJECTED','UNKNOWN','BLOCKED')),\n  packet_hash TEXT NOT NULL,\n  approval_scope TEXT NOT NULL,\n  requested_shares INTEGER NOT NULL,\n  limit_price REAL NOT NULL,\n  intent_json TEXT NOT NULL,\n  packet_json TEXT NOT NULL,\n  blocked_reason TEXT,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP\n)",
  "paper.exit_shadow_log": "(\n  id                  INTEGER PRIMARY KEY AUTOINCREMENT,\n  ts                  TEXT NOT NULL,\n  date                TEXT NOT NULL,\n  caller              TEXT NOT NULL,\n  symbol              TEXT NOT NULL,\n  regime              TEXT NOT NULL,\n  actual_action       TEXT NOT NULL,\n  actual_reason       TEXT,\n  hypothetical_order  TEXT,\n  hypothetical_mult   TEXT\n)",
  "paper.paper_decision_attribution": "(\n  id                   INTEGER PRIMARY KEY AUTOINCREMENT,\n  trade_date            TEXT NOT NULL,\n  symbol                TEXT NOT NULL,\n  decision              TEXT NOT NULL,\n  paper_lane            TEXT NOT NULL,\n  candidate_source      TEXT NOT NULL,\n  baseline_score        REAL,\n  challenger_score      REAL,\n  decision_delta        REAL,\n  feature_set_version   TEXT,\n  regime_version        TEXT,\n  evidence_sources_json TEXT,\n  created_at            TEXT NOT NULL DEFAULT (datetime('now'))\n)",
  "paper.paper_execution_events": "(\n  id              INTEGER PRIMARY KEY AUTOINCREMENT,\n  account_id      INTEGER NOT NULL DEFAULT 1,\n  trade_date      TEXT NOT NULL,\n  symbol          TEXT,\n  side            TEXT,\n  event_type      TEXT NOT NULL,\n  status          TEXT NOT NULL,\n  reason          TEXT,\n  detail_json     TEXT,\n  order_id        INTEGER,\n  pending_run_id  INTEGER,\n  source          TEXT,\n  created_at      TEXT NOT NULL DEFAULT (datetime('now'))\n)",
  "paper.pending_buy_filter_audit": "(\n  id                INTEGER PRIMARY KEY AUTOINCREMENT,\n  run_id            INTEGER NOT NULL REFERENCES pending_buy_runs(id) ON DELETE CASCADE,\n  trade_date        TEXT NOT NULL,\n  source_reco_date  TEXT NOT NULL,\n  symbol            TEXT NOT NULL,\n  name              TEXT,\n  stage             TEXT NOT NULL,\n  action            TEXT NOT NULL,\n  reason_code       TEXT NOT NULL,\n  theme             TEXT,\n  classification    TEXT,\n  quadrant          TEXT,\n  rs_ratio          REAL,\n  rs_momentum       REAL,\n  risk_multiplier   REAL,\n  details_json      TEXT,\n  created_at        TEXT NOT NULL DEFAULT (datetime('now'))\n)",
  "paper.pending_buy_items": "(\n  id                INTEGER PRIMARY KEY AUTOINCREMENT,\n  run_id            INTEGER NOT NULL REFERENCES pending_buy_runs(id) ON DELETE CASCADE,\n  symbol            TEXT NOT NULL,\n  name              TEXT NOT NULL DEFAULT '',\n  signal            TEXT NOT NULL DEFAULT 'BUY',\n  confidence        REAL NOT NULL DEFAULT 0,\n  ml_entry_price    REAL NOT NULL DEFAULT 0,\n  ml_stop_loss      REAL,\n  ml_target1        REAL,\n  ml_target2        REAL,\n  reason            TEXT,\n  watch_points_json TEXT,\n  debate_verdict    TEXT NOT NULL DEFAULT 'PENDING',\n  debate_status     TEXT NOT NULL DEFAULT 'pending',\n  execution_status  TEXT NOT NULL DEFAULT 'pending',\n  risk_pct          REAL NOT NULL DEFAULT 0,\n  kelly_pct         REAL,\n  chip_score        REAL,\n  tech_score        REAL,\n  ml_score          REAL,\n  score             REAL,\n  source            TEXT,\n  original_entry    REAL,\n  retry_count       INTEGER NOT NULL DEFAULT 0,\n  created_at        TEXT NOT NULL DEFAULT (datetime('now')),\n  updated_at        TEXT NOT NULL DEFAULT (datetime('now')),\n  debate_turns_json TEXT,\n  UNIQUE(run_id, symbol)\n)",
  "paper.pending_buy_runs": "(\n  id                INTEGER PRIMARY KEY AUTOINCREMENT,\n  trade_date        TEXT NOT NULL,\n  source_reco_date  TEXT,\n  status            TEXT NOT NULL DEFAULT 'ready',\n  debate_status     TEXT NOT NULL DEFAULT 'pending',\n  candidate_count   INTEGER NOT NULL DEFAULT 0,\n  error_message     TEXT,\n  created_at        TEXT NOT NULL DEFAULT (datetime('now')),\n  updated_at        TEXT NOT NULL DEFAULT (datetime('now'))\n)",
  "research.backtest_results": "(\n  id              INTEGER PRIMARY KEY AUTOINCREMENT,\n  run_date        TEXT NOT NULL,\n  strategy        TEXT NOT NULL,\n  timerange       TEXT,\n  total_trades    INTEGER,\n  win_rate        REAL,\n  sharpe          REAL,\n  sortino         REAL,\n  calmar          REAL,\n  max_drawdown    REAL,\n  cagr            REAL,\n  profit_factor   REAL,\n  expectancy      REAL,\n  raw_results     TEXT,\n  created_at      TEXT DEFAULT (datetime('now')),\n  UNIQUE(run_date, strategy, timerange)\n)",
  "research.monte_carlo_results": "(\n  id                INTEGER PRIMARY KEY AUTOINCREMENT,\n  run_date          TEXT NOT NULL,\n  source            TEXT NOT NULL DEFAULT 'paper',\n  n_simulations     INTEGER NOT NULL DEFAULT 1000,\n  n_trades          INTEGER NOT NULL,\n  historical_mdd    REAL,\n  mdd_median        REAL,\n  mdd_mean          REAL,\n  mdd_std           REAL,\n  mdd_95th          REAL,\n  mdd_99th          REAL,\n  mdd_worst         REAL,\n  mdd_best          REAL,\n  go_live_verdict   TEXT,\n  verdict_reason    TEXT,\n  raw_distribution  TEXT,\n  created_at        TEXT DEFAULT (datetime('now')),\n  UNIQUE(run_date, source)\n)",
  "research.pbo_results": "(\n  id                INTEGER PRIMARY KEY AUTOINCREMENT,\n  run_date          TEXT NOT NULL,\n  source            TEXT NOT NULL DEFAULT 'backtest',\n  n_partitions      INTEGER NOT NULL DEFAULT 10,\n  n_combinations    INTEGER NOT NULL,\n  n_trades          INTEGER NOT NULL,\n  pbo               REAL NOT NULL,\n  n_oos_negative    INTEGER NOT NULL,\n  oos_mean_return   REAL,\n  is_mean_return    REAL,\n  degradation       REAL,\n  go_live_verdict   TEXT,\n  verdict_reason    TEXT,\n  raw_details       TEXT,\n  created_at        TEXT DEFAULT (datetime('now')),\n  UNIQUE(run_date, source)\n)",
  "research.analysis_runs": "(\n  run_id TEXT PRIMARY KEY,\n  status TEXT NOT NULL CHECK(status IN ( 'CREATED','PREFLIGHT','RUNNING','CLOUD_ANALYSIS_COMPLETE','CODEX_HANDOFF_READY', 'AWAITING_RESULT','RESULT_READY','FAILED_RECOVERABLE','BLOCKED' )),\n  idempotency_key TEXT NOT NULL UNIQUE,\n  workflow_instance_id TEXT,\n  workflow_attempt INTEGER NOT NULL DEFAULT 0,\n  feature_version TEXT,\n  strategy_version TEXT,\n  feature_snapshot_hash TEXT,\n  strategy_snapshot_hash TEXT,\n  system_profile_hash TEXT,\n  input_hash TEXT,\n  prompt_set_version TEXT NOT NULL,\n  schema_set_version TEXT NOT NULL,\n  completed_steps INTEGER NOT NULL DEFAULT 0,\n  total_steps INTEGER NOT NULL DEFAULT 12,\n  current_step TEXT,\n  blockers_json TEXT NOT NULL DEFAULT '[]',\n  warnings_json TEXT NOT NULL DEFAULT '[]',\n  fixture_mode INTEGER NOT NULL DEFAULT 0 CHECK(fixture_mode IN (0,1)),\n  error_code TEXT,\n  error_detail TEXT,\n  heartbeat_at TEXT,\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP\n)",
  "research.pbo_attempt_receipts": "(\n  attempt_id               TEXT PRIMARY KEY,\n  run_date                 TEXT NOT NULL,\n  source                   TEXT NOT NULL DEFAULT 'backtest',\n  status                   TEXT NOT NULL CHECK (status IN ('computed', 'insufficient_evidence')),\n  n_partitions             INTEGER NOT NULL CHECK (n_partitions >= 4),\n  observed_trades          INTEGER NOT NULL CHECK (observed_trades >= 0),\n  required_trades          INTEGER NOT NULL CHECK (required_trades > 0),\n  source_provenance_json   TEXT NOT NULL CHECK (json_valid(source_provenance_json)),\n  pbo_result_id            INTEGER,\n  production_effect        INTEGER NOT NULL DEFAULT 0 CHECK (production_effect = 0),\n  created_at               TEXT NOT NULL DEFAULT (datetime('now')),\n  CHECK ( (status = 'insufficient_evidence' AND pbo_result_id IS NULL) OR (status = 'computed' AND pbo_result_id IS NOT NULL) )\n)",
  "research.strategy_mining_runs": "(\n  run_id TEXT PRIMARY KEY,\n  run_date TEXT,\n  cadence TEXT NOT NULL DEFAULT 'monthly',\n  algorithm TEXT NOT NULL DEFAULT 'pymoo_nsga3_novelty',\n  feature_registry_version TEXT NOT NULL,\n  feature_pool_count INTEGER NOT NULL,\n  core_prior_count INTEGER NOT NULL,\n  evidence_watch_count INTEGER NOT NULL,\n  config_json TEXT NOT NULL,\n  telemetry_json TEXT,\n  status TEXT NOT NULL DEFAULT 'created',\n  decision_effect TEXT NOT NULL DEFAULT 'research_only',\n  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP\n)",
}

export function resolveRetentionRestoreSchemaSql(domain: string, table: string): string {
  const key = `${domain}.${table}`
  const body = PG_RETENTION_RESTORE_SCHEMA_BODY_BY_TABLE[key]
  if (!body) {
    throw new Error(`retention_restore_schema_missing:${key}`)
  }
  return `${"CREATE"} ${"TABLE"} ${table} ${body}`
}
