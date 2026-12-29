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
import { databaseForDataDomain } from './dataDomainRegistry'
import { DECISION_LOG_FLOOR_DATASET, loadReleasedDateFloorState } from './learningReleasedDateFloor'
import { sha256Text } from './datasetSnapshots'
import { buildBoundedRetentionSelect, RETENTION_CHUNK_MAX_BYTES, buildRetentionBacklogProbe, retentionCandidateScan } from './retentionExactRows'
import {
  retentionR2PolicyConfig,
  retentionSourceAtCutoff,
  retentionSourceDatabase,
  type RetentionArchiveOnlyPolicyId,
  type RetentionArchiveSource,
} from './retentionArchiveOnly'
import {
  beginRetentionRun,
  checkpointRetentionItem,
  finishRetentionRun,
} from './retentionRunLedger'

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
  created_at: string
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
  candidateDates: readonly string[],
): Promise<Map<string, VerifiedManualHoldRelease>> {
  const verified = new Map<string, VerifiedManualHoldRelease>()
  if (!candidateDates.length) return verified
  const wanted = new Set(candidateDates)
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
       ORDER BY created_at DESC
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
    if (!wanted.has(signalDate) || verified.has(signalDate)) continue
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
      if (
        payload.schema_version !== RETENTION_REBUILD_HOLD_MANUAL_RELEASE_SCHEMA_VERSION
        || payload.signal_date !== signalDate
        || payload.dataset_id !== DECISION_LOG_FLOOR_DATASET
        || payload.actor !== 'm1c'
        || verbatim.length < RETENTION_REBUILD_HOLD_MIN_APPROVAL_CHARS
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
        created_at: row.created_at,
      })
    } catch {
      continue
    }
  }
  return verified
}

/**
 * Board #1036 SA Decision: M1-c-only manual release for an overdue rebuild hold.
 * Requires explicit Wei verbatim approval text and writes an immutable incident_pinned
 * receipt (R2 + ops.run_artifacts via writeEvidenceArtifact); refuses without approval text,
 * refuses non-m1c callers, and refuses already-released or already-success dates.
 */
export async function recordRetentionRebuildHoldManualRelease(
  env: Bindings,
  input: {
    signalDate: string
    weiApprovalVerbatim: string
    actor: string
    approvalRef?: string | null
    reason?: string | null
  },
): Promise<{
  artifact_id: string
  r2_key: string
  checksum: string
  signal_date: string
  dataset_id: typeof DECISION_LOG_FLOOR_DATASET
  actor: 'm1c'
  ledger_status: string
  wei_approval_sha256: string
  wei_approval_verbatim: string
  approval_ref: string | null
  reason: string | null
  created_at: string
}> {
  if (!env.ARTIFACTS) throw new Error('retention_hold_release_r2_binding_missing')
  const actor = String(input.actor ?? '').trim().toLowerCase()
  if (actor !== 'm1c') {
    throw new Error(`retention_hold_release_m1c_only:${actor || 'missing'}`)
  }
  const signalDate = String(input.signalDate ?? '').trim()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(signalDate)) {
    throw new Error(`retention_hold_release_invalid_date:${signalDate}`)
  }
  const weiApprovalVerbatim = String(input.weiApprovalVerbatim ?? '').trim()
  if (weiApprovalVerbatim.length < RETENTION_REBUILD_HOLD_MIN_APPROVAL_CHARS) {
    throw new Error('retention_hold_release_wei_approval_required')
  }

  const learningDb = databaseForDataDomain(env, 'learning')
  const floorState = await loadReleasedDateFloorState(learningDb, DECISION_LOG_FLOOR_DATASET)
  if (!floorState.receiptsTable) {
    throw new Error('retention_hold_release_receipts_table_missing')
  }
  if (floorState.floor != null && signalDate < floorState.floor) {
    throw new Error(`retention_hold_release_date_already_released:${signalDate}:floor=${floorState.floor}`)
  }

  const ledgerRow = await learningDb.prepare(`
    SELECT signal_date, status, updated_at
      FROM strategy_evidence_rebuild_runs_v5
     WHERE signal_date = ?
     LIMIT 1
  `).bind(signalDate).first<{ signal_date: string; status: string | null; updated_at: string | null }>()
  if (!ledgerRow) {
    throw new Error(`retention_hold_release_no_active_hold:${signalDate}:missing`)
  }
  const ledgerStatus = normalizeRebuildStatus(ledgerRow.status)
  if (ledgerStatus === 'success') {
    throw new Error(`retention_hold_release_no_active_hold:${signalDate}:success`)
  }

  const weiApprovalSha256 = await sha256Text(weiApprovalVerbatim)
  const approvalRef = input.approvalRef ? String(input.approvalRef).trim().slice(0, 300) || null : null
  const reason = input.reason ? String(input.reason).trim().slice(0, 500) || null : null
  const releasedAt = new Date().toISOString()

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
      ledger_updated_at_at_release: ledgerRow.updated_at ?? null,
      released_floor_at_release: floorState.floor,
      wei_approval_verbatim: weiApprovalVerbatim,
      wei_approval_sha256: weiApprovalSha256,
      approval_ref: approvalRef,
      reason,
      released_at: releasedAt,
    },
    metadata: {
      signal_date: signalDate,
      dataset_id: DECISION_LOG_FLOOR_DATASET,
      actor: 'm1c',
      ledger_status_at_release: ledgerStatus,
      wei_approval_sha256: weiApprovalSha256,
      wei_approval_excerpt: weiApprovalVerbatim.slice(0, 160),
      approval_ref: approvalRef,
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
    wei_approval_sha256: weiApprovalSha256,
    wei_approval_verbatim: weiApprovalVerbatim,
    approval_ref: approvalRef,
    reason,
    created_at: artifact.created_at,
  }
}

/**
 * Board #1036 (F1 + SA Decision): Read ALL unclosed (`status != 'success'`, including
 * `pending`, `failed`, `blocked`, NULL, or any unrecognized status) rows in
 * `strategy_evidence_rebuild_runs_v5` that have NOT yet crossed the `strategy_decision_log`
 * released floor and fall below `requestedCutoffDate`.
 * Uses PRIMARY KEY range index on `signal_date` (SEARCH, no table scan, no temp sort).
 * Excludes only dates carrying a SHA-256-verified M1-c manual release receipt with verbatim Wei approval.
 * Fails closed on DB/receipts-table errors so retention never advances the floor blindly.
 */
export async function loadPendingStrategyEvidenceRebuildHold(
  learningDb: D1Database,
  requestedCutoffDate: string,
  options?: {
    opsDb?: D1Database | null
    artifacts?: Bindings['ARTIFACTS'] | null
  },
): Promise<PendingStrategyEvidenceRebuildHold> {
  const floorState = await loadReleasedDateFloorState(learningDb, DECISION_LOG_FLOOR_DATASET)
  if (!floorState.receiptsTable) {
    throw new Error('retention_hot_drain_pending_rebuild_check_failed:receipts_table_missing')
  }
  const query = floorState.floor != null
    ? learningDb.prepare(`
        SELECT signal_date, status, updated_at
          FROM strategy_evidence_rebuild_runs_v5
         WHERE signal_date >= ?
           AND signal_date < ?
           AND (status IS NULL OR status != 'success')
         ORDER BY signal_date ASC
      `).bind(floorState.floor, requestedCutoffDate)
    : learningDb.prepare(`
        SELECT signal_date, status, updated_at
          FROM strategy_evidence_rebuild_runs_v5
         WHERE signal_date < ?
           AND (status IS NULL OR status != 'success')
         ORDER BY signal_date ASC
      `).bind(requestedCutoffDate)
  const { results } = await query.all<{ signal_date: string; status: string | null; updated_at: string | null }>()
  const rawEntries: HeldRebuildEntry[] = (results ?? [])
    .map((row) => ({
      signal_date: String(row.signal_date ?? '').slice(0, 10),
      status: normalizeRebuildStatus(row.status),
      updated_at: row.updated_at == null ? null : String(row.updated_at),
    }))
    .filter((entry) => /^\d{4}-\d{2}-\d{2}$/.test(entry.signal_date))

  const manualReleases = rawEntries.length > 0 && options?.opsDb && options?.artifacts
    ? await loadVerifiedRetentionRebuildHoldManualReleases(
      options.opsDb,
      options.artifacts,
      rawEntries.map((entry) => entry.signal_date),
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
  // Archive-only sources without a verified cold reader: not drained, not a policy error.
  blocked_datasets: string[]
  held_rebuilds: RebuildHoldSummary[]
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
  // Same bounded scan as the candidate select (market sources: archive-only form, not per-symbol anchors).
  const scan = retentionCandidateScan(source)
  const row = await db.prepare(`SELECT MIN(${source.dateExpression}) AS oldest FROM ${source.fromSql}
    WHERE (${scan.eligibilitySql}) AND ${source.dateExpression}<${scan.upperBound}`)
    .bind(cutoffDate).first<{ oldest: string | null }>()
  const oldest = String(row?.oldest ?? '').slice(0, 10)
  const next = /^\d{4}-\d{2}-\d{2}$/.test(oldest) ? dateOffset(oldest, 1) : cutoffDate
  const cutoff = next < cutoffDate ? next : cutoffDate
  pilot.set(key, cutoff)
  return cutoff
}

async function rowsRemainBefore(db: D1Database, source: RetentionArchiveSource, from: string, cutoffDate: string) {
  if (from >= cutoffDate) return false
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
  const row = await opsDb.prepare(`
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
  for (let offset = 0; offset < archivedRows.length; offset += 40) {
    const chunk = archivedRows.slice(offset, offset + 40)
    const keys = chunk.map((row) => row.__cursor_key)
    const current = await db.prepare(recheckQuery(source, keys.length))
      .bind(cutoffDate, ...keys)
      .all<Record<string, unknown>>()
    const currentRows = current.results ?? []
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
): Promise<number> {
  await assertRowsUnchanged(db, source, cutoffDate, rows)
  return releaseArchivedRows(db, source, cutoffDate, rows, artifact, projection)
}

type CheckpointInput = Parameters<typeof checkpointRetentionItem>[1]
type CursorState = { status: string; backlog_remaining: number; last_error: string | null; updated_today: number }
// A no-op ledger entry (blocked source, or no eligible rows) whose cursor would not change.
type DeferredCheckpoint = { input: CheckpointInput; blocked: boolean; cursorStatus: 'running' | 'cycle_complete' }

async function loadPolicyCursors(opsDb: D1Database, policyId: string): Promise<Map<string, CursorState>> {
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
  const blockedDatasets: string[] = []
  const heldRebuilds: RebuildHoldSummary[] = []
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
      const item = resolvePolicyDrainSource(policyId, source, gates)
      return gateReadFailed && item.blockedReason === 'gate_missing' ? { ...item, blockedReason: 'gate_read_failed' } : item
    })
    const drainSources = resolved.filter(item => !item.blockedReason && item.source.deleteTable && item.source.deleteKeyColumn)
    for (const { source, blockedReason } of resolved.filter(item => !drainSources.includes(item))) {
      const message = `cold_reader_not_verified:${source.datasetId}${blockedReason ? `:${blockedReason}` : ''}`
      blockedDatasets.push(source.datasetId)
      const blockedWin = policyDatasetHotWindow(policyId, source.datasetId, Number(policy.hot_retention_days))
      const blockedCutoff = dateOffset(businessDate, -blockedWin.days)
      datasetCutoffs[source.datasetId] = blockedCutoff
      datasets.push({ dataset_id: source.datasetId, source_domain: source.sourceDomain,
        cutoff_date: blockedCutoff, candidates: 0, archived_rows: 0, deleted_rows: 0,
        archived_bytes: 0, artifact_id: null, checksum: null, backlog_remaining: true,
        status: 'blocked', error: message })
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
            console.warn(JSON.stringify({
              event: 'retention_hot_drain_manual_release_honored',
              policy_id: policyId,
              dataset_id: configured.datasetId,
              business_date: businessDate,
              manually_released_dates: manuallyReleasedDates,
            }))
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
        const sourceCutoff = pilot
          ? await pilotCutoff(sourceDb, retentionSourceAtCutoff(configured, floorCutoff), floorCutoff, pilot) : floorCutoff
        const source = retentionSourceAtCutoff(configured, sourceCutoff)
        const reconciliation = dryRun ? null : await reconcileRetentionReleases(env, sourceDb, source, policyId)
        if (!dryRun) await retireRecentUnreleasedArchives(env, sourceDb, source, policyId)
        const candidates = await loadCandidates(sourceDb, source, sourceCutoff, limit)
        const rows = candidates.rows
        const hasMore = candidates.hasMore || Boolean(reconciliation?.backlog_remaining)
          || heldPendingDates.length > 0
          || (pilot != null && await rowsRemainBefore(sourceDb, source, sourceCutoff, floorCutoff))
        scannedRows += rows.length
        if (dryRun) {
          datasets.push({
            dataset_id: source.datasetId,
            source_domain: source.sourceDomain,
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
        const schema = await sourceDb.prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name=?")
          .bind(source.deleteTable).first<{ sql: string }>()
        if (!schema?.sql) throw new Error(`retention_restore_schema_missing:${source.datasetId}`)
        if (new TextEncoder().encode(JSON.stringify({ rows, source_schema_sql: schema.sql })).length > 7 * 1024 * 1024)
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
            source_domain: source.sourceDomain,
            cutoff_date: sourceCutoff,
            hot_retention_days: hotDays,
            cold_retention_days: Number(policy.cold_retention_days),
            source_schema_sql: schema.sql,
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
        const deleted = await deleteVerifiedRows(sourceDb, source, sourceCutoff, rows, artifact, compact)
        unreleased = null
        const backlogRemaining = hasMore
        archivedRows += rows.length
        deletedRows += deleted
        await startRun()
        const archiveBytes = Number(artifact.byte_size) + Number(compact?.projection.byte_size ?? 0)
        archivedBytes += archiveBytes
        if (overdueHoldError) errors.push(`${source.datasetId}:${overdueHoldError}`)
        datasets.push({
          dataset_id: source.datasetId,
          source_domain: source.sourceDomain,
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
    blocked_datasets: blockedDatasets,
    held_rebuilds: heldRebuilds,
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
  ].join(' ')
}
