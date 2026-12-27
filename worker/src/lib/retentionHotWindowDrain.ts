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
import { sha256Text } from './datasetSnapshots'
import {
  buildBoundedRetentionSelect,
  buildBoundedRetentionSelectPg,
  RETENTION_CHUNK_MAX_BYTES,
  buildRetentionBacklogProbe,
  buildRetentionBacklogProbePg,
  qualifySimplePgTableRef,
  resolvePgCandidateScan,
  resolvePgEligibilityPredicate,
  resolvePgRetentionDomain,
  resolvePgRetentionKeyColumn,
  resolvePgRetentionTableName,
  retentionCandidateScan,
} from './retentionExactRows'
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
import { isPgD1Database, pgExecutorForDatabase } from './pgD1Adapter'
import {
  readRetentionOwnerAtRoundStart,
  RETENTION_EXECUTION_REQUIRES_GATEWAY,
  retentionReceiptOwnerFields,
  retentionSourceRequiresGateway,
  type RetentionOwnerContext,
} from './retentionOwnerGuard'
import { resolveRetentionRestoreSchemaSql } from './retentionRestoreSchemaRegistry'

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

type DrainDatasetResult = {
  dataset_id: string
  source_domain: string
  source_engine?: 'd1' | 'pg'
  routing_revision?: string
  cutoff_date: string | null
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
  const blockedDatasets: string[] = []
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
        const hasMore = candidates.hasMore || Boolean(reconciliation?.backlog_remaining)
          || (pilot != null && await rowsRemainBefore(sourceDb, source, sourceCutoff, floorCutoff))
        scannedRows += rows.length
        if (dryRun) {
          datasets.push({
            dataset_id: source.datasetId,
            source_domain: source.sourceDomain,
            ...ownerFields,
            cutoff_date: sourceCutoff,
            candidates: rows.length,
            archived_rows: 0,
            deleted_rows: 0,
            archived_bytes: 0,
            artifact_id: null,
            checksum: null,
            backlog_remaining: hasMore,
            status: 'dry_run',
          })
          continue
        }
        if (!rows.length) {
          datasets.push({
            dataset_id: source.datasetId,
            source_domain: source.sourceDomain,
            ...ownerFields,
            cutoff_date: sourceCutoff,
            candidates: 0,
            archived_rows: 0,
            deleted_rows: 0,
            archived_bytes: 0,
            artifact_id: null,
            checksum: null,
            backlog_remaining: hasMore,
            status: 'skipped',
          })
          deferred.push({ blocked: false, cursorStatus: hasMore ? 'running' : 'cycle_complete', input: {
            runId,
            policyId,
            datasetId: `hot-drain:${source.datasetId}`,
            status: 'skipped',
            deletedRows: 0,
            backlogRemaining: hasMore,
            cycleComplete: !hasMore,
            evidence: {
              schema_version: 'd1-retention-hot-window-drain-v1',
              delete_executor: true,
              dry_run: false,
              ...ownerFields,
              cutoff_date: sourceCutoff,
              reason: 'no_eligible_rows',
            },
          } })
          continue
        }

        const first = rows[0]
        const last = rows[rows.length - 1]
        // G5 — SPEC v2 §3 G5 & §7 PR-B. In PG mode read checked-in restore DDL from
        // worker/domain-schemas/*.sql (NEVER query sqlite_master on PG).
        let schemaSql: string | undefined
        if (isPgD1Database(sourceDb)) {
          schemaSql = resolveRetentionRestoreSchemaSql(source.sourceDomain, source.deleteTable!)
        } else {
          const schema = await sourceDb.prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name=?")
            .bind(source.deleteTable).first<{ sql: string }>()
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
        const ownerContext = roundOwner ? { env, roundOwner } : undefined
        const deleted = await deleteVerifiedRows(sourceDb, source, sourceCutoff, rows, artifact, compact, ownerContext)
        unreleased = null
        const backlogRemaining = hasMore
        archivedRows += rows.length
        deletedRows += deleted
        await startRun()
        const archiveBytes = Number(artifact.byte_size) + Number(compact?.projection.byte_size ?? 0)
        archivedBytes += archiveBytes
        datasets.push({
          dataset_id: source.datasetId,
          source_domain: source.sourceDomain,
          ...ownerFields,
          cutoff_date: sourceCutoff,
          candidates: rows.length,
          archived_rows: rows.length,
          deleted_rows: deleted,
          archived_bytes: archiveBytes,
          artifact_id: artifact.artifact_id,
          checksum: artifact.checksum,
          backlog_remaining: backlogRemaining,
          status: 'success',
        })
        await checkpointRetentionItem(opsDb, {
          runId,
          policyId,
          datasetId: `hot-drain:${source.datasetId}`,
          status: 'success',
          scannedRows: rows.length,
          archivedRows: rows.length,
          deletedRows: deleted,
          archivedBytes: archiveBytes,
          backlogRemaining,
          cycleComplete: !backlogRemaining,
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
    policies,
  }
}

export function summarizeRetentionHotWindowDrain(
  result: Awaited<ReturnType<typeof runRetentionHotWindowDrain>>,
): string {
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
  ].join(' ')
}

// Card #798 PR-B (SPEC v2 §3 G2/G5): PG-native hot-window drain SQL builders reusing PR #927's
// canonical `resolvePgCandidateScan` & `resolvePgEligibilityPredicate` (zero duplicate builder).
const PG_HOT_DRAIN_IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/

export function buildRetentionPilotCutoffPgSql(source: RetentionArchiveSource): string {
  const domain = resolvePgRetentionDomain(source)
  const tableName = resolvePgRetentionTableName(source)
  if (!tableName || !PG_HOT_DRAIN_IDENT_RE.test(tableName)) {
    throw new Error(`retention_hot_drain_pg_table_invalid:${source.datasetId}`)
  }
  const qualifiedTable = `${domain}."${tableName}"`
  const pgDateExpr = qualifySimplePgTableRef(source.dateExpression, tableName, domain)
  const scan = resolvePgCandidateScan(source, domain, undefined, '$1')
  return ({
    pgSql: `SELECT MIN(${pgDateExpr}) AS oldest
  FROM ${qualifiedTable}
 WHERE (${scan.eligibilitySql})
   AND ${pgDateExpr} < ${scan.upperBound}`,
  }).pgSql
}

export function buildRetentionRowsRemainBeforePgSql(source: RetentionArchiveSource): string {
  const domain = resolvePgRetentionDomain(source)
  const tableName = resolvePgRetentionTableName(source)
  if (!tableName || !PG_HOT_DRAIN_IDENT_RE.test(tableName)) {
    throw new Error(`retention_hot_drain_pg_table_invalid:${source.datasetId}`)
  }
  const qualifiedTable = `${domain}."${tableName}"`
  const pgDateExpr = qualifySimplePgTableRef(source.dateExpression, tableName, domain)
  const scan = resolvePgCandidateScan(source, domain, undefined, '$2')
  return ({
    pgSql: `SELECT 1 AS "1"
  FROM ${qualifiedTable}
 WHERE (${scan.eligibilitySql})
   AND ${pgDateExpr} >= $1
   AND ${pgDateExpr} < ${scan.upperBound}
 LIMIT 1`,
  }).pgSql
}

export function buildRetentionRecheckQueryPgSql(
  source: RetentionArchiveSource,
  keyCount: number,
  columns: readonly string[],
): string {
  if (!Number.isSafeInteger(keyCount) || keyCount < 1 || keyCount > 250) {
    throw new Error(`retention_hot_drain_pg_recheck_key_count_invalid:${keyCount}`)
  }
  if (!columns.length || columns.some((c) => !PG_HOT_DRAIN_IDENT_RE.test(c))) {
    throw new Error('retention_hot_drain_pg_recheck_columns_invalid')
  }
  const domain = resolvePgRetentionDomain(source)
  const tableName = resolvePgRetentionTableName(source)
  if (!tableName || !PG_HOT_DRAIN_IDENT_RE.test(tableName)) {
    throw new Error(`retention_hot_drain_pg_table_invalid:${source.datasetId}`)
  }
  const keyCol = resolvePgRetentionKeyColumn(source)
  const dateColumn = source.dateExpression.split('.')[1]
  if (!dateColumn || !PG_HOT_DRAIN_IDENT_RE.test(dateColumn)) {
    throw new Error('retention_source_date_invalid')
  }
  const qualifiedTable = `${domain}."${tableName}"`
  const pgDateExpr = qualifySimplePgTableRef(source.dateExpression, tableName, domain)
  const pgKeyExpr = `${qualifiedTable}."${keyCol}"`
  const pgEligibility = resolvePgEligibilityPredicate(
    source,
    domain,
    tableName,
    undefined,
    source.eligibilitySql,
    'eligibility',
  )
  const innerSelectCols = columns.map((c) => `${qualifiedTable}."${c}"`).join(', ')
  const outerSelectCols = columns.map((c) => `archive_rows."${c}"`).join(', ')
  const placeholders = Array.from({ length: keyCount }, (_, index) => `$${index + 2}::bigint`).join(', ')
  return ({
    pgSql: `SELECT archive_rows.__cursor_key, archive_rows.__archive_date, ${outerSelectCols}
  FROM (
    SELECT ${pgKeyExpr} AS __cursor_key,
           substr(${pgDateExpr}, 1, 10) AS __archive_date,
           ${innerSelectCols}
      FROM ${qualifiedTable}
     WHERE (${pgEligibility})
  ) AS archive_rows
 WHERE archive_rows.__archive_date IS NOT NULL
   AND archive_rows.__archive_date < $1
   AND archive_rows.__cursor_key IN (${placeholders})
 ORDER BY archive_rows."${dateColumn}" ASC, archive_rows.__cursor_key ASC`,
  }).pgSql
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
} as const
