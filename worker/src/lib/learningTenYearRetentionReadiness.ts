import { retentionR2PolicyConfig } from './retentionArchiveOnly'
import { retentionHotDrainCutoff } from './retentionHotWindowDrain'

export const LEARNING_HOT_RETENTION_DAYS = 120 as const
export const LEARNING_COLD_RETENTION_DAYS = 3650 as const

type DatasetSpec = {
  table: string
  dateColumn: string
  reclaimEnabled: boolean
}

const LEARNING_DATASETS: readonly DatasetSpec[] =
  (retentionR2PolicyConfig('learning_lineage_v1')?.sources ?? [])
    .map(source => ({ table: source.datasetId, dateColumn: source.dateExpression.split('.')[1],
      reclaimEnabled: Boolean(source.deleteTable && source.deleteKeyColumn) }))
const LEARNING_COLD_READER_PENDING = (retentionR2PolicyConfig('learning_lineage_v1')?.sources ?? [])
  .filter(source => !source.deleteTable).map(source => source.datasetId)

export function learningRetentionBlockers(input: {
  policyReady: boolean; navReady: boolean; asOfDate: string;
  datasets: ReadonlyArray<{ dataset_id: string; candidate_rows: number }>;
  receipts: ReadonlyArray<{ dataset_id: string; status: string; backlog_remaining: number; updated_at: string }>;
  readerBlockedDatasets?: readonly string[];
}) {
  const blockers: string[] = []
  if (!input.policyReady) blockers.push('learning_retention_policy_not_ready')
  if (!input.navReady) blockers.push('nav_cold_storage_not_closed')
  for (const dataset of input.readerBlockedDatasets ?? []) blockers.push(`cold_reader_not_verified:${dataset}`)
  const since = isoDateDaysBefore(input.asOfDate, 2)
  const byDataset = new Map(input.receipts.map(row => [row.dataset_id, row]))
  for (const dataset of input.datasets) {
    const row = byDataset.get(`hot-drain:${dataset.dataset_id}`)
    const date = String(row?.updated_at ?? '').slice(0, 10)
    if (!(input.readerBlockedDatasets ?? []).includes(dataset.dataset_id)
      && (!row || row.status !== 'cycle_complete' || Number(row.backlog_remaining) !== 0
        || date < since || date > input.asOfDate))
      blockers.push(`retention_executor_not_current:${dataset.dataset_id}`)
    if (dataset.candidate_rows > 0) blockers.push(`retention_backlog:${dataset.dataset_id}`)
  }
  return blockers
}

function isoDateDaysBefore(asOfDate: string, days: number): string {
  const timestamp = Date.parse(`${asOfDate}T00:00:00Z`)
  if (!Number.isFinite(timestamp)) throw new Error('invalid_retention_as_of_date')
  return new Date(timestamp - (days * 86_400_000)).toISOString().slice(0, 10)
}

function numeric(value: unknown): number {
  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : 0
}

async function inspectDataset(db: D1Database, dataset: DatasetSpec, cutoffDate: string) {
  const row = await db.prepare(
    `SELECT COUNT(*) candidate_rows, MIN(${dataset.dateColumn}) oldest_date, MAX(${dataset.dateColumn}) newest_date
       FROM ${dataset.table}
      WHERE ${dataset.dateColumn} < ?`,
  ).bind(cutoffDate).first<Record<string, unknown>>()
  return {
    dataset_id: dataset.table,
    date_column: dataset.dateColumn,
    reclaim_enabled: dataset.reclaimEnabled,
    cutoff_date: cutoffDate,
    candidate_rows: numeric(row?.candidate_rows),
    oldest_candidate_date: row?.oldest_date == null ? null : String(row.oldest_date),
    newest_candidate_date: row?.newest_date == null ? null : String(row.newest_date),
  }
}

export async function inspectNavColdStorageReadiness(db: D1Database) {
  const exists = await db.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name=?")
    .bind('paired_nav_cold_objects_v1').first<Record<string, unknown>>()
  if (!exists) return { ready: false, migration_ready: false, reason: 'paired_nav_cold_migration_0048_missing' }
  const snapshots = await db.prepare(`SELECT COUNT(*) total_snapshots,
    SUM(CASE WHEN c.snapshot_id IS NOT NULL AND c.payload_checksum=m.payload_checksum THEN 1 ELSE 0 END) cold_snapshots,
    COALESCE(SUM(c.payload_bytes),0) cold_payload_bytes
    FROM paired_nav_frozen_manifests_v1 m LEFT JOIN paired_nav_cold_objects_v1 c ON c.snapshot_id=m.snapshot_id`)
    .first<Record<string, unknown>>()
  // Index/count only: never scan gigabytes of payload_text for routine telemetry.
  const parts = await db.prepare(`SELECT COUNT(*) hot_parts,
    SUM(CASE WHEN m.snapshot_id IS NULL THEN 1 ELSE 0 END) orphan_parts
    FROM paired_nav_frozen_parts_v1 p LEFT JOIN paired_nav_frozen_manifests_v1 m ON m.snapshot_id=p.snapshot_id`)
    .first<Record<string, unknown>>()
  const pending = numeric(snapshots?.total_snapshots) - numeric(snapshots?.cold_snapshots)
  return { ready: pending === 0 && numeric(parts?.hot_parts) === 0, migration_ready: true,
    store: 'gcs', storage_policy: 'cold_at_write', minimum_cold_days: 3650,
    immutable_hold: 'release_requires_governance_after_retention',
    snapshots: numeric(snapshots?.total_snapshots), cold_snapshots: numeric(snapshots?.cold_snapshots),
    cold_payload_bytes: numeric(snapshots?.cold_payload_bytes), snapshots_pending_archive: pending,
    legacy_hot_parts: numeric(parts?.hot_parts), orphan_parts: numeric(parts?.orphan_parts),
    automatic_delete: false, orphan_policy: 'verified_forensic_backup_and_writer_fence_no_nav_credit' }
}

export async function inspectLearningTenYearRetentionReadiness(
  learningDb: D1Database,
  opsDb: D1Database,
  asOfDate: string,
) {
  const hotCutoffDate = isoDateDaysBefore(asOfDate, LEARNING_HOT_RETENTION_DAYS)
  // Backlog is counted against the drain's own cutoff (policy days, raised by a dataset's reader
  // floor such as the 127-day predictions window), so readiness never reports rows the drain keeps.
  const datasetCutoff = (dataset: DatasetSpec) => retentionHotDrainCutoff(asOfDate, LEARNING_HOT_RETENTION_DAYS, dataset.table)
  const [datasets, policy, runTotals, navCold, executorReceipts] = await Promise.all([
    (async () => {
      // One indexed count at a time avoids a maintenance burst against Learning.
      const rows = []
      for (const dataset of LEARNING_DATASETS) rows.push(await inspectDataset(learningDb, dataset, datasetCutoff(dataset)))
      return rows
    })(),
    opsDb.prepare(
      `SELECT policy_id, hot_retention_days, cold_retention_days, archive_store, action,
              hard_reference_protected, version, status
         FROM data_retention_policies
        WHERE policy_id='learning_lineage_v1'`,
    ).first<Record<string, unknown>>(),
    opsDb.prepare(
      `SELECT COUNT(*) run_count, COALESCE(SUM(scanned_rows), 0) scanned_rows,
              COALESCE(SUM(archived_rows), 0) archived_rows,
              COALESCE(SUM(deleted_rows), 0) deleted_rows,
              MAX(completed_at) last_completed_at
         FROM data_retention_runs
        WHERE policy_id='learning_lineage_v1'`,
    ).first<Record<string, unknown>>(),
    inspectNavColdStorageReadiness(learningDb),
    opsDb.prepare(`SELECT dataset_id,status,backlog_remaining,updated_at
      FROM data_retention_cursors WHERE policy_id='learning_lineage_v1'
      AND dataset_id LIKE 'hot-drain:%'`).all<{
        dataset_id: string; status: string; backlog_remaining: number; updated_at: string
      }>(),
  ])
  const policyReady = numeric(policy?.hot_retention_days) === LEARNING_HOT_RETENTION_DAYS
    && numeric(policy?.cold_retention_days) === LEARNING_COLD_RETENTION_DAYS
    && policy?.archive_store === 'r2'
    && policy?.action === 'archive_delete'
    && numeric(policy?.hard_reference_protected) === 1
    && policy?.status === 'active'
  const blockers = learningRetentionBlockers({ policyReady, navReady: navCold.ready,
    asOfDate, datasets, receipts: executorReceipts.results ?? [],
    readerBlockedDatasets: LEARNING_COLD_READER_PENDING })
  return {
    schema_version: 'learning-ten-year-retention-readiness-v2' as const,
    mode: 'read_only_audit' as const,
    as_of_date: asOfDate,
    hot_days: LEARNING_HOT_RETENTION_DAYS,
    cold_days: LEARNING_COLD_RETENTION_DAYS,
    hot_cutoff_date: hotCutoffDate,
    policy_ready: policyReady,
    nav_cold_storage: navCold,
    complete: blockers.length === 0,
    blockers,
    cold_reader_pending_datasets: LEARNING_COLD_READER_PENDING,
    executor_receipts: executorReceipts.results ?? [],
    policy: policy ?? null,
    candidate_rows: datasets.reduce((sum, dataset) => sum + dataset.candidate_rows, 0),
    datasets,
    retention_runs: {
      run_count: numeric(runTotals?.run_count),
      scanned_rows: numeric(runTotals?.scanned_rows),
      archived_rows: numeric(runTotals?.archived_rows),
      deleted_rows: numeric(runTotals?.deleted_rows),
      last_completed_at: runTotals?.last_completed_at == null ? null : String(runTotals.last_completed_at),
    },
    automatic_delete: false,
    delete_executor_available: true,
    delete_executor: 'retention-hot-window-drain-v1',
    next_action: blockers.length ? 'close_reader_restore_executor_and_backlog_evidence' : 'continue_daily_capacity_and_retention_verification',
  }
}

// Rows of these datasets exist only in the legacy DB; it may be deleted only
// after the one-time final archive took every one of them to cycle_complete.
export const LEGACY_HOT_ARCHIVE_DATASETS: readonly string[] =
  (retentionR2PolicyConfig('legacy_hot_r2_v1')?.sources ?? []).map(source => source.datasetId)

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants & dynamic dataset builder
// (D1 runtime untouched).
const LEARNING_DATASET_DATE_COLUMN_BY_TABLE: Readonly<Record<string, string>> = Object.freeze(
  Object.fromEntries(LEARNING_DATASETS.map((dataset) => [dataset.table, dataset.dateColumn])),
)

export const LEARNING_TEN_YEAR_RETENTION_DATASET_TABLES: readonly string[] = Object.freeze(
  LEARNING_DATASETS.map((dataset) => dataset.table),
)

export function buildInspectLearningDatasetPgSql(table: string, dateColumn?: string): {
  statementKey: 'learning:read:d4e7718ec0586f47'
  pgSql: string
  table: string
  dateColumn: string
} {
  const expectedDateColumn = LEARNING_DATASET_DATE_COLUMN_BY_TABLE[table]
  if (!expectedDateColumn || (dateColumn != null && dateColumn !== expectedDateColumn)) {
    throw new Error(`unsupported_learning_retention_dataset:${table}:${dateColumn ?? ''}`)
  }
  return {
    statementKey: 'learning:read:d4e7718ec0586f47',
    table,
    dateColumn: expectedDateColumn,
    pgSql: `SELECT COUNT(*) AS candidate_rows,
       MIN(${expectedDateColumn}) AS oldest_date,
       MAX(${expectedDateColumn}) AS newest_date
  FROM learning.${table}
 WHERE ${expectedDateColumn} < $1`,
  }
}

export const LEARNING_TEN_YEAR_RETENTION_READINESS_PG_SQL = {
  checkNavColdTableExists: {
    statementKey: 'system_meta:read:0945c629fcfd744a',
    pgSql: `SELECT table_name AS name
  FROM information_schema.tables
 WHERE table_schema = 'learning'
   AND table_type = 'BASE TABLE'
   AND table_name = $1`,
  },
  inspectNavColdSnapshots: {
    statementKey: 'learning:read:9c2028e55ca04a55',
    pgSql: `SELECT COUNT(*) AS total_snapshots,
       SUM(CASE WHEN c.snapshot_id IS NOT NULL AND c.payload_checksum = m.payload_checksum THEN 1 ELSE 0 END) AS cold_snapshots,
       COALESCE(SUM(c.payload_bytes), 0)::BIGINT AS cold_payload_bytes
  FROM learning.paired_nav_frozen_manifests_v1 m
  LEFT JOIN learning.paired_nav_cold_objects_v1 c ON c.snapshot_id = m.snapshot_id`,
  },
  inspectNavHotParts: {
    statementKey: 'learning:read:edd49b7ea1116ced',
    pgSql: `SELECT COUNT(*) AS hot_parts,
       SUM(CASE WHEN m.snapshot_id IS NULL THEN 1 ELSE 0 END) AS orphan_parts
  FROM learning.paired_nav_frozen_parts_v1 p
  LEFT JOIN learning.paired_nav_frozen_manifests_v1 m ON m.snapshot_id = p.snapshot_id`,
  },
  loadLearningRetentionPolicy: {
    statementKey: 'ops:read:69e2f0379033208c',
    pgSql: `SELECT policy_id, hot_retention_days, cold_retention_days, archive_store, action,
       hard_reference_protected, version, status
  FROM ops.data_retention_policies
 WHERE policy_id = 'learning_lineage_v1'`,
  },
  loadLearningRetentionRunTotals: {
    statementKey: 'ops:read:bfbf58145b48bb13',
    pgSql: `SELECT COUNT(*) AS run_count,
       COALESCE(SUM(scanned_rows), 0)::BIGINT AS scanned_rows,
       COALESCE(SUM(archived_rows), 0)::BIGINT AS archived_rows,
       COALESCE(SUM(deleted_rows), 0)::BIGINT AS deleted_rows,
       MAX(completed_at) AS last_completed_at
  FROM ops.data_retention_runs
 WHERE policy_id = 'learning_lineage_v1'`,
  },
  loadLearningRetentionExecutorReceipts: {
    statementKey: 'ops:read:96f15dbe1cc3ba72',
    pgSql: `SELECT dataset_id, status, backlog_remaining, updated_at
  FROM ops.data_retention_cursors
 WHERE policy_id = 'learning_lineage_v1'
   AND dataset_id ILIKE 'hot-drain:%'`,
  },
} as const
