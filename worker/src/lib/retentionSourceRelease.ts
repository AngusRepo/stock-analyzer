import { assertReplayReleaseProjection, assertSavedReplayRelease, replayReleaseStatements } from './retentionS12ReplayRelease'
import type { ReplayReleaseProjection } from './retentionS12ReplayProjection'
import {
  PG_RETENTION_KEY_COLUMN_BY_TABLE,
  buildExactRetentionDelete,
  qualifySimplePgTableRef,
  resolvePgEligibilityPredicate,
} from './retentionExactRows'
import { PREDICTION_COLD_STATS_UPSERT_PG_SQL, predictionColdStatsStatement } from './retentionPredictionColdStats'
import type { RetentionArchiveSource } from './retentionArchiveOnly'
import {
  isLearningReleasedFloorDataset,
  isMarketReleasedFloorDataset,
  raiseMarketReleasedDateFloorStatement,
  raiseReleasedDateFloorStatement,
  releasedFloorMarkerDataset,
  releasedFloorMarkerPrefix,
} from './learningReleasedDateFloor'
import { markRowImageStatement } from './learningMirrorRecorder'
import { pgExecutorForDatabase } from './pgD1Adapter'
import {
  assertRetentionHandleAllowedForScope,
  verifyRetentionOwnerBeforeTransaction,
  type RetentionOwnerContext,
} from './retentionOwnerGuard'

export function sourceReleaseTable(domain: string): string {
  if (!['market', 'learning', 'execution', 'ops', 'research', 'paper', 'core'].includes(domain))
    throw new Error('retention_source_release_domain_invalid')
  return `${domain}_retention_releases_v1`
}

/**
 * LH (Card #631 PR-1): atomic cold aggregate rollup for meta_shadow_decisions in the same
 * learning transaction before the exact DELETE, preserving exact lifetime counts/means for
 * metaLearningResearchTrack.listMetaShadowDecisionEvidence.
 */
function metaShadowColdStatsStatement(db: D1Database, rows: Record<string, unknown>[]) {
  const rowids = rows.map((row) => row.__cursor_key)
  const stmt = db.prepare(`INSERT INTO meta_shadow_cold_stats_v1
      (policy_id, archived_samples, reward_count, reward_sum, latest_decision_at, updated_at)
    SELECT policy_id,
           COUNT(*) AS archived_samples,
           COUNT(counterfactual_reward) AS reward_count,
           COALESCE(SUM(counterfactual_reward), 0) AS reward_sum,
           MAX(created_at) AS latest_decision_at,
           CURRENT_TIMESTAMP
      FROM meta_shadow_decisions
     WHERE rowid IN (SELECT value FROM json_each(?))
     GROUP BY policy_id
    ON CONFLICT(policy_id) DO UPDATE SET
      archived_samples = meta_shadow_cold_stats_v1.archived_samples + excluded.archived_samples,
      reward_count = meta_shadow_cold_stats_v1.reward_count + excluded.reward_count,
      reward_sum = meta_shadow_cold_stats_v1.reward_sum + excluded.reward_sum,
      latest_decision_at = CASE
        WHEN meta_shadow_cold_stats_v1.latest_decision_at IS NULL THEN excluded.latest_decision_at
        WHEN excluded.latest_decision_at IS NULL THEN meta_shadow_cold_stats_v1.latest_decision_at
        WHEN excluded.latest_decision_at > meta_shadow_cold_stats_v1.latest_decision_at THEN excluded.latest_decision_at
        ELSE meta_shadow_cold_stats_v1.latest_decision_at
      END,
      updated_at = CURRENT_TIMESTAMP`).bind(JSON.stringify(rowids))
  return markRowImageStatement(stmt, {
    op: 'insert',
    table: 'meta_shadow_cold_stats_v1',
    pk: ['policy_id'],
    columns: ['policy_id', 'archived_samples', 'reward_count', 'reward_sum', 'latest_decision_at', 'updated_at'],
  })
}

export async function releaseArchivedRows(
  db: D1Database,
  source: RetentionArchiveSource,
  cutoffDate: string,
  rows: Record<string, unknown>[],
  artifact: { artifact_id: string; checksum: string },
  projection?: ReplayReleaseProjection,
  ownerContext?: RetentionOwnerContext,
): Promise<number> {
  // G6 single-owner check — SPEC v2 §5: re-read live KV BEFORE entering the delete transaction;
  // abort with `retention_owner_changed`, `retention_d1_owner_retired`, or `retention_pg_owner_not_active`.
  if (ownerContext) {
    await verifyRetentionOwnerBeforeTransaction(db, ownerContext)
  } else {
    assertRetentionHandleAllowedForScope(db, source.sourceDomain)
  }
  const pg = pgExecutorForDatabase(db)
  if (pg) {
    return releaseArchivedRowsPg(pg, source, cutoffDate, rows, artifact)
  }
  const compact = source.sourceDomain === 'learning' && source.datasetId === 's12_replay_trade_outcomes'
    ? await assertReplayReleaseProjection(rows, artifact, projection) : null
  const table = sourceReleaseTable(source.sourceDomain)
  const saved = await db.prepare(`SELECT * FROM ${table} WHERE artifact_id=?`).bind(artifact.artifact_id)
    .first<{ checksum: string; dataset_id: string; row_count: number }>()
  if (saved) {
    if (saved.checksum !== artifact.checksum || saved.dataset_id !== source.datasetId || saved.row_count !== rows.length)
      throw new Error('retention_source_release_identity_conflict')
    if (compact) await assertSavedReplayRelease(db, artifact, compact)
    return saved.row_count // Lost HTTP/OPS acknowledgement; the source transaction already committed.
  }
  const exact = buildExactRetentionDelete(source, rows)
  const derived = compact ? await replayReleaseStatements(db, rows, compact)
    : source.sourceDomain === 'learning' && source.datasetId === 'predictions' ? [predictionColdStatsStatement(db, rows)]
    : source.sourceDomain === 'learning' && source.datasetId === 'meta_shadow_decisions' ? [metaShadowColdStatsStatement(db, rows)]
    : []
  // D1 batch is one transaction. changes() is the preceding top-level DELETE
  // count, excluding trigger writes. CHECK failure rolls back the entire batch.
  // A zero/partial match must never publish an archival release receipt.
  // Released-date floor rises in this same transaction, after the receipt (which reads
  // changes() of the DELETE), so a writer can never recreate a key the DELETE just released.
  const floor: D1PreparedStatement[] = []
  if (source.releasedDateFloor) {
    if (source.sourceDomain === 'learning' && isLearningReleasedFloorDataset(source.datasetId)) {
      floor.push(raiseReleasedDateFloorStatement(db, cutoffDate, { checksum: artifact.checksum, rowCount: rows.length }, source.datasetId))
    } else if (source.sourceDomain === 'market' && isMarketReleasedFloorDataset(source.datasetId)) {
      floor.push(raiseMarketReleasedDateFloorStatement(db, source.datasetId, cutoffDate, { checksum: artifact.checksum, rowCount: rows.length }))
    } else {
      throw new Error('retention_date_floor_dataset_unsupported')
    }
  }
  const result = await db.batch([
    ...derived,
    db.prepare(exact.sql).bind(exact.rowsJson, cutoffDate),
    db.prepare(`INSERT INTO ${table}(artifact_id,checksum,dataset_id,row_count)
      VALUES(?,?,?,CASE WHEN changes()=? THEN ? ELSE -1 END)`)
      .bind(artifact.artifact_id, artifact.checksum, source.datasetId, rows.length, rows.length),
    ...floor,
  ])
  if ((result[derived.length].results ?? []).length !== rows.length)
    throw new Error('retention_source_release_count_mismatch')
  return rows.length
}

// ── Card #798 PR-A + PR-B (SPEC v2 §3 G1/G2 & §7 PR-A/PR-B): PG-native SQL & lock contract ──
const PG_SOURCE_RELEASE_NOW_UTC_EXPR =
  "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

const PG_SOURCE_RELEASE_IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/
const PG_SOURCE_RELEASE_FORBIDDEN_PREDICATE_RE =
  /\bINDEXED\s+BY\b|(?<!legacy_)\browid\b|\+[A-Za-z_][A-Za-z0-9_]*\./i

export const RETENTION_SOURCE_RELEASE_TX_ORDER_PG = [
  'lock_timeout',
  'advisory_xact_lock',
  'table_write_lock',
  'row_lock_for_update',
  'column_by_column_compare',
  'cold_aggregate_stats',
  'atomic_delete_and_receipt',
  'raise_released_date_floor',
] as const

export const RETENTION_SOURCE_RELEASE_LOCK_TIMEOUT_PG_SQL = ({
  pgSql: "SET LOCAL lock_timeout = '5s'",
}).pgSql

export const RETENTION_SOURCE_RELEASE_ADVISORY_LOCK_PG_SQL = ({
  pgSql: "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))",
}).pgSql

export const RETENTION_SOURCE_RELEASE_LEARNING_FLOOR_LOCK_PG_SQL = ({
  pgSql: "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))",
}).pgSql

export const RETENTION_SOURCE_RELEASE_MARKET_FLOOR_LOCK_PG_SQL = ({
  pgSql: "SELECT pg_advisory_xact_lock(hashtextextended('market:retention_released_floor', 0))",
}).pgSql

export const RETENTION_META_SHADOW_COLD_STATS_ROW_LOCK_PG_SQL = ({
  pgSql: `
SELECT legacy_rowid
  FROM learning.meta_shadow_decisions
 WHERE legacy_rowid IN (
   SELECT value::bigint
     FROM jsonb_array_elements_text($1::text::jsonb) AS t(value)
 )
 ORDER BY legacy_rowid ASC
   FOR UPDATE
`.trim(),
}).pgSql

export const META_SHADOW_COLD_STATS_UPSERT_PG_SQL = ({
  pgSql: `
INSERT INTO learning.meta_shadow_cold_stats_v1
  (policy_id, archived_samples, reward_count, reward_sum, latest_decision_at, updated_at)
SELECT policy_id,
       COUNT(*)::bigint AS archived_samples,
       COUNT(counterfactual_reward)::bigint AS reward_count,
       COALESCE(SUM(counterfactual_reward), 0)::double precision AS reward_sum,
       MAX(created_at) AS latest_decision_at,
       ${PG_SOURCE_RELEASE_NOW_UTC_EXPR}
  FROM learning.meta_shadow_decisions
 WHERE legacy_rowid IN (
   SELECT value::bigint
     FROM jsonb_array_elements_text($1::text::jsonb) AS t(value)
 )
 GROUP BY policy_id
 ORDER BY policy_id ASC
ON CONFLICT (policy_id) DO UPDATE SET
  archived_samples = meta_shadow_cold_stats_v1.archived_samples + EXCLUDED.archived_samples,
  reward_count = meta_shadow_cold_stats_v1.reward_count + EXCLUDED.reward_count,
  reward_sum = meta_shadow_cold_stats_v1.reward_sum + EXCLUDED.reward_sum,
  latest_decision_at = CASE
    WHEN meta_shadow_cold_stats_v1.latest_decision_at IS NULL THEN EXCLUDED.latest_decision_at
    WHEN EXCLUDED.latest_decision_at IS NULL THEN meta_shadow_cold_stats_v1.latest_decision_at
    WHEN EXCLUDED.latest_decision_at > meta_shadow_cold_stats_v1.latest_decision_at THEN EXCLUDED.latest_decision_at
    ELSE meta_shadow_cold_stats_v1.latest_decision_at
  END,
  updated_at = ${PG_SOURCE_RELEASE_NOW_UTC_EXPR}
`.trim(),
}).pgSql

export interface PgRetentionSourceReleaseOptions {
  pgKeyColumn?: 'id' | 'legacy_rowid'
  pgDateExpression?: string
  pgEligibilitySql?: string
  pgColdStatsSql?: string
}

export interface PgRetentionSourceReleasePlan {
  txOrder: readonly string[]
  lockTimeoutSql: string
  advisoryLockSql: string
  advisoryLockParams: [string, string]
  selectReceiptSql: string
  tableLockSql: string | null
  rowLockSql: string
  verifySql: string
  coldStatsSql: string | null
  coldStatsRowidsJson: string | null
  atomicDeleteAndReceiptSql: string
  rowsJson: string
  floorLockSql: string | null
  floorGuardShareSql: string | null
  raiseFloorSql: string | null
}

function pgReleaseIdent(value: string): string {
  if (!PG_SOURCE_RELEASE_IDENT_RE.test(value)) throw new Error('retention_source_release_identifier_invalid')
  return `"${value}"`
}

function validateAndCollectPgReleaseBatch(
  source: RetentionArchiveSource,
  rows: Record<string, unknown>[],
  opts?: PgRetentionSourceReleaseOptions,
): {
  domain: string
  releaseTable: string
  deleteTable: string
  keyCol: 'id' | 'legacy_rowid'
  columns: string[]
  pgDateExpr: string
  pgEligibility: string
  rowsJson: string
  rowidsJson: string
} {
  const releaseTable = sourceReleaseTable(source.sourceDomain)
  const domain = source.sourceDomain
  if (!source.deleteTable || source.deleteKeyColumn !== 'rowid' || !rows.length || rows.length > 250) {
    throw new Error('retention_exact_delete_contract_invalid')
  }
  const deleteTable = source.deleteTable
  pgReleaseIdent(deleteTable)
  // Reuse PR #927's single canonical key-column table (no duplicate map).
  const keyCol = opts?.pgKeyColumn ?? PG_RETENTION_KEY_COLUMN_BY_TABLE[deleteTable]
  if (keyCol !== 'id' && keyCol !== 'legacy_rowid') {
    throw new Error('retention_pg_key_column_invalid')
  }
  const columns = Object.keys(rows[0]).filter((key) => key !== '__cursor_key' && key !== '__archive_date').sort()
  if (!columns.length) throw new Error('retention_exact_delete_empty_columns')
  for (const col of columns) pgReleaseIdent(col)

  const keys = new Set<number>()
  const rowids: number[] = []
  for (const row of rows) {
    if (!Number.isSafeInteger(row.__cursor_key) || keys.has(row.__cursor_key as number)) {
      throw new Error('retention_exact_delete_row_identity_invalid')
    }
    const keyNum = row.__cursor_key as number
    keys.add(keyNum)
    rowids.push(keyNum)
    if (typeof row.__archive_date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(row.__archive_date)) {
      throw new Error('retention_exact_delete_date_invalid')
    }
    const currentColumns = Object.keys(row).filter((key) => key !== '__cursor_key' && key !== '__archive_date').sort()
    if (JSON.stringify(columns) !== JSON.stringify(currentColumns)) {
      throw new Error('retention_exact_delete_schema_changed')
    }
    for (const key of columns) {
      const value = row[key]
      if (
        !(
          value === null
          || typeof value === 'string'
          || (typeof value === 'number' && Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value)))
        )
      ) {
        throw new Error('retention_exact_delete_value_unsupported')
      }
    }
  }

  const pgDateExpr = opts?.pgDateExpression ?? qualifySimplePgTableRef(source.dateExpression, deleteTable, domain)
  if (PG_SOURCE_RELEASE_FORBIDDEN_PREDICATE_RE.test(pgDateExpr)) {
    throw new Error('retention_pg_condition_invalid')
  }
  // Reuse PR #927's canonical eligibility resolver (handles all active & paused subquery predicates).
  const pgEligibility = resolvePgEligibilityPredicate(
    source,
    domain,
    deleteTable,
    opts?.pgEligibilitySql,
    source.eligibilitySql,
    'eligibility',
  )

  const rowsJson = JSON.stringify(rows)
  if (new TextEncoder().encode(rowsJson).length > 1_900_000) {
    throw new Error('retention_exact_delete_binding_too_large')
  }
  return {
    domain,
    releaseTable,
    deleteTable,
    keyCol,
    columns,
    pgDateExpr,
    pgEligibility,
    rowsJson,
    rowidsJson: JSON.stringify(rowids),
  }
}

export function buildSelectSourceReleaseReceiptPg(domain: string): string {
  const releaseTable = sourceReleaseTable(domain)
  return ({
    pgSql: `SELECT artifact_id, checksum, dataset_id, row_count, released_at FROM ${domain}.${releaseTable} WHERE artifact_id = $1`,
  }).pgSql
}

export function buildRetentionSourceReleaseTableLockPg(domain: string, deleteTable: string): string {
  sourceReleaseTable(domain)
  return ({
    pgSql: `LOCK TABLE ${domain}.${pgReleaseIdent(deleteTable)} IN SHARE ROW EXCLUSIVE MODE`,
  }).pgSql
}

export function buildRetentionSourceReleaseRowLockPg(
  domain: string,
  deleteTable: string,
  keyCol: 'id' | 'legacy_rowid',
): string {
  sourceReleaseTable(domain)
  if (keyCol !== 'id' && keyCol !== 'legacy_rowid') throw new Error('retention_pg_key_column_invalid')
  const keyIdent = pgReleaseIdent(keyCol)
  const qualifiedTable = `${domain}.${pgReleaseIdent(deleteTable)}`
  return ({
    pgSql: `SELECT ${keyIdent} FROM ${qualifiedTable} WHERE ${keyIdent} IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY ${keyIdent} ASC FOR UPDATE`,
  }).pgSql
}

export function buildRetentionSourceReleaseVerifyPg(
  source: RetentionArchiveSource,
  rows: Record<string, unknown>[],
  opts?: PgRetentionSourceReleaseOptions,
): { sql: string; rowsJson: string } {
  const ctx = validateAndCollectPgReleaseBatch(source, rows, opts)
  const qualifiedTable = `${ctx.domain}.${pgReleaseIdent(ctx.deleteTable)}`
  const keyIdent = pgReleaseIdent(ctx.keyCol)
  const matches = ctx.columns
    .map(
      (column) =>
        `COALESCE(to_jsonb(${qualifiedTable}.${pgReleaseIdent(column)}), 'null'::jsonb) IS NOT DISTINCT FROM COALESCE(expected.value -> '${column}', 'null'::jsonb)`,
    )
    .join(' AND ')
  const sql = ({
    pgSql: `WITH expected AS MATERIALIZED (
  SELECT j.value
    FROM jsonb_array_elements($1::text::jsonb) AS j(value)
),
matched AS MATERIALIZED (
  SELECT ${qualifiedTable}.${keyIdent} AS row_key
    FROM ${qualifiedTable}
    JOIN expected
      ON ${qualifiedTable}.${keyIdent} = (expected.value ->> '__cursor_key')::bigint
   WHERE ${matches}
     AND ${ctx.pgDateExpr} < $2
     AND (${ctx.pgEligibility})
)
SELECT (SELECT COUNT(*)::bigint FROM expected) AS expected_count,
       (SELECT COUNT(*)::bigint FROM matched) AS matched_count`,
  }).pgSql
  return { sql, rowsJson: ctx.rowsJson }
}

export function buildAtomicDeleteAndReleaseReceiptPg(
  source: RetentionArchiveSource,
  rows: Record<string, unknown>[],
  opts?: PgRetentionSourceReleaseOptions,
): {
  sql: string
  rowsJson: string
  lockTimeoutSql: string
  advisoryLockSql: string
  rowLockSql: string
  lockParams: [string, string]
} {
  const ctx = validateAndCollectPgReleaseBatch(source, rows, opts)
  const qualifiedTable = `${ctx.domain}.${pgReleaseIdent(ctx.deleteTable)}`
  const qualifiedReleaseTable = `${ctx.domain}.${ctx.releaseTable}`
  const keyIdent = pgReleaseIdent(ctx.keyCol)
  const matches = ctx.columns
    .map(
      (column) =>
        `COALESCE(to_jsonb(${qualifiedTable}.${pgReleaseIdent(column)}), 'null'::jsonb) IS NOT DISTINCT FROM COALESCE(expected.value -> '${column}', 'null'::jsonb)`,
    )
    .join(' AND ')
  const rowLockSql = buildRetentionSourceReleaseRowLockPg(ctx.domain, ctx.deleteTable, ctx.keyCol)
  const sql = ({
    pgSql: `WITH expected AS MATERIALIZED (
  SELECT j.value
    FROM jsonb_array_elements($1::text::jsonb) AS j(value)
),
matched AS MATERIALIZED (
  SELECT ${qualifiedTable}.${keyIdent} AS row_key
    FROM ${qualifiedTable}
    JOIN expected
      ON ${qualifiedTable}.${keyIdent} = (expected.value ->> '__cursor_key')::bigint
   WHERE ${matches}
     AND ${ctx.pgDateExpr} < $2
     AND (${ctx.pgEligibility})
),
del AS (
  DELETE FROM __PG_DELETE_TARGET__
   WHERE ${keyIdent} IN (SELECT row_key FROM matched)
     AND (SELECT COUNT(*) FROM matched) = (SELECT COUNT(*) FROM expected)
  RETURNING 1
)
INSERT INTO __PG_RELEASE_TARGET__ (artifact_id, checksum, dataset_id, row_count)
SELECT $3,
       $4,
       $5,
       CASE WHEN (SELECT COUNT(*) FROM del) = $6::bigint THEN $6::bigint ELSE -1 END
RETURNING artifact_id, checksum, dataset_id, row_count, released_at`,
  }).pgSql
    .replace('__PG_DELETE_TARGET__', qualifiedTable)
    .replace('__PG_RELEASE_TARGET__', qualifiedReleaseTable)
  return {
    sql,
    rowsJson: ctx.rowsJson,
    lockTimeoutSql: RETENTION_SOURCE_RELEASE_LOCK_TIMEOUT_PG_SQL,
    advisoryLockSql: RETENTION_SOURCE_RELEASE_ADVISORY_LOCK_PG_SQL,
    rowLockSql,
    lockParams: [ctx.domain, ctx.deleteTable],
  }
}

export function buildRetentionSourceReleaseFloorGuardSharePg(domain: 'learning' | 'market'): string {
  const releaseTable = sourceReleaseTable(domain)
  return ({
    pgSql: `SELECT artifact_id FROM ${domain}.${releaseTable} WHERE dataset_id = $1 AND artifact_id >= $2 ORDER BY artifact_id ASC FOR SHARE`,
  }).pgSql
}

export function buildRetentionSourceReleaseRaiseFloorPg(domain: 'learning' | 'market'): string {
  const releaseTable = sourceReleaseTable(domain)
  return ({
    pgSql: `INSERT INTO __PG_FLOOR_TARGET__ (artifact_id, checksum, dataset_id, row_count)
SELECT $1, $2, $3, $4
 WHERE NOT EXISTS (
   SELECT 1
     FROM ${domain}.${releaseTable}
    WHERE dataset_id = $5
      AND artifact_id >= $6
 )`,
  }).pgSql.replace('__PG_FLOOR_TARGET__', `${domain}.${releaseTable}`)
}

export function buildRetentionSourceReleasePlanPg(
  source: RetentionArchiveSource,
  rows: Record<string, unknown>[],
  opts?: PgRetentionSourceReleaseOptions,
): PgRetentionSourceReleasePlan {
  const ctx = validateAndCollectPgReleaseBatch(source, rows, opts)
  const selectReceiptSql = buildSelectSourceReleaseReceiptPg(ctx.domain)
  const verify = buildRetentionSourceReleaseVerifyPg(source, rows, opts)
  const atomic = buildAtomicDeleteAndReleaseReceiptPg(source, rows, opts)

  let coldStatsSql: string | null = null
  let coldStatsRowidsJson: string | null = null
  if (ctx.domain === 'learning' && source.datasetId === 'meta_shadow_decisions') {
    coldStatsSql = META_SHADOW_COLD_STATS_UPSERT_PG_SQL
    coldStatsRowidsJson = ctx.rowidsJson
  } else if (ctx.domain === 'learning' && source.datasetId === 'predictions') {
    const sql = opts?.pgColdStatsSql
    if (!sql || !sql.includes('INSERT INTO learning.prediction_cold_stats_v1') || !sql.includes('$1'))
      throw new Error('retention_source_release_cold_stats_required:predictions')
    coldStatsSql = sql
    coldStatsRowidsJson = ctx.rowidsJson
  } else if (ctx.domain === 'learning' && source.datasetId === 's12_replay_trade_outcomes') {
    throw new Error('retention_source_release_pg_projection_missing:s12_replay_trade_outcomes')
  }

  let floorLockSql: string | null = null
  let floorGuardShareSql: string | null = null
  let raiseFloorSql: string | null = null
  if (source.releasedDateFloor) {
    if (ctx.domain === 'learning' && isLearningReleasedFloorDataset(source.datasetId)) {
      floorLockSql = RETENTION_SOURCE_RELEASE_LEARNING_FLOOR_LOCK_PG_SQL
      floorGuardShareSql = buildRetentionSourceReleaseFloorGuardSharePg('learning')
      raiseFloorSql = buildRetentionSourceReleaseRaiseFloorPg('learning')
    } else if (ctx.domain === 'market' && isMarketReleasedFloorDataset(source.datasetId)) {
      floorLockSql = RETENTION_SOURCE_RELEASE_MARKET_FLOOR_LOCK_PG_SQL
      floorGuardShareSql = buildRetentionSourceReleaseFloorGuardSharePg('market')
      raiseFloorSql = buildRetentionSourceReleaseRaiseFloorPg('market')
    } else {
      throw new Error('retention_date_floor_dataset_unsupported')
    }
  }

  return {
    txOrder: RETENTION_SOURCE_RELEASE_TX_ORDER_PG,
    lockTimeoutSql: atomic.lockTimeoutSql,
    advisoryLockSql: atomic.advisoryLockSql,
    advisoryLockParams: atomic.lockParams,
    selectReceiptSql,
    tableLockSql: source.releasedDateFloor
      ? buildRetentionSourceReleaseTableLockPg(ctx.domain, ctx.deleteTable)
      : null,
    rowLockSql: atomic.rowLockSql,
    verifySql: verify.sql,
    coldStatsSql,
    coldStatsRowidsJson,
    atomicDeleteAndReceiptSql: atomic.sql,
    rowsJson: atomic.rowsJson,
    floorLockSql,
    floorGuardShareSql,
    raiseFloorSql,
  }
}

async function releaseArchivedRowsPg(
  pg: NonNullable<ReturnType<typeof pgExecutorForDatabase>>,
  source: RetentionArchiveSource,
  cutoffDate: string,
  rows: Record<string, unknown>[],
  artifact: { artifact_id: string; checksum: string },
): Promise<number> {
  // PG mode: execute the PR-A fixed-order atomic PG transaction directly (markRowImageStatement OFF!).
  const plan = buildRetentionSourceReleasePlanPg(source, rows, {
    ...(source.sourceDomain === 'learning' && source.datasetId === 'predictions'
      ? { pgColdStatsSql: PREDICTION_COLD_STATS_UPSERT_PG_SQL }
      : {}),
  })
  if (typeof pg.transaction !== 'function') {
    throw new Error('retention_source_release_pg_transaction_unavailable')
  }
  return pg.transaction(async (tx) => {
    await tx.execute(plan.lockTimeoutSql, [])
    await tx.query(plan.advisoryLockSql, plan.advisoryLockParams)
    const existingRes = await tx.query<{ checksum: string; dataset_id: string; row_count: number }>(
      plan.selectReceiptSql,
      [artifact.artifact_id],
    )
    const saved = existingRes.rows[0] ?? null
    if (saved) {
      if (
        saved.checksum !== artifact.checksum
        || saved.dataset_id !== source.datasetId
        || Number(saved.row_count) !== rows.length
      ) {
        throw new Error('retention_source_release_identity_conflict')
      }
      return Number(saved.row_count)
    }
    if (plan.tableLockSql) {
      await tx.execute(plan.tableLockSql, [])
    }
    await tx.query(plan.rowLockSql, [plan.rowsJson])
    const verifyRes = await tx.query<{ expected_count: number; matched_count: number }>(
      plan.verifySql,
      [plan.rowsJson, cutoffDate],
    )
    const verifyRow = verifyRes.rows[0]
    if (
      !verifyRow
      || Number(verifyRow.expected_count) !== rows.length
      || Number(verifyRow.matched_count) !== rows.length
    ) {
      throw new Error('retention_source_release_count_mismatch')
    }
    if (plan.coldStatsSql && plan.coldStatsRowidsJson) {
      await tx.execute(plan.coldStatsSql, [plan.coldStatsRowidsJson])
    }
    const delRes = await tx.execute(plan.atomicDeleteAndReceiptSql, [
      plan.rowsJson,
      cutoffDate,
      artifact.artifact_id,
      artifact.checksum,
      source.datasetId,
      rows.length,
    ])
    const receiptRow = delRes.rows?.[0] as { row_count?: number } | undefined
    if (!receiptRow || Number(receiptRow.row_count) !== rows.length) {
      throw new Error('retention_source_release_count_mismatch')
    }
    if (plan.floorLockSql && plan.floorGuardShareSql && plan.raiseFloorSql) {
      if (!/^\d{4}-\d{2}-\d{2}$/.test(cutoffDate)) {
        throw new Error('retention_date_floor_invalid')
      }
      const markerDataset = releasedFloorMarkerDataset(source.datasetId)
      const markerId = releasedFloorMarkerPrefix(source.datasetId) + cutoffDate
      await tx.query(plan.floorLockSql, [])
      await tx.query(plan.floorGuardShareSql, [markerDataset, markerId])
      await tx.execute(plan.raiseFloorSql, [
        markerId,
        artifact.checksum,
        markerDataset,
        rows.length,
        markerDataset,
        markerId,
      ])
    }
    return rows.length
  })
}
