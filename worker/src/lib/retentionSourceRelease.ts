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
 * learning transaction before the exact DELETE, preserving exact lifetime counts/means
 * verified by d1RetentionBatchPr1.test.ts.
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

// ── Card #798 PR-A (SPEC v2 §3 G1 & §7 PR-A): PG-native SQL & lock contract (additive; D1 untouched) ──
//
// Fixed single-transaction execution order on PostgreSQL 16 (READ COMMITTED):
//   1. `RETENTION_SOURCE_RELEASE_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
//   2. `RETENTION_SOURCE_RELEASE_ADVISORY_LOCK_PG_SQL` (`retention_exact_delete:<domain>:<table>`,
//      aligned byte-for-byte with PR #927 `retentionExactRows.ts` & PR #937 `retentionPredictionColdStats.ts`)
//      (Idempotency check via `buildSelectSourceReleaseReceiptPg(domain)` runs before write steps.)
//   2b. `buildRetentionSourceReleaseTableLockPg` (released-date-floor tables only): blocks every other writer of the
//       table until commit. A writer's released-date trigger reads the floor before this transaction commits, so
//       without it a waiting writer re-creates a key this transaction just archived and deleted.
//   3. `buildRetentionSourceReleaseRowLockPg` (`ORDER BY "<key>" ASC FOR UPDATE`)
//   4. `buildRetentionSourceReleaseVerifyPg` (column-by-column `IS NOT DISTINCT FROM` compare against archived payload)
//   5. Cold aggregate stats rollup (`META_SHADOW_COLD_STATS_UPSERT_PG_SQL` for `meta_shadow_decisions`; the caller
//      supplies `pgColdStatsSql` for `predictions`). Datasets whose rollup is missing are refused, never deleted.
//   6. `buildAtomicDeleteAndReleaseReceiptPg`: atomic DELETE + release receipt in ONE statement:
//      `WITH expected ..., matched ..., del AS (DELETE ... RETURNING 1) INSERT INTO <domain>.<domain>_retention_releases_v1 (...)
//       SELECT $3, $4, $5, CASE WHEN (SELECT COUNT(*) FROM del) = $6::bigint THEN $6::bigint ELSE -1 END RETURNING ...`
//      When deleted row count != $6, the table's `CHECK (row_count > 0 AND row_count <= 250)` aborts and rolls back
//      the ENTIRE transaction (matching D1's atomic batch rollback on `changes()` mismatch).
//   7. Raise `released_before_date` floor LAST in the same transaction (`buildRetentionSourceReleaseRaiseFloorPg`,
//      aligned byte-for-byte with PR #951 `learningReleasedDateFloor.ts` lock & SQL contract).

const PG_SOURCE_RELEASE_NOW_UTC_EXPR =
  "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

const PG_SOURCE_RELEASE_IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/
const PG_SOURCE_RELEASE_NON_TRIVIAL_D1_PREDICATE_RE =
  /\b(?:SELECT|EXISTS|FROM|JOIN|WITH|INDEXED\s+BY)\b|(?<!legacy_)\browid\b|\+[A-Za-z_][A-Za-z0-9_]*\./i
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

export const RETENTION_SOURCE_RELEASE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

// Aligned byte-for-byte with PR #927 `RETENTION_EXACT_DELETE_ADVISORY_LOCK_PG_SQL`
// and PR #937 `RETENTION_PREDICTION_COLD_STATS_ADVISORY_LOCK_PG_SQL`.
export const RETENTION_SOURCE_RELEASE_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))"

// Aligned byte-for-byte with PR #951 `LEARNING_RELEASED_FLOOR_LOCK_PG_SQL` / `MARKET_RELEASED_FLOOR_LOCK_PG_SQL`.
export const RETENTION_SOURCE_RELEASE_LEARNING_FLOOR_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))"

export const RETENTION_SOURCE_RELEASE_MARKET_FLOOR_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('market:retention_released_floor', 0))"

// Standalone row-level lock for `meta_shadow_decisions` before cold rollup (aligned with PR #937).
export const RETENTION_META_SHADOW_COLD_STATS_ROW_LOCK_PG_SQL = `
SELECT legacy_rowid
  FROM learning.meta_shadow_decisions
 WHERE legacy_rowid IN (
   SELECT value::bigint
     FROM jsonb_array_elements_text($1::text::jsonb) AS t(value)
 )
 ORDER BY legacy_rowid ASC
   FOR UPDATE
`.trim()

// G1 Statement 1 (`learning:write:8cc713cc4e183ac9`): PG-native `meta_shadow_cold_stats_v1` rollup.
// `ORDER BY policy_id ASC` enforces deterministic PK lock order on `ON CONFLICT (policy_id) DO UPDATE`.
export const META_SHADOW_COLD_STATS_UPSERT_PG_SQL = `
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
`.trim()

// Exact PG row-key column (`id` vs `legacy_rowid`) for the 43 PG retention-eligible tables
// (aligned with `scan_domain_writers.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN`, excluding
// `execution.broker_execution_*` which are skipped in PG mode / owned exclusively by `sv_gateway`
// per Card #1011 & W4, and excluding archive-only `research.strategy_mining_runs` per Card #655 HC-15).
const PG_SOURCE_RELEASE_KEY_COL_BY_TABLE: Readonly<Record<string, 'id' | 'legacy_rowid'>> = {
  // market (14)
  stock_prices: 'id',
  technical_indicators: 'id',
  chip_data: 'id',
  margin_data: 'id',
  sector_flow: 'id',
  sector_flow_stocks: 'id',
  stock_theme_features: 'id',
  theme_signals: 'id',
  canonical_broker_rank_daily: 'legacy_rowid',
  canonical_fundamental_features: 'legacy_rowid',
  canonical_futures_daily: 'legacy_rowid',
  canonical_institutional_amount_daily: 'legacy_rowid',
  canonical_regime_context_daily: 'legacy_rowid',
  market_trading_sessions: 'legacy_rowid',
  // learning (16)
  predictions: 'id',
  s12_replay_trade_outcomes: 'id',
  s12_structure_snapshots: 'id',
  canonical_selection_labels_v4: 'legacy_rowid',
  canonical_selection_outcomes_v1: 'legacy_rowid',
  dataset_snapshots: 'legacy_rowid',
  meta_shadow_decisions: 'legacy_rowid',
  persona_opinions: 'legacy_rowid',
  pit_factor_shadow_daily_v1: 'legacy_rowid',
  price_horizon_label_rejections_v1: 'legacy_rowid',
  price_horizon_labels_v1: 'legacy_rowid',
  price_horizon_labels_v2: 'legacy_rowid',
  selection_reference_snapshots_v1: 'legacy_rowid',
  strategy_candidate_contexts: 'legacy_rowid',
  strategy_decision_log: 'legacy_rowid',
  strategy_label_matrix_v4: 'legacy_rowid',
  // ops (2)
  screener_funnel_items: 'id',
  price_horizon_projection_runs: 'legacy_rowid',
  // paper (6)
  exit_shadow_log: 'id',
  paper_decision_attribution: 'id',
  paper_execution_events: 'id',
  pending_buy_filter_audit: 'id',
  pending_buy_items: 'id',
  pending_buy_runs: 'id',
  // research (5)
  backtest_results: 'id',
  monte_carlo_results: 'id',
  pbo_results: 'id',
  analysis_runs: 'legacy_rowid',
  pbo_attempt_receipts: 'legacy_rowid',
}

// Explicit static `FOR UPDATE` row-lock SQL per retention-eligible `(domain, table)` pair (43 tables).
// Every statement is a complete static SQL literal (no dynamic table-name interpolation) so the W4
// least-privilege grant generator (`build_w4_grants.py`) statically grants `UPDATE` on each table
// without loosening schema-wide grants. `execution.broker_execution_*`, `research.strategy_mining_runs`,
// and `core.*` are intentionally excluded (fail-closed).
export const PG_SOURCE_RELEASE_ROW_LOCK_SQL_BY_TARGET: Readonly<Record<string, string>> = {
  // market (14)
  'market.stock_prices':
    `SELECT "id" FROM market."stock_prices" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'market.technical_indicators':
    `SELECT "id" FROM market."technical_indicators" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'market.chip_data':
    `SELECT "id" FROM market."chip_data" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'market.margin_data':
    `SELECT "id" FROM market."margin_data" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'market.sector_flow':
    `SELECT "id" FROM market."sector_flow" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'market.sector_flow_stocks':
    `SELECT "id" FROM market."sector_flow_stocks" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'market.stock_theme_features':
    `SELECT "id" FROM market."stock_theme_features" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'market.theme_signals':
    `SELECT "id" FROM market."theme_signals" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'market.canonical_broker_rank_daily':
    `SELECT "legacy_rowid" FROM market."canonical_broker_rank_daily" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'market.canonical_fundamental_features':
    `SELECT "legacy_rowid" FROM market."canonical_fundamental_features" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'market.canonical_futures_daily':
    `SELECT "legacy_rowid" FROM market."canonical_futures_daily" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'market.canonical_institutional_amount_daily':
    `SELECT "legacy_rowid" FROM market."canonical_institutional_amount_daily" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'market.canonical_regime_context_daily':
    `SELECT "legacy_rowid" FROM market."canonical_regime_context_daily" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'market.market_trading_sessions':
    `SELECT "legacy_rowid" FROM market."market_trading_sessions" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  // learning (16)
  'learning.predictions':
    `SELECT "id" FROM learning."predictions" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'learning.s12_replay_trade_outcomes':
    `SELECT "id" FROM learning."s12_replay_trade_outcomes" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'learning.s12_structure_snapshots':
    `SELECT "id" FROM learning."s12_structure_snapshots" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'learning.canonical_selection_labels_v4':
    `SELECT "legacy_rowid" FROM learning."canonical_selection_labels_v4" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.canonical_selection_outcomes_v1':
    `SELECT "legacy_rowid" FROM learning."canonical_selection_outcomes_v1" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.dataset_snapshots':
    `SELECT "legacy_rowid" FROM learning."dataset_snapshots" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.meta_shadow_decisions':
    `SELECT "legacy_rowid" FROM learning."meta_shadow_decisions" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.persona_opinions':
    `SELECT "legacy_rowid" FROM learning."persona_opinions" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.pit_factor_shadow_daily_v1':
    `SELECT "legacy_rowid" FROM learning."pit_factor_shadow_daily_v1" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.price_horizon_label_rejections_v1':
    `SELECT "legacy_rowid" FROM learning."price_horizon_label_rejections_v1" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.price_horizon_labels_v1':
    `SELECT "legacy_rowid" FROM learning."price_horizon_labels_v1" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.price_horizon_labels_v2':
    `SELECT "legacy_rowid" FROM learning."price_horizon_labels_v2" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.selection_reference_snapshots_v1':
    `SELECT "legacy_rowid" FROM learning."selection_reference_snapshots_v1" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.strategy_candidate_contexts':
    `SELECT "legacy_rowid" FROM learning."strategy_candidate_contexts" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.strategy_decision_log':
    `SELECT "legacy_rowid" FROM learning."strategy_decision_log" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'learning.strategy_label_matrix_v4':
    `SELECT "legacy_rowid" FROM learning."strategy_label_matrix_v4" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  // ops (2)
  'ops.screener_funnel_items':
    `SELECT "id" FROM ops."screener_funnel_items" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'ops.price_horizon_projection_runs':
    `SELECT "legacy_rowid" FROM ops."price_horizon_projection_runs" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  // paper (6)
  'paper.exit_shadow_log':
    `SELECT "id" FROM paper."exit_shadow_log" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'paper.paper_decision_attribution':
    `SELECT "id" FROM paper."paper_decision_attribution" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'paper.paper_execution_events':
    `SELECT "id" FROM paper."paper_execution_events" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'paper.pending_buy_filter_audit':
    `SELECT "id" FROM paper."pending_buy_filter_audit" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'paper.pending_buy_items':
    `SELECT "id" FROM paper."pending_buy_items" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'paper.pending_buy_runs':
    `SELECT "id" FROM paper."pending_buy_runs" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  // research (5)
  'research.backtest_results':
    `SELECT "id" FROM research."backtest_results" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'research.monte_carlo_results':
    `SELECT "id" FROM research."monte_carlo_results" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'research.pbo_results':
    `SELECT "id" FROM research."pbo_results" WHERE "id" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "id" ASC FOR UPDATE`,
  'research.analysis_runs':
    `SELECT "legacy_rowid" FROM research."analysis_runs" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
  'research.pbo_attempt_receipts':
    `SELECT "legacy_rowid" FROM research."pbo_attempt_receipts" WHERE "legacy_rowid" IN (SELECT (j.value ->> '__cursor_key')::bigint FROM jsonb_array_elements($1::text::jsonb) AS j(value)) ORDER BY "legacy_rowid" ASC FOR UPDATE`,
}

// Explicit static `LOCK TABLE` SQL for the 10 released-date-floor tables (2 learning + 8 market).
export const PG_SOURCE_RELEASE_TABLE_LOCK_SQL_BY_TARGET: Readonly<Record<string, string>> = {
  'learning.strategy_decision_log':
    'LOCK TABLE learning.strategy_decision_log IN SHARE ROW EXCLUSIVE MODE',
  'learning.price_horizon_labels_v2':
    'LOCK TABLE learning.price_horizon_labels_v2 IN SHARE ROW EXCLUSIVE MODE',
  'market.canonical_broker_rank_daily':
    'LOCK TABLE market.canonical_broker_rank_daily IN SHARE ROW EXCLUSIVE MODE',
  'market.stock_theme_features':
    'LOCK TABLE market.stock_theme_features IN SHARE ROW EXCLUSIVE MODE',
  'market.theme_signals':
    'LOCK TABLE market.theme_signals IN SHARE ROW EXCLUSIVE MODE',
  'market.sector_flow':
    'LOCK TABLE market.sector_flow IN SHARE ROW EXCLUSIVE MODE',
  'market.sector_flow_stocks':
    'LOCK TABLE market.sector_flow_stocks IN SHARE ROW EXCLUSIVE MODE',
  'market.canonical_regime_context_daily':
    'LOCK TABLE market.canonical_regime_context_daily IN SHARE ROW EXCLUSIVE MODE',
  'market.canonical_institutional_amount_daily':
    'LOCK TABLE market.canonical_institutional_amount_daily IN SHARE ROW EXCLUSIVE MODE',
  'market.canonical_futures_daily':
    'LOCK TABLE market.canonical_futures_daily IN SHARE ROW EXCLUSIVE MODE',
}

// Explicit static `FOR SHARE` floor-guard SQL for the 2 released-date-floor domains (`learning`, `market`).
export const PG_SOURCE_RELEASE_FLOOR_GUARD_SHARE_SQL_BY_DOMAIN: Readonly<Record<'learning' | 'market', string>> = {
  learning:
    'SELECT artifact_id FROM learning.learning_retention_releases_v1 WHERE dataset_id = $1 AND artifact_id >= $2 ORDER BY artifact_id ASC FOR SHARE',
  market:
    'SELECT artifact_id FROM market.market_retention_releases_v1 WHERE dataset_id = $1 AND artifact_id >= $2 ORDER BY artifact_id ASC FOR SHARE',
}

export interface PgRetentionSourceReleaseOptions {
  /** PG row-key column replacing SQLite `rowid` (`id` for rowid-alias tables, `legacy_rowid` otherwise). */
  pgKeyColumn?: 'id' | 'legacy_rowid'
  /** Optional PG-qualified date expression override. */
  pgDateExpression?: string
  /** Optional PG-qualified eligibility predicate override. */
  pgEligibilitySql?: string
  /** `predictions` only: PG rollup into `learning.prediction_cold_stats_v1` ($1 = row-key JSON array). */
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

function qualifyPgSimpleTableRef(expr: string, tableName: string, domain: string): string {
  const qualified = `${domain}.${pgReleaseIdent(tableName)}`
  const quoted = pgReleaseIdent(tableName)
  return expr
    .replace(new RegExp(`(?<![A-Za-z0-9_.])"${tableName}"\\.`, 'g'), `${qualified}.`)
    .replace(new RegExp(`(?<![A-Za-z0-9_.])${tableName}\\.`, 'g'), `${qualified}.`)
    .replace(new RegExp(`^${tableName}$`), qualified)
    .replace(new RegExp(`^${quoted}$`), qualified)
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
  const targetKey = `${domain}.${deleteTable}`
  if (!Object.prototype.hasOwnProperty.call(PG_SOURCE_RELEASE_ROW_LOCK_SQL_BY_TARGET, targetKey)) {
    throw new Error(`retention_source_release_table_not_allowlisted:${targetKey}`)
  }
  const expectedKeyCol = PG_SOURCE_RELEASE_KEY_COL_BY_TABLE[deleteTable]
  const keyCol = opts?.pgKeyColumn ?? expectedKeyCol
  if ((keyCol !== 'id' && keyCol !== 'legacy_rowid') || keyCol !== expectedKeyCol) {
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

  const pgDateExpr = opts?.pgDateExpression ?? qualifyPgSimpleTableRef(source.dateExpression, deleteTable, domain)
  if (PG_SOURCE_RELEASE_FORBIDDEN_PREDICATE_RE.test(pgDateExpr)) {
    throw new Error('retention_pg_condition_invalid')
  }

  let pgEligibility: string
  if (opts?.pgEligibilitySql !== undefined) {
    if (PG_SOURCE_RELEASE_FORBIDDEN_PREDICATE_RE.test(opts.pgEligibilitySql)) {
      throw new Error('retention_pg_condition_invalid')
    }
    pgEligibility = opts.pgEligibilitySql
  } else {
    if (PG_SOURCE_RELEASE_NON_TRIVIAL_D1_PREDICATE_RE.test(source.eligibilitySql)) {
      throw new Error('retention_pg_condition_required')
    }
    pgEligibility = qualifyPgSimpleTableRef(source.eligibilitySql, deleteTable, domain)
  }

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

// G1 Statement 2 (`multi_domain:read:e13ea336a0d9a300`): explicit 5-column receipt read (never `SELECT *` -> no `legacy_rowid` leak).
export function buildSelectSourceReleaseReceiptPg(domain: string): string {
  const releaseTable = sourceReleaseTable(domain)
  return `SELECT artifact_id, checksum, dataset_id, row_count, released_at FROM ${domain}.${releaseTable} WHERE artifact_id = $1`
}

// Step 2b: SHARE ROW EXCLUSIVE conflicts with every INSERT/UPDATE/DELETE but not with reads. It needs no
// cooperation from writers that take another advisory lock, or none (theme_signals, stock_theme_features).
export function buildRetentionSourceReleaseTableLockPg(domain: string, deleteTable: string): string {
  sourceReleaseTable(domain)
  const targetKey = `${domain}.${deleteTable}`
  if (!Object.prototype.hasOwnProperty.call(PG_SOURCE_RELEASE_TABLE_LOCK_SQL_BY_TARGET, targetKey)) {
    throw new Error(`retention_source_release_table_lock_not_allowlisted:${targetKey}`)
  }
  return PG_SOURCE_RELEASE_TABLE_LOCK_SQL_BY_TARGET[targetKey]
}

// Step 3: ascending `<key>` row-level `FOR UPDATE` lock via explicit fixed allowlist (no dynamic table interpolation).
export function buildRetentionSourceReleaseRowLockPg(
  domain: string,
  deleteTable: string,
  keyCol: 'id' | 'legacy_rowid',
): string {
  sourceReleaseTable(domain)
  if (keyCol !== 'id' && keyCol !== 'legacy_rowid') throw new Error('retention_pg_key_column_invalid')
  const targetKey = `${domain}.${deleteTable}`
  if (!Object.prototype.hasOwnProperty.call(PG_SOURCE_RELEASE_ROW_LOCK_SQL_BY_TARGET, targetKey)) {
    throw new Error(`retention_source_release_table_not_allowlisted:${targetKey}`)
  }
  const expectedKeyCol = PG_SOURCE_RELEASE_KEY_COL_BY_TABLE[deleteTable]
  if (keyCol !== expectedKeyCol) throw new Error('retention_pg_key_column_invalid')
  return PG_SOURCE_RELEASE_ROW_LOCK_SQL_BY_TARGET[targetKey]
}

// Step 4: column-by-column verification against archived payload (after `FOR UPDATE`, before cold stats & delete).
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
  const sql = `WITH expected AS MATERIALIZED (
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
       (SELECT COUNT(*)::bigint FROM matched) AS matched_count`
  return { sql, rowsJson: ctx.rowsJson }
}

// G1 Statement 3 (`multi_domain:write:7e3f6e3a8141ef7a`): Step 6 atomic DELETE + release receipt in ONE statement.
// Parameters: $1=rowsJson, $2=cutoffDate, $3=artifact_id, $4=checksum, $5=dataset_id, $6=expectedRowCount (rows.length).
// If deleted row count != $6, `ELSE -1` violates `CHECK (row_count > 0 AND row_count <= 250)` and rolls back the entire tx.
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
  const sql = `WITH expected AS MATERIALIZED (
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
RETURNING artifact_id, checksum, dataset_id, row_count, released_at`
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

// Step 7 helpers (aligned byte-for-byte with PR #951 `learningReleasedDateFloor.ts`).
export function buildRetentionSourceReleaseFloorGuardSharePg(domain: 'learning' | 'market'): string {
  if (!Object.prototype.hasOwnProperty.call(PG_SOURCE_RELEASE_FLOOR_GUARD_SHARE_SQL_BY_DOMAIN, domain)) {
    throw new Error('retention_source_release_floor_domain_invalid')
  }
  return PG_SOURCE_RELEASE_FLOOR_GUARD_SHARE_SQL_BY_DOMAIN[domain]
}

export function buildRetentionSourceReleaseRaiseFloorPg(domain: 'learning' | 'market'): string {
  const releaseTable = sourceReleaseTable(domain)
  return `INSERT INTO __PG_FLOOR_TARGET__ (artifact_id, checksum, dataset_id, row_count)
SELECT $1, $2, $3, $4
 WHERE NOT EXISTS (
   SELECT 1
     FROM ${domain}.${releaseTable}
    WHERE dataset_id = $5
      AND artifact_id >= $6
 )`.replace('__PG_FLOOR_TARGET__', `${domain}.${releaseTable}`)
}

// Complete fixed-order 7-step PG release transaction plan (SPEC v2 §7 PR-A).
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
    // D1 writes three projection statements in the same batch; no PG version is wired yet.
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
