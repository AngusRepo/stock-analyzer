// L-3a (Wei 2026-12-03) + Card #631 PR-1 (L-5 & C-8 MK-6a):
// Released-date floor markers recorded in the SAME domain transaction that deletes a chunk
// (retentionSourceRelease.ts). Each marker is an immutable row in <domain>_retention_releases_v1:
//   dataset_id = '<dataset>:released_floor'
//   artifact_id = 'released-floor:<dataset>:YYYY-MM-DD'
// No new tables (dataDomainRegistry.ts stays untouched / reuse). Monotonic triggers in
// learning 0079, learning 0081, and market 0019 forbid lowering markers or writing released dates.

import { isMissingTableError, pgExecutorForDatabase } from './pgD1Adapter'

export const DECISION_LOG_FLOOR_DATASET = 'strategy_decision_log' as const
export const DECISION_LOG_FLOOR_MARKER_DATASET = 'strategy_decision_log:released_floor' as const
export const DECISION_LOG_FLOOR_MARKER_PREFIX = 'released-floor:strategy_decision_log:' as const

export const PRICE_HORIZON_V2_FLOOR_DATASET = 'price_horizon_labels_v2' as const
export const PRICE_HORIZON_V2_FLOOR_MARKER_DATASET = 'price_horizon_labels_v2:released_floor' as const
export const PRICE_HORIZON_V2_FLOOR_MARKER_PREFIX = 'released-floor:price_horizon_labels_v2:' as const

export const LEARNING_RELEASED_FLOOR_DATASETS = [
  DECISION_LOG_FLOOR_DATASET,
  PRICE_HORIZON_V2_FLOOR_DATASET,
] as const

export type ReleasedFloorDataset = typeof LEARNING_RELEASED_FLOOR_DATASETS[number]

export const MARKET_RELEASED_FLOOR_DATASETS = [
  'canonical_broker_rank_daily',
  'stock_theme_features',
  'theme_signals',
  'sector_flow',
  'sector_flow_stocks',
  'canonical_regime_context_daily',
  'canonical_regime_context_tw_business_indicators',
  'canonical_institutional_amount_daily',
  'canonical_futures_daily',
] as const

export type MarketReleasedFloorDataset = typeof MARKET_RELEASED_FLOOR_DATASETS[number]

const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/

export function releasedFloorMarkerDataset(datasetId: string): string {
  return `${datasetId}:released_floor`
}

export function releasedFloorMarkerPrefix(datasetId: string): string {
  return `released-floor:${datasetId}:`
}

export function isLearningReleasedFloorDataset(datasetId: string): datasetId is ReleasedFloorDataset {
  return (LEARNING_RELEASED_FLOOR_DATASETS as readonly string[]).includes(datasetId)
}

export function isMarketReleasedFloorDataset(datasetId: string): datasetId is MarketReleasedFloorDataset {
  return (MARKET_RELEASED_FLOOR_DATASETS as readonly string[]).includes(datasetId)
}

/**
 * Statement that raises (never lowers) the floor to `floorDate` in learning_retention_releases_v1;
 * batched after the exact delete and its receipt.
 */
export function raiseReleasedDateFloorStatement(
  db: D1Database,
  floorDate: string,
  chunk: { checksum: string; rowCount: number },
  datasetId: ReleasedFloorDataset = DECISION_LOG_FLOOR_DATASET,
) {
  if (!ISO_DATE.test(floorDate)) throw new Error('retention_date_floor_invalid')
  if (!isLearningReleasedFloorDataset(datasetId)) throw new Error('retention_date_floor_dataset_unsupported')
  const markerDataset = releasedFloorMarkerDataset(datasetId)
  const marker = releasedFloorMarkerPrefix(datasetId) + floorDate
  return db.prepare(`INSERT INTO learning_retention_releases_v1(artifact_id,checksum,dataset_id,row_count)
    SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM learning_retention_releases_v1
      WHERE dataset_id=? AND artifact_id>=?)`)
    .bind(marker, chunk.checksum, markerDataset, chunk.rowCount, markerDataset, marker)
}

/**
 * Statement that raises (never lowers) a MK-6a floor in market_retention_releases_v1 (C-8).
 */
export function raiseMarketReleasedDateFloorStatement(
  db: D1Database,
  datasetId: MarketReleasedFloorDataset,
  floorDate: string,
  chunk: { checksum: string; rowCount: number },
) {
  if (!ISO_DATE.test(floorDate)) throw new Error('retention_date_floor_invalid')
  if (!isMarketReleasedFloorDataset(datasetId)) throw new Error('retention_date_floor_dataset_unsupported')
  const markerDataset = releasedFloorMarkerDataset(datasetId)
  const marker = releasedFloorMarkerPrefix(datasetId) + floorDate
  return db.prepare(`INSERT INTO market_retention_releases_v1(artifact_id,checksum,dataset_id,row_count)
    SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM market_retention_releases_v1
      WHERE dataset_id=? AND artifact_id>=?)`)
    .bind(marker, chunk.checksum, markerDataset, chunk.rowCount, markerDataset, marker)
}

/** First hot date of a learning floor dataset (rows strictly older were released), or null when none were. */
export async function loadReleasedDateFloor(
  db: D1Database,
  datasetId: ReleasedFloorDataset = DECISION_LOG_FLOOR_DATASET,
): Promise<string | null> {
  return (await loadReleasedDateFloorState(db, datasetId)).floor
}

/** The floor plus whether learning_retention_releases_v1 exists (learning 0050); without it no drain can run. */
export async function loadReleasedDateFloorState(
  db: D1Database,
  datasetId: ReleasedFloorDataset = DECISION_LOG_FLOOR_DATASET,
): Promise<{ floor: string | null; receiptsTable: boolean }> {
  const markerDataset = releasedFloorMarkerDataset(datasetId)
  const prefix = releasedFloorMarkerPrefix(datasetId)
  try {
    const pg = pgExecutorForDatabase(db)
    let row: { marker: string | null } | null = null
    if (pg) {
      const res = await pg.query<{ marker: string | null }>(LOAD_LEARNING_RELEASED_DATE_FLOOR_PG_SQL, [markerDataset])
      row = res.rows[0] ?? null
    } else {
      // idx_learning_release_dataset_v1 (dataset_id, artifact_id, ...): one index seek.
      const stmt = db.prepare(`SELECT MAX(artifact_id) AS marker FROM learning_retention_releases_v1 WHERE dataset_id=?`)
        .bind(markerDataset)
      row = typeof stmt.first === 'function'
        ? await stmt.first<{ marker: string | null }>()
        : ((await stmt.all<{ marker: string | null }>()).results?.[0] ?? null)
    }
    const marker = String(row?.marker ?? '')
    if (!marker) return { floor: null, receiptsTable: true }
    const floor = marker.startsWith(prefix) ? marker.slice(prefix.length) : ''
    if (!ISO_DATE.test(floor)) throw new Error(`retention_date_floor_marker_invalid:${marker.slice(0, 80)}`)
    return { floor, receiptsTable: true }
  } catch (error) {
    if (isMissingTableError(error) || /no such table/i.test(error instanceof Error ? error.message : String(error))) {
      return { floor: null, receiptsTable: false }
    }
    throw error
  }
}

/** First hot date of a market MK-6a floor dataset, or null when none were released yet. */
export async function loadMarketReleasedDateFloor(
  db: D1Database,
  datasetId: MarketReleasedFloorDataset,
): Promise<string | null> {
  const markerDataset = releasedFloorMarkerDataset(datasetId)
  const prefix = releasedFloorMarkerPrefix(datasetId)
  try {
    const pg = pgExecutorForDatabase(db)
    let row: { marker: string | null } | null = null
    if (pg) {
      const res = await pg.query<{ marker: string | null }>(LOAD_MARKET_RELEASED_DATE_FLOOR_PG_SQL, [markerDataset])
      row = res.rows[0] ?? null
    } else {
      // idx_market_release_dataset_v1 (dataset_id, artifact_id, ...): one index seek.
      const stmt = db.prepare(`SELECT MAX(artifact_id) AS marker FROM market_retention_releases_v1 WHERE dataset_id=?`)
        .bind(markerDataset)
      row = typeof stmt.first === 'function'
        ? await stmt.first<{ marker: string | null }>()
        : ((await stmt.all<{ marker: string | null }>()).results?.[0] ?? null)
    }
    const marker = String(row?.marker ?? '')
    if (!marker) return null
    const floor = marker.startsWith(prefix) ? marker.slice(prefix.length) : ''
    if (!ISO_DATE.test(floor)) throw new Error(`retention_date_floor_marker_invalid:${marker.slice(0, 80)}`)
    return floor
  } catch (error) {
    if (isMissingTableError(error) || /no such table/i.test(error instanceof Error ? error.message : String(error))) return null
    throw error
  }
}

/**
 * Condition (one bind: the date) that holds while `date` is still hot for strategy_decision_log.
 */
export const DECISION_LOG_DATE_HOT_SQL = `NOT EXISTS (SELECT 1 FROM learning_retention_releases_v1
  WHERE dataset_id='${DECISION_LOG_FLOOR_MARKER_DATASET}' AND artifact_id > ('${DECISION_LOG_FLOOR_MARKER_PREFIX}' || ?))`

/**
 * Condition (one bind: the signal_date/price_date) that holds while `price_horizon_labels_v2`
 * is still hot (not yet released by L-5 drain). Used inside retireRejectedOutcomes DELETE.
 */
export const PRICE_HORIZON_V2_DATE_HOT_SQL = `NOT EXISTS (SELECT 1 FROM learning_retention_releases_v1
  WHERE dataset_id='${PRICE_HORIZON_V2_FLOOR_MARKER_DATASET}' AND artifact_id > ('${PRICE_HORIZON_V2_FLOOR_MARKER_PREFIX}' || ?))`

export function decisionLogDateReleased(date: string, floor: string | null): boolean {
  return floor != null && String(date).slice(0, 10) < floor
}

// ── Card #954 (P1 learning Batch 6): PG-native SQL & cross-batch locks (additive; D1 unchanged) ──
//
// Cross-batch shared 64-bit advisory locks (aligned byte-for-byte):
// 1. `learning:decision_log_released_floor`:
//    Shared across ALL daily stats, learning head, reward ledger, and learning released-floor writers:
//      - worker/src/lib/learningReleasedDateFloor.ts:70 (954-b6 — this file)
//      - worker/src/lib/strategyLearning.ts (954-b2 / PR #930)
//      - worker/src/lib/retentionColdRestamp.ts:256 (956-b3 / PR #934)
//      - worker/src/lib/retentionSourceRelease.ts (calls raiseReleasedDateFloorStatement)
// 2. `market:retention_released_floor`:
//    Shared across market released-floor writers on `market.market_retention_releases_v1`:
//      - worker/src/lib/learningReleasedDateFloor.ts:89 (954-b6 — this file)
//      - worker/src/lib/retentionSourceRelease.ts (calls raiseMarketReleasedDateFloorStatement)
//
// Callers execute inside the PG transaction BEFORE raising a floor:
//   1. LEARNING_RELEASED_FLOOR_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. LEARNING_RELEASED_FLOOR_LOCK_PG_SQL (or MARKET_RELEASED_FLOOR_LOCK_PG_SQL)
//   3. LEARNING_RELEASED_FLOOR_GUARD_SHARE_PG_SQL (or MARKET_RELEASED_FLOOR_GUARD_SHARE_PG_SQL)
//   4. RAISE_LEARNING_RELEASED_DATE_FLOOR_PG_SQL (or RAISE_MARKET_RELEASED_DATE_FLOOR_PG_SQL)

export const LEARNING_RELEASED_FLOOR_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const LEARNING_RELEASED_FLOOR_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('learning:decision_log_released_floor', 0))"

export const LEARNING_RELEASED_FLOOR_GUARD_SHARE_PG_SQL = `
SELECT artifact_id
  FROM learning.learning_retention_releases_v1
 WHERE dataset_id = $1
   AND artifact_id >= $2
 ORDER BY artifact_id ASC
 FOR SHARE
`.trim()

export const RAISE_LEARNING_RELEASED_DATE_FLOOR_PG_SQL = `
INSERT INTO learning.learning_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count)
SELECT $1, $2, $3, $4
 WHERE NOT EXISTS (
   SELECT 1
     FROM learning.learning_retention_releases_v1
    WHERE dataset_id = $5
      AND artifact_id >= $6
 )
`.trim()

export const MARKET_RELEASED_FLOOR_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('market:retention_released_floor', 0))"

export const MARKET_RELEASED_FLOOR_GUARD_SHARE_PG_SQL = `
SELECT artifact_id
  FROM market.market_retention_releases_v1
 WHERE dataset_id = $1
   AND artifact_id >= $2
 ORDER BY artifact_id ASC
 FOR SHARE
`.trim()

export const RAISE_MARKET_RELEASED_DATE_FLOOR_PG_SQL = `
INSERT INTO market.market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count)
SELECT $1, $2, $3, $4
 WHERE NOT EXISTS (
   SELECT 1
     FROM market.market_retention_releases_v1
    WHERE dataset_id = $5
      AND artifact_id >= $6
 )
`.trim()

export const LOAD_LEARNING_RELEASED_DATE_FLOOR_PG_SQL = `
SELECT MAX(artifact_id) AS marker
  FROM learning.learning_retention_releases_v1
 WHERE dataset_id = $1
`.trim()

export const LOAD_MARKET_RELEASED_DATE_FLOOR_PG_SQL = `
SELECT MAX(artifact_id) AS marker
  FROM market.market_retention_releases_v1
 WHERE dataset_id = $1
`.trim()
