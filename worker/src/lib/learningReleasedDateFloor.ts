// L-3a (Wei 2026-12-03): strategy_decision_log keeps a 45-day hot window with no cold read. The drain
// records a released-date floor in the SAME learning transaction that deletes a chunk
// (retentionSourceRelease.ts). The floor is an immutable marker row in learning_retention_releases_v1
// (dataset_id FLOOR_DATASET_ID, artifact_id `released-floor:strategy_decision_log:<date>`), so it needs no
// new table (dataDomainRegistry.ts is a native identity input) and only rises: the existing receipt
// triggers forbid UPDATE/DELETE, and learning 0079 rejects a malformed or lower marker plus any
// decision_log insert or date rewrite below the floor. Readers and writers treat dates below the floor
// as released: lifetime rebuilds, grid repair, parity and daily stats stop there.
// No marker (nothing drained yet) keeps today's lifetime behavior.

export const DECISION_LOG_FLOOR_DATASET = 'strategy_decision_log' as const
export const DECISION_LOG_FLOOR_MARKER_DATASET = 'strategy_decision_log:released_floor' as const
export const DECISION_LOG_FLOOR_MARKER_PREFIX = 'released-floor:strategy_decision_log:' as const

export type ReleasedFloorDataset = typeof DECISION_LOG_FLOOR_DATASET

const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/

/**
 * Statement that raises (never lowers) the floor to `floorDate`; batched after the exact delete and its
 * receipt. The marker carries the checksum and row count of the chunk whose delete moved the floor.
 */
export function raiseReleasedDateFloorStatement(db: D1Database, floorDate: string,
  chunk: { checksum: string; rowCount: number }) {
  if (!ISO_DATE.test(floorDate)) throw new Error('retention_date_floor_invalid')
  const marker = DECISION_LOG_FLOOR_MARKER_PREFIX + floorDate
  return db.prepare(`INSERT INTO learning_retention_releases_v1(artifact_id,checksum,dataset_id,row_count)
    SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM learning_retention_releases_v1
      WHERE dataset_id=? AND artifact_id>=?)`)
    .bind(marker, chunk.checksum, DECISION_LOG_FLOOR_MARKER_DATASET, chunk.rowCount, DECISION_LOG_FLOOR_MARKER_DATASET, marker)
}

/** First hot date of strategy_decision_log (rows strictly older were released), or null when none were. */
export async function loadReleasedDateFloor(db: D1Database, _datasetId: ReleasedFloorDataset = DECISION_LOG_FLOOR_DATASET): Promise<string | null> {
  return (await loadReleasedDateFloorState(db)).floor
}

/** The floor plus whether the receipts table exists (learning 0050); without it no drain can run. */
export async function loadReleasedDateFloorState(db: D1Database): Promise<{ floor: string | null; receiptsTable: boolean }> {
  try {
    // idx_learning_release_dataset_v1 (dataset_id, artifact_id, ...): one index seek.
    const row = await db.prepare(`SELECT MAX(artifact_id) AS marker FROM learning_retention_releases_v1 WHERE dataset_id=?`)
      .bind(DECISION_LOG_FLOOR_MARKER_DATASET).first<{ marker: string | null }>()
    const marker = String(row?.marker ?? '')
    if (!marker) return { floor: null, receiptsTable: true }
    const floor = marker.startsWith(DECISION_LOG_FLOOR_MARKER_PREFIX) ? marker.slice(DECISION_LOG_FLOOR_MARKER_PREFIX.length) : ''
    if (!ISO_DATE.test(floor)) throw new Error(`retention_date_floor_marker_invalid:${marker.slice(0, 80)}`)
    return { floor, receiptsTable: true }
  } catch (error) {
    // Learning 0050 created the receipts table; a database without it has never released a row.
    if (/no such table/i.test(error instanceof Error ? error.message : String(error))) return { floor: null, receiptsTable: false }
    throw error
  }
}

/**
 * Condition (one bind: the date) that holds while `date` is still hot, for use INSIDE a writing
 * statement: a drain chunk that commits between a pre-check and the write raises the floor in the
 * same transaction as its delete, so the write then sees the new floor and does nothing.
 * Marker > prefix||date  <=>  floor > date (same-length ISO dates)  <=>  date released.
 */
export const DECISION_LOG_DATE_HOT_SQL = `NOT EXISTS (SELECT 1 FROM learning_retention_releases_v1
  WHERE dataset_id='${DECISION_LOG_FLOOR_MARKER_DATASET}' AND artifact_id > ('${DECISION_LOG_FLOOR_MARKER_PREFIX}' || ?))`

export function decisionLogDateReleased(date: string, floor: string | null): boolean {
  return floor != null && String(date).slice(0, 10) < floor
}
