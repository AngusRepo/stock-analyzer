import { assertReplayReleaseProjection, assertSavedReplayRelease, replayReleaseStatements } from './retentionS12ReplayRelease'
import type { ReplayReleaseProjection } from './retentionS12ReplayProjection'
import { buildExactRetentionDelete } from './retentionExactRows'
import { predictionColdStatsStatement } from './retentionPredictionColdStats'
import type { RetentionArchiveSource } from './retentionArchiveOnly'
import { DECISION_LOG_FLOOR_DATASET, raiseReleasedDateFloorStatement } from './learningReleasedDateFloor'

export function sourceReleaseTable(domain: string): string {
  if (!['market', 'learning', 'execution', 'ops', 'research'].includes(domain))
    throw new Error('retention_source_release_domain_invalid')
  return `${domain}_retention_releases_v1`
}

export async function releaseArchivedRows(db: D1Database, source: RetentionArchiveSource,
  cutoffDate: string, rows: Record<string, unknown>[], artifact: { artifact_id: string; checksum: string }, projection?: ReplayReleaseProjection): Promise<number> {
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
    : source.sourceDomain === 'learning' && source.datasetId === 'predictions' ? [predictionColdStatsStatement(db, rows)] : []
  // D1 batch is one transaction. changes() is the preceding top-level DELETE
  // count, excluding trigger writes. CHECK failure rolls back the entire batch.
  // A zero/partial match must never publish an archival release receipt.
  // L-3a: the released-date floor rises in this same transaction, after the receipt (which reads
  // changes() of the DELETE), so a writer can never recreate a key the DELETE just released.
  if (source.releasedDateFloor && (source.sourceDomain !== 'learning' || source.datasetId !== DECISION_LOG_FLOOR_DATASET))
    throw new Error('retention_date_floor_dataset_unsupported')
  const floor = source.releasedDateFloor
    ? [raiseReleasedDateFloorStatement(db, cutoffDate, { checksum: artifact.checksum, rowCount: rows.length })] : []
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
