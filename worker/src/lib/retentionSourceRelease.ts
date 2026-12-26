import { assertReplayReleaseProjection, assertSavedReplayRelease, replayReleaseStatements } from './retentionS12ReplayRelease'
import type { ReplayReleaseProjection } from './retentionS12ReplayProjection'
import { buildExactRetentionDelete } from './retentionExactRows'
import { predictionColdStatsStatement } from './retentionPredictionColdStats'
import type { RetentionArchiveSource } from './retentionArchiveOnly'
import {
  isLearningReleasedFloorDataset,
  isMarketReleasedFloorDataset,
  raiseMarketReleasedDateFloorStatement,
  raiseReleasedDateFloorStatement,
} from './learningReleasedDateFloor'
import { markRowImageStatement } from './learningMirrorRecorder'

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
