import type { Bindings } from '../types'
import type { RetentionArchiveSource } from './retentionArchiveOnly'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sourceReleaseTable } from './retentionSourceRelease'
import { sha256Text } from './datasetSnapshots'
import { loadRetentionCursor } from './retentionRunLedger'
import { pgExecutorForDatabase } from './pgD1Adapter'

type Release = { artifact_id: string; checksum: string; dataset_id: string; row_count: number; released_at: string }

/** Repair only the lost OPS acknowledgement of an already committed source transaction. */
export async function reconcileRetentionReleases(
  env: Pick<Bindings,'DB'|'ARTIFACTS'> & Partial<Bindings>,
  sourceDb: D1Database, source: RetentionArchiveSource, policyId: string,
  limit = 50,
): Promise<{ checked: number; reconciled: number; backlog_remaining: boolean }> {
  limit = Math.max(1,Math.min(Math.floor(limit),50))
  const ops = databaseForDataDomain(env,'ops')
  const dataset = `release-reconcile:${source.datasetId}`
  const cursor = await loadRetentionCursor(ops,policyId,dataset)
  const sourcePg = pgExecutorForDatabase(sourceDb)
  const opsPg = pgExecutorForDatabase(ops)
  // Source receipts are immutable and use the source database's UTC clock.
  // Read settled seconds only, so concurrent inserts in the current second
  // cannot fall behind the (time, artifact) keyset checkpoint.
  const rows = sourcePg
    ? (await sourcePg.query<Release>(buildReadSourceReleaseReceiptsPgSql(source.sourceDomain), [
      source.datasetId, cursor?.cursor_date ?? '', cursor?.cursor_date ?? '', cursor?.cursor_key ?? '', limit,
    ])).rows
    : (await sourceDb.prepare(`SELECT artifact_id,checksum,dataset_id,row_count,released_at
    FROM ${sourceReleaseTable(source.sourceDomain)} WHERE dataset_id=?
      AND released_at < datetime('now','-5 seconds')
      AND (released_at>? OR (released_at=? AND artifact_id>?))
    ORDER BY released_at,artifact_id LIMIT ?`)
    .bind(source.datasetId,cursor?.cursor_date ?? '',cursor?.cursor_date ?? '',cursor?.cursor_key ?? '',limit)
    .all<Release>()).results ?? []
  let reconciled = 0
  for (const release of rows) {
    const saved = opsPg
      ? ((await opsPg.query(RETENTION_RELEASE_RECONCILIATION_PG_SQL.checkSavedRunItem.pgSql, [
        release.row_count, release.artifact_id, release.checksum,
      ])).rows[0] ?? null)
      : await ops.prepare(`SELECT 1 ok FROM data_retention_run_items
      WHERE status='success' AND deleted_rows=? AND CASE WHEN json_valid(evidence_json)
      THEN json_extract(evidence_json,'$.artifact_id') END=?
      AND json_extract(evidence_json,'$.checksum')=? LIMIT 1`)
      .bind(release.row_count,release.artifact_id,release.checksum).first()
    if (saved) continue
    const artifact = opsPg
      ? ((await opsPg.query<Record<string, any>>(RETENTION_RELEASE_RECONCILIATION_PG_SQL.loadRunArtifact.pgSql, [
        release.artifact_id,
      ])).rows[0] ?? null)
      : await ops.prepare(`SELECT * FROM run_artifacts WHERE artifact_id=?`)
      .bind(release.artifact_id).first<Record<string,any>>()
    if (!artifact || artifact.checksum!==release.checksum || artifact.row_count!==release.row_count
        || artifact.domain!==`retention_${policyId}_${source.datasetId}`
        || artifact.schema_version!=='d1-retention-hot-window-drain-v1'
        || artifact.retention_class!=='ten_year_cold_archive' || artifact.status!=='ready' || artifact.payload_deleted_at)
      throw new Error('retention_reconcile_manifest_mismatch')
    const object = await env.ARTIFACTS?.get(artifact.r2_key)
    if (!object) throw new Error('retention_reconcile_archive_missing')
    const raw = await object.text()
    if (await sha256Text(raw)!==release.checksum) throw new Error('retention_reconcile_checksum_mismatch')
    const body = JSON.parse(raw), payload = body.payload
    if (body.domain!==artifact.domain || body.schema_version!==artifact.schema_version
        || payload?.schema_version!==artifact.schema_version || payload?.dataset_id!==source.datasetId
        || payload?.source_domain!==source.sourceDomain || payload?.policy_id!==policyId
        || !Array.isArray(payload?.rows) || payload.rows.length!==release.row_count)
      throw new Error('retention_reconcile_payload_mismatch')
    const runId=`retention-release-reconcile:${release.artifact_id}`
    const evidence=JSON.stringify({ schema_version:artifact.schema_version,artifact_id:release.artifact_id,
      checksum:release.checksum,r2_key:artifact.r2_key,source_release_verified_at:release.released_at,
      reconciliation_only:true,deleted_now:0,archive_before_delete:true })
    // This transaction publishes historical proof, not another deletion count.
    // Deterministic ids make an uncertain HTTP reply safe to retry.
    if (opsPg) {
      const stmts = [
        { sql: RETENTION_RELEASE_RECONCILIATION_PG_SQL.insertReconciledRun.pgSql, params: [runId, policyId, release.released_at.slice(0, 10)] },
        { sql: RETENTION_RELEASE_RECONCILIATION_PG_SQL.insertReconciledRunItem.pgSql, params: [runId, `hot-drain:${source.datasetId}`, release.row_count, release.row_count, artifact.byte_size, evidence] },
      ]
      if (typeof opsPg.batch === 'function') await opsPg.batch(stmts)
      else for (const s of stmts) await opsPg.execute(s.sql, s.params)
    } else {
      await ops.batch([
        ops.prepare(`INSERT OR IGNORE INTO data_retention_runs(run_id,policy_id,business_date,status,completed_at)
        VALUES(?,?,?,'success',CURRENT_TIMESTAMP)`).bind(runId,policyId,release.released_at.slice(0,10)),
        ops.prepare(`INSERT OR IGNORE INTO data_retention_run_items(run_id,dataset_id,status,archived_rows,
        deleted_rows,archived_bytes,backlog_remaining,evidence_json)
        VALUES(?,?,'success',?,?,?,0,?)`).bind(runId,`hot-drain:${source.datasetId}`,release.row_count,release.row_count,artifact.byte_size,evidence),
      ])
    }
    reconciled++
  }
  const last=rows.at(-1)
  if (last) {
    if (opsPg) {
      await opsPg.execute(RETENTION_RELEASE_RECONCILIATION_PG_SQL.upsertReconcileCursor.pgSql, [
        policyId, dataset, last.released_at, last.artifact_id, rows.length >= limit ? 1 : 0,
      ])
    } else {
      await ops.prepare(`INSERT INTO data_retention_cursors(policy_id,dataset_id,status,cursor_date,cursor_key,backlog_remaining)
    VALUES(?,?,'running',?,?,?) ON CONFLICT(policy_id,dataset_id) DO UPDATE SET
      cursor_date=excluded.cursor_date,cursor_key=excluded.cursor_key,backlog_remaining=excluded.backlog_remaining,
      updated_at=CURRENT_TIMESTAMP`)
        .bind(policyId,dataset,last.released_at,last.artifact_id,rows.length>=limit?1:0).run()
    }
  }
  return { checked:rows.length,reconciled,backlog_remaining:rows.length>=limit }
}

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1): Named PostgreSQL-native SQL constants & builder.
 * Phase 1 ONLY — NOT wired into live execution flow; D1 SQL above remains byte-for-byte unchanged.
 * Explicit column list on `run_artifacts` prevents A10 `legacy_rowid` column leakage.
 * Also covers the file's `multi_domain` source-release read (`multi_domain:read:ffe4146265d50cba`)
 * per Claude SA's 12/25 multi-domain file completion rule.
 */
const VALID_SOURCE_RELEASE_DOMAINS = new Set([
  'market', 'learning', 'execution', 'ops', 'research', 'paper', 'core',
])

export function buildReadSourceReleaseReceiptsPgSql(sourceDomain: string): string {
  if (!VALID_SOURCE_RELEASE_DOMAINS.has(sourceDomain)) {
    throw new Error('retention_source_release_domain_invalid')
  }
  return `SELECT artifact_id, checksum, dataset_id, row_count, released_at
  FROM ${sourceDomain}.${sourceDomain}_retention_releases_v1
 WHERE dataset_id = $1
   AND released_at < to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '-5 seconds', 'YYYY-MM-DD HH24:MI:SS')
   AND (released_at > $2 OR (released_at = $3 AND artifact_id > $4))
 ORDER BY released_at ASC NULLS FIRST, artifact_id ASC
 LIMIT $5`
}

export const RETENTION_RELEASE_RECONCILIATION_PG_SQL = {
  checkSavedRunItem: {
    statementKey: 'ops:read:a60cc52aad5cedde',
    pgSql: `SELECT 1 AS ok
  FROM ops.data_retention_run_items
 WHERE status = 'success'
   AND deleted_rows = $1
   AND CASE WHEN sv_compat.json_valid(evidence_json)
            THEN sv_compat.json_extract(evidence_json, '$.artifact_id') END = $2
   AND sv_compat.json_extract(evidence_json, '$.checksum') = $3
 LIMIT 1`,
  },
  loadRunArtifact: {
    statementKey: 'ops:read:ce6b5bfa58d120c0',
    pgSql: `SELECT artifact_id, retention_class, status, domain, business_date,
       producer_run_id, canonical_run_id, r2_key, checksum, schema_version,
       row_count, byte_size, created_at, retain_until, pinned, legal_hold,
       hard_ref_count, checksum_verified_at, payload_deleted_at, metadata_json, updated_at
  FROM ops.run_artifacts
 WHERE artifact_id = $1`,
  },
  insertReconciledRun: {
    statementKey: 'ops:write:9b1c5dad7ccb993a',
    pgSql: `INSERT INTO ops.data_retention_runs (run_id, policy_id, business_date, status, completed_at)
VALUES ($1, $2, $3, 'success', to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
ON CONFLICT (run_id) DO NOTHING`,
  },
  insertReconciledRunItem: {
    statementKey: 'ops:write:351bbe2df5628835',
    pgSql: `INSERT INTO ops.data_retention_run_items (
  run_id, dataset_id, status, archived_rows, deleted_rows, archived_bytes, backlog_remaining, evidence_json
) VALUES ($1, $2, 'success', $3, $4, $5, 0, $6)
ON CONFLICT (run_id, dataset_id) DO NOTHING`,
  },
  upsertReconcileCursor: {
    statementKey: 'ops:write:e63010bd60998672',
    pgSql: `INSERT INTO ops.data_retention_cursors (policy_id, dataset_id, status, cursor_date, cursor_key, backlog_remaining)
VALUES ($1, $2, 'running', $3, $4, $5)
ON CONFLICT (policy_id, dataset_id) DO UPDATE SET
  cursor_date = EXCLUDED.cursor_date,
  cursor_key = EXCLUDED.cursor_key,
  backlog_remaining = EXCLUDED.backlog_remaining,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
} as const
