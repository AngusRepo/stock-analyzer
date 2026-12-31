import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { sourceReleaseTable } from './retentionSourceRelease'
import type { RetentionArchiveSource } from './retentionArchiveOnly'
import { pgExecutorForDatabase } from './pgD1Adapter'

// An archive whose exact delete never committed (R2 + ops manifest written, source batch failed)
// has no source release receipt, because the receipt is written in the same D1 batch as the
// delete. Its rows stay hot and the next pass archives them again, so the stale manifest is
// moved out of the ten-year class (artifact lifecycle reclaims staging orphans after 7 days).
// Archive ids are content addressed: a pass that re-archives the same rows at the same cutoff
// rewrites the same id back to the ten-year class and releases it with a receipt. Readers skip
// receipt-less archives too; retiring keeps them from being listed and downloaded.

export type OrphanArchiveOutcome = 'retired' | 'released' | 'not_archive'

export async function retireUnreleasedArchive(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  sourceDb: D1Database,
  source: Pick<RetentionArchiveSource, 'sourceDomain' | 'datasetId'>,
  policyId: string,
  artifactId: string,
): Promise<OrphanArchiveOutcome> {
  const ops = databaseForDataDomain(env, 'ops')
  const opsPg = pgExecutorForDatabase(ops)
  const sourcePg = pgExecutorForDatabase(sourceDb)
  const artifact = opsPg
    ? ((await opsPg.query<Record<string, string>>(RETENTION_ORPHAN_ARCHIVES_PG_SQL.loadRunArtifactForOrphanRetire.pgSql, [artifactId])).rows[0] ?? null)
    : await ops.prepare(`SELECT artifact_id,domain,schema_version,retention_class,status FROM run_artifacts
    WHERE artifact_id=?`).bind(artifactId).first<Record<string, string>>()
  if (!artifact || artifact.domain !== `retention_${policyId}_${source.datasetId}`
      || artifact.schema_version !== 'd1-retention-hot-window-drain-v1'
      || artifact.retention_class !== 'ten_year_cold_archive' || artifact.status !== 'ready') return 'not_archive'
  const receipt = sourcePg
    ? ((await sourcePg.query(buildCheckSourceReleaseReceiptPgSql(source.sourceDomain).pgSql, [artifactId])).rows[0] ?? null)
    : await sourceDb.prepare(`SELECT 1 AS ok FROM ${sourceReleaseTable(source.sourceDomain)} WHERE artifact_id=?`)
      .bind(artifactId).first()
  // Released: the delete committed; reconcileRetentionReleases publishes its ops proof.
  if (receipt) return 'released'
  if (opsPg) {
    await opsPg.execute(RETENTION_ORPHAN_ARCHIVES_PG_SQL.retireUnreleasedArchiveManifest.pgSql, [artifactId])
  } else {
    await ops.prepare(`UPDATE run_artifacts SET retention_class='staging_orphan',
      retain_until=datetime('now','+7 days'), updated_at=CURRENT_TIMESTAMP
    WHERE artifact_id=? AND retention_class='ten_year_cold_archive' AND status='ready'`).bind(artifactId).run()
  }
  return 'retired'
}

/** Next-pass self-heal: archives named by recent failed passes of this dataset (30 days, at most 50). */
export async function retireRecentUnreleasedArchives(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  sourceDb: D1Database,
  source: Pick<RetentionArchiveSource, 'sourceDomain' | 'datasetId'>,
  policyId: string,
): Promise<{ checked: number; retired: number }> {
  const ops = databaseForDataDomain(env, 'ops')
  const opsPg = pgExecutorForDatabase(ops)
  const items = opsPg
    ? (await opsPg.query<{ artifact_id: string }>(RETENTION_ORPHAN_ARCHIVES_PG_SQL.loadRecentFailedDrainArtifactIds.pgSql, [`hot-drain:${source.datasetId}`])).rows
    : (await ops.prepare(`SELECT DISTINCT CASE WHEN json_valid(i.evidence_json)
      THEN json_extract(i.evidence_json,'$.artifact_id') END AS artifact_id
    FROM data_retention_run_items i
    WHERE i.dataset_id=? AND i.completed_at>=datetime('now','-30 days') AND i.status='error'
      AND CASE WHEN json_valid(i.evidence_json) THEN json_extract(i.evidence_json,'$.artifact_id') END IS NOT NULL
    LIMIT 50`).bind(`hot-drain:${source.datasetId}`).all<{ artifact_id: string }>()).results ?? []
  let retired = 0
  for (const item of items) {
    if (await retireUnreleasedArchive(env, sourceDb, source, policyId, String(item.artifact_id)) === 'retired') retired++
  }
  return { checked: items.length, retired }
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants & dynamic source-release builder
// (D1 runtime untouched).
// `loadRecentFailedDrainArtifactIds` parses `i.evidence_json` once (guarded by `sv_compat.json_valid`)
// and matches SQLite `idx_data_retention_run_items_dataset (dataset_id, completed_at DESC, status)`
// + implicit `rowid ASC` scan order before `DISTINCT` + `LIMIT 50`.
export const RETENTION_ORPHAN_SOURCE_DOMAINS = [
  'market',
  'learning',
  'execution',
  'ops',
  'research',
  'paper',
  'core',
] as const

export function buildCheckSourceReleaseReceiptPgSql(sourceDomain: string): {
  statementKey: 'multi_domain:read:ff85c1be673b8830'
  sourceDomain: string
  table: string
  pgSql: string
} {
  const table = sourceReleaseTable(sourceDomain)
  return {
    statementKey: 'multi_domain:read:ff85c1be673b8830',
    sourceDomain,
    table,
    pgSql: `SELECT 1 AS ok
  FROM ${sourceDomain}.${table}
 WHERE artifact_id = $1`,
  }
}

export const RETENTION_ORPHAN_ARCHIVES_PG_SQL = {
  loadRunArtifactForOrphanRetire: {
    statementKey: 'ops:read:af66768b95756437',
    pgSql: `SELECT artifact_id, domain, schema_version, retention_class, status
  FROM ops.run_artifacts
 WHERE artifact_id = $1`,
  },
  retireUnreleasedArchiveManifest: {
    statementKey: 'ops:write:0982a6eb72badc7e',
    pgSql: `UPDATE ops.run_artifacts
   SET retention_class = 'staging_orphan',
       retain_until = to_char((statement_timestamp() AT TIME ZONE 'UTC') + INTERVAL '7 days', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $1
   AND retention_class = 'ten_year_cold_archive'
   AND status = 'ready'`,
  },
  loadRecentFailedDrainArtifactIds: {
    statementKey: 'ops:read:e0ff4b8152e1b5f9',
    pgSql: `WITH extracted AS (
  SELECT CASE
           WHEN sv_compat.json_valid(i.evidence_json)
           THEN (i.evidence_json::jsonb ->> 'artifact_id')
         END AS artifact_id,
         i.completed_at,
         i.legacy_rowid
    FROM ops.data_retention_run_items i
   WHERE i.dataset_id = $1
     AND i.completed_at >= to_char((statement_timestamp() AT TIME ZONE 'UTC') - INTERVAL '30 days', 'YYYY-MM-DD HH24:MI:SS')
     AND i.status = 'error'
),
deduped AS (
  SELECT DISTINCT ON (artifact_id)
         artifact_id,
         completed_at,
         legacy_rowid
    FROM extracted
   WHERE artifact_id IS NOT NULL
   ORDER BY artifact_id ASC, completed_at DESC NULLS LAST, legacy_rowid ASC
)
SELECT artifact_id
  FROM deduped
 ORDER BY completed_at DESC NULLS LAST, legacy_rowid ASC
 LIMIT 50`,
  },
} as const
