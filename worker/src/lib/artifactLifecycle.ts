import { sweepExpiredArtifacts, type ArtifactExpiryOptions, type ArtifactExpiryResult } from './artifactExpiry'
import { paperExecutionDate, scopedPaperDatabase } from './paperExecutionScope'
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
import { pgExecutorForDatabase } from './pgD1Adapter'
import { evaluateR2DeletionPauseForPgCutover } from './retentionOwnerGuard'
import { legacyDatabaseFrozen, optionalLegacyDatabase } from './legacyDatabase'
import { resolveExpectedCompletedDataDate } from './dataQualityMonitor'
import { sha256Text } from './datasetSnapshots'
import {
  collectStorageCapacityTelemetry, loadStorageCapacityRunway, STORAGE_CAPACITY_RUNWAY_ALERT_DAYS,
  type StorageCapacityRow, type StorageCapacityRunway,
} from './storageCapacityTelemetry'
import { inspectSplitDomainSchemaReadiness, type DomainSchemaReadiness } from './storageReadiness'
import type {
  EvidenceArtifactManifest,
  EvidenceArtifactWriteInput,
  RetentionClass,
} from './evidenceArtifactContract'

export type {
  EvidenceArtifactManifest,
  EvidenceArtifactWriteInput,
  RetentionClass,
} from './evidenceArtifactContract'

export type PipelineRunStatus =
  | 'writing'
  | 'validating'
  | 'ready'
  | 'canonical'
  | 'superseded'
  | 'failed'
  | 'reused'

function artifactOpsDb(env: Pick<Bindings, 'DB'>): D1Database {
  return databaseForDataDomain(env as Pick<Bindings, 'DB'> & Partial<Bindings>, 'ops')
}

const RETENTION_DAYS: Record<RetentionClass, number | null> = {
  canonical_execution: 7 * 365,
  canonical_model_evidence: 5 * 365,
  paper_shadow: 2 * 365,
  superseded_run: 2 * 365,
  failed_debug: 90,
  request_debug: 30,
  raw_market_unreferenced: 90,
  staging_orphan: 7,
  ten_year_cold_archive: 10 * 365,
  incident_pinned: null,
}

// Display table of primary storage-lifecycle schedules (Asia/Taipei).
// Authoritative source of truth is infra/gcp-scheduler-jobs.json;
// row-by-row parity is enforced by artifactLifecycleScheduleContract.test.ts.
export const STORAGE_LIFECYCLE_SCHEDULE = [
  { task: 'audit-json-retention', cron: '*/15 1-6 * * *', timezone: 'Asia/Taipei' },
  { task: 'retention-archive-only', cron: '7,22,37,52 2-6 * * *', timezone: 'Asia/Taipei' },
  { task: 'retention-hot-window-drain', cron: '35 2 * * *', timezone: 'Asia/Taipei' },
  { task: 'artifact-reconcile', cron: '5 2 * * *', timezone: 'Asia/Taipei' },
  { task: 'r2-retention-sweep', cron: '40 2-5 * * *', timezone: 'Asia/Taipei' },
  { task: 'orphan-reachability-gc', cron: '20 3 * * *', timezone: 'Asia/Taipei' },
  { task: 'storage-health-check', cron: '45 6 * * *', timezone: 'Asia/Taipei' },
  { task: 'learning-retention-readiness', cron: '20 2 * * *', timezone: 'Asia/Taipei' },
  { task: 'storage-integrity-audit', cron: '30 3 * * 0', timezone: 'Asia/Taipei' },
  { task: 'weekly-cleanup', cron: '0 4 * * 0', timezone: 'Asia/Taipei' },
  { task: 'storage-capacity-report', cron: '55 6 * * *', timezone: 'Asia/Taipei' },
] as const

function cleanPart(value: string): string {
  return value.trim().replace(/[^A-Za-z0-9_.=-]+/g, '_').slice(0, 160)
}

function retainUntil(retentionClass: RetentionClass, createdAt: string): string | null {
  const days = RETENTION_DAYS[retentionClass]
  if (days == null) return null
  return new Date(new Date(createdAt).getTime() + days * 86_400_000).toISOString()
}

function byteLength(value: string): number {
  return new TextEncoder().encode(value).length
}

function artifactReferenceId(ownerType: string, ownerId: string, artifactId: string): string {
  return `artifact-ref:${cleanPart(ownerType)}:${cleanPart(ownerId)}:${cleanPart(artifactId)}`
}

export async function retainArtifactHardReference(
  db: D1Database,
  input: { artifactId: string; ownerType: string; ownerId: string },
): Promise<void> {
  const referenceId = artifactReferenceId(input.ownerType, input.ownerId, input.artifactId)
  await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:artifact_hard_ref:${input.artifactId}`)],
    async () => {
      await db.batch([
        db.prepare(`
      INSERT INTO artifact_hard_references (
        reference_id, artifact_id, owner_type, owner_id, active,
        created_at, released_at, updated_at
      ) VALUES (?, ?, ?, ?, 1, CURRENT_TIMESTAMP, NULL, CURRENT_TIMESTAMP)
      ON CONFLICT(owner_type, owner_id, artifact_id) DO UPDATE SET
        active=1, released_at=NULL, updated_at=CURRENT_TIMESTAMP
    `).bind(referenceId, input.artifactId, input.ownerType, input.ownerId),
        db.prepare(`
      UPDATE run_artifacts
         SET hard_ref_count=(
               SELECT COUNT(*) FROM artifact_hard_references r
                WHERE r.artifact_id=run_artifacts.artifact_id AND r.active=1
             ),
             updated_at=CURRENT_TIMESTAMP
       WHERE artifact_id=?
    `).bind(input.artifactId),
      ])
    },
  )
}

export async function releaseArtifactHardReferencesByOwner(
  db: D1Database,
  input: { ownerType: string; ownerId: string },
): Promise<number> {
  const { results } = await db.prepare(`
    SELECT DISTINCT artifact_id
      FROM artifact_hard_references
     WHERE owner_type=? AND owner_id=? AND active=1
  `).bind(input.ownerType, input.ownerId).all<{ artifact_id: string }>()
  const artifactIds = (results ?? []).map((row) => row.artifact_id).sort()
  if (!artifactIds.length) return 0
  await withDomainTransaction(
    db,
    'ops',
    artifactIds.map((artifactId) => advisoryLock('ops', `ops:artifact_hard_ref:${artifactId}`)),
    async () => {
      const statements: D1PreparedStatement[] = [
        db.prepare(`
      UPDATE artifact_hard_references
         SET active=0, released_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
       WHERE owner_type=? AND owner_id=? AND active=1
    `).bind(input.ownerType, input.ownerId),
      ]
      for (const artifactId of artifactIds) {
        statements.push(db.prepare(`
      UPDATE run_artifacts
         SET hard_ref_count=(
               SELECT COUNT(*) FROM artifact_hard_references r
                WHERE r.artifact_id=run_artifacts.artifact_id AND r.active=1
             ),
             updated_at=CURRENT_TIMESTAMP
       WHERE artifact_id=?
    `).bind(artifactId))
      }
      await db.batch(statements)
    },
  )
  return artifactIds.length
}

export async function writeEvidenceArtifact(
  env: Pick<Bindings, 'DB' | 'ARTIFACTS' | 'EVIDENCE_ARTIFACT_WRITER'>,
  input: EvidenceArtifactWriteInput,
): Promise<EvidenceArtifactManifest> {
  const createdAt = input.createdAt ?? paperExecutionDate().toISOString()
  if (!env.ARTIFACTS) {
    if (env.EVIDENCE_ARTIFACT_WRITER) {
      return env.EVIDENCE_ARTIFACT_WRITER.write({ ...input, createdAt })
    }
    throw new Error('artifact_r2_binding_missing')
  }
  const body = JSON.stringify({
    schema_version: input.schemaVersion,
    domain: input.domain,
    business_date: input.businessDate,
    payload: input.payload,
  })
  const checksum = await sha256Text(body)
  const digest = checksum.replace(/^sha256:/, '').slice(0, 24)
  const artifactId = `artifact:${cleanPart(input.domain)}:${cleanPart(input.businessDate)}:${digest}`
  const r2Key = [
    'evidence',
    `class=${input.retentionClass}`,
    `domain=${cleanPart(input.domain)}`,
    `business_date=${cleanPart(input.businessDate)}`,
    `chunk=${digest}.json`,
  ].join('/')

  // The sealed private host has its own artifact store and no production expiry queue.
  // This capability comes from request-local trusted ports, never from an env/request flag.
  const opsDb = artifactOpsDb(env)
  const opsPg = pgExecutorForDatabase(opsDb)
  if (!scopedPaperDatabase(env, 'ops')) {
    const deletion = opsPg
      ? ((await opsPg.query<{ status: string }>(
        ({ pgSql: `SELECT status FROM ops.artifact_deletion_claims_v1 WHERE artifact_id = $1 OR r2_key = $2` }).pgSql,
        [artifactId, r2Key],
      )).rows[0] ?? null)
      : await opsDb.prepare(`SELECT status FROM artifact_deletion_claims_v1 WHERE artifact_id=? OR r2_key=?`)
        .bind(artifactId,r2Key).first<{status:string}>()
    if (deletion) throw new Error('artifact_delete_in_progress_or_done')
  }
  const immutable = input.retentionClass === 'ten_year_cold_archive'
  let readback = immutable ? await (env.ARTIFACTS as any).get(r2Key) : null
  if (!readback) {
    try {
      await (env.ARTIFACTS as any).put(r2Key, body, {
        httpMetadata: { contentType: 'application/json; charset=utf-8' },
        customMetadata: { checksum, schema_version: input.schemaVersion },
        ...(immutable ? { onlyIf: { etagDoesNotMatch: '*' } } : {}),
      })
    } catch (error) {
      // A concurrent identical cold write can lose the create race under a bucket
      // lock. Accept it only when the complete stored bytes verify below.
      if (!immutable) throw error
      readback = await (env.ARTIFACTS as any).get(r2Key)
      if (!readback) throw error
    }
    readback ??= await (env.ARTIFACTS as any).get(r2Key)
  }
  if (!readback) throw new Error(`artifact_r2_readback_missing:${r2Key}`)
  const readbackBody = await readback.text()
  const readbackChecksum = await sha256Text(readbackBody)
  if (readbackChecksum !== checksum) {
    throw new Error(`artifact_r2_checksum_mismatch:${r2Key}`)
  }

  const verifiedAt = paperExecutionDate().toISOString()
  const manifest: EvidenceArtifactManifest = {
    artifact_id: artifactId,
    retention_class: input.retentionClass,
    status: 'ready',
    domain: input.domain,
    business_date: input.businessDate,
    producer_run_id: input.producerRunId,
    canonical_run_id: input.canonicalRunId ?? null,
    r2_key: r2Key,
    checksum,
    schema_version: input.schemaVersion,
    row_count: Math.max(0, Math.floor(input.rowCount)),
    byte_size: byteLength(body),
    created_at: createdAt,
    retain_until: retainUntil(input.retentionClass, createdAt),
    checksum_verified_at: verifiedAt,
    metadata_json: JSON.stringify(input.metadata ?? {}),
  }
  await withDomainTransaction(
    opsDb,
    'ops',
    [advisoryLock('ops', `ops:artifact_hard_ref:${manifest.artifact_id}`)],
    async () => {
      await opsDb.prepare(`
    INSERT INTO run_artifacts (
      artifact_id, retention_class, status, domain, business_date,
      producer_run_id, canonical_run_id, r2_key, checksum, schema_version,
      row_count, byte_size, created_at, retain_until, pinned, legal_hold,
      hard_ref_count, checksum_verified_at, metadata_json, updated_at
    ) VALUES (?, ?, 'ready', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?, CURRENT_TIMESTAMP)
    ON CONFLICT(artifact_id) DO UPDATE SET
      retention_class=excluded.retention_class,
      status='ready',
      domain=excluded.domain,
      business_date=excluded.business_date,
      producer_run_id=excluded.producer_run_id,
      canonical_run_id=COALESCE(excluded.canonical_run_id, run_artifacts.canonical_run_id),
      r2_key=excluded.r2_key,
      checksum=excluded.checksum,
      schema_version=excluded.schema_version,
      row_count=excluded.row_count,
      byte_size=excluded.byte_size,
      retain_until=excluded.retain_until,
      checksum_verified_at=excluded.checksum_verified_at,
      payload_deleted_at=NULL,
      metadata_json=excluded.metadata_json,
      updated_at=CURRENT_TIMESTAMP
  `).bind(
        manifest.artifact_id,
        manifest.retention_class,
        manifest.domain,
        manifest.business_date,
        manifest.producer_run_id,
        manifest.canonical_run_id,
        manifest.r2_key,
        manifest.checksum,
        manifest.schema_version,
        manifest.row_count,
        manifest.byte_size,
        manifest.created_at,
        manifest.retain_until,
        manifest.checksum_verified_at,
        manifest.metadata_json,
      ).run()
    },
  )
  return manifest
}

export async function registerPipelineRun(
  db: D1Database,
  input: {
    runId: string
    logicalRunKey: string
    domain: string
    businessDate: string
    stage: string
    inputFingerprint: string
    codeVersion: string
    configVersion: string
    status?: PipelineRunStatus
    market?: string
    mode?: string
    parentRunIds?: string[]
  },
): Promise<{ run_id: string; status: PipelineRunStatus; reused_from_run_id: string | null }> {
  const existing = await db.prepare(`
    SELECT run_id
      FROM pipeline_runs
     WHERE logical_run_key = ?
       AND input_fingerprint = ?
       AND code_version = ?
       AND config_version = ?
       AND status IN ('ready','canonical','superseded','reused')
     ORDER BY updated_at DESC
     LIMIT 1
  `).bind(input.logicalRunKey, input.inputFingerprint, input.codeVersion, input.configVersion)
    .first<{ run_id?: string }>()
  const reusedFrom = existing?.run_id ?? null
  const status: PipelineRunStatus = reusedFrom ? 'reused' : input.status ?? 'writing'
  await db.prepare(`
    INSERT INTO pipeline_runs (
      run_id, logical_run_key, domain, business_date, market, mode, stage,
      status, input_fingerprint, code_version, config_version,
      reused_from_run_id, parent_run_ids_json, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
    ON CONFLICT(run_id) DO UPDATE SET
      logical_run_key=excluded.logical_run_key,
      domain=excluded.domain,
      business_date=excluded.business_date,
      market=excluded.market,
      mode=excluded.mode,
      stage=excluded.stage,
      status=excluded.status,
      input_fingerprint=excluded.input_fingerprint,
      code_version=excluded.code_version,
      config_version=excluded.config_version,
      reused_from_run_id=excluded.reused_from_run_id,
      parent_run_ids_json=excluded.parent_run_ids_json,
      updated_at=CURRENT_TIMESTAMP
  `).bind(
    input.runId,
    input.logicalRunKey,
    input.domain,
    input.businessDate,
    input.market ?? 'TW',
    input.mode ?? 'production',
    input.stage,
    status,
    input.inputFingerprint,
    input.codeVersion,
    input.configVersion,
    reusedFrom,
    JSON.stringify(input.parentRunIds ?? []),
  ).run()
  return { run_id: input.runId, status, reused_from_run_id: reusedFrom }
}

export async function promoteCanonicalRun(
  db: D1Database,
  logicalRunKey: string,
  runId: string,
  artifactId: string,
  promotedAt = paperExecutionDate().toISOString(),
): Promise<{ previous_run_id: string | null }> {
  return withDomainTransaction(
    db,
    'ops',
    [
      advisoryLock('ops', `ops:artifact_hard_ref:${artifactId}`),
      advisoryLock('ops', `ops:canonical_run_head:${logicalRunKey}`),
    ],
    async () => {
      const run = await db.prepare(`
    SELECT status FROM pipeline_runs WHERE run_id = ? AND logical_run_key = ? LIMIT 1
  `).bind(runId, logicalRunKey).first<{ status?: string }>()
      if (!run || !['ready', 'canonical'].includes(String(run.status))) {
        throw new Error(`canonical_promotion_run_not_ready:${runId}:${run?.status ?? 'missing'}`)
      }
      const artifact = await db.prepare(`
    SELECT status, checksum_verified_at FROM run_artifacts WHERE artifact_id = ? LIMIT 1
  `).bind(artifactId).first<{ status?: string; checksum_verified_at?: string | null }>()
      if (artifact?.status !== 'ready' || !artifact.checksum_verified_at) {
        throw new Error(`canonical_promotion_artifact_not_verified:${artifactId}`)
      }
      const head = await db.prepare(`
    SELECT h.run_id, p.artifact_id
      FROM canonical_run_heads h
      LEFT JOIN pipeline_runs p ON p.run_id=h.run_id
     WHERE h.logical_run_key = ?
     LIMIT 1
  `).bind(logicalRunKey).first<{ run_id?: string; artifact_id?: string | null }>()
      const previousRunId = head?.run_id && head.run_id !== runId ? head.run_id : null
      const previousArtifactId = previousRunId ? String(head?.artifact_id ?? '').trim() || null : null
      const statements: D1PreparedStatement[] = []
      if (previousRunId) {
        statements.push(db.prepare(`
      UPDATE pipeline_runs
         SET status='superseded', superseded_at=?, updated_at=CURRENT_TIMESTAMP
       WHERE run_id=? AND status='canonical'
    `).bind(promotedAt, previousRunId))
      }
      statements.push(
        db.prepare(`
      UPDATE pipeline_runs
         SET status='canonical', artifact_id=?, supersedes_run_id=?, canonical_at=?, updated_at=CURRENT_TIMESTAMP
       WHERE run_id=?
    `).bind(artifactId, previousRunId, promotedAt, runId),
        db.prepare(`
      INSERT INTO canonical_run_heads (logical_run_key, run_id, previous_run_id, promoted_at, updated_at)
      VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(logical_run_key) DO UPDATE SET
        run_id=excluded.run_id,
        previous_run_id=excluded.previous_run_id,
        promoted_at=excluded.promoted_at,
        updated_at=CURRENT_TIMESTAMP
    `).bind(logicalRunKey, runId, previousRunId, promotedAt),
        db.prepare(`
      INSERT INTO artifact_hard_references (
        reference_id, artifact_id, owner_type, owner_id, active,
        created_at, released_at, updated_at
      ) VALUES (?, ?, 'canonical_run_head', ?, 1, CURRENT_TIMESTAMP, NULL, CURRENT_TIMESTAMP)
      ON CONFLICT(owner_type, owner_id, artifact_id) DO UPDATE SET
        active=1, released_at=NULL, updated_at=CURRENT_TIMESTAMP
    `).bind(
          artifactReferenceId('canonical_run_head', logicalRunKey, artifactId),
          artifactId,
          logicalRunKey,
        ),
        db.prepare(`
      UPDATE run_artifacts
         SET hard_ref_count=(
               SELECT COUNT(*) FROM artifact_hard_references r
                WHERE r.artifact_id=run_artifacts.artifact_id AND r.active=1
             ),
             updated_at=CURRENT_TIMESTAMP
       WHERE artifact_id=?
    `).bind(artifactId),
      )
      if (previousArtifactId && previousArtifactId !== artifactId) {
        statements.push(
          db.prepare(`
        UPDATE artifact_hard_references
           SET active=0, released_at=?, updated_at=CURRENT_TIMESTAMP
         WHERE owner_type='canonical_run_head' AND owner_id=?
           AND artifact_id=? AND active=1
      `).bind(promotedAt, logicalRunKey, previousArtifactId),
          db.prepare(`
      UPDATE run_artifacts
         SET hard_ref_count=(
               SELECT COUNT(*) FROM artifact_hard_references r
                WHERE r.artifact_id=run_artifacts.artifact_id AND r.active=1
             ),
             updated_at=CURRENT_TIMESTAMP
       WHERE artifact_id=?
    `).bind(previousArtifactId),
        )
      }
      await db.batch(statements)
      return { previous_run_id: previousRunId }
    },
  )
}

export async function runR2RetentionSweep(
  env: Pick<Bindings, 'DB' | 'ARTIFACTS'> & Partial<Bindings>,
  options: ArtifactExpiryOptions = {},
): Promise<ArtifactExpiryResult> {
  const pause = await evaluateR2DeletionPauseForPgCutover(env, [artifactOpsDb(env)])
  if (pause.paused) {
    console.warn('r2_retention_sweep_skipped', pause.reason, pause.pgDomains.join(','))
    return {
      candidates: 0,
      claimed: 0,
      deleted: 0,
      failed: 0,
      skipped: 0,
      budget_exhausted: false,
      has_more: false,
      errors: [],
      status: 'skipped',
      skip_reason: pause.reason ?? undefined,
      pg_domains: pause.pgDomains,
    }
  }
  if (!env.ARTIFACTS) throw new Error('artifact_r2_binding_missing')
  return sweepExpiredArtifacts(artifactOpsDb(env), env.ARTIFACTS, options)
}

type ArtifactIntegrityRow = {
  artifact_id: string
  r2_key: string
  checksum: string
  status: string
}

export type ArtifactIntegrityResult = {
  checked: number
  verified: number
  missing: number
  mismatched: number
  errors: string[]
}

async function verifyArtifactObject(
  env: Pick<Bindings, 'DB' | 'ARTIFACTS'>,
  row: ArtifactIntegrityRow,
): Promise<'verified' | 'missing' | 'mismatched'> {
  if (!env.ARTIFACTS) throw new Error('artifact_r2_binding_missing')
  const object = await (env.ARTIFACTS as any).get(row.r2_key)
  if (!object) {
    await artifactOpsDb(env).prepare(`
      UPDATE run_artifacts
         SET status='integrity_blocked', updated_at=CURRENT_TIMESTAMP
       WHERE artifact_id=? AND status <> 'payload_deleted'
    `).bind(row.artifact_id).run()
    return 'missing'
  }
  const actual = await sha256Text(await object.text())
  if (actual !== row.checksum) {
    await artifactOpsDb(env).prepare(`
      UPDATE run_artifacts
         SET status='integrity_blocked', updated_at=CURRENT_TIMESTAMP
       WHERE artifact_id=? AND status <> 'payload_deleted'
    `).bind(row.artifact_id).run()
    return 'mismatched'
  }
  await artifactOpsDb(env).prepare(`
    UPDATE run_artifacts
       SET status='ready', checksum_verified_at=COALESCE(checksum_verified_at, CURRENT_TIMESTAMP),
           updated_at=CURRENT_TIMESTAMP
     WHERE artifact_id=? AND status IN ('ready','validating','integrity_blocked')
  `).bind(row.artifact_id).run()
  return 'verified'
}

export async function runArtifactIntegrityAudit(
  env: Pick<Bindings, 'DB' | 'ARTIFACTS'>,
  options: { limit?: number; includeBlocked?: boolean } = {},
): Promise<ArtifactIntegrityResult> {
  if (!env.ARTIFACTS) throw new Error('artifact_r2_binding_missing')
  const limit = Math.max(1, Math.min(Math.floor(options.limit ?? 100), 500))
  const statuses = options.includeBlocked ? "('ready','validating','integrity_blocked')" : "('ready','validating')"
  const { results } = await artifactOpsDb(env).prepare(`
    SELECT artifact_id, r2_key, checksum, status
      FROM run_artifacts
     WHERE status IN ${statuses}
       AND NOT EXISTS(SELECT 1 FROM artifact_deletion_claims_v1 c WHERE c.artifact_id=run_artifacts.artifact_id)
       AND payload_deleted_at IS NULL
     ORDER BY CASE WHEN checksum_verified_at IS NULL THEN 0 ELSE 1 END,
              updated_at ASC
     LIMIT ?
  `).bind(limit).all<ArtifactIntegrityRow>()
  const result: ArtifactIntegrityResult = {
    checked: 0,
    verified: 0,
    missing: 0,
    mismatched: 0,
    errors: [],
  }
  for (const row of results ?? []) {
    result.checked += 1
    try {
      const status = await verifyArtifactObject(env, row)
      result[status] += 1
    } catch (error) {
      result.errors.push(`${row.artifact_id}:${error instanceof Error ? error.message : String(error)}`)
    }
  }
  return result
}

export async function runArtifactReconcile(
  env: Pick<Bindings, 'DB' | 'ARTIFACTS'>,
  options: { limit?: number } = {},
): Promise<ArtifactIntegrityResult> {
  return runArtifactIntegrityAudit(env, { limit: options.limit ?? 250, includeBlocked: true })
}

const SCRUB_TARGETS = new Set([
  'strategy_decision_log:decision_id:context_json',
  'strategy_decision_log:decision_id:evidence_json',
  'screener_funnel_runs:run_id:metadata',
  'screener_funnel_runs:run_id:debug_log',
  'screener_funnel_items:id:evidence',
  'paper_execution_events:id:detail_json',
])

export async function runD1EvidenceScrub(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
  options: { limit?: number; now?: string } = {},
): Promise<{ candidates: number; scrubbed: number; failed: number; blocked: number; errors: string[] }> {
  const opsDb = artifactOpsDb(env)
  const limit = Math.max(1, Math.min(Math.floor(options.limit ?? 250), 1000))
  const now = options.now ?? paperExecutionDate().toISOString()
  const selectRows = async (status: 'failed' | 'pending', rowLimit: number): Promise<any[]> => {
    if (rowLimit <= 0) return []
    const dueClause = status === 'failed'
      ? "q.status='failed' AND q.next_attempt_at <= ?"
      : "q.status='pending' AND q.next_attempt_at IS NULL"
    const orderBy = status === 'failed'
      ? 'q.next_attempt_at, q.created_at'
      : 'q.created_at'
    // multi-d1-domain-owner: queue, artifact registry, and scrub target remain atomic in Ops D1.
    const statement = opsDb.prepare(`
      SELECT q.scrub_id, q.artifact_id, q.target_table, q.target_pk_column,
             q.target_pk_value, q.target_column, q.replacement_json,
             a.status AS artifact_status, a.checksum_verified_at
        FROM artifact_d1_scrub_queue q
        LEFT JOIN run_artifacts a ON a.artifact_id = q.artifact_id
       WHERE ${dueClause}
       ORDER BY ${orderBy}
       LIMIT ?
    `)
    const { results } = status === 'failed'
      ? await statement.bind(now, rowLimit).all<any>()
      : await statement.bind(rowLimit).all<any>()
    return results ?? []
  }

  // Retry a bounded number of due failures first, then drain the pending backlog.
  // Separate predicates preserve the (status, next_attempt_at, created_at) index order.
  const retryRows = await selectRows('failed', Math.min(limit, 50))
  const pendingRows = await selectRows('pending', limit - retryRows.length)
  const results = [...retryRows, ...pendingRows]
  let scrubbed = 0
  let failed = 0
  let blocked = 0
  const errors: string[] = []
  const readyRows: any[] = []
  for (const row of results ?? []) {
    const targetKey = `${row.target_table}:${row.target_pk_column}:${row.target_column}`
    if (row.artifact_status !== 'ready' || !row.checksum_verified_at || !SCRUB_TARGETS.has(targetKey)) {
      // multi-d1-domain-owner: same-Ops-D1 queue state is part of the atomic drain.
      await opsDb.prepare(`
        UPDATE artifact_d1_scrub_queue
           SET status='integrity_blocked', last_error=?, attempts=attempts+1, updated_at=CURRENT_TIMESTAMP
         WHERE scrub_id=?
      `).bind(`unsafe_or_unverified_scrub_target:${targetKey}`, row.scrub_id).run()
      blocked += 1
      continue
    }
    readyRows.push(row)
  }

  const atomicStatements = (row: any): D1PreparedStatement[] => [
    // multi-d1-domain-owner: bounded same-Ops-D1 target mutation.
    opsDb.prepare(`UPDATE ${row.target_table} SET ${row.target_column}=? WHERE ${row.target_pk_column}=?`)
      .bind(row.replacement_json, row.target_pk_value),
    // multi-d1-domain-owner: queue completion commits in the same Ops batch.
    opsDb.prepare(`
      UPDATE artifact_d1_scrub_queue
         SET status='complete', last_error=NULL, attempts=attempts+1, updated_at=CURRENT_TIMESTAMP
       WHERE scrub_id=?
    `).bind(row.scrub_id),
  ]
  const assertBatchSuccess = (batchResults: D1Result[]) => {
    const failedResult = batchResults.find(result => result.success === false)
    if (failedResult) throw new Error(String(failedResult.error ?? 'D1 scrub batch failed'))
  }
  const scrubChunk = async (chunk: any[]): Promise<void> => {
    try {
      assertBatchSuccess(await opsDb.batch(chunk.flatMap(atomicStatements)))
      scrubbed += chunk.length
      return
    } catch (error) {
      if (chunk.length > 1) {
        const midpoint = Math.ceil(chunk.length / 2)
        await scrubChunk(chunk.slice(0, midpoint))
        await scrubChunk(chunk.slice(midpoint))
        return
      }
      const row = chunk[0]
      const message = error instanceof Error ? error.message : String(error)
      // multi-d1-domain-owner: failed Ops drain remains retryable in the owner DB.
      await opsDb.prepare(`
        UPDATE artifact_d1_scrub_queue
           SET status='failed', last_error=?, attempts=attempts+1,
               next_attempt_at=datetime('now', '+' || MIN(60, 1 << MIN(attempts, 5)) || ' minutes'),
               updated_at=CURRENT_TIMESTAMP
         WHERE scrub_id=?
      `).bind(message.slice(0, 1000), row.scrub_id).run()
      failed += 1
      errors.push(`${row.scrub_id}:${message}`)
    }
  }

  for (let index = 0; index < readyRows.length; index += 25) {
    await scrubChunk(readyRows.slice(index, index + 25))
  }
  return { candidates: (results ?? []).length, scrubbed, failed, blocked, errors }
}

export async function runOrphanReachabilityGc(
  env: Pick<Bindings, 'DB' | 'ARTIFACTS'> & Partial<Bindings>,
  options: { now?: Date; limit?: number } = {},
): Promise<{
  scanned: number
  deleted: number
  referenced: number
  status?: 'skipped'
  skip_reason?: string
  pg_domains?: string[]
}> {
  const pause = await evaluateR2DeletionPauseForPgCutover(env, [artifactOpsDb(env)])
  if (pause.paused) {
    console.warn('orphan_reachability_gc_skipped', pause.reason, pause.pgDomains.join(','))
    return {
      scanned: 0,
      deleted: 0,
      referenced: 0,
      status: 'skipped',
      skip_reason: pause.reason ?? undefined,
      pg_domains: pause.pgDomains,
    }
  }
  if (!env.ARTIFACTS) throw new Error('artifact_r2_binding_missing')
  const now = options.now ?? paperExecutionDate()
  const limit = Math.max(1, Math.min(Math.floor(options.limit ?? 500), 1000))
  const listed = await (env.ARTIFACTS as any).list({ prefix: 'staging/uncommitted/', limit })
  let deleted = 0
  let referenced = 0
  for (const object of listed.objects ?? []) {
    const uploaded = object.uploaded instanceof Date ? object.uploaded : new Date(object.uploaded)
    if (!Number.isFinite(uploaded.getTime()) || now.getTime() - uploaded.getTime() < 7 * 86_400_000) continue
    const manifest = await artifactOpsDb(env).prepare(`SELECT artifact_id FROM run_artifacts WHERE r2_key=? LIMIT 1`)
      .bind(object.key).first<{ artifact_id?: string }>()
    if (manifest?.artifact_id) {
      referenced += 1
      continue
    }
    await (env.ARTIFACTS as any).delete(object.key)
    deleted += 1
  }
  return { scanned: (listed.objects ?? []).length, deleted, referenced }
}

export interface StorageHealthResult {
  healthy: boolean
  enforcement_scope: 'scheduler_and_producer_admission'
  admission_control: true
  blocks_storage_producers: true
  blocks_trading_path: false
  integrity_blocked: number
  cleanup_backlog_over_24h: number
  dlq_pending: number
  allocator_ev_snapshot_rows: number
  allocator_ev_snapshot_dates: number
  allocator_snapshot_incomplete_runs: number
  allocator_snapshot_staging_orphans: number
  artifact_hard_ref_drift: number
  artifact_active_references: number
  artifact_true_orphan_references: number
  artifact_true_orphan_ids: string[]
  domain_schema: DomainSchemaReadiness[]
  expected_lineage_date: string | null
  canonical_execution_lineage_ready: boolean
  paper_shadow_lineage_ready: boolean
  legacy_retention_backlog_cohorts: number
  legacy_retention_progress_24h: number
  legacy_retention_stalled: boolean
  legacy_retention_audit: 'measured' | 'skipped_frozen_rollback_source' | 'skipped_legacy_unbound'
  d1_bytes: number | null
  d1_utilization: number | null
  capacity_status: StorageCapacityRow['status'] | 'unknown'
  capacity_error: string | null
  legacy_capacity_role: 'active_source' | 'frozen_rollback_source'
  blocking_capacity_domains: string[]
  capacity_domains: Array<{ domain: string; binding_name: string; utilization_pct: number; status: string }>
  capacity_runway: StorageCapacityRunway[]
  capacity_runway_alert_days: number
  capacity_runway_alert_domains: string[]
  capacity_runway_error: string | null
}

export async function runStorageHealthCheck(
  env: Pick<Bindings, 'DB'> & Partial<Bindings>,
): Promise<StorageHealthResult> {
  const opsDb = artifactOpsDb(env)
  const learningDb = databaseForDataDomain(env, 'learning')
  let capacityRows: StorageCapacityRow[] = []
  let capacityError: string | null = null
  const observedDate = paperExecutionDate().toLocaleDateString('en-CA', { timeZone: 'Asia/Taipei' })
  try {
    capacityRows = await collectStorageCapacityTelemetry(env, observedDate)
  } catch (error) {
    capacityError = error instanceof Error ? error.message : String(error)
  }
  // D7a: runway is observation only and never changes `healthy`.
  let capacityRunway: StorageCapacityRunway[] = []
  let capacityRunwayError: string | null = null
  if (capacityRows.length) {
    try {
      capacityRunway = await loadStorageCapacityRunway(env, capacityRows, observedDate)
    } catch (error) {
      capacityRunwayError = error instanceof Error ? error.message : String(error)
    }
  }
  const counts = await opsDb.prepare(`
    SELECT
      SUM(CASE WHEN status='integrity_blocked' THEN 1 ELSE 0 END) AS integrity_blocked,
      SUM(CASE WHEN status IN ('writing','validating') AND created_at < datetime('now','-24 hours') THEN 1 ELSE 0 END) AS cleanup_backlog_over_24h
    FROM run_artifacts
  `).first<any>()
  const dlq = await opsDb.prepare(`
    SELECT COUNT(*) AS count FROM artifact_cleanup_dlq WHERE status IN ('pending','running','blocked')
  `).first<any>()
  const allocatorSnapshots = await learningDb.prepare(`
    SELECT COUNT(*) AS row_count, COUNT(DISTINCT snapshot_date) AS date_count
      FROM allocator_ev_feature_snapshots
     WHERE snapshot_source='allocator_ev_asof_backfill_v2'
       AND as_of_guard IS NOT NULL
       AND LENGTH(TRIM(as_of_guard)) > 0
  `).first<any>()
  const allocatorSnapshotLifecycle = await learningDb.prepare(`
    SELECT
      SUM(CASE WHEN status='writing' AND updated_at < datetime('now','-2 hours') THEN 1 ELSE 0 END) AS incomplete_runs,
      (SELECT COUNT(*)
         FROM allocator_ev_feature_snapshot_staging s
         JOIN allocator_ev_snapshot_runs r ON r.run_id=s.run_id
        WHERE r.status IN ('writing','failed')
          AND r.updated_at < datetime('now','-7 days')) AS staging_orphans
      FROM allocator_ev_snapshot_runs
  `).first<any>()
  const hardReferences = await opsDb.prepare(`
    SELECT COUNT(*) AS drift_count
      FROM run_artifacts a
     WHERE a.hard_ref_count <> (
       SELECT COUNT(*) FROM artifact_hard_references r
        WHERE r.artifact_id=a.artifact_id AND r.active=1
     )
  `).first<any>()
  const hardReferenceReachability = await opsDb.prepare(`
    SELECT COUNT(*) active_references,
           SUM(CASE WHEN a.artifact_id IS NULL THEN 1 ELSE 0 END) true_orphan_references
      FROM artifact_hard_references r
      LEFT JOIN run_artifacts a ON a.artifact_id=r.artifact_id
     WHERE r.active=1
  `).first<any>()
  const hardReferenceOrphanIds = await opsDb.prepare(`
    SELECT DISTINCT r.artifact_id
      FROM artifact_hard_references r
      LEFT JOIN run_artifacts a ON a.artifact_id=r.artifact_id
     WHERE r.active=1 AND a.artifact_id IS NULL
     ORDER BY r.artifact_id
     LIMIT 25
  `).all<{ artifact_id: string }>()
  const domainSchema = await inspectSplitDomainSchemaReadiness(env)
  const expectedLineageDate = env.KV
    ? await resolveExpectedCompletedDataDate(env.KV, undefined, undefined, 14 * 60 + 35)
    : null
  let executionLineageReady = false
  let paperLineageReady = false
  if (expectedLineageDate) {
    const lineage = await opsDb.prepare(`
      SELECT domain, status, checksum_verified_at,
             ROW_NUMBER() OVER (PARTITION BY domain ORDER BY created_at DESC, artifact_id DESC) ordinal
        FROM run_artifacts
       WHERE business_date=?
         AND domain IN ('execution_daily_closure','paper_daily_closure')
    `).bind(expectedLineageDate).all<{
      domain: string
      status: string
      checksum_verified_at: string | null
      ordinal: number
    }>()
    for (const row of lineage.results ?? []) {
      if (Number(row.ordinal) !== 1) continue
      const ready = row.status === 'ready' && Boolean(row.checksum_verified_at)
      if (row.domain === 'execution_daily_closure') executionLineageReady = ready
      if (row.domain === 'paper_daily_closure') paperLineageReady = ready
    }
  }
  // Cutover and writer-epoch authority lives in the control plane
  // (DATA_DOMAIN_CONTROL_PLANE). The Ops copy is authoritative only after the
  // control-plane copy; the location var never falls back silently.
  const legacyFrozenRollbackSource = await legacyDatabaseFrozen(env)
  // The legacy retirement backlog is only measured while the legacy DB is
  // still an active source. A frozen rollback source receives no writes, so
  // its full-table EXISTS scans would only re-read the same frozen rows.
  const legacyDb = optionalLegacyDatabase(env)
  const legacyRetentionAudit: StorageHealthResult['legacy_retention_audit'] = !legacyDb
    ? 'skipped_legacy_unbound'
    : legacyFrozenRollbackSource ? 'skipped_frozen_rollback_source' : 'measured'
  // multi-d1-intentional-legacy-source: this audit measures the retirement
  // backlog remaining in DB; it must not read already-routed domain shards.
  const legacyRetention = legacyRetentionAudit !== 'measured' ? null : await legacyDb!.prepare(`
    SELECT
      (
        CASE WHEN EXISTS (SELECT 1 FROM strategy_decision_log WHERE context_id IS NULL LIMIT 1) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (
          SELECT 1 FROM screener_funnel_runs r
           WHERE NOT EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.run_id=r.run_id)
             AND r.run_id <> COALESCE((
               SELECT latest.run_id FROM screener_funnel_runs latest
                WHERE latest.date=r.date AND latest.status='success'
                ORDER BY latest.created_at DESC LIMIT 1
             ), '')
           LIMIT 1
        ) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (
          SELECT 1 FROM pending_buy_items i JOIN pending_buy_runs r ON r.id=i.run_id
           WHERE r.status='superseded' LIMIT 1
        ) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (
          SELECT 1 FROM paper_execution_events e JOIN pending_buy_runs r ON r.id=e.pending_run_id
           WHERE r.status='superseded'
             AND e.event_type IN ('pending_buy','debate','snapshot_audit','finlab_preview','finlab_execution_preview')
           LIMIT 1
        ) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (SELECT 1 FROM predictions WHERE prediction_date IS NULL LIMIT 1) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (SELECT 1 FROM dataset_snapshots WHERE kind='intraday_check_run_report' LIMIT 1) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (
          SELECT 1 FROM state_space_shadow_results WHERE run_date < date('now','-30 days') LIMIT 1
        ) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (
          SELECT 1
            FROM allocator_ev_snapshot_runs
           WHERE status IN ('writing','failed')
             AND updated_at < datetime('now','-7 days')
           LIMIT 1
        ) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (
          SELECT 1 FROM strategy_decision_log
           WHERE date < date('now','-90 days')
             AND context_id IS NOT NULL AND evidence_artifact_id IS NOT NULL
             AND (
               (LENGTH(COALESCE(context_json,'')) > 64 AND context_json NOT LIKE '%"archived_to_r2":true%') OR
               (LENGTH(COALESCE(evidence_json,'')) > 64 AND evidence_json NOT LIKE '%"archived_to_r2":true%')
             )
           LIMIT 1
        ) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (
          SELECT 1 FROM screener_funnel_items
           WHERE date < date('now','-90 days')
             AND LENGTH(COALESCE(evidence,'')) > 64
             AND evidence NOT LIKE '%"archived_to_r2":true%'
           LIMIT 1
        ) THEN 1 ELSE 0 END +
        CASE WHEN EXISTS (
          SELECT 1 FROM paper_execution_events
           WHERE trade_date < date('now','-90 days')
             AND LENGTH(COALESCE(detail_json,'')) > 64
             AND detail_json NOT LIKE '%"archived_to_r2":true%'
           LIMIT 1
        ) THEN 1 ELSE 0 END
      ) AS backlog_cohorts,
      ((SELECT COUNT(*) FROM run_artifacts
         WHERE domain LIKE 'legacy_%'
           AND status='ready'
           AND checksum_verified_at IS NOT NULL
           AND created_at >= datetime('now','-24 hours')) +
       (SELECT COUNT(*) FROM dataset_snapshots
         WHERE kind='d1_audit_json_archive'
           AND status='ready'
           AND created_at >= datetime('now','-24 hours'))) AS progress_24h
  `).first<any>()

  const legacyCapacity = capacityRows.find((row) => row.domain === 'legacy' && row.binding_name === 'DB')
  const d1Bytes = legacyCapacity?.used_bytes ?? null
  const utilization = d1Bytes == null ? null : d1Bytes / 10_000_000_000
  const capacityStatus = legacyCapacity?.status ?? 'unknown'
  // A frozen legacy rollback source is reported but never judged with the live domains.
  const judgedDomain = (domain: string) => !(domain === 'legacy' && legacyFrozenRollbackSource)
  const blockingCapacityDomains = capacityRows
    .filter((row) => (row.status === 'drain' || row.status === 'critical') && judgedDomain(row.domain))
    .map((row) => row.domain)
  const capacityRunwayAlertDomains = capacityRunway
    .filter((row) => judgedDomain(row.domain)
      && row.projected_days_to_critical_90pct != null
      && row.projected_days_to_critical_90pct < STORAGE_CAPACITY_RUNWAY_ALERT_DAYS)
    .map((row) => row.domain)
  const capacityDrain = blockingCapacityDomains.length > 0
  const integrityBlocked = Number(counts?.integrity_blocked ?? 0)
  const backlog = Number(counts?.cleanup_backlog_over_24h ?? 0)
  const dlqPending = Number(dlq?.count ?? 0)
  const allocatorSnapshotRows = Number(allocatorSnapshots?.row_count ?? 0)
  const allocatorSnapshotDates = Number(allocatorSnapshots?.date_count ?? 0)
  const allocatorSnapshotIncompleteRuns = Number(allocatorSnapshotLifecycle?.incomplete_runs ?? 0)
  const allocatorSnapshotStagingOrphans = Number(allocatorSnapshotLifecycle?.staging_orphans ?? 0)
  const artifactHardRefDrift = Number(hardReferences?.drift_count ?? 0)
  const artifactActiveReferences = Number(hardReferenceReachability?.active_references ?? 0)
  const artifactTrueOrphanReferences = Number(hardReferenceReachability?.true_orphan_references ?? 0)
  const domainSchemaReady = domainSchema.every((row) => row.ready)
  const legacyRetentionBacklog = Number(legacyRetention?.backlog_cohorts ?? 0)
  const legacyRetentionProgress24h = Number(legacyRetention?.progress_24h ?? 0)
  const legacyRetentionStalled = legacyRetentionBacklog > 0 && legacyRetentionProgress24h === 0
  return {
    enforcement_scope: 'scheduler_and_producer_admission',
    admission_control: true,
    blocks_storage_producers: true,
    blocks_trading_path: false,
    healthy: integrityBlocked === 0 && backlog === 0 && dlqPending === 0 &&
      allocatorSnapshotRows > 0 && allocatorSnapshotDates > 0 &&
      allocatorSnapshotIncompleteRuns === 0 && allocatorSnapshotStagingOrphans === 0 &&
      artifactHardRefDrift === 0 && artifactTrueOrphanReferences === 0 && domainSchemaReady &&
      (expectedLineageDate == null || (executionLineageReady && paperLineageReady)) &&
      (!legacyRetentionStalled || legacyFrozenRollbackSource) &&
      capacityError == null && capacityRows.length > 0 && !capacityDrain,
    integrity_blocked: integrityBlocked,
    cleanup_backlog_over_24h: backlog,
    dlq_pending: dlqPending,
    allocator_ev_snapshot_rows: allocatorSnapshotRows,
    allocator_ev_snapshot_dates: allocatorSnapshotDates,
    allocator_snapshot_incomplete_runs: allocatorSnapshotIncompleteRuns,
    allocator_snapshot_staging_orphans: allocatorSnapshotStagingOrphans,
    artifact_hard_ref_drift: artifactHardRefDrift,
    artifact_active_references: artifactActiveReferences,
    artifact_true_orphan_references: artifactTrueOrphanReferences,
    artifact_true_orphan_ids: (hardReferenceOrphanIds.results ?? []).map((row) => row.artifact_id),
    domain_schema: domainSchema,
    expected_lineage_date: expectedLineageDate,
    canonical_execution_lineage_ready: executionLineageReady,
    paper_shadow_lineage_ready: paperLineageReady,
    legacy_retention_backlog_cohorts: legacyRetentionBacklog,
    legacy_retention_progress_24h: legacyRetentionProgress24h,
    legacy_retention_stalled: legacyRetentionStalled,
    legacy_retention_audit: legacyRetentionAudit,
    d1_bytes: d1Bytes,
    d1_utilization: utilization,
    capacity_status: capacityStatus,
    capacity_error: capacityError,
    legacy_capacity_role: legacyFrozenRollbackSource
      ? 'frozen_rollback_source'
      : 'active_source',
    blocking_capacity_domains: blockingCapacityDomains,
    capacity_domains: capacityRows.map((row) => ({
      domain: row.domain,
      binding_name: row.binding_name,
      utilization_pct: row.utilization_pct,
      status: row.status,
    })),
    capacity_runway: capacityRunway,
    capacity_runway_alert_days: STORAGE_CAPACITY_RUNWAY_ALERT_DAYS,
    capacity_runway_alert_domains: capacityRunwayAlertDomains,
    capacity_runway_error: capacityRunwayError,
  }
}

export async function runCleanupDlqReplay(
  env: Pick<Bindings, 'DB' | 'ARTIFACTS'>,
  options: { limit?: number } = {},
): Promise<{ candidates: number; resolved: number; blocked: number }> {
  const limit = Math.max(1, Math.min(Math.floor(options.limit ?? 100), 500))
  const opsDb = artifactOpsDb(env)
  const { results } = await opsDb.prepare(`
    SELECT dlq_id, artifact_id
      FROM artifact_cleanup_dlq
     WHERE status IN ('pending','blocked')
       AND (next_attempt_at IS NULL OR next_attempt_at <= CURRENT_TIMESTAMP)
     ORDER BY created_at, dlq_id
     LIMIT ?
  `).bind(limit).all<{ dlq_id: string; artifact_id?: string | null }>()
  if (!(results ?? []).length) return { candidates: 0, resolved: 0, blocked: 0 }

  await runArtifactReconcile(env, { limit: Math.max(limit, 250) })
  let resolved = 0
  let blocked = 0
  for (const row of results ?? []) {
    const artifact = row.artifact_id
      ? await opsDb.prepare(`SELECT status FROM run_artifacts WHERE artifact_id=? LIMIT 1`)
        .bind(row.artifact_id).first<{ status?: string }>()
      : null
    if (artifact?.status === 'ready') {
      await opsDb.prepare(`
        UPDATE artifact_cleanup_dlq
           SET status='resolved', attempts=attempts+1, last_error=NULL, updated_at=CURRENT_TIMESTAMP
         WHERE dlq_id=?
      `).bind(row.dlq_id).run()
      resolved += 1
    } else {
      await opsDb.prepare(`
        UPDATE artifact_cleanup_dlq
           SET status='blocked', attempts=attempts+1,
               next_attempt_at=datetime('now', '+' || MIN(1440, 1 << MIN(attempts, 10)) || ' minutes'),
               updated_at=CURRENT_TIMESTAMP
         WHERE dlq_id=?
      `).bind(row.dlq_id).run()
      blocked += 1
    }
  }
  return { candidates: (results ?? []).length, resolved, blocked }
}

// Card #956 (P3 ops 956-ng): Additive PG-native SQL constants, builders & standalone advisory/row locks
// (SPEC concurrency rules #2-#5; D1 runtime untouched).
//
// Shared writers across batches:
//   - `ops.artifact_hard_references` & `ops.run_artifacts.hard_ref_count`:
//       * `worker/src/lib/allocatorEvFeatureArchive.ts` (956-b2, PR #928): `releaseArtifactHardReference` + `recomputeArtifactHardRefCount`
//       * `worker/src/lib/artifactLifecycle.ts` (956-ng): `retainArtifactHardReference`, `releaseArtifactHardReferencesByOwner`, `promoteCanonicalRun`,
//         `writeEvidenceArtifact` (`checkDeletionClaimBeforeWrite` + `upsertRunArtifactManifest`)
//       * `worker/src/lib/artifactExpiry.ts` (956-ng): `insertDeletionClaim`, `markPayloadDeleted`, `markDeletionClaimDone`
//       * `worker/src/lib/retentionColdRestamp.ts` (956-b3, PR #934) & `worker/src/lib/retentionOrphanArchives.ts` (956-b4, PR #944): `run_artifacts` writers
//     ALL writers/guards touching `artifact_hard_references` / `hard_ref_count` / `artifact_deletion_claims_v1`
//     MUST share `ops:artifact_hard_ref:<artifact_id>` byte-for-byte!
//   - `ops.canonical_run_heads`: `worker/src/lib/artifactLifecycle.ts` (sole writer; serialized via `ops:canonical_run_head:<logical_run_key>`).
//   - `ops.pipeline_runs`: `worker/src/lib/artifactLifecycle.ts`, `worker/src/lib/marketScreener.ts`.
//   - `ops.artifact_d1_scrub_queue`: `worker/src/lib/artifactLifecycle.ts`, `worker/src/lib/legacyEvidenceMigration.ts` (956-b4, PR #944).
//   - `ops.artifact_cleanup_dlq`: `worker/src/lib/artifactLifecycle.ts` (sole writer).
//   - `ops.screener_funnel_runs`, `ops.screener_funnel_items`, `learning.strategy_decision_log`, `paper.paper_execution_events`:
//     bounded scrub updates by single PK (`SCRUB_TARGETS` allowlist).
//
// Deadlock-free lock acquisition order:
//   1. `ARTIFACT_LIFECYCLE_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
//   2. `CANONICAL_RUN_HEAD_LOCK_PG_SQL` (`ops:canonical_run_head:<logical_run_key>`) — when promoting canonical run
//   3. `ARTIFACT_HARD_REF_LOCK_PG_SQL` (`ops:artifact_hard_ref:<artifact_id>`) — ALWAYS in sorted ascending `artifact_id` order
//   4. Standalone `FOR SHARE` guard selects / `FOR UPDATE` row locks before mutation statements.
//
// `writeEvidenceArtifact` transaction (after the R2 put + readback): 1 -> 3 -> `checkDeletionClaimBeforeWrite` again
// -> `upsertRunArtifactManifest`. The check before the R2 put stays, but it does not replace this one: the
// `artifact_delete_no_republish_v1` trigger cannot see a claim that another connection has not committed yet.
// `promoteCanonicalRun` transaction: 1 -> 2 -> `readCanonicalRunHeadForPromote` -> 3 for {new, previous} artifact
// -> 4 -> writes. The head must be read after lock 2.
export const ARTIFACT_LIFECYCLE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const ARTIFACT_HARD_REF_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:artifact_hard_ref:' || $1::text, 0))"
export const CANONICAL_RUN_HEAD_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:canonical_run_head:' || $1::text, 0))"
export const ARTIFACT_LIFECYCLE_HARD_REF_OWNER_ROW_LOCK_PG_SQL = `SELECT artifact_id
  FROM ops.artifact_hard_references
 WHERE owner_type = $1
   AND owner_id = $2
   AND active = 1
 ORDER BY artifact_id ASC
   FOR UPDATE`
export const ARTIFACT_LIFECYCLE_RUN_GUARD_FOR_SHARE_PG_SQL = `SELECT status
  FROM ops.pipeline_runs
 WHERE run_id = $1
   AND logical_run_key = $2
   FOR SHARE`
export const ARTIFACT_LIFECYCLE_ARTIFACT_GUARD_FOR_SHARE_PG_SQL = `SELECT status, checksum_verified_at
  FROM ops.run_artifacts
 WHERE artifact_id = $1
   FOR SHARE`

export function buildRunArtifactIntegrityAuditPgSql(includeBlocked: boolean): string {
  const statuses = includeBlocked
    ? "('ready', 'validating', 'integrity_blocked')"
    : "('ready', 'validating')"
  // Tie-breaker matches SQLite `idx_run_artifacts_retention(status, retain_until, pinned, legal_hold, hard_ref_count)` + rowid ASC.
  return `SELECT artifact_id, r2_key, checksum, status
  FROM ops.run_artifacts
 WHERE status IN ${statuses}
   AND NOT EXISTS (
     SELECT 1
       FROM ops.artifact_deletion_claims_v1 c
      WHERE c.artifact_id = ops.run_artifacts.artifact_id
   )
   AND payload_deleted_at IS NULL
 ORDER BY CASE WHEN checksum_verified_at IS NULL THEN 0 ELSE 1 END ASC,
          updated_at ASC,
          status ASC,
          retain_until ASC NULLS FIRST,
          pinned ASC,
          legal_hold ASC,
          hard_ref_count ASC,
          legacy_rowid ASC
 LIMIT $1`
}

export function buildSelectD1EvidenceScrubRowsPgSql(status: 'failed' | 'pending'): string {
  if (status !== 'failed' && status !== 'pending') {
    throw new Error(`artifact_lifecycle_pg_invalid_scrub_status:${String(status)}`)
  }
  // Tie-breaker matches SQLite `idx_artifact_d1_scrub_queue_status(status, next_attempt_at, created_at)` + rowid ASC.
  if (status === 'failed') {
    return `SELECT q.scrub_id, q.artifact_id, q.target_table, q.target_pk_column,
       q.target_pk_value, q.target_column, q.replacement_json,
       a.status AS artifact_status, a.checksum_verified_at
  FROM ops.artifact_d1_scrub_queue q
  LEFT JOIN ops.run_artifacts a ON a.artifact_id = q.artifact_id
 WHERE q.status = 'failed'
   AND q.next_attempt_at <= $1
 ORDER BY q.next_attempt_at ASC NULLS FIRST, q.created_at ASC, q.legacy_rowid ASC
 LIMIT $2`
  }
  return `SELECT q.scrub_id, q.artifact_id, q.target_table, q.target_pk_column,
       q.target_pk_value, q.target_column, q.replacement_json,
       a.status AS artifact_status, a.checksum_verified_at
  FROM ops.artifact_d1_scrub_queue q
  LEFT JOIN ops.run_artifacts a ON a.artifact_id = q.artifact_id
 WHERE q.status = 'pending'
   AND q.next_attempt_at IS NULL
 ORDER BY q.created_at ASC, q.legacy_rowid ASC
 LIMIT $1`
}

const PG_SCRUB_TARGET_SPEC: Record<
  string,
  { domain: 'learning' | 'ops' | 'paper'; pgSql: string }
> = {
  'strategy_decision_log:decision_id:context_json': {
    domain: 'learning',
    pgSql: `UPDATE learning.strategy_decision_log
   SET context_json = $1
 WHERE decision_id = $2`,
  },
  'strategy_decision_log:decision_id:evidence_json': {
    domain: 'learning',
    pgSql: `UPDATE learning.strategy_decision_log
   SET evidence_json = $1
 WHERE decision_id = $2`,
  },
  'screener_funnel_runs:run_id:metadata': {
    domain: 'ops',
    pgSql: `UPDATE ops.screener_funnel_runs
   SET metadata = $1
 WHERE run_id = $2`,
  },
  'screener_funnel_runs:run_id:debug_log': {
    domain: 'ops',
    pgSql: `UPDATE ops.screener_funnel_runs
   SET debug_log = $1
 WHERE run_id = $2`,
  },
  'screener_funnel_items:id:evidence': {
    domain: 'ops',
    pgSql: `UPDATE ops.screener_funnel_items
   SET evidence = $1
 WHERE id = $2::bigint`,
  },
  'paper_execution_events:id:detail_json': {
    domain: 'paper',
    pgSql: `UPDATE paper.paper_execution_events
   SET detail_json = $1
 WHERE id = $2::bigint`,
  },
}

export function buildScrubTargetUpdatePgSql(
  targetTable: string,
  targetPkColumn: string,
  targetColumn: string,
): { domain: 'learning' | 'ops' | 'paper'; pgSql: string } {
  const key = `${targetTable}:${targetPkColumn}:${targetColumn}`
  const spec = PG_SCRUB_TARGET_SPEC[key]
  if (!spec) {
    throw new Error(`unsafe_or_unverified_scrub_target:${key}`)
  }
  return spec
}

export const ARTIFACT_LIFECYCLE_PG_SQL = {
  retainHardReferenceUpsert: {
    statementKey: 'ops:write:0b0c0509d3b78d2c',
    pgSql: `INSERT INTO ops.artifact_hard_references (
  reference_id, artifact_id, owner_type, owner_id, active,
  created_at, released_at, updated_at
) VALUES (
  $1, $2, $3, $4, 1,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  NULL,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (owner_type, owner_id, artifact_id) DO UPDATE SET
  active = 1,
  released_at = NULL,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  retainHardReferenceRecomputeCount: {
    statementKey: 'ops:write:87bdfa63118bde0b',
    pgSql: `UPDATE ops.run_artifacts
   SET hard_ref_count = (
         SELECT COUNT(*)::bigint
           FROM ops.artifact_hard_references r
          WHERE r.artifact_id = ops.run_artifacts.artifact_id
            AND r.active = 1
       ),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $1`,
  },
  listActiveHardReferenceArtifactIdsByOwner: {
    statementKey: 'ops:read:6b50b348c695a0d3',
    pgSql: `SELECT DISTINCT artifact_id
  FROM ops.artifact_hard_references
 WHERE owner_type = $1
   AND owner_id = $2
   AND active = 1
 ORDER BY artifact_id ASC`,
  },
  releaseHardReferencesByOwnerUpdate: {
    statementKey: 'ops:write:ec4ee3825363e906',
    pgSql: `UPDATE ops.artifact_hard_references
   SET active = 0,
       released_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE owner_type = $1
   AND owner_id = $2
   AND active = 1`,
  },
  releaseHardReferencesByOwnerRecomputeCount: {
    statementKey: 'ops:write:766511ea539f6687',
    pgSql: `UPDATE ops.run_artifacts
   SET hard_ref_count = (
         SELECT COUNT(*)::bigint
           FROM ops.artifact_hard_references r
          WHERE r.artifact_id = ops.run_artifacts.artifact_id
            AND r.active = 1
       ),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $1`,
  },
  checkDeletionClaimBeforeWrite: {
    statementKey: 'ops:read:a0237677a87f0c0d',
    pgSql: `SELECT status
  FROM ops.artifact_deletion_claims_v1
 WHERE artifact_id = $1
    OR r2_key = $2
 ORDER BY CASE WHEN artifact_id = $1 THEN 0 ELSE 1 END ASC, legacy_rowid ASC`,
  },
  upsertRunArtifactManifest: {
    statementKey: 'ops:write:f1db77a0171f388a',
    pgSql: `INSERT INTO ops.run_artifacts (
  artifact_id, retention_class, status, domain, business_date,
  producer_run_id, canonical_run_id, r2_key, checksum, schema_version,
  row_count, byte_size, created_at, retain_until, pinned, legal_hold,
  hard_ref_count, checksum_verified_at, metadata_json, updated_at
) VALUES (
  $1, $2, 'ready', $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 0, 0, 0, $14, $15,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (artifact_id) DO UPDATE SET
  retention_class = EXCLUDED.retention_class,
  status = 'ready',
  domain = EXCLUDED.domain,
  business_date = EXCLUDED.business_date,
  producer_run_id = EXCLUDED.producer_run_id,
  canonical_run_id = COALESCE(EXCLUDED.canonical_run_id, ops.run_artifacts.canonical_run_id),
  r2_key = EXCLUDED.r2_key,
  checksum = EXCLUDED.checksum,
  schema_version = EXCLUDED.schema_version,
  row_count = EXCLUDED.row_count,
  byte_size = EXCLUDED.byte_size,
  retain_until = EXCLUDED.retain_until,
  checksum_verified_at = EXCLUDED.checksum_verified_at,
  payload_deleted_at = NULL,
  metadata_json = EXCLUDED.metadata_json,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  findReusablePipelineRun: {
    statementKey: 'ops:read:4dc057b0b51fb452',
    pgSql: `SELECT run_id
  FROM ops.pipeline_runs
 WHERE logical_run_key = $1
   AND input_fingerprint = $2
   AND code_version = $3
   AND config_version = $4
   AND status IN ('ready', 'canonical', 'superseded', 'reused')
 ORDER BY updated_at DESC, legacy_rowid ASC
 LIMIT 1`,
  },
  upsertPipelineRun: {
    statementKey: 'ops:write:e11bb2294b5c2ba1',
    pgSql: `INSERT INTO ops.pipeline_runs (
  run_id, logical_run_key, domain, business_date, market, mode, stage,
  status, input_fingerprint, code_version, config_version,
  reused_from_run_id, parent_run_ids_json, updated_at
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (run_id) DO UPDATE SET
  logical_run_key = EXCLUDED.logical_run_key,
  domain = EXCLUDED.domain,
  business_date = EXCLUDED.business_date,
  market = EXCLUDED.market,
  mode = EXCLUDED.mode,
  stage = EXCLUDED.stage,
  status = EXCLUDED.status,
  input_fingerprint = EXCLUDED.input_fingerprint,
  code_version = EXCLUDED.code_version,
  config_version = EXCLUDED.config_version,
  reused_from_run_id = EXCLUDED.reused_from_run_id,
  parent_run_ids_json = EXCLUDED.parent_run_ids_json,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  readPipelineRunForPromote: {
    statementKey: 'ops:read:dfb3b60459757ba0',
    pgSql: `SELECT status
  FROM ops.pipeline_runs
 WHERE run_id = $1
   AND logical_run_key = $2
 LIMIT 1`,
  },
  readRunArtifactForPromote: {
    statementKey: 'ops:read:9c33ac6f99f3b0cc',
    pgSql: `SELECT status, checksum_verified_at
  FROM ops.run_artifacts
 WHERE artifact_id = $1
 LIMIT 1`,
  },
  readCanonicalRunHeadForPromote: {
    statementKey: 'ops:read:d5093e3200220151',
    pgSql: `SELECT h.run_id, p.artifact_id
  FROM ops.canonical_run_heads h
  LEFT JOIN ops.pipeline_runs p ON p.run_id = h.run_id
 WHERE h.logical_run_key = $1
 LIMIT 1`,
  },
  supersedePreviousCanonicalRun: {
    statementKey: 'ops:write:b4f0af9053fa8972',
    pgSql: `UPDATE ops.pipeline_runs
   SET status = 'superseded',
       superseded_at = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE run_id = $2
   AND status = 'canonical'`,
  },
  markPipelineRunCanonical: {
    statementKey: 'ops:write:76943b2947c1eca6',
    pgSql: `UPDATE ops.pipeline_runs
   SET status = 'canonical',
       artifact_id = $1,
       supersedes_run_id = $2,
       canonical_at = $3,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE run_id = $4`,
  },
  upsertCanonicalRunHead: {
    statementKey: 'ops:write:b11419d55b66b962',
    pgSql: `INSERT INTO ops.canonical_run_heads (
  logical_run_key, run_id, previous_run_id, promoted_at, updated_at
) VALUES (
  $1, $2, $3, $4,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (logical_run_key) DO UPDATE SET
  run_id = EXCLUDED.run_id,
  previous_run_id = EXCLUDED.previous_run_id,
  promoted_at = EXCLUDED.promoted_at,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  retainCanonicalHeadHardReference: {
    statementKey: 'ops:write:b3029d4383a247f3',
    pgSql: `INSERT INTO ops.artifact_hard_references (
  reference_id, artifact_id, owner_type, owner_id, active,
  created_at, released_at, updated_at
) VALUES (
  $1, $2, 'canonical_run_head', $3, 1,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
  NULL,
  to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
)
ON CONFLICT (owner_type, owner_id, artifact_id) DO UPDATE SET
  active = 1,
  released_at = NULL,
  updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  promoteRecomputeNewArtifactHardRefCount: {
    statementKey: 'ops:write:5708ad0d579bdb54',
    pgSql: `UPDATE ops.run_artifacts
   SET hard_ref_count = (
         SELECT COUNT(*)::bigint
           FROM ops.artifact_hard_references r
          WHERE r.artifact_id = ops.run_artifacts.artifact_id
            AND r.active = 1
       ),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $1`,
  },
  releasePreviousCanonicalHeadHardReference: {
    statementKey: 'ops:write:7e4be7ce876a7c27',
    pgSql: `UPDATE ops.artifact_hard_references
   SET active = 0,
       released_at = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE owner_type = 'canonical_run_head'
   AND owner_id = $2
   AND artifact_id = $3
   AND active = 1`,
  },
  promoteRecomputePreviousArtifactHardRefCount: {
    statementKey: 'ops:write:183bfbeeabca91b9',
    pgSql: `UPDATE ops.run_artifacts
   SET hard_ref_count = (
         SELECT COUNT(*)::bigint
           FROM ops.artifact_hard_references r
          WHERE r.artifact_id = ops.run_artifacts.artifact_id
            AND r.active = 1
       ),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $1`,
  },
  markArtifactIntegrityBlockedMissing: {
    statementKey: 'ops:write:70e54f1d3fab2842',
    pgSql: `UPDATE ops.run_artifacts
   SET status = 'integrity_blocked',
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $1
   AND status <> 'payload_deleted'`,
  },
  markArtifactIntegrityBlockedMismatch: {
    statementKey: 'ops:write:d931917eb0802b4f',
    pgSql: `UPDATE ops.run_artifacts
   SET status = 'integrity_blocked',
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $1
   AND status <> 'payload_deleted'`,
  },
  markArtifactVerifiedReady: {
    statementKey: 'ops:write:7453624563ba56ac',
    pgSql: `UPDATE ops.run_artifacts
   SET status = 'ready',
       checksum_verified_at = COALESCE(
         checksum_verified_at,
         to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
       ),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $1
   AND status IN ('ready', 'validating', 'integrity_blocked')`,
  },
  markScrubQueueIntegrityBlocked: {
    statementKey: 'ops:write:573d187cf310d6df',
    pgSql: `UPDATE ops.artifact_d1_scrub_queue
   SET status = 'integrity_blocked',
       last_error = $1,
       attempts = attempts + 1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE scrub_id = $2`,
  },
  markScrubQueueComplete: {
    statementKey: 'ops:write:07878c186e17a55e',
    pgSql: `UPDATE ops.artifact_d1_scrub_queue
   SET status = 'complete',
       last_error = NULL,
       attempts = attempts + 1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE scrub_id = $1`,
  },
  markScrubQueueFailedWithBackoff: {
    statementKey: 'ops:write:ffa005fad73082e1',
    pgSql: `UPDATE ops.artifact_d1_scrub_queue
   SET status = 'failed',
       last_error = $1,
       attempts = attempts + 1,
       next_attempt_at = to_char(
         date_trunc('second', statement_timestamp() AT TIME ZONE 'UTC') + make_interval(
           mins => LEAST(
             60::bigint,
             CASE WHEN attempts < 0 THEN 0::bigint ELSE (1::bigint << LEAST(attempts, 5)::integer) END
           )::integer
         ),
         'YYYY-MM-DD HH24:MI:SS'
       ),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE scrub_id = $2`,
  },
  findArtifactManifestByR2Key: {
    statementKey: 'ops:read:de17b1f691c841a6',
    pgSql: `SELECT artifact_id
  FROM ops.run_artifacts
 WHERE r2_key = $1
 LIMIT 1`,
  },
  healthCheckRunArtifactCounts: {
    statementKey: 'ops:read:981988ab9fa44b50',
    pgSql: `SELECT
  SUM(CASE WHEN status = 'integrity_blocked' THEN 1 ELSE 0 END)::bigint AS integrity_blocked,
  SUM(CASE WHEN status IN ('writing', 'validating')
            AND created_at < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '24 hours', 'YYYY-MM-DD HH24:MI:SS')
           THEN 1 ELSE 0 END)::bigint AS cleanup_backlog_over_24h
  FROM ops.run_artifacts`,
  },
  healthCheckDlqPendingCount: {
    statementKey: 'ops:read:0ce931fb52e2e362',
    pgSql: `SELECT COUNT(*)::bigint AS count
  FROM ops.artifact_cleanup_dlq
 WHERE status IN ('pending', 'running', 'blocked')`,
  },
  healthCheckAllocatorSnapshots: {
    statementKey: 'learning:read:883a2fe3eb793b7a',
    pgSql: `SELECT COUNT(*)::bigint AS row_count,
       COUNT(DISTINCT snapshot_date)::bigint AS date_count
  FROM learning.allocator_ev_feature_snapshots
 WHERE snapshot_source = 'allocator_ev_asof_backfill_v2'
   AND as_of_guard IS NOT NULL
   AND char_length(btrim(as_of_guard)) > 0`,
  },
  healthCheckAllocatorSnapshotLifecycle: {
    statementKey: 'learning:read:ab1aee002975f66e',
    pgSql: `SELECT
  SUM(CASE WHEN status = 'writing'
            AND updated_at < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '2 hours', 'YYYY-MM-DD HH24:MI:SS')
           THEN 1 ELSE 0 END)::bigint AS incomplete_runs,
  (SELECT COUNT(*)::bigint
     FROM learning.allocator_ev_feature_snapshot_staging s
     JOIN learning.allocator_ev_snapshot_runs r ON r.run_id = s.run_id
    WHERE r.status IN ('writing', 'failed')
      AND r.updated_at < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '7 days', 'YYYY-MM-DD HH24:MI:SS')) AS staging_orphans
  FROM learning.allocator_ev_snapshot_runs`,
  },
  healthCheckHardRefDriftCount: {
    statementKey: 'ops:read:7f7121aa2f5610ea',
    pgSql: `SELECT COUNT(*)::bigint AS drift_count
  FROM ops.run_artifacts a
 WHERE a.hard_ref_count <> (
   SELECT COUNT(*)::bigint
     FROM ops.artifact_hard_references r
    WHERE r.artifact_id = a.artifact_id
      AND r.active = 1
 )`,
  },
  healthCheckHardRefReachability: {
    statementKey: 'ops:read:0e72233f87c492f2',
    pgSql: `SELECT COUNT(*)::bigint AS active_references,
       SUM(CASE WHEN a.artifact_id IS NULL THEN 1 ELSE 0 END)::bigint AS true_orphan_references
  FROM ops.artifact_hard_references r
  LEFT JOIN ops.run_artifacts a ON a.artifact_id = r.artifact_id
 WHERE r.active = 1`,
  },
  healthCheckHardRefOrphanIds: {
    statementKey: 'ops:read:3a22aef7c633ee83',
    pgSql: `SELECT DISTINCT r.artifact_id
  FROM ops.artifact_hard_references r
  LEFT JOIN ops.run_artifacts a ON a.artifact_id = r.artifact_id
 WHERE r.active = 1
   AND a.artifact_id IS NULL
 ORDER BY r.artifact_id ASC
 LIMIT 25`,
  },
  healthCheckDailyClosureLineage: {
    statementKey: 'ops:read:e453e336eb8ab414',
    pgSql: `SELECT domain, status, checksum_verified_at,
       ROW_NUMBER() OVER (PARTITION BY domain ORDER BY created_at DESC, artifact_id DESC)::bigint AS ordinal
  FROM ops.run_artifacts
 WHERE business_date = $1
   AND domain IN ('execution_daily_closure', 'paper_daily_closure')
 ORDER BY domain ASC, created_at DESC, artifact_id DESC`,
  },
  healthCheckLegacyRetentionBacklog: {
    statementKey: 'multi_domain:read:ece062f86b421bd5',
    pgSql: `SELECT
  (
    CASE WHEN EXISTS (SELECT 1 FROM learning.strategy_decision_log WHERE context_id IS NULL LIMIT 1) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (
      SELECT 1 FROM ops.screener_funnel_runs r
       WHERE NOT EXISTS (SELECT 1 FROM ops.canonical_run_heads h WHERE h.run_id = r.run_id)
         AND r.run_id <> COALESCE((
           SELECT latest.run_id FROM ops.screener_funnel_runs latest
            WHERE latest.date = r.date AND latest.status = 'success'
            ORDER BY latest.created_at DESC, latest.legacy_rowid ASC LIMIT 1
         ), '')
       LIMIT 1
    ) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (
      SELECT 1 FROM paper.pending_buy_items i JOIN paper.pending_buy_runs r ON r.id = i.run_id
       WHERE r.status = 'superseded' LIMIT 1
    ) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (
      SELECT 1 FROM paper.paper_execution_events e JOIN paper.pending_buy_runs r ON r.id = e.pending_run_id
       WHERE r.status = 'superseded'
         AND e.event_type IN ('pending_buy', 'debate', 'snapshot_audit', 'finlab_preview', 'finlab_execution_preview')
       LIMIT 1
    ) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (SELECT 1 FROM learning.predictions WHERE prediction_date IS NULL LIMIT 1) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (SELECT 1 FROM learning.dataset_snapshots WHERE kind = 'intraday_check_run_report' LIMIT 1) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (
      SELECT 1 FROM learning.state_space_shadow_results
       WHERE run_date < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '30 days', 'YYYY-MM-DD')
       LIMIT 1
    ) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (
      SELECT 1
        FROM learning.allocator_ev_snapshot_runs
       WHERE status IN ('writing', 'failed')
         AND updated_at < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '7 days', 'YYYY-MM-DD HH24:MI:SS')
       LIMIT 1
    ) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (
      SELECT 1 FROM learning.strategy_decision_log
       WHERE date < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '90 days', 'YYYY-MM-DD')
         AND context_id IS NOT NULL AND evidence_artifact_id IS NOT NULL
         AND (
           (char_length(COALESCE(context_json, '')) > 64 AND context_json NOT ILIKE '%"archived_to_r2":true%') OR
           (char_length(COALESCE(evidence_json, '')) > 64 AND evidence_json NOT ILIKE '%"archived_to_r2":true%')
         )
       LIMIT 1
    ) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (
      SELECT 1 FROM ops.screener_funnel_items
       WHERE date < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '90 days', 'YYYY-MM-DD')
         AND char_length(COALESCE(evidence, '')) > 64
         AND evidence NOT ILIKE '%"archived_to_r2":true%'
       LIMIT 1
    ) THEN 1 ELSE 0 END +
    CASE WHEN EXISTS (
      SELECT 1 FROM paper.paper_execution_events
       WHERE trade_date < to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '90 days', 'YYYY-MM-DD')
         AND char_length(COALESCE(detail_json, '')) > 64
         AND detail_json NOT ILIKE '%"archived_to_r2":true%'
       LIMIT 1
    ) THEN 1 ELSE 0 END
  )::bigint AS backlog_cohorts,
  ((SELECT COUNT(*)::bigint FROM ops.run_artifacts
     WHERE domain ILIKE 'legacy_%'
       AND status = 'ready'
       AND checksum_verified_at IS NOT NULL
       AND created_at >= to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '24 hours', 'YYYY-MM-DD HH24:MI:SS')) +
   (SELECT COUNT(*)::bigint FROM learning.dataset_snapshots
     WHERE kind = 'd1_audit_json_archive'
       AND status = 'ready'
       AND created_at >= to_char((statement_timestamp() AT TIME ZONE 'UTC') - interval '24 hours', 'YYYY-MM-DD HH24:MI:SS')))::bigint AS progress_24h`,
  },
  selectDueCleanupDlqRows: {
    statementKey: 'ops:read:966a177c18104381',
    pgSql: `SELECT dlq_id, artifact_id
  FROM ops.artifact_cleanup_dlq
 WHERE status IN ('pending', 'blocked')
   AND (next_attempt_at IS NULL OR next_attempt_at <= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
 ORDER BY created_at ASC, dlq_id ASC
 LIMIT $1`,
  },
  readArtifactStatusForDlqReplay: {
    statementKey: 'ops:read:27127307c5e639ed',
    pgSql: `SELECT status
  FROM ops.run_artifacts
 WHERE artifact_id = $1
 LIMIT 1`,
  },
  markCleanupDlqResolved: {
    statementKey: 'ops:write:c2c11f38b36dad3e',
    pgSql: `UPDATE ops.artifact_cleanup_dlq
   SET status = 'resolved',
       attempts = attempts + 1,
       last_error = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE dlq_id = $1`,
  },
  markCleanupDlqBlockedWithBackoff: {
    statementKey: 'ops:write:176e993de1b7a29a',
    pgSql: `UPDATE ops.artifact_cleanup_dlq
   SET status = 'blocked',
       attempts = attempts + 1,
       next_attempt_at = to_char(
         date_trunc('second', statement_timestamp() AT TIME ZONE 'UTC') + make_interval(
           mins => LEAST(
             1440::bigint,
             CASE WHEN attempts < 0 THEN 0::bigint ELSE (1::bigint << LEAST(attempts, 10)::integer) END
           )::integer
         ),
         'YYYY-MM-DD HH24:MI:SS'
       ),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE dlq_id = $1`,
  },
} as const
