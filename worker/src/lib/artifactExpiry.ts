import { paperExecutionDate, paperExecutionNow, paperExecutionUUID } from './paperExecutionScope'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'

const ELIGIBLE = `a.status='ready' AND a.payload_deleted_at IS NULL AND a.retain_until IS NOT NULL
  AND datetime(a.retain_until)<=datetime(?) AND a.pinned=0 AND a.legal_hold=0 AND a.hard_ref_count=0
  AND a.checksum_verified_at IS NOT NULL
  AND NOT EXISTS(SELECT 1 FROM artifact_hard_references r WHERE r.artifact_id=a.artifact_id AND r.active=1)`
const LEASE_MS = 120_000
export type ArtifactExpiryOptions = {now?:string;limit?:number;budgetMs?:number;clock?:()=>number}
export type ArtifactExpiryResult = {
  candidates:number;claimed:number;deleted:number;failed:number;skipped:number;budget_exhausted:boolean;has_more:boolean;errors:string[]
  status?: 'skipped'
  skip_reason?: string
  pg_domains?: string[]
}
type Candidate = {artifact_id:string;r2_key:string;checksum:string;scheduled_at:string}

/** A page is retryable across process death and either R2/D1 response loss. No reference can attach after claim. */
export async function sweepExpiredArtifacts(db: D1Database, r2: {delete(key:string):Promise<unknown>},
  options: ArtifactExpiryOptions = {}): Promise<ArtifactExpiryResult> {
  const now = new Date(options.now ?? paperExecutionDate().toISOString()).toISOString()
  const limit = Math.max(1,Math.min(1000,Math.floor(options.limit ?? 250)))
  const clock = options.clock ?? paperExecutionNow, started = clock()
  const budget = Math.max(1,Math.min(60_000,Math.floor(options.budgetMs ?? 25_000)))
  if (![limit,budget].every(Number.isFinite)) throw new Error('artifact_expiry_budget_invalid')
  // Query each indexed queue once. Updating a failed claim's scheduling time prevents a bad oldest object pinning the head.
  const retries = (await db.prepare(`SELECT artifact_id,r2_key,checksum,COALESCE(last_attempt_at,claimed_at) scheduled_at
    FROM artifact_deletion_claims_v1 WHERE status='pending' AND next_attempt_at<=? AND lease_until<=?
    ORDER BY next_attempt_at,artifact_id LIMIT ?`).bind(now,now,limit).all<Candidate>()).results ?? []
  const fresh = (await db.prepare(`SELECT a.artifact_id,a.r2_key,a.checksum,a.retain_until scheduled_at FROM run_artifacts a
    WHERE ${ELIGIBLE} AND NOT EXISTS(SELECT 1 FROM artifact_deletion_claims_v1 c WHERE c.artifact_id=a.artifact_id)
    ORDER BY a.retain_until,a.artifact_id LIMIT ?`).bind(now,limit).all<Candidate>()).results ?? []
  // Reserve progress for both queues: a large old fresh backlog must not starve a claimed R2 retry.
  const candidates:Candidate[]=[]
  for (let i=0;candidates.length<limit && (i<retries.length || i<fresh.length);i++) {
    if (i<retries.length) candidates.push(retries[i])
    if (candidates.length<limit && i<fresh.length) candidates.push(fresh[i])
  }
  const result:ArtifactExpiryResult = {candidates:candidates.length,claimed:0,deleted:0,failed:0,skipped:0,
    budget_exhausted:false,has_more:retries.length+fresh.length>candidates.length || fresh.length===limit || retries.length===limit,errors:[]}
  for (const row of candidates) {
    if (clock()-started>=budget) {result.budget_exhausted=true;result.has_more=true;break}
    const owner = paperExecutionUUID()
    // Wall clock advances within this invocation even when tests pin the starting business time.
    const attemptAt = new Date(Date.parse(now)+Math.max(0,clock()-started)).toISOString()
    const leaseUntil = new Date(Date.parse(attemptAt)+LEASE_MS).toISOString()
    try {
      // The predicate is rechecked atomically AFTER candidate selection. An insert-first reference wins this race.
      const claimed = await withDomainTransaction(
        db,
        'ops',
        [advisoryLock('ops', `ops:artifact_hard_ref:${row.artifact_id}`)],
        async () => {
          await db.prepare(`INSERT INTO artifact_deletion_claims_v1
        (artifact_id,r2_key,checksum,status,lease_until,next_attempt_at,claimed_at)
        SELECT a.artifact_id,a.r2_key,a.checksum,'pending',?,?,? FROM run_artifacts a
        WHERE ${ELIGIBLE} AND a.artifact_id=? AND a.r2_key=? AND a.checksum=?
          AND NOT EXISTS(SELECT 1 FROM artifact_deletion_claims_v1 c WHERE c.artifact_id=a.artifact_id)`)
            .bind(attemptAt,attemptAt,attemptAt,attemptAt,row.artifact_id,row.r2_key,row.checksum).run()
          return db.prepare(`UPDATE artifact_deletion_claims_v1 SET owner_id=?,lease_until=?,
        last_attempt_at=?,attempts=attempts+1,last_error=NULL
        WHERE artifact_id=? AND r2_key=? AND checksum=? AND status='pending' AND lease_until<=? AND next_attempt_at<=?
        RETURNING attempts`).bind(owner,leaseUntil,attemptAt,row.artifact_id,row.r2_key,row.checksum,attemptAt,attemptAt)
            .first<{attempts:number}>()
        },
      )
      if (!claimed) {result.skipped++;continue}
      result.claimed++
      await r2.delete(row.r2_key)
      // Both metadata records settle atomically under the same per-artifact lock (R2 delete runs outside PG tx).
      const done = await withDomainTransaction(
        db,
        'ops',
        [advisoryLock('ops', `ops:artifact_hard_ref:${row.artifact_id}`)],
        async () => {
          await db.batch([
            db.prepare(`UPDATE run_artifacts SET status='payload_deleted',payload_deleted_at=?,updated_at=CURRENT_TIMESTAMP
          WHERE artifact_id=? AND r2_key=? AND checksum=? AND EXISTS(SELECT 1 FROM artifact_deletion_claims_v1 c
            WHERE c.artifact_id=run_artifacts.artifact_id AND c.status='pending' AND c.owner_id=?)`)
              .bind(attemptAt,row.artifact_id,row.r2_key,row.checksum,owner),
            db.prepare(`UPDATE artifact_deletion_claims_v1 SET status='done',completed_at=?,owner_id=NULL,
          lease_until=?,last_error=NULL WHERE artifact_id=? AND owner_id=? AND status='pending'
          AND EXISTS(SELECT 1 FROM run_artifacts a WHERE a.artifact_id=artifact_deletion_claims_v1.artifact_id
            AND a.status='payload_deleted' AND a.r2_key=artifact_deletion_claims_v1.r2_key AND a.checksum=artifact_deletion_claims_v1.checksum)`)
              .bind(attemptAt,attemptAt,row.artifact_id,owner),
          ])
          return db.prepare(`SELECT status FROM artifact_deletion_claims_v1 WHERE artifact_id=?`)
            .bind(row.artifact_id).first<{status:string}>()
        },
      )
      if (done?.status!=='done') throw new Error('artifact_expiry_completion_not_owned')
      result.deleted++
    } catch (error) {
      const done = await db.prepare(`SELECT status FROM artifact_deletion_claims_v1 WHERE artifact_id=?`)
        .bind(row.artifact_id).first<{status:string}>()
      if (done?.status==='done') {result.deleted++;continue}
      const message = String(error).slice(0,1000)
      await db.prepare(`UPDATE artifact_deletion_claims_v1 SET owner_id=NULL,lease_until=?,last_error=?,
        next_attempt_at=strftime('%Y-%m-%dT%H:%M:%fZ',?,'+' || MIN(3600,30*(1 << MIN(attempts,7))) || ' seconds')
        WHERE artifact_id=? AND owner_id=? AND status='pending'`)
        .bind(attemptAt,message,attemptAt,row.artifact_id,owner).run()
      result.failed++;result.has_more=true;result.errors.push(row.artifact_id+':'+message)
    }
  }
  // Backoff/leased work is still backlog, even when no object is due in this invocation.
  result.has_more = Boolean(await db.prepare(`SELECT 1 pending FROM artifact_deletion_claims_v1 WHERE status='pending'
    UNION ALL SELECT 1 FROM run_artifacts a WHERE ${ELIGIBLE}
      AND NOT EXISTS(SELECT 1 FROM artifact_deletion_claims_v1 c WHERE c.artifact_id=a.artifact_id) LIMIT 1`)
    .bind(now).first())
  return result
}

// Card #956 (P3 ops 956-ng): Additive PG-native SQL constants & standalone advisory/row locks
// (SPEC concurrency rules #2-#5; D1 runtime untouched).
// Shared lock key `ops:artifact_hard_ref:<artifact_id>` MUST match byte-for-byte across ALL
// writers/guards coordinating `ops.artifact_hard_references`, `ops.run_artifacts.hard_ref_count`,
// and `ops.artifact_deletion_claims_v1`:
//   - `worker/src/lib/allocatorEvFeatureArchive.ts` (956-b2, PR #928): `releaseArtifactHardReference` + `recomputeArtifactHardRefCount`
//   - `worker/src/lib/artifactLifecycle.ts` (956-ng): `retainArtifactHardReference`, `releaseArtifactHardReferencesByOwner`, `promoteCanonicalRun`,
//     `writeEvidenceArtifact` (`upsertRunArtifactManifest`)
//   - `worker/src/lib/artifactExpiry.ts` (956-ng): `insertDeletionClaim` (`ops:write:b096a3533adc55c8`),
//     `markPayloadDeleted` (`ops:write:0867016c73cc3934`), `markDeletionClaimDone` (`ops:write:1e1cd8705ef7aacd`)
// Deadlock-free lock order per artifact transaction:
//   1. `ARTIFACT_EXPIRY_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
//   2. `ARTIFACT_EXPIRY_LOCK_PG_SQL` (`pg_advisory_xact_lock(hashtextextended('ops:artifact_hard_ref:' || $1::text, 0))`)
//   3. Standalone `FOR UPDATE` row locks (`ops.run_artifacts` then `ops.artifact_deletion_claims_v1`) before settlement updates.
// `insertDeletionClaim` also needs step 3 (`ARTIFACT_EXPIRY_ARTIFACT_ROW_LOCK_PG_SQL`) as its own statement before the
// INSERT ... SELECT: single-row `run_artifacts` writers that do not take the advisory lock (`verifyArtifactObject`,
// `retentionColdRestamp.ts`, `retentionOrphanArchives.ts`) may be changing `status` / `retain_until` right now.
// The R2 delete runs between the claim transaction and the settlement transaction, never inside either.
export const ARTIFACT_EXPIRY_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const ARTIFACT_EXPIRY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:artifact_hard_ref:' || $1::text, 0))"
export const ARTIFACT_EXPIRY_ARTIFACT_ROW_LOCK_PG_SQL = `SELECT artifact_id, status, hard_ref_count
  FROM ops.run_artifacts
 WHERE artifact_id = $1
   FOR UPDATE`
export const ARTIFACT_EXPIRY_CLAIM_ROW_LOCK_PG_SQL = `SELECT artifact_id, status, owner_id
  FROM ops.artifact_deletion_claims_v1
 WHERE artifact_id = $1
   FOR UPDATE`

const ELIGIBLE_PG_SQL = `a.status = 'ready' AND a.payload_deleted_at IS NULL AND a.retain_until IS NOT NULL
  AND sv_compat.sqlite_datetime(a.retain_until) <= sv_compat.sqlite_datetime($1)
  AND a.pinned = 0 AND a.legal_hold = 0 AND a.hard_ref_count = 0
  AND a.checksum_verified_at IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM ops.artifact_hard_references r WHERE r.artifact_id = a.artifact_id AND r.active = 1)`

const ELIGIBLE_INSERT_CLAIM_PG_SQL = `a.status = 'ready' AND a.payload_deleted_at IS NULL AND a.retain_until IS NOT NULL
  AND sv_compat.sqlite_datetime(a.retain_until) <= sv_compat.sqlite_datetime($4)
  AND a.pinned = 0 AND a.legal_hold = 0 AND a.hard_ref_count = 0
  AND a.checksum_verified_at IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM ops.artifact_hard_references r WHERE r.artifact_id = a.artifact_id AND r.active = 1)`

export const ARTIFACT_EXPIRY_PG_SQL = {
  selectDueRetryClaims: {
    statementKey: 'ops:read:6e0ec0300f1e6a8c',
    pgSql: `SELECT artifact_id, r2_key, checksum, COALESCE(last_attempt_at, claimed_at) AS scheduled_at
  FROM ops.artifact_deletion_claims_v1
 WHERE status = 'pending'
   AND next_attempt_at <= $1
   AND lease_until <= $2
 ORDER BY next_attempt_at ASC, artifact_id ASC
 LIMIT $3`,
  },
  selectFreshCandidates: {
    statementKey: 'ops:read:52dae8255cde2f40',
    pgSql: `SELECT a.artifact_id, a.r2_key, a.checksum, a.retain_until AS scheduled_at
  FROM ops.run_artifacts a
 WHERE ${ELIGIBLE_PG_SQL}
   AND NOT EXISTS (SELECT 1 FROM ops.artifact_deletion_claims_v1 c WHERE c.artifact_id = a.artifact_id)
 ORDER BY a.retain_until ASC, a.artifact_id ASC
 LIMIT $2`,
  },
  insertDeletionClaim: {
    statementKey: 'ops:write:b096a3533adc55c8',
    pgSql: `INSERT INTO ops.artifact_deletion_claims_v1 (
  artifact_id, r2_key, checksum, status, lease_until, next_attempt_at, claimed_at
)
SELECT a.artifact_id, a.r2_key, a.checksum, 'pending', $1, $2, $3
  FROM ops.run_artifacts a
 WHERE ${ELIGIBLE_INSERT_CLAIM_PG_SQL}
   AND a.artifact_id = $5
   AND a.r2_key = $6
   AND a.checksum = $7
   AND NOT EXISTS (SELECT 1 FROM ops.artifact_deletion_claims_v1 c WHERE c.artifact_id = a.artifact_id)`,
  },
  claimDeletionLease: {
    statementKey: 'ops:write:7e8a07716c78c2c4',
    pgSql: `UPDATE ops.artifact_deletion_claims_v1
   SET owner_id = $1,
       lease_until = $2,
       last_attempt_at = $3,
       attempts = attempts + 1,
       last_error = NULL
 WHERE artifact_id = $4
   AND r2_key = $5
   AND checksum = $6
   AND status = 'pending'
   AND lease_until <= $7
   AND next_attempt_at <= $8
 RETURNING attempts`,
  },
  markPayloadDeleted: {
    statementKey: 'ops:write:0867016c73cc3934',
    pgSql: `UPDATE ops.run_artifacts
   SET status = 'payload_deleted',
       payload_deleted_at = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE artifact_id = $2
   AND r2_key = $3
   AND checksum = $4
   AND EXISTS (
     SELECT 1
       FROM ops.artifact_deletion_claims_v1 c
      WHERE c.artifact_id = ops.run_artifacts.artifact_id
        AND c.status = 'pending'
        AND c.owner_id = $5
   )`,
  },
  markDeletionClaimDone: {
    statementKey: 'ops:write:1e1cd8705ef7aacd',
    pgSql: `UPDATE ops.artifact_deletion_claims_v1
   SET status = 'done',
       completed_at = $1,
       owner_id = NULL,
       lease_until = $2,
       last_error = NULL
 WHERE artifact_id = $3
   AND owner_id = $4
   AND status = 'pending'
   AND EXISTS (
     SELECT 1
       FROM ops.run_artifacts a
      WHERE a.artifact_id = ops.artifact_deletion_claims_v1.artifact_id
        AND a.status = 'payload_deleted'
        AND a.r2_key = ops.artifact_deletion_claims_v1.r2_key
        AND a.checksum = ops.artifact_deletion_claims_v1.checksum
   )`,
  },
  readDeletionClaimStatusAfterCommit: {
    statementKey: 'ops:read:bc6b24dcabd638fa',
    pgSql: `SELECT status
  FROM ops.artifact_deletion_claims_v1
 WHERE artifact_id = $1`,
  },
  readDeletionClaimStatusOnError: {
    statementKey: 'ops:read:888a2ac78bd5a101',
    pgSql: `SELECT status
  FROM ops.artifact_deletion_claims_v1
 WHERE artifact_id = $1`,
  },
  markDeletionAttemptFailed: {
    statementKey: 'ops:write:cedd9e1888b04ae4',
    pgSql: `UPDATE ops.artifact_deletion_claims_v1
   SET owner_id = NULL,
       lease_until = $1,
       last_error = $2,
       next_attempt_at = to_char(
         (CASE
            WHEN $3 ~ '(?:[Zz]|[+-][0-9]{2}:[0-9]{2})$' THEN ($3::timestamptz AT TIME ZONE 'UTC')
            ELSE $3::timestamp
          END) + make_interval(
            secs => LEAST(
              3600::bigint,
              30::bigint * CASE WHEN attempts < 0 THEN 0::bigint ELSE (1::bigint << LEAST(attempts, 7)::integer) END
            )::double precision
          ),
         'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'
       )
 WHERE artifact_id = $4
   AND owner_id = $5
   AND status = 'pending'`,
  },
  hasMoreBacklog: {
    statementKey: 'ops:read:f6b15819c0a8736b',
    pgSql: `SELECT 1::bigint AS pending
  FROM ops.artifact_deletion_claims_v1
 WHERE status = 'pending'
UNION ALL
SELECT 1::bigint AS pending
  FROM ops.run_artifacts a
 WHERE ${ELIGIBLE_PG_SQL}
   AND NOT EXISTS (SELECT 1 FROM ops.artifact_deletion_claims_v1 c WHERE c.artifact_id = a.artifact_id)
 LIMIT 1`,
  },
} as const
