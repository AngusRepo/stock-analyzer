import { paperExecutionUUID } from './paperExecutionScope'
import { databaseForDataDomain } from './dataDomainRegistry'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
import type { Bindings } from '../types'

/** One fenced producer per TW date. Failed attempts cool down; successes are immutable. */
export async function runPremarketEvidenceStage<T>(env: Bindings, date: string, stage: string,
  read: () => Promise<T | null>, produce: (assertOwner: () => Promise<void>) => Promise<T>,
): Promise<T> {
  const db = databaseForDataDomain(env, 'ops')
  const owner = paperExecutionUUID()
  const key = `premarket_v2:${stage}`
  const existing = await read()
  if (existing) return existing
  const claimed = await withDomainTransaction(
    db,
    'ops',
    [advisoryLock('ops', `ops:premarket_evidence_stage:${date}:${key}`)],
    async () => {
      const acquired = await db.prepare(`
    INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status,
      attempt_count, lease_owner, lease_expires_at, queued_at, started_at, updated_at)
    VALUES (?, ?, ?, 'running', 1, ?, datetime('now', '+600 seconds'), CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
    ON CONFLICT(business_date, stage) DO UPDATE SET
      status='running', attempt_count=pipeline_stage_runs.attempt_count+1,
      lease_owner=excluded.lease_owner, lease_expires_at=excluded.lease_expires_at,
      started_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
    WHERE (pipeline_stage_runs.attempt_count < 3
      OR (pipeline_stage_runs.business_date='2026-10-12'
        AND pipeline_stage_runs.stage='premarket_v2:news-analyst'
        AND pipeline_stage_runs.attempt_count IN (3, 4)
        AND pipeline_stage_runs.status='error'
        AND pipeline_stage_runs.last_error='Error: premarket_wait:taifex-night'))
      AND pipeline_stage_runs.status != 'success'
      AND pipeline_stage_runs.lease_expires_at < CURRENT_TIMESTAMP
    RETURNING attempt_count
  `).bind(date, key, `${date}:${key}`, owner).first<{ attempt_count: number }>()
      if (!acquired) {
        // A crashed final attempt must terminate visibly rather than wait forever.
        await db.prepare(`UPDATE pipeline_stage_runs SET status='error', last_error='attempts_exhausted_after_lease_expiry',
      lease_owner=NULL, updated_at=CURRENT_TIMESTAMP WHERE business_date=? AND stage=?
      AND status='running' AND attempt_count>=3 AND lease_expires_at < CURRENT_TIMESTAMP`).bind(date, key).run()
        const state = await db.prepare(`SELECT status, attempt_count, lease_expires_at FROM pipeline_stage_runs
      WHERE business_date=? AND stage=?`).bind(date, key).first<any>()
        // Return, do not throw: a throw inside the PG transaction would roll the terminal status back.
        return { acquired: null, state }
      }
      return { acquired, state: null }
    },
  )
  if (!claimed.acquired) {
    const { state } = claimed
    throw new Error(`premarket_wait:${stage}:${state?.status ?? 'unknown'}:attempt=${state?.attempt_count ?? 0}:next=${state?.lease_expires_at ?? ''}`)
  }
  const claim = claimed.acquired
  const assertOwner = async () => {
    const active = await db.prepare(`SELECT 1 AS ok FROM pipeline_stage_runs WHERE business_date=? AND stage=?
      AND lease_owner=? AND status='running' AND lease_expires_at >= CURRENT_TIMESTAMP`)
      .bind(date, key, owner).first()
    if (!active) throw new Error(`premarket_lease_lost:${stage}`)
  }
  try {
    const result = await produce(assertOwner)
    await assertOwner()
    const done = await db.prepare(`UPDATE pipeline_stage_runs SET status='success', persisted_count=1,
      lease_owner=NULL, lease_expires_at=NULL, completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP, last_error=NULL
      WHERE business_date=? AND stage=? AND lease_owner=? AND status='running'
      RETURNING status`).bind(date, key, owner).first()
    if (!done) throw new Error(`premarket_lease_lost:${stage}`)
    return result
  } catch (error) {
    await db.prepare(`UPDATE pipeline_stage_runs SET status=?, last_error=?, lease_owner=NULL,
      lease_expires_at=datetime('now', '+600 seconds'), updated_at=CURRENT_TIMESTAMP
      WHERE business_date=? AND stage=? AND lease_owner=? AND status='running'`)
      .bind(claim.attempt_count >= 3 ? 'error' : 'waiting', String(error).slice(0, 900), date, key, owner).run()
    if (claim.attempt_count >= 3) throw new Error(`premarket_exhausted:${stage}:${String(error)}`)
    throw error
  }
}

// Card #956 (P3 ops 956-ng): Additive PG-native SQL constants (D1 runtime untouched).
// Shared writers across batches on `ops.pipeline_stage_runs`:
//   - worker/src/lib/premarketEvidenceStage.ts (956-ng): owns `stage = 'premarket_v2:*'` rows via single-row PK `(business_date, stage)` CAS.
//   - worker/src/lib/pipelineStageLease.ts, finlabCompletionOutbox.ts, postScreenerContinuation.ts,
//     postVerifyTaskCheckpoint.ts, screenerRecoveryWatchdog.ts (956-b1 / PR #904).
//   - worker/src/lib/premarketReadinessTickets.ts, strategyLearningRunState.ts (956-b2 / PR #928).
//   - worker/src/lib/pipelineBatchProgress.ts, pipelineL3SealAcceptance.ts, premarketEventChain.ts (956-b3 / PR #934).
//   - worker/src/lib/finlabStageProgress.ts, l1NoNewEntriesDay.ts, pipelineProgress.ts (956-b4 / PR #944).
//   - worker/src/lib/updateOrchestrator.ts, worker/scripts/postVerifyReceiptReconcile.ts.
// All 4 writes here are single-row PK `(business_date, stage)` atomic CAS statements; no cross-row predicate.
export const PREMARKET_EVIDENCE_STAGE_PG_SQL = {
  claimStageLease: {
    statementKey: 'ops:write:bd2bcae411d311eb',
    pgSql: `INSERT INTO ops.pipeline_stage_runs (
      business_date, stage, canonical_run_id, status,
      attempt_count, lease_owner, lease_expires_at, queued_at, started_at, updated_at
    ) VALUES (
      $1, $2, $3, 'running', 1, $4,
      to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '600 seconds', 'YYYY-MM-DD HH24:MI:SS'),
      to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    )
    ON CONFLICT (business_date, stage) DO UPDATE SET
      status = 'running',
      attempt_count = ops.pipeline_stage_runs.attempt_count + 1,
      lease_owner = EXCLUDED.lease_owner,
      lease_expires_at = EXCLUDED.lease_expires_at,
      started_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    WHERE (ops.pipeline_stage_runs.attempt_count < 3
      OR (ops.pipeline_stage_runs.business_date = '2026-10-12'
        AND ops.pipeline_stage_runs.stage = 'premarket_v2:news-analyst'
        AND ops.pipeline_stage_runs.attempt_count IN (3, 4)
        AND ops.pipeline_stage_runs.status = 'error'
        AND ops.pipeline_stage_runs.last_error = 'Error: premarket_wait:taifex-night'))
      AND ops.pipeline_stage_runs.status <> 'success'
      AND ops.pipeline_stage_runs.lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    RETURNING attempt_count`,
  },
  markExhaustedAfterLeaseExpiry: {
    statementKey: 'ops:write:5cb781603d712433',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'error',
       last_error = 'attempts_exhausted_after_lease_expiry',
       lease_owner = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $1
   AND stage = $2
   AND status = 'running'
   AND attempt_count >= 3
   AND lease_expires_at < to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  readStageState: {
    statementKey: 'ops:read:bae75d47c3a6dfe0',
    pgSql: `SELECT status, attempt_count, lease_expires_at
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = $2`,
  },
  assertLeaseOwner: {
    statementKey: 'ops:read:fedffd487e470ab0',
    pgSql: `SELECT 1::bigint AS ok
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1
   AND stage = $2
   AND lease_owner = $3
   AND status = 'running'
   AND lease_expires_at >= to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`,
  },
  markStageSuccess: {
    statementKey: 'ops:write:11e912416e17dfa6',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = 'success',
       persisted_count = 1,
       lease_owner = NULL,
       lease_expires_at = NULL,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       last_error = NULL
 WHERE business_date = $1
   AND stage = $2
   AND lease_owner = $3
   AND status = 'running'
 RETURNING status`,
  },
  markStageFailureOrWaiting: {
    statementKey: 'ops:write:91d33f3605632987',
    pgSql: `UPDATE ops.pipeline_stage_runs
   SET status = $1,
       last_error = $2,
       lease_owner = NULL,
       lease_expires_at = to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '600 seconds', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE business_date = $3
   AND stage = $4
   AND lease_owner = $5
   AND status = 'running'`,
  },
} as const
