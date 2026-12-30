import type { Bindings } from '../types'
import { activeDataDomains, shadowDatabaseForDataDomain } from './dataDomainRegistry'
import { inspectDataDomainCutoverReadiness } from './dataDomainCutoverReadiness'
import { inspectLatestEveningChainClosure } from './dataDomainShadowBackfillDrain'
import { requireLegacyShadowSource } from './legacyDatabase'

// Migration-era tool: reads the frozen legacy source; retired once the control plane moved to Ops.
const legacyShadowSource = (env: Parameters<typeof requireLegacyShadowSource>[0]) => requireLegacyShadowSource(env, 'data_domain_cutover_completion')

export const LEARNING_CUTOVER_CONFIRMATION = 'complete:learning' as const

export async function inspectLearningDataDomainCompletion(
  env: Pick<Bindings, 'DB' | 'KV' | 'LEARNING_DB'> & Partial<Bindings>,
) {
  const latestEveningChain = await inspectLatestEveningChainClosure(env.KV, env)
  const readiness = await inspectDataDomainCutoverReadiness(legacyShadowSource(env), 'learning', {
    upstreamTerminalReady: latestEveningChain.terminalSuccess,
    parityNotBefore: latestEveningChain.timestamp,
    learningTargetDb: shadowDatabaseForDataDomain(env, 'learning') ?? undefined,
  })
  const domain = readiness.domains[0] ?? null
  const active = activeDataDomains(env).has('learning')
  const strict = String(env.MULTI_D1_STRICT ?? '').trim().toLowerCase() === 'true'
  const blockers: string[] = []
  if (!active) blockers.push('learning_runtime_route_not_active')
  if (!strict) blockers.push('multi_d1_strict_not_enabled')
  if (!latestEveningChain.terminalSuccess) blockers.push('latest_evening_chain_not_terminal')
  if (!readiness.strict_enable_allowed || !domain?.cutover_ready) {
    blockers.push(...(domain?.blockers ?? ['learning_cutover_readiness_missing']))
  }
  if (!domain || !['shadow', 'read_cutover', 'write_cutover', 'complete'].includes(domain.cutover_status)) {
    blockers.push(`learning_cutover_state_invalid:${domain?.cutover_status ?? 'missing'}`)
  }
  return {
    schema_version: 'learning-data-domain-completion-preflight-v1' as const,
    ready: blockers.length === 0,
    blockers: [...new Set(blockers)],
    active,
    strict,
    latest_evening_chain: latestEveningChain,
    readiness,
    domain,
  }
}

export async function completeLearningDataDomainCutover(
  env: Pick<Bindings, 'DB' | 'KV' | 'LEARNING_DB'> & Partial<Bindings>,
) {
  const preflight = await inspectLearningDataDomainCompletion(env)
  if (!preflight.ready || !preflight.domain) {
    throw new Error(`learning_data_domain_completion_blocked:${preflight.blockers.join(',')}`)
  }
  if (
    preflight.domain.cutover_status === 'complete'
    && preflight.domain.current_writer_state === 'cutover'
  ) {
    return {
      schema_version: 'learning-data-domain-completion-v1' as const,
      transitioned: false,
      status: 'complete' as const,
      writer_state: 'cutover' as const,
      epoch: preflight.domain.current_writer_epoch,
      parity_checked_at: preflight.domain.aggregate_parity_checked_at,
      preflight,
    }
  }

  const expectedStatus = preflight.domain.cutover_status
  const expectedEpoch = Number(preflight.domain.current_writer_epoch)
  const parityCheckedAt = String(preflight.domain.aggregate_parity_checked_at ?? '')
  if (
    !['shadow', 'read_cutover', 'write_cutover'].includes(expectedStatus)
    || !Number.isSafeInteger(expectedEpoch)
    || expectedEpoch < 0
    || !Number.isFinite(Date.parse(parityCheckedAt))
  ) {
    throw new Error('learning_data_domain_completion_precondition_invalid')
  }

  const results = await legacyShadowSource(env).batch([
    legacyShadowSource(env).prepare(`
      SELECT json(CASE WHEN
        EXISTS (
          SELECT 1 FROM data_domain_cutovers
           WHERE domain='learning' AND status=? AND parity_checked_at=?
        )
        AND EXISTS (
          SELECT 1 FROM data_domain_writer_epochs
           WHERE domain='learning' AND writer_state='open' AND epoch=?
        )
        AND EXISTS (
          SELECT 1 FROM data_domain_cutover_probe_receipts
           WHERE domain='learning' AND status='passed' AND source_epoch=?
             AND parity_checked_at=?
             AND read_write_readback_passed=1
             AND rollback_restore_passed=1
        )
        THEN '{}' ELSE 'learning_cutover_completion_guard_failed' END) AS guard
    `).bind(expectedStatus, parityCheckedAt, expectedEpoch, expectedEpoch, parityCheckedAt),
    legacyShadowSource(env).prepare(`
      UPDATE data_domain_writer_epochs
         SET writer_state='cutover', updated_at=CURRENT_TIMESTAMP
       WHERE domain='learning' AND writer_state='open' AND epoch=?
    `).bind(expectedEpoch),
    legacyShadowSource(env).prepare(`
      UPDATE data_domain_cutovers
         SET status='complete', updated_at=CURRENT_TIMESTAMP
       WHERE domain='learning' AND status=? AND parity_checked_at=?
    `).bind(expectedStatus, parityCheckedAt),
  ])
  if (
    Number(results[1]?.meta?.changes ?? 0) !== 1
    || Number(results[2]?.meta?.changes ?? 0) !== 1
  ) throw new Error('learning_data_domain_completion_cas_failed')

  const [cutover, writer] = await Promise.all([
    legacyShadowSource(env).prepare(`
      SELECT status, parity_checked_at, updated_at
        FROM data_domain_cutovers WHERE domain='learning'
    `).first<{ status?: string; parity_checked_at?: string; updated_at?: string }>(),
    legacyShadowSource(env).prepare(`
      SELECT epoch, writer_state, updated_at
        FROM data_domain_writer_epochs WHERE domain='learning'
    `).first<{ epoch?: number | string; writer_state?: string; updated_at?: string }>(),
  ])
  if (
    cutover?.status !== 'complete'
    || cutover.parity_checked_at !== parityCheckedAt
    || writer?.writer_state !== 'cutover'
    || Number(writer.epoch) !== expectedEpoch
  ) throw new Error('learning_data_domain_completion_readback_failed')

  return {
    schema_version: 'learning-data-domain-completion-v1' as const,
    transitioned: true,
    status: 'complete' as const,
    writer_state: 'cutover' as const,
    epoch: expectedEpoch,
    parity_checked_at: parityCheckedAt,
    completed_at: cutover.updated_at ?? writer.updated_at ?? null,
    preflight,
  }
}

// Card #956 (P3 ops 956-b4): Additive PG-native SQL constants & concurrency lock contract
// (SPEC concurrency rules #2-#4; D1 runtime untouched).
// Shared advisory-lock writers on `ops:data_domain_formal_cutover:<domain>` (bound to `'learning'` here):
//   - worker/src/lib/dataDomainFormalCutover.ts (956-b2): completeFormalDataDomainCutover
//   - worker/src/lib/dataDomainCutoverCompletion.ts (956-b4): completeLearningDataDomainCutover
//   - worker/src/lib/dataDomainWriterEpoch.ts, dataDomainShadowBackfill.ts,
//     dataDomainShadowBackfillDrain.ts, legacyHotDataRetirement.ts (subsequent ops batches)
// Every PG transaction executing `completeLearningDataDomainCutover` MUST run as standalone
// statements BEFORE the guard and two CAS UPDATEs:
//   1. `DATA_DOMAIN_CUTOVER_COMPLETION_LOCK_TIMEOUT_PG_SQL` (`SET LOCAL lock_timeout = '5s'`)
//   2. `DATA_DOMAIN_CUTOVER_COMPLETION_LOCK_PG_SQL` (bound to `$1 = 'learning'`)
//   3. `DATA_DOMAIN_CUTOVER_COMPLETION_EPOCH_ROW_LOCK_PG_SQL` (`FOR UPDATE` on `ops.data_domain_writer_epochs`)
//   4. `DATA_DOMAIN_CUTOVER_COMPLETION_CUTOVER_ROW_LOCK_PG_SQL` (`FOR UPDATE` on `ops.data_domain_cutovers`)
//   5. `DATA_DOMAIN_CUTOVER_COMPLETION_PROBE_GUARD_FOR_SHARE_PG_SQL` (`FOR SHARE` on `ops.data_domain_cutover_probe_receipts`)
export const DATA_DOMAIN_CUTOVER_COMPLETION_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const DATA_DOMAIN_CUTOVER_COMPLETION_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:data_domain_formal_cutover:' || $1::text, 0))"
export const DATA_DOMAIN_CUTOVER_COMPLETION_EPOCH_ROW_LOCK_PG_SQL = `SELECT domain, epoch, writer_state
  FROM ops.data_domain_writer_epochs
 WHERE domain = 'learning'
 ORDER BY domain ASC
 FOR UPDATE`
export const DATA_DOMAIN_CUTOVER_COMPLETION_CUTOVER_ROW_LOCK_PG_SQL = `SELECT domain, status, parity_checked_at
  FROM ops.data_domain_cutovers
 WHERE domain = 'learning'
 ORDER BY domain ASC
 FOR UPDATE`
export const DATA_DOMAIN_CUTOVER_COMPLETION_PROBE_GUARD_FOR_SHARE_PG_SQL = `SELECT receipt_id, domain, status
  FROM ops.data_domain_cutover_probe_receipts
 WHERE domain = 'learning'
   AND status = 'passed'
   AND source_epoch = $1
   AND parity_checked_at = $2
   AND read_write_readback_passed = 1
   AND rollback_restore_passed = 1
 ORDER BY receipt_id ASC
 FOR SHARE`

export const DATA_DOMAIN_CUTOVER_COMPLETION_PG_SQL = {
  assertLearningCutoverCompletionGuard: {
    statementKey: 'ops:read:2e0d793e2cf36dc1',
    pgSql: `SELECT ((CASE WHEN
  EXISTS (
    SELECT 1 FROM ops.data_domain_cutovers
     WHERE domain = 'learning' AND status = $1 AND parity_checked_at = $2
  )
  AND EXISTS (
    SELECT 1 FROM ops.data_domain_writer_epochs
     WHERE domain = 'learning' AND writer_state = 'open' AND epoch = $3
  )
  AND EXISTS (
    SELECT 1 FROM ops.data_domain_cutover_probe_receipts
     WHERE domain = 'learning' AND status = 'passed' AND source_epoch = $4
       AND parity_checked_at = $5
       AND read_write_readback_passed = 1
       AND rollback_restore_passed = 1
  )
  THEN '{}' ELSE 'learning_cutover_completion_guard_failed' END)::json)::text AS guard`,
  },
  markLearningWriterEpochCutover: {
    statementKey: 'ops:write:e448fa7c89c36c55',
    pgSql: `UPDATE ops.data_domain_writer_epochs
   SET writer_state = 'cutover',
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE domain = 'learning' AND writer_state = 'open' AND epoch = $1`,
  },
  markLearningCutoverComplete: {
    statementKey: 'ops:write:4f33763b84e04533',
    pgSql: `UPDATE ops.data_domain_cutovers
   SET status = 'complete',
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE domain = 'learning' AND status = $1 AND parity_checked_at = $2`,
  },
  readbackLearningCutover: {
    statementKey: 'ops:read:95f070d113c07665',
    pgSql: `SELECT status, parity_checked_at, updated_at
  FROM ops.data_domain_cutovers
 WHERE domain = 'learning'`,
  },
  readbackLearningWriterEpoch: {
    statementKey: 'ops:read:959d8607d3f3dad0',
    pgSql: `SELECT epoch, writer_state, updated_at
  FROM ops.data_domain_writer_epochs
 WHERE domain = 'learning'`,
  },
} as const
