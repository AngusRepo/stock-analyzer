import type { Bindings } from '../types'
import { inspectDataDomainCutoverReadiness } from './dataDomainCutoverReadiness'
import {
  activeDataDomains,
  DATA_DOMAINS,
  shadowDatabaseForDataDomain,
  type DataDomain,
} from './dataDomainRegistry'
import { inspectActiveDataDomainOwnerProof } from './dataDomainActiveOwnerProof'
import { inspectLatestEveningChainClosure } from './dataDomainShadowBackfillDrain'
import { requireLegacyShadowSource } from './legacyDatabase'

// Migration-era tool: reads the frozen legacy source; retired once the control plane moved to Ops.
const legacyShadowSource = (env: Parameters<typeof requireLegacyShadowSource>[0]) => requireLegacyShadowSource(env, 'data_domain_formal_cutover')

export function formalDataDomainCutoverConfirmation(domain: DataDomain): string {
  return `COMPLETE_DATA_DOMAIN_CUTOVER:${domain}`
}

export function parseFormalDataDomain(raw: string): DataDomain {
  const domain = raw.trim().toLowerCase() as DataDomain
  if (!DATA_DOMAINS.includes(domain)) throw new Error(`invalid_data_domain:${raw}`)
  return domain
}

export async function inspectFormalDataDomainCutover(
  env: Bindings,
  domain: DataDomain,
) {
  const active = activeDataDomains(env).has(domain)
  const latestEveningChain = await inspectLatestEveningChainClosure(env.KV, env)
  const activeOwnerProof = active
    ? await inspectActiveDataDomainOwnerProof(env, domain, latestEveningChain)
    : null
  const strict = String(env.MULTI_D1_STRICT ?? '').trim().toLowerCase() === 'true'
  const readiness = await inspectDataDomainCutoverReadiness(legacyShadowSource(env), domain, {
    upstreamTerminalReady: latestEveningChain.terminalSuccess,
    parityNotBefore: activeOwnerProof?.ready ? null : latestEveningChain.timestamp,
    learningTargetDb: domain === 'learning'
      ? shadowDatabaseForDataDomain(env, 'learning') ?? undefined
      : undefined,
  })
  const item = readiness.domains[0] ?? null
  const blockers: string[] = []
  if (!active) blockers.push(`${domain}_runtime_route_not_active`)
  if (!strict) blockers.push('multi_d1_strict_not_enabled')
  if (!latestEveningChain.terminalSuccess) blockers.push('latest_evening_chain_not_terminal')
  const finalized = item?.cutover_status === 'complete' && item.current_writer_state === 'cutover'
  if (activeOwnerProof?.required && !activeOwnerProof.ready) {
    blockers.push(...activeOwnerProof.blockers)
  }
  if (!item?.cutover_ready) blockers.push(...(
    finalized ? item.contract_blockers : item?.blockers ?? [`${domain}_cutover_readiness_missing`]
  ))
  if (!item || !['shadow', 'read_cutover', 'write_cutover', 'complete'].includes(item.cutover_status)) {
    blockers.push(`${domain}_cutover_state_invalid:${item?.cutover_status ?? 'missing'}`)
  }
  return {
    schema_version: 'formal-data-domain-cutover-preflight-v1' as const,
    domain,
    ready: blockers.length === 0,
    blockers: [...new Set(blockers)],
    active,
    strict,
    latest_evening_chain: latestEveningChain,
    active_owner_proof: activeOwnerProof,
    readiness,
    item,
  }
}

export async function completeFormalDataDomainCutover(
  env: Bindings,
  domain: DataDomain,
) {
  const preflight = await inspectFormalDataDomainCutover(env, domain)
  if (!preflight.ready || !preflight.item) {
    throw new Error(`formal_data_domain_cutover_blocked:${domain}:${preflight.blockers.join(',')}`)
  }
  if (
    preflight.item.cutover_status === 'complete'
    && preflight.item.current_writer_state === 'cutover'
  ) {
    return { transitioned: false, status: 'complete' as const, preflight }
  }
  const expectedStatus = preflight.item.cutover_status
  const expectedEpoch = Number(preflight.item.current_writer_epoch)
  const parityCheckedAt = String(preflight.item.aggregate_parity_checked_at ?? '')
  if (
    !['shadow', 'read_cutover', 'write_cutover'].includes(expectedStatus)
    || !Number.isSafeInteger(expectedEpoch)
    || expectedEpoch < 0
    || !Number.isFinite(Date.parse(parityCheckedAt))
  ) throw new Error(`formal_data_domain_cutover_precondition_invalid:${domain}`)

  const results = await legacyShadowSource(env).batch([
    legacyShadowSource(env).prepare(`
      SELECT json(CASE WHEN EXISTS (
        SELECT 1 FROM data_domain_cutovers
         WHERE domain=? AND status=? AND parity_checked_at=?
      ) AND EXISTS (
        SELECT 1 FROM data_domain_writer_epochs
         WHERE domain=? AND writer_state='open' AND epoch=?
      ) AND EXISTS (
        SELECT 1 FROM data_domain_cutover_probe_receipts
         WHERE domain=? AND status='passed' AND source_epoch=?
           AND parity_checked_at=? AND read_write_readback_passed=1
           AND rollback_restore_passed=1
      ) THEN '{}' ELSE 'formal_data_domain_cutover_guard_failed' END) guard
    `).bind(
      domain, expectedStatus, parityCheckedAt,
      domain, expectedEpoch,
      domain, expectedEpoch, parityCheckedAt,
    ),
    legacyShadowSource(env).prepare(`
      UPDATE data_domain_writer_epochs
         SET writer_state='cutover', updated_at=CURRENT_TIMESTAMP
       WHERE domain=? AND writer_state='open' AND epoch=?
    `).bind(domain, expectedEpoch),
    legacyShadowSource(env).prepare(`
      UPDATE data_domain_cutovers
         SET status='complete', updated_at=CURRENT_TIMESTAMP
       WHERE domain=? AND status=? AND parity_checked_at=?
    `).bind(domain, expectedStatus, parityCheckedAt),
  ])
  if (Number(results[1]?.meta?.changes ?? 0) !== 1 || Number(results[2]?.meta?.changes ?? 0) !== 1) {
    throw new Error(`formal_data_domain_cutover_cas_failed:${domain}`)
  }
  const readback = await inspectFormalDataDomainCutover(env, domain)
  if (
    !readback.ready
    || readback.item?.cutover_status !== 'complete'
    || readback.item.current_writer_state !== 'cutover'
  ) throw new Error(`formal_data_domain_cutover_readback_failed:${domain}`)
  return { transitioned: true, status: 'complete' as const, preflight, readback }
}

// Card #956 (P3 ops 956-b2): Additive PG-native SQL constants & standalone advisory lock
// (SPEC concurrency rules #2-#4; D1 runtime untouched).
// `assertFormalCutoverGuard`, `markWriterEpochCutover`, and `markDataDomainCutoverComplete`
// execute in one PG transaction prefixed by this per-domain advisory lock so concurrent
// cutover/probe transitions cannot interleave between the 3-table guard and the 2 CAS updates.
// Other writers mutating `data_domain_cutovers`, `data_domain_writer_epochs`, or
// `data_domain_cutover_probe_receipts` (`dataDomainCutoverCompletion.ts`,
// `dataDomainWriterEpoch.ts`, `dataDomainShadowBackfill.ts`, `dataDomainShadowBackfillDrain.ts`,
// `legacyHotDataRetirement.ts` in subsequent ops batches) MUST coordinate on this same lock key
// `ops:data_domain_formal_cutover:<domain>` when wired for PG.
export const DATA_DOMAIN_FORMAL_CUTOVER_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"
export const DATA_DOMAIN_FORMAL_CUTOVER_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:data_domain_formal_cutover:' || $1::text, 0))"

export const DATA_DOMAIN_FORMAL_CUTOVER_PG_SQL = {
  assertFormalCutoverGuard: {
    statementKey: 'ops:read:8fcb8a57f4d7f886',
    pgSql: `SELECT ((CASE WHEN EXISTS (
  SELECT 1 FROM ops.data_domain_cutovers
   WHERE domain = $1 AND status = $2 AND parity_checked_at = $3
) AND EXISTS (
  SELECT 1 FROM ops.data_domain_writer_epochs
   WHERE domain = $4 AND writer_state = 'open' AND epoch = $5
) AND EXISTS (
  SELECT 1 FROM ops.data_domain_cutover_probe_receipts
   WHERE domain = $6 AND status = 'passed' AND source_epoch = $7
     AND parity_checked_at = $8 AND read_write_readback_passed = 1
     AND rollback_restore_passed = 1
) THEN '{}' ELSE 'formal_data_domain_cutover_guard_failed' END)::json)::text AS guard`,
  },
  markWriterEpochCutover: {
    statementKey: 'ops:write:cc3bce037afb255f',
    pgSql: `UPDATE ops.data_domain_writer_epochs
   SET writer_state = 'cutover',
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE domain = $1 AND writer_state = 'open' AND epoch = $2`,
  },
  markDataDomainCutoverComplete: {
    statementKey: 'ops:write:60e02a5d244fd27e',
    pgSql: `UPDATE ops.data_domain_cutovers
   SET status = 'complete',
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE domain = $1 AND status = $2 AND parity_checked_at = $3`,
  },
} as const
