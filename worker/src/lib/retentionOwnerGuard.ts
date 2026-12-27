/**
 * Card #798 PR-B (SPEC v2 §3 G6 & §5): Single-Owner Retention Guard.
 *
 * Enforces that a table is deleted/scrubbed on AT MOST ONE database engine at any time:
 *   1. Routing is read ONCE at round start (`readRetentionOwnerAtRoundStart`) and re-read
 *      directly from live KV BEFORE entering each delete/scrub transaction
 *      (`verifyRetentionOwnerBeforeTransaction`). Any mid-round change fails closed with
 *      `retention_owner_changed`.
 *   2. When a domain is routed to PG, ANY attempt to delete/scrub via a D1 handle fails
 *      closed with `retention_d1_owner_retired` (and vice versa: PG handle when routed to
 *      D1 fails closed with `retention_pg_owner_not_active`).
 *   3. Ledger (`ops.*`) follows `ops` domain routing independently of the source table's domain.
 *   4. Every release/run receipt records `source_engine` (`'d1' | 'pg'`) and `routing_revision`.
 */

import type { Bindings } from '../types'
import { DATA_DOMAINS, type DataDomain } from './dataDomainRegistry'
import { currentDbRoutingScope, isPgD1Database } from './pgD1Adapter'
import {
  parseDomainRoutingRaw,
  pgNativeRoutingKvKey,
  type DbEngine,
  type DomainRoutingDecision,
} from './pgNativeRouting'

export type RetentionOwnerErrorCode =
  | 'retention_owner_changed'
  | 'retention_d1_owner_retired'
  | 'retention_pg_owner_not_active'

export class RetentionOwnerError extends Error {
  readonly code: RetentionOwnerErrorCode
  readonly domain: string
  readonly expectedEngine?: DbEngine
  readonly actualEngine?: DbEngine

  constructor(
    code: RetentionOwnerErrorCode,
    domain: string,
    detail?: { expectedEngine?: DbEngine; actualEngine?: DbEngine },
  ) {
    super(`${code}:${domain}`)
    this.name = 'RetentionOwnerError'
    this.code = code
    this.domain = domain
    this.expectedEngine = detail?.expectedEngine
    this.actualEngine = detail?.actualEngine
  }
}

export interface RetentionOwnerSnapshot {
  readonly domain: DataDomain
  readonly engine: DbEngine
  readonly rawMode: string
  readonly routingRevision: string
}

export interface RetentionOwnerContext {
  readonly env?: Pick<Partial<Bindings>, 'KV'> | null
  readonly roundOwner: RetentionOwnerSnapshot
}

const VALID_DOMAINS = new Set<string>([
  'core', 'market', 'learning', 'ops', 'execution', 'paper', 'research',
])

function isDataDomain(value: string): value is DataDomain {
  return VALID_DOMAINS.has(value)
}

export function formatRoutingRevision(
  decision: Pick<DomainRoutingDecision, 'rawMode' | 'updatedAt' | 'releaseRef'>,
  explicitRevision?: string | null,
): string {
  if (explicitRevision && explicitRevision.trim()) {
    return `${decision.rawMode}:${explicitRevision.trim()}`
  }
  const parts: string[] = [decision.rawMode]
  if (decision.updatedAt) parts.push(decision.updatedAt)
  if (decision.releaseRef) parts.push(decision.releaseRef)
  if (parts.length === 1) parts.push('default')
  return parts.join(':')
}

function parseLiveKvOwnerSnapshot(
  domain: DataDomain,
  raw: string | null | undefined,
  fallbackEngine: DbEngine,
): RetentionOwnerSnapshot {
  if (raw == null || raw.trim() === '') {
    return Object.freeze({
      domain,
      engine: fallbackEngine,
      rawMode: fallbackEngine,
      routingRevision: `${fallbackEngine}:default`,
    })
  }
  const decision = parseDomainRoutingRaw(domain, raw)
  let explicitRevision: string | null = null
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>
    if (typeof parsed.routing_revision === 'string' && parsed.routing_revision.trim()) {
      explicitRevision = parsed.routing_revision.trim()
    } else if (typeof parsed.revision === 'string' && parsed.revision.trim()) {
      explicitRevision = parsed.revision.trim()
    } else if (typeof parsed.revision === 'number' && Number.isFinite(parsed.revision)) {
      explicitRevision = String(parsed.revision)
    }
  } catch {
    // parseDomainRoutingRaw already validated JSON
  }
  return Object.freeze({
    domain,
    engine: decision.engine,
    rawMode: decision.rawMode,
    routingRevision: formatRoutingRevision(decision, explicitRevision),
  })
}

/** One retry on a transient KV error (same rule as the routing scope); a second failure still fails closed. */
async function readRoutingKvText(kv: NonNullable<Partial<Bindings>['KV']>, key: string): Promise<string | null> {
  try {
    return await kv.get(key, 'text')
  } catch {
    return await kv.get(key, 'text')
  }
}

async function readLiveOwnerSnapshot(
  env: Pick<Partial<Bindings>, 'KV'> | null | undefined,
  domain: DataDomain,
  handleEngine: DbEngine,
): Promise<RetentionOwnerSnapshot> {
  const kv = env?.KV
  if (kv && typeof kv.get === 'function') {
    const raw = await readRoutingKvText(kv, pgNativeRoutingKvKey(domain))
    if (raw != null && raw.trim() !== '') {
      return parseLiveKvOwnerSnapshot(domain, raw, handleEngine)
    }
    // KV key absent: if an active routing scope exists, consult its decision; else default to d1.
    const scope = currentDbRoutingScope()
    if (scope) {
      const decision = scope.getDecision(domain)
      // The scope was frozen before the key vanished. New requests no longer see this domain on PG,
      // so a PG round that lost its key must stop instead of trusting the frozen decision.
      if (decision.engine === 'pg') {
        throw new RetentionOwnerError('retention_owner_changed', domain, { expectedEngine: 'pg' })
      }
      return Object.freeze({
        domain,
        engine: decision.engine,
        rawMode: decision.rawMode,
        routingRevision: formatRoutingRevision(decision),
      })
    }
    return Object.freeze({
      domain,
      engine: 'd1',
      rawMode: 'd1',
      routingRevision: 'd1:default',
    })
  }
  const scope = currentDbRoutingScope()
  if (scope) {
    const decision = scope.getDecision(domain)
    return Object.freeze({
      domain,
      engine: decision.engine,
      rawMode: decision.rawMode,
      routingRevision: formatRoutingRevision(decision),
    })
  }
  return Object.freeze({
    domain,
    engine: handleEngine,
    rawMode: handleEngine,
    routingRevision: `${handleEngine}:default`,
  })
}

/**
 * Verify that the concrete `db` handle matches the authoritative engine for `owner.domain`.
 *   - Routed to PG + D1 handle -> `retention_d1_owner_retired`
 *   - Routed to D1 + PG handle -> `retention_pg_owner_not_active`
 */
export function assertRetentionDbMatchesOwner(
  db: D1Database,
  owner: Pick<RetentionOwnerSnapshot, 'domain' | 'engine'>,
): void {
  const actualEngine: DbEngine = isPgD1Database(db) ? 'pg' : 'd1'
  if (owner.engine === 'pg' && actualEngine === 'd1') {
    throw new RetentionOwnerError('retention_d1_owner_retired', owner.domain, {
      expectedEngine: 'pg',
      actualEngine: 'd1',
    })
  }
  if (owner.engine === 'd1' && actualEngine === 'pg') {
    throw new RetentionOwnerError('retention_pg_owner_not_active', owner.domain, {
      expectedEngine: 'd1',
      actualEngine: 'pg',
    })
  }
}

/**
 * Direct-caller guard when no `RetentionOwnerContext` was threaded from a round runner
 * (e.g., direct call to `releaseArchivedRows(d1Db, ...)` while `runWithDbRouting` routes
 * that domain to PG, or vice versa).
 */
export function assertRetentionHandleAllowedForScope(
  db: D1Database,
  domain: string,
): RetentionOwnerSnapshot | null {
  if (!isDataDomain(domain)) return null
  const scope = currentDbRoutingScope()
  if (!scope) return null
  const decision = scope.getDecision(domain)
  const snapshot: RetentionOwnerSnapshot = Object.freeze({
    domain,
    engine: decision.engine,
    rawMode: decision.rawMode,
    routingRevision: formatRoutingRevision(decision),
  })
  assertRetentionDbMatchesOwner(db, snapshot)
  return snapshot
}

/**
 * Read the authoritative retention owner ONCE at round start and verify that `db` matches it.
 */
export async function readRetentionOwnerAtRoundStart(
  env: Pick<Partial<Bindings>, 'KV'> | null | undefined,
  domain: DataDomain,
  db: D1Database,
): Promise<RetentionOwnerSnapshot> {
  const handleEngine: DbEngine = isPgD1Database(db) ? 'pg' : 'd1'
  const snapshot = await readLiveOwnerSnapshot(env, domain, handleEngine)
  assertRetentionDbMatchesOwner(db, snapshot)
  return snapshot
}

/**
 * Re-read live routing BEFORE entering a delete/scrub transaction (SPEC §5 #1-#2).
 * - If routing engine or revision changed since round start -> throw `retention_owner_changed`.
 * - If `db` handle disagrees with the live owner -> throw `retention_d1_owner_retired` or
 *   `retention_pg_owner_not_active`.
 */
export async function verifyRetentionOwnerBeforeTransaction(
  db: D1Database,
  ownerContext: RetentionOwnerContext,
): Promise<RetentionOwnerSnapshot> {
  const { env, roundOwner } = ownerContext
  const handleEngine: DbEngine = isPgD1Database(db) ? 'pg' : 'd1'
  const liveOwner = await readLiveOwnerSnapshot(env, roundOwner.domain, handleEngine)
  if (
    liveOwner.engine !== roundOwner.engine
    || liveOwner.routingRevision !== roundOwner.routingRevision
  ) {
    throw new RetentionOwnerError('retention_owner_changed', roundOwner.domain, {
      expectedEngine: roundOwner.engine,
      actualEngine: liveOwner.engine,
    })
  }
  assertRetentionDbMatchesOwner(db, liveOwner)
  return liveOwner
}

/**
 * On PG only the order gateway may touch the `execution` broker tables, so the Worker must not read,
 * archive or delete them there. Blocked with a clear reason instead of a permission error every run.
 */
export const RETENTION_EXECUTION_REQUIRES_GATEWAY = 'execution_requires_gateway' as const
export function retentionSourceRequiresGateway(domain: string, db: D1Database): boolean {
  return domain === 'execution' && isPgD1Database(db)
}

/**
 * Card #798 PR-B (SA Decision #2 / SPEC v2 §6.8):
 * Two-layer pause for `r2-retention-sweep` and `orphan-reachability-gc` while ANY domain is routed
 * to PG and rollback-end has NOT been explicitly declared.
 *
 * Explicit rollback-close KV key: `db:cutover:rollback_closed`
 * Accepted values: `"true"`, `"closed"`, or JSON `{"closed": true}` / `{"rollback_closed": true}`.
 * Any missing, false, empty, or malformed value is treated fail-closed as rollback STILL OPEN.
 */
export const RETENTION_ROLLBACK_CLOSED_KV_KEY = 'db:cutover:rollback_closed' as const
export const R2_DELETE_PAUSED_PG_ROLLBACK_OPEN_REASON = 'pg_cutover_rollback_window_open' as const
export const R2_DELETE_PAUSED_PG_ROUTING_UNREADABLE_REASON = 'pg_routing_unreadable_fail_closed' as const

export interface R2DeletionPauseDecision {
  readonly paused: boolean
  readonly reason: string | null
  readonly pgDomains: string[]
}

export function parseRollbackClosedRaw(raw: string | null | undefined): boolean {
  if (raw == null) return false
  const trimmed = raw.trim()
  if (!trimmed) return false
  const lower = trimmed.toLowerCase()
  if (lower === 'true' || lower === 'closed') return true
  if (lower === 'false' || lower === 'open') return false
  try {
    const parsed = JSON.parse(trimmed) as unknown
    if (parsed === true) return true
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const record = parsed as Record<string, unknown>
      if (record.closed === true || record.rollback_closed === true) return true
    }
  } catch {
    return false
  }
  return false
}

/**
 * Check whether R2 deletion jobs (`r2-retention-sweep`, `orphan-reachability-gc`) must skip.
 * Returns `paused: true` whenever ANY domain is routed to PG (via live KV, active routing scope,
 * or the passed DB handle) and `db:cutover:rollback_closed` has not been explicitly declared closed,
 * or fail-closed if routing KV cannot be read/parsed.
 */
export async function evaluateR2DeletionPauseForPgCutover(
  env: Partial<Bindings> | null | undefined,
  activeHandles?: readonly (D1Database | null | undefined)[],
): Promise<R2DeletionPauseDecision> {
  const pgDomains = new Set<string>()
  const kv = env?.KV
  if (kv && typeof kv.get === 'function') {
    for (const domain of DATA_DOMAINS) {
      let raw: string | null = null
      try {
        raw = await readRoutingKvText(kv, pgNativeRoutingKvKey(domain))
      } catch {
        return {
          paused: true,
          reason: R2_DELETE_PAUSED_PG_ROUTING_UNREADABLE_REASON,
          pgDomains: [domain],
        }
      }
      if (raw != null && raw.trim() !== '') {
        try {
          const decision = parseDomainRoutingRaw(domain, raw)
          if (decision.engine === 'pg') pgDomains.add(domain)
        } catch {
          return {
            paused: true,
            reason: R2_DELETE_PAUSED_PG_ROUTING_UNREADABLE_REASON,
            pgDomains: [domain],
          }
        }
      }
    }
  }

  const scope = currentDbRoutingScope()
  if (scope) {
    for (const domain of DATA_DOMAINS) {
      if (scope.getDecision(domain).engine === 'pg') pgDomains.add(domain)
    }
  }

  for (const handle of activeHandles ?? []) {
    if (handle && isPgD1Database(handle)) pgDomains.add('ops')
  }

  const sortedPgDomains = [...pgDomains].sort()
  if (sortedPgDomains.length === 0) {
    return { paused: false, reason: null, pgDomains: [] }
  }

  let rollbackClosed = false
  if (kv && typeof kv.get === 'function') {
    try {
      const flagRaw = await readRoutingKvText(kv, RETENTION_ROLLBACK_CLOSED_KV_KEY)
      rollbackClosed = parseRollbackClosedRaw(flagRaw)
    } catch {
      rollbackClosed = false
    }
  }

  if (!rollbackClosed) {
    return {
      paused: true,
      reason: R2_DELETE_PAUSED_PG_ROLLBACK_OPEN_REASON,
      pgDomains: sortedPgDomains,
    }
  }

  return { paused: false, reason: null, pgDomains: sortedPgDomains }
}

export function retentionReceiptOwnerFields(
  owner: Pick<RetentionOwnerSnapshot, 'engine' | 'routingRevision'>,
): { readonly source_engine: DbEngine; readonly routing_revision: string } {
  return {
    source_engine: owner.engine,
    routing_revision: owner.routingRevision,
  }
}
