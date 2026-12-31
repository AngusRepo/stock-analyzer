import type { Bindings } from '../types'
import { DATA_DOMAINS, d1MirrorOutboxDatabase, databaseForDataDomain, type DataDomain } from '../lib/dataDomainRegistry'
import { currentDbRoutingScope, DB_ROUTING_STRICT_KV_KEY, type HyperdriveBinding } from '../lib/pgD1Adapter'
import type { AuthEnv } from './auth'
import { isReadOnlyD1Database, ReadLedger, readOnlyD1 } from './readOnlyD1'

const MONITORING_PINNED_OPS_D1 = new WeakMap<object, D1Database>()

/** stockvision-monitoring bindings (worker/wrangler.monitoring.toml). All DB access goes through databaseForDataDomain + readOnlyD1. */
export type MonitoringEnv = AuthEnv & {
  OPS_DB: D1Database
  MARKET_DB: D1Database
  LEARNING_DB: D1Database
  PAPER_DB: D1Database
  EXECUTION_DB: D1Database
  CORE_DB?: D1Database
  RESEARCH_DB?: D1Database
  /** Legacy stockvision-db; capacity size probe only. */
  DB?: D1Database
  /** Dedicated read-only Cloudflare Hyperdrive PG binding for monitoring Worker (Card #988 W1). */
  HYPERDRIVE_MONITORING?: HyperdriveBinding
  /** Deploy-time cutover marker (SPEC §2.7 / §8.3 #2): when "true", PG routing is read from KV and fails closed if HYPERDRIVE_MONITORING is missing. */
  DB_ROUTING_STRICT?: string
  /** Main Worker KV; read-only allowlisted keys only (holiday/TWSE closure, serving state, pg-mirror routing & parity summaries). */
  KV: KVNamespace
  /** Optional override of the contract's 18:30 (Taiwan): a trading day with no chain row after it is a missed chain. */
  CHAIN_ROOT_EXPECTED_BY_TW?: string
  /** Route cache and memo store on workers.dev (kvCache.ts); never exposed to routes. */
  MONITORING_CACHE?: KVNamespace
  /** Set per request by the handler when a cache is available; absent = every read goes to its source. */
  MEMO?: Memo
  /** Read-only fine-grained GitHub token (Actions, Metadata: read) for /v1/cicd/status; Wei sets it. Never returned. */
  GITHUB_ACTIONS_TOKEN?: string
  /** Optional read-only token for controller GET /deploy/consistency (header X-Monitoring-Read-Token). Never returned. */
  MONITORING_CONTROLLER_READ_TOKEN?: string
  /** Optional HTTPS origin of shioaji-proxy for /v1/trading/channel-health. Never returned. */
  SHIOAJI_PROXY_URL?: string
  /** Optional read-only bearer token for shioaji-proxy GET /health (matches proxy PROXY_HEALTH_READ_TOKEN). Never returned. */
  SHIOAJI_PROXY_HEALTH_TOKEN?: string
  /** [version_metadata]: tag = the source SHA the deploy script tags the version with. */
  CF_VERSION_METADATA?: { id: string; tag?: string; timestamp: string }
}

/** Values a later request reuses instead of reading them again (cache entries next to the route cache). */
export type Memo = {
  get<T>(key: string): Promise<T | null>
  put(key: string, value: unknown, ttlS: number): Promise<void>
}

export async function memoized<T>(memo: Memo | undefined, key: string, ttlS: number, compute: () => Promise<T>): Promise<T> {
  if (!memo) return compute()
  const hit = await memo.get<{ value: T }>(key)
  if (hit) return hit.value
  const value = await compute()
  await memo.put(key, { value }, ttlS)
  return value
}

export const D1_BINDINGS = ['DB', 'CORE_DB', 'MARKET_DB', 'LEARNING_DB', 'OPS_DB', 'EXECUTION_DB', 'PAPER_DB', 'RESEARCH_DB'] as const

export const DOMAIN_TO_MONITORING_BINDING: Readonly<Record<DataDomain, Exclude<(typeof D1_BINDINGS)[number], 'DB'>>> = {
  core: 'CORE_DB',
  market: 'MARKET_DB',
  learning: 'LEARNING_DB',
  ops: 'OPS_DB',
  execution: 'EXECUTION_DB',
  paper: 'PAPER_DB',
  research: 'RESEARCH_DB',
}

/** Exact main-Worker KV keys the monitoring Worker is permitted to read (least-privilege allowlist). */
export const ALLOWED_MONITORING_KV_KEYS = new Set<string>([
  'trading:config',
  'expected-return:serving-state:v1',
  DB_ROUTING_STRICT_KV_KEY,
  'db:routing:v1:core',
  'db:routing:v1:market',
  'db:routing:v1:learning',
  'db:routing:v1:ops',
  'db:routing:v1:execution',
  'db:routing:v1:paper',
  'db:routing:v1:research',
  'pg_mirror:parity:v1:daily',
  'pg_mirror:parity:v1:weekly',
])

/** Prefix allowlist for date/year-keyed market closure KV entries read by tradingDay / dataQualityMonitor. */
export const ALLOWED_MONITORING_KV_PREFIXES = [
  'holiday:',
  'market:twse_adhoc_closure_check:v1:',
  'market:twse_holiday_schedule:v2:',
] as const

export class KvAllowlistViolation extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'KvAllowlistViolation'
  }
}

export function isAllowedMonitoringKvKey(key: string): boolean {
  if (ALLOWED_MONITORING_KV_KEYS.has(key)) return true
  return ALLOWED_MONITORING_KV_PREFIXES.some((prefix) => key.startsWith(prefix))
}

function toMonitoringDomainEnv(env: Partial<MonitoringEnv>): Pick<Bindings, 'DB'> & Partial<Bindings> {
  return {
    ...(env as unknown as Partial<Bindings>),
    HYPERDRIVE: env.HYPERDRIVE_MONITORING,
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
  } as Pick<Bindings, 'DB'> & Partial<Bindings>
}

// One wrapper per KV binding: the 30 s routing cache in `pgD1Adapter.ts` is keyed by the KV object.
const allowlistedKvByBinding = new WeakMap<KVNamespace, KVNamespace>()

function allowlistedKv(kv: KVNamespace): KVNamespace {
  const existing = allowlistedKvByBinding.get(kv)
  if (existing) return existing
  const wrapped = {
    get: (key: unknown, ...rest: unknown[]) => {
      if (typeof key !== 'string' || !isAllowedMonitoringKvKey(key)) {
        throw new KvAllowlistViolation(`monitoring KV key not allowlisted: ${String(key).slice(0, 64)}`)
      }
      return (kv.get as (...a: unknown[]) => unknown)(key, ...rest)
    },
  } as unknown as KVNamespace
  allowlistedKvByBinding.set(kv, wrapped)
  return wrapped
}

/** Expose only allowlisted KV.get() on MonitoringEnv (no put/delete, no MONITORING_CACHE). */
export function withAllowlistedMonitoringKv(env: MonitoringEnv): MonitoringEnv {
  const out: Record<string, unknown> = { ...env }
  delete out.MONITORING_CACHE
  const kv = env.KV
  if (kv && typeof kv.get === 'function') {
    out.KV = allowlistedKv(kv)
  }
  return out as MonitoringEnv
}

/**
 * Single-entry domain database lookup for monitoring Worker routes (SPEC §2 W1 #6).
 * Inside `createMonitoringHandler`, `readOnlyEnv` has already resolved each domain through
 * `databaseForDataDomain` and wrapped it with `readOnlyD1`; direct report callers still route
 * through `databaseForDataDomain` with `HYPERDRIVE_MONITORING`.
 */
export function monitoringDomainDb(env: Partial<MonitoringEnv>, domain: DataDomain): D1Database {
  const bindingName = DOMAIN_TO_MONITORING_BINDING[domain]
  const current = env[bindingName]
  if (isReadOnlyD1Database(current)) return current
  return databaseForDataDomain(toMonitoringDomainEnv(env), domain, 'monitoring')
}

/**
 * Card #1044 / SPEC §8.3: D1-pinned OPS handle for `worker/src/monitoring/pgMirror.ts`.
 * `pg_mirror_outbox_v1` stays in OPS D1 permanently even after `ops` switches to PostgreSQL.
 * Inside `readOnlyEnv`, this returns the read-only wrapped raw OPS D1 handle captured before
 * `ops` PG routing; for direct calls it resolves `d1MirrorOutboxDatabase` without `PgD1Adapter`.
 */
export function monitoringPgMirrorOutboxDb(env: Partial<MonitoringEnv>): D1Database | undefined {
  const pinned = MONITORING_PINNED_OPS_D1.get(env as object)
  if (pinned) return pinned
  return d1MirrorOutboxDatabase(toMonitoringDomainEnv(env))
}

export function optionalMonitoringDomainDb(env: Partial<MonitoringEnv>, domain: DataDomain): D1Database | undefined {
  const bindingName = DOMAIN_TO_MONITORING_BINDING[domain]
  const current = env[bindingName]
  if (isReadOnlyD1Database(current)) return current
  const scope = currentDbRoutingScope()
  if (scope) {
    try {
      if (scope.getEngine(domain) === 'pg') {
        return databaseForDataDomain(toMonitoringDomainEnv(env), domain, 'monitoring')
      }
    } catch {
      return databaseForDataDomain(toMonitoringDomainEnv(env), domain, 'monitoring')
    }
  }
  if (!current) return undefined
  return databaseForDataDomain(toMonitoringDomainEnv(env), domain, 'monitoring')
}

const MONITORING_BINDING_TO_DOMAIN: Partial<Record<(typeof D1_BINDINGS)[number], DataDomain>> = {
  CORE_DB: 'core',
  MARKET_DB: 'market',
  LEARNING_DB: 'learning',
  OPS_DB: 'ops',
  EXECUTION_DB: 'execution',
  PAPER_DB: 'paper',
  RESEARCH_DB: 'research',
}

/** Same bindings, every domain DB resolved through `databaseForDataDomain` and wrapped read-only in one ledger; KV exposes allowlisted get() only. */
export function readOnlyEnv(env: MonitoringEnv, ledger: ReadLedger): MonitoringEnv {
  const guarded = withAllowlistedMonitoringKv(env)
  const out: Record<string, unknown> = { ...guarded }
  const domainEnv = toMonitoringDomainEnv(guarded)
  const scope = currentDbRoutingScope()
  const rawOpsD1 = d1MirrorOutboxDatabase(domainEnv)
  const wrappedOpsD1 = rawOpsD1 ? readOnlyD1(rawOpsD1, 'OPS_DB', ledger) : undefined
  for (const name of D1_BINDINGS) {
    const domain = MONITORING_BINDING_TO_DOMAIN[name]
    let db = env[name]
    if (domain) {
      let routedToPg = false
      if (scope) {
        try {
          routedToPg = scope.getEngine(domain) === 'pg'
        } catch {
          routedToPg = false
        }
      }
      if (db || routedToPg) {
        db = databaseForDataDomain(domainEnv, domain, 'monitoring')
      }
    }
    if (db) out[name] = readOnlyD1(db, name, ledger)
  }
  const resultEnv = out as MonitoringEnv
  if (wrappedOpsD1) {
    MONITORING_PINNED_OPS_D1.set(resultEnv, wrappedOpsD1)
  }
  return resultEnv
}

export const TW_OFFSET_MS = 8 * 3600_000

export function twDate(nowMs: number): string {
  return new Date(nowMs + TW_OFFSET_MS).toISOString().slice(0, 10)
}

export function addDays(date: string, days: number): string {
  return new Date(Date.parse(`${date}T00:00:00Z`) + days * 86_400_000).toISOString().slice(0, 10)
}

export function isIsoDate(value: string | null | undefined): value is string {
  return Boolean(value && /^\d{4}-\d{2}-\d{2}$/.test(value) && !Number.isNaN(Date.parse(`${value}T00:00:00Z`))
    && new Date(`${value}T00:00:00Z`).toISOString().slice(0, 10) === value)
}
