import type { AuthEnv } from './auth'
import { ReadLedger, readOnlyD1 } from './readOnlyD1'

/** stockvision-monitoring bindings (worker/wrangler.monitoring.toml). All D1 access goes through readOnlyD1. */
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

/** Exact main-Worker KV keys the monitoring Worker is permitted to read (least-privilege allowlist). */
export const ALLOWED_MONITORING_KV_KEYS = new Set<string>([
  'trading:config',
  'expected-return:serving-state:v1',
  'db:routing:v1:learning',
  'db:routing:v1:execution',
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

/** Same bindings, every D1 wrapped read-only and accounted in one ledger; KV exposes allowlisted get() only. */
export function readOnlyEnv(env: MonitoringEnv, ledger: ReadLedger): MonitoringEnv {
  const out: Record<string, unknown> = { ...env }
  delete out.MONITORING_CACHE
  for (const name of D1_BINDINGS) {
    const db = env[name]
    if (db) out[name] = readOnlyD1(db, name, ledger)
  }
  const kv = env.KV
  out.KV = {
    get: (key: unknown, ...rest: unknown[]) => {
      if (typeof key !== 'string' || !isAllowedMonitoringKvKey(key)) {
        throw new KvAllowlistViolation(`monitoring KV key not allowlisted: ${String(key).slice(0, 64)}`)
      }
      return (kv.get as (...a: unknown[]) => unknown)(key, ...rest)
    },
  } as unknown as KVNamespace
  return out as MonitoringEnv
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
