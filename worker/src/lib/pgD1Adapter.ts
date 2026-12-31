/**
 * Card #988 W1: Single-entry PostgreSQL D1 Adapter, AsyncLocalStorage Routing Scope,
 * and Hyperdrive Connection Management.
 *
 * SPEC: output/cloudsql-wiring-20261227/SPEC.md (§1, §2 W1)
 *
 * Invariants:
 *   1. Zero D1 regression: when a domain is routed to 'd1', `databaseForDataDomain()`
 *      returns the original D1Database binding untouched (0 behavior/SQL changes).
 *   2. Exact registry lookup (never runtime SQL translation): PG mode looks up the
 *      exact D1 SQL string in the pluggable `PgSqlRegistryLookup` (populated in W2
 *      by `worker/src/generated/pgSqlRegistry.ts`). Missing entries fail closed
 *      with redacted `pg_sql_missing:<sha8>` and NEVER fall back to D1.
 *   3. Read routing ONCE per invocation via `runWithDbRouting(env, entryName, fn)`
 *      backed by `AsyncLocalStorage` (mirroring `paperExecutionScope.ts`). Routing
 *      never flips mid-request / mid-scheduled / mid-queue / mid-DO turn.
 *   4. Missing scope handling:
 *      - KV `db:routing:strict` OFF: fall back to D1 AND record counter
 *        `db_routing_scope_missing:<entry>`.
 *      - KV `db:routing:strict` ON: throw immediately (`DbRoutingScopeMissingError`).
 *   5. One PG connection per invocation via `pg` Client over `env.HYPERDRIVE`
 *      (or `env.HYPERDRIVE_MONITORING` for the monitoring Worker), lazily opened
 *      on first PG query, mutex-serialized for transaction safety, and ALWAYS
 *      closed in `finally`. Missing `HYPERDRIVE` never breaks D1 mode.
 *   6. Paper sandbox (`scopedPaperAccountId() !== null`) always pins to local
 *      SQLite without reading KV or opening PG.
 *   7. Strict D1/PG type & return fidelity across all 11 SPEC §2 rules.
 *   8. Redacted errors: ONLY code, domain, and SQL sha8 — NEVER SQL text, bound
 *      params, raw PG error details, or connection strings.
 */

import { AsyncLocalStorage } from 'node:async_hooks'
import type { Bindings } from '../types'
import type { DataDomain } from './dataDomainRegistry'
import { d1SqlSha8, lookupPgSql, PgSqlRegistryError } from '../generated/pgSqlRegistry'
import { isMissingColumnError, isMissingTableError } from './d1ErrorClassification'
import { scopedPaperAccountId } from './paperExecutionScope'
import {
  DomainRoutingConfigError,
  parseDomainRoutingRaw,
  pgNativeRoutingKvKey,
  setScopedRoutingBridge,
  type PgQueryExecutor,
  type PgQueryResult,
  type DbEngine,
  type DomainRoutingDecision,
} from './pgNativeRouting'

export { isMissingColumnError, isMissingTableError }

export const DB_ROUTING_STRICT_KV_KEY = 'db:routing:strict'

const PG_ADAPTER_DOMAINS: readonly DataDomain[] = [
  'core', 'market', 'learning', 'ops', 'execution', 'paper', 'research',
]

const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER) // 2^53 - 1 = 9007199254740991
const MIN_SAFE_BIGINT = -MAX_SAFE_BIGINT

const SQLSTATE_RE = /^[0-9A-Z]{5}$/

/** An unresponsive PG must fail the call instead of holding the request open. */
export const PG_CONNECT_TIMEOUT_MS = 10_000
export const PG_QUERY_TIMEOUT_MS = 30_000
const RETURNING_ID_RE = /\bRETURNING\b[\s\S]*?\b(?:id|"id")\b/i

// PostgreSQL built-in OIDs requiring explicit D1-compatible parsing
export const PG_OID = {
  BOOL: 16,
  BYTEA: 17,
  INT8: 20,
  INT2: 21,
  INT4: 23,
  TEXT: 25,
  JSON: 114,
  FLOAT4: 700,
  FLOAT8: 701,
  DATE: 1082,
  TIME: 1083,
  TIMESTAMP: 1114,
  TIMESTAMPTZ: 1184,
  TIMETZ: 1266,
  NUMERIC: 1700,
  JSONB: 3802,
} as const

export interface HyperdriveBinding {
  readonly connectionString: string
  readonly host?: string
  readonly port?: number
  readonly user?: string
  readonly password?: string
  readonly database?: string
}

export interface PgCustomTypes {
  getTypeParser(oid: number, format?: 'text' | 'binary'): (value: string) => unknown
}

export interface PgFieldDef {
  readonly name: string
  readonly dataTypeID?: number
}

export interface PgRawQueryResult {
  readonly rows: unknown[]
  readonly rowCount: number | null
  readonly fields?: readonly PgFieldDef[]
  /** Server command tag; `COMMIT` answered with `ROLLBACK` means the transaction was aborted. */
  readonly command?: string
}

/**
 * Unnamed-query config (PR #936 S1): intentionally omits `name` so `node-postgres` never creates
 * named prepared statements and PG16 does not switch partial-index queries to a generic Seq Scan
 * after 5 executions.
 */
export interface PgQueryConfigLike {
  readonly text: string
  readonly values?: unknown[]
  readonly rowMode?: 'array'
  readonly types?: PgCustomTypes
}

export interface PgClientLike {
  on?(event: 'error', listener: (err: unknown) => void): unknown
  connect(): Promise<void>
  query(config: string | PgQueryConfigLike): Promise<PgRawQueryResult>
  end(): Promise<void>
}

export type PgClientFactory = (
  connectionString: string,
  types: PgCustomTypes,
) => Promise<PgClientLike> | PgClientLike

export type PgSqlDirection = 'read' | 'write'

export interface PgSqlRegistryEntry {
  readonly d1Sql?: string
  readonly pgSql: string
  readonly domain: DataDomain
  readonly direction: PgSqlDirection
  readonly locks?: readonly string[]
  /** Optional 0-based index remapping into the original D1 bound params. */
  readonly paramMap?: readonly number[]
  /** Optional explicit flag indicating this write returns `id` via `RETURNING id`. */
  readonly returnsId?: boolean
}

export interface PgResolvedSql {
  readonly pgSql: string
  readonly params: readonly unknown[]
  readonly direction: PgSqlDirection
  readonly locks?: readonly string[]
  readonly returnsId?: boolean
  readonly sha8: string
}

export interface PgDynamicSqlTemplate {
  readonly id: string
  readonly domain: DataDomain
  readonly direction: PgSqlDirection
  readonly locks?: readonly string[]
  /** Normalized SQL pattern produced by `normalizeDynamicSqlPattern()`. */
  readonly pattern: string
  /** Optional custom matcher when pattern equality is not sufficient. */
  readonly match?: (d1Sql: string) => boolean
  readonly render: (
    d1Sql: string,
    params: readonly unknown[],
  ) => { readonly pgSql: string; readonly params: readonly unknown[]; readonly returnsId?: boolean }
}

export interface PgSqlRegistryLookup {
  resolve(
    domain: DataDomain,
    d1Sql: string,
    params: readonly unknown[],
  ): PgResolvedSql | null
}

// ─── Redacted Error Classes (SPEC §2: code + domain + sha8 ONLY) ──────────────

export class PgSqlMissingError extends Error {
  readonly code = 'pg_sql_missing' as const
  readonly domain: DataDomain
  readonly sha8: string

  constructor(domain: DataDomain, sha8: string) {
    super(`pg_sql_missing:${sha8}`)
    this.name = 'PgSqlMissingError'
    this.domain = domain
    this.sha8 = sha8
  }
}

export class PgD1AdapterError extends Error {
  readonly code: string
  readonly domain: DataDomain
  readonly sha8: string
  readonly sqlstate: string | null

  constructor(
    code: string,
    domain: DataDomain,
    sha8 = '',
    sqlstate: string | null = null,
  ) {
    const suffix = sha8 ? `:${sha8}` : ''
    super(`pg_adapter_error:${code}:${domain}${suffix}`)
    this.name = 'PgD1AdapterError'
    this.code = code
    this.domain = domain
    this.sha8 = sha8
    this.sqlstate = sqlstate
  }
}

export class DbRoutingScopeMissingError extends Error {
  readonly code = 'db_routing_scope_missing' as const
  readonly entry: string
  readonly domain: DataDomain

  constructor(entry: string, domain: DataDomain) {
    super(`db_routing_scope_missing:${entry}`)
    this.name = 'DbRoutingScopeMissingError'
    this.entry = entry
    this.domain = domain
  }
}

// ─── SQL SHA8 & Pluggable Registry ────────────────────────────────────────────

export function sqlSha8(sql: string): string {
  return d1SqlSha8(String(sql ?? ''))
}

/**
 * Collapse repeated `?` placeholder runs (e.g. `IN (?, ?, ?)` -> `IN (?+)`,
 * multi-row `VALUES (?, ?), (?, ?)` -> `VALUES (?+)+`) so W2 dynamic SQL
 * templates can be matched deterministically without runtime SQL parsing.
 */
export function normalizeDynamicSqlPattern(sql: string): string {
  const collapsedWs = String(sql ?? '').trim().replace(/\s+/g, ' ')
  // Collapse tuple placeholder lists: `(?, ?, ?)` -> `(?+)`
  const collapsedLists = collapsedWs.replace(/\(\s*\?(?:\s*,\s*\?)+\s*\)/g, '(?+)')
  // Collapse repeated multi-row VALUES tuples: `(?+), (?+), (?+)` -> `(?+)+`
  return collapsedLists.replace(/\(\?\+\)(?:\s*,\s*\(\?\+\))+/g, '(?+)+')
}

function applyParamMap(
  params: readonly unknown[],
  paramMap: readonly number[] | undefined,
  domain: DataDomain,
  sha8: string,
): readonly unknown[] {
  if (!paramMap) return params
  const mapped: unknown[] = []
  for (const idx of paramMap) {
    if (!Number.isInteger(idx) || idx < 0 || idx >= params.length) {
      throw new PgD1AdapterError('pg_param_map_out_of_bounds', domain, sha8)
    }
    const val = params[idx]
    if (val === undefined) {
      throw new PgD1AdapterError('pg_bind_undefined_param', domain, sha8)
    }
    mapped.push(val)
  }
  return mapped
}

export function createStaticPgSqlRegistry(
  entries: readonly (PgSqlRegistryEntry & { readonly d1Sql: string })[],
  dynamicTemplates: readonly PgDynamicSqlTemplate[] = [],
): PgSqlRegistryLookup {
  const byDomainSql = new Map<string, PgSqlRegistryEntry>()
  for (const entry of entries) {
    const pgSql = typeof entry.pgSql === 'string' ? entry.pgSql.trim() : ''
    if (!pgSql || pgSql.toLowerCase() === 'missing') continue
    byDomainSql.set(`${entry.domain}\0${entry.d1Sql}`, entry)
  }

  const byDomainPattern = new Map<string, PgDynamicSqlTemplate[]>()
  for (const tpl of dynamicTemplates) {
    const key = `${tpl.domain}\0${normalizeDynamicSqlPattern(tpl.pattern)}`
    const list = byDomainPattern.get(key) ?? []
    list.push(tpl)
    byDomainPattern.set(key, list)
  }

  return {
    resolve(domain: DataDomain, d1Sql: string, params: readonly unknown[]): PgResolvedSql | null {
      const sha8 = sqlSha8(d1Sql)
      const exact = byDomainSql.get(`${domain}\0${d1Sql}`)
      if (exact) {
        const pgSql = exact.pgSql.trim()
        if (!pgSql || pgSql.toLowerCase() === 'missing') return null
        return {
          pgSql,
          params: applyParamMap(params, exact.paramMap, domain, sha8),
          direction: exact.direction,
          locks: exact.locks,
          returnsId: exact.returnsId,
          sha8,
        }
      }

      if (byDomainPattern.size > 0) {
        const normKey = `${domain}\0${normalizeDynamicSqlPattern(d1Sql)}`
        const candidates = byDomainPattern.get(normKey)
        if (candidates) {
          for (const tpl of candidates) {
            if (tpl.match && !tpl.match(d1Sql)) continue
            const rendered = tpl.render(d1Sql, params)
            const pgSql = typeof rendered.pgSql === 'string' ? rendered.pgSql.trim() : ''
            if (!pgSql || pgSql.toLowerCase() === 'missing') return null
            return {
              pgSql,
              params: rendered.params,
              direction: tpl.direction,
              locks: tpl.locks,
              returnsId: rendered.returnsId,
              sha8,
            }
          }
        }
      }

      return null
    },
  }
}

/** `worker/src/generated/pgSqlRegistry.ts` (W2) in the shape the adapter reads. Active in every entrypoint. */
export const GENERATED_PG_SQL_REGISTRY: PgSqlRegistryLookup = Object.freeze({
  resolve(domain: DataDomain, d1Sql: string, params: readonly unknown[]): PgResolvedSql {
    try {
      const hit = lookupPgSql(domain, d1Sql, params)
      return {
        pgSql: hit.pgSql,
        params: hit.params ?? params,
        direction: hit.direction,
        locks: hit.lock ? [hit.lock] : undefined,
        sha8: hit.d1Sha8,
      }
    } catch (err) {
      if (!(err instanceof PgSqlRegistryError)) throw err
      if (err.code === 'pg_sql_missing') throw new PgSqlMissingError(domain, err.d1Sha8)
      throw new PgD1AdapterError(err.code, domain, err.d1Sha8)
    }
  },
})

let _activeRegistry: PgSqlRegistryLookup = GENERATED_PG_SQL_REGISTRY

/** Override the generated SQL registry (tests); `null` restores it. */
export function registerPgSqlRegistry(registry: PgSqlRegistryLookup | null): void {
  _activeRegistry = registry ?? GENERATED_PG_SQL_REGISTRY
}

export function getActivePgSqlRegistry(): PgSqlRegistryLookup {
  return _activeRegistry
}

// ─── D1-Compatible PG Type Parsing & Normalization (SPEC §2 Table) ────────────

export function parseSafeBigIntString(
  raw: string,
  domain: DataDomain,
  sha8: string,
): number {
  let bi: bigint
  try {
    bi = BigInt(raw.trim())
  } catch {
    throw new PgD1AdapterError('pg_bigint_parse_failed', domain, sha8)
  }
  if (bi > MAX_SAFE_BIGINT || bi < MIN_SAFE_BIGINT) {
    throw new PgD1AdapterError('pg_bigint_unsafe_integer', domain, sha8)
  }
  return Number(bi)
}

function parseSafeNumericString(
  raw: string,
  domain: DataDomain,
  sha8: string,
): number {
  const num = Number(raw)
  if (Number.isNaN(num) && raw.trim().toLowerCase() !== 'nan') {
    throw new PgD1AdapterError('pg_numeric_parse_failed', domain, sha8)
  }
  return num
}

function parsePgByteaHex(raw: string): Uint8Array {
  if (raw.startsWith('\\x') || raw.startsWith('\\X')) {
    const hex = raw.slice(2)
    const out = new Uint8Array(hex.length / 2)
    for (let i = 0; i < out.length; i += 1) {
      out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16)
    }
    return out
  }
  return new TextEncoder().encode(raw)
}

/**
 * Per-query custom `pg` type parser map (NEVER mutates global `pg.types`).
 * Enforces SPEC §2 type table directly on the PostgreSQL wire text format:
 *   - int8 / COUNT -> JS number (throws if |n| > 2^53 - 1)
 *   - numeric / float4 / float8 -> JS number
 *   - bool -> 0 / 1
 *   - json / jsonb -> raw string (never JSON.parse)
 *   - date / timestamp / timestamptz / time / timetz -> raw text string (never Date)
 */
export function createPgD1TypeParsers(domain: DataDomain, sha8: string): PgCustomTypes {
  const identity = (val: string): string => val
  return {
    getTypeParser(oid: number, format: 'text' | 'binary' = 'text'): (value: string) => unknown {
      if (format === 'binary') {
        return (val: unknown) => val
      }
      switch (oid) {
        case PG_OID.BOOL:
          return (val: string) => (val === 't' || val === 'true' || val === '1' ? 1 : 0)
        case PG_OID.INT8:
          return (val: string) => parseSafeBigIntString(val, domain, sha8)
        case PG_OID.INT2:
        case PG_OID.INT4:
          return (val: string) => Number.parseInt(val, 10)
        case PG_OID.FLOAT4:
        case PG_OID.FLOAT8:
        case PG_OID.NUMERIC:
          return (val: string) => parseSafeNumericString(val, domain, sha8)
        case PG_OID.JSON:
        case PG_OID.JSONB:
        case PG_OID.DATE:
        case PG_OID.TIME:
        case PG_OID.TIMESTAMP:
        case PG_OID.TIMESTAMPTZ:
        case PG_OID.TIMETZ:
          return identity
        case PG_OID.BYTEA:
          return parsePgByteaHex
        default:
          return identity
      }
    },
  }
}

export function normalizePgValue(
  value: unknown,
  domain: DataDomain,
  sha8: string,
  fieldOid?: number,
): unknown {
  if (value === null || value === undefined) return null
  if (typeof value === 'boolean') return value ? 1 : 0
  if (typeof value === 'bigint') {
    if (value > MAX_SAFE_BIGINT || value < MIN_SAFE_BIGINT) {
      throw new PgD1AdapterError('pg_bigint_unsafe_integer', domain, sha8)
    }
    return Number(value)
  }
  if (value instanceof Date) {
    // Custom type parsers prevent pg from constructing Date objects.
    // Fail closed if a misconfigured driver ever leaks a Date instance.
    throw new PgD1AdapterError('pg_unexpected_date_object', domain, sha8)
  }
  if (typeof value === 'string') {
    if (fieldOid === PG_OID.INT8) {
      return parseSafeBigIntString(value, domain, sha8)
    }
    if (fieldOid === PG_OID.NUMERIC || fieldOid === PG_OID.FLOAT4 || fieldOid === PG_OID.FLOAT8) {
      return parseSafeNumericString(value, domain, sha8)
    }
    if (fieldOid === PG_OID.BOOL) {
      return value === 't' || value === 'true' || value === '1' ? 1 : 0
    }
    return value
  }
  if (typeof value === 'number') {
    if (fieldOid === PG_OID.INT8 && !Number.isSafeInteger(value)) {
      throw new PgD1AdapterError('pg_bigint_unsafe_integer', domain, sha8)
    }
    return value
  }
  if (value instanceof Uint8Array || value instanceof ArrayBuffer) {
    return value
  }
  // If a custom/mock client returned a parsed JSON object/array for json/jsonb OID, serialize back to string.
  if (fieldOid === PG_OID.JSON || fieldOid === PG_OID.JSONB) {
    return JSON.stringify(value)
  }
  return value
}

function normalizePgRows(
  rows: readonly unknown[],
  fields: readonly PgFieldDef[] | undefined,
  domain: DataDomain,
  sha8: string,
): Record<string, unknown>[] {
  const oidByName = new Map<string, number>()
  if (fields) {
    for (const f of fields) {
      if (typeof f.dataTypeID === 'number') oidByName.set(f.name, f.dataTypeID)
    }
  }
  return rows.map((row) => {
    const rec = (row && typeof row === 'object' ? row : {}) as Record<string, unknown>
    const out: Record<string, unknown> = {}
    for (const key of Object.keys(rec)) {
      out[key] = normalizePgValue(rec[key], domain, sha8, oidByName.get(key))
    }
    return out
  })
}

function normalizePgRawRows(
  rows: readonly unknown[],
  fields: readonly PgFieldDef[] | undefined,
  domain: DataDomain,
  sha8: string,
): unknown[][] {
  return rows.map((row) => {
    if (Array.isArray(row)) {
      return row.map((cell, idx) => normalizePgValue(cell, domain, sha8, fields?.[idx]?.dataTypeID))
    }
    const rec = (row && typeof row === 'object' ? row : {}) as Record<string, unknown>
    const cols = fields?.length ? fields.map((f) => f.name) : Object.keys(rec)
    return cols.map((col, idx) => normalizePgValue(rec[col], domain, sha8, fields?.[idx]?.dataTypeID))
  })
}

function validateBindParams(
  values: readonly unknown[],
  domain: DataDomain,
  sha8: string,
): unknown[] {
  const out: unknown[] = new Array(values.length)
  for (let i = 0; i < values.length; i += 1) {
    const v = values[i]
    if (v === undefined) {
      throw new PgD1AdapterError('pg_bind_undefined_param', domain, sha8)
    }
    // D1 stores booleans as 0/1 and rejects Date / plain objects; PG would otherwise fail on
    // integer columns or silently store the driver's own text form.
    if (typeof v === 'boolean') {
      out[i] = v ? 1 : 0
      continue
    }
    if (typeof v === 'object' && v !== null && !(v instanceof ArrayBuffer) && !ArrayBuffer.isView(v)) {
      throw new PgD1AdapterError('pg_bind_unsupported_param', domain, sha8)
    }
    out[i] = v
  }
  return out
}

export function classifyPgDriverError(
  err: unknown,
  domain: DataDomain,
  sha8: string,
): PgD1AdapterError {
  if (err instanceof PgD1AdapterError) return err
  if (err instanceof PgSqlMissingError) {
    return new PgD1AdapterError('pg_sql_missing', domain, err.sha8)
  }
  if (err && typeof err === 'object') {
    const rec = err as Record<string, unknown>
    const rawCode = typeof rec.code === 'string' ? rec.code.trim() : ''
    if (SQLSTATE_RE.test(rawCode)) {
      return new PgD1AdapterError(`pg_${rawCode}`, domain, sha8, rawCode)
    }
    const name = typeof rec.name === 'string' ? rec.name : ''
    const message = typeof rec.message === 'string' ? rec.message : ''
    if (/timeout/i.test(name) || /timeout/i.test(message) || rawCode === 'ETIMEDOUT') {
      return new PgD1AdapterError('timeout', domain, sha8)
    }
    if (rawCode === 'ECONNREFUSED' || rawCode === 'ECONNRESET' || rawCode === 'ENOTFOUND') {
      return new PgD1AdapterError('connect_failed', domain, sha8)
    }
  }
  return new PgD1AdapterError('query_failed', domain, sha8)
}

function buildD1Meta(input: {
  rowCount: number | null | undefined
  rows: readonly Record<string, unknown>[]
  direction: PgSqlDirection
  pgSql: string
  returnsId?: boolean
  domain: DataDomain
  sha8: string
}): Record<string, unknown> {
  const changes = Math.max(0, Number(input.rowCount ?? 0))
  const isWrite = input.direction === 'write'
  const meta: Record<string, unknown> = {
    changes: isWrite ? changes : 0,
    rows_written: isWrite ? changes : 0,
    rows_read: isWrite ? 0 : input.rows.length,
    changed_db: isWrite && changes > 0,
    duration: 0,
  }

  const hasReturningId = input.returnsId === true || RETURNING_ID_RE.test(input.pgSql)
  const firstRow = input.rows[0]
  const rawId =
    hasReturningId &&
    firstRow &&
    Object.prototype.hasOwnProperty.call(firstRow, 'id') &&
    firstRow.id !== null &&
    firstRow.id !== undefined
      ? firstRow.id
      : undefined

  if (rawId !== undefined) {
    let lastRowId: number | null = null
    let code = 'pg_last_row_id_invalid'
    if (typeof rawId === 'number' && Number.isSafeInteger(rawId)) {
      lastRowId = rawId
    } else {
      // The statement has already run (and autocommitted) here, so a TEXT/UUID `id` or an unsafe
      // integer must not turn a finished write into an error the caller would retry.
      // Only reading last_row_id fails.
      try {
        if (typeof rawId === 'bigint' || typeof rawId === 'string') {
          lastRowId = parseSafeBigIntString(String(rawId), input.domain, input.sha8)
        }
      } catch (err) {
        if (err instanceof PgD1AdapterError && err.code === 'pg_bigint_unsafe_integer') code = err.code
      }
    }
    if (lastRowId !== null) {
      meta.last_row_id = lastRowId
    } else {
      Object.defineProperty(meta, 'last_row_id', {
        configurable: true,
        enumerable: false,
        get() {
          throw new PgD1AdapterError(code, input.domain, input.sha8)
        },
      })
    }
  } else {
    // SPEC §2: last_row_id MUST ONLY come from RETURNING id; accessing it without
    // RETURNING id MUST throw (never silently fill 0).
    Object.defineProperty(meta, 'last_row_id', {
      configurable: true,
      enumerable: false,
      get() {
        throw new PgD1AdapterError('pg_last_row_id_unavailable', input.domain, input.sha8)
      },
    })
  }

  return meta
}

// ─── Default `pg` Client Factory (Lazy Dynamic Import) ───────────────────────

async function createDefaultPgClient(
  connectionString: string,
  types: PgCustomTypes,
): Promise<PgClientLike> {
  const pgMod = await import('pg')
  const PgClientCtor = (pgMod as unknown as { Client?: new (cfg: Record<string, unknown>) => PgClientLike; default?: { Client?: new (cfg: Record<string, unknown>) => PgClientLike } }).Client
    ?? (pgMod as unknown as { default?: { Client?: new (cfg: Record<string, unknown>) => PgClientLike } }).default?.Client
  if (typeof PgClientCtor !== 'function') {
    throw new Error('pg_client_ctor_unavailable')
  }
  return new PgClientCtor({
    connectionString,
    types,
    connectionTimeoutMillis: PG_CONNECT_TIMEOUT_MS,
    query_timeout: PG_QUERY_TIMEOUT_MS,
  })
}

// ─── Single-Connection Per Invocation Slot (Mutex + Guaranteed Close) ─────────

export class InvocationPgConnection {
  private client: PgClientLike | null = null
  private connectPromise: Promise<PgClientLike> | null = null
  private closed = false
  private queue: Promise<void> = Promise.resolve()
  private openedCount = 0
  private readonly broken = new WeakSet<PgClientLike>()

  constructor(
    private readonly connectionString: string,
    private readonly clientFactory: PgClientFactory = createDefaultPgClient,
    private readonly readOnly = false,
  ) {}

  get connectionsOpened(): number {
    return this.openedCount
  }

  get isClosed(): boolean {
    return this.closed
  }

  private async ensureConnected(domain: DataDomain, sha8: string): Promise<PgClientLike> {
    if (this.client && this.broken.has(this.client)) await this.discardClient()
    if (this.client) return this.client
    if (!this.connectPromise) {
      this.connectPromise = (async () => {
        const defaultTypes = createPgD1TypeParsers(domain, sha8)
        let client: PgClientLike
        try {
          client = await this.clientFactory(this.connectionString, defaultTypes)
          // Without a listener an idle disconnect is an uncaught 'error' event that kills the isolate/process.
          const opened = client
          opened.on?.('error', () => this.broken.add(opened))
          await client.connect()
          this.openedCount += 1
          if (this.readOnly) {
            await client.query('SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY')
          }
          this.client = client
          return client
        } catch (err) {
          this.connectPromise = null
          throw classifyPgDriverError(err, domain, sha8)
        }
      })()
    }
    return this.connectPromise
  }

  async withLock<T>(
    domain: DataDomain,
    sha8: string,
    fn: (client: PgClientLike) => Promise<T>,
  ): Promise<T> {
    const prev = this.queue
    let release!: () => void
    this.queue = new Promise<void>((resolve) => {
      release = resolve
    })
    await prev
    let client: PgClientLike | null = null
    try {
      client = await this.ensureConnected(domain, sha8)
      return await fn(client)
    } catch (err) {
      // After a timeout or lost socket the session state is unknown: never reuse it, never retry the statement.
      const code = err instanceof PgD1AdapterError ? err.code : ''
      if (client && (code === 'timeout' || code === 'connect_failed' || code === 'pg_commit_unknown' || code.startsWith('pg_08') || code.startsWith('pg_57P'))) {
        this.broken.add(client)
      }
      throw err
    } finally {
      // `ctx.waitUntil()` work outlives the handler: once the invocation connection is closed, each later
      // operation opens its own short-lived client and closes it here.
      if (this.closed || (client && this.broken.has(client))) await this.discardClient()
      release()
    }
  }

  private async discardClient(): Promise<void> {
    const target = this.client
    this.client = null
    this.connectPromise = null
    if (!target) return
    const ended = Promise.resolve().then(() => target.end()).catch(() => undefined)
    // A dead peer never answers Terminate; do not let teardown hang the request.
    let timer: ReturnType<typeof setTimeout> | undefined
    await Promise.race([ended, new Promise<void>((resolve) => { timer = setTimeout(resolve, 2_000) })])
    if (timer !== undefined) clearTimeout(timer)
  }

  async close(): Promise<void> {
    this.closed = true
    // Wait for any in-flight operation before tearing down the socket.
    try {
      await this.queue
    } catch {
      // ignore prior query errors
    }
    await this.discardClient()
  }

  /**
   * Create a short-lived independent PG connection using the same Hyperdrive target and
   * client factory (Card #957 Condition 4: independent transactions like `paper_order_sizing_v1`
   * must never share or abort an outer transaction).
   */
  createIndependentConnection(): InvocationPgConnection {
    return new InvocationPgConnection(this.connectionString, this.clientFactory, this.readOnly)
  }
}

// ─── Active PG Transaction Context (W3 `withDomainTransaction` + F11 Guard) ──

export interface ActivePgHeldLock {
  readonly kind: 'advisory' | 'row'
  readonly domain: DataDomain
  readonly key: string
  readonly hashFn?: 'hashtextextended' | 'hashtext'
  readonly sql?: string
  readonly params?: readonly unknown[]
  readonly lockTag?: string
}

export interface ActivePgTransactionState {
  readonly connection: InvocationPgConnection
  readonly client: PgClientLike
  readonly domain: DataDomain
  readonly heldLocks: ActivePgHeldLock[]
  maxOrderTuple: readonly [number, number, string] | null
  savepointSeq: number
  aborted: boolean
  /** Set once COMMIT/ROLLBACK was sent: late (un-awaited) work must not reuse this client. */
  finished?: boolean
}

const activePgTxStorage = new AsyncLocalStorage<ActivePgTransactionState | undefined>()

const ADVISORY_HASHTEXTEXTENDED_RE = /hashtextextended\s*\(\s*'([^']+)'\s*(\|\|)?/i
const ADVISORY_HASHTEXT_RE = /pg_advisory_xact_lock\s*\(\s*hashtext\s*\(/i
const ROW_LOCK_TABLE_RE = /\bFROM\s+([a-zA-Z_][a-zA-Z0-9_.]*)/i
const ROW_LOCK_FOR_UPDATE_RE = /\bFOR\s+(?:NO\s+KEY\s+)?UPDATE\b/i
const ROW_LOCK_FOR_SHARE_RE = /\bFOR\s+(?:KEY\s+)?SHARE\b/i

/**
 * Deterministically check whether an active PG transaction holds a lock satisfying
 * a registry `locks[]` requirement (advisory lock prefix/exact key or row lock table+strength).
 */
export function isRequiredLockHeld(
  activeTx: Pick<ActivePgTransactionState, 'heldLocks'>,
  requiredLock: string,
): boolean {
  const req = String(requiredLock ?? '').trim()
  if (!req || req.toLowerCase() === 'single_row') return true

  // 1. Advisory lock: hashtextextended('prefix:' || $1::text, 0) or hashtextextended('exact', 0)
  const extMatch = ADVISORY_HASHTEXTEXTENDED_RE.exec(req)
  if (extMatch) {
    const literal = extMatch[1]
    const isPrefix = Boolean(extMatch[2])
    return activeTx.heldLocks.some((held) => {
      if (held.kind !== 'advisory') return false
      if (held.hashFn && held.hashFn !== 'hashtextextended') return false
      return isPrefix ? held.key.startsWith(literal) : held.key === literal
    })
  }

  // 2. Advisory lock: hashtext($1::text)
  if (ADVISORY_HASHTEXT_RE.test(req)) {
    return activeTx.heldLocks.some((held) => held.kind === 'advisory' && held.key.length > 0)
  }

  // 3. Row lock: SELECT ... FROM schema.table ... FOR UPDATE / FOR SHARE
  const tableMatch = ROW_LOCK_TABLE_RE.exec(req)
  const reqForUpdate = ROW_LOCK_FOR_UPDATE_RE.test(req)
  const reqForShare = ROW_LOCK_FOR_SHARE_RE.test(req)
  if (tableMatch && (reqForUpdate || reqForShare)) {
    const reqTable = tableMatch[1].toLowerCase()
    return activeTx.heldLocks.some((held) => {
      if (held.kind !== 'row' || !held.sql) return false
      const heldTable = ROW_LOCK_TABLE_RE.exec(held.sql)?.[1]?.toLowerCase()
      if (!heldTable) return false
      const tableMatches =
        heldTable === reqTable ||
        heldTable.endsWith(`.${reqTable}`) ||
        reqTable.endsWith(`.${heldTable}`)
      if (!tableMatches) return false
      const heldForUpdate = ROW_LOCK_FOR_UPDATE_RE.test(held.sql)
      const heldForShare = ROW_LOCK_FOR_SHARE_RE.test(held.sql)
      if (reqForUpdate) return heldForUpdate
      return heldForUpdate || heldForShare
    })
  }

  // 4. Explicit lockTag / exact match fallback
  const reqLower = req.toLowerCase()
  return activeTx.heldLocks.some(
    (held) =>
      held.lockTag?.toLowerCase() === reqLower ||
      held.key.toLowerCase() === reqLower ||
      (held.sql ? held.sql.trim().toLowerCase() === reqLower : false),
  )
}

export function getActivePgTransactionForConnection(
  connection: InvocationPgConnection,
): ActivePgTransactionState | null {
  const tx = activePgTxStorage.getStore()
  if (!tx || tx.connection !== connection || tx.finished) return null
  return tx
}

export function getCurrentActivePgTransaction(): ActivePgTransactionState | null {
  return activePgTxStorage.getStore() ?? null
}

export function runWithActivePgTransaction<T>(
  state: ActivePgTransactionState | undefined,
  fn: () => Promise<T> | T,
): Promise<T> | T {
  return activePgTxStorage.run(state, fn)
}

/** D1 handle for a domain whose routing cannot be resolved: nothing runs, every use rejects with the routing error. */
function createUnavailableDatabase(error: Error): D1Database {
  const fail = async (): Promise<never> => {
    throw error
  }
  const statement = {
    bind: () => statement,
    first: fail,
    all: fail,
    run: fail,
    raw: fail,
  } as unknown as D1PreparedStatement
  return {
    prepare: () => statement,
    batch: fail,
    exec: fail,
    dump: fail,
  } as unknown as D1Database
}

// ─── D1-Compatible Adapter (`PgD1Adapter`) ────────────────────────────────────

const PG_D1_STMT_TAG = Symbol('pgD1PreparedStatement')

interface PgD1PreparedStatementInternal extends D1PreparedStatement {
  readonly [PG_D1_STMT_TAG]: {
    readonly adapter: PgD1Adapter
    readonly d1Sql: string
    readonly params: readonly unknown[]
  }
}

export interface PgD1AdapterOptions {
  readonly domain: DataDomain
  readonly connection: InvocationPgConnection
  readonly registry?: PgSqlRegistryLookup
  readonly readOnly?: boolean
}

export class PgD1Adapter implements D1Database {
  readonly isPgD1Adapter = true as const
  readonly domain: DataDomain
  private readonly connection: InvocationPgConnection
  private readonly registryOverride?: PgSqlRegistryLookup
  private readonly readOnly: boolean

  constructor(options: PgD1AdapterOptions) {
    this.domain = options.domain
    this.connection = options.connection
    this.registryOverride = options.registry
    this.readOnly = options.readOnly === true
  }

  /** Internal accessor for W3 `withDomainTransaction`. */
  getConnection(): InvocationPgConnection {
    return this.connection
  }

  /** Internal accessor for W3 `withDomainTransaction`. */
  isReadOnlySession(): boolean {
    return this.readOnly
  }

  /** Internal helper for W3 `withIndependentDomainTransaction`. */
  cloneWithConnection(connection: InvocationPgConnection): PgD1Adapter {
    return new PgD1Adapter({
      domain: this.domain,
      connection,
      registry: this.registryOverride,
      readOnly: this.readOnly,
    })
  }

  private resolveStatement(d1Sql: string, params: readonly unknown[]): PgResolvedSql {
    const sha8 = sqlSha8(d1Sql)
    const validatedParams = validateBindParams(params, this.domain, sha8)
    const registry = this.registryOverride ?? _activeRegistry
    const resolved = registry.resolve(this.domain, d1Sql, validatedParams)
    if (!resolved || !resolved.pgSql.trim()) {
      throw new PgSqlMissingError(this.domain, sha8)
    }
    if (this.readOnly && resolved.direction === 'write') {
      throw new PgD1AdapterError('pg_readonly_write_forbidden', this.domain, resolved.sha8)
    }
    const requiredLocks = (resolved.locks ?? []).filter((lock) => {
      const trimmed = String(lock ?? '').trim()
      return trimmed !== '' && trimmed.toLowerCase() !== 'single_row'
    })
    if (requiredLocks.length > 0) {
      const activeTx = getActivePgTransactionForConnection(this.connection)
      if (!activeTx || !requiredLocks.every((req) => isRequiredLockHeld(activeTx, req))) {
        // Locked flows go through withDomainTransaction (card #989); never run them unlocked or with the wrong lock.
        throw new PgD1AdapterError('pg_lock_required', this.domain, resolved.sha8)
      }
    }
    return resolved
  }

  private async executeSingle(
    d1Sql: string,
    params: readonly unknown[],
    mode: 'object' | 'array',
  ): Promise<{
    resolved: PgResolvedSql
    raw: PgRawQueryResult
  }> {
    const resolved = this.resolveStatement(d1Sql, params)
    const types = createPgD1TypeParsers(this.domain, resolved.sha8)
    const activeTx = getActivePgTransactionForConnection(this.connection)
    if (activeTx) {
      if (activeTx.aborted) {
        throw new PgD1AdapterError('pg_tx_aborted', this.domain, resolved.sha8)
      }
      try {
        const raw = await activeTx.client.query({
          text: resolved.pgSql,
          values: [...resolved.params],
          ...(mode === 'array' ? { rowMode: 'array' as const } : {}),
          types,
        })
        return { resolved, raw }
      } catch (err) {
        activeTx.aborted = true
        if (err instanceof PgD1AdapterError || err instanceof PgSqlMissingError) throw err
        throw classifyPgDriverError(err, this.domain, resolved.sha8)
      }
    }
    const raw = await this.connection.withLock(this.domain, resolved.sha8, async (client) => {
      try {
        return await client.query({
          text: resolved.pgSql,
          values: [...resolved.params],
          ...(mode === 'array' ? { rowMode: 'array' as const } : {}),
          types,
        })
      } catch (err) {
        if (err instanceof PgD1AdapterError || err instanceof PgSqlMissingError) throw err
        throw classifyPgDriverError(err, this.domain, resolved.sha8)
      }
    })
    return { resolved, raw }
  }

  prepare(query: string): D1PreparedStatement {
    return this.createStatement(query, [])
  }

  private createStatement(d1Sql: string, boundParams: readonly unknown[]): PgD1PreparedStatementInternal {
    const adapter = this
    const sha8 = sqlSha8(d1Sql)
    const stmt: PgD1PreparedStatementInternal = {
      [PG_D1_STMT_TAG]: {
        adapter,
        d1Sql,
        params: boundParams,
      },
      bind(...values: unknown[]): D1PreparedStatement {
        const validated = validateBindParams(values, adapter.domain, sha8)
        return adapter.createStatement(d1Sql, validated)
      },
      async all<T = unknown>(): Promise<D1Result<T>> {
        const { resolved, raw } = await adapter.executeSingle(d1Sql, boundParams, 'object')
        const rows = normalizePgRows(raw.rows ?? [], raw.fields, adapter.domain, resolved.sha8)
        const meta = buildD1Meta({
          rowCount: raw.rowCount,
          rows,
          direction: resolved.direction,
          pgSql: resolved.pgSql,
          returnsId: resolved.returnsId,
          domain: adapter.domain,
          sha8: resolved.sha8,
        })
        return {
          results: rows as T[],
          success: true,
          meta,
        }
      },
      async first<T = unknown>(colName?: string): Promise<T | null> {
        const { resolved, raw } = await adapter.executeSingle(d1Sql, boundParams, 'object')
        const rows = normalizePgRows(raw.rows ?? [], raw.fields, adapter.domain, resolved.sha8)
        if (rows.length === 0) return null
        const firstRow = rows[0]
        if (colName !== undefined) {
          if (!Object.prototype.hasOwnProperty.call(firstRow, colName)) {
            throw new PgD1AdapterError('pg_column_not_found', adapter.domain, resolved.sha8)
          }
          return firstRow[colName] as T
        }
        return firstRow as T
      },
      async run<T = unknown>(): Promise<D1Result<T>> {
        const { resolved, raw } = await adapter.executeSingle(d1Sql, boundParams, 'object')
        const rows = normalizePgRows(raw.rows ?? [], raw.fields, adapter.domain, resolved.sha8)
        const meta = buildD1Meta({
          rowCount: raw.rowCount,
          rows,
          direction: resolved.direction,
          pgSql: resolved.pgSql,
          returnsId: resolved.returnsId,
          domain: adapter.domain,
          sha8: resolved.sha8,
        })
        return {
          results: rows as T[],
          success: true,
          meta,
        }
      },
      async raw<T = unknown[]>(options?: { columnNames?: boolean }): Promise<T[]> {
        const { resolved, raw } = await adapter.executeSingle(d1Sql, boundParams, 'array')
        const rows = normalizePgRawRows(raw.rows ?? [], raw.fields, adapter.domain, resolved.sha8)
        if (options?.columnNames === true) {
          const cols = (raw.fields ?? []).map((f) => f.name)
          return [cols, ...rows] as unknown as T[]
        }
        return rows as unknown as T[]
      },
    }
    return stmt
  }

  async batch<T = unknown>(statements: D1PreparedStatement[]): Promise<D1Result<T>[]> {
    if (!statements.length) return []

    // Pre-validate & resolve ALL statements before opening the PG transaction.
    const resolvedBatch = statements.map((statement) => {
      const inner = (statement as Partial<PgD1PreparedStatementInternal>)[PG_D1_STMT_TAG]
      if (!inner || inner.adapter !== this) {
        throw new PgD1AdapterError('pg_batch_foreign_statement', this.domain, '')
      }
      return this.resolveStatement(inner.d1Sql, inner.params)
    })

    const batchSha8 = resolvedBatch[0].sha8
    const activeTx = getActivePgTransactionForConnection(this.connection)
    if (activeTx) {
      if (activeTx.aborted) {
        throw new PgD1AdapterError('pg_tx_aborted', this.domain, batchSha8)
      }
      const spName = `sv_w3_batch_${++activeTx.savepointSeq}`
      let currentSha8 = batchSha8
      try {
        await activeTx.client.query(`SAVEPOINT ${spName}`)
      } catch (err) {
        activeTx.aborted = true
        throw classifyPgDriverError(err, this.domain, batchSha8)
      }
      try {
        const results: D1Result<T>[] = []
        for (const resolved of resolvedBatch) {
          currentSha8 = resolved.sha8
          const types = createPgD1TypeParsers(this.domain, resolved.sha8)
          const raw = await activeTx.client.query({
            text: resolved.pgSql,
            values: [...resolved.params],
            types,
          })
          const rows = normalizePgRows(raw.rows ?? [], raw.fields, this.domain, resolved.sha8)
          const meta = buildD1Meta({
            rowCount: raw.rowCount,
            rows,
            direction: resolved.direction,
            pgSql: resolved.pgSql,
            returnsId: resolved.returnsId,
            domain: this.domain,
            sha8: resolved.sha8,
          })
          results.push({
            results: rows as T[],
            success: true,
            meta,
          })
        }
        await activeTx.client.query(`RELEASE SAVEPOINT ${spName}`)
        return results
      } catch (err) {
        try {
          await activeTx.client.query(`ROLLBACK TO SAVEPOINT ${spName}`)
          await activeTx.client.query(`RELEASE SAVEPOINT ${spName}`)
        } catch {
          activeTx.aborted = true
        }
        if (err instanceof PgD1AdapterError || err instanceof PgSqlMissingError) throw err
        throw classifyPgDriverError(err, this.domain, currentSha8)
      }
    }

    return this.connection.withLock(this.domain, batchSha8, async (client) => {
      let inTx = false
      let currentSha8 = batchSha8
      try {
        await client.query(this.readOnly ? 'BEGIN READ ONLY' : 'BEGIN')
        inTx = true
        const results: D1Result<T>[] = []
        for (const resolved of resolvedBatch) {
          currentSha8 = resolved.sha8
          const types = createPgD1TypeParsers(this.domain, resolved.sha8)
          const raw = await client.query({
            text: resolved.pgSql,
            values: [...resolved.params],
            types,
          })
          const rows = normalizePgRows(raw.rows ?? [], raw.fields, this.domain, resolved.sha8)
          const meta = buildD1Meta({
            rowCount: raw.rowCount,
            rows,
            direction: resolved.direction,
            pgSql: resolved.pgSql,
            returnsId: resolved.returnsId,
            domain: this.domain,
            sha8: resolved.sha8,
          })
          results.push({
            results: rows as T[],
            success: true,
            meta,
          })
        }
        await client.query('COMMIT')
        inTx = false
        return results
      } catch (err) {
        if (inTx) {
          try {
            await client.query('ROLLBACK')
          } catch {
            // preserve original error
          }
        }
        if (err instanceof PgD1AdapterError || err instanceof PgSqlMissingError) throw err
        throw classifyPgDriverError(err, this.domain, currentSha8)
      }
    })
  }

  async exec(_query: string): Promise<D1ExecResult> {
    throw new PgD1AdapterError('pg_exec_not_supported', this.domain, '')
  }

  async dump(): Promise<ArrayBuffer> {
    throw new PgD1AdapterError('pg_dump_not_supported', this.domain, '')
  }

  /**
   * Direct PG-native executor on the invocation's single `InvocationPgConnection`
   * (used by dynamic-SQL & multi-step transaction callers such as Card #798 retention
   * and audit-json archive). Always sends unnamed queries (no `name` field) with
   * D1-compatible type parsers & row normalization, and enforces `readOnly`.
   */
  getPgExecutor(): PgQueryExecutor {
    const domain = this.domain
    const readOnly = this.readOnly
    const connection = this.connection
    const sendOnClient = async <T = Record<string, unknown>>(
      client: PgClientLike,
      sql: string,
      params: readonly unknown[],
      isWrite: boolean,
    ): Promise<PgQueryResult<T>> => {
      const sha8 = sqlSha8(sql)
      if (readOnly && isWrite) {
        throw new PgD1AdapterError('pg_readonly_write_forbidden', domain, sha8)
      }
      const validated = validateBindParams(params, domain, sha8)
      const types = createPgD1TypeParsers(domain, sha8)
      try {
        const raw = await client.query({
          text: sql,
          values: validated,
          types,
        })
        const rows = normalizePgRows(raw.rows ?? [], raw.fields, domain, sha8)
        return {
          rows: rows as T[],
          rowCount: raw.rowCount ?? rows.length,
        }
      } catch (err) {
        if (err instanceof PgD1AdapterError || err instanceof PgSqlMissingError) throw err
        throw classifyPgDriverError(err, domain, sha8)
      }
    }
    const onClient = (client: PgClientLike): PgQueryExecutor => ({
      query: <T = Record<string, unknown>>(sql: string, params: readonly unknown[]) =>
        sendOnClient<T>(client, sql, params, false),
      execute: (sql: string, params: readonly unknown[]) =>
        sendOnClient(client, sql, params, true),
    })
    const transaction = async <T>(fn: (tx: PgQueryExecutor) => Promise<T>): Promise<T> => {
      if (readOnly) {
        throw new PgD1AdapterError('pg_readonly_write_forbidden', domain, '')
      }
      return connection.withLock(domain, '', async (client) => {
        let inTx = false
        try {
          await client.query('BEGIN')
          inTx = true
          const out = await fn(onClient(client))
          await client.query('COMMIT')
          inTx = false
          return out
        } catch (err) {
          if (inTx) {
            try {
              await client.query('ROLLBACK')
            } catch {
              // preserve original error
            }
          }
          throw err
        }
      })
    }
    return {
      query: <T = Record<string, unknown>>(sql: string, params: readonly unknown[]) =>
        connection.withLock(domain, sqlSha8(sql), (client) => sendOnClient<T>(client, sql, params, false)),
      execute: (sql: string, params: readonly unknown[]) =>
        connection.withLock(domain, sqlSha8(sql), (client) => sendOnClient(client, sql, params, true)),
      transaction,
      batch: (statements) =>
        transaction(async (tx) => {
          const out: PgQueryResult[] = []
          for (const statement of statements) {
            const res = await tx.execute(statement.sql, statement.params)
            out.push({ rows: res.rows ?? [], rowCount: res.rowCount })
          }
          return out
        }),
    }
  }
}

export function isPgD1Database(db: D1Database | null | undefined): db is PgD1Adapter {
  return db instanceof PgD1Adapter
}

export function pgExecutorForDatabase(db: D1Database | null | undefined): PgQueryExecutor | null {
  return db instanceof PgD1Adapter ? db.getPgExecutor() : null
}

// ─── AsyncLocalStorage Routing Scope (`runWithDbRouting`) ────────────────────

export interface FrozenNodeProxyRoutingScope {
  readonly strict: boolean
  readonly domains: Readonly<Record<DataDomain, DomainRoutingDecision>>
  readonly pgExecutorResolver?: (domain: DataDomain) => PgQueryExecutor | null
}

export interface DbRoutingScopeOptions {
  /** Override Hyperdrive binding (e.g. `env.HYPERDRIVE_MONITORING` for monitoring Worker). */
  readonly hyperdriveBinding?: HyperdriveBinding
  /** Custom PG client factory (for live PG16 / unit tests). */
  readonly clientFactory?: PgClientFactory
  /** Override SQL registry for this invocation. */
  readonly registry?: PgSqlRegistryLookup
  /** Read-only session mode (used by monitoring Worker). */
  readonly readOnly?: boolean
  /** Pre-frozen 7-domain routing from outer Python (`NODE_DB_ROUTING_JSON`) for Node jobs (0 KV re-reads). */
  readonly frozenNodeProxyRouting?: FrozenNodeProxyRoutingScope
}

interface DomainRoutingSlot {
  readonly decision: DomainRoutingDecision | null
  readonly error: DomainRoutingConfigError | null
  /** True only when the decision was parsed from a value read from KV in this invocation. */
  readonly fromKv?: boolean
}

interface DbRoutingScopeState {
  readonly entryName: string
  readonly strict: boolean
  readonly domains: Readonly<Record<DataDomain, DomainRoutingSlot>>
  readonly hyperdrive: HyperdriveBinding | undefined
  readonly clientFactory: PgClientFactory
  readonly registry?: PgSqlRegistryLookup
  readonly readOnly: boolean
  readonly transportMode: 'hyperdrive' | 'node_proxy'
  readonly nodeProxyExecutorResolver?: (domain: DataDomain) => PgQueryExecutor | null
  connection: InvocationPgConnection | null
  readonly adapters: Partial<Record<DataDomain, PgD1Adapter>>
}

const routingStorage = new AsyncLocalStorage<DbRoutingScopeState>()

// Isolate-level telemetry, 30s routing cache & strict-mode cache (for unscoped fallback enforcement)
export const DB_ROUTING_CACHE_TTL_MS = 30_000
interface CachedRoutingSnapshot {
  readonly strict: boolean
  readonly domains: Readonly<Record<DataDomain, DomainRoutingSlot>>
  readonly cachedAt: number
}
let _routingConfigCache = new WeakMap<KVNamespace, CachedRoutingSnapshot>()
let _routingClock: () => number = () => performance.now()
let _cachedStrictMode: boolean | null = null
let _strictModeExplicitOverride: boolean | null = null
let _strictRefreshInFlight = false
let _strictRefreshedAt = -Infinity
const LAST_GOOD_PG_MAX_AGE_MS = 10 * 60_000
const _lastGoodPg = new Map<DataDomain, { decision: DomainRoutingDecision; at: number }>()
const _scopeMissingCounts = new Map<string, number>()
const _scopeMissingWarned = new Set<string>()
let _telemetrySink: ((metric: string, detail: { entry: string; domain: DataDomain }) => void) | null = null

export function parseDbRoutingStrictRaw(raw: string | null | undefined): boolean {
  if (raw == null) return false
  const trimmed = raw.trim().toLowerCase()
  if (!trimmed || trimmed === '0' || trimmed === 'false' || trimmed === 'off' || trimmed === 'no') {
    return false
  }
  if (trimmed === '1' || trimmed === 'true' || trimmed === 'on' || trimmed === 'yes') {
    return true
  }
  try {
    const parsed = JSON.parse(raw) as unknown
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const rec = parsed as Record<string, unknown>
      if (typeof rec.strict === 'boolean') return rec.strict
      if (typeof rec.enabled === 'boolean') return rec.enabled
    }
  } catch {
    // fall through
  }
  // A value is present but not understood: strict, so nothing is guessed as D1.
  return true
}

export function setDbRoutingStrictForTesting(enabled: boolean | null): void {
  _strictModeExplicitOverride = enabled
  if (enabled !== null) _cachedStrictMode = enabled
}

export function setDbRoutingClockForTesting(clock: (() => number) | null): void {
  _routingClock = clock ?? (() => performance.now())
}

export function setDbRoutingTelemetrySink(
  sink: ((metric: string, detail: { entry: string; domain: DataDomain }) => void) | null,
): void {
  _telemetrySink = sink
}

export function getDbRoutingScopeMissingCounts(): Record<string, number> {
  return Object.fromEntries(_scopeMissingCounts.entries())
}

export function resetDbRoutingScopeMissingCounts(): void {
  _scopeMissingCounts.clear()
  _scopeMissingWarned.clear()
  _cachedStrictMode = null
  _strictModeExplicitOverride = null
  _strictRefreshedAt = -Infinity
  _lastGoodPg.clear()
  _routingConfigCache = new WeakMap<KVNamespace, CachedRoutingSnapshot>()
  _routingClock = () => performance.now()
}

type KvReadOutcome = { readonly ok: true; readonly raw: string | null } | { readonly ok: false }

/** One retry: a single failed KV read must not change what the invocation does. */
async function readKvText(kv: KVNamespace, key: string): Promise<string | null> {
  try {
    return await kv.get(key, 'text')
  } catch {
    return await kv.get(key, 'text')
  }
}

async function readKvTextSettled(kv: KVNamespace, key: string): Promise<KvReadOutcome> {
  try {
    return { ok: true, raw: await readKvText(kv, key) }
  } catch {
    return { ok: false }
  }
}

export interface PgRoutingStatusReport {
  readonly strict: boolean
  readonly hyperdrive_bound: boolean
}

/**
 * Deploy-time PG routing readiness snapshot for Worker status endpoints (SPEC §8.3 #2/#5).
 * Reports two booleans only — never returns connection strings, env values, or secrets.
 */
export function buildPgRoutingStatus(
  env: {
    DB_ROUTING_STRICT?: unknown
    HYPERDRIVE?: HyperdriveBinding
    HYPERDRIVE_MONITORING?: HyperdriveBinding
  } | null | undefined,
  hyperdriveKey: 'HYPERDRIVE' | 'HYPERDRIVE_MONITORING' = 'HYPERDRIVE',
): PgRoutingStatusReport {
  let strict = false
  let hyperdriveBound = false
  try {
    const rawStrict = (env as Record<string, unknown> | null | undefined)?.DB_ROUTING_STRICT
    strict = typeof rawStrict === 'string' && parseDbRoutingStrictRaw(rawStrict)
  } catch {
    strict = false
  }
  try {
    const binding = (env as Record<string, unknown> | null | undefined)?.[hyperdriveKey] as HyperdriveBinding | undefined
    hyperdriveBound = Boolean(binding?.connectionString?.trim())
  } catch {
    hyperdriveBound = false
  }
  return { strict, hyperdrive_bound: hyperdriveBound }
}

/**
 * Deploy-time marker that PG may be in use: a Hyperdrive binding or `DB_ROUTING_STRICT`.
 * Until one of them is deployed no domain can be on PG, so an unreadable KV keeps the D1 path
 * (production is unchanged). Once present, an unreadable KV never falls back to D1.
 */
function pgMayBeInUse(env: Partial<Bindings> | null | undefined, options: DbRoutingScopeOptions): boolean {
  if (options.hyperdriveBinding?.connectionString?.trim() || env?.HYPERDRIVE?.connectionString?.trim()) return true
  const marker = (env as Record<string, unknown> | null | undefined)?.DB_ROUTING_STRICT
  return typeof marker === 'string' && parseDbRoutingStrictRaw(marker)
}

function d1Decision(domain: DataDomain, releaseRef: string | null = null): DomainRoutingDecision {
  return Object.freeze({ domain, engine: 'd1' as const, rawMode: 'd1' as const, updatedAt: null, releaseRef })
}

function recordScopeMissing(entry: string, domain: DataDomain, emitWarn = true): void {
  const metric = `db_routing_scope_missing:${entry}`
  _scopeMissingCounts.set(metric, (_scopeMissingCounts.get(metric) ?? 0) + 1)
  if (emitWarn && !_scopeMissingWarned.has(metric)) {
    _scopeMissingWarned.add(metric)
    console.warn(`[pgD1Adapter] ${metric} domain=${domain}`)
  }
  _telemetrySink?.(metric, { entry, domain })
}

function effectiveStrictFlag(env: Partial<Bindings> | Record<string, unknown> | null | undefined): boolean {
  if (_strictModeExplicitOverride !== null) return _strictModeExplicitOverride
  if (_cachedStrictMode !== null) return _cachedStrictMode
  const envStrict = (env as Record<string, unknown> | null | undefined)?.DB_ROUTING_STRICT
  if (typeof envStrict === 'string') return parseDbRoutingStrictRaw(envStrict)
  return false
}

function triggerBackgroundStrictRefresh(kv: KVNamespace | undefined): void {
  if (!kv || typeof kv.get !== 'function' || _strictRefreshInFlight || _strictModeExplicitOverride !== null) {
    return
  }
  // Unscoped callers may loop over thousands of lookups (Node job runners): at most one refresh a minute.
  const now = _routingClock()
  if (now - _strictRefreshedAt < 60_000) return
  _strictRefreshedAt = now
  _strictRefreshInFlight = true
  Promise.resolve()
    .then(() => kv.get(DB_ROUTING_STRICT_KV_KEY, 'text'))
    .then((raw) => {
      _cachedStrictMode = parseDbRoutingStrictRaw(raw)
    })
    .catch(() => {
      // ignore background refresh error
    })
    .finally(() => {
      _strictRefreshInFlight = false
    })
}

async function readRoutingStateOnce(
  env: Partial<Bindings> | null | undefined,
  entryName: string,
  options: DbRoutingScopeOptions,
): Promise<DbRoutingScopeState> {
  // SPEC §2 #5: Paper sandbox always stays on its local SQLite, never reads KV or opens PG.
  if (scopedPaperAccountId() !== null) {
    const sandboxDomains = {} as Record<DataDomain, DomainRoutingSlot>
    for (const domain of PG_ADAPTER_DOMAINS) {
      sandboxDomains[domain] = {
        decision: Object.freeze({
          domain,
          engine: 'd1' as const,
          rawMode: 'd1_only' as const,
          updatedAt: null,
          releaseRef: 'native_paper_sandbox',
        }),
        error: null,
      }
    }
    return {
      entryName,
      strict: false,
      domains: Object.freeze(sandboxDomains),
      hyperdrive: undefined,
      clientFactory: options.clientFactory ?? createDefaultPgClient,
      registry: options.registry,
      readOnly: options.readOnly === true,
      transportMode: 'hyperdrive',
      connection: null,
      adapters: {},
    }
  }

  // SPEC §2.5 #2: Node Cloud Run jobs receive the frozen 7-domain routing snapshot from outer
  // Python and MUST NOT re-read KV. PG domains talk to outer Python's 127.0.0.1 loopback proxy.
  if (options.frozenNodeProxyRouting) {
    const frozen = options.frozenNodeProxyRouting
    const proxySlots = {} as Record<DataDomain, DomainRoutingSlot>
    for (const domain of PG_ADAPTER_DOMAINS) {
      const dec = frozen.domains[domain]
      proxySlots[domain] = dec
        ? { decision: Object.freeze({ ...dec }), error: null, fromKv: true }
        : { decision: null, error: new DomainRoutingConfigError('routing_config_missing', domain) }
    }
    return {
      entryName,
      strict: frozen.strict,
      domains: Object.freeze(proxySlots),
      hyperdrive: undefined,
      clientFactory: options.clientFactory ?? createDefaultPgClient,
      registry: options.registry,
      readOnly: options.readOnly === true,
      transportMode: 'node_proxy',
      nodeProxyExecutorResolver: frozen.pgExecutorResolver,
      connection: null,
      adapters: {},
    }
  }

  const kv = env?.KV
  const failClosed = pgMayBeInUse(env, options)
  const hyperdrive = options.hyperdriveBinding ?? (env as Partial<Bindings> | undefined)?.HYPERDRIVE

  // Card #988 SA #3: No Hyperdrive binding and no DB_ROUTING_STRICT marker -> PG cannot be active,
  // so D1 mode performs 0 KV reads (zero latency / KV read cost before PG is wired).
  if (!failClosed && _strictModeExplicitOverride === null) {
    const d1Slots = {} as Record<DataDomain, DomainRoutingSlot>
    for (const domain of PG_ADAPTER_DOMAINS) {
      d1Slots[domain] = { decision: d1Decision(domain), error: null }
    }
    return {
      entryName,
      strict: false,
      domains: Object.freeze(d1Slots),
      hyperdrive: undefined,
      clientFactory: options.clientFactory ?? createDefaultPgClient,
      registry: options.registry,
      readOnly: options.readOnly === true,
      transportMode: 'hyperdrive',
      connection: null,
      adapters: {},
    }
  }

  const hasKv = Boolean(kv && typeof kv.get === 'function')
  const now = _routingClock()

  // Card #988 SA #1: Per-isolate 30s cache keyed by KVNamespace. A request captures a frozen
  // snapshot at entry so routing never flips mid-request even if the cache expires later.
  if (hasKv && kv && _strictModeExplicitOverride === null) {
    const cached = _routingConfigCache.get(kv)
    if (cached) {
      if (now - cached.cachedAt < DB_ROUTING_CACHE_TTL_MS) {
        return {
          entryName,
          strict: cached.strict,
          domains: cached.domains,
          hyperdrive,
          clientFactory: options.clientFactory ?? createDefaultPgClient,
          registry: options.registry,
          readOnly: options.readOnly === true,
          transportMode: 'hyperdrive',
          connection: null,
          adapters: {},
        }
      }
      // Expired: evict immediately so a subsequent KV failure can never serve stale cache as success.
      _routingConfigCache.delete(kv)
    }
  }

  let strict = _strictModeExplicitOverride ?? _cachedStrictMode ?? failClosed
  const slots = {} as Record<DataDomain, DomainRoutingSlot>

  if (!hasKv || !kv) {
    for (const domain of PG_ADAPTER_DOMAINS) {
      slots[domain] = strict
        ? { decision: null, error: new DomainRoutingConfigError('routing_kv_binding_missing', domain) }
        : { decision: d1Decision(domain), error: null }
    }
    return {
      entryName,
      strict,
      domains: Object.freeze(slots),
      hyperdrive,
      clientFactory: options.clientFactory ?? createDefaultPgClient,
      registry: options.registry,
      readOnly: options.readOnly === true,
      transportMode: 'hyperdrive',
      connection: null,
      adapters: {},
    }
  }

  // Card #988 SA #2: Read all 8 KV keys (db:routing:strict + 7 domains) concurrently in ONE batch.
  const [strictOutcome, ...domainOutcomes] = await Promise.all([
    readKvTextSettled(kv, DB_ROUTING_STRICT_KV_KEY),
    ...PG_ADAPTER_DOMAINS.map((domain) => readKvTextSettled(kv, pgNativeRoutingKvKey(domain))),
  ])

  if (strictOutcome.ok && _strictModeExplicitOverride === null) {
    strict = parseDbRoutingStrictRaw(strictOutcome.raw)
    _cachedStrictMode = strict
  }

  const readCompletedAt = _routingClock()
  let allClean = strictOutcome.ok

  for (let i = 0; i < PG_ADAPTER_DOMAINS.length; i += 1) {
    const domain = PG_ADAPTER_DOMAINS[i]
    const outcome = domainOutcomes[i]
    if (!outcome.ok) {
      allClean = false
      const lastGood = _lastGoodPg.get(domain)
      if (lastGood && readCompletedAt - lastGood.at <= LAST_GOOD_PG_MAX_AGE_MS) {
        slots[domain] = { decision: lastGood.decision, error: null }
        continue
      }
      if (!strict && !failClosed) {
        console.warn(`[pgD1Adapter] routing_config_unreadable:${domain} entry=${entryName} engine=d1`)
        slots[domain] = { decision: d1Decision(domain, 'kv_unreadable_pg_not_enabled'), error: null }
        continue
      }
      slots[domain] = {
        decision: null,
        error: new DomainRoutingConfigError('routing_config_unreadable', domain),
      }
      continue
    }

    const raw = outcome.raw
    if (raw == null || raw.trim() === '') {
      if (strict) {
        allClean = false
        slots[domain] = {
          decision: null,
          error: new DomainRoutingConfigError('routing_config_missing', domain),
        }
      } else {
        slots[domain] = {
          decision: d1Decision(domain),
          error: null,
        }
      }
      continue
    }

    try {
      const decision = parseDomainRoutingRaw(domain, raw)
      if (decision.engine === 'pg') _lastGoodPg.set(domain, { decision, at: readCompletedAt })
      else _lastGoodPg.delete(domain)
      slots[domain] = { decision, error: null, fromKv: true }
    } catch (err) {
      allClean = false
      slots[domain] = {
        decision: null,
        error:
          err instanceof DomainRoutingConfigError
            ? err
            : new DomainRoutingConfigError('routing_config_invalid_shape', domain),
      }
    }
  }

  const frozenSlots = Object.freeze(slots)
  if (allClean && _strictModeExplicitOverride === null) {
    // Age counts from the start of the read, and a slow older read never replaces a newer snapshot.
    const newer = _routingConfigCache.get(kv)
    if (!newer || newer.cachedAt <= now) {
      _routingConfigCache.set(kv, { strict, domains: frozenSlots, cachedAt: now })
    }
  } else {
    _routingConfigCache.delete(kv)
  }

  return {
    entryName,
    strict,
    domains: frozenSlots,
    hyperdrive,
    clientFactory: options.clientFactory ?? createDefaultPgClient,
    registry: options.registry,
    readOnly: options.readOnly === true,
    transportMode: 'hyperdrive',
    connection: null,
    adapters: {},
  }
}

/**
 * Wrap a Worker entrypoint (`fetch`, `scheduled`, `queue`, Durable Object turn,
 * or monitoring `fetch`) so all 7 domains' KV routing configs are read ONCE at
 * invocation start into `AsyncLocalStorage`, and at most ONE PG connection is
 * opened lazily and ALWAYS closed in `finally`.
 *
 * Nested calls inherit the active scope so routing never flips mid-invocation.
 */
export async function runWithDbRouting<T>(
  env: Partial<Bindings> | null | undefined,
  entryName: string,
  fn: () => Promise<T> | T,
  options: DbRoutingScopeOptions = {},
): Promise<T> {
  if (routingStorage.getStore()) {
    return await fn()
  }
  const state = await readRoutingStateOnce(env, entryName, options)
  return routingStorage.run(state, async () => {
    try {
      return await fn()
    } finally {
      if (state.connection) {
        await state.connection.close()
      }
    }
  })
}

/** Convenience wrapper for Durable Object entrypoints (`fetch` / `alarm` / RPC). */
export function runWithDurableObjectDbRouting<T>(
  env: Partial<Bindings> | null | undefined,
  doName: string,
  fn: () => Promise<T> | T,
  options: DbRoutingScopeOptions = {},
): Promise<T> {
  return runWithDbRouting(env, `do:${doName}`, fn, options)
}

/** Inspect active routing scope (for diagnostics & tests). */
export function currentDbRoutingScope(): {
  readonly entryName: string
  readonly strict: boolean
  readonly isNodeProxy: boolean
  readonly getEngine: (domain: DataDomain) => DbEngine
  readonly getRawMode: (domain: DataDomain) => string
  readonly getDecision: (domain: DataDomain) => DomainRoutingDecision
  readonly connectionsOpened: () => number
} | null {
  const store = routingStorage.getStore()
  if (!store) return null
  return {
    entryName: store.entryName,
    strict: store.strict,
    isNodeProxy: store.transportMode === 'node_proxy',
    getEngine(domain: DataDomain): DbEngine {
      const slot = store.domains[domain]
      if (slot.error) throw slot.error
      if (!slot.decision) throw new DomainRoutingConfigError('routing_config_missing', domain)
      return slot.decision.engine
    },
    getRawMode(domain: DataDomain): string {
      const slot = store.domains[domain]
      if (slot.error) throw slot.error
      if (!slot.decision) throw new DomainRoutingConfigError('routing_config_missing', domain)
      return slot.decision.rawMode
    },
    getDecision(domain: DataDomain): DomainRoutingDecision {
      const slot = store.domains[domain]
      if (slot.error) throw slot.error
      if (!slot.decision) throw new DomainRoutingConfigError('routing_config_missing', domain)
      return slot.decision
    },
    connectionsOpened: () => store.connection?.connectionsOpened ?? 0,
  }
}

function scopeConnection(
  store: DbRoutingScopeState,
  env?: Partial<Bindings> | null,
): InvocationPgConnection | null {
  if (store.connection) return store.connection
  const connectionString = (store.hyperdrive ?? env?.HYPERDRIVE)?.connectionString?.trim() ?? ''
  if (!connectionString) return null
  store.connection = new InvocationPgConnection(connectionString, store.clientFactory, store.readOnly)
  return store.connection
}

function driverSafeError(err: unknown, domain: DataDomain): Error {
  const classified = classifyPgDriverError(err, domain, '')
  // `routed*` helpers classify by the 5-character SQLSTATE on `.code`.
  return Object.assign(new Error(classified.message), {
    name: classified.code === 'timeout' ? 'TimeoutError' : 'PgScopedExecutorError',
    code: classified.sqlstate ?? classified.code,
  })
}

/** `PgQueryExecutor` for the PR #895 `routed*` helpers, on the invocation's single connection. */
function createScopedPgExecutor(domain: DataDomain, connection: InvocationPgConnection): PgQueryExecutor {
  const types = createPgD1TypeParsers(domain, '')
  const onClient = (client: PgClientLike): PgQueryExecutor => {
    const send = async (sql: string, params: readonly unknown[]) => {
      const raw = await client.query({ text: sql, values: [...params], types })
      return { rows: raw.rows ?? [], rowCount: raw.rowCount ?? 0 }
    }
    return {
      query: async <T = Record<string, unknown>>(sql: string, params: readonly unknown[]) =>
        await send(sql, params) as PgQueryResult<T>,
      execute: async (sql, params) => await send(sql, params) as PgQueryResult,
    }
  }
  const locked = async <T>(fn: (client: PgClientLike) => Promise<T>): Promise<T> => {
    // Inside withDomainTransaction the mutex is already held by this call chain: join that transaction
    // instead of waiting for ourselves forever.
    const activeTx = getActivePgTransactionForConnection(connection)
    if (activeTx) {
      if (activeTx.aborted) throw new PgD1AdapterError('pg_tx_aborted', domain, '')
      try {
        return await fn(activeTx.client)
      } catch (err) {
        activeTx.aborted = true
        const classified = classifyPgDriverError(err, domain, '')
        if (classified.code === 'query_failed') throw err
        throw driverSafeError(sqlstateCarrier(classified), domain)
      }
    }
    try {
      return await connection.withLock(domain, '', async (client) => {
        try {
          return await fn(client)
        } catch (err) {
          const classified = classifyPgDriverError(err, domain, '')
          if (classified.code === 'query_failed') throw err
          throw classified
        }
      })
    } catch (err) {
      if (err instanceof PgD1AdapterError) throw driverSafeError(sqlstateCarrier(err), domain)
      throw err
    }
  }
  const transaction = <T>(fn: (tx: PgQueryExecutor) => Promise<T>): Promise<T> => locked(async (client) => {
    if (getActivePgTransactionForConnection(connection)) return await fn(onClient(client))
    await client.query('BEGIN')
    try {
      const out = await fn(onClient(client))
      await client.query('COMMIT')
      return out
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined)
      throw err
    }
  })
  return {
    query: (sql, params) => locked((client) => onClient(client).query(sql, params)),
    execute: (sql, params) => locked((client) => onClient(client).execute(sql, params)),
    transaction,
    batch: (statements) => transaction(async (tx) => {
      const out: PgQueryResult[] = []
      for (const statement of statements) out.push(await tx.query(statement.sql, statement.params))
      return out
    }),
  }
}

function sqlstateCarrier(err: PgD1AdapterError): unknown {
  return err.sqlstate ? { code: err.sqlstate } : err
}

setScopedRoutingBridge({
  decision(domain) {
    const slot = routingStorage.getStore()?.domains[domain]
    return slot?.fromKv ? slot.decision : null
  },
  executor(domain) {
    const store = routingStorage.getStore()
    if (!store || scopedPaperAccountId() !== null) return null
    if (store.transportMode === 'node_proxy') {
      return store.nodeProxyExecutorResolver?.(domain) ?? null
    }
    const connection = scopeConnection(store)
    return connection ? createScopedPgExecutor(domain, connection) : null
  },
})

/**
 * Internal helper for W3 `withIndependentDomainTransaction` (Card #957 Condition 4):
 * runs `fn` inside a cloned routing scope backed by a fresh independent PG connection
 * (with no inherited active PG transaction) and always closes that connection in `finally`.
 */
export async function runWithIndependentPgRoutingConnection<T>(
  connection: InvocationPgConnection,
  fn: (independentConn: InvocationPgConnection) => Promise<T>,
): Promise<T> {
  const store = routingStorage.getStore()
  const independentConn = connection.createIndependentConnection()
  try {
    if (!store) {
      return await activePgTxStorage.run(undefined, () => fn(independentConn))
    }
    const childState: DbRoutingScopeState = {
      ...store,
      connection: independentConn,
      adapters: {},
    }
    return await routingStorage.run(childState, () => activePgTxStorage.run(undefined, () => fn(independentConn)))
  } finally {
    await independentConn.close()
  }
}

/**
 * Resolve the PG connection for a domain transaction (or return `null` in D1 / sandbox mode
 * so `withDomainTransaction` runs `fn()` directly with ZERO extra queries).
 */
export function resolvePgTransactionTarget(
  envOrDb: Partial<Bindings> | D1Database | null | undefined,
  domain: DataDomain,
): { readonly connection: InvocationPgConnection; readonly readOnly: boolean; readonly adapter?: PgD1Adapter } | null {
  if (!envOrDb) return null
  if (envOrDb instanceof PgD1Adapter) {
    return {
      connection: envOrDb.getConnection(),
      readOnly: envOrDb.isReadOnlySession(),
      adapter: envOrDb,
    }
  }
  // Native D1Database binding (not PgD1Adapter) -> D1 mode no-op
  if (typeof (envOrDb as Partial<D1Database>).prepare === 'function') {
    return null
  }
  // Paper sandbox always stays on local SQLite
  if (scopedPaperAccountId() !== null) return null

  const store = routingStorage.getStore()
  if (!store) return null
  const slot = store.domains[domain]
  if (slot.error || !slot.decision) {
    throw slot.error ?? new DomainRoutingConfigError('routing_config_missing', domain)
  }
  if (slot.decision.engine !== 'pg') {
    return null
  }
  const connection = scopeConnection(store, envOrDb as Partial<Bindings>)
  if (!connection) {
    throw new PgD1AdapterError('pg_hyperdrive_binding_missing', domain, '')
  }
  return { connection, readOnly: store.readOnly }
}

/**
 * Read-only inspection of active PG-routed domains in the current `runWithDbRouting` scope.
 * Never reads D1, never triggers `recordScopeMissing`; returns `[]` outside a routing scope
 * or when all checked domains remain on D1.
 */
export function listActivePgRoutedDomains(requestedDomain?: string | null): DataDomain[] {
  const store = routingStorage.getStore()
  if (!store) return []
  const normalized = typeof requestedDomain === 'string' ? requestedDomain.trim().toLowerCase() : ''
  const domainsToCheck: readonly DataDomain[] = normalized && (PG_ADAPTER_DOMAINS as readonly string[]).includes(normalized)
    ? [normalized as DataDomain]
    : PG_ADAPTER_DOMAINS
  return domainsToCheck.filter((domain) => store.domains[domain]?.decision?.engine === 'pg')
}

/**
 * Called synchronously by `databaseForDataDomain(env, domain)`.
 *
 * Returns:
 *   - `null` when routing is `'d1'` (caller returns the exact original D1 binding untouched).
 *   - `PgD1Adapter` when routing is `'pg'`.
 *
 * When called outside `runWithDbRouting`:
 *   - `db:routing:strict` OFF: records `db_routing_scope_missing:<entry>` and returns `null` (D1 fallback).
 *   - `db:routing:strict` ON: throws `DbRoutingScopeMissingError` immediately (fail-closed).
 */
export function resolvePgD1AdapterForDomain(
  env: Partial<Bindings> | null | undefined,
  domain: DataDomain,
  entryHint?: string,
): D1Database | null {
  // Paper sandbox is handled by `scopedPaperDatabase` before this point,
  // but guard here too so direct callers never leave the sandbox.
  if (scopedPaperAccountId() !== null) return null

  const store = routingStorage.getStore()
  if (!store) {
    const entry = entryHint || `unscoped:${domain}`
    const strict = effectiveStrictFlag(env)
    const pgActive = pgMayBeInUse(env, {})
    recordScopeMissing(entry, domain, strict || pgActive)
    if (strict) {
      throw new DbRoutingScopeMissingError(entry, domain)
    }
    // No Hyperdrive binding and no DB_ROUTING_STRICT marker: PG cannot be active, so D1 mode reads no KV here.
    if (pgActive) triggerBackgroundStrictRefresh(env?.KV)
    return null
  }

  // Routing errors surface when the handle is USED, not when it is looked up: callers evaluate
  // `databaseForDataDomain()` as an argument, outside the buffer-and-continue path that keeps
  // sells going when only the audit domain is unavailable.
  const slot = store.domains[domain]
  if (slot.error || !slot.decision) {
    return createUnavailableDatabase(slot.error ?? new DomainRoutingConfigError('routing_config_missing', domain))
  }
  if (slot.decision.engine === 'd1') {
    return null
  }
  // SPEC §2.5 #2: In Node Cloud Run jobs, PG domains are already bound to the loopback
  // proxy D1 client pointing at outer Python (no Hyperdrive binding exists in Node).
  if (store.transportMode === 'node_proxy') {
    return null
  }

  const existing = store.adapters[domain]
  if (existing) return existing

  const connection = scopeConnection(store, env)
  if (!connection) {
    return createUnavailableDatabase(new PgD1AdapterError('pg_hyperdrive_binding_missing', domain, ''))
  }
  const adapter = new PgD1Adapter({
    domain,
    connection,
    registry: store.registry,
    readOnly: store.readOnly,
  })
  store.adapters[domain] = adapter
  return adapter
}
