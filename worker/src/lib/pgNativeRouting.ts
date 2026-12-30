/**
 * Card #953 (P0): Per-domain D1 / PostgreSQL-native switching framework.
 *
 * SPEC: output/cloudsql-pg-native-cutover-20261225/SPEC.md
 *
 * Invariants:
 *   1. Single routing key per domain: `db:routing:v1:<domain>` for all 7 domains.
 *   2. D1 mode byte-identical: when engine === 'd1', the exact `d1Sql` string and
 *      `params` array are passed unmodified to D1 (`db.prepare(d1Sql).bind(...)`).
 *   3. Flow-start freeze (D2): `freezeFlowRouting()` reads KV ONCE at flow start
 *      into an immutable `FlowRoutingContext`; mid-flow KV changes never mix D1/PG.
 *   4. Fail-closed on missing/unreadable/invalid config: never silently guesses or
 *      falls back to D1 when routing resolution fails or PG transport is missing.
 *   5. Pluggable PG transport: `PgQueryExecutor` decouples SQL call sites from the
 *      final transport choice (Hyperdrive / Cloud Run proxy / direct PG adapter).
 *   6. Single write owner: in PG mode, writes execute ONLY against PG (never D1).
 *   7. Logging discipline: errors and logs carry ONLY static codes and domain names —
 *      never raw SQL, bound parameter values, or connection strings.
 */

import type { Bindings } from '../types'
import { DATA_DOMAINS, type DataDomain } from './dataDomainRegistry'
import { scopedPaperAccountId } from './paperExecutionScope'

export const PG_NATIVE_ROUTING_KEY_PREFIX = 'db:routing:v1:'

export type DbEngine = 'd1' | 'pg'

export type RawDomainRoutingMode =
  | 'd1'
  | 'd1_only'
  | 'dual_write_read_d1'
  | 'pg'
  | 'pg_native'
  | 'pg_only'

export interface DomainRoutingDecision {
  readonly domain: DataDomain
  readonly engine: DbEngine
  readonly rawMode: RawDomainRoutingMode
  readonly updatedAt: string | null
  readonly releaseRef: string | null
}

export interface PgQueryResult<T = Record<string, unknown>> {
  readonly rows: T[]
  readonly rowCount: number
}

export interface PgExecuteResult {
  readonly rowCount: number
  readonly rows?: Record<string, unknown>[]
}

export interface PgStatementSpec {
  readonly sql: string
  readonly params: readonly unknown[]
}

/**
 * Pluggable PostgreSQL execution transport.
 * Concrete adapters (Hyperdrive, Cloud Run proxy, local PG16 harness) implement
 * this interface so no SQL call site depends on transport wiring (Card #678).
 *
 * Type & transaction contract:
 * - `COUNT(*)` and PostgreSQL `BIGINT` (`int8`) columns may arrive as either
 *   `number` or decimal `string` depending on driver configuration (`int8` ->
 *   `string` to preserve 64-bit precision). Call sites MUST coerce explicitly
 *   via `Number(row?.count ?? 0)`.
 * - `batch()` executes atomically inside a single PostgreSQL transaction
 *   (all-or-nothing rollback on mid-batch failure), unlike non-atomic D1
 *   statement sequences.
 */
export interface PgQueryExecutor {
  query<T = Record<string, unknown>>(
    sql: string,
    params: readonly unknown[],
  ): Promise<PgQueryResult<T>>
  execute(
    sql: string,
    params: readonly unknown[],
  ): Promise<PgExecuteResult>
  transaction?<T>(fn: (tx: PgQueryExecutor) => Promise<T>): Promise<T>
  batch?(statements: readonly PgStatementSpec[]): Promise<PgQueryResult[]>
}

export type PgExecutorResolver = (domain: DataDomain) => PgQueryExecutor | null | undefined

let _defaultPgExecutorResolver: PgExecutorResolver | null = null

/**
 * Register a process-level PG executor factory (swappable once Card #678
 * finalizes the transport). Passing `null` clears it (fail-closed).
 */
export function setDefaultPgExecutorResolver(resolver: PgExecutorResolver | null): void {
  _defaultPgExecutorResolver = resolver
}

/**
 * Resolve the registered default PG executor for a domain without reading KV.
 * Used by Card #965 Cloud SQL-only KV-outage snapshot read/write paths.
 */
export function resolveDefaultPgExecutor(domain: DataDomain): PgQueryExecutor | null {
  assertValidDomain(domain)
  return _defaultPgExecutorResolver?.(domain) ?? null
}

export interface DualSqlSpec {
  readonly id?: string
  readonly d1Sql: string
  readonly pgSql: string
}

export interface FlowRoutingContext {
  readonly flowId: string
  readonly frozenAt: string | null
  readonly domains: Readonly<Partial<Record<DataDomain, DomainRoutingDecision>>>
  getEngine(domain: DataDomain): DbEngine
  getDecision(domain: DataDomain): DomainRoutingDecision
  getPgExecutor(domain: DataDomain): PgQueryExecutor
}

export type DomainRoutingErrorCode =
  | 'routing_domain_invalid'
  | 'routing_kv_binding_missing'
  | 'routing_config_unreadable'
  | 'routing_config_missing'
  | 'routing_config_invalid_json'
  | 'routing_config_invalid_shape'
  | 'routing_config_invalid_mode'
  | 'routing_not_frozen'
  | 'routing_domain_not_frozen'
  | 'routing_not_in_pg_mode'

export type PgTransportErrorCode =
  | 'pg_transport_not_configured'
  | 'pg_sql_missing'
  | 'pg_batch_not_supported'
  | 'pg_transaction_not_supported'

export class DomainRoutingConfigError extends Error {
  readonly code: DomainRoutingErrorCode
  readonly domain: string

  constructor(code: DomainRoutingErrorCode, domain: string) {
    super(`${code}:${domain}`)
    this.name = 'DomainRoutingConfigError'
    this.code = code
    this.domain = domain
  }
}

export class PgTransportUnavailableError extends Error {
  readonly code: PgTransportErrorCode
  readonly domain: DataDomain

  constructor(code: PgTransportErrorCode, domain: DataDomain) {
    super(`${code}:${domain}`)
    this.name = 'PgTransportUnavailableError'
    this.code = code
    this.domain = domain
  }
}

export class PgExecutionError extends Error {
  readonly code: string
  readonly domain: DataDomain
  readonly statementId: string | null

  constructor(code: string, domain: DataDomain, statementId: string | null = null) {
    const suffix = statementId ? `:${statementId}` : ''
    super(`pg_execution_error:${code}:${domain}${suffix}`)
    this.name = 'PgExecutionError'
    this.code = code
    this.domain = domain
    this.statementId = statementId
  }
}

const VALID_DOMAIN_SET = new Set<string>(DATA_DOMAINS)

const MODE_TO_ENGINE: Readonly<Record<RawDomainRoutingMode, DbEngine>> = Object.freeze({
  d1: 'd1',
  d1_only: 'd1',
  dual_write_read_d1: 'd1',
  pg: 'pg',
  pg_native: 'pg',
  pg_only: 'pg',
})

function assertValidDomain(domain: string): asserts domain is DataDomain {
  if (!VALID_DOMAIN_SET.has(domain)) {
    throw new DomainRoutingConfigError('routing_domain_invalid', String(domain))
  }
}

export function pgNativeRoutingKvKey(domain: DataDomain): string {
  assertValidDomain(domain)
  return `${PG_NATIVE_ROUTING_KEY_PREFIX}${domain}`
}

/**
 * Parse raw KV JSON for `db:routing:v1:<domain>` strictly fail-closed.
 * Never guesses or falls back to D1 on missing/malformed config.
 */
export function parseDomainRoutingRaw(
  domain: DataDomain,
  raw: string | null | undefined,
): DomainRoutingDecision {
  assertValidDomain(domain)
  if (raw == null || raw.trim() === '') {
    throw new DomainRoutingConfigError('routing_config_missing', domain)
  }

  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    throw new DomainRoutingConfigError('routing_config_invalid_json', domain)
  }

  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new DomainRoutingConfigError('routing_config_invalid_shape', domain)
  }

  const record = parsed as Record<string, unknown>
  const modeRaw = typeof record.mode === 'string' ? record.mode.trim() : ''
  if (!Object.prototype.hasOwnProperty.call(MODE_TO_ENGINE, modeRaw)) {
    throw new DomainRoutingConfigError('routing_config_invalid_mode', domain)
  }

  const rawMode = modeRaw as RawDomainRoutingMode
  return Object.freeze({
    domain,
    engine: MODE_TO_ENGINE[rawMode],
    rawMode,
    updatedAt: typeof record.updated_at === 'string' ? record.updated_at : null,
    releaseRef: typeof record.release_ref === 'string' ? record.release_ref : null,
  })
}

/**
 * Read `db:routing:v1:<domain>` from KV fail-closed.
 */
export async function resolveDomainRouting(
  env: Pick<Partial<Bindings>, 'KV'> | null | undefined,
  domain: DataDomain,
): Promise<DomainRoutingDecision> {
  assertValidDomain(domain)
  const kv = env?.KV
  if (!kv || typeof kv.get !== 'function') {
    throw new DomainRoutingConfigError('routing_kv_binding_missing', domain)
  }

  let raw: string | null = null
  try {
    raw = await kv.get(pgNativeRoutingKvKey(domain), 'text')
  } catch {
    throw new DomainRoutingConfigError('routing_config_unreadable', domain)
  }

  return parseDomainRoutingRaw(domain, raw)
}

export interface FreezeFlowRoutingOptions {
  flowId?: string
  frozenAt?: string | null
  pgExecutors?: Partial<Record<DataDomain, PgQueryExecutor>>
  pgExecutorResolver?: PgExecutorResolver
}

let _flowSequence = 0

function buildFrozenContext(
  decisions: Partial<Record<DataDomain, DomainRoutingDecision>>,
  options: FreezeFlowRoutingOptions = {},
): FlowRoutingContext {
  const frozenDomains = Object.freeze({ ...decisions })
  const executorSnapshot: Partial<Record<DataDomain, PgQueryExecutor>> = {
    ...(options.pgExecutors ?? {}),
  }
  const resolver = options.pgExecutorResolver
  const flowId = options.flowId ?? `flow-${++_flowSequence}`
  const frozenAt = options.frozenAt ?? null

  const ctx: FlowRoutingContext = {
    flowId,
    frozenAt,
    domains: frozenDomains,
    getDecision(domain: DataDomain): DomainRoutingDecision {
      assertValidDomain(domain)
      const decision = frozenDomains[domain]
      if (!decision) {
        throw new DomainRoutingConfigError('routing_domain_not_frozen', domain)
      }
      return decision
    },
    getEngine(domain: DataDomain): DbEngine {
      return ctx.getDecision(domain).engine
    },
    getPgExecutor(domain: DataDomain): PgQueryExecutor {
      const decision = ctx.getDecision(domain)
      if (decision.engine !== 'pg') {
        throw new DomainRoutingConfigError('routing_not_in_pg_mode', domain)
      }
      const executor = executorSnapshot[domain]
        ?? resolver?.(domain)
        ?? _defaultPgExecutorResolver?.(domain)
        ?? null
      if (!executor) {
        throw new PgTransportUnavailableError('pg_transport_not_configured', domain)
      }
      return executor
    },
  }

  return Object.freeze(ctx)
}

/**
 * Freeze routing decisions ONCE at flow start for the specified domains (D2).
 * Reads KV once per domain and never re-reads mid-flow. Fails closed on any
 * missing, unreadable, or invalid domain routing config.
 */
export async function freezeFlowRouting(
  env: Pick<Partial<Bindings>, 'KV'> | null | undefined,
  domains: readonly DataDomain[],
  options: FreezeFlowRoutingOptions = {},
): Promise<FlowRoutingContext> {
  const uniqueDomains: DataDomain[] = []
  for (const domain of domains) {
    assertValidDomain(domain)
    if (!uniqueDomains.includes(domain)) {
      uniqueDomains.push(domain)
    }
  }

  // F1 (Card #953 CR r2): Inside the native Paper sandbox (`scopedPaperAccountId() != null`),
  // NEVER read `env.KV` (production `KV_READ_POLICY` intentionally forbids `db:` keys so carry
  // policy hash stays intact) and NEVER route to an external PG transport — always pin to the
  // sandbox's private SQLite/D1 database.
  if (scopedPaperAccountId() !== null) {
    const sandboxDecisions: Partial<Record<DataDomain, DomainRoutingDecision>> = {}
    for (const domain of uniqueDomains) {
      sandboxDecisions[domain] = Object.freeze({
        domain,
        engine: 'd1' as const,
        rawMode: 'd1_only' as const,
        updatedAt: null,
        releaseRef: 'native_paper_sandbox',
      })
    }
    return buildFrozenContext(sandboxDecisions, {
      flowId: options.flowId,
      frozenAt: options.frozenAt,
    })
  }

  const decisions: Partial<Record<DataDomain, DomainRoutingDecision>> = {}
  const resolved = await Promise.all(
    uniqueDomains.map((domain) => resolveDomainRouting(env, domain)),
  )
  for (const decision of resolved) {
    decisions[decision.domain] = decision
  }

  return buildFrozenContext(decisions, options)
}

/**
 * Create a frozen FlowRoutingContext directly from parsed DomainRoutingDecision records
 * (used by Card #965 KV-outage snapshot mode to preserve exact 7-domain routing metadata
 * without touching KV or guessing D1 vs PG).
 */
export function createFrozenFlowRoutingFromDecisions(
  decisions: Partial<Record<DataDomain, DomainRoutingDecision>>,
  options: FreezeFlowRoutingOptions = {},
): FlowRoutingContext {
  const validated: Partial<Record<DataDomain, DomainRoutingDecision>> = {}
  for (const [domainKey, decision] of Object.entries(decisions)) {
    assertValidDomain(domainKey)
    if (!decision || decision.domain !== domainKey || (decision.engine !== 'd1' && decision.engine !== 'pg')) {
      throw new DomainRoutingConfigError('routing_config_invalid_shape', domainKey)
    }
    validated[domainKey] = Object.freeze({ ...decision })
  }
  return buildFrozenContext(validated, options)
}

/**
 * Create a frozen FlowRoutingContext directly from pre-resolved engines
 * (for tests, local parity harnesses, and explicit programmatic wiring).
 */
export function createFrozenFlowRouting(
  engines: Partial<Record<DataDomain, DbEngine>>,
  options: FreezeFlowRoutingOptions = {},
): FlowRoutingContext {
  const decisions: Partial<Record<DataDomain, DomainRoutingDecision>> = {}
  for (const [domainKey, engine] of Object.entries(engines)) {
    assertValidDomain(domainKey)
    if (engine !== 'd1' && engine !== 'pg') {
      throw new DomainRoutingConfigError('routing_config_invalid_mode', domainKey)
    }
    decisions[domainKey] = Object.freeze({
      domain: domainKey,
      engine,
      rawMode: engine === 'pg' ? 'pg_native' : 'd1_only',
      updatedAt: null,
      releaseRef: null,
    })
  }
  return buildFrozenContext(decisions, options)
}

function resolveEngineForCall(
  domain: DataDomain,
  routing: FlowRoutingContext | null | undefined,
): DbEngine {
  assertValidDomain(domain)
  if (routing == null) {
    throw new DomainRoutingConfigError('routing_not_frozen', domain)
  }
  return routing.getEngine(domain)
}

export function classifyPgErrorCode(err: unknown): string {
  if (err && typeof err === 'object') {
    const rec = err as Record<string, unknown>
    if (typeof rec.code === 'string' && /^[0-9A-Z]{5}$/.test(rec.code)) {
      return `pg_${rec.code}`
    }
    if (typeof rec.code === 'string' && rec.code === 'SNAPSHOT_PG_TIMEOUT') {
      return 'timeout'
    }
    if (typeof rec.name === 'string' && /timeout/i.test(rec.name)) {
      return 'timeout'
    }
  }
  return 'query_failed'
}

function prepareD1(
  db: D1Database,
  d1Sql: string,
  params: readonly unknown[],
): D1PreparedStatement {
  const stmt = db.prepare(d1Sql)
  return params.length > 0 ? stmt.bind(...params) : stmt
}

/**
 * Execute a read query returning all rows.
 * - D1 mode: passes `sql.d1Sql` and `params` byte-for-byte unchanged to D1.
 * - PG mode: executes `sql.pgSql` strictly on the domain's PgQueryExecutor; never falls back to D1.
 */
export async function routedQueryAll<T = Record<string, unknown>>(args: {
  domain: DataDomain
  db: D1Database
  routing: FlowRoutingContext
  sql: DualSqlSpec
  params?: readonly unknown[]
}): Promise<T[]> {
  const params = args.params ?? []
  const engine = resolveEngineForCall(args.domain, args.routing)
  if (engine === 'd1') {
    const res = await prepareD1(args.db, args.sql.d1Sql, params).all<T>()
    return res.results ?? []
  }

  if (!args.sql.pgSql || !args.sql.pgSql.trim()) {
    throw new PgTransportUnavailableError('pg_sql_missing', args.domain)
  }
  const pg = args.routing.getPgExecutor(args.domain)
  try {
    const res = await pg.query<T>(args.sql.pgSql, params)
    return res.rows ?? []
  } catch (err) {
    if (err instanceof DomainRoutingConfigError || err instanceof PgTransportUnavailableError || err instanceof PgExecutionError) {
      throw err
    }
    throw new PgExecutionError(classifyPgErrorCode(err), args.domain, args.sql.id ?? null)
  }
}

/**
 * Execute a read query returning the first row or null.
 * - D1 mode: passes `sql.d1Sql` and `params` byte-for-byte unchanged to D1.
 * - PG mode: executes `sql.pgSql` strictly on the domain's PgQueryExecutor; never falls back to D1.
 */
export async function routedQueryFirst<T = Record<string, unknown>>(args: {
  domain: DataDomain
  db: D1Database
  routing: FlowRoutingContext
  sql: DualSqlSpec
  params?: readonly unknown[]
}): Promise<T | null> {
  const params = args.params ?? []
  const engine = resolveEngineForCall(args.domain, args.routing)
  if (engine === 'd1') {
    return (await prepareD1(args.db, args.sql.d1Sql, params).first<T>()) ?? null
  }

  if (!args.sql.pgSql || !args.sql.pgSql.trim()) {
    throw new PgTransportUnavailableError('pg_sql_missing', args.domain)
  }
  const pg = args.routing.getPgExecutor(args.domain)
  try {
    const res = await pg.query<T>(args.sql.pgSql, params)
    return res.rows[0] ?? null
  } catch (err) {
    if (err instanceof DomainRoutingConfigError || err instanceof PgTransportUnavailableError || err instanceof PgExecutionError) {
      throw err
    }
    throw new PgExecutionError(classifyPgErrorCode(err), args.domain, args.sql.id ?? null)
  }
}

/**
 * Execute a write statement with single write ownership.
 * - D1 mode: writes ONLY to D1 with byte-identical `sql.d1Sql` and `params`.
 * - PG mode: writes ONLY to PG with `sql.pgSql` and `params`; never writes to D1 and never falls back to D1.
 */
export async function routedExecute(args: {
  domain: DataDomain
  db: D1Database
  routing: FlowRoutingContext
  sql: DualSqlSpec
  params?: readonly unknown[]
}): Promise<{ readonly changes: number; readonly rows?: Record<string, unknown>[] }> {
  const params = args.params ?? []
  const engine = resolveEngineForCall(args.domain, args.routing)
  if (engine === 'd1') {
    const res = await prepareD1(args.db, args.sql.d1Sql, params).run()
    return { changes: Number(res.meta?.changes ?? 0) }
  }

  if (!args.sql.pgSql || !args.sql.pgSql.trim()) {
    throw new PgTransportUnavailableError('pg_sql_missing', args.domain)
  }
  const pg = args.routing.getPgExecutor(args.domain)
  try {
    const res = await pg.execute(args.sql.pgSql, params)
    return { changes: Number(res.rowCount ?? 0), rows: res.rows }
  } catch (err) {
    if (err instanceof DomainRoutingConfigError || err instanceof PgTransportUnavailableError || err instanceof PgExecutionError) {
      throw err
    }
    throw new PgExecutionError(classifyPgErrorCode(err), args.domain, args.sql.id ?? null)
  }
}

/**
 * Execute a concurrency-protected write statement:
 * - D1 mode: single-threaded SQLite executes `sql.d1Sql` byte-for-byte unchanged.
 * - PG mode: runs `pgLockTimeoutSql` + `pgLockSql` + `sql.pgSql` inside ONE
 *   PostgreSQL transaction (`pg.transaction` or atomic `pg.batch`), failing closed
 *   if the transport supports neither (never runs an unlocked write).
 */
export async function routedLockedExecute(args: {
  domain: DataDomain
  db: D1Database
  routing: FlowRoutingContext
  sql: DualSqlSpec
  params?: readonly unknown[]
  pgLockTimeoutSql: string
  pgLockSql: string
  pgLockParams: readonly unknown[]
}): Promise<{ readonly changes: number; readonly rows?: Record<string, unknown>[] }> {
  const params = args.params ?? []
  const engine = resolveEngineForCall(args.domain, args.routing)
  if (engine === 'd1') {
    const res = await prepareD1(args.db, args.sql.d1Sql, params).run()
    return { changes: Number(res.meta?.changes ?? 0) }
  }

  if (!args.sql.pgSql || !args.sql.pgSql.trim()) {
    throw new PgTransportUnavailableError('pg_sql_missing', args.domain)
  }
  const pg = args.routing.getPgExecutor(args.domain)
  try {
    if (typeof pg.transaction === 'function') {
      return await pg.transaction(async (tx) => {
        await tx.execute(args.pgLockTimeoutSql, [])
        await tx.query(args.pgLockSql, args.pgLockParams)
        const res = await tx.execute(args.sql.pgSql, params)
        return { changes: Number(res.rowCount ?? 0), rows: res.rows }
      })
    }
    if (typeof pg.batch === 'function') {
      const results = await pg.batch([
        { sql: args.pgLockTimeoutSql, params: [] },
        { sql: args.pgLockSql, params: args.pgLockParams },
        { sql: args.sql.pgSql, params },
      ])
      const last = results[results.length - 1]
      return { changes: Number(last?.rowCount ?? 0), rows: last?.rows }
    }
    throw new PgTransportUnavailableError('pg_transaction_not_supported', args.domain)
  } catch (err) {
    if (err instanceof DomainRoutingConfigError || err instanceof PgTransportUnavailableError || err instanceof PgExecutionError) {
      throw err
    }
    throw new PgExecutionError(classifyPgErrorCode(err), args.domain, args.sql.id ?? null)
  }
}
