/**
 * Card #991 (W5, SPEC §6.2 #5 & #7): Real Production 4-Phase Worker Flow Runner for D1 vs PG16 Parity.
 *
 * Invoked as a bundled Node child process under `--require scripts/cloudsql/w5_node_network_guard.cjs`.
 *
 * Dual-Engine Architecture (SPEC §6.2 #5):
 *   - D1 mode: executes SQL against isolated local SQLite domain DBs via W5's local support server.
 *   - PG mode: executes Worker SQL DIRECTLY through the real production TypeScript
 *     `worker/src/lib/pgD1Adapter.ts` (`PgD1Adapter` + `InvocationPgConnection` -> `node-postgres`
 *     -> local `sv_test_*` PG16). ZERO custom Python Worker-SQL bridge!
 *   - Node Cloud Run jobs (`runBottomUpScreener`): executes via `RestD1Database` -> PR #980 D1-REST
 *     PG proxy endpoint (`/client/v4/accounts/<acct>/d1/database/w5-<domain>/(query|raw)`).
 *
 * Determinism (SPEC §6.2 #7):
 *   - Pins `Date` / `Date.now()`, `crypto.randomUUID()`, `Math.random()` (seeded Mulberry32 PRNG),
 *     and PG SQL clock functions (`NOW()`, `CURRENT_TIMESTAMP`, `statement_timestamp()`) to the
 *     exact trading-day phase timestamp.
 */

import { createHash, webcrypto } from 'node:crypto'
import * as fs from 'node:fs'
import * as process from 'node:process'
import type { Bindings } from '../../worker/src/types'
import type { DataDomain } from '../../worker/src/lib/dataDomainRegistry'
import {
  InvocationPgConnection,
  PgD1Adapter,
  PgD1AdapterError,
  PgSqlMissingError,
  normalizeDynamicSqlPattern,
  runWithDbRouting,
  type PgClientLike,
  type PgCustomTypes,
  type PgQueryConfigLike,
  type PgRawQueryResult,
  type PgResolvedSql,
  type PgSqlDirection,
  type PgSqlRegistryLookup,
} from '../../worker/src/lib/pgD1Adapter'
import { runNativePaperExecutionFrame, type NativePaperStage } from '../../worker/src/lib/nativePaperExecutionFrame'
import { withPaperExecutionScope } from '../../worker/src/lib/paperExecutionScope'
import { sealedPaperBindings, type PaperBridge } from '../../worker/src/node-runner/sealedPaperBindings'
import {
  RestD1Database,
  createNodeProxyPgExecutor,
  readFrozenNodeProxyRouting,
  type FrozenNodeProxyRouting,
} from '../../worker/src/node-runner/cloudflareRestBindings'
import { runPreMarketWarmup } from '../../worker/src/lib/cronOrchestrator'
import { runIntradayRescore } from '../../worker/src/lib/paperRescoreTasks'
import { runMarketCloseRefresh, runDailyUpdate } from '../../worker/src/lib/updateOrchestrator'
import { runBottomUpScreener } from '../../worker/src/lib/marketScreener'
import {
  finalizeStrategyLearningEvidenceV5,
  materializeStrategyDecisionLogChunk,
  seedDefaultStrategySpecRegistry,
} from '../../worker/src/lib/strategyLearning'
import { DEFAULT_TRADING_CONFIG } from '../../worker/src/lib/tradingConfig'
import {
  tpexAttentionSnapshot,
  tpexDispositionSnapshot,
  tpexHaltSnapshot,
  twseAttentionSnapshot,
  twseDispositionSnapshot,
  twseHaltSnapshot,
} from '../../worker/src/lib/officialRestrictionSources'
import { parseTaifexQuoteBody } from '../../worker/src/lib/twseApi'
import {
  openApiRowsToTwseRows,
  parseTwseClosures,
  rwdPayloadToTwseRows,
  validateTwseClosures,
} from '../../worker/src/lib/twseHolidayCalendar'
import { parseTwseAdHocClosures } from '../../worker/src/lib/schedulerPolicy'

if (!globalThis.crypto) {
  Object.defineProperty(globalThis, 'crypto', { value: webcrypto })
}

const ALL_DOMAINS: readonly DataDomain[] = [
  'core',
  'market',
  'learning',
  'ops',
  'execution',
  'paper',
  'research',
]

// Preserve stdout strictly for the final JSON receipt; divert Worker logs to stderr.
const rawStdoutWrite = process.stdout.write.bind(process.stdout)
const origConsoleLog = console.log
console.log = (...args: unknown[]) => {
  if (process.env.W5_NODE_VERBOSE === '1') {
    process.stderr.write(args.map(String).join(' ') + '\n')
  }
}
console.warn = (...args: unknown[]) => {
  if (process.env.W5_NODE_VERBOSE === '1') {
    process.stderr.write('[warn] ' + args.map(String).join(' ') + '\n')
  }
}
console.error = (...args: unknown[]) => {
  if (process.env.W5_NODE_VERBOSE === '1') {
    process.stderr.write('[error] ' + args.map(String).join(' ') + '\n')
  }
}

interface RunnerInput {
  action?: 'run_day' | 'probe_network' | 'default_trading_config' | 'verify_official_fixtures'
  engine?: 'd1' | 'pg'
  pg_dsn?: string
  pg_registry_path?: string
  trade_date: string
  account_id: number
  phases?: string[]
  variables?: Record<string, string>
  probe_target?: 'fetch' | 'tcp' | 'udp'
  payloads?: Record<string, any>
}

interface FlowStepReceipt {
  phase: string
  function: string
  invoked: boolean
  status: 'ok' | 'partial' | 'error'
  elapsed_ms: number
  error_type?: string
  error_code?: string
  note?: string
}

interface ExecutedSqlTelemetry {
  phase: string
  function: string
  domain: string
  direction: 'read' | 'write'
  sha8: string
  canonical_sql: string
  registry_source: string
  tables_written: string[]
  changes: number
  rows_returned: number
  rows_digest: string
  rows_order_digest: string
  pg_sql?: string
  sample_params?: unknown[]
  elapsed_ms?: number
}

interface SqlErrorTelemetry {
  phase: string
  function: string
  domain: string
  sha8: string
  error_code: string
}

interface MissingRegistryTelemetry {
  phase: string
  function: string
  domain: string
  sha8: string
  direction: 'read' | 'write'
}

const BRIDGE_URL = (process.env.W5_BRIDGE_URL || '').replace(/\/+$/, '')
const BRIDGE_TOKEN = process.env.W5_BRIDGE_TOKEN || ''
const NODE_PROXY_URL = (process.env.NODE_D1_PROXY_URL || '').replace(/\/+$/, '')
const rawLoopbackFetch = globalThis.fetch.bind(globalThis)

async function readStdinJson(): Promise<RunnerInput> {
  const chunks: Buffer[] = []
  for await (const chunk of process.stdin) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
  }
  const raw = Buffer.concat(chunks).toString('utf-8').trim()
  if (!raw) throw new Error('w5_node_runner_empty_stdin')
  return JSON.parse(raw) as RunnerInput
}

async function callBridge(op: string, payload: Record<string, unknown>): Promise<any> {
  if (!BRIDGE_URL || !BRIDGE_TOKEN) {
    throw new Error('w5_bridge_config_missing')
  }
  const resp = await rawLoopbackFetch(`${BRIDGE_URL}/bridge`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${BRIDGE_TOKEN}`,
    },
    body: JSON.stringify({ op, payload }),
  })
  const text = await resp.text()
  let parsed: any
  try {
    parsed = JSON.parse(text)
  } catch {
    throw new Error(`w5_bridge_invalid_json:status=${resp.status}`)
  }
  if (!resp.ok || parsed.ok === false) {
    const code = String(parsed?.error_code || `bridge_http_${resp.status}`)
    const msg = String(parsed?.error || code)
    const err = new Error(msg)
    ;(err as any).code = code
    throw err
  }
  return parsed.result
}

function installFrozenGlobalFetch(): void {
  const bridgeOrigin = BRIDGE_URL ? new URL(BRIDGE_URL).origin : ''
  const nodeProxyOrigin = NODE_PROXY_URL ? new URL(NODE_PROXY_URL).origin : ''
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const req = new Request(input, init)
    const urlObj = new URL(req.url)
    if ((bridgeOrigin && urlObj.origin === bridgeOrigin) || (nodeProxyOrigin && urlObj.origin === nodeProxyOrigin)) {
      return rawLoopbackFetch(input, init)
    }
    const method = (req.method || 'GET').toUpperCase()
    const body = method === 'GET' || method === 'HEAD' ? '' : await req.text()
    const packet = await callBridge('frozen_fetch', { url: req.url, method, body })
    return new Response(
      typeof packet.body === 'string' ? packet.body : JSON.stringify(packet.body ?? ''),
      { status: Number(packet.status ?? 200), headers: packet.headers ?? {} },
    )
  }) as typeof fetch
}

// ─── Deterministic Clock, UUID & Math.random (SPEC §6.2 #7) ──────────────────

let activePhaseClockMs: number | null = null
let activePhaseName = 'unscoped'
let activeFunctionName = 'unscoped'
let deterministicUuidSeq = 0
let deterministicUuidSeed = 'init'
let prngState = 0x9e3779b9

function seedDeterministicPrng(seedText: string): void {
  const digest = createHash('sha256').update(seedText).digest()
  prngState = digest.readUInt32LE(0) || 0x9e3779b9
}

function nextDeterministicRandom(): number {
  // Mulberry32 deterministic PRNG pinned to (trade_date, phase, function)
  prngState = (prngState + 0x6d2b79f5) >>> 0
  let t = Math.imul(prngState ^ (prngState >>> 15), 1 | prngState)
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296
}

function currentNowUtcStr(): string {
  const ms = activePhaseClockMs !== null ? activePhaseClockMs : Date.now()
  const iso = new Date(ms).toISOString() // YYYY-MM-DDTHH:MM:SS.sssZ
  return `${iso.slice(0, 10)} ${iso.slice(11, 19)}`
}

function installDeterministicReplayClockAndRng(): void {
  const OrigDate = globalThis.Date
  class DeterministicDate extends OrigDate {
    constructor(...args: any[]) {
      if (args.length === 0 && activePhaseClockMs !== null) {
        super(activePhaseClockMs)
      } else {
        // @ts-ignore variadic Date constructor forwarding
        super(...args)
      }
    }
    static now(): number {
      return activePhaseClockMs !== null ? activePhaseClockMs : OrigDate.now()
    }
  }
  globalThis.Date = DeterministicDate as DateConstructor

  Math.random = nextDeterministicRandom

  const deterministicUUID = (): `${string}-${string}-${string}-${string}-${string}` => {
    deterministicUuidSeq += 1
    const h = createHash('sha256')
      .update(`${deterministicUuidSeed}:${deterministicUuidSeq}`)
      .digest('hex')
    return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-a${h.slice(17, 20)}-${h.slice(20, 32)}` as `${string}-${string}-${string}-${string}-${string}`
  }
  if (globalThis.crypto && typeof globalThis.crypto === 'object') {
    try {
      Object.defineProperty(globalThis.crypto, 'randomUUID', {
        value: deterministicUUID,
        configurable: true,
        writable: true,
      })
    } catch {
      // Ignore if host crypto object is non-configurable
    }
  }
}

function phaseClockMs(tradeDate: string, twTime: string): number {
  return Date.parse(`${tradeDate}T${twTime}+08:00`)
}

// ─── SQL Canonicalization, Digests & Clock Pinning (matching Python harness) ─

const WRITE_VERB_RE = /^\s*(?:INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP)\b/i
const CTE_WRITE_RE = /^\s*WITH\b[\s\S]*?\)\s*(?:INSERT|UPDATE|DELETE|REPLACE)\b/i
const WRITE_TABLE_RE =
  /(?:^\s*|;\s*|\b)(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|(?<!DO\s)UPDATE(?:\s+OR\s+\w+)?(?!\s+SET\b)|DELETE\s+FROM|REPLACE\s+INTO)\s+(?:["`\[]?[A-Za-z_][A-Za-z0-9_]*["`\]]?\.)?["`\[]?([A-Za-z_][A-Za-z0-9_]*)["`\]]?/gi

function canonicalizeSql(sql: string): string {
  const out: string[] = []
  let i = 0
  const n = sql.length
  let inQuote: string | null = null
  let prevWs = false
  while (i < n) {
    const ch = sql[i]
    if (inQuote !== null) {
      out.push(ch)
      if (ch === inQuote) {
        if (i + 1 < n && sql[i + 1] === inQuote) {
          out.push(sql[i + 1])
          i += 2
          continue
        }
        inQuote = null
      }
      i += 1
      continue
    }
    if (ch === '-' && i + 1 < n && sql[i + 1] === '-') {
      const j = sql.indexOf('\n', i + 2)
      i = j === -1 ? n : j
      continue
    }
    if (ch === "'" || ch === '"') {
      inQuote = ch
      prevWs = false
      out.push(ch)
      i += 1
      continue
    }
    if (ch === ' ' || ch === '\t' || ch === '\r' || ch === '\n' || ch === '\f' || ch === '\v') {
      if (out.length > 0 && !prevWs) {
        out.push(' ')
        prevWs = true
      }
      i += 1
      continue
    }
    prevWs = false
    out.push(ch)
    i += 1
  }
  if (out.length > 0 && out[out.length - 1] === ' ') out.pop()
  return out.join('')
}

function canonicalSha8(sql: string): string {
  return createHash('sha256').update(canonicalizeSql(sql), 'utf8').digest('hex').slice(0, 8)
}

function isWriteSql(sql: string): boolean {
  const canon = canonicalizeSql(sql)
  return WRITE_VERB_RE.test(canon) || CTE_WRITE_RE.test(canon)
}

function extractWrittenTables(sql: string): string[] {
  const out: string[] = []
  WRITE_TABLE_RE.lastIndex = 0
  let m: RegExpExecArray | null
  while ((m = WRITE_TABLE_RE.exec(sql)) !== null) {
    const tbl = m[1]
    if (tbl && !out.includes(tbl)) out.push(tbl)
  }
  return out
}

function stableJson(value: unknown): string {
  if (value === null || value === undefined) return 'null'
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return 'null'
    return Object.is(value, -0) ? '0' : String(value)
  }
  if (typeof value === 'boolean') return value ? 'true' : 'false'
  if (typeof value === 'string') return JSON.stringify(value)
  if (Array.isArray(value)) return '[' + value.map(stableJson).join(',') + ']'
  if (typeof value === 'object') {
    const rec = value as Record<string, unknown>
    const keys = Object.keys(rec).sort()
    return '{' + keys.map((k) => `${JSON.stringify(k)}:${stableJson(rec[k])}`).join(',') + '}'
  }
  return JSON.stringify(String(value))
}

function digestRow(row: Record<string, unknown>): string {
  if ('cid' in row && 'dflt_value' in row) {
    return JSON.stringify(row.name ?? null)
  }
  const filtered: Record<string, unknown> = {}
  for (const key of Object.keys(row).sort()) {
    const v = row[key]
    filtered[key] = typeof v === 'number' && Number.isFinite(v) && Number.isInteger(v) ? Math.trunc(v) : v
  }
  return stableJson(filtered)
}

function resultDigests(rows: readonly Record<string, unknown>[]): [string, string] {
  const lines = rows
    .filter((r) => r && typeof r === 'object' && r.name !== 'legacy_rowid')
    .map((r) => digestRow(r))
  const ordered = createHash('sha256').update(lines.join('\n'), 'utf8').digest('hex').slice(0, 16)
  const unordered = createHash('sha256').update([...lines].sort().join('\n'), 'utf8').digest('hex').slice(0, 16)
  return [unordered, ordered]
}

function rewritePgClockSql(pgSql: string, nowUtcStr: string): string {
  if (!nowUtcStr) return pgSql
  const safe = nowUtcStr.replace(/'/g, "''")
  const quotedTs = `TIMESTAMP '${safe}'`
  const quotedTstz = `TIMESTAMPTZ '${safe}+00'`
  return pgSql
    .replace(/\btimezone\s*\(\s*'UTC'\s*,\s*(?:now|statement_timestamp|clock_timestamp)\s*\(\s*\)\s*\)/gi, quotedTs)
    .replace(/\b(?:now|statement_timestamp|clock_timestamp)\s*\(\s*\)\s+AT\s+TIME\s+ZONE\s+'UTC'/gi, quotedTs)
    .replace(/\b(?:now|statement_timestamp|clock_timestamp)\s*\(\s*\)/gi, quotedTstz)
    .replace(/\bCURRENT_TIMESTAMP\b/gi, quotedTstz)
}

// ─── Real Production `PgD1Adapter` Direct PG16 Wiring (SPEC §6.2 #5) ─────────

interface StaticRegItem {
  domain: DataDomain
  direction: PgSqlDirection
  d1_sql: string
  pg_sql: string
  returns_id?: boolean
  param_map?: number[]
  locks?: string[]
}

function loadW5PgRegistry(registryPath: string): PgSqlRegistryLookup {
  const raw = JSON.parse(fs.readFileSync(registryPath, 'utf-8')) as {
    static?: StaticRegItem[]
  }
  const byExact = new Map<string, StaticRegItem>()
  const byCanon = new Map<string, StaticRegItem>()
  const byPattern = new Map<string, StaticRegItem>()

  for (const item of raw.static || []) {
    const pgSql = typeof item.pg_sql === 'string' ? item.pg_sql.trim() : ''
    if (!pgSql || pgSql.toLowerCase() === 'missing') continue
    const dom = String(item.domain || '').toLowerCase() as DataDomain
    byExact.set(`${dom}\0${item.d1_sql}`, item)
    byCanon.set(`${dom}\0${canonicalizeSql(item.d1_sql)}`, item)
    const pat = normalizeDynamicSqlPattern(item.d1_sql)
    if (pat.includes('(?+)')) {
      byPattern.set(`${dom}\0${pat}`, item)
    }
  }

  return {
    resolve(domain: DataDomain, d1Sql: string, params: readonly unknown[]): PgResolvedSql | null {
      const canon = canonicalizeSql(d1Sql)
      const sha8 = canonicalSha8(d1Sql)
      const hit =
        byExact.get(`${domain}\0${d1Sql}`) ??
        byCanon.get(`${domain}\0${canon}`) ??
        byPattern.get(`${domain}\0${normalizeDynamicSqlPattern(d1Sql)}`)
      if (!hit) return null
      let mappedParams: readonly unknown[] = params
      if (Array.isArray(hit.param_map) && hit.param_map.length > 0) {
        mappedParams = hit.param_map.map((idx) => {
          if (!Number.isInteger(idx) || idx < 0 || idx >= params.length) {
            throw new PgD1AdapterError('pg_param_map_out_of_bounds', domain, sha8)
          }
          return params[idx]
        })
      }
      const pinnedPgSql = rewritePgClockSql(hit.pg_sql.trim(), currentNowUtcStr())
      return {
        pgSql: pinnedPgSql,
        params: mappedParams,
        direction: hit.direction,
        locks: hit.locks,
        returnsId: hit.returns_id === true,
        sha8,
      }
    },
  }
}

interface PgQueryTelemetry {
  sql: string
  params: unknown[]
  elapsed_ms: number
}

interface PgTelemetryCollector {
  executed_sql: ExecutedSqlTelemetry[]
  written_tables: Set<string>
  missing_registry_sql: MissingRegistryTelemetry[]
  sql_errors: SqlErrorTelemetry[]
  last_query_rows: Record<string, unknown>[]
  last_query_row_count: number
  pg_queries: PgQueryTelemetry[]
  pre_market_tx_begin_count: number
  pre_market_tx_commit_count: number
}

function sanitizePremarketParam(v: unknown): unknown {
  if (v === null || v === undefined || typeof v === 'boolean') return v
  if (typeof v === 'number') return Number.isFinite(v) ? v : null
  return String(v) // never cut: a shortened JSON list fails or runs faster than the real one
}

function createObservedPgClientFactory(collector: PgTelemetryCollector) {
  return async (connectionString: string, types: PgCustomTypes): Promise<PgClientLike> => {
    // Use CJS require('pg') so NODE_PATH resolves worker/node_modules/pg even from a tmp bundle dir
    // eslint-disable-next-line @typescript-eslint/no-var-requires
    const pgMod = require('pg') as {
      Client?: new (cfg: Record<string, unknown>) => PgClientLike
      default?: { Client?: new (cfg: Record<string, unknown>) => PgClientLike }
    }
    const PgClientCtor = pgMod.Client ?? pgMod.default?.Client
    if (typeof PgClientCtor !== 'function') {
      throw new Error('pg_client_ctor_unavailable')
    }
    const realClient: PgClientLike = new PgClientCtor({
      connectionString,
      types,
      connectionTimeoutMillis: 10_000,
      query_timeout: 30_000,
    })
    return {
      on: realClient.on ? realClient.on.bind(realClient) : undefined,
      connect: () => realClient.connect(),
      end: () => realClient.end(),
      async query(config: string | PgQueryConfigLike): Promise<PgRawQueryResult> {
        const t0 = performance.now()
        const res = await realClient.query(config)
        const elapsed = Math.round((performance.now() - t0) * 1000) / 1000
        if (typeof config === 'string') {
          if (activePhaseName === 'pre_market') {
            const trimmed = config.trim().toUpperCase()
            if (trimmed.startsWith('BEGIN')) {
              collector.pre_market_tx_begin_count += 1
            } else if (trimmed.startsWith('COMMIT') || trimmed.startsWith('ROLLBACK')) {
              collector.pre_market_tx_commit_count += 1
            }
          }
        } else {
          if (activePhaseName === 'pre_market') {
            collector.pg_queries.push({
              sql: typeof config.text === 'string' ? config.text : '',
              params: Array.isArray(config.values) ? config.values.map(sanitizePremarketParam) : [],
              elapsed_ms: elapsed,
            })
          }
          const rows = Array.isArray(res.rows) ? res.rows : []
          collector.last_query_row_count = Math.max(0, Number(res.rowCount ?? 0))
          if (config.rowMode === 'array' && res.fields) {
            const cols = res.fields.map((f) => f.name)
            collector.last_query_rows = rows.map((arr: any) => {
              const obj: Record<string, unknown> = {}
              cols.forEach((c, idx) => {
                obj[c] = Array.isArray(arr) ? arr[idx] : undefined
              })
              return obj
            })
          } else {
            collector.last_query_rows = rows as Record<string, unknown>[]
          }
        }
        return res
      },
    }
  }
}

function wrapRealPgD1AdapterForTelemetry(
  realAdapter: PgD1Adapter,
  domain: DataDomain,
  collector: PgTelemetryCollector,
): D1Database {
  const realStmtMap = new WeakMap<D1PreparedStatement, { realStmt: D1PreparedStatement; d1Sql: string }>()

  function recordSql(
    d1Sql: string,
    changes: number,
    rows: readonly Record<string, unknown>[],
    pgQuery: PgQueryTelemetry | undefined = collector.pg_queries.at(-1),
  ): void {
    const canon = canonicalizeSql(d1Sql)
    const direction: 'read' | 'write' = isWriteSql(canon) ? 'write' : 'read'
    const tables = direction === 'write' ? extractWrittenTables(canon) : []
    const [rowsDigest, orderDigest] = direction === 'read' ? resultDigests(rows) : ['', '']
    collector.executed_sql.push({
      phase: activePhaseName,
      function: activeFunctionName,
      domain,
      direction,
      sha8: canonicalSha8(canon),
      canonical_sql: canon,
      registry_source: 'ts_pg_d1_adapter',
      tables_written: tables,
      changes,
      rows_returned: rows.length,
      rows_digest: rowsDigest,
      rows_order_digest: orderDigest,
      ...(activePhaseName === 'pre_market' && pgQuery
        ? {
            pg_sql: pgQuery.sql,
            ...(direction === 'read' ? { sample_params: pgQuery.params } : {}),
            elapsed_ms: pgQuery.elapsed_ms,
          }
        : {}),
    })
    for (const tbl of tables) {
      collector.written_tables.add(`${domain}\0${tbl}`)
    }
  }

  function recordError(d1Sqls: string[], err: unknown): void {
    if (err instanceof PgSqlMissingError || (err as any)?.code === 'pg_sql_missing') {
      for (const s of d1Sqls) {
        collector.missing_registry_sql.push({
          phase: activePhaseName,
          function: activeFunctionName,
          domain,
          sha8: canonicalSha8(s),
          direction: isWriteSql(s) ? 'write' : 'read',
        })
      }
      return
    }
    const shas = [...new Set(d1Sqls.map((s) => canonicalSha8(s)))].sort()
    collector.sql_errors.push({
      phase: activePhaseName,
      function: activeFunctionName,
      domain,
      sha8: shas.slice(0, 20).join(','),
      error_code: String((err as any)?.code || (err instanceof Error ? err.name : 'Error')).slice(0, 60),
    })
  }

  function wrapStatement(realStmt: D1PreparedStatement, d1Sql: string): D1PreparedStatement {
    const wrapped: D1PreparedStatement = {
      bind(...values: unknown[]): D1PreparedStatement {
        return wrapStatement(realStmt.bind(...values), d1Sql)
      },
      async all<T = unknown>(): Promise<D1Result<T>> {
        collector.last_query_rows = []
        collector.pg_queries = []
        collector.last_query_row_count = 0
        try {
          const res = await realStmt.all<T>()
          const rows = (res.results ?? []) as unknown as Record<string, unknown>[]
          const changes = Number((res.meta as any)?.changes ?? 0)
          recordSql(d1Sql, changes, rows)
          return res
        } catch (err) {
          recordError([d1Sql], err)
          throw err
        }
      },
      async run<T = unknown>(): Promise<D1Result<T>> {
        collector.last_query_rows = []
        collector.pg_queries = []
        collector.last_query_row_count = 0
        try {
          const res = await realStmt.run<T>()
          const rows = (res.results ?? []) as unknown as Record<string, unknown>[]
          const changes = Number((res.meta as any)?.changes ?? 0)
          recordSql(d1Sql, changes, rows)
          return res
        } catch (err) {
          recordError([d1Sql], err)
          throw err
        }
      },
      async first<T = unknown>(colName?: string): Promise<T | null> {
        collector.last_query_rows = []
        collector.pg_queries = []
        collector.last_query_row_count = 0
        try {
          const res = await realStmt.first<T>(colName as any)
          recordSql(d1Sql, isWriteSql(d1Sql) ? collector.last_query_row_count : 0, collector.last_query_rows)
          return res
        } catch (err) {
          recordError([d1Sql], err)
          throw err
        }
      },
      async raw<T = unknown[]>(options?: { columnNames?: boolean }): Promise<T[]> {
        collector.last_query_rows = []
        collector.pg_queries = []
        collector.last_query_row_count = 0
        try {
          const res = await realStmt.raw<T>(options as any)
          recordSql(d1Sql, isWriteSql(d1Sql) ? collector.last_query_row_count : 0, collector.last_query_rows)
          return res
        } catch (err) {
          recordError([d1Sql], err)
          throw err
        }
      },
    }
    realStmtMap.set(wrapped, { realStmt, d1Sql })
    return wrapped
  }

  return {
    prepare(query: string): D1PreparedStatement {
      return wrapStatement(realAdapter.prepare(query), query)
    },
    async batch<T = unknown>(statements: D1PreparedStatement[]): Promise<D1Result<T>[]> {
      const unwrapped: D1PreparedStatement[] = []
      const sqls: string[] = []
      for (const s of statements) {
        const entry = realStmtMap.get(s)
        if (!entry) {
          // Pass foreign statement straight through so real PgD1Adapter throws `pg_batch_foreign_statement`
          unwrapped.push(s)
          sqls.push('')
        } else {
          unwrapped.push(entry.realStmt)
          sqls.push(entry.d1Sql)
        }
      }
      try {
        collector.pg_queries = []
        const results = await realAdapter.batch<T>(unwrapped)
        const pgQueries = collector.pg_queries.length === results.length ? collector.pg_queries : []
        for (let i = 0; i < results.length; i += 1) {
          const res = results[i]
          const rows = (res.results ?? []) as unknown as Record<string, unknown>[]
          const changes = Number((res.meta as any)?.changes ?? 0)
          recordSql(sqls[i] ?? '', changes, rows, pgQueries[i] ?? { sql: '', params: [], elapsed_ms: 0 })
        }
        return results
      } catch (err) {
        recordError(sqls.filter(Boolean), err)
        throw err
      }
    },
    exec: (q: string) => realAdapter.exec(q),
    dump: () => realAdapter.dump(),
  }
}

function wrapRestProxyDb(
  domain: DataDomain,
  realRestDb: RestD1Database,
  collector: PgTelemetryCollector,
  proxyCounter: { sql_count: number },
): D1Database {
  const realStmtMap = new WeakMap<D1PreparedStatement, { realStmt: D1PreparedStatement; d1Sql: string }>()

  function recordSql(d1Sql: string, changes: number, rows: Record<string, unknown>[]): void {
    proxyCounter.sql_count += 1
    const canon = canonicalizeSql(d1Sql)
    const direction: 'read' | 'write' = isWriteSql(canon) ? 'write' : 'read'
    const tables = direction === 'write' ? extractWrittenTables(canon) : []
    const [rowsDigest, orderDigest] = direction === 'read' ? resultDigests(rows) : ['', '']
    collector.executed_sql.push({
      phase: activePhaseName,
      function: activeFunctionName,
      domain,
      direction,
      sha8: canonicalSha8(canon),
      canonical_sql: canon,
      registry_source: 'node_pg_proxy',
      tables_written: tables,
      changes,
      rows_returned: rows.length,
      rows_digest: rowsDigest,
      rows_order_digest: orderDigest,
    })
    for (const tbl of tables) {
      collector.written_tables.add(`${domain}\0${tbl}`)
    }
  }

  function recordError(d1Sqls: string[], err: unknown): void {
    const msg = String((err as any)?.message ?? err ?? '')
    if (msg.includes('pg_sql_missing') || (err as any)?.code === 'pg_sql_missing') {
      for (const s of d1Sqls) {
        collector.missing_registry_sql.push({
          phase: activePhaseName,
          function: activeFunctionName,
          domain,
          sha8: canonicalSha8(s),
          direction: isWriteSql(s) ? 'write' : 'read',
        })
      }
      return
    }
    const shas = [...new Set(d1Sqls.map((s) => canonicalSha8(s)))].sort()
    collector.sql_errors.push({
      phase: activePhaseName,
      function: activeFunctionName,
      domain,
      sha8: shas.slice(0, 20).join(','),
      error_code: String((err as any)?.code || (err instanceof Error ? err.name : 'Error')).slice(0, 60),
    })
  }

  function wrapStmt(realStmt: D1PreparedStatement, d1Sql: string): D1PreparedStatement {
    const wrapped: D1PreparedStatement = {
      bind(...values: unknown[]): D1PreparedStatement {
        return wrapStmt(realStmt.bind(...values), d1Sql)
      },
      async all<T = unknown>(): Promise<D1Result<T>> {
        try {
          const res = await realStmt.all<T>()
          const rows = (res.results ?? []) as unknown as Record<string, unknown>[]
          const changes = Number((res.meta as any)?.changes ?? 0)
          recordSql(d1Sql, changes, rows)
          return res
        } catch (err) {
          recordError([d1Sql], err)
          throw err
        }
      },
      async run<T = unknown>(): Promise<D1Result<T>> {
        try {
          const res = await realStmt.run<T>()
          const rows = (res.results ?? []) as unknown as Record<string, unknown>[]
          const changes = Number((res.meta as any)?.changes ?? 0)
          recordSql(d1Sql, changes, rows)
          return res
        } catch (err) {
          recordError([d1Sql], err)
          throw err
        }
      },
      async first<T = unknown>(colName?: string): Promise<T | null> {
        try {
          const res = await realStmt.all<Record<string, unknown>>()
          const rows = (res.results ?? []) as Record<string, unknown>[]
          const changes = Number((res.meta as any)?.changes ?? 0)
          recordSql(d1Sql, changes, rows)
          const row = rows[0] ?? null
          if (!row) return null
          if (colName) return ((row as Record<string, unknown>)[colName] as T) ?? null
          return row as unknown as T
        } catch (err) {
          recordError([d1Sql], err)
          throw err
        }
      },
      async raw<T = unknown[]>(options?: { columnNames?: boolean }): Promise<T[]> {
        try {
          const res = await realStmt.raw<T>(options as any)
          recordSql(d1Sql, 0, [])
          return res
        } catch (err) {
          recordError([d1Sql], err)
          throw err
        }
      },
    }
    realStmtMap.set(wrapped, { realStmt, d1Sql })
    return wrapped
  }

  return {
    prepare(query: string): D1PreparedStatement {
      return wrapStmt(realRestDb.prepare(query), query)
    },
    async batch<T = unknown>(statements: D1PreparedStatement[]): Promise<D1Result<T>[]> {
      const unwrapped: D1PreparedStatement[] = []
      const sqls: string[] = []
      for (const s of statements) {
        const entry = realStmtMap.get(s)
        if (!entry) {
          unwrapped.push(s)
          sqls.push('')
        } else {
          unwrapped.push(entry.realStmt)
          sqls.push(entry.d1Sql)
        }
      }
      try {
        const results = await realRestDb.batch<T>(unwrapped)
        for (let i = 0; i < results.length; i += 1) {
          const res = results[i]
          const rows = (res.results ?? []) as unknown as Record<string, unknown>[]
          const changes = Number((res.meta as any)?.changes ?? 0)
          recordSql(sqls[i] ?? '', changes, rows)
        }
        return results
      } catch (err) {
        recordError(sqls.filter(Boolean), err)
        throw err
      }
    },
    exec: (q: string) => realRestDb.exec(q),
    dump: () => realRestDb.dump(),
  }
}

const DOMAIN_DB_ID_ENV: Record<DataDomain, string> = {
  core: 'CF_D1_CORE_DB_ID',
  market: 'CF_D1_MARKET_DB_ID',
  learning: 'CF_D1_LEARNING_DB_ID',
  ops: 'CF_D1_OPS_DB_ID',
  execution: 'CF_D1_EXECUTION_DB_ID',
  paper: 'CF_D1_PAPER_DB_ID',
  research: 'CF_D1_RESEARCH_DB_ID',
}

function makeRestProxyEnv(
  baseEnv: Bindings,
  engine: 'd1' | 'pg',
  pgTelemetry: PgTelemetryCollector,
  proxyCounter: { sql_count: number },
): { env: Bindings; frozenRouting: FrozenNodeProxyRouting | null } {
  // SPEC §6.2 #5 + CR r3 #11:
  // - PG mode: route strictly through PR #980's REAL `LocalPgD1ProxyServer` using
  //   `readFrozenNodeProxyRouting()` + `RestD1Database.fromEnvForDomain(...)` (matching screenerJobMain.ts).
  // - D1 mode: route through W5LocalSupportServer's local SQLite D1-REST endpoint.
  let frozenRouting: FrozenNodeProxyRouting | null = null
  if (engine === 'pg') {
    frozenRouting = readFrozenNodeProxyRouting()
    if (!frozenRouting) {
      throw new Error('w5_node_pg_proxy_routing_missing')
    }
  }
  const makeDb = (domain: DataDomain): D1Database => {
    if (engine === 'pg') {
      const restDb = RestD1Database.fromEnvForDomain(DOMAIN_DB_ID_ENV[domain], domain, frozenRouting)
      if (!restDb.isLocalProxy) {
        throw new Error(`w5_node_pg_proxy_not_active_for_domain:${domain}`)
      }
      return wrapRestProxyDb(domain, restDb, pgTelemetry, proxyCounter)
    }
    return new RestD1Database({
      accountId: 'w5-local-account',
      databaseId: `w5-${domain}`,
      apiToken: BRIDGE_TOKEN,
      maxRetries: 0,
      proxyUrl: BRIDGE_URL,
      domain,
    })
  }
  const core = makeDb('core')
  const market = makeDb('market')
  const learning = makeDb('learning')
  const ops = makeDb('ops')
  const execution = makeDb('execution')
  const paper = makeDb('paper')
  const research = makeDb('research')
  const env = Object.freeze({
    ...baseEnv,
    DB: core,
    CORE_DB: core,
    MARKET_DB: market,
    LEARNING_DB: learning,
    OPS_DB: ops,
    EXECUTION_DB: execution,
    PAPER_DB: paper,
    RESEARCH_DB: research,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops,execution,paper,research',
    MULTI_D1_STRICT: 'true',
  }) as unknown as Bindings
  return { env, frozenRouting }
}

async function runTracked(
  phase: string,
  fnName: string,
  clockMs: number,
  exec: () => Promise<unknown>,
  receipts: FlowStepReceipt[],
): Promise<void> {
  activePhaseClockMs = clockMs
  activePhaseName = phase
  activeFunctionName = fnName
  deterministicUuidSeed = `${phase}:${fnName}:${clockMs}`
  deterministicUuidSeq = 0
  seedDeterministicPrng(`${phase}:${fnName}:${clockMs}`)
  await callBridge('set_trace_context', { phase, function_name: fnName, clock_ms: clockMs })
  const t0 = performance.now()
  try {
    const out = await exec()
    const unfinished = typeof out === 'string' && /^(failed|error|running|waiting|skipped)\b|awaiting /i.test(out)
    receipts.push({
      phase,
      function: fnName,
      invoked: true,
      status: unfinished ? 'partial' : 'ok',
      ...(unfinished ? { error_code: 'returned_unfinished' } : {}),
      elapsed_ms: Math.round((performance.now() - t0) * 1000) / 1000,
      note: typeof out === 'string' ? out.slice(0, 120) : undefined,
    })
  } catch (err: any) {
    const msg = String(err?.message ?? err ?? 'unknown_error')
    const code = String(err?.code ?? '')
    if (
      msg.includes('w5_outbound_network_blocked') ||
      code === 'w5_outbound_network_blocked' ||
      msg.includes('pg_sql_missing') ||
      code === 'pg_sql_missing' ||
      msg.includes('w5_pg_execution_error') ||
      msg.includes('w5_custom_pg_bridge_removed') ||
      msg.includes('w5_custom_pg_proxy_removed') ||
      msg.includes('w5_node_pg_proxy_')
    ) {
      throw err
    }
    receipts.push({
      phase,
      function: fnName,
      invoked: true,
      status: 'partial',
      elapsed_ms: Math.round((performance.now() - t0) * 1000) / 1000,
      error_type: err instanceof Error ? err.name : 'Error',
      error_code: code || msg.split(/[\s:]/)[0].slice(0, 80),
    })
  }
}

async function runNativeStage(
  ports: ReturnType<typeof sealedPaperBindings>,
  accountId: number,
  tradeDate: string,
  stage: NativePaperStage,
  twTime: string,
  cron?: string,
): Promise<unknown> {
  const nowMs = phaseClockMs(tradeDate, twTime)
  const observedAt = new Date(nowMs).toISOString()
  const inputId = `${tradeDate}:${stage}`
  let idSeq = 0
  await ports.call('frame_input', { stage, observed_at: observedAt, input_id: inputId, now_ms: nowMs, cron })
  return runNativePaperExecutionFrame(
    {
      ...ports,
      accountId,
      nowMs,
      executionUUID: () =>
        createHash('sha256').update(JSON.stringify([accountId, inputId, ++idSeq])).digest('hex'),
      transaction: async (execute) => {
        await ports.call('frame_begin', {})
        try {
          const res = await execute()
          await ports.drain()
          await ports.call('frame_commit', {})
          return res
        } catch (err) {
          await ports.call('frame_rollback', {})
          throw err
        }
      },
    },
    stage,
    { cron, scheduledAt: observedAt },
  )
}

async function runNetworkProbe(target: 'fetch' | 'tcp' | 'udp'): Promise<never> {
  if (target === 'fetch') {
    await rawLoopbackFetch('https://192.0.2.1/probe')
    throw new Error('probe_unexpectedly_succeeded')
  }
  if (target === 'tcp') {
    const net = await import('node:net')
    await new Promise<void>((resolve, reject) => {
      try {
        const sock = net.connect(443, '192.0.2.1', () => {
          sock.destroy()
          resolve()
        })
        sock.on('error', reject)
      } catch (err) {
        reject(err)
      }
    })
    throw new Error('probe_unexpectedly_succeeded')
  }
  const dgram = await import('node:dgram')
  await new Promise<void>((resolve, reject) => {
    const sock = dgram.createSocket('udp4')
    try {
      sock.send(Buffer.from('x'), 9, '192.0.2.1', (err) => {
        sock.close()
        if (err) reject(err)
        else resolve()
      })
    } catch (err) {
      sock.close()
      reject(err)
    }
  })
  throw new Error('probe_unexpectedly_succeeded')
}

async function main(): Promise<void> {
  const input = await readStdinJson()
  if (input.action === 'default_trading_config') {
    const cfg: any = JSON.parse(JSON.stringify(DEFAULT_TRADING_CONFIG))
    if (cfg.position && cfg.position.maxPositions == null) cfg.position.maxPositions = 5
    if (cfg.exit) {
      if (cfg.exit.swingHardStopPct == null) cfg.exit.swingHardStopPct = -0.06
      if (cfg.exit.swingMaxHoldSessions == null) cfg.exit.swingMaxHoldSessions = 10
    }
    rawStdoutWrite(JSON.stringify({ ok: true, config: cfg }) + '\n')
    process.exit(0)
  }
  if (input.action === 'verify_official_fixtures') {
    const tradeDate = String(input.trade_date || '')
    const payloads = input.payloads || {}
    const results: Record<string, unknown> = {}
    const errors: Record<string, string> = {}
    const runCheck = (key: string, fn: () => unknown) => {
      try {
        results[key] = fn()
      } catch (err: any) {
        errors[key] = err instanceof Error ? err.message : String(err)
      }
    }
    if ('official.twse_punish' in payloads) {
      runCheck('official.twse_punish', () => twseDispositionSnapshot(payloads['official.twse_punish'], tradeDate))
    }
    if ('official.twse_notice' in payloads) {
      runCheck('official.twse_notice', () => twseAttentionSnapshot(payloads['official.twse_notice'], tradeDate))
    }
    if ('official.twse_halt' in payloads) {
      const item = payloads['official.twse_halt']
      const body = item && typeof item === 'object' && 'body' in item ? item.body : item
      const winStart = item && typeof item === 'object' && typeof item.window_start === 'string' ? item.window_start : undefined
      runCheck('official.twse_halt', () => twseHaltSnapshot(body, tradeDate, winStart))
    }
    if ('official.tpex_punish' in payloads) {
      runCheck('official.tpex_punish', () => tpexDispositionSnapshot(payloads['official.tpex_punish'], tradeDate))
    }
    if ('official.tpex_notice' in payloads) {
      runCheck('official.tpex_notice', () => tpexAttentionSnapshot(payloads['official.tpex_notice'], tradeDate))
    }
    if ('official.tpex_halt' in payloads) {
      runCheck('official.tpex_halt', () => tpexHaltSnapshot(payloads['official.tpex_halt'], tradeDate))
    }
    if ('taifex_day' in payloads) {
      runCheck('taifex_day', () => parseTaifexQuoteBody(payloads['taifex_day'], '0'))
    }
    if ('taifex_night' in payloads) {
      runCheck('taifex_night', () => parseTaifexQuoteBody(payloads['taifex_night'], '1'))
    }
    if ('twse_news_list' in payloads) {
      runCheck('twse_news_list', () => parseTwseAdHocClosures(payloads['twse_news_list']))
    }
    if ('twse_holiday_rwd' in payloads) {
      const items = Array.isArray(payloads['twse_holiday_rwd']) ? payloads['twse_holiday_rwd'] : [payloads['twse_holiday_rwd']]
      runCheck('twse_holiday_rwd', () =>
        items.map((it: any) => {
          const year = Number(it.year)
          const rows = rwdPayloadToTwseRows(it.body)
          const closures = parseTwseClosures(rows, year)
          return { year, closure_count: closures.length, dates: closures.map((c) => c.date), validation_error: validateTwseClosures(closures, year) }
        }),
      )
    }
    if ('twse_holiday_openapi' in payloads) {
      const it = payloads['twse_holiday_openapi']
      runCheck('twse_holiday_openapi', () => {
        const year = Number(it.year)
        const rows = openApiRowsToTwseRows(it.body)
        const closures = parseTwseClosures(rows, year)
        return { year, closure_count: closures.length, dates: closures.map((c) => c.date), validation_error: validateTwseClosures(closures, year) }
      })
    }
    rawStdoutWrite(JSON.stringify({ ok: Object.keys(errors).length === 0, results, errors }) + '\n')
    process.exit(0)
  }
  if (input.action === 'probe_network') {
    try {
      await runNetworkProbe(input.probe_target || 'fetch')
    } catch (err: any) {
      rawStdoutWrite(
        JSON.stringify({
          ok: false,
          blocked: String(err?.message ?? err).includes('w5_outbound_network_blocked'),
          error_code: String(err?.code ?? ''),
          error: String(err?.message ?? err).slice(0, 200),
        }) + '\n',
      )
      process.exit(2)
    }
  }

  installFrozenGlobalFetch()
  installDeterministicReplayClockAndRng()

  const engine = input.engine === 'pg' ? 'pg' : 'd1'
  const tradeDate = input.trade_date
  const accountId = Number(input.account_id || 1)
  const wantedPhases = new Set(
    input.phases && input.phases.length > 0
      ? input.phases
      : ['pre_market', 'intraday', 'post_market', 'strategy_learning'],
  )

  const vars: Record<string, string> = {
    ENVIRONMENT: 'w5-parity-replay',
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops,execution,paper,research',
    MULTI_D1_STRICT: 'true',
    ML_CONTROLLER_URL: 'https://w5-frozen-controller.local',
    ML_SERVICE_URL: 'https://w5-frozen-ml.local',
    PAGES_ORIGIN: 'https://w5-frozen-pages.local',
    SHIOAJI_PROXY_URL: 'https://w5-frozen-shioaji.local',
    ...(input.variables || {}),
  }

  const bridge: PaperBridge = (op, payload) => callBridge(op, payload)
  const basePorts = sealedPaperBindings(bridge, vars)

  // SPEC §6.2 #5: In PG mode, bind ALL 7 Worker DB handles to REAL production `PgD1Adapter`
  // connecting directly to local PG16 via `InvocationPgConnection` (ZERO custom Python PG bridge).
  let pgConnection: InvocationPgConnection | null = null
  const pgTelemetry: PgTelemetryCollector = {
    executed_sql: [],
    written_tables: new Set<string>(),
    missing_registry_sql: [],
    sql_errors: [],
    last_query_rows: [],
    last_query_row_count: 0,
    pg_queries: [],
    pre_market_tx_begin_count: 0,
    pre_market_tx_commit_count: 0,
  }
  let ports = basePorts

  if (engine === 'pg') {
    if (!input.pg_dsn || !input.pg_registry_path) {
      throw new Error('w5_pg_mode_missing_dsn_or_registry')
    }
    const registry = loadW5PgRegistry(input.pg_registry_path)
    pgConnection = new InvocationPgConnection(input.pg_dsn, createObservedPgClientFactory(pgTelemetry), false)
    const pgDatabases = {} as Record<DataDomain, D1Database>
    for (const domain of ALL_DOMAINS) {
      const realAdapter = new PgD1Adapter({
        domain,
        connection: pgConnection,
        registry,
        readOnly: false,
      })
      pgDatabases[domain] = wrapRealPgD1AdapterForTelemetry(realAdapter, domain, pgTelemetry)
    }
    const frozenDbs = Object.freeze(pgDatabases)
    const pgEnv = Object.freeze({
      ...(basePorts.environment as unknown as Record<string, unknown>),
      DB: frozenDbs.core,
      CORE_DB: frozenDbs.core,
      MARKET_DB: frozenDbs.market,
      LEARNING_DB: frozenDbs.learning,
      OPS_DB: frozenDbs.ops,
      EXECUTION_DB: frozenDbs.execution,
      PAPER_DB: frozenDbs.paper,
      RESEARCH_DB: frozenDbs.research,
    }) as unknown as Bindings
    ports = {
      ...basePorts,
      databases: frozenDbs,
      environment: pgEnv,
    }
  }

  const receipts: FlowStepReceipt[] = []

  try {
    // Phase 1: pre_market
    if (wantedPhases.has('pre_market')) {
      await runTracked(
        'pre_market',
        'worker/src/lib/cronOrchestrator.ts::runPreMarketWarmup',
        phaseClockMs(tradeDate, '08:05:00'),
        () => runPreMarketWarmup(ports.environment, 'all'),
        receipts,
      )
      await runTracked(
        'pre_market',
        'worker/src/lib/paperSettlementTasks.ts::settlePaperT2',
        phaseClockMs(tradeDate, '08:15:00'),
        () => runNativeStage(ports, accountId, tradeDate, 'settlement', '08:15:00'),
        receipts,
      )
      await runTracked(
        'pre_market',
        'worker/src/lib/pendingBuyOrchestrator.ts::setupMorningPendingBuys',
        phaseClockMs(tradeDate, '08:30:00'),
        () => runNativeStage(ports, accountId, tradeDate, 'morning', '08:30:00'),
        receipts,
      )
    }

    // Phase 2: intraday
    if (wantedPhases.has('intraday')) {
      await runTracked(
        'intraday',
        'worker/src/lib/paperEntryTasks.ts::runIntradayCheck',
        phaseClockMs(tradeDate, '10:00:00'),
        () => runNativeStage(ports, accountId, tradeDate, 'intraday', '10:00:00'),
        receipts,
      )
      await runTracked(
        'intraday',
        'worker/src/lib/paperRescoreTasks.ts::runIntradayRescore',
        phaseClockMs(tradeDate, '11:00:00'),
        () =>
          withPaperExecutionScope(
            {
              ...ports,
              accountId,
              nowMs: phaseClockMs(tradeDate, '11:00:00'),
            },
            () => runIntradayRescore(ports.environment, '*/15 1-5 * * 1-5', tradeDate),
          ),
        receipts,
      )
      await runTracked(
        'intraday',
        'worker/src/lib/paperExitTasks.ts::runEODExit',
        phaseClockMs(tradeDate, '13:20:00'),
        () => runNativeStage(ports, accountId, tradeDate, 'eod', '13:20:00'),
        receipts,
      )
    }

    // Phase 3: post_market
    if (wantedPhases.has('post_market')) {
      await runTracked(
        'post_market',
        'worker/src/lib/paperIntradayPriceCache.ts::refreshOpenPositionPostClosePriceCache',
        phaseClockMs(tradeDate, '14:00:00'),
        () => runNativeStage(ports, accountId, tradeDate, 'postclose', '14:00:00'),
        receipts,
      )
      await runTracked(
        'post_market',
        'worker/src/lib/paperWorkerTasks.ts::runDailySnapshot',
        phaseClockMs(tradeDate, '14:20:00'),
        () => runNativeStage(ports, accountId, tradeDate, 'snapshot', '14:20:00'),
        receipts,
      )
      await runTracked(
        'post_market',
        'worker/src/lib/updateOrchestrator.ts::runMarketCloseRefresh',
        phaseClockMs(tradeDate, '14:35:00'),
        () =>
          withPaperExecutionScope(
            { ...ports, accountId, nowMs: phaseClockMs(tradeDate, '14:35:00') },
            () => runMarketCloseRefresh(ports.environment, true, tradeDate),
          ),
        receipts,
      )
      await runTracked(
        'post_market',
        'worker/src/lib/updateOrchestrator.ts::runDailyUpdate',
        phaseClockMs(tradeDate, '15:10:00'),
        () =>
          withPaperExecutionScope(
            { ...ports, accountId, nowMs: phaseClockMs(tradeDate, '15:10:00') },
            () => runDailyUpdate(ports.environment, true, tradeDate),
          ),
        receipts,
      )
      const nodePgProxyCounter = { sql_count: 0 }
      await runTracked(
        'post_market',
        'worker/src/lib/marketScreener.ts::runBottomUpScreener',
        phaseClockMs(tradeDate, '15:30:00'),
        () => {
          const { env: restEnv, frozenRouting } = makeRestProxyEnv(
            ports.environment,
            engine,
            pgTelemetry,
            nodePgProxyCounter,
          )
          const routingOptions = frozenRouting
            ? {
                frozenNodeProxyRouting: {
                  strict: frozenRouting.strict,
                  domains: frozenRouting.domains,
                  pgExecutorResolver: (domain: Parameters<typeof createNodeProxyPgExecutor>[0]) =>
                    frozenRouting.domains[domain].engine === 'pg'
                      ? createNodeProxyPgExecutor(domain, frozenRouting)
                      : null,
                },
              }
            : {}
          return runWithDbRouting(
            restEnv,
            'job:node-screener',
            () =>
              runBottomUpScreener(restEnv, tradeDate, {
                producerRunId: `w5-screener-${tradeDate}`,
              }),
            routingOptions,
          )
        },
        receipts,
      )
      ;(pgTelemetry as any).node_pg_proxy_sql_count = nodePgProxyCounter.sql_count
    }

    // Phase 4: strategy_learning (SA #7: resolve canonicalProducerRunId from OPS_DB & pass split domain DBs matching updateOrchestrator.ts)
    if (wantedPhases.has('strategy_learning')) {
      await runTracked(
        'strategy_learning',
        'worker/src/lib/strategyLearning.ts::runStrategyLearningClosure',
        phaseClockMs(tradeDate, '18:30:00'),
        () =>
          withPaperExecutionScope(
            { ...ports, accountId, nowMs: phaseClockMs(tradeDate, '18:30:00') },
            async () => {
              await seedDefaultStrategySpecRegistry(ports.databases.learning)
              const headRow = await ports.databases.ops
                .prepare(
                  'SELECT run_id FROM canonical_run_heads WHERE logical_run_key = ? LIMIT 1',
                )
                .bind(`screener:${tradeDate}:TW:production:market_screener`)
                .first<{ run_id?: string }>()
              const canonicalProducerRunId =
                String(headRow?.run_id || '').trim() || `w5-screener-${tradeDate}`
              await materializeStrategyDecisionLogChunk(ports.databases.learning, {
                date: tradeDate,
                candidateReferenceDb: ports.databases.learning,
                recommendationDb: ports.databases.core,
                marketDb: ports.databases.market,
                canonicalProducerRunId,
                artifactEnv: ports.environment,
                producerRunId: `w5-strategy-decision:${tradeDate}`,
                dryRun: false,
              })
              return finalizeStrategyLearningEvidenceV5(ports.databases.learning, tradeDate, {
                identityDb: ports.databases.core,
                allowPromotion: false,
                persistPolicy: false,
                resolveCanonicalScreenerRunIds: async (asOfDate: string) => {
                  const res = await ports.databases.ops
                    .prepare(
                      "SELECT logical_run_key, run_id FROM canonical_run_heads WHERE logical_run_key LIKE 'screener:%:TW:production:market_screener' AND substr(logical_run_key, 10, 10) <= ?",
                    )
                    .bind(asOfDate)
                    .all<{ logical_run_key?: string; run_id?: string }>()
                  const map: Record<string, string> = {}
                  for (const r of res.results ?? []) {
                    const key = String(r.logical_run_key ?? '')
                    const runId = String(r.run_id ?? '')
                    const d = key.slice(9, 19)
                    if (d && runId) map[d] = runId
                  }
                  if (!map[tradeDate]) map[tradeDate] = canonicalProducerRunId
                  return map
                },
              })
            },
          ),
        receipts,
      )
    }
  } finally {
    if (pgConnection) {
      await pgConnection.close()
    }
  }

  rawStdoutWrite(
    JSON.stringify({
      ok: true,
      engine,
      pg_adapter_mode: engine === 'pg' ? 'ts_pgD1Adapter_direct' : 'sqlite_d1_local',
      node_pg_proxy_mode: engine === 'pg' ? 'real_node_pg_proxy' : 'sqlite_d1_rest',
      node_pg_proxy_sql_count: Number((pgTelemetry as any).node_pg_proxy_sql_count ?? 0),
      trade_date: tradeDate,
      account_id: accountId,
      steps: receipts,
      pg_executed_sql: engine === 'pg' ? pgTelemetry.executed_sql : [],
      pg_written_tables: engine === 'pg' ? [...pgTelemetry.written_tables].map((k) => k.split('\0')) : [],
      pg_missing_registry_sql: engine === 'pg' ? pgTelemetry.missing_registry_sql : [],
      pg_sql_errors: engine === 'pg' ? pgTelemetry.sql_errors : [],
      pg_pre_market_tx_count: engine === 'pg' ? pgTelemetry.pre_market_tx_begin_count : 0,
      pg_pre_market_tx_round_trips:
        engine === 'pg' ? pgTelemetry.pre_market_tx_begin_count + pgTelemetry.pre_market_tx_commit_count : 0,
    }) + '\n',
  )
}

main().catch((err: any) => {
  origConsoleLog // keep referenced
  rawStdoutWrite(
    JSON.stringify({
      ok: false,
      error_type: err instanceof Error ? err.name : 'Error',
      error_code: String(err?.code ?? ''),
      error: String(err?.message ?? err).slice(0, 300),
    }) + '\n',
  )
  process.exit(1)
})
