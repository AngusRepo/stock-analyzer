#!/usr/bin/env npx tsx
/**
 * Local Read-Only Dry-Run CLI for Board #232 PR-B (Strategy 0193 Neutral-Sentiment Relabel).
 *
 * Runs `runStrategyNeutralRelabelForDate(..., { dryRun: true })` against Cloudflare D1 / R2 / KV
 * using strict read-only wrappers that fail closed on ANY non-SELECT SQL, D1 batch/exec/run,
 * R2 put/delete/list, KV put/delete, or Queue send.
 *
 * Usage:
 *   npx tsx scripts/dryrun-strategy-neutral-relabel.ts --dates 2026-11-16,2026-12-03
 *   npx tsx scripts/dryrun-strategy-neutral-relabel.ts --all-neutral-since 2026-10-30 \
 *     --out .claude-scratch/m1c/relabel-0193/relabel_dryrun.json \
 *     --md-out .claude-scratch/m1c/relabel-0193/relabel_dryrun.md
 *
 * Env vars (required for live run):
 *   CF_ACCOUNT_ID (or CLOUDFLARE_ACCOUNT_ID)
 *   CF_API_TOKEN  (or CLOUDFLARE_API_TOKEN)
 * Optional overrides (default to IDs parsed from worker/wrangler.toml):
 *   CF_D1_LEARNING_DB_ID, CF_D1_OPS_DB_ID, CF_D1_MARKET_DB_ID, CF_KV_NAMESPACE_ID,
 *   CF_R2_ARTIFACTS_BUCKET
 * Optional when `--r2-transport worker`:
 *   STOCKVISION_WORKER_URL, STOCKVISION_AUTH_TOKEN
 */

import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import type { Bindings } from '../src/types'
import {
  NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON,
  NEUTRAL_RELABEL_MIN_SIGNAL_DATE,
  STRATEGY_0193_ID,
  isLearningWriteFreezeWindowTw,
  isNeutralRelabelBelowFloorReport,
  runStrategyNeutralRelabelForDate,
  type NeutralRelabelDayReport,
} from '../src/lib/strategyNeutralRelabel'
import {
  CLOUDFLARE_API_RATE_LIMIT_POLICY,
  RestAtomicArtifactReader,
  RestD1Database,
  RestKVNamespace,
  fetchWithRetry,
} from '../src/node-runner/cloudflareRestBindings'

export interface ReadOnlyAuditStats {
  d1SelectQueries: number
  d1BlockedWrites: number
  r2GetCalls: number
  r2HeadCalls: number
  r2BlockedWrites: number
  kvGetCalls: number
  kvBlockedWrites: number
  queueBlockedWrites: number
}

export function createReadOnlyAuditStats(): ReadOnlyAuditStats {
  return {
    d1SelectQueries: 0,
    d1BlockedWrites: 0,
    r2GetCalls: 0,
    r2HeadCalls: 0,
    r2BlockedWrites: 0,
    kvGetCalls: 0,
    kvBlockedWrites: 0,
    queueBlockedWrites: 0,
  }
}

const FORBIDDEN_SQL_KEYWORDS = new Set([
  'insert',
  'update',
  'delete',
  'create',
  'drop',
  'alter',
  'truncate',
  'vacuum',
  'pragma',
  'attach',
  'detach',
  'reindex',
  'analyze',
  'begin',
  'commit',
  'rollback',
  'savepoint',
  'release',
])

/**
 * Strip SQL comments (`-- ...`, `/* ... *\/`) and replace quoted literals/identifiers with empty
 * quotes so keyword/semicolon inspection cannot be bypassed by comments or confused by literal text.
 */
function stripSqlCommentsAndLiterals(sql: string): string {
  let out = ''
  let i = 0
  const n = sql.length
  while (i < n) {
    const ch = sql[i]
    const next = i + 1 < n ? sql[i + 1] : ''

    // Single-line comment
    if (ch === '-' && next === '-') {
      i += 2
      while (i < n && sql[i] !== '\n') i += 1
      out += ' '
      continue
    }
    // Block comment
    if (ch === '/' && next === '*') {
      i += 2
      while (i + 1 < n && !(sql[i] === '*' && sql[i + 1] === '/')) i += 1
      i = Math.min(n, i + 2)
      out += ' '
      continue
    }
    // Single-quoted string literal
    if (ch === '\'') {
      i += 1
      while (i < n) {
        if (sql[i] === '\'' && sql[i + 1] === '\'') {
          i += 2
          continue
        }
        if (sql[i] === '\'') {
          i += 1
          break
        }
        i += 1
      }
      out += ' \'\' '
      continue
    }
    // Double-quoted or backtick-quoted identifier
    if (ch === '"' || ch === '`') {
      const quote = ch
      i += 1
      while (i < n) {
        if (sql[i] === quote && sql[i + 1] === quote) {
          i += 2
          continue
        }
        if (sql[i] === quote) {
          i += 1
          break
        }
        i += 1
      }
      out += ' "" '
      continue
    }
    out += ch
    i += 1
  }
  return out
}

/**
 * Strictly enforce that a SQL statement is a single read-only SELECT (or WITH ... SELECT).
 * Throws `readonly_d1_write_forbidden:*` on any DDL, DML, PRAGMA, transaction control,
 * or multi-statement batching.
 */
export function assertReadOnlySql(sql: string): void {
  const cleaned = stripSqlCommentsAndLiterals(String(sql ?? '')).trim()
  if (!cleaned) {
    throw new Error('readonly_d1_write_forbidden:empty_sql')
  }
  // Allow at most a single trailing semicolon; reject any embedded semicolon.
  const withoutTrailingSemi = cleaned.replace(/;\s*$/, '')
  if (withoutTrailingSemi.includes(';')) {
    throw new Error('readonly_d1_write_forbidden:multi_statement')
  }

  const firstMatch = withoutTrailingSemi.match(/^([a-zA-Z_][a-zA-Z0-9_]*)/)
  const firstToken = firstMatch?.[1]?.toLowerCase() ?? ''
  if (firstToken !== 'select' && firstToken !== 'with') {
    throw new Error(`readonly_d1_write_forbidden:non_select_statement:${firstToken || 'unknown'}`)
  }

  const wordRegex = /\b([a-zA-Z_][a-zA-Z0-9_]*)\b/g
  let sawSelect = firstToken === 'select'
  let match: RegExpExecArray | null
  while ((match = wordRegex.exec(withoutTrailingSemi)) !== null) {
    const word = match[1].toLowerCase()
    if (word === 'select') {
      sawSelect = true
      continue
    }
    if (FORBIDDEN_SQL_KEYWORDS.has(word)) {
      throw new Error(`readonly_d1_write_forbidden:mutating_keyword:${word}`)
    }
    if (word === 'replace') {
      const after = withoutTrailingSemi.slice(match.index + match[0].length).trimStart()
      // Permit SQLite scalar function REPLACE(x, y, z), forbid statement-level REPLACE INTO / OR REPLACE.
      if (!after.startsWith('(')) {
        throw new Error('readonly_d1_write_forbidden:mutating_keyword:replace')
      }
    }
  }

  if (!sawSelect) {
    throw new Error('readonly_d1_write_forbidden:with_without_select')
  }
}

class ReadOnlyD1PreparedStatement implements D1PreparedStatement {
  constructor(
    private readonly inner: D1PreparedStatement,
    private readonly sql: string,
    private readonly stats: ReadOnlyAuditStats,
  ) {}

  bind(...values: unknown[]): D1PreparedStatement {
    return new ReadOnlyD1PreparedStatement(this.inner.bind(...values), this.sql, this.stats)
  }

  async first<T = unknown>(colName?: string): Promise<T | null> {
    assertReadOnlySql(this.sql)
    this.stats.d1SelectQueries += 1
    return colName === undefined ? this.inner.first<T>() : this.inner.first<T>(colName)
  }

  async all<T = unknown>(): Promise<D1Result<T>> {
    assertReadOnlySql(this.sql)
    this.stats.d1SelectQueries += 1
    return this.inner.all<T>()
  }

  async raw<T = unknown[]>(options?: { columnNames?: boolean }): Promise<T[]> {
    assertReadOnlySql(this.sql)
    this.stats.d1SelectQueries += 1
    return (this.inner as any).raw(options)
  }

  async run<T = unknown>(): Promise<D1Result<T>> {
    this.stats.d1BlockedWrites += 1
    throw new Error('readonly_d1_write_forbidden:d1_run_forbidden')
  }
}

export function createReadOnlyD1Database(
  inner: D1Database,
  stats: ReadOnlyAuditStats = createReadOnlyAuditStats(),
): D1Database {
  return {
    prepare(query: string): D1PreparedStatement {
      try {
        assertReadOnlySql(query)
      } catch (error) {
        stats.d1BlockedWrites += 1
        throw error
      }
      return new ReadOnlyD1PreparedStatement(inner.prepare(query), query, stats)
    },
    async batch<T = unknown>(): Promise<D1Result<T>[]> {
      stats.d1BlockedWrites += 1
      throw new Error('readonly_d1_write_forbidden:d1_batch_forbidden')
    },
    async exec(): Promise<D1ExecResult> {
      stats.d1BlockedWrites += 1
      throw new Error('readonly_d1_write_forbidden:d1_exec_forbidden')
    },
    async dump(): Promise<ArrayBuffer> {
      stats.d1BlockedWrites += 1
      throw new Error('readonly_d1_write_forbidden:d1_dump_forbidden')
    },
  } as unknown as D1Database
}

export interface ReadOnlyR2Like {
  get(key: string, options?: unknown): Promise<{ key?: string; size?: number; text(): Promise<string>; arrayBuffer?(): Promise<ArrayBuffer> } | null>
  head?(key: string): Promise<{ key?: string; size?: number } | null>
}

export function createReadOnlyR2Bucket(
  inner: ReadOnlyR2Like,
  stats: ReadOnlyAuditStats = createReadOnlyAuditStats(),
): Bindings['ARTIFACTS'] {
  const reject = (method: string) => async () => {
    stats.r2BlockedWrites += 1
    throw new Error(`readonly_r2_write_forbidden:${method}`)
  }
  return {
    async get(key: string, options?: unknown) {
      stats.r2GetCalls += 1
      return inner.get(key, options)
    },
    async head(key: string) {
      stats.r2HeadCalls += 1
      return inner.head ? inner.head(key) : null
    },
    put: reject('put'),
    delete: reject('delete'),
    list: reject('list'),
    createMultipartUpload: reject('createMultipartUpload'),
    resumeMultipartUpload: reject('resumeMultipartUpload'),
  } as unknown as Bindings['ARTIFACTS']
}

export function createReadOnlyKVNamespace(
  inner: Pick<KVNamespace, 'get'> | null,
  stats: ReadOnlyAuditStats = createReadOnlyAuditStats(),
): KVNamespace {
  const reject = (method: string) => async () => {
    stats.kvBlockedWrites += 1
    throw new Error(`readonly_kv_write_forbidden:${method}`)
  }
  return {
    async get(key: string, optionsOrType?: any) {
      stats.kvGetCalls += 1
      if (!inner) return null
      return (inner as any).get(key, optionsOrType)
    },
    async getWithMetadata(key: string, optionsOrType?: any) {
      stats.kvGetCalls += 1
      if (!inner || typeof (inner as any).getWithMetadata !== 'function') {
        return { value: null, metadata: null, cacheStatus: null }
      }
      return (inner as any).getWithMetadata(key, optionsOrType)
    },
    async list(options?: any) {
      if (!inner || typeof (inner as any).list !== 'function') {
        return { keys: [], list_complete: true }
      }
      return (inner as any).list(options)
    },
    put: reject('put'),
    delete: reject('delete'),
  } as unknown as KVNamespace
}

export function createReadOnlyQueue(stats?: ReadOnlyAuditStats): Queue<any> {
  return {
    async send(): Promise<void> {
      if (stats) stats.queueBlockedWrites += 1
      throw new Error('readonly_queue_write_forbidden:send')
    },
    async sendBatch(): Promise<void> {
      if (stats) stats.queueBlockedWrites += 1
      throw new Error('readonly_queue_write_forbidden:sendBatch')
    },
  }
}

function encodeR2ObjectKey(key: string): string {
  return key.split('/').map((segment) => encodeURIComponent(segment)).join('/')
}

export class CloudflareApiReadOnlyR2Client implements ReadOnlyR2Like {
  private readonly baseUrl: string

  constructor(
    private readonly config: {
      accountId: string
      bucketName: string
      apiToken: string
      maxRetries?: number
    },
  ) {
    this.baseUrl =
      `https://api.cloudflare.com/client/v4/accounts/${encodeURIComponent(config.accountId)}`
      + `/r2/buckets/${encodeURIComponent(config.bucketName)}/objects`
  }

  async get(key: string): Promise<{ key: string; size: number; text(): Promise<string>; arrayBuffer(): Promise<ArrayBuffer> } | null> {
    const url = `${this.baseUrl}/${encodeR2ObjectKey(key)}`
    const res = await fetchWithRetry(
      url,
      {
        method: 'GET',
        headers: { Authorization: `Bearer ${this.config.apiToken}` },
      },
      this.config.maxRetries ?? 3,
      { rateLimit: CLOUDFLARE_API_RATE_LIMIT_POLICY },
    )
    if (res.status === 404) return null
    if (!res.ok) {
      throw new Error(`r2_cf_api_get_http_${res.status}:${key}`)
    }
    const buf = await res.arrayBuffer()
    const bytes = new Uint8Array(buf)
    return {
      key,
      size: bytes.byteLength,
      async text() {
        return new TextDecoder().decode(bytes)
      },
      async arrayBuffer() {
        return buf.slice(0)
      },
    }
  }

  async head(key: string): Promise<{ key: string; size: number } | null> {
    const url = `${this.baseUrl}/${encodeR2ObjectKey(key)}`
    const res = await fetchWithRetry(
      url,
      {
        method: 'HEAD',
        headers: { Authorization: `Bearer ${this.config.apiToken}` },
      },
      this.config.maxRetries ?? 3,
      { rateLimit: CLOUDFLARE_API_RATE_LIMIT_POLICY },
    )
    if (res.status === 404) return null
    if (!res.ok) {
      throw new Error(`r2_cf_api_head_http_${res.status}:${key}`)
    }
    const size = Number.parseInt(res.headers.get('content-length') ?? '0', 10)
    return { key, size: Number.isFinite(size) ? size : 0 }
  }
}

export class WorkerProxyReadOnlyR2Client implements ReadOnlyR2Like {
  constructor(private readonly reader: Pick<RestAtomicArtifactReader, 'read'>) {}

  async get(key: string): Promise<{ key: string; size: number; text(): Promise<string>; arrayBuffer(): Promise<ArrayBuffer> } | null> {
    const body = await this.reader.read(key)
    if (body == null) return null
    const bytes = new TextEncoder().encode(body)
    return {
      key,
      size: bytes.byteLength,
      async text() {
        return body
      },
      async arrayBuffer() {
        return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength)
      },
    }
  }
}

export interface WranglerReadOnlyConfig {
  d1Databases: Record<string, string>
  kvNamespaces: Record<string, string>
  r2Buckets: Record<string, string>
}

export function parseWranglerReadOnlyConfig(tomlText: string): WranglerReadOnlyConfig {
  const d1Databases: Record<string, string> = {}
  const kvNamespaces: Record<string, string> = {}
  const r2Buckets: Record<string, string> = {}

  let section: 'd1' | 'kv' | 'r2' | null = null
  let currentBinding: string | null = null
  let currentId: string | null = null

  const flush = () => {
    if (!section || !currentBinding || !currentId) return
    if (section === 'd1') d1Databases[currentBinding] = currentId
    else if (section === 'kv') kvNamespaces[currentBinding] = currentId
    else if (section === 'r2') r2Buckets[currentBinding] = currentId
  }

  for (const rawLine of tomlText.split(/\r?\n/)) {
    const line = rawLine.replace(/#.*$/, '').trim()
    if (!line) continue
    if (line.startsWith('[')) {
      flush()
      currentBinding = null
      currentId = null
      if (line === '[[d1_databases]]') section = 'd1'
      else if (line === '[[kv_namespaces]]') section = 'kv'
      else if (line === '[[r2_buckets]]') section = 'r2'
      else section = null
      continue
    }
    if (!section) continue
    const bindingMatch = line.match(/^binding\s*=\s*"([^"]+)"/)
    if (bindingMatch) {
      currentBinding = bindingMatch[1]
      continue
    }
    if (section === 'd1') {
      const idMatch = line.match(/^database_id\s*=\s*"([^"]+)"/)
      if (idMatch) currentId = idMatch[1]
    } else if (section === 'kv') {
      const idMatch = line.match(/^id\s*=\s*"([^"]+)"/)
      if (idMatch) currentId = idMatch[1]
    } else if (section === 'r2') {
      const bucketMatch = line.match(/^bucket_name\s*=\s*"([^"]+)"/)
      if (bucketMatch) currentId = bucketMatch[1]
    }
  }
  flush()
  return { d1Databases, kvNamespaces, r2Buckets }
}

/**
 * Indexed SQL to auto-discover neutral-sentiment signal dates on or after `sinceDate`.
 * Uses `strategy_label_matrix_runs_v4` + `idx_strategy_label_matrix_v4_evaluable`
 * with `instr(...) > 0` (zero `LIKE`/`GLOB`, zero full-table scan) and binds
 * `m.producer_run_id = r.producer_run_id` (CR S15) so non-matching runs do not trigger discovery.
 */
export const DISCOVER_NEUTRAL_SIGNAL_DATES_SQL = `
  SELECT r.signal_date, r.producer_run_id
  FROM strategy_label_matrix_runs_v4 r
  WHERE r.signal_date >= ?
    AND r.status = 'ready'
    AND EXISTS (
      SELECT 1
      FROM strategy_label_matrix_v4 m
      WHERE m.signal_date = r.signal_date
        AND m.producer_run_id = r.producer_run_id
        AND m.strategy_id = ?
        AND m.evaluable = 0
        AND instr(COALESCE(m.unavailable_reason, ''), ?) > 0
    )
  ORDER BY r.signal_date ASC, r.producer_run_id ASC
`

export const LEARNING_FREEZE_WINDOW_ABORT_REASON = 'learning_write_freeze_window_tw_0100_0700'

export async function discoverNeutralSignalDatesSince(
  learningDb: D1Database,
  sinceDate: string = NEUTRAL_RELABEL_MIN_SIGNAL_DATE,
  opsDb?: D1Database | null,
): Promise<string[]> {
  const normalizedSince = String(sinceDate ?? '').trim()
  if (!/^\d{4}-\d{2}-\d{2}$/.test(normalizedSince)) {
    throw new Error(`invalid_since_date:${normalizedSince}`)
  }
  const effectiveSince = normalizedSince < NEUTRAL_RELABEL_MIN_SIGNAL_DATE
    ? NEUTRAL_RELABEL_MIN_SIGNAL_DATE
    : normalizedSince
  const { results } = await learningDb
    .prepare(DISCOVER_NEUTRAL_SIGNAL_DATES_SQL)
    .bind(effectiveSince, STRATEGY_0193_ID, NEUTRAL_MARKET_SIGNAL_UNAVAILABLE_REASON)
    .all<{ signal_date?: string; producer_run_id?: string }>()
  const runsByDate = new Map<string, Set<string>>()
  for (const row of results ?? []) {
    const date = String(row.signal_date ?? '').trim()
    const runId = String(row.producer_run_id ?? '').trim()
    if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) continue
    let set = runsByDate.get(date)
    if (!set) {
      set = new Set<string>()
      runsByDate.set(date, set)
    }
    if (runId) set.add(runId)
  }
  const candidateDates = [...runsByDate.keys()].sort()
  if (!opsDb) {
    return candidateDates
  }
  // CR S15: restrict auto-discovered dates to those whose canonical producer_run_id has neutral 0193 rows.
  const canonicalDates: string[] = []
  for (const date of candidateDates) {
    const head = await opsDb.prepare(`
      SELECT run_id
        FROM canonical_run_heads
       WHERE logical_run_key = ?
       LIMIT 1
    `).bind(`screener:${date}:TW:production:market_screener`).first<{ run_id?: string | null }>()
    const canonicalRunId = String(head?.run_id ?? '').trim()
    if (canonicalRunId && runsByDate.get(date)?.has(canonicalRunId)) {
      canonicalDates.push(date)
    }
  }
  return canonicalDates
}

export interface LocalNeutralRelabelDryRunTotals {
  days: number
  ok_days: number
  below_floor_days: number
  aborted_days: number
  skipped_days: number
  chunk_count: number
  r2_read_bytes: number
  recomputed_cells: number
  s0193_newly_evaluable: number
  s0193_new_hits: number
  s0193_hit_changed_symbols: number
  other_strategy_diffs: number
  selected_symbols_changed: number
  estimated_write_rows: number
}

export interface LocalNeutralRelabelDryRunSummary {
  mode: 'local_readonly_dry_run'
  ok: boolean
  freeze_window_aborted: boolean
  abort_reason: string | null
  r2_transport: 'cf-api' | 'worker' | 'injected'
  discovery_since: string | null
  signal_dates: string[]
  below_floor_dates: string[]
  skipped_dates: string[]
  totals: LocalNeutralRelabelDryRunTotals
  read_only_audit: {
    d1_select_queries: number
    d1_blocked_writes: number
    r2_get_calls: number
    r2_head_calls: number
    r2_blocked_writes: number
    kv_get_calls: number
    kv_blocked_writes: number
    queue_blocked_writes: number
  }
  days: NeutralRelabelDayReport[]
}

export async function runLocalNeutralRelabelDryRun(
  env: {
    LEARNING_DB: D1Database
    OPS_DB: D1Database
    MARKET_DB: D1Database
    ARTIFACTS: ReadOnlyR2Like
    KV?: Pick<KVNamespace, 'get'> | null
    MULTI_D1_ACTIVE_DOMAINS?: string
    MULTI_D1_STRICT?: string
  },
  options: {
    signalDates?: string[]
    allNeutralSince?: string | null
    r2Transport?: 'cf-api' | 'worker' | 'injected'
    onDayComplete?: (day: NeutralRelabelDayReport, index: number, total: number) => void
    /** Test-only clock injection (not exposed via CLI flags or env vars). */
    nowMs?: () => number
    /** Test-only runner injection for verifying read-only wrapper wiring (CR S13). */
    relabelRunner?: typeof runStrategyNeutralRelabelForDate
  },
): Promise<LocalNeutralRelabelDryRunSummary> {
  const stats = createReadOnlyAuditStats()
  const readOnlyLearningDb = createReadOnlyD1Database(env.LEARNING_DB, stats)
  const readOnlyOpsDb = createReadOnlyD1Database(env.OPS_DB, stats)
  const readOnlyMarketDb = createReadOnlyD1Database(env.MARKET_DB, stats)
  const readOnlyArtifacts = createReadOnlyR2Bucket(env.ARTIFACTS, stats)
  const readOnlyKv = createReadOnlyKVNamespace(env.KV ?? null, stats)
  const readOnlyQueue = createReadOnlyQueue(stats)

  const readOnlyEnv = {
    LEARNING_DB: readOnlyLearningDb,
    OPS_DB: readOnlyOpsDb,
    MARKET_DB: readOnlyMarketDb,
    ARTIFACTS: readOnlyArtifacts,
    KV: readOnlyKv,
    UPDATE_QUEUE: readOnlyQueue,
    MULTI_D1_ACTIVE_DOMAINS: env.MULTI_D1_ACTIVE_DOMAINS ?? 'learning,ops,core,market,execution,paper,research',
    MULTI_D1_STRICT: env.MULTI_D1_STRICT ?? 'true',
  } as unknown as Pick<Bindings, 'DB' | 'LEARNING_DB' | 'OPS_DB' | 'MARKET_DB' | 'ARTIFACTS' | 'KV'>

  const explicitDates = [...new Set((options.signalDates ?? []).map((d) => String(d).trim()).filter(Boolean))].sort()
  const discoverySince = options.allNeutralSince ? String(options.allNeutralSince).trim() : null
  const clockNow = options.nowMs ?? (() => Date.now())
  const runner = options.relabelRunner ?? runStrategyNeutralRelabelForDate

  const buildSummary = (
    signalDates: string[],
    days: NeutralRelabelDayReport[],
    skippedDates: string[],
    freezeWindowAborted: boolean,
  ): LocalNeutralRelabelDryRunSummary => {
    const belowFloorDates = days
      .filter((d) => isNeutralRelabelBelowFloorReport(d))
      .map((d) => d.signal_date)
    const totals: LocalNeutralRelabelDryRunTotals = {
      days: days.length,
      ok_days: days.filter((d) => d.ok && !d.aborted).length,
      below_floor_days: belowFloorDates.length,
      aborted_days: days.filter((d) => (d.aborted || !d.ok) && !isNeutralRelabelBelowFloorReport(d)).length,
      skipped_days: skippedDates.length,
      chunk_count: days.reduce((sum, d) => sum + d.chunk_count, 0),
      r2_read_bytes: days.reduce((sum, d) => sum + d.r2_read_bytes, 0),
      recomputed_cells: days.reduce((sum, d) => sum + d.recomputed_cells, 0),
      s0193_newly_evaluable: days.reduce((sum, d) => sum + d.s0193_newly_evaluable, 0),
      s0193_new_hits: days.reduce((sum, d) => sum + d.s0193_new_hits, 0),
      s0193_hit_changed_symbols: days.reduce((sum, d) => sum + d.s0193_hit_changed_symbols, 0),
      other_strategy_diffs: days.reduce((sum, d) => sum + d.other_strategy_diffs, 0),
      selected_symbols_changed: days.reduce((sum, d) => sum + d.selection_delta.selected_symbols_changed, 0),
      estimated_write_rows: days.reduce((sum, d) => sum + d.estimated_write_rows.total, 0),
    }
    return {
      mode: 'local_readonly_dry_run',
      ok: !freezeWindowAborted && skippedDates.length === 0 && days.length > 0 && totals.aborted_days === 0 && totals.ok_days > 0,
      freeze_window_aborted: freezeWindowAborted,
      abort_reason: freezeWindowAborted ? LEARNING_FREEZE_WINDOW_ABORT_REASON : null,
      r2_transport: options.r2Transport ?? 'injected',
      discovery_since: discoverySince,
      signal_dates: signalDates,
      below_floor_dates: belowFloorDates,
      skipped_dates: skippedDates,
      totals,
      read_only_audit: {
        d1_select_queries: stats.d1SelectQueries,
        d1_blocked_writes: stats.d1BlockedWrites,
        r2_get_calls: stats.r2GetCalls,
        r2_head_calls: stats.r2HeadCalls,
        r2_blocked_writes: stats.r2BlockedWrites,
        kv_get_calls: stats.kvGetCalls,
        kv_blocked_writes: stats.kvBlockedWrites,
        queue_blocked_writes: stats.queueBlockedWrites,
      },
      days,
    }
  }

  // CR r2 F1: Refuse to read learning-db during TW 01:00–07:00 freeze window (zero skip flag/env).
  if (isLearningWriteFreezeWindowTw(new Date(clockNow())).frozen) {
    return buildSummary(explicitDates, [], explicitDates, true)
  }

  const discoveredDates = discoverySince
    ? await discoverNeutralSignalDatesSince(readOnlyLearningDb, discoverySince, readOnlyOpsDb)
    : []
  const signalDates = [...new Set([...explicitDates, ...discoveredDates])].sort()

  const days: NeutralRelabelDayReport[] = []
  const skippedDates: string[] = []
  let freezeWindowAborted = false
  for (let i = 0; i < signalDates.length; i += 1) {
    // CR r2 F1: Re-check TW 01:00–07:00 before every day so long runs stop before entering the freeze window.
    if (isLearningWriteFreezeWindowTw(new Date(clockNow())).frozen) {
      freezeWindowAborted = true
      skippedDates.push(...signalDates.slice(i))
      break
    }
    const signalDate = signalDates[i]
    const report = await runner(readOnlyEnv, {
      signalDate,
      dryRun: true,
    })
    days.push(report)
    options.onDayComplete?.(report, i, signalDates.length)
  }

  return buildSummary(signalDates, days, skippedDates, freezeWindowAborted)
}

export function formatDryRunMarkdown(summary: LocalNeutralRelabelDryRunSummary): string {
  const belowFloorSuffix = summary.totals.below_floor_days > 0
    ? `, ${summary.totals.below_floor_days} below_floor`
    : ''
  const skippedSuffix = summary.totals.skipped_days > 0
    ? `, ${summary.totals.skipped_days} skipped (freeze window)`
    : ''
  const lines: string[] = [
    '# Strategy 0193 Neutral-Sentiment Relabel — Local Read-Only Dry-Run',
    '',
    `- **Overall**: \`${summary.ok ? 'PASS' : 'ABORTED'}\` (${summary.totals.ok_days}/${summary.totals.days} days ok${belowFloorSuffix}, ${summary.totals.aborted_days} aborted${skippedSuffix})`,
    ...(summary.freeze_window_aborted
      ? [`- **Freeze Window Guard**: stopped at TW 01:00–07:00 (\`${summary.abort_reason ?? LEARNING_FREEZE_WINDOW_ABORT_REASON}\`); remaining dates not executed`]
      : []),
    `- **R2 Transport**: \`${summary.r2_transport}\``,
    `- **Read-Only Guard Audit**: D1 SELECTs=\`${summary.read_only_audit.d1_select_queries}\`, blocked D1 writes=\`${summary.read_only_audit.d1_blocked_writes}\`, R2 GETs=\`${summary.read_only_audit.r2_get_calls}\`, blocked R2 writes=\`${summary.read_only_audit.r2_blocked_writes}\`, KV GETs=\`${summary.read_only_audit.kv_get_calls}\`, blocked KV writes=\`${summary.read_only_audit.kv_blocked_writes}\``,
    `- **Totals**: 0193 newly evaluable=\`${summary.totals.s0193_newly_evaluable}\`, 0193 new hits=\`${summary.totals.s0193_new_hits}\`, other strategy diffs=\`${summary.totals.other_strategy_diffs}\`, selected symbols changed=\`${summary.totals.selected_symbols_changed}\`, est. write rows=\`${summary.totals.estimated_write_rows}\`, R2 read=\`${(summary.totals.r2_read_bytes / 1024).toFixed(1)} KiB\``,
    '',
    '| Signal Date | Status | Source Tier | 0193 Newly Eval | 0193 New Hits | Other Diffs | Sel Changed | Chunks | R2 KiB | Est. Writes | Abort Reason |',
    '| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |',
  ]
  for (const day of summary.days) {
    const status = isNeutralRelabelBelowFloorReport(day)
      ? 'BELOW_FLOOR'
      : day.ok && !day.aborted
        ? 'OK'
        : 'ABORT'
    const source = day.raw_signal_source ?? '-'
    const r2Kb = (day.r2_read_bytes / 1024).toFixed(1)
    const abortReason = day.abort_reason ? `\`${day.abort_reason.replace(/\|/g, '/')}\`` : '-'
    lines.push(
      `| ${day.signal_date} | ${status} | ${source} | ${day.s0193_newly_evaluable} | ${day.s0193_new_hits} | ${day.other_strategy_diffs} | ${day.selection_delta.selected_symbols_changed} | ${day.chunk_count} | ${r2Kb} | ${day.estimated_write_rows.total} | ${abortReason} |`,
    )
  }
  for (const skippedDate of summary.skipped_dates) {
    lines.push(
      `| ${skippedDate} | SKIPPED_FREEZE_WINDOW | - | 0 | 0 | 0 | 0 | 0 | 0.0 | 0 | \`${LEARNING_FREEZE_WINDOW_ABORT_REASON}\` |`,
    )
  }

  const dayLevelNotes = summary.days.filter(
    (d) =>
      (d.day_level_position_weight_recomputed_strategies?.length ?? 0) > 0
      || (d.day_level_overlap_recomputed_strategies?.length ?? 0) > 0,
  )
  if (dayLevelNotes.length > 0) {
    lines.push('', '## Day-Level Recomputed Strategies (When 0193 Hits Changed)')
    for (const day of dayLevelNotes) {
      const parts: string[] = []
      if ((day.day_level_position_weight_recomputed_strategies?.length ?? 0) > 0) {
        parts.push(`position_weight=[${day.day_level_position_weight_recomputed_strategies.join(', ')}]`)
      }
      if ((day.day_level_overlap_recomputed_strategies?.length ?? 0) > 0) {
        parts.push(`overlap=[${day.day_level_overlap_recomputed_strategies.join(', ')}]`)
      }
      lines.push(`- \`${day.signal_date}\`: ${parts.join('; ')}`)
    }
  }

  const violatedDays = summary.days.filter((d) => (d.invariant_violation_count ?? d.invariant_violations.length) > 0)
  if (violatedDays.length > 0) {
    lines.push('', '## Invariant Violation Summary')
    for (const day of violatedDays) {
      const total = day.invariant_violation_count ?? day.invariant_violations.length
      const byField = Object.entries(day.invariant_violation_counts_by_field ?? {})
        .map(([k, v]) => `${k}=${v}`)
        .join(', ')
      lines.push(`- \`${day.signal_date}\`: total=\`${total}\`${byField ? ` (${byField})` : ''}`)
    }
  }

  return `${lines.join('\n')}\n`
}

export interface ParsedCliArgs {
  dates: string[]
  allNeutralSince: string | null
  outPath: string | null
  mdOutPath: string | null
  r2Transport: 'cf-api' | 'worker'
  wranglerTomlPath: string | null
  help: boolean
}

export function parseCliArgs(argv: string[]): ParsedCliArgs {
  const dates: string[] = []
  let allNeutralSince: string | null = null
  let outPath: string | null = null
  let mdOutPath: string | null = null
  let r2Transport: 'cf-api' | 'worker' = 'cf-api'
  let wranglerTomlPath: string | null = null
  let help = false

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i]
    if (arg === '--help' || arg === '-h') {
      help = true
    } else if (arg === '--dates') {
      const value = argv[++i]
      if (!value) throw new Error('--dates requires a comma-separated list of YYYY-MM-DD dates')
      dates.push(...value.split(',').map((item) => item.trim()).filter(Boolean))
    } else if (arg.startsWith('--dates=')) {
      dates.push(...arg.slice('--dates='.length).split(',').map((item) => item.trim()).filter(Boolean))
    } else if (arg === '--all-neutral-since') {
      const next = argv[i + 1]
      if (next && !next.startsWith('--')) {
        allNeutralSince = next.trim()
        i += 1
      } else {
        allNeutralSince = NEUTRAL_RELABEL_MIN_SIGNAL_DATE
      }
    } else if (arg.startsWith('--all-neutral-since=')) {
      allNeutralSince = arg.slice('--all-neutral-since='.length).trim() || NEUTRAL_RELABEL_MIN_SIGNAL_DATE
    } else if (arg === '--out') {
      outPath = argv[++i] ?? null
      if (!outPath) throw new Error('--out requires a file path')
    } else if (arg.startsWith('--out=')) {
      outPath = arg.slice('--out='.length).trim()
    } else if (arg === '--md-out') {
      mdOutPath = argv[++i] ?? null
      if (!mdOutPath) throw new Error('--md-out requires a file path')
    } else if (arg.startsWith('--md-out=')) {
      mdOutPath = arg.slice('--md-out='.length).trim()
    } else if (arg === '--r2-transport') {
      const val = argv[++i]
      if (val !== 'cf-api' && val !== 'worker') {
        throw new Error(`--r2-transport must be 'cf-api' or 'worker' (got ${String(val)})`)
      }
      r2Transport = val
    } else if (arg.startsWith('--r2-transport=')) {
      const val = arg.slice('--r2-transport='.length).trim()
      if (val !== 'cf-api' && val !== 'worker') {
        throw new Error(`--r2-transport must be 'cf-api' or 'worker' (got ${val})`)
      }
      r2Transport = val
    } else if (arg === '--wrangler-toml') {
      wranglerTomlPath = argv[++i] ?? null
      if (!wranglerTomlPath) throw new Error('--wrangler-toml requires a file path')
    } else if (arg.startsWith('--wrangler-toml=')) {
      wranglerTomlPath = arg.slice('--wrangler-toml='.length).trim()
    } else {
      throw new Error(`Unknown argument: ${arg}`)
    }
  }

  return { dates, allNeutralSince, outPath, mdOutPath, r2Transport, wranglerTomlPath, help }
}

function firstNonEmptyEnv(...names: string[]): string | null {
  for (const name of names) {
    const val = process.env[name]?.trim()
    if (val) return val
  }
  return null
}

function requireFirstEnv(...names: string[]): string {
  const val = firstNonEmptyEnv(...names)
  if (!val) throw new Error(`Missing required env var: ${names.join(' or ')}`)
  return val
}

function writeTextFileWithDirs(filePath: string, content: string): void {
  const abs = resolve(filePath)
  mkdirSync(dirname(abs), { recursive: true })
  writeFileSync(abs, content, 'utf8')
}

async function main(): Promise<void> {
  const parsed = parseCliArgs(process.argv.slice(2))
  if (parsed.help) {
    process.stdout.write(
      [
        'Usage: npx tsx scripts/dryrun-strategy-neutral-relabel.ts [options]',
        '  --dates YYYY-MM-DD,...         Explicit signal dates to dry-run',
        '  --all-neutral-since YYYY-MM-DD Auto-discover neutral-sentiment dates since date (default 2026-10-30)',
        '  --out <path>                   Write sanitized JSON report to path',
        '  --md-out <path>                Write sanitized Markdown summary table to path',
        '  --r2-transport cf-api|worker   R2 read transport (default: cf-api)',
        '  --wrangler-toml <path>         Path to worker/wrangler.toml for default binding IDs',
        '',
      ].join('\n'),
    )
    return
  }

  if (!parsed.dates.length && !parsed.allNeutralSince) {
    throw new Error('Specify --dates YYYY-MM-DD,... and/or --all-neutral-since 2026-10-30')
  }

  const scriptDir = dirname(fileURLToPath(import.meta.url))
  const wranglerPath = parsed.wranglerTomlPath
    ? resolve(parsed.wranglerTomlPath)
    : resolve(scriptDir, '../wrangler.toml')
  const wranglerCfg = parseWranglerReadOnlyConfig(readFileSync(wranglerPath, 'utf8'))

  const accountId = requireFirstEnv('CF_ACCOUNT_ID', 'CLOUDFLARE_ACCOUNT_ID')
  const apiToken = requireFirstEnv('CF_API_TOKEN', 'CLOUDFLARE_API_TOKEN')

  const learningDbId = firstNonEmptyEnv('CF_D1_LEARNING_DB_ID', 'D1_LEARNING_ID') ?? wranglerCfg.d1Databases.LEARNING_DB
  const opsDbId = firstNonEmptyEnv('CF_D1_OPS_DB_ID', 'D1_OPS_ID') ?? wranglerCfg.d1Databases.OPS_DB
  const marketDbId = firstNonEmptyEnv('CF_D1_MARKET_DB_ID', 'D1_MARKET_ID') ?? wranglerCfg.d1Databases.MARKET_DB
  const kvNamespaceId = firstNonEmptyEnv('CF_KV_NAMESPACE_ID') ?? wranglerCfg.kvNamespaces.KV
  const r2BucketName = firstNonEmptyEnv('CF_R2_ARTIFACTS_BUCKET') ?? wranglerCfg.r2Buckets.ARTIFACTS

  if (!learningDbId || !opsDbId || !marketDbId) {
    throw new Error('Missing D1 database IDs for LEARNING_DB, OPS_DB, or MARKET_DB')
  }

  const makeRestD1 = (databaseId: string) => new RestD1Database({
    accountId,
    databaseId,
    apiToken,
    maxRetries: 3,
  })
  const kvInner = kvNamespaceId
    ? new RestKVNamespace({ accountId, namespaceId: kvNamespaceId, apiToken, maxRetries: 3 })
    : null

  let r2Client: ReadOnlyR2Like
  if (parsed.r2Transport === 'worker') {
    r2Client = new WorkerProxyReadOnlyR2Client(RestAtomicArtifactReader.fromEnv())
  } else {
    if (!r2BucketName) throw new Error('Missing R2 bucket name for ARTIFACTS')
    r2Client = new CloudflareApiReadOnlyR2Client({
      accountId,
      bucketName: r2BucketName,
      apiToken,
      maxRetries: 3,
    })
  }

  const summary = await runLocalNeutralRelabelDryRun(
    {
      LEARNING_DB: makeRestD1(learningDbId),
      OPS_DB: makeRestD1(opsDbId),
      MARKET_DB: makeRestD1(marketDbId),
      ARTIFACTS: r2Client,
      KV: kvInner,
    },
    {
      signalDates: parsed.dates,
      allNeutralSince: parsed.allNeutralSince,
      r2Transport: parsed.r2Transport,
      onDayComplete(day, index, total) {
        const status = isNeutralRelabelBelowFloorReport(day)
          ? `BELOW_FLOOR(${day.abort_reason ?? 'below_floor'})`
          : day.ok && !day.aborted
            ? 'OK'
            : `ABORT(${day.abort_reason ?? 'unknown'})`
        process.stderr.write(
          `[${index + 1}/${total}] ${day.signal_date} ${status} tier=${day.raw_signal_source ?? '-'} `
          + `0193_eval=${day.s0193_newly_evaluable} 0193_hits=${day.s0193_new_hits} `
          + `other_diffs=${day.other_strategy_diffs} sel_changed=${day.selection_delta.selected_symbols_changed}\n`,
        )
      },
    },
  )

  const markdown = formatDryRunMarkdown(summary)
  const jsonText = `${JSON.stringify(summary, null, 2)}\n`

  if (parsed.outPath) writeTextFileWithDirs(parsed.outPath, jsonText)
  if (parsed.mdOutPath) writeTextFileWithDirs(parsed.mdOutPath, markdown)

  process.stdout.write(markdown)
  if (!summary.ok) {
    process.exitCode = 1
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main().catch((error) => {
    process.stderr.write(`dryrun-strategy-neutral-relabel failed: ${error instanceof Error ? error.message : String(error)}\n`)
    process.exitCode = 1
  })
}
