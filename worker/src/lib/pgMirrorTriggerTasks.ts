/**
 * Cloud SQL Stage 1 (S1-4, board#788 / #581):
 * Worker trigger tasks `pg-mirror-catchup` and `pg-mirror-parity`.
 *
 * Security & guardrail invariants:
 * - SECURITY_REVIEW S-K: Cloud Scheduler only targets Worker trigger tasks, never controller directly.
 * - SECURITY_REVIEW S-A: Calls controller with dedicated `X-PG-Mirror-Sig` (PG_MIRROR_HMAC_KEY),
 *   NEVER with shared `X-Controller-Token`.
 * - SECURITY_REVIEW §10-7 / SPEC §3.6 & §4.2:
 *   `pg-mirror-catchup` drains KV `pg_mirror:lost:*` markers into ops D1 `pg_mirror_outbox_v1`
 *   (`kind='table_dirty'`, `error_class='kv_lost'`) via `d1MirrorOutboxDatabase(env)` (D1-pinned, SPEC §8.1 #6)
 *   BEFORE deleting each KV marker and calling controller `/internal/pg-mirror/learning/catchup`.
 * - SPEC §11-2, §11-3, §12-2, §12-3 (CR r2 G2):
 *   `pg-mirror-parity` runs segmented under the fixed 300s Scheduler `attemptDeadline`
 *   (each segment `time_budget_sec <= 240`, fetch timeout `time_budget_sec + 20s`), persists
 *   cursor & cumulative totals in KV `pg_mirror:parity:state:<mode>:<run_date>`, enforces the
 *   200,000 `rows_read` cap cumulatively across all segments (`budget_exhausted`), dispatches
 *   the continuation task for subsequent segments, and attaches `mode=<daily|weekly>` on every
 *   error path (including timeout / network_error).
 * - SPEC §12-5 (CR r2 G8): `pg-mirror-catchup` treats `status='degraded'`, non-empty
 *   `weekend_reload_required_tables`, or `isolated_errors > 0` as alertable failure (throws with
 *   counts & sanitized table names, never SQL). `status='skipped_locked'` returns cleanly.
 * - SECURITY_REVIEW S-F: NEVER log or propagate raw HTTP response bodies, SQL text, parameters,
 *   DSN strings, or HMAC secrets. Only counts, table names, trigger/flush ids, and error_class.
 */

import type { Bindings } from '../types'
import { d1MirrorOutboxDatabase } from './dataDomainRegistry'
import { opsCorrelationHeaders } from './opsRuntimeScope'
import {
  buildPgMirrorRequestHeaders,
  parsePgMirrorLostKvKey,
  parsePgMirrorLostValue,
  PG_MIRROR_LOST_KEY_PREFIX,
} from './pgMirrorSign'
import {
  mergeReasonCounts,
  mergeReloadPending,
  mergeWeeklyDiffDirection,
  PG_MIRROR_PARITY_MAX_DIFF_TABLES,
  sanitizeReasonCounts,
  sanitizeReloadPending,
  writePgMirrorParitySummary,
  type PgMirrorReloadPendingSummary,
  type PgMirrorWeeklyDiffDirection,
} from './pgMirrorParitySummary'

export const PG_MIRROR_CATCHUP_TASK = 'pg-mirror-catchup'
export const PG_MIRROR_PARITY_TASK = 'pg-mirror-parity'
const PG_MIRROR_CATCHUP_PATH = '/internal/pg-mirror/learning/catchup'
const PG_MIRROR_PARITY_PATH = '/internal/pg-mirror/learning/parity'
const DEFAULT_MAX_KV_LOST_KEYS_PER_RUN = 500
const DEFAULT_CONTROLLER_TIMEOUT_MS = 90_000

export const PG_MIRROR_PARITY_DEFAULT_TIME_BUDGET_SEC = 240
export const PG_MIRROR_PARITY_MAX_TIME_BUDGET_SEC = 240
export const PG_MIRROR_PARITY_FETCH_BUFFER_SEC = 20
export const PG_MIRROR_PARITY_HTTP_429_DELAY_SECONDS = 300 // SPEC §15-7: wait 5m on HTTP 429 rate-limit
export const PG_MIRROR_PARITY_MAX_CONSECUTIVE_429_NO_PROGRESS = 12 // CR r7 S2: abort & alert after 12 zero-progress 429s
// SPEC §14-8 & §14-9: daily parity cap = 1,000,000; weekly parity cap = 10,000,000.
export const PG_MIRROR_PARITY_MAX_ROWS_READ_TOTAL = 1_000_000
export const PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL = 1_000_000
export const PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ_TOTAL = 10_000_000
export const PG_MIRROR_PARITY_STATE_KV_PREFIX = 'pg_mirror:parity:state:'
export const PG_MIRROR_PARITY_STATE_TTL_SECONDS = 7 * 86_400
export const PG_MIRROR_ROUTING_KV_KEY = 'db:routing:v1:learning'
export const PG_MIRROR_DUAL_WRITE_MODE = 'dual_write_read_d1'
export const PG_MIRROR_D1_ONLY_MODE = 'd1_only'

const SAFE_ERROR_CLASS_RE = /^[a-z0-9_:-]{1,64}$/i
const SAFE_STATUS_RE = /^[a-z0-9_:-]{1,32}$/i
const SAFE_IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/
const SAFE_CURSOR_MAX_LEN = 256
const MAX_COMPLETED_CURSORS_STORED = 200
const INITIAL_CURSOR_TOKEN = '__start__'

export type PgMirrorParityMode = 'daily' | 'weekly'
export type PgMirrorParityKvStatus =
  | 'running'
  | 'complete'
  | 'vacuous'
  | 'budget_exhausted'
  | 'diff'
  | 'stopped'
  | 'skipped_routing_off'
  | 'error'

export const PG_MIRROR_PARITY_TERMINAL_STATUSES: ReadonlySet<PgMirrorParityKvStatus> = new Set([
  'complete',
  'vacuous',
  'diff',
  'budget_exhausted',
  'stopped',
  'skipped_routing_off',
])

/**
 * Typed error for terminal parity outcomes (`diff`, `budget_exhausted`, `stopped`, non-retryable 4xx).
 * Queue continuation consumers log & alert on this error WITHOUT rethrowing, preventing 8x UPDATE_QUEUE
 * redeliveries that would double-count rows_read/diffs or overwrite `diff` with `budget_exhausted` (SPEC §13-1).
 */
export class PgMirrorParityTerminalError extends Error {
  readonly terminal = true
  readonly parityStatus: PgMirrorParityKvStatus
  readonly errorClass: string
  readonly mode: PgMirrorParityMode

  constructor(
    message: string,
    opts: { parityStatus: PgMirrorParityKvStatus; errorClass: string; mode: PgMirrorParityMode },
  ) {
    super(message)
    this.name = 'PgMirrorParityTerminalError'
    this.parityStatus = opts.parityStatus
    this.errorClass = opts.errorClass
    this.mode = opts.mode
  }
}

export function isPgMirrorParityTerminalError(error: unknown): error is PgMirrorParityTerminalError {
  return error instanceof PgMirrorParityTerminalError
    || (typeof error === 'object' && error !== null && (error as { terminal?: unknown }).terminal === true)
}

export interface PgMirrorParityKvState {
  schema_version: 'pg_mirror_parity_state_v1'
  mode: PgMirrorParityMode
  run_date: string
  run_id: string
  status: PgMirrorParityKvStatus
  cursor: string | null
  segments_completed: number
  completed_cursors?: string[]
  rows_read_total: number
  tables_checked_total: number
  tables_vacuous_total?: number
  tables_skipped_total?: number
  tables_with_diff_total?: number
  diff_count_total: number
  reconcile_enqueued_total?: number
  diff_tables?: string[]
  diff_tables_truncated?: number
  vacuous_tables?: string[]
  vacuous_tables_truncated?: number
  unexpected_vacuous_tables?: string[]
  unexpected_vacuous_tables_truncated?: number
  expected_empty_tables?: string[]
  expected_empty_tables_truncated?: number
  vacuous_reason_counts?: Record<string, number>
  skipped_tables?: string[]
  skipped_tables_truncated?: number
  skipped_reason_counts?: Record<string, number>
  missing_tables?: string[]
  missing_tables_truncated?: number
  weekly_diff_direction?: PgMirrorWeeklyDiffDirection | null
  reload_pending?: PgMirrorReloadPendingSummary | null
  had_error?: boolean
  first_error_class?: string | null
  consecutive_429_no_progress?: number
  acceptance?: boolean
  error_class: string | null
  updated_at: string
}

/**
 * Canonical parity segment request payload sent from Worker to controller `/internal/pg-mirror/learning/parity`
 * (SPEC §12-2: owned by #748; consumed by #750 `pg_mirror.parity.run(payload)`).
 */
export interface PgMirrorParitySegmentPayload {
  trigger_id: string
  domain: 'learning'
  mode: PgMirrorParityMode
  run_date: string
  cursor: string | null
  time_budget_sec: number
  rows_read_so_far: number
  max_rows_read_total: number
  alert_dedup_scope: PgMirrorParityMode
}

export interface PgMirrorParityContinuationRequest {
  mode: PgMirrorParityMode
  runDate: string
  cursor: string
  runId: string
  rowsReadSoFar: number
  segmentIndex: number
  delaySeconds?: number
}

export interface KvLostDrainResult {
  scanned: number
  converted: number
  failed: number
  truncated: boolean
}

export interface PgMirrorTriggerOptions {
  nowSeconds?: number
  nowUtc?: string
  triggerId?: string
  maxKvLostKeys?: number
  maxBatch?: number
  timeoutMs?: number
  fetchImpl?: typeof fetch
  errorContextTags?: Record<string, string>
}

export interface PgMirrorParityOptions extends PgMirrorTriggerOptions {
  mode?: PgMirrorParityMode
  runDate?: string
  runId?: string
  cursor?: string | null
  segmentIndex?: number
  fromContinuation?: boolean
  resumeStopped?: boolean
  timeBudgetSec?: number
  maxRowsReadTotal?: number
  forceRestart?: boolean
  scheduleContinuation?: (next: PgMirrorParityContinuationRequest) => Promise<void>
}

export function resolvePgMirrorParityMaxRowsReadTotal(
  mode: PgMirrorParityMode,
  env?: Partial<Bindings>,
  override?: number,
): number {
  if (mode === 'weekly') {
    const rawEnv = typeof env?.PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ === 'string'
      ? Number.parseInt(env.PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ.trim(), 10)
      : Number.NaN
    const candidate = override !== undefined && Number.isFinite(override)
      ? Math.floor(override)
      : Number.isFinite(rawEnv) && rawEnv > 0
        ? rawEnv
        : PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ_TOTAL
    return Math.max(1, Math.min(candidate, PG_MIRROR_PARITY_WEEKLY_MAX_ROWS_READ_TOTAL))
  }
  const candidate = override !== undefined && Number.isFinite(override)
    ? Math.floor(override)
    : PG_MIRROR_PARITY_DAILY_MAX_ROWS_READ_TOTAL
  return Math.max(1, candidate)
}

export function pgMirrorParityStateKvKey(mode: PgMirrorParityMode, runDate: string): string {
  return `${PG_MIRROR_PARITY_STATE_KV_PREFIX}${mode}:${runDate}`
}

function formatUtcTimestamp(nowSeconds?: number): string {
  const ms = nowSeconds !== undefined ? Math.floor(nowSeconds) * 1000 : Date.now()
  return new Date(ms).toISOString().slice(0, 19).replace('T', ' ')
}

function formatTwDate(nowSeconds?: number): string {
  const ms = (nowSeconds !== undefined ? Math.floor(nowSeconds) * 1000 : Date.now()) + 8 * 3600_000
  return new Date(ms).toISOString().slice(0, 10)
}

function buildTriggerId(prefix: string): string {
  const entropy = crypto.randomUUID().replaceAll('-', '').slice(0, 16)
  return `${prefix}-${Date.now()}-${entropy}`
}

function safeToken(value: unknown, pattern: RegExp, fallback: string): string {
  if (typeof value !== 'string') return fallback
  const trimmed = value.trim()
  return pattern.test(trimmed) ? trimmed : fallback
}

function safeNonNegativeInt(value: unknown, fallback = 0): number {
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) && n >= 0 ? Math.floor(n) : fallback
}

function safeTableList(value: unknown, maxItems = 20): string[] {
  if (!Array.isArray(value)) return []
  const out: string[] = []
  for (const item of value) {
    if (typeof item === 'string' && SAFE_IDENT_RE.test(item.trim()) && !out.includes(item.trim())) {
      out.push(item.trim())
      if (out.length >= maxItems) break
    }
  }
  return out
}

function mergeTableNameList(
  existing: string[] | undefined,
  existingTruncated: number | undefined,
  nextRaw: unknown,
  nextExplicitTruncated?: unknown,
): { items: string[]; truncated: number } {
  const seen = new Set<string>()
  const merged: string[] = []
  const pushList = (list: unknown): void => {
    if (!Array.isArray(list)) return
    for (const entry of list) {
      if (typeof entry !== 'string') continue
      const name = entry.trim().toLowerCase()
      if (!SAFE_IDENT_RE.test(name) || seen.has(name)) continue
      seen.add(name)
      merged.push(name)
    }
  }
  pushList(existing)
  pushList(nextRaw)
  const capped = merged.slice(0, PG_MIRROR_PARITY_MAX_DIFF_TABLES)
  const dropped = Math.max(0, merged.length - capped.length)
  return {
    items: capped,
    truncated: safeNonNegativeInt(existingTruncated) + safeNonNegativeInt(nextExplicitTruncated) + dropped,
  }
}

function safeCursor(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const trimmed = value.trim()
  if (!trimmed || trimmed.length > SAFE_CURSOR_MAX_LEN) return null
  if (/[\r\n\0]/.test(trimmed)) return null
  return trimmed
}

function resolveControllerUrl(env: Pick<Bindings, 'ML_CONTROLLER_URL'>): string {
  const base = env.ML_CONTROLLER_URL?.trim().replace(/\/+$/, '')
  if (!base) {
    throw new Error('pg_mirror_controller_url_missing')
  }
  return base
}

function resolveHmacKey(env: Pick<Bindings, 'PG_MIRROR_HMAC_KEY'>): string {
  const key = env.PG_MIRROR_HMAC_KEY?.trim()
  if (!key) {
    throw new Error('pg_mirror_hmac_key_missing')
  }
  return key
}

function formatContextTags(tags?: Record<string, string>): string {
  if (!tags) return ''
  const parts: string[] = []
  for (const [k, v] of Object.entries(tags)) {
    if (SAFE_IDENT_RE.test(k) && SAFE_STATUS_RE.test(v)) {
      parts.push(`${k}=${v}`)
    }
  }
  return parts.length > 0 ? `${parts.join(' ')} ` : ''
}

/**
 * Resolve conservative `created_at` for a drained KV `pg_mirror:lost:<yyyymmdd>:<uuid>` marker (CR r1 F4-2).
 *
 * Priority:
 *   1. Explicit `lost_at` / `created_at` timestamp embedded in JSON value object (if S1-2 supplies one).
 *   2. Key date (`yyyymmdd`) minus 1 day at 00:00:00 UTC so a delayed drain never misses writes from the
 *      day of the D1/outbox failure (conservative lookback covers timezone skew across UTC/Asia-Taipei).
 *   3. Fallback to `fallbackUtc` only if the key lacks a valid `yyyymmdd` segment.
 */
function resolveKvLostCreatedAt(kvKey: string, rawValue: string | null, fallbackUtc: string): string {
  if (rawValue) {
    try {
      const parsed = JSON.parse(rawValue) as unknown
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        const candidate = (parsed as { lost_at?: unknown; created_at?: unknown }).lost_at
          ?? (parsed as { created_at?: unknown }).created_at
        if (typeof candidate === 'string' && candidate.trim().length >= 10) {
          const parsedMs = Date.parse(candidate.trim().replace(' ', 'T') + (candidate.includes('T') || candidate.endsWith('Z') ? '' : 'Z'))
          if (Number.isFinite(parsedMs)) {
            return new Date(parsedMs).toISOString().slice(0, 19).replace('T', ' ')
          }
        }
      }
    } catch {
      // Ignore non-JSON or array values and derive from key date below.
    }
  }
  const parsedKey = parsePgMirrorLostKvKey(kvKey)
  if (parsedKey) {
    const y = parsedKey.dateYyyymmdd.slice(0, 4)
    const m = parsedKey.dateYyyymmdd.slice(4, 6)
    const d = parsedKey.dateYyyymmdd.slice(6, 8)
    const dayStartMs = Date.parse(`${y}-${m}-${d}T00:00:00Z`)
    if (Number.isFinite(dayStartMs)) {
      return new Date(dayStartMs - 86_400_000).toISOString().slice(0, 19).replace('T', ' ')
    }
  }
  return fallbackUtc
}

/**
 * Convert KV `pg_mirror:lost:*` fallback markers into ops D1 `pg_mirror_outbox_v1`
 * rows (`kind='table_dirty'`, `error_class='kv_lost'`).
 *
 * At-least-once guarantee: each KV key is deleted ONLY AFTER its outbox row
 * succeeds in ops D1 (`INSERT OR IGNORE` makes retries idempotent).
 */
export async function drainKvLostMarkersToOutbox(
  env: Pick<Bindings, 'KV' | 'OPS_DB' | 'DB' | 'MULTI_D1_ACTIVE_DOMAINS' | 'MULTI_D1_STRICT'>,
  options: { nowUtc?: string; maxKeys?: number } = {},
): Promise<KvLostDrainResult> {
  const maxKeys = Math.max(1, Math.min(options.maxKeys ?? DEFAULT_MAX_KV_LOST_KEYS_PER_RUN, 2000))
  const fallbackUtc = options.nowUtc ?? formatUtcTimestamp()
  // SPEC §8.1 #6 / Card #1044 SA #1: pg_mirror_outbox_v1 stays on OPS D1 permanently,
  // even when `ops` routes to PostgreSQL (`pg_only`). Never route through PgD1Adapter.
  const opsDb = d1MirrorOutboxDatabase(env as Partial<Bindings>)
  if (!opsDb) {
    throw new Error('data_domain_binding_missing:ops')
  }

  let scanned = 0
  let converted = 0
  let failed = 0
  let truncated = false
  let cursor: string | undefined

  while (scanned < maxKeys) {
    const remaining = maxKeys - scanned
    const page = await env.KV.list({
      prefix: PG_MIRROR_LOST_KEY_PREFIX,
      limit: Math.min(remaining, 1000),
      ...(cursor ? { cursor } : {}),
    })
    const keys = page.keys ?? []
    for (const entry of keys) {
      if (scanned >= maxKeys) {
        truncated = true
        break
      }
      const kvKey = entry.name
      if (!kvKey.startsWith(PG_MIRROR_LOST_KEY_PREFIX)) continue
      scanned += 1
      try {
        const rawValue = await env.KV.get(kvKey)
        const tables = parsePgMirrorLostValue(rawValue)
        const tablesPayload = tables.length > 0 ? tables : ['__unknown_kv_lost__']
        const flushId = `kv_lost:${kvKey.slice(PG_MIRROR_LOST_KEY_PREFIX.length)}`.slice(0, 256)
        const markerCreatedAt = resolveKvLostCreatedAt(kvKey, rawValue, fallbackUtc)
        await opsDb.prepare(`
          INSERT OR IGNORE INTO pg_mirror_outbox_v1 (
            flush_id, domain, source, kind, tables_json, keys_json,
            entry_count, payload_parts, payload_mac, error_class,
            state, attempts, created_at
          ) VALUES (?, 'learning', 'worker', 'table_dirty', ?, NULL, ?, 0, NULL, 'kv_lost', 'pending', 0, ?)
        `).bind(
          flushId,
          JSON.stringify(tablesPayload),
          tablesPayload.length,
          markerCreatedAt,
        ).run()
        await env.KV.delete(kvKey)
        converted += 1
      } catch {
        // S-F: never log raw KV payload or D1 error text; keep KV key for retry.
        failed += 1
      }
    }
    if (page.list_complete || !('cursor' in page) || !page.cursor) {
      break
    }
    if (scanned >= maxKeys) {
      truncated = true
      break
    }
    cursor = page.cursor
  }

  return { scanned, converted, failed, truncated }
}

async function callSignedControllerMirrorEndpoint(
  env: Bindings,
  path: string,
  triggerId: string,
  payload: Record<string, unknown>,
  options: PgMirrorTriggerOptions,
): Promise<{ statusCode: number; ok: boolean; parsed: Record<string, unknown> | null }> {
  const tagsPrefix = formatContextTags(options.errorContextTags)
  let baseUrl: string
  let hmacKey: string
  try {
    baseUrl = resolveControllerUrl(env)
    hmacKey = resolveHmacKey(env)
  } catch (err) {
    const errClass = err instanceof Error ? safeToken(err.message, SAFE_ERROR_CLASS_RE, 'config_error') : 'config_error'
    throw new Error(`failed: ${path} ${tagsPrefix}trigger_id=${triggerId} error_class=${errClass}`)
  }

  const bodyText = JSON.stringify(payload)
  const headers = await buildPgMirrorRequestHeaders({
    key: hmacKey,
    flushId: triggerId,
    body: bodyText,
    ts: options.nowSeconds,
    extraHeaders: opsCorrelationHeaders(),
  })
  // S-A: never attach shared X-Controller-Token on pg-mirror endpoints.
  delete headers['X-Controller-Token']
  delete headers['x-controller-token']

  const fetchFn = options.fetchImpl ?? fetch
  const timeoutMs = options.timeoutMs ?? DEFAULT_CONTROLLER_TIMEOUT_MS
  let resp: Response
  try {
    resp = await fetchFn(`${baseUrl}${path}`, {
      method: 'POST',
      headers,
      body: bodyText,
      signal: timeoutMs > 0 ? AbortSignal.timeout(timeoutMs) : undefined,
    })
  } catch (err) {
    const errClass = err instanceof Error && err.name === 'TimeoutError' ? 'timeout' : 'network_error'
    // §11-3 / §12-3 (G2): Preserve mode=<daily|weekly> tag on timeout and network_error paths.
    throw new Error(`failed: ${path} ${tagsPrefix}trigger_id=${triggerId} error_class=${errClass}`)
  }

  // S-F: parse JSON strictly for allowlisted numeric/status fields; never include raw body text in logs/errors.
  let parsed: Record<string, unknown> | null = null
  try {
    const raw = await resp.json()
    if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
      parsed = raw as Record<string, unknown>
    }
  } catch {
    parsed = null
  }
  return { statusCode: resp.status, ok: resp.ok, parsed }
}

/**
 * Read `db:routing:v1:learning` fail-closed (SPEC §14-7).
 * - Absent key (`null`) or empty string -> `'d1_only'` (routing off).
 * - KV read exception or invalid JSON -> throws (caller MUST fail-closed and alert, never assume open).
 */
export async function readLearningRoutingMode(kv: KVNamespace | undefined): Promise<string> {
  if (!kv) {
    throw new Error('routing_kv_unconfigured')
  }
  const raw = await kv.get(PG_MIRROR_ROUTING_KV_KEY)
  if (raw === null) return PG_MIRROR_D1_ONLY_MODE
  const trimmed = raw.replace(/^\uFEFF/, '').trim()
  if (!trimmed) return PG_MIRROR_D1_ONLY_MODE
  let parsed: unknown
  try {
    parsed = JSON.parse(trimmed)
  } catch {
    throw new Error('routing_kv_invalid_json')
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('routing_kv_not_object')
  }
  const mode = typeof (parsed as Record<string, unknown>).mode === 'string'
    ? ((parsed as Record<string, unknown>).mode as string).trim()
    : ''
  if (!mode) return PG_MIRROR_D1_ONLY_MODE
  return safeToken(mode, SAFE_STATUS_RE, PG_MIRROR_D1_ONLY_MODE)
}

export async function runPgMirrorCatchupTask(
  env: Bindings,
  options: PgMirrorTriggerOptions = {},
): Promise<string> {
  const triggerId = options.triggerId ?? buildTriggerId('catchup')

  // SPEC §14-7: Read `db:routing:v1:learning` before draining KV lost markers or calling controller.
  let routingMode: string
  try {
    routingMode = await readLearningRoutingMode(env.KV)
  } catch {
    throw new Error(
      `failed: ${PG_MIRROR_CATCHUP_TASK} trigger_id=${triggerId} status=failed error_class=routing_kv_read_failed`,
    )
  }
  if (routingMode !== PG_MIRROR_DUAL_WRITE_MODE) {
    return (
      `${PG_MIRROR_CATCHUP_TASK} status=skipped_routing_off trigger_id=${triggerId} `
      + `routing_mode=${routingMode}`
    )
  }

  const kvDrain = await drainKvLostMarkersToOutbox(env, {
    nowUtc: options.nowUtc ?? formatUtcTimestamp(options.nowSeconds),
    maxKeys: options.maxKvLostKeys,
  })

  const { statusCode, ok, parsed } = await callSignedControllerMirrorEndpoint(
    env,
    PG_MIRROR_CATCHUP_PATH,
    triggerId,
    {
      trigger_id: triggerId,
      domain: 'learning',
      kv_lost_converted: kvDrain.converted,
      ...(options.maxBatch !== undefined ? { max_batch: options.maxBatch } : {}),
    },
    options,
  )

  const status = safeToken(parsed?.status, SAFE_STATUS_RE, ok ? 'ok' : 'error')
  const errorClass = safeToken(parsed?.error_class, SAFE_ERROR_CLASS_RE, ok ? 'none' : `http_${statusCode}`)
  const replayed = safeNonNegativeInt(parsed?.replayed)
  const reconciled = safeNonNegativeInt(parsed?.reconciled)
  const tableDirty = safeNonNegativeInt(parsed?.table_dirty_processed)
  const poisoned = safeNonNegativeInt(parsed?.poisoned)
  const rowsRead = safeNonNegativeInt(parsed?.rows_read)
  const pendingRemaining = safeNonNegativeInt(parsed?.pending_remaining)
  const tradingDeferred = parsed?.trading_hours_deferred === true ? 1 : 0
  const weekendTables = safeTableList(parsed?.weekend_reload_required_tables)
  const isolatedErrors = safeNonNegativeInt(parsed?.isolated_errors)

  if (
    ok
    && (status === 'skipped_locked' || status === 'skipped_reload_in_progress' || status === 'skipped_routing_off')
  ) {
    return (
      `${PG_MIRROR_CATCHUP_TASK} status=${status} trigger_id=${triggerId} `
      + `kv_lost_scanned=${kvDrain.scanned} kv_lost_converted=${kvDrain.converted} kv_lost_failed=${kvDrain.failed} `
      + `pending_remaining=${pendingRemaining}`
    )
  }

  // G8 (§12-5): `degraded`, `needs_weekend_reload`, and `isolated_errors` MUST throw to trigger alerts!
  const isDegraded = status === 'degraded' || weekendTables.length > 0 || isolatedErrors > 0
  if (!ok || status !== 'ok' || isDegraded) {
    const effectiveStatus = isDegraded && status === 'ok' ? 'degraded' : status
    const effectiveErrorClass = errorClass === 'none' && isDegraded
      ? (weekendTables.length > 0 ? 'needs_weekend_reload' : 'isolated_errors')
      : errorClass
    const tablesTag = weekendTables.length > 0 ? ` tables=${weekendTables.join(',')}` : ''
    throw new Error(
      `failed: ${PG_MIRROR_CATCHUP_TASK} trigger_id=${triggerId} http=${statusCode} status=${effectiveStatus} `
      + `error_class=${effectiveErrorClass} weekend_reload=${weekendTables.length} isolated=${isolatedErrors}${tablesTag} `
      + `kv_lost_converted=${kvDrain.converted} kv_lost_failed=${kvDrain.failed} `
      + `rows_read=${rowsRead} pending_remaining=${pendingRemaining}`,
    )
  }

  return (
    `${PG_MIRROR_CATCHUP_TASK} status=ok trigger_id=${triggerId} `
    + `kv_lost_scanned=${kvDrain.scanned} kv_lost_converted=${kvDrain.converted} kv_lost_failed=${kvDrain.failed} `
    + `replayed=${replayed} reconciled=${reconciled} table_dirty=${tableDirty} poisoned=${poisoned} `
    + `rows_read=${rowsRead} pending_remaining=${pendingRemaining} trading_deferred=${tradingDeferred}`
  )
}

export function resolvePgMirrorParityMode(rawMode?: string | null): PgMirrorParityMode {
  const normalized = (rawMode ?? 'daily').trim().toLowerCase()
  if (normalized === 'daily' || normalized === 'weekly') return normalized
  throw new Error(`failed: ${PG_MIRROR_PARITY_TASK} mode=invalid error_class=invalid_mode`)
}

function safeCompletedCursors(value: unknown): string[] {
  if (!Array.isArray(value)) return []
  const out: string[] = []
  for (const item of value) {
    if (typeof item === 'string') {
      const token = item === INITIAL_CURSOR_TOKEN ? INITIAL_CURSOR_TOKEN : safeCursor(item)
      if (token && !out.includes(token)) {
        out.push(token)
        if (out.length >= MAX_COMPLETED_CURSORS_STORED) break
      }
    }
  }
  return out
}

function appendCompletedCursor(existing: string[] | undefined, cursorToken: string): string[] {
  const out = existing ? [...existing] : []
  if (!out.includes(cursorToken)) out.push(cursorToken)
  return out.length > MAX_COMPLETED_CURSORS_STORED
    ? out.slice(out.length - MAX_COMPLETED_CURSORS_STORED)
    : out
}

async function readParityKvState(
  kv: KVNamespace | undefined,
  key: string,
): Promise<PgMirrorParityKvState | null> {
  if (!kv) return null
  // CR r4 F5: NEVER catch KV transport errors and return `null`! Returning `null` on a transient
  // KV failure resets prior `diff_count_total` to 0 and can falsely report `complete` / `ok`.
  const raw = await kv.get(key)
  if (raw === null) return null
  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    throw new Error('kv_state_corrupt')
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('kv_state_corrupt')
  }
  const obj = parsed as Record<string, unknown>
  if (obj.schema_version !== 'pg_mirror_parity_state_v1') {
    throw new Error('kv_state_corrupt')
  }
  return {
    schema_version: 'pg_mirror_parity_state_v1',
    mode: obj.mode === 'weekly' ? 'weekly' : 'daily',
    run_date: typeof obj.run_date === 'string' ? obj.run_date : '',
    run_id: typeof obj.run_id === 'string' ? obj.run_id : '',
    status: safeToken(obj.status, SAFE_STATUS_RE, 'running') as PgMirrorParityKvStatus,
    cursor: safeCursor(obj.cursor),
    segments_completed: safeNonNegativeInt(obj.segments_completed),
    completed_cursors: safeCompletedCursors(obj.completed_cursors),
    rows_read_total: safeNonNegativeInt(obj.rows_read_total),
    tables_checked_total: safeNonNegativeInt(obj.tables_checked_total),
    tables_vacuous_total: safeNonNegativeInt(obj.tables_vacuous_total),
    tables_skipped_total: safeNonNegativeInt(obj.tables_skipped_total),
    tables_with_diff_total: safeNonNegativeInt(obj.tables_with_diff_total),
    diff_count_total: safeNonNegativeInt(obj.diff_count_total),
    reconcile_enqueued_total: safeNonNegativeInt(obj.reconcile_enqueued_total),
    diff_tables: safeTableList(obj.diff_tables, PG_MIRROR_PARITY_MAX_DIFF_TABLES),
    diff_tables_truncated: safeNonNegativeInt(obj.diff_tables_truncated),
    vacuous_tables: safeTableList(obj.vacuous_tables, PG_MIRROR_PARITY_MAX_DIFF_TABLES),
    vacuous_tables_truncated: safeNonNegativeInt(obj.vacuous_tables_truncated),
    unexpected_vacuous_tables: safeTableList(obj.unexpected_vacuous_tables, PG_MIRROR_PARITY_MAX_DIFF_TABLES),
    unexpected_vacuous_tables_truncated: safeNonNegativeInt(obj.unexpected_vacuous_tables_truncated),
    expected_empty_tables: safeTableList(obj.expected_empty_tables, PG_MIRROR_PARITY_MAX_DIFF_TABLES),
    expected_empty_tables_truncated: safeNonNegativeInt(obj.expected_empty_tables_truncated),
    vacuous_reason_counts: sanitizeReasonCounts(obj.vacuous_reason_counts),
    skipped_tables: safeTableList(obj.skipped_tables, PG_MIRROR_PARITY_MAX_DIFF_TABLES),
    skipped_tables_truncated: safeNonNegativeInt(obj.skipped_tables_truncated),
    skipped_reason_counts: sanitizeReasonCounts(obj.skipped_reason_counts),
    missing_tables: safeTableList(obj.missing_tables, PG_MIRROR_PARITY_MAX_DIFF_TABLES),
    missing_tables_truncated: safeNonNegativeInt(obj.missing_tables_truncated),
    weekly_diff_direction: mergeWeeklyDiffDirection(null, obj.weekly_diff_direction),
    reload_pending: 'reload_pending' in obj ? sanitizeReloadPending(obj.reload_pending) : null,
    had_error: obj.had_error === true,
    first_error_class: typeof obj.first_error_class === 'string'
      ? safeToken(obj.first_error_class, SAFE_ERROR_CLASS_RE, 'error')
      : null,
    consecutive_429_no_progress: safeNonNegativeInt(obj.consecutive_429_no_progress),
    acceptance: typeof obj.acceptance === 'boolean' ? obj.acceptance : undefined,
    error_class: typeof obj.error_class === 'string' ? safeToken(obj.error_class, SAFE_ERROR_CLASS_RE, 'error') : null,
    updated_at: typeof obj.updated_at === 'string' ? obj.updated_at : '',
  }
}

async function writeParityKvState(
  kv: KVNamespace | undefined,
  key: string,
  state: PgMirrorParityKvState,
): Promise<void> {
  if (!kv) return
  await kv.put(key, JSON.stringify(state), { expirationTtl: PG_MIRROR_PARITY_STATE_TTL_SECONDS })
}

async function dispatchParityContinuation(
  env: Bindings,
  req: PgMirrorParityContinuationRequest,
  customScheduler?: (next: PgMirrorParityContinuationRequest) => Promise<void>,
): Promise<void> {
  if (customScheduler) {
    await customScheduler(req)
    return
  }
  if (env.UPDATE_QUEUE?.send) {
    const delaySeconds = Math.max(2, Math.min(Math.floor(req.delaySeconds ?? 2), 43_200))
    await (env.UPDATE_QUEUE as Queue<any>).send(
      {
        type: 'pg_mirror_parity_continuation',
        cursor: req.segmentIndex,
        cursorKey: req.cursor,
        triggerTime: req.runDate,
        runId: req.runId,
        parityMode: req.mode,
      },
      { delaySeconds },
    )
    return
  }
  throw new Error(
    `failed: ${PG_MIRROR_PARITY_TASK} mode=${req.mode} run_date=${req.runDate} error_class=continuation_dispatch_unconfigured`,
  )
}

/**
 * Run one bounded parity segment (SPEC §11-2, §11-3, §12-2, §12-3; CR r2 G2).
 *
 * - Scheduler `attemptDeadline` stays 300s; each segment runs with `time_budget_sec <= 240`
 *   and fetch timeout `time_budget_sec + 20s`.
 * - Resumes from KV `pg_mirror:parity:state:<mode>:<run_date>`; no-ops if already `complete`.
 * - Enforces cumulative 200,000 `rows_read` budget across all segments (`budget_exhausted`).
 * - Dispatches continuation task for the next segment whenever `next_cursor` is non-null.
 * - Includes `mode=<daily|weekly>` on EVERY thrown error (including timeout / network_error).
 */
export async function runPgMirrorParityTask(
  env: Bindings,
  options: PgMirrorParityOptions = {},
): Promise<string> {
  const mode = resolvePgMirrorParityMode(options.mode)
  const runDate = options.runDate ?? formatTwDate(options.nowSeconds)
  if (!/^\d{4}-\d{2}-\d{2}$/.test(runDate)) {
    throw new Error(`failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} error_class=invalid_run_date`)
  }
  const triggerId = options.triggerId ?? buildTriggerId(`parity-${mode}`)
  const nowMs = options.nowSeconds !== undefined ? Math.floor(options.nowSeconds) * 1000 : Date.now()
  const nowIso = formatUtcTimestamp(options.nowSeconds)
  const finishedAtIso = new Date(nowMs).toISOString()
  const timeBudgetSec = Math.max(
    10,
    Math.min(
      Math.floor(options.timeBudgetSec ?? PG_MIRROR_PARITY_DEFAULT_TIME_BUDGET_SEC),
      PG_MIRROR_PARITY_MAX_TIME_BUDGET_SEC,
    ),
  )
  const maxRowsReadTotal = resolvePgMirrorParityMaxRowsReadTotal(mode, env, options.maxRowsReadTotal)
  const fetchTimeoutMs = options.timeoutMs ?? (timeBudgetSec + PG_MIRROR_PARITY_FETCH_BUFFER_SEC) * 1000
  const kvKey = pgMirrorParityStateKvKey(mode, runDate)

  // SPEC §14-7: Read `db:routing:v1:learning` at the start of every parity invocation (fail-closed!).
  let routingMode: string
  try {
    routingMode = await readLearningRoutingMode(env.KV)
  } catch {
    await writePgMirrorParitySummary(env.KV, {
      mode,
      run_id: options.runId ?? triggerId,
      run_date: runDate,
      finished_at: finishedAtIso,
      nowMs,
      status: 'error',
      error_class: 'routing_kv_read_failed',
      tables_checked: 0,
      tables_skipped: 0,
      tables_with_diff: 0,
      diff_count: 0,
      reconcile_enqueued: 0,
      rows_read: 0,
      acceptance: false,
    })
    throw new Error(
      `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `status=failed error_class=routing_kv_read_failed`,
    )
  }
  if (routingMode !== PG_MIRROR_DUAL_WRITE_MODE) {
    const skipRunId = options.runId ?? triggerId
    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: skipRunId,
      status: 'skipped_routing_off',
      cursor: null,
      segments_completed: 0,
      completed_cursors: [],
      rows_read_total: 0,
      tables_checked_total: 0,
      tables_skipped_total: 0,
      tables_with_diff_total: 0,
      diff_count_total: 0,
      reconcile_enqueued_total: 0,
      diff_tables: [],
      diff_tables_truncated: 0,
      skipped_tables: [],
      skipped_tables_truncated: 0,
      missing_tables: [],
      missing_tables_truncated: 0,
      weekly_diff_direction: null,
      reload_pending: null,
      had_error: false,
      first_error_class: null,
      acceptance: false,
      error_class: null,
      updated_at: nowIso,
    })
    await writePgMirrorParitySummary(env.KV, {
      mode,
      run_id: skipRunId,
      run_date: runDate,
      finished_at: finishedAtIso,
      nowMs,
      status: 'skipped_routing_off',
      error_class: null,
      tables_checked: 0,
      tables_skipped: 0,
      tables_with_diff: 0,
      diff_count: 0,
      reconcile_enqueued: 0,
      rows_read: 0,
      reload_pending: null,
      acceptance: false,
    })
    return (
      `${PG_MIRROR_PARITY_TASK} status=skipped_routing_off mode=${mode} run_date=${runDate} `
      + `acceptance=false trigger_id=${triggerId} routing_mode=${routingMode}`
    )
  }

  // CR r4 F5: Fail-closed on KV state read failure (transient -> rethrows for Queue retry, NEVER zeros diffs!).
  let existing: PgMirrorParityKvState | null
  try {
    existing = options.forceRestart ? null : await readParityKvState(env.KV, kvKey)
  } catch (err) {
    const errCls = err instanceof Error && err.message === 'kv_state_corrupt'
      ? 'kv_state_corrupt'
      : 'kv_state_read_failed'
    throw new Error(
      `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `error_class=${errCls}`,
    )
  }

  // CR r4 F5: Continuation segments MUST find valid prior state matching their segment index.
  const isContinuationCall = options.fromContinuation === true
    || (options.segmentIndex !== undefined && Number.isFinite(options.segmentIndex) && Math.floor(options.segmentIndex) >= 2)
  if (isContinuationCall && !options.forceRestart) {
    if (existing === null) {
      throw new Error(
        `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
        + `error_class=continuation_state_missing`,
      )
    }
    if (
      options.segmentIndex !== undefined
      && Number.isFinite(options.segmentIndex)
      && Math.floor(options.segmentIndex) >= 2
      && existing.segments_completed < Math.floor(options.segmentIndex) - 1
    ) {
      throw new Error(
        `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
        + `error_class=continuation_state_behind segments=${existing.segments_completed} expected_min=${Math.floor(options.segmentIndex) - 1}`,
      )
    }
  }

  // SPEC Appendix 12/23 (CR r9 F1 & CR r10 F1): Terminal config errors stay no-op even on manual
  // admin triggers until config is fixed; single-table `layer_error` (non-retrying for automatic
  // Queue) allows manual admin rerun (`resumeStopped: true` without continuation/cursor) to restart
  // cleanly from scratch ONLY when no unexpected vacuous tables were recorded (`unexpected_vacuous_tables`
  // empty). Any prior same-day `diff` is enforced authoritatively by controller from `sv_mirror.parity_runs_v1`.
  const terminalConfigErrorClasses = new Set([
    'overrides_missing',
    'missing_tables',
    'zero_tables_checked',
  ])
  const isManualAdminTopLevelTrigger = options.resumeStopped === true
    && options.fromContinuation !== true
    && options.cursor === undefined
  const isCompletedLayerError = existing !== null
    && existing.status === 'error'
    && existing.cursor === null
    && existing.segments_completed > 0
    && existing.error_class !== 'd1_http_429_consecutive_limit_exceeded'
    && !terminalConfigErrorClasses.has(existing.error_class ?? '')
    && existing.unexpected_vacuous_tables.length === 0
    && existing.unexpected_vacuous_tables_truncated === 0
  if (isCompletedLayerError && isManualAdminTopLevelTrigger) {
    existing = null
  }

  const runId = options.runId ?? existing?.run_id ?? triggerId
  const startCursor = options.cursor !== undefined ? safeCursor(options.cursor) : (existing?.cursor ?? null)
  const cursorToken = startCursor ?? INITIAL_CURSOR_TOKEN
  const rowsReadSoFar = existing?.rows_read_total ?? 0
  const tablesCheckedSoFar = existing?.tables_checked_total ?? 0
  const tablesVacuousSoFar = existing?.tables_vacuous_total ?? 0
  const tablesSkippedSoFar = existing?.tables_skipped_total ?? 0
  const tablesWithDiffSoFar = existing?.tables_with_diff_total ?? 0
  const diffCountSoFar = existing?.diff_count_total ?? 0
  const reconcileEnqueuedSoFar = existing?.reconcile_enqueued_total ?? 0
  const diffTablesSoFar = existing?.diff_tables ?? []
  const diffTablesTruncatedSoFar = existing?.diff_tables_truncated ?? 0
  const vacuousTablesSoFar = existing?.vacuous_tables ?? []
  const vacuousTablesTruncatedSoFar = existing?.vacuous_tables_truncated ?? 0
  const unexpectedVacuousTablesSoFar = existing?.unexpected_vacuous_tables ?? []
  const unexpectedVacuousTablesTruncatedSoFar = existing?.unexpected_vacuous_tables_truncated ?? 0
  const expectedEmptyTablesSoFar = existing?.expected_empty_tables ?? []
  const expectedEmptyTablesTruncatedSoFar = existing?.expected_empty_tables_truncated ?? 0
  const vacuousReasonCountsSoFar = existing?.vacuous_reason_counts ?? {}
  const skippedTablesSoFar = existing?.skipped_tables ?? []
  const skippedTablesTruncatedSoFar = existing?.skipped_tables_truncated ?? 0
  const skippedReasonCountsSoFar = existing?.skipped_reason_counts ?? {}
  const missingTablesSoFar = existing?.missing_tables ?? []
  const missingTablesTruncatedSoFar = existing?.missing_tables_truncated ?? 0
  const weeklyDirSoFar = existing?.weekly_diff_direction ?? null
  const reloadPendingSoFar = existing?.reload_pending ?? null
  const priorAcceptance = existing?.acceptance !== false
  const segmentsCompleted = existing?.segments_completed ?? 0
  const priorCompletedCursors = existing?.completed_cursors ?? []
  const priorHadError = existing?.had_error === true
  const priorFirstErrorClass = existing?.first_error_class ?? null
  const isResumingAfter429Cap = options.resumeStopped === true
    && options.fromContinuation !== true
    && options.cursor === undefined
    && existing?.status === 'error'
    && existing?.error_class === 'd1_http_429_consecutive_limit_exceeded'
  const consecutive429SoFar = isResumingAfter429Cap ? 0 : (existing?.consecutive_429_no_progress ?? 0)

  // CR r4 F4: If the previous attempt completed this segment and persisted `continuation_dispatch_failed`,
  // retry ONLY the continuation enqueue for `existing.cursor` without re-calling controller or double-counting!
  if (
    existing
    && existing.status === 'error'
    && existing.error_class === 'continuation_dispatch_failed'
    && existing.cursor
  ) {
    try {
      await dispatchParityContinuation(
        env,
        {
          mode,
          runDate,
          cursor: existing.cursor,
          runId,
          rowsReadSoFar: existing.rows_read_total,
          segmentIndex: existing.segments_completed + 1,
        },
        options.scheduleContinuation,
      )
    } catch (err) {
      await writePgMirrorParitySummary(env.KV, {
        mode,
        run_id: runId,
        run_date: runDate,
        finished_at: finishedAtIso,
        nowMs,
        status: 'error',
        error_class: 'continuation_dispatch_failed',
        tables_checked: tablesCheckedSoFar,
        tables_vacuous: tablesVacuousSoFar,
        tables_skipped: tablesSkippedSoFar,
        tables_with_diff: tablesWithDiffSoFar,
        diff_count: diffCountSoFar,
        reconcile_enqueued: reconcileEnqueuedSoFar,
        rows_read: rowsReadSoFar,
        diff_tables: diffTablesSoFar,
        diff_tables_truncated: diffTablesTruncatedSoFar,
        vacuous_tables: vacuousTablesSoFar,
        vacuous_tables_truncated: vacuousTablesTruncatedSoFar,
        unexpected_vacuous_tables: unexpectedVacuousTablesSoFar,
        unexpected_vacuous_tables_truncated: unexpectedVacuousTablesTruncatedSoFar,
        expected_empty_tables: expectedEmptyTablesSoFar,
        expected_empty_tables_truncated: expectedEmptyTablesTruncatedSoFar,
        vacuous_reason_counts: vacuousReasonCountsSoFar,
        skipped_tables: skippedTablesSoFar,
        skipped_tables_truncated: skippedTablesTruncatedSoFar,
        skipped_reason_counts: skippedReasonCountsSoFar,
        missing_tables: missingTablesSoFar,
        missing_tables_truncated: missingTablesTruncatedSoFar,
        weekly_diff_direction: weeklyDirSoFar,
        reload_pending: reloadPendingSoFar,
        acceptance: false,
      })
      const msg = err instanceof Error ? err.message : String(err)
      if (/\bmode=(daily|weekly)\b/.test(msg)) throw err
      throw new Error(
        `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
        + `error_class=continuation_dispatch_failed`,
      )
    }
    await writeParityKvState(env.KV, kvKey, {
      ...existing,
      status: 'running',
      error_class: priorFirstErrorClass,
      updated_at: nowIso,
    })
    return (
      `${PG_MIRROR_PARITY_TASK} status=partial mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `segment=${existing.segments_completed} next_cursor=${existing.cursor} `
      + `tables_checked=${existing.tables_checked_total} diff_count=${existing.diff_count_total} `
      + `rows_read=${existing.rows_read_total} continuation=enqueued_retry`
    )
  }

  // SPEC §13-1 (CR r3 H1, CR r4 F3, CR r8 F2 + S2): Idempotency gate for terminal states and duplicate
  // (mode, run_date, cursor) deliveries. NEVER overwrites `pg_mirror:parity:v1:<mode>` on no-op!
  // - Segment 1 transient errors have `cursor === null` AND `segments_completed === 0`, so require
  //   `existing.segments_completed > 0` before treating `error + cursor === null` as terminal (F2).
  // - Consecutive-429 cap aborts behave like `stopped`: continuations no-op, while manual admin
  //   triggers (`resumeStopped: true` without continuation/cursor) may resume cleanly (S2).
  if (existing) {
    const isConsecutive429Stop = existing.status === 'error'
      && existing.error_class === 'd1_http_429_consecutive_limit_exceeded'
    const isTerminalAlwaysNoop = existing.status === 'complete'
      || existing.status === 'vacuous'
      || existing.status === 'diff'
      || existing.status === 'budget_exhausted'
      || (existing.status === 'error' && !isConsecutive429Stop && existing.cursor === null && existing.segments_completed > 0)
    const isStoppedNoop = (existing.status === 'stopped' || isConsecutive429Stop)
      && (!options.resumeStopped || options.fromContinuation === true || options.cursor !== undefined)
    const isCursorAlreadyRecorded = priorCompletedCursors.includes(cursorToken)
    const isSegmentAlreadyCompleted = options.segmentIndex !== undefined
      && Number.isFinite(options.segmentIndex)
      && options.segmentIndex > 0
      && existing.segments_completed >= Math.floor(options.segmentIndex)

    if (isTerminalAlwaysNoop || isStoppedNoop || isCursorAlreadyRecorded || isSegmentAlreadyCompleted) {
      const errTag = existing.error_class ? ` error_class=${existing.error_class}` : ''
      return (
        `${PG_MIRROR_PARITY_TASK} status=${existing.status} mode=${mode} run_date=${runDate} noop=1${errTag} `
        + `segments=${existing.segments_completed} tables_checked=${existing.tables_checked_total} `
        + `diff_count=${existing.diff_count_total} rows_read=${existing.rows_read_total}`
      )
    }
  }

  if (rowsReadSoFar >= maxRowsReadTotal) {
    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: runId,
      status: 'budget_exhausted',
      cursor: startCursor,
      segments_completed: segmentsCompleted,
      completed_cursors: priorCompletedCursors,
      rows_read_total: rowsReadSoFar,
      tables_checked_total: tablesCheckedSoFar,
      tables_vacuous_total: tablesVacuousSoFar,
      tables_skipped_total: tablesSkippedSoFar,
      tables_with_diff_total: tablesWithDiffSoFar,
      diff_count_total: diffCountSoFar,
      reconcile_enqueued_total: reconcileEnqueuedSoFar,
      diff_tables: diffTablesSoFar,
      diff_tables_truncated: diffTablesTruncatedSoFar,
      vacuous_tables: vacuousTablesSoFar,
      vacuous_tables_truncated: vacuousTablesTruncatedSoFar,
      unexpected_vacuous_tables: unexpectedVacuousTablesSoFar,
      unexpected_vacuous_tables_truncated: unexpectedVacuousTablesTruncatedSoFar,
      expected_empty_tables: expectedEmptyTablesSoFar,
      expected_empty_tables_truncated: expectedEmptyTablesTruncatedSoFar,
      vacuous_reason_counts: vacuousReasonCountsSoFar,
      skipped_tables: skippedTablesSoFar,
      skipped_tables_truncated: skippedTablesTruncatedSoFar,
      skipped_reason_counts: skippedReasonCountsSoFar,
      missing_tables: missingTablesSoFar,
      missing_tables_truncated: missingTablesTruncatedSoFar,
      weekly_diff_direction: weeklyDirSoFar,
      reload_pending: reloadPendingSoFar,
      had_error: priorHadError,
      first_error_class: priorFirstErrorClass,
      consecutive_429_no_progress: consecutive429SoFar,
      acceptance: false,
      error_class: 'budget_exhausted',
      updated_at: nowIso,
    })
    await writePgMirrorParitySummary(env.KV, {
      mode,
      run_id: runId,
      run_date: runDate,
      finished_at: finishedAtIso,
      nowMs,
      status: 'stopped',
      error_class: 'budget_exhausted',
      tables_checked: tablesCheckedSoFar,
      tables_vacuous: tablesVacuousSoFar,
      tables_skipped: tablesSkippedSoFar,
      tables_with_diff: tablesWithDiffSoFar,
      diff_count: diffCountSoFar,
      reconcile_enqueued: reconcileEnqueuedSoFar,
      rows_read: rowsReadSoFar,
      diff_tables: diffTablesSoFar,
      diff_tables_truncated: diffTablesTruncatedSoFar,
      vacuous_tables: vacuousTablesSoFar,
      vacuous_tables_truncated: vacuousTablesTruncatedSoFar,
      unexpected_vacuous_tables: unexpectedVacuousTablesSoFar,
      unexpected_vacuous_tables_truncated: unexpectedVacuousTablesTruncatedSoFar,
      expected_empty_tables: expectedEmptyTablesSoFar,
      expected_empty_tables_truncated: expectedEmptyTablesTruncatedSoFar,
      vacuous_reason_counts: vacuousReasonCountsSoFar,
      skipped_tables: skippedTablesSoFar,
      skipped_tables_truncated: skippedTablesTruncatedSoFar,
      skipped_reason_counts: skippedReasonCountsSoFar,
      missing_tables: missingTablesSoFar,
      missing_tables_truncated: missingTablesTruncatedSoFar,
      weekly_diff_direction: weeklyDirSoFar,
      reload_pending: reloadPendingSoFar,
      acceptance: false,
    })
    throw new PgMirrorParityTerminalError(
      `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `status=budget_exhausted error_class=budget_exhausted segments=${segmentsCompleted} `
      + `tables_checked=${tablesCheckedSoFar} diff_count=${diffCountSoFar} rows_read=${rowsReadSoFar}`,
      { parityStatus: 'budget_exhausted', errorClass: 'budget_exhausted', mode },
    )
  }

  const segmentPayload: PgMirrorParitySegmentPayload = {
    trigger_id: triggerId,
    domain: 'learning',
    mode,
    run_date: runDate,
    cursor: startCursor,
    time_budget_sec: timeBudgetSec,
    rows_read_so_far: rowsReadSoFar,
    max_rows_read_total: maxRowsReadTotal,
    alert_dedup_scope: mode,
  }

  let statusCode: number
  let ok: boolean
  let parsed: Record<string, unknown> | null
  try {
    const res = await callSignedControllerMirrorEndpoint(
      env,
      PG_MIRROR_PARITY_PATH,
      triggerId,
      segmentPayload as unknown as Record<string, unknown>,
      {
        ...options,
        timeoutMs: fetchTimeoutMs,
        errorContextTags: { mode },
      },
    )
    statusCode = res.statusCode
    ok = res.ok
    parsed = res.parsed
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err)
    const errClassMatch = /error_class=([a-z0-9_:-]+)/i.exec(msg)
    const errClass = errClassMatch ? errClassMatch[1] : 'network_error'
    // CR r8 F2: Transient transport/timeout failure MUST preserve accumulated `acceptance` and all
    // vacuous/429 state fields so a successful retry neither poisons acceptance nor forgets prior
    // unexpected vacuous tables; human-facing summary still records `acceptance: false`.
    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: runId,
      status: 'error',
      cursor: startCursor,
      segments_completed: segmentsCompleted,
      completed_cursors: priorCompletedCursors,
      rows_read_total: rowsReadSoFar,
      tables_checked_total: tablesCheckedSoFar,
      tables_vacuous_total: tablesVacuousSoFar,
      tables_skipped_total: tablesSkippedSoFar,
      tables_with_diff_total: tablesWithDiffSoFar,
      diff_count_total: diffCountSoFar,
      reconcile_enqueued_total: reconcileEnqueuedSoFar,
      diff_tables: diffTablesSoFar,
      diff_tables_truncated: diffTablesTruncatedSoFar,
      vacuous_tables: vacuousTablesSoFar,
      vacuous_tables_truncated: vacuousTablesTruncatedSoFar,
      unexpected_vacuous_tables: unexpectedVacuousTablesSoFar,
      unexpected_vacuous_tables_truncated: unexpectedVacuousTablesTruncatedSoFar,
      expected_empty_tables: expectedEmptyTablesSoFar,
      expected_empty_tables_truncated: expectedEmptyTablesTruncatedSoFar,
      vacuous_reason_counts: vacuousReasonCountsSoFar,
      skipped_tables: skippedTablesSoFar,
      skipped_tables_truncated: skippedTablesTruncatedSoFar,
      skipped_reason_counts: skippedReasonCountsSoFar,
      missing_tables: missingTablesSoFar,
      missing_tables_truncated: missingTablesTruncatedSoFar,
      weekly_diff_direction: weeklyDirSoFar,
      reload_pending: reloadPendingSoFar,
      had_error: priorHadError,
      first_error_class: priorFirstErrorClass,
      consecutive_429_no_progress: consecutive429SoFar,
      acceptance: priorAcceptance,
      error_class: errClass,
      updated_at: nowIso,
    })
    await writePgMirrorParitySummary(env.KV, {
      mode,
      run_id: runId,
      run_date: runDate,
      finished_at: finishedAtIso,
      nowMs,
      status: 'error',
      error_class: errClass,
      tables_checked: tablesCheckedSoFar,
      tables_vacuous: tablesVacuousSoFar,
      tables_skipped: tablesSkippedSoFar,
      tables_with_diff: tablesWithDiffSoFar,
      diff_count: diffCountSoFar,
      reconcile_enqueued: reconcileEnqueuedSoFar,
      rows_read: rowsReadSoFar,
      diff_tables: diffTablesSoFar,
      diff_tables_truncated: diffTablesTruncatedSoFar,
      vacuous_tables: vacuousTablesSoFar,
      vacuous_tables_truncated: vacuousTablesTruncatedSoFar,
      unexpected_vacuous_tables: unexpectedVacuousTablesSoFar,
      unexpected_vacuous_tables_truncated: unexpectedVacuousTablesTruncatedSoFar,
      expected_empty_tables: expectedEmptyTablesSoFar,
      expected_empty_tables_truncated: expectedEmptyTablesTruncatedSoFar,
      vacuous_reason_counts: vacuousReasonCountsSoFar,
      skipped_tables: skippedTablesSoFar,
      skipped_tables_truncated: skippedTablesTruncatedSoFar,
      skipped_reason_counts: skippedReasonCountsSoFar,
      missing_tables: missingTablesSoFar,
      missing_tables_truncated: missingTablesTruncatedSoFar,
      weekly_diff_direction: weeklyDirSoFar,
      reload_pending: reloadPendingSoFar,
      acceptance: false,
    })
    if (!/\bmode=(daily|weekly)\b/.test(msg)) {
      throw new Error(`failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} error_class=${errClass}`)
    }
    throw err
  }

  const segStatus = safeToken(parsed?.status, SAFE_STATUS_RE, ok ? 'complete' : 'error')
  const errorClass = safeToken(parsed?.error_class, SAFE_ERROR_CLASS_RE, ok ? 'none' : `http_${statusCode}`)
  const nextCursor = safeCursor(parsed?.next_cursor)
  const segRowsRead = safeNonNegativeInt(parsed?.rows_read)
  const segTablesChecked = safeNonNegativeInt(parsed?.tables_checked)
  const segTablesVacuous = safeNonNegativeInt(parsed?.tables_vacuous)
  const segTablesSkipped = safeNonNegativeInt(parsed?.tables_skipped)
  const segTablesWithDiff = safeNonNegativeInt(parsed?.tables_with_diff)
  const segDiffCount = safeNonNegativeInt(parsed?.diff_count)
  const segReconcileEnqueued = safeNonNegativeInt(parsed?.reconcile_enqueued)

  const rowsReadTotal = rowsReadSoFar + segRowsRead
  const tablesCheckedTotal = tablesCheckedSoFar + segTablesChecked
  const tablesVacuousTotal = tablesVacuousSoFar + segTablesVacuous
  const tablesSkippedTotal = tablesSkippedSoFar + segTablesSkipped
  const reconcileEnqueuedTotal = reconcileEnqueuedSoFar + segReconcileEnqueued
  const mergedDiffTables = mergeTableNameList(
    diffTablesSoFar,
    diffTablesTruncatedSoFar,
    parsed?.diff_tables,
    parsed?.diff_tables_truncated,
  )
  // CR r11 S2: When controller finalizes a segmented run and merges prior same-day diffs from
  // `sv_mirror.parity_runs_v1`, `parsed.diff_tables` overlaps with `diffTablesSoFar` and
  // `segDiffCount` is already the whole-day cumulative sum; avoid double-counting!
  const segDiffTableNames = safeTableList(parsed?.diff_tables, PG_MIRROR_PARITY_MAX_DIFF_TABLES)
  const hasOverlappingDiffTables = diffTablesSoFar.length > 0
    && segDiffTableNames.some((t) => diffTablesSoFar.includes(t))
  const mergedDiffTableTotal = mergedDiffTables.items.length + mergedDiffTables.truncated
  const tablesWithDiffTotal = mergedDiffTableTotal > 0
    ? Math.max(mergedDiffTableTotal, tablesWithDiffSoFar, segTablesWithDiff)
    : (tablesWithDiffSoFar + segTablesWithDiff)
  const diffCountTotal = hasOverlappingDiffTables
    ? Math.max(diffCountSoFar, segDiffCount)
    : (diffCountSoFar + segDiffCount)
  const mergedVacuousTables = mergeTableNameList(
    vacuousTablesSoFar,
    vacuousTablesTruncatedSoFar,
    parsed?.vacuous_tables,
    parsed?.vacuous_tables_truncated,
  )
  const mergedUnexpectedVacuousTables = mergeTableNameList(
    unexpectedVacuousTablesSoFar,
    unexpectedVacuousTablesTruncatedSoFar,
    parsed?.unexpected_vacuous_tables,
    parsed?.unexpected_vacuous_tables_truncated,
  )
  const mergedExpectedEmptyTables = mergeTableNameList(
    expectedEmptyTablesSoFar,
    expectedEmptyTablesTruncatedSoFar,
    parsed?.expected_empty_tables,
    parsed?.expected_empty_tables_truncated,
  )
  const mergedVacuousReasons = mergeReasonCounts(vacuousReasonCountsSoFar, parsed?.vacuous_reason_counts)
  const mergedSkippedTables = mergeTableNameList(
    skippedTablesSoFar,
    skippedTablesTruncatedSoFar,
    parsed?.skipped_tables,
    parsed?.skipped_tables_truncated,
  )
  const mergedSkippedReasons = mergeReasonCounts(skippedReasonCountsSoFar, parsed?.skipped_reason_counts)
  const mergedMissingTables = mergeTableNameList(
    missingTablesSoFar,
    missingTablesTruncatedSoFar,
    parsed?.missing_tables,
    parsed?.missing_tables_truncated,
  )
  const mergedWeeklyDir = mode === 'weekly'
    ? mergeWeeklyDiffDirection(weeklyDirSoFar, parsed?.weekly_diff_direction)
    : null
  const mergedReloadPending = mergeReloadPending(reloadPendingSoFar, parsed?.reload_pending)
  // CR r11 S3: First-table HTTP 429 (`status='rate_limited'`, `next_cursor=null`) is a resumable
  // pause, NOT a final failure — treat as partial so clean continuation can still achieve acceptance=true.
  const isPartialSegment = segStatus === 'partial'
    || segStatus === 'rate_limited'
    || errorClass === 'd1_http_429_rate_limited'
    || nextCursor !== null
  const hasMissingTables = mergedMissingTables.items.length > 0 || mergedMissingTables.truncated > 0
  const hasUnexpectedVacuous = mergedUnexpectedVacuousTables.items.length > 0
    || mergedUnexpectedVacuousTables.truncated > 0
  // CR r8 S1: When the final segment only contains expected-empty vacuous tables (`segStatus === 'vacuous'`),
  // controller sets segment-level `acceptance=false` because `tables_checked === 0` in that segment alone;
  // evaluate whole-day acceptance from accumulated `tablesCheckedTotal > 0` and `!hasUnexpectedVacuous`.
  const isFinalSegmentExpectedVacuousOnly = !isPartialSegment
    && segStatus === 'vacuous'
    && tablesCheckedTotal > 0
    && !hasUnexpectedVacuous
    && mergedReloadPending === null
    && !hasMissingTables
    && diffCountTotal === 0
    && !priorHadError
  const segAcceptance = (isPartialSegment || isFinalSegmentExpectedVacuousOnly)
    ? true
    : (parsed?.acceptance === false ? false : true)
  const acceptanceSoFar = priorAcceptance
    && segAcceptance
    && mergedReloadPending === null
    && !hasMissingTables
    && !hasUnexpectedVacuous
  const nextSegments = segmentsCompleted + 1
  const nextCompletedCursors = appendCompletedCursor(priorCompletedCursors, cursorToken)

  // SPEC §14-7: Controller may also return `skipped_routing_off` directly.
  if (ok && segStatus === 'skipped_routing_off') {
    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: runId,
      status: 'skipped_routing_off',
      cursor: null,
      segments_completed: segmentsCompleted,
      completed_cursors: priorCompletedCursors,
      rows_read_total: rowsReadTotal,
      tables_checked_total: tablesCheckedTotal,
      tables_skipped_total: tablesSkippedTotal,
      tables_with_diff_total: tablesWithDiffTotal,
      diff_count_total: diffCountTotal,
      reconcile_enqueued_total: reconcileEnqueuedTotal,
      diff_tables: mergedDiffTables.items,
      diff_tables_truncated: mergedDiffTables.truncated,
      skipped_tables: mergedSkippedTables.items,
      skipped_tables_truncated: mergedSkippedTables.truncated,
      missing_tables: mergedMissingTables.items,
      missing_tables_truncated: mergedMissingTables.truncated,
      weekly_diff_direction: mergedWeeklyDir,
      reload_pending: mergedReloadPending,
      had_error: priorHadError,
      first_error_class: priorFirstErrorClass,
      acceptance: false,
      error_class: null,
      updated_at: nowIso,
    })
    await writePgMirrorParitySummary(env.KV, {
      mode,
      run_id: runId,
      run_date: runDate,
      finished_at: finishedAtIso,
      nowMs,
      status: 'skipped_routing_off',
      error_class: null,
      tables_checked: tablesCheckedTotal,
      tables_skipped: tablesSkippedTotal,
      tables_with_diff: tablesWithDiffTotal,
      diff_count: diffCountTotal,
      reconcile_enqueued: reconcileEnqueuedTotal,
      rows_read: rowsReadTotal,
      diff_tables: mergedDiffTables.items,
      diff_tables_truncated: mergedDiffTables.truncated,
      skipped_tables: mergedSkippedTables.items,
      skipped_tables_truncated: mergedSkippedTables.truncated,
      missing_tables: mergedMissingTables.items,
      missing_tables_truncated: mergedMissingTables.truncated,
      weekly_diff_direction: mergedWeeklyDir,
      reload_pending: mergedReloadPending,
      acceptance: false,
    })
    return (
      `${PG_MIRROR_PARITY_TASK} status=skipped_routing_off mode=${mode} run_date=${runDate} `
      + `acceptance=false trigger_id=${triggerId}`
    )
  }

  // SPEC §15-7 (S3 / #750 F2): Cloudflare API HTTP 429 rate-limit is distinct from D1 DB overload (7429).
  // Preserve cursor and ALL accumulated summary/reload_pending fields, and schedule continuation after 5m (300s)
  // instead of terminating or restarting from scratch!
  if (errorClass === 'd1_http_429_rate_limited') {
    const resumeCursor = nextCursor ?? startCursor
    const rawRetryAfter = safeNonNegativeInt(
      parsed?.retry_after_sec ?? parsed?.retry_after_seconds,
      PG_MIRROR_PARITY_HTTP_429_DELAY_SECONDS,
    )
    const delaySeconds = Math.max(60, Math.min(rawRetryAfter || PG_MIRROR_PARITY_HTTP_429_DELAY_SECONDS, 600))
    const madeProgress = nextCursor !== null && nextCursor !== startCursor
    const updatedSegments = madeProgress ? nextSegments : segmentsCompleted
    const updatedCompletedCursors = madeProgress ? nextCompletedCursors : priorCompletedCursors
    const targetSegmentIndex = updatedSegments + 1
    const consecutive429 = madeProgress ? 0 : consecutive429SoFar + 1

    // CR r7 S2: Cap consecutive HTTP 429s with zero cursor progress at 12 (abort & alert instead of looping forever).
    if (consecutive429 >= PG_MIRROR_PARITY_MAX_CONSECUTIVE_429_NO_PROGRESS) {
      const limitErrClass = 'd1_http_429_consecutive_limit_exceeded'
      await writeParityKvState(env.KV, kvKey, {
        schema_version: 'pg_mirror_parity_state_v1',
        mode,
        run_date: runDate,
        run_id: runId,
        status: 'error',
        cursor: resumeCursor,
        segments_completed: updatedSegments,
        completed_cursors: updatedCompletedCursors,
        rows_read_total: rowsReadTotal,
        tables_checked_total: tablesCheckedTotal,
        tables_vacuous_total: tablesVacuousTotal,
        tables_skipped_total: tablesSkippedTotal,
        tables_with_diff_total: tablesWithDiffTotal,
        diff_count_total: diffCountTotal,
        reconcile_enqueued_total: reconcileEnqueuedTotal,
        diff_tables: mergedDiffTables.items,
        diff_tables_truncated: mergedDiffTables.truncated,
        vacuous_tables: mergedVacuousTables.items,
        vacuous_tables_truncated: mergedVacuousTables.truncated,
        unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
        unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
        expected_empty_tables: mergedExpectedEmptyTables.items,
        expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
        vacuous_reason_counts: mergedVacuousReasons,
        skipped_tables: mergedSkippedTables.items,
        skipped_tables_truncated: mergedSkippedTables.truncated,
        skipped_reason_counts: mergedSkippedReasons,
        missing_tables: mergedMissingTables.items,
        missing_tables_truncated: mergedMissingTables.truncated,
        weekly_diff_direction: mergedWeeklyDir,
        reload_pending: mergedReloadPending,
        had_error: priorHadError,
        first_error_class: priorFirstErrorClass,
        consecutive_429_no_progress: consecutive429,
        acceptance: acceptanceSoFar,
        error_class: limitErrClass,
        updated_at: nowIso,
      })
      await writePgMirrorParitySummary(env.KV, {
        mode,
        run_id: runId,
        run_date: runDate,
        finished_at: finishedAtIso,
        nowMs,
        status: 'error',
        error_class: limitErrClass,
        tables_checked: tablesCheckedTotal,
        tables_vacuous: tablesVacuousTotal,
        tables_skipped: tablesSkippedTotal,
        tables_with_diff: tablesWithDiffTotal,
        diff_count: diffCountTotal,
        reconcile_enqueued: reconcileEnqueuedTotal,
        rows_read: rowsReadTotal,
        diff_tables: mergedDiffTables.items,
        diff_tables_truncated: mergedDiffTables.truncated,
        vacuous_tables: mergedVacuousTables.items,
        vacuous_tables_truncated: mergedVacuousTables.truncated,
        unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
        unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
        expected_empty_tables: mergedExpectedEmptyTables.items,
        expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
        vacuous_reason_counts: mergedVacuousReasons,
        skipped_tables: mergedSkippedTables.items,
        skipped_tables_truncated: mergedSkippedTables.truncated,
        skipped_reason_counts: mergedSkippedReasons,
        missing_tables: mergedMissingTables.items,
        missing_tables_truncated: mergedMissingTables.truncated,
        weekly_diff_direction: mergedWeeklyDir,
        reload_pending: mergedReloadPending,
        acceptance: false,
      })
      throw new PgMirrorParityTerminalError(
        `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
        + `status=error error_class=${limitErrClass} consecutive_429=${consecutive429} `
        + `segments=${updatedSegments} tables_checked=${tablesCheckedTotal} diff_count=${diffCountTotal} rows_read=${rowsReadTotal}`,
        { parityStatus: 'error', errorClass: limitErrClass, mode },
      )
    }

    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: runId,
      status: 'running',
      cursor: resumeCursor,
      segments_completed: updatedSegments,
      completed_cursors: updatedCompletedCursors,
      rows_read_total: rowsReadTotal,
      tables_checked_total: tablesCheckedTotal,
      tables_vacuous_total: tablesVacuousTotal,
      tables_skipped_total: tablesSkippedTotal,
      tables_with_diff_total: tablesWithDiffTotal,
      diff_count_total: diffCountTotal,
      reconcile_enqueued_total: reconcileEnqueuedTotal,
      diff_tables: mergedDiffTables.items,
      diff_tables_truncated: mergedDiffTables.truncated,
      vacuous_tables: mergedVacuousTables.items,
      vacuous_tables_truncated: mergedVacuousTables.truncated,
      unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
      unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
      expected_empty_tables: mergedExpectedEmptyTables.items,
      expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
      vacuous_reason_counts: mergedVacuousReasons,
      skipped_tables: mergedSkippedTables.items,
      skipped_tables_truncated: mergedSkippedTables.truncated,
      skipped_reason_counts: mergedSkippedReasons,
      missing_tables: mergedMissingTables.items,
      missing_tables_truncated: mergedMissingTables.truncated,
      weekly_diff_direction: mergedWeeklyDir,
      reload_pending: mergedReloadPending,
      had_error: priorHadError,
      first_error_class: priorFirstErrorClass,
      consecutive_429_no_progress: consecutive429,
      acceptance: acceptanceSoFar,
      error_class: 'd1_http_429_rate_limited',
      updated_at: nowIso,
    })
    try {
      await dispatchParityContinuation(
        env,
        {
          mode,
          runDate,
          cursor: resumeCursor ?? '',
          runId,
          rowsReadSoFar: rowsReadTotal,
          segmentIndex: targetSegmentIndex,
          delaySeconds,
        },
        options.scheduleContinuation,
      )
    } catch (err) {
      await writeParityKvState(env.KV, kvKey, {
        schema_version: 'pg_mirror_parity_state_v1',
        mode,
        run_date: runDate,
        run_id: runId,
        status: 'error',
        cursor: resumeCursor,
        segments_completed: updatedSegments,
        completed_cursors: updatedCompletedCursors,
        rows_read_total: rowsReadTotal,
        tables_checked_total: tablesCheckedTotal,
        tables_vacuous_total: tablesVacuousTotal,
        tables_skipped_total: tablesSkippedTotal,
        tables_with_diff_total: tablesWithDiffTotal,
        diff_count_total: diffCountTotal,
        reconcile_enqueued_total: reconcileEnqueuedTotal,
        diff_tables: mergedDiffTables.items,
        diff_tables_truncated: mergedDiffTables.truncated,
        vacuous_tables: mergedVacuousTables.items,
        vacuous_tables_truncated: mergedVacuousTables.truncated,
        unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
        unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
        expected_empty_tables: mergedExpectedEmptyTables.items,
        expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
        vacuous_reason_counts: mergedVacuousReasons,
        skipped_tables: mergedSkippedTables.items,
        skipped_tables_truncated: mergedSkippedTables.truncated,
        skipped_reason_counts: mergedSkippedReasons,
        missing_tables: mergedMissingTables.items,
        missing_tables_truncated: mergedMissingTables.truncated,
        weekly_diff_direction: mergedWeeklyDir,
        reload_pending: mergedReloadPending,
        had_error: priorHadError,
        first_error_class: priorFirstErrorClass,
        consecutive_429_no_progress: consecutive429,
        acceptance: acceptanceSoFar,
        error_class: 'continuation_dispatch_failed',
        updated_at: nowIso,
      })
      await writePgMirrorParitySummary(env.KV, {
        mode,
        run_id: runId,
        run_date: runDate,
        finished_at: finishedAtIso,
        nowMs,
        status: 'error',
        error_class: 'continuation_dispatch_failed',
        tables_checked: tablesCheckedTotal,
        tables_vacuous: tablesVacuousTotal,
        tables_skipped: tablesSkippedTotal,
        tables_with_diff: tablesWithDiffTotal,
        diff_count: diffCountTotal,
        reconcile_enqueued: reconcileEnqueuedTotal,
        rows_read: rowsReadTotal,
        diff_tables: mergedDiffTables.items,
        diff_tables_truncated: mergedDiffTables.truncated,
        vacuous_tables: mergedVacuousTables.items,
        vacuous_tables_truncated: mergedVacuousTables.truncated,
        unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
        unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
        expected_empty_tables: mergedExpectedEmptyTables.items,
        expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
        vacuous_reason_counts: mergedVacuousReasons,
        skipped_tables: mergedSkippedTables.items,
        skipped_tables_truncated: mergedSkippedTables.truncated,
        skipped_reason_counts: mergedSkippedReasons,
        missing_tables: mergedMissingTables.items,
        missing_tables_truncated: mergedMissingTables.truncated,
        weekly_diff_direction: mergedWeeklyDir,
        reload_pending: mergedReloadPending,
        acceptance: false,
      })
      const msg = err instanceof Error ? err.message : String(err)
      if (/\bmode=(daily|weekly)\b/.test(msg)) throw err
      throw new Error(
        `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
        + `error_class=continuation_dispatch_failed`,
      )
    }
    return (
      `${PG_MIRROR_PARITY_TASK} status=partial mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `segment=${updatedSegments} next_cursor=${resumeCursor ?? 'start'} error_class=d1_http_429_rate_limited `
      + `tables_checked=${tablesCheckedTotal} tables_skipped=${tablesSkippedTotal} diff_count=${diffCountTotal} rows_read=${rowsReadTotal} `
      + `continuation=enqueued_429_backoff delay_sec=${delaySeconds}`
    )
  }

  // SPEC §13-1 (CR r3 H1): `stopped` (e.g. Saturday 11:00-13:00 TW maintenance window or D1 overload 7429)
  // preserves cursor for the next post-maintenance Scheduler trigger without causing 8x useless Queue retries.
  if (ok && segStatus === 'stopped') {
    const resumeCursor = nextCursor ?? startCursor
    const stoppedErrorClass = errorClass === 'none' ? 'stopped' : errorClass
    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: runId,
      status: 'stopped',
      cursor: resumeCursor,
      segments_completed: segmentsCompleted,
      completed_cursors: priorCompletedCursors,
      rows_read_total: rowsReadTotal,
      tables_checked_total: tablesCheckedTotal,
      tables_vacuous_total: tablesVacuousTotal,
      tables_skipped_total: tablesSkippedTotal,
      tables_with_diff_total: tablesWithDiffTotal,
      diff_count_total: diffCountTotal,
      reconcile_enqueued_total: reconcileEnqueuedTotal,
      diff_tables: mergedDiffTables.items,
      diff_tables_truncated: mergedDiffTables.truncated,
      vacuous_tables: mergedVacuousTables.items,
      vacuous_tables_truncated: mergedVacuousTables.truncated,
      unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
      unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
      expected_empty_tables: mergedExpectedEmptyTables.items,
      expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
      vacuous_reason_counts: mergedVacuousReasons,
      skipped_tables: mergedSkippedTables.items,
      skipped_tables_truncated: mergedSkippedTables.truncated,
      skipped_reason_counts: mergedSkippedReasons,
      missing_tables: mergedMissingTables.items,
      missing_tables_truncated: mergedMissingTables.truncated,
      weekly_diff_direction: mergedWeeklyDir,
      reload_pending: mergedReloadPending,
      had_error: priorHadError,
      first_error_class: priorFirstErrorClass,
      consecutive_429_no_progress: consecutive429SoFar,
      acceptance: acceptanceSoFar,
      error_class: stoppedErrorClass,
      updated_at: nowIso,
    })
    await writePgMirrorParitySummary(env.KV, {
      mode,
      run_id: runId,
      run_date: runDate,
      finished_at: finishedAtIso,
      nowMs,
      status: 'stopped',
      error_class: stoppedErrorClass,
      tables_checked: tablesCheckedTotal,
      tables_vacuous: tablesVacuousTotal,
      tables_skipped: tablesSkippedTotal,
      tables_with_diff: tablesWithDiffTotal,
      diff_count: diffCountTotal,
      reconcile_enqueued: reconcileEnqueuedTotal,
      rows_read: rowsReadTotal,
      diff_tables: mergedDiffTables.items,
      diff_tables_truncated: mergedDiffTables.truncated,
      vacuous_tables: mergedVacuousTables.items,
      vacuous_tables_truncated: mergedVacuousTables.truncated,
      unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
      unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
      expected_empty_tables: mergedExpectedEmptyTables.items,
      expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
      vacuous_reason_counts: mergedVacuousReasons,
      skipped_tables: mergedSkippedTables.items,
      skipped_tables_truncated: mergedSkippedTables.truncated,
      skipped_reason_counts: mergedSkippedReasons,
      missing_tables: mergedMissingTables.items,
      missing_tables_truncated: mergedMissingTables.truncated,
      weekly_diff_direction: mergedWeeklyDir,
      reload_pending: mergedReloadPending,
      acceptance: false,
    })
    throw new PgMirrorParityTerminalError(
      `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `http=${statusCode} status=stopped error_class=${stoppedErrorClass} segments=${segmentsCompleted} `
      + `tables_checked=${tablesCheckedTotal} diff_count=${diffCountTotal} rows_read=${rowsReadTotal}`,
      { parityStatus: 'stopped', errorClass: stoppedErrorClass, mode },
    )
  }

  const isBudgetExhausted = ok && (
    segStatus === 'budget_exhausted'
    || errorClass === 'budget_exhausted'
    || rowsReadTotal > maxRowsReadTotal
    || (rowsReadTotal >= maxRowsReadTotal && nextCursor !== null)
  )

  if (isBudgetExhausted) {
    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: runId,
      status: 'budget_exhausted',
      cursor: nextCursor ?? startCursor,
      segments_completed: nextSegments,
      completed_cursors: nextCompletedCursors,
      rows_read_total: rowsReadTotal,
      tables_checked_total: tablesCheckedTotal,
      tables_vacuous_total: tablesVacuousTotal,
      tables_skipped_total: tablesSkippedTotal,
      tables_with_diff_total: tablesWithDiffTotal,
      diff_count_total: diffCountTotal,
      reconcile_enqueued_total: reconcileEnqueuedTotal,
      diff_tables: mergedDiffTables.items,
      diff_tables_truncated: mergedDiffTables.truncated,
      vacuous_tables: mergedVacuousTables.items,
      vacuous_tables_truncated: mergedVacuousTables.truncated,
      unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
      unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
      expected_empty_tables: mergedExpectedEmptyTables.items,
      expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
      vacuous_reason_counts: mergedVacuousReasons,
      skipped_tables: mergedSkippedTables.items,
      skipped_tables_truncated: mergedSkippedTables.truncated,
      skipped_reason_counts: mergedSkippedReasons,
      missing_tables: mergedMissingTables.items,
      missing_tables_truncated: mergedMissingTables.truncated,
      weekly_diff_direction: mergedWeeklyDir,
      reload_pending: mergedReloadPending,
      had_error: priorHadError,
      first_error_class: priorFirstErrorClass,
      consecutive_429_no_progress: consecutive429SoFar,
      acceptance: false,
      error_class: 'budget_exhausted',
      updated_at: nowIso,
    })
    await writePgMirrorParitySummary(env.KV, {
      mode,
      run_id: runId,
      run_date: runDate,
      finished_at: finishedAtIso,
      nowMs,
      status: 'stopped',
      error_class: 'budget_exhausted',
      tables_checked: tablesCheckedTotal,
      tables_vacuous: tablesVacuousTotal,
      tables_skipped: tablesSkippedTotal,
      tables_with_diff: tablesWithDiffTotal,
      diff_count: diffCountTotal,
      reconcile_enqueued: reconcileEnqueuedTotal,
      rows_read: rowsReadTotal,
      diff_tables: mergedDiffTables.items,
      diff_tables_truncated: mergedDiffTables.truncated,
      vacuous_tables: mergedVacuousTables.items,
      vacuous_tables_truncated: mergedVacuousTables.truncated,
      unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
      unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
      expected_empty_tables: mergedExpectedEmptyTables.items,
      expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
      vacuous_reason_counts: mergedVacuousReasons,
      skipped_tables: mergedSkippedTables.items,
      skipped_tables_truncated: mergedSkippedTables.truncated,
      skipped_reason_counts: mergedSkippedReasons,
      missing_tables: mergedMissingTables.items,
      missing_tables_truncated: mergedMissingTables.truncated,
      weekly_diff_direction: mergedWeeklyDir,
      reload_pending: mergedReloadPending,
      acceptance: false,
    })
    throw new PgMirrorParityTerminalError(
      `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `http=${statusCode} status=budget_exhausted error_class=budget_exhausted segments=${nextSegments} `
      + `tables_checked=${tablesCheckedTotal} diff_count=${diffCountTotal} rows_read=${rowsReadTotal}`,
      { parityStatus: 'budget_exhausted', errorClass: 'budget_exhausted', mode },
    )
  }

  // Non-2xx HTTP responses: 5xx / 429 are transient (rethrow for Queue retry, preserve startCursor without advancing);
  // 4xx (except 429) are terminal config/auth errors (do NOT retry 8x).
  // CR r8 F2 & SPEC 12/23 Appendix #6 (CR r11 S4): Transient non-2xx preserves accumulated `acceptance`
  // AND merges any `unexpected_vacuous_tables` observed in this failed segment (e.g. `rows_read_unavailable`
  // HTTP 503 after an unexpected vacuous table) while discarding partial cursor/rows_read/tables_checked!
  if (!ok) {
    const isTerminal4xx = statusCode >= 400 && statusCode < 500 && statusCode !== 429
    const preservedAcceptance = isTerminal4xx ? false : (priorAcceptance && !hasUnexpectedVacuous)
    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: runId,
      status: 'error',
      cursor: startCursor,
      segments_completed: segmentsCompleted,
      completed_cursors: priorCompletedCursors,
      rows_read_total: rowsReadSoFar,
      tables_checked_total: tablesCheckedSoFar,
      tables_vacuous_total: tablesVacuousSoFar,
      tables_skipped_total: tablesSkippedSoFar,
      tables_with_diff_total: tablesWithDiffSoFar,
      diff_count_total: diffCountSoFar,
      reconcile_enqueued_total: reconcileEnqueuedSoFar,
      diff_tables: diffTablesSoFar,
      diff_tables_truncated: diffTablesTruncatedSoFar,
      vacuous_tables: vacuousTablesSoFar,
      vacuous_tables_truncated: vacuousTablesTruncatedSoFar,
      unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
      unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
      expected_empty_tables: expectedEmptyTablesSoFar,
      expected_empty_tables_truncated: expectedEmptyTablesTruncatedSoFar,
      vacuous_reason_counts: vacuousReasonCountsSoFar,
      skipped_tables: skippedTablesSoFar,
      skipped_tables_truncated: skippedTablesTruncatedSoFar,
      skipped_reason_counts: skippedReasonCountsSoFar,
      missing_tables: missingTablesSoFar,
      missing_tables_truncated: missingTablesTruncatedSoFar,
      weekly_diff_direction: weeklyDirSoFar,
      reload_pending: reloadPendingSoFar,
      had_error: priorHadError,
      first_error_class: priorFirstErrorClass,
      consecutive_429_no_progress: consecutive429SoFar,
      acceptance: preservedAcceptance,
      error_class: errorClass,
      updated_at: nowIso,
    })
    await writePgMirrorParitySummary(env.KV, {
      mode,
      run_id: runId,
      run_date: runDate,
      finished_at: finishedAtIso,
      nowMs,
      status: 'error',
      error_class: errorClass,
      tables_checked: tablesCheckedSoFar,
      tables_vacuous: tablesVacuousSoFar,
      tables_skipped: tablesSkippedSoFar,
      tables_with_diff: tablesWithDiffSoFar,
      diff_count: diffCountSoFar,
      reconcile_enqueued: reconcileEnqueuedSoFar,
      rows_read: rowsReadSoFar,
      diff_tables: diffTablesSoFar,
      diff_tables_truncated: diffTablesTruncatedSoFar,
      vacuous_tables: vacuousTablesSoFar,
      vacuous_tables_truncated: vacuousTablesTruncatedSoFar,
      unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
      unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
      expected_empty_tables: expectedEmptyTablesSoFar,
      expected_empty_tables_truncated: expectedEmptyTablesTruncatedSoFar,
      vacuous_reason_counts: vacuousReasonCountsSoFar,
      skipped_tables: skippedTablesSoFar,
      skipped_tables_truncated: skippedTablesTruncatedSoFar,
      skipped_reason_counts: skippedReasonCountsSoFar,
      missing_tables: missingTablesSoFar,
      missing_tables_truncated: missingTablesTruncatedSoFar,
      weekly_diff_direction: weeklyDirSoFar,
      reload_pending: reloadPendingSoFar,
      acceptance: false,
    })
    const errMsg = `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `http=${statusCode} status=${segStatus} error_class=${errorClass} segments=${segmentsCompleted} `
      + `tables_checked=${tablesCheckedSoFar} diff_count=${diffCountSoFar} rows_read=${rowsReadSoFar}`
    if (isTerminal4xx) {
      throw new PgMirrorParityTerminalError(errMsg, { parityStatus: 'error', errorClass, mode })
    }
    throw new Error(errMsg)
  }

  // CR r4 F3 & CR r6 F1: HTTP 200 with `status=error` (or unknown non-ok status) is deterministic per-segment error,
  // NEVER transient HTTP 5xx! `vacuous` is a clean non-crash outcome (never `ok`, never counts toward passing days).
  const allowedCleanStatuses = new Set(['ok', 'complete', 'partial', 'diff', 'vacuous'])
  const segHadError = !allowedCleanStatuses.has(segStatus)
  const hadErrorTotal = priorHadError || segHadError
  const effectiveErrorClass = priorFirstErrorClass
    ?? (segHadError ? (errorClass !== 'none' ? errorClass : segStatus) : null)

  if (segStatus === 'partial' || nextCursor !== null) {
    const continuationCursor = nextCursor ?? `segment:${nextSegments}`
    await writeParityKvState(env.KV, kvKey, {
      schema_version: 'pg_mirror_parity_state_v1',
      mode,
      run_date: runDate,
      run_id: runId,
      status: 'running',
      cursor: continuationCursor,
      segments_completed: nextSegments,
      completed_cursors: nextCompletedCursors,
      rows_read_total: rowsReadTotal,
      tables_checked_total: tablesCheckedTotal,
      tables_vacuous_total: tablesVacuousTotal,
      tables_skipped_total: tablesSkippedTotal,
      tables_with_diff_total: tablesWithDiffTotal,
      diff_count_total: diffCountTotal,
      reconcile_enqueued_total: reconcileEnqueuedTotal,
      diff_tables: mergedDiffTables.items,
      diff_tables_truncated: mergedDiffTables.truncated,
      vacuous_tables: mergedVacuousTables.items,
      vacuous_tables_truncated: mergedVacuousTables.truncated,
      unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
      unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
      expected_empty_tables: mergedExpectedEmptyTables.items,
      expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
      vacuous_reason_counts: mergedVacuousReasons,
      skipped_tables: mergedSkippedTables.items,
      skipped_tables_truncated: mergedSkippedTables.truncated,
      skipped_reason_counts: mergedSkippedReasons,
      missing_tables: mergedMissingTables.items,
      missing_tables_truncated: mergedMissingTables.truncated,
      weekly_diff_direction: mergedWeeklyDir,
      reload_pending: mergedReloadPending,
      had_error: hadErrorTotal,
      first_error_class: effectiveErrorClass,
      consecutive_429_no_progress: 0,
      acceptance: acceptanceSoFar,
      error_class: effectiveErrorClass,
      updated_at: nowIso,
    })
    try {
      await dispatchParityContinuation(
        env,
        {
          mode,
          runDate,
          cursor: continuationCursor,
          runId,
          rowsReadSoFar: rowsReadTotal,
          // 1-based target segment index of the continuation (segment 1 completed -> continuation runs segment 2).
          segmentIndex: nextSegments + 1,
        },
        options.scheduleContinuation,
      )
    } catch (err) {
      await writeParityKvState(env.KV, kvKey, {
        schema_version: 'pg_mirror_parity_state_v1',
        mode,
        run_date: runDate,
        run_id: runId,
        status: 'error',
        cursor: continuationCursor,
        segments_completed: nextSegments,
        completed_cursors: nextCompletedCursors,
        rows_read_total: rowsReadTotal,
        tables_checked_total: tablesCheckedTotal,
        tables_vacuous_total: tablesVacuousTotal,
        tables_skipped_total: tablesSkippedTotal,
        tables_with_diff_total: tablesWithDiffTotal,
        diff_count_total: diffCountTotal,
        reconcile_enqueued_total: reconcileEnqueuedTotal,
        diff_tables: mergedDiffTables.items,
        diff_tables_truncated: mergedDiffTables.truncated,
        vacuous_tables: mergedVacuousTables.items,
        vacuous_tables_truncated: mergedVacuousTables.truncated,
        unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
        unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
        expected_empty_tables: mergedExpectedEmptyTables.items,
        expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
        vacuous_reason_counts: mergedVacuousReasons,
        skipped_tables: mergedSkippedTables.items,
        skipped_tables_truncated: mergedSkippedTables.truncated,
        skipped_reason_counts: mergedSkippedReasons,
        missing_tables: mergedMissingTables.items,
        missing_tables_truncated: mergedMissingTables.truncated,
        weekly_diff_direction: mergedWeeklyDir,
        reload_pending: mergedReloadPending,
        had_error: hadErrorTotal,
        first_error_class: effectiveErrorClass,
        consecutive_429_no_progress: 0,
        acceptance: acceptanceSoFar,
        error_class: 'continuation_dispatch_failed',
        updated_at: nowIso,
      })
      await writePgMirrorParitySummary(env.KV, {
        mode,
        run_id: runId,
        run_date: runDate,
        finished_at: finishedAtIso,
        nowMs,
        status: 'error',
        error_class: 'continuation_dispatch_failed',
        tables_checked: tablesCheckedTotal,
        tables_vacuous: tablesVacuousTotal,
        tables_skipped: tablesSkippedTotal,
        tables_with_diff: tablesWithDiffTotal,
        diff_count: diffCountTotal,
        reconcile_enqueued: reconcileEnqueuedTotal,
        rows_read: rowsReadTotal,
        diff_tables: mergedDiffTables.items,
        diff_tables_truncated: mergedDiffTables.truncated,
        vacuous_tables: mergedVacuousTables.items,
        vacuous_tables_truncated: mergedVacuousTables.truncated,
        unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
        unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
        expected_empty_tables: mergedExpectedEmptyTables.items,
        expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
        vacuous_reason_counts: mergedVacuousReasons,
        skipped_tables: mergedSkippedTables.items,
        skipped_tables_truncated: mergedSkippedTables.truncated,
        skipped_reason_counts: mergedSkippedReasons,
        missing_tables: mergedMissingTables.items,
        missing_tables_truncated: mergedMissingTables.truncated,
        weekly_diff_direction: mergedWeeklyDir,
        reload_pending: mergedReloadPending,
        acceptance: false,
      })
      const msg = err instanceof Error ? err.message : String(err)
      if (/\bmode=(daily|weekly)\b/.test(msg)) throw err
      throw new Error(
        `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
        + `error_class=continuation_dispatch_failed`,
      )
    }
    const errTag = hadErrorTotal ? ` had_error=1 error_class=${effectiveErrorClass ?? 'segment_error'}` : ''
    return (
      `${PG_MIRROR_PARITY_TASK} status=partial mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `segment=${nextSegments} next_cursor=${continuationCursor}${errTag} `
      + `tables_checked=${tablesCheckedTotal} diff_count=${diffCountTotal} rows_read=${rowsReadTotal} continuation=enqueued`
    )
  }

  // CR r4 F3 & CR r6 F1 & CR r8 S1: 0 tables checked or missing expected tables MUST NEVER finalize
  // as `complete` / `ok`. Determine whole-day vacuous outcome from accumulated `tablesCheckedTotal`
  // and `hasUnexpectedVacuous` (not a single trailing segment that happened to contain only empty tables).
  const isAllVacuous = tablesCheckedTotal === 0 && tablesVacuousTotal > 0
  const isZeroTablesChecked = tablesCheckedTotal === 0 && tablesVacuousTotal === 0
  const isVacuousOutcome = !hadErrorTotal
    && !hasMissingTables
    && diffCountTotal === 0
    && segStatus !== 'diff'
    && (isAllVacuous || hasUnexpectedVacuous)
  const finalStatus: PgMirrorParityKvStatus = hadErrorTotal
    ? 'error'
    : (hasMissingTables || isZeroTablesChecked
      ? 'error'
      : (diffCountTotal > 0 || segStatus === 'diff'
        ? 'diff'
        : (isVacuousOutcome ? 'vacuous' : 'complete')))
  const finalErrorClass = finalStatus === 'error'
    ? (effectiveErrorClass ?? (hasMissingTables ? 'missing_tables' : (isZeroTablesChecked ? 'zero_tables_checked' : 'segment_error')))
    : (finalStatus === 'diff'
      ? 'parity_diff_detected'
      : (finalStatus === 'vacuous' ? 'vacuous_window' : null))
  // CR r4 F3 & F4 (SPEC §14-5) & CR r6 F1: fail-closed acceptance across all segments.
  const finalAcceptance = finalStatus === 'complete'
    && diffCountTotal === 0
    && tablesCheckedTotal > 0
    && !hasUnexpectedVacuous
    && !hasMissingTables
    && mergedReloadPending === null
    && acceptanceSoFar

  await writeParityKvState(env.KV, kvKey, {
    schema_version: 'pg_mirror_parity_state_v1',
    mode,
    run_date: runDate,
    run_id: runId,
    status: finalStatus,
    cursor: null,
    segments_completed: nextSegments,
    completed_cursors: nextCompletedCursors,
    rows_read_total: rowsReadTotal,
    tables_checked_total: tablesCheckedTotal,
    tables_vacuous_total: tablesVacuousTotal,
    tables_skipped_total: tablesSkippedTotal,
    tables_with_diff_total: tablesWithDiffTotal,
    diff_count_total: diffCountTotal,
    reconcile_enqueued_total: reconcileEnqueuedTotal,
    diff_tables: mergedDiffTables.items,
    diff_tables_truncated: mergedDiffTables.truncated,
    vacuous_tables: mergedVacuousTables.items,
    vacuous_tables_truncated: mergedVacuousTables.truncated,
    unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
    unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
    expected_empty_tables: mergedExpectedEmptyTables.items,
    expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
    vacuous_reason_counts: mergedVacuousReasons,
    skipped_tables: mergedSkippedTables.items,
    skipped_tables_truncated: mergedSkippedTables.truncated,
    skipped_reason_counts: mergedSkippedReasons,
    missing_tables: mergedMissingTables.items,
    missing_tables_truncated: mergedMissingTables.truncated,
    weekly_diff_direction: mergedWeeklyDir,
    reload_pending: mergedReloadPending,
    had_error: hadErrorTotal,
    first_error_class: effectiveErrorClass,
    acceptance: finalAcceptance,
    error_class: finalErrorClass,
    updated_at: nowIso,
  })

  await writePgMirrorParitySummary(env.KV, {
    mode,
    run_id: runId,
    run_date: runDate,
    finished_at: finishedAtIso,
    nowMs,
    status: finalStatus === 'complete' ? 'ok' : finalStatus,
    error_class: finalErrorClass,
    tables_checked: tablesCheckedTotal,
    tables_vacuous: tablesVacuousTotal,
    tables_skipped: tablesSkippedTotal,
    tables_with_diff: tablesWithDiffTotal,
    diff_count: diffCountTotal,
    reconcile_enqueued: reconcileEnqueuedTotal,
    rows_read: rowsReadTotal,
    diff_tables: mergedDiffTables.items,
    diff_tables_truncated: mergedDiffTables.truncated,
    vacuous_tables: mergedVacuousTables.items,
    vacuous_tables_truncated: mergedVacuousTables.truncated,
    unexpected_vacuous_tables: mergedUnexpectedVacuousTables.items,
    unexpected_vacuous_tables_truncated: mergedUnexpectedVacuousTables.truncated,
    expected_empty_tables: mergedExpectedEmptyTables.items,
    expected_empty_tables_truncated: mergedExpectedEmptyTables.truncated,
    vacuous_reason_counts: mergedVacuousReasons,
    skipped_tables: mergedSkippedTables.items,
    skipped_tables_truncated: mergedSkippedTables.truncated,
    skipped_reason_counts: mergedSkippedReasons,
    missing_tables: mergedMissingTables.items,
    missing_tables_truncated: mergedMissingTables.truncated,
    weekly_diff_direction: mergedWeeklyDir,
    reload_pending: mergedReloadPending,
    acceptance: finalAcceptance,
  })

  if (finalStatus === 'error') {
    throw new PgMirrorParityTerminalError(
      `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `http=${statusCode} status=error error_class=${finalErrorClass} segments=${nextSegments} `
      + `tables_checked=${tablesCheckedTotal} diff_count=${diffCountTotal} rows_read=${rowsReadTotal}`,
      { parityStatus: 'error', errorClass: finalErrorClass ?? 'segment_error', mode },
    )
  }

  if (finalStatus === 'diff') {
    throw new PgMirrorParityTerminalError(
      `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `status=diff error_class=parity_diff_detected segments=${nextSegments} `
      + `tables_checked=${tablesCheckedTotal} diff_count=${diffCountTotal} rows_read=${rowsReadTotal}`,
      { parityStatus: 'diff', errorClass: 'parity_diff_detected', mode },
    )
  }

  if (finalStatus === 'vacuous') {
    return (
      `${PG_MIRROR_PARITY_TASK} status=vacuous mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
      + `acceptance=false segments=${nextSegments} tables_checked=${tablesCheckedTotal} `
      + `tables_vacuous=${tablesVacuousTotal} unexpected_vacuous=${mergedUnexpectedVacuousTables.items.length + mergedUnexpectedVacuousTables.truncated} `
      + `diff_count=0 rows_read=${rowsReadTotal} tables_skipped=${tablesSkippedTotal}`
    )
  }

  return (
    `${PG_MIRROR_PARITY_TASK} status=complete mode=${mode} run_date=${runDate} trigger_id=${triggerId} `
    + `acceptance=${finalAcceptance} segments=${nextSegments} tables_checked=${tablesCheckedTotal} `
    + `diff_count=0 rows_read=${rowsReadTotal} tables_skipped=${tablesSkippedTotal} tables_vacuous=${tablesVacuousTotal}`
  )
}

// Card #956 (P3 ops 956-b2): Additive PG-native SQL constants (D1 runtime untouched).
export const PG_MIRROR_TRIGGER_TASKS_PG_SQL = {
  insertKvLostOutboxRow: {
    statementKey: 'ops:write:efb7f02e9a89ed62',
    pgSql: `INSERT INTO ops.pg_mirror_outbox_v1 (
  flush_id, domain, source, kind, tables_json, keys_json,
  entry_count, payload_parts, payload_mac, error_class,
  state, attempts, created_at
) VALUES ($1, 'learning', 'worker', 'table_dirty', $2, NULL, $3, 0, NULL, 'kv_lost', 'pending', 0, $4)
ON CONFLICT (flush_id) DO NOTHING`,
  },
} as const
