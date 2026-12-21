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
 *   (`kind='table_dirty'`, `error_class='kv_lost'`) via `databaseForDataDomain(env, 'ops')`
 *   BEFORE deleting each KV marker and calling controller `/internal/pg-mirror/learning/catchup`.
 * - SECURITY_REVIEW S-F: NEVER log or propagate raw HTTP response bodies, SQL text, parameters,
 *   DSN strings, or HMAC secrets. Only counts, table names, trigger/flush ids, and error_class.
 */

import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { opsCorrelationHeaders } from './opsRuntimeScope'
import {
  buildPgMirrorRequestHeaders,
  parsePgMirrorLostKvKey,
  parsePgMirrorLostValue,
  PG_MIRROR_LOST_KEY_PREFIX,
} from './pgMirrorSign'

export const PG_MIRROR_CATCHUP_TASK = 'pg-mirror-catchup'
export const PG_MIRROR_PARITY_TASK = 'pg-mirror-parity'
const PG_MIRROR_CATCHUP_PATH = '/internal/pg-mirror/learning/catchup'
const PG_MIRROR_PARITY_PATH = '/internal/pg-mirror/learning/parity'
const DEFAULT_MAX_KV_LOST_KEYS_PER_RUN = 500
const DEFAULT_CONTROLLER_TIMEOUT_MS = 90_000
const SAFE_ERROR_CLASS_RE = /^[a-z0-9_:-]{1,64}$/i
const SAFE_STATUS_RE = /^[a-z0-9_:-]{1,32}$/i

export type PgMirrorParityMode = 'daily' | 'weekly'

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
}

export interface PgMirrorParityOptions extends PgMirrorTriggerOptions {
  mode?: PgMirrorParityMode
  runDate?: string
}

function formatUtcTimestamp(nowSeconds?: number): string {
  const ms = nowSeconds !== undefined ? Math.floor(nowSeconds) * 1000 : Date.now()
  return new Date(ms).toISOString().slice(0, 19).replace('T', ' ')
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
  const opsDb = databaseForDataDomain(env as Bindings, 'ops')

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
  const baseUrl = resolveControllerUrl(env)
  const hmacKey = resolveHmacKey(env)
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
    throw new Error(`failed: ${path} trigger_id=${triggerId} error_class=${errClass}`)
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

export async function runPgMirrorCatchupTask(
  env: Bindings,
  options: PgMirrorTriggerOptions = {},
): Promise<string> {
  const triggerId = options.triggerId ?? buildTriggerId('catchup')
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

  if (!ok || status !== 'ok') {
    throw new Error(
      `failed: ${PG_MIRROR_CATCHUP_TASK} trigger_id=${triggerId} http=${statusCode} status=${status} `
      + `error_class=${errorClass} kv_lost_converted=${kvDrain.converted} kv_lost_failed=${kvDrain.failed} `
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
  throw new Error(`failed: ${PG_MIRROR_PARITY_TASK} error_class=invalid_mode`)
}

export async function runPgMirrorParityTask(
  env: Bindings,
  options: PgMirrorParityOptions = {},
): Promise<string> {
  const mode = resolvePgMirrorParityMode(options.mode)
  if (options.runDate && !/^\d{4}-\d{2}-\d{2}$/.test(options.runDate)) {
    throw new Error(`failed: ${PG_MIRROR_PARITY_TASK} error_class=invalid_run_date`)
  }
  const triggerId = options.triggerId ?? buildTriggerId(`parity-${mode}`)

  const { statusCode, ok, parsed } = await callSignedControllerMirrorEndpoint(
    env,
    PG_MIRROR_PARITY_PATH,
    triggerId,
    {
      trigger_id: triggerId,
      domain: 'learning',
      mode,
      ...(options.runDate ? { run_date: options.runDate } : {}),
    },
    options,
  )

  const status = safeToken(parsed?.status, SAFE_STATUS_RE, ok ? 'ok' : 'error')
  const errorClass = safeToken(parsed?.error_class, SAFE_ERROR_CLASS_RE, ok ? 'none' : `http_${statusCode}`)
  const tablesChecked = safeNonNegativeInt(parsed?.tables_checked)
  const diffCount = safeNonNegativeInt(parsed?.diff_count)
  const rowsRead = safeNonNegativeInt(parsed?.rows_read)

  if (!ok || status !== 'ok') {
    throw new Error(
      `failed: ${PG_MIRROR_PARITY_TASK} mode=${mode} trigger_id=${triggerId} http=${statusCode} `
      + `status=${status} error_class=${errorClass} tables_checked=${tablesChecked} diff_count=${diffCount} rows_read=${rowsRead}`,
    )
  }

  return (
    `${PG_MIRROR_PARITY_TASK} status=ok mode=${mode} trigger_id=${triggerId} `
    + `tables_checked=${tablesChecked} diff_count=${diffCount} rows_read=${rowsRead}`
  )
}
