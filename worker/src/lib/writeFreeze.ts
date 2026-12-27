/**
 * Card #1019 (SPEC §8.2 #1–#3): Maintenance write-freeze gate (`db:maintenance:write_freeze`).
 *
 * Contract (aligned with PR #981 `scripts/cloudsql/p5_freeze_writes.py`):
 * - KV key: `db:maintenance:write_freeze`
 * - Value set by P5 freeze tool: `{"frozen": true, "at": "<iso>"}` / `{"frozen": false, "at": "<iso>"}`
 *   (also accepts scalar `"true"` / `"1"` / `"on"` / `"yes"` and `"false"` / `"0"` / `"off"` / `"no"`).
 * - Caching: per-isolate `WeakMap<KVNamespace, ...>` short-TTL cache (15 s) so we do NOT hit KV on
 *   every SQL statement or request, while converging well within the 120 s P5 propagation window.
 * - Fail-open on KV read failure or malformed value: treat as NOT frozen (`frozen: false`) and emit
 *   a structured warning/alert so routine KV jitter never halts production trading.
 * - Hardcoded allowlist: read-only methods (`GET`/`HEAD`/`OPTIONS`), health/status endpoints, and
 *   the explicit authenticated unfreeze endpoint (`POST /api/admin/maintenance/write-freeze/unfreeze`).
 */

import type { MiddlewareHandler } from 'hono'
import type { Bindings, Variables } from '../types'
import { WORKER_RUNTIME_VERSION, type WorkerVersionMetadata } from './runtimeVersion'

export const WRITE_FREEZE_KV_KEY = 'db:maintenance:write_freeze'
export const WRITE_FREEZE_CACHE_TTL_MS = 15_000
export const WRITE_FREEZE_ERROR_CACHE_TTL_MS = 5_000
export const WRITE_FREEZE_ERROR_CODE = 'maintenance_write_freeze'
export const WRITE_FREEZE_MESSAGE = '維護中：系統停寫旗標啟用'

export const WRITE_FREEZE_ALLOWLIST_METHODS: ReadonlySet<string> = new Set([
  'GET',
  'HEAD',
  'OPTIONS',
])

export type WriteFreezeAllowlistCategory = 'unfreeze' | 'read_only' | 'health_status'

export interface WriteFreezeAllowlistEntry {
  method: string
  path: string
  category: WriteFreezeAllowlistCategory
  reason: string
}

/**
 * Hardcoded write-freeze allowlist (Card #1019 #5).
 * Only unfreeze, read-only, and health/status entries are permitted here;
 * CI ratchet fails RED if any unguarded non-allowlisted write entrypoint exists.
 */
export const WORKER_WRITE_FREEZE_ALLOWLIST: readonly WriteFreezeAllowlistEntry[] = Object.freeze([
  {
    method: 'POST',
    path: '/api/admin/maintenance/write-freeze/unfreeze',
    category: 'unfreeze',
    reason: 'Authenticated maintenance unfreeze route must remain reachable while write freeze is active.',
  },
  {
    method: 'GET',
    path: '/api/health',
    category: 'health_status',
    reason: 'Public read-only Worker health endpoint.',
  },
  {
    method: 'GET',
    path: '/api/admin/trigger-health',
    category: 'health_status',
    reason: 'Authenticated read-only Worker status endpoint reporting live write_freeze state and version.',
  },
])

const ALLOWLIST_MUTATING_KEYS = new Set(
  WORKER_WRITE_FREEZE_ALLOWLIST
    .filter((entry) => !WRITE_FREEZE_ALLOWLIST_METHODS.has(entry.method.toUpperCase()))
    .map((entry) => `${entry.method.toUpperCase()} ${normalizePath(entry.path)}`),
)

export interface WriteFreezeState {
  key: string
  frozen: boolean
  rawValue: string | null
  rawState: string
  checkedAtUtc: string
  cacheHit: boolean
  kvError: string | null
}

export interface WriteFreezeStatusReport extends WriteFreezeState {
  serviceVersion: string
  gitSha: string
  versionId: string
}

export interface WriteFreezeCheckOptions {
  bypassCache?: boolean
  nowMs?: () => number
  logger?: Pick<Console, 'warn'>
}

export type WriteFreezeEnv = {
  KV?: Pick<KVNamespace, 'get' | 'put'>
  CF_VERSION_METADATA?: WorkerVersionMetadata
}

type CacheEntry = {
  expiresAtMs: number
  state: Omit<WriteFreezeState, 'cacheHit'>
}

let writeFreezeCache = new WeakMap<object, CacheEntry>()

export function invalidateWriteFreezeCache(): void {
  writeFreezeCache = new WeakMap<object, CacheEntry>()
}

function normalizePath(path: string): string {
  const trimmed = path.trim()
  if (trimmed.length > 1 && trimmed.endsWith('/')) {
    return trimmed.slice(0, -1)
  }
  return trimmed || '/'
}

function sanitizeRawValue(raw: string | null | undefined): string | null {
  if (raw == null) return null
  // Keep status payload bounded and free of control chars.
  return raw.replace(/[\u0000-\u001f\u007f]/g, ' ').slice(0, 256)
}

export function isWriteFreezeAllowlisted(method: string, path: string): boolean {
  const upperMethod = method.toUpperCase()
  if (WRITE_FREEZE_ALLOWLIST_METHODS.has(upperMethod)) {
    return true
  }
  return ALLOWLIST_MUTATING_KEYS.has(`${upperMethod} ${normalizePath(path)}`)
}

export function parseWriteFreezeRaw(raw: string | null | undefined): {
  frozen: boolean
  rawState: string
  rawValue: string | null
  malformed: boolean
} {
  if (raw == null) {
    return { frozen: false, rawState: 'absent', rawValue: null, malformed: false }
  }
  const trimmed = raw.trim()
  if (trimmed === '') {
    return { frozen: false, rawState: 'absent', rawValue: null, malformed: false }
  }

  const lower = trimmed.toLowerCase()
  if (lower === 'true' || lower === '1' || lower === 'on' || lower === 'yes') {
    return { frozen: true, rawState: 'scalar_true', rawValue: sanitizeRawValue(trimmed), malformed: false }
  }
  if (lower === 'false' || lower === '0' || lower === 'off' || lower === 'no') {
    return { frozen: false, rawState: 'scalar_false', rawValue: sanitizeRawValue(trimmed), malformed: false }
  }

  try {
    const parsed: unknown = JSON.parse(trimmed)
    if (typeof parsed === 'boolean') {
      return {
        frozen: parsed,
        rawState: parsed ? 'json_bool_true' : 'json_bool_false',
        rawValue: sanitizeRawValue(trimmed),
        malformed: false,
      }
    }
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const record = parsed as Record<string, unknown>
      if (typeof record.frozen === 'boolean') {
        return {
          frozen: record.frozen,
          rawState: record.frozen ? 'json_frozen_true' : 'json_frozen_false',
          rawValue: sanitizeRawValue(trimmed),
          malformed: false,
        }
      }
      if (typeof record.active === 'boolean') {
        return {
          frozen: record.active,
          rawState: record.active ? 'json_active_true' : 'json_active_false',
          rawValue: sanitizeRawValue(trimmed),
          malformed: false,
        }
      }
      return {
        frozen: false,
        rawState: 'malformed_json_shape',
        rawValue: sanitizeRawValue(trimmed),
        malformed: true,
      }
    }
  } catch {
    // Fall through to malformed_value fail-open handling.
  }

  return {
    frozen: false,
    rawState: 'malformed_value',
    rawValue: sanitizeRawValue(trimmed),
    malformed: true,
  }
}

export async function checkWriteFreeze(
  env: WriteFreezeEnv | null | undefined,
  options: WriteFreezeCheckOptions = {},
): Promise<WriteFreezeState> {
  const now = options.nowMs ?? Date.now
  const logger = options.logger ?? console
  const nowMs = now()
  const kv = env?.KV

  if (!options.bypassCache && kv && typeof kv === 'object') {
    const cached = writeFreezeCache.get(kv)
    if (cached && nowMs < cached.expiresAtMs) {
      return {
        ...cached.state,
        cacheHit: true,
      }
    }
  }

  const checkedAtUtc = new Date(nowMs).toISOString()

  if (!kv || typeof kv.get !== 'function') {
    logger.warn(JSON.stringify({
      event: 'write_freeze_kv_read_failed',
      key: WRITE_FREEZE_KV_KEY,
      action: 'fail_open_allow_write',
      error: 'kv_binding_missing',
      checked_at_utc: checkedAtUtc,
    }))
    return {
      key: WRITE_FREEZE_KV_KEY,
      frozen: false,
      rawValue: null,
      rawState: 'kv_error',
      checkedAtUtc,
      cacheHit: false,
      kvError: 'kv_binding_missing',
    }
  }

  let raw: string | null
  try {
    raw = await kv.get(WRITE_FREEZE_KV_KEY, 'text')
  } catch (error) {
    const errorCode = error instanceof Error && error.name ? error.name : 'kv_read_failed'
    logger.warn(JSON.stringify({
      event: 'write_freeze_kv_read_failed',
      key: WRITE_FREEZE_KV_KEY,
      action: 'fail_open_allow_write',
      error: errorCode,
      checked_at_utc: checkedAtUtc,
    }))
    const failOpenState: Omit<WriteFreezeState, 'cacheHit'> = {
      key: WRITE_FREEZE_KV_KEY,
      frozen: false,
      rawValue: null,
      rawState: 'kv_error',
      checkedAtUtc,
      kvError: errorCode,
    }
    writeFreezeCache.set(kv, {
      expiresAtMs: nowMs + WRITE_FREEZE_ERROR_CACHE_TTL_MS,
      state: failOpenState,
    })
    return {
      ...failOpenState,
      cacheHit: false,
    }
  }

  const parsed = parseWriteFreezeRaw(raw)
  if (parsed.malformed) {
    logger.warn(JSON.stringify({
      event: 'write_freeze_malformed_value',
      key: WRITE_FREEZE_KV_KEY,
      action: 'fail_open_allow_write',
      raw_state: parsed.rawState,
      checked_at_utc: checkedAtUtc,
    }))
  }

  const resolved: Omit<WriteFreezeState, 'cacheHit'> = {
    key: WRITE_FREEZE_KV_KEY,
    frozen: parsed.frozen,
    rawValue: parsed.rawValue,
    rawState: parsed.rawState,
    checkedAtUtc,
    kvError: parsed.malformed ? parsed.rawState : null,
  }

  writeFreezeCache.set(kv, {
    expiresAtMs: nowMs + WRITE_FREEZE_CACHE_TTL_MS,
    state: resolved,
  })
  return {
    ...resolved,
    cacheHit: false,
  }
}

export async function getWriteFreezeStatusReport(
  env: WriteFreezeEnv | null | undefined,
  options: WriteFreezeCheckOptions = {},
): Promise<WriteFreezeStatusReport> {
  const state = await checkWriteFreeze(env, options)
  const metadata = env?.CF_VERSION_METADATA
  return {
    ...state,
    serviceVersion: WORKER_RUNTIME_VERSION,
    gitSha: metadata?.tag ?? '',
    versionId: metadata?.id ?? '',
  }
}

export function formatWriteFreezeStatusPayload(report: WriteFreezeStatusReport) {
  return {
    key: report.key,
    active: report.frozen,
    frozen: report.frozen,
    raw_value: report.rawValue,
    raw_state: report.rawState,
    service_version: report.serviceVersion,
    version: report.serviceVersion,
    git_sha: report.gitSha,
    checked_at_utc: report.checkedAtUtc,
    cache_hit: report.cacheHit,
    kv_error: report.kvError,
  }
}

export async function clearWriteFreezeFlag(
  env: WriteFreezeEnv | null | undefined,
  options: { nowMs?: () => number; clearedBy?: string } = {},
): Promise<{
  ok: true
  key: string
  frozen: false
  at: string
  cleared_by: string
}> {
  const kv = env?.KV
  if (!kv || typeof kv.put !== 'function') {
    throw new Error('kv_binding_missing')
  }
  const nowMs = (options.nowMs ?? Date.now)()
  const at = new Date(nowMs).toISOString()
  const clearedBy = options.clearedBy ?? 'worker_admin_unfreeze'
  const serialized = JSON.stringify({ frozen: false, at, cleared_by: clearedBy })
  await kv.put(WRITE_FREEZE_KV_KEY, serialized)
  writeFreezeCache.set(kv, {
    expiresAtMs: nowMs + WRITE_FREEZE_CACHE_TTL_MS,
    state: {
      key: WRITE_FREEZE_KV_KEY,
      frozen: false,
      rawValue: serialized,
      rawState: 'json_frozen_false',
      checkedAtUtc: at,
      kvError: null,
    },
  })
  return {
    ok: true,
    key: WRITE_FREEZE_KV_KEY,
    frozen: false,
    at,
    cleared_by: clearedBy,
  }
}

export function writeFreezeBlockedBody(state: WriteFreezeState) {
  return {
    ok: false,
    success: false,
    error: WRITE_FREEZE_ERROR_CODE,
    message: WRITE_FREEZE_MESSAGE,
    write_freeze: {
      key: state.key,
      active: true,
      frozen: true,
      raw_state: state.rawState,
      checked_at_utc: state.checkedAtUtc,
    },
  }
}

export function writeFreezeMiddleware(
  options: WriteFreezeCheckOptions = {},
): MiddlewareHandler<{ Bindings: Bindings; Variables: Variables }> {
  return async function workerWriteFreezeGate(c, next) {
    if (isWriteFreezeAllowlisted(c.req.method, c.req.path)) {
      return next()
    }
    const state = await checkWriteFreeze(c.env, options)
    if (state.frozen) {
      const logger = options.logger ?? console
      logger.warn(JSON.stringify({
        event: 'write_freeze_http_blocked',
        key: state.key,
        method: c.req.method,
        path: c.req.path,
        checked_at_utc: state.checkedAtUtc,
      }))
      c.header('Cache-Control', 'no-store')
      c.header('Retry-After', '60')
      return c.json(writeFreezeBlockedBody(state), 503)
    }
    return next()
  }
}
