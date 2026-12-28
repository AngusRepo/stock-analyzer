/**
 * Card #1019 (SPEC §8.2 #1–#3): Maintenance write-freeze gate (`db:maintenance:write_freeze`).
 *
 * Contract (aligned with PR #981 `scripts/cloudsql/p5_freeze_writes.py`):
 * - KV key: `db:maintenance:write_freeze`
 * - Value set by P5 freeze tool: `{"frozen": true, "at": "<iso>"}` / `{"frozen": false, "at": "<iso>"}`
 *   (also accepts scalar `"true"` / `"1"` / `"on"` / `"yes"` and `"false"` / `"0"` / `"off"` / `"no"`).
 * - Caching: per-isolate `WeakMap<KVNamespace, ...>` short-TTL cache (15 s) so we do NOT hit KV on
 *   every SQL statement or request, while converging well within the 120 s P5 propagation window.
 * - KV read failure or malformed value: fail open (`frozen: false`) with a structured warning, so routine
 *   KV jitter never halts trading. If the last valid read said frozen, hold the freeze for at most 6 h instead.
 * - Hardcoded allowlist: read-only methods (`GET`/`HEAD`/`OPTIONS`), health/status endpoints, and
 *   the explicit authenticated unfreeze endpoint (`POST /api/admin/maintenance/write-freeze/unfreeze`).
 */

import type { MiddlewareHandler } from 'hono'
import type { Bindings, Variables } from '../types'
import { assertReadOnlySql } from '../monitoring/readOnlyD1'
import { WORKER_RUNTIME_VERSION, type WorkerVersionMetadata } from './runtimeVersion'

export const WRITE_FREEZE_KV_KEY = 'db:maintenance:write_freeze'
export const WRITE_FREEZE_CACHE_TTL_MS = 15_000
export const WRITE_FREEZE_ERROR_CACHE_TTL_MS = 5_000
export const WRITE_FREEZE_STALE_HOLD_MAX_MS = 6 * 60 * 60 * 1000
export const WRITE_FREEZE_DISCORD_ALERT_COOLDOWN_MS = 30 * 60 * 1000
export const WRITE_FREEZE_ERROR_CODE = 'maintenance_write_freeze'
export const WRITE_FREEZE_MESSAGE = '維護中：系統停寫旗標啟用'
export const WRITE_FREEZE_MAINTENANCE_BANNER = Object.freeze({
  active: true,
  code: WRITE_FREEZE_ERROR_CODE,
  label: '維護中',
  message: WRITE_FREEZE_MESSAGE,
})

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

const STATUS_READ_PATHS = new Set(
  WORKER_WRITE_FREEZE_ALLOWLIST
    .filter((entry) => entry.category === 'health_status')
    .map((entry) => normalizePath(entry.path)),
)

const D1_BINDINGS = [
  'DB', 'CORE_DB', 'MARKET_DB', 'LEARNING_DB', 'OPS_DB', 'EXECUTION_DB', 'PAPER_DB', 'RESEARCH_DB',
] as const satisfies readonly (keyof Bindings)[]

const FROZEN_D1_INSTANCES = new WeakSet<object>()
const FROZEN_ENVS = new WeakSet<object>()

/** True inside a GET served under the write freeze (the middleware swapped in SELECT-only databases). */
export function isWriteFrozenEnv(env: object): boolean {
  return FROZEN_ENVS.has(env)
}

/** Refuses every non-SELECT statement before it reaches D1. */
export function writeFrozenD1(db: D1Database): D1Database {
  if (FROZEN_D1_INSTANCES.has(db)) return db
  const proxy = new Proxy(db, {
    get(target, property) {
      if (property === 'prepare') {
        return (sql: string) => {
          try {
            assertReadOnlySql(sql)
          } catch {
            throw new Error(WRITE_FREEZE_ERROR_CODE)
          }
          return target.prepare(sql)
        }
      }
      if (property === 'exec' || property === 'withSession') {
        return () => { throw new Error(WRITE_FREEZE_ERROR_CODE) }
      }
      const value = Reflect.get(target, property)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
  FROZEN_D1_INSTANCES.add(proxy)
  return proxy
}

/** Some GET handlers write (OAuth login, stale-source refresh, ensure-table DDL), so frozen reads get SELECT-only databases. */
export function writeFrozenBindings(env: Bindings): Bindings {
  const frozen: Bindings = { ...env }
  for (const name of D1_BINDINGS) {
    const db = env[name]
    if (db) frozen[name] = writeFrozenD1(db)
  }
  FROZEN_ENVS.add(frozen)
  return frozen
}

export interface WriteFreezeState {
  key: string
  frozen: boolean
  rawValue: string | null
  rawState: string
  checkedAtUtc: string
  cacheHit: boolean
  kvError: string | null
  lastSuccessfulReadAtUtc: string | null
  lastError: string | null
  lastErrorAtUtc: string | null
  staleFreezeHeld: boolean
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
  waitUntil?: (promise: Promise<unknown>) => void
  sendDiscordAlert?: (webhookUrl: string, message: string) => Promise<void> | void
}

export type WriteFreezeEnv = {
  KV?: Pick<KVNamespace, 'get' | 'put'>
  CF_VERSION_METADATA?: WorkerVersionMetadata
  DISCORD_WEBHOOK_URL?: string
}

type KvWriteFreezeTracker = {
  expiresAtMs: number
  state: Omit<WriteFreezeState, 'cacheHit'> | null
  lastSuccessfulReadAtMs: number | null
  lastSuccessfulReadAtUtc: string | null
  lastSuccessfulFrozen: boolean
  lastError: string | null
  lastErrorAtUtc: string | null
  lastDiscordAlertAtMs: number | null
}

let writeFreezeCache = new WeakMap<object, KvWriteFreezeTracker>()

export function invalidateWriteFreezeCache(): void {
  writeFreezeCache = new WeakMap<object, KvWriteFreezeTracker>()
}

function getOrCreateTracker(kv: object): KvWriteFreezeTracker {
  let tracker = writeFreezeCache.get(kv)
  if (!tracker) {
    tracker = {
      expiresAtMs: 0,
      state: null,
      lastSuccessfulReadAtMs: null,
      lastSuccessfulReadAtUtc: null,
      lastSuccessfulFrozen: false,
      lastError: null,
      lastErrorAtUtc: null,
      lastDiscordAlertAtMs: null,
    }
    writeFreezeCache.set(kv, tracker)
  }
  return tracker
}

async function postWriteFreezeDiscordAlert(webhookUrl: string, message: string): Promise<void> {
  try {
    await fetch(webhookUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content: message }),
      signal: AbortSignal.timeout(3_000),
    })
  } catch (error) {
    console.warn(`[write_freeze] discord alert failed: ${error instanceof Error ? error.message : String(error)}`)
  }
}

async function maybeSendWriteFreezeDiscordAlert(
  tracker: KvWriteFreezeTracker,
  env: WriteFreezeEnv | null | undefined,
  nowMs: number,
  message: string,
  options: WriteFreezeCheckOptions,
): Promise<void> {
  if (
    tracker.lastDiscordAlertAtMs !== null
    && nowMs - tracker.lastDiscordAlertAtMs < WRITE_FREEZE_DISCORD_ALERT_COOLDOWN_MS
  ) {
    return
  }
  const webhookUrl = env?.DISCORD_WEBHOOK_URL?.trim()
  if (!webhookUrl) return
  tracker.lastDiscordAlertAtMs = nowMs
  const sender = options.sendDiscordAlert ?? postWriteFreezeDiscordAlert
  const work = Promise.resolve()
    .then(() => sender(webhookUrl, message))
    .catch((error) => {
      const logger = options.logger ?? console
      logger.warn(JSON.stringify({
        event: 'write_freeze_discord_alert_failed',
        error: error instanceof Error ? error.message : String(error),
      }))
    })
  if (options.waitUntil) {
    options.waitUntil(work)
  } else {
    await work
  }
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
    const tracker = writeFreezeCache.get(kv)
    if (tracker?.state && nowMs < tracker.expiresAtMs) {
      return {
        ...tracker.state,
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
      lastSuccessfulReadAtUtc: null,
      lastError: 'kv_binding_missing',
      lastErrorAtUtc: checkedAtUtc,
      staleFreezeHeld: false,
    }
  }

  const tracker = getOrCreateTracker(kv)

  let raw: string | null = null
  let errorCode: string | null = null
  try {
    raw = await kv.get(WRITE_FREEZE_KV_KEY, 'text')
  } catch (error) {
    errorCode = error instanceof Error && error.name ? error.name : 'kv_read_failed'
  }
  const parsed = parseWriteFreezeRaw(raw)
  // A value nobody can read must not lift a freeze that was already seen: same 6 h hold as a failed read.
  if (parsed.malformed && tracker.lastSuccessfulFrozen) errorCode = parsed.rawState
  if (errorCode !== null) {
    tracker.lastError = errorCode
    tracker.lastErrorAtUtc = checkedAtUtc

    if (tracker.lastSuccessfulFrozen && tracker.lastSuccessfulReadAtMs !== null) {
      const elapsedMs = Math.max(0, nowMs - tracker.lastSuccessfulReadAtMs)
      if (elapsedMs <= WRITE_FREEZE_STALE_HOLD_MAX_MS) {
        const elapsedMinutes = Math.floor(elapsedMs / 60_000)
        logger.warn(JSON.stringify({
          event: 'write_freeze_kv_error_hold_freeze',
          key: WRITE_FREEZE_KV_KEY,
          action: 'hold_freeze_within_6h_cap',
          error: errorCode,
          last_successful_read_at_utc: tracker.lastSuccessfulReadAtUtc,
          elapsed_seconds: Math.floor(elapsedMs / 1000),
          max_hold_seconds: WRITE_FREEZE_STALE_HOLD_MAX_MS / 1000,
          checked_at_utc: checkedAtUtc,
        }))
        await maybeSendWriteFreezeDiscordAlert(
          tracker,
          env,
          nowMs,
          `[WriteFreeze][worker] 讀到凍結後 KV 讀取失敗或內容看不懂，維持停寫保護中（已維持 ${elapsedMinutes} 分鐘／上限 360 分鐘；error=${errorCode}；last_ok=${tracker.lastSuccessfulReadAtUtc ?? 'unknown'}）`,
          options,
        )
        const heldState: Omit<WriteFreezeState, 'cacheHit'> = {
          key: WRITE_FREEZE_KV_KEY,
          frozen: true,
          rawValue: null,
          rawState: 'kv_error_hold_freeze',
          checkedAtUtc,
          kvError: errorCode,
          lastSuccessfulReadAtUtc: tracker.lastSuccessfulReadAtUtc,
          lastError: tracker.lastError,
          lastErrorAtUtc: tracker.lastErrorAtUtc,
          staleFreezeHeld: true,
        }
        tracker.expiresAtMs = nowMs + WRITE_FREEZE_ERROR_CACHE_TTL_MS
        tracker.state = heldState
        return {
          ...heldState,
          cacheHit: false,
        }
      }

      logger.warn(JSON.stringify({
        event: 'write_freeze_kv_error_hold_expired',
        key: WRITE_FREEZE_KV_KEY,
        action: 'fail_open_after_6h_cap',
        error: errorCode,
        last_successful_read_at_utc: tracker.lastSuccessfulReadAtUtc,
        elapsed_seconds: Math.floor(elapsedMs / 1000),
        max_hold_seconds: WRITE_FREEZE_STALE_HOLD_MAX_MS / 1000,
        checked_at_utc: checkedAtUtc,
      }))
      await maybeSendWriteFreezeDiscordAlert(
        tracker,
        env,
        nowMs,
        `[WriteFreeze][worker] 讀到凍結後 KV 連續失敗已超過 6 小時上限，已恢復可寫以避免開盤卡死（error=${errorCode}；last_ok=${tracker.lastSuccessfulReadAtUtc ?? 'unknown'}）`,
        options,
      )
      const expiredState: Omit<WriteFreezeState, 'cacheHit'> = {
        key: WRITE_FREEZE_KV_KEY,
        frozen: false,
        rawValue: null,
        rawState: 'kv_error_freeze_hold_expired',
        checkedAtUtc,
        kvError: errorCode,
        lastSuccessfulReadAtUtc: tracker.lastSuccessfulReadAtUtc,
        lastError: tracker.lastError,
        lastErrorAtUtc: tracker.lastErrorAtUtc,
        staleFreezeHeld: false,
      }
      tracker.expiresAtMs = nowMs + WRITE_FREEZE_ERROR_CACHE_TTL_MS
      tracker.state = expiredState
      return {
        ...expiredState,
        cacheHit: false,
      }
    }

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
      lastSuccessfulReadAtUtc: tracker.lastSuccessfulReadAtUtc,
      lastError: tracker.lastError,
      lastErrorAtUtc: tracker.lastErrorAtUtc,
      staleFreezeHeld: false,
    }
    tracker.expiresAtMs = nowMs + WRITE_FREEZE_ERROR_CACHE_TTL_MS
    tracker.state = failOpenState
    return {
      ...failOpenState,
      cacheHit: false,
    }
  }

  if (parsed.malformed) {
    tracker.lastError = parsed.rawState
    tracker.lastErrorAtUtc = checkedAtUtc
    logger.warn(JSON.stringify({
      event: 'write_freeze_malformed_value',
      key: WRITE_FREEZE_KV_KEY,
      action: 'fail_open_allow_write',
      raw_state: parsed.rawState,
      checked_at_utc: checkedAtUtc,
    }))
  } else {
    tracker.lastSuccessfulReadAtMs = nowMs
    tracker.lastSuccessfulReadAtUtc = checkedAtUtc
    tracker.lastSuccessfulFrozen = parsed.frozen
  }

  const resolved: Omit<WriteFreezeState, 'cacheHit'> = {
    key: WRITE_FREEZE_KV_KEY,
    frozen: parsed.frozen,
    rawValue: parsed.rawValue,
    rawState: parsed.rawState,
    checkedAtUtc,
    kvError: parsed.malformed ? parsed.rawState : null,
    lastSuccessfulReadAtUtc: tracker.lastSuccessfulReadAtUtc,
    lastError: tracker.lastError,
    lastErrorAtUtc: tracker.lastErrorAtUtc,
    staleFreezeHeld: false,
  }

  tracker.expiresAtMs = nowMs + WRITE_FREEZE_CACHE_TTL_MS
  tracker.state = resolved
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
    last_successful_read_at_utc: report.lastSuccessfulReadAtUtc,
    last_error: report.lastError,
    last_error_at_utc: report.lastErrorAtUtc,
    stale_freeze_held: report.staleFreezeHeld,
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
  const tracker = getOrCreateTracker(kv)
  tracker.lastSuccessfulReadAtMs = nowMs
  tracker.lastSuccessfulReadAtUtc = at
  tracker.lastSuccessfulFrozen = false
  tracker.expiresAtMs = nowMs + WRITE_FREEZE_CACHE_TTL_MS
  tracker.state = {
    key: WRITE_FREEZE_KV_KEY,
    frozen: false,
    rawValue: serialized,
    rawState: 'json_frozen_false',
    checkedAtUtc: at,
    kvError: null,
    lastSuccessfulReadAtUtc: at,
    lastError: tracker.lastError,
    lastErrorAtUtc: tracker.lastErrorAtUtc,
    staleFreezeHeld: false,
  }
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
    const method = c.req.method.toUpperCase()
    const readRequest = WRITE_FREEZE_ALLOWLIST_METHODS.has(method)
    if (method === 'OPTIONS' || (readRequest && STATUS_READ_PATHS.has(normalizePath(c.req.path)))) {
      return next()
    }
    if (!readRequest && isWriteFreezeAllowlisted(method, c.req.path)) {
      return next()
    }
    let waitUntil = options.waitUntil
    if (!waitUntil) {
      try {
        const ctx = c.executionCtx
        waitUntil = (promise: Promise<unknown>) => ctx.waitUntil(promise)
      } catch {
        waitUntil = undefined
      }
    }
    const state = await checkWriteFreeze(c.env, { ...options, waitUntil })
    if (state.frozen && readRequest) {
      c.env = writeFrozenBindings(c.env)
      c.header('X-Write-Freeze', '1')
      c.header('X-Maintenance-Mode', WRITE_FREEZE_ERROR_CODE)
      return next()
    }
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
