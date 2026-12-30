/**
 * Card #1041: Intraday shioaji-proxy holding protection sync + health alert forwarding.
 *
 * Responsibilities:
 *   1. Sync open paper holding symbols to shioaji-proxy `POST /orderbook/protected-holdings`
 *      (15-minute TTL) so holdings are never evicted by the 80-symbol watch cap, the 200-stream
 *      broker cap, auto-unsubscribe, or manual unwatch.
 *      - If DB read fails, skip POST (never clear existing proxy protection with an empty list).
 *      - If proxy is an older version without this endpoint (404/405), treat as non-fatal no-op.
 *   2. Poll authenticated `GET /health` on shioaji-proxy and forward any `undelivered_alerts`
 *      or high-water subscription warnings (`total_subscription_count >= threshold`) through
 *      Worker's `sendOperatorAlertOnce` (LINE -> Discord -> Email, once per alert type per TW
 *      day, recording `sent` only on delivery success so failures retry on the next run).
 *      - If proxy is an older version missing those fields, treat as non-fatal no-op.
 *      - Never include stock symbols, secrets, or tokens in logs or alert messages.
 */
import type { Bindings } from '../types'
import { loadHeldSymbols } from './premarketEventWork'
import {
  operatorAlertDelivered,
  sendOperatorAlertOnce,
  type OperatorAlertEnv,
  type OperatorAlertResult,
} from './operatorAlert'

export const PROTECTED_HOLDINGS_TTL_SECONDS = 900
const DEFAULT_SUBSCRIPTION_WARN_THRESHOLD = 180
const PROXY_SYNC_TIMEOUT_MS = 5000
const SYNC_CONSECUTIVE_FAILURE_ALERT_THRESHOLD = 3

let consecutiveSyncFailures = { dateStr: '', count: 0 }

export function _resetProxySyncFailureStateForTest(): void {
  consecutiveSyncFailures = { dateStr: '', count: 0 }
}

export type ProxyProtectionEnv = Pick<Bindings, 'DB' | 'KV'> & Partial<Bindings> & OperatorAlertEnv

export type SyncProtectedHoldingsResult =
  | { status: 'synced'; count: number; ttlSeconds: number }
  | { status: 'skipped'; reason: 'unconfigured' | 'db_read_failed' | 'unsupported_proxy' }
  | { status: 'failed'; reason: string }

export type ProxyHealthAlertEntry = {
  type?: string
  severity?: string
  message?: string
  error?: string
  attempts?: number
  first_failed_at?: string
  last_failed_at?: string
}

export type ForwardProxyAlertsResult = {
  status: 'checked' | 'skipped' | 'failed'
  reason?: string
  forwarded: string[]
  skipped: string[]
  failed: string[]
}

function twDateString(nowMs = Date.now()): string {
  return new Date(nowMs + 8 * 3600_000).toISOString().slice(0, 10)
}

function stripTrailingSlash(url: string): string {
  return url.trim().replace(/\/+$/, '')
}

function errorType(error: unknown): string {
  return error instanceof Error ? error.name : typeof error
}

function sanitizeAlertType(raw: unknown): string {
  const clean = String(raw ?? '').trim().toLowerCase().replace(/[^a-z0-9_-]/g, '_').slice(0, 48)
  return clean || 'unknown'
}

/** Remove any 4-6 digit stock-like symbol tokens if an upstream alert message ever contained one. */
function scrubAlertMessage(raw: unknown): string {
  return String(raw ?? '')
    .replace(/\b(?:board_lot|odd_lot):[A-Z0-9]{4,8}\b/gi, '[redacted]')
    .replace(/\bsymbol=[A-Z0-9]{4,8}\b/gi, 'symbol=[redacted]')
    .slice(0, 400)
}

async function recordSyncFailureAndAlertIfRepeated(
  env: ProxyProtectionEnv,
  dateStr: string,
  reason: string,
): Promise<void> {
  if (consecutiveSyncFailures.dateStr !== dateStr) {
    consecutiveSyncFailures = { dateStr, count: 1 }
  } else {
    consecutiveSyncFailures.count += 1
  }
  if (consecutiveSyncFailures.count >= SYNC_CONSECUTIVE_FAILURE_ALERT_THRESHOLD) {
    await sendOperatorAlertOnce(
      env,
      `shioaji-proxy:holding_protection_sync_failed:${dateStr}`,
      'shioaji-proxy',
      `shioaji-proxy holding_protection_sync_failed (WARNING): consecutive_failures=${consecutiveSyncFailures.count} reason=${reason} date=${dateStr}`,
    ).catch(() => {})
  }
}

export async function syncProtectedHoldingsToProxy(
  env: ProxyProtectionEnv,
  options: { fetchImpl?: typeof fetch; ttlSeconds?: number; nowMs?: number } = {},
): Promise<SyncProtectedHoldingsResult> {
  const dateStr = twDateString(options.nowMs)
  const proxyUrl = typeof env.SHIOAJI_PROXY_URL === 'string' ? stripTrailingSlash(env.SHIOAJI_PROXY_URL) : ''
  const token = typeof env.PROXY_SERVICE_TOKEN === 'string' ? env.PROXY_SERVICE_TOKEN.trim() : ''
  if (!proxyUrl || !token) {
    return { status: 'skipped', reason: 'unconfigured' }
  }

  let symbols: string[]
  try {
    const rawSymbols = await loadHeldSymbols(env)
    symbols = [...new Set(rawSymbols.map((s) => String(s ?? '').trim().toUpperCase()).filter(Boolean))]
  } catch (error) {
    console.warn(`[ShioajiProxyProtection] holdings read failed; skipping sync error=${errorType(error)}`)
    await recordSyncFailureAndAlertIfRepeated(env, dateStr, 'db_read_failed')
    return { status: 'skipped', reason: 'db_read_failed' }
  }

  const ttlSeconds = options.ttlSeconds ?? PROTECTED_HOLDINGS_TTL_SECONDS
  const fetchFn = options.fetchImpl ?? fetch
  try {
    const res = await fetchFn(`${proxyUrl}/orderbook/protected-holdings`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${token}`,
      },
      body: JSON.stringify({ symbols, ttl_seconds: ttlSeconds }),
      signal: AbortSignal.timeout(PROXY_SYNC_TIMEOUT_MS),
    })
    if (res.status === 404 || res.status === 405) {
      console.warn(`[ShioajiProxyProtection] sync unsupported HTTP ${res.status}`)
      return { status: 'skipped', reason: 'unsupported_proxy' }
    }
    if (!res.ok) {
      console.warn(`[ShioajiProxyProtection] sync HTTP ${res.status}`)
      await recordSyncFailureAndAlertIfRepeated(env, dateStr, `http_${res.status}`)
      return { status: 'failed', reason: `http_${res.status}` }
    }
    consecutiveSyncFailures = { dateStr, count: 0 }
    return { status: 'synced', count: symbols.length, ttlSeconds }
  } catch (error) {
    const reason = errorType(error)
    console.warn(`[ShioajiProxyProtection] sync failed error=${reason}`)
    await recordSyncFailureAndAlertIfRepeated(env, dateStr, reason)
    return { status: 'failed', reason }
  }
}

export async function forwardProxyHealthAlerts(
  env: ProxyProtectionEnv,
  options: { fetchImpl?: typeof fetch; nowMs?: number } = {},
): Promise<ForwardProxyAlertsResult> {
  const proxyUrl = typeof env.SHIOAJI_PROXY_URL === 'string' ? stripTrailingSlash(env.SHIOAJI_PROXY_URL) : ''
  const healthToken = typeof env.PROXY_SERVICE_TOKEN === 'string' ? env.PROXY_SERVICE_TOKEN.trim() : ''
  if (!proxyUrl || !healthToken) {
    return { status: 'skipped', reason: 'unconfigured', forwarded: [], skipped: [], failed: [] }
  }

  const fetchFn = options.fetchImpl ?? fetch
  let health: Record<string, unknown>
  try {
    const res = await fetchFn(`${proxyUrl}/health`, {
      method: 'GET',
      headers: { Authorization: `Bearer ${healthToken}` },
      signal: AbortSignal.timeout(PROXY_SYNC_TIMEOUT_MS),
    })
    if (!res.ok) {
      console.warn(`[ShioajiProxyProtection] health HTTP ${res.status}`)
      return { status: 'failed', reason: `http_${res.status}`, forwarded: [], skipped: [], failed: [] }
    }
    const parsed = await res.json().catch(() => null)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      return { status: 'skipped', reason: 'invalid_health_payload', forwarded: [], skipped: [], failed: [] }
    }
    health = parsed as Record<string, unknown>
  } catch (error) {
    console.warn(`[ShioajiProxyProtection] health fetch failed error=${errorType(error)}`)
    return { status: 'failed', reason: errorType(error), forwarded: [], skipped: [], failed: [] }
  }

  const dateStr = twDateString(options.nowMs)
  const alertsByType = new Map<string, string>()

  const rawUndelivered = Array.isArray(health.undelivered_alerts)
    ? health.undelivered_alerts as ProxyHealthAlertEntry[]
    : []
  for (const item of rawUndelivered) {
    if (!item || typeof item !== 'object') continue
    // CR r1 Suggestion #1: only forward undelivered alerts whose last_failed_at is today (TW date),
    // preventing yesterday's stale alert from overwriting today's high-water / cap alert.
    const rawTs = typeof item.last_failed_at === 'string' ? item.last_failed_at.trim() : ''
    if (rawTs) {
      const parsedMs = Date.parse(rawTs)
      if (Number.isFinite(parsedMs) && twDateString(parsedMs) !== dateStr) {
        continue
      }
    }
    const alertType = sanitizeAlertType(item.type)
    const severity = String(item.severity ?? 'warning').toUpperCase()
    const detail = scrubAlertMessage(item.message || item.error || 'proxy undelivered operational alert')
    alertsByType.set(alertType, `shioaji-proxy ${alertType} (${severity}): ${detail}`)
  }

  const totalSubs = Number(health.total_subscription_count)
  const warnThresholdRaw = Number(health.subscription_warn_threshold)
  const warnThreshold = Number.isFinite(warnThresholdRaw) && warnThresholdRaw > 0
    ? warnThresholdRaw
    : DEFAULT_SUBSCRIPTION_WARN_THRESHOLD
  const streamLimitRaw = Number(health.stream_subscription_limit)
  const streamLimit = Number.isFinite(streamLimitRaw) && streamLimitRaw > 0 ? streamLimitRaw : 200

  if (Number.isFinite(totalSubs) && totalSubs >= warnThreshold && !alertsByType.has('subscription_high_water')) {
    alertsByType.set(
      'subscription_high_water',
      `shioaji-proxy subscription_high_water (WARNING): total=${totalSubs}/${streamLimit} threshold=${warnThreshold} date=${dateStr}`,
    )
  }

  const forwarded: string[] = []
  const skipped: string[] = []
  const failed: string[] = []

  for (const [alertType, message] of alertsByType.entries()) {
    const key = `shioaji-proxy:${alertType}:${dateStr}`
    const result: OperatorAlertResult | 'skipped' | 'not_sent:deferred' = await sendOperatorAlertOnce(
      env,
      key,
      'shioaji-proxy',
      message,
    )
    if (operatorAlertDelivered(result)) {
      forwarded.push(alertType)
    } else if (result === 'skipped') {
      skipped.push(alertType)
    } else {
      failed.push(alertType)
    }
  }

  return { status: 'checked', forwarded, skipped, failed }
}

/**
 * Best-effort intraday side-task: sync open holding protection to shioaji-proxy and forward
 * any undelivered or high-water alerts via Worker's operator alert pipeline. Never throws.
 */
export async function runIntradayProxyProtectionAndAlerts(
  env: ProxyProtectionEnv,
  options: { fetchImpl?: typeof fetch; nowMs?: number; ttlSeconds?: number } = {},
): Promise<{ sync: SyncProtectedHoldingsResult; alerts: ForwardProxyAlertsResult }> {
  const [sync, alerts] = await Promise.all([
    syncProtectedHoldingsToProxy(env, options).catch((error): SyncProtectedHoldingsResult => ({
      status: 'failed',
      reason: errorType(error),
    })),
    forwardProxyHealthAlerts(env, options).catch((error): ForwardProxyAlertsResult => ({
      status: 'failed',
      reason: errorType(error),
      forwarded: [],
      skipped: [],
      failed: [],
    })),
  ])
  return { sync, alerts }
}
