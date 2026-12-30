import type { Bindings } from '../types'

/**
 * board#236 PR-B (SPEC item 4): pre-open wake-up and intraday keep-warm for
 * the IAM-private `stockvision-execution-gateway` (which scales to 0 after
 * ~15 min idle while broker read / live submit remain disabled).
 *
 * Routed strictly through authenticated ml-controller `GET /finlab/execution/gateway-health`
 * -> Cloud Run IAM -> gateway `GET /health` (read-only; never touches broker login or orders).
 *
 * Kept outside `nativePaperExecutionFrame.ts` so native shadow replay stays pure.
 */

export const EXECUTION_GATEWAY_KEEPWARM_KV_KEY = 'cron:execution-gateway-keepwarm'
/** 9 minutes (< 15 min Cloud Run scale-to-zero idle window, with 6 min safety margin). */
export const EXECUTION_GATEWAY_KEEPWARM_INTERVAL_MS = 9 * 60_000
/** Short backoff after a failed ping so the next minute recovers without hammering. */
export const EXECUTION_GATEWAY_KEEPWARM_FAILURE_BACKOFF_MS = 60_000
/** Pre-open wake-up window starts at 08:45 TW (5 min after ml-controller min=1 at 08:40 TW). */
export const EXECUTION_GATEWAY_KEEPWARM_PREMARKET_START_TW_MINUTE = 8 * 60 + 45
export const EXECUTION_GATEWAY_KEEPWARM_OPEN_TW_MINUTE = 9 * 60
export const EXECUTION_GATEWAY_KEEPWARM_CLOSE_TW_MINUTE = 13 * 60 + 30
export const EXECUTION_GATEWAY_KEEPWARM_TIMEOUT_MS = 9_500

export type ExecutionGatewayKeepWarmPhase = 'premarket' | 'intraday'

export interface ExecutionGatewayKeepWarmEnv
  extends Partial<Pick<Bindings, 'KV' | 'ML_CONTROLLER_URL' | 'ML_CONTROLLER_SECRET' | 'LIVE_EXECUTION_SHADOW_CLIENT_ENABLED'>> {}

export interface ExecutionGatewayKeepWarmReceipt {
  last_ok_ms: number | null
  last_attempt_ms: number
  status: 'ok' | 'error' | 'unknown' | 'skipped'
  reason: string
  gateway_status?: string
  elapsed_ms?: number
  phase: ExecutionGatewayKeepWarmPhase
}

export interface ExecutionGatewayKeepWarmResult {
  status: 'ok' | 'throttled' | 'backoff' | 'skipped' | 'error' | 'unknown'
  reason: string
  gatewayStatus?: string
  elapsedMs?: number
}

function truthy(value: unknown): boolean {
  return ['1', 'true', 'yes', 'enabled', 'on'].includes(String(value ?? '').trim().toLowerCase())
}

export function twMinuteOfDay(nowMs: number): number {
  const tw = new Date(nowMs + 8 * 3600_000)
  return tw.getUTCHours() * 60 + tw.getUTCMinutes()
}

export function isInExecutionGatewayKeepWarmWindow(
  phase: ExecutionGatewayKeepWarmPhase,
  nowMs: number,
): boolean {
  const minute = twMinuteOfDay(nowMs)
  if (phase === 'premarket') {
    return minute >= EXECUTION_GATEWAY_KEEPWARM_PREMARKET_START_TW_MINUTE
      && minute < EXECUTION_GATEWAY_KEEPWARM_OPEN_TW_MINUTE
  }
  return minute >= EXECUTION_GATEWAY_KEEPWARM_OPEN_TW_MINUTE
    && minute <= EXECUTION_GATEWAY_KEEPWARM_CLOSE_TW_MINUTE
}

async function readReceipt(kv: Pick<KVNamespace, 'get'> | undefined): Promise<ExecutionGatewayKeepWarmReceipt | null> {
  if (!kv) return null
  try {
    const raw = await kv.get(EXECUTION_GATEWAY_KEEPWARM_KV_KEY, 'json')
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null
    const record = raw as Record<string, unknown>
    return {
      last_ok_ms: typeof record.last_ok_ms === 'number' && Number.isFinite(record.last_ok_ms) ? record.last_ok_ms : null,
      last_attempt_ms: typeof record.last_attempt_ms === 'number' && Number.isFinite(record.last_attempt_ms) ? record.last_attempt_ms : 0,
      status: (record.status as ExecutionGatewayKeepWarmReceipt['status']) ?? 'unknown',
      reason: String(record.reason ?? ''),
      gateway_status: typeof record.gateway_status === 'string' ? record.gateway_status : undefined,
      elapsed_ms: typeof record.elapsed_ms === 'number' ? record.elapsed_ms : undefined,
      phase: record.phase === 'premarket' ? 'premarket' : 'intraday',
    }
  } catch {
    return null
  }
}

async function writeReceipt(
  kv: Pick<KVNamespace, 'put'> | undefined,
  receipt: ExecutionGatewayKeepWarmReceipt,
): Promise<void> {
  if (!kv) return
  try {
    await kv.put(EXECUTION_GATEWAY_KEEPWARM_KV_KEY, JSON.stringify(receipt), { expirationTtl: 86_400 })
  } catch {
    // Keep-warm telemetry must never break premarket or intraday trading flows.
  }
}

export async function maybeKeepWarmExecutionGateway(
  env: ExecutionGatewayKeepWarmEnv,
  options: {
    phase: ExecutionGatewayKeepWarmPhase
    nowMs?: number
    force?: boolean
    fetchFn?: typeof fetch
  },
): Promise<ExecutionGatewayKeepWarmResult> {
  if (!truthy(env.LIVE_EXECUTION_SHADOW_CLIENT_ENABLED)) {
    return { status: 'skipped', reason: 'execution_shadow_client_disabled' }
  }
  const controllerUrl = env.ML_CONTROLLER_URL?.trim().replace(/\/$/, '')
  const controllerToken = env.ML_CONTROLLER_SECRET?.trim()
  if (!controllerUrl || !controllerToken) {
    return { status: 'skipped', reason: 'execution_gateway_keepwarm_config_incomplete' }
  }
  const nowMs = options.nowMs ?? Date.now()
  if (!options.force && !isInExecutionGatewayKeepWarmWindow(options.phase, nowMs)) {
    return { status: 'skipped', reason: `outside_${options.phase}_keepwarm_window` }
  }

  const prev = await readReceipt(env.KV)
  if (!options.force && prev) {
    if (prev.last_ok_ms != null && nowMs >= prev.last_ok_ms && nowMs - prev.last_ok_ms < EXECUTION_GATEWAY_KEEPWARM_INTERVAL_MS) {
      return { status: 'throttled', reason: 'execution_gateway_recently_warmed' }
    }
    if (prev.last_attempt_ms > 0 && nowMs >= prev.last_attempt_ms && nowMs - prev.last_attempt_ms < EXECUTION_GATEWAY_KEEPWARM_FAILURE_BACKOFF_MS) {
      return { status: 'backoff', reason: 'execution_gateway_keepwarm_failure_backoff' }
    }
  }

  const fetchImpl = options.fetchFn ?? globalThis.fetch
  const startedAt = Date.now()
  try {
    const response = await fetchImpl(`${controllerUrl}/finlab/execution/gateway-health`, {
      method: 'GET',
      headers: { 'X-Controller-Token': controllerToken },
      signal: AbortSignal.timeout(EXECUTION_GATEWAY_KEEPWARM_TIMEOUT_MS),
    })
    const elapsedMs = Math.max(0, Date.now() - startedAt)
    const payload = await response.json().catch(() => ({})) as Record<string, unknown>
    if (!response.ok) {
      const reason = `execution_gateway_keepwarm_http_${response.status}`
      await writeReceipt(env.KV, {
        last_ok_ms: prev?.last_ok_ms ?? null,
        last_attempt_ms: nowMs,
        status: 'error',
        reason,
        elapsed_ms: elapsedMs,
        phase: options.phase,
      })
      return { status: 'error', reason, elapsedMs }
    }
    const relayStatus = String(payload.status ?? 'unknown').trim().toLowerCase()
    const reason = String(payload.reason ?? 'execution_gateway_health_unknown')
    if (relayStatus === 'ok') {
      const gatewayStatus = typeof payload.gateway_status === 'string' ? payload.gateway_status : 'unknown'
      await writeReceipt(env.KV, {
        last_ok_ms: nowMs,
        last_attempt_ms: nowMs,
        status: 'ok',
        reason,
        gateway_status: gatewayStatus,
        elapsed_ms: elapsedMs,
        phase: options.phase,
      })
      return { status: 'ok', reason, gatewayStatus, elapsedMs }
    }
    if (relayStatus === 'skipped') {
      await writeReceipt(env.KV, {
        last_ok_ms: prev?.last_ok_ms ?? null,
        last_attempt_ms: nowMs,
        status: 'skipped',
        reason,
        elapsed_ms: elapsedMs,
        phase: options.phase,
      })
      return { status: 'skipped', reason, elapsedMs }
    }
    const mappedStatus = relayStatus === 'unknown' ? 'unknown' : 'error'
    await writeReceipt(env.KV, {
      last_ok_ms: prev?.last_ok_ms ?? null,
      last_attempt_ms: nowMs,
      status: mappedStatus,
      reason,
      elapsed_ms: elapsedMs,
      phase: options.phase,
    })
    return { status: mappedStatus, reason, elapsedMs }
  } catch (error) {
    const elapsedMs = Math.max(0, Date.now() - startedAt)
    const errorName = error instanceof Error ? error.name : 'Error'
    const reason = `execution_gateway_keepwarm_${errorName}`
    await writeReceipt(env.KV, {
      last_ok_ms: prev?.last_ok_ms ?? null,
      last_attempt_ms: nowMs,
      status: 'unknown',
      reason,
      elapsed_ms: elapsedMs,
      phase: options.phase,
    })
    return { status: 'unknown', reason, elapsedMs }
  }
}
