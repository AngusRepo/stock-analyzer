/**
 * Card #964 (W2 + CR r1 F1/F2): Worker scheduler trigger helpers for `live-intake` and `live-intake-close`.
 *
 * Forwards Cloud Scheduler triggers to ml-controller `POST /live/intake/run` with
 * `X-Controller-Token`, enforces the 09:00-13:30 TW continuous window on `live-intake`,
 * records heartbeat outcomes (mode + takeover-aware) into KV for the independent
 * `intraday-check` monitor (W3/F2), and alerts + throws on any non-ok/non-idle close pass (F1).
 * Never touches Paper trading flow or native Paper bundle inputs.
 */

import type { Bindings } from '../types'
import { recordLiveIntakeHeartbeat } from './liveIntakeHeartbeat'
import { sendOperatorAlertBestEffort, type OperatorAlertEnv } from './operatorAlert'

export type LiveIntakeTriggerMode = 'normal' | 'close'
export const LIVE_INTAKE_CLOSE_ALERT_PREFIX = 'live:intake:close_alert:v1:'

export interface LiveIntakeTriggerOptions {
  mode: LiveIntakeTriggerMode
  force?: boolean
  now?: Date
  fetchFn?: typeof fetch
  timeoutMs?: number
  sendAlert?: (env: OperatorAlertEnv, source: string, message: string) => Promise<unknown>
}

function twDay(now: Date): string {
  return new Date(now.getTime() + 8 * 3600_000).toISOString().slice(0, 10)
}

function isTwContinuousSessionMinute(now: Date): boolean {
  const shifted = new Date(now.getTime() + 8 * 3600_000)
  const h = shifted.getUTCHours()
  const m = shifted.getUTCMinutes()
  return h >= 9 && (h < 13 || (h === 13 && m <= 30))
}

async function resolveContinuousCloseHhMm(env: Bindings): Promise<string> {
  if (env.KV) {
    try {
      const raw = await env.KV.get('trading:live_config')
      if (raw) {
        const parsed = JSON.parse(raw) as { session?: { continuous_close?: unknown } }
        const closeVal = typeof parsed?.session?.continuous_close === 'string'
          ? parsed.session.continuous_close.trim()
          : ''
        if (/^\d{2}:\d{2}$/.test(closeVal)) {
          return closeVal
        }
      }
    } catch {
      // Fall back to default TW continuous close 13:30.
    }
  }
  return '13:30'
}

function isBeforeTwContinuousClose(now: Date, closeHhMm: string): boolean {
  const day = twDay(now)
  const closeUtcMs = Date.parse(`${day}T${closeHhMm}:00+08:00`)
  if (!Number.isFinite(closeUtcMs)) return false
  return now.getTime() < closeUtcMs
}

function sanitizeAlertCode(raw: string | null | undefined): string {
  const cleaned = String(raw ?? 'unknown').replace(/[^A-Za-z0-9_.:-]/g, '_').slice(0, 120)
  return cleaned || 'unknown'
}

async function emitCloseFailureAlertOnce(
  env: Bindings,
  now: Date,
  reason: string,
  sendAlertOption?: (env: OperatorAlertEnv, source: string, message: string) => Promise<unknown>,
): Promise<void> {
  const day = twDay(now)
  const safeReason = sanitizeAlertCode(reason)
  const dedupeKey = `${LIVE_INTAKE_CLOSE_ALERT_PREFIX}${day}:${safeReason}`
  if (env.KV) {
    const existing = await env.KV.get(dedupeKey).catch(() => null)
    if (existing) return
    await env.KV.put(dedupeKey, now.toISOString(), { expirationTtl: 86400 }).catch(() => undefined)
  }
  const message = [
    '⚠️ Live Intake 收盤對帳（close pass）失敗',
    `交易日：${day}`,
    `原因：${safeReason}`,
  ].join('\n')
  const sendAlert = sendAlertOption ?? sendOperatorAlertBestEffort
  await sendAlert(env as OperatorAlertEnv, 'live-intake-close', message).catch(() => undefined)
}

export async function runLiveIntakeTriggerTask(
  env: Bindings,
  options: LiveIntakeTriggerOptions,
): Promise<string> {
  const now = options.now ?? new Date()
  if (options.mode === 'normal' && !options.force && !isTwContinuousSessionMinute(now)) {
    return 'SKIPPED: 非台股連續交易時段 (09:00-13:30 TW)，請加 force=1'
  }
  // R5: Reject mode=close BEFORE continuous_close (default 13:30 TW from trading:live_config)
  // WITHOUT calling controller or mutating any orders; force=1 MUST NOT bypass this guard!
  if (options.mode === 'close') {
    const closeHhMm = await resolveContinuousCloseHhMm(env)
    if (isBeforeTwContinuousClose(now, closeHhMm)) {
      throw new Error(`live_intake_close_rejected:close_pass_before_continuous_close:${closeHhMm}`)
    }
  }

  const base = env.ML_CONTROLLER_URL?.trim().replace(/\/$/, '')
  const token = env.ML_CONTROLLER_SECRET?.trim()
  if (!base || !token) {
    if (options.mode === 'normal' && env.KV) {
      await recordLiveIntakeHeartbeat(env.KV, { now, status: 'error', mode: 'normal', reason: 'controller_config_missing' }).catch(() => undefined)
    } else if (options.mode === 'close') {
      await emitCloseFailureAlertOnce(env, now, 'controller_config_missing', options.sendAlert)
    }
    throw new Error('live_intake_controller_config_missing')
  }

  const fetchFn = options.fetchFn ?? fetch
  const timeoutMs = options.timeoutMs ?? 55_000

  let response: Response
  try {
    response = await fetchFn(`${base}/live/intake/run`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Controller-Token': token,
      },
      body: JSON.stringify({ mode: options.mode }),
      signal: AbortSignal.timeout(timeoutMs),
    })
  } catch (error) {
    const isTimeout = error instanceof Error && (error.name === 'TimeoutError' || error.name === 'AbortError')
    const status = isTimeout ? 'timeout' : 'error'
    const reason = isTimeout ? 'controller_timeout' : `controller_fetch_failed:${error instanceof Error ? error.name : 'unknown'}`
    if (options.mode === 'normal' && env.KV) {
      await recordLiveIntakeHeartbeat(env.KV, { now, status, mode: 'normal', reason }).catch(() => undefined)
    } else if (options.mode === 'close') {
      await emitCloseFailureAlertOnce(env, now, reason, options.sendAlert)
    }
    throw new Error(`live_intake_${reason}`)
  }

  if (!response.ok) {
    const reason = `controller_http_${response.status}`
    if (options.mode === 'normal' && env.KV) {
      await recordLiveIntakeHeartbeat(env.KV, { now, status: 'error', mode: 'normal', reason }).catch(() => undefined)
    } else if (options.mode === 'close') {
      await emitCloseFailureAlertOnce(env, now, reason, options.sendAlert)
    }
    throw new Error(`live_intake_${reason}`)
  }

  let payload: {
    status?: string
    mode?: string
    reason?: string | null
    time_budget_exceeded?: boolean
    remaining_unsent_count?: number
    expired_lease_takeover?: boolean
    counts?: Record<string, number>
  }
  try {
    payload = await response.json() as typeof payload
  } catch {
    const reason = 'controller_invalid_json'
    if (options.mode === 'normal' && env.KV) {
      await recordLiveIntakeHeartbeat(env.KV, { now, status: 'error', mode: 'normal', reason }).catch(() => undefined)
    } else if (options.mode === 'close') {
      await emitCloseFailureAlertOnce(env, now, reason, options.sendAlert)
    }
    throw new Error(`live_intake_${reason}`)
  }

  const passStatus = String(payload?.status ?? 'error')
  const passMode = String(payload?.mode ?? options.mode)
  const reason = payload?.reason ?? null
  const takeover = Boolean(payload?.expired_lease_takeover)
  const timeBudgetExceeded = Boolean(payload?.time_budget_exceeded)
  const remainingUnsentCount = Math.max(0, Number(payload?.remaining_unsent_count ?? 0) || 0)

  if (options.mode === 'normal' && env.KV) {
    // R3: time_budget_exceeded with remaining unsent orders MUST NOT count as success.
    const timedOutWithUnsent = timeBudgetExceeded && remainingUnsentCount > 0
    const hbStatus = timedOutWithUnsent || passStatus === 'timeout'
      ? 'timeout'
      : (passStatus === 'ok' || passStatus === 'idle' || passStatus === 'already_running' || passStatus === 'blocked')
        ? passStatus
        : 'error'
    await recordLiveIntakeHeartbeat(env.KV, {
      now,
      status: hbStatus,
      mode: passMode,
      expired_lease_takeover: takeover,
      time_budget_exceeded: timeBudgetExceeded,
      remaining_unsent_count: remainingUnsentCount,
      reason: timedOutWithUnsent ? (reason ?? 'pass_time_budget_exceeded_unsent_remaining') : reason,
    }).catch(() => undefined)
  }

  // F1: close pass MUST fail + emit 1 alert whenever result is NOT 'ok' or 'idle'.
  if (options.mode === 'close' && passStatus !== 'ok' && passStatus !== 'idle') {
    const failReason = reason ? `${passStatus}:${reason}` : passStatus
    await emitCloseFailureAlertOnce(env, now, failReason, options.sendAlert)
    throw new Error(`live_intake_close_failed:${sanitizeAlertCode(failReason)}`)
  }

  const counts = payload?.counts ?? {}
  return JSON.stringify({
    status: passStatus,
    mode: passMode,
    reason,
    time_budget_exceeded: timeBudgetExceeded,
    remaining_unsent_count: remainingUnsentCount,
    expired_lease_takeover: takeover,
    counts,
  })
}
