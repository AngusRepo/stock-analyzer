/**
 * Card #964 (W3): Intraday heartbeat monitor for `live-intake` (09:00-13:30 TW).
 *
 * Called from the existing `intraday-check` heartbeat (never self-reported by `live-intake`),
 * and kept outside the native Paper bundle so release identity stays `reuse`.
 *
 * Rule (SPEC W3):
 * On an open trading day when Live intake is active, if 3 consecutive 1-minute passes fail to
 * complete successfully (timeout, error, or never called), emit 1 alert (Discord + ops log)
 * carrying only trading date, missed pass count, and reason (zero account numbers or amounts).
 */

import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { writeSystemLog } from './notify'
import { sendOperatorAlertBestEffort, type OperatorAlertEnv } from './operatorAlert'
import {
  freezeFlowRouting,
  routedQueryFirst,
  type DualSqlSpec,
  type FlowRoutingContext,
} from './pgNativeRouting'

export const LIVE_INTAKE_HEARTBEAT_CONTROL_SQL: DualSqlSpec = {
  id: 'exec.live_intake_heartbeat.latest_control_action',
  d1Sql: 'SELECT action FROM live_submission_control_v1 ORDER BY sequence DESC LIMIT 1',
  pgSql: 'SELECT action FROM execution.live_submission_control_v1 ORDER BY sequence DESC LIMIT 1',
}

export const LIVE_INTAKE_HEARTBEAT_LEASE_SQL: DualSqlSpec = {
  id: 'exec.live_intake_heartbeat.lease_last_success',
  d1Sql: "SELECT last_success_at FROM live_intake_lease_v1 WHERE lease_key='live_intake_runner' LIMIT 1",
  pgSql: "SELECT last_success_at FROM execution.live_intake_lease_v1 WHERE lease_key = 'live_intake_runner' LIMIT 1",
}

export const LIVE_INTAKE_HEARTBEAT_KV_KEY = 'live:intake:heartbeat:v1'
export const LIVE_INTAKE_HEARTBEAT_ALERT_PREFIX = 'live:intake:heartbeat_alert:v1:'
export const LIVE_INTAKE_MISSED_THRESHOLD = 3

export interface LiveIntakeHeartbeatRecord {
  day: string
  enabled: boolean
  last_success_at: string | null
  last_attempt_at: string
  last_status: string
  consecutive_failures: number
  last_reason?: string | null
}

export interface LiveIntakeHeartbeatCheckResult {
  status:
    | 'outside_session'
    | 'not_trading_day'
    | 'disabled'
    | 'inactive'
    | 'ok'
    | 'alerted'
    | 'stalled_already_alerted'
  alerted: boolean
  missedPasses: number
  reason?: string
}

export interface LiveIntakeHeartbeatDeps {
  now?: Date
  sendAlert?: (env: OperatorAlertEnv, source: string, message: string) => Promise<unknown>
  writeOpsLog?: (db: D1Database, level: 'info' | 'warn' | 'error', cronName: string, message: string, meta?: Record<string, unknown>) => Promise<void>
  readExecutionControlAndLease?: (env: Bindings) => Promise<{
    controlOpen: boolean
    leaseLastSuccessAt: string | null
  }>
}

function twParts(date: Date): { day: string; weekday: number; hour: number; minute: number; twMinutes: number } {
  const shifted = new Date(date.getTime() + 8 * 3600_000)
  const day = shifted.toISOString().slice(0, 10)
  const weekday = shifted.getUTCDay()
  const hour = shifted.getUTCHours()
  const minute = shifted.getUTCMinutes()
  return { day, weekday, hour, minute, twMinutes: hour * 60 + minute }
}

function sessionOpenUtcMs(twDay: string): number {
  return Date.parse(`${twDay}T09:00:00+08:00`)
}

function parseIsoMs(raw: string | null | undefined): number | null {
  if (!raw || typeof raw !== 'string') return null
  const ms = Date.parse(raw)
  return Number.isFinite(ms) ? ms : null
}

function sameTwDay(iso: string | null | undefined, twDay: string): boolean {
  const ms = parseIsoMs(iso)
  if (ms === null) return false
  return twParts(new Date(ms)).day === twDay
}

export async function recordLiveIntakeHeartbeat(
  kv: Pick<KVNamespace, 'get' | 'put'>,
  outcome: {
    now?: Date
    status: 'ok' | 'idle' | 'already_running' | 'blocked' | 'error' | 'timeout'
    mode?: string
    expired_lease_takeover?: boolean
    time_budget_exceeded?: boolean
    remaining_unsent_count?: number
    reason?: string | null
  },
): Promise<LiveIntakeHeartbeatRecord> {
  const now = outcome.now ?? new Date()
  const { day } = twParts(now)
  const nowIso = now.toISOString()
  const passMode = outcome.mode ?? 'normal'
  const isTakeover = Boolean(outcome.expired_lease_takeover) || passMode === 'reconcile_only'
  const budgetTimeoutWithUnsent = Boolean(outcome.time_budget_exceeded) && (Number(outcome.remaining_unsent_count ?? 0) > 0)
  const effectiveStatus = budgetTimeoutWithUnsent ? 'timeout' : outcome.status

  let prev: LiveIntakeHeartbeatRecord | null = null
  try {
    const raw = await kv.get(LIVE_INTAKE_HEARTBEAT_KV_KEY)
    if (raw) prev = JSON.parse(raw) as LiveIntakeHeartbeatRecord
  } catch {
    prev = null
  }
  const sameDayPrev = prev && prev.day === day ? prev : null

  let record: LiveIntakeHeartbeatRecord
  if (effectiveStatus === 'idle') {
    record = {
      day,
      enabled: false,
      last_success_at: sameDayPrev?.last_success_at ?? null,
      last_attempt_at: nowIso,
      last_status: 'idle',
      consecutive_failures: 0,
      last_reason: outcome.reason ?? 'live_intake_disabled',
    }
  } else if (effectiveStatus === 'already_running') {
    // F2: already_running MUST NOT advance last_success_at or reset consecutive_failures.
    record = {
      day,
      enabled: sameDayPrev?.enabled ?? true,
      last_success_at: sameDayPrev?.last_success_at ?? null,
      last_attempt_at: nowIso,
      last_status: 'already_running',
      consecutive_failures: sameDayPrev?.consecutive_failures ?? 0,
      last_reason: outcome.reason ?? 'already_running',
    }
  } else if (effectiveStatus === 'ok' && passMode === 'normal' && !isTakeover) {
    // F2 + R3: ONLY a normal-mode completed non-takeover pass (with 0 budget-skipped unsent orders)
    // counts as success and resets failures.
    record = {
      day,
      enabled: true,
      last_success_at: nowIso,
      last_attempt_at: nowIso,
      last_status: 'ok',
      consecutive_failures: 0,
      last_reason: outcome.reason ?? null,
    }
  } else if (effectiveStatus === 'ok' && (isTakeover || passMode !== 'normal')) {
    // F2: Takeover (reconcile_only) or non-normal pass MUST NOT count as success or reset failure counters.
    record = {
      day,
      enabled: true,
      last_success_at: sameDayPrev?.last_success_at ?? null,
      last_attempt_at: nowIso,
      last_status: isTakeover ? 'reconcile_only' : passMode,
      consecutive_failures: sameDayPrev?.consecutive_failures ?? 0,
      last_reason: outcome.reason ?? (isTakeover ? 'expired_lease_takeover_reconcile_only' : passMode),
    }
  } else {
    record = {
      day,
      enabled: true,
      last_success_at: sameDayPrev?.last_success_at ?? null,
      last_attempt_at: nowIso,
      last_status: effectiveStatus,
      consecutive_failures: (sameDayPrev?.consecutive_failures ?? 0) + 1,
      last_reason: outcome.reason ?? (budgetTimeoutWithUnsent ? 'pass_time_budget_exceeded_unsent_remaining' : effectiveStatus),
    }
  }

  await kv.put(LIVE_INTAKE_HEARTBEAT_KV_KEY, JSON.stringify(record), { expirationTtl: 3 * 86400 })
  return record
}

async function defaultReadExecutionControlAndLease(
  env: Bindings,
  routing?: FlowRoutingContext,
): Promise<{
  controlOpen: boolean
  leaseLastSuccessAt: string | null
}> {
  let ctx: FlowRoutingContext
  try {
    ctx = routing ?? await freezeFlowRouting(env, ['execution'])
  } catch {
    return { controlOpen: false, leaseLastSuccessAt: null }
  }
  const engine = ctx.getEngine('execution')
  let db: D1Database | null = null
  if (engine === 'd1') {
    try {
      db = databaseForDataDomain(env, 'execution')
    } catch {
      return { controlOpen: false, leaseLastSuccessAt: null }
    }
    if (!db || typeof (db as { prepare?: unknown }).prepare !== 'function') {
      return { controlOpen: false, leaseLastSuccessAt: null }
    }
  }
  let controlOpen = false
  let leaseLastSuccessAt: string | null = null
  try {
    const ctrl = await routedQueryFirst<{ action?: string }>({
      domain: 'execution',
      db: db as D1Database,
      routing: ctx,
      sql: LIVE_INTAKE_HEARTBEAT_CONTROL_SQL,
    })
    controlOpen = ctrl?.action === 'resume'
  } catch {
    controlOpen = false
  }
  try {
    const lease = await routedQueryFirst<{ last_success_at?: string | null }>({
      domain: 'execution',
      db: db as D1Database,
      routing: ctx,
      sql: LIVE_INTAKE_HEARTBEAT_LEASE_SQL,
    })
    leaseLastSuccessAt = typeof lease?.last_success_at === 'string' ? lease.last_success_at : null
  } catch {
    leaseLastSuccessAt = null
  }
  return { controlOpen, leaseLastSuccessAt }
}

/**
 * Independent intraday heartbeat check called by `intraday-check` (09:00-13:30 TW).
 * Alerts ONCE when 3 consecutive passes fail or are missed (timeout, error, or not called).
 */
export async function checkLiveIntakeIntradayHeartbeat(
  env: Bindings,
  deps: LiveIntakeHeartbeatDeps = {},
): Promise<LiveIntakeHeartbeatCheckResult> {
  const now = deps.now ?? new Date()
  const { day, weekday, twMinutes } = twParts(now)

  // Only monitor during TW continuous session 09:00-13:30 on weekdays.
  if (weekday === 0 || weekday === 6) {
    return { status: 'not_trading_day', alerted: false, missedPasses: 0 }
  }
  if (twMinutes < 9 * 60 || twMinutes > 13 * 60 + 30) {
    return { status: 'outside_session', alerted: false, missedPasses: 0 }
  }
  const holiday = await env.KV.get(`holiday:${day}`).catch(() => null)
  if (holiday) {
    return { status: 'not_trading_day', alerted: false, missedPasses: 0 }
  }

  let heartbeat: LiveIntakeHeartbeatRecord | null = null
  try {
    const raw = await env.KV.get(LIVE_INTAKE_HEARTBEAT_KV_KEY)
    if (raw) heartbeat = JSON.parse(raw) as LiveIntakeHeartbeatRecord
  } catch {
    heartbeat = null
  }
  const todayHeartbeat = heartbeat && heartbeat.day === day ? heartbeat : null

  const readExec = deps.readExecutionControlAndLease ?? defaultReadExecutionControlAndLease
  const execState = await readExec(env).catch(() => ({ controlOpen: false, leaseLastSuccessAt: null }))

  // If live-intake explicitly reported idle (LIVE_INTAKE_ENABLED off) and control is not open, do not alert.
  if (todayHeartbeat && todayHeartbeat.enabled === false && !execState.controlOpen) {
    return { status: 'disabled', alerted: false, missedPasses: 0 }
  }
  // Only alert on trading days where live-intake is active (control open or enabled heartbeat today).
  const liveActive = execState.controlOpen || Boolean(todayHeartbeat?.enabled)
  if (!liveActive) {
    return { status: 'inactive', alerted: false, missedPasses: 0 }
  }

  const candidateTimestamps = [
    todayHeartbeat?.last_success_at,
    sameTwDay(execState.leaseLastSuccessAt, day) ? execState.leaseLastSuccessAt : null,
  ]
    .map((ts) => parseIsoMs(ts))
    .filter((ms): ms is number => ms !== null)

  const latestSuccessMs = candidateTimestamps.length > 0 ? Math.max(...candidateTimestamps) : null
  const nowMs = now.getTime()
  const openMs = sessionOpenUtcMs(day)
  const elapsedMinutes = latestSuccessMs !== null
    ? Math.floor((nowMs - latestSuccessMs) / 60_000)
    : Math.floor((nowMs - openMs) / 60_000)
  const consecutiveFailures = todayHeartbeat?.consecutive_failures ?? 0
  const missedPasses = Math.max(0, elapsedMinutes, consecutiveFailures)

  const alertKey = `${LIVE_INTAKE_HEARTBEAT_ALERT_PREFIX}${day}`
  const incidentId = latestSuccessMs !== null ? new Date(latestSuccessMs).toISOString() : 'none_today'

  if (missedPasses < LIVE_INTAKE_MISSED_THRESHOLD) {
    // Recovered or healthy: clear any prior stall latch so a later outage alerts cleanly.
    const existingLatch = await env.KV.get(alertKey).catch(() => null)
    if (existingLatch) {
      await env.KV.delete?.(alertKey)?.catch(() => undefined)
    }
    return { status: 'ok', alerted: false, missedPasses }
  }

  const existingLatch = await env.KV.get(alertKey).catch(() => null)
  if (existingLatch === incidentId) {
    return { status: 'stalled_already_alerted', alerted: false, missedPasses }
  }

  // Claim latch before alert I/O so subsequent 1-minute intraday-check ticks do not double-alert.
  await env.KV.put(alertKey, incidentId, { expirationTtl: 86400 }).catch(() => undefined)

  const lastStatus = todayHeartbeat?.last_status ?? 'not_called'
  const lastReason = todayHeartbeat?.last_reason ?? (latestSuccessMs === null ? 'no_success_since_open' : 'missed_consecutive_passes')
  const safeReason = String(lastReason).replace(/[^A-Za-z0-9_.:-]/g, '_').slice(0, 120)
  const reasonZhMap: Record<string, string> = {
    live_trial_conflicts_with_formal_mode: '試單開關與正式實盤模式衝突（買賣皆停）',
    live_trial_disabled: '試單開關未啟用（進入降級只賣）',
    trial_authorization_changed_since_resume: '試單授權已變更尚未重開（進入降級只賣）',
    trial_authorization_not_started: '試單尚未到開始日（買停、賣照送）',
    pass_time_budget_exceeded_unsent_remaining: '單輪 45 秒逾時且尚有未送出委託',
  }
  const reasonZh = reasonZhMap[safeReason]
  const reasonDisplay = reasonZh ? `${safeReason}（${reasonZh}）` : safeReason

  const message = [
    `⚠️ Live Intake 盤中心跳告警（連續 ${missedPasses} 輪未成功執行）`,
    `交易日：${day}`,
    `最後狀態：${lastStatus}（原因：${reasonDisplay}）`,
    `最後成功時間：${latestSuccessMs !== null ? new Date(latestSuccessMs).toISOString() : '今日尚無成功紀錄'}`,
  ].join('\n')

  const sendAlert = deps.sendAlert ?? sendOperatorAlertBestEffort
  await sendAlert(env as OperatorAlertEnv, 'live-intake-heartbeat', message).catch(() => undefined)

  const writeOps = deps.writeOpsLog ?? writeSystemLog
  try {
    const opsDb = databaseForDataDomain(env, 'ops')
    if (opsDb && typeof (opsDb as { prepare?: unknown }).prepare === 'function') {
      await writeOps(opsDb, 'warn', 'live-intake-heartbeat', `live-intake missed ${missedPasses} consecutive passes`, {
        day,
        missed_passes: missedPasses,
        last_status: lastStatus,
        reason: safeReason,
      })
    }
  } catch {
    // Never fail intraday-check due to ops log error.
  }

  return { status: 'alerted', alerted: true, missedPasses, reason: safeReason }
}
