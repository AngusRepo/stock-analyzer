/**
 * l4BetaReferenceAlert.ts - Operator alert for L4 beta reference anomalies (board#667).
 *
 * Kept outside the native Paper bundle (depends on operatorAlert.ts). Never throws:
 * alerting failures must never disrupt pipeline callback acceptance or continuation.
 */
import {
  operatorAlertEventKey,
  sendOperatorAlertOnce,
  type OperatorAlertEnv,
  type OperatorAlertResult,
} from './operatorAlert'

export type L4BetaReferenceStatus = 'ok' | 'd1_load_failed' | 'reference_unavailable'

export interface L4BetaReferencePayload {
  status?: string | null
  symbol?: string | null
  load_error?: string | null
  observations?: number | null
  beta_arm_ids?: unknown
}

const SYMBOL_RE = /^00[0-9]{2,4}$/
const ERROR_CLASS_RE = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/
const ARM_ID_RE = /^[A-Za-z0-9._-]{1,48}$/
const STATUS_RE = /^[a-z0-9_]{1,48}$/

function sanitizeSymbol(raw: unknown): string {
  const s = typeof raw === 'string' ? raw.trim() : ''
  return SYMBOL_RE.test(s) ? s : '0050'
}

function sanitizeErrorClass(raw: unknown): string | null {
  const s = typeof raw === 'string' ? raw.trim() : ''
  return ERROR_CLASS_RE.test(s) ? s : null
}

function sanitizeArmIds(raw: unknown): string {
  if (!Array.isArray(raw)) return '未知'
  const clean = raw
    .filter((item): item is string => typeof item === 'string')
    .map(item => item.trim())
    .filter(item => ARM_ID_RE.test(item))
  return clean.length > 0 ? clean.join(',') : '未知'
}

function sanitizeObservations(raw: unknown): number {
  const n = typeof raw === 'number' && Number.isFinite(raw) ? Math.floor(raw) : 0
  return n >= 0 ? n : 0
}

export function formatL4BetaReferenceAlertMessage(
  runDate: string,
  payload: L4BetaReferencePayload,
): string {
  const symbol = sanitizeSymbol(payload.symbol)
  const status = typeof payload.status === 'string' && STATUS_RE.test(payload.status.trim())
    ? payload.status.trim()
    : 'unknown'
  const armIds = sanitizeArmIds(payload.beta_arm_ids)
  const loadError = sanitizeErrorClass(payload.load_error)
  const observations = sanitizeObservations(payload.observations)

  if (status === 'd1_load_failed') {
    const reason = loadError ?? 'unknown'
    return `L4 β 參考（${symbol}）D1 讀取失敗：${runDate}；β 臂（${armIds}）照常；原因 ${reason}`
  }
  if (status === 'reference_unavailable') {
    const reason = loadError ? `${loadError} / observations=${observations}` : `observations=${observations}`
    return `L4 β 參考（${symbol}）封存資料不可用：${runDate}；β 臂（${armIds}）今天停新買；原因 ${reason}`
  }
  const reason = loadError ?? `observations=${observations}`
  return `L4 β 參考（${symbol}）狀態異常（${status}）：${runDate}；β 臂（${armIds}）今天停新買；原因 ${reason}`
}

export async function sendL4BetaReferenceAlertIfNeeded(
  env: OperatorAlertEnv,
  runDate: string,
  betaReference: unknown,
): Promise<OperatorAlertResult | 'skipped' | 'not_sent:deferred' | 'not_sent:alert_exception'> {
  if (!betaReference || typeof betaReference !== 'object' || Array.isArray(betaReference)) {
    return 'skipped'
  }
  const payload = betaReference as L4BetaReferencePayload
  const rawStatus = typeof payload.status === 'string' ? payload.status.trim() : ''
  if (!rawStatus || rawStatus === 'ok') {
    return 'skipped'
  }
  const safeStatus = STATUS_RE.test(rawStatus) ? rawStatus : 'unknown'
  const safeDate = typeof runDate === 'string' && runDate.trim() ? runDate.trim().slice(0, 10) : 'unknown'
  try {
    const key = await operatorAlertEventKey('l4-beta-reference', `${safeDate}:${safeStatus}`)
    const message = formatL4BetaReferenceAlertMessage(safeDate, payload)
    return await sendOperatorAlertOnce(env, key, 'l4-beta-reference', message)
  } catch (error) {
    console.warn(
      '[L4BetaReferenceAlert] alert delivery threw (non-fatal):',
      error instanceof Error ? error.name : typeof error,
    )
    return 'not_sent:alert_exception'
  }
}
