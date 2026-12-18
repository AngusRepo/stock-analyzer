/**
 * l4HeldRiskLoadAlert.ts - operator alert when the L4 held-risk D1 read fell back to the sealed
 * capture (board#673). The plan itself is unchanged: live held-risk prices come from the capture.
 *
 * Kept outside the native Paper bundle (depends on operatorAlert.ts). Never throws: an alert
 * failure must not change pipeline callback acceptance or continuation.
 */
import {
  operatorAlertEventKey,
  sendOperatorAlertOnce,
  type OperatorAlertEnv,
  type OperatorAlertResult,
} from './operatorAlert'

const STATUS_RE = /^[a-z0-9_]{1,48}$/
const ERROR_CODE_RE = /^[a-z0-9_]{1,32}$/

export function formatL4HeldRiskLoadAlertMessage(runDate: string, payload: Record<string, unknown>): string {
  const code = typeof payload.load_error === 'string' && ERROR_CODE_RE.test(payload.load_error) ? payload.load_error : 'unknown'
  const count = typeof payload.held_symbols === 'number' && Number.isInteger(payload.held_symbols) && payload.held_symbols >= 0
    ? payload.held_symbols : '?'
  return `L4 持股風控 D1 讀取失敗：${runDate}；${count} 檔候選外持股改用封存 capture 價格，配置照常；原因 ${code}`
}

export async function sendL4HeldRiskLoadAlertIfNeeded(
  env: OperatorAlertEnv,
  runDate: string,
  heldRiskLoad: unknown,
): Promise<OperatorAlertResult | 'skipped' | 'not_sent:deferred' | 'not_sent:alert_exception'> {
  if (!heldRiskLoad || typeof heldRiskLoad !== 'object' || Array.isArray(heldRiskLoad)) return 'skipped'
  const payload = heldRiskLoad as Record<string, unknown>
  const status = typeof payload.status === 'string' ? payload.status.trim() : ''
  if (!status || status === 'ok') return 'skipped'
  const safeStatus = STATUS_RE.test(status) ? status : 'unknown'
  const safeDate = typeof runDate === 'string' && runDate.trim() ? runDate.trim().slice(0, 10) : 'unknown'
  try {
    const key = await operatorAlertEventKey('l4-held-risk-load', `${safeDate}:${safeStatus}`)
    return await sendOperatorAlertOnce(env, key, 'l4-held-risk-load', formatL4HeldRiskLoadAlertMessage(safeDate, payload))
  } catch (error) {
    console.warn('[L4HeldRiskLoadAlert] alert threw (non-fatal):', error instanceof Error ? error.name : typeof error)
    return 'not_sent:alert_exception'
  }
}
