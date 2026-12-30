/**
 * l4ExtremeVolAdmissionAlert.ts - Operator alert when the daily pipeline's extreme-vol admission
 * gate (E*) is invalid for a non-statistical reason (schema/vol_definition mismatch, missing gate,
 * checksum/params/cost mismatch, stale labels; Card #1015 CR r3 #3).
 *
 * Normal statistical no-evidence outcomes (`insufficient_evidence`, `no_floor_lower_bound_positive`)
 * are intentionally excluded and never alert.
 *
 * Kept outside the native Paper bundle (depends on operatorAlert.ts). Never throws: an alert
 * failure must not disrupt pipeline callback acceptance or continuation.
 */
import {
  operatorAlertEventKey,
  sendOperatorAlertOnce,
  type OperatorAlertEnv,
  type OperatorAlertResult,
} from './operatorAlert'

export const NON_ALERT_EXTREME_VOL_REASONS: ReadonlySet<string> = new Set([
  'insufficient_evidence',
  'no_floor_lower_bound_positive',
])

const REASON_RE = /^[A-Za-z0-9_:-]{1,80}$/
const CHECKSUM_PREFIX_RE = /^[a-f0-9]{8,64}$/i

function sanitizeReason(raw: unknown): string {
  const s = typeof raw === 'string' ? raw.trim() : ''
  return REASON_RE.test(s) ? s : 'unknown'
}

export function extractAlertableExtremeVolReasons(raw: unknown): string[] {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return []
  const payload = raw as Record<string, unknown>
  const found = new Set<string>()

  // Form 1: compact alert payload `{ status: 'invalid', reasons: [...] }`
  if (payload.status === 'invalid' && Array.isArray(payload.reasons)) {
    for (const item of payload.reasons) {
      const reason = sanitizeReason(item)
      if (!NON_ALERT_EXTREME_VOL_REASONS.has(reason)) found.add(reason)
    }
  }

  // Form 2: raw extreme_vol_admission_summary `{ gates: [{ status: 'invalid', reason: '...' }] }`
  if (Array.isArray(payload.gates)) {
    for (const gate of payload.gates) {
      if (!gate || typeof gate !== 'object' || Array.isArray(gate)) continue
      const g = gate as Record<string, unknown>
      if (g.status !== 'invalid') continue
      const reason = sanitizeReason(g.reason)
      if (!NON_ALERT_EXTREME_VOL_REASONS.has(reason)) found.add(reason)
    }
  }

  // Form 3: raw extreme_vol_admission_summary `{ by_status: { blocked_gate_missing: N } }`
  // (CR r4 suggestion #3: predictions completely lacked extreme_vol_admission gate data)
  if (payload.by_status && typeof payload.by_status === 'object' && !Array.isArray(payload.by_status)) {
    const missingCount = (payload.by_status as Record<string, unknown>).blocked_gate_missing
    if (typeof missingCount === 'number' && Number.isFinite(missingCount) && missingCount > 0) {
      found.add('blocked_gate_missing')
    }
  }

  return Array.from(found).sort()
}

export function formatL4ExtremeVolAdmissionAlertMessage(
  runDate: string,
  reasons: readonly string[],
  payload: Record<string, unknown> = {},
): string {
  const reasonText = reasons.length > 0 ? reasons.join(',') : 'unknown'
  const extremeCount = typeof payload.extreme_names === 'number' && Number.isInteger(payload.extreme_names) && payload.extreme_names >= 0
    ? payload.extreme_names
    : null
  const checksums = Array.isArray(payload.calibration_checksums)
    ? payload.calibration_checksums
      .filter((item): item is string => typeof item === 'string' && CHECKSUM_PREFIX_RE.test(item.trim()))
      .map((item) => item.trim().slice(0, 16))
    : []
  const extraParts: string[] = []
  if (extremeCount !== null) extraParts.push(`高波動候選=${extremeCount}`)
  if (checksums.length > 0) extraParts.push(`表=${checksums.join(',')}`)
  const extraSuffix = extraParts.length > 0 ? `（${extraParts.join('，')}）` : ''
  return (
    `L4 高波動門檻表失效：${runDate}；高波動股今日一律不可買，其他股票照常；` +
    `原因 ${reasonText}${extraSuffix}。請檢查門檻表版本或設定是否完成切換。`
  )
}

export async function sendL4ExtremeVolAdmissionAlertIfNeeded(
  env: OperatorAlertEnv,
  runDate: string,
  extremeVolAdmission: unknown,
): Promise<OperatorAlertResult | 'skipped' | 'not_sent:deferred' | 'not_sent:alert_exception'> {
  const reasons = extractAlertableExtremeVolReasons(extremeVolAdmission)
  if (reasons.length === 0) return 'skipped'
  const payload = (extremeVolAdmission && typeof extremeVolAdmission === 'object' && !Array.isArray(extremeVolAdmission))
    ? (extremeVolAdmission as Record<string, unknown>)
    : {}
  const safeDate = typeof runDate === 'string' && runDate.trim() ? runDate.trim().slice(0, 10) : 'unknown'
  try {
    const key = await operatorAlertEventKey('l4-extreme-vol-admission', `${safeDate}:${reasons.join(',')}`)
    const message = formatL4ExtremeVolAdmissionAlertMessage(safeDate, reasons, payload)
    return await sendOperatorAlertOnce(env, key, 'l4-extreme-vol-admission', message)
  } catch (error) {
    console.warn(
      '[L4ExtremeVolAdmissionAlert] alert threw (non-fatal):',
      error instanceof Error ? error.name : typeof error,
    )
    return 'not_sent:alert_exception'
  }
}
