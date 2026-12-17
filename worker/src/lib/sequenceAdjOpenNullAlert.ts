/**
 * sequenceAdjOpenNullAlert.ts - Operator alert when serving sequence capture encounters adj_open nulls.
 *
 * board#671 (Wei 2026-12-14 AQ Option C): keep train/serve adj_open null handling unchanged, count
 * every adj_open null on the serving side, and emit an operator alert whenever count > 0.
 * Kept outside the native Paper bundle (reuses operatorAlert.ts). Never throws into the callback.
 */
import { operatorAlertEventKey, sendOperatorAlertOnce, type OperatorAlertEnv, type OperatorAlertResult } from './operatorAlert'

export type SequenceAdjOpenNullPayload = {
  adj_open_null_count: number
  affected_symbol_count: number
  symbols_sample: string[]
  capture_id: string
  decision_date: string
}

export function parseSequenceAdjOpenNull(raw: unknown): SequenceAdjOpenNullPayload | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null
  const record = raw as Record<string, unknown>
  const count = record.adj_open_null_count
  if (typeof count !== 'number' || !Number.isInteger(count) || count <= 0) return null
  const rawSymCount = record.affected_symbol_count
  const affectedSymbolCount = typeof rawSymCount === 'number' && Number.isInteger(rawSymCount) && rawSymCount >= 0
    ? rawSymCount
    : 0
  const symbolsSample = Array.isArray(record.symbols_sample)
    ? record.symbols_sample.map((s) => String(s).trim()).filter(Boolean).slice(0, 10)
    : []
  const captureId = typeof record.capture_id === 'string' ? record.capture_id.trim().slice(0, 120) : ''
  const decisionDate = typeof record.decision_date === 'string' ? record.decision_date.trim().slice(0, 32) : ''
  return {
    adj_open_null_count: count,
    affected_symbol_count: affectedSymbolCount,
    symbols_sample: symbolsSample,
    capture_id: captureId,
    decision_date: decisionDate,
  }
}

export function formatSequenceAdjOpenNullMessage(payload: SequenceAdjOpenNullPayload, runDate: string): string {
  const effectiveDate = runDate || payload.decision_date || 'unknown-date'
  const sampleSuffix = payload.symbols_sample.length > 0 ? `（範例：${payload.symbols_sample.join(', ')}）` : ''
  const capturePart = payload.capture_id ? `；capture=${payload.capture_id}` : ''
  return (
    `[Serving 序列 adj_open null 告警] ${effectiveDate} serving 序列偵測到 adj_open 為 null：` +
    `共 ${payload.adj_open_null_count} 筆，影響 ${payload.affected_symbol_count} 檔${sampleSuffix}${capturePart}。` +
    `序列內容維持現況未改，請檢查上游 FinLab adj_open 還原開盤價資料。`
  )
}

export type SequenceAdjOpenNullAlertDeps = {
  sendOnce?: typeof sendOperatorAlertOnce
  eventKey?: typeof operatorAlertEventKey
}

export async function notifySequenceAdjOpenNullIfNeeded(
  env: OperatorAlertEnv,
  raw: unknown,
  runDate?: string | null,
  deps: SequenceAdjOpenNullAlertDeps = {},
): Promise<OperatorAlertResult | 'skipped' | 'not_sent:deferred' | 'error'> {
  const parsed = parseSequenceAdjOpenNull(raw)
  if (!parsed) return 'skipped'
  const effectiveDate = (typeof runDate === 'string' && runDate.trim())
    ? runDate.trim()
    : (parsed.decision_date || 'unknown-date')
  try {
    const eventKey = deps.eventKey ?? operatorAlertEventKey
    const sendOnce = deps.sendOnce ?? sendOperatorAlertOnce
    const key = await eventKey('seq-adj-open-null', effectiveDate)
    const message = formatSequenceAdjOpenNullMessage(parsed, effectiveDate)
    return await sendOnce(env, key, 'seq-adj-open-null', message)
  } catch (error) {
    const label = error instanceof Error ? error.name : typeof error
    console.warn(`[SequenceAdjOpenNullAlert] alert failed (non-fatal): ${label}`)
    return 'error'
  }
}
