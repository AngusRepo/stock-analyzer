/**
 * finLabStockIdValidationAlert.ts - Operator alert when Modal finlab-v4-backfill isolates or blocks invalid stock_id columns.
 *
 * Board #746 (PR #700 r3 F1 + Wei 2026-12-17 AQ):
 * Modal's finlab_v4_backfill container does not carry DISCORD_WEBHOOK_URL, so Python discord_alert is a no-op in prod.
 * Backfill forwards structured `stock_id_validation_alerts` in the Modal scheduler callback result, and Worker routes
 * them through the live `sendOperatorAlertOnce` + ops `system_logs` pipeline (mirroring sequenceAdjOpenNullAlert.ts).
 * Kept outside the native bundle closure (reuse). Never throws into the callback.
 */
import { databaseForDataDomain } from './dataDomainRegistry'
import { writeSystemLog } from './notify'
import { operatorAlertEventKey, sendOperatorAlertOnce, type OperatorAlertEnv, type OperatorAlertResult } from './operatorAlert'
import type { Bindings } from '../types'

export type FinLabStockIdValidationAlertItem = {
  lane: string
  field: string
  isolated_count: number
  non_empty_col_count: number
  ratio: number | null
  max_isolated_ratio: number | null
  blocked: boolean
  reason: string
  samples: string[]
}

export function parseFinLabStockIdValidationAlerts(raw: unknown): FinLabStockIdValidationAlertItem[] {
  if (!Array.isArray(raw)) return []
  const items: FinLabStockIdValidationAlertItem[] = []
  for (const entry of raw) {
    if (!entry || typeof entry !== 'object' || Array.isArray(entry)) continue
    const rec = entry as Record<string, unknown>
    const field = typeof rec.field === 'string' ? rec.field.trim() : ''
    const isolatedCount = typeof rec.isolated_count === 'number' && Number.isFinite(rec.isolated_count)
      ? Math.max(0, Math.floor(rec.isolated_count))
      : 0
    if (!field || isolatedCount <= 0) continue
    const lane = typeof rec.lane === 'string' ? rec.lane.trim() : 'unknown'
    const nonEmptyCount = typeof rec.non_empty_col_count === 'number' && Number.isFinite(rec.non_empty_col_count)
      ? Math.max(0, Math.floor(rec.non_empty_col_count))
      : 0
    const ratio = typeof rec.ratio === 'number' && Number.isFinite(rec.ratio) ? rec.ratio : null
    const maxRatio = typeof rec.max_isolated_ratio === 'number' && Number.isFinite(rec.max_isolated_ratio)
      ? rec.max_isolated_ratio
      : null
    const blocked = Boolean(rec.blocked)
    const reason = typeof rec.reason === 'string' && rec.reason.trim() ? rec.reason.trim() : (blocked ? 'invalid_stock_id_format' : 'isolated_invalid_stock_id')
    const samples = Array.isArray(rec.samples)
      ? rec.samples.map((s) => String(s).trim()).filter(Boolean).slice(0, 10)
      : []
    items.push({
      lane,
      field,
      isolated_count: isolatedCount,
      non_empty_col_count: nonEmptyCount,
      ratio,
      max_isolated_ratio: maxRatio,
      blocked,
      reason,
      samples,
    })
  }
  return items
}

export function formatFinLabStockIdValidationMessage(
  items: FinLabStockIdValidationAlertItem[],
  runDate: string,
  runId?: string | null,
): string {
  const effectiveDate = runDate || 'unknown-date'
  const hasBlocked = items.some((item) => item.blocked)
  const heading = hasBlocked
    ? `[FinLab stock_id 驗證阻擋告警] ${effectiveDate} 偵測到超門檻或衝突異常欄位（lane 已 fail-closed 阻擋）`
    : `[FinLab stock_id 隔離告警] ${effectiveDate} 偵測到非法欄位並已隔離（lane 未阻擋）`
  const parts = items.slice(0, 6).map((item) => {
    const denom = item.non_empty_col_count > 0 ? `/${item.non_empty_col_count}` : ''
    const pct = item.ratio != null ? ` (${(item.ratio * 100).toFixed(2)}%${item.max_isolated_ratio != null ? ` vs ${(item.max_isolated_ratio * 100).toFixed(1)}%` : ''})` : ''
    const sampleText = item.samples.length ? ` samples=[${item.samples.slice(0, 5).join(', ')}]` : ''
    return `${item.lane}.${item.field}: ${item.blocked ? 'BLOCKED' : 'ISOLATED'} ${item.isolated_count}${denom}${pct} reason=${item.reason}${sampleText}`
  })
  const extra = items.length > 6 ? ` (+${items.length - 6} fields)` : ''
  const runPart = runId ? ` run_id=${runId}` : ''
  return `${heading}${runPart}；${parts.join(' | ')}${extra}`
}

export type FinLabStockIdValidationAlertDeps = {
  sendOnce?: typeof sendOperatorAlertOnce
  eventKey?: typeof operatorAlertEventKey
  writeLog?: typeof writeSystemLog
}

export async function notifyFinLabStockIdValidationIfNeeded(
  env: OperatorAlertEnv & Partial<Bindings>,
  raw: unknown,
  runDate?: string | null,
  runId?: string | null,
  deps: FinLabStockIdValidationAlertDeps = {},
): Promise<OperatorAlertResult | 'skipped' | 'not_sent:deferred' | 'error'> {
  const items = parseFinLabStockIdValidationAlerts(raw)
  if (!items.length) return 'skipped'
  const effectiveDate = (typeof runDate === 'string' && runDate.trim()) ? runDate.trim() : 'unknown-date'
  const message = formatFinLabStockIdValidationMessage(items, effectiveDate, runId)
  try {
    const writeLog = deps.writeLog ?? writeSystemLog
    let opsDb: D1Database | null = null
    try {
      opsDb = databaseForDataDomain(env as Bindings, 'ops')
    } catch {
      opsDb = null
    }
    if (opsDb) {
      await writeLog(
        opsDb,
        'warn',
        'finlab-stock-id-validation',
        message,
        { run_date: effectiveDate, run_id: runId ?? null, items },
      ).catch((err) => {
        console.warn('[FinLabStockIdValidationAlert] writeSystemLog failed (non-fatal):', err)
      })
    }
    const eventKey = deps.eventKey ?? operatorAlertEventKey
    const sendOnce = deps.sendOnce ?? sendOperatorAlertOnce
    const dedupSeed = `${effectiveDate}:${items.map((i) => `${i.lane}.${i.field}:${i.blocked ? 'b' : 'i'}:${i.isolated_count}`).sort().join(',')}`
    const key = await eventKey('finlab-stock-id-validation', dedupSeed)
    return await sendOnce(env, key, 'finlab-stock-id-validation', message, { newEvent: true })
  } catch (error) {
    const label = error instanceof Error ? error.name : typeof error
    console.warn(`[FinLabStockIdValidationAlert] alert failed (non-fatal): ${label}`)
    return 'error'
  }
}
