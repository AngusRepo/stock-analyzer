import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'

interface ExecutionPreviewRow {
  symbol: string
  kind: 'or15' | 'allocator' | 'blocker'
  status: string
  reason: string | null
  detail_json: string | null
  created_at: string
}

export interface PendingBuyExecutionPreview {
  last_blocker?: {reason:string;detail:string|null;checked_at:string} | null
  daily_assessment?: PendingBuyExecutionPreview['or15']
  last_or15_assessment?: PendingBuyExecutionPreview['or15']
  /** null: the env names no OR15 owner (retired S12 owner or unset); the preview then carries no entry signal. */
  entry_owner?: EntryOwner | null
  or15?: {
    atr_once?: {policy:string;status:string;reason:string;firstSignalMs?:number;delta?:number;atr5?:number;threshold?:number;firstDelta?:number;firstThreshold?:number;priorHigh?:number;evaluatedMs?:number;triggerMs?:number;triggerKind?:string;signals?:unknown[];authorization?:{submitUntilMs?:number}} | null
    conditions?: Record<string, boolean | null>
    stock_return?: number | null
    benchmark_return?: number | null
    previous_close?: number | null
    benchmark_close?: number | null
    benchmark_previous_close?: number | null
    quote_observed_at_ms?: number | null
    assessed_at_ms?: number | null
    limit_up?: number | null
    signal_high?: number | null
    signal_close?: number | null
    max_buy_price?: number | null
    quote_price?: number | null
    action: string
    reason: string
    or_high: number | null
    or_low: number | null
    vwap: number | null
    relative_return?: number | null
    ma60?: number | null
    vwap_basis?: string | null
    latest_bar_ms: number | null
    bar_source: string | null
    bar_error: string | null
    checked_at: string
  } | null
  allocator: {
    action: string
    reason: string
    budget_cap: number | null
    target_value: number | null
    available_cash: number | null
    l5_status: string | null
    l5_reasons: string[]
    checked_at: string
  } | null
}

type EntryOwner = 'or15_vwap_v1' | 'or15-5m-orl8-20-v1'

function finitePositive(value: unknown): number | null {
  const number = Number(value)
  return Number.isFinite(number) && number > 0 ? number : null
}

function finiteNonnegative(value: unknown): number | null {
  if (value == null || value === '') return null
  const number = Number(value)
  return Number.isFinite(number) && number >= 0 ? number : null
}

function detailField(detail: string, key: string): string | null {
  const match = detail.match(new RegExp('(?:^|[;:])' + key + '=([^;]*)'))
  return match?.[1] ?? null
}

export function buildPendingBuyExecutionPreviews(rows: ExecutionPreviewRow[], entryOwner: EntryOwner | null = null): Map<string, PendingBuyExecutionPreview> {
  const previews = new Map<string, PendingBuyExecutionPreview>()
  for (const row of rows) {
    const preview: PendingBuyExecutionPreview = previews.get(row.symbol) ?? { entry_owner: entryOwner, or15: null, allocator: null }
    try {
      const payload = JSON.parse(row.detail_json ?? '{}') as Record<string, any>
      if (row.kind === 'blocker') {
        preview.last_blocker={reason:row.reason??'unknown',detail:typeof payload.detail==='string'?payload.detail:JSON.stringify(payload),checked_at:row.created_at}
      } else if (row.kind === 'or15') {
        const signal = payload.signal ?? {}
        preview.or15 = {
          conditions: signal.conditions && typeof signal.conditions === 'object' ? Object.fromEntries(Object.entries(signal.conditions).map(([key, value]) => [key, typeof value === 'boolean' ? value : null])) : undefined,
          atr_once: signal.atrOnce ?? null,
          signal_high: finitePositive(signal.signalHigh), signal_close: finitePositive(signal.signalClose),
          max_buy_price: finitePositive(signal.maxBuyPrice), quote_price: finitePositive(signal.quotePrice),
          stock_return: typeof signal.stockReturn === 'number' && Number.isFinite(signal.stockReturn) ? signal.stockReturn : null,
          benchmark_return: typeof signal.benchmarkReturn === 'number' && Number.isFinite(signal.benchmarkReturn) ? signal.benchmarkReturn : null,
          previous_close: finitePositive(signal.previousClose), benchmark_close: finitePositive(signal.benchmarkClose),
          benchmark_previous_close: finitePositive(signal.benchmarkPreviousClose),
          quote_observed_at_ms: finitePositive(signal.quoteObservedAtMs), assessed_at_ms: finitePositive(signal.assessedAtMs),
          limit_up: finitePositive(signal.limitUp),
          action: String(signal.action ?? row.status),
          reason: String(signal.reason ?? row.reason ?? ''),
          or_high: finitePositive(signal.orHigh),
          or_low: finitePositive(signal.orLow),
          vwap: finitePositive(signal.vwap),
          latest_bar_ms: finitePositive(signal.latestBarMs ?? signal.signalMs),
          relative_return: typeof signal.relativeReturn === "number" ? signal.relativeReturn : null,
          ma60: finitePositive(signal.ma60), vwap_basis: signal.vwapBasis ?? null,
          bar_source: typeof payload.bar_source === 'string' ? payload.bar_source : null,
          bar_error: typeof payload.bar_error === 'string' ? payload.bar_error : null,
          checked_at: row.created_at,
        }
        // Keep one complete signal snapshot; minute-only timing events must not erase it.
        if (typeof preview.or15.conditions?.plan === 'boolean') preview.last_or15_assessment = preview.or15
        // ma60 is evidence only (R2b) and may be null on an executable assessment.
        if (typeof preview.or15.conditions?.opening_limit === 'boolean')
          preview.daily_assessment = preview.or15
      } else {
        const detail = typeof payload.detail === 'string' ? payload.detail : ''
        preview.allocator = {
          action: row.status.replace(/^allocator_/, ''),
          reason: String(row.reason ?? ''),
          budget_cap: finiteNonnegative(detailField(detail, 'budget')),
          target_value: finiteNonnegative(detailField(detail, 'target')),
          available_cash: finiteNonnegative(detailField(detail, 'available_cash')),
          l5_status: detailField(detail, 'l5_status'),
          l5_reasons: (detailField(detail, 'l5_reasons') ?? '').split('|').filter(Boolean),
          checked_at: row.created_at,
        }
      }
      previews.set(row.symbol, preview)
    } catch {
      // A malformed audit event must not invent an execution price or budget.
    }
  }
  return previews
}

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL builder (not wired into live flow).
export function buildPaperPendingBuyExecutionPreviewsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const firstSymbols = Array.from({ length: symbolCount }, (_, i) => `$${i + 3}`).join(',')
  const secondBase = symbolCount + 3
  const secondSymbols = Array.from({ length: symbolCount }, (_, i) => `$${secondBase + 2 + i}`).join(',')
  return `
    WITH candidate_events AS (
      SELECT symbol, status, reason, detail_json, created_at, id,
             CASE
               WHEN event_type = 'intraday_technical_decision' AND source IN ('or15_vwap_entry_v1','or15-5m-orl8-20-v1') THEN 'or15'
               ELSE 'allocator'
             END AS kind
        FROM paper.paper_execution_events
       WHERE account_id = CAST($1 AS BIGINT) AND trade_date = $2
         AND symbol IN (${firstSymbols})
         AND (
           (event_type = 'intraday_technical_decision' AND source IN ('or15_vwap_entry_v1','or15-5m-orl8-20-v1'))
           OR (event_type = 'pending_buy' AND source = 'intraday_check' AND status LIKE 'allocator_%')
         )
      UNION ALL
      SELECT symbol, status, reason, detail_json, created_at, id, 'blocker' AS kind
        FROM paper.paper_execution_events
       WHERE account_id = CAST($${secondBase} AS BIGINT) AND trade_date = $${secondBase + 1}
         AND symbol IN (${secondSymbols})
         AND ((event_type = 'paper_order' AND status = 'blocked')
           OR (event_type = 'pending_buy' AND source = 'intraday_check'
             AND status IN ('allocator_skip','quote_unavailable','execution_blocked')
             AND reason NOT IN ('swing_waiting_next_bar','swing_entry_window_not_open','swing_entry_window_closed','swing_opening_range_unverified','swing_atr_waiting_first_signal','swing_second_breakout_waiting')
             AND reason NOT LIKE 'swing_waiting_%'))
    ), classified AS (
      SELECT *,
        CASE WHEN kind = 'or15' AND sv_compat.json_valid(detail_json)
          AND jsonb_typeof(detail_json::jsonb #> '{signal,conditions,plan}') = 'boolean'
          THEN 1 ELSE 0 END AS has_assessment,
        CASE WHEN kind = 'or15' AND sv_compat.json_valid(detail_json)
          AND jsonb_typeof(detail_json::jsonb #> '{signal,conditions,opening_limit}') = 'boolean'
          THEN 1 ELSE 0 END AS has_daily
        FROM candidate_events
    ), ranked AS (
      SELECT *,
        ROW_NUMBER() OVER (PARTITION BY symbol, kind ORDER BY id DESC) AS rn,
        ROW_NUMBER() OVER (PARTITION BY symbol, kind, has_assessment ORDER BY id DESC) AS assessment_rn,
        ROW_NUMBER() OVER (PARTITION BY symbol, kind, has_daily ORDER BY id DESC) AS daily_rn
        FROM classified
    )
    SELECT symbol, kind, status, reason, detail_json, created_at
      FROM ranked
     WHERE (rn = 1 AND (kind IN ('or15','blocker') OR created_at >= to_char((statement_timestamp() AT TIME ZONE 'UTC') + interval '-5 minutes', 'YYYY-MM-DD HH24:MI:SS')))
        OR (kind = 'or15' AND has_assessment = 1 AND assessment_rn = 1)
        OR (kind = 'or15' AND has_daily = 1 AND daily_rn = 1)
     ORDER BY id ASC`
}

export async function loadPendingBuyExecutionPreviews(
  env: Bindings,
  tradeDate: string,
  symbols: string[],
): Promise<Map<string, PendingBuyExecutionPreview>> {
  if (symbols.length === 0) return new Map()
  const owner = String(env.PAPER_INTRADAY_ENTRY_OWNER ?? '').trim()
  const entryOwner: EntryOwner | null = owner === 'or15-5m-orl8-20-v1' || owner === 'or15_vwap_v1' ? owner : null
  const placeholders = symbols.map(() => '?').join(',')
  // `+account_id` keeps both branches on the trade_date index. Paper D1 has no sqlite_stat1, and on
  // 2026-12-04 the planner chose the account index instead: account 1 is the whole table, so every
  // call read ~337K rows in ~4.9 s. That load overloaded PAPER_DB and failed intraday-check at 09:01 and 09:31.
  // `+` also drops the column's INTEGER affinity, so the CAST keeps a string-bound account id matching.
  const { results } = await paperDomainDatabase(env).prepare(`
    WITH candidate_events AS (
      SELECT symbol, status, reason, detail_json, created_at, id,
             CASE
               WHEN event_type = 'intraday_technical_decision' AND source IN ('or15_vwap_entry_v1','or15-5m-orl8-20-v1') THEN 'or15'
               ELSE 'allocator'
             END AS kind
        FROM paper_execution_events
       WHERE +account_id = CAST(? AS INTEGER) AND trade_date = ?
         AND symbol IN (${placeholders})
         AND (
           (event_type = 'intraday_technical_decision' AND source IN ('or15_vwap_entry_v1','or15-5m-orl8-20-v1'))
           OR (event_type = 'pending_buy' AND source = 'intraday_check' AND status LIKE 'allocator_%')
         )
      UNION ALL
      SELECT symbol,status,reason,detail_json,created_at,id,'blocker' AS kind
        FROM paper_execution_events
       WHERE +account_id=CAST(? AS INTEGER) AND trade_date=? AND symbol IN (${placeholders})
         AND ((event_type='paper_order' AND status='blocked')
           OR (event_type='pending_buy' AND source='intraday_check'
             AND status IN ('allocator_skip','quote_unavailable','execution_blocked')
             AND reason NOT IN ('swing_waiting_next_bar','swing_entry_window_not_open','swing_entry_window_closed','swing_opening_range_unverified','swing_atr_waiting_first_signal','swing_second_breakout_waiting')
             AND reason NOT LIKE 'swing_waiting_%'))
    ), classified AS (
      SELECT *, CASE WHEN kind = 'or15' AND CASE WHEN json_valid(detail_json)
        THEN json_type(detail_json, '$.signal.conditions.plan') IN ('true','false') ELSE 0 END
        THEN 1 ELSE 0 END AS has_assessment,
        CASE WHEN kind='or15' AND CASE WHEN json_valid(detail_json) THEN
          json_type(detail_json, '$.signal.conditions.opening_limit') IN ('true','false') ELSE 0 END
          THEN 1 ELSE 0 END AS has_daily FROM candidate_events
    ), ranked AS (
      SELECT *, ROW_NUMBER() OVER (PARTITION BY symbol, kind ORDER BY id DESC) AS rn,
        ROW_NUMBER() OVER (PARTITION BY symbol, kind, has_assessment ORDER BY id DESC) AS assessment_rn,
        ROW_NUMBER() OVER (PARTITION BY symbol, kind, has_daily ORDER BY id DESC) AS daily_rn
        FROM classified
    )
    SELECT symbol, kind, status, reason, detail_json, created_at
      FROM ranked WHERE (rn = 1 AND (kind IN ('or15','blocker') OR created_at >= datetime('now', '-5 minutes'))) OR (kind = 'or15' AND has_assessment = 1 AND assessment_rn = 1)
        OR (kind = 'or15' AND has_daily = 1 AND daily_rn = 1)
      ORDER BY id ASC
  `).bind(1, tradeDate, ...symbols, 1, tradeDate, ...symbols).all<ExecutionPreviewRow>()
  const previews = buildPendingBuyExecutionPreviews(results ?? [], entryOwner)
  for (const symbol of symbols) {
    if (!previews.has(symbol)) previews.set(symbol, { entry_owner: entryOwner, or15: null, allocator: null })
  }
  return previews
}
