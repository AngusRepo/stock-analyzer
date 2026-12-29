/**
 * rotcToListedAudit.ts - Weekly read-only audit of stocks still marked ROTC that traded
 * on the listed/OTC price table (canonical_market_daily source='finlab.price') within the
 * last 5 trading sessions (Card #938 / Card #12 A-2 / Card #213 D8).
 *
 * Runs inside the existing Sunday 07:00 `finlab-taxonomy-refresh` completion callback
 * (no new Cloud Scheduler job). Strictly read-only: never mutates `stocks.listing_market`.
 * Persists a structured receipt to KV + ops `system_logs` and alerts via the existing
 * `sendOperatorAlertOnce` pipeline whenever drift > 0 (or audit fails).
 */
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { writeSystemLog } from './notify'
import {
  operatorAlertEventKey,
  sendOperatorAlertOnce,
  type OperatorAlertEnv,
  type OperatorAlertResult,
} from './operatorAlert'

export const ROTC_LISTED_AUDIT_SCHEMA = 'rotc-to-listed-weekly-audit-v1'
export const ROTC_LISTED_AUDIT_RECEIPT_KEY = 'finlab:taxonomy-refresh:rotc-listed-audit:latest'
export const ROTC_LISTED_AUDIT_ALERT_SOURCE = 'finlab-rotc-to-listed-audit'
export const ROTC_LISTED_AUDIT_WINDOW_SESSIONS = 5

const SYMBOL_CHUNK_SIZE = 90 // + 2 date binds = 92 params, safely under D1's 100 bind limit

export interface RotcToListedDriftItem {
  symbol: string
  first_recent_date: string
  latest_date: string
  trading_days: number
}

export interface RotcToListedAuditReceipt {
  schema: typeof ROTC_LISTED_AUDIT_SCHEMA
  checked_at: string
  run_id: string | null
  run_date: string | null
  window_sessions: string[]
  rotc_checked_count: number
  drift_count: number
  symbols: RotcToListedDriftItem[]
  read_only: true
  status: 'ok' | 'drift_detected' | 'error'
  error?: string
}

export interface RotcToListedAuditDeps {
  sendOnce?: typeof sendOperatorAlertOnce
  eventKey?: typeof operatorAlertEventKey
  writeLog?: typeof writeSystemLog
  now?: () => string
}

export interface RotcToListedAuditOptions {
  runId?: string | null
  runDate?: string | null
  /** Active ROTC symbols already loaded from core `stocks` (avoids a second core scan). */
  rotcSymbols?: readonly string[]
  windowSessions?: number
  deps?: RotcToListedAuditDeps
}

export interface RotcToListedAuditOutcome {
  receipt: RotcToListedAuditReceipt
  alertResult: OperatorAlertResult | 'skipped' | 'not_sent:deferred' | 'error'
}

export function formatRotcToListedDriftMessage(receipt: RotcToListedAuditReceipt): string {
  const effectiveDate = receipt.run_date || receipt.checked_at.slice(0, 10)
  const runPart = receipt.run_id ? ` run_id=${receipt.run_id}` : ''
  if (receipt.status === 'error') {
    return `[興櫃轉上市櫃週檢異常] ${effectiveDate}${runPart} 唯讀檢查失敗：${receipt.error ?? 'unknown_error'}（未自動改資料）`
  }
  const windowRange = receipt.window_sessions.length > 0
    ? `${receipt.window_sessions[0]}~${receipt.window_sessions[receipt.window_sessions.length - 1]}`
    : 'n/a'
  const listed = receipt.symbols
    .slice(0, 20)
    .map((item) => `${item.symbol}(${item.first_recent_date}~${item.latest_date},${item.trading_days}d)`)
    .join(', ')
  const extra = receipt.symbols.length > 20 ? ` (+${receipt.symbols.length - 20} 檔)` : ''
  return (
    `[興櫃轉上市櫃告警] ${effectiveDate}${runPart} 發現 ${receipt.drift_count} 檔仍標 ROTC，`
    + `但上市櫃價格表近 ${receipt.window_sessions.length} 個交易日（${windowRange}）已有成交：${listed}${extra}。`
    + `本檢查為唯讀、未自動改動 stocks.listing_market；請先登記 price_venue_registry.json 再由 M1-c 更新。`
  )
}

async function loadActiveRotcSymbols(coreDb: D1Database): Promise<string[]> {
  const { results } = await coreDb.prepare(
    "SELECT symbol FROM stocks WHERE listing_market = 'ROTC' AND delisted_date IS NULL ORDER BY symbol",
  ).all<{ symbol: string }>()
  return (results ?? []).map((row) => String(row.symbol).trim()).filter(Boolean)
}

async function loadRecentListedSessions(
  marketDb: D1Database,
  runDate: string | null,
  limit: number,
): Promise<string[]> {
  const safeLimit = Math.max(1, Math.floor(limit))
  const cutoff = typeof runDate === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(runDate) ? runDate : '9999-12-31'
  // Uses covering index idx_finlab_source_sessions_date (SEARCH, 0 SCAN).
  const { results } = await marketDb
    .prepare(
      'SELECT session_date FROM finlab_source_sessions_v1 WHERE session_date <= ? ORDER BY session_date DESC LIMIT ?',
    )
    .bind(cutoff, safeLimit)
    .all<{ session_date: string }>()
  return (results ?? [])
    .map((row) => String(row.session_date).slice(0, 10))
    .filter((d) => /^\d{4}-\d{2}-\d{2}$/.test(d))
    .sort()
}

async function queryTradedListedSymbols(
  marketDb: D1Database,
  rotcSymbols: readonly string[],
  startDate: string,
  endDate: string,
): Promise<RotcToListedDriftItem[]> {
  const items: RotcToListedDriftItem[] = []
  for (let offset = 0; offset < rotcSymbols.length; offset += SYMBOL_CHUNK_SIZE) {
    const chunk = rotcSymbols.slice(offset, offset + SYMBOL_CHUNK_SIZE)
    const placeholders = chunk.map(() => '?').join(',')
    // Primary key (stock_id, date, source): index range seek per symbol, 0 SCAN.
    const sql = `
      SELECT stock_id,
             MIN(date) AS first_recent_date,
             MAX(date) AS latest_date,
             COUNT(*) AS trading_days
        FROM canonical_market_daily
       WHERE source = 'finlab.price'
         AND stock_id IN (${placeholders})
         AND date >= ?
         AND date <= ?
         AND close > 0
         AND volume > 0
       GROUP BY stock_id
       ORDER BY stock_id
    `
    const { results } = await marketDb
      .prepare(sql)
      .bind(...chunk, startDate, endDate)
      .all<{ stock_id: string; first_recent_date: string; latest_date: string; trading_days: number }>()
    for (const row of results ?? []) {
      items.push({
        symbol: String(row.stock_id).trim(),
        first_recent_date: String(row.first_recent_date).slice(0, 10),
        latest_date: String(row.latest_date).slice(0, 10),
        trading_days: Number(row.trading_days ?? 0),
      })
    }
  }
  return items.sort((a, b) => a.symbol.localeCompare(b.symbol))
}

async function persistReceipt(
  env: Bindings,
  receipt: RotcToListedAuditReceipt,
  writeLog: typeof writeSystemLog,
): Promise<void> {
  if (env.KV && typeof env.KV.put === 'function') {
    await env.KV.put(ROTC_LISTED_AUDIT_RECEIPT_KEY, JSON.stringify(receipt))
  }
  let opsDb: D1Database | null = null
  try {
    opsDb = databaseForDataDomain(env, 'ops')
  } catch {
    opsDb = null
  }
  if (opsDb) {
    const level = receipt.status === 'ok' ? 'info' : 'warn'
    const logMessage = receipt.status === 'ok'
      ? `ROTC-to-listed weekly audit clean: rotc_checked=${receipt.rotc_checked_count} drift=0 window=${receipt.window_sessions[0] ?? 'n/a'}~${receipt.window_sessions[receipt.window_sessions.length - 1] ?? 'n/a'}`
      : formatRotcToListedDriftMessage(receipt)
    await writeLog(
      opsDb,
      level,
      ROTC_LISTED_AUDIT_ALERT_SOURCE,
      logMessage,
      receipt as unknown as Record<string, unknown>,
    ).catch((err) => {
      console.warn('[RotcToListedAudit] writeSystemLog failed (non-fatal):', err)
    })
  }
}

export async function auditRotcToListedDrift(
  env: Bindings,
  opts: RotcToListedAuditOptions = {},
): Promise<RotcToListedAuditOutcome> {
  const deps = opts.deps ?? {}
  const nowIso = (deps.now ?? (() => new Date().toISOString()))()
  const runId = typeof opts.runId === 'string' && opts.runId.trim() ? opts.runId.trim() : null
  const runDate = typeof opts.runDate === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(opts.runDate.trim())
    ? opts.runDate.trim()
    : null
  const windowSize = opts.windowSessions ?? ROTC_LISTED_AUDIT_WINDOW_SESSIONS
  const writeLog = deps.writeLog ?? writeSystemLog
  const eventKey = deps.eventKey ?? operatorAlertEventKey
  const sendOnce = deps.sendOnce ?? sendOperatorAlertOnce

  let receipt: RotcToListedAuditReceipt
  try {
    const rotcSymbols = opts.rotcSymbols !== undefined
      ? [...new Set(opts.rotcSymbols.map((s) => String(s).trim()).filter(Boolean))].sort()
      : await loadActiveRotcSymbols(databaseForDataDomain(env, 'core'))

    const marketDb = databaseForDataDomain(env, 'market')
    const sessions = await loadRecentListedSessions(marketDb, runDate, windowSize)

    if (rotcSymbols.length > 0 && sessions.length === 0) {
      throw new Error('finlab_source_sessions_empty')
    }

    const drifted = (rotcSymbols.length > 0 && sessions.length > 0)
      ? await queryTradedListedSymbols(marketDb, rotcSymbols, sessions[0], sessions[sessions.length - 1])
      : []

    receipt = {
      schema: ROTC_LISTED_AUDIT_SCHEMA,
      checked_at: nowIso,
      run_id: runId,
      run_date: runDate,
      window_sessions: sessions,
      rotc_checked_count: rotcSymbols.length,
      drift_count: drifted.length,
      symbols: drifted,
      read_only: true,
      status: drifted.length > 0 ? 'drift_detected' : 'ok',
    }
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error)
    receipt = {
      schema: ROTC_LISTED_AUDIT_SCHEMA,
      checked_at: nowIso,
      run_id: runId,
      run_date: runDate,
      window_sessions: [],
      rotc_checked_count: 0,
      drift_count: 0,
      symbols: [],
      read_only: true,
      status: 'error',
      error: detail,
    }
  }

  await persistReceipt(env, receipt, writeLog)

  if (receipt.status === 'ok') {
    return { receipt, alertResult: 'skipped' }
  }

  let alertResult: RotcToListedAuditOutcome['alertResult'] = 'error'
  try {
    const effectiveDate = receipt.run_date || receipt.checked_at.slice(0, 10)
    const dedupSeed = receipt.status === 'drift_detected'
      ? `${effectiveDate}:drift:${receipt.symbols.map((s) => s.symbol).join(',')}`
      : `${effectiveDate}:error:${receipt.error ?? 'unknown'}`
    const key = await eventKey(ROTC_LISTED_AUDIT_ALERT_SOURCE, dedupSeed)
    const message = formatRotcToListedDriftMessage(receipt)
    alertResult = await sendOnce(env as unknown as OperatorAlertEnv, key, ROTC_LISTED_AUDIT_ALERT_SOURCE, message)
  } catch (err) {
    const label = err instanceof Error ? err.name : typeof err
    console.warn(`[RotcToListedAudit] operator alert failed (non-fatal): ${label}`)
    alertResult = 'error'
  }
  return { receipt, alertResult }
}

// ── Card #955 Closure Item A (P2 market+core): PG-native SQL constants & builders (additive; D1 unchanged) ──

export const ROTC_LISTED_AUDIT_ACTIVE_SYMBOLS_PG_SQL =
  "SELECT symbol FROM core.stocks WHERE listing_market = 'ROTC' AND delisted_date IS NULL ORDER BY symbol ASC"

export const ROTC_LISTED_AUDIT_RECENT_SESSIONS_PG_SQL =
  'SELECT session_date FROM market.finlab_source_sessions_v1 WHERE session_date <= $1 ORDER BY session_date DESC LIMIT $2'

export function buildRotcListedAuditTradedSymbolsPgSql(symbolCount: number): string {
  if (!Number.isSafeInteger(symbolCount) || symbolCount < 1 || symbolCount > SYMBOL_CHUNK_SIZE) {
    throw new RangeError(`invalid_rotc_audit_symbol_count:${symbolCount}`)
  }
  const placeholders = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 1}`).join(', ')
  const startParam = `$${symbolCount + 1}`
  const endParam = `$${symbolCount + 2}`
  return `
    SELECT stock_id,
           MIN(date) AS first_recent_date,
           MAX(date) AS latest_date,
           COUNT(*) AS trading_days
      FROM market.canonical_market_daily
     WHERE source = 'finlab.price'
       AND stock_id IN (${placeholders})
       AND date >= ${startParam}
       AND date <= ${endParam}
       AND close > 0
       AND volume > 0
     GROUP BY stock_id
     ORDER BY stock_id ASC
  `
}
