/**
 * paper-or-range-audit (ENTRY-BARS-1203): read-only post-close check of the previous trading day's
 * latched OR15 ranges against the canonical daily bar. A correct opening range contains the open
 * and lies inside the day's range: open <= ORH <= high and low <= ORL <= open. Any revision, and for a
 * streaming-sourced latch a Tick subscription that started after 09:00:00 (or is unknown), is listed
 * too. Any finding fails the task so the scheduler alerts; a missing canonical daily bar is reported
 * separately (daily data not yet available), not as a range violation.
 */
import type { Bindings } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId } from './paperExecutionScope'
import { getPrevTradingDay } from './paperMarketData'
import { STREAMING_SOURCE } from './paperOrRangeState'

const TOL = 1e-9
const IN_CHUNK = 90 // stays under D1's 100 bound parameters per statement

// Card #955 Batch 955-b2: Additive PG-native SQL constant/builder (Phase 1 — not wired at runtime).
export const LOAD_PAPER_OR_RANGE_AUDIT_ROWS_PG_SQL =
  'SELECT symbol, or_high, or_low, source, revisions_json, subscribed_at FROM paper.paper_or_range_v1 WHERE account_id = $1 AND trade_date = $2 ORDER BY symbol ASC'

export function buildLoadPaperOrRangeDailyPgSql(symbolCount: number): string {
  if (symbolCount < 1) throw new Error('symbolCount must be >= 1')
  const placeholders = Array.from({ length: symbolCount }, (_, idx) => `$${idx + 2}`).join(',')
  return `SELECT stock_id, open, high, low, source FROM market.canonical_market_daily WHERE date = $1 AND stock_id IN (${placeholders}) ORDER BY stock_id ASC, source ASC`
}
export type OrRangeAuditRow = {
  symbol: string; or_high: number; or_low: number; source: string; revisions_json: string; subscribed_at: string | null
}
export type OrRangeDailyRow = { stock_id: string; open: number | null; high: number | null; low: number | null; source: string }

/** Pure evaluation; `daily` may hold several sources per stock (finlab.price preferred). */
export function evaluateOrRangeAudit(date: string, rows: OrRangeAuditRow[], daily: OrRangeDailyRow[]): { ok: boolean; dailyNotReady: boolean; summary: string } {
  const bySymbol = new Map<string, OrRangeDailyRow>()
  for (const row of daily) {
    const prior = bySymbol.get(row.stock_id)
    if (!prior || (prior.source !== 'finlab.price' && row.source === 'finlab.price')) bySymbol.set(row.stock_id, row)
  }
  const openMs = Date.parse(date + 'T09:00:00+08:00')
  const findings: string[] = []
  const counts = { violations: 0, revised: 0, late_subscription: 0, missing_daily: 0 }
  for (const row of rows) {
    const issues: string[] = []
    const day = bySymbol.get(row.symbol)
    const [open, high, low] = [day?.open, day?.high, day?.low].map(Number)
    if (!day || ![open, high, low].every(v => Number.isFinite(v) && v > 0)) {
      // Not a range violation: the check could not run because the daily bar is not there yet.
      counts.missing_daily++; issues.push('daily_missing')
    } else {
      const bad: string[] = []
      if (row.or_high < open - TOL) bad.push(`orh_below_open(${row.or_high}<${open})`)
      if (row.or_high > high + TOL) bad.push(`orh_above_high(${row.or_high}>${high})`)
      if (row.or_low < low - TOL) bad.push(`orl_below_low(${row.or_low}<${low})`)
      if (row.or_low > open + TOL) bad.push(`orl_above_open(${row.or_low}>${open})`)
      if (bad.length) { counts.violations++; issues.push(...bad) }
    }
    let revisions: unknown[] = []
    try { const parsed = JSON.parse(row.revisions_json); revisions = Array.isArray(parsed) ? parsed : [] } catch { issues.push('revisions_unreadable') }
    if (revisions.length) {
      counts.revised++
      const kinds = revisions.map(r => (r as { kind?: string })?.kind ?? '?')
      issues.push(`revised(${revisions.length}:${[...new Set(kinds)].join('+')})`)
    }
    // subscribed_at only describes streaming bars; a research-sourced latch never depended on it.
    if (row.source === STREAMING_SOURCE) {
      const subscribedMs = row.subscribed_at ? Date.parse(row.subscribed_at) : NaN
      if (!Number.isFinite(subscribedMs)) { counts.late_subscription++; issues.push('subscription_unknown') }
      else if (subscribedMs > openMs) { counts.late_subscription++; issues.push(`late_subscription(${row.subscribed_at})`) }
    }
    if (issues.length) findings.push(`${row.symbol}:${issues.join(',')}`)
  }
  const head = `paper_or_range_audit date=${date} rows=${rows.length} violations=${counts.violations} revised=${counts.revised}`
    + ` late_subscription=${counts.late_subscription} missing_daily=${counts.missing_daily}`
  const shown = findings.slice(0, 10).join(' ') + (findings.length > 10 ? ` +${findings.length - 10} more` : '')
  const onlyMissingDaily = counts.missing_daily > 0 && findings.every(f => /^[^:]+:daily_missing$/.test(f))
  return { ok: findings.length === 0, dailyNotReady: onlyMissingDaily, summary: findings.length ? `${head} | ${shown}` : head }
}

export async function runPaperOrRangeAudit(env: Bindings, options: { date?: string } = {}): Promise<string> {
  const date = options.date ?? await getPrevTradingDay(databaseForDataDomain(env, 'core'), env.KV)
  // PK (account_id, trade_date, symbol) prefix.
  const { results: rows } = await paperDomainDatabase(env).prepare(`SELECT symbol,or_high,or_low,source,revisions_json,subscribed_at
    FROM paper_or_range_v1 WHERE account_id=? AND trade_date=? ORDER BY symbol`).bind(paperAccountId(), date).all<OrRangeAuditRow>()
  const symbols = (rows ?? []).map(r => r.symbol)
  const daily: OrRangeDailyRow[] = []
  for (let i = 0; i < symbols.length; i += IN_CHUNK) {
    const chunk = symbols.slice(i, i + IN_CHUNK)
    // idx_canonical_market_date_stock (date, stock_id): one SEARCH per listed symbol.
    const { results } = await databaseForDataDomain(env, 'market').prepare(`SELECT stock_id,open,high,low,source
      FROM canonical_market_daily WHERE date=? AND stock_id IN (${chunk.map(() => '?').join(',')})`)
      .bind(date, ...chunk).all<OrRangeDailyRow>()
    daily.push(...(results ?? []))
  }
  const result = evaluateOrRangeAudit(date, rows ?? [], daily)
  // Still a failure (the check did not run), but worded so the alert reads as missing data, not a bad range.
  if (result.dailyNotReady) throw new Error(`paper_or_range_audit_daily_not_ready canonical daily bars not yet available | ${result.summary}`)
  if (!result.ok) throw new Error(result.summary)
  return result.summary
}
