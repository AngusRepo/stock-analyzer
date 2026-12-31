// Card #631 PR-1 (design.md §0.3): resolve trading-session retention cutoffs from market_trading_sessions.
// No cross-DB JOIN: Worker queries market DB once and binds the returned ISO date into each domain's SQL.

import { pgExecutorForDatabase } from './pgD1Adapter'

const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/

/**
 * Returns the oldest trading session to keep (N sessions inclusive ending on or before businessDate),
 * or null when `market_trading_sessions` has fewer than N trading sessions on or before businessDate
 * (meaning no rows exceed the hot window and 0 rows are eligible for deletion).
 * Retention deletes rows with date < returned cutoffDate.
 * Expected EXPLAIN: SEARCH market_trading_sessions USING COVERING INDEX
 * sqlite_autoindex_market_trading_sessions_1 (session_date<?)
 */
export const SESSION_CUTOFF_SQL = `SELECT session_date
  FROM market_trading_sessions
 WHERE session_date <= ?1
 ORDER BY session_date DESC
 LIMIT 1 OFFSET ?2`

export async function resolveSessionCutoffDate(
  marketDb: D1Database,
  businessDate: string,
  sessions: number,
): Promise<string | null> {
  if (!ISO_DATE.test(businessDate)) {
    throw new Error(`retention_session_cutoff_date_invalid:${businessDate}`)
  }
  if (!Number.isSafeInteger(sessions) || sessions < 1) {
    throw new Error(`retention_session_cutoff_count_invalid:${sessions}`)
  }
  const pg = pgExecutorForDatabase(marketDb)
  const row = pg
    ? ((await pg.query<{ session_date: string | null }>(SESSION_CUTOFF_PG_SQL, [businessDate, sessions - 1])).rows[0] ?? null)
    : await marketDb
      .prepare(SESSION_CUTOFF_SQL)
      .bind(businessDate, sessions - 1)
      .first<{ session_date: string | null }>()
  if (!row) {
    return null
  }
  const cutoff = String(row.session_date ?? '').trim()
  if (!ISO_DATE.test(cutoff)) {
    throw new Error(`retention_session_cutoff_unavailable:${businessDate}:${sessions}`)
  }
  return cutoff
}

// ---------------------------------------------------------------------------
// PG-native SQL constants (Card #955 Batch `955-b4`; wired by PR #984).
// ---------------------------------------------------------------------------

export const SESSION_CUTOFF_PG_SQL =
  `SELECT session_date FROM market.market_trading_sessions WHERE session_date <= $1 ORDER BY session_date DESC LIMIT 1 OFFSET $2`
