/** Require complete target-session broker data before the evening selection chain. */

// Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
// Shared tables: market.canonical_broker_flow_daily, market.canonical_broker_rank_daily (read-only).
export const BROKER_DAILY_READINESS_PG_SQL_BY_TABLE = {
  canonical_broker_flow_daily:
    `SELECT COUNT(DISTINCT stock_id) AS count FROM market.canonical_broker_flow_daily WHERE date = $1 AND as_of_date BETWEEN $2 AND $3 AND source = 'finlab.broker_transactions' AND market_segment = 'LISTED_OTC'`,
  canonical_broker_rank_daily:
    `SELECT COUNT(DISTINCT stock_id) AS count FROM market.canonical_broker_rank_daily WHERE date = $1 AND as_of_date BETWEEN $2 AND $3 AND source = 'finlab.broker_transactions' AND market_segment = 'LISTED_OTC'`,
} as const

export function buildBrokerDailyReadinessPgSql(
  table: 'canonical_broker_flow_daily' | 'canonical_broker_rank_daily',
): string {
  const sql = BROKER_DAILY_READINESS_PG_SQL_BY_TABLE[table]
  if (!sql) throw new Error(`broker_readiness_pg_table_not_allowed:${table}`)
  return sql
}

export async function brokerDailyReadiness(
  market: D1Database,
  targetDate: string,
  observedDate = new Date().toISOString().slice(0, 10),
) {
  const tables = ['canonical_broker_flow_daily', 'canonical_broker_rank_daily'] as const
  return Promise.all(tables.map(async (table) => {
    const row = await market.prepare(`SELECT COUNT(DISTINCT stock_id) AS count FROM ${table}
      WHERE date = ? AND as_of_date BETWEEN ? AND ? AND source = 'finlab.broker_transactions'
        AND market_segment = 'LISTED_OTC'`)
      // date is the vendor session; as_of_date is the materializer's real UTC
      // capture date. A post-midnight capture must not be relabelled backwards.
      .bind(targetDate, targetDate, observedDate).first<{ count: number }>()
    const count = Number(row?.count ?? 0)
    return {
      key: `${table}:listed_otc`,
      ok: count >= 1000,
      summary: count >= 1000
        ? `${table}=${count} source_date=${targetDate}`
        : `${table} target_rows=${count}/1000 date=${targetDate}`,
    }
  }))
}
