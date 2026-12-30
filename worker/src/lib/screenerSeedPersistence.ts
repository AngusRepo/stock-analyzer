/** D1 acknowledgement checks for the original screener seed write owner.
 * A failed/short batch must never be followed by a successful canonical funnel.
 */
export function assertScreenerSeedWriteResults(results: Array<{ success: boolean }>, expected: number): void {
  if (!Array.isArray(results) || results.length !== expected || results.some(row => row.success !== true)) {
    throw new Error('screener_seed_write_not_acknowledged')
  }
}

export async function writeScreenerSeedBatches(db: D1Database, statements: D1PreparedStatement[]): Promise<void> {
  for (let offset = 0; offset < statements.length; offset += 50) {
    const batch = statements.slice(offset, offset + 50)
    assertScreenerSeedWriteResults(await db.batch(batch), batch.length)
  }
}

/** Raw pre-write state for the ORIGINAL upsert. Read-only, never a Core write.
 * Captured before the formal batch; it is not historical PIT reconstruction.
 */
export async function readScreenerCoreBeforeWrite(db: D1Database, runDate: string, symbols: string[]) {
  const rows = async (sql: string, params: (string | number)[] = []) => {
    const result = await db.prepare(sql).bind(...params).all<Record<string, unknown>>()
    if (!result.success || !Array.isArray(result.results)) throw new Error('screener_core_before_read_failed')
    return result.results
  }
  const schema = await rows("SELECT sql FROM sqlite_master WHERE type='table' AND name='daily_recommendations'")
  if (schema.length !== 1 || typeof schema[0].sql !== 'string') throw new Error('screener_core_before_schema_missing')
  const sequence = await rows("SELECT seq FROM sqlite_sequence WHERE name='daily_recommendations'")
  if (sequence.length > 1 || sequence.length && (!Number.isSafeInteger(sequence[0].seq) || Number(sequence[0].seq) < 0)) {
    throw new Error('screener_core_before_sequence_invalid')
  }
  const stockRows: Record<string, unknown>[] = [], dailyRows: Record<string, unknown>[] = []
  const scope = [...new Set(symbols)].sort()
  for (let offset = 0; offset < scope.length; offset += 40) {
    const part = scope.slice(offset, offset + 40), placeholders = part.map(() => '?').join(',')
    stockRows.push(...await rows(`SELECT id,symbol,name,sector,market FROM stocks WHERE symbol IN (${placeholders})`, part))
    dailyRows.push(...await rows(`SELECT * FROM daily_recommendations WHERE date=? AND symbol IN (${placeholders})`, [runDate, ...part]))
  }
  return { schema_version: 'screener-core-before-write-v1' as const, signal_date: runDate,
    symbols: scope, table_sql: schema[0].sql, sequence: sequence.length ? Number(sequence[0].seq) : 0,
    stock_rows: stockRows, daily_rows: dailyRows,
    knowledge_scope: 'observed_before_seed_write_not_historical_asof' as const }
}

// PG-native SQL constants (Card #955 P2 Phase 1 — not wired into live execution)
//
// NOTE (Card #955 CR r1 F2 — `design_change_required`, deferred to Card #955 Batch 2):
// The two `system_meta` reads above (`sqlite_master` table DDL and `sqlite_sequence`
// autoincrement seq for `daily_recommendations`) are consumed by
// `ml-controller/services/screener_core_replay.py` to rebuild an in-memory SQLite table
// and replay writes. PG catalog output lacks SQLite PK/UNIQUE/DEFAULT syntax and PG
// sequences advance on ON CONFLICT updates, so those 2 statements are NOT migrated to PG
// SQL here; Card #955 Batch 2 will redesign `screener_core_replay.py` to load fixed
// SQLite DDL from `worker/domain-schemas/core.sql` and compare replay state without `id`.

export function buildScreenerCoreBeforeStocksPgSql(symbolCount: number): string {
  const count = Math.max(0, Math.floor(Number(symbolCount) || 0))
  if (count <= 0) {
    throw new Error('buildScreenerCoreBeforeStocksPgSql requires positive symbolCount')
  }
  const placeholders = Array.from({ length: count }, (_, idx) => `$${idx + 1}`).join(',')
  return `SELECT id, symbol, name, sector, market FROM core.stocks WHERE symbol IN (${placeholders})`
}

export function buildScreenerCoreBeforeDailyRecsPgSql(symbolCount: number): string {
  const count = Math.max(0, Math.floor(Number(symbolCount) || 0))
  if (count <= 0) {
    throw new Error('buildScreenerCoreBeforeDailyRecsPgSql requires positive symbolCount')
  }
  const placeholders = Array.from({ length: count }, (_, idx) => `$${idx + 2}`).join(',')
  return (
    'SELECT id, date, stock_id, symbol, name, sector, industry, rank, score, signal, ' +
    'confidence, reason, watch_points, has_buy_signal, current_price, foreign_net_5d, ' +
    'trust_net_5d, rsi14, macd_hist, sector_rank, chip_score, tech_score, momentum_score, ' +
    'ml_score, market_segment, recommendation_lane, eligible_for_ml, eligible_for_pending_buy, ' +
    'alpha_context, alpha_allocation, ml_vote_summary, score_components, created_at ' +
    `FROM core.daily_recommendations WHERE date = $1 AND symbol IN (${placeholders})`
  )
}

/** Card #1047 (cloudsql-migration): PG-native equivalents for sqlite_master / sqlite_sequence pre-write capture. */
export const SCREENER_CORE_BEFORE_SCHEMA_PG_SQL = `SELECT
  'CREATE TABLE ' || quote_ident(c.table_name) || ' (' ||
  string_agg(
    quote_ident(c.column_name) || ' ' ||
    CASE
      WHEN c.column_name = 'id' THEN 'INTEGER PRIMARY KEY AUTOINCREMENT'
      WHEN c.data_type IN ('bigint', 'integer', 'smallint') THEN 'INTEGER'
      WHEN c.data_type IN ('double precision', 'real', 'numeric') THEN 'REAL'
      WHEN c.data_type = 'bytea' THEN 'BLOB'
      ELSE 'TEXT'
    END ||
    CASE WHEN c.column_name <> 'id' AND c.is_nullable = 'NO' THEN ' NOT NULL' ELSE '' END ||
    CASE
      WHEN c.column_name <> 'id' AND c.column_default IS NOT NULL AND c.column_default NOT LIKE 'nextval(%' THEN
        ' DEFAULT ' ||
        CASE
          WHEN c.column_default LIKE 'to_char(%statement_timestamp()%' THEN '(datetime(''now''))'
          ELSE regexp_replace(c.column_default, '::[a-z_ ]+', '', 'g')
        END
      ELSE ''
    END,
    ', ' ORDER BY c.ordinal_position
  ) || ', UNIQUE(date, stock_id))' AS sql
FROM information_schema.columns c
WHERE c.table_schema = 'core'
  AND c.table_name = 'daily_recommendations'
  AND c.column_name <> 'legacy_rowid'
GROUP BY c.table_name`

export const SCREENER_CORE_BEFORE_SEQUENCE_PG_SQL = `SELECT GREATEST(
  COALESCE(
    (SELECT last_value FROM pg_catalog.pg_sequences
      WHERE schemaname = 'core' AND sequencename = 'daily_recommendations_id_seq'),
    0
  ),
  COALESCE((SELECT MAX(id) FROM core.daily_recommendations), 0)
)::bigint AS seq`

