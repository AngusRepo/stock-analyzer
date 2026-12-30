/** Protect live-reader anchors and unresolved execution state during cold moves. */
export function recentMarketRows(table: string, key: string, count = 500): string {
  if (!['stock_prices','technical_indicators','chip_data','margin_data'].includes(table)
      || !['stock_id','symbol'].includes(key) || !Number.isSafeInteger(count) || count < 1)
    throw new Error('retention_market_anchor_invalid')
  // Current chart/backfill readers request 500 observations, not 500 calendar days.
  // A symbol with fewer observations retains all of them, including delisted symbols.
  return `${table}.date < (SELECT newer.date FROM ${table} newer
    WHERE newer.${key}=${table}.${key} ORDER BY newer.date DESC LIMIT 1 OFFSET ${count - 1})`
}

export function fundamentalAnchorEligibility(cutoffDate: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(cutoffDate)) throw new Error('retention_cutoff_invalid')
  // The current as-of reader consumes 180 rows. Keep that pre-window history
  // separately per source, so the first hot day retains the same source inputs.
  return `canonical_fundamental_features.as_of_date < '${cutoffDate}'
    AND canonical_fundamental_features.available_date < (
      SELECT newer.available_date FROM canonical_fundamental_features newer
      WHERE newer.stock_id=canonical_fundamental_features.stock_id
        AND newer.source=canonical_fundamental_features.source
        AND newer.available_date < '${cutoffDate}' AND newer.as_of_date < '${cutoffDate}'
      ORDER BY newer.available_date DESC LIMIT 1 OFFSET 179)`
}

export function fundamentalAnchorScanEligibility(cutoffDate: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(cutoffDate)) throw new Error('retention_cutoff_invalid')
  // Materialize the 180-row pre-window anchor per (stock_id, source) once per statement via
  // index skip-scan instead of repeating OFFSET 179 for every historical row. Unary `+` strips
  // TEXT affinity on the outer lookup so SQLite builds an automatic covering index over the
  // recursive CTE's typeless columns. Exact-delete rechecks keep `fundamentalAnchorEligibility`.
  return `canonical_fundamental_features.as_of_date < '${cutoffDate}'
    AND canonical_fundamental_features.available_date < (
      WITH RECURSIVE fundamental_stocks(stock_id) AS (
        SELECT MIN(first_s.stock_id) FROM canonical_fundamental_features first_s
        UNION ALL
        SELECT (
          SELECT MIN(next_s.stock_id) FROM canonical_fundamental_features next_s
           WHERE next_s.stock_id > fundamental_stocks.stock_id
        )
        FROM fundamental_stocks WHERE fundamental_stocks.stock_id IS NOT NULL
      ), fundamental_pairs(stock_id, source) AS (
        SELECT s.stock_id, (
          SELECT MIN(first_src.source) FROM canonical_fundamental_features first_src
           WHERE first_src.stock_id = s.stock_id
        )
        FROM fundamental_stocks s WHERE s.stock_id IS NOT NULL
        UNION ALL
        SELECT p.stock_id, (
          SELECT MIN(next_src.source) FROM canonical_fundamental_features next_src
           WHERE next_src.stock_id = p.stock_id AND next_src.source > p.source
        )
        FROM fundamental_pairs p WHERE p.source IS NOT NULL
      ), fundamental_anchors AS MATERIALIZED (
        SELECT p.stock_id, p.source, (
          SELECT newer.available_date FROM canonical_fundamental_features newer
           WHERE newer.stock_id = p.stock_id
             AND newer.source = p.source
             AND newer.available_date < '${cutoffDate}' AND newer.as_of_date < '${cutoffDate}'
           ORDER BY newer.available_date DESC LIMIT 1 OFFSET 179
        ) AS oldest_protected_date
        FROM fundamental_pairs p
        WHERE p.stock_id IS NOT NULL AND p.source IS NOT NULL
      )
      SELECT oldest_protected_date FROM fundamental_anchors
       WHERE fundamental_anchors.stock_id = +canonical_fundamental_features.stock_id
         AND fundamental_anchors.source = +canonical_fundamental_features.source
    )`
}

const TERMINAL = "('FILLED','CANCELLED','REJECTED')"
const resolvedIntent = (intent: string) => `EXISTS (SELECT 1 FROM broker_execution_intents parent
  WHERE parent.intent_id=${intent} AND parent.status IN ${TERMINAL}
    AND NOT EXISTS (SELECT 1 FROM broker_execution_legs unresolved
      WHERE unresolved.intent_id=parent.intent_id AND unresolved.status NOT IN ${TERMINAL}))`

export const EXECUTION_EVENT_ELIGIBILITY = `
  (broker_execution_events.intent_id IS NULL OR ${resolvedIntent('broker_execution_events.intent_id')})
  AND (broker_execution_events.leg_id IS NULL OR EXISTS (
    SELECT 1 FROM broker_execution_legs leg WHERE leg.leg_id=broker_execution_events.leg_id
      AND leg.status IN ${TERMINAL} AND ${resolvedIntent('leg.intent_id')}))`
export const EXECUTION_LEG_ELIGIBILITY = `broker_execution_legs.status IN ${TERMINAL}
  AND ${resolvedIntent('broker_execution_legs.intent_id')}
  AND NOT EXISTS (SELECT 1 FROM broker_execution_events e WHERE e.leg_id=broker_execution_legs.leg_id)`
export const EXECUTION_INTENT_ELIGIBILITY = `broker_execution_intents.status IN ${TERMINAL}
  AND NOT EXISTS (SELECT 1 FROM broker_execution_legs l WHERE l.intent_id=broker_execution_intents.intent_id)
  AND NOT EXISTS (SELECT 1 FROM broker_execution_events e WHERE e.intent_id=broker_execution_intents.intent_id)`

// Card #957 (P4 paper Batch 2, CR r2 F3): PG-native retention protection predicates (additive only; D1 runtime untouched).
export function recentMarketRowsPg(table: string, key: string, count = 500): string {
  recentMarketRows(table, key, count)
  return ({
    pgSql: `market.${table}.date < (SELECT newer.date FROM market.${table} newer
    WHERE newer.${key} = market.${table}.${key} ORDER BY newer.date DESC NULLS LAST LIMIT 1 OFFSET ${count - 1})`,
  }).pgSql
}

export function fundamentalAnchorEligibilityPg(cutoffDate: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(cutoffDate)) throw new Error('retention_cutoff_invalid')
  return ({
    pgSql: `market.canonical_fundamental_features.as_of_date < '${cutoffDate}'
    AND market.canonical_fundamental_features.available_date < (
      SELECT newer.available_date FROM market.canonical_fundamental_features newer
      WHERE newer.stock_id = market.canonical_fundamental_features.stock_id
        AND newer.source = market.canonical_fundamental_features.source
        AND newer.available_date < '${cutoffDate}' AND newer.as_of_date < '${cutoffDate}'
      ORDER BY newer.available_date DESC NULLS LAST LIMIT 1 OFFSET 179)`,
  }).pgSql
}

export function fundamentalAnchorScanEligibilityPg(cutoffDate: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(cutoffDate)) throw new Error('retention_cutoff_invalid')
  return ({
    pgSql: `market.canonical_fundamental_features.as_of_date < '${cutoffDate}'
    AND market.canonical_fundamental_features.available_date < (
      WITH fundamental_anchors AS MATERIALIZED (
        SELECT p.stock_id, p.source, (
          SELECT newer.available_date FROM market.canonical_fundamental_features newer
           WHERE newer.stock_id = p.stock_id
             AND newer.source = p.source
             AND newer.available_date < '${cutoffDate}' AND newer.as_of_date < '${cutoffDate}'
           ORDER BY newer.available_date DESC NULLS LAST LIMIT 1 OFFSET 179
        ) AS oldest_protected_date
        FROM (
          SELECT DISTINCT stock_id, source
            FROM market.canonical_fundamental_features
           WHERE stock_id IS NOT NULL AND source IS NOT NULL
        ) p
      )
      SELECT oldest_protected_date FROM fundamental_anchors
       WHERE fundamental_anchors.stock_id = market.canonical_fundamental_features.stock_id
         AND fundamental_anchors.source = market.canonical_fundamental_features.source
    )`,
  }).pgSql
}

const resolvedIntentPg = (intent: string) => ({
  pgSql: `EXISTS (SELECT 1 FROM execution.broker_execution_intents parent
  WHERE parent.intent_id = ${intent} AND parent.status IN ${TERMINAL}
    AND NOT EXISTS (SELECT 1 FROM execution.broker_execution_legs unresolved
      WHERE unresolved.intent_id = parent.intent_id AND unresolved.status NOT IN ${TERMINAL}))`,
}).pgSql

export const EXECUTION_EVENT_ELIGIBILITY_PG = ({
  pgSql: `
  (execution.broker_execution_events.intent_id IS NULL OR ${resolvedIntentPg('execution.broker_execution_events.intent_id')})
  AND (execution.broker_execution_events.leg_id IS NULL OR EXISTS (
    SELECT 1 FROM execution.broker_execution_legs leg WHERE leg.leg_id = execution.broker_execution_events.leg_id
      AND leg.status IN ${TERMINAL} AND ${resolvedIntentPg('leg.intent_id')}))`,
}).pgSql

export const EXECUTION_LEG_ELIGIBILITY_PG = ({
  pgSql: `execution.broker_execution_legs.status IN ${TERMINAL}
  AND ${resolvedIntentPg('execution.broker_execution_legs.intent_id')}
  AND NOT EXISTS (SELECT 1 FROM execution.broker_execution_events e WHERE e.leg_id = execution.broker_execution_legs.leg_id)`,
}).pgSql

export const EXECUTION_INTENT_ELIGIBILITY_PG = ({
  pgSql: `execution.broker_execution_intents.status IN ${TERMINAL}
  AND NOT EXISTS (SELECT 1 FROM execution.broker_execution_legs l WHERE l.intent_id = execution.broker_execution_intents.intent_id)
  AND NOT EXISTS (SELECT 1 FROM execution.broker_execution_events e WHERE e.intent_id = execution.broker_execution_intents.intent_id)`,
}).pgSql

export function pendingBuyItemsEligibilityPg(cutoffDate: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(cutoffDate)) throw new Error('retention_cutoff_invalid')
  return ({
    pgSql: `EXISTS (SELECT 1 FROM paper.pending_buy_runs r WHERE r.id = paper.pending_buy_items.run_id AND r.trade_date < '${cutoffDate}')`,
  }).pgSql
}
