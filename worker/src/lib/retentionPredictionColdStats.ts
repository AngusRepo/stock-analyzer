// Running totals of archived Learning `predictions`, per (stock_id, model_name), written in the
// same D1 batch as the exact delete. verify_service period='all' (model_accuracy /
// trade_performance) adds these to its hot aggregates instead of downloading every R2 chunk each
// night. Each column is one SQL aggregate of the original rows; ml-controller
// services/retention_prediction_reads.py PREDICTION_COLD_STATS_EXPRESSIONS repeats them for the hot
// side and must stay identical (retentionPredictionColdStats.test.ts compares both lists).

import { markRowImageStatement } from './learningMirrorRecorder'

const D = 'p.direction_correct IN (0,1)'
/** ml-controller services/no_lookahead_audit.py CANONICAL_LABEL_VERSION (compared by test). */
export const CANONICAL_PREDICTION_LABEL_VERSION = 'next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4'
const T = 'p.trade_pnl_pct IS NOT NULL'

/** kind: count/sum add up, max/min keep the extreme; sums stay NULL until a row contributes. */
export const PREDICTION_COLD_STATS_COLUMNS: ReadonlyArray<readonly [string, 'count' | 'sum' | 'max' | 'min', string]> = [
  // model_accuracy 'all': rows with direction_correct IN (0,1)
  ['d_total', 'count', `SUM(CASE WHEN ${D} THEN 1 ELSE 0 END)`],
  ['d_correct', 'count', `SUM(CASE WHEN ${D} THEN p.direction_correct ELSE 0 END)`],
  ['d_err_sum', 'sum', `SUM(CASE WHEN ${D} THEN p.price_error_pct END)`],
  ['d_err_n', 'count', `COUNT(CASE WHEN ${D} THEN p.price_error_pct END)`],
  ['d_low_total', 'count', `SUM(CASE WHEN ${D} AND p.market_risk_level IN ('green','yellow') THEN 1 ELSE 0 END)`],
  ['d_low_correct', 'count', `SUM(CASE WHEN ${D} AND p.market_risk_level IN ('green','yellow') THEN p.direction_correct ELSE 0 END)`],
  ['d_high_total', 'count', `SUM(CASE WHEN ${D} AND p.market_risk_level IN ('red','black') THEN 1 ELSE 0 END)`],
  ['d_high_correct', 'count', `SUM(CASE WHEN ${D} AND p.market_risk_level IN ('red','black') THEN p.direction_correct ELSE 0 END)`],
  ['d_win_sum', 'sum', `SUM(CASE WHEN ${D} AND p.direction_correct=1 THEN p.actual_return_pct END)`],
  ['d_win_n', 'count', `COUNT(CASE WHEN ${D} AND p.direction_correct=1 THEN p.actual_return_pct END)`],
  ['d_loss_sum', 'sum', `SUM(CASE WHEN ${D} AND p.direction_correct=0 THEN p.actual_return_pct END)`],
  ['d_loss_n', 'count', `COUNT(CASE WHEN ${D} AND p.direction_correct=0 THEN p.actual_return_pct END)`],
  ['d_pnl_sum', 'sum', `SUM(CASE WHEN ${D} THEN p.trade_pnl_pct END)`],
  ['d_pnl_n', 'count', `COUNT(CASE WHEN ${D} THEN p.trade_pnl_pct END)`],
  ['d_r_sum', 'sum', `SUM(CASE WHEN ${D} THEN p.trade_pnl_r END)`],
  ['d_r_n', 'count', `COUNT(CASE WHEN ${D} THEN p.trade_pnl_r END)`],
  ['d_gross_profit', 'sum', `SUM(CASE WHEN ${D} THEN CASE WHEN p.trade_pnl_pct > 0 THEN p.trade_pnl_pct ELSE 0 END END)`],
  ['d_gross_loss', 'sum', `SUM(CASE WHEN ${D} THEN CASE WHEN p.trade_pnl_pct < 0 THEN ABS(p.trade_pnl_pct) ELSE 0 END END)`],
  ['d_hit_target', 'count', `SUM(CASE WHEN ${D} AND (p.trade_outcome='hit_target1' OR p.trade_outcome='hit_target2') THEN 1 ELSE 0 END)`],
  ['d_hit_stop', 'count', `SUM(CASE WHEN ${D} AND p.trade_outcome='hit_stop' THEN 1 ELSE 0 END)`],
  // trade_performance 'all': rows with trade_pnl_pct IS NOT NULL
  ['t_total', 'count', `SUM(CASE WHEN ${T} THEN 1 ELSE 0 END)`],
  ['t_wins', 'count', `SUM(CASE WHEN p.trade_pnl_pct > 0 THEN 1 ELSE 0 END)`],
  ['t_losses', 'count', `SUM(CASE WHEN p.trade_pnl_pct < 0 THEN 1 ELSE 0 END)`],
  ['t_pnl_sum', 'sum', 'SUM(p.trade_pnl_pct)'],
  ['t_win_sum', 'sum', 'SUM(CASE WHEN p.trade_pnl_pct > 0 THEN p.trade_pnl_pct END)'],
  ['t_loss_sum', 'sum', 'SUM(CASE WHEN p.trade_pnl_pct < 0 THEN p.trade_pnl_pct END)'],
  ['t_max', 'max', 'MAX(p.trade_pnl_pct)'],
  ['t_min', 'min', 'MIN(p.trade_pnl_pct)'],
  ['t_gross_profit', 'sum', `SUM(CASE WHEN ${T} THEN CASE WHEN p.trade_pnl_pct > 0 THEN p.trade_pnl_pct ELSE 0 END END)`],
  ['t_gross_loss', 'sum', `SUM(CASE WHEN ${T} THEN CASE WHEN p.trade_pnl_pct < 0 THEN ABS(p.trade_pnl_pct) ELSE 0 END END)`],
  ['t_r_sum', 'sum', `SUM(CASE WHEN ${T} THEN p.trade_pnl_r END)`],
  ['t_r_n', 'count', `COUNT(CASE WHEN ${T} THEN p.trade_pnl_r END)`],
  ['t_hit_t1', 'count', `SUM(CASE WHEN ${T} AND p.trade_outcome='hit_target1' THEN 1 ELSE 0 END)`],
  ['t_hit_t2', 'count', `SUM(CASE WHEN ${T} AND p.trade_outcome='hit_target2' THEN 1 ELSE 0 END)`],
  ['t_hit_stop', 'count', `SUM(CASE WHEN ${T} AND p.trade_outcome='hit_stop' THEN 1 ELSE 0 END)`],
  ['t_expired', 'count', `SUM(CASE WHEN ${T} AND p.trade_outcome='expired' THEN 1 ELSE 0 END)`],
  ['t_mfe_sum', 'sum', `SUM(CASE WHEN ${T} THEN p.max_favorable_pct END)`],
  ['t_mfe_n', 'count', `COUNT(CASE WHEN ${T} THEN p.max_favorable_pct END)`],
  ['t_mae_sum', 'sum', `SUM(CASE WHEN ${T} THEN p.max_adverse_pct END)`],
  ['t_mae_n', 'count', `COUNT(CASE WHEN ${T} THEN p.max_adverse_pct END)`],
  // no_lookahead_audit canonical_prediction_label: violations among archived rows (the audit adds them).
  ['label_v4_violations', 'count', `SUM(CASE WHEN p.verification_label_schema_version='${CANONICAL_PREDICTION_LABEL_VERSION}' AND (p.prediction_date IS NULL OR p.verification_label_end_date < p.prediction_date OR p.verification_label_known_date <= p.prediction_date) THEN 1 ELSE 0 END)`],
]

function merge(name: string, kind: string): string {
  if (kind === 'count') return `${name}=${name}+excluded.${name}`
  const both = kind === 'sum' ? `${name}+excluded.${name}` : `${kind}(${name},excluded.${name})`
  return `${name}=CASE WHEN ${name} IS NULL THEN excluded.${name} WHEN excluded.${name} IS NULL THEN ${name} ELSE ${both} END`
}

/** Runs BEFORE the exact DELETE in the same D1 batch; a rolled-back delete rolls these totals back too. */
export function predictionColdStatsStatement(db: D1Database, rows: Record<string, unknown>[]): D1PreparedStatement {
  const keys = rows.map((row) => row.__cursor_key)
  if (!keys.length || keys.some((key) => !Number.isSafeInteger(key))) throw new Error('retention_prediction_cold_stats_identity_invalid')
  const names = PREDICTION_COLD_STATS_COLUMNS.map(([name]) => name)
  const stmt = db.prepare(`INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, ${names.join(', ')}, archived_rows)
    SELECT p.stock_id, p.model_name, ${PREDICTION_COLD_STATS_COLUMNS.map(([, , sql]) => sql).join(', ')}, COUNT(*)
      FROM predictions p
     WHERE p.rowid IN (SELECT value FROM json_each(?))
     GROUP BY p.stock_id, p.model_name
    ON CONFLICT(stock_id, model_name) DO UPDATE SET
      ${PREDICTION_COLD_STATS_COLUMNS.map(([name, kind]) => merge(name, kind)).join(',\n      ')},
      archived_rows=archived_rows+excluded.archived_rows,
      updated_at=CURRENT_TIMESTAMP`).bind(JSON.stringify(keys))
  return markRowImageStatement(stmt, {
    op: 'insert',
    table: 'prediction_cold_stats_v1',
    pk: ['stock_id', 'model_name'],
    columns: ['stock_id', 'model_name', ...names, 'archived_rows', 'updated_at'],
  })
}

// ── Card #954 (P1 learning Batch 3): PG-native SQL & locks (additive; D1 unchanged) ──
//
// Shared writers on `learning.prediction_cold_stats_v1` and `learning.predictions`:
//   - worker/src/lib/retentionPredictionColdStats.ts (954-b3): aggregates deleted rows
//     into `learning.prediction_cold_stats_v1` inside the exact-delete transaction
//   - worker/src/lib/retentionExactRows.ts (957-b2): exact DELETE on `learning.predictions`
//   - worker/src/lib/retentionColdRestamp.ts (956-b3 / PR #934): restamps `learning.prediction_cold_stats_v1`
//     (Note: this module acquires `retention_exact_delete:'learning':'predictions'` and does NOT
//     acquire `learning:decision_log_released_floor`; both cold-stats aggregation and PR #934
//     restamp are additive/commutative, and `ORDER BY p.stock_id ASC, p.model_name ASC` aligns
//     PK row-lock acquisition order with PR #934 to prevent lock-order deadlocks.)
//
// Transaction lock sequence (READ COMMITTED — aligned byte-for-byte with `retentionExactRows.ts`):
//   1. RETENTION_PREDICTION_COLD_STATS_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. RETENTION_PREDICTION_COLD_STATS_ADVISORY_LOCK_PG_SQL (`retention_exact_delete:'learning':'predictions'`)
//   3. RETENTION_PREDICTION_COLD_STATS_ROW_LOCK_PG_SQL (`SELECT id FROM learning.predictions ... ORDER BY id ASC FOR UPDATE`)
//   4. PREDICTION_COLD_STATS_UPSERT_PG_SQL (`ORDER BY p.stock_id ASC, p.model_name ASC`; uses `GREATEST`/`LEAST` with explicit NULL guards matching SQLite 2-arg `MAX`/`MIN`)

const PG_NOW_UTC_EXPR = "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')"

export const RETENTION_PREDICTION_COLD_STATS_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const RETENTION_PREDICTION_COLD_STATS_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))"

export const RETENTION_PREDICTION_COLD_STATS_ROW_LOCK_PG_SQL = `
SELECT id
  FROM learning.predictions
 WHERE id IN (
   SELECT value::bigint
     FROM jsonb_array_elements_text($1::text::jsonb) AS t(value)
 )
 ORDER BY id ASC
   FOR UPDATE
`.trim()

function mergePg(name: string, kind: 'count' | 'sum' | 'max' | 'min'): string {
  const col = `prediction_cold_stats_v1.${name}`
  if (kind === 'count') return `${name} = ${col} + EXCLUDED.${name}`
  const both = kind === 'sum'
    ? `${col} + EXCLUDED.${name}`
    : kind === 'max'
      ? `GREATEST(${col}, EXCLUDED.${name})`
      : `LEAST(${col}, EXCLUDED.${name})`
  return `${name} = CASE WHEN ${col} IS NULL THEN EXCLUDED.${name} WHEN EXCLUDED.${name} IS NULL THEN ${col} ELSE ${both} END`
}

export const PREDICTION_COLD_STATS_UPSERT_PG_SQL = (() => {
  const names = PREDICTION_COLD_STATS_COLUMNS.map(([name]) => name)
  return `
INSERT INTO learning.prediction_cold_stats_v1 (stock_id, model_name, ${names.join(', ')}, archived_rows)
SELECT p.stock_id, p.model_name, ${PREDICTION_COLD_STATS_COLUMNS.map(([, , sql]) => sql).join(', ')}, COUNT(*)
  FROM learning.predictions p
 WHERE p.id IN (
   SELECT value::bigint
     FROM jsonb_array_elements_text($1::text::jsonb) AS t(value)
 )
 GROUP BY p.stock_id, p.model_name
 ORDER BY p.stock_id ASC, p.model_name ASC
ON CONFLICT (stock_id, model_name) DO UPDATE SET
  ${PREDICTION_COLD_STATS_COLUMNS.map(([name, kind]) => mergePg(name, kind)).join(',\n  ')},
  archived_rows = prediction_cold_stats_v1.archived_rows + EXCLUDED.archived_rows,
  updated_at = ${PG_NOW_UTC_EXPR}
`.trim()
})()
