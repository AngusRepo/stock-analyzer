/** Compare the ORIGINAL executable Route dependency, not another NAV gate. */
import { loadPromotedStrategyRouteCalibration } from './strategyRouteCalibration'
import { atomicNavCanonical, atomicNavDigest } from './strategyAtomicNavReceipt'

type Row = Record<string, any>
type Route = Awaited<ReturnType<typeof loadPromotedStrategyRouteCalibration>>
const rowGuard = (db: D1Database, table: 'strategy_route_calibration_head_v1' | 'strategy_route_calibration_runs_v1', row: Row) => {
  const keys = Object.keys(row)
  return db.prepare(`SELECT CASE WHEN EXISTS(SELECT 1 FROM ${table}
    WHERE ${keys.map(key => `${key} IS ?`).join(' AND ')})
    THEN 1 ELSE json('nav_route_dependency_changed') END`).bind(...keys.map(key => row[key]))
}

export async function readNavRouteDependency(db: D1Database, expected: Route | undefined) {
  const head = await db.prepare('SELECT * FROM strategy_route_calibration_head_v1 WHERE singleton_id=1').first<Row>()
  const run = head ? await db.prepare('SELECT * FROM strategy_route_calibration_runs_v1 WHERE run_id=?').bind(head.run_id).first<Row>() : null
  if (head && (!run || run.status !== 'promoted' || head.artifact_version !== run.artifact_version
    || head.candidate_route_version !== run.candidate_route_version || head.route_floor !== run.route_floor))
    throw new Error('nav_route_dependency_head_invalid')
  const serving = await loadPromotedStrategyRouteCalibration(db)
  // runId is lineage, not an input to the routing score/floor. Do not create
  // another qualification condition merely because an equal policy was logged.
  const semantic = (route: Route | undefined) => route == null ? null
    : { routeVersion: route.routeVersion, routeFloor: route.routeFloor }
  return { serving, matches: atomicNavCanonical(semantic(serving)) === atomicNavCanonical(semantic(expected)),
    checksum: await atomicNavDigest({ head, run }), statements: head && run
      ? [rowGuard(db, 'strategy_route_calibration_head_v1', head), rowGuard(db, 'strategy_route_calibration_runs_v1', run)]
      : [db.prepare(`SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM strategy_route_calibration_head_v1 WHERE singleton_id=1)
          THEN 1 ELSE json('nav_route_dependency_changed') END`)] }
}

// ── Card #954 (P1 learning Batch 2): PG-native SQL (additive; D1 unchanged) ──

export const NAV_ROUTE_DEPENDENCY_HEAD_PG_SQL = `
SELECT singleton_id, run_id, artifact_version, candidate_route_version, route_floor, promoted_at
  FROM learning.strategy_route_calibration_head_v1
 WHERE singleton_id = 1
`.trim()

// Explicit 29 columns avoid PG legacy_rowid mismatch against SQLite SELECT *.
export const NAV_ROUTE_DEPENDENCY_RUN_PG_SQL = `
SELECT run_id, artifact_version, as_of_date, status, candidate_route_version, route_floor,
       sample_count, date_count, train_start_date, train_end_date, oos_start_date, oos_end_date,
       top_bucket_net_return, top_bucket_net_return_lcb90, residual_spread, residual_spread_lcb90,
       brier_score, climatology_brier_score, log_loss, gate_json, evidence_artifact_id, created_at,
       absolute_spread, absolute_spread_lcb90, incumbent_sample_count, paired_sample_count,
       paired_date_count, challenger_incumbent_delta, challenger_incumbent_delta_lcb90
  FROM learning.strategy_route_calibration_runs_v1
 WHERE run_id = $1
`.trim()

export const NAV_ROUTE_DEPENDENCY_ROW_GUARD_COLUMN_TYPES = {
  strategy_route_calibration_head_v1: {
    singleton_id: 'BIGINT',
    run_id: 'TEXT',
    artifact_version: 'TEXT',
    candidate_route_version: 'TEXT',
    route_floor: 'DOUBLE PRECISION',
    promoted_at: 'TEXT',
  },
  strategy_route_calibration_runs_v1: {
    run_id: 'TEXT',
    artifact_version: 'TEXT',
    as_of_date: 'TEXT',
    status: 'TEXT',
    candidate_route_version: 'TEXT',
    route_floor: 'DOUBLE PRECISION',
    sample_count: 'BIGINT',
    date_count: 'BIGINT',
    train_start_date: 'TEXT',
    train_end_date: 'TEXT',
    oos_start_date: 'TEXT',
    oos_end_date: 'TEXT',
    top_bucket_net_return: 'DOUBLE PRECISION',
    top_bucket_net_return_lcb90: 'DOUBLE PRECISION',
    residual_spread: 'DOUBLE PRECISION',
    residual_spread_lcb90: 'DOUBLE PRECISION',
    brier_score: 'DOUBLE PRECISION',
    climatology_brier_score: 'DOUBLE PRECISION',
    log_loss: 'DOUBLE PRECISION',
    gate_json: 'TEXT',
    evidence_artifact_id: 'TEXT',
    created_at: 'TEXT',
    absolute_spread: 'DOUBLE PRECISION',
    absolute_spread_lcb90: 'DOUBLE PRECISION',
    incumbent_sample_count: 'BIGINT',
    paired_sample_count: 'BIGINT',
    paired_date_count: 'BIGINT',
    challenger_incumbent_delta: 'DOUBLE PRECISION',
    challenger_incumbent_delta_lcb90: 'DOUBLE PRECISION',
  },
} as const

export function buildNavRouteDependencyRowGuardPgSql(
  table: keyof typeof NAV_ROUTE_DEPENDENCY_ROW_GUARD_COLUMN_TYPES,
  keys: readonly string[],
): string {
  const colTypes = NAV_ROUTE_DEPENDENCY_ROW_GUARD_COLUMN_TYPES[table] as Record<string, string>
  if (!colTypes || !keys.length) throw new Error('nav_route_dependency_row_guard_invalid')
  const predicates = keys.map((key, idx) => {
    const pgType = colTypes[key]
    if (!pgType) throw new Error(`nav_route_dependency_row_guard_column_invalid:${table}.${key}`)
    return `${key} IS NOT DISTINCT FROM $${idx + 1}::${pgType}`
  }).join(' AND ')
  return `SELECT CASE WHEN EXISTS (SELECT 1 FROM learning.${table} WHERE ${predicates}) THEN 1 ELSE CAST(('nav_route_dependency_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END`
}

export const NAV_ROUTE_DEPENDENCY_NO_HEAD_GUARD_PG_SQL = `
SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM learning.strategy_route_calibration_head_v1 WHERE singleton_id = 1)
  THEN 1 ELSE CAST(('nav_route_dependency_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER) END
`.trim()
