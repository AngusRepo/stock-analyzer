// Seeds verified R33 ensemble cohorts for the P7 tests (FG-11c): the shape r33_ensemble.py writes.
export const P7_LABEL = 'next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4'
export const P7_ARTIFACT_A = 'r33-roster:fixture-cohort:6814d2121e62bb38'
export const P7_ARTIFACT_B = 'r33-roster:fixture-cohort:254eb39431cb8450'
export const P7_COST = 0.00585

type Sql = { prepare(sql: string): { run(...args: any[]): unknown } }

export function r33Forecast(o: { artifact?: string; role?: string | null; eh: number | null; cost?: number; semantic?: string; signalSchema?: string; horizon?: number }) {
  return JSON.stringify({ signal: o.eh != null && o.eh > (o.cost ?? P7_COST) ? 'BUY' : 'SELL', ensemble_v2: {
    artifact_id: o.artifact ?? P7_ARTIFACT_A, semantic_version: o.semantic ?? 'r33-roster-isotonic-v1',
    target_semantic_version: 'five_session_relative_pool_decimal', forecast_horizon_bars: o.horizon ?? 5,
    forecast_return_5bar: o.eh, signal_policy: { schema_version: o.signalSchema ?? 'r33-ehat-round-trip-cost-signal-v1', round_trip_cost: o.cost ?? P7_COST },
    r33: o.role === null ? null : { role: o.role ?? 'pool', held: false } } })
}

export interface P7SeedCohort {
  date: string; end: string; excess: number
  picks?: number; pool?: number; poolReturn?: number; artifact?: string; verifiedAt?: string | null
  /** Extra pool rows of that date left unverified (coverage denominator). */
  unverified?: number
}

/** One cohort = `pool` pool rows (stock ids from 1), the first `picks` with Ê above the round-trip cost. Picks and the rest
 * get returns chosen so mean(picks) − mean(pool) = excess while the whole pool moves by poolReturn (the beta). */
export function seedP7Cohort(sql: Sql, c: P7SeedCohort) {
  const pool = c.pool ?? 120, picks = c.picks ?? 5, q = c.poolReturn ?? 0.05
  const p = q + (picks < pool ? c.excess * pool / (pool - picks) : 0)
  const insert = sql.prepare(`INSERT INTO predictions(stock_id,model_name,prediction_date,generated_at,verified_at,actual_return_pct,
    direction_correct,verification_label_schema_version,verification_label_end_date,verification_label_known_date,forecast_data)
    VALUES(?,'ensemble',?,?,?,?,?,?,?,?,?)`)
  const verified = c.verifiedAt === undefined ? `${c.end} 06:21:00` : c.verifiedAt
  for (let i = 0; i < pool; i++) {
    const pick = i < picks
    insert.run(i + 1, c.date, `${c.date} 07:00:00`, verified, verified ? (pick ? p : q) : null, verified ? (pick ? 1 : 0) : null,
      P7_LABEL, c.end, c.end, r33Forecast({ artifact: c.artifact, eh: pick ? 0.02 : -0.01 }))
  }
  for (let i = 0; i < (c.unverified ?? 0); i++)
    insert.run(pool + i + 1, c.date, `${c.date} 07:00:00`, null, null, null, P7_LABEL, c.end, c.end, r33Forecast({ artifact: c.artifact, eh: -0.01 }))
}

/** Five non-overlapping weekly cohorts before 2026-09-14 (the l4NativeFixture trade date). */
export const P7_WEEKS: Array<[string, string]> = [['2026-08-03', '2026-08-07'], ['2026-08-10', '2026-08-14'], ['2026-08-17', '2026-08-21'],
  ['2026-08-24', '2026-08-28'], ['2026-08-31', '2026-09-04']]

export function seedP7Streak(sql: Sql, excess = -0.01, artifact = P7_ARTIFACT_A) {
  for (const [date, end] of P7_WEEKS) seedP7Cohort(sql, { date, end, excess, artifact, verifiedAt: '2026-09-05 06:21:00' })
}
