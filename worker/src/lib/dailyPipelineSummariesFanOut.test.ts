import assert from 'node:assert/strict'
import test from 'node:test'
import { buildDailyPipelineSummaries } from '../routes/other'

// Fake D1: records every statement and how many reads were already in flight when it started,
// so the test can prove both the query set and the round-trip depth of the pipeline view.
type Call = { db: string; sql: string; depth: number }
function fakeDb(name: string, calls: Call[], state: { inFlight: number; maxConcurrent: number }, answer: (sql: string) => any) {
  const run = async (sql: string, kind: 'first' | 'all') => {
    calls.push({ db: name, sql, depth: state.inFlight })
    state.inFlight += 1
    state.maxConcurrent = Math.max(state.maxConcurrent, state.inFlight)
    await new Promise((resolve) => setTimeout(resolve, 5))
    state.inFlight -= 1
    const value = answer(sql)
    return kind === 'first' ? (Array.isArray(value) ? value[0] ?? null : value) : { results: Array.isArray(value) ? value : [value] }
  }
  return {
    prepare: (sql: string) => {
      const stmt = { bind: (..._args: unknown[]) => stmt, first: () => run(sql, 'first'), all: () => run(sql, 'all') }
      return stmt
    },
  } as any
}

const RUN = 'screener-v2-1795822195-a0802d60'
const metadata = {
  l0DropReasonConservation: { schema_version: 'l0-drop-reason-conservation-v1', source_stage: 'universe', source_universe: 1958, pass: 845, drop: 1113,
    primary_reason_counts: { hard_trading_restriction_block: 10, insufficient_price_history: 16, median_daily_traded_value_below_min: 749, price_out_of_range: 338 },
    conservation: { source_universe_equals_pass_plus_drop: true, primary_reason_counts_equal_drop: true, every_drop_has_exactly_one_primary_reason: true } },
  strategyCandidatePool: { layer1_telemetry: { source_universe_count: 845, l15_router_ml_slate_count: 594, l15_router_observe_only_count: 251,
    strategy_matrix_matched_candidate_count: 622, strategy_matrix_active_labeled_candidate_count: 594 } },
}

function answer(sql: string): any {
  if (sql.includes('FROM screener_funnel_runs') && sql.includes("status = 'success'")) {
    return { run_id: RUN, date: '2026-11-27', status: 'success', universe_count: 845, final_count: 594, emerging_count: 0, metadata: JSON.stringify(metadata), created_at: '2026-11-27 23:37:11' }
  }
  if (sql.includes('FROM screener_funnel_runs')) return { run_id: RUN, status: 'success', created_at: '2026-11-27 23:37:11' }
  if (sql.includes('GROUP BY stage\n')) {
    return [
      { stage: 'universe', total_count: 1100, pass_count: 450, drop_count: 650 },
      { stage: 'l1_candidate_seed_after_overlay', total_count: 594, selected_count: 594, drop_count: 0 },
      { stage: 'l15_ml_slate_queue', total_count: 594, observe_count: 594, drop_count: 0 },
      { stage: 'layer3_formal_ml_gate', total_count: 594, pass_count: 594, drop_count: 0 },
    ]
  }
  if (sql.includes('json_group_array(symbol)')) return { symbols: '["2330"]' }
  if (sql.includes('FROM daily_recommendations')) return { recommendation_count: 594, buy_signal_count: 4, hold_count: 590, sell_count: 0, other_count: 0 }
  if (sql.includes("AND stage = 'layer3_formal_ml_gate'")) return []
  if (sql.includes('FROM strategy_label_matrix_v4')) return [{ symbol: '2330', strategy_id: 'alpha223_0166' }]
  if (sql.includes('FROM selection_reference_snapshots_v1')) return { candidate_count: 845 }
  if (sql.includes('FROM strategy_label_matrix_runs_v4')) return { status: 'ready', reference_candidate_count: 845, expected_cell_count: 10, persisted_cell_count: 10 }
  if (sql.includes('FROM strategy_spec_registry')) return [{ strategy_id: 'alpha223_0166', name: 'Alpha223 0166' }]
  if (sql.includes('LEFT JOIN json_each')) return []
  throw new Error(`unexpected SQL: ${sql.slice(0, 80)}`)
}

test('pipeline summaries: same reads plus the reason split, in three round-trip levels', async () => {
  const calls: Call[] = []
  const state = { inFlight: 0, maxConcurrent: 0 }
  const ops = fakeDb('ops', calls, state, answer)
  const core = fakeDb('core', calls, state, answer)
  const learning = fakeDb('learning', calls, state, answer)
  const out = await buildDailyPipelineSummaries(ops, core, learning, '2026-11-27', null, null)

  // Query set: the 11 reads the view already made + 1 formal-ML reason read (ops).
  const count = (db: string) => calls.filter((c) => c.db === db).length
  assert.equal(count('ops'), 7)
  assert.equal(count('core'), 1)
  assert.equal(count('learning'), 4)
  // Former code awaited ~9 reads one after another; now everything after the run header starts together,
  // and only the core signal count waits for the ops seed list.
  assert(state.maxConcurrent >= 8, `expected the fan-out to overlap, max concurrent ${state.maxConcurrent}`)
  const signal = calls.find((c) => c.db === 'core')!
  assert(signal.sql.includes('symbol IN (SELECT value FROM json_each(?))'))

  // Behaviour: same counters, now with per-layer reason splits.
  const layers = out.funnel_summary.layers
  assert.deepEqual(layers.map((l: any) => [l.layer, l.availability, l.passed]), [
    ['L0', 'available', 845], ['L1', 'available', 594], ['L2', 'available', 594], ['L3', 'available', 594], ['交易訊號', 'available', 4]])
  assert.equal(layers[0].reason_counts.median_daily_traded_value_below_min, 749)
  assert.deepEqual(layers[1].reason_counts, { no_strategy_hit: 223, non_production_strategy_only: 28 })
  assert.deepEqual(layers[4].reason_counts, { HOLD: 590 })
  assert.equal(out.funnel_summary.buy_signal_count, 4)
  assert.equal(out.strategy_summary.raw_matrix_status, 'canonical_v4')
  assert.equal(out.strategy_summary.strategies.find((s: any) => s.strategy_id === 'alpha223_0166').selected_count, 1)
})
