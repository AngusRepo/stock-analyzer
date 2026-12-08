import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { l1EmptyPoolReason } from './l1EmptyPoolReason'

const row = (strategy_id: string, regime_eligible: number, strategy_hit: number, pre_regime_setup_hit = strategy_hit) =>
  ({ strategy_id, regime_eligible, strategy_hit, pre_regime_setup_hit })

test('bear night: in-scope strategies matched nothing -> bear_scope_zero_match, no new entries', () => {
  const matrix = [
    row('bear_a', 1, 0), row('bear_a', 1, 0), row('bear_b', 1, 0),
    row('stock_tech_s01', 0, 0, 1), row('stock_tech_s01', 0, 0, 1), row('bull_x', 0, 0, 0),
  ]
  assert.deepEqual(l1EmptyPoolReason(matrix, 'bear'), {
    l1_empty_reason: 'bear_scope_zero_match',
    regime_family: 'bear',
    in_scope_strategy_count: 2,
    in_scope_hits_by_strategy: { bear_a: 0, bear_b: 0 },
    out_of_scope_setup_hits: 2,
    entry_decision: 'no_new_entries',
  })
})

test('other empty-pool causes are named, never left blank', () => {
  assert.equal(l1EmptyPoolReason([row('bull_x', 0, 0)], 'bear').l1_empty_reason, 'no_strategy_in_regime_scope')
  assert.equal(l1EmptyPoolReason([], 'sideways').l1_empty_reason, 'no_strategy_in_regime_scope')
  assert.equal(l1EmptyPoolReason(null, 'bear').l1_empty_reason, 'strategy_label_matrix_missing')
  const filtered = l1EmptyPoolReason([row('bear_a', 1, 1), row('bear_a', 1, 0)], 'bear')
  assert.equal(filtered.l1_empty_reason, 'in_scope_hits_removed_before_l1_seed')
  assert.deepEqual(filtered.in_scope_hits_by_strategy, { bear_a: 1 })
  assert.equal(l1EmptyPoolReason([row('a', 1, 0)], null).l1_empty_reason, 'unknown_scope_zero_match')
})

test('the screener empty branch publishes the reason in funnel metadata and the debug log', () => {
  const source = readFileSync(new URL('./marketScreener.ts', import.meta.url), 'utf8')
  const start = source.indexOf('    finalCandidates = []\n')
  const branch = source.slice(start, source.indexOf("layer1_breadth_blocked_reason: 'no_formal_strategy_or_observe_evidence'", start))
  assert.match(branch, /const emptyPool = l1EmptyPoolReason\(selectionEvidence\?\.matrix \?\? null, runtimeStrategyRegime\)/)
  assert.match(branch, /\.\.\.emptyPool,/)
  assert.match(source, /strategyCandidatePool: strategySelectionTelemetry,/)
  assert.match(source, /\[Step 5\] l1_empty_reason=\$\{emptyPool\.l1_empty_reason\}/)
})
