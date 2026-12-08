import * as fs from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const runtimeBars = fs.readFileSync('src/lib/s12RuntimeBars.ts', 'utf8')
const materializer = fs.readFileSync('../ml-controller/services/allocator_ev_fusion.py', 'utf8')
const builder = fs.readFileSync('../ml-controller/services/allocator_ev_fusion_artifact_builder.py', 'utf8')
const postMarketChain = fs.readFileSync('src/lib/postMarketChain.ts', 'utf8')

assert(
  !materializer.includes('execution_model_applied = bool(execution_coefs) and s12_value is not None'),
  'direct S12 EV availability must not disable the learned two-part execution model',
)
assert(
  !builder.includes('FROM s12_replay_trade_outcomes'),
  'S12 is retired: Fusion training loaders must not read S12 replay outcomes',
)
assert(
  !fs.existsSync('src/lib/s12ReplayTradeOutcome.ts'),
  'S12 is retired: the Worker S12 replay producer is removed (2026-12-02)',
)
assert(
  runtimeBars.includes('loadS12HistoricalReplayLifecycleBars'),
  'the shared runtime-bars owner keeps the five-session lifecycle bar loader until the native re-pin removes it',
)
assert(
  builder.includes('failed_gates = [') &&
    builder.includes('*component_failed_gates') && builder.includes('*statistical_failed_gates') &&
    builder.includes('*economic_utility_failed_gates') &&
    builder.includes('"s12_execution_targets_role": "shadow_diagnostic_only_not_serving_or_promotion"'),
  'residual owner must aggregate its data, skill, statistical and champion gates; S12 remains diagnostic',
)
assert(
  postMarketChain.indexOf("'allocator-ev-feature-snapshot-backfill'") < postMarketChain.indexOf("'verify-v2'") &&
    postMarketChain.includes("if (snapshotTask.status === 'error' || (!snapshotUnavailableInEvidenceOnlyMode && !snapshotClosure.ready))") &&
    // board#519 A: only an explicit no-entry day (no rows, funnel record) passes without a closed plan.
    postMarketChain.includes('if (newDistribution && !snapshotClosure.ready && !noEntryDay) throw') &&
    postMarketChain.includes('snapshotClosure.recommendationRows === 0') &&
    postMarketChain.includes('active8_evidence_only_action_leak'),
  'same-date feature snapshots must be materialized after pipeline and fail closed before verify',
)
