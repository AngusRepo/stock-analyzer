import * as fs from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const replay = fs.readFileSync('src/lib/s12ReplayTradeOutcome.ts', 'utf8')
const runtimeBars = fs.readFileSync('src/lib/s12RuntimeBars.ts', 'utf8')
const bootstrap = fs.readFileSync('../ml-controller/services/s12_trade_ev_bootstrap.py', 'utf8')
const materializer = fs.readFileSync('../ml-controller/services/allocator_ev_fusion.py', 'utf8')
const builder = fs.readFileSync('../ml-controller/services/allocator_ev_fusion_artifact_builder.py', 'utf8')
const postMarketChain = fs.readFileSync('src/lib/postMarketChain.ts', 'utf8')

assert(
  replay.includes("assessment.state === 'reaction_ready'") &&
    replay.includes('isEquityMutationReplayEntry(assessment)'),
  'replay must preserve full reaction and reduced-risk equity-mutation execution archetypes',
)
assert(
  bootstrap.includes('{"reaction_ready", "limited_takeover_ready"}'),
  'S12 direct EV serving must accept the same canonical long-entry states as replay',
)
assert(
  !materializer.includes('execution_model_applied = bool(execution_coefs) and s12_value is not None'),
  'direct S12 EV availability must not disable the learned two-part execution model',
)
assert(
  replay.includes("source: 's12_multisession_structure_replay_v3'") &&
    bootstrap.includes("r.source = 's12_multisession_structure_replay_v3'"),
  'replay persistence and S12 bootstrap must share the V3 source owner',
)
assert(
  !builder.includes('FROM s12_replay_trade_outcomes'),
  'S12 is retired: Fusion training loaders must not read S12 replay outcomes',
)
assert(
  runtimeBars.includes('loadS12HistoricalReplayLifecycleBars') &&
    replay.includes("exit_horizon_contract: 'up_to_five_stock_specific_sessions_after_entry'"),
  'next-session entry replay must continue through the five-session canonical exit horizon',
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
    postMarketChain.includes('if (newDistribution && !snapshotClosure.ready) throw') &&
    postMarketChain.includes('active8_evidence_only_action_leak'),
  'same-date feature snapshots must be materialized after pipeline and fail closed before verify',
)
