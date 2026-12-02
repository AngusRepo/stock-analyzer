import { strict as assert } from 'node:assert'
import * as fs from 'node:fs'
import { test } from 'node:test'
import {
  normalizeAndValidateAuditJsonTargets,
  resumeStrategyLearningRepairRetry,
  summarizeMlControllerWarmupTargets,
} from './adminTriggerWorkerDomainTasks'

const healthy = summarizeMlControllerWarmupTargets({
  targets: {
    predict_batch_v2: { status: 'ok' },
    gnn_graphsage_universal_predict: { status: 'ok' },
    timesfm_universal_predict: { status: 'ok' },
    strategy_similarity_evidence: {
      status: 'ok',
      algorithm_owner: 'ml-service-modal-python',
      kmedoids_pam_preflight_status: 'pass',
    },
  },
})

assert.equal(healthy.ok, true)
assert.match(healthy.summary, /strategy_similarity_evidence=ok/)
assert.match(healthy.summary, /pam=pass/)
assert.match(healthy.summary, /owner=ml-service-modal-python/)

const degraded = summarizeMlControllerWarmupTargets({
  targets: {
    predict_batch_v2: { status: 'ok' },
    strategy_similarity_evidence: {
      status: 'degraded',
      algorithm_owner: 'ml-service-modal-python',
      kmedoids_pam_preflight_status: 'blocked',
    },
  },
})

assert.equal(degraded.ok, false)
assert.match(degraded.summary, /strategy_similarity_evidence=degraded/)
assert.match(degraded.summary, /pam=blocked/)

const malformed = summarizeMlControllerWarmupTargets({ targets: null })
assert.equal(malformed.ok, false)
assert.equal(malformed.summary, 'targets=unknown')

assert.deepEqual(normalizeAndValidateAuditJsonTargets(
  ['strategy_decision_log', 'screener_funnel_items,canonical_screener_funnel_items'],
  ['strategy_decision_log', 'screener_funnel_items', 'canonical_screener_funnel_items'],
), ['strategy_decision_log', 'screener_funnel_items', 'canonical_screener_funnel_items'])
assert.throws(
  () => normalizeAndValidateAuditJsonTargets(
    ['strategy_decision_lgo'],
    ['strategy_decision_log'],
  ),
  /audit_json_retention_unknown_target:strategy_decision_lgo/,
)
assert.deepEqual(normalizeAndValidateAuditJsonTargets([], ['strategy_decision_log']), [])
assert.throws(
  () => normalizeAndValidateAuditJsonTargets([''], ['strategy_decision_log']),
  /audit_json_retention_empty_target/,
)
assert.throws(
  () => normalizeAndValidateAuditJsonTargets(['strategy_decision_log,'], ['strategy_decision_log']),
  /audit_json_retention_empty_target/,
)

const source = fs.readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
const finalizedTelemetry = fs.readFileSync('src/lib/strategyLearningFinalizedTelemetry.ts', 'utf8')
assert.match(source, /'strategy-learning': \(\) => enqueueStrategyLearningMaterialization/)
assert.match(source, /type: 'strategy_learning_materialize'/)
assert.match(source, /production_recovery/)
assert.match(source, /policyMutationAllowed: forcePolicy/)
assert.match(source, /force: forcePolicy \|\| productionRecovery/)
assert.match(source, /'strategy-learning-finalize': async/)
assert.match(
  source,
  /'strategy-learning-finalize': async[\s\S]*drainMatureSelectionEvidence[\s\S]*route_backfill_eligible=/,
)
assert.match(source, /repairHistoricalStrategyDecisionGrid/)
assert.match(source, /completeStrategyLearningRun/)
assert.match(source, /finalizeStrategyLearningEvidenceV5/)
assert.match(source, /strategy_pit_rebuild=/)
assert.match(source, /allowPromotion: currentBusinessDateRun/)
assert.match(source, /resolveEveningChainRunAuthority/)
assert.match(source, /productionAuthority\?\.allowed === true/)
assert.match(source, /reconcileAndReleaseStrategyLearningFinalizedTelemetry\(/)
assert.match(source, /reconcileStrategyLearningFinalizedRetryFastPath\(/)
assert.match(source, /runScope,/)
assert.match(finalizedTelemetry, /strict: true/)
assert.match(finalizedTelemetry, /releaseStrategyLearningFinalizedLease/)
assert.match(finalizedTelemetry, /'strategy-learning'[\s\S]*'post-verify-chain'[\s\S]*closeEveningChainRootAndLog\(kv, db,/)
assert.match(source, /reward_stale_retired/)
assert.match(source, /callback expected/)
assert.match(source, /'audit-json-retention': async/)
assert.match(source, /AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE/)
assert.match(source, /AUDIT_JSON_ARCHIVE_TARGET_IDS/)
assert.match(source, /normalizeAndValidateAuditJsonTargets/)
assert.match(source, /audit_json_durable_requires_confirm_archive/)
assert.match(source, /auditJsonOptions:/)
assert.match(source, /confirmPhrase !== AUDIT_JSON_ARCHIVE_CONFIRM_PHRASE/)
assert.match(source, /PAPER_SHADOW_BACKFILL_ACTIVE_KEY/)
assert.match(source, /paperShadowSourceMutationProtected/)
assert.match(source, /activeDataDomainShadowBackfillRunId\(c\.env\.KV, 'ops'\)/)
assert.match(source, /skipped=ops_shadow_backfill_active/)
assert.match(source, /\['shadow', 'read_cutover', 'write_cutover'\]\.includes\(cutoverStatus\)/)
assert.match(source, /requestedAuditTargets[\s\S]*target !== 'paper_execution_events'/)
assert.match(source, /target === 'superseded_pending_events'[\s\S]*paper_shadow_parity_protected/)
assert.match(source, /CUTOVER_PROBE_DOMAINS = new Set<DataDomain>\(DATA_DOMAINS\)/)
assert.match(source, /shadowDatabaseForDataDomain\(c\.env, requestedDomain\)/)
assert.match(source, /installDataDomainWriterEpochTriggers\(requireLegacyShadowSource\(c\.env, 'data_domain_writer_epoch_trigger_install'\), requestedDomain\)/)
for (const retired of ['s12-smcvwap-calibration', 's12-research-recovery', 's12-replay-backfill']) {
  assert.doesNotMatch(source, new RegExp(`'${retired}': async`), `${retired} is retired and has no task handler`)
}

const triggerRoutes = fs.readFileSync('src/routes/adminTriggerRoutes.ts', 'utf8')
assert.match(triggerRoutes, /'audit-json-retention'/)
assert.match(triggerRoutes, /'strategy-learning-finalize'/)

const updateOrchestrator = fs.readFileSync('src/lib/updateOrchestrator.ts', 'utf8')
assert.match(updateOrchestrator, /msg\.type === 's12_research_recovery' \|\| msg\.type === 's12_replay_backfill_chunk'/)
assert.doesNotMatch(updateOrchestrator, /runS12HistoricalReplayForDate|loadS12ResearchUsageStatus|s12ReplayLeaseRetryDelaySeconds/)
assert.doesNotMatch(source, /type: 's12_replay_backfill_chunk'|type: 's12_research_recovery'/)

const replayDateMigration = fs.readFileSync('migration_s12_replay_signal_execution_date_2026_07_12.sql', 'utf8')
assert.match(replayDateMigration, /ADD COLUMN signal_date TEXT/)
assert.match(replayDateMigration, /symbol, signal_date, setup_id/)

const schedulerPolicy = fs.readFileSync('src/lib/schedulerPolicy.ts', 'utf8')
assert.match(schedulerPolicy, /'audit-json-retention'/)

const schedulerManifest = fs.readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')
assert.match(schedulerManifest, /"id": "audit-json-retention"/)
assert.match(schedulerManifest, /confirm_archive=ARCHIVE_D1_AUDIT_JSON_TO_R2/)
assert.match(schedulerManifest, /audit-json-retention[^\n]+durable=1/)
assert.match(schedulerManifest, /"id": "artifact-reconcile"/)
assert.doesNotMatch(schedulerManifest, /"id": "d1-evidence-scrub"/)
assert.doesNotMatch(schedulerManifest, /"id": "legacy-evidence-migration"/)
assert.doesNotMatch(schedulerManifest, /"id": "cleanup-dlq-replay"/)
assert.doesNotMatch(schedulerManifest, /"id": "legacy-strategy-evidence-migration"/)
for (const retired of ['d1-evidence-scrub', 'legacy-evidence-migration', 'cleanup-dlq-replay', 'legacy-strategy-evidence-migration']) {
  assert.match(schedulerManifest, new RegExp(`"${retired}"`))
}
assert.match(source, /D1_MAINTENANCE_REQUEST_BUDGET_MS = 45_000/)
assert.match(source, /leaseSeconds: 300/)
assert.match(schedulerManifest, /"id": "storage-health-check"/)
assert.doesNotMatch(schedulerManifest, /"id": "storage-health-gate"/)
assert.match(schedulerManifest, /"id": "storage-integrity-audit"/)

function repairRetryDeps(authority: { allowed: boolean; reason: string }) {
  const calls: string[] = []
  return {
    calls,
    deps: {
      resolveAuthority: async () => { calls.push('authority'); return authority },
      assertGridParity: async () => { calls.push('grid_parity') },
      resume: async () => { calls.push('resume'); return true },
    },
  }
}

const frozenServingDenial = { allowed: false, reason: 'late_learning_frozen_source_or_registry_invalid' }

test('repair retry of an intent=0 run skips production authority and resumes after grid parity', async () => {
  const { calls, deps } = repairRetryDeps(frozenServingDenial)
  await resumeStrategyLearningRepairRetry(
    { runDate: '2026-12-01', retryAfterRepair: true, productionAuthorityIntent: false },
    deps,
  )
  assert.deepEqual(calls, ['grid_parity', 'resume'])
})

test('repair retry of an intent=1 run is still blocked when production authority is denied', async () => {
  const { calls, deps } = repairRetryDeps(frozenServingDenial)
  await assert.rejects(
    resumeStrategyLearningRepairRetry(
      { runDate: '2026-12-01', retryAfterRepair: true, productionAuthorityIntent: true },
      deps,
    ),
    /strategy_learning_repair_authority_denied:late_learning_frozen_source_or_registry_invalid/,
  )
  assert.deepEqual(calls, ['authority'])
})

test('repair retry of an intent=1 run checks authority before grid parity and resume', async () => {
  const { calls, deps } = repairRetryDeps({ allowed: true, reason: 'live_canonical' })
  await resumeStrategyLearningRepairRetry(
    { runDate: '2026-12-01', retryAfterRepair: true, productionAuthorityIntent: true },
    deps,
  )
  assert.deepEqual(calls, ['authority', 'grid_parity', 'resume'])
})

test('an errored run without retry_after_repair=1 stays blocked for either intent', async () => {
  for (const productionAuthorityIntent of [false, true]) {
    const { calls, deps } = repairRetryDeps({ allowed: true, reason: 'live_canonical' })
    await assert.rejects(
      resumeStrategyLearningRepairRetry(
        { runDate: '2026-12-01', retryAfterRepair: false, productionAuthorityIntent },
        deps,
      ),
      /strategy_learning_terminal_requires_explicit_repair_retry:2026-12-01/,
    )
    assert.deepEqual(calls, [])
  }
})

test('a lost resume fence still blocks an intent=0 repair retry', async () => {
  const { calls, deps } = repairRetryDeps(frozenServingDenial)
  deps.resume = async () => { calls.push('resume'); return false }
  await assert.rejects(
    resumeStrategyLearningRepairRetry(
      { runDate: '2026-12-01', retryAfterRepair: true, productionAuthorityIntent: false },
      deps,
    ),
    /strategy_learning_repair_resume_fence_lost:2026-12-01/,
  )
  assert.deepEqual(calls, ['grid_parity', 'resume'])
})

test('the manual finalizer routes its repair retry through the intent-aware gate', () => {
  const block = source.slice(
    source.indexOf("'strategy-learning-finalize': async () =>"),
    source.indexOf("'selection-reference-identity-repair': async () =>"),
  )
  assert.match(block, /resumeStrategyLearningRepairRetry\(\{[\s\S]*productionAuthorityIntent: repairedRun\.production_authority_intent === 1/)
  assert.match(block, /retryAfterRepair: c\.req\.query\('retry_after_repair'\) === '1'/)
  assert.match(block, /inspectCanonicalStrategyUniverse\(learningDb, runDate, repairedRun\.producer_run_id\)/)
  assert.match(block, /expectedCoverage:\{[\s\S]*strategyCount:\(await listStrategySpecsForLearning\(learningDb\)\)\.specs\.length/)
  const repairGate = block.indexOf('resumeStrategyLearningRepairRetry(')
  assert.ok(repairGate >= 0 && repairGate < block.indexOf('claimStrategyLearningPage(runStateDb'))
})
