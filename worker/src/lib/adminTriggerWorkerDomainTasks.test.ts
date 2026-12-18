import { strict as assert } from 'node:assert'
import * as fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  buildAdminWorkerDomainTaskMap,
  classifyManualFinalizeFailure,
  normalizeAndValidateAuditJsonTargets,
  resumeStrategyLearningRepairRetry,
  summarizeMlControllerWarmupTargets,
} from './adminTriggerWorkerDomainTasks'
import {
  isTransientD1Overload,
  STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES,
} from './strategyLearningRecoveryWatchdog'
import { STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX } from './strategyLearningRunState'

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

test('manual finalizer verifies canonical grid parity before completion and handles pre-materialization D1 overload transiently', () => {
  const block = source.slice(
    source.indexOf("'strategy-learning-finalize': async () =>"),
    source.indexOf("'selection-reference-identity-repair': async () =>"),
  )
  const verifyCall = block.indexOf('await verifyOrRepairCanonicalStrategyDecisionGrid(learningDb')
  const completeCall = block.indexOf('const coverage = await completeStrategyLearningRun')
  assert.ok(verifyCall >= 0 && verifyCall < completeCall,
    'canonical matrix/log parity must be verified before completing materialization')

  const strategyLearningSource = fs.readFileSync('src/lib/strategyLearning.ts', 'utf8')
  const verifyOrRepairBody = strategyLearningSource.slice(
    strategyLearningSource.indexOf('export async function verifyOrRepairCanonicalStrategyDecisionGrid'),
    strategyLearningSource.indexOf('export async function assertCanonicalStrategyDecisionGridParity'),
  )
  assert.ok(
    verifyOrRepairBody.indexOf('assertCanonicalStrategyDecisionGridParity(') >= 0
      && verifyOrRepairBody.indexOf('assertCanonicalStrategyDecisionGridParity(')
        < verifyOrRepairBody.indexOf('repairHistoricalStrategyDecisionGrid('),
    'canonical matrix/log parity must be verified before completing materialization',
  )

  assert.match(
    block,
    /isTransientD1Overload[\s\S]*?import\('\.\/strategyLearningRecoveryWatchdog'\)/,
    'must import isTransientD1Overload from strategyLearningRecoveryWatchdog',
  )

  const catchBlock = block.slice(block.indexOf('} catch (error) {'))
  const transientCheck = catchBlock.indexOf('isTransientD1Overload(error)')
  const releaseCall = catchBlock.indexOf('releaseStrategyLearningPageForRetry(runStateDb')
  const transientThrow = catchBlock.indexOf('throw new Error(decision.thrownMessage)')
  const failCall = catchBlock.indexOf('failStrategyLearningRun(runStateDb')
  const postVerifyErrorLog = catchBlock.indexOf("logSchedulerResult(c.env.KV, 'post-verify-chain'")
  assert.ok(transientCheck >= 0, 'manual catch must inspect isTransientD1Overload')
  assert.ok(releaseCall > transientCheck, 'manual catch must release page on transient overload')
  assert.ok(transientThrow > releaseCall, 'manual catch must throw after releasing page')
  assert.ok(transientThrow < failCall, 'transient release must exit before failStrategyLearningRun')
  assert.ok(transientThrow < postVerifyErrorLog, 'transient release must exit before writing post-verify-chain error log')
  const transientBranch = catchBlock.slice(transientCheck, failCall)
  assert.doesNotMatch(transientBranch, /UPDATE_QUEUE\.send/, 'manual transient release must not enqueue a queue message')
})

test('classifyManualFinalizeFailure releases transient D1 overload within retry budget', () => {
  const err = new Error('D1_ERROR: D1 DB is overloaded')
  assert.equal(isTransientD1Overload(err), true)
  const decision = classifyManualFinalizeFailure({
    runDate: '2026-12-01',
    error: err,
    materializationValidated: false,
    terminalPolicyClosureFailure: false,
    isTransientOverload: isTransientD1Overload(err),
    retries: 0,
    maxRetries: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES,
    transientPrefix: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX,
    nowMs: 1_700_000_000_000,
  })
  assert.equal(decision.action, 'release_transient')
  assert.equal(decision.retry, 1)
  assert.equal(decision.maxRetries, STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES)
  assert.equal(
    decision.releaseError,
    `${STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX}1/${STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES}:at=1700000000000:D1_ERROR: D1 DB is overloaded`,
  )
  assert.equal(
    decision.thrownMessage,
    `strategy_learning_finalize_transient_released:2026-12-01:retry=1/${STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES}:D1_ERROR: D1 DB is overloaded`,
  )
})

test('classifyManualFinalizeFailure exhausts budget into terminal failure with queue-compatible prefix', () => {
  const err = new Error('D1_ERROR: D1 DB is overloaded')
  const decision = classifyManualFinalizeFailure({
    runDate: '2026-12-01',
    error: err,
    materializationValidated: false,
    terminalPolicyClosureFailure: false,
    isTransientOverload: isTransientD1Overload(err),
    retries: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES,
    maxRetries: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES,
    transientPrefix: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX,
  })
  assert.equal(decision.action, 'terminal')
  assert.equal(decision.exhausted, true)
  assert.equal(
    decision.failureMessage,
    `strategy_learning_materialize_transient_exhausted:retries=${STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES}:D1_ERROR: D1 DB is overloaded`,
  )
})

test('classifyManualFinalizeFailure keeps deterministic errors and post-materialization errors on terminal/defer path', () => {
  for (const err of [
    new Error('strategy_decision_canonical_parity_failed:2026-12-01:rows=1/2/2:evaluable=1/2:mismatch=1'),
    new Error('D1_ERROR: near "SELEC": syntax error'),
    new Error('D1_ERROR: UNIQUE constraint failed: strategy_decision_log.decision_id'),
  ]) {
    assert.equal(isTransientD1Overload(err), false, err.message)
    const decision = classifyManualFinalizeFailure({
      runDate: '2026-12-01',
      error: err,
      materializationValidated: false,
      terminalPolicyClosureFailure: false,
      isTransientOverload: isTransientD1Overload(err),
      retries: 0,
      maxRetries: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES,
      transientPrefix: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX,
    })
    assert.equal(decision.action, 'terminal')
    assert.equal(decision.exhausted, false)
    assert.equal(decision.failureMessage, err.message)
  }

  const postMat = classifyManualFinalizeFailure({
    runDate: '2026-12-01',
    error: new Error('D1_ERROR: D1 DB is overloaded'),
    materializationValidated: true,
    terminalPolicyClosureFailure: false,
    isTransientOverload: true,
    retries: 0,
    maxRetries: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES,
    transientPrefix: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_PREFIX,
  })
  assert.equal(postMat.action, 'terminal')
  assert.equal(postMat.exhausted, false)
})

function manualFinalizeFixture(options: {
  initialRetries?: number
  learningError: Error
}) {
  const date = '2026-12-01'
  const runId = 'run-manual-1'
  const ops = new DatabaseSync(':memory:')
  ops.exec(fs.readFileSync('domain-schemas/ops.sql', 'utf8'))
  ops.prepare(`
    INSERT INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status)
    VALUES (?, 'post_verify_chain', ?, 'waiting')
  `).run(date, runId)
  ops.prepare(`
    INSERT INTO strategy_learning_runs(
      business_date, canonical_run_id, producer_run_id, status, cursor_symbol,
      expected_candidates, processed_candidates, strategy_count,
      expected_decision_rows, persisted_decision_rows, production_authority_intent
    ) VALUES (?, ?, 'producer-1', 'queued', '9958', 2, 2, 1, 2, 2, 0)
  `).run(date, runId)

  const wrapSqlite = (sqlite: DatabaseSync) => {
    const stmt = (sql: string, args: any[] = []) => {
      const s = {
        bind(...values: any[]) { return stmt(sql, values) },
        async first() { return sqlite.prepare(sql).get(...args) ?? null },
        async all() { return { results: sqlite.prepare(sql).all(...args), success: true, meta: {} } },
        async run() { return { success: true, meta: { changes: Number(sqlite.prepare(sql).run(...args).changes) } } },
      }
      return s
    }
    return { prepare: (sql: string) => stmt(sql) } as unknown as D1Database
  }

  const learningDb = {
    prepare() {
      const s = {
        bind() { return s },
        async first() { throw options.learningError },
        async all() { throw options.learningError },
        async run() { throw options.learningError },
      }
      return s
    },
  } as unknown as D1Database

  const kvStore = new Map<string, string>()
  const retryKey = `strategy-learning:materialize-transient-retries:${date}:${runId}`
  if (options.initialRetries != null) kvStore.set(retryKey, String(options.initialRetries))
  const kv = {
    async get(key: string, type?: string) {
      const val = kvStore.get(key) ?? null
      return type === 'json' && val ? JSON.parse(val) : val
    },
    async put(key: string, value: string) {
      kvStore.set(key, value)
    },
  } as unknown as KVNamespace

  const queuedMessages: unknown[] = []
  const c = {
    env: {
      MULTI_D1_ACTIVE_DOMAINS: 'ops,learning',
      DB: wrapSqlite(ops),
      OPS_DB: wrapSqlite(ops),
      LEARNING_DB: learningDb,
      KV: kv,
      UPDATE_QUEUE: {
        async send(msg: unknown) { queuedMessages.push(msg) },
      },
    },
    req: {
      query(name: string) {
        return name === 'date' ? date : undefined
      },
      header() { return undefined },
    },
  }
  const tasks = buildAdminWorkerDomainTaskMap(c, {} as any)
  return {
    date,
    runId,
    retryKey,
    ops,
    kvStore,
    queuedMessages,
    run: () => tasks['strategy-learning-finalize'](),
  }
}

test('manual strategy-learning-finalize releases run to queued on transient D1 overload within budget without failing post-verify or evening-chain', async () => {
  const f = manualFinalizeFixture({
    learningError: new Error('D1_ERROR: D1 DB is overloaded'),
  })
  try {
    await assert.rejects(
      f.run(),
      { message: /^strategy_learning_finalize_transient_released:2026-12-01:retry=1\/6:D1_ERROR: D1 DB is overloaded$/ },
    )
    const runRow = f.ops.prepare(
      'SELECT status, cursor_symbol, lease_owner, lease_expires_at, last_error FROM strategy_learning_runs WHERE business_date=?',
    ).get(f.date) as any
    assert.equal(runRow.status, 'queued')
    assert.equal(runRow.cursor_symbol, '9958')
    assert.equal(runRow.lease_owner, null)
    assert.equal(runRow.lease_expires_at, null)
    assert.match(String(runRow.last_error), /^strategy_learning_materialize_transient_retry:1\/6:at=\d+:D1_ERROR: D1 DB is overloaded$/)

    const stageRow = f.ops.prepare(
      "SELECT status FROM pipeline_stage_runs WHERE business_date=? AND stage='post_verify_chain'",
    ).get(f.date) as any
    assert.equal(stageRow.status, 'waiting')

    assert.equal(f.kvStore.get(f.retryKey), '1')
    assert.equal(f.queuedMessages.length, 0)
    const learningLog = JSON.parse(f.kvStore.get(`scheduler:run:strategy-learning:${f.date}`) ?? 'null')
    assert.equal(learningLog?.status, 'running')
    assert.equal(f.kvStore.get(`scheduler:run:post-verify-chain:${f.date}`), undefined)
    assert.equal(f.kvStore.get(`scheduler:run:evening-chain:${f.date}`), undefined)
  } finally {
    f.ops.close()
  }
})

test('manual strategy-learning-finalize takes terminal path with exhausted prefix once retry budget is spent', async () => {
  const f = manualFinalizeFixture({
    initialRetries: STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES,
    learningError: new Error('D1_ERROR: D1 DB is overloaded'),
  })
  try {
    await assert.rejects(f.run(), /D1_ERROR: D1 DB is overloaded/)
    const runRow = f.ops.prepare(
      'SELECT status, last_error FROM strategy_learning_runs WHERE business_date=?',
    ).get(f.date) as any
    assert.equal(runRow.status, 'error')
    assert.equal(
      runRow.last_error,
      `strategy_learning_materialize_transient_exhausted:retries=${STRATEGY_LEARNING_MATERIALIZE_TRANSIENT_MAX_RETRIES}:D1_ERROR: D1 DB is overloaded`,
    )
    const stageRow = f.ops.prepare(
      "SELECT status FROM pipeline_stage_runs WHERE business_date=? AND stage='post_verify_chain'",
    ).get(f.date) as any
    assert.equal(stageRow.status, 'error')
    assert.equal(JSON.parse(f.kvStore.get(`scheduler:run:post-verify-chain:${f.date}`) ?? 'null')?.status, 'error')
    assert.equal(JSON.parse(f.kvStore.get(`scheduler:run:evening-chain:${f.date}`) ?? 'null')?.status, 'error')
  } finally {
    f.ops.close()
  }
})

test('manual strategy-learning-finalize keeps deterministic errors on terminal path without consuming transient budget', async () => {
  const f = manualFinalizeFixture({
    learningError: new Error('strategy_decision_canonical_matrix_not_ready:2026-12-01'),
  })
  try {
    await assert.rejects(f.run(), /strategy_decision_canonical_matrix_not_ready:2026-12-01/)
    const runRow = f.ops.prepare(
      'SELECT status, last_error FROM strategy_learning_runs WHERE business_date=?',
    ).get(f.date) as any
    assert.equal(runRow.status, 'error')
    assert.equal(runRow.last_error, 'strategy_decision_canonical_matrix_not_ready:2026-12-01')
    assert.equal(f.kvStore.get(f.retryKey), undefined)
    assert.equal(JSON.parse(f.kvStore.get(`scheduler:run:post-verify-chain:${f.date}`) ?? 'null')?.status, 'error')
    assert.equal(JSON.parse(f.kvStore.get(`scheduler:run:evening-chain:${f.date}`) ?? 'null')?.status, 'error')
  } finally {
    f.ops.close()
  }
})

// board#736 ③b: the nightly kv-config-drift task fails (the scheduler alerts) when trading:risk_config has a field
// the daily packet would report in config_fields_from_default, or a KV-owned field is missing (fails closed).
test('kv-config-drift fails on risk_config fields from default or a missing KV-owned field', async () => {
  const { RISK_CONFIG_FIXTURE } = await import('./riskConfig.testSupport')
  const run = async (portfolio: Record<string, unknown>) => {
    const raw = JSON.stringify({ ...RISK_CONFIG_FIXTURE, portfolio })
    const kv = { get: async (key: string, type?: string) => key === 'trading:risk_config' ? (type === 'json' ? JSON.parse(raw) : raw) : null }
    const c = { env: { KV: kv }, req: { query: () => undefined, header: () => undefined } }
    try { return await buildAdminWorkerDomainTaskMap(c, {} as any)['kv-config-drift']() } catch (error) { return String((error as Error).message) }
  }
  const { slotFloorCapByLevel: _cap, ...withoutCap } = RISK_CONFIG_FIXTURE.portfolio
  // The task throws (scheduler alert) naming the failed checks; the digest check also fails here (no digest key).
  const missingOwned = String(await run(withoutCap))
  assert.match(missingOwned, /risk_config_ownership failed/)
  assert.match(missingOwned, /missing_portfolio\.slotFloorCapByLevel/)
  assert.match(missingOwned, /failed_checks=[a-z0-9_,]*risk_config_ownership/)
  const { marketShockOrangePct: _shock, ...withoutShock } = RISK_CONFIG_FIXTURE.portfolio
  const defaulted = String(await run(withoutShock))
  assert.match(defaulted, /risk_config_ownership failed config_fields_from_default=\["portfolio\.marketShockOrangePct"\]/)
  assert.match(defaulted, /failed_checks=[a-z0-9_,]*risk_config_ownership/)
  const complete = String(await run(RISK_CONFIG_FIXTURE.portfolio))
  assert.match(complete, /risk_config_ownership ok/)
  assert.doesNotMatch(complete, /failed_checks=[a-z0-9_,]*risk_config_ownership/)
})
