import assert from 'node:assert/strict'
import {
  promoteCanonicalRun,
  retainArtifactHardReference,
  releaseArtifactHardReferencesByOwner,
  registerPipelineRun,
  runD1EvidenceScrub,
  runStorageHealthCheck,
  STORAGE_LIFECYCLE_SCHEDULE,
  writeEvidenceArtifact,
} from './artifactLifecycle'
import { tablesForDataDomainRouteReady } from './dataDomainRegistry'

class Statement {
  values: unknown[] = []
  constructor(private readonly db: MockDb, readonly sql: string) {}
  bind(...values: unknown[]) { this.values = values; return this }
  async first<T>(): Promise<T | null> { return this.db.first(this) as T | null }
  async all<T>(): Promise<{ results: T[]; meta: Record<string, unknown> }> {
    return { results: this.db.all(this) as T[], meta: this.db.queryMeta }
  }
  async run(): Promise<{ success: true }> { this.db.runs.push(this); return { success: true } }
}

class MockDb {
  runs: Statement[] = []
  batches: Statement[][] = []
  firstHandler: (statement: Statement) => unknown = () => null
  allHandler: (statement: Statement) => unknown[] = () => []
  batchHandler: (statements: Statement[]) => Array<{ success: boolean; error?: string }> =
    (statements) => statements.map(() => ({ success: true }))
  queryMeta: Record<string, unknown> = { size_after: 1 }
  prepare(sql: string) { return new Statement(this, sql) }
  first(statement: Statement) { return this.firstHandler(statement) }
  all(statement: Statement) { return this.allHandler(statement) }
  async batch(statements: Statement[]) {
    this.batches.push(statements)
    return this.batchHandler(statements)
  }
}

class MockR2 {
  objects = new Map<string, string>()
  deleted: string[] = []
  async put(key: string, body: string) { this.objects.set(key, body) }
  async get(key: string) {
    const body = this.objects.get(key)
    return body == null ? null : { text: async () => body }
  }
  async delete(key: string) { this.deleted.push(key); this.objects.delete(key) }
}

async function testR2FirstWriteVerifiesBeforeManifest(): Promise<void> {
  const db = new MockDb()
  const r2 = new MockR2()
  const manifest = await writeEvidenceArtifact({ DB: db as any, ARTIFACTS: r2 as any }, {
    domain: 'strategy',
    businessDate: '2026-07-14',
    producerRunId: 'strategy-2026-07-14',
    retentionClass: 'canonical_model_evidence',
    schemaVersion: 'strategy-evidence-v1',
    payload: { rows: [{ symbol: '2330', matched: true }] },
    rowCount: 1,
  })

  assert.equal(manifest.status, 'ready')
  assert.equal(manifest.retention_class, 'canonical_model_evidence')
  assert.match(manifest.checksum, /^sha256:/)
  assert.equal(r2.objects.has(manifest.r2_key), true)
  assert.equal(db.runs.length, 1)
  assert.match(db.runs[0].sql, /INSERT INTO run_artifacts/)
  assert.match(db.runs[0].sql, /ON CONFLICT\(artifact_id\) DO UPDATE/)
  assert.doesNotMatch(db.runs[0].sql, /hard_ref_count=excluded/)
}

async function testIdenticalRunBecomesReused(): Promise<void> {
  const db = new MockDb()
  db.firstHandler = (statement) => statement.sql.includes('FROM pipeline_runs')
    ? { run_id: 'existing-run' }
    : null
  const result = await registerPipelineRun(db as any, {
    runId: 'rerun',
    logicalRunKey: 'strategy:2026-07-14:TW:production:materialize',
    domain: 'strategy',
    businessDate: '2026-07-14',
    stage: 'materialize',
    inputFingerprint: 'sha256:same',
    codeVersion: 'abc',
    configVersion: 'v1',
  })

  assert.equal(result.status, 'reused')
  assert.equal(result.reused_from_run_id, 'existing-run')
}

async function testContentAddressDoesNotDuplicateAcrossRunIds(): Promise<void> {
  const db = new MockDb()
  const r2 = new MockR2()
  const base = {
    domain: 'screener',
    businessDate: '2026-07-14',
    retentionClass: 'canonical_model_evidence' as const,
    schemaVersion: 'screener-v2',
    payload: { rows: [{ symbol: '6712', score: 88 }] },
    rowCount: 1,
  }
  const first = await writeEvidenceArtifact({ DB: db as any, ARTIFACTS: r2 as any }, {
    ...base,
    producerRunId: 'first-run',
  })
  const rerun = await writeEvidenceArtifact({ DB: db as any, ARTIFACTS: r2 as any }, {
    ...base,
    producerRunId: 'manual-rerun',
  })

  assert.equal(rerun.artifact_id, first.artifact_id)
  assert.equal(rerun.r2_key, first.r2_key)
  assert.equal(r2.objects.size, 1)
}

async function testCanonicalPromotionSupersedesOnlyAfterVerifiedArtifact(): Promise<void> {
  const db = new MockDb()
  db.firstHandler = (statement) => {
    if (statement.sql.includes('FROM pipeline_runs')) return { status: 'ready' }
    if (statement.sql.includes('FROM run_artifacts')) return { status: 'ready', checksum_verified_at: '2026-07-14T01:00:00Z' }
    if (statement.sql.includes('FROM canonical_run_heads')) return { run_id: 'old-run' }
    return null
  }

  const result = await promoteCanonicalRun(db as any, 'screener:2026-07-14', 'new-run', 'artifact-1')

  assert.equal(result.previous_run_id, 'old-run')
  assert.equal(db.batches.length, 1)
  assert.equal(db.batches[0].length, 5)
  assert.match(db.batches[0][0].sql, /status='superseded'/)
  assert.match(db.batches[0][1].sql, /status='canonical'/)
  assert.match(db.batches[0][3].sql, /artifact_hard_references/)
  assert.match(db.batches[0][4].sql, /hard_ref_count=/)
}

async function testHardReferenceEdgesAreReachabilitySourceOfTruth(): Promise<void> {
  const db = new MockDb()
  await retainArtifactHardReference(db as any, {
    artifactId: 'artifact-1',
    ownerType: 'strategy_decision_evidence_batch',
    ownerId: 'batch-1',
  })
  assert.equal(db.batches.length, 1)
  assert.match(db.batches[0][0].sql, /INSERT INTO artifact_hard_references/)
  assert.match(db.batches[0][1].sql, /SELECT COUNT\(\*\) FROM artifact_hard_references/)

  db.allHandler = () => [{ artifact_id: 'artifact-1' }]
  const released = await releaseArtifactHardReferencesByOwner(db as any, {
    ownerType: 'strategy_decision_evidence_batch',
    ownerId: 'batch-1',
  })
  assert.equal(released, 1)
  assert.equal(db.batches.length, 2)
  assert.match(db.batches[1][0].sql, /SET active=0/)
}

async function testD1EvidenceScrubBatchesVerifiedRowsAtomically(): Promise<void> {
  const db = new MockDb()
  const selects: Statement[] = []
  db.allHandler = (statement) => {
    selects.push(statement)
    return statement.sql.includes("q.status='failed'") ? [] : Array.from({ length: 60 }, (_, index) => ({
    scrub_id: `scrub-${index}`,
    artifact_id: `artifact-${index}`,
    target_table: 'screener_funnel_items',
    target_pk_column: 'id',
    target_pk_value: String(index + 1),
    target_column: 'evidence',
    replacement_json: JSON.stringify({ artifact_id: `artifact-${index}` }),
    artifact_status: 'ready',
    checksum_verified_at: '2026-07-14T01:00:00Z',
    }))
  }

  const result = await runD1EvidenceScrub({ DB: db as any }, { limit: 1000 })

  assert.deepEqual(result, { candidates: 60, scrubbed: 60, failed: 0, blocked: 0, errors: [] })
  assert.deepEqual(db.batches.map(batch => batch.length), [50, 50, 20])
  assert.equal(db.runs.length, 0)
  assert.equal(selects.length, 2)
  assert.match(selects[0].sql, /q\.status='failed' AND q\.next_attempt_at <= \?/)
  assert.match(selects[1].sql, /q\.status='pending' AND q\.next_attempt_at IS NULL/)
  assert.equal(selects.some(statement => statement.sql.includes("status IN ('pending','failed')")), false)
}

async function testD1EvidenceScrubBisectsFailedBatchInsteadOfRetryingEveryRow(): Promise<void> {
  const db = new MockDb()
  db.allHandler = (statement) => statement.sql.includes("q.status='failed'") ? [] : Array.from({ length: 25 }, (_, index) => ({
    scrub_id: `scrub-${index}`,
    artifact_id: `artifact-${index}`,
    target_table: 'screener_funnel_items',
    target_pk_column: 'id',
    target_pk_value: String(index + 1),
    target_column: 'evidence',
    replacement_json: JSON.stringify({ artifact_id: `artifact-${index}` }),
    artifact_status: 'ready',
    checksum_verified_at: '2026-07-14T01:00:00Z',
  }))
  db.batchHandler = (statements) => {
    const hasMalformedRow = statements.some(statement => statement.values.includes('13'))
    if (hasMalformedRow) throw new Error('malformed legacy row')
    return statements.map(() => ({ success: true }))
  }

  const result = await runD1EvidenceScrub({ DB: db as any }, { limit: 1000 })

  assert.equal(result.candidates, 25)
  assert.equal(result.scrubbed, 24)
  assert.equal(result.failed, 1)
  assert.equal(result.blocked, 0)
  assert.match(result.errors[0], /scrub-12:malformed legacy row/)
  assert.equal(db.runs.length, 1)
  assert.ok(db.batches.length < 12, `expected binary isolation, got ${db.batches.length} batches`)
  assert.equal(
    db.batches.filter(batch => batch.length === 2).length,
    1,
    'only the isolated malformed row should require a singleton batch',
  )
}

function readyDomainDb(baseline: string, tables: string[]): MockDb {
  const db = new MockDb()
  db.allHandler = (statement) => {
    if (statement.sql.includes('FROM d1_migrations')) return [{ name: baseline }]
    if (statement.sql.includes('FROM sqlite_schema')) return tables.map((name) => ({ name }))
    return []
  }
  return db
}

// The ready fixtures mirror the registry that runStorageHealthCheck reads, so a new
// route-ready table cannot silently turn this health fixture red. Whether every
// registry table is actually created by a migration is asserted separately in
// domainMigrationLayout.test.ts.
const executionDomainDb = readyDomainDb('0001_execution_baseline.sql', tablesForDataDomainRouteReady('execution'))
const paperDomainTables = tablesForDataDomainRouteReady('paper')
for (const table of ['paper_corporate_entitlements_v1', 'paper_corporate_sessions_v1']) {
  assert(paperDomainTables.includes(table), `paper registry must still own ${table}`)
}
const paperDomainDb = readyDomainDb('0001_paper_baseline.sql', paperDomainTables)

async function testStorageHealthCheckUsesD1ResultSizeAndReportsTruthfulScope(): Promise<void> {
  const healthyDb = new MockDb()
  healthyDb.queryMeta = { size_after: 7_000_000_000 }
  healthyDb.firstHandler = (statement) => {
    if (statement.sql.includes('artifact_cleanup_dlq')) return { count: 0 }
    if (statement.sql.includes('FROM allocator_ev_feature_snapshots')) return { row_count: 1600, date_count: 10 }
    if (statement.sql.includes('active_references')) return { active_references: 1998, true_orphan_references: 0 }
    if (statement.sql.includes('AS backlog_cohorts')) return { backlog_cohorts: 7, progress_24h: 10 }
    return { integrity_blocked: 0, cleanup_backlog_over_24h: 0 }
  }
  const splitBindings = { EXECUTION_DB: executionDomainDb as any, PAPER_DB: paperDomainDb as any }
  const healthy = await runStorageHealthCheck({ DB: healthyDb as any, ...splitBindings })
  assert.equal(healthy.healthy, true, JSON.stringify(healthy))
  assert.equal(healthy.enforcement_scope, 'scheduler_and_producer_admission')
  assert.equal(healthy.admission_control, true)
  assert.equal(healthy.blocks_storage_producers, true)
  assert.equal(healthy.blocks_trading_path, false)
  assert.equal(healthy.artifact_active_references, 1998)
  assert.equal(healthy.artifact_true_orphan_references, 0)
  assert.equal(healthy.domain_schema.every((row) => row.ready), true)
  for (const missing of ['paper_corporate_entitlements_v1', 'paper_corporate_sessions_v1']) {
    const incomplete = await runStorageHealthCheck({ DB: healthyDb as any, ...splitBindings,
      PAPER_DB: readyDomainDb('0001_paper_baseline.sql', paperDomainTables.filter(name => name !== missing)) as any })
    assert.equal(incomplete.healthy, false)
    assert(incomplete.domain_schema.some(row => row.domain === 'paper' && row.missing_tables.includes(missing)))
  }
  assert.equal(healthy.d1_bytes, 7_000_000_000)
  assert.equal(healthy.allocator_ev_snapshot_dates, 10)
  assert.equal(healthy.legacy_retention_stalled, false)

  const overCapacityDb = new MockDb()
  overCapacityDb.queryMeta = { size_after: 8_864_489_472 }
  overCapacityDb.firstHandler = healthyDb.firstHandler
  const overCapacity = await runStorageHealthCheck({ DB: overCapacityDb as any, ...splitBindings })
  assert.equal(overCapacity.healthy, false)
  assert.equal(overCapacity.d1_utilization, 0.8864489472)

  const frozenLegacyDb = new MockDb()
  frozenLegacyDb.queryMeta = { size_after: 8_864_489_472 }
  frozenLegacyDb.firstHandler = (statement) => statement.sql.includes('AS frozen_domains')
    ? { frozen_domains: 7 }
    : healthyDb.firstHandler(statement)
  const frozenLegacy = await runStorageHealthCheck({ DB: frozenLegacyDb as any, ...splitBindings })
  assert.equal(frozenLegacy.healthy, true)
  assert.equal(frozenLegacy.legacy_capacity_role, 'frozen_rollback_source')
  assert.deepEqual(frozenLegacy.blocking_capacity_domains, [])

  const staleOpsMirrorDb = new MockDb()
  staleOpsMirrorDb.firstHandler = (statement) => statement.sql.includes('AS frozen_domains')
    ? { frozen_domains: 0 }
    : healthyDb.firstHandler(statement)
  const canonicalCutoverWins = await runStorageHealthCheck({
    DB: frozenLegacyDb as any,
    OPS_DB: staleOpsMirrorDb as any,
    ...splitBindings,
  })
  assert.equal(canonicalCutoverWins.healthy, true)
  assert.equal(canonicalCutoverWins.legacy_capacity_role, 'frozen_rollback_source')
  assert.deepEqual(canonicalCutoverWins.blocking_capacity_domains, [])

  const criticalLearningDb = new MockDb()
  criticalLearningDb.queryMeta = { size_after: 8_864_489_472 }
  const activeCritical = await runStorageHealthCheck({
    DB: frozenLegacyDb as any,
    LEARNING_DB: criticalLearningDb as any,
    ...splitBindings,
  })
  assert.equal(activeCritical.healthy, false)
  assert.equal(activeCritical.legacy_capacity_role, 'frozen_rollback_source')
  assert.deepEqual(activeCritical.blocking_capacity_domains, ['learning'])

  // D7a runway: days to 90% per domain; frozen legacy is reported but never alerted.
  const runwayHistory = (bindingName: string, latest: number, perDay: number) =>
    Array.from({ length: 8 }, (_, index) => ({
      binding_name: bindingName,
      used_bytes: latest - (7 - index) * perDay,
      observed_date: `2026-10-${String(20 + index).padStart(2, '0')}`,
    }))
  // Without active split routing the ops ledger reads from DB.
  const runwayLegacyDb = new MockDb()
  runwayLegacyDb.queryMeta = frozenLegacyDb.queryMeta
  runwayLegacyDb.firstHandler = frozenLegacyDb.firstHandler
  runwayLegacyDb.allHandler = (statement) => statement.sql.includes('FROM storage_capacity_daily')
    ? [...runwayHistory('LEARNING_DB', 8_085_000_000, 55_000_000), ...runwayHistory('DB', 8_864_489_472, 50_000_000)]
    : []
  const runwayLearningDb = new MockDb()
  runwayLearningDb.queryMeta = { size_after: 8_085_000_000 }
  const runway = await runStorageHealthCheck({
    DB: runwayLegacyDb as any,
    LEARNING_DB: runwayLearningDb as any,
    ...splitBindings,
  })
  assert.deepEqual(runway.blocking_capacity_domains, ['learning'], 'runway never changes the capacity judgement')
  assert.equal(runway.capacity_runway_error, null)
  assert.equal(runway.capacity_runway_alert_days, 30)
  const learningRunway = runway.capacity_runway.find(row => row.domain === 'learning')
  assert.equal(learningRunway?.forecast_status, 'ready')
  assert.equal(learningRunway?.projected_days_to_critical_90pct, 16)
  const legacyRunway = runway.capacity_runway.find(row => row.domain === 'legacy')
  assert.equal(legacyRunway?.projected_days_to_critical_90pct, 2)
  assert.deepEqual(runway.capacity_runway_alert_domains, ['learning'])

  // A runway read failure is reported and leaves the judgement untouched.
  const brokenRunwayDb = new MockDb()
  brokenRunwayDb.queryMeta = frozenLegacyDb.queryMeta
  brokenRunwayDb.firstHandler = frozenLegacyDb.firstHandler
  brokenRunwayDb.allHandler = (statement) => {
    if (statement.sql.includes('FROM storage_capacity_daily')) throw new Error('history_unavailable')
    return []
  }
  const brokenRunway = await runStorageHealthCheck({ DB: brokenRunwayDb as any, ...splitBindings })
  assert.equal(brokenRunway.healthy, true)
  assert.match(String(brokenRunway.capacity_runway_error), /history_unavailable/)
  assert.deepEqual(brokenRunway.capacity_runway_alert_domains, [])

  const missingAllocatorDb = new MockDb()
  missingAllocatorDb.queryMeta = { size_after: 7_000_000_000 }
  missingAllocatorDb.firstHandler = (statement) => {
    if (statement.sql.includes('artifact_cleanup_dlq')) return { count: 0 }
    if (statement.sql.includes('active_references')) return { active_references: 0, true_orphan_references: 0 }
    if (statement.sql.includes('FROM allocator_ev_feature_snapshots')) return { row_count: 0, date_count: 0 }
    if (statement.sql.includes('AS backlog_cohorts')) return { backlog_cohorts: 0, progress_24h: 0 }
    return { integrity_blocked: 0, cleanup_backlog_over_24h: 0 }
  }
  const missingAllocator = await runStorageHealthCheck({ DB: missingAllocatorDb as any, ...splitBindings })
  assert.equal(missingAllocator.healthy, false)
  assert.equal(missingAllocator.allocator_ev_snapshot_rows, 0)

  const unknownDb = new MockDb()
  unknownDb.queryMeta = {}
  unknownDb.firstHandler = healthyDb.firstHandler
  const unknown = await runStorageHealthCheck({ DB: unknownDb as any, ...splitBindings })
  assert.equal(unknown.healthy, false)
  assert.equal(unknown.d1_bytes, null)
}

async function main(): Promise<void> {
  assert.equal(STORAGE_LIFECYCLE_SCHEDULE.some((row) => row.task === 'storage-health-check'), true)
  assert.equal(STORAGE_LIFECYCLE_SCHEDULE.some((row) => row.task === 'weekly-cleanup'), true)
  assert.equal(STORAGE_LIFECYCLE_SCHEDULE.some((row) => String(row.task) === 'storage-health-gate'), false)
  assert.equal(STORAGE_LIFECYCLE_SCHEDULE.some((row) => String(row.task) === 'weekly-cleanup-v2'), false)
  assert.equal(
    STORAGE_LIFECYCLE_SCHEDULE.find((row) => row.task === 'retention-archive-only')?.cron,
    '7,22,37,52 2-6 * * *',
  )
  for (const retired of [
    'legacy-evidence-migration',
    'd1-evidence-scrub',
    'cleanup-dlq-replay',
    'legacy-learning-deletion-readiness',
    'legacy-hot-data-retirement',
    'legacy-strategy-evidence-migration',
  ]) {
    assert.equal(STORAGE_LIFECYCLE_SCHEDULE.some((row) => String(row.task) === retired), false)
  }
  await testR2FirstWriteVerifiesBeforeManifest()
  await testIdenticalRunBecomesReused()
  await testContentAddressDoesNotDuplicateAcrossRunIds()
  await testCanonicalPromotionSupersedesOnlyAfterVerifiedArtifact()
  await testHardReferenceEdgesAreReachabilitySourceOfTruth()
  await testD1EvidenceScrubBatchesVerifiedRowsAtomically()
  await testD1EvidenceScrubBisectsFailedBatchInsteadOfRetryingEveryRow()
  await testStorageHealthCheckUsesD1ResultSizeAndReportsTruthfulScope()
  console.log('artifact lifecycle tests passed')
}

main().catch((error) => {
  console.error(error)
  process.exitCode = 1
})
