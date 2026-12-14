import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { isFixedVerificationFailure, l4TargetSymbolNamesSql, loadL4TargetSymbolNames, maturityProgress, pipelineSourceErrorKind, routeCalibrationSplitCounts, unavailableStage } from './pipelineDecisionMaturity'
import {
  STRATEGY_ROUTE_MIN_TOTAL_DATES,
  STRATEGY_ROUTE_MIN_TRAIN_DATES,
  STRATEGY_ROUTE_MIN_OOS_DATES,
  STRATEGY_ROUTE_PURGE_DATES,
} from './strategyRouteCalibration'

test('maturity progress separates completed evidence volume from artifact quality', () => {
  assert.deepEqual(maturityProgress(2, 5, 'dates'), {
    current: 2,
    required: 5,
    remaining: 3,
    ratio: 0.4,
    unit: 'dates',
    complete: false,
  })
  assert.deepEqual(maturityProgress(38, 20, 'dates'), {
    current: 38,
    required: 20,
    remaining: 0,
    ratio: 1,
    unit: 'dates',
    complete: true,
  })
  assert.equal(maturityProgress(0, 0, 'rows'), null)
})

test('route split counts are observed evidence, never requirement constants', () => {
  assert.deepEqual(routeCalibrationSplitCounts({}), { train: null, purge: null, oos: null })
  assert.deepEqual(routeCalibrationSplitCounts({ train_dates: [], purge_dates: ['2026-08-25'], oos_dates: ['2026-08-26', '2026-08-27', '2026-08-28'] }), { train: 0, purge: 1, oos: 3 })
  assert.equal(routeCalibrationSplitCounts({ train_dates: ['2026-08-25', '2026-08-25'] }).train, null)
  assert.equal(routeCalibrationSplitCounts({ oos_dates: 3 }).oos, null)
})

test('route maturity threshold has one exported source of truth', () => {
  assert.equal(STRATEGY_ROUTE_MIN_TRAIN_DATES, 3)
  assert.equal(STRATEGY_ROUTE_PURGE_DATES, 5)
  assert.equal(STRATEGY_ROUTE_MIN_TOTAL_DATES, 11)
})
  assert.equal(STRATEGY_ROUTE_MIN_OOS_DATES, 3)
test('route eligibility migration only adopts exact V5 semantic carriers', () => {
  const db = new DatabaseSync(':memory:')
  try {
    db.exec(`
      CREATE TABLE strategy_route_backfill_eligibility_v1 (
        signal_date TEXT NOT NULL,
        producer_run_id TEXT NOT NULL,
        status TEXT NOT NULL,
        reference_rows INTEGER NOT NULL,
        PRIMARY KEY(signal_date, producer_run_id)
      );
      CREATE TABLE selection_reference_snapshots_v1 (
        signal_date TEXT NOT NULL,
        producer_run_id TEXT NOT NULL,
        symbol TEXT NOT NULL,
        hard_gate_passed INTEGER NOT NULL,
        strategy_challenger_route_version TEXT,
        strategy_challenger_affinity_version TEXT,
        strategy_challenger_route_score REAL
      );
      INSERT INTO strategy_route_backfill_eligibility_v1 VALUES
        ('2026-08-24', 'legacy', 'eligible', 1),
        ('2026-08-25', 'v5', 'pending_maturity', 1);
      INSERT INTO selection_reference_snapshots_v1 VALUES
        ('2026-08-24', 'legacy', '1111', 1, 'strategy-route-score-v4', 'strategy-threshold-margin-affinity-v2', 0.2),
        ('2026-08-25', 'v5', '2222', 1, 'strategy-semantic-continuous-affinity-v5', 'strategy-threshold-margin-affinity-v2', 0.3);
    `)
    db.exec(fs.readFileSync(path.join(process.cwd(), 'domain-migrations/learning/0028_strategy_route_eligibility_semantic_fence.sql'), 'utf8'))
    const legacy = db.prepare("SELECT route_version, affinity_version FROM strategy_route_backfill_eligibility_v1 WHERE producer_run_id='legacy'").get()
    const current = db.prepare("SELECT route_version, affinity_version FROM strategy_route_backfill_eligibility_v1 WHERE producer_run_id='v5'").get()
    assert.equal(legacy?.route_version, null)
    assert.equal(legacy?.affinity_version, null)
    assert.equal(current?.route_version, 'strategy-semantic-continuous-affinity-v5')
    assert.equal(current?.affinity_version, 'strategy-threshold-margin-affinity-v2')
  } finally {
    db.close()
  }
})

test('pipeline maturity API preserves canonical lineage and explicit evidence fields', () => {
  const source = fs.readFileSync(path.join(process.cwd(), 'src/lib/pipelineDecisionMaturity.ts'), 'utf8')
  const adminRead = fs.readFileSync(path.join(process.cwd(), 'src/routes/adminReadRoutes.ts'), 'utf8')
  const routeSemanticMigration = fs.readFileSync(path.join(process.cwd(), 'domain-migrations/learning/0028_strategy_route_eligibility_semantic_fence.sql'), 'utf8')
  const routes = fs.readFileSync(path.join(process.cwd(), 'src/routes/dashboardReadRoutes.ts'), 'utf8')
  const evidenceAdapter = fs.readFileSync(path.join(process.cwd(), 'src/lib/expectedReturnMaturityEvidence.ts'), 'utf8')
  const expectedReturnManifest = fs.readFileSync(path.join(process.cwd(), '../schemas/expected-return-contracts-v1.json'), 'utf8')
  const migration = fs.readFileSync(path.join(process.cwd(), 'migrations/0098_strategy_challenger_reward_and_s12_owner_closure.sql'), 'utf8')
  const shadowMigration = fs.readFileSync(path.join(process.cwd(), 'migrations/0100_expected_return_shadow_evaluation_packets.sql'), 'utf8')
  assert.match(source, /databaseForDataDomain\(env, 'learning'\)/)
  assert.match(source, /databaseForDataDomain\(env, 'market'\)/)
  assert.match(source, /sector_flow_pit_generations_v1/)
  assert.match(source, /sector-flow-pit-v1/)
  assert.match(source, /sector_source_signal_dates/)
  assert.match(source, /scope: 'promotion_gate'/)
  assert.match(source, /scope: 'lifecycle'/)
  assert.match(source, /scope: 'monitoring'/)
  assert.match(source, /scope: 'diagnostic'/)
  assert.match(source, /scope: 'production'/)
  assert.match(source, /canonical_run_heads/)
  assert.match(source, /strategy_challenger_affinity_version/)
  assert.match(source, /formal_labeler_upgrade_pending:/)
  assert.match(source, /incumbent exact-run strategy matrix \(display-only fallback\)/)
  assert.match(source, /strategy_redundancy_artifacts_v1/)
  assert.doesNotMatch(source, /CASE WHEN status='pass' THEN 0 ELSE 1 END/)
  assert.match(source, /PARTITION BY as_of_date\s+ORDER BY created_at DESC, artifact_id DESC/)
  assert.doesNotMatch(source, /ORDER BY date_count DESC, as_of_date DESC/)
  assert.match(source, /FROM strategy_redundancy_artifacts_v1\s+WHERE as_of_date<=\?\s+ORDER BY as_of_date DESC, created_at DESC/)
  assert.match(source, /FROM strategy_route_calibration_runs_v1 route_run\s+WHERE route_run\.as_of_date<=\?\s+AND route_run\.candidate_route_version=\?/)
  assert.doesNotMatch(source, /route_run\.sample_count>0|route_run\.date_count>0/)
  assert.match(source, /eligibility\.route_version=\?[\s\S]*eligibility\.affinity_version=\?/)
  assert.match(source, /m\.challenger_affinity_version=\?/)
  assert.match(routeSemanticMigration, /ADD COLUMN route_version TEXT/)
  assert.match(routeSemanticMigration, /ADD COLUMN affinity_version TEXT/)
  assert.match(routeSemanticMigration, /strategy_challenger_route_version='strategy-semantic-continuous-affinity-v5'/)
  assert.match(adminRead, /FROM strategy_route_calibration_runs_v1\s+WHERE candidate_route_version=\?/)
  assert.doesNotMatch(adminRead, /WHERE sample_count>0 AND date_count>0/)
  assert.match(adminRead, /production_effect: formalOwnerIntegrated/)
  assert.match(source, /adaptExpectedReturnCandidate/)
  assert.match(source, /adaptExpectedReturnShadow/)
  assert.match(source, /ORDER BY source_run_date DESC, updated_at DESC, artifact_id DESC/)
  assert.doesNotMatch(source, /json_extract\(offline_evidence_json/)
  assert.doesNotMatch(source, /json_extract\(validation_packet_json/)
  assert.doesNotMatch(source, /selection_champion_comparison/)
  assert.match(source, /'r_multiple'/)
  assert.match(source, /historyByStage/)
  assert.match(source, /oof_applicable/)
  assert.doesNotMatch(source, /id: 's12'/)
  assert.doesNotMatch(source, /s12_tw_calibration_artifacts/)
  assert.match(source, /model_artifact_registry/)
  assert.match(source, /expected_return_shadow_evaluation_packets/)
  assert.match(source, /model_name='l4_alpha_ev' AND candidate_type='l4_alpha_ev_refresh'/)
  assert.match(source, /model_name='allocator_ev_fusion' AND candidate_type='allocator_ev_fusion_refresh'/)
  assert.match(source, /source_run_date GLOB '\?\?\?\?-\?\?-\?\?'/)
  assert.match(source, /policy_decision\s*=\s*'shadow_only'/)
  assert.match(source, /frozen_forward_quality/)
  assert.match(source, /scope: 'prospective_forward'/)
  assert.match(source, /live_evidence_json/)
  assert.match(source, /Locked candidate mature OOS dates/)
  assert.match(source, /prospectiveCandidateStatus/)
  assert.match(source, /maturityProgress\(prospectiveDateCount, EXPECTED_RETURN_PROSPECTIVE_MIN_DATES, 'dates'\)/)
  assert.doesNotMatch(source, /candidateStatus\(l4Serving/)
  assert.doesNotMatch(source, /candidateStatus\(fusionServing/)
  assert.match(source, /Rolling cohort diagnostic corr LCB90/)
  assert.doesNotMatch(source, /gateMetric\('shadow_corr_lcb90'/)
  assert.match(source, /progress: maturityProgress\(dailyEligibleDateCount/)
  assert.match(source, /Latest weekly calibration mature dates/)
  assert.match(source, /blocker_groups: blockerGroups/)
  assert.match(source, /evidence_scopes:/)
  assert.match(source, /schema_version: 'pipeline-decision-maturity-v2'/)
  assert.match(source, /cadence: l4\?\.cadence \?\? 'unknown'/)
  assert.match(source, /role: 'candidate'/)
  assert.match(source, /date_semantic: 'candidate_cutoff'/)
  assert.match(source, /cadence: 'event-driven'/)
  assert.match(source, /role: 'serving'/)
  assert.match(source, /cadence: 'daily'/)
  assert.match(source, /role: 'monitoring'/)
  assert.match(source, /oof_unavailable_reason/)
  assert.match(source, /artifact_contract_version: evidence\.artifact_contract_version/)
  assert.match(source, /identity_valid: evidence\.identity_valid/)
  assert.doesNotMatch(source, /'NOT_EVALUATED'/)
  assert.match(source, /fusion\?\.fusion_final_comparison_reason \? null/)
  assert.match(source, /availability: fusion\?\.fusion_final_comparison_reason \? 'not_applicable'/)
  assert.match(source, /reason_code: fusion\?\.fusion_final_comparison_reason \?\?/)
  assert.match(evidenceAdapter, /residual_adjustment_model_not_validated/)
  assert.match(evidenceAdapter, /ALLOCATOR_EV_FUSION_CONTRACT\.validationSchemaVersion/)
  assert.match(evidenceAdapter, /L4_ALPHA_EV_CONTRACT\.modelVersionPrefix/)
  assert.match(expectedReturnManifest, /allocator-ev-fusion-validation-packet-v14/)
  assert.match(expectedReturnManifest, /l4-alpha-ev-ridge-v5-sector-/)
  assert.match(source, /offline candidate; production pointer and frozen-forward shadow are separate evidence scopes/)
  assert.match(shadowMigration, /model candidates, serving artifacts, training inputs, or promotion evidence/)
  assert.doesNotMatch(source, /fusion_oof_max_date \?\? l4Shadow/)
  assert.doesNotMatch(source, /fusionShadow\?\.business_date \?\? fusion\?\.source_run_date/)
  assert.doesNotMatch(source, /artifact_id: fusion\?\.artifact_id \?\? candidateState/)
  assert.doesNotMatch(shadowMigration, /model_artifact_registry/)
  assert.doesNotMatch(source, /SELECT\s+\*/i)
  assert.match(migration, /ADD COLUMN challenger_affinity_version TEXT/)
  assert.match(migration, /reference\.signal_date = matrix\.signal_date/)
  assert.match(migration, /reference\.symbol = matrix\.symbol/)
  assert.match(migration, /reference\.producer_run_id = matrix\.producer_run_id/)
  assert.match(migration, /BETWEEN '2026-07-29' AND '2026-07-31'/)
  assert.match(migration, /stock_tech_s12_multitimeframe_smc_reclaim_v1/)
  for (const stage of ['threshold_margin_affinity_v2', 'oof_redundancy', 'route_score_v2', 'l4', 'fusion']) {
    assert(source.includes(`'${stage}'`), `missing maturity stage ${stage}`)
  }
  assert.match(source, /Fusion v14 residual-adjustment candidate uses purged OOF evidence/)
  const routeStart = routes.indexOf("/api/dashboard/v4/pipeline/maturity")
  assert(routeStart >= 0)
  assert(routes.slice(routeStart, routeStart + 360).includes('requireAdminOrServiceToken'))
  // 2026-11-26: one shared Worker copy (5 min, ?fresh=1 rebuilds); browsers still never keep it and
  // a packet built during a failed sub-read is not shared.
  const routeBody = routes.slice(routeStart, routes.indexOf('dashboardReadRoutes.get(', routeStart + 1))
  assert(routeBody.includes("Cache-Control', 'no-store, max-age=0"))
  assert(routeBody.includes("workerReadCacheKey('pipeline:maturity:v2', { date })"))
  assert(routeBody.includes('cacheable: (packet) => !packet.source_query_error_count'))
  assert.match(source, /source_query_error_count: queryErrors\.length \+ \(pairedNav\?\.status === 'unavailable'/)
  // Fixed validation states stay cacheable but visible; transient read failures keep the packet out of the cache.
  assert.match(source, /recordSourceFailure\(error, queryErrors, verificationFailures, 'strategy_route_nav_publication_or_execution_unverified'\)/)
  assert.match(source, /recordSourceFailure\(error, queryErrors, verificationFailures, 'portfolio_plan_unavailable'\)/)
  assert.match(source, /console\.warn\('\[pipeline\/maturity\] source verification failed'/)
  assert.match(source, /source_verification_failures: verificationFailures/)
})
test('maturity: only free-text read failures count as transient source errors', () => {
  assert.equal(isFixedVerificationFailure(new Error('strategy_route_nav_receipt_invalid')), true)
  assert.equal(isFixedVerificationFailure(new Error('strategy_route_nav_runtime_version_unavailable')), true)
  assert.equal(isFixedVerificationFailure(new Error('l4_plan_contract_invalid')), true)
  let parseError: unknown
  try { JSON.parse('{bad') } catch (error) { parseError = error }
  assert.equal(isFixedVerificationFailure(parseError), true)
  assert.equal(isFixedVerificationFailure(new Error('D1_ERROR: Network connection lost.')), false)
  assert.equal(isFixedVerificationFailure(new Error('D1 DB is overloaded. Requests queued for too long.')), false)
  assert.equal(isFixedVerificationFailure(new TypeError('fetch failed')), false)
  // Race / retry codes are transient even though they are bare codes.
  assert.equal(isFixedVerificationFailure(new Error('nav_screener_observation_canonical_changed')), false)
  assert.equal(isFixedVerificationFailure(new Error('nav_screener_observation_canonical_ambiguous')), false)
  assert.equal(isFixedVerificationFailure(new Error('l4_plan_concurrent_change_retry')), false)
})
test('shadow maturity SQL selects one deterministic successor and projects v2 identity', () => {
  const source = fs.readFileSync(path.join(process.cwd(), 'src/lib/pipelineDecisionMaturity.ts'), 'utf8')
  const endMarker = '`).bind(requestedDate).all<ExpectedReturnShadowDbRow>()'
  const sqlEnd = source.indexOf(endMarker)
  const startMarker = 'safeQuery(() => learningDb.prepare(`'
  const markerStart = source.lastIndexOf(startMarker, sqlEnd)
  assert(markerStart >= 0 && sqlEnd > markerStart, 'shadow maturity SQL not found')
  const sql = source.slice(markerStart + startMarker.length, sqlEnd)
  const db = new DatabaseSync(':memory:')
  try {
    db.exec(fs.readFileSync(path.join(process.cwd(), 'migrations/0100_expected_return_shadow_evaluation_packets.sql'), 'utf8'))
    db.exec(fs.readFileSync(path.join(process.cwd(), 'migrations/0111_expected_return_shadow_evaluation_identity_v2.sql'), 'utf8'))
    const insert = db.prepare(`INSERT INTO expected_return_shadow_evaluation_packets(
      evaluation_id, identity_schema_version, subject_artifact_checksum,
      evaluator_contract_checksum, business_date, cohort_id,
      base_manifest_checksum, extension_manifest_checksum, model_name,
      model_version, oof_min_date, oof_max_date, oof_date_count, oof_row_count,
      quality_decision, policy_decision, validation_packet_json, artifact_path,
      artifact_checksum, created_at, updated_at
    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
    const seed = (evaluationId: string, decision: string, checksum: string) => insert.run(
      evaluationId, 'expected-return-shadow-evaluation-identity-v2',
      'c'.repeat(64), 'd'.repeat(64), '2026-08-15', 'cohort-x',
      'b'.repeat(64), 'e'.repeat(64), 'l4_alpha_ev',
      'l4-alpha-ev-ridge-v5-sector-test', '2026-07-01', '2026-07-31',
      20, 200, decision, 'shadow_only', '{}', `shadow/${checksum}.json`,
      checksum, '2026-08-15T00:00:00Z', '2026-08-15T00:00:00Z',
    )
    seed('f'.repeat(64), 'PASS', 'a'.repeat(64))
    seed('a'.repeat(64), 'FAIL', '9'.repeat(64))
    const rows = db.prepare(sql).all('2026-08-15') as Array<Record<string, unknown>>
    assert.equal(rows.length, 1)
    assert.equal(rows[0].evaluation_id, 'f'.repeat(64))
    assert.equal(rows[0].quality_decision, 'PASS')
    assert.equal(rows[0].identity_schema_version, 'expected-return-shadow-evaluation-identity-v2')
    assert.equal(rows[0].subject_artifact_checksum, 'c'.repeat(64))
    assert.equal(rows[0].evaluator_contract_checksum, 'd'.repeat(64))
  } finally {
    db.close()
  }
})


test('sector readiness accepts three immutable layers, rejects future or incomplete evidence', () => {
  const source = fs.readFileSync(path.join(process.cwd(), 'src/lib/pipelineDecisionMaturity.ts'), 'utf8')
  const start = source.indexOf('      WITH session_calendar AS (')
  const end = source.indexOf('`).bind(requestedDate).first<SectorPitReadiness>()', start)
  const sql = source.slice(start, end).trim()
  const db = new DatabaseSync(':memory:')
  try {
    db.exec(`CREATE TABLE canonical_market_daily (date TEXT, stock_id TEXT, source TEXT);
      CREATE TABLE sector_flow_pit_generations_v1 (signal_date TEXT, available_at TEXT, payload_json TEXT, payload_checksum TEXT, row_count INTEGER);
      CREATE TABLE sector_taxonomy_snapshot_runs_v1 (snapshot_id TEXT, status TEXT, expected_row_count INTEGER, persisted_row_count INTEGER, completed_at TEXT);
      INSERT INTO canonical_market_daily VALUES ('2026-09-08','0050','finlab.price'),('2026-09-09','0050','finlab.price');`)
    const layers = ['industry', 'industry_theme', 'subindustry']
    const payload = { schema_version: 'sector-flow-pit-generation-v1', date: '2026-09-08',
      snapshot_ids: Object.fromEntries(layers.map(x => [x, x])),
      rows: layers.map(classification => ({ classification, pit_lineage_version: 'sector-flow-pit-v1' })) }
    for (const layer of layers) db.prepare('INSERT INTO sector_taxonomy_snapshot_runs_v1 VALUES (?, ?, 1, 1, ?)').run(layer, 'ready', '2026-09-08T10:00:00Z')
    db.prepare('INSERT INTO sector_flow_pit_generations_v1 VALUES (?, ?, ?, ?, 3)').run('2026-09-08','2026-09-08T15:00:00Z', JSON.stringify(payload), 'a'.repeat(64))
    assert.equal(db.prepare(sql).get('2026-09-09')?.signal_dates, 1)
    db.exec("UPDATE sector_flow_pit_generations_v1 SET available_at='2026-09-09T14:00:00Z'")
    assert.equal(db.prepare(sql).get('2026-09-09')?.signal_dates, 0)
    db.exec("UPDATE sector_flow_pit_generations_v1 SET available_at='2026-09-08T15:00:00Z'; UPDATE sector_taxonomy_snapshot_runs_v1 SET status='pending' WHERE snapshot_id='industry'")
    assert.equal(db.prepare(sql).get('2026-09-09')?.signal_dates, 0)
  } finally { db.close() }
})

test('maturity: a read failure is a source error kind, never a gate blocker carrying the raw message', () => {
  const overloaded = 'D1_ERROR: D1 DB is overloaded. Too many resources consumed within a 10 second window.'
  assert.equal(pipelineSourceErrorKind(overloaded), 'd1_overloaded')
  assert.equal(pipelineSourceErrorKind('D1_ERROR: no such table: x'), 'query_failed')
  const stage = unavailableStage('threshold_margin_affinity_v2', 'L1', 'T', '2026-11-27', 'src',
    [overloaded, null, 'D1_ERROR: no such column: y', 'canonical_run_head_missing'])
  assert.deepEqual(stage.blockers, ['canonical_run_head_missing'])
  assert.deepEqual(stage.source_errors, ['d1_overloaded', 'query_failed'])
  assert.ok(!JSON.stringify(stage).includes('D1_ERROR'), 'the raw message stays out of the packet')
  const clean = unavailableStage('oof_redundancy', 'L1.25', 'O', '2026-11-27', 'src', ['strategy_route_nav_publication_or_execution_unverified'])
  assert.deepEqual(clean.blockers, ['strategy_route_nav_publication_or_execution_unverified'])
  assert.equal('source_errors' in clean, false)
})

test('L4 symbol_names resolves held/non-held plan targets via stocks symbol index and leaves missing symbols null without error', async () => {
  const db = new DatabaseSync(':memory:')
  try {
    db.exec(fs.readFileSync(path.join(process.cwd(), 'domain-schemas/core.sql'), 'utf8'))
    const insertStock = db.prepare('INSERT INTO stocks(symbol, name, market) VALUES (?, ?, ?)')
    insertStock.run('2330', '台積電', 'TWSE') // held position not in pending batch
    insertStock.run('2454', '聯發科', 'TWSE') // non-held target not in pending batch

    const plan = db.prepare(`EXPLAIN QUERY PLAN ${l4TargetSymbolNamesSql(3)}`)
      .all('2330', '2454', '9999')
      .map((row) => String(row.detail))
    assert.ok(
      plan.some((d) => /SEARCH stocks USING INDEX (?:sqlite_autoindex_stocks_1|idx_stocks_symbol) \(symbol=\?\)/.test(d)),
      plan.join(' | '),
    )
    assert.ok(!plan.some((d) => /^SCAN stocks\b/.test(d)), plan.join(' | '))

    let queryCount = 0
    const fakeD1 = {
      prepare(sql: string) {
        let args: unknown[] = []
        const stmt = {
          bind(...values: unknown[]) { args = values; return stmt },
          async all() {
            queryCount += 1
            return { results: db.prepare(sql).all(...(args as any[])), success: true }
          },
        }
        return stmt
      },
    } as unknown as D1Database

    // Simulate L4 plan targets: 2330 (held, current_weight > 0, not in pending batch),
    // 2454 (non-held, current_weight = 0, not in pending batch), 9999 (missing from stocks).
    const names = await loadL4TargetSymbolNames(fakeD1, ['2330', '2454', '9999', '2330'])
    assert.deepEqual(names, { '2330': '台積電', '2454': '聯發科' })
    assert.equal(names['9999'] ?? null, null)
    assert.equal(queryCount, 1)

    // Empty target list issues 0 DB queries and returns {}.
    assert.deepEqual(await loadL4TargetSymbolNames(fakeD1, []), {})
    assert.equal(queryCount, 1)
  } finally {
    db.close()
  }
})
