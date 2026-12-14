/**
 * Card #200 Phase A Worker tests (T-W1..T-W4, l4DistributionClosure Paper-only, verify-v2 waiting callback).
 */
import assert from 'node:assert/strict'
import test from 'node:test'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { readDomainSchema, seedPaperL4PortfolioHead } from './domainSchemaReplay.testSupport'
import {
  servingPredictionsChecksum,
  verifyStoredPublication,
  type ServingPredictionRow,
  type ServingPublication,
} from './premarketPublicationReceipt'
import { inspectL4DistributionClosure, verifyL4DailyClosure } from './l4DistributionClosure'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { hmmLineage } from './hmmLifecycle'
import { captureL4AccountContext } from './l4AccountContext'
import { L4_POLICY_V2 } from './l4PolicySchema'
import { storeL4PortfolioPlan } from './l4PortfolioPlan'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import { loadPendingBuySnapshot } from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'

const hex64 = (c: string) => c.repeat(64)

function canonical(v: unknown): string {
  if (Array.isArray(v)) return '[' + v.map(canonical).join(',') + ']'
  if (v && typeof v === 'object') {
    return '{' + Object.keys(v as Record<string, unknown>).sort()
      .map((k) => JSON.stringify(k) + ':' + canonical((v as Record<string, unknown>)[k])).join(',') + '}'
  }
  return JSON.stringify(v)
}

function signedPublication(body: Omit<ServingPublication, 'checksum'>): ServingPublication {
  const checksum = createHash('sha256').update(canonical(body)).digest('hex')
  return { ...body, checksum }
}

function makeSqliteDb(sql: DatabaseSync) {
  const statement = (query: string, args: any[] = []): any => ({
    bind: (...values: any[]) => statement(query, values),
    first: async () => sql.prepare(query).get(...args) ?? null,
    all: async () => ({ success: true, results: sql.prepare(query).all(...args) }),
    run: async () => {
      const r = sql.prepare(query).run(...args)
      return { success: true, meta: { changes: Number(r.changes) } }
    },
  })
  return { prepare: statement }
}

function brokenLearningDb(message = 'D1_ERROR: Exceeded maximum DB size (code: 7500)') {
  const fail = async () => { throw new Error(message) }
  const stmt: any = () => ({ bind: () => stmt(), first: fail, all: fail, run: fail })
  return { prepare: stmt, batch: fail }
}

// ── T-W1: verifyStoredPublication reads Paper authority only, survives Learning outage ──

test('T-W1: verifyStoredPublication passes for persistence=learning and outbox when LEARNING_DB throws', async () => {
  const paperSql = new DatabaseSync(':memory:')
  paperSql.exec(readDomainSchema('paper'))
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec('CREATE TABLE daily_recommendations(date TEXT, symbol TEXT, alpha_allocation TEXT);')

  try {
    const planId = hex64('a')
    const policyId = hex64('b')
    const snapshotId = hex64('e')
    const runId = 'run-1211'
    const signalDate = '2026-12-11'
    const tradeDate = '2026-12-14'
    const plan: any = {
      execution_scope: 'paper',
      signal_date: signalDate,
      plan_id: planId,
      policy_identity: policyId,
      targets: { '2330': { weight: 0.2 } },
    }
    const source = { run_id: runId, run_date: signalDate, checksum: hex64('c') }
    const context = { trade_date: tradeDate, checksum: hex64('d') }

    paperSql.prepare(
      'INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,1,?,?)',
    ).run(planId, signalDate, policyId, snapshotId, JSON.stringify(plan))
    paperSql.prepare(
      `INSERT INTO allocation_context_manifests_v1(snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at)
       VALUES(?,?,?,'allocation_context',?,?,256,1,1,'2026-12-11T00:15:00Z')`,
    ).run(snapshotId, signalDate, runId, hex64('f'), `paired-nav-cold/v1/${hex64('f')}.json.gz`)

    const predRow: ServingPredictionRow = {
      stock_id: 1,
      entry_price: 1000,
      stop_loss: 950,
      target1: 1080,
      target2: 1120,
      forecast_data: JSON.stringify({ signal: 'BUY', ensemble_v2: { signal: 'BUY' } }),
    }
    paperSql.prepare(
      `INSERT INTO premarket_serving_predictions_v1(prediction_date,stock_id,producer_run_id,model_name,entry_price,stop_loss,target1,target2,forecast_data,execution_checksum)
       VALUES(?,?,?,'ensemble',?,?,?,?,?,?)`,
    ).run(signalDate, predRow.stock_id, runId, predRow.entry_price, predRow.stop_loss, predRow.target1, predRow.target2, predRow.forecast_data, hex64('9'))

    coreSql.prepare('INSERT INTO daily_recommendations VALUES(?,?,?)').run(
      signalDate,
      '2330',
      JSON.stringify({
        plan_id: planId,
        policy_identity: policyId,
        expected_return_owner: 'l4_distribution',
        engine: 'sparse_tangent_inverse_risk',
        allocation_weight: 0.2,
      }),
    )

    const predsChecksum = await servingPredictionsChecksum([predRow])
    const env: any = {
      DB: makeSqliteDb(coreSql),
      CORE_DB: makeSqliteDb(coreSql),
      PAPER_DB: makeSqliteDb(paperSql),
      LEARNING_DB: brokenLearningDb(),
      MULTI_D1_ACTIVE_DOMAINS: 'core,paper,learning',
      MULTI_D1_STRICT: 'true',
    }

    for (const persistence of ['learning', 'outbox'] as const) {
      const publication = signedPublication({
        schema_version: 'premarket-serving-publication-v1',
        run_id: runId,
        signal_date: signalDate,
        trade_date: tradeDate,
        context_checksum: context.checksum,
        l3_checksum: source.checksum,
        plan_id: planId,
        policy_identity: policyId,
        allocation_snapshot_id: snapshotId,
        target_count: 1,
        closure: {
          prediction_seed_symbols: 1,
          prediction_symbols: 1,
          predictions_written: 6,
          prediction_symbol_closure_passed: true,
          incomplete_active_model_symbols: 0,
          recommendation_seed_rows: 1,
          recommendation_closed_rows: 1,
          recommendation_row_closure_passed: true,
          serving_predictions_count: 1,
          serving_predictions_checksum: predsChecksum,
          predictions_persistence: persistence,
        },
      })
      await verifyStoredPublication(env, { publication, source, context, plan })
    }

    // Fail-closed: invalid predictions_persistence rejected.
    const badPersist = signedPublication({
      schema_version: 'premarket-serving-publication-v1',
      run_id: runId,
      signal_date: signalDate,
      trade_date: tradeDate,
      context_checksum: context.checksum,
      l3_checksum: source.checksum,
      plan_id: planId,
      policy_identity: policyId,
      allocation_snapshot_id: snapshotId,
      target_count: 1,
      closure: {
        prediction_seed_symbols: 1,
        prediction_symbols: 1,
        predictions_written: 6,
        prediction_symbol_closure_passed: true,
        incomplete_active_model_symbols: 0,
        recommendation_seed_rows: 1,
        recommendation_closed_rows: 1,
        recommendation_row_closure_passed: true,
        serving_predictions_count: 1,
        serving_predictions_checksum: predsChecksum,
        predictions_persistence: 'none',
      },
    })
    await assert.rejects(verifyStoredPublication(env, { publication: badPersist, source, context, plan }), /premarket_serving_receipt_closure_mismatch/)

    // Fail-closed: tampered Paper serving prediction rejected.
    paperSql.prepare('UPDATE premarket_serving_predictions_v1 SET stop_loss=900 WHERE stock_id=1').run()
    const validPub = signedPublication({
      schema_version: 'premarket-serving-publication-v1',
      run_id: runId,
      signal_date: signalDate,
      trade_date: tradeDate,
      context_checksum: context.checksum,
      l3_checksum: source.checksum,
      plan_id: planId,
      policy_identity: policyId,
      allocation_snapshot_id: snapshotId,
      target_count: 1,
      closure: {
        prediction_seed_symbols: 1,
        prediction_symbols: 1,
        predictions_written: 6,
        prediction_symbol_closure_passed: true,
        incomplete_active_model_symbols: 0,
        recommendation_seed_rows: 1,
        recommendation_closed_rows: 1,
        recommendation_row_closure_passed: true,
        serving_predictions_count: 1,
        serving_predictions_checksum: predsChecksum,
        predictions_persistence: 'outbox',
      },
    })
    await assert.rejects(verifyStoredPublication(env, { publication: validPub, source, context, plan }), /premarket_serving_receipt_closure_mismatch/)
  } finally {
    paperSql.close()
    coreSql.close()
  }
})

// ── T-W2: pendingBuyOrchestrator reads Paper serving predictions single source (no Learning fallback) ──

test('T-W2: setupMorningPendingBuys reads Paper premarket_serving_predictions_v1 even when Learning throws', async () => {
  const f = l4NativeFixture()
  f.ports.nowMs = Date.parse('2026-09-14T07:15:00+08:00')
  f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
  f.ports.fetchFrozen = async () => new Response('', { status: 503 })
  try {
    f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    f.kvs.set('ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS,
      recent_accuracy_30d: 0.6,
      computed_at: '2026-09-11T14:40:00+08:00',
      provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
    }))
    f.sqls.core.exec("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,10,'green'),('2026-09-10',30000,10,'green')")
    f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',.6,60)")
    f.sqls.market.exec("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')")
    f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' })))
    f.seedRiskQuality('2026-09-11')
    f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: hex64('a'), base_artifact_set_checksum: hex64('b') }
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)').run(...Object.values(l3))
    f.cfg.l4Distribution = {
      policy_schema: L4_POLICY_V2,
      scope: 'private_research',
      constraints: { risk_aversion: 2, alpha_strength: 1, turnover_penalty: 0, l2_penalty: 0, return_history_lookback_sessions: 252, cost_objective: 'entry_round_trip_v1' },
      artifact: { schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: hex64('c'), l3_identity: l3 },
      opb: { schema_version: 'l4-opb-relative-arms-v2', enabled: false, reward_window_observations: 60, reward_half_life_observations: 20, arms: [{ id: 'base' }] },
    } as any
    f.cfg.circuit = { ...f.cfg.circuit, positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 }, lossStreak: 0.5 } } as any
    delete (f.cfg.position as any).maxPctOfPortfolio
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','fixture','TWSE')")
    f.sqls.market.exec("INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(1,'2026-09-11',100,102,98,100,100,1000000)")
    f.sqls.core.prepare(`INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,alpha_allocation)
      VALUES(1,'2330','fixture','2026-09-11',1,50,'synthetic fixture','BUY',.75,1,1,1,?)`).run(
      JSON.stringify({ engine: 'sparse_tangent_inverse_risk', selected: true, hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)) }),
    )
    // Populate Paper serving predictions ONLY (Learning predictions table has NO row, and per-model Learning read throws).
    f.sqls.paper.prepare(
      `INSERT INTO premarket_serving_predictions_v1(prediction_date,stock_id,producer_run_id,model_name,entry_price,stop_loss,target1,target2,forecast_data)
       VALUES('2026-09-11',1,'run-0911','ensemble',99.5,91.0,111.0,118.0,?)`,
    ).run(JSON.stringify({ signal: 'BUY', ensemble_v2: { signal: 'BUY', forecast_pct: 0.04 } }))

    const raw: any = {
      execution_scope: 'private_research', schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', parent_plan_id: null,
      account_anchor: account.account_anchor, policy_identity: hex64('d'), model_checksum: hex64('c'), l3_identity: l3,
      signal_date: '2026-09-11', account_id: 1, nav_at_decision: 1e6, weights: { '2330': 0.05 },
      targets: { '2330': { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.02 } },
      constraints: { exposure_cap: account.risk_limits.exposure_cap, name_cap: account.risk_limits.name_cap, min_weight: 0.03, max_positions: 5 },
      proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
      hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)),
    }
    const canonical_payload = JSON.stringify(raw)
    const plan = { ...raw, plan_id: createHash('sha256').update(canonical_payload).digest('hex') }
    await withPaperExecutionScope(f.ports, () => storeL4PortfolioPlan(f.env, { plan, canonical_payload, allocation_snapshot_id: hex64('e') }))

    // Make Learning `predictions` queries throw Exceeded maximum DB size while pointer query stays readable.
    const origLearningPrepare = f.env.LEARNING_DB.prepare
    f.env.LEARNING_DB = {
      ...f.env.LEARNING_DB,
      prepare: (q: string) => {
        if (q.includes('FROM predictions')) return brokenLearningDb().prepare(q)
        return origLearningPrepare(q)
      },
    }

    await withPaperExecutionScope(f.ports, () => setupMorningPendingBuys(f.env))
    const snap = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, '2026-09-14', { allowFallbackRecent: false }))).result
    assert.equal(snap.pendingBuys.length, 1)
    assert.equal(snap.pendingBuys[0].symbol, '2330')
    assert.equal(snap.pendingBuys[0].ml_stop_loss, 91)
    assert.equal(snap.pendingBuys[0].ml_target1, 111)

    // Verify NO fallback to Learning: delete Paper row, insert distinct Learning row (stop_loss=88),
    // restore readable Learning DB, and confirm ml_stop_loss is NOT 88.
    f.sqls.paper.exec('DELETE FROM premarket_serving_predictions_v1')
    f.sqls.learning.prepare(
      `INSERT INTO predictions(stock_id,model_name,prediction_date,entry_price,stop_loss,target1,target2,forecast_data,generated_at)
       VALUES(1,'ensemble','2026-09-11',99.5,88.0,119.0,125.0,'{"signal":"BUY"}','2026-09-11 14:00:00')`,
    ).run()
    f.env.LEARNING_DB = { ...f.env.LEARNING_DB, prepare: origLearningPrepare }
    await withPaperExecutionScope(f.ports, () => setupMorningPendingBuys(f.env))
    const snapNoFallback = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, '2026-09-14', { allowFallbackRecent: false }))).result
    assert.equal(snapNoFallback.pendingBuys.length, 1)
    assert.notEqual(snapNoFallback.pendingBuys[0].ml_stop_loss, 88)
  } finally {
    f.close()
  }
})

// ── T-W3: Static contract test — serving paths never read Learning manifests or ensemble predictions ──

test('T-W3: static contract prevents Learning manifest/ensemble reads in serving receipt, closure, and pendingBuyOrchestrator', () => {
  const receiptSrc = readFileSync('src/lib/premarketPublicationReceipt.ts', 'utf8')
  const closureSrc = readFileSync('src/lib/l4DistributionClosure.ts', 'utf8')
  const orchSrc = readFileSync('src/lib/pendingBuyOrchestrator.ts', 'utf8')

  assert.doesNotMatch(receiptSrc, /paired_nav_frozen_manifests_v1/)
  assert.doesNotMatch(receiptSrc, /databaseForDataDomain\(env,\s*['"]learning['"]\)/)
  assert.match(receiptSrc, /allocation_context_manifests_v1/)
  assert.match(receiptSrc, /premarket_serving_predictions_v1/)

  assert.doesNotMatch(closureSrc, /paired_nav_frozen_manifests_v1/)
  assert.doesNotMatch(closureSrc, /databaseForDataDomain\(env,\s*['"]learning['"]\)/)
  assert.match(closureSrc, /allocation_context_manifests_v1/)

  // pendingBuyOrchestrator ensemble block reads Paper premarket_serving_predictions_v1 (no Learning fallback).
  const ensembleBlock = orchSrc.match(/const ensembleRows = await paperDb\.prepare\(`([\s\S]*?)`\)/)
  assert.ok(ensembleBlock, 'pendingBuyOrchestrator must query paperDb for ensemble rows')
  assert.match(ensembleBlock[1], /FROM premarket_serving_predictions_v1/)
  assert.doesNotMatch(orchSrc, /model_name\s*=\s*'ensemble'[\s\S]{0,120}FROM predictions|FROM predictions[\s\S]{0,120}model_name\s*=\s*'ensemble'/)
})

// ── T-W4: l4DistributionClosure Paper-only + adminControlRoutes verify-v2 waiting callback ──

test('T-W4a: l4DistributionClosure passes with Paper manifest even when LEARNING_DB throws', async () => {
  const paperSql = new DatabaseSync(':memory:')
  paperSql.exec(readDomainSchema('paper'))
  seedPaperL4PortfolioHead(paperSql)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec('CREATE TABLE daily_recommendations(date TEXT,symbol TEXT,alpha_allocation TEXT,has_buy_signal INTEGER,eligible_for_pending_buy INTEGER);')

  try {
    const planId = hex64('1')
    const model = hex64('b')
    const snapshot = hex64('c')
    const l3 = { artifact_id: 'l3-A', cohort_id: 'cohort-A', payload_checksum: hex64('d'), base_artifact_set_checksum: hex64('e') }
    const plan: any = {
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      parent_plan_id: null,
      plan_id: planId,
      signal_date: '2026-12-11',
      account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      policy_identity: hex64('a'),
      model_checksum: model,
      account_id: 1,
      nav_at_decision: 1e6,
      l3_identity: l3,
      weights: { A: 0.3 },
      targets: { A: { weight: 0.3, current_weight: 0, locked: false, expected_return_gross: 0.02 } },
      constraints: { exposure_cap: 0.8, name_cap: 0.3, min_weight: 0.03, max_positions: 2 },
      proof: { within_tolerance: true, absolute_objective_gap: 1e-10, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      prediction_coverage: { available: 1, candidate_count: 1, unavailable: {} },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    }
    paperSql.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,1,?,?)')
      .run(planId, '2026-12-11', hex64('a'), snapshot, JSON.stringify(plan))
    paperSql.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(planId)
    paperSql.prepare(
      `INSERT INTO allocation_context_manifests_v1(snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at)
       VALUES(?,'2026-12-11','run-1211','allocation_context',?,?,128,1,1,'2026-12-11T00:15:00Z')`,
    ).run(snapshot, hex64('f'), `paired-nav-cold/v1/${hex64('f')}.json.gz`)
    coreSql.prepare('INSERT INTO daily_recommendations VALUES(?,?,?,0,0)')
      .run('2026-12-11', 'A', JSON.stringify({ expected_return_owner: 'l4_distribution', plan_id: planId }))

    const receipt = {
      schema_version: 'l4-paper-acceptance-v1',
      feature_schema: L4_FEATURE_SCHEMA,
      checks: Object.fromEntries([...L4_ACCEPTANCE_CHECKS, 'native_l3_baseline_preserved', 'incremental_comparison_contract'].map((k) => [k, true])),
      model_checksum: model,
      acceptance_mode: 'paper_experiment',
      efficacy_status: 'unproven',
      experiment_authorization: { approved: true, scope: 'paper', model_checksum: model, source_reference: 'synthetic-test-only' },
    }
    const config = {
      l4Distribution: {
        scope: 'paper',
        artifact: {
          schema_version: 'l4-distribution-v1',
          feature_schema: L4_FEATURE_SCHEMA,
          model_checksum: model,
          l3_identity: l3,
          release: {
            scope: 'paper', decision: 'PASS', model_checksum: model, acceptance_mode: 'paper_experiment',
            efficacy_status: 'unproven', validation_receipt: receipt, validation_receipt_checksum: hex64('f'),
          },
        },
      },
    }
    const env: any = {
      DB: makeSqliteDb(coreSql),
      CORE_DB: makeSqliteDb(coreSql),
      PAPER_DB: makeSqliteDb(paperSql),
      LEARNING_DB: brokenLearningDb(),
      KV: { get: async (k: string) => (k === 'trading:config' ? config : null), put: async () => {} },
      MULTI_D1_ACTIVE_DOMAINS: 'core,paper,learning',
      MULTI_D1_STRICT: 'true',
    }
    const closureRes = await inspectL4DistributionClosure(env, '2026-12-11')
    assert.equal(closureRes.ready, true)
    assert.equal(closureRes.snapshotRunId, snapshot)
  } finally {
    paperSql.close()
    coreSql.close()
  }
})

test('F1: pre-cutover plan is not ready before backfill, becomes ready after allocation_context_manifests_v1 backfill with LEARNING_DB broken', async () => {
  const paperSql = new DatabaseSync(':memory:')
  paperSql.exec(readDomainSchema('paper'))
  seedPaperL4PortfolioHead(paperSql)
  const coreSql = new DatabaseSync(':memory:')
  coreSql.exec('CREATE TABLE daily_recommendations(date TEXT,symbol TEXT,alpha_allocation TEXT,has_buy_signal INTEGER,eligible_for_pending_buy INTEGER);')

  try {
    const preCutoverDate = '2026-12-18'
    const planId = hex64('2')
    const model = hex64('b')
    const snapshot = hex64('9')
    const l3 = { artifact_id: 'l3-A', cohort_id: 'cohort-A', payload_checksum: hex64('d'), base_artifact_set_checksum: hex64('e') }
    const plan: any = {
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      parent_plan_id: null,
      plan_id: planId,
      signal_date: preCutoverDate,
      account_anchor: { order_watermark: 0, cash: 1e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
      policy_identity: hex64('a'),
      model_checksum: model,
      account_id: 1,
      nav_at_decision: 1e6,
      l3_identity: l3,
      weights: { A: 0.3 },
      targets: { A: { weight: 0.3, current_weight: 0, locked: false, expected_return_gross: 0.02 } },
      constraints: { exposure_cap: 0.8, name_cap: 0.3, min_weight: 0.03, max_positions: 2 },
      proof: { within_tolerance: true, absolute_objective_gap: 1e-10, tolerance: 1e-8, evaluated_candidate_count: 1, preselection: false },
      prediction_coverage: { available: 1, candidate_count: 1, unavailable: {} },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    }
    paperSql.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,allocation_snapshot_id,payload_json) VALUES(?,1,?,?,1,?,?)')
      .run(planId, preCutoverDate, hex64('a'), snapshot, JSON.stringify(plan))
    paperSql.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(planId)
    coreSql.prepare('INSERT INTO daily_recommendations VALUES(?,?,?,0,0)')
      .run(preCutoverDate, 'A', JSON.stringify({ expected_return_owner: 'l4_distribution', plan_id: planId }))

    const receipt = {
      schema_version: 'l4-paper-acceptance-v1',
      feature_schema: L4_FEATURE_SCHEMA,
      checks: Object.fromEntries([...L4_ACCEPTANCE_CHECKS, 'native_l3_baseline_preserved', 'incremental_comparison_contract'].map((k) => [k, true])),
      model_checksum: model,
      acceptance_mode: 'paper_experiment',
      efficacy_status: 'unproven',
      experiment_authorization: { approved: true, scope: 'paper', model_checksum: model, source_reference: 'synthetic-test-only' },
    }
    const config = {
      l4Distribution: {
        scope: 'paper',
        artifact: {
          schema_version: 'l4-distribution-v1',
          feature_schema: L4_FEATURE_SCHEMA,
          model_checksum: model,
          l3_identity: l3,
          release: {
            scope: 'paper', decision: 'PASS', model_checksum: model, acceptance_mode: 'paper_experiment',
            efficacy_status: 'unproven', validation_receipt: receipt, validation_receipt_checksum: hex64('f'),
          },
        },
      },
    }
    const env: any = {
      DB: makeSqliteDb(coreSql),
      CORE_DB: makeSqliteDb(coreSql),
      PAPER_DB: makeSqliteDb(paperSql),
      LEARNING_DB: brokenLearningDb(),
      KV: { get: async (k: string) => (k === 'trading:config' ? config : null), put: async () => {} },
      MULTI_D1_ACTIVE_DOMAINS: 'core,paper,learning',
      MULTI_D1_STRICT: 'true',
    }

    // Before step A5-1.5 backfill: Paper manifest table has no pre-cutover row -> NOT ready.
    const beforeBackfill = await inspectL4DistributionClosure(env, preCutoverDate)
    assert.equal(beforeBackfill.ready, false)

    // After step A5-1.5 backfill inserts the Learning row into Paper allocation_context_manifests_v1:
    paperSql.prepare(
      `INSERT INTO allocation_context_manifests_v1(snapshot_id,signal_date,source_run_id,snapshot_kind,manifest_checksum,cold_locator,payload_bytes,part_count,prospective,frozen_at)
       VALUES(?,?,?,'allocation_context',?,?,256,1,1,'2026-12-18T00:15:00+00:00') ON CONFLICT(snapshot_id) DO NOTHING`,
    ).run(snapshot, preCutoverDate, 'run-1218', hex64('8'), `paired-nav-cold/v1/${hex64('8')}.json.gz`)

    const afterBackfill = await inspectL4DistributionClosure(env, preCutoverDate)
    assert.equal(afterBackfill.ready, true)
    assert.equal(afterBackfill.snapshotRunId, snapshot)
  } finally {
    paperSql.close()
    coreSql.close()
  }
})

test('T-W4b: adminControlRoutes handles verify-v2 status=waiting as non-terminal without triggering post-verify or error', async () => {
  const { adminControlRoutes } = await import('../routes/adminControlRoutes')
  const opsSql = new DatabaseSync(':memory:')
  opsSql.exec(readDomainSchema('ops'))
  try {
    opsSql.prepare(
      `INSERT INTO pipeline_stage_runs(business_date,stage,canonical_run_id,cursor_key,status)
       VALUES('2026-12-15','verify_v2','root-1215','verify-run-1215','waiting')`,
    ).run()
    const kv = new Map<string, any>()
    const queued: any[] = []
    const env: any = {
      OPS_DB: makeSqliteDb(opsSql),
      DB: makeSqliteDb(opsSql),
      MULTI_D1_ACTIVE_DOMAINS: 'ops',
      MULTI_D1_STRICT: 'true',
      STOCKVISION_AUTH_TOKEN: 'local-test-token',
      ML_CONTROLLER_URL: 'https://controller.invalid',
      KV: {
        get: async (key: string, type?: string) => (kv.has(key) ? (type === 'json' ? kv.get(key) : JSON.stringify(kv.get(key))) : null),
        put: async (key: string, value: string) => { kv.set(key, JSON.parse(value)) },
        delete: async (key: string) => { kv.delete(key) },
        list: async () => ({ keys: [], list_complete: true }),
      },
      UPDATE_QUEUE: { send: async (msg: any) => { queued.push(msg) } },
    }
    const resp = await adminControlRoutes.request('/api/admin/scheduler-callback', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: 'Bearer local-test-token',
      },
      body: JSON.stringify({
        task: 'verify-v2',
        status: 'waiting',
        run_date: '2026-12-15',
        run_id: 'verify-run-1215',
        summary: 'learning_outbox_pending:dates=2026-12-08',
        duration_ms: 120,
      }),
    }, env, { waitUntil: () => {} } as any)

    assert.equal(resp.status, 200)
    const body = await resp.json() as any
    assert.equal(body.ok, true)
    assert.equal(body.status, 'waiting')
    // Must stay non-terminal: stage stays 'waiting', 0 post-verify queued, no evening-chain error!
    const stageRow = opsSql.prepare("SELECT status FROM pipeline_stage_runs WHERE business_date='2026-12-15' AND stage='verify_v2'").get() as any
    assert.equal(stageRow.status, 'waiting')
    assert.equal(queued.length, 0)
    assert.equal(kv.get('scheduler:run:verify-v2:2026-12-15')?.status, 'waiting')
    assert.equal(kv.get('scheduler:run:evening-chain:2026-12-15'), undefined)
    assert.equal(kv.get('scheduler:run:post-verify-chain:2026-12-15'), undefined)
  } finally {
    opsSql.close()
  }
})
