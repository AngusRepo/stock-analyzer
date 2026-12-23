import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { L4_POLICY_V2 } from './l4PolicySchema'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { setupMorningPendingBuys } from './pendingBuyOrchestrator'
import {
  comparePendingBuysForExecution,
  loadPendingBuySnapshot,
  orderPendingBuysForExecution,
  type PendingBuy,
  type PendingBuyWeightOf,
} from './pendingBuyStore'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'

function makeItem(overrides: Partial<PendingBuy> & { symbol: string }): PendingBuy {
  return {
    name: overrides.symbol,
    signal: 'BUY',
    confidence: 0.5,
    ml_entry_price: 100,
    ml_stop_loss: 95,
    ml_target1: 110,
    ml_target2: 115,
    reason: 'fixture',
    watch_points: [],
    debate_verdict: 'PENDING',
    risk_pct: 0.01,
    kelly_pct: null,
    score_v2: null,
    ...overrides,
  }
}

function scoreV2(finalScore: number): PendingBuy['score_v2'] {
  return {
    version: 'v2',
    finalScore,
    total: finalScore,
    components: { chipFlow: 0, technicalStructure: 0, mlEdge: 0 },
  } as unknown as PendingBuy['score_v2']
}

function permutations<T>(items: T[]): T[][] {
  if (items.length <= 1) return [items.slice()]
  const out: T[][] = []
  for (let i = 0; i < items.length; i += 1) {
    const rest = [...items.slice(0, i), ...items.slice(i + 1)]
    for (const tail of permutations(rest)) out.push([items[i], ...tail])
  }
  return out
}

// ── 4.1 Comparator (7 Scenarios from specs/paper-pending-buy-order/spec.md) ──

test('兩筆都沒有 score_v2', () => {
  const a = makeItem({ symbol: '1101', confidence: 0.5, score_v2: null })
  const b = makeItem({ symbol: '2330', confidence: 0.9, score_v2: null })
  const cmpAB = comparePendingBuysForExecution(a, b)
  const cmpBA = comparePendingBuysForExecution(b, a)
  assert.equal(Number.isNaN(cmpAB), false)
  assert.equal(cmpAB, 1)
  assert.equal(cmpBA, -1)
  assert.deepEqual(orderPendingBuysForExecution([a, b]).map((x) => x.symbol), ['2330', '1101'])
  assert.deepEqual(orderPendingBuysForExecution([b, a]).map((x) => x.symbol), ['2330', '1101'])
})

test('finalScore 是 NaN 或 ±Infinity', () => {
  const d = makeItem({ symbol: '2317', confidence: 0.2, score_v2: scoreV2(-5) })
  for (const badScore of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
    const c = makeItem({ symbol: '1101', confidence: 0.99, score_v2: scoreV2(badScore) })
    assert.deepEqual(orderPendingBuysForExecution([c, d]).map((x) => x.symbol), ['2317', '1101'])
    assert.deepEqual(orderPendingBuysForExecution([d, c]).map((x) => x.symbol), ['2317', '1101'])
  }
})

test('有分數排在沒分數前面', () => {
  const e = makeItem({ symbol: '2330', confidence: 0.4, score_v2: scoreV2(-1) })
  const f = makeItem({ symbol: '1101', confidence: 0.99, score_v2: null })
  assert.deepEqual(orderPendingBuysForExecution([f, e]).map((x) => x.symbol), ['2330', '1101'])
  assert.deepEqual(orderPendingBuysForExecution([e, f]).map((x) => x.symbol), ['2330', '1101'])
})

test('分數同分', () => {
  const lowConf = makeItem({ symbol: '1101', confidence: 0.6, score_v2: scoreV2(0.42) })
  const highConf = makeItem({ symbol: '2330', confidence: 0.8, score_v2: scoreV2(0.42) })
  assert.deepEqual(orderPendingBuysForExecution([lowConf, highConf]).map((x) => x.symbol), ['2330', '1101'])
  assert.deepEqual(orderPendingBuysForExecution([highConf, lowConf]).map((x) => x.symbol), ['2330', '1101'])
})

test('分數、confidence 都同分', () => {
  const s2330 = makeItem({ symbol: '2330', confidence: 0.7, score_v2: scoreV2(0.42) })
  const s1101 = makeItem({ symbol: '1101', confidence: 0.7, score_v2: scoreV2(0.42) })
  assert.deepEqual(orderPendingBuysForExecution([s2330, s1101]).map((x) => x.symbol), ['1101', '2330'])
  assert.deepEqual(orderPendingBuysForExecution([s1101, s2330]).map((x) => x.symbol), ['1101', '2330'])
  // -0 and 0 are treated as equal
  const negZero = makeItem({ symbol: '1101', confidence: -0, score_v2: scoreV2(-0) })
  const posZero = makeItem({ symbol: '1101', confidence: 0, score_v2: scoreV2(0) })
  assert.equal(comparePendingBuysForExecution(negZero, posZero), 0)
})

test('confidence 缺值或非數字', () => {
  const zeroConf = makeItem({ symbol: '2330', confidence: 0, score_v2: null })
  for (const badConf of [undefined, null, 'abc', '', Number.NaN, Number.POSITIVE_INFINITY] as any[]) {
    const missing = makeItem({ symbol: '1101', confidence: badConf, score_v2: null })
    assert.deepEqual(orderPendingBuysForExecution([missing, zeroConf]).map((x) => x.symbol), ['2330', '1101'])
    assert.deepEqual(orderPendingBuysForExecution([zeroConf, missing]).map((x) => x.symbol), ['2330', '1101'])
  }
})

test('排列無關', () => {
  const items: PendingBuy[] = [
    makeItem({ symbol: '1101', confidence: 0.5, score_v2: scoreV2(1.2) }),
    makeItem({ symbol: '2317', confidence: 0.8, score_v2: scoreV2(1.2) }),
    makeItem({ symbol: '2330', confidence: 0.9, score_v2: null }),
    makeItem({ symbol: '2454', confidence: 0.4, score_v2: scoreV2(Number.NaN) }),
    makeItem({ symbol: '2881', confidence: undefined as any, score_v2: null }),
    makeItem({ symbol: '3008', confidence: 0.9, score_v2: null }),
  ]

  // Verify comparator return domain {-1, 0, 1} and antisymmetry across all pairs
  for (const a of items) {
    assert.equal(comparePendingBuysForExecution(a, a), 0)
    for (const b of items) {
      const ab = comparePendingBuysForExecution(a, b)
      const ba = comparePendingBuysForExecution(b, a)
      assert.ok(ab === -1 || ab === 0 || ab === 1, `comparator must return -1/0/1, got ${ab}`)
      assert.equal(ab, ba === 0 ? 0 : -ba, `antisymmetry violated for ${a.symbol} vs ${b.symbol}`)
    }
  }

  const allPerms = permutations(items)
  assert.equal(allPerms.length, 720)
  const expected = ['2317', '1101', '2330', '3008', '2454', '2881']
  for (const perm of allPerms) {
    const before = perm.map((x) => x.symbol)
    const sorted = orderPendingBuysForExecution(perm)
    assert.deepEqual(perm.map((x) => x.symbol), before, 'orderPendingBuysForExecution must not mutate input')
    assert.deepEqual(sorted.map((x) => x.symbol), expected)
  }
})

// ── 4.2 weightOf (2 Scenarios) ──

test('權重大的先處理', () => {
  const planId = 'p'.repeat(64)
  const weights: Record<string, number> = { '1101': 0.05, '2330': 0.08 }
  const i1101 = makeItem({ symbol: '1101', confidence: 0.95, score_v2: scoreV2(9.9), watch_points: [`l4_plan:${planId}`] })
  const i2330 = makeItem({ symbol: '2330', confidence: 0.5, score_v2: scoreV2(1.0), watch_points: [`l4_plan:${planId}`] })
  const weightOf: PendingBuyWeightOf = (item) => weights[item.symbol]
  assert.deepEqual(orderPendingBuysForExecution([i1101, i2330], weightOf).map((x) => x.symbol), ['2330', '1101'])
  assert.deepEqual(orderPendingBuysForExecution([i2330, i1101], weightOf).map((x) => x.symbol), ['2330', '1101'])
})

test('plan 沒有該 symbol 的權重', () => {
  const planId = 'p'.repeat(64)
  const otherPlanId = 'q'.repeat(64)
  const weights: Record<string, number> = { '2330': 0.04 }
  const weighted = makeItem({ symbol: '2330', confidence: 0.3, score_v2: scoreV2(-2), watch_points: [`l4_plan:${planId}`] })
  const missingSymbol = makeItem({ symbol: '1101', confidence: 0.9, score_v2: scoreV2(5.0), watch_points: [`l4_plan:${planId}`] })
  const otherPlan = makeItem({ symbol: '2454', confidence: 0.9, score_v2: scoreV2(8.0), watch_points: [`l4_plan:${otherPlanId}`] })
  const weightOf: PendingBuyWeightOf = (item) =>
    item.watch_points.includes(`l4_plan:${planId}`) ? weights[item.symbol] : null
  assert.deepEqual(
    orderPendingBuysForExecution([missingSymbol, otherPlan, weighted], weightOf).map((x) => x.symbol),
    ['2330', '2454', '1101'],
  )
})

// ── 4.3 paperEntryTasks.ts wiring & plan read failure contract ──

test('迴圈真的走排序後的順序', () => {
  const source = readFileSync('src/lib/paperEntryTasks.ts', 'utf8')
  assert.ok(
    source.includes('for (const pending of orderPendingBuysForExecution(pendingBuys, weightOf))'),
    'entry loop must iterate orderPendingBuysForExecution(pendingBuys, weightOf)',
  )
  assert.ok(
    !source.includes('for (const pending of [...pendingBuys])'),
    'entry loop must no longer iterate unsorted [...pendingBuys]',
  )
  assert.ok(
    !source.includes('sortPendingBuysByScoreV2'),
    'paperEntryTasks.ts must not reference sortPendingBuysByScoreV2',
  )
  const preLoopStart = source.indexOf('let weightOf: PendingBuyWeightOf | undefined')
  const loopIdx = source.indexOf('for (const pending of orderPendingBuysForExecution(pendingBuys, weightOf))')
  assert.ok(preLoopStart >= 0 && loopIdx > preLoopStart, 'weightOf builder must precede entry loop')
  const preLoop = source.slice(preLoopStart, loopIdx)
  assert.ok(preLoop.includes('if (distributionEnabled)'), 'weightOf must only be built when distributionEnabled')
  assert.ok(preLoop.includes('readL4PortfolioPlan(env, onlyPlanId).catch(() => null)'), 'pre-loop plan read must wrap errors with .catch(() => null)')
  assert.ok(preLoop.includes('executionPlan.execution_review ? executionPlan.execution_review.weights[item.symbol] : executionPlan.targets[item.symbol]?.weight'))
  assert.ok(!preLoop.includes('reviewedTarget') && !preLoop.includes('validateL4PortfolioPlan'))
})

test('plan 讀取失敗', async () => {
  // Verify the pre-loop .catch(() => null) preserves the exact error thrown by readL4ExecutionPlan inside the loop
  // (daily_plan_not_finalized when PAPER_DAILY_PLAN_OWNER=premarket_once_v1 and no daily review is finalized).
  const { readL4ExecutionPlan } = await import('./paperDailyPlanRuntime')
  const f = l4NativeFixture()
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.sqls.paper.exec(readFileSync('domain-migrations/paper/0007_daily_plan_reviews.sql', 'utf8'))
  const planId = 'a'.repeat(64)
  try {
    await withPaperExecutionScope(f.ports, async () => {
      // Pre-loop read wrapped with .catch(() => null) returns null without throwing
      const preLoopPlan = await readL4ExecutionPlan(f.env, planId).catch(() => null)
      assert.equal(preLoopPlan, null)
      // Fallback ordering without weightOf still produces deterministic order
      const i1 = makeItem({ symbol: '1101', confidence: 0.5, score_v2: scoreV2(1), watch_points: [`l4_plan:${planId}`] })
      const i2 = makeItem({ symbol: '2330', confidence: 0.9, score_v2: scoreV2(2), watch_points: [`l4_plan:${planId}`] })
      assert.deepEqual(orderPendingBuysForExecution([i1, i2], undefined).map((x) => x.symbol), ['2330', '1101'])
      // In-loop read still throws the exact unchanged daily_plan_not_finalized error
      await assert.rejects(readL4ExecutionPlan(f.env, planId), /^Error: daily_plan_not_finalized$/)
    })
  } finally {
    f.close()
  }
})

// ── 4.4 B1 Behavioral Test: previous trading day missing, D-2 present ──

test('前一交易日沒有推薦，D-2 有', async () => {
  // T = 2026-09-14 (Mon), X = 2026-09-11 (Fri: missing both daily_recommendations and pipeline_stage_runs),
  // D-2 = 2026-09-10 (Thu: has both daily_recommendations and pipeline_stage_runs='success').
  const f = l4NativeFixture()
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
    const l3 = { artifact_id: 'l3-fixture', cohort_id: 'cohort-fixture', payload_checksum: 'a'.repeat(64), base_artifact_set_checksum: 'b'.repeat(64) }
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)').run(...Object.values(l3))
    f.cfg.l4Distribution = {
      policy_schema: L4_POLICY_V2,
      scope: 'private_research',
      constraints: { risk_aversion: 2, alpha_strength: 1, turnover_penalty: 0, l2_penalty: 0, return_history_lookback_sessions: 252, cost_objective: 'entry_round_trip_v1' },
      artifact: { schema_version: 'l4-distribution-v1', feature_schema: 'full-l3-30-all-available-signals-v3', model_checksum: 'c'.repeat(64), l3_identity: l3 },
      opb: { schema_version: 'l4-opb-relative-arms-v2', enabled: false, reward_window_observations: 60, reward_half_life_observations: 20, arms: [{ id: 'base' }] },
    } as any
    f.cfg.circuit = { ...f.cfg.circuit, positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 }, lossStreak: 0.5 } } as any
    delete (f.cfg.position as any).maxPctOfPortfolio
    f.kvs.set('trading:config', JSON.stringify(f.cfg))

    // Remove 2026-09-11 pipeline_execution row and seed D-2 (2026-09-10) with both pipeline_execution=success & daily_recommendations.
    f.sqls.ops.exec("DELETE FROM pipeline_stage_runs WHERE business_date='2026-09-11' AND stage='pipeline_execution'")
    f.sqls.ops.exec("INSERT OR REPLACE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES('2026-09-10','pipeline_execution','fixture-2026-09-10','success')")
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2330','TSMC','TWSE')")
    f.sqls.core.prepare(`
      INSERT INTO daily_recommendations(stock_id,symbol,name,date,rank,score,reason,signal,confidence,has_buy_signal,eligible_for_ml,eligible_for_pending_buy,alpha_allocation)
      VALUES(1,'2330','TSMC','2026-09-10',1,50,'d-2 fixture','BUY',.8,1,1,1,'{"engine":"sparse_tangent_inverse_risk","selected":true}')
    `).run()

    await withPaperExecutionScope(f.ports, () => setupMorningPendingBuys(f.env))
    const snap = (await withPaperExecutionScope(f.ports, () => loadPendingBuySnapshot(f.env, '2026-09-14', { allowFallbackRecent: false }))).result
    assert.equal(snap.pendingBuys.length, 0)
    assert.equal(snap.meta?.status, 'error')
    assert.equal(snap.meta?.error_message, 'source_pipeline_execution_missing')
    assert.equal(snap.meta?.source_reco_date ?? snap.meta?.prev_day, '2026-09-11', 'sourceRecoDate must stay 2026-09-11, never fall back to D-2 (2026-09-10)')
    const runRow = f.sqls.paper.prepare('SELECT status, source_reco_date, error_message FROM pending_buy_runs WHERE trade_date=? ORDER BY id DESC LIMIT 1')
      .get('2026-09-14') as { status: string; source_reco_date: string | null; error_message: string | null }
    assert.equal(runRow.status, 'error')
    assert.equal(runRow.source_reco_date, '2026-09-11')
    assert.equal(runRow.error_message, 'source_pipeline_execution_missing')
  } finally {
    f.close()
  }
})

// ── 4.5 B3 SQL & EXPLAIN QUERY PLAN Tests ──

const orchestratorSource = readFileSync('src/lib/pendingBuyOrchestrator.ts', 'utf8')
const learningSchema = readFileSync('domain-schemas/learning.sql', 'utf8')
const paperSchema = readFileSync('domain-schemas/paper.sql', 'utf8')

function extractPredictionsSql(): { ensembleSql: string; perModelSql: string } {
  const ensembleMatch = orchestratorSource.match(
    /const ensembleRows = await paperDb\.prepare\(`([\s\S]*?)`\)\.bind\(([\s\S]*?)\)/,
  )
  const perModelMatch = orchestratorSource.match(
    /const \{ results: perModelRows \} = await learningDb\.prepare\(`([\s\S]*?)`\)\.bind\(([\s\S]*?)\)/,
  )
  assert.ok(ensembleMatch, 'ensemble predictions SQL on paperDb not found in pendingBuyOrchestrator.ts')
  assert.ok(perModelMatch, 'per-model predictions SQL not found in pendingBuyOrchestrator.ts')
  assert.equal(ensembleMatch[2].replace(/\s+/g, ' ').trim(), '...stockIds, sourceRecoDate')
  assert.equal(perModelMatch[2].replace(/\s+/g, ' ').trim(), '...stockIds, sourceRecoDate,')
  return {
    ensembleSql: ensembleMatch[1].replace('${placeholders}', '?'),
    perModelSql: perModelMatch[1].replace('${placeholders}', '?'),
  }
}

function createPredictionsDbs(): { paperDb: DatabaseSync; learningDb: DatabaseSync } {
  const paperDb = new DatabaseSync(':memory:')
  paperDb.exec(paperSchema.match(/CREATE TABLE IF NOT EXISTS premarket_serving_predictions_v1 \([\s\S]*?\n\);/)![0])
  for (const idx of paperSchema.matchAll(/CREATE (?:UNIQUE )?INDEX IF NOT EXISTS \w+\s+ON premarket_serving_predictions_v1\s*\([^;]*\);/g)) {
    paperDb.exec(idx[0])
  }
  const learningDb = new DatabaseSync(':memory:')
  learningDb.exec(learningSchema.match(/CREATE TABLE IF NOT EXISTS predictions \([\s\S]*?\n\);/)![0])
  for (const idx of learningSchema.matchAll(/CREATE (?:UNIQUE )?INDEX IF NOT EXISTS \w+\s+ON predictions\s*\([^;]*\);/g)) {
    learningDb.exec(idx[0])
  }
  return { paperDb, learningDb }
}

test('當天已有一份較新的預測', () => {
  const { ensembleSql, perModelSql } = extractPredictionsSql()
  const { paperDb, learningDb } = createPredictionsDbs()
  try {
    const insPaper = paperDb.prepare(`
      INSERT INTO premarket_serving_predictions_v1(prediction_date, stock_id, producer_run_id, model_name, entry_price, stop_loss, target1, target2, forecast_data, generated_at)
      VALUES (?, ?, ?, 'ensemble', ?, ?, ?, ?, ?, ?)
    `)
    insPaper.run('2026-09-11', 1, 'run-0911', 100, 90, 110, 115, '{"src":"reco"}', '2026-09-11 14:00:00')
    insPaper.run('2026-09-14', 1, 'run-0914', 100, 50, 110, 115, '{"src":"today"}', '2026-09-14 08:00:00')

    const ins = learningDb.prepare(`
      INSERT INTO predictions(stock_id, model_name, prediction_date, signal_raw, entry_price, stop_loss, target1, target2, direction_accuracy, forecast_data, generated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `)
    // sourceRecoDate (2026-09-11): stop_loss = 90
    ins.run(1, 'lightgbm', '2026-09-11', 'BUY_RECO', 100, 90, 110, 115, 0.6, '{"src":"reco"}', '2026-09-11T14:00:00Z')
    // pendingDate (2026-09-14, newer generated_at): stop_loss = 50
    ins.run(1, 'lightgbm', '2026-09-14', 'BUY_TODAY', 100, 50, 110, 115, 0.6, '{"src":"today"}', '2026-09-14T08:00:00Z')

    const ensRows = paperDb.prepare(ensembleSql).all(1, '2026-09-11') as Array<{ stop_loss: number }>
    assert.equal(ensRows.length, 1)
    assert.equal(ensRows[0].stop_loss, 90)

    const pmRows = learningDb.prepare(perModelSql).all(1, '2026-09-11') as Array<{ signal_raw: string }>
    assert.equal(pmRows.length, 1)
    assert.equal(pmRows[0].signal_raw, 'BUY_RECO')
  } finally {
    paperDb.close()
    learningDb.close()
  }
})

test('查詢走日期索引', () => {
  const { ensembleSql, perModelSql } = extractPredictionsSql()
  const { paperDb, learningDb } = createPredictionsDbs()
  try {
    const ensPlan = paperDb.prepare(`EXPLAIN QUERY PLAN ${ensembleSql}`).all(1, '2026-09-11').map((r) => String(r.detail))
    assert.ok(
      ensPlan.some((d) => /SEARCH premarket_serving_predictions_v1 USING INDEX sqlite_autoindex_premarket_serving_predictions_v1_1 \(prediction_date=\? AND stock_id=\?\)/.test(d)),
      ensPlan.join(' | '),
    )
    assert.ok(!ensPlan.some((d) => /\bSCAN\b/.test(d)), ensPlan.join(' | '))
    assert.ok(!ensPlan.some((d) => /TEMP B-TREE/.test(d)), ensPlan.join(' | '))

    const pmPlan = learningDb.prepare(`EXPLAIN QUERY PLAN ${perModelSql}`).all(1, '2026-09-11').map((r) => String(r.detail))
    assert.ok(
      pmPlan.some((d) => /SEARCH predictions USING INDEX idx_pred_date_stock_model_generated \(prediction_date=\? AND stock_id=\?\)/.test(d)),
      pmPlan.join(' | '),
    )
    assert.ok(!pmPlan.some((d) => /\bSCAN\b/.test(d)), pmPlan.join(' | '))
    assert.ok(!pmPlan.some((d) => /TEMP B-TREE/.test(d)), pmPlan.join(' | '))
  } finally {
    paperDb.close()
    learningDb.close()
  }
})
