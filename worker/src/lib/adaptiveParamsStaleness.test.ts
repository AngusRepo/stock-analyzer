import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { ADAPTIVE_PARAMS_MAX_AGE_DAYS_DEFAULT, DEFAULT_ADAPTIVE_PARAMS, adaptiveParamsFreshness, invalidateAdaptiveCache } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { checkCircuitBreakers } from './pendingBuyOrchestrator'
import { buildChampionTradingConfig, validateTradingConfig, DEFAULT_TRADING_CONFIG } from './tradingConfig'
import { LEGACY_ALPHA_MODELS } from './alphaModelRoster'

// FG-02/03: ml:adaptive_params older than trading:config L2_formula.adaptive_params_max_age_days
// retires confidence_delta (after regime override). P2 (the accuracy layer that read it) is retired (FG-11c-P2).

const NOW = Date.parse('2026-11-20T00:30:00Z') // Taipei 2026-11-20 08:30

test('freshness: Taipei calendar days, inclusive max age, undated/lookahead not fresh', () => {
  const f = (computed_at: string, n = 7) => adaptiveParamsFreshness({ computed_at }, n, NOW)
  assert.deepEqual(f('2026-11-19T14:40:00+08:00'), {
    status: 'fresh', computed_date: '2026-11-19', as_of_date: '2026-11-20', age_days: 1, max_age_days: 7,
  })
  assert.equal(f('2026-11-13T14:40:00+08:00').status, 'fresh', 'age == N is still fresh')
  assert.equal(f('2026-11-12T14:40:00+08:00').status, 'stale', 'age == N+1 is stale')
  const prod = f('2026-10-07T15:10:00+08:00')
  assert.equal(prod.status, 'stale')
  assert.equal(prod.age_days, 44)
  assert.equal(f('2026-11-19T16:30:00Z').computed_date, '2026-11-20', 'UTC instants map to the Taipei date')
  assert.equal(f('').status, 'undated')
  assert.equal(f('not-a-date').status, 'undated')
  assert.equal(f('2026-11-21T09:00:00+08:00').status, 'lookahead')
  assert.equal(f('2026-10-07T15:10:00+08:00', 30).status, 'stale')
  assert.equal(f('2026-11-01T15:10:00+08:00', 30).status, 'fresh')
  for (const bad of [0, -1, 2.5, Number.NaN]) {
    assert.throws(() => adaptiveParamsFreshness({ computed_at: '2026-11-19T14:40:00+08:00' }, bad, NOW), /max age invalid/)
  }
  assert.equal(adaptiveParamsFreshness({ computed_at: '2026-11-19T14:40:00+08:00' }, undefined, NOW).max_age_days,
    ADAPTIVE_PARAMS_MAX_AGE_DAYS_DEFAULT)
})

test('trading:config owns N: absent field stays absent from the effective config (Paper grant identity) and reads as 7; invalid values fail validation', () => {
  const absent = buildChampionTradingConfig({ L2_formula: { confidence_risk_mult: 0.15 } } as any)
  assert.equal('adaptive_params_max_age_days' in absent.L2_formula, false)
  assert.equal('adaptive_params_max_age_days' in DEFAULT_TRADING_CONFIG.L2_formula, false)
  assert.deepEqual(validateTradingConfig(absent).filter((e) => e.includes('adaptive_params_max_age_days')), [])
  assert.equal(ADAPTIVE_PARAMS_MAX_AGE_DAYS_DEFAULT, 7)
  const set = buildChampionTradingConfig({ L2_formula: { adaptive_params_max_age_days: 5 } } as any)
  assert.equal(set.L2_formula.adaptive_params_max_age_days, 5)
  assert.deepEqual(validateTradingConfig(set).filter((e) => e.includes('adaptive_params_max_age_days')), [])
  for (const bad of [0, 31, 2.5, '7', null]) {
    const cfg = buildChampionTradingConfig({ L2_formula: { adaptive_params_max_age_days: bad } } as any)
    assert.ok(validateTradingConfig(cfg).some((e) => e.includes('L2_formula.adaptive_params_max_age_days')), `reject ${String(bad)}`)
  }
})

// ── FG-02: circuit thresholds (regime override first, then staleness) ──────────
const FIXTURE_TODAY = '2026-09-14' // l4NativeFixture clock, Taipei date
const FRESH_AT = '2026-09-11T14:40:00+08:00' // Fri post-market -> Mon morning, age 3
const STALE_AT = '2026-09-04T14:40:00+08:00' // age 10 > 7

function seed(f: ReturnType<typeof l4NativeFixture>, label: string, computedAt: string) {
  f.cfg.circuit.positionScales = { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 } }
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  // model_accuracy seeded at 25%: the retired P2 would have raised thresholds to drawdownRaisedConf; nothing reads it now.
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_artifacts_v1(artifact_id TEXT PRIMARY KEY,payload_json TEXT,state TEXT,production_effect TEXT,payload_checksum TEXT)')
  for (const model of LEGACY_ALPHA_MODELS) {
    f.sqls.learning.prepare("INSERT INTO model_accuracy(stock_id,model_name,period,total_count,correct_count) VALUES(1,?,'30d',20,5)").run(model)
  }
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  // Prod shape on 11/16: top-level +0.0615, bull override -0.0554, frozen accuracy 0.6.
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    confidence_delta: 0.0615,
    regime_overrides: { bull: { confidence_delta: -0.0554 } },
    recent_accuracy_30d: 0.6,
    computed_at: computedAt,
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false, computed_at: computedAt },
  }))
  f.sqls.core.exec("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,10,'green'),('2026-09-10',30000,10,'green')")
  f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',.6,60)")
  f.sqls.market.exec("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')")
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label, runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' })))
  f.seedRiskQuality('2026-09-11')
}

async function thresholds(label: string, computedAt: string) {
  invalidateAdaptiveCache()
  const f = l4NativeFixture()
  try {
    seed(f, label, computedAt)
    assert.equal(adaptiveParamsFreshness({ computed_at: computedAt }, 7, f.ports.nowMs).as_of_date, FIXTURE_TODAY)
    const learningSql: string[] = []
    const origPrepare = f.env.LEARNING_DB.prepare.bind(f.env.LEARNING_DB)
    const trackedLearningDb = {
      ...f.env.LEARNING_DB,
      prepare(sql: string) {
        learningSql.push(sql)
        return origPrepare(sql)
      },
    } as unknown as D1Database
    const state = await withPaperExecutionScope(f.ports, () => checkCircuitBreakers({
      paper: f.env.PAPER_DB, core: f.env.CORE_DB, market: f.env.MARKET_DB, learning: trackedLearningDb,
    }, f.cfg, f.env.KV))
    assert.ok(!learningSql.some((sql) => /model_accuracy/i.test(sql)), `circuit breaker must never read model_accuracy: ${learningSql.join('\n')}`)
    return state.result
  } finally {
    f.close()
  }
}

const close = (actual: number, expected: number, msg: string) => assert.ok(Math.abs(actual - expected) < 1e-9, `${msg}: ${actual} != ${expected}`)

test('FG-02 bull: fresh applies the regime override delta; stale retires it to 0', async () => {
  const fresh = await thresholds('bull_market', FRESH_AT)
  assert.equal(fresh.halt, false)
  close(fresh.buyConfThreshold, 0.5446, 'fresh bull buy')
  close(fresh.sellConfThreshold, 0.5946, 'fresh bull sell')
  assert.ok(!(fresh.evidenceNotes ?? []).some(n => n.startsWith('[P2]')), JSON.stringify(fresh.evidenceNotes))
  const stale = await thresholds('bull_market', STALE_AT)
  assert.equal(stale.halt, false)
  close(stale.buyConfThreshold, 0.6, 'stale bull buy = baseline')
  close(stale.sellConfThreshold, 0.65, 'stale bull sell = baseline')
  // FG-11c-P2: P2 is out of the chain; stale params leave no P2 note, trigger or reason.
  assert.ok(!(stale.evidenceNotes ?? []).some(n => n.startsWith('[P2]')), JSON.stringify(stale.evidenceNotes))
  assert.ok(!(stale.triggeredLayers ?? []).includes('P2'))
  assert.doesNotMatch(String(stale.reason ?? ''), /P2/)
})

test('FG-02 volatile/bear: fresh applies the top-level delta; stale retires it to 0', async () => {
  for (const label of ['volatile', 'bear_market']) {
    const fresh = await thresholds(label, FRESH_AT)
    close(fresh.buyConfThreshold, 0.6615, `fresh ${label} buy`)
    close(fresh.sellConfThreshold, 0.7115, `fresh ${label} sell`)
    assert.equal(fresh.halt, false)
    const stale = await thresholds(label, STALE_AT)
    assert.equal(stale.halt, false)
    close(stale.buyConfThreshold, 0.6, `stale ${label} buy = baseline`)
    close(stale.sellConfThreshold, 0.65, `stale ${label} sell = baseline`)
  }
})
