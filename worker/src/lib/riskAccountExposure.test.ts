// Merge A follow-ups through the real runPortfolioChecks (Wei 11/30): P3 stays out of E, a deeper P1 drawdown
// never raises E, and the account layers are fixed before the open so an intraday stop-out cannot de-risk.
import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { runPortfolioChecks } from './riskChain'
import { captureL4AccountContext } from './l4AccountContext'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { riskNameCap } from './riskPositionSizing'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'

type Fixture = ReturnType<typeof l4NativeFixture>
const deps = {
  defaults: { halt: false, maxPositionPct: .08, buyConfThreshold: .6, sellConfThreshold: .65 },
  effectiveBuy: .6, effectiveSell: .65,
}
const P = RISK_CONFIG_FIXTURE.portfolio
const DEFAULT_LAYER7 = .3 // l4NativeFixture circuit.layer7ScaleRatio (tradingConfig default)

function seedRisk(f: Fixture, level: 'green' | 'orange' | 'red' = 'green', score = 10) {
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: .6, computed_at: '2026-09-11T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false } }))
  f.sqls.core.exec(`INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,${score},'${level}'),('2026-09-10',30000,${score},'${level}')`)
  f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',.6,60)")
  f.sqls.market.exec(`INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',${score},'${level}','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')`)
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' })))
  f.seedRiskQuality('2026-09-11', score)
  // seedRiskQuality pins the HMM provenance to the score-10 quality checksum; bind it to this score.
  const state = JSON.parse(f.kvs.get('market_regime_state')!)
  state.regime_evidence.hmm_provenance = fixtureProvenance('2026-09-11', fixtureQuality('2026-09-11', score).checksum)
  f.kvs.set('market_regime_state', JSON.stringify(state))
}
// Taiwan wall clock on the fixture's trade date 2026-09-14 (a Monday).
const at = (f: Fixture, tw: string) => { f.ports.nowMs = Date.parse(`2026-09-14T${tw}+08:00`) }
const chain = async (f: Fixture) => (await withPaperExecutionScope(f.ports, () =>
  runPortfolioChecks({ paper: f.env.PAPER_DB, core: f.env.CORE_DB, market: f.env.MARKET_DB, learning: f.env.LEARNING_DB },
    f.cfg, f.env.KV, deps))).result
function losingStop(f: Fixture, createdAtUtc: string) {
  f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
    VALUES(1,'9999','sell',1,20,20,?,?)`).run(JSON.stringify({ realized_pnl: -100, exit_category: 'hard_stop' }), createdAtUtc)
}

test('M1: a P3 market restriction is already in the level target and does not scale E again', async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f, 'orange', 50)
    at(f, '08:00:00')
    const r = await chain(f)
    assert.ok(r.triggeredLayers.includes('P3'), JSON.stringify(r.triggeredLayers))
    assert.equal(r.marketTargetExposurePct, P.orangeTargetExposure)
    assert.equal(r.targetExposurePct, P.orangeTargetExposure, 'no account layer fired: E is the level target')
    assert.deepEqual(r.exposureInputs, {})
  } finally { f.close() }
})

test('B1: a deeper P1 drawdown never raises E, through the halt', async () => {
  const exposures: Array<[number, number]> = []
  for (const drawdown of [0, .04, .08, .12, .149, .151, .2, .3]) {
    const f = l4NativeFixture()
    try {
      seedRisk(f)
      at(f, '08:00:00')
      for (const [date, nav] of [['2026-09-09', 1e6], ['2026-09-10', 1e6], ['2026-09-11', 1e6 * (1 - drawdown)]] as const)
        f.sqls.paper.prepare(`INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct)
          VALUES(1,?,?,0,?,0,0)`).run(date, nav, nav)
      const r = await chain(f)
      exposures.push([drawdown, r.targetExposurePct as number])
      if (drawdown > f.cfg.circuit.drawdownHalt) {
        assert.equal(r.halt, true)
        assert.equal(r.exposureInputs?.P1, f.cfg.circuit.mddMultFloor)
        assert.equal(r.targetExposurePct, P.greenTargetExposure * f.cfg.circuit.mddMultFloor)
      }
    } finally { f.close() }
  }
  for (let i = 1; i < exposures.length; i++)
    assert.ok(exposures[i][1] <= exposures[i - 1][1] + 1e-12, `E rose from ${JSON.stringify(exposures[i - 1])} to ${JSON.stringify(exposures[i])}`)
})

test('an intraday stop-out leaves E at its pre-open value and does not de-risk; it reaches E after the close', async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f)
    at(f, '08:30:00')
    const preOpen = await chain(f)
    assert.deepEqual(preOpen.accountRiskAsOf, { sellsBefore: null, snapshotsBefore: null })
    const E = preOpen.targetExposurePct as number
    // Three losing stops between the open and 10:00 (created_at is UTC).
    for (const t of ['01:05:00', '01:30:00', '01:55:00']) losingStop(f, `2026-09-14 ${t}`)
    at(f, '10:30:00')
    const intraday = await chain(f)
    assert.deepEqual(intraday.accountRiskAsOf, { sellsBefore: '2026-09-14 01:00:00', snapshotsBefore: '2026-09-14' })
    assert.ok(!intraday.triggeredLayers.includes('P5'))
    assert.equal(intraday.targetExposurePct, E, 'every poll that day keeps the pre-open account scale')
    // Holdings already at the pre-open E: the intraday de-risk owner finds nothing to sell.
    const plan = buildPortfolioDeRiskPlan({ totalPortfolio: 1e6, targetExposure: intraday.targetExposurePct as number,
      minTradeValue: f.cfg.position.minPositionValue,
      holdings: [{ symbol: '2330', shares: Math.floor(E * 1e6 / 100), price: 100, weakness: 1 }] })
    assert.equal(plan.required, false)
    at(f, '14:00:00')
    const afterClose = await chain(f)
    assert.ok(afterClose.triggeredLayers.includes('P5'), 'the evening plan capture sees the day\'s stop-outs')
    assert.equal(afterClose.targetExposurePct, E * .5)
  } finally { f.close() }
})

test('stop-outs from before the open still scale E in session', async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f)
    for (const t of ['2026-09-11 03:00:00', '2026-09-11 04:00:00', '2026-09-14 00:30:00']) losingStop(f, t)
    at(f, '10:30:00')
    const r = await chain(f)
    assert.ok(r.triggeredLayers.includes('P5'))
    assert.equal(r.exposureInputs?.P5, .5)
    assert.equal(r.targetExposurePct, (r.marketTargetExposurePct as number) * .5)
  } finally { f.close() }
})

// B2: the production consumer of the single-name cap. Under a P5 loss streak or a RED market the cap stays the
// risk_config owner (maxSingleNamePct), never the circuit gauge converted to a name size.
for (const [name, level, score, stops] of [['P5 loss streak', 'green', 10, 3], ['RED market', 'red', 70, 0], ['RED and P5', 'red', 70, 3]] as const) {
  test(`B2: the L4 account context keeps name_cap at maxSingleNamePct under ${name}`, async () => {
    const f = l4NativeFixture()
    try {
      seedRisk(f, level, score)
      for (const t of ['2026-09-10 03:00:00', '2026-09-11 03:00:00', '2026-09-11 04:00:00'].slice(0, stops)) losingStop(f, t)
      at(f, '08:00:00')
      const r = await chain(f)
      const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
      if (stops) assert.ok(r.triggeredLayers.includes('P5'))
      if (level === 'red') assert.equal(r.marketTargetExposurePct, P.redTargetExposure)
      assert.equal(r.halt, false)
      assert.equal(ctx.risk_limits.buys_halted, false)
      assert.equal(ctx.risk_limits.name_cap, RISK_CONFIG_FIXTURE.position.maxSingleNamePct)
      assert.equal(ctx.risk_limits.exposure_cap, r.targetExposurePct)
    } finally { f.close() }
  })
}

/** Five disjoint, matured ensemble cohorts all wrong: P7 fires (riskEvidenceWindows.test.ts seeding). */
function seedP7Streak(f: Fixture, identity = { artifact_id: 'current', cohort_id: 'cohort', artifact_checksum: 'checksum', base_artifact_set_checksum: 'base' }) {
  if (!f.sqls.learning.prepare('SELECT 1 FROM active8_ensemble_pointer_v1 WHERE singleton_id=1').get())
    f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)')
      .run(identity.artifact_id, identity.cohort_id, identity.artifact_checksum, identity.base_artifact_set_checksum)
  for (const [date, end] of [['2026-08-03', '2026-08-07'], ['2026-08-10', '2026-08-14'], ['2026-08-17', '2026-08-21'],
    ['2026-08-24', '2026-08-28'], ['2026-08-31', '2026-09-04']])
    f.sqls.learning.prepare(`INSERT INTO predictions(stock_id,model_name,prediction_date,generated_at,verified_at,
      direction_correct,verification_label_schema_version,verification_label_end_date,verification_label_known_date,forecast_data)
      VALUES(1,'ensemble',?,'2026-08-01 00:00:00','2026-09-05 00:00:00',0,?,?,?,?)`).run(date,
      'next-session-canonical-adjusted-open-to-fifth-session-canonical-adjusted-close-net-v4', end, end,
      JSON.stringify({ ensemble_v2: { ...identity, forecast_horizon_bars: 5 } }))
}

// Wei 11/30 "P7 維持現行做法（只影響新買）": P7 scales the new-buy single-name cap by layer7ScaleRatio, as the
// pre-merge-A gauge did (0.25 x 0.3), and never reaches E, so the de-risk owner sells nothing because of it.
test('P7 shrinks only the new-buy name cap; E and the de-risk target do not move', async () => {
  const run = async (p7: boolean) => {
    const f = l4NativeFixture()
    try {
      seedRisk(f)
      if (p7) seedP7Streak(f)
      at(f, '10:30:00')
      return await chain(f)
    } finally { f.close() }
  }
  const [without, withP7] = [await run(false), await run(true)]
  assert.ok(withP7.triggeredLayers.includes('P7'), JSON.stringify(withP7.triggeredLayers))
  assert.equal(withP7.halt, false)
  assert.equal(without.newBuyNameScale, 1)
  assert.ok(Math.abs((withP7.newBuyNameScale as number) - DEFAULT_LAYER7) < 1e-12, String(withP7.newBuyNameScale))
  const cap = RISK_CONFIG_FIXTURE.position.maxSingleNamePct
  assert.ok(Math.abs(riskNameCap(cap, withP7.halt, withP7.newBuyNameScale) - cap * DEFAULT_LAYER7) < 1e-12)
  assert.equal(riskNameCap(cap, without.halt, without.newBuyNameScale), cap)
  // De-risk: the same E with or without P7, and holdings at that E sell nothing.
  assert.equal(withP7.targetExposurePct, without.targetExposurePct)
  assert.deepEqual(withP7.exposureInputs, without.exposureInputs)
  const E = withP7.targetExposurePct as number
  const plan = buildPortfolioDeRiskPlan({ totalPortfolio: 1e6, targetExposure: E, minTradeValue: 30_000,
    holdings: [{ symbol: '2330', shares: Math.floor(E * 1e6 / 100), price: 100, weakness: 1 }] })
  assert.equal(plan.required, false)
})
