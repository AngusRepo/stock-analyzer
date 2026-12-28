// Merge A follow-ups through the real runPortfolioChecks (Wei 11/30): P3 stays out of E, a deeper P1 drawdown
// never raises E, and the account layers are fixed before the open so an intraday stop-out cannot de-risk.
import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { runPortfolioChecks } from './riskChain'
import { resolveDrawdownHalt } from './riskChecks/p1Mdd'
import { captureL4AccountContext } from './l4AccountContext'
import { buildPortfolioDeRiskPlan } from './portfolioDeRisk'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { riskNameCap } from './riskPositionSizing'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import { P7_ARTIFACT_A, seedP7Streak } from './p7R33Fixture.testSupport'

type Fixture = ReturnType<typeof l4NativeFixture>
const deps = {
  defaults: { halt: false, maxPositionPct: .08, buyConfThreshold: .6, sellConfThreshold: .65 },
  effectiveBuy: .6, effectiveSell: .65,
}
const P = RISK_CONFIG_FIXTURE.portfolio
const DEFAULT_LAYER7 = .3 // l4NativeFixture circuit.layer7ScaleRatio (tradingConfig default)

function seedRisk(f: Fixture, level: 'green' | 'orange' | 'red' | 'black' = 'green', score = 10, bullAlignment = 60) {
  f.cfg.circuit.positionScales = { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 } }
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({ ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: .6, computed_at: '2026-09-11T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false } }))
  f.sqls.core.exec(`INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,${score},'${level}'),('2026-09-10',30000,${score},'${level}')`)
  f.sqls.market.exec(`INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',.6,${bullAlignment})`)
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
let stopSeq = 0
function losingStop(f: Fixture, createdAtUtc: string) {
  stopSeq += 1
  f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
    VALUES(1,?,'sell',1,20,20,?,?)`).run(
    String(9000 + stopSeq),
    JSON.stringify({ realized_pnl: -100, exit_category: 'hard_stop', entry_date: '2026-08-20' }),
    createdAtUtc,
  )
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
      const halt = resolveDrawdownHalt(f.cfg.circuit, RISK_CONFIG_FIXTURE.portfolio).value
      if (drawdown > halt) {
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

// B2: the production consumer of the single-name cap. Wei 12/06 (單檔上限＝maxSingleNamePct/greenTargetExposure × E，
// E 是唯一降風險 owner): name_cap = min(cap, cap / green x E). E = level target x P1/P5/P6, so low bull alignment
// (retired per Card #939) leaves P4 un-triggered and keeps E/name_cap identical, P7 stays off the plan's name_cap,
// and a halt (black) is 0.
const B2_CASES = [
  // name, level, score, P5 stops, P7, bull alignment, expected E
  ['green', 'green', 10, 0, false, 60, P.greenTargetExposure],
  ['P5 loss streak', 'green', 10, 3, false, 60, P.greenTargetExposure * .5],
  ['low bull alignment (no P4 trigger)', 'green', 10, 0, false, 10, P.greenTargetExposure],
  ['ORANGE market', 'orange', 50, 0, false, 60, P.orangeTargetExposure],
  ['RED market', 'red', 70, 0, false, 60, P.redTargetExposure],
  ['RED and P5', 'red', 70, 3, false, 60, P.redTargetExposure * .5],
  ['ORANGE and P7', 'orange', 50, 0, true, 60, P.orangeTargetExposure],
] as const
for (const [name, level, score, stops, p7, alignment, E] of B2_CASES) {
  test(`B2: the L4 account context sizes name_cap as a fixed share of E under ${name}`, async () => {
    const f = l4NativeFixture()
    try {
      seedRisk(f, level, score, alignment)
      if (p7) seedP7(f)
      for (const t of ['2026-09-10 03:00:00', '2026-09-11 03:00:00', '2026-09-11 04:00:00'].slice(0, stops)) losingStop(f, t)
      at(f, '08:00:00')
      const r = await chain(f)
      const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
      if (stops) assert.ok(r.triggeredLayers.includes('P5'))
      if (p7) assert.ok(r.triggeredLayers.includes('P7') && (r.newBuyNameScale as number) < 1, JSON.stringify(r.triggeredLayers))
      if (alignment < 20) assert.ok(!r.triggeredLayers.includes('P3') && r.maxPositionPct === .08, `${r.triggeredLayers} ${r.maxPositionPct}`)
      if (level === 'red') assert.equal(r.marketTargetExposurePct, P.redTargetExposure)
      assert.equal(r.halt, false)
      assert.ok(Math.abs((r.targetExposurePct as number) - E) < 1e-12, String(r.targetExposurePct))
      const single = RISK_CONFIG_FIXTURE.position.maxSingleNamePct
      const rawExpected = Math.min(single, single / P.greenTargetExposure * E)
      // Wei 12/11 (board#602): when E*NAV >= minPositionValue and rawCap*NAV < minPositionValue (RED and P5: E=0.10),
      // name_cap raises to min(minPositionValue/NAV, E, single) so the plan buys/keeps fewer names instead of 0.
      const minTrade = f.cfg.position.minPositionValue
      const expected = rawExpected * ctx.nav < minTrade && E * ctx.nav >= minTrade
        ? Math.min(minTrade / ctx.nav, E, single)
        : rawExpected
      assert.equal(ctx.risk_limits.buys_halted, false)
      assert.ok(Math.abs(ctx.risk_limits.name_cap - expected) < 1e-12, `${name}: name_cap ${ctx.risk_limits.name_cap} != ${expected}`)
      assert.ok(ctx.risk_limits.name_cap <= single)
      assert.equal(ctx.risk_limits.exposure_cap, r.targetExposurePct)
    } finally { f.close() }
  })
}

test('B2: a halting market (black) closes the L4 account name_cap to 0', async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f, 'black', 90)
    at(f, '08:00:00')
    const r = await chain(f)
    const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.equal(r.halt, true)
    assert.equal(ctx.risk_limits.buys_halted, true)
    assert.equal(ctx.risk_limits.name_cap, 0)
  } finally { f.close() }
})

/** Five disjoint, matured R33 cohorts whose picks trail the pool: P7 fires (FG-11c). */
function seedP7(f: Fixture) {
  if (!f.sqls.learning.prepare('SELECT 1 FROM active8_ensemble_pointer_v1 WHERE singleton_id=1').get())
    f.sqls.learning.prepare("INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,'cohort','checksum','base')").run(P7_ARTIFACT_A)
  seedP7Streak(f.sqls.learning)
}

// Wei 11/30 "P7 維持現行做法（只影響新買）": P7 scales the new-buy single-name cap by layer7ScaleRatio, as the
// pre-merge-A gauge did (0.25 x 0.3), and never reaches E, so the de-risk owner sells nothing because of it.
test('P7 shrinks only the new-buy name cap; E and the de-risk target do not move', async () => {
  const run = async (p7: boolean) => {
    const f = l4NativeFixture()
    try {
      seedRisk(f)
      if (p7) seedP7(f)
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
  // Wei 12/06: the cap is a fixed share of E; P7 is not in E, so it applies once, as the new-buy scale, and the
  // plan's name_cap (no newBuyScale) does not move with P7.
  const sized = (s: typeof withP7, newBuyScale?: unknown) => riskNameCap({ configuredSingleNameCap: cap,
    greenTargetExposure: P.greenTargetExposure, totalExposure: s.targetExposurePct, halt: s.halt,
    ...(newBuyScale === undefined ? {} : { newBuyScale }) })
  const planCap = Math.min(cap, cap / P.greenTargetExposure * (without.targetExposurePct as number))
  assert.ok(Math.abs(sized(withP7, withP7.newBuyNameScale) - planCap * DEFAULT_LAYER7) < 1e-12)
  assert.ok(Math.abs(sized(without, without.newBuyNameScale) - planCap) < 1e-12)
  assert.equal(sized(withP7), sized(without), 'the plan name_cap leaves P7 out')
  // De-risk: the same E with or without P7, and holdings at that E sell nothing.
  assert.equal(withP7.targetExposurePct, without.targetExposurePct)
  assert.deepEqual(withP7.exposureInputs, without.exposureInputs)
  const E = withP7.targetExposurePct as number
  const plan = buildPortfolioDeRiskPlan({ totalPortfolio: 1e6, targetExposure: E, minTradeValue: 30_000,
    holdings: [{ symbol: '2330', shares: Math.floor(E * 1e6 / 100), price: 100, weakness: 1 }] })
  assert.equal(plan.required, false)
})

// 12/10: the L4 account read ran P7's cohort SQL on the learning DB while the evening decision grid was being
// written and timed out the pipeline; on 12/09 a P7 D1 error halted the whole plan (exposure_cap 0). The account
// uses only halt and E, so it skips P7 entirely; the new-buy sizers keep P7 and its fail-closed halt.
test('the L4 account read skips P7: a P7 failure halts new-buy sizing but not the plan', async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f)
    f.sqls.learning.exec('DROP TABLE active8_ensemble_pointer_v1') // any P7 query now throws
    at(f, '08:00:00')
    const sizing = await chain(f)
    assert.equal(sizing.halt, true, 'new-buy sizers still fail closed on P7')
    assert.ok(sizing.triggeredLayers.includes('P7'), JSON.stringify(sizing.triggeredLayers))
    const account = (await withPaperExecutionScope(f.ports, () =>
      runPortfolioChecks({ paper: f.env.PAPER_DB, core: f.env.CORE_DB, market: f.env.MARKET_DB, learning: f.env.LEARNING_DB },
        f.cfg, f.env.KV, deps, { newBuyScale: false }))).result
    assert.equal(account.halt, false)
    assert.ok(!account.triggeredLayers.includes('P7'), JSON.stringify(account.triggeredLayers))
    assert.equal(account.newBuyNameScale, undefined)
    assert.equal(account.targetExposurePct, P.greenTargetExposure)
    const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.equal(ctx.risk_limits.buys_halted, false)
    assert.equal(ctx.risk_limits.exposure_cap, P.greenTargetExposure)
  } finally { f.close() }
})

// Wei 12/11: 12/10 the P7 check hit "D1 DB is overloaded", failed closed (halt), and the L4 account context sealed
// exposure_cap 0 / name_cap 0, so the plan sold every holding. A fail-closed halt must only stop new buys: the plan
// keeps E (red 0.20 here) and the E-share name_cap, and buys_halted forbids every increase.
test('a fail-closed risk-data halt stops new buys but keeps E and the name cap (no liquidation)', async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f, 'red', 70)
    seedP7(f)
    // The account read skips P7 (#541), so the halt comes from a layer it still runs: P6 fails closed here.
    f.sqls.market.exec('DROP TABLE screener_momentum_snapshots')
    at(f, '08:00:00')
    const r = await chain(f)
    assert.equal(r.halt, true)
    assert.ok(r.haltReasons.some((x) => x.startsWith('[P6] P6 risk check unavailable')), JSON.stringify(r.haltReasons))
    assert.equal(r.targetExposurePct, P.redTargetExposure, 'a fail-closed halt states no scale and stays out of E')
    const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    const single = RISK_CONFIG_FIXTURE.position.maxSingleNamePct
    assert.equal(ctx.risk_limits.buys_halted, true)
    assert.equal(ctx.risk_limits.exposure_cap, P.redTargetExposure)
    assert.ok(Math.abs(ctx.risk_limits.name_cap - Math.min(single, single / P.greenTargetExposure * P.redTargetExposure)) < 1e-12,
      String(ctx.risk_limits.name_cap))
  } finally { f.close() }
})
