// board#602 (Wei 12/11): E-layer 30k cliff -> fewer names instead of 0 buys.
// When E * NAV >= minPositionValue and raw nameCap * NAV < minPositionValue, raise nameCap to
// min(minPositionValue / NAV, E) so the L4 plan and new-buy sizers buy <= floor(E * NAV / minPositionValue)
// names of >= minPositionValue each; when E * NAV < minPositionValue, return 0.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { captureL4AccountContext } from './l4AccountContext'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { riskNameCap } from './riskPositionSizing'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'

const NAV = 946_458.33
const MIN_V = 30_000
const SHARE = 0.25 / 0.95
const ML_CONTROLLER_PY_ENV = {
  ...process.env,
  PYTHONPATH: [fileURLToPath(new URL('../../../ml-controller', import.meta.url)), process.env.PYTHONPATH].filter(Boolean).join(path.delimiter),
}
const P5_LOSING_STOPS: ReadonlyArray<readonly [string, string]> = [
  ['9901', '2026-09-10 03:00:00'],
  ['9902', '2026-09-11 03:00:00'],
  ['9903', '2026-09-11 04:00:00'],
]
const cap = (E: number, extra: Partial<Parameters<typeof riskNameCap>[0]> = {}) =>
  riskNameCap({
    configuredSingleNameCap: 0.25,
    greenTargetExposure: 0.95,
    totalExposure: E,
    halt: false,
    newBuyMinValue: { minPositionValue: MIN_V, nav: NAV },
    ...extra,
  })

test('red + P5 0.5 and all 8 formerly-zero red-light combinations raise nameCap to 30k/NAV <= E without P7 mutual amplification', () => {
  const redCliffCases: Array<{ label: string; E: number; p7: number; expectedNames: number }> = [
    { label: 'red + P5 0.5 (P7 off)', E: 0.10, p7: 1, expectedNames: 3 },
    { label: 'red + P5 0.5 (P7 on 0.3)', E: 0.10, p7: 0.3, expectedNames: 3 },
    { label: 'red + P1 0.6 (P7 off)', E: 0.12, p7: 1, expectedNames: 3 },
    { label: 'red + P1 0.6 (P7 on 0.3)', E: 0.12, p7: 0.3, expectedNames: 3 },
    { label: 'red + P6 RED 0.3 (P7 off)', E: 0.06, p7: 1, expectedNames: 1 },
    { label: 'red + P6 RED 0.3 (P7 on 0.3)', E: 0.06, p7: 0.3, expectedNames: 1 },
    { label: 'red + P1 floor 0.2 (P7 off)', E: 0.04, p7: 1, expectedNames: 1 },
    { label: 'red + P1 floor 0.2 (P7 on 0.3)', E: 0.04, p7: 0.3, expectedNames: 1 },
  ]
  for (const tc of redCliffCases) {
    assert.ok(SHARE * tc.E * NAV < MIN_V, `${tc.label}: raw share*E*NAV must be under 30k`)
    const c = cap(tc.E, tc.p7 < 1 ? { newBuyScale: tc.p7 } : {})
    assert.ok(c * NAV >= MIN_V, `${tc.label}: c*NAV=${c * NAV} must reach 30k`)
    assert.ok(c * NAV < MIN_V + 1e-6, `${tc.label}: c*NAV=${c * NAV} must not amplify above 30k`)
    assert.ok(c <= tc.E + 1e-12, `${tc.label}: c=${c} must not exceed E=${tc.E}`)
    assert.equal(Math.floor(tc.E / c + 1e-9), tc.expectedNames, tc.label)
  }
  // Exact equality between P7 off and P7 on under cliff (zero mutual amplification).
  assert.equal(cap(0.10), cap(0.10, { newBuyScale: 0.3 }))
  assert.equal(cap(0.04), cap(0.04, { newBuyScale: 0.3 }))
})

test('E * NAV < minPositionValue returns 0, respects config minPositionValue (never hardcoded), and holds exact boundary', () => {
  // Strictly below 30k at prod NAV
  assert.equal(cap(0.02), 0, 'E=0.02 (~18.9k < 30k) -> 0')
  assert.equal(cap(0.02, { newBuyScale: 0.3 }), 0, 'E=0.02 + P7 -> 0')
  assert.equal(cap(0.031), 0, 'E=0.031 (~29.3k < 30k) -> 0')

  // Exact boundary: E * NAV === minPositionValue -> 1 name of exact E === min/NAV
  const exact = riskNameCap({
    configuredSingleNameCap: 0.25,
    greenTargetExposure: 0.95,
    totalExposure: 0.03,
    halt: false,
    newBuyMinValue: { minPositionValue: 30_000, nav: 1_000_000 },
  })
  assert.equal(exact, 0.03)
  assert.equal(
    riskNameCap({
      configuredSingleNameCap: 0.25,
      greenTargetExposure: 0.95,
      totalExposure: 0.029999,
      halt: false,
      newBuyMinValue: { minPositionValue: 30_000, nav: 1_000_000 },
    }),
    0,
  )

  // Non-30k minPositionValue read from input, never hardcoded
  const custom50k = riskNameCap({
    configuredSingleNameCap: 0.25,
    greenTargetExposure: 0.95,
    totalExposure: 0.10,
    halt: false,
    newBuyMinValue: { minPositionValue: 50_000, nav: 1_000_000 },
  })
  assert.equal(custom50k, 0.05)
  assert.equal(
    riskNameCap({
      configuredSingleNameCap: 0.25,
      greenTargetExposure: 0.95,
      totalExposure: 0.04,
      halt: false,
      newBuyMinValue: { minPositionValue: 50_000, nav: 1_000_000 },
    }),
    0,
  )

  // Even synthetic E > 1 cannot lift when NAV itself < minPositionValue
  assert.equal(
    riskNameCap({
      configuredSingleNameCap: 0.25,
      greenTargetExposure: 0.95,
      totalExposure: 1.5,
      halt: false,
      newBuyMinValue: { minPositionValue: 30_000, nav: 20_000 },
    }),
    0,
  )

  // Floating-point precision sweep across 5,000 NAVs at E=0.10 (both P7 off and P7 on)
  for (let i = 0; i < 5_000; i++) {
    const n = 200_000 + i * 173.17
    for (const extra of [{}, { newBuyScale: 0.3 }]) {
      const c = riskNameCap({
        configuredSingleNameCap: 0.25,
        greenTargetExposure: 0.95,
        totalExposure: 0.10,
        halt: false,
        newBuyMinValue: { minPositionValue: MIN_V, nav: n },
        ...extra,
      })
      if (0.10 * n < MIN_V) {
        assert.equal(c, 0, `NAV=${n}`)
      } else {
        assert.ok(c * n >= MIN_V, `NAV=${n}: c*n=${c * n} < ${MIN_V}`)
        assert.ok(c <= 0.10 + 1e-12, `NAV=${n}: c=${c} > E=0.10`)
      }
    }
  }
})

test(
  'L4 account context + real l4_portfolio.allocate: red + P5 0.5 buys <= floor(E*NAV/30k) names; E*NAV < 30k buys 0',
  { skip: process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs ml-controller Python env' },
  async () => {
    const runPlan = async (redTargetExposure: number, cash: number) => {
      const f = l4NativeFixture()
      try {
        f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(cash, cash)
        f.sqls.learning.exec(
          'CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)',
        )
        const riskCfg = {
          ...RISK_CONFIG_FIXTURE,
          portfolio: { ...RISK_CONFIG_FIXTURE.portfolio, redTargetExposure },
        }
        f.kvs.set('trading:risk_config', JSON.stringify(riskCfg))
        f.kvs.set(
          'ml:adaptive_params',
          JSON.stringify({
            ...DEFAULT_ADAPTIVE_PARAMS,
            recent_accuracy_30d: 0.6,
            computed_at: '2026-09-11T14:40:00+08:00',
            provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
          }),
        )
        f.sqls.core.exec(
          "INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,70,'red'),('2026-09-10',30000,70,'red')",
        )
        f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',0.6,60)")
        f.sqls.market.exec(
          "INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',70,'red','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')",
        )
        f.kvs.set(
          'market_regime_state',
          JSON.stringify(
            buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' }),
          ),
        )
        f.seedRiskQuality('2026-09-11', 70)
        const state = JSON.parse(f.kvs.get('market_regime_state')!)
        state.regime_evidence.hmm_provenance = fixtureProvenance('2026-09-11', fixtureQuality('2026-09-11', 70).checksum)
        f.kvs.set('market_regime_state', JSON.stringify(state))
        // Trigger P5 lossGuard (3 distinct losing hard stops with entry_date -> 0.5x E per #538)
        for (const [sym, t] of P5_LOSING_STOPS) {
          f.sqls.paper
            .prepare(
              "INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,?,'sell',1,20,20,?,?)",
            )
            .run(sym, JSON.stringify({ realized_pnl: -100, exit_category: 'hard_stop', entry_date: '2026-08-20' }), t)
        }
        f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')
        const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result

        // Feed exact ctx.risk_limits into real Python l4_portfolio.allocate (unmodified controller).
        const pyCode = [
          'import json, sys, numpy as np',
          'from services.l4_portfolio import allocate',
          'inp = json.loads(sys.stdin.read())',
          'syms = ["2330", "2317", "2454", "2308", "2881"]',
          'res = allocate(',
          '    symbols=syms,',
          '    expected_gross=[0.04, 0.038, 0.036, 0.034, 0.032],',
          '    covariance=np.eye(5) * 0.0004,',
          '    current_weights=[0.0] * 5,',
          '    exposure_cap=inp["exposure_cap"],',
          '    name_cap=inp["name_cap"],',
          '    min_weight=inp["min_weight"],',
          '    max_positions=inp["max_positions"],',
          '    buy_cost=inp["buy_cost"],',
          '    sell_cost=inp["sell_cost"],',
          ')',
          'print(json.dumps(res["weights"]))',
        ].join('\n')
        const proc = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', '-c', pyCode], {
          input: JSON.stringify({
            exposure_cap: ctx.risk_limits.exposure_cap,
            name_cap: ctx.risk_limits.name_cap,
            min_weight: ctx.risk_limits.min_trade_value / ctx.nav,
            max_positions: ctx.risk_limits.max_positions,
            buy_cost: ctx.fees.buy_cost,
            sell_cost: ctx.fees.sell_cost,
          }),
          encoding: 'utf8',
          env: ML_CONTROLLER_PY_ENV,
        })
        assert.equal(proc.status, 0, proc.stderr)
        const weights = JSON.parse(proc.stdout.trim()) as Record<string, number>
        return { ctx, weights }
      } finally {
        f.close()
      }
    }

    // Case A: Red (0.20) + P5 (0.5) -> E=0.10, NAV=946,458.33 -> floor(94,645.83 / 30,000) = 3 names
    const redP5 = await runPlan(0.20, NAV)
    assert.ok(Math.abs(redP5.ctx.risk_limits.exposure_cap! - 0.10) < 1e-12)
    assert.ok(redP5.ctx.risk_limits.name_cap * redP5.ctx.nav >= MIN_V)
    assert.ok(redP5.ctx.risk_limits.name_cap * redP5.ctx.nav < MIN_V + 1e-6)
    const activeA = Object.entries(redP5.weights).filter(([, w]) => w > 1e-6)
    const maxNamesA = Math.floor((0.10 * NAV) / MIN_V)
    assert.equal(maxNamesA, 3)
    assert.ok(activeA.length >= 1 && activeA.length <= maxNamesA, `expected 1..3 names, got ${JSON.stringify(activeA)}`)
    assert.equal(activeA.length, 3, `with 5 strong candidates, plan should buy 3 names: ${JSON.stringify(activeA)}`)
    for (const [sym, w] of activeA) {
      assert.ok(w * NAV >= MIN_V - 1e-4, `${sym}: ${w * NAV} < 30k`)
    }
    const sumA = activeA.reduce((s, [, w]) => s + w, 0)
    assert.ok(sumA <= 0.10 + 1e-8, `total exposure ${sumA} exceeded E=0.10`)

    // Case B: E * NAV < 30k (redTargetExposure 0.05 x P5 0.5 = 0.025, ~23.7k < 30k) -> name_cap=0, 0 buys
    const belowMin = await runPlan(0.05, NAV)
    assert.ok(Math.abs(belowMin.ctx.risk_limits.exposure_cap! - 0.025) < 1e-12)
    assert.equal(belowMin.ctx.risk_limits.name_cap, 0)
    const activeB = Object.entries(belowMin.weights).filter(([, w]) => w > 1e-6)
    assert.equal(activeB.length, 0, `expected 0 names when E*NAV < 30k, got ${JSON.stringify(activeB)}`)
  },
)

test('Wei Q1 (r2): small NAV (110k) where minPositionValue/NAV > maxSingleNamePct clamps nameCap to ceiling (<= 0.25)', () => {
  const smallNav = 110_000
  const maxSingle = 0.25
  assert.ok(MIN_V / smallNav > maxSingle, '30k/110k (~0.2727) exceeds maxSingleNamePct 0.25')

  // Green light (E=0.95): 30k/110k is clamped to maxSingleNamePct (0.25), never > 0.25
  const greenCap = riskNameCap({
    configuredSingleNameCap: maxSingle,
    greenTargetExposure: 0.95,
    totalExposure: 0.95,
    halt: false,
    newBuyMinValue: { minPositionValue: MIN_V, nav: smallNav },
  })
  assert.equal(greenCap, maxSingle)
  assert.ok(greenCap <= maxSingle)

  // Green light + P7 on (0.3): cap*NAV = 27.5k < 30k, so P7 floor does not lift above ceiling either
  const greenP7 = riskNameCap({
    configuredSingleNameCap: maxSingle,
    greenTargetExposure: 0.95,
    totalExposure: 0.95,
    halt: false,
    newBuyScale: 0.3,
    newBuyMinValue: { minPositionValue: MIN_V, nav: smallNav },
  })
  assert.ok(greenP7 <= maxSingle, `green + P7 at 110k NAV must stay <= 0.25, got ${greenP7}`)
  assert.ok(Math.abs(greenP7 - maxSingle * 0.3) < 1e-12)

  // Orange light (E=0.45): E*NAV=49.5k >= 30k, raw cap=0.1184 (~13k < 30k) -> raised only up to ceiling 0.25
  const orangeCap = riskNameCap({
    configuredSingleNameCap: maxSingle,
    greenTargetExposure: 0.95,
    totalExposure: 0.45,
    halt: false,
    newBuyMinValue: { minPositionValue: MIN_V, nav: smallNav },
  })
  assert.equal(orangeCap, maxSingle)

  // Red light (E=0.20): E*NAV=22k < 30k -> 0
  const redCap = riskNameCap({
    configuredSingleNameCap: maxSingle,
    greenTargetExposure: 0.95,
    totalExposure: 0.20,
    halt: false,
    newBuyMinValue: { minPositionValue: MIN_V, nav: smallNav },
  })
  assert.equal(redCap, 0)
})

test(
  'Wei Q2 (r2): sell-side with existing holdings hitting 30k cliff keeps floor(E*NAV/30k) names trimmed to 30k instead of liquidating to 0',
  { skip: process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs ml-controller Python env' },
  async () => {
    const f = l4NativeFixture()
    try {
      // Seed 4 held positions (~50k each = 200k total) + cash so total NAV = 946,458.33
      const heldSyms = ['2330', '2317', '2454', '2308']
      heldSyms.forEach((sym, i) => {
        f.sqls.core.prepare("INSERT INTO stocks(id,symbol,name,market) VALUES(?,?,?,'TWSE')").run(i + 1, sym, sym)
        f.sqls.market
          .prepare("INSERT INTO stock_prices(stock_id,date,close) VALUES(?,'2026-09-11',100)")
          .run(i + 1)
        f.sqls.paper
          .prepare(
            "INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES(1,?,?,500,100,'2026-09-10',100)",
          )
          .run(sym, sym)
      })
      const cash = NAV - heldSyms.length * 50_000
      f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(cash, cash)
      f.sqls.learning.exec(
        'CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)',
      )
      f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
      f.kvs.set(
        'ml:adaptive_params',
        JSON.stringify({
          ...DEFAULT_ADAPTIVE_PARAMS,
          recent_accuracy_30d: 0.6,
          computed_at: '2026-09-11T14:40:00+08:00',
          provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
        }),
      )
      f.sqls.core.exec(
        "INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,70,'red'),('2026-09-10',30000,70,'red')",
      )
      f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',0.6,60)")
      f.sqls.market.exec(
        "INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',70,'red','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')",
      )
      f.kvs.set(
        'market_regime_state',
        JSON.stringify(
          buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' }),
        ),
      )
      f.seedRiskQuality('2026-09-11', 70)
      const state = JSON.parse(f.kvs.get('market_regime_state')!)
      state.regime_evidence.hmm_provenance = fixtureProvenance('2026-09-11', fixtureQuality('2026-09-11', 70).checksum)
      f.kvs.set('market_regime_state', JSON.stringify(state))
      // Trigger P5 lossGuard (0.5x on red 0.20 -> E=0.10, cliff!; 3 distinct symbols w/ entry_date per #538)
      for (const [sym, t] of P5_LOSING_STOPS) {
        f.sqls.paper
          .prepare(
            "INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,?,'sell',1,20,20,?,?)",
          )
          .run(sym, JSON.stringify({ realized_pnl: -100, exit_category: 'hard_stop', entry_date: '2026-08-20' }), t)
      }
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')
      const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result

      assert.ok(Math.abs(ctx.nav - NAV) < 1e-6)
      assert.ok(Math.abs(ctx.risk_limits.exposure_cap! - 0.10) < 1e-12)
      assert.ok(ctx.risk_limits.name_cap * ctx.nav >= MIN_V && ctx.risk_limits.name_cap * ctx.nav < MIN_V + 1e-6)

      const currentWeights = heldSyms.map((s) => {
        const h = ctx.holdings.find((x) => x.symbol === s)!
        return h.market_value / ctx.nav
      })
      const runAlloc = (nameCap: number) => {
        const pyCode = [
          'import json, sys, numpy as np',
          'from services.l4_portfolio import allocate',
          'inp = json.loads(sys.stdin.read())',
          'res = allocate(',
          '    symbols=inp["syms"],',
          '    expected_gross=[0.04, 0.038, 0.036, 0.034],',
          '    covariance=np.eye(4) * 0.0004,',
          '    current_weights=inp["current_weights"],',
          '    exposure_cap=inp["exposure_cap"],',
          '    name_cap=inp["name_cap"],',
          '    min_weight=inp["min_weight"],',
          '    max_positions=inp["max_positions"],',
          '    buy_cost=inp["buy_cost"],',
          '    sell_cost=inp["sell_cost"],',
          ')',
          'print(json.dumps(res["weights"]))',
        ].join('\n')
        const proc = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', '-c', pyCode], {
          input: JSON.stringify({
            syms: heldSyms,
            current_weights: currentWeights,
            exposure_cap: ctx.risk_limits.exposure_cap,
            name_cap: nameCap,
            min_weight: ctx.risk_limits.min_trade_value / ctx.nav,
            max_positions: ctx.risk_limits.max_positions,
            buy_cost: ctx.fees.buy_cost,
            sell_cost: ctx.fees.sell_cost,
          }),
          encoding: 'utf8',
          env: ML_CONTROLLER_PY_ENV,
        })
        assert.equal(proc.status, 0, proc.stderr)
        return JSON.parse(proc.stdout.trim()) as Record<string, number>
      }

      // Contrast: old rawCap (0.25/0.95 * 0.10 = 0.0263 < min_weight 0.0317) liquidated ALL 4 holdings to 0
      const oldWeights = runAlloc(SHARE * 0.10)
      assert.equal(
        Object.values(oldWeights).filter((w) => w > 1e-6).length,
        0,
        `pre-fix rawCap liquidated all holdings: ${JSON.stringify(oldWeights)}`,
      )

      // After fix: keeps floor(E*NAV/30k) = 3 holdings, each trimmed down to 30k (never liquidated to 0!)
      const newWeights = runAlloc(ctx.risk_limits.name_cap)
      const kept = Object.entries(newWeights).filter(([, w]) => w > 1e-6)
      const expectedKept = Math.floor((0.10 * NAV) / MIN_V)
      assert.equal(expectedKept, 3)
      assert.equal(kept.length, expectedKept, `expected ${expectedKept} kept holdings, got ${JSON.stringify(newWeights)}`)
      for (const [sym, w] of kept) {
        const value = w * NAV
        assert.ok(value >= MIN_V - 1e-4 && value <= MIN_V + 1e-2, `${sym}: expected trimmed to ~30k, got ${value}`)
        assert.ok(w < 50_000 / NAV, `${sym}: must be trimmed down from 50k`)
      }
      const totalExp = kept.reduce((s, [, w]) => s + w, 0)
      assert.ok(totalExp <= 0.10 + 1e-8, `total exposure ${totalExp} exceeded E=0.10`)
    } finally {
      f.close()
    }
  },
)

test(
  'CR F1 (#555 + #559 + #558 interaction): known E=0.10 under P7 fail-closed halt keeps exposure_cap=0.10 and name_cap=30k/NAV (not 0)',
  { skip: process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs ml-controller Python env' },
  async () => {
    const f = l4NativeFixture()
    try {
      const heldSyms = ['2330', '2317', '2454', '2308']
      heldSyms.forEach((sym, i) => {
        f.sqls.core.prepare("INSERT INTO stocks(id,symbol,name,market) VALUES(?,?,?,'TWSE')").run(i + 1, sym, sym)
        f.sqls.market
          .prepare("INSERT INTO stock_prices(stock_id,date,close) VALUES(?,'2026-09-11',100)")
          .run(i + 1)
        f.sqls.paper
          .prepare(
            "INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES(1,?,?,500,100,'2026-09-10',100)",
          )
          .run(sym, sym)
      })
      const cash = NAV - heldSyms.length * 50_000
      f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(cash, cash)
      f.sqls.learning.exec(
        'CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)',
      )
      f.sqls.learning
        .prepare("INSERT INTO active8_ensemble_pointer_v1 VALUES(1,'r33-roster:fixture:abc','cohort','checksum','base')")
        .run()
      // #555 fail-closed halt: the account read skips P7 (#541), so P6 fails closed here while market/P5 E=0.10 stays known
      f.sqls.market.exec('DROP TABLE screener_momentum_snapshots')
      f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
      f.kvs.set(
        'ml:adaptive_params',
        JSON.stringify({
          ...DEFAULT_ADAPTIVE_PARAMS,
          recent_accuracy_30d: 0.6,
          computed_at: '2026-09-11T14:40:00+08:00',
          provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
        }),
      )
      f.sqls.core.exec(
        "INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,70,'red'),('2026-09-10',30000,70,'red')",
      )
      f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',0.6,60)")
      f.sqls.market.exec(
        "INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',70,'red','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')",
      )
      f.kvs.set(
        'market_regime_state',
        JSON.stringify(
          buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' }),
        ),
      )
      f.seedRiskQuality('2026-09-11', 70)
      const state = JSON.parse(f.kvs.get('market_regime_state')!)
      state.regime_evidence.hmm_provenance = fixtureProvenance('2026-09-11', fixtureQuality('2026-09-11', 70).checksum)
      f.kvs.set('market_regime_state', JSON.stringify(state))
      // Trigger P5 lossGuard (0.5x on red 0.20 -> known E=0.10; 3 distinct symbols w/ entry_date per #538)
      for (const [sym, t] of P5_LOSING_STOPS) {
        f.sqls.paper
          .prepare(
            "INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,?,'sell',1,20,20,?,?)",
          )
          .run(sym, JSON.stringify({ realized_pnl: -100, exit_category: 'hard_stop', entry_date: '2026-08-20' }), t)
      }
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')
      const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result

      assert.equal(ctx.risk_limits.buys_halted, true, 'fail-closed halt must still block new buys')
      assert.ok(Math.abs(ctx.risk_limits.exposure_cap! - 0.10) < 1e-12, `expected exposure_cap=0.10, got ${ctx.risk_limits.exposure_cap}`)
      assert.ok(
        ctx.risk_limits.name_cap * ctx.nav >= MIN_V && ctx.risk_limits.name_cap * ctx.nav < MIN_V + 1e-6,
        `expected name_cap=30k/NAV (not 0), got ${ctx.risk_limits.name_cap * ctx.nav}`,
      )

      // Feed into real Python l4_portfolio.allocate with forbidden_buys=heldSyms (buys_halted): keeps 3x30k, never liquidates to 0
      const currentWeights = heldSyms.map((s) => ctx.holdings.find((x) => x.symbol === s)!.market_value / ctx.nav)
      const pyCode = [
        'import json, sys, numpy as np',
        'from services.l4_portfolio import allocate',
        'inp = json.loads(sys.stdin.read())',
        'res = allocate(',
        '    symbols=inp["syms"],',
        '    expected_gross=[0.04, 0.038, 0.036, 0.034],',
        '    covariance=np.eye(4) * 0.0004,',
        '    current_weights=inp["current_weights"],',
        '    exposure_cap=inp["exposure_cap"],',
        '    name_cap=inp["name_cap"],',
        '    min_weight=inp["min_weight"],',
        '    max_positions=inp["max_positions"],',
        '    buy_cost=inp["buy_cost"],',
        '    sell_cost=inp["sell_cost"],',
        '    forbidden_buys=inp["syms"],',
        ')',
        'print(json.dumps(res["weights"]))',
      ].join('\n')
      const proc = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', '-c', pyCode], {
        input: JSON.stringify({
          syms: heldSyms,
          current_weights: currentWeights,
          exposure_cap: ctx.risk_limits.exposure_cap,
          name_cap: ctx.risk_limits.name_cap,
          min_weight: ctx.risk_limits.min_trade_value / ctx.nav,
          max_positions: ctx.risk_limits.max_positions,
          buy_cost: ctx.fees.buy_cost,
          sell_cost: ctx.fees.sell_cost,
        }),
        encoding: 'utf8',
        env: ML_CONTROLLER_PY_ENV,
      })
      assert.equal(proc.status, 0, proc.stderr)
      const weights = JSON.parse(proc.stdout.trim()) as Record<string, number>
      const kept = Object.entries(weights).filter(([, w]) => w > 1e-6)
      assert.equal(kept.length, 3, `expected 3 kept holdings under halt+E=0.10, got ${JSON.stringify(weights)}`)
      for (const [sym, w] of kept) {
        const value = w * NAV
        assert.ok(value >= MIN_V - 1e-4 && value <= MIN_V + 1e-2, `${sym}: expected ~30k, got ${value}`)
      }
    } finally {
      f.close()
    }
  },
)
