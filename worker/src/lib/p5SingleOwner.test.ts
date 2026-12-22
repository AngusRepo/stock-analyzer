import assert from 'node:assert/strict'
import test from 'node:test'
import { circuitPositionScales } from './circuitPositionScales'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { previewP5Recovery } from './p5Recovery'
import { R33_LOSS_GUARD } from './r33LossGuard.testSupport'
import { runPortfolioChecks } from './riskChain'
import { checkP3MarketRisk } from './riskChecks/p3MarketRisk'
import { checkP4Breadth } from './riskChecks/p4Breadth'
import { checkP5Losses, p5WindowSessions, type P5LossGuardPolicy } from './riskChecks/p5Losses'
import { checkP6Momentum } from './riskChecks/p6Momentum'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { buildChampionTradingConfig, getTradingConfig, invalidateConfigCache, validateTradingConfig } from './tradingConfig'
import { withSwingExit } from './swingExitConfig.testSupport'

const deps = {
  defaults: { halt: false, maxPositionPct: 0.08, buyConfThreshold: 0.6, sellConfThreshold: 0.65 },
  effectiveBuy: 0.6,
  effectiveSell: 0.65,
}
const THREE_KEY_SCALES = { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 } }
const FOUR_KEY_SCALES = { ...THREE_KEY_SCALES, lossStreak: 0.5 }

function seedRisk(f: ReturnType<typeof l4NativeFixture>) {
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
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
}

function windowSell(
  f: ReturnType<typeof l4NativeFixture>,
  symbol: string,
  entryDate: string,
  createdAt: string,
  pnl: number,
  exitCategory: 'hard_stop' | 'structural_stop' | 'model_rotation' = 'hard_stop',
) {
  f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
    VALUES(1,?,'sell',100,90,9000,?,?)`).run(
    symbol,
    JSON.stringify({ realized_pnl: pnl, exit_category: exitCategory, entry_date: entryDate }),
    createdAt,
  )
}

function paperScopeConfig(overrides: { lossGuard?: P5LossGuardPolicy; positionScales?: any } = {}): any {
  const cfg = withSwingExit(buildChampionTradingConfig({ position: { maxPositions: 5 } })) as any
  cfg.l4Distribution = {
    policy_schema: 'l4-distribution-policy-v2',
    scope: 'paper',
    artifact: {},
    constraints: {
      risk_aversion: 2,
      alpha_strength: 1,
      turnover_penalty: 0,
      l2_penalty: 0,
      return_history_lookback_sessions: 252,
      cost_objective: 'entry_round_trip_v1',
    },
    opb: {
      schema_version: 'l4-opb-relative-arms-v2',
      enabled: true,
      reward_window_observations: 60,
      reward_half_life_observations: 20,
      arms: [{ id: 'base' }],
    },
  }
  cfg.circuit.positionScales = structuredClone(overrides.positionScales ?? THREE_KEY_SCALES)
  if (overrides.lossGuard !== undefined) cfg.circuit.lossGuard = structuredClone(overrides.lossGuard)
  else delete cfg.circuit.lossGuard
  return cfg
}

// A3.1(a): P5 uses circuit.lossGuard.scale=0.4 with 3-key positionScales; retired lossStreak is rejected in Phase 3 (board#688).
test('A3.1(a): P5 uses circuit.lossGuard.scale=0.4 and Phase 3 rejects retired positionScales.lossStreak', async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f)
    const policy: P5LossGuardPolicy = { ...structuredClone(R33_LOSS_GUARD), scale: 0.4 }
    f.cfg.circuit.lossGuard = policy
    ;(f.cfg.circuit as any).positionScales = structuredClone(THREE_KEY_SCALES)
    const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
    windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
    windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'hard_stop')
    windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')

    const { result } = await withPaperExecutionScope(f.ports, () =>
      runPortfolioChecks({ paper: f.env.PAPER_DB, core: f.env.CORE_DB, market: f.env.MARKET_DB, learning: f.env.LEARNING_DB }, f.cfg, f.env.KV, deps),
    )
    assert.ok(result.triggeredLayers.includes('P5'))
    assert.equal(result.halt, false)
    assert.ok(Math.abs(result.maxPositionPct - deps.defaults.maxPositionPct * 0.4) < 1e-12)
    assert.equal(result.exposureInputs?.P5, 0.4)
    assert.throws(() => circuitPositionScales({ positionScales: FOUR_KEY_SCALES }), /circuit_position_scales_invalid/)
  } finally { f.close() }
})

// A3.1(b): 3-key positionScales passes validateTradingConfig and drives P3/P4/P6; 4-key with retired lossStreak is rejected.
test('A3.1(b): three-key positionScales validates cleanly and four-key with lossStreak is rejected', async () => {
  const baseCfg = withSwingExit(buildChampionTradingConfig({ position: { maxPositions: 5 } })) as any
  baseCfg.circuit.lossGuard = structuredClone(R33_LOSS_GUARD)
  const cfg3 = { ...structuredClone(baseCfg), circuit: { ...structuredClone(baseCfg.circuit), positionScales: structuredClone(THREE_KEY_SCALES) } }
  const cfg4 = { ...structuredClone(baseCfg), circuit: { ...structuredClone(baseCfg.circuit), positionScales: structuredClone(FOUR_KEY_SCALES) } }
  assert.deepEqual(validateTradingConfig(cfg3), [])
  assert.ok(validateTradingConfig(cfg4).some(e => e.includes('circuit.positionScales')), '4-key with lossStreak must fail validateTradingConfig')
  assert.deepEqual(
    validateTradingConfig(paperScopeConfig({ lossGuard: R33_LOSS_GUARD, positionScales: THREE_KEY_SCALES }))
      .filter(e => /lossGuard|positionScales/.test(e)),
    [],
  )

  const risk = (level: string, breadthLevel: string | null = null) => ({
    status: 'ready', level, score: 1, date: '2026-10-21', reasons: [], blockers: [],
    targetExposureCap: 0.45, deRiskExistingPositions: false, breadthLevel, advanceRatio: 0.2, bullAlignmentRatio: 0.5,
  }) as any
  for (const level of ['orange', 'red']) {
    const p3Three = await checkP3MarketRisk(risk(level), cfg3, deps)
    assert.equal(p3Three?.halt, false)
    await assert.rejects(() => checkP3MarketRisk(risk(level), cfg4, deps), /circuit_position_scales_invalid/)
    const p4Three = await checkP4Breadth(risk('green', level), cfg3, deps)
    assert.equal(p4Three?.halt, false)
    await assert.rejects(() => checkP4Breadth(risk('green', level), cfg4, deps), /circuit_position_scales_invalid/)
  }
  const marketDb = {
    prepare: () => ({
      bind: () => ({
        first: async () => ({ date: '2026-10-21', zone: 'RED', momentum_score: 20, advance_ratio: 0.3, bull_alignment_pct: 30, avg_return_20d: -0.05 }),
      }),
    }),
  } as unknown as D1Database
  const p6Three = await checkP6Momentum(marketDb, deps, cfg3.circuit)
  assert.equal(p6Three?.halt, false)
  assert.ok(Math.abs((p6Three?.maxPositionPct ?? 0) - deps.defaults.maxPositionPct * 0.3) < 1e-12)
  const p6Four = await checkP6Momentum(marketDb, deps, cfg4.circuit)
  assert.equal(p6Four?.halt, true, 'P6 must fail closed on retired lossStreak')
  assert.match(p6Four?.reason ?? '', /circuit_position_scales_invalid/)
})

// A3.1(c): Paper scope without circuit.lossGuard fails validateTradingConfig and throws in getTradingConfig.
test('A3.1(c): paper scope missing circuit.lossGuard fails validateTradingConfig and throws in getTradingConfig', async () => {
  invalidateConfigCache()
  const cfg = paperScopeConfig({ positionScales: THREE_KEY_SCALES })
  const errors = validateTradingConfig(cfg)
  assert.ok(errors.includes('circuit.lossGuard is required in the Paper scope (sole P5 owner)'), errors.join('; '))
  const kv = { get: async () => cfg } as unknown as KVNamespace
  await assert.rejects(getTradingConfig(kv, { bypassCache: true }), /circuit\.lossGuard is required in the Paper scope/)
})

// A3.1(d): riskChain with missing lossGuard fails closed on P5 with p5_loss_guard_missing.
test('A3.1(d): riskChain fails closed on P5 when cfg.circuit.lossGuard is missing', async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f)
    delete f.cfg.circuit.lossGuard
    const { result } = await withPaperExecutionScope(f.ports, () =>
      runPortfolioChecks({ paper: f.env.PAPER_DB, core: f.env.CORE_DB, market: f.env.MARKET_DB, learning: f.env.LEARNING_DB }, f.cfg, f.env.KV, deps),
    )
    assert.equal(result.halt, true)
    assert.ok(result.triggeredLayers.includes('P5'))
    assert.match(result.reason ?? '', /p5_loss_guard_missing/)
  } finally { f.close() }
})

// A3.1(e): p5Recovery and riskChain agree off-hours across all 5 parity fixtures via shared loader.
test('A3.1(e): p5Recovery and checkP5Losses match off-hours across 5 parity fixtures via shared loader', async () => {
  const cases: Array<{
    name: string
    expected: boolean
    policyOverride?: Partial<P5LossGuardPolicy>
    seed: (f: ReturnType<typeof l4NativeFixture>, sessions: string[], policy: P5LossGuardPolicy) => void
  }> = [
    {
      name: '3 stops + 3 rotations',
      expected: true,
      seed: (f, sessions) => {
        windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
        windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'hard_stop')
        windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')
        windowSell(f, '2308', '2026-08-25', `${sessions[1]} 05:10:00`, 300, 'model_rotation')
        windowSell(f, '2881', '2026-08-26', `${sessions[1]} 05:20:00`, 400, 'model_rotation')
        windowSell(f, '2882', '2026-08-27', `${sessions[1]} 05:30:00`, 500, 'model_rotation')
      },
    },
    {
      name: '4 aged stops past releaseAfterSessions',
      expected: false,
      seed: (f, sessions, policy) => {
        for (const [i, sym] of ['2330', '2317', '2454', '2308'].entries()) {
          windowSell(f, sym, '2026-08-01', `${sessions[policy.releaseAfterSessions + i]} 05:00:00`, -800, 'hard_stop')
        }
      },
    },
    {
      name: '3 stops inside release window',
      expected: true,
      seed: (f, sessions) => {
        windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
        windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'structural_stop')
        windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')
      },
    },
    {
      name: 'channel net_pnl losing rotations',
      expected: true,
      policyOverride: { channel: 'net_pnl' },
      seed: (f, sessions) => {
        windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'model_rotation')
        windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'model_rotation')
        windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'model_rotation')
      },
    },
    {
      name: 'partially sold held symbol excluded',
      expected: false,
      seed: (f, sessions) => {
        windowSell(f, '2330', '2026-08-20', `${sessions[3]} 05:00:00`, -500, 'hard_stop')
        windowSell(f, '2317', '2026-08-21', `${sessions[2]} 05:00:00`, -600, 'hard_stop')
        windowSell(f, '2454', '2026-08-22', `${sessions[1]} 05:00:00`, -700, 'hard_stop')
        f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,shares,avg_cost,entry_date)
          VALUES(1,'2454',100,100,'2026-08-22')`).run()
      },
    },
  ]
  for (const tc of cases) {
    const f = l4NativeFixture()
    try {
      const policy: P5LossGuardPolicy = { ...structuredClone(R33_LOSS_GUARD), ...(tc.policyOverride ?? {}) }
      const circuit = { ...f.cfg.circuit, lossGuard: policy }
      const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
      const window = { policy, sessions }
      tc.seed(f, sessions, policy)
      const preview = await previewP5Recovery(f.env.PAPER_DB, 1, circuit, window)
      const check = await withPaperExecutionScope(f.ports, () => checkP5Losses(f.env.PAPER_DB, deps, window, null))
      assert.equal(preview.p5_triggered, tc.expected, tc.name)
      assert.equal(preview.p5_triggered, check.result !== null, tc.name)
    } finally { f.close() }
  }
})

// A3.1(f): unknown key in positionScales still throws circuit_position_scales_invalid.
test('A3.1(f): unknown key in circuit.positionScales is rejected', () => {
  assert.throws(
    () => circuitPositionScales({ positionScales: { ...THREE_KEY_SCALES, extra: 0.5 } }),
    /circuit_position_scales_invalid/,
  )
  assert.throws(
    () => circuitPositionScales({ positionScales: { ...FOUR_KEY_SCALES, extra: 0.5 } }),
    /circuit_position_scales_invalid/,
  )
})
