import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { hmmLineage } from './hmmLifecycle'
import { captureL4AccountContext } from './l4AccountContext'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { P7_ARTIFACT_A, seedP7Streak } from './p7R33Fixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import { invalidateConfigCache } from './tradingConfig'

const V1 = { exposure_cap: 1.0, name_cap: 1.0, min_weight: 0.03, max_positions: 5 }
const L3_IDENTITY = {
  artifact_id: 'l3-fixture',
  cohort_id: 'cohort-fixture',
  payload_checksum: 'a'.repeat(64),
  base_artifact_set_checksum: 'b'.repeat(64),
}
const ALLOCATOR_SCRIPT = fileURLToPath(new URL('../../../ml-controller/tests/l4_native_chain_allocator.py', import.meta.url))
const P = RISK_CONFIG_FIXTURE.portfolio
const NEEDS_PY = process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs an interpreter with ml-controller deps'

function seedRisk(
  f: ReturnType<typeof l4NativeFixture>,
  level: 'green' | 'orange' | 'red' | 'black' = 'green',
  score = 10,
  advanceRatio = 0.6,
) {
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: '2026-09-11T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  f.sqls.core.exec(`INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,${score},'${level}'),('2026-09-10',30000,${score},'${level}')`)
  f.sqls.market.exec(`INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',${advanceRatio},60)`)
  f.sqls.market.exec(`INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',${score},'${level}','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')`)
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' })))
  f.seedRiskQuality('2026-09-11', score)
  const s = JSON.parse(f.kvs.get('market_regime_state')!)
  s.regime_evidence.hmm_provenance = fixtureProvenance('2026-09-11', fixtureQuality('2026-09-11', score).checksum)
  f.kvs.set('market_regime_state', JSON.stringify(s))
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  invalidateConfigCache()
}

function seedHolding(f: ReturnType<typeof l4NativeFixture>, symbol: string, shares: number, price: number, stockId = 1) {
  f.sqls.core.exec(`INSERT OR REPLACE INTO stocks(id,symbol,name,market) VALUES(${stockId},'${symbol}','fixture','TWSE')`)
  f.sqls.market.exec(`INSERT OR REPLACE INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(${stockId},'2026-09-11',${price},${price * 1.02},${price * 0.98},${price},${price},1000000)`)
  f.sqls.paper.exec(`INSERT OR REPLACE INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES(1,'${symbol}','fixture',${shares},${price},'2026-09-10',${price})`)
}

function runRealAllocator(f: ReturnType<typeof l4NativeFixture>, account: any) {
  assert.ok(process.env.NAV_TEST_PYTHON, 'NAV_TEST_PYTHON must be set')
  const r = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', ALLOCATOR_SCRIPT], {
    input: JSON.stringify({
      account,
      identity: L3_IDENTITY,
      hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)),
      model_family: 'anchor',
      reward_ledger: [],
      constraints: { ...V1, buy_cost: 0.001425, sell_cost: 0.004425 },
    }),
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
  })
  assert.equal(r.status, 0, r.stderr)
  const line = r.stdout.split('\n').find((l) => l.startsWith('{"policy"'))
  assert.ok(line, `allocator output missing JSON line: ${r.stdout}`)
  return JSON.parse(line).envelope.plan
}

test('Card #600: market domain read failure (DROP market_breadth) with holdings -> hold-only context and real allocator keeps holding weight', { skip: NEEDS_PY }, async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f, 'green', 10)
    seedHolding(f, '2330', 2000, 20) // market_value=40,000; cash=1,000,000 -> nav=1,040,000 (~3.85% < maxSingleNamePct 8%)
    f.sqls.market.exec('DROP TABLE market_breadth')
    f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
    const expectedHeldExposure = 40_000 / 1_040_000
    assert.equal(account.risk_limits.buys_halted, true)
    assert.ok(Math.abs(account.risk_limits.exposure_cap - expectedHeldExposure) < 1e-12,
      `expected exposure_cap=${expectedHeldExposure}, got ${account.risk_limits.exposure_cap}`)
    assert.equal(account.risk_limits.name_cap, RISK_CONFIG_FIXTURE.position.maxSingleNamePct)

    const plan = runRealAllocator(f, account)
    const target = plan.targets['2330']
    assert.ok(target, 'held symbol 2330 must remain in plan targets')
    assert.ok(Math.abs(target.weight - target.current_weight) < 1e-9,
      `held symbol must stay at current weight: target=${target.weight} current=${target.current_weight}`)
    for (const [sym, w] of Object.entries(plan.weights as Record<string, number>)) {
      if (sym !== '2330') assert.ok(w <= 1e-9, `must not buy new name ${sym}: ${w}`)
    }
  } finally {
    f.close()
  }
})

test('Card #600: market domain read failure with holding weight > maxSingleNamePct raises name_cap to maxHeldWeight', { skip: NEEDS_PY }, async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f, 'green', 10)
    seedHolding(f, '2330', 27000, 20) // market_value=540,000; cash=1,000,000 -> nav=1,540,000 (weight~0.3506 > maxSingleNamePct 0.25)
    f.sqls.market.exec('DROP TABLE market_breadth')
    f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
    const expectedWeight = 540_000 / 1_540_000
    assert.ok(expectedWeight > RISK_CONFIG_FIXTURE.position.maxSingleNamePct)
    assert.equal(account.risk_limits.buys_halted, true)
    assert.ok(Math.abs(account.risk_limits.exposure_cap - expectedWeight) < 1e-12, String(account.risk_limits.exposure_cap))
    assert.ok(Math.abs(account.risk_limits.name_cap - expectedWeight) < 1e-12, String(account.risk_limits.name_cap))

    const plan = runRealAllocator(f, account)
    const target = plan.targets['2330']
    assert.ok(Math.abs(target.weight - target.current_weight) < 1e-9,
      `overweight held symbol must stay at current weight under unknown E: target=${target.weight} current=${target.current_weight}`)
  } finally {
    f.close()
  }
})

test('Card #600: trading:risk_config KV get throw (FAIL_CLOSED_RISK_CONFIG) does not crush holdings name_cap to 0', { skip: NEEDS_PY }, async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f, 'green', 10)
    seedHolding(f, '2330', 2000, 20) // market_value=40,000; nav=1,040,000 (weight=40000/1040000)
    f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

    const origGet = f.env.KV.get
    f.env.KV.get = async (key: string, type?: any) => {
      if (key === 'trading:risk_config') throw new Error('KV_UNAVAILABLE: trading:risk_config')
      return origGet(key, type)
    }

    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
    const expectedHeldWeight = 40_000 / 1_040_000
    assert.equal(account.risk_limits.buys_halted, true)
    assert.ok(Math.abs(account.risk_limits.exposure_cap - expectedHeldWeight) < 1e-12,
      `expected exposure_cap=${expectedHeldWeight}, got ${account.risk_limits.exposure_cap}`)
    assert.ok(Math.abs(account.risk_limits.name_cap - expectedHeldWeight) < 1e-12,
      `FAIL_CLOSED_RISK_CONFIG must not crush name_cap to 0: got ${account.risk_limits.name_cap}`)
    // FAIL_CLOSED_RISK_CONFIG also sets minCorrelationOverlap=0; verify real allocator rejects it fail-closed (never liquidates),
    // and with a valid min_correlation_overlap (e.g. partial config outage), real allocator holds 2330 at current_weight.
    assert.equal(account.risk_limits.min_correlation_overlap, 0)
    const rawRun = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', ALLOCATOR_SCRIPT], {
      input: JSON.stringify({
        account,
        identity: L3_IDENTITY,
        hmm_lineage: hmmLineage(JSON.parse(f.kvs.get('market_regime_state')!)),
        model_family: 'anchor',
        reward_ledger: [],
        constraints: { ...V1, buy_cost: 0.001425, sell_cost: 0.004425 },
      }),
      encoding: 'utf8',
      maxBuffer: 16 * 1024 * 1024,
    })
    assert.notEqual(rawRun.status, 0)
    assert.match(rawRun.stderr, /l4_position_correlation_invalid/)

    const plan = runRealAllocator(f, {
      ...account,
      risk_limits: { ...account.risk_limits, min_correlation_overlap: RISK_CONFIG_FIXTURE.position.minCorrelationOverlap },
    })
    const target = plan.targets['2330']
    assert.ok(Math.abs(target.weight - target.current_weight) < 1e-9,
      `held symbol must not be liquidated on risk_config outage: target=${target.weight} current=${target.current_weight}`)
  } finally {
    f.close()
  }
})

test('Card #600: zero holdings under market read failure -> exposure_cap=0, name_cap=maxSingleNamePct, buys_halted=true, empty plan', { skip: NEEDS_PY }, async () => {
  const f = l4NativeFixture()
  try {
    seedRisk(f, 'green', 10)
    f.sqls.market.exec('DROP TABLE market_breadth')
    f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
    assert.equal(account.risk_limits.buys_halted, true)
    assert.equal(account.risk_limits.exposure_cap, 0)
    assert.equal(account.risk_limits.name_cap, RISK_CONFIG_FIXTURE.position.maxSingleNamePct)

    const plan = runRealAllocator(f, account)
    for (const [sym, w] of Object.entries(plan.weights as Record<string, number>)) {
      assert.ok(w <= 1e-9, `zero-holdings unknown-E plan must be empty, got ${sym}=${w}`)
    }
  } finally {
    f.close()
  }
})

test('Card #600 controls: black light (E=0) still liquidates, P1 halt still scales down, #555 known-E fail-closed unchanged', { skip: NEEDS_PY }, async () => {
  // 1) Black light (E=0) with holding -> exposure_cap=0, name_cap=0 -> real allocator liquidates
  {
    const f = l4NativeFixture()
    try {
      seedRisk(f, 'black', 90)
      seedHolding(f, '2330', 2000, 20)
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      assert.equal(account.risk_limits.buys_halted, true)
      assert.equal(account.risk_limits.exposure_cap, 0)
      assert.equal(account.risk_limits.name_cap, 0)

      const plan = runRealAllocator(f, account)
      assert.ok((plan.targets['2330']?.weight ?? 0) <= 1e-9, 'black light E=0 must still liquidate')
    } finally {
      f.close()
    }
  }

  // 2) Black breadth during trading:risk_config KV outage -> E=0 still liquidates
  {
    const f = l4NativeFixture()
    try {
      seedRisk(f, 'green', 10, 0.05) // advance_ratio=0.05 -> black breadth (targetExposureCap=0)
      seedHolding(f, '2330', 2000, 20)
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')
      const origGet = f.env.KV.get
      f.env.KV.get = async (key: string, type?: any) => {
        if (key === 'trading:risk_config') throw new Error('KV_UNAVAILABLE')
        return origGet(key, type)
      }

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      assert.equal(account.risk_limits.buys_halted, true)
      assert.equal(account.risk_limits.exposure_cap, 0)
      assert.equal(account.risk_limits.name_cap, 0)
    } finally {
      f.close()
    }
  }

  // 3) P1 drawdown halt -> exposure_cap = green * mddMultFloor (scales down, NOT hold-only)
  {
    const f = l4NativeFixture()
    try {
      seedRisk(f, 'green', 10)
      seedHolding(f, '2330', 50000, 20) // market_value=1,000,000; cash=1,000,000 -> nav=2,000,000 (50% > 24% P1 floor)
      for (const [date, nav] of [['2026-09-09', 1e6], ['2026-09-10', 1e6], ['2026-09-11', 800_000]] as const) {
        f.sqls.paper.prepare('INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)').run(date, nav, nav)
      }
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      const expectedE = P.greenTargetExposure * f.cfg.circuit.mddMultFloor
      assert.equal(account.risk_limits.buys_halted, true)
      assert.ok(Math.abs(account.risk_limits.exposure_cap - expectedE) < 1e-12,
        `P1 halt must scale down to ${expectedE}, got ${account.risk_limits.exposure_cap}`)
    } finally {
      f.close()
    }
  }

  // 4) #555 known-E fail-closed halt (P7 DROP predictions on red day E=0.20) unchanged
  {
    const f = l4NativeFixture()
    try {
      seedRisk(f, 'red', 70)
      f.sqls.learning.prepare("INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,'cohort','checksum','base')").run(P7_ARTIFACT_A)
      seedP7Streak(f.sqls.learning)
      f.sqls.market.exec('DROP TABLE screener_momentum_snapshots') // #541: the account read skips P7; P6 fails closed
      seedHolding(f, '2330', 2000, 20)
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      assert.equal(account.risk_limits.buys_halted, true)
      assert.equal(account.risk_limits.exposure_cap, P.redTargetExposure)
      const single = RISK_CONFIG_FIXTURE.position.maxSingleNamePct
      const expectedNameCap = Math.min(single, single / P.greenTargetExposure * P.redTargetExposure)
      assert.ok(Math.abs(account.risk_limits.name_cap - expectedNameCap) < 1e-12, String(account.risk_limits.name_cap))
    } finally {
      f.close()
    }
  }
})

test('Card #600 r2 (Wei 12/11 AQ): unknown E + P1 drawdown halt/scale same day applies P1 scale reduce-only and keeps buys_halted=true', { skip: NEEDS_PY }, async () => {
  // 1) Unknown E (DROP market_breadth) + P1 drawdown HALT -> exposure_cap = heldExposure * mddMultFloor, real allocator reduces exposure
  {
    const f = l4NativeFixture()
    try {
      seedRisk(f, 'green', 10)
      seedHolding(f, '2330', 50000, 20) // market_value=1,000,000; cash=1,000,000 -> nav=2,000,000 (heldExposure=0.50)
      for (const [date, nav] of [['2026-09-09', 1e6], ['2026-09-10', 1e6], ['2026-09-11', 800_000]] as const) {
        f.sqls.paper.prepare('INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)').run(date, nav, nav)
      }
      f.sqls.market.exec('DROP TABLE market_breadth')
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      const heldExposure = 1_000_000 / 2_000_000
      const expectedCap = heldExposure * f.cfg.circuit.mddMultFloor
      assert.equal(account.risk_limits.buys_halted, true)
      assert.ok(Math.abs(account.risk_limits.exposure_cap - expectedCap) < 1e-12,
        `unknown E + P1 halt must cap at heldExposure*mddMultFloor=${expectedCap}, got ${account.risk_limits.exposure_cap}`)
      assert.ok(Math.abs(account.risk_limits.name_cap - Math.max(heldExposure, RISK_CONFIG_FIXTURE.position.maxSingleNamePct)) < 1e-12)

      const plan = runRealAllocator(f, account)
      const targetW = plan.targets['2330']?.weight ?? 0
      assert.ok(targetW <= expectedCap + 1e-9, `real allocator must reduce 2330 to <= ${expectedCap}, got ${targetW}`)
      assert.ok(targetW < heldExposure - 1e-6, `real allocator must actually trim 2330 below ${heldExposure}, got ${targetW}`)
      for (const [sym, w] of Object.entries(plan.weights as Record<string, number>)) {
        if (sym !== '2330') assert.ok(w <= 1e-9, `must not buy new name ${sym}: ${w}`)
      }
    } finally {
      f.close()
    }
  }

  // 2) Unknown E (DROP market_breadth) + P1 drawdown SCALE (between drawdownScaleStart and drawdownHalt)
  {
    const f = l4NativeFixture()
    try {
      seedRisk(f, 'green', 10)
      seedHolding(f, '2330', 50000, 20) // heldExposure=0.50
      const cc = f.cfg.circuit
      const halt = RISK_CONFIG_FIXTURE.portfolio.drawdownHalt! // #589: risk_config owns drawdownHalt
      const midDd = (cc.drawdownScaleStart + halt) / 2
      const expectedScale = Math.max(cc.mddMultFloor, (halt - midDd) / (halt - cc.drawdownScaleStart))
      assert.ok(expectedScale > cc.mddMultFloor && expectedScale < 1, `expected intermediate P1 scale, got ${expectedScale}`)
      for (const [date, nav] of [['2026-09-09', 1e6], ['2026-09-10', 1e6], ['2026-09-11', Math.round(1e6 * (1 - midDd))]] as const) {
        f.sqls.paper.prepare('INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)').run(date, nav, nav)
      }
      f.sqls.market.exec('DROP TABLE market_breadth')
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      const heldExposure = 1_000_000 / 2_000_000
      const expectedCap = heldExposure * expectedScale
      assert.equal(account.risk_limits.buys_halted, true)
      assert.ok(Math.abs(account.risk_limits.exposure_cap - expectedCap) < 1e-12,
        `unknown E + P1 scale must cap at heldExposure*p1Scale=${expectedCap}, got ${account.risk_limits.exposure_cap}`)

      const plan = runRealAllocator(f, account)
      const targetW = plan.targets['2330']?.weight ?? 0
      assert.ok(targetW <= expectedCap + 1e-9, `real allocator must reduce 2330 to <= ${expectedCap}, got ${targetW}`)
      assert.ok(targetW < heldExposure - 1e-6, `real allocator must actually trim 2330 below ${heldExposure}, got ${targetW}`)
      for (const [sym, w] of Object.entries(plan.weights as Record<string, number>)) {
        if (sym !== '2330') assert.ok(w <= 1e-9, `must not buy new name ${sym}: ${w}`)
      }
    } finally {
      f.close()
    }
  }
})

test('Card #600 r2 (CR S1): trading:risk_config KV outage with known E caps exposure_cap at min(heldExposure, E) and keeps buys_halted=true', async () => {
  const cases = [
    { label: 'orange E=0.45 < held=0.60', level: 'orange' as const, score: 55, shares: 75000, expectedCap: 0.45 },
    { label: 'red E=0.20 < held=0.3506', level: 'red' as const, score: 70, shares: 27000, expectedCap: 0.20 },
    { label: 'green E=0.95 > held=0.60', level: 'green' as const, score: 10, shares: 75000, expectedCap: 0.60 },
  ]
  for (const c of cases) {
    const f = l4NativeFixture()
    try {
      seedRisk(f, c.level, c.score)
      seedHolding(f, '2330', c.shares, 20)
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')
      const origGet = f.env.KV.get
      f.env.KV.get = async (key: string, type?: any) => {
        if (key === 'trading:risk_config') throw new Error('KV_UNAVAILABLE: trading:risk_config')
        return origGet(key, type)
      }

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      const heldValue = c.shares * 20
      const heldExposure = heldValue / (1_000_000 + heldValue)
      assert.equal(account.risk_limits.buys_halted, true, c.label)
      assert.ok(Math.abs(account.risk_limits.exposure_cap - c.expectedCap) < 1e-12,
        `${c.label}: expected exposure_cap=${c.expectedCap}, got ${account.risk_limits.exposure_cap}`)
      assert.ok(Math.abs(account.risk_limits.name_cap - heldExposure) < 1e-12,
        `${c.label}: expected name_cap=${heldExposure}, got ${account.risk_limits.name_cap}`)
    } finally {
      f.close()
    }
  }
})

test('Card #600 r3 (Wei 12/11 AQ F2): 12/10 prod small holdings under unknown E + P1 floor are never stricter than red+P1 and keep >=1 holding (>=30k)', { skip: NEEDS_PY }, async () => {
  // 1) 12/10 prod holdings: 2412 (35,280) + 9925 (39,700), NAV = 946,458 (heldExposure = 74,980 / 946,458 = 0.07922)
  //    Unknown E (DROP market_breadth) + P1 floor (mddMultFloor=0.20) -> redWithP1 = 0.20 * 0.20 = 0.04 (37,858 >= 30k)
  //    Without F2: exposure_cap = 0.07922 * 0.20 = 0.01584 (14,996 < 30k) -> liquidates BOTH holdings to 0!
  //    With F2: exposure_cap = min(heldExposure, max(heldExposure*p1Scale, redTargetExposure*p1Scale)) = 0.04 -> keeps 1 holding >= 30k.
  {
    const f = l4NativeFixture()
    try {
      seedRisk(f, 'green', 10)
      f.sqls.paper.exec('UPDATE paper_accounts SET cash = 871478 WHERE id = 1')
      seedHolding(f, '2412', 1000, 35.28, 1) // 35,280
      seedHolding(f, '9925', 1000, 39.70, 2) // 39,700 -> total held = 74,980, NAV = 946,458
      for (const [date, nav] of [['2026-09-09', 1e6], ['2026-09-10', 1e6], ['2026-09-11', 800_000]] as const) {
        f.sqls.paper.prepare('INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)').run(date, nav, nav)
      }
      f.sqls.market.exec('DROP TABLE market_breadth')
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      const nav = 946_458
      const heldExposure = 74_980 / nav
      const p1Floor = f.cfg.circuit.mddMultFloor
      const expectedRedWithP1 = P.redTargetExposure * p1Floor
      assert.ok(heldExposure * p1Floor * nav < account.risk_limits.min_trade_value, 'precondition: raw held*p1Floor would be < 30k')
      assert.ok(expectedRedWithP1 * nav >= account.risk_limits.min_trade_value, 'precondition: red*p1Floor covers >= 1 30k holding')
      assert.equal(account.risk_limits.buys_halted, true)
      assert.ok(Math.abs(account.risk_limits.exposure_cap - expectedRedWithP1) < 1e-12,
        `F2: unknown E + P1 floor must not be stricter than red+P1 (${expectedRedWithP1}), got ${account.risk_limits.exposure_cap}`)

      // Run unmodified real Python allocator (services.l4_portfolio.allocate) on both held names + 1 candidate.
      assert.ok(process.env.NAV_TEST_PYTHON, 'NAV_TEST_PYTHON must be set')
      const py = `
import json, sys
from services.l4_portfolio import allocate
inp = json.load(sys.stdin)
res = allocate(
    symbols=inp['symbols'],
    expected_gross=inp['expected_gross'],
    covariance=inp['covariance'],
    current_weights=inp['current_weights'],
    exposure_cap=inp['exposure_cap'],
    name_cap=inp['name_cap'],
    min_weight=inp['min_weight'],
    max_positions=inp['max_positions'],
    buy_cost=0.001425,
    sell_cost=0.004425,
    forbidden_buys=inp['forbidden_buys'],
)
print(json.dumps(res['weights']))
`
      const symbols = ['2412', '9925', '2330']
      const curW = [35_280 / nav, 39_700 / nav, 0]
      const mlControllerDir = fileURLToPath(new URL('../../../ml-controller', import.meta.url))
      const r = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', '-c', py], {
        input: JSON.stringify({
          symbols,
          expected_gross: [0.02, 0.022, 0.05],
          covariance: [
            [0.0004, 0.0001, 0.0001],
            [0.0001, 0.0004, 0.0001],
            [0.0001, 0.0001, 0.0004],
          ],
          current_weights: curW,
          exposure_cap: account.risk_limits.exposure_cap,
          name_cap: account.risk_limits.name_cap,
          min_weight: account.risk_limits.min_trade_value / nav,
          max_positions: account.risk_limits.max_positions,
          // buys_halted=true forbids buying any symbol (l4_distribution_runtime.py:324-325)
          forbidden_buys: symbols,
        }),
        env: {
          ...process.env,
          PYTHONPATH: [mlControllerDir, process.env.PYTHONPATH].filter(Boolean).join(path.delimiter),
        },
        encoding: 'utf8',
        maxBuffer: 8 * 1024 * 1024,
      })
      assert.equal(r.status, 0, r.stderr)
      const weights = JSON.parse(r.stdout.trim()) as Record<string, number>
      const kept = ['2412', '9925'].filter((sym) => (weights[sym] ?? 0) * nav >= account.risk_limits.min_trade_value - 1e-6)
      assert.ok(kept.length >= 1, `F2: must keep >= 1 holding (>=30k), got weights=${JSON.stringify(weights)}`)
      const totalW = Object.values(weights).reduce((a, b) => a + b, 0)
      assert.ok(totalW <= expectedRedWithP1 + 1e-9, `total weight ${totalW} must be <= ${expectedRedWithP1}`)
      assert.ok((weights['2330'] ?? 0) <= 1e-9, `must not buy new candidate 2330: ${weights['2330']}`)
      assert.ok((weights['2412'] ?? 0) <= curW[0] + 1e-9, 'must not add to 2412')
      assert.ok((weights['9925'] ?? 0) <= curW[1] + 1e-9, 'must not add to 9925')
    } finally {
      f.close()
    }
  }

  // 2) Reduce-only guard: when heldExposure (0.035) < redWithP1 (0.04), exposure_cap stays at heldExposure (never adds exposure)
  {
    const f = l4NativeFixture()
    try {
      seedRisk(f, 'green', 10)
      f.sqls.paper.exec('UPDATE paper_accounts SET cash = 913332 WHERE id = 1')
      seedHolding(f, '2412', 1000, 33.126, 1) // 33,126 / 946,458 = 0.035 < 0.04
      for (const [date, nav] of [['2026-09-09', 1e6], ['2026-09-10', 1e6], ['2026-09-11', 800_000]] as const) {
        f.sqls.paper.prepare('INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)').run(date, nav, nav)
      }
      f.sqls.market.exec('DROP TABLE market_breadth')
      f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')

      const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result as any
      const expectedHeld = 33_126 / 946_458
      assert.equal(account.risk_limits.buys_halted, true)
      assert.ok(Math.abs(account.risk_limits.exposure_cap - expectedHeld) < 1e-12,
        `reduce-only: when heldExposure=${expectedHeld} < redWithP1, exposure_cap must stay at heldExposure, got ${account.risk_limits.exposure_cap}`)
    } finally {
      f.close()
    }
  }
})
