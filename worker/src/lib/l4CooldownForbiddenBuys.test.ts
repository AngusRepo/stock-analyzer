// Card #601: cooldown merged into L4 allocator forbidden_buys + ModelRebalance & EhatDecay exit categories.
import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import { spawnSync } from 'node:child_process'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  COOLDOWN_DAYS,
  classifyExitReason,
  isOnCooldown,
  listActiveCooldownSymbols,
  onPostExit,
  setCooldown,
} from './postExit'
import { captureL4AccountContext } from './l4AccountContext'
import { withPaperExecutionScope } from './paperExecutionScope'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import {
  DEFAULT_COOLDOWN_DAYS,
  DEFAULT_TRADING_CONFIG,
  buildChampionTradingConfig,
  resolveCooldownDays,
  validateTradingConfig,
} from './tradingConfig'
import { buildMarketRegimeState } from './marketRegimeState'

const NEEDS_PY = process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs an interpreter with ml-controller deps'
const ML_CONTROLLER_DIR = fileURLToPath(new URL('../../../ml-controller', import.meta.url))

function seedHealthyMarket(f: ReturnType<typeof l4NativeFixture>, signalDate = '2026-09-11') {
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green')").run(signalDate)
  f.sqls.market.prepare('INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,.6,60)').run(signalDate)
  f.sqls.market.prepare("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)")
    .run(signalDate, signalDate + 'T14:00:00Z')
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: signalDate, computedAt: signalDate + 'T14:00:00Z' })))
  f.seedRiskQuality(signalDate, 10)
}

function runRealAllocator(input: {
  symbols: string[]
  expectedReturns: number[]
  currentWeights: number[]
  exposureCap: number
  nameCap: number
  minWeight?: number
  forbiddenBuys: string[]
}): { weights: Record<string, number>; cash_weight: number } {
  const pyCode = `
import json, sys
import numpy as np
from services.l4_portfolio import allocate

inp = json.loads(sys.stdin.read())
syms = inp['symbols']
n = len(syms)
cov = np.eye(n) * 0.0004
res = allocate(
    symbols=syms,
    expected_gross=inp['expectedReturns'],
    covariance=cov,
    current_weights=inp['currentWeights'],
    exposure_cap=inp['exposureCap'],
    name_cap=inp['nameCap'],
    min_weight=inp.get('minWeight', 0.03),
    max_positions=5,
    capital_available=1.0,
    risk_aversion=2.0,
    buy_cost=0.001425,
    sell_cost=0.004425,
    locked_symbols=[],
    forbidden_buys=[s for s in inp['forbiddenBuys'] if s in syms],
)
print(json.dumps({'weights': res['weights'], 'cash_weight': res['cash_weight']}))
`
  const out = spawnSync(process.env.NAV_TEST_PYTHON!, ['-B', '-c', pyCode], {
    input: JSON.stringify(input),
    encoding: 'utf8',
    env: {
      ...process.env,
      PYTHONPATH: [ML_CONTROLLER_DIR, process.env.PYTHONPATH].filter(Boolean).join(path.delimiter),
    },
  })
  assert.equal(out.status, 0, `allocator python failed: ${out.stderr}`)
  return JSON.parse(out.stdout.trim())
}

// ─── Test 1 (Pure TS): Exit classification for ModelRebalance, EhatDecay & legacy categories ─────────────────────
test('Card #601: classifyExitReason separates ModelRebalance & EhatDecay while preserving all legacy stop categories', () => {
  // New categories
  assert.equal(classifyExitReason('[L4Target] plan=abc123;target=0'), 'ModelRebalance')
  assert.equal(classifyExitReason('L4 rotation exit'), 'ModelRebalance')
  assert.equal(classifyExitReason('l4_rotation_sell'), 'ModelRebalance')
  assert.equal(classifyExitReason('intraday_l4_rebalance'), 'ModelRebalance')
  assert.equal(classifyExitReason('REBALANCE'), 'ModelRebalance')
  assert.equal(classifyExitReason('[L4Target] partial reduce'), 'ModelRebalance')
  assert.equal(classifyExitReason('swing_ehat_decay'), 'EhatDecay')
  assert.equal(classifyExitReason('ehat_decay'), 'EhatDecay')

  // Legacy categories unchanged
  assert.equal(classifyExitReason('swing_hard_stop_8'), 'HardStop')
  assert.equal(classifyExitReason('HardStop -8%'), 'HardStop')
  assert.equal(classifyExitReason('硬停損'), 'HardStop')
  assert.equal(classifyExitReason('InitStop'), 'InitStop')
  assert.equal(classifyExitReason('ATR 初始停損'), 'InitStop')
  assert.equal(classifyExitReason('TrailStop'), 'TrailStop')
  assert.equal(classifyExitReason('ML_SELL'), 'ML_SELL')
  assert.equal(classifyExitReason('TP1'), 'TP1')
  assert.equal(classifyExitReason('TP2'), 'TP2')
  assert.equal(classifyExitReason('TimeStop'), 'TimeStop')
  assert.equal(classifyExitReason('something_else_unmatched'), 'Unknown')
})

// ─── Test 2 (Pure TS): KV single owner trading:config.position.cooldownDays ──────────────────────────────────────
test('Card #601: position.cooldownDays KV single owner falls back to legacy table when unset, defaults new categories to 0, and validates bounds', async () => {
  // Omitted from DEFAULT_TRADING_CONFIG so Paper grant identity stays unchanged when KV omits the field.
  assert.ok(!('cooldownDays' in DEFAULT_TRADING_CONFIG.position))
  assert.ok(!('cooldownDays' in buildChampionTradingConfig({}).position))

  // Unset KV field uses exact legacy table + new categories 0.
  assert.deepEqual(resolveCooldownDays(DEFAULT_TRADING_CONFIG), {
    HardStop: 5,
    InitStop: 3,
    TrailStop: 1,
    ML_SELL: 2,
    TP1: 0,
    TP2: 0,
    TimeStop: 1,
    ModelRebalance: 0,
    EhatDecay: 0,
    Unknown: 1,
  })
  assert.deepEqual(COOLDOWN_DAYS, DEFAULT_COOLDOWN_DAYS)

  // Partial override merges cleanly on top of defaults.
  const partialCfg = buildChampionTradingConfig({ position: { cooldownDays: { ModelRebalance: 2, HardStop: 7 } } } as any)
  assert.equal(validateTradingConfig(partialCfg).filter(e => e.includes('cooldownDays')).length, 0)
  const resolved = resolveCooldownDays(partialCfg)
  assert.equal(resolved.ModelRebalance, 2)
  assert.equal(resolved.HardStop, 7)
  assert.equal(resolved.InitStop, 3)
  assert.equal(resolved.EhatDecay, 0)

  // setCooldown honors KV override when provided.
  const f = l4NativeFixture()
  try {
    const daysDefault = await withPaperExecutionScope(f.ports, () => setCooldown(f.env.KV, '2412', 'ModelRebalance'))
    assert.equal(daysDefault.result, 0)
    assert.equal((await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2412'))).result, false)

    const daysOverride = await withPaperExecutionScope(f.ports, () =>
      setCooldown(f.env.KV, '2412', 'ModelRebalance', { ModelRebalance: 2 }),
    )
    assert.equal(daysOverride.result, 2)
    assert.equal((await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2412'))).result, true)
  } finally { f.close() }

  // Invalid KV values fail validateTradingConfig and throw fail-closed in resolveCooldownDays.
  for (const bad of [{ HardStop: -1 }, { HardStop: 31 }, { HardStop: 1.5 }, { HardStop: '5' }, { BogusCategory: 1 }, [], 'invalid']) {
    const badCfg = buildChampionTradingConfig({ position: { cooldownDays: bad } } as any)
    assert.ok(validateTradingConfig(badCfg).some(e => e.includes('position.cooldownDays')), `expected validation error for ${JSON.stringify(bad)}`)
    assert.throws(() => resolveCooldownDays(badCfg), /position_cooldown_days_invalid/)
  }
})

// ─── Test 3 (Pure TS): onPostExit -> KV -> listActiveCooldownSymbols -> captureL4AccountContext.forbidden_buys ───
test('Card #601: L4 rebalance / ehat_decay set 0 cooldown while HardStop populates captureL4AccountContext.forbidden_buys (pagination + expiry + COOLDOWN_REJECT kept)', async () => {
  const f = l4NativeFixture()
  try {
    seedHealthyMarket(f)
    // 1) ModelRebalance and EhatDecay via onPostExit -> 0d cooldown, NOT in forbidden_buys.
    const rebOut = (await withPaperExecutionScope(f.ports, () => onPostExit(
      { env: f.env, today: '2026-09-14', soldSymbol: '2412', exitReason: '[L4Target] plan=p1;target=0', exitAction: 'full_sell', accountId: 1 },
      { enableRerank: false, maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays },
    ))).result
    assert.equal(rebOut.category, 'ModelRebalance')
    assert.equal(rebOut.cooldown_days, 0)
    assert.equal((await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2412'))).result, false)

    const decayOut = (await withPaperExecutionScope(f.ports, () => onPostExit(
      { env: f.env, today: '2026-09-14', soldSymbol: '2543', exitReason: 'swing_ehat_decay', exitAction: 'full_sell', accountId: 1 },
      { enableRerank: false, maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays },
    ))).result
    assert.equal(decayOut.category, 'EhatDecay')
    assert.equal(decayOut.cooldown_days, 0)
    assert.equal((await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2543'))).result, false)

    // 2) HardStop via onPostExit -> 5d cooldown, IS in captureL4AccountContext.forbidden_buys.
    const stopOut = (await withPaperExecutionScope(f.ports, () => onPostExit(
      { env: f.env, today: '2026-09-14', soldSymbol: '2330', exitReason: 'swing_hard_stop_8', exitAction: 'full_sell', accountId: 1 },
      { enableRerank: false, maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays },
    ))).result
    assert.equal(stopOut.category, 'HardStop')
    assert.equal(stopOut.cooldown_days, 5)
    assert.equal((await withPaperExecutionScope(f.ports, () => isOnCooldown(f.env.KV, '2330'))).result, true)

    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.ok(account.forbidden_buys.includes('2330'), `expected 2330 in forbidden_buys: ${JSON.stringify(account.forbidden_buys)}`)
    assert.ok(!account.forbidden_buys.includes('2412'))
    assert.ok(!account.forbidden_buys.includes('2543'))

    // 3) Pagination & expiration filtering on listActiveCooldownSymbols.
    const nowSec = Math.floor(f.ports.nowMs / 1000)
    const pagedKv: any = {
      list: async (opts: { prefix?: string; cursor?: string }) => {
        assert.equal(opts.prefix, 'paper:cooldown:')
        if (!opts.cursor) {
          return {
            keys: [
              { name: 'paper:cooldown:2330', expiration: nowSec + 3600 },
              { name: 'paper:cooldown:9999', expiration: nowSec - 10 }, // already expired -> excluded
            ],
            list_complete: false,
            cursor: 'page-2',
          }
        }
        return {
          keys: [{ name: 'paper:cooldown:2317' }], // no expiration metadata -> active
          list_complete: true,
        }
      },
    }
    const listed = (await withPaperExecutionScope(f.ports, () => listActiveCooldownSymbols(pagedKv))).result
    assert.deepEqual(listed, ['2317', '2330'])

    // 4) Morning COOLDOWN_REJECT remains intact as 2nd line of defense, and paperExitTasks passes cfg.position.cooldownDays.
    const orchestratorSrc = readFileSync(new URL('./pendingBuyOrchestrator.ts', import.meta.url), 'utf8')
    assert.ok(orchestratorSrc.includes("reason_code: 'COOLDOWN_REJECT'"), 'COOLDOWN_REJECT second line of defense must remain intact')
    const exitTasksSrc = readFileSync(new URL('./paperExitTasks.ts', import.meta.url), 'utf8')
    assert.ok(exitTasksSrc.includes('cooldownDays: cfg.position.cooldownDays'), 'paperExitTasks must forward KV cooldownDays to onPostExit')
  } finally { f.close() }
})

// ─── Test 4 (Pure TS): Fail-soft when KV.list throws or is absent ────────────────────────────────────────────────
test('Card #601: listActiveCooldownSymbols degrades cleanly when KV.list throws or is unavailable', async () => {
  const brokenKv: any = { list: async () => { throw new Error('kv_list_503') } }
  assert.deepEqual(await listActiveCooldownSymbols(brokenKv), [])
  assert.deepEqual(await listActiveCooldownSymbols({ get: async () => null } as any), [])
})

// ─── Test 5 (Real Python allocator): L4 rebalance & ehat_decay sells are NOT blocked next day ───────────────────
test('Card #601: L4 rebalance and ehat_decay sells do not block next-day allocation in real l4_portfolio.allocate', { skip: NEEDS_PY }, async () => {
  const f = l4NativeFixture()
  try {
    seedHealthyMarket(f)
    await withPaperExecutionScope(f.ports, () => onPostExit(
      { env: f.env, today: '2026-09-14', soldSymbol: '2412', exitReason: '[L4Target] plan=p1;target=0', exitAction: 'full_sell', accountId: 1 },
      { enableRerank: false, maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays },
    ))
    await withPaperExecutionScope(f.ports, () => onPostExit(
      { env: f.env, today: '2026-09-14', soldSymbol: '2543', exitReason: 'swing_ehat_decay', exitAction: 'full_sell', accountId: 1 },
      { enableRerank: false, maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays },
    ))
    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.ok(!account.forbidden_buys.includes('2412'))
    assert.ok(!account.forbidden_buys.includes('2543'))

    const alloc = runRealAllocator({
      symbols: ['2412', '2543', '2317'],
      expectedReturns: [0.04, 0.035, 0.015],
      currentWeights: [0, 0, 0],
      exposureCap: 0.45,
      nameCap: 0.20,
      forbiddenBuys: account.forbidden_buys,
    })
    assert.ok(alloc.weights['2412'] >= 0.15, `2412 should receive normal weight, got ${JSON.stringify(alloc)}`)
    assert.ok(alloc.weights['2543'] >= 0.15, `2543 should receive normal weight, got ${JSON.stringify(alloc)}`)
  } finally { f.close() }
})

// ─── Test 6 (Real Python allocator): HardStop sell is excluded before allocation & weight shifts to alternate ───
test('Card #601: HardStop sell enters forbidden_buys before allocation so budget reallocates to other candidates instead of cash', { skip: NEEDS_PY }, async () => {
  const f = l4NativeFixture()
  try {
    seedHealthyMarket(f)
    await withPaperExecutionScope(f.ports, () => onPostExit(
      { env: f.env, today: '2026-09-14', soldSymbol: '2330', exitReason: 'swing_hard_stop_8', exitAction: 'full_sell', accountId: 1 },
      { enableRerank: false, maxPositions: 5, cooldownDays: f.cfg.position.cooldownDays },
    ))
    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.ok(account.forbidden_buys.includes('2330'))

    // Without forbidden_buys, 2330 (highest mu=0.05) takes 0.20 and 2308 (mu=0.02) gets only 0.05 (cap 0.45 with 2317=0.20).
    // With 2330 in forbidden_buys, 2330 gets 0 and 2308 gets the full 0.20 so total invested stays 0.40 (no idle cash leak)!
    const withCooldown = runRealAllocator({
      symbols: ['2330', '2317', '2308'],
      expectedReturns: [0.05, 0.03, 0.025],
      currentWeights: [0, 0, 0],
      exposureCap: 0.40,
      nameCap: 0.20,
      forbiddenBuys: account.forbidden_buys,
    })
    assert.equal(withCooldown.weights['2330'], 0, 'cooled-down 2330 must be excluded at allocation time')
    assert.ok(withCooldown.weights['2317'] >= 0.19, `2317 should be allocated, got ${JSON.stringify(withCooldown)}`)
    assert.ok(withCooldown.weights['2308'] >= 0.19, `2308 should absorb 2330 budget instead of idle cash, got ${JSON.stringify(withCooldown)}`)
    assert.ok(withCooldown.weights['2317'] + withCooldown.weights['2308'] >= 0.39, 'total allocated weight preserved')
  } finally { f.close() }
})

// ─── Test 7 (Real Python allocator): Held position on cooldown is NOT forced sold (forbidden only blocks adds) ──
test('Card #601: a held position on cooldown is blocked from adding but never forced sold', { skip: NEEDS_PY }, async () => {
  const f = l4NativeFixture()
  try {
    seedHealthyMarket(f)
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'2317','honhai','TWSE')")
    f.sqls.market.exec("INSERT INTO stock_prices(stock_id,date,close) VALUES(1,'2026-09-11',100)")
    f.sqls.paper.exec("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES(1,'2317','honhai',1000,100,'2026-09-10',100)")
    // Seed active cooldown on held symbol 2317 (e.g. partial exit or prior cooldown)
    await withPaperExecutionScope(f.ports, () => setCooldown(f.env.KV, '2317', 'HardStop'))

    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, '2026-09-11'))).result
    assert.ok(account.forbidden_buys.includes('2317'))
    const heldWeight = account.holdings[0].market_value / account.nav

    const alloc = runRealAllocator({
      symbols: ['2317', '2308'],
      expectedReturns: [0.06, 0.03], // 2317 has huge mu wanting name_cap=0.25, but forbidden caps it at current heldWeight
      currentWeights: [heldWeight, 0],
      exposureCap: 0.45,
      nameCap: 0.25,
      forbiddenBuys: account.forbidden_buys,
    })
    assert.ok(alloc.weights['2317'] > 0, `held symbol on cooldown must remain held, got ${JSON.stringify(alloc)}`)
    assert.ok(alloc.weights['2317'] <= heldWeight + 1e-6, `forbidden_buys must block adding above current weight (${heldWeight}), got ${alloc.weights['2317']}`)
    assert.ok(alloc.weights['2308'] >= 0.20, 'other candidate still allocated')
  } finally { f.close() }
})
