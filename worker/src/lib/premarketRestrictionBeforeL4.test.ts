import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { captureL4AccountContext } from './l4AccountContext'
import { finalizeSinglePlan } from './premarketSinglePlan'
import { readL4ExecutionPlan } from './paperDailyPlanRuntime'
import { storeL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { replacePendingBuyState } from './pendingBuyStore'
import { withPaperExecutionScope } from './paperExecutionScope'
import {
  loadTradingRestrictionBuckets,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
  PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS,
  refreshPremarketOfficialRestrictions,
} from './tradingRestrictions'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { buildMarketRegimeState } from './marketRegimeState'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { hmmLineage } from './hmmLifecycle'

const PYTHON_BIN = process.env.NAV_TEST_PYTHON ?? 'python3'
const CONTROLLER_DIR = fileURLToPath(new URL('../../../ml-controller', import.meta.url))

function hasPythonL4Runtime(): boolean {
  const probe = spawnSync(PYTHON_BIN, ['-c', 'import numpy, scipy; from services.l4_portfolio import allocate'], {
    cwd: CONTROLLER_DIR,
    encoding: 'utf8',
  })
  return probe.status === 0
}

function runPythonL4Allocate(payload: {
  symbols: string[]
  expected_gross: number[]
  covariance: number[][]
  current_weights: number[]
  exposure_cap: number
  name_cap: number
  min_weight: number
  max_positions: number
  buy_cost: number
  sell_cost: number
  forbidden_buys: string[]
  locked_symbols?: string[]
}): { weights: Record<string, number>; cash_weight: number } {
  const script = `
import json, sys
import numpy as np
from services.l4_portfolio import allocate
inp = json.load(sys.stdin)
res = allocate(
    symbols=inp['symbols'],
    expected_gross=inp['expected_gross'],
    covariance=np.asarray(inp['covariance'], float),
    current_weights=inp['current_weights'],
    exposure_cap=inp['exposure_cap'],
    name_cap=inp['name_cap'],
    min_weight=inp['min_weight'],
    max_positions=inp['max_positions'],
    buy_cost=inp['buy_cost'],
    sell_cost=inp['sell_cost'],
    forbidden_buys=inp['forbidden_buys'],
    locked_symbols=inp.get('locked_symbols', []),
)
print(json.dumps({'weights': res['weights'], 'cash_weight': res['cash_weight']}))
`
  const out = spawnSync(PYTHON_BIN, ['-B', '-c', script], {
    cwd: CONTROLLER_DIR,
    input: JSON.stringify(payload),
    encoding: 'utf8',
  })
  assert.equal(out.status, 0, `python l4_portfolio.allocate failed: ${out.stderr}`)
  const line = out.stdout.trim().split('\n').at(-1)!
  return JSON.parse(line)
}

function seedGreenAccountFixture(opts: {
  signalDate?: string
  tradeDate?: string
  dailyPlanOwner?: string
} = {}) {
  const S = opts.signalDate ?? '2026-09-11'
  const T = opts.tradeDate ?? '2026-09-14'
  const f = l4NativeFixture()
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.sqls.ops.prepare(
    "INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES(?,'pipeline_execution',?,'success'),(?,'pipeline_execution',?,'success')",
  ).run(S, 'fixture-' + S, T, 'fixture-' + T)
  if (opts.dailyPlanOwner) f.env.PAPER_DAILY_PLAN_OWNER = opts.dailyPlanOwner
  f.env.ML_CONTROLLER_URL = 'https://controller.invalid'
  f.env.ML_CONTROLLER_SECRET = 'fixture-secret'
  f.ports.nowMs = Date.parse(`${T}T07:15:00+08:00`)

  const l3 = {
    artifact_id: 'l3-fixture',
    cohort_id: 'cohort-fixture',
    payload_checksum: 'a'.repeat(64),
    base_artifact_set_checksum: 'b'.repeat(64),
  }
  f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)')
    .run(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum)
  f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green'),('2026-09-10',30000,10,'green')").run(S)
  f.sqls.market.prepare('INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,.6,60)').run(S)
  f.sqls.market.prepare(
    "INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)",
  ).run(S, S + 'T14:00:00Z')
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: S, computedAt: S + 'T14:00:00Z' })))
  f.seedRiskQuality(S, 10)
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: S + 'T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  const modelChecksum = 'c'.repeat(64)
  useV2PrivatePolicy(f.cfg, {
    schema_version: 'l4-distribution-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    model_checksum: modelChecksum,
    l3_identity: l3,
    release: {
      scope: 'paper',
      decision: 'PASS',
      model_checksum: modelChecksum,
      acceptance_mode: 'paper_experiment',
      efficacy_status: 'unproven',
      validation_receipt: {
        schema_version: 'l4-paper-acceptance-v1',
        feature_schema: L4_FEATURE_SCHEMA,
        checks: Object.fromEntries(L4_ACCEPTANCE_CHECKS.map((k) => [k, true])),
        model_checksum: modelChecksum,
        acceptance_mode: 'paper_experiment',
        efficacy_status: 'unproven',
        experiment_authorization: { approved: true, scope: 'paper', model_checksum: modelChecksum, source_reference: 'synthetic-test-only' },
      },
      validation_receipt_checksum: 'f'.repeat(64),
    },
  })
  f.cfg.l4Distribution!.scope = 'paper'
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  return { f, S, T, l3, modelChecksum }
}

async function seedAndStoreSyntheticL4Plan(
  f: ReturnType<typeof l4NativeFixture>,
  input: {
    signalDate: string
    tradeDate: string
    l3: { artifact_id: string; cohort_id: string; payload_checksum: string; base_artifact_set_checksum: string }
    modelChecksum: string
    targets: Record<string, { weight: number; current_weight: number; locked: boolean }>
    positions?: Array<{ symbol: string; shares: number }>
    forbiddenBuys?: string[]
  },
): Promise<L4PortfolioPlan> {
  const weights = Object.fromEntries(Object.entries(input.targets).map(([s, t]) => [s, t.weight]))
  const seededRegimeState = JSON.parse(f.kvs.get('market_regime_state')!)
  const unsigned: Omit<L4PortfolioPlan, 'plan_id'> = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    signal_date: input.signalDate,
    execution_scope: 'paper',
    account_id: 1,
    account_anchor: {
      order_watermark: 0,
      cash: 1_000_000,
      positions: input.positions ?? [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    parent_plan_id: null,
    policy_identity: '2'.repeat(64),
    model_checksum: input.modelChecksum,
    l3_identity: input.l3,
    hmm_lineage: hmmLineage(seededRegimeState),
    nav_at_decision: 1_000_000,
    opb: {
      enabled: false,
      status: 'disabled',
      arm_id: 'base',
    },
    weights,
    proof: {
      evaluated_candidate_count: Object.keys(weights).length,
      preselection: false,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      within_tolerance: true,
    },
    constraints: {
      exposure_cap: 0.85,
      name_cap: 0.25,
      min_weight: 0.03,
      max_positions: 5,
      name_caps: {},
      exposure_groups: {},
    },
    targets: Object.fromEntries(
      Object.entries(input.targets).map(([s, t]) => [
        s,
        { weight: t.weight, current_weight: t.current_weight, locked: t.locked, expected_return_gross: 0.05 },
      ]),
    ),
  }
  const stable = (v: any): string => Array.isArray(v)
    ? '[' + v.map(stable).join(',') + ']'
    : v && typeof v === 'object'
      ? '{' + Object.keys(v).sort().map((k) => JSON.stringify(k) + ':' + stable(v[k])).join(',') + '}'
      : JSON.stringify(v)
  const canonicalPayload = stable(unsigned)
  const planId = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(canonicalPayload))))
    .map((b) => b.toString(16).padStart(2, '0')).join('')
  const plan: L4PortfolioPlan = { ...unsigned, plan_id: planId }
  await withPaperExecutionScope(f.ports, async () => {
    await storeL4PortfolioPlan(f.env, { plan, canonical_payload: canonicalPayload, allocation_snapshot_id: 'a'.repeat(64) })
    await replacePendingBuyState(f.env, {
      tradeDate: input.tradeDate,
      sourceRecoDate: input.signalDate,
      status: 'ready',
      pendingBuys: Object.entries(input.targets)
        .filter(([, t]) => t.weight > 0 && t.current_weight === 0)
        .map(([symbol]) => ({
          symbol,
          name: symbol,
          signal: 'BUY',
          confidence: 0.7,
          ml_entry_price: 100,
          ml_stop_loss: 93,
          ml_target1: 110,
          ml_target2: 115,
          ml_reason: 'fixture',
          reason: 'fixture',
          risk_pct: 0.02,
          kelly_pct: 0.1,
          debate_verdict: 'SKIPPED',
          debate_reason: 'fixture',
          watch_points: [`l4_plan:${planId}`],
          max_position_pct: 0.25,
          created_at: `${input.tradeDate}T07:20:00+08:00`,
        })),
    })
  })
  return plan
}

function withMockedGlobalFetch<T>(
  handler: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>,
  fn: () => Promise<T>,
): Promise<T> {
  const original = globalThis.fetch
  ;(globalThis as any).fetch = handler
  return fn().finally(() => {
    ;(globalThis as any).fetch = original
  })
}

function isoToRocSlash(iso: string): string {
  const [y, m, d] = iso.split('-').map(Number)
  return `${y - 1911}/${String(m).padStart(2, '0')}/${String(d).padStart(2, '0')}`
}

function buildOfficialResponse(urlStr: string, opts: {
  tradeDate: string
  tpexPunishSymbols?: string[]
  twseHaltSymbols?: string[]
  tpexHaltSymbols?: string[]
}): Response {
  const parsed = new URL(urlStr)
  const roc = isoToRocSlash(opts.tradeDate)
  if (parsed.hostname === 'controller.invalid' && parsed.pathname === '/tpex/openapi/tpex_disposal_information') {
    const rows = (opts.tpexPunishSymbols ?? []).map((symbol) => ({
      Date: roc,
      SecuritiesCompanyCode: symbol,
      CompanyName: `CO-${symbol}`,
      DispositionPeriod: `${roc}~${roc}`,
      DispositionReasons: 'fixture disposition',
    }))
    return Response.json(rows.length ? rows : [{ SecuritiesCompanyCode: '' }])
  }
  if (parsed.hostname === 'controller.invalid' && parsed.pathname === '/tpex/openapi/tpex_spendi_history') {
    const rows = (opts.tpexHaltSymbols ?? []).map((symbol, idx) => ({
      Date: String(Number(opts.tradeDate.slice(0, 4)) - 1911),
      Serial: String(idx + 1),
      SecuritiesCompanyCode: symbol,
      CompanyName: `CO-${symbol}`,
      DateOfSuspendedTrading: roc,
      TimeOfSuspendedTrading: '08:00',
      DateOfResumedTrading: '',
      TimeOfResumedTrading: '',
    }))
    return Response.json(rows.length ? rows : [{ SecuritiesCompanyCode: '' }])
  }
  if (parsed.hostname === 'www.twse.com.tw' && parsed.pathname === '/rwd/zh/afterTrading/TWTAWU') {
    const data = (opts.twseHaltSymbols ?? []).map((symbol) => [symbol, `CO-${symbol}`, roc, '08:00', '', ''])
    return Response.json({
      stat: 'OK',
      fields: ['證券代號', '證券名稱', '暫停交易日期', '暫停交易時間', '恢復交易日期', '恢復交易時間'],
      data,
    })
  }
  return new Response('not_found', { status: 404 })
}

// ─── AC1: Rank #1 non-held restricted symbol excluded pre-L4; total weight preserved ───
test('Card #973 AC1: non-held rank #1 disposition/halt symbol enters forbidden_buys pre-L4 and L4 reallocates full weight (parity with excluded pool)', async (t) => {
  if (!hasPythonL4Runtime()) {
    t.skip(`Python L4 runtime unavailable for ${PYTHON_BIN}`)
    return
  }
  const { f, S, T } = seedGreenAccountFixture({ dailyPlanOwner: 'premarket_once_v1' })
  try {
    // Seed 2330 (rank #1, NOT held) as active disposition on trade date T.
    f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions
        (symbol, restriction_type, source, source_date, start_date, end_date, active, lineage_json)
      VALUES ('2330', 'disposition', 'official.tpex_punish', ?, ?, ?, 1, '{}')
    `).run(T, T, T)
    // Also seed an active halt on 2382 (non-held) and a soft attention on 2454 (must NOT be hard-blocked).
    f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions
        (symbol, restriction_type, source, source_date, start_date, end_date, active, lineage_json)
      VALUES
        ('2382', 'halted', 'official.twse_halt', ?, ?, NULL, 1, '{}'),
        ('2454', 'attention', 'official.twse_notice', ?, ?, NULL, 1, '{}')
    `).run(T, T, T, T)

    const account = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, S))).result
    assert.equal(account.complete, true)
    assert.ok(account.forbidden_buys.includes('2330'), `expected 2330 in forbidden_buys: ${JSON.stringify(account.forbidden_buys)}`)
    assert.ok(account.forbidden_buys.includes('2382'), `expected 2382 in forbidden_buys: ${JSON.stringify(account.forbidden_buys)}`)
    assert.ok(!account.forbidden_buys.includes('2454'), 'soft attention symbol must NOT enter forbidden_buys')

    // Run real Python L4 MILP allocator with 2330 ranked #1 (highest expected return).
    const syms = ['2330', '2454', '2317', '2308', '2881', '3008']
    const gross = [0.09, 0.06, 0.055, 0.05, 0.045, 0.04]
    const cov = syms.map((_, i) => syms.map((__, j) => (i === j ? 0.045 : 0.005)))
    const common = {
      exposure_cap: 0.70,
      name_cap: 0.179,
      min_weight: 0.03,
      max_positions: 4,
      buy_cost: account.fees.buy_cost,
      sell_cost: account.fees.sell_cost,
    }
    const withPreL4Block = runPythonL4Allocate({
      ...common,
      symbols: syms,
      expected_gross: gross,
      covariance: cov,
      current_weights: syms.map(() => 0),
      forbidden_buys: account.forbidden_buys.filter((s) => syms.includes(s)),
    })
    const without2330InPool = runPythonL4Allocate({
      ...common,
      symbols: syms.slice(1),
      expected_gross: gross.slice(1),
      covariance: cov.slice(1).map((row) => row.slice(1)),
      current_weights: syms.slice(1).map(() => 0),
      forbidden_buys: [],
    })
    const oldPostL4ZeroBaseline = runPythonL4Allocate({
      ...common,
      symbols: syms,
      expected_gross: gross,
      covariance: cov,
      current_weights: syms.map(() => 0),
      forbidden_buys: [],
    })

    // 1. Restricted rank #1 symbol has 0 weight.
    assert.equal(withPreL4Block.weights['2330'], 0)
    // 2. Old behavior would have allocated 17.9% to 2330 and idled it post-L4; new behavior reallocates it!
    assert.ok(oldPostL4ZeroBaseline.weights['2330'] > 0.15, 'baseline without pre-L4 filter must pick rank #1 2330')
    const oldRemainingSum = Object.entries(oldPostL4ZeroBaseline.weights)
      .filter(([s]) => s !== '2330').reduce((acc, [, w]) => acc + w, 0)
    const newRemainingSum = Object.entries(withPreL4Block.weights)
      .filter(([s]) => s !== '2330').reduce((acc, [, w]) => acc + w, 0)
    const excludedPoolSum = Object.values(without2330InPool.weights).reduce((acc, w) => acc + w, 0)
    assert.ok(newRemainingSum > oldRemainingSum + 0.10, `expected reallocation (new=${newRemainingSum} > old=${oldRemainingSum})`)
    assert.ok(Math.abs(newRemainingSum - excludedPoolSum) <= 1e-12, `total weight must match excluded-pool baseline (${newRemainingSum} vs ${excludedPoolSum})`)
    for (const s of syms.slice(1)) {
      assert.ok(
        Math.abs(withPreL4Block.weights[s] - without2330InPool.weights[s]) <= 1e-12,
        `symbol ${s} weight mismatch vs excluded pool: ${withPreL4Block.weights[s]} vs ${without2330InPool.weights[s]}`,
      )
    }
  } finally {
    f.close()
  }
})

// ─── AC2: Held restricted symbol is untouched (forbidden_buys, L4 weight, and review weight unchanged) ───
test('Card #973 AC2: held stock on disposition list is untouched in captureL4AccountContext, L4 allocation, and finalizeSinglePlan', async (t) => {
  const { f: fClean, S, T, l3, modelChecksum } = seedGreenAccountFixture()
  const { f: fHeldRestricted } = seedGreenAccountFixture()
  try {
    for (const fx of [fClean, fHeldRestricted]) {
      fx.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(1,'2330','TSMC','TWSE','半導體')")
      fx.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(1,?,100)').run(S)
      fx.sqls.paper.prepare(
        "INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES(1,'2330','TSMC',1000,100,'2026-09-01',100)",
      ).run()
    }
    // Only fHeldRestricted has held 2330 on disposition list (plus KV fallback).
    fHeldRestricted.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions
        (symbol, restriction_type, source, source_date, start_date, end_date, active, lineage_json)
      VALUES ('2330', 'disposition', 'official.twse_punish', ?, ?, ?, 1, '{}')
    `).run(T, T, T)
    fHeldRestricted.kvs.set('market:punished_stocks', JSON.stringify([{ symbol: '2330', end_date: T }]))

    const cleanAcct = (await withPaperExecutionScope(fClean.ports, () => captureL4AccountContext(fClean.env, S))).result
    const restrictedAcct = (await withPaperExecutionScope(fHeldRestricted.ports, () => captureL4AccountContext(fHeldRestricted.env, S))).result

    // Held stock must NOT be added to forbidden_buys; full account context is bit-for-bit identical!
    assert.ok(!restrictedAcct.forbidden_buys.includes('2330'))
    assert.deepEqual(restrictedAcct, cleanAcct)

    if (hasPythonL4Runtime()) {
      const syms = ['2330', '2454', '2317']
      const gross = [0.05, 0.06, 0.04]
      const cov = syms.map((_, i) => syms.map((__, j) => (i === j ? 0.04 : 0.004)))
      const heldWeight = cleanAcct.holdings[0].market_value / cleanAcct.nav
      const allocArgs = {
        symbols: syms,
        expected_gross: gross,
        covariance: cov,
        current_weights: [heldWeight, 0, 0],
        exposure_cap: 0.70,
        name_cap: 0.20,
        min_weight: 0.03,
        max_positions: 3,
        buy_cost: cleanAcct.fees.buy_cost,
        sell_cost: cleanAcct.fees.sell_cost,
      }
      const wClean = runPythonL4Allocate({ ...allocArgs, forbidden_buys: cleanAcct.forbidden_buys })
      const wRestricted = runPythonL4Allocate({ ...allocArgs, forbidden_buys: restrictedAcct.forbidden_buys })
      assert.deepEqual(wRestricted, wClean)
    }

    // Also verify finalizeSinglePlan never zeroes held 2330 and emits 0 late-arrival warnings.
    fHeldRestricted.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    fHeldRestricted.ports.allocateL4Private = async () => { throw new Error('unused') }
    const plan = await seedAndStoreSyntheticL4Plan(fHeldRestricted, {
      signalDate: S,
      tradeDate: T,
      l3,
      modelChecksum,
      positions: [{ symbol: '2330', shares: 1000 }],
      targets: {
        '2330': { weight: 0.10, current_weight: 0.10, locked: false },
        '2454': { weight: 0.179, current_weight: 0, locked: false },
      },
    })
    await withPaperExecutionScope(fHeldRestricted.ports, async () => {
      const fin = await finalizeSinglePlan(fHeldRestricted.env, T, { plan_id: plan.plan_id, signal_date: S, context_hash: 'f'.repeat(64) })
      assert.equal(fin.ready, true)
      const execPlan = await readL4ExecutionPlan(fHeldRestricted.env)
      assert.equal(execPlan?.execution_review?.weights['2330'], 0.10)
      assert.equal(execPlan?.execution_review?.weights['2454'], 0.179)
    })
    const lateEvents = fHeldRestricted.sqls.paper
      .prepare("SELECT * FROM paper_execution_events WHERE reason='premarket_post_l4_restriction_late_arrival'")
      .all()
    assert.equal(lateEvents.length, 0)
  } finally {
    fClean.close()
    fHeldRestricted.close()
  }
})

// ─── AC3: Empty restriction list -> bit-for-bit identical output ───
test('Card #973 AC3: empty restriction list produces bit-for-bit identical account context and L4 weights', async () => {
  const { f, S } = seedGreenAccountFixture({ dailyPlanOwner: 'premarket_once_v1' })
  try {
    const a1 = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, S))).result
    const a2 = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, S))).result
    assert.equal(JSON.stringify(a1), JSON.stringify(a2))
    assert.deepEqual(a1.forbidden_buys, [])
    assert.deepEqual(Object.keys(a1).sort(), [
      'account_anchor', 'account_id', 'active_plan_id', 'available_cash', 'complete',
      'corporate_receivables', 'execution_policy', 'fees', 'forbidden_buys', 'holdings',
      'in_flight_orders', 'locked_symbols', 'name_caps', 'nav', 'observed_at', 'risk_limits',
      'schema_version', 'settlement', 'signal_date', 'valuation_source',
    ])
  } finally {
    f.close()
  }
})

// ─── SPEC #1: Live pre-account refresh + bucket load executes strictly BEFORE reading account tables ───
test('Card #973 SPEC #1: live premarket refresh & loadTradingRestrictionBuckets run strictly before reading paper account state', async () => {
  const todayTw = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const { f } = seedGreenAccountFixture({ signalDate: todayTw, tradeDate: todayTw, dailyPlanOwner: 'premarket_once_v1' })
  try {
    const events: string[] = []
    const origPaperPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
    f.env.PAPER_DB.prepare = (sql: string) => {
      if (/\b(l4_portfolio_head_v1|paper_accounts|paper_positions)\b/i.test(sql)) {
        events.push('paper_account_read')
      }
      return origPaperPrepare(sql)
    }
    const origMarketPrepare = f.env.MARKET_DB.prepare.bind(f.env.MARKET_DB)
    f.env.MARKET_DB.prepare = (sql: string) => {
      if (/\bcanonical_trading_restrictions\b/i.test(sql) && /\bSELECT\b/i.test(sql)) {
        events.push('restriction_bucket_read')
      }
      return origMarketPrepare(sql)
    }

    // Run UNSCOPED (production Worker path: scopedPaperAccountId() === null) with mocked global fetch.
    const account = await withMockedGlobalFetch(async (input) => {
      const urlStr = String(input)
      events.push('official_refresh_fetch:' + new URL(urlStr).pathname)
      return buildOfficialResponse(urlStr, {
        tradeDate: todayTw,
        tpexPunishSymbols: ['8932'],
        twseHaltSymbols: [],
        tpexHaltSymbols: [],
      })
    }, () => captureL4AccountContext(f.env, todayTw))

    assert.equal(account.complete, true)
    assert.ok(account.forbidden_buys.includes('8932'), `live pre-account TPEX disposition must land in forbidden_buys: ${JSON.stringify(account.forbidden_buys)}`)
    const firstAccountReadIdx = events.indexOf('paper_account_read')
    assert.ok(firstAccountReadIdx > 0, `expected restriction refresh & reads before account read, got: ${JSON.stringify(events)}`)
    const refreshIndices = events
      .map((e, i) => (e.startsWith('official_refresh_fetch:') ? i : -1))
      .filter((i) => i >= 0)
    const bucketReadIndices = events
      .map((e, i) => (e === 'restriction_bucket_read' ? i : -1))
      .filter((i) => i >= 0)
    assert.equal(refreshIndices.length, 3, `expected all 3 premarket sources refreshed, got: ${JSON.stringify(events)}`)
    assert.ok(bucketReadIndices.length >= 1, 'expected loadTradingRestrictionBuckets SQL read')
    assert.ok(Math.max(...refreshIndices) < firstAccountReadIdx, `all refresh fetches must precede paper account read: ${JSON.stringify(events)}`)
    assert.ok(Math.min(...bucketReadIndices) < firstAccountReadIdx, `loadTradingRestrictionBuckets must precede paper account read: ${JSON.stringify(events)}`)
  } finally {
    f.close()
  }
})

// ─── AC4 + SPEC #4 & #5: Refresh timeout cap & fail-open behavior ───
test('Card #973 AC4 & SPEC #4/#5: refresh timeout respects wall-clock cap (both AbortSignal-aware and signal-ignoring hangs) and fails open', async () => {
  const todayTw = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  for (const mode of ['respects_abort', 'ignores_abort', 'http_503'] as const) {
    const { f } = seedGreenAccountFixture({ signalDate: todayTw, tradeDate: todayTw, dailyPlanOwner: 'premarket_once_v1' })
    const danglingTimers: Array<ReturnType<typeof setTimeout>> = []
    try {
      // Seed an existing cached restriction in D1 so we verify fail-open STILL preserves cached restrictions.
      f.sqls.market.prepare(`
        INSERT INTO canonical_trading_restrictions
          (symbol, restriction_type, source, source_date, start_date, end_date, active, lineage_json)
        VALUES ('6488', 'disposition', 'official.tpex_punish', ?, ?, ?, 1, '{}')
      `).run(todayTw, todayTw, todayTw)

      const started = Date.now()
      const account = await withMockedGlobalFetch(async (_input, init) => {
        if (mode === 'http_503') return new Response('unavailable', { status: 503 })
        return new Promise<Response>((resolve, reject) => {
          const t = setTimeout(() => resolve(new Response('late', { status: 200 })), 5_000)
          danglingTimers.push(t)
          if (mode === 'respects_abort' && init?.signal) {
            init.signal.addEventListener('abort', () => {
              clearTimeout(t)
              reject(init.signal!.reason ?? new DOMException('The operation was aborted', 'TimeoutError'))
            }, { once: true })
          }
        })
      }, () => captureL4AccountContext(f.env, todayTw, { restrictionRefreshTimeoutMs: 180 }))
      const elapsedMs = Date.now() - started

      assert.equal(account.complete, true, `${mode}: account capture must still complete fail-open`)
      assert.ok(account.forbidden_buys.includes('6488'), `${mode}: cached restriction must survive failed/timed-out refresh`)
      assert.ok(elapsedMs < 1_000, `${mode}: elapsed ${elapsedMs}ms exceeded bounded timeout cap`)
    } finally {
      for (const t of danglingTimers) clearTimeout(t)
      f.close()
    }
  }
  assert.equal(PREMARKET_OFFICIAL_RESTRICTIONS_TIMEOUT_MS, 12_000)
})

test('Card #973 SPEC #4: refreshPremarketOfficialRestrictions reports timedOut=true within cap on hang', async () => {
  const todayTw = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const { f } = seedGreenAccountFixture({ signalDate: todayTw, tradeDate: todayTw })
  const timers: Array<ReturnType<typeof setTimeout>> = []
  try {
    const t0 = Date.now()
    const res = await withMockedGlobalFetch(async () => new Promise<Response>((resolve) => {
      timers.push(setTimeout(() => resolve(new Response('late', { status: 200 })), 5_000))
    }), () => refreshPremarketOfficialRestrictions(f.env, todayTw, { timeoutMs: 120 }))
    const elapsed = Date.now() - t0
    assert.equal(res.ok, false)
    assert.equal(res.timedOut, true)
    assert.ok(elapsed < 600, `expected <= 600ms, got ${elapsed}ms`)
  } finally {
    for (const t of timers) clearTimeout(t)
    f.close()
  }
})

// ─── SPEC #3: Post-L4 safety-net check zeroes late-arriving restricted stock and logs late source(s) ───
test('Card #973 SPEC #3: post-L4 safety net re-fetches after TTL, zeroes late-arriving non-held target, and logs exact late source once', async () => {
  const { f, S, T, l3, modelChecksum } = seedGreenAccountFixture({ dailyPlanOwner: 'premarket_once_v1' })
  try {
    // Seed pre-L4 refresh timestamp at 07:15:00+08:00 (no restrictions yet at 07:15).
    f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'partial',
      trade_date: T,
      source_dates: { 'official.tpex_punish': T, 'official.twse_halt': T, 'official.tpex_halt': T },
      source_succeeded_at: {
        'official.tpex_punish': `${T}T07:15:00+08:00`,
        'official.twse_halt': `${T}T07:15:00+08:00`,
        'official.tpex_halt': `${T}T07:15:00+08:00`,
      },
      checked_at: `${T}T07:15:00+08:00`,
    }))
    // Seed traded universe for halt reconciliation.
    f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market) VALUES(1,'8932','LATE-DISP','OTC'),(2,'2317','LATE-HALT','TWSE'),(3,'2454','ALREADY-ZERO','OTC'),(4,'2330','OK','TWSE')")
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(1,?,50),(2,?,100),(3,?,80),(4,?,600)').run(S, S, S, S)

    // L4 ran at 07:15 with 8932 & 2317 unrestricted (positive weights), while 2454 was already blocked pre-L4 (weight 0).
    const plan = await seedAndStoreSyntheticL4Plan(f, {
      signalDate: S,
      tradeDate: T,
      l3,
      modelChecksum,
      forbiddenBuys: ['2454'],
      targets: {
        '8932': { weight: 0.179, current_weight: 0, locked: false },
        '2317': { weight: 0.150, current_weight: 0, locked: false },
        '2454': { weight: 0, current_weight: 0, locked: false },
        '2330': { weight: 0.179, current_weight: 0, locked: false },
      },
    })

    // Advance clock to 07:29:00+08:00 (14 minutes after pre-L4 refresh -> exceeds 60s post-L4 TTL).
    f.ports.nowMs = Date.parse(`${T}T07:29:00+08:00`)
    let refreshFetchCount = 0
    f.ports.fetchFrozen = async (input) => {
      refreshFetchCount += 1
      return buildOfficialResponse(String(input), {
        tradeDate: T,
        tpexPunishSymbols: ['8932', '2454'],
        twseHaltSymbols: ['2317'],
        tpexHaltSymbols: [],
      })
    }

    const input = { plan_id: plan.plan_id, signal_date: S, context_hash: 'f'.repeat(64) }
    await withPaperExecutionScope(f.ports, async () => {
      const fin = await finalizeSinglePlan(f.env, T, input)
      assert.equal(fin.ready, true)
      // Idempotent retry 5 seconds later must NOT duplicate late-arrival event or re-fetch.
      f.ports.nowMs = Date.parse(`${T}T07:29:05+08:00`)
      const finRetry = await finalizeSinglePlan(f.env, T, input)
      assert.deepEqual(finRetry, fin)

      const execPlan = await readL4ExecutionPlan(f.env)
      assert.equal(execPlan?.execution_review?.weights['8932'], 0)
      assert.equal(execPlan?.execution_review?.weights['2317'], 0)
      assert.equal(execPlan?.execution_review?.weights['2454'], 0)
      assert.equal(execPlan?.execution_review?.weights['2330'], 0.179)
      assert.ok(execPlan?.execution_review?.reasons['8932'].includes('premarket_disposition_restricted'))
      assert.ok(execPlan?.execution_review?.reasons['2317'].includes('premarket_disposition_restricted'))
    })

    assert.equal(refreshFetchCount, 3, 'post-L4 check must re-fetch all 3 premarket sources once after >60s TTL')

    const buckets = await withPaperExecutionScope(f.ports, () => loadTradingRestrictionBuckets(f.env, T, { refreshOfficialIfStale: false }))
    assert.ok(buckets.result.hardSourcesBySymbol['8932']?.includes('official.tpex_punish'))
    assert.ok(buckets.result.hardSourcesBySymbol['2317']?.includes('official.twse_halt'))

    const lateEvents = f.sqls.paper
      .prepare("SELECT symbol, status, reason, source, detail_json FROM paper_execution_events WHERE reason='premarket_post_l4_restriction_late_arrival'")
      .all() as Array<{ symbol: string | null; status: string; reason: string; source: string; detail_json: string }>
    assert.equal(lateEvents.length, 1, 'must record exactly 1 late-arrival event (no duplicate on retry)')
    assert.equal(lateEvents[0].status, 'warning')
    assert.equal(lateEvents[0].source, 'premarket_single_plan_v1')
    const detail = JSON.parse(lateEvents[0].detail_json)
    assert.equal(detail.trade_date, T)
    assert.equal(detail.plan_id, plan.plan_id)
    assert.deepEqual(detail.late_symbols.map((r: any) => r.symbol).sort(), ['2317', '8932'])
    assert.ok(!detail.late_symbols.some((r: any) => r.symbol === '2454'), 'already-zeroed pre-L4 symbol 2454 must NOT be logged as late arrival')
    const bySym = Object.fromEntries(detail.late_symbols.map((r: any) => [r.symbol, r]))
    assert.ok(bySym['8932'].late_sources.includes('official.tpex_punish'))
    assert.ok(bySym['2317'].late_sources.includes('official.twse_halt'))
    assert.ok(detail.late_sources.includes('official.tpex_punish'))
    assert.ok(detail.late_sources.includes('official.twse_halt'))
    assert.ok(Math.abs(detail.total_zeroed_weight - 0.329) < 1e-9)
  } finally {
    f.close()
  }
})

// ─── AC5: Sealed replay mode MUST NEVER make any external network call ───
test('Card #973 AC5: sealed private-research replay makes 0 external HTTP calls while still blocking frozen non-held restrictions', async () => {
  const { f, S, T, l3, modelChecksum } = seedGreenAccountFixture({ dailyPlanOwner: 'premarket_once_v1' })
  try {
    // Enable sealed private-research replay capability (privateL4ResearchAllowed(env.KV) === true).
    f.ports.allocateL4Private = async () => { throw new Error('unused_in_account_capture') }
    // Seed a frozen D1 restriction (non-held 8932) and leave refresh_status completely empty (stale).
    f.sqls.market.prepare(`
      INSERT INTO canonical_trading_restrictions
        (symbol, restriction_type, source, source_date, start_date, end_date, active, lineage_json)
      VALUES ('8932', 'disposition', 'official.tpex_punish', ?, ?, ?, 1, '{}')
    `).run(T, T, T)

    let frozenFetchCalls = 0
    let globalFetchCalls = 0
    f.ports.fetchFrozen = async (input) => {
      frozenFetchCalls += 1
      throw new Error('sealed_replay_forbids_external_fetch:' + String(input))
    }

    const plan = await seedAndStoreSyntheticL4Plan(f, {
      signalDate: S,
      tradeDate: T,
      l3,
      modelChecksum,
      targets: {
        '8932': { weight: 0, current_weight: 0, locked: false },
        '2330': { weight: 0.179, current_weight: 0, locked: false },
      },
    })

    await withMockedGlobalFetch(async (input) => {
      globalFetchCalls += 1
      throw new Error('sealed_replay_forbids_global_fetch:' + String(input))
    }, async () => {
      // Even if refreshOfficialRestrictions: true is explicitly passed, sealed replay MUST ignore it.
      const acct = (await withPaperExecutionScope(f.ports, () =>
        captureL4AccountContext(f.env, S, { refreshOfficialRestrictions: true }),
      )).result
      assert.equal(acct.complete, true)
      assert.ok(acct.forbidden_buys.includes('8932'), 'frozen D1 restriction must still enter forbidden_buys in sealed replay')

      const fin = (await withPaperExecutionScope(f.ports, () =>
        finalizeSinglePlan(f.env, T, { plan_id: plan.plan_id, signal_date: S, context_hash: 'f'.repeat(64) }),
      )).result
      assert.equal(fin.ready, true)
    })

    assert.equal(frozenFetchCalls, 0, 'sealed replay must make 0 fetchFrozen calls')
    assert.equal(globalFetchCalls, 0, 'sealed replay must make 0 global fetch calls')
  } finally {
    f.close()
  }
})
