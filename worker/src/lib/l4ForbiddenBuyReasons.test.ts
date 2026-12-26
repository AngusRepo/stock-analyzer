import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import test from 'node:test'
import { captureL4AccountContext } from './l4AccountContext'
import { validateL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { withPaperExecutionScope } from './paperExecutionScope'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { invalidateConfigCache } from './tradingConfig'
import { encodeExcludedPairsV2 } from './l4ExcludedPairs'
import {
  OFFICIAL_RESTRICTION_CHECKED_AT_KEY,
  OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY,
} from './tradingRestrictions'

function makeSignedPlan(overrides: Record<string, unknown> = {}): L4PortfolioPlan {
  const base: Record<string, unknown> = {
    schema_version: 'l4-portfolio-plan-v2',
    owner: 'l4_distribution',
    parent_plan_id: null,
    account_anchor: {
      order_watermark: 0,
      cash: 1_000_000,
      positions: [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    policy_identity: 'a'.repeat(64),
    model_checksum: 'b'.repeat(64),
    signal_date: '2026-12-21',
    account_id: 1,
    nav_at_decision: 1_000_000,
    weights: { '2330': 0.2, '2317': 0, '2454': 0 },
    targets: {
      '2330': { weight: 0.2, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2317': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.01 },
      '2454': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.02 },
    },
    forbidden_buys: ['2317', '2454'],
    forbidden_buy_reasons: { '2317': 'liquidity', '2454': 'unfillable' },
    constraints: {
      exposure_cap: 0.8,
      name_cap: 0.3,
      min_weight: 0.03,
      max_positions: 5,
      excluded_pairs_v2: encodeExcludedPairsV2(['2317', '2330', '2454'], []),
    },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 1e-10,
      tolerance: 1e-8,
      evaluated_candidate_count: 3,
      preselection: false,
    },
    opb: {
      enabled: true,
      status: 'learned_policy',
      arm_id: 'base',
      effective_constraints: { buy_cost: 0.001425, sell_cost: 0.004425 },
    },
    ...overrides,
  }
  const planId = createHash('sha256').update(JSON.stringify(base)).digest('hex')
  return { ...base, plan_id: planId } as unknown as L4PortfolioPlan
}

test('Card #231: captureL4AccountContext emits forbidden_buy_reasons for veto, held_no_add, disposition_precursor, post_exit_cooldown, and unfillable with exact priority & set equality', async () => {
  const f = l4NativeFixture()
  try {
    const signalDate = '2026-12-18'
    f.ports.nowMs = Date.parse('2026-12-18T22:25:00+08:00')
    f.sqls.core.exec(`
      INSERT INTO stocks(id,symbol,name,market) VALUES
        (2330,'2330','台積電','TWSE'),
        (2317,'2317','鴻海','TWSE'),
        (8932,'8932','智通*','OTC')
    `)
    f.sqls.market.exec(`
      INSERT INTO stock_prices(stock_id,date,close) VALUES
        (2330,'2026-12-18',1000),
        (2317,'2026-12-18',180),
        (8932,'2026-12-18',45)
    `)
    // Held positions: 2330 (veto + held_no_add + cooldown), 8932 (held_no_add + disposition_precursor + cooldown), 2317 (held_no_add only).
    f.sqls.paper.exec(`
      INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES
        (1,'2330','台積電',100,980,'2026-12-10',980),
        (1,'2317','鴻海',100,175,'2026-12-10',175),
        (1,'8932','智通*',1000,44,'2026-12-15',44)
    `)
    // Seed an active plan + outbox vetoes (2330 with custom reason, 2454 with custom reason, 2603 with empty reason -> 'veto').
    const sourcePlanId = '1'.repeat(64)
    f.sqls.paper.prepare(`
      INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated)
      VALUES(?,1,?,?,?,'{}',1)
    `).run(sourcePlanId, signalDate, 'p'.repeat(64), 's'.repeat(64))
    f.sqls.paper.prepare(`
      INSERT INTO l4_replan_outbox_v1(request_id,source_plan_id,request_json,status) VALUES(?,?,?,'pending')
    `).run('req-1', sourcePlanId, JSON.stringify({ plan_id: sourcePlanId, veto_symbols: ['2330', '2454'], reason: 'execution_hard_risk_veto' }))
    f.sqls.paper.prepare(`
      INSERT INTO l4_replan_outbox_v1(request_id,source_plan_id,request_json,status) VALUES(?,?,?,'pending')
    `).run('req-2', sourcePlanId, JSON.stringify({ plan_id: sourcePlanId, veto_symbols: ['2603'], reason: '   ' }))

    // Seed disposition precursor attention notices for held 8932 (consecutive sessions: 12/16, 12/17, 12/18).
    f.sqls.market.exec(`
      INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
      VALUES
        ('8932','attention','OTC','2026-12-16','2026-12-16','official.tpex_notice','2026-12-16','attention:8932:(第一款)','','{"schema_version":"canonical-trading-restrictions-v2","announced_date":"2026-12-16"}',1),
        ('8932','attention','OTC','2026-12-17','2026-12-17','official.tpex_notice','2026-12-17','attention:8932:(第一款)','','{"schema_version":"canonical-trading-restrictions-v2","announced_date":"2026-12-17"}',1),
        ('8932','attention','OTC','2026-12-18','2026-12-18','official.tpex_notice','2026-12-18','attention:8932:(第一款)','','{"schema_version":"canonical-trading-restrictions-v2","announced_date":"2026-12-18"}',1)
    `)

    // Seed post_exit_cooldown in KV for 2330 (loses to veto), 8932 (loses to held_no_add / disposition_precursor), 3008 (cooldown + unfillable -> cooldown wins), 2881 (cooldown only).
    const futureExpiry = Date.parse('2026-12-28T00:00:00+08:00')
    for (const sym of ['2330', '8932', '3008', '2881']) {
      f.kvs.set(`paper:cooldown:${sym}`, JSON.stringify({ symbol: sym, untilMs: futureExpiry, expiresAt: new Date(futureExpiry).toISOString(), reason: 'HardStop' }))
    }

    // Seed unfillable feedback (#753) for 3008 (loses to cooldown) and 3045 (unfillable only).
    const seedUnfillablePlan = (sDate: string, pid: string, buySyms: string[]) => {
      const targets = Object.fromEntries(buySyms.map((s) => [s, { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.015 }]))
      f.sqls.paper.prepare(`
        INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated)
        VALUES(?,1,?,?,?,?,1)
      `).run(pid, sDate, 'c'.repeat(64), 'a'.repeat(64), JSON.stringify({ targets }))
    }
    seedUnfillablePlan('2026-12-16', '2'.repeat(64), ['3008', '3045'])
    seedUnfillablePlan('2026-12-17', '3'.repeat(64), ['3008', '3045'])
    const addUnfillable = (tDate: string, sym: string) => {
      f.sqls.paper.prepare(`
        INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,source,created_at)
        VALUES(1,?,?,'buy','intraday_technical_decision','defer','swing_atr_waiting_first_signal','or15-5m-orl8-20-v1',datetime('now'))
      `).run(tDate, sym)
      f.sqls.paper.prepare(`
        INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,source,created_at)
        VALUES(1,?,?,'buy','pending_buy','cancelled','rod_cancelled','intraday_close',datetime('now'))
      `).run(tDate, sym)
    }
    addUnfillable('2026-12-17', '3008'); addUnfillable('2026-12-18', '3008')
    addUnfillable('2026-12-17', '3045'); addUnfillable('2026-12-18', '3045')

    invalidateConfigCache()
    f.cfg.position.l4UnfillableFeedback = { enabled: true, consecutiveSessions: 2, blockSessions: 3 }
    f.kvs.set('trading:config', JSON.stringify(f.cfg))

    // Case 1: dailyPlanOwner(env) = true -> held_no_add active; priority: veto > held_no_add > disposition_precursor > post_exit_cooldown > unfillable.
    ;(f.env as any).PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    const ctxDaily = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))).result
    assert.deepEqual(
      new Set(Object.keys(ctxDaily.forbidden_buy_reasons)),
      new Set(ctxDaily.forbidden_buys),
      'forbidden_buy_reasons keys must equal forbidden_buys set',
    )
    assert.equal(ctxDaily.forbidden_buy_reasons['2330'], 'execution_hard_risk_veto', 'outbox veto beats held_no_add & cooldown')
    assert.equal(ctxDaily.forbidden_buy_reasons['2454'], 'execution_hard_risk_veto')
    assert.equal(ctxDaily.forbidden_buy_reasons['2603'], 'veto', 'blank outbox reason falls back to veto')
    assert.equal(ctxDaily.forbidden_buy_reasons['2317'], 'held_no_add')
    assert.equal(ctxDaily.forbidden_buy_reasons['8932'], 'held_no_add', 'held_no_add beats disposition_precursor & cooldown')
    assert.equal(ctxDaily.forbidden_buy_reasons['3008'], 'post_exit_cooldown', 'post_exit_cooldown beats unfillable')
    assert.equal(ctxDaily.forbidden_buy_reasons['2881'], 'post_exit_cooldown')
    assert.equal(ctxDaily.forbidden_buy_reasons['3045'], 'unfillable')

    // Case 2: dailyPlanOwner(env) = false -> held_no_add inactive; held 8932 gets disposition_precursor (beating cooldown)!
    delete (f.env as any).PAPER_DAILY_PLAN_OWNER
    const ctxNonDaily = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))).result
    assert.deepEqual(new Set(Object.keys(ctxNonDaily.forbidden_buy_reasons)), new Set(ctxNonDaily.forbidden_buys))
    assert.equal(ctxNonDaily.forbidden_buy_reasons['8932'], 'disposition_precursor', 'disposition_precursor beats post_exit_cooldown')
    assert.equal(ctxNonDaily.forbidden_buy_reasons['2317'], undefined, '2317 not forbidden without dailyPlanOwner')
    assert.equal(ctxNonDaily.forbidden_buy_reasons['3045'], 'unfillable')

    // Case 3: includeUnfillableFeedback: false -> 3045 omitted from both forbidden_buys and forbidden_buy_reasons.
    const ctxNoUnfill = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate, { includeUnfillableFeedback: false }))).result
    assert.deepEqual(new Set(Object.keys(ctxNoUnfill.forbidden_buy_reasons)), new Set(ctxNoUnfill.forbidden_buys))
    assert.equal(ctxNoUnfill.forbidden_buys.includes('3045'), false)
    assert.equal(ctxNoUnfill.forbidden_buy_reasons['3045'], undefined)
  } finally {
    f.close()
  }
})

test('Card #231: validateL4PortfolioPlan validates forbidden_buy_reasons on v1 & v2 while staying backward-compatible with legacy plans', () => {
  // Valid v2 with forbidden_buy_reasons
  const validV2 = makeSignedPlan()
  assert.equal(validateL4PortfolioPlan(validV2).plan_id, validV2.plan_id)

  // Valid v1 with forbidden_buy_reasons
  const validV1 = makeSignedPlan({
    schema_version: 'l4-portfolio-plan-v1',
    constraints: { exposure_cap: 0.8, name_cap: 0.3, min_weight: 0.03, max_positions: 5 },
  })
  assert.equal(validateL4PortfolioPlan(validV1).plan_id, validV1.plan_id)

  // Legacy v1 & v2 WITHOUT forbidden_buy_reasons remain readable
  const legacyV2 = makeSignedPlan({ forbidden_buy_reasons: undefined })
  delete (legacyV2 as any).forbidden_buy_reasons
  assert.equal(validateL4PortfolioPlan(legacyV2).plan_id, legacyV2.plan_id)

  const legacyV1 = makeSignedPlan({
    schema_version: 'l4-portfolio-plan-v1',
    constraints: { exposure_cap: 0.8, name_cap: 0.3, min_weight: 0.03, max_positions: 5 },
    forbidden_buy_reasons: undefined,
  })
  delete (legacyV1 as any).forbidden_buy_reasons
  assert.equal(validateL4PortfolioPlan(legacyV1).plan_id, legacyV1.plan_id)

  // Reject: missing symbol in forbidden_buy_reasons
  assert.throws(
    () => validateL4PortfolioPlan(makeSignedPlan({ forbidden_buy_reasons: { '2317': 'liquidity' } })),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )

  // Reject: extra symbol in forbidden_buy_reasons
  assert.throws(
    () => validateL4PortfolioPlan(makeSignedPlan({
      forbidden_buy_reasons: { '2317': 'liquidity', '2454': 'unfillable', '2330': 'veto' },
    })),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )

  // Reject: empty / whitespace reason
  assert.throws(
    () => validateL4PortfolioPlan(makeSignedPlan({
      forbidden_buy_reasons: { '2317': '   ', '2454': 'unfillable' },
    })),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )

  // Reject: non-string reason
  assert.throws(
    () => validateL4PortfolioPlan(makeSignedPlan({
      forbidden_buy_reasons: { '2317': 123, '2454': 'unfillable' },
    })),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )

  // Reject: forbidden_buy_reasons without forbidden_buys
  const noForbiddenBuys = makeSignedPlan({ forbidden_buys: undefined })
  delete (noForbiddenBuys as any).forbidden_buys
  assert.throws(
    () => validateL4PortfolioPlan(noForbiddenBuys),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )

  // Reject: non-object / array forbidden_buy_reasons
  assert.throws(
    () => validateL4PortfolioPlan(makeSignedPlan({ forbidden_buy_reasons: ['liquidity'] })),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )

  // Reject: duplicate forbidden_buys
  assert.throws(
    () => validateL4PortfolioPlan(makeSignedPlan({
      forbidden_buys: ['2317', '2317'],
      forbidden_buy_reasons: { '2317': 'liquidity' },
    })),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )

  // Reject: forbidden symbol outside targets (both v1 & v2)
  assert.throws(
    () => validateL4PortfolioPlan(makeSignedPlan({
      forbidden_buys: ['2317', '9999'],
      forbidden_buy_reasons: { '2317': 'liquidity', '9999': 'veto' },
    })),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )
  assert.throws(
    () => validateL4PortfolioPlan(makeSignedPlan({
      schema_version: 'l4-portfolio-plan-v1',
      constraints: { exposure_cap: 0.8, name_cap: 0.3, min_weight: 0.03, max_positions: 5 },
      forbidden_buy_reasons: { '2317': 'liquidity' },
    })),
    /l4_plan_forbidden_buy_reasons_invalid/,
  )

  // Accept: CR r1 F1 new reason codes (beta_reference_halt, beta_unavailable, halted_holding, unknown_source) + halted_holdings
  const validNewCodes = makeSignedPlan({
    weights: { '2330': 0.2, '2317': 0, '2454': 0 },
    targets: {
      '2330': { weight: 0.2, current_weight: 0.2, locked: true, expected_return_gross: 0.03 },
      '2317': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.01 },
      '2454': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.02 },
    },
    forbidden_buys: ['2330', '2317', '2454'],
    forbidden_buy_reasons: {
      '2330': 'halted_holding',
      '2317': 'beta_unavailable',
      '2454': 'unknown_source',
    },
    halted_holdings: [{
      symbol: '2330',
      price: 1000,
      price_date: '2026-12-18',
      source: 'halted_last_close',
      halt_start_date: '2026-12-21',
      official_source: 'official.twse_halt',
    }],
  })
  assert.equal(validateL4PortfolioPlan(validNewCodes).forbidden_buy_reasons?.['2330'], 'halted_holding')
  assert.equal(validateL4PortfolioPlan(validNewCodes).forbidden_buy_reasons?.['2317'], 'beta_unavailable')
  assert.equal(validateL4PortfolioPlan(validNewCodes).forbidden_buy_reasons?.['2454'], 'unknown_source')
})

test('Card #231 CR r1 F1: captureL4AccountContext emits halted_holding ahead of held_no_add and behind outbox veto', async () => {
  const f = l4NativeFixture()
  try {
    const signalDate = '2026-12-18'
    f.ports.nowMs = Date.parse('2026-12-18T22:25:00+08:00')
    f.sqls.core.exec(`
      INSERT INTO stocks(id,symbol,name,market,listing_market) VALUES
        (2330,'2330','台積電','TWSE','TWSE'),
        (2317,'2317','鴻海','TWSE','TWSE'),
        (2454,'2454','聯發科','TWSE','TWSE'),
        (50,'0050','元大台灣50','TWSE','TWSE')
    `)
    // 2330 & 2317 are halted on 2026-12-18 (only 2026-12-17 close exists); 2454 & 0050 traded normally on 2026-12-18.
    f.sqls.market.exec(`
      INSERT INTO stock_prices(stock_id,date,close,volume) VALUES
        (2330,'2026-12-17',1000,5000),
        (2317,'2026-12-17',180,4000),
        (2454,'2026-12-17',1180,3000),
        (2454,'2026-12-18',1200,3500),
        (50,'2026-12-18',190,9000)
    `)
    f.sqls.paper.exec(`
      INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES
        (1,'2330','台積電',100,980,'2026-12-10',980),
        (1,'2317','鴻海',100,175,'2026-12-10',175),
        (1,'2454','聯發科',100,1150,'2026-12-10',1150)
    `)
    // Official halt records + fresh KV refresh status + corporate snapshot so resolveConfirmedHaltedHoldings confirms 2330 & 2317.
    f.sqls.market.exec(`
      INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
      VALUES
        ('2330','halted','LISTED','2026-12-18',NULL,'official.twse_halt','2026-12-18','halted','https://official.example','{}',1),
        ('2317','halted','LISTED','2026-12-18',NULL,'official.twse_halt','2026-12-18','halted','https://official.example','{}',1)
    `)
    f.kvs.set(OFFICIAL_RESTRICTION_REFRESH_STATUS_KEY, JSON.stringify({
      status: 'success',
      trade_date: signalDate,
      source_dates: { 'official.twse_halt': signalDate, 'official.tpex_halt': signalDate },
      checked_at: '2026-12-18T14:00:00Z',
    }))
    f.kvs.set(OFFICIAL_RESTRICTION_CHECKED_AT_KEY, '2026-12-18T14:00:00Z')
    f.kvs.set(`market:corporate_actions:v1:${signalDate}`, JSON.stringify({
      schema_version: 'paper-corporate-source-v1',
      session_date: signalDate,
      observed_at: `${signalDate}T00:00:00Z`,
      source_checksum: 'a'.repeat(64),
      covered_symbols: ['2330', '2317', '2454'],
      actions: [],
      blockers: {},
      tax_basis: 'gross_before_personal_tax',
    }))
    // Seed an outbox veto on halted 2330 -> veto must beat halted_holding; halted 2317 gets halted_holding (beating held_no_add); 2454 gets held_no_add.
    const sourcePlanId = '9'.repeat(64)
    f.sqls.paper.prepare(`
      INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated)
      VALUES(?,1,?,?,?,'{}',1)
    `).run(sourcePlanId, signalDate, 'p'.repeat(64), 's'.repeat(64))
    f.sqls.paper.prepare(`
      INSERT INTO l4_replan_outbox_v1(request_id,source_plan_id,request_json,status) VALUES(?,?,?,'pending')
    `).run('req-halt-veto', sourcePlanId, JSON.stringify({ plan_id: sourcePlanId, veto_symbols: ['2330'], reason: 'execution_hard_risk_veto' }))

    ;(f.env as any).PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))).result
    assert.deepEqual(ctx.locked_symbols, ['2317', '2330'])
    assert.equal(ctx.halted_holdings?.length, 2)
    assert.deepEqual(new Set(Object.keys(ctx.forbidden_buy_reasons)), new Set(ctx.forbidden_buys))
    assert.equal(ctx.forbidden_buy_reasons['2330'], 'execution_hard_risk_veto', 'outbox veto beats halted_holding')
    assert.equal(ctx.forbidden_buy_reasons['2317'], 'halted_holding', 'halted_holding beats held_no_add')
    assert.equal(ctx.forbidden_buy_reasons['2454'], 'held_no_add')
  } finally {
    f.close()
  }
})

test('Card #973 + #231: captureL4AccountContext emits trading_restriction for non-held restricted symbols behind veto/held_no_add and ahead of cooldown', async () => {
  const f = l4NativeFixture()
  try {
    const signalDate = '2026-12-18'
    const tradeDate = '2026-12-21'
    // Premarket morning on 2026-12-21 (signalDate !== todayTw) so pre-L4 restriction loading runs.
    f.ports.nowMs = Date.parse(`${tradeDate}T07:20:00+08:00`)
    f.sqls.core.exec(`
      INSERT INTO stocks(id,symbol,name,market) VALUES
        (2330,'2330','台積電','TWSE'),
        (2454,'2454','聯發科','TWSE'),
        (2603,'2603','長榮','TWSE'),
        (8932,'8932','智通*','OTC')
    `)
    f.sqls.market.exec(`
      INSERT INTO stock_prices(stock_id,date,close) VALUES
        (2330,'2026-12-18',1000),
        (2454,'2026-12-18',1200),
        (2603,'2026-12-18',200),
        (8932,'2026-12-18',45)
    `)
    // Held 2330 (also disposition -> stays held_no_add, never restrictedNonHeld).
    f.sqls.paper.exec(`
      INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES
        (1,'2330','台積電',100,980,'2026-12-10',980)
    `)
    // Outbox veto on non-held 2454 -> veto beats trading_restriction.
    const sourcePlanId = '7'.repeat(64)
    f.sqls.paper.prepare(`
      INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated)
      VALUES(?,1,?,?,?,'{}',1)
    `).run(sourcePlanId, signalDate, 'p'.repeat(64), 's'.repeat(64))
    f.sqls.paper.prepare(`
      INSERT INTO l4_replan_outbox_v1(request_id,source_plan_id,request_json,status) VALUES(?,?,?,'pending')
    `).run('req-restrict-veto', sourcePlanId, JSON.stringify({ plan_id: sourcePlanId, veto_symbols: ['2454'], reason: 'execution_hard_risk_veto' }))

    // Official active restrictions on tradeDate:
    // - 2330 (held disposition -> held_no_add)
    // - 2454 (non-held disposition + outbox veto -> execution_hard_risk_veto)
    // - 2603 (non-held halted + cooldown -> trading_restriction beats post_exit_cooldown)
    // - 8932 (non-held disposition only -> trading_restriction)
    f.sqls.market.exec(`
      INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,title,source_url,lineage_json,active)
      VALUES
        ('2330','disposition','LISTED','2026-12-21','2026-12-31','official.twse_punish','2026-12-21','disposition','https://official.example','{}',1),
        ('2454','disposition','LISTED','2026-12-21','2026-12-31','official.twse_punish','2026-12-21','disposition','https://official.example','{}',1),
        ('2603','halted','LISTED','2026-12-21',NULL,'official.twse_halt','2026-12-21','halted','https://official.example','{}',1),
        ('8932','disposition','OTC','2026-12-21','2026-12-31','official.tpex_punish','2026-12-21','disposition','https://official.example','{}',1)
    `)
    const futureExpiry = Date.parse('2026-12-28T00:00:00+08:00')
    f.kvs.set('paper:cooldown:2603', JSON.stringify({ symbol: '2603', untilMs: futureExpiry, expiresAt: new Date(futureExpiry).toISOString(), reason: 'HardStop' }))

    ;(f.env as any).PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
    const ctx = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))).result
    assert.deepEqual(new Set(Object.keys(ctx.forbidden_buy_reasons)), new Set(ctx.forbidden_buys))
    assert.equal(ctx.forbidden_buy_reasons['2330'], 'held_no_add', 'held restricted symbol stays held_no_add')
    assert.equal(ctx.forbidden_buy_reasons['2454'], 'execution_hard_risk_veto', 'outbox veto beats trading_restriction')
    assert.equal(ctx.forbidden_buy_reasons['2603'], 'trading_restriction', 'trading_restriction beats post_exit_cooldown')
    assert.equal(ctx.forbidden_buy_reasons['8932'], 'trading_restriction')

    const validPlan = makeSignedPlan({
      forbidden_buys: ['2317', '2454'],
      forbidden_buy_reasons: { '2317': 'trading_restriction', '2454': 'unfillable' },
    })
    assert.equal(validateL4PortfolioPlan(validPlan).forbidden_buy_reasons?.['2317'], 'trading_restriction')
  } finally {
    f.close()
  }
})
