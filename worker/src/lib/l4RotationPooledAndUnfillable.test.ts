// board#802 (Wei 12/21 AQ, v1.1 + v1.2 + v1.3 + CR F1-F8/S2):
// A2 same-plan pooled rotation fallback, R0/R0b sell deadline & tick isolation,
// R1 per-source restriction freshness & premarket TPEX refresh, R2 entry-parity readiness,
// R3 consecutive attention exclusion, B dominant-reason + rod_cancelled + v1.3 unfillable feedback, and KV schema.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  DEFAULT_ADAPTIVE_PARAMS,
} from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import {
  DEFAULT_TRADING_CONFIG,
  L4_ROTATION_CONFIG_DEFAULTS,
  L4_UNFILLABLE_FEEDBACK_DEFAULTS,
  buildChampionTradingConfig,
  computeConfigHash,
  invalidateConfigCache,
  resolveL4RotationConfig,
  resolveL4UnfillableFeedbackConfig,
  validateTradingConfig,
} from './tradingConfig'
import {
  POOLED_ROTATION_ORDERS_SQL,
  RECENT_SIMTRADE_OR_VETO_SQL,
  checkL4RotationGate,
  pooledRotationAllocation,
  pooledRotationLegSymbols,
} from './l4RotationGate'
import { ExitPreconditionUnreadableError, evaluateL4ExitDecision, pollIntradayStopLoss, recheckL4RotationBeforeSell } from './paperExitTasks'
import { runIntradayCheck } from './paperEntryTasks'
import { l4TargetExitShares, type L4PortfolioPlan } from './l4PortfolioPlan'
import {
  INFRA_OR_NON_MARKET_REASONS,
  MARKET_STRUCTURE_UNFILLABLE_REASONS,
  NO_ROD_CANCELLED_REQUIRED_REASONS,
  UNFILLABLE_FEEDBACK_EVENTS_SQL,
  UNFILLABLE_FEEDBACK_EXISTING_EVENT_SQL,
  UNFILLABLE_FEEDBACK_ORDERS_SQL,
  UNFILLABLE_FEEDBACK_PENDING_EVENTS_SQL,
  UNFILLABLE_FEEDBACK_PLANS_SQL,
  computeUnfillableBuysFromRecords,
  dominantNonPacingDeferReason,
  isMarketStructureUnfillableReason,
  listRecentTradingDays,
  listUnfillableBuys,
  utcTimestampToTwDate,
} from './l4UnfillableFeedback'
import { captureL4AccountContext } from './l4AccountContext'
import {
  OFFICIAL_RESTRICTION_SOURCES,
  OFFICIAL_SOURCE_FAILURE_BACKOFF_MS,
  loadConsecutiveAttentionSymbols,
  loadTradingRestrictionSet,
  refreshOfficialTradingRestrictions,
  refreshPremarketTpexDisposition,
} from './tradingRestrictions'
import { officialTradingRestrictionsRefreshComplete } from './updateOrchestrator'
import { requestL4Replan } from './l4Replan'
import { executePaperSellBatch } from './paperSellTransaction'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { advancePaperExecutionClock, paperExecutionNow, withPaperExecutionScope } from './paperExecutionScope'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { atrPriorWarmupFromTrs } from './atrPriorWarmup'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { replacePendingBuyState } from './pendingBuyStore'

function makePlan1217For1218(overrides?: {
  backfills?: Array<{ fromSymbol: string; toSymbol: string; weight: number; cutoff: string; expectedReturnGross: number; roundTripCost: number; atMs: number }>
  extraTarget?: Record<string, { weight: number; current_weight: number; locked: boolean; expected_return_gross: number }>
}): L4PortfolioPlan {
  const planId = '6cca909b0479bb1ff7d1ea8241bc4890559c8ebe38a86a202e2d7fe3dbeff6aa'
  const weights: Record<string, number> = {
    '1216': 0.031531937232988215,
    '2412': 0.03630587253006263,
    '3045': 0.031531937232988215,
    '4763': 0,
    '6199': 0.04799867405659256,
    '8932': 0.052631578947368425,
  }
  const targets: L4PortfolioPlan['targets'] = {
    '1216': { weight: weights['1216'], current_weight: 0, locked: false, expected_return_gross: 0.011127621359338489 },
    '2412': { weight: weights['2412'], current_weight: weights['2412'], locked: false, expected_return_gross: 0.011516493979862007 },
    '3045': { weight: weights['3045'], current_weight: 0, locked: false, expected_return_gross: 0.01053042411251613 },
    '4763': { weight: 0, current_weight: 0.032162575977647975, locked: false, expected_return_gross: 0.0038640359604869665 },
    '6199': { weight: weights['6199'], current_weight: 0, locked: false, expected_return_gross: 0.012558117026918402 },
    '8932': { weight: weights['8932'], current_weight: 0, locked: false, expected_return_gross: 0.018780079040142363 },
    ...(overrides?.extraTarget ?? {}),
  }
  for (const [sym, t] of Object.entries(overrides?.extraTarget ?? {})) {
    weights[sym] = t.weight
  }
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-12-17',
    plan_id: planId,
    parent_plan_id: null,
    model_checksum: 'b'.repeat(64),
    policy_identity: 'c'.repeat(64),
    nav_at_decision: 945_860,
    account_anchor: {
      order_watermark: 146,
      cash: 850_323.33,
      positions: [{ symbol: '2412', shares: 202 }, { symbol: '4763', shares: 1000 }],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 35_951 },
    },
    weights,
    targets,
    constraints: { exposure_cap: 0.20, name_cap: 0.052631578947368425, min_weight: 0.031531937232988215, max_positions: 5 },
    proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: Object.keys(targets).length },
    opb: { enabled: true, status: 'active', arm_id: 'base' },
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: {
        '4763': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '8932', credit_start: 0, credit_end: 30_421.24472626507 }],
        },
      },
    },
    execution_review: {
      schema: 'paper-daily-review-v1',
      tradeDate: '2026-12-18',
      planId,
      contextHash: 'e'.repeat(64),
      finalizedAtMs: Date.parse('2026-12-18T08:30:00+08:00'),
      weights: { ...weights },
      reasons: Object.fromEntries(Object.keys(weights).map((k) => [k, [] as string[]])),
      revision: overrides?.backfills?.length ? 1 : 0,
      previousHash: null,
      checksum: 'd'.repeat(64),
      ...(overrides?.backfills ? { backfills: overrides.backfills } : {}),
    },
  }
}

function makePlan1218ThreeRules(): L4PortfolioPlan {
  const planId = 'fb2e9240756e33456b1c0164b8ee54dd479e4acd2c478121a37bdc5d6521d395'
  const weights: Record<string, number> = {
    '1216': 0,
    '2412': 0,
    '4763': 0,
    '6199': 0.04706979983287456,
    '2880': 0.17894736842105266,
    '3045': 0.17894736842105266,
    '3293': 0.10083419276865711,
    '8932': 0.17420127055636303,
  }
  const targets: L4PortfolioPlan['targets'] = {
    '1216': { weight: 0, current_weight: 0.03173295488263915, locked: false, expected_return_gross: 0.013735778480475806 },
    '2412': { weight: 0, current_weight: 0.03663168747881614, locked: false, expected_return_gross: 0.013642979350182813 },
    '4763': { weight: 0, current_weight: 0.03253697022440407, locked: false, expected_return_gross: 0.00240102651645091 },
    '6199': { weight: weights['6199'], current_weight: weights['6199'], locked: false, expected_return_gross: 0.012953614283533348 },
    '2880': { weight: weights['2880'], current_weight: 0, locked: false, expected_return_gross: 0.015233821619702555 },
    '3045': { weight: weights['3045'], current_weight: 0, locked: false, expected_return_gross: 0.012714987976811656 },
    '3293': { weight: weights['3293'], current_weight: 0, locked: false, expected_return_gross: 0.012237735256855776 },
    '8932': { weight: weights['8932'], current_weight: 0, locked: false, expected_return_gross: 0.019993091697684335 },
  }
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: '2026-12-18',
    plan_id: planId,
    parent_plan_id: null,
    model_checksum: 'b'.repeat(64),
    policy_identity: 'c'.repeat(64),
    nav_at_decision: 945_669,
    account_anchor: {
      order_watermark: 148,
      cash: 886_274.33,
      positions: [
        { symbol: '1216', shares: 391 },
        { symbol: '2412', shares: 202 },
        { symbol: '4763', shares: 1000 },
        { symbol: '6199', shares: 244 },
      ],
      settlement: { unsettledBuyAmount: 75_802.9, unsettledSellAmount: 0 },
    },
    weights,
    targets,
    constraints: { exposure_cap: 0.68, name_cap: 0.17894736842105266, min_weight: 0.031538258698937706, max_positions: 5 },
    proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: Object.keys(targets).length },
    opb: { enabled: true, status: 'active', arm_id: 'base' },
    sealed_execution: {
      schema_version: 'l4-sealed-execution-v1',
      rotation_mode: 'selected_ready_or_filled',
      expiry: 'retain_until_next_seal',
      exit_rules: {
        '1216': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '8932', credit_start: 0, credit_end: 30_008.867853309035 }],
        },
        '2412': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '8932', credit_start: 30_008.867853309035, credit_end: 64_650.267853309035 }],
        },
        '4763': {
          mode: 'selected_ready_or_filled',
          reason: 'positive_incumbent_conditional_rotation',
          expiry: 'retain_until_next_seal',
          release: 'proportional_v1',
          credits: [{ symbol: '8932', credit_start: 64_650.267853309035, credit_end: 95_419.46785330904 }],
        },
      },
    },
    execution_review: {
      schema: 'paper-daily-review-v1',
      tradeDate: '2026-12-21',
      planId,
      contextHash: 'e'.repeat(64),
      finalizedAtMs: Date.parse('2026-12-21T08:30:00+08:00'),
      weights: { ...weights },
      reasons: Object.fromEntries(Object.keys(weights).map((k) => [k, [] as string[]])),
      revision: 0,
      previousHash: null,
      checksum: 'd'.repeat(64),
    },
  }
}

async function setupLive1221ReadinessFixture(opts?: {
  pooledFallback?: boolean
  bookSpreadWide?: boolean
  simtradeEvent?: boolean
  liveSimtrade503?: boolean
  hardVetoEvent?: boolean
  attentionDays?: string[]
  dispositionBlocked?: boolean
  fill3293?: boolean
}) {
  const f = l4NativeFixture()
  const day = '2026-12-21'
  const prev = '2026-12-18'
  const at = (clock: string) => Date.parse(`${day}T${clock}+08:00`)
  const plan = makePlan1218ThreeRules()
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.ports.nowMs = at('09:20:00')
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  if (opts?.pooledFallback) {
    f.cfg.position.l4Rotation = { pooledFallback: true, simtradeLookbackMinutes: 15, consecutiveAttentionDays: 2 }
    f.kvs.set('trading:config', JSON.stringify(f.cfg))
  }
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(plan.plan_id, prev, plan.policy_identity, 'f'.repeat(64), JSON.stringify(plan))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(plan.plan_id)
  const review = await sealDailyReview({ plan, tradeDate: day, contextHash: 'e'.repeat(64), nowMs: at('08:00:00'), restrictions: [] })
  await persistDailyReview(f.env.PAPER_DB, plan, review, review.finalizedAtMs)
  plan.execution_review = review

  // Seed stocks & price history so correlation/volume validation passes cleanly for 8932.
  const seedDates = Array.from({ length: 25 }, (_, i) => new Date(Date.UTC(2026, 10, 10 + i)).toISOString().slice(0, 10))
  for (const [idx, sym] of ['8932', '1216', '2412', '4763', '6199', '3293'].entries()) {
    f.sqls.core.prepare("INSERT OR REPLACE INTO stocks(id,symbol,name,market,sector) VALUES(?,?,?,'OTC',?)").run(100 + idx, sym, sym, 'S' + idx)
    for (const d of seedDates) {
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(?,?,?,?,?,?,?,?)')
        .run(100 + idx, d, 50, 51, 49, 50 + (idx % 3), 50, 5_000_000)
    }
  }

  // Latch a valid second breakout for 8932 at 09:20 (01:20Z) valid until 09:50 (or 13:20).
  const open = at('09:00:00')
  const bars = [100, 100, 100, 101].flatMap((close, n) =>
    Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60_000, open: close, high: close, low: close, close, volume: 100 })),
  )
  const sig: any = {
    tradeDate: day, nowMs: at('09:20:00'), label: 'start', bars,
    benchmarkBars: bars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100, benchmarkPreviousClose: 100, previousSession: prev,
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.parse(`${prev}T00:00:00Z`) - (59 - i) * 86_400_000).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
    quote: { price: 101, observedAtMs: at('09:20:00') }, limitUp: 110, maxBuyPrice: 103,
    boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
    quoteMaxAgeMs: 90_000, entryDeadlineMs: at('13:20:00'),
  }
  const saved = authorizeSecondBreakout(sig, assessSecondBreakout(sig, atrPriorWarmupFromTrs([0, 0, 0, 0])))
  assert.ok(saved.authorization, 'fixture second breakout authorization must be active')
  await withPaperExecutionScope(f.ports, () => latchSecondBreakout(f.env.PAPER_DB, 1, day, '8932', saved))
  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: day, sourceRecoDate: prev, status: 'ready',
    pendingBuys: [{
      symbol: '8932', name: '8932', signal: 'BUY', confidence: 0.7, ml_entry_price: 100,
      ml_stop_loss: null, ml_target1: null, ml_target2: null, reason: 'fixture',
      watch_points: ['l4_plan:' + plan.plan_id], debate_verdict: 'APPROVE', risk_pct: 0.01, kelly_pct: null,
    }],
  }))

  if (opts?.simtradeEvent) {
    f.sqls.paper.prepare(
      `INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,detail_json,source,created_at)
       VALUES(1,?,'8932','buy','intraday_technical_decision','defer','market_in_call_auction',?,'or15-5m-orl8-20-v1','2026-12-21 01:21:00')`,
    ).run(day, JSON.stringify({ simtrade_active: true }))
  }
  if (opts?.hardVetoEvent) {
    f.sqls.paper.prepare(
      `INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,detail_json,source,created_at)
       VALUES(1,?,'8932','buy','pending_buy','allocator_skip','l4_hard_risk_veto','{}','paper_entry','2026-12-21 01:21:00')`,
    ).run(day)
  }
  for (const attDate of opts?.attentionDays ?? []) {
    f.sqls.market.prepare(
      `INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,lineage_json,active)
       VALUES('8932','attention','TPEX',?,?,'official.tpex_notice',?,?,1)`,
    ).run(attDate, attDate, attDate, JSON.stringify({ announced_date: attDate }))
  }
  if (opts?.dispositionBlocked) {
    f.sqls.market.prepare(
      `INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,lineage_json,active)
       VALUES('8932','disposition','TPEX','2026-12-21','2027-01-05','official.tpex_punish','2026-12-21','{}',1)`,
    ).run()
  }
  if (opts?.fill3293) {
    f.sqls.paper.prepare(
      `INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
       VALUES(1,'3293','buy',100,1000,100142,?,'2026-12-21 01:20:30')`,
    ).run(JSON.stringify({ l4_plan_id: plan.plan_id }))
  }

  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    if (opts?.liveSimtrade503 && (url.includes('/orderbook') || url.includes('/snapshot'))) {
      return Response.json({
        detail: { status: 'empty', errors: { '8932': { status: 'simtrade_active', symbol: '8932', lot_type: 'board_lot', simtrade_active: true } } },
      }, { status: 503 })
    }
    const nowIso = new Date(f.ports.nowMs - 19).toISOString()
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const bid = opts?.bookSpreadWide ? 99.0 : 100.5
    const ask = opts?.bookSpreadWide ? 102.0 : 101.0
    const quote = {
      symbol: '8932', status: 'ok', source_time: nowIso, received_at: nowIso, confirmed_at: nowIso,
      quote_age_ms: 19, source_age_ms: 19, lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100_000,
      bid, ask, bid_prices: [bid, bid - 0.5, bid - 1, bid - 1.5, bid - 2],
      ask_prices: [ask, ask + 0.5, ask + 1, ask + 1.5, ask + 2],
      bid_volume: 10_000, ask_volume: 10_000, bid_volumes: Array(5).fill(10_000), ask_volumes: Array(5).fill(10_000),
    }
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) return Response.json({ data: { '8932': quote } })
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) return Response.json({ data: quote })
    if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
    return Response.json({ status: 'ok', data: {} })
  }

  f.ports.nowMs = at('09:22:10')
  const positions = [
    { symbol: '1216', shares: 391, entry_date: prev },
    { symbol: '2412', shares: 202, entry_date: prev },
    { symbol: '4763', shares: 1000, entry_date: '2026-12-16' },
    { symbol: '6199', shares: 244, entry_date: prev },
    ...(opts?.fill3293 ? [{ symbol: '3293', shares: 100, entry_date: day }] : []),
  ]
  const prices = new Map<string, number>([['1216', 76.9], ['2412', 171], ['4763', 30.8], ['6199', 187], ['8932', 101], ['3293', 1000]])
  const risk = { halt: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.68 } as any
  return { f, day, prev, at, plan, positions, prices, risk }
}

test('T3: KV resolvers (A2 + R2/R3 + B) degrade per-field with warnings, preserve Paper grant digest, and match manifest.json schema', async () => {
  assert.ok(!('l4Rotation' in DEFAULT_TRADING_CONFIG.position), 'DEFAULT_TRADING_CONFIG must omit l4Rotation')
  assert.ok(!('l4UnfillableFeedback' in DEFAULT_TRADING_CONFIG.position), 'DEFAULT_TRADING_CONFIG must omit l4UnfillableFeedback')

  const merged = buildChampionTradingConfig({})
  assert.ok(!('l4Rotation' in merged.position))
  assert.ok(!('l4UnfillableFeedback' in merged.position))
  const baselineHash = await computeConfigHash(merged)
  assert.equal(await computeConfigHash(buildChampionTradingConfig({ position: {} })), baselineHash)

  assert.deepEqual(resolveL4RotationConfig(merged), {
    values: { pooledFallback: false, simtradeLookbackMinutes: 15, consecutiveAttentionDays: 2 },
    warnings: [],
  })
  assert.deepEqual(resolveL4UnfillableFeedbackConfig(merged), {
    values: { enabled: false, consecutiveSessions: 2, blockSessions: 3 },
    warnings: [],
  })

  const validCfg = buildChampionTradingConfig({
    position: {
      maxPositions: 5,
      l4Rotation: { pooledFallback: true, simtradeLookbackMinutes: 20, consecutiveAttentionDays: 3 },
      l4UnfillableFeedback: { enabled: true, consecutiveSessions: 3, blockSessions: 5 },
    },
    exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
  })
  assert.deepEqual(validateTradingConfig(validCfg), [])
  assert.deepEqual(resolveL4RotationConfig(validCfg), {
    values: { pooledFallback: true, simtradeLookbackMinutes: 20, consecutiveAttentionDays: 3 },
    warnings: [],
  })

  const badRotCases = [
    { raw: 'bad', field: 'position.l4Rotation', expected: { pooledFallback: false, simtradeLookbackMinutes: 15, consecutiveAttentionDays: 2 } },
    { raw: { pooledFallback: 'true', simtradeLookbackMinutes: 25 }, field: 'position.l4Rotation.pooledFallback', expected: { pooledFallback: false, simtradeLookbackMinutes: 25, consecutiveAttentionDays: 2 } },
    { raw: { pooledFallback: true, simtradeLookbackMinutes: 0 }, field: 'position.l4Rotation.simtradeLookbackMinutes', expected: { pooledFallback: true, simtradeLookbackMinutes: 15, consecutiveAttentionDays: 2 } },
    { raw: { pooledFallback: true, consecutiveAttentionDays: 11 }, field: 'position.l4Rotation.consecutiveAttentionDays', expected: { pooledFallback: true, simtradeLookbackMinutes: 15, consecutiveAttentionDays: 2 } },
    { raw: { pooledFallback: true, unknownKnob: 1 }, field: 'position.l4Rotation.unknownKnob', expected: { pooledFallback: true, simtradeLookbackMinutes: 15, consecutiveAttentionDays: 2 } },
  ]
  for (const tc of badRotCases) {
    const cfg = buildChampionTradingConfig({
      position: { maxPositions: 5, l4Rotation: tc.raw as any },
      exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
    })
    assert.deepEqual(validateTradingConfig(cfg), [])
    const res = resolveL4RotationConfig(cfg)
    assert.deepEqual(res.values, tc.expected)
    assert.ok(res.warnings.some((w) => w.field === tc.field), JSON.stringify(res.warnings))
  }

  const badFeedbackCases = [
    { raw: 123, field: 'position.l4UnfillableFeedback', expected: { enabled: false, consecutiveSessions: 2, blockSessions: 3 } },
    { raw: { enabled: 'yes', consecutiveSessions: 4, blockSessions: 6 }, field: 'position.l4UnfillableFeedback.enabled', expected: { enabled: false, consecutiveSessions: 4, blockSessions: 6 } },
    { raw: { enabled: true, consecutiveSessions: 0, blockSessions: 5 }, field: 'position.l4UnfillableFeedback.consecutiveSessions', expected: { enabled: true, consecutiveSessions: 2, blockSessions: 5 } },
    { raw: { enabled: true, consecutiveSessions: 3, blockSessions: 11 }, field: 'position.l4UnfillableFeedback.blockSessions', expected: { enabled: true, consecutiveSessions: 3, blockSessions: 3 } },
  ]
  for (const tc of badFeedbackCases) {
    const cfg = buildChampionTradingConfig({
      position: { maxPositions: 5, l4UnfillableFeedback: tc.raw as any },
      exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
    })
    assert.deepEqual(validateTradingConfig(cfg), [])
    const res = resolveL4UnfillableFeedbackConfig(cfg)
    assert.deepEqual(res.values, tc.expected)
    assert.ok(res.warnings.some((w) => w.field === tc.field))
  }

  const manifest = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
  const rotManifest = manifest.keys['trading:config'].fields['position.l4Rotation']
  const fbManifest = manifest.keys['trading:config'].fields['position.l4UnfillableFeedback']
  assert.deepEqual(rotManifest.default, L4_ROTATION_CONFIG_DEFAULTS)
  assert.deepEqual(fbManifest.default, L4_UNFILLABLE_FEEDBACK_DEFAULTS)
  assert.equal('value' in rotManifest, false)
  assert.equal('value' in fbManifest, false)
})

test('T1 + F7 (M1 & M2 killers): 12/18 halt=false prod path, 11:09/11:16, switch-off snapshot, 8932 partial-fill reservation deduction, and ① backfill', async () => {
  const f = l4NativeFixture()
  const plan = makePlan1217For1218()
  const day = '2026-12-18'
  const at = (clock: string) => Date.parse(`${day}T${clock}:00+08:00`)
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))

  const insertBuy = (sym: string, shares: number, price: number, utcTs: string, planId = plan.plan_id) => {
    f.sqls.paper.prepare(
      `INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
       VALUES(1,?,'buy',?,?,?,?,?)`,
    ).run(sym, shares, price, shares * price + 42, JSON.stringify({ l4_plan_id: planId }), utcTs)
  }

  // F7 M1 killer: prod path uses halt=false, owner=or15-5m-orl8-20-v1, and 8932 has no_entry_authorization -> reaches readiness applyPooledFallback!
  const riskLive = {
    halt: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.20,
  } as any
  const prices = new Map<string, number>([['4763', 30.5], ['2412', 170], ['1216', 76.9], ['6199', 187], ['8932', 45]])
  const cfgOn = { ...f.cfg, position: { ...f.cfg.position, l4Rotation: { pooledFallback: true } } }
  const cfgOff = { ...f.cfg, position: { ...f.cfg.position, l4Rotation: { pooledFallback: false } } }
  const basePositions = [
    { symbol: '2412', shares: 202, entry_date: '2026-12-15' },
    { symbol: '4763', shares: 1000, entry_date: '2026-12-16' },
  ]

  try {
    // 12/17-like zero fills under halt=false: coverage=0.
    f.ports.nowMs = at('11:00')
    const zeroOn = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: basePositions, prices, nav: plan.nav_at_decision, cfg: cfgOn, risk: riskLive,
    }))).result
    assert.equal(zeroOn.satisfied, false)
    assert.equal(zeroOn.coverage, 0)
    assert.equal(zeroOn.reason, 'sealed_selected_entry_readiness')
    assert.deepEqual(zeroOn.pooled, [])
    assert.equal(zeroOn.pooled_enabled, true)

    // 12/18 11:09 — 1216 fills 391 @ 76.9 (30,067.9 < 30,421.24) -> coverage ~0.9884 -> 0 shares.
    insertBuy('1216', 391, 76.9, '2026-12-18 03:09:31')
    const pos1109 = [...basePositions, { symbol: '1216', shares: 391, entry_date: day }]
    f.ports.nowMs = at('11:09')

    const snapAbsent = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: pos1109, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk: riskLive,
    }))).result
    const snapFalse = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: pos1109, prices, nav: plan.nav_at_decision, cfg: cfgOff, risk: riskLive,
    }))).result
    assert.deepEqual(snapFalse, snapAbsent)
    assert.equal('pooled' in snapAbsent, false)
    assert.equal('pooled_enabled' in snapAbsent, false)

    const gate1109 = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions: pos1109, prices, nav: plan.nav_at_decision, cfg: cfgOn, risk: riskLive,
    }))).result
    assert.equal(gate1109.satisfied, false)
    assert.ok(gate1109.coverage > 0.988 && gate1109.coverage < 0.989)
    assert.equal(l4TargetExitShares({
      plan, symbol: '4763', shares: 1000, originalShares: 1000, price: 30.5, nav: plan.nav_at_decision,
      minTradeValue: 30_000, rotationSatisfied: gate1109.satisfied, rotationCoverage: gate1109.coverage,
    }), 0)

    // 12/18 11:16 — 6199 fills 244 @ 187 (45,628) -> halt=false readiness path releases 1000 shares of 4763!
    insertBuy('6199', 244, 187, '2026-12-18 03:16:26')
    const pos1116 = [...pos1109, { symbol: '6199', shares: 244, entry_date: day }]
    f.ports.nowMs = at('11:16')
    const onEvents: any[] = []
    const decOn1116 = (await withPaperExecutionScope(f.ports, () => evaluateL4ExitDecision(f.env, {
      tradeDate: day, symbol: '4763', shares: 1000, originalShares: 1000, currentPrice: 30.5,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions: pos1116, prices, cfg: cfgOn, risk: riskLive,
      recordEvent: async (_env, evt) => { onEvents.push(evt) },
    }))).result
    assert.ok(decOn1116)
    assert.equal(decOn1116.action, 'full_sell')
    assert.equal(decOn1116.sellShares, 1000)
    assert.equal(decOn1116.authorizationExpiresAtMs, undefined, 'confirmed-fill pooled release must not carry an expiry deadline')
    assert.equal(onEvents[0].detail.pooled_enabled, true)
    assert.equal(onEvents[0].detail.pooled[0].leg, '6199')
  } finally {
    f.close()
  }

  // F7 M2 killer: 8932 fills 50k on 3-rule plan (1216 [0,30k], 2412 [30k,64.65k], 4763 [64.65k,95.42k]).
  // 8932 maxSealedEnd = 95,419.47 -> remainingByLeg['8932'] = max(0, 50k - 95.42k) = 0!
  // 4763 MUST receive 0 pooled credit from 8932 (kills removing `confirmedFill - reserved` deduction!).
  const plan3 = makePlan1218ThreeRules()
  const rules3 = plan3.sealed_execution!.exit_rules
  const partial8932 = pooledRotationAllocation(plan3, rules3, { '8932': 50_000 })
  assert.equal(partial8932['1216'].primaryCoverage, 1)
  assert.ok(partial8932['2412'].primaryCoverage > 0.57 && partial8932['2412'].primaryCoverage < 0.58)
  assert.equal(partial8932['4763'].primaryCoverage, 0)
  assert.equal(partial8932['4763'].pooledAmount, 0, '4763 must NOT reuse 8932 reserved primary fill!')
  assert.equal(partial8932['4763'].totalCoverage, 0)

  // Only once another leg (3293) confirms a 40k fill does 4763 get covered (and 2412 gets remainder).
  const with3293 = pooledRotationAllocation(plan3, rules3, { '8932': 50_000, '3293': 40_000 })
  assert.equal(with3293['4763'].totalCoverage, 1)
  assert.equal(with3293['4763'].pooled[0].leg, '3293')
  assert.ok(Math.abs(with3293['2412'].pooledAmount - (40_000 - with3293['4763'].pooledAmount)) < 1e-4)

  // ① Backfill toSymbol inclusion check.
  const bfPlan = makePlan1217For1218({
    extraTarget: { '2330': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.015 } },
    backfills: [{ fromSymbol: '8932', toSymbol: '2330', weight: 0.05, cutoff: '10:30', expectedReturnGross: 0.015, roundTripCost: 0.0037125, atMs: Date.parse('2026-12-18T10:30:00+08:00') }],
  })
  assert.ok(pooledRotationLegSymbols(bfPlan).includes('2330'))
})

test('F1 (R0 12/21 id 229614 replay): sell deadline uses auth deadline (not 1-2s book age), pre-commit gate recheck guards D1 write, and A2 confirmed fills omit deadline', async () => {
  const { f, day, at, plan, positions, prices, risk } = await setupLive1221ReadinessFixture({ pooledFallback: true })
  try {
    // Gate runs at 09:22:10 (01:22:10Z) with 19ms book age.
    // Previously validUntilMs was 09:22:11.985 (~1.5s), causing 09:22:15 sell to throw paper_sell_submission_window_expired.
    const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '1216', reduceShares: 391, positions, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk,
    }))).result
    assert.equal(gate.satisfied, true)
    assert.ok(gate.validUntilMs! >= at('09:50:00'), `validUntilMs must be authorization deadline (>=09:50), not 1-2s book age; got ${new Date(gate.validUntilMs!).toISOString()}`)

    // Shadow finishes 5 seconds later at 09:22:15 (01:22:15Z): pre-commit recheck passes AND executePaperSellBatch succeeds!
    f.ports.nowMs = at('09:22:15')
    f.sqls.paper.prepare(`INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date) VALUES(1,'1216','1216',391,76.9,76.9,'2026-12-18')`).run()
    const preCommitOk = (await withPaperExecutionScope(f.ports, () => recheckL4RotationBeforeSell(f.env, {
      tradeDate: day, symbol: '1216', shares: 391, originalShares: 391, sellShares: 391, currentPrice: 76.9,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan,
      decision: { action: 'full_sell', sellShares: 391, reason: `[L4Target] plan=${plan.plan_id};target=0`, authorizationExpiresAtMs: gate.validUntilMs },
      positions, prices, cfg: f.cfg, risk,
    }))).result
    assert.equal(preCommitOk.proceed, true)
    const orderId = (await withPaperExecutionScope(f.ports, () => executePaperSellBatch(
      f.env,
      [
        f.env.PAPER_DB.prepare("DELETE FROM paper_positions WHERE account_id=1 AND symbol='1216'"),
        f.env.PAPER_DB.prepare("INSERT INTO paper_orders(account_id,symbol,name,side,shares,price,commission,tax,total_cost,source,note) VALUES(1,'1216','1216','sell',391,76.9,43,90,29934.9,'intraday_exit','{}')"),
      ],
      '1216', 29934.9, preCommitOk.notAfterMs,
    ))).result
    assert.ok(orderId > 0, 'sell at 01:22:15 (5s after gate) must commit without paper_sell_submission_window_expired')

    // Pre-commit recheck unsatisfied OR throwing -> returns proceed=false, emits audit event, NEVER throws!
    const recheckEvents: any[] = []
    const unsat = await recheckL4RotationBeforeSell(f.env, {
      tradeDate: day, symbol: '1216', shares: 391, originalShares: 391, sellShares: 391, currentPrice: 76.9,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan,
      decision: { action: 'full_sell', sellShares: 391, reason: `[L4Target] plan=${plan.plan_id};target=0` },
      positions, prices, cfg: f.cfg, risk,
      checkGate: async () => ({ satisfied: false, coverage: 0, reason: 'simtrade_or_call_auction' }),
      recordEvent: async (_env, evt) => { recheckEvents.push(evt) },
    })
    assert.equal(unsat.proceed, false)
    assert.equal(recheckEvents[0].reason, 'l4_rotation_pre_commit_recheck_unsatisfied')

    const threw = await recheckL4RotationBeforeSell(f.env, {
      tradeDate: day, symbol: '1216', shares: 391, originalShares: 391, sellShares: 391, currentPrice: 76.9,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan,
      decision: { action: 'full_sell', sellShares: 391, reason: `[L4Target] plan=${plan.plan_id};target=0` },
      positions, prices, cfg: f.cfg, risk,
      checkGate: async () => { throw new Error('d1_glitch') },
      recordEvent: async (_env, evt) => { recheckEvents.push(evt) },
    })
    assert.equal(threw.proceed, false)
    assert.equal(recheckEvents[1].reason, 'l4_rotation_pre_commit_recheck_failed')
  } finally {
    f.close()
  }

  // A2 deadline rule: 8932 has preparedGross (partial) AND 3293 confirmed fill covers 100% -> validUntilMs MUST be omitted!
  const fPool = await setupLive1221ReadinessFixture({ pooledFallback: true, fill3293: true })
  try {
    // 4763 needs 30,769.2; 3293 filled 100k -> confirmed fills alone cover 100% of 4763 -> validUntilMs must be undefined!
    const gate4763 = (await withPaperExecutionScope(fPool.f.ports, () => checkL4RotationGate(fPool.f.env, {
      plan: fPool.plan, symbol: '4763', reduceShares: 1000,
      positions: fPool.positions, prices: fPool.prices, nav: fPool.plan.nav_at_decision, cfg: fPool.f.cfg, risk: fPool.risk,
    }))).result
    assert.equal(gate4763.satisfied, true)
    assert.equal(gate4763.validUntilMs, undefined, 'when confirmed pooled fills cover 100%, validUntilMs must be undefined')
  } finally {
    fPool.f.close()
  }
})

test('F9 (R0 M1/M2 killer): pollIntradayStopLoss E2E full_sell & partial_sell replay 12/21 01:22:10->01:22:15 and block commit when recheck fails mid-tick', async () => {
  async function runPollE2E(mode: 'full_sell' | 'partial_sell', midTickSimtrade: boolean) {
    const setup = await setupLive1221ReadinessFixture({ pooledFallback: false })
    const { f, day, prev, at, plan, risk } = setup
    try {
      const l3 = {
        artifact_id: 'l3-fixture',
        cohort_id: 'cohort-fixture',
        payload_checksum: 'a'.repeat(64),
        base_artifact_set_checksum: 'b'.repeat(64),
      }
      ;(plan as any).execution_scope = 'private_research'
      ;(plan as any).l3_identity = l3
      f.ports.allocateL4Private = async () => { throw new Error('unused') }
      useV2PrivatePolicy(f.cfg, {
        schema_version: 'l4-distribution-v1',
        feature_schema: 'full-l3-30-all-available-signals-v3',
        model_checksum: plan.model_checksum,
        l3_identity: l3,
      })
      f.cfg.position.fillSlippageTicks = 0
      f.kvs.set('trading:config', JSON.stringify(f.cfg))
      invalidateConfigCache()
      f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
      f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)')
        .run(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum)
      // Ensure getPrevTradingDay(coreDb, KV) resolves to 2026-12-18 (plan.signal_date)
      // and 1216 prior close matches 76.9 so live shadow price-band check passes cleanly.
      f.sqls.core.exec("INSERT OR REPLACE INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-12-18',30000,10,'green')")
      f.sqls.market.prepare('INSERT OR REPLACE INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(101,?,76.9,77.5,76.5,76.9,76.9,5000000)').run(prev)

      const initialShares = mode === 'full_sell' ? 391 : 2000
      if (mode === 'partial_sell') {
        // NAV ~ 945,669: 2000 shares * 76.9 = 153,800 (~15.4%); target weight 0.0769 -> 1000 shares -> partial_sell 1000 shares!
        plan.weights['3045'] = 0
        plan.targets['3045'].weight = 0
        plan.weights['1216'] = 0.0769
        plan.targets['1216'].weight = 0.0769
        plan.targets['1216'].current_weight = 0.1538
        plan.constraints.exposure_cap = 0.80
        plan.account_anchor!.positions = plan.account_anchor!.positions.map((p) =>
          p.symbol === '1216' ? { ...p, shares: initialShares } : p,
        )
        plan.sealed_execution!.exit_rules = {
          '1216': {
            ...plan.sealed_execution!.exit_rules['1216'],
            credits: [{ symbol: '8932', credit_start: 0, credit_end: 76_900 }],
          },
        }
      }
      // Update persisted plan & review so readL4PortfolioPlan(env) loads the exact execution_scope/l3_identity/weights!
      f.sqls.paper.prepare('UPDATE l4_portfolio_plans_v1 SET payload_json=? WHERE plan_id=?')
        .run(JSON.stringify(plan), plan.plan_id)
      f.sqls.paper.prepare('DELETE FROM paper_daily_plan_heads_v1 WHERE account_id=1 AND trade_date=?').run(day)
      f.sqls.paper.prepare('DELETE FROM paper_daily_plan_reviews_v1 WHERE account_id=1 AND trade_date=?').run(day)
      const review = await sealDailyReview({ plan, tradeDate: day, contextHash: 'e'.repeat(64), nowMs: at('08:00:00'), restrictions: [] })
      await persistDailyReview(f.env.PAPER_DB, plan, review, review.finalizedAtMs)
      plan.execution_review = review

      // Seed 1216 holding (and enough cash so NAV matches plan.nav_at_decision ~ 1,000,000).
      const cashNeeded = Math.round(plan.nav_at_decision - initialShares * 76.9)
      f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(cashNeeded, cashNeeded)
      f.sqls.paper.prepare(
        `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,highest_since_entry,original_shares)
         VALUES(1,'1216','1216',?,76.9,76.9,?,60,80,?)`,
      ).run(initialShares, prev, initialShares)

      // Fire the mid-tick hook AFTER evaluateL4ExitDecision passes at 01:22:10 and fetchFreshPositionExitBooks
      // completes cleanly for 1216, right when execution shadow / pre-commit recheck runs (01:22:15, replaying id 229614)!
      let saw8932GateFetch = false
      let saw1216FreshExitBook = false
      let midTickHookFired = false
      const mkBook = (sym: string, px: number, isOdd: boolean) => {
        const nowIso = new Date(paperExecutionNow() - 19).toISOString()
        const bid = px
        const ask = px + 0.5
        return {
          symbol: sym, status: 'ok', source_time: nowIso, received_at: nowIso, confirmed_at: nowIso,
          quote_age_ms: 19, source_age_ms: 19,
          lot_type: isOdd ? 'odd_lot' : 'board_lot',
          volume_unit: isOdd ? 'shares' : 'lots',
          last: px, price: px, open: px, high: px, low: px, reference_price: px, total_volume: 100_000,
          bid, ask, bid_prices: [bid, bid - 0.5, bid - 1, bid - 1.5, bid - 2],
          ask_prices: [ask, ask + 0.5, ask + 1, ask + 1.5, ask + 2],
          bid_volume: 10_000, ask_volume: 10_000,
          bid_volumes: Array(5).fill(10_000), ask_volumes: Array(5).fill(10_000),
        }
      }
      const origPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
      ;(f.env.PAPER_DB as any).prepare = (sql: string) => {
        if (saw1216FreshExitBook && !midTickHookFired && (sql.includes('execution_shadow') || sql.includes('l4_replan_outbox_v1'))) {
          midTickHookFired = true
          // Replay 12/21 id 229614: 5 seconds elapse between gate (01:22:10) and shadow/commit (01:22:15)!
          advancePaperExecutionClock(at('09:22:15'))
          if (midTickSimtrade) {
            // 8932 enters call auction/simtrade AFTER initial gate passed, BEFORE D1 commit!
            f.sqls.paper.prepare(
              `INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,detail_json,source,created_at)
               VALUES(1,?,'8932','buy','intraday_technical_decision','defer','market_in_call_auction',?,'or15-5m-orl8-20-v1','2026-12-21 01:22:14')`,
            ).run(day, JSON.stringify({ simtrade_active: true }))
          }
        }
        return origPrepare(sql)
      }
      f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input)
        const bodyText = String(init?.body ?? '')
        const isOdd = url.includes('lot_type=odd_lot') || bodyText.includes('odd_lot')
        if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
        const wants1216 = url.includes('1216') || bodyText.includes('1216')
        const wants8932 = url.includes('8932') || bodyText.includes('8932')
        if (wants8932) saw8932GateFetch = true
        if (wants1216 && saw8932GateFetch && (url.includes('orderbook') || url.includes('snapshot') || url.includes('quote'))) {
          saw1216FreshExitBook = true
        }
        const nowIso = new Date(paperExecutionNow() - 19).toISOString()
        const data: Record<string, any> = {}
        if (wants1216 || !wants8932) data['1216'] = mkBook('1216', 76.9, isOdd)
        if (wants8932) {
          data['8932'] = {
            symbol: '8932', status: 'ok', source_time: nowIso, received_at: nowIso, confirmed_at: nowIso,
            quote_age_ms: 19, source_age_ms: 19,
            lot_type: isOdd ? 'odd_lot' : 'board_lot',
            volume_unit: isOdd ? 'shares' : 'lots',
            last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100_000,
            bid: 100.5, ask: 101,
            bid_prices: [100.5, 100, 99.5, 99, 98.5],
            ask_prices: [101, 101.5, 102, 102.5, 103],
            bid_volume: 10_000, ask_volume: 10_000,
            bid_volumes: Array(5).fill(10_000), ask_volumes: Array(5).fill(10_000),
          }
        }
        if (url.includes('/orderbook/') || url.includes('/snapshot/')) {
          const single = wants8932 ? data['8932'] : data['1216']
          return Response.json({ data: single })
        }
        return Response.json({ data })
      }

      f.ports.nowMs = at('09:22:10')
      await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, risk))
      assert.equal(midTickHookFired, true, `${mode} pollIntradayStopLoss must reach fresh exit book & pre-commit path`)

      const sellOrders = f.sqls.paper.prepare("SELECT shares, price FROM paper_orders WHERE symbol='1216' AND side='sell'").all() as Array<{ shares: number; price: number }>
      const posRow = f.sqls.paper.prepare("SELECT shares FROM paper_positions WHERE symbol='1216'").get() as { shares: number } | undefined
      const unsatEvents = f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE symbol='1216' AND reason='l4_rotation_pre_commit_recheck_unsatisfied'").all()

      if (midTickSimtrade) {
        assert.equal(sellOrders.length, 0, `${mode} MUST NOT commit sell when pre-commit recheck detects mid-tick simtrade (kills M1/M2)`)
        assert.equal(posRow?.shares, initialShares, `${mode} position shares must remain untouched when recheck blocks`)
        assert.equal(unsatEvents.length, 1, `${mode} must emit 1 l4_rotation_pre_commit_recheck_unsatisfied event`)
      } else {
        const allEv = f.sqls.paper.prepare('SELECT symbol, event_type, status, reason, detail_json FROM paper_execution_events ORDER BY id').all()
        assert.equal(sellOrders.length, 1, `${mode} 12/21 01:22:10->01:22:15 replay MUST fill 1 sell order; events=${JSON.stringify(allEv)}`)
        if (mode === 'full_sell') {
          assert.equal(sellOrders[0].shares, 391)
          assert.equal(posRow, undefined, 'full_sell must close 1216 position')
        } else {
          assert.ok(sellOrders[0].shares > 0 && sellOrders[0].shares < initialShares, `partial_sell must reduce partial shares, got ${sellOrders[0].shares}`)
          assert.equal(posRow?.shares, initialShares - sellOrders[0].shares)
        }
      }
    } finally {
      f.close()
    }
  }

  await runPollE2E('full_sell', false)
  await runPollE2E('full_sell', true)
  await runPollE2E('partial_sell', false)
  await runPollE2E('partial_sell', true)
})

test('F10 (R2 prod forbidden_buys wiring): intraday l4_replan_outbox_v1 veto blocks evaluateL4ExitDecision & recheckL4RotationBeforeSell without manual forbiddenBuys', async () => {
  const { f, day, plan, positions, prices, risk } = await setupLive1221ReadinessFixture()
  try {
    // Baseline: without replan veto, evaluateL4ExitDecision approves 1216 sell because 8932 is ready.
    const baseline = (await withPaperExecutionScope(f.ports, () => evaluateL4ExitDecision(f.env, {
      tradeDate: day, symbol: '1216', shares: 391, originalShares: 391, currentPrice: 76.9,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions, prices, cfg: f.cfg, risk,
    }))).result
    assert.ok(baseline && baseline.sellShares === 391, 'baseline without veto must approve 1216 sell')

    // Insert an active intraday replan veto on 8932 (prod path via requestL4Replan -> l4_replan_outbox_v1).
    await withPaperExecutionScope(f.ports, () => requestL4Replan(f.env, plan.plan_id, ['8932'], 'intraday_veto_8932'))

    // Call evaluateL4ExitDecision WITHOUT passing forbiddenBuys manually: prod wiring MUST load veto & block!
    const blockedEvents: any[] = []
    const blocked = (await withPaperExecutionScope(f.ports, () => evaluateL4ExitDecision(f.env, {
      tradeDate: day, symbol: '1216', shares: 391, originalShares: 391, currentPrice: 76.9,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan, riskDecision: null,
      positionDecision: { action: 'hold', reason: 'hold' } as any,
      positions, prices, cfg: f.cfg, risk,
      recordEvent: async (_env, evt) => { blockedEvents.push(evt) },
    }))).result
    assert.equal(blocked, null, 'evaluateL4ExitDecision must load intraday replan veto and return null (kills F10/M17)')
    assert.equal(blockedEvents[0]?.detail?.skip_stage, 'forbidden_buy')

    // Call recheckL4RotationBeforeSell WITHOUT passing forbiddenBuys manually: must also block!
    const recheckBlocked = (await withPaperExecutionScope(f.ports, () => recheckL4RotationBeforeSell(f.env, {
      tradeDate: day, symbol: '1216', shares: 391, originalShares: 391, sellShares: 391, currentPrice: 76.9,
      l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan,
      decision: { action: 'full_sell', sellShares: 391, reason: `[L4Target] plan=${plan.plan_id};target=0` },
      positions, prices, cfg: f.cfg, risk,
    }))).result
    assert.equal(recheckBlocked.proceed, false, 'recheckL4RotationBeforeSell must also load intraday replan veto and block')
  } finally {
    f.close()
  }
})

test('F2 (R0b 12/21 tick isolation): per-holding throw logs error event and continues to evaluate next holding without aborting pollIntradayStopLoss', async () => {
  const f = l4NativeFixture()
  const day = '2026-12-21'
  const at = (clock: string) => Date.parse(`${day}T${clock}+08:00`)
  f.ports.nowMs = at('09:22:10')
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.sqls.paper.prepare(
    `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,highest_since_entry)
     VALUES(1,'1216','1216',391,80,80,'2026-12-18',70,80),
           (1,'2412','2412',202,170,170,'2026-12-18',155,170)`,
  ).run()
  f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
    const url = String(input)
    const isOddLot = url.includes('odd_lot')
    const nowIso = new Date(f.ports.nowMs - 50).toISOString()
    const mk = (sym: string, px: number) => ({
      symbol: sym, status: 'ok', source_time: nowIso, received_at: nowIso, confirmed_at: nowIso,
      quote_age_ms: 50, source_age_ms: 50,
      lot_type: isOddLot ? 'odd_lot' : 'board_lot',
      volume_unit: isOddLot ? 'shares' : 'lots',
      last: px, price: px, open: px, high: px, low: px, reference_price: px, total_volume: 50_000,
      bid: px - 0.5, ask: px, bid_prices: [px - 0.5, px - 1, px - 1.5, px - 2, px - 2.5],
      ask_prices: [px, px + 0.5, px + 1, px + 1.5, px + 2],
      bid_volumes: Array(5).fill(1000), ask_volumes: Array(5).fill(1000),
    })
    if (url.includes('/snapshots') || url.includes('/quotes') || url.includes('/orderbooks')) {
      return Response.json({ data: { '1216': mk('1216', 82), '2412': mk('2412', 175) } })
    }
    return Response.json({ status: 'ok', data: {} })
  }

  // Inject a DB failure ONLY when persisting 1216 inside the holding loop; 2412 must still run cleanly!
  const origPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
  let injected1216 = false
  ;(f.env.PAPER_DB as any).prepare = (sql: string) => {
    const stmt = origPrepare(sql)
    if (sql.includes('UPDATE paper_positions') && !injected1216) {
      const origBind = stmt.bind.bind(stmt)
      return {
        ...stmt,
        bind: (...args: any[]) => {
          if (args.includes('1216') && !injected1216) {
            injected1216 = true
            return {
              ...origBind(...args),
              run: async () => { throw new Error('simulated_1216_holding_throw') },
            }
          }
          return origBind(...args)
        },
      }
    }
    return stmt
  }

  try {
    const pollRes = (await withPaperExecutionScope(f.ports, () => pollIntradayStopLoss(f.env, {
      halt: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.68,
    } as any))).result
    assert.equal(pollRes.positions, 2)
    assert.equal(injected1216, true, '1216 throw must have been injected')
    const errEvents = f.sqls.paper.prepare(
      "SELECT symbol, status, reason, detail_json FROM paper_execution_events WHERE reason='intraday_exit_holding_exception'",
    ).all() as Array<{ symbol: string; status: string; reason: string; detail_json: string }>
    assert.equal(errEvents.length, 1)
    assert.equal(errEvents[0].symbol, '1216')
    assert.equal(errEvents[0].status, 'error')
    assert.match(JSON.parse(errEvents[0].detail_json).error, /simulated_1216_holding_throw/)
    // Verify 2412 STILL ran its hold update in D1 in the exact same tick!
    const pos2412 = f.sqls.paper.prepare("SELECT highest_since_entry FROM paper_positions WHERE symbol='2412'").get() as { highest_since_entry: number }
    assert.equal(pos2412.highest_since_entry, 175, 'holding #2 (2412) must still be evaluated in the same tick after 1216 throws')
  } finally {
    ;(f.env.PAPER_DB as any).prepare = origPrepare
    f.close()
  }

  // Full runIntradayCheck 12/21 tick replay:
  // Part A (Card #953 F1 / SPEC Rule ②): unreadable holdings MUST throw ExitPreconditionUnreadableError
  // and HALT new-buy evaluation (0 intraday_technical_decision rows for 8932)!
  const seedTick1221 = async () => {
    const tick = await setupLive1221ReadinessFixture({ liveSimtrade503: true })
    tick.f.sqls.paper.prepare(
      `INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date,initial_stop,highest_since_entry)
       VALUES(1,'1216','1216',391,80,80,'2026-12-18',70,80),
             (1,'2412','2412',202,170,170,'2026-12-18',155,170)`,
    ).run()
    // Seed adaptive params, regime, market risk, and active8 pointer so checkCircuitBreakers passes cleanly.
    tick.f.kvs.set('ml:adaptive_params', JSON.stringify({
      ...DEFAULT_ADAPTIVE_PARAMS,
      recent_accuracy_30d: 0.6,
      computed_at: '2026-12-18T14:40:00+08:00',
      provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
    }))
    tick.f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({
      label: 'bull_market', runDate: '2026-12-18', computedAt: '2026-12-18T14:00:00Z',
    })))
    tick.f.sqls.core.exec("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-12-18',30000,10,'green'),('2026-12-17',30000,10,'green')")
    tick.f.sqls.market.exec(
      `INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-12-18',.6,60);
       INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at)
         VALUES('2026-12-18','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-12-18T14:00:00Z');`,
    )
    tick.f.seedRiskQuality('2026-12-18')
    tick.f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
    tick.f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').run('l3-fixture', 'cohort-fixture', 'a'.repeat(64), 'b'.repeat(64))
    return tick
  }

  const tickHoldingsFail = await seedTick1221()
  try {
    const origPrep = tickHoldingsFail.f.env.PAPER_DB.prepare.bind(tickHoldingsFail.f.env.PAPER_DB)
    let injectedHoldingsThrow = false
    ;(tickHoldingsFail.f.env.PAPER_DB as any).prepare = (sql: string) => {
      if (!injectedHoldingsThrow && sql.includes('AS entry_order_note')) {
        injectedHoldingsThrow = true
        return {
          bind: () => ({ all: async () => { throw new Error('simulated_holdings_unreadable') } }),
        }
      }
      return origPrep(sql)
    }
    try {
      await assert.rejects(
        () => withPaperExecutionScope(tickHoldingsFail.f.ports, () => runIntradayCheck(tickHoldingsFail.f.env)),
        (err: unknown) => err instanceof ExitPreconditionUnreadableError && err.code === 'holdings_unreadable',
        'SPEC Rule ②: unreadable holdings must throw ExitPreconditionUnreadableError instead of proceeding to new buys',
      )
    } finally {
      ;(tickHoldingsFail.f.env.PAPER_DB as any).prepare = origPrep
    }
    assert.equal(injectedHoldingsThrow, true, 'holdings read throw must have been injected')
    const haltedBuyDecisions = tickHoldingsFail.f.sqls.paper.prepare(
      "SELECT symbol, event_type, reason FROM paper_execution_events WHERE symbol='8932' AND event_type='intraday_technical_decision'",
    ).all() as Array<{ symbol: string; event_type: string; reason: string }>
    assert.equal(haltedBuyDecisions.length, 0, '8932 new-buy evaluation MUST NOT run when holdings are unreadable')
  } finally {
    tickHoldingsFail.f.close()
  }

  // Part B (board#802 tick isolation): a NON-holdings / NON-price failure inside pollIntradayStopLoss
  // (e.g., transient cash balance read failure after holdings & quotes succeeded) is still isolated
  // by board#802 so new-buy evaluation for 8932 still runs in the same minute tick!
  const tickOtherErr = await seedTick1221()
  try {
    let sawHoldingsRead = false
    let injectedNonPreconditionThrow = false
    // Supply valid broker quotes for held 1216 & 2412 ONLY while pollIntradayStopLoss runs,
    // so holdings + prices preconditions BOTH pass and pollIntradayStopLoss reaches SELECT cash FROM paper_accounts!
    const origFetch = tickOtherErr.f.ports.fetchFrozen
    tickOtherErr.f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      const bodyStr = String(init?.body ?? '')
      const isHeldQuoteReq =
        !injectedNonPreconditionThrow &&
        (url.includes('/snapshots') || url.includes('/quotes') || url.includes('/orderbook')) &&
        (url.includes('1216') || bodyStr.includes('1216') || url.includes('2412') || bodyStr.includes('2412'))
      if (isHeldQuoteReq) {
        const nowIso = new Date(tickOtherErr.f.ports.nowMs - 50).toISOString()
        const mk = (sym: string, px: number) => ({
          symbol: sym, status: 'ok', source_time: nowIso, received_at: nowIso, confirmed_at: nowIso,
          quote_age_ms: 50, source_age_ms: 50, lot_type: 'odd_lot', volume_unit: 'shares',
          last: px, price: px, open: px, high: px, low: px, reference_price: px, total_volume: 50_000,
          bid: px - 0.5, ask: px, bid_prices: [px - 0.5, px - 1, px - 1.5, px - 2, px - 2.5],
          ask_prices: [px, px + 0.5, px + 1, px + 1.5, px + 2],
          bid_volumes: Array(5).fill(1000), ask_volumes: Array(5).fill(1000),
        })
        return Response.json({ status: 'ok', data: { '1216': mk('1216', 82), '2412': mk('2412', 175) }, quotes: { '1216': mk('1216', 82), '2412': mk('2412', 175) } })
      }
      return origFetch(input, init)
    }
    const origPrep = tickOtherErr.f.env.PAPER_DB.prepare.bind(tickOtherErr.f.env.PAPER_DB)
    ;(tickOtherErr.f.env.PAPER_DB as any).prepare = (sql: string) => {
      if (sql.includes('AS entry_order_note')) {
        sawHoldingsRead = true
      }
      if (sawHoldingsRead && !injectedNonPreconditionThrow && sql.includes('SELECT cash FROM paper_accounts')) {
        injectedNonPreconditionThrow = true
        return {
          bind: () => ({ first: async () => { throw new Error('simulated_cash_read_failure_after_holdings') } }),
        }
      }
      return origPrep(sql)
    }
    try {
      await withPaperExecutionScope(tickOtherErr.f.ports, () => runIntradayCheck(tickOtherErr.f.env))
    } finally {
      ;(tickOtherErr.f.env.PAPER_DB as any).prepare = origPrep
    }
    assert.equal(injectedNonPreconditionThrow, true, 'non-holdings/non-price throw inside pollIntradayStopLoss must have been injected')
    const pollErr = tickOtherErr.f.sqls.paper.prepare(
      "SELECT status, reason FROM paper_execution_events WHERE reason='poll_intraday_stop_loss_failed'",
    ).all() as Array<{ status: string; reason: string }>
    assert.equal(pollErr.length, 1)
    assert.equal(pollErr[0].status, 'error')
    const buyDecisions = tickOtherErr.f.sqls.paper.prepare(
      "SELECT symbol, event_type, reason FROM paper_execution_events WHERE symbol='8932' AND event_type='intraday_technical_decision'",
    ).all() as Array<{ symbol: string; event_type: string; reason: string }>
    assert.ok(buyDecisions.length >= 1, '8932 new-buy intraday_technical_decision must still be written for non-precondition pollIntradayStopLoss errors')
  } finally {
    tickOtherErr.f.close()
  }
})

test('F3 (R2 12/21 01:22 replay): simtrade/call_auction, L5 wide spread hardVeto, l4_hard_risk_veto, hardBlocked, and forbiddenBuys block gate readiness (1216/2412 release 0)', async () => {
  // 1. 12/21 01:22 replay: 8932 had recent market_in_call_auction (simtrade_active) while board book was fresh 19ms.
  {
    const { f, day, plan, positions, prices, risk } = await setupLive1221ReadinessFixture({ simtradeEvent: true })
    try {
      const gate1216 = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan, symbol: '1216', reduceShares: 391, positions, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk,
      }))).result
      assert.equal(gate1216.satisfied, false)
      assert.equal(gate1216.coverage, 0)
      assert.equal(gate1216.evidence!['8932'].skip_stage, 'simtrade_or_call_auction')
      const dec1216 = (await withPaperExecutionScope(f.ports, () => evaluateL4ExitDecision(f.env, {
        tradeDate: day, symbol: '1216', shares: 391, originalShares: 391, currentPrice: 76.9,
        l4CurrentNav: plan.nav_at_decision, applicableL4Plan: plan, riskDecision: null,
        positionDecision: { action: 'hold', reason: 'hold' } as any,
        positions, prices, cfg: f.cfg, risk,
      }))).result
      assert.equal(dec1216, null, '1216 released_shares must be 0 when 8932 is in simtrade/call_auction')
    } finally {
      f.close()
    }
  }

  // 2. Live 503 simtrade_active diagnostic -> simtrade_or_call_auction.
  {
    const { f, plan, positions, prices, risk } = await setupLive1221ReadinessFixture({ liveSimtrade503: true })
    try {
      const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan, symbol: '1216', reduceShares: 391, positions, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk,
      }))).result
      assert.equal(gate.satisfied, false)
      assert.equal(gate.evidence!['8932'].skip_stage, 'simtrade_or_call_auction')
    } finally {
      f.close()
    }
  }

  // 3. L5 hardVeto (wide board-lot spread 3% > 0.6%) -> l5_quality_veto.
  {
    const { f, plan, positions, prices, risk } = await setupLive1221ReadinessFixture({ bookSpreadWide: true })
    try {
      const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan, symbol: '1216', reduceShares: 391, positions, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk,
      }))).result
      assert.equal(gate.satisfied, false)
      assert.equal(gate.evidence!['8932'].skip_stage, 'l5_quality_veto')
    } finally {
      f.close()
    }
  }

  // 4. Recent l4_hard_risk_veto -> l4_hard_risk_veto; disposition -> restricted_hard_blocked; forbiddenBuys -> forbidden_buy.
  {
    const { f, plan, positions, prices, risk } = await setupLive1221ReadinessFixture({ hardVetoEvent: true })
    try {
      const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan, symbol: '1216', reduceShares: 391, positions, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk,
      }))).result
      assert.equal(gate.satisfied, false)
      assert.equal(gate.evidence!['8932'].skip_stage, 'l4_hard_risk_veto')
    } finally {
      f.close()
    }
  }
  {
    const { f, plan, positions, prices, risk } = await setupLive1221ReadinessFixture({ dispositionBlocked: true })
    try {
      const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan, symbol: '1216', reduceShares: 391, positions, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk,
      }))).result
      assert.equal(gate.satisfied, false)
      assert.equal(gate.evidence!['8932'].skip_stage, 'restricted_hard_blocked')
    } finally {
      f.close()
    }
  }
  {
    const { f, plan, positions, prices, risk } = await setupLive1221ReadinessFixture()
    try {
      const gate = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
        plan, symbol: '1216', reduceShares: 391, positions, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk,
        forbiddenBuys: new Set(['8932']),
      }))).result
      assert.equal(gate.satisfied, false)
      assert.equal(gate.evidence!['8932'].skip_stage, 'forbidden_buy')
    } finally {
      f.close()
    }
  }
})

test('F4 (R1 v1.3): per-source freshness triggers TPEX refresh even when TWSE punish is fresh, and refresh errors fail-open with warning event', async () => {
  const f = l4NativeFixture()
  const tradeDate = '2026-12-21'
  f.ports.nowMs = Date.parse('2026-12-21T08:35:00+08:00')
  // Seed twse_punish fresh on 12/21 and tpex_punish stale on 12/18; KV checked_at is recent (<12h) to prove per-source freshness!
  f.sqls.market.prepare(
    `INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,lineage_json,active)
     VALUES('2330','disposition','TWSE','2026-12-21','2026-12-31','official.twse_punish','2026-12-21','{}',1),
           ('8932','disposition','TPEX','2026-12-18','2026-12-25','official.tpex_punish','2026-12-18','{}',1)`,
  ).run()
  f.kvs.set('market:trading_restrictions:checked_at', '2026-12-20T23:00:00.000Z')

  const fetchedUrls: string[] = []
  f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
    const url = String(input)
    fetchedUrls.push(url)
    return new Response('Service Unavailable', { status: 503 })
  }

  try {
    const set = (await withPaperExecutionScope(f.ports, () => loadTradingRestrictionSet(f.env, tradeDate, {
      refreshOfficialIfStale: true,
    }))).result
    // Must still include existing D1 rows (fail-open) and MUST have attempted TPEX refresh (NOT TWSE punish!).
    assert.ok(set.symbols.has('2330'))
    assert.ok(set.symbols.has('8932'))
    assert.ok(fetchedUrls.some((u) => u.includes('tpex')), `expected TPEX refresh when tpex_punish is stale at 12/18, fetched: ${JSON.stringify(fetchedUrls)}`)
    assert.equal(fetchedUrls.some((u) => u.includes('punish') && u.includes('twse')), false, 'fresh twse_punish (12/21) must not be refetched')

    const warnEvents = f.sqls.paper.prepare(
      "SELECT status, reason FROM paper_execution_events WHERE reason='official_restrictions_refresh_failed'",
    ).all() as Array<{ status: string; reason: string }>
    assert.equal(warnEvents.length, 1)
    assert.equal(warnEvents[0].status, 'warning')

    // Premarket TPEX helper on a clean status key also fails open and writes 1 warning event!
    f.kvs.delete('market:trading_restrictions:refresh_status')
    const pre = (await withPaperExecutionScope(f.ports, () => refreshPremarketTpexDisposition(f.env, tradeDate))).result
    assert.equal(pre.ok, false)
    const preWarn = f.sqls.paper.prepare(
      "SELECT status, reason FROM paper_execution_events WHERE reason='premarket_tpex_disposition_refresh_failed'",
    ).all() as Array<{ status: string; reason: string }>
    assert.equal(preWarn.length, 1)
    assert.equal(preWarn[0].status, 'warning')
  } finally {
    f.close()
  }
})

test('F11 (SA ruling): failed official sources back off for 5m negative cache, warn once per source per session, and emit one recovery event on heal', async () => {
  const f = l4NativeFixture()
  const tradeDate = '2026-12-21'
  const at = (clock: string) => Date.parse(`${tradeDate}T${clock}+08:00`)
  // Seed 5 of 6 official sources fresh on 12/21; ONLY official.tpex_punish is stale (12/18).
  for (const [sym, rType, mkt, src] of [
    ['2330', 'disposition', 'TWSE', 'official.twse_punish'],
    ['2330', 'attention', 'TWSE', 'official.twse_notice'],
    ['2330', 'halted', 'TWSE', 'official.twse_halt'],
    ['8932', 'attention', 'TPEX', 'official.tpex_notice'],
    ['8932', 'halted', 'TPEX', 'official.tpex_halt'],
  ] as const) {
    f.sqls.market.prepare(
      `INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,lineage_json,active)
       VALUES(?,?,?,'2026-12-21','2026-12-31',?,'2026-12-21','{}',1)`,
    ).run(sym, rType, mkt, src)
  }
  f.sqls.market.prepare(
    `INSERT INTO canonical_trading_restrictions(symbol,restriction_type,market_segment,start_date,end_date,source,source_date,lineage_json,active)
     VALUES('8932','disposition','TPEX','2026-12-18','2026-12-25','official.tpex_punish','2026-12-18','{}',1)`,
  ).run()

  let tpexFetches = 0
  let tpexHealthy = false
  f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
    const url = String(input)
    if (url.includes('tpex')) {
      tpexFetches += 1
      if (!tpexHealthy) return new Response('Service Unavailable', { status: 503 })
      return Response.json([])
    }
    return Response.json({ stat: 'OK', fields: ['證券代號'], data: [] })
  }

  try {
    // 1. 09:05: first failure -> fetches TPEX once, writes 1 warning event; readiness remains false (S10).
    f.ports.nowMs = at('09:05:00')
    await withPaperExecutionScope(f.ports, () => loadTradingRestrictionSet(f.env, tradeDate, {
      refreshOfficialIfStale: true, refreshTtlMs: 30 * 60_000,
    }))
    assert.equal(tpexFetches, 1)
    assert.equal(
      f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='official_restrictions_refresh_failed'").get()!.n,
      1,
    )
    {
      const rawRefresh = f.kvs.get('market:trading_restrictions:refresh_status')
      const refreshObj = rawRefresh ? JSON.parse(rawRefresh) : null
      const checkedAt = f.kvs.get('market:trading_restrictions:checked_at') ?? null
      assert.equal(
        officialTradingRestrictionsRefreshComplete(refreshObj, checkedAt, tradeDate),
        false,
        'S10: officialTradingRestrictionsRefreshComplete must stay false after refresh failure',
      )
    }

    // 2. 09:06 (+1m < 5m backoff): negative cache MUST skip HTTP fetch and write 0 new warnings!
    f.ports.nowMs = at('09:06:00')
    await withPaperExecutionScope(f.ports, () => loadTradingRestrictionSet(f.env, tradeDate, {
      refreshOfficialIfStale: true, refreshTtlMs: 30 * 60_000,
    }))
    assert.equal(tpexFetches, 1, 'must NOT refetch within 5m negative-cache backoff window')
    assert.equal(
      f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='official_restrictions_refresh_failed'").get()!.n,
      1,
    )

    // 3. 09:11 (+6m >= 5m backoff): retries TPEX (still 503) -> increments fetch, MUST NOT duplicate same-day warning!
    f.ports.nowMs = at('09:05:00') + OFFICIAL_SOURCE_FAILURE_BACKOFF_MS + 60_000
    await withPaperExecutionScope(f.ports, () => loadTradingRestrictionSet(f.env, tradeDate, {
      refreshOfficialIfStale: true, refreshTtlMs: 30 * 60_000,
    }))
    assert.equal(tpexFetches, 2, 'must retry once 5m backoff expires')
    assert.equal(
      f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='official_restrictions_refresh_failed'").get()!.n,
      1,
      'warning event must be written ONLY once per failed source per session',
    )

    // 4. 09:17 (+6m after second failure): upstream recovers (200) -> succeeds & writes 1 recovery event!
    tpexHealthy = true
    f.ports.nowMs += OFFICIAL_SOURCE_FAILURE_BACKOFF_MS + 60_000
    await withPaperExecutionScope(f.ports, () => loadTradingRestrictionSet(f.env, tradeDate, {
      refreshOfficialIfStale: true, refreshTtlMs: 30 * 60_000,
    }))
    assert.equal(tpexFetches, 3)
    const recovered = f.sqls.paper.prepare(
      "SELECT status, reason, detail_json FROM paper_execution_events WHERE reason='official_restrictions_refresh_recovered'",
    ).all() as Array<{ status: string; reason: string; detail_json: string }>
    assert.equal(recovered.length, 1, 'must emit exactly 1 recovery event when failed source heals')
    assert.equal(recovered[0].status, 'ok')
    assert.deepEqual(JSON.parse(recovered[0].detail_json).recovered_sources, ['official.tpex_punish'])

    // 5. 09:18: source is now fresh in refresh_status -> 0 extra fetches and still 1 recovery event!
    f.ports.nowMs += 60_000
    await withPaperExecutionScope(f.ports, () => loadTradingRestrictionSet(f.env, tradeDate, {
      refreshOfficialIfStale: true, refreshTtlMs: 30 * 60_000,
    }))
    assert.equal(tpexFetches, 3)
    assert.equal(
      f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE reason='official_restrictions_refresh_recovered'").get()!.n,
      1,
    )
  } finally {
    f.close()
  }
})

test('F12 (CR r3 regression killer): partial-source refresh must NOT promote prior-day success to today success; full 6-source refresh marks complete', async () => {
  const f = l4NativeFixture()
  const prevDay = '2026-12-18'
  const today = '2026-12-21'
  f.ports.nowMs = Date.parse('2026-12-21T08:35:00+08:00')
  f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
    const url = String(input)
    if (url.includes('tpex')) return Response.json([])
    if (url.includes('announcement/notice')) {
      return Response.json({
        stat: 'OK',
        fields: ['證券代號', '證券名稱', '日期', '注意交易資訊'],
        data: [['2330', '台積電', '115.12.21', '注意']],
      })
    }
    return Response.json({ stat: '很抱歉，沒有符合條件的資料!' })
  }
  const readReadiness = () => {
    const raw = f.kvs.get('market:trading_restrictions:refresh_status')
    const refresh = raw ? JSON.parse(raw) : null
    const checkedAt = f.kvs.get('market:trading_restrictions:checked_at') ?? null
    return {
      refresh,
      checkedAt,
      complete: officialTradingRestrictionsRefreshComplete(refresh, checkedAt, today),
    }
  }
  try {
    // Seed yesterday's completed full refresh status.
    f.kvs.set(
      'market:trading_restrictions:refresh_status',
      JSON.stringify({
        status: 'success',
        trade_date: prevDay,
        checked_at: '2026-12-18T11:00:00.000Z',
        source_dates: Object.fromEntries(OFFICIAL_RESTRICTION_SOURCES.map((s) => [s, prevDay])),
      }),
    )
    f.kvs.set('market:trading_restrictions:checked_at', '2026-12-18T11:00:00.000Z')

    // 1. Partial 1-source refresh today MUST write status='partial' & trade_date=today -> readiness MUST be false!
    await withPaperExecutionScope(f.ports, () => refreshOfficialTradingRestrictions(f.env, today, {
      sources: ['official.tpex_punish'],
    }))
    const afterPartial = readReadiness()
    assert.equal(afterPartial.refresh?.status, 'partial', 'partial refresh must NOT promote prior-day success to today success (kills F12)')
    assert.equal(afterPartial.refresh?.trade_date, today)
    assert.equal(afterPartial.complete, false, 'officialTradingRestrictionsRefreshComplete must be false after 1-source refresh')

    // 2. Full 6-source refresh (via explicit requestedSet covering all 6 sources) -> status='success' & readiness=true!
    f.ports.nowMs = Date.parse('2026-12-21T19:00:00+08:00')
    await withPaperExecutionScope(f.ports, () => refreshOfficialTradingRestrictions(f.env, today, {
      sources: [...OFFICIAL_RESTRICTION_SOURCES],
    }))
    const afterAll6 = readReadiness()
    assert.equal(afterAll6.refresh?.status, 'success')
    assert.equal(afterAll6.refresh?.trade_date, today)
    assert.equal(afterAll6.complete, true, 'officialTradingRestrictionsRefreshComplete must be true after all 6 sources succeed')

    // 3. Subsequent same-day partial refresh after today already succeeded preserves today's success!
    f.ports.nowMs = Date.parse('2026-12-21T19:05:00+08:00')
    await withPaperExecutionScope(f.ports, () => refreshOfficialTradingRestrictions(f.env, today, {
      sources: ['official.tpex_punish'],
    }))
    const afterSameDayPartial = readReadiness()
    assert.equal(afterSameDayPartial.refresh?.status, 'success')
    assert.equal(afterSameDayPartial.complete, true)
  } finally {
    f.close()
  }
})

test('F5 (R3 12/18 plan replay): >=2 consecutive attention trading days excludes 8932 as primary & pooled leg; 3293 pooled fill takes over', async () => {
  const { f, plan, positions, prices, risk } = await setupLive1221ReadinessFixture({
    pooledFallback: true,
    attentionDays: ['2026-12-16', '2026-12-17', '2026-12-18'],
    fill3293: true,
  })
  try {
    // Direct R3 helper check: 8932 has 3 consecutive attention days (12/16, 12/17, 12/18) >= 2.
    const excluded = (await withPaperExecutionScope(f.ports, () => loadConsecutiveAttentionSymbols(
      f.env, '2026-12-21', 2, ['8932', '2880', '3045', '3293'],
    ))).result
    assert.equal(excluded.has('8932'), true)
    assert.equal(excluded.has('3293'), false)

    // In checkL4RotationGate: 8932 is skipped as consecutive_attention_excluded (cannot satisfy primary),
    // and 3293's 100k confirmed fill takes over via A2 pooled fallback to satisfy 4763 (and 2412 & 1216)!
    const gate4763 = (await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan, symbol: '4763', reduceShares: 1000, positions, prices, nav: plan.nav_at_decision, cfg: f.cfg, risk,
    }))).result
    assert.equal(gate4763.evidence!['8932'].skip_stage, 'consecutive_attention_excluded')
    assert.equal(gate4763.satisfied, true)
    assert.equal(gate4763.reason, 'pooled_same_plan_fills_confirmed')
    assert.equal(gate4763.pooled?.[0].leg, '3293')
    assert.equal(gate4763.validUntilMs, undefined)
  } finally {
    f.close()
  }
})

// 45 historical new-buy target-days from board#802 evidence (`t1_newbuy_targets.csv`, 2026-11-24..2026-12-17 plans).
const HISTORICAL_T1_45: Array<{ planDate: string; execDate: string; symbol: string; filled: boolean; rodCancelled?: boolean; reasons: Record<string, number> }> = [
  { planDate: '2026-11-24', execDate: '2026-11-25', symbol: '2233', filled: false, rodCancelled: true, reasons: { swing_recovery_expired: 618, or15_market_risk_guard: 22 } },
  { planDate: '2026-11-24', execDate: '2026-11-25', symbol: '6472', filled: false, rodCancelled: true, reasons: { swing_recovery_expired: 618, or15_market_risk_guard: 56 } },
  { planDate: '2026-11-24', execDate: '2026-11-25', symbol: '8932', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 3, swing_second_breakout_waiting: 671, or15_market_data_unavailable: 14 } },
  { planDate: '2026-11-26', execDate: '2026-11-27', symbol: '2072', filled: true, reasons: { swing_chase_limit: 7 } },
  { planDate: '2026-11-26', execDate: '2026-11-27', symbol: '2206', filled: true, reasons: { swing_atr_waiting_first_signal: 48 } },
  { planDate: '2026-11-26', execDate: '2026-11-27', symbol: '9925', filled: true, reasons: { swing_atr_waiting_first_signal: 3 } },
  { planDate: '2026-11-27', execDate: '2026-11-30', symbol: '1563', filled: false, rodCancelled: true, reasons: { or15_market_data_unavailable: 63, swing_second_breakout_waiting: 647 } },
  { planDate: '2026-11-27', execDate: '2026-11-30', symbol: '6732', filled: false, rodCancelled: true, reasons: { or15_market_data_unavailable: 63, swing_atr_waiting_first_signal: 79 } },
  { planDate: '2026-12-01', execDate: '2026-12-02', symbol: '2356', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 141 } },
  { planDate: '2026-12-01', execDate: '2026-12-02', symbol: '5880', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 141 } },
  { planDate: '2026-12-01', execDate: '2026-12-02', symbol: '8932', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 141 } },
  { planDate: '2026-12-02', execDate: '2026-12-03', symbol: '2376', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 142 } },
  { planDate: '2026-12-02', execDate: '2026-12-03', symbol: '2543', filled: true, reasons: { swing_atr_waiting_first_signal: 18 } },
  { planDate: '2026-12-02', execDate: '2026-12-03', symbol: '9958', filled: true, reasons: { swing_atr_waiting_first_signal: 3, swing_buy_at_limit: 368, swing_chase_limit: 306 } },
  { planDate: '2026-12-03', execDate: '2026-12-04', symbol: '2412', filled: true, reasons: {} },
  { planDate: '2026-12-03', execDate: '2026-12-04', symbol: '4915', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 145 } },
  { planDate: '2026-12-03', execDate: '2026-12-04', symbol: '5880', filled: true, reasons: { swing_atr_waiting_first_signal: 12, swing_second_breakout_waiting: 45 } },
  { planDate: '2026-12-04', execDate: '2026-12-07', symbol: '1795', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 144, or15_market_data_unavailable: 1 } },
  { planDate: '2026-12-04', execDate: '2026-12-07', symbol: '4763', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-04', execDate: '2026-12-07', symbol: '8932', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 144, or15_market_data_unavailable: 1 } },
  { planDate: '2026-12-07', execDate: '2026-12-08', symbol: '3211', filled: false, rodCancelled: true, reasons: { swing_second_breakout_waiting: 718 } },
  { planDate: '2026-12-08', execDate: '2026-12-09', symbol: '2834', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-08', execDate: '2026-12-09', symbol: '8932', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-10', execDate: '2026-12-11', symbol: '2412', filled: false, rodCancelled: false, reasons: {} },
  { planDate: '2026-12-10', execDate: '2026-12-11', symbol: '2603', filled: false, rodCancelled: true, reasons: { or15_market_data_unavailable: 3, swing_second_breakout_waiting: 720 } },
  { planDate: '2026-12-10', execDate: '2026-12-11', symbol: '6199', filled: false, rodCancelled: true, reasons: { or15_market_data_unavailable: 3, swing_second_breakout_waiting: 720 } },
  { planDate: '2026-12-10', execDate: '2026-12-11', symbol: '8046', filled: false, rodCancelled: true, reasons: { or15_market_data_unavailable: 19, swing_atr_waiting_first_signal: 139 } },
  { planDate: '2026-12-11', execDate: '2026-12-14', symbol: '2891', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 141, swing_second_breakout_waiting: 18 } },
  { planDate: '2026-12-11', execDate: '2026-12-14', symbol: '4763', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 147 } },
  { planDate: '2026-12-11', execDate: '2026-12-14', symbol: '6199', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 147 } },
  { planDate: '2026-12-11', execDate: '2026-12-14', symbol: '6209', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 147 } },
  { planDate: '2026-12-14', execDate: '2026-12-15', symbol: '2376', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-14', execDate: '2026-12-15', symbol: '2412', filled: true, reasons: { swing_second_breakout_waiting: 495 } },
  { planDate: '2026-12-14', execDate: '2026-12-15', symbol: '8046', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-14', execDate: '2026-12-15', symbol: '8932', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 144 } },
  { planDate: '2026-12-15', execDate: '2026-12-16', symbol: '2376', filled: true, reasons: { swing_atr_waiting_first_signal: 27 } },
  { planDate: '2026-12-15', execDate: '2026-12-16', symbol: '4763', filled: true, reasons: { swing_atr_waiting_first_signal: 51, swing_chase_limit: 397 } },
  { planDate: '2026-12-15', execDate: '2026-12-16', symbol: '4958', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 66, swing_chase_limit: 390, swing_recovery_expired: 3 } },
  { planDate: '2026-12-16', execDate: '2026-12-17', symbol: '1216', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 147, or15_market_data_unavailable: 1 } },
  { planDate: '2026-12-16', execDate: '2026-12-17', symbol: '3045', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 147, or15_market_data_unavailable: 1 } },
  { planDate: '2026-12-16', execDate: '2026-12-17', symbol: '8932', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 145, or15_market_data_unavailable: 2 } },
  { planDate: '2026-12-17', execDate: '2026-12-18', symbol: '1216', filled: true, reasons: { swing_atr_waiting_first_signal: 33, execution_book_unavailable: 2 } },
  { planDate: '2026-12-17', execDate: '2026-12-18', symbol: '3045', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 3, swing_second_breakout_waiting: 708 } },
  { planDate: '2026-12-17', execDate: '2026-12-18', symbol: '6199', filled: true, reasons: { swing_atr_waiting_first_signal: 36, swing_second_breakout_waiting: 150 } },
  { planDate: '2026-12-17', execDate: '2026-12-18', symbol: '8932', filled: false, rodCancelled: true, reasons: { swing_atr_waiting_first_signal: 147 } },
]

const TRADING_DAYS_1124_1222 = [
  '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27', '2026-11-30',
  '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-07',
  '2026-12-08', '2026-12-09', '2026-12-10', '2026-12-11', '2026-12-14',
  '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18', '2026-12-21', '2026-12-22',
]

test('T2 + F6 + F8 (45 historical days + 12/21 8932 + stock X + dominant reason & rod_cancelled rules)', () => {
  // Disjointness invariant & v1.3 F6 reasons classification.
  for (const r of MARKET_STRUCTURE_UNFILLABLE_REASONS) {
    assert.equal(INFRA_OR_NON_MARKET_REASONS.has(r), false, `overlap on ${r}`)
  }
  for (const r of ['market_in_call_auction', 'l4_hard_risk_veto', 'swing_fresh_execution_quote_missing']) {
    assert.equal(isMarketStructureUnfillableReason(r), true, `${r} must be market-structure (v1.3 F6)`)
    assert.equal(NO_ROD_CANCELLED_REQUIRED_REASONS.has(r), true, `${r} must not require rod_cancelled (v1.3 F6)`)
  }
  assert.equal(isMarketStructureUnfillableReason('swing_waiting_next_bar'), false)
  assert.equal(isMarketStructureUnfillableReason('or15_market_data_unavailable'), false)
  assert.equal(isMarketStructureUnfillableReason('execution_book_unavailable'), false)
  assert.equal(utcTimestampToTwDate('2026-12-18 03:09:31'), '2026-12-18')
  assert.equal(dominantNonPacingDeferReason({ swing_entry_window_not_open: 500, or15_market_data_unavailable: 300, swing_atr_waiting_first_signal: 1 })?.reason, 'or15_market_data_unavailable')

  const targetsByPlan = new Map<string, Set<string>>()
  const fillsByExec = new Map<string, Set<string>>()
  const reasonsByExec = new Map<string, Map<string, Record<string, number>>>()
  const rodCancelledByExec = new Map<string, Set<string>>()
  for (const row of HISTORICAL_T1_45) {
    if (!targetsByPlan.has(row.planDate)) targetsByPlan.set(row.planDate, new Set())
    targetsByPlan.get(row.planDate)!.add(row.symbol)
    if (row.filled) {
      if (!fillsByExec.has(row.execDate)) fillsByExec.set(row.execDate, new Set())
      fillsByExec.get(row.execDate)!.add(row.symbol)
    }
    if (row.rodCancelled) {
      if (!rodCancelledByExec.has(row.execDate)) rodCancelledByExec.set(row.execDate, new Set())
      rodCancelledByExec.get(row.execDate)!.add(row.symbol)
    }
    if (!reasonsByExec.has(row.execDate)) reasonsByExec.set(row.execDate, new Map())
    reasonsByExec.get(row.execDate)!.set(row.symbol, row.reasons)
  }

  // Add 12/21 actual 8932 session (39x market_in_call_auction, 22x swing_fresh_execution_quote_missing,
  // 20x swing_entry_window_not_open, 2x or15_market_data_unavailable, NO rod_cancelled)!
  targetsByPlan.set('2026-12-18', new Set(['8932', '9999']))
  reasonsByExec.set('2026-12-21', new Map([
    ['8932', { market_in_call_auction: 39, swing_fresh_execution_quote_missing: 22, swing_entry_window_not_open: 20, or15_market_data_unavailable: 2 }],
    ['9999', { market_in_call_auction: 30 }],
  ]))
  // Stock 9999 (disposition/call-auction X) repeats on 12/22 with l4_hard_risk_veto (NO rod_cancelled on either day!).
  targetsByPlan.set('2026-12-21', new Set(['9999']))
  reasonsByExec.set('2026-12-22', new Map([
    ['9999', { l4_hard_risk_veto: 10 }],
  ]))

  const evalForDate = (signalDate: string, consecutiveSessions: number, blockSessions: number, held?: Set<string>) => {
    const idx = TRADING_DAYS_1124_1222.indexOf(signalDate)
    assert.ok(idx >= 0)
    const need = consecutiveSessions + blockSessions
    const slice = TRADING_DAYS_1124_1222.slice(Math.max(0, idx - need + 1), idx + 1)
    return computeUnfillableBuysFromRecords({
      tradingDays: slice,
      newBuyTargetsByPlanDate: targetsByPlan,
      filledByExecDate: fillsByExec,
      reasonsByExecDateSymbol: reasonsByExec,
      rodCancelledByExecDate: rodCancelledByExec,
      cfg: { consecutiveSessions, blockSessions },
      heldSymbols: held,
    })
  }

  // B1b (2/3) & B1 (2/5) historical parity.
  assert.deepEqual(evalForDate('2026-12-18', 2, 3).blocked, ['3045', '8932'])
  assert.deepEqual(evalForDate('2026-12-17', 2, 3).blocked, [])
  assert.deepEqual(evalForDate('2026-12-17', 2, 5).blocked, ['6199'])

  // F6 12/21 replay: 8932 extends run to 3 consecutive days (12/17, 12/18, 12/21) without rod_cancelled on 12/21!
  const res1221 = evalForDate('2026-12-21', 2, 3)
  const detail8932 = res1221.details.find((d) => d.symbol === '8932')
  assert.ok(detail8932, '8932 must remain blocked on 2026-12-21')
  assert.equal(detail8932.consecutiveUnfilled, 3)
  assert.equal(detail8932.triggeredOnExecDate, '2026-12-21')
  assert.equal(detail8932.dominantReasonByDate['2026-12-21'], 'market_in_call_auction')

  // F6 stock X (9999): 2 days of call_auction + l4_hard_risk_veto with NO rod_cancelled -> BLOCKED on 12/22!
  const res1222 = evalForDate('2026-12-22', 2, 3)
  assert.ok(res1222.blocked.includes('9999'), `expected 9999 blocked on 12/22, got ${JSON.stringify(res1222.blocked)}`)

  // F8 killer 1: 300x or15_market_data_unavailable + 1x swing_atr_waiting_first_signal (even with rod_cancelled) -> dominant is infra -> NOT unfillable!
  const infraDominantReasons = new Map(reasonsByExec)
  infraDominantReasons.set('2026-12-17', new Map([
    ['8932', { or15_market_data_unavailable: 300, swing_atr_waiting_first_signal: 1 }],
    ['3045', { or15_market_data_unavailable: 200, swing_waiting_next_bar: 500 }],
  ]))
  const infraDomRes = computeUnfillableBuysFromRecords({
    tradingDays: ['2026-12-14', '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18'],
    newBuyTargetsByPlanDate: targetsByPlan,
    filledByExecDate: fillsByExec,
    reasonsByExecDateSymbol: infraDominantReasons,
    rodCancelledByExecDate: rodCancelledByExec,
    cfg: { consecutiveSessions: 2, blockSessions: 3 },
  })
  assert.deepEqual(infraDomRes.blocked, [], 'infra-dominant day (300 infra vs 1 market) must NOT count as unfillable')

  // F8 killer 2: standard reason (swing_atr_waiting_first_signal) WITHOUT rod_cancelled -> NOT unfillable!
  const noRodRes = computeUnfillableBuysFromRecords({
    tradingDays: ['2026-12-14', '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18'],
    newBuyTargetsByPlanDate: targetsByPlan,
    filledByExecDate: fillsByExec,
    reasonsByExecDateSymbol: reasonsByExec,
    rodCancelledByExecDate: new Map(), // no rod_cancelled!
    cfg: { consecutiveSessions: 2, blockSessions: 3 },
  })
  assert.deepEqual(noRodRes.blocked, [], 'standard market-structure reason without rod_cancelled must NOT count')

  // Held symbol skipped.
  const heldRes = evalForDate('2026-12-18', 2, 3, new Set(['8932']))
  assert.deepEqual(heldRes.blocked, ['3045'])
  assert.deepEqual(heldRes.heldSkipped, ['8932'])
})

test('T2 + S2 (D1 E2E, single-event-per-session dedupe, morning skip, fail-open, and EXPLAIN QUERY PLAN 0 SCAN across all 7 SQLs)', async () => {
  invalidateConfigCache()
  const f = l4NativeFixture()
  const signalDate = '2026-12-18'
  f.ports.nowMs = Date.parse('2026-12-18T16:00:00+08:00')

  try {
    // 1. EXPLAIN QUERY PLAN hard-gate: ALL 7 SQL queries (paper.sql + market.sql) MUST be indexed SEARCH with 0 SCAN!
    const paperChecks = [
      ['UNFILLABLE_FEEDBACK_PLANS_SQL', UNFILLABLE_FEEDBACK_PLANS_SQL, [1, '2026-12-14', '2026-12-17']],
      ['UNFILLABLE_FEEDBACK_ORDERS_SQL', UNFILLABLE_FEEDBACK_ORDERS_SQL, [1, '2026-12-14 16:00:00', '2026-12-18 16:00:00']],
      ['UNFILLABLE_FEEDBACK_EVENTS_SQL', UNFILLABLE_FEEDBACK_EVENTS_SQL, [1, '2026-12-15', '2026-12-18']],
      ['UNFILLABLE_FEEDBACK_PENDING_EVENTS_SQL', UNFILLABLE_FEEDBACK_PENDING_EVENTS_SQL, [1, '2026-12-15', '2026-12-18']],
      ['UNFILLABLE_FEEDBACK_EXISTING_EVENT_SQL', UNFILLABLE_FEEDBACK_EXISTING_EVENT_SQL, [1, '2026-12-18']],
      ['POOLED_ROTATION_ORDERS_SQL', POOLED_ROTATION_ORDERS_SQL, [1, '2026-12-18 00:00:00', '2026-12-18 23:59:59']],
      ['RECENT_SIMTRADE_OR_VETO_SQL', RECENT_SIMTRADE_OR_VETO_SQL, ['8932', '2026-12-21 01:07:10', '2026-12-21']],
    ] as const
    for (const [name, sql, params] of paperChecks) {
      const rows = f.sqls.paper.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params) as Array<{ detail: string }>
      const text = rows.map((r) => r.detail).join(' | ')
      assert.ok(text.includes('SEARCH'), `${name} must use indexed SEARCH, got: ${text}`)
      assert.ok(!/\bSCAN\b/.test(text), `${name} must have 0 table SCAN, got: ${text}`)
    }
    const attentionExplain = f.sqls.market.prepare(
      `EXPLAIN QUERY PLAN SELECT symbol, source_date FROM canonical_trading_restrictions
       WHERE symbol IN (?, ?) AND source_date >= ? AND source_date <= ?
         AND (restriction_type = 'attention' OR source IN ('official.twse_notice', 'official.tpex_notice'))`,
    ).all('8932', '3293', '2026-12-16', '2026-12-21') as Array<{ detail: string }>
    const attText = attentionExplain.map((r) => r.detail).join(' | ')
    assert.ok(attText.includes('SEARCH') && !/\bSCAN\b/.test(attText), `R3 attention SQL must be indexed SEARCH, got: ${attText}`)

    // 2. Holiday KV check.
    f.kvs.set('holiday:2026-12-17', '1')
    assert.deepEqual(await listRecentTradingDays('2026-12-18', 4, f.env.KV), ['2026-12-14', '2026-12-15', '2026-12-16', '2026-12-18'])
    f.kvs.delete('holiday:2026-12-17')

    // 3. Seed 12/16 & 12/17 plans, 12/18 fills (1216 & 6199), intraday_technical_decision + rod_cancelled events.
    const seedPlan = (sDate: string, pid: string, buySyms: string[]) => {
      const targets = Object.fromEntries(buySyms.map((s) => [s, { weight: 0.05, current_weight: 0, locked: false, expected_return_gross: 0.015 }]))
      f.sqls.paper.prepare(
        `INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated)
         VALUES(?,1,?,?,?,?,1)`,
      ).run(pid, sDate, 'c'.repeat(64), 'a'.repeat(64), JSON.stringify({ targets }))
    }
    seedPlan('2026-12-16', '1'.repeat(64), ['1216', '3045', '8932'])
    seedPlan('2026-12-17', '2'.repeat(64), ['1216', '3045', '6199', '8932'])
    f.sqls.paper.prepare(
      `INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
       VALUES(1,'1216','buy',391,76.9,30109.9,'{}','2026-12-18 03:09:31'),
             (1,'6199','buy',244,187,45693,'{}','2026-12-18 03:16:26')`,
    ).run()
    const addTech = (tDate: string, sym: string, reason: string) => {
      f.sqls.paper.prepare(
        `INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,source,created_at)
         VALUES(1,?,?,'buy','intraday_technical_decision','defer',?,'or15-5m-orl8-20-v1',datetime('now'))`,
      ).run(tDate, sym, reason)
    }
    const addRod = (tDate: string, sym: string) => {
      f.sqls.paper.prepare(
        `INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,source,created_at)
         VALUES(1,?,?,'buy','pending_buy','cancelled','rod_cancelled','intraday_close',datetime('now'))`,
      ).run(tDate, sym)
    }
    addTech('2026-12-17', '1216', 'swing_atr_waiting_first_signal'); addRod('2026-12-17', '1216')
    addTech('2026-12-17', '3045', 'swing_atr_waiting_first_signal'); addRod('2026-12-17', '3045')
    addTech('2026-12-17', '8932', 'swing_atr_waiting_first_signal'); addTech('2026-12-17', '8932', 'swing_atr_waiting_first_signal')
    addTech('2026-12-17', '8932', 'or15_market_data_unavailable'); addRod('2026-12-17', '8932')
    addTech('2026-12-18', '3045', 'swing_second_breakout_waiting'); addRod('2026-12-18', '3045')
    addTech('2026-12-18', '8932', 'swing_atr_waiting_first_signal'); addRod('2026-12-18', '8932')

    // Enable B in KV.
    invalidateConfigCache()
    f.cfg.position.l4UnfillableFeedback = { enabled: true, consecutiveSessions: 2, blockSessions: 3 }
    f.kvs.set('trading:config', JSON.stringify(f.cfg))

    // S2: Morning setup passes { includeUnfillableFeedback: false } -> 0 events written!
    const ctxMorning = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate, { includeUnfillableFeedback: false }))).result
    assert.equal(ctxMorning.forbidden_buys.includes('8932'), false)
    assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE event_type='l4_unfillable_feedback'").get()!.n, 0)

    // S2: EOD capture called TWICE on same signalDate -> blocks ['3045','8932'] both times, writes STRICTLY 1 event!
    const ctxEod1 = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))).result
    const ctxEod2 = (await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))).result
    assert.ok(ctxEod1.forbidden_buys.includes('8932') && ctxEod1.forbidden_buys.includes('3045'))
    assert.ok(ctxEod2.forbidden_buys.includes('8932') && ctxEod2.forbidden_buys.includes('3045'))
    assert.equal(f.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE event_type='l4_unfillable_feedback'").get()!.n, 1)

    // Fail-open on D1 read error -> returns [] + writes status='warning' event.
    const origPrepare = f.env.PAPER_DB.prepare.bind(f.env.PAPER_DB)
    ;(f.env.PAPER_DB as any).prepare = (sql: string) => {
      if (sql.includes('INSERT INTO paper_execution_events')) return origPrepare(sql)
      throw new Error('simulated_d1_timeout')
    }
    try {
      const failOpen = (await withPaperExecutionScope(f.ports, () => listUnfillableBuys(
        f.env, signalDate, { enabled: true, consecutiveSessions: 2, blockSessions: 3 },
      ))).result
      assert.deepEqual(failOpen.blocked, [])
      assert.match(failOpen.warning ?? '', /simulated_d1_timeout/)
    } finally {
      ;(f.env.PAPER_DB as any).prepare = origPrepare
    }
    const warnRows = f.sqls.paper.prepare("SELECT reason FROM paper_execution_events WHERE event_type='l4_unfillable_feedback' AND status='warning'").all()
    assert.equal(warnRows.length, 1)

    // S9 (M23 killer): warning row MUST NOT consume the session dedupe slot!
    // Clear events, emit 1 fail-open warning first, then run a healthy evaluation -> must have 2 rows (1 warning + 1 non-warning)!
    f.sqls.paper.prepare("DELETE FROM paper_execution_events WHERE event_type='l4_unfillable_feedback'").run()
    ;(f.env.PAPER_DB as any).prepare = (sql: string) => {
      if (sql.includes('INSERT INTO paper_execution_events')) return origPrepare(sql)
      throw new Error('simulated_d1_timeout_before_healthy')
    }
    try {
      await withPaperExecutionScope(f.ports, () => listUnfillableBuys(
        f.env, signalDate, { enabled: true, consecutiveSessions: 2, blockSessions: 3 },
      ))
    } finally {
      ;(f.env.PAPER_DB as any).prepare = origPrepare
    }
    await withPaperExecutionScope(f.ports, () => captureL4AccountContext(f.env, signalDate))
    const allAfterWarnThenOk = f.sqls.paper.prepare(
      "SELECT status FROM paper_execution_events WHERE event_type='l4_unfillable_feedback' ORDER BY id",
    ).all() as Array<{ status: string }>
    assert.equal(allAfterWarnThenOk.length, 2, 'warning event must not block subsequent healthy l4_unfillable_feedback event (kills M23)')
    assert.equal(allAfterWarnThenOk[0].status, 'warning')
    assert.notEqual(allAfterWarnThenOk[1].status, 'warning')
  } finally {
    f.close()
  }
})
