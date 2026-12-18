// board#249 Part B & Part C: KV-driven swing entry structural constants + simtrade_active defer + bounded signal recheck.
import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  DEFAULT_TRADING_CONFIG,
  SWING_ENTRY_CONFIG_DEFAULTS,
  buildChampionTradingConfig,
  computeConfigHash,
  invalidateConfigCache,
  resolveSwingEntryConfig,
  validateTradingConfig,
  type SwingEntryConfig,
} from './tradingConfig'
import { SWING_POLICY_VERSION, assessSwingEntry, type SwingEntryInput } from './paperSwingPolicy'
import { assessAtrOnce } from './paperAtrOnce'
import { assessSecondBreakout } from './paperSecondBreakout'
import { openingRangeFromBars } from './paperOrRangeState'
import { createSwingEntryAssessor } from './paperSwingAssessment'
import {
  isRetryableOrderbookDiagnostic,
  isSimtradeActiveDiagnostic,
  recheckSignalBoundaryOrderbooks,
  runIntradayCheck,
} from './paperEntryTasks'
import type { IntradayOHLC } from './paperIntradayData'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { sealDailyReview, persistDailyReview } from './paperDailyPlan'
import { replacePendingBuyState } from './pendingBuyStore'
import { withPaperExecutionScope } from './paperExecutionScope'

const MIN = 60_000
const DAY = '2026-10-16'
const PREV = '2026-10-15'
const at = (clock: string, day = DAY) => Date.parse(`${day}T${clock.length === 5 ? clock + ':00' : clock}+08:00`)

function makeBenchmarkPriorCloses(lastDate = PREV, lastClose = 100) {
  const end = Date.parse(`${lastDate}T00:00:00Z`)
  return Array.from({ length: 60 }, (_, i) => ({
    date: new Date(end - (59 - i) * 86_400_000).toISOString().slice(0, 10),
    close: i === 59 ? lastClose : 98,
  }))
}

function makeBarsFromCloses(
  day: string,
  blocks: Array<{ open: number; high: number; low: number; close: number; volume?: number }>,
) {
  const openMs = at('09:00', day)
  return blocks.flatMap((blk, idx) =>
    Array.from({ length: 5 }, (_, i) => ({
      startMs: openMs + (idx * 5 + i) * MIN,
      open: blk.open,
      high: blk.high,
      low: blk.low,
      close: blk.close,
      volume: blk.volume ?? 100,
    })),
  )
}

function makeSwingInput(overrides: Partial<SwingEntryInput> = {}): SwingEntryInput {
  const day = overrides.tradeDate ?? DAY
  const open = at('09:00', day)
  const defaultBars = makeBarsFromCloses(day, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.8, close: 100.2 },
    { open: 100.2, high: 102.0, low: 100.0, close: 102.0 },
  ])
  return {
    tradeDate: day,
    nowMs: open + 25 * MIN + 5_000,
    label: 'start',
    bars: defaultBars,
    benchmarkBars: defaultBars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100,
    benchmarkPreviousClose: 100,
    benchmarkPriorCloses: makeBenchmarkPriorCloses(PREV, 100),
    previousSession: PREV,
    quote: { price: 102.0, observedAtMs: open + 25 * MIN + 2_000 },
    limitUp: 110,
    maxBuyPrice: 102.5,
    boughtToday: false,
    alreadyHeld: false,
    planReady: true,
    candidateAllowed: true,
    quoteMaxAgeMs: 90_000,
    entryDeadlineMs: at('13:20', day),
    ...overrides,
  }
}

async function setupIntradayHarness(opts: {
  symbols: string[]
  clock: string
  swingEntry?: unknown
  orderbooksHandler: (url: string, init?: RequestInit) => Response | Promise<Response>
}) {
  invalidateConfigCache()
  const f = l4NativeFixture()
  f.ports.nowMs = at(opts.clock)
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.ports.allocateL4Private = async () => { throw new Error('fixture_plan_already_supplied') }
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.env.ML_CONTROLLER_URL = 'https://fixture.invalid'
  f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
  f.sqls.ops.prepare("INSERT OR IGNORE INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES(?,'pipeline_execution',?,'success'),(?,'pipeline_execution',?,'success')")
    .run(PREV, 'fix-' + PREV, DAY, 'fix-' + DAY)

  const dates: string[] = []
  for (let ms = Date.parse(PREV + 'T00:00:00Z'); dates.length < 60; ms -= 86400000) {
    if (![0, 6].includes(new Date(ms).getUTCDay())) dates.unshift(new Date(ms).toISOString().slice(0, 10))
  }
  f.sqls.core.prepare("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES(?,30000,10,'green'),(?,30000,10,'green')").run(PREV, dates.at(-2)!)
  f.sqls.market.prepare('INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES(?,.6,60)').run(PREV)
  f.sqls.market.prepare("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES(?,'market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}',?)")
    .run(PREV, PREV + 'T14:00:00Z')
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: PREV, computedAt: PREV + 'T14:00:00Z' })))
  f.seedRiskQuality(PREV)
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: PREV + 'T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  const l3 = {
    artifact_id: 'l3-fixture',
    cohort_id: 'cohort-fixture',
    payload_checksum: 'a'.repeat(64),
    base_artifact_set_checksum: 'b'.repeat(64),
  }
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT OR REPLACE INTO active8_ensemble_pointer_v1(singleton_id,artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum) VALUES(1,?,?,?,?)')
    .run(l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum)
  useV2PrivatePolicy(f.cfg, {
    schema_version: 'l4-distribution-v1',
    feature_schema: 'full-l3-30-all-available-signals-v3',
    model_checksum: 'c'.repeat(64),
    l3_identity: l3,
  })
  if (opts.swingEntry !== undefined) {
    ;(f.cfg.position as any).swingEntry = opts.swingEntry
  }
  f.kvs.set('trading:config', JSON.stringify(f.cfg))

  f.sqls.core.prepare("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(100,'0050','benchmark','TWSE','ETF')").run()
  for (const d of dates) f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close) VALUES(100,?,?)').run(d, d === dates.at(-1) ? 100 : 98)

  opts.symbols.forEach((sym, idx) => {
    const stockId = 200 + idx
    f.sqls.core.prepare("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(?,?,?,'TWSE',?)").run(stockId, sym, 'fix-' + sym, 'SEC' + idx)
    for (const d of dates.slice(-25)) {
      f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,avg_price,volume) VALUES(?,?,?,?,?,?,?,?)')
        .run(stockId, d, 100, 101, 99, 100, 100, 5_000_000)
    }
  })

  const id = '1'.repeat(64)
  const weights: Record<string, number> = {}
  const targets: Record<string, any> = {}
  for (const sym of opts.symbols) {
    weights[sym] = 0.10
    targets[sym] = { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 }
  }
  const basePlan: any = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: 'private_research',
    account_id: 1,
    signal_date: PREV,
    plan_id: id,
    parent_plan_id: null,
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    l3_identity: l3,
    nav_at_decision: 1_000_000,
    account_anchor: { order_watermark: 0, cash: 1_000_000, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights,
    targets,
    constraints: { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: opts.symbols.length, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, basePlan.signal_date, basePlan.policy_identity, 'f'.repeat(64), JSON.stringify(basePlan))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  const review = await sealDailyReview({ plan: basePlan, tradeDate: DAY, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
  await persistDailyReview(f.env.PAPER_DB, basePlan, review, review.finalizedAtMs)

  await withPaperExecutionScope(f.ports, () => replacePendingBuyState(f.env, {
    tradeDate: DAY,
    sourceRecoDate: PREV,
    status: 'ready',
    meta: { l4_plan_id: id },
    pendingBuys: opts.symbols.map((sym) => ({
      symbol: sym,
      name: 'fix-' + sym,
      signal: 'BUY',
      confidence: 0.7,
      ml_entry_price: 100,
      ml_stop_loss: 92,
      ml_target1: null,
      ml_target2: null,
      score: 80,
      debate_verdict: 'APPROVE',
      risk_pct: 0.015,
      kelly_pct: 0.08,
      reason: 'fixture',
      watch_points: ['l4_plan:' + id],
    })),
  }))

  f.ports.nowMs = at(opts.clock)
  f.ports.fetchFrozen = (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    if (url.includes('/orderbook')) return Promise.resolve(opts.orderbooksHandler(url, init))
    if (url.includes('/kbars/')) {
      const bars = makeBarsFromCloses(DAY, [
        { open: 100, high: 100.5, low: 99.5, close: 100 },
        { open: 100, high: 100.5, low: 99.5, close: 100 },
        { open: 100, high: 100.5, low: 99.5, close: 100 },
        { open: 100, high: 100.5, low: 99.8, close: 100.2 },
        { open: 100.2, high: 102.0, low: 100.0, close: 102.0 },
      ]).map((b) => ({ ts: new Date(b.startMs + 8 * 3600_000).toISOString().replace('Z', '+08:00'), ...b }))
      return Promise.resolve(new Response(JSON.stringify({ status: 'ok', data: bars, stream_continuity: { subscribed_at: `${DAY}T08:55:00+08:00` } }), { status: 200 }))
    }
    return Promise.resolve(new Response(JSON.stringify({ status: 'ok', data: {} }), { status: 200 }))
  }
  return f
}

test('Part B-1: absent position.swingEntry preserves Paper grant config digest and returns defaults with missingFields alert list', async () => {
  assert.ok(!('swingEntry' in DEFAULT_TRADING_CONFIG.position), 'DEFAULT_TRADING_CONFIG must not carry swingEntry')
  const merged = buildChampionTradingConfig({})
  assert.ok(!('swingEntry' in merged.position), 'merged config must omit swingEntry when KV omits it')
  const baselineHash = await computeConfigHash(merged)
  const mergedAgain = buildChampionTradingConfig({ position: {} })
  assert.equal(await computeConfigHash(mergedAgain), baselineHash)

  const resolved = resolveSwingEntryConfig(merged)
  assert.equal(resolved.ok, true)
  assert.deepEqual(resolved.errors, [])
  assert.deepEqual(resolved.values, SWING_ENTRY_CONFIG_DEFAULTS)
  assert.deepEqual(resolved.missingFields.sort(), [
    'atrMultiplier',
    'backfillCutoff',
    'firstSignalStart',
    'orTouchToleranceTicks',
    'orWindowMinutes',
    'rsThreshold',
    'signalRecheckMaxRetries',
    'signalRecheckMaxWaitMs',
  ])
})

test('Part B-2: per-field validation catches bad types/ranges/cross-field errors without failing validateTradingConfig', () => {
  const invalidCases: Array<{ label: string; raw: unknown; expectedField: string }> = [
    { label: 'non-object section', raw: 'bad', expectedField: 'position.swingEntry' },
    { label: 'array section', raw: [], expectedField: 'position.swingEntry' },
    { label: 'string orWindowMinutes', raw: { orWindowMinutes: '15' }, expectedField: 'position.swingEntry.orWindowMinutes' },
    { label: 'non-5m orWindowMinutes', raw: { orWindowMinutes: 12 }, expectedField: 'position.swingEntry.orWindowMinutes' },
    { label: 'NaN rsThreshold', raw: { rsThreshold: Number.NaN }, expectedField: 'position.swingEntry.rsThreshold' },
    { label: 'out-of-range rsThreshold', raw: { rsThreshold: 0.5 }, expectedField: 'position.swingEntry.rsThreshold' },
    { label: 'negative atrMultiplier', raw: { atrMultiplier: -1.5 }, expectedField: 'position.swingEntry.atrMultiplier' },
    { label: 'string atrMultiplier', raw: { atrMultiplier: '1.5' }, expectedField: 'position.swingEntry.atrMultiplier' },
    { label: 'bad format firstSignalStart', raw: { firstSignalStart: '9:20' }, expectedField: 'position.swingEntry.firstSignalStart' },
    { label: 'firstSignalStart before orWindow+5', raw: { orWindowMinutes: 15, firstSignalStart: '09:15' }, expectedField: 'position.swingEntry.firstSignalStart' },
    { label: 'float orTouchToleranceTicks', raw: { orTouchToleranceTicks: 1.5 }, expectedField: 'position.swingEntry.orTouchToleranceTicks' },
    { label: 'negative orTouchToleranceTicks', raw: { orTouchToleranceTicks: -1 }, expectedField: 'position.swingEntry.orTouchToleranceTicks' },
    { label: 'number backfillCutoff', raw: { backfillCutoff: 1030 }, expectedField: 'position.swingEntry.backfillCutoff' },
    { label: 'backfillCutoff before firstSignalStart', raw: { firstSignalStart: '09:20', backfillCutoff: '09:15' }, expectedField: 'position.swingEntry.backfillCutoff' },
    { label: 'negative signalRecheckMaxRetries', raw: { signalRecheckMaxRetries: -1 }, expectedField: 'position.swingEntry.signalRecheckMaxRetries' },
    { label: 'over-cap signalRecheckMaxWaitMs', raw: { signalRecheckMaxWaitMs: 25_000 }, expectedField: 'position.swingEntry.signalRecheckMaxWaitMs' },
    { label: 'unknown key', raw: { unknownKnob: 1 }, expectedField: 'position.swingEntry.unknownKnob' },
  ]

  for (const tc of invalidCases) {
    const cfg = buildChampionTradingConfig({
      position: { maxPositions: 5, swingEntry: tc.raw },
      exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
    })
    // Whole-config validation MUST NOT reject unrelated trading/exits on a swingEntry field error.
    assert.deepEqual(validateTradingConfig(cfg), [], `validateTradingConfig must not block whole config for ${tc.label}`)
    const res = resolveSwingEntryConfig(cfg)
    assert.equal(res.ok, false, `expected resolveSwingEntryConfig fail-closed for ${tc.label}`)
    assert.ok(
      res.errors.some((e) => e.field === tc.expectedField),
      `expected error on ${tc.expectedField} for ${tc.label}, got ${JSON.stringify(res.errors)}`,
    )
  }

  // Multi-field invalid config reports every bad field independently (per-field, not short-circuiting).
  const multi = resolveSwingEntryConfig({
    position: {
      ...DEFAULT_TRADING_CONFIG.position,
      swingEntry: { orWindowMinutes: 'bad' as any, atrMultiplier: -2, orTouchToleranceTicks: 9 },
    },
  })
  assert.equal(multi.ok, false)
  assert.equal(multi.errors.length, 3)
  assert.ok(multi.missingFields.includes('rsThreshold'))
})

test('Part B-3: valid non-default KV values drive OR window, RS threshold, ATR multiplier, first signal start, and OR touch ticks', () => {
  // (a) orTouchToleranceTicks: 0 vs 1 across a TW tick band boundary (50.0 -> 49.95)
  const or50Bars = makeBarsFromCloses(DAY, [
    { open: 49.5, high: 50.0, low: 49.4, close: 49.8 },
    { open: 49.8, high: 50.0, low: 49.5, close: 49.8 },
    { open: 49.8, high: 50.0, low: 49.6, close: 49.8 },
    { open: 49.8, high: 49.95, low: 49.7, close: 49.95 }, // 1 tick below 50.0 (tick=0.05)
  ])
  const baseTouchInput = makeSwingInput({
    nowMs: at('09:20:05'),
    bars: or50Bars,
    benchmarkBars: or50Bars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 49.5,
    quote: { price: 49.95, observedAtMs: at('09:20:01') },
    limitUp: 54.4,
    maxBuyPrice: 50.5,
  })
  assert.equal(assessSwingEntry(baseTouchInput).reason, 'swing_waiting_or_touch')
  const with1Tick = assessSwingEntry({
    ...baseTouchInput,
    entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, orTouchToleranceTicks: 1 },
  })
  assert.equal(with1Tick.action, 'pass')
  assert.equal(with1Tick.conditions?.or_touch, true)

  // (b) rsThreshold: 0 vs 0.03
  const rsInput = makeSwingInput() // stockReturn +2%, benchmark 0% -> relativeReturn = +0.02
  assert.equal(assessSwingEntry(rsInput).action, 'pass')
  const stricterRs = assessSwingEntry({
    ...rsInput,
    entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, rsThreshold: 0.03 },
  })
  assert.equal(stricterRs.action, 'defer')
  assert.equal(stricterRs.reason, 'swing_waiting_relative_strength')

  // (c) atrMultiplier: 1.5 vetoes delta=1.2*atr5, while 1.0 passes (both assessAtrOnce & assessSecondBreakout)
  const atrBars = makeBarsFromCloses(DAY, [
    { open: 100, high: 101, low: 100, close: 100 },
    { open: 100, high: 101, low: 100, close: 100 },
    { open: 100, high: 101, low: 100, close: 100 },
    { open: 100, high: 100.5, low: 99.8, close: 100 },
    { open: 100, high: 101.2, low: 100, close: 101.2 }, // delta=1.2, atr5=(1+1+1+0.7+1.2)/5=0.98 -> 1.5*0.98=1.47 (veto), 1.0*0.98=0.98 (pass)
  ])
  const atrInput = makeSwingInput({
    bars: atrBars,
    benchmarkBars: atrBars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    quote: { price: 101.2, observedAtMs: at('09:25:01') },
  })
  assert.equal(assessAtrOnce(atrInput).status, 'veto')
  assert.equal(assessSecondBreakout(atrInput).status, 'weak_waiting')
  const atrLower = { ...atrInput, entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, atrMultiplier: 1.0 } }
  assert.equal(assessAtrOnce(atrLower).status, 'passed')
  assert.equal(assessSecondBreakout(atrLower).status, 'passed')

  // (d) orWindowMinutes=10 + firstSignalStart='09:15'
  const or10Bars = makeBarsFromCloses(DAY, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 102.0, low: 100.0, close: 102.0 }, // 09:10-09:14 breakout bar
  ])
  assert.deepEqual(openingRangeFromBars(or10Bars, DAY, 10), { high: 100.5, low: 99.5 })
  assert.equal(openingRangeFromBars(or10Bars.slice(0, 10), DAY, 15), null)
  const earlyInput = makeSwingInput({
    nowMs: at('09:15:05'),
    bars: or10Bars,
    benchmarkBars: or10Bars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    quote: { price: 102.0, observedAtMs: at('09:15:01') },
  })
  assert.equal(assessSwingEntry(earlyInput).reason, 'swing_entry_window_not_open')
  const earlyWithKv = assessSwingEntry({
    ...earlyInput,
    entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, orWindowMinutes: 10, firstSignalStart: '09:15', firstSignalOffsetMinutes: 15 },
  })
  assert.equal(earlyWithKv.action, 'pass')
})

test('Part B-4: replay parity under defaults matches omitted entryConfig across an entire 09:00..13:20 session', () => {
  const blocks = Array.from({ length: 52 }, (_, idx) => {
    const base = idx < 3 ? 100 : idx === 3 ? 99.8 : idx === 4 ? 100.8 : idx === 6 ? 103.5 : 101 + (idx % 4) * 0.2
    return { open: base, high: base + 0.5, low: base - 0.3, close: base + 0.2, volume: 100 + idx }
  })
  const bars = makeBarsFromCloses(DAY, blocks)
  const bench = bars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 }))
  const kvDefaults: SwingEntryConfig = {
    orWindowMinutes: 15,
    rsThreshold: 0,
    atrMultiplier: 1.5,
    firstSignalStart: '09:20',
    orTouchToleranceTicks: 0,
    backfillCutoff: null,
    signalRecheckMaxRetries: 2,
    signalRecheckMaxWaitMs: 3000,
  }
  const explicitResolution = resolveSwingEntryConfig({
    position: { ...DEFAULT_TRADING_CONFIG.position, swingEntry: kvDefaults },
  })
  assert.equal(explicitResolution.ok, true)
  assert.deepEqual(explicitResolution.missingFields, [])
  const absentResolution = resolveSwingEntryConfig(DEFAULT_TRADING_CONFIG)

  for (let min = 15; min <= 260; min += 5) {
    const nowMs = at('09:00') + min * MIN + 3_000
    const quotePrice = bars[Math.min(bars.length - 1, min - 1)].close
    const baseInput = makeSwingInput({
      nowMs,
      bars,
      benchmarkBars: bench,
      quote: { price: quotePrice, observedAtMs: nowMs - 1_000 },
      maxBuyPrice: 106,
    })
    const legacySwing = assessSwingEntry(baseInput)
    const absentSwing = assessSwingEntry({ ...baseInput, entryConfig: absentResolution.values })
    const explicitSwing = assessSwingEntry({ ...baseInput, entryConfig: explicitResolution.values })
    assert.deepEqual(absentSwing, legacySwing, `assessSwingEntry absent parity at +${min}m`)
    assert.deepEqual(explicitSwing, legacySwing, `assessSwingEntry explicit parity at +${min}m`)

    const legacyAtr = assessAtrOnce(baseInput)
    const explicitAtr = assessAtrOnce({ ...baseInput, entryConfig: explicitResolution.values })
    assert.deepEqual(explicitAtr, legacyAtr, `assessAtrOnce parity at +${min}m`)

    const legacySecond = assessSecondBreakout(baseInput)
    const explicitSecond = assessSecondBreakout({ ...baseInput, entryConfig: explicitResolution.values })
    assert.deepEqual(explicitSecond, legacySecond, `assessSecondBreakout parity at +${min}m`)
  }
})

test('Part B-5: createSwingEntryAssessor fails closed on invalid swingEntry config and absent KV writes once-daily alert', async () => {
  const f = await setupIntradayHarness({
    symbols: ['2330'],
    clock: '09:25:05',
    swingEntry: { atrMultiplier: 'bad' },
    orderbooksHandler: () => new Response(JSON.stringify({
      status: 'ok',
      data: {
        '2330': {
          status: 'ok', symbol: '2330', lot_type: 'board_lot',
          bid_prices: [101.5, 101.0, 100.5, 100.0, 99.5], bid_volumes: [50, 50, 50, 50, 50],
          ask_prices: [102.0, 102.5, 103.0, 103.5, 104.0], ask_volumes: [50, 50, 50, 50, 50],
          last: 102.0, reference_price: 100, quote_age_ms: 100,
          source_time: `${DAY}T09:25:02+08:00`, confirmed_at: `${DAY}T09:25:02+08:00`,
        },
      },
      errors: {},
    }), { status: 200 }),
  })

  // Direct assessor fail-closed check
  const invalidRes = resolveSwingEntryConfig(f.cfg)
  assert.equal(invalidRes.ok, false)
  const assess = createSwingEntryAssessor(f.env, DAY, f.cfg.position.strongBreakoutMaxEntryChasePct, {
    entryDeadlineMs: at('13:20'),
    quoteMaxAgeMs: 90_000,
    swingEntry: invalidRes,
  })
  const scoped = await withPaperExecutionScope(f.ports, () => assess({
    symbol: '2330', name: 'fix-2330', signal: 'BUY', confidence: 0.7,
    ml_entry_price: 100, ml_stop_loss: 92, ml_target1: null, ml_target2: null,
    score: 80, debate_verdict: 'APPROVE', risk_pct: 0.015, kelly_pct: 0.08,
    reason: 'fixture', watch_points: ['l4_plan:' + '1'.repeat(64)],
  }, 102.0))
  assert.equal(scoped.result.assessment.action, 'defer')
  assert.equal(scoped.result.assessment.reason, 'swing_entry_config_invalid')

  // End-to-end runIntradayCheck with invalid swingEntry: does NOT throw getTradingConfig error, places 0 orders, records defer/swing_entry_config_invalid
  await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
  const events = f.sqls.paper.prepare("SELECT status, reason FROM paper_execution_events WHERE symbol='2330' AND event_type='intraday_technical_decision'").all() as any[]
  assert.ok(events.some((e) => e.status === 'defer' && e.reason === 'swing_entry_config_invalid'))
  const orders = f.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_orders').get() as any
  assert.equal(orders.n, 0)

  // Absent swingEntry writes once-daily default alert key in KV without failing trading
  const fAbsent = await setupIntradayHarness({
    symbols: ['2330'],
    clock: '09:22:05',
    orderbooksHandler: () => new Response(JSON.stringify({
      status: 'ok',
      data: {
        '2330': {
          status: 'ok', symbol: '2330', lot_type: 'board_lot',
          bid_prices: [101.5, 101.0, 100.5, 100.0, 99.5], bid_volumes: [50, 50, 50, 50, 50],
          ask_prices: [102.0, 102.5, 103.0, 103.5, 104.0], ask_volumes: [50, 50, 50, 50, 50],
          last: 102.0, reference_price: 100, quote_age_ms: 100,
          source_time: `${DAY}T09:22:02+08:00`, confirmed_at: `${DAY}T09:22:02+08:00`,
        },
      },
      errors: {},
    }), { status: 200 }),
  })
  await withPaperExecutionScope(fAbsent.ports, () => runIntradayCheck(fAbsent.env))
  const alertRaw = fAbsent.kvs.get(`paper:alert:swing-entry-kv-defaults:${DAY}`)
  assert.ok(alertRaw, 'absent position.swingEntry must record once-daily default alert')
  const alert = JSON.parse(alertRaw)
  assert.ok(alert.missingFields.includes('orWindowMinutes'))
})

test('Part C(a): simtrade_active records defer/market_in_call_auction instead of error and never submits an order', async () => {
  assert.equal(isSimtradeActiveDiagnostic('8932:simtrade_active;lot_type=board_lot;message=Latest_BidAsk_callback_is_simtrade'), true)
  assert.equal(isSimtradeActiveDiagnostic('8932:waiting_callback;lot_type=board_lot'), false)
  assert.equal(isSimtradeActiveDiagnostic('8932:stale_depth;lot_type=board_lot'), false)

  // Case 1: ALL pending symbols in simtrade_active -> no throw, no intraday-error KV, defer/market_in_call_auction, 0 orders
  const fAll = await setupIntradayHarness({
    symbols: ['8932'],
    clock: '09:22:05',
    orderbooksHandler: () => new Response(JSON.stringify({
      detail: {
        status: 'empty',
        errors: {
          '8932': { status: 'simtrade_active', symbol: '8932', lot_type: 'board_lot', simtrade_active: true },
        },
      },
    }), { status: 503 }),
  })
  await withPaperExecutionScope(fAll.ports, () => runIntradayCheck(fAll.env))
  assert.equal(fAll.kvs.get(`scheduler:run:intraday-error:${DAY}`), undefined, 'simtrade_active must not record intraday-error KV')
  const allEvents = fAll.sqls.paper.prepare("SELECT status, reason, detail_json FROM paper_execution_events WHERE symbol='8932'").all() as any[]
  assert.ok(allEvents.some((e) => e.status === 'defer' && e.reason === 'market_in_call_auction'), `expected defer/market_in_call_auction, got ${JSON.stringify(allEvents)}`)
  assert.ok(!allEvents.some((e) => e.status === 'error'), 'simtrade_active must never record status=error')
  assert.equal((fAll.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_orders').get() as any).n, 0)

  // Case 2: Mixed simtrade_active (8932) + waiting_callback (3045) + valid quote (2330)
  const fMixed = await setupIntradayHarness({
    symbols: ['8932', '3045', '2330'],
    clock: '09:22:05',
    orderbooksHandler: () => new Response(JSON.stringify({
      status: 'partial',
      data: {
        '2330': {
          status: 'ok', symbol: '2330', lot_type: 'board_lot',
          bid_prices: [101.5, 101.0, 100.5, 100.0, 99.5], bid_volumes: [50, 50, 50, 50, 50],
          ask_prices: [102.0, 102.5, 103.0, 103.5, 104.0], ask_volumes: [50, 50, 50, 50, 50],
          last: 102.0, reference_price: 100, quote_age_ms: 100,
          source_time: `${DAY}T09:22:02+08:00`, confirmed_at: `${DAY}T09:22:02+08:00`,
        },
      },
      errors: {
        '8932': { status: 'simtrade_active', symbol: '8932', lot_type: 'board_lot', simtrade_active: true },
        '3045': { status: 'waiting_callback', symbol: '3045', lot_type: 'board_lot' },
      },
    }), { status: 200 }),
  })
  await withPaperExecutionScope(fMixed.ports, () => runIntradayCheck(fMixed.env))
  const e8932 = fMixed.sqls.paper.prepare("SELECT status, reason FROM paper_execution_events WHERE symbol='8932'").all() as any[]
  const e3045 = fMixed.sqls.paper.prepare("SELECT status, reason FROM paper_execution_events WHERE symbol='3045'").all() as any[]
  assert.ok(e8932.some((e) => e.status === 'defer' && e.reason === 'market_in_call_auction'))
  assert.ok(!e8932.some((e) => e.status === 'error'))
  assert.ok(e3045.some((e) => e.status === 'error' && e.reason === 'or15_market_data_unavailable'))
  const errKv = JSON.parse(fMixed.kvs.get(`scheduler:run:intraday-error:${DAY}`)!)
  assert.deepEqual(errKv.symbols, ['3045'])
})

test('Part C(b): recheckSignalBoundaryOrderbooks enforces retry count, maxWaitMs budget, and retries only waiting_callback/stale_depth', async () => {
  assert.equal(isRetryableOrderbookDiagnostic('3045:waiting_callback;lot_type=board_lot'), true)
  assert.equal(isRetryableOrderbookDiagnostic('1216:stale_depth;lot_type=board_lot'), true)
  assert.equal(isRetryableOrderbookDiagnostic('8932:simtrade_active;lot_type=board_lot'), false)
  assert.equal(isRetryableOrderbookDiagnostic('2330:proxy_disconnected;lot_type=board_lot'), false)

  const sampleQuote: IntradayOHLC = { last: 100, bid: 99.5, ask: 100.5, source: 'shioaji', quoteTime: `${DAY}T09:25:01+08:00` }

  // 1. maxRetries=0 -> initial call only, 0 retries, 0 sleeps
  {
    const calls: string[][] = []
    const sleeps: number[] = []
    const res = await recheckSignalBoundaryOrderbooks({
      symbols: ['3045'],
      maxRetries: 0,
      maxWaitMs: 3000,
      fetchOrderbooks: async (syms) => { calls.push(syms); return new Map() },
      getDiagnostic: () => '3045:waiting_callback;lot_type=board_lot',
      nowMs: () => 1000,
      sleep: async (ms) => { sleeps.push(ms) },
    })
    assert.equal(calls.length, 1)
    assert.equal(res.retriesExecuted, 0)
    assert.equal(res.totalWaitMs, 0)
    assert.deepEqual(sleeps, [])
  }

  // 2. maxWaitMs=0 -> initial call only, 0 retries, 0 sleeps
  {
    const calls: string[][] = []
    const res = await recheckSignalBoundaryOrderbooks({
      symbols: ['1216'],
      maxRetries: 3,
      maxWaitMs: 0,
      fetchOrderbooks: async (syms) => { calls.push(syms); return new Map() },
      getDiagnostic: () => '1216:stale_depth;lot_type=board_lot',
      nowMs: () => 1000,
      sleep: async () => { throw new Error('must not sleep when maxWaitMs=0') },
    })
    assert.equal(calls.length, 1)
    assert.equal(res.retriesExecuted, 0)
    assert.equal(res.totalWaitMs, 0)
  }

  // 3. waiting_callback recovers on retry 1 -> stops early without retry 2; simtrade_active never retried
  {
    let clock = 10_000
    const calls: string[][] = []
    const sleeps: number[] = []
    const diags = new Map<string, string>([
      ['3045', '3045:waiting_callback;lot_type=board_lot'],
      ['8932', '8932:simtrade_active;lot_type=board_lot'],
    ])
    const res = await recheckSignalBoundaryOrderbooks({
      symbols: ['3045', '8932'],
      maxRetries: 3,
      maxWaitMs: 3000,
      fetchOrderbooks: async (syms) => {
        calls.push(syms)
        if (calls.length === 2) return new Map([['3045', sampleQuote]])
        return new Map()
      },
      getDiagnostic: (s) => diags.get(s),
      nowMs: () => clock,
      sleep: async (ms) => { sleeps.push(ms); clock += ms },
    })
    assert.deepEqual(calls, [['3045', '8932'], ['3045']])
    assert.equal(res.retriesExecuted, 1)
    assert.equal(res.recovered.has('3045'), true)
    assert.equal(res.recovered.has('8932'), false)
    assert.equal(res.totalWaitMs, 1000)
    assert.deepEqual(sleeps, [1000])
  }

  // 4. stale_depth persists -> bounded by exact maxRetries AND maxWaitMs even when fetch latency consumes budget
  {
    let clock = 50_000
    const calls: string[][] = []
    const sleeps: number[] = []
    const res = await recheckSignalBoundaryOrderbooks({
      symbols: ['1216'],
      maxRetries: 3,
      maxWaitMs: 1200,
      fetchOrderbooks: async (syms) => {
        calls.push(syms)
        clock += 500 // each fetch takes 500ms
        return new Map()
      },
      getDiagnostic: () => '1216:stale_depth;lot_type=board_lot',
      nowMs: () => clock,
      sleep: async (ms) => { sleeps.push(ms); clock += ms },
    })
    // Initial fetch leaves 700ms budget -> retry 1 sleeps 400ms (1200/3), fetch +500ms -> elapsed 1400ms > 1200ms -> stops!
    assert.equal(res.retriesExecuted, 1)
    assert.equal(calls.length, 2)
    assert.deepEqual(sleeps, [400])
    assert.ok(res.totalWaitMs <= 1200)
  }

  // 5. Exact maxRetries cap when fetches are instant
  {
    let clock = 100_000
    const calls: string[][] = []
    const sleeps: number[] = []
    const res = await recheckSignalBoundaryOrderbooks({
      symbols: ['1216'],
      maxRetries: 2,
      maxWaitMs: 2000,
      fetchOrderbooks: async (syms) => { calls.push(syms); return new Map() },
      getDiagnostic: () => '1216:stale_depth;lot_type=board_lot',
      nowMs: () => clock,
      sleep: async (ms) => { sleeps.push(ms); clock += ms },
    })
    assert.equal(res.retriesExecuted, 2)
    assert.equal(calls.length, 3)
    assert.deepEqual(sleeps, [1000, 1000])
    assert.equal(res.totalWaitMs, 2000)
  }
})
