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
import { assessSecondBreakout, authorizeSecondWaitingDeadline, SECOND_BREAKOUT_POLICY } from './paperSecondBreakout'
import { openingRangeFromBars } from './paperOrRangeState'
import { createSwingEntryAssessor } from './paperSwingAssessment'
import {
  isCallAuctionDiagnostic,
  isEligibleBackfillCandidate,
  isEligibleBackfillDonor,
  isRetryableOrderbookDiagnostic,
  recheckSignalBoundaryOrderbooks,
  runIntradayCheck,
} from './paperEntryTasks'
import {
  batchGetExecutionOrderbooks,
  isCallAuctionDiagnosticText,
  isCallAuctionOrderbookStatus,
  type IntradayOHLC,
} from './paperIntradayData'
import { checkL4RotationGate } from './l4RotationGate'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import {
  applyBackfillsToDailyReview,
  persistDailyReview,
  sealDailyReview,
  selectL4InPlanBackfills,
  validateDailyReview,
} from './paperDailyPlan'
import { readL4ExecutionPlan } from './paperDailyPlanRuntime'
import { loadPendingBuySnapshot, replacePendingBuyState } from './pendingBuyStore'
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
  backupTargets?: Record<string, { expected_return_gross: number }>
  forbiddenBuys?: string[] | null
  forbiddenBuyReasons?: Record<string, string>
  planRiskLimits?: { buys_halted?: boolean }
  clock: string
  swingEntry?: unknown
  orderbooksHandler: (url: string, init?: RequestInit) => Response | Promise<Response>
  kbarsHandler?: (symbol: string) => Array<{ startMs: number; open: number; high: number; low: number; close: number; volume: number }> | Response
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

  const allStockSymbols = [...new Set([...opts.symbols, ...Object.keys(opts.backupTargets ?? {})])]
  allStockSymbols.forEach((sym, idx) => {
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
  for (const [sym, info] of Object.entries(opts.backupTargets ?? {})) {
    weights[sym] = 0
    targets[sym] = { weight: 0, current_weight: 0, locked: false, expected_return_gross: info.expected_return_gross }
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
    ...(opts.forbiddenBuys === null ? {} : { forbidden_buys: opts.forbiddenBuys ?? [] }),
    ...(opts.forbiddenBuyReasons ? { forbidden_buy_reasons: opts.forbiddenBuyReasons } : {}),
    ...(opts.planRiskLimits ? { risk_limits: opts.planRiskLimits } : {}),
    constraints: { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: Object.keys(targets).length, preselection: false },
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
      const sym = url.split('/kbars/')[1]?.split('?')[0] ?? ''
      const handled = opts.kbarsHandler ? opts.kbarsHandler(sym) : null
      if (handled instanceof Response) return Promise.resolve(handled)
      const rawBars = handled
        ?? makeBarsFromCloses(DAY, [
          { open: 100, high: 100.5, low: 99.5, close: 100 },
          { open: 100, high: 100.5, low: 99.5, close: 100 },
          { open: 100, high: 100.5, low: 99.5, close: 100 },
          { open: 100, high: 100.5, low: 99.8, close: 100.2 },
          { open: 100.2, high: 102.0, low: 100.0, close: 102.0 },
        ])
      const bars = rawBars.map((b) => ({ ts: new Date(b.startMs + 8 * 3600_000).toISOString().replace('Z', '+08:00'), ...b }))
      return Promise.resolve(new Response(JSON.stringify({ status: 'ok', data: bars, subscribed_at: `${DAY}T08:55:00+08:00` }), { status: 200 }))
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
  assert.deepEqual(resolved.warnings, [])
  assert.deepEqual(resolved.values, SWING_ENTRY_CONFIG_DEFAULTS)
  assert.equal(SWING_ENTRY_CONFIG_DEFAULTS.rsBetaAdjusted, false)
  assert.equal(SWING_ENTRY_CONFIG_DEFAULTS.signalRecheckMaxRetries, 1)
  assert.equal(SWING_ENTRY_CONFIG_DEFAULTS.signalRecheckMaxWaitMs, 2000)
  assert.deepEqual(resolved.missingFields.sort(), [
    'atrMultiplier',
    'backfillCutoff',
    'firstSignalStart',
    'orTouchToleranceTicks',
    'orWindowMinutes',
    'rsBetaAdjusted',
    'rsThreshold',
    'signalRecheckMaxRetries',
    'signalRecheckMaxWaitMs',
  ])

  // Contract test: Worker SWING_ENTRY_CONFIG_DEFAULTS must match config/kv/manifest.json defaults exactly.
  const manifest = JSON.parse(readFileSync(new URL('../../../config/kv/manifest.json', import.meta.url), 'utf8'))
  const manifestDefaults = manifest.keys['trading:config'].fields['position.swingEntry'].default
  const { firstSignalOffsetMinutes: _derived, ...workerDefaults } = SWING_ENTRY_CONFIG_DEFAULTS
  assert.deepEqual(workerDefaults, manifestDefaults)
})

test('Part B-2: narrowed fail-closed scope — core 4 fields fail closed; auxiliary 5 & unknown keys degrade only that field with warning', () => {
  const coreFailCases: Array<{ label: string; raw: unknown; expectedField: string }> = [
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
  ]

  for (const tc of coreFailCases) {
    const cfg = buildChampionTradingConfig({
      position: { maxPositions: 5, swingEntry: tc.raw },
      exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
    })
    assert.deepEqual(validateTradingConfig(cfg), [], `validateTradingConfig must not block whole config for ${tc.label}`)
    const res = resolveSwingEntryConfig(cfg)
    assert.equal(res.ok, false, `expected resolveSwingEntryConfig fail-closed for ${tc.label}`)
    assert.ok(
      res.errors.some((e) => e.field === tc.expectedField),
      `expected error on ${tc.expectedField} for ${tc.label}, got ${JSON.stringify(res.errors)}`,
    )
  }

  // Auxiliary/default-off 5 fields & unknown keys degrade ONLY that field to its safest value + warning, ok remains true.
  const degradeCases: Array<{
    label: string
    raw: Record<string, unknown>
    expectedField: string
    verify: (v: typeof SWING_ENTRY_CONFIG_DEFAULTS) => void
  }> = [
    {
      label: 'float orTouchToleranceTicks -> 0',
      raw: { orTouchToleranceTicks: 1.5, rsThreshold: 0.01 },
      expectedField: 'position.swingEntry.orTouchToleranceTicks',
      verify: (v) => { assert.equal(v.orTouchToleranceTicks, 0); assert.equal(v.rsThreshold, 0.01) },
    },
    {
      label: 'negative orTouchToleranceTicks -> 0',
      raw: { orTouchToleranceTicks: -1 },
      expectedField: 'position.swingEntry.orTouchToleranceTicks',
      verify: (v) => { assert.equal(v.orTouchToleranceTicks, 0) },
    },
    {
      label: 'string rsBetaAdjusted -> false',
      raw: { rsBetaAdjusted: 'true', atrMultiplier: 1.2 },
      expectedField: 'position.swingEntry.rsBetaAdjusted',
      verify: (v) => { assert.equal(v.rsBetaAdjusted, false); assert.equal(v.atrMultiplier, 1.2) },
    },
    {
      label: 'number backfillCutoff -> null',
      raw: { backfillCutoff: 1030 },
      expectedField: 'position.swingEntry.backfillCutoff',
      verify: (v) => { assert.equal(v.backfillCutoff, null) },
    },
    {
      label: 'backfillCutoff before firstSignalStart -> null',
      raw: { firstSignalStart: '09:20', backfillCutoff: '09:15' },
      expectedField: 'position.swingEntry.backfillCutoff',
      verify: (v) => { assert.equal(v.backfillCutoff, null); assert.equal(v.firstSignalStart, '09:20') },
    },
    {
      label: 'non-5m backfillCutoff -> null',
      raw: { backfillCutoff: '10:32' },
      expectedField: 'position.swingEntry.backfillCutoff',
      verify: (v) => { assert.equal(v.backfillCutoff, null) },
    },
    {
      label: 'negative signalRecheckMaxRetries -> 0',
      raw: { signalRecheckMaxRetries: -1 },
      expectedField: 'position.swingEntry.signalRecheckMaxRetries',
      verify: (v) => { assert.equal(v.signalRecheckMaxRetries, 0) },
    },
    {
      label: 'over-cap signalRecheckMaxWaitMs -> 0',
      raw: { signalRecheckMaxWaitMs: 25_000 },
      expectedField: 'position.swingEntry.signalRecheckMaxWaitMs',
      verify: (v) => { assert.equal(v.signalRecheckMaxWaitMs, 0) },
    },
    {
      label: 'unknown key -> warn only',
      raw: { unknownKnob: 1, orWindowMinutes: 10, firstSignalStart: '09:15' },
      expectedField: 'position.swingEntry.unknownKnob',
      verify: (v) => { assert.equal(v.orWindowMinutes, 10); assert.equal(v.firstSignalStart, '09:15') },
    },
  ]

  for (const tc of degradeCases) {
    const cfg = buildChampionTradingConfig({
      position: { maxPositions: 5, swingEntry: tc.raw },
      exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 },
    })
    assert.deepEqual(validateTradingConfig(cfg), [])
    const res = resolveSwingEntryConfig(cfg)
    assert.equal(res.ok, true, `auxiliary/unknown field must not block swing entry for ${tc.label}`)
    assert.deepEqual(res.errors, [])
    assert.ok(
      res.warnings.some((w) => w.field === tc.expectedField),
      `expected warning on ${tc.expectedField} for ${tc.label}, got ${JSON.stringify(res.warnings)}`,
    )
    tc.verify(res.values)
  }

  // Multi-field invalid config separates core errors and auxiliary warnings independently.
  const multi = resolveSwingEntryConfig({
    position: {
      ...DEFAULT_TRADING_CONFIG.position,
      swingEntry: { orWindowMinutes: 'bad' as any, atrMultiplier: -2, orTouchToleranceTicks: 9 },
    },
  })
  assert.equal(multi.ok, false)
  assert.equal(multi.errors.length, 2)
  assert.equal(multi.warnings.length, 1)
  assert.equal(multi.values.orTouchToleranceTicks, 0)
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
  assert.deepEqual(openingRangeFromBars(or10Bars, DAY, [], 10), { high: 100.5, low: 99.5 })
  assert.equal(openingRangeFromBars(or10Bars.slice(0, 10), DAY, [], 15), null)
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
    rsBetaAdjusted: false,
    backfillCutoff: null,
    signalRecheckMaxRetries: 1,
    signalRecheckMaxWaitMs: 2000,
  }
  const explicitResolution = resolveSwingEntryConfig({
    position: { ...DEFAULT_TRADING_CONFIG.position, swingEntry: kvDefaults },
  })
  assert.equal(explicitResolution.ok, true)
  assert.deepEqual(explicitResolution.missingFields, [])
  assert.deepEqual(explicitResolution.warnings, [])
  const absentResolution = resolveSwingEntryConfig(DEFAULT_TRADING_CONFIG)

  const goldenSignals: Array<[number, string, string]> = []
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
    goldenSignals.push([min, legacySwing.action, legacySwing.reason])

    const legacyAtr = assessAtrOnce(baseInput)
    const explicitAtr = assessAtrOnce({ ...baseInput, entryConfig: explicitResolution.values })
    assert.deepEqual(explicitAtr, legacyAtr, `assessAtrOnce parity at +${min}m`)

    const legacySecond = assessSecondBreakout(baseInput)
    const explicitSecond = assessSecondBreakout({ ...baseInput, entryConfig: explicitResolution.values })
    assert.deepEqual(explicitSecond, legacySecond, `assessSecondBreakout parity at +${min}m`)
  }
  // Golden fixture invariant: 09:15 not open, 09:20 waiting OR touch, 09:25 first pass.
  assert.deepEqual(goldenSignals.slice(0, 3), [
    [15, 'defer', 'swing_entry_window_not_open'],
    [20, 'defer', 'swing_waiting_or_touch'],
    [25, 'pass', 'swing_or15_vwap_relative_strength'],
  ])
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
  assert.equal(isCallAuctionDiagnostic('8932:simtrade_active;lot_type=board_lot;message=Latest_BidAsk_callback_is_simtrade'), true)
  assert.equal(isCallAuctionDiagnostic('8932:simtrade_only;lot_type=board_lot;message=Only_simtrade_BidAsk_callbacks_have_arrived_in_this_session'), true)
  assert.equal(isCallAuctionDiagnostic('8932:waiting_callback;lot_type=board_lot'), false)
  assert.equal(isCallAuctionDiagnostic('8932:stale_depth;lot_type=board_lot'), false)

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
  const simActiveEvt = allEvents.find((e) => e.status === 'defer' && e.reason === 'market_in_call_auction')
  assert.ok(simActiveEvt, `expected defer/market_in_call_auction, got ${JSON.stringify(allEvents)}`)
  const simActiveDetail = JSON.parse(simActiveEvt.detail_json)
  assert.equal(simActiveDetail.simtrade_status, 'simtrade_active')
  assert.equal(simActiveDetail.simtrade_active, true, 'existing simtrade_active events must keep detail.simtrade_active===true')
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

test('Part B-6 (Arm ②): beta-adjusted RS uses existing paperPortfolioRisk.betaOf and fails closed (swing_beta_unavailable) when beta is missing', async () => {
  // Unit level: stockReturn = +2.5%, benchmarkReturn = +2.0%
  // Raw RS = +0.5% >= 0 (passes). With beta = 2.0: 0.025 - 2*0.02 = -0.015 < 0 (defers). With beta = 0.5: +0.015 >= 0 (passes).
  const bars = makeBarsFromCloses(DAY, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.3, low: 99.8, close: 100.2 }, // stays below ORH=100.5 so 09:25 is the sole breakout candidate
    { open: 100.2, high: 102.0, low: 100.0, close: 102.0 },
  ])
  const benchBars = bars.map((b, i) => ({
    ...b,
    open: 100,
    high: i >= 20 ? 101.5 : 100,
    low: 100,
    close: i >= 20 ? 101.5 : 100,
  }))
  const base = makeSwingInput({
    bars,
    benchmarkBars: benchBars,
    quote: { price: 102.0, observedAtMs: at('09:25:01') },
    maxBuyPrice: 102.0,
  })
  // Default rsBetaAdjusted=false -> raw RS passes
  assert.equal(assessSwingEntry(base).action, 'pass')
  // rsBetaAdjusted=true, beta=2.0 -> defers swing_waiting_relative_strength
  const highBeta = assessSwingEntry({
    ...base,
    beta: 2.0,
    entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, rsBetaAdjusted: true },
  })
  assert.equal(highBeta.action, 'defer')
  assert.equal(highBeta.reason, 'swing_waiting_relative_strength')
  assert.equal(highBeta.conditions?.relative_strength, false)
  // rsBetaAdjusted=true, beta=0.5 -> passes
  const lowBeta = assessSwingEntry({
    ...base,
    beta: 0.5,
    entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, rsBetaAdjusted: true },
  })
  assert.equal(lowBeta.action, 'pass')
  // rsBetaAdjusted=true, beta=null -> NEVER falls back to raw RS; defers swing_beta_unavailable
  const noBeta = assessSwingEntry({
    ...base,
    beta: null,
    entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, rsBetaAdjusted: true },
  })
  assert.equal(noBeta.action, 'defer')
  assert.equal(noBeta.reason, 'swing_beta_unavailable')
  assert.equal(noBeta.conditions?.relative_strength, false)
  const atrNoBeta = assessAtrOnce({
    ...base,
    beta: null,
    entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, rsBetaAdjusted: true },
  })
  assert.equal(atrNoBeta.status, 'waiting')
  assert.equal(atrNoBeta.reason, 'swing_beta_unavailable')

  // Integration through createSwingEntryAssessor: canonical_market_daily drives betaOf
  const f = await setupIntradayHarness({
    symbols: ['2330'],
    clock: '09:25:05',
    swingEntry: { rsBetaAdjusted: true },
    orderbooksHandler: () => new Response(JSON.stringify({ status: 'ok', data: {}, errors: {} }), { status: 200 }),
    kbarsHandler: (sym) => (sym === '0050' ? benchBars : bars),
  })
  // Case A: no canonical_market_daily rows -> betaOf returns null -> swing_beta_unavailable (no raw RS fallback)
  const pending = {
    symbol: '2330', name: 'fix-2330', signal: 'BUY', confidence: 0.7,
    ml_entry_price: 100, ml_stop_loss: 92, ml_target1: null, ml_target2: null,
    score: 80, debate_verdict: 'APPROVE', risk_pct: 0.015, kelly_pct: 0.08,
    reason: 'fixture', watch_points: ['l4_plan:' + '1'.repeat(64)],
  }
  const assessMissing = createSwingEntryAssessor(f.env, DAY, f.cfg.position.strongBreakoutMaxEntryChasePct, {
    entryDeadlineMs: at('13:20'),
    quoteMaxAgeMs: 90_000,
    swingEntry: resolveSwingEntryConfig(f.cfg),
    betaRiskLimits: { correlationWindow: 20, minCorrelationOverlap: 10 },
  })
  const missingBetaRes = await withPaperExecutionScope(f.ports, () => assessMissing(pending, 102.0, {
    last: 102.0, bid: 101.5, ask: 102.0, source: 'shioaji', quoteTime: `${DAY}T09:25:02+08:00`,
  }))
  assert.equal(missingBetaRes.result.assessment.action, 'defer')
  assert.equal(missingBetaRes.result.assessment.reason, 'swing_beta_unavailable')

  // Case B: seed 25 sessions of canonical_market_daily where r(2330) = 2 * r(0050) -> beta = 2.0 -> defers swing_waiting_relative_strength
  let pBench = 100
  let pStock = 100
  const histDates: string[] = []
  for (let ms = Date.parse(PREV + 'T00:00:00Z'); histDates.length < 25; ms -= 86_400_000) {
    if (![0, 6].includes(new Date(ms).getUTCDay())) histDates.unshift(new Date(ms).toISOString().slice(0, 10))
  }
  for (let i = 0; i < histDates.length; i += 1) {
    const r = i === 0 ? 0 : (i % 2 === 0 ? 0.01 : -0.008)
    pBench = pBench * (1 + r)
    pStock = pStock * (1 + 2 * r)
    f.sqls.market.prepare("INSERT INTO canonical_market_daily(stock_id,date,source,adj_close,close,lineage_json,as_of_date) VALUES(?,?,'finlab.price',?,?,?,?)")
      .run('0050', histDates[i], pBench, pBench, '{}', histDates[i])
    f.sqls.market.prepare("INSERT INTO canonical_market_daily(stock_id,date,source,adj_close,close,lineage_json,as_of_date) VALUES(?,?,'finlab.price',?,?,?,?)")
      .run('2330', histDates[i], pStock, pStock, '{}', histDates[i])
  }
  const assessHighBeta = createSwingEntryAssessor(f.env, DAY, f.cfg.position.strongBreakoutMaxEntryChasePct, {
    entryDeadlineMs: at('13:20'),
    quoteMaxAgeMs: 90_000,
    swingEntry: resolveSwingEntryConfig(f.cfg),
    betaRiskLimits: { correlationWindow: 20, minCorrelationOverlap: 10 },
  })
  const highBetaRes = await withPaperExecutionScope(f.ports, () => assessHighBeta(pending, 102.0, {
    last: 102.0, bid: 101.5, ask: 102.0, source: 'shioaji', quoteTime: `${DAY}T09:25:02+08:00`,
  }))
  assert.equal(highBetaRes.result.assessment.action, 'defer')
  assert.equal(highBetaRes.result.assessment.conditions?.relative_strength, false)
  assert.equal(highBetaRes.result.assessment.atrOnce?.status, 'waiting')

  // Case C: when rsBetaAdjusted=false on the exact same bars, raw RS (+0.5%) passes!
  ;(f.cfg.position as any).swingEntry = { rsBetaAdjusted: false }
  const assessRawRs = createSwingEntryAssessor(f.env, DAY, f.cfg.position.strongBreakoutMaxEntryChasePct, {
    entryDeadlineMs: at('13:20'),
    quoteMaxAgeMs: 90_000,
    swingEntry: resolveSwingEntryConfig(f.cfg),
    betaRiskLimits: { correlationWindow: 20, minCorrelationOverlap: 10 },
  })
  const rawRsRes = await withPaperExecutionScope(f.ports, () => assessRawRs(pending, 102.0, {
    last: 102.0, bid: 101.5, ask: 102.0, source: 'shioaji', quoteTime: `${DAY}T09:25:02+08:00`,
  }))
  assert.equal(rawRsRes.result.assessment.conditions?.relative_strength, true)
  assert.equal(rawRsRes.result.assessment.action, 'pass')
})

test('Part B-7 (Arm ①): L4 in-plan backfill transfers budget at cutoff respecting all L4 constraints and stays inert when backfillCutoff=null', async () => {
  const id = '2'.repeat(64)
  const l3 = {
    artifact_id: 'l3-fixture',
    cohort_id: 'cohort-fixture',
    payload_checksum: 'a'.repeat(64),
    base_artifact_set_checksum: 'b'.repeat(64),
  }
  const plan: any = {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: 'paper',
    account_id: 1,
    signal_date: PREV,
    plan_id: id,
    parent_plan_id: null,
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    l3_identity: l3,
    nav_at_decision: 1_000_000,
    weights: { '2330': 0.10, '2454': 0.10, '2317': 0, '2308': 0, '2303': 0, '2881': 0 },
    targets: {
      '2330': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2454': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2317': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.002 }, // below roundTripCost (0.005)
      '2308': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.05 }, // excluded pair with 2454
      '2303': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.04 }, // valid highest backup
      '2881': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.035 },
    },
    constraints: {
      exposure_cap: 0.45,
      name_cap: 0.12,
      min_weight: 0.03,
      max_positions: 2,
      excluded_pairs: [['2454', '2308']],
    },
    forbidden_buys: [],
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 6, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  const review = await sealDailyReview({ plan, tradeDate: DAY, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })

  // 1. Default OFF (backfillCutoff=null) -> []
  assert.deepEqual(selectL4InPlanBackfills({
    plan, review, tradeDate: DAY, nowMs: at('10:35:00'), backfillCutoff: null,
    donorSymbolsWithoutFirstSignal: new Set(['2330']),
    candidatesWithFirstSignal: new Set(['2317', '2308', '2303', '2881']),
    roundTripCost: 0.005,
  }), [])

  // 2. Before cutoff -> []
  assert.deepEqual(selectL4InPlanBackfills({
    plan, review, tradeDate: DAY, nowMs: at('10:29:59'), backfillCutoff: '10:30',
    donorSymbolsWithoutFirstSignal: new Set(['2330']),
    candidatesWithFirstSignal: new Set(['2303']),
    roundTripCost: 0.005,
  }), [])

  // 3. At cutoff: rejects 2317 (E <= cost) & 2308 (excluded_pairs with active 2454); selects 2303 (highest valid E-hat)
  const transfers = selectL4InPlanBackfills({
    plan, review, tradeDate: DAY, nowMs: at('10:30:00'), backfillCutoff: '10:30',
    donorSymbolsWithoutFirstSignal: new Set(['2330']),
    candidatesWithFirstSignal: new Set(['2317', '2308', '2303', '2881']),
    roundTripCost: 0.005,
  })
  assert.equal(transfers.length, 1)
  assert.equal(transfers[0].fromSymbol, '2330')
  assert.equal(transfers[0].toSymbol, '2303')
  assert.equal(transfers[0].weight, 0.10)

  const rev1 = await applyBackfillsToDailyReview({
    plan, previous: review, tradeDate: DAY, nowMs: at('10:30:00'), transfers,
  })
  assert.equal(rev1.revision, 1)
  assert.equal(rev1.weights['2330'], 0)
  assert.equal(rev1.weights['2303'], 0.10)
  assert.equal(rev1.backfills?.length, 1)

  // 4. End-to-end runIntradayCheck with backfillCutoff='10:30' at 10:30:05: donor 2330 stays below ORH (no signal), backup 2317 breaks out
  const benchBars = makeBarsFromCloses(DAY, Array.from({ length: 18 }, () => ({ open: 100, high: 100, low: 100, close: 100 })))
  const noSignalBars = makeBarsFromCloses(DAY, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    ...Array.from({ length: 15 }, () => ({ open: 99.6, high: 99.9, low: 99.4, close: 99.7 })), // never touches ORH=100.5
  ])
  const breakoutBars = makeBarsFromCloses(DAY, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.3, low: 99.8, close: 100.2 }, // stays below ORH=100.5 so 09:25 is a clean passed first signal
    { open: 100.2, high: 102.0, low: 100.0, close: 102.0 },
    ...Array.from({ length: 13 }, () => ({ open: 101.8, high: 102.0, low: 101.5, close: 101.8 })),
  ])
  const makeBook = (sym: string, price: number) => ({
    status: 'ok', symbol: sym, lot_type: 'board_lot',
    bid_prices: [price - 0.5, price - 1, price - 1.5, price - 2, price - 2.5], bid_volumes: [50, 50, 50, 50, 50],
    ask_prices: [price, price + 0.5, price + 1, price + 1.5, price + 2], ask_volumes: [50, 50, 50, 50, 50],
    last: price, reference_price: 100, quote_age_ms: 100,
    source_time: `${DAY}T10:30:02+08:00`, confirmed_at: `${DAY}T10:30:02+08:00`,
  })
  const fBackfill = await setupIntradayHarness({
    symbols: ['2330'],
    backupTargets: { '2317': { expected_return_gross: 0.04 } },
    clock: '10:30:05',
    swingEntry: { backfillCutoff: '10:30' },
    orderbooksHandler: (url, init) => {
      const singleMatch = url.match(/\/orderbook\/([^?]+)/)
      if (singleMatch) {
        const sym = singleMatch[1]
        return new Response(JSON.stringify({ status: 'ok', data: makeBook(sym, sym === '2317' ? 102.0 : 99.7) }), { status: 200 })
      }
      const parsed = init?.body ? JSON.parse(String(init.body)) : { symbols: ['2330'] }
      const data: Record<string, any> = {}
      for (const s of parsed.symbols ?? []) data[s] = makeBook(s, s === '2317' ? 102.0 : 99.7)
      return new Response(JSON.stringify({ status: 'ok', data, errors: {} }), { status: 200 })
    },
    kbarsHandler: (sym) => (sym === '2317' ? breakoutBars : sym === '0050' ? benchBars : noSignalBars),
  })
  await withPaperExecutionScope(fBackfill.ports, () => runIntradayCheck(fBackfill.env))
  const updatedPlan = await withPaperExecutionScope(fBackfill.ports, () => readL4ExecutionPlan(fBackfill.env))
  assert.equal(updatedPlan.result?.execution_review?.revision, 1)
  assert.equal(updatedPlan.result?.execution_review?.weights['2330'], 0)
  assert.equal(updatedPlan.result?.execution_review?.weights['2317'], 0.10)
  const bfEvents = fBackfill.sqls.paper.prepare("SELECT symbol, status, reason FROM paper_execution_events WHERE event_type='pending_buy'").all() as any[]
  assert.ok(bfEvents.some((e) => e.symbol === '2317' && e.status === 'backfilled' && e.reason === 'l4_in_plan_first_signal_backfill'))
  assert.ok(bfEvents.some((e) => e.symbol === '2330' && e.status === 'cancelled' && e.reason === 'l4_in_plan_backfilled'))
})

test('Part B/C Mutation Killers (M2, M7, M9, M13, M14) & auxiliary warning KV alert', async () => {
  // M2: RS exact boundary equality (relativeReturn === rsThreshold passes; rsThreshold - 1e-6 defers)
  {
    const base = makeSwingInput() // stockReturn = +0.02, benchReturn = 0 -> relativeReturn = 0.02
    const exactPass = assessSwingEntry({ ...base, entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, rsThreshold: 0.02 } })
    assert.equal(exactPass.action, 'pass', 'M2: exact equality relativeReturn === rsThreshold must pass')
    const justBelow = assessSwingEntry({ ...base, entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, rsThreshold: 0.020001 } })
    assert.equal(justBelow.action, 'defer', 'M2: relativeReturn < rsThreshold must defer')
    assert.equal(justBelow.reason, 'swing_waiting_relative_strength')
  }

  // M9: OR touch tolerance exact N ticks passes vs N+1 ticks defers (including cross-band 50.0 -> 49.95 vs 49.90)
  {
    const makeOr50WithClose = (closePrice: number) => makeBarsFromCloses(DAY, [
      { open: 49.5, high: 50.0, low: 49.4, close: 49.8 },
      { open: 49.8, high: 50.0, low: 49.5, close: 49.8 },
      { open: 49.8, high: 50.0, low: 49.6, close: 49.8 },
      { open: 49.8, high: closePrice, low: 49.7, close: closePrice },
    ])
    const common = {
      nowMs: at('09:20:05'),
      previousClose: 49.5,
      limitUp: 54.4,
      maxBuyPrice: 50.5,
      entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, orTouchToleranceTicks: 1 },
    }
    const oneTickBars = makeOr50WithClose(49.95)
    assert.equal(assessSwingEntry(makeSwingInput({
      ...common,
      bars: oneTickBars,
      benchmarkBars: oneTickBars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      quote: { price: 49.95, observedAtMs: at('09:20:01') },
    })).action, 'pass', 'M9: 1 tick below ORH passes with tolerance=1')
    const twoTickBars = makeOr50WithClose(49.90)
    const twoTickRes = assessSwingEntry(makeSwingInput({
      ...common,
      bars: twoTickBars,
      benchmarkBars: twoTickBars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      quote: { price: 49.90, observedAtMs: at('09:20:01') },
    }))
    assert.equal(twoTickRes.action, 'defer', 'M9: 2 ticks below ORH must defer with tolerance=1')
    assert.equal(twoTickRes.reason, 'swing_waiting_or_touch')
  }

  // M13: authorizeSecondWaitingDeadline without pre-supplied orRange uses entryConfig.orWindowMinutes (10 vs 15)
  {
    const deadlineMs = at('11:00')
    const bars15 = makeBarsFromCloses(DAY, [
      { open: 100, high: 100.5, low: 99.5, close: 100 }, // 09:00-09:04
      { open: 100, high: 100.5, low: 99.5, close: 100 }, // 09:05-09:09 (10m OR = [99.5, 100.5])
      { open: 100, high: 105.0, low: 98.0, close: 101.2 }, // 09:10-09:14 (if 15m were used, OR would widen to [98.0, 105.0])
    ])
    const baseSecInput = makeSwingInput({
      nowMs: deadlineMs + 5_000,
      entryDeadlineMs: deadlineMs,
      bars: bars15,
      benchmarkBars: bars15.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
      orRange: undefined,
      quote: { price: 101.0, observedAtMs: deadlineMs + 2_000 },
      maxBuyPrice: 102.5,
      entryConfig: { ...SWING_ENTRY_CONFIG_DEFAULTS, orWindowMinutes: 10, firstSignalStart: '09:15', firstSignalOffsetMinutes: 15 },
    })
    const auth = authorizeSecondWaitingDeadline(baseSecInput, {
      policy: SECOND_BREAKOUT_POLICY,
      status: 'weak_waiting',
      firstSignalMs: at('09:15'),
      firstBarHigh: 101.2,
      atr5: 1.0,
      delta: 1.2,
      threshold: 1.5,
      reason: 'second_breakout_waiting',
    } as any)
    assert.equal(auth.action, 'pass', 'M13: authorizeSecondWaitingDeadline must pass at deadline')
    assert.equal(auth.orHigh, 100.5, 'M13: authorizeSecondWaitingDeadline must use entryConfig.orWindowMinutes=10 (not hardcoded 15)')
    assert.equal(auth.orLow, 99.5, 'M13: authorizeSecondWaitingDeadline orLow must reflect 10m window')
  }

  // M7: OR latch boundary in createSwingEntryAssessor — with orWindowMinutes=5, firstSignalStart='09:10',
  // 09:09:59 does NOT latch in D1 paper_or_range_v1, while 09:10:05 DOES latch (hardcoding 15m would skip at 09:10:05!).
  {
    const fLatch = await setupIntradayHarness({
      symbols: ['2330'],
      clock: '09:09:59',
      swingEntry: { orWindowMinutes: 5, firstSignalStart: '09:10' },
      orderbooksHandler: () => new Response(JSON.stringify({ status: 'ok', data: {}, errors: {} }), { status: 200 }),
    })
    const pending = {
      symbol: '2330', name: 'fix-2330', signal: 'BUY', confidence: 0.7,
      ml_entry_price: 100, ml_stop_loss: 92, ml_target1: null, ml_target2: null,
      score: 80, debate_verdict: 'APPROVE', risk_pct: 0.015, kelly_pct: 0.08,
      reason: 'fixture', watch_points: ['l4_plan:' + '1'.repeat(64)],
    }
    const swRes = resolveSwingEntryConfig(fLatch.cfg)
    const assessEarly = createSwingEntryAssessor(fLatch.env, DAY, fLatch.cfg.position.strongBreakoutMaxEntryChasePct, {
      entryDeadlineMs: at('13:20'),
      quoteMaxAgeMs: 90_000,
      swingEntry: swRes,
    })
    await withPaperExecutionScope(fLatch.ports, () => assessEarly(pending, 100))
    const rowBefore = fLatch.sqls.paper.prepare("SELECT or_high, or_low FROM paper_or_range_v1 WHERE symbol='2330' AND trade_date=?").get(DAY) as any
    assert.equal(rowBefore, undefined, 'M7: 09:09:59 must NOT latch OR range in D1')

    fLatch.ports.nowMs = at('09:10:05')
    const assessAtBoundary = createSwingEntryAssessor(fLatch.env, DAY, fLatch.cfg.position.strongBreakoutMaxEntryChasePct, {
      entryDeadlineMs: at('13:20'),
      quoteMaxAgeMs: 90_000,
      swingEntry: swRes,
    })
    await withPaperExecutionScope(fLatch.ports, () => assessAtBoundary(pending, 100))
    const rowAt = fLatch.sqls.paper.prepare("SELECT or_high, or_low FROM paper_or_range_v1 WHERE symbol='2330' AND trade_date=?").get(DAY) as any
    assert.ok(rowAt && rowAt.or_high === 100.5 && rowAt.or_low === 99.5, 'M7: 09:10:05 must latch 5m OR range in D1 (would fail if 15m hardcoded)')
  }

  // M14: end-to-end runIntradayCheck at signal boundary minute (09:25:05) retries waiting_callback and recovers quote; simtrade_active NOT retried
  {
    let orderbookCalls = 0
    const fRecheck = await setupIntradayHarness({
      symbols: ['3045', '8932'],
      clock: '09:25:05',
      swingEntry: { signalRecheckMaxRetries: 1, signalRecheckMaxWaitMs: 25, backfillCutoff: 9999 as any },
      orderbooksHandler: (_url, init) => {
        orderbookCalls += 1
        const parsed = init?.body ? JSON.parse(String(init.body)) : { symbols: ['3045', '8932'] }
        const requested: string[] = parsed.symbols ?? []
        // Call 1 (initial batchGetIntradayOHLC) & Call 2 (recheck initial): 3045 waiting_callback, 8932 simtrade_active
        // Call 3 (recheck retry 1): ONLY 3045 is requested (8932 simtrade_active excluded) and 3045 recovers!
        if (orderbookCalls <= 2) {
          return new Response(JSON.stringify({
            detail: {
              status: 'empty',
              errors: {
                '3045': { status: 'waiting_callback', symbol: '3045', lot_type: 'board_lot' },
                '8932': { status: 'simtrade_active', symbol: '8932', lot_type: 'board_lot', simtrade_active: true },
              },
            },
          }), { status: 503 })
        }
        assert.ok(!requested.includes('8932'), 'M14: simtrade_active must NOT be retried in recheck loop')
        return new Response(JSON.stringify({
          status: 'ok',
          data: {
            '3045': {
              status: 'ok', symbol: '3045', lot_type: 'board_lot',
              bid_prices: [101.5, 101.0, 100.5, 100.0, 99.5], bid_volumes: [50, 50, 50, 50, 50],
              ask_prices: [102.0, 102.5, 103.0, 103.5, 104.0], ask_volumes: [50, 50, 50, 50, 50],
              last: 102.0, reference_price: 100, quote_age_ms: 100,
              source_time: `${DAY}T09:25:02+08:00`, confirmed_at: `${DAY}T09:25:02+08:00`,
            },
          },
          errors: {},
        }), { status: 200 })
      },
    })
    await withPaperExecutionScope(fRecheck.ports, () => runIntradayCheck(fRecheck.env))
    assert.ok(orderbookCalls >= 3, `M14: expected at least 3 orderbook calls (initial + recheck initial + retry 1), got ${orderbookCalls}`)
    // 3045 recovered -> zero error events and zero intraday-error KV
    assert.equal(fRecheck.kvs.get(`scheduler:run:intraday-error:${DAY}`), undefined)
    const e3045 = fRecheck.sqls.paper.prepare("SELECT status, reason FROM paper_execution_events WHERE symbol='3045'").all() as any[]
    assert.ok(!e3045.some((e) => e.status === 'error'), `M14: recovered 3045 must not log error, got ${JSON.stringify(e3045)}`)
    const e8932 = fRecheck.sqls.paper.prepare("SELECT status, reason FROM paper_execution_events WHERE symbol='8932'").all() as any[]
    assert.ok(e8932.some((e) => e.status === 'defer' && e.reason === 'market_in_call_auction'))
    // Auxiliary field warning (backfillCutoff: 9999) wrote once-daily warnings KV alert without blocking swing entry!
    const warnKv = fRecheck.kvs.get(`paper:alert:swing-entry-kv-warnings:${DAY}`)
    assert.ok(warnKv, 'auxiliary invalid field must record once-daily warning KV alert')
    assert.ok(!e3045.some((e) => e.reason === 'swing_entry_config_invalid'), 'auxiliary warning must NOT fail-close swing entry')
  }
})

test('Part B-8 (Arm ① CR r2 mutation killers R3-R10, R17, R18 + §3-2/§3-3/§3-4 + §4-3)', async () => {
  const l3 = {
    artifact_id: 'l3-fixture',
    cohort_id: 'cohort-fixture',
    payload_checksum: 'a'.repeat(64),
    base_artifact_set_checksum: 'b'.repeat(64),
  }
  const makePlan = (overrides: {
    weights: Record<string, number>
    targets: Record<string, any>
    constraints: Record<string, any>
  }): any => ({
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: 'paper',
    account_id: 1,
    signal_date: PREV,
    plan_id: '3'.repeat(64),
    parent_plan_id: null,
    policy_identity: 'b'.repeat(64),
    model_checksum: 'c'.repeat(64),
    l3_identity: l3,
    nav_at_decision: 1_000_000,
    weights: overrides.weights,
    targets: overrides.targets,
    forbidden_buys: [],
    constraints: overrides.constraints,
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: Object.keys(overrides.targets).length, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  })

  // R3: membership_groups is the ONLY constraint blocking backup 2308
  {
    const plan = makePlan({
      weights: { '2330': 0.10, '2454': 0.10, '2308': 0 },
      targets: {
        '2330': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2454': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2308': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.05 },
      },
      constraints: {
        exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5,
        membership_groups: { tech: { symbols: ['2454', '2308'], max_count: 1, effective_count: 1, inherited_count: 0 } },
      },
    })
    const review = await sealDailyReview({ plan, tradeDate: DAY, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
    const res = selectL4InPlanBackfills({
      plan, review, tradeDate: DAY, nowMs: at('10:30:00'), backfillCutoff: '10:30', roundTripCost: 0.005,
      donorSymbolsWithoutFirstSignal: new Set(['2330']),
      candidatesWithFirstSignal: new Set(['2308']),
    })
    assert.deepEqual(res, [], 'R3: membership_groups must block 2308')
  }

  // R4: exposure_groups is the ONLY constraint blocking backup 2308
  {
    const plan = makePlan({
      weights: { '2330': 0.10, '2454': 0.10, '2308': 0 },
      targets: {
        '2330': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2454': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2308': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.05 },
      },
      constraints: {
        exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5,
        exposure_groups: { semi: { symbols: ['2454', '2308'], cap: 0.15, effective_cap: 0.15, locked_inherited_weight: 0 } },
      },
    })
    const review = await sealDailyReview({ plan, tradeDate: DAY, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
    const res = selectL4InPlanBackfills({
      plan, review, tradeDate: DAY, nowMs: at('10:30:00'), backfillCutoff: '10:30', roundTripCost: 0.005,
      donorSymbolsWithoutFirstSignal: new Set(['2330']),
      candidatesWithFirstSignal: new Set(['2308']),
    })
    assert.deepEqual(res, [], 'R4: exposure_groups must block 2308 (0.10+0.10 > 0.15)')
  }

  // R5: E-hat <= roundTripCost is the ONLY constraint blocking sole backup 2317
  {
    const plan = makePlan({
      weights: { '2330': 0.10, '2317': 0 },
      targets: {
        '2330': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2317': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.002 },
      },
      constraints: { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5 },
    })
    const review = await sealDailyReview({ plan, tradeDate: DAY, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
    const res = selectL4InPlanBackfills({
      plan, review, tradeDate: DAY, nowMs: at('10:30:00'), backfillCutoff: '10:30', roundTripCost: 0.005,
      donorSymbolsWithoutFirstSignal: new Set(['2330']),
      candidatesWithFirstSignal: new Set(['2317']),
    })
    assert.deepEqual(res, [], 'R5: sole candidate with E-hat <= roundTripCost must be rejected')
  }

  // R6: max_positions is the ONLY constraint blocking backup 2303 (held 2881 + active 2454 = 2 = max_positions)
  {
    const plan = makePlan({
      weights: { '2330': 0.10, '2454': 0.10, '2303': 0 },
      targets: {
        '2330': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2454': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2303': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.04 },
      },
      constraints: { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 2 },
    })
    const review = await sealDailyReview({ plan, tradeDate: DAY, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
    const res = selectL4InPlanBackfills({
      plan, review, tradeDate: DAY, nowMs: at('10:30:00'), backfillCutoff: '10:30', roundTripCost: 0.005,
      donorSymbolsWithoutFirstSignal: new Set(['2330']),
      candidatesWithFirstSignal: new Set(['2303']),
      activePositionSymbols: new Set(['2881']),
      maxPositions: 2,
    })
    assert.deepEqual(res, [], 'R6: max_positions must block 2303 when held(2881)+active(2454)+cand(2303)=3 > 2')
  }

  // R17: name_cap / name_caps caps transferred weight (0.10 -> 0.06) and rejects when cap < min_weight
  {
    const plan = makePlan({
      weights: { '2330': 0.10, '2303': 0, '2881': 0 },
      targets: {
        '2330': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
        '2303': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.04 },
        '2881': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.05 },
      },
      constraints: {
        exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5,
        name_caps: { '2881': 0.02, '2303': 0.06 },
      },
    })
    const review = await sealDailyReview({ plan, tradeDate: DAY, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
    const res = selectL4InPlanBackfills({
      plan, review, tradeDate: DAY, nowMs: at('10:30:00'), backfillCutoff: '10:30', roundTripCost: 0.005,
      donorSymbolsWithoutFirstSignal: new Set(['2330']),
      candidatesWithFirstSignal: new Set(['2303', '2881']),
    })
    assert.equal(res.length, 1)
    assert.equal(res[0].toSymbol, '2303', 'R17: 2881 cap 0.02 < min_weight 0.03 must be skipped')
    assert.equal(res[0].weight, 0.06, 'R17: transferred weight must be capped at name_caps[2303]=0.06')

    // R9: validateDailyReview rejects tampered review where donor weight != 0
    const rev1 = await applyBackfillsToDailyReview({ plan, previous: review, tradeDate: DAY, nowMs: at('10:30:00'), transfers: res })
    assert.throws(
      () => validateDailyReview(plan, { ...rev1, weights: { ...rev1.weights, '2330': 0.04 } }),
      /daily_plan_backfill_invalid/,
      'R9: validateDailyReview must reject donor weight !== 0',
    )

    // CR §4-3: sealDailyReview restriction with 0 < weight_cap <= backfilledWeight succeeds on backfilled 2303!
    const rev2Restricted = await sealDailyReview({
      plan, previous: rev1, tradeDate: DAY, contextHash: rev1.contextHash, nowMs: at('10:35:00'),
      restrictions: [{ symbol: '2303', maxWeight: 0.04, reason: 'intraday_cap' }],
    })
    assert.equal(rev2Restricted.weights['2303'], 0.04, '§4-3: weight_cap > 0 on backfilled target must succeed')
    assert.equal(rev2Restricted.backfills?.length, 1)

    // R10: persistDailyReview rejects revision 2 that drops/shrinks backfills from revision 1
    const fDb = l4NativeFixture()
    fDb.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))
    await persistDailyReview(fDb.env.PAPER_DB, plan, review, review.finalizedAtMs)
    await persistDailyReview(fDb.env.PAPER_DB, plan, rev1, at('10:30:00'))
    const shrunkRev2 = await sealDailyReview({
      plan, previous: { ...rev1, backfills: undefined } as any, tradeDate: DAY, contextHash: rev1.contextHash, nowMs: at('10:35:00'),
      restrictions: [{ symbol: '2303', maxWeight: 0, reason: 'veto' }],
    }).catch(() => null)
    // Construct a structurally valid rev2 checksum without backfills (tampered drop of rev1.backfills)
    const rev2DropBody = {
      schema: 'paper-daily-review-v1' as const,
      tradeDate: DAY,
      planId: plan.plan_id,
      contextHash: rev1.contextHash,
      finalizedAtMs: rev1.finalizedAtMs,
      weights: { '2330': 0, '2303': 0, '2881': 0 },
      reasons: rev1.reasons,
      revision: rev1.revision + 1,
      previousHash: rev1.checksum,
    }
    const enc = new TextEncoder()
    const stableJson = (v: unknown): string => v === null || typeof v !== 'object' ? JSON.stringify(v)
      : Array.isArray(v) ? '[' + v.map(stableJson).join(',') + ']'
      : '{' + Object.keys(v as Record<string, unknown>).sort().map((k) => JSON.stringify(k) + ':' + stableJson((v as any)[k])).join(',') + '}'
    const droppedHash = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(stableJson(rev2DropBody)))))
      .map((b) => b.toString(16).padStart(2, '0')).join('')
    await assert.rejects(
      () => persistDailyReview(fDb.env.PAPER_DB, plan, { ...rev2DropBody, checksum: droppedHash }, at('10:35:00')),
      /daily_plan_revision_conflict/,
      'R10: persistDailyReview must reject revision that shrinks/drops backfills',
    )
    void shrunkRev2
  }

  // CR §3-2 & §3-3 pure helper tests (isolated guards killing N3, N4, N12)
  {
    const cutoff = at('10:30:00')
    const waitingAtr = { status: 'waiting', firstSignalMs: null } as any
    assert.equal(isEligibleBackfillDonor({ action: 'defer', reason: 'swing_atr_waiting_first_signal', policy: SWING_POLICY_VERSION, atrOnce: waitingAtr }, null), true)
    // N3 isolated: valid decision + waitingAtr, ONLY barError non-null
    assert.equal(isEligibleBackfillDonor({ action: 'defer', reason: 'swing_atr_waiting_first_signal', policy: SWING_POLICY_VERSION, atrOnce: waitingAtr }, 'kbar_http_500'), false, 'N3: barError alone must fail-close donor')
    // N4 isolated: barError null + waitingAtr, ONLY reason = or15_market_data_unavailable / config_invalid / opening_range_unverified
    assert.equal(isEligibleBackfillDonor({ action: 'defer', reason: 'or15_market_data_unavailable', policy: SWING_POLICY_VERSION, atrOnce: waitingAtr }, null), false, 'N4: or15_market_data_unavailable alone must fail-close donor')
    assert.equal(isEligibleBackfillDonor({ action: 'defer', reason: 'swing_entry_config_invalid', policy: SWING_POLICY_VERSION, atrOnce: waitingAtr }, null), false, '§3-2: swing_entry_config_invalid must fail-close donor')
    assert.equal(isEligibleBackfillDonor({ action: 'defer', reason: 'swing_opening_range_unverified', policy: SWING_POLICY_VERSION, atrOnce: waitingAtr }, null), false, '§3-2: swing_opening_range_unverified must fail-close donor')
    // N12 isolated: barError null + normal waiting reason, ONLY atrOnce undefined
    assert.equal(isEligibleBackfillDonor({ action: 'defer', reason: 'swing_atr_waiting_first_signal', policy: SWING_POLICY_VERSION }, null), false, 'N12: missing atrOnce alone must fail-close donor')
    assert.equal(isEligibleBackfillDonor({ action: 'defer', reason: 'swing_atr_unknown', policy: SWING_POLICY_VERSION, atrOnce: { status: 'unknown', firstSignalMs: at('09:20') } as any }, null), false, '§3-2: status=unknown must NOT be donor')
    assert.equal(isEligibleBackfillDonor({ action: 'pass', reason: 'swing_or15_vwap_relative_strength', policy: SWING_POLICY_VERSION, atrOnce: { status: 'passed', firstSignalMs: at('09:25') } as any }, null), false, 'R7: passed target must NOT be donor')

    assert.equal(isEligibleBackfillCandidate({ action: 'pass', reason: 'ok', policy: SWING_POLICY_VERSION, atrOnce: { status: 'passed', firstSignalMs: at('09:25') } as any }, null, cutoff), true)
    assert.equal(isEligibleBackfillCandidate({ action: 'defer', reason: 'weak', policy: SWING_POLICY_VERSION, atrOnce: { status: 'weak_waiting', firstSignalMs: at('10:30') } as any }, null, cutoff), true)
    assert.equal(isEligibleBackfillCandidate({ action: 'defer', reason: 'unk', policy: SWING_POLICY_VERSION, atrOnce: { status: 'unknown', firstSignalMs: at('09:20') } as any }, null, cutoff), false, '§3-3: unknown candidate rejected')
    assert.equal(isEligibleBackfillCandidate({ action: 'pass', reason: 'late', policy: SWING_POLICY_VERSION, atrOnce: { status: 'passed', firstSignalMs: at('10:35') } as any }, null, cutoff), false, '§3-3: firstSignalMs > cutoffMs rejected')
  }

  // Shared bar fixtures for e2e tests (R7, R8, R18, §3-2, §3-3, §3-4)
  const benchBars = makeBarsFromCloses(DAY, Array.from({ length: 19 }, () => ({ open: 100, high: 100, low: 100, close: 100 })))
  const noSignalBars = makeBarsFromCloses(DAY, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    ...Array.from({ length: 16 }, () => ({ open: 99.6, high: 99.9, low: 99.4, close: 99.7 })),
  ])
  const strongBreakoutAt1030 = makeBarsFromCloses(DAY, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    ...Array.from({ length: 14 }, () => ({ open: 100, high: 100.4, low: 99.6, close: 100.0 })),
    { open: 100.0, high: 102.0, low: 100.0, close: 102.0 }, // 10:25-10:29 strong breakout (delta=2.0 > 1.5*atr5) -> passed at 10:30!
    { open: 101.8, high: 102.0, low: 101.5, close: 101.8 },
  ])
  const makeFreshBook = (sym: string, price: number, clockStr: string, odd = false) => ({
    status: 'ok', symbol: sym, lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
    bid: price - 0.5, ask: price,
    bid_prices: [price - 0.5, price - 1, price - 1.5, price - 2, price - 2.5], bid_volumes: [5000, 5000, 5000, 5000, 5000],
    ask_prices: [price, price + 0.5, price + 1, price + 1.5, price + 2], ask_volumes: [5000, 5000, 5000, 5000, 5000],
    bid_volume: 5000, ask_volume: 5000,
    last: price, price, open: 100, high: Math.max(100, price), low: Math.min(100, price),
    reference_price: 100, total_volume: 100000, quote_age_ms: 100, source_age_ms: 100,
    source_time: `${DAY}T${clockStr}+08:00`, received_at: `${DAY}T${clockStr}+08:00`, confirmed_at: `${DAY}T${clockStr}+08:00`,
  })
  const makeBookHandler = (clockStr: string, priceBySym: Record<string, number>) => (url: string, init?: RequestInit) => {
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    const singleMatch = url.match(/\/orderbook\/([^?]+)/)
    if (singleMatch) {
      const sym = singleMatch[1]
      return new Response(JSON.stringify({ status: 'ok', data: makeFreshBook(sym, priceBySym[sym] ?? 100.0, clockStr, odd) }), { status: 200 })
    }
    const parsed = init?.body ? JSON.parse(String(init.body)) : { symbols: Object.keys(priceBySym) }
    const data: Record<string, any> = {}
    for (const s of parsed.symbols ?? []) data[s] = makeFreshBook(s, priceBySym[s] ?? 100.0, clockStr, odd)
    return new Response(JSON.stringify({ status: 'ok', data, errors: {} }), { status: 200 })
  }

  // R7 e2e: pending 2330 ALREADY has a first signal -> must NOT be treated as donor!
  {
    const fR7 = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: { '2317': { expected_return_gross: 0.05 } },
      clock: '10:30:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: makeBookHandler('10:30:02', { '2330': 102.0, '2317': 102.0 }),
      kbarsHandler: (sym) => (sym === '0050' ? benchBars : strongBreakoutAt1030),
    })
    await withPaperExecutionScope(fR7.ports, () => runIntradayCheck(fR7.env))
    const planAfter = await withPaperExecutionScope(fR7.ports, () => readL4ExecutionPlan(fR7.env))
    assert.equal(planAfter.result?.execution_review?.revision, 0, 'R7: signaled 2330 must NOT be backfilled out')
    assert.equal(planAfter.result?.execution_review?.weights['2330'], 0.10)
    assert.equal(planAfter.result?.execution_review?.weights['2317'], 0)
  }

  // §3-2 e2e: assessor error on 2330 (kbars HTTP 500) -> fail-closed, 2330 NOT treated as donor!
  {
    const fErr = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: { '2317': { expected_return_gross: 0.05 } },
      clock: '10:30:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: makeBookHandler('10:30:02', { '2330': 100.0, '2317': 102.0 }),
      kbarsHandler: (sym) => (sym === '2330' ? new Response('boom', { status: 500 }) : sym === '0050' ? benchBars : strongBreakoutAt1030),
    })
    await withPaperExecutionScope(fErr.ports, () => runIntradayCheck(fErr.env))
    const planAfter = await withPaperExecutionScope(fErr.ports, () => readL4ExecutionPlan(fErr.env))
    assert.equal(planAfter.result?.execution_review?.revision, 0, '§3-2: kbars 500 on 2330 must fail-closed (no backfill)')
    assert.equal(planAfter.result?.execution_review?.weights['2330'], 0.10)
  }

  // §3-3 e2e: post-cutoff 5m boundary (10:35:05 > 10:30+60s, where 2330 has positive waiting evidence) must NOT re-evaluate backfill!
  {
    let backupOrderbookFetched = false
    const fPost = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: { '2317': { expected_return_gross: 0.05 } },
      clock: '10:35:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: (url, init) => {
        if (url.includes('2317') || String(init?.body ?? '').includes('2317')) backupOrderbookFetched = true
        return makeBookHandler('10:35:04', { '2330': 99.7, '2317': 102.0 })(url, init)
      },
      kbarsHandler: (sym) => (sym === '2317' ? strongBreakoutAt1030 : sym === '0050' ? benchBars : noSignalBars),
    })
    await withPaperExecutionScope(fPost.ports, () => runIntradayCheck(fPost.env))
    const planAfter = await withPaperExecutionScope(fPost.ports, () => readL4ExecutionPlan(fPost.env))
    assert.equal(planAfter.result?.execution_review?.revision, 0, '§3-3: post-cutoff minute must not trigger backfill')
    assert.equal(backupOrderbookFetched, false, '§3-3/§3-4: post-cutoff minute must not poll backup quotes')
  }

  // R8 + R18 + §3-4 e2e: donor 2330 (waiting), winner backup 2317 (E=0.05, strong breakout), loser backup 2303 (E=0.03, strong breakout).
  // Verify: (1) 2317 pushed into pendingBuys AND fills a real paper_order; (2) 2330 cancelled with 0 orders and no checked_waiting;
  // (3) unselected loser 2303 writes 0 D1 latch rows (paper_or_range_v1 / paper_second_breakout_state_v2), while winner 2317 latches!
  {
    const fExec = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: {
        '2317': { expected_return_gross: 0.05 },
        '2303': { expected_return_gross: 0.03 },
      },
      clock: '10:30:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: makeBookHandler('10:30:04', { '2330': 99.7, '2317': 102.0, '2303': 102.0 }),
      kbarsHandler: (sym) => (sym === '2330' ? noSignalBars : sym === '0050' ? benchBars : strongBreakoutAt1030),
    })
    // Ensure 2317 has enough budget (>= minPositionValue 30k) and valid 20d volume to fill cleanly
    await withPaperExecutionScope(fExec.ports, () => runIntradayCheck(fExec.env))
    const planAfter = await withPaperExecutionScope(fExec.ports, () => readL4ExecutionPlan(fExec.env))
    assert.equal(planAfter.result?.execution_review?.revision, 1)
    assert.equal(planAfter.result?.execution_review?.weights['2330'], 0)
    assert.equal(planAfter.result?.execution_review?.weights['2317'], 0.10)
    assert.equal(planAfter.result?.execution_review?.weights['2303'], 0)

    // R18: promoted backup 2317 MUST enter execution loop and fill a real BUY order!
    const orders2317 = fExec.sqls.paper.prepare("SELECT symbol, side, shares FROM paper_orders WHERE symbol='2317' AND side='buy'").all() as any[]
    assert.ok(orders2317.length > 0 && orders2317[0].shares > 0, `R18: promoted backup 2317 must execute BUY order, got ${JSON.stringify(orders2317)}`)
    // R8: donor 2330 MUST place 0 orders AND must NOT record checked_waiting after being cancelled!
    const orders2330 = fExec.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE symbol='2330'").get() as any
    assert.equal(orders2330.n, 0, 'R8: backfilled donor 2330 must place 0 orders')
    const waiting2330 = fExec.sqls.paper.prepare("SELECT status, reason FROM paper_execution_events WHERE symbol='2330' AND event_type='pending_buy'").all() as any[]
    assert.ok(!waiting2330.some((e) => e.status === 'checked_waiting'), `R8: backfilled donor 2330 must be skipped in buy loop (no checked_waiting), got ${JSON.stringify(waiting2330)}`)
    assert.ok(waiting2330.some((e) => e.status === 'cancelled' && e.reason === 'l4_in_plan_backfilled'))

    // §3-4: unselected backup 2303 MUST have 0 D1 latch rows; winning backup 2317 MUST have its latch rows!
    const or2303 = fExec.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_or_range_v1 WHERE symbol='2303'").get() as any
    const sec2303 = fExec.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_second_breakout_state_v2 WHERE symbol='2303'").get() as any
    assert.equal(or2303.n, 0, '§3-4: unselected backup 2303 must NOT write paper_or_range_v1 latch')
    assert.equal(sec2303.n, 0, '§3-4: unselected backup 2303 must NOT write paper_second_breakout_state_v2 latch')
    const or2317 = fExec.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_or_range_v1 WHERE symbol='2317'").get() as any
    assert.equal(or2317.n, 1, 'winning promoted backup 2317 must latch OR range')
  }

  // R18 persistence: when promoted backup is weak_waiting (does not fill immediately), it persists in pendingBuys for the next tick!
  {
    const weakBreakoutAt1030 = makeBarsFromCloses(DAY, [
      { open: 100, high: 101.0, low: 99.0, close: 100 }, // wide OR [99.0, 101.0], TR=2.0
      { open: 100, high: 101.0, low: 99.0, close: 100 },
      { open: 100, high: 101.0, low: 99.0, close: 100 },
      ...Array.from({ length: 14 }, () => ({ open: 100, high: 100.8, low: 99.2, close: 100.0 })),
      { open: 100.0, high: 101.2, low: 100.0, close: 101.2 }, // touches ORH=101.0, weak delta=1.2 < 1.5*atr5 -> weak_waiting!
      { open: 101.0, high: 101.1, low: 100.8, close: 101.0 },
    ])
    const fPersist = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: { '2317': { expected_return_gross: 0.05 } },
      clock: '10:30:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: makeBookHandler('10:30:02', { '2330': 99.7, '2317': 101.2 }),
      kbarsHandler: (sym) => (sym === '2317' ? weakBreakoutAt1030 : sym === '0050' ? benchBars : noSignalBars),
    })
    await withPaperExecutionScope(fPersist.ports, () => runIntradayCheck(fPersist.env))
    const snap = await withPaperExecutionScope(fPersist.ports, () => loadPendingBuySnapshot(fPersist.env, DAY, { allowFallbackRecent: false }))
    const activeSyms = snap.result.pendingBuys.map((b) => b.symbol)
    assert.deepEqual(activeSyms, ['2317'], 'R18: promoted weak_waiting backup 2317 must persist in active pendingBuys (donor 2330 removed)')
  }
})

test('board#822: unified call-auction status helper covers simtrade_only + simtrade_active across orderbook, entry replay, mixed stale_depth, and l4RotationGate', async () => {
  // §5-1 Unit: single source of truth isCallAuctionOrderbookStatus
  assert.equal(isCallAuctionOrderbookStatus('simtrade_only'), true)
  assert.equal(isCallAuctionOrderbookStatus('simtrade_active'), true)
  assert.equal(isCallAuctionOrderbookStatus(' SIMTRADE_ONLY '), true)
  assert.equal(isCallAuctionOrderbookStatus('Simtrade_Active'), true)
  for (const nonCallAuction of [
    'empty_depth',
    'error',
    'no_depth',
    'proxy_disconnected',
    'stale_depth',
    'waiting_callback',
    'watch_capacity_exceeded',
    'ok',
    '',
  ]) {
    assert.equal(isCallAuctionOrderbookStatus(nonCallAuction), false, `status ${nonCallAuction} must not be classified as call-auction`)
  }
  assert.equal(isRetryableOrderbookDiagnostic('8932:simtrade_only;lot_type=board_lot'), false)
  assert.equal(
    isCallAuctionDiagnosticText('8932:simtrade_only;lot_type=board_lot;message=Only_simtrade_BidAsk_callbacks_have_arrived_in_this_session'),
    true,
  )
  assert.equal(
    isCallAuctionDiagnosticText(JSON.stringify({ simtrade_status: 'simtrade_only', orderbook_diagnostic: '8932:simtrade_only;lot_type=board_lot' })),
    true,
  )
  assert.equal(isCallAuctionDiagnosticText(JSON.stringify({ simtrade_active: true })), true)
  assert.equal(isCallAuctionDiagnosticText(JSON.stringify({ simtrade_active: false })), false)
  assert.equal(isCallAuctionDiagnosticText(JSON.stringify({ orderbook_diagnostic: '3045:stale_depth;lot_type=board_lot' })), false)
  assert.equal(isCallAuctionDiagnosticText(null), false)

  // normalizeShioajiOrderbook rejects both simtrade_only and simtrade_active via shared helper
  {
    const fNorm = l4NativeFixture()
    fNorm.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    fNorm.ports.fetchFrozen = async () => new Response(JSON.stringify({
      status: 'ok',
      data: {
        '8932': { status: 'simtrade_only', symbol: '8932', bid: 30.5, ask: 31.0, last: 30.8, lot_type: 'board_lot' },
        '2330': { status: 'simtrade_active', symbol: '2330', bid: 100.0, ask: 100.5, last: 100.0, lot_type: 'board_lot' },
      },
      errors: {},
    }), { status: 200 })
    const books = await withPaperExecutionScope(fNorm.ports, () => batchGetExecutionOrderbooks(['8932', '2330'], fNorm.env))
    assert.equal(books.result.size, 0, 'simtrade_only and simtrade_active orderbooks must normalize to null')
    fNorm.close()
  }

  // §5-2 Replay: 12/21 8932 at 09:00 and 09:01 with structured simtrade_only diagnostic fixture
  const { firstSignalOffsetMinutes: _omitDerivedOffset, ...validKvSwingEntry } = SWING_ENTRY_CONFIG_DEFAULTS
  const replayTicks = [
    { clock: '09:00:19', heartbeatAge: 86, events: 45, lastEvent: `${DAY}T09:00:15.854268+08:00` },
    { clock: '09:01:22', heartbeatAge: 28, events: 58, lastEvent: `${DAY}T09:01:21.057852+08:00` },
  ]
  for (const tick of replayTicks) {
    const fReplay = await setupIntradayHarness({
      symbols: ['8932'],
      clock: tick.clock,
      swingEntry: validKvSwingEntry,
      orderbooksHandler: () => new Response(JSON.stringify({
        detail: {
          status: 'empty',
          errors: {
            '8932': {
              status: 'simtrade_only',
              symbol: '8932',
              lot_type: 'board_lot',
              confirmation_mode: 'unconfirmed',
              bidask_subscribed: true,
              message: 'Only simtrade BidAsk callbacks have arrived in this session',
              stream_heartbeat_age_ms: tick.heartbeatAge,
              max_quote_age_ms: 1500,
              refresh_wait_seconds: 2,
              bid_levels: 0,
              ask_levels: 0,
              bidask_event_count: tick.events,
              last_bidask_event_at: tick.lastEvent,
            },
          },
        },
      }), { status: 503 }),
    })
    ;(fReplay.env as any).DISCORD_WEBHOOK_URL = 'https://discord.invalid/webhook'
    const run = await withPaperExecutionScope(fReplay.ports, () => runIntradayCheck(fReplay.env))
    assert.equal(
      fReplay.kvs.get(`scheduler:run:intraday-error:${DAY}`),
      undefined,
      `${tick.clock}: simtrade_only must not write intraday-error KV`,
    )
    assert.equal(
      run.notifications.filter((n) => n.channel === 'discord').length,
      0,
      `${tick.clock}: simtrade_only must not emit Discord error notifications`,
    )
    const events8932 = fReplay.sqls.paper
      .prepare("SELECT status, reason, detail_json FROM paper_execution_events WHERE symbol='8932' AND event_type='intraday_technical_decision'")
      .all() as Array<{ status: string; reason: string; detail_json: string }>
    const callAuctionEvents = events8932.filter((e) => e.reason === 'market_in_call_auction')
    assert.equal(callAuctionEvents.length, 1, `${tick.clock}: expected 1 market_in_call_auction event, got ${JSON.stringify(events8932)}`)
    assert.equal(callAuctionEvents[0].status, 'defer')
    const detail = JSON.parse(callAuctionEvents[0].detail_json)
    assert.equal(detail.simtrade_status, 'simtrade_only')
    assert.equal('simtrade_active' in detail, false, 'simtrade_only event detail must NOT set simtrade_active')
    assert.ok(
      String(detail.orderbook_diagnostic).startsWith('8932:simtrade_only;lot_type=board_lot;'),
      `unexpected diagnostic: ${detail.orderbook_diagnostic}`,
    )
    const errorCount = (fReplay.sqls.paper.prepare("SELECT COUNT(*) AS n FROM paper_execution_events WHERE status='error'").get() as any).n
    assert.equal(errorCount, 0, `${tick.clock}: 0 status=error events expected`)
    assert.equal((fReplay.sqls.paper.prepare('SELECT COUNT(*) AS n FROM paper_orders').get() as any).n, 0)
    const snapAfter = (await withPaperExecutionScope(fReplay.ports, () => loadPendingBuySnapshot(fReplay.env, DAY, { allowFallbackRecent: false }))).result
    assert.equal(snapAfter.pendingBuys[0]?.execution_status, 'checked_waiting')
    assert.ok(
      (snapAfter.pendingBuys[0]?.watch_points ?? []).some((wp) => wp.includes('market_in_call_auction')),
      `expected market_in_call_auction in watch_points, got ${JSON.stringify(snapAfter.pendingBuys[0]?.watch_points)}`,
    )
    const kvMetaRaw = fReplay.kvs.get(`paper:pending_buys_meta:${DAY}`)
    assert.ok(kvMetaRaw, `${tick.clock}: paper:pending_buys_meta must be written on call-auction checked_waiting transition`)
    const kvMeta = JSON.parse(kvMetaRaw)
    assert.equal(kvMeta.reason, 'market_in_call_auction')
    assert.equal(kvMeta.simtrade_status, 'simtrade_only')
    assert.equal('simtrade_active' in kvMeta, false)
    fReplay.close()
  }

  // §5-3 Mixed case: same tick 8932=simtrade_only + 3045=stale_depth + 2330=valid quote
  {
    const fMixed = await setupIntradayHarness({
      symbols: ['8932', '3045', '2330'],
      clock: '09:05:05',
      swingEntry: validKvSwingEntry,
      orderbooksHandler: () => new Response(JSON.stringify({
        status: 'partial',
        data: {
          '2330': {
            status: 'ok', symbol: '2330', lot_type: 'board_lot',
            bid_prices: [101.5, 101.0, 100.5, 100.0, 99.5], bid_volumes: [50, 50, 50, 50, 50],
            ask_prices: [102.0, 102.5, 103.0, 103.5, 104.0], ask_volumes: [50, 50, 50, 50, 50],
            last: 102.0, reference_price: 100, quote_age_ms: 100,
            source_time: `${DAY}T09:05:02+08:00`, confirmed_at: `${DAY}T09:05:02+08:00`,
          },
        },
        errors: {
          '8932': { status: 'simtrade_only', symbol: '8932', lot_type: 'board_lot' },
          '3045': { status: 'stale_depth', symbol: '3045', lot_type: 'board_lot', quote_age_ms: 9500 },
        },
      }), { status: 200 }),
    })
    ;(fMixed.env as any).DISCORD_WEBHOOK_URL = 'https://discord.invalid/webhook'
    const run = await withPaperExecutionScope(fMixed.ports, () => runIntradayCheck(fMixed.env))
    const e8932 = fMixed.sqls.paper
      .prepare("SELECT status, reason, detail_json FROM paper_execution_events WHERE symbol='8932'")
      .all() as Array<{ status: string; reason: string; detail_json: string }>
    const e3045 = fMixed.sqls.paper
      .prepare("SELECT status, reason FROM paper_execution_events WHERE symbol='3045'")
      .all() as Array<{ status: string; reason: string }>
    const defer8932 = e8932.find((e) => e.status === 'defer' && e.reason === 'market_in_call_auction')
    assert.ok(defer8932, `8932 must defer with market_in_call_auction, got ${JSON.stringify(e8932)}`)
    const d8932 = JSON.parse(defer8932.detail_json)
    assert.equal(d8932.simtrade_status, 'simtrade_only')
    assert.equal('simtrade_active' in d8932, false)
    assert.ok(!e8932.some((e) => e.status === 'error'), '8932 simtrade_only must not record error')
    assert.ok(e3045.some((e) => e.status === 'error' && e.reason === 'or15_market_data_unavailable'), '3045 stale_depth must keep error behavior')
    const errKv = JSON.parse(fMixed.kvs.get(`scheduler:run:intraday-error:${DAY}`)!)
    assert.deepEqual(errKv.symbols, ['3045'])
    const discordMsgs = run.notifications.filter((n) => n.channel === 'discord').map((n) => n.message)
    assert.ok(discordMsgs.some((m) => m.includes('3045') && !m.includes('8932')), `unexpected discord msgs: ${JSON.stringify(discordMsgs)}`)
    fMixed.close()
  }

  // 12/22 amendment: l4RotationGate delegates isSimtradeDiagOrText to shared call-auction helper (simtrade_only live 503 + detail_json)
  for (const mode of ['live_503', 'event_detail_json'] as const) {
    const fRot = l4NativeFixture()
    fRot.ports.nowMs = at('09:22:10')
    fRot.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
    fRot.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
    fRot.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
    const planId = '9'.repeat(64)
    const plan: any = {
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: PREV,
      plan_id: planId,
      parent_plan_id: null,
      model_checksum: 'b'.repeat(64),
      policy_identity: 'c'.repeat(64),
      nav_at_decision: 1_000_000,
      weights: { '1216': 0, '8932': 0.1 },
      targets: {
        '1216': { weight: 0, current_weight: 0.05, locked: false, expected_return_gross: 0.01 },
        '8932': { weight: 0.1, current_weight: 0, locked: false, expected_return_gross: 0.02 },
      },
      constraints: { exposure_cap: 0.68, name_cap: 0.15, min_weight: 0.03, max_positions: 5 },
      proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 2 },
      opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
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
            credits: [{ symbol: '8932', credit_start: 0, credit_end: 30_000 }],
          },
        },
      },
      execution_review: {
        schema: 'paper-daily-review-v1',
        tradeDate: DAY,
        planId,
        contextHash: 'e'.repeat(64),
        finalizedAtMs: at('08:30:00'),
        weights: { '1216': 0, '8932': 0.1 },
        reasons: { '1216': [], '8932': [] },
        revision: 0,
        previousHash: null,
        checksum: 'd'.repeat(64),
      },
    }
    await withPaperExecutionScope(fRot.ports, () => replacePendingBuyState(fRot.env, {
      tradeDate: DAY,
      sourceRecoDate: PREV,
      status: 'ready',
      pendingBuys: [{
        symbol: '8932', name: '8932', signal: 'BUY', confidence: 0.7, ml_entry_price: 100,
        ml_stop_loss: null, ml_target1: null, ml_target2: null, reason: 'fixture',
        watch_points: ['l4_plan:' + planId], debate_verdict: 'APPROVE', risk_pct: 0.01, kelly_pct: null,
      }],
    }))
    if (mode === 'event_detail_json') {
      fRot.sqls.paper.prepare(
        `INSERT INTO paper_execution_events(account_id,trade_date,symbol,side,event_type,status,reason,detail_json,source,created_at)
         VALUES(1,?,'8932','buy','intraday_technical_decision','error','or15_market_data_unavailable',?,'or15_vwap_entry_v1',?)`,
      ).run(
        DAY,
        JSON.stringify({ orderbook_diagnostic: '8932:simtrade_only;lot_type=board_lot;confirmation_mode=unconfirmed' }),
        new Date(at('09:21:00')).toISOString().replace('T', ' ').slice(0, 19),
      )
    }
    fRot.ports.fetchFrozen = async () => new Response(JSON.stringify({
      detail: { status: 'empty', errors: { '8932': { status: 'simtrade_only', symbol: '8932', lot_type: 'board_lot' } } },
    }), { status: 503 })
    const gate = (await withPaperExecutionScope(fRot.ports, () => checkL4RotationGate(fRot.env, {
      plan,
      symbol: '1216',
      reduceShares: 391,
      positions: [{ symbol: '1216', shares: 391, entry_date: PREV }],
      prices: new Map([['1216', 76.9], ['8932', 100]]),
      nav: 1_000_000,
      cfg: fRot.cfg,
      risk: { halt: false, maxPositionPct: 0.25, buyConfThreshold: 0.6, sellConfThreshold: 0.65, targetExposurePct: 0.68 } as any,
    }))).result
    assert.equal(gate.satisfied, false, `l4RotationGate (${mode}) must block readiness on simtrade_only`)
    assert.equal(gate.evidence!['8932'].skip_stage, 'simtrade_or_call_auction', `l4RotationGate (${mode}) must classify simtrade_only as simtrade_or_call_auction`)
    fRot.close()
  }
})

test('board#998 e2e: runIntradayCheck excludes plan.forbidden_buys, fail-closes missing field & risk_limits halt, logs excluded counts/reasons, and preserves backfillCutoff=null parity', async () => {
  const benchBars = makeBarsFromCloses(DAY, Array.from({ length: 19 }, () => ({ open: 100, high: 100, low: 100, close: 100 })))
  const noSignalBars = makeBarsFromCloses(DAY, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    ...Array.from({ length: 16 }, () => ({ open: 99.6, high: 99.9, low: 99.4, close: 99.7 })),
  ])
  const breakoutBars = makeBarsFromCloses(DAY, [
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.5, low: 99.5, close: 100 },
    { open: 100, high: 100.3, low: 99.8, close: 100.2 },
    { open: 100.2, high: 102.0, low: 100.0, close: 102.0 },
    ...Array.from({ length: 14 }, () => ({ open: 101.8, high: 102.0, low: 101.5, close: 101.8 })),
  ])
  const makeBook = (sym: string, price: number) => ({
    status: 'ok', symbol: sym, lot_type: 'board_lot',
    bid_prices: [price - 0.5, price - 1, price - 1.5, price - 2, price - 2.5], bid_volumes: [500, 500, 500, 500, 500],
    ask_prices: [price, price + 0.5, price + 1, price + 1.5, price + 2], ask_volumes: [500, 500, 500, 500, 500],
    last: price, reference_price: 100, quote_age_ms: 100,
    source_time: `${DAY}T10:30:02+08:00`, confirmed_at: `${DAY}T10:30:02+08:00`,
  })
  const makeHandler = (priceBySym: Record<string, number>, seenOrderbooks: string[]) => (url: string, init?: RequestInit) => {
    const singleMatch = url.match(/\/orderbook\/([^?]+)/)
    if (singleMatch) {
      const sym = singleMatch[1]
      seenOrderbooks.push(sym)
      return new Response(JSON.stringify({ status: 'ok', data: makeBook(sym, priceBySym[sym] ?? 100) }), { status: 200 })
    }
    const parsed = init?.body ? JSON.parse(String(init.body)) : { symbols: Object.keys(priceBySym) }
    const data: Record<string, any> = {}
    for (const s of parsed.symbols ?? []) {
      seenOrderbooks.push(s)
      data[s] = makeBook(s, priceBySym[s] ?? 100)
    }
    return new Response(JSON.stringify({ status: 'ok', data, errors: {} }), { status: 200 })
  }
  const evalKey = `paper:l4-backfill-evaluated:${DAY}:${'1'.repeat(64)}`

  // 1. Top backup 2317 (E=0.05) is in forbidden_buys -> skips 2317, selects next eligible 2303 (E=0.04), logs count & reason code.
  {
    const seen: string[] = []
    const f = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: {
        '2317': { expected_return_gross: 0.05 },
        '2303': { expected_return_gross: 0.04 },
      },
      forbiddenBuys: ['2317'],
      forbiddenBuyReasons: { '2317': 'post_exit_cooldown' },
      clock: '10:30:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: makeHandler({ '2330': 99.7, '2317': 102.0, '2303': 102.0 }, seen),
      kbarsHandler: (sym) => (sym === '2330' ? noSignalBars : sym === '0050' ? benchBars : breakoutBars),
    })
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    const planAfter = await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env))
    assert.equal(planAfter.result?.execution_review?.revision, 1)
    assert.equal(planAfter.result?.execution_review?.weights['2330'], 0)
    assert.equal(planAfter.result?.execution_review?.weights['2317'], 0, 'forbidden top backup 2317 must never be selected')
    assert.equal(planAfter.result?.execution_review?.weights['2303'], 0.10, 'next eligible backup 2303 must be selected')
    assert.equal(seen.includes('2317'), false, 'forbidden backup 2317 should not even be polled for orderbook')

    const evalRec = JSON.parse(f.kvs.get(evalKey) ?? 'null')
    assert.ok(evalRec, 'backfill evaluation KV log must exist')
    assert.equal(evalRec.excludedBackupsCount, 1)
    assert.deepEqual(evalRec.excludedReasonCounts, { post_exit_cooldown: 1 })
    assert.deepEqual(evalRec.excludedReasonCodes, ['post_exit_cooldown'])

    const bfEvent = f.sqls.paper.prepare(
      "SELECT detail_json FROM paper_execution_events WHERE event_type='pending_buy' AND status='backfilled' AND symbol='2303'",
    ).get() as any
    assert.ok(bfEvent)
    const detail = JSON.parse(bfEvent.detail_json)
    assert.equal(detail.excluded_backups_count, 1)
    assert.deepEqual(detail.excluded_backup_reasons, { post_exit_cooldown: 1 })
    assert.deepEqual(detail.excluded_backup_reason_codes, ['post_exit_cooldown'])
    f.close()
  }

  // 2. All backups in forbidden_buys -> no backfill, excluded count & reason codes written to KV + paper_execution_events.
  {
    const seen: string[] = []
    const f = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: {
        '2317': { expected_return_gross: 0.05 },
        '2303': { expected_return_gross: 0.04 },
      },
      forbiddenBuys: ['2317', '2303'],
      forbiddenBuyReasons: { '2317': 'post_exit_cooldown', '2303': 'unfillable' },
      clock: '10:30:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: makeHandler({ '2330': 99.7, '2317': 102.0, '2303': 102.0 }, seen),
      kbarsHandler: (sym) => (sym === '2330' ? noSignalBars : sym === '0050' ? benchBars : breakoutBars),
    })
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    const planAfter = await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env))
    assert.equal(planAfter.result?.execution_review?.revision, 0)
    assert.equal(planAfter.result?.execution_review?.weights['2330'], 0.10)
    assert.equal(seen.includes('2317'), false)
    assert.equal(seen.includes('2303'), false)

    const evalRec = JSON.parse(f.kvs.get(evalKey) ?? 'null')
    assert.ok(evalRec)
    assert.equal(evalRec.transfersCount, 0)
    assert.equal(evalRec.excludedBackupsCount, 2)
    assert.deepEqual(evalRec.excludedReasonCounts, { post_exit_cooldown: 1, unfillable: 1 })
    assert.deepEqual(evalRec.excludedReasonCodes, ['post_exit_cooldown', 'unfillable'])

    const skipEvent = f.sqls.paper.prepare(
      "SELECT status, reason, detail_json FROM paper_execution_events WHERE event_type='pending_buy' AND reason='l4_in_plan_backfill_no_eligible_backup'",
    ).get() as any
    assert.ok(skipEvent)
    assert.equal(skipEvent.status, 'skipped')
    const detail = JSON.parse(skipEvent.detail_json)
    assert.equal(detail.excluded_backups_count, 2)
    assert.deepEqual(detail.excluded_backup_reason_codes, ['post_exit_cooldown', 'unfillable'])
    f.close()
  }

  // 3. Legacy plan missing forbidden_buys field -> fail-closed (no backfill) + reason logged.
  {
    const seen: string[] = []
    const f = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: { '2317': { expected_return_gross: 0.05 } },
      forbiddenBuys: null,
      clock: '10:30:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: makeHandler({ '2330': 99.7, '2317': 102.0 }, seen),
      kbarsHandler: (sym) => (sym === '2330' ? noSignalBars : sym === '0050' ? benchBars : breakoutBars),
    })
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    const planAfter = await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env))
    assert.equal(planAfter.result?.execution_review?.revision, 0)
    assert.equal(planAfter.result?.execution_review?.weights['2317'], 0)
    assert.equal(seen.includes('2317'), false)

    const evalRec = JSON.parse(f.kvs.get(evalKey) ?? 'null')
    assert.ok(evalRec)
    assert.equal(evalRec.blockedReason, 'plan_forbidden_buys_missing')
    assert.deepEqual(evalRec.excludedReasonCodes, ['plan_forbidden_buys_missing'])

    const skipEvent = f.sqls.paper.prepare(
      "SELECT status, reason, detail_json FROM paper_execution_events WHERE event_type='pending_buy' AND reason='l4_in_plan_backfill_plan_forbidden_buys_missing'",
    ).get() as any
    assert.ok(skipEvent)
    assert.equal(skipEvent.status, 'skipped')
    assert.equal(JSON.parse(skipEvent.detail_json).blocked_reason, 'plan_forbidden_buys_missing')
    f.close()
  }

  // 4. Plan risk_limits.buys_halted === true -> fail-closed (no backfill) + reason logged.
  {
    const seen: string[] = []
    const f = await setupIntradayHarness({
      symbols: ['2330'],
      backupTargets: { '2317': { expected_return_gross: 0.05 } },
      forbiddenBuys: [],
      planRiskLimits: { buys_halted: true },
      clock: '10:30:05',
      swingEntry: { backfillCutoff: '10:30' },
      orderbooksHandler: makeHandler({ '2330': 99.7, '2317': 102.0 }, seen),
      kbarsHandler: (sym) => (sym === '2330' ? noSignalBars : sym === '0050' ? benchBars : breakoutBars),
    })
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    const planAfter = await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env))
    assert.equal(planAfter.result?.execution_review?.revision, 0)
    assert.equal(planAfter.result?.execution_review?.weights['2317'], 0)
    assert.equal(seen.includes('2317'), false)

    const evalRec = JSON.parse(f.kvs.get(evalKey) ?? 'null')
    assert.ok(evalRec)
    assert.equal(evalRec.blockedReason, 'risk_limits_buys_halted')
    assert.deepEqual(evalRec.excludedReasonCodes, ['risk_limits_buys_halted'])

    const skipEvent = f.sqls.paper.prepare(
      "SELECT status, reason, detail_json FROM paper_execution_events WHERE event_type='pending_buy' AND reason='l4_in_plan_backfill_risk_limits_buys_halted'",
    ).get() as any
    assert.ok(skipEvent)
    assert.equal(skipEvent.status, 'skipped')
    assert.equal(JSON.parse(skipEvent.detail_json).blocked_reason, 'risk_limits_buys_halted')
    f.close()
  }

  // 5. backfillCutoff === null -> zero backfill evaluation, zero KV eval key, bit-for-bit identical events & review across normal vs legacy plan.
  {
    const runOff = async (forbiddenBuys: string[] | null) => {
      const seen: string[] = []
      const f = await setupIntradayHarness({
        symbols: ['2330'],
        backupTargets: { '2317': { expected_return_gross: 0.05 } },
        forbiddenBuys,
        clock: '10:30:05',
        swingEntry: { backfillCutoff: null },
        orderbooksHandler: makeHandler({ '2330': 99.7, '2317': 102.0 }, seen),
        kbarsHandler: (sym) => (sym === '2330' ? noSignalBars : sym === '0050' ? benchBars : breakoutBars),
      })
      await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
      const planAfter = await withPaperExecutionScope(f.ports, () => readL4ExecutionPlan(f.env))
      const events = f.sqls.paper.prepare(
        'SELECT symbol, side, event_type, status, reason, detail_json FROM paper_execution_events ORDER BY id',
      ).all()
      const out = {
        seen,
        evalKv: f.kvs.get(evalKey) ?? null,
        review: planAfter.result?.execution_review,
        events,
      }
      f.close()
      return out
    }
    const offNormal = await runOff([])
    const offLegacy = await runOff(null)
    assert.equal(offNormal.evalKv, null)
    assert.equal(offNormal.review?.revision, 0)
    assert.equal(offNormal.seen.includes('2317'), false)
    assert.equal(JSON.stringify(offLegacy), JSON.stringify(offNormal), 'backfillCutoff=null must stay bit-for-bit identical')
  }
})
