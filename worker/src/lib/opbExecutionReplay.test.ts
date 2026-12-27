import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { gunzipSync } from 'node:zlib'
import type { L4PortfolioPlan } from './l4PortfolioPlan'
import { validateL4PortfolioPlan } from './l4PortfolioPlan'
import {
  L4_OPB_V3,
  L4_OPB_V3_REWARD,
  L4_OPB_V3_REWARD_EXEC_AWARE,
  l4OpbV3Error,
} from './l4PolicySchema'
import {
  computeOpeningRangeBatch,
  replayEntrySession,
  replayExitSession,
  sessionBars,
  type ExitReplayPositionInput,
} from './opbExecutionReplay'
import {
  applyBackfillsToDailyReview,
  sealDailyReview,
  selectL4InPlanBackfills,
} from './paperDailyPlan'
import {
  computeExecutionParamsPayloadChecksum,
  parseExecutionParams,
  READ_DAILY_EXECUTION_PARAMS_SQL,
  readDailyExecutionParams,
  recordDailyExecutionParams,
  verifyExecutionParamsSnapshotRow,
} from './paperExecutionParamsDaily'
import { assessSecondBreakout } from './paperSecondBreakout'
import { SWING_LAST_ENTRY_MINUTE_FROM_OPEN, type SwingEntryInput } from './paperSwingPolicy'
import { decisionFees, resolveSwingEntryConfig } from './tradingConfig'
import { resolveTwEquityPriceBand } from './twEquityMarketContract'
import { normalizeTwLimitPrice } from './twMarketRules'
import { s12KbarRowToBar, s12ResearchKbarRowToBar, type S12KbarRow } from './s12ResearchKbarParser'

const B0_FIXTURE_URL = new URL('./fixtures/opbExecReplay/b0_entry_parity.json.gz', import.meta.url)
const EXIT_FIXTURE_URL = new URL('./fixtures/opbExecReplay/prod_exit_parity.json.gz', import.meta.url)
const readGzipJson = <T = any>(url: URL): T => JSON.parse(gunzipSync(readFileSync(url)).toString('utf8')) as T

const MIN = 60_000
const hex = (ch: string) => ch.repeat(64).slice(0, 64)

function baseTradingConfig(overrides?: {
  swingHardStopPct?: number
  swingMaxHoldSessions?: number
  chase?: number
  minPositionValue?: number
  operatingMode?: string
  secondWaitingDeadlineFill?: boolean
  swingEntry?: Record<string, unknown>
}) {
  return {
    l4Distribution: {
      operating_mode: overrides?.operatingMode ?? 'r33_roster_isotonic_v1',
    },
    exit: {
      swingHardStopPct: overrides?.swingHardStopPct ?? -0.10,
      swingMaxHoldSessions: overrides?.swingMaxHoldSessions ?? 10,
    },
    position: {
      strongBreakoutMaxEntryChasePct: overrides?.chase ?? 0.018,
      minPositionValue: overrides?.minPositionValue ?? 30_000,
      maxPositions: 5,
      ...(overrides?.secondWaitingDeadlineFill !== undefined
        ? { l4SecondWaitingDeadlineFill: overrides.secondWaitingDeadlineFill }
        : {}),
      ...(overrides?.swingEntry ? { swingEntry: overrides.swingEntry } : {}),
    },
    fees: {
      commission: 0.001425,
      minCommission: 20,
      tax: 0.003,
    },
  }
}

function makeSyntheticKbars(
  tradeDate: string,
  priceAtMinute: (minuteIndex: number) => { open: number; high: number; low: number; close: number; volume?: number },
): S12KbarRow[] {
  const open = Date.parse(`${tradeDate}T09:00:00+08:00`)
  const rows: S12KbarRow[] = []
  for (let i = 0; i <= 269; i += 1) {
    if (i >= 265 && i < 269) continue // 13:25..13:28
    const endMs = open + (i + 1) * MIN // shioaji-research END-labeled
    const p = priceAtMinute(i)
    rows.push({
      ts: new Date(endMs + 8 * 3600_000).toISOString().replace('Z', '+08:00'),
      open: p.open,
      high: p.high,
      low: p.low,
      close: p.close,
      volume: p.volume ?? 100,
    })
  }
  return rows
}

function makeMinimalPlan(args: {
  signalDate: string
  nav: number
  targets: L4PortfolioPlan['targets']
  anchorPositions: Array<{ symbol: string; shares: number }>
  exitRules?: NonNullable<L4PortfolioPlan['sealed_execution']>['exit_rules']
  executionScope?: 'paper' | 'counterfactual'
  r33?: boolean
}): L4PortfolioPlan & { r33_projection?: Record<string, unknown> } {
  const weights: Record<string, number> = {}
  for (const [sym, t] of Object.entries(args.targets)) weights[sym] = t.weight
  return {
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: args.signalDate,
    parent_plan_id: null,
    plan_id: hex('a'),
    policy_identity: hex('b'),
    model_checksum: hex('c'),
    nav_at_decision: args.nav,
    execution_scope: (args.executionScope ?? 'paper') as any,
    account_anchor: {
      order_watermark: 1,
      cash: 500_000,
      positions: args.anchorPositions,
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights,
    targets: args.targets,
    constraints: {
      exposure_cap: 0.95,
      name_cap: 0.25,
      min_weight: 0.01,
      max_positions: 5,
    },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: Object.keys(args.targets).length,
      preselection: false,
    },
    opb: {
      enabled: true,
      status: 'learned_policy',
      arm_id: 'base',
    },
    ...(args.exitRules
      ? {
          sealed_execution: {
            schema_version: 'l4-sealed-execution-v1',
            rotation_mode: 'selected_ready_or_filled',
            expiry: 'retain_until_next_seal',
            exit_rules: args.exitRules,
          },
        }
      : {}),
    ...(args.r33 !== false ? { r33_projection: {} } : {}),
  }
}

function sqliteD1(db: DatabaseSync): D1Database {
  return {
    prepare(sql: string) {
      let args: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          args = values
          return stmt
        },
        async all<T = Record<string, unknown>>() {
          const rows = db.prepare(sql).all(...(args as any[])) as T[]
          return { results: rows, success: true, meta: { rows_read: rows.length } }
        },
        async first<T = Record<string, unknown>>() {
          const row = db.prepare(sql).get(...(args as any[])) as T | undefined
          return row ?? null
        },
        async run() {
          const res = db.prepare(sql).run(...(args as any[]))
          return { success: true, meta: { changes: Number(res.changes) } }
        },
      }
      return stmt
    },
  } as unknown as D1Database
}

// ─── 1. B0 32/32 Entry Parity + M1 + M5 + M8 ─────────────────────────────────

test('B0 32/32 entry parity vs replay_rows_flatopen.json (plus M1 flat-open, M5 chase, M8 research -60s)', async () => {
  const fixture = readGzipJson<{
    prevSession: Record<string, string>
    closes: Record<string, number>
    prodPreviousClose: Record<string, number>
    orLatch: Record<string, { high: number; low: number }>
    kbars: Record<string, S12KbarRow[]>
    expectedB0: any[]
  }>(B0_FIXTURE_URL)

  const PREV = fixture.prevSession
  const expectedB0 = fixture.expectedB0
  const rawTradingConfig = baseTradingConfig({ chase: 0.018, minPositionValue: 30_000, swingHardStopPct: -0.10, swingMaxHoldSessions: 10 })
  const rawRiskConfig = { order: { maxDailyBuyOrders: 5 }, position: { maxPerSector: 2 } }
  const closeMap = new Map<string, number>(Object.entries(fixture.closes))
  const prodPcMap = new Map<string, number>(Object.entries(fixture.prodPreviousClose))
  const latchMap = new Map<string, { high: number; low: number }>(Object.entries(fixture.orLatch))
  const loadKbars = (sym: string, td: string): S12KbarRow[] => {
    const rows = fixture.kbars[`${sym}_${td}`]
    assert.ok(Array.isArray(rows) && rows.length > 0, `missing fixture kbars for ${sym}_${td}`)
    return rows
  }

  assert.equal(expectedB0.length, 32, 'B0 fixture must contain 32 target-day rows')

  const byDate = new Map<string, any[]>()
  for (const row of expectedB0) {
    const list = byDate.get(row.td) ?? []
    list.push(row)
    byDate.set(row.td, list)
  }

  let matched = 0
  let fillChangedOnTightChase = 0
  for (const [td, rows] of byDate.entries()) {
    const prev = PREV[td]
    const benchPrev = closeMap.get(`0050:${prev}`)!
    const benchKbars = loadKbars('0050', td)

    const targets = rows.map((r) => {
      const rawPrev = closeMap.get(`${r.target}:${prev}`)!
      const pc = prodPcMap.get(`${td}:${r.target}`) ?? rawPrev
      const lat = latchMap.get(`${td}:${r.target}`) ?? null
      return {
        symbol: r.target,
        deltaWeight: r.w,
        targetWeight: r.w,
        currentWeight: 0,
        previousClose: pc,
        rawPreviousClose: rawPrev,
        rawKbars: loadKbars(r.target, td),
        orRange: lat,
      }
    })

    const res = await replayEntrySession({
      tradeDate: td,
      previousSession: prev,
      rawTradingConfig,
      rawRiskConfig,
      nav: 1_000_000, // ensure minPositionValue doesn't mask B0 pure-gate comparison
      benchmark: { symbol: '0050', previousClose: benchPrev, rawKbars: benchKbars },
      targets,
    })

    for (const exp of rows) {
      const got = res.results[exp.target]
      assert.ok(got, `missing result for ${td} ${exp.target}`)
      assert.equal(got.firstSignalMs, exp.firstSignalMs, `${td} ${exp.target} firstSignalMs`)
      assert.equal(got.triggerMs, exp.triggerMs, `${td} ${exp.target} triggerMs`)
      assert.equal(got.triggerKind, exp.triggerKind, `${td} ${exp.target} triggerKind`)
      assert.equal(got.filled, exp.fill, `${td} ${exp.target} fill`)
      assert.equal(got.flatOpenMinutes, exp.flat, `${td} ${exp.target} flatOpenMinutes`)
      assert.equal(got.unpatchedMinutes, exp.unpatched, `${td} ${exp.target} unpatchedMinutes`)
      if (exp.fill) {
        assert.equal(got.status, 'filled')
        assert.equal(got.fillMs, exp.fillMs, `${td} ${exp.target} fillMs`)
        assert.equal(got.fillPrice, exp.price, `${td} ${exp.target} fillPrice`)
        assert.equal(got.reason, exp.path, `${td} ${exp.target} reason/path`)
      } else {
        assert.equal(got.status, 'unfilled')
        assert.equal(got.reason, exp.why, `${td} ${exp.target} unfilled why`)
      }
      matched += 1
    }

    // M5 sensitivity: tighten chase cap from 0.018 to 0.010 in KV config (must not be hardcoded).
    const tightCfg = structuredClone(rawTradingConfig)
    tightCfg.position.strongBreakoutMaxEntryChasePct = 0.010
    const tightRes = await replayEntrySession({
      tradeDate: td,
      previousSession: prev,
      rawTradingConfig: tightCfg,
      rawRiskConfig,
      nav: 1_000_000,
      benchmark: { symbol: '0050', previousClose: benchPrev, rawKbars: benchKbars },
      targets,
    })
    for (const exp of rows) {
      if (res.results[exp.target].filled !== tightRes.results[exp.target].filled
        || res.results[exp.target].fillMs !== tightRes.results[exp.target].fillMs) {
        fillChangedOnTightChase += 1
      }
    }
  }
  assert.equal(matched, 32, 'all 32/32 B0 target-day rows must match exactly')
  assert.ok(fillChangedOnTightChase > 0, 'M5: tightening chase from 0.018 to 0.010 must change at least one B0 fill')

  // M1 mutation: turning off flatOpen breaks 2026-12-08 3211 and 2026-12-15 8932.
  for (const [td, sym] of [['2026-12-08', '3211'], ['2026-12-15', '8932']] as const) {
    const exp = expectedB0.find((r) => r.td === td && r.target === sym)!
    const prev = PREV[td]
    const rawPrev = closeMap.get(`${sym}:${prev}`)!
    const pc = prodPcMap.get(`${td}:${sym}`) ?? rawPrev
    const noFlat = await replayEntrySession({
      tradeDate: td,
      previousSession: prev,
      rawTradingConfig,
      rawRiskConfig,
      nav: 1_000_000,
      benchmark: { symbol: '0050', previousClose: closeMap.get(`0050:${prev}`)!, rawKbars: loadKbars('0050', td) },
      targets: [{
        symbol: sym,
        deltaWeight: exp.w,
        targetWeight: exp.w,
        currentWeight: 0,
        previousClose: pc,
        rawPreviousClose: rawPrev,
        rawKbars: loadKbars(sym, td),
        orRange: latchMap.get(`${td}:${sym}`) ?? null,
      }],
      flatOpen: false,
    })
    const got = noFlat.results[sym]
    assert.ok(
      got.unpatchedMinutes > 0 && (got.firstSignalMs !== exp.firstSignalMs || got.filled !== exp.fill || got.reason !== (exp.fill ? exp.path : exp.why)),
      `M1: disabling flatOpen must diverge on ${td} ${sym}`,
    )
  }

  // M8 mutation: verify s12ResearchKbarRowToBar shifts END labels by exactly -60s vs s12KbarRowToBar.
  const kbars9958 = loadKbars('9958', '2026-12-03')
  const rawBar = s12KbarRowToBar(kbars9958[0])!
  const researchBar = s12ResearchKbarRowToBar(kbars9958[0])!
  assert.equal(rawBar.startMs - researchBar.startMs, 60_000)
})

// ─── 2. 7/7 Prod Exit Parity + M9 + M10 + M13 ────────────────────────────────

test('7/7 prod exit parity vs opb-exec-1218 fixtures (exact date, reason, shares, price within +-0.5%, plus M9/M10/M13)', async () => {
  const exitFixture = readGzipJson<{
    plans: Record<string, {
      signal_date: string
      trade_date: string
      targets: L4PortfolioPlan['targets']
      anchor_positions: Array<{ symbol: string; shares: number }>
      constraints: L4PortfolioPlan['constraints']
      exit_rules: NonNullable<L4PortfolioPlan['sealed_execution']>['exit_rules']
    }>
    kbars: Record<string, S12KbarRow[]>
    prodSells: Array<{ d: string; symbol: string; shares: number; price: number }>
    ev4763WaitingCount: number
  }>(EXIT_FIXTURE_URL)

  const rawTradingConfig = baseTradingConfig({ chase: 0.018, minPositionValue: 30_000, swingHardStopPct: -0.10, swingMaxHoldSessions: 10 })
  const rawRiskConfig = { order: { maxDailyBuyOrders: 5 }, position: { maxPerSector: 2 } }
  const sellsRows = exitFixture.prodSells

  const loadExitKbars = (sym: string, td: string): S12KbarRow[] => {
    const rows = exitFixture.kbars[`${sym}_${td}`]
    assert.ok(Array.isArray(rows) && rows.length > 0, `missing exit fixture kbars for ${sym}_${td}`)
    return rows
  }
  const loadProdPlan = async (signalDate: string, tradeDate: string) => {
    const spec = exitFixture.plans[signalDate]
    assert.ok(spec, `missing exit fixture plan for ${signalDate}`)
    const weights: Record<string, number> = {}
    for (const [sym, val] of Object.entries(spec.targets)) {
      weights[sym] = val.weight
    }
    const plan: L4PortfolioPlan & { r33_projection?: Record<string, unknown> } = {
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: signalDate,
      parent_plan_id: null,
      plan_id: hex('a'),
      policy_identity: hex('b'),
      model_checksum: hex('c'),
      nav_at_decision: 1_000_000,
      execution_scope: 'paper',
      account_anchor: {
        order_watermark: 1,
        cash: 500_000,
        positions: spec.anchor_positions,
        settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
      },
      weights,
      targets: spec.targets,
      constraints: spec.constraints,
      proof: {
        within_tolerance: true,
        absolute_objective_gap: 0,
        tolerance: 1e-8,
        evaluated_candidate_count: Object.keys(spec.targets).length,
        preselection: false,
      },
      opb: { enabled: true, status: 'learned_policy', arm_id: 'base' },
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: spec.exit_rules,
      },
      r33_projection: {},
    }
    // Prod always seals a daily review before market open (no restrictions on these sessions).
    const review = await sealDailyReview({
      plan,
      tradeDate,
      contextHash: hex('d'),
      nowMs: Date.parse(`${tradeDate}T08:30:00+08:00`),
      restrictions: [],
    })
    return { ...plan, execution_review: review }
  }

  const prodVwap = (date: string, sym: string) => {
    const matched = sellsRows.filter((r) => r.d === date && r.symbol === sym)
    const sh = matched.reduce((s, r) => s + r.shares, 0)
    const val = matched.reduce((s, r) => s + r.shares * r.price, 0)
    return { shares: sh, vwap: sh > 0 ? val / sh : 0 }
  }

  const calendar = [
    '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04',
    '2026-12-07', '2026-12-08', '2026-12-09', '2026-12-10',
    '2026-12-11', '2026-12-14', '2026-12-15', '2026-12-16', '2026-12-17',
  ]

  // Case 1: 9958 on 2026-12-04 (E1 full sell 1000 sh)
  const plan1203 = await loadProdPlan('2026-12-03', '2026-12-04')
  const res9958 = await replayExitSession({
    tradeDate: '2026-12-04',
    signalDate: '2026-12-03',
    calendar,
    rawTradingConfig,
    rawRiskConfig,
    trancheNav: plan1203.nav_at_decision,
    plan: plan1203,
    positions: [{
      symbol: '9958', shares: 1000, originalShares: 1000,
      entryDate: '2026-12-03', entryPrice: 55.7, entryOrLow: 55.0,
      rawKbars: loadExitKbars('9958', '2026-12-04'),
    }],
  })
  assert.equal(res9958.events.length, 1)
  assert.equal(res9958.events[0].reason, 'l4_unconditional')
  assert.equal(res9958.events[0].shares, prodVwap('2026-12-04', '9958').shares)
  assert.equal(res9958.events[0].minute, '09:00')
  assert.ok(Math.abs(res9958.events[0].rawPrice / prodVwap('2026-12-04', '9958').vwap - 1) <= 0.005)

  // Case 2 & 3: 2543 (2346 sh) and 5880 (4457 sh) on 2026-12-07
  const plan1204 = await loadProdPlan('2026-12-04', '2026-12-07')
  const res1207 = await replayExitSession({
    tradeDate: '2026-12-07',
    signalDate: '2026-12-04',
    calendar,
    rawTradingConfig,
    rawRiskConfig,
    trancheNav: plan1204.nav_at_decision,
    plan: plan1204,
    positions: [
      {
        symbol: '2543', shares: 2346, originalShares: 2346,
        entryDate: '2026-12-03', entryPrice: 25.16, entryOrLow: 25.0,
        rawKbars: loadExitKbars('2543', '2026-12-07'),
      },
      {
        symbol: '5880', shares: 4457, originalShares: 4457,
        entryDate: '2026-12-04', entryPrice: 26.64, entryOrLow: 26.4,
        rawKbars: loadExitKbars('5880', '2026-12-07'),
      },
    ],
  })
  const ev2543 = res1207.events.find((e) => e.symbol === '2543')!
  const ev5880 = res1207.events.find((e) => e.symbol === '5880')!
  assert.equal(ev2543.reason, 'l4_unconditional')
  assert.equal(ev2543.shares, prodVwap('2026-12-07', '2543').shares)
  assert.equal(ev2543.minute, '09:00')
  assert.ok(Math.abs(ev2543.rawPrice / prodVwap('2026-12-07', '2543').vwap - 1) <= 0.005)
  assert.equal(ev5880.reason, 'l4_unconditional')
  assert.equal(ev5880.shares, prodVwap('2026-12-07', '5880').shares)
  assert.equal(ev5880.minute, '09:00')
  assert.ok(Math.abs(ev5880.rawPrice / prodVwap('2026-12-07', '5880').vwap - 1) <= 0.005)

  // M9 mutation: using 09:00 session open for 2543 instead of 09:00 close exceeds +-0.5% (+3.37%).
  const bars2543 = sessionBars(loadExitKbars('2543', '2026-12-07').map(s12ResearchKbarRowToBar).filter(Boolean) as any, '2026-12-07').bars
  const open2543 = bars2543[0].open
  assert.ok(Math.abs(open2543 / prodVwap('2026-12-07', '2543').vwap - 1) > 0.03, 'M9: 2543 open must diverge >3% from prod VWAP')

  // Case 4a & 4b: 2412 on 2026-12-09 (partial 347 sh -> 212 rem) and 2026-12-10 (remaining 212 sh)
  const plan1208 = await loadProdPlan('2026-12-08', '2026-12-09')
  const res2412Day1 = await replayExitSession({
    tradeDate: '2026-12-09',
    signalDate: '2026-12-08',
    calendar,
    rawTradingConfig,
    rawRiskConfig,
    trancheNav: plan1208.nav_at_decision,
    plan: plan1208,
    positions: [{
      symbol: '2412', shares: 559, originalShares: 559,
      entryDate: '2026-12-04', entryPrice: 161.0, entryOrLow: 160.0,
      rawKbars: loadExitKbars('2412', '2026-12-09'),
    }],
  })
  assert.equal(res2412Day1.events.length, 1)
  assert.equal(res2412Day1.events[0].reason, 'l4_unconditional')
  assert.equal(res2412Day1.events[0].shares, 347)
  assert.equal(res2412Day1.events[0].shares, prodVwap('2026-12-09', '2412').shares)
  assert.equal(res2412Day1.closingPositions['2412'].shares, 212)
  assert.ok(Math.abs(res2412Day1.events[0].rawPrice / prodVwap('2026-12-09', '2412').vwap - 1) <= 0.005)

  const plan1209 = await loadProdPlan('2026-12-09', '2026-12-10')
  const res2412Day2 = await replayExitSession({
    tradeDate: '2026-12-10',
    signalDate: '2026-12-09',
    calendar,
    rawTradingConfig,
    rawRiskConfig,
    trancheNav: plan1209.nav_at_decision,
    plan: plan1209,
    positions: [{
      symbol: '2412', shares: 212, originalShares: 559,
      entryDate: '2026-12-04', entryPrice: 161.0, entryOrLow: 160.0,
      swingState: res2412Day1.closingPositions['2412'].swingState,
      rawKbars: loadExitKbars('2412', '2026-12-10'),
    }],
  })
  assert.equal(res2412Day2.events.length, 1)
  assert.equal(res2412Day2.events[0].reason, 'l4_unconditional')
  assert.equal(res2412Day2.events[0].shares, 212)
  assert.equal(res2412Day2.events[0].shares, prodVwap('2026-12-10', '2412').shares)
  assert.equal(res2412Day2.closingPositions['2412'].shares, 0)
  assert.ok(Math.abs(res2412Day2.events[0].rawPrice / prodVwap('2026-12-10', '2412').vwap - 1) <= 0.005)

  // Cases 5, 6, 7: 2376 (157 sh E1), 4763 (0 sh conditional hold, 8932 unfilled), 2412 (0 sh below minTradeValue) on 2026-12-17
  assert.ok(exitFixture.ev4763WaitingCount >= 20)
  const plan1216 = await loadProdPlan('2026-12-16', '2026-12-17')
  const kbars24121217 = exitFixture.kbars['2412_2026-12-17']
    ?? makeSyntheticKbars('2026-12-17', () => ({ open: 173.5, high: 174.0, low: 173.0, close: 173.5 }))

  const res1217 = await replayExitSession({
    tradeDate: '2026-12-17',
    signalDate: '2026-12-16',
    calendar,
    rawTradingConfig,
    rawRiskConfig,
    trancheNav: plan1216.nav_at_decision,
    plan: plan1216,
    positions: [
      {
        symbol: '2376', shares: 157, originalShares: 157,
        entryDate: '2026-12-16', entryPrice: 208.0, entryOrLow: 205.0,
        rawKbars: loadExitKbars('2376', '2026-12-17'),
      },
      {
        symbol: '4763', shares: 1000, originalShares: 1000,
        entryDate: '2026-12-16', entryPrice: 28.6, entryOrLow: 28.0,
        rawKbars: loadExitKbars('4763', '2026-12-17'),
      },
      {
        symbol: '2412', shares: 202, originalShares: 202,
        entryDate: '2026-12-15', entryPrice: 172.0, entryOrLow: 170.0,
        rawKbars: kbars24121217,
      },
    ],
    replacementFills: [{ symbol: '8932', filled: false, fillMs: null, grossValue: 0 }],
  })
  const ev2376 = res1217.events.filter((e) => e.symbol === '2376')
  const ev4763 = res1217.events.filter((e) => e.symbol === '4763')
  const ev2412 = res1217.events.filter((e) => e.symbol === '2412')
  assert.equal(ev2376.length, 1)
  assert.equal(ev2376[0].reason, 'l4_unconditional')
  assert.equal(ev2376[0].shares, 157)
  assert.equal(ev2376[0].shares, prodVwap('2026-12-17', '2376').shares)
  assert.ok(Math.abs(ev2376[0].rawPrice / prodVwap('2026-12-17', '2376').vwap - 1) <= 0.005)
  assert.equal(ev4763.length, 0, '4763 conditional hold when 8932 is unfilled')
  assert.equal(res1217.closingPositions['4763'].shares, 1000)
  assert.equal(ev2412.length, 0, '2412 constraint_excess reduction below minPositionValue -> 0 shares')
  assert.equal(res1217.closingPositions['2412'].shares, 202)

  // M10 mutation: treating 4763 conditional rule as unconditional sells 1000 shares (diverging from prod).
  const mutatedPlanM10 = structuredClone(plan1216)
  mutatedPlanM10.sealed_execution!.exit_rules['4763'] = { mode: 'unconditional', reason: 'mutated_m10' }
  const resM10 = await replayExitSession({
    tradeDate: '2026-12-17',
    signalDate: '2026-12-16',
    calendar,
    rawTradingConfig,
    rawRiskConfig,
    trancheNav: plan1216.nav_at_decision,
    plan: mutatedPlanM10,
    positions: [{
      symbol: '4763', shares: 1000, originalShares: 1000,
      entryDate: '2026-12-16', entryPrice: 28.6, entryOrLow: 28.0,
      rawKbars: loadExitKbars('4763', '2026-12-17'),
    }],
    replacementFills: [{ symbol: '8932', filled: false, fillMs: null, grossValue: 0 }],
  })
  assert.equal(resM10.events[0]?.shares, 1000, 'M10: forcing unconditional must sell 4763')

  // M13 mutation: lowering minPositionValue to 1 NT$ causes 2412 to sell 1 fractional share instead of 0.
  const mutatedCfgM13 = structuredClone(rawTradingConfig)
  mutatedCfgM13.position.minPositionValue = 1
  const resM13 = await replayExitSession({
    tradeDate: '2026-12-17',
    signalDate: '2026-12-16',
    calendar,
    rawTradingConfig: mutatedCfgM13,
    rawRiskConfig,
    trancheNav: plan1216.nav_at_decision,
    plan: plan1216,
    positions: [{
      symbol: '2412', shares: 202, originalShares: 202,
      entryDate: '2026-12-15', entryPrice: 172.0, entryOrLow: 170.0,
      rawKbars: kbars24121217,
    }],
  })
  assert.equal(resM13.events[0]?.shares, 1, 'M13: dropping minShares floor must cause 2412 to sell 1 share')
})

// ─── 3. Unit tests: E2 conditional fill, E3 decay, E4 hard stop, E5 time stop (non-10 H), E7 de-risk ──

test('exit mechanisms: E3 decay at 09:05, E4 hard stop intraday, E5 time stop with custom maxHoldSessions=4 (H=5), E2 replacement fill, E7 portfolio risk + counterfactual plan', async () => {
  const calendar = ['2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-07']

  // E3 decay at 09:05 (plan has E-hat <= 0, NO L4 exit rule so decay owns exit at 09:05).
  const decayPlan = makeMinimalPlan({
    signalDate: '2026-12-02',
    nav: 1_000_000,
    anchorPositions: [{ symbol: '2330', shares: 100 }],
    executionScope: 'counterfactual', // also proves counterfactual plans work in replay without weakening prod guard
    targets: {
      '2330': { weight: 0.1, current_weight: 0.1, locked: false, expected_return_gross: -0.005 },
    },
  })
  assert.throws(() => validateL4PortfolioPlan(decayPlan), /l4_counterfactual_plan_cannot_publish/)

  const decayRes = await replayExitSession({
    tradeDate: '2026-12-03',
    signalDate: '2026-12-02',
    calendar,
    rawTradingConfig: baseTradingConfig(),
    trancheNav: 1_000_000,
    plan: decayPlan,
    positions: [{
      symbol: '2330', shares: 100, originalShares: 100,
      entryDate: '2026-12-01', entryPrice: 1000, entryOrLow: 990,
      priorCloses: [{ date: '2026-12-01', close: 1005 }, { date: '2026-12-02', close: 1002 }],
      rawKbars: makeSyntheticKbars('2026-12-03', (m) => ({
        open: 1000, high: 1005, low: 995, close: m === 5 ? 998 : 1001,
      })),
      adjFactor: 0.5,
    }],
  })
  assert.equal(decayRes.events.length, 1)
  assert.equal(decayRes.events[0].reason, 'ehat_decay')
  assert.equal(decayRes.events[0].minute, '09:05')
  assert.equal(decayRes.events[0].shares, 100)
  assert.equal(decayRes.events[0].rawPrice, 998)
  assert.equal(decayRes.events[0].adjPrice, 499)

  // E4 hard stop intraday (entry on same day at 09:30; drops to 90.0 at 10:15 -> immediate hard_stop).
  const open1203 = Date.parse('2026-12-03T09:00:00+08:00')
  const hardStopRes = await replayExitSession({
    tradeDate: '2026-12-03',
    signalDate: '2026-12-02',
    calendar,
    rawTradingConfig: baseTradingConfig({ swingHardStopPct: -0.10 }),
    trancheNav: 1_000_000,
    plan: null,
    positions: [{
      symbol: '2454', shares: 500, originalShares: 500,
      entryDate: '2026-12-03', entryPrice: 100, entryOrLow: 98,
      entryFillMs: open1203 + 30 * MIN, // 09:30 entry; 09:10 dip below 90 must be ignored!
      rawKbars: makeSyntheticKbars('2026-12-03', (m) => {
        if (m === 10) return { open: 85, high: 85, low: 85, close: 85 } // before entryFillMs
        if (m === 75) return { open: 91, high: 91, low: 89.5, close: 90.0 } // 10:15 hits -10% stop
        return { open: 100, high: 101, low: 99, close: 100 }
      }),
    }],
  })
  assert.equal(hardStopRes.events.length, 1)
  assert.equal(hardStopRes.events[0].reason, 'hard_stop')
  assert.equal(hardStopRes.events[0].minute, '10:15')
  assert.equal(hardStopRes.events[0].rawPrice, 90.0)

  // E5 time stop with non-10 swingMaxHoldSessions = 4 (proving H = maxHold + 1 = 5 is dynamic, NOT hardcoded to 11).
  const timeStopRes = await replayExitSession({
    tradeDate: '2026-12-07', // age = 4 sessions from 2026-12-01
    signalDate: '2026-12-04',
    calendar,
    rawTradingConfig: baseTradingConfig({ swingMaxHoldSessions: 4 }),
    trancheNav: 1_000_000,
    plan: null,
    positions: [{
      symbol: '2317', shares: 1000, originalShares: 1000,
      entryDate: '2026-12-01', entryPrice: 100, entryOrLow: 98,
      priorCloses: [
        { date: '2026-12-01', close: 101 },
        { date: '2026-12-02', close: 102 },
        { date: '2026-12-03', close: 103 },
        { date: '2026-12-04', close: 104 },
      ],
      rawKbars: makeSyntheticKbars('2026-12-07', (m) => ({
        open: 104, high: 105, low: 103, close: m === 264 ? 104.5 : 104,
      })),
    }],
  })
  assert.equal(timeStopRes.meta.exitWindow, 5)
  assert.equal(timeStopRes.meta.exitParams.swingMaxHoldSessions, 4)
  assert.equal(timeStopRes.events.length, 1)
  assert.equal(timeStopRes.events[0].reason, 'time_stop')
  assert.equal(timeStopRes.events[0].minute, '13:24')
  assert.equal(timeStopRes.events[0].rawPrice, 104.5)

  // E2 conditional rotation releases at the exact minute replacement fills.
  const rotPlan = makeMinimalPlan({
    signalDate: '2026-12-02',
    nav: 1_000_000,
    anchorPositions: [{ symbol: '4763', shares: 1000 }],
    targets: {
      '4763': { weight: 0, current_weight: 0.10, locked: false, expected_return_gross: 0.005 },
      '8932': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.02 },
    },
    exitRules: {
      '4763': {
        mode: 'selected_ready_or_filled',
        reason: 'positive_incumbent_conditional_rotation',
        expiry: 'retain_until_next_seal',
        release: 'proportional_v1',
        credits: [{ symbol: '8932', credit_start: 0, credit_end: 100_000 }],
      },
    },
  })
  const rotRes = await replayExitSession({
    tradeDate: '2026-12-03',
    signalDate: '2026-12-02',
    calendar,
    rawTradingConfig: baseTradingConfig(),
    trancheNav: 1_000_000,
    plan: rotPlan,
    positions: [{
      symbol: '4763', shares: 1000, originalShares: 1000,
      entryDate: '2026-12-01', entryPrice: 100, entryOrLow: 98,
      rawKbars: makeSyntheticKbars('2026-12-03', (m) => ({
        open: 100, high: 101, low: 99, close: m === 45 ? 102.5 : 100,
      })),
    }],
    replacementFills: [{
      symbol: '8932', filled: true, fillMs: open1203 + 45 * MIN, grossValue: 100_000,
    }],
  })
  assert.equal(rotRes.events.length, 1)
  assert.equal(rotRes.events[0].reason, 'l4_conditional')
  assert.equal(rotRes.events[0].minute, '09:45')
  assert.equal(rotRes.events[0].shares, 1000)
  assert.equal(rotRes.events[0].rawPrice, 102.5)

  // E7 portfolio risk de-risk + resolvePositionExit arbitration (weakest holding reduced first).
  const riskRes = await replayExitSession({
    tradeDate: '2026-12-03',
    signalDate: '2026-12-02',
    calendar,
    rawTradingConfig: baseTradingConfig(),
    trancheNav: 1_000_000,
    plan: null,
    positions: [
      {
        symbol: '2330', shares: 300, originalShares: 300,
        entryDate: '2026-12-01', entryPrice: 1000, entryOrLow: 980, weakness: 0.1,
        rawKbars: makeSyntheticKbars('2026-12-03', () => ({ open: 1000, high: 1005, low: 995, close: 1000 })),
      },
      {
        symbol: '2603', shares: 2000, originalShares: 2000,
        entryDate: '2026-12-01', entryPrice: 150, entryOrLow: 145, weakness: 0.9,
        rawKbars: makeSyntheticKbars('2026-12-03', () => ({ open: 150, high: 152, low: 148, close: 150 })),
      },
    ],
    portfolioRiskEvents: [{
      minuteMs: open1203 + 20 * MIN, // 09:20: exposure 60% -> target 20% (sell 400k: full 2603 = 300k + 100sh of 2330 = 100k)
      targetExposure: 0.20,
      reason: '[PortfolioRisk] market_risk_red',
    }],
  })
  assert.equal(riskRes.events.length, 2)
  assert.ok(riskRes.events.every((e) => e.reason === 'portfolio_risk' && e.minute === '09:20' && e.selectedOwner === 'portfolio_risk'))
  assert.equal(riskRes.events.find((e) => e.symbol === '2603')?.shares, 2000)
  assert.equal(riskRes.events.find((e) => e.symbol === '2330')?.shares, 100)
  assert.equal(riskRes.closingPositions['2603'].shares, 0)
  assert.equal(riskRes.closingPositions['2330'].shares, 200)
})

// ─── 4. Entry edge cases: allocator_budget_below_min & execution_unknown ─────

test('entry replay: allocator_budget_below_min and execution_unknown fail closed', async () => {
  const kbars = makeSyntheticKbars('2026-12-03', () => ({ open: 100, high: 102, low: 99, close: 101 }))
  const res = await replayEntrySession({
    tradeDate: '2026-12-03',
    previousSession: '2026-12-02',
    rawTradingConfig: baseTradingConfig({ minPositionValue: 30_000 }),
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: kbars },
    targets: [
      {
        symbol: 'SMALL', deltaWeight: 0.02, targetWeight: 0.02, currentWeight: 0, // 20k < 30k
        previousClose: 100, rawKbars: kbars,
      },
      {
        symbol: 'MISSING_BARS', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0,
        previousClose: 100, rawKbars: [],
      },
      {
        symbol: 'MISSING_PC', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0,
        previousClose: null, rawKbars: kbars,
      },
    ],
  })
  assert.equal(res.results.SMALL.status, 'unfilled')
  assert.equal(res.results.SMALL.reason, 'allocator_budget_below_min')
  assert.equal(res.results.MISSING_BARS.status, 'execution_unknown')
  assert.equal(res.results.MISSING_PC.status, 'execution_unknown')
})

// ─── 5. Daily Snapshot (0016) + M6 Tamper Rejection + EXPLAIN SEARCH ─────────

test('paper_execution_params_daily_v1: insert-or-verify, immutability, M6 digest tamper check, fail-closed config, and EXPLAIN SEARCH', async () => {
  const db = new DatabaseSync(':memory:')
  try {
    const ddl = readFileSync(new URL('../../domain-migrations/paper/0017_paper_execution_params_daily.sql', import.meta.url), 'utf8')
    db.exec(ddl)
    const d1 = sqliteD1(db)
    const env = { PAPER_DB: d1, DB: d1, MULTI_D1_ACTIVE_DOMAINS: 'paper', MULTI_D1_STRICT: 'true' } as any
    const cfg = baseTradingConfig({ swingMaxHoldSessions: 12 })

    const first = await recordDailyExecutionParams(env, '2026-12-18', cfg)
    assert.equal(first.status, 'inserted')
    assert.equal(first.meta?.exitWindow, 13)

    // Memoized second call on same DB + date skips write.
    const second = await recordDailyExecutionParams(env, '2026-12-18', cfg)
    assert.equal(second.status, 'memoized')

    // Bypass memo with identical config -> verified.
    const verified = await recordDailyExecutionParams(env, '2026-12-18', cfg, undefined, { bypassMemo: true })
    assert.equal(verified.status, 'verified')
    assert.equal(verified.payloadChecksum, first.payloadChecksum)

    // Bypass memo with different config for same date -> checksum mismatch (insert-or-verify rejects).
    await assert.rejects(
      recordDailyExecutionParams(env, '2026-12-18', baseTradingConfig({ swingMaxHoldSessions: 8 }), undefined, { bypassMemo: true }),
      /paper_execution_params_daily_checksum_mismatch/,
    )

    // Immutable trigger rejects UPDATE.
    assert.throws(
      () => db.prepare("UPDATE paper_execution_params_daily_v1 SET gate_params_digest=? WHERE trade_date='2026-12-18'").run(hex('f')),
      /paper_execution_params_daily_v1_immutable/,
    )

    // M6: tampering with ANY of the 4 digests breaks verifyExecutionParamsSnapshotRow.
    const stored = (await readDailyExecutionParams(d1, '2026-12-18'))!
    assert.equal(await verifyExecutionParamsSnapshotRow(stored), true)
    for (const field of ['gate_params_digest', 'gate_source_digest', 'exit_params_digest', 'exit_source_digest'] as const) {
      assert.equal(
        await verifyExecutionParamsSnapshotRow({ ...stored, [field]: hex('9') }),
        false,
        `M6: mutating ${field} must invalidate payload_checksum`,
      )
    }
    const recomputed = await computeExecutionParamsPayloadChecksum(stored)
    assert.equal(recomputed, stored.payload_checksum)

    // CR r1 必修-2: non-default risk config round-trip (Worker nested storage -> CLI re-parse produces identical digests).
    const nonDefaultRisk = { order: { maxDailyBuyOrders: 3 }, position: { maxPerSector: 3 } }
    const writtenNonDefault = await recordDailyExecutionParams(env, '2026-12-19', cfg, nonDefaultRisk)
    assert.equal(writtenNonDefault.status, 'inserted')
    const storedNonDefault = (await readDailyExecutionParams(d1, '2026-12-19'))!
    const reparsed = await parseExecutionParams(
      JSON.parse(storedNonDefault.raw_config_json),
      JSON.parse(storedNonDefault.risk_params_json),
    )
    assert.equal(reparsed.exitParams.maxDailyBuyOrders, 3)
    assert.equal(reparsed.exitParams.maxPerSector, 3)
    assert.equal(reparsed.gateParamsDigest, storedNonDefault.gate_params_digest)
    assert.equal(reparsed.exitParamsDigest, storedNonDefault.exit_params_digest)

    // Invalid exit config & invalid core swingEntry fail closed; unknown keys & auxiliary fields follow resolveSwingEntryConfig (warning only).
    await assert.rejects(parseExecutionParams({ position: cfg.position, fees: cfg.fees, exit: {} }), /swing_exit_rules_invalid/)
    await assert.rejects(
      parseExecutionParams(baseTradingConfig({ swingEntry: { atrMultiplier: -1 } })),
      /execution_params_swing_entry_invalid/,
    )
    await assert.rejects(
      parseExecutionParams(baseTradingConfig({ swingEntry: { orWindowMinutes: 13 } })),
      /execution_params_swing_entry_invalid/,
    )
    const unknownKnobMeta = await parseExecutionParams(baseTradingConfig({ swingEntry: { unknownKnob: 1 } }))
    assert.equal(unknownKnobMeta.gateParams.atrMultiplier, 1.5)
    const degradedAuxMeta = await parseExecutionParams(baseTradingConfig({ swingEntry: { orTouchToleranceTicks: -1 } }))
    assert.equal(degradedAuxMeta.gateParams.orTouchToleranceTicks, 0)

    // CR r7 F1: prod 9-key position.swingEntry (including signalRecheckMaxRetries & signalRecheckMaxWaitMs)
    // parses cleanly via resolveSwingEntryConfig with zero errors/warnings and writes daily snapshot.
    const prodNineKeySwingEntry = {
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
    const prodNineKeyCfg = baseTradingConfig({ swingEntry: prodNineKeySwingEntry })
    const swingRes = resolveSwingEntryConfig(prodNineKeyCfg as any)
    assert.equal(swingRes.ok, true)
    assert.deepEqual(swingRes.errors, [])
    assert.deepEqual(swingRes.warnings, [])
    assert.deepEqual(swingRes.missingFields, [])
    const prodSnap = await recordDailyExecutionParams(env, '2026-12-20', prodNineKeyCfg)
    assert.equal(prodSnap.status, 'inserted')
    const storedProdSnap = (await readDailyExecutionParams(d1, '2026-12-20'))!
    assert.equal(await verifyExecutionParamsSnapshotRow(storedProdSnap), true)
    const reparsedProdSnap = await parseExecutionParams(
      JSON.parse(storedProdSnap.raw_config_json),
      JSON.parse(storedProdSnap.risk_params_json),
    )
    assert.equal(reparsedProdSnap.gateParamsDigest, storedProdSnap.gate_params_digest)
    assert.equal(reparsedProdSnap.gateParams.firstSignalOffsetMinutes, 20)

    // EXPLAIN QUERY PLAN: PK read must SEARCH with zero SCAN and zero TEMP B-TREE.
    const plan = db.prepare(`EXPLAIN QUERY PLAN ${READ_DAILY_EXECUTION_PARAMS_SQL}`).all('2026-12-18')
      .map((r: any) => String(r.detail))
    assert.ok(plan.some((l) => /\bSEARCH\s+paper_execution_params_daily_v1\b/i.test(l)), `expected SEARCH, got: ${JSON.stringify(plan)}`)
    assert.ok(plan.every((l) => !/\bSCAN\b/i.test(l)), `must never SCAN, got: ${JSON.stringify(plan)}`)
    assert.ok(plan.every((l) => !/\bUSE\s+TEMP\s+B-TREE\b/i.test(l)), `must never USE TEMP B-TREE, got: ${JSON.stringify(plan)}`)
  } finally {
    db.close()
  }
})

// ─── 6. l4PolicySchema exec-aware reward + hac_lag_sessions bounds ───────────

test('l4OpbV3Error accepts execution-aware reward with hac_lag_sessions 0..19 while keeping v2 at 0..10', () => {
  const mkOpb = (reward: string, hacLag: number) => ({
    schema_version: L4_OPB_V3,
    enabled: true,
    reward_window_observations: 60,
    reward_half_life_observations: 20,
    reward,
    family_error_rate: 0.1,
    hac_lag_sessions: hacLag,
    critical_value_simulations: 20_000,
    min_exposure_ratio: 0.5,
    inert_counterfactual: { enabled: false, reference_exposure_cap: null, reference_name_cap: null },
    cutover_warm_start: { enabled: true, max_observations: 60 },
    arms: [{ id: 'base' }, { id: 'ra2_eref', risk_aversion: 2.0 }],
  })
  assert.equal(l4OpbV3Error(mkOpb(L4_OPB_V3_REWARD, 10)), null)
  assert.equal(l4OpbV3Error(mkOpb(L4_OPB_V3_REWARD, 11)), 'hac_lag_sessions')
  assert.equal(l4OpbV3Error(mkOpb(L4_OPB_V3_REWARD_EXEC_AWARE, 10)), null)
  assert.equal(l4OpbV3Error(mkOpb(L4_OPB_V3_REWARD_EXEC_AWARE, 19)), null)
  assert.equal(l4OpbV3Error(mkOpb(L4_OPB_V3_REWARD_EXEC_AWARE, 20)), 'hac_lag_sessions')
})

// ─── 7. Node CLI stdio subprocess test (params, entry, exit, error) ──────────

test('opbExecutionReplayCli stdio protocol: params, entry, exit, and fail-closed error', () => {
  const cliPath = new URL('./opbExecutionReplayCli.ts', import.meta.url).pathname
  const runCli = (payload: unknown) => {
    const proc = spawnSync(process.execPath, ['--import', 'tsx', cliPath], {
      input: JSON.stringify(payload),
      encoding: 'utf8',
    })
    return proc
  }

  // 1) params mode
  const p = runCli({ mode: 'params', rawTradingConfig: baseTradingConfig({ swingMaxHoldSessions: 14 }) })
  assert.equal(p.status, 0, p.stderr)
  const pOut = JSON.parse(p.stdout)
  assert.equal(pOut.ok, true)
  assert.equal(pOut.meta.exitWindow, 15)
  assert.equal(pOut.meta.gateParamsDigest.length, 64)
  assert.equal(pOut.meta.exitParamsDigest.length, 64)
  assert.equal(pOut.meta.gateSourceDigest.length, 64)
  assert.equal(pOut.meta.exitSourceDigest.length, 64)

  // 2) entry mode
  const kbars = makeSyntheticKbars('2026-12-03', () => ({ open: 100, high: 101, low: 99, close: 100 }))
  const e = runCli({
    mode: 'entry',
    tradeDate: '2026-12-03',
    previousSession: '2026-12-02',
    rawTradingConfig: baseTradingConfig(),
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: kbars },
    targets: [{ symbol: '2330', deltaWeight: 0.1, targetWeight: 0.1, currentWeight: 0, previousClose: 100, rawKbars: kbars }],
  })
  assert.equal(e.status, 0, e.stderr)
  const eOut = JSON.parse(e.stdout)
  assert.equal(eOut.ok, true)
  assert.equal(eOut.results['2330'].status, 'unfilled')

  // 3) exit mode
  const x = runCli({
    mode: 'exit',
    tradeDate: '2026-12-03',
    signalDate: '2026-12-02',
    calendar: ['2026-12-01', '2026-12-02', '2026-12-03'],
    rawTradingConfig: baseTradingConfig(),
    trancheNav: 1_000_000,
    plan: null,
    positions: [{
      symbol: '2330', shares: 100, originalShares: 100,
      entryDate: '2026-12-01', entryPrice: 100, entryOrLow: 98,
      rawKbars: makeSyntheticKbars('2026-12-03', (m) => ({
        open: 95, high: 95, low: 89, close: m === 10 ? 89 : 95,
      })),
    }],
  })
  assert.equal(x.status, 0, x.stderr)
  const xOut = JSON.parse(x.stdout)
  assert.equal(xOut.ok, true)
  assert.equal(xOut.events.length, 1)
  assert.equal(xOut.events[0].reason, 'hard_stop')
  assert.equal(xOut.events[0].minute, '09:10')

  // 4) or15 mode (Wei 12/18 AQ Q2(b) single-owner OR15)
  const orReq = runCli({
    mode: 'or15',
    tradeDate: '2026-12-03',
    rawTradingConfig: baseTradingConfig(),
    targets: [{
      symbol: '2330',
      rawKbars: makeSyntheticKbars('2026-12-03', (m) => ({
        open: 100, high: m < 15 ? 103.5 : 110, low: m === 5 ? 97.5 : (m < 15 ? 99 : 90), close: 100,
      })),
    }],
  })
  assert.equal(orReq.status, 0, orReq.stderr)
  const orOut = JSON.parse(orReq.stdout)
  assert.equal(orOut.ok, true)
  assert.equal(orOut.results['2330'].orHigh, 103.5)
  assert.equal(orOut.results['2330'].orLow, 97.5)

  // 5) fail-closed error
  const bad = runCli({ mode: 'params', rawTradingConfig: { exit: {} } })
  assert.notEqual(bad.status, 0)
  const badOut = JSON.parse(bad.stdout)
  assert.equal(badOut.ok, false)
  assert.match(badOut.error, /swing_exit_rules_invalid/)
})

test('Wei AQ Q2(b) OR15 cross-source parity (paper_or_range_v1 vs research kbars) & CR r2 必修-10 corporate action priceAdjustments', async () => {
  const b0 = readGzipJson(B0_FIXTURE_URL)
  const rawTradingConfig = baseTradingConfig()

  // 1) Compare prod paper_or_range_v1 (orLatch) against computeOpeningRangeBatch (SPEC §2.1 single owner)
  // across every real trading day in b0_entry_parity.json.gz (0 skips on CI).
  const byDate = new Map<string, Array<{ symbol: string; latchLow: number; latchHigh: number; rawKbars: S12KbarRow[] }>>()
  for (const [key, latch] of Object.entries<any>(b0.orLatch)) {
    const [tradeDate, symbol] = key.split(':')
    const rawKbars = b0.kbars[`${symbol}_${tradeDate}`]
    if (!rawKbars) continue
    const arr = byDate.get(tradeDate) ?? []
    arr.push({ symbol, latchLow: Number(latch.low), latchHigh: Number(latch.high), rawKbars })
    byDate.set(tradeDate, arr)
  }
  let exactLowMatches = 0
  const documentedDelayedDiffs: string[] = []
  for (const [tradeDate, items] of [...byDate.entries()].sort()) {
    const res = await computeOpeningRangeBatch({
      tradeDate,
      rawTradingConfig,
      targets: items.map((x) => ({ symbol: x.symbol, rawKbars: x.rawKbars })),
    })
    for (const item of items) {
      const calc = res.results[item.symbol]
      assert.ok(calc, `missing computed OR15 for ${tradeDate}:${item.symbol}`)
      if (Math.abs(calc.orLow - item.latchLow) < 1e-6) {
        exactLowMatches += 1
      } else {
        documentedDelayedDiffs.push(`${tradeDate}:${item.symbol}`)
      }
    }
  }
  // 25/26 exact match across 2026-12-04..2026-12-16; only known delayed-open #729 case (2026-12-08:3211) differs.
  assert.equal(exactLowMatches, 25)
  assert.deepEqual(documentedDelayedDiffs, ['2026-12-08:3211'])

  // 2) Corporate action (2-for-1 split effective 2026-12-02, factor=0.5):
  // Raw entry=100, raw OR low=98, raw priorClose(12-01)=100 -> scaled entryPrice=50, entryOrLow=49.
  // With priceAdjustments, 12-01 close*0.5 = 50 > 49 (no ORL) and intraday 48 > 45 (no hard stop).
  const caHold = await replayExitSession({
    tradeDate: '2026-12-03',
    signalDate: '2026-12-02',
    calendar: ['2026-12-01', '2026-12-02', '2026-12-03'],
    rawTradingConfig,
    trancheNav: 1_000_000,
    plan: null,
    positions: [{
      symbol: '2330',
      shares: 1000,
      originalShares: 1000,
      entryDate: '2026-12-01',
      entryPrice: 50,
      entryOrLow: 49,
      priceAdjustments: [{ effectiveDate: '2026-12-02', factor: 0.5 }],
      priorCloses: [{ date: '2026-12-01', close: 100 }, { date: '2026-12-02', close: 50 }],
      rawKbars: makeSyntheticKbars('2026-12-03', () => ({ open: 48, high: 48.5, low: 47.5, close: 48 })),
    }],
  })
  assert.equal(caHold.events.length, 0)
  assert.deepEqual(caHold.closingPositions['2330'].swingState.priceAdjustments, [{ effectiveDate: '2026-12-02', factor: 0.5 }])

  // Intraday drop to 44.9 (<= 50 * 0.90 = 45.0) triggers hard_stop cleanly.
  const caStop = await replayExitSession({
    tradeDate: '2026-12-03',
    signalDate: '2026-12-02',
    calendar: ['2026-12-01', '2026-12-02', '2026-12-03'],
    rawTradingConfig,
    trancheNav: 1_000_000,
    plan: null,
    positions: [{
      symbol: '2330',
      shares: 1000,
      originalShares: 1000,
      entryDate: '2026-12-01',
      entryPrice: 50,
      entryOrLow: 49,
      priceAdjustments: [{ effectiveDate: '2026-12-02', factor: 0.5 }],
      priorCloses: [{ date: '2026-12-01', close: 100 }, { date: '2026-12-02', close: 50 }],
      rawKbars: makeSyntheticKbars('2026-12-03', (m) => ({
        open: 48, high: 48, low: m === 20 ? 44.9 : 47.5, close: m === 20 ? 44.9 : 48,
      })),
    }],
  })
  assert.equal(caStop.events.length, 1)
  assert.equal(caStop.events[0].reason, 'hard_stop')
  assert.equal(caStop.events[0].minute, '09:20')
})

// ─── 8. CR r7 F2: entryConfig parity (atrMultiplier=2) & unsupported flags ───

test('CR r7 F2: OPB replay passes entryConfig into assessSecondBreakout (atrMultiplier=2 matches live) and fails closed on rsBetaAdjusted / backfillCutoff', async () => {
  const tradeDate = '2026-12-03'
  const prevSession = '2026-12-02'
  const open = Date.parse(`${tradeDate}T09:00:00+08:00`)
  const end = open + SWING_LAST_ENTRY_MINUTE_FROM_OPEN * MIN
  const benchKbars = makeSyntheticKbars(tradeDate, () => ({ open: 100, high: 100.2, low: 99.8, close: 100 }))
  // 5m blocks:
  //   0..14 (OR15): [100, 101], close=100.2, TR=1.0 each
  //   15..19 (blk3): high=100.9 (<101, no signal at 09:20), low=100.1, close=100.5, TR=0.8
  //   20..24 (blk4, signal at 09:25): high=102.0 (>=101), low=100.5, close=101.9, TR=1.5
  //     atr5 = (1.0+1.0+1.0+0.8+1.5)/5 = 1.06; delta = 101.9 - 100.2 = 1.7
  //     default atrMultiplier=1.5 -> threshold=1.59 < 1.7 (PASS, first_signal fill at 09:25)
  //     override atrMultiplier=2.0 -> threshold=2.12 > 1.7 (VETO -> weak_waiting, unfilled)
  //   25..end: flat 101.2 (no second breakout above 102.0)
  const stockKbars = makeSyntheticKbars(tradeDate, (m) => {
    if (m < 15) return { open: 100, high: 101, low: 100, close: 100.2, volume: 100 }
    if (m < 20) return { open: 100.2, high: 100.9, low: 100.1, close: 100.5, volume: 100 }
    if (m < 25) return { open: 100.5, high: 102.0, low: 100.5, close: 101.9, volume: 100 }
    return { open: 101.2, high: 101.3, low: 101.1, close: 101.2, volume: 100 }
  })

  const buildLiveInput = (cfg: ReturnType<typeof baseTradingConfig>): SwingEntryInput => {
    const resolved = resolveSwingEntryConfig(cfg as any)
    assert.equal(resolved.ok, true)
    const todayBars = sessionBars(
      stockKbars.map(s12ResearchKbarRowToBar).filter((b): b is NonNullable<typeof b> => b != null),
      tradeDate,
    ).bars
    const benchBars = sessionBars(
      benchKbars.map(s12ResearchKbarRowToBar).filter((b): b is NonNullable<typeof b> => b != null),
      tradeDate,
    ).bars
    return {
      tradeDate,
      nowMs: end + 30_000,
      label: 'start',
      bars: todayBars,
      benchmarkBars: benchBars,
      previousClose: 100,
      benchmarkPreviousClose: 100,
      benchmarkPriorCloses: [{ date: prevSession, close: 100 }],
      previousSession: prevSession,
      quote: { price: 100, observedAtMs: end + 30_000 },
      limitUp: resolveTwEquityPriceBand(100).limitUp ?? Number.NaN,
      maxBuyPrice: normalizeTwLimitPrice(101 * 1.018, 'buy'),
      boughtToday: false,
      alreadyHeld: false,
      planReady: true,
      candidateAllowed: true,
      quoteMaxAgeMs: 10 * MIN,
      entryDeadlineMs: Date.parse(`${tradeDate}T13:20:00+08:00`),
      entryConfig: resolved.values,
    }
  }

  // 1) Default atrMultiplier=1.5 passes and fills at 09:25, matching live assessSecondBreakout.
  const cfgDefault = baseTradingConfig({ swingEntry: { atrMultiplier: 1.5 } })
  const liveDefault = assessSecondBreakout(buildLiveInput(cfgDefault))
  const replayDefault = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgDefault,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [{ symbol: '2330', deltaWeight: 0.1, targetWeight: 0.1, currentWeight: 0, previousClose: 100, rawKbars: stockKbars }],
  })
  assert.equal(liveDefault.status, 'passed')
  assert.equal(replayDefault.results['2330'].status, 'filled')
  assert.equal(replayDefault.results['2330'].evidenceStatus, liveDefault.status)
  assert.equal(replayDefault.results['2330'].firstSignalMs, liveDefault.firstSignalMs)
  assert.equal(replayDefault.results['2330'].triggerMs, liveDefault.triggerMs)
  assert.equal(replayDefault.results['2330'].triggerKind, liveDefault.triggerKind)

  // 2) Override atrMultiplier=2.0 vetoes first signal -> weak_waiting / unfilled, matching live assessSecondBreakout exactly.
  const cfgAtr2 = baseTradingConfig({ swingEntry: { atrMultiplier: 2 } })
  const liveAtr2 = assessSecondBreakout(buildLiveInput(cfgAtr2))
  const replayAtr2 = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgAtr2,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [{ symbol: '2330', deltaWeight: 0.1, targetWeight: 0.1, currentWeight: 0, previousClose: 100, rawKbars: stockKbars }],
  })
  assert.equal(liveAtr2.status, 'weak_waiting')
  assert.equal(replayAtr2.results['2330'].status, 'unfilled')
  assert.equal(replayAtr2.results['2330'].filled, false)
  assert.equal(replayAtr2.results['2330'].evidenceStatus, liveAtr2.status)
  assert.equal(replayAtr2.results['2330'].firstSignalMs, liveAtr2.firstSignalMs)
  assert.equal(replayAtr2.results['2330'].triggerMs, liveAtr2.triggerMs ?? null)
  assert.equal(replayAtr2.results['2330'].triggerKind, liveAtr2.triggerKind ?? null)
  assert.equal(replayAtr2.results['2330'].reason, liveAtr2.reason)

  // 3) rsBetaAdjusted=true -> exec_unavailable with explicit reason (never silently runs with defaults).
  const replayBeta = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: baseTradingConfig({ swingEntry: { rsBetaAdjusted: true } }),
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [{ symbol: '2330', deltaWeight: 0.1, targetWeight: 0.1, currentWeight: 0, previousClose: 100, rawKbars: stockKbars }],
  })
  assert.equal(replayBeta.results['2330'].status, 'exec_unavailable')
  assert.equal(replayBeta.results['2330'].filled, false)
  assert.equal(replayBeta.results['2330'].reason, 'exec_unavailable:rs_beta_adjusted_unsupported')

  // 4) backfillCutoff !== null without plan -> exec_unavailable with explicit reason (never silently ignores backfillCutoff).
  const replayBackfillNoPlan = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: baseTradingConfig({ swingEntry: { backfillCutoff: '10:30' } }),
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [{ symbol: '2330', deltaWeight: 0.1, targetWeight: 0.1, currentWeight: 0, previousClose: 100, rawKbars: stockKbars }],
  })
  assert.equal(replayBackfillNoPlan.results['2330'].status, 'exec_unavailable')
  assert.equal(replayBackfillNoPlan.results['2330'].filled, false)
  assert.equal(replayBackfillNoPlan.results['2330'].reason, 'exec_unavailable:backfill_plan_missing')

  // 5) backfillCutoff !== null with invalid plan -> exec_unavailable:backfill_plan_invalid.
  const replayBackfillBadPlan = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: baseTradingConfig({ swingEntry: { backfillCutoff: '10:30' } }),
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [{ symbol: '2330', deltaWeight: 0.1, targetWeight: 0.1, currentWeight: 0, previousClose: 100, rawKbars: stockKbars }],
    plan: { schema_version: 'invalid' } as any,
  })
  assert.equal(replayBackfillBadPlan.results['2330'].status, 'exec_unavailable')
  assert.equal(replayBackfillBadPlan.results['2330'].filled, false)
  assert.equal(replayBackfillBadPlan.results['2330'].reason, 'exec_unavailable:backfill_plan_invalid')
})

// ─── 9. Card #993: Intraday backfillCutoff parity with prod selectL4InPlanBackfills ───

function makeBackfillReplayPlan(
  signalDate: string,
  overrides?: Partial<L4PortfolioPlan>,
): L4PortfolioPlan {
  return validateL4PortfolioPlan({
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    execution_scope: 'paper',
    account_id: 1,
    signal_date: signalDate,
    plan_id: hex('2'),
    parent_plan_id: null,
    policy_identity: hex('b'),
    model_checksum: hex('c'),
    nav_at_decision: 1_000_000,
    account_anchor: {
      order_watermark: 0,
      cash: 1_000_000,
      positions: [],
      settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 },
    },
    weights: { '2330': 0.10, '2454': 0.10, '2317': 0, '2308': 0, '2303': 0, '2881': 0 },
    targets: {
      '2330': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2454': { weight: 0.10, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2317': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.002 }, // <= roundTripCost
      '2308': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.05 }, // excluded_pairs with active 2454
      '2303': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.04 }, // highest valid backup
      '2881': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.035 }, // second valid backup
    },
    constraints: {
      exposure_cap: 0.45,
      name_cap: 0.12,
      min_weight: 0.03,
      max_positions: 2,
      excluded_pairs: [['2454', '2308']],
    },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: 6,
      preselection: false,
    },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
    ...overrides,
  })
}

/** Strong breakout on 5-minute block ending at minute offset `breakoutEndMin` (e.g. 25 -> 09:25, 90 -> 10:30, 120 -> 11:00). */
function makeBreakoutKbarsAtMinute(tradeDate: string, breakoutEndMin: number | null, fillPriceAfter = 101.2): S12KbarRow[] {
  return makeSyntheticKbars(tradeDate, (m) => {
    // OR15 [0..14]: high=101.0, low=100.0, close=100.2, TR=1.0
    if (m < 15) return { open: 100.0, high: 101.0, low: 100.0, close: 100.2, volume: 100 }
    if (breakoutEndMin !== null && m >= breakoutEndMin - 5 && m < breakoutEndMin) {
      // Strong 5m breakout block: high=102.0 >= ORH=101.0, close=101.9 (delta=1.7 > 1.5*atr5)
      return { open: 100.5, high: 102.0, low: 100.5, close: 101.9, volume: 200 }
    }
    if (breakoutEndMin !== null && m >= breakoutEndMin) {
      // Below maxBuyPrice = normalize(101 * 1.018) = 102.5 so recovery passes cleanly
      return { open: fillPriceAfter, high: fillPriceAfter + 0.1, low: fillPriceAfter - 0.1, close: fillPriceAfter, volume: 100 }
    }
    // Below ORH=101.0 (waiting, no signal)
    return { open: 100.2, high: 100.8, low: 100.1, close: 100.4, volume: 100 }
  })
}

test('Card #993 Case 1, 2, 3, and OFF bit-for-bit parity vs prod selectL4InPlanBackfills', async () => {
  const tradeDate = '2026-12-03'
  const prevSession = '2026-12-02'
  const cutoffStr = '10:30'
  const cutoffMs = Date.parse(`${tradeDate}T${cutoffStr}:00+08:00`)
  const benchKbars = makeSyntheticKbars(tradeDate, () => ({ open: 100, high: 100.2, low: 99.8, close: 100, volume: 100 }))
  const plan = makeBackfillReplayPlan(prevSession)
  const baseReview = await sealDailyReview({
    plan,
    tradeDate,
    contextHash: '0'.repeat(64),
    nowMs: Date.parse(`${tradeDate}T00:00:00+08:00`),
    restrictions: [],
  })
  const cfgOn = baseTradingConfig({ swingEntry: { backfillCutoff: cutoffStr } })
  const cfgOff = baseTradingConfig({ swingEntry: { backfillCutoff: null } })
  const feeLegs = decisionFees((cfgOn as any).fees)
  const roundTripCost = feeLegs.buy_cost + feeLegs.sell_cost

  const neverBreaksOut = makeBreakoutKbarsAtMinute(tradeDate, null)
  const breaksAt0925 = makeBreakoutKbarsAtMinute(tradeDate, 25, 101.2)
  const breaksAt1030 = makeBreakoutKbarsAtMinute(tradeDate, 90, 101.3)
  const breaksAt1035 = makeBreakoutKbarsAtMinute(tradeDate, 95, 101.4)
  const breaksAt1100 = makeBreakoutKbarsAtMinute(tradeDate, 120, 101.5)

  // ── Case 1: Backfill succeeds (donor 2330 has no signal by 10:30; backup 2303 broke out at 09:25) ──
  // 2317 rejected (E-hat <= cost), 2308 rejected (excluded_pairs with active 2454), 2303 beats 2881 on E-hat.
  const prodCase1 = selectL4InPlanBackfills({
    plan,
    review: baseReview,
    tradeDate,
    nowMs: cutoffMs,
    backfillCutoff: cutoffStr,
    roundTripCost,
    donorSymbolsWithoutFirstSignal: new Set(['2330']),
    candidatesWithFirstSignal: new Set(['2317', '2308', '2303', '2881']),
    activePositionSymbols: new Set(),
    maxPositions: 5,
  })
  assert.equal(prodCase1.length, 1)
  assert.equal(prodCase1[0].fromSymbol, '2330')
  assert.equal(prodCase1[0].toSymbol, '2303')
  assert.equal(prodCase1[0].weight, 0.10)

  const replayCase1 = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgOn,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: neverBreaksOut },
      { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt0925 },
    ],
    plan,
    backfillCandidates: [
      { symbol: '2317', previousClose: 100, rawKbars: breaksAt0925 },
      { symbol: '2308', previousClose: 100, rawKbars: breaksAt0925 },
      { symbol: '2303', previousClose: 100, rawKbars: breaksAt0925 },
      { symbol: '2881', previousClose: 100, rawKbars: breaksAt0925 },
    ],
  })
  assert.deepEqual(replayCase1.backfills, prodCase1, 'Case 1: replay backfills must equal prod selectL4InPlanBackfills')
  assert.equal(replayCase1.results['2330'].status, 'unfilled')
  assert.equal(replayCase1.results['2330'].filled, false)
  assert.equal(replayCase1.results['2330'].reason, 'l4_in_plan_backfilled')
  assert.equal(replayCase1.results['2454'].status, 'filled')
  assert.equal(replayCase1.results['2454'].fillMinute, '09:25')
  // CRITICAL: promoted backup 2303 had firstSignalMs=09:25, but CANNOT fill before cutoff 10:30!
  assert.equal(replayCase1.results['2303'].status, 'filled')
  assert.equal(replayCase1.results['2303'].filled, true)
  assert.equal(replayCase1.results['2303'].firstSignalMs, Date.parse(`${tradeDate}T09:25:00+08:00`))
  assert.equal(replayCase1.results['2303'].fillMinute, '10:30')
  assert.equal(replayCase1.results['2303'].fillMs, cutoffMs)
  assert.equal(replayCase1.results['2303'].fillPrice, 101.2)
  assert.equal(replayCase1.results['2881'], undefined)
  assert.equal(replayCase1.results['2308'], undefined)
  // Sealed executionReview matches prod applyBackfillsToDailyReview and prevents spurious l4_unconditional exit on 2303.
  const prodReview1 = await applyBackfillsToDailyReview({
    plan,
    previous: baseReview,
    tradeDate,
    nowMs: cutoffMs,
    transfers: prodCase1,
  })
  assert.deepEqual(replayCase1.executionReview, prodReview1)
  const exitWithReview = await replayExitSession({
    tradeDate,
    signalDate: prevSession,
    calendar: [prevSession, tradeDate],
    rawTradingConfig: cfgOn,
    trancheNav: 1_000_000,
    plan: { ...plan, execution_review: replayCase1.executionReview },
    positions: [{
      symbol: '2303',
      shares: 988,
      originalShares: 988,
      entryDate: tradeDate,
      entryPrice: 101.2,
      entryOrLow: 100.0,
      entryFillMs: cutoffMs,
      rawKbars: breaksAt0925,
    }],
  })
  assert.equal(exitWithReview.events.length, 0, 'Promoted backup 2303 must be held under sealed execution_review (no false l4_unconditional sell)')
  const exitWithoutReview = await replayExitSession({
    tradeDate,
    signalDate: prevSession,
    calendar: [prevSession, tradeDate],
    rawTradingConfig: cfgOn,
    trancheNav: 1_000_000,
    plan,
    positions: [{
      symbol: '2303',
      shares: 988,
      originalShares: 988,
      entryDate: tradeDate,
      entryPrice: 101.2,
      entryOrLow: 100.0,
      entryFillMs: cutoffMs,
      rawKbars: breaksAt0925,
    }],
  })
  assert.equal(exitWithoutReview.events.length, 1, 'Sanity check: without execution_review, 2303 (weight=0 in raw plan) would be sold immediately')
  assert.equal(exitWithoutReview.events[0].reason, 'l4_unconditional')

  // ── Case 2: No valid reserve found -> original donor 2330 keeps waiting and fills at 11:00! ──
  // 2303 breaks out at 10:35 (> cutoff 10:30), 2308 is excluded_pair with 2454, 2317 E-hat <= cost.
  const prodCase2 = selectL4InPlanBackfills({
    plan,
    review: baseReview,
    tradeDate,
    nowMs: cutoffMs,
    backfillCutoff: cutoffStr,
    roundTripCost,
    donorSymbolsWithoutFirstSignal: new Set(['2330']),
    candidatesWithFirstSignal: new Set(['2317', '2308']), // 2303 had no signal <= 10:30
    activePositionSymbols: new Set(),
    maxPositions: 5,
  })
  assert.deepEqual(prodCase2, [])

  const replayCase2 = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgOn,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt1100 },
      { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt0925 },
    ],
    plan,
    backfillCandidates: [
      { symbol: '2317', previousClose: 100, rawKbars: breaksAt0925 },
      { symbol: '2308', previousClose: 100, rawKbars: breaksAt0925 },
      { symbol: '2303', previousClose: 100, rawKbars: breaksAt1035 }, // after 10:30 cutoff -> ineligible!
    ],
  })
  assert.deepEqual(replayCase2.backfills, prodCase2, 'Case 2: no valid reserve -> backfills must be [] matching prod')
  assert.equal(replayCase2.executionReview, undefined)
  assert.equal(replayCase2.results['2330'].status, 'filled', 'Case 2: original target 2330 must keep waiting and fill at 11:00')
  assert.equal(replayCase2.results['2330'].filled, true)
  assert.equal(replayCase2.results['2330'].fillMinute, '11:00')
  assert.equal(replayCase2.results['2330'].fillPrice, 101.5)
  assert.equal(replayCase2.results['2303'], undefined)

  // ── Case 3: Original target 2330 gets a strong breakout at 11:00 AFTER backfill already transferred weight to 2303 ──
  // 2330 MUST stay cancelled (unfilled, l4_in_plan_backfilled) and MUST NOT fill at 11:00!
  const replayCase3 = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgOn,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt1100 },
      { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt0925 },
    ],
    plan,
    backfillCandidates: [
      { symbol: '2303', previousClose: 100, rawKbars: breaksAt0925 },
    ],
  })
  assert.deepEqual(replayCase3.backfills, prodCase1, 'Case 3: replay backfills must match prod selectL4InPlanBackfills')
  assert.equal(replayCase3.results['2330'].status, 'unfilled', 'Case 3: backfilled-out donor 2330 MUST NOT fill on late 11:00 signal')
  assert.equal(replayCase3.results['2330'].filled, false)
  assert.equal(replayCase3.results['2330'].fillMs, null)
  assert.equal(replayCase3.results['2330'].fillPrice, null)
  assert.equal(replayCase3.results['2330'].reason, 'l4_in_plan_backfilled')
  assert.equal(replayCase3.results['2303'].status, 'filled')
  assert.equal(replayCase3.results['2303'].fillMinute, '10:30')

  // ── Case 3b: Donor breaks out AT exact cutoff 10:30 -> NOT eligible donor (matches prod R7) ──
  const replayAtCutoff = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgOn,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt1030 },
      { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt0925 },
    ],
    plan,
    backfillCandidates: [
      { symbol: '2303', previousClose: 100, rawKbars: breaksAt0925 },
    ],
  })
  assert.deepEqual(replayAtCutoff.backfills, [], 'Donor with firstSignalMs === cutoffMs must NOT be backfilled out')
  assert.equal(replayAtCutoff.results['2330'].status, 'filled')
  assert.equal(replayAtCutoff.results['2330'].fillMinute, '10:30')
  assert.equal(replayAtCutoff.results['2303'], undefined)

  // ── Case 3c: Multi-donor priority (2 donors without signal, 1 valid backup -> higher-weight donor transfers, lower keeps waiting) ──
  const multiDonorPlan = makeBackfillReplayPlan(prevSession, {
    weights: { '2330': 0.11, '2454': 0.08, '2303': 0 },
    targets: {
      '2330': { weight: 0.11, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2454': { weight: 0.08, current_weight: 0, locked: false, expected_return_gross: 0.03 },
      '2303': { weight: 0, current_weight: 0, locked: false, expected_return_gross: 0.04 },
    },
    constraints: { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 2 },
    proof: {
      within_tolerance: true,
      absolute_objective_gap: 0,
      tolerance: 1e-8,
      evaluated_candidate_count: 3,
      preselection: false,
    },
  })
  const multiReview = await sealDailyReview({
    plan: multiDonorPlan,
    tradeDate,
    contextHash: '0'.repeat(64),
    nowMs: Date.parse(`${tradeDate}T00:00:00+08:00`),
    restrictions: [],
  })
  const prodMulti = selectL4InPlanBackfills({
    plan: multiDonorPlan,
    review: multiReview,
    tradeDate,
    nowMs: cutoffMs,
    backfillCutoff: cutoffStr,
    roundTripCost,
    donorSymbolsWithoutFirstSignal: new Set(['2330', '2454']),
    candidatesWithFirstSignal: new Set(['2303']),
    activePositionSymbols: new Set(),
    maxPositions: 5,
  })
  const replayMulti = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgOn,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.11, targetWeight: 0.11, currentWeight: 0, previousClose: 100, rawKbars: breaksAt1100 },
      { symbol: '2454', deltaWeight: 0.08, targetWeight: 0.08, currentWeight: 0, previousClose: 100, rawKbars: breaksAt1100 },
    ],
    plan: multiDonorPlan,
    backfillCandidates: [
      { symbol: '2303', previousClose: 100, rawKbars: breaksAt0925 },
    ],
  })
  assert.deepEqual(replayMulti.backfills, prodMulti)
  assert.equal(replayMulti.results['2330'].reason, 'l4_in_plan_backfilled')
  assert.equal(replayMulti.results['2330'].filled, false)
  assert.equal(replayMulti.results['2454'].filled, true, 'Lower-weight donor 2454 had no backup left -> keeps waiting and fills at 11:00')
  assert.equal(replayMulti.results['2454'].fillMinute, '11:00')
  assert.equal(replayMulti.results['2303'].filled, true)
  assert.equal(replayMulti.results['2303'].fillMinute, '10:30')

  // ── Case 3d: Promoted backup is weak_waiting at cutoff (firstSignalMs=09:25), then second breakout at 11:15 -> fills at 11:15 ──
  const weakThenSecondAt1115 = makeSyntheticKbars(tradeDate, (m) => {
    // OR15 [0..14]: wide [99.0, 101.0], TR=2.0 -> atr5=2.0, threshold=3.0
    if (m < 15) return { open: 100.0, high: 101.0, low: 99.0, close: 100.0, volume: 100 }
    // 09:20..09:24 (blk4, signal at 09:25): touches ORH=101.0, delta=1.1 < 3.0 -> weak_waiting at 09:25!
    if (m >= 20 && m < 25) return { open: 100.0, high: 101.2, low: 100.0, close: 101.1, volume: 150 }
    // 11:10..11:14 (m=130..134, signal at 11:15): tight prior blocks (TR=0.2) then surge close=102.2 > priorHigh=101.2, delta=2.1 > 1.5*atr5 -> second_breakout!
    if (m >= 130 && m < 135) return { open: 100.5, high: 102.3, low: 100.5, close: 102.2, volume: 300 }
    if (m >= 135) return { open: 102.0, high: 102.1, low: 101.9, close: 102.0, volume: 100 }
    return { open: 100.0, high: 100.2, low: 100.0, close: 100.1, volume: 100 }
  })
  const replayWeakSecond = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgOn,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: neverBreaksOut },
      { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt0925 },
    ],
    plan,
    backfillCandidates: [
      { symbol: '2303', previousClose: 100, rawKbars: weakThenSecondAt1115 },
    ],
  })
  assert.equal(replayWeakSecond.backfills?.length, 1)
  assert.equal(replayWeakSecond.backfills?.[0].toSymbol, '2303')
  assert.equal(replayWeakSecond.results['2303'].status, 'filled')
  assert.equal(replayWeakSecond.results['2303'].reason, 'second_breakout')
  assert.equal(replayWeakSecond.results['2303'].firstSignalMs, Date.parse(`${tradeDate}T09:25:00+08:00`))
  assert.equal(replayWeakSecond.results['2303'].fillMinute, '11:15')

  // ── Case 4: backfillCutoff OFF (null) -> bit-for-bit identical output (no extra keys, ignores plan/candidates) ──
  const replayOffWithoutPlan = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgOff,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt1100 },
      { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt0925 },
    ],
  })
  const replayOffWithPlan = await replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: cfgOff,
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt1100 },
      { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: breaksAt0925 },
    ],
    plan,
    backfillCandidates: [
      { symbol: '2303', previousClose: 100, rawKbars: breaksAt0925 },
    ],
  })
  assert.equal('backfills' in replayOffWithoutPlan, false)
  assert.equal('executionReview' in replayOffWithoutPlan, false)
  assert.equal('backfills' in replayOffWithPlan, false)
  assert.equal('executionReview' in replayOffWithPlan, false)
  assert.equal(JSON.stringify(replayOffWithPlan), JSON.stringify(replayOffWithoutPlan), 'OFF mode must be bit-for-bit identical')
  // Case 2 (ON with no reserve) also produces identical target results for 2330 and 2454 as OFF mode!
  assert.deepEqual(replayCase2.results, replayOffWithoutPlan.results, 'Case 2 (no reserve) must match OFF target results identically')
})

test('Card #993 缺資料：會被選上的後備股沒有分 K 或前收 -> exec_unavailable；排不上的缺了不影響', async () => {
  const tradeDate = '2026-12-03'
  const prevSession = '2026-12-02'
  const benchKbars = makeSyntheticKbars(tradeDate, () => ({ open: 100, high: 100.2, low: 99.8, close: 100, volume: 100 }))
  const early = makeBreakoutKbarsAtMinute(tradeDate, 25, 101.2)
  const late = makeBreakoutKbarsAtMinute(tradeDate, 120, 101.5)
  const run = (backfillCandidates: Array<{ symbol: string; previousClose: number | null; rawKbars: S12KbarRow[] }>) => replayEntrySession({
    tradeDate,
    previousSession: prevSession,
    rawTradingConfig: baseTradingConfig({ swingEntry: { backfillCutoff: '10:30' } }),
    nav: 1_000_000,
    benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
    targets: [
      { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: late },
      { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: early },
    ],
    plan: makeBackfillReplayPlan(prevSession),
    backfillCandidates,
  })
  const best = { symbol: '2303', previousClose: 100, rawKbars: early }
  const second = { symbol: '2881', previousClose: 100, rawKbars: early }
  // The best-ranked backup has no bars / no previous close: promoting the runner-up would be a guess.
  for (const broken of [{ ...best, rawKbars: [] }, { ...best, previousClose: null }]) {
    const out = await run([broken, second])
    assert.equal(out.backfills, undefined)
    assert.equal(out.executionReview, undefined)
    for (const sym of ['2330', '2454']) {
      assert.equal(out.results[sym].status, 'exec_unavailable')
      assert.equal(out.results[sym].reason, 'exec_unavailable:backfill_candidate_data_missing:2303')
    }
    assert.equal(out.results['2881'], undefined)
  }
  // The runner-up, an excluded pair (2308) and an E-hat below cost (2317) cannot win: their gaps never block the day.
  const full = await run([best, second])
  const harmless = await run([
    best,
    { ...second, rawKbars: [] },
    { symbol: '2308', previousClose: 100, rawKbars: [] },
    { symbol: '2317', previousClose: 100, rawKbars: [] },
  ])
  assert.equal(JSON.stringify(harmless), JSON.stringify(full))
  assert.equal(full.backfills?.[0].toSymbol, '2303')
})

test('Card #993 持股、禁買清單、名額上限都要傳進 prod 選股函式', async () => {
  const tradeDate = '2026-12-03'
  const prevSession = '2026-12-02'
  const benchKbars = makeSyntheticKbars(tradeDate, () => ({ open: 100, high: 100.2, low: 99.8, close: 100, volume: 100 }))
  const early = makeBreakoutKbarsAtMinute(tradeDate, 25, 101.2)
  const run = async (extra: { blockedSymbols?: string[]; activePositionSymbols?: string[] }, maxPositions = 5) => {
    const cfg = baseTradingConfig({ swingEntry: { backfillCutoff: '10:30' } }) as any
    const out = await replayEntrySession({
      tradeDate,
      previousSession: prevSession,
      rawTradingConfig: { ...cfg, position: { ...cfg.position, maxPositions } },
      nav: 1_000_000,
      benchmark: { symbol: '0050', previousClose: 100, rawKbars: benchKbars },
      targets: [
        { symbol: '2330', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: makeBreakoutKbarsAtMinute(tradeDate, null) },
        { symbol: '2454', deltaWeight: 0.10, targetWeight: 0.10, currentWeight: 0, previousClose: 100, rawKbars: early },
      ],
      plan: makeBackfillReplayPlan(prevSession, { constraints: { exposure_cap: 0.45, name_cap: 0.12, min_weight: 0.03, max_positions: 5 } }),
      backfillCandidates: ['2303', '2881'].map((symbol) => ({ symbol, previousClose: 100, rawKbars: early })),
      ...extra,
    })
    return out.backfills?.map((b) => b.toSymbol)
  }
  assert.deepEqual(await run({}), ['2303'])
  assert.deepEqual(await run({ blockedSymbols: ['2303'] }), ['2881'])
  assert.deepEqual(await run({ activePositionSymbols: ['2303'] }), ['2881'])
  // Two names held outside the plan already use the account's slots: 2454 + backup + 2 held > maxPositions.
  assert.deepEqual(await run({ activePositionSymbols: ['1101', '1102'] }, 4), ['2303'])
  assert.deepEqual(await run({ activePositionSymbols: ['1101', '1102'] }, 3), [])
})
