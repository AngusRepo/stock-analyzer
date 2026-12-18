import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { existsSync, readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import type { L4PortfolioPlan } from './l4PortfolioPlan'
import { validateL4PortfolioPlan } from './l4PortfolioPlan'
import {
  L4_OPB_V3,
  L4_OPB_V3_REWARD,
  L4_OPB_V3_REWARD_EXEC_AWARE,
  l4OpbV3Error,
} from './l4PolicySchema'
import {
  replayEntrySession,
  replayExitSession,
  sessionBars,
  type ExitReplayPositionInput,
} from './opbExecutionReplay'
import { sealDailyReview } from './paperDailyPlan'
import {
  computeExecutionParamsPayloadChecksum,
  parseExecutionParams,
  READ_DAILY_EXECUTION_PARAMS_SQL,
  readDailyExecutionParams,
  recordDailyExecutionParams,
  verifyExecutionParamsSnapshotRow,
} from './paperExecutionParamsDaily'
import { s12KbarRowToBar, s12ResearchKbarRowToBar, type S12KbarRow } from './s12ResearchKbarParser'

const REPLAY249_DIR = '/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/why-1218/replay249'
const OPB_EXEC_DIR = '/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/opb-exec-1218'
const HAS_EXTERNAL_FIXTURES = existsSync(resolve(REPLAY249_DIR, 'universe.json'))
  && existsSync(resolve(OPB_EXEC_DIR, 'raw/exit_rules.json'))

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

test('B0 32/32 entry parity vs replay_rows_flatopen.json (plus M1 flat-open, M5 chase, M8 research -60s)', async (t) => {
  if (!HAS_EXTERNAL_FIXTURES) {
    t.skip('External scratch fixtures not present in this environment')
    return
  }

  const PREV: Record<string, string> = {
    '2026-12-02': '2026-12-01',
    '2026-12-03': '2026-12-02',
    '2026-12-04': '2026-12-03',
    '2026-12-07': '2026-12-04',
    '2026-12-08': '2026-12-07',
    '2026-12-09': '2026-12-08',
    '2026-12-10': '2026-12-09',
    '2026-12-11': '2026-12-10',
    '2026-12-14': '2026-12-11',
    '2026-12-15': '2026-12-14',
    '2026-12-16': '2026-12-15',
    '2026-12-17': '2026-12-16',
  }

  const universe = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'universe.json'), 'utf8'))
  const expectedB0 = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'replay_rows_flatopen.json'), 'utf8')).arms.B0 as any[]
  const rawTradingConfig = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'raw/kv_trading_config.json'), 'utf8'))
  const rawRiskConfig = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'raw/kv_trading_risk_config.json'), 'utf8'))
  const dailyRows = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'raw/daily.json'), 'utf8'))[0].results as Array<{ s: string; d: string; c: number }>
  const prodItd = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'raw/prod_itd.json'), 'utf8'))[0].results as Array<{ d: string; s: string; pc: number }>
  const orLatchRows = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'raw/or_latch.json'), 'utf8'))[0].results as Array<{ d: string; s: string; h: number; l: number }>

  const closeMap = new Map<string, number>(dailyRows.map((r) => [`${r.s}:${r.d}`, r.c]))
  const prodPcMap = new Map<string, number>(prodItd.map((r) => [`${r.d}:${r.s}`, r.pc]))
  const latchMap = new Map<string, { high: number; low: number }>(orLatchRows.map((r) => [`${r.d}:${r.s}`, { high: r.h, low: r.l }]))
  const loadKbars = (sym: string, td: string): S12KbarRow[] =>
    JSON.parse(readFileSync(resolve(REPLAY249_DIR, `raw/kbars/${sym}_${td}.json`), 'utf8')).data ?? []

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
    const dayInfo = universe.days[td]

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
      nav: Math.max(Number(dayInfo.nav), 1_000_000), // ensure minPositionValue doesn't mask B0 pure-gate comparison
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
      nav: Math.max(Number(dayInfo.nav), 1_000_000),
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

test('7/7 prod exit parity vs opb-exec-1218 fixtures (exact date, reason, shares, price within +-0.5%, plus M9/M10/M13)', async (t) => {
  if (!HAS_EXTERNAL_FIXTURES) {
    t.skip('External scratch fixtures not present in this environment')
    return
  }

  const rawTradingConfig = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'raw/kv_trading_config.json'), 'utf8'))
  const rawRiskConfig = JSON.parse(readFileSync(resolve(REPLAY249_DIR, 'raw/kv_trading_risk_config.json'), 'utf8'))
  const exitRulesRows = JSON.parse(readFileSync(resolve(OPB_EXEC_DIR, 'raw/exit_rules.json'), 'utf8'))[0].results as Array<{ signal_date: string; plan_id: string; er: string }>
  const sellsRows = JSON.parse(readFileSync(resolve(OPB_EXEC_DIR, 'raw/sells_since1022.json'), 'utf8'))[0].results as Array<{ d: string; symbol: string; shares: number; price: number; r: string }>
  const ev4763Rows = JSON.parse(readFileSync(resolve(OPB_EXEC_DIR, 'raw/ev4763.json'), 'utf8'))[0].results as Array<{ symbol: string; reason: string; d: string }>

  const exitRulesByDate = new Map(exitRulesRows.map((r) => [r.signal_date, JSON.parse(r.er)]))
  const loadExitKbars = (sym: string, td: string): S12KbarRow[] =>
    JSON.parse(readFileSync(resolve(OPB_EXEC_DIR, `raw/kbars/${sym}_${td}.json`), 'utf8')).data ?? []
  const loadProdPlan = async (signalDate: string, tradeDate: string) => {
    const row = JSON.parse(readFileSync(resolve(REPLAY249_DIR, `raw/plan_${signalDate}.json`), 'utf8'))[0].results[0]
    const rawTargets = JSON.parse(row.t) as Record<string, any>
    const anchor = JSON.parse(row.aa)
    const constraints = JSON.parse(row.c)
    const exitRules = exitRulesByDate.get(signalDate) ?? {}
    const targets: L4PortfolioPlan['targets'] = {}
    const weights: Record<string, number> = {}
    for (const [sym, val] of Object.entries(rawTargets)) {
      targets[sym] = {
        weight: val.weight,
        current_weight: val.current_weight,
        locked: Boolean(val.locked),
        expected_return_gross: val.expected_return_gross ?? null,
      }
      weights[sym] = val.weight
    }
    const plan: L4PortfolioPlan & { r33_projection?: Record<string, unknown> } = {
      schema_version: 'l4-portfolio-plan-v1',
      owner: 'l4_distribution',
      account_id: 1,
      signal_date: signalDate,
      parent_plan_id: null,
      plan_id: row.plan_id,
      policy_identity: hex('b'),
      model_checksum: hex('c'),
      nav_at_decision: Number(row.nav),
      execution_scope: 'paper',
      account_anchor: anchor,
      weights,
      targets,
      constraints,
      proof: {
        within_tolerance: true,
        absolute_objective_gap: 0,
        tolerance: 1e-8,
        evaluated_candidate_count: Object.keys(targets).length,
        preselection: false,
      },
      opb: { enabled: true, status: 'learned_policy', arm_id: 'base' },
      sealed_execution: {
        schema_version: 'l4-sealed-execution-v1',
        rotation_mode: 'selected_ready_or_filled',
        expiry: 'retain_until_next_seal',
        exit_rules: exitRules,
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
  assert.ok(ev4763Rows.length >= 20 && ev4763Rows.every((r) => r.symbol === '4763' && r.reason === 'l4_rotation_waiting_selected_leg'))
  const plan1216 = await loadProdPlan('2026-12-16', '2026-12-17')
  const kbars24121217 = existsSync(resolve(OPB_EXEC_DIR, 'raw/kbars/2412_2026-12-17.json'))
    ? loadExitKbars('2412', '2026-12-17')
    : makeSyntheticKbars('2026-12-17', () => ({ open: 173.5, high: 174.0, low: 173.0, close: 173.5 }))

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

    // Invalid exit config & invalid swingEntry fail closed.
    await assert.rejects(parseExecutionParams({ position: cfg.position, fees: cfg.fees, exit: {} }), /swing_exit_rules_invalid/)
    await assert.rejects(
      parseExecutionParams(baseTradingConfig({ swingEntry: { unknownKnob: 1 } })),
      /execution_params_swing_entry_invalid:unknown_key/,
    )
    await assert.rejects(
      parseExecutionParams(baseTradingConfig({ swingEntry: { orTouchToleranceTicks: -1 } })),
      /execution_params_swing_entry_invalid:orTouchToleranceTicks/,
    )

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

  // 4) fail-closed error
  const bad = runCli({ mode: 'params', rawTradingConfig: { exit: {} } })
  assert.notEqual(bad.status, 0)
  const badOut = JSON.parse(bad.stdout)
  assert.equal(badOut.ok, false)
  assert.match(badOut.error, /swing_exit_rules_invalid/)
})
