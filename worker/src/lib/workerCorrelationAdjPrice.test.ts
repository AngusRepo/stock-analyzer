import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import type { Bindings } from '../types'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { readDomainSchema } from './domainSchemaReplay.testSupport'
import { l4NativeFixture, useV2PrivatePolicy } from './l4NativeFixture.testSupport'
import { storeL4PortfolioPlan, type L4PortfolioPlan } from './l4PortfolioPlan'
import { L4_ACCEPTANCE_CHECKS, L4_FEATURE_SCHEMA } from './l4ReleaseEvidence'
import { checkL4RotationGate } from './l4RotationGate'
import { buildMarketRegimeState } from './marketRegimeState'
import { persistDailyReview, sealDailyReview } from './paperDailyPlan'
import { runIntradayCheck } from './paperEntryTasks'
import { withPaperExecutionScope } from './paperExecutionScope'
import { assessSecondBreakout, authorizeSecondBreakout } from './paperSecondBreakout'
import { latchSecondBreakout } from './paperSecondBreakoutState'
import { SWING_POLICY_VERSION } from './paperSwingPolicy'
import { replacePendingBuyState } from './pendingBuyStore'
import {
  assessPositionCorrelation,
  computePairwiseReturnCorrelation,
  positionPriceRowsFromAdjustedClose,
  type AdjustedPriceBridgeRow,
  type PositionPriceRow,
} from './positionRiskDistribution'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import {
  loadAverageMarketVolumeBySymbols,
  loadMarketPriceHistoryBySymbols,
  loadPreviousMarketCloseBySymbols,
  marketPriceHistorySql,
  type MarketPriceBridgeRow,
} from './stockIdentityMarketBridge'
import { invalidateConfigCache } from './tradingConfig'

const MARKET_SCHEMA = readFileSync(new URL('../../domain-schemas/market.sql', import.meta.url), 'utf8')
const REPO_ROOT = fileURLToPath(new URL('../../..', import.meta.url))
const NEEDS_PY = process.env.NAV_TEST_PYTHON ? false : 'NAV_TEST_PYTHON unset: needs interpreter with ml-controller deps'

function buildTradingDates(endDate: string, count: number): string[] {
  const dates: string[] = []
  for (let ms = Date.parse(`${endDate}T00:00:00Z`); dates.length < count; ms -= 86_400_000) {
    const day = new Date(ms).getUTCDay()
    if (day !== 0 && day !== 6) dates.unshift(new Date(ms).toISOString().slice(0, 10))
  }
  return dates
}

type SyntheticPairBar = {
  symbol: string
  date: string
  close: number
  adj_close: number | null
  volume: number
}

/**
 * Build deterministic 61-day pair series where adjusted returns have controlled Pearson correlation
 * and optional ex-dividend drops are injected into raw close ONLY (pre-ex-div raw close = adj_close / (1 - drop)).
 */
function buildSyntheticPair(opts: {
  leftSymbol: string
  rightSymbol: string
  dates: string[]
  /** Target mixing weight on shared factor u_i: ~0.55 gives corr ~0.55 (<0.70); ~0.85 gives corr ~0.85 (>=0.70). */
  sharedWeight: number
  exDivIndex?: number
  leftExDivDrop?: number
  rightExDivDrop?: number
  leftFinalClose?: number
  rightFinalClose?: number
}): SyntheticPairBar[] {
  const { leftSymbol, rightSymbol, dates, sharedWeight } = opts
  const idioWeight = Math.sqrt(Math.max(0.01, 1 - sharedWeight * sharedWeight))
  const leftAdj: number[] = [100]
  const rightAdj: number[] = [100]
  for (let i = 1; i < dates.length; i += 1) {
    const u = 0.011 * Math.sin(0.73 * i + 0.31)
    const v = 0.011 * Math.cos(1.37 * i + 0.59)
    const rLeft = u
    const rRight = sharedWeight * u + idioWeight * v
    leftAdj.push(leftAdj[i - 1] * (1 + rLeft))
    rightAdj.push(rightAdj[i - 1] * (1 + rRight))
  }
  const scaleLeft = (opts.leftFinalClose ?? 100) / leftAdj[leftAdj.length - 1]
  const scaleRight = (opts.rightFinalClose ?? 100) / rightAdj[rightAdj.length - 1]
  const round4 = (n: number) => Math.round(n * 10_000) / 10_000
  const exIdx = opts.exDivIndex ?? -1
  const leftDrop = opts.leftExDivDrop ?? 0
  const rightDrop = opts.rightExDivDrop ?? 0

  const bars: SyntheticPairBar[] = []
  for (let i = 0; i < dates.length; i += 1) {
    const la = round4(leftAdj[i] * scaleLeft)
    const ra = round4(rightAdj[i] * scaleRight)
    const lc = exIdx >= 0 && i < exIdx && leftDrop > 0 ? round4(la / (1 - leftDrop)) : la
    const rc = exIdx >= 0 && i < exIdx && rightDrop > 0 ? round4(ra / (1 - rightDrop)) : ra
    bars.push({ symbol: leftSymbol, date: dates[i], close: lc, adj_close: la, volume: 5_000_000 })
    bars.push({ symbol: rightSymbol, date: dates[i], close: rc, adj_close: ra, volume: 5_000_000 })
  }
  return bars
}

function openMarketSqlite(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(MARKET_SCHEMA.match(/CREATE TABLE IF NOT EXISTS stock_prices \([\s\S]*?\n\);/)![0])
  for (const idx of MARKET_SCHEMA.matchAll(/CREATE INDEX IF NOT EXISTS \w+\s+ON stock_prices\([^;]*\);/g)) db.exec(idx[0])
  db.exec(`CREATE TABLE stocks (
    id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL UNIQUE, name TEXT NOT NULL,
    market TEXT, listing_market TEXT, sector TEXT)`)
  return db
}

function sqliteAsD1(db: DatabaseSync): D1Database {
  return {
    prepare(sql: string) {
      let params: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) { params = values; return stmt },
        async all() { return { success: true, results: db.prepare(sql).all(...(params as never[])), meta: {} } },
      }
      return stmt
    },
  } as unknown as D1Database
}

function stableJson(value: any): string {
  if (Array.isArray(value)) return '[' + value.map(stableJson).join(',') + ']'
  if (value !== null && typeof value === 'object') {
    return '{' + Object.keys(value).sort().map((k) => JSON.stringify(k) + ':' + stableJson(value[k])).join(',') + '}'
  }
  return JSON.stringify(value)
}

function makeSignedPlan(unsigned: Record<string, any>): {
  plan: L4PortfolioPlan
  canonical_payload: string
  allocation_snapshot_id: string
} {
  const canonical_payload = stableJson(unsigned)
  const plan_id = createHash('sha256').update(canonical_payload).digest('hex')
  return { plan: { ...unsigned, plan_id } as unknown as L4PortfolioPlan, canonical_payload, allocation_snapshot_id: 'f'.repeat(64) }
}

test('T1: same-day ex-dividend pair blocks on raw close, passes on adj_close, and bridge preserves close/volume wrappers', async () => {
  const dates = buildTradingDates('2026-12-22', 61)
  const bars = buildSyntheticPair({
    leftSymbol: '3045',
    rightSymbol: '2412',
    dates,
    sharedWeight: 0.55,
    exDivIndex: 30,
    leftExDivDrop: 0.08,
    rightExDivDrop: 0.08,
    leftFinalClose: 112,
    rightFinalClose: 120,
  })

  // Raw close correlation is inflated above 0.70 by the shared -8% ex-dividend jump.
  const rawAssessment = assessPositionCorrelation({
    candidateSymbol: '3045',
    holdingSymbols: ['2412'],
    priceRows: bars.map((b) => ({ symbol: b.symbol, date: b.date, close: b.close })),
    threshold: 0.7,
    minimumOverlappingReturns: 20,
  })
  assert.equal(rawAssessment.status, 'blocked', `expected raw close to block, got ${JSON.stringify(rawAssessment)}`)
  assert.ok((rawAssessment.max_positive_correlation ?? 0) >= 0.75)

  // Adjusted close removes the dividend discontinuity and stays below 0.70.
  const adjAssessment = assessPositionCorrelation({
    candidateSymbol: '3045',
    holdingSymbols: ['2412'],
    priceRows: positionPriceRowsFromAdjustedClose(bars),
    threshold: 0.7,
    minimumOverlappingReturns: 20,
  })
  assert.equal(adjAssessment.status, 'pass', `expected adj_close to pass, got ${JSON.stringify(adjAssessment)}`)
  assert.ok((adjAssessment.max_positive_correlation ?? 1) < 0.65)
  assert.equal(adjAssessment.overlapping_returns, 60)

  // Real SQLite round-trip via loadMarketPriceHistoryBySymbols + unchanged wrappers.
  const db = openMarketSqlite()
  try {
    db.prepare("INSERT INTO stocks(id, symbol, name, market) VALUES (1, '3045', 'TWM', 'TWSE'), (2, '2412', 'CHT', 'TWSE')").run()
    const ins = db.prepare(`INSERT INTO stock_prices(stock_id, date, open, high, low, close, adj_close, avg_price, volume)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`)
    for (const bar of bars) {
      const id = bar.symbol === '3045' ? 1 : 2
      // Make latest day raw close differ from adj_close by +5 so we prove loadPreviousMarketCloseBySymbols still reads raw close.
      const isLast = bar.date === dates[dates.length - 1]
      const storedClose = isLast ? bar.close + 5 : bar.close
      ins.run(id, bar.date, storedClose, storedClose, storedClose, storedClose, bar.adj_close, storedClose, bar.volume)
    }
    const env = { DB: sqliteAsD1(db) } as unknown as Pick<Bindings, 'DB'> & Partial<Bindings>
    const loaded: MarketPriceBridgeRow[] = await loadMarketPriceHistoryBySymbols(env, ['3045', '2412'], { rowsPerSymbol: 61 })
    assert.equal(loaded.length, 122)
    assert.ok(loaded.every((row) => typeof row.adj_close === 'number' && row.adj_close > 0))

    // Correlation from bridge adj_close matches unit result and passes.
    const fromBridge = assessPositionCorrelation({
      candidateSymbol: '3045',
      holdingSymbols: ['2412'],
      priceRows: positionPriceRowsFromAdjustedClose(loaded),
      threshold: 0.7,
      minimumOverlappingReturns: 20,
    })
    assert.deepEqual(fromBridge, adjAssessment)

    // SPEC §2.4: other bridge wrappers continue using raw close and volume unchanged.
    const prev = await loadPreviousMarketCloseBySymbols(env, ['3045', '2412'], '2026-12-23')
    assert.equal(prev.get('3045')?.close, 117, 'loadPreviousMarketCloseBySymbols must keep reading raw close, not adj_close')
    assert.equal(prev.get('2412')?.close, 125)
    const avgVol = await loadAverageMarketVolumeBySymbols(env, ['3045', '2412'], '2026-12-23', 20)
    assert.equal(avgVol.get('3045'), 5_000_000)

    // Verify EXPLAIN QUERY PLAN still uses covering index backward seek and never scans stock_prices.
    db.exec('ANALYZE')
    for (const [bound, params] of [
      ['before', ['[1,2]', '2026-12-23', 61]],
      ['on_or_before', ['[1,2]', '2026-12-22', 61]],
      ['none', ['[1,2]', 61]],
    ] as const) {
      const plan = db.prepare(`EXPLAIN QUERY PLAN ${marketPriceHistorySql(bound)}`).all(...(params as unknown as never[]))
        .map((r: any) => String(r.detail))
      assert.ok(plan.some((d) => /^SEARCH recent USING COVERING INDEX/.test(d)), `${bound}: ${plan.join(' | ')}`)
      assert.ok(plan.every((d) => !/^SCAN (sp|recent|stock_prices)\b/.test(d)), `${bound}: ${plan.join(' | ')}`)
    }
  } finally {
    db.close()
  }
})

test('T2: null/missing/non-positive adj_close never substitutes raw close and never bridges across skipped days', () => {
  const dates = buildTradingDates('2026-12-22', 61)
  const baseBars = buildSyntheticPair({
    leftSymbol: 'AAA',
    rightSymbol: 'BBB',
    dates,
    sharedWeight: 0.45,
  })
  const midDate = dates[30]
  const prevDate = dates[29]
  const nextDate = dates[31]

  // Case A: single symbol (AAA) has adj_close=null on midDate while raw close is present.
  // Inject a huge jump between prevDate and nextDate on BOTH symbols so bridging prevDate->nextDate
  // would create an outlier return pair that inflates correlation above 0.70.
  const singleNullBars: SyntheticPairBar[] = baseBars.map((bar) => {
    const idx = dates.indexOf(bar.date)
    const scaledAdj = idx >= 31 ? (bar.adj_close as number) * 1.4 : bar.adj_close
    const scaledClose = idx >= 31 ? bar.close * 1.4 : bar.close
    if (bar.symbol === 'AAA' && bar.date === midDate) {
      return { ...bar, close: scaledClose, adj_close: null }
    }
    if (bar.symbol === 'BBB' && bar.date === midDate) {
      // BBB moves +18% on midDate and +18.6% on nextDate (product 1.4).
      return { ...bar, close: bar.close * 1.18, adj_close: (bar.adj_close as number) * 1.18 }
    }
    return { ...bar, close: scaledClose, adj_close: scaledAdj }
  })

  const singleNullRes = assessPositionCorrelation({
    candidateSymbol: 'AAA',
    holdingSymbols: ['BBB'],
    priceRows: positionPriceRowsFromAdjustedClose(singleNullBars),
    threshold: 0.7,
    minimumOverlappingReturns: 20,
  })
  // Losing midDate removes both (prevDate->midDate) and (midDate->nextDate): 60 - 2 = 58 intervals.
  assert.equal(singleNullRes.overlapping_returns, 58, 'missing midDate must drop BOTH adjacent intervals (60 -> 58), never bridge')
  assert.equal(singleNullRes.status, 'pass', `bridging across ${midDate} would falsely block: ${JSON.stringify(singleNullRes)}`)

  // Verify the exact correlation matches removing prevDate->midDate and midDate->nextDate manually.
  const withoutMidDates = baseBars.filter((b) => b.date !== midDate && b.date !== nextDate)
  const expectedBeforeJump = computePairwiseReturnCorrelation({
    leftSymbol: 'AAA',
    rightSymbol: 'BBB',
    priceRows: positionPriceRowsFromAdjustedClose(
      singleNullBars.filter((b) => b.date !== midDate),
    ),
    minimumOverlappingReturns: 20,
  })
  // Note: filtering out midDate for BOTH symbols removes midDate from the calendar so it WOULD bridge!
  // Confirm that our un-filtered singleNullBars gives a strictly DIFFERENT (lower, non-bridged) correlation!
  assert.equal(expectedBeforeJump.overlapping_returns, 59, 'removing midDate from calendar bridges prev->next (59 returns)')
  assert.ok((expectedBeforeJump.correlation ?? 0) > 0.75, 'bridging the +40% 2-day jump inflates correlation above 0.75')
  assert.ok(withoutMidDates.length > 0)

  // Case B: BOTH symbols have adj_close=null on midDate (with valid raw close present!).
  // positionPriceRowsFromAdjustedClose MUST keep midDate as close:null so calendar still contains midDate -> no bridge!
  const bothNullBars: SyntheticPairBar[] = singleNullBars.map((bar) => (
    bar.date === midDate ? { ...bar, adj_close: null } : bar
  ))
  const bothNullRes = assessPositionCorrelation({
    candidateSymbol: 'AAA',
    holdingSymbols: ['BBB'],
    priceRows: positionPriceRowsFromAdjustedClose(bothNullBars),
    threshold: 0.7,
    minimumOverlappingReturns: 20,
  })
  assert.equal(bothNullRes.overlapping_returns, 58, 'both symbols null on midDate must still drop both adjacent intervals (58)')
  assert.equal(bothNullRes.status, 'pass', `both-null midDate must not bridge ${prevDate}->${nextDate}: ${JSON.stringify(bothNullRes)}`)

  // Case C: AAA has NO row at all on midDate while BBB has a row on midDate -> shared calendar still prevents bridging.
  const missingRowBars = singleNullBars.filter((bar) => !(bar.symbol === 'AAA' && bar.date === midDate))
  const missingRowRes = assessPositionCorrelation({
    candidateSymbol: 'AAA',
    holdingSymbols: ['BBB'],
    priceRows: positionPriceRowsFromAdjustedClose(missingRowBars),
    threshold: 0.7,
    minimumOverlappingReturns: 20,
  })
  assert.equal(missingRowRes.overlapping_returns, 58)
  assert.equal(missingRowRes.status, 'pass')

  // Case D: AAA has adj_close=null on ALL days while raw close is 100% identical to BBB -> NO raw close substitution!
  const allNullAdj: Array<AdjustedPriceBridgeRow & { close: number }> = dates.map((date, i) => {
    const px = 100 + Math.sin(i * 0.5) * 5 + i * 0.2
    return [
      { symbol: 'AAA', date, close: px, adj_close: null },
      { symbol: 'BBB', date, close: px, adj_close: px },
    ]
  }).flat()
  const noSubRes = assessPositionCorrelation({
    candidateSymbol: 'AAA',
    holdingSymbols: ['BBB'],
    priceRows: positionPriceRowsFromAdjustedClose(allNullAdj),
    threshold: 0.7,
    minimumOverlappingReturns: 20,
  })
  assert.equal(noSubRes.status, 'fallback_insufficient_data', 'all-null adj_close must NEVER fall back to raw close')
  assert.equal(noSubRes.overlapping_returns, 0)

  // Case E: non-positive / NaN adj_close (0, -10, NaN) treated as missing, never substituted, never bridges.
  const badAdjValues = [0, -10, Number.NaN]
  for (const bad of badAdjValues) {
    const mutated: SyntheticPairBar[] = singleNullBars.map((bar) => (
      bar.symbol === 'AAA' && bar.date === midDate ? { ...bar, adj_close: bad } : bar
    ))
    const res = assessPositionCorrelation({
      candidateSymbol: 'AAA',
      holdingSymbols: ['BBB'],
      priceRows: positionPriceRowsFromAdjustedClose(mutated),
      threshold: 0.7,
      minimumOverlappingReturns: 20,
    })
    assert.equal(res.overlapping_returns, 58, `bad adj_close=${bad} must drop 2 intervals without bridging`)
    assert.equal(res.status, 'pass')
  }
})

test('T3: without dividends (adj_close === close), results are identical to pre-change close calculation', () => {
  const dates = buildTradingDates('2026-12-22', 61)
  for (const sharedWeight of [0.85, 0.45]) {
    const bars = buildSyntheticPair({
      leftSymbol: 'AAA',
      rightSymbol: 'BBB',
      dates,
      sharedWeight,
    })
    const legacyRows: PositionPriceRow[] = bars.map((b) => ({ symbol: b.symbol, date: b.date, close: b.close }))
    const adjRows = positionPriceRowsFromAdjustedClose(bars)
    const legacyRes = assessPositionCorrelation({
      candidateSymbol: 'AAA',
      holdingSymbols: ['BBB'],
      priceRows: legacyRows,
      threshold: 0.7,
      minimumOverlappingReturns: 20,
    })
    const adjRes = assessPositionCorrelation({
      candidateSymbol: 'AAA',
      holdingSymbols: ['BBB'],
      priceRows: adjRows,
      threshold: 0.7,
      minimumOverlappingReturns: 20,
    })
    assert.deepEqual(adjRes, legacyRes)
  }
})

test('T4: Worker vs ml-controller build_dated_risk numerical parity <= 1e-6 (ex-dividend & missing adj_close)', { skip: NEEDS_PY }, () => {
  const pyBin = process.env.NAV_TEST_PYTHON!
  const dates = buildTradingDates('2026-12-22', 61)
  const signalDate = dates[dates.length - 1]

  // Dataset 1: full 61-day series with same-day ex-dividend (close != adj_close).
  const exDivBars = buildSyntheticPair({
    leftSymbol: '3045',
    rightSymbol: '2412',
    dates,
    sharedWeight: 0.58,
    exDivIndex: 28,
    leftExDivDrop: 0.07,
    rightExDivDrop: 0.07,
    leftFinalClose: 112,
    rightFinalClose: 120,
  })

  // Dataset 2: middle day adj_close=null on one symbol + another middle day adj_close=null on both symbols.
  const gapBars = exDivBars.map((b) => {
    if (b.symbol === '3045' && b.date === dates[15]) return { ...b, adj_close: null }
    if (b.date === dates[42]) return { ...b, adj_close: null }
    return b
  })

  const pyCode = `
import json, sys, numpy as np
from services.l4_dated_risk import build_dated_risk, estimate_risk

payload = json.loads(sys.stdin.read())
out = {}
for name, bars in payload['datasets'].items():
    by_sym = {}
    for b in bars:
        by_sym.setdefault(b['symbol'], []).append({'date': b['date'], 'close': b['close'], 'adj_close': b['adj_close']})
    packets = [{'symbol': s, 'prices': rows} for s, rows in by_sym.items()]
    risk = build_dated_risk(packets, signal_date=payload['signal_date'], lookback=60)
    ra = risk['returns']['3045']
    rb = risk['returns']['2412']
    pairs = [(a, b) for a, b in zip(ra, rb) if a is not None and b is not None]
    arr = np.array(pairs, dtype=float)
    pairwise_corr = float(np.corrcoef(arr[:, 0], arr[:, 1])[0, 1])
    est = estimate_risk(risk, ['3045', '2412'])
    out[name] = {
        'pairwise_corr': pairwise_corr,
        'overlap': len(pairs),
        'estimate_corr': float(est['graph_correlation'][0][1]),
        'missing_policy': risk['missing_data_policy'],
    }
print(json.dumps(out))
`
  const pyRun = spawnSync(pyBin, ['-c', pyCode], {
    input: JSON.stringify({ signal_date: signalDate, datasets: { ex_div: exDivBars, with_gaps: gapBars } }),
    encoding: 'utf8',
    env: { ...process.env, PYTHONPATH: path.join(REPO_ROOT, 'ml-controller') },
  })
  assert.equal(pyRun.status, 0, `python parity runner failed: ${pyRun.stderr}`)
  const pyResult = JSON.parse(pyRun.stdout) as Record<string, {
    pairwise_corr: number
    overlap: number
    estimate_corr: number
    missing_policy: string
  }>

  // Dataset 1 parity (full observation: matches both build_dated_risk pairwise corr and estimate_risk graph_correlation).
  const w1 = computePairwiseReturnCorrelation({
    leftSymbol: '3045',
    rightSymbol: '2412',
    priceRows: positionPriceRowsFromAdjustedClose(exDivBars),
    minimumOverlappingReturns: 20,
  })
  assert.equal(w1.overlapping_returns, pyResult.ex_div.overlap)
  assert.equal(w1.overlapping_returns, 60)
  assert.ok(w1.correlation != null)
  assert.ok(
    Math.abs(w1.correlation - pyResult.ex_div.pairwise_corr) <= 1e-6,
    `ex_div parity diff=${Math.abs(w1.correlation - pyResult.ex_div.pairwise_corr)}`,
  )
  assert.ok(
    Math.abs(w1.correlation - pyResult.ex_div.estimate_corr) <= 1e-6,
    `ex_div estimate_risk diff=${Math.abs(w1.correlation - pyResult.ex_div.estimate_corr)}`,
  )
  const w1Assess = assessPositionCorrelation({
    candidateSymbol: '3045',
    holdingSymbols: ['2412'],
    priceRows: positionPriceRowsFromAdjustedClose(exDivBars),
    threshold: 0.7,
    minimumOverlappingReturns: 20,
  })
  assert.equal(w1Assess.max_positive_correlation, Math.round(pyResult.ex_div.pairwise_corr * 10_000) / 10_000)

  // Dataset 2 parity (missing middle days: exact same 56 observed intervals and correlation <= 1e-6).
  const w2 = computePairwiseReturnCorrelation({
    leftSymbol: '3045',
    rightSymbol: '2412',
    priceRows: positionPriceRowsFromAdjustedClose(gapBars),
    minimumOverlappingReturns: 20,
  })
  assert.equal(pyResult.with_gaps.missing_policy, 'observed_pairwise_intervals_no_forward_fill_no_raw_close_substitution')
  assert.equal(w2.overlapping_returns, pyResult.with_gaps.overlap)
  assert.equal(w2.overlapping_returns, 56, '2 separated null days remove 4 adjacent intervals (60 -> 56)')
  assert.ok(w2.correlation != null)
  assert.ok(
    Math.abs(w2.correlation - pyResult.with_gaps.pairwise_corr) <= 1e-6,
    `with_gaps parity diff=${Math.abs(w2.correlation - pyResult.with_gaps.pairwise_corr)}`,
  )
})

async function runPaperEntryCorrelationScenario(mode: 'same_day_ex_div_pass' | 'all_null_adj_no_sub' | 'adj_correlated_block') {
  const f = l4NativeFixture()
  const tradeDate = '2026-12-23'
  const signalDate = '2026-12-22'
  f.ports.nowMs = Date.parse(`${tradeDate}T08:40:00+08:00`)
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.env.ML_CONTROLLER_URL = 'https://fixture.invalid'
  f.env.FINLAB_L5_MARKET_DATA_ENABLED = 'true'
  f.sqls.paper.exec(readDomainSchema('paper'))

  const l3 = {
    artifact_id: 'l3-fixture',
    cohort_id: 'cohort-fixture',
    payload_checksum: 'a'.repeat(64),
    base_artifact_set_checksum: 'b'.repeat(64),
  }
  const modelChecksum = 'c'.repeat(64)
  const policyIdentity = 'd'.repeat(64)
  f.sqls.learning.exec('CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.sqls.learning.prepare('INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,?,?,?)').run(
    l3.artifact_id, l3.cohort_id, l3.payload_checksum, l3.base_artifact_set_checksum,
  )
  const receipt = {
    schema_version: 'l4-paper-acceptance-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    checks: Object.fromEntries(L4_ACCEPTANCE_CHECKS.map((key) => [key, true])),
    model_checksum: modelChecksum,
    acceptance_mode: 'paper_experiment',
    efficacy_status: 'unproven',
    experiment_authorization: { approved: true, scope: 'paper', model_checksum: modelChecksum, source_reference: 'synthetic-test-only' },
  }
  useV2PrivatePolicy(f.cfg, {
    schema_version: 'l4-distribution-v1',
    feature_schema: L4_FEATURE_SCHEMA,
    model_checksum: modelChecksum,
    l3_identity: l3,
    release: {
      scope: 'paper', decision: 'PASS', model_checksum: modelChecksum,
      acceptance_mode: 'paper_experiment', efficacy_status: 'unproven',
      validation_receipt: receipt, validation_receipt_checksum: 'f'.repeat(64),
    },
  })
  ;(f.cfg.l4Distribution as any).scope = 'paper'
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  invalidateConfigCache()
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: `${signalDate}T14:40:00+08:00`,
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({
    label: 'bull_market', runDate: signalDate, computedAt: `${signalDate}T14:00:00Z`,
  })))
  f.sqls.core.exec(`INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('${signalDate}',30000,10,'green'),('2026-12-21',30000,10,'green')`)
  f.sqls.market.exec(`INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('${signalDate}',0.6,60)`)
  f.sqls.market.exec(`INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('${signalDate}','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','${signalDate}T14:00:00Z')`)
  f.seedRiskQuality(signalDate)

  // Distinct sectors so sector cap never interferes with the correlation check.
  f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(1,'3045','台灣大','TWSE','通信網路'),(2,'2412','中華電','TWSE','資訊服務'),(4,'0050','台灣50','TWSE','ETF')")

  const dates = buildTradingDates(signalDate, 61)
  const bars = mode === 'same_day_ex_div_pass'
    ? buildSyntheticPair({
      leftSymbol: '3045', rightSymbol: '2412', dates, sharedWeight: 0.55,
      exDivIndex: 30, leftExDivDrop: 0.08, rightExDivDrop: 0.08, leftFinalClose: 112, rightFinalClose: 120,
    })
    : mode === 'all_null_adj_no_sub'
      ? buildSyntheticPair({
        leftSymbol: '3045', rightSymbol: '2412', dates, sharedWeight: 0.98, leftFinalClose: 112, rightFinalClose: 120,
      }).map((b) => (b.symbol === '3045' ? { ...b, adj_close: null } : b))
      : buildSyntheticPair({
        leftSymbol: '3045', rightSymbol: '2412', dates, sharedWeight: 0.88,
        exDivIndex: 30, leftExDivDrop: 0.16, rightExDivDrop: 0, leftFinalClose: 112, rightFinalClose: 120,
      })

  const ins = f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,adj_close,avg_price,volume) VALUES(?,?,?,?,?,?,?,?,?)')
  for (const b of bars) {
    const id = b.symbol === '3045' ? 1 : 2
    ins.run(id, b.date, b.close, b.close * 1.01, b.close * 0.99, b.close, b.adj_close, b.close, b.volume)
  }
  for (const d of dates) {
    f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,close,adj_close) VALUES(4,?,?,?)')
      .run(d, d === signalDate ? 100 : 98, d === signalDate ? 100 : 98)
  }

  const nav = 952_130
  const shares2412 = 300
  const posVal = shares2412 * 120
  const cash = nav - posVal
  f.sqls.paper.exec(`UPDATE paper_accounts SET cash=${cash},initial_cash=${nav} WHERE id=1`)
  f.sqls.paper.prepare("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_date,entry_price) VALUES(1,'2412','中華電',?,120,'2026-12-10',120)").run(shares2412)
  f.sqls.paper.exec(`INSERT INTO paper_daily_snapshots(account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,'${signalDate}',${cash},${posVal},${nav},0,0)`)

  const envelope = makeSignedPlan({
    schema_version: 'l4-portfolio-plan-v1',
    owner: 'l4_distribution',
    account_id: 1,
    signal_date: signalDate,
    parent_plan_id: null,
    model_checksum: modelChecksum,
    policy_identity: policyIdentity,
    l3_identity: l3,
    nav_at_decision: nav,
    account_anchor: { order_watermark: 0, cash, positions: [{ symbol: '2412', shares: shares2412 }], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '2412': posVal / nav, '3045': 0.1789 },
    targets: {
      '2412': { weight: posVal / nav, current_weight: posVal / nav, locked: false, expected_return_gross: 0.01 },
      '3045': { weight: 0.1789, current_weight: 0, locked: false, expected_return_gross: 0.025 },
    },
    constraints: { exposure_cap: 0.80, name_cap: 0.25, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, preselection: false, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 2 },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  })

  const openMs = Date.parse(`${tradeDate}T09:00:00+08:00`)
  const makeQuote = (symbol: string, px: number, odd: boolean) => {
    const time = new Date(f.ports.nowMs).toISOString()
    return {
      symbol, status: 'ok', source_time: time, received_at: time, confirmed_at: time,
      quote_age_ms: 0, source_age_ms: 0,
      lot_type: odd ? 'odd_lot' : 'board_lot', volume_unit: odd ? 'shares' : 'lots',
      last: px, price: px, open: px - 0.5, high: px + 0.5, low: px - 0.5, reference_price: px - 0.5,
      total_volume: 100_000, bid: px - 0.5, ask: px,
      bid_prices: [px - 0.5, px - 1, px - 1.5, px - 2, px - 2.5],
      ask_prices: [px, px + 0.5, px + 1, px + 1.5, px + 2],
      bid_volume: odd ? 10_000 : 100, ask_volume: odd ? 10_000 : 100,
      bid_volumes: Array(5).fill(odd ? 10_000 : 100), ask_volumes: Array(5).fill(odd ? 10_000 : 100),
    }
  }
  f.ports.fetchFrozen = async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    const odd = url.includes('lot_type=odd_lot') || String(init?.body ?? '').includes('odd_lot')
    if (url.includes('/orderbook/watchlist')) return Response.json({ status: 'ok', symbols: ['3045'], lot_type: 'odd_lot' })
    if (url.includes('orderbooks') || url.includes('snapshots') || url.includes('/quotes')) {
      return Response.json({ data: { '3045': makeQuote('3045', 113, odd), '2412': makeQuote('2412', 120, odd), '0050': makeQuote('0050', 100, odd) } })
    }
    if (url.includes('/orderbook/') || url.includes('/snapshot/')) {
      const sym = url.includes('2412') ? '2412' : '3045'
      return Response.json({ data: makeQuote(sym, sym === '2412' ? 120 : 113, odd) })
    }
    if (url.includes('/l5-market-data')) {
      return Response.json({ status: 'ok', quotes: { '3045': { ...makeQuote('3045', 113, odd), provider: 'shioaji_proxy_orderbook' } } })
    }
    if (url.includes('/kbars/')) {
      const is0050 = url.includes('/0050')
      return Response.json({
        status: 'ok', source: 'streaming_tick_accumulator', completed_only: true,
        subscribed_at: `${tradeDate}T08:55:00+08:00`,
        data: Array.from({ length: 25 }, (_, i) => {
          const px = is0050 ? 100 : (i >= 20 ? 113 : i >= 15 ? 111.8 : 112)
          return { ts: new Date(openMs + i * 60_000).toISOString(), open: px, high: px, low: px, close: px, volume: 100 }
        }),
      })
    }
    if (url.includes('twse.com.tw')) return Response.json({ stat: 'OK', fields: ['證券代號', '證券名稱', '公布日期', '處置起迄時間', '日期', '暫停交易日期', '恢復交易日期', '恢復交易時間'], data: [] })
    if (url.includes('tpex.org.tw') || url.includes('/tpex/openapi/') || url.includes('taifex')) return Response.json([])
    if (url.includes('trend')) return Response.json({ slope_5min: 0.002 })
    throw new Error('unseeded_source:' + url)
  }

  try {
    await withPaperExecutionScope(f.ports, async () => {
      await storeL4PortfolioPlan(f.env, envelope)
      const rev0 = await sealDailyReview({ plan: envelope.plan, tradeDate, contextHash: 'e'.repeat(64), nowMs: f.ports.nowMs, restrictions: [] })
      await persistDailyReview(f.env.PAPER_DB, envelope.plan, rev0, f.ports.nowMs)
      await replacePendingBuyState(f.env, {
        tradeDate, sourceRecoDate: signalDate, status: 'ready',
        pendingBuys: [{
          symbol: '3045', name: '台灣大', signal: 'BUY', confidence: 0.7, score: 60, reason: 'l4_plan',
          ml_entry_price: 112, ml_stop_loss: 103, ml_target1: 125, ml_target2: 130,
          risk_pct: 0.08, kelly_pct: 0.1, chip_score: 0.5, tech_score: 0.5, ml_score: 0.6,
          debate_verdict: 'SKIPPED', debate_status: 'skipped',
          watch_points: [`l4_plan:${envelope.plan.plan_id}`, 'l4_execution_reference:canonical_signal_close'],
          execution_status: 'pending',
        } as any],
      })
    })
    f.ports.nowMs = Date.parse(`${tradeDate}T09:25:00+08:00`)
    await withPaperExecutionScope(f.ports, () => runIntradayCheck(f.env))
    const buys = f.sqls.paper.prepare("SELECT symbol, shares FROM paper_orders WHERE account_id=1 AND side='buy'").all() as Array<{ symbol: string; shares: number }>
    const events = f.sqls.paper.prepare("SELECT event_type, status, reason FROM paper_execution_events WHERE account_id=1 AND symbol='3045'").all() as Array<{ event_type: string; status: string; reason: string }>
    return { buys, events }
  } finally {
    f.close()
  }
}

test('T5: paperEntryTasks runIntradayCheck uses adj_close (passes same-day ex-div, never substitutes null, blocks adj_close>=0.70)', async () => {
  const exDiv = await runPaperEntryCorrelationScenario('same_day_ex_div_pass')
  assert.ok(exDiv.buys.some((o) => o.symbol === '3045' && o.shares > 0), `same-day ex-div must NOT block entry: ${JSON.stringify(exDiv)}`)
  assert.ok(!exDiv.events.some((e) => e.reason === 'position_correlation_cap'))

  const nullAdj = await runPaperEntryCorrelationScenario('all_null_adj_no_sub')
  assert.ok(!nullAdj.events.some((e) => e.reason === 'position_correlation_cap'), `null adj_close must NOT substitute raw close: ${JSON.stringify(nullAdj)}`)
  assert.ok(nullAdj.events.some((e) => e.reason === 'correlation_history_insufficient'), `expected insufficient-data note: ${JSON.stringify(nullAdj)}`)

  const adjCorr = await runPaperEntryCorrelationScenario('adj_correlated_block')
  assert.equal(adjCorr.buys.length, 0, `true adj_close correlation >= 0.70 must still block: ${JSON.stringify(adjCorr)}`)
  assert.ok(adjCorr.events.some((e) => e.reason === 'position_correlation_cap'))
})

async function runRotationGateCorrelationScenario(mode: 'same_day_ex_div_pass' | 'all_null_adj_no_sub' | 'adj_correlated_block') {
  const f = l4NativeFixture()
  const day = '2026-10-16'
  const prevDay = '2026-10-15'
  const at = (clock: string) => Date.parse(`${day}T${clock}:00+08:00`)
  const id = 'a'.repeat(64)
  f.env.PAPER_DAILY_PLAN_OWNER = 'premarket_once_v1'
  f.env.PAPER_INTRADAY_ENTRY_OWNER = SWING_POLICY_VERSION
  f.env.SHIOAJI_PROXY_URL = 'https://fixture.invalid'
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.sqls.paper.exec(readFileSync(new URL('../../domain-migrations/paper/0007_daily_plan_reviews.sql', import.meta.url), 'utf8'))

  f.sqls.core.exec("INSERT INTO stocks(id,symbol,name,market,sector) VALUES(101,'2327','Passive','TWSE','Passive'),(102,'2330','Foundry','TWSE','Foundry')")
  const dates = buildTradingDates(prevDay, 61)
  const bars = mode === 'same_day_ex_div_pass'
    ? buildSyntheticPair({
      leftSymbol: '2327', rightSymbol: '2330', dates, sharedWeight: 0.55,
      exDivIndex: 30, leftExDivDrop: 0.08, rightExDivDrop: 0.08, leftFinalClose: 100, rightFinalClose: 100,
    })
    : mode === 'all_null_adj_no_sub'
      ? buildSyntheticPair({
        leftSymbol: '2327', rightSymbol: '2330', dates, sharedWeight: 0.98, leftFinalClose: 100, rightFinalClose: 100,
      }).map((b) => (b.symbol === '2327' ? { ...b, adj_close: null } : b))
      : buildSyntheticPair({
        leftSymbol: '2327', rightSymbol: '2330', dates, sharedWeight: 0.88,
        exDivIndex: 30, leftExDivDrop: 0.16, rightExDivDrop: 0, leftFinalClose: 100, rightFinalClose: 100,
      })

  const ins = f.sqls.market.prepare('INSERT INTO stock_prices(stock_id,date,open,high,low,close,adj_close,avg_price,volume) VALUES(?,?,?,?,?,?,?,?,?)')
  for (const b of bars) {
    ins.run(b.symbol === '2327' ? 101 : 102, b.date, b.close, b.close, b.close, b.close, b.adj_close, b.close, 10_000_000)
  }

  f.ports.fetchFrozen = async (input: RequestInfo | URL) => {
    const url = String(input)
    const nowIso = new Date(f.ports.nowMs - 200).toISOString()
    const monitoring = { symbol: '2327', last: 101, price: 101, open: 100, high: 101, low: 100, reference_price: 100, total_volume: 100_000, bid: 100.5, ask: 101, ts: nowIso }
    const book = {
      symbol: '2327', status: 'ok', source_time: nowIso, received_at: nowIso, confirmed_at: nowIso,
      quote_age_ms: 200, source_age_ms: 200, lot_type: 'board_lot', volume_unit: 'lots',
      last: 101, price: 101, bid: 100.5, ask: 101,
      bid_prices: [100.5, 100, 99.5, 99, 98.5], ask_prices: [101, 101.5, 102, 102.5, 103],
      bid_volumes: Array(5).fill(10_000), ask_volumes: Array(5).fill(10_000),
    }
    if (url.endsWith('/snapshots') || url.endsWith('/quotes')) return Response.json({ data: { '2327': monitoring } })
    if (url.endsWith('/orderbooks')) return Response.json({ data: { '2327': book } })
    if (url.includes('/orderbook/')) return Response.json({ data: book })
    if (url.includes('/snapshot/')) return Response.json({ data: monitoring })
    throw new Error('unseeded_source:' + url)
  }

  const base: any = {
    schema_version: 'l4-portfolio-plan-v1', owner: 'l4_distribution', account_id: 1,
    signal_date: prevDay, plan_id: id, parent_plan_id: null, policy_identity: 'b'.repeat(64), model_checksum: 'c'.repeat(64),
    nav_at_decision: 1.5e6,
    account_anchor: { order_watermark: 0, cash: 1.5e6, positions: [], settlement: { unsettledBuyAmount: 0, unsettledSellAmount: 0 } },
    weights: { '3374': 0, '2327': 0.125 },
    targets: {
      '3374': { weight: 0, current_weight: 0.05, locked: false, expected_return_gross: 0.01 },
      '2327': { weight: 0.125, current_weight: 0, locked: false, expected_return_gross: 0.03 },
    },
    constraints: { exposure_cap: 0.45, name_cap: 0.125, min_weight: 0.03, max_positions: 5 },
    proof: { within_tolerance: true, absolute_objective_gap: 0, tolerance: 1e-8, evaluated_candidate_count: 2, preselection: false },
    opb: { enabled: false, status: 'fixed_policy', arm_id: 'base' },
  }
  const review = await sealDailyReview({ plan: base, tradeDate: day, contextHash: 'd'.repeat(64), nowMs: at('08:00'), restrictions: [] })
  f.sqls.paper.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json,activated) VALUES(?,1,?,?,?,?,1)')
    .run(id, base.signal_date, base.policy_identity, 'f'.repeat(64), JSON.stringify(base))
  f.sqls.paper.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(id)
  await persistDailyReview(f.env.PAPER_DB, base, review, review.finalizedAtMs)

  const open = at('09:00')
  const kbars = [100, 100, 100, 101].flatMap((close, n) =>
    Array.from({ length: 5 }, (_, i) => ({ startMs: open + (n * 5 + i) * 60_000, open: close, high: close, low: close, close, volume: 100 })),
  )
  const signal: any = {
    tradeDate: day, nowMs: at('09:20'), label: 'start', bars: kbars,
    benchmarkBars: kbars.map((b) => ({ ...b, open: 100, high: 100, low: 100, close: 100 })),
    previousClose: 100, benchmarkPreviousClose: 100, previousSession: prevDay,
    benchmarkPriorCloses: Array.from({ length: 60 }, (_, i) => ({ date: new Date(Date.UTC(2026, 7, 17 + i)).toISOString().slice(0, 10), close: i === 59 ? 100 : 98 })),
    quote: { price: 101, observedAtMs: at('09:20') }, limitUp: 110, maxBuyPrice: 103,
    boughtToday: false, alreadyHeld: false, planReady: true, candidateAllowed: true,
  }
  const saved = authorizeSecondBreakout(signal, assessSecondBreakout(signal, 0))
  await withPaperExecutionScope(f.ports, async () => {
    await latchSecondBreakout(f.env.PAPER_DB, 1, day, '2327', saved)
    await replacePendingBuyState(f.env, {
      tradeDate: day, sourceRecoDate: prevDay, status: 'ready',
      pendingBuys: [{
        symbol: '2327', name: 'fixture', signal: 'HOLD', confidence: 0.5, ml_entry_price: 100,
        ml_stop_loss: null, ml_target1: null, ml_target2: null,
        reason: 'fixture', watch_points: ['l4_plan:' + id], debate_verdict: 'PENDING', risk_pct: 0, kelly_pct: null,
      }],
    })
  })
  f.sqls.paper.prepare('UPDATE paper_accounts SET cash=?, initial_cash=? WHERE id=1').run(300_000, 1.5e6)
  f.ports.nowMs = at('09:25')

  try {
    return await withPaperExecutionScope(f.ports, () => checkL4RotationGate(f.env, {
      plan: {
        ...base,
        execution_review: review,
        sealed_execution: {
          schema_version: 'l4-sealed-execution-v1',
          rotation_mode: 'selected_ready_or_filled',
          expiry: 'retain_until_next_seal',
          exit_rules: {
            '3374': {
              mode: 'selected_ready_or_filled',
              reason: 'positive_incumbent_conditional_rotation',
              expiry: 'retain_until_next_seal',
              credits: [{ symbol: '2327', credit_start: 0, credit_end: 101_000 }],
            },
          },
        },
      },
      symbol: '3374',
      reduceShares: 1000,
      positions: [
        { symbol: '3374', shares: 1000, avg_cost: 100 },
        { symbol: '2330', shares: 100, avg_cost: 100 },
      ],
      prices: new Map([['3374', 100], ['2330', 100], ['2327', 101]]),
      nav: 1.5e6,
      cfg: f.cfg,
      risk: {
        halt: false,
        maxPositionPct: f.cfg.circuit.maxPositionPct,
        buyConfThreshold: 0.6,
        sellConfThreshold: 0.65,
        targetExposurePct: 0.8,
      } as any,
    }))
  } finally {
    f.close()
  }
}

test('T6: l4RotationGate checkL4RotationGate uses adj_close (passes same-day ex-div, never substitutes null, blocks adj_close>=0.70)', async () => {
  const exDiv = await runRotationGateCorrelationScenario('same_day_ex_div_pass')
  assert.equal(exDiv.result.satisfied, true, `same-day ex-div must NOT block rotation gate: ${JSON.stringify(exDiv.result)}`)
  assert.notEqual(exDiv.result.evidence?.['2327']?.skip_stage, 'correlation_blocked')

  const nullAdj = await runRotationGateCorrelationScenario('all_null_adj_no_sub')
  assert.equal(nullAdj.result.satisfied, true, `null adj_close must NOT substitute raw close in rotation gate: ${JSON.stringify(nullAdj.result)}`)
  assert.notEqual(nullAdj.result.evidence?.['2327']?.skip_stage, 'correlation_blocked')

  const adjCorr = await runRotationGateCorrelationScenario('adj_correlated_block')
  assert.equal(adjCorr.result.satisfied, false)
  assert.equal(adjCorr.result.evidence?.['2327']?.skip_stage, 'correlation_blocked')
})
