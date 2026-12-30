import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  DRAWDOWN_SNAPSHOTS_SQL, backtestReference, drawdownFromSnapshots, fifthSessionAfter, groupEntries,
  labelGrossReturn, loadDrawdownCheck, monteCarloReference, poolMean, rollingSharpeFromSnapshots,
  type HorizonLabelRow, type PoolOutcome,
} from './paperDrawdownCheck'
import { createFrozenFlowRouting } from './pgNativeRouting'

const RESEARCH_D1_ROUTING = createFrozenFlowRouting({ research: 'd1' })

// Prod read-only pull (12/03): NAV snapshots, latest backtest / Monte Carlo rows, buys 96-125 with plan ids,
// R33 targets of the 11/26 and 12/02 entries, the 11/24 R33 plan pool with its five-session labels.
const fx = JSON.parse(readFileSync('test-fixtures/paper-drawdown-check-20261203.json', 'utf8'))
const PLAN_1124 = '75a50d0a31a10e08ded04efb683e39ca9a49eba3dddf69355f101ce9b0e6051b'
const LABELS: HorizonLabelRow[] = fx.labels_20261124.map((row: unknown[]) =>
  Object.fromEntries(fx.label_columns.map((c: string, i: number) => [c, row[i]])) as HorizonLabelRow)

function sqliteD1(sql: DatabaseSync): any {
  const prepare = (query: string) => {
    let args: unknown[] = []
    const stmt = {
      bind(...values: unknown[]) { args = values; return stmt },
      async all() { return { results: sql.prepare(query).all(...(args as any[])), success: true } },
      async first() { return sql.prepare(query).get(...(args as any[])) ?? null },
    }
    return stmt
  }
  return { prepare }
}

const weekendsClosed = async (d: string) => [0, 6].includes(new Date(d + 'T12:00:00+08:00').getUTCDay())

/** In-memory domain databases seeded with the fixture; `extraBuy` adds a hypothetical entry on the 11/24 plan. */
function databases(options: { extraBuy?: { symbol: string; created_at: string }; dropPoolLabel?: number;
  dropUnscoredPool?: boolean; backtestMcTie?: boolean } = {}) {
  const paper = new DatabaseSync(':memory:')
  paper.exec(readFileSync('domain-schemas/paper.sql', 'utf8'))
  paper.exec(readFileSync('domain-migrations/paper/0005_l4_distribution.sql', 'utf8'))
  paper.exec('INSERT INTO paper_accounts(id) VALUES (1)')
  for (const [date, total] of fx.snapshots)
    paper.prepare(`INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct) VALUES (1, ?, 0, 0, ?, 0, 0)`).run(date, total)
  const buy = paper.prepare(`INSERT INTO paper_orders(id, account_id, symbol, name, side, shares, price, total_cost, note, created_at)
    VALUES (?, 1, ?, '', 'buy', ?, ?, 0, ?, ?)`)
  const buys = [...fx.buys, ...(options.extraBuy ? [[900, options.extraBuy.symbol, 1000, 50, options.extraBuy.created_at, PLAN_1124]] : [])]
  for (const [id, symbol, shares, price, createdAt, planId] of buys)
    buy.run(id, symbol, shares, price, planId ? JSON.stringify({ l4_plan_id: planId }) : null, createdAt)
  const plan = paper.prepare(`INSERT INTO l4_portfolio_plans_v1(plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
    VALUES (?, 1, ?, 'p', 1, 's', ?)`)
  for (const p of fx.plans) {
    const targets = p.pool
      ? Object.fromEntries(p.pool.filter((r: any[]) => !options.dropUnscoredPool || (r[2] != null && r[3] != null)).map(([symbol, role, score, ee, erg]: any[]) => [symbol,
        { expected_return_gross: erg, ehat_missing_reason: null, r33: { role, score, expected_excess: ee } }]))
      : p.targets
    plan.run(p.plan_id, p.signal_date, JSON.stringify({ signal_date: p.signal_date, ...(p.r33 ? { r33_projection: { schema_version: p.r33 } } : {}), targets }))
  }
  const research = new DatabaseSync(':memory:')
  research.exec(readFileSync('domain-schemas/research.sql', 'utf8'))
  const b = fx.backtest
  research.prepare(`INSERT INTO backtest_results(id, run_date, strategy, timerange, total_trades, max_drawdown, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`)
    .run(b.id, b.run_date, b.strategy, b.timerange, b.total_trades, b.max_drawdown, b.created_at)
  research.prepare(`INSERT INTO backtest_results(id, run_date, strategy, timerange, total_trades, max_drawdown, created_at) VALUES (1, '2026-10-01', 'old', '', 3, 0.5, '2026-10-01')`).run()
  const m = fx.monte_carlo
  research.prepare(`INSERT INTO monte_carlo_results(id, run_date, source, n_simulations, n_trades, mdd_95th, raw_distribution, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`)
    .run(m.id, m.run_date, m.source, m.n_simulations, m.n_trades, m.mdd_95th, m.raw_distribution, m.created_at)
  // Prod 12/03: id71 (source backtest, 4.2%) shares run_date and the created_at second with the paper row.
  if (options.backtestMcTie) research.prepare(`INSERT INTO monte_carlo_results(id, run_date, source, n_simulations, n_trades, mdd_95th, raw_distribution, created_at) VALUES (?, ?, 'backtest', 1000, 6, 0.042, '{}', ?)`)
    .run(m.id + 1, m.run_date, m.created_at)
  const core = new DatabaseSync(':memory:')
  core.exec(readFileSync('domain-schemas/core.sql', 'utf8'))
  for (const [symbol, id] of fx.stock_ids) core.prepare(`INSERT INTO stocks(id, symbol, name) VALUES (?, ?, '')`).run(id, symbol)
  const learning = new DatabaseSync(':memory:')
  learning.exec(readFileSync('domain-schemas/learning.sql', 'utf8'))
  const label = learning.prepare(`INSERT INTO price_horizon_labels_v1(stock_id, price_date, entry_date, entry_raw_open, entry_adjustment_factor,
    exit_date, exit_raw_close, exit_adjustment_factor, outcome_known_date, source, projection_version) VALUES (?, '2026-11-24', ?, ?, ?, ?, ?, ?, ?, 's', 'v')`)
  for (const row of LABELS) if (row.stock_id !== options.dropPoolLabel)
    label.run(row.stock_id, row.entry_date, row.entry_raw_open, row.entry_adjustment_factor, row.exit_date, row.exit_raw_close, row.exit_adjustment_factor, row.outcome_known_date)
  return { paper: sqliteD1(paper), research: sqliteD1(research), core: sqliteD1(core), learning: sqliteD1(learning) }
}

test('drawdown below the NAV high: 12/02 is the deepest point, 121 sessions after the 6/05 high', () => {
  const dd = drawdownFromSnapshots(fx.snapshots.map(([date, total_value]: [string, number]) => ({ date, total_value })))
  assert.equal(dd.as_of, '2026-12-02')
  assert.equal(dd.peak_date, '2026-06-05')
  assert.equal(dd.sessions_since_peak, 121)
  assert.ok(Math.abs(dd.current! - (945032.83 / 1031439.73 - 1)) < 1e-6)
  assert.equal(dd.current, dd.max_drawdown)
  assert.equal(dd.at_max, true)
  assert.equal(dd.series.length, 172)
  assert.ok(dd.series.every((p) => p.drawdown <= 0 && p.peak >= p.nav))
  // A new high resets the drawdown to 0 and the peak date.
  const up = drawdownFromSnapshots([{ date: '2026-01-02', total_value: 100 }, { date: '2026-01-05', total_value: 90 }, { date: '2026-01-06', total_value: 110 }])
  assert.deepEqual([up.current, up.peak_date, up.sessions_since_peak, up.max_drawdown, up.at_max], [0, '2026-01-06', 0, -0.1, false])
  assert.equal(drawdownFromSnapshots([]).current, null)
})

test('reference lines come from the backtest card rows, with their sample sizes', () => {
  const bt = backtestReference(fx.backtest)
  assert.ok(bt.status === 'ok' && Math.abs(bt.value + 0.01912398798155117) < 1e-12 && bt.sample === 6 && bt.sample_unit === 'trades')
  const raw = JSON.parse(fx.monte_carlo.raw_distribution)
  const mc = monteCarloReference({ ...fx.monte_carlo, simulation_method: raw.simulation_method, return_semantics: raw.return_semantics,
    source_first_date: raw.source_provenance.source_first_date, source_last_date: raw.source_provenance.source_last_date })
  // A paper-sourced run resamples NAV sessions, so its n_trades (170) is NAV sessions, not trades.
  assert.ok(mc.status === 'ok' && Math.abs(mc.value + 0.24226716925393452) < 1e-12 && mc.sample === 170 && mc.sample_unit === 'nav_sessions')
  assert.deepEqual(backtestReference(null), { status: 'missing', key: 'backtest_mdd', reason: 'backtest_results_empty' })
  assert.equal(backtestReference({ ...fx.backtest, max_drawdown: null }).status, 'missing')
  assert.equal(monteCarloReference({ ...fx.monte_carlo, mdd_95th: 1.2 }).status, 'missing')
})

test('entries group the L4-authorised buys per (plan, symbol); 2072 filled in nine orders', () => {
  const entries = groupEntries(fx.buys.map(([id, symbol, shares, price, created_at, plan_id]: any[]) => ({ id, symbol, shares, price, created_at, plan_id })))
  const e2072 = entries.find((e) => e.symbol === '2072' && e.plan_id.startsWith('0d43'))!
  assert.deepEqual([e2072.entry_date, e2072.shares, e2072.first_order_id], ['2026-11-27', 486, 104])
  assert.ok(Math.abs(e2072.avg_price! - 75.4214) < 1e-4)
  assert.equal(entries.find((e) => e.symbol === '2543')!.shares, 2346)
})

test('labels: adjusted next-open to fifth-close return only once known', () => {
  const row = LABELS[0]
  const gross = labelGrossReturn(row, '2026-12-03')!
  assert.ok(Math.abs(gross - ((row.exit_raw_close * row.exit_adjustment_factor) / (row.entry_raw_open * row.entry_adjustment_factor) - 1)) < 1e-12)
  assert.equal(labelGrossReturn(row, '2026-11-30'), null)
  assert.equal(labelGrossReturn({ ...row, exit_raw_close: 0 }, '2026-12-03'), null)
})

test('pool mean needs every pool name matured (pool_relative_labels rule)', () => {
  const plan = fx.plans.find((p: any) => p.plan_id === PLAN_1124)
  const symbols = plan.pool.filter((r: any[]) => r[1] === 'pool' && r[2] != null && r[3] != null).map((r: any[]) => r[0])
  const ids = new Map<string, number>(fx.stock_ids)
  const byId = new Map(LABELS.map((r) => [r.stock_id, r]))
  const ready = poolMean(symbols, ids, byId, '2026-12-03')
  assert.equal(ready.status, 'ready')
  assert.equal((ready as PoolOutcome).n, 700)
  const expected = symbols.reduce((s: number, sym: string) => s + labelGrossReturn(byId.get(ids.get(sym)!), '2026-12-03')!, 0) / 700
  assert.ok(Math.abs((ready as PoolOutcome).mean - expected) < 1e-12)
  const gap = poolMean(symbols, ids, new Map([...byId].slice(1)), '2026-12-03')
  assert.equal(gap.status, 'incomplete')
  assert.equal(poolMean(symbols, ids, byId, '2026-11-30').status, 'incomplete')
})

test('fifth session after the signal date skips weekends', async () => {
  assert.equal(await fifthSessionAfter('2026-11-26', weekendsClosed), '2026-12-03')
  assert.equal(await fifthSessionAfter('2026-12-02', weekendsClosed), '2026-12-09')
})

test('loader on the 12/03 rows: five R33 entries, none matured, nothing concluded', async () => {
  const result = await loadDrawdownCheck(databases(), { accountId: 1, today: '2026-12-03', heldSymbols: new Set(['2543', '9925', '9958']), closed: weekendsClosed, routing: RESEARCH_D1_ROUTING })
  assert.equal(result.references.backtest_mdd.status, 'ok')
  assert.equal(result.references.mc_p95.status, 'ok')
  const own = result.own_trades
  assert.ok(!('status' in own))
  assert.deepEqual([own.total, own.matured, own.conclusive, own.min_sample], [5, 0, false, 20])
  // Older non-R33 plans (11/16-11/18 era) are left out.
  assert.deepEqual(own.rows.map((r) => r.symbol).sort(), ['2072', '2206', '2543', '9925', '9958'])
  const r2072 = own.rows.find((r) => r.symbol === '2072')!
  assert.ok(r2072.predicted.status === 'ok' && Math.abs(r2072.predicted.value - 0.007614907329907692) < 1e-15)
  assert.deepEqual(r2072.outcome, { status: 'pending', expected_exit_date: '2026-12-03' })
  assert.equal(r2072.still_held, false)
  assert.equal(own.rows.find((r) => r.symbol === '9958')!.outcome.status, 'pending')
})

test('loader: the real 11/24 pool has 2 unscored names, so the whole day has no pool-relative result', async () => {
  const pool = fx.plans.find((p: any) => p.plan_id === PLAN_1124).pool
  const symbol = pool.find((r: any[]) => r[1] === 'pool' && r[2] != null)[0]
  const extraBuy = { symbol, created_at: '2026-11-25 01:20:00' }
  const stored = new Map<string, PoolOutcome>()
  const poolStore = { get: async (id: string) => stored.get(id) ?? null, put: async (id: string, v: PoolOutcome) => { stored.set(id, v) } }
  const result = await loadDrawdownCheck(databases({ extraBuy }), { accountId: 1, today: '2026-12-03', heldSymbols: new Set(), closed: weekendsClosed, poolStore, routing: RESEARCH_D1_ROUTING })
  const own = result.own_trades as any
  const row = own.rows.find((r: any) => r.symbol === symbol)
  assert.deepEqual([row.outcome.status, row.outcome.unscored, row.outcome.pool], ['pool_unscored', 2, 702])
  assert.equal(own.matured, 0)
  assert.equal(stored.size, 0)
})

test('loader: a matured entry gets gross minus the full-pool mean; one missing pool label withholds it', async () => {
  const pool = fx.plans.find((p: any) => p.plan_id === PLAN_1124).pool
  const symbol = pool.find((r: any[]) => r[1] === 'pool' && r[2] != null)[0]
  const extraBuy = { symbol, created_at: '2026-11-25 01:20:00' } // hypothetical entry on the 11/24 plan
  const stored = new Map<string, PoolOutcome>()
  const poolStore = { get: async (id: string) => stored.get(id) ?? null, put: async (id: string, v: PoolOutcome) => { stored.set(id, v) } }
  // The 11/24 pool without its 2 unscored names: every remaining name is scored and matured.
  const result = await loadDrawdownCheck(databases({ extraBuy, dropUnscoredPool: true }), { accountId: 1, today: '2026-12-03', heldSymbols: new Set(), closed: weekendsClosed, poolStore, routing: RESEARCH_D1_ROUTING })
  const own = result.own_trades as any
  const row = own.rows.find((r: any) => r.symbol === symbol)
  assert.equal(row.outcome.status, 'matured')
  assert.equal(row.outcome.pool_n, 700)
  assert.ok(Math.abs(row.outcome.actual - (row.outcome.gross - row.outcome.pool_mean)) < 2e-6)
  assert.equal(own.matured, 1)
  assert.equal(stored.get(PLAN_1124)?.n, 700)

  const id = new Map<string, number>(fx.stock_ids).get(pool.find((r: any[]) => r[1] === 'pool' && r[0] !== symbol)[0])!
  const partial = await loadDrawdownCheck(databases({ extraBuy, dropUnscoredPool: true, dropPoolLabel: id }), { accountId: 1, today: '2026-12-03', heldSymbols: new Set(), closed: weekendsClosed, routing: RESEARCH_D1_ROUTING })
  const gap = (partial.own_trades as any).rows.find((r: any) => r.symbol === symbol)
  assert.deepEqual([gap.outcome.status, gap.outcome.matured, gap.outcome.pool], ['pool_incomplete', 699, 700])
})

test('Monte Carlo reference is the paper-sourced run even when a backtest run shares its second', async () => {
  const result = await loadDrawdownCheck(databases({ backtestMcTie: true }), { accountId: 1, today: '2026-12-03', heldSymbols: new Set(), closed: weekendsClosed, routing: RESEARCH_D1_ROUTING })
  const mc = result.references.mc_p95
  assert.ok(mc.status === 'ok' && Math.abs(mc.value + 0.24226716925393452) < 1e-12 && mc.sample_unit === 'nav_sessions')
})

test('Card #620 (Wei B2): rolling_sharpe is display-only, scoped by account_id, uses KV threshold with no hardcoded 0.5, and seeks index', async () => {
  // 1. Unit checks: below threshold, above threshold, missing threshold (never hardcoded 0.5), skips non-finite.
  const rows = [
    { date: '2026-12-01', total_value: 1000000, sharpe_30d: 0.72 },
    { date: '2026-12-02', total_value: 990000, sharpe_30d: 0.35 },
    { date: '2026-12-03', total_value: 995000, sharpe_30d: null },
  ]
  assert.deepEqual(rollingSharpeFromSnapshots(rows, 0.5), {
    as_of: '2026-12-02', sharpe_30d: 0.35, threshold: 0.5, below_threshold: true, display_only: true,
  })
  assert.deepEqual(rollingSharpeFromSnapshots(rows, 0.3), {
    as_of: '2026-12-02', sharpe_30d: 0.35, threshold: 0.3, below_threshold: false, display_only: true,
  })
  assert.deepEqual(rollingSharpeFromSnapshots(rows, null), {
    as_of: '2026-12-02', sharpe_30d: 0.35, threshold: null, below_threshold: null, display_only: true,
  })
  assert.deepEqual(rollingSharpeFromSnapshots([], 0.5), {
    as_of: null, sharpe_30d: null, threshold: 0.5, below_threshold: null, display_only: true,
  })

  // 2. Multi-account isolation & EXPLAIN QUERY PLAN: must filter by account_id and use index (0 SCAN).
  const paper = new DatabaseSync(':memory:')
  paper.exec(readFileSync('domain-schemas/paper.sql', 'utf8'))
  paper.exec(readFileSync('domain-migrations/paper/0005_l4_distribution.sql', 'utf8'))
  paper.exec('INSERT INTO paper_accounts(id) VALUES (1), (2)')
  paper.prepare('INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct, sharpe_30d) VALUES (1, ?, 0, 0, ?, 0, 0, ?)')
    .run('2026-12-02', 950000, 0.42)
  paper.prepare('INSERT INTO paper_daily_snapshots(account_id, date, cash, positions_value, total_value, pnl, pnl_pct, sharpe_30d) VALUES (2, ?, 0, 0, ?, 0, 0, ?)')
    .run('2026-12-03', 1050000, 1.85)
  const plan = (paper.prepare(`EXPLAIN QUERY PLAN ${DRAWDOWN_SNAPSHOTS_SQL}`).all(1) as Array<{ detail: string }>).map((r) => r.detail)
  assert.ok(plan.some((d) => /SEARCH paper_daily_snapshots USING INDEX/.test(d)), JSON.stringify(plan))
  assert.ok(!plan.some((d) => /\bSCAN\b/.test(d)), JSON.stringify(plan))

  const dbs = { ...databases(), paper: sqliteD1(paper) }
  const acc1 = await loadDrawdownCheck(dbs, { accountId: 1, today: '2026-12-03', heldSymbols: new Set(), closed: weekendsClosed, sharpeThreshold: 0.5, routing: RESEARCH_D1_ROUTING })
  assert.deepEqual(acc1.rolling_sharpe, {
    as_of: '2026-12-02', sharpe_30d: 0.42, threshold: 0.5, below_threshold: true, display_only: true,
  })
  const acc2 = await loadDrawdownCheck(dbs, { accountId: 2, today: '2026-12-03', heldSymbols: new Set(), closed: weekendsClosed, sharpeThreshold: 0.5, routing: RESEARCH_D1_ROUTING })
  assert.deepEqual(acc2.rolling_sharpe, {
    as_of: '2026-12-03', sharpe_30d: 1.85, threshold: 0.5, below_threshold: false, display_only: true,
  })
  paper.close()

  // 3. Retirement & single-owner contract checks (riskTriggers.ts, optunaQueue.ts, controllerResearchWorkflows.ts, manifest.json).
  const riskTriggersSrc = readFileSync('src/lib/riskTriggers.ts', 'utf8')
  assert.ok(!riskTriggersSrc.includes('checkRollingSharpe'), 'T1.3 trigger must be removed from riskTriggers.ts')
  assert.ok(!riskTriggersSrc.includes('checkDailyDrawdown'), 'T1.4 trigger must be removed from riskTriggers.ts')
  assert.ok(!riskTriggersSrc.includes('DEFAULT_SHARPE_THRESHOLD'), 'hardcoded 0.5 must be removed from riskTriggers.ts')
  assert.ok(!riskTriggersSrc.includes('DEFAULT_DD_SPIKE_THRESHOLD'), 'hardcoded 0.08 must be removed from riskTriggers.ts')
  assert.ok(!riskTriggersSrc.includes('called from daily-report cron'), 'stale daily-report cron comment must be removed')
  assert.ok(riskTriggersSrc.includes('export async function detectRegimeShift'), 'T1.2 detectRegimeShift must stay intact')

  const optunaQueueSrc = readFileSync('src/lib/optunaQueue.ts', 'utf8')
  assert.ok(!optunaQueueSrc.includes('sharpe_rolling'), 'sharpe_rolling reason must be removed from optunaQueue.ts')
  assert.ok(!optunaQueueSrc.includes('dd_spike'), 'dd_spike reason must be removed from optunaQueue.ts')

  const workflowsSrc = readFileSync('src/lib/controllerResearchWorkflows.ts', 'utf8')
  assert.ok(!workflowsSrc.includes('sharpe_rolling') && !workflowsSrc.includes('dd_spike'), 'retired reasons must be removed from controllerResearchWorkflows.ts')

  const manifest = JSON.parse(readFileSync('../config/kv/manifest.json', 'utf8'))
  assert.equal(manifest.keys['trading:config'].fields['risk.sharpe_rolling_threshold']?.deprecated, true)
  assert.equal(manifest.keys['trading:config'].fields['risk.dd_spike_threshold']?.deprecated, true)
  assert.equal(manifest.keys['trading:risk_config'].fields['portfolio.dailyPnlLossLimit']?.default, -30000)
  assert.equal(manifest.keys['trading:risk_config'].fields['portfolio.dailyPnlLossLimitPct']?.default, -0.03)
})
