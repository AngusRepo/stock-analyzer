// Route-level contract tests for GET /portfolio-risk and GET /drawdown-check (Card #535).
// Locks route wiring to loadLatestNavSnapshot, shared snapshot-keyed KV invalidation, and 200 missing-snapshot handling.
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import test, { mock } from 'node:test'
import {
  drawdownCheckCacheKeyPath,
  portfolioRiskCacheKeyPath,
} from './paperPortfolioRisk'
import { buildChampionTradingConfig } from './tradingConfig'
import { resetWorkerReadCacheMemory, workerReadCacheKey } from './workerReadCache'

const AS_OF_NOW = Date.parse('2026-12-04T10:00:00+08:00') // Fri 10:00 Taipei -> twToday() = 2026-12-04

function wrapSqliteAsD1(db: DatabaseSync) {
  const mk = (sql: string, args: unknown[] = []) => ({
    bind: (...vals: unknown[]) => mk(sql, vals),
    all: async <T = Record<string, unknown>>() => ({
      results: db.prepare(sql).all(...(args as any[])) as T[],
    }),
    first: async <T = Record<string, unknown>>() =>
      (db.prepare(sql).get(...(args as any[])) as T | undefined) ?? null,
    run: async () => {
      db.prepare(sql).run(...(args as any[]))
      return { success: true }
    },
  })
  return { prepare: (sql: string) => mk(sql) }
}

function createFixtureHarness(snapshots: Array<{ date: string; total_value: number; sharpe_30d?: number | null }>) {
  const sqlite = new DatabaseSync(':memory:')
  sqlite.exec(`
    CREATE TABLE paper_daily_snapshots (
      account_id INTEGER NOT NULL,
      date TEXT NOT NULL,
      cash REAL NOT NULL DEFAULT 0,
      positions_value REAL NOT NULL DEFAULT 0,
      total_value REAL NOT NULL,
      sharpe_30d REAL
    );
    CREATE UNIQUE INDEX idx_paper_snapshots ON paper_daily_snapshots(account_id, date);
    CREATE TABLE paper_positions (
      account_id INTEGER NOT NULL,
      symbol TEXT NOT NULL,
      shares INTEGER NOT NULL
    );
    CREATE TABLE paper_orders (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      account_id INTEGER NOT NULL,
      symbol TEXT NOT NULL,
      side TEXT NOT NULL,
      shares INTEGER NOT NULL,
      price REAL NOT NULL,
      created_at TEXT NOT NULL,
      note TEXT
    );
    CREATE TABLE l4_portfolio_plans_v1 (
      plan_id TEXT PRIMARY KEY,
      account_id INTEGER NOT NULL,
      signal_date TEXT NOT NULL,
      activated INTEGER NOT NULL DEFAULT 1,
      payload_json TEXT NOT NULL
    );
    CREATE TABLE canonical_market_daily (
      stock_id TEXT NOT NULL,
      date TEXT NOT NULL,
      source TEXT NOT NULL,
      close REAL,
      adj_close REAL,
      volume REAL,
      PRIMARY KEY (stock_id, date, source)
    );
    CREATE TABLE market_breadth (
      date TEXT PRIMARY KEY,
      advance_ratio REAL,
      bull_alignment_pct REAL
    );
    CREATE TABLE stocks (id INTEGER PRIMARY KEY, symbol TEXT NOT NULL, sector TEXT);
    CREATE TABLE market_risk (date TEXT PRIMARY KEY, twii_close REAL, risk_score REAL, risk_level TEXT);
    CREATE TABLE trading_calendar (date TEXT PRIMARY KEY, is_trading_day INTEGER);
    CREATE TABLE backtest_results (
      id INTEGER PRIMARY KEY, run_date TEXT, strategy TEXT, timerange TEXT, total_trades INTEGER, max_drawdown REAL, created_at TEXT
    );
    CREATE TABLE monte_carlo_results (
      id INTEGER PRIMARY KEY, run_date TEXT, source TEXT, n_simulations INTEGER, n_trades INTEGER, mdd_95th REAL, raw_distribution TEXT, created_at TEXT
    );
    CREATE TABLE price_horizon_labels_v1 (
      stock_id INTEGER NOT NULL,
      price_date TEXT NOT NULL,
      entry_date TEXT,
      entry_raw_open REAL,
      entry_adjustment_factor REAL,
      exit_date TEXT,
      exit_raw_close REAL,
      exit_adjustment_factor REAL,
      outcome_known_date TEXT,
      PRIMARY KEY (stock_id, price_date)
    );
  `)
  const insSnap = sqlite.prepare(
    'INSERT INTO paper_daily_snapshots (account_id, date, total_value, sharpe_30d) VALUES (1, ?, ?, ?)',
  )
  for (const s of snapshots) insSnap.run(s.date, s.total_value, s.sharpe_30d ?? null)
  sqlite.prepare('INSERT INTO paper_positions (account_id, symbol, shares) VALUES (1, ?, ?)').run('2330', 1000)

  const insPrice = sqlite.prepare(
    "INSERT INTO canonical_market_daily (stock_id, date, source, close, adj_close, volume) VALUES (?, ?, 'finlab.price', ?, ?, ?)",
  )
  for (const [sym, c1, c2, v] of [['2330', 98, 100, 10000], ['0050', 198, 200, 50000]] as const) {
    insPrice.run(sym, '2026-12-03', c1, c1, v)
    insPrice.run(sym, '2026-12-04', c2, c2, v)
  }
  sqlite.prepare('INSERT INTO stocks (id, symbol, sector) VALUES (1, ?, ?)').run('2330', '半導體')
  sqlite.prepare(
    "INSERT INTO backtest_results VALUES (1, '2026-12-03', 'r33', '2020-2026', 100, 0.12, '2026-12-03T18:00:00Z')",
  ).run()
  sqlite.prepare(
    "INSERT INTO monte_carlo_results VALUES (1, '2026-12-03', 'paper', 1000, 50, 0.15, '{}', '2026-12-03T18:00:00Z')",
  ).run()

  const tradingConfig = buildChampionTradingConfig({
    exit: { swingHardStopPct: -0.07, swingMaxHoldSessions: 10 },
    position: { maxPositions: 5 },
  })
  const kvStore = new Map<string, string>([
    ['db:routing:v1:research', JSON.stringify({ mode: 'd1_only' })],
    ['trading:config', JSON.stringify(tradingConfig)],
    ['trading:risk_config', JSON.stringify({
      portfolio: { greenTargetExposure: 0.9, yellowTargetExposure: 0.6, redTargetExposure: 0.3 },
      position: { maxSingleNamePct: 0.25, maxPerSector: 3, correlationThreshold: 0.75, correlationWindow: 20, minCorrelationOverlap: 10 },
      order: { maxVolumeParticipation: 0.1 },
    })],
  ])
  const kvGets: string[] = []
  const kvPuts: string[] = []
  const KV = {
    get: async (key: string, type?: string) => {
      kvGets.push(key)
      const val = kvStore.get(key)
      if (val == null) return null
      return type === 'json' ? JSON.parse(val) : val
    },
    put: async (key: string, value: string) => {
      kvPuts.push(key)
      kvStore.set(key, value)
    },
    delete: async (key: string) => {
      kvStore.delete(key)
    },
  }

  const d1 = wrapSqliteAsD1(sqlite)
  const env: any = {
    STOCKVISION_AUTH_TOKEN: 'fixture-only',
    KV,
    DB: d1,
  }

  const request = async (path: string) => {
    const { paper } = await import('../routes/paper')
    const waits: Promise<unknown>[] = []
    const ctx: any = {
      waitUntil: (p: Promise<unknown>) => { waits.push(p) },
      passThroughOnException: () => {},
    }
    const res = await paper.request(path, { headers: { Authorization: 'Bearer fixture-only' } }, env, ctx)
    await Promise.all(waits)
    return { status: res.status, body: await res.json() as any }
  }

  return { paperSqlite: sqlite, kvStore, kvGets, kvPuts, request }
}

test('GET /portfolio-risk sources nav & nav_source from latest paper_daily_snapshots row', async () => {
  resetWorkerReadCacheMemory()
  mock.timers.enable({ apis: ['Date'], now: AS_OF_NOW })
  try {
    const h = createFixtureHarness([
      { date: '2026-12-03', total_value: 930_000 },
      { date: '2026-12-04', total_value: 947_405.68 },
    ])
    const res = await h.request('/portfolio-risk')
    assert.equal(res.status, 200)
    assert.equal(res.body.status, 'success')
    assert.equal(res.body.nav, Math.round(947_405.68))
    assert.deepEqual(res.body.nav_source, {
      kind: 'paper_daily_snapshot',
      date: '2026-12-04',
      total_value: 947_405.68,
      basis: 'same_session',
    })
    const exposure = res.body.metrics.find((m: any) => m.key === 'exposure')
    assert.equal(exposure.value, Math.round((100_000 / 947_405.68) * 10_000) / 10_000)
    assert.equal(exposure.reason, null)
  } finally {
    mock.timers.reset()
    resetWorkerReadCacheMemory()
  }
})

test('same-day snapshot total_value update rotates KV cache keys on both /portfolio-risk and /drawdown-check', async () => {
  resetWorkerReadCacheMemory()
  mock.timers.enable({ apis: ['Date'], now: AS_OF_NOW })
  try {
    const h = createFixtureHarness([
      { date: '2026-12-03', total_value: 950_000, sharpe_30d: 1.2 },
      { date: '2026-12-04', total_value: 947_405.68, sharpe_30d: 1.1 },
    ])
    const expectedRiskKey1 = workerReadCacheKey('paper:portfolio-risk:v4', {
      k: portfolioRiskCacheKeyPath('2026-12-04', { date: '2026-12-04', total_value: 947_405.68 }, [{ symbol: '2330', shares: 1000 }]),
    })
    const expectedDdKey1 = workerReadCacheKey('paper:drawdown-check:v3', {
      k: drawdownCheckCacheKeyPath('2026-12-04', { date: '2026-12-04', total_value: 947_405.68 }, ['2330']),
    })

    const r1 = await h.request('/portfolio-risk')
    const d1 = await h.request('/drawdown-check')
    assert.equal(r1.status, 200)
    assert.equal(d1.status, 200)
    assert.equal(r1.body.nav_source.total_value, 947_405.68)
    assert.equal(d1.body.drawdown.current_nav, 947_405.68)
    assert.ok(h.kvPuts.includes(expectedRiskKey1), `expected KV put for ${expectedRiskKey1}, got ${h.kvPuts.join(', ')}`)
    assert.ok(h.kvPuts.includes(expectedDdKey1), `expected KV put for ${expectedDdKey1}, got ${h.kvPuts.join(', ')}`)

    // Rewrite same-day snapshot total_value without clearing memory or KV cache.
    h.paperSqlite.prepare("UPDATE paper_daily_snapshots SET total_value = 960000 WHERE account_id = 1 AND date = '2026-12-04'").run()
    h.kvGets.length = 0
    h.kvPuts.length = 0

    const expectedRiskKey2 = workerReadCacheKey('paper:portfolio-risk:v4', {
      k: portfolioRiskCacheKeyPath('2026-12-04', { date: '2026-12-04', total_value: 960_000 }, [{ symbol: '2330', shares: 1000 }]),
    })
    const expectedDdKey2 = workerReadCacheKey('paper:drawdown-check:v3', {
      k: drawdownCheckCacheKeyPath('2026-12-04', { date: '2026-12-04', total_value: 960_000 }, ['2330']),
    })
    assert.notEqual(expectedRiskKey2, expectedRiskKey1)
    assert.notEqual(expectedDdKey2, expectedDdKey1)

    const r2 = await h.request('/portfolio-risk')
    const d2 = await h.request('/drawdown-check')
    assert.equal(r2.status, 200)
    assert.equal(d2.status, 200)
    assert.equal(r2.body.nav, 960_000)
    assert.equal(r2.body.nav_source.total_value, 960_000)
    assert.equal(d2.body.drawdown.current_nav, 960_000)
    assert.ok(h.kvGets.includes(expectedRiskKey2), `expected KV get for ${expectedRiskKey2}`)
    assert.ok(h.kvPuts.includes(expectedRiskKey2), `expected KV put for ${expectedRiskKey2}`)
    assert.ok(h.kvGets.includes(expectedDdKey2), `expected KV get for ${expectedDdKey2}`)
    assert.ok(h.kvPuts.includes(expectedDdKey2), `expected KV put for ${expectedDdKey2}`)
  } finally {
    mock.timers.reset()
    resetWorkerReadCacheMemory()
  }
})

test('GET /portfolio-risk returns 200 with exposure.reason=nav_snapshot_missing when account has no snapshots', async () => {
  resetWorkerReadCacheMemory()
  mock.timers.enable({ apis: ['Date'], now: AS_OF_NOW })
  try {
    const h = createFixtureHarness([])
    const res = await h.request('/portfolio-risk')
    assert.equal(res.status, 200)
    assert.equal(res.body.nav, null)
    assert.deepEqual(res.body.nav_source, {
      kind: 'paper_daily_snapshot',
      date: null,
      total_value: null,
      basis: 'unknown',
    })
    const exposure = res.body.metrics.find((m: any) => m.key === 'exposure')
    assert.equal(exposure.value, null)
    assert.equal(exposure.reason, 'nav_snapshot_missing')
  } finally {
    mock.timers.reset()
    resetWorkerReadCacheMemory()
  }
})

test('LATEST_NAV_SNAPSHOT_SQL ignores non-positive latest row to match /drawdown-check', async () => {
  resetWorkerReadCacheMemory()
  mock.timers.enable({ apis: ['Date'], now: AS_OF_NOW })
  try {
    const h = createFixtureHarness([
      { date: '2026-12-03', total_value: 950_000 },
      { date: '2026-12-04', total_value: 0 },
    ])
    const r = await h.request('/portfolio-risk')
    const d = await h.request('/drawdown-check')
    assert.equal(r.status, 200)
    assert.equal(d.status, 200)
    assert.equal(r.body.nav_source.date, '2026-12-03')
    assert.equal(r.body.nav_source.total_value, 950_000)
    assert.equal(d.body.drawdown.as_of, '2026-12-03')
    assert.equal(d.body.drawdown.current_nav, 950_000)
  } finally {
    mock.timers.reset()
    resetWorkerReadCacheMemory()
  }
})

test('F8 (Wei 12/25 AQ): GET /drawdown-check returns 200 with current drawdown and unavailable references when research routing KV is missing', async () => {
  resetWorkerReadCacheMemory()
  mock.timers.enable({ apis: ['Date'], now: AS_OF_NOW })
  try {
    const h = createFixtureHarness([
      { date: '2026-12-03', total_value: 950_000 },
      { date: '2026-12-04', total_value: 920_000 },
    ])
    h.kvStore.delete('db:routing:v1:research')
    const d = await h.request('/drawdown-check')
    assert.equal(d.status, 200)
    assert.equal(d.body.status, 'success')
    assert.equal(d.body.drawdown.current_nav, 920_000)
    assert.equal(d.body.references.backtest_mdd.status, 'missing')
    assert.equal(d.body.references.backtest_mdd.reason, 'research_routing_unavailable')
    assert.equal(d.body.references.mc_p95.status, 'missing')
    assert.equal(d.body.references.mc_p95.reason, 'research_routing_unavailable')
  } finally {
    mock.timers.reset()
    resetWorkerReadCacheMemory()
  }
})
