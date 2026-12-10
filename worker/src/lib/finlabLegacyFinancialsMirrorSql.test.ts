import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  FINLAB_LEGACY_VALUATION_MIRROR_SQL,
  runFinLabFinancialsMirror,
  syncLegacyFinancialsFromFinLabCanonical,
} from './updateOrchestrator'

interface SqliteD1Hooks {
  onBind?: (sql: string, values: unknown[]) => void
  onQuery?: (sql: string, args: unknown[]) => void
}

interface InternalPreparedStatement {
  readonly __sql: string
  readonly __args: () => unknown[]
  bind: (...values: unknown[]) => InternalPreparedStatement
  first: <T = unknown>() => Promise<T | null>
  all: <T = unknown>() => Promise<{ results: T[]; success: true; meta: { changes: number } }>
  run: () => Promise<{ success: true; meta: { changes: number }; results: [] }>
}

function sqliteD1(sql: DatabaseSync, hooks: SqliteD1Hooks = {}): D1Database {
  return {
    prepare(query: string) {
      let args: unknown[] = []
      const stmt: InternalPreparedStatement = {
        __sql: query,
        __args: () => args,
        bind(...values: unknown[]) {
          hooks.onBind?.(query, values)
          args = values
          return stmt
        },
        async first<T = unknown>() {
          hooks.onQuery?.(query, args)
          return (sql.prepare(query).get(...(args as any[])) as T | undefined) ?? null
        },
        async all<T = unknown>() {
          hooks.onQuery?.(query, args)
          const results = sql.prepare(query).all(...(args as any[])) as T[]
          return { results, success: true, meta: { changes: 0 } }
        },
        async run() {
          hooks.onQuery?.(query, args)
          const info = sql.prepare(query).run(...(args as any[]))
          return { success: true, meta: { changes: Number(info.changes) }, results: [] }
        },
      }
      return stmt
    },
    async batch(statements: D1PreparedStatement[]) {
      const results = []
      for (const raw of statements) {
        const stmt = raw as unknown as InternalPreparedStatement
        results.push(await stmt.run())
      }
      return results
    },
  } as unknown as D1Database
}

function fixture(hooks: SqliteD1Hooks = {}) {
  const sql = new DatabaseSync(':memory:')
  sql.exec(readFileSync('domain-schemas/core.sql', 'utf8'))
  sql.exec(readFileSync('domain-schemas/market.sql', 'utf8'))
  sql.exec(readFileSync('domain-schemas/ops.sql', 'utf8'))
  // HC-D4 schema drift: domain-schemas/market.sql omits these 4 columns present in prod via
  // domain-migrations/market/0004_legacy_schema_alignment.sql:5-8.
  sql.exec('ALTER TABLE financials ADD COLUMN operating_income REAL;')
  sql.exec('ALTER TABLE financials ADD COLUMN net_income REAL;')
  sql.exec('ALTER TABLE financials ADD COLUMN total_assets REAL;')
  sql.exec('ALTER TABLE financials ADD COLUMN total_liabilities REAL;')
  return { sql, env: { DB: sqliteD1(sql, hooks) } as any }
}

function plain<T>(value: T): T {
  return JSON.parse(JSON.stringify(value))
}

function seedStock(sql: DatabaseSync, id: number, symbol: string, name = symbol, market = 'TWSE') {
  sql.prepare(
    `INSERT INTO stocks (id, symbol, name, market, in_current_watchlist) VALUES (?, ?, ?, ?, 1)`,
  ).run(id, symbol, name, market)
}

function seedCanonical(
  sql: DatabaseSync,
  row: {
    stock_id: string
    period: string
    available_date: string
    as_of_date: string
    source: string
    pe?: number | null
    pb?: number | null
    dividend_yield?: number | null
    eps?: number | null
    revenue?: number | null
    roe?: number | null
  },
) {
  sql.prepare(`
    INSERT INTO canonical_fundamental_features (
      stock_id, period, market_segment, report_date, available_date,
      pe, pb, dividend_yield, eps, revenue, roe,
      source, lineage_json, as_of_date
    ) VALUES (?, ?, 'LISTED_OTC', ?, ?, ?, ?, ?, ?, ?, ?, ?, '{}', ?)
  `).run(
    row.stock_id,
    row.period,
    row.available_date,
    row.available_date,
    row.pe ?? null,
    row.pb ?? null,
    row.dividend_yield ?? null,
    row.eps ?? null,
    row.revenue ?? null,
    row.roe ?? null,
    row.source,
    row.as_of_date,
  )
}

test('real schema executes valuation mirror for 3 stocks with existing 2026Q3 without adding rows', async () => {
  const f = fixture()
  try {
    const target = '2026-12-04'
    seedStock(f.sql, 1, '2330', 'TSMC')
    seedStock(f.sql, 2, '2317', 'HonHai')
    seedStock(f.sql, 3, '2454', 'MediaTek')

    const insertFin = f.sql.prepare(
      `INSERT INTO financials (stock_id, period, period_type, eps, pe, pb, dividend_yield) VALUES (?, '2026Q3', 'quarterly', ?, ?, ?, ?)`,
    )
    insertFin.run(1, 12.5, 18.0, 5.0, 1.5)
    insertFin.run(2, 3.2, 11.0, 1.8, 3.0)
    insertFin.run(3, 16.0, 19.5, 4.2, 4.1)

    seedCanonical(f.sql, {
      stock_id: '2330', period: target, available_date: target, as_of_date: target,
      source: 'finlab.daily_valuation', pe: 21.4, pb: 6.2, dividend_yield: 1.8,
    })
    seedCanonical(f.sql, {
      stock_id: '2317', period: target, available_date: target, as_of_date: target,
      source: 'finlab.daily_valuation', pe: 14.2, pb: 2.1, dividend_yield: 3.4,
    })
    seedCanonical(f.sql, {
      stock_id: '2454', period: target, available_date: target, as_of_date: target,
      source: 'finlab.daily_valuation', pe: 22.8, pb: 5.5, dividend_yield: 4.6,
    })

    const res = await syncLegacyFinancialsFromFinLabCanonical(f.env, target)
    assert.deepEqual(res, { financialRows: 0, valuationRows: 3 })

    const rows = plain(f.sql.prepare(
      `SELECT stock_id, period, eps, pe, pb, dividend_yield FROM financials ORDER BY stock_id, period`,
    ).all() as Array<Record<string, unknown>>)
    assert.equal(rows.length, 3)
    assert.deepEqual(rows[0], { stock_id: 1, period: '2026Q3', eps: 12.5, pe: 21.4, pb: 6.2, dividend_yield: 1.8 })
    assert.deepEqual(rows[1], { stock_id: 2, period: '2026Q3', eps: 3.2, pe: 14.2, pb: 2.1, dividend_yield: 3.4 })
    assert.deepEqual(rows[2], { stock_id: 3, period: '2026Q3', eps: 16.0, pe: 22.8, pb: 5.5, dividend_yield: 4.6 })
  } finally {
    f.sql.close()
  }
})

test('exact date: prior-day daily_valuation yields valuationRows=0 and leaves financials unchanged', async () => {
  const f = fixture()
  try {
    seedStock(f.sql, 1, '2330', 'TSMC')
    f.sql.prepare(
      `INSERT INTO financials (stock_id, period, period_type, eps, pe, pb, dividend_yield) VALUES (1, '2026Q3', 'quarterly', 12.5, 18.0, 5.0, 1.5)`,
    ).run()
    seedCanonical(f.sql, {
      stock_id: '2330', period: '2026-12-03', available_date: '2026-12-03', as_of_date: '2026-12-03',
      source: 'finlab.daily_valuation', pe: 99.9, pb: 9.9, dividend_yield: 9.9,
    })

    const res = await syncLegacyFinancialsFromFinLabCanonical(f.env, '2026-12-04')
    assert.deepEqual(res, { financialRows: 0, valuationRows: 0 })

    const row = plain(f.sql.prepare(`SELECT pe, pb, dividend_yield FROM financials WHERE stock_id = 1 AND period = '2026Q3'`).get())
    assert.deepEqual(row, { pe: 18.0, pb: 5.0, dividend_yield: 1.5 })
  } finally {
    f.sql.close()
  }
})

test('as_of_date guard: rows materialized after targetDate are excluded', async () => {
  const f = fixture()
  try {
    const target = '2026-12-04'
    seedStock(f.sql, 1, '2330', 'TSMC')
    seedStock(f.sql, 2, '2317', 'HonHai')
    f.sql.prepare(`INSERT INTO financials (stock_id, period, period_type, pe, pb, dividend_yield) VALUES (1, '2026Q3', 'quarterly', 18.0, 5.0, 1.5)`).run()
    f.sql.prepare(`INSERT INTO financials (stock_id, period, period_type, pe, pb, dividend_yield) VALUES (2, '2026Q3', 'quarterly', 11.0, 1.8, 3.0)`).run()

    // Future as_of_date (> targetDate): must be excluded.
    seedCanonical(f.sql, {
      stock_id: '2330', period: target, available_date: target, as_of_date: '2026-12-05',
      source: 'finlab.daily_valuation', pe: 30.0, pb: 8.0, dividend_yield: 0.9,
    })
    // Valid as_of_date (<= targetDate): must be admitted.
    seedCanonical(f.sql, {
      stock_id: '2317', period: target, available_date: target, as_of_date: target,
      source: 'finlab.daily_valuation', pe: 14.5, pb: 2.2, dividend_yield: 3.3,
    })

    const res = await syncLegacyFinancialsFromFinLabCanonical(f.env, target)
    assert.deepEqual(res, { financialRows: 0, valuationRows: 1 })

    const tsmc = plain(f.sql.prepare(`SELECT pe, pb, dividend_yield FROM financials WHERE stock_id = 1 AND period = '2026Q3'`).get())
    const honhai = plain(f.sql.prepare(`SELECT pe, pb, dividend_yield FROM financials WHERE stock_id = 2 AND period = '2026Q3'`).get())
    assert.deepEqual(tsmc, { pe: 18.0, pb: 5.0, dividend_yield: 1.5 })
    assert.deepEqual(honhai, { pe: 14.5, pb: 2.2, dividend_yield: 3.3 })
  } finally {
    f.sql.close()
  }
})

test('Plan B2: canonical financial statement rows do not add periods or overwrite facts in financials', async () => {
  const f = fixture()
  try {
    seedStock(f.sql, 1, '2330', 'TSMC')
    f.sql.prepare(
      `INSERT INTO financials (stock_id, period, period_type, eps, revenue, roe) VALUES (1, '2026Q3', 'quarterly', 12.3, 750000000, 28.5)`,
    ).run()
    seedCanonical(f.sql, {
      stock_id: '2330', period: '2026-11-16', available_date: '2026-11-16', as_of_date: '2026-11-16',
      source: 'finlab.fundamental_factor_diversity', eps: 15.5, revenue: 999000000000, roe: 32.0,
    })

    const res = await syncLegacyFinancialsFromFinLabCanonical(f.env, '2026-12-04')
    assert.deepEqual(res, { financialRows: 0, valuationRows: 0 })

    const rows = plain(f.sql.prepare(`SELECT period, eps, revenue, roe FROM financials WHERE stock_id = 1 ORDER BY period`).all())
    assert.deepEqual(rows, [{ period: '2026Q3', eps: 12.3, revenue: 750000000, roe: 28.5 }])
  } finally {
    f.sql.close()
  }
})

test('valuation write target: updates MAX(period) when quarterly row exists, inserts current quarter when none exists', async () => {
  const f = fixture()
  try {
    const target = '2026-12-04'
    seedStock(f.sql, 1, '2330', 'TSMC')
    seedStock(f.sql, 2, '6999', 'NewCo')

    // Stock 1 has two quarterly rows; valuation must land on MAX(period) = 2026Q3.
    f.sql.prepare(`INSERT INTO financials (stock_id, period, period_type, eps, pe) VALUES (1, '2026Q2', 'quarterly', 10.0, 17.0)`).run()
    f.sql.prepare(`INSERT INTO financials (stock_id, period, period_type, eps, pe) VALUES (1, '2026Q3', 'quarterly', 12.5, 18.0)`).run()

    seedCanonical(f.sql, {
      stock_id: '2330', period: target, available_date: target, as_of_date: target,
      source: 'finlab.daily_valuation', pe: 21.0, pb: 6.1, dividend_yield: 1.9,
    })
    seedCanonical(f.sql, {
      stock_id: '6999', period: target, available_date: target, as_of_date: target,
      source: 'finlab.daily_valuation', pe: 25.0, pb: 3.5, dividend_yield: 2.2,
    })

    const res = await syncLegacyFinancialsFromFinLabCanonical(f.env, target)
    assert.deepEqual(res, { financialRows: 0, valuationRows: 2 })

    const s1 = plain(f.sql.prepare(`SELECT period, eps, pe, pb, dividend_yield FROM financials WHERE stock_id = 1 ORDER BY period`).all())
    assert.deepEqual(s1, [
      { period: '2026Q2', eps: 10.0, pe: 17.0, pb: null, dividend_yield: null },
      { period: '2026Q3', eps: 12.5, pe: 21.0, pb: 6.1, dividend_yield: 1.9 },
    ])

    const s2 = plain(f.sql.prepare(`SELECT period, period_type, pe, pb, dividend_yield FROM financials WHERE stock_id = 2 ORDER BY period`).all())
    assert.deepEqual(s2, [
      { period: '2026Q4', period_type: 'quarterly', pe: 25.0, pb: 3.5, dividend_yield: 2.2 },
    ])
  } finally {
    f.sql.close()
  }
})

test('EXPLAIN QUERY PLAN: valuation seek and MAX(period) never SCAN, with or without idx_fin_stock_period', () => {
  const f = fixture()
  try {
    const valuationSql = FINLAB_LEGACY_VALUATION_MIRROR_SQL('?,?')
    const maxPeriodSql = `SELECT MAX(period) FROM financials WHERE stock_id=? AND period LIKE '%Q%'`
    const seekPattern = /SEARCH canonical_fundamental_features USING INDEX \w+ \(stock_id=\? AND source=\? AND available_date=\?\)/

    const assertPlans = (phase: string) => {
      const valPlan = f.sql
        .prepare(`EXPLAIN QUERY PLAN ${valuationSql}`)
        .all('2330', '2317', '2026-12-04', '2026-12-04')
        .map((row) => String(row.detail))
      const maxPlan = f.sql
        .prepare(`EXPLAIN QUERY PLAN ${maxPeriodSql}`)
        .all(1)
        .map((row) => String(row.detail))

      assert.ok(!valPlan.some((line) => /^SCAN\b/.test(line)), `${phase} valuation plan scanned: ${valPlan.join(' | ')}`)
      assert.ok(valPlan.some((line) => seekPattern.test(line)), `${phase} valuation plan missed seek index: ${valPlan.join(' | ')}`)
      assert.ok(!maxPlan.some((line) => /^SCAN\b/.test(line)), `${phase} MAX(period) plan scanned: ${maxPlan.join(' | ')}`)
    }

    assertPlans('without idx_fin_stock_period (post-0018)')
    f.sql.exec('CREATE INDEX IF NOT EXISTS idx_fin_stock_period ON financials(stock_id, period);')
    assertPlans('with idx_fin_stock_period (rollback)')
  } finally {
    f.sql.close()
  }
})

test('runFinLabFinancialsMirror logs ops warn and resolves with error when canonical query throws', async () => {
  const f = fixture({
    onQuery(query) {
      if (query.includes('FROM canonical_fundamental_features')) {
        throw new Error('D1_ERROR: no such column: simulated_fault')
      }
    },
  })
  try {
    seedStock(f.sql, 1, '2330', 'TSMC')
    const res = await runFinLabFinancialsMirror(f.env, '2026-12-04')
    assert.equal(res.financialRows, 0)
    assert.equal(res.valuationRows, 0)
    assert.equal(res.error, 'D1_ERROR: no such column: simulated_fault')

    const logs = f.sql.prepare(
      `SELECT level, cron_name, message, meta FROM system_logs WHERE cron_name = 'wave2-finlab-financials-mirror'`,
    ).all() as Array<{ level: string; cron_name: string; message: string; meta: string }>
    assert.equal(logs.length, 1)
    assert.equal(logs[0].level, 'warn')
    assert.equal(logs[0].cron_name, 'wave2-finlab-financials-mirror')
    assert.match(logs[0].message, /D1_ERROR: no such column: simulated_fault/)
    assert.deepEqual(JSON.parse(logs[0].meta), { run_date: '2026-12-04' })
  } finally {
    f.sql.close()
  }
})

test('runFinLabFinancialsMirror still resolves cleanly when both canonical query and ops log write throw', async () => {
  const f = fixture({
    onQuery(query) {
      if (query.includes('FROM canonical_fundamental_features')) {
        throw new Error('D1_ERROR: canonical_down')
      }
      if (query.includes('INSERT INTO system_logs')) {
        throw new Error('D1_ERROR: ops_down')
      }
    },
  })
  try {
    seedStock(f.sql, 1, '2330', 'TSMC')
    const res = await runFinLabFinancialsMirror(f.env, '2026-12-04')
    assert.equal(res.financialRows, 0)
    assert.equal(res.valuationRows, 0)
    assert.equal(res.error, 'D1_ERROR: canonical_down')
  } finally {
    f.sql.close()
  }
})

test('valuation mirror chunks >= 250 active identities so no statement exceeds D1 100 bound SQL variables', async () => {
  const MAX_D1_BIND_VARS = 100
  let maxBindObserved = 0
  let valuationSelectCalls = 0
  const f = fixture({
    onBind(query, values) {
      if (values.length > maxBindObserved) maxBindObserved = values.length
      if (values.length > MAX_D1_BIND_VARS) {
        throw new Error(`D1_ERROR: too many SQL variables (${values.length} > ${MAX_D1_BIND_VARS})`)
      }
      if (query.includes('FROM canonical_fundamental_features')) {
        valuationSelectCalls += 1
      }
    },
  })
  try {
    const target = '2026-12-04'
    const totalStocks = 260
    const insertFin = f.sql.prepare(
      `INSERT INTO financials (stock_id, period, period_type, eps, pe, pb, dividend_yield) VALUES (?, '2026Q3', 'quarterly', 1.5, 10.0, 1.0, 2.0)`,
    )
    for (let i = 1; i <= totalStocks; i++) {
      const symbol = String(2000 + i)
      seedStock(f.sql, i, symbol, `Stock_${symbol}`)
      insertFin.run(i)
      seedCanonical(f.sql, {
        stock_id: symbol,
        period: target,
        available_date: target,
        as_of_date: target,
        source: 'finlab.daily_valuation',
        pe: Number((15 + (i % 20) * 0.5).toFixed(2)),
        pb: Number((1.5 + (i % 10) * 0.1).toFixed(2)),
        dividend_yield: 3.2,
      })
    }

    const res = await syncLegacyFinancialsFromFinLabCanonical(f.env, target)
    assert.deepEqual(res, { financialRows: 0, valuationRows: totalStocks })
    assert.ok(maxBindObserved <= MAX_D1_BIND_VARS, `expected <= ${MAX_D1_BIND_VARS} bound variables, saw ${maxBindObserved}`)
    assert.equal(maxBindObserved, 92)
    assert.equal(valuationSelectCalls, Math.ceil(totalStocks / 90))

    for (const checkId of [1, 91, totalStocks]) {
      const row = plain(
        f.sql.prepare(`SELECT pe, pb, dividend_yield FROM financials WHERE stock_id = ? AND period = '2026Q3'`).get(checkId),
      ) as { pe: number; pb: number; dividend_yield: number }
      assert.equal(row.pe, Number((15 + (checkId % 20) * 0.5).toFixed(2)))
      assert.equal(row.pb, Number((1.5 + (checkId % 10) * 0.1).toFixed(2)))
      assert.equal(row.dividend_yield, 3.2)
    }
  } finally {
    f.sql.close()
  }
})
