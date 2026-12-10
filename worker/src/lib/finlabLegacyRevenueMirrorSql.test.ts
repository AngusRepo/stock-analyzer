import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import {
  LEGACY_MIRROR_SYMBOLS_PER_STATEMENT,
  syncLegacyRevenueFromFinLabCanonical,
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
  return { sql, env: { DB: sqliteD1(sql, hooks) } as any }
}

function plain<T>(value: T): T {
  return JSON.parse(JSON.stringify(value))
}

test('revenue mirror chunks >= 250 active identities so no statement exceeds D1 100 bound SQL variables', async () => {
  const MAX_D1_BIND_VARS = 100

  let maxBindObserved = 0
  let revenueSelectCalls = 0
  const f = fixture({
    onBind(query, values) {
      if (values.length > maxBindObserved) maxBindObserved = values.length
      if (values.length > MAX_D1_BIND_VARS) {
        throw new Error(`D1_ERROR: too many SQL variables (${values.length} > ${MAX_D1_BIND_VARS})`)
      }
      if (query.includes('FROM canonical_revenue_monthly')) {
        revenueSelectCalls += 1
      }
    },
  })

  try {
    const target = '2026-12-09'
    const revenueMonth = '2026-11-10'
    const totalStocks = 260

    const insertStock = f.sql.prepare(
      `INSERT INTO stocks (id, symbol, name, market, in_current_watchlist) VALUES (?, ?, ?, 'TWSE', 1)`,
    )
    const insertCanonicalRevenue = f.sql.prepare(
      `INSERT INTO canonical_revenue_monthly
         (stock_id, revenue_month, market_segment, revenue, mom, yoy, source, lineage_json, as_of_date)
       VALUES (?, ?, 'listed', ?, ?, ?, 'finlab.monthly_revenue', '{}', ?)`,
    )

    for (let i = 1; i <= totalStocks; i++) {
      const symbol = String(2000 + i)
      const revenue = 100_000 + i * 1_000
      const yoy = Number((5 + (i % 15) * 0.5).toFixed(2))
      const mom = Number((-2 + (i % 9) * 0.4).toFixed(2))
      insertStock.run(i, symbol, `Stock_${symbol}`)
      insertCanonicalRevenue.run(symbol, revenueMonth, revenue, mom, yoy, target)
    }

    const written = await syncLegacyRevenueFromFinLabCanonical(f.env, target)
    assert.equal(written, totalStocks)
    assert.ok(
      maxBindObserved <= MAX_D1_BIND_VARS,
      `expected <= ${MAX_D1_BIND_VARS} bound variables, saw ${maxBindObserved}`,
    )
    assert.equal(maxBindObserved, 92)
    assert.equal(revenueSelectCalls, Math.ceil(totalStocks / 90))
    assert.equal(revenueSelectCalls, 3)

    for (const checkId of [1, 91, totalStocks]) {
      const row = plain(
        f.sql
          .prepare(`SELECT revenue, revenue_yoy, revenue_mom FROM monthly_revenue WHERE stock_id = ? AND date = ?`)
          .get(checkId, revenueMonth),
      ) as { revenue: number; revenue_yoy: number; revenue_mom: number }
      assert.equal(row.revenue, 100_000 + checkId * 1_000)
      assert.equal(row.revenue_yoy, Number((5 + (checkId % 15) * 0.5).toFixed(2)))
      assert.equal(row.revenue_mom, Number((-2 + (checkId % 9) * 0.4).toFixed(2)))
    }
  } finally {
    f.sql.close()
  }
})

test('LEGACY_MIRROR_SYMBOLS_PER_STATEMENT default stays <= 90 so +2 date binds stay within D1 100-variable cap', () => {
  assert.equal(LEGACY_MIRROR_SYMBOLS_PER_STATEMENT, 90)
  assert.ok(LEGACY_MIRROR_SYMBOLS_PER_STATEMENT + 2 <= 100)
})
