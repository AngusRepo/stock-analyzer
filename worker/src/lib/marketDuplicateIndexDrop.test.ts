import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { test } from 'node:test'

// HC-D2 MIG-1 (Board #508): locks market migration 0018.
// Drops 7 redundant indexes whose columns & order duplicate UNIQUE sqlite_autoindex_*_1 plus
// 2 strict prefix duplicates (design D3), keeping every query plan equivalent with zero new SCAN / TEMP B-TREE.
const coreSchema = readFileSync('domain-schemas/core.sql', 'utf8')
const marketSchema = readFileSync('domain-schemas/market.sql', 'utf8')
const migration0018 = readFileSync('domain-migrations/market/0018_drop_unique_duplicate_indexes.sql', 'utf8')

const TARGET_TABLES = [
  'stock_prices',
  'technical_indicators',
  'financials',
  'chip_data',
  'monthly_revenue',
  'margin_data',
  'shareholding',
  'sector_flow_stocks',
  'canonical_institutional_amount_daily',
] as const

const DROPPED_INDEXES = [
  'idx_prices_stock_date',
  'idx_ti_stock_date',
  'idx_fin_stock_period',
  'idx_chip_symbol_date',
  'idx_monthly_revenue_stock_date',
  'idx_margin_data_stock_date',
  'idx_shareholding_stock_date',
  'idx_sfs_date_theme',
  'idx_canonical_institutional_amount_date',
] as const

const ROLLBACK_CREATES = [
  'CREATE INDEX IF NOT EXISTS idx_prices_stock_date ON stock_prices(stock_id, date);',
  'CREATE INDEX IF NOT EXISTS idx_ti_stock_date ON technical_indicators(stock_id, date);',
  'CREATE INDEX IF NOT EXISTS idx_fin_stock_period ON financials(stock_id, period);',
  'CREATE INDEX IF NOT EXISTS idx_chip_symbol_date ON chip_data(symbol, date);',
  'CREATE INDEX IF NOT EXISTS idx_monthly_revenue_stock_date ON monthly_revenue(stock_id, date);',
  'CREATE INDEX IF NOT EXISTS idx_margin_data_stock_date ON margin_data(stock_id, date);',
  'CREATE INDEX IF NOT EXISTS idx_shareholding_stock_date ON shareholding(stock_id, date);',
  'CREATE INDEX IF NOT EXISTS idx_sfs_date_theme ON sector_flow_stocks(date, theme);',
  'CREATE INDEX IF NOT EXISTS idx_canonical_institutional_amount_date ON canonical_institutional_amount_daily(date DESC, market_segment);',
]

function indexColumns(db: DatabaseSync, indexName: string): string[] {
  const rows = db.prepare(`PRAGMA index_info("${indexName}")`).all() as Array<{ seqno: number; name: string }>
  return rows.sort((a, b) => a.seqno - b.seqno).map((r) => r.name)
}

function indexNamesForTables(db: DatabaseSync): Record<string, string[]> {
  const out: Record<string, string[]> = {}
  for (const table of TARGET_TABLES) {
    const list = db.prepare(`PRAGMA index_list("${table}")`).all() as Array<{ name: string }>
    out[table] = list.map((r) => r.name).sort()
  }
  return out
}

test('domain-schemas/market.sql has zero non-auto duplicates of UNIQUE autoindexes and excludes D3 prefix duplicates', () => {
  const db = new DatabaseSync(':memory:')
  try {
    db.exec(marketSchema)
    const allNames = new Set<string>()
    for (const table of TARGET_TABLES) {
      const list = db.prepare(`PRAGMA index_list("${table}")`).all() as Array<{ name: string; origin: string }>
      const autoCols = new Set(
        list
          .filter((idx) => idx.name.startsWith('sqlite_autoindex_'))
          .map((idx) => indexColumns(db, idx.name).join(',')),
      )
      for (const idx of list) {
        allNames.add(idx.name)
        if (!idx.name.startsWith('sqlite_autoindex_')) {
          const cols = indexColumns(db, idx.name).join(',')
          assert.equal(autoCols.has(cols), false, `${table}.${idx.name} (${cols}) duplicates a UNIQUE autoindex`)
        }
      }
    }
    for (const dropped of DROPPED_INDEXES) {
      assert.equal(allNames.has(dropped), false, `dropped index ${dropped} must not exist in domain-schemas/market.sql`)
      assert.ok(migration0018.includes(`DROP INDEX IF EXISTS ${dropped};`), `market 0018 must drop ${dropped}`)
    }
  } finally {
    db.close()
  }
})

test('sequential domain-migrations/market/*.sql through 0018 produce the exact same index set across the 9 tables as domain-schemas/market.sql', () => {
  const dbSchema = new DatabaseSync(':memory:')
  const dbMig = new DatabaseSync(':memory:')
  try {
    dbSchema.exec('PRAGMA foreign_keys=OFF')
    dbSchema.exec(marketSchema)

    dbMig.exec('PRAGMA foreign_keys=OFF')
    const files = readdirSync('domain-migrations/market')
      .filter((name) => name.endsWith('.sql'))
      .sort()
    assert.equal(files.at(-1), '0018_drop_unique_duplicate_indexes.sql')
    for (const file of files) {
      dbMig.exec(readFileSync(`domain-migrations/market/${file}`, 'utf8'))
    }
    assert.deepEqual(indexNamesForTables(dbMig), indexNamesForTables(dbSchema))
  } finally {
    dbSchema.close()
    dbMig.close()
  }
})

test('Q1 representative queries across all 9 market tables keep equivalent SEARCH plans with zero new SCAN or TEMP B-TREE', () => {
  const dbBefore = new DatabaseSync(':memory:')
  const dbAfter = new DatabaseSync(':memory:')
  try {
    for (const db of [dbBefore, dbAfter]) {
      db.exec('PRAGMA foreign_keys=OFF')
      db.exec(coreSchema)
      db.exec(marketSchema)
    }
    // Recreate the 9 pre-0018 indexes on dbBefore to compare exact before/after plans.
    for (const stmt of ROLLBACK_CREATES) dbBefore.exec(stmt)

    const cases: Array<{ label: string; table: string; sql: string; binds: SQLInputValue[]; expectIdx: RegExp }> = [
      {
        label: 'stocks.ts:194 daily-bars',
        table: 'stock_prices',
        sql: 'SELECT stock_id, date, open, high, low, close FROM stock_prices WHERE stock_id IN (?, ?) AND date>=? ORDER BY stock_id, date',
        binds: [1, 2, '2026-01-01'],
        expectIdx: /sqlite_autoindex_stock_prices_1/,
      },
      {
        label: 'technicalIndicators.ts:449 latest-70',
        table: 'stock_prices',
        sql: 'SELECT date, close, high, low, volume FROM stock_prices WHERE stock_id=? AND date<=? ORDER BY date DESC LIMIT 70',
        binds: [1, '2026-12-01'],
        expectIdx: /sqlite_autoindex_stock_prices_1/,
      },
      {
        label: 'localMaintenance.ts:76 technical_indicators',
        table: 'technical_indicators',
        sql: 'SELECT date, ma5, ma10, rsi14 FROM technical_indicators WHERE stock_id=? ORDER BY date DESC LIMIT 200',
        binds: [1],
        expectIdx: /sqlite_autoindex_technical_indicators_1/,
      },
      {
        label: 'fundamentalData.ts:208 financials',
        table: 'financials',
        sql: 'SELECT * FROM financials WHERE stock_id=? ORDER BY period DESC LIMIT ?',
        binds: [1, 8],
        expectIdx: /sqlite_autoindex_financials_1/,
      },
      {
        label: 'stocks.ts:403 chip_data range',
        table: 'chip_data',
        sql: 'SELECT * FROM chip_data WHERE symbol=? AND date>=? ORDER BY date',
        binds: ['2330', '2026-01-01'],
        expectIdx: /sqlite_autoindex_chip_data_1/,
      },
      {
        label: 'retrain_trigger.py:1865 monthly_revenue',
        table: 'monthly_revenue',
        sql: 'SELECT stock_id, date, revenue_yoy, revenue_mom, revenue FROM monthly_revenue WHERE stock_id IN (?, ?) AND date >= ? ORDER BY stock_id, date',
        binds: [1, 2, '2026-01-01'],
        expectIdx: /sqlite_autoindex_monthly_revenue_1/,
      },
      {
        label: 'payload_builder.py:1060 margin_data',
        table: 'margin_data',
        sql: "SELECT m1.stock_id, m1.margin_balance, m1.short_ratio FROM margin_data m1 INNER JOIN (SELECT stock_id, MAX(replace(date, '-', '')) AS max_date FROM margin_data WHERE stock_id IN (?, ?) AND replace(date, '-', '') <= replace(?, '-', '') GROUP BY stock_id) m2 ON m1.stock_id = m2.stock_id AND replace(m1.date, '-', '') = m2.max_date",
        binds: [1, 2, '2026-12-01'],
        expectIdx: /sqlite_autoindex_margin_data_1/,
      },
      {
        label: 'payload_builder.py:1083 shareholding',
        table: 'shareholding',
        sql: "SELECT s1.stock_id, s1.retail_pct FROM shareholding s1 INNER JOIN (SELECT stock_id, MAX(replace(date, '-', '')) AS max_date FROM shareholding WHERE stock_id IN (?, ?) AND replace(date, '-', '') <= replace(?, '-', '') GROUP BY stock_id) s2 ON s1.stock_id = s2.stock_id AND replace(s1.date, '-', '') = s2.max_date",
        binds: [1, 2, '2026-12-01'],
        expectIdx: /sqlite_autoindex_shareholding_1/,
      },
      {
        label: 'marketScreener.ts:1968 sector_flow_stocks',
        table: 'sector_flow_stocks',
        sql: 'SELECT * FROM sector_flow_stocks WHERE date = ? AND theme = ?',
        binds: ['2026-12-01', 'AI'],
        expectIdx: /idx_sector_flow_stocks_date_theme_class_net/,
      },
      {
        label: 'other.ts:891 canonical_institutional_amount_daily',
        table: 'canonical_institutional_amount_daily',
        sql: 'SELECT date, market_segment, investor, net_amount FROM canonical_institutional_amount_daily WHERE date = (SELECT MAX(date) FROM canonical_institutional_amount_daily) AND market_segment = ?',
        binds: ['TWSE'],
        expectIdx: /idx_canonical_institutional_amount_daily_date/,
      },
    ]

    const countOf = (plan: string[], re: RegExp) => plan.filter((line) => re.test(line)).length
    for (const c of cases) {
      const before = dbBefore.prepare(`EXPLAIN QUERY PLAN ${c.sql}`).all(...c.binds).map((r) => String(r.detail))
      const after = dbAfter.prepare(`EXPLAIN QUERY PLAN ${c.sql}`).all(...c.binds).map((r) => String(r.detail))
      const afterJoined = after.join(' | ')
      assert.match(afterJoined, c.expectIdx, `${c.label}: ${afterJoined}`)
      assert.ok(!after.some((line) => new RegExp(`^SCAN ${c.table}\\b`).test(line)), `${c.label} must not SCAN ${c.table}: ${afterJoined}`)
      assert.ok(
        countOf(after, /USE TEMP B-TREE/) <= countOf(before, /USE TEMP B-TREE/),
        `${c.label} added TEMP B-TREE: before=${before.join(' | ')} after=${afterJoined}`,
      )
    }
  } finally {
    dbBefore.close()
    dbAfter.close()
  }
})
