import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import type { Bindings } from '../types'
import {
  LIVE_CANONICAL_RESTRICTION_DETAIL_SQL,
  LIVE_CANONICAL_RESTRICTION_ROWS_CTE,
  LIVE_CANONICAL_RESTRICTION_SET_SQL,
  finlabTradingRestrictionCutoff,
  loadTradingRestrictionBuckets,
  loadTradingRestrictionSet,
} from './tradingRestrictions'

const MARKET_SCHEMA_SQL = readFileSync('domain-schemas/market.sql', 'utf8')
const FINLAB_SOURCE = 'finlab.trading_attention'

// Pre-rewrite live_current canonical SQL from origin/main (899e4b5e) used strictly as equivalence oracle.
const OLD_ORACLE_SET_SQL = `
  SELECT symbol, source, MAX(source_date) AS latest_source_date
    FROM canonical_trading_restrictions
   WHERE 1 = 1
     AND COALESCE(active, 1) = 1
     AND (start_date IS NULL OR start_date <= ?)
     AND (end_date IS NULL OR end_date >= ?)
     AND (source != 'finlab.trading_attention' OR source_date >= ?)
   GROUP BY symbol, source
`

const OLD_ORACLE_DETAIL_SQL = `
  SELECT symbol, restriction_type, source
    FROM canonical_trading_restrictions
   WHERE 1 = 1
     AND COALESCE(active, 1) = 1
     AND (start_date IS NULL OR start_date <= ?)
     AND (end_date IS NULL OR end_date >= ?)
     AND (source != 'finlab.trading_attention' OR source_date >= ?)
`

const OLD_ORACLE_DETAIL_WITH_DATE_SQL = `
  SELECT symbol, restriction_type, source, source_date
    FROM canonical_trading_restrictions
   WHERE 1 = 1
     AND COALESCE(active, 1) = 1
     AND (start_date IS NULL OR start_date <= ?)
     AND (end_date IS NULL OR end_date >= ?)
     AND (source != 'finlab.trading_attention' OR source_date >= ?)
`

const OLD_ORACLE_GOV_SET_SQL = `
  SELECT symbol
    FROM stock_trading_restrictions
   WHERE 1 = 1
     AND COALESCE(active, 1) = 1
     AND (start_date IS NULL OR start_date <= ?)
     AND (end_date IS NULL OR end_date >= ?)
`

const OLD_ORACLE_GOV_DETAIL_SQL = `
  SELECT symbol, restriction_type, source
    FROM stock_trading_restrictions
   WHERE 1 = 1
     AND COALESCE(active, 1) = 1
     AND (start_date IS NULL OR start_date <= ?)
     AND (end_date IS NULL OR end_date >= ?)
     AND LOWER(COALESCE(restriction_type, '')) IN ('punished','disposition','delisting','suspended','halted','untradable','data_untrusted','execution_block')
`

function createPrng(seed: number): () => number {
  let state = seed >>> 0
  return () => {
    state = (state + 0x6d2b79f5) >>> 0
    let t = Math.imul(state ^ (state >>> 15), 1 | state)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

function randInt(rng: () => number, min: number, maxInclusive: number): number {
  return min + Math.floor(rng() * (maxInclusive - min + 1))
}

function pick<T>(rng: () => number, items: readonly T[]): T {
  return items[Math.floor(rng() * items.length)]
}

function isoDay(offset: number): string {
  const base = new Date('2026-10-01T00:00:00.000Z')
  base.setUTCDate(base.getUTCDate() + offset)
  return base.toISOString().slice(0, 10)
}

function createFullMarketDb(): DatabaseSync {
  const db = new DatabaseSync(':memory:')
  db.exec(MARKET_SCHEMA_SQL)
  return db
}

const FUZZ_SOURCES = [
  FINLAB_SOURCE,
  FINLAB_SOURCE,
  FINLAB_SOURCE,
  FINLAB_SOURCE,
  'official.twse_notice',
  'official.twse_punish',
  'official.tpex_notice',
  'official.tpex_punish',
  'official.twse_halt',
  'aaa.custom',
  'zzz.custom',
  'finlab.trading_attentio',
  'finlab.trading_attention_x',
] as const

const FUZZ_SYMBOLS = [
  '2330',
  '2317',
  '1101',
  '6488',
  '3008 ',
  ' 00679B ',
  'ABC',
  '00878',
  '2887Z1',
] as const

const FUZZ_TYPES = ['attention', 'disposition', 'halted', 'delisting', 'suspended'] as const

function populateCanonicalDb(seed: number, rowCount: number): DatabaseSync {
  const db = createFullMarketDb()
  const rng = createPrng(seed)
  const insert = db.prepare(`
    INSERT OR IGNORE INTO canonical_trading_restrictions (
      symbol, restriction_type, source, source_date, start_date, end_date, lineage_json, active
    ) VALUES (?, ?, ?, ?, ?, ?, '{}', ?)
  `)
  db.exec('BEGIN')
  for (let i = 0; i < rowCount; i += 1) {
    const src = pick(rng, FUZZ_SOURCES)
    const sdOffset = randInt(rng, 0, 80)
    const sourceDate = isoDay(sdOffset)
    const startChoice = randInt(rng, 0, 2)
    const startDate = startChoice === 0
      ? null
      : startChoice === 1
        ? sourceDate
        : isoDay(sdOffset + randInt(rng, -3, 3))
    const endChoice = randInt(rng, 0, 2)
    const endDate = endChoice === 0
      ? null
      : endChoice === 1
        ? isoDay(sdOffset + randInt(rng, 0, 40))
        : isoDay(sdOffset + 31)
    const active = pick(rng, [0, 1, 1])
    insert.run(
      pick(rng, FUZZ_SYMBOLS),
      pick(rng, FUZZ_TYPES),
      src,
      sourceDate,
      startDate,
      endDate,
      active,
    )
  }
  db.exec('COMMIT')
  return db
}

function multisetKey(rows: Array<Record<string, unknown>>, fields: string[]): string[] {
  return rows
    .map((row) => JSON.stringify(fields.map((field) => row[field] ?? null)))
    .sort()
}

function explainLines(db: DatabaseSync, sql: string, params: string[]): string[] {
  const rows = db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params) as Array<{ detail?: string }>
  return rows.map((row) => String(row.detail ?? ''))
}

const ALLOWED_CTE_SCAN = /SCAN (restriction_sources|s|live_rows|\(subquery-\d+\))$/

function checkCanonicalPlanGuards(lines: string[]): { ok: boolean; reasons: string[] } {
  const reasons: string[] = []
  for (const line of lines) {
    if (/\bSCAN\b/.test(line) && !ALLOWED_CTE_SCAN.test(line)) {
      reasons.push(`disallowed SCAN: ${line}`)
    }
  }
  const hasNonFinlabSeek = lines.some((line) =>
    line.includes('SEARCH r USING INDEX idx_canonical_trading_restrictions_source_active (source=? AND active=?)'),
  )
  if (!hasNonFinlabSeek) {
    reasons.push('missing non-FinLab idx_canonical_trading_restrictions_source_active seek')
  }
  const hasFinlabRangeSeek = lines.some((line) =>
    line.includes('idx_canonical_trading_restrictions_source_active (source=? AND active=? AND source_date>?)'),
  )
  if (!hasFinlabRangeSeek) {
    reasons.push('missing FinLab idx_canonical_trading_restrictions_source_active range seek')
  }
  return { ok: reasons.length === 0, reasons }
}

function cleanSymbolForOracle(value: unknown): string {
  const m = String(value ?? '').trim().match(/^(\d{4,6}(?:[A-Z][A-Z0-9]?)?)(?:[ \t]+[^\d].*)?$/)
  return m && m[1].length <= 6 ? m[1] : ''
}

const HARD_TYPES_FOR_ORACLE = new Set([
  'delisting',
  'suspended',
  'halted',
  'untradable',
  'data_untrusted',
  'execution_block',
])

function isHardRestrictionTypeForOracle(type: unknown, source: unknown): boolean {
  const normalizedType = String(type ?? '').trim().toLowerCase()
  const normalizedSource = String(source ?? '').trim().toLowerCase()
  if (HARD_TYPES_FOR_ORACLE.has(normalizedType)) return true
  if (normalizedType === 'attention' || normalizedSource.includes('attention') || normalizedSource.includes('notice')) return false
  if (normalizedType === 'disposition' || normalizedSource.includes('punish') || normalizedSource.includes('disposition')) return true
  return false
}

function wrapSqliteAsFakeD1(db: DatabaseSync, recordedSql: string[] = []): Bindings {
  const prepare = (sql: string) => {
    recordedSql.push(sql)
    let params: unknown[] = []
    return {
      bind(...values: unknown[]) {
        params = values
        return this
      },
      async all() {
        return { results: db.prepare(sql).all(...(params as any[])) }
      },
      async first() {
        return db.prepare(sql).get(...(params as any[])) ?? null
      },
      async run() {
        return { success: true, meta: { changes: Number(db.prepare(sql).run(...(params as any[])).changes) } }
      },
    }
  }
  const adapter = {
    prepare,
    async batch(statements: Array<{ run(): Promise<unknown> }>) {
      db.exec('BEGIN')
      try {
        const out = []
        for (const s of statements) out.push(await s.run())
        db.exec('COMMIT')
        return out
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    },
  }
  const kv = {
    async get(_key: string, _type?: string) {
      return null
    },
    async put() {},
  }
  return { DB: adapter, KV: kv } as unknown as Bindings
}

test('(a) NOT NULL guard: both restriction tables keep active INTEGER NOT NULL DEFAULT 1', () => {
  for (const table of ['canonical_trading_restrictions', 'stock_trading_restrictions']) {
    const ddlMatch = MARKET_SCHEMA_SQL.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))
    assert.ok(ddlMatch, `DDL for ${table} must exist in domain-schemas/market.sql`)
    assert.match(
      ddlMatch[0],
      /\bactive\s+INTEGER NOT NULL DEFAULT 1\b/,
      `${table}.active must stay INTEGER NOT NULL DEFAULT 1 — active = 1 和 COALESCE(active,1)=1 等價的前提`,
    )
  }
  assert.ok(!LIVE_CANONICAL_RESTRICTION_DETAIL_SQL.includes('MAX(source_date)'), 'detail SQL must not contain MAX(source_date)')
  assert.ok(!LIVE_CANONICAL_RESTRICTION_SET_SQL.includes('INDEXED BY'), 'set SQL must not use INDEXED BY')
  assert.ok(!LIVE_CANONICAL_RESTRICTION_DETAIL_SQL.includes('INDEXED BY'), 'detail SQL must not use INDEXED BY')
})

test('(b) equivalence fuzz: skip-scan live SQL matches pre-rewrite COALESCE oracle across 120 datasets x 13 dates, empty table, and unseen source', () => {
  const newDetailWithDateSql = `${LIVE_CANONICAL_RESTRICTION_ROWS_CTE}\nSELECT symbol, restriction_type, source, source_date FROM live_rows`

  // Empty table case
  const emptyDb = createFullMarketDb()
  const emptyTradeDate = '2026-12-09'
  const emptyCutoff = finlabTradingRestrictionCutoff(emptyTradeDate)
  assert.deepEqual(emptyDb.prepare(LIVE_CANONICAL_RESTRICTION_SET_SQL).all(emptyTradeDate, emptyCutoff), [])
  assert.deepEqual(emptyDb.prepare(LIVE_CANONICAL_RESTRICTION_DETAIL_SQL).all(emptyTradeDate, emptyCutoff), [])
  assert.deepEqual(emptyDb.prepare(OLD_ORACLE_SET_SQL).all(emptyTradeDate, emptyTradeDate, emptyCutoff), [])
  assert.deepEqual(emptyDb.prepare(OLD_ORACLE_DETAIL_SQL).all(emptyTradeDate, emptyTradeDate, emptyCutoff), [])
  emptyDb.close()

  // Unseen custom source (proves no whitelist fail-open)
  const customDb = createFullMarketDb()
  customDb.prepare(`
    INSERT INTO canonical_trading_restrictions (
      symbol, restriction_type, source, source_date, start_date, end_date, lineage_json, active
    ) VALUES ('2330', 'disposition', 'zzz.custom', '2026-12-09', '2026-12-08', '2026-12-15', '{}', 1)
  `).run()
  const customRows = customDb.prepare(LIVE_CANONICAL_RESTRICTION_DETAIL_SQL).all('2026-12-09', finlabTradingRestrictionCutoff('2026-12-09')) as Array<{
    symbol: string
    restriction_type: string
    source: string
  }>
  assert.deepEqual(
    customRows.map((row) => ({ symbol: row.symbol, restriction_type: row.restriction_type, source: row.source })),
    [{ symbol: '2330', restriction_type: 'disposition', source: 'zzz.custom' }],
    'unseen source zzz.custom must still be returned by skip-scan without any whitelist',
  )
  customDb.close()

  // 120 deterministic datasets x 13 tradeDates = 1,560 cases
  const datasetCount = 120
  const tradeDateOffsets = Array.from({ length: 13 }, (_, idx) => idx * 7)
  let checkedCases = 0

  for (let seed = 1; seed <= datasetCount; seed += 1) {
    const sizeRng = createPrng(seed * 7919)
    const rowCount = randInt(sizeRng, 0, 400)
    const db = populateCanonicalDb(seed, rowCount)

    const oldSetStmt = db.prepare(OLD_ORACLE_SET_SQL)
    const newSetStmt = db.prepare(LIVE_CANONICAL_RESTRICTION_SET_SQL)
    const oldDetailStmt = db.prepare(OLD_ORACLE_DETAIL_SQL)
    const newDetailStmt = db.prepare(LIVE_CANONICAL_RESTRICTION_DETAIL_SQL)
    const oldDetailDateStmt = db.prepare(OLD_ORACLE_DETAIL_WITH_DATE_SQL)
    const newDetailDateStmt = db.prepare(newDetailWithDateSql)

    for (const offset of tradeDateOffsets) {
      const tradeDate = isoDay(offset)
      const cutoff = finlabTradingRestrictionCutoff(tradeDate)

      const oldSet = multisetKey(oldSetStmt.all(tradeDate, tradeDate, cutoff) as Array<Record<string, unknown>>, ['symbol', 'source', 'latest_source_date'])
      const newSet = multisetKey(newSetStmt.all(tradeDate, cutoff) as Array<Record<string, unknown>>, ['symbol', 'source', 'latest_source_date'])
      assert.deepEqual(newSet, oldSet, `set mismatch on seed=${seed}, tradeDate=${tradeDate}`)

      const oldDetail = multisetKey(oldDetailStmt.all(tradeDate, tradeDate, cutoff) as Array<Record<string, unknown>>, ['symbol', 'restriction_type', 'source'])
      const newDetail = multisetKey(newDetailStmt.all(tradeDate, cutoff) as Array<Record<string, unknown>>, ['symbol', 'restriction_type', 'source'])
      assert.deepEqual(newDetail, oldDetail, `detail mismatch on seed=${seed}, tradeDate=${tradeDate}`)

      const oldDetailDate = multisetKey(oldDetailDateStmt.all(tradeDate, tradeDate, cutoff) as Array<Record<string, unknown>>, ['symbol', 'restriction_type', 'source', 'source_date'])
      const newDetailDate = multisetKey(newDetailDateStmt.all(tradeDate, cutoff) as Array<Record<string, unknown>>, ['symbol', 'restriction_type', 'source', 'source_date'])
      assert.deepEqual(newDetailDate, oldDetailDate, `detail+date mismatch on seed=${seed}, tradeDate=${tradeDate}`)

      checkedCases += 1
    }
    db.close()
  }

  assert.ok(checkedCases >= 1000, `expected >= 1000 fuzz cases, got ${checkedCases}`)
})

test('(c) EXPLAIN QUERY PLAN: canonical skip-scan and governance active=1 queries never SCAN physical tables', async () => {
  const db = populateCanonicalDb(42, 300)
  const tradeDate = '2026-12-09'
  const cutoff = finlabTradingRestrictionCutoff(tradeDate)

  const setPlan = explainLines(db, LIVE_CANONICAL_RESTRICTION_SET_SQL, [tradeDate, cutoff])
  const setCheck = checkCanonicalPlanGuards(setPlan)
  assert.ok(setCheck.ok, `LIVE_CANONICAL_RESTRICTION_SET_SQL plan failed: ${setCheck.reasons.join('; ')}\n${setPlan.join('\n')}`)

  const detailPlan = explainLines(db, LIVE_CANONICAL_RESTRICTION_DETAIL_SQL, [tradeDate, cutoff])
  const detailCheck = checkCanonicalPlanGuards(detailPlan)
  assert.ok(detailCheck.ok, `LIVE_CANONICAL_RESTRICTION_DETAIL_SQL plan failed: ${detailCheck.reasons.join('; ')}\n${detailPlan.join('\n')}`)

  // Capture actual live governance SQL emitted by loadTradingRestrictionBuckets
  const recordedSql: string[] = []
  const env = wrapSqliteAsFakeD1(db, recordedSql)
  await loadTradingRestrictionBuckets(env, tradeDate, { refreshOfficialIfStale: false })
  const govQueries = recordedSql.filter((sql) => sql.includes('stock_trading_restrictions'))
  assert.equal(govQueries.length, 2, 'expected 2 live stock_trading_restrictions queries (set + detail)')

  for (const govSql of govQueries) {
    const govPlan = explainLines(db, govSql, [tradeDate, tradeDate])
    assert.ok(
      govPlan.some((line) => line.includes('SEARCH stock_trading_restrictions USING INDEX idx_stock_trading_restrictions_active_symbol (active=?)')),
      `governance query must use idx_stock_trading_restrictions_active_symbol (active=?):\n${govPlan.join('\n')}`,
    )
    assert.ok(
      govPlan.every((line) => !/\bSCAN\b/.test(line)),
      `governance query must not SCAN:\n${govPlan.join('\n')}`,
    )
  }

  db.close()
})

test('(d) index-removal guard: dropping idx_canonical_trading_restrictions_source_active breaks the EXPLAIN guard', () => {
  const db = populateCanonicalDb(42, 300)
  db.exec('DROP INDEX idx_canonical_trading_restrictions_source_active')
  const tradeDate = '2026-12-09'
  const cutoff = finlabTradingRestrictionCutoff(tradeDate)

  const setPlan = explainLines(db, LIVE_CANONICAL_RESTRICTION_SET_SQL, [tradeDate, cutoff])
  const setCheck = checkCanonicalPlanGuards(setPlan)
  assert.equal(setCheck.ok, false, 'dropping source_active index must cause set plan guard to fail')

  const detailPlan = explainLines(db, LIVE_CANONICAL_RESTRICTION_DETAIL_SQL, [tradeDate, cutoff])
  const detailCheck = checkCanonicalPlanGuards(detailPlan)
  assert.equal(detailCheck.ok, false, 'dropping source_active index must cause detail plan guard to fail')

  db.close()
})

test('(e) end-to-end equivalence: loadTradingRestrictionBuckets and loadTradingRestrictionSet match old oracle SQL', async () => {
  const db = populateCanonicalDb(7, 320)
  // Add active & inactive governance rows to verify both tables end-to-end
  db.prepare(`
    INSERT INTO stock_trading_restrictions (symbol, restriction_type, start_date, end_date, source, active)
    VALUES
      ('8001', 'delisting', '2026-10-01', '2026-12-31', 'gov.delist', 1),
      ('8002', 'attention', '2026-10-01', '2026-12-31', 'gov.notice', 1),
      ('8003', 'suspended', '2026-10-01', '2026-12-31', 'gov.suspend', 0)
  `).run()

  const tradeDate = isoDay(56) // 2026-11-26
  const cutoff = finlabTradingRestrictionCutoff(tradeDate)
  const env = wrapSqliteAsFakeD1(db)

  const buckets = await loadTradingRestrictionBuckets(env, tradeDate, { refreshOfficialIfStale: false })
  const restrictionSet = await loadTradingRestrictionSet(env, tradeDate)

  // Recompute expected outputs strictly from the old COALESCE oracle SQL + same JS rules
  const expectedRiskSymbols = new Set<string>()
  const expectedSourceCounts: Record<string, number> = {}
  let expectedLatestSourceDate: string | null = null

  const oldCanonicalSetRows = db.prepare(OLD_ORACLE_SET_SQL).all(tradeDate, tradeDate, cutoff) as Array<{
    symbol: string | null
    source: string | null
    latest_source_date: string | null
  }>
  for (const row of oldCanonicalSetRows) {
    const symbol = cleanSymbolForOracle(row.symbol)
    if (!symbol) continue
    expectedRiskSymbols.add(symbol)
    const src = row.source || 'canonical_trading_restrictions'
    expectedSourceCounts[src] = (expectedSourceCounts[src] ?? 0) + 1
    if (row.latest_source_date && (!expectedLatestSourceDate || row.latest_source_date > expectedLatestSourceDate)) {
      expectedLatestSourceDate = row.latest_source_date
    }
  }

  const oldGovSetRows = db.prepare(OLD_ORACLE_GOV_SET_SQL).all(tradeDate, tradeDate) as Array<{ symbol: string | null }>
  const govSymbols = oldGovSetRows.map((row) => cleanSymbolForOracle(row.symbol)).filter(Boolean)
  for (const symbol of govSymbols) expectedRiskSymbols.add(symbol)
  if (govSymbols.length) {
    expectedSourceCounts.stock_trading_restrictions = (expectedSourceCounts.stock_trading_restrictions ?? 0) + govSymbols.length
  }

  const expectedHardSymbols = new Set<string>()
  const expectedHardSourceCounts: Record<string, number> = {}

  const oldCanonicalDetailRows = db.prepare(OLD_ORACLE_DETAIL_SQL).all(tradeDate, tradeDate, cutoff) as Array<{
    symbol: string | null
    restriction_type: string | null
    source: string | null
  }>
  for (const row of oldCanonicalDetailRows) {
    const symbol = cleanSymbolForOracle(row.symbol)
    if (!symbol || !isHardRestrictionTypeForOracle(row.restriction_type, row.source)) continue
    expectedHardSymbols.add(symbol)
    const src = row.source || 'canonical_trading_restrictions'
    expectedHardSourceCounts[src] = (expectedHardSourceCounts[src] ?? 0) + 1
  }

  const oldGovDetailRows = db.prepare(OLD_ORACLE_GOV_DETAIL_SQL).all(tradeDate, tradeDate) as Array<{
    symbol: string | null
    restriction_type: string | null
    source: string | null
  }>
  for (const row of oldGovDetailRows) {
    const symbol = cleanSymbolForOracle(row.symbol)
    if (!symbol) continue
    expectedHardSymbols.add(symbol)
    const src = row.source || 'stock_trading_restrictions'
    expectedHardSourceCounts[src] = (expectedHardSourceCounts[src] ?? 0) + 1
  }

  assert.deepEqual([...buckets.hardBlockedSymbols].sort(), [...expectedHardSymbols].sort())
  assert.deepEqual([...buckets.riskEvidenceSymbols].sort(), [...expectedRiskSymbols].sort())
  assert.deepEqual(buckets.sourceCounts, expectedSourceCounts)
  assert.deepEqual(buckets.hardSourceCounts, expectedHardSourceCounts)
  assert.equal(buckets.freshness.canonicalLatestSourceDate, expectedLatestSourceDate)
  assert.equal(buckets.evidenceStatus.completeness, 'COMPLETE')

  assert.deepEqual([...restrictionSet.symbols].sort(), [...expectedRiskSymbols].sort())
  assert.deepEqual(restrictionSet.sourceCounts, expectedSourceCounts)
  assert.equal(restrictionSet.freshness.canonicalLatestSourceDate, expectedLatestSourceDate)
  assert.equal(restrictionSet.evidenceStatus.completeness, 'COMPLETE')

  db.close()
})
