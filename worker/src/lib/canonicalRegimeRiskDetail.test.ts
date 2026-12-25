import assert from 'node:assert/strict'
import test from 'node:test'
import { createLocalBindings } from './sqliteTestHarness.testSupport'
import { loadCanonicalRegimeRiskDetail } from '../routes/other'

const CREATE_REGIME_CONTEXT_TABLE = `
CREATE TABLE canonical_regime_context_daily (
  date         TEXT NOT NULL,
  dataset      TEXT NOT NULL,
  field        TEXT NOT NULL,
  category     TEXT NOT NULL DEFAULT 'market',
  value        REAL,
  text_value   TEXT,
  source       TEXT NOT NULL DEFAULT 'finlab',
  lineage_json TEXT NOT NULL DEFAULT '{}',
  as_of_date   TEXT NOT NULL DEFAULT '2026-12-23',
  PRIMARY KEY(date, dataset, field, category, source)
);
`

function spyPrepare(db: D1Database) {
  const executedSql: string[] = []
  const spiedDb = new Proxy(db, {
    get(target, prop, receiver) {
      if (prop === 'prepare') {
        return (query: string) => {
          executedSql.push(query)
          return target.prepare(query)
        }
      }
      const value = Reflect.get(target, prop, receiver)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
  return { spiedDb, executedSql }
}

async function seedWorldIndexStaleRows(db: D1Database) {
  const rows: Array<[string, string, string, string, number]> = [
    ['2026-06-30', 'world_index', 'world_adj_close', 'DJI', 40000],
    ['2026-07-01', 'world_index', 'world_adj_close', 'DJI', 40400],
    ['2026-06-30', 'world_index', 'world_adj_close', 'SPX', 5500],
    ['2026-07-01', 'world_index', 'world_adj_close', 'SPX', 5555],
  ]
  for (const [date, dataset, field, category, value] of rows) {
    await db.prepare(
      `INSERT INTO canonical_regime_context_daily (date, dataset, field, category, value, source, lineage_json, as_of_date)
       VALUES (?, ?, ?, ?, ?, 'finlab', '{}', ?)`,
    ).bind(date, dataset, field, category, value, date).run()
  }
}

async function seedFuturesRows(db: D1Database, includePreviousDate: boolean) {
  const ds = 'futures_institutional_investors_trading_summary'
  const rows: Array<[string, string, string, number]> = [
    // Current date: 2026-12-23
    ['2026-12-23', 'futures_inst_net_trade_lots', '臺股期貨_自營商', 120],
    ['2026-12-23', 'futures_inst_net_oi_lots', '臺股期貨_自營商', -500],
    ['2026-12-23', 'futures_inst_net_trade_amount_k', '臺股期貨_自營商', 540000],
    ['2026-12-23', 'futures_inst_net_oi_amount_k', '臺股期貨_自營商', -2250000],

    ['2026-12-23', 'futures_inst_net_trade_lots', '臺股期貨_投信', 80],
    ['2026-12-23', 'futures_inst_net_oi_lots', '臺股期貨_投信', 25000],
    ['2026-12-23', 'futures_inst_net_trade_amount_k', '臺股期貨_投信', 360000],
    ['2026-12-23', 'futures_inst_net_oi_amount_k', '臺股期貨_投信', 112500000],

    ['2026-12-23', 'futures_inst_net_trade_lots', '臺股期貨_外資及陸資', -1500],
    ['2026-12-23', 'futures_inst_net_oi_lots', '臺股期貨_外資及陸資', -35000],
    ['2026-12-23', 'futures_inst_net_trade_amount_k', '臺股期貨_外資及陸資', -6750000],
    ['2026-12-23', 'futures_inst_net_oi_amount_k', '臺股期貨_外資及陸資', -157500000],
  ]

  if (includePreviousDate) {
    rows.push(
      ['2026-12-22', 'futures_inst_net_oi_lots', '臺股期貨_自營商', -600],
      ['2026-12-22', 'futures_inst_net_oi_amount_k', '臺股期貨_自營商', -2700000],
      ['2026-12-22', 'futures_inst_net_oi_lots', '臺股期貨_投信', 24800],
      ['2026-12-22', 'futures_inst_net_oi_amount_k', '臺股期貨_投信', 111600000],
      ['2026-12-22', 'futures_inst_net_oi_lots', '臺股期貨_外資及陸資', -33000],
      ['2026-12-22', 'futures_inst_net_oi_amount_k', '臺股期貨_外資及陸資', -148500000],
    )
  }

  for (const [date, field, category, value] of rows) {
    await db.prepare(
      `INSERT INTO canonical_regime_context_daily (date, dataset, field, category, value, source, lineage_json, as_of_date)
       VALUES (?, ?, ?, ?, ?, 'finlab', '{}', ?)`,
    ).bind(date, ds, field, category, value, date).run()
  }
}

test('loadCanonicalRegimeRiskDetail: returns exact futures fields without world_index fields or SQL', async () => {
  const mf = createLocalBindings({ d1Databases: ['DB'] })
  try {
    const db = await mf.getD1Database('DB')
    await db.exec(CREATE_REGIME_CONTEXT_TABLE)
    await seedWorldIndexStaleRows(db)
    await seedFuturesRows(db, true)

    const { spiedDb, executedSql } = spyPrepare(db)
    const detail = await loadCanonicalRegimeRiskDetail(spiedDb)

    assert.ok(detail !== null, 'expected non-null regime risk detail when futures rows exist')
    assert.equal('worldAdjCloseChangePct' in detail, false, 'worldAdjCloseChangePct must be removed')
    assert.equal('worldIndexCount' in detail, false, 'worldIndexCount must be removed')

    assert.deepEqual(detail, {
      date: '2026-12-23',
      futuresInstNetTradeLots: -1300,
      futuresInstNetOiLots: -10500,
      futuresInstPreviousNetOiLots: -8800,
      futuresInstNetOiDeltaLots: -1700,
      futuresInstNetTradeAmountK: -5850000,
      futuresInstNetOiAmountK: -47250000,
      futuresInstPreviousNetOiAmountK: -39600000,
      futuresInstNetOiDeltaAmountK: -7650000,
      previousDate: '2026-12-22',
      futuresInstitutionalBreakdown: [
        {
          id: 'dealer',
          label: '自營商',
          category: '臺股期貨_自營商',
          netTradeLots: 120,
          netOiLots: -500,
          netTradeAmountK: 540000,
          netOiAmountK: -2250000,
          previousNetOiLots: -600,
          netOiDeltaLots: 100,
          previousNetOiAmountK: -2700000,
          netOiDeltaAmountK: 450000,
          coverageCount: 4,
          date: '2026-12-23',
          previousDate: '2026-12-22',
        },
        {
          id: 'trust',
          label: '投信',
          category: '臺股期貨_投信',
          netTradeLots: 80,
          netOiLots: 25000,
          netTradeAmountK: 360000,
          netOiAmountK: 112500000,
          previousNetOiLots: 24800,
          netOiDeltaLots: 200,
          previousNetOiAmountK: 111600000,
          netOiDeltaAmountK: 900000,
          coverageCount: 4,
          date: '2026-12-23',
          previousDate: '2026-12-22',
        },
        {
          id: 'foreign',
          label: '外資',
          category: '臺股期貨_外資及陸資',
          netTradeLots: -1500,
          netOiLots: -35000,
          netTradeAmountK: -6750000,
          netOiAmountK: -157500000,
          previousNetOiLots: -33000,
          netOiDeltaLots: -2000,
          previousNetOiAmountK: -148500000,
          netOiDeltaAmountK: -9000000,
          coverageCount: 4,
          date: '2026-12-23',
          previousDate: '2026-12-22',
        },
        {
          id: 'total',
          label: '合計',
          category: '臺股期貨_三大法人合計',
          netTradeLots: -1300,
          netOiLots: -10500,
          netTradeAmountK: -5850000,
          netOiAmountK: -47250000,
          previousNetOiLots: -8800,
          netOiDeltaLots: -1700,
          previousNetOiAmountK: -39600000,
          netOiDeltaAmountK: -7650000,
          coverageCount: 12,
          date: '2026-12-23',
          previousDate: '2026-12-22',
        },
      ],
      coverageCount: 12,
      source: 'canonical_regime_context_daily.finlab',
    })

    assert.equal(executedSql.length, 1, 'should execute only the single futures SQL query')
    assert.equal(
      executedSql.some((sql) => /world_index|world_adj_close/i.test(sql)),
      false,
      'must not send any SQL referencing world_index',
    )
  } finally {
    await mf.dispose()
  }
})

test('loadCanonicalRegimeRiskDetail: returns null when futures rows are absent even if stale 2026-07-01 world_index exists', async () => {
  const mf = createLocalBindings({ d1Databases: ['DB'] })
  try {
    const db = await mf.getD1Database('DB')
    await db.exec(CREATE_REGIME_CONTEXT_TABLE)
    await seedWorldIndexStaleRows(db)

    const { spiedDb, executedSql } = spyPrepare(db)
    const detail = await loadCanonicalRegimeRiskDetail(spiedDb)

    assert.equal(detail, null, 'must return null and never fall back to stale 2026-07-01 world_index date')
    assert.equal(executedSql.length, 1)
    assert.equal(
      executedSql.some((sql) => /world_index|world_adj_close/i.test(sql)),
      false,
      'must not send any SQL referencing world_index',
    )
  } finally {
    await mf.dispose()
  }
})

test('loadCanonicalRegimeRiskDetail: single futures date yields null previousDate and deltas', async () => {
  const mf = createLocalBindings({ d1Databases: ['DB'] })
  try {
    const db = await mf.getD1Database('DB')
    await db.exec(CREATE_REGIME_CONTEXT_TABLE)
    await seedWorldIndexStaleRows(db)
    await seedFuturesRows(db, false)

    const { spiedDb, executedSql } = spyPrepare(db)
    const detail = await loadCanonicalRegimeRiskDetail(spiedDb)

    assert.ok(detail !== null)
    assert.equal(detail.date, '2026-12-23')
    assert.equal(detail.previousDate, null)
    assert.equal(detail.futuresInstPreviousNetOiLots, null)
    assert.equal(detail.futuresInstNetOiDeltaLots, null)
    assert.equal(detail.futuresInstPreviousNetOiAmountK, null)
    assert.equal(detail.futuresInstNetOiDeltaAmountK, null)
    assert.equal('worldAdjCloseChangePct' in detail, false)
    assert.equal('worldIndexCount' in detail, false)
    assert.equal(executedSql.length, 1)
  } finally {
    await mf.dispose()
  }
})
