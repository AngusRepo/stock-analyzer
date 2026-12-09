import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import {
  fetchTwseFinancials,
  fetchTwseValuation,
  parseTwseFinancialsRows,
  parseTwseValuationBody,
} from './twseValuationApi'

test('parseTwseValuationBody parses live TWSE BWIBBU_ALL fields order (pe at idx 2, dividend_yield at idx 3, pb at idx 4)', () => {
  const rows = parseTwseValuationBody({
    stat: 'OK',
    fields: ['股票代號', '股票名稱', '本益比', '殖利率(%)', '股價淨值比'],
    data: [
      ['2330', '台積電', '21.68', '1.03', '7.89'],
      ['2002', '中鋼', '437.50', '0.86', '0.89'],
      ['2317', '鴻海', '13.13', '3.30', '1.54'],
    ],
  })

  assert.deepEqual(rows, [
    { symbol: '2330', pe: 21.68, dividend_yield: 1.03, pb: 7.89 },
    { symbol: '2002', pe: 437.5, dividend_yield: 0.86, pb: 0.89 },
    { symbol: '2317', pe: 13.13, dividend_yield: 3.3, pb: 1.54 },
  ])
})

test('parseTwseValuationBody maps columns dynamically when TWSE fields order changes (e.g. 7-column BWIBBU_d layout)', () => {
  const rows = parseTwseValuationBody({
    stat: 'OK',
    fields: ['證券代號', '證券名稱', '殖利率(%)', '股利年度', '本益比', '股價淨值比', '財報年/季'],
    data: [
      ['2330', '台積電', '1.03', '114', '21.68', '7.89', '115/3'],
      ['2002', '中鋼', '0.86', '114', '437.50', '0.89', '115/3'],
    ],
  })

  assert.deepEqual(rows, [
    { symbol: '2330', pe: 21.68, dividend_yield: 1.03, pb: 7.89 },
    { symbol: '2002', pe: 437.5, dividend_yield: 0.86, pb: 0.89 },
  ])
})

test('parseTwseValuationBody falls back to verified BWIBBU_ALL indices when fields header is omitted', () => {
  const rows = parseTwseValuationBody({
    stat: 'OK',
    data: [['2454', '聯發科', '60.72', '1.42', '12.95']],
  })

  assert.deepEqual(rows, [
    { symbol: '2454', pe: 60.72, dividend_yield: 1.42, pb: 12.95 },
  ])
})

test('parseTwseValuationBody handles comma-formatted PE >= 1000, zero values, dashes, blanks, and N/A', () => {
  const rows = parseTwseValuationBody({
    stat: 'OK',
    fields: ['股票代號', '股票名稱', '本益比', '殖利率(%)', '股價淨值比'],
    data: [
      ['1436', '華友聯', '3,410.00', '14.81', '1.18'],
      ['3504', '揚明光', '1,113.75', '0.00', '1.78'],
      ['2409', '友達', '-', '0.00', '0.72'],
      ['9999', '測試空白', '', '--', 'N/A'],
    ],
  })

  assert.deepEqual(rows, [
    { symbol: '1436', pe: 3410, dividend_yield: 14.81, pb: 1.18 },
    { symbol: '3504', pe: 1113.75, dividend_yield: 0, pb: 1.78 },
    { symbol: '2409', pe: null, dividend_yield: 0, pb: 0.72 },
    { symbol: '9999', pe: null, dividend_yield: null, pb: null },
  ])
})

test('parseTwseValuationBody filters out non-stock codes and rejects non-OK or malformed payloads', () => {
  const rows = parseTwseValuationBody({
    stat: 'OK',
    fields: ['股票代號', '股票名稱', '本益比', '殖利率(%)', '股價淨值比'],
    data: [
      [' 2330 ', '台積電', '21.68', '1.03', '7.89'],
      ['00679B', '元大美債20年', '-', '4.50', '-'],
      ['AAPL', 'Apple', '30.00', '0.50', '40.00'],
      ['123', 'TooShort', '10.00', '2.00', '1.00'],
      ['', 'Empty', '10.00', '2.00', '1.00'],
    ],
  })

  assert.deepEqual(rows, [
    { symbol: '2330', pe: 21.68, dividend_yield: 1.03, pb: 7.89 },
  ])
  assert.deepEqual(parseTwseValuationBody({ stat: '很抱歉，沒有符合條件的資料!', data: [['2330', 'x', '20', '1', '7']] }), [])
  assert.deepEqual(parseTwseValuationBody({ stat: 'OK' }), [])
  assert.deepEqual(parseTwseValuationBody(null), [])
})

test('fetchTwseValuation parses HTTP 200 payload and returns [] on non-OK HTTP status', async () => {
  const originalFetch = globalThis.fetch
  try {
    let requestedUrl = ''
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      requestedUrl = String(input)
      return new Response(
        JSON.stringify({
          stat: 'OK',
          fields: ['股票代號', '股票名稱', '本益比', '殖利率(%)', '股價淨值比'],
          data: [['2002', '中鋼', '437.50', '0.86', '0.89']],
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } },
      )
    }) as typeof fetch

    const okRows = await fetchTwseValuation('2026-12-08')
    assert.equal(requestedUrl, 'https://www.twse.com.tw/rwd/zh/afterTrading/BWIBBU_ALL?date=20261208&response=json')
    assert.deepEqual(okRows, [{ symbol: '2002', pe: 437.5, dividend_yield: 0.86, pb: 0.89 }])

    globalThis.fetch = (async () => new Response('error', { status: 503 })) as typeof fetch
    const errRows = await fetchTwseValuation('2026-12-08')
    assert.deepEqual(errRows, [])
  } finally {
    globalThis.fetch = originalFetch
  }
})

test('parseTwseFinancialsRows reads 權益總計 (t187ap07_L_ci/_ins) and falls back to 權益總額 (_basi/_fh) for non-null equity and ROE', () => {
  const rows = parseTwseFinancialsRows(
    [
      {
        公司代號: '2317',
        年度: '115',
        季別: '3',
        營業收入: '5,000,000.00',
        營業利益: '250,000.00',
        '本期淨利（淨損）': '220,279.80',
        '基本每股盈餘（元）': '10.50',
      },
      {
        公司代號: '2881',
        年度: '115',
        季別: '3',
        '本期稅後淨利（淨損）': '127,844,919.00',
        '基本每股盈餘（元）': '8.80',
      },
      {
        公司代號: '9998',
        年度: '115',
        季別: '3',
        '本期淨利（淨損）': '0.00',
        '基本每股盈餘（元）': '0.00',
      },
    ],
    [
      {
        公司代號: '2317',
        資產總計: '6,194,099.18',
        負債總計: '3,991,301.14',
        權益總計: '2,202,798.04',
      },
      {
        公司代號: '2881',
        資產總額: '11,000,000,000.00',
        負債總額: '10,000,000,000.00',
        權益總額: '1,000,000,000.00',
      },
      {
        公司代號: '9998',
        資產總計: '100.00',
        負債總計: '50.00',
        權益總計: '50.00',
      },
    ],
  )

  assert.deepEqual(rows, [
    {
      symbol: '2317',
      year: '2026',
      quarter: '3',
      eps: 10.5,
      revenue: 5000000,
      operating_income: 250000,
      net_income: 220279.8,
      total_assets: 6194099.18,
      total_liabilities: 3991301.14,
      equity: 2202798.04,
      roe: 10,
    },
    {
      symbol: '2881',
      year: '2026',
      quarter: '3',
      eps: 8.8,
      revenue: null,
      operating_income: null,
      net_income: 127844919,
      total_assets: 11000000000,
      total_liabilities: 10000000000,
      equity: 1000000000,
      roe: 12.78,
    },
    {
      symbol: '9998',
      year: '2026',
      quarter: '3',
      eps: 0,
      revenue: null,
      operating_income: null,
      net_income: 0,
      total_assets: 100,
      total_liabilities: 50,
      equity: 50,
      roe: 0,
    },
  ])
})

test('fetchTwseFinancials combines TWSE income + balance sheet endpoints and tolerates partial endpoint failures', async () => {
  const originalFetch = globalThis.fetch
  try {
    globalThis.fetch = (async (input: RequestInfo | URL) => {
      const url = String(input)
      if (url.endsWith('/t187ap06_L_ci')) {
        return new Response(
          JSON.stringify([
            {
              公司代號: '2330',
              年度: '115',
              季別: '3',
              營業收入: '2,000,000.00',
              營業利益: '900,000.00',
              '本期淨利（淨損）': '800,000.00',
              '基本每股盈餘（元）': '30.00',
            },
          ]),
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        )
      }
      if (url.endsWith('/t187ap07_L_ci')) {
        return new Response(
          JSON.stringify([
            {
              公司代號: '2330',
              資產總計: '6,000,000.00',
              負債總計: '2,000,000.00',
              權益總計: '4,000,000.00',
            },
          ]),
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        )
      }
      return new Response('unavailable', { status: 503 })
    }) as typeof fetch

    const rows = await fetchTwseFinancials()
    assert.deepEqual(rows, [
      {
        symbol: '2330',
        year: '2026',
        quarter: '3',
        eps: 30,
        revenue: 2000000,
        operating_income: 900000,
        net_income: 800000,
        total_assets: 6000000,
        total_liabilities: 2000000,
        equity: 4000000,
        roe: 20,
      },
    ])
  } finally {
    globalThis.fetch = originalFetch
  }
})

test('updateOrchestrator wires both fetchTwseValuation and fetchTwseFinancials from non-native twseValuationApi', () => {
  const source = readFileSync('src/lib/updateOrchestrator.ts', 'utf8')
  assert.ok(source.includes("const { fetchTwseValuation, fetchTwseFinancials } = await import('./twseValuationApi')"))
  const wave2Start = source.indexOf('export async function fetchWave2Data')
  const twseImportEnd = source.indexOf("await import('./twseApi')", wave2Start)
  const twseImportBlock = source.slice(wave2Start, twseImportEnd)
  assert.ok(!twseImportBlock.includes('fetchTwseValuation'), 'fetchWave2Data must not import fetchTwseValuation from twseApi')
  assert.ok(!twseImportBlock.includes('fetchTwseFinancials'), 'fetchWave2Data must not import fetchTwseFinancials from twseApi')
})
