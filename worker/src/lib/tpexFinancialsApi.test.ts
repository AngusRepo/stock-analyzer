import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import {
  TPEX_FINANCIAL_BALANCE_SHEET_DATASETS,
  TPEX_FINANCIAL_INCOME_DATASETS,
  TPEX_VALUATION_DATASET,
  fetchTpexFinancials,
  fetchTpexValuation,
  parseTpexFinancialRows,
  parseTpexValuationRows,
} from './tpexFinancialsApi'

test('parseTpexFinancialRows parses mixed EN/ZH keys from O_ci, O_bd, and O_basi including 權益總計, 收益, zero EPS, and negative EPS', () => {
  const incomeRows = [
    // mopsfin_t187ap06_O_ci real 2026-12-08 shape (SecuritiesCompanyCode / Year / Season)
    {
      Date: '1151208',
      Year: '115',
      Season: '3',
      SecuritiesCompanyCode: '3529',
      CompanyName: '力旺',
      營業收入: '3400810.00',
      '營業利益（損失）': '2093085.00',
      '本期淨利（淨損）': '1877743.00',
      '基本每股盈餘（元）': '24.30',
    },
    // Break-even company (eps = 0.00 must be preserved as 0, not null)
    {
      Date: '1151208',
      Year: '115',
      Season: '3',
      SecuritiesCompanyCode: '1240',
      CompanyName: '茂生農經',
      營業收入: '2217728.00',
      '營業利益（損失）': '0.00',
      '本期淨利（淨損）': '0.00',
      '基本每股盈餘（元）': '0.00',
    },
    // Loss-making company (negative EPS & net income)
    {
      Date: '1151208',
      Year: '115',
      Season: '3',
      SecuritiesCompanyCode: '3105',
      CompanyName: '穩懋',
      營業收入: '1,234,567.00',
      '營業利益（損失）': '-120,000.00',
      '本期淨利（淨損）': '-150,000.00',
      '基本每股盈餘（元）': '-0.35',
    },
    // mopsfin_t187ap06_O_bd real 2026-12-08 shape (公司代號 / 年度 / 季別 / 收益)
    {
      Date: '1151208',
      年度: '115',
      季別: '3',
      公司代號: '5864',
      CompanyName: '致和證',
      收益: '5410830.00',
      營業利益: '5037639.00',
      '本期淨利（淨損）': '5019680.00',
      '基本每股盈餘（元）': '9.95',
    },
    // Placeholder empty row from O_basi / O_ins / O_fh / O_mim
    {
      Date: '1151208',
      Year: '',
      Season: '',
      SecuritiesCompanyCode: '',
      CompanyName: '',
      '基本每股盈餘（元）': '',
    },
    // Bank / financial row using 權益總額
    {
      Date: '1151208',
      Year: '115',
      Season: '3',
      SecuritiesCompanyCode: '5878',
      CompanyName: '台名',
      淨收益: '500000.00',
      '本期稅後淨利（淨損）': '100000.00',
      '基本每股盈餘（元）': '2.50',
    },
  ]

  const bsRows = [
    // mopsfin_t187ap07_O_ci real 2026-12-08 shape (SecuritiesCompanyCode + 權益總計)
    {
      Date: '1151208',
      年度: '115',
      季別: '3',
      SecuritiesCompanyCode: '3529',
      資產總計: '5082109.00',
      負債總計: '852896.00',
      權益總計: '4229213.00',
    },
    {
      Date: '1151208',
      年度: '115',
      季別: '3',
      SecuritiesCompanyCode: '1240',
      資產總計: '2241513.00',
      負債總計: '663701.00',
      權益總計: '1577812.00',
    },
    {
      Date: '1151208',
      年度: '115',
      季別: '3',
      SecuritiesCompanyCode: '3105',
      資產總計: '10,000,000.00',
      負債總計: '4,000,000.00',
      權益總計: '6,000,000.00',
    },
    // mopsfin_t187ap07_O_bd real 2026-12-08 shape (公司代號 + 權益總計)
    {
      出表日期: '1151208',
      年度: '115',
      季別: '3',
      公司代號: '5864',
      資產總計: '19155299.00',
      負債總計: '6180471.00',
      權益總計: '12974828.00',
    },
    // O_basi / O_fh shape using 資產總額 / 負債總額 / 權益總額
    {
      出表日期: '1151208',
      年度: '115',
      季別: '3',
      公司代號: '5878',
      資產總額: '2000000.00',
      負債總額: '1000000.00',
      權益總額: '1000000.00',
    },
  ]

  const rows = parseTpexFinancialRows(incomeRows, bsRows)
  assert.equal(rows.length, 5)

  const bySymbol = new Map(rows.map((r) => [r.symbol, r]))
  assert.deepEqual(bySymbol.get('3529'), {
    symbol: '3529',
    year: '2026',
    quarter: '3',
    eps: 24.3,
    revenue: 3400810,
    operating_income: 2093085,
    net_income: 1877743,
    total_assets: 5082109,
    total_liabilities: 852896,
    equity: 4229213,
    roe: 44.4,
  })
  assert.equal(bySymbol.get('1240')?.eps, 0)
  assert.equal(bySymbol.get('1240')?.roe, 0)
  assert.equal(bySymbol.get('3105')?.eps, -0.35)
  assert.equal(bySymbol.get('3105')?.roe, -2.5)
  assert.deepEqual(bySymbol.get('5864'), {
    symbol: '5864',
    year: '2026',
    quarter: '3',
    eps: 9.95,
    revenue: 5410830,
    operating_income: 5037639,
    net_income: 5019680,
    total_assets: 19155299,
    total_liabilities: 6180471,
    equity: 12974828,
    roe: 38.69,
  })
  assert.equal(bySymbol.get('5878')?.equity, 1000000)
  assert.equal(bySymbol.get('5878')?.roe, 10)
})

test('parseTpexValuationRows reads YieldRatio (and DividendYield fallback), preserves 0.00 yield, and converts N/A PE to null', () => {
  const rows = parseTpexValuationRows([
    {
      Date: '1151208',
      SecuritiesCompanyCode: '3529',
      CompanyName: '力旺',
      PriceEarningRatio: '92.65',
      DividendPerShare: '20.50000000',
      YieldRatio: '0.69',
      PriceBookRatio: '53.37',
    },
    {
      Date: '1151208',
      SecuritiesCompanyCode: '3105',
      CompanyName: '穩懋',
      PriceEarningRatio: 'N/A',
      DividendPerShare: '0.00000000',
      YieldRatio: '0.00',
      PriceBookRatio: '1.85',
    },
    {
      SecuritiesCompanyCode: '6488',
      PriceEarningRatio: '25.10',
      DividendYield: '3.20',
      PriceBookRatio: '2.10',
    },
    {
      SecuritiesCompanyCode: 'ABC1',
      PriceEarningRatio: '10.00',
      YieldRatio: '1.00',
      PriceBookRatio: '1.00',
    },
  ])

  assert.deepEqual(rows, [
    { symbol: '3529', pe: 92.65, pb: 53.37, dividend_yield: 0.69 },
    { symbol: '3105', pe: null, pb: 1.85, dividend_yield: 0 },
    { symbol: '6488', pe: 25.1, pb: 2.1, dividend_yield: 3.2 },
  ])
})

test('fetchTpexValuation and fetchTpexFinancials route through controller /tpex/openapi proxy with token and fall back to direct TPEx on HTTP 404', async () => {
  const seen: Array<{ url: string; token: string | null }> = []
  const fetcher: typeof fetch = async (input, init) => {
    const url = String(input)
    const headers = new Headers(init?.headers)
    seen.push({ url, token: headers.get('X-Controller-Token') })
    if (url === 'https://controller.fixture.invalid/tpex/openapi/tpex_mainboard_peratio_analysis') {
      return Response.json([
        { SecuritiesCompanyCode: '3529', PriceEarningRatio: '92.65', YieldRatio: '0.69', PriceBookRatio: '53.37' },
      ])
    }
    if (url.startsWith('https://controller.fixture.invalid/tpex/openapi/')) {
      return new Response('not allowlisted yet', { status: 404 })
    }
    if (url === 'https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap06_O_ci') {
      return Response.json([
        {
          Year: '115',
          Season: '3',
          SecuritiesCompanyCode: '3529',
          營業收入: '3400810.00',
          '營業利益（損失）': '2093085.00',
          '本期淨利（淨損）': '1877743.00',
          '基本每股盈餘（元）': '24.30',
        },
      ])
    }
    if (url === 'https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap07_O_ci') {
      return Response.json([
        {
          年度: '115',
          季別: '3',
          SecuritiesCompanyCode: '3529',
          資產總計: '5082109.00',
          負債總計: '852896.00',
          權益總計: '4229213.00',
        },
      ])
    }
    // Simulate TPEx HTML block page on another sub-sector: must safely return []
    return new Response('<!DOCTYPE html><html><body>blocked</body></html>', { status: 200 })
  }

  const val = await fetchTpexValuation({
    controllerUrl: 'https://controller.fixture.invalid/',
    controllerSecret: 'fixture-token',
    fetcher,
  })
  assert.deepEqual(val, [{ symbol: '3529', pe: 92.65, pb: 53.37, dividend_yield: 0.69 }])
  assert.deepEqual(seen, [
    { url: 'https://controller.fixture.invalid/tpex/openapi/tpex_mainboard_peratio_analysis', token: 'fixture-token' },
  ])

  seen.length = 0
  const fin = await fetchTpexFinancials({
    controllerUrl: 'https://controller.fixture.invalid',
    controllerSecret: 'fixture-token',
    fetcher,
  })
  assert.equal(fin.length, 1)
  assert.equal(fin[0].symbol, '3529')
  assert.equal(fin[0].year, '2026')
  assert.equal(fin[0].quarter, '3')
  assert.equal(fin[0].eps, 24.3)
  assert.equal(fin[0].roe, 44.4)
  // Every dataset tried the controller proxy first, then fell back on 404
  assert.ok(seen.some((s) => s.url === 'https://controller.fixture.invalid/tpex/openapi/mopsfin_t187ap06_O_ci' && s.token === 'fixture-token'))
  assert.ok(seen.some((s) => s.url === 'https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap06_O_ci' && s.token === null))
})

test('contract: every TPEx financials/valuation dataset is allowlisted in ml-controller and Wave2 routes through tpexFinancialsApi', () => {
  const controllerEvents = readFileSync('../ml-controller/services/official_market_events.py', 'utf8')
  const allDatasets = [
    ...TPEX_FINANCIAL_INCOME_DATASETS,
    ...TPEX_FINANCIAL_BALANCE_SHEET_DATASETS,
    TPEX_VALUATION_DATASET,
  ]
  for (const ds of allDatasets) {
    assert.ok(
      controllerEvents.includes(`"${ds}"`),
      `ml-controller TPEX_PROXY_DATASETS missing ${ds}`,
    )
  }

  const orchestrator = readFileSync('src/lib/updateOrchestrator.ts', 'utf8')
  const wave2Start = orchestrator.indexOf('export async function fetchWave2Data')
  assert.ok(wave2Start >= 0)
  const wave2End = orchestrator.indexOf('\nexport async function ', wave2Start + 1)
  const wave2 = orchestrator.slice(wave2Start, wave2End > wave2Start ? wave2End : undefined)
  assert.match(wave2, /import\('\.\/tpexFinancialsApi'\)/)
  assert.match(wave2, /fetchTpexValuation\(tpexProxyOptions\)/)
  assert.match(wave2, /fetchTpexFinancials\(tpexProxyOptions\)/)
})
