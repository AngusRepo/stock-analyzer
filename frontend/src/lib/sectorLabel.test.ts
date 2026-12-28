import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { ETF_SECTOR_LABELS, formatSectorLabel } from './sectorLabel'

const EXPECTED_CASES: ReadonlyArray<readonly [string, string]> = [
  ['domestic_etf', '國內 ETF'],
  ['foreign_etf', '國外 ETF'],
  ['leveraged_etf', '槓桿／反向 ETF'],
  ['fixed_income_etf', '債券 ETF'],
  ['leveraged_futures_etf', '槓桿期貨 ETF'],
  ['vanilla_futures_etf', '期貨 ETF'],
  ['multi_asset_etf', '多資產 ETF'],
]

test('formatSectorLabel maps all 7 FinLab ETF sector codes to Chinese display labels', () => {
  assert.equal(Object.keys(ETF_SECTOR_LABELS).length, EXPECTED_CASES.length)
  for (const [code, label] of EXPECTED_CASES) {
    assert.equal(formatSectorLabel(code), label, `code ${code} should map to ${label}`)
    assert.equal(formatSectorLabel(` ${code} `), label, `trimmed ${code} should map to ${label}`)
    assert.equal(formatSectorLabel(code.toUpperCase()), label, `case-insensitive ${code} should map to ${label}`)
  }
})

test('formatSectorLabel keeps unknown codes as-is without inventing fallback text', () => {
  assert.equal(formatSectorLabel('unknown_etf'), 'unknown_etf')
  assert.equal(formatSectorLabel('commodity_etf'), 'commodity_etf')
  assert.equal(formatSectorLabel('CUSTOM_CODE'), 'CUSTOM_CODE')
})

test('formatSectorLabel preserves Chinese sector names and normalizes empty values', () => {
  assert.equal(formatSectorLabel('半導體業'), '半導體業')
  assert.equal(formatSectorLabel('建材營造'), '建材營造')
  assert.equal(formatSectorLabel('其他'), '其他')
  assert.equal(formatSectorLabel(''), '')
  assert.equal(formatSectorLabel('   '), '')
  assert.equal(formatSectorLabel(null), '')
  assert.equal(formatSectorLabel(undefined), '')
})

test('all frontend sector display sites route through formatSectorLabel', () => {
  const recCardSource = readFileSync(new URL('../components/RecommendationCardClean.tsx', import.meta.url), 'utf8')
  const riskViewSource = readFileSync(new URL('./portfolioRiskView.ts', import.meta.url), 'utf8')
  assert.ok(recCardSource.includes('formatSectorLabel(rec.sector)'), 'RecommendationCardClean must format rec.sector')
  assert.ok(!recCardSource.includes('>{rec.sector}<'), 'RecommendationCardClean must not render raw rec.sector')
  assert.ok(riskViewSource.includes('formatSectorLabel(d.sector)'), 'portfolioRiskView must format d.sector')
})
