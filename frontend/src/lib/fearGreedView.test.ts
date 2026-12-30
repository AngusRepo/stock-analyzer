import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { creditStressView, fearGreedMissingInfo } from './fearGreedView'

test('fearGreedMissingInfo shows no badge when all factors are present', () => {
  const info = fearGreedMissingInfo({
    factors: [
      { id: 'market_momentum', label: '市場動能', score: 60 },
      { id: 'credit_stress', label: '信用風險', score: 55 },
    ],
    missingFactors: [],
    activeFactorCount: 2,
    totalFactorCount: 2,
    missingCount: 0,
    missingSummary: null,
  })
  assert.equal(info.missingCount, 0)
  assert.equal(info.badgeText, null)
  assert.equal(info.tooltip, undefined)
})

test('SA #1: fearGreedMissingInfo reports missing count and factor label when credit_stress is missing', () => {
  const info = fearGreedMissingInfo({
    factors: [
      { id: 'market_momentum', label: '市場動能', score: 60 },
      { id: 'options_positioning', label: '選擇權情緒', score: 50 },
      { id: 'volatility_pressure', label: '波動壓力', score: 52 },
      { id: 'credit_stress', label: '信用風險', score: null, status: 'missing' },
      { id: 'safe_haven_fx', label: '避險匯率', score: 48 },
      { id: 'global_risk_appetite', label: '全球風險偏好', score: 58 },
    ],
    missingFactors: ['credit_stress'],
    activeFactorCount: 5,
    totalFactorCount: 6,
    missingCount: 1,
    missingSummary: '少 1 項',
  })
  assert.equal(info.missingCount, 1)
  assert.equal(info.activeCount, 5)
  assert.equal(info.totalCount, 6)
  assert.equal(info.badgeText, '少 1 項')
  assert.equal(info.tooltip, '缺項：信用風險，以剩餘 5/6 項計算')
})

test('SA #1: creditStressView separates prior official value and explicit stale notice so it never looks like today', () => {
  const stale = creditStressView({
    id: 'credit_stress',
    value: '高收益債利差 3.63%（今天沒更新，資料日 2026-12-07）',
    staleNotice: '今天沒更新，資料日 2026-12-07',
    score: null,
    status: 'missing',
  }, '—')
  assert.deepEqual(stale, {
    value: '高收益債利差 3.63%',
    staleNotice: '今天沒更新，資料日 2026-12-07',
    note: '缺項不計入指數',
    isStalePriorOfficial: true,
  })

  // Also handles payloads where only value carries the suffix (no separate staleNotice field)
  const suffixOnly = creditStressView({
    id: 'credit_stress',
    value: '高收益債利差 3.63%（今天沒更新，資料日 2026-12-07）',
    score: null,
    status: 'missing',
  }, '—')
  assert.deepEqual(suffixOnly, stale)

  // Fresh official OAS stays normal
  const fresh = creditStressView({
    id: 'credit_stress',
    value: '高收益債利差 3.63%',
    score: 62,
    status: 'ok',
  }, '—')
  assert.deepEqual(fresh, {
    value: '高收益債利差 3.63%',
    staleNotice: null,
    note: '風險補償需求',
    isStalePriorOfficial: false,
  })

  // Proxy fallback stays display-only
  const proxy = creditStressView({
    id: 'credit_stress',
    value: '信用代理（HYG/IEI 20 日）+0.42%',
    score: null,
    status: 'info',
  }, '—')
  assert.deepEqual(proxy, {
    value: '信用代理（HYG/IEI 20 日）+0.42%',
    staleNotice: null,
    note: '備援不計入指數',
    isStalePriorOfficial: false,
  })
})

test('MarketHomePage wires fearGreedMissingInfo and creditStressView visibly', () => {
  const home = readFileSync(new URL('../pages/MarketHomePage.tsx', import.meta.url), 'utf8')
  assert.ok(home.includes('fearGreedMissingInfo(index)'))
  assert.ok(home.includes('creditStressView(creditStress'))
  assert.ok(home.includes('missingInfo.badgeText'))
  assert.ok(home.includes('staleNotice={creditView.staleNotice}'))
})
