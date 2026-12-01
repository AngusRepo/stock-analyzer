import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { publicMarketRisk } from './marketRiskPublic'

const packet = {
  date: '2026-11-27',
  riskScore: 42,
  riskLevel: 'yellow',
  riskOwner: 'market_regime_factor_packets',
  riskUnavailableReason: 'query failed: D1_ERROR: D1 DB is overloaded',
  runtimeRisk: { status: 'ready', level: 'orange', haltNewBuys: true, targetExposureCap: 0.3, blockers: ['x'] },
  marketOutlook: { optimistic_target: 30000, upside_pct: 3.2 },
  regimeState: { label: 'bull', monitors: { hawkes: { decision_effect: 'halt' } } },
  regimeContext: { putCallRatio: 1.1, factors: [] },
  materializationGaps: { factorPacket: null },
  dataSourcePriority: ['FinLab canonical materialized tables'],
  marketStats: { volume: 1 },
  contextFactors: [{ id: 'chips', label: '籌碼', value: '1.0億', status: 'ok', source: 'market_risk.foreign_net_5d', detail: 'foreign_consecutive_sell=0' }],
  factorPacket: {
    date: '2026-11-27', score: 42, level: 'yellow',
    factors: [{ id: 'fear_greed', label: '貪婪', value: '55', raw_value: 55, score: 55, weight: 0.2, contribution: 11, status: 'ok', source: 'cnn', source_date: '2026-11-27', detail: 'w=0.2' }],
    contributions: { fear_greed: 11 }, sources: { fear_greed: 'cnn' }, lineage: { run: 'r' }, missing_reasons: {},
  },
}

test('public market risk drops the trading level, regime monitors, outlook and factor weights', () => {
  const out = publicMarketRisk(packet) as any
  for (const key of ['runtimeRisk', 'marketOutlook', 'regimeState', 'regimeContext', 'materializationGaps', 'dataSourcePriority', 'riskOwner', 'riskUnavailableReason']) {
    assert.equal(key in out, false, key)
  }
  assert.deepEqual(out.factorPacket, {
    date: '2026-11-27', score: 42, level: 'yellow',
    factors: [{ id: 'fear_greed', label: '貪婪', value: '55', raw_value: 55, score: 55, status: 'ok', source_date: '2026-11-27' }],
  })
  assert.deepEqual(out.contextFactors, [{ id: 'chips', label: '籌碼', value: '1.0億', status: 'ok' }])
  assert.equal(out.riskScore, 42)
  assert.deepEqual(out.marketStats, { volume: 1 })
  const text = JSON.stringify(out)
  for (const leak of ['haltNewBuys', 'targetExposureCap', 'decision_effect', 'optimistic_target', 'weight', 'contribution', 'D1_ERROR']) {
    assert.equal(text.includes(leak), false, leak)
  }
})

test('public market risk leaves the full packet untouched for the admin route', () => {
  publicMarketRisk(packet)
  assert.equal(packet.runtimeRisk.haltNewBuys, true)
  assert.equal(packet.factorPacket.factors[0].weight, 0.2)
})

test('public market risk keeps a missing factor packet as null', () => {
  const out = publicMarketRisk({ date: '2026-11-27', factorPacket: null }) as any
  assert.equal(out.factorPacket, null)
})

test('market risk routes: the public one projects, the runtime one is admin-only, the fallback summary has no raw error', () => {
  const route = readFileSync(new URL('../routes/other.ts', import.meta.url), 'utf8')
  assert.ok(route.includes('return c.json(publicMarketRisk(await loadMarketRiskPacket(c)))'))
  assert.ok(route.includes("market.get('/risk/runtime', authMiddleware, adminMiddleware, async (c) => {"))
  assert.ok(!route.includes('原因：${reason}'))
  assert.ok(!route.includes('dahuApiConfigured'))
})
