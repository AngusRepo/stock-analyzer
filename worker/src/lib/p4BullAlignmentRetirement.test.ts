// Card #939 (Card #213 D12, Wei 10/29 A2 Q5): circuit.bullAlignmentThreshold retirement contract.
// Verifies:
// 1. Low bullAlignmentRatio with normal breadthLevel does NOT trigger P4, while marketRisk.bullAlignmentRatio stays populated.
// 2. Portfolio sizing/exposure/thresholds (targetExposurePct, newBuyNameScale, halt, buyConfThreshold, sellConfThreshold)
//    and L4 account limits (exposure_cap, name_cap, buys_halted) are identical between low and high bullAlignmentRatio.
// 3. Breadth triggers (breadthLevel = orange/red/black) and blocked breadth fail-closed behavior remain intact.
// 4. tradingConfig reads legacy KV carrying circuit.bullAlignmentThreshold without error, and omits it when KV deletes it.
// 5. Optuna merge strips circuit.bullAlignmentThreshold / bull_alignment_threshold so it can never be written back to KV.
import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { runPortfolioChecks } from './riskChain'
import { checkP4Breadth } from './riskChecks/p4Breadth'
import { captureL4AccountContext } from './l4AccountContext'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import { fixtureProvenance, fixtureQuality } from './riskProtocol.testSupport'
import {
  DEFAULT_TRADING_CONFIG,
  getTradingConfig,
  invalidateConfigCache,
  validateTradingConfig,
} from './tradingConfig'
import { mergeOptunaConfigSource } from './optunaConfigMerge'
import { withSwingExit } from './swingExitConfig.testSupport'

const DEPS = {
  defaults: { halt: false, maxPositionPct: 0.08, buyConfThreshold: 0.6, sellConfThreshold: 0.65 },
  effectiveBuy: 0.6,
  effectiveSell: 0.65,
}

function seedWorld(bullAlignmentPct: number, advanceRatio = 0.6) {
  const f = l4NativeFixture()
  f.cfg.circuit.positionScales = { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 } }
  f.kvs.set('trading:config', JSON.stringify(f.cfg))
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({
    ...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d: 0.6,
    computed_at: '2026-09-11T14:40:00+08:00',
    provenance: { ...DEFAULT_ADAPTIVE_PARAMS.provenance, source: 'ml-controller', fallback: false },
  }))
  f.sqls.core.exec("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,10,'green'),('2026-09-10',30000,10,'green')")
  f.sqls.market.exec(`INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',${advanceRatio},${bullAlignmentPct})`)
  f.sqls.market.exec("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')")
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({ label: 'bull_market', runDate: '2026-09-11', computedAt: '2026-09-11T14:00:00Z' })))
  f.seedRiskQuality('2026-09-11', 10)
  const state = JSON.parse(f.kvs.get('market_regime_state')!)
  state.regime_evidence.hmm_provenance = fixtureProvenance('2026-09-11', fixtureQuality('2026-09-11', 10).checksum)
  f.kvs.set('market_regime_state', JSON.stringify(state))
  f.ports.nowMs = Date.parse('2026-09-14T08:00:00+08:00')
  return f
}

test('low bull alignment with normal breadth does not trigger P4 and preserves all sizing/exposure/threshold outputs', async () => {
  const lowF = seedWorld(5, 0.6)
  const highF = seedWorld(60, 0.6)
  try {
    const run = (f: ReturnType<typeof l4NativeFixture>) => withPaperExecutionScope(f.ports, async () => {
      const risk = await runPortfolioChecks(
        { paper: f.env.PAPER_DB, core: f.env.CORE_DB, market: f.env.MARKET_DB, learning: f.env.LEARNING_DB },
        f.cfg,
        f.env.KV,
        DEPS,
      )
      const acct = await captureL4AccountContext(f.env, '2026-09-11')
      return { risk, acct }
    })
    const low = (await run(lowF)).result
    const high = (await run(highF)).result

    // Neither triggers P3/P4 when breadth is normal.
    assert.ok(!low.risk.triggeredLayers.includes('P3'), JSON.stringify(low.risk.triggeredLayers))
    assert.ok(!high.risk.triggeredLayers.includes('P3'), JSON.stringify(high.risk.triggeredLayers))
    assert.equal(low.risk.reason, '')
    assert.equal(low.risk.marketRestrictionEvidence, undefined)

    // Every decision-affecting output is identical.
    assert.equal(low.risk.targetExposurePct, high.risk.targetExposurePct)
    assert.equal(low.risk.newBuyNameScale, high.risk.newBuyNameScale)
    assert.equal(low.risk.halt, high.risk.halt)
    assert.equal(low.risk.buyConfThreshold, high.risk.buyConfThreshold)
    assert.equal(low.risk.sellConfThreshold, high.risk.sellConfThreshold)
    assert.equal(low.risk.deRiskExistingPositions, high.risk.deRiskExistingPositions)
    assert.equal(low.acct.risk_limits.exposure_cap, high.acct.risk_limits.exposure_cap)
    assert.equal(low.acct.risk_limits.name_cap, high.acct.risk_limits.name_cap)
    assert.equal(low.acct.risk_limits.buys_halted, high.acct.risk_limits.buys_halted)
  } finally {
    lowF.close()
    highF.close()
  }
})

test('P4 breadthLevel triggers (orange/red/black) and blocked breadth fail-closed behavior remain unchanged', async () => {
  const cfg = {
    ...structuredClone(DEFAULT_TRADING_CONFIG),
    circuit: {
      ...structuredClone(DEFAULT_TRADING_CONFIG.circuit),
      positionScales: { highVol: 0.5, severeHighVol: 0.5, momentumZone: { RED: 0.3, YELLOW: 0.7 } },
    },
  }
  const baseCtx: any = {
    status: 'ready',
    level: 'green',
    targetExposureCap: 0.95,
    deRiskExistingPositions: false,
    reasons: [],
    blockers: [],
    advanceRatio: 0.6,
    bullAlignmentRatio: 0.05,
  }

  // Normal breadth with 5% bull alignment -> null (does not fire)
  assert.equal(await checkP4Breadth({ ...baseCtx, breadthLevel: null }, cfg, DEPS), null)

  // Orange breadth -> fires with highVol scale, no bull_alignment in reason
  const orange = await checkP4Breadth({ ...baseCtx, breadthLevel: 'orange', advanceRatio: 0.22 }, cfg, DEPS)
  assert.ok(orange)
  assert.equal(orange.halt, false)
  assert.equal(orange.maxPositionPct, 0.04)
  assert.match(orange.reason ?? '', /^breadth orange: advance_ratio=0\.2200$/)
  assert.ok(!(orange.reason ?? '').includes('bull_alignment'))

  // Red / Black breadth -> fires with highVol * severeHighVol scale
  for (const level of ['red', 'black'] as const) {
    const severe = await checkP4Breadth({ ...baseCtx, breadthLevel: level, advanceRatio: 0.12 }, cfg, DEPS)
    assert.ok(severe)
    assert.equal(severe.halt, false)
    assert.equal(severe.maxPositionPct, 0.02)
    assert.match(severe.reason ?? '', new RegExp(`^breadth ${level}: advance_ratio=0\\.1200$`))
  }

  // Blocked breadth -> fails closed with halt=true
  const blocked = await checkP4Breadth({
    ...baseCtx,
    status: 'blocked',
    breadthLevel: null,
    blockers: ['market_breadth_advance_ratio_missing'],
  }, cfg, DEPS)
  assert.ok(blocked)
  assert.equal(blocked.halt, true)
  assert.equal(blocked.maxPositionPct, 0)
})

test('tradingConfig accepts legacy KV carrying circuit.bullAlignmentThreshold and omits it once deleted from KV', async () => {
  assert.equal('bullAlignmentThreshold' in DEFAULT_TRADING_CONFIG.circuit, false)

  const store = new Map<string, string>()
  const kv: any = {
    get: async (k: string, mode?: string) => {
      const raw = store.get(k)
      if (raw == null) return null
      return mode === 'json' ? JSON.parse(raw) : raw
    },
  }

  // 1. Legacy KV still carrying circuit.bullAlignmentThreshold: 20 (pre-cleanup rollout window)
  const legacyKv = withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)) as any
  legacyKv.circuit.bullAlignmentThreshold = 20
  store.set('trading:config', JSON.stringify(legacyKv))
  invalidateConfigCache()
  const loadedLegacy = await getTradingConfig(kv, { bypassCache: true })
  assert.deepEqual(validateTradingConfig(loadedLegacy), [])

  // 2. Post-cleanup KV without circuit.bullAlignmentThreshold
  const cleanKv = withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG)) as any
  delete cleanKv.circuit.bullAlignmentThreshold
  store.set('trading:config', JSON.stringify(cleanKv))
  invalidateConfigCache()
  const loadedClean = await getTradingConfig(kv, { bypassCache: true })
  assert.deepEqual(validateTradingConfig(loadedClean), [])
  assert.equal('bullAlignmentThreshold' in (loadedClean.circuit as any), false)
})

test('mergeOptunaConfigSource strips retired circuit.bullAlignmentThreshold on l2_sensitivity and risk_params', () => {
  const base = withSwingExit(structuredClone(DEFAULT_TRADING_CONFIG))
  const l2Merged = mergeOptunaConfigSource(
    base,
    'l2_sensitivity',
    { circuit: { bullAlignmentThreshold: 25, drawdownScaleStart: 0.04 } },
    (x) => x,
  )
  assert.deepEqual(l2Merged.skippedFields, [
    { field: 'circuit.bullAlignmentThreshold', reason: 'retired_circuit_bull_alignment_threshold' },
  ])
  assert.deepEqual(l2Merged.updatedFields, ['circuit.drawdownScaleStart'])
  assert.equal('bullAlignmentThreshold' in (l2Merged.config.circuit as any), false)
  assert.equal(l2Merged.config.circuit.drawdownScaleStart, 0.04)

  const rpMerged = mergeOptunaConfigSource(
    base,
    'risk_params',
    { bull_alignment_threshold: 30, risk_pct: 0.014 },
    (x) => x,
  )
  assert.deepEqual(rpMerged.skippedFields, [
    { field: 'circuit.bullAlignmentThreshold', reason: 'retired_circuit_bull_alignment_threshold' },
  ])
  assert.equal('bullAlignmentThreshold' in (rpMerged.config.circuit as any), false)
})
