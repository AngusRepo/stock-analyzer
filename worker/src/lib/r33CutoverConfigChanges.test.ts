// CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS (Wei 12/02 (b)): the 12/7 R33 cutover applies
// tools/archive/r33_cutover_config_changes_20261207.json to trading:config (ml-controller r33_switch.apply_config_changes).
// The Worker side: the merged config the cutover grants must be what this Worker merges and accepts.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { buildChampionTradingConfig, validateTradingConfig } from './tradingConfig'
import { evaluateBoundedLosses } from './riskChecks/p5Losses'
import { withSwingExit } from './swingExitConfig.testSupport'

const changes = JSON.parse(readFileSync(new URL('../../../tools/archive/r33_cutover_config_changes_20261207.json', import.meta.url), 'utf8'))
const LOSS_GUARD = changes.set['trading:config.circuit.lossGuard']
const RETIRED = ['liquidityLowVolume', 'extremeVolSkipConfidenceMin']
// The live trading:config stores both retired knobs at their old defaults (prod KV read 12/02).
// NEW-H1f: trading:config owns maxPositions with no code default; live KV carries it (5).
const liveRaw = () => ({ position: { maxPositions: 5 }, alphaFramework: { riskOverlay: { liquidityLowVolume: 50_000, extremeVolSkipConfidenceMin: 0.7 } } })

test('the changes file names exactly the two retired knobs and the P5 window', () => {
  assert.deepEqual(changes.remove, RETIRED.map(k => 'trading:config.alphaFramework.riskOverlay.' + k))
  assert.deepEqual(Object.keys(changes.set), ['trading:config.circuit.lossGuard'])
  assert.deepEqual(LOSS_GUARD, { lookbackSessions: 20, releaseAfterSessions: 10, channel: 'stopouts',
    minimumClosedTrades: 3, maximumClosedTrades: 5, scale: 0.5, minimumLossValue: 0 })
})

test('before the cutover the stored retired knobs merge as stored; after it they are absent; both validate', () => {
  const before = withSwingExit(buildChampionTradingConfig(liveRaw()))
  assert.equal(before.alphaFramework.riskOverlay.liquidityLowVolume, 50_000)
  assert.equal(before.alphaFramework.riskOverlay.extremeVolSkipConfidenceMin, 0.7)
  assert.deepEqual(validateTradingConfig(before), [])
  const raw = liveRaw()
  for (const key of RETIRED) delete (raw.alphaFramework.riskOverlay as any)[key]
  const after = withSwingExit(buildChampionTradingConfig({ ...raw, circuit: { lossGuard: structuredClone(LOSS_GUARD) } }))
  for (const key of RETIRED) assert.ok(!(key in after.alphaFramework.riskOverlay), key)
  assert.deepEqual(after.circuit.lossGuard, LOSS_GUARD)
  assert.deepEqual(validateTradingConfig(after), [])
  // Only those paths differ between the two merged configs.
  const strip = (c: any) => { const x = structuredClone(c); for (const k of RETIRED) delete x.alphaFramework.riskOverlay[k]; delete x.circuit.lossGuard; return x }
  assert.deepEqual(strip(after), strip(before))
})

test('the P5 window accepts the confirmed values and rejects each bound the controller mirrors', () => {
  assert.equal(evaluateBoundedLosses([], [], [], LOSS_GUARD).triggered, false)
  const bad: Array<Record<string, unknown>> = [
    { lookbackSessions: 0 }, { lookbackSessions: 61 }, { lookbackSessions: 20.5 },
    { releaseAfterSessions: 0 }, { releaseAfterSessions: 21 },
    { minimumClosedTrades: 2 }, { maximumClosedTrades: 2 }, { maximumClosedTrades: 101 },
    { scale: 0 }, { scale: 1.01 }, { minimumLossValue: -1 }, { channel: 'losses' },
  ]
  for (const edit of bad) {
    const cfg = withSwingExit(buildChampionTradingConfig({ position: { maxPositions: 5 }, circuit: { lossGuard: { ...LOSS_GUARD, ...edit } } }))
    assert.ok(validateTradingConfig(cfg).some(e => e.includes('lossGuard')), JSON.stringify(edit))
  }
  for (const edit of [{ lookbackSessions: 60, releaseAfterSessions: 60 }, { scale: 1 }, { maximumClosedTrades: 100 }]) {
    const cfg = withSwingExit(buildChampionTradingConfig({ position: { maxPositions: 5 }, circuit: { lossGuard: { ...LOSS_GUARD, ...edit } } }))
    assert.deepEqual(validateTradingConfig(cfg), [], JSON.stringify(edit))
  }
})
