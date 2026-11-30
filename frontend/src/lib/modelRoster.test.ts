import assert from 'node:assert/strict'
import test from 'node:test'
import { formalModelSlots, MODEL_POOL_ACTIVE_ALPHA_MODEL_IDS } from './modelUpgradeTrack'
test('published roster alone replaces DLinear; no nine-model display', () => {
  const legacy = [...MODEL_POOL_ACTIVE_ALPHA_MODEL_IDS]
  assert.deepEqual(formalModelSlots(), legacy)
  const next = legacy.map(name => name === 'DLinear' ? 'TimeXer' : name)
  assert.deepEqual(formalModelSlots(next), next)
  assert.deepEqual(formalModelSlots([...legacy, 'TimeXer']), [])
})
test('an R33 roster fills its own slots, the same rule as the controller validate_r33_roster', () => {
  const r33 = ['LightGBM', 'ExtraTrees', 'TabM', 'GNN']
  assert.deepEqual(formalModelSlots(r33), r33, 'the 4-model release (prod 11/24) is not an empty table')
  assert.deepEqual(formalModelSlots(['TimeXer']), ['TimeXer'])
  assert.deepEqual(formalModelSlots(['ExtraTrees', 'LightGBM']), [], 'slot order')
  assert.deepEqual(formalModelSlots(['LightGBM', 'XGBoost']), [], 'XGBoost is retired from R33')
  assert.deepEqual(formalModelSlots(['LightGBM', 'DLinear']), [], 'DLinear is not an R33 slot')
  assert.deepEqual(formalModelSlots(['LightGBM', 'LightGBM']), [], 'no repeats')
  assert.deepEqual(formalModelSlots([]), [])
})
