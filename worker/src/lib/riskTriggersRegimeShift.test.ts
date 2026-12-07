import { test } from 'node:test'
import assert from 'node:assert/strict'
import { detectRegimeShift } from './riskTriggers'

// Wei 2026-12-08 (board#519): a regime shift no longer enqueues the per-regime Optuna job.
test('detectRegimeShift does not touch the Optuna queue on a label change', async () => {
  const touched: string[] = []
  const kv = new Proxy({}, { get: (_t, prop) => (..._args: unknown[]) => { touched.push(String(prop)); return Promise.resolve(null) } })
  const summary = await detectRegimeShift({ KV: kv } as any, 'volatile', 'bear_market')
  assert.equal(summary, 'shift:volatile→bear_market auto_optuna_off')
  assert.deepEqual(touched, [])
})

test('detectRegimeShift keeps its same / missing-label summaries', async () => {
  assert.equal(await detectRegimeShift({} as any, 'sideways', 'sideways'), 'same')
  assert.equal(await detectRegimeShift({} as any, null, 'sideways'), 'skip(missing_label)')
})
