import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { SWING_POLICY_VERSION, type SwingPositionState } from './paperSwingPolicy'
import { swingExitView, swingSessionsHeld } from './paperSwingExitView'

const state: SwingPositionState = { policy: SWING_POLICY_VERSION, entryDate: '2026-11-27', entryPrice: 63.0771855010661,
  entryOrLow: 62.8, decayCheckedSignalDate: '2026-11-27' }
const weekend = async (d: string) => [0, 6].includes(new Date(d + 'T12:00:00+08:00').getUTCDay())
const r33 = { l4Distribution: { operating_mode: 'r33_roster_isotonic_v1' }, exit: { swingHardStopPct: -0.1, swingMaxHoldSessions: 10 } }

test('R33 projection is the stop and age limit the runtime enforces, from trading:config.exit', async () => {
  const view = await swingExitView(state, r33, '2026-12-01', weekend)
  assert.ok(!('error' in view))
  assert.equal(view.mode, 'r33_decay')
  // assessSwingExit triggers at entryPrice * (1 + swingHardStopPct): 56.77 for the 2206 fill, not 58.03 (−8%).
  assert.ok(Math.abs(view.stop_price - 56.76946695095949) < 1e-9)
  assert.ok(Math.abs(view.stop_pct + 0.1) < 1e-12)
  assert.equal(view.max_hold_sessions, 10)
  assert.equal(view.orl_price, null, 'ORL does not exit under R33')
  // 11/27 (Fri) entry → 11/30 (Mon), 12/1 (Tue): age 2, as closeSwingSession counts sessions.
  assert.equal(view.sessions_held, 2)
  assert.equal(view.decay_checked_signal_date, '2026-11-27')
})

test('pre-R33 mode keeps the ORL line; invalid config is surfaced, not replaced by a default', async () => {
  const orl = await swingExitView(state, { l4Distribution: { operating_mode: 'l4_mlp_v1' },
    exit: { swingHardStopPct: -0.08, swingMaxHoldSessions: 20 } }, '2026-11-27', weekend)
  assert.ok(!('error' in orl))
  assert.equal(orl.mode, 'orl')
  assert.equal(orl.orl_price, 62.8)
  assert.equal(orl.sessions_held, 0)
  const bad = await swingExitView(state, { ...r33, exit: {} }, '2026-11-30', weekend)
  assert.ok('error' in bad && bad.error.startsWith('swing_exit_rules_invalid'))
})

test('holidays recorded in KV are not sessions', async () => {
  const holiday = async (d: string) => (await weekend(d)) || d === '2026-11-30'
  assert.equal(await swingSessionsHeld('2026-11-27', '2026-12-01', holiday), 1)
  assert.equal(await swingSessionsHeld('2026-11-27', '2026-11-26', holiday), null)
})

test('positions API exposes the projection to the UI', () => {
  const route = readFileSync(new URL('../routes/paper.ts', import.meta.url), 'utf8')
  assert.ok(route.includes('swing_exit: swingExit,'))
  assert.ok(route.includes('await swingExitView(swing, swingCfg, swingToday, swingClosed)'))
})
