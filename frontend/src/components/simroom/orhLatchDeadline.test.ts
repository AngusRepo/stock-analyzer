import { test } from 'node:test'
import * as assert from 'node:assert/strict'
import * as fs from 'node:fs'
import * as path from 'node:path'

// The trading room shows ORH as "pending" until the Worker can have latched it: the swing assessor
// returns before the opening-range latch while the market has been open < 20 minutes (09:20).
const root = process.cwd()
const simRoom = fs.readFileSync(path.join(root, 'src', 'components', 'simroom', 'SimRoom.tsx'), 'utf8')
const assessor = fs.readFileSync(path.join(root, '..', 'worker', 'src', 'lib', 'paperSwingAssessment.ts'), 'utf8')
const tradingConfig = fs.readFileSync(path.join(root, '..', 'worker', 'src', 'lib', 'tradingConfig.ts'), 'utf8')

test('ORH pending deadline is after the Worker entry window opens', () => {
  assert.ok(
    assessor.includes("sinceOpen<firstSignalOffsetMs?'swing_entry_window_not_open'"),
    'paperSwingAssessment entry-window guard not found',
  )
  const defaultOffset = tradingConfig.match(/firstSignalOffsetMinutes:\s*(\d+)/)
  assert.ok(defaultOffset, 'SWING_ENTRY_CONFIG_DEFAULTS.firstSignalOffsetMinutes not found')
  const openMinutes = 9 * 60 + Number(defaultOffset![1])
  const deadline = simRoom.match(/const ORH_LATCH_DEADLINE_MINUTES = 9 \* 60 \+ (\d+)/)
  assert.ok(deadline, 'ORH_LATCH_DEADLINE_MINUTES not found')
  const deadlineMinutes = 9 * 60 + Number(deadline![1])
  assert.ok(deadlineMinutes > openMinutes, `ORH pending ends ${deadlineMinutes} but the latch round is ${openMinutes}`)
  assert.ok(deadlineMinutes <= openMinutes + 2, 'ORH pending deadline should not hide a real gap for long')
  assert.ok(simRoom.includes('clock.minutes < ORH_LATCH_DEADLINE_MINUTES'))
  assert.ok(!simRoom.includes('09:15 定'))
})
