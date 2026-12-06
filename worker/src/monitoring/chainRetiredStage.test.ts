import assert from 'node:assert/strict'
import test from 'node:test'
import { drawnStageRows } from './chain'
import { STAGES } from './judgment/executionChainDag'

test('a retired stage (daily-report, 12/3) left in OPS_DB is not judged, counted or shown', () => {
  assert.equal(Object.hasOwn(STAGES, 'daily-report'), false)
  const rows = [
    { stage_id: 'adapt', status: 'pending' },
    { stage_id: 'daily-report', status: 'pending', expected_by: '2026-12-04T07:00:00.000Z' },
    { stage_id: 'constructor', status: 'pending' },
    { stage_id: null, status: 'pending' },
  ]
  assert.deepEqual(drawnStageRows(rows).map((row) => row.stage_id), ['adapt'])
})
