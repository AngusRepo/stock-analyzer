import assert from 'node:assert/strict'
import test from 'node:test'
import { createAdminTriggerRoutes, RETIRED_TRIGGER_TASKS } from '../routes/adminTriggerRoutes'

// A Cloud Scheduler job left over after the S12 retirement (weekly-s12-smcvwap-calibration, Sat 22:45 UTC)
// must get a 2xx retired receipt: no task map, ticket, lease, queue message, D1 or KV write, no retry.
test('retired S12 triggers return an explicit retired receipt without touching any binding', async () => {
  const touched: string[] = []
  const trap = (name: string) => new Proxy({}, { get: (_t, key) => { touched.push(`${name}.${String(key)}`); throw new Error(`${name} touched`) } })
  let taskMapBuilt = 0
  const routes = createAdminTriggerRoutes({ buildTaskMap: () => { taskMapBuilt += 1; return {} } })
  const env = { LOCAL_AUTH_BYPASS: '1', ENVIRONMENT: 'test', DB: trap('DB'), OPS_DB: trap('OPS_DB'), LEARNING_DB: trap('LEARNING_DB'),
    KV: trap('KV'), UPDATE_QUEUE: trap('UPDATE_QUEUE') } as any
  for (const [task, reason] of Object.entries(RETIRED_TRIGGER_TASKS)) {
    const response = await routes.request(`https://stockvision.invalid/api/admin/trigger/${task}?cadence=auto`, {
      method: 'POST',
      headers: { 'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/weekly-s12-smcvwap-calibration',
        'X-CloudScheduler-ScheduleTime': '2026-12-05T22:45:00Z' },
    }, env)
    assert.equal(response.status, 200, task)
    assert.deepEqual(await response.json(), { success: true, skipped: true, retired: true, task, reason })
  }
  assert.equal(taskMapBuilt, 0)
  assert.deepEqual(touched, [])
  assert.deepEqual(Object.keys(RETIRED_TRIGGER_TASKS).sort(), ['s12-replay-backfill', 's12-research-recovery', 's12-smcvwap-calibration'])
})
