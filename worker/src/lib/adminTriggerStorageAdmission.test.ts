import { DatabaseSync } from 'node:sqlite'
import { readFileSync } from 'node:fs'
import assert from 'node:assert/strict'
import test from 'node:test'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'

function memoryKv(): KVNamespace & { values: Map<string, string> } {
  const values = new Map<string, string>()
  return {
    values,
    get: async (key: string, type?: string) => {
      const value = values.get(key) ?? null
      if (value == null || type !== 'json') return value
      return JSON.parse(value)
    },
    put: async (key: string, value: string) => {
      values.set(key, value)
    },
  } as unknown as KVNamespace & { values: Map<string, string> }
}

function capacityDb(sizeAfter?: number, error?: Error, onPrepare?: (query: string) => void): D1Database {
  return {
    prepare: (query: string) => {
      onPrepare?.(query)
      return {
        all: async () => {
          if (error) throw error
          return { results: [{ storage_admission_probe: 1 }], meta: { size_after: sizeAfter } }
        },
      }
    },
  } as unknown as D1Database
}

async function triggerManagedTask(input: { task?: string; sizeAfter?: number; error?: Error }) {
  const task = input.task ?? 'weekly-backtest'
  let taskCalls = 0
  let dbPrepareCalls = 0
  const routes = createAdminTriggerRoutes({
    buildTaskMap: () => ({
      [task]: async () => {
        taskCalls += 1
        return task === 'weekly-backtest' ? 'unexpected execution' : 'exempt task ok'
      },
    }),
  })
  const sql = new DatabaseSync(':memory:')
  sql.exec(readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql', 'utf8'))
  const ops = { prepare(query: string) {
    let args: any[] = []
    const statement = { bind(...values: any[]) { args = values; return statement },
      async first() { return sql.prepare(query).get(...args) ?? null },
      async all() { return { results: sql.prepare(query).all(...args), meta: { size_after: 0 } } },
      async run() { return { success: true, meta: { changes: Number(sql.prepare(query).run(...args).changes) } } }
    }
    return statement
  } }
  const kv = memoryKv()
  const env = {
    LOCAL_AUTH_BYPASS: '1',
    ENVIRONMENT: 'test',
    DB: capacityDb(input.sizeAfter, input.error, () => { dbPrepareCalls += 1 }),
    KV: kv, OPS_DB: ops, MULTI_D1_ACTIVE_DOMAINS: 'ops',
  } as any
  const response = await routes.request(
    `https://stockvision.invalid/api/admin/trigger/${task}?force=1&sync=1`,
    { method: 'POST' },
    env,
  )
  const body = await response.json() as any
  sql.close()
  return { response, body, taskCalls, dbPrepareCalls, kv }
}

test('admin trigger returns 507 and never calls task function at critical capacity', async () => {
  const result = await triggerManagedTask({ sizeAfter: 9_000_000_000 })
  assert.equal(result.response.status, 507)
  assert.equal(result.body.success, false)
  assert.equal(result.body.storage_admission.status, 'critical')
  assert.equal(result.body.storage_admission.utilizationPct, 90)
  assert.equal(result.taskCalls, 0, 'force=1 must not bypass storage admission')
  assert(
    [...result.kv.values.values()].some((value) => value.includes('blocked by storage admission')),
    'blocked decision must remain visible in scheduler logs',
  )
})

test('admin trigger fails closed and never calls task function when capacity probe fails', async () => {
  const result = await triggerManagedTask({ error: new Error('capacity probe unavailable') })
  assert.equal(result.response.status, 507)
  assert.equal(result.body.success, false)
  assert.equal(result.body.storage_admission.status, 'unknown')
  assert.equal(result.body.storage_admission.reason, 'legacy_d1_capacity_unknown')
  assert.equal(result.taskCalls, 0)
})

test('admin trigger runs exempt task without probing legacy DB', async () => {
  const result = await triggerManagedTask({ task: 'kv-config-drift', sizeAfter: 9_000_000_000 })
  assert.notEqual(result.response.status, 507)
  assert.equal(result.response.status, 200)
  assert.equal(result.body.success, true)
  assert.equal(result.taskCalls, 1)
  assert.equal(result.dbPrepareCalls, 0)
})
