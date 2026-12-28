import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { test } from 'node:test'
import { Hono } from 'hono'
import { app } from '../index'
import {
  invalidateWriteFreezeCache,
  isWriteFreezeAllowlisted,
  WORKER_WRITE_FREEZE_ALLOWLIST,
  WRITE_FREEZE_ALLOWLIST_METHODS,
  WRITE_FREEZE_ERROR_CODE,
  WRITE_FREEZE_KV_KEY,
  type WriteFreezeAllowlistEntry,
} from './writeFreeze'
import type { Bindings } from '../types'

// Card #1019 #5 CI Red-Gate Ratchet:
// Fails RED if any non-allowlisted Worker write entrypoint (HTTP route, queue consumer,
// scheduled cron, or newly added route module) bypasses the `db:maintenance:write_freeze` gate.

const HERE = path.dirname(fileURLToPath(import.meta.url))
const WORKER_SRC = path.resolve(HERE, '..')
const ALLOWED_ALLOWLIST_CATEGORIES = new Set(['unfreeze', 'read_only', 'health_status'])

interface RouteRecord {
  method: string
  path: string
  handler?: { name?: string }
}

export function auditWorkerWriteFreezeCoverage(params: {
  routes: readonly RouteRecord[]
  allowlist: readonly WriteFreezeAllowlistEntry[]
  indexSource: string
  cronSource: string
  routeFiles: readonly string[]
}): string[] {
  const violations: string[] = []

  // 1. Validate hardcoded allowlist entries (only unfreeze / read_only / health_status allowed).
  const registeredRouteKeys = new Set(
    params.routes
      .filter((r) => r.method !== 'ALL')
      .map((r) => `${r.method.toUpperCase()} ${r.path}`),
  )
  for (const entry of params.allowlist) {
    if (!ALLOWED_ALLOWLIST_CATEGORIES.has(entry.category)) {
      violations.push(`invalid_allowlist_category:${entry.method} ${entry.path}:${entry.category}`)
    }
    if (!entry.reason || entry.reason.trim().length < 8) {
      violations.push(`missing_allowlist_reason:${entry.method} ${entry.path}`)
    }
    const key = `${entry.method.toUpperCase()} ${entry.path}`
    if (!registeredRouteKeys.has(key)) {
      violations.push(`allowlist_route_not_registered:${key}`)
    }
  }

  // 2. Verify global write-freeze middleware is mounted BEFORE every mutating HTTP route.
  const gateIndex = params.routes.findIndex(
    (r) => r.method === 'ALL' && (r.path === '*' || r.path === '/*') && r.handler?.name === 'workerWriteFreezeGate',
  )
  if (gateIndex === -1) {
    violations.push('missing_global_workerWriteFreezeGate_middleware')
  }

  for (let i = 0; i < params.routes.length; i += 1) {
    const route = params.routes[i]
    const method = route.method.toUpperCase()
    if (method === 'ALL' || WRITE_FREEZE_ALLOWLIST_METHODS.has(method)) continue
    if (isWriteFreezeAllowlisted(method, route.path)) continue
    if (gateIndex === -1 || i < gateIndex) {
      violations.push(`unguarded_write_route:${method} ${route.path}`)
    }
  }

  // 3. Verify every route module in worker/src/routes/*.ts is imported/mounted in worker/src/index.ts
  //    so no new route module can silently bypass app's writeFreezeMiddleware.
  for (const fileName of params.routeFiles) {
    const stem = fileName.replace(/\.ts$/, '')
    const importRe = new RegExp(`['"]\\./routes/${stem}['"]`)
    if (!importRe.test(params.indexSource)) {
      violations.push(`unmounted_route_module:${fileName}`)
    }
  }

  // 4. Verify non-HTTP Worker write entrypoints (scheduled + queue + handleScheduledCron) check write freeze.
  const scheduledSection = params.indexSource.slice(
    params.indexSource.indexOf('async scheduled('),
    params.indexSource.indexOf('async queue('),
  )
  const queueSection = params.indexSource.slice(params.indexSource.indexOf('async queue('))
  if (!scheduledSection.includes('checkWriteFreeze(')) {
    violations.push('unguarded_worker_scheduled_entrypoint')
  }
  if (!queueSection.includes('checkWriteFreeze(')) {
    violations.push('unguarded_worker_queue_entrypoint')
  } else {
    const freezeBranchStart = queueSection.indexOf('if (freeze.frozen)')
    const freezeBranchEnd = freezeBranchStart >= 0 ? queueSection.indexOf('return', freezeBranchStart) : -1
    const freezeBranch = freezeBranchStart >= 0 && freezeBranchEnd > freezeBranchStart
      ? queueSection.slice(freezeBranchStart, freezeBranchEnd)
      : ''
    if (
      !freezeBranch.includes("event: 'write_freeze_queue_deferred'")
      || !freezeBranch.includes('msg.retry({ delaySeconds: 3600 })')
      || freezeBranch.includes('msg.ack(')
    ) {
      violations.push('worker_queue_freeze_must_defer_not_ack')
    }
  }
  if (!params.cronSource.includes('checkWriteFreeze(')) {
    violations.push('unguarded_cron_orchestrator_entrypoint')
  }

  return violations
}

test('CI ratchet: every Worker write route, queue, and scheduled entrypoint is guarded by write_freeze', () => {
  const indexSource = readFileSync(path.join(WORKER_SRC, 'index.ts'), 'utf8')
  const cronSource = readFileSync(path.join(WORKER_SRC, 'lib', 'cronOrchestrator.ts'), 'utf8')
  const routeFiles = readdirSync(path.join(WORKER_SRC, 'routes'))
    .filter((name) => name.endsWith('.ts') && !name.endsWith('.test.ts'))
    .sort()

  const violations = auditWorkerWriteFreezeCoverage({
    routes: app.routes as unknown as RouteRecord[],
    allowlist: WORKER_WRITE_FREEZE_ALLOWLIST,
    indexSource,
    cronSource,
    routeFiles,
  })
  assert.deepEqual(violations, [], `Worker write-freeze CI ratchet violations:\n${violations.join('\n')}`)
})

test('CI ratchet behavioral sweep: EVERY non-allowlisted mutating Worker route returns 503 with 0 DB writes when frozen', async () => {
  invalidateWriteFreezeCache()
  let dbCalls = 0
  const db = {
    prepare() {
      dbCalls += 1
      throw new Error('DB must not be touched while write_freeze is active')
    },
    async batch() {
      dbCalls += 1
      throw new Error('DB batch must not be touched while write_freeze is active')
    },
  } as unknown as D1Database
  const kv = {
    async get(key: string) {
      if (key === WRITE_FREEZE_KV_KEY) return JSON.stringify({ frozen: true, at: '2026-12-27T16:00:00Z' })
      return null
    },
  } as unknown as KVNamespace
  const env = {
    DB: db,
    CORE_DB: db,
    MARKET_DB: db,
    LEARNING_DB: db,
    RESEARCH_DB: db,
    PAPER_DB: db,
    EXECUTION_DB: db,
    OPS_DB: db,
    KV: kv,
    STOCKVISION_AUTH_TOKEN: 'test-token',
  } as unknown as Bindings

  const seen = new Set<string>()
  let checkedCount = 0
  for (const route of app.routes) {
    const method = route.method.toUpperCase()
    if (method === 'ALL' || WRITE_FREEZE_ALLOWLIST_METHODS.has(method)) continue
    if (isWriteFreezeAllowlisted(method, route.path)) continue
    const concretePath = route.path
      .replace(/:([A-Za-z0-9_]+)\{[^}]+\}/g, 'sample')
      .replace(/:([A-Za-z0-9_]+)/g, '1')
    const key = `${method} ${concretePath}`
    if (seen.has(key)) continue
    seen.add(key)

    const res = await app.request(concretePath, {
      method,
      headers: { Authorization: 'Bearer test-token' },
    }, env)
    assert.equal(res.status, 503, `Expected 503 for frozen route ${method} ${route.path} (tested ${concretePath})`)
    const body = await res.json() as Record<string, unknown>
    assert.equal(body.error, WRITE_FREEZE_ERROR_CODE)
    checkedCount += 1
  }

  assert.ok(checkedCount >= 80, `Expected comprehensive sweep of mutating Worker routes, checked only ${checkedCount}`)
  assert.equal(dbCalls, 0, 'Zero DB calls allowed across entire frozen mutating route sweep')
})

test('CI ratchet behavioral sweep: no GET route can send a write statement to any D1 binding while frozen', async () => {
  invalidateWriteFreezeCache()
  const writes: string[] = []
  let route = ''
  let reads = 0
  const statement = {
    bind() { return statement },
    async first() { return null },
    async all() { return { results: [], success: true, meta: {} } },
    async run() { return { results: [], success: true, meta: { changes: 0 } } },
    async raw() { return [] },
  }
  const db = {
    prepare(sql: string) {
      if (/^\s*(INSERT|UPDATE|DELETE|REPLACE|CREATE|ALTER|DROP)\b/i.test(sql)) writes.push(`${route}: ${sql.trim().slice(0, 60)}`)
      else reads += 1
      return statement
    },
    async batch() { return [] },
    async exec(sql: string) { writes.push(`${route}: ${sql.slice(0, 60)}`) },
  } as unknown as D1Database
  const env = {
    DB: db, CORE_DB: db, MARKET_DB: db, LEARNING_DB: db, OPS_DB: db, EXECUTION_DB: db, PAPER_DB: db, RESEARCH_DB: db,
    KV: {
      async get(key: string) {
        if (key === WRITE_FREEZE_KV_KEY) return JSON.stringify({ frozen: true, at: '2026-12-27T16:00:00Z' })
        return key.startsWith('oauth:state:') ? '1' : null
      },
      async put() {},
      async delete() {},
    },
    STOCKVISION_AUTH_TOKEN: 'test-token',
    JWT_SECRET: 'test-jwt-secret-padding-bytes-000000',
  } as unknown as Bindings

  const originalFetch = globalThis.fetch
  globalThis.fetch = (async () => new Response(
    JSON.stringify({ access_token: 'x', id: '1', email: 'a@example.test', name: 'a', picture: '' }),
    { headers: { 'content-type': 'application/json' } },
  )) as typeof fetch
  try {
    for (const path of new Set(app.routes.filter((r) => r.method === 'GET').map((r) => r.path))) {
      route = path
      const background: Promise<unknown>[] = []
      const concrete = path.replace(/:([A-Za-z0-9_]+)(\{[^}]+\})?/g, '1')
      await Promise.race([
        app.request(`${concrete}?code=c&state=s`, { headers: { Authorization: 'Bearer test-token' } }, env, {
          waitUntil: (p: Promise<unknown>) => { background.push(p) },
          passThroughOnException() {},
          props: {},
        }),
        new Promise((resolve) => setTimeout(resolve, 1_500)),
      ])
      await Promise.race([Promise.allSettled(background), new Promise((resolve) => setTimeout(resolve, 100))])
    }
  } finally {
    globalThis.fetch = originalFetch
  }
  assert.ok(reads > 0, 'The sweep must reach the databases')
  assert.deepEqual(writes, [])
})

test('CI ratchet negative self-test: fails RED on unguarded route, unmounted route file, invalid allowlist, or unguarded queue/cron', () => {
  const unguardedApp = new Hono()
  unguardedApp.post('/api/admin/new-unguarded-write', (c) => c.json({ ok: true }))

  const routeViolations = auditWorkerWriteFreezeCoverage({
    routes: unguardedApp.routes as unknown as RouteRecord[],
    allowlist: [
      {
        method: 'POST',
        path: '/api/admin/new-unguarded-write',
        category: 'arbitrary_write' as any,
        reason: 'bad',
      },
    ],
    indexSource: 'async scheduled() {} async queue() {}',
    cronSource: 'export async function handleScheduledCron() {}',
    routeFiles: ['orphanWriterRoutes.ts'],
  })

  assert.ok(routeViolations.some((v) => v.startsWith('missing_global_workerWriteFreezeGate_middleware')))
  assert.ok(routeViolations.some((v) => v.startsWith('unguarded_write_route:POST /api/admin/new-unguarded-write')))
  assert.ok(routeViolations.some((v) => v.startsWith('invalid_allowlist_category:')))
  assert.ok(routeViolations.some((v) => v.startsWith('unmounted_route_module:orphanWriterRoutes.ts')))
  assert.ok(routeViolations.includes('unguarded_worker_scheduled_entrypoint'))
  assert.ok(routeViolations.includes('unguarded_worker_queue_entrypoint'))
  assert.ok(routeViolations.includes('unguarded_cron_orchestrator_entrypoint'))

  const ackOnFreezeViolations = auditWorkerWriteFreezeCoverage({
    routes: [],
    allowlist: [],
    indexSource: `async scheduled() { checkWriteFreeze() } async queue() { const freeze = await checkWriteFreeze(); if (freeze.frozen) { console.warn({ event: 'write_freeze_queue_dropped' }); msg.ack(); return } }`,
    cronSource: 'export async function handleScheduledCron() { checkWriteFreeze() }',
    routeFiles: [],
  })
  assert.ok(ackOnFreezeViolations.includes('worker_queue_freeze_must_defer_not_ack'))
})
