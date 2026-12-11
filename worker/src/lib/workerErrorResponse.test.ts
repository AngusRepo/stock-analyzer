import assert from 'node:assert/strict'
import test from 'node:test'
import { Hono } from 'hono'
import { HTTPException } from 'hono/http-exception'
import { adminReadRoutes } from '../routes/adminReadRoutes'
import { workerErrorResponse } from './workerErrorResponse'

function createApp(register: (sub: Hono) => void) {
  const app = new Hono()
  app.onError(workerErrorResponse)
  const sub = new Hono()
  register(sub)
  app.route('/', sub)
  return app
}

async function captureConsoleError<T>(fn: () => T | Promise<T>): Promise<{ result: T; logs: string[] }> {
  const logs: string[] = []
  const prev = console.error
  console.error = (...args: unknown[]) => {
    logs.push(args.map((a) => String(a)).join(' '))
  }
  try {
    const result = await fn()
    return { result, logs }
  } finally {
    console.error = prev
  }
}

test('admin route D1 overloaded returns HTTP 503 JSON with Retry-After: 30 and logs [worker-error]', async () => {
  const app = createApp((sub) => {
    sub.get('/api/admin/strategy/learning', () => {
      throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.')
    })
  })
  const { result: res, logs } = await captureConsoleError(() => app.request('/api/admin/strategy/learning'))
  assert.equal(res.status, 503)
  assert.equal(res.headers.get('Retry-After'), '30')
  const body = await res.json() as any
  assert.equal(body.success, false)
  assert.equal(body.transient, true)
  assert.match(body.error, /D1 DB is overloaded/)
  assert.ok(logs.some((line) => line.includes('[worker-error]') && line.includes('GET') && line.includes('/api/admin/strategy/learning')))
})

test('admin route deterministic error returns HTTP 500 JSON with truncated error message (<=300 chars)', async () => {
  const longDetail = `strategy_spec_registry_contains_stale_runtime_rows_seed_required:${'x'.repeat(400)}`
  const app = createApp((sub) => {
    sub.get('/api/admin/strategy/learning', () => {
      throw new Error(longDetail)
    })
  })
  const { result: res, logs } = await captureConsoleError(() => app.request('/api/admin/strategy/learning'))
  assert.equal(res.status, 500)
  assert.equal(res.headers.get('Retry-After'), null)
  const body = await res.json() as any
  assert.equal(body.success, false)
  assert.equal(body.transient, false)
  assert.ok(body.error.startsWith('strategy_spec_registry_contains_stale_runtime_rows_seed_required:'))
  assert.equal(body.error.length, 300)
  assert.ok(logs.some((line) => line.includes('[worker-error]') && line.includes(longDetail)))
})

test('public route does not leak internal error message in response body, but logs full message', async () => {
  const app = createApp((sub) => {
    sub.get('/api/stocks/2330', () => {
      throw new Error('secret detail should never leak')
    })
    sub.get('/api/stocks/2331', () => {
      throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.')
    })
  })
  const { result: res500, logs: logs500 } = await captureConsoleError(() => app.request('/api/stocks/2330'))
  assert.equal(res500.status, 500)
  const body500 = await res500.json() as any
  assert.deepEqual(body500, { success: false, error: 'internal_error', transient: false })
  assert.ok(!JSON.stringify(body500).includes('secret detail'))
  assert.ok(logs500.some((line) => line.includes('[worker-error]') && line.includes('secret detail should never leak')))

  const { result: res503 } = await captureConsoleError(() => app.request('/api/stocks/2331'))
  assert.equal(res503.status, 503)
  assert.equal(res503.headers.get('Retry-After'), '30')
  const body503 = await res503.json() as any
  assert.deepEqual(body503, { success: false, error: 'service_temporarily_unavailable', transient: true })
  assert.ok(!JSON.stringify(body503).includes('D1 DB is overloaded'))
})

test('HTTPException is returned verbatim via getResponse()', async () => {
  const app = createApp((sub) => {
    sub.get('/api/admin/teapot', () => {
      throw new HTTPException(418, { message: 'short and stout' })
    })
  })
  const res = await app.request('/api/admin/teapot')
  assert.equal(res.status, 418)
  assert.equal(await res.text(), 'short and stout')
})

test('mounted adminReadRoutes specs and evidence-profiles return 503 JSON when D1 throws overloaded', async () => {
  const app = new Hono()
  app.onError(workerErrorResponse)
  app.route('/', adminReadRoutes as any)

  const overloadedDb = {
    prepare: () => ({
      bind: () => ({
        all: async () => { throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.') },
        first: async () => { throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.') },
        run: async () => { throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.') },
      }),
      all: async () => { throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.') },
      first: async () => { throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.') },
      run: async () => { throw new Error('D1_ERROR: D1 DB is overloaded. Requests queued for too long.') },
    }),
  }
  const env = {
    STOCKVISION_AUTH_TOKEN: 'service-token',
    MULTI_D1_ACTIVE_DOMAINS: 'learning,ops',
    MULTI_D1_STRICT: 'true',
    LEARNING_DB: overloadedDb,
    OPS_DB: overloadedDb,
    DB: overloadedDb,
    KV: { get: async () => null, put: async () => {} },
  }
  const headers = { Authorization: 'Bearer service-token' }

  for (const path of ['/api/admin/strategy/specs', '/api/admin/strategy/evidence-profiles']) {
    const { result: res } = await captureConsoleError(() => app.request(path, { headers }, env))
    assert.equal(res.status, 503, path)
    assert.equal(res.headers.get('Retry-After'), '30', path)
    const body = await res.json() as any
    assert.equal(body.success, false, path)
    assert.equal(body.transient, true, path)
    assert.match(body.error, /D1 DB is overloaded/, path)
  }
})
