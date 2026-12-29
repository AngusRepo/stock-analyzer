import assert from 'node:assert/strict'
import test from 'node:test'
import {
  EXECUTION_GATEWAY_KEEPWARM_INTERVAL_MS,
  EXECUTION_GATEWAY_KEEPWARM_KV_KEY,
  isInExecutionGatewayKeepWarmWindow,
  maybeKeepWarmExecutionGateway,
  type ExecutionGatewayKeepWarmEnv,
} from './executionGatewayKeepWarm'

function createMemKv() {
  const store = new Map<string, string>()
  return {
    store,
    kv: {
      get: async (key: string, type?: string) => {
        const raw = store.get(key)
        if (raw === undefined) return null
        return type === 'json' ? JSON.parse(raw) : raw
      },
      put: async (key: string, value: string) => {
        store.set(key, value)
      },
    },
  }
}

function makeEnv(kv: any, overrides: Partial<ExecutionGatewayKeepWarmEnv> = {}): ExecutionGatewayKeepWarmEnv {
  return {
    KV: kv,
    ML_CONTROLLER_URL: 'https://controller.invalid/',
    ML_CONTROLLER_SECRET: 'controller-secret',
    LIVE_EXECUTION_SHADOW_CLIENT_ENABLED: '1',
    ...overrides,
  }
}

test('keep-warm interval stays strictly under 15-minute Cloud Run scale-to-zero threshold', () => {
  assert.ok(EXECUTION_GATEWAY_KEEPWARM_INTERVAL_MS > 0 && EXECUTION_GATEWAY_KEEPWARM_INTERVAL_MS < 15 * 60_000)
})

test('window boundaries wake pre-open at 08:45-08:59 TW and keep warm 09:00-13:30 TW only', () => {
  assert.equal(isInExecutionGatewayKeepWarmWindow('premarket', Date.parse('2026-12-30T08:40:00+08:00')), false)
  assert.equal(isInExecutionGatewayKeepWarmWindow('premarket', Date.parse('2026-12-30T08:45:00+08:00')), true)
  assert.equal(isInExecutionGatewayKeepWarmWindow('premarket', Date.parse('2026-12-30T08:50:00+08:00')), true)
  assert.equal(isInExecutionGatewayKeepWarmWindow('premarket', Date.parse('2026-12-30T09:00:00+08:00')), false)
  assert.equal(isInExecutionGatewayKeepWarmWindow('intraday', Date.parse('2026-12-30T08:59:00+08:00')), false)
  assert.equal(isInExecutionGatewayKeepWarmWindow('intraday', Date.parse('2026-12-30T09:00:00+08:00')), true)
  assert.equal(isInExecutionGatewayKeepWarmWindow('intraday', Date.parse('2026-12-30T13:30:00+08:00')), true)
  assert.equal(isInExecutionGatewayKeepWarmWindow('intraday', Date.parse('2026-12-30T13:31:00+08:00')), false)
})

test('pre-open 08:50 wakeup and intraday <15m keep-warm cadence via ml-controller /finlab/execution/gateway-health', async () => {
  const { kv, store } = createMemKv()
  const env = makeEnv(kv)
  const calls: Array<{ url: string; method: string; token: string | null }> = []
  const okFetch: typeof fetch = async (input, init) => {
    calls.push({
      url: String(input),
      method: String(init?.method ?? 'GET'),
      token: new Headers(init?.headers).get('X-Controller-Token'),
    })
    return new Response(JSON.stringify({
      status: 'ok',
      reason: 'execution_gateway_health_ok',
      gateway_status: 'disabled_or_not_started',
      relay_authenticated_with_google_iam: true,
    }), { status: 200, headers: { 'Content-Type': 'application/json' } })
  }

  // 08:30 TW: before premarket window -> skipped, no HTTP call
  const early = await maybeKeepWarmExecutionGateway(env, {
    phase: 'premarket',
    nowMs: Date.parse('2026-12-30T08:30:00+08:00'),
    fetchFn: okFetch,
  })
  assert.equal(early.status, 'skipped')
  assert.equal(calls.length, 0)

  // 08:50 TW: pre-open wakeup fires!
  const wake = await maybeKeepWarmExecutionGateway(env, {
    phase: 'premarket',
    nowMs: Date.parse('2026-12-30T08:50:00+08:00'),
    fetchFn: okFetch,
  })
  assert.equal(wake.status, 'ok')
  assert.equal(calls.length, 1)
  assert.equal(calls[0].url, 'https://controller.invalid/finlab/execution/gateway-health')
  assert.equal(calls[0].method, 'GET')
  assert.equal(calls[0].token, 'controller-secret')

  // 09:00 TW: 10 minutes after 08:50 (>= 9 min interval) -> fires at market open!
  const atOpen = await maybeKeepWarmExecutionGateway(env, {
    phase: 'intraday',
    nowMs: Date.parse('2026-12-30T09:00:00+08:00'),
    fetchFn: okFetch,
  })
  assert.equal(atOpen.status, 'ok')
  assert.equal(calls.length, 2)

  // 09:05 TW: only 5 minutes elapsed -> throttled (zero HTTP call)
  const mid = await maybeKeepWarmExecutionGateway(env, {
    phase: 'intraday',
    nowMs: Date.parse('2026-12-30T09:05:00+08:00'),
    fetchFn: okFetch,
  })
  assert.equal(mid.status, 'throttled')
  assert.equal(calls.length, 2)

  // 09:09 TW: 9 minutes elapsed -> fires again (< 15 min)
  const nextTick = await maybeKeepWarmExecutionGateway(env, {
    phase: 'intraday',
    nowMs: Date.parse('2026-12-30T09:09:00+08:00'),
    fetchFn: okFetch,
  })
  assert.equal(nextTick.status, 'ok')
  assert.equal(calls.length, 3)

  // 13:31 TW: after market close -> skipped so gateway can scale back to 0
  const afterClose = await maybeKeepWarmExecutionGateway(env, {
    phase: 'intraday',
    nowMs: Date.parse('2026-12-30T13:31:00+08:00'),
    fetchFn: okFetch,
  })
  assert.equal(afterClose.status, 'skipped')
  assert.equal(calls.length, 3)

  const receipt = JSON.parse(store.get(EXECUTION_GATEWAY_KEEPWARM_KV_KEY)!)
  assert.equal(receipt.status, 'ok')
  assert.equal(receipt.last_ok_ms, Date.parse('2026-12-30T09:09:00+08:00'))
})

test('failed keep-warm ping preserves last_ok_ms and recovers after 60s failure backoff', async () => {
  const { kv, store } = createMemKv()
  const env = makeEnv(kv)
  let calls = 0
  const flakyFetch: typeof fetch = async () => {
    calls += 1
    if (calls === 1) throw new DOMException('timeout', 'TimeoutError')
    return new Response(JSON.stringify({ status: 'ok', reason: 'execution_gateway_health_ok', gateway_status: 'ready' }), { status: 200 })
  }

  const t0 = Date.parse('2026-12-30T09:10:00+08:00')
  const failed = await maybeKeepWarmExecutionGateway(env, { phase: 'intraday', nowMs: t0, fetchFn: flakyFetch })
  assert.equal(failed.status, 'unknown')
  assert.equal(calls, 1)
  assert.equal(JSON.parse(store.get(EXECUTION_GATEWAY_KEEPWARM_KV_KEY)!).last_ok_ms, null)

  // 30s later: within 60s failure backoff
  const backoff = await maybeKeepWarmExecutionGateway(env, { phase: 'intraday', nowMs: t0 + 30_000, fetchFn: flakyFetch })
  assert.equal(backoff.status, 'backoff')
  assert.equal(calls, 1)

  // 61s later: retries and recovers well before 15m idle timeout
  const recovered = await maybeKeepWarmExecutionGateway(env, { phase: 'intraday', nowMs: t0 + 61_000, fetchFn: flakyFetch })
  assert.equal(recovered.status, 'ok')
  assert.equal(calls, 2)
  assert.equal(JSON.parse(store.get(EXECUTION_GATEWAY_KEEPWARM_KV_KEY)!).last_ok_ms, t0 + 61_000)
})

test('keep-warm is completely inert when shadow client is disabled', async () => {
  const { kv } = createMemKv()
  let called = false
  const res = await maybeKeepWarmExecutionGateway(
    makeEnv(kv, { LIVE_EXECUTION_SHADOW_CLIENT_ENABLED: '0' }),
    {
      phase: 'intraday',
      nowMs: Date.parse('2026-12-30T09:00:00+08:00'),
      fetchFn: async () => {
        called = true
        return new Response('{}')
      },
    },
  )
  assert.equal(res.status, 'skipped')
  assert.equal(res.reason, 'execution_shadow_client_disabled')
  assert.equal(called, false)
})
