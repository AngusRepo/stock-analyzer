import test from 'node:test'
import assert from 'node:assert/strict'
import {
  forwardProxyHealthAlerts,
  PROTECTED_HOLDINGS_TTL_SECONDS,
  runIntradayProxyProtectionAndAlerts,
  syncProtectedHoldingsToProxy,
  type ProxyProtectionEnv,
} from './shioajiProxyProtection'
import { setOperatorAlertKvRetryDelayMsForTest } from './operatorAlert'

function createMockKv() {
  const store = new Map<string, string>()
  return {
    store,
    kv: {
      async get(key: string) {
        return store.get(key) ?? null
      },
      async put(key: string, value: string) {
        store.set(key, value)
      },
      async delete(key: string) {
        store.delete(key)
      },
    } as unknown as KVNamespace,
  }
}

function createMockDb(rowsOrError: Array<{ symbol: string }> | Error): D1Database {
  return {
    prepare() {
      return {
        bind() {
          return {
            async all() {
              if (rowsOrError instanceof Error) throw rowsOrError
              return { results: rowsOrError }
            },
          }
        },
      }
    },
  } as unknown as D1Database
}

function baseEnv(
  db: D1Database,
  kv: KVNamespace,
  extra: Partial<ProxyProtectionEnv> = {},
): ProxyProtectionEnv {
  return {
    DB: db,
    KV: kv,
    SHIOAJI_PROXY_URL: 'https://proxy.example.test',
    PROXY_SERVICE_TOKEN: 'svc-token',
    SHIOAJI_PROXY_HEALTH_TOKEN: 'health-token',
    ...extra,
  }
}

test('syncProtectedHoldingsToProxy sends open holdings with 15m TTL', async () => {
  const { kv } = createMockKv()
  const db = createMockDb([{ symbol: '2330' }, { symbol: '2317' }, { symbol: '2330' }])
  const calls: Array<{ url: string; method: string; auth: string | null; body: unknown }> = []

  const res = await syncProtectedHoldingsToProxy(baseEnv(db, kv), {
    fetchImpl: async (input, init) => {
      const headers = new Headers(init?.headers)
      calls.push({
        url: String(input),
        method: String(init?.method ?? 'GET'),
        auth: headers.get('Authorization'),
        body: JSON.parse(String(init?.body ?? '{}')),
      })
      return new Response(JSON.stringify({ status: 'ok', protected_holdings_count: 2 }), { status: 200 })
    },
  })

  assert.deepEqual(res, { status: 'synced', count: 2, ttlSeconds: PROTECTED_HOLDINGS_TTL_SECONDS })
  assert.equal(calls.length, 1)
  assert.equal(calls[0].url, 'https://proxy.example.test/orderbook/protected-holdings')
  assert.equal(calls[0].method, 'POST')
  assert.equal(calls[0].auth, 'Bearer svc-token')
  assert.deepEqual(calls[0].body, { symbols: ['2330', '2317'], ttl_seconds: 900 })
})

test('syncProtectedHoldingsToProxy skips POST when DB read fails (never clears proxy protection)', async () => {
  const { kv } = createMockKv()
  const db = createMockDb(new Error('d1_unavailable'))
  let fetchCalled = false

  const res = await syncProtectedHoldingsToProxy(baseEnv(db, kv), {
    fetchImpl: async () => {
      fetchCalled = true
      return new Response('{}', { status: 200 })
    },
  })

  assert.deepEqual(res, { status: 'skipped', reason: 'db_read_failed' })
  assert.equal(fetchCalled, false)
})

test('syncProtectedHoldingsToProxy treats 404/405 from older proxy as non-fatal no-op', async () => {
  const { kv } = createMockKv()
  const db = createMockDb([{ symbol: '2330' }])

  for (const status of [404, 405]) {
    const res = await syncProtectedHoldingsToProxy(baseEnv(db, kv), {
      fetchImpl: async () => new Response('Not Found', { status }),
    })
    assert.deepEqual(res, { status: 'skipped', reason: 'unsupported_proxy' })
  }
})

test('forwardProxyHealthAlerts treats old proxy /health missing new fields as clean no-op', async () => {
  const { kv, store } = createMockKv()
  const db = createMockDb([])

  const res = await forwardProxyHealthAlerts(baseEnv(db, kv), {
    nowMs: Date.parse('2026-12-30T03:00:00Z'),
    fetchImpl: async (input, init) => {
      const headers = new Headers(init?.headers)
      assert.equal(String(input), 'https://proxy.example.test/health')
      assert.equal(headers.get('Authorization'), 'Bearer health-token')
      return new Response(JSON.stringify({ status: 'ok', connected: true }), { status: 200 })
    },
  })

  assert.deepEqual(res, { status: 'checked', forwarded: [], skipped: [], failed: [] })
  assert.equal(store.size, 0)
})

test('forwardProxyHealthAlerts forwards undelivered + high-water once per TW day and retries on delivery failure', async () => {
  setOperatorAlertKvRetryDelayMsForTest(1)
  try {
    const { kv } = createMockKv()
    const db = createMockDb([])
    const discordBodies: string[] = []
    let discordShouldSucceed = false

    const origFetch = globalThis.fetch
    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input)
      if (url.startsWith('https://discord.example.test/webhook')) {
        discordBodies.push(String(init?.body ?? ''))
        return new Response(discordShouldSucceed ? null : 'err', { status: discordShouldSucceed ? 204 : 500 })
      }
      return origFetch(input, init)
    }) as typeof fetch

    try {
      const env = baseEnv(db, kv, {
        DISCORD_WEBHOOK_URL: 'https://discord.example.test/webhook',
      })
      const healthFetch: typeof fetch = async () =>
        new Response(JSON.stringify({
          status: 'ok',
          total_subscription_count: 185,
          subscription_warn_threshold: 180,
          stream_subscription_limit: 200,
          undelivered_alerts: [
            {
              type: 'subscription_cap_exhausted',
              severity: 'critical',
              message: 'lot_type=board_lot total=200/200 needed=2 reason=subscription_cap_no_evictable_symbol',
            },
          ],
        }), { status: 200 })

      const day1 = Date.parse('2026-12-30T03:00:00Z') // 11:00 TW

      // 1st run: Discord fails -> NOT marked sent, so next run retries!
      const r1 = await forwardProxyHealthAlerts(env, { fetchImpl: healthFetch, nowMs: day1 })
      assert.equal(r1.status, 'checked')
      assert.deepEqual(r1.forwarded, [])
      assert.deepEqual(r1.failed.sort(), ['subscription_cap_exhausted', 'subscription_high_water'])
      assert.equal(discordBodies.length, 2)

      // 2nd run: Discord succeeds -> forwarded and recorded as sent!
      discordShouldSucceed = true
      const r2 = await forwardProxyHealthAlerts(env, { fetchImpl: healthFetch, nowMs: day1 + 60_000 })
      assert.deepEqual(r2.forwarded.sort(), ['subscription_cap_exhausted', 'subscription_high_water'])
      assert.deepEqual(r2.failed, [])
      assert.equal(discordBodies.length, 4)

      // Verify zero stock symbols leaked in alert bodies
      for (const body of discordBodies) {
        assert.equal(body.includes('2330'), false)
        assert.equal(body.includes('2317'), false)
      }

      // 3rd run same TW day: both skipped (once-per-day dedup)
      const r3 = await forwardProxyHealthAlerts(env, { fetchImpl: healthFetch, nowMs: day1 + 120_000 })
      assert.deepEqual(r3.forwarded, [])
      assert.deepEqual(r3.skipped.sort(), ['subscription_cap_exhausted', 'subscription_high_water'])
      assert.equal(discordBodies.length, 4)

      // Next TW day: alerts fire again
      const day2 = Date.parse('2026-12-31T03:00:00Z')
      const r4 = await forwardProxyHealthAlerts(env, { fetchImpl: healthFetch, nowMs: day2 })
      assert.deepEqual(r4.forwarded.sort(), ['subscription_cap_exhausted', 'subscription_high_water'])
      assert.equal(discordBodies.length, 6)
    } finally {
      globalThis.fetch = origFetch
    }
  } finally {
    setOperatorAlertKvRetryDelayMsForTest()
  }
})

test('runIntradayProxyProtectionAndAlerts isolates sync failure from alert forwarding', async () => {
  const { kv } = createMockKv()
  const db = createMockDb(new Error('db_down'))
  const res = await runIntradayProxyProtectionAndAlerts(baseEnv(db, kv), {
    nowMs: Date.parse('2026-12-30T03:00:00Z'),
    fetchImpl: async () => new Response(JSON.stringify({ status: 'ok' }), { status: 200 }),
  })
  assert.deepEqual(res.sync, { status: 'skipped', reason: 'db_read_failed' })
  assert.equal(res.alerts.status, 'checked')
})
