import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import type { MonitoringEnv } from './env'
import { createMonitoringHandler, STATE_TTL_S, TRADING_CHANNEL_ROUTES } from './index'
import { accessHeaders, accessKeys, TEST_AUD, TEST_TEAM, TEST_TOKEN } from './monitoringAuth.testSupport'
import { normalizeProxyHealthUrl, sanitizeProxyReason, tradingChannelHealthReport } from './tradingChannel'

// 2026-12-21 (Mon) 09:15 TW (01:15 UTC) — inside Taiwan trading window.
const MARKET_OPEN_MS = Date.parse('2026-12-21T01:15:00Z')
// 2026-12-21 (Mon) 22:00 TW (14:00 UTC) — outside trading window.
const EVENING_MS = Date.parse('2026-12-21T14:00:00Z')
// 2026-12-20 (Sun) 10:00 TW (02:00 UTC) — weekend.
const WEEKEND_MS = Date.parse('2026-12-20T02:00:00Z')

const FAKE_PROXY_URL = 'https://shioaji-proxy-secret-host.invalid'
const FAKE_PROXY_TOKEN = 'fake-shioaji-proxy-token-never-in-output-987654'

function fakeKv(entries: Record<string, string> = {}): KVNamespace {
  return {
    get: async (key: string, type?: string) => {
      const value = entries[key] ?? null
      if (value == null) return null
      return type === 'json' ? JSON.parse(value) : value
    },
  } as unknown as KVNamespace
}

function makeEnv(overrides: Partial<MonitoringEnv> = {}, kvEntries: Record<string, string> = {}): MonitoringEnv {
  return {
    KV: fakeKv(kvEntries),
    SHIOAJI_PROXY_URL: FAKE_PROXY_URL,
    SHIOAJI_PROXY_HEALTH_TOKEN: FAKE_PROXY_TOKEN,
    ...overrides,
  } as MonitoringEnv
}

function healthyProxyBody(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    status: 'ok',
    service: 'shioaji-proxy',
    ok: true,
    connected: true,
    quote_session_up: true,
    quote_session_event_code: 16,
    quote_session_event_at: '2026-12-21T01:00:05Z',
    quote_session_event: 'subscribe_ok',
    process_poisoned: false,
    process_poison_reason: null,
    process_poisoned_at: null,
    broker_query_timeout_count: 0,
    streaming_control_busy: false,
    streaming_control_timeout_count: 0,
    session_epoch: 3,
    subscribed_count: 14,
    bidask_subscribed_count: 8,
    cached_ticks: 14,
    cached_bidasks: 8,
    simtrade_bidasks_excluded_total: { board_lot: 0, odd_lot: 0 },
    simtrade_bidask_symbols: 0,
    simtrade_active_symbols: 0,
    auth_configured: true,
    market_hours: true,
    watchdog_enabled: true,
    watchdog_alive: true,
    orderbook_watch: {
      lot_type: 'board_lot',
      watch_count: 8,
      watch_capacity: 80,
      watch_capacity_remaining: 72,
      market_hours: true,
      fresh_bidasks: 8,
      stale_bidasks: 0,
      waiting_bidasks: 0,
      deferred_bidasks: 0,
      recent_rejections: [],
      samples: [],
    },
    subscription_healthy: true,
    execution_ready: true,
    reconnect_count: 0,
    last_reconnect_at: null,
    last_reconnect_reason: null,
    tw_time: '2026-12-21T09:15:00+08:00',
    provenance: { sourceSha: 'a'.repeat(40), schema: 'v1' },
    ...overrides,
  }
}

function assertNoSecretsLeaked(payload: unknown, extraSecrets: string[] = []): void {
  const serialized = JSON.stringify(payload)
  const forbidden = [FAKE_PROXY_TOKEN, new URL(FAKE_PROXY_URL).hostname, 'Bearer ', ...extraSecrets]
  for (const needle of forbidden) {
    assert.equal(serialized.indexOf(needle), -1, `response must never leak sensitive value`)
  }
}

test('contract: shioaji-proxy /health fields match reader and secrets remain optional for deploy', () => {
  const proxyPy = readFileSync(new URL('../../../shioaji-proxy/main.py', import.meta.url), 'utf8')
  for (const field of ['"connected":', '"quote_session_up":', '"process_poisoned":', '"simtrade_active_symbols":', '"orderbook_watch":', '"execution_ready":', '"stop_breach_webhook":']) {
    assert.ok(proxyPy.includes(field), `shioaji-proxy/main.py missing ${field}`)
  }
  assert.ok(proxyPy.includes('PROXY_HEALTH_READ_TOKEN'), 'shioaji-proxy/main.py must declare PROXY_HEALTH_READ_TOKEN')
  assert.ok(!proxyPy.includes('os.environ.get("STOP_BREACH_WEBHOOK_TOKEN", SERVICE_TOKEN)'), 'STOP_BREACH_WEBHOOK_TOKEN must not default to SERVICE_TOKEN')
  const toml = readFileSync(new URL('../../wrangler.monitoring.toml', import.meta.url), 'utf8')
  assert.match(toml, /SHIOAJI_PROXY_URL/)
  assert.match(toml, /SHIOAJI_PROXY_HEALTH_TOKEN/)
  assert.ok(!toml.includes('SHIOAJI_PROXY_SERVICE_TOKEN'), 'monitoring Worker must not hold write-capable SHIOAJI_PROXY_SERVICE_TOKEN')
  const deployScript = readFileSync(new URL('../../../scripts/deploy_monitoring_worker_with_provenance.mjs', import.meta.url), 'utf8')
  const required = /const REQUIRED_SECRETS = \[([^\]]+)\]/.exec(deployScript)?.[1] ?? ''
  assert.ok(!required.includes('SHIOAJI_PROXY_URL'), 'SHIOAJI_PROXY_URL must stay optional in deploy script')
  assert.ok(!required.includes('SHIOAJI_PROXY_HEALTH_TOKEN'), 'SHIOAJI_PROXY_HEALTH_TOKEN must stay optional in deploy script')
  assert.deepEqual(Object.keys(TRADING_CHANNEL_ROUTES), ['/v1/trading/channel-health'])
  assert.equal(TRADING_CHANNEL_ROUTES['/v1/trading/channel-health'].ttl, STATE_TTL_S)
})

test('normalizeProxyHealthUrl rejects non-HTTPS, credentials, query and fragments', () => {
  assert.equal(normalizeProxyHealthUrl('https://proxy.example.test/'), 'https://proxy.example.test/health')
  assert.equal(normalizeProxyHealthUrl('https://proxy.example.test/sub///'), 'https://proxy.example.test/sub/health')
  assert.equal(normalizeProxyHealthUrl('http://proxy.example.test'), null)
  assert.equal(normalizeProxyHealthUrl('https://user:pass@proxy.example.test'), null)
  assert.equal(normalizeProxyHealthUrl('https://proxy.example.test?a=1'), null)
  assert.equal(normalizeProxyHealthUrl('https://proxy.example.test#frag'), null)
  assert.equal(normalizeProxyHealthUrl('not a url'), null)
})

test('healthy proxy /health during market hours returns healthy with 5 tiles and no cert expiry field', async () => {
  const calls: Array<{ url: string; auth: string | undefined; hasSignal: boolean }> = []
  const report = await tradingChannelHealthReport(
    makeEnv({ SHIOAJI_PROXY_URL: `${FAKE_PROXY_URL}/` }),
    MARKET_OPEN_MS,
    {
      fetch: (async (input: RequestInfo | URL, init?: RequestInit) => {
        const headers = init?.headers as Record<string, string>
        calls.push({ url: String(input), auth: headers?.authorization, hasSignal: Boolean(init?.signal) })
        return Response.json(healthyProxyBody())
      }) as typeof fetch,
    },
  )

  assert.equal(calls.length, 1)
  assert.equal(calls[0].url, `${FAKE_PROXY_URL}/health`)
  assert.equal(calls[0].auth, `Bearer ${FAKE_PROXY_TOKEN}`)
  assert.equal(calls[0].hasSignal, true)

  assert.equal(report.status, 'healthy')
  assert.equal(report.reason_code, null)
  assert.equal(report.configured, true)
  assert.equal(report.probed, true)
  assert.equal(report.connected, true)
  assert.equal(report.quote_session.up, true)
  assert.equal(report.poisoned.active, false)
  assert.equal(report.simtrade.active, false)
  assert.equal(report.orderbook.fresh_bidasks, 8)
  assert.equal(report.execution_ready, true)
  assert.equal(report.rows.length, 5)
  assert.deepEqual(
    report.rows.map((r) => [r.id, r.tone, r.value]),
    [
      ['connection', 'ok', '已連線'],
      ['quote_session', 'ok', '正常'],
      ['poisoned', 'ok', '正常'],
      ['simtrade', 'ok', '無試撮'],
      ['orderbook', 'ok', '新鮮 8／8'],
    ],
  )
  assert.ok(!('cert_expiry' in report) && !('certificate_expiry' in report), 'Card #809 explicitly omits cert expiry')
  assertNoSecretsLeaked(report)
})

test('poisoned=true marks channel unhealthy and sanitizes poison reason without leaking secrets', async () => {
  const leakedReason = `broker_query_timeout:place_order Bearer ${FAKE_PROXY_TOKEN}`
  const report = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    {
      fetch: (async () => Response.json(healthyProxyBody({
        status: 'poisoned',
        ok: false,
        process_poisoned: true,
        process_poison_reason: leakedReason,
        process_poisoned_at: '2026-12-21T01:12:00Z',
        execution_ready: false,
      }))) as typeof fetch,
    },
  )

  assert.equal(report.status, 'unhealthy')
  assert.equal(report.reason_code, 'process_poisoned')
  assert.equal(report.poisoned.active, true)
  assert.equal(report.poisoned.reason_brief, '券商查詢逾時')
  const poisonedTile = report.rows.find((r) => r.id === 'poisoned')!
  assert.equal(poisonedTile.tone, 'bad')
  assert.equal(poisonedTile.value, '已毒化')
  assert.match(poisonedTile.tip_note, /券商查詢逾時/)
  assert.equal(sanitizeProxyReason(`secret https://internal.example token=${FAKE_PROXY_TOKEN}`), '行程已毒化（細節見 proxy log）')
  assertNoSecretsLeaked(report)
})

test('quote_session_up=false while connected=true reports degraded and reconnecting tile', async () => {
  const report = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    {
      fetch: (async () => Response.json(healthyProxyBody({
        status: 'reconnecting',
        ok: false,
        connected: true,
        quote_session_up: false,
        quote_session_event_code: 12,
        execution_ready: false,
      }))) as typeof fetch,
    },
  )

  assert.equal(report.status, 'degraded')
  assert.equal(report.reason_code, 'quote_session_down')
  const quoteTile = report.rows.find((r) => r.id === 'quote_session')!
  assert.equal(quoteTile.tone, 'warn')
  assert.equal(quoteTile.value, '重連中')
  assertNoSecretsLeaked(report)
})

test('disconnected broker marks channel unhealthy with bad connection and quote tiles', async () => {
  const report = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    {
      fetch: (async () => Response.json(healthyProxyBody({
        status: 'disconnected',
        ok: false,
        connected: false,
        quote_session_up: false,
        execution_ready: false,
      }))) as typeof fetch,
    },
  )

  assert.equal(report.status, 'unhealthy')
  assert.equal(report.reason_code, 'disconnected')
  assert.equal(report.rows.find((r) => r.id === 'connection')!.tone, 'bad')
  assert.equal(report.rows.find((r) => r.id === 'connection')!.value, '已斷線')
  assert.equal(report.rows.find((r) => r.id === 'quote_session')!.tone, 'bad')
  assert.equal(report.rows.find((r) => r.id === 'quote_session')!.value, '中斷')
  assertNoSecretsLeaked(report)
})

test('simtrade active symbols highlight simtrade tile as warn with exclusion counts in tooltip', async () => {
  const report = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    {
      fetch: (async () => Response.json(healthyProxyBody({
        simtrade_active_symbols: 3,
        simtrade_bidask_symbols: 5,
        simtrade_bidasks_excluded_total: { board_lot: 12, odd_lot: 4 },
      }))) as typeof fetch,
    },
  )

  assert.equal(report.status, 'healthy')
  assert.equal(report.simtrade.active, true)
  assert.equal(report.simtrade.active_symbols, 3)
  assert.equal(report.simtrade.excluded_board_lot, 12)
  assert.equal(report.simtrade.excluded_odd_lot, 4)
  const simTile = report.rows.find((r) => r.id === 'simtrade')!
  assert.equal(simTile.tone, 'warn')
  assert.equal(simTile.value, '試撮 3 檔')
  assert.match(simTile.tip_meta, /整股 12 筆｜零股 4 筆/)
  assertNoSecretsLeaked(report)
})

test('stale orderbook during market hours degrades overall status and highlights orderbook tile', async () => {
  const report = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    {
      fetch: (async () => Response.json(healthyProxyBody({
        orderbook_watch: {
          lot_type: 'board_lot',
          watch_count: 8,
          watch_capacity: 80,
          market_hours: true,
          fresh_bidasks: 6,
          stale_bidasks: 2,
          waiting_bidasks: 0,
          deferred_bidasks: 0,
        },
      }))) as typeof fetch,
    },
  )

  assert.equal(report.status, 'degraded')
  assert.equal(report.reason_code, 'orderbook_stale')
  const obTile = report.rows.find((r) => r.id === 'orderbook')!
  assert.equal(obTile.tone, 'warn')
  assert.equal(obTile.value, '過期 2／8')
})

test('unconfigured URL or token returns structured unconfigured status without calling fetch', async () => {
  let called = 0
  const noFetch = (async () => { called += 1; throw new Error('must not fetch') }) as typeof fetch

  const missingBoth = await tradingChannelHealthReport(
    makeEnv({ SHIOAJI_PROXY_URL: undefined, SHIOAJI_PROXY_HEALTH_TOKEN: undefined }),
    MARKET_OPEN_MS,
    { fetch: noFetch },
  )
  assert.equal(called, 0)
  assert.equal(missingBoth.status, 'unconfigured')
  assert.deepEqual(missingBoth.missing, ['SHIOAJI_PROXY_URL', 'SHIOAJI_PROXY_HEALTH_TOKEN'])
  assert.ok(missingBoth.rows.every((r) => r.tone === 'idle' && r.value === '未設定'))

  const missingToken = await tradingChannelHealthReport(
    makeEnv({ SHIOAJI_PROXY_HEALTH_TOKEN: '' }),
    MARKET_OPEN_MS,
    { fetch: noFetch },
  )
  assert.equal(called, 0)
  assert.equal(missingToken.status, 'unconfigured')
  assert.deepEqual(missingToken.missing, ['SHIOAJI_PROXY_HEALTH_TOKEN'])

  // Legacy write-capable SHIOAJI_PROXY_SERVICE_TOKEN alone must NOT be accepted or leaked.
  const legacyOnlyEnv = {
    ...makeEnv({ SHIOAJI_PROXY_HEALTH_TOKEN: undefined }),
    SHIOAJI_PROXY_SERVICE_TOKEN: 'legacy-write-token-must-be-ignored-12345',
  } as MonitoringEnv
  const legacyOnly = await tradingChannelHealthReport(legacyOnlyEnv, MARKET_OPEN_MS, { fetch: noFetch })
  assert.equal(called, 0)
  assert.equal(legacyOnly.status, 'unconfigured')
  assert.deepEqual(legacyOnly.missing, ['SHIOAJI_PROXY_HEALTH_TOKEN'])
  assertNoSecretsLeaked(legacyOnly, ['legacy-write-token-must-be-ignored-12345'])

  const badUrl = 'http://plain-http-secret.invalid:8080/secret-path'
  const invalidUrl = await tradingChannelHealthReport(
    makeEnv({ SHIOAJI_PROXY_URL: badUrl }),
    MARKET_OPEN_MS,
    { fetch: noFetch },
  )
  assert.equal(called, 0)
  assert.equal(invalidUrl.status, 'unconfigured')
  assert.equal(invalidUrl.reason_code, 'invalid_proxy_url')
  assertNoSecretsLeaked(invalidUrl, ['plain-http-secret.invalid', 'secret-path'])
})

test('off-hours and holidays return market_closed without waking proxy unless forceProbe=true', async () => {
  let calls = 0
  const spyFetch = (async () => { calls += 1; return Response.json(healthyProxyBody()) }) as typeof fetch

  const evening = await tradingChannelHealthReport(makeEnv(), EVENING_MS, { fetch: spyFetch })
  assert.equal(calls, 0)
  assert.equal(evening.status, 'market_closed')
  assert.equal(evening.probed, false)
  assert.equal(evening.market_window.open, false)
  assert.equal(evening.market_window.reason, 'closed_phase')
  assert.ok(evening.rows.every((r) => r.tone === 'idle' && r.value === '非盤中'))

  const weekend = await tradingChannelHealthReport(makeEnv(), WEEKEND_MS, { fetch: spyFetch })
  assert.equal(calls, 0)
  assert.equal(weekend.status, 'market_closed')
  assert.equal(weekend.market_window.reason, 'closed_day')

  const holiday = await tradingChannelHealthReport(
    makeEnv({}, { 'holiday:2026-12-21': '1' }),
    MARKET_OPEN_MS,
    { fetch: spyFetch },
  )
  assert.equal(calls, 0)
  assert.equal(holiday.status, 'market_closed')
  assert.equal(holiday.market_window.reason, 'closed_day')

  const forced = await tradingChannelHealthReport(makeEnv(), EVENING_MS, { fetch: spyFetch }, { forceProbe: true })
  assert.equal(calls, 1)
  assert.equal(forced.status, 'healthy')
  assert.equal(forced.probed, true)
  assert.equal(forced.market_window.open, false)
})

test('auth errors (HTTP 401 and stripped HTTP 200 payload) report auth_error without leaking secrets', async () => {
  const http401 = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    { fetch: (async () => new Response('Unauthorized', { status: 401 })) as typeof fetch },
  )
  assert.equal(http401.status, 'auth_error')
  assert.equal(http401.reason_code, 'http_401')
  assert.ok(http401.rows.every((r) => r.tone === 'warn' && r.value === '驗證失敗'))
  assertNoSecretsLeaked(http401)

  // shioaji-proxy /health returns HTTP 200 with only {status, service, ok} when Bearer token mismatches.
  const stripped200 = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    { fetch: (async () => Response.json({ status: 'ok', service: 'shioaji-proxy', ok: true })) as typeof fetch },
  )
  assert.equal(stripped200.status, 'auth_error')
  assert.equal(stripped200.reason_code, 'token_rejected')
  assert.equal(stripped200.proxy_status, 'ok')
  assert.ok(stripped200.rows.every((r) => r.tone === 'warn' && r.value === '驗證失敗'))
  assertNoSecretsLeaked(stripped200)
})

test('proxy 503, timeout, network error and malformed JSON degrade cleanly without leaking secrets', async () => {
  const http503 = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    { fetch: (async () => new Response('Service Unavailable', { status: 503 })) as typeof fetch },
  )
  assert.equal(http503.status, 'unreachable')
  assert.equal(http503.reason_code, 'http_503')
  assert.ok(http503.rows.every((r) => r.tone === 'bad' && r.value === 'HTTP 503'))
  assertNoSecretsLeaked(http503)

  const timedOut = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    {
      fetch: (async () => {
        const err = new Error(`aborted fetching ${FAKE_PROXY_URL} with Bearer ${FAKE_PROXY_TOKEN}`)
        err.name = 'TimeoutError'
        throw err
      }) as typeof fetch,
    },
  )
  assert.equal(timedOut.status, 'unreachable')
  assert.equal(timedOut.reason_code, 'timeout')
  assert.ok(timedOut.rows.every((r) => r.tone === 'bad' && r.value === '逾時'))
  assertNoSecretsLeaked(timedOut)

  const netErr = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    {
      fetch: (async () => {
        throw new Error(`DNS failed for ${FAKE_PROXY_URL} token=${FAKE_PROXY_TOKEN}`)
      }) as typeof fetch,
    },
  )
  assert.equal(netErr.status, 'unreachable')
  assert.equal(netErr.reason_code, 'network_error')
  assertNoSecretsLeaked(netErr)

  const badJson = await tradingChannelHealthReport(
    makeEnv(),
    MARKET_OPEN_MS,
    { fetch: (async () => new Response('<html>502</html>', { status: 200 })) as typeof fetch },
  )
  assert.equal(badJson.status, 'unreachable')
  assert.equal(badJson.reason_code, 'invalid_json')
  assertNoSecretsLeaked(badJson)
})

test('createMonitoringHandler wires /v1/trading/channel-health with auth, caching, probe validation and 0 D1 reads', async () => {
  const keys = await accessKeys()
  const store = new Map<string, Response>()
  const cacheKeyOf = (req: RequestInfo | URL) => (req instanceof Request ? req.url : String(req))
  const cache: Pick<Cache, 'match' | 'put'> = {
    match: async (req) => store.get(cacheKeyOf(req))?.clone(),
    put: async (req, res) => { store.set(cacheKeyOf(req), res) },
  }
  let proxyCalls = 0
  const fetcher: typeof fetch = async (input, init) => {
    const parsed = new URL(String(input))
    if (parsed.origin === FAKE_PROXY_URL && parsed.pathname === '/health') {
      proxyCalls += 1
      return Response.json(healthyProxyBody())
    }
    return keys.fetcher(input, init)
  }
  const handler = createMonitoringHandler({ now: () => MARKET_OPEN_MS, fetch: fetcher, cache })
  const env = makeEnv({
    ACCESS_TEAM_DOMAIN: TEST_TEAM,
    ACCESS_AUD: TEST_AUD,
    MONITORING_READ_TOKEN: TEST_TOKEN,
  })
  const headers = await accessHeaders(keys, MARKET_OPEN_MS)

  // Fail-closed without auth.
  const unauth = await handler(new Request('https://monitoring.test/v1/trading/channel-health'), env)
  assert.equal(unauth.status, 403)

  // Invalid probe param -> 400.
  const badParam = await handler(new Request('https://monitoring.test/v1/trading/channel-health?probe=maybe', { headers }), env)
  assert.equal(badParam.status, 400)

  // First call -> MISS, second call -> HIT.
  const first = await handler(new Request('https://monitoring.test/v1/trading/channel-health', { headers }), env)
  assert.equal(first.status, 200)
  assert.equal(first.headers.get('x-monitoring-cache'), 'MISS')
  assert.equal(first.headers.get('cache-control'), 'private, no-store')
  const body = await first.json() as Record<string, unknown>
  assert.equal(body.status, 'healthy')
  assert.equal(body.rows_read, 0)
  assert.equal(body.queries, 0)
  assert.equal(body.cache_ttl_s, STATE_TTL_S)
  assertNoSecretsLeaked(body)

  const second = await handler(new Request('https://monitoring.test/v1/trading/channel-health', { headers }), env)
  assert.equal(second.status, 200)
  assert.equal(second.headers.get('x-monitoring-cache'), 'HIT')
  assert.equal(proxyCalls, 1)
})
