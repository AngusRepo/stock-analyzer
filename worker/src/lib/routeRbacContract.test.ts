import assert from 'node:assert/strict'
import { test } from 'node:test'
import { app } from '../index'
import { signJWT } from './auth'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import { STOCK_PRICES_MAX_DAYS } from '../routes/stocks'

// Card #654 PR-A (SA §6 P2): Exhaustive route RBAC contract over live Hono `app.routes`.
// Every non-middleware route registered on `app` MUST belong to exactly one of:
//   - ANONYMOUS_ROUTES (public `/` + `/api/health` & `/api/health/*` + OAuth entry)
//   - USER_ROUTES (approved `role='user'` whitelist on `/`)
//   - ADMIN_OR_SERVICE_ROUTES (everything else, plus `/api/admin/*` and `/api/internal/*`)
// Any newly registered route that is not classified here fails CI immediately.

const ANONYMOUS_ROUTES = new Set<string>([
  'GET /api/health',
  'GET /api/auth/google',
  'GET /api/auth/callback',
  'POST /api/auth/exchange',
  'POST /api/auth/logout',
  'GET /api/market/indices',
  'GET /api/market/news',
  'GET /api/market/risk',
  'GET /api/stocks/search',
  'GET /api/stocks/:id/prices',
])

const USER_ROUTES = new Set<string>([
  'GET /api/auth/me',
  'GET /api/stocks/:id/financials',
  'GET /api/stocks/:id/card-chip-context',
  'GET /api/recommendations/daily', // view=card only for role='user'; view=pipeline/full => 403
  'GET /api/recommendations/factor-flow-map',
])

const EXPLICIT_ADMIN_OR_SERVICE_ROUTES = new Set<string>([
  // Auth admin
  'GET /api/auth/admin/users',
  'POST /api/auth/admin/approve',
  'POST /api/auth/admin/users/:userId/status',
  'POST /api/auth/admin/users/:userId/role',
  // Stocks admin
  'GET /api/stocks/daily-bars',
  'POST /api/stocks',
  'DELETE /api/stocks/:id',
  'POST /api/stocks/:id/refresh',
  // Market admin
  'GET /api/market/risk/runtime',
  'GET /api/market/risk/history',
  'GET /api/market/ex-dividend',
  'GET /api/market/attention-stocks',
  // Retired LLM (410 behind admin)
  'POST /api/llm/technical-analysis',
  'POST /api/llm/trading-advice',
  'POST /api/llm/analyst-summary',
  'POST /api/llm/ask',
  // Watchlist / Alerts / Notifications / Chat (non-home routes)
  'GET /api/watchlist',
  'GET /api/watchlist/:stockId',
  'PUT /api/watchlist/:stockId',
  'POST /api/watchlist/:stockId',
  'DELETE /api/watchlist/:stockId',
  'GET /api/alerts',
  'POST /api/alerts',
  'DELETE /api/alerts/:id',
  'GET /api/notifications',
  'GET /api/notifications/count',
  'POST /api/notifications/read-all',
  'GET /api/chat/sessions',
  'GET /api/chat/sessions/:id/messages',
  'POST /api/chat/sessions',
  'POST /api/chat/sessions/:id/messages',
  'DELETE /api/chat/sessions/:id',
  // News write / ML / System / Non-home recommendations / Schedule
  'POST /api/news/:stockId/crawl',
  'POST /api/ml/predict/:stockId',
  'GET /api/ml/predict/:stockId',
  'GET /api/ml/system-logs',
  'GET /api/ml/trade-performance/:stockId',
  'GET /api/ml/trade-performance/global',
  'GET /api/ml/trade-history/:stockId',
  'GET /api/ml/accuracy/:stockId',
  'GET /api/ml/accuracy/global',
  'GET /api/system/status',
  'GET /api/recommendations/history',
  'GET /api/recommendations/sector-flow',
  'GET /api/recommendations/sector-trend',
  'GET /api/recommendations/sector-flow-stocks',
  'GET /api/cron/schedule',
  // AdminRead non-/api/admin aliases
  'GET /api/scheduler/status',
  'GET /api/datasets/snapshots',
  'GET /api/datasets/snapshots/:id/manifest',
  'GET /api/datasets/snapshots/:id/preview',
  // Dashboard / Backtest / Observability / Model Pool
  'GET /api/dashboard/v4/nav/comparisons',
  'GET /api/dashboard/v4/strategy-ab/recommendations',
  'GET /api/dashboard/v4/nav/comparisons/:pairId',
  'GET /api/dashboard/v4/stocks/:id/chart',
  'GET /api/dashboard/v4/data-runtime/status',
  'GET /api/dashboard/v4/expected-return/status',
  'GET /api/dashboard/v4/pipeline/maturity',
  'GET /api/dashboard/v4/pipeline/ev-calibration',
  'GET /api/backtest/latest',
  'GET /api/backtest/monte-carlo',
  'GET /api/backtest/pbo',
  'GET /api/observability/decisions',
  'GET /api/observability/model-health',
  'GET /api/model-pool/status',
  'GET /api/model-pool/workbench',
  'GET /api/model-pool/lineage',
  'GET /api/model-pool/artifact_registry',
  'GET /api/model-pool/artifact_registry/selection',
  'GET /api/model-pool/artifact_registry/promotion_queue',
  'POST /api/model-pool/artifact_registry/promotion_controller',
  'GET /api/model-pool/overview',
  'GET /api/model-pool/artifact_registry/champion_pointers',
  // Paper trading (owner/service)
  'GET /api/paper/account',
  'GET /api/paper/positions',
  'GET /api/paper/pnl',
  'GET /api/paper/rotation-audit',
  'GET /api/paper/orders',
  'GET /api/paper/realized',
  'GET /api/paper/journal',
  'GET /api/paper/quadrant-filter',
  'GET /api/paper/display-quotes',
  'GET /api/paper/pending-buys',
  'GET /api/paper/execution-events',
  'GET /api/paper/bar-health',
  'GET /api/paper/drawdown-check',
  'GET /api/paper/portfolio-risk',
  'GET /api/paper/gate-calibration',
  'POST /api/paper/buy',
  'POST /api/paper/sell',
  'POST /api/paper/snapshot',
  'POST /api/paper/reset',
])

const RETIRED_ROUTES: Array<[string, string]> = [
  ['GET', '/api/stocks'],
  ['GET', '/api/stocks/1'],
  ['GET', '/api/stocks/1/indicators'],
  ['GET', '/api/stocks/1/monthly-revenue'],
  ['GET', '/api/stocks/1/chips'],
  ['GET', '/api/stocks/1/news'],
  ['GET', '/api/stocks/1/predictions'],
  ['GET', '/api/stocks/1/factors'],
  ['GET', '/api/stocks/1/risk'],
  ['GET', '/api/stocks/1/valuations'],
  ['GET', '/api/stocks/1/margin'],
  ['GET', '/api/stocks/1/ai-summary'],
  ['GET', '/api/news/1/sentiment'],
  ['GET', '/api/news/1/trend'],
  ['GET', '/api/news/1/keywords'],
]

function classifyRoute(method: string, path: string): 'anonymous' | 'user' | 'admin_or_service' | null {
  const key = `${method} ${path}`
  // SA §3: preserve /api/health and /api/health/* as public read-only (e.g. #611 /api/health/controller-source).
  if (method === 'GET' && (path === '/api/health' || path.startsWith('/api/health/'))) return 'anonymous'
  if (ANONYMOUS_ROUTES.has(key)) return 'anonymous'
  if (USER_ROUTES.has(key)) return 'user'
  if (EXPLICIT_ADMIN_OR_SERVICE_ROUTES.has(key)) return 'admin_or_service'
  if (path.startsWith('/api/admin/') || path.startsWith('/api/internal/')) return 'admin_or_service'
  return null
}

function makeStubEnv() {
  const seenSql: Array<{ sql: string; binds: unknown[] }> = []
  const db = {
    prepare(sql: string) {
      let binds: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          binds = values
          return stmt
        },
        async first() {
          seenSql.push({ sql, binds })
          if (/FROM users WHERE id\s*=/i.test(sql)) {
            return {
              id: Number(binds[0] ?? 1),
              email: Number(binds[0]) === 1 ? 'wei@example.com' : 'user@example.com',
              name: Number(binds[0]) === 1 ? 'Wei' : 'Normal User',
              avatar: null,
              role: Number(binds[0]) === 1 ? 'admin' : 'user',
              approval_status: 'approved',
              created_at: '2026-01-01T00:00:00.000Z',
            }
          }
          if (/FROM stocks WHERE id\s*=/i.test(sql)) {
            return { id: 1, symbol: '2330', name: 'TSMC', market: 'TWSE', sector: '半導體' }
          }
          if (sql.includes('COUNT(*) as cnt')) return { cnt: 0 }
          return null
        },
        async all() {
          seenSql.push({ sql, binds })
          return { results: [] }
        },
        async run() {
          seenSql.push({ sql, binds })
          return { success: true, meta: { changes: 0 } }
        },
      }
      return stmt
    },
    async batch() {
      return []
    },
  } as unknown as D1Database

  const stubTradingConfig = {
    ...DEFAULT_TRADING_CONFIG,
    exit: {
      ...DEFAULT_TRADING_CONFIG.exit,
      swingHardStopPct: -0.07,
      swingMaxHoldSessions: 10,
    },
  }
  const kvStore = new Map<string, string>([
    ['trading:config', JSON.stringify(stubTradingConfig)],
  ])
  const kv = {
    async get(key: string, type?: string) {
      const value = kvStore.get(key)
      if (value == null) return null
      return type === 'json' ? JSON.parse(value) : value
    },
    async put(key: string, value: string) {
      kvStore.set(key, value)
    },
    async delete(key: string) {
      kvStore.delete(key)
    },
  } as unknown as KVNamespace

  const env = {
    DB: db,
    CORE_DB: db,
    MARKET_DB: db,
    LEARNING_DB: db,
    OPS_DB: db,
    EXECUTION_DB: db,
    PAPER_DB: db,
    RESEARCH_DB: db,
    KV: kv,
    JWT_SECRET: 'test-rbac-jwt-secret-key',
    STOCKVISION_AUTH_TOKEN: 'test-rbac-service-token',
    ADMIN_EMAIL: 'wei@example.com',
    ENVIRONMENT: 'production',
    MULTI_D1_ACTIVE_DOMAINS: '',
  } as any

  return { env, seenSql, kvStore }
}

async function issueTokens(secret: string) {
  const exp = Math.floor(Date.now() / 1000) + 3600
  const userJwt = await signJWT({ sub: '2', email: 'user@example.com', name: 'Normal User', role: 'user', exp }, secret)
  const adminJwt = await signJWT({ sub: '1', email: 'wei@example.com', name: 'Wei', role: 'admin', exp }, secret)
  return { userJwt, adminJwt }
}

test('P2 manifest: every route on Hono app.routes is explicitly classified and zero retired routes remain', () => {
  const registered = new Set<string>()
  const unclassified: string[] = []
  for (const route of app.routes) {
    if (route.method === 'ALL') continue
    const key = `${route.method} ${route.path}`
    if (registered.has(key)) continue
    registered.add(key)
    if (classifyRoute(route.method, route.path) === null) unclassified.push(key)
  }
  assert.deepEqual(unclassified, [], `Unclassified routes on app.routes: ${unclassified.join(', ')}`)

  // Every explicit manifest entry must correspond to a live registered route (no stale allowlist drift).
  for (const set of [ANONYMOUS_ROUTES, USER_ROUTES, EXPLICIT_ADMIN_OR_SERVICE_ROUTES]) {
    for (const key of set) {
      assert.ok(registered.has(key), `Stale route in RBAC manifest (not registered on app): ${key}`)
    }
  }
})

test('P2 retired routes: all 15 zero-caller dead routes return 404', async () => {
  const { env } = makeStubEnv()
  for (const [method, path] of RETIRED_ROUTES) {
    const res = await app.request(path, { method }, env)
    assert.equal(res.status, 404, `Retired route ${method} ${path} must return 404, got ${res.status}`)
  }
})

test('P2 anonymous: /api/health and anonymous whitelist pass; all non-anonymous routes return 401', async () => {
  const { env } = makeStubEnv()
  assert.equal((await app.request('/api/health', {}, env)).status, 200)
  assert.equal((await app.request('/api/stocks/search?q=2330', {}, env)).status, 200)
  assert.equal((await app.request('/api/stocks/1/prices?days=30', {}, env)).status, 200)

  const protectedSamples: Array<[string, string]> = [
    ['GET', '/api/auth/me'],
    ['GET', '/api/stocks/1/financials'],
    ['GET', '/api/stocks/1/card-chip-context'],
    ['GET', '/api/stocks/daily-bars?symbols=2330'],
    ['POST', '/api/stocks'],
    ['DELETE', '/api/stocks/1'],
    ['POST', '/api/stocks/1/refresh'],
    ['GET', '/api/market/risk/runtime'],
    ['GET', '/api/market/risk/history'],
    ['GET', '/api/market/ex-dividend'],
    ['GET', '/api/market/attention-stocks'],
    ['POST', '/api/llm/ask'],
    ['GET', '/api/watchlist'],
    ['GET', '/api/alerts'],
    ['POST', '/api/news/1/crawl'],
    ['POST', '/api/ml/predict/1'],
    ['GET', '/api/ml/predict/1'],
    ['GET', '/api/ml/system-logs'],
    ['GET', '/api/ml/accuracy/global'],
    ['GET', '/api/notifications'],
    ['GET', '/api/system/status'],
    ['GET', '/api/recommendations/daily'],
    ['GET', '/api/recommendations/factor-flow-map'],
    ['GET', '/api/recommendations/history'],
    ['GET', '/api/recommendations/sector-flow'],
    ['GET', '/api/recommendations/sector-trend'],
    ['GET', '/api/recommendations/sector-flow-stocks'],
    ['GET', '/api/chat/sessions'],
    ['POST', '/api/chat/sessions'],
    ['GET', '/api/cron/schedule'],
    ['GET', '/api/scheduler/status'],
    ['GET', '/api/datasets/snapshots'],
    ['GET', '/api/dashboard/v4/nav/comparisons'],
    ['GET', '/api/dashboard/v4/stocks/1/chart'],
    ['GET', '/api/dashboard/v4/data-runtime/status'],
    ['GET', '/api/dashboard/v4/expected-return/status'],
    ['GET', '/api/dashboard/v4/pipeline/maturity'],
    ['GET', '/api/dashboard/v4/pipeline/ev-calibration'],
    ['GET', '/api/backtest/latest'],
    ['GET', '/api/backtest/monte-carlo'],
    ['GET', '/api/backtest/pbo'],
    ['GET', '/api/observability/decisions'],
    ['GET', '/api/observability/model-health'],
    ['GET', '/api/model-pool/status'],
    ['GET', '/api/model-pool/workbench'],
    ['GET', '/api/model-pool/lineage'],
    ['GET', '/api/model-pool/overview'],
    ['GET', '/api/model-pool/artifact_registry'],
    ['GET', '/api/model-pool/artifact_registry/selection'],
    ['GET', '/api/model-pool/artifact_registry/promotion_queue'],
    ['GET', '/api/model-pool/artifact_registry/champion_pointers'],
    ['POST', '/api/model-pool/artifact_registry/promotion_controller'],
    ['GET', '/api/paper/account'],
    ['GET', '/api/admin/data-quality/status'],
    ['POST', '/api/admin/trigger/daily-snapshot'],
    ['POST', '/api/internal/evidence-artifacts/predictions-run-contract/gate'],
  ]
  for (const [method, path] of protectedSamples) {
    const res = await app.request(path, { method }, env)
    assert.equal(res.status, 401, `Anonymous ${method} ${path} must return 401, got ${res.status}`)
  }
})

test('P2 role=user JWT: passes only home whitelist (daily view=card), returns 403 on view=pipeline and all admin routes', async () => {
  const { env } = makeStubEnv()
  const { userJwt } = await issueTokens(env.JWT_SECRET)
  const headers = { Authorization: `Bearer ${userJwt}` }

  // User whitelist passes auth (not 401/403).
  assert.equal((await app.request('/api/auth/me', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/stocks/1/card-chip-context', { headers }, env)).status, 200)
  const finRes = await app.request('/api/stocks/1/financials', { headers }, env)
  assert.ok(finRes.status !== 401 && finRes.status !== 403, `financials must allow user JWT, got ${finRes.status}`)
  const dailyDefault = await app.request('/api/recommendations/daily?date=2026-12-12', { headers }, env)
  assert.equal(dailyDefault.status, 200, 'daily default view=card must return 200 for role=user')
  const dailyCard = await app.request('/api/recommendations/daily?date=2026-12-12&view=card', { headers }, env)
  assert.equal(dailyCard.status, 200, 'daily view=card must return 200 for role=user')
  const factorFlow = await app.request('/api/recommendations/factor-flow-map?date=2026-12-12', { headers }, env)
  assert.ok(factorFlow.status !== 401 && factorFlow.status !== 403, `factor-flow-map must allow user JWT, got ${factorFlow.status}`)

  // Non-card views on /api/recommendations/daily MUST return 403 for role=user.
  assert.equal((await app.request('/api/recommendations/daily?date=2026-12-12&view=pipeline', { headers }, env)).status, 403)
  assert.equal((await app.request('/api/recommendations/daily?date=2026-12-12&view=full', { headers }, env)).status, 403)

  // Every admin-only route MUST return 403 for role=user.
  const adminOnlyForUser: Array<[string, string]> = [
    ['POST', '/api/model-pool/artifact_registry/promotion_controller'],
    ['GET', '/api/model-pool/status'],
    ['GET', '/api/model-pool/workbench'],
    ['GET', '/api/model-pool/lineage'],
    ['GET', '/api/model-pool/overview'],
    ['GET', '/api/model-pool/artifact_registry'],
    ['GET', '/api/model-pool/artifact_registry/selection'],
    ['GET', '/api/model-pool/artifact_registry/promotion_queue'],
    ['GET', '/api/model-pool/artifact_registry/champion_pointers'],
    ['GET', '/api/dashboard/v4/nav/comparisons'],
    ['GET', '/api/dashboard/v4/strategy-ab/recommendations'],
    ['GET', '/api/dashboard/v4/stocks/1/chart'],
    ['GET', '/api/dashboard/v4/data-runtime/status'],
    ['GET', '/api/dashboard/v4/expected-return/status'],
    ['GET', '/api/dashboard/v4/pipeline/maturity'],
    ['GET', '/api/dashboard/v4/pipeline/ev-calibration'],
    ['GET', '/api/backtest/latest'],
    ['GET', '/api/backtest/monte-carlo'],
    ['GET', '/api/backtest/pbo'],
    ['GET', '/api/observability/decisions'],
    ['GET', '/api/observability/model-health'],
    ['GET', '/api/cron/schedule'],
    ['GET', '/api/stocks/daily-bars?symbols=2330'],
    ['POST', '/api/stocks'],
    ['DELETE', '/api/stocks/1'],
    ['POST', '/api/stocks/1/refresh'],
    ['GET', '/api/market/risk/runtime'],
    ['GET', '/api/market/risk/history'],
    ['GET', '/api/market/ex-dividend'],
    ['GET', '/api/market/attention-stocks'],
    ['POST', '/api/news/1/crawl'],
    ['POST', '/api/ml/predict/1'],
    ['GET', '/api/ml/predict/1'],
    ['GET', '/api/ml/system-logs'],
    ['GET', '/api/ml/trade-performance/global'],
    ['GET', '/api/ml/accuracy/global'],
    ['GET', '/api/chat/sessions'],
    ['POST', '/api/chat/sessions'],
    ['GET', '/api/watchlist'],
    ['GET', '/api/alerts'],
    ['GET', '/api/notifications'],
    ['GET', '/api/notifications/count'],
    ['POST', '/api/llm/ask'],
    ['GET', '/api/system/status'],
    ['GET', '/api/recommendations/history'],
    ['GET', '/api/recommendations/sector-flow'],
    ['GET', '/api/recommendations/sector-trend'],
    ['GET', '/api/recommendations/sector-flow-stocks'],
    ['GET', '/api/scheduler/status'],
    ['GET', '/api/datasets/snapshots'],
    ['GET', '/api/admin/data-quality/status'],
    ['GET', '/api/paper/account'],
  ]
  for (const [method, path] of adminOnlyForUser) {
    const res = await app.request(path, { method, headers }, env)
    assert.equal(res.status, 403, `role=user ${method} ${path} must return 403, got ${res.status}`)
  }
})

test('P2 admin JWT (Wei) passes RBAC and retains userId context on watchlist/chat/alerts/notifications', async () => {
  const { env, seenSql } = makeStubEnv()
  const { adminJwt } = await issueTokens(env.JWT_SECRET)
  const headers = { Authorization: `Bearer ${adminJwt}` }

  assert.equal((await app.request('/api/cron/schedule', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/stocks/daily-bars?symbols=2330', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/market/ex-dividend', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/market/attention-stocks', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/market/risk/history', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/backtest/latest', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/backtest/monte-carlo', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/recommendations/daily?date=2026-12-12&view=card', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/recommendations/daily?date=2026-12-12&view=pipeline', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/recommendations/history', { headers }, env)).status, 200)

  // SA §5 #2 guard: authMiddleware + adminMiddleware must populate c.get('userId') = 1 (never undefined).
  seenSql.length = 0
  assert.equal((await app.request('/api/chat/sessions', { headers }, env)).status, 200)
  const chatQuery = seenSql.find((entry) => entry.sql.includes('FROM chat_sessions'))
  assert.equal(chatQuery?.binds[0], '1', 'chat handler must receive authenticated userId=1')

  seenSql.length = 0
  assert.equal((await app.request('/api/watchlist', { headers }, env)).status, 200)
  const watchlistQuery = seenSql.find((entry) => entry.sql.includes('FROM watchlist'))
  assert.equal(watchlistQuery?.binds[0], 1, 'watchlist handler must receive authenticated userId=1')

  seenSql.length = 0
  assert.equal((await app.request('/api/alerts', { headers }, env)).status, 200)
  const alertsQuery = seenSql.find((entry) => entry.sql.includes('FROM alert_rules'))
  assert.equal(alertsQuery?.binds[0], 1, 'alerts handler must receive authenticated userId=1')

  seenSql.length = 0
  assert.equal((await app.request('/api/notifications', { headers }, env)).status, 200)
  const notifQuery = seenSql.find((entry) => entry.sql.includes('FROM alert_notifications'))
  assert.equal(notifQuery?.binds[0], 1, 'notifications handler must receive authenticated userId=1')
})

test('P2 service token keeps working across dashboardReadRoutes, scheduleReadRoutes, stocks/daily-bars, system/status, adminReadRoutes, and internal routes', async () => {
  const { env } = makeStubEnv()
  const headers = { Authorization: `Bearer ${env.STOCKVISION_AUTH_TOKEN}` }

  assert.equal((await app.request('/api/cron/schedule', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/stocks/daily-bars?symbols=2330', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/market/ex-dividend', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/backtest/latest', { headers }, env)).status, 200)
  assert.equal((await app.request('/api/observability/decisions', { headers }, env)).status, 200)
  const systemRes = await app.request('/api/system/status', { headers }, env)
  assert.ok(systemRes.status !== 401 && systemRes.status !== 403, `system/status must allow service token, got ${systemRes.status}`)
  const promoRes = await app.request('/api/model-pool/artifact_registry/promotion_controller', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/json' },
    body: '{}',
  }, env)
  assert.ok(promoRes.status !== 401 && promoRes.status !== 403, `promotion_controller must allow service token, got ${promoRes.status}`)
  const schedRes = await app.request('/api/scheduler/status', { headers }, env)
  assert.ok(schedRes.status !== 401 && schedRes.status !== 403, `scheduler/status must allow service token, got ${schedRes.status}`)
  const gateRes = await app.request('/api/internal/evidence-artifacts/predictions-run-contract/gate', {
    method: 'POST',
    headers: { ...headers, 'Content-Type': 'application/json' },
    body: '{}',
  }, env)
  assert.equal(gateRes.status, 200)
})

test('HC-02 days cap: GET /api/stocks/:id/prices clamps days to STOCK_PRICES_MAX_DAYS (1500)', async () => {
  const { env, seenSql } = makeStubEnv()
  const beforeMs = Date.now()
  const res = await app.request('/api/stocks/1/prices?days=999999', {}, env)
  assert.equal(res.status, 200)
  const priceQuery = seenSql.find((entry) => entry.sql.includes('FROM stock_prices'))
  assert.ok(priceQuery, 'expected stock_prices query')
  const boundSince = String(priceQuery!.binds[1])
  const expectedMinSince = new Date(beforeMs - (STOCK_PRICES_MAX_DAYS + 1) * 86400000).toISOString().slice(0, 10)
  assert.ok(boundSince >= expectedMinSince, `since=${boundSince} must be clamped to <= ${STOCK_PRICES_MAX_DAYS} days (min ${expectedMinSince})`)
})
