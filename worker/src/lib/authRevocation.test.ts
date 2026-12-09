import assert from 'node:assert/strict'
import { readdirSync, readFileSync } from 'node:fs'
import { relative, resolve } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { Hono, type Context } from 'hono'
import type { Bindings, Variables } from '../types'
import {
  authMiddleware,
  requireAdminJWT,
  requireAdminOrServiceToken,
  requirePaperOwner,
  requireServiceToken,
  requireValidToken,
  revokeJWT,
  signJWT,
  verifyActiveJWT,
  verifyJWT,
} from './auth'

const TEST_SECRET = 'test-jwt-secret-only'
const OTHER_SECRET = 'wrong-jwt-secret-only'
const SERVICE_TOKEN = 'test-service-token'
const PREVIOUS_SERVICE_TOKEN = 'test-service-token-previous'
const ADMIN_EMAIL = 'admin@example.test'

class CountingFakeKV {
  store = new Map<string, string>()
  getCount = 0
  getKeys: string[] = []
  throwOnGet = false

  async get(key: string): Promise<string | null> {
    this.getCount += 1
    this.getKeys.push(key)
    if (this.throwOnGet) throw new Error('simulated_kv_outage')
    return this.store.get(key) ?? null
  }

  async put(key: string, value: string, _options?: { expirationTtl?: number }): Promise<void> {
    this.store.set(key, value)
  }

  async delete(key: string): Promise<void> {
    this.store.delete(key)
  }

  resetCounts(): void {
    this.getCount = 0
    this.getKeys = []
  }
}

function makeEnv(kv: CountingFakeKV, overrides: Record<string, unknown> = {}): Bindings {
  return {
    ENVIRONMENT: 'production',
    LOCAL_AUTH_BYPASS: '0',
    JWT_SECRET: TEST_SECRET,
    STOCKVISION_AUTH_TOKEN: SERVICE_TOKEN,
    STOCKVISION_AUTH_TOKEN_PREVIOUS: PREVIOUS_SERVICE_TOKEN,
    ADMIN_EMAIL,
    KV: kv as unknown as KVNamespace,
    ...overrides,
  } as unknown as Bindings
}

type GateName =
  | 'authMiddleware'
  | 'requireValidToken'
  | 'requireAdminOrServiceToken'
  | 'requireAdminJWT'
  | 'requirePaperOwner'

function buildGateApp(gate: GateName) {
  let handlerCalls = 0
  const app = new Hono<{ Bindings: Bindings; Variables: Variables }>()

  if (gate === 'authMiddleware') {
    app.use('/protected/*', authMiddleware)
    app.get('/protected/check', (c) => {
      handlerCalls += 1
      return c.json({ ok: true, email: c.get('userEmail') })
    })
  } else if (gate === 'requirePaperOwner') {
    app.use('/api/paper/*', async (c, next) => {
      const denied = await requirePaperOwner(c)
      if (denied) return denied
      await next()
    })
    app.get('/api/paper/account', (c) => {
      handlerCalls += 1
      return c.json({ ok: true })
    })
  } else {
    const guardMap: Record<
      'requireValidToken' | 'requireAdminOrServiceToken' | 'requireAdminJWT',
      (c: Context<{ Bindings: Bindings; Variables: Variables }>) => Promise<Response | null>
    > = {
      requireValidToken,
      requireAdminOrServiceToken,
      requireAdminJWT,
    }
    const guard = guardMap[gate]
    app.get('/protected/check', async (c) => {
      const denied = await guard(c)
      if (denied) return denied
      handlerCalls += 1
      return c.json({ ok: true })
    })
  }

  const path = gate === 'requirePaperOwner' ? '/api/paper/account' : '/protected/check'
  return {
    app,
    path,
    getHandlerCalls: () => handlerCalls,
  }
}

async function signAdminJwt(overrides: Record<string, unknown> = {}, secret = TEST_SECRET): Promise<string> {
  return signJWT(
    {
      sub: '1',
      email: ADMIN_EMAIL,
      name: 'Admin User',
      role: 'admin',
      exp: Math.floor(Date.now() / 1000) + 3600,
      ...overrides,
    },
    secret,
  )
}

async function signJwtWithoutJti(payload: Record<string, unknown>, secret: string): Promise<string> {
  const b64url = (data: ArrayBuffer | Uint8Array): string =>
    btoa(String.fromCharCode(...new Uint8Array(data)))
      .replace(/\+/g, '-')
      .replace(/\//g, '_')
      .replace(/=/g, '')
  const header = b64url(new TextEncoder().encode(JSON.stringify({ alg: 'HS256', typ: 'JWT' })))
  const body = b64url(new TextEncoder().encode(JSON.stringify({ ...payload, iat: Math.floor(Date.now() / 1000) })))
  const key = await crypto.subtle.importKey(
    'raw',
    new TextEncoder().encode(secret),
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign'],
  )
  const sig = await crypto.subtle.sign('HMAC', key, new TextEncoder().encode(`${header}.${body}`))
  return `${header}.${body}.${b64url(sig)}`
}

const ALL_GATES: readonly GateName[] = [
  'authMiddleware',
  'requireValidToken',
  'requireAdminOrServiceToken',
  'requireAdminJWT',
  'requirePaperOwner',
]

// ─── 5 gates × 4 token types = 20 matrix cases ──────────────────────────────

for (const gate of ALL_GATES) {
  test(`matrix [${gate}] active admin JWT -> 200, KV get = 1`, async () => {
    const kv = new CountingFakeKV()
    const token = await signAdminJwt()
    const { app, path, getHandlerCalls } = buildGateApp(gate)

    const res = await app.request(
      `https://stockvision.invalid${path}`,
      { headers: { Authorization: `Bearer ${token}` } },
      makeEnv(kv),
    )

    assert.equal(res.status, 200)
    assert.equal(getHandlerCalls(), 1)
    assert.equal(kv.getCount, 1)
    assert.match(kv.getKeys[0] ?? '', /^jwt_blacklist:/)
  })

  test(`matrix [${gate}] revoked admin JWT (via revokeJWT) -> 401, KV get = 1`, async () => {
    const kv = new CountingFakeKV()
    const token = await signAdminJwt()
    const payload = await verifyJWT(token, TEST_SECRET)
    assert.ok(payload, 'signed token should decode before revocation')
    await revokeJWT(payload, kv as unknown as KVNamespace)
    kv.resetCounts()

    const { app, path, getHandlerCalls } = buildGateApp(gate)
    const res = await app.request(
      `https://stockvision.invalid${path}`,
      { headers: { Authorization: `Bearer ${token}` } },
      makeEnv(kv),
    )
    const json = (await res.json()) as { error?: string }

    assert.equal(res.status, 401)
    assert.equal(getHandlerCalls(), 0)
    assert.equal(kv.getCount, 1)
    assert.equal(kv.getKeys[0], `jwt_blacklist:${String(payload.jti)}`)
    assert.equal(
      json.error,
      gate === 'authMiddleware' ? 'Token 已撤銷，請重新登入' : 'Unauthorized',
    )
  })

  test(`matrix [${gate}] invalid signature JWT -> 401, KV get = 0`, async () => {
    const kv = new CountingFakeKV()
    const badToken = await signAdminJwt({}, OTHER_SECRET)
    const { app, path, getHandlerCalls } = buildGateApp(gate)

    const res = await app.request(
      `https://stockvision.invalid${path}`,
      { headers: { Authorization: `Bearer ${badToken}` } },
      makeEnv(kv),
    )
    const json = (await res.json()) as { error?: string }

    assert.equal(res.status, 401)
    assert.equal(getHandlerCalls(), 0)
    assert.equal(kv.getCount, 0)
    assert.equal(
      json.error,
      gate === 'authMiddleware' ? 'Token 無效或已過期' : 'Unauthorized',
    )
  })

  const acceptsServiceToken =
    gate === 'requireValidToken' ||
    gate === 'requireAdminOrServiceToken' ||
    gate === 'requirePaperOwner'

  test(`matrix [${gate}] service token -> ${acceptsServiceToken ? '200' : '401'}, KV get = 0`, async () => {
    const kv = new CountingFakeKV()
    const { app, path, getHandlerCalls } = buildGateApp(gate)

    const res = await app.request(
      `https://stockvision.invalid${path}`,
      { headers: { Authorization: `Bearer ${SERVICE_TOKEN}` } },
      makeEnv(kv),
    )

    assert.equal(kv.getCount, 0)
    if (acceptsServiceToken) {
      assert.equal(res.status, 200)
      assert.equal(getHandlerCalls(), 1)
    } else {
      const json = (await res.json()) as { error?: string }
      assert.equal(res.status, 401)
      assert.equal(getHandlerCalls(), 0)
      assert.equal(
        json.error,
        gate === 'authMiddleware' ? 'Token 無效或已過期' : 'Unauthorized',
      )
    }
  })
}

// ─── Expired JWT across all 5 gates ─────────────────────────────────────────

test('expired JWT -> 401 and KV get = 0 across all 5 gates', async () => {
  const expiredToken = await signAdminJwt({ exp: Math.floor(Date.now() / 1000) - 60 })
  for (const gate of ALL_GATES) {
    const kv = new CountingFakeKV()
    const { app, path, getHandlerCalls } = buildGateApp(gate)

    const res = await app.request(
      `https://stockvision.invalid${path}`,
      { headers: { Authorization: `Bearer ${expiredToken}` } },
      makeEnv(kv),
    )
    const json = (await res.json()) as { error?: string }

    assert.equal(res.status, 401, gate)
    assert.equal(getHandlerCalls(), 0, gate)
    assert.equal(kv.getCount, 0, gate)
    assert.equal(
      json.error,
      gate === 'authMiddleware' ? 'Token 無效或已過期' : 'Unauthorized',
      gate,
    )
  }
})

// ─── Paper owner edge cases (3 cases) ───────────────────────────────────────

test('paper edge: non-admin email JWT -> 403, KV get = 1', async () => {
  const kv = new CountingFakeKV()
  const nonOwnerToken = await signAdminJwt({ email: 'other@example.test', role: 'user' })
  const { app, path, getHandlerCalls } = buildGateApp('requirePaperOwner')

  const res = await app.request(
    `https://stockvision.invalid${path}`,
    { headers: { Authorization: `Bearer ${nonOwnerToken}` } },
    makeEnv(kv),
  )
  const json = (await res.json()) as { error?: string }

  assert.equal(res.status, 403)
  assert.equal(json.error, 'Paper Trading 僅限管理員帳號')
  assert.equal(getHandlerCalls(), 0)
  assert.equal(kv.getCount, 1)
})

test('paper edge: Authorization without Bearer prefix -> 401, KV get = 0', async () => {
  const kv = new CountingFakeKV()
  const validToken = await signAdminJwt()
  const { app, path, getHandlerCalls } = buildGateApp('requirePaperOwner')

  const res = await app.request(
    `https://stockvision.invalid${path}`,
    { headers: { Authorization: validToken } },
    makeEnv(kv),
  )
  const json = (await res.json()) as { error?: string }

  assert.equal(res.status, 401)
  assert.equal(json.error, 'Unauthorized')
  assert.equal(getHandlerCalls(), 0)
  assert.equal(kv.getCount, 0)
})

test('paper edge: STOCKVISION_AUTH_TOKEN_PREVIOUS rejected -> 401, KV get = 0', async () => {
  const kv = new CountingFakeKV()
  const { app, path, getHandlerCalls } = buildGateApp('requirePaperOwner')

  const res = await app.request(
    `https://stockvision.invalid${path}`,
    { headers: { Authorization: `Bearer ${PREVIOUS_SERVICE_TOKEN}` } },
    makeEnv(kv),
  )
  const json = (await res.json()) as { error?: string }

  assert.equal(res.status, 401)
  assert.equal(json.error, 'Unauthorized')
  assert.equal(getHandlerCalls(), 0)
  assert.equal(kv.getCount, 0)
})

// ─── requireServiceToken path ───────────────────────────────────────────────

test('requireServiceToken accepts current and previous service token with KV get = 0', async () => {
  for (const token of [SERVICE_TOKEN, PREVIOUS_SERVICE_TOKEN]) {
    const kv = new CountingFakeKV()
    let handlerCalls = 0
    const app = new Hono<{ Bindings: Bindings; Variables: Variables }>()
    app.get('/svc', async (c) => {
      const denied = await requireServiceToken(c)
      if (denied) return denied
      handlerCalls += 1
      return c.json({ ok: true })
    })

    const res = await app.request(
      'https://stockvision.invalid/svc',
      { headers: { Authorization: `Bearer ${token}` } },
      makeEnv(kv),
    )

    assert.equal(res.status, 200)
    assert.equal(handlerCalls, 1)
    assert.equal(kv.getCount, 0)
  }
})

// ─── D1 / D5 confirmed semantics ────────────────────────────────────────────

test('JWT without jti passes verifyActiveJWT with KV get = 0 (D5)', async () => {
  const kv = new CountingFakeKV()
  const legacyToken = await signJwtWithoutJti(
    { sub: '1', email: ADMIN_EMAIL, name: 'Legacy', role: 'admin', exp: Math.floor(Date.now() / 1000) + 600 },
    TEST_SECRET,
  )

  const result = await verifyActiveJWT(legacyToken, { JWT_SECRET: TEST_SECRET, KV: kv as unknown as KVNamespace })
  assert.equal(result.ok, true)
  assert.equal(kv.getCount, 0)
})

test('KV outage fails closed (D1: exception propagates, Hono returns 500, handler does not run)', async () => {
  const kv = new CountingFakeKV()
  kv.throwOnGet = true
  const token = await signAdminJwt()

  await assert.rejects(
    () => verifyActiveJWT(token, { JWT_SECRET: TEST_SECRET, KV: kv as unknown as KVNamespace }),
    /simulated_kv_outage/,
  )

  for (const gate of ALL_GATES) {
    kv.resetCounts()
    const { app, path, getHandlerCalls } = buildGateApp(gate)
    const res = await app.request(
      `https://stockvision.invalid${path}`,
      { headers: { Authorization: `Bearer ${token}` } },
      makeEnv(kv),
    )
    assert.equal(res.status, 500, gate)
    assert.equal(getHandlerCalls(), 0, gate)
    assert.equal(kv.getCount, 1, gate)
  }
})

test('non-admin role JWT on requireAdminJWT and requireAdminOrServiceToken: 403 active, 401 revoked', async () => {
  for (const gate of ['requireAdminJWT', 'requireAdminOrServiceToken'] as const) {
    const kv = new CountingFakeKV()
    const userToken = await signAdminJwt({ email: 'user@example.test', role: 'user' })
    const { app, path, getHandlerCalls } = buildGateApp(gate)

    const activeRes = await app.request(
      `https://stockvision.invalid${path}`,
      { headers: { Authorization: `Bearer ${userToken}` } },
      makeEnv(kv),
    )
    assert.equal(activeRes.status, 403, `${gate} active`)
    assert.equal(((await activeRes.json()) as { error?: string }).error, 'Admin only')
    assert.equal(kv.getCount, 1)

    const payload = await verifyJWT(userToken, TEST_SECRET)
    assert.ok(payload)
    await revokeJWT(payload, kv as unknown as KVNamespace)
    kv.resetCounts()

    const revokedRes = await app.request(
      `https://stockvision.invalid${path}`,
      { headers: { Authorization: `Bearer ${userToken}` } },
      makeEnv(kv),
    )
    assert.equal(revokedRes.status, 401, `${gate} revoked`)
    assert.equal(((await revokedRes.json()) as { error?: string }).error, 'Unauthorized')
    assert.equal(getHandlerCalls(), 0)
    assert.equal(kv.getCount, 1)
  }
})

// ─── Static contract (D4): whitelist every verifyJWT( in worker/src ─────────

interface VerifyJwtOccurrence {
  relPath: string
  line: number
  text: string
}

const VERIFY_JWT_WHITELIST: Record<string, number> = {
  'lib/auth.ts': 2, // verifyJWT definition + verifyActiveJWT internal call
  'routes/auth.ts': 1, // logout revocation
  'routes/todoBoardRoutes.ts': 1, // actorOf post-auth email lookup
}

function collectNonTestTsFiles(rootDir: string): string[] {
  const out: string[] = []
  for (const entry of readdirSync(rootDir, { withFileTypes: true })) {
    const full = resolve(rootDir, entry.name)
    if (entry.isDirectory()) {
      out.push(...collectNonTestTsFiles(full))
    } else if (entry.isFile() && entry.name.endsWith('.ts') && !entry.name.endsWith('.test.ts')) {
      out.push(full)
    }
  }
  return out.sort()
}

function scanVerifyJwtOccurrences(srcRoot: string): VerifyJwtOccurrence[] {
  const found: VerifyJwtOccurrence[] = []
  for (const absPath of collectNonTestTsFiles(srcRoot)) {
    const relPath = relative(srcRoot, absPath).replace(/\\/g, '/')
    const lines = readFileSync(absPath, 'utf8').split(/\r?\n/)
    for (let i = 0; i < lines.length; i += 1) {
      if (lines[i].includes('verifyJWT(')) {
        found.push({ relPath, line: i + 1, text: lines[i].trim() })
      }
    }
  }
  return found
}

function findUnexpectedVerifyJwtCalls(occurrences: VerifyJwtOccurrence[]): string[] {
  const errors: string[] = []
  const countsByFile = new Map<string, VerifyJwtOccurrence[]>()
  for (const occ of occurrences) {
    const list = countsByFile.get(occ.relPath) ?? []
    list.push(occ)
    countsByFile.set(occ.relPath, list)
    if (!(occ.relPath in VERIFY_JWT_WHITELIST)) {
      errors.push(`unexpected verifyJWT( at ${occ.relPath}:${occ.line} -> ${occ.text}`)
    }
  }
  for (const [file, expectedCount] of Object.entries(VERIFY_JWT_WHITELIST)) {
    const actual = countsByFile.get(file) ?? []
    if (actual.length !== expectedCount) {
      const locs = actual.map((o) => `${o.relPath}:${o.line}`).join(', ') || 'none'
      errors.push(`expected ${expectedCount} verifyJWT( in ${file}, found ${actual.length} (${locs})`)
    }
  }
  return errors
}

test('static contract (D4): verifyJWT( appears ONLY in the 4 whitelisted locations across worker/src', () => {
  const srcRoot = resolve(fileURLToPath(new URL('..', import.meta.url)))
  const occurrences = scanVerifyJwtOccurrences(srcRoot)
  const errors = findUnexpectedVerifyJwtCalls(occurrences)

  assert.deepEqual(errors, [], errors.join('\n'))
  assert.equal(
    occurrences.length,
    4,
    `expected exactly 4 verifyJWT( occurrences, got ${occurrences.length}: ${occurrences.map((o) => `${o.relPath}:${o.line}`).join(', ')}`,
  )
  assert.equal(
    occurrences.filter((o) => o.relPath === 'routes/paper.ts').length,
    0,
    'routes/paper.ts must not call verifyJWT directly',
  )
})

test('static contract (D4): detector reports filename and line number for any unwhitelisted verifyJWT(', () => {
  const errors = findUnexpectedVerifyJwtCalls([
    { relPath: 'lib/auth.ts', line: 58, text: 'export async function verifyJWT(...)' },
    { relPath: 'lib/auth.ts', line: 84, text: 'const payload = await verifyJWT(token, env.JWT_SECRET)' },
    { relPath: 'routes/auth.ts', line: 288, text: 'const payload = await verifyJWT(token, c.env.JWT_SECRET)' },
    { relPath: 'routes/todoBoardRoutes.ts', line: 140, text: 'const payload = await verifyJWT(token, c.env.JWT_SECRET)' },
    { relPath: 'routes/newLeakyRoute.ts', line: 42, text: 'const p = await verifyJWT(t, c.env.JWT_SECRET)' },
  ])
  assert.equal(errors.length, 1)
  assert.match(errors[0], /routes\/newLeakyRoute\.ts:42/)
})
