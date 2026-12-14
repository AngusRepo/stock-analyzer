import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { adminWriteRoutes } from '../routes/adminWriteRoutes'
import { signJWT } from './auth'
import type { Bindings } from '../types'

function createSqliteD1(db: DatabaseSync) {
  return {
    prepare(sql: string) {
      let args: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) {
          args = values
          return stmt
        },
        async first<T = unknown>(): Promise<T | null> {
          const row = db.prepare(sql).get(...(args as any[]))
          return (row as T) ?? null
        },
        async all<T = unknown>() {
          const rows = db.prepare(sql).all(...(args as any[]))
          return { results: rows as T[], success: true, meta: {} }
        },
        async run() {
          const info = db.prepare(sql).run(...(args as any[]))
          return { success: true, meta: { changes: Number(info.changes ?? 0) } }
        },
      }
      return stmt
    },
  }
}

function makeEnv(db: DatabaseSync): Bindings {
  const opsD1 = createSqliteD1(db) as unknown as D1Database
  const kv = {
    get: async () => null,
    put: async () => {},
    delete: async () => {},
  } as unknown as KVNamespace
  return {
    DB: opsD1,
    OPS_DB: opsD1,
    KV: kv,
    JWT_SECRET: 'test-jwt-secret-card-668',
    STOCKVISION_AUTH_TOKEN: 'test-service-token-card-668',
    MULTI_D1_ACTIVE_DOMAINS: 'ops',
    ENVIRONMENT: 'production',
  } as unknown as Bindings
}

const VALID_PATH = 'walk_forward/w5/hmm_detector.joblib'
const VALID_GEN = '1733500000000001'
const VALID_SHA_A = 'a'.repeat(64)
const VALID_SHA_B = 'b'.repeat(64)

test('ops migration 0033 and ops.sql replay cleanly with PK SEARCH plan (0 SCAN)', () => {
  const migrationSql = readFileSync(
    new URL('../../domain-migrations/ops/0033_artifact_expected_digests.sql', import.meta.url),
    'utf8',
  )
  const opsSchemaSql = readFileSync(
    new URL('../../domain-schemas/ops.sql', import.meta.url),
    'utf8',
  )

  for (const [label, sql] of [['migration 0033', migrationSql], ['domain-schemas/ops.sql', opsSchemaSql]] as const) {
    const db = new DatabaseSync(':memory:')
    db.exec(sql)

    const planRows = db.prepare(
      `EXPLAIN QUERY PLAN
       SELECT sha256, artifact_kind, source_ref, registered_by, created_at
       FROM artifact_expected_digests_v1
       WHERE artifact_path = ? AND generation = ?`,
    ).all(VALID_PATH, VALID_GEN) as Array<{ detail?: string }>
    const details = planRows.map((r) => String(r.detail ?? '')).join(' | ')
    assert.match(details, /SEARCH artifact_expected_digests_v1 USING PRIMARY KEY/, `${label}: expected PK SEARCH, got ${details}`)
    assert.doesNotMatch(details, /\bSCAN\b/, `${label}: unexpected table SCAN in ${details}`)

    // CHECK constraints enforce 64-char sha256 and numeric-prefix generation
    assert.throws(() => {
      db.prepare(
        `INSERT INTO artifact_expected_digests_v1
           (artifact_path, generation, sha256, artifact_kind, source_ref, registered_by)
         VALUES (?, ?, ?, ?, ?, ?)`,
      ).run(VALID_PATH, VALID_GEN, 'short', 'walk_forward_hmm', 'src', 'modal')
    })
  }
})

test('POST and GET /api/admin/artifact-digests enforce 201 / 200 idempotent / 409 conflict / 404', async () => {
  const db = new DatabaseSync(':memory:')
  db.exec(
    readFileSync(
      new URL('../../domain-migrations/ops/0033_artifact_expected_digests.sql', import.meta.url),
      'utf8',
    ),
  )
  const env = makeEnv(db)
  const authHeaders = {
    Authorization: 'Bearer test-service-token-card-668',
    'Content-Type': 'application/json',
  }

  // Unregistered GET -> 404
  const miss = await adminWriteRoutes.request(
    `/api/admin/artifact-digests?path=${encodeURIComponent(VALID_PATH)}&generation=${VALID_GEN}`,
    { method: 'GET', headers: { Authorization: 'Bearer test-service-token-card-668' } },
    env,
  )
  assert.equal(miss.status, 404)

  // New POST -> 201
  const created = await adminWriteRoutes.request(
    '/api/admin/artifact-digests',
    {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        artifact_path: VALID_PATH,
        generation: VALID_GEN,
        sha256: VALID_SHA_A,
        artifact_kind: 'walk_forward_hmm',
        source_ref: 'cohort-202612:w5',
        registered_by: 'modal',
      }),
    },
    env,
  )
  assert.equal(created.status, 201)
  const createdJson = await created.json() as Record<string, unknown>
  assert.equal(createdJson.status, 'created')
  assert.equal(createdJson.sha256, VALID_SHA_A)

  // GET after POST -> 200
  const hit = await adminWriteRoutes.request(
    `/api/admin/artifact-digests?path=${encodeURIComponent(VALID_PATH)}&generation=${VALID_GEN}`,
    { method: 'GET', headers: { Authorization: 'Bearer test-service-token-card-668' } },
    env,
  )
  assert.equal(hit.status, 200)
  const hitJson = await hit.json() as Record<string, unknown>
  assert.equal(hitJson.sha256, VALID_SHA_A)
  assert.equal(hitJson.artifact_kind, 'walk_forward_hmm')
  assert.equal(hitJson.source_ref, 'cohort-202612:w5')
  assert.equal(hitJson.registered_by, 'modal')

  // Idempotent re-POST with identical sha256 -> 200
  const idem = await adminWriteRoutes.request(
    '/api/admin/artifact-digests',
    {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        artifact_path: VALID_PATH,
        generation: VALID_GEN,
        sha256: VALID_SHA_A,
        artifact_kind: 'walk_forward_hmm',
        source_ref: 'm1c-register-20261214',
        registered_by: 'm1c',
      }),
    },
    env,
  )
  assert.equal(idem.status, 200)

  // Conflicting sha256 for same (path, generation) -> 409, original preserved
  const conflict = await adminWriteRoutes.request(
    '/api/admin/artifact-digests',
    {
      method: 'POST',
      headers: authHeaders,
      body: JSON.stringify({
        artifact_path: VALID_PATH,
        generation: VALID_GEN,
        sha256: VALID_SHA_B,
        artifact_kind: 'walk_forward_hmm',
        source_ref: 'tampered',
        registered_by: 'controller',
      }),
    },
    env,
  )
  assert.equal(conflict.status, 409)

  // Verify original digest was NOT overwritten
  const afterConflict = await adminWriteRoutes.request(
    `/api/admin/artifact-digests?path=${encodeURIComponent(VALID_PATH)}&generation=${VALID_GEN}`,
    { method: 'GET', headers: { Authorization: 'Bearer test-service-token-card-668' } },
    env,
  )
  assert.equal(afterConflict.status, 200)
  assert.equal((await afterConflict.json() as Record<string, unknown>).sha256, VALID_SHA_A)
})

test('POST and GET /api/admin/artifact-digests reject non-whitelist paths, bad registered_by, and bad formats with 400', async () => {
  const db = new DatabaseSync(':memory:')
  db.exec(
    readFileSync(
      new URL('../../domain-migrations/ops/0033_artifact_expected_digests.sql', import.meta.url),
      'utf8',
    ),
  )
  const env = makeEnv(db)
  const authHeaders = {
    Authorization: 'Bearer test-service-token-card-668',
    'Content-Type': 'application/json',
  }

  const badPayloads: Array<Record<string, unknown>> = [
    // Non-whitelist paths (including retired ARF path and per-window tree path)
    { artifact_path: 'arf/state.joblib', generation: VALID_GEN, sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    { artifact_path: 'walk_forward/w5/lightgbm.joblib', generation: VALID_GEN, sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    { artifact_path: 'market_regime/hmm_detector.joblib', generation: VALID_GEN, sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    { artifact_path: '../walk_forward/w5/hmm_detector.joblib', generation: VALID_GEN, sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    // Invalid registered_by
    { artifact_path: VALID_PATH, generation: VALID_GEN, sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'worker' },
    { artifact_path: VALID_PATH, generation: VALID_GEN, sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: '' },
    // Invalid artifact_kind
    { artifact_path: VALID_PATH, generation: VALID_GEN, sha256: VALID_SHA_A, artifact_kind: 'arf_state', source_ref: 'x', registered_by: 'modal' },
    // Invalid generation
    { artifact_path: VALID_PATH, generation: '123abc', sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    { artifact_path: VALID_PATH, generation: '', sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    // Invalid sha256 (wrong length / uppercase / non-hex)
    { artifact_path: VALID_PATH, generation: VALID_GEN, sha256: 'A'.repeat(64), artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    { artifact_path: VALID_PATH, generation: VALID_GEN, sha256: 'a'.repeat(63), artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    { artifact_path: VALID_PATH, generation: VALID_GEN, sha256: 'z'.repeat(64), artifact_kind: 'walk_forward_hmm', source_ref: 'x', registered_by: 'modal' },
    // Empty source_ref
    { artifact_path: VALID_PATH, generation: VALID_GEN, sha256: VALID_SHA_A, artifact_kind: 'walk_forward_hmm', source_ref: '   ', registered_by: 'modal' },
  ]

  for (const payload of badPayloads) {
    const res = await adminWriteRoutes.request(
      '/api/admin/artifact-digests',
      { method: 'POST', headers: authHeaders, body: JSON.stringify(payload) },
      env,
    )
    assert.equal(res.status, 400, `expected 400 for payload ${JSON.stringify(payload)}, got ${res.status}`)
  }

  // Bad GET query params -> 400
  for (const qs of [
    `path=${encodeURIComponent('arf/state.joblib')}&generation=${VALID_GEN}`,
    `path=${encodeURIComponent(VALID_PATH)}&generation=bad`,
    `path=&generation=${VALID_GEN}`,
  ]) {
    const res = await adminWriteRoutes.request(
      `/api/admin/artifact-digests?${qs}`,
      { method: 'GET', headers: { Authorization: 'Bearer test-service-token-card-668' } },
      env,
    )
    assert.equal(res.status, 400, `expected 400 for GET ?${qs}, got ${res.status}`)
  }
})

test('artifact-digests routes enforce admin RBAC (401 unauth, 403 non-admin user)', async () => {
  const db = new DatabaseSync(':memory:')
  db.exec(
    readFileSync(
      new URL('../../domain-migrations/ops/0033_artifact_expected_digests.sql', import.meta.url),
      'utf8',
    ),
  )
  const env = makeEnv(db)
  const userJwt = await signJWT({ sub: '42', email: 'viewer@example.test', role: 'user' }, 'test-jwt-secret-card-668')

  const unauthGet = await adminWriteRoutes.request(
    `/api/admin/artifact-digests?path=${encodeURIComponent(VALID_PATH)}&generation=${VALID_GEN}`,
    { method: 'GET' },
    env,
  )
  assert.equal(unauthGet.status, 401)

  const userPost = await adminWriteRoutes.request(
    '/api/admin/artifact-digests',
    {
      method: 'POST',
      headers: { Authorization: `Bearer ${userJwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        artifact_path: VALID_PATH,
        generation: VALID_GEN,
        sha256: VALID_SHA_A,
        artifact_kind: 'walk_forward_hmm',
        source_ref: 'x',
        registered_by: 'modal',
      }),
    },
    env,
  )
  assert.equal(userPost.status, 403)
})
