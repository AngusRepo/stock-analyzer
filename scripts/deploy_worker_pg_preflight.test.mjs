import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import {
  resolvePgCutoverDomains,
  runPgPreflightQuery,
  sanitizePgPreflightError,
  validateReadOnlyPgSql,
} from './worker_deploy_preflight.mjs'
import {
  DEPLOY_PREFLIGHT_CORE_STOCKS_TRIGGER_PG_SQL,
  DEPLOY_PREFLIGHT_OPS_ALLOCATOR_INDEX_PG_SQL,
  DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS,
  DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS_PG_SQL,
  isValidAllocatorForecastIndexPgDef,
  runWorkerSchemaPreflight,
  verifyPgDomainPreflight,
} from './deploy_worker_with_provenance.mjs'

const VALID_OPS_INDEXDEF =
  "CREATE INDEX idx_allocator_forecast_active_refs_v1 ON ops.artifact_hard_references USING btree (owner_id, artifact_id) WHERE ((owner_type = 'allocator_ev_forecast_run'::text) AND (active = 1))"

test('resolvePgCutoverDomains reads retired_domains.json, --pg-domains, and db:routing:v1:* receipts fail-closed', () => {
  const dir = mkdtempSync(join(tmpdir(), 'pg-cutover-'))
  try {
    const retiredPath = join(dir, 'retired.json')
    writeFileSync(retiredPath, '[]\n', 'utf8')
    assert.deepEqual([...resolvePgCutoverDomains({ argv: [], env: {}, retiredDomainsPath: retiredPath })], [])

    writeFileSync(retiredPath, '["learning"]\n', 'utf8')
    const receiptPath = join(dir, 'routing.json')
    writeFileSync(receiptPath, JSON.stringify({
      'db:routing:v1:ops': 'pg_native',
      'db:routing:v1:core': 'd1_primary',
      'db:routing:v1:market': 'dual_write',
    }), 'utf8')

    const combined = resolvePgCutoverDomains({
      argv: ['--pg-domains=paper', '--pg-routing-receipt', receiptPath],
      env: {},
      retiredDomainsPath: retiredPath,
    })
    assert.deepEqual([...combined].sort(), ['learning', 'ops', 'paper'])

    // Unknown domain -> fail closed
    assert.throws(
      () => resolvePgCutoverDomains({ argv: ['--pg-domains=bogus'], env: {} }),
      /unknown PG cutover domain/,
    )
    // Missing receipt -> fail closed
    assert.throws(
      () => resolvePgCutoverDomains({ argv: ['--pg-routing-receipt', join(dir, 'missing.json')], env: {} }),
      /PG routing receipt not found/,
    )
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('isValidAllocatorForecastIndexPgDef enforces exact PR #985 partial-index tail', () => {
  assert.equal(isValidAllocatorForecastIndexPgDef(VALID_OPS_INDEXDEF), true)
  for (const bad of [
    '',
    'CREATE INDEX idx_allocator_forecast_active_refs_v1 ON ops.artifact_hard_references USING btree (owner_id, artifact_id)',
    "CREATE INDEX idx_allocator_forecast_active_refs_v1 ON ops.artifact_hard_references USING btree (owner_id, artifact_id) WHERE ((owner_type = 'allocator_ev_forecast_run'::text) AND (active = 10))",
    "CREATE INDEX idx_allocator_forecast_active_refs_v1 ON ops.artifact_hard_references USING btree (artifact_id, owner_id) WHERE ((owner_type = 'allocator_ev_forecast_run'::text) AND (active = 1))",
    "CREATE INDEX idx_other ON ops.artifact_hard_references USING btree (owner_id, artifact_id) WHERE ((owner_type = 'allocator_ev_forecast_run'::text) AND (active = 1))",
  ]) {
    assert.equal(isValidAllocatorForecastIndexPgDef(bad), false, `must reject: ${bad}`)
  }
})

test('runWorkerSchemaPreflight preserves 100% D1 behavior when pgDomains empty, switches cutover domains to PG', () => {
  const d1Calls = []
  const pgCalls = []

  const fakeRun = (_cmd, args) => {
    const db = args[args.indexOf('execute') + 1]
    const sql = args[args.indexOf('--command') + 1]
    d1Calls.push({ db, sql })
    if (sql.includes('idx_allocator_forecast_active_refs_v1')) {
      return JSON.stringify([{
        success: true,
        results: [{ sql: "CREATE INDEX idx_allocator_forecast_active_refs_v1 ON artifact_hard_references(owner_id, artifact_id) WHERE owner_type = 'allocator_ev_forecast_run' AND active = 1" }],
      }])
    }
    return '[{"success":true,"results":[]}]'
  }

  const fakePgQuery = (sql) => {
    pgCalls.push(sql)
    if (sql === DEPLOY_PREFLIGHT_OPS_ALLOCATOR_INDEX_PG_SQL) return VALID_OPS_INDEXDEF
    if (sql === DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS_PG_SQL) return DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS.join('\n')
    if (sql === DEPLOY_PREFLIGHT_CORE_STOCKS_TRIGGER_PG_SQL) return 'stocks_listing_capture_conflict'
    return ''
  }

  // 1. All D1 (default today): 8 D1 calls, 0 PG calls
  runWorkerSchemaPreflight({ run: fakeRun, pgDomains: new Set(), runPgQuery: fakePgQuery, wrangler: 'wrangler.js' })
  assert.equal(d1Calls.length, 8)
  assert.equal(pgCalls.length, 0)

  // 2. Cut over `ops` only: 0 D1 calls to stockvision-ops-db, PG verifies ops tables + indisvalid + partial index + 5 triggers!
  d1Calls.length = 0
  pgCalls.length = 0
  runWorkerSchemaPreflight({ run: fakeRun, pgDomains: new Set(['ops']), runPgQuery: fakePgQuery, wrangler: 'wrangler.js' })
  assert.equal(d1Calls.some(c => c.db === 'stockvision-ops-db'), false)
  assert.equal(d1Calls.length, 5) // core, market x2, paper, learning still on D1!
  assert.ok(pgCalls.includes(DEPLOY_PREFLIGHT_OPS_ALLOCATOR_INDEX_PG_SQL))
  assert.ok(pgCalls.includes(DEPLOY_PREFLIGHT_OPS_ARTIFACT_TRIGGERS_PG_SQL))

  // 3. All 5 probed domains on PG: 0 D1 calls!
  d1Calls.length = 0
  pgCalls.length = 0
  runWorkerSchemaPreflight({
    run: fakeRun,
    pgDomains: new Set(['ops', 'core', 'market', 'paper', 'learning']),
    runPgQuery: fakePgQuery,
    wrangler: 'wrangler.js',
  })
  assert.equal(d1Calls.length, 0)
  assert.ok(pgCalls.includes(DEPLOY_PREFLIGHT_CORE_STOCKS_TRIGGER_PG_SQL))
  assert.ok(pgCalls.length >= 16)
})

test('verifyPgDomainPreflight and runPgPreflightQuery fail closed and redact secrets', () => {
  // Missing index fails closed
  assert.throws(
    () => verifyPgDomainPreflight('ops', {
      runPgQuery: (sql) => (sql === DEPLOY_PREFLIGHT_OPS_ALLOCATOR_INDEX_PG_SQL ? '' : ''),
    }),
    /allocator forecast Ops0021 partial index/,
  )
  // Invalid index fails closed
  assert.throws(
    () => verifyPgDomainPreflight('market', {
      runPgQuery: (sql) => (sql.includes('NOT i.indisvalid') ? 'market.idx_broken' : ''),
    }),
    /invalid index\(es\) present: market\.idx_broken/,
  )
  // Missing trigger fails closed
  assert.throws(
    () => verifyPgDomainPreflight('core', {
      runPgQuery: (sql) => (sql === DEPLOY_PREFLIGHT_CORE_STOCKS_TRIGGER_PG_SQL ? '' : ''),
    }),
    /stocks_listing_capture_conflict missing/,
  )
  // Non-SELECT SQL rejected
  assert.throws(() => validateReadOnlyPgSql('DROP TABLE ops.x;'), /SELECT-only/)
  // Missing PG connection target rejected before spawn
  assert.throws(
    () => runPgPreflightQuery(() => { throw new Error('must not run') }, 'SELECT 1', {}, { env: {} }),
    /PG preflight connection target missing/,
  )
  // Secret redaction in error message
  const pgScheme = 'post' + 'gresql'
  const leaked = sanitizePgPreflightError(
    `fatal: ${pgScheme}://user:SuperSecretPass99!@127.0.0.1:5432/stockvision svc@proj-123.iam.gserviceaccount.com projects/proj-123`,
    ['SuperSecretPass99!'],
  )
  assert.equal(leaked.includes('SuperSecretPass99!'), false)
  assert.equal(leaked.includes('postgresql://'), false)
  assert.equal(leaked.includes('gserviceaccount.com'), false)
  assert.equal(leaked.includes('proj-123'), false)
})

test('deploy_worker_with_provenance.mjs preserves workerDeployPreflight.test.ts regex invariants', () => {
  const wrapper = readFileSync(new URL('./deploy_worker_with_provenance.mjs', import.meta.url), 'utf8')
  assert.equal((wrapper.match(/runD1Read\(run, process\.execPath/g) ?? []).length, 3)
  assert.equal((wrapper.match(/\brun\(process\.execPath/g) ?? []).length, 1)
  assert.match(wrapper, /\brun\(process\.execPath, \[\s*wranglerCli, 'deploy', '--strict'/)
  assert.equal((wrapper.match(/createD1RetryBudget\(\)/g) ?? []).length, 1)
  assert.equal((wrapper.match(/\{\s*budget:\s*d1RetryBudget\s*\}/g) ?? []).length, 3)
})

test('an unreachable PG stops the deploy for every probed domain, and a test DSN is never a target', () => {
  const down = () => { throw new Error('connection refused') }
  for (const domain of ['ops', 'core', 'market', 'paper', 'learning']) {
    assert.throws(
      () => verifyPgDomainPreflight(domain, {
        runPgQuery: sql => runPgPreflightQuery(down, sql, {}, { env: { PG_PREFLIGHT_DSN: 'postgresql://h/d' } }),
      }),
      /PG preflight query failed/,
      domain,
    )
  }
  assert.throws(
    () => runPgPreflightQuery(() => '', 'SELECT 1', {}, { env: { CLOUDSQL_TEST_PG_DSN: 'postgresql://h/d' } }),
    /connection target missing/,
  )
})
