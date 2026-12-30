/**
 * Card #1028: Live PG16 Worker Per-Statement Write Lock Evidence Recording & Verification.
 *
 * Wraps the live PG16 test registry with `wrapRegistryWithPgLockEvidenceRecorder`
 * (zero production code changes!) to prove:
 *   1. Real Worker routes & daily tasks (`stocks.ts` POST/DELETE, `auth.ts` approve/status,
 *      `other.ts` alerts POST, `localMaintenance.ts` checkAlerts, `marketScreener.ts`
 *      updateScreenerWatchlist) execute on real PG16 holding their exact required locks.
 *   2. Every executed write SQL statement records `(domain, sql_sha8, normalized_sql_sha8,
 *      in_tx, held_locks, required_locks, lock_satisfied, pg16_verified)` to JSONL when
 *      `SV_RECORD_PG_LOCK_EVIDENCE` is set.
 *   3. Executing a locked write OUTSIDE `withDomainTransaction` fails closed on PG16
 *      with `pg_lock_required` and records `in_tx: false, lock_satisfied: false`.
 */
import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { signJWT } from './auth'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import { checkAlerts } from './localMaintenance'
import { updateScreenerWatchlist } from './marketScreener'
import {
  createStaticPgSqlRegistry,
  getActivePgSqlRegistry,
  PgD1AdapterError,
  registerPgSqlRegistry,
  runWithDbRouting,
} from './pgD1Adapter'
import {
  PG_LOCK_EVIDENCE_ENV_VAR,
  wrapRegistryWithPgLockEvidenceRecorder,
} from './pgLockEvidenceRecorder.testSupport'
import { createMemoryKV } from './sqliteTestHarness.testSupport'
import { auth } from '../routes/auth'
import { alerts } from '../routes/other'
import { stocks } from '../routes/stocks'

const SERVER_PG_URL = process.env.PG16_TEST_URL || ''
const SKIP = !SERVER_PG_URL && process.env.CI !== 'true' && process.env.REQUIRE_LIVE_PG_TESTS !== '1'
const TEST_DB = `sv_test_1028_ts_${process.pid}`
const LIVE = SERVER_PG_URL ? Object.assign(new URL(SERVER_PG_URL), { pathname: `/${TEST_DB}` }).toString() : ''
const TEST_FILE_REL = 'worker/src/lib/perStatementLockEvidence.test.ts'

async function connect(url: string): Promise<any> {
  const pgMod = (await import('pg')) as any
  const client = new (pgMod.Client ?? pgMod.default.Client)({ connectionString: url })
  await client.connect()
  return client
}

async function server(sql: string): Promise<void> {
  const client = await connect(SERVER_PG_URL)
  try {
    await client.query(sql)
  } finally {
    await client.end()
  }
}

async function pgEnv(): Promise<Bindings> {
  const KV = createMemoryKV()
  for (const domain of DATA_DOMAINS) {
    await KV.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'pg_only' }))
  }
  const poison = {
    prepare: (sql: string) => {
      throw new Error(`unexpected_d1:${sql.slice(0, 40)}`)
    },
  }
  return {
    DB: poison,
    CORE_DB: poison,
    MARKET_DB: poison,
    LEARNING_DB: poison,
    OPS_DB: poison,
    EXECUTION_DB: poison,
    PAPER_DB: poison,
    RESEARCH_DB: poison,
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    JWT_SECRET: 'test-jwt-secret-card-1028',
    KV,
    HYPERDRIVE: { connectionString: LIVE },
  } as unknown as Bindings
}

async function adminJwt(env: Bindings): Promise<string> {
  return signJWT(
    { sub: 1, email: 'admin@stockvision.test', name: 'Admin', role: 'admin', exp: Math.floor(Date.now() / 1000) + 3600 },
    env.JWT_SECRET,
  )
}

let raw: any
let tempDir = ''
let evidencePath = ''
const previous = getActivePgSqlRegistry()

before(async () => {
  if (SKIP) return
  if (!SERVER_PG_URL) throw new Error('PG16_TEST_URL is required when CI=true')

  const externalPath = (process.env[PG_LOCK_EVIDENCE_ENV_VAR] || '').trim()
  if (externalPath) {
    evidencePath = externalPath
  } else {
    tempDir = mkdtempSync(join(tmpdir(), 'sv-card1028-ts-'))
    evidencePath = join(tempDir, 'worker_lock_evidence.jsonl')
  }

  await server(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  await server(`CREATE DATABASE ${TEST_DB} LC_COLLATE 'C' TEMPLATE template0`)
  raw = await connect(LIVE)
  await raw.query(`
    CREATE TABLE IF NOT EXISTS public._sv_parity_test_db_marker (created_at TIMESTAMPTZ DEFAULT now());
    CREATE SCHEMA core;
    CREATE SCHEMA market;
    CREATE TABLE core.users(id bigint primary key, email text, name text, approval_status text);
    CREATE TABLE core.stocks(id bigserial primary key, symbol text unique, name text, market text, sector text, source text default 'manual', pinned int default 0, in_current_watchlist int default 1);
    CREATE TABLE core.alert_rules(id bigserial primary key, user_id text, stock_id bigint, rule_type text, threshold float8, is_active int default 1, last_triggered text);
    CREATE TABLE core.alert_notifications(user_id text, alert_id bigint, stock_symbol text, rule_type text, threshold float8, triggered_price float8);
    CREATE TABLE market.finlab_taxonomy_tags(symbol text, tag text, tag_type text, source text, as_of_date text);
    INSERT INTO core.users VALUES (42,'u42@test.dev','User 42','pending');
    INSERT INTO core.stocks(id, symbol, name, market, sector, source, pinned, in_current_watchlist) VALUES (1,'AAA','Alpha','TWSE','Tech','screener',0,1);
    SELECT setval(pg_get_serial_sequence('core.stocks','id'), 10);
    INSERT INTO core.alert_rules VALUES (7,'1',1,'price_above',10,1,NULL);
    INSERT INTO market.finlab_taxonomy_tags VALUES ('2330','半導體業','industry','finlab.security_categories','2026-12-26');
  `)

  const watchlistLock = "pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))"
  const alertUserLock = "pg_advisory_xact_lock(hashtextextended('core:alert_rules:user:' || $1::text, 0))"
  const userRowLock = 'SELECT id, email, name, approval_status FROM core.users WHERE id = $1 FOR UPDATE'

  const baseRegistry = createStaticPgSqlRegistry([
    { domain: 'core', direction: 'read', d1Sql: 'SELECT a.*, s.symbol, s.market FROM alert_rules a JOIN stocks s ON a.stock_id=s.id WHERE a.is_active=1',
      pgSql: 'SELECT a.*, s.symbol, s.market FROM core.alert_rules a JOIN core.stocks s ON a.stock_id=s.id WHERE a.is_active=1' },
    { domain: 'core', direction: 'write', d1Sql: "UPDATE alert_rules SET last_triggered=datetime('now'), is_active=0 WHERE id=?",
      pgSql: 'UPDATE core.alert_rules SET last_triggered=now()::text, is_active=0 WHERE id=$1', locks: [alertUserLock] },
    { domain: 'core', direction: 'write', d1Sql: `
        INSERT INTO alert_notifications
          (user_id, alert_id, stock_symbol, rule_type, threshold, triggered_price)
        VALUES (?,?,?,?,?,?)
      `,
      pgSql: 'INSERT INTO core.alert_notifications (user_id, alert_id, stock_symbol, rule_type, threshold, triggered_price) VALUES ($1,$2,$3,$4,$5,$6)' },
    { domain: 'core', direction: 'write', d1Sql: "UPDATE stocks SET in_current_watchlist=0 WHERE source='screener' AND COALESCE(pinned,0)=0",
      pgSql: "UPDATE core.stocks SET in_current_watchlist=0 WHERE source='screener' AND COALESCE(pinned,0)=0", locks: [watchlistLock] },
    { domain: 'core', direction: 'read', d1Sql: 'SELECT id, email, name, approval_status FROM users WHERE id=?',
      pgSql: 'SELECT id, email, name, approval_status FROM core.users WHERE id=$1' },
    { domain: 'core', direction: 'read', d1Sql: 'SELECT id, email, name FROM users WHERE id=?',
      pgSql: 'SELECT id, email, name FROM core.users WHERE id=$1' },
    { domain: 'core', direction: 'write', d1Sql: 'UPDATE users SET approval_status=? WHERE id=?',
      pgSql: 'UPDATE core.users SET approval_status=$1 WHERE id=$2', locks: [userRowLock] },
    { domain: 'core', direction: 'read', d1Sql: 'SELECT COUNT(*) as cnt FROM alert_rules WHERE user_id=? AND is_active=1',
      pgSql: 'SELECT COUNT(*)::int as cnt FROM core.alert_rules WHERE user_id=$1::text AND is_active=1' },
    { domain: 'core', direction: 'write', d1Sql: 'INSERT INTO alert_rules (user_id, stock_id, rule_type, threshold) VALUES (?,?,?,?)',
      pgSql: 'INSERT INTO core.alert_rules (user_id, stock_id, rule_type, threshold) VALUES ($1::text,$2,$3,$4)', locks: [alertUserLock] },
    { domain: 'market', direction: 'read', d1Sql: `
    SELECT symbol, tag
    FROM (
      SELECT symbol, tag,
             ROW_NUMBER() OVER (
               PARTITION BY symbol
               ORDER BY date(as_of_date) DESC, tag ASC
             ) AS rn
      FROM finlab_taxonomy_tags
      WHERE tag_type='industry' AND source=?
    )
    WHERE rn=1
    ORDER BY symbol
  `,
      pgSql: `SELECT symbol, tag FROM (SELECT symbol, tag, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY as_of_date DESC, tag ASC) AS rn FROM market.finlab_taxonomy_tags WHERE tag_type='industry' AND source=$1) sub WHERE rn=1 ORDER BY symbol` },
    { domain: 'core', direction: 'read', d1Sql: 'SELECT id, in_current_watchlist FROM stocks WHERE symbol=?',
      pgSql: 'SELECT id, in_current_watchlist FROM core.stocks WHERE symbol=$1' },
    { domain: 'core', direction: 'write', d1Sql: 'UPDATE stocks SET in_current_watchlist=1, name=?, sector=? WHERE id=?',
      pgSql: 'UPDATE core.stocks SET in_current_watchlist=1, name=$1, sector=$2 WHERE id=$3', locks: [watchlistLock] },
    { domain: 'core', direction: 'write', d1Sql: 'INSERT INTO stocks (symbol, name, market, sector) VALUES (?,?,?,?) RETURNING id',
      pgSql: 'INSERT INTO core.stocks (symbol, name, market, sector) VALUES ($1,$2,$3,$4) RETURNING id', locks: [watchlistLock] },
    { domain: 'core', direction: 'write', d1Sql: 'UPDATE stocks SET in_current_watchlist=0 WHERE id=?',
      pgSql: 'UPDATE core.stocks SET in_current_watchlist=0 WHERE id=$1', locks: [watchlistLock] },
    { domain: 'core', direction: 'read', d1Sql: 'SELECT * FROM stocks WHERE id=?',
      pgSql: 'SELECT * FROM core.stocks WHERE id=$1' },
  ])

  registerPgSqlRegistry(
    wrapRegistryWithPgLockEvidenceRecorder(baseRegistry, TEST_FILE_REL, {
      recordPath: evidencePath,
      pg16Verified: true,
    }),
  )
})

after(async () => {
  registerPgSqlRegistry(previous)
  await raw?.end()
  if (SERVER_PG_URL) await server(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  if (tempDir) rmSync(tempDir, { recursive: true, force: true })
})

test('live PG16 records verified lock evidence for Worker daily routes & rejects unlocked writes', { skip: SKIP }, async () => {
  const env = await pgEnv()
  const jwt = await adminJwt(env)

  // 1. stocks.ts POST insert + DELETE remove-stock + POST reactivate (all under core:stocks:screener_watchlist)
  const r1 = await runWithDbRouting(env, 'card1028_stocks_post', () =>
    stocks.request('/', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ symbol: '2330', name: 'TSMC', market: 'TWSE', sector: 'Semiconductor' }),
    }, env),
  )
  assert.equal(r1.status, 201)
  const created = (await r1.json()) as { id: number }

  const rDel = await runWithDbRouting(env, 'card1028_stocks_delete', () =>
    stocks.request(`/${created.id}`, {
      method: 'DELETE',
      headers: { Authorization: `Bearer ${jwt}` },
    }, env),
  )
  assert.equal(rDel.status, 200)

  const rReactivate = await runWithDbRouting(env, 'card1028_stocks_reactivate', () =>
    stocks.request('/', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ symbol: '2330', name: 'TSMC', market: 'TWSE', sector: 'Semiconductor' }),
    }, env),
  )
  assert.equal(rReactivate.status, 201)

  // 2. auth.ts approve & status update (under core.users FOR UPDATE)
  await env.KV.put('approval:token:tok-1028', JSON.stringify({ userId: 42, action: 'pending' }))
  const rApprove = await runWithDbRouting(env, 'card1028_auth_approve', () =>
    auth.request('/admin/approve', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ token: 'tok-1028', action: 'approve' }),
    }, env),
  )
  assert.equal(rApprove.status, 200)

  // 3. other.ts alerts.post (under core:alert_rules:user:1)
  const rAlert = await runWithDbRouting(env, 'card1028_alerts_post', () =>
    alerts.request('/', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ stockId: 1, ruleType: 'price_above', threshold: 100 }),
    }, env),
  )
  assert.equal(rAlert.status, 201)

  // 4. localMaintenance.ts checkAlerts (under core:alert_rules:user:1)
  const realFetch = globalThis.fetch
  globalThis.fetch = (async () =>
    new Response(JSON.stringify({ quoteResponse: { result: [{ regularMarketPrice: 20 }] } }))) as typeof fetch
  try {
    await runWithDbRouting(env, 'card1028_check_alerts', () => checkAlerts(env))
  } finally {
    globalThis.fetch = realFetch
  }

  // 5. marketScreener.ts updateScreenerWatchlist (under core:stocks:screener_watchlist)
  await runWithDbRouting(env, 'card1028_screener_watchlist', () =>
    updateScreenerWatchlist(databaseForDataDomain(env, 'core'), [], new Set(), () => false),
  )

  // 6. Negative proof: executing locked SQL outside withDomainTransaction MUST throw pg_lock_required
  await assert.rejects(
    () =>
      runWithDbRouting(env, 'card1028_unlocked_red', () =>
        databaseForDataDomain(env, 'core').prepare('UPDATE stocks SET in_current_watchlist=0 WHERE id=?').bind(1).run(),
      ),
    (err: unknown) => err instanceof PgD1AdapterError && err.code === 'pg_lock_required',
  )

  const records = readFileSync(evidencePath, 'utf8')
    .trim()
    .split('\n')
    .filter(Boolean)
    .map((line) => JSON.parse(line))

  const verifiedWrites = records.filter((r) => r.direction === 'write' && r.lock_satisfied && r.in_tx)
  assert.ok(verifiedWrites.length >= 6, `Expected >= 6 verified PG16 write records, got ${verifiedWrites.length}`)
  const unlockedRed = records.filter((r) => r.direction === 'write' && !r.lock_satisfied && !r.in_tx)
  assert.ok(unlockedRed.length >= 1, 'Expected unlocked negative proof record with in_tx=false, lock_satisfied=false')
})
