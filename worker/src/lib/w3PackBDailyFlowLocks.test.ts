/** Card #1010 r1: daily flows that were listed as deferred, on real PG16 with the locks the SQL rules require. */
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { signJWT } from './auth'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import { checkAlerts } from './localMaintenance'
import { updateScreenerWatchlist } from './marketScreener'
import { createStaticPgSqlRegistry, getActivePgSqlRegistry, registerPgSqlRegistry, runWithDbRouting } from './pgD1Adapter'
import { createMemoryKV } from './sqliteTestHarness.testSupport'
import { auth } from '../routes/auth'
import { alerts } from '../routes/other'
import { stocks } from '../routes/stocks'

const SERVER_PG_URL = process.env.PG16_TEST_URL || ''
const SKIP = !SERVER_PG_URL && process.env.CI !== 'true' && process.env.REQUIRE_LIVE_PG_TESTS !== '1'
const TEST_DB = `sv_test_1010_daily_${process.pid}`
const LIVE = SERVER_PG_URL ? Object.assign(new URL(SERVER_PG_URL), { pathname: `/${TEST_DB}` }).toString() : ''

async function connect(url: string): Promise<any> {
  const pgMod = await import('pg') as any
  const client = new (pgMod.Client ?? pgMod.default.Client)({ connectionString: url })
  await client.connect()
  return client
}
async function server(sql: string): Promise<void> {
  const client = await connect(SERVER_PG_URL)
  try { await client.query(sql) } finally { await client.end() }
}
async function pgEnv(): Promise<Bindings> {
  const KV = createMemoryKV()
  for (const domain of DATA_DOMAINS) await KV.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'pg_only' }))
  const poison = { prepare: (sql: string) => { throw new Error(`unexpected_d1:${sql.slice(0, 40)}`) } }
  return { DB: poison, CORE_DB: poison, MARKET_DB: poison, LEARNING_DB: poison, OPS_DB: poison, EXECUTION_DB: poison,
    PAPER_DB: poison, RESEARCH_DB: poison, MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','), MULTI_D1_STRICT: 'true',
    JWT_SECRET: 'test-jwt-secret-card-1010',
    KV, HYPERDRIVE: { connectionString: LIVE } } as unknown as Bindings
}

let raw: any
let entries: any[] = []
const previous = getActivePgSqlRegistry()
before(async () => {
  if (SKIP) return
  if (!SERVER_PG_URL) throw new Error('PG16_TEST_URL is required when CI=true')
  await server(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
  await server(`CREATE DATABASE ${TEST_DB}`)
  raw = await connect(LIVE)
  await raw.query(`CREATE SCHEMA core;
    CREATE SCHEMA market;
    CREATE TABLE core.users(id bigint primary key, email text, name text, approval_status text);
    CREATE TABLE core.stocks(id bigserial primary key, symbol text unique, name text, market text, sector text, source text default 'manual', pinned int default 0, in_current_watchlist int default 1);
    CREATE TABLE core.alert_rules(id bigserial primary key, user_id text, stock_id bigint, rule_type text, threshold float8, is_active int default 1, last_triggered text);
    CREATE TABLE core.alert_notifications(user_id text, alert_id bigint, stock_symbol text, rule_type text, threshold float8, triggered_price float8 CHECK (triggered_price < 1000));
    CREATE TABLE market.finlab_taxonomy_tags(symbol text, tag text, tag_type text, source text, as_of_date text);
    INSERT INTO core.stocks(id, symbol, name, market, sector, source, pinned, in_current_watchlist) VALUES (1,'AAA','Alpha','TWSE','Tech','screener',0,1);
    SELECT setval(pg_get_serial_sequence('core.stocks','id'), 10);
    INSERT INTO market.finlab_taxonomy_tags VALUES ('2330','半導體業','industry','finlab.security_categories','2026-12-26')`)
  const watchlistLock = "pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))"
  const alertUserLock = "pg_advisory_xact_lock(hashtextextended('core:alert_rules:user:' || $1::text, 0))"
  const userRowLock = 'SELECT id, email, name, approval_status FROM core.users WHERE id = $1 FOR UPDATE'
  entries = [
    { domain: 'core', direction: 'read', d1Sql: 'SELECT a.*, s.symbol, s.market FROM alert_rules a JOIN stocks s ON a.stock_id=s.id WHERE a.is_active=1',
      pgSql: 'SELECT a.*, s.symbol, s.market FROM core.alert_rules a JOIN core.stocks s ON a.stock_id=s.id WHERE a.is_active=1' },
    { domain: 'core', direction: 'write', d1Sql: "UPDATE alert_rules SET last_triggered=datetime('now'), is_active=0 WHERE id=?",
      pgSql: 'UPDATE core.alert_rules SET last_triggered=now()::text, is_active=0 WHERE id=$1',
      locks: [alertUserLock] },
    { domain: 'core', direction: 'write', d1Sql: `
        INSERT INTO alert_notifications
          (user_id, alert_id, stock_symbol, rule_type, threshold, triggered_price)
        VALUES (?,?,?,?,?,?)
      `,
      pgSql: 'INSERT INTO core.alert_notifications (user_id, alert_id, stock_symbol, rule_type, threshold, triggered_price) VALUES ($1,$2,$3,$4,$5,$6)' },
    { domain: 'core', direction: 'write', d1Sql: "UPDATE stocks SET in_current_watchlist=0 WHERE source='screener' AND COALESCE(pinned,0)=0",
      pgSql: "UPDATE core.stocks SET in_current_watchlist=0 WHERE source='screener' AND COALESCE(pinned,0)=0", locks: [watchlistLock] },
    // SA #2: auth.ts (/admin/approve + /admin/users/:userId/status)
    { domain: 'core', direction: 'read', d1Sql: 'SELECT id, email, name, approval_status FROM users WHERE id=?',
      pgSql: 'SELECT id, email, name, approval_status FROM core.users WHERE id=$1' },
    { domain: 'core', direction: 'read', d1Sql: 'SELECT id, email, name FROM users WHERE id=?',
      pgSql: 'SELECT id, email, name FROM core.users WHERE id=$1' },
    { domain: 'core', direction: 'write', d1Sql: 'UPDATE users SET approval_status=? WHERE id=?',
      pgSql: 'UPDATE core.users SET approval_status=$1 WHERE id=$2', locks: [userRowLock] },
    // SA #2: other.ts (alerts.post)
    { domain: 'core', direction: 'read', d1Sql: 'SELECT COUNT(*) as cnt FROM alert_rules WHERE user_id=? AND is_active=1',
      pgSql: 'SELECT COUNT(*)::int as cnt FROM core.alert_rules WHERE user_id=$1::text AND is_active=1' },
    { domain: 'core', direction: 'write', d1Sql: 'INSERT INTO alert_rules (user_id, stock_id, rule_type, threshold) VALUES (?,?,?,?)',
      pgSql: 'INSERT INTO core.alert_rules (user_id, stock_id, rule_type, threshold) VALUES ($1::text,$2,$3,$4)', locks: [alertUserLock] },
    // SA #2: stocks.ts (stocks.post)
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
  ]
  registerPgSqlRegistry(createStaticPgSqlRegistry(entries))
})
after(async () => {
  registerPgSqlRegistry(previous)
  await raw?.end()
  if (SERVER_PG_URL) await server(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`)
})

async function runAlerts(price: number): Promise<{ active: number; notes: number }> {
  await raw.query(`TRUNCATE core.alert_rules, core.alert_notifications;
    INSERT INTO core.alert_rules VALUES (7,'u1',1,'price_above',10,1,NULL)`)
  const realFetch = globalThis.fetch
  globalThis.fetch = (async () => new Response(JSON.stringify({ quoteResponse: { result: [{ regularMarketPrice: price }] } }))) as typeof fetch
  try {
    const env = await pgEnv()
    await runWithDbRouting(env, 'test_alerts', () => checkAlerts(env))
  } finally { globalThis.fetch = realFetch }
  return {
    active: Number((await raw.query('SELECT is_active FROM core.alert_rules')).rows[0].is_active),
    notes: Number((await raw.query('SELECT count(*) n FROM core.alert_notifications')).rows[0].n),
  }
}

test('checkAlerts on PG closes the alert and writes the notification under the user lock', { skip: SKIP }, async () => {
  assert.deepEqual(await runAlerts(20), { active: 0, notes: 1 })
})

test('checkAlerts on PG keeps the alert active when the notification write fails', { skip: SKIP }, async () => {
  assert.deepEqual(await runAlerts(2000), { active: 1, notes: 0 })
})

test('checkAlerts on PG keeps the alert active when the notification SQL has no PG entry', { skip: SKIP }, async () => {
  registerPgSqlRegistry(createStaticPgSqlRegistry(entries.filter((entry) => !entry.d1Sql.includes('alert_notifications'))))
  try { assert.deepEqual(await runAlerts(20), { active: 1, notes: 0 }) }
  finally { registerPgSqlRegistry(createStaticPgSqlRegistry(entries)) }
})

test('screener watchlist rotation retries a PG lock timeout instead of giving up', { skip: SKIP }, async () => {
  const holder = await connect(LIVE)
  await holder.query('BEGIN')
  await holder.query("SELECT pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))")
  const release = new Promise<void>((resolve) => setTimeout(() => { void holder.query('ROLLBACK').then(() => resolve()) }, 5_500))
  try {
    const env = await pgEnv()
    await runWithDbRouting(env, 'test_watchlist', () =>
      updateScreenerWatchlist(databaseForDataDomain(env, 'core'), [], new Set(), () => false))
    assert.equal(Number((await raw.query('SELECT in_current_watchlist w FROM core.stocks')).rows[0].w), 0)
  } finally { await release; await holder.end() }
})

test('the screener does not swallow a watchlist lock timeout, and the PIT residual batch holds its run lock', () => {
  const read = (file: string) => readFileSync(new URL(file, import.meta.url), 'utf8')
  assert.match(read('./marketScreener.ts'), /Watchlist update failed:', e\)\n\s+if \(isPgRetryableLockError\(e\)\) throw e/)
  assert.match(read('./localMaintenance.ts'), /advisoryLock\('core', `core:alert_rules:user:\$\{alert\.user_id\}`\)/)
  assert.match(read('./allocatorEvFeatureArchive.ts'), /advisoryLock\('ops', `ops:artifact_hard_ref:\$\{artifactId\}`\)\], \(\) => ops\.batch\(/)
  assert.match(read('./pitResidualFunnelEnrichment.ts'),
    /withDomainTransaction\(opsDb, 'ops',\s+\[advisoryLock\('ops', `ops:pit_residual_funnel_enrichment:\$\{canonical\.run_id\}`\)\], \(\) => opsDb\.batch\(statements\)\)/)
})

async function adminJwt(env: Bindings): Promise<string> {
  return signJWT(
    { sub: 1, email: 'admin@stockvision.test', name: 'Admin', role: 'admin', exp: Math.floor(Date.now() / 1000) + 3600 },
    env.JWT_SECRET,
  )
}

test('SA #2: auth.ts /admin/approve and /admin/users/:userId/status hold core.users FOR UPDATE lock on PG', { skip: SKIP }, async () => {
  await raw.query(`TRUNCATE core.users; INSERT INTO core.users VALUES (42,'u42@test.dev','User 42','pending')`)
  const env = await pgEnv()
  const jwt = await adminJwt(env)
  await env.KV.put('approval:token:tok-42', JSON.stringify({ userId: 42, action: 'pending' }))
  const res1 = await runWithDbRouting(env, 'test_auth_approve', () =>
    auth.request('/admin/approve', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ token: 'tok-42', action: 'approve' }),
    }, env))
  assert.equal(res1.status, 200)
  assert.equal((await raw.query('SELECT approval_status FROM core.users WHERE id=42')).rows[0].approval_status, 'approved')

  // Missing user returns 404 (requireRow: false avoids pg_lock_row_missing)
  await env.KV.put('approval:token:tok-999', JSON.stringify({ userId: 999, action: 'pending' }))
  const resMissing = await runWithDbRouting(env, 'test_auth_approve_missing', () =>
    auth.request('/admin/approve', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ token: 'tok-999', action: 'approve' }),
    }, env))
  assert.equal(resMissing.status, 404)

  // Direct status update also holds FOR UPDATE lock
  const res2 = await runWithDbRouting(env, 'test_auth_status', () =>
    auth.request('/admin/users/42/status', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ status: 'rejected' }),
    }, env))
  assert.equal(res2.status, 200)
  assert.equal((await raw.query('SELECT approval_status FROM core.users WHERE id=42')).rows[0].approval_status, 'rejected')
})

test('SA #2: other.ts alerts.post holds core:alert_rules:user:<id> lock and enforces 20-alert quota on PG', { skip: SKIP }, async () => {
  await raw.query('TRUNCATE core.alert_rules')
  const env = await pgEnv()
  const jwt = await adminJwt(env)
  const res = await runWithDbRouting(env, 'test_alerts_create', () =>
    alerts.request('/', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ stockId: 1, ruleType: 'price_above', threshold: 100 }),
    }, env))
  assert.equal(res.status, 201)
  assert.equal(Number((await raw.query("SELECT count(*) n FROM core.alert_rules WHERE user_id='1' AND is_active=1")).rows[0].n), 1)

  // Fill to 20 active alerts and confirm quota rejection
  for (let i = 2; i <= 20; i += 1) {
    await raw.query("INSERT INTO core.alert_rules (user_id, stock_id, rule_type, threshold, is_active) VALUES ('1', 1, 'price_above', $1, 1)", [100 + i])
  }
  const resFull = await runWithDbRouting(env, 'test_alerts_quota', () =>
    alerts.request('/', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ stockId: 1, ruleType: 'price_above', threshold: 999 }),
    }, env))
  assert.equal(resFull.status, 400)
})

test('SA #2: stocks.ts stocks.post holds core:stocks:screener_watchlist lock on PG (insert, reactivate, 409, delete)', { skip: SKIP }, async () => {
  await raw.query("DELETE FROM core.stocks WHERE symbol IN ('2330','2317')")
  const env = await pgEnv()
  const jwt = await adminJwt(env)
  const resInsert = await runWithDbRouting(env, 'test_stocks_insert', () =>
    stocks.request('/', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ symbol: '2330', name: '台積電', market: 'TWSE' }),
    }, env))
  assert.equal(resInsert.status, 201)
  const inserted = await resInsert.json() as any
  assert.equal(inserted.symbol, '2330')
  assert.equal(inserted.sector, '半導體業')

  // Duplicate active stock -> 409
  const resDup = await runWithDbRouting(env, 'test_stocks_dup', () =>
    stocks.request('/', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ symbol: '2330', name: '台積電', market: 'TWSE' }),
    }, env))
  assert.equal(resDup.status, 409)

  // Inactive stock -> reactivate (201)
  await raw.query("UPDATE core.stocks SET in_current_watchlist=0 WHERE symbol='2330'")
  const resReactivate = await runWithDbRouting(env, 'test_stocks_reactivate', () =>
    stocks.request('/', {
      method: 'POST',
      headers: { Authorization: `Bearer ${jwt}`, 'Content-Type': 'application/json' },
      body: JSON.stringify({ symbol: '2330', name: '台積電新名', market: 'TWSE' }),
    }, env))
  assert.equal(resReactivate.status, 201)
  assert.equal((await raw.query("SELECT name FROM core.stocks WHERE symbol='2330'")).rows[0].name, '台積電新名')

  // Admin removes the stock again: same watchlist lock rule as the add
  const resDelete = await runWithDbRouting(env, 'test_stocks_delete', () =>
    stocks.request(`/${inserted.id}`, { method: 'DELETE', headers: { Authorization: `Bearer ${jwt}` } }, env))
  assert.equal(resDelete.status, 200)
  assert.equal(Number((await raw.query("SELECT in_current_watchlist w FROM core.stocks WHERE symbol='2330'")).rows[0].w), 0)
})
