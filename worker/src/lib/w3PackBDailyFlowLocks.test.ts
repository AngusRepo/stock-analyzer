/** Card #1010 r1: daily flows that were listed as deferred, on real PG16 with the locks the SQL rules require. */
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { after, before, test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain } from './dataDomainRegistry'
import { checkAlerts } from './localMaintenance'
import { updateScreenerWatchlist } from './marketScreener'
import { createStaticPgSqlRegistry, getActivePgSqlRegistry, registerPgSqlRegistry, runWithDbRouting } from './pgD1Adapter'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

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
    CREATE TABLE core.stocks(id bigint primary key, symbol text, market text, source text, pinned int, in_current_watchlist int);
    CREATE TABLE core.alert_rules(id bigint primary key, user_id text, stock_id bigint, rule_type text, threshold float8, is_active int, last_triggered text);
    CREATE TABLE core.alert_notifications(user_id text, alert_id bigint, stock_symbol text, rule_type text, threshold float8, triggered_price float8 CHECK (triggered_price < 1000));
    INSERT INTO core.stocks VALUES (1,'AAA','TWSE','screener',0,1)`)
  const watchlistLock = "pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))"
  entries = [
    { domain: 'core', direction: 'read', d1Sql: 'SELECT a.*, s.symbol, s.market FROM alert_rules a JOIN stocks s ON a.stock_id=s.id WHERE a.is_active=1',
      pgSql: 'SELECT a.*, s.symbol, s.market FROM core.alert_rules a JOIN core.stocks s ON a.stock_id=s.id WHERE a.is_active=1' },
    { domain: 'core', direction: 'write', d1Sql: "UPDATE alert_rules SET last_triggered=datetime('now'), is_active=0 WHERE id=?",
      pgSql: 'UPDATE core.alert_rules SET last_triggered=now()::text, is_active=0 WHERE id=$1',
      locks: ["pg_advisory_xact_lock(hashtextextended('core:alert_rules:user:' || $1::text, 0))"] },
    { domain: 'core', direction: 'write', d1Sql: `
        INSERT INTO alert_notifications
          (user_id, alert_id, stock_symbol, rule_type, threshold, triggered_price)
        VALUES (?,?,?,?,?,?)
      `,
      pgSql: 'INSERT INTO core.alert_notifications (user_id, alert_id, stock_symbol, rule_type, threshold, triggered_price) VALUES ($1,$2,$3,$4,$5,$6)' },
    { domain: 'core', direction: 'write', d1Sql: "UPDATE stocks SET in_current_watchlist=0 WHERE source='screener' AND COALESCE(pinned,0)=0",
      pgSql: "UPDATE core.stocks SET in_current_watchlist=0 WHERE source='screener' AND COALESCE(pinned,0)=0", locks: [watchlistLock] },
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
