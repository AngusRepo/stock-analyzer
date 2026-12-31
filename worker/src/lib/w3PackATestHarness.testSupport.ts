/**
 * Shared live PG16 schema, strict F11-locked PG SQL registry, and fault-injection helpers
 * for Card #1009 (W3 Pack A: stop-loss, buy intent, accounting, daily plan — 10 files).
 */
import assert from 'node:assert/strict'
import type { Bindings } from '../types'
import { DATA_DOMAINS, type DataDomain } from './dataDomainRegistry'
import {
  sqlSha8,
  type PgClientFactory,
  type PgClientLike,
  type PgQueryConfigLike,
  type PgRawQueryResult,
  type PgResolvedSql,
  type PgSqlRegistryLookup,
} from './pgD1Adapter'
import { PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL } from './pendingBuyStore'
import { PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL } from './pgDomainTransaction'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

export const SERVER_PG_URL = process.env.PG16_TEST_URL || ''
export const REQUIRE_LIVE_PG = process.env.CI === 'true' || process.env.REQUIRE_LIVE_PG_TESTS === '1'
export const SKIP_LIVE_PG = !SERVER_PG_URL && !REQUIRE_LIVE_PG

export function makeLivePgUrl(dbName: string): string {
  if (!SERVER_PG_URL) return ''
  return Object.assign(new URL(SERVER_PG_URL), { pathname: `/${dbName}` }).toString()
}

export interface PgTestClient extends PgClientLike {
  query(config: string | PgQueryConfigLike, values?: unknown[]): Promise<PgRawQueryResult>
}

export async function openPgClient(url: string): Promise<PgTestClient> {
  const mod = await import('pg')
  const Client = (mod as any).Client ?? (mod as any).default?.Client
  const client = new Client({ connectionString: url })
  await client.connect()
  return client
}

export async function setupIsolatedPgTestDb(dbName: string): Promise<void> {
  if (REQUIRE_LIVE_PG && !SERVER_PG_URL) {
    throw new Error('PG16_TEST_URL is required when CI=true (SPEC §4.1 #6: PG tests must never skip in CI)')
  }
  if (!SERVER_PG_URL) return
  assert.match(dbName, /^sv_test_[a-z0-9_]+$/, `test DB name must match ^sv_test_[a-z0-9_]+$: ${dbName}`)
  const server = await openPgClient(SERVER_PG_URL)
  try {
    await server.query(`DROP DATABASE IF EXISTS ${dbName} WITH (FORCE)`)
    await server.query(`CREATE DATABASE ${dbName} ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0`)
  } finally {
    await server.end()
  }
  const db = await openPgClient(makeLivePgUrl(dbName))
  try {
    await db.query(
      'CREATE TABLE IF NOT EXISTS public._sv_parity_test_db_marker (id INT PRIMARY KEY DEFAULT 1, created_at TIMESTAMPTZ DEFAULT now())',
    )
    await db.query('INSERT INTO public._sv_parity_test_db_marker (id) VALUES (1) ON CONFLICT DO NOTHING')
  } finally {
    await db.end()
  }
}

export async function dropIsolatedPgTestDb(dbName: string): Promise<void> {
  if (!SERVER_PG_URL) return
  const server = await openPgClient(SERVER_PG_URL)
  try {
    await server.query(`DROP DATABASE IF EXISTS ${dbName} WITH (FORCE)`)
  } finally {
    await server.end()
  }
}

/**
 * Full PG16 DDL for Paper + supporting Core/Market/Ops/Execution/Learning tables
 * needed by all 10 Pack A production files and all 4 end-to-end production exit flows.
 */
export async function createPackAPgSchemas(client: PgClientLike): Promise<void> {
  await client.query(`
    CREATE SCHEMA IF NOT EXISTS paper;
    CREATE SCHEMA IF NOT EXISTS core;
    CREATE SCHEMA IF NOT EXISTS market;
    CREATE SCHEMA IF NOT EXISTS ops;
    CREATE SCHEMA IF NOT EXISTS execution;
    CREATE SCHEMA IF NOT EXISTS learning;
    CREATE SCHEMA IF NOT EXISTS research;
    CREATE SCHEMA IF NOT EXISTS sv_compat;
    CREATE OR REPLACE FUNCTION sv_compat.sqlite_date(raw TEXT) RETURNS TEXT LANGUAGE SQL IMMUTABLE AS $$
      SELECT CASE WHEN raw IS NULL THEN NULL ELSE left(raw, 10) END
    $$;

    -- ── paper domain ──
    CREATE TABLE IF NOT EXISTS paper.l4_portfolio_head_v1 (
      account_id BIGINT PRIMARY KEY,
      plan_id TEXT
    );
    CREATE TABLE IF NOT EXISTS paper.l4_portfolio_plans_v1 (
      plan_id TEXT PRIMARY KEY,
      account_id BIGINT NOT NULL DEFAULT 1,
      signal_date TEXT NOT NULL,
      policy_identity TEXT NOT NULL,
      activated BIGINT NOT NULL DEFAULT 0,
      allocation_snapshot_id TEXT,
      payload_json TEXT NOT NULL,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    );
    CREATE TABLE IF NOT EXISTS paper.paper_accounts (
      id BIGINT PRIMARY KEY,
      name TEXT DEFAULT 'main',
      cash DOUBLE PRECISION NOT NULL,
      initial_cash DOUBLE PRECISION NOT NULL DEFAULT 1000000,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      updated_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    );
    CREATE TABLE IF NOT EXISTS paper.paper_positions (
      account_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      shares BIGINT NOT NULL,
      avg_cost DOUBLE PRECISION NOT NULL,
      entry_price DOUBLE PRECISION,
      entry_date TEXT,
      initial_stop DOUBLE PRECISION,
      trailing_stop DOUBLE PRECISION,
      highest_since_entry DOUBLE PRECISION,
      stop_multiplier DOUBLE PRECISION DEFAULT 2.0,
      tp1_price DOUBLE PRECISION,
      tp2_price DOUBLE PRECISION,
      tp1_hit BIGINT DEFAULT 0,
      original_shares BIGINT,
      trade_lifecycle_json TEXT,
      updated_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      PRIMARY KEY (account_id, symbol)
    );
    CREATE TABLE IF NOT EXISTS paper.paper_orders (
      id BIGSERIAL PRIMARY KEY,
      account_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL DEFAULT '',
      side TEXT NOT NULL,
      shares BIGINT NOT NULL,
      price DOUBLE PRECISION NOT NULL,
      commission DOUBLE PRECISION NOT NULL DEFAULT 0,
      tax DOUBLE PRECISION NOT NULL DEFAULT 0,
      total_cost DOUBLE PRECISION NOT NULL,
      source TEXT NOT NULL DEFAULT 'test',
      signal TEXT,
      confidence DOUBLE PRECISION,
      note TEXT,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    );
    CREATE TABLE IF NOT EXISTS paper.paper_settlements (
      id BIGSERIAL PRIMARY KEY,
      account_id BIGINT NOT NULL,
      order_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      side TEXT NOT NULL,
      amount DOUBLE PRECISION NOT NULL,
      trade_date TEXT NOT NULL,
      settlement_date TEXT NOT NULL,
      settled BIGINT NOT NULL DEFAULT 0,
      settled_at TEXT
    );
    CREATE TABLE IF NOT EXISTS paper.paper_order_intents (
      intent_key TEXT PRIMARY KEY,
      account_id BIGINT NOT NULL,
      trade_date TEXT NOT NULL,
      symbol TEXT NOT NULL,
      side TEXT NOT NULL,
      source TEXT NOT NULL,
      status TEXT NOT NULL,
      order_id BIGINT,
      error_message TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS paper.paper_exit_intents (
      intent_key TEXT PRIMARY KEY,
      account_id BIGINT NOT NULL DEFAULT 1,
      trade_date TEXT NOT NULL,
      symbol TEXT NOT NULL,
      state TEXT NOT NULL DEFAULT 'PENDING',
      created_at TEXT,
      updated_at TEXT
    );
    CREATE TABLE IF NOT EXISTS paper.paper_execution_events (
      id BIGSERIAL PRIMARY KEY,
      account_id BIGINT NOT NULL DEFAULT 1,
      trade_date TEXT NOT NULL,
      symbol TEXT,
      side TEXT,
      event_type TEXT NOT NULL,
      status TEXT NOT NULL,
      reason TEXT,
      detail_json TEXT,
      order_id BIGINT,
      pending_run_id BIGINT,
      source TEXT,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    );
    CREATE TABLE IF NOT EXISTS paper.exit_shadow_log (
      id BIGSERIAL PRIMARY KEY,
      ts TEXT,
      date TEXT,
      caller TEXT,
      symbol TEXT,
      regime TEXT,
      actual_action TEXT,
      actual_reason TEXT,
      hypothetical_order TEXT,
      hypothetical_mult TEXT
    );
    CREATE TABLE IF NOT EXISTS paper.paper_corporate_sessions_v1 (
      account_id BIGINT NOT NULL,
      session_date TEXT NOT NULL,
      source_checksum TEXT NOT NULL,
      processed_at TEXT NOT NULL,
      PRIMARY KEY (account_id, session_date)
    );
    CREATE TABLE IF NOT EXISTS paper.paper_corporate_entitlements_v1 (
      account_id BIGINT NOT NULL,
      action_id TEXT NOT NULL,
      symbol TEXT NOT NULL,
      kind TEXT NOT NULL,
      ex_date TEXT NOT NULL,
      eligible_shares BIGINT NOT NULL DEFAULT 0,
      cash_due DOUBLE PRECISION NOT NULL DEFAULT 0,
      shares_due DOUBLE PRECISION NOT NULL DEFAULT 0,
      share_cost_basis DOUBLE PRECISION NOT NULL DEFAULT 0,
      payable_date TEXT,
      terms_json TEXT NOT NULL,
      source_checksum TEXT NOT NULL,
      recognized_at TEXT NOT NULL,
      whole_shares_due BIGINT NOT NULL DEFAULT 0,
      fractional_treatment TEXT,
      cash_rounding TEXT,
      position_basis_json TEXT,
      rights_json TEXT,
      settled BIGINT NOT NULL DEFAULT 0,
      settled_at TEXT,
      PRIMARY KEY (account_id, action_id)
    );
    CREATE TABLE IF NOT EXISTS paper.paper_daily_snapshots (
      account_id BIGINT NOT NULL,
      date TEXT NOT NULL,
      cash DOUBLE PRECISION NOT NULL,
      positions_value DOUBLE PRECISION NOT NULL,
      total_value DOUBLE PRECISION NOT NULL,
      pnl DOUBLE PRECISION NOT NULL,
      pnl_pct DOUBLE PRECISION NOT NULL,
      benchmark_value DOUBLE PRECISION,
      twii_value DOUBLE PRECISION,
      max_drawdown_to_date DOUBLE PRECISION,
      sharpe_30d DOUBLE PRECISION,
      sortino_30d DOUBLE PRECISION,
      calmar DOUBLE PRECISION,
      cagr DOUBLE PRECISION,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      PRIMARY KEY (account_id, date)
    );
    CREATE TABLE IF NOT EXISTS paper.paper_daily_plan_reviews_v1 (
      account_id BIGINT NOT NULL,
      trade_date TEXT NOT NULL,
      checksum TEXT NOT NULL,
      plan_id TEXT NOT NULL,
      previous_hash TEXT,
      revision BIGINT NOT NULL,
      payload_json TEXT NOT NULL,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      PRIMARY KEY (account_id, trade_date, checksum)
    );
    CREATE TABLE IF NOT EXISTS paper.paper_daily_plan_heads_v1 (
      account_id BIGINT NOT NULL,
      trade_date TEXT NOT NULL,
      checksum TEXT NOT NULL,
      plan_id TEXT NOT NULL,
      updated_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      PRIMARY KEY (account_id, trade_date)
    );
    CREATE TABLE IF NOT EXISTS paper.l4_replan_outbox_v1 (
      request_id TEXT PRIMARY KEY,
      source_plan_id TEXT NOT NULL,
      request_json TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'pending',
      result_plan_id TEXT,
      attempts BIGINT NOT NULL DEFAULT 0,
      last_error TEXT,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    );
    CREATE TABLE IF NOT EXISTS paper.pending_buy_runs (
      id BIGSERIAL PRIMARY KEY,
      trade_date TEXT NOT NULL,
      source_reco_date TEXT,
      status TEXT NOT NULL,
      debate_status TEXT NOT NULL,
      candidate_count BIGINT NOT NULL DEFAULT 0,
      error_message TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS paper.pending_buy_items (
      id BIGSERIAL PRIMARY KEY,
      run_id BIGINT NOT NULL,
      symbol TEXT NOT NULL,
      name TEXT NOT NULL,
      signal TEXT NOT NULL,
      confidence DOUBLE PRECISION NOT NULL,
      ml_entry_price DOUBLE PRECISION NOT NULL,
      ml_stop_loss DOUBLE PRECISION,
      ml_target1 DOUBLE PRECISION,
      ml_target2 DOUBLE PRECISION,
      reason TEXT,
      watch_points_json TEXT,
      debate_verdict TEXT,
      debate_status TEXT,
      execution_status TEXT,
      risk_pct DOUBLE PRECISION,
      kelly_pct DOUBLE PRECISION,
      chip_score DOUBLE PRECISION,
      tech_score DOUBLE PRECISION,
      ml_score DOUBLE PRECISION,
      score DOUBLE PRECISION,
      source TEXT,
      original_entry DOUBLE PRECISION,
      retry_count BIGINT,
      debate_turns_json TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS paper.paper_p5_rearms_v1 (
      id BIGSERIAL PRIMARY KEY,
      request_id TEXT NOT NULL UNIQUE,
      account_id BIGINT NOT NULL,
      cutoff_sell_id BIGINT NOT NULL,
      last_order_id BIGINT NOT NULL,
      previous_rearm_id BIGINT NOT NULL,
      incident_ref TEXT NOT NULL,
      repair_version TEXT NOT NULL,
      validation_ref TEXT NOT NULL,
      validation_sha256 TEXT NOT NULL,
      approved_by TEXT NOT NULL,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    );
    CREATE TABLE IF NOT EXISTS paper.paper_rotation_audit_v1 (
      account_id BIGINT NOT NULL,
      sell_order_id BIGINT NOT NULL,
      trade_date TEXT NOT NULL,
      status TEXT NOT NULL,
      payload_json TEXT NOT NULL,
      PRIMARY KEY (account_id, sell_order_id)
    );
    CREATE TABLE IF NOT EXISTS paper.paper_order_sizing_v1 (
      order_id BIGINT PRIMARY KEY,
      portfolio_value DOUBLE PRECISION NOT NULL
    );
    CREATE TABLE IF NOT EXISTS paper.paper_intraday_nav_risk_v1 (
      account_id BIGINT NOT NULL,
      trade_date TEXT NOT NULL,
      peak_nav DOUBLE PRECISION NOT NULL,
      last_nav DOUBLE PRECISION NOT NULL,
      halted BIGINT NOT NULL DEFAULT 0,
      updated_at TEXT NOT NULL,
      PRIMARY KEY (account_id, trade_date)
    );

    -- ── core domain ──
    CREATE TABLE IF NOT EXISTS core.stocks (
      id BIGINT PRIMARY KEY,
      symbol TEXT NOT NULL UNIQUE,
      name TEXT NOT NULL DEFAULT '',
      market TEXT DEFAULT 'TWSE',
      listing_market TEXT DEFAULT 'TWSE',
      sector TEXT DEFAULT 'Semiconductor',
      in_current_watchlist BIGINT DEFAULT 1
    );
    CREATE TABLE IF NOT EXISTS core.daily_recommendations (
      id BIGSERIAL PRIMARY KEY,
      date TEXT NOT NULL,
      symbol TEXT NOT NULL,
      signal TEXT,
      confidence DOUBLE PRECISION,
      score_components TEXT
    );
    CREATE TABLE IF NOT EXISTS core.market_risk (
      date TEXT PRIMARY KEY,
      vix DOUBLE PRECISION,
      twii_close DOUBLE PRECISION,
      twii_vol20 DOUBLE PRECISION,
      twii_bias DOUBLE PRECISION,
      foreign_consecutive_sell BIGINT,
      foreign_net_5d DOUBLE PRECISION,
      margin_ratio DOUBLE PRECISION,
      adl_trend TEXT,
      bull_alignment_pct DOUBLE PRECISION,
      risk_score DOUBLE PRECISION,
      risk_level TEXT
    );
    CREATE TABLE IF NOT EXISTS core.market_risk_quality_v1 (
      date TEXT PRIMARY KEY,
      schema_version TEXT,
      status TEXT,
      score DOUBLE PRECISION,
      json TEXT,
      checksum TEXT,
      updated_at TEXT
    );
    CREATE TABLE IF NOT EXISTS core.market_risk_stress_v2 (
      date TEXT PRIMARY KEY,
      schema_version TEXT,
      status TEXT,
      score DOUBLE PRECISION,
      calibrated_score DOUBLE PRECISION,
      level TEXT,
      quality_checksum TEXT,
      json TEXT,
      checksum TEXT,
      updated_at TEXT
    );
    CREATE TABLE IF NOT EXISTS core.canonical_trading_restrictions (
      id BIGSERIAL PRIMARY KEY,
      symbol TEXT NOT NULL,
      trade_date TEXT NOT NULL,
      restriction_type TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'active',
      effective_from TEXT,
      effective_to TEXT,
      source TEXT,
      detail_json TEXT,
      updated_at TEXT
    );

    -- ── market domain ──
    CREATE TABLE IF NOT EXISTS market.stock_prices (
      stock_id BIGINT NOT NULL,
      date TEXT NOT NULL,
      open DOUBLE PRECISION,
      high DOUBLE PRECISION,
      low DOUBLE PRECISION,
      close DOUBLE PRECISION,
      avg_price DOUBLE PRECISION,
      volume BIGINT,
      PRIMARY KEY (stock_id, date)
    );
    CREATE TABLE IF NOT EXISTS market.technical_indicators (
      stock_id BIGINT NOT NULL,
      date TEXT NOT NULL,
      atr14 DOUBLE PRECISION,
      rsi14 DOUBLE PRECISION,
      obv_temperature_60 DOUBLE PRECISION,
      adaptive_rsi_upper_50 DOUBLE PRECISION,
      PRIMARY KEY (stock_id, date)
    );
    CREATE TABLE IF NOT EXISTS market.market_breadth (
      date TEXT PRIMARY KEY,
      advance_ratio DOUBLE PRECISION,
      bull_alignment_pct DOUBLE PRECISION
    );
    CREATE TABLE IF NOT EXISTS market.market_regime_factor_packets (
      date TEXT PRIMARY KEY,
      schema_version TEXT,
      score DOUBLE PRECISION,
      level TEXT,
      factor_json TEXT,
      contribution_json TEXT,
      source_json TEXT,
      freshness_json TEXT,
      missing_reason_json TEXT,
      lineage_json TEXT,
      generated_at TEXT
    );
    CREATE TABLE IF NOT EXISTS market.canonical_intraday_1m (
      symbol TEXT NOT NULL,
      trade_date TEXT NOT NULL,
      bar_time TEXT NOT NULL,
      open DOUBLE PRECISION,
      high DOUBLE PRECISION,
      low DOUBLE PRECISION,
      close DOUBLE PRECISION,
      volume BIGINT,
      PRIMARY KEY (symbol, trade_date, bar_time)
    );

    -- ── ops domain ──
    CREATE TABLE IF NOT EXISTS ops.maintenance_task_leases (
      lease_group TEXT PRIMARY KEY,
      task_name TEXT NOT NULL,
      owner_id TEXT NOT NULL,
      lease_expires_at TEXT NOT NULL,
      acquired_at TEXT NOT NULL,
      heartbeat_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS ops.system_logs (
      id BIGSERIAL PRIMARY KEY,
      level TEXT NOT NULL,
      cron_name TEXT NOT NULL,
      message TEXT NOT NULL,
      meta TEXT,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    );
    CREATE TABLE IF NOT EXISTS ops.run_artifacts (
      artifact_id TEXT PRIMARY KEY,
      retention_class TEXT NOT NULL DEFAULT 'canonical_execution',
      business_date TEXT NOT NULL,
      domain TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'ready',
      producer_run_id TEXT NOT NULL DEFAULT 'test',
      canonical_run_id TEXT,
      r2_key TEXT NOT NULL DEFAULT '',
      checksum TEXT NOT NULL DEFAULT '',
      schema_version TEXT NOT NULL DEFAULT 'v1',
      row_count BIGINT NOT NULL DEFAULT 0,
      byte_size BIGINT NOT NULL DEFAULT 0,
      retain_until TEXT,
      pinned BIGINT NOT NULL DEFAULT 0,
      legal_hold BIGINT NOT NULL DEFAULT 0,
      checksum_verified_at TEXT,
      payload_deleted_at TEXT,
      hard_ref_count BIGINT DEFAULT 0,
      metadata_json TEXT NOT NULL DEFAULT '{}',
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      updated_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    );
    CREATE TABLE IF NOT EXISTS ops.artifact_deletion_claims_v1 (
      artifact_id TEXT PRIMARY KEY,
      r2_key TEXT,
      checksum TEXT,
      status TEXT,
      lease_until TEXT,
      next_attempt_at TEXT,
      claimed_at TEXT
    );
    CREATE TABLE IF NOT EXISTS ops.artifact_hard_references (
      id BIGSERIAL PRIMARY KEY,
      artifact_id TEXT NOT NULL,
      ref_kind TEXT NOT NULL,
      ref_key TEXT NOT NULL,
      active BIGINT NOT NULL DEFAULT 1,
      released_at TEXT,
      created_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      updated_at TEXT DEFAULT to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
      UNIQUE (artifact_id, ref_kind, ref_key)
    );

    -- ── execution domain ──
    CREATE TABLE IF NOT EXISTS execution.risk_audit_log (
      id BIGSERIAL PRIMARY KEY,
      timestamp TEXT,
      trigger_event TEXT,
      account_id BIGINT,
      symbol TEXT,
      side TEXT,
      decision TEXT,
      halt BIGINT,
      triggered_count BIGINT,
      severity TEXT,
      max_position_pct DOUBLE PRECISION,
      buy_conf_threshold DOUBLE PRECISION,
      sell_conf_threshold DOUBLE PRECISION,
      risk_state_json TEXT,
      order_validation_json TEXT,
      config_version TEXT
    );
    CREATE TABLE IF NOT EXISTS execution.broker_orders (
      id BIGSERIAL PRIMARY KEY,
      trade_date TEXT,
      symbol TEXT,
      status TEXT
    );
    CREATE TABLE IF NOT EXISTS execution.broker_fills (
      id BIGSERIAL PRIMARY KEY,
      trade_date TEXT,
      symbol TEXT
    );
    CREATE TABLE IF NOT EXISTS execution.broker_execution_intents (
      id BIGSERIAL PRIMARY KEY,
      trade_date TEXT,
      symbol TEXT,
      status TEXT
    );
    CREATE TABLE IF NOT EXISTS execution.broker_execution_events (
      id BIGSERIAL PRIMARY KEY,
      event_time TEXT,
      received_at TEXT
    );

    -- ── learning domain ──
    CREATE TABLE IF NOT EXISTS learning.active8_ensemble_pointer_v1 (
      singleton_id BIGINT PRIMARY KEY,
      artifact_id TEXT,
      cohort_id TEXT,
      promoted_at TEXT,
      updated_at TEXT
    );
  `)
}

export async function truncatePackAPaperTables(client: PgClientLike): Promise<void> {
  await client.query(`
    TRUNCATE TABLE
      paper.l4_portfolio_head_v1,
      paper.l4_portfolio_plans_v1,
      paper.paper_accounts,
      paper.paper_positions,
      paper.paper_orders,
      paper.paper_settlements,
      paper.paper_order_intents,
      paper.paper_exit_intents,
      paper.paper_execution_events,
      paper.exit_shadow_log,
      paper.paper_corporate_sessions_v1,
      paper.paper_corporate_entitlements_v1,
      paper.paper_daily_snapshots,
      paper.paper_daily_plan_reviews_v1,
      paper.paper_daily_plan_heads_v1,
      paper.l4_replan_outbox_v1,
      paper.pending_buy_runs,
      paper.pending_buy_items,
      paper.paper_p5_rearms_v1,
      paper.paper_rotation_audit_v1,
      paper.paper_order_sizing_v1,
      paper.paper_intraday_nav_risk_v1,
      ops.maintenance_task_leases,
      ops.system_logs,
      ops.run_artifacts,
      ops.artifact_deletion_claims_v1,
      ops.artifact_hard_references
    RESTART IDENTITY CASCADE
  `)
}

const DOMAIN_TABLES: Record<DataDomain, readonly string[]> = {
  paper: [
    'l4_portfolio_head_v1',
    'l4_portfolio_plans_v1',
    'paper_accounts',
    'paper_positions',
    'paper_orders',
    'paper_settlements',
    'paper_order_intents',
    'paper_exit_intents',
    'paper_execution_events',
    'exit_shadow_log',
    'paper_corporate_sessions_v1',
    'paper_corporate_entitlements_v1',
    'paper_daily_snapshots',
    'paper_daily_plan_reviews_v1',
    'paper_daily_plan_heads_v1',
    'l4_replan_outbox_v1',
    'pending_buy_runs',
    'pending_buy_items',
    'paper_p5_rearms_v1',
    'paper_rotation_audit_v1',
    'paper_order_sizing_v1',
    'paper_intraday_nav_risk_v1',
  ],
  core: [
    'stocks',
    'daily_recommendations',
    'market_risk',
    'market_risk_quality_v1',
    'market_risk_stress_v2',
    'canonical_trading_restrictions',
  ],
  market: [
    'stock_prices',
    'technical_indicators',
    'market_breadth',
    'market_regime_factor_packets',
    'canonical_intraday_1m',
  ],
  ops: [
    'maintenance_task_leases',
    'system_logs',
    'run_artifacts',
    'artifact_deletion_claims_v1',
    'artifact_hard_references',
  ],
  execution: [
    'risk_audit_log',
    'broker_orders',
    'broker_fills',
  ],
  learning: [
    'active8_ensemble_pointer_v1',
  ],
  research: [],
}

/** Paper tables whose writes REQUIRE `paper.l4_portfolio_head_v1 FOR UPDATE` under F11. */
const PAPER_LOCKED_TABLES = new Set([
  'l4_portfolio_head_v1',
  'l4_portfolio_plans_v1',
  'paper_accounts',
  'paper_positions',
  'paper_orders',
  'paper_settlements',
  'paper_order_intents',
  'paper_corporate_sessions_v1',
  'paper_corporate_entitlements_v1',
  'paper_daily_snapshots',
  'paper_daily_plan_reviews_v1',
  'paper_daily_plan_heads_v1',
  'l4_replan_outbox_v1',
  'pending_buy_runs',
  'pending_buy_items',
  'paper_p5_rearms_v1',
])

function isWriteSql(sql: string): boolean {
  const s = sql.trimStart()
  return /^(?:INSERT|UPDATE|DELETE|REPLACE)\b/i.test(s)
}

function replaceQuestionPlaceholders(sql: string): string {
  let idx = 0
  let inSingle = false
  let out = ''
  for (let i = 0; i < sql.length; i += 1) {
    const ch = sql[i]
    if (ch === "'") {
      if (inSingle && sql[i + 1] === "'") {
        out += "''"
        i += 1
        continue
      }
      inSingle = !inSingle
      out += ch
      continue
    }
    if (!inSingle && ch === '?') {
      idx += 1
      out += `$${idx}`
      continue
    }
    out += ch
  }
  return out
}

function qualifyDomainTables(sql: string, domain: DataDomain): string {
  let out = sql
  for (const tbl of DOMAIN_TABLES[domain]) {
    // Qualify bare table identifiers not already prefixed by `<domain>.` or `excluded.`
    // and not preceded by a dot (column reference). Note: `INSERT INTO tbl(...)` has `(` right after tbl!
    const re = new RegExp(`(?<![\\w.])\\b(${tbl})\\b`, 'g')
    out = out.replace(re, (match, _g1, offset: number, full: string) => {
      const before = full.slice(0, offset)
      const quotes = (before.match(/'/g) ?? []).length
      if (quotes % 2 === 1) return match
      return `${domain}.${tbl}`
    })
  }
  return out
}

/**
 * Deterministic SQLite->PG16 test translator for production SQL statements inside Card #1009 tests.
 * Enforces F11 `pg_lock_required` on EVERY Paper locked table write unless `enforceLocks === false`
 * (used ONLY by the no-lock mutation RED tests).
 */
export function createW3PackAPgRegistry(options?: {
  enforceLocks?: boolean
  extraReadPassThrough?: boolean
}): PgSqlRegistryLookup {
  const enforceLocks = options?.enforceLocks !== false
  return {
    resolve(domain: DataDomain, d1Sql: string, params: readonly unknown[]): PgResolvedSql | null {
      const sha8 = sqlSha8(d1Sql)
      const trimmed = d1Sql.trim()
      const write = isWriteSql(trimmed)
      const direction = write ? 'write' : 'read'

      let pg = trimmed === 'PRAGMA table_info(pending_buy_items)' ? PENDING_BUY_STORE_HAS_DEBATE_TURNS_PG_SQL : trimmed
      let effectiveParams: unknown[] = [...params]
      let returnsId = false

      // 1. Handle `INSERT OR IGNORE INTO ...` -> `INSERT INTO ... ON CONFLICT DO NOTHING`
      const hadInsertOrIgnore = /^INSERT\s+OR\s+IGNORE\s+INTO\b/i.test(pg)
      if (hadInsertOrIgnore) {
        pg = pg.replace(/^INSERT\s+OR\s+IGNORE\s+INTO\b/i, 'INSERT INTO')
      }

      // 2. SQLite `CURRENT_TIMESTAMP` in TEXT columns -> UTC timestamp string (MUST run BEFORE datetime('now')!)
      pg = pg.replace(
        /\bCURRENT_TIMESTAMP\b/g,
        "to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
      )
      // 3. SQLite `datetime('now', ?)` (used in maintenanceLease.ts)
      pg = pg.replace(
        /datetime\s*\(\s*'now'\s*,\s*\?\s*\)/gi,
        "to_char((CURRENT_TIMESTAMP AT TIME ZONE 'UTC') + (?::text)::interval, 'YYYY-MM-DD HH24:MI:SS')",
      )
      // 4. SQLite `datetime('now', '-15 minutes')`
      pg = pg.replace(
        /datetime\s*\(\s*'now'\s*,\s*'-15 minutes'\s*\)/gi,
        "to_char((CURRENT_TIMESTAMP AT TIME ZONE 'UTC') - INTERVAL '15 minutes', 'YYYY-MM-DD HH24:MI:SS')",
      )
      // 5. SQLite `datetime('now')`
      pg = pg.replace(
        /datetime\s*\(\s*'now'\s*\)/gi,
        "to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')",
      )
      // 6. SQLite `date(col, '+8 hours')` -> Taiwan YYYY-MM-DD text
      pg = pg.replace(
        /date\s*\(\s*([^,()]+?)\s*,\s*'\+8 hours'\s*\)/gi,
        "to_char((($1)::timestamptz AT TIME ZONE 'Asia/Taipei')::date, 'YYYY-MM-DD')",
      )
      // 7. SQLite `last_insert_rowid()` -> PG currval on paper_orders
      pg = pg.replace(
        /last_insert_rowid\s*\(\s*\)/gi,
        "currval(pg_get_serial_sequence('paper.paper_orders', 'id'))",
      )
      // 8. SQLite 2-arg scalar MAX(a, b) -> PG GREATEST(a, b) (preserving 1-arg aggregate MAX(id))
      pg = pg.replace(/\bMAX\s*\(\s*0\s*,/gi, 'GREATEST(0,')
      pg = pg.replace(/\bMAX\s*\(\s*(paper_intraday_nav_risk_v1\.[a-z_]+)\s*,/gi, 'GREATEST($1,')
      // 9b. SQLite `typeof(amount) NOT IN ('integer','real')` -> PG `pg_typeof(amount)::text NOT IN (...)`
      pg = pg.replace(
        /typeof\s*\(\s*([a-zA-Z0-9_.]+)\s*\)\s+NOT\s+IN\s*\(\s*'integer'\s*,\s*'real'\s*\)/gi,
        "pg_typeof($1)::text NOT IN ('bigint','integer','double precision','numeric','real')",
      )
      // 9c. SQLite `json_extract(CASE WHEN json_valid(expr) THEN expr ELSE '{}' END,'$.key')` (p5Losses.ts)
      pg = pg.replace(
        /json_extract\s*\(\s*CASE\s+WHEN\s+json_valid\s*\(\s*([a-zA-Z0-9_.]+)\s*\)\s+THEN\s+\1\s+ELSE\s+'\{\}'\s+END\s*,\s*'\$\.([a-zA-Z0-9_]+)'\s*\)/gi,
        "(COALESCE(NULLIF($1, ''), '{}')::jsonb->>'$2')",
      )
      // 9d. Typed CTE params & explicit CROSS JOIN in p5Losses.ts
      pg = pg.replace(/\?\s+AS\s+(account_id|max_sell_id)\b/gi, '?::bigint AS $1')
      pg = pg.replace(/\?\s+AS\s+(start_at|end_at)\b/gi, '?::text AS $1')
      pg = pg.replace(/\bFROM\s+paper_orders\s+o\s*,\s*bounds\s+b\s+JOIN\s+recent\s+r\b/gi, 'FROM paper_orders o CROSS JOIN bounds b JOIN recent r')
      pg = pg.replace(/\+account_id\s*=\s*CAST\s*\(\s*\?\s+AS\s+INTEGER\s*\)/gi, 'account_id=CAST(? AS BIGINT)')
      // 10. SQLite `json_extract(expr, '$.key')` -> `(expr::jsonb->>'key')`
      pg = pg.replace(
        /json_extract\s*\(\s*([a-zA-Z0-9_.]+)\s*,\s*'\$\.([a-zA-Z0-9_]+)'\s*\)/gi,
        "($1::jsonb->>'$2')",
      )
      // 10b. SQLite `json_set(COALESCE(detail_json, '{}'), ...)` in paperExitTasks.ts
      pg = pg.replace(
        /json_set\s*\(\s*COALESCE\s*\(\s*detail_json\s*,\s*'\{\}'\s*\)\s*,\s*'\$\.resolved_at'\s*,\s*\?\s*,\s*'\$\.resolution_status'\s*,\s*\?\s*,\s*'\$\.resolution_order_id'\s*,\s*\?\s*\)/gi,
        "(COALESCE(NULLIF(detail_json, ''), '{}')::jsonb || jsonb_build_object('resolved_at', ?::text, 'resolution_status', ?::text, 'resolution_order_id', ?::bigint))::text",
      )
      pg = pg.replace(
        /json_set\s*\(\s*COALESCE\s*\(\s*detail_json\s*,\s*'\{\}'\s*\)\s*,\s*'\$\.resolved_at'\s*,\s*\?\s*,\s*'\$\.resolution_status'\s*,\s*'superseded'\s*,\s*'\$\.superseded_by_exit_intent_key'\s*,\s*\?\s*\)/gi,
        "(COALESCE(NULLIF(detail_json, ''), '{}')::jsonb || jsonb_build_object('resolved_at', ?::text, 'resolution_status', 'superseded', 'superseded_by_exit_intent_key', ?::text))::text",
      )
      // 11. SQLite `json_array_length(?)` -> `jsonb_array_length(?::jsonb)`
      pg = pg.replace(/json_array_length\s*\(\s*\?\s*\)/gi, 'jsonb_array_length(?::jsonb)')
      // 12. SQLite `json_each(?) AS ids` (marketPriceHistorySql) & `json_each(?) j`
      pg = pg.replace(
        /json_each\s*\(\s*\?\s*\)\s+AS\s+([a-zA-Z_][a-zA-Z0-9_]*)/gi,
        'jsonb_array_elements_text(?::jsonb) AS $1(value)',
      )
      pg = pg.replace(
        /recent\.stock_id\s*=\s*ids\.value/gi,
        'recent.stock_id = (ids.value)::bigint',
      )
      pg = pg.replace(/\b(sp|recent)\.rowid\b/gi, '$1.ctid')
      pg = pg.replace(
        /json_each\s*\(\s*\?\s*\)\s+([a-zA-Z_][a-zA-Z0-9_]*)/gi,
        'jsonb_array_elements(?::jsonb) AS $1(value)',
      )
      // 13. In premarketInfraHaltRebuild anchor position shares comparison: cast jsonb text to bigint
      pg = pg.replace(
        /p\.shares\s*<>\s*\(j\.value::jsonb->>'shares'\)/gi,
        "p.shares <> (j.value->>'shares')::bigint",
      )
      // 14. SQLite `(? IS NULL OR id=?)` -> `($2::bigint IS NULL OR id=$3::bigint)` — cast nullable BIGINT params
      pg = pg.replace(
        /\(\s*\?\s+IS\s+NULL\s+OR\s+(id|account_id)\s*=\s*\?\s*\)/gi,
        '(?::bigint IS NULL OR $1=?::bigint)',
      )
      // 15. SQLite `rowid` -> `ctid` (used in l4AccountReward `ORDER BY rowid`)
      pg = pg.replace(/\bORDER\s+BY\s+rowid\b/gi, 'ORDER BY ctid')
      // 16. SQLite `COALESCE(?, trade_lifecycle_json)` -> cast `?::text`
      pg = pg.replace(/COALESCE\s*\(\s*\?\s*,\s*trade_lifecycle_json\s*\)/gi, 'COALESCE(?::text, trade_lifecycle_json)')
      // 17. SQLite `CASE WHEN ? > COALESCE(trailing_stop, 0) THEN ? ELSE trailing_stop END` -> cast numeric
      pg = pg.replace(
        /CASE\s+WHEN\s+\?\s*>\s*COALESCE\s*\(\s*trailing_stop\s*,\s*0\s*\)\s*THEN\s+\?\s+ELSE\s+trailing_stop\s+END/gi,
        'CASE WHEN ?::double precision > COALESCE(trailing_stop, 0) THEN ?::double precision ELSE trailing_stop END',
      )

      // 18. Replace `?` -> `$1, $2, ...`
      pg = replaceQuestionPlaceholders(pg)

      // 19. Append `ON CONFLICT DO NOTHING` for `INSERT OR IGNORE`
      if (hadInsertOrIgnore && !/\bON\s+CONFLICT\b/i.test(pg)) {
        pg = `${pg} ON CONFLICT DO NOTHING`
      }

      // 20. Append `RETURNING id` for `INSERT INTO paper_orders` so `meta.last_row_id` works
      if (domain === 'paper' && /^INSERT\s+INTO\s+paper_orders\b/i.test(trimmed) && !/\bRETURNING\b/i.test(pg)) {
        pg = `${pg} RETURNING id`
        returnsId = true
      }
      if (/\bRETURNING\s+id\b/i.test(pg)) {
        returnsId = true
      }

      // 21. Qualify tables with `<domain>.`
      pg = qualifyDomainTables(pg, domain)

      // 22. Determine F11 required locks
      let locks: string[] | undefined
      if (enforceLocks && write) {
        if (domain === 'paper') {
          const touchesLocked = [...PAPER_LOCKED_TABLES].some((tbl) =>
            new RegExp(`\\bpaper\\.${tbl}\\b`, 'i').test(pg),
          )
          if (touchesLocked) {
            locks = [PAPER_ACCOUNT_HEAD_FOR_UPDATE_PG_SQL]
          }
        } else if (domain === 'ops' && /\bops\.maintenance_task_leases\b/i.test(pg) && /^INSERT\b/i.test(pg)) {
          locks = ["pg_advisory_xact_lock(hashtextextended('ops:maintenance_lease:' || $1::text, 0))"]
        }
      }

      return {
        pgSql: pg,
        params: effectiveParams,
        direction,
        locks,
        returnsId,
        sha8,
      }
    },
  }
}

export function makeFakeD1(label: string): D1Database {
  return {
    __label: label,
    prepare() {
      throw new Error(`unexpected_d1_fallback:${label}`)
    },
    async batch() {
      throw new Error(`unexpected_d1_batch_fallback:${label}`)
    },
    async exec() {
      throw new Error(`unexpected_d1_exec_fallback:${label}`)
    },
  } as unknown as D1Database
}

export async function makePgEnv(
  livePgUrl: string,
  kvOverrides: Record<string, string> = {},
  envOverrides: Record<string, unknown> = {},
): Promise<Bindings> {
  const kv = createMemoryKV()
  const r2Store = new Map<string, Uint8Array>()
  const r2Bucket = {
    async put(key: string, value: string | ArrayBuffer | ArrayBufferView) {
      const bytes = typeof value === 'string'
        ? new TextEncoder().encode(value)
        : value instanceof ArrayBuffer
          ? new Uint8Array(value)
          : new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
      r2Store.set(key, bytes)
      return { key, size: bytes.byteLength }
    },
    async get(key: string) {
      const bytes = r2Store.get(key)
      if (!bytes) return null
      return {
        key,
        size: bytes.byteLength,
        async text() { return new TextDecoder().decode(bytes) },
        async arrayBuffer() { return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) },
      }
    },
    async head(key: string) {
      const bytes = r2Store.get(key)
      return bytes ? { key, size: bytes.byteLength } : null
    },
    async delete(key: string) { r2Store.delete(key) },
  }
  for (const domain of DATA_DOMAINS) {
    await kv.put(`db:routing:v1:${domain}`, JSON.stringify({ mode: 'pg_only' }))
  }
  await kv.put('db:routing:strict', 'true')
  for (const [k, v] of Object.entries(kvOverrides)) {
    await kv.put(k, v)
  }
  return {
    DB: makeFakeD1('legacy'),
    CORE_DB: makeFakeD1('core'),
    MARKET_DB: makeFakeD1('market'),
    LEARNING_DB: makeFakeD1('learning'),
    OPS_DB: makeFakeD1('ops'),
    EXECUTION_DB: makeFakeD1('execution'),
    PAPER_DB: makeFakeD1('paper'),
    RESEARCH_DB: makeFakeD1('research'),
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    KV: kv,
    ARTIFACTS: r2Bucket,
    ARTIFACTS_BUCKET: r2Bucket,
    HYPERDRIVE: { connectionString: livePgUrl },
    ENVIRONMENT: 'test',
    JWT_SECRET: 'test',
    GOOGLE_CLIENT_ID: 'test',
    GOOGLE_CLIENT_SECRET: 'test',
    FINMIND_TOKEN: 'test',
    ML_SERVICE_URL: 'https://ml.test',
    ADMIN_EMAIL: 'admin@test',
    RESEND_API_KEY: 'test',
    UPDATE_QUEUE: { send: async () => {}, sendBatch: async () => {} },
    NEWS_QUEUE: { send: async () => {}, sendBatch: async () => {} },
    ...envOverrides,
  } as unknown as Bindings
}

/**
 * Wraps a real PG client factory so we can inject:
 *  - `failQueryWhen`: throws a PG error (`23505`/`P0001`/`42601` etc.) on a matching SQL query mid-tx
 *  - `failCommitUnknown`: throws a read timeout on `COMMIT` (testing `pg_commit_unknown` handling)
 *  - `overrideLockTimeoutMs`: optionally rewrites `SET LOCAL lock_timeout = '5s'` for fast tests (unused for real 5s tests)
 *  - `onAfterLockAcquired`: deterministic barrier hook fired right after `l4_portfolio_head_v1 ... FOR UPDATE` succeeds
 */
export function createInstrumentedPgClientFactory(
  livePgUrl: string,
  hooks: {
    failQueryWhen?: (sql: string, callIndex: number, values: readonly unknown[]) => Error | null
    failCommitUnknown?: boolean
    /** Server ACTUALLY executes `COMMIT`, then reply is lost (`Query read timeout` -> `pg_commit_unknown`). */
    failCommitUnknownAfterRealCommit?: boolean
    overrideLockTimeoutMs?: number
    onLockTimeoutRequested?: (sql: string) => void
    onAfterLockAcquired?: () => Promise<void> | void
    onCommitCount?: () => void
    onAfterCommit?: () => void
    onConnectCount?: () => void
  } = {},
): PgClientFactory {
  let queryIdx = 0
  return async () => {
    const real = await openPgClient(livePgUrl)
    hooks.onConnectCount?.()
    let commitBroken = false
    return {
      async connect() {
        // already connected by openPgClient
      },
      async end() {
        await real.end()
      },
      async query(config: string | PgQueryConfigLike): Promise<PgRawQueryResult> {
        const text = typeof config === 'string' ? config : config.text
        queryIdx += 1

        if (/^SET LOCAL lock_timeout\b/i.test(text.trim())) hooks.onLockTimeoutRequested?.(text.trim())
        if (hooks.overrideLockTimeoutMs != null && /^SET LOCAL lock_timeout\b/i.test(text.trim())) {
          return await real.query(`SET LOCAL lock_timeout = '${hooks.overrideLockTimeoutMs}ms'`)
        }

        if ((hooks.failCommitUnknown || hooks.failCommitUnknownAfterRealCommit) && text.trim() === 'COMMIT' && !commitBroken) {
          commitBroken = true
          hooks.onCommitCount?.()
          if (hooks.failCommitUnknownAfterRealCommit) {
            // Simulate lost network reply AFTER the PG server actually committed the transaction.
            await real.query('COMMIT')
            hooks.onAfterCommit?.()
          } else {
            // Simulate lost network reply on COMMIT when the server rolled back.
            await real.query('ROLLBACK').catch(() => {})
          }
          throw new Error('Query read timeout')
        }
        if (text.trim() === 'COMMIT') {
          hooks.onCommitCount?.()
        }

        if (hooks.failQueryWhen) {
          const err = hooks.failQueryWhen(text, queryIdx, typeof config === 'string' ? [] : config.values ?? [])
          if (err) {
            // Put real PG tx into aborted state via invalid SQL or throw classified PG error
            const pgErr = Object.assign(err, { code: (err as any).code ?? 'P0001' })
            throw pgErr
          }
        }

        const res = await real.query(config)

        if (text.trim() === 'COMMIT') {
          hooks.onAfterCommit?.()
        }

        if (
          hooks.onAfterLockAcquired &&
          /\bl4_portfolio_head_v1\b/i.test(text) &&
          /\bFOR\s+UPDATE\b/i.test(text)
        ) {
          await hooks.onAfterLockAcquired()
        }

        return res
      },
    }
  }
}

/**
 * Create a recording proxy around a D1Database that captures every `prepare(sql)` verbatim
 * and every bound parameter list, without altering D1 execution semantics.
 */
export function createRecordingD1Proxy(inner: D1Database): {
  db: D1Database
  recorded: Array<{ sql: string; params: unknown[]; op: string }>
} {
  const recorded: Array<{ sql: string; params: unknown[]; op: string }> = []
  const stmtSql = new WeakMap<D1PreparedStatement, { sql: string; params: unknown[] }>()

  const wrapStmt = (raw: D1PreparedStatement, sql: string, params: unknown[]): D1PreparedStatement => {
    const wrapped: D1PreparedStatement = {
      bind(...values: unknown[]) {
        return wrapStmt(raw.bind(...values), sql, values)
      },
      async first<T = unknown>(colName?: string) {
        recorded.push({ sql, params, op: 'first' })
        return colName !== undefined ? (raw.first as any)(colName) : (raw.first as any)()
      },
      async run() {
        recorded.push({ sql, params, op: 'run' })
        return raw.run()
      },
      async all<T = Record<string, unknown>>() {
        recorded.push({ sql, params, op: 'all' })
        return raw.all<T>()
      },
      async raw<T = unknown[]>(options?: { columnNames?: boolean }) {
        recorded.push({ sql, params, op: 'raw' })
        return (raw.raw as any)(options)
      },
    } as unknown as D1PreparedStatement
    stmtSql.set(wrapped, { sql, params })
    ;(wrapped as any).__rawStmt = raw
    return wrapped
  }

  const db = {
    prepare(sql: string) {
      return wrapStmt(inner.prepare(sql), sql, [])
    },
    async batch(statements: D1PreparedStatement[]) {
      const rawStmts = statements.map((s) => {
        const meta = stmtSql.get(s)
        if (meta) recorded.push({ sql: meta.sql, params: meta.params, op: 'batch' })
        return ((s as any).__rawStmt ?? s) as D1PreparedStatement
      })
      return inner.batch(rawStmts)
    },
    async exec(query: string) {
      recorded.push({ sql: query, params: [], op: 'exec' })
      return inner.exec(query)
    },
    dump: () => (inner as any).dump?.(),
  } as unknown as D1Database

  return { db, recorded }
}
