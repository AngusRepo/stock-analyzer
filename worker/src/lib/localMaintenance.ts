import { databaseForDataDomain } from './dataDomainRegistry'
import { PgD1AdapterError, PgSqlMissingError } from './pgD1Adapter'
import { advisoryLock, withDomainTransaction } from './pgDomainTransaction'
import { isOpsMaintenanceGateActive } from './retentionLearningDrainGates'
import { RETENTION_ARCHIVE_ONLY_POLICY_IDS } from './retentionArchiveOnly'
import { twToday } from './dateUtils'
import type { Bindings } from '../types'
import { MARKET_RISK_LATEST_CACHE_KEYS } from './marketRiskMaterialization'

const D1_SAFE_IN_BIND_LIMIT = 90

// Card #955 Batch 955-b3 (Phase 1 PG-native SQL — additive, not wired into live execution).
// Shared writers across tables written by localMaintenance.ts:
//   - ops.scheduler_execution_tickets_v1: localMaintenance.ts, premarketReadinessTickets.ts,
//     schedulerExecutionTickets.ts, active8PremarketWait.ts, maintenanceBacklogDrain.ts,
//     pipelineL3SealAcceptance.ts, postVerifyTaskCheckpoint.ts, updateOrchestrator.ts,
//     adminControlRoutes.ts, ml-controller/scripts/plan_future_scheduler_ticket_repair.py
//   - ops.data_retention_run_items & ops.data_retention_runs: localMaintenance.ts,
//     retentionRunLedger.ts, retentionColdRestamp.ts, retentionEveningChainGuard.ts,
//     retentionReleaseReconciliation.ts, ml-controller/scripts/ops_ledger_retention.py,
//     ml-controller/services/oof_storage_archive.py, ml-controller/routers/walk_forward.py
//   - core.alert_rules & core.alert_notifications: localMaintenance.ts, worker/src/routes/other.ts
//     (shares advisory lock key `core:alert_rules:user:<user_id>` with other.ts from Batch 955-b2)
//   - market.intraday_minute_bars: localMaintenance.ts, s12RuntimeBars.ts
//   - market.shareholding: localMaintenance.ts (sole writer)
//   - market.factor_scores: dead legacy schema-mismatched write in runWeeklyICAudit (tracked in
//     DESIGN_CHANGE_REQUIRED_STATEMENTS; `market.factor_scores` schema has `(stock_id, date, ...)`
//     not `(feature, ic_mean, ...)`).
export const LOCAL_MAINT_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const O4_TICKET_CLEANUP_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:scheduler_execution_tickets_cleanup', 0))"

export const O4_NOOP_RETENTION_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('ops:data_retention_noop_cleanup', 0))"

export const ALERT_RULES_USER_ADVISORY_LOCK_PG_SQL =
  "SELECT pg_advisory_xact_lock(hashtextextended('core:alert_rules:user:' || $1::text, 0))"

export const LOCAL_MAINT_WATCHLIST_STOCKS_PG_SQL =
  'SELECT id, symbol FROM core.stocks WHERE in_current_watchlist = 1'

export function buildLocalMaintStockPriceCountsPgSql(stockIdCount: number): string {
  if (!Number.isInteger(stockIdCount) || stockIdCount < 1) {
    throw new Error(`local_maint_invalid_stock_id_count:${stockIdCount}`)
  }
  const marks = Array.from({ length: stockIdCount }, (_, i) => `$${i + 1}`).join(', ')
  return `SELECT stock_id, COUNT(*) AS rows
        FROM market.stock_prices
       WHERE stock_id IN (${marks})
       GROUP BY stock_id`
}

export const IC_AUDIT_PRICES_PG_SQL =
  'SELECT date, close, high, low, open, volume FROM market.stock_prices WHERE stock_id = $1 ORDER BY date DESC LIMIT 500'

// Quoted camelCase aliases preserve exact SQLite column names under PostgreSQL identifier folding.
export const IC_AUDIT_INDICATORS_PG_SQL =
  `SELECT date, ma5, ma10, ma20, ma60, rsi14, macd_hist AS "macdHist", bb_upper, bb_lower, atr14, plus_di14 AS "plusDi14", minus_di14 AS "minusDi14", adx14, parabolic_sar AS "parabolicSar", cci20, volume_weighted_rsi14 AS "volumeWeightedRsi14", volume_momentum_divergence_13_27_10 AS "volumeMomentumDivergence132710" FROM market.technical_indicators WHERE stock_id = $1 ORDER BY date DESC LIMIT 500`

export const IC_AUDIT_CHIPS_PG_SQL =
  'SELECT date, foreign_net, trust_net, dealer_net FROM market.chip_data WHERE symbol = $1 ORDER BY date DESC LIMIT 200'

export const DRIFT_CHECK_PRICES_PG_SQL =
  'SELECT * FROM market.stock_prices WHERE stock_id = $1 ORDER BY date DESC LIMIT 252'

export const DRIFT_CHECK_INDICATORS_PG_SQL =
  'SELECT * FROM market.technical_indicators WHERE stock_id = $1 ORDER BY date DESC LIMIT 252'

export const DRIFT_CHECK_CHIPS_PG_SQL =
  'SELECT * FROM market.chip_data WHERE symbol = $1 ORDER BY date DESC LIMIT 252'

/** Standalone row-level FOR UPDATE lock between advisory lock and 45d ticket DELETE (Rule #2). */
export const O4_TICKET_TERMINAL_45D_ROW_LOCK_PG_SQL = `SELECT ticket_id, legacy_rowid
  FROM ops.scheduler_execution_tickets_v1
 WHERE business_date < to_char((CURRENT_TIMESTAMP AT TIME ZONE 'UTC') + INTERVAL '8 hours' - INTERVAL '45 days', 'YYYY-MM-DD')
   AND status IN ('success', 'error', 'skipped', 'blocked')
 ORDER BY legacy_rowid ASC
 LIMIT 250
 FOR UPDATE`

export const O4_TICKET_TERMINAL_45D_PG_SQL = `DELETE FROM ops.scheduler_execution_tickets_v1
 WHERE legacy_rowid IN (
   SELECT legacy_rowid FROM ops.scheduler_execution_tickets_v1
    WHERE business_date < to_char((CURRENT_TIMESTAMP AT TIME ZONE 'UTC') + INTERVAL '8 hours' - INTERVAL '45 days', 'YYYY-MM-DD')
      AND status IN ('success', 'error', 'skipped', 'blocked')
    ORDER BY legacy_rowid ASC
    LIMIT 250
 )
   AND status IN ('success', 'error', 'skipped', 'blocked')`

/** Standalone row-level FOR UPDATE lock between advisory lock and 400d ticket DELETE (Rule #2). */
export const O4_TICKET_TERMINAL_400D_ROW_LOCK_PG_SQL = `SELECT ticket_id, legacy_rowid
  FROM ops.scheduler_execution_tickets_v1
 WHERE expires_at < to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND status IN ('success', 'error', 'skipped', 'blocked')
 ORDER BY legacy_rowid ASC
 FOR UPDATE`

export const O4_TICKET_TERMINAL_400D_PG_SQL = `DELETE FROM ops.scheduler_execution_tickets_v1
 WHERE expires_at < to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
   AND status IN ('success', 'error', 'skipped', 'blocked')`

// Single JSON parse via sv_compat.json_extract (validates jsonb internally; zero duplicate parsing).
export const O4_NOOP_ITEMS_SELECT_PG_SQL = `SELECT run_id, dataset_id
  FROM ops.data_retention_run_items
 WHERE deleted_rows = 0 AND archived_rows = 0 AND scrubbed_rows = 0
   AND completed_at < $1
   AND sv_compat.json_extract(evidence_json, '$.artifact_id') IS NULL
 ORDER BY completed_at ASC, run_id ASC, dataset_id ASC
 LIMIT $2`

export const O4_NOOP_ITEM_ROW_LOCK_PG_SQL =
  'SELECT run_id, dataset_id FROM ops.data_retention_run_items WHERE run_id = $1 AND dataset_id = $2 ORDER BY run_id ASC, dataset_id ASC FOR UPDATE'

export const O4_NOOP_ITEM_DELETE_PG_SQL =
  'DELETE FROM ops.data_retention_run_items WHERE run_id = $1 AND dataset_id = $2'

export const O4_NOOP_RUNS_SELECT_PG_SQL = `SELECT run_id
  FROM ops.data_retention_runs
 WHERE policy_id = $1
   AND business_date < $2
   AND status <> 'running'
   AND deleted_rows = 0 AND archived_rows = 0 AND scrubbed_rows = 0
   AND NOT EXISTS (SELECT 1 FROM ops.data_retention_run_items i WHERE i.run_id = ops.data_retention_runs.run_id)
 ORDER BY legacy_rowid ASC
 LIMIT $3`

export const O4_NOOP_RUN_ROW_LOCK_PG_SQL =
  'SELECT run_id FROM ops.data_retention_runs WHERE run_id = $1 ORDER BY run_id ASC FOR UPDATE'

export const O4_NOOP_RUN_ITEMS_GUARD_SHARE_PG_SQL =
  'SELECT 1 FROM ops.data_retention_run_items WHERE run_id = $1 FOR SHARE'

export const O4_NOOP_RUN_DELETE_PG_SQL =
  'DELETE FROM ops.data_retention_runs WHERE run_id = $1'

export const CLEANUP_ALERT_NOTIFICATIONS_PG_SQL =
  "DELETE FROM core.alert_notifications WHERE created_at < to_char((CURRENT_TIMESTAMP AT TIME ZONE 'UTC') - INTERVAL '1 year', 'YYYY-MM-DD HH24:MI:SS')"

export const CLEANUP_INTRADAY_MINUTE_BARS_PG_SQL =
  "DELETE FROM market.intraday_minute_bars WHERE trade_date < to_char((CURRENT_TIMESTAMP AT TIME ZONE 'UTC') - INTERVAL '90 days', 'YYYY-MM-DD')"

export const CHECK_ALERTS_SELECT_ACTIVE_PG_SQL =
  'SELECT a.*, s.symbol, s.market FROM core.alert_rules a JOIN core.stocks s ON a.stock_id = s.id WHERE a.is_active = 1'

export const CHECK_ALERTS_RULE_ROW_LOCK_PG_SQL =
  'SELECT id, user_id, is_active FROM core.alert_rules WHERE id = $1 ORDER BY id ASC FOR UPDATE'

export const CHECK_ALERTS_DEACTIVATE_RULE_PG_SQL =
  "UPDATE core.alert_rules SET last_triggered = to_char(CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), is_active = 0 WHERE id = $1"

export const CHECK_ALERTS_INSERT_NOTIFICATION_PG_SQL = `INSERT INTO core.alert_notifications
  (user_id, alert_id, stock_symbol, rule_type, threshold, triggered_price)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id`

export const SHAREHOLDING_UPSERT_PG_SQL = `INSERT INTO market.shareholding
  (stock_id, date, total_shares, holder_count, retail_shares, retail_pct, large_holder_shares, large_holder_pct)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (stock_id, date) DO UPDATE SET
  total_shares = EXCLUDED.total_shares,
  holder_count = EXCLUDED.holder_count,
  retail_shares = EXCLUDED.retail_shares,
  retail_pct = EXCLUDED.retail_pct,
  large_holder_shares = EXCLUDED.large_holder_shares,
  large_holder_pct = EXCLUDED.large_holder_pct`

export const BACKUP_D1_SNAPSHOT_PG_SQL_BY_TABLE = {
  paper_accounts: 'SELECT * FROM paper.paper_accounts',
  paper_positions: 'SELECT * FROM paper.paper_positions',
  paper_orders: 'SELECT * FROM paper.paper_orders',
} as const

export function buildBackupD1SnapshotPgSql(
  table: 'paper_accounts' | 'paper_positions' | 'paper_orders',
): string {
  const sql = BACKUP_D1_SNAPSHOT_PG_SQL_BY_TABLE[table]
  if (!sql) throw new Error(`backup_d1_snapshot_pg_table_not_allowed:${table}`)
  return sql
}

async function selectTopStockByMarketHistory(env: Bindings): Promise<{ id: number; symbol: string } | null> {
  const { results: identities } = await databaseForDataDomain(env, 'core').prepare(`
    SELECT id, symbol FROM stocks WHERE in_current_watchlist=1
  `).all<{ id: number; symbol: string }>()
  let selected: { id: number; symbol: string; rows: number } | null = null
  for (let offset = 0; offset < (identities ?? []).length; offset += D1_SAFE_IN_BIND_LIMIT) {
    const chunk = (identities ?? []).slice(offset, offset + D1_SAFE_IN_BIND_LIMIT)
    const marks = chunk.map(() => '?').join(',')
    const { results } = await databaseForDataDomain(env, 'market').prepare(`
      SELECT stock_id, COUNT(*) AS rows
        FROM stock_prices
       WHERE stock_id IN (${marks})
       GROUP BY stock_id
    `).bind(...chunk.map((row) => row.id)).all<{ stock_id: number; rows: number }>()
    const symbols = new Map(chunk.map((row) => [Number(row.id), row.symbol]))
    for (const row of results ?? []) {
      const count = Number(row.rows ?? 0)
      const symbol = symbols.get(Number(row.stock_id))
      if (symbol && (!selected || count > selected.rows)) selected = { id: Number(row.stock_id), symbol, rows: count }
    }
  }
  return selected ? { id: selected.id, symbol: selected.symbol } : null
}

export async function runMorningWarmup(env: Bindings, options: { healthProbe?: boolean } = {}) {
  console.log('[Cron] Morning warmup starting...')

  if (options.healthProbe !== false && env.ML_SERVICE_URL) {
    try {
      const res = await fetch(`${env.ML_SERVICE_URL}/health`, {
        signal: AbortSignal.timeout(10_000),
      })
      console.log(`[Cron] ML warmup: ${res.ok ? 'ok' : 'failed'}`)
    } catch (e) {
      console.warn('[Cron] ML warmup failed (non-critical):', e)
    }
  }

  // Every served /market/risk key version, so warmup never keeps a stale runtime level.
  const keysToDelete = [...MARKET_RISK_LATEST_CACHE_KEYS, 'market:overview']
  await Promise.allSettled(keysToDelete.map((key) => env.KV.delete(key)))

  try {
    const { fetchDayTradeEligible } = await import('./twseApi')
    const eligible = await fetchDayTradeEligible()
    if (eligible.length > 0) {
      await env.KV.put('market:daytrade_eligible', JSON.stringify(eligible), { expirationTtl: 86400 })
      console.log(`[Warmup] 當沖標的: ${eligible.length} 股`)
    } else {
      console.log('[Warmup] 當沖標的: 0（非交易日或盤前未更新）')
    }
  } catch (e) {
    console.warn('[Warmup] 當沖標的 fetch failed (non-blocking):', e)
  }

  console.log('[Cron] Morning warmup done.')
}

export async function runWeeklyICAudit(env: Bindings) {
  const mlUrl = env.ML_SERVICE_URL
  if (!mlUrl) return

  const topStock = await selectTopStockByMarketHistory(env)

  if (!topStock) return

  const [prices, indicators, chips] = await Promise.all([
    databaseForDataDomain(env, 'market').prepare('SELECT date, close, high, low, open, volume FROM stock_prices WHERE stock_id=? ORDER BY date DESC LIMIT 500').bind(topStock.id).all<any>(),
    databaseForDataDomain(env, 'market').prepare('SELECT date, ma5, ma10, ma20, ma60, rsi14, macd_hist as macdHist, bb_upper, bb_lower, atr14, plus_di14 as plusDi14, minus_di14 as minusDi14, adx14, parabolic_sar as parabolicSar, cci20, volume_weighted_rsi14 as volumeWeightedRsi14, volume_momentum_divergence_13_27_10 as volumeMomentumDivergence132710 FROM technical_indicators WHERE stock_id=? ORDER BY date DESC LIMIT 500').bind(topStock.id).all<any>(),
    databaseForDataDomain(env, 'market').prepare('SELECT date, foreign_net, trust_net, dealer_net FROM chip_data WHERE symbol=? ORDER BY date DESC LIMIT 200').bind(topStock.symbol).all<any>(),
  ])

  const headers: Record<string, string> = { 'Content-Type': 'application/json' }
  if (env.ML_SERVICE_SECRET) headers['X-Service-Token'] = env.ML_SERVICE_SECRET

  const res = await fetch(`${mlUrl}/factor-ic-audit`, {
    method: 'POST',
    headers,
    body: JSON.stringify({
      prices: (prices.results ?? []).reverse(),
      indicators: (indicators.results ?? []).reverse(),
      chips: (chips.results ?? []).reverse(),
    }),
    signal: AbortSignal.timeout(120_000),
  })

  if (!res.ok) {
    throw new Error(`ic_audit_http_${res.status}`)
  }

  const data = await res.json() as any
  console.log(`[IC Audit] ${data.effective_count} effective / ${data.weak_count} weak features`)

  if (data.weak_features?.length) {
    await env.KV.put('ml:weak_features', JSON.stringify(data.weak_features), { expirationTtl: 7 * 86400 })
  }

  for (const row of (data.details ?? [])) {
    const feature = String(row.feature ?? '').trim()
    if (!feature) continue
    await databaseForDataDomain(env, 'market').prepare(`
      INSERT OR REPLACE INTO factor_scores (feature, ic_mean, ic_std, icir, ic_trend, effective, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, datetime('now'))
    `).bind(feature, row.ic_mean ?? row.ic ?? null, row.ic_std ?? null, row.icir ?? null, row.ic_trend ?? null, row.effective ? 1 : 0)
      .run().catch(() => {})
  }
}

export async function runWeeklyDriftCheck(env: Bindings) {
  const mlUrl = env.ML_SERVICE_URL
  if (!mlUrl) return null

  const topStock = await selectTopStockByMarketHistory(env)

  if (!topStock) return null

  const [prices, indicators, chips] = await Promise.all([
    databaseForDataDomain(env, 'market').prepare('SELECT * FROM stock_prices WHERE stock_id=? ORDER BY date DESC LIMIT 252').bind(topStock.id).all<any>(),
    databaseForDataDomain(env, 'market').prepare('SELECT * FROM technical_indicators WHERE stock_id=? ORDER BY date DESC LIMIT 252').bind(topStock.id).all<any>(),
    databaseForDataDomain(env, 'market').prepare('SELECT * FROM chip_data WHERE symbol=? ORDER BY date DESC LIMIT 252').bind(topStock.symbol).all<any>(),
  ])

  const headers: Record<string, string> = { 'Content-Type': 'application/json' }
  if (env.ML_SERVICE_SECRET) headers['X-Service-Token'] = env.ML_SERVICE_SECRET

  const res = await fetch(`${mlUrl}/feature-drift`, {
    method: 'POST',
    headers,
    body: JSON.stringify({
      stock_id: topStock.id,
      symbol: topStock.symbol,
      prices: (prices.results ?? []).reverse(),
      indicators: (indicators.results ?? []).reverse(),
      chips: (chips.results ?? []).reverse(),
    }),
    signal: AbortSignal.timeout(60_000),
  })

  if (!res.ok) {
    throw new Error(`drift_check_http_${res.status}`)
  }

  const data = await res.json() as any
  const date = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  await env.KV.put(`ml:drift:${date}`, JSON.stringify(data), { expirationTtl: 30 * 86400 })
  console.log(`[Drift Check] ${data.drifted_count}/${data.total_features} features drifted, needs_retrain=${data.needs_retrain}`)
  return data as Record<string, unknown>
}

export type MaintenanceTaskResult = {
  task: string
  ok: boolean
  changed: number
  error?: string
}

export type MaintenanceRunResult = {
  ok: boolean
  tasks: MaintenanceTaskResult[]
}

/** O-4 (C-6/W-8): bounded terminal scheduler_execution_tickets_v1 cleanup by business_date (45 days, no cold archive). */
export const O4_TICKET_TERMINAL_45D_SQL = `DELETE FROM scheduler_execution_tickets_v1
 WHERE rowid IN (
   SELECT rowid FROM scheduler_execution_tickets_v1
    WHERE business_date < date('now', '+8 hours', '-45 days')
      AND status IN ('success','error','skipped','blocked')
    LIMIT 250
 )`

/** O-4 (C-6/W-8): candidate no-op data_retention_run_items older than 30 days using partial index. */
export const O4_NOOP_ITEMS_SELECT_SQL = `SELECT run_id, dataset_id
  FROM data_retention_run_items INDEXED BY idx_retention_run_items_noop_completed
 WHERE deleted_rows=0 AND archived_rows=0 AND scrubbed_rows=0
   AND completed_at < ?
   AND CASE WHEN json_valid(evidence_json) THEN json_extract(evidence_json,'$.artifact_id') END IS NULL
 ORDER BY completed_at
 LIMIT ?`

export const O4_NOOP_RUNS_SELECT_SQL = `SELECT run_id
  FROM data_retention_runs
 WHERE policy_id=?
   AND business_date < ?
   AND status<>'running'
   AND deleted_rows=0 AND archived_rows=0 AND scrubbed_rows=0
   AND NOT EXISTS (SELECT 1 FROM data_retention_run_items i WHERE i.run_id=data_retention_runs.run_id)
 LIMIT ?`

export const O4_BATCH_LIMIT = 250
export const O4_DEFAULT_MAX_BATCHES = 40
export const O4_DEFAULT_BUDGET_MS = 15_000

/**
 * O-4 (F4): bounded batch loop for 45d terminal scheduler_execution_tickets_v1 cleanup.
 * At 250 rows/batch × up to 40 batches (10,000 rows/run within budgetMs), clears weekly
 * ticket inflow (~3,200+/week) cleanly without unbounded single-statement table locks.
 */
export async function runOpsTicketTerminal45dCleanup(
  opsDb: D1Database,
  options: { maxBatches?: number; budgetMs?: number } = {},
): Promise<{ deleted_tickets: number; batches: number; budget_exhausted: boolean }> {
  const maxBatches = Math.max(1, Math.min(Math.trunc(options.maxBatches ?? O4_DEFAULT_MAX_BATCHES), 200))
  const budgetMs = Math.max(1_000, Math.min(Math.trunc(options.budgetMs ?? O4_DEFAULT_BUDGET_MS), 60_000))
  const startedAt = Date.now()
  let deletedTickets = 0
  let batches = 0
  let budgetExhausted = false
  for (let i = 0; i < maxBatches; i++) {
    if (i > 0 && Date.now() - startedAt >= budgetMs) {
      budgetExhausted = true
      break
    }
    const result = await opsDb.prepare(O4_TICKET_TERMINAL_45D_SQL).run()
    const changed = Number(result.meta?.changes ?? 0)
    batches += 1
    deletedTickets += changed
    if (changed < O4_BATCH_LIMIT) break
  }
  return { deleted_tickets: deletedTickets, batches, budget_exhausted: budgetExhausted }
}

export async function runOpsNoopRetentionCleanup(
  opsDb: D1Database,
  options: { itemCutoffUtc?: string; runCutoffDate?: string; limit?: number; maxBatches?: number; budgetMs?: number } = {},
): Promise<{ deleted_items: number; deleted_runs: number; item_batches: number; run_batches: number; budget_exhausted: boolean }> {
  const limit = Math.max(1, Math.min(Math.trunc(options.limit ?? O4_BATCH_LIMIT), O4_BATCH_LIMIT))
  const maxBatches = Math.max(1, Math.min(Math.trunc(options.maxBatches ?? O4_DEFAULT_MAX_BATCHES), 200))
  const budgetMs = Math.max(1_000, Math.min(Math.trunc(options.budgetMs ?? O4_DEFAULT_BUDGET_MS), 60_000))
  const startedAt = Date.now()
  const now = Date.now()
  const itemCutoffUtc = options.itemCutoffUtc
    ?? new Date(now - 30 * 86_400_000).toISOString().replace('T', ' ').slice(0, 19)
  const runCutoffDate = options.runCutoffDate
    ?? new Date(now + 8 * 3600_000 - 30 * 86_400_000).toISOString().slice(0, 10)

  let deletedItems = 0
  let itemBatches = 0
  let budgetExhausted = false
  for (let i = 0; i < maxBatches; i++) {
    if (i > 0 && Date.now() - startedAt >= budgetMs) {
      budgetExhausted = true
      break
    }
    const itemRows = (await opsDb.prepare(O4_NOOP_ITEMS_SELECT_SQL)
      .bind(itemCutoffUtc, limit)
      .all<{ run_id: string; dataset_id: string }>()).results ?? []
    if (!itemRows.length) break
    const res = await opsDb.batch(
      itemRows.map((r) => opsDb.prepare('DELETE FROM data_retention_run_items WHERE run_id=? AND dataset_id=?').bind(r.run_id, r.dataset_id)),
    )
    const changed = res.reduce((sum, item) => sum + Number(item.meta?.changes ?? 0), 0)
    deletedItems += changed
    itemBatches += 1
    if (itemRows.length < limit) break
  }

  let deletedRuns = 0
  let runBatches = 0
  const policies = [...new Set([...RETENTION_ARCHIVE_ONLY_POLICY_IDS, 'audit_json_r2_v1'])]
  for (let i = 0; i < maxBatches && !budgetExhausted; i++) {
    if (i > 0 && Date.now() - startedAt >= budgetMs) {
      budgetExhausted = true
      break
    }
    let batchDeleted = 0
    for (const policyId of policies) {
      if (batchDeleted >= limit) break
      const remaining = limit - batchDeleted
      const runRows = (await opsDb.prepare(O4_NOOP_RUNS_SELECT_SQL)
        .bind(policyId, runCutoffDate, remaining)
        .all<{ run_id: string }>()).results ?? []
      if (!runRows.length) continue
      const res = await opsDb.batch(
        runRows.map((r) => opsDb.prepare('DELETE FROM data_retention_runs WHERE run_id=?').bind(r.run_id)),
      )
      batchDeleted += res.reduce((sum, item) => sum + Number(item.meta?.changes ?? 0), 0)
    }
    if (batchDeleted === 0) break
    deletedRuns += batchDeleted
    runBatches += 1
    if (batchDeleted < limit) break
  }
  return {
    deleted_items: deletedItems,
    deleted_runs: deletedRuns,
    item_batches: itemBatches,
    run_batches: runBatches,
    budget_exhausted: budgetExhausted,
  }
}

export async function runWeeklyCleanup(env: Bindings): Promise<MaintenanceRunResult> {
  console.log('[CleanupV2] Starting ownership-safe weekly cleanup...')
  const tasks: MaintenanceTaskResult[] = []
  const run = async (task: string, db: D1Database, sql: string): Promise<void> => {
    try {
      const result = await db.prepare(sql).run()
      tasks.push({ task, ok: true, changed: Number(result.meta?.changes ?? 0) })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      tasks.push({ task, ok: false, changed: 0, error: message })
      console.error(`[CleanupV2] ${task} failed:`, error)
    }
  }

  // Canonical price/chip/history, predictions, factors and technical rows are
  // excluded. Producers must archive and verify R2 before enqueueing a scrub.
  await run(
    'alert_notifications_ephemeral',
    databaseForDataDomain(env, 'core'),
    "DELETE FROM alert_notifications WHERE created_at < datetime('now', '-1 year')",
  )
  await run(
    'intraday_minute_bar_continuity_90d',
    databaseForDataDomain(env, 'market'),
    "DELETE FROM intraday_minute_bars WHERE trade_date < date('now', '-90 days')",
  )
  const opsDb = databaseForDataDomain(env, 'ops')
  const ticketGate45d = await isOpsMaintenanceGateActive(opsDb, 'scheduler_execution_tickets_v1', 45, 'days')
  if (ticketGate45d) {
    try {
      const cleaned = await runOpsTicketTerminal45dCleanup(opsDb)
      tasks.push({ task: 'scheduler_execution_ticket_terminal_45d', ok: true, changed: cleaned.deleted_tickets })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      tasks.push({ task: 'scheduler_execution_ticket_terminal_45d', ok: false, changed: 0, error: message })
      console.error('[CleanupV2] scheduler_execution_ticket_terminal_45d failed:', error)
    }
  } else {
    await run(
      'scheduler_execution_ticket_terminal_400d',
      opsDb,
      `DELETE FROM scheduler_execution_tickets_v1
        WHERE expires_at < CURRENT_TIMESTAMP
          AND status IN ('success','error','skipped','blocked')`,
    )
  }

  const noopGate30d = await isOpsMaintenanceGateActive(opsDb, 'data_retention_run_items_noop', 30, 'days')
  if (noopGate30d) {
    try {
      const cleaned = await runOpsNoopRetentionCleanup(opsDb)
      tasks.push({
        task: 'data_retention_run_items_noop_30d',
        ok: true,
        changed: cleaned.deleted_items + cleaned.deleted_runs,
      })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      tasks.push({ task: 'data_retention_run_items_noop_30d', ok: false, changed: 0, error: message })
      console.error('[CleanupV2] data_retention_run_items_noop_30d failed:', error)
    }
  } else {
    tasks.push({ task: 'data_retention_run_items_noop_30d_blocked_draft', ok: true, changed: 0 })
  }

  const result = { ok: tasks.every((task) => task.ok), tasks }
  console.log(`[CleanupV2] completed ok=${result.ok} tasks=${tasks.length}`)
  return result
}

export async function checkAlerts(env: Bindings) {
  const { results } = await databaseForDataDomain(env, 'core').prepare(
    'SELECT a.*, s.symbol, s.market FROM alert_rules a JOIN stocks s ON a.stock_id=s.id WHERE a.is_active=1'
  ).all<any>()

  for (const alert of results) {
    try {
      const res = await fetch(`https://query1.finance.yahoo.com/v7/finance/quote?symbols=${alert.symbol}`, {
        headers: { 'User-Agent': 'Mozilla/5.0' },
        signal: AbortSignal.timeout(8_000),
      })
      const json = await res.json() as any
      const price = json.quoteResponse?.result?.[0]?.regularMarketPrice ?? null

      if (!price) continue
      const triggered =
        (alert.rule_type === 'price_above' && price >= alert.threshold) ||
        (alert.rule_type === 'price_below' && price <= alert.threshold)

      if (!triggered) continue

      // PG: both writes commit together, so a failed notification leaves the alert active for the next run.
      await withDomainTransaction(env, 'core', [advisoryLock('core', `core:alert_rules:user:${alert.user_id}`)], async () => {
        await databaseForDataDomain(env, 'core').prepare(
          "UPDATE alert_rules SET last_triggered=datetime('now'), is_active=0 WHERE id=?"
        ).bind(alert.id).run()

        // SQL text keeps its old indentation: the PG registry matches it byte for byte.
        await databaseForDataDomain(env, 'core').prepare(`
        INSERT INTO alert_notifications
          (user_id, alert_id, stock_symbol, rule_type, threshold, triggered_price)
        VALUES (?,?,?,?,?,?)
      `).bind(
          alert.user_id,
          alert.id,
          alert.symbol,
          alert.rule_type,
          alert.threshold,
          price,
        ).run().catch((e: unknown) => {
          if (e instanceof PgD1AdapterError || e instanceof PgSqlMissingError) throw e
        })
      })

      console.log(`[Alert] Triggered: ${alert.symbol} ${alert.rule_type} @ ${price}`)
    } catch (e) {
      console.warn(`[Alert] ${alert.id}:`, e)
    }
  }
}

export async function fetchWeeklyShareholding(env: Bindings): Promise<void> {
  const retailLevels = new Set([
    '1-999', '1,000-5,000', '5,001-10,000', '10,001-15,000',
    '15,001-20,000', '20,001-30,000', '30,001-40,000', '40,001-50,000',
  ])
  const largeLevels = new Set(['400,001-600,000', '600,001-800,000', '800,001-1,000,000', '1,000,001以上'])

  try {
    const res = await fetch('https://openapi.tdcc.com.tw/v1/opendata/1-5', {
      headers: { 'User-Agent': 'StockVision/12.3' },
      signal: AbortSignal.timeout(60_000),
    })
    if (!res.ok) {
      throw new Error(`tdcc_shareholding_http_${res.status}`)
    }

    const body = await res.json() as any[]
    if (!Array.isArray(body) || !body.length) {
      throw new Error('tdcc_shareholding_empty_response')
    }

    const { results: dbStocks } = await databaseForDataDomain(env, 'core').prepare(
      'SELECT id, symbol FROM stocks WHERE in_current_watchlist=1'
    ).all<any>()
    const idMap = new Map<string, number>()
    for (const stock of dbStocks ?? []) idMap.set(stock.symbol, stock.id)

    type TdccRow = Record<string, unknown>
    const tdccText = (row: TdccRow, keys: string[]): string => {
      for (const key of keys) {
        const value = row[key]
        if (value != null) return String(value).trim()
      }
      return ''
    }

    const bySymbol = new Map<string, { date: string; rows: TdccRow[] }>()
    for (const row of body as TdccRow[]) {
      const symbol = tdccText(row, ['證券代號', 'SecuritiesCompanyCode'])
      if (!symbol || !idMap.has(symbol)) continue
      const date = tdccText(row, ['資料日期', '\ufeff資料日期', 'Date'])
      if (!bySymbol.has(symbol)) bySymbol.set(symbol, { date, rows: [] })
      bySymbol.get(symbol)!.rows.push(row)
    }

    const marketDb = databaseForDataDomain(env, 'market')
    const statements: any[] = []
    for (const [symbol, { date: rawDate, rows }] of bySymbol.entries()) {
      const stockId = idMap.get(symbol)!
      let isoDate = rawDate.replace(/\//g, '-')
      if (isoDate.length === 8 && !isoDate.startsWith('20')) {
        const parts = rawDate.split('/')
        isoDate = `${parseInt(parts[0]) + 1911}-${parts[1]}-${parts[2]}`
      }

      const shareCount = (row: TdccRow) => parseInt(tdccText(row, ['股數', '股數(單位數)', 'Shares']).replace(/,/g, '')) || 0
      const holdingLevel = (row: TdccRow) => tdccText(row, ['持股分級', '持股/單位數分級', 'HoldingSharesLevel'])

      const totalShares = rows.reduce((sum, row) => sum + shareCount(row), 0)
      const totalHolders = rows.reduce((sum, row) => sum + (parseInt(tdccText(row, ['人數', 'NumberOfPeople']).replace(/,/g, '')) || 0), 0)
      const retailShares = rows
        .filter((row) => retailLevels.has(holdingLevel(row)))
        .reduce((sum, row) => sum + shareCount(row), 0)
      const largeShares = rows
        .filter((row) => largeLevels.has(holdingLevel(row)))
        .reduce((sum, row) => sum + shareCount(row), 0)

      statements.push(marketDb.prepare(`
        INSERT INTO shareholding (stock_id, date, total_shares, holder_count, retail_shares, retail_pct, large_holder_shares, large_holder_pct)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(stock_id, date) DO UPDATE SET
          total_shares=excluded.total_shares, holder_count=excluded.holder_count,
          retail_shares=excluded.retail_shares, retail_pct=excluded.retail_pct,
          large_holder_shares=excluded.large_holder_shares, large_holder_pct=excluded.large_holder_pct
      `).bind(
        stockId,
        isoDate,
        totalShares,
        totalHolders,
        retailShares,
        totalShares > 0 ? (retailShares / totalShares) * 100 : null,
        largeShares,
        totalShares > 0 ? (largeShares / totalShares) * 100 : null,
      ))
    }

    for (let i = 0; i < statements.length; i += 50) {
      await marketDb.batch(statements.slice(i, i + 50))
    }

    console.log(`[Wave3] Shareholding (TDCC): ${statements.length} stocks written`)
  } catch (e) {
    console.warn('[Wave3] TDCC shareholding failed:', e)
    throw e
  }
}

async function backupD1Snapshot(env: Bindings) {
  try {
    const tables = ['paper_accounts', 'paper_positions', 'paper_orders'] as const
    const date = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
    const paperDb = databaseForDataDomain(env, 'paper')
    for (const table of tables) {
      const { results } = await paperDb.prepare(`SELECT * FROM ${table}`).all()
      await env.KV.put(`backup:${table}:${date}`, JSON.stringify(results ?? []), { expirationTtl: 604800 })
    }
    console.log(`[Backup] D1 snapshot saved to KV (${tables.length} tables)`)
  } catch (e) {
    console.warn('[Backup] D1 snapshot failed:', e)
    throw e
  }
}

export async function runWeeklyLocalMaintenance(env: Bindings): Promise<MaintenanceRunResult> {
  const tasks: MaintenanceTaskResult[] = []
  const run = async (task: string, operation: () => Promise<unknown>): Promise<void> => {
    try {
      await operation()
      tasks.push({ task, ok: true, changed: 0 })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      tasks.push({ task, ok: false, changed: 0, error: message })
      console.error(`[Maintenance] ${task} failed:`, error)
    }
  }

  await run('weekly_shareholding', () => fetchWeeklyShareholding(env))
  await run('weekly_ic_audit', () => runWeeklyICAudit(env))
  await run('weekly_drift_check', () => runWeeklyDriftCheck(env))
  const { syncTimeverse } = await import('./timeverse')
  await run('timeverse_sync', () => syncTimeverse(env))
  await run('d1_snapshot_backup', () => backupD1Snapshot(env))
  return { ok: tasks.every((task) => task.ok), tasks }
}
