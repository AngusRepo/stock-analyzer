/**
 * paper.ts — Paper Trading API
 *
 * Default paper account:
 * - account_id = 1
 * - initial cash = NT$1,000,000
 * - fees include 0.1425% commission and 0.3% tax on sell orders
 *
 * Auth:
 * - Bearer <STOCKVISION_AUTH_TOKEN>: AI Team / cron / internal automation
 * - Bearer <JWT>: approved end-user session
 */

import { readThroughWorkerCache, requestWaitUntil, workerReadCacheKey } from '../lib/workerReadCache'
import { Hono, type Context } from 'hono'
import { loadPositionL4Context, positionL4Assessment } from '../lib/positionL4Assessment'
import { loadPendingDisplayContext } from '../lib/pendingBuyDisplayContext'
import { displayQuoteSymbols, projectDisplayMarket, projectDisplayQuotes } from '../lib/paperDisplayQuotes'
import { readSwingState } from '../lib/paperSwingLifecycle'
import { closureMemo, swingExitView } from '../lib/paperSwingExitView'
import { costHurdle, decayState, entryEhat, entryPlanRefs, ehatFromPlanRow, nextDecayCheck, readDecayChecks, readEntryPlanTargets,
  readHeadPlanTargets, type DecayCheckRecord, type PlanTargetRow } from '../lib/positionEhat'
import { requirePaperOwner } from '../lib/auth'
import {
  formatPremarketMissingSourcesLabel,
  readPremarketMissingSourcesRecord,
} from '../lib/premarketOptionalSources'
import {
  PREMARKET_RESTRICTIONS_HALT_LABEL,
  PREMARKET_RESTRICTIONS_HALT_REASON,
  readPremarketRestrictionsHaltRun,
} from '../lib/tradingRestrictions'
import { getCurrentRegime as getCurrentSltpRegime, getTradingConfig, resolveSltpForRegime } from '../lib/tradingConfig'
import { getStockName } from '../lib/paperMarketData'
import { batchGetAtrByDomain, getLatestPriceByDomain } from '../lib/paperMarketDomainData'
import {
  calcCommission,
  calcTax,
} from '../lib/paperTradeMath'
import { batchGetIntradayOHLC } from '../lib/paperIntradayData'
import {
  getIntradayPriceMap,
  getPostClosePriceMap,
  INTRADAY_PRICE_DISPLAY_MAX_AGE_MS,
} from '../lib/paperIntradayPriceCache'
import {
  buildSellOrderNote,
  estimateSellOrderRealizedPnl,
  parseSellOrderNote,
  REALIZED_PNL_BASIS,
  REALIZED_PNL_FALLBACK_BASIS,
} from '../lib/paperOrderAccounting'
import {
  isLegacyRealizedPnlBasis,
  REALIZED_PNL_LEGACY_UNVERSIONED,
  sellOrderRealizedPnlBasis,
} from '../lib/realizedPnlBasis'
import { recordPaperExecutionEvent } from '../lib/paperExecutionEvents'
import { runDailySnapshot, type RescoreSellParams } from '../lib/paperWorkerTasks'
import { loadPendingBuyRunHistory, loadPendingBuySnapshot } from '../lib/pendingBuyStore'
import {
  ARCHIVED_STATUS_LABEL,
  loadArchivedPendingBuyItemIds,
  loadDrainedDatasetArchiveStatus,
} from '../lib/retentionArchivedDisplay'
import { loadPendingBuyExecutionPreviews } from '../lib/pendingBuyExecutionPreview'
import { buildPendingBuyStateSummary } from '../lib/pendingBuyStateSummary'
import { premarketPublicationDisplayMeta, projectExpiredRunHistory } from '../lib/premarketEventChain'
import { computePaperTotalValue, getUnsettledSettlementSummary } from '../lib/paperAccountValue'
import { corporateAccountRiskBounds } from '../lib/paperCorporateActions'
import { isTwIntradayTradingMinute } from '../lib/twMarketSession'
import { buildTwOrderLegs, normalizeTwLimitPrice } from '../lib/twMarketRules'
import { twLotFirstMatchMinute } from '../lib/twEquityMarketContract'
import { paperExecutionNow } from '../lib/paperExecutionScope'
import { buildStockVisionOrderIntent, buildStockVisionSellOrderIntent } from '../lib/stockvisionOrderIntent'
import {
  appendUniqueWatchPoint,
  buildMarketStructureWatchPoint,
  buildMlVoteSummary,
  buildMlVoteWatchPoint,
  buildSparseAllocationSummary,
  parsePredictionForecastData,
  resolveMlVoteSummary,
} from '../lib/recommendationContext'
import { readScoreV2Snapshot, serializeScoreV2Snapshot, type ScoreV2StorageRow } from '../lib/scoreV2Taxonomy'
import type { Bindings, Variables } from '../types'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import { hydratePredictionRows } from '../lib/predictionsRunContract'
import { paperDomainDatabase } from '../lib/paperDomainDatabase'
import { executeContinuousPaperBatch, isPaperContinuousSession } from '../lib/paperContinuousExecution'
import { getRiskConfig } from '../lib/riskConfig'
import { validateOrder } from '../lib/validateOrder'
import { loadAverageMarketVolumeBySymbols, loadPreviousMarketCloseBySymbols } from '../lib/stockIdentityMarketBridge'
import { loadBarHealth } from '../lib/paperBarHealth'
import { loadDrawdownCheck, type PoolMeanStore, type PoolOutcome } from '../lib/paperDrawdownCheck'
import { freezeFlowRouting } from '../lib/pgNativeRouting'
import { isAccountRiskStateCacheable, loadAccountRiskState } from '../lib/accountRiskState'
import {
  computePortfolioRisk,
  drawdownCheckCacheKeyPath,
  loadLatestNavSnapshot,
  loadPortfolioMarketData,
  loadPortfolioSectors,
  portfolioRiskCacheKeyPath,
  priceRowsNeeded,
  riskLimitsFrom,
} from '../lib/paperPortfolioRisk'
import { resolveCanonicalMarketRisk } from '../lib/marketRiskRuntime'
import { recordedClosure } from '../lib/twRecordedClosure'
import { twToday } from '../lib/dateUtils'
import { getPrevTradingDay } from '../lib/paperMarketData'
import { PAPER_ADJUSTED_BENCHMARK_SYMBOLS, PAPER_BENCHMARK_PRICE_BASIS, PAPER_EXTRA_BENCHMARK_SYMBOLS, loadPaperEtfBenchmarks } from '../lib/paperEtfBenchmarks'
import {
  HALTED_HOLDING_NO_ORDER_EVENT_REASON,
  recordHaltedHoldingNoOrderEventOnce,
  resolveConfirmedHaltedHoldings,
  type HaltedHoldingRecord,
} from '../lib/haltedHoldings'

const paper = new Hono<{ Bindings: Bindings; Variables: Variables }>()

const ACCOUNT_ID = 1

// Card #957 (P4 paper Batch 2): PG-native SQL constants, builders, and concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// ALL 11 Paper route writes (POST /buy, POST /sell, POST /reset) touch `paper_orders`,
// `paper_positions`, `paper_settlements`, `paper_accounts`, or `paper_daily_snapshots`.
// Every PG transaction executing ANY of these writes MUST:
//   1. First run `PAPER_ROUTE_LOCK_TIMEOUT_PG_SQL` and `PAPER_ROUTE_HEAD_FOR_UPDATE_PG_SQL`
//      as standalone first statements inside the same PG transaction so manual orders and
//      resets serialize cleanly with L4 plan swaps, pending-buy registration, and intraday exits.
//   2. Fail closed and abort the transaction if `PAPER_ROUTE_HEAD_FOR_UPDATE_PG_SQL` returns 0 rows.
//   3. Re-read available cash (`PAPER_GET_ACCOUNT_CASH_PG_SQL`), daily buy total/order count
//      (`PAPER_GET_TODAY_BUY_TOTAL_PG_SQL`), and current holdings (`PAPER_GET_POSITION_SHARES_COST_PG_SQL`
//      / `PAPER_GET_POSITION_BY_SYMBOL_PG_SQL`) INSIDE the locked transaction AFTER acquiring
//      `FOR UPDATE`, and compute new shares/avg_cost/remaining cash from those locked reads
//      (never reuse pre-lock reads or batch writes with stale values).
export const PAPER_ROUTE_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_ROUTE_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export function buildPaperPendingBuyChipDataPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  return ({
    pgSql: `
      WITH latest_chip AS (
        SELECT symbol, MAX(date) AS date
          FROM market.chip_data
         WHERE date <= $1
           AND symbol IN (${placeholders})
         GROUP BY symbol
      )
      SELECT c.symbol, c.date,
             c.foreign_buy, c.foreign_sell, c.foreign_net,
             c.trust_buy, c.trust_sell, c.trust_net,
             c.dealer_buy, c.dealer_sell, c.dealer_net
        FROM market.chip_data c
        JOIN latest_chip l
          ON l.symbol = c.symbol
         AND l.date = c.date`,
  }).pgSql
}

export const PAPER_PENDING_BUY_BROKER_RANK_TABLE_EXISTS_PG_SQL = ({
  pgSql: `
    SELECT table_name AS name
      FROM information_schema.tables
     WHERE table_schema = 'market'
       AND table_name = 'canonical_broker_rank_daily'
     LIMIT 1`,
}).pgSql

export function buildPaperPendingBuyBrokerRankPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  return ({
    pgSql: `
      WITH latest_rank AS (
        SELECT stock_id, MAX(date) AS date
          FROM market.canonical_broker_rank_daily
         WHERE date <= $1
           AND stock_id IN (${placeholders})
         GROUP BY stock_id
      )
      SELECT r.stock_id, r.date, r.market_segment, r.rank_side, r.rank_no,
             r.broker_code, r.broker_name, r.buy_lots, r.sell_lots, r.net_lots, r.source
        FROM market.canonical_broker_rank_daily r
        JOIN latest_rank l
          ON l.stock_id = r.stock_id
         AND l.date = r.date
       WHERE r.rank_side IN ('buy', 'sell')
       ORDER BY r.stock_id ASC, r.rank_side ASC, r.rank_no ASC`,
  }).pgSql
}

export function buildPaperPendingBuyBrokerFlowPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  return ({
    pgSql: `
      WITH latest_broker_flow AS (
        SELECT stock_id, MAX(date) AS date
          FROM market.canonical_broker_flow_daily
         WHERE date <= $1
           AND stock_id IN (${placeholders})
         GROUP BY stock_id
      )
      SELECT f.stock_id, f.date, f.market_segment, f.buy_shares, f.sell_shares, f.net_shares,
             f.dominant_net_shares, f.gross_imbalance_shares, f.estimated_amount,
             f.broker_count, f.concentration, f.source
        FROM market.canonical_broker_flow_daily f
        JOIN latest_broker_flow l
          ON l.stock_id = f.stock_id
         AND l.date = f.date`,
  }).pgSql
}

export function buildPaperPendingBuyRecommendationsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  return ({
    pgSql: `
      WITH ranked AS (
        SELECT dr.symbol,
               dr.date AS recommendation_date,
               dr.score_components,
               dr.ml_vote_summary,
               dr.alpha_context,
               dr.alpha_allocation,
               dr.market_segment,
               dr.recommendation_lane,
               s.id AS stock_id,
               ROW_NUMBER() OVER (
                 PARTITION BY dr.symbol
                 ORDER BY dr.date DESC, dr.rank ASC
               ) AS rn
          FROM core.daily_recommendations dr
          LEFT JOIN core.stocks s ON s.symbol = dr.symbol
         WHERE dr.date <= $1
           AND dr.symbol IN (${placeholders})
      )
      SELECT *
        FROM ranked
       WHERE rn = 1`,
  }).pgSql
}

export function buildPaperPendingBuyEnsembleForecastPgSql(keyCount: number): string {
  if (!Number.isInteger(keyCount) || keyCount <= 0) {
    throw new Error('keyCount must be a positive integer')
  }
  const keyPlaceholders = Array.from(
    { length: keyCount },
    (_, i) => `($${i * 2 + 1}::text, $${i * 2 + 2}::bigint)`,
  ).join(', ')
  return ({
    pgSql: `
      WITH keys(prediction_date, stock_id) AS (VALUES ${keyPlaceholders})
      SELECT keys.stock_id, keys.prediction_date,
             (SELECT p.forecast_data
                FROM learning.predictions p
               WHERE p.prediction_date = keys.prediction_date
                 AND p.stock_id = keys.stock_id
                 AND p.model_name = 'ensemble'
               ORDER BY p.generated_at DESC, p.id DESC
               LIMIT 1) AS forecast_data
        FROM keys`,
  }).pgSql
}

export function buildPaperPendingBuyPerModelPredictionsPgSql(keyCount: number): string {
  if (!Number.isInteger(keyCount) || keyCount <= 0) {
    throw new Error('keyCount must be a positive integer')
  }
  const keyPlaceholders = Array.from(
    { length: keyCount },
    (_, i) => `($${i * 2 + 1}::text, $${i * 2 + 2}::bigint)`,
  ).join(', ')
  return ({
    pgSql: `
      WITH keys(prediction_date, stock_id) AS (VALUES ${keyPlaceholders}),
           ranked AS (
             SELECT p.stock_id, p.prediction_date, p.model_name, p.signal_raw, p.direction_accuracy, p.forecast_data,
                    ROW_NUMBER() OVER (
                      PARTITION BY p.prediction_date, p.stock_id, p.model_name
                      ORDER BY
                        p.generated_at DESC,
                        p.id DESC
                    ) AS rn
               FROM learning.predictions p
               JOIN keys
                 ON p.prediction_date = keys.prediction_date
                AND p.stock_id = keys.stock_id
              WHERE p.model_name != 'ensemble'
                AND p.model_name NOT ILIKE '%::challenger'
           )
      SELECT stock_id, prediction_date, model_name, signal_raw, direction_accuracy, forecast_data
        FROM ranked
       WHERE rn = 1
       ORDER BY stock_id ASC, model_name ASC`,
  }).pgSql
}

export const PAPER_RESOLVE_SOURCE_RECO_DATE_PG_SQL = `
  SELECT date
    FROM core.daily_recommendations
   WHERE date < $1
     AND signal IS NOT NULL
     AND confidence IS NOT NULL
     AND score_components ILIKE '%score_v2%'
   ORDER BY date DESC
   LIMIT 1`

export const PAPER_GET_ACCOUNT_PG_SQL =
  'SELECT * FROM paper.paper_accounts WHERE id = $1'

export const PAPER_GET_ACCOUNT_CASH_INITIAL_PG_SQL =
  'SELECT cash, initial_cash FROM paper.paper_accounts WHERE id = $1'

export const PAPER_GET_OPEN_POSITIONS_PG_SQL =
  'SELECT * FROM paper.paper_positions WHERE account_id = $1 AND shares > 0 ORDER BY symbol ASC'

export function buildPaperPositionsBuyOrdersPgSql(symbolCount: number, orderLimit?: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const limit = orderLimit ?? Math.min(200, Math.max(80, symbolCount * 8))
  if (!Number.isInteger(limit) || limit <= 0) {
    throw new Error('orderLimit must be a positive integer')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 2}`).join(', ')
  return ({
    pgSql: `
      SELECT symbol, note, created_at
        FROM paper.paper_orders
       WHERE account_id = $1
         AND symbol IN (${placeholders})
         AND side = 'buy'
       ORDER BY id DESC
       LIMIT ${limit}`,
  }).pgSql
}

export const PAPER_GET_PNL_SNAPSHOTS_PG_SQL =
  'SELECT date, total_value, pnl, pnl_pct, benchmark_value, twii_value, max_drawdown_to_date, sharpe_30d, sortino_30d, calmar, cagr ' +
  'FROM paper.paper_daily_snapshots WHERE account_id = $1 ORDER BY date ASC'

export const PAPER_GET_ROTATION_AUDIT_PG_SQL = `
  WITH latest AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY as_of_date DESC) AS rn
      FROM paper.paper_rotation_outcomes_v1
     WHERE account_id = $1
  )
  SELECT payload_json
    FROM latest
   WHERE rn = 1
   ORDER BY order_id DESC
   LIMIT 20`

export const PAPER_GET_ORDERS_COUNT_PG_SQL =
  'SELECT COUNT(*)::bigint AS total FROM paper.paper_orders WHERE account_id = $1'

export const PAPER_GET_ORDERS_PAGE_PG_SQL =
  'SELECT * FROM paper.paper_orders WHERE account_id = $1 ORDER BY created_at DESC, id DESC LIMIT $2 OFFSET $3'

export const PAPER_GET_REALIZED_SELLS_PG_SQL =
  'SELECT id, symbol, price, shares, commission, tax, note, created_at ' +
  'FROM paper.paper_orders WHERE account_id = $1 AND side = $2 ORDER BY created_at ASC, id ASC'

export const PAPER_GET_JOURNAL_ORDERS_PG_SQL =
  'SELECT symbol, side, price, shares, commission, tax, note, created_at ' +
  'FROM paper.paper_orders WHERE account_id = $1 ORDER BY created_at ASC, id DESC'

export const PAPER_GET_EXECUTION_EVENTS_PG_SQL =
  'SELECT * FROM paper.paper_execution_events WHERE account_id = $1 ORDER BY created_at DESC, id ASC LIMIT $2'

export const PAPER_GET_HELD_SYMBOLS_PG_SQL =
  'SELECT symbol FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export const PAPER_GET_PORTFOLIO_RISK_POSITIONS_PG_SQL =
  'SELECT symbol, shares FROM paper.paper_positions WHERE account_id = $1 AND shares > 0 ORDER BY symbol ASC'

export const PAPER_GET_ACCOUNT_CASH_PG_SQL =
  'SELECT cash FROM paper.paper_accounts WHERE id = $1'

export const PAPER_GET_TODAY_BUY_TOTAL_PG_SQL =
  "SELECT COALESCE(SUM(total_cost), 0)::double precision AS total, COUNT(*)::bigint AS order_count " +
  "FROM paper.paper_orders WHERE account_id = $1 AND side = 'buy' AND created_at >= $2"

export const PAPER_GET_POSITION_SHARES_COST_PG_SQL =
  'SELECT shares, avg_cost FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2'

export const PAPER_INSERT_BUY_ORDER_PG_SQL = `
  INSERT INTO paper.paper_orders
    (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
  VALUES ($1, $2, $3, 'buy', $4, $5, $6, 0, $7, $8, $9, $10, $11)`

export const PAPER_UPSERT_BUY_POSITION_PG_SQL = `
  INSERT INTO paper.paper_positions (account_id, symbol, name, shares, avg_cost, updated_at,
    entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry,
    stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares)
  VALUES ($1, $2, $3, $4, $5, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
    $6, $7, $8, $9, $10, $11, $12, $13, 0, $14)
  ON CONFLICT (account_id, symbol) DO UPDATE SET
    shares = EXCLUDED.shares,
    avg_cost = EXCLUDED.avg_cost,
    name = EXCLUDED.name,
    updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`

export const PAPER_GET_LAST_BUY_ORDER_ID_PG_SQL =
  "SELECT id FROM paper.paper_orders WHERE account_id = $1 AND symbol = $2 AND side = 'buy' ORDER BY id DESC LIMIT 1"

export const PAPER_INSERT_BUY_SETTLEMENT_PG_SQL = `
  INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
  VALUES ($1, $2, $3, 'buy', $4, $5, $6)`

export const PAPER_GET_POSITION_BY_SYMBOL_PG_SQL =
  'SELECT * FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2'

export const PAPER_INSERT_SELL_ORDER_PG_SQL = `
  INSERT INTO paper.paper_orders
    (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
  VALUES ($1, $2, $3, 'sell', $4, $5, $6, $7, $8, $9, $10, $11, $12)`

export const PAPER_UPDATE_SELL_POSITION_PG_SQL =
  "UPDATE paper.paper_positions SET shares = $1, updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') WHERE account_id = $2 AND symbol = $3"

export const PAPER_DELETE_SELL_POSITION_PG_SQL =
  'DELETE FROM paper.paper_positions WHERE account_id = $1 AND symbol = $2'

export const PAPER_GET_LAST_SELL_ORDER_ID_PG_SQL =
  "SELECT id FROM paper.paper_orders WHERE account_id = $1 AND symbol = $2 AND side = 'sell' ORDER BY id DESC LIMIT 1"

export const PAPER_INSERT_SELL_SETTLEMENT_PG_SQL = `
  INSERT INTO paper.paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
  VALUES ($1, $2, $3, 'sell', $4, $5, $6)`

export const PAPER_GET_SNAPSHOT_BY_DATE_PG_SQL =
  'SELECT date, total_value, pnl, pnl_pct, benchmark_value, twii_value, ' +
  'max_drawdown_to_date, sharpe_30d, sortino_30d, calmar, cagr ' +
  'FROM paper.paper_daily_snapshots WHERE account_id = $1 AND date = $2'

export const PAPER_RESET_ACCOUNT_PG_SQL =
  "UPDATE paper.paper_accounts SET cash = 1000000.0, updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') WHERE id = $1"

export const PAPER_RESET_DELETE_POSITIONS_PG_SQL =
  'DELETE FROM paper.paper_positions WHERE account_id = $1'

export const PAPER_RESET_DELETE_ORDERS_PG_SQL =
  'DELETE FROM paper.paper_orders WHERE account_id = $1'

export const PAPER_RESET_DELETE_SNAPSHOTS_PG_SQL =
  'DELETE FROM paper.paper_daily_snapshots WHERE account_id = $1'

function finiteNumber(value: unknown): number | null {
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) ? n : null
}

function parseJsonRecord(value: unknown): Record<string, any> | null {
  if (!value) return null
  if (typeof value === 'object' && !Array.isArray(value)) return value as Record<string, any>
  if (typeof value !== 'string') return null
  try {
    const parsed = JSON.parse(value)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as Record<string, any>
      : null
  } catch {
    return null
  }
}

function extractCanonicalTradeLifecycleFromOrderNote(note: unknown): Record<string, any> | null {
  const parsed = parseJsonRecord(note)
  if (!parsed) return null
  const direct = parseJsonRecord(parsed.canonical_trade_lifecycle) ?? (
    parsed.canonical_trade_lifecycle && typeof parsed.canonical_trade_lifecycle === 'object'
      ? parsed.canonical_trade_lifecycle as Record<string, any>
      : null
  )
  const encoded = parseJsonRecord(parsed.canonical_trade_lifecycle_json)
  const lifecycle = direct ?? encoded
  if (!lifecycle || lifecycle.version !== 'canonical_trade_lifecycle_v1') return null
  return lifecycle
}

function normalizeCanonicalTradeLifecycle(value: unknown): Record<string, any> | null {
  const lifecycle = parseJsonRecord(value)
  if (!lifecycle || lifecycle.version !== 'canonical_trade_lifecycle_v1') return null
  return lifecycle
}

type InstitutionalRawCardRow = {
  key: string
  label: string
  buy_shares: number | null
  sell_shares: number | null
  net_shares: number | null
}

function buildInstitutionalRawToday(row: Record<string, any> | null | undefined): Record<string, any> | null {
  if (!row) return null
  const rows: InstitutionalRawCardRow[] = [
    {
      key: 'foreign',
      label: '外資',
      buy_shares: finiteNumber(row.foreign_buy),
      sell_shares: finiteNumber(row.foreign_sell),
      net_shares: finiteNumber(row.foreign_net),
    },
    {
      key: 'trust',
      label: '投信',
      buy_shares: finiteNumber(row.trust_buy),
      sell_shares: finiteNumber(row.trust_sell),
      net_shares: finiteNumber(row.trust_net),
    },
    {
      key: 'dealer',
      label: '自營商',
      buy_shares: finiteNumber(row.dealer_buy),
      sell_shares: finiteNumber(row.dealer_sell),
      net_shares: finiteNumber(row.dealer_net),
    },
  ]
  const hasData = rows.some((item) => (
    item.buy_shares != null || item.sell_shares != null || item.net_shares != null
  ))
  if (!hasData) return null
  return {
    schema_version: 'institutional_raw_card_v1',
    date: String(row.date ?? ''),
    source: 'chip_data',
    unit: 'shares',
    rows,
    total_net_shares: rows.reduce((sum, item) => sum + (item.net_shares ?? 0), 0),
  }
}

function normalizeBrokerRankRow(row: Record<string, any>): Record<string, any> {
  const rank = finiteNumber(row.rank_no)
  const brokerCode = row.broker_code == null ? null : String(row.broker_code)
  const brokerName = row.broker_name == null ? null : String(row.broker_name)
  return {
    rank,
    broker_code: brokerCode,
    broker_name: brokerName ?? brokerCode ?? (rank != null ? `分點 #${rank}` : null),
    buy_lots: finiteNumber(row.buy_lots ?? row.buy_shares),
    sell_lots: finiteNumber(row.sell_lots ?? row.sell_shares),
    net_lots: finiteNumber(row.net_lots ?? row.net_shares),
  }
}

function buildBrokerTopFlowsToday(
  row: Record<string, any> | null | undefined,
  date: string,
  rankRows: Record<string, any>[] = [],
): Record<string, any> {
  const topBuy = rankRows
    .filter((rankRow) => String(rankRow.rank_side ?? '').toLowerCase() === 'buy')
    .sort((a, b) => Number(a.rank_no ?? 999) - Number(b.rank_no ?? 999))
    .slice(0, 5)
    .map(normalizeBrokerRankRow)
  const topSell = rankRows
    .filter((rankRow) => String(rankRow.rank_side ?? '').toLowerCase() === 'sell')
    .sort((a, b) => Number(a.rank_no ?? 999) - Number(b.rank_no ?? 999))
    .slice(0, 5)
    .map(normalizeBrokerRankRow)
  if (!row) {
    return {
      schema_version: 'broker_top_flows_card_v1',
      date,
      source: 'canonical_broker_flow_daily',
      unit: 'lots',
      top_buy: topBuy,
      top_sell: topSell,
      aggregate: null,
      missing_reason: topBuy.length || topSell.length ? null : 'no_canonical_broker_flow_row_for_symbol_date',
      materialization_gap: topBuy.length || topSell.length ? null : 'broker_level_top5_not_materialized_in_d1',
    }
  }
  return {
    schema_version: 'broker_top_flows_card_v1',
    date: String(row.date ?? date),
    source: String(row.source ?? 'canonical_broker_flow_daily'),
    unit: 'lots',
    top_buy: topBuy,
    top_sell: topSell,
    aggregate: {
      market_segment: row.market_segment ?? null,
      buy_lots: finiteNumber(row.buy_shares),
      sell_lots: finiteNumber(row.sell_shares),
      net_lots: finiteNumber(row.net_shares),
      dominant_net_lots: finiteNumber(row.dominant_net_shares),
      gross_imbalance_lots: finiteNumber(row.gross_imbalance_shares),
      estimated_amount: finiteNumber(row.estimated_amount),
      broker_count: finiteNumber(row.broker_count),
      concentration: finiteNumber(row.concentration),
    },
    missing_reason: topBuy.length || topSell.length ? null : 'broker_level_detail_table_missing',
    materialization_gap: topBuy.length || topSell.length
      ? null
      : 'FinLab broker_transactions was compressed into canonical_broker_flow_daily aggregates; broker_code/name top5 rows are not persisted yet.',
  }
}

async function loadPendingBuyCardChipContext(
  db: D1Database,
  symbols: string[],
  sourceRecoDate: string,
  cardDataAsOfDate = sourceRecoDate,
): Promise<{
  institutionalRawBySymbol: Map<string, Record<string, any>>
  brokerTopFlowsBySymbol: Map<string, Record<string, any>>
}> {
  const institutionalRawBySymbol = new Map<string, Record<string, any>>()
  const brokerTopFlowsBySymbol = new Map<string, Record<string, any>>()
  if (!symbols.length) return { institutionalRawBySymbol, brokerTopFlowsBySymbol }

  for (let offset = 0; offset < symbols.length; offset += PENDING_BUY_KEY_CHUNK_SIZE) {
    const symbolChunk = symbols.slice(offset, offset + PENDING_BUY_KEY_CHUNK_SIZE)
    const placeholders = symbolChunk.map(() => '?').join(',')
    try {
      const { results: chipRows } = await db.prepare(`
        WITH latest_chip AS (
          SELECT symbol, MAX(date) AS date
            FROM chip_data
           WHERE date <= ?
             AND symbol IN (${placeholders})
           GROUP BY symbol
        )
        SELECT c.symbol, c.date,
               c.foreign_buy, c.foreign_sell, c.foreign_net,
               c.trust_buy, c.trust_sell, c.trust_net,
               c.dealer_buy, c.dealer_sell, c.dealer_net
          FROM chip_data c
          JOIN latest_chip l
            ON l.symbol = c.symbol
           AND l.date = c.date
      `).bind(cardDataAsOfDate, ...symbolChunk).all<any>()
      for (const row of chipRows ?? []) {
        const payload = buildInstitutionalRawToday(row)
        if (payload) institutionalRawBySymbol.set(String(row.symbol ?? '').trim(), payload)
      }
    } catch (e) {
      console.warn('[paper/pending-buys] institutional raw card data unavailable:', e)
    }
  }

  const brokerRankRowsBySymbol = new Map<string, any[]>()
  let hasBrokerRankTable = false
  try {
    const rankTable = await db.prepare(`
      SELECT name FROM sqlite_master
       WHERE type = 'table'
         AND name = 'canonical_broker_rank_daily'
       LIMIT 1
    `).first<{ name: string }>()
    hasBrokerRankTable = Boolean(rankTable?.name)
  } catch (e) {
    console.warn('[paper/pending-buys] broker rank card data unavailable:', e)
  }
  if (hasBrokerRankTable) {
    for (let offset = 0; offset < symbols.length; offset += PENDING_BUY_KEY_CHUNK_SIZE) {
      const symbolChunk = symbols.slice(offset, offset + PENDING_BUY_KEY_CHUNK_SIZE)
      const placeholders = symbolChunk.map(() => '?').join(',')
      try {
        const { results: rankRows } = await db.prepare(`
          WITH latest_rank AS (
            SELECT stock_id, MAX(date) AS date
              FROM canonical_broker_rank_daily
             WHERE date <= ?
               AND stock_id IN (${placeholders})
             GROUP BY stock_id
          )
          SELECT r.stock_id, r.date, r.market_segment, r.rank_side, r.rank_no,
                 r.broker_code, r.broker_name, r.buy_lots, r.sell_lots, r.net_lots, r.source
            FROM canonical_broker_rank_daily r
            JOIN latest_rank l
              ON l.stock_id = r.stock_id
             AND l.date = r.date
           WHERE r.rank_side IN ('buy', 'sell')
           ORDER BY r.stock_id ASC, r.rank_side ASC, r.rank_no ASC
        `).bind(cardDataAsOfDate, ...symbolChunk).all<any>()
        for (const row of rankRows ?? []) {
          const symbol = String(row.stock_id ?? '').trim()
          const rows = brokerRankRowsBySymbol.get(symbol) ?? []
          rows.push(row)
          brokerRankRowsBySymbol.set(symbol, rows)
        }
      } catch (e) {
        console.warn('[paper/pending-buys] broker rank card data unavailable:', e)
      }
    }
  }

  for (let offset = 0; offset < symbols.length; offset += PENDING_BUY_KEY_CHUNK_SIZE) {
    const symbolChunk = symbols.slice(offset, offset + PENDING_BUY_KEY_CHUNK_SIZE)
    const placeholders = symbolChunk.map(() => '?').join(',')
    try {
      const { results: brokerRows } = await db.prepare(`
        WITH latest_broker_flow AS (
          SELECT stock_id, MAX(date) AS date
            FROM canonical_broker_flow_daily
           WHERE date <= ?
             AND stock_id IN (${placeholders})
           GROUP BY stock_id
        )
        SELECT f.stock_id, f.date, f.market_segment, f.buy_shares, f.sell_shares, f.net_shares,
               f.dominant_net_shares, f.gross_imbalance_shares, f.estimated_amount,
               f.broker_count, f.concentration, f.source
          FROM canonical_broker_flow_daily f
          JOIN latest_broker_flow l
            ON l.stock_id = f.stock_id
           AND l.date = f.date
      `).bind(cardDataAsOfDate, ...symbolChunk).all<any>()
      for (const row of brokerRows ?? []) {
        const symbol = String(row.stock_id ?? '').trim()
        brokerTopFlowsBySymbol.set(
          symbol,
          buildBrokerTopFlowsToday(row, String(row.date ?? cardDataAsOfDate), brokerRankRowsBySymbol.get(symbol) ?? []),
        )
      }
    } catch (e) {
      console.warn('[paper/pending-buys] broker flow card data unavailable:', e)
    }
  }

  for (const symbol of symbols) {
    if (!brokerTopFlowsBySymbol.has(symbol) && brokerRankRowsBySymbol.has(symbol)) {
      const rankRows = brokerRankRowsBySymbol.get(symbol) ?? []
      brokerTopFlowsBySymbol.set(
        symbol,
        buildBrokerTopFlowsToday(null, String(rankRows[0]?.date ?? cardDataAsOfDate), rankRows),
      )
    }
  }
  return { institutionalRawBySymbol, brokerTopFlowsBySymbol }
}

async function resolveManualExecutablePrice(
  c: Context<{ Bindings: Bindings; Variables: Variables }>,
  symbol: string,
  priceOverride: number | null,
): Promise<{ price: number | null; source: string; error?: string }> {
  if (priceOverride != null && Number.isFinite(priceOverride) && priceOverride > 0) {
    return { price: priceOverride, source: 'manual_override' }
  }

  if (!isTwIntradayTradingMinute()) {
    return { price: null, source: 'none', error: 'manual order requires explicit price outside TW market hours' }
  }

  const quotes = await batchGetIntradayOHLC([symbol], {
    SHIOAJI_PROXY_URL: (c.env as any).SHIOAJI_PROXY_URL,
    PROXY_SERVICE_TOKEN: (c.env as any).PROXY_SERVICE_TOKEN,
    requireBrokerQuote: true,
  })
  const quote = quotes.get(symbol)
  if (!quote || quote.source !== 'shioaji') {
    return { price: null, source: quote?.source ?? 'none', error: 'manual order requires broker intraday quote' }
  }
  return { price: quote.last, source: 'shioaji' }
}

export const PENDING_BUY_KEY_CHUNK_SIZE = 40
export const PENDING_BUY_PER_MODEL_KEY_CHUNK_SIZE = PENDING_BUY_KEY_CHUNK_SIZE

export async function enrichPendingBuyContext(
  coreDb: D1Database,
  learningDb: D1Database,
  marketDb: D1Database,
  pendingBuys: any[],
  sourceRecoDate: string,
  env: Parameters<typeof hydratePredictionRows>[0],
): Promise<any[]> {
  if (pendingBuys.length === 0) return pendingBuys
  const symbols = [...new Set(pendingBuys.map((item) => String(item.symbol ?? '').trim()).filter(Boolean))]
  if (symbols.length === 0) return pendingBuys
  const cardDataAsOfDate = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const { institutionalRawBySymbol, brokerTopFlowsBySymbol } = await loadPendingBuyCardChipContext(
    marketDb,
    symbols,
    sourceRecoDate,
    cardDataAsOfDate,
  )

  const results: any[] = []
  for (let offset = 0; offset < symbols.length; offset += PENDING_BUY_KEY_CHUNK_SIZE) {
    const symbolChunk = symbols.slice(offset, offset + PENDING_BUY_KEY_CHUNK_SIZE)
    const placeholders = symbolChunk.map(() => '?').join(',')
    const { results: chunkRows } = await coreDb.prepare(`
      WITH ranked AS (
        SELECT dr.symbol,
               dr.date AS recommendation_date,
               dr.score_components,
               dr.ml_vote_summary,
               dr.alpha_context,
               dr.alpha_allocation,
               dr.market_segment,
               dr.recommendation_lane,
               s.id AS stock_id,
               ROW_NUMBER() OVER (
                 PARTITION BY dr.symbol
                 ORDER BY dr.date DESC, dr.rank ASC
               ) AS rn
          FROM daily_recommendations dr
          LEFT JOIN stocks s ON s.symbol = dr.symbol
         WHERE dr.date <= ?
           AND dr.symbol IN (${placeholders})
        )
      SELECT *
        FROM ranked
       WHERE rn = 1
    `).bind(sourceRecoDate, ...symbolChunk).all<any>().catch(() => ({ results: [] as any[] }))
    results.push(...(chunkRows ?? []))
  }

  // predictions lives in learning-db; a same-SQL join with core tables fails after the domain split.
  const ensembleKeys = results
    .map((row: any) => ({ stockId: Number(row.stock_id), date: String(row.recommendation_date ?? '') }))
    .filter((key) => Number.isFinite(key.stockId) && key.date)
  if (ensembleKeys.length > 0) {
    const forecastByKey = new Map<string, unknown>()
    for (let offset = 0; offset < ensembleKeys.length; offset += PENDING_BUY_KEY_CHUNK_SIZE) {
      const keyChunk = ensembleKeys.slice(offset, offset + PENDING_BUY_KEY_CHUNK_SIZE)
      const keyPlaceholders = keyChunk.map(() => '(?, ?)').join(',')
      const { results: ensembleRows } = await learningDb.prepare(`
        WITH keys(prediction_date, stock_id) AS (VALUES ${keyPlaceholders})
        SELECT keys.stock_id, keys.prediction_date,
               (SELECT p.forecast_data
                  FROM predictions p
                 WHERE p.prediction_date = keys.prediction_date
                   AND p.stock_id = keys.stock_id
                   AND p.model_name = 'ensemble'
                 ORDER BY p.generated_at DESC, p.id DESC
                 LIMIT 1) AS forecast_data
          FROM keys
      `).bind(...keyChunk.flatMap((key) => [key.date, key.stockId])).all<any>().catch(() => ({ results: [] as any[] }))
      // M2: compact rows are hydrated before the card reads them (main moved this read to learning-db).
      await hydratePredictionRows(env, ensembleRows ?? [], 'forecast_data')
      for (const row of ensembleRows ?? []) forecastByKey.set(`${Number(row.stock_id)}|${row.prediction_date}`, row.forecast_data)
    }
    for (const row of results) {
      row.prediction_forecast_data = forecastByKey.get(`${Number(row.stock_id)}|${row.recommendation_date}`) ?? null
    }
  }

  // Bind per-model rows to each stock's own (recommendation_date, stock_id) via
  // idx_pred_date_stock_model_generated so display matches pendingBuyOrchestrator's
  // exact-date contract and never pulls stale earlier-date or retired-model rows.
  const perModelKeyMap = new Map<string, { stockId: number; date: string }>()
  for (const key of ensembleKeys) {
    perModelKeyMap.set(`${key.stockId}|${key.date}`, key)
  }
  const perModelKeys = [...perModelKeyMap.values()]
  const perModelByKey = new Map<string, any[]>()
  for (let offset = 0; offset < perModelKeys.length; offset += PENDING_BUY_PER_MODEL_KEY_CHUNK_SIZE) {
    const chunk = perModelKeys.slice(offset, offset + PENDING_BUY_PER_MODEL_KEY_CHUNK_SIZE)
    const perModelPlaceholders = chunk.map(() => '(?, ?)').join(',')
    const { results: perModelRows } = await learningDb.prepare(`
      WITH keys(prediction_date, stock_id) AS (VALUES ${perModelPlaceholders}),
           ranked AS (
             SELECT p.stock_id, p.prediction_date, p.model_name, p.signal_raw, p.direction_accuracy, p.forecast_data,
                    ROW_NUMBER() OVER (
                      PARTITION BY p.prediction_date, p.stock_id, p.model_name
                      ORDER BY
                        p.generated_at DESC,
                        p.id DESC
                    ) AS rn
               FROM predictions p
               JOIN keys
                 ON p.prediction_date = keys.prediction_date
                AND p.stock_id = keys.stock_id
              WHERE p.model_name != 'ensemble'
                AND p.model_name NOT LIKE '%::challenger'
           )
      SELECT stock_id, prediction_date, model_name, signal_raw, direction_accuracy, forecast_data
        FROM ranked
       WHERE rn = 1
       ORDER BY stock_id, model_name
    `).bind(
      ...chunk.flatMap((key) => [key.date, key.stockId]),
    ).all<any>().catch(() => ({ results: [] as any[] }))
    for (const row of perModelRows ?? []) {
      const mapKey = `${Number(row.stock_id)}|${String(row.prediction_date ?? '')}`
      const list = perModelByKey.get(mapKey) ?? []
      list.push(row)
      perModelByKey.set(mapKey, list)
    }
  }

  const contextBySymbol = new Map<string, any>()
  for (const row of results ?? []) {
    const forecastData = parsePredictionForecastData(row.prediction_forecast_data)
    const scoreSnapshot = readScoreV2Snapshot(row as ScoreV2StorageRow)
    const scoreV2 = scoreSnapshot ? serializeScoreV2Snapshot(scoreSnapshot) : null
    const persistedAlphaContext = parsePredictionForecastData(row.alpha_context)
    const persistedAlphaAllocation = parsePredictionForecastData(row.alpha_allocation)
    const alphaContext = forecastData?.alpha_context ?? persistedAlphaContext ?? null
    const alphaAllocation = forecastData?.alpha_allocation ?? persistedAlphaAllocation ?? null
    const l4SparseAllocation = buildSparseAllocationSummary(alphaAllocation)
    if (!forecastData) {
      contextBySymbol.set(row.symbol, {
        score_v2: scoreV2,
        stock_id: row.stock_id,
        recommendation_date: row.recommendation_date,
        market_segment: row.market_segment,
        recommendation_lane: row.recommendation_lane,
        alpha_context: alphaContext,
        alpha_allocation: alphaAllocation,
        l4_sparse_allocation: l4SparseAllocation,
      })
      continue
    }
    const mlVoteSummary = resolveMlVoteSummary(
      row.ml_vote_summary,
      buildMlVoteSummary(forecastData, perModelByKey.get(`${Number(row.stock_id)}|${String(row.recommendation_date ?? '')}`) ?? []),
    )
    contextBySymbol.set(row.symbol, {
      score_v2: scoreV2,
      stock_id: row.stock_id,
      recommendation_date: row.recommendation_date,
      market_segment: row.market_segment,
      recommendation_lane: row.recommendation_lane,
      prediction_forecast_data: row.prediction_forecast_data,
      alpha_context: alphaContext,
      alpha_allocation: alphaAllocation,
      l4_sparse_allocation: l4SparseAllocation,
      ml_vote_summary: mlVoteSummary,
      market_watch_point: buildMarketStructureWatchPoint(alphaContext),
      ml_watch_point: buildMlVoteWatchPoint(mlVoteSummary),
    })
  }

  return pendingBuys.map((item) => {
    const symbol = String(item.symbol ?? '').trim()
    const context = contextBySymbol.get(symbol)
    const fallbackScoreV2 = item.score_v2
      ?? null
    if (!context) {
      return {
        ...item,
        score_v2: fallbackScoreV2,
        institutional_raw_today: item.institutional_raw_today ?? institutionalRawBySymbol.get(symbol) ?? null,
        broker_top_flows_today: item.broker_top_flows_today ?? brokerTopFlowsBySymbol.get(symbol) ?? null,
      }
    }
    let watchPoints = Array.isArray(item.watch_points) ? item.watch_points : []
    watchPoints = appendUniqueWatchPoint(watchPoints, context.market_watch_point)
    watchPoints = appendUniqueWatchPoint(watchPoints, context.ml_watch_point)
    return {
      ...item,
      score_v2: context.score_v2 ?? fallbackScoreV2,
      stock_id: item.stock_id ?? context.stock_id ?? null,
      recommendation_date: item.recommendation_date ?? context.recommendation_date ?? null,
      market_segment: item.market_segment ?? context.market_segment ?? null,
      recommendation_lane: item.recommendation_lane ?? context.recommendation_lane ?? null,
      alpha_context: context.alpha_context,
      alpha_allocation: context.alpha_allocation,
      l4_sparse_allocation: context.l4_sparse_allocation,
      ml_vote_summary: context.ml_vote_summary,
      prediction_forecast_data: context.prediction_forecast_data,
      watch_points: watchPoints,
      institutional_raw_today: item.institutional_raw_today ?? institutionalRawBySymbol.get(symbol) ?? null,
      broker_top_flows_today: item.broker_top_flows_today ?? brokerTopFlowsBySymbol.get(symbol) ?? null,
    }
  })
}

function removeLegacyPendingBuyScoreFields(item: Record<string, any>): Record<string, any> {
  const {
    score: _score,
    total_score: _totalScore,
    chip_score: _chipScore,
    tech_score: _techScore,
    ml_score: _mlScore,
    momentum_score: _momentumScore,
    score_components: _scoreComponents,
    ...rest
  } = item
  return rest
}

function stripLegacyPendingBuyRunHistory(runHistory: any): any {
  if (!Array.isArray(runHistory?.runs)) return runHistory
  return {
    ...runHistory,
    runs: runHistory.runs.map((run: any) => ({
      ...run,
      items: Array.isArray(run.items)
        ? run.items.map((item: Record<string, any>) => removeLegacyPendingBuyScoreFields(item))
        : [],
    })),
  }
}

async function resolvePendingBuySourceRecoDate(
  env: Bindings,
  pendingDate: string,
  meta: Record<string, any> | null | undefined,
): Promise<string> {
  const persisted = typeof meta?.source_reco_date === 'string'
    ? meta.source_reco_date.trim()
    : ''
  if (persisted && persisted < pendingDate) return persisted

  const row = await databaseForDataDomain(env, 'core').prepare(`
    SELECT date
      FROM daily_recommendations
     WHERE date < ?
       AND signal IS NOT NULL
       AND confidence IS NOT NULL
       AND score_components LIKE '%score_v2%'
     ORDER BY date DESC
     LIMIT 1
  `).bind(pendingDate).first<{ date: string }>()
  return row?.date ?? pendingDate
}

async function reconcileLegacyP6DisplayMeta(
  env: Bindings,
  snapshotDate: string,
  meta: Record<string, any> | null | undefined,
): Promise<Record<string, any> | null | undefined> {
  const legacyError = String(meta?.error_message ?? '')
  if (!legacyError.includes('[P6]') || !/no such table:\s*screener_momentum_snapshots/i.test(legacyError)) {
    return meta
  }
  try {
    const { readCurrentZone } = await import('../lib/momentumZone')
    const current = await readCurrentZone(databaseForDataDomain(env, 'market'))
    const rank = current.percentile_rank == null ? 'n/a' : current.percentile_rank.toFixed(4)
    return {
      ...(meta ?? {}),
      error_message: `P6 owner 已改回 Market D1（${current.date ?? 'latest'} zone=${current.zone} rank=${rank}）；${snapshotDate} 歷史 setup 紀錄仍保留 halted（不重放以避免 look-ahead）`,
      p6_runtime_reconciliation: {
        status: 'owner_repaired_historical_run_not_replayed',
        production_effect: false,
        database_owner: 'market',
        evidence_date: current.date,
        zone: current.zone,
        percentile_rank: current.percentile_rank,
        original_error_code: 'legacy_core_d1_table_owner_mismatch',
        historical_run_replayed: false,
      },
    }
  } catch {
    return meta
  }
}
function buildPendingBuyExecutionPolicy(meta: Record<string, any> | null | undefined, sourceRecoDate: string): Record<string, any> {
  const rawFinalBuyLimit = meta?.final_buy_limit ?? meta?.execution_pool_limit
  const finalBuyLimit = Number(rawFinalBuyLimit)
  return {
    schema_version: 'pending_buy_execution_policy_v1',
    execution_pool_policy: 'l4_sparse_final_buy_only',
    allocator_owner: 'layer4_sparse_allocation',
    allocation_engine: 'sparse_tangent_inverse_risk',
    source_reco_date: sourceRecoDate,
    final_buy_limit: rawFinalBuyLimit != null && Number.isFinite(finalBuyLimit) ? finalBuyLimit : null,
    capacity_policy: 'maximum_capacity_not_minimum_fill',
    watch_fallback_allowed: false,
    ml_watch_rows_executable: false,
    raw_recommendation_rows_executable: false,
    l4_zero_selection_allowed: true,
    legacy_topk_fallback_allowed: false,
    required_daily_recommendation_evidence: [
      'has_buy_signal=1',
      'alpha_allocation.selected=1',
      'alpha_allocation.engine=sparse_tangent_inverse_risk',
    ],
  }
}

// Auth middleware supporting both internal token and approved JWT sessions.

const paperAuth = async (
  c: Context<{ Bindings: Bindings; Variables: Variables }>,
  next: () => Promise<void>,
) => {
  const denied = await requirePaperOwner(c)
  if (denied) return denied
  await next()
}

paper.use('*', paperAuth)

// GET /api/paper/account — account snapshot.

paper.get('/account', async (c) => {
  const acc = await paperDomainDatabase(c.env).prepare(
    'SELECT * FROM paper_accounts WHERE id=?'
  ).bind(ACCOUNT_ID).first<any>()

if (!acc) return c.json({ error: '找不到 paper account，請先完成 migration' }, 404)
  return c.json({ status: 'success', account: acc })
})

// GET /api/paper/positions — open positions plus settlement summary.

paper.get('/positions', async (c) => {
  c.header('Cache-Control', 'no-store, max-age=0')
  c.header('Pragma', 'no-cache')
  const acc = await paperDomainDatabase(c.env).prepare(
    'SELECT cash, initial_cash FROM paper_accounts WHERE id=?'
  ).bind(ACCOUNT_ID).first<any>()
  if (!acc) return c.json({ error: '找不到 paper account' }, 404)

  const { results: positions } = await paperDomainDatabase(c.env).prepare(
    'SELECT * FROM paper_positions WHERE account_id=? AND shares>0 ORDER BY symbol'
  ).bind(ACCOUNT_ID).all<any>()
  const positionSymbols = [...new Set((positions ?? []).map((p: any) => String(p.symbol ?? '').trim()).filter(Boolean))]

// Intraday pricing ladder during TW market hours (09:00-13:30).
  const isMarketOpen = isTwIntradayTradingMinute()

// Tier 1: KV intraday snapshots populated by `pollIntradayStopLoss`.
  const intradayMap = new Map<string, number>()
  const intradaySnapshotMap = isMarketOpen && positionSymbols.length
    ? await getIntradayPriceMap(c.env.KV, positionSymbols)
    : new Map()
  if (isMarketOpen && positions?.length) {
    for (const pos of positions ?? []) {
      const snapshot = intradaySnapshotMap.get(pos.symbol)
      if (snapshot) intradayMap.set(pos.symbol, snapshot.price)
    }
  }

// Tier 1b: post-close quote snapshots refreshed after 13:30 for readability.
  const postCloseMap = !isMarketOpen && positionSymbols.length
    ? await getPostClosePriceMap(c.env.KV, positionSymbols)
    : new Map()

// Tier 2: DB end-of-day OHLCV fallback by symbol.
  let totalPositionValue = 0
  const canonicalLifecycleMap = new Map<string, any>()
  let positionBuyOrders: any[] = []
  if (positions?.length) {
    const symbols = positionSymbols
    if (symbols.length > 0) {
      const placeholders = symbols.map(() => '?').join(',')
      const orderLimit = Math.min(200, Math.max(80, symbols.length * 8))
      const { results: buyOrders } = await paperDomainDatabase(c.env).prepare(`
        SELECT symbol, note, created_at
          FROM paper_orders
         WHERE account_id = ?
           AND symbol IN (${placeholders})
           AND side = 'buy'
         ORDER BY id DESC
         LIMIT ${orderLimit}
      `).bind(ACCOUNT_ID, ...symbols).all<any>()
      positionBuyOrders = buyOrders ?? []
      for (const order of buyOrders ?? []) {
        const symbol = String(order.symbol ?? '').trim()
        if (!symbol || canonicalLifecycleMap.has(symbol)) continue
        const lifecycle = extractCanonicalTradeLifecycleFromOrderNote(order.note)
        if (!lifecycle) continue
        canonicalLifecycleMap.set(symbol, {
          ...lifecycle,
          created_at: order.created_at ?? lifecycle.created_at ?? null,
          entry_owner: lifecycle.owners?.entry ?? null,
          exit_owner: lifecycle.owners?.exit ?? null,
          context_owner: lifecycle.owners?.context ?? null,
          entry_source: lifecycle.entry?.source ?? null,
          exit_input_source: lifecycle.exit_input_source ?? lifecycle.entry?.source ?? null,
        })
      }
    }
  }
  const l4Context = positions?.length
    ? await loadPositionL4Context(c.env, new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10))
    : { status: 'unavailable' as const, reason: 'no_positions' }
  const swingCfg = positions?.length ? await getTradingConfig(c.env.KV).catch(() => null) : null
  const swingClosed = closureMemo(c.env.KV)
  const swingToday = twToday()
  const lifecycleOf = (pos: any) => normalizeCanonicalTradeLifecycle(pos.trade_lifecycle_json) ?? canonicalLifecycleMap.get(pos.symbol) ?? null
  // Ê of each holding from the head plan and from the plan its entry used (l4_plan_id on the entry-date buys).
  const ehatSwing = new Map((positions ?? []).map((pos: any) => {
    let swing = null
    try { swing = readSwingState(lifecycleOf(pos)) } catch { swing = null }
    return [pos.symbol as string, swing]
  }))
  const ehatEntryRefs = entryPlanRefs(positionBuyOrders, new Map((positions ?? []).map((pos: any) =>
    [pos.symbol, ehatSwing.get(pos.symbol)?.entryDate ?? (typeof pos.entry_date === 'string' ? pos.entry_date.slice(0, 10) : null)])))
  const checkedDates = [...ehatSwing.values()].map(state => state?.decayCheckedSignalDate).filter((d): d is string => !!d).sort()
  let ehatHead = new Map<string, PlanTargetRow>(), ehatEntryRows = new Map<string, PlanTargetRow>(), ehatReadError: string | null = null
  let decayChecks = new Map<string, DecayCheckRecord[]>()
  if (positionSymbols.length) {
    try {
      ;[ehatHead, ehatEntryRows] = await Promise.all([readHeadPlanTargets(paperDomainDatabase(c.env), positionSymbols),
        readEntryPlanTargets(paperDomainDatabase(c.env), ehatEntryRefs)])
    } catch { ehatReadError = 'ehat_plan_query_failed' }
    if (checkedDates.length) decayChecks = await readDecayChecks(paperDomainDatabase(c.env),
      positionSymbols.filter(symbol => ehatSwing.get(symbol)?.decayCheckedSignalDate), checkedDates[0]).catch(() => new Map())
  }
  const decaySchedule = [...ehatSwing.values()].some(Boolean) ? await nextDecayCheck(Date.now(), swingClosed).catch(() => null) : null
  const ehatCost = costHurdle(swingCfg)
  // Card #208 (r1 suggestion #3): reuse per-symbol cache on both intraday and off-hours reads,
  // and on weekends/holidays resolve against the latest completed trading session so the badge stays visible.
  let haltedDisplaySession = swingToday
  let haltedDisplayTtlMs: number | undefined
  if (!isMarketOpen && positionSymbols.length) {
    const isWeekend = [0, 6].includes(new Date(`${swingToday}T00:00:00.000Z`).getUTCDay())
    const isHoliday = !isWeekend && Boolean(await c.env.KV.get(`holiday:${swingToday}`).catch(() => null))
    if (isWeekend || isHoliday) {
      haltedDisplaySession = await getPrevTradingDay(databaseForDataDomain(c.env, 'core'), c.env.KV, swingToday).catch(() => swingToday)
      haltedDisplayTtlMs = 5 * 86_400_000
    }
  }
  const haltedHoldingsMap = positionSymbols.length
    ? (await resolveConfirmedHaltedHoldings(c.env, {
      sessionDate: haltedDisplaySession,
      symbols: positionSymbols,
      mode: haltedDisplaySession < swingToday ? 'eod' : 'intraday',
      liveQuotes: isMarketOpen
        ? intradaySnapshotMap
        : haltedDisplaySession === swingToday
          ? postCloseMap
          : undefined,
      eodCloseMarks: haltedDisplaySession < swingToday
        ? new Map([...postCloseMap].map(([symbol, snap]) => [symbol, { price: snap.price, date: snap.trade_date }]))
        : undefined,
      reuseIntradayCache: true,
      refreshTtlMs: haltedDisplayTtlMs,
    }).catch(() => ({ halted: new Map<string, HaltedHoldingRecord>() }))).halted
    : new Map<string, HaltedHoldingRecord>()
  const enriched = await Promise.all((positions ?? []).map(async (pos: any) => {
    const haltedInfo = haltedHoldingsMap.get(pos.symbol) ?? null
    const postClosePrice = postCloseMap.get(pos.symbol)
    const intradaySnapshot = intradaySnapshotMap.get(pos.symbol)
    const intradayQuoteAgeMs = intradaySnapshot
      ? Math.max(0, Date.now() - Date.parse(intradaySnapshot.as_of))
      : null
    const intradayQuoteFresh = intradayQuoteAgeMs != null && intradayQuoteAgeMs <= INTRADAY_PRICE_DISPLAY_MAX_AGE_MS
    const currentPrice = haltedInfo
      ? haltedInfo.last_close
      : (intradaySnapshot?.price ?? postClosePrice?.price ?? await getLatestPriceByDomain(c.env, pos.symbol))
    const marketValue  = currentPrice ? currentPrice * pos.shares : 0
    const costBasis    = pos.avg_cost * pos.shares
    const unrealizedPnl    = marketValue - costBasis
    const unrealizedPnlPct = costBasis > 0 ? (unrealizedPnl / costBasis * 100) : 0
    const rawCanonicalLifecycle = lifecycleOf(pos)
    const swing=readSwingState(rawCanonicalLifecycle)
    const swingExit = swing
      ? swingCfg ? await swingExitView(swing, swingCfg, swingToday, swingClosed) : { error: 'trading_config_unavailable' }
      : null
    const canonicalLifecycle = rawCanonicalLifecycle
    const tp1Price = swing ? null : finiteNumber(pos.tp1_price)
    const tp2Price = swing ? null : finiteNumber(pos.tp2_price)
    totalPositionValue += marketValue

    return {
      symbol:           pos.symbol,
      name:             pos.name,
      shares:           pos.shares,
      avg_cost:         Math.round(pos.avg_cost * 100) / 100,
      entry_price:      pos.entry_price ? Math.round(pos.entry_price * 100) / 100 : null,
      entry_date:       pos.entry_date,
      current_price:    currentPrice,
      market_value:     Math.round(marketValue),
      unrealized_pnl:   Math.round(unrealizedPnl),
      unrealized_pnl_pct: Math.round(unrealizedPnlPct * 100) / 100,
      price_source:     haltedInfo
        ? haltedInfo.source
        : intradaySnapshot
          ? intradayQuoteFresh ? 'intraday' as const : 'intraday_stale' as const
          : postClosePrice
            ? postClosePrice.source
            : isMarketOpen
              ? 'realtime_unavailable_eod_reference' as const
              : 'eod' as const,
      halted:           Boolean(haltedInfo),
      halted_valuation_date: haltedInfo?.price_date ?? null,
      halted_start_date: haltedInfo?.halt_start_date ?? null,
      halted_official_source: haltedInfo?.official_source ?? null,
      halted_trading_days: haltedInfo?.halted_trading_days ?? null,
      quote_status:     haltedInfo ? 'reference' as const : intradaySnapshot ? intradayQuoteFresh ? 'fresh' as const : 'stale' as const : isMarketOpen ? 'unavailable' as const : 'reference' as const,
      quote_is_fresh:   intradayQuoteFresh,
      quote_as_of:      intradaySnapshot?.as_of ?? null,
      quote_source_time: intradaySnapshot?.quote_time ?? null,
      quote_age_ms:     intradayQuoteAgeMs,
// Refresh stop-loss / take-profit state when a fresher price arrives.
      initial_stop:     pos.initial_stop ? Math.round(pos.initial_stop * 10) / 10 : null,
      trailing_stop:    pos.trailing_stop ? Math.round(pos.trailing_stop * 10) / 10 : null,
      tp1_price:        tp1Price ? Math.round(tp1Price * 10) / 10 : null,
      tp2_price:        tp2Price ? Math.round(tp2Price * 10) / 10 : null,
      tp1_source:       swing ? null : canonicalLifecycle?.exit?.tp1Source ?? null,
      tp1_hit:          !!pos.tp1_hit,
      canonical_trade_lifecycle: canonicalLifecycle,
      swing_exit: swingExit,
      l4_assessment: positionL4Assessment(l4Context, pos.symbol),
      ehat_latest: ehatReadError ? { status: 'missing' as const, reason: ehatReadError, signal_date: null, plan_id: null }
        : ehatFromPlanRow(ehatHead.get(pos.symbol), pos.symbol),
      ehat_entry: ehatReadError ? { status: 'missing' as const, reason: ehatReadError, signal_date: null, plan_id: null }
        : entryEhat(pos.symbol, ehatEntryRefs.get(pos.symbol), ehatEntryRows),
      decay_state: decayState(swing, swingCfg, decaySchedule, decayChecks.get(pos.symbol)),
      cost_hurdle: ehatCost,
    }
  }))

  const settlement = await getUnsettledSettlementSummary(paperDomainDatabase(c.env), ACCOUNT_ID)
  const corporateBounds = await corporateAccountRiskBounds(c.env, ACCOUNT_ID,
    new Map(enriched.map((position: any) => [position.symbol, Number(position.current_price)])))
  const totalValue    = computePaperTotalValue({
    settledCash: acc.cash,
    positionsValue: totalPositionValue,
    netUnsettledSettlement: settlement.netUnsettledSettlement,
    corporateReceivablesValue: corporateBounds.lower,
  })
  const totalPnl      = totalValue - acc.initial_cash
  const totalPnlPct   = acc.initial_cash > 0 ? (totalPnl / acc.initial_cash * 100) : 0

  return c.json({
    status: 'success',
    positions: enriched,
    summary: {
      cash:             Math.round(acc.cash),
      positions_value:  Math.round(totalPositionValue),
      unsettled_buy_amount: Math.round(settlement.unsettledBuyAmount),
      unsettled_sell_amount: Math.round(settlement.unsettledSellAmount),
      net_unsettled_settlement: Math.round(settlement.netUnsettledSettlement),
      corporate_receivables_value: corporateBounds.complete ? corporateBounds.lower : null,
      valuation_complete: corporateBounds.complete,
      unpriced_rights: corporateBounds.unpricedRights,
      nav_lower_bound: totalValue,
      nav_upper_bound: totalValue + corporateBounds.upper - corporateBounds.lower,
      total_value:      corporateBounds.complete ? Math.round(totalValue) : null,
      initial_cash:     acc.initial_cash,
      total_pnl:        corporateBounds.complete ? Math.round(totalPnl) : null,
      total_pnl_pct:    corporateBounds.complete ? Math.round(totalPnlPct * 100) / 100 : null,
    },
  })
})

// GET /api/paper/pnl — PnL snapshots for the recent window.

paper.get('/pnl', async (c) => {
  const acc = await paperDomainDatabase(c.env).prepare(
    'SELECT cash, initial_cash FROM paper_accounts WHERE id=?'
  ).bind(ACCOUNT_ID).first<any>()
  if (!acc) return c.json({ error: '找不到 paper account' }, 404)

  const { results: snapshots } = await paperDomainDatabase(c.env).prepare(
    'SELECT date, total_value, pnl, pnl_pct, benchmark_value, twii_value, max_drawdown_to_date, sharpe_30d, sortino_30d, calmar, cagr FROM paper_daily_snapshots WHERE account_id=? ORDER BY date ASC'
  ).bind(ACCOUNT_ID).all<any>()
  const snapshotRows = snapshots ?? []
  const snapshotDates = snapshotRows.map((row) => String(row.date ?? '').slice(0, 10))
  // Same valuation session as the row's 0050 benchmark_value and twii_value.
  const etfBenchmarks = await loadPaperEtfBenchmarks(
    databaseForDataDomain(c.env, 'core'),
    databaseForDataDomain(c.env, 'market'),
    snapshotDates,
    PAPER_ADJUSTED_BENCHMARK_SYMBOLS,
    c.env.KV,
  )

  return c.json({
    status: 'success',
    initial_cash: acc.initial_cash,
    current_cash: Math.round(acc.cash),
    benchmark_symbols: PAPER_EXTRA_BENCHMARK_SYMBOLS,
    // etf_benchmarks[*] (including '0050') are adj_close marks; benchmark_value/twii_value are raw.
    benchmark_price_basis: PAPER_BENCHMARK_PRICE_BASIS,
    snapshots: snapshotRows.map((row) => ({
      ...row,
      etf_benchmarks: etfBenchmarks[String(row.date ?? '').slice(0, 10)] ?? {},
    })),
  })
})

// GET /api/paper/orders — paginated order history, default 50 per page.
paper.get('/rotation-audit', async (c) => {
  if (c.env.PAPER_DAILY_PLAN_OWNER !== 'premarket_once_v1') return c.json({items: [], policy_active: false})
  const {results} = await paperDomainDatabase(c.env).prepare(`WITH latest AS (
    SELECT *,ROW_NUMBER() OVER(PARTITION BY order_id ORDER BY as_of_date DESC) AS rn
    FROM paper_rotation_outcomes_v1 WHERE account_id=?)
    SELECT payload_json FROM latest WHERE rn=1 ORDER BY order_id DESC LIMIT 20`).bind(ACCOUNT_ID).all<{payload_json:string}>()
  return c.json({items:results.map(r=>JSON.parse(r.payload_json)),policy_active:true})
})

paper.get('/orders', async (c) => {
  const requestedLimit = Number(c.req.query('limit') ?? 50)
  const limit = Number.isSafeInteger(requestedLimit) ? Math.min(Math.max(requestedLimit, 1), 200) : 50
  const requestedPage = Number(c.req.query('page') ?? 1)
  const pageNumber = Number.isSafeInteger(requestedPage) ? Math.max(requestedPage, 1) : 1
  const db = paperDomainDatabase(c.env)
  const count = await db.prepare(
    'SELECT COUNT(*) AS total FROM paper_orders WHERE account_id=?'
  ).bind(ACCOUNT_ID).first<{ total: number }>()
  const total = Number(count?.total ?? 0)
  const totalPages = Math.ceil(total / limit)
  const page = Math.min(pageNumber, Math.max(totalPages, 1))
  const { results } = await db.prepare(
    'SELECT * FROM paper_orders WHERE account_id=? ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?'
  ).bind(ACCOUNT_ID, limit, (page - 1) * limit).all<any>()

  const orders = (results ?? []).map((order: any) => {
    if (String(order.side ?? '').toLowerCase() !== 'sell') return order

    const note = parseSellOrderNote(order.note)
    const realizedPnl = estimateSellOrderRealizedPnl(order)
    const notePct = Number(note.realized_pnl_pct)
    const entryPrice = Number(note.entry_price)
    const shares = Number(order.shares)
    const fallbackPct = realizedPnl != null && Number.isFinite(entryPrice) && entryPrice > 0 && Number.isFinite(shares) && shares > 0
      ? Math.round((realizedPnl / (entryPrice * shares) * 100) * 100) / 100
      : null

    const basis = sellOrderRealizedPnlBasis(order)

    return {
      ...order,
      realized_pnl: realizedPnl,
      realized_pnl_pct: Number.isFinite(notePct) ? notePct : fallbackPct,
      realized_pnl_basis: basis,
      realized_pnl_legacy: isLegacyRealizedPnlBasis(basis),
    }
  })

  return c.json({ status: 'success', orders, page, pageSize: limit, total, totalPages })
})

// GET /api/paper/realized — server-side realized PnL summary.

paper.get('/realized', async (c) => {
  const { results: sells } = await paperDomainDatabase(c.env).prepare(
    'SELECT id, symbol, price, shares, commission, tax, note, created_at FROM paper_orders WHERE account_id=? AND side=? ORDER BY created_at ASC, id ASC'
  ).bind(ACCOUNT_ID, 'sell').all<any>()

  let totalPnl = 0
  let v2Count = 0
  let v2Pnl = 0
  let legacyCount = 0
  let legacyPnl = 0
  let legacyLastOrderId: number | null = null
  let legacyLastAt: string | null = null
  const legacyByBasis = {
    [REALIZED_PNL_LEGACY_UNVERSIONED]: { count: 0, pnl: 0 },
    [REALIZED_PNL_FALLBACK_BASIS]: { count: 0, pnl: 0 },
  }

  for (const sell of (sells ?? [])) {
    const pnl = estimateSellOrderRealizedPnl(sell) ?? 0
    totalPnl += pnl
    const basis = sellOrderRealizedPnlBasis(sell)
    if (!isLegacyRealizedPnlBasis(basis)) {
      v2Count += 1
      v2Pnl += pnl
    } else {
      legacyCount += 1
      legacyPnl += pnl
      const orderId = Number(sell.id)
      if (Number.isFinite(orderId) && (legacyLastOrderId == null || orderId >= legacyLastOrderId)) {
        legacyLastOrderId = orderId
        legacyLastAt = typeof sell.created_at === 'string' ? sell.created_at : null
      }
      if (basis === REALIZED_PNL_LEGACY_UNVERSIONED || basis === REALIZED_PNL_FALLBACK_BASIS) {
        legacyByBasis[basis].count += 1
        legacyByBasis[basis].pnl += pnl
      }
    }
  }

  return c.json({
    status: 'success',
    totalRealizedPnl: totalPnl,
    tradeCount: (sells ?? []).length,
    basisBreakdown: {
      [REALIZED_PNL_BASIS]: { count: v2Count, pnl: v2Pnl },
      legacy: {
        count: legacyCount,
        pnl: legacyPnl,
        lastOrderId: legacyLastOrderId,
        lastAt: legacyLastAt,
      },
    },
    legacyByBasis,
    legacyBasisNote: legacyCount > 0 && legacyLastOrderId != null
      ? `id≤${legacyLastOrderId} 的賣單以首筆成交價計成本、未含買進手續費（未回填）`
      : null,
  })
})

// GET /api/paper/journal — server-side trade journal with FIFO matching.

paper.get('/journal', async (c) => {
  const { results: allOrders } = await paperDomainDatabase(c.env).prepare(
    'SELECT symbol, side, price, shares, commission, tax, note, created_at FROM paper_orders WHERE account_id=? ORDER BY created_at ASC'
  ).bind(ACCOUNT_ID).all<any>()

  if (!allOrders?.length) return c.json({ status: 'success', metrics: null })

  // FIFO matching: per-symbol buy queue
  const buyQueues = new Map<string, { price: number; shares: number; date: string }[]>()
  const trades: { symbol: string; pnl: number; holdDays: number; legacy: boolean }[] = []

  for (const order of allOrders) {
    if (order.side === 'buy') {
      const q = buyQueues.get(order.symbol) ?? []
      q.push({ price: order.price, shares: order.shares ?? 0, date: order.created_at })
      buyQueues.set(order.symbol, q)
    } else if (order.side === 'sell') {
      let remainShares = order.shares ?? 0
      const q = buyQueues.get(order.symbol) ?? []
      const note = parseSellOrderNote(order.note)
      const realizedPnl = estimateSellOrderRealizedPnl(order)

      if (realizedPnl != null) {
        const legacy = isLegacyRealizedPnlBasis(sellOrderRealizedPnlBasis(order))
        let holdDays = Number(note.days_held ?? 0)
        while (remainShares > 0 && q.length > 0) {
          const buy = q[0]
          const matched = Math.min(remainShares, buy.shares)
          if (!Number.isFinite(holdDays) || holdDays <= 0) {
            holdDays = Math.max(1, Math.round(
              (new Date(order.created_at).getTime() - new Date(buy.date).getTime()) / 86400000
            ))
          }
          buy.shares -= matched
          remainShares -= matched
          if (buy.shares <= 0) q.shift()
        }
        trades.push({ symbol: order.symbol, pnl: realizedPnl, holdDays: Number.isFinite(holdDays) ? holdDays : 0, legacy })
        continue
      }

      // Try entry_price from note first
      let noteEntry: number | null = null
      if (Number.isFinite(Number(note.entry_price))) noteEntry = Number(note.entry_price)

      while (remainShares > 0 && q.length > 0) {
        const buy = q[0]
        const matched = Math.min(remainShares, buy.shares)
        const entryPrice = noteEntry ?? buy.price
        const pnl = (order.price - entryPrice) * matched
        const holdDays = Math.max(1, Math.round(
          (new Date(order.created_at).getTime() - new Date(buy.date).getTime()) / 86400000
        ))
        trades.push({ symbol: order.symbol, pnl, holdDays, legacy: true })

        buy.shares -= matched
        remainShares -= matched
        if (buy.shares <= 0) q.shift()
      }

      // If no matching buys found, use note entry_price or sell price
      if (remainShares > 0) {
        const entryPrice = noteEntry ?? order.price
        const pnl = (order.price - entryPrice) * remainShares
        trades.push({ symbol: order.symbol, pnl, holdDays: 0, legacy: true })
      }
    }
  }

  if (!trades.length) return c.json({ status: 'success', metrics: null })

  const wins = trades.filter(t => t.pnl > 0)
  const losses = trades.filter(t => t.pnl <= 0)
  const winRate = trades.length > 0 ? wins.length / trades.length : 0
  const avgWin = wins.length > 0 ? wins.reduce((s, t) => s + t.pnl, 0) / wins.length : 0
  const avgLoss = losses.length > 0 ? Math.abs(losses.reduce((s, t) => s + t.pnl, 0) / losses.length) : 0
  const totalWins = wins.reduce((s, t) => s + t.pnl, 0)
  const totalLosses = Math.abs(losses.reduce((s, t) => s + t.pnl, 0))
  const profitFactor = totalLosses > 0 ? totalWins / totalLosses : totalWins > 0 ? Infinity : 0
  const expectancy = (winRate * avgWin) - ((1 - winRate) * avgLoss)
  const validHolds = trades.filter(t => t.holdDays > 0)
  const avgHoldDays = validHolds.length > 0
    ? Math.round(validHolds.reduce((s, t) => s + t.holdDays, 0) / validHolds.length)
    : 0
  const best = trades.reduce((a, b) => a.pnl > b.pnl ? a : b)
  const worst = trades.reduce((a, b) => a.pnl < b.pnl ? a : b)
  const legacyBasisTrades = trades.filter(t => t.legacy).length
  const currentBasisTrades = trades.length - legacyBasisTrades

  return c.json({
    status: 'success',
    metrics: {
      totalTrades: trades.length,
      legacyBasisTrades,
      currentBasisTrades,
      winRate,
      avgHoldDays,
      avgWin,
      avgLoss,
      profitFactor,
      expectancy,
      best: { symbol: best.symbol, pnl: best.pnl },
      worst: { symbol: worst.symbol, pnl: worst.pnl },
    }
  })
})

// GET /api/paper/quadrant-filter — T2 filter state for Bot Dashboard.

paper.get('/quadrant-filter', async (c) => {
  const date = c.req.query('date') ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const raw = await c.env.KV.get(`paper:quadrant_filter:${date}`, 'json')
  return c.json({ date, filters: raw ?? [] })
})

// Visible-page display polling reads the proxy streaming cache, not the minute trading loop.
paper.get('/display-quotes', async (c) => {
  c.header('Cache-Control', 'no-store')
  let symbols: string[]
  try { symbols = displayQuoteSymbols(c.req.query('symbols') ?? '') }
  catch { return c.json({error:'invalid_display_symbols'},400) }
  const now = new Date(), date = new Date(now.getTime()+8*3600_000).toISOString().slice(0,10)
  if (!symbols.length || !isTwIntradayTradingMinute(now) || await c.env.KV.get(`holiday:${date}`))
    return c.json({prices:{},market:null,status:'outside_session',observed_at:now.toISOString()})
  const cache = await caches.open('paper-display-quotes-v1')
  const key = new Request(`${new URL(c.req.url).origin}/__paper_display_quotes/${date}/${symbols.join(',')}`)
  const cached = await cache.match(key)
  if (cached) return c.json(await cached.json())
  if (!c.env.SHIOAJI_PROXY_URL) return c.json({prices:{},market:null,status:'unavailable'},503)
  try {
    const response = await fetch(`${c.env.SHIOAJI_PROXY_URL.replace(/\/$/,'')}/display-quotes`, {
      method:'POST', headers:{'Content-Type':'application/json',Authorization:`Bearer ${c.env.PROXY_SERVICE_TOKEN ?? ''}`},
      body:JSON.stringify({symbols}),signal:AbortSignal.timeout(2500),
    })
    if (!response.ok) throw new Error(`display_quotes_http_${response.status}`)
    const payload = await response.json() as {data?:Record<string,unknown>;market?:unknown}
    // 加權／櫃買／台指期與個股同一次 proxy 呼叫、同一個 10 秒快取；舊版 proxy 沒有 market 時三格都是 null。
    const result = {prices:projectDisplayQuotes(payload.data??{},symbols,Date.now()),market:projectDisplayMarket(payload.market,Date.now()),status:'ok',observed_at:new Date().toISOString()}
    c.executionCtx.waitUntil(cache.put(key,new Response(JSON.stringify(result),{headers:{'Content-Type':'application/json','Cache-Control':'public, max-age=10'}})))
    return c.json(result)
  } catch { return c.json({prices:{},market:null,status:'unavailable'},503) }
})

// GET /api/paper/pending-buys — current pending-buy snapshot for Bot Dashboard.
paper.get('/pending-buys', async (c) => {
  c.header('Cache-Control', 'no-store, max-age=0')
  const twToday = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const snapshot = await loadPendingBuySnapshot(c.env, twToday, { allowFallbackRecent: false })
  let displayMeta = await reconcileLegacyP6DisplayMeta(c.env, snapshot.date, snapshot.meta as Record<string, any> | null)
  // A run that never became today's finalized daily plan by 08:45 is shown as a failed flow, not ready.
  displayMeta = await premarketPublicationDisplayMeta(c.env, snapshot.date, displayMeta)
  const state = buildPendingBuyStateSummary(snapshot.pendingBuys, displayMeta)
  // SPEC §G.7 + SA 12/29 #1: surface degraded premarket status on today's pending-buy display meta
  // (reading restriction-deadline halt strictly from D1 pending_buy_runs, never KV).
  if (snapshot.date === twToday) {
    const [missingPremarket, restrictionsHalt] = await Promise.all([
      readPremarketMissingSourcesRecord(c.env.KV, twToday),
      snapshot.source === 'd1'
        ? Promise.resolve(
            snapshot.meta?.status === 'halted' && snapshot.meta?.error_message === PREMARKET_RESTRICTIONS_HALT_REASON
              ? { label: PREMARKET_RESTRICTIONS_HALT_LABEL }
              : null,
          )
        : readPremarketRestrictionsHaltRun(c.env, twToday).catch(() => null),
    ])
    const missingLabel = missingPremarket ? formatPremarketMissingSourcesLabel(missingPremarket.missing_sources) : null
    if ((missingPremarket && missingLabel) || restrictionsHalt) {
      displayMeta = {
        ...(displayMeta ?? {}),
        ...(missingPremarket && missingLabel
          ? {
              premarket_missing_sources: missingPremarket.missing_sources,
              premarket_missing_label: missingLabel,
            }
          : {}),
        ...(restrictionsHalt
          ? {
              premarket_restrictions_buy_halted: true,
              premarket_restrictions_halt_label: restrictionsHalt.label,
            }
          : {}),
      }
    }
  }
  const sourceRecoDate = await resolvePendingBuySourceRecoDate(
    c.env,
    snapshot.date,
    snapshot.meta as Record<string, any> | null,
  )
  const executionPolicy = buildPendingBuyExecutionPolicy(displayMeta, sourceRecoDate)
  const pendingBuys = await enrichPendingBuyContext(
    databaseForDataDomain(c.env, 'core'),
    databaseForDataDomain(c.env, 'learning'),
    databaseForDataDomain(c.env, 'market'),
    snapshot.pendingBuys,
    sourceRecoDate,
    c.env,
  )
  const runHistory = await loadPendingBuyRunHistory(c.env, twToday, { limit: 5 })
  const historyItemIds = [
    ...pendingBuys.map((item) => Number((item as any).id ?? 0)),
    ...runHistory.runs.flatMap((run) => (run.items ?? []).map((item) => Number((item as any).id ?? 0))),
  ]
  const [archivedItemIds, pendingRunsArchive] = await Promise.all([
    loadArchivedPendingBuyItemIds(paperDomainDatabase(c.env), historyItemIds),
    loadDrainedDatasetArchiveStatus(
      databaseForDataDomain(c.env, 'ops'),
      'paper_process_hot_v1',
      'pending_buy_runs',
      snapshot.requested_date,
    ),
  ])
  const annotateArchivedItem = <T extends Record<string, any>>(item: T): T => (
    archivedItemIds.has(Number(item?.id ?? 0))
      ? { ...item, archived: true, status_label: ARCHIVED_STATUS_LABEL }
      : item
  )
  const completedBuyItems = (runHistory.runs.find((run) => run.trade_date === snapshot.date && run.run_id === Number(snapshot.meta?.run_id))?.items ?? [])
    .filter((item) => ['filled', 'skipped', 'cancelled', 'expired', 'rejected'].includes(item.execution_status ?? ''))
  const allPreviewSymbols = [...new Set([
    ...snapshot.pendingBuys.map((item) => item.symbol),
    ...completedBuyItems.map((item) => item.symbol),
  ])]
  let executionPreviewError = false
  const executionPreviews = await loadPendingBuyExecutionPreviews(
    c.env, snapshot.date, allPreviewSymbols,
  ).catch((error) => {
    executionPreviewError = true
    console.warn('[paper/pending-buys] execution preview unavailable:', error)
    return new Map()
  })
  const pendingPrices = await getIntradayPriceMap(
    c.env.KV, allPreviewSymbols, 90_000,
  ).catch((error) => {
    console.warn('[paper/pending-buys] intraday prices unavailable:', error)
    return new Map()
  })
  const displayContext = await loadPendingDisplayContext(c.env, snapshot.date, [...pendingBuys, ...completedBuyItems])
  // Lets /bot tell a closed day apart before the open and after the close too. Same cache-only
  // closure reader as the premarket display (weekend, holiday:YYYY-MM-DD, recorded TWSE closure);
  // null when that lookup itself failed.
  const tradingDay = await recordedClosure(c.env.KV, twToday).then((closed) => !closed, () => null)
  const fallbackPreview = ['or15_vwap_v1', 'or15-5m-orl8-20-v1'].includes(String(c.env.PAPER_INTRADAY_ENTRY_OWNER ?? '').trim())
    ? { entry_owner: c.env.PAPER_INTRADAY_ENTRY_OWNER, or15: null, allocator: null }
    : null
  const previewForSymbol = (symbol: string) => (executionPreviewError ? null : (executionPreviews.get(symbol) ?? fallbackPreview))
  const pendingBuysForResponse = pendingBuys.map((item) => annotateArchivedItem({
    ...displayContext.get(item.symbol),
    ...removeLegacyPendingBuyScoreFields(item),
    execution_preview: previewForSymbol(item.symbol),
    ...(executionPreviewError ? { execution_preview_error: true } : {}),
    market_price: pendingPrices.get(item.symbol) ?? null,
  }))
  const completedBuysForResponse = completedBuyItems.map((item) => annotateArchivedItem({
    ...displayContext.get(item.symbol),
    ...removeLegacyPendingBuyScoreFields(item),
    execution_preview: previewForSymbol(item.symbol),
    ...(executionPreviewError ? { execution_preview_error: true } : {}),
    market_price: pendingPrices.get(item.symbol) ?? null,
  }))
  for (const run of runHistory.runs ?? []) {
    run.items = (run.items ?? []).map(annotateArchivedItem)
  }
  return c.json({
    requested_date: snapshot.requested_date,
    date: snapshot.date,
    session_date: twToday,
    trading_day: tradingDay,
    is_stale: snapshot.is_stale,
    resolved_from: snapshot.resolved_from,
    source: snapshot.source,
    execution_preview_error: executionPreviewError,
    ...(pendingRunsArchive.archived
      ? {
          archived: pendingBuysForResponse.length === 0,
          status_label: ARCHIVED_STATUS_LABEL,
          archived_before_date: pendingRunsArchive.archived_before_date,
        }
      : {}),
    meta: displayMeta ?? null,
    execution_policy: executionPolicy,
    state,
    pendingBuys: pendingBuysForResponse,
    completedBuys: completedBuysForResponse,
    runHistory: projectExpiredRunHistory(stripLegacyPendingBuyRunHistory(runHistory), snapshot.meta?.run_id, displayMeta),
  })
})

// GET /api/paper/execution-events — unified paper execution audit trail.

paper.get('/execution-events', async (c) => {
  const limit = Math.min(parseInt(c.req.query('limit') ?? '100'), 300)
  const { results } = await paperDomainDatabase(c.env).prepare(
    'SELECT * FROM paper_execution_events WHERE account_id=? ORDER BY created_at DESC LIMIT ?',
  ).bind(ACCOUNT_ID, limit).all<any>().catch(() => ({ results: [] as any[] }))

  return c.json({ status: 'success', events: results ?? [] })
})

// GET /api/paper/bar-health — today's minute-bar data health of the swing entry checks (feed source,
// switches, quote age, opening-range completeness, last bar error). One index-backed read (see
// paperBarHealth.ts); a 60 s isolate-memory copy collapses tabs polling together. No KV layer: the page polls
// every 60 s with the same TTL, so a KV copy would always be expired and only add a put per poll.
paper.get('/bar-health', async (c) => {
  c.header('Cache-Control', 'no-store')
  const today = twToday()
  try {
    const result = await cachedPaperRead(c, 'paper:bar-health:v1', today, 60,
      () => loadBarHealth(paperDomainDatabase(c.env), { accountId: ACCOUNT_ID, today }), undefined, { memoryOnly: true })
    return c.json(result)
  } catch (error) {
    console.warn('[paper/bar-health] read failed:', error)
    return c.json({ status: 'error', error: 'bar_health_unavailable' }, 503)
  }
})

/** Shared read-through copy of a paper display payload (memory + KV via workerReadCache; a throw is never stored).
 * `cacheable` keeps a degraded payload (a sub-read failed) from being shared for the whole TTL. */
async function cachedPaperRead<T>(c: Context<{ Bindings: Bindings; Variables: Variables }>, namespace: string, keyPath: string,
  ttlSeconds: number, build: () => Promise<T>, cacheable?: (value: T) => boolean, options: { memoryOnly?: boolean } = {}): Promise<T> {
  const cached = await readThroughWorkerCache(options.memoryOnly ? null : c.env.KV, workerReadCacheKey(namespace, { k: keyPath }), build,
    { ttlSeconds, cacheable, waitUntil: requestWaitUntil(c) })
  return cached.value
}

/** Ready pool means per plan, kept a week (memory + KV): matured labels of a sealed plan never change. */
function poolMeanCacheStore(c: Context<{ Bindings: Bindings; Variables: Variables }>): PoolMeanStore {
  const keyOf = (planId: string) => workerReadCacheKey('paper:pool-mean:v2', { plan: planId })
  return {
    async get(planId) {
      const raw = await c.env.KV.get(keyOf(planId))
      const value = raw ? JSON.parse(raw) as PoolOutcome : null
      return value?.status === 'ready' ? value : null
    },
    async put(planId, value) {
      await c.env.KV.put(keyOf(planId), JSON.stringify(value), { expirationTtl: 604800 })
    },
  }
}

// GET /api/paper/drawdown-check — current drawdown below the NAV high beside the backtest MDD and Monte Carlo
// p95 the backtest card shows, plus each R33 entry's E-hat vs its five-session pool-relative excess
// (paperDrawdownCheck.ts). Inputs change once a day (snapshot, labels), so one 10-minute cache entry.
paper.get('/drawdown-check', async (c) => {
  c.header('Cache-Control', 'no-store')
  const today = twToday()
  try {
    // F8 (Wei 12/25 AQ): when research routing config is missing/unreadable, do NOT return 503;
    // return current drawdown and mark reference as unavailable (never falling back to D1).
    const researchRouting = await freezeFlowRouting(c.env, ['research']).catch(() => null)
    const db = paperDomainDatabase(c.env)
    const [snap, { results: held }] = await Promise.all([
      loadLatestNavSnapshot(db, ACCOUNT_ID),
      db.prepare('SELECT symbol FROM paper_positions WHERE account_id=? AND shares>0').bind(ACCOUNT_ID).all<{ symbol: string }>(),
    ])
    const heldSymbols = new Set((held ?? []).map((row) => String(row.symbol)))
    let tradingConfigFailed = false
    const result = await cachedPaperRead(c, 'paper:drawdown-check:v3', drawdownCheckCacheKeyPath(today, snap, heldSymbols), 600,
      async () => {
        const trading = await getTradingConfig(c.env.KV).catch(() => null)
        tradingConfigFailed = trading == null
        const sharpeThreshold = trading?.risk?.sharpe_rolling_threshold ?? null
        return loadDrawdownCheck({
          paper: db,
          research: databaseForDataDomain(c.env, 'research'),
          core: databaseForDataDomain(c.env, 'core'),
          learning: databaseForDataDomain(c.env, 'learning'),
        }, { accountId: ACCOUNT_ID, today, heldSymbols, closed: closureMemo(c.env.KV), poolStore: poolMeanCacheStore(c), sharpeThreshold, routing: researchRouting })
      },
      // A failed sub-read (own trades, backtest / Monte Carlo row, or trading config KV) is served once, not shared for 10 minutes.
      (value) => !tradingConfigFailed
        && !('status' in value.own_trades)
        && ![value.references.backtest_mdd, value.references.mc_p95].some((r) => r.status === 'missing' && /_(query_failed|routing_unavailable)$/.test(r.reason)))
    return c.json(result)
  } catch (error) {
    console.warn('[paper/drawdown-check] read failed:', error)
    return c.json({ status: 'error', error: 'drawdown_check_unavailable' }, 503)
  }
})

// GET /api/paper/portfolio-risk — exposure, largest stocks.sector share (L4 sector-cap grouping), weighted β vs 0050, highest pairwise ρ and
// the largest holding / average volume, each with the KV limit the runtime enforces when there is one
// (paperPortfolioRisk.ts). NAV comes from the latest paper_daily_snapshots row (shared with /drawdown-check).
paper.get('/portfolio-risk', async (c) => {
  c.header('Cache-Control', 'no-store')
  const today = twToday()
  try {
    const db = paperDomainDatabase(c.env)
    const [snap, positionRows] = await Promise.all([
      loadLatestNavSnapshot(db, ACCOUNT_ID),
      db.prepare('SELECT symbol, shares FROM paper_positions WHERE account_id=? AND shares>0 ORDER BY symbol')
        .bind(ACCOUNT_ID).all<{ symbol: string; shares: number }>(),
    ])
    const positions = (positionRows.results ?? []).map((row) => ({ symbol: String(row.symbol), shares: Number(row.shares) }))
    const keyPath = portfolioRiskCacheKeyPath(today, snap, positions)
    // A read whose market-risk runtime or trading config failed shows limits as unreadable: served once, not shared.
    let degraded = false
    const result = await cachedPaperRead(c, 'paper:portfolio-risk:v4', keyPath, 300, async () => {
      const [risk, trading] = await Promise.all([getRiskConfig(c.env.KV), getTradingConfig(c.env.KV).catch(() => null)])
      // The level and exposure cap Paper buys use (same resolver as /market/risk/runtime).
      const runtime = await resolveCanonicalMarketRisk({
        core: databaseForDataDomain(c.env, 'core'), market: databaseForDataDomain(c.env, 'market'),
      }, c.env.KV, risk).catch(() => null)
      degraded = runtime == null || trading == null
      const limits = riskLimitsFrom({ risk, trading, runtime })
      const symbols = positions.map((p) => p.symbol)
      const [market, sectors] = await Promise.all([
        loadPortfolioMarketData(databaseForDataDomain(c.env, 'market'), symbols, today, priceRowsNeeded(limits)),
        loadPortfolioSectors(databaseForDataDomain(c.env, 'core'), symbols),
      ])
      return {
        status: 'success' as const,
        market_risk_level: runtime?.level ?? null,
        ...computePortfolioRisk({
          positions, prices: market.prices, sectors,
          nav: { snapshot: snap },
          limits, advBefore: today,
        }),
      }
    }, () => !degraded)
    return c.json(result)
  } catch (error) {
    console.warn('[paper/portfolio-risk] read failed:', error)
    return c.json({ status: 'error', error: 'portfolio_risk_unavailable' }, 503)
  }
})

// GET /api/paper/account-risk-state — read-only P1/P5/P8/P9 + post-exit cooldowns + stop-day freeze (Card #812).
// Memory-only 60s cache (never writes KV), and skips caching whenever any layer or KV read fails.
paper.get('/account-risk-state', async (c) => {
  c.header('Cache-Control', 'no-store')
  const today = twToday()
  const intraday = isTwIntradayTradingMinute() ? 1 : 0
  try {
    const result = await cachedPaperRead(
      c,
      'paper:account-risk-state:v1',
      `acct=${ACCOUNT_ID}&date=${today}&intraday=${intraday}`,
      60,
      () => loadAccountRiskState({
        paperDb: paperDomainDatabase(c.env),
        coreDb: databaseForDataDomain(c.env, 'core'),
        kv: c.env.KV,
        accountId: ACCOUNT_ID,
      }),
      isAccountRiskStateCacheable,
      { memoryOnly: true },
    )
    return c.json(result)
  } catch (error) {
    console.warn('[paper/account-risk-state] read failed:', error)
    return c.json({ status: 'error', error: 'account_risk_state_unavailable' }, 503)
  }
})

// POST /api/paper/buy — manual paper buy.

paper.post('/buy', async (c) => {
  if (!isPaperContinuousSession()) return c.json({ error: '僅逐筆交易時段允許 Paper 成交；13:25 起禁止交易', reason: 'paper_outside_continuous_session' }, 409)
  const cfg = await getTradingConfig(c.env.KV)
  const riskCfg = await getRiskConfig(c.env.KV)
  const body = await c.req.json<any>().catch(() => ({}))
  const symbol:  string  = String(body.symbol  ?? '').toUpperCase().trim()
  const sharesRaw        = parseInt(String(body.shares ?? 0))
  const priceOverride    = body.price ? parseFloat(body.price) : null
  const source: string   = body.source ?? 'manual'
  const signal: string | undefined = body.signal
  const confidence: number | undefined = body.confidence ? parseFloat(body.confidence) : undefined
  const note: string | undefined = body.note

  if (!symbol)       return c.json({ error: '缺少 symbol' }, 400)
  if (!sharesRaw || sharesRaw <= 0) return c.json({ error: 'shares 必須為正整數' }, 400)
  if (riskCfg.system.killSwitch) {
    return c.json({ error: '風控 kill switch 已啟用，禁止新增 Paper 買單', reason: 'risk_kill_switch_active' }, 409)
  }

  // Card #208 (SPEC Appendix #7): reject manual buys on confirmed halted stocks even when explicit price is provided.
  const buyCheckDate = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const manualBuyIntradayQuotes = await getIntradayPriceMap(c.env.KV, [symbol]).catch(() => new Map())
  const manualBuyHalt = await resolveConfirmedHaltedHoldings(c.env, {
    sessionDate: buyCheckDate,
    symbols: [symbol],
    mode: 'intraday',
    liveQuotes: manualBuyIntradayQuotes,
    reuseIntradayCache: true,
    refreshIfStale: true,
  }).catch(() => null)
  if (manualBuyHalt && (manualBuyHalt.halted.has(symbol) || manualBuyHalt.confirmedHaltSymbols.has(symbol))) {
    const meta = manualBuyHalt.halted.get(symbol) ?? manualBuyHalt.confirmedHaltMeta.get(symbol)
    if (meta) {
      await recordHaltedHoldingNoOrderEventOnce(c.env, {
        tradeDate: buyCheckDate,
        symbol,
        haltedRecord: meta,
        source: 'manual_buy',
        skippedPaths: ['manual_buy'],
      }).catch(() => {})
    }
    return c.json({
      error: `${symbol} 目前停牌中，禁止手動買入`,
      reason: HALTED_HOLDING_NO_ORDER_EVENT_REASON,
    }, 409)
  }

  const resolvedPrice = await resolveManualExecutablePrice(c, symbol, priceOverride)
  const rawPrice = resolvedPrice.price
  if (!rawPrice) return c.json({ error: resolvedPrice.error ?? `找不到 ${symbol} 的可用成交價格，請稍後再試` }, 404)
  const price = normalizeTwLimitPrice(rawPrice, 'buy')

  const name        = await getStockName(databaseForDataDomain(c.env, 'core'), symbol)
  const todayStr = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const atr14 = (await batchGetAtrByDomain(c.env, [symbol])).get(symbol) ?? price * cfg.exit.fallbackAtrPct
  const regimeLabel = await getCurrentSltpRegime(c.env.KV)
  const sltp = resolveSltpForRegime(cfg, regimeLabel)
  const volPct = atr14 / price
  const volLow = sltp?.volThresholdLow ?? 0.015
  const volHigh = sltp?.volThresholdHigh ?? 0.03
  const slBase = sltp?.slMultBase ?? 2.0
  const tpBase = sltp?.tpMultBase ?? 1.5
  const slLow = sltp?.slMultLow ?? 0.75
  const slHigh = sltp?.slMultHigh ?? 1.25
  const tpLow = sltp?.tpMultLow ?? 0.67
  const tpHigh = sltp?.tpMultHigh ?? 1.33
  const tp2Mult = sltp?.tp2DistanceMultiplier ?? 2.0
  const slMult = volPct < volLow ? slBase * slLow : volPct < volHigh ? slBase : slBase * slHigh
  const tpMult = volPct < volLow ? tpBase * tpLow : volPct < volHigh ? tpBase : tpBase * tpHigh
  const initialStop = price - atr14 * slMult
  const tp1Price = price + atr14 * tpMult
  const tp2Price = price + atr14 * tpMult * tp2Mult
  const [previousClose, averageVolume] = await Promise.all([
    loadPreviousMarketCloseBySymbols(c.env, [symbol], todayStr),
    loadAverageMarketVolumeBySymbols(c.env, [symbol], todayStr, 20),
  ])
  const paperRiskValidation = await validateOrder({
    symbol,
    side: 'buy',
    shares: sharesRaw,
    limitPrice: price,
    refClose: previousClose.get(symbol)?.close ?? null,
    avgVolume20d: averageVolume.get(symbol) ?? null,
  }, riskCfg)
  if (!paperRiskValidation.approved || paperRiskValidation.adjustedOrder) {
    return c.json({
      error: paperRiskValidation.approved
        ? '買單需依風控調整，手動 Paper 下單不會靜默改單'
        : '買單未通過 canonical risk validation',
      reason: 'paper_order_risk_blocked',
      risk_validation: paperRiskValidation,
    }, 400)
  }

  const txValue     = price * sharesRaw
  const commission  = calcCommission(txValue, cfg, sharesRaw)
  const totalCost   = txValue + commission   // Buy orders do not include sell-side tax.
  const orderIntent = buildStockVisionOrderIntent({
    accountId: ACCOUNT_ID,
    tradeDate: todayStr,
    pending: {
      symbol,
      confidence: confidence ?? 0,
      risk_pct: 0,
      kelly_pct: null,
    },
    limitPrice: price,
    currentPrice: rawPrice,
    budget: totalCost,
    shares: sharesRaw,
    strategyMode: source,
    marketRiskLevel: 'manual',
    quote: {
      bestAsk: null,
      bestBid: null,
      source: resolvedPrice.source,
      quoteAgeMs: null,
    },
    adaptivePolicy: {
      maxEntryChasePct: 0,
      minVolumeRatio: null,
      minRangePosition: null,
    },
  })

  // T+2 cash rule: cumulative unsettled cashflow min over S = getSettlementDate(today) and future dates > S.
  const acc = await paperDomainDatabase(c.env).prepare('SELECT cash FROM paper_accounts WHERE id=?').bind(ACCOUNT_ID).first<any>()
  if (!acc) return c.json({ error: '找不到 paper account' }, 404)
  const { getAvailableCash, getSettlementDate } = await import('../lib/dateUtils')
  const settlementDate = await getSettlementDate(todayStr, c.env.KV)
  const availableCash = await getAvailableCash(paperDomainDatabase(c.env), ACCOUNT_ID, { settlementDate })
  if (availableCash < totalCost) {
    return c.json({
      error: `可用現金不足，需 NT$${Math.round(totalCost).toLocaleString()}，目前可用 NT$${Math.round(availableCash).toLocaleString()}，帳面現金 NT$${Math.round(acc.cash).toLocaleString()}`,
    }, 400)
  }

  // Guardrail: enforce manual daily buy limit.
  const MANUAL_DAILY_LIMIT = cfg.position.manualDailyLimit
  const todayBoughtManual = await paperDomainDatabase(c.env).prepare(
    "SELECT COALESCE(SUM(total_cost), 0) as total, COUNT(*) as order_count FROM paper_orders WHERE account_id=? AND side='buy' AND created_at >= ?"
  ).bind(ACCOUNT_ID, todayStr).first<any>()
  if (Number(todayBoughtManual?.order_count ?? 0) >= riskCfg.order.maxDailyBuyOrders) {
    return c.json({
      error: `已達每日買單筆數上限 ${riskCfg.order.maxDailyBuyOrders} 筆`,
      reason: 'max_daily_buy_orders_reached',
    }, 400)
  }
  if ((todayBoughtManual?.total ?? 0) + totalCost > MANUAL_DAILY_LIMIT) {
    return c.json({
      error: `超過手動買入日限額 NT$${MANUAL_DAILY_LIMIT.toLocaleString()}，今日已買入 NT$${Math.round(todayBoughtManual?.total ?? 0).toLocaleString()}`,
    }, 400)
  }

  // Position upsert bookkeeping.
  const existing = await paperDomainDatabase(c.env).prepare(
    'SELECT shares, avg_cost FROM paper_positions WHERE account_id=? AND symbol=?'
  ).bind(ACCOUNT_ID, symbol).first<any>()

  const oldShares  = existing?.shares ?? 0
  const oldCost    = existing?.avg_cost ?? 0
  const newShares  = oldShares + sharesRaw
  // Weighted average cost including commission.
  const newAvgCost = (oldShares * oldCost + txValue + commission) / newShares

  // Record buy-side settlement so available cash follows T+2 rules.
  const orderInsert = paperDomainDatabase(c.env).prepare(`
    INSERT INTO paper_orders
      (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
    VALUES (?, ?, ?, 'buy', ?, ?, ?, 0, ?, ?, ?, ?, ?)
  `).bind(
    ACCOUNT_ID,
    symbol,
    name,
    sharesRaw,
    price,
    commission,
    totalCost,
    source,
    signal ?? null,
    confidence ?? null,
    JSON.stringify({
      memo: note ?? null,
      price_source: resolvedPrice.source,
      raw_price: rawPrice,
      normalized_price: price,
      order_intent: orderIntent,
      order_legs: orderIntent.orderLegs,
      paper_risk_validation: paperRiskValidation,
    }),
  )

  await executeContinuousPaperBatch(c.env,[
    // Upsert position immediately for T+0 paper state.
    paperDomainDatabase(c.env).prepare(`
      INSERT INTO paper_positions (account_id, symbol, name, shares, avg_cost, updated_at,
        entry_price, entry_date, initial_stop, trailing_stop, highest_since_entry,
        stop_multiplier, tp1_price, tp2_price, tp1_hit, original_shares)
      VALUES (?, ?, ?, ?, ?, datetime('now'), ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
      ON CONFLICT(account_id, symbol) DO UPDATE SET
        shares    = excluded.shares,
        avg_cost  = excluded.avg_cost,
        name      = excluded.name,
        updated_at = datetime('now')
    `).bind(
      ACCOUNT_ID,
      symbol,
      name,
      newShares,
      newAvgCost,
      price,
      todayStr,
      initialStop,
      initialStop,
      price,
      slMult,
      tp1Price,
      tp2Price,
      sharesRaw,
    ),

    // Insert order row.
    orderInsert,
  ])

  // Resolve inserted order id for settlement linkage.
  const lastOrder = await paperDomainDatabase(c.env).prepare(
    "SELECT id FROM paper_orders WHERE account_id=? AND symbol=? AND side='buy' ORDER BY id DESC LIMIT 1"
  ).bind(ACCOUNT_ID, symbol).first<{ id: number }>()

  await paperDomainDatabase(c.env).prepare(`
    INSERT INTO paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
    VALUES (?, ?, ?, 'buy', ?, ?, ?)
  `).bind(ACCOUNT_ID, lastOrder?.id ?? 0, symbol, totalCost, todayStr, settlementDate).run()

  await recordPaperExecutionEvent(c.env, {
    tradeDate: todayStr,
    symbol,
    side: 'buy',
    eventType: 'paper_order',
    status: 'filled',
    reason: 'manual_buy',
    detail: { shares: sharesRaw, order_intent: orderIntent, order_legs: orderIntent.orderLegs, raw_price: rawPrice, price, price_source: resolvedPrice.source, total_cost: totalCost, paper_risk_validation: paperRiskValidation },
    orderId: lastOrder?.id ?? null,
    source,
  })

  return c.json({
    status: 'success',
    action: 'buy',
    symbol, name, shares: sharesRaw,
    price:       Math.round(price * 100) / 100,
    commission,
    total_cost:  Math.round(totalCost),
    new_shares:  newShares,
    new_avg_cost: Math.round(newAvgCost * 100) / 100,
    message: `已買入 ${name}(${symbol}) ${sharesRaw} 股 @ NT$${price}，手續費 NT$${commission}，總成本 NT$${Math.round(totalCost).toLocaleString()}`,
  })
})

// POST /api/paper/sell — manual paper sell.

paper.post('/sell', async (c) => {
  if (!isPaperContinuousSession()) return c.json({ error: '僅逐筆交易時段允許 Paper 成交；13:25 起禁止交易', reason: 'paper_outside_continuous_session' }, 409)
  const cfg = await getTradingConfig(c.env.KV)
  const body = await c.req.json<any>().catch(() => ({}))
  const symbol: string  = String(body.symbol ?? '').toUpperCase().trim()
  const sharesRaw       = parseInt(String(body.shares ?? 0))
  const priceOverride   = body.price ? parseFloat(body.price) : null
  const source: string  = body.source ?? 'manual'
  const signal: string | undefined = body.signal
  const confidence: number | undefined = body.confidence ? parseFloat(body.confidence) : undefined
  const note: string | undefined = body.note

  if (!symbol) return c.json({ error: '缺少 symbol' }, 400)
  if (!sharesRaw || sharesRaw <= 0) return c.json({ error: 'shares 必須為正整數' }, 400)
  // M2: a manual sell has no book time, so the lot's first-match minute alone gates it (odd lot 09:10 until 2026-12-07).
  const sellNowMs = paperExecutionNow()
  const sellTw = new Date(sellNowMs + 8 * 3600_000)
  const sellMinute = sellTw.getUTCHours() * 60 + sellTw.getUTCMinutes()
  const preMatchLeg = buildTwOrderLegs(sharesRaw).find((leg) => sellMinute < twLotFirstMatchMinute(leg.lotType, sellNowMs))
  if (preMatchLeg) {
    const reason = preMatchLeg.lotType === 'odd_lot' ? 'tw_equity_odd_lot_waiting_first_match' : 'tw_equity_board_lot_waiting_open_match'
    return c.json({ error: '首撮前不成交，請在該 lot 首次撮合後再賣出', reason }, 409)
  }

  // Check available position before selling.
  const pos = await paperDomainDatabase(c.env).prepare(
    'SELECT * FROM paper_positions WHERE account_id=? AND symbol=?'
  ).bind(ACCOUNT_ID, symbol).first<any>()
  if (!pos || pos.shares < sharesRaw) {
    return c.json({
      error: `持股不足，目前 ${pos?.shares ?? 0} 股，欲賣出 ${sharesRaw} 股`,
    }, 400)
  }

  // Card #208 (SPEC Appendix #7): reject manual sells on confirmed halted stocks even when explicit price is provided.
  const sellCheckDate = new Date(sellNowMs + 8 * 3600_000).toISOString().slice(0, 10)
  const manualSellIntradayQuotes = await getIntradayPriceMap(c.env.KV, [symbol]).catch(() => new Map())
  const manualSellHalt = await resolveConfirmedHaltedHoldings(c.env, {
    sessionDate: sellCheckDate,
    symbols: [symbol],
    mode: 'intraday',
    liveQuotes: manualSellIntradayQuotes,
    reuseIntradayCache: true,
    refreshIfStale: true,
  }).catch(() => null)
  if (manualSellHalt && (manualSellHalt.halted.has(symbol) || manualSellHalt.confirmedHaltSymbols.has(symbol))) {
    const meta = manualSellHalt.halted.get(symbol) ?? manualSellHalt.confirmedHaltMeta.get(symbol)
    if (meta) {
      await recordHaltedHoldingNoOrderEventOnce(c.env, {
        tradeDate: sellCheckDate,
        symbol,
        haltedRecord: meta,
        source: 'manual_sell',
        skippedPaths: ['manual_sell'],
      }).catch(() => {})
    }
    return c.json({
      error: `${symbol} 目前停牌中，禁止手動賣出`,
      reason: HALTED_HOLDING_NO_ORDER_EVENT_REASON,
    }, 409)
  }

  const resolvedPrice = await resolveManualExecutablePrice(c, symbol, priceOverride)
  const rawPrice = resolvedPrice.price
  if (!rawPrice) return c.json({ error: resolvedPrice.error ?? `找不到 ${symbol} 的可用成交價格` }, 404)
  const price = normalizeTwLimitPrice(rawPrice, 'sell')

  const name       = pos.name || await getStockName(databaseForDataDomain(c.env, 'core'), symbol)
  const txValue    = price * sharesRaw
  const commission = calcCommission(txValue, cfg, sharesRaw)
  const tax        = calcTax(txValue, cfg)
  const proceeds   = txValue - commission - tax  // Net proceeds after fees and tax.

  const newShares = pos.shares - sharesRaw

  // Realized PnL snapshot for response payloads and journaling.
  const costBasis      = pos.avg_cost * sharesRaw
  const realizedPnl    = proceeds - costBasis
  const realizedPnlPct = costBasis > 0 ? (realizedPnl / costBasis * 100) : 0

  // Record sell-side settlement so proceeds unlock on settlement date.
  const { getSettlementDate } = await import('../lib/dateUtils')
  const todayStr = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const settlementDate = await getSettlementDate(todayStr, c.env.KV)
  const sellOrderIntent = buildStockVisionSellOrderIntent({
    accountId: ACCOUNT_ID,
    tradeDate: todayStr,
    symbol,
    limitPrice: price,
    currentPrice: rawPrice,
    shares: sharesRaw,
    reason: 'manual_sell',
    strategyType: source,
    marketRiskLevel: 'manual',
    quote: {
      bestBid: null,
      bestAsk: null,
      source: resolvedPrice.source,
      quoteAgeMs: null,
    },
  })

  const sellNote = buildSellOrderNote(
    {
      memo: note ? `${note} | price_source=${resolvedPrice.source}` : `price_source=${resolvedPrice.source}`,
      entry_date: pos.entry_date ?? null,
      raw_price: rawPrice,
      normalized_price: price,
      order_intent: sellOrderIntent,
      order_legs: sellOrderIntent.orderLegs,
    },
    { entryPrice: pos.entry_price ?? pos.avg_cost, costBasisPerShare: pos.avg_cost, exitPrice: price, shares: sharesRaw, commission, tax },
  )

  const sellOrderInsert = paperDomainDatabase(c.env).prepare(`
    INSERT INTO paper_orders
      (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note)
    VALUES (?, ?, ?, 'sell', ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).bind(ACCOUNT_ID, symbol, name, sharesRaw, price, commission, tax, proceeds, source, signal ?? null, confidence ?? null, sellNote)

  await executeContinuousPaperBatch(c.env,[
    // Update or delete position row depending on remaining shares.
    newShares > 0
      ? paperDomainDatabase(c.env).prepare(
          "UPDATE paper_positions SET shares=?, updated_at=datetime('now') WHERE account_id=? AND symbol=?"
        ).bind(newShares, ACCOUNT_ID, symbol)
      : paperDomainDatabase(c.env).prepare(
          'DELETE FROM paper_positions WHERE account_id=? AND symbol=?'
        ).bind(ACCOUNT_ID, symbol),

    // 建立賣出結算記錄。
    sellOrderInsert,
  ])

  // 用最新 sell order_id 寫入 settlement 紀錄。
  const lastSellOrder = await paperDomainDatabase(c.env).prepare(
    "SELECT id FROM paper_orders WHERE account_id=? AND symbol=? AND side='sell' ORDER BY id DESC LIMIT 1"
  ).bind(ACCOUNT_ID, symbol).first<{ id: number }>()

  await paperDomainDatabase(c.env).prepare(`
    INSERT INTO paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
    VALUES (?, ?, ?, 'sell', ?, ?, ?)
  `).bind(ACCOUNT_ID, lastSellOrder?.id ?? 0, symbol, proceeds, todayStr, settlementDate).run()

  await recordPaperExecutionEvent(c.env, {
    tradeDate: todayStr,
    symbol,
    side: 'sell',
    eventType: 'paper_order',
    status: 'filled',
    reason: 'manual_sell',
    detail: { shares: sharesRaw, order_intent: sellOrderIntent, order_legs: sellOrderIntent.orderLegs, raw_price: rawPrice, price, price_source: resolvedPrice.source, proceeds, realized_pnl: Math.round(realizedPnl) },
    orderId: lastSellOrder?.id ?? null,
    source,
  })

  return c.json({
    status: 'success',
    action: 'sell',
    symbol, name, shares: sharesRaw,
    price:           Math.round(price * 100) / 100,
    commission,
    tax,
    proceeds:        Math.round(proceeds),
    realized_pnl:    Math.round(realizedPnl),
    realized_pnl_pct: Math.round(realizedPnlPct * 100) / 100,
    remaining_shares: newShares,
    message: `已賣出 ${name}(${symbol}) ${sharesRaw} 股 @ NT$${price}，已實現損益 NT$${Math.round(realizedPnl).toLocaleString()} (${Math.round(realizedPnlPct * 100) / 100}%)`,
  })
})

// POST /api/paper/snapshot — cron-facing snapshot writer.

paper.post('/snapshot', async (c) => {
  const requestedDate = c.req.query('date') || undefined
  const result = await runDailySnapshot(c.env, { date: requestedDate })
  const today = result.date
  const snapshot = await paperDomainDatabase(c.env).prepare(
    `SELECT date, total_value, pnl, pnl_pct, benchmark_value, twii_value,
            max_drawdown_to_date, sharpe_30d, sortino_30d, calmar, cagr
       FROM paper_daily_snapshots
      WHERE account_id=? AND date=?`,
  ).bind(ACCOUNT_ID, today).first<any>()

  return c.json({
    status: 'success',
    date: snapshot?.date ?? today,
    total_value: snapshot?.total_value != null ? Math.round(snapshot.total_value) : null,
    pnl: snapshot?.pnl != null ? Math.round(snapshot.pnl) : null,
    pnl_pct: snapshot?.pnl_pct != null ? Math.round(snapshot.pnl_pct * 100) / 100 : null,
    benchmark_value: snapshot?.benchmark_value ?? null,
    twii_value: snapshot?.twii_value ?? null,
    max_drawdown_to_date: snapshot?.max_drawdown_to_date ?? null,
    sharpe_30d: snapshot?.sharpe_30d ?? null,
    sortino_30d: snapshot?.sortino_30d ?? null,
    calmar: snapshot?.calmar ?? null,
    cagr: snapshot?.cagr ?? null,
  })
})

// POST /api/paper/reset — reset paper account, restricted to service token.

paper.post('/reset', async (c) => {
// Reset is intentionally blocked for JWT sessions.
  const authHeader = c.req.header('Authorization') ?? ''
  const token      = authHeader.startsWith('Bearer ') ? authHeader.slice(7) : ''
  const serviceToken = (c.env as any).STOCKVISION_AUTH_TOKEN as string | undefined
  if (!serviceToken || token !== serviceToken) {
    return c.json({ error: 'Reset 只允許 service token 執行' }, 403)
  }

  if ((await getTradingConfig(c.env.KV)).l4Distribution) return c.json({error:'new_l4_requires_explicit_account_epoch_migration_before_reset'},409)

  await paperDomainDatabase(c.env).batch([
    paperDomainDatabase(c.env).prepare("UPDATE paper_accounts SET cash=1000000.0, updated_at=datetime('now') WHERE id=?").bind(ACCOUNT_ID),
    paperDomainDatabase(c.env).prepare('DELETE FROM paper_positions WHERE account_id=?').bind(ACCOUNT_ID),
    paperDomainDatabase(c.env).prepare('DELETE FROM paper_orders WHERE account_id=?').bind(ACCOUNT_ID),
    paperDomainDatabase(c.env).prepare('DELETE FROM paper_daily_snapshots WHERE account_id=?').bind(ACCOUNT_ID),
  ])

  return c.json({ status: 'success', message: '模擬帳戶已重置為 NT$1,000,000' })
})

export { paper }
