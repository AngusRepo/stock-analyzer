import { Hono } from 'hono'
import { readDailyRecommendationPredictions, readStockLatestPredictions } from '../lib/retentionPredictionsReader'
import { mergeArchivedMarketHistory } from '../lib/retentionMarketReader'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import {
  ARCHIVED_STATUS_LABEL,
  sanitizeDailyRecommendationAuditFields,
} from '../lib/retentionArchivedDisplay'
import { hydratePredictionRows } from '../lib/predictionsRunContract'
import { loadPrimaryFinLabIndustries } from '../lib/finlabTaxonomy'

// ── 安全的 ID 解析（parseInt NaN 防護）─────────────────────────────────────
function parseId(s: string | undefined | null): number | null {
  const n = parseInt(s ?? '')
  return isNaN(n) || n <= 0 ? null : n
}
function parsePosInt(s: string | undefined | null, fallback: number): number {
  const n = parseInt(s ?? '')
  return isNaN(n) || n <= 0 ? fallback : n
}

function parseIsoDate(s: string | undefined | null): string | null {
  const value = String(s ?? '').trim()
  return /^\d{4}-\d{2}-\d{2}$/.test(value) ? value : null
}

function finiteNumber(value: unknown): number | null {
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) ? n : null
}

type InstitutionalRawCardRow = {
  key: string
  label: string
  buy_shares: number | null
  sell_shares: number | null
  net_shares: number | null
}

function buildInstitutionalRawCard(row: Record<string, any> | null | undefined): Record<string, any> | null {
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
  if (!rows.some((item) => item.buy_shares != null || item.sell_shares != null || item.net_shares != null)) {
    return null
  }
  return {
    schema_version: 'institutional_raw_card_v1',
    date: String(row.date ?? ''),
    source: 'chip_data',
    unit: 'shares',
    rows,
    total_net_shares: rows.reduce((sum, item) => sum + (item.net_shares ?? 0), 0),
  }
}

function normalizeBrokerRankCardRow(row: Record<string, any>): Record<string, any> {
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

function buildBrokerTopFlowsCard(
  row: Record<string, any> | null | undefined,
  date: string,
  rankRows: Record<string, any>[] = [],
): Record<string, any> {
  const topBuy = rankRows
    .filter((rankRow) => String(rankRow.rank_side ?? '').toLowerCase() === 'buy')
    .sort((a, b) => Number(a.rank_no ?? 999) - Number(b.rank_no ?? 999))
    .slice(0, 5)
    .map(normalizeBrokerRankCardRow)
  const topSell = rankRows
    .filter((rankRow) => String(rankRow.rank_side ?? '').toLowerCase() === 'sell')
    .sort((a, b) => Number(a.rank_no ?? 999) - Number(b.rank_no ?? 999))
    .slice(0, 5)
    .map(normalizeBrokerRankCardRow)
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

import type { Bindings, Variables } from '../types'
import { authMiddleware, adminMiddleware } from '../lib/auth'
import { withCache, TTL } from '../lib/cache'
import { rateLimitMiddleware } from '../lib/rateLimit'
import {
  appendUniqueWatchPoint,
  buildMarketStructureWatchPoint,
  buildMlVoteSummary,
  buildMlVoteWatchPoint,
  parsePredictionForecastData,
  resolveMlVoteSummary,
} from '../lib/recommendationContext'
import { computeAndStoreIndicators } from '../lib/technicalIndicators'
import { loadLatestStockFinancialSnapshot, loadStockFinancialRows, loadStockMonthlyRevenueRows } from '../lib/fundamentalData'

const stocks = new Hono<{ Bindings: Bindings; Variables: Variables }>()

// ─── GET /api/stocks  →  list all active stocks ───────────────────────────────
stocks.get('/', async (c) => {
  const { results } = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT * FROM stocks WHERE in_current_watchlist=1 ORDER BY symbol'
  ).all()
  return c.json(results)
})

// ─── GET /api/stocks/search?q=xxx ────────────────────────────────────────────
// D1 rejects a LIKE pattern over 50 bytes (#651): '%' + q + '%' must stay within it, so q gets 48 bytes.
export const STOCK_SEARCH_MAX_QUERY_BYTES = 48
stocks.get('/search', async (c) => {
  const q     = (c.req.query('q') ?? '').trim()
  if (new TextEncoder().encode(q).length > STOCK_SEARCH_MAX_QUERY_BYTES) {
    return c.json({ error: `搜尋字串最多 ${STOCK_SEARCH_MAX_QUERY_BYTES} bytes（約 16 個中文字）` }, 400)
  }
  const limit = parsePosInt(c.req.query('limit'), 20)
  const { results } = await databaseForDataDomain(c.env, 'core').prepare(
    `SELECT * FROM stocks WHERE (symbol LIKE ? OR name LIKE ?) ORDER BY in_current_watchlist DESC, symbol LIMIT ?`
  ).bind(`%${q}%`, `%${q}%`, limit).all()
  return c.json(results)
})

// ─── GET /api/stocks/daily-bars?symbols=2330,2317&days=45&limit=20 ───────────
// 交易室盤前 20 日 K 線：一次帶多檔，symbol 走 stocks 唯一索引、價格走 idx_prices_stock_date，
// 取代逐檔 search（LIKE 全表掃）＋prices。只讀近期熱資料，不合併封存。
const DAILY_BARS_MAX_SYMBOLS = 30
stocks.get('/daily-bars', async (c) => {
  const symbols = [...new Set(String(c.req.query('symbols') ?? '').split(',').map((s) => s.trim().toUpperCase()).filter((s) => /^[0-9A-Z]{1,10}$/.test(s)))]
  if (!symbols.length) return c.json({ error: '請提供 symbols' }, 400)
  if (symbols.length > DAILY_BARS_MAX_SYMBOLS) return c.json({ error: `symbols 最多 ${DAILY_BARS_MAX_SYMBOLS} 檔` }, 400)
  const days = Math.min(parsePosInt(c.req.query('days'), 45), 120)
  const limit = Math.min(parsePosInt(c.req.query('limit'), 20), 60)
  const since = new Date(Date.now() - days * 86400000).toISOString().split('T')[0]
  const { results: ids } = await databaseForDataDomain(c.env, 'core').prepare(
    `SELECT id, symbol FROM stocks WHERE symbol IN (${symbols.map(() => '?').join(',')})`
  ).bind(...symbols).all<{ id: number; symbol: string }>()
  const bars: Record<string, Array<{ date: string; open: number; high: number; low: number; close: number }>> = Object.fromEntries(symbols.map((s) => [s, []]))
  if (ids?.length) {
    const symbolById = new Map(ids.map((r) => [r.id, r.symbol]))
    const { results } = await databaseForDataDomain(c.env, 'market').prepare(
      `SELECT stock_id, date, open, high, low, close FROM stock_prices WHERE stock_id IN (${ids.map(() => '?').join(',')}) AND date>=? ORDER BY stock_id, date`
    ).bind(...ids.map((r) => r.id), since).all<{ stock_id: number; date: string; open: number; high: number; low: number; close: number }>()
    for (const r of results ?? []) {
      const symbol = symbolById.get(r.stock_id)
      if (symbol) bars[symbol].push({ date: r.date, open: r.open, high: r.high, low: r.low, close: r.close })
    }
    for (const s of symbols) bars[s] = bars[s].slice(-limit)
  }
  return c.json({ since, bars })
})

// ─── GET /api/stocks/:id ──────────────────────────────────────────────────────
stocks.get('/:id', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const row = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(id).first<any>()
  if (!row) return c.json({ error: '股票不存在' }, 404)

  // 附帶各資料表最新日期（讓前端顯示更新狀態）
  const [latestPrice, latestChip, latestPred] = await Promise.all([
    databaseForDataDomain(c.env, 'market').prepare('SELECT date FROM stock_prices WHERE stock_id=? ORDER BY date DESC LIMIT 1').bind(id).first<any>(),
    databaseForDataDomain(c.env, 'market').prepare('SELECT date FROM chip_data    WHERE symbol=? ORDER BY date DESC LIMIT 1').bind(row.symbol).first<any>(),
    databaseForDataDomain(c.env, 'learning').prepare('SELECT generated_at FROM predictions WHERE stock_id=? ORDER BY generated_at DESC LIMIT 1').bind(id).first<any>(),
  ])

  return c.json({
    ...row,
    latestPriceDate:      latestPrice?.date ?? null,
    latestChipDate:       latestChip?.date ?? null,
    latestPredictionDate: latestPred?.generated_at ?? null,
  })
})

// ─── POST /api/stocks  →  add stock (admin only) ─────────────────────────────
// [CODE-REVIEW-FIX] 2026-03-23: 全域 stocks 表，非 admin 不應新增
// 加 rate limiting 防止 admin 腳本誤觸浪費 D1 寫入額度
stocks.post('/', rateLimitMiddleware('api'), authMiddleware, adminMiddleware, async (c) => {
  const { symbol, name, market = 'TWSE' } = await c.req.json()
  if (!symbol || !name) return c.json({ error: '請提供 symbol 與 name' }, 400)

  const sym = symbol.toUpperCase()
  const canonicalSector = (await loadPrimaryFinLabIndustries(c.env)).get(sym) ?? null
  const existing = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT id, in_current_watchlist FROM stocks WHERE symbol=?'
  ).bind(sym).first<{ id: number; in_current_watchlist: number }>()

  if (existing?.in_current_watchlist) return c.json({ error: '股票已存在' }, 409)

  if (existing) {
    await databaseForDataDomain(c.env, 'core').prepare('UPDATE stocks SET in_current_watchlist=1, name=?, sector=? WHERE id=?')
      .bind(name, canonicalSector, existing.id).run()
    const row = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(existing.id).first()
    return c.json(row, 201)
  }

  const result = await databaseForDataDomain(c.env, 'core').prepare(
    'INSERT INTO stocks (symbol, name, market, sector) VALUES (?,?,?,?) RETURNING id'
  ).bind(sym, name, market, canonicalSector).first<{ id: number }>()

  if (!result) return c.json({ error: '新增失敗' }, 500)

  const row = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(result.id).first()
  return c.json(row, 201)
})

// ─── DELETE /api/stocks/:id (admin only) ─────────────────────────────────────
// [CODE-REVIEW-FIX] 2026-03-23: 全域 stocks 表，非 admin 不應刪除
stocks.delete('/:id', authMiddleware, adminMiddleware, async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  await databaseForDataDomain(c.env, 'core').prepare('UPDATE stocks SET in_current_watchlist=0 WHERE id=?').bind(id).run()
  return c.json({ success: true })
})

// ─── GET /api/stocks/:id/prices?days=365 ─────────────────────────────────────
stocks.get('/:id/prices', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const days = parsePosInt(c.req.query('days'), 365)
  const since = new Date(Date.now() - days * 86400000).toISOString().split('T')[0]

  const { results } = await databaseForDataDomain(c.env, 'market').prepare(
    'SELECT * FROM stock_prices WHERE stock_id=? AND date>=? ORDER BY date'
  ).bind(id, since).all<Record<string, unknown>>()
  return c.json(await mergeArchivedMarketHistory(c.env, 'stock_prices', id, since, results ?? []))
})

// ─── GET /api/stocks/:id/indicators?days=365 ─────────────────────────────────
stocks.get('/:id/indicators', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const days = parsePosInt(c.req.query('days'), 365)
  const since = new Date(Date.now() - days * 86400000).toISOString().split('T')[0]

  let { results } = await databaseForDataDomain(c.env, 'market').prepare(
    'SELECT * FROM technical_indicators WHERE stock_id=? AND date>=? ORDER BY date'
  ).bind(id, since).all<Record<string, unknown>>()

  results = await mergeArchivedMarketHistory(c.env, 'technical_indicators', id, since, results ?? [])

  // On-demand: 若無指標資料，自動計算（支援興櫃等非 active 股票）
  if (!results?.length) {
    try {
      await computeAndStoreIndicators(databaseForDataDomain(c.env, 'market'), id)
      const retry = await databaseForDataDomain(c.env, 'market').prepare(
        'SELECT * FROM technical_indicators WHERE stock_id=? AND date>=? ORDER BY date'
      ).bind(id, since).all<Record<string, unknown>>()
      results = retry.results
    } catch (e) {
      console.warn(`[Indicators] On-demand compute failed for stock_id=${id}:`, e)
    }
  }

  return c.json(results ?? [])
})

// ─── GET /api/stocks/:id/financials?limit=12 ─────────────────────────────────
stocks.get('/:id/financials', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const limit = parsePosInt(c.req.query('limit'), 12)
  const asOfDate = parseIsoDate(c.req.query('asOf'))

  const rows = await loadStockFinancialRows(c.env, id, { limit, asOf: asOfDate })
  if (!rows.length) return c.json({ error: 'stock_not_found' }, 404)
  return c.json(rows)
})

stocks.get('/:id/card-chip-context', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const asOfDate = parseIsoDate(c.req.query('asOf'))
    ?? new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)

  const stock = await databaseForDataDomain(c.env, 'core').prepare('SELECT id, symbol FROM stocks WHERE id=?').bind(id).first<any>()
  if (!stock) return c.json({ error: '股票不存在' }, 404)
  const symbol = String(stock.symbol ?? '').trim()
  if (!symbol) return c.json({ error: '股票代號不存在' }, 404)

  const [chipRow, rankTable, brokerRow] = await Promise.all([
    databaseForDataDomain(c.env, 'market').prepare(`
      SELECT symbol, date,
             foreign_buy, foreign_sell, foreign_net,
             trust_buy, trust_sell, trust_net,
             dealer_buy, dealer_sell, dealer_net
        FROM chip_data
       WHERE symbol = ?
         AND date <= ?
       ORDER BY date DESC
       LIMIT 1
    `).bind(symbol, asOfDate).first<any>().catch(() => null),
    databaseForDataDomain(c.env, 'market').prepare(`
      SELECT name FROM sqlite_master
       WHERE type = 'table'
         AND name = 'canonical_broker_rank_daily'
       LIMIT 1
    `).first<{ name: string }>().catch(() => null),
    databaseForDataDomain(c.env, 'market').prepare(`
      SELECT stock_id, date, market_segment, buy_shares, sell_shares, net_shares,
             dominant_net_shares, gross_imbalance_shares, estimated_amount,
             broker_count, concentration, source
        FROM canonical_broker_flow_daily
       WHERE stock_id = ?
         AND date <= ?
       ORDER BY date DESC
       LIMIT 1
    `).bind(symbol, asOfDate).first<any>().catch(() => null),
  ])

  const brokerDate = String(brokerRow?.date ?? asOfDate)
  const rankRows = rankTable?.name
    ? (await databaseForDataDomain(c.env, 'market').prepare(`
        SELECT stock_id, date, market_segment, rank_side, rank_no,
               broker_code, broker_name, buy_lots, sell_lots, net_lots, source
          FROM canonical_broker_rank_daily
         WHERE stock_id = ?
           AND date = ?
           AND rank_side IN ('buy', 'sell')
         ORDER BY rank_side ASC, rank_no ASC
      `).bind(symbol, brokerDate).all<any>().catch(() => ({ results: [] as any[] }))).results ?? []
    : []

  return c.json({
    stock_id: id,
    symbol,
    as_of_date: asOfDate,
    institutional_raw_today: buildInstitutionalRawCard(chipRow),
    broker_top_flows_today: buildBrokerTopFlowsCard(brokerRow, brokerDate, rankRows),
  })
})

// ─── GET /api/stocks/:id/monthly-revenue?months=12 ──────────────────────────
stocks.get('/:id/monthly-revenue', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const months = parsePosInt(c.req.query('months'), 12)
  return c.json(await loadStockMonthlyRevenueRows(c.env, id, { months }))
})

// ─── GET /api/stocks/:id/chips?days=60 ───────────────────────────────────────
stocks.get('/:id/chips', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const stock = await databaseForDataDomain(c.env, 'core').prepare('SELECT symbol FROM stocks WHERE id=?').bind(id).first<any>()
  if (!stock) return c.json({ error: '股票不存在' }, 404)
  const days = parsePosInt(c.req.query('days'), 60)
  const since = new Date(Date.now() - days * 86400000).toISOString().split('T')[0]

  const { results } = await databaseForDataDomain(c.env, 'market').prepare(
    'SELECT * FROM chip_data WHERE symbol=? AND date>=? ORDER BY date'
  ).bind(stock.symbol, since).all<Record<string, unknown>>()
  return c.json(await mergeArchivedMarketHistory(c.env, 'chip_data', stock.symbol, since, results ?? []))
})

// ─── GET /api/stocks/:id/news?days=30 ────────────────────────────────────────
stocks.get('/:id/news', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const days = parsePosInt(c.req.query('days'), 30)
  const since = new Date(Date.now() - days * 86400000).toISOString().split('T')[0]

  const { results } = await databaseForDataDomain(c.env, 'market').prepare(
    'SELECT * FROM news WHERE stock_id=? AND published_at>=? ORDER BY published_at DESC LIMIT 50'
  ).bind(id, since).all<Record<string, unknown>>()
  return c.json(results)
})

// ─── GET /api/stocks/:id/predictions ─────────────────────────────────────────
stocks.get('/:id/predictions', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  return c.json(await hydratePredictionRows(c.env, await readStockLatestPredictions(c.env, id, 10), 'forecast_data'))
})

// ─── GET /api/stocks/:id/factors ─────────────────────────────────────────────
stocks.get('/:id/factors', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const row = await databaseForDataDomain(c.env, 'market').prepare(
    'SELECT * FROM factor_scores WHERE stock_id=? ORDER BY date DESC LIMIT 1'
  ).bind(id).first()
  if (!row) {
    const priceCount = await databaseForDataDomain(c.env, 'market').prepare(
      'SELECT COUNT(*) as cnt FROM stock_prices WHERE stock_id=?'
    ).bind(id).first<{ cnt: number }>()
    return c.json({ empty: true, reason: (priceCount?.cnt ?? 0) < 60
      ? '歷史價格資料不足 60 筆，無法計算多因子分析'
      : '此股票尚未納入排程計算，資料待下次排程更新' })
  }
  return c.json(row)
})

// ─── GET /api/stocks/:id/risk?period=1y ──────────────────────────────────────
stocks.get('/:id/risk', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const period = c.req.query('period') ?? '1y'
  const row    = await databaseForDataDomain(c.env, 'core').prepare(
    'SELECT * FROM risk_metrics WHERE stock_id=? AND period=? ORDER BY calculated_at DESC LIMIT 1'
  ).bind(id, period).first()
  if (!row) {
    const priceCount = await databaseForDataDomain(c.env, 'market').prepare(
      'SELECT COUNT(*) as cnt FROM stock_prices WHERE stock_id=?'
    ).bind(id).first<{ cnt: number }>()
    return c.json({ empty: true, reason: (priceCount?.cnt ?? 0) < 60
      ? '歷史價格資料不足 60 筆，無法計算風險指標'
      : '此股票尚未納入排程計算，資料待下次排程更新' })
  }
  return c.json(row)
})

// ─── GET /api/stocks/:id/valuations ──────────────────────────────────────────
stocks.get('/:id/valuations', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const stock = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(id).first<any>()
  if (!stock) return c.json({ error: '股票不存在' }, 404)

  const history = await loadStockFinancialRows(c.env, id, { limit: 8 })
  const current = history[0] ?? null

  return c.json({ stock, current, history })
})

// ─── POST /api/stocks/:id/refresh (admin only) ────────────────────────────────
// [CODE-REVIEW-FIX] 2026-03-23: 加回 adminMiddleware，防止非 admin 觸發 FinMind API 配額消耗
stocks.post('/:id/refresh', authMiddleware, adminMiddleware, async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const stock = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(id).first<any>()
  if (!stock) return c.json({ error: '股票不存在' }, 404)

  let result: StockPriceRefreshResult
  try {
    result = await fetchAndStoreStockData(databaseForDataDomain(c.env, 'market'), c.env.KV, stock, c.env.FINMIND_TOKEN)
  } catch {
    return c.json({ success: false, error: '股價更新失敗，請稍後再試' }, 502)
  }
  if (result.status === 'skipped') {
    return c.json({ success: false, skipped: true, reason: result.reason, error: `${stock.symbol} 股價由 FinLab canonical 每日同步寫入，不從 Yahoo 補寫` }, 409)
  }
  return c.json({ success: true, message: `已更新 ${stock.symbol}` })
})

// ─── 資料更新總入口：Yahoo Finance（僅美股）──────────────────────────────────
// 台股 stock_prices 只由 FinLab canonical 每日同步（syncLegacyMarketDataFromFinLabCanonical）
// 和 TWSE/TPEX STOCK_DAY_ALL（bulkFetchAndStorePrices）寫原始價。Yahoo chart quote 是分割／配股
// 調整價、volume 也被調整，還會產生停牌／上市前假 K 棒，所以台股一律不寫（12/3 legacy 還原價事故）。
// 籌碼：bulkFetchAndStoreChipData (TWSE/TPEX)
// 財報：Wave2 bulk TWSE opendata
export type StockPriceRefreshResult =
  | { status: 'skipped'; reason: 'legacy_prices_owned_by_finlab_canonical' }
  | { status: 'filled_missing_dates'; yahooRows: number }

const YAHOO_PRICE_OWNER_MARKETS = new Set(['US', 'NYSE', 'NASDAQ'])

export async function fetchAndStoreStockData(
  db: D1Database, kv: KVNamespace, stock: any, _finmindToken?: string,
): Promise<StockPriceRefreshResult> {
  if (!YAHOO_PRICE_OWNER_MARKETS.has(String(stock.market ?? '').trim().toUpperCase())) {
    return { status: 'skipped', reason: 'legacy_prices_owned_by_finlab_canonical' }
  }
  return { status: 'filled_missing_dates', yahooRows: await fetchAndStoreYahoo(db, stock) }
}

// ─── Yahoo Finance：美股，只補缺的日期，不覆寫既有列 ─────────────────────────
async function fetchAndStoreYahoo(db: D1Database, stock: any): Promise<number> {
  try {
    const yahooSymbol = String(stock.symbol)
    if (/\.TW(O)?$/i.test(yahooSymbol)) throw new Error('yahoo_request_market_owner_mismatch')
    const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(yahooSymbol)}?interval=1d&range=1y`
    const res = await fetch(url, { headers: { 'User-Agent': 'Mozilla/5.0' } })
    if (!res.ok) throw new Error(`yahoo_http_${res.status}`)

    const data  = await res.json() as any
    const result = data.chart?.result?.[0]
    if (!result) throw new Error('yahoo_missing_result')
    // Bind returned prices to the exact requested security before preparing writes.
    if (data.chart.result.length !== 1 || result.meta?.symbol !== yahooSymbol) {
      throw new Error('yahoo_response_symbol_owner_mismatch')
    }

    const timestamps: number[] = result.timestamp ?? []
    const q = result.indicators?.quote?.[0]
    if (!q || !timestamps.length) throw new Error('yahoo_missing_quotes')

    const batch: D1PreparedStatement[] = []
    for (let i = 0; i < timestamps.length; i++) {
      const date = new Date(timestamps[i] * 1000).toISOString().split('T')[0]
      const o = q.open?.[i], h = q.high?.[i], l = q.low?.[i], cl = q.close?.[i], v = q.volume?.[i]
      if (cl == null) continue
      batch.push(db.prepare(
        // Yahoo chart quote OHLCV is split-adjusted, so it only fills dates that have no row yet.
        `INSERT INTO stock_prices (stock_id, date, open, high, low, close, volume)
         VALUES (?,?,?,?,?,?,?)
         ON CONFLICT(stock_id, date) DO NOTHING`
      ).bind(stock.id, date, o??null, h??null, l??null, cl, v??null))
    }
    if (!batch.length) throw new Error('yahoo_no_price_rows')
    await db.batch(batch)
    // 指標計算已移至 computeAndStoreIndicators()，由 Queue consumer 呼叫（SRP）
    return batch.length
  } catch (e) {
    console.error(`[Yahoo] Failed for ${stock.symbol}:`, e)
    throw e
  }
}

// ─── GET /api/stocks/:id/margin?days=60 ─────────────────────────────────────
stocks.get('/:id/margin', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const days = parsePosInt(c.req.query('days'), 60)

  const { results } = await databaseForDataDomain(c.env, 'market').prepare(
    'SELECT date, margin_buy, margin_sell, margin_balance, short_buy, short_sell, short_balance, margin_usage_pct, short_ratio FROM margin_data WHERE stock_id=? ORDER BY date DESC LIMIT ?'
  ).bind(id, days).all<Record<string, unknown>>()
  const since = results.length >= days ? String(results.at(-1)?.date) : '0000-01-01'
  const merged = await mergeArchivedMarketHistory(c.env, 'margin_data', id, since, results ?? [])
  const fields = ['date', 'margin_buy', 'margin_sell', 'margin_balance', 'short_buy', 'short_sell', 'short_balance', 'margin_usage_pct', 'short_ratio']
  return c.json(merged.reverse().slice(0, days).map(row => Object.fromEntries(fields.map(key => [key, row[key]]))))
})

// ─── GET /api/stocks/:id/ai-summary ─ 個股 AI 摘要（推薦+tags+籌碼+profile）──
stocks.get('/:id/ai-summary', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const stock = await databaseForDataDomain(c.env, 'core').prepare('SELECT symbol, name, sector, market FROM stocks WHERE id=?').bind(id).first<any>()
  if (!stock) return c.json({ error: '股票不存在' }, 404)

  // 平行查詢
  const [recRow, tagsRows, chipRows, profileRow, finRow] = await Promise.all([
    // 最新推薦
    databaseForDataDomain(c.env, 'core').prepare(
      'SELECT * FROM daily_recommendations WHERE symbol=? ORDER BY date DESC LIMIT 1'
    ).bind(stock.symbol).first<any>().catch(() => null),
    // FinLab 正式 taxonomy + StockVision concept overlay
    databaseForDataDomain(c.env, 'market').prepare(`
      SELECT tag, weight
      FROM (
        SELECT tag, weight,
               CASE tag_type WHEN 'industry_theme' THEN 0 WHEN 'subindustry' THEN 1 ELSE 2 END AS priority
          FROM finlab_taxonomy_tags
         WHERE symbol=?
           AND ((tag_type='industry' AND source='finlab.security_categories')
             OR (tag_type IN ('industry_theme','subindustry') AND source='finlab.security_industry_themes'))
      )
      ORDER BY priority, weight DESC, tag
    `).bind(stock.symbol).all<any>().then(r => r.results ?? []).catch(() => []),
    // 近 5 日法人
    databaseForDataDomain(c.env, 'market').prepare(`
      SELECT SUM(foreign_net) as foreign_net,
             SUM(trust_net) as trust_net,
             SUM(dealer_net) as dealer_net
      FROM (
        SELECT foreign_buy - foreign_sell as foreign_net,
               trust_buy - trust_sell as trust_net,
               dealer_buy - dealer_sell as dealer_net
        FROM chip_data WHERE symbol=? ORDER BY date DESC LIMIT 5
      )
    `).bind(stock.symbol).first<any>().catch(() => null),
    // 公司概況
    databaseForDataDomain(c.env, 'market').prepare(
      'SELECT business_desc, key_customers, key_suppliers FROM stock_profiles WHERE symbol=?'
    ).bind(stock.symbol).first<any>().catch(() => null),
    // 最新財報
    loadLatestStockFinancialSnapshot(c.env, id).catch(() => null),
  ])

  let recommendation = recRow
  if (recRow) {
    const audit = sanitizeDailyRecommendationAuditFields(recRow)
    const cleanRecRow = audit.archived ? { ...recRow, ...audit.sanitized } : recRow
    // Same hot queries as before; a recommendation date older than the predictions hot window
    // reads its R2 archive (no archive read for a hot date). A failed archive read is reported as
    // predictions_status='unavailable' instead of an empty, normal-looking vote summary.
    let predictionsStatus: 'ok' | 'unavailable' = 'ok'
    let predictionsError: string | null = null
    const { ensembleRows, perModelRows: perModel } = await readDailyRecommendationPredictions(
      c.env, databaseForDataDomain(c.env, 'learning'), recRow.date, [id],
    ).catch((error: unknown) => {
      predictionsStatus = 'unavailable'
      predictionsError = error instanceof Error ? error.message : String(error)
      return { ensembleRows: { results: [] as any[] }, perModelRows: { results: [] as any[] } }
    })
    const ensembleRow = ensembleRows.results[0] ?? null
    // A compact row whose run contract cannot be read is unavailable, not an empty alpha context.
    if (ensembleRow) await hydratePredictionRows(c.env, [ensembleRow], 'forecast_data', { onError: (message) => {
      predictionsStatus = 'unavailable'
      predictionsError = message
    } })
    const perModelRows = perModel.results
    const forecastData = parsePredictionForecastData(ensembleRow?.forecast_data) ?? {}
    const mlVoteSummary = resolveMlVoteSummary(cleanRecRow.ml_vote_summary, buildMlVoteSummary(forecastData, perModelRows))
    const watchPoints = (() => {
      try {
        return JSON.parse(cleanRecRow.watch_points ?? '[]')
      } catch {
        return []
      }
    })()
    const marketWatchPoint = buildMarketStructureWatchPoint(forecastData.alpha_context)
    const mlWatchPoint = buildMlVoteWatchPoint(mlVoteSummary)
    const enrichedWatchPoints = appendUniqueWatchPoint(
      appendUniqueWatchPoint(Array.isArray(watchPoints) ? watchPoints : [], marketWatchPoint),
      mlWatchPoint,
    )
    recommendation = {
      ...cleanRecRow,
      prediction_forecast_data: ensembleRow?.forecast_data ?? null,
      alpha_context: forecastData.alpha_context ?? null,
      alpha_allocation: forecastData.alpha_allocation ?? null,
      ml_vote_summary: mlVoteSummary,
      watch_points: enrichedWatchPoints,
      predictions_status: predictionsStatus,
      ...(predictionsError ? { predictions_error: predictionsError } : {}),
      ...(audit.archived ? { archived: true, status_label: ARCHIVED_STATUS_LABEL } : {}),
    }
  }

  return c.json({
    symbol: stock.symbol,
    name: stock.name,
    sector: stock.sector,
    market: stock.market,
    recommendation,
    tags: tagsRows,
    chip5d: chipRows,
    profile: profileRow,
    financials: finRow,
  })
})

export { stocks }
