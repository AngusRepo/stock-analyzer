import { Hono } from 'hono'
import { mergeArchivedMarketHistory } from '../lib/retentionMarketReader'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import { advisoryLock, withDomainTransaction } from '../lib/pgDomainTransaction'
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
import { authMiddleware, adminMiddleware, requireAdminOrServiceToken } from '../lib/auth'
import { rateLimitMiddleware } from '../lib/rateLimit'
import { loadStockFinancialRows } from '../lib/fundamentalData'

const stocks = new Hono<{ Bindings: Bindings; Variables: Variables }>()

// ─── GET /api/stocks/search?q=xxx (admin / service only; StockQuickDrawer is admin-only) ─
// D1 rejects a LIKE pattern over 50 bytes (#651): '%' + q + '%' must stay within it, so q gets 48 bytes.
export const STOCK_SEARCH_MAX_QUERY_BYTES = 48
stocks.get('/search', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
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
// 交易室盤前 20 日 K 線（BotDashboard admin 頁專用）：一次帶多檔，symbol 走 stocks 唯一索引、價格走 idx_prices_stock_date，
// 取代逐檔 search（LIKE 全表掃）＋prices。只讀近期熱資料，不合併封存。
const DAILY_BARS_MAX_SYMBOLS = 30
stocks.get('/daily-bars', async (c) => {
  const authError = await requireAdminOrServiceToken(c)
  if (authError) return authError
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

// ─── POST /api/stocks  →  add stock (admin only) ─────────────────────────────
// [CODE-REVIEW-FIX] 2026-03-23: 全域 stocks 表，非 admin 不應新增
// 加 rate limiting 防止 admin 腳本誤觸浪費 D1 寫入額度
stocks.post('/', rateLimitMiddleware('api'), authMiddleware, adminMiddleware, async (c) => {
  const { symbol, name, market = 'TWSE' } = await c.req.json()
  if (!symbol || !name) return c.json({ error: '請提供 symbol 與 name' }, 400)

  const sym = symbol.toUpperCase()
  const canonicalSector = (await loadPrimaryFinLabIndustries(c.env)).get(sym) ?? null
  const outcome = await withDomainTransaction(
    c.env,
    'core',
    [advisoryLock('core', 'core:stocks:screener_watchlist')],
    async () => {
      const existing = await databaseForDataDomain(c.env, 'core').prepare(
        'SELECT id, in_current_watchlist FROM stocks WHERE symbol=?'
      ).bind(sym).first<{ id: number; in_current_watchlist: number }>()

      if (existing?.in_current_watchlist) return { status: 409 as const }

      if (existing) {
        await databaseForDataDomain(c.env, 'core').prepare('UPDATE stocks SET in_current_watchlist=1, name=?, sector=? WHERE id=?')
          .bind(name, canonicalSector, existing.id).run()
        const row = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(existing.id).first()
        return { status: 201 as const, row }
      }

      const result = await databaseForDataDomain(c.env, 'core').prepare(
        'INSERT INTO stocks (symbol, name, market, sector) VALUES (?,?,?,?) RETURNING id'
      ).bind(sym, name, market, canonicalSector).first<{ id: number }>()

      if (!result) return { status: 500 as const }

      const row = await databaseForDataDomain(c.env, 'core').prepare('SELECT * FROM stocks WHERE id=?').bind(result.id).first()
      return { status: 201 as const, row }
    },
  )

  if (outcome.status === 409) return c.json({ error: '股票已存在' }, 409)
  if (outcome.status === 500) return c.json({ error: '新增失敗' }, 500)
  return c.json(outcome.row, 201)
})

// ─── DELETE /api/stocks/:id (admin only) ─────────────────────────────────────
// [CODE-REVIEW-FIX] 2026-03-23: 全域 stocks 表，非 admin 不應刪除
stocks.delete('/:id', authMiddleware, adminMiddleware, async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  await withDomainTransaction(c.env, 'core', [advisoryLock('core', 'core:stocks:screener_watchlist')], () =>
    databaseForDataDomain(c.env, 'core').prepare('UPDATE stocks SET in_current_watchlist=0 WHERE id=?').bind(id).run())
  return c.json({ success: true })
})

// ─── GET /api/stocks/:id/prices?days=365 ─────────────────────────────────────
export const STOCK_PRICES_MAX_DAYS = 1500
stocks.get('/:id/prices', async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const days = Math.min(parsePosInt(c.req.query('days'), 365), STOCK_PRICES_MAX_DAYS)
  const since = new Date(Date.now() - days * 86400000).toISOString().split('T')[0]

  const { results } = await databaseForDataDomain(c.env, 'market').prepare(
    'SELECT * FROM stock_prices WHERE stock_id=? AND date>=? ORDER BY date'
  ).bind(id, since).all<Record<string, unknown>>()
  return c.json(await mergeArchivedMarketHistory(c.env, 'stock_prices', id, since, results ?? []))
})

// ─── GET /api/stocks/:id/financials?limit=12 ─────────────────────────────────
stocks.get('/:id/financials', authMiddleware, async (c) => {
  const id = parseId(c.req.param('id'))
  if (!id) return c.json({ error: '無效 ID' }, 400)
  const limit = Math.min(parsePosInt(c.req.query('limit'), 12), 60)
  const asOfDate = parseIsoDate(c.req.query('asOf'))

  const rows = await loadStockFinancialRows(c.env, id, { limit, asOf: asOfDate })
  if (!rows.length) return c.json({ error: 'stock_not_found' }, 404)
  return c.json(rows)
})

stocks.get('/:id/card-chip-context', authMiddleware, async (c) => {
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

// ---------------------------------------------------------------------------
// PG-native SQL constants & builders (Card #955 Batch `955-b4`, Phase 1 —
// additive only; NOT wired into live execution).
//
// Shared writers across batches (Phase 2 cutover preconditions):
//   - `core.stocks` watchlist writes (`POST /`, `DELETE /:id`): share
//     `pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))`
//     under `SET LOCAL lock_timeout = '5s'` with `worker/src/lib/marketScreener.ts`
//     (PR #936 CR r1 S4), plus standalone `ORDER BY id ASC FOR UPDATE` row locks.
//     Other shared `core.stocks` writers: `ml-controller/services/finlab_canonical_materializer.py`
//     (Batch `955-b4`), `worker/src/lib/finlabTaxonomy.ts`, `worker/src/lib/screenerSeedQuality.ts`
//     (PR #902), `tools/repair_finlab_taxonomy_owner.py` (PR #902).
// ---------------------------------------------------------------------------

export const STOCKS_ROUTE_LOCK_TIMEOUT_PG_SQL = `SET LOCAL lock_timeout = '5s'`
export const STOCKS_ROUTE_WATCHLIST_ADVISORY_LOCK_PG_SQL =
  `SELECT pg_advisory_xact_lock(hashtextextended('core:stocks:screener_watchlist', 0))`
export const STOCKS_ROUTE_LOCK_BY_SYMBOL_PG_SQL =
  `SELECT id, in_current_watchlist FROM core.stocks WHERE symbol = $1 ORDER BY id ASC FOR UPDATE`
export const STOCKS_ROUTE_LOCK_BY_ID_PG_SQL =
  `SELECT id FROM core.stocks WHERE id = $1 ORDER BY id ASC FOR UPDATE`

export const STOCKS_SEARCH_PG_SQL =
  `SELECT * FROM core.stocks WHERE (symbol ILIKE $1 OR name ILIKE $2) ORDER BY in_current_watchlist DESC NULLS LAST, symbol ASC LIMIT $3`

export function buildStocksBySymbolsPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const ph = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(',')
  return `SELECT id, symbol FROM core.stocks WHERE symbol IN (${ph}) ORDER BY id ASC`
}

export function buildDailyBarsPricesPgSql(stockCount: number): string {
  if (!Number.isInteger(stockCount) || stockCount <= 0) {
    throw new Error('stockCount must be a positive integer')
  }
  const ph = Array.from({ length: stockCount }, (_, i) => `$${i + 1}`).join(',')
  return `SELECT stock_id, date, open, high, low, close FROM market.stock_prices WHERE stock_id IN (${ph}) AND date >= $${stockCount + 1} ORDER BY stock_id ASC, date ASC`
}

export const STOCKS_FIND_BY_SYMBOL_PG_SQL =
  `SELECT id, in_current_watchlist FROM core.stocks WHERE symbol = $1`

export const STOCKS_ACTIVATE_WATCHLIST_PG_SQL =
  `UPDATE core.stocks SET in_current_watchlist = 1, name = $1, sector = $2 WHERE id = $3`

export const STOCKS_BY_ID_PG_SQL =
  `SELECT * FROM core.stocks WHERE id = $1`

export const STOCKS_INSERT_RETURNING_ID_PG_SQL =
  `INSERT INTO core.stocks (symbol, name, market, sector) VALUES ($1, $2, $3, $4) RETURNING id`

export const STOCKS_DEACTIVATE_WATCHLIST_PG_SQL =
  `UPDATE core.stocks SET in_current_watchlist = 0 WHERE id = $1`

export const STOCK_PRICES_SINCE_PG_SQL =
  `SELECT * FROM market.stock_prices WHERE stock_id = $1 AND date >= $2 ORDER BY date ASC`

export const STOCK_IDENTITY_BY_ID_PG_SQL =
  `SELECT id, symbol FROM core.stocks WHERE id = $1`

export const CARD_CHIP_LATEST_PG_SQL =
  `SELECT symbol, date, foreign_buy, foreign_sell, foreign_net, trust_buy, trust_sell, trust_net, dealer_buy, dealer_sell, dealer_net FROM market.chip_data WHERE symbol = $1 AND date <= $2 ORDER BY date DESC LIMIT 1`

export const CARD_BROKER_RANK_TABLE_EXISTS_PG_SQL =
  `SELECT tablename AS name FROM pg_catalog.pg_tables WHERE schemaname = 'market' AND tablename = 'canonical_broker_rank_daily' LIMIT 1`

// Deterministic tie-breaker `legacy_rowid ASC` matches SQLite `idx_canonical_broker_flow_symbol(stock_id, date DESC)`.
export const CARD_BROKER_FLOW_LATEST_PG_SQL =
  `SELECT stock_id, date, market_segment, buy_shares, sell_shares, net_shares, dominant_net_shares, gross_imbalance_shares, estimated_amount, broker_count, concentration, source FROM market.canonical_broker_flow_daily WHERE stock_id = $1 AND date <= $2 ORDER BY date DESC, legacy_rowid ASC LIMIT 1`

// Deterministic tie-breaker `legacy_rowid ASC` matches SQLite `idx_canonical_broker_rank_symbol(stock_id, date DESC)` + temp B-tree order.
export const CARD_BROKER_RANK_DAY_PG_SQL =
  `SELECT stock_id, date, market_segment, rank_side, rank_no, broker_code, broker_name, buy_lots, sell_lots, net_lots, source FROM market.canonical_broker_rank_daily WHERE stock_id = $1 AND date = $2 AND rank_side IN ('buy', 'sell') ORDER BY rank_side ASC, rank_no ASC, legacy_rowid ASC`

export const YAHOO_STOCK_PRICES_INSERT_PG_SQL =
  `INSERT INTO market.stock_prices (stock_id, date, open, high, low, close, volume) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (stock_id, date) DO NOTHING`

export { stocks }
