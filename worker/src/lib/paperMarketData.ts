import { paperExecutionNow, paperExecutionDate } from './paperExecutionScope'
import { getExitMultiplier, getExitOrder, type MarketRegime } from './dynamicExitPriority'
import { readCurrentRegimeFamily } from './marketRegimeState'

export async function getPrevTradingDay(db: D1Database, kv?: KVNamespace, referenceDate?: string): Promise<string> {
  const today = referenceDate ?? new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  if (kv) {
    const dt = new Date(`${today}T00:00:00Z`)
    for (let i = 1; i <= 14; i += 1) {
      const d = new Date(dt.getTime() - i * 86400000)
      const dateStr = d.toISOString().slice(0, 10)
      const dayOfWeek = d.getUTCDay()
      if (dayOfWeek === 0 || dayOfWeek === 6) continue
      const isHoliday = await kv.get(`holiday:${dateStr}`)
      if (isHoliday) continue
      return dateStr
    }
  }

  const row = await db.prepare(
    'SELECT date FROM daily_recommendations WHERE date < ? ORDER BY date DESC LIMIT 1',
  ).bind(today).first<{ date: string }>()
  return row?.date ?? new Date(Date.parse(today+'T00:00:00Z') - 86400_000).toISOString().slice(0, 10)
}

export async function getCurrentRegime(kv: KVNamespace): Promise<MarketRegime | null> {
  return await readCurrentRegimeFamily(kv)
}

export function logRegimeShadow(
  caller: string,
  symbol: string,
  regime: MarketRegime,
  actualAction: string,
  actualReason: string,
  db?: D1Database,
): void {
  const hypOrder = getExitOrder(regime)
  const hypMult = {
    hardStop: getExitMultiplier(regime, 'hardStop'),
    atrTrail: getExitMultiplier(regime, 'atrTrail'),
    tp1: getExitMultiplier(regime, 'tp1'),
    tp2: getExitMultiplier(regime, 'tp2'),
    timeStop: getExitMultiplier(regime, 'timeStop'),
  }
  const ts = paperExecutionDate().toISOString()
  console.log(JSON.stringify({
    event: 'regime_shadow',
    caller,
    symbol,
    regime,
    actual_action: actualAction,
    actual_reason: actualReason,
    hypothetical_order: hypOrder,
    hypothetical_mult: hypMult,
    ts,
  }))

  if (db) {
    const twDate = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
    db.prepare(
      'INSERT INTO exit_shadow_log (ts, date, caller, symbol, regime, actual_action, actual_reason, hypothetical_order, hypothetical_mult) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
    ).bind(
      ts,
      twDate,
      caller,
      symbol,
      regime,
      actualAction,
      actualReason ?? null,
      JSON.stringify(hypOrder),
      JSON.stringify(hypMult),
    ).run().catch((e: any) => console.warn(`[ExitShadow] D1 insert failed: ${e?.message ?? e}`))
  }
}

export async function recordSellSettlement(
  db: D1Database,
  kv: KVNamespace,
  accountId: number,
  symbol: string,
  proceeds: number,
): Promise<number | null> {
  const { getSettlementDate } = await import('./dateUtils')
  const todayStr = new Date(paperExecutionNow() + 8 * 3600_000).toISOString().slice(0, 10)
  const settleDate = await getSettlementDate(todayStr, kv)
  const lastOrder = await db.prepare(
    "SELECT id FROM paper_orders WHERE account_id=? AND symbol=? AND side='sell' ORDER BY id DESC LIMIT 1",
  ).bind(accountId, symbol).first<{ id: number }>()

  await db.prepare(
    "INSERT INTO paper_settlements (account_id, order_id, symbol, side, amount, trade_date, settlement_date) VALUES (?, ?, ?, 'sell', ?, ?, ?)",
  ).bind(accountId, lastOrder?.id ?? 0, symbol, proceeds, todayStr, settleDate).run()
  return lastOrder?.id ?? null
}

export type DayTradeExitIntentKind = 'risk_stop' | 'take_profit' | 'model_exit' | 'time_stop' | 'forced_close'

export async function isDayTradeAllowed(
  symbol: string,
  shares: number,
  exitIntentKind: DayTradeExitIntentKind,
  kv: KVNamespace,
): Promise<{ allowed: boolean; reason: string }> {
  if (shares % 1000 !== 0) return { allowed: false, reason: 'board_lot_required_for_day_trade_exit' }

  // Inspect snapshot markers via Symbol.for directly so paperMarketData stays a leaf module
  // and does not pull paperKvOutageSnapshot -> riskConfig -> marketRegimeFactorPacket into
  // node:s12 / monitoring_worker static import closures.
  const kvObj = kv as unknown as Record<PropertyKey, unknown> | null | undefined
  const activeSnapshot = kvObj?.[Symbol.for('stockvision.paper.kv_outage_snapshot.v1')] as
    | { daytradeEligibleBroken?: boolean; tradeDate?: string }
    | undefined
  if (activeSnapshot?.daytradeEligibleBroken) {
    const emitCorruptAlert = kvObj?.[Symbol.for('stockvision.paper.kv_outage_daytrade_corrupt_alert_fn.v1')] as
      | ((tradeDate: string, symbol: string) => Promise<void>)
      | undefined
    if (typeof emitCorruptAlert === 'function' && activeSnapshot.tradeDate) {
      await emitCorruptAlert(activeSnapshot.tradeDate, symbol)
    }
    return { allowed: false, reason: 'snapshot_daytrade_eligible_corrupt' }
  }

  const raw = await kv.get('market:daytrade_eligible')
  if (!raw) return { allowed: false, reason: 'daytrade_eligibility_registry_missing' }
  try {
    const eligible = JSON.parse(raw) as string[]
    if (!Array.isArray(eligible) || !eligible.includes(symbol)) return { allowed: false, reason: `${symbol}_not_daytrade_eligible` }
  } catch {
    return { allowed: false, reason: 'daytrade_eligibility_registry_invalid' }
  }

  return { allowed: true, reason: `daytrade_exit_allowed:${exitIntentKind}` }
}

export async function getLatestPrice(db: D1Database, symbol: string): Promise<number | null> {
  const row = await db.prepare(`
    SELECT sp.close as price FROM stock_prices sp
    JOIN stocks s ON s.id = sp.stock_id
    WHERE s.symbol = ? AND sp.close IS NOT NULL
    ORDER BY sp.date DESC LIMIT 1
  `).bind(symbol).first<any>()
  return row?.price ?? null
}

export async function batchGetLatestPrices(db: D1Database, symbols: string[]): Promise<Map<string, number>> {
  if (symbols.length === 0) return new Map()
  const placeholders = symbols.map(() => '?').join(',')
  const { results } = await db.prepare(`
    SELECT s.symbol, sp.close as price
    FROM stocks s
    JOIN stock_prices sp ON sp.stock_id = s.id
    INNER JOIN (
      SELECT stock_id, MAX(date) as max_date
      FROM stock_prices
      WHERE close IS NOT NULL
      GROUP BY stock_id
    ) latest ON sp.stock_id = latest.stock_id AND sp.date = latest.max_date
    WHERE s.symbol IN (${placeholders})
  `).bind(...symbols).all<any>()

  const map = new Map<string, number>()
  for (const row of (results ?? [])) {
    if (row.price != null) map.set(row.symbol, row.price)
  }
  return map
}

export async function getStockName(db: D1Database, symbol: string): Promise<string> {
  const row = await db.prepare('SELECT name FROM stocks WHERE symbol=? LIMIT 1').bind(symbol).first<any>()
  return row?.name ?? symbol
}

export async function batchGetATR(db: D1Database, symbols: string[]): Promise<Map<string, number>> {
  if (symbols.length === 0) return new Map()
  const placeholders = symbols.map(() => '?').join(',')
  const { results } = await db.prepare(`
    SELECT s.symbol, ti.atr14
    FROM stocks s
    JOIN technical_indicators ti ON ti.stock_id = s.id
    WHERE s.symbol IN (${placeholders})
      AND ti.date = (SELECT MAX(t2.date) FROM technical_indicators t2 WHERE t2.stock_id = s.id)
  `).bind(...symbols).all<any>()

  const map = new Map<string, number>()
  for (const row of (results ?? [])) {
    if (row.atr14 != null) map.set(row.symbol, row.atr14)
  }
  return map
}

// ── Card #955 Batch 955-ng (P2 market+core Phase 1): PG-native SQL & concurrency locks (additive; D1 unchanged) ──
// Shared writers on `paper.paper_orders` / `paper.paper_settlements`:
//   - `worker/src/lib/paperMarketData.ts` (955-ng): `recordSellSettlement`, called by the rescore sell in
//     `worker/src/lib/paperWorkerTasks.ts`
//   - `worker/src/lib/paperSellTransaction.ts`, `worker/src/lib/paperSettlementTasks.ts`,
//     `worker/src/lib/paperEntryTasks.ts`, `worker/src/lib/paperExitTasks.ts`, `worker/src/lib/paperOrderIntent.ts`,
//     `worker/src/lib/paperWorkerTasks.ts` (PR #953), `worker/src/routes/paper.ts` (PR #927)
// All of them serialize on the account row of `paper.l4_portfolio_head_v1`; an advisory lock here would not
// exclude any of them. Lock sequence for `recordSellSettlement` (READ COMMITTED):
//   1. PAPER_MARKET_DATA_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
//   2. PAPER_MARKET_DATA_HEAD_FOR_UPDATE_PG_SQL (same text as PR #903 / #927 / #953; 0 rows = abort)
//   3. RECORD_SELL_SETTLEMENT_LAST_ORDER_FOR_SHARE_PG_SQL (`ORDER BY id DESC LIMIT 1 FOR SHARE`)
//   4. RECORD_SELL_SETTLEMENT_INSERT_PG_SQL
// The rescore sell INSERT into `paper.paper_orders` and steps 3-4 belong in one transaction under step 2;
// otherwise another sell of the same symbol can commit in between and take over the "latest order" id.

export const PAPER_MARKET_DATA_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const PAPER_MARKET_DATA_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const GET_PREV_TRADING_DAY_PG_SQL = `
SELECT date
  FROM core.daily_recommendations
 WHERE date < $1
 ORDER BY date DESC
 LIMIT 1
`.trim()

export const LOG_REGIME_SHADOW_INSERT_PG_SQL = `
INSERT INTO paper.exit_shadow_log
  (ts, date, caller, symbol, regime, actual_action, actual_reason, hypothetical_order, hypothetical_mult)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
`.trim()

export const RECORD_SELL_SETTLEMENT_LAST_ORDER_FOR_SHARE_PG_SQL = `
SELECT id
  FROM paper.paper_orders
 WHERE account_id = $1
   AND symbol = $2
   AND side = 'sell'
 ORDER BY id DESC
 LIMIT 1
   FOR SHARE
`.trim()

export const RECORD_SELL_SETTLEMENT_INSERT_PG_SQL = `
INSERT INTO paper.paper_settlements
  (account_id, order_id, symbol, side, amount, trade_date, settlement_date)
VALUES ($1, $2, $3, 'sell', $4, $5, $6)
`.trim()

export const GET_LATEST_PRICE_PG_SQL = `
SELECT sp.close AS price
  FROM market.stock_prices sp
  JOIN core.stocks s ON s.id = sp.stock_id
 WHERE s.symbol = $1
   AND sp.close IS NOT NULL
 ORDER BY sp.date DESC
 LIMIT 1
`.trim()

export function buildBatchGetLatestPricesPgSql(symbolCount: number): string {
  const n = Math.floor(symbolCount)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error('symbolCount must be positive')
  const placeholders = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(',')
  return `
    SELECT s.symbol, sp.close AS price
      FROM core.stocks s
      JOIN market.stock_prices sp ON sp.stock_id = s.id
     INNER JOIN (
       SELECT stock_id, MAX(date) AS max_date
         FROM market.stock_prices
        WHERE close IS NOT NULL
        GROUP BY stock_id
     ) AS latest ON sp.stock_id = latest.stock_id AND sp.date = latest.max_date
     WHERE s.symbol IN (${placeholders})
     ORDER BY s.symbol ASC
  `.trim()
}

export const GET_STOCK_NAME_PG_SQL = `
SELECT name
  FROM core.stocks
 WHERE symbol = $1
 LIMIT 1
`.trim()

export function buildBatchGetAtrPgSql(symbolCount: number): string {
  const n = Math.floor(symbolCount)
  if (!Number.isSafeInteger(n) || n <= 0) throw new Error('symbolCount must be positive')
  const placeholders = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(',')
  return `
    SELECT s.symbol, ti.atr14
      FROM core.stocks s
      JOIN market.technical_indicators ti ON ti.stock_id = s.id
     WHERE s.symbol IN (${placeholders})
       AND ti.date = (
         SELECT MAX(t2.date)
           FROM market.technical_indicators t2
          WHERE t2.stock_id = s.id
       )
     ORDER BY s.symbol ASC
  `.trim()
}
