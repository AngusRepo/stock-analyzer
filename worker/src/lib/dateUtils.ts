import { paperExecutionNow } from './paperExecutionScope'
/**
 * dateUtils.ts — Taiwan timezone helpers
 *
 * Cloudflare Workers 沒有 timezone support，用固定 UTC+8 offset 計算台灣時間。
 */

const TW_OFFSET_MS = 8 * 3600_000

export function twNow(): Date {
  return new Date(paperExecutionNow() + TW_OFFSET_MS)
}

export function twToday(): string {
  return twNow().toISOString().slice(0, 10)
}

export function twDaysAgo(days: number): string {
  return new Date(paperExecutionNow() + TW_OFFSET_MS - days * 86400000).toISOString().slice(0, 10)
}

/**
 * T+2 settlement date：從 tradeDate 開始跳 2 個 business day（排除週末 + KV holiday）。
 * @param tradeDate YYYY-MM-DD
 * @param kv KVNamespace — 查 holiday:{date} key
 */
export async function getSettlementDate(tradeDate: string, kv: KVNamespace): Promise<string> {
  let d = new Date(tradeDate + 'T00:00:00Z')
  let bizDays = 0
  while (bizDays < 2) {
    d = new Date(d.getTime() + 86400_000)
    const dow = d.getUTCDay()
    if (dow === 0 || dow === 6) continue // skip weekend
    const dateStr = d.toISOString().slice(0, 10)
    const isHoliday = await kv.get(`holiday:${dateStr}`)
    if (isHoliday) continue
    bizDays++
  }
  return d.toISOString().slice(0, 10)
}

export interface SimulatedSettlement {
  settlementDate: string
  amount: number
  side?: 'sell' | 'buy'
}

export type AvailableCashTarget =
  | {
      settlementDate: string
      simulatedSettlements?: readonly SimulatedSettlement[]
    }
  | {
      tradeDate: string
      kv: KVNamespace
      simulatedSettlements?: readonly SimulatedSettlement[]
    }

/**
 * 查詢 paper_settlements 算出新買單（預計於 S = targetSettlementDate 交割）可用的購買力。
 *
 * 逐交割日累積淨現金流：
 *   C(d) = settledCash + Σ unsettled_sell[settlement_date <= d] - Σ unsettled_buy[settlement_date <= d]
 *   available = min_{d ∈ {S} ∪ {unsettled settlement_date > S}} C(d)
 */
export async function getAvailableCash(
  db: D1Database,
  accountId: number,
  target: AvailableCashTarget,
): Promise<number> {
  const targetSettlementDate = 'settlementDate' in target
    ? target.settlementDate
    : await getSettlementDate(target.tradeDate, target.kv)

  const acc = await db.prepare('SELECT cash FROM paper_accounts WHERE id=?')
    .bind(accountId)
    .first<{ cash: number }>()
  const settledCash = acc?.cash ?? 0

  // Single SQL query on idx_settlements_account(account_id, settled):
  // fold all unsettled rows with settlement_date <= S into bucket S, keeping > S buckets ordered.
  const settled = await db.prepare(
    `SELECT
       CASE WHEN settlement_date <= ? THEN ? ELSE settlement_date END AS bucket_date,
       COALESCE(SUM(CASE WHEN side = 'sell' THEN amount ELSE 0 END), 0) AS sell_total,
       COALESCE(SUM(CASE WHEN side = 'buy' THEN amount ELSE 0 END), 0) AS buy_total
     FROM paper_settlements
     WHERE account_id = ? AND settled = 0
     GROUP BY bucket_date
     ORDER BY bucket_date ASC`,
  ).bind(targetSettlementDate, targetSettlementDate, accountId)
    .all<{ bucket_date: string; sell_total: number; buy_total: number }>()

  const netByBucket = new Map<string, number>()
  for (const row of settled?.results ?? []) {
    const key = row.bucket_date
    netByBucket.set(key, (netByBucket.get(key) ?? 0) + Number(row.sell_total ?? 0) - Number(row.buy_total ?? 0))
  }

  for (const sim of target.simulatedSettlements ?? []) {
    if (!Number.isFinite(sim.amount)) return NaN
    const key = sim.settlementDate <= targetSettlementDate ? targetSettlementDate : sim.settlementDate
    const signed = (sim.side ?? 'sell') === 'buy' ? -sim.amount : sim.amount
    netByBucket.set(key, (netByBucket.get(key) ?? 0) + signed)
  }

  let running = settledCash + (netByBucket.get(targetSettlementDate) ?? 0)
  let available = running
  const futureDates = [...netByBucket.keys()].filter((d) => d > targetSettlementDate).sort()
  for (const d of futureDates) {
    running += netByBucket.get(d)!
    if (running < available) available = running
  }

  return available
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants (additive only; D1 runtime untouched).
export const PAPER_AVAILABLE_CASH_ACCOUNT_PG_SQL =
  'SELECT cash FROM paper.paper_accounts WHERE id = $1'

export const PAPER_AVAILABLE_CASH_SETTLEMENT_BUCKETS_PG_SQL = `SELECT
    CASE WHEN settlement_date <= $1 THEN $2 ELSE settlement_date END AS bucket_date,
    COALESCE(SUM(CASE WHEN side = 'sell' THEN amount ELSE 0.0 END), 0.0) AS sell_total,
    COALESCE(SUM(CASE WHEN side = 'buy' THEN amount ELSE 0.0 END), 0.0) AS buy_total
  FROM paper.paper_settlements
  WHERE account_id = $3 AND settled = 0
  GROUP BY 1
  ORDER BY bucket_date ASC`
