/**
 * 交易室成交明細：桌機寬時左欄與右欄等高，成交明細依剩下的高度決定每頁筆數。
 * 列高不固定（原因欄會換行）：加列用平均列高估，放不下時用實際列高從尾巴減到剛好放得下，
 * 並記住減列時的可用高度；同一個高度下不再加回去，避免在兩個筆數之間來回跳。
 */
export const TRADE_HISTORY_MIN_PAGE_SIZE = 10
export const TRADE_HISTORY_MAX_PAGE_SIZE = 50

export function nextFillPageSize({
  pageSize,
  rowHeights,
  chromeHeight,
  availableHeight,
  growBlockedAt,
}: {
  pageSize: number
  /** 目前畫出的每一列實際高度。 */
  rowHeights: number[]
  /** 表格本身除了列以外的高度（框線、間距）。 */
  chromeHeight: number
  availableHeight: number
  /** 上一次因放不下而減列時的可用高度；可用高度沒變就不再加列。 */
  growBlockedAt: number | null
}): { pageSize: number; shrank: boolean } {
  const rows = rowHeights.length
  const used = rowHeights.reduce((sum, height) => sum + height, 0)
  if (rows <= 0 || used <= 0 || availableHeight <= 0) return { pageSize, shrank: false }
  const clamp = (value: number) => Math.min(TRADE_HISTORY_MAX_PAGE_SIZE, Math.max(TRADE_HISTORY_MIN_PAGE_SIZE, value))
  const overflow = used + Math.max(0, chromeHeight) - availableHeight
  if (overflow > 1) {
    let removed = 0, drop = 0
    while (drop < rows && removed < overflow) removed += rowHeights[rows - 1 - drop++]
    const next = clamp(rows - drop)
    return { pageSize: next, shrank: next !== pageSize }
  }
  // 最後一頁筆數不足時不加：加了也只會留白。
  if (rows < pageSize) return { pageSize, shrank: false }
  if (growBlockedAt != null && Math.abs(availableHeight - growBlockedAt) < 2) return { pageSize, shrank: false }
  const average = used / rows
  const spare = -overflow
  // 減過列的高度不會再加，所以空出一列就可以試著加；放不下會減回來並記住這個高度。
  if (spare >= average) return { pageSize: clamp(rows + Math.floor(spare / average)), shrank: false }
  return { pageSize, shrank: false }
}

/**
 * 桌機寬時成交明細的最小高度（右欄較矮時也放得下 10 筆）。只用前 10 列算：換每頁筆數時
 * 最小高度不跟著變，否則可用高度跟著動、繞過 growBlockedAt 又來回跳。
 */
export function tradeHistoryMinFillHeight({ rowHeights, headHeight, chromeHeight }: { rowHeights: number[]; headHeight: number; chromeHeight: number }): number | undefined {
  const first = rowHeights.slice(0, TRADE_HISTORY_MIN_PAGE_SIZE)
  if (first.length === 0) return undefined
  const average = first.reduce((sum, height) => sum + height, 0) / first.length
  return Math.ceil(headHeight + Math.max(0, chromeHeight) + average * TRADE_HISTORY_MIN_PAGE_SIZE)
}

/** 每頁筆數改變時，讓目前看的第一筆仍在畫面上。 */
export function pageKeepingFirstRow(page: number, oldSize: number, newSize: number): number {
  return Math.floor(((page - 1) * oldSize) / newSize) + 1
}
