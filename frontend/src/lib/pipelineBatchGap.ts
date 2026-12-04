/**
 * 明日要買：L4 計畫與待買批次不是同一輪時（早上新計畫已寫、批次還沒建或正在寫，或兩者訊號日不同），
 * 沒進批次的檔不能判成「未列入待買」，回傳要顯示的原因；同一輪回傳 null。
 */
export function pendingBatchGap(input: {
  planSignalDate: string | null | undefined
  batchSourceRecoDate: string | null | undefined
  batchResolvedFrom: string | null | undefined
  /** pending_buy_runs.candidate_count（meta.candidate_count）；run 先寫、items 逐筆寫入的空窗用。 */
  batchCandidateCount?: number | null
  batchSize: number
  /** /pending-buys 的 trading_day；false＝今天休市。 */
  tradingDay?: boolean | null
}): string | null {
  if (input.batchResolvedFrom === 'empty') return input.tradingDay === false ? '今日休市，無待買批次' : '待買批次尚未建立'
  if ((input.batchCandidateCount ?? 0) > 0 && input.batchSize === 0) return '待買批次寫入中'
  if (input.planSignalDate && input.batchSourceRecoDate && input.planSignalDate !== input.batchSourceRecoDate) return '計畫與批次不同日'
  return null
}
