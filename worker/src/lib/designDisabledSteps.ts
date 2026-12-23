/**
 * Post-close steps disabled by design (Wei, 2026-11-18): serving-pointer promotion and the strategy
 * policy update belong to the R33 monthly promotion. The gates that keep them from running are
 * unchanged; this token only names the skip in receipts and scheduler status, so it reads as the
 * intended no-op rather than a daily "should have run" incident.
 */
export const R33_MONTHLY_PROMOTION_DESIGN_DISABLED = 'disabled_by_design:r33_monthly_promotion_owner'

/** LinUCB retired (Wei, 2026-12-01, option C): after R33 it is on no selection or sizing path, so the
 * post-close chain no longer refreshes its reward ledger and only records this skip receipt. */
export const LINUCB_RETIRED_DESIGN_DISABLED = 'disabled_by_design:linucb_retired'

/** Obsidian sync retired (Wei, 2026-12-02, FG-11g): the Angus-brain vault it pushed to is abandoned and nothing reads
 * it, so the post-close chain no longer calls the controller and only records this skip receipt. */
export const OBSIDIAN_RETIRED_DESIGN_DISABLED = 'disabled_by_design:obsidian_retired'

/** Daily report retired (Wei, 2026-12-03, DAILYREPORT-PAPER-COLS): no frontend/downstream reader consumes
 * stock_analysis_reports or the daily push; the post-close chain only records this skip receipt. */
export const DAILY_REPORT_RETIRED_DESIGN_DISABLED = 'disabled_by_design:daily_report_retired'

/** Meta-learning shadow retired (Wei, 2026-12-13, board#656): NeuralUCB/NeuralTS/NeuCB shadow runs have
 * 0 trading/selection consumers and block ml-service; code and meta_shadow_decisions history are retained. */
export const META_LEARNING_RETIRED_DESIGN_DISABLED = 'disabled_by_design:meta_learning_retired'

/** Legacy nightly artifact-auto-promotion disabled by design (Wei, 2026-12-05 #8, board#842): serving-pointer
 * promotion belongs to R33 monthly auto-promotion; post-close always records a skip receipt without calling controller. */
export const R33_AUTO_PROMOTION_DESIGN_DISABLED = 'disabled_by_design:r33_auto_promotion'

/** A skip receipt for the step itself leads with the token; a summary that merely mentions it does not count. */
export function isDesignDisabledSummary(summary?: string | null): boolean {
  const text = (summary ?? '').trimStart()
  return text.startsWith(R33_MONTHLY_PROMOTION_DESIGN_DISABLED) || text.startsWith(R33_AUTO_PROMOTION_DESIGN_DISABLED)
    || text.startsWith(LINUCB_RETIRED_DESIGN_DISABLED) || text.startsWith(OBSIDIAN_RETIRED_DESIGN_DISABLED)
    || text.startsWith(DAILY_REPORT_RETIRED_DESIGN_DISABLED) || text.startsWith(META_LEARNING_RETIRED_DESIGN_DISABLED)
}
