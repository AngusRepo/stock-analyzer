/**
 * riskTriggers.ts — #28b Tier 1 event trigger (T1.2).
 *
 *   T1.2 detectRegimeShift   — called from controllerDailyWorkflows.ts:144 before
 *                              regime-compute overwrites market_regime_state; logs
 *                              regime shifts (auto-Optuna disabled per Wei 2026-12-08
 *                              board#519; queue retained for manual research runs).
 *
 * Retired (Wei 2026-12-11 AQ, board#620 / #227):
 *   - T1.3 rolling Sharpe trigger: removed; rolling 30d Sharpe and its KV display
 *     threshold (trading:config.risk.sharpe_rolling_threshold) are now surfaced
 *     display-only in GET /api/paper/drawdown-check (paperDrawdownCheck.ts).
 *   - T1.4 single-day drawdown trigger: removed; single-day loss control is owned
 *     exclusively by P8 (riskChecks/p8DailyPnl.ts, trading:risk_config.portfolio.dailyPnlLossLimit*).
 */

import type { Bindings } from '../types'
import { enqueueOptunaRequest } from './optunaQueue'

// T1.2 auto-enqueue of the per-regime Optuna job (off since Wei 2026-12-08, see detectRegimeShift).
const REGIME_SHIFT_AUTO_OPTUNA = false

/**
 * T1.2: detect HMM regime label change (today vs prev KV value). Must be
 * called BEFORE the /regime/compute call overwrites market_regime_state. Caller passes
 * the new label post-compute for comparison.
 *
 * @returns summary string for scheduler run logs (e.g. "shift:sideways→volatile" / "same")
 */
export async function detectRegimeShift(
  env: Bindings,
  prevLabel: string | null,
  newLabel: string | null,
): Promise<string> {
  if (!prevLabel || !newLabel) return 'skip(missing_label)'
  if (prevLabel === newLabel) return 'same'
  // Wei 2026-12-08 (board#519): a regime shift no longer enqueues the per-regime Optuna job. 11/23–12/04 it ran with
  // the HMM failing to load (every trade bucketed sideways), only wrote the sandbox, and Paper swing exits never read
  // the sltp it tunes (paperExitPolicy voids resolvedSltp). The job and its queue stay for manual research runs.
  if (!REGIME_SHIFT_AUTO_OPTUNA) {
    console.log(`[RiskTrigger/T1.2] regime shift ${prevLabel}→${newLabel} (auto Optuna off)`)
    return `shift:${prevLabel}→${newLabel} auto_optuna_off`
  }
  try {
    const { enqueued } = await enqueueOptunaRequest(env.KV, {
      reason: 'regime_shift',
      target: 'per_regime',
      regime_hint: newLabel,
      note: `${prevLabel}→${newLabel}`,
    })
    const verb = enqueued ? 'enqueued' : 'deduped'
    console.log(`[RiskTrigger/T1.2] regime shift ${prevLabel}→${newLabel} ${verb}`)
    return `shift:${prevLabel}→${newLabel} ${verb}`
  } catch (e: any) {
    console.warn(`[RiskTrigger/T1.2] enqueue failed: ${e?.message ?? e}`)
    return `shift:${prevLabel}→${newLabel} error`
  }
}
