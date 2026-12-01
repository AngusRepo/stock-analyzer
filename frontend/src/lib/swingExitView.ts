// Display model for the swing exit the Worker enforces (`swing_exit` on /api/paper/positions).
// The Worker projects the runtime rules; nothing here derives a stop or a holding limit.

export type SwingExitProjection = {
  mode: 'r33_decay' | 'orl'
  stop_price: number
  stop_pct: number
  max_hold_sessions: number
  sessions_held: number | null
  orl_price: number | null
  decay_checked_signal_date: string | null
  pending_exit: { reason: string; not_before_ms: number } | null
}

export type SwingExitDisplay =
  | { ok: false; error: string }
  | (SwingExitProjection & {
      ok: true
      stopLabel: string
      ruleText: string
      pendingText: string | null
    })

const PENDING_REASON: Record<string, string> = {
  swing_ehat_decay: 'Ê 衰退出場',
  swing_20_sessions: '持有期滿出場',
  swing_hard_stop_8: '停損出場',
  swing_daily_orl: 'ORL 隔日出場',
}

export const pct = (v: number) => `${v > 0 ? '+' : v < 0 ? '−' : ''}${Math.abs(v * 100).toFixed(1)}%`

function twTime(ms: number) {
  const d = new Date(ms + 8 * 3600_000)
  return `${d.getUTCMonth() + 1}/${d.getUTCDate()} ${String(d.getUTCHours()).padStart(2, '0')}:${String(d.getUTCMinutes()).padStart(2, '0')}`
}

export function readSwingExit(raw: unknown): SwingExitDisplay | null {
  if (!raw || typeof raw !== 'object') return null
  const v = raw as Record<string, any>
  if (typeof v.error === 'string') return { ok: false, error: v.error }
  if (![v.stop_price, v.stop_pct, v.max_hold_sessions].every(Number.isFinite)) return { ok: false, error: 'swing_exit_projection_invalid' }
  const p = v as SwingExitProjection
  const decay = p.mode === 'r33_decay'
  const ruleText = [
    decay ? 'Ê ≤ 0 → 次一交易日開盤出場' : `收盤 < ORL ${p.orl_price ?? '-'} → 次日 09:05 出場`,
    `跌破 ${pct(p.stop_pct)} 盤中出場`,
    `滿 ${p.max_hold_sessions} 交易日出場`,
    'L4 調倉減碼、風控去風險可提前出場',
    '無 TP',
  ].join('；')
  return {
    ...p, ok: true,
    stopLabel: `成交價 ${pct(p.stop_pct)}`,
    ruleText,
    pendingText: p.pending_exit
      ? `已排定${PENDING_REASON[p.pending_exit.reason] ?? p.pending_exit.reason}，${twTime(p.pending_exit.not_before_ms)} 起送單；反彈不取消`
      : null,
  }
}

/** Price-axis geometry: stop, cost and current on one line, domain padded so labels fit. */
export function swingAxis(input: { stop: number; cost: number; current: number }, width = 520, pad = 24) {
  const lo = Math.min(input.stop, input.cost, input.current)
  const hi = Math.max(input.stop, input.cost, input.current)
  const span = Math.max(hi - lo, hi * 0.01)
  const min = lo - span * 0.12, max = hi + span * 0.12
  const x = (p: number) => pad + (p - min) / (max - min) * (width - pad * 2)
  return { x, min, max }
}

export const swingExitError = (view: SwingExitDisplay | null) =>
  view && view.ok === false ? (view as { error: string }).error : 'swing_exit_missing'
