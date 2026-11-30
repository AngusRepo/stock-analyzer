import { pct, swingAxis, type SwingExitDisplay } from '@/lib/swingExitView'
import { useNarrow } from '@/lib/useNarrow'

const money = (v: number) => v.toLocaleString('zh-TW', { minimumFractionDigits: 2, maximumFractionDigits: 2 })

/** One swing position: stop / cost / current on a price axis, then the holding-days bar.
 * Every number comes from the Worker's swing_exit projection and the position row. */
export function SwingExitAxis({ view, cost, current }: { view: Extract<SwingExitDisplay, { ok: true }>; cost: number; current: number }) {
  const W = useNarrow() ? 340 : 520
  const { x } = swingAxis({ stop: view.stop_price, cost, current }, W)
  const xs = x(view.stop_price), xc = x(cost), xp = x(current)
  const toStop = view.stop_price / current - 1
  const held = view.sessions_held
  const max = view.max_hold_sessions
  const anchor = (px: number) => px < 90 ? 'start' : px > W - 90 ? 'end' : 'middle'
  return (
    <div className="min-w-0">
      <svg viewBox={`0 0 ${W} 66`} width="100%" role="img" aria-label={`停損 ${money(view.stop_price)}、成本 ${money(cost)}、現價 ${money(current)}`}>
        <line x1={24} x2={W - 24} y1={32} y2={32} className="stroke-border" strokeWidth={2} />
        <rect x={24} y={27} width={Math.max(0, xs - 24)} height={10} className="fill-fail" opacity={0.22} />
        <line x1={xs} x2={xs} y1={18} y2={46} className="stroke-fail" strokeWidth={2.5} />
        <text x={xs} y={60} className="fill-fail" fontSize={13} textAnchor={anchor(xs)}>停損 {money(view.stop_price)}（{pct(view.stop_pct)}）</text>
        <line x1={xc} x2={xc} y1={23} y2={41} className="stroke-muted-foreground" strokeWidth={2} />
        <text x={xc} y={60} className="fill-muted-foreground" fontSize={13} textAnchor={anchor(xc)}>成本 {money(cost)}</text>
        <circle cx={xp} cy={32} r={6} className="fill-foreground" />
        <text x={xp} y={13} className="fill-foreground" fontSize={13} textAnchor={anchor(xp)}>現價 {money(current)}</text>
      </svg>
      <div className="mt-1 flex flex-wrap items-center gap-x-5 gap-y-1 text-[13px]">
        <span className="text-muted-foreground">距停損 <b className="sv-num text-foreground">{pct(toStop)}</b></span>
        <span className="flex items-center gap-2 text-muted-foreground">
          持有
          <span className="relative inline-block h-2 w-28 overflow-hidden rounded-sm bg-white/15" aria-hidden>
            {held != null && <i className="absolute inset-y-0 left-0 bg-foreground/80" style={{ width: `${Math.min(1, held / max) * 100}%` }} />}
          </span>
          <b className="sv-num text-foreground">{held ?? '?'} / {max}</b> 交易日
        </span>
        {view.mode === 'r33_decay' && (
          <span className="text-muted-foreground">Ê 衰退檢查 <b className="sv-num text-foreground">{view.decay_checked_signal_date ?? '尚未檢查'}</b></span>
        )}
      </div>
      {view.pendingText && <div className="mt-1 text-[13px] text-warn">{view.pendingText}</div>}
    </div>
  )
}
