import { useLayoutEffect, useRef, useState } from 'react'
import { pct, swingAxis, type SwingExitDisplay } from '@/lib/swingExitView'

const money = (v: number) => v.toLocaleString('zh-TW', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
// FONT＝text-xs（0.75rem × 18px 根字級），跟旁邊表格字一樣大。
const H = 46, LINE_Y = 22, FONT = 13.5

/** One swing position: stop / cost / current on a price axis, then the holding-days bar.
 * Every number comes from the Worker's swing_exit projection and the position row.
 * The SVG is drawn in the container's own pixel width (no viewBox scaling), so its 11px labels
 * stay the same size as the text in the cells beside it. */
export function SwingExitAxis({ view, cost, current }: { view: Extract<SwingExitDisplay, { ok: true }>; cost: number; current: number }) {
  const box = useRef<HTMLDivElement>(null)
  const [W, setW] = useState(320)
  useLayoutEffect(() => {
    const el = box.current
    if (!el) return
    const sync = () => setW(Math.max(200, Math.round(el.clientWidth)))
    sync()
    const ro = new ResizeObserver(sync)
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  const pad = 12
  const { x } = swingAxis({ stop: view.stop_price, cost, current }, W, pad)
  const xs = x(view.stop_price), xc = x(cost), xp = x(current)
  const toStop = view.stop_price / current - 1
  const held = view.sessions_held
  const max = view.max_hold_sessions
  const anchor = (px: number) => px < 70 ? 'start' : px > W - 70 ? 'end' : 'middle'
  const edge = (px: number) => anchor(px) === 'start' ? Math.max(0, px - 4) : anchor(px) === 'end' ? Math.min(W, px + 4) : px
  return (
    <div ref={box} className="min-w-0">
      <svg width={W} height={H} viewBox={`0 0 ${W} ${H}`} className="block" role="img" aria-label={`停損 ${money(view.stop_price)}、成本 ${money(cost)}、現價 ${money(current)}`}>
        <line x1={pad} x2={W - pad} y1={LINE_Y} y2={LINE_Y} className="stroke-border" strokeWidth={1.5} />
        <rect x={pad} y={LINE_Y - 4} width={Math.max(0, xs - pad)} height={8} className="fill-down" opacity={0.22} />
        <line x1={xs} x2={xs} y1={LINE_Y - 8} y2={LINE_Y + 8} className="stroke-down" strokeWidth={2} />
        <text x={edge(xs)} y={H - 2} className="fill-down sv-num" fontSize={FONT} textAnchor={anchor(xs)}>▼ 停損 {money(view.stop_price)}（{pct(view.stop_pct)}）</text>
        <line x1={xc} x2={xc} y1={LINE_Y - 6} y2={LINE_Y + 6} className="stroke-muted-foreground" strokeWidth={1.5} />
        <text x={edge(xc)} y={H - 2} className="fill-muted-foreground sv-num" fontSize={FONT} textAnchor={anchor(xc)}>成本 {money(cost)}</text>
        <circle cx={xp} cy={LINE_Y} r={4.5} className="fill-foreground" />
        <text x={edge(xp)} y={FONT} className="fill-foreground sv-num" fontSize={FONT} textAnchor={anchor(xp)}>現價 {money(current)}</text>
      </svg>
      <div className="mt-1 flex flex-wrap items-center gap-x-4 gap-y-1 text-xs">
        <span className="text-muted-foreground">距停損 <b className="sv-num font-medium text-foreground">{pct(toStop)}</b></span>
        <span className="flex items-center gap-1.5 text-muted-foreground">
          持有
          <span className="relative inline-block h-1.5 w-20 overflow-hidden rounded-sm bg-white/15" aria-hidden>
            {held != null && <i className="absolute inset-y-0 left-0 bg-foreground/80" style={{ width: `${Math.min(1, held / max) * 100}%` }} />}
          </span>
          <b className="sv-num font-medium text-foreground">{held ?? '?'} / {max}</b> 交易日
        </span>
        {view.mode === 'r33_decay' && (
          <span className="text-muted-foreground">Ê 衰退檢查 <b className="sv-num font-medium text-foreground">{view.decay_checked_signal_date ?? '尚未檢查'}</b></span>
        )}
      </div>
      {view.pendingText && <div className="mt-1 text-xs text-warn">{view.pendingText}</div>}
    </div>
  )
}
