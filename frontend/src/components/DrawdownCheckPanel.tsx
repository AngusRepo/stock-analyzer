import { useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { paperApi } from '@/lib/api'
import { DataState } from '@/components/ui/data-state'
import { StatusIcon, StatusText } from '@/components/ui/status'
import { formatDateShort, formatNumber } from '@/lib/format'
import { priceArrow, priceToneClass } from '@/lib/colorTokens'
import {
  ddText, drawdownGeometry, drawdownVerdict, ownTradeHeadline, ownTradeView, peakNote, referenceLines,
} from '@/lib/drawdownCheckView'

// SVG 直接用容器像素寬（不縮放），字和旁邊文字一樣是 text-xs（0.75rem）。
const H = 200
const PAD = { left: 50, right: 14, top: 12, bottom: 24 }
const LABEL_GAP = 16

/** 帳戶回撤（NAV 對歷史高點）＋回測 MDD／模擬 95% 兩條參考線＋自家交易 Ê vs 實際。 */
export function DrawdownCheckPanel() {
  const { data, isLoading, isError, refetch } = useQuery({
    queryKey: ['paper', 'drawdown-check'],
    queryFn: paperApi.drawdownCheck,
    staleTime: 5 * 60_000,
  })
  if (isLoading) return <DataState kind="loading" title="回撤資料載入中" minHeight={240} />
  if (isError || !data) return <DataState kind="error" title="回撤資料讀取失敗" hint="NAV 快照或回測卡讀不到" onRetry={() => { void refetch() }} />
  return <DrawdownBody data={data} />
}

function DrawdownBody({ data }: { data: NonNullable<Awaited<ReturnType<typeof paperApi.drawdownCheck>>> }) {
  const dd = data.drawdown
  const { lines, missing } = useMemo(() => referenceLines(data.references), [data.references])
  const verdict = drawdownVerdict(dd.current, data.references)
  const note = peakNote(dd)
  return (
    <div className="divide-y divide-border">
      <div className="space-y-2 px-4 py-2.5">
        <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <span className="sv-num text-lg font-semibold text-down">{ddText(dd.current)}</span>
          <StatusText tone={verdict.tone} className="text-sm">{verdict.text}</StatusText>
        </div>
        {dd.series.length > 0
          ? <DrawdownChart series={dd.series} lines={lines} />
          : <DataState kind="empty" title="還沒有 NAV 快照" />}
        <ul className="flex flex-wrap gap-x-4 gap-y-0.5 text-xs text-muted-foreground">
          {lines.map((l) => (
            <li key={l.key} className="flex flex-wrap items-center gap-x-2">
              <svg width="22" height="8" aria-hidden className="shrink-0"><line x1="0" x2="22" y1="4" y2="4" className="stroke-muted-foreground" strokeWidth={1.5} strokeDasharray={l.key === 'mc_p95' ? '6 3' : '2 3'} /></svg>
              <span className="text-foreground/90">{l.label}</span>
              <span>{l.sample}</span>
            </li>
          ))}
          {missing.map((m) => (
            <li key={m} className="flex items-center gap-1.5"><StatusIcon tone="na" size={10} />沒畫：{m}</li>
          ))}
          {note && <li>{note}</li>}
        </ul>
      </div>
      <OwnTrades own={data.own_trades} />
    </div>
  )
}

function DrawdownChart({ series, lines }: { series: Array<{ date: string; nav: number; drawdown: number }>; lines: ReturnType<typeof referenceLines>['lines'] }) {
  const box = useRef<HTMLDivElement>(null)
  const [W, setW] = useState(640)
  const [hover, setHover] = useState<number | null>(null)
  useLayoutEffect(() => {
    const el = box.current
    if (!el) return
    const sync = () => setW(Math.max(240, Math.round(el.clientWidth)))
    sync()
    const ro = new ResizeObserver(sync)
    ro.observe(el)
    return () => ro.disconnect()
  }, [])
  const g = useMemo(() => drawdownGeometry(series, lines, W, H, PAD), [series, lines, W])
  // 兩條線太近時第二條的字往下讓開。
  const labelY: number[] = []
  g.refs.forEach((r, i) => {
    let y = r.y - 4 < g.plot.top + 10 ? r.y + 13 : r.y - 4
    if (i > 0 && Math.abs(y - labelY[i - 1]) < LABEL_GAP) y = labelY[i - 1] + LABEL_GAP
    labelY.push(y)
  })
  const idx = hover ?? series.length - 1
  const point = series[idx]
  const onMove = (clientX: number) => {
    const rect = box.current?.getBoundingClientRect()
    if (!rect || series.length < 2) return
    const t = (clientX - rect.left - g.plot.left) / (g.plot.right - g.plot.left)
    setHover(Math.max(0, Math.min(series.length - 1, Math.round(t * (series.length - 1)))))
  }
  return (
    <div ref={box} className="min-w-0">
      {/* 讀數列：預設最新一天，滑過圖換成那一天（數字不只在 tooltip）。 */}
      <div className="sv-num mb-1 flex flex-wrap gap-x-3 text-xs text-muted-foreground">
        <span>{formatDateShort(point.date)}{hover == null ? '（最新）' : ''}</span>
        <span>NAV ${formatNumber(Math.round(point.nav), 0)}</span>
        <span>回撤 <span className="text-down">{ddText(point.drawdown)}</span></span>
      </div>
      <svg width={W} height={H} viewBox={`0 0 ${W} ${H}`} className="block touch-pan-y" role="img"
        aria-label={`帳戶回撤，目前 ${ddText(g.last?.value)}`}
        onPointerMove={(e) => onMove(e.clientX)} onPointerLeave={() => setHover(null)}>
        {g.yTicks.map((t) => (
          <g key={t.value}>
            <line x1={g.plot.left} x2={g.plot.right} y1={t.y} y2={t.y} className="stroke-border" strokeWidth={1} />
            <text x={g.plot.left - 6} y={t.y + 4} textAnchor="end" className="fill-muted-foreground sv-num text-xs">{t.value === 0 ? '0%' : ddText(t.value, 0)}</text>
          </g>
        ))}
        <path d={g.area} className="fill-down" opacity={0.16} />
        <path d={g.line} className="stroke-down" fill="none" strokeWidth={2} strokeLinejoin="round" />
        {g.refs.map((r, i) => (
          <g key={r.key}>
            <line x1={g.plot.left} x2={g.plot.right} y1={r.y} y2={r.y} className="stroke-muted-foreground" strokeWidth={1.5} strokeDasharray={r.key === 'mc_p95' ? '6 3' : '2 3'} />
            <text x={g.plot.right} y={labelY[i]} textAnchor="end" className="fill-muted-foreground sv-num text-xs" paintOrder="stroke" stroke="var(--card)" strokeWidth={4}>
              {r.key === 'backtest_mdd' ? '回測最大' : '模擬 95%'} {ddText(r.value)}
            </text>
          </g>
        ))}
        <text x={g.plot.left} y={H - 6} className="fill-muted-foreground sv-num text-xs">{formatDateShort(series[0].date)}</text>
        <text x={g.plot.right} y={H - 6} textAnchor="end" className="fill-muted-foreground sv-num text-xs">{formatDateShort(series[series.length - 1].date)}</text>
        {hover != null && <line x1={g.x(idx)} x2={g.x(idx)} y1={g.plot.top} y2={g.plot.bottom} className="stroke-muted-foreground" strokeWidth={1} />}
        {g.last && <circle cx={g.last.x} cy={g.last.y} r={4} className="fill-down stroke-card" strokeWidth={2} />}
        {hover != null && <circle cx={g.x(idx)} cy={g.y(point.drawdown)} r={4} className="fill-down stroke-card" strokeWidth={2} />}
      </svg>
    </div>
  )
}

function OwnTrades({ own }: { own: Parameters<typeof ownTradeHeadline>[0] }) {
  const headline = ownTradeHeadline(own)
  const rows = 'status' in own ? [] : own.rows.map(ownTradeView)
  const tone = 'status' in own ? 'fail' : 'na'
  return (
    <div className="px-4 py-2.5">
      <div className="mb-1.5 flex flex-wrap items-baseline gap-x-2">
        <span className="text-[0.8125rem] font-medium text-foreground">自家交易：預測 vs 實際</span>
        <span className="text-xs text-muted-foreground">5 日後，相對同日池平均</span>
      </div>
      <StatusText tone={tone} className="text-xs">{headline}</StatusText>
      {rows.length > 0 && (
        <div className="mt-1.5 text-xs">
          <div className="hidden grid-cols-[4rem_5.5rem_4.5rem_5rem_5rem_minmax(0,1fr)] gap-x-3 border-b border-border pb-1 text-muted-foreground md:grid">
            <span>代號</span><span>進場</span><span>狀態</span><span className="text-right">預測 Ê</span><span className="text-right">實際</span><span>說明</span>
          </div>
          <ul className="divide-y divide-border/60">
            {rows.map((r) => (
              <li key={`${r.symbol}-${r.entry}`} className="sv-num grid grid-cols-[auto_1fr] gap-x-3 gap-y-0.5 py-1 md:grid-cols-[4rem_5.5rem_4.5rem_5rem_5rem_minmax(0,1fr)] md:items-baseline">
                <span className="font-medium text-foreground">{r.symbol}</span>
                <span className="text-muted-foreground md:text-foreground/90">{r.entry} 進場 <span className="md:hidden">· {r.held}</span></span>
                <span className="hidden text-muted-foreground md:inline">{r.held}</span>
                <span className="md:text-right"><span className="text-muted-foreground md:hidden">預測 Ê </span><span className={priceToneClass(r.predictedValue)}>{priceArrow(r.predictedValue)}{r.predicted}</span></span>
                <span className="md:text-right"><span className="text-muted-foreground md:hidden">實際 </span><span className={priceToneClass(r.actualValue)}>{priceArrow(r.actualValue)}{r.actual}</span></span>
                <span className="col-span-2 text-muted-foreground md:col-span-1">{r.actualNote}</span>
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  )
}
