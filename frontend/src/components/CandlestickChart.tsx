/**
 * CandlestickChart — K 線圖（OHLC + 均線 + 成交量）
 * 使用 lightweight-charts（全站單一圖表引擎，取代 recharts）
 */
import { useEffect, useMemo, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import {
  CandlestickSeries,
  ColorType,
  CrosshairMode,
  HistogramSeries,
  LineSeries,
  createChart,
  type IChartApi,
  type Time,
} from 'lightweight-charts'
import { stocksApi } from '@/lib/api'
import { Skeleton } from '@/components/ui/skeleton'
import { DataState } from '@/components/ui/data-state'
import { Button } from '@/components/ui/button'
import { TW_COLORS } from '@/lib/colorTokens'
import { formatNumber, formatPrice } from '@/lib/format'

const RANGES = [
  { label: '1M', days: 30 },
  { label: '3M', days: 90 },
  { label: '6M', days: 180 },
  { label: '1Y', days: 365 },
]

// MA 計算（從 close 陣列算）
const MA_CONFIGS = [
  { period: 5, color: '#f59e0b', label: 'MA5' },
  { period: 10, color: '#ec4899', label: 'MA10' },
  { period: 20, color: '#3b82f6', label: 'MA20' },
  { period: 60, color: '#8b5cf6', label: 'MA60' },
  { period: 120, color: '#14b8a6', label: 'MA120' },
  { period: 240, color: '#f97316', label: 'MA240' },
] as const

type NormalizedBar = {
  time: Time
  dateStr: string
  open: number
  high: number
  low: number
  close: number
  volume: number
}

function toIsoDate(raw: unknown): string | null {
  const text = String(raw ?? '').trim()
  if (/^\d{4}-\d{2}-\d{2}/.test(text)) return text.slice(0, 10)
  const parsed = new Date(text)
  if (!Number.isFinite(parsed.getTime())) return null
  return parsed.toISOString().slice(0, 10)
}

function calcMA(closes: number[], period: number): (number | null)[] {
  return closes.map((_, i) => {
    if (i < period - 1) return null
    let sum = 0
    for (let j = i - period + 1; j <= i; j += 1) sum += closes[j]
    return Math.round((sum / period) * 100) / 100
  })
}

export default function CandlestickChart({ stockId }: { stockId: number }) {
  const [days, setDays] = useState(90)
  const [hoveredBar, setHoveredBar] = useState<NormalizedBar | null>(null)
  const containerRef = useRef<HTMLDivElement | null>(null)
  const chartRef = useRef<IChartApi | null>(null)

  const { data: prices = [], isLoading, isError, refetch } = useQuery({
    queryKey: ['stocks', stockId, 'prices', days],
    queryFn: () => stocksApi.prices(stockId, days + 240), // +240 for MA240 計算
    enabled: !!stockId,
  })

  const prepared = useMemo(() => {
    const byDate = new Map<string, NormalizedBar>()
    for (const raw of prices as any[]) {
      const dateStr = toIsoDate(raw?.date)
      const open = Number(raw?.open)
      const high = Number(raw?.high)
      const low = Number(raw?.low)
      const close = Number(raw?.close)
      const volume = Number(raw?.volume ?? 0)
      if (!dateStr || ![open, high, low, close].every(Number.isFinite)) continue
      byDate.set(dateStr, {
        time: dateStr as Time,
        dateStr,
        open,
        high,
        low,
        close,
        volume: Number.isFinite(volume) ? volume : 0,
      })
    }
    const allBars = [...byDate.values()].sort((a, b) => a.dateStr.localeCompare(b.dateStr))
    const allCloses = allBars.map((bar) => bar.close)
    const displayStart = Math.max(0, allBars.length - days)
    const displayBars = allBars.slice(displayStart)
    const barByTime = new Map(displayBars.map((bar) => [bar.dateStr, bar]))

    const maSeries = MA_CONFIGS.filter((ma) => ma.period <= days).map((ma) => {
      const fullValues = calcMA(allCloses, ma.period)
      const points: Array<{ time: Time; value: number }> = []
      for (let idx = 0; idx < displayBars.length; idx += 1) {
        const val = fullValues[displayStart + idx]
        if (val != null && Number.isFinite(val)) {
          points.push({ time: displayBars[idx].time, value: val })
        }
      }
      return { ...ma, points }
    })

    return { displayBars, barByTime, maSeries }
  }, [prices, days])

  useEffect(() => {
    setHoveredBar(null)
  }, [stockId, days])

  useEffect(() => {
    const container = containerRef.current
    if (!container || prepared.displayBars.length === 0) return

    const chart = createChart(container, {
      width: container.clientWidth || 640,
      height: 360,
      layout: {
        background: { type: ColorType.Solid, color: '#090a0d' },
        textColor: '#a9b2c3',
        fontFamily: 'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace',
      },
      grid: {
        vertLines: { color: 'rgba(255, 255, 255, 0.05)' },
        horzLines: { color: 'rgba(255, 255, 255, 0.06)' },
      },
      crosshair: {
        mode: CrosshairMode.Normal,
        vertLine: { color: 'rgba(59, 130, 246, 0.45)' },
        horzLine: { color: 'rgba(59, 130, 246, 0.45)' },
      },
      rightPriceScale: {
        borderColor: 'rgba(255, 255, 255, 0.08)',
        scaleMargins: { top: 0.08, bottom: 0.24 },
      },
      timeScale: {
        borderColor: 'rgba(255, 255, 255, 0.08)',
        timeVisible: false,
        secondsVisible: false,
      },
    })
    chartRef.current = chart

    const candleSeries = chart.addSeries(CandlestickSeries, {
      upColor: TW_COLORS.up,
      downColor: TW_COLORS.down,
      borderUpColor: TW_COLORS.up,
      borderDownColor: TW_COLORS.down,
      wickUpColor: TW_COLORS.up,
      wickDownColor: TW_COLORS.down,
    })
    candleSeries.setData(
      prepared.displayBars.map(({ time, open, high, low, close }) => ({ time, open, high, low, close })),
    )

    for (const ma of prepared.maSeries) {
      if (!ma.points.length) continue
      const line = chart.addSeries(LineSeries, {
        color: ma.color,
        lineWidth: 1,
        priceLineVisible: false,
        lastValueVisible: false,
        crosshairMarkerVisible: false,
      })
      line.setData(ma.points)
    }

    const volumeSeries = chart.addSeries(HistogramSeries, {
      priceFormat: { type: 'volume' },
      priceScaleId: 'volume',
      priceLineVisible: false,
      lastValueVisible: false,
    })
    chart.priceScale('volume').applyOptions({
      scaleMargins: { top: 0.8, bottom: 0 },
    })
    volumeSeries.setData(
      prepared.displayBars.map((bar) => ({
        time: bar.time,
        value: bar.volume,
        color: `${bar.close >= bar.open ? TW_COLORS.up : TW_COLORS.down}66`,
      })),
    )

    chart.timeScale().fitContent()

    chart.subscribeCrosshairMove((param) => {
      if (!param.time || typeof param.time !== 'string') {
        setHoveredBar(null)
        return
      }
      setHoveredBar(prepared.barByTime.get(param.time) ?? null)
    })

    const resizeObserver = new ResizeObserver((entries) => {
      const entry = entries[0]
      if (!entry) return
      chart.applyOptions({ width: Math.max(280, Math.floor(entry.contentRect.width)), height: 360 })
    })
    resizeObserver.observe(container)

    return () => {
      resizeObserver.disconnect()
      chart.remove()
      chartRef.current = null
    }
  }, [prepared])

  if (isLoading) return <Skeleton className="h-72 w-full" />
  if (isError) return <DataState kind="error" title="K 線資料讀取失敗" onRetry={() => { void refetch() }} minHeight={260} />
  if (!prepared.displayBars.length) return <p className="text-muted-foreground text-sm p-4">暫無資料</p>

  const activeBar = hoveredBar ?? prepared.displayBars[prepared.displayBars.length - 1]
  const barTone = activeBar.close >= activeBar.open ? 'text-up' : 'text-down'

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex gap-1">
          {RANGES.map((r) => (
            <Button
              key={r.label}
              size="sm"
              variant={days === r.days ? 'default' : 'ghost'}
              className="h-7 px-2.5 text-xs"
              onClick={() => setDays(r.days)}
            >
              {r.label}
            </Button>
          ))}
        </div>
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 sv-num text-xs text-muted-foreground">
          <span>{activeBar.dateStr}</span>
          <span>開 {formatPrice(activeBar.open)}</span>
          <span>高 {formatPrice(activeBar.high)}</span>
          <span>低 {formatPrice(activeBar.low)}</span>
          <span className={barTone}>收 {formatPrice(activeBar.close)}</span>
          <span>量 {formatNumber(Math.round(activeBar.volume))}</span>
        </div>
      </div>

      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
        {prepared.maSeries.map((ma) => (
          <span key={ma.label} className="inline-flex items-center gap-1 sv-num">
            <span className="inline-block h-2 w-2 rounded-full" style={{ backgroundColor: ma.color }} />
            {ma.label}
          </span>
        ))}
      </div>

      <div ref={containerRef} className="h-[360px] w-full overflow-hidden rounded-lg border border-border bg-[#090a0d]" />
    </div>
  )
}
