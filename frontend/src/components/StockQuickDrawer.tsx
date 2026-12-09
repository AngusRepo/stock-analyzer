import { lazy, Suspense, useEffect, useRef, type ComponentType } from 'react'
import { useQuery } from '@tanstack/react-query'
import { X } from 'lucide-react'
import { stocksApi } from '@/lib/api'
import { StatusBadge } from '@/components/ui/status'
import { DataState } from '@/components/ui/data-state'
import { priceToneClass, type StatusTone } from '@/lib/colorTokens'

const DefaultCandlestickChart = lazy(() => import('@/components/CandlestickChart'))

export interface StockQuickDrawerContext {
  symbol: string
  name?: string | null
  subtitle?: string | null
  badges?: Array<{ label: string; tone?: StatusTone }>
  metrics?: Array<{ label: string; value: string; numericTone?: number | null }>
  note?: string | null
}

interface StockQuickDrawerProps {
  context: StockQuickDrawerContext | null
  onClose: () => void
  enabled?: boolean
  ChartComponent?: ComponentType<{ stockId: number }>
}

/**
 * 跨頁個股側滑快覽抽屜（/bot 與 /pipeline 共用；取代已下線的 /stock/:id 與 /report/:symbol）。
 * 不影響首頁 / 原地展開，也不影響 SimRoom 盤中表下明細卡。
 */
export function StockQuickDrawer({
  context,
  onClose,
  enabled = true,
  ChartComponent = DefaultCandlestickChart,
}: StockQuickDrawerProps) {
  const symbol = context?.symbol ?? null
  const isOpen = Boolean(context)
  const drawerRef = useRef<HTMLElement | null>(null)
  const closeBtnRef = useRef<HTMLButtonElement | null>(null)
  const bodyRef = useRef<HTMLDivElement | null>(null)
  const onCloseRef = useRef(onClose)
  onCloseRef.current = onClose
  const { data: searchResult, isLoading, isError, refetch } = useQuery({
    queryKey: ['stock-search-exact', symbol],
    queryFn: () => stocksApi.search(symbol!, 10),
    enabled: Boolean(symbol) && enabled,
    staleTime: 60_000,
  })
  const normalizedSymbol = symbol?.trim().toUpperCase() ?? null
  const matchedStock = Array.isArray(searchResult)
    ? searchResult.find((row: any) => String(row?.symbol ?? '').trim().toUpperCase() === normalizedSymbol) ?? null
    : null
  const stockId = matchedStock?.id ?? null
  const resolvedName = context?.name || matchedStock?.name || ''

  useEffect(() => {
    if (!isOpen) return
    const prevActive = document.activeElement instanceof HTMLElement ? document.activeElement : null
    const prevOverflow = document.body.style.overflow
    document.body.style.overflow = 'hidden'
    closeBtnRef.current?.focus()
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        onCloseRef.current()
        return
      }
      if (event.key === 'Tab' && drawerRef.current) {
        const focusables = drawerRef.current.querySelectorAll<HTMLElement>(
          'a[href], button:not([disabled]), textarea:not([disabled]), input:not([disabled]), select:not([disabled]), [tabindex]:not([tabindex="-1"])',
        )
        if (focusables.length === 0) return
        const first = focusables[0]
        const last = focusables[focusables.length - 1]
        if (event.shiftKey && document.activeElement === first) {
          event.preventDefault()
          last.focus()
        } else if (!event.shiftKey && document.activeElement === last) {
          event.preventDefault()
          first.focus()
        }
      }
    }
    window.addEventListener('keydown', onKeyDown)
    return () => {
      window.removeEventListener('keydown', onKeyDown)
      document.body.style.overflow = prevOverflow
      prevActive?.focus?.()
    }
  }, [isOpen])

  useEffect(() => {
    if (bodyRef.current) bodyRef.current.scrollTop = 0
  }, [symbol])

  if (!context) return null

  return (
    <div className="fixed inset-0 z-[60] flex justify-end" role="dialog" aria-modal="true" aria-label={`${context.symbol} 個股快覽抽屜`}>
      <div
        className="fixed inset-0 bg-black/60 backdrop-blur-[1px]"
        onClick={onClose}
        aria-hidden="true"
      />
      <aside ref={drawerRef} className="relative z-10 flex h-full w-full max-w-2xl flex-col border-l border-border bg-card shadow-2xl">
        <header className="flex items-start justify-between gap-3 border-b border-border px-4 py-3">
          <div className="min-w-0">
            <div className="flex flex-wrap items-center gap-2">
              <h2 className="sv-num text-base font-semibold text-foreground">
                {context.symbol} {resolvedName}
              </h2>
              {context.badges?.map((badge, idx) => (
                <StatusBadge key={`${badge.label}-${idx}`} tone={badge.tone ?? 'na'}>
                  {badge.label}
                </StatusBadge>
              ))}
            </div>
            {context.subtitle && (
              <p className="mt-0.5 text-xs text-muted-foreground">{context.subtitle}</p>
            )}
          </div>
          <button
            ref={closeBtnRef}
            type="button"
            onClick={onClose}
            aria-label="關閉快覽抽屜"
            className="rounded border border-border p-1.5 text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
          >
            <X className="h-4 w-4" />
          </button>
        </header>

        <div ref={bodyRef} className="flex-1 space-y-3 overflow-y-auto p-4 text-sm">
          {context.metrics && context.metrics.length > 0 && (
            <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
              {context.metrics.map((m) => (
                <div key={m.label} className="rounded-md border border-border bg-muted/30 px-3 py-2">
                  <div className="text-xs text-muted-foreground">{m.label}</div>
                  <div className={`mt-0.5 sv-num text-sm font-semibold ${m.numericTone != null ? priceToneClass(m.numericTone) : 'text-foreground'}`}>
                    {m.value}
                  </div>
                </div>
              ))}
            </div>
          )}

          <div className="rounded-lg border border-border bg-background/60 p-3">
            <div className="mb-2 flex items-center justify-between text-xs text-muted-foreground">
              <span className="font-medium text-foreground">K 線快覽</span>
              <span className="sv-num">{context.symbol}</span>
            </div>
            {isLoading ? (
              <DataState kind="loading" title="載入標的資訊與 K 線中" minHeight={260} />
            ) : isError ? (
              <DataState kind="error" title="找不到該標的 K 線資料" onRetry={() => { void refetch() }} minHeight={260} />
            ) : stockId != null ? (
              <Suspense fallback={<DataState kind="loading" title="K 線圖表載入中" minHeight={260} />}>
                <ChartComponent key={stockId} stockId={stockId} />
              </Suspense>
            ) : (
              <DataState kind="empty" title="查無對應股票代號" minHeight={200} />
            )}
          </div>

          {context.note && (
            <div className="rounded-md border border-border bg-muted/20 px-3 py-2.5 text-xs leading-5 text-muted-foreground">
              {context.note}
            </div>
          )}
        </div>
      </aside>
    </div>
  )
}
