import { useQuery } from '@tanstack/react-query'
import { Link } from 'wouter'
import { systemApi } from '@/lib/api'
import { formatDate, formatNumber } from '@/lib/format'
import { marketRiskLevelStyle } from '@/lib/marketRiskLevel'

const STATUS_DOT: Record<'ok' | 'warn' | 'fail', string> = {
  ok: 'bg-ok',
  warn: 'bg-warn',
  fail: 'bg-fail',
}

/**
 * 全域 28px 系統健康狀態列（僅登入後顯示，絕不對未登入訪客渲染或請求）。
 * 複用 GET /api/system/status（['obs', 'system'] 快取，Worker KV 快取 2 分鐘，不額外高頻輪詢）。
 */
export function GlobalStatusBar({ isAuthenticated, isAdmin }: { isAuthenticated: boolean; isAdmin: boolean }) {
  const { data, isError, isLoading } = useQuery({
    queryKey: ['obs', 'system'],
    queryFn: systemApi.status,
    enabled: isAuthenticated,
    staleTime: 2 * 60_000,
    refetchInterval: false,
    refetchOnWindowFocus: false,
    retry: 1,
  })

  if (!isAuthenticated) return null

  const overall = String(data?.overall ?? '')
  const healthTone: 'ok' | 'warn' | 'fail' = isError
    ? 'fail'
    : overall === 'ok'
      ? 'ok'
      : overall === 'warning' || overall === 'stale'
        ? 'warn'
        : 'ok'
  const healthText = isError
    ? 'Worker / D1 狀態讀取異常'
    : isLoading && !data
      ? '檢查系統連線…'
      : overall === 'ok'
        ? 'Worker / D1 連線正常'
        : overall === 'warning' || overall === 'stale'
          ? '部分資料待更新'
          : 'Worker / D1 已連線'

  const latestDate = data?.data?.prices?.lastDate ?? data?.data?.marketRisk?.lastDate ?? null
  const riskInfo = data?.data?.marketRisk
  const riskStyle = marketRiskLevelStyle(riskInfo?.riskLevel)
  const riskScore = typeof riskInfo?.riskScore === 'number' && Number.isFinite(riskInfo.riskScore)
    ? Math.round(riskInfo.riskScore)
    : null
  const activeStocks = typeof data?.meta?.activeStocks === 'number' && Number.isFinite(data.meta.activeStocks)
    ? data.meta.activeStocks
    : null
  const dbSizeMb = typeof data?.meta?.dbSizeBytes === 'number' && Number.isFinite(data.meta.dbSizeBytes)
    ? (data.meta.dbSizeBytes / (1024 * 1024)).toFixed(1)
    : null

  return (
    <div
      data-global-status-bar
      role="region"
      aria-label="全域系統健康狀態列"
      className="flex min-h-[28px] flex-wrap items-center justify-between gap-x-4 gap-y-1 border-b border-[var(--border-subtle)] bg-[#0d1017] px-4 py-1 text-xs text-[var(--text-2)] md:px-8 2xl:px-10"
    >
      <div className="flex flex-wrap items-center gap-x-2.5 gap-y-0.5">
        <span className="inline-flex items-center gap-1.5 whitespace-nowrap">
          <span className={`inline-block h-2 w-2 rounded-full ${STATUS_DOT[healthTone]}`} aria-hidden="true" />
          <span>{healthText}</span>
        </span>
        <span className="text-[var(--text-3)]" aria-hidden="true">·</span>
        <span className="sv-num whitespace-nowrap">
          資料日 {latestDate ? formatDate(latestDate) : '—'}
        </span>
        <span className="text-[var(--text-3)]" aria-hidden="true">·</span>
        <span className="inline-flex items-center gap-1 whitespace-nowrap">
          <span>風險閘門</span>
          <strong className={`sv-num font-semibold ${riskStyle.color}`}>
            {riskScore != null ? `${riskStyle.label} ${riskScore}` : riskStyle.label}
          </strong>
        </span>
        {activeStocks != null && (
          <>
            <span className="hidden text-[var(--text-3)] sm:inline" aria-hidden="true">·</span>
            <span className="hidden sv-num whitespace-nowrap sm:inline">
              追蹤 {formatNumber(activeStocks)} 檔
            </span>
          </>
        )}
        {dbSizeMb != null && (
          <>
            <span className="hidden text-[var(--text-3)] md:inline" aria-hidden="true">·</span>
            <span className="hidden sv-num whitespace-nowrap md:inline">
              D1 {dbSizeMb} MB
            </span>
          </>
        )}
      </div>

      {isAdmin && (
        <div className="flex items-center">
          <Link
            href="/obs"
            className={`inline-flex items-center gap-1.5 whitespace-nowrap font-semibold transition-colors hover:underline ${
              healthTone === 'fail' ? 'text-fail' : healthTone === 'warn' ? 'text-warn' : 'text-ok'
            }`}
          >
            <span
              className={`inline-block h-1.5 w-1.5 rotate-45 ${STATUS_DOT[healthTone]}`}
              aria-hidden="true"
            />
            <span>OBS 維運總覽 ↗</span>
          </Link>
        </div>
      )}
    </div>
  )
}
