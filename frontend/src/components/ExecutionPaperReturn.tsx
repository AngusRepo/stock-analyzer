import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'

export type ExecutionSubmissionState = {
  status: string
  reason?: string | null
  durable_pause?: boolean
  receipt?: { sha256?: string; action?: string } | null
}

export const EXECUTION_SUBMISSION_STATE_QUERY_KEY = ['execution', 'submission-state'] as const
export const STOP_CONFIRMED_NOTICE = '已停止新 Live 買單與賣單；已送出的委託持續對帳。'
export const STOP_UNCONFIRMED_NOTICE = '停止尚未確認，請重新讀取狀態。'

export function nextNoticeAfterStateReload(prev: string): string {
  return prev === STOP_CONFIRMED_NOTICE ? '' : prev
}
// F1: poll every 20s (within 15-30s) and refetch on window focus so stale "已停止" never hides an active resume.
export const EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS = {
  queryKey: EXECUTION_SUBMISSION_STATE_QUERY_KEY,
  retry: false as const,
  refetchInterval: 20_000,
  refetchOnWindowFocus: true as const,
}

export function formatLastFetchedTw(updatedAtMs: number): string {
  if (!Number.isFinite(updatedAtMs) || updatedAtMs <= 0) return '尚未讀取'
  const formatted = new Intl.DateTimeFormat('zh-TW', {
    timeZone: 'Asia/Taipei',
    hour12: false,
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  }).format(new Date(updatedAtMs))
  return `${formatted} TW`
}

export interface ExecutionPaperReturnBodyProps {
  data: ExecutionSubmissionState | undefined
  isError: boolean
  dataUpdatedAt: number
  isSubmitting: boolean
  notice: string
  onStop: () => void
  onRefresh: () => void
}

export function ExecutionPaperReturnBody({
  data,
  isError,
  dataUpdatedAt,
  isSubmitting,
  notice,
  onStop,
  onRefresh,
}: ExecutionPaperReturnBodyProps) {
  // F1: Never show "已停止" when reading status failed, even if cache retains stale data.
  // Only a durable pause row from a non-error read counts as stopped.
  const confirmed = !isError
    && data?.status === 'live_submission_paused'
    && data.durable_pause === true
    && data.receipt?.action === 'pause'
    && !!data.receipt.sha256
  const lapsed = !isError
    && data?.status === 'live_submission_paused'
    && !confirmed
    && data.receipt?.action === 'resume'
  const statusLabel = isError
    ? '讀取失敗（狀態待確認）'
    : confirmed
      ? '已停止'
      : lapsed
        ? '暫時關閉（核准失效，尚未寫入停止紀錄）'
        : data?.status === 'live_submission_open'
          ? '實盤送單中'
          : '狀態待確認'

  // Never display the stop-confirmed success banner when current state is no longer a confirmed durable pause
  // (for example after fresh state reports "實盤送單中" or read failure).
  const visibleNotice = notice === STOP_CONFIRMED_NOTICE && !confirmed ? '' : notice

  return (
    <div className="mt-3 rounded-lg border border-amber-400/30 p-3 text-sm">
      <p data-testid="execution-submission-status">Live 委託控制：{statusLabel}</p>
      <p data-testid="execution-last-fetched" className="mt-1 text-xs text-muted-foreground">
        最後讀取：{formatLastFetchedTw(dataUpdatedAt)}
      </p>
      <p className="mt-1 text-xs text-muted-foreground">退回 Paper 會保留既有 Live 掛單與持倉，持續對帳，由人工管理。</p>
      <div className="mt-2 flex flex-wrap gap-3">
        {/* F1: Stop button is ALWAYS clickable (disabled ONLY while submitting). */}
        <button
          type="button"
          data-testid="execution-stop-button"
          disabled={isSubmitting}
          onClick={onStop}
          className="rounded border border-amber-400/60 px-3 py-1.5 text-amber-200 disabled:opacity-50"
        >
          {isSubmitting ? '正在停止…' : '停止 Live 新委託，退回 Paper'}
        </button>
        <button
          type="button"
          data-testid="execution-refresh-button"
          onClick={onRefresh}
          className="text-xs underline"
        >
          重新讀取狀態
        </button>
      </div>
      {visibleNotice && <p role="status" className="mt-2 text-xs">{visibleNotice}</p>}
    </div>
  )
}

export function ExecutionPaperReturn() {
  const cache = useQueryClient()
  const [notice, setNotice] = useState('')
  const state = useQuery({
    ...EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS,
    queryFn: async () => {
      const { apiGet } = await import('@/lib/apiClient')
      const fresh = await apiGet<ExecutionSubmissionState>('/admin/execution/submission-state')
      // Clear only a prior stop-confirmed banner on state reload; keep stop-failure notice across 20s polls.
      setNotice(nextNoticeAfterStateReload)
      return fresh
    },
  })
  const stop = useMutation({
    mutationFn: async () => {
      const { apiPost } = await import('@/lib/apiClient')
      return apiPost<ExecutionSubmissionState>('/admin/execution/return-to-paper', { request_id: crypto.randomUUID() })
    },
    retry: false,
    onSuccess: (result) => {
      if (result.status === 'live_submission_paused' && result.receipt?.action === 'pause' && result.receipt.sha256) {
        cache.setQueryData(EXECUTION_SUBMISSION_STATE_QUERY_KEY, { ...result, durable_pause: true })
        setNotice(STOP_CONFIRMED_NOTICE)
      } else setNotice(STOP_UNCONFIRMED_NOTICE)
    },
    onError: () => setNotice(STOP_UNCONFIRMED_NOTICE),
  })

  return (
    <ExecutionPaperReturnBody
      data={state.data}
      isError={state.isError}
      dataUpdatedAt={state.dataUpdatedAt}
      isSubmitting={stop.isPending}
      notice={notice}
      onStop={() => stop.mutate()}
      onRefresh={() => { void state.refetch() }}
    />
  )
}
