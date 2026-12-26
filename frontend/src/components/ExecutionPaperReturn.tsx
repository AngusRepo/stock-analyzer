import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useEffect, useRef, useState } from 'react'

export type TrialAuthorizationSummary = {
  start_date: string
  end_date: string
  max_single_order_twd: number
  max_cumulative_buy_twd: number
  max_concurrent_symbols: number
}

export type TrialBrokerReadinessUiState = {
  ok: boolean
  mode?: 'first_start' | 'resume_after_pause' | string | null
  reason?: string | null
  holdings_count?: number | null
  aligned?: boolean
  mismatch_count?: number
  open_order_mismatch_count?: number
}

export type TrialAuthorizationUiState = {
  trial_enabled: boolean
  valid: boolean
  missing_fields: string[]
  reason?: string | null
  confirmation_code?: string | null
  summary: TrialAuthorizationSummary | null
  broker_readiness?: TrialBrokerReadinessUiState | null
}

export type TrialConfirmationSnapshot = {
  confirmation_code: string
  summary: TrialAuthorizationSummary
}

export type ExecutionSubmissionState = {
  status: string
  reason?: string | null
  durable_pause?: boolean
  authorization_kind?: string | null
  trial_phase?: string | null
  receipt?: { sha256?: string; action?: string } | null
  resume_receipt?: { sha256?: string; action?: string } | null
  trial_authorization?: TrialAuthorizationUiState | null
}

export const EXECUTION_SUBMISSION_STATE_QUERY_KEY = ['execution', 'submission-state'] as const
export const STOP_CONFIRMED_NOTICE = '已停止新 Live 買單與賣單；已送出的委託持續對帳。'
export const STOP_UNCONFIRMED_NOTICE = '停止尚未確認，請重新讀取狀態。'
export const TRIAL_AUTH_CHANGED_NOTICE = '試單授權內容已變更，已自動關閉確認視窗；請重新檢視最新授權上限後再決定是否開始試單。'

export function nextNoticeAfterStateReload(prev: string): string {
  return prev === STOP_CONFIRMED_NOTICE ? '' : prev
}

export function hasTrialAuthorizationChanged(
  snapshot: TrialConfirmationSnapshot | null,
  fresh: ExecutionSubmissionState | undefined,
): boolean {
  if (!snapshot) return false
  const auth = fresh?.trial_authorization
  if (!auth?.valid || !auth.summary) return true
  if (auth.broker_readiness && auth.broker_readiness.ok === false) return true
  const freshCode = (auth.confirmation_code ?? '').trim()
  if (!freshCode || freshCode !== snapshot.confirmation_code) return true
  const cur = auth.summary
  const prev = snapshot.summary
  return (
    cur.start_date !== prev.start_date
    || cur.end_date !== prev.end_date
    || cur.max_single_order_twd !== prev.max_single_order_twd
    || cur.max_cumulative_buy_twd !== prev.max_cumulative_buy_twd
    || cur.max_concurrent_symbols !== prev.max_concurrent_symbols
  )
}

export function reconcileTrialConfirmationOnPoll(
  snapshot: TrialConfirmationSnapshot | null,
  fresh: ExecutionSubmissionState | undefined,
  isError: boolean,
): { snapshot: TrialConfirmationSnapshot | null; notice: string | null } {
  if (!snapshot) return { snapshot: null, notice: null }
  if (isError || fresh?.status === 'live_submission_open' || hasTrialAuthorizationChanged(snapshot, fresh)) {
    return { snapshot: null, notice: TRIAL_AUTH_CHANGED_NOTICE }
  }
  return { snapshot, notice: null }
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
  // Card #964 (W4 + SA #4): Start Trial flow (admin-only, two-step confirmation, never blocks stop button)
  confirmingTrial?: boolean
  confirmSnapshot?: TrialConfirmationSnapshot | null
  isStartingTrial?: boolean
  onRequestStartTrial?: () => void
  onCancelStartTrial?: () => void
  onConfirmStartTrial?: () => void
}

export function ExecutionPaperReturnBody({
  data,
  isError,
  dataUpdatedAt,
  isSubmitting,
  notice,
  onStop,
  onRefresh,
  confirmingTrial = false,
  confirmSnapshot = null,
  isStartingTrial = false,
  onRequestStartTrial,
  onCancelStartTrial,
  onConfirmStartTrial,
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
  const trialAuth = !isError ? data?.trial_authorization ?? null : null
  const brokerReadiness = trialAuth?.broker_readiness ?? null
  const brokerBlocked = brokerReadiness != null && brokerReadiness.ok === false
  const trialSummary = trialAuth?.valid && !brokerBlocked ? trialAuth.summary : null
  const confirmationCode = trialAuth?.valid && !brokerBlocked ? (trialAuth.confirmation_code ?? '').trim() : ''
  const isAlreadyOpen = !isError && data?.status === 'live_submission_open'
  const canStartTrial = !isError && Boolean(trialAuth?.valid && trialSummary && confirmationCode) && !brokerBlocked && !isAlreadyOpen && !isStartingTrial
  const brokerBlockedMessage = brokerBlocked
    ? (brokerReadiness.reason === 'first_trial_start_requires_zero_broker_holdings'
      ? `首次試單前券商既有持股必須為 0 檔（目前 ${brokerReadiness.holdings_count ?? '未知'} 檔）`
      : brokerReadiness.reason === 'broker_ledger_alignment_required_before_resume'
        ? '暫停後重開前須先完成券商與系統帳本對齊（目前持股或掛單不一致）'
        : '無法讀取券商既有持股狀態（請先確認 Execution Gateway 與券商連線）')
    : ''
  const missingFieldsText = !isError && trialAuth && (!trialAuth.valid || brokerBlocked)
    ? (trialAuth.missing_fields.length > 0
      ? trialAuth.missing_fields.join('、')
      : brokerBlockedMessage || trialAuth.reason || '尚未設定有效試單授權')
    : !isError && !trialAuth && !isAlreadyOpen
      ? '尚未讀取到試單授權狀態'
      : ''

  // SA #4: If a confirmation snapshot exists and fresh poll data drifted, NEVER silently swap numbers
  // inside an open modal — close the modal and surface the re-review warning notice instead!
  const snapshotDrifted = confirmSnapshot != null && hasTrialAuthorizationChanged(confirmSnapshot, data)
  const effectiveConfirming = (confirmingTrial || confirmSnapshot != null) && !snapshotDrifted && !isAlreadyOpen
  const displayedConfirmSummary = confirmSnapshot ? confirmSnapshot.summary : trialSummary
  const effectiveNotice = snapshotDrifted ? TRIAL_AUTH_CHANGED_NOTICE : visibleNotice

  return (
    <div className="mt-3 rounded-lg border border-amber-400/30 p-3 text-sm">
      <p data-testid="execution-submission-status">Live 委託控制：{statusLabel}</p>
      <p data-testid="execution-last-fetched" className="mt-1 text-xs text-muted-foreground">
        最後讀取：{formatLastFetchedTw(dataUpdatedAt)}
      </p>
      <p className="mt-1 text-xs text-muted-foreground">退回 Paper 會保留既有 Live 掛單與持倉，持續對帳，由人工管理。</p>
      <div className="mt-2 flex flex-wrap items-center gap-3">
        {/* F1 & W4: Stop button is ALWAYS clickable (disabled ONLY while stop is submitting). */}
        <button
          type="button"
          data-testid="execution-stop-button"
          disabled={isSubmitting}
          onClick={onStop}
          className="rounded border border-amber-400/60 px-3 py-1.5 text-amber-200 disabled:opacity-50"
        >
          {isSubmitting ? '正在停止…' : '停止 Live 新委託，退回 Paper'}
        </button>
        {/* W4: Start Trial entry — disabled unless a valid trial authorization is present; requires 2nd confirmation. */}
        <button
          type="button"
          data-testid="execution-start-trial-button"
          disabled={!canStartTrial}
          onClick={() => onRequestStartTrial?.()}
          className="rounded border border-ok/60 px-3 py-1.5 text-ok disabled:cursor-not-allowed disabled:opacity-40"
        >
          {isStartingTrial ? '正在開啟試單…' : '開始試單'}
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
      {missingFieldsText && (
        <p data-testid="execution-trial-missing-fields" className="mt-2 text-xs text-amber-300">
          無法開始試單（缺少或無效）：{missingFieldsText}
        </p>
      )}
      {effectiveConfirming && displayedConfirmSummary && (
        <div
          data-testid="execution-trial-confirm-panel"
          className="mt-3 rounded border border-ok/40 bg-ok/10 p-3 text-xs"
        >
          <p className="font-medium text-ok">請二次確認試單授權內容（僅限 Wei 本人操作）：</p>
          <ul className="mt-1.5 space-y-1 text-slate-200">
            <li data-testid="execution-trial-dates">起訖日：{displayedConfirmSummary.start_date} ~ {displayedConfirmSummary.end_date}</li>
            <li data-testid="execution-trial-single-cap">單筆上限：NT$ {displayedConfirmSummary.max_single_order_twd.toLocaleString('en-US')}</li>
            <li data-testid="execution-trial-cumulative-cap">累計上限：NT$ {displayedConfirmSummary.max_cumulative_buy_twd.toLocaleString('en-US')}</li>
            <li data-testid="execution-trial-max-symbols">檔數上限：{displayedConfirmSummary.max_concurrent_symbols} 檔</li>
          </ul>
          <div className="mt-2.5 flex flex-wrap gap-2">
            <button
              type="button"
              data-testid="execution-trial-confirm-button"
              disabled={isStartingTrial}
              onClick={() => onConfirmStartTrial?.()}
              className="rounded border border-ok bg-ok/20 px-3 py-1 text-ok disabled:opacity-50"
            >
              {isStartingTrial ? '送出中…' : '確認開始試單'}
            </button>
            <button
              type="button"
              data-testid="execution-trial-cancel-button"
              disabled={isStartingTrial}
              onClick={() => onCancelStartTrial?.()}
              className="rounded border border-slate-500 px-3 py-1 text-slate-200 disabled:opacity-50"
            >
              取消
            </button>
          </div>
        </div>
      )}
      {effectiveNotice && <p role="status" data-testid="execution-notice" className="mt-2 text-xs">{effectiveNotice}</p>}
    </div>
  )
}

export function ExecutionPaperReturn() {
  const cache = useQueryClient()
  const [notice, setNotice] = useState('')
  const [confirmSnapshot, setConfirmSnapshot] = useState<TrialConfirmationSnapshot | null>(null)
  const confirmSnapshotRef = useRef<TrialConfirmationSnapshot | null>(null)
  confirmSnapshotRef.current = confirmSnapshot

  const state = useQuery({
    ...EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS,
    queryFn: async () => {
      const { apiGet } = await import('@/lib/apiClient')
      const fresh = await apiGet<ExecutionSubmissionState>('/admin/execution/submission-state')
      const reconciled = reconcileTrialConfirmationOnPoll(confirmSnapshotRef.current, fresh, false)
      if (reconciled.notice) {
        setConfirmSnapshot(null)
        setNotice(reconciled.notice)
      } else {
        // Clear only a prior stop-confirmed banner on state reload; keep failure/auth-changed notices across 20s polls.
        setNotice(nextNoticeAfterStateReload)
      }
      return fresh
    },
  })

  // SA #4: Guard against any out-of-band cache update or query error while confirmation modal is open.
  useEffect(() => {
    const reconciled = reconcileTrialConfirmationOnPoll(confirmSnapshot, state.data, state.isError)
    if (reconciled.snapshot !== confirmSnapshot) {
      setConfirmSnapshot(reconciled.snapshot)
    }
    if (reconciled.notice) {
      setNotice(reconciled.notice)
    }
  }, [confirmSnapshot, state.data, state.isError])

  const stop = useMutation({
    mutationFn: async () => {
      const { apiPost } = await import('@/lib/apiClient')
      return apiPost<ExecutionSubmissionState>('/admin/execution/return-to-paper', { request_id: crypto.randomUUID() })
    },
    retry: false,
    onSuccess: (result) => {
      setConfirmSnapshot(null)
      if (result.status === 'live_submission_paused' && result.receipt?.action === 'pause' && result.receipt.sha256) {
        cache.setQueryData(EXECUTION_SUBMISSION_STATE_QUERY_KEY, (prev: ExecutionSubmissionState | undefined) => ({
          ...prev,
          ...result,
          durable_pause: true,
        }))
        setNotice(STOP_CONFIRMED_NOTICE)
      } else setNotice(STOP_UNCONFIRMED_NOTICE)
    },
    onError: () => setNotice(STOP_UNCONFIRMED_NOTICE),
  })
  const startTrial = useMutation({
    mutationFn: async () => {
      const { apiPost } = await import('@/lib/apiClient')
      const confirmationCode = (confirmSnapshotRef.current?.confirmation_code ?? state.data?.trial_authorization?.confirmation_code ?? '').trim()
      return apiPost<ExecutionSubmissionState>('/admin/execution/resume-trial', {
        request_id: crypto.randomUUID(),
        confirmed: true,
        confirmation_code: confirmationCode,
      })
    },
    retry: false,
    onSuccess: (result) => {
      setConfirmSnapshot(null)
      if (result.status === 'live_submission_open' && result.resume_receipt?.action === 'resume' && result.resume_receipt.sha256) {
        cache.setQueryData(EXECUTION_SUBMISSION_STATE_QUERY_KEY, (prev: ExecutionSubmissionState | undefined) => ({
          ...prev,
          ...result,
          durable_pause: false,
        }))
        setNotice('已開啟實盤試單；可隨時點擊停止按鈕退回 Paper。')
      } else if (result.reason === 'trial_authorization_confirmation_code_mismatch') {
        setNotice(TRIAL_AUTH_CHANGED_NOTICE)
        void state.refetch()
      } else {
        setNotice(`開始試單未確認（${result.reason ?? result.status ?? 'unknown'}），請重新讀取狀態。`)
      }
    },
    onError: () => {
      setConfirmSnapshot(null)
      setNotice('開始試單失敗或權限不足，請重新讀取狀態。')
    },
  })

  const openConfirmModal = () => {
    const auth = state.data?.trial_authorization
    const code = (auth?.confirmation_code ?? '').trim()
    if (!auth?.valid || !auth.summary || !code || auth.broker_readiness?.ok === false) return
    setConfirmSnapshot({
      confirmation_code: code,
      summary: { ...auth.summary },
    })
  }

  return (
    <ExecutionPaperReturnBody
      data={state.data}
      isError={state.isError}
      dataUpdatedAt={state.dataUpdatedAt}
      isSubmitting={stop.isPending}
      notice={notice}
      onStop={() => stop.mutate()}
      onRefresh={() => { void state.refetch() }}
      confirmingTrial={confirmSnapshot !== null}
      confirmSnapshot={confirmSnapshot}
      isStartingTrial={startTrial.isPending}
      onRequestStartTrial={openConfirmModal}
      onCancelStartTrial={() => setConfirmSnapshot(null)}
      onConfirmStartTrial={() => startTrial.mutate()}
    />
  )
}
