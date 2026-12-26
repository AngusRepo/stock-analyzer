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
  status?: string
  ok: boolean
  mode?: 'first_start' | 'resume_after_pause' | string | null
  reason?: string | null
  holdings_count?: number | null
  open_orders_count?: number | null
  aligned?: boolean
  can_resume_buys?: boolean
  mismatch_count?: number
  open_order_mismatch_count?: number
  unreconciled_prior_day_leg_count?: number
  alignment_tool?: string | null
  message?: string | null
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

export type ExecutionDrawdownPauseState = {
  status?: string | null
  enabled?: boolean
  buy_paused?: boolean
  reason?: string | null
  latest_business_date?: string | null
  expected_previous_trading_date?: string | null
  daily_return?: number | null
  drawdown?: number | null
  live_active?: boolean | null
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
  drawdown_pause?: ExecutionDrawdownPauseState | null
}

export const EXECUTION_SUBMISSION_STATE_QUERY_KEY = ['execution', 'submission-state'] as const
export const STOP_CONFIRMED_NOTICE = '已停止新 Live 買單與賣單；已送出的委託持續對帳。'
export const STOP_UNCONFIRMED_NOTICE = '停止尚未確認，請重新讀取狀態。'
export const TRIAL_AUTH_CHANGED_NOTICE = '試單授權內容已變更，已自動關閉確認視窗；請重新檢視最新授權上限後再決定是否開始試單。'
export const TRIAL_BROKER_UNREADABLE_NOTICE = '券商讀不到：無法連線至券商或查詢逾時，請稍後重試。'

export function formatBrokerReadinessError(readiness: TrialBrokerReadinessUiState | null | undefined): string {
  if (!readiness) return TRIAL_BROKER_UNREADABLE_NOTICE
  if (readiness.message && readiness.message.trim()) return readiness.message.trim()
  if (readiness.reason === 'first_trial_start_requires_zero_broker_holdings') {
    return `首次試單前券商既有持股必須為 0 檔（目前 ${readiness.holdings_count ?? '未知'} 檔）`
  }
  if (readiness.reason === 'first_trial_start_requires_zero_broker_open_orders') {
    return `首次試單前券商未完成委託必須為 0 筆（目前 ${readiness.open_orders_count ?? '未知'} 筆）`
  }
  if (readiness.reason === 'broker_ledger_alignment_required_before_resume') {
    const tool = readiness.alignment_tool || 'tools/live/live_position_align.py'
    return `暫停後重開前須先完成券商與系統帳本對齊（目前持股或未完成委託不一致，請先執行 ${tool}）`
  }
  return TRIAL_BROKER_UNREADABLE_NOTICE
}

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
  // CR r3 F2: NEVER close the confirmation modal claiming "授權內容已變更" on a poll error/timeout!
  if (isError) return { snapshot, notice: null }
  if (fresh?.status === 'live_submission_open' || hasTrialAuthorizationChanged(snapshot, fresh)) {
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
  // Card #964 (W4 + SA #4 + CR r3 F2): Start Trial flow (admin-only, two-step confirmation + on-demand broker check)
  confirmingTrial?: boolean
  confirmSnapshot?: TrialConfirmationSnapshot | null
  isStartingTrial?: boolean
  brokerCheckState?: TrialBrokerReadinessUiState | null
  isCheckingBroker?: boolean
  onRequestStartTrial?: () => void
  onRetryBrokerCheck?: () => void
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
  brokerCheckState = null,
  isCheckingBroker = false,
  onRequestStartTrial,
  onRetryBrokerCheck,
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
  const conflictWithFormal = !isError && data?.reason === 'live_trial_conflicts_with_formal_mode'
  const trialPhaseLabel = (() => {
    if (data?.status !== 'live_submission_open' || data?.authorization_kind !== 'trial') return null
    if (data.trial_phase === 'not_started_sell_only') return '實盤試單中（未到開始日：買停、賣照送）'
    if (data.trial_phase === 'expired_sell_only') return '實盤試單中（已到期：買停、賣照送）'
    if (data.trial_phase === 'degraded_sell_only') {
      const r = data.reason === 'live_trial_disabled'
        ? '試單開關關閉'
        : data.reason === 'trial_authorization_changed_since_resume'
          ? '授權已變更尚未重開'
          : data.reason === 'trial_release_sha_mismatch'
            ? '版本 SHA 不符'
            : data.reason || '授權異常'
      return `實盤試單中（降級只賣：${r}；買停、賣照送）`
    }
    return null
  })()
  const statusLabel = isError
    ? '讀取失敗（狀態待確認）'
    : conflictWithFormal
      ? '已停止（試單與正式模式衝突）'
      : confirmed
        ? '已停止'
        : lapsed
          ? '暫時關閉（核准失效，尚未寫入停止紀錄）'
          : data?.status === 'live_submission_open'
            ? (trialPhaseLabel ?? '實盤送單中')
            : '狀態待確認'

  // Never display the stop-confirmed success banner when current state is no longer a confirmed durable pause
  // (for example after fresh state reports "實盤送單中" or read failure).
  const visibleNotice = notice === STOP_CONFIRMED_NOTICE && !confirmed ? '' : notice
  const trialAuth = !isError ? data?.trial_authorization ?? null : null
  const legacyBrokerReadiness = trialAuth?.broker_readiness ?? null
  const legacyBrokerBlocked = legacyBrokerReadiness != null && legacyBrokerReadiness.ok === false
  const trialSummary = trialAuth?.valid && !legacyBrokerBlocked ? trialAuth.summary : null
  const confirmationCode = trialAuth?.valid && !legacyBrokerBlocked ? (trialAuth.confirmation_code ?? '').trim() : ''
  const isAlreadyOpen = !isError && data?.status === 'live_submission_open'
  const canStartTrial = !isError && Boolean(trialAuth?.valid && trialSummary && confirmationCode) && !legacyBrokerBlocked && !isAlreadyOpen && !isStartingTrial
  const missingFieldsText = !isError && trialAuth && (!trialAuth.valid || legacyBrokerBlocked)
    ? (trialAuth.missing_fields.length > 0
      ? trialAuth.missing_fields.join('、')
      : (legacyBrokerBlocked ? formatBrokerReadinessError(legacyBrokerReadiness) : '') || trialAuth.reason || '尚未設定有效試單授權')
    : !isError && !trialAuth && !isAlreadyOpen
      ? '尚未讀取到試單授權狀態'
      : ''

  // SA #4 + CR r3 F2: If a confirmation snapshot exists and a NON-ERROR poll shows actual auth drift,
  // NEVER silently swap numbers inside an open modal — close the modal and surface the re-review notice.
  // Poll errors/timeouts NEVER trigger auth-changed auto-close!
  const snapshotDrifted = !isError && confirmSnapshot != null && hasTrialAuthorizationChanged(confirmSnapshot, data)
  const effectiveConfirming = (confirmingTrial || confirmSnapshot != null) && !snapshotDrifted && !isAlreadyOpen
  const displayedConfirmSummary = confirmSnapshot ? confirmSnapshot.summary : trialSummary
  const effectiveNotice = snapshotDrifted ? TRIAL_AUTH_CHANGED_NOTICE : visibleNotice
  const brokerCheckBlocked = brokerCheckState != null && brokerCheckState.ok === false
  const confirmButtonDisabled = isStartingTrial || isCheckingBroker || brokerCheckBlocked || (onRetryBrokerCheck != null && brokerCheckState == null)

  return (
    <div className="mt-3 rounded-lg border border-amber-400/30 p-3 text-sm">
      <p data-testid="execution-submission-status">Live 委託控制：{statusLabel}</p>
      {!isError && data?.drawdown_pause?.buy_paused === true && (
        <p data-testid="execution-drawdown-pause-status" className="mt-1 text-xs font-medium text-fail">
          實盤回撤停買：已暫停新買單（原因碼：{data.drawdown_pause.reason ?? 'live_pause_buy_blocked'}；賣單與停損照常）
        </p>
      )}
      {!isError
        && data?.drawdown_pause?.buy_paused !== true
        && (data?.drawdown_pause?.live_active === true
          || (data?.drawdown_pause?.live_active !== false && (
            data?.status === 'live_submission_open'
            || data?.trial_authorization?.trial_enabled === true
          )))
        && (data?.drawdown_pause?.status === 'unavailable'
          || data?.drawdown_pause?.status === 'unreadable'
          || data?.drawdown_pause?.status === 'unknown'
          || (Boolean(data?.drawdown_pause?.reason) && data?.drawdown_pause?.enabled === false)) && (
        <p data-testid="execution-drawdown-pause-unreadable" className="mt-1 text-xs font-medium text-warn">
          實盤回撤停買：讀不到（原因碼：{data.drawdown_pause.reason ?? 'live_ledger_status_unavailable'}）
        </p>
      )}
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
          {isCheckingBroker && (
            <p data-testid="execution-trial-broker-checking" className="mt-2 text-amber-200">
              正在檢查券商持股與未完成委託（唯讀）…
            </p>
          )}
          {!isCheckingBroker && brokerCheckState && brokerCheckState.ok && (
            <p data-testid="execution-trial-broker-ok" className="mt-2 text-ok">
              券商檢查通過（持股 {brokerCheckState.holdings_count ?? 0} 檔、未完成委託 {brokerCheckState.open_orders_count ?? 0} 筆）
            </p>
          )}
          {!isCheckingBroker && brokerCheckBlocked && (
            <p data-testid="execution-trial-broker-error" className="mt-2 text-amber-300">
              {formatBrokerReadinessError(brokerCheckState)}
            </p>
          )}
          <div className="mt-2.5 flex flex-wrap gap-2">
            <button
              type="button"
              data-testid="execution-trial-confirm-button"
              disabled={confirmButtonDisabled}
              onClick={() => onConfirmStartTrial?.()}
              className="rounded border border-ok bg-ok/20 px-3 py-1 text-ok disabled:cursor-not-allowed disabled:opacity-50"
            >
              {isStartingTrial ? '送出中…' : '確認開始試單'}
            </button>
            {brokerCheckBlocked && onRetryBrokerCheck && (
              <button
                type="button"
                data-testid="execution-trial-broker-retry-button"
                disabled={isCheckingBroker || isStartingTrial}
                onClick={() => onRetryBrokerCheck()}
                className="rounded border border-amber-400/60 px-3 py-1 text-amber-200 disabled:opacity-50"
              >
                重新檢查券商
              </button>
            )}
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
  const [brokerCheckState, setBrokerCheckState] = useState<TrialBrokerReadinessUiState | null>(null)
  const confirmSnapshotRef = useRef<TrialConfirmationSnapshot | null>(null)
  confirmSnapshotRef.current = confirmSnapshot

  // CR r3 F2: 20s status poll hits ONLY /admin/execution/submission-state (ZERO broker calls, ZERO DB writes).
  const state = useQuery({
    ...EXECUTION_SUBMISSION_STATE_QUERY_OPTIONS,
    queryFn: async () => {
      const { apiGet } = await import('@/lib/apiClient')
      const fresh = await apiGet<ExecutionSubmissionState>('/admin/execution/submission-state')
      const reconciled = reconcileTrialConfirmationOnPoll(confirmSnapshotRef.current, fresh, false)
      if (reconciled.notice) {
        setConfirmSnapshot(null)
        setBrokerCheckState(null)
        setNotice(reconciled.notice)
      } else {
        // Clear only a prior stop-confirmed banner on state reload; keep failure/auth-changed notices across 20s polls.
        setNotice(nextNoticeAfterStateReload)
      }
      return fresh
    },
  })

  // SA #4 + CR r3 F2: Guard against out-of-band auth drift while modal is open (poll errors never blame auth drift!).
  useEffect(() => {
    const reconciled = reconcileTrialConfirmationOnPoll(confirmSnapshot, state.data, state.isError)
    if (reconciled.snapshot !== confirmSnapshot) {
      setConfirmSnapshot(reconciled.snapshot)
      if (reconciled.snapshot === null) setBrokerCheckState(null)
    }
    if (reconciled.notice) {
      setNotice(reconciled.notice)
    }
  }, [confirmSnapshot, state.data, state.isError])

  // CR r3 F2: Dedicated on-demand read-only broker check (invoked ONLY when opening the modal or clicking retry).
  const brokerCheck = useMutation({
    mutationFn: async () => {
      const { apiGet } = await import('@/lib/apiClient')
      return apiGet<TrialBrokerReadinessUiState>('/admin/execution/trial-broker-check')
    },
    retry: false,
    onSuccess: (result) => {
      setBrokerCheckState(result)
    },
    onError: () => {
      setBrokerCheckState({
        status: 'error',
        ok: false,
        reason: 'broker_holdings_unreadable',
        message: TRIAL_BROKER_UNREADABLE_NOTICE,
      })
    },
  })

  const stop = useMutation({
    mutationFn: async () => {
      const { apiPost } = await import('@/lib/apiClient')
      return apiPost<ExecutionSubmissionState>('/admin/execution/return-to-paper', { request_id: crypto.randomUUID() })
    },
    retry: false,
    onSuccess: (result) => {
      setConfirmSnapshot(null)
      setBrokerCheckState(null)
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
      setBrokerCheckState(null)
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
      } else if (result.reason === 'broker_holdings_unreadable' || result.reason === 'broker_open_orders_unreadable') {
        setNotice(TRIAL_BROKER_UNREADABLE_NOTICE)
      } else {
        setNotice(`開始試單未確認（${result.reason ?? result.status ?? 'unknown'}），請重新讀取狀態。`)
        void state.refetch()
      }
    },
    onError: () => {
      // CR r3 F3: On network failure/timeout, refresh state instead of reusing request_id.
      setConfirmSnapshot(null)
      setBrokerCheckState(null)
      setNotice('開始試單結果未確認或權限不足，已重新讀取最新狀態。')
      void state.refetch()
    },
  })

  const openConfirmModal = () => {
    const auth = state.data?.trial_authorization
    const code = (auth?.confirmation_code ?? '').trim()
    if (!auth?.valid || !auth.summary || !code) return
    setConfirmSnapshot({
      confirmation_code: code,
      summary: { ...auth.summary },
    })
    setBrokerCheckState(null)
    brokerCheck.mutate()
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
      brokerCheckState={brokerCheckState}
      isCheckingBroker={brokerCheck.isPending}
      onRequestStartTrial={openConfirmModal}
      onRetryBrokerCheck={() => {
        setBrokerCheckState(null)
        brokerCheck.mutate()
      }}
      onCancelStartTrial={() => {
        setConfirmSnapshot(null)
        setBrokerCheckState(null)
      }}
      onConfirmStartTrial={() => startTrial.mutate()}
    />
  )
}
