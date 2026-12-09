import { useCallback, useEffect, useRef, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { RefreshCw } from 'lucide-react'
import AppShell from '@/components/AppShell'
import ModelPoolNewFlowWorkbench from '@/components/model-pool/ModelPoolNewFlowWorkbench'
import { DataState } from '@/components/ui/data-state'
import {
  modelPoolApi,
  strategyLabApi,
  type ModelPoolWorkbenchEvidenceResponse,
  type ModelPoolWorkbenchSummaryResponse,
  type ModelPoolLineageModel,
  type ModelPoolStateOverlay,
} from '@/lib/api'
import { presentationTime } from '@/lib/modelPoolPresentation'
import { withRefreshTimeout } from '@/lib/modelPoolWorkbenchView'
import {
  MODEL_POOL_RETIRED_MODEL_IDS,
} from '@/lib/modelUpgradeTrack'

const RETIRED_MODEL_NAMES = new Set<string>(MODEL_POOL_RETIRED_MODEL_IDS)

type OverlayEntry = [string, ModelPoolStateOverlay]

const MODEL_POOL_SUMMARY_KEY = ['model-pool', 'workbench', 'summary'] as const

function isRetiredModelName(name: string): boolean {
  return RETIRED_MODEL_NAMES.has(name)
}

function isStateSpaceOverlay(name: string, model: ModelPoolLineageModel): boolean {
  return (
    name === 'KalmanFilter' ||
    name === 'MarkovSwitching' ||
    model.model_type === 'state_space_overlay' ||
    model.balance_family === 'state_space'
  )
}

export default function ModelPoolPage() {
  const queryClient = useQueryClient()
  // Two halves of ONE verified controller observation: the summary (lineage, V5 bundle/pointer
  // readiness, overview) paints first; the evidence half (selection + promotion queue) is read by
  // the summary's snapshot id, so both always describe the same observation.
  const summaryQuery = useQuery<ModelPoolWorkbenchSummaryResponse>({
    queryKey: MODEL_POOL_SUMMARY_KEY,
    queryFn: () => modelPoolApi.workbenchSummary(false),
    retry: false,
    staleTime: 60_000,
    refetchOnMount: 'always',
  })
  const summary = summaryQuery.data
  const snapshotId = summary?.snapshot?.id ?? null
  // The evidence half sometimes comes inline: a degraded observation (not stored, so not readable
  // by id) and a pre-split Worker (rollback) that answers with the full payload.
  const inlineEvidence = summary && ('selection' in summary || 'promotion_queue' in summary)
    ? { status: summary.status, selection: summary.selection ?? undefined, promotion_queue: summary.promotion_queue ?? undefined }
    : undefined
  const evidenceQuery = useQuery<ModelPoolWorkbenchEvidenceResponse>({
    queryKey: ['model-pool', 'workbench', 'evidence', snapshotId],
    queryFn: () => modelPoolApi.workbenchEvidence(snapshotId!),
    enabled: Boolean(snapshotId) && !inlineEvidence,
    retry: false,
    staleTime: Number.POSITIVE_INFINITY,
  })
  const modelUpgradeStatus = useQuery({
    queryKey: ['strategy-lab', 'model-upgrade-status'],
    queryFn: strategyLabApi.modelUpgradeStatus,
    retry: false,
    staleTime: 60_000,
    refetchOnMount: 'always',
  })
  const [refreshesInFlight, setRefreshesInFlight] = useState(0)
  const refreshing = refreshesInFlight > 0
  const [refreshError, setRefreshError] = useState<Error | null>(null)
  const revalidatedSnapshot = useRef<string | null>(null)
  // Only the most recently issued refresh may replace the summary: a background revalidate that
  // started before a promotion can answer after the post-promotion fresh read.
  const refreshGeneration = useRef(0)

  // A new observation costs the controller ~50 s; the cached one stays on screen meanwhile. The
  // request stays open until the observation lands: the Worker runs it inside this request, so
  // it is not cut off by the post-response waitUntil limit.
  const replaceSummary = useCallback(async (load: () => Promise<ModelPoolWorkbenchSummaryResponse>) => {
    const generation = ++refreshGeneration.current
    setRefreshesInFlight((count) => count + 1)
    setRefreshError(null)
    try {
      const next = await withRefreshTimeout(load())
      if (generation === refreshGeneration.current) queryClient.setQueryData(MODEL_POOL_SUMMARY_KEY, next)
    } catch (error) {
      if (generation === refreshGeneration.current) setRefreshError(error instanceof Error ? error : new Error(String(error)))
    } finally {
      setRefreshesInFlight((count) => Math.max(0, count - 1))
    }
  }, [queryClient])

  // Refresh button and after a promotion: a new observation started after the click.
  // model-upgrade/status 冷 KV 可能要十幾秒：自己重抓、自己顯示載入中，不擋 summary 換新。
  const refreshModelPoolSnapshot = useCallback(async () => {
    void modelUpgradeStatus.refetch()
    await replaceSummary(() => modelPoolApi.workbenchSummary(true))
  }, [modelUpgradeStatus, replaceSummary])

  // An old cached snapshot is shown immediately and replaced once, in the background.
  useEffect(() => {
    if (!summary?.snapshot?.stale || !snapshotId || revalidatedSnapshot.current === snapshotId) return
    revalidatedSnapshot.current = snapshotId
    void replaceSummary(() => modelPoolApi.workbenchRevalidate(snapshotId))
  }, [replaceSummary, snapshotId, summary?.snapshot?.stale])

  // The evidence half outlived its snapshot (replaced or expired): re-read the summary once per
  // snapshot id. A new id changes the evidence key; the same id again surfaces as an error.
  const evidenceExpired = String((evidenceQuery.error as Error | null)?.message ?? '').includes('model_pool_snapshot_expired')
  const expiredSnapshot = useRef<string | null>(null)
  const refetchSummary = summaryQuery.refetch
  useEffect(() => {
    if (!evidenceExpired || !snapshotId || expiredSnapshot.current === snapshotId) return
    expiredSnapshot.current = snapshotId
    void refetchSummary()
  }, [evidenceExpired, refetchSummary, snapshotId])

  const data = summary?.lineage
  const evidence = inlineEvidence ?? (evidenceQuery.data?.snapshot?.id === snapshotId ? evidenceQuery.data : undefined)
  const overview = { data: summary?.overview ?? undefined, error: summaryQuery.error, isFetching: summaryQuery.isFetching }
  const promotionController = useMutation({
    mutationFn: ({ artifactId, approved, confirm }: { artifactId: string; approved: boolean; confirm: boolean }) => modelPoolApi.promotionController({
      artifact_id: artifactId,
      confirm,
      approved,
      approved_by: approved ? 'Wei' : undefined,
      reason: approved ? 'wei_approval_from_model_pool_ui' : confirm ? 'auto_promotion_from_model_pool_ui' : 'dry_run_from_model_pool_ui',
    }),
    onSuccess: async () => {
      await refreshModelPoolSnapshot()
    },
  })

  const models = data?.models ?? {}
  const modelList = Object.entries(models).filter(([name, model]) => !isStateSpaceOverlay(name, model) && !isRetiredModelName(name))
  const legacyOverlayList: OverlayEntry[] = Object.entries(models)
    .filter(([name, model]) => isStateSpaceOverlay(name, model))
    .map(([name, model]) => [name, {
      status: model.status,
      version: model.version,
      model_type: model.model_type,
      balance_family: model.balance_family,
      role: 'regime_risk_overlay',
      gcs_path: model.gcs_path,
    }])
  const overlayList: OverlayEntry[] = [
    ...Object.entries(data?.state_overlays ?? {}),
    ...legacyOverlayList,
  ]
  const modelPoolSnapshotReady = Boolean(summary?.lineage && summary?.champion_pointers)
  const modelPoolError = (summaryQuery.error ?? null) as Error | null
  const evidenceRecovering = evidenceExpired && (expiredSnapshot.current !== snapshotId || summaryQuery.isFetching)
  const evidenceError = !evidenceRecovering ? (evidenceQuery.error as Error | null) : null
  const evidencePending = modelPoolSnapshotReady && !evidence && !evidenceError
  const modelPoolInitialLoading = !modelPoolSnapshotReady && !modelPoolError

  return (
    <AppShell>
      <div className="mx-auto max-w-[1440px] space-y-2 px-4 py-3">
        <header className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <h1 className="text-[1.125rem] font-semibold text-[#e8ecf3]">模型池</h1>
          <span className="text-[0.8125rem] text-[#8992a3]">正式組合能不能服務、哪個模型在變弱、有沒有要我處理的事</span>
          <div className="ml-auto flex flex-wrap items-center gap-2 text-[0.8125rem] text-[#8992a3]">
            {summary?.snapshot?.captured_at && <span>快照 {presentationTime(summary.snapshot.captured_at)}（台北）</span>}
            {modelPoolSnapshotReady && refreshing && <span role="status">更新快照中…</span>}
            {summary?.snapshot?.degraded && <span className="text-warn">組合驗證資料缺（controller overview 讀取失敗；這份快照不快取）</span>}
            <button
              type="button"
              className="inline-flex items-center gap-1 rounded-[5px] border border-[#292c37] bg-[#1c1e27] px-2.5 py-1 text-[0.8125rem] text-[#e8ecf3] disabled:opacity-50"
              onClick={refreshModelPoolSnapshot}
              disabled={refreshing}
            >
              <RefreshCw className={`h-3 w-3 ${refreshing ? 'animate-spin' : ''}`} /> 重新整理
            </button>
          </div>
        </header>

        {modelPoolInitialLoading && <DataState kind="loading" title="模型池快照載入中" />}

        {/* The raw error stays in data-code only (DataState); the page shows what happened and a retry. */}
        {(modelPoolError || refreshError) && (
          <DataState
            kind={modelPoolSnapshotReady ? 'stale' : 'error'}
            title={modelPoolSnapshotReady ? '更新失敗，保留上次成功快照' : '模型池讀取失敗'}
            code={(refreshError ?? modelPoolError)?.message}
            onRetry={() => { void refreshModelPoolSnapshot() }}
          />
        )}
        {evidenceError && (
          <DataState kind="error" title="模型證據讀取失敗" code={evidenceError.message} onRetry={() => { void refreshModelPoolSnapshot() }} />
        )}

        {modelPoolSnapshotReady && (
          <ModelPoolNewFlowWorkbench
            models={modelList}
            overview={overview.error ? undefined : overview.data}
            overviewLoading={overview.isFetching}
            stale={Boolean(refreshError || modelPoolError)}
            selection={evidence?.selection}
            pointers={summary!.champion_pointers}
            promotionQueue={evidence?.promotion_queue}
            evidencePending={evidencePending}
            statusRows={modelUpgradeStatus.data?.candidates ?? []}
            modelUpgradeStatusReady={Boolean(modelUpgradeStatus.data)}
            modelUpgradeStatusError={(modelUpgradeStatus.error as Error | null) ?? null}
            onRetryModelUpgradeStatus={() => { void modelUpgradeStatus.refetch() }}
            overlays={overlayList}
            promotionResult={promotionController.isError ? null : promotionController.data}
            promotionApproved={promotionController.variables?.approved === true}
            promotionError={promotionController.isError ? String((promotionController.error as Error | null)?.message ?? '未知錯誤') : null}
            promotionPending={promotionController.isPending}
            onPromote={(artifactId, approved, confirm) => promotionController.mutate({ artifactId, approved, confirm })}
          />
        )}
      </div>
    </AppShell>
  )
}
