import {
  apiDelete as del,
  apiGet as get,
  apiPost as post,
  apiPut as put,
  apiRequest as req,
  type ApiRequestOptions,
} from './apiClient'

export { AUTH_TOKEN_EVENT, clearToken, getToken, setToken } from './apiClient'
export { authApi } from './authApi'
import { buildStrategyReadPath } from './strategyLabState'
export const stocksApi = {
  list:        () => get<any[]>('/stocks'),
  get:         (id: number) => get<any>(`/stocks/${id}`),
  search:      (q: string, limit = 20) => get<any[]>(`/stocks/search?q=${encodeURIComponent(q)}&limit=${limit}`),
  add:         (body: any) => post<any>('/stocks', body),
  remove:      (id: number) => del<any>(`/stocks/${id}`),
  refresh:     (id: number) => post<any>(`/stocks/${id}/refresh`),
  prices:      (id: number, days = 365) => get<any[]>(`/stocks/${id}/prices?days=${days}`),
  dailyBars:   (symbols: string[], limit = 20) => get<{ since: string; bars: Record<string, Array<{ date: string; open: number; high: number; low: number; close: number }>> }>(`/stocks/daily-bars?symbols=${encodeURIComponent(symbols.join(','))}&limit=${limit}`),
  indicators:  (id: number, days = 365) => get<any[]>(`/stocks/${id}/indicators?days=${days}`),
  financials:  (id: number, limit = 12, asOf?: string) => {
    const params = new URLSearchParams({ limit: String(limit) })
    if (asOf) params.set('asOf', asOf)
    return get<any[]>(`/stocks/${id}/financials?${params}`)
  },
  cardChipContext: (id: number, asOf?: string) => {
    const params = new URLSearchParams()
    if (asOf) params.set('asOf', asOf)
    const query = params.toString()
    return get<any>(`/stocks/${id}/card-chip-context${query ? `?${query}` : ''}`)
  },
  chips:       (id: number, days = 60) => get<any[]>(`/stocks/${id}/chips?days=${days}`),
  news:        (id: number, days = 30) => get<any[]>(`/stocks/${id}/news?days=${days}`),
  predictions: (id: number) => get<any[]>(`/stocks/${id}/predictions`),
  factors:     (id: number) => get<any>(`/stocks/${id}/factors`),
  risk:        (id: number, period = '1y') => get<any>(`/stocks/${id}/risk?period=${period}`),
  valuations:  (id: number) => get<any>(`/stocks/${id}/valuations`),
  monthlyRevenue: (id: number, months = 12) => get<any[]>(`/stocks/${id}/monthly-revenue?months=${months}`),
  margin:         (id: number, days = 60) => get<any[]>(`/stocks/${id}/margin?days=${days}`),
  aiSummary:      (id: number) => get<any>(`/stocks/${id}/ai-summary`),
}
export const marketApi = {
  indices: () => get<any>('/market/indices'),
  risk:    () => get<any>('/market/risk'),
  // Admin-only: the full packet with runtimeRisk (the level Paper buys/halts use).
  riskRuntime: () => get<any>('/market/risk/runtime'),
  riskHistory: (days = 30) => get<any>(`/market/risk/history?days=${days}`),
  news:    () => get<any[]>('/market/news'),
  exDividend: () => get<any[]>('/market/ex-dividend'),
  attentionStocks: () => get<any[]>('/market/attention-stocks'),
}
export const llmApi = {
  technicalAnalysis: (stockId: number) => post<any>('/llm/technical-analysis', { stockId }),
  tradingAdvice:     (stockId: number) => post<any>('/llm/trading-advice', { stockId }),
  analystSummary:    (stockId: number) => post<any>('/llm/analyst-summary', { stockId }),
  ask:               (stockId: number, question: string, history?: any[]) => post<any>('/llm/ask', { stockId, question, conversationHistory: history }),
}
export const watchlistApi = {
  list:   () => get<any[]>('/watchlist'),
  get:    (stockId: number) => get<any>(`/watchlist/${stockId}`),
  add:    (stockId: number) => post<any>(`/watchlist/${stockId}`, {}),
  remove: (stockId: number) => del<any>(`/watchlist/${stockId}`),
  upsert: (stockId: number, data: any) => put<any>(`/watchlist/${stockId}`, data),
}
export const alertsApi = {
  list:   () => get<any[]>('/alerts'),
  add:    (body: any) => post<any>('/alerts', body),
  remove: (id: number) => del<any>(`/alerts/${id}`),
}

export const newsApi = {
  crawl:     (stockId: number)             => post<any>(`/news/${stockId}/crawl`),
  sentiment: (stockId: number, days = 30)  => get<any>(`/news/${stockId}/sentiment?days=${days}`),
  trend:     (stockId: number, days = 30)  => get<any[]>(`/news/${stockId}/trend?days=${days}`),
  keywords:  (stockId: number, days = 30)  => get<any[]>(`/news/${stockId}/keywords?days=${days}`),
}

export const mlApi = {
  runPredict: (stockId: number) => post<any>(`/ml/predict/${stockId}`, {}),
  getPredict: (stockId: number) => get<any>(`/ml/predict/${stockId}`),
}

export const notificationsApi = {
  list:    () => get<any[]>('/notifications'),
  count:   () => get<{ count: number }>('/notifications/count'),
  readAll: () => post<any>('/notifications/read-all'),
}

export const systemApi = {
  status: () => get<any>('/system/status'),
}

export const accuracyApi = {
  byStock: (stockId: number) => get<any[]>(`/ml/accuracy/${stockId}`),
  global: () => get<any>('/ml/accuracy/global'),
}

export const tradeApi = {
  performance: (stockId: number) => get<any[]>(`/ml/trade-performance/${stockId}`),
  globalPerf:  () => get<any[]>('/ml/trade-performance/global'),
  history:     (stockId: number, limit = 50) => get<any[]>(`/ml/trade-history/${stockId}?limit=${limit}`),
}

export const chatApi = {
  getSessions: (stockId?: number) =>
    get<any[]>(`/chat/sessions${stockId ? `?stockId=${stockId}` : ''}`),
  getMessages:   (sessionId: number) =>
    get<any[]>(`/chat/sessions/${sessionId}/messages`),
  createSession: (stockId?: number, title?: string) =>
    post<any>('/chat/sessions', { stockId, title }),
  addMessage:    (sessionId: number, role: 'user' | 'assistant', content: string) =>
    post<any>(`/chat/sessions/${sessionId}/messages`, { role, content }),
  deleteSession: (sessionId: number) =>
    del<any>(`/chat/sessions/${sessionId}`),
}

export type DailyPipelineView = {
  schema_version: 'daily_pipeline_view_v1'
  requested_date: string
  date: string
  is_stale: boolean
  resolved_from: 'requested' | 'today' | 'fallback_prev'
  view: 'pipeline'
  counts: {
    recommendation_count: number
    buy_signal_count: number
    hold_count: number
  }
  funnel_summary: Record<string, any> | null
  strategy_summary: Record<string, any> | null
  sector_summary: Array<{
    sector: string
    count: number
    avgScore: number
    avgChip: number
    avgTech: number
    symbols: string[]
    themeText: string
    rotationText: string
    strategyText: string
    reasonText: string
  }>
  generated_at: string | null
}
export const recommendationsApi = {
  daily:       <T = any>(date?: string, opts?: ApiRequestOptions & { view?: 'full' | 'card' | 'pipeline' }) => {
    const params = new URLSearchParams()
    if (date) params.set('date', date)
    if (opts?.view) params.set('view', opts.view)
    const query = params.toString()
    return get<T>(`/recommendations/daily${query ? `?${query}` : ''}`, opts)
  },
  history:     (days = 7) =>
    get<any[]>(`/recommendations/history?days=${days}`),
  sectorFlow:  (date?: string, type?: 'industry' | 'theme') => {
    const params = new URLSearchParams()
    if (date) params.set('date', date)
    if (type) params.set('type', type)
    const qs = params.toString()
    return get<any>(`/recommendations/sector-flow${qs ? `?${qs}` : ''}`)
  },
  factorFlowMap: (options: {
    date?: string
    days?: number
    symbols?: string[]
    includeMovers?: number
    layer?: 'industry_theme' | 'subindustry'
    parentLayer?: 'industry_theme'
    parent?: string
  } = {}) => {
    const params = new URLSearchParams()
    if (options.date) params.set('date', options.date)
    if (options.days != null) params.set('days', String(options.days))
    if (options.symbols?.length) params.set('symbols', options.symbols.join(','))
    if (options.includeMovers != null) params.set('include_movers', String(options.includeMovers))
    if (options.layer) params.set('layer', options.layer)
    if (options.parentLayer) params.set('parent_layer', options.parentLayer)
    if (options.parent) params.set('parent', options.parent)
    const qs = params.toString()
    return get<FactorFlowMapResponse>(`/recommendations/factor-flow-map${qs ? `?${qs}` : ''}`)
  },
  sectorFlowStocks: (date?: string, classification?: 'top' | 'dark_horse') => {
    const params = new URLSearchParams()
    if (date) params.set('date', date)
    if (classification) params.set('classification', classification)
    const qs = params.toString()
    return get<any>(`/recommendations/sector-flow-stocks${qs ? `?${qs}` : ''}`)
  },
  sectorTrend: (sector: string, days = 14, type?: 'industry' | 'theme') => {
    const params = new URLSearchParams({ sector, days: String(days) })
    if (type) params.set('type', type)
    return get<any>(`/recommendations/sector-trend?${params}`)
  },
}

export type FactorTrajectoryPoint = {
  date: string
  x: number
  y: number | null
  flow?: number | null
  breadth?: number | null
  rank_delta?: number | null
  mean_rank_delta?: number | null
  raw_tilt?: number | null
  member_count?: number
}

export type FactorTrajectorySeries = {
  key: string
  label: string
  symbol?: string
  industry?: string
  requested?: boolean
  points: FactorTrajectoryPoint[]
}

export type FactorFlowMapResponse = {
  requested_date: string
  date: string | null
  session_count: number
  requested_sessions: number
  group_series: FactorTrajectorySeries[]
  stock_series: FactorTrajectorySeries[]
  governance: {
    candidate: string
    phase: 'prospective_shadow' | 'promoted' | string
    taxonomy_owner?: 'finlab_taxonomy_tags' | string
    taxonomy_layer: 'industry_theme' | 'subindustry' | string
    parent_layer?: 'industry_theme' | null
    parent?: string | null
    available_taxonomy_layers: string[]
    supported_visual_layers?: string[]
    theme_relationship?: string
    weight: number
    primary_horizon_sessions: number
    auxiliary_authority: 'diagnostic_only'
    decision_effect: 'none' | string
    candidate_set_mutation_allowed: boolean
    debate_visibility: boolean
    sizing_authority: boolean
    order_authority: boolean
  }
}

export type PboNumericResult = {
  id: number
  pbo: number
  n_combinations: number
  n_oos_negative: number
  oos_mean_return: number | null
  is_mean_return: number | null
  degradation: number | null
  go_live_verdict: 'PASS' | 'FAIL' | string | null
  verdict_reason: string | null
}

export type PboAttemptReceipt = {
  attempt_id: string
  run_date: string
  source: string
  status: 'computed' | 'insufficient_evidence'
  n_partitions: number
  observed_trades: number
  required_trades: number
  source_provenance: Record<string, unknown> | null
  pbo_result_id: number | null
  production_effect: false
  created_at: string
  numeric_result: PboNumericResult | null
}

export type PboDashboardResponse = {
  status: 'ok'
  latest_attempt: PboAttemptReceipt | null
  latest_numeric_result: Record<string, unknown> | null
}

export const backtestApi = {
  latest: () => get<any>('/backtest/latest'),
  monteCarlo: () => get<any>('/backtest/monte-carlo'),
  pbo: () => get<PboDashboardResponse>('/backtest/pbo'),
}

export const cronApi = {
  schedule: () => get<{ schedule: { task: string; tw_time: string; description: string }[] }>('/cron/schedule'),
}

// 2026-04-21 Scheduler Dashboard API
/** One run_date of the 7d strip (Worker resolveSchedulerHistoryCell). */
export type SchedulerHistoryCell =
  | 'success' | 'failed' | 'running' | 'triggered' | 'waiting' | 'blocked' | 'attention' | 'missing' | 'skip' | 'none'
export type SchedulerJob = {
  /** FU8-A: canonical run id of the durable stage (the pipeline progress owner); null when none. */
  canonicalRunId?: string|null
  /** FU8-A: FinLab run id the Worker used to select finlabProgress. */
  finlabRunId?: string|null
  pipelineWork?: {run_id:string;run_date:string;phase:string;stage_id:string;
    status:'running'|'waiting'|'failed'|'unknown';active:number;completed:number;total:number;
    observed_at:string;execution_id?:string;started_at?:string|null}
  stageCard?: boolean
  stageElapsed?: string
  pipelineBatches?: Array<{stage_id:string;phase:string;completed:number;total:number;observed_at:string}>
  stageVisualStatus?: 'completed'|'noop'|'blocked'|'running'|'waiting'|'not_started'|'stale'
  finlabPhase?: 'acquire'|'validate'|'publish'
  finlabProgress?: {run_id:string;run_date:string;dispatch_attempt:number;sequence:number;observed_at:string;
    phases:Array<{phase:'acquire'|'validate'|'publish';status:'running'|'completed'|'failed'|'waiting';
      started_at:string;completed_at?:string;elapsed_ms?:number}>} | null
  pipelinePhase?: 'premarket_l4'
  pipelineProgress?: { run_id?: string; run_date?: string; executions?: Record<string, Array<{phase:string;elapsed_ms:number;status:'completed'|'failed'|'blocked'|'waiting';started_at?:string|null;completed_at?:string}>>; phase: string; status: 'running'|'waiting'|'completed'|'failed'|'blocked'; started_at: string;
    phase_started_at: string; observed_at: string; execution_id: string;
    completed: Array<{phase:string;elapsed_ms:number;status:'completed'|'failed'|'blocked'|'waiting';started_at?:string|null;completed_at?:string}> } | null
  id: string
  name: string
  schedule: string
  cron: string
  group: 'pipeline_chain' | 'intraday' | 'weekly' | 'daily' | 'monthly'
  chainIndex?: number
  lastRun: string
  lastRunAt?: string | null
  lastRunBasis?: 'started' | 'updated'
  lastAttemptAt?: string | null
  lastAttemptStatus?: 'success' | 'error' | 'skipped' | 'triggered' | 'running' | 'none'
  lastEffectiveRunAt?: string | null
  lastEffectiveStatus?: 'success' | 'error' | 'skipped' | 'triggered' | 'running' | 'none'
  lastStatus: 'success' | 'failed' | 'blocked' | 'running' | 'skip' | 'waiting' | 'sleep'
  /** Set on a skip that stands in for work which should have run for real. */
  attentionReason?: string | null
  /** Screener waiting on the indicator finalizer: the stage it is at, or that it was cut off. */
  finalizerWait?: { text: string; interrupted: boolean } | null
  /** A watchdog with no receipt from inside today's open window. */
  missedWindow?: boolean
  statusScope?: 'today' | 'historical_replay' | 'schedule' | 'cadence_cycle' | 'durable_event'
  statusRunDate?: string | null
  lastDuration: string
  durationConcern?: 'expected_short' | 'suspicious_short' | null
  durationConcernReason?: string
  lastError?: string
  /** FE-SUMMARY-KV-LABELS：Worker 依 job 把 lastError 解析成的中文句；認不得時沒有此欄。 */
  lastErrorZh?: string
  runId?: string | null
  attemptId?: string | null
  attemptCount?: number | null
  recoveredFromStatus?: 'success' | 'failed' | 'blocked' | 'running' | 'skip' | 'waiting' | 'sleep' | null
  statusAuthority?: 'scheduler_kv' | 'durable_pipeline_stage' | 'scheduler_execution_ticket'
  displayNote?: string | null
  nextRun: string
  history7d: SchedulerHistoryCell[]
  rate7d: string
  summary: string
  /** FE-SUMMARY-KV-LABELS：Worker 依 job 把 summary 解析成的中文句；畫面優先顯示，沒有才退回 humanJobSummary(summary)。 */
  summaryZh?: string
  details?: string[]
  accounting: {
    schedulerJobId: string | null
    task: string
    physicalRoot: boolean
    desiredState: 'ENABLED' | 'PAUSED' | null
    accountingClass: 'mapped_dependency' | 'standalone_root' | 'unmapped_dependency' | 'internal_chain'
    dependencyReviewed: boolean
    ticketRequired: boolean
  }
  ticket: {
    ticketId: string | null
    physicalRootId: string | null
    logicalTask: string
    status: SchedulerJob['lastStatus']
    runDate: string | null
    authority: 'scheduler_kv' | 'durable_pipeline_stage' | 'scheduler_execution_ticket'
    durable: boolean
    missing: boolean
  }
  consolidation?: {
    task: string
    owner: 'gcp_scheduler' | 'worker_chain' | 'controller_chain' | 'manual_only'
    consolidationClass:
      | 'keep_scheduler'
      | 'merge_into_chain'
      | 'downstream_evidence'
      | 'manual_maintenance_candidate'
      | 'disable_candidate'
    currentFunction: string
    replacementOwner?: string
    upstream: string[]
    downstream: string[]
    requiredBeforeDisable: string[]
    operatorRisk: 'low' | 'medium' | 'high'
    recommendation: string
    suggestionZh?: string
  } | null
}

export type SchedulerStatus = {
  stats: {
    total: number
    active: number
    failed24h: number
    /** Watchdogs that missed today's window; shown with 24h Failed, not read by the deploy gate. */
    missed24h?: number
    successRate7d: number
    nextJob: string
    nextIn: string
  }
  jobs: SchedulerJob[]
  governance: {
    schemaVersion: string
    physicalRoots: number
    pausedPhysicalRoots: number
    retryEnabledPhysicalRoots: number
    uniqueLogicalTasks: number
    accountedLogicalTasks: number
    reviewedDependencies: number
    standaloneRoots: number
    unmappedDependencies: number
    internalLogicalSteps: number
    ticketContractRoots: number
    observedTicketRoots: number
    terminalTicketRoots: number
    runtimeTicketedJobs: number
    runtimeTicketMissingJobs: number
    durableTicketedJobs: number
    unmappedTasks: string[]
  }
  dag?: {
    lastRun: string
    totalDuration: number
    steps: Array<{ id?: string; name: string; duration: string; status: string; lastRun?: string; summary?: string }>
  }
  dagSteps?: Array<{ name: string; duration: string; status: string }>
}

export const schedulerApi = {
  status: () => get<SchedulerStatus>('/scheduler/status'),
}

export type DataQualityStatus = 'ok' | 'warn' | 'fail'

export type DataQualityCheck = {
  id: string
  label: string
  status: DataQualityStatus
  summary: string
  metrics?: Record<string, unknown>
}

export type DataQualityReport = {
  date: string
  generated_at: string
  overall: DataQualityStatus
  checks: DataQualityCheck[]
}

export type DeployGateReport = {
  date: string
  generated_at: string
  decision: 'PASS' | 'WARN' | 'BLOCK'
  status: DataQualityStatus
  checks: Array<{ id: string; status: DataQualityStatus; summary: string; metrics?: Record<string, unknown> }>
  data_quality: DataQualityReport
}

export const dataQualityApi = {
  // reuseRecent: a /obs poll accepts a report another request read in the last 30s.
  status: (date?: string, opts?: { reuseRecent?: boolean }) => {
    const params = new URLSearchParams()
    if (date) params.set('date', date)
    if (opts?.reuseRecent) params.set('cache', 'ui')
    const query = params.toString()
    return get<DataQualityReport>(`/admin/data-quality/status${query ? `?${query}` : ''}`)
  },
}

export type DashboardV4ChartPacket = {
  schemaVersion: 'dashboard-v4-chart-contract-v1'
  generatedAt: string
  chartLibrary: 'lightweight-charts'
  dataOwner: 'stockvision_owned'
  externalWidgetUrls: string[]
  stock: { id: number; symbol: string; name: string; market: string }
  panels: string[]
  series: {
    priceCandles: Array<{ time: string; open: number; high: number; low: number; close: number }>
    volumeHistogram: Array<{ time: string; value: number; color?: string }>
    modelMarkers: Array<{ time: string; position: 'aboveBar' | 'belowBar'; shape: 'arrowUp' | 'arrowDown' | 'circle'; color: string; text: string }>
    sectorFlow: Array<{ time: string; value: number; sector: string; classification: string; foreign_net: number | null; trust_net: number | null }>
  }
  lightweightChartsSpec: Record<string, unknown>
  regimeOverlay: Record<string, unknown> | null
  dataQuality: DataQualityReport | { overall: string; checks: unknown[] }
  finlabDiff: { mode: 'shadow_audit_only'; rows: Array<Record<string, unknown>>; empty: boolean }
  previewBlockedReasons: Array<{ status: string; reason: string; source: string; created_at: string }>
  sourceOwnership: Record<string, string>
}

export const dashboardV4Api = {
  stockChart: (stockId: number, opts?: { days?: number; date?: string }) => {
    const params = new URLSearchParams()
    if (opts?.days) params.set('days', String(opts.days))
    if (opts?.date) params.set('date', opts.date)
    const query = params.toString()
    return get<DashboardV4ChartPacket>(`/dashboard/v4/stocks/${stockId}/chart${query ? `?${query}` : ''}`)
  },
  pipelineMaturity: (date?: string) =>
    get<any>(`/dashboard/v4/pipeline/maturity${date ? `?date=${encodeURIComponent(date)}` : ''}`),
  /** 五日 EV 準不準：R33 候選池 Ê 對照 5 日後 pool-relative 實際（流程與策略頁）。 */
  pipelineEvCalibration: (opts?: ApiRequestOptions) =>
    get<import('./evCalibrationView').EvCalibrationPacket>('/dashboard/v4/pipeline/ev-calibration', opts),

}

export const deployGateApi = {
  // reuseRecent is for the /obs pill only; the CD gate calls the route without it and reads fresh.
  predeploy: (opts?: { date?: string; live?: boolean; reuseRecent?: boolean }) => {
    const params = new URLSearchParams()
    if (opts?.date) params.set('date', opts.date)
    if (opts?.live) params.set('live', '1')
    if (opts?.reuseRecent) params.set('cache', 'ui')
    const query = params.toString()
    return get<DeployGateReport>(`/admin/gate/predeploy${query ? `?${query}` : ''}`)
  },
}

export type ObservabilitySeverity = 'ok' | 'info' | 'warn' | 'error'
export type ObservabilityDomain =
  | 'scheduler'
  | 'data_quality'
  | 'deploy_gate'
  | 'model_pool'
  | 'validation'
  | 'adaptive_meta'
  | 'ml_threshold_policy'
  | 'owner_boundary'

export type ObservabilityEvent = {
  id: string
  ts: string
  severity: ObservabilitySeverity
  domain: ObservabilityDomain
  source: string
  status: string
  title: string
  summary: string
  owner: string
  impact: string
  next_action: string
  runbook?: string
  evidence: Record<string, unknown>
}

export type ObservabilityEventReport = {
  success: true
  version: 'obs-event-contract-v1'
  generated_at: string
  date: string
  overall: ObservabilitySeverity
  counts: Record<ObservabilitySeverity, number>
  events: ObservabilityEvent[]
  domains: Array<{
    domain: ObservabilityDomain
    owner: string
    severity: ObservabilitySeverity
    event_count: number
  }>
  owner_boundaries: Array<{
    owner: string
    responsibility: string
    source_of_truth: string
  }>
}

export type ObservabilityIncident = {
  id: string
  severity: ObservabilitySeverity
  status: 'open' | 'watch' | 'resolved'
  domain: ObservabilityDomain
  owner: string
  title: string
  root_cause: string
  impact: string
  first_seen?: string
  last_seen?: string
  affected_symbols: string[]
  run_ids: string[]
  next_action: string
  source_event_ids: string[]
  evidence: Record<string, unknown>
}

export type ObservabilityDrilldownReport = {
  success: true
  version: 'obs-drilldown-v1'
  generated_at: string
  date: string
  overall: ObservabilitySeverity
  incidents: ObservabilityIncident[]
  domain_summary: Array<{
    domain: ObservabilityDomain
    owner: string
    open_count: number
    worst_severity: ObservabilitySeverity
  }>
  operator_questions: Array<{
    question: string
    answer_path: string
  }>
}

export type StorageCapacitySnapshot = {
  success: true
  schema_version: 'storage-capacity-snapshot-v2'
  mode: 'read_only'
  generated_at: string
  d1: {
    count: number
    expected_count: number
    capacities: Array<{
      domain: string
      binding_name: string
      used_bytes: number
      max_bytes: number
      utilization_pct: number
      status: 'healthy' | 'warning' | 'drain' | 'critical'
      previous_observed_date: string | null
      growth_baseline_status: 'ready' | 'awaiting_post_cutover_observations'
      growth_baseline_after: string | null
      daily_growth_bytes: number | null
      projected_days_to_max: number | null
    }>
  }
  r2: {
    count: number
    binding_name: string
    tracked_object_count: number
    tracked_bytes: number
    utilization_pct: null
    capacity_basis: 'no_fixed_bucket_quota'
  }
  gcs: {
    count: number
    binding_name: string
    tracked_object_count: number
    tracked_bytes: number
    utilization_pct: null
    capacity_basis: 'manifest_distinct_component_uri'
  }
}

export const storageApi = {
  capacity: () => get<StorageCapacitySnapshot>('/admin/storage/capacity'),
}

export type ShadowEvidenceClock = {
  mechanism: 'shadow_a' | 'rfs_allocator' | 'execution_parity'
  label: string
  governance: 'comparison_only' | 'manual_only'
  auto_promote: false
  status: string
  latest_evidence_date: string | null
  sample_count: number | null
  distinct_dates: number
  supported_regimes: string[]
  coverage: number | null
  incumbent_delta: number | null
  confidence_bound: number | null
  blockers: string[]
  artifact_or_packet_checksum: string | null
  details: Record<string, unknown>
}

export type ShadowEvidenceClockReport = {
  success: true
  mode: 'read_only'
  schema_version: 'shadow-evidence-clocks-v1'
  generated_at: string
  clocks_are_independent: true
  production_effect: false
  clocks: ShadowEvidenceClock[]
}

export const observabilityApi = {
  evidenceClocks: () => get<ShadowEvidenceClockReport>('/admin/observability/evidence-clocks'),
  events: (opts?: { date?: string; live?: boolean; reuseRecent?: boolean }) => {
    const params = new URLSearchParams()
    if (opts?.date) params.set('date', opts.date)
    if (opts?.live) params.set('live', '1')
    if (opts?.reuseRecent) params.set('cache', 'ui')
    const query = params.toString()
    return get<ObservabilityEventReport>(`/admin/observability/events${query ? `?${query}` : ''}`)
  },
  drilldown: (opts?: { date?: string; live?: boolean }) => {
    const params = new URLSearchParams()
    if (opts?.date) params.set('date', opts.date)
    if (opts?.live) params.set('live', '1')
    const query = params.toString()
    return get<ObservabilityDrilldownReport>(`/admin/observability/drilldown${query ? `?${query}` : ''}`)
  },
  reviewGaPromotion: (body: { action: 'request' | 'approve' | 'reject'; level?: 'L3' | 'L4'; reason?: string }) =>
    post<any>('/admin/ga-promotion/review', body),
}

export type OpsRunbookReport = {
  success: true
  version: 'ops-runbook-v1'
  mode: 'read_only'
  rollback_playbook: Array<{
    id: string
    title: string
    owner: string
    command_hint: string
    mutation_requires_approval: boolean
  }>
  resource_cleanup: Array<{
    id: string
    title: string
    owner: string
    command_hint: string
    mutation_requires_approval: boolean
  }>
  disaster_drill: Array<{
    id: string
    title: string
    owner: string
    command_hint: string
    mutation_requires_approval: boolean
  }>
  release_gate: string[]
}

export type OpsResourceAuditReport = {
  success: true
  version: 'ops-resource-audit-v1'
  mode: 'read_only'
  generated_at: string
  items: Array<{
    id: string
    owner: string
    status: 'ok' | 'warn' | 'manual_required'
    summary: string
    metrics: Record<string, unknown>
    mutation_allowed: false
    next_action: string
  }>
}

export type DataDomainCutoverReadinessReport = {
  success: true
  schema_version: 'data-domain-cutover-readiness-v2'
  strict_enable_allowed: boolean
  active_domains: string[]
  strict_requested: boolean
  routing_contract_gates: Record<string, boolean>
  projection_contract_gates: Record<string, boolean>
  domains: Array<{
    domain: string
    data_ready: boolean
    cutover_ready: boolean
    blockers: string[]
    data_blockers: string[]
    contract_blockers: string[]
    owned_tables: number
    completed_tables: number
    parity_tables: number
    incomplete_tables: string[]
    parity_blocked_tables: string[]
    unresolved_route_tables: string[]
    pending_projection_events: number
    projection_error_events: number
    cutover_status: string
    aggregate_parity_checked_at: string | null
    required_parity_not_before: string | null
    routing_contract_ready: boolean
    projection_contract_ready: boolean
    cutover_probe_checked_at: string | null
    cutover_probe_epoch: number | null
    current_writer_epoch: number | null
    current_writer_state: string | null
  }>
}

export const opsApi = {
  runbook: () => get<OpsRunbookReport>('/admin/ops/runbook'),
  resourceAudit: () => get<OpsResourceAuditReport>('/admin/ops/resource-audit'),
  cutoverReadiness: (domain = 'learning') =>
    get<DataDomainCutoverReadinessReport>(`/admin/data-domains/cutover-readiness?domain=${encodeURIComponent(domain)}`),
}

export type StrategySpecStatus = 'candidate' | 'active' | 'retired'
export type StrategySpec = {
  id: string
  version: string
  name: string
  status: StrategySpecStatus
  owner: 'strategy'
  alphaBucket: string
  supportedRegimes: string[]
  thesis: string
  thresholds: Record<string, unknown>
  riskNotes: string[]
  validation: { ok: boolean; errors: string[] }
}

export type StrategyOwnerBoundary = {
  owner: string
  owns: string[]
  forbidden: string[]
}

export type StrategySpecsResponse = {
  success: boolean
  version: string
  mode: 'read_only'
  source?: 'registry' | 'default_fallback'
  specs: StrategySpec[]
  owner_boundaries: StrategyOwnerBoundary[]
}

export type StrategyDryRunResult = {
  specId: string
  valid: boolean
  errors: string[]
  sampleSize: number
  matched: number
  matchRate: number
}

export type StrategyDryRunResponse = {
  success: boolean
  mode: 'dry_run'
  date: string
  source: 'request_body' | 'daily_recommendations'
  candidate_count: number
  results: StrategyDryRunResult[]
}

export type StrategyEvidenceMetric =
  | 'residual_return_lcb90'
  | 'rank_ic'
  | 'max_drawdown'
  | 'turnover_after_cost'
  | 'regime_consistency'
  | 'false_breakout_rate'
  | 'tail_loss_cvar95'
  | 'time_to_reversion'
  | 'maximum_adverse_excursion'
  | 'downside_capture'
  | 'crowding_decay'
  | 'fundamental_revision_persistence'

export type StrategyEvidenceProfile = {
  schema_version: 'strategy-specific-evidence-profile-v1'
  strategy_id: string
  strategy_version: string
  strategy_status: StrategySpecStatus
  primary_horizon_days: number
  evaluation_horizon_days: number[]
  available_outcome_horizon_days: number[]
  supported_regimes: string[]
  required_metrics: StrategyEvidenceMetric[]
  outcome_contract_status: 'fixed_5d_available' | 'primary_horizon_shadow_available' | 'multi_horizon_pending'
  outcome_source: 'canonical_selection_labels_v4.residual_return_net' | 'canonical_selection_outcomes_v1.residual_return_net'
  production_authority: 'comparison_only' | 'formal_owner_input_ready' | 'formal_owner_input_active'
  metric_evidence?: Array<{
    metric: StrategyEvidenceMetric
    value: number | null
    status: 'ready' | 'insufficient_samples' | 'dependency_pending' | 'not_available' | 'not_materialized'
    sample_count: number
    mature_dates: number
    outcome_as_of_date: string | null
    definition_version: string | null
    evidence: Record<string, unknown>
  }>
  metric_completion?: {
    materialized: number
    ready: number
    total: number
  }
}

export type StrategyReadStaleMeta = {
  as_of: string
  reason: 'source_unavailable'
}

export type StrategyLabReadOptions = ApiRequestOptions & {
  fresh?: boolean
}

export type StrategyEvidenceLane = {
  lane_id: string
  label: string
  version: string | null
  status: string
  as_of_date: string | null
  production_effect: boolean
  authority:
    | 'pending_buy_and_strategy_weights'
    | 'comparison_only'
    | 'formal_owner'
    | 'formal_owner_input_pending_policy_closure'
  mature_dates?: number
  required_mature_dates?: number
  remaining_mature_dates?: number
  gate_results?: Record<string, unknown>
  horizon_coverage?: Array<{ horizon_days: number; outcome_rows: number | null }>
  ready_primary_profiles?: number
  metric_materialized_profiles?: number
  metric_ready_profiles?: number
  total_profiles?: number
  outcome_data_ready?: boolean
  production_integration_ready?: boolean
  latest_input_integration_ready?: boolean
  base_policy_version?: string | null
  base_policy_as_of_date?: string | null
  production_owner?: 'strategy-production-contribution-firewall-v3' | 'none_pending_strategy-production-contribution-firewall-v3'
  materialized_metrics?: string[]
  missing_required_metrics?: string[]
  integration_effect?: 'status_aware_owner_input_active' | 'status_aware_owner_input_ready'
  evidence_owner_snapshot?: Record<string, unknown>
  active_policy_evidence_owner?: Record<string, unknown>
  formal_policy_lineage?: StrategyFormalPolicyLineage | null
}

export type StrategyFormalPolicyLineage = {
  policy_id: string
  version: number | string
  status: string
  knowledge_cutoff_date: string | null
  strategy_weights: Record<string, number>
  positive_weight_count: number
  quarantined_strategy_ids: string[]
  candidate_ready_strategy_ids: string[]
  base_weight_source: string | null
  base_weight_run_id: string | null
  base_policy_version: string | null
  base_policy_as_of_date: string | null
  base_policy_run_id: string | null
  base_lifecycle_recommendations: StrategyAdaptivePolicyState['lifecycle_recommendations'] | null
  owner_strategy_decisions: Record<string, StrategyFormalOwnerDecision> | null
  evidence: Record<string, unknown> | null
  checksum: string | null
  created_at: string | null
}

export type StrategyFormalOwnerDecision = {
  primary_horizon_days: number
  performance_state: 'neutral_pending_calibration' | 'full' | 'cooldown'
  performance_reason: string
  negative_calibration_streak: number
  positive_calibration_streak: number
  multi_horizon_score: number | null
  weight_multiplier: number
  contribution_mode: 'full' | 'diversity_retention' | 'blocked'
}

export type StrategyEvidenceProfilesResponse = {
  success: boolean
  mode: 'read_only'
  source: 'registry' | 'default_fallback'
  schema_version: 'strategy-specific-evidence-profile-v1'
  runtime_strategy_count: number
  profile_count: number
  complete: boolean
  multi_horizon_authority: 'shadow_only' | 'formal_owner_input_ready' | 'formal_owner'
  multi_horizon_coverage: Array<{ horizon_days: number; outcome_rows: number | null }>
  coverage_source?: 'materialized_counts' | 'presence_probe'
  coverage_as_of?: string | null
  stale?: StrategyReadStaleMeta
  lanes: {
    formal: StrategyEvidenceLane
    threshold_route_shadow: StrategyEvidenceLane
    multi_horizon_formal: StrategyEvidenceLane
  }
  profiles: StrategyEvidenceProfile[]
}

export type StrategyLearningResponse = {
  success: boolean
  mode: 'read_only'
  version: string
  date: string
  stale?: StrategyReadStaleMeta
  spec_source: 'registry' | 'default_fallback'
  specs: Array<Omit<StrategySpec, 'validation'> & {
    validation?: StrategySpec['validation']
    learning: {
      evidence_available: boolean
      reward_owner: 'selection_edge_v4' | 's12_execution_replay_v3_net'
      reward_unit: 'return_fraction' | 'r_multiple'
      reward_cost_basis: 'net_after_roundtrip_cost'
      horizon_days?: number
      decisions: number
      evaluable_decisions: number
      unavailable_decisions: number
      matched: number
      match_rate: number | null
      today_decisions: number
      today_evaluable_decisions: number
      today_unavailable_decisions: number
      latest_unavailable_reason_date: string | null
      latest_unavailable_reasons: Array<{ reason: string; count: number }>
      today_matched: number
      rolling_decisions: number
      rolling_evaluable_decisions: number
      rolling_unavailable_decisions: number
      rolling_matched: number
      rolling_match_rate: number | null
      rolling_sessions: number
      samples: number
      hit_rate: number | null
      avg_return_pct: number | null
      max_drawdown_pct: number | null
      rolling_samples: number
      rolling_hit_rate: number | null
      rolling_avg_return_pct: number | null
      rolling_max_drawdown_pct: number | null
      rolling_reward_dates: number
      rolling_date_return_mean: number | null
      rolling_date_return_lcb90: number | null
      rolling_daily_series?: Array<{ date: string; date_return: number; samples: number; hits: number }>
      latest_decision_date: string | null
      latest_reward_date: string | null
      first_decision_date: string | null
      first_matched_date: string | null
      mature_label_max_date: string | null
      reward_state: 'ready' | 'pending_maturity' | 'no_matches' | 'reward_join_missing' | 'unavailable'
      reward_status_reason: string
      status: 'learning' | 'pending_maturity' | 'no_matches' | 'reward_join_missing' | 'no_decisions' | 'unavailable'
    }
  }>
  rolling_window?: { sessions: number; start_date: string | null; end_date: string }
  promotion_gate: StrategyPromotionGate[]
  replacement_gate: StrategyReplacementGateSummary
  policy_state_preview: StrategyAdaptivePolicyState
  decision_evidence_health?: {
    requested_date: string
    requested_date_status: 'ready' | 'pending'
    latest_record_date: string | null
    latest_valid_date: string | null
    latest_record_status: 'valid' | 'invalid' | 'missing'
    canonical_producer_run_id: string | null
    expected_rows: number
    matrix_rows: number
    decision_rows: number
    matrix_evaluable_rows: number
    decision_evaluable_rows: number
    mismatch_rows: number
    reason: string
  }
}

export type StrategyPromotionGate = {
  strategy_id: string
  strategy_version: string
  strategy_status: StrategySpecStatus
  alpha_bucket: string
  current_stage?: 'candidate_evidence' | 'active' | 'retired'
  recommended_stage?: 'candidate_evidence' | 'active' | 'retired'
  decision: 'not_ready' | 'candidate_ready' | 'active_monitor' | 'active_cooldown'
  recommended_next_status: 'candidate' | 'active'
  requires_wei_approval: boolean
  l3_requires_wei_approval?: boolean
  production_effect: false
  allocation_eligible: boolean
  gate_policy: 'candidate_evidence_then_atomic_replacement_v7' | 'original_paired_daily_nav'
  gate_role: 'atomic_replacement_to_active' | 'incumbent_monitoring' | 'non_selection_owner_monitoring'
  hard_gate_metrics: string[]
  diagnostic_only_metrics: string[]
  activation_gate: {
    policy_version: string
    required: boolean
    status: 'not_applicable' | 'evidence_pending' | 'prefilter_failed' | 'not_evaluated' | 'proposed' | 'rejected' | 'accepted' | 'nav_review'
    run_id: string | null
    decision_id: string | null
    applicability_reason: string | null
  }
  missing_evidence: string[]
  thresholds: {
    min_evaluable_decisions: number
    min_reward_samples: number
    min_mature_dates: number
  }
  evidence: {
    decisions: number
    total_decisions: number
    evaluable_decisions: number
    unavailable_decisions: number
    matched: number
    match_rate: number | null
    samples: number
    hit_rate: number | null
    avg_return_pct: number | null
    max_drawdown_pct: number | null
    mature_dates: number
    date_return_lcb90: number | null
    lifetime_decisions: number
  }
}

export type StrategyReplacementDecisionSummary = {
  decision_id: string
  run_id: string
  as_of_date: string
  candidate_strategy_id: string
  candidate_strategy_version: string
  replaced_strategy_id: string
  replaced_strategy_version: string
  candidate_family_id: string
  incumbent_family_id: string | null
  replacement_scope: 'same_family' | 'cross_family' | null
  status: 'proposed' | 'accepted' | 'rejected'
  paired_dates: number
  paired_delta_mean: number | null
  paired_delta_lcb90: number | null
  statistical_policy_version: string | null
  hac_lag: number | null
  effective_paired_dates: number | null
  paired_delta_hac_standard_error: number | null
  paired_delta_lcb95_hac: number | null
  paired_delta_one_sided_p_value: number | null
  paired_delta_power_at_minimum_economic_delta: number | null
  minimum_economic_delta: number | null
  candidate_absolute_cost_net_mean: number | null
  candidate_absolute_effective_dates: number | null
  candidate_absolute_hac_standard_error: number | null
  candidate_absolute_cost_net_lcb95_hac: number | null
  holm_family_size: number | null
  holm_rank: number | null
  holm_local_alpha: number | null
  holm_adjusted_p_value: number | null
  holm_rejected: boolean | null
  candidate_max_drawdown: number | null
  incumbent_max_drawdown: number | null
  candidate_turnover: number | null
  incumbent_turnover: number | null
  return_correlation: number | null
  rejection_reasons: string[]
  promotion_allowed: boolean
}

export type StrategyReplacementCandidatePrefilterSummary = {
  strategy_id: string
  strategy_version: string
  evidence_status: 'ready' | 'missing' | 'not_applicable'
  applicability_reason: string | null
  observation_dates: number | null
  candidate_observations: number | null
  marginal_edge_mean: number | null
  marginal_edge_lcb90: number | null
  absolute_hit_return_mean: number | null
  production_eligible: boolean | null
  production_weight_raw: number | null
}

export type StrategyReplacementGateSummary = {
  replacement_owner?: 'original_paired_daily_nav' | 'legacy_atomic_v7' | 'unavailable'
  policy: {
    schema_version: string
    policy_version: string
    outcome_horizon_trading_days: number
    dependence_adjustment: 'newey_west_bartlett'
    hac_lag: number
    candidate_prefilter_min_observation_dates: number
    candidate_prefilter_min_marginal_edge_lcb90_exclusive: number
    candidate_prefilter_min_absolute_hit_return_mean_exclusive: number
    min_paired_dates: number
    min_effective_paired_dates: number
    min_paired_delta_lcb95_hac_exclusive: number
    minimum_economic_paired_delta: number
    min_power_at_minimum_economic_delta: number
    multiple_testing: 'holm_bonferroni'
    familywise_alpha: number
    min_candidate_absolute_cost_net_mean_exclusive: number
    min_candidate_absolute_cost_net_lcb95_hac_exclusive: number
    min_final_portfolio_absolute_cost_net_lcb95_hac_exclusive: number
    max_drawdown_degradation: number
    max_turnover_increase: number
    max_duplicate_return_correlation: number
    requires_full_portfolio_gates: true
    replacement_mode: 'atomic_one_in_one_out'
    outcome: 'sector_or_market_neutral_cost_net_return'
  }
  evidence_status: 'ready' | 'pending' | 'unavailable'
  status_reason: string
  latest_run: {
    run_id: string
    as_of_date: string
    status: 'shadow' | 'promoted' | 'failed'
    strategy_count: number
    eligible_strategy_count: number
    sample_dates: number
    created_at: string
    candidate_portfolio: {
      dates: number | null
      residual_mean: number | null
      residual_lcb90: number | null
      absolute_mean: number | null
      absolute_effective_dates: number | null
      absolute_hac_standard_error: number | null
      absolute_lcb95_hac: number | null
    }
    champion_comparison: {
      champion_run_id: string | null
      paired_dates: number | null
      hac_lag: number | null
      effective_paired_dates: number | null
      paired_residual_delta_mean: number | null
      paired_residual_delta_lcb90_iid_diagnostic_only: number | null
      paired_residual_delta_hac_standard_error: number | null
      paired_residual_delta_lcb95_hac: number | null
      paired_residual_delta_one_sided_p_value: number | null
      power_at_minimum_economic_delta: number | null
      minimum_economic_delta: number | null
    }
    production_owner_count_before: number | null
    production_owner_count_after: number | null
    serving_owner_coverage_complete: boolean | null
    portfolio_risk: {
      baseline_max_drawdown: number | null
      final_max_drawdown: number | null
      baseline_turnover: number | null
      final_turnover: number | null
      return_correlation: number | null
      correlation_pass: boolean | null
      turnover_pass: boolean | null
    }
    promotion_gates: Record<string, boolean | number | string | string[] | null>
  } | null
  candidate_prefilters: StrategyReplacementCandidatePrefilterSummary[]
  decisions: StrategyReplacementDecisionSummary[]
}

export type StrategyAdaptivePolicyState = {
  policy_id: string
  version: string
  status: 'shadow' | 'candidate' | 'active' | 'retired'
  strategy_weights: Record<string, number>
  threshold_deltas: Record<string, Record<string, number>>
  lifecycle_recommendations: Record<string, {
    current_status: StrategySpecStatus
      recommended_status: 'shadow' | 'candidate' | 'active'
    decision: 'not_ready' | 'candidate_ready' | 'active_monitor' | 'active_cooldown'
    production_weight: number
      automatic_effect: 'weight_only' | 'weight_and_threshold_only'
    reasons: string[]
  }>
  evidence: {
    version: string
    date: string
    source: 'strategy_reward_ledger'
    production_effect: boolean
    requires_approval_to_activate: boolean
    threshold_owner: 'adaptive_strategy_policy'
    pit_rule: 'knowledge_cutoff_lt_signal_date'
    weight_semantics: 'relative_pending_buy_gate_share_not_capital_allocation'
    selection_participation_semantics: 'all_non_retired_strategies_single_evaluation_stream'
    eligible_strategy_count: number
    missing_evidence: Record<string, string[]>
  }
  updated_at: string
}

export type ResearchExperiment = {
  id: string
  version: string
  status: string
  hypothesis: string
  source_refs: string[]
  strategy_spec_ids: string[]
  data_slice: Record<string, unknown>
  metrics: string[]
  follow_up: string[]
  approval_gate: Record<string, boolean>
  created_at: string
  updated_at: string
  review_packet?: string
  evaluation_plan?: {
    experiment_id: string
    mode: 'dry_run_only'
    hypothesis: string
    warnings: string[]
    blocked_capabilities: string[]
    steps: Array<{
      id: string
      kind: string
      controller_endpoint: string | null
      method: 'POST'
      body: Record<string, unknown>
      mutation_allowed: false
      gate_decision: 'ALLOW' | 'REQUIRE_APPROVAL' | 'BLOCK'
      execution_ready: boolean
      block_reason?: string
    }>
  }
}

export type ResearchEvaluationRunResponse = {
  success: boolean
  mode: 'dry_run_execution'
  experiment?: ResearchExperiment
  report: {
    success: boolean
    mode: 'dry_run_execution'
    experiment_id: string
    verdict: 'ready_for_review' | 'needs_attention'
    review_packet: string
    results: Array<{
      step_id: string
      kind: string
      endpoint: string | null
      status: 'ok' | 'skipped' | 'error'
      response?: unknown
      reason?: string
    }>
  }
}

export type ResearchEvaluationRunsResponse = {
  success: boolean
  mode: 'read_only'
  experiment_id: string
  runs: Array<ResearchEvaluationRunResponse['report'] & {
    id: string
    created_at: string
  }>
}

export type ResearchExperimentsResponse = {
  success: boolean
  mode: 'read_only'
  experiments: ResearchExperiment[]
  meta_learning_tracks?: Array<{
    id: 'LinUCB' | 'NeuralUCB' | 'NeuralTS' | 'OnlinePortfolioBandit' | 'NeuCB'
    stage: 'production_baseline' | 'shadow_challenger' | 'strategy_research' | 'research_only'
    role: string
    learning_targets: string[]
    required_evidence: string[]
    decision_queue_status:
      | 'production_baseline_needs_evidence'
      | 'run_shadow'
      | 'needs_experiment_registry'
      | 'research_only'
    can_influence_production: boolean
    can_vote_alpha: false
    next_action: string
    registered_experiment_ids: string[]
    experiment_template: {
      hypothesis: string
      sourceRefs: string[]
      strategySpecIds: string[]
      dataSlice: Record<string, unknown>
      metrics: string[]
      followUp: string[]
    }
  }>
  meta_learning_evidence_matrix?: Array<{
    id: 'LinUCB' | 'NeuralUCB' | 'NeuralTS' | 'OnlinePortfolioBandit' | 'NeuCB'
    stage: 'production_baseline' | 'shadow_challenger' | 'strategy_research' | 'research_only'
    decision_queue_status: string
    evidence_status: 'ready' | 'partial' | 'missing'
    reward_ledger_status: 'ready' | 'missing' | 'not_applicable'
    shadow_status: 'ready' | 'partial' | 'missing' | 'not_applicable'
    registered_experiment_count: number
    samples: number
    latest_evidence_at: string | null
    next_action: string
    missing_evidence: string[]
  }>
  meta_learning_decision_packet?: string
}

export type ModelUpgradeResearchStatusRow = {
  candidate_id: string
  stage: 'production_slot_member' | 'l2_feature_sidecar_member' | 'production_artifact_required' | 'shadow_challenger' | 'benchmark_only' | 'meta_optimizer' | 'state_space_overlay'
  family: string
  role: string
  registry_status: 'track_only' | 'experiment_missing' | 'evaluation_pending' | 'needs_attention' | 'ready_for_review' | 'approved_for_patch' | 'rejected'
  registered_experiment_ids: string[]
  latest_experiment_id: string | null
  latest_experiment_status: string | null
  latest_evaluation_verdict: 'ready_for_review' | 'needs_attention' | null
  latest_evaluation_at: string | null
  latest_patch_handoff_id: string | null
  latest_patch_handoff_at: string | null
  latest_artifact_intent_id: string | null
  latest_artifact_intent_status: 'blocked_missing_artifact' | 'ready_for_registry_preflight' | null
  artifact_intent_missing_fields: string[]
  registry_preflight_ready: boolean
  requires_experiment_registry: boolean
  can_predict: boolean
  can_vote: boolean
  production_effect: false
  next_action: string
  missing_evidence: string[]
}

export type ModelUpgradeResearchStatusResponse = {
  success: true
  mode: 'read_only'
  version: string
  candidates: ModelUpgradeResearchStatusRow[]
}

export type ModelUpgradeEvaluationRunResponse = {
  success: true
  mode: 'dry_run_execution'
  version: string
  production_effect: false
  seeded: { created: string[]; existing: string[]; total: number } | null
  requested_candidates: string[]
  runs: Array<{
    candidate_id: string
    experiment_id: string
    stage: ModelUpgradeResearchStatusRow['stage']
    verdict: 'ready_for_review' | 'needs_attention'
    status_after: string
    stored_id: string
    ok_steps: number
    skipped_steps: number
    error_steps: number
  }>
  status: ModelUpgradeResearchStatusResponse
  blocked_capabilities: string[]
  note?: string
}

export type ResearchPatchHandoff = {
  id: string
  version: string
  mode: 'metadata_only'
  experiment_id: string
  experiment_status: ResearchExperiment['status']
  created_at: string
  reviewer: string
  reason: string | null
  production_effect: false
  can_write_model_artifact_registry: false
  artifact_bridge: {
    candidate_type: 'model_family_shadow' | 'research_benchmark' | 'strategy_patch'
    candidate_ids: string[]
    requires_external_artifact: boolean
    target_registry: 'model_artifact_registry' | 'strategy_spec_registry'
  }
  implementation_plan: string[]
  validation_plan: string[]
  latest_evaluation: {
    id: string
    created_at: string
    verdict: 'ready_for_review' | 'needs_attention'
    review_packet: string
  } | null
  blocked_capabilities: string[]
}

export type ResearchPatchHandoffsResponse = {
  success: boolean
  mode: 'read_only'
  experiment_id: string
  handoffs: ResearchPatchHandoff[]
}

export type ResearchArtifactIntent = {
  id: string
  version: string
  mode: 'metadata_only'
  experiment_id: string
  handoff_id: string
  status: 'blocked_missing_artifact' | 'ready_for_registry_preflight'
  created_at: string
  reviewer: string
  reason: string | null
  production_effect: false
  target_registry: 'model_artifact_registry'
  registry_candidate: {
    artifact_id: string
    model_name: string
    version: string
    candidate_type: 'model_family_shadow' | 'research_benchmark'
    state: 'registered'
    artifact_path: string | null
    metadata_path: string | null
    training_manifest_path: string | null
    feature_policy_version: string | null
    checksum: string | null
    source_run_date: string
    approval_state: 'required'
    promotion_decision: 'not_evaluated'
  }
  preflight: {
    can_write_registry: false
    ready_for_manual_registry_write: boolean
    missing_fields: string[]
    blockers: string[]
    required_manual_steps: string[]
  }
  blocked_capabilities: string[]
}

export type ResearchArtifactIntentsResponse = {
  success: boolean
  mode: 'read_only'
  experiment_id: string
  intents: ResearchArtifactIntent[]
}

export type ResearchGateResult = {
  decision: 'ALLOW' | 'REQUIRE_APPROVAL' | 'BLOCK'
  action: string
  reason: string
  allowed_next_steps: string[]
  blocked_capabilities: string[]
}

export type ResearchGateResponse = {
  success: boolean
  mode: 'read_only'
  gate: ResearchGateResult
}

export const strategyLabApi = {
  specs: (options?: ApiRequestOptions) => get<StrategySpecsResponse>(buildStrategyReadPath('/admin/strategy/specs'), options),
  evidenceProfiles: (options?: StrategyLabReadOptions) => { const { fresh, ...reqOpts } = options ?? {}; return get<StrategyEvidenceProfilesResponse>(buildStrategyReadPath('/admin/strategy/evidence-profiles', { fresh }), reqOpts) },
  dryRun: (date?: string) => post<StrategyDryRunResponse>(`/admin/strategy/dry-run${date ? `?date=${date}` : ''}`),
  learning: (date?: string, options?: StrategyLabReadOptions) => { const { fresh, ...reqOpts } = options ?? {}; return get<StrategyLearningResponse>(buildStrategyReadPath('/admin/strategy/learning', { date, fresh }), reqOpts) },
  experiments: () => get<ResearchExperimentsResponse>('/admin/research/experiments'),
  modelUpgradeStatus: () => get<ModelUpgradeResearchStatusResponse>('/admin/research/model-upgrade/status'),
  seedModelUpgradeRegistry: (body?: { dry_run?: boolean; confirm?: boolean }) => req<any>(
    'POST',
    '/admin/research/model-upgrade/seed',
    { ...body, dry_run: body?.dry_run ?? false },
    body?.confirm !== false ? { 'X-Confirm-Research': 'true' } : undefined,
  ),
  runModelUpgradeEvaluations: (body?: { candidate_ids?: string[]; limit?: number; dry_run?: boolean; seed_missing?: boolean; include_ready?: boolean; confirm?: boolean }) => req<ModelUpgradeEvaluationRunResponse>(
    'POST',
    '/admin/research/model-upgrade/evaluation-run',
    { ...body, dry_run: body?.dry_run ?? true, seed_missing: body?.seed_missing ?? true },
    body?.confirm !== false ? { 'X-Confirm-Research': 'true' } : undefined,
  ),
  updateExperimentStatus: (id: string, body: { status: 'running' | 'review_ready' | 'approved_for_shadow' | 'needs_more_evidence' | 'paper_active_requested' | 'approved_for_patch' | 'rejected' | 'archived'; reason?: string; confirm?: boolean }) => req<{ success: boolean; mode: 'metadata_only'; experiment: ResearchExperiment; production_effect: false; blocked_capabilities: string[] }>(
    'POST',
    `/admin/research/experiments/${encodeURIComponent(id)}/status`,
    { status: body.status, reason: body.reason },
    body.confirm !== false ? { 'X-Confirm-Research': 'true' } : undefined,
  ),
  createPatchHandoff: (id: string, body?: { reviewer?: string; reason?: string; dry_run?: boolean; confirm?: boolean }) => req<{ success: boolean; mode: 'metadata_only'; handoff: ResearchPatchHandoff; production_effect: false; note?: string }>(
    'POST',
    `/admin/research/experiments/${encodeURIComponent(id)}/patch-handoff`,
    { reviewer: body?.reviewer ?? 'Wei', reason: body?.reason, dry_run: body?.dry_run ?? true },
    body?.confirm !== false ? { 'X-Confirm-Research': 'true' } : undefined,
  ),
  patchHandoffs: (id: string) => get<ResearchPatchHandoffsResponse>(
    `/admin/research/experiments/${encodeURIComponent(id)}/patch-handoffs`,
  ),
  createArtifactIntent: (id: string, body?: {
    model_name?: string
    artifact_version?: string
    artifact_path?: string
    metadata_path?: string
    training_manifest_path?: string
    feature_policy_version?: string
    checksum?: string
    reviewer?: string
    reason?: string
    dry_run?: boolean
    confirm?: boolean
  }) => req<{ success: boolean; mode: 'metadata_only'; intent: ResearchArtifactIntent; production_effect: false; note?: string }>(
    'POST',
    `/admin/research/experiments/${encodeURIComponent(id)}/artifact-intent`,
    {
      model_name: body?.model_name,
      artifact_version: body?.artifact_version,
      artifact_path: body?.artifact_path,
      metadata_path: body?.metadata_path,
      training_manifest_path: body?.training_manifest_path,
      feature_policy_version: body?.feature_policy_version,
      checksum: body?.checksum,
      reviewer: body?.reviewer ?? 'Wei',
      reason: body?.reason,
      dry_run: body?.dry_run ?? true,
    },
    body?.confirm !== false ? { 'X-Confirm-Research': 'true' } : undefined,
  ),
  artifactIntents: (id: string) => get<ResearchArtifactIntentsResponse>(
    `/admin/research/experiments/${encodeURIComponent(id)}/artifact-intents`,
  ),
  gate: (action: string, opts?: { dryRun?: boolean }) => post<ResearchGateResponse>('/admin/research/gate', { action, dryRun: opts?.dryRun }),
  createExperiment: (body: {
    hypothesis: string
    sourceRefs?: string[]
    strategySpecIds?: string[]
    metrics?: string[]
    followUp?: string[]
    dataSlice?: Record<string, unknown>
    status?: string
    id?: string
    dry_run?: boolean
    confirm?: boolean
    }) => req<{ success: boolean; mode: 'dry_run' | 'persisted'; experiment: ResearchExperiment; review_packet: string; hint?: string }>(
      'POST',
      '/admin/research/experiments',
      body,
      body.confirm ? { 'X-Confirm-Research': 'true' } : undefined,
    ),
  runEvaluationPlan: (id: string) => post<ResearchEvaluationRunResponse>(
    `/admin/research/experiments/${encodeURIComponent(id)}/evaluation-plan/run`,
    { dry_run: true },
  ),
  evaluationRuns: (id: string) => get<ResearchEvaluationRunsResponse>(
    `/admin/research/experiments/${encodeURIComponent(id)}/evaluation-runs`,
  ),
  refreshLinucbRewardLedger: (body?: { start_date?: string; end_date?: string; limit?: number; dry_run?: boolean; confirm?: boolean }) => req<any>(
    'POST',
    '/admin/meta-learning/linucb/reward-ledger/refresh',
    { ...body, dry_run: body?.dry_run ?? false },
    body?.confirm !== false ? { 'X-Confirm-Meta-Learning': 'true' } : undefined,
  ),
  runNeuralShadow: (body: { policy_id: 'NeuralUCB' | 'NeuralTS' | 'NeuCB'; start_date?: string; end_date?: string; limit?: number; dry_run?: boolean; confirm?: boolean }) => req<any>(
    'POST',
    '/admin/meta-learning/neural-shadow/run',
    { ...body, dry_run: body.dry_run ?? false },
    body.confirm !== false ? { 'X-Confirm-Meta-Learning': 'true' } : undefined,
  ),
}

export type ModelPoolLifecycleDiagnosis = {
  status?: string
  reason?: string
  blockers?: string[]
  coverage?: number | null
  sample_count?: number
  root_cause?: string | null
  error?: string | null
  metadata_feature_count?: number | null
}

export type ModelPoolLineageModel = {
  status?: string
  model_slot_status?: string
  serving_eligible?: boolean
  version?: string
  balance_family?: string
  model_type?: string
  gcs_path?: string
  artifact_uri?: string
  metadata_path?: string
  metadata_exists?: boolean
  metadata?: Record<string, unknown> | null
  serving_owner?: string | null
  serving_artifact_id?: string | null
  serving_block_reason?: string | null
  target_semantic_version?: string | null
  offline_gate_decision?: string | null
  live_gate_status?: string | null
  serving_ic_prior?: number | null
  serving_ic_source?: string | null
  rolling_ic?: number | null
  weekly_ic?: number[]
  ic_4w_avg?: number | null
  last_ic_status?: string | null
  last_ic_root_cause?: string | null
  last_ic_sample_count?: number
  last_ic_diagnostics?: Record<string, number>
  last_ic_score_sources?: Record<string, number>
  last_ic_by_segment?: Record<string, Record<string, unknown>>
  last_ic_error?: string | null
  lifecycle_diagnosis?: ModelPoolLifecycleDiagnosis
  consecutive_negative_weeks?: number
  challenger?: {
    version?: string
    status?: string
    gcs_path?: string
    metadata_path?: string
    metadata_exists?: boolean
    metadata?: Record<string, unknown> | null
    artifact_evidence?: {
      status?: string
      oos_ic?: number | null
      daily_ic_count?: number
      val_dir_accuracy?: number | null
      feature_policy?: unknown
      dataset_snapshot?: unknown
      reason?: string
    } | null
    shadow_since?: string
    rolling_ic?: number | null
    weekly_ic?: number[]
    ic_4w_avg?: number | null
    last_ic_status?: string | null
    last_ic_root_cause?: string | null
    last_ic_sample_count?: number
    last_ic_diagnostics?: Record<string, number>
    last_ic_score_sources?: Record<string, number>
    last_ic_by_segment?: Record<string, Record<string, unknown>>
    last_ic_error?: string | null
    lifecycle_diagnosis?: ModelPoolLifecycleDiagnosis
  } | null
}

export type ModelPoolStateOverlay = {
  status?: string
  version?: string
  model_type?: string
  balance_family?: string
  role?: string
  gcs_path?: string
  note?: string
}

export type ModelPoolLineage = {
  status: string
  schema_version?: string
  last_updated?: string
  source_of_truth?: string
  compat_shape?: string
  production_reader?: string
  models: Record<string, ModelPoolLineageModel>
  state_overlays?: Record<string, ModelPoolStateOverlay>
  meta_optimizers?: Record<string, Record<string, unknown>>
  error?: string
}

export type ModelArtifactRegistryRow = {
  artifact_id: string
  model_name: string
  version: string
  candidate_type: 'oof_full_fit_release' | 'manual_hotfix' | 'model_family_shadow' | 'research_benchmark' | 'timesfm_l175_l2_feature_release' | 'unknown' | string
  state: string
  artifact_path?: string | null
  metadata_path?: string | null
  training_run_id?: string | null
  training_manifest_path?: string | null
  trained_from_snapshot?: string | null
  evaluation_baseline_version?: string | null
  final_compared_to?: string | null
  feature_policy_version?: string | null
  checksum?: string | null
  source_run_date?: string | null
  offline_gate_status?: string
  offline_gate_decision?: string
  offline_gate_failed_gates?: string[] | string
  offline_evidence_json?: Record<string, unknown> | string
  live_gate_status?: string
  live_evidence_json?: Record<string, unknown> | string
  promotion_decision?: string
  approval_state?: string
  updated_at?: string
  created_at?: string
}

export type ModelArtifactCompare = {
  schema_version?: string
  primary_metric?: string
  candidate_version?: string | null
  current_champion_version?: string | null
  champion_artifact_id?: string | null
  candidate_oos_ic?: number | null
  champion_oos_ic?: number | null
  oos_ic_delta?: number | null
  metric_status?: string | null
  final_compared_to?: string | null
  next_action?: string | null
}

export type ModelArtifactActionContext = {
  root_cause: string
  impact: string
  next_action: string
  affected_downstream?: string[]
  scheduler_dependency?: string[]
  evidence_status?: string
  failed_gates?: string[]
  metrics?: Record<string, unknown>
  selection_slot?: string | null
  blockers?: Array<{ code: string; label: string; next_action: string; severity?: string }>
}

export type ModelArtifactRegistryResponse = {
  status: string
  source_of_truth: string
  count: number
  artifacts: ModelArtifactRegistryRow[]
}

export type ModelArtifactSuppressedRow = {
  artifact_id?: string | null
  model_name: string
  candidate_version?: string | null
  candidate_type: string
  superseded_by?: string | null
  reason: string
  artifact_compare?: ModelArtifactCompare
  action_context?: ModelArtifactActionContext
}

export type ModelArtifactSelectionResponse = {
  status: string
  source_of_truth: string
  selection_policy: string
  suppressed_count?: number
  suppressed?: ModelArtifactSuppressedRow[]
  models: Record<string, {
    oof_full_fit_release_candidate?: ModelArtifactRegistryRow | null
    latest_oof_full_fit_release_artifact?: ModelArtifactRegistryRow | null
    serving_release_artifact?: ModelArtifactRegistryRow | null
    archive_candidates: string[]
    superseded_candidates?: string[]
    action_context?: {
      oof_full_fit_release_candidate?: ModelArtifactActionContext
    }
    policy: Record<string, unknown>
  }>
}

export type ModelArtifactPromotionQueueResponse = {
  status: string
  source_of_truth: string
  promotion_owner: string
  count: number
  suppressed_count?: number
  suppressed?: ModelArtifactSuppressedRow[]
  queue: Array<{
    artifact_id?: string | null
    model_name: string
    candidate_version?: string | null
    candidate_type: string
    state: string
    offline_gate_decision?: string | null
    live_gate_status?: string | null
    evaluation_baseline_version?: string | null
    final_compared_to?: string | null
    current_champion_version?: string | null
    promotion_decision: string
    approval_required: boolean
    next_action: string
    blockers?: Array<{ code: string; label: string; next_action: string; severity?: string }>
    blocker_codes?: string[]
    artifact_compare?: ModelArtifactCompare
    action_context?: ModelArtifactActionContext
  }>
}

export type ModelArtifactPromotionControllerRequest = {
  artifact_id: string
  confirm?: boolean
  approved?: boolean
  approved_by?: string
  reason?: string
  manual_override?: boolean
}

export type ModelArtifactPromotionControllerResponse = {
  status: string
  promotion_owner?: string
  artifact_id?: string
  model_name?: string
  candidate_version?: string
  decision?: string
  can_promote?: boolean
  approval_required?: boolean
  approval_state?: string
  target_state?: string
  final_compared_to?: string | null
  next_action?: string
  evidence?: Record<string, unknown>
  errors?: string[]
  note?: string
}

export type EnsembleQualifications = {
  schema_version: string
  promotion_scope: 'ranking'
  ranking: { decision: string; blockers: string[] }
  calibration: { decision: string; scope: string; probability_status: string; blockers: string[] }
  directional: {
    decision: string
    allowed_signals: string[]
    signals: Record<string, { decision: string; blockers: string[]; reachable: boolean | null; rows: number | null; dates: number | null }>
  }
}

export type Active8ServingBundleReadModel = {
  status: string
  production_effect: boolean
  artifact_id?: string | null
  cohort_id?: string | null
  training_run_id?: string | null
  promoted_at?: string | null
  selected_models: string[]
  model_order?: string[]
  adoption_basis?: 'committed_paired_nav' | 'paper_experiment_unproven'
  nav_decision_checksum?: string
  qualifications?: EnsembleQualifications
  base_artifacts: Record<string, {
    artifact_id?: string | null
    version?: string | null
    checksum?: string | null
  }>
  /** Paper admission: every observation model the controller serves (superset of selected_models). */
  serving_artifacts?: Record<string, {
    artifact_id?: string | null
    version?: string | null
    checksum?: string | null
  }>
  blockers: string[]
  latest_validation_attempt?: {
    attempt_id?: string | null
    cohort_id?: string | null
    training_run_id?: string | null
    knowledge_cutoff_date?: string | null
    validation_decision?: 'FAIL'
    validation?: {
      rank_ic_equal_date_market_mean?: number | null
      rank_ic_equal_date_market_lcb90?: number | null
      top_bottom_net_return_spread?: number | null
      top_bottom_net_return_spread_lcb90?: number | null
      validation_dates?: number | null
      validation_start_date?: string | null
      validation_end_date?: string | null
      failed_gates?: string[]
    }
    production_effect?: false
  } | null
}

export type ModelChampionPointersResponse = {
  status: string
  source_of_truth: string
  target_source_of_truth: string
  production_reader: string
  migration_ready: boolean
  ready_count: number
  model_count: number
  models: Record<string, {
    serving_version?: string | null
    d1_pointer_version?: string | null
    d1_pointer_artifact_id?: string | null
    artifact_link_status?: string | null
    readiness: string
    next_action: string
    serving_artifact_id?: string | null
    serving_checksum?: string | null
  }>
  active8_bundle: Active8ServingBundleReadModel
  pointers: Array<{
    model_name: string
    champion_version?: string | null
    champion_artifact_id?: string | null
    authority: 'legacy_rollback_audit_only'
    artifact?: ModelArtifactRegistryRow | null
  }>
}

export type ModelPoolOverview = {
  status: string
  generated_at: string
  bundle_artifact_id?: string | null
  cohort_id?: string | null
  knowledge_cutoff_date?: string | null
  rank_coefficients: Record<string, number>
  validation: {
    decision?: string | null
    validation_start_date?: string | null
    validation_end_date?: string | null
    rank_ic_equal_date_market_mean?: number | null
    rank_ic_equal_date_market_lcb90?: number | null
    top_bottom_net_return_spread?: number | null
    top_bottom_net_return_spread_lcb90?: number | null
  }
  cohort: {
    status: string
    as_of?: string | null
    completed_at?: string | null
    phase?: string | null
    covered_through?: string | null
    mature_through?: string | null
    pending_mature_dates: number | null
    required_dates: number
    reason?: string
  }
}

export type ModelPoolWorkbenchResponse = {
  status: string
  lineage: ModelPoolLineage
  selection: ModelArtifactSelectionResponse
  promotion_queue: ModelArtifactPromotionQueueResponse
  champion_pointers: ModelChampionPointersResponse
  overview: ModelPoolOverview | null
}

/** Which verified controller observation a workbench half came from (Worker snapshot cache). */
// /api/paper/gate-calibration: one outcome per pending_buy check plus paper_orders buys over the
// Taiwan trading-date window; total_events = filled + deferred + blocked + skipped.
export type PaperGateCalibrationRow = {
  outcome: 'deferred' | 'blocked' | 'skipped'
  event_type: 'pending_buy'
  status: string
  reason: string
  source: string | null
  count: number
  last_seen: string | null
}

/** GET /api/paper/bar-health：今日波段進場檢查的分 K 資料健康（來源、換源、報價年齡、開盤區間完整度、最近錯誤）。 */
export type BarHealthSymbol = {
  symbol: string
  feed_checks: number
  first_bar_source: string | null
  first_bar_source_at: string | null
  latest_bar_source: string | null
  latest_bar_source_at: string | null
  latest_bar_class: 'streaming' | 'research' | 'other' | null
  switches: Array<{ at: string | null; from: string; to: string; from_class: string | null; to_class: string | null }>
  max_quote_age_s: number | null
  latest_quote_age_s: number | null
  or_bars_complete: boolean | null
  or_bars_incomplete_checks: number
  last_bar_error: string | null
  last_bar_error_at: string | null
  /** paper_or_range_v1.subscribed_at（Tick 訂閱時間，+08:00 ISO）；當日沒有 latch 或研究備援 latch 時為 null。 */
  subscribed_at: string | null
}

export type BarHealthResponse = {
  status: 'success'
  trade_date: string
  symbols: BarHealthSymbol[]
}

/** GET /api/paper/drawdown-check：NAV 距前高的回撤、回測卡的兩條回撤參考線、R33 自家交易 Ê vs 五日 pool 超額。 */
export type DrawdownReference =
  | { status: 'ok'; key: 'backtest_mdd' | 'mc_p95'; value: number; run_date: string; sample: number | null;
      sample_unit: 'trades' | 'nav_sessions' | 'unknown'; detail: Record<string, unknown> }
  | { status: 'missing'; key: 'backtest_mdd' | 'mc_p95'; reason: string }

export type EhatReadingView =
  | { status: 'ok'; value: number; signal_date: string; plan_id: string }
  | { status: 'missing'; reason: string; signal_date: string | null; plan_id: string | null }

export type OwnTradeOutcome =
  | { status: 'matured'; actual: number; gross: number; pool_mean: number; pool_n: number; exit_date: string }
  | { status: 'pending'; expected_exit_date: string | null }
  | { status: 'pool_incomplete'; exit_date: string; matured: number; pool: number }
  | { status: 'pool_unscored'; exit_date: string; unscored: number; pool: number }
  | { status: 'unavailable'; reason: string }

export type OwnTradeRow = {
  symbol: string
  plan_id: string
  signal_date: string
  entry_date: string
  shares: number
  avg_price: number | null
  still_held: boolean
  predicted: EhatReadingView
  outcome: OwnTradeOutcome
}

export type DrawdownCheckResponse = {
  status: 'success'
  drawdown: {
    as_of: string | null
    current: number | null
    current_nav: number | null
    peak_nav: number | null
    peak_date: string | null
    sessions_since_peak: number | null
    max_drawdown: number | null
    max_drawdown_date: string | null
    at_max: boolean
    series: Array<{ date: string; nav: number; peak: number; drawdown: number }>
  }
  references: { backtest_mdd: DrawdownReference; mc_p95: DrawdownReference }
  own_trades:
    | { min_sample: number; matured: number; total: number; conclusive: boolean; rows: OwnTradeRow[]; label_semantic: string }
    | { status: 'unavailable'; reason: string }
}

/** GET /api/paper/portfolio-risk：五個組合風險指標與 KV 上限（沒有設定就是 null）。 */
export type PortfolioRiskLimit = { value: number; owner: string; context?: string }
export type PortfolioRiskMetric = {
  key: 'exposure' | 'sector' | 'beta' | 'correlation' | 'liquidity'
  value: number | null
  limit: PortfolioRiskLimit | null
  warn: PortfolioRiskLimit | null
  status: 'safe' | 'warn' | 'danger' | 'no_limit' | 'unavailable'
  reason: string | null
  detail: Record<string, any>
}
export type PortfolioRiskNavSource = {
  kind: 'paper_daily_snapshot'
  date: string | null
  total_value: number | null
  basis: 'same_session' | 'snapshot_newer' | 'snapshot_stale' | 'unknown'
}
export type PortfolioRiskResponse = {
  status: 'success'
  market_risk_level: string | null
  as_of: string | null
  positions_value: number | null
  nav: number | null
  nav_source: PortfolioRiskNavSource
  metrics: PortfolioRiskMetric[]
  holdings: Array<{ symbol: string; shares: number; close: number | null; weight_nav: number | null; sector: string | null;
    beta: number | null; beta_overlap: number; adv: number | null; adv_ratio: number | null; days_to_liquidate: number | null }>
  missing_settings: Array<{ metric: PortfolioRiskMetric['key']; band: 'limit' | 'warn'; note: string }>
}

export type PaperGateIntradayCounts = {
  filled: number
  deferred: number
  blocked: number
  skipped: number
  total: number
}

export type PaperGateIntradayBucket = PaperGateIntradayCounts & {
  start: string
  end: string
}

export type PaperGateIntraday = {
  schema_version: 'paper-gate-intraday-v1'
  timezone: string
  bucket_minutes: number
  session_start: string
  session_end: string
  time_basis: string
  buckets: PaperGateIntradayBucket[]
  outside_session: {
    before: PaperGateIntradayCounts
    after: PaperGateIntradayCounts
    unknown: PaperGateIntradayCounts
  }
}

export type PaperGateCalibrationResponse = {
  status: 'success'
  days: number
  window_start: string
  window_end: string
  denominator_definition: string
  total_events: number
  filled_events: number
  deferred_events: number
  blocked_events: number
  skipped_events: number
  /** Subset of skipped_events. */
  cancelled_events: number
  rows: PaperGateCalibrationRow[]
  intraday?: PaperGateIntraday
}

export type ModelPoolWorkbenchSnapshotMeta = {
  id: string
  captured_at: string
  age_seconds: number
  cache: 'kv' | 'memory' | 'miss' | 'refresh'
  stale: boolean
  fresh_seconds: number
  section_bytes: Record<string, number>
  degraded?: 'overview_unavailable'
}

export type ModelPoolWorkbenchSummaryResponse = {
  status: string
  /** Absent from a pre-split Worker, which answers view=summary with the full payload. */
  snapshot?: ModelPoolWorkbenchSnapshotMeta
  lineage: ModelPoolLineage
  champion_pointers: ModelChampionPointersResponse
  overview: ModelPoolOverview | null
  selection?: ModelArtifactSelectionResponse
  promotion_queue?: ModelArtifactPromotionQueueResponse
}

export type ModelPoolWorkbenchEvidenceResponse = {
  status: string
  snapshot: ModelPoolWorkbenchSnapshotMeta
  selection: ModelArtifactSelectionResponse
  promotion_queue: ModelArtifactPromotionQueueResponse
}

export const modelPoolApi = {
  workbench: () => get<ModelPoolWorkbenchResponse>('/model-pool/workbench'),
  workbenchSummary: (fresh = false) => get<ModelPoolWorkbenchSummaryResponse>(`/model-pool/workbench?view=summary${fresh ? '&fresh=1' : ''}`),
  /** Background refresh of a stale snapshot; the Worker may answer with a newer one or a peer observation. */
  workbenchRevalidate: (staleSnapshotId: string) => get<ModelPoolWorkbenchSummaryResponse>(`/model-pool/workbench?view=summary&revalidate=${encodeURIComponent(staleSnapshotId)}`),
  workbenchEvidence: (snapshotId: string) => get<ModelPoolWorkbenchEvidenceResponse>(`/model-pool/workbench?view=evidence&snapshot=${encodeURIComponent(snapshotId)}`),
  overview: () => get<ModelPoolOverview>('/model-pool/overview'),
  status: () => get<any>('/model-pool/status'),
  lineage: () => get<ModelPoolLineage>('/model-pool/lineage'),
  artifactRegistry: (limit = 100) => get<ModelArtifactRegistryResponse>(`/model-pool/artifact_registry?limit=${limit}`),
  artifactSelection: (limit = 200) => get<ModelArtifactSelectionResponse>(`/model-pool/artifact_registry/selection?limit=${limit}`),
  artifactPromotionQueue: (limit = 200) => get<ModelArtifactPromotionQueueResponse>(`/model-pool/artifact_registry/promotion_queue?limit=${limit}`),
  promotionController: (body: ModelArtifactPromotionControllerRequest) => post<ModelArtifactPromotionControllerResponse>('/model-pool/artifact_registry/promotion_controller', body),
  championPointers: (limit = 200) => get<ModelChampionPointersResponse>(`/model-pool/artifact_registry/champion_pointers?limit=${limit}`),
}

// 2026-04-21 #43 Cost Tracking API
export type CostsToday = {
  date: string
  total_usd: number
  breakdown: Array<{
    source: string
    provider: string
    model: string
    calls: number
    tokens_in_total: number
    tokens_out_total: number
    compute_sec_total: number
    est_usd_total: number
  }>
}

export type CostsMonth = {
  total_usd: number
  by_source: Array<{
    source: string
    provider: string
    model: string
    total_usd: number
    calls: number
    tokens_in: number
    tokens_out: number
  }>
  by_day: Array<{ date: string; total_usd: number }>
}

export const costsApi = {
  today: (date?: string) => get<CostsToday>(`/admin/costs/today${date ? `?date=${date}` : ''}`),
  month: () => get<CostsMonth>('/admin/costs/month'),
}

export type AccountRiskLayerStatus = 'ok' | 'warn' | 'fail' | 'na'
export type AccountRiskTriggerKind = 'none' | 'scale' | 'breach' | 'fail_closed' | 'na'

export interface AccountRiskStateResponse {
  status: 'success'
  as_of: string
  trade_date: string
  cutoff_mode: 'intraday_before_open' | 'post_close_or_off_session'
  overall: {
    status: AccountRiskLayerStatus
    new_buy_halt: boolean
    halt_layers: string[]
    account_exposure_scale: number
    p9_target_exposure_pct: number | null
    de_risk_existing_positions: boolean
    triggered_layers: string[]
    halt_reasons: string[]
  }
  p1: {
    status: AccountRiskLayerStatus
    trigger_kind: AccountRiskTriggerKind
    new_buy_halt: boolean
    read_error: string | null
    drawdown: number | null
    scale_start: number | null
    halt_threshold: number | null
    mdd_mult_floor: number | null
    exposure_scale: number | null
    peak_nav_30d: number | null
    current_nav: number | null
    nav_date: string | null
    expected_nav_date?: string | null
    threshold_source: string | null
    reason_code: string
    reason_detail: string | null
  }
  p5: {
    status: AccountRiskLayerStatus
    trigger_kind: AccountRiskTriggerKind
    triggered: boolean
    new_buy_halt: boolean
    read_error: string | null
    channel: 'stopouts' | 'net_pnl' | null
    losses: number | null
    total: number | null
    min_closed_trades: number | null
    max_closed_trades: number | null
    lookback_sessions: number | null
    release_after_sessions: number | null
    age_sessions: number | null
    remaining_release_sessions: number | null
    policy_scale: number | null
    exposure_scale: number | null
    reason_code: string
    reason_detail: string | null
  }
  p8: {
    status: AccountRiskLayerStatus
    trigger_kind: AccountRiskTriggerKind
    new_buy_halt: boolean
    read_error: string | null
    basis: 'p9_last_nav' | 'daily_snapshot' | 'awaiting_session' | 'error'
    pnl: number | null
    pnl_pct: number | null
    limit_abs: number | null
    limit_pct: number | null
    hit_abs: boolean
    hit_pct: boolean
    previous_session: string | null
    previous_nav: number | null
    current_nav: number | null
    updated_at?: string | null
    reason_code: string
    reason_detail: string | null
  }
  p9: {
    status: AccountRiskLayerStatus
    trigger_kind: AccountRiskTriggerKind
    new_buy_halt: boolean
    read_error: string | null
    latched: boolean
    de_risk_existing_positions: boolean
    target_exposure_pct: number | null
    drawdown: number | null
    halt_threshold: number | null
    peak_nav: number | null
    last_nav: number | null
    updated_at: string | null
    reason_code: string
    reason_detail: string | null
  }
  cooldowns_state: {
    status: 'ok' | 'error'
    error: string | null
    items: Array<{
      symbol: string
      name: string
      category: string
      days: number | null
      set_at: string | null
      expires_at: string | null
      expires_date_tw: string | null
    }>
  }
  stop_day_freeze: {
    status: 'ok' | 'error'
    error: string | null
    active: boolean
    trigger_symbol: string | null
    category: string | null
    set_at: string | null
  }
}

export const paperApi = {
  rotationAudit: () => get<any>('/paper/rotation-audit'),
  account:         () => get<any>('/paper/account'),
  positions:       () => get<any>('/paper/positions'),
  orders:          (limit = 50, page = 1) => get<any>(`/paper/orders?limit=${limit}&page=${page}`),
  pnl:             () => get<any>('/paper/pnl'),
  realized:        () => get<any>('/paper/realized'),
  journal:         () => get<any>('/paper/journal'),
  cronLogs:        (date?: string) => get<any>(`/admin/cron-logs${date ? `?date=${date}` : ''}`),
  riskAudit:       (date?: string, options?: ApiRequestOptions) => get<any>(`/paper/quadrant-filter${date ? `?date=${date}` : ''}`, options),
  displayQuotes: (symbols: string[], options?: ApiRequestOptions) => get<any>('/paper/display-quotes?symbols=' + encodeURIComponent(symbols.join(',')), options),
  pendingBuys:     (options?: ApiRequestOptions) => get<any>('/paper/pending-buys', options),
  gateCalibration: (days = 7) => get<PaperGateCalibrationResponse>(`/paper/gate-calibration?days=${days}`),
  barHealth: () => get<BarHealthResponse>('/paper/bar-health'),
  drawdownCheck: () => get<DrawdownCheckResponse>('/paper/drawdown-check'),
  portfolioRisk: () => get<PortfolioRiskResponse>('/paper/portfolio-risk'),
  accountRiskState: () => get<AccountRiskStateResponse>('/paper/account-risk-state'),
}

export const adaptiveApi = {
  get:  () => get<any>('/admin/adaptive-params'),
  set:  (params: any) => post<any>('/admin/adaptive-params', params),
}

export const adminApi = {
  users:   () => get<any[]>('/auth/admin/users'),
  approveByToken: (token: string, action: 'approve' | 'reject') =>
    post<any>('/auth/admin/approve', { token, action }),
  setStatus: (userId: number, status: 'approved' | 'rejected') =>
    post<any>(`/auth/admin/users/${userId}/status`, { status }),
  setRole: (userId: number, role: 'user' | 'admin') =>
    post<any>(`/auth/admin/users/${userId}/role`, { role }),
}


export const researchValidationApi = {
  productionBundle: () => get<any>('/admin/research-validation/production_bundle'),
  runs: () => get<any>('/admin/research-validation/runs'),
  run: (runKey: string) => get<any>(`/admin/research-validation/run?run_key=${encodeURIComponent(runKey)}`),
  bundle: (runKey: string) => get<any>(`/admin/research-validation/bundle?run_key=${encodeURIComponent(runKey)}`),
  causal: (body: { candidate_id: string; start_date: string; end_date: string; symbols: string[] }) =>
    post<any>('/admin/research-validation/causal', body),
}
