import type {
  StrategyEvidenceProfile,
  StrategyEvidenceProfilesResponse,
  StrategyLearningResponse,
  StrategyReadStaleMeta,
  StrategySpecsResponse,
} from './api'

export const STRATEGY_LAB_QUERY_TIMEOUT_MS = 15_000
export const STRATEGY_LAB_QUERY_STALE_MS = 60_000
export const STRATEGY_LAB_QUERY_RETRY = 1

export const STRATEGY_LEARNING_QUERY_KEY = ['strategy', 'learning'] as const
export const STRATEGY_SPECS_QUERY_KEY = ['strategy', 'specs'] as const
export const STRATEGY_EVIDENCE_PROFILES_QUERY_KEY = ['strategy', 'evidence-profiles'] as const

export const STRATEGY_NOTICE_LEARNING_UNAVAILABLE = '策略數據 API 暫時未讀取成功；保留策略清單，健康狀態與累積數據待讀取恢復，不能據此判定資料遺失。'
export const STRATEGY_NOTICE_SPECS_UNAVAILABLE = '策略清單暫時讀不到；先顯示最新的報酬帳本快照。'
export const STRATEGY_NOTICE_EMPTY_SPECS = '策略數據回應未包含策略項目；目前顯示策略清單，待取得數據後再判定健康狀態。'
export const STRATEGY_NOTICE_EVIDENCE_UNAVAILABLE = '策略證據設定檔暫時讀不到；多週期證據先不顯示。'

export function buildStrategyReadPath(
  basePath: '/admin/strategy/learning' | '/admin/strategy/evidence-profiles' | '/admin/strategy/specs',
  options: { date?: string; fresh?: boolean } = {},
): string {
  const params = new URLSearchParams()
  if (options.date) params.set('date', options.date)
  if (options.fresh) params.set('fresh', '1')
  const qs = params.toString()
  return qs ? `${basePath}?${qs}` : basePath
}

export function formatStrategyStaleTime(asOfIso: string): string {
  const ms = Date.parse(asOfIso)
  if (!Number.isFinite(ms)) return asOfIso
  // Taiwan standard time (UTC+8, no DST) — deterministic across Node/browser timezones.
  const tw = new Date(ms + 8 * 3600_000)
  const mm = String(tw.getUTCMonth() + 1).padStart(2, '0')
  const dd = String(tw.getUTCDate()).padStart(2, '0')
  const hh = String(tw.getUTCHours()).padStart(2, '0')
  const min = String(tw.getUTCMinutes()).padStart(2, '0')
  return `${mm}/${dd} ${hh}:${min}`
}

export function buildStrategyStaleBanner(
  learningStale?: StrategyReadStaleMeta | null,
  evidenceStale?: StrategyReadStaleMeta | null,
): string | null {
  const candidates = [learningStale, evidenceStale].filter(
    (item): item is StrategyReadStaleMeta => Boolean(item && typeof item.as_of === 'string' && item.as_of.trim()),
  )
  if (candidates.length === 0) return null
  // Pick the oldest snapshot timestamp when both responses are stale so we never overstate freshness.
  const oldest = [...candidates].sort((left, right) => {
    const lms = Date.parse(left.as_of)
    const rms = Date.parse(right.as_of)
    if (Number.isFinite(lms) && Number.isFinite(rms)) return lms - rms
    return left.as_of.localeCompare(right.as_of)
  })[0]
  return `資料是舊的（${formatStrategyStaleTime(oldest.as_of)} 的快照），最新讀取失敗`
}

export function buildStrategyRefreshFailedBanner(
  timestamps: Array<number | undefined | null>,
): string {
  const valid = timestamps.filter((ts): ts is number => typeof ts === 'number' && Number.isFinite(ts) && ts > 0)
  if (valid.length === 0) return '最新讀取失敗；目前顯示先前讀取的資料'
  const oldestMs = Math.min(...valid)
  return `最新讀取失敗；顯示 ${formatStrategyStaleTime(new Date(oldestMs).toISOString())} 的資料`
}

export type DerivedStrategyLabState<TRow> = {
  learning: StrategyLearningResponse | null
  profiles: StrategyEvidenceProfile[]
  strategyLanes: StrategyEvidenceProfilesResponse['lanes'] | null
  rows: TRow[]
  loading: boolean
  error: string | null
  notice: string | null
  staleBanner: string | null
}

export function deriveStrategyLabState<TRow>(input: {
  learningData: StrategyLearningResponse | undefined
  learningError: unknown
  learningPending: boolean
  learningUpdatedAt?: number
  specsData: StrategySpecsResponse | undefined
  specsError: unknown
  specsPending: boolean
  specsUpdatedAt?: number
  evidenceData: StrategyEvidenceProfilesResponse | undefined
  evidenceError: unknown
  evidencePending: boolean
  evidenceUpdatedAt?: number
  toRegistryRow: (spec: StrategySpecsResponse['specs'][number]) => TRow
  toLearningRow: (row: StrategyLearningResponse['specs'][number]) => TRow
}): DerivedStrategyLabState<TRow> {
  const ledger = input.learningData ?? null
  const registry = input.specsData ?? null
  const evidencePayload = input.evidenceData ?? null
  const loading = !ledger && !registry && (input.learningPending || input.specsPending)

  if (!loading && !ledger && !registry && (input.learningError != null || input.specsError != null)) {
    const ledgerError = input.learningError != null ? String(input.learningError) : 'unknown ledger error'
    const registryError = input.specsError != null ? String(input.specsError) : 'unknown registry error'
    return {
      learning: null,
      profiles: [],
      strategyLanes: null,
      rows: [],
      loading: false,
      error: `Strategy APIs unavailable. ledger=${ledgerError}; registry=${registryError}`,
      notice: null,
      staleBanner: null,
    }
  }

  let rows: TRow[] = []
  if (registry) {
    const ledgerById = new Map((ledger?.specs ?? []).map((row) => [`${row.id}:${row.version}`, input.toLearningRow(row)]))
    rows = registry.specs.map((spec) => ledgerById.get(`${spec.id}:${spec.version}`) ?? input.toRegistryRow(spec))
  } else if (ledger) {
    rows = (ledger.specs ?? []).map(input.toLearningRow)
  }

  let notice: string | null = null
  if (!loading) {
    if (!ledger && !input.learningPending) {
      notice = STRATEGY_NOTICE_LEARNING_UNAVAILABLE
    } else if (!registry && !input.specsPending) {
      notice = STRATEGY_NOTICE_SPECS_UNAVAILABLE
    } else if (ledger && (ledger.specs ?? []).length === 0) {
      notice = STRATEGY_NOTICE_EMPTY_SPECS
    } else if (!evidencePayload && input.evidenceError != null && !input.evidencePending) {
      notice = STRATEGY_NOTICE_EVIDENCE_UNAVAILABLE
    }
  }

  const failedRefreshTimestamps: Array<number | undefined> = []
  if (ledger && input.learningError != null) failedRefreshTimestamps.push(input.learningUpdatedAt)
  if (registry && input.specsError != null) failedRefreshTimestamps.push(input.specsUpdatedAt)
  if (evidencePayload && input.evidenceError != null) failedRefreshTimestamps.push(input.evidenceUpdatedAt)

  const staleBanner = buildStrategyStaleBanner(ledger?.stale, evidencePayload?.stale)
    ?? (failedRefreshTimestamps.length > 0 ? buildStrategyRefreshFailedBanner(failedRefreshTimestamps) : null)

  return {
    learning: ledger,
    profiles: evidencePayload?.profiles ?? [],
    strategyLanes: evidencePayload?.lanes ?? null,
    rows,
    loading,
    error: null,
    notice,
    staleBanner,
  }
}
