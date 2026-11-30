import { useCallback, useEffect, useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import StrategyNavEvidence from '@/components/StrategyNavEvidence'
import ResearchValidationWorkbench from '@/components/ResearchValidationWorkbench'
import { Activity, Loader2, RefreshCw, ShieldCheck } from 'lucide-react'
import AppShell from '@/components/AppShell'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { DataState } from '@/components/ui/data-state'
import { StatusBadge, StatusIcon, StatusText } from '@/components/ui/status'
import { STATUS_CHIP, type StatusTone } from '@/lib/colorTokens'
import { formatDate } from '@/lib/format'
import { humanTitle } from '@/lib/humanLabels'
import { strategyLabApi, type StrategyAdaptivePolicyState, type StrategyEvidenceProfile, type StrategyEvidenceProfilesResponse, type StrategyFormalOwnerDecision, type StrategyLearningResponse, type StrategyPromotionGate, type StrategyReplacementGateSummary, type StrategySpec } from '@/lib/api'

type LearningRow = StrategyLearningResponse['specs'][number]
const EMPTY_STRATEGY_WEIGHTS: Record<string, number> = {}

function pct(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(Number(value))) return '資料尚未具備'
  return `${(Number(value) * 100).toFixed(1)}%`
}
function rewardMetric(value: number | null | undefined, unit: 'return_fraction' | 'r_multiple'): string {
  if (value == null || !Number.isFinite(Number(value))) return '資料尚未具備'
  return unit === 'r_multiple' ? `${Number(value).toFixed(3)}R` : pct(value)
}

function numericMetric(value: number | null | undefined, digits = 4): string {
  if (value == null || !Number.isFinite(Number(value))) return '資料尚未具備'
  return Number(value).toFixed(digits)
}

function percentageMetric(value: number | null | undefined, digits = 3): string {
  if (value == null || !Number.isFinite(Number(value))) return '資料尚未具備'
  return `${(Number(value) * 100).toFixed(digits)}%`
}

function integerMetric(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(Number(value))) return '資料尚未具備'
  return String(Math.round(Number(value)))
}

function policyGateBoolean(value: boolean | number | string | string[] | null | undefined): boolean | null {
  return typeof value === 'boolean' ? value : null
}

function strategyWeight(weights: Record<string, number>, strategyId: string): number | null {
  if (!Object.prototype.hasOwnProperty.call(weights, strategyId)) return null
  const value = Number(weights[strategyId])
  return Number.isFinite(value) ? value : null
}

/** 報酬類數值（Alpha、LCB、MDD、平均 R）：正數紅、負數綠（台股慣例）。勝率、IC 等不走這裡。 */
function signedClass(value: number | null | undefined): string {
  const numeric = Number(value)
  if (!Number.isFinite(numeric) || numeric === 0) return 'text-slate-300'
  return numeric > 0 ? 'text-up' : 'text-down'
}

/** 生命週期／判定狀態 → ok／warn／fail／na；candidate 類是「比較中」，不是成敗，維持中性青色、不配圖示。 */
function statusTone(status: string): StatusTone | null {
  if (status === 'active' || status === 'active_monitor' || status === 'learning' || status === 'accepted') return 'ok'
  if (status === 'shadow' || status === 'candidate' || status === 'candidate_ready' || status === 'proposed') return null
  if (status === 'reward_join_missing' || status === 'rejected' || status === 'prefilter_failed') return 'fail'
  if (status === 'research' || status === 'not_ready' || status === 'no_reward' || status === 'pending_maturity' || status === 'no_matches') return 'warn'
  return 'na'
}

function statusClass(status: string): string {
  const tone = statusTone(status)
  return tone ? STATUS_CHIP[tone] : 'border-cyan-400/30 bg-cyan-400/10 text-cyan-200'
}

function StatusPill({ status, children, title }: { status: string; children: React.ReactNode; title?: string }) {
  const tone = statusTone(status)
  // 狀態原碼不進 tooltip（Wei 規則）；呼叫端給的說明含原碼時也不顯示。
  if (tone) return <StatusBadge tone={tone} title={humanTitle(title)}>{children}</StatusBadge>
  return <Badge variant="outline" className={statusClass(status)} title={humanTitle(title)}>{children}</Badge>
}

function gateResultClass(pass: boolean | null): string {
  if (pass == null) return 'text-muted-foreground'
  return pass ? 'text-ok' : 'text-fail'
}

function gateResultTone(pass: boolean | null): StatusTone {
  return pass == null ? 'na' : pass ? 'ok' : 'fail'
}

function gateResultLabel(pass: boolean | null): string {
  if (pass == null) return '尚無判定'
  return pass ? '通過' : '未通過'
}

function activationGateStatusLabel(status: string): string {
  if (status === 'nav_review') return '查看原始 NAV 判定'
  if (status === 'not_applicable') return 'not-applicable'
  if (status === 'not_evaluated') return 'not-evaluated'
  return status
}

function activationGatePass(status: string): boolean | null {
  if (status === 'accepted') return true
  if (status === 'prefilter_failed' || status === 'rejected') return false
  return null
}

function atomicV7InapplicabilityLabel(reason: string | null | undefined): string {
  if (reason === 's12_execution_calibration_owner') {
    return 'S12 是 execution calibration owner，不參與選股策略一進一出替換。'
  }
  if (reason?.startsWith('owner_type_')) {
    const ownerType = reason.replace(/^owner_type_/, '').replace(/_not_selection_replacement$/, '')
    return ownerType + ' owner 只負責觀察／特徵，不具 Candidate → Active selection replacement 權責。'
  }
  return '此 Candidate 不屬於 Atomic V7 selection replacement owner。'
}

function statusLabel(status: string): string {
  const labels: Record<string, string> = {
    active: '正式選股中', active_monitor: '正式保留', active_cooldown: '正式降溫',
    learning: '持續學習', shadow: '證據比較', candidate: '候選', candidate_ready: '候選已成熟',
    research: '研究中', not_ready: '證據未成熟', no_reward: '尚無成熟報酬',
    pending_maturity: '等待 T+5', no_matches: '尚未命中型態', reward_join_missing: '報酬串接缺漏',
    unavailable: '資料尚未具備',
  }
  return labels[status] ?? status.replace(/_/g, ' ')
}

type StrategyLifecycleLane = 'active' | 'candidate'
type StrategyHealthBucket = 'read_unavailable' | 'execution_eligible' | 'performance_cooldown' | 'formal_policy_pending' | 'evidence_repair' | 'accumulating' | 'atomic_not_applicable' | 'prefilter_failed' | 'promotion_pending'
type StrategyHealthSection = {
  key: StrategyHealthBucket
  label: string
  description: string
  className: string
  countClassName: string
}

const READ_UNAVAILABLE_SECTION: StrategyHealthSection = {
  key: 'read_unavailable',
  label: '資料讀取待恢復',
  description: '尚未取得完整的策略資料與判定回應，無法判定健康狀態；不代表原始累積資料遺失。',
  className: 'border-slate-600/40 bg-slate-800/[0.2]',
  countClassName: 'border-slate-600 bg-slate-800/60 text-slate-300',
}

const ACTIVE_STRATEGY_HEALTH_SECTIONS: StrategyHealthSection[] = [
  READ_UNAVAILABLE_SECTION,
  {
    key: 'execution_eligible',
    label: '可進待買',
    description: 'Allocation gate 通過，且封存 formal policy contribution > 0。',
    className: 'border-ok/20 bg-ok/[0.04]',
    countClassName: STATUS_CHIP.ok,
  },
  {
    key: 'performance_cooldown',
    label: '績效降溫',
    description: 'Active lifecycle 保留；只有連續兩次 OOS promoted primary-horizon 分數為負才降溫，並保留有上限的 diversity sleeve。',
    className: 'border-warn/20 bg-warn/[0.04]',
    countClassName: STATUS_CHIP.warn,
  },
  {
    key: 'accumulating',
    label: '證據累積',
    description: '持續選股與評估，等待 T+5、樣本數或成熟交易日。',
    className: 'border-cyan-400/20 bg-cyan-400/[0.04]',
    countClassName: 'border-cyan-400/25 bg-cyan-400/[0.08] text-cyan-200',
  },
  {
    key: 'formal_policy_pending',
    label: '當日正式政策未配置',
    description: '當日可生效的 formal policy 未配置正權重；不代表新政策尚未封存。盤後發布的政策不追溯套用當日，亦不等於績效降溫。',
    className: 'border-violet-400/20 bg-violet-400/[0.04]',
    countClassName: 'border-violet-400/25 bg-violet-400/[0.08] text-violet-200',
  },
  {
    key: 'evidence_repair',
    label: '資料待修',
    description: '需重建 decision、PIT reference、reward join 或 formal policy lineage。',
    className: 'border-fail/20 bg-fail/[0.04]',
    countClassName: STATUS_CHIP.fail,
  },
]

const CANDIDATE_STRATEGY_HEALTH_SECTIONS: StrategyHealthSection[] = [
  READ_UNAVAILABLE_SECTION,
  {
    key: 'accumulating',
    label: '證據累積',
    description: '持續選股與評估，等待 T+5、樣本數或成熟交易日。',
    className: 'border-cyan-400/20 bg-cyan-400/[0.04]',
    countClassName: 'border-cyan-400/25 bg-cyan-400/[0.08] text-cyan-200',
  },
  {
    key: 'evidence_repair',
    label: '資料待修',
    description: '需重建 decision、PIT reference 或 reward join。',
    className: 'border-fail/20 bg-fail/[0.04]',
    countClassName: STATUS_CHIP.fail,
  },
  {
    key: 'prefilter_failed',
    label: 'Atomic 前置門檻未過',
    description: '歷史 V7 proposal 前置檢查未通過；NAV owner 下僅供診斷。',
    className: 'border-fail/20 bg-fail/[0.04]',
    countClassName: STATUS_CHIP.fail,
  },
  {
    key: 'atomic_not_applicable',
    label: '非選股替換 Owner',
    description: 'S12 execution calibration 或 observe-only owner 不參與 Candidate → Active 選股替換。',
    className: 'border-slate-600/40 bg-slate-800/[0.2]',
    countClassName: 'border-slate-600 bg-slate-800/60 text-slate-300',
  },
  {
    key: 'promotion_pending',
    label: '升級待比較',
    description: '查看實際替換 owner 的原始比較與發布狀態；不以其他版本的門檻代判。',
    className: 'border-warn/20 bg-warn/[0.04]',
    countClassName: STATUS_CHIP.warn,
  },
]

const STRATEGY_HEALTH_SECTIONS_BY_LANE: Record<StrategyLifecycleLane, StrategyHealthSection[]> = {
  active: ACTIVE_STRATEGY_HEALTH_SECTIONS,
  candidate: CANDIDATE_STRATEGY_HEALTH_SECTIONS,
}

const STRATEGY_LIFECYCLE_LANES: Array<{
  key: StrategyLifecycleLane
  label: string
  description: string
  className: string
  countClassName: string
}> = [
  {
    key: 'active',
    label: 'Active strategies',
    description: '目前具 production lifecycle 的策略；四種健康狀態只描述待買資格與資料品質。',
    className: 'border-slate-700/70 bg-slate-900/20',
    countClassName: 'border-slate-600 bg-slate-800/60 text-slate-200',
  },
  {
    key: 'candidate',
    label: 'Candidate strategies',
    description: 'Candidate 本身就是 evidence accumulation 狀態；沒有額外的 Shadow 策略 stage。',
    className: 'border-violet-400/20 bg-violet-400/[0.025]',
    countClassName: 'border-violet-400/25 bg-violet-400/[0.08] text-violet-200',
  },
]

function strategyLifecycleLane(row: LearningRow): StrategyLifecycleLane {
  return row.status === 'active' ? 'active' : 'candidate'
}

function strategyHealthBucket(
  row: LearningRow,
  gate: StrategyPromotionGate | undefined,
  formalWeight: number | null,
  ownerDecision?: StrategyFormalOwnerDecision,
): StrategyHealthBucket {
  if (!gate || row.learning.reward_status_reason === 'reward ledger unavailable') return 'read_unavailable'
  if (strategyLifecycleLane(row) === 'candidate' && gate.activation_gate.status === 'nav_review') return 'promotion_pending'
  if (
    row.learning.reward_state === 'reward_join_missing'
    || row.learning.reward_state === 'unavailable'
    || (
      row.learning.reward_state === 'ready'
      && gate.missing_evidence.some((reason) => reason.endsWith('_missing'))
    )
  ) return 'evidence_repair'
  if (strategyLifecycleLane(row) === 'active') {
    if (gate.allocation_eligible !== true) {
      return gate.missing_evidence.length > 0 && gate.missing_evidence.every((reason) => (
        reason.startsWith('samples_lt_') || reason.startsWith('mature_dates_lt_')
      )) ? 'accumulating' : 'evidence_repair'
    }
    if (ownerDecision?.performance_state === 'cooldown') return 'performance_cooldown'
    if (formalWeight > 0) return 'execution_eligible'
    return 'formal_policy_pending'
  }
  if (String(gate.activation_gate.status) === 'not_applicable') return 'atomic_not_applicable'
  if (
    String(gate.activation_gate.status) === 'prefilter_failed'
  ) return 'prefilter_failed'
  if (
    row.learning.reward_state === 'pending_maturity'
    || row.learning.reward_state === 'no_matches'
    || gate.missing_evidence.every((reason) => (
      reason.startsWith('decisions_lt_')
      || reason.startsWith('samples_lt_')
      || reason.startsWith('mature_dates_lt_')
    ))
  ) return 'accumulating'
  return 'promotion_pending'
}

function strategyHealthLabel(bucket: StrategyHealthBucket): string {
  return {
    read_unavailable: '資料讀取待恢復',
    execution_eligible: '可進待買',
    performance_cooldown: '績效降溫 · bounded sleeve',
    formal_policy_pending: '當日正式政策未配置',
    evidence_repair: '資料管線待修',
    accumulating: '證據累積中',
    atomic_not_applicable: '不屬於選股替換範圍',
    prefilter_failed: 'Atomic 前置門檻未過',
    promotion_pending: '查看正式替換評估',
  }[bucket]
}

function gateReasonLabel(reason: string): string {
  if (reason.startsWith('decisions_lt_')) return `可評估決策不足 ${reason.replace('decisions_lt_', '')} 筆`
  if (reason.startsWith('samples_lt_')) return `成熟報酬樣本不足 ${reason.replace('samples_lt_', '')} 筆`
  if (reason.startsWith('mature_dates_lt_')) return `成熟交易日不足 ${reason.replace('mature_dates_lt_', '')} 天`
  if (reason.startsWith('match_rate_lt_')) return `型態命中率低於 ${pct(Number(reason.replace('match_rate_lt_', '')))}`
  if (reason.startsWith('hit_rate_lt_') || reason.startsWith('active_hit_rate_lt_')) {
    return `勝率低於 ${pct(Number(reason.replace(/^(active_)?hit_rate_lt_/, '')))}`
  }
  const labels: Record<string, string> = {
    avg_return_not_positive: '扣成本平均報酬未大於 0',
    active_avg_return_not_positive: '現任策略扣成本平均報酬未大於 0',
    date_return_lcb90_not_positive: '每日報酬 90% 保守下界未大於 0',
    active_date_return_lcb90_not_positive: '現任策略每日報酬 90% 保守下界未大於 0',
    max_drawdown_missing: '最大回撤資料缺漏',
    active_max_drawdown_missing: '現任策略最大回撤資料缺漏',
    active_hit_rate_missing: '現任策略勝率資料缺漏',
    active_avg_return_missing: '現任策略平均報酬資料缺漏',
    active_date_return_lcb90_missing: '現任策略 LCB90 資料缺漏',
    production_owned_by_s12_calibration_not_selection_replacement: '正式權責屬於 S12 校準，不由選股策略替換流程升級',
    atomic_replacement_v7_not_accepted: '尚未取得 Atomic V7 同日配對替換接受證據',
    production_firewall_allocation_gate_blocked_reason_not_archived: 'Production firewall allocation eligibility 未通過；此版正式 artifact 未封存更細的子門檻',
    formal_owner_two_consecutive_negative_promoted_scores: '策略專屬 primary-horizon OOS promoted 分數連續兩期為負，進入績效降溫',
    formal_owner_cooldown_recovery_not_yet_confirmed: '曾連續兩期為負，尚未連續兩期轉正，維持績效降溫',
    formal_owner_two_consecutive_positive_promoted_scores: '策略專屬 primary-horizon OOS promoted 分數連續兩期為正，已恢復正式權重',
    formal_owner_default_full_until_consecutive_failure: '尚未形成連續兩期負分，不觸發績效降溫',
    promoted_primary_horizon_calibration_missing_or_stale: '尚無 lineage 相符的 promoted primary-horizon calibration，採中性權重',
  }
  if (reason.startsWith('max_drawdown_lt_') || reason.startsWith('active_max_drawdown_lt_')) {
    return `最大回撤超過容許範圍（門檻 ${pct(Number(reason.replace(/^(active_)?max_drawdown_lt_/, ''))) }）`
  }
  return labels[reason] ?? reason.replace(/_/g, ' ')
}

function formalCooldownReasonCodes(
  recommendation: StrategyAdaptivePolicyState['lifecycle_recommendations'][string] | undefined,
  productionFirewallQuarantined: boolean,
  ownerDecision?: StrategyFormalOwnerDecision,
): string[] {
  if (ownerDecision?.performance_state === 'cooldown') return [ownerDecision.performance_reason]
  if (recommendation?.reasons.length) return recommendation.reasons
  return productionFirewallQuarantined
    ? ['production_firewall_allocation_gate_blocked_reason_not_archived']
    : []
}

// 報酬／回撤類才走漲跌色；IC、一致性、比率、時間等不著漲跌色。
const RETURN_LIKE_EVIDENCE_METRICS = new Set([
  'residual_return_lcb90', 'max_drawdown', 'turnover_after_cost', 'tail_loss_cvar95', 'maximum_adverse_excursion', 'crowding_decay',
])

const evidenceMetricLabels: Record<string, string> = {
  residual_return_lcb90: '相對適用基準 Alpha 的 90% 保守下界',
  rank_ic: '策略分數與未來 Alpha 的排名一致性',
  max_drawdown: '扣成本絕對報酬最大回撤',
  turnover_after_cost: '每單位換手帶來的扣成本報酬',
  regime_consistency: '不同盤勢的一致性',
  false_breakout_rate: '假突破率',
  tail_loss_cvar95: '最差 5% 尾部損失',
  time_to_reversion: '回歸所需時間',
  maximum_adverse_excursion: '持有期間最大不利波動',
  downside_capture: '適用基準下跌時的損失承受比',
  crowding_decay: '高擁擠與低擁擠訊號的 Alpha 差',
  fundamental_revision_persistence: '基本面修正的延續性',
}

const evidenceMetricDescriptions: Record<string, string> = {
  residual_return_lcb90: '已扣交易成本並扣除同產業／市場分群／大盤同期報酬；> 0 才是嚴格通過。負值是信心下界，不是平均 Alpha。',
  rank_ic: '越接近 +1，策略分數越能把未來 Alpha 高低排對；0 代表沒有穩定排序能力。',
  max_drawdown: '用每日扣成本絕對報酬複利計算；通常為負，越接近 0 越好。',
  turnover_after_cost: '扣成本平均報酬 ÷ 單邊換手率；> 0 較好，避免靠頻繁交易製造紙上績效。',
  regime_consistency: '使用訊號當下已記錄的 PIT 盤勢切片，取各支援盤勢 Alpha 90% 保守下界中的最差值；> 0 才算跨盤勢穩定。',
  false_breakout_rate: '主要觀察週期扣成本報酬 <= 0 的比例；越低越好。',
  tail_loss_cvar95: '最差 5% 樣本的平均扣成本報酬；通常為負，越接近 0 越好。',
  time_to_reversion: '第一次出現正相對 Alpha 的離散週期；交易日越短越好。',
  maximum_adverse_excursion: '由正式 Market 價格的還原權息開盤與持有期間最低價計算最深浮虧；通常為負，越接近 0 越好。',
  downside_capture: '基準下跌時，策略跌幅 ÷ 基準跌幅；低於 1 代表少跌。',
  crowding_decay: '高重疊訊號 Alpha 減低重疊訊號 Alpha；負值代表越擁擠越衰退。',
  fundamental_revision_persistence: '由 append-only revenue observations 比較連續月份修正方向；+1 代表連續上修、-1 代表連續下修、0 代表方向未延續。',
}

function evidenceMetricStatusLabel(status: string | undefined): string {
  return {
    ready: '已成熟',
    insufficient_samples: '已算出，樣本累積中',
    dependency_pending: '等待正式資料依賴',
    not_available: '目前條件不足（原因見下方）',
    not_materialized: '尚未執行物化',
  }[status ?? 'not_materialized'] ?? String(status)
}

function evidenceMetricValue(metric: string, value: number | null | undefined): string {
  if (value == null || !Number.isFinite(Number(value))) return '尚無數值'
  if (metric === 'time_to_reversion') return `${Number(value).toFixed(1)} 個交易日`
  if (metric === 'rank_ic' || metric === 'regime_consistency' || metric === 'fundamental_revision_persistence') {
    return Number(value).toFixed(3)
  }
  return pct(Number(value))
}

function evidenceMetricAvailabilityReason(metricRow: {
  metric: string
  status: string
  sample_count: number
  mature_dates: number
  evidence: Record<string, unknown>
} | undefined): string | null {
  if (!metricRow || metricRow.status === 'ready') return null
  const missing = String(metricRow.evidence?.missing_reason ?? '')
  if (missing === 'no_strategy_hits_in_observation_window') {
    return '目前觀察窗沒有正式命中。Candidate 仍會持續產生零 production-effect evidence；需先恢復可驗證命中，再談調整門檻或升級。'
  }
  if (missing === 'rank_ic_cross_section_not_identifiable') {
    const observedDates = Number(metricRow.evidence?.observation_dates ?? 0)
    const constantDates = Number(metricRow.evidence?.constant_affinity_dates ?? 0)
    return `已有 ${metricRow.sample_count} 筆／${observedDates} 個成熟訊號日，但 ${constantDates} 日的策略 affinity 在日內沒有橫斷面差異，Rank IC 無法識別；需等待採用連續 affinity 的新日期成熟，不能把舊 binary affinity 回填成分數。`
  }
  if (missing === 'insufficient_mature_dates_for_estimator') {
    const observedDates = Number(metricRow.evidence?.observation_dates ?? metricRow.mature_dates)
    return `已有 ${metricRow.sample_count} 筆／${observedDates} 個成熟訊號日，其中 ${metricRow.mature_dates} 日可供此估計器使用；至少需 2 個可估計日。`
  }
  if (missing === 'fewer_than_two_supported_regimes_with_two_mature_dates') {
    return '正式 PIT 盤勢已接通，但目前還沒有至少 2 種支援盤勢、且各自累積 2 個成熟交易日。'
  }
  if (missing === 'adjusted_price_path_unavailable') {
    return metricRow.sample_count === 0
      ? '目前觀察窗沒有策略命中，因此沒有持有路徑；不是價格資料依賴未物化。'
      : '部分命中尚未對到完整的進場日至出場日還原權息價格路徑。'
  }
  if (missing === 'fewer_than_three_distinct_pit_revenue_months') {
    return '至少需要三個在訊號當時已進入 append-only ledger 的營收月份。若歷史營收是在訊號日後才匯入，PIT 契約禁止回填成「當時已知」；需等待匯入後的新訊號完成結果窗。'
  }
  if (metricRow.metric === 'turnover_after_cost' && Number(metricRow.evidence?.average_one_way_turnover ?? 0) === 0) {
    return '候選集合在目前成熟日期沒有變動，實測單邊周轉為 0，報酬 ÷ 周轉的分母無法成立。'
  }
  if (metricRow.sample_count === 0) return '策略在目前觀察窗沒有正式命中；這是零訊號，不是資料流中斷。'
  if (metricRow.mature_dates < 2) return `已有 ${metricRow.sample_count} 筆，但只涵蓋 ${metricRow.mature_dates} 個成熟交易日，暫時無法估計穩定性。`
  return `已取得 ${metricRow.sample_count} 筆／${metricRow.mature_dates} 個可估計成熟日；正式 metric 門檻為至少 20 筆且 5 日。`
}

function compactStrategyId(value: string): string {
  const cleaned = value.replace(/^(stock_tech_|finlab_ai_skill_|alpha_miner_)/, '').replace(/_v\d+$/, '').replace(/_/g, ' ')
  return cleaned.length > 34 ? `${cleaned.slice(0, 31)}...` : cleaned
}
function GateMetric({
  label,
  description,
  value,
  target,
  pass,
  diagnostic = false,
}: {
  label: string
  description: string
  value: string
  target: string
  pass: boolean | null
  diagnostic?: boolean
}) {
  return (
    <div className="grid min-w-0 grid-cols-[minmax(0,1fr)_minmax(8rem,auto)] items-start gap-4 border-b border-slate-800/60 py-2 last:border-0">
      <span className="min-w-0 text-muted-foreground">
        <span className="block font-medium text-slate-300">{label}</span>
        <span className="mt-0.5 block text-[10px] leading-4 text-muted-foreground">{description}</span>
      </span>
      <span className="min-w-0 break-words text-right font-mono text-slate-300">
        {value} <span className="text-muted-foreground">/ {target}</span>{' '}
        {diagnostic ? <span className="text-cyan-200">敏感度診斷 · 非門檻</span> : <StatusText tone={gateResultTone(pass)} className="font-sans">{gateResultLabel(pass)}</StatusText>}
      </span>
    </div>
  )
}

function DiagnosticMetric({
  label,
  description,
  value,
  role,
}: {
  label: string
  description: string
  value: string
  role: string
}) {
  return (
    // 名稱與數值同一列、說明與角色在下一列：窄欄時名稱換行，不被數值欄擠到截字。
    <div className="min-w-0 border-b border-slate-800/60 py-1 last:border-0">
      <div className="flex items-baseline justify-between gap-2">
        <span className="min-w-0 break-words text-muted-foreground">{label}</span>
        <span className="shrink-0 text-right font-mono text-slate-300">{value}</span>
      </div>
      <div className="mt-0.5 flex flex-wrap items-baseline justify-between gap-x-2 text-[10px] leading-4">
        <span className="min-w-0 text-muted-foreground">{description}</span>
        <span className="text-cyan-200">{role}</span>
      </div>
    </div>
  )
}

function StrategyGateDetails({ row, gate, onOpenAtomicV7 }: { row: LearningRow; gate: StrategyPromotionGate | undefined; onOpenAtomicV7: () => void }) {
  if (!gate) return <DataState kind="empty" className="mt-3 px-0" title="升級門檻資料尚未取得" />
  const thresholds = gate.thresholds
  const evidence = gate.evidence
  const isActiveIncumbent = gate.strategy_status === 'active'
  const isNavOwner = gate.gate_policy === 'original_paired_daily_nav'
  const isS12ExecutionOwner = row.learning.reward_owner === 's12_execution_replay_v3_net'
  const hardGates = [
    { label: '可評估決策數', description: 'PIT 欄位齊全、可公平判定策略是否命中的決策筆數。', value: String(evidence.decisions), target: `>= ${thresholds.min_evaluable_decisions}`, pass: evidence.decisions >= thresholds.min_evaluable_decisions },
    { label: '成熟報酬樣本', description: '已走完結果窗並扣除交易成本、可計算績效的樣本數。', value: String(evidence.samples), target: `>= ${thresholds.min_reward_samples}`, pass: evidence.samples >= thresholds.min_reward_samples },
    { label: '成熟交易日數', description: '至少有一筆報酬成熟、可納入每日統計的不同交易日數。', value: String(evidence.mature_dates), target: `>= ${thresholds.min_mature_dates}`, pass: evidence.mature_dates >= thresholds.min_mature_dates },
  ]
  const diagnostics = [
    { label: '型態命中率', description: '用來檢查 setup 是否過窄或資料斷線；稀有型態不因通用命中率被淘汰。', value: pct(evidence.match_rate), role: '僅供診斷 · 非門檻' },
    { label: '勝率', description: '必須搭配平均獲利／虧損幅度解讀；不以共用 52%／48% 判定升降級。', value: pct(evidence.hit_rate), role: '僅供診斷 · 非門檻' },
    {
      label: isS12ExecutionOwner ? '扣成本平均 R' : '相對基準扣成本平均 Alpha',
      description: isS12ExecutionOwner ? '每筆執行 replay 扣除成本後的平均 R multiple。' : '先扣來回成本，再扣同產業／市場同期報酬；此診斷不是配對 NAV 報酬。',
      value: rewardMetric(evidence.avg_return_pct, row.learning.reward_unit),
      role: isActiveIncumbent ? 'Active 權重輸入 · 非門檻' : '僅供診斷 · 非門檻',
    },
    { label: '日期 Alpha 均值 LCB90', description: '平均 Alpha 的單側 90% 下界，不代表每天或每筆交易都不會虧損；升級依實際替換 owner 的原始證據。', value: rewardMetric(evidence.date_return_lcb90, row.learning.reward_unit), role: '僅供診斷 · 非門檻' },
    { label: '日期投組 Alpha 曲線 MDD', description: '成熟日期相對基準扣成本 Alpha 複利曲線的回撤；不是單一股票一天的漲跌幅，目前僅供診斷。', value: rewardMetric(evidence.max_drawdown_pct, row.learning.reward_unit), role: '僅供診斷 · 非門檻' },
  ]
  return (
    <div className="mt-3 border-t border-slate-800 pt-3 text-[11px]">
      <div className="mb-1 flex items-center justify-between gap-2">
        <span className="font-semibold text-slate-300">{isActiveIncumbent ? 'Active：成熟度與權重監控' : isNavOwner ? 'Candidate → Active：原始配對 NAV' : 'Candidate evidence → Active：Atomic V7'}</span>
        <span className="text-muted-foreground">路由樣本外診斷（原 Shadow A；無發布權）</span>
      </div>
      <p className="mb-2 rounded-md border border-white/[0.08] bg-white/[0.03] px-2 py-1.5 text-[10px] leading-4 text-slate-300">{isActiveIncumbent ? 'Active 不再用共用勝率或 MDD hard gate 判定績效降溫；正式 policy 由每個策略自己的 primary-horizon OOS promoted calibration 管理：連續兩個不同 knowledge cutoff 負分才降溫，連續兩個正分才恢復。資料與風控 readiness 仍採 fail-closed；Threshold route comparison 只校準送評路由，不接管策略 lifecycle。' : isNavOwner ? '正式替換由原始配對 NAV 負責；Alpha、命中率與舊 V7 統計保留診斷，不構成另一套 NAV 否決門檻。' : '共用 hard gate 只管 Candidate 的資料可比性與成熟度。平均 Alpha、match rate、hit rate、MDD、LCB90 保留為診斷；正式升級只由 Atomic V7 相對替換管理。'}</p>
      {isNavOwner && !isActiveIncumbent ? <p className="my-2 text-xs leading-5 text-cyan-200">正式替換由原始配對 NAV 負責；下列 Alpha 與命中樣本只作診斷，不換算成 NAV 成熟日。請由指標按鈕查看每一組原始比較。</p> : null}
      {!isNavOwner || isActiveIncumbent ? <section aria-label="共用成熟度門檻">
        <h3 className="text-xs font-semibold text-slate-200">共用成熟度門檻</h3>
        <div className="mt-1 grid gap-x-4 md:grid-cols-2">{hardGates.map((item) => <GateMetric key={item.label} {...item} />)}</div>
      </section> : null}
      {!isActiveIncumbent || isNavOwner ? (
        <section className="mt-3 rounded-xl border border-violet-400/25 bg-violet-400/[0.06] p-3" aria-label={isNavOwner ? '原始配對 NAV 替換指標' : 'Atomic V7 相對替換指標'}>
          <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-2">
                <h3 className="text-xs font-semibold text-violet-100">{isNavOwner ? 'Atomic NAV 原始比較' : 'Atomic V7 相對替換'}</h3>
                <StatusPill status={gate.activation_gate.status}>{activationGateStatusLabel(gate.activation_gate.status)}</StatusPill>
                <span className={['inline-flex items-center gap-1 text-[10px] font-semibold', gateResultClass(activationGatePass(gate.activation_gate.status))].join(' ')}><StatusIcon tone={gateResultTone(activationGatePass(gate.activation_gate.status))} size={10} />{isNavOwner ? '逐組原始判定；不由舊 V7 代判' : gate.activation_gate.required ? gateResultLabel(activationGatePass(gate.activation_gate.status)) + ' · target accepted' : 'owner boundary · 不進入替換判定'}</span>
              </div>
              <p className="mt-1 text-[10px] leading-4 text-muted-foreground">{isNavOwner ? '查看成本後 NAV 比較、原始成熟度、固定檢查點、家族調整證據與歷史發布紀錄。' : gate.activation_gate.required ? '同日 paired、HAC4、完整候選家族 Holm 校正與 cutover firewall；power／10bps 效應參考依版本標示，planning-v2 僅供診斷。' : atomicV7InapplicabilityLabel(gate.activation_gate.applicability_reason)}</p>
            </div>
            <Button type="button" size="sm" variant="outline" className="shrink-0 border-violet-400/30 bg-slate-950/45 text-violet-100 hover:bg-violet-400/[0.12]" onClick={onOpenAtomicV7}>
              {isNavOwner ? '查看原始 NAV 評估' : gate.activation_gate.required ? '查看全門檻' : '查看不適用原因'}
            </Button>
          </div>
        </section>
      ) : null}
      <section className="mt-3 border-t border-slate-800 pt-3" aria-label="觀察指標">
        <h3 className="text-xs font-semibold text-slate-200">觀察指標（不判定通過／失敗）</h3>
        <p className="mt-1 text-[10px] leading-4 text-muted-foreground">這些數值會持續累積以提高解讀可信度，但不是 Candidate 升降級門檻；沒有「待通過」狀態。</p>
        <div className="mt-1 grid gap-x-4 md:grid-cols-2">{diagnostics.map((item) => <DiagnosticMetric key={item.label} {...item} />)}</div>
      </section>
    </div>
  )
}

function CandidateAtomicV7Dialog({
  row,
  gate,
  replacementGate,
  date,
  open,
  onOpenChange,
}: {
  row: LearningRow | null
  gate: StrategyPromotionGate | undefined
  replacementGate: StrategyReplacementGateSummary | null
  date: string | null
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  const navQuery = useQuery({ queryKey: ['strategy-nav-evidence', row?.id, row?.version, date],
    queryFn: () => strategyLabApi.navEvidence(row!.id, row!.version, date!),
    enabled: open && row != null && date != null, retry: false })
  const replacementOwner = navQuery.data?.current_replacement_owner
    ?? replacementGate?.replacement_owner ?? 'unavailable'
  const [phase, setPhase] = useState<'prefilter' | 'pair' | 'cutover'>('prefilter')
  useEffect(() => {
    if (open) setPhase('prefilter')
  }, [open, row?.id, row?.version])
  const policy = replacementGate?.policy ?? null
  const run = replacementGate?.latest_run ?? null
  const powerDiagnostic = policy?.policy_version.endsWith('-planning-v2') === true
  const runPowerDiagnostic = String(run?.promotion_gates.statistical_policy_version ?? '').endsWith('-planning-v2')
  const champion = run?.champion_comparison ?? null
  const candidatePortfolio = run?.candidate_portfolio ?? null
  const candidatePrefilters = (replacementGate?.candidate_prefilters ?? []).filter((prefilter) => (
    row != null
    && prefilter.strategy_id === row.id
    && prefilter.strategy_version === row.version
  ))
  const candidateDecisions = (replacementGate?.decisions ?? []).filter((decision) => (
    row != null
    && decision.candidate_strategy_id === row.id
    && decision.candidate_strategy_version === row.version
  ))
  const candidateCutoverEvaluated = candidateDecisions.some((decision) => (
    decision.run_id === run?.run_id && decision.promotion_allowed
  ))
  const prefilter = candidatePrefilters[0] ?? null
  const prefilterNotApplicable = prefilter?.evidence_status === 'not_applicable'
  const prefilterReady = prefilter?.evidence_status === 'ready'
  const prefilterPassed = prefilterReady && prefilter?.production_eligible === true
  const runMetrics = policy && run ? [
    {
      label: 'Full portfolio paired dates',
      description: '最新組合與 champion 的同日比較日期。',
      value: integerMetric(champion?.paired_dates),
      target: '>= ' + policy.min_paired_dates,
      pass: champion?.paired_dates == null ? null : champion.paired_dates >= policy.min_paired_dates,
    },
    {
      label: 'Full portfolio effective dates',
      description: 'HAC 調整後的有效樣本數。',
      value: numericMetric(champion?.effective_paired_dates, 1),
      target: '>= ' + policy.min_effective_paired_dates,
      pass: policyGateBoolean(run.promotion_gates.full_portfolio_effective_sample_pass),
    },
    {
      label: 'Full portfolio paired LCB95 HAC',
      description: '相對 champion 的 paired residual delta 單側 95% HAC 下界。',
      value: percentageMetric(champion?.paired_residual_delta_lcb95_hac),
      target: '> 0%',
      pass: policyGateBoolean(run.promotion_gates.full_portfolio_positive_cost_net_lcb95_hac),
    },
    {
      label: 'Full portfolio power',
      description: '以觀察到的 HAC 變異及固定 10bps 效應估計敏感度；非獨立事前 power，整體使用 family alpha（非 pair Holm local alpha）。',
      value: pct(champion?.power_at_minimum_economic_delta),
      target: (runPowerDiagnostic ? '規劃參考 ' : '>= ') + pct(policy.min_power_at_minimum_economic_delta),
      pass: policyGateBoolean(run.promotion_gates.full_portfolio_power_80pct_pass),
      diagnostic: runPowerDiagnostic,
    },
    {
      label: 'Full portfolio absolute LCB95 HAC',
      description: '替換後 Candidate portfolio 的絕對 cost-net HAC 下界。',
      value: percentageMetric(candidatePortfolio?.absolute_lcb95_hac),
      target: '> ' + percentageMetric(policy.min_final_portfolio_absolute_cost_net_lcb95_hac_exclusive),
      pass: policyGateBoolean(run.promotion_gates.full_portfolio_absolute_cost_net_lcb95_hac),
    },
    {
      label: 'Full portfolio absolute mean',
      description: '替換後組合的絕對 cost-net 平均報酬。',
      value: percentageMetric(candidatePortfolio?.absolute_mean),
      target: '> 0%',
      pass: candidatePortfolio?.absolute_mean == null ? null : candidatePortfolio.absolute_mean > 0,
    },
    {
      label: 'Full portfolio MDD baseline / final',
      description: '替換後組合 MDD 不得比 baseline 惡化超過政策容許值。',
      value: percentageMetric(run.portfolio_risk.baseline_max_drawdown) + ' / ' + percentageMetric(run.portfolio_risk.final_max_drawdown),
      target: 'degradation <= ' + pct(policy.max_drawdown_degradation),
      pass: run.portfolio_risk.baseline_max_drawdown == null || run.portfolio_risk.final_max_drawdown == null
        ? null
        : run.portfolio_risk.final_max_drawdown >= run.portfolio_risk.baseline_max_drawdown - policy.max_drawdown_degradation,
    },
    {
      label: 'Full portfolio turnover baseline / final',
      description: '替換後組合 turnover 增加不得超過政策容許值。',
      value: percentageMetric(run.portfolio_risk.baseline_turnover) + ' / ' + percentageMetric(run.portfolio_risk.final_turnover),
      target: 'increase <= ' + pct(policy.max_turnover_increase),
      pass: run.portfolio_risk.turnover_pass,
    },
    {
      label: 'Full portfolio return correlation',
      description: '與 baseline 高度重複時，必須同時證明 MDD 或 turnover 改善。',
      value: numericMetric(run.portfolio_risk.return_correlation, 3),
      target: '<= ' + numericMetric(policy.max_duplicate_return_correlation, 2) + ' or risk improvement',
      pass: run.portfolio_risk.correlation_pass,
    },
    {
      label: 'Production owner count',
      description: 'Atomic one-in-one-out 前後正式 owner 數量。',
      value: integerMetric(run.production_owner_count_before) + ' → ' + integerMetric(run.production_owner_count_after),
      target: 'unchanged',
      pass: policyGateBoolean(run.promotion_gates.active_count_unchanged),
    },
    {
      label: 'Serving owner coverage',
      description: 'Registry Active 與 serving owner 必須完整一致。',
      value: gateResultLabel(run.serving_owner_coverage_complete),
      target: '通過',
      pass: run.serving_owner_coverage_complete,
    },
    {
      label: 'Holm-accepted replacement exists',
      description: '至少一組 pair 通過該版本的 HAC、Holm 與 pair risk gates；planning-v2 不以 power 另行否決。',
      value: gateResultLabel(policyGateBoolean(run.promotion_gates.accepted_hac_holm_replacement_exists)),
      target: '通過',
      pass: policyGateBoolean(run.promotion_gates.accepted_hac_holm_replacement_exists),
    },
    {
      label: 'Atomic one-in-one-out contract',
      description: 'Candidate 升 Active 與 incumbent 降 Candidate 必須在同一原子 cutover。',
      value: gateResultLabel(policyGateBoolean(run.promotion_gates.registry_cutover_is_atomic_one_in_one_out)),
      target: '通過',
      pass: policyGateBoolean(run.promotion_gates.registry_cutover_is_atomic_one_in_one_out),
    },
    {
      label: 'Full portfolio all gates',
      description: '完整 portfolio firewall 的合成判定。',
      value: gateResultLabel(policyGateBoolean(run.promotion_gates.full_portfolio_all_gates_pass)),
      target: '通過',
      pass: policyGateBoolean(run.promotion_gates.full_portfolio_all_gates_pass),
    },
  ] : []
  const notEvaluatedPairMetrics = policy ? [
    { label: 'Paired dates', description: 'Candidate 與 incumbent 的同日 PIT pair。', value: '未評估', target: '>= ' + policy.min_paired_dates, pass: null },
    { label: 'Effective paired dates', description: 'HAC 自相關調整後的有效 paired 樣本。', value: '未評估', target: '>= ' + policy.min_effective_paired_dates, pass: null },
    { label: 'HAC lag', description: 'Newey-West Bartlett dependence adjustment。', value: '未評估', target: '= ' + policy.hac_lag, pass: null },
    { label: 'Paired delta LCB95 HAC', description: 'Candidate 取代 incumbent 的正式 improvement confidence gate。', value: '未評估', target: '> ' + percentageMetric(policy.min_paired_delta_lcb95_hac_exclusive), pass: null },
    { label: 'Holm adjusted significance', description: '同一比較 family 的 Holm-Bonferroni 校正。', value: '未評估', target: 'adjusted p <= ' + numericMetric(policy.familywise_alpha, 3), pass: null },
    { label: 'Power at minimum economic delta', description: '固定效應與觀察變異的敏感度，不是已獨立驗證的事前檢定力。', value: '未評估', target: '參考 ' + pct(policy.min_power_at_minimum_economic_delta), pass: null, diagnostic: powerDiagnostic },
    { label: 'Candidate absolute cost-net mean', description: 'Candidate 自身扣成本絕對報酬。', value: '未評估', target: '> ' + percentageMetric(policy.min_candidate_absolute_cost_net_mean_exclusive), pass: null },
    { label: 'Candidate absolute LCB95 HAC', description: 'Candidate 自身絕對報酬安全下界。', value: '未評估', target: '> ' + percentageMetric(policy.min_candidate_absolute_cost_net_lcb95_hac_exclusive), pass: null },
    { label: 'MDD Candidate / incumbent', description: 'Candidate MDD 不得 materially worse。', value: '未評估', target: 'degradation <= ' + pct(policy.max_drawdown_degradation), pass: null },
    { label: 'Turnover Candidate / incumbent', description: 'Candidate turnover 增幅限制。', value: '未評估', target: 'increase <= ' + pct(policy.max_turnover_increase), pass: null },
    { label: 'Return correlation', description: '高相關時必須改善 MDD 或 turnover。', value: '未評估', target: '<= ' + numericMetric(policy.max_duplicate_return_correlation, 2) + ' or risk improvement', pass: null },
  ] : []
  const notEvaluatedCutoverMetrics = policy ? [
    { label: 'Full portfolio paired dates', description: '此 Candidate 尚未進入 final cutover portfolio。', value: '未評估', target: '>= ' + policy.min_paired_dates, pass: null },
    { label: 'Full portfolio effective dates', description: 'HAC 調整後的有效樣本。', value: '未評估', target: '>= ' + policy.min_effective_paired_dates, pass: null },
    { label: 'Full portfolio paired LCB95 HAC', description: '相對 champion 的 final portfolio improvement gate。', value: '未評估', target: '> 0%', pass: null },
    { label: 'Full portfolio power', description: '固定效應的 family-alpha 敏感度診斷。', value: '未評估', target: '參考 ' + pct(policy.min_power_at_minimum_economic_delta), pass: null, diagnostic: powerDiagnostic },
    { label: 'Full portfolio absolute LCB95 HAC', description: 'Final portfolio 絕對 cost-net safety gate。', value: '未評估', target: '> ' + percentageMetric(policy.min_final_portfolio_absolute_cost_net_lcb95_hac_exclusive), pass: null },
    { label: 'Full portfolio absolute mean', description: 'Final portfolio 絕對 cost-net mean。', value: '未評估', target: '> 0%', pass: null },
    { label: 'Full portfolio MDD baseline / final', description: 'Final portfolio MDD 惡化限制。', value: '未評估', target: 'degradation <= ' + pct(policy.max_drawdown_degradation), pass: null },
    { label: 'Full portfolio turnover baseline / final', description: 'Final portfolio turnover 增加限制。', value: '未評估', target: 'increase <= ' + pct(policy.max_turnover_increase), pass: null },
    { label: 'Full portfolio return correlation', description: '高相關時必須改善 MDD 或 turnover。', value: '未評估', target: '<= ' + numericMetric(policy.max_duplicate_return_correlation, 2) + ' or risk improvement', pass: null },
    { label: 'Production owner count', description: 'Atomic one-in-one-out 前後 owner 數量。', value: '未評估', target: 'unchanged', pass: null },
    { label: 'Serving owner coverage', description: 'Registry Active 與 serving owner 完整一致。', value: '未評估', target: '通過', pass: null },
    { label: 'Holm-accepted replacement exists', description: '至少一組 replacement 通過 pair gates。', value: '未評估', target: '通過', pass: null },
    { label: 'Atomic one-in-one-out contract', description: '升級與降級必須同一原子 cutover。', value: '未評估', target: '通過', pass: null },
    { label: 'Full portfolio all gates', description: 'Final cutover firewall 合成判定。', value: '未評估', target: '通過', pass: null },
  ] : []
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="grid max-h-[min(92dvh,920px)] w-[calc(100vw-1rem)] grid-rows-[auto_minmax(0,1fr)] gap-3 overflow-hidden border-slate-700 bg-slate-950 p-0 text-slate-100 sm:max-w-[96vw] xl:max-w-[1500px]">
        <DialogHeader className="border-b border-slate-800 px-5 pb-4 pt-5">
          <div className="flex flex-wrap items-center gap-2 pr-8">
            <DialogTitle className="text-xl">{row?.name ?? 'Strategy'} · 原始替換評估</DialogTitle>
            <Badge variant="outline">{replacementOwner === 'original_paired_daily_nav' ? 'NAV owner' : replacementOwner === 'legacy_atomic_v7' ? 'Legacy V7 owner' : 'Owner 待驗證'}</Badge>
          </div>
          <DialogDescription className="max-w-5xl text-left text-xs leading-5 text-slate-400">
            只顯示 {row ? [row.id, row.version].join(':') : '目前 Candidate'} 的 actual／target／pass。灰色「尚無判定」代表該門檻尚未執行，不等於未通過。
          </DialogDescription>
        </DialogHeader>
        <div className="min-h-0 space-y-4 overflow-y-auto pb-5">
        <StrategyNavEvidence data={navQuery.data} loading={navQuery.isFetching} error={navQuery.error} onRetry={() => { void navQuery.refetch() }} />
        {replacementOwner === 'legacy_atomic_v7' ? <section className="space-y-3" aria-label="目前 Legacy V7 門檻">
        <h3 className="mx-5 text-sm font-semibold text-slate-300">目前 Legacy V7 門檻</h3>
        {policy ? <p className="mx-5 rounded-lg border border-slate-800 bg-slate-900/40 px-3 py-2 font-mono text-[10px] text-muted-foreground">policy {policy.policy_version} · run {run?.run_id ?? '尚無'} · as-of {run?.as_of_date ?? '尚無'}</p> : <DataState kind="empty" className="mx-5" title="替換政策資料尚未取得" />}
        <nav className="grid gap-2 px-5 md:grid-cols-3" aria-label="Atomic V7 phases">
          <button type="button" aria-selected={phase === 'prefilter'} onClick={() => setPhase('prefilter')} className={['rounded-xl border px-4 py-3 text-left transition focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-cyan-300/70', phase === 'prefilter' ? 'border-cyan-300/45 bg-cyan-300/[0.1] text-cyan-50' : 'border-slate-800 bg-slate-900/40 text-slate-400 hover:border-slate-700'].join(' ')}>
            <span className="block text-[10px] font-semibold tracking-[0.14em]">PHASE A</span>
            <span className="mt-1 block text-sm font-semibold">Candidate prefilter</span>
            <span className="mt-1 block text-[10px]">{prefilterNotApplicable ? '不適用此 owner' : candidatePrefilters.length ? (prefilterPassed ? '通過' : prefilterReady ? '未通過' : '證據待累積') : '尚無 evidence'}</span>
          </button>
          <button type="button" aria-selected={phase === 'pair'} onClick={() => setPhase('pair')} className={['rounded-xl border px-4 py-3 text-left transition focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-violet-300/70', phase === 'pair' ? 'border-violet-300/45 bg-violet-300/[0.1] text-violet-50' : 'border-slate-800 bg-slate-900/40 text-slate-400 hover:border-slate-700'].join(' ')}>
            <span className="block text-[10px] font-semibold tracking-[0.14em]">PHASE B</span>
            <span className="mt-1 block text-sm font-semibold">Candidate vs Active</span>
            <span className="mt-1 block text-[10px]">{candidateDecisions.length} 組 pair</span>
          </button>
          <button type="button" aria-selected={phase === 'cutover'} onClick={() => setPhase('cutover')} className={['rounded-xl border px-4 py-3 text-left transition focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-sky-300/70', phase === 'cutover' ? 'border-sky-300/45 bg-sky-300/[0.1] text-sky-50' : 'border-slate-800 bg-slate-900/40 text-slate-400 hover:border-slate-700'].join(' ')}>
            <span className="block text-[10px] font-semibold tracking-[0.14em]">PHASE C</span>
            <span className="mt-1 block text-sm font-semibold">Atomic cutover firewall</span>
            <span className="mt-1 block text-[10px]">{candidateCutoverEvaluated ? '已連結本 Candidate' : '尚未評估'}</span>
          </button>
        </nav>
        <div className="px-5 pb-5">
        <div className={phase === 'prefilter' ? 'min-h-0' : 'hidden'}>
      {policy && candidatePrefilters.length > 0 ? (
        <section className="rounded-xl border border-cyan-400/20 bg-cyan-400/[0.04] p-4">
          <h3 className="text-xs font-semibold text-cyan-100">A. Candidate prefilter actual / target / pass</h3>
          <p className="mt-2 text-[11px] leading-5 text-muted-foreground">這三道 prefilter 只套用 Challenger Candidate，決定它能否形成 Candidate → incumbent pair；incumbent Active 是同日 portfolio benchmark，雙方比較值列在下方 pair inspector。</p>
          <div className="mt-2 grid gap-2">
            {candidatePrefilters.map((prefilter) => {
              if (prefilter.evidence_status === 'not_applicable') {
                return (
                  <article key={[prefilter.strategy_id, prefilter.strategy_version].join(':')} className="rounded-lg border border-slate-700 bg-slate-900/50 p-4">
                    <div className="flex flex-wrap items-center gap-2">
                      <span className="text-xs font-semibold text-slate-200">{compactStrategyId(prefilter.strategy_id)}</span>
                      <Badge variant="outline" className="border-slate-600 bg-slate-800 text-slate-300">Atomic V7 不適用</Badge>
                    </div>
                    <p className="mt-2 text-sm leading-6 text-slate-300">{atomicV7InapplicabilityLabel(prefilter.applicability_reason)}</p>
                    <p className="mt-2 text-[10px] leading-4 text-muted-foreground">此狀態不是 prefilter failed，也不是資料尚未具備；因此不顯示 0 observations、0 weight 或虛構的 pass/fail。</p>
                  </article>
                )
              }
              const evidenceReady = prefilter.evidence_status === 'ready'
              const prefilterPassed = evidenceReady && prefilter.production_eligible === true
              const prefilterFailed = evidenceReady && prefilter.production_eligible === false
              const prefilterStatus = prefilterPassed
                ? 'prefilter-pass'
                : prefilterFailed
                  ? 'prefilter-failed'
                  : 'evidence-missing（持續累積）'
              const metrics = [
                {
                  label: 'Candidate observation dates',
                  description: 'Date-clustered marginal-edge 有效觀察日期。',
                  value: integerMetric(prefilter.observation_dates),
                  target: '>= ' + policy.candidate_prefilter_min_observation_dates,
                  pass: !evidenceReady || prefilter.observation_dates == null
                    ? null
                    : prefilter.observation_dates >= policy.candidate_prefilter_min_observation_dates,
                },
                {
                  label: 'Candidate marginal-edge LCB90',
                  description: 'Leave-one-strategy-out date-clustered marginal edge 的單側 90% 下界。',
                  value: percentageMetric(prefilter.marginal_edge_lcb90),
                  target: '> ' + percentageMetric(policy.candidate_prefilter_min_marginal_edge_lcb90_exclusive),
                  pass: !evidenceReady || prefilter.marginal_edge_lcb90 == null
                    ? null
                    : prefilter.marginal_edge_lcb90 > policy.candidate_prefilter_min_marginal_edge_lcb90_exclusive,
                },
                {
                  label: 'Candidate absolute hit-return mean',
                  description: 'Candidate 命中樣本扣除成本後的 absolute mean。',
                  value: percentageMetric(prefilter.absolute_hit_return_mean),
                  target: '> ' + percentageMetric(policy.candidate_prefilter_min_absolute_hit_return_mean_exclusive),
                  pass: !evidenceReady || prefilter.absolute_hit_return_mean == null
                    ? null
                    : prefilter.absolute_hit_return_mean > policy.candidate_prefilter_min_absolute_hit_return_mean_exclusive,
                },
              ]
              const passedMetrics = metrics.filter((metric) => metric.pass === true)
              const failedMetrics = metrics.filter((metric) => metric.pass === false)
              return (
                <article key={[prefilter.strategy_id, prefilter.strategy_version].join(':')} className="rounded-lg border border-slate-800 bg-slate-950/40 p-3">
                  <div className="text-xs">
                    <span className="text-slate-300">{compactStrategyId(prefilter.strategy_id)}</span>
                    <span className={['ml-2 rounded border px-1.5 py-0.5', statusClass(prefilterPassed ? 'accepted' : prefilterFailed ? 'rejected' : 'pending_maturity')].join(' ')}>{prefilterStatus}</span>
                  </div>
                  <p className="mt-2 font-mono text-[10px] text-muted-foreground">{prefilter.strategy_version} · evidence {prefilter.evidence_status} · observations {evidenceReady ? integerMetric(prefilter.candidate_observations) : '資料尚未具備'} · marginal mean {percentageMetric(prefilter.marginal_edge_mean)} · raw weight {evidenceReady ? percentageMetric(prefilter.production_weight_raw) : '資料尚未具備'}</p>
                  {evidenceReady ? (
                    <div className={['mt-3 rounded-lg border px-3 py-2', failedMetrics.length ? 'border-fail/30 bg-fail/[0.06]' : 'border-ok/30 bg-ok/[0.06]'].join(' ')} role="status">
                      <p className="flex items-center gap-1.5 text-xs font-semibold text-slate-100"><StatusIcon tone={failedMetrics.length ? 'fail' : 'ok'} />Prefilter verdict：通過 {passedMetrics.length} / {metrics.length} · 未通過 {failedMetrics.length} / {metrics.length}</p>
                      {failedMetrics.length ? (
                        <ul className="mt-1 space-y-1 text-[10px] leading-4 text-slate-200">
                          {failedMetrics.map((metric) => <li key={metric.label}>未通過：{metric.label}（actual {metric.value}；target {metric.target}）</li>)}
                        </ul>
                      ) : null}
                    </div>
                  ) : (
                    <p className="mt-3 rounded-lg border border-cyan-400/20 bg-cyan-400/[0.05] px-3 py-2 text-[10px] leading-4 text-cyan-100/80">此 Candidate 適用 Atomic V7，但最新 run 尚未產生可判定 evidence；門檻保持尚無判定，不投影成 0 或 failed。</p>
                  )}
                  <div className="mt-2 grid gap-x-4 md:grid-cols-2">{metrics.map((metric) => <GateMetric key={metric.label} {...metric} />)}</div>
                </article>
              )
            })}
          </div>
        </section>
      ) : policy ? (
        <section className="mt-3 rounded-lg border border-cyan-400/20 bg-cyan-400/[0.04] p-3">
          <h3 className="text-xs font-semibold text-cyan-100">A. Candidate prefilter actual / target / pass</h3>
          <p className="mt-1 text-[11px] leading-5 text-muted-foreground">目前沒有此 Candidate 的 prefilter evidence；actual 顯示資料尚未具備，三道 target 仍完整保留，不會誤標成 pending pair 或 failed。</p>
          <div className="mt-2 grid gap-x-4 md:grid-cols-2">
            <GateMetric label="Candidate observation dates" description="Date-clustered marginal-edge 有效觀察日期。" value="資料尚未具備" target={'>= ' + policy.candidate_prefilter_min_observation_dates} pass={null} />
            <GateMetric label="Candidate marginal-edge LCB90" description="Leave-one-strategy-out marginal edge 單側 90% 下界。" value="資料尚未具備" target={'> ' + percentageMetric(policy.candidate_prefilter_min_marginal_edge_lcb90_exclusive)} pass={null} />
            <GateMetric label="Candidate absolute hit-return mean" description="Candidate 命中樣本扣成本後 absolute mean。" value="資料尚未具備" target={'> ' + percentageMetric(policy.candidate_prefilter_min_absolute_hit_return_mean_exclusive)} pass={null} />
          </div>
        </section>
      ) : null}
        </div>
        <div className={phase === 'pair' ? 'min-h-0' : 'hidden'}>
      {candidateDecisions.length ? (
        <div className="grid gap-3">
          <h3 className="text-xs font-semibold text-violet-100">B. Candidate vs Active pair actual / target / pass</h3>
          {candidateDecisions.map((decision) => {
            const mddPass = decision.candidate_max_drawdown == null || decision.incumbent_max_drawdown == null || !policy
              ? null
              : decision.candidate_max_drawdown >= decision.incumbent_max_drawdown - policy.max_drawdown_degradation
            const turnoverPass = decision.candidate_turnover == null || decision.incumbent_turnover == null || !policy
              ? null
              : decision.candidate_turnover <= decision.incumbent_turnover + policy.max_turnover_increase
            const correlationPass = decision.return_correlation == null || !policy
              ? null
              : decision.return_correlation <= policy.max_duplicate_return_correlation
                || (
                  decision.candidate_max_drawdown != null
                  && decision.incumbent_max_drawdown != null
                  && decision.candidate_turnover != null
                  && decision.incumbent_turnover != null
                  && (
                    decision.candidate_max_drawdown > decision.incumbent_max_drawdown
                    || decision.candidate_turnover < decision.incumbent_turnover
                  )
                )
            const pairMetrics = policy ? [
              {
                label: 'Statistical policy',
                description: '此 pair 實際使用的統計政策版本。',
                value: decision.statistical_policy_version ?? '資料尚未具備',
                target: policy.policy_version,
                pass: decision.statistical_policy_version == null ? null : decision.statistical_policy_version === policy.policy_version,
              },
              {
                label: 'Paired dates',
                description: 'Candidate 與 incumbent 在相同 PIT 日期形成的 portfolio pair。',
                value: integerMetric(decision.paired_dates),
                target: '>= ' + policy.min_paired_dates,
                pass: decision.paired_dates >= policy.min_paired_dates,
              },
              {
                label: 'Effective paired dates',
                description: '依自相關調整後的有效 paired 樣本。',
                value: numericMetric(decision.effective_paired_dates, 1),
                target: '>= ' + policy.min_effective_paired_dates,
                pass: decision.effective_paired_dates == null ? null : decision.effective_paired_dates >= policy.min_effective_paired_dates,
              },
              {
                label: 'HAC lag',
                description: 'Newey-West Bartlett dependence adjustment lag。',
                value: integerMetric(decision.hac_lag),
                target: '= ' + policy.hac_lag,
                pass: decision.hac_lag == null ? null : decision.hac_lag === policy.hac_lag,
              },
              {
                label: 'Paired delta mean',
                description: 'Candidate sleeve 取代 incumbent 後的平均 residual delta；MED 是 power reference，不是獨立 hard gate。',
                value: percentageMetric(decision.paired_delta_mean),
                target: 'MED ref ' + percentageMetric(decision.minimum_economic_delta ?? policy.minimum_economic_paired_delta),
                pass: null,
              },
              {
                label: 'Paired delta LCB90 IID',
                description: 'Legacy IID 診斷值；正式判定使用 LCB95 HAC。',
                value: percentageMetric(decision.paired_delta_lcb90),
                target: 'diagnostic only',
                pass: null,
              },
              {
                label: 'Paired delta HAC SE',
                description: 'Paired delta 的 HAC standard error。',
                value: percentageMetric(decision.paired_delta_hac_standard_error),
                target: 'reported',
                pass: null,
              },
              {
                label: 'Paired delta LCB95 HAC',
                description: '正式 paired improvement confidence gate。',
                value: percentageMetric(decision.paired_delta_lcb95_hac),
                target: '> ' + percentageMetric(policy.min_paired_delta_lcb95_hac_exclusive),
                pass: decision.paired_delta_lcb95_hac == null ? null : decision.paired_delta_lcb95_hac > policy.min_paired_delta_lcb95_hac_exclusive,
              },
              {
                label: 'One-sided p / Holm local α',
                description: '同一 family 內依 Holm rank 使用 local alpha。',
                value: numericMetric(decision.paired_delta_one_sided_p_value, 6) + ' / ' + numericMetric(decision.holm_local_alpha, 6),
                target: 'p <= local α',
                pass: decision.holm_rejected,
              },
              {
                label: 'Holm family / rank',
                description: '多重比較 family 大小與此 pair 的排序。',
                value: integerMetric(decision.holm_family_size) + ' / ' + integerMetric(decision.holm_rank),
                target: 'metadata present',
                pass: decision.holm_family_size == null || decision.holm_rank == null ? null : true,
              },
              {
                label: 'Holm adjusted p',
                description: 'Family-wise adjusted p-value。',
                value: numericMetric(decision.holm_adjusted_p_value, 6),
                target: '<= ' + numericMetric(policy.familywise_alpha, 3),
                pass: decision.holm_rejected,
              },
              {
                label: 'Power at minimum economic delta',
                description: '固定 10bps 效應、此 pair Holm local alpha 與觀察 HAC 變異的敏感度；planning-v2 僅供規劃參考。',
                value: pct(decision.paired_delta_power_at_minimum_economic_delta),
                target: '>= ' + pct(policy.min_power_at_minimum_economic_delta),
                diagnostic: decision.statistical_policy_version?.endsWith('-planning-v2') === true,
                pass: decision.paired_delta_power_at_minimum_economic_delta == null
                  ? null
                  : decision.paired_delta_power_at_minimum_economic_delta >= policy.min_power_at_minimum_economic_delta,
              },
              {
                label: 'Candidate absolute mean',
                description: 'Candidate 自身 absolute cost-net mean。',
                value: percentageMetric(decision.candidate_absolute_cost_net_mean),
                target: '> ' + percentageMetric(policy.min_candidate_absolute_cost_net_mean_exclusive),
                pass: decision.candidate_absolute_cost_net_mean == null
                  ? null
                  : decision.candidate_absolute_cost_net_mean > policy.min_candidate_absolute_cost_net_mean_exclusive,
              },
              {
                label: 'Candidate absolute effective dates',
                description: 'Candidate absolute return 的 HAC 有效樣本。',
                value: numericMetric(decision.candidate_absolute_effective_dates, 1),
                target: 'reported',
                pass: decision.candidate_absolute_effective_dates == null ? null : true,
              },
              {
                label: 'Candidate absolute HAC SE',
                description: 'Candidate absolute cost-net mean 的 HAC standard error。',
                value: percentageMetric(decision.candidate_absolute_hac_standard_error),
                target: 'reported',
                pass: null,
              },
              {
                label: 'Candidate absolute LCB95 HAC',
                description: 'Candidate 自身的 absolute safety gate。',
                value: percentageMetric(decision.candidate_absolute_cost_net_lcb95_hac),
                target: '> ' + percentageMetric(policy.min_candidate_absolute_cost_net_lcb95_hac_exclusive),
                pass: decision.candidate_absolute_cost_net_lcb95_hac == null
                  ? null
                  : decision.candidate_absolute_cost_net_lcb95_hac > policy.min_candidate_absolute_cost_net_lcb95_hac_exclusive,
              },
              {
                label: 'MDD Candidate / incumbent',
                description: 'Candidate MDD 不得比 incumbent 惡化超過容許值。',
                value: percentageMetric(decision.candidate_max_drawdown) + ' / ' + percentageMetric(decision.incumbent_max_drawdown),
                target: 'degradation <= ' + pct(policy.max_drawdown_degradation),
                pass: mddPass,
              },
              {
                label: 'Turnover Candidate / incumbent',
                description: 'Candidate turnover 不得比 incumbent 增加超過容許值。',
                value: numericMetric(decision.candidate_turnover, 3) + ' / ' + numericMetric(decision.incumbent_turnover, 3),
                target: 'increase <= ' + numericMetric(policy.max_turnover_increase, 3),
                pass: turnoverPass,
              },
              {
                label: 'Return correlation',
                description: '高相關時必須同時證明 MDD 或 turnover 改善。',
                value: numericMetric(decision.return_correlation, 3),
                target: '<= ' + numericMetric(policy.max_duplicate_return_correlation, 2) + ' or risk improvement',
                pass: correlationPass,
              },
            ] : []
            return (
              <article key={decision.decision_id || [decision.candidate_strategy_id, decision.replaced_strategy_id].join(':')} className="rounded-lg border border-slate-800 bg-slate-900/40 p-3 text-xs">
                <div>
                  <span className="text-slate-300">{compactStrategyId(decision.candidate_strategy_id)} → {compactStrategyId(decision.replaced_strategy_id)}</span>
                  <span className={['ml-2 rounded border px-1.5 py-0.5', statusClass(decision.status)].join(' ')}>{decision.status}</span>
                </div>
                <p className="mt-2 font-mono text-[10px] text-muted-foreground">decision {decision.decision_id} · run {decision.run_id} · {decision.as_of_date} · {decision.replacement_scope ?? 'scope unavailable'}</p>
                <div className="mt-2 grid gap-x-4 md:grid-cols-2">{pairMetrics.map((metric) => <GateMetric key={metric.label} {...metric} />)}</div>
                {decision.rejection_reasons.length > 0 ? <p className="mt-2 text-amber-200">rejection: {decision.rejection_reasons.join(', ').replace(/_/g, ' ')}</p> : null}
              </article>
            )
          })}
        </div>
      ) : (
        <section className="mt-3 rounded-lg border border-violet-400/20 bg-violet-400/[0.04] p-3">
          <h3 className="text-xs font-semibold text-violet-100">B. Candidate vs Active pair actual / target / pass</h3>
          <p className="mt-1 text-[11px] leading-5 text-muted-foreground">Pair verdict：not-evaluated。{prefilterPassed ? 'Prefilter 已通過，但本輪尚未形成可稽核 pair。' : 'Prefilter 尚未通過或 evidence pending，因此 pair gates 尚未執行。'}</p>
          <div className="mt-2 grid gap-x-4 md:grid-cols-2">{notEvaluatedPairMetrics.map((metric) => <GateMetric key={metric.label} {...metric} />)}</div>
        </section>
      )}
        </div>
        <div className={phase === 'cutover' ? 'min-h-0' : 'hidden'}>
      {policy ? (
        <section className="rounded-xl border border-white/[0.08] bg-white/[0.03] p-4">
          <h3 className="text-xs font-semibold text-slate-300">C. 最終 cutover firewall actual / target / pass</h3>
          <p className="mt-1 text-[10px] leading-4 text-muted-foreground">{candidateCutoverEvaluated ? '此 Candidate 已由 promotion_allowed decision 連到最新 run，以下是它的 final cutover actual。' : '此 Candidate 尚無 promotion_allowed decision identity；不拿其他 Candidate 的 run-level portfolio actual 冒充，所有 final gates 顯示未評估。'}</p>
          <div className="mt-2 grid gap-x-4 md:grid-cols-2">{(candidateCutoverEvaluated ? runMetrics : notEvaluatedCutoverMetrics).map((metric) => <GateMetric key={metric.label} {...metric} />)}</div>
        </section>
      ) : null}
        </div>
        </div>
        </section> : null}
        </div>
      </DialogContent>
    </Dialog>
  )
}
const STRATEGY_GLOSSARY: Array<[string, string]> = [
  ['PIT（當時可知資料）', '只使用那個交易日當下已公開、已入庫的資料，禁止拿未來資訊回頭美化結果。'],
  ['T+5 成熟報酬', '推薦後走完五個交易日，才能知道扣除成本後的真實結果。'],
  ['LCB90', '成熟交易日平均 Alpha 的單側 90% 信賴下界；大於 0 是平均 edge 的統計證據，不代表每天或每筆交易都不會出現負報酬。'],
  ['Pending-buy gate', '最後一道待買資格門。沒通過仍會選股與學習，但不能單靠該策略把推薦送進待買。'],
  ['Gate share', '只在通過待買門檻的策略間比較的相對權重；不是資金配置或下單比例。'],
  ['Blocked／資料尚未具備／不適用', 'Blocked 是必要條件明確失敗；資料尚未具備是證據缺漏；不適用表示這個欄位本來就不屬於該階段。'],
]

function registryLearningRow(spec: StrategySpec): LearningRow {
  return {
    ...spec,
    learning: {
      evidence_available: false,
      reward_owner: 'selection_edge_v4',
      decisions: 0,
      reward_unit: 'return_fraction',
      reward_cost_basis: 'net_after_roundtrip_cost',
      evaluable_decisions: 0,
      unavailable_decisions: 0,
      matched: 0,
      match_rate: null,
      today_decisions: 0,
      today_evaluable_decisions: 0,
      today_unavailable_decisions: 0,
      latest_unavailable_reason_date: null,
      latest_unavailable_reasons: [],
      today_matched: 0,
      rolling_decisions: 0,
      rolling_evaluable_decisions: 0,
      rolling_unavailable_decisions: 0,
      rolling_matched: 0,
      rolling_match_rate: null,
      rolling_sessions: 0,
      samples: 0,
      hit_rate: null,
      avg_return_pct: null,
      max_drawdown_pct: null,
      rolling_samples: 0,
      rolling_hit_rate: null,
      rolling_avg_return_pct: null,
      rolling_max_drawdown_pct: null,
      rolling_reward_dates: 0,
      rolling_date_return_mean: null,
      rolling_date_return_lcb90: null,
      latest_decision_date: null,
      latest_reward_date: null,
      first_decision_date: null,
      first_matched_date: null,
      mature_label_max_date: null,
      reward_state: 'unavailable',
      reward_status_reason: 'reward ledger unavailable',
      status: 'unavailable',
    },
  }
}

function StrategyLedgerGroup({
  title,
  description,
  rows,
  gateById,
  profileById,
  formalPolicyWeights,
  formalOwnerDecisions,
  requestedDate,
  decisionEvidenceHealth,
  empty,
}: {
  title: string
  description: string
  rows: LearningRow[]
  gateById: Map<string, StrategyPromotionGate>
  profileById: Map<string, StrategyEvidenceProfile>
  formalPolicyWeights: Record<string, number>
  formalOwnerDecisions: Record<string, StrategyFormalOwnerDecision>
  requestedDate: string | null
  decisionEvidenceHealth: StrategyLearningResponse['decision_evidence_health']
  empty: string
}) {
  const unavailableReasonLabel = (reason: string) => reason
    .split('|')
    .map((part) => {
      if (part === 'non_discriminative_feature_ref:us_sentiment_score:neutral_market_signal') return '美股情緒資料已取得但為中性；沒有個股差異，不是缺資料'
      if (part === 'missing_feature_ref:us_sentiment_score') return '缺少「美股情緒 × 個股風險曝險」截面值；中性或常數資料不補值、不當成選股訊號'
      if (part === 'missing_feature_ref:margin_balance') return '融資餘額截面 rank 缺值'
      if (part === 'selection_phase_owned_by_s12_execution_replay') return 'S12 由 execution replay 評估，不適用 selection label'
      if (part.startsWith('monthly_revenue_pit_unavailable')) return '月營收 PIT 證據不可用'
      if (part.startsWith('missing_feature_ref:')) return `正規化特徵缺值：${part.slice('missing_feature_ref:'.length)}`
      if (part.startsWith('missing_signal:')) return `原始訊號缺值：${part.slice('missing_signal:'.length)}`
      return part
    })
    .join('、')

  return (
    <section className="sv-readable-card-content h-full overflow-hidden rounded-2xl border border-slate-800 bg-slate-950/70">
      <header className="flex min-h-[112px] flex-wrap items-end justify-between gap-3 border-b border-slate-800 px-4 py-4 lg:px-5">
        <div>
          <h2 className="font-['Space_Grotesk'] text-lg font-semibold text-slate-100">{title}</h2>
          <p className="mt-1 max-w-3xl text-sm leading-6 text-muted-foreground">{description}</p>
        </div>
        <Badge variant="outline" className="border-slate-700 bg-slate-900 text-slate-300">{rows.length} strategies</Badge>
      </header>

      <div className="grid grid-cols-1 gap-px bg-slate-900">
        {rows.map((row) => {
          const gate = gateById.get(`${row.id}:${row.version}`)
          const profile = profileById.get(`${row.id}:${row.version}`)
          const healthBucket = strategyHealthBucket(row, gate, strategyWeight(formalPolicyWeights, row.id), formalOwnerDecisions[row.id])
          const rewardPending = row.learning.reward_state === 'pending_maturity'
          const rewardMissing = row.learning.reward_state === 'reward_join_missing'
          const noMatches = row.learning.reward_state === 'no_matches'
          const rewardCount = rewardPending ? '等待 T+5' : rewardMissing ? '串接異常' : noMatches ? '尚未命中' : String(row.learning.samples)
          const rollingMature = rewardPending ? '等待 T+5' : rewardMissing ? '串接異常' : noMatches ? '尚未命中' : String(row.learning.rolling_reward_dates)
          const rewardStatusText = rewardMissing
            ? `成熟標籤已到 ${row.learning.mature_label_max_date ?? '未知'}，但 ${row.learning.latest_reward_date ?? '尚無'} 之後仍有正式命中尚未串入報酬；這是資料鏈異常，不是策略未命中。`
            : rewardPending
              ? `已命中，等待 T+5 結果成熟；目前成熟標籤到 ${row.learning.mature_label_max_date ?? '尚無'}。`
              : noMatches
                ? '決策可評估，但目前尚未觸發此策略型態。'
                : row.learning.reward_state === 'ready'
                  ? `成熟績效樣本已更新至 ${row.learning.latest_reward_date ?? '未知'}。`
                  : '策略 evidence 尚未具備。'
          const latestBatchInvalid = decisionEvidenceHealth?.latest_record_status === 'invalid'
          const currentDecisionPending = decisionEvidenceHealth
            ? decisionEvidenceHealth.requested_date_status === 'pending'
            : Boolean(requestedDate && row.learning.today_decisions === 0 && row.learning.latest_decision_date !== requestedDate)
          const currentDecisionLabel = latestBatchInvalid
            ? `${decisionEvidenceHealth?.latest_record_date ?? requestedDate ?? '最新'} decision 批次無效；不歸因為各策略 PIT 缺欄`
            : currentDecisionPending
              ? `${requestedDate} 盤後尚未執行；最新有效 decision date ${decisionEvidenceHealth?.latest_valid_date ?? row.learning.latest_decision_date ?? '無歷史資料'}`
              : `${requestedDate ?? row.learning.latest_decision_date ?? '今日'} 可評估 ${row.learning.today_evaluable_decisions} · 命中 ${row.learning.today_matched} · 實際不可評估 ${row.learning.today_unavailable_decisions}`
          return (
            <article key={`${row.id}:${row.version}`} className="min-w-0 space-y-4 bg-slate-950/70 px-4 py-4 lg:px-5">
              <div className="min-w-0">
                <div className="flex flex-wrap items-center gap-2">
                  <h3 className="min-w-0 flex-1 break-words text-sm font-semibold text-slate-100" title={row.name}>{row.name}</h3>
                  <StatusPill status={row.status}>{statusLabel(row.status)}</StatusPill>
                  <StatusPill status={row.learning.status}>{statusLabel(row.learning.status)}</StatusPill>
                  <StatusPill status={healthBucket === 'execution_eligible' ? 'active' : healthBucket === 'evidence_repair' ? 'reward_join_missing' : 'not_ready'}>{strategyHealthLabel(healthBucket)}</StatusPill>
                </div>
                <p className="mt-1 break-words text-xs text-muted-foreground">{String(row.alphaBucket ?? '').replace(/_/g, ' ')}</p>
              </div>

              <dl className="grid grid-cols-2 gap-2 2xl:grid-cols-3">
                <div className="rounded-lg border border-slate-800/80 bg-slate-900/45 p-2">
                  <dt className="text-xs text-muted-foreground">可評估決策</dt>
                  <dd className="mt-1 font-mono text-sm text-slate-200">{row.learning.evidence_available ? row.learning.evaluable_decisions : '-'}</dd>
                  <div className="mt-1 text-xs text-muted-foreground">{row.learning.evidence_available ? <>實際不可評估 {row.learning.unavailable_decisions} · 總決策 {row.learning.decisions}</> : 'evidence not ready'}</div>
                  <div className={`mt-1 text-xs ${latestBatchInvalid ? 'text-fail' : currentDecisionPending ? 'text-warn' : 'text-cyan-300'}`}>{latestBatchInvalid ? <StatusIcon tone="fail" size={10} /> : currentDecisionPending ? <StatusIcon tone="warn" size={10} /> : null} {currentDecisionLabel}</div>
                  {row.learning.latest_unavailable_reasons.length > 0 && (
                    <div className="mt-1 text-[10px] leading-4 text-amber-200">
                      {row.learning.latest_unavailable_reason_date} 原因：{row.learning.latest_unavailable_reasons
                        .map((item) => `${unavailableReasonLabel(item.reason)} × ${item.count}`)
                        .join('；')}
                    </div>
                  )}
                  <div className="mt-1 text-xs text-muted-foreground">{row.learning.reward_owner === 's12_execution_replay_v3_net' ? 'S12 execution reward' : 'selection edge reward'}</div>
                </div>
                <div className="rounded-lg border border-slate-800/80 bg-slate-900/45 p-2">
                  <dt className="text-xs text-muted-foreground">滾動可評估</dt>
                  <dd className="mt-1 font-mono text-sm text-slate-200">{row.learning.evidence_available ? row.learning.rolling_evaluable_decisions : '-'}</dd>
                  <div className="mt-1 text-xs text-muted-foreground">{row.learning.evidence_available ? <>實際不可評估 {row.learning.rolling_unavailable_decisions} · {row.learning.rolling_sessions} 個決策日</> : 'evidence not ready'}</div>
                </div>
                <div className="rounded-lg border border-slate-800/80 bg-slate-900/45 p-2">
                  <dt className="text-xs text-muted-foreground">累積成熟報酬樣本</dt>
                  <dd className={`mt-1 font-mono text-sm ${rewardMissing ? 'text-fail' : rewardPending || noMatches ? 'text-warn' : 'text-slate-200'}`}>{row.learning.evidence_available ? rewardCount : '-'}</dd>
                  <div className={`mt-1 text-xs leading-4 ${rewardMissing ? 'text-fail' : 'text-muted-foreground'}`}>{rewardStatusText}</div>
                  {row.learning.reward_state === 'ready' && row.learning.latest_reward_date && row.learning.mature_label_max_date && row.learning.latest_reward_date < row.learning.mature_label_max_date && <div className="mt-1 text-[10px] leading-4 text-cyan-300">全域標籤已成熟至 {row.learning.mature_label_max_date}；此策略最新一筆已成熟績效樣本為 {row.learning.latest_reward_date}，兩者之間沒有待串接的正式命中。</div>}
                </div>
                <div className="rounded-lg border border-slate-800/80 bg-slate-900/45 p-2">
                  <dt className="text-xs text-muted-foreground">滾動成熟交易日</dt>
                  <dd className="mt-1 font-mono text-sm text-cyan-200">{row.learning.evidence_available ? rollingMature : '-'}</dd>
                  <div className={`mt-1 text-xs ${signedClass(row.learning.rolling_date_return_lcb90)}`}>{row.learning.evidence_available ? rewardPending || rewardMissing || noMatches ? rollingMature : <>LCB90 {rewardMetric(row.learning.rolling_date_return_lcb90, row.learning.reward_unit)}</> : 'Unavailable'}</div>
                </div>
                <div className="rounded-lg border border-slate-800/80 bg-slate-900/45 p-2"><dt className="text-xs text-muted-foreground">{row.learning.reward_owner === 's12_execution_replay_v3_net' ? 'Execution 勝率 / 平均 R' : '相對基準勝率 / 平均 Alpha'}</dt><dd className="mt-1 font-mono text-sm text-slate-300">{rewardPending || rewardMissing || noMatches ? rollingMature : <>{pct(row.learning.rolling_hit_rate)} / <span className={signedClass(row.learning.rolling_avg_return_pct)}>{rewardMetric(row.learning.rolling_avg_return_pct, row.learning.reward_unit)}</span></>}</dd><div className="mt-1 text-[10px] leading-4 text-muted-foreground">{row.learning.reward_owner === 's12_execution_replay_v3_net' ? '執行 replay 的扣成本結果。' : '扣成本並扣除同產業／市場同期報酬；不等於股票絕對漲跌。'}</div></div>
                <div className="rounded-lg border border-slate-800/80 bg-slate-900/45 p-2"><dt className="text-xs text-muted-foreground">{row.learning.reward_owner === 's12_execution_replay_v3_net' ? 'Execution MDD' : '相對基準 Alpha MDD'}</dt><dd className={`mt-1 font-mono text-sm ${signedClass(row.learning.rolling_max_drawdown_pct)}`}>{rewardPending || rewardMissing || noMatches ? rollingMature : rewardMetric(row.learning.rolling_max_drawdown_pct, row.learning.reward_unit)}</dd></div>
              </dl>

              <div className="rounded-xl border border-cyan-400/20 bg-cyan-400/[0.05] p-3">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="text-xs font-semibold text-cyan-100">此策略自己的 evidence 契約</span>
                  <Badge variant="outline" className={profile?.outcome_contract_status !== 'multi_horizon_pending' ? statusClass('active') : statusClass('not_ready')}>
                    {profile?.outcome_contract_status === 'primary_horizon_shadow_available'
                      ? '主要週期結果已物化'
                      : profile?.outcome_contract_status === 'fixed_5d_available'
                        ? '主要週期沿用正式 5 日結果'
                        : profile ? '主要週期結果待物化' : 'Profile 尚未取得'}
                  </Badge>
                </div>
                {profile ? (
                  <>
                    <p className="mt-2 text-xs leading-5 text-slate-400">
                      主要觀察 <span className="font-mono text-cyan-100">{profile.primary_horizon_days} 個交易日</span>
                      {' · '}交叉檢查 {profile.evaluation_horizon_days.join('／')} 日
                      {' · '}目前有 {profile.available_outcome_horizon_days.join('／')} 日可用結果。
                    </p>
                    <p className="mt-1 text-[11px] text-cyan-100/70">指標已算出 {profile.metric_completion?.materialized ?? 0} / {profile.metric_completion?.total ?? profile.required_metrics.length}；樣本與成熟交易日都達標 {profile.metric_completion?.ready ?? 0} / {profile.metric_completion?.total ?? profile.required_metrics.length}。</p>
                    <p className="mt-1 text-[11px] text-muted-foreground">「已成熟」只代表資料量足以判讀，不代表績效通過；請依各指標下方的好壞方向解讀。</p>
                    <div className="mt-2 grid gap-2 md:grid-cols-2 2xl:grid-cols-3">
                      {profile.required_metrics.map((metric) => {
                        const metricRow = profile.metric_evidence?.find((item) => item.metric === metric)
                        const ready = metricRow?.status === 'ready'
                        const pendingDependency = metricRow?.status === 'dependency_pending'
                        const availabilityReason = evidenceMetricAvailabilityReason(metricRow)
                        return (
                          <div key={metric} className={`rounded-md border px-2 py-1 text-[11px] text-slate-200 ${ready ? 'border-ok/25 bg-ok/[0.05]' : pendingDependency ? 'border-warn/25 bg-warn/[0.05]' : 'border-cyan-400/20 bg-cyan-400/[0.04]'}`}>
                            <span className="flex items-center gap-1"><StatusIcon tone={ready ? 'ok' : pendingDependency ? 'warn' : 'na'} size={10} />{evidenceMetricLabels[metric] ?? metric}</span>
                            {/* 三段各自成塊（flex-wrap），窄欄換行時不會疊字。 */}
                            <span className="mt-0.5 flex flex-wrap items-baseline gap-x-1.5 font-mono text-[10px]">
                              <span className="opacity-75">{evidenceMetricStatusLabel(metricRow?.status)}</span>
                              <span className={RETURN_LIKE_EVIDENCE_METRICS.has(metric) ? signedClass(metricRow?.value) : 'text-slate-200'}>{evidenceMetricValue(metric, metricRow?.value)}</span>
                              <span className="opacity-75">n={metricRow?.sample_count ?? 0} / {metricRow?.mature_dates ?? 0} 日</span>
                            </span>
                            <span className="mt-1 block text-[10px] leading-4 text-slate-400">{evidenceMetricDescriptions[metric] ?? '此指標尚未提供白話定義。'}</span>
                            {availabilityReason && <span className="mt-1 block text-[10px] leading-4 text-amber-200/80">原因：{availabilityReason}</span>}
                          </div>
                        )
                      })}
                    </div>
                    <p className="mt-2 text-xs leading-5 text-cyan-100/70">
                      {profile.production_authority === 'formal_owner_input_active'
                        ? '正式 multi-horizon evidence input：fully ready 指標會在 ±25% 上限內調整此策略正式待買權重；樣本不足維持中性，不會被當成 0 分。'
                        : profile.production_authority === 'formal_owner_input_ready'
                          ? '正式 evidence input 已就緒，等待下一版 immutable production policy materialization 後生效。'
                          : 'Comparison-only evidence：此 profile 尚未取得正式權責，只供比較與持續學習。'}
                    </p>
                  </>
                ) : <DataState kind="empty" className="mt-2 px-0" title="證據設定檔尚未回傳此策略" hint="資料缺漏，不代表策略績效失敗。" />}
              </div>

            </article>
          )
        })}
        {!rows.length && <DataState kind="empty" title={empty} className="px-5 py-4" />}
      </div>
    </section>
  )
}

function StrategyStageTransitionCard({
  row,
  gate,
  onOpenAtomicV7,
}: {
  row: LearningRow | null
  gate: StrategyPromotionGate | undefined
  onOpenAtomicV7: () => void
}) {
  if (!row) return <aside className="sv-readable-card-content rounded-2xl border border-slate-800 bg-slate-950/70 p-2"><DataState kind="empty" title="尚未選擇策略" /></aside>
  const evidence = gate?.missing_evidence ?? []
  const evidenceLabels = gate ? (evidence.length ? evidence : ['成熟度／allocation gate 已通過']) : ['報酬帳本資料未取得']
  return (
    <aside className="sv-readable-card-content rounded-2xl border border-slate-800 bg-slate-950/70 p-4 xl:sticky xl:top-4 xl:self-start">
      <header className="-mx-4 -mt-4 flex min-h-[56px] items-center border-b border-slate-800 px-4 py-4">
        <h2 className="truncate text-[15px] font-bold text-slate-100">Stage transition</h2>
      </header>
      <div className="mt-3 flex flex-wrap items-center gap-2">
        <StatusPill status={gate?.decision ?? 'ledger_pending'}>{gate?.decision ?? 'ledger pending'}</StatusPill>
      </div>
      <p className="mt-3 font-mono text-xs leading-5 text-slate-300">
        {gate?.current_stage ?? 'stage unavailable'} &rarr; {gate?.recommended_stage ?? gate?.recommended_next_status ?? 'reward gate unavailable'}
      </p>
      <div className="mt-3 flex flex-wrap gap-1.5">
        {evidenceLabels.slice(0, 3).map((item) => (
          <StatusBadge key={item} tone={evidence.length ? 'warn' : gate ? 'ok' : 'na'} title={item} className="whitespace-normal text-[10px]">{gateReasonLabel(item)}</StatusBadge>
        ))}
      </div>
      <StrategyGateDetails row={row} gate={gate} onOpenAtomicV7={onOpenAtomicV7} />
    </aside>
  )
}

function StrategyHealthBoard({
  rows,
  gateById,
  formalPolicyWeights,
  formalOwnerDecisions,
  previewPolicyWeights,
  formalLifecycleRecommendations,
  formalPolicyReasonLineageAvailable,
  formalQuarantinedStrategyIds,
  selectedKey,
  onSelect,
}: {
  rows: LearningRow[]
  gateById: Map<string, StrategyPromotionGate>
  formalPolicyWeights: Record<string, number>
  formalOwnerDecisions: Record<string, StrategyFormalOwnerDecision>
  previewPolicyWeights: Record<string, number>
  formalLifecycleRecommendations: StrategyAdaptivePolicyState['lifecycle_recommendations']
  formalPolicyReasonLineageAvailable: boolean
  formalQuarantinedStrategyIds: string[]
  selectedKey: string | null
  onSelect: (key: string) => void
}) {
  const lanes = STRATEGY_LIFECYCLE_LANES.map((lane) => {
    const laneRows = rows.filter((row) => strategyLifecycleLane(row) === lane.key)
    return {
      ...lane,
      rows: laneRows,
      groups: STRATEGY_HEALTH_SECTIONS_BY_LANE[lane.key].map((section) => ({
        ...section,
        rows: laneRows.filter((row) => {
          const key = `${row.id}:${row.version}`
          return strategyHealthBucket(row, gateById.get(key), strategyWeight(formalPolicyWeights, row.id), formalOwnerDecisions[row.id]) === section.key
        }),
      })),
    }
  })

  return (
    <section className="rounded-2xl border border-slate-700/80 bg-slate-950/70 p-4">
      <header className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <h2 className="font-semibold text-slate-100">策略健康分流</h2>
          <p className="mt-1 max-w-4xl cursor-help text-xs leading-5 text-muted-foreground" title="Shadow A 只存在於 threshold route comparison 的 evidence mode，不是策略 stage。">左 Active、右 Candidate；各依待買資格、證據累積、資料待修與績效降溫分流。滑過分類名看說明。</p>
        </div>
        <Badge variant="outline" className="border-slate-700 bg-slate-900 text-slate-300">共 {rows.length} 個策略</Badge>
      </header>

      <div className="mt-4 grid gap-4 xl:grid-cols-2">
        {lanes.map((lane) => (
          <section key={lane.key} className={`min-w-0 rounded-2xl border p-3 ${lane.className}`}>
            <header className="flex items-center justify-between gap-3 border-b border-slate-800/80 pb-2">
              <h3 className="cursor-help text-sm font-semibold text-slate-100" title={lane.description}>{lane.label}</h3>
              <Badge variant="outline" className={`sv-num shrink-0 ${lane.countClassName}`}>{lane.rows.length}</Badge>
            </header>

            {/* 有策略的分類照常展開；0 筆的分類只佔一行，不留大塊空白。 */}
            <div className="mt-3 grid items-start gap-3 2xl:grid-cols-2">
              {lane.groups.filter((group) => group.rows.length > 0).map((group) => (
                <section key={`${lane.key}:${group.key}`} className={`min-w-0 rounded-xl border p-3 ${group.className}`}>
                  <header className="flex items-start justify-between gap-2">
                    <h4 className="cursor-help text-sm font-semibold text-slate-100" title={group.description}>{group.label}</h4>
                    <Badge variant="outline" className={`sv-num shrink-0 ${group.countClassName}`}>{group.rows.length}</Badge>
                  </header>

                  <div className="mt-3 space-y-2">
                    {group.rows.map((row) => {
                      const key = `${row.id}:${row.version}`
                      const gate = gateById.get(key)
                      const formalWeight = strategyWeight(formalPolicyWeights, row.id)
                      const previewWeight = strategyWeight(previewPolicyWeights, row.id)
                      const formalRecommendation = formalLifecycleRecommendations[row.id]
                      const formalOwnerDecision = formalOwnerDecisions[row.id]
                      const cooldownReasons = formalCooldownReasonCodes(
                        formalRecommendation,
                        formalQuarantinedStrategyIds.includes(row.id),
                        formalOwnerDecision,
                      )
                      const selected = selectedKey === key
                      return (
                        <button
                          key={key}
                          type="button"
                          aria-pressed={selected}
                          aria-label={`查看策略 ${row.name}`}
                          onClick={() => onSelect(key)}
                          className={[
                            'w-full rounded-lg border px-3 py-2.5 text-left transition focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-cyan-300/70',
                            selected ? 'border-cyan-300/40 bg-cyan-300/[0.09]' : 'border-slate-800/90 bg-slate-950/65 hover:border-slate-700 hover:bg-slate-900/75',
                          ].join(' ')}
                        >
                          <span className="flex min-w-0 items-start justify-between gap-2">
                            <span className={['min-w-0 break-words text-xs font-semibold', selected ? 'text-cyan-100' : 'text-slate-200'].join(' ')} >{row.name}</span>
                            <span className="sv-num shrink-0 text-right text-[10px] text-slate-400">
                              <span className="block">正式 contribution {formalWeight == null ? '未取得' : pct(formalWeight)}</span>
                              <span className="mt-0.5 block text-cyan-200">Preview {previewWeight == null ? '未取得' : pct(previewWeight)}</span>
                            </span>
                          </span>
                          <span className="mt-1.5 flex flex-wrap items-center gap-1">
                            <span className={['rounded border px-1.5 py-0.5 text-[10px]', statusClass(row.status)].join(' ')}>{lane.key === 'active' ? 'Active' : 'Candidate'} · {statusLabel(row.status)}</span>
                          </span>
                          <span className="mt-2 flex items-center justify-between gap-2 text-[10px] text-muted-foreground">
                            <span className="sv-num">{!row.learning.evidence_available
                              ? '成熟度未取得'
                              : row.learning.reward_state === 'no_matches'
                                ? '0 dates · 0 samples · 無型態命中'
                                : `${row.learning.rolling_reward_dates} dates · ${row.learning.samples} samples`}</span>
                            <span className="sv-num">{gate?.missing_evidence.length ?? 0} gaps</span>
                          </span>
                          {lane.key === 'candidate' ? (
                            <span className="mt-2 block text-[10px] text-muted-foreground">選取後於下方工作區查看原始 NAV 與策略證據。</span>
                          ) : group.key === 'performance_cooldown' ? (
                            <span className="mt-2 block rounded-md border border-warn/20 bg-warn/[0.05] px-2 py-1.5 text-[10px] leading-4 text-slate-200">
                              <span className="font-semibold">正式 policy 降溫原因：</span>{' '}
                              {cooldownReasons.length
                                ? cooldownReasons.slice(0, 3).map(gateReasonLabel).join('；')
                                : formalPolicyReasonLineageAvailable
                                  ? '正式 recommendation 未提供原因'
                                  : 'formal base policy 的 reason lineage 未取得'}
                            </span>
                          ) : null}
                        </button>
                      )
                    })}
                  </div>
                </section>
              ))}
            </div>
            {lane.groups.some((group) => group.rows.length === 0) ? (
              <p className="mt-2 flex flex-wrap items-center gap-x-2 gap-y-1 text-[11px] text-muted-foreground">
                <span>0 筆：</span>
                {lane.groups.filter((group) => group.rows.length === 0).map((group) => (
                  <span key={`${lane.key}:${group.key}:empty`} title={group.description} className="cursor-help rounded border border-slate-800 px-1.5 py-0.5">{group.label}</span>
                ))}
              </p>
            ) : null}
          </section>
        ))}
      </div>
    </section>
  )
}
function StrategyLineageInspector({
  row,
  gate,
  profile,
  snapshotDate,
  formalPolicyWeight,
  previewPolicyWeight,
  formalPolicyRecommendation,
  formalOwnerDecision,
  formalPolicyReasonLineageAvailable,
  formalPolicyQuarantined,
  lanes,
}: {
  row: LearningRow | null
  gate: StrategyPromotionGate | undefined
  profile: StrategyEvidenceProfile | undefined
  snapshotDate: string | null
  formalPolicyWeight: number | null
  previewPolicyWeight: number | null
  formalPolicyRecommendation: StrategyAdaptivePolicyState['lifecycle_recommendations'][string] | undefined
  formalOwnerDecision: StrategyFormalOwnerDecision | undefined
  formalPolicyReasonLineageAvailable: boolean
  formalPolicyQuarantined: boolean
  lanes: StrategyEvidenceProfilesResponse['lanes'] | null
}) {
  if (!row) return <aside className="rounded-2xl border border-slate-800 bg-slate-950/70 p-2"><DataState kind="empty" title="請先從上方分流選擇一個策略" /></aside>
  const missing = gate?.missing_evidence ?? []
  const formalPolicy = lanes?.formal.production_effect === true
    ? lanes.formal.formal_policy_lineage ?? null
    : null
  const formalCooldown = formalOwnerDecision?.performance_state === 'cooldown'
  const executionEligible = gate?.allocation_eligible === true && formalPolicyWeight != null && formalPolicyWeight > 0
  const formalPolicyPending = row.status === 'active'
    && !formalCooldown
    && (typeof formalPolicyWeight !== 'number' || formalPolicyWeight <= 0)
  const formalCooldownReasons = formalCooldownReasonCodes(formalPolicyRecommendation, formalPolicyQuarantined, formalOwnerDecision)
  const formalPolicyPendingReasons = formalPolicyPending
    ? formalCooldownReasonCodes(formalPolicyRecommendation, formalPolicyQuarantined)
    : []
  return (
    <aside className="space-y-3 xl:sticky xl:top-4 xl:self-start">
      <section className="rounded-2xl border border-slate-800 bg-slate-950/70 p-4">
        <div className="flex items-center justify-between gap-2">
          <h2 className="text-sm font-semibold text-slate-100">Lineage inspector</h2>
          <StatusPill status={executionEligible ? 'active' : 'not_ready'}>{executionEligible ? '可進待買' : '持續學習'}</StatusPill>
        </div>
        <dl className="mt-3 space-y-2 text-xs">
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">快照日</dt><dd className="font-mono text-slate-300">{formatDate(snapshotDate, '未取得')}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">策略</dt><dd className="min-w-0 break-words text-right text-slate-300">{row.name}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">報酬來源</dt><dd className="min-w-0 text-right text-slate-300">{row.learning.reward_owner === 's12_execution_replay_v3_net' ? 'S12 執行重播' : '選股邊際報酬'}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">最新決策</dt><dd className="font-mono text-slate-300">{formatDate(row.learning.latest_decision_date, '尚無')}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">最新報酬</dt><dd className="font-mono text-slate-300">{formatDate(row.learning.latest_reward_date, '尚無')}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">證據權限</dt><dd className="text-right text-slate-300">{profile?.production_authority === 'formal_owner_input_active' ? '正式輸入生效' : profile?.production_authority === 'formal_owner_input_ready' ? '正式輸入就緒' : profile?.production_authority === 'comparison_only' ? '僅供比較' : '未取得'}</dd></div>
        </dl>
      </section>
      <section className="rounded-2xl border border-slate-800 bg-slate-950/70 p-4">
        <h3 className="text-xs font-semibold text-slate-200">正式權責</h3>
        <dl className="mt-3 space-y-2 text-[11px]">
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">正式防火牆</dt><dd><StatusText tone={lanes?.formal.production_effect ? 'ok' : 'na'}>{lanes?.formal.production_effect ? '生效' : '未取得'}</StatusText></dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">正式政策</dt><dd className="text-right font-mono text-slate-300">{formalPolicy ? [formalPolicy.policy_id, formalPolicy.version].join(' · v') : '未取得'}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">知識截止日</dt><dd className="font-mono text-slate-300">{formatDate(formalPolicy?.knowledge_cutoff_date, '未取得')}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">路由比較成熟日</dt><dd className="text-cyan-300">{lanes?.threshold_route_shadow.mature_dates ?? 0} / {lanes?.threshold_route_shadow.required_mature_dates ?? 11} 日</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">多週期證據</dt><dd className={lanes?.multi_horizon_formal.production_effect ? 'text-violet-300' : 'text-muted-foreground'}>{lanes?.multi_horizon_formal.production_effect ? '正式權責' : '待定'}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">主要週期</dt><dd className="font-mono text-slate-300">{formalOwnerDecision ? `${formalOwnerDecision.primary_horizon_days} 日` : '尚無正式決策'}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">權責狀態</dt><dd className={formalCooldown ? 'text-warn' : 'text-slate-300'}>{formalCooldown ? '績效降溫' : formalOwnerDecision?.performance_state ? formalOwnerDecision.performance_state.replace(/_/g, ' ') : '中性，待封存'}</dd></div>
          <div className="flex justify-between gap-3"><dt className="text-muted-foreground">連續分數</dt><dd className="font-mono text-slate-300">{formalOwnerDecision ? `負 ${formalOwnerDecision.negative_calibration_streak} · 正 ${formalOwnerDecision.positive_calibration_streak}` : '-'}</dd></div>
        </dl>
      </section>
      <section className="rounded-2xl border border-slate-800 bg-slate-950/70 p-4">
        <h3 className="text-xs font-semibold text-slate-200">成熟度／allocation gate 結果</h3>
        <div className="mt-2 flex flex-wrap gap-1.5">
          {(missing.length ? missing : ['成熟度／allocation gate 已通過']).slice(0, 6).map((reason) => (
            <StatusBadge key={reason} tone={missing.length ? 'warn' : 'ok'} className="whitespace-normal text-[10px]">{gateReasonLabel(reason)}</StatusBadge>
          ))}
        </div>
      </section>
      <section className="rounded-2xl border border-slate-800 bg-slate-950/70 p-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h3 className="text-xs font-semibold text-slate-200">正式 pending-buy contribution</h3>
          <StatusPill status={executionEligible && !formalCooldown ? 'active' : 'not_ready'}>{formalCooldown ? '績效降溫 · bounded sleeve' : executionEligible ? '可讓推薦進入待買' : formalPolicyPending ? '當日正式政策未配置' : '只選股與評估'}</StatusPill>
        </div>
        <p className="mt-2 font-mono text-lg text-slate-100">{formalPolicyWeight == null ? '未取得正式 contribution' : pct(formalPolicyWeight)}</p>
        <div className="mt-2 h-2 overflow-hidden rounded-full bg-slate-800">
          <div className="h-full bg-ok" style={{ width: (formalPolicyWeight == null ? 0 : Math.max(0, Math.min(100, formalPolicyWeight * 100))) + '%' }} />
        </div>
        <p className="mt-2 text-[11px] leading-5 text-muted-foreground">此值只來自封存 formal policy。必須同時滿足 allocation gate 與 formal contribution &gt; 0 才能標示「可進待買」；不是帳戶資金、下單金額或部位比例。</p>
        {formalPolicyPending ? <p className="mt-2 text-[11px] leading-5 text-violet-200">依本日可生效的正式政策判定；零權重不代表新政策尚未封存。盤後發布的新政策不追溯生效，最新學習樣本也不直接覆寫今日權重。</p> : null}
        <div className="mt-3 rounded-lg border border-cyan-400/20 bg-cyan-400/[0.05] p-2">
          <div className="flex items-center justify-between gap-2 text-[11px]"><span className="font-semibold text-cyan-100">Preview weight（診斷）</span><span className="font-mono text-cyan-200">{previewPolicyWeight == null ? '未取得' : pct(previewPolicyWeight)}</span></div>
          <p className="mt-1 text-[10px] leading-4 text-muted-foreground">Read-time preview；不是 formal production policy，不能單獨判定待買資格。</p>
        </div>
        {formalCooldown ? (
          <div className="mt-3 rounded-lg border border-warn/25 bg-warn/[0.05] p-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h4 className="flex items-center gap-1 text-[11px] font-semibold text-slate-100"><StatusIcon tone="warn" size={10} />為什麼被排入績效降溫</h4>
              <Badge variant="outline" className="border-amber-400/30 bg-amber-400/10 text-amber-200">{formalOwnerDecision?.contribution_mode ?? 'formal owner cooldown'}</Badge>
            </div>
            {formalCooldownReasons.length ? (
              <ul className="mt-2 space-y-1 text-[10px] leading-4 text-slate-200">
                {formalCooldownReasons.map((reason) => (
                  <li key={reason} className="rounded border border-amber-400/15 bg-slate-950/30 px-2 py-1">
                    <span className="font-medium">{gateReasonLabel(reason)}</span>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="mt-2 text-[10px] leading-4 text-muted-foreground">
                {formalPolicyReasonLineageAvailable
                  ? '這版正式 policy 將 contribution 設為 0，但 lifecycle recommendation 未留下逐門檻原因。'
                  : 'Formal production policy 的 base lifecycle reason row 未取得，因此不拿 preview 原因冒充正式降溫原因。'}
              </p>
            )}
          </div>
        ) : null}
        {formalPolicyPending ? (
          <div className="mt-3 rounded-lg border border-violet-400/25 bg-violet-400/[0.07] p-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <h4 className="text-[11px] font-semibold text-violet-100">為什麼正式 contribution 尚未大於 0</h4>
              <Badge variant="outline" className="border-violet-400/30 bg-violet-400/10 text-violet-200">{formalPolicyWeight == null ? 'formal lineage unavailable' : formalPolicyQuarantined ? 'production firewall quarantine' : 'formal policy pending refresh'}</Badge>
            </div>
            <p className="mt-2 text-[10px] leading-4 text-slate-400">此策略沒有被 persisted primary-horizon owner 判定為績效降溫；零權重描述的是封存 policy／firewall 狀態，不代表 reward、PIT 或 decision 資料損壞。</p>
            {formalPolicyPendingReasons.length ? (
              <ul className="mt-2 space-y-1 text-[10px] leading-4 text-violet-100">
                {formalPolicyPendingReasons.map((reason) => (
                  <li key={reason} className="rounded border border-violet-400/15 bg-slate-950/30 px-2 py-1">
                    <span className="font-medium">{gateReasonLabel(reason)}</span>
                  </li>
                ))}
              </ul>
            ) : (
              <p className="mt-2 text-[10px] leading-4 text-muted-foreground">{formalPolicyReasonLineageAvailable ? '封存 policy 未留下更細的 zero-contribution 子原因；需由下一次 live canonical policy closure 重新物化。' : 'Formal base-policy lineage 尚未取得，因此不拿 preview 或共用門檻冒充正式原因。'}</p>
            )}
          </div>
        ) : null}
      </section>
    </aside>
  )
}

// Each one writes production data (dry_run: false): the click opens a confirm that says what it writes.
type StrategyWriteAction = { key: string; label: string; effect: string; success: string; run: () => Promise<unknown> }
const STRATEGY_WRITE_ACTIONS: StrategyWriteAction[] = [
  { key: 'decision log', label: '物化決策紀錄', effect: '把最近最多 500 筆推薦決策寫進決策紀錄。', success: '決策紀錄已更新。',
    run: () => strategyLabApi.materializeDecisionLog({ limit: 500, dry_run: false, confirm: true }) },
  { key: 'reward ledger', label: '更新報酬帳本', effect: '用最近最多 5,000 筆結果重算策略報酬帳本。', success: '報酬帳本已更新。',
    run: () => strategyLabApi.refreshStrategyRewardLedger({ limit: 5000, dry_run: false, confirm: true }) },
  { key: 'adaptive policy', label: '重算待買政策', effect: '重算自適應待買政策，之後哪些推薦能進待買會跟著改變。', success: '自適應策略政策已更新。',
    run: () => strategyLabApi.refreshStrategyPolicyState({ dry_run: false, confirm: true }) },
]

function StrategyWriteConfirm({ action, onCancel, onConfirm }: { action: StrategyWriteAction | null; onCancel: () => void; onConfirm: (action: StrategyWriteAction) => void }) {
  return (
    <Dialog open={action != null} onOpenChange={(open) => { if (!open) onCancel() }}>
      <DialogContent className="border-slate-700 bg-slate-950 text-slate-100">
        <DialogHeader>
          <DialogTitle>確認執行：{action?.label}</DialogTitle>
          <DialogDescription className="text-left text-sm leading-6 text-slate-300">這會寫入正式資料。{action?.effect}</DialogDescription>
        </DialogHeader>
        <DialogFooter>
          <Button size="sm" variant="outline" onClick={onCancel}>取消</Button>
          <Button size="sm" onClick={() => { if (action) onConfirm(action) }}>確認執行</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

export default function StrategyLearningPage() {
  const [learning, setLearning] = useState<StrategyLearningResponse | null>(null)
  const [profiles, setProfiles] = useState<StrategyEvidenceProfile[]>([])
  const [strategyLanes, setStrategyLanes] = useState<StrategyEvidenceProfilesResponse['lanes'] | null>(null)
  const [rows, setRows] = useState<LearningRow[]>([])
  const [loading, setLoading] = useState(true)
  const [refreshing, setRefreshing] = useState(false)
  const [busy, setBusy] = useState<string | null>(null)
  const [pendingWrite, setPendingWrite] = useState<StrategyWriteAction | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [notice, setNotice] = useState<string | null>(null)
  const [result, setResult] = useState<string | null>(null)
  const [selectedStrategyKey, setSelectedStrategyKey] = useState<string | null>(null)
  const [atomicV7StrategyKey, setAtomicV7StrategyKey] = useState<string | null>(null)

  const load = useCallback(async () => {
    try {
      setError(null)
      setNotice(null)
      const [ledgerResult, registryResult, profilesResult] = await Promise.allSettled([
        strategyLabApi.learning(),
        strategyLabApi.specs(),
        strategyLabApi.evidenceProfiles(),
      ])
      const ledger = ledgerResult.status === 'fulfilled' ? ledgerResult.value : null
      const registry = registryResult.status === 'fulfilled' ? registryResult.value : null
      const evidencePayload = profilesResult.status === 'fulfilled' ? profilesResult.value : null
      const evidenceProfiles = evidencePayload?.profiles ?? []
      if (!ledger && !registry) {
        const ledgerError = ledgerResult.status === 'rejected' ? String(ledgerResult.reason) : 'unknown ledger error'
        const registryError = registryResult.status === 'rejected' ? String(registryResult.reason) : 'unknown registry error'
        throw new Error(`Strategy APIs unavailable. ledger=${ledgerError}; registry=${registryError}`)
      }

      setLearning(ledger)
      setProfiles(evidenceProfiles)
      setStrategyLanes(evidencePayload?.lanes ?? null)
      if (registry) {
        const ledgerById = new Map((ledger?.specs ?? []).map((row) => [`${row.id}:${row.version}`, row]))
        setRows(registry.specs.map((spec) => ledgerById.get(`${spec.id}:${spec.version}`) ?? registryLearningRow(spec)))
      } else {
        setRows(ledger?.specs ?? [])
      }

      if (!ledger) setNotice('策略數據 API 暫時未讀取成功；保留策略清單，健康狀態與累積數據待讀取恢復，不能據此判定資料遺失。')
      else if (!registry) setNotice('策略清單暫時讀不到；先顯示最新的報酬帳本快照。')
      else if ((ledger.specs ?? []).length === 0) setNotice('策略數據回應未包含策略項目；目前顯示策略清單，待取得數據後再判定健康狀態。')
      else if (profilesResult.status === 'rejected') setNotice('策略證據設定檔暫時讀不到；不以舊版成熟度代替顯示。')
    } catch (cause) {
      setLearning(null)
      setProfiles([])
      setStrategyLanes(null)
      setRows([])
      setError(cause instanceof Error ? cause.message : 'Strategy APIs unavailable')
    } finally {
      setLoading(false)
      setRefreshing(false)
    }
  }, [])

  useEffect(() => { void load() }, [load])

  const visibleRows = useMemo(() => rows.filter((row) => row.status !== 'retired'), [rows])
  const activeRows = useMemo(() => visibleRows.filter((row) => row.status === 'active'), [visibleRows])
  const gateById = useMemo(() => new Map((learning?.promotion_gate ?? []).map((gate) => [`${gate.strategy_id}:${gate.strategy_version}`, gate])), [learning])
  const profileById = useMemo(() => new Map(profiles.map((profile) => [`${profile.strategy_id}:${profile.strategy_version}`, profile])), [profiles])
  const previewPolicy = learning?.policy_state_preview ?? null
  const previewPolicyWeights = previewPolicy?.strategy_weights ?? EMPTY_STRATEGY_WEIGHTS
  const routeSplit = strategyLanes?.threshold_route_shadow.gate_results?._metadata as {
    train_dates?: string[]; purge_dates?: string[]; oos_dates?: string[]
  } | undefined
  const formalPolicy = strategyLanes?.formal.production_effect === true
    ? strategyLanes.formal.formal_policy_lineage ?? null
    : null
  const formalBasePolicyVersion = strategyLanes?.formal.base_policy_version ?? null
  const formalBasePolicyAsOfDate = strategyLanes?.formal.base_policy_as_of_date ?? null
  const previewPolicyVersion = previewPolicy?.version ?? null
  const formalPolicyRefreshRequired = Boolean(
    formalPolicy
    && formalBasePolicyVersion
    && previewPolicyVersion
    && formalBasePolicyVersion !== previewPolicyVersion
  )
  const formalPolicyReasonLineageAvailable = Boolean(
    formalPolicy
    && formalBasePolicyVersion
    && formalBasePolicyAsOfDate
    && formalPolicy.base_policy_version === formalBasePolicyVersion
    && formalPolicy.base_policy_as_of_date === formalBasePolicyAsOfDate
    && formalPolicy.base_policy_run_id
    && formalPolicy.base_lifecycle_recommendations
  )
  const formalLifecycleRecommendations = formalPolicyReasonLineageAvailable
    ? formalPolicy?.base_lifecycle_recommendations ?? {}
    : {}
  const formalPolicyWeights = formalPolicy?.strategy_weights ?? EMPTY_STRATEGY_WEIGHTS
  const formalOwnerDecisions = formalPolicy?.owner_strategy_decisions ?? {}
  const formalQuarantinedStrategyIds = formalPolicy?.quarantined_strategy_ids ?? []
  const orderedRows = useMemo(() => {
    const priority: Record<StrategyHealthBucket, number> = {
      read_unavailable: -1,
      evidence_repair: 0,
      prefilter_failed: 1,
      performance_cooldown: 2,
      formal_policy_pending: 3,
      promotion_pending: 4,
      accumulating: 5,
      atomic_not_applicable: 6,
      execution_eligible: 7,
    }
    return [...visibleRows].sort((left, right) => {
      const leftGate = gateById.get([left.id, left.version].join(':'))
      const rightGate = gateById.get([right.id, right.version].join(':'))
      return priority[strategyHealthBucket(left, leftGate, strategyWeight(formalPolicyWeights, left.id), formalOwnerDecisions[left.id])]
        - priority[strategyHealthBucket(right, rightGate, strategyWeight(formalPolicyWeights, right.id), formalOwnerDecisions[right.id])]
        || left.name.localeCompare(right.name, 'zh-Hant')
    })
  }, [visibleRows, gateById, formalPolicyWeights, formalOwnerDecisions])
  useEffect(() => {
    if (!orderedRows.some((row) => [row.id, row.version].join(':') === selectedStrategyKey)) {
      setSelectedStrategyKey(orderedRows[0] ? [orderedRows[0].id, orderedRows[0].version].join(':') : null)
    }
  }, [orderedRows, selectedStrategyKey])
  const selectedRow = useMemo(() => orderedRows.find((row) => [row.id, row.version].join(':') === selectedStrategyKey) ?? null, [orderedRows, selectedStrategyKey])
  const selectedGate = selectedRow ? gateById.get([selectedRow.id, selectedRow.version].join(':')) : undefined
  const selectedProfile = selectedRow ? profileById.get([selectedRow.id, selectedRow.version].join(':')) : undefined
  const selectedFormalRecommendation = selectedRow ? formalLifecycleRecommendations[selectedRow.id] : undefined
  const selectedFormalOwnerDecision = selectedRow ? formalOwnerDecisions[selectedRow.id] : undefined
  const atomicV7Row = useMemo(() => orderedRows.find((row) => [row.id, row.version].join(':') === atomicV7StrategyKey) ?? null, [orderedRows, atomicV7StrategyKey])
  const atomicV7Gate = atomicV7Row ? gateById.get([atomicV7Row.id, atomicV7Row.version].join(':')) : undefined
  const executionEligibleCount = useMemo(() => {
    return (learning?.promotion_gate ?? []).filter((gate) => (
      gate.allocation_eligible === true
      && (strategyWeight(formalPolicyWeights, gate.strategy_id) ?? 0) > 0
    )).length
  }, [learning?.promotion_gate, formalPolicyWeights])
  const selectedFormalPolicyWeight = selectedRow ? strategyWeight(formalPolicyWeights, selectedRow.id) : null
  const selectedPreviewPolicyWeight = selectedRow ? strategyWeight(previewPolicyWeights, selectedRow.id) : null
  const positiveGateWeights = Object.entries(formalPolicyWeights)
    .filter(([, weight]) => Number.isFinite(Number(weight)) && Number(weight) > 0)
    .sort((left, right) => Number(right[1]) - Number(left[1]))
  const concentratedGateShare = formalPolicy != null && activeRows.length > 1 && positiveGateWeights.length === 1
  const concentratedStrategy = positiveGateWeights[0] ?? null

  async function runAction(key: string, action: () => Promise<unknown>, success: string) {
    try {
      setBusy(key)
      setError(null)
      setResult(null)
      await action()
      setResult(success)
      await load()
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : `${key} failed`)
    } finally {
      setBusy(null)
    }
  }

  return (
    <AppShell>
      <main className="space-y-5 p-4 lg:p-6">
        <header className="flex flex-col gap-3 rounded-2xl border border-slate-800 bg-[linear-gradient(135deg,#11151c,#0b0f14_68%)] p-4 lg:flex-row lg:items-end lg:justify-between">
          <div>
            <p className="text-xs font-semibold tracking-[0.14em] text-muted-foreground">策略學習與報酬帳本</p>
            <h1 className="mt-1 flex items-center gap-2 font-['Space_Grotesk'] text-xl font-semibold tracking-tight text-slate-50"><Activity className="h-5 w-5 text-primary" /> 策略現在能做什麼、為什麼</h1>
            <p className="mt-1 max-w-3xl cursor-help text-xs leading-5 text-muted-foreground" title="0% formal contribution 不等於策略死亡，也不是帳戶資金比例。">分開看：是否參與選股、證據累積到哪、是否達升級門檻、推薦能否進待買。</p>
          </div>
          <Button size="sm" variant="outline" className="rounded-full" disabled={refreshing} onClick={() => { setRefreshing(true); void load() }}>
            <RefreshCw className={`mr-1.5 h-3.5 w-3.5 ${refreshing ? 'animate-spin' : ''}`} /> 重新讀取證據
          </Button>
        </header>

        <ResearchValidationWorkbench />

        {loading ? (
          <div className="rounded-2xl border border-slate-800 bg-slate-950/70 p-2"><DataState kind="loading" title="讀取策略帳本中" /></div>
        ) : (
          <>
            {learning?.decision_evidence_health?.latest_record_status === 'invalid' ? (
              <section className="rounded-2xl border border-fail/35 bg-fail/[0.06] px-4 py-3 text-sm leading-6 text-slate-100" role="alert">
                <StatusIcon tone="fail" /> <span className="font-semibold">決策證據批次無效：</span>
                {learning.decision_evidence_health.latest_record_date ?? '最新日期'} canonical matrix / decision log 未通過逐欄 parity
                （rows {learning.decision_evidence_health.decision_rows}/{learning.decision_evidence_health.matrix_rows}、
                evaluable {learning.decision_evidence_health.decision_evaluable_rows}/{learning.decision_evidence_health.matrix_evaluable_rows}、
                mismatch {learning.decision_evidence_health.mismatch_rows}）。本批次不會被解釋成各策略「PIT 欄位不足」。
              </section>
            ) : learning?.decision_evidence_health?.requested_date_status === 'pending' ? (
              <section className="rounded-2xl border border-cyan-400/25 bg-cyan-400/[0.06] px-4 py-3 text-sm leading-6 text-cyan-50" role="status">
                <StatusIcon tone="na" /> <span className="font-semibold">{formatDate(learning.decision_evidence_health.requested_date)} 盤後尚未執行：</span>
                最新有效 decision date {learning.decision_evidence_health.latest_valid_date ?? '尚無'}；這是交易日批次尚未開始，不是 0 筆或資料斷鏈。
              </section>
            ) : null}
            <section className="grid gap-2 sm:grid-cols-2 xl:grid-cols-4">
              <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-3" title="待買權重 0% 仍持續學習、選股與累積證據；此處以 formal contribution 為準"><div className="text-xs text-muted-foreground">正式參與選股的策略 / 持續評估</div><div className="mt-1 font-mono text-xl text-slate-100">{activeRows.length} <span className="text-sm text-muted-foreground">/ {visibleRows.length}</span></div><div className="mt-1 text-[11px] text-muted-foreground">待買權重 0% 仍持續學習</div></div>
              <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-3" title="Allocation gate 與 formal contribution &gt; 0 必須同時成立；formal lineage 未取得時不判定"><div className="text-xs text-muted-foreground">目前可讓推薦進待買</div><div className="mt-1 flex items-center gap-1.5 font-mono text-xl text-slate-100">{formalPolicy ? <StatusIcon tone={executionEligibleCount > 0 ? 'ok' : 'warn'} /> : null}{formalPolicy ? executionEligibleCount : '-'}</div><div className="mt-1 text-[11px] text-muted-foreground">門檻與正式權重 &gt; 0 同時成立</div></div>
              <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-3" title="沒有 Shadow strategy stage；正式升級由原始配對 NAV 審查決定"><div className="text-xs text-muted-foreground">策略生命週期</div><div className="mt-1 font-mono text-lg text-slate-100">Candidate → Active</div><div className="mt-1 text-[11px] text-muted-foreground">沒有 Shadow strategy stage</div></div>
              <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-3" title={`${previewPolicy?.evidence.production_effect ? 'API source 標記 production-effect' : '零 production-effect 比較'}；此欄仍是 read-time preview，不代表封存 formal policy`}><div className="text-xs text-muted-foreground">待買政策 Preview（診斷）</div><div className="mt-1 flex items-center gap-2 font-mono text-lg text-slate-100"><ShieldCheck className="h-4 w-4" /> {statusLabel(previewPolicy?.status ?? 'unavailable')}</div><div className="mt-1 text-[11px] text-muted-foreground">read-time preview，非封存正式政策</div></div>
            </section>

            {formalPolicyRefreshRequired ? (
              <section className="rounded-2xl border border-warn/30 bg-warn/[0.06] px-4 py-3 text-xs leading-5 text-slate-200" role="status">
                <StatusIcon tone="warn" /> <span className="font-semibold">正式 policy 待下一輪封存：</span>
                目前 production 仍使用 {formalBasePolicyVersion}（{formalBasePolicyAsOfDate ?? '日期未取得'}），current preview 已是 {previewPolicyVersion}。下一次 current-business-date authoritative evening chain 若完整成功，會依序物化 adaptive policy 與 production policy；失敗時仍保留舊正式版本，不以 preview 冒充 production。
              </section>
            ) : null}

            <section className="grid gap-2 lg:grid-cols-3" aria-label="治理與權責">
              <article className="rounded-xl border border-slate-800 bg-slate-950/70 p-3" title={`正式 firewall 負責最後待買資格與相對權重；multi-horizon evidence 是其中的正式輸入。Adaptive base ${strategyLanes?.formal.base_policy_version ?? '資料尚未具備'} 截止 ${strategyLanes?.formal.base_policy_as_of_date ?? '資料尚未具備'}，兩者日期不必相同。`}>
                <div className="flex items-center justify-between gap-2"><h2 className="text-sm font-semibold text-slate-100">正式：Production contribution firewall</h2><StatusPill status={strategyLanes?.formal.status ?? 'unavailable'}>{strategyLanes?.formal.production_effect ? '有 production 權限' : '權限資料未取得'}</StatusPill></div>
                <p className="mt-1 text-[11px] leading-4 text-muted-foreground">封存版本 <span className="font-mono text-slate-300">{strategyLanes?.formal.version ?? '尚無'}</span> · 證據截止 <span className="font-mono text-slate-300">{formatDate(strategyLanes?.formal.as_of_date, '尚無')}</span></p>
              </article>
              <article className="rounded-xl border border-slate-800 bg-slate-950/70 p-3" title={`${strategyLanes?.threshold_route_shadow.required_mature_dates ?? 11} 是舊校準的總日期下限，不代表有同樣多個 OOS 日期。LCB90 與連續權重報酬只作診斷；路由正式發布須由原始配對 NAV 通過，策略替換也由原始配對 NAV 決定。`}>
                <div className="flex items-center justify-between gap-2"><h2 className="text-sm font-semibold text-slate-100">路由樣本外診斷（原 Shadow A）</h2><Badge variant="outline" title={strategyLanes?.threshold_route_shadow.status ?? 'not_ready'}>僅供診斷</Badge></div>
                <p className="mt-1 text-[11px] leading-4 text-muted-foreground">成熟 <span className="font-mono text-slate-300">{strategyLanes?.threshold_route_shadow.mature_dates ?? 0}</span> 日 · 訓練 {routeSplit?.train_dates?.length ?? '—'} · purge {routeSplit?.purge_dates?.length ?? '—'} · 樣本外 {routeSplit?.oos_dates?.length ?? '—'}</p>
              </article>
              <article className="rounded-xl border border-slate-800 bg-slate-950/70 p-3" title={`依策略特性使用 3、5 或 10 日結果窗；fully ready 才以 bounded multiplier 加減正式權重，未成熟保持 1.0 中性。已封存正式 policy 吸收的 fully-ready profile：${Number(strategyLanes?.multi_horizon_formal.active_policy_evidence_owner?.ready_profile_count ?? 0)}；最新一輪仍缺 ${strategyLanes?.multi_horizon_formal.missing_required_metrics?.length ?? 0} 種資料依賴，只讓該輪未成熟 profile 維持 1.0 中性。物化筆數：${(strategyLanes?.multi_horizon_formal.horizon_coverage ?? []).map((row) => `${row.horizon_days} 日 ${row.outcome_rows}`).join(' · ') || '尚未開始'}`}>
                <div className="flex items-center justify-between gap-2"><h2 className="text-sm font-semibold text-slate-100">正式：Multi-horizon evidence（原 Shadow B）</h2><Badge variant="outline" className="border-violet-400/30 bg-violet-400/10 text-violet-200">{strategyLanes?.multi_horizon_formal.production_effect ? '正式 evidence owner' : strategyLanes?.multi_horizon_formal.production_integration_ready ? '已就緒，待正式 policy closure' : '結果資料已齊，指標建置中'}</Badge></div>
                <p className="mt-1 text-[11px] leading-4 text-muted-foreground">主週期就緒 <span className="font-mono text-slate-300">{strategyLanes?.multi_horizon_formal.ready_primary_profiles ?? 0} / {strategyLanes?.multi_horizon_formal.total_profiles ?? profiles.length}</span> · 本輪物化 {strategyLanes?.multi_horizon_formal.metric_materialized_profiles ?? 0} · fully ready {strategyLanes?.multi_horizon_formal.metric_ready_profiles ?? 0}</p>
              </article>
            </section>

            <div className="flex flex-wrap items-center gap-1.5 text-[11px] text-muted-foreground" aria-label="名詞白話說明">
              <span>名詞（滑過看說明）：</span>
              {STRATEGY_GLOSSARY.map(([term, meaning]) => (
                <span key={term} title={meaning} className="cursor-help rounded border border-slate-800 px-1.5 py-0.5 text-slate-300">{term}</span>
              ))}
            </div>

            {concentratedGateShare && concentratedStrategy ? (
              <section className="rounded-2xl border border-warn/30 bg-warn/[0.06] px-4 py-3 text-xs leading-5 text-slate-200">
                <StatusIcon tone="warn" /> <span className="font-semibold">待買資格過度集中（非健康穩態）：</span>
                目前 13 個正式策略只有 <code className="rounded bg-slate-950/70 px-1.5 py-0.5 text-xs">{concentratedStrategy[0]}</code> 通過全部門檻，所以在通過者之間的相對權重會顯示 {pct(Number(concentratedStrategy[1]))}。這不是全帳戶押一個策略；其餘 {activeRows.length - 1} 個策略仍選股與學習，但暫時不能單靠自身訊號讓推薦進待買。系統維持 fail-closed，不會為了湊數放寬門檻。
              </section>
            ) : null}

            <StrategyHealthBoard
              rows={orderedRows}
              gateById={gateById}
              formalPolicyWeights={formalPolicyWeights}
              formalOwnerDecisions={formalOwnerDecisions}
              previewPolicyWeights={previewPolicyWeights}
              formalLifecycleRecommendations={formalLifecycleRecommendations}
              formalPolicyReasonLineageAvailable={formalPolicyReasonLineageAvailable}
              formalQuarantinedStrategyIds={formalQuarantinedStrategyIds}
              selectedKey={selectedStrategyKey}
              onSelect={setSelectedStrategyKey}
            />

            <CandidateAtomicV7Dialog
              row={atomicV7Row}
              gate={atomicV7Gate}
              replacementGate={learning?.replacement_gate ?? null}
              date={learning?.date ?? null}
              open={atomicV7Row != null}
              onOpenChange={(open) => { if (!open) setAtomicV7StrategyKey(null) }}
            />

            {error && <div className="rounded-xl border border-fail/25 bg-fail/[0.04]"><DataState kind="error" title="策略資料讀取或操作失敗" code={error} onRetry={() => { setRefreshing(true); void load() }} /></div>}
            {notice && <div className="rounded-xl border border-warn/25 bg-warn/[0.04]"><DataState kind="stale" title={notice} /></div>}
            {result && <p className="rounded-xl border border-ok/25 bg-ok/[0.05] px-3 py-2 text-xs"><StatusText tone="ok">{result}</StatusText></p>}

            <section className="grid gap-4 xl:grid-cols-[minmax(0,10fr)_minmax(0,7fr)_minmax(0,3fr)] xl:items-start">
              <div className="min-w-0">
                {selectedRow ? (
                  <StrategyLedgerGroup
                    title="策略工作區"
                    description={selectedRow.status === 'active' ? '正式策略：查看此策略自己的續留門檻、multi-horizon evidence 與待買資格。' : '學習策略：查看此策略自己的升級門檻與 comparison-only evidence。'}
                    rows={[selectedRow]}
                    gateById={gateById}
                    profileById={profileById}
                    formalPolicyWeights={formalPolicyWeights}
                    formalOwnerDecisions={formalOwnerDecisions}
                    requestedDate={learning?.date ?? null}
                    decisionEvidenceHealth={learning?.decision_evidence_health}
                    empty="目前篩選沒有可顯示的策略。"
                  />
                ) : <div className="rounded-2xl border border-slate-800 bg-slate-950/70 p-2"><DataState kind="empty" title="目前沒有可顯示的策略" /></div>}
              </div>
              <StrategyStageTransitionCard row={selectedRow} gate={selectedGate} onOpenAtomicV7={() => {
                if (selectedRow) setAtomicV7StrategyKey([selectedRow.id, selectedRow.version].join(':'))
              }} />
              <StrategyLineageInspector
                row={selectedRow}
                gate={selectedGate}
                profile={selectedProfile}
                snapshotDate={learning?.date ?? null}
                formalPolicyWeight={selectedFormalPolicyWeight}
                previewPolicyWeight={selectedPreviewPolicyWeight}
                formalPolicyRecommendation={selectedFormalRecommendation}
                formalOwnerDecision={selectedFormalOwnerDecision}
                formalPolicyReasonLineageAvailable={formalPolicyReasonLineageAvailable}
                formalPolicyQuarantined={selectedRow ? formalQuarantinedStrategyIds.includes(selectedRow.id) : false}
                lanes={strategyLanes}
              />
            </section>

            <footer className="flex flex-wrap items-center justify-between gap-3 rounded-2xl border border-slate-800 bg-slate-950/70 p-4">
              <p className="max-w-2xl cursor-help text-xs leading-5 text-muted-foreground" title="Decision log → verify/paper outcome → reward ledger → allocation policy。選股與 evaluation 不受 allocation=0 影響；所有 pending-buy 入口都必須取得明確 execution eligibility。">決策紀錄 → 結果驗證 → 報酬帳本 → 待買政策。權重 0 不影響選股與評估。</p>
              <div className="flex flex-wrap gap-2">
                {STRATEGY_WRITE_ACTIONS.map((item) => (
                  <Button key={item.key} size="sm" variant="outline" disabled={busy != null} onClick={() => setPendingWrite(item)}>{item.label}</Button>
                ))}
              </div>
              <StrategyWriteConfirm
                action={pendingWrite}
                onCancel={() => setPendingWrite(null)}
                onConfirm={(item) => {
                  setPendingWrite(null)
                  void runAction(item.key, item.run, item.success)
                }}
              />
            </footer>
          </>
        )}
      </main>
    </AppShell>
  )
}
