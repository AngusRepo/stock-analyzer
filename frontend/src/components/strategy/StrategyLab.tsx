/**
 * 策略區塊（原 /strategy-lab 策略實驗室，2026-12-01 Wei 核准併入 /pipeline「流程與策略」③）。
 * useStrategyLab() 管策略資料（唯讀）；Kpis／Alerts／Actions／Board 由 PipelinePage 組版。
 */
import { useCallback, useEffect, useMemo, useState, type KeyboardEvent, type ReactNode } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { RefreshCw } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { DataState } from '@/components/ui/data-state'
import { StatusIcon, StatusText } from '@/components/ui/status'
import { StrategyBubbleChart } from '@/components/strategy/StrategyBubbleChart'
import { STATUS_CHIP, type StatusTone } from '@/lib/colorTokens'
import { formatDate } from '@/lib/format'
import { NO_HIT_COLOR, type StrategyHits } from '@/lib/strategyHits'
import { buildStrategyTrendPoints, formatStrategyRewardMetric, formatStrategyTrendTooltip } from '@/lib/strategyTrendCurve'
import {
  deriveStrategyLabState,
  STRATEGY_EVIDENCE_PROFILES_QUERY_KEY,
  STRATEGY_LAB_QUERY_RETRY,
  STRATEGY_LAB_QUERY_STALE_MS,
  STRATEGY_LAB_QUERY_TIMEOUT_MS,
  STRATEGY_LEARNING_QUERY_KEY,
  STRATEGY_SPECS_QUERY_KEY,
} from '@/lib/strategyLabState'
import { strategyLabApi, type StrategyAdaptivePolicyState, type StrategyEvidenceProfile, type StrategyEvidenceProfilesResponse, type StrategyFormalOwnerDecision, type StrategyLearningResponse, type StrategyPromotionGate, type StrategySpec } from '@/lib/api'

type LearningRow = StrategyLearningResponse['specs'][number]
type FormalPolicyRecommendation = StrategyAdaptivePolicyState['lifecycle_recommendations'][string]
const EMPTY_STRATEGY_WEIGHTS: Record<string, number> = {}

function pct(value: number | null | undefined, digits = 1): string {
  if (value == null || !Number.isFinite(Number(value))) return '—'
  return `${(Number(value) * 100).toFixed(digits)}%`
}

const rewardMetric = formatStrategyRewardMetric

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

type StrategyLifecycleLane = 'active' | 'candidate'
type StrategyHealthBucket = 'read_unavailable' | 'execution_eligible' | 'performance_cooldown' | 'formal_policy_pending' | 'evidence_repair' | 'accumulating' | 'atomic_not_applicable' | 'prefilter_failed' | 'promotion_pending'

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
    if (formalWeight != null && formalWeight > 0) return 'execution_eligible'
    return 'formal_policy_pending'
  }
  if (String(gate.activation_gate.status) === 'not_applicable') return 'atomic_not_applicable'
  if (String(gate.activation_gate.status) === 'prefilter_failed') return 'prefilter_failed'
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

const CANDIDATE_PROMOTION_NOTE = '升級需分層評估＋Wei 核准；目前未開放自動升級。'

/** 狀態一律「形狀＋顏色＋中文」：ok 實心圓、warn 三角、fail 菱形、na 空心圓。 */
const ROW_STATE: Record<StrategyHealthBucket, { tone: StatusTone; label: string; hint: string }> = {
  execution_eligible: { tone: 'ok', label: '正式・全額', hint: '成熟度關卡通過，正式 policy 權重 > 0，會影響待買。' },
  performance_cooldown: { tone: 'warn', label: '正式・降溫', hint: '策略自己的主要週期分數連續兩期為負，權重降到有上限的保留份額。' },
  formal_policy_pending: { tone: 'warn', label: '正式・權重 0', hint: '成熟度關卡通過，但目前生效的正式 policy 沒有給正權重；不是績效降溫。' },
  accumulating: { tone: 'na', label: '證據累積中', hint: '持續選股與評估，等待 T+5、樣本數或成熟交易日。' },
  evidence_repair: { tone: 'fail', label: '需修復', hint: '報酬帳本、決策紀錄或 PIT 資料要先修好才能評估。' },
  read_unavailable: { tone: 'na', label: '資料未讀到', hint: '策略數據 API 沒有回應這個策略；不代表資料遺失。' },
  promotion_pending: { tone: 'na', label: '候選・待審核', hint: CANDIDATE_PROMOTION_NOTE },
  prefilter_failed: { tone: 'fail', label: '候選・前置未過', hint: '前置檢查未通過。' },
  atomic_not_applicable: { tone: 'na', label: '候選・不參與替換', hint: '執行校準或只觀察的策略，不參與選股策略替換。' },
}

function gateReasonLabel(reason: string): string {
  if (reason.startsWith('decisions_lt_')) return `可評估決策不足 ${reason.replace('decisions_lt_', '')} 筆`
  if (reason.startsWith('samples_lt_')) return `成熟報酬樣本不足 ${reason.replace('samples_lt_', '')} 筆`
  if (reason.startsWith('mature_dates_lt_')) return `成熟交易日不足 ${reason.replace('mature_dates_lt_', '')} 天`
  const labels: Record<string, string> = {
    max_drawdown_missing: '最大回撤資料缺漏',
    active_max_drawdown_missing: '現任策略最大回撤資料缺漏',
    active_hit_rate_missing: '現任策略勝率資料缺漏',
    active_avg_return_missing: '現任策略平均報酬資料缺漏',
    active_date_return_lcb90_missing: '現任策略 LCB90 資料缺漏',
    production_owned_by_s12_calibration_not_selection_replacement: '正式權責屬於 S12 校準，不由選股策略替換流程升級',
    replacement_owner_unavailable: '替換權責來源讀不到',
    production_firewall_allocation_gate_blocked_reason_not_archived: '正式防火牆未放行；這一版正式 policy 沒有封存更細的原因',
    formal_owner_two_consecutive_negative_promoted_scores: '策略自己的主要週期樣本外分數連續兩期為負，進入降溫',
    formal_owner_cooldown_recovery_not_yet_confirmed: '曾連續兩期為負，尚未連續兩期轉正，維持降溫',
    formal_owner_two_consecutive_positive_promoted_scores: '主要週期樣本外分數連續兩期為正，已恢復正式權重',
    formal_owner_default_full_until_consecutive_failure: '尚未出現連續兩期負分，不觸發降溫',
    promoted_primary_horizon_calibration_missing_or_stale: '尚無對得上的主要週期校準，採中性權重',
  }
  return labels[reason] ?? reason.replace(/_/g, ' ')
}

function formalCooldownReasonCodes(
  recommendation: FormalPolicyRecommendation | undefined,
  productionFirewallQuarantined: boolean,
  ownerDecision?: StrategyFormalOwnerDecision,
): string[] {
  if (ownerDecision?.performance_state === 'cooldown') return [ownerDecision.performance_reason]
  if (recommendation?.reasons.length) return recommendation.reasons
  return productionFirewallQuarantined
    ? ['production_firewall_allocation_gate_blocked_reason_not_archived']
    : []
}

const CONTRIBUTION_MODE_LABEL: Record<StrategyFormalOwnerDecision['contribution_mode'], string> = {
  full: '全額',
  diversity_retention: '保留份額（有上限）',
  blocked: '停用',
}

type GateCell = { label: string; tone: StatusTone; text: string; detail: string }

/**
 * 關卡只有三項真的有門檻（門檻取 API）：決策＝可評估決策、樣本＝成熟報酬樣本、成熟＝成熟交易日，都用同一個滾動視窗。
 * 到門檻 ✓；未到 =「實際/門檻」（未成熟，持續累積）；報酬帳本或決策紀錄壞了才是 ✗（不會自己累積）。
 * 正式策略不以可評估決策數擋權重，決策格只列數字。勝率／Alpha／MDD 是診斷指標，沒有門檻，不畫成關卡。
 */
function gateCells(row: LearningRow, gate: StrategyPromotionGate | undefined, bucket: StrategyHealthBucket): GateCell[] {
  const t = gate?.thresholds
  const learning = row.learning
  const cell = (label: string, name: string, actual: number, threshold: number | undefined, applies = true): GateCell => {
    if (!learning.evidence_available) return { label, tone: 'na', text: '—', detail: `${name}：策略數據未讀到` }
    if (!applies) return { label, tone: 'na', text: String(actual), detail: `${name}：${actual}（正式策略不以此擋權重）` }
    if (threshold == null) return { label, tone: 'na', text: String(actual), detail: `${name}：${actual}（門檻未取得）` }
    if (actual >= threshold) return { label, tone: 'ok', text: `✓${actual}`, detail: `${name}：${actual} / 門檻 ≥ ${threshold}，通過` }
    if (bucket === 'evidence_repair') return { label, tone: 'fail', text: `✗${actual}/${threshold}`, detail: `${name}：${actual} / 門檻 ≥ ${threshold}，資料需修復，不會自己累積` }
    return { label, tone: 'warn', text: `${actual}/${threshold}`, detail: `${name}：${actual} / 門檻 ≥ ${threshold}，未成熟（累積中）` }
  }
  return [
    cell('決策', '可評估決策', learning.rolling_evaluable_decisions, t?.min_evaluable_decisions, strategyLifecycleLane(row) === 'candidate'),
    cell('樣本', '成熟報酬樣本', learning.rolling_samples, t?.min_reward_samples),
    cell('成熟', '成熟交易日', learning.rolling_reward_dates, t?.min_mature_dates),
  ]
}

const GATE_TEXT: Record<StatusTone, string> = {
  ok: 'text-ok',
  warn: 'text-warn',
  fail: 'text-fail',
  na: 'text-slate-500',
}

function Bar({ value, max }: { value: number | null; max: number }) {
  const width = value == null || max <= 0 ? 0 : Math.max(0, Math.min(100, (value / max) * 100))
  return (
    <span className="relative inline-block h-1.5 w-8 shrink-0 overflow-hidden rounded-full bg-slate-800 align-middle">
      <span className="absolute inset-y-0 left-0 rounded-full bg-ok" style={{ width: `${width}%` }} />
    </span>
  )
}

/** 實際值 vs 門檻（≥）的橫條；未到門檻是「未成熟」（warn），不是不過。 */
function GateBar({ label, actual, threshold, display }: { label: string; actual: number | null; threshold: number | null; display: string }) {
  const tone: StatusTone = actual == null || threshold == null ? 'na' : actual >= threshold ? 'ok' : 'warn'
  const rawScale = threshold == null ? Math.max(actual ?? 0, 1) : Math.max(threshold * 2, actual ?? 0)
  const scale = rawScale > 0 ? rawScale : 1
  return (
    <div className="grid grid-cols-[7.5rem_minmax(0,1fr)_4.5rem] items-center gap-2 py-0.5 text-xs">
      <span className="text-muted-foreground">{label} <span className="text-slate-500">{threshold == null ? '' : `≥${threshold}`}</span></span>
      <span className="relative h-1.5 overflow-hidden rounded-full bg-slate-800">
        <span className={`absolute inset-y-0 left-0 rounded-full ${tone === 'ok' ? 'bg-ok' : tone === 'warn' ? 'bg-warn' : 'bg-slate-600'}`} style={{ width: `${actual == null ? 0 : Math.max(0, Math.min(100, (actual / scale) * 100))}%` }} />
        {threshold != null ? <span className="absolute inset-y-0 w-px bg-slate-200" style={{ left: `${Math.min(100, (threshold / scale) * 100)}%` }} /> : null}
      </span>
      <span className={`text-right font-mono ${tone === 'warn' ? 'text-warn' : 'text-slate-200'}`}>{display}</span>
    </div>
  )
}

/**
 * 每日投組 Alpha（產業中性超額報酬 / residual return，雙邊成本對消）累積曲線；只畫 API 回傳的日序列，不補點。
 * return_fraction：H-tranche 等權重疊複利（H 取自 learning.horizon_days，與後端 rolling MDD 同一條曲線）；
 * r_multiple（S12）：R 倍數不能當報酬率複利，改逐日加總、標 R。
 */
function StrategyTrendChart({
  series,
  windowSessions,
  evidenceAvailable,
  unit,
  horizonDays,
}: {
  series: LearningRow['learning']['rolling_daily_series']
  windowSessions: number | null
  evidenceAvailable: boolean
  unit: 'return_fraction' | 'r_multiple'
  horizonDays?: number | null
}) {
  if (!evidenceAvailable) return <p className="text-xs text-muted-foreground">策略數據未讀到，無法畫趨勢。</p>
  if (series == null) return <p className="text-xs text-warn"><StatusIcon tone="warn" size={10} /> 需後端提供策略日序列（目前 API 沒有回傳）</p>
  if (!series.length) return <p className="text-xs text-muted-foreground">這段期間沒有成熟報酬日，畫不出曲線。</p>
  const additive = unit === 'r_multiple'
  const { origin, points, trancheCount } = buildStrategyTrendPoints(series, unit, horizonDays)
  const values = [origin, ...points.map((point) => point.equity)]
  const min = Math.min(...values)
  const max = Math.max(...values)
  const span = max - min || 0.001
  const width = 360
  const height = 96
  const x = (index: number) => (points.length === 1 ? width / 2 : (index / (points.length - 1)) * width)
  const y = (value: number) => height - 4 - ((value - min) / span) * (height - 8)
  const path = points.map((point, index) => `${index ? 'L' : 'M'}${x(index).toFixed(1)},${y(point.equity).toFixed(1)}`).join(' ')
  const last = points[points.length - 1]
  const total = last.equity - origin
  const stroke = total > 0 ? 'var(--up)' : total < 0 ? 'var(--down)' : '#94a3b8'
  return (
    <figure className="m-0">
      <figcaption className="mb-1 flex items-baseline justify-between gap-2 text-xs text-muted-foreground">
        <span>近 {windowSessions ?? '—'} 交易日 · {points.length} 個成熟報酬日{!additive && trancheCount > 1 ? ` · ${trancheCount} 批等權重疊` : ''}</span>
        <span>累積 <span className={`font-mono ${signedClass(total)}`}>{rewardMetric(total, unit)}</span></span>
      </figcaption>
      <svg viewBox={`0 0 ${width} ${height}`} className="h-24 w-full" role="img" aria-label={`${additive ? 'R 倍數' : 'Alpha '}累積曲線，${formatDate(points[0].date)} 至 ${formatDate(last.date)}，累積 ${rewardMetric(total, unit)}`}>
        <line x1={0} x2={width} y1={y(origin)} y2={y(origin)} stroke="#475569" strokeDasharray="3 3" strokeWidth={1} />
        <path d={path} fill="none" stroke={stroke} strokeWidth={1.6} />
        {points.map((point, index) => <circle key={point.date} cx={x(index)} cy={y(point.equity)} r={1.6} fill={stroke}><title>{formatStrategyTrendTooltip(point.date, point.equity, origin, unit)}</title></circle>)}
      </svg>
      <div className="flex justify-between font-mono text-xs text-slate-500"><span>{formatDate(points[0].date)}</span><span>{formatDate(last.date)}</span></div>
    </figure>
  )
}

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

type TableRow = {
  key: string
  row: LearningRow
  gate: StrategyPromotionGate | undefined
  bucket: StrategyHealthBucket
  weight: number | null
  ownerDecision: StrategyFormalOwnerDecision | undefined
}

/** 今日命中一格：count null＝未知（不是 0），title 說明原因。 */
type HitCell = { count: number | null; share?: number | null; color?: string; title?: string }

const STRATEGY_TABLE_COLUMNS = 10

type StrategyListProps = {
  groups: Array<{ key: StrategyLifecycleLane; label: string; rows: TableRow[] }>
  maxWeight: number
  selectedKey: string | null
  onSelect: (key: string) => void
  hitFor: (row: LearningRow) => HitCell
  maxHit: number
}

function WeightValue({ weight, maxWeight, ownerDecision }: { weight: number | null; maxWeight: number; ownerDecision: StrategyFormalOwnerDecision | undefined }) {
  return weight != null && weight > 0
    ? <span className="inline-flex items-center gap-1.5"><Bar value={weight} max={maxWeight} /><span className="font-mono text-slate-200">{pct(weight, 0)}</span>{ownerDecision?.contribution_mode === 'diversity_retention' ? <span className="text-xs text-warn" title="降溫後保留的有上限份額">保留</span> : null}</span>
    : <span className="font-mono text-slate-500">{weight == null ? '—' : '0'}</span>
}

function HitValue({ hit, maxHit }: { hit: HitCell; maxHit: number }) {
  if (hit.count == null) return <span className="font-mono text-slate-500">—</span>
  if (hit.count <= 0) return <span className="font-mono text-slate-500">0</span>
  return <span className="inline-flex items-center gap-1.5"><Bar value={hit.count} max={maxHit} /><span className="font-mono text-slate-200">{hit.count}</span>{hit.share != null ? <span className="text-slate-500">{(hit.share * 100).toFixed(0)}%</span> : null}</span>
}

/** 勝率／Alpha／MDD：同一個滾動視窗；報酬未就緒一律 —。 */
function diagnosticValues(learning: LearningRow['learning']): Array<{ label: string; text: string; className: string }> {
  const noReward = !learning.evidence_available || learning.reward_state !== 'ready'
  return [
    { label: '勝率', text: noReward ? '—' : pct(learning.rolling_hit_rate, 0), className: noReward ? 'text-slate-500' : 'text-slate-300' },
    { label: 'Alpha', text: noReward ? '—' : rewardMetric(learning.rolling_avg_return_pct, learning.reward_unit), className: noReward ? 'text-slate-500' : signedClass(learning.rolling_avg_return_pct) },
    { label: 'MDD', text: noReward ? '—' : rewardMetric(learning.rolling_max_drawdown_pct, learning.reward_unit, 1), className: noReward ? 'text-slate-500' : signedClass(learning.rolling_max_drawdown_pct) },
  ]
}

const selectKeys = (key: string, onSelect: (key: string) => void) => (event: KeyboardEvent<HTMLElement>) => {
  if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onSelect(key) }
}

/** ≥900px：表格。窄於 900px 隱藏，改用 StrategyCards（2026-12-01 Wei：任何寬度都不得有橫向捲軸）。 */
function StrategyTable({ groups, maxWeight, selectedKey, onSelect, hitFor, maxHit }: StrategyListProps) {
  return (
    <div className="hidden overflow-x-auto min-[900px]:block">
      <table className="w-full border-collapse text-xs">
        <thead>
          <tr className="whitespace-nowrap border-b border-slate-800 text-left text-xs font-medium text-muted-foreground">
            <th className="px-1.5 py-1.5 font-medium">策略</th>
            <th className="px-1.5 py-1.5 font-medium">狀態</th>
            <th className="px-1.5 py-1.5 font-medium">正式權重</th>
            <th className="px-1.5 py-1.5 font-medium" title="每日流程 API 的命中檔數，以 strategy_id 對齊">今日命中</th>
            <th className="px-1.5 py-1.5 text-right font-medium" title="關卡：滾動視窗內可評估決策數，門檻取 API（候選才檢查）">決策</th>
            <th className="px-1.5 py-1.5 text-right font-medium" title="關卡：滾動視窗內成熟報酬樣本數，門檻取 API">樣本</th>
            <th className="px-1.5 py-1.5 text-right font-medium" title="關卡：滾動視窗內成熟交易日數，門檻取 API">成熟</th>
            <th className="px-1.5 py-1.5 text-right font-medium">勝率</th>
            <th className="px-1.5 py-1.5 text-right font-medium">Alpha</th>
            <th className="px-1.5 py-1.5 text-right font-medium">MDD</th>
          </tr>
        </thead>
        {groups.map((group) => (
          <tbody key={group.key}>
            <tr><td colSpan={STRATEGY_TABLE_COLUMNS} className="bg-slate-900/60 px-1.5 py-1 text-xs font-semibold text-slate-400">{group.label} {group.rows.length}</td></tr>
            {group.rows.map(({ key, row, gate, bucket, weight, ownerDecision }) => {
              const state = ROW_STATE[bucket]
              const selected = key === selectedKey
              const hit = hitFor(row)
              return (
                <tr
                  key={key}
                  aria-selected={selected}
                  tabIndex={0}
                  onClick={() => onSelect(key)}
                  onKeyDown={selectKeys(key, onSelect)}
                  className={`cursor-pointer border-b border-slate-800/70 outline-none transition focus-visible:ring-2 focus-visible:ring-cyan-300/70 ${selected ? 'bg-cyan-300/[0.08]' : 'hover:bg-slate-900/70'}`}
                >
                  <td className="px-1.5 py-1.5"><span className="flex min-w-0 items-center gap-1.5"><i className="inline-block h-[9px] w-[9px] shrink-0 rounded-sm" style={{ background: hit.color ?? '#334155' }} /><span className="break-words font-semibold leading-snug text-slate-100" title={`${row.name}（${row.id}:${row.version}）`}>{row.name}</span></span></td>
                  <td className="whitespace-nowrap px-1.5 py-1.5"><StatusText tone={state.tone} title={state.hint} className="text-xs">{state.label}</StatusText></td>
                  <td className="whitespace-nowrap px-1.5 py-1.5"><WeightValue weight={weight} maxWeight={maxWeight} ownerDecision={ownerDecision} /></td>
                  <td className="whitespace-nowrap px-1.5 py-1.5" title={hit.title}><HitValue hit={hit} maxHit={maxHit} /></td>
                  {gateCells(row, gate, bucket).map((cell) => (
                    <td key={cell.label} title={cell.detail} className={`cursor-help whitespace-nowrap px-1.5 py-1.5 text-right font-mono ${GATE_TEXT[cell.tone]}`}>{cell.text}</td>
                  ))}
                  {diagnosticValues(row.learning).map((metric) => (
                    <td key={metric.label} className={`px-1.5 py-1.5 text-right font-mono ${metric.className}`}>{metric.text}</td>
                  ))}
                </tr>
              )
            })}
            {!group.rows.length ? <tr><td colSpan={STRATEGY_TABLE_COLUMNS} className="px-1.5 py-2 text-muted-foreground">沒有{group.label}。</td></tr> : null}
          </tbody>
        ))}
      </table>
    </div>
  )
}

/** 窄於 900px：每個策略一張卡片，欄位與表格相同；點卡片＝點表格列（選取並顯示明細）。 */
function StrategyCards({ groups, maxWeight, selectedKey, onSelect, hitFor, maxHit }: StrategyListProps) {
  const field = (label: string, value: ReactNode, className = '', title?: string) => (
    <div key={label} className={`min-w-0 ${className}`} title={title}>
      <dt className="text-xs text-muted-foreground">{label}</dt>
      <dd className="min-w-0 [overflow-wrap:anywhere]">{value}</dd>
    </div>
  )
  return (
    <div className="space-y-2 px-2 pb-2 pt-1 min-[900px]:hidden" aria-label="策略卡片">
      {groups.map((group) => (
        <section key={group.key} aria-label={group.label}>
          <h3 className="px-1 py-1 text-xs font-semibold text-slate-400">{group.label} {group.rows.length}</h3>
          {!group.rows.length ? <p className="px-1 py-1 text-xs text-muted-foreground">沒有{group.label}。</p> : null}
          <ul className="space-y-1.5">
            {group.rows.map(({ key, row, gate, bucket, weight, ownerDecision }) => {
              const state = ROW_STATE[bucket]
              const selected = key === selectedKey
              const hit = hitFor(row)
              return (
                <li key={key}>
                  <div
                    role="button"
                    aria-pressed={selected}
                    tabIndex={0}
                    onClick={() => onSelect(key)}
                    onKeyDown={selectKeys(key, onSelect)}
                    className={`cursor-pointer rounded-md border px-2.5 py-2 text-xs outline-none transition focus-visible:ring-2 focus-visible:ring-cyan-300/70 ${selected ? 'border-cyan-300/40 bg-cyan-300/[0.08]' : 'border-slate-800 hover:bg-slate-900/70'}`}
                  >
                    <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-0.5">
                      <i className="inline-block h-[9px] w-[9px] shrink-0 rounded-sm" style={{ background: hit.color ?? '#334155' }} />
                      <span className="min-w-0 break-words font-semibold text-slate-100" title={`${row.id}:${row.version}`}>{row.name}</span>
                      <StatusText tone={state.tone} title={state.hint} className="text-xs">{state.label}</StatusText>
                    </div>
                    <dl className="mt-1.5 grid grid-cols-6 gap-x-3 gap-y-1">
                      {field('正式權重', <WeightValue weight={weight} maxWeight={maxWeight} ownerDecision={ownerDecision} />, 'col-span-3 min-[480px]:col-span-2')}
                      {field('今日命中', <HitValue hit={hit} maxHit={maxHit} />, 'col-span-3 min-[480px]:col-span-4', hit.title)}
                      {gateCells(row, gate, bucket).map((cell) => field(`關卡・${cell.label}`, <span className={`font-mono ${GATE_TEXT[cell.tone]}`}>{cell.text}</span>, 'col-span-2', cell.detail))}
                      {diagnosticValues(row.learning).map((metric) => field(metric.label, <span className={`font-mono ${metric.className}`}>{metric.text}</span>, 'col-span-2'))}
                    </dl>
                  </div>
                </li>
              )
            })}
          </ul>
        </section>
      ))}
    </div>
  )
}

function SideSection({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="border-t border-slate-800 pt-2">
      <h3 className="mb-1 text-xs font-semibold text-slate-300">{title}</h3>
      {children}
    </section>
  )
}

function StrategyDetailPanel({
  item,
  profile,
  formalRecommendation,
  formalReasonLineageAvailable,
  formalQuarantined,
  windowSessions,
  todayHit,
}: {
  item: TableRow | null
  profile: StrategyEvidenceProfile | undefined
  formalRecommendation: FormalPolicyRecommendation | undefined
  formalReasonLineageAvailable: boolean
  formalQuarantined: boolean
  windowSessions: number | null
  todayHit: HitCell | null
}) {
  if (!item) return <aside className="rounded-xl border border-slate-800 bg-slate-950/70 p-3"><DataState kind="empty" title="點選左側策略查看細節" /></aside>
  const { row, gate, bucket, weight, ownerDecision } = item
  const learning = row.learning
  const state = ROW_STATE[bucket]
  const lane = strategyLifecycleLane(row)
  const t = gate?.thresholds
  const cooldownReasons = formalCooldownReasonCodes(formalRecommendation, formalQuarantined, ownerDecision)
  const pendingReasons = bucket === 'formal_policy_pending' ? formalCooldownReasonCodes(formalRecommendation, formalQuarantined) : []
  const whyTitle = bucket === 'evidence_repair' ? '為什麼需修復'
    : bucket === 'read_unavailable' ? '為什麼沒有狀態'
    : lane === 'candidate' ? '為什麼還不能升級'
    : bucket === 'performance_cooldown' ? '為什麼降溫'
    : bucket === 'formal_policy_pending' || bucket === 'accumulating' ? '為什麼權重是 0'
    : '為什麼是這個權重'
  const why: string[] = (() => {
    if (bucket === 'read_unavailable') return ['策略數據 API 沒有回應這個策略，無法判定。']
    if (bucket === 'evidence_repair') {
      if (learning.reward_state === 'reward_join_missing') return [`報酬帳本對不上：成熟標籤已到 ${learning.mature_label_max_date ?? '未知'}，但 ${learning.latest_reward_date ?? '尚無'} 之後的正式命中沒有串進報酬。請通知 M1-c 補跑報酬帳本（POST /api/admin/strategy/reward-ledger/refresh）。`]
      if (learning.reward_state === 'unavailable') return ['決策都不可評估，沒有可用的報酬樣本。']
      return (gate?.missing_evidence ?? []).map(gateReasonLabel)
    }
    if (bucket === 'performance_cooldown') {
      return [
        ...(cooldownReasons.length ? cooldownReasons.map(gateReasonLabel) : [formalReasonLineageAvailable ? '正式 policy 沒有留下降溫原因。' : '正式 policy 的原因紀錄未取得，不拿預覽原因代替。']),
        ownerDecision ? `連續負分 ${ownerDecision.negative_calibration_streak} 期 · 連續正分 ${ownerDecision.positive_calibration_streak} 期 · 權重乘數 ${ownerDecision.weight_multiplier}` : '',
      ].filter(Boolean)
    }
    if (bucket === 'execution_eligible') {
      return [
        `成熟度關卡通過：樣本 ${learning.rolling_samples} ≥ ${t?.min_reward_samples ?? '—'}、成熟日 ${learning.rolling_reward_dates} ≥ ${t?.min_mature_dates ?? '—'}。`,
        `正式 policy 給 ${pct(weight)}（待買份額，不是資金比例）。`,
        ownerDecision ? `主要週期 ${ownerDecision.primary_horizon_days} 日 · 多週期分數 ${ownerDecision.multi_horizon_score == null ? '—' : ownerDecision.multi_horizon_score.toFixed(2)} · 權重乘數 ${ownerDecision.weight_multiplier} · ${CONTRIBUTION_MODE_LABEL[ownerDecision.contribution_mode]}` : '',
      ].filter(Boolean)
    }
    if (bucket === 'formal_policy_pending') {
      return pendingReasons.length
        ? pendingReasons.map(gateReasonLabel)
        : [formalReasonLineageAvailable ? '正式 policy 給 0，但沒有留下更細的原因；下一次盤後鏈重新封存後再看。' : '正式 policy 的原因紀錄未取得。', '不是績效降溫，也不代表資料壞掉。']
    }
    const missing = (gate?.missing_evidence ?? []).map(gateReasonLabel)
    if (lane === 'candidate') {
      if (bucket === 'atomic_not_applicable') return ['此策略負責執行校準或只觀察，不參與選股策略替換。']
      return [...missing, CANDIDATE_PROMOTION_NOTE]
    }
    return missing.length ? missing : ['持續累積證據中。']
  })()
  const formalTitle = lane === 'active' ? `正式權重 ${weight == null ? '—' : pct(weight)}${ownerDecision ? ` · ${CONTRIBUTION_MODE_LABEL[ownerDecision.contribution_mode]}` : ''}` : '候選（不影響待買）'
  return (
    <aside className="sv-readable-card-content space-y-2 rounded-xl border border-slate-800 bg-slate-950/70 p-3 xl:sticky xl:top-4 xl:self-start">
      <header>
        <h2 className="break-words text-sm font-semibold text-slate-100" title={`${row.id}:${row.version}`}>{row.name}</h2>
        <p className="mt-0.5 flex flex-wrap items-center gap-x-2 text-xs text-muted-foreground">
          <StatusText tone={state.tone} title={state.hint}>{state.label}</StatusText>
          <span>{formalTitle}</span>
          <span title={todayHit?.title}>今日命中 {todayHit?.count == null ? '—' : `${todayHit.count} 檔`}</span>
          <span title="勝率、Alpha、MDD 都是同一個滾動視窗">最新報酬 {formatDate(learning.latest_reward_date, '尚無')}</span>
        </p>
      </header>

      <SideSection title="關卡（實際值 vs 門檻）">
        {lane === 'candidate' ? <GateBar label="可評估決策" actual={learning.rolling_evaluable_decisions} threshold={t?.min_evaluable_decisions ?? null} display={String(learning.rolling_evaluable_decisions)} /> : null}
        <GateBar label="成熟報酬樣本" actual={learning.rolling_samples} threshold={t?.min_reward_samples ?? null} display={String(learning.rolling_samples)} />
        <GateBar label="成熟交易日" actual={learning.rolling_reward_dates} threshold={t?.min_mature_dates ?? null} display={String(learning.rolling_reward_dates)} />
        <dl className="mt-1 grid grid-cols-4 gap-1 text-xs" title="診斷指標：API 沒有設門檻，只看數值">
          {[
            ['勝率', learning.reward_state === 'ready' ? pct(learning.rolling_hit_rate) : '—', ''],
            ['Alpha', learning.reward_state === 'ready' ? rewardMetric(learning.rolling_avg_return_pct, learning.reward_unit) : '—', signedClass(learning.rolling_avg_return_pct)],
            ['Alpha LCB90', learning.reward_state === 'ready' ? rewardMetric(learning.rolling_date_return_lcb90, learning.reward_unit) : '—', signedClass(learning.rolling_date_return_lcb90)],
            ['MDD', learning.reward_state === 'ready' ? rewardMetric(learning.rolling_max_drawdown_pct, learning.reward_unit, 1) : '—', signedClass(learning.rolling_max_drawdown_pct)],
          ].map(([label, value, tone]) => (
            <div key={label} className="rounded border border-slate-800 px-1.5 py-1">
              <dt className="text-xs text-muted-foreground">{label}</dt>
              <dd className={`font-mono ${tone || 'text-slate-200'}`}>{value}</dd>
            </div>
          ))}
        </dl>
        <p className="mt-0.5 text-xs text-slate-500">勝率／Alpha／MDD：診斷指標，沒有門檻。</p>
      </SideSection>

      <SideSection title={whyTitle}>
        <ul className="list-disc space-y-0.5 pl-4 text-[0.8125rem] leading-5 text-slate-200">
          {why.map((line, index) => <li key={index}>{line}</li>)}
        </ul>
        {profile ? <p className="mt-1 text-xs text-muted-foreground" title="依策略特性用 3、5 或 10 日結果窗；全部成熟的指標才會在上限內調整正式權重">多週期證據：主要週期 {profile.primary_horizon_days} 日 · 指標成熟 {profile.metric_completion?.ready ?? 0} / {profile.metric_completion?.total ?? profile.required_metrics.length} · {profile.production_authority === 'formal_owner_input_active' ? '已是正式權重輸入' : profile.production_authority === 'formal_owner_input_ready' ? '就緒，待下一版正式 policy' : '只供比較'}</p> : null}
      </SideSection>

      <SideSection title={learning.reward_unit === 'r_multiple' ? '趨勢：每日 R 倍數累積（加總）' : '趨勢：每日 Alpha 累積（產業中性超額報酬，相對產業基準）'}>
        <StrategyTrendChart series={learning.rolling_daily_series} windowSessions={windowSessions} evidenceAvailable={learning.evidence_available} unit={learning.reward_unit} horizonDays={learning.horizon_days} />
      </SideSection>
    </aside>
  )
}


/**
 * 策略資料（原策略實驗室頁的 state、load、衍生值）；唯讀，頁面不放 prod 寫入動作。
 * 頁面 mount 就載入，不等流程 API；讀取失敗只影響策略區塊。
 */
export function useStrategyLab() {
  const queryClient = useQueryClient()
  const [refreshing, setRefreshing] = useState(false)
  const [selectedStrategyKey, setSelectedStrategyKey] = useState<string | null>(null)
  const pickStrategy = (key: string) => { setSelectedStrategyKey(key) }

  const learningQuery = useQuery({
    queryKey: STRATEGY_LEARNING_QUERY_KEY,
    queryFn: ({ signal }) => strategyLabApi.learning(undefined, { signal, timeoutMs: STRATEGY_LAB_QUERY_TIMEOUT_MS }),
    retry: STRATEGY_LAB_QUERY_RETRY,
    staleTime: STRATEGY_LAB_QUERY_STALE_MS,
  })
  const specsQuery = useQuery({
    queryKey: STRATEGY_SPECS_QUERY_KEY,
    queryFn: ({ signal }) => strategyLabApi.specs({ signal, timeoutMs: STRATEGY_LAB_QUERY_TIMEOUT_MS }),
    retry: STRATEGY_LAB_QUERY_RETRY,
    staleTime: STRATEGY_LAB_QUERY_STALE_MS,
  })
  const evidenceQuery = useQuery({
    queryKey: STRATEGY_EVIDENCE_PROFILES_QUERY_KEY,
    queryFn: ({ signal }) => strategyLabApi.evidenceProfiles({ signal, timeoutMs: STRATEGY_LAB_QUERY_TIMEOUT_MS }),
    retry: STRATEGY_LAB_QUERY_RETRY,
    staleTime: STRATEGY_LAB_QUERY_STALE_MS,
  })

  const derived = useMemo(() => deriveStrategyLabState<LearningRow>({
    learningData: learningQuery.data,
    learningError: learningQuery.isError ? learningQuery.error : null,
    learningPending: learningQuery.isPending,
    learningUpdatedAt: learningQuery.dataUpdatedAt,
    specsData: specsQuery.data,
    specsError: specsQuery.isError ? specsQuery.error : null,
    specsPending: specsQuery.isPending,
    specsUpdatedAt: specsQuery.dataUpdatedAt,
    evidenceData: evidenceQuery.data,
    evidenceError: evidenceQuery.isError ? evidenceQuery.error : null,
    evidencePending: evidenceQuery.isPending,
    evidenceUpdatedAt: evidenceQuery.dataUpdatedAt,
    toRegistryRow: registryLearningRow,
    toLearningRow: (row) => row,
  }), [
    learningQuery.data, learningQuery.isError, learningQuery.error, learningQuery.isPending, learningQuery.dataUpdatedAt,
    specsQuery.data, specsQuery.isError, specsQuery.error, specsQuery.isPending, specsQuery.dataUpdatedAt,
    evidenceQuery.data, evidenceQuery.isError, evidenceQuery.error, evidenceQuery.isPending, evidenceQuery.dataUpdatedAt,
  ])

  const { learning, profiles, strategyLanes, rows, loading, error, notice, staleBanner } = derived

  const reload = useCallback(() => {
    setRefreshing(true)
    void Promise.allSettled([
      queryClient.fetchQuery({
        queryKey: STRATEGY_LEARNING_QUERY_KEY,
        queryFn: ({ signal }) => strategyLabApi.learning(undefined, {
          signal,
          timeoutMs: STRATEGY_LAB_QUERY_TIMEOUT_MS,
          fresh: true,
        }),
        staleTime: 0,
      }),
      specsQuery.refetch(),
      queryClient.fetchQuery({
        queryKey: STRATEGY_EVIDENCE_PROFILES_QUERY_KEY,
        queryFn: ({ signal }) => strategyLabApi.evidenceProfiles({
          signal,
          timeoutMs: STRATEGY_LAB_QUERY_TIMEOUT_MS,
          fresh: true,
        }),
        staleTime: 0,
      }),
    ]).finally(() => {
      setRefreshing(false)
    })
  }, [queryClient, specsQuery])

  const visibleRows = useMemo(() => rows.filter((row) => row.status !== 'retired'), [rows])
  const gateById = useMemo(() => new Map((learning?.promotion_gate ?? []).map((gate) => [`${gate.strategy_id}:${gate.strategy_version}`, gate])), [learning])
  const profileById = useMemo(() => new Map(profiles.map((profile) => [`${profile.strategy_id}:${profile.strategy_version}`, profile])), [profiles])
  const previewPolicyVersion = learning?.policy_state_preview?.version ?? null
  // 正式權重只認「production_effect＋封存 lineage」；缺一就不顯示權重（fail closed）。
  const formalPolicy = strategyLanes?.formal.production_effect === true
    ? strategyLanes.formal.formal_policy_lineage ?? null
    : null
  const formalBasePolicyVersion = strategyLanes?.formal.base_policy_version ?? null
  const formalBasePolicyAsOfDate = strategyLanes?.formal.base_policy_as_of_date ?? null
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
  const formalOwnerDecisions = useMemo(() => formalPolicy?.owner_strategy_decisions ?? {}, [formalPolicy])
  const formalQuarantinedStrategyIds = formalPolicy?.quarantined_strategy_ids ?? []

  const tableRows = useMemo<TableRow[]>(() => visibleRows.map((row) => {
    const key = `${row.id}:${row.version}`
    const gate = gateById.get(key)
    const weight = strategyWeight(formalPolicyWeights, row.id)
    const ownerDecision = formalOwnerDecisions[row.id]
    return { key, row, gate, weight, ownerDecision, bucket: strategyHealthBucket(row, gate, weight, ownerDecision) }
  }), [visibleRows, gateById, formalPolicyWeights, formalOwnerDecisions])

  const groups = useMemo(() => {
    const activeOrder: Record<StrategyHealthBucket, number> = {
      execution_eligible: 0, performance_cooldown: 0, formal_policy_pending: 1, accumulating: 2,
      evidence_repair: 3, read_unavailable: 4, promotion_pending: 5, prefilter_failed: 5, atomic_not_applicable: 5,
    }
    const active = tableRows.filter((item) => strategyLifecycleLane(item.row) === 'active')
      .sort((left, right) => activeOrder[left.bucket] - activeOrder[right.bucket]
        || (right.weight ?? 0) - (left.weight ?? 0)
        || left.row.name.localeCompare(right.row.name, 'zh-Hant'))
    const candidate = tableRows.filter((item) => strategyLifecycleLane(item.row) === 'candidate')
      .sort((left, right) => right.row.learning.rolling_reward_dates - left.row.learning.rolling_reward_dates
        || left.row.name.localeCompare(right.row.name, 'zh-Hant'))
    return [
      { key: 'active' as const, label: '正式策略', rows: active },
      { key: 'candidate' as const, label: '候選策略', rows: candidate },
    ]
  }, [tableRows])
  const orderedRows = useMemo(() => groups.flatMap((group) => group.rows), [groups])

  useEffect(() => {
    if (!orderedRows.some((item) => item.key === selectedStrategyKey)) {
      setSelectedStrategyKey(orderedRows[0]?.key ?? null)
    }
  }, [orderedRows, selectedStrategyKey])
  const selected = orderedRows.find((item) => item.key === selectedStrategyKey) ?? null
  const snapshotDate = learning?.date ?? null

  const activeItems = groups[0].rows
  const candidateItems = groups[1].rows
  const affecting = activeItems.filter((item) => item.gate?.allocation_eligible === true && (item.weight ?? 0) > 0)
  const affectingWeight = affecting.reduce((sum, item) => sum + (item.weight ?? 0), 0)
  const positiveWeights = Object.values(formalPolicyWeights).map(Number).filter((weight) => Number.isFinite(weight) && weight > 0).sort((left, right) => right - left)
  const positiveTotal = positiveWeights.reduce((sum, weight) => sum + weight, 0)
  const top3Share = positiveTotal > 0 ? positiveWeights.slice(0, 3).reduce((sum, weight) => sum + weight, 0) / positiveTotal : null
  const candidateMature = candidateItems.filter((item) => item.gate
    && item.row.learning.rolling_samples >= item.gate.thresholds.min_reward_samples
    && item.row.learning.rolling_reward_dates >= item.gate.thresholds.min_mature_dates).length
  const repairItems = tableRows.filter((item) => item.bucket === 'evidence_repair')
  const concentratedGateShare = formalPolicy != null && activeItems.length > 1 && positiveWeights.length === 1
  const concentratedStrategy = Object.entries(formalPolicyWeights).find(([, weight]) => Number(weight) > 0) ?? null
  const maxWeight = Math.max(0.0001, ...positiveWeights)
  const health = learning?.decision_evidence_health

  const policyTag = formalPolicy
    ? `正式 policy 截止 ${formatDate(formalPolicy.knowledge_cutoff_date, '—')} · ${formalPolicyRefreshRequired ? '待下一輪封存' : '最新'}`
    : '正式 policy 未取得'
  const policyTitle = formalPolicy
    ? [`正式 policy：${formalPolicy.policy_id} v${formalPolicy.version}`, `知識截止日：${formatDate(formalPolicy.knowledge_cutoff_date, '—')}`, `Adaptive base：${formalBasePolicyVersion ?? '—'}（${formatDate(formalBasePolicyAsOfDate, '—')}）`, `目前預覽：${previewPolicyVersion ?? '—'}`, `資料快照日：${formatDate(snapshotDate, '—')}`].join('\n')
    : '正式 production 權限或封存 lineage 未取得；權重一律不顯示。'

  return {
    loading, refreshing, error, notice, staleBanner, reload,
    learning, visibleRows, groups, orderedRows, selected, selectedStrategyKey, pickStrategy, profileById,
    formalPolicy, formalPolicyRefreshRequired, formalPolicyReasonLineageAvailable, formalLifecycleRecommendations,
    formalQuarantinedStrategyIds, formalBasePolicyAsOfDate,
    activeItems, candidateItems, affecting, affectingWeight, positiveWeights, top3Share, candidateMature,
    repairItems, concentratedGateShare, concentratedStrategy, maxWeight, health, policyTag, policyTitle,
  }
}

export type StrategyLab = ReturnType<typeof useStrategyLab>

/** 頁首右側：policy tag、重新讀取。頁面不放 prod 寫入按鈕；補跑由 M1-c 執行。 */
export function StrategyLabActions({ lab }: { lab: StrategyLab }) {
  const { formalPolicy, formalPolicyRefreshRequired, policyTag, policyTitle, refreshing, reload } = lab
  return (
    <div className="flex flex-wrap items-center gap-1.5">
      <span title={policyTitle} className={`cursor-help rounded border px-1.5 py-0.5 text-xs ${formalPolicy ? (formalPolicyRefreshRequired ? STATUS_CHIP.warn : 'border-slate-700 text-slate-300') : STATUS_CHIP.na}`}>{policyTag}</span>
      <Button size="sm" variant="outline" className="h-7 px-2 text-xs" disabled={refreshing} onClick={reload}>
        <RefreshCw className={`mr-1 h-3 w-3 ${refreshing ? 'animate-spin' : ''}`} /> 重新讀取
      </Button>
    </div>
  )
}

type KpiProps = { tone?: StatusTone; label: string; children: ReactNode; sub?: ReactNode; title?: string }

/** 「策略」KPI 組；樣式由頁面的 Kpi 統一（數字 0.875rem）。 */
export function StrategyLabKpis({ lab, Kpi }: { lab: StrategyLab; Kpi: (props: KpiProps) => ReactNode }) {
  const { loading, activeItems, visibleRows, formalPolicy, affecting, affectingWeight, top3Share, positiveWeights, concentratedGateShare, candidateItems, candidateMature, repairItems } = lab
  if (loading) return <Kpi tone="na" label="策略">讀取中…</Kpi>
  return (
    <>
      <Kpi label="正式策略" sub={`/ 全部 ${visibleRows.length}`}>{activeItems.length}</Kpi>
      <Kpi label="目前影響待買" title="成熟度關卡通過且正式 policy 權重 > 0；權重是待買份額，不是資金比例"
        sub={<>個 · 權重合計 <b className="sv-num text-[#f5f7fb]">{formalPolicy ? pct(affectingWeight, 0) : '—'}</b></>}>{formalPolicy ? affecting.length : '—'}</Kpi>
      <Kpi label="前 3 名占" sub={<>（正權重 {positiveWeights.length} 個）{concentratedGateShare ? <StatusText tone="warn" className="ml-1">只剩 1 個</StatusText> : null}</>}>{top3Share == null ? '—' : pct(top3Share, 0)}</Kpi>
      <Kpi label="候選" title="成熟度達標＝樣本與成熟交易日都到門檻；升級需分層評估＋Wei 核准，目前未開放自動升級"
        sub={<>· 成熟度達標 <b className="sv-num text-[#f5f7fb]">{candidateMature}</b></>}>{candidateItems.length}</Kpi>
      <Kpi tone={repairItems.length ? 'fail' : 'ok'} label="需修復">{repairItems.length}</Kpi>
    </>
  )
}

/** 警示列：決策批次無效／pending、需修復策略、policy 待封存、集中、錯誤／提示。 */
export function StrategyLabAlerts({ lab }: { lab: StrategyLab }) {
  const { health, repairItems, formalPolicyRefreshRequired, formalBasePolicyAsOfDate, concentratedGateShare, concentratedStrategy, activeItems, orderedRows, error, notice, staleBanner, reload } = lab
  const alerts = (
    <>
      {staleBanner ? (
        <div className="flex items-center gap-2 rounded-lg border border-warn/35 bg-warn/[0.08] px-3 py-1.5 text-[0.8125rem] text-slate-100" role="status">
          <StatusIcon tone="warn" size={11} /><span>{staleBanner}</span>
        </div>
      ) : null}
      {health?.latest_record_status === 'invalid' ? (
        <div className="flex items-center gap-2 rounded-lg border border-fail/35 bg-fail/[0.06] px-3 py-1.5 text-[0.8125rem] text-slate-100" role="alert">
          <StatusIcon tone="fail" size={11} /><span><b>決策證據批次無效</b>：{formatDate(health.latest_record_date, '最新日期')} 決策紀錄與 canonical matrix 對不上（列數 {health.decision_rows}/{health.matrix_rows}、可評估 {health.decision_evaluable_rows}/{health.matrix_evaluable_rows}、不一致 {health.mismatch_rows}）；不歸因為各策略 PIT 缺欄。請通知 M1-c 補跑決策紀錄。</span>
        </div>
      ) : health?.requested_date_status === 'pending' ? (
        <div className="flex items-center gap-2 rounded-lg border border-slate-700 bg-slate-900/50 px-3 py-1.5 text-[0.8125rem] text-slate-200" role="status">
          <StatusIcon tone="na" size={11} /><span>{formatDate(health.requested_date)} 盤後尚未執行；最新有效決策日 {formatDate(health.latest_valid_date, '尚無')}。這是批次還沒開始，不是 0 筆或斷鏈。</span>
        </div>
      ) : null}
      {repairItems.map((item) => (
        <div key={item.key} className="flex items-center gap-2 rounded-lg border border-fail/35 bg-fail/[0.06] px-3 py-1.5 text-[0.8125rem] text-slate-100" role="alert">
          <StatusIcon tone="fail" size={11} />
          <span><b>{item.row.name}</b>：{item.row.learning.reward_state === 'reward_join_missing'
            ? `報酬帳本對不上（成熟標籤到 ${formatDate(item.row.learning.mature_label_max_date, '未知')}，最新報酬 ${formatDate(item.row.learning.latest_reward_date, '尚無')}）`
            : item.row.learning.reward_state === 'unavailable'
              ? '決策都不可評估，沒有報酬樣本'
              : (item.gate?.missing_evidence ?? []).map(gateReasonLabel).join('、') || '證據資料缺漏'}；請通知 M1-c 補跑{item.row.learning.reward_state === 'unavailable' ? '決策紀錄' : '報酬帳本'}。</span>
        </div>
      ))}
      {formalPolicyRefreshRequired ? (
        <div className="flex items-center gap-2 rounded-lg border border-warn/30 bg-warn/[0.06] px-3 py-1.5 text-[0.8125rem] text-slate-200" role="status">
          <StatusIcon tone="warn" size={11} /><span><b>正式 policy 待下一輪封存</b>：目前仍用 {formatDate(formalBasePolicyAsOfDate, '—')} 的版本；正式權重由月度升級流程更新，更新前沿用舊版。</span>
        </div>
      ) : null}
      {concentratedGateShare && concentratedStrategy ? (
        <div className="flex items-center gap-2 rounded-lg border border-warn/30 bg-warn/[0.06] px-3 py-1.5 text-[0.8125rem] text-slate-200" role="status">
          <StatusIcon tone="warn" size={11} /><span><b>待買資格過度集中</b>：{activeItems.length} 個正式策略只有 {orderedRows.find((item) => item.row.id === concentratedStrategy[0])?.row.name ?? concentratedStrategy[0]} 拿到正權重；其餘仍選股與學習，但不能單靠自身訊號進待買。</span>
        </div>
      ) : null}
      {error && <div className="rounded-lg border border-fail/25 bg-fail/[0.04]"><DataState kind="error" title="策略資料讀取或操作失敗" code={error} onRetry={reload} /></div>}
      {notice && <div className="rounded-lg border border-warn/25 bg-warn/[0.04]"><DataState kind="stale" title={notice} /></div>}
    </>
  )
  return <section className="space-y-1 empty:hidden" aria-label="警示">{alerts}</section>
}

function hitCountText(value: number): string {
  return value.toLocaleString('en-US')
}

/** 策略表：表上方命中占比色條（點色塊＝選取該策略列）＋策略表＋明細（≥1280px 在右側，較窄時在下方）。 */
export function StrategyLabBoard({ lab, hits }: { lab: StrategyLab; hits: StrategyHits }) {
  const { loading, groups, orderedRows, maxWeight, selectedStrategyKey, pickStrategy, selected, profileById, formalLifecycleRecommendations, formalPolicyReasonLineageAvailable, formalQuarantinedStrategyIds, learning } = lab
  if (loading) return <div className="rounded-xl border border-slate-800 bg-slate-950/70 p-2"><DataState kind="loading" title="讀取策略帳本中" /></div>
  const tableIds = new Set(orderedRows.map((item) => item.row.id))
  const keyById = new Map(orderedRows.map((item) => [item.row.id, item.key]))
  const canonical = hits.kind === 'canonical' ? hits : null
  const colorById = new Map((canonical?.hits ?? []).map((hit) => [hit.id, hit.color]))
  const maxHit = canonical?.hits[0]?.count ?? 0
  const hitFor = (row: LearningRow): HitCell => {
    const id = row.id
    if (!canonical) return { count: null, title: hits.kind === 'unknown' ? '今日正式策略矩陣尚未就緒：命中檔數未知（不是 0）' : hits.kind === 'loading' ? '每日流程讀取中' : '每日流程讀取失敗' }
    const count = canonical.byId.get(id)
    if (count != null) return { count, share: canonical.totalHits ? count / canonical.totalHits : null, color: count > 0 ? colorById.get(id) ?? NO_HIT_COLOR : NO_HIT_COLOR }
    // 正式矩陣只算正式（active＋production）策略：候選不在矩陣裡＝沒算，不是 0。
    if (strategyLifecycleLane(row) !== 'active') return { count: null, title: '候選策略不在正式矩陣，今日命中未計算（不是 0）' }
    if (canonical.truncated) return { count: null, title: `只回傳命中數前 ${canonical.listedCount} 個` }
    return { count: 0, share: 0, color: NO_HIT_COLOR }
  }
  const outside = (canonical?.hits ?? []).filter((hit) => hit.count > 0 && !tableIds.has(hit.id))
  const bubbleItems = orderedRows.map((item) => ({
    key: item.key,
    id: item.row.id,
    name: item.row.name,
    lane: strategyLifecycleLane(item.row),
    hitRate: item.row.learning.evidence_available && item.row.learning.reward_state === 'ready' ? item.row.learning.rolling_hit_rate : null,
    alpha: item.row.learning.evidence_available && item.row.learning.reward_state === 'ready' ? item.row.learning.rolling_avg_return_pct : null,
    samples: item.row.learning.rolling_samples,
    weight: item.weight,
    unit: item.row.learning.reward_unit,
  }))
  return (
    <section className="grid gap-2.5 xl:grid-cols-[minmax(0,1fr)_360px] xl:items-start">
      <div className="min-w-0 rounded-lg border border-[#283140] bg-[#111319]/95">
        <header className="flex flex-wrap items-baseline gap-x-3 border-b border-white/[0.06] px-3 py-2">
          <h2 className="text-[0.875rem] font-semibold text-[#f5f7fb]">策略</h2>
          <span className="text-xs text-[#8f9bb0]">正式在上、候選在下；氣泡圖與色條皆可點選聯動右側明細</span>
        </header>
        {orderedRows.length > 0 && (
          <StrategyBubbleChart items={bubbleItems} selectedKey={selectedStrategyKey} onSelect={pickStrategy} />
        )}
        {canonical && canonical.totalHits > 0 ? (
          <div className="mx-3 mt-2 flex h-[26px] overflow-hidden rounded" role="img" aria-label="各策略今日命中占比">
            {canonical.hits.filter((hit) => hit.count > 0).map((hit) => {
              const key = keyById.get(hit.id)
              const on = key != null && key === selectedStrategyKey
              return (
                <button key={hit.id} type="button" disabled={key == null} onClick={() => { if (key) pickStrategy(key) }}
                  title={`${hit.name}：${hit.count} 檔（${((hit.count / canonical.totalHits) * 100).toFixed(0)}%）${key == null ? '・不在策略表' : ''}`}
                  className={`flex min-w-0 items-center overflow-hidden whitespace-nowrap border-r border-[#111319] px-1.5 text-xs text-[#e8ecf3] ${key == null ? 'cursor-default' : 'cursor-pointer'} ${on ? 'ring-2 ring-inset ring-white/80' : ''}`}
                  style={{ flex: hit.count, background: hit.color }}>
                  {hit.count / canonical.totalHits >= 0.08 ? hit.count : ''}
                </button>
              )
            })}
          </div>
        ) : null}
        {hits.kind === 'unknown' ? (
          <p className="mx-3 mt-2 flex items-start gap-1.5 text-xs text-[#d7deea]">
            <StatusIcon tone="warn" size={10} />
            <span>今日正式策略矩陣尚未就緒：命中檔數未知（不是 0），「今日命中」欄顯示 —。</span>
          </p>
        ) : hits.kind === 'loading' ? (
          <p className="mx-3 mt-2 text-xs text-[#7f8da3]">今日命中讀取中（每日流程 API）…</p>
        ) : hits.kind === 'error' ? (
          <p className="mx-3 mt-2 flex items-center gap-1.5 text-xs text-[#d7deea]"><StatusIcon tone="fail" size={10} />每日流程讀取失敗：今日命中未知（不是 0）<button type="button" className="underline" onClick={hits.onRetry}>重試</button></p>
        ) : null}
        {orderedRows.length
          ? <>
            <StrategyTable groups={groups} maxWeight={maxWeight} selectedKey={selectedStrategyKey} onSelect={pickStrategy} hitFor={hitFor} maxHit={maxHit} />
            <StrategyCards groups={groups} maxWeight={maxWeight} selectedKey={selectedStrategyKey} onSelect={pickStrategy} hitFor={hitFor} maxHit={maxHit} />
          </>
          : <DataState kind="empty" title="目前沒有可顯示的策略" />}
        {outside.length > 0 && (
          <p className="border-t border-white/[0.06] px-3 py-1.5 text-xs leading-5 text-[#9aa4b7]">
            今日有命中但不在策略表（{outside.length}）：{outside.map((hit) => `${hit.name}${hit.observed ? '（觀察）' : ''} ${hitCountText(hit.count)} 檔`).join('、')}
          </p>
        )}
        <footer className="flex flex-wrap items-center gap-x-3 gap-y-1 border-t border-white/[0.06] px-3 py-1.5 text-xs text-[#7f8da3]">
          <StatusText tone="ok">正式・全額</StatusText><StatusText tone="warn">正式・降溫／權重 0</StatusText><StatusText tone="na">候選／累積中</StatusText><StatusText tone="fail">需修復</StatusText>
          <span>關卡（決策／樣本／成熟）：<b className={`font-mono font-normal ${GATE_TEXT.ok}`}>✓</b> 到門檻 · <b className={`font-mono font-normal ${GATE_TEXT.warn}`}>18/30</b> 未成熟（實際/門檻）· <b className={`font-mono font-normal ${GATE_TEXT.fail}`}>✗</b> 資料需修復 · 灰字＝不適用</span>
          <span>勝率／Alpha／MDD 一律用同一個滾動視窗：近 {learning?.rolling_window?.sessions ?? '—'} 交易日（產業中性超額報酬 / residual return，相對產業基準且雙邊交易成本對消，非實單扣成本淨報酬）</span>
          {canonical ? (
            <span>今日命中＝L0 通過 {canonical.l0Passed == null ? '—' : hitCountText(canonical.l0Passed)} 檔中，各正式／觀察策略命中的檔數；一檔可被多個策略命中，占比以命中總數 {hitCountText(canonical.totalHits)} 計。{canonical.truncated ? `只回傳命中數前 ${canonical.listedCount} 個（共 ${canonical.totalCount ?? '—'} 個）；其餘顯示 —。` : ''}</span>
          ) : null}
        </footer>
      </div>
      <StrategyDetailPanel
        item={selected}
        profile={selected ? profileById.get(selected.key) : undefined}
        formalRecommendation={selected ? formalLifecycleRecommendations[selected.row.id] : undefined}
        formalReasonLineageAvailable={formalPolicyReasonLineageAvailable}
        formalQuarantined={selected ? formalQuarantinedStrategyIds.includes(selected.row.id) : false}
        windowSessions={learning?.rolling_window?.sessions ?? null}
        todayHit={selected ? hitFor(selected.row) : null}
      />
    </section>
  )
}
