/**
 * 策略區塊（原 /strategy-lab 策略實驗室，2026-12-01 Wei 核准併入 /pipeline「流程與策略」③）。
 * useStrategyLab() 管策略資料與寫入動作；Kpis／Alerts／Actions／Board 由 PipelinePage 組版。
 */
import { useCallback, useEffect, useMemo, useState, type ReactNode } from 'react'
import { useQueries, useQuery } from '@tanstack/react-query'
import StrategyNavEvidence from '@/components/StrategyNavEvidence'
import { RefreshCw } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '@/components/ui/dialog'
import { DataState } from '@/components/ui/data-state'
import { StatusIcon, StatusText } from '@/components/ui/status'
import { STATUS_CHIP, type StatusTone } from '@/lib/colorTokens'
import { formatDate } from '@/lib/format'
import { NO_HIT_COLOR, type StrategyHits } from '@/lib/strategyHits'
import type { StrategyNavEvidence as NavEvidence } from '@/lib/strategyNavContract'
import { strategyLabApi, type StrategyAdaptivePolicyState, type StrategyEvidenceProfile, type StrategyEvidenceProfilesResponse, type StrategyFormalOwnerDecision, type StrategyLearningResponse, type StrategyPromotionGate, type StrategySpec } from '@/lib/api'

type LearningRow = StrategyLearningResponse['specs'][number]
type FormalPolicyRecommendation = StrategyAdaptivePolicyState['lifecycle_recommendations'][string]
const EMPTY_STRATEGY_WEIGHTS: Record<string, number> = {}
const NAV_STALE_MS = 5 * 60_000

function pct(value: number | null | undefined, digits = 1): string {
  if (value == null || !Number.isFinite(Number(value))) return '—'
  return `${(Number(value) * 100).toFixed(digits)}%`
}

function rewardMetric(value: number | null | undefined, unit: 'return_fraction' | 'r_multiple', digits = 2): string {
  if (value == null || !Number.isFinite(Number(value))) return '—'
  const numeric = Number(value)
  const sign = numeric > 0 ? '+' : ''
  return unit === 'r_multiple' ? `${sign}${numeric.toFixed(3)}R` : `${sign}${(numeric * 100).toFixed(digits)}%`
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

/** 狀態一律「形狀＋顏色＋中文」：ok 實心圓、warn 三角、fail 菱形、na 空心圓。 */
const ROW_STATE: Record<StrategyHealthBucket, { tone: StatusTone; label: string; hint: string }> = {
  execution_eligible: { tone: 'ok', label: '正式・全額', hint: '成熟度關卡通過，正式 policy 權重 > 0，會影響待買。' },
  performance_cooldown: { tone: 'warn', label: '正式・降溫', hint: '策略自己的主要週期分數連續兩期為負，權重降到有上限的保留份額。' },
  formal_policy_pending: { tone: 'warn', label: '正式・權重 0', hint: '成熟度關卡通過，但目前生效的正式 policy 沒有給正權重；不是績效降溫。' },
  accumulating: { tone: 'na', label: '證據累積中', hint: '持續選股與評估，等待 T+5、樣本數或成熟交易日。' },
  evidence_repair: { tone: 'fail', label: '需修復', hint: '報酬帳本、決策紀錄或 PIT 資料要先修好才能評估。' },
  read_unavailable: { tone: 'na', label: '資料未讀到', hint: '策略數據 API 沒有回應這個策略；不代表資料遺失。' },
  promotion_pending: { tone: 'na', label: '候選・NAV 審查', hint: '升級由原始配對 NAV 比較決定。' },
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

const NAV_DECISION: Record<string, [StatusTone, string]> = {
  PASS: ['ok', '通過'],
  HOLD: ['warn', '維持觀察'],
  PENDING: ['na', '等待檢查點'],
  FAIL: ['fail', '未通過'],
}

type NavEntry = NavEvidence['entries'][number]

/** 一個策略可能有多組原始比較：顯示最需要注意的一組（未通過 > 維持觀察 > 等待 > 通過）＋組數。 */
function navSummary(data: NavEvidence | undefined): { tone: StatusTone; label: string; count: number; detail: string } | null {
  if (!data) return null
  if (data.status === 'display_unavailable') return { tone: 'na', label: '顯示資料待產生', count: 0, detail: 'NAV 顯示資料尚未產生，不代表未通過。' }
  if (!data.entries.length) return { tone: 'na', label: '無原始比較', count: 0, detail: '此策略版本沒有凍結的 NAV 比較。' }
  const rank = (entry: NavEntry) => !entry.nav ? 0 : entry.nav.decision === 'FAIL' ? 1 : entry.nav.decision === 'HOLD' ? 2 : entry.nav.decision === 'PENDING' ? 3 : 4
  const worst = [...data.entries].sort((left, right) => rank(left) - rank(right))[0]
  const [tone, label]: [StatusTone, string] = worst.nav ? NAV_DECISION[worst.nav.decision] ?? ['na', worst.nav.decision] : ['fail', '無法驗證']
  const detail = data.entries.map((entry) => {
    const name = entry.policy_definition.candidate.name ?? entry.policy_definition.candidate.id
    const incumbent = entry.policy_definition.incumbent.name ?? entry.policy_definition.incumbent.id
    const decision = entry.nav ? (NAV_DECISION[entry.nav.decision]?.[1] ?? entry.nav.decision) : '無法驗證'
    return `${name} → 替換 ${incumbent}：${decision}（${entry.nav?.evaluable_date_count ?? '—'} / ${entry.nav?.minimum_evaluable_dates ?? '—'} 日）`
  }).join('\n')
  return { tone, label, count: data.entries.length, detail }
}

type GateDot = { label: string; tone: StatusTone; detail: string }

/** 7 個關卡點；門檻只取 API，API 沒給門檻的指標標「不適用（診斷，無門檻）」，不自訂門檻。 */
function gateDots(row: LearningRow, gate: StrategyPromotionGate | undefined, nav: NavEvidence | undefined): GateDot[] {
  const t = gate?.thresholds
  const learning = row.learning
  const lane = strategyLifecycleLane(row)
  const minDot = (label: string, actual: number, threshold: number | undefined): GateDot => threshold == null
    ? { label, tone: 'na', detail: `${label}：${actual}（門檻未取得）` }
    : { label, tone: actual >= threshold ? 'ok' : 'warn', detail: `${label}：${actual} / 門檻 ≥ ${threshold}${actual >= threshold ? '' : '（未成熟）'}` }
  const diagnosticDot = (label: string, value: string, threshold: number | null | undefined, actual: number | null, higherIsBetter = true): GateDot => {
    if (threshold == null) return { label, tone: 'na', detail: `${label}：${value}（診斷指標，沒有門檻）` }
    if (actual == null) return { label, tone: 'warn', detail: `${label}：尚無數值` }
    const pass = higherIsBetter ? actual > threshold : actual >= threshold
    return { label, tone: pass ? 'ok' : 'fail', detail: `${label}：${value} / 門檻 ${higherIsBetter ? '>' : '≥'} ${threshold}` }
  }
  const hitThreshold = lane === 'active' ? t?.active_retention_min_hit_rate : t?.min_hit_rate
  const candidateEntries = (nav?.entries ?? []).filter((entry) => entry.strategy_roles.includes('candidate') && entry.nav)
  const holm: GateDot = lane === 'active'
    ? { label: 'Holm p', tone: 'na', detail: 'Holm p：正式策略不做升級檢定（不適用）' }
    : !nav
      ? { label: 'Holm p', tone: 'na', detail: 'Holm p：點選此列讀取原始 NAV 比較' }
      : !candidateEntries.length
        ? { label: 'Holm p', tone: 'na', detail: 'Holm p：沒有以此策略為候選方的 NAV 比較' }
        : (() => {
          const best = candidateEntries.map((entry) => entry.nav!).sort((left, right) => (left.holm_adjusted_p ?? 2) - (right.holm_adjusted_p ?? 2))[0]
          if (best.holm_adjusted_p == null || best.review_alpha == null) return { label: 'Holm p', tone: 'warn' as const, detail: 'Holm p：尚未到檢查點' }
          const pass = best.holm_adjusted_p <= best.review_alpha
          return { label: 'Holm p', tone: pass ? 'ok' as const : best.decision === 'FAIL' ? 'fail' as const : 'warn' as const, detail: `Holm p：${best.holm_adjusted_p.toPrecision(3)} / 門檻 ≤ ${best.review_alpha}` }
        })()
  return [
    minDot('樣本', learning.rolling_samples, t?.min_reward_samples),
    minDot('成熟', learning.rolling_reward_dates, t?.min_mature_dates),
    diagnosticDot('勝率', pct(learning.rolling_hit_rate), hitThreshold, learning.rolling_hit_rate),
    diagnosticDot('Alpha LCB', rewardMetric(learning.rolling_date_return_lcb90, learning.reward_unit), t?.min_date_return_lcb90_exclusive, learning.rolling_date_return_lcb90),
    diagnosticDot('MDD', rewardMetric(learning.rolling_max_drawdown_pct, learning.reward_unit), t?.min_max_drawdown, learning.rolling_max_drawdown_pct, false),
    holm,
    { label: '相關性', tone: 'na', detail: '相關性：目前替換由原始配對 NAV 決定，API 沒有提供與現任策略的報酬相關性' },
  ]
}

const DOT_CLASS: Record<StatusTone, string> = {
  ok: 'bg-ok border-ok',
  warn: 'bg-warn border-warn',
  fail: 'bg-fail border-fail',
  na: 'bg-transparent border-slate-500',
}

function GateDots({ dots }: { dots: GateDot[] }) {
  return (
    <span className="inline-flex items-center gap-[3px]" aria-label={dots.map((dot) => dot.detail).join('；')}>
      {dots.map((dot) => <i key={dot.label} title={dot.detail} className={`inline-block h-2.5 w-2.5 cursor-help rounded-[2px] border ${DOT_CLASS[dot.tone]}`} />)}
    </span>
  )
}

function Bar({ value, max, tone = 'ok', mark }: { value: number | null; max: number; tone?: StatusTone; mark?: number | null }) {
  const width = value == null || max <= 0 ? 0 : Math.max(0, Math.min(100, (value / max) * 100))
  const fill = tone === 'ok' ? 'bg-ok' : tone === 'warn' ? 'bg-warn' : tone === 'fail' ? 'bg-fail' : 'bg-slate-500'
  return (
    <span className="relative inline-block h-1.5 w-10 shrink-0 overflow-hidden rounded-full bg-slate-800 align-middle">
      <span className={`absolute inset-y-0 left-0 rounded-full ${fill}`} style={{ width: `${width}%` }} />
      {mark != null && max > 0 ? <span className="absolute inset-y-[-2px] w-px bg-slate-200" style={{ left: `${Math.min(100, (mark / max) * 100)}%` }} /> : null}
    </span>
  )
}

/** 實際值 vs 門檻的橫條；lowerIsBetter 用於 p 值。 */
function GateBar({ label, actual, threshold, display, lowerIsBetter = false, pending = false }: {
  label: string; actual: number | null; threshold: number | null; display: string; lowerIsBetter?: boolean; pending?: boolean
}) {
  const pass = actual == null || threshold == null ? null : lowerIsBetter ? actual <= threshold : actual >= threshold
  const tone: StatusTone = pass == null ? 'na' : pass ? 'ok' : pending ? 'warn' : 'fail'
  const rawScale = threshold == null ? Math.max(actual ?? 0, 1) : lowerIsBetter ? Math.max(threshold * 4, actual ?? 0) : Math.max(threshold * 2, actual ?? 0)
  const scale = rawScale > 0 ? rawScale : 1
  const shown = lowerIsBetter && actual != null ? scale - actual : actual
  return (
    <div className="grid grid-cols-[7.5rem_minmax(0,1fr)_4.5rem] items-center gap-2 py-0.5 text-xs">
      <span className="text-muted-foreground">{label} <span className="text-slate-500">{threshold == null ? '' : `${lowerIsBetter ? '≤' : '≥'}${threshold}`}</span></span>
      <span className="relative h-1.5 overflow-hidden rounded-full bg-slate-800">
        <span className={`absolute inset-y-0 left-0 rounded-full ${tone === 'ok' ? 'bg-ok' : tone === 'warn' ? 'bg-warn' : tone === 'fail' ? 'bg-fail' : 'bg-slate-600'}`} style={{ width: `${shown == null ? 0 : Math.max(0, Math.min(100, (shown / scale) * 100))}%` }} />
        {threshold != null ? <span className="absolute inset-y-0 w-px bg-slate-200" style={{ left: `${Math.min(100, ((lowerIsBetter ? scale - threshold : threshold) / scale) * 100)}%` }} /> : null}
      </span>
      <span className={`text-right font-mono ${tone === 'fail' ? 'text-fail' : tone === 'warn' ? 'text-warn' : 'text-slate-200'}`}>{display}</span>
    </div>
  )
}

/**
 * 每日投組 Alpha（扣成本、相對基準）累積曲線；只畫 API 回傳的日序列，不補點。
 * return_fraction：複利（與 rolling MDD 同一條曲線）；r_multiple（S12）：R 倍數不能當報酬率複利，改逐日加總、標 R。
 */
function StrategyTrendChart({ series, windowSessions, evidenceAvailable, unit }: { series: LearningRow['learning']['rolling_daily_series']; windowSessions: number | null; evidenceAvailable: boolean; unit: 'return_fraction' | 'r_multiple' }) {
  if (!evidenceAvailable) return <p className="text-xs text-muted-foreground">策略數據未讀到，無法畫趨勢。</p>
  if (series == null) return <p className="text-xs text-warn"><StatusIcon tone="warn" size={10} /> 需後端提供策略日序列（目前 API 沒有回傳）</p>
  if (!series.length) return <p className="text-xs text-muted-foreground">這段期間沒有成熟報酬日，畫不出曲線。</p>
  const points: Array<{ date: string; equity: number }> = []
  const additive = unit === 'r_multiple'
  const origin = additive ? 0 : 1
  let equity = origin
  for (const point of series) {
    equity = additive ? equity + point.date_return : equity * Math.max(0, 1 + point.date_return)
    points.push({ date: point.date, equity })
  }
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
        <span>近 {windowSessions ?? '—'} 交易日 · {points.length} 個成熟報酬日</span>
        <span>累積 <span className={`font-mono ${signedClass(total)}`}>{rewardMetric(total, unit)}</span></span>
      </figcaption>
      <svg viewBox={`0 0 ${width} ${height}`} className="h-24 w-full" role="img" aria-label={`Alpha 累積曲線，${formatDate(points[0].date)} 至 ${formatDate(last.date)}，累積 ${rewardMetric(total, unit)}`}>
        <line x1={0} x2={width} y1={y(origin)} y2={y(origin)} stroke="#475569" strokeDasharray="3 3" strokeWidth={1} />
        <path d={path} fill="none" stroke={stroke} strokeWidth={1.6} />
        {points.map((point, index) => <circle key={point.date} cx={x(index)} cy={y(point.equity)} r={1.6} fill={stroke}><title>{`${point.date} 累積 ${rewardMetric(point.equity - 1, 'return_fraction')}`}</title></circle>)}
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
const writeAction = (key: string) => STRATEGY_WRITE_ACTIONS.find((item) => item.key === key) ?? null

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

/** 原始 NAV 全部比較（含身分 checksum）放在對話框；右側只放摘要。 */
function NavEvidenceDialog({ row, open, onOpenChange, query }: {
  row: LearningRow | null
  open: boolean
  onOpenChange: (open: boolean) => void
  query: { data?: NavEvidence; isFetching: boolean; error: Error | null; refetch: () => unknown }
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="grid max-h-[min(92dvh,920px)] w-[calc(100vw-1rem)] grid-rows-[auto_minmax(0,1fr)] gap-3 overflow-hidden border-slate-700 bg-slate-950 p-0 text-slate-100 sm:max-w-[96vw] xl:max-w-[1200px]">
        <DialogHeader className="border-b border-slate-800 px-5 pb-4 pt-5">
          <DialogTitle className="pr-8 text-lg">{row?.name ?? '策略'} · 原始替換評估</DialogTitle>
          <DialogDescription className="text-left text-xs leading-5 text-slate-400">逐一列出此策略版本的全部原始 NAV 比較；灰色「等待檢查點」是尚未判定，不等於未通過。</DialogDescription>
        </DialogHeader>
        <div className="min-h-0 overflow-y-auto pb-5">
          <StrategyNavEvidence data={query.data} loading={query.isFetching} error={query.error} onRetry={() => { void query.refetch() }} />
        </div>
      </DialogContent>
    </Dialog>
  )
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

function StrategyTable({ groups, maxWeight, navByKey, selectedKey, onSelect, hitFor, maxHit }: {
  groups: Array<{ key: StrategyLifecycleLane; label: string; rows: TableRow[] }>
  maxWeight: number
  navByKey: Map<string, NavEvidence | undefined>
  selectedKey: string | null
  onSelect: (key: string) => void
  hitFor: (row: LearningRow) => HitCell
  maxHit: number
}) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[840px] border-collapse text-xs">
        <thead>
          <tr className="whitespace-nowrap border-b border-slate-800 text-left text-xs font-medium text-muted-foreground">
            <th className="px-2 py-1.5 font-medium">策略</th>
            <th className="px-2 py-1.5 font-medium">狀態</th>
            <th className="px-2 py-1.5 font-medium">正式權重</th>
            <th className="px-2 py-1.5 font-medium" title="每日流程 API 的命中檔數，以 strategy_id 對齊">今日命中</th>
            <th className="px-2 py-1.5 font-medium">成熟日（門檻）</th>
            <th className="px-2 py-1.5 text-right font-medium">樣本</th>
            <th className="px-2 py-1.5 text-right font-medium">勝率</th>
            <th className="px-2 py-1.5 text-right font-medium">Alpha</th>
            <th className="px-2 py-1.5 text-right font-medium">MDD</th>
            <th className="px-2 py-1.5 font-medium" title="依序：樣本、成熟、勝率、Alpha LCB、MDD、Holm p、相關性；滑過方塊看數值">關卡 7 項</th>
            <th className="px-2 py-1.5 font-medium">NAV 比較</th>
          </tr>
        </thead>
        {groups.map((group) => (
          <tbody key={group.key}>
            <tr><td colSpan={11} className="bg-slate-900/60 px-2 py-1 text-xs font-semibold text-slate-400">{group.label} {group.rows.length}</td></tr>
            {group.rows.map(({ key, row, gate, bucket, weight, ownerDecision }) => {
              const state = ROW_STATE[bucket]
              const learning = row.learning
              const noReward = !learning.evidence_available || learning.reward_state !== 'ready'
              const minMature = gate?.thresholds.min_mature_dates ?? null
              const nav = navSummary(navByKey.get(key))
              const selected = key === selectedKey
              const hit = hitFor(row)
              return (
                <tr
                  key={key}
                  aria-selected={selected}
                  tabIndex={0}
                  onClick={() => onSelect(key)}
                  onKeyDown={(event) => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onSelect(key) } }}
                  className={`cursor-pointer border-b border-slate-800/70 outline-none transition focus-visible:ring-2 focus-visible:ring-cyan-300/70 ${selected ? 'bg-cyan-300/[0.08]' : 'hover:bg-slate-900/70'}`}
                >
                  <td className="max-w-[8.5rem] px-2 py-1.5 min-[1400px]:max-w-[11rem]"><span className="flex min-w-0 items-center gap-1.5"><i className="inline-block h-[9px] w-[9px] shrink-0 rounded-sm" style={{ background: hit.color ?? '#334155' }} /><span className="block truncate font-semibold text-slate-100" title={`${row.name}（${row.id}:${row.version}）`}>{row.name}</span></span></td>
                  <td className="whitespace-nowrap px-2 py-1.5"><StatusText tone={state.tone} title={state.hint} className="text-xs">{state.label}</StatusText></td>
                  <td className="whitespace-nowrap px-2 py-1.5">
                    {weight != null && weight > 0
                      ? <span className="inline-flex items-center gap-1.5"><Bar value={weight} max={maxWeight} /><span className="font-mono text-slate-200">{pct(weight, 0)}</span>{ownerDecision?.contribution_mode === 'diversity_retention' ? <span className="text-xs text-warn" title="降溫後保留的有上限份額">保留</span> : null}</span>
                      : <span className="font-mono text-slate-500">{weight == null ? '—' : '0'}</span>}
                  </td>
                  <td className="whitespace-nowrap px-2 py-1.5" title={hit.title}>
                    {hit.count == null
                      ? <span className="font-mono text-slate-500">—</span>
                      : hit.count > 0
                        ? <span className="inline-flex items-center gap-1.5"><Bar value={hit.count} max={maxHit} /><span className="font-mono text-slate-200">{hit.count}</span>{hit.share != null ? <span className="text-slate-500">{(hit.share * 100).toFixed(0)}%</span> : null}</span>
                        : <span className="font-mono text-slate-500">0</span>}
                  </td>
                  <td className="whitespace-nowrap px-2 py-1.5">
                    <span className="inline-flex items-center gap-1.5" title={minMature == null ? '門檻未取得' : `成熟交易日 ${learning.rolling_reward_dates} / 門檻 ${minMature}`}>
                      <Bar value={learning.rolling_reward_dates} max={Math.max((minMature ?? 10) * 2, learning.rolling_reward_dates)} tone={minMature != null && learning.rolling_reward_dates >= minMature ? 'ok' : 'warn'} mark={minMature} />
                      <span className="font-mono text-slate-200">{learning.evidence_available ? learning.rolling_reward_dates : '—'}</span>
                      <span className="text-xs text-slate-500">/{minMature ?? '—'}</span>
                    </span>
                  </td>
                  <td className="px-2 py-1.5 text-right font-mono text-slate-300">{learning.evidence_available ? learning.rolling_samples : '—'}</td>
                  <td className="px-2 py-1.5 text-right font-mono text-slate-300">{noReward ? '—' : pct(learning.rolling_hit_rate, 0)}</td>
                  <td className={`px-2 py-1.5 text-right font-mono ${noReward ? 'text-slate-500' : signedClass(learning.rolling_avg_return_pct)}`}>{noReward ? '—' : rewardMetric(learning.rolling_avg_return_pct, learning.reward_unit)}</td>
                  <td className={`px-2 py-1.5 text-right font-mono ${noReward ? 'text-slate-500' : signedClass(learning.rolling_max_drawdown_pct)}`}>{noReward ? '—' : rewardMetric(learning.rolling_max_drawdown_pct, learning.reward_unit, 1)}</td>
                  <td className="px-2 py-1.5"><GateDots dots={gateDots(row, gate, navByKey.get(key))} /></td>
                  <td className="whitespace-nowrap px-2 py-1.5">
                    {nav
                      ? <span title={nav.detail} className={`inline-flex cursor-help items-center gap-1 rounded border px-1.5 py-0.5 text-xs ${STATUS_CHIP[nav.tone]}`}><StatusIcon tone={nav.tone} size={9} />{nav.label}{nav.count > 1 ? ` ×${nav.count}` : ''}</span>
                      : <span className="text-slate-500" title="NAV 比較要逐策略讀取；點選此列後顯示">—</span>}
                  </td>
                </tr>
              )
            })}
            {!group.rows.length ? <tr><td colSpan={11} className="px-2 py-2 text-muted-foreground">沒有{group.label}。</td></tr> : null}
          </tbody>
        ))}
      </table>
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
  navQuery,
  formalRecommendation,
  formalReasonLineageAvailable,
  formalQuarantined,
  windowSessions,
  todayHit,
  onOpenNav,
}: {
  item: TableRow | null
  profile: StrategyEvidenceProfile | undefined
  navQuery: { data?: NavEvidence; isFetching: boolean; error: Error | null; requested: boolean; load: () => void }
  formalRecommendation: FormalPolicyRecommendation | undefined
  formalReasonLineageAvailable: boolean
  formalQuarantined: boolean
  windowSessions: number | null
  todayHit: HitCell | null
  onOpenNav: () => void
}) {
  if (!item) return <aside className="rounded-xl border border-slate-800 bg-slate-950/70 p-3"><DataState kind="empty" title="點選左側策略查看細節" /></aside>
  const { row, gate, bucket, weight, ownerDecision } = item
  const learning = row.learning
  const state = ROW_STATE[bucket]
  const lane = strategyLifecycleLane(row)
  const t = gate?.thresholds
  const navEntries = navQuery.data?.entries ?? []
  const candidateNav = navEntries.filter((entry) => entry.strategy_roles.includes('candidate') && entry.nav)
  const firstNav = candidateNav[0]?.nav ?? null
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
      if (learning.reward_state === 'reward_join_missing') return [`報酬帳本對不上：成熟標籤已到 ${learning.mature_label_max_date ?? '未知'}，但 ${learning.latest_reward_date ?? '尚無'} 之後的正式命中沒有串進報酬。先「更新報酬帳本」。`]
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
      const navReasons = candidateNav.map((entry) => `NAV（替換 ${entry.policy_definition.incumbent.name ?? entry.policy_definition.incumbent.id}）：${NAV_DECISION[entry.nav!.decision]?.[1] ?? entry.nav!.decision}，可評估 ${entry.nav!.evaluable_date_count ?? '—'} / ${entry.nav!.minimum_evaluable_dates} 日`)
      if (bucket === 'atomic_not_applicable') return ['此策略負責執行校準或只觀察，不參與選股策略替換。']
      return [...missing, ...navReasons].length ? [...missing, ...navReasons] : [navQuery.isFetching ? '讀取 NAV 比較中…' : '升級由原始配對 NAV 比較決定；目前沒有可顯示的比較。']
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
        {lane === 'candidate' ? <GateBar label="可評估決策" actual={learning.rolling_evaluable_decisions} threshold={t?.min_evaluable_decisions ?? null} display={String(learning.rolling_evaluable_decisions)} pending /> : null}
        <GateBar label="成熟報酬樣本" actual={learning.rolling_samples} threshold={t?.min_reward_samples ?? null} display={String(learning.rolling_samples)} pending />
        <GateBar label="成熟交易日" actual={learning.rolling_reward_dates} threshold={t?.min_mature_dates ?? null} display={String(learning.rolling_reward_dates)} pending />
        {lane === 'candidate' ? <>
          <GateBar label="NAV 可評估日" actual={firstNav?.evaluable_date_count ?? null} threshold={firstNav?.minimum_evaluable_dates ?? null} display={firstNav ? `${firstNav.evaluable_date_count ?? '—'}` : '—'} pending />
          <GateBar label="Holm p" actual={firstNav?.holm_adjusted_p ?? null} threshold={firstNav?.review_alpha ?? null} display={firstNav?.holm_adjusted_p == null ? '—' : firstNav.holm_adjusted_p.toPrecision(3)} lowerIsBetter pending={firstNav?.decision !== 'FAIL'} />
        </> : null}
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

      <SideSection title="NAV 比較">
        {!navQuery.requested && !navQuery.data ? (
          <p className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs text-muted-foreground">
            <span>尚未讀取（每次讀取會查 controller）</span>
            <button type="button" className="whitespace-nowrap rounded border border-slate-700 px-2 py-0.5 text-slate-200 hover:bg-slate-800" onClick={navQuery.load}>讀取</button>
          </p>
        ) : null}
        {navQuery.isFetching && !navQuery.data ? <p className="text-xs text-muted-foreground">讀取原始 NAV 比較中…</p> : null}
        {navQuery.error ? <p className="text-xs text-fail"><StatusIcon tone="fail" size={10} /> NAV 比較讀取失敗；不能當成未通過。</p> : null}
        {navQuery.data?.status === 'display_unavailable' ? <p className="text-xs text-muted-foreground">NAV 顯示資料尚未產生；不代表未通過或 0 日。</p> : null}
        {navQuery.data && navQuery.data.status !== 'display_unavailable' && !navEntries.length ? <p className="text-xs text-muted-foreground">此策略版本沒有凍結的 NAV 比較。</p> : null}
        <ul className="space-y-1">
          {navEntries.map((entry) => {
            const nav = entry.nav
            const [tone, label] = nav ? NAV_DECISION[nav.decision] ?? ['na' as StatusTone, nav.decision] : ['fail' as StatusTone, '無法驗證']
            const role = entry.strategy_roles.includes('candidate') ? `替換 ${entry.policy_definition.incumbent.name ?? entry.policy_definition.incumbent.id}` : `被 ${entry.policy_definition.candidate.name ?? entry.policy_definition.candidate.id} 挑戰`
            return (
              <li key={entry.artifact_checksum} className="text-xs text-slate-300">
                <span className={`mr-1.5 inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-xs ${STATUS_CHIP[tone]}`}><StatusIcon tone={tone} size={9} />{label}</span>
                {role} · 可評估 {nav?.evaluable_date_count ?? '—'} / {nav?.minimum_evaluable_dates ?? '—'} 日 · 平均日 NAV 差 <span className={signedClass(nav?.mean_daily_nav_delta)}>{nav?.mean_daily_nav_delta == null ? '—' : `${(nav.mean_daily_nav_delta * 100).toFixed(3)}%`}</span>
              </li>
            )
          })}
        </ul>
        <Button type="button" size="sm" variant="outline" className="mt-1 h-7 px-2 text-xs" onClick={onOpenNav}>查看原始 NAV 評估（含身分紀錄）</Button>
      </SideSection>

      <SideSection title={whyTitle}>
        <ul className="list-disc space-y-0.5 pl-4 text-[0.8125rem] leading-5 text-slate-200">
          {why.map((line, index) => <li key={index}>{line}</li>)}
        </ul>
        {profile ? <p className="mt-1 text-xs text-muted-foreground" title="依策略特性用 3、5 或 10 日結果窗；全部成熟的指標才會在上限內調整正式權重">多週期證據：主要週期 {profile.primary_horizon_days} 日 · 指標成熟 {profile.metric_completion?.ready ?? 0} / {profile.metric_completion?.total ?? profile.required_metrics.length} · {profile.production_authority === 'formal_owner_input_active' ? '已是正式權重輸入' : profile.production_authority === 'formal_owner_input_ready' ? '就緒，待下一版正式 policy' : '只供比較'}</p> : null}
      </SideSection>

      <SideSection title={learning.reward_unit === 'r_multiple' ? '趨勢：每日 R 倍數累積（加總）' : '趨勢：每日 Alpha 累積（扣成本、相對基準）'}>
        <StrategyTrendChart series={learning.rolling_daily_series} windowSessions={windowSessions} evidenceAvailable={learning.evidence_available} unit={learning.reward_unit} />
      </SideSection>
    </aside>
  )
}


/**
 * 策略資料與動作（原策略實驗室頁的 state、load、衍生值、NAV 查詢、寫入動作）。
 * 頁面 mount 就載入，不等流程 API；讀取失敗只影響策略區塊。
 */
export function useStrategyLab() {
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
  // 使用者點過的列才讀 NAV（經 controller）；進頁自動選第一列不算。
  const [navRequestedKey, setNavRequestedKey] = useState<string | null>(null)
  const pickStrategy = (key: string) => { setSelectedStrategyKey(key); setNavRequestedKey(key) }
  const [navDialogOpen, setNavDialogOpen] = useState(false)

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
      else if (profilesResult.status === 'rejected') setNotice('策略證據設定檔暫時讀不到；多週期證據先不顯示。')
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
  const reload = () => { setRefreshing(true); void load() }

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

  // 只讀被選取的那一個策略的原始 NAV；其他列沿用已讀過的快取，不一次打全部（每次都會經 controller）。
  const navQuery = useQuery({
    queryKey: ['strategy-nav-evidence', selected?.row.id, selected?.row.version, snapshotDate],
    queryFn: () => strategyLabApi.navEvidence(selected!.row.id, selected!.row.version, snapshotDate!),
    enabled: selected != null && snapshotDate != null && navRequestedKey === selected.key,
    retry: false,
    staleTime: NAV_STALE_MS,
  })
  const cachedNav = useQueries({
    queries: orderedRows.map((item) => ({
      queryKey: ['strategy-nav-evidence', item.row.id, item.row.version, snapshotDate],
      queryFn: () => strategyLabApi.navEvidence(item.row.id, item.row.version, snapshotDate!),
      enabled: false,
      staleTime: NAV_STALE_MS,
    })),
  })
  const navByKey = useMemo(() => new Map(orderedRows.map((item, index) => [item.key, cachedNav[index]?.data])), [orderedRows, cachedNav])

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

  const policyTag = formalPolicy
    ? `正式 policy 截止 ${formatDate(formalPolicy.knowledge_cutoff_date, '—')} · ${formalPolicyRefreshRequired ? '待下一輪封存' : '最新'}`
    : '正式 policy 未取得'
  const policyTitle = formalPolicy
    ? [`正式 policy：${formalPolicy.policy_id} v${formalPolicy.version}`, `知識截止日：${formatDate(formalPolicy.knowledge_cutoff_date, '—')}`, `Adaptive base：${formalBasePolicyVersion ?? '—'}（${formatDate(formalBasePolicyAsOfDate, '—')}）`, `目前預覽：${previewPolicyVersion ?? '—'}`, `資料快照日：${formatDate(snapshotDate, '—')}`].join('\n')
    : '正式 production 權限或封存 lineage 未取得；權重一律不顯示。'

  return {
    loading, refreshing, busy, pendingWrite, setPendingWrite, error, notice, result, reload, runAction,
    learning, visibleRows, groups, orderedRows, selected, selectedStrategyKey, pickStrategy,
    navRequestedKey, setNavRequestedKey, navDialogOpen, setNavDialogOpen, navQuery, navByKey, profileById,
    formalPolicy, formalPolicyRefreshRequired, formalPolicyReasonLineageAvailable, formalLifecycleRecommendations,
    formalQuarantinedStrategyIds, formalBasePolicyAsOfDate,
    activeItems, candidateItems, affecting, affectingWeight, positiveWeights, top3Share, candidateMature,
    repairItems, concentratedGateShare, concentratedStrategy, maxWeight, health, policyTag, policyTitle,
  }
}

export type StrategyLab = ReturnType<typeof useStrategyLab>

/** 頁首右側：policy tag、三個寫入動作（點擊只開確認框）、重新讀取。 */
export function StrategyLabActions({ lab }: { lab: StrategyLab }) {
  const { formalPolicy, formalPolicyRefreshRequired, policyTag, policyTitle, busy, refreshing, pendingWrite, setPendingWrite, runAction, reload } = lab
  return (
    <div className="flex flex-wrap items-center gap-1.5">
      <span title={policyTitle} className={`cursor-help rounded border px-1.5 py-0.5 text-xs ${formalPolicy ? (formalPolicyRefreshRequired ? STATUS_CHIP.warn : 'border-slate-700 text-slate-300') : STATUS_CHIP.na}`}>{policyTag}</span>
      {STRATEGY_WRITE_ACTIONS.map((item) => (
        <Button key={item.key} size="sm" variant="outline" className="h-7 px-2 text-xs" disabled={busy != null} onClick={() => setPendingWrite(item)}>{item.label}…</Button>
      ))}
      <Button size="sm" variant="outline" className="h-7 px-2 text-xs" disabled={refreshing} onClick={reload}>
        <RefreshCw className={`mr-1 h-3 w-3 ${refreshing ? 'animate-spin' : ''}`} /> 重新讀取
      </Button>
      <StrategyWriteConfirm
        action={pendingWrite}
        onCancel={() => setPendingWrite(null)}
        onConfirm={(item) => {
          setPendingWrite(null)
          void runAction(item.key, item.run, item.success)
        }}
      />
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
      <Kpi label="候選" title="成熟度達標＝樣本與成熟交易日都到門檻；升級仍由原始配對 NAV 決定"
        sub={<>· 成熟度達標 <b className="sv-num text-[#f5f7fb]">{candidateMature}</b></>}>{candidateItems.length}</Kpi>
      <Kpi tone={repairItems.length ? 'fail' : 'ok'} label="需修復">{repairItems.length}</Kpi>
    </>
  )
}

/** 警示列：決策批次無效／pending、需修復策略＋動作、policy 待封存、集中、錯誤／提示／結果。 */
export function StrategyLabAlerts({ lab }: { lab: StrategyLab }) {
  const { health, repairItems, formalPolicyRefreshRequired, formalBasePolicyAsOfDate, concentratedGateShare, concentratedStrategy, activeItems, orderedRows, error, notice, result, busy, setPendingWrite, reload } = lab
  const alertAction = (key: string) => {
    const item = writeAction(key)
    return item ? <Button size="sm" variant="outline" className="ml-auto h-6 shrink-0 px-2 text-xs" disabled={busy != null} onClick={() => setPendingWrite(item)}>{item.label}…</Button> : null
  }
  const alerts = (
    <>
      {health?.latest_record_status === 'invalid' ? (
        <div className="flex items-center gap-2 rounded-lg border border-fail/35 bg-fail/[0.06] px-3 py-1.5 text-[0.8125rem] text-slate-100" role="alert">
          <StatusIcon tone="fail" size={11} /><span><b>決策證據批次無效</b>：{formatDate(health.latest_record_date, '最新日期')} 決策紀錄與 canonical matrix 對不上（列數 {health.decision_rows}/{health.matrix_rows}、可評估 {health.decision_evaluable_rows}/{health.matrix_evaluable_rows}、不一致 {health.mismatch_rows}）；不歸因為各策略 PIT 缺欄。</span>
          {alertAction('decision log')}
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
              : (item.gate?.missing_evidence ?? []).map(gateReasonLabel).join('、') || '證據資料缺漏'}</span>
          {alertAction(item.row.learning.reward_state === 'unavailable' ? 'decision log' : 'reward ledger')}
        </div>
      ))}
      {formalPolicyRefreshRequired ? (
        <div className="flex items-center gap-2 rounded-lg border border-warn/30 bg-warn/[0.06] px-3 py-1.5 text-[0.8125rem] text-slate-200" role="status">
          <StatusIcon tone="warn" size={11} /><span><b>正式 policy 待下一輪封存</b>：目前仍用 {formatDate(formalBasePolicyAsOfDate, '—')} 的版本；下一次盤後鏈完整成功才會換新，失敗時保留舊版。</span>
        </div>
      ) : null}
      {concentratedGateShare && concentratedStrategy ? (
        <div className="flex items-center gap-2 rounded-lg border border-warn/30 bg-warn/[0.06] px-3 py-1.5 text-[0.8125rem] text-slate-200" role="status">
          <StatusIcon tone="warn" size={11} /><span><b>待買資格過度集中</b>：{activeItems.length} 個正式策略只有 {orderedRows.find((item) => item.row.id === concentratedStrategy[0])?.row.name ?? concentratedStrategy[0]} 拿到正權重；其餘仍選股與學習，但不能單靠自身訊號進待買。</span>
        </div>
      ) : null}
      {error && <div className="rounded-lg border border-fail/25 bg-fail/[0.04]"><DataState kind="error" title="策略資料讀取或操作失敗" code={error} onRetry={reload} /></div>}
      {notice && <div className="rounded-lg border border-warn/25 bg-warn/[0.04]"><DataState kind="stale" title={notice} /></div>}
      {result && <p className="rounded-lg border border-ok/25 bg-ok/[0.05] px-3 py-1.5 text-xs"><StatusText tone="ok">{result}</StatusText></p>}
    </>
  )
  return <section className="space-y-1 empty:hidden" aria-label="警示">{alerts}</section>
}

function hitCountText(value: number): string {
  return value.toLocaleString('en-US')
}

/** 策略表：表上方命中占比色條（點色塊＝選取該策略列）＋策略表＋右側明細＋NAV 對話框。 */
export function StrategyLabBoard({ lab, hits }: { lab: StrategyLab; hits: StrategyHits }) {
  const { loading, groups, orderedRows, maxWeight, navByKey, selectedStrategyKey, pickStrategy, selected, profileById, navQuery, navRequestedKey, setNavRequestedKey, formalLifecycleRecommendations, formalPolicyReasonLineageAvailable, formalQuarantinedStrategyIds, learning, navDialogOpen, setNavDialogOpen } = lab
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
  return (
    <section className="grid gap-2.5 xl:grid-cols-[minmax(0,1fr)_360px] xl:items-start">
      <div className="min-w-0 rounded-lg border border-[#283140] bg-[#111319]/95">
        <header className="flex flex-wrap items-baseline gap-x-3 border-b border-white/[0.06] px-3 py-2">
          <h2 className="text-[0.875rem] font-semibold text-[#f5f7fb]">策略</h2>
          <span className="text-xs text-[#8f9bb0]">正式在上、候選在下；色條＝今日命中占比，點色塊或列看右側</span>
        </header>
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
          ? <StrategyTable groups={groups} maxWeight={maxWeight} navByKey={navByKey} selectedKey={selectedStrategyKey} onSelect={pickStrategy} hitFor={hitFor} maxHit={maxHit} />
          : <DataState kind="empty" title="目前沒有可顯示的策略" />}
        {outside.length > 0 && (
          <p className="border-t border-white/[0.06] px-3 py-1.5 text-xs leading-5 text-[#9aa4b7]">
            今日有命中但不在策略表（{outside.length}）：{outside.map((hit) => `${hit.name}${hit.observed ? '（觀察）' : ''} ${hitCountText(hit.count)} 檔`).join('、')}
          </p>
        )}
        <footer className="flex flex-wrap items-center gap-x-3 gap-y-1 border-t border-white/[0.06] px-3 py-1.5 text-xs text-[#7f8da3]">
          <StatusText tone="ok">正式・全額</StatusText><StatusText tone="warn">正式・降溫／權重 0</StatusText><StatusText tone="na">候選／累積中</StatusText><StatusText tone="fail">需修復</StatusText>
          <span className="inline-flex items-center gap-1"><i className={`inline-block h-2.5 w-2.5 rounded-[2px] border ${DOT_CLASS.ok}`} />關卡過</span>
          <span className="inline-flex items-center gap-1"><i className={`inline-block h-2.5 w-2.5 rounded-[2px] border ${DOT_CLASS.warn}`} />未成熟</span>
          <span className="inline-flex items-center gap-1"><i className={`inline-block h-2.5 w-2.5 rounded-[2px] border ${DOT_CLASS.fail}`} />不過</span>
          <span className="inline-flex items-center gap-1"><i className={`inline-block h-2.5 w-2.5 rounded-[2px] border ${DOT_CLASS.na}`} />不適用／無門檻</span>
          <span>勝率／Alpha／MDD 一律用同一個滾動視窗：近 {learning?.rolling_window?.sessions ?? '—'} 交易日（扣成本、相對基準）</span>
          {canonical ? (
            <span>今日命中＝L0 通過 {canonical.l0Passed == null ? '—' : hitCountText(canonical.l0Passed)} 檔中，各正式／觀察策略命中的檔數；一檔可被多個策略命中，占比以命中總數 {hitCountText(canonical.totalHits)} 計。{canonical.truncated ? `只回傳命中數前 ${canonical.listedCount} 個（共 ${canonical.totalCount ?? '—'} 個）；其餘顯示 —。` : ''}</span>
          ) : null}
        </footer>
      </div>
      <StrategyDetailPanel
        item={selected}
        profile={selected ? profileById.get(selected.key) : undefined}
        navQuery={{ data: navQuery.data, isFetching: navQuery.isFetching, error: navQuery.error, requested: selected != null && navRequestedKey === selected.key, load: () => { if (selected) setNavRequestedKey(selected.key) } }}
        formalRecommendation={selected ? formalLifecycleRecommendations[selected.row.id] : undefined}
        formalReasonLineageAvailable={formalPolicyReasonLineageAvailable}
        formalQuarantined={selected ? formalQuarantinedStrategyIds.includes(selected.row.id) : false}
        windowSessions={learning?.rolling_window?.sessions ?? null}
        todayHit={selected ? hitFor(selected.row) : null}
        onOpenNav={() => { if (selected) setNavRequestedKey(selected.key); setNavDialogOpen(true) }}
      />
      <NavEvidenceDialog
        row={selected?.row ?? null}
        open={navDialogOpen && selected != null}
        onOpenChange={setNavDialogOpen}
        query={{ data: navQuery.data, isFetching: navQuery.isFetching, error: navQuery.error, refetch: navQuery.refetch }}
      />
    </section>
  )
}
