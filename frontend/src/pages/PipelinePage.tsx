/**
 * PipelinePage — 每日流程（流程追蹤）
 *
 * Wei 核准的 v3 版面（audits/uiux-3pages-20261130/mock/src/pipeline.html）：
 * KPI 列 → 全寬「母體怎麼收斂」彩色階梯帶＋每層淘汰原因 → 明日要買表＋今天用到的策略｜右側點列明細。
 * 層別與數字全部來自 API；API 沒有的欄位顯示「—」，不補值。
 */
import { useQuery } from '@tanstack/react-query'
import { useMemo, useState, type KeyboardEvent, type ReactNode } from 'react'
import { Filter } from 'lucide-react'
import { Link } from 'wouter'
import { dashboardV4Api, recommendationsApi, paperApi, type DailyPipelineView } from '@/lib/api'
import { queryTtl } from '@/lib/queryPolicy'
import AppShell from '@/components/AppShell'
import ConvergenceRibbon from '@/components/pipeline/ConvergenceRibbon'
import { DataState } from '@/components/ui/data-state'
import { StatusIcon } from '@/components/ui/status'
import { formatDate, formatDateShort, formatNumber, formatTime } from '@/lib/format'
import { humanizeId, looksInternal, strategyDisplayLabel } from '@/lib/humanLabels'
import { priceToneClass, type StatusTone } from '@/lib/colorTokens'
import { useAuth } from '@/_core/hooks/useAuth'
import {
  buildConvergenceSegments,
  downstreamSteps,
  funnelSteps,
  l4AllocationBreakdown,
  type ConvergenceSegment,
  type FunnelLayerInput,
} from '@/lib/pipelineConvergence'
import type { PipelineDecisionMaturityPacket } from '@/lib/pipelineMaturityContract'

type L4Distribution = NonNullable<PipelineDecisionMaturityPacket['l4_distribution']>
type L4Plan = NonNullable<L4Distribution['plan']>
type L4Target = L4Plan['targets'][string]

// ─── 中文標籤 ───────────────────────────────────────────────────────────────
const RISK_REASON_LABELS: Record<string, string> = {
  TRADING_ATTENTION_RISK_EVIDENCE: '注意股風險',
}

const RISK_STAGE: Record<string, { label: string; tone: StatusTone }> = {
  hard_safety: { label: '硬性安全', tone: 'fail' },
  soft_risk_overlay: { label: '軟性風控', tone: 'warn' },
}

function riskReasonLabel(raw: unknown): string {
  return humanizeId(raw, RISK_REASON_LABELS, '風控檢查')
}

const EXECUTION_STATUS: Record<string, { label: string; tone: StatusTone }> = {
  pending: { label: '待開盤', tone: 'na' },
  filled: { label: '已成交', tone: 'ok' },
  skipped: { label: '略過', tone: 'warn' },
  cancelled: { label: '取消', tone: 'warn' },
  expired: { label: '過期', tone: 'warn' },
  rejected: { label: '被拒', tone: 'fail' },
}

const VERDICT: Record<string, { label: string; tone: StatusTone }> = {
  APPROVE: { label: '通過', tone: 'ok' },
  DOWNGRADE: { label: '降級通過', tone: 'warn' },
  REJECT: { label: '否決', tone: 'fail' },
}

// ml-controller l4_opb_selection（opb.status / arm_id）。
const OPB_STATUS_LABELS: Record<string, string> = {
  fixed_policy: '固定配置（未啟用學習）',
  arm_inert: '曝險為 0，不切換',
  cold_start_base: '樣本不足，用基準',
  no_positive_paired_edge: '無正向優勢，用基準',
  tied_paired_edge: '優勢持平，用基準',
  learned_policy: '學習選出',
  forced_counterfactual: '反事實比對（強制）',
}
const OPB_ARM_LABELS: Record<string, string> = {
  base: '基準配置',
  diversified_alpha: '分散（重 alpha）',
  diversified_all_eligible: '分散（全部合格標的）',
  liquidity_diversified: '分散（重流動性）',
  conservative_diversified: '保守分散',
  high_score_conservative: '高分保守',
}

const FUNNEL_STATUS: Record<string, string> = { success: '成功', error: '失敗或重跑中', running: '執行中', failed: '失敗' }

// ─── 數值工具 ───────────────────────────────────────────────────────────────
function finite(value: unknown): number | null {
  const n = typeof value === 'string' && value.trim() !== '' ? Number(value) : value
  return typeof n === 'number' && Number.isFinite(n) ? n : null
}

function countText(value: unknown): string {
  const n = finite(value)
  return n == null ? '—' : formatNumber(n, 0)
}

function pctText(value: unknown, digits = 1): string {
  const n = finite(value)
  return n == null ? '—' : `${(n * 100).toFixed(digits)}%`
}

function signedPctText(value: unknown, digits = 1): string {
  const n = finite(value)
  return n == null ? '—' : `${n > 0 ? '+' : ''}${(n * 100).toFixed(digits)}%`
}

function priceText(value: unknown): string {
  const n = finite(value)
  return n == null || n <= 0 ? '—' : formatNumber(n, n >= 100 ? 1 : 2)
}

const WEEKDAY = ['日', '一', '二', '三', '四', '五', '六']
function dateWithWeekday(date: string | null | undefined): string {
  if (!date || !/^\d{4}-\d{2}-\d{2}/.test(date)) return '—'
  // 台北正午＝UTC 同日 04:00，getUTCDay 即台北星期。
  const day = new Date(`${date.slice(0, 10)}T12:00:00+08:00`).getUTCDay()
  return Number.isFinite(day) ? `${formatDateShort(date)}（${WEEKDAY[day]}）` : formatDateShort(date)
}

/** L3 分數＝R33 core family score（ml_vote_summary.coreFamilyEvidence.family_score，0–1）；沒有就是未知。 */
function l3FamilyScore(item: any): number | null {
  let summary = item?.ml_vote_summary
  if (typeof summary === 'string') {
    try { summary = JSON.parse(summary) } catch { summary = null }
  }
  return finite(summary?.coreFamilyEvidence?.family_score ?? summary?.coreFamilyVote?.family_score)
}

// ─── 版面元件 ───────────────────────────────────────────────────────────────
function Panel({ title, sub, right, children, className = '' }: { title: string; sub?: ReactNode; right?: ReactNode; children: ReactNode; className?: string }) {
  return (
    <section className={`min-w-0 rounded-lg border border-[#283140] bg-[#111319]/95 ${className}`}>
      <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 border-b border-white/[0.06] px-3 py-2">
        <h2 className="text-[0.875rem] font-semibold text-[#f5f7fb]">{title}</h2>
        {sub && <span className="min-w-0 text-xs text-[#8f9bb0]">{sub}</span>}
        {right && <span className="ml-auto">{right}</span>}
      </div>
      {children}
    </section>
  )
}

function PipelinePanelLoading({ title }: { title: string }) {
  return <Panel title={title}><DataState kind="loading" title={`${title}載入中`} /></Panel>
}

function PipelinePanelError({ title, message, onRetry }: { title: string; message: string; onRetry: () => void }) {
  return (
    <Panel title={title} sub="其他區塊仍可獨立顯示">
      <DataState kind="error" title="資料暫時讀不到" hint="可重試" code={message} onRetry={onRetry} />
    </Panel>
  )
}

function Kpi({ tone, label, children, sub }: { tone?: StatusTone; label: string; children: ReactNode; sub?: ReactNode }) {
  return (
    <div className="flex min-w-0 items-center gap-1.5 rounded-md border border-white/[0.08] bg-white/[0.03] px-2.5 py-1.5 text-xs text-[#9aa4b7]">
      {tone && <StatusIcon tone={tone} size={10} />}
      <span>{label}</span>
      <b className="sv-num text-[0.875rem] font-semibold text-[#f5f7fb]">{children}</b>
      {sub && <span className="text-xs text-[#7f8da3]">{sub}</span>}
    </div>
  )
}

// ─── 收斂帶下方：每段少了幾檔＋前 3 原因 ───────────────────────────────────
// 用後端語意命名：L1「僅觀察」、L3 evidence_only、訊號層 HOLD 都不是淘汰；只有 L0 過濾是硬性刷掉。
const DROP_VERB: Record<string, string> = {
  'l0-pass': '刷掉',
  l1: '未入選 ML（仍觀察）',
  l2: '未入列',
  'l3-evaluated': '未評估',
  'l3-pass': '證據未合格（不淘汰）',
  signal: '非 BUY（HOLD 不是淘汰）',
  l4: '未配置',
  pending: '未進待買',
}

function DropColumns({ segments }: { segments: ConvergenceSegment[] }) {
  return (
    <div className="grid px-3 pb-2" style={{ gridTemplateColumns: `repeat(${segments.length}, minmax(0, 1fr))` }}>
      {segments.map((s, i) => {
        const top = s.reasons?.slice(0, 3) ?? []
        const max = top[0]?.count ?? 0
        return (
          <div key={s.key} className={`min-h-[58px] min-w-0 px-2 pt-1.5 text-xs leading-[1.55] text-[#7f8da3] ${i ? 'border-l border-white/[0.08]' : ''}`}>
            {!i ? <span className="text-[#9aa4b7]">起點</span> : <>
              {s.gap && s.gapNote && <div className="flex items-start gap-1 text-xs text-warn"><StatusIcon tone="warn" size={9} /><span>{s.gapNote}</span></div>}
              <div className="text-[#9aa4b7]">{DROP_VERB[s.key] ?? '減少'} <b className={`sv-num text-[0.8125rem] font-semibold ${s.key === 'l0-pass' ? 'text-fail' : 'text-slate-100'}`}>{countText(s.drop)}</b></div>
              {s.reasons == null
                ? <div className="text-[#7f8da3]">原因分布：未知（後端未提供完整分布）</div>
                : top.map((r) => (
                  <div key={r.code} className="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-x-1">
                    <span className="min-w-0 break-words">{r.label}</span>
                    <span className="sv-num text-right text-[#9aa4b7]">{formatNumber(r.count, 0)}</span>
                    <span className="col-span-2 block h-[3px] rounded-sm bg-[#3a2234]">
                      <span className="block h-[3px] rounded-sm bg-fail/70" style={{ width: `${max ? (r.count / max) * 100 : 0}%` }} />
                    </span>
                  </div>
                ))}
              {s.reasons != null && s.reasons.length > 3 && <div className="text-xs">另 {s.reasons.length - 3} 類 {formatNumber(s.reasons.slice(3).reduce((sum, r) => sum + r.count, 0), 0)} 檔</div>}
            </>}
          </div>
        )
      })}
    </div>
  )
}

// ─── 明日要買 ───────────────────────────────────────────────────────────────
type BuyRow = {
  symbol: string
  name: string | null
  target: L4Target | null
  inL4Pool: boolean
  item: any | null
  risk: any[]
}

function rowStatus(row: BuyRow): { label: string; tone: StatusTone } {
  if (row.item) {
    const status = String(row.item.execution_status ?? 'pending').toLowerCase()
    const verdict = String(row.item.debate_verdict ?? '').toUpperCase()
    if (status === 'pending' && verdict === 'REJECT') return { label: '辯論否決', tone: 'fail' }
    return EXECUTION_STATUS[status] ?? { label: '狀態未知', tone: 'na' }
  }
  if (row.target?.locked) return { label: '持倉鎖定', tone: 'na' }
  if ((row.target?.current_weight ?? 0) > 0) return { label: '已持有（調整）', tone: 'na' }
  return { label: '未列入待買', tone: 'warn' }
}

function riskTone(entries: any[], loaded: boolean): StatusTone {
  if (!loaded) return 'na'
  if (entries.some((e) => RISK_STAGE[String(e.stage ?? '')]?.tone === 'fail')) return 'fail'
  if (entries.length) return 'warn'
  return 'ok'
}

function verdictOf(item: any | null): { label: string; tone: StatusTone } {
  if (!item) return { label: '—', tone: 'na' }
  return VERDICT[String(item.debate_verdict ?? '').toUpperCase()] ?? { label: '待裁決', tone: 'na' }
}

function debateRounds(item: any | null): boolean[] {
  const turns = Array.isArray(item?.debate_turns) ? item.debate_turns : []
  return [1, 2].map((round) => turns.some((turn: any) => Number(turn?.round) === round && typeof turn?.summary === 'string' && turn.summary.trim()))
}

function PriceLadder({ item }: { item: any | null }) {
  const stop = finite(item?.ml_stop_loss)
  const limit = finite(item?.ml_entry_price)
  const target = finite(item?.ml_target1)
  const now = finite(item?.market_price?.price)
  const points = [stop, limit, target, now].filter((v): v is number => v != null && v > 0)
  if (stop == null || target == null || points.length < 2) return <span className="text-[#5b6272]">—</span>
  const lo = Math.min(...points) * 0.98
  const hi = Math.max(...points) * 1.02
  const at = (v: number) => `${((v - lo) / (hi - lo)) * 100}%`
  return (
    <span className="relative inline-block h-3.5 w-[120px] align-middle" title={`停損 ${priceText(stop)}・限價 ${priceText(limit)}・目標 ${priceText(target)}${now != null ? `・現價 ${priceText(now)}` : ''}`}>
      <span className="absolute inset-x-0 top-[6px] h-[2px] bg-white/10" />
      <span className="absolute top-[2px] h-[10px] w-[2px] bg-fail" style={{ left: at(stop) }} />
      {limit != null && <span className="absolute top-[2px] h-[10px] w-[2px] bg-slate-400" style={{ left: at(limit) }} />}
      <span className="absolute top-[2px] h-[10px] w-[2px] bg-up" style={{ left: at(target) }} />
      {now != null && <span className="absolute top-[3px] -ml-1 h-2 w-2 rounded-full bg-[#f5f7fb]" style={{ left: at(now) }} />}
    </span>
  )
}

function TomorrowBuysTable({ rows, selected, onSelect, maxWeight, riskLoaded }: {
  rows: BuyRow[]
  selected: string | null
  onSelect: (symbol: string) => void
  maxWeight: number
  riskLoaded: boolean
}) {
  const keyDown = (symbol: string) => (event: KeyboardEvent<HTMLTableRowElement>) => {
    if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); onSelect(symbol) }
  }
  return (
    <>
      {/* md 以上用表格；窄螢幕改卡片列，不需要橫向捲動。 */}
      <table className="hidden w-full text-[0.8125rem] md:table [&_td]:px-2 [&_td]:py-1.5 [&_th]:px-2 [&_th]:py-1.5 [&_th]:font-normal">
        <thead>
          <tr className="border-b border-white/10 text-left text-xs text-[#7f8da3]">
            <th>標的</th><th className="text-right">L3 分數</th><th>L4 目標權重</th><th>價格梯（停損・限價・目標）</th>
            <th className="text-right">五日 EV</th><th>辯論 2 輪</th><th>風控</th><th>狀態</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const status = rowStatus(row)
            const verdict = verdictOf(row.item)
            const rounds = debateRounds(row.item)
            const l3 = l3FamilyScore(row.item)
            const weight = row.target?.weight ?? 0
            const ev = row.target?.expected_return_gross
            return (
              <tr key={row.symbol} tabIndex={0} aria-selected={row.symbol === selected}
                onClick={() => onSelect(row.symbol)} onKeyDown={keyDown(row.symbol)}
                className={`cursor-pointer border-b border-white/[0.05] outline-none focus-visible:ring-1 focus-visible:ring-primary/50 ${row.symbol === selected ? 'bg-white/[0.06]' : 'hover:bg-white/[0.03]'} ${weight > 0 ? '' : 'text-[#8f9bb0]'}`}>
                <td className="whitespace-nowrap"><b className="sv-num font-semibold text-[#f5f7fb]">{row.symbol}</b> <span className="text-[#9aa4b7]">{row.name ?? ''}</span></td>
                <td className="sv-num whitespace-nowrap text-right">
                  {l3 == null ? '—' : <><span className="mr-1 inline-block h-1 w-10 rounded bg-white/10 align-middle"><span className="block h-1 rounded bg-sky-400/80" style={{ width: `${Math.min(100, l3 * 100)}%` }} /></span>{l3.toFixed(2)}</>}
                </td>
                <td className="sv-num whitespace-nowrap">
                  {weight > 0
                    ? <><span className="mr-1 inline-block h-1.5 w-[70px] rounded bg-white/10 align-middle"><span className="block h-1.5 rounded bg-sky-400/80" style={{ width: `${maxWeight ? (weight / maxWeight) * 100 : 0}%` }} /></span>{pctText(weight)}</>
                    : <span className="text-[#5b6272]">0</span>}
                </td>
                <td><PriceLadder item={row.item} /></td>
                <td className={`sv-num whitespace-nowrap text-right ${ev == null ? '' : priceToneClass(ev)}`}>{signedPctText(ev, 2)}</td>
                <td className="whitespace-nowrap">
                  <span className="mr-1.5 inline-flex gap-[3px] align-middle" title="方塊＝該輪有保存發言">
                    {rounds.map((has, k) => <i key={k} className={`block h-2.5 w-2.5 rounded-sm ${has ? 'bg-slate-300/70' : 'border border-white/15'}`} />)}
                  </span>
                  <StatusIcon tone={verdict.tone} size={10} /> <span className="text-xs">{verdict.label}</span>
                </td>
                <td><StatusIcon tone={riskTone(row.risk, riskLoaded)} size={11} /></td>
                <td className="whitespace-nowrap"><StatusIcon tone={status.tone} size={10} /> {status.label}</td>
              </tr>
            )
          })}
        </tbody>
      </table>
      <ul className="space-y-1.5 px-3 py-2 md:hidden" aria-label="明日要買">
        {rows.map((row) => {
          const status = rowStatus(row)
          return (
            <li key={row.symbol}>
              <button type="button" onClick={() => onSelect(row.symbol)}
                className={`w-full rounded border px-2.5 py-1.5 text-left text-[0.8125rem] ${row.symbol === selected ? 'border-white/25 bg-white/[0.06]' : 'border-white/10'}`}>
                <div className="flex items-baseline justify-between gap-2">
                  <span><b className="sv-num">{row.symbol}</b> <span className="text-[#9aa4b7]">{row.name ?? ''}</span></span>
                  <span className="sv-num">{pctText(row.target?.weight ?? 0)}</span>
                </div>
                <div className="mt-0.5 flex flex-wrap gap-x-3 text-xs text-[#9aa4b7]">
                  <span>L3 {l3FamilyScore(row.item)?.toFixed(2) ?? '—'}</span>
                  <span>五日 EV {signedPctText(row.target?.expected_return_gross, 2)}</span>
                  <span>辯論 {verdictOf(row.item).label}</span>
                  <span><StatusIcon tone={status.tone} size={9} /> {status.label}</span>
                </div>
              </button>
            </li>
          )
        })}
      </ul>
    </>
  )
}

// ─── 右側明細 ───────────────────────────────────────────────────────────────
function DebateTurnsList({ turns, verdict, status }: { turns: any[]; verdict: string; status: string }) {
  const cleanTurns = Array.isArray(turns)
    ? turns.filter((turn) => turn && typeof turn === 'object' && typeof turn.summary === 'string' && turn.summary.trim())
    : []
  const verdictLabel = VERDICT[verdict]?.label ?? '待裁決'
  const judge = cleanTurns.find((turn) => ['judge', 'fulcrum'].includes(String(turn.agent).toLowerCase()))
  if (!cleanTurns.length) {
    return (
      <p className="text-xs leading-5 text-[#9aa4b7]">
        {status === 'completed' ? '這次裁決沒有保存兩輪發言原文，無法還原；裁決結果仍保留。' : '辯論尚未完成，暫無逐輪發言。'}
      </p>
    )
  }
  return (
    <div className="space-y-1.5 text-xs leading-5">
      {[1, 2].map((round) => {
        const roundTurns = cleanTurns.filter((turn) => Number(turn.round) === round && ['bull', 'zealot', 'bear', 'reaper'].includes(String(turn.agent).toLowerCase()))
        return (
          <div key={round}>
            <p className="font-semibold text-[#d7deea]">第 {round} 輪</p>
            {roundTurns.length ? roundTurns.map((turn, index) => (
              <p key={`${round}-${turn.agent}-${index}`} className="whitespace-pre-wrap break-words text-[#9aa4b7]">
                <span className="text-[#d7deea]">{['bull', 'zealot'].includes(String(turn.agent).toLowerCase()) ? '多方' : '空方'}：</span>{turn.summary}
              </p>
            )) : <p className="text-[#7f8da3]">本輪原文未保存。</p>}
          </div>
        )
      })}
      <p className="whitespace-pre-wrap break-words text-[#9aa4b7]"><span className="font-semibold text-[#d7deea]">裁決 · {verdictLabel}：</span>{judge?.summary || '裁決理由原文未保存。'}</p>
    </div>
  )
}

/** 各層經過點：只畫這檔真的有資料的層；沒資料＝空心圓「未知」，不當成被擋。 */
function passTrail(row: BuyRow, riskLoaded: boolean): Array<{ label: string; tone: StatusTone; note: string }> {
  const signal = String(row.item?.signal ?? '').toUpperCase()
  const weight = row.target?.weight
  const verdict = verdictOf(row.item)
  const status = String(row.item?.execution_status ?? '').toLowerCase()
  const risk = riskTone(row.risk, riskLoaded)
  return [
    { label: 'L0–L3', tone: row.inL4Pool ? 'ok' : 'na', note: row.inL4Pool ? '在 L4 完整候選池內（已通過 L0–L3）' : '未知（無資料）' },
    { label: '訊號', tone: !row.item ? 'na' : ['BUY', 'STRONG_BUY'].includes(signal) ? 'ok' : signal ? 'warn' : 'na', note: row.item ? (signal || '未知（無資料）') : '未知（無資料）' },
    { label: 'L4', tone: weight == null ? 'na' : weight > 0 ? 'ok' : 'fail', note: weight == null ? '未知（無資料）' : weight > 0 ? `目標 ${pctText(weight)}` : '權重 0' },
    { label: '辯論', tone: verdict.tone, note: verdict.label === '—' ? '未進待買批次' : verdict.label },
    { label: '風控', tone: risk, note: !riskLoaded ? '未知（風控紀錄讀不到）' : row.risk.length ? `${row.risk.length} 筆紀錄` : '無紀錄' },
    { label: '執行', tone: EXECUTION_STATUS[status]?.tone ?? 'na', note: EXECUTION_STATUS[status]?.label ?? '未進待買批次' },
  ]
}

function BuyDetail({ row, riskLoaded }: { row: BuyRow | null; riskLoaded: boolean }) {
  if (!row) return <DataState kind="empty" title="點左側列看明細" />
  const item = row.item
  const l3 = l3FamilyScore(item)
  const values: Array<[string, string, string]> = [
    ['停損', priceText(item?.ml_stop_loss), 'text-fail'],
    ['限價', priceText(item?.ml_entry_price), 'text-[#f5f7fb]'],
    ['目標', priceText(item?.ml_target1), 'text-up'],
    ['五日 EV', signedPctText(row.target?.expected_return_gross, 2), row.target?.expected_return_gross == null ? 'text-[#f5f7fb]' : priceToneClass(row.target.expected_return_gross)],
  ]
  return (
    <div className="space-y-2.5 px-3 py-2.5 text-[0.8125rem]">
      <p className="text-[0.875rem] font-semibold text-[#f5f7fb]">
        <span className="sv-num">{row.symbol}</span> {row.name ?? ''}
        <span className="ml-2 text-xs font-normal text-[#9aa4b7]">L3 {l3 == null ? '—' : l3.toFixed(2)} · 權重 {pctText(row.target?.weight ?? null)}</span>
      </p>
      <div className="grid grid-cols-4 gap-1.5">
        {values.map(([label, value, cls]) => (
          <div key={label} className="rounded border border-white/[0.08] bg-white/[0.03] px-1.5 py-1">
            <p className="text-xs text-[#7f8da3]">{label}</p>
            <p className={`sv-num text-[0.875rem] font-semibold ${cls}`}>{value}</p>
          </div>
        ))}
      </div>
      <div>
        <p className="mb-1 text-xs text-[#7f8da3]">辯論</p>
        {item
          ? <DebateTurnsList turns={item.debate_turns ?? item.debateTurns ?? []} verdict={String(item.debate_verdict ?? 'PENDING').toUpperCase()} status={String(item.debate_status ?? 'pending').toLowerCase()} />
          : <p className="text-[#7f8da3]">未進待買批次，沒有辯論。</p>}
      </div>
      <div>
        <p className="mb-1 text-xs text-[#7f8da3]">風控</p>
        {!riskLoaded ? <p className="text-[#7f8da3]">晨間風控紀錄讀不到（未知）</p>
          : row.risk.length ? (
            <ul className="space-y-0.5">
              {row.risk.map((entry: any, index: number) => {
                const stage = RISK_STAGE[String(entry.stage ?? '')]
                return (
                  <li key={index} className="flex items-center gap-1.5">
                    <StatusIcon tone={stage?.tone ?? 'na'} size={10} />
                    <span className="text-[#d7deea]">{riskReasonLabel(entry.reason_code ?? entry.action)}</span>
                    <span className="text-[#7f8da3]">{stage?.label ?? (looksInternal(entry.stage) ? '檢查' : entry.stage ?? '檢查')}</span>
                  </li>
                )
              })}
            </ul>
          ) : <p className="text-[#9aa4b7]">無</p>}
      </div>
      <div>
        <p className="mb-1 text-xs text-[#7f8da3]">各層經過</p>
        <ul className="grid grid-cols-2 gap-x-3 gap-y-0.5">
          {passTrail(row, riskLoaded).map((step) => (
            <li key={step.label} className="flex min-w-0 items-center gap-1.5">
              <StatusIcon tone={step.tone} size={10} />
              <span className="text-[#d7deea]">{step.label}</span>
              <span className="min-w-0 break-words text-[#7f8da3]">{step.note}</span>
            </li>
          ))}
        </ul>
      </div>
    </div>
  )
}

// ─── 今天選股用到的策略 ─────────────────────────────────────────────────────
const STRATEGY_PALETTE = ['#1d4ed8', '#0e7490', '#3730a3', '#155e75', '#2563eb', '#0891b2', '#4338ca', '#1e40af', '#0f766e', '#334155', '#3f3f46', '#374151', '#4b5563']

function StrategyUsage({ summary, l0Passed }: { summary: any; l0Passed: number | null }) {
  const strategies: any[] = Array.isArray(summary?.strategies) ? summary.strategies : []
  const canonical = summary?.raw_matrix_status === 'canonical_v4'
  const hit = strategies.filter((row) => Number(row?.selected_count ?? 0) > 0)
  const idle = strategies.filter((row) => Number(row?.selected_count ?? 0) === 0 && row?.status !== 'observed')
  const totalHits = hit.reduce((sum, row) => sum + Number(row.selected_count ?? 0), 0)
  const top = Number(hit[0]?.selected_count ?? 0)
  const name = (row: any) => strategyDisplayLabel(row.strategy_id, row.display_name)
  if (!strategies.length) return <DataState kind="empty" title="策略彙總尚未產生" />
  return (
    <div className="pb-2">
      {!canonical && (
        <p className="mx-3 mt-2 flex items-start gap-1.5 text-xs text-[#d7deea]">
          <StatusIcon tone="warn" size={10} />
          <span>今日正式策略矩陣尚未就緒：命中檔數未知（不是 0），下方只列策略名單。</span>
        </p>
      )}
      {canonical && totalHits > 0 && (
        <div className="mx-3 mt-2 flex h-[30px] overflow-hidden rounded" role="img" aria-label="各策略命中占比">
          {hit.map((row, i) => (
            <div key={row.strategy_id} title={`${name(row)}：${row.selected_count} 檔（${((row.selected_count / totalHits) * 100).toFixed(0)}%）`}
              className="flex min-w-0 items-center overflow-hidden whitespace-nowrap border-r border-[#111319] px-1.5 text-xs text-[#e8ecf3]"
              style={{ flex: row.selected_count, background: STRATEGY_PALETTE[i % STRATEGY_PALETTE.length] }}>
              {row.selected_count / totalHits >= 0.08 ? row.selected_count : ''}
            </div>
          ))}
        </div>
      )}
      <table className="mt-1 w-full text-[0.8125rem] [&_td]:px-3 [&_td]:py-1 [&_th]:px-3 [&_th]:py-1 [&_th]:font-normal">
        <thead>
          <tr className="border-b border-white/10 text-left text-xs text-[#7f8da3]">
            <th>策略</th><th className="text-right">命中檔數</th><th>占命中總數</th><th className="text-right">正式權重</th><th>狀態</th>
          </tr>
        </thead>
        <tbody>
          {(canonical ? hit : strategies).map((row, i) => (
            <tr key={row.strategy_id} className="border-b border-white/[0.05]">
              <td className="break-words text-[#d7deea]"><span className="mr-1.5 inline-block h-[9px] w-[9px] rounded-sm align-[-1px]" style={{ background: canonical ? STRATEGY_PALETTE[i % STRATEGY_PALETTE.length] : '#334155' }} />{name(row)}</td>
              <td className="sv-num text-right">{canonical ? countText(row.selected_count) : '—'}</td>
              <td className="sv-num whitespace-nowrap">
                {canonical && totalHits ? <><span className="mr-1 inline-block h-1.5 w-[90px] rounded bg-white/10 align-middle"><span className="block h-1.5 rounded bg-sky-400/70" style={{ width: `${top ? (row.selected_count / top) * 100 : 0}%` }} /></span>{((row.selected_count / totalHits) * 100).toFixed(0)}%</> : '—'}
              </td>
              {/* 正式權重：pipeline API 沒有回傳，不編造。 */}
              <td className="sv-num text-right text-[#5b6272]">—</td>
              <td className="whitespace-nowrap">
                {row.status === 'observed'
                  ? <><StatusIcon tone="na" size={10} /> 觀察（非正式）</>
                  : <><StatusIcon tone="ok" size={10} /> 正式</>}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {canonical && idle.length > 0 && (
        <p className="px-3 pt-1.5 text-xs leading-5 text-[#7f8da3]">今日 0 命中的正式策略（{idle.length}）：{idle.map(name).join('、')}</p>
      )}
      <p className="px-3 pt-1 text-xs text-[#7f8da3]">
        命中數＝L0 通過 {countText(l0Passed ?? summary?.candidate_count)} 檔中，各正式／觀察策略命中的檔數；一檔可被多個策略命中，占比以命中總數 {formatNumber(totalHits, 0)} 計。
        {summary?.strategies_truncated ? ` 只列命中數前 ${strategies.length} 個（共 ${countText(summary?.strategies_total_count)} 個）。` : ''}
      </p>
    </div>
  )
}

// ─── Main Pipeline Page ────────────────────────────────────────────────────
export default function PipelinePage() {
  const { isAuthenticated, login } = useAuth()
  const today = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const [selectedSymbol, setSelectedSymbol] = useState<string | null>(null)

  // 收斂各層、訊號計數、策略彙總（只回彙總，不帶逐檔推薦）。
  const {
    data: recData,
    isLoading: recLoading,
    isError: recIsError,
    error: recError,
    refetch: refetchRecommendations,
  } = useQuery<DailyPipelineView>({
    queryKey: ['recommendations', 'daily', today, 'pipeline-view-v1'],
    queryFn: ({ signal }) => recommendationsApi.daily<DailyPipelineView>(undefined, { view: 'pipeline', signal, timeoutMs: 15_000 }),
    staleTime: queryTtl.dailyDecision,
    refetchInterval: queryTtl.dailyDecision,
    retry: 1,
  })

  // 明日待買批次（含辯論、價格梯）。
  const {
    data: pbData,
    isLoading: pbLoading,
    isError: pbIsError,
    error: pbError,
    refetch: refetchPendingBuys,
  } = useQuery({
    queryKey: ['paper', 'pending-buys'],
    queryFn: ({ signal }) => paperApi.pendingBuys({ signal, timeoutMs: 10_000 }),
    staleTime: queryTtl.dashboard,
    refetchInterval: queryTtl.dashboard,
    retry: 1,
  })

  // Legacy endpoint now serves generic morning risk and quote-sanity audit rows.
  const {
    data: riskAuditData,
    isError: riskAuditIsError,
    isSuccess: riskAuditLoaded,
    refetch: refetchRiskAudit,
  } = useQuery({
    queryKey: ['paper', 'risk-audit'],
    queryFn: ({ signal }) => paperApi.riskAudit(undefined, { signal, timeoutMs: 8_000 }),
    staleTime: queryTtl.dashboard,
    refetchInterval: queryTtl.dashboard,
    retry: 1,
  })

  // L4 配置計畫（目標權重、五日 EV）只在 maturity 封包的 l4_distribution 裡。
  const {
    data: maturityData,
    isLoading: maturityLoading,
    error: maturityError,
    refetch: refetchMaturity,
  } = useQuery<PipelineDecisionMaturityPacket>({
    queryKey: ['pipeline', 'decision-maturity', today],
    // Recommendation fallback may legitimately display the last completed day; the L4 plan advances independently.
    queryFn: () => dashboardV4Api.pipelineMaturity(today) as Promise<PipelineDecisionMaturityPacket>,
    enabled: isAuthenticated && Boolean(today),
    // The Worker shares one 5-minute copy; polling faster only re-reads that copy.
    staleTime: 120_000,
    refetchInterval: 300_000,
    refetchOnWindowFocus: true,
  })

  const funnelSummary = recData?.funnel_summary ?? null
  const layers: FunnelLayerInput[] = Array.isArray(funnelSummary?.layers) ? funnelSummary.layers : []
  const latestAttempt = funnelSummary?.latest_attempt ?? null
  const signalBuyCount = finite(recData?.counts?.buy_signal_count)

  const l4 = maturityData?.l4_distribution
  const plan = l4?.plan ?? null
  const l4Selected = useMemo(() => (plan ? Object.entries(plan.targets).filter(([, t]) => t.weight > 1e-7).sort((a, b) => b[1].weight - a[1].weight || a[0].localeCompare(b[0])) : []), [plan])
  const exposure = l4Selected.reduce((sum, [, t]) => sum + t.weight, 0)

  const pendingBuys: any[] = Array.isArray(pbData?.pendingBuys) ? pbData.pendingBuys : []
  // 已成交／略過等不在 pendingBuys（Worker SQL 排除），在 completedBuys。
  const completedBuys: any[] = Array.isArray(pbData?.completedBuys) ? pbData.completedBuys : []
  const batch = useMemo(() => {
    const map = new Map<string, any>()
    for (const item of [...completedBuys, ...pendingBuys]) if (item?.symbol) map.set(String(item.symbol), item)
    return map
  }, [pendingBuys, completedBuys])
  const pbDate: string = pbData?.date ?? ''
  const pendingSourceRecoDate = typeof pbData?.execution_policy?.source_reco_date === 'string'
    ? pbData.execution_policy.source_reco_date
    : typeof pbData?.meta?.source_reco_date === 'string' ? pbData.meta.source_reco_date : undefined

  const rawRiskAuditList = Array.isArray(riskAuditData?.filters) ? riskAuditData.filters : Array.isArray(riskAuditData) ? riskAuditData : []
  const riskAuditList = rawRiskAuditList.filter((entry: any) => (
    !/\bRRG\b|rrg_|relative rotation/i.test(JSON.stringify({ action: entry?.action, reason_code: entry?.reason_code, details: entry?.details }))
  ))
  const riskLoaded = riskAuditLoaded && !riskAuditIsError

  const rows: BuyRow[] = useMemo(() => {
    const out: BuyRow[] = []
    const risksFor = (symbol: string) => riskAuditList.filter((entry: any) => String(entry?.symbol ?? '') === symbol)
    for (const [symbol, target] of l4Selected) {
      const item = batch.get(symbol) ?? null
      out.push({ symbol, name: item?.name ?? null, target, inL4Pool: true, item, risk: risksFor(symbol) })
    }
    for (const [symbol, item] of batch) {
      if (out.some((row) => row.symbol === symbol)) continue
      const target = plan?.targets[symbol] ?? null
      out.push({ symbol, name: item?.name ?? null, target, inL4Pool: Boolean(target), item, risk: risksFor(symbol) })
    }
    return out
  }, [l4Selected, batch, plan, riskAuditList])
  const selectedRow = rows.find((row) => row.symbol === selectedSymbol) ?? rows[0] ?? null

  // 明日待買這一步：L4 選中的檔，哪些沒進待買批次、為什麼。
  const batchInL4 = l4Selected.filter(([symbol]) => batch.has(symbol)).length
  const batchOutsideL4 = [...batch.keys()].filter((symbol) => !l4Selected.some(([s]) => s === symbol)).length
  const notInBatch = l4Selected.filter(([symbol]) => !batch.has(symbol))
  const batchReasonCounts = plan && !pbIsError && !pbLoading ? {
    already_held: notInBatch.filter(([, t]) => t.current_weight > 0).length,
    not_in_pending_batch: notInBatch.filter(([, t]) => !(t.current_weight > 0)).length,
  } : null
  const planDateMismatch = Boolean(plan && pendingSourceRecoDate && plan.signal_date !== pendingSourceRecoDate)

  const l4Breakdown = useMemo(() => (plan ? l4AllocationBreakdown(plan) : null), [plan])
  const convergence = useMemo(() => {
    const { steps, skipped, signal } = funnelSteps(layers)
    const tail = downstreamSteps({
      l4Pool: plan ? finite(plan.proof?.evaluated_candidate_count) : null,
      l4Selected: plan ? l4Selected.length : null,
      l4ReasonCounts: l4Breakdown?.reasonCounts ?? null,
      batchCount: pbLoading || pbIsError ? null : (batchOutsideL4 || planDateMismatch ? batch.size : batchInL4),
      batchReasonCounts: batchOutsideL4 || planDateMismatch ? null : batchReasonCounts,
      batchPopulation: planDateMismatch ? `${formatDate(pendingSourceRecoDate)} 推薦的待買批次（L4 訊號日 ${formatDate(plan?.signal_date)}）` : '待買批次',
    })
    const built = buildConvergenceSegments([...steps, ...tail])
    return { segments: built.segments, skipped: [...skipped, ...built.skipped], signal }
  }, [layers, plan, l4Selected, l4Breakdown, pbLoading, pbIsError, batch, batchInL4, batchOutsideL4, batchReasonCounts, planDateMismatch, pendingSourceRecoDate])
  const l0Passed = finite(layers.find((layer) => layer.layer === 'L0')?.passed)

  if (!isAuthenticated) {
    return (
      <AppShell>
        <div className="flex h-full items-center justify-center p-4">
          <div className="space-y-4 rounded-lg border border-border bg-card p-6 text-center">
            <Filter className="mx-auto h-8 w-8 text-muted-foreground" />
            <p className="text-sm text-muted-foreground">請先登入以查看每日流程</p>
            <button onClick={login} className="rounded-md bg-primary px-4 py-2 text-sm text-primary-foreground hover:bg-primary/90">Google 登入</button>
          </div>
        </div>
      </AppShell>
    )
  }

  // 盤後鏈：以當日選股批次（screener_funnel_runs）＋交易訊號是否完整判斷；不是整條排程鏈的狀態。
  const signalLayer = layers.find((layer) => layer.layer === '交易訊號')
  const chainTone: StatusTone = !funnelSummary?.run_id ? 'fail' : signalLayer?.availability === 'available' ? 'ok' : 'warn'
  const chainText = !funnelSummary?.run_id ? '無成功批次' : signalLayer?.availability === 'available' ? '完成' : '訊號未完整'
  const attemptSame = latestAttempt?.run_id && latestAttempt.run_id === funnelSummary?.run_id
  const attemptTone: StatusTone = !latestAttempt ? 'na' : attemptSame || latestAttempt.status === 'success' ? 'ok' : 'warn'

  return (
    <AppShell>
      <div className="space-y-2.5 p-3 text-sm lg:p-4">
        <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <h1 className="text-[1.0625rem] font-semibold text-foreground">每日流程</h1>
          <span className="text-xs text-muted-foreground">今天跑完了嗎、每層掉多少、最後要買哪些</span>
        </div>

        {/* KPI 列 */}
        <div className="flex flex-wrap gap-1.5">
          <Kpi tone={recData ? (recData.is_stale ? 'warn' : 'ok') : 'na'} label="資料日"
            sub={recData?.is_stale ? `非今日（今天 ${formatDateShort(recData.requested_date)} 尚無完整推薦）` : undefined}>
            {recData ? dateWithWeekday(recData.date) : '—'}
          </Kpi>
          <Kpi tone={recData ? chainTone : 'na'} label="盤後鏈" sub={funnelSummary?.created_at ? `選股批次 ${formatTime(funnelSummary.created_at)}` : undefined}>
            {recData ? chainText : '—'}
          </Kpi>
          <Kpi tone={attemptTone} label="最新嘗試"
            sub={latestAttempt ? (attemptSame ? '即上列批次' : `批次 ${latestAttempt.run_id}`) : undefined}>
            {latestAttempt ? `${FUNNEL_STATUS[String(latestAttempt.status)] ?? '狀態未知'} ${formatTime(latestAttempt.created_at)}` : '—'}
          </Kpi>
          <Kpi label="訊號 BUY" sub="daily_recommendations">{countText(signalBuyCount)}</Kpi>
          <Kpi label="L4 配置" sub={plan ? `曝險 ${pctText(exposure)}` : undefined}>{plan ? `${l4Selected.length} 檔` : '—'}</Kpi>
          <Kpi label="明日待買" sub={pbDate ? `掛單日 ${formatDateShort(pbDate)}` : undefined}>{pbLoading || pbIsError ? '—' : countText(batch.size)}</Kpi>
        </div>

        {/* 母體怎麼收斂 */}
        {recIsError ? (
          <PipelinePanelError title="母體怎麼收斂" message={String((recError as Error | null)?.message ?? 'recommendations/daily?view=pipeline API error')} onRetry={() => { void refetchRecommendations() }} />
        ) : recLoading ? (
          <PipelinePanelLoading title="母體怎麼收斂" />
        ) : (
          <Panel title="母體怎麼收斂" sub="左到右一層一層推進；色塊高度＝留下的檔數（平方根刻度），台階上方是這層少了幾檔（橘色＝從自己的母體重選），下方是主要原因">
            {convergence.segments.length ? <>
              <div className="px-3 pt-2"><ConvergenceRibbon segments={convergence.segments} /></div>
              <DropColumns segments={convergence.segments} />
            </> : <DataState kind="empty" title="今日各層統計尚未完整" />}
            <div className="space-y-0.5 border-t border-white/[0.06] px-3 py-1.5 text-xs leading-5 text-[#7f8da3]">
              {convergence.skipped.length > 0 && <p className="flex items-start gap-1"><StatusIcon tone="warn" size={9} /><span>未畫入（本批次沒有完整統計，不是 0）：{convergence.skipped.join('、')}</span></p>}
              {maturityLoading && <p>L4 配置讀取中…</p>}
              {maturityError ? <p className="flex items-center gap-1"><StatusIcon tone="fail" size={9} />L4 配置讀取失敗，L4 與明日待買兩段未畫入 <button className="underline" onClick={() => { void refetchMaturity() }}>重試</button></p> : null}
              {l4?.status === 'stale' && <p className="flex items-center gap-1"><StatusIcon tone="warn" size={9} />L4 為歷史配置（訊號日 {formatDate(plan?.signal_date)}），不代表當日已完成配置。</p>}
              {l4Breakdown && l4Selected.length > 0 && <p>L4 配置 {l4Selected.length} 檔：維持既有持股 {l4Breakdown.kept}、新進 {l4Breakdown.added}。</p>}
              {plan && !l4Breakdown?.reasonCounts && <p>這份 L4 計畫沒有禁買清單，未配置原因分不出來。</p>}
              {convergence.signal && <p>舊交易訊號（每日推薦 BUY／HOLD）：BUY {convergence.signal.buy.toLocaleString()} 檔{convergence.signal.population != null ? `／${convergence.signal.population.toLocaleString()} 檔` : ''}。L4 不使用，不畫在主線。</p>}
              <p>L4 的母體就是 L3 合格。虛線台階＝這層的母體不是上一段的延續（例如明日待買用另一天的推薦批次），減少數以這層自己的母體計。數量相同的相鄰層合併成一段。</p>
            </div>
          </Panel>
        )}

        <div className="grid items-start gap-2.5 xl:grid-cols-[minmax(0,1fr)_330px]">
          <div className="flex min-w-0 flex-col gap-2.5">
            {pbIsError ? (
              <PipelinePanelError title="明日要買" message={String((pbError as Error | null)?.message ?? 'paper/pending-buys API error')} onRetry={() => { void refetchPendingBuys() }} />
            ) : pbLoading || maturityLoading ? (
              <PipelinePanelLoading title="明日要買" />
            ) : (
              <Panel title="明日要買"
                sub={<>L4 配置 {plan ? `${l4Selected.length} 檔` : '—'}，依目標權重排序；點列看右側{pbDate ? ` · 掛單日 ${formatDate(pbDate)}${pendingSourceRecoDate ? `，依 ${formatDate(pendingSourceRecoDate)} 推薦` : ''}` : ''}</>}>
                {rows.length ? (
                  <TomorrowBuysTable rows={rows} selected={selectedRow?.symbol ?? null} onSelect={setSelectedSymbol}
                    maxWeight={l4Selected[0]?.[1].weight ?? 0} riskLoaded={riskLoaded} />
                ) : <DataState kind="empty" title={plan ? 'L4 沒有配置目標，也沒有待買' : '尚未取得 L4 配置與待買'} hint="已略過、取消或過期的單請到模擬交易室查看" />}
                {riskAuditIsError ? <DataState kind="error" title="晨間風控紀錄暫時讀不到；風控欄顯示未知" onRetry={() => { void refetchRiskAudit() }} /> : null}
                <div className="flex flex-wrap gap-x-3 gap-y-0.5 border-t border-white/[0.06] px-3 py-1.5 text-xs text-[#7f8da3]">
                  <span><StatusIcon tone="ok" size={9} /> 通過</span><span><StatusIcon tone="warn" size={9} /> 注意／保留</span>
                  <span><StatusIcon tone="fail" size={9} /> 否決／擋下</span><span><StatusIcon tone="na" size={9} /> 未知或尚未檢查</span>
                  <span><i className="mr-1 inline-block h-2.5 w-[2px] bg-fail align-middle" />停損</span><span><i className="mr-1 inline-block h-2.5 w-[2px] bg-slate-400 align-middle" />限價</span>
                  <span><i className="mr-1 inline-block h-2 w-2 rounded-full bg-[#f5f7fb] align-middle" />現價</span><span><i className="mr-1 inline-block h-2.5 w-[2px] bg-up align-middle" />目標</span>
                  <span>L3 分數＝R33 core family score；五日 EV＝L4 成本前預期收益</span>
                </div>
                {plan && (
                  <p className="border-t border-white/[0.06] px-3 py-1.5 text-xs leading-5 text-[#7f8da3] [overflow-wrap:anywhere]">
                    L4 計畫 {plan.plan_id} · 訊號日 {formatDate(plan.signal_date)} · 完整候選池 {countText(plan.proof?.evaluated_candidate_count)} 檔
                    {plan.prediction_coverage ? ` · 有效 L3 預測 ${plan.prediction_coverage.available}／${plan.prediction_coverage.candidate_count}` : ''}
                    {' '}· 目標現金 {pctText(plan.cash_weight)} · 曝險上限 {pctText(plan.constraints?.exposure_cap)}
                    {' '}· OPB {humanizeId(plan.opb?.status, OPB_STATUS_LABELS, '狀態不明')}／{humanizeId(plan.opb?.arm_id, OPB_ARM_LABELS, '替代配置組')} · 模型版本 {plan.model_checksum}
                  </p>
                )}
              </Panel>
            )}

            {recIsError ? null : recLoading ? <PipelinePanelLoading title="今天選股用到的策略" /> : (
              <Panel title="今天選股用到的策略" sub="L0 通過的標的被哪些策略命中；可信度與升級在策略實驗室"
                right={<Link href="/strategy-lab" className="rounded border border-white/15 px-2 py-0.5 text-xs text-[#d7deea] hover:bg-white/[0.06]">策略實驗室 →</Link>}>
                <StrategyUsage summary={recData?.strategy_summary} l0Passed={l0Passed} />
              </Panel>
            )}
          </div>

          <Panel title="點列明細" className="xl:sticky xl:top-3">
            <BuyDetail row={selectedRow} riskLoaded={riskLoaded} />
          </Panel>
        </div>
      </div>
    </AppShell>
  )
}
