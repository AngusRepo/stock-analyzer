/**
 * PipelinePage — 流程與策略（/pipeline；舊 /strategy-lab 轉址到這裡）
 *
 * Wei 2026-12-01 核准的合併版面（audits/uiux-3pages-20261130/mock/src/flow-strategy.html，① 採 A 逐層橫條）：
 * 頁首分頁「今日｜研究驗證」＋寫入動作 → KPI（流程｜策略）→ 策略警示 →
 * ① 今天怎麼收斂（FunnelBars）→ ② 明日要買｜點列明細 → ③ 策略：今天用了誰、可不可信（今日命中＋策略表｜策略明細）。
 * 流程與策略資料各自載入、各自失敗；層別與數字全部來自 API，API 沒有的欄位顯示「—」，不補值。
 */
import { useQuery } from '@tanstack/react-query'
import { useMemo, useState, type KeyboardEvent, type ReactNode } from 'react'
import { Filter } from 'lucide-react'
import { dashboardV4Api, recommendationsApi, paperApi, type DailyPipelineView } from '@/lib/api'
import { queryTtl } from '@/lib/queryPolicy'
import AppShell from '@/components/AppShell'
import FunnelBars from '@/components/pipeline/FunnelBars'
import EvCalibrationDotPlot from '@/components/pipeline/EvCalibrationDotPlot'
import ResearchValidationWorkbench from '@/components/ResearchValidationWorkbench'
import { StrategyLabActions, StrategyLabAlerts, StrategyLabBoard, StrategyLabKpis, useStrategyLab } from '@/components/strategy/StrategyLab'
import { strategyHitsFromSummary } from '@/lib/strategyHits'
import { DataState } from '@/components/ui/data-state'
import { StatusIcon } from '@/components/ui/status'
import { ShortHashCopy } from '@/components/ui/ShortHashCopy'
import { StockQuickDrawer, type StockQuickDrawerContext } from '@/components/StockQuickDrawer'
import { formatDate, formatDateShort, formatNumber, formatTime } from '@/lib/format'
import { humanizeId, looksInternal } from '@/lib/humanLabels'
import { priceToneClass, type StatusTone } from '@/lib/colorTokens'
import { useAuth } from '@/_core/hooks/useAuth'
import {
  buildConvergenceSegments,
  downstreamSteps,
  funnelSteps,
  l4AllocationBreakdown,
  type FunnelLayerInput,
} from '@/lib/pipelineConvergence'
import type { PipelineDecisionMaturityPacket } from '@/lib/pipelineMaturityContract'
import { pendingBatchGap } from '@/lib/pipelineBatchGap'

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

// 狀態文字與模擬交易室同一組（pendingBuyExecutionUi）；tone 對應：error→fail、warn→warn、ok→ok、info／neutral→na。
const EXECUTION_STATUS: Record<string, { label: string; tone: StatusTone }> = {
  pending: { label: '待盤中檢查', tone: 'na' },
  checked_waiting: { label: '盤中已檢查，等待條件', tone: 'warn' },
  submitted: { label: '已送出委託', tone: 'na' },
  requoted: { label: '已重新報價', tone: 'warn' },
  partially_filled: { label: '部分成交', tone: 'warn' },
  stale_quote: { label: '報價過舊', tone: 'warn' },
  quote_unavailable: { label: '報價不可用', tone: 'fail' },
  filled: { label: '已成交', tone: 'ok' },
  skipped: { label: '已略過', tone: 'na' },
  cancelled: { label: '已取消', tone: 'na' },
  expired: { label: '已逾時', tone: 'na' },
  rejected: { label: '已拒絕', tone: 'fail' },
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
  no_calibrated_edge: '尚無統計確認的優勢，用基準',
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
  // v3 挑戰臂（l4-opb-selection-arms-v3；#579 換臂後加 l2_0p04、ra_3p5）
  alpha_tilt: '偏重 alpha',
  ridge: '收縮（L2 0.02）',
  risk_tilt: '偏重風險控制',
  l2_0p04: '收縮（L2 0.04）',
  ra_3p5: '風險厭惡 3.5',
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

function Kpi({ tone, label, children, sub, title }: { tone?: StatusTone; label: string; children: ReactNode; sub?: ReactNode; title?: string }) {
  return (
    <div title={title} className="flex min-w-0 items-center gap-1.5 rounded-md border border-white/[0.08] bg-white/[0.03] px-2.5 py-1.5 text-xs text-[#9aa4b7]">
      {tone && <StatusIcon tone={tone} size={10} />}
      <span>{label}</span>
      <b className="sv-num text-[0.875rem] font-semibold text-[#f5f7fb]">{children}</b>
      {sub && <span className="text-xs text-[#7f8da3]">{sub}</span>}
    </div>
  )
}

/** 區塊標題（帶編號）＋右側細線。 */
function SectionTitle({ n, title, sub }: { n: string; title: string; sub: string }) {
  return (
    <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5 pt-1.5 text-xs text-[#8f9bb0]">
      <h2 className="text-[0.875rem] font-semibold text-[#f5f7fb]">{n} {title}</h2>
      <span className="min-w-0">{sub}</span>
      <span className="hidden h-px min-w-[1rem] flex-1 bg-white/[0.08] md:block" aria-hidden="true" />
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

function rowStatus(row: BuyRow, batchGap: string | null): { label: string; tone: StatusTone } {
  if (row.item) {
    const status = String(row.item.execution_status ?? 'pending').toLowerCase()
    const verdict = String(row.item.debate_verdict ?? '').toUpperCase()
    if (status === 'pending' && verdict === 'REJECT') return { label: '辯論否決', tone: 'fail' }
    return EXECUTION_STATUS[status] ?? { label: '狀態未知', tone: 'na' }
  }
  if (row.target?.locked) return { label: '持倉鎖定', tone: 'na' }
  if ((row.target?.current_weight ?? 0) > 0) return { label: '已持有（調整）', tone: 'na' }
  // 計畫與批次不是同一輪：不能判成沒列入。
  if (batchGap) return { label: batchGap, tone: 'na' }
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

function TomorrowBuysTable({ rows, selected, onSelect, onQuickView, maxWeight, riskLoaded, batchGap }: {
  rows: BuyRow[]
  batchGap: string | null
  selected: string | null
  onSelect: (symbol: string) => void
  onQuickView: (row: BuyRow) => void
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
          <tr className="whitespace-nowrap border-b border-white/10 text-left text-xs text-[#7f8da3]">
            <th>標的</th><th className="text-right">L3 分數</th><th>L4 目標權重</th>
            <th className="text-right">五日 EV</th><th>辯論 2 輪</th><th>風控</th><th>狀態</th><th className="text-right">快覽</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const status = rowStatus(row, batchGap)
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
                <td className={`sv-num whitespace-nowrap text-right ${ev == null ? '' : priceToneClass(ev)}`}>{signedPctText(ev, 2)}</td>
                <td className="whitespace-nowrap">
                  <span className="mr-1.5 inline-flex gap-[3px] align-middle" title="方塊＝該輪有保存發言">
                    {rounds.map((has, k) => <i key={k} className={`block h-2.5 w-2.5 rounded-sm ${has ? 'bg-slate-300/70' : 'border border-white/15'}`} />)}
                  </span>
                  <StatusIcon tone={verdict.tone} size={10} /> <span className="text-xs">{verdict.label}</span>
                </td>
                <td><StatusIcon tone={riskTone(row.risk, riskLoaded)} size={11} /></td>
                <td className="whitespace-nowrap"><StatusIcon tone={status.tone} size={10} /> {status.label}</td>
                <td className="whitespace-nowrap text-right">
                  <button
                    type="button"
                    onClick={(e) => { e.stopPropagation(); onQuickView(row) }}
                    className="rounded border border-white/15 bg-white/[0.03] px-2 py-0.5 text-xs text-[#d7deea] hover:bg-white/[0.08]"
                    title={`側滑快覽 ${row.symbol} K 線`}
                  >
                    快覽 ↗
                  </button>
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>
      <ul className="space-y-1.5 px-3 py-2 md:hidden" aria-label="明日要買">
        {rows.map((row) => {
          const status = rowStatus(row, batchGap)
          return (
            <li key={row.symbol}>
              <div className={`rounded border px-2.5 py-1.5 text-[0.8125rem] ${row.symbol === selected ? 'border-white/25 bg-white/[0.06]' : 'border-white/10'}`}>
                <div className="flex items-baseline justify-between gap-2">
                  <button type="button" onClick={() => onSelect(row.symbol)} className="text-left">
                    <b className="sv-num">{row.symbol}</b> <span className="text-[#9aa4b7]">{row.name ?? ''}</span>
                  </button>
                  <span className="flex items-center gap-2">
                    <span className="sv-num">{pctText(row.target?.weight ?? 0)}</span>
                    <button
                      type="button"
                      onClick={() => onQuickView(row)}
                      className="rounded border border-white/15 bg-white/[0.03] px-1.5 py-0.5 text-xs text-[#d7deea]"
                    >
                      快覽 ↗
                    </button>
                  </span>
                </div>
                <button type="button" onClick={() => onSelect(row.symbol)} className="mt-0.5 flex w-full flex-wrap gap-x-3 text-left text-xs text-[#9aa4b7]">
                  <span>L3 {l3FamilyScore(row.item)?.toFixed(2) ?? '—'}</span>
                  <span>五日 EV {signedPctText(row.target?.expected_return_gross, 2)}</span>
                  <span>辯論 {verdictOf(row.item).label}</span>
                  <span><StatusIcon tone={status.tone} size={9} /> {status.label}</span>
                </button>
              </div>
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
function passTrail(row: BuyRow, riskLoaded: boolean, batchGap: string | null): Array<{ label: string; tone: StatusTone; note: string }> {
  const signal = String(row.item?.signal ?? '').toUpperCase()
  const weight = row.target?.weight
  const verdict = verdictOf(row.item)
  const status = String(row.item?.execution_status ?? '').toLowerCase()
  const risk = riskTone(row.risk, riskLoaded)
  return [
    { label: 'L0–L3', tone: row.inL4Pool ? 'ok' : 'na', note: row.inL4Pool ? '在 L4 完整候選池內（已通過 L0–L3）' : '未知（無資料）' },
    { label: '訊號', tone: !row.item ? 'na' : ['BUY', 'STRONG_BUY'].includes(signal) ? 'ok' : signal ? 'warn' : 'na', note: row.item ? (signal || '未知（無資料）') : '未知（無資料）' },
    { label: 'L4', tone: weight == null ? 'na' : weight > 0 ? 'ok' : 'fail', note: weight == null ? '未知（無資料）' : weight > 0 ? `目標 ${pctText(weight)}` : '權重 0' },
    { label: '辯論', tone: verdict.tone, note: verdict.label === '—' ? (batchGap ?? '未進待買批次') : verdict.label },
    { label: '風控', tone: risk, note: !riskLoaded ? '未知（風控紀錄讀不到）' : row.risk.length ? `${row.risk.length} 筆紀錄` : '無紀錄' },
    { label: '執行', tone: EXECUTION_STATUS[status]?.tone ?? 'na', note: EXECUTION_STATUS[status]?.label ?? (batchGap ?? '未進待買批次') },
  ]
}

function BuyDetail({ row, riskLoaded, batchGap }: { row: BuyRow | null; riskLoaded: boolean; batchGap: string | null }) {
  if (!row) return <DataState kind="empty" title="點左側列看明細" />
  const item = row.item
  const l3 = l3FamilyScore(item)
  const ev = row.target?.expected_return_gross
  return (
    <div className="space-y-2.5 px-3 py-2.5 text-[0.8125rem]">
      <p className="text-[0.875rem] font-semibold text-[#f5f7fb]">
        <span className="sv-num">{row.symbol}</span> {row.name ?? ''}
        <span className="ml-2 text-xs font-normal text-[#9aa4b7]">L3 {l3 == null ? '—' : l3.toFixed(2)} · 權重 {pctText(row.target?.weight ?? null)} · 五日 EV <span className={`sv-num ${ev == null ? '' : priceToneClass(ev)}`}>{signedPctText(ev, 2)}</span></span>
      </p>
      <div>
        <p className="mb-1 text-xs text-[#7f8da3]">辯論</p>
        {item
          ? <DebateTurnsList turns={item.debate_turns ?? item.debateTurns ?? []} verdict={String(item.debate_verdict ?? 'PENDING').toUpperCase()} status={String(item.debate_status ?? 'pending').toLowerCase()} />
          : <p className="text-[#7f8da3]">{batchGap ? `${batchGap}，尚無辯論。` : '未進待買批次，沒有辯論。'}</p>}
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
        <ul className="grid grid-cols-2 gap-x-3 gap-y-1">
          {passTrail(row, riskLoaded, batchGap).map((step) => (
            <li key={step.label} className="flex min-w-0 items-center gap-1.5">
              <StatusIcon tone={step.tone} size={10} />
              <span className="shrink-0 whitespace-nowrap text-[#d7deea]">{step.label}</span>
              <span className="min-w-0 break-words text-[#7f8da3]">{step.note}</span>
            </li>
          ))}
        </ul>
      </div>
    </div>
  )
}

// ─── Main Pipeline Page ────────────────────────────────────────────────────
type PageTab = 'today' | 'research'

export default function PipelinePage() {
  const { isAuthenticated, login } = useAuth()
  if (!isAuthenticated) {
    return (
      <AppShell>
        <div className="flex h-full items-center justify-center p-4">
          <div className="space-y-4 rounded-lg border border-border bg-card p-6 text-center">
            <Filter className="mx-auto h-8 w-8 text-muted-foreground" />
            <p className="text-sm text-muted-foreground">請先登入以查看流程與策略</p>
            <button onClick={login} className="rounded-md bg-primary px-4 py-2 text-sm text-primary-foreground hover:bg-primary/90">Google 登入</button>
          </div>
        </div>
      </AppShell>
    )
  }
  return <FlowStrategyPage isAuthenticated={isAuthenticated} />
}

function FlowStrategyPage({ isAuthenticated }: { isAuthenticated: boolean }) {
  const today = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const [tab, setTab] = useState<PageTab>('today')
  // 研究驗證工作台第一次切到該分頁才掛載（之後保持掛載、用 hidden 切換），進頁不多打研究 API。
  const [researchOpened, setResearchOpened] = useState(false)
  const [selectedSymbol, setSelectedSymbol] = useState<string | null>(null)
  const [drawerContext, setDrawerContext] = useState<StockQuickDrawerContext | null>(null)
  const openBuyQuickView = (row: BuyRow) => {
    const status = rowStatus(row, batchGap)
    const verdict = verdictOf(row.item)
    const l3 = l3FamilyScore(row.item)
    const ev = row.target?.expected_return_gross
    setDrawerContext({
      symbol: row.symbol,
      name: row.name,
      subtitle: `流程與策略 · 明日要買快覽${pbDate ? ` · 掛單日 ${formatDateShort(pbDate)}` : ''}`,
      badges: [
        { label: `狀態：${status.label}`, tone: status.tone },
        { label: `辯論：${verdict.label}`, tone: verdict.tone },
      ],
      metrics: [
        { label: 'L3 分數', value: l3 == null ? '—' : l3.toFixed(2) },
        { label: 'L4 目標權重', value: pctText(row.target?.weight ?? null) },
        { label: '五日 EV', value: signedPctText(ev, 2), numericTone: ev ?? null },
        { label: '風控紀錄', value: !riskLoaded ? '未知' : row.risk.length ? `${row.risk.length} 筆` : '無' },
      ],
    })
  }
  // 策略資料（learning／specs／evidenceProfiles）在 mount 時就載入，不等流程 query；失敗只影響策略區塊。
  const lab = useStrategyLab()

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

  // 明日待買批次（含辯論）。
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

  // 五日 EV 準不準（R33 候選池 Ê vs 5 日後實際）；只在盤後變，Worker 端快取 2 小時。
  const {
    data: calibration,
    isLoading: calibrationLoading,
    isError: calibrationIsError,
    error: calibrationError,
    refetch: refetchCalibration,
  } = useQuery({
    queryKey: ['pipeline', 'ev-calibration', today],
    queryFn: ({ signal }) => dashboardV4Api.pipelineEvCalibration({ signal, timeoutMs: 20_000 }),
    enabled: isAuthenticated,
    staleTime: queryTtl.dailyDecision,
    retry: 1,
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
      out.push({ symbol, name: item?.name ?? l4?.symbol_names?.[symbol] ?? null, target, inL4Pool: true, item, risk: risksFor(symbol) })
    }
    for (const [symbol, item] of batch) {
      if (out.some((row) => row.symbol === symbol)) continue
      const target = plan?.targets[symbol] ?? null
      out.push({ symbol, name: item?.name ?? l4?.symbol_names?.[symbol] ?? null, target, inL4Pool: Boolean(target), item, risk: risksFor(symbol) })
    }
    return out
  }, [l4Selected, batch, l4, plan, riskAuditList])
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
  const batchNotBuilt = pbData?.resolved_from === 'empty'
  const batchGap = pendingBatchGap({
    planSignalDate: plan?.signal_date, batchSourceRecoDate: pendingSourceRecoDate, batchResolvedFrom: pbData?.resolved_from,
    batchCandidateCount: finite(pbData?.meta?.candidate_count), batchSize: batch.size, tradingDay: pbData?.trading_day,
  })
  const batchUnsettled = batchNotBuilt || batchGap === '待買批次寫入中'

  const l4Breakdown = useMemo(() => (plan ? l4AllocationBreakdown(plan) : null), [plan])
  const convergence = useMemo(() => {
    const { steps, skipped, signal } = funnelSteps(layers)
    const tail = downstreamSteps({
      l4Pool: plan ? finite(plan.proof?.evaluated_candidate_count) : null,
      l4Selected: plan ? l4Selected.length : null,
      l4ReasonCounts: l4Breakdown?.reasonCounts ?? null,
      batchCount: pbLoading || pbIsError || batchUnsettled ? null : (batchOutsideL4 || planDateMismatch ? batch.size : batchInL4),
      batchReasonCounts: batchOutsideL4 || planDateMismatch ? null : batchReasonCounts,
      batchPopulation: planDateMismatch ? `${formatDate(pendingSourceRecoDate)} 推薦的待買批次（L4 訊號日 ${formatDate(plan?.signal_date)}）` : '待買批次（含 L4 以外的股票）',
      batchOwnPopulation: batchOutsideL4 > 0 || planDateMismatch,
    })
    const built = buildConvergenceSegments([...steps, ...tail])
    return { segments: built.segments, skipped: [...skipped, ...built.skipped], signal }
  }, [layers, plan, l4Selected, l4Breakdown, pbLoading, pbIsError, batchUnsettled, batch, batchInL4, batchOutsideL4, batchReasonCounts, planDateMismatch, pendingSourceRecoDate])
  const l0Passed = finite(layers.find((layer) => layer.layer === 'L0')?.passed)

  // ③ 今日命中：只有正式矩陣（canonical_v4）的命中數可信；legacy fallback／讀取失敗＝未知，不是 0。
  const strategyHits = strategyHitsFromSummary(recData?.strategy_summary, {
    loading: recLoading,
    error: recIsError,
    onRetry: () => { void refetchRecommendations() },
    canonical: recData?.strategy_summary?.raw_matrix_status === 'canonical_v4',
    l0Passed,
  })

  // 盤後鏈：以當日選股批次（screener_funnel_runs）＋交易訊號是否完整判斷；不是整條排程鏈的狀態。
  const signalLayer = layers.find((layer) => layer.layer === '交易訊號')
  const chainTone: StatusTone = !funnelSummary?.run_id ? 'fail' : signalLayer?.availability === 'available' ? 'ok' : 'warn'
  const chainText = !funnelSummary?.run_id ? '無成功批次' : signalLayer?.availability === 'available' ? '完成' : '訊號未完整'
  const attemptSame = latestAttempt?.run_id && latestAttempt.run_id === funnelSummary?.run_id
  const attemptTone: StatusTone = !latestAttempt ? 'na' : attemptSame || latestAttempt.status === 'success' ? 'ok' : 'warn'

  return (
    <AppShell>
      <div className="space-y-2.5 p-3 text-sm lg:p-4">
        <header className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
          <h1 className="text-[1.0625rem] font-semibold text-foreground">流程與策略</h1>
          <div role="tablist" aria-label="流程與策略分頁" className="flex gap-1 rounded-md border border-white/[0.08] bg-white/[0.03] p-0.5">
            {([['today', '今日'], ['research', '研究驗證（參數搜尋・前視檢查）']] as Array<[PageTab, string]>).map(([key, label]) => (
              <button key={key} type="button" role="tab" id={`flow-tab-${key}`} aria-selected={tab === key} aria-controls={`flow-panel-${key}`} onClick={() => { setTab(key); if (key === 'research') setResearchOpened(true) }}
                className={`rounded px-2.5 py-0.5 text-[0.8125rem] transition focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-cyan-300/70 ${tab === key ? 'bg-slate-700 text-slate-50' : 'text-slate-400 hover:text-slate-200'}`}>{label}</button>
            ))}
          </div>
          <div className="ml-auto flex flex-wrap items-center gap-1.5">
            {plan?.plan_id && <ShortHashCopy value={plan.plan_id} prefix="L4 計畫" />}
            <StrategyLabActions lab={lab} />
          </div>
        </header>

        <section id="flow-panel-research" role="tabpanel" aria-labelledby="flow-tab-research" hidden={tab !== 'research'}>
          {researchOpened ? <ResearchValidationWorkbench /> : null}
        </section>

        <div id="flow-panel-today" role="tabpanel" aria-labelledby="flow-tab-today" hidden={tab !== 'today'} className="space-y-2.5">
        {/* KPI：流程｜策略 兩組，同一種 Kpi 樣式 */}
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
        <div className="flex flex-wrap items-center gap-1.5" aria-label="流程 KPI">
          <span className="text-xs text-[#7f8da3]">流程</span>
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
          <Kpi label="明日待買" sub={pbDate ? `掛單日 ${formatDateShort(pbDate)}` : undefined}>{pbLoading || pbIsError || batchUnsettled ? '—' : countText(batch.size)}</Kpi>
        </div>
        <div className="flex flex-wrap items-center gap-1.5" aria-label="策略 KPI">
          <span className="text-xs text-[#7f8da3]">策略</span>
          <StrategyLabKpis lab={lab} Kpi={Kpi} />
        </div>
        </div>

        <StrategyLabAlerts lab={lab} />

        <SectionTitle n="①" title="今天怎麼收斂" sub="全市場 → L4 → 明日待買" />
        {recIsError ? (
          <PipelinePanelError title="母體怎麼收斂" message={String((recError as Error | null)?.message ?? 'recommendations/daily?view=pipeline API error')} onRetry={() => { void refetchRecommendations() }} />
        ) : recLoading ? (
          <PipelinePanelLoading title="母體怎麼收斂" />
        ) : (
          <Panel title="母體怎麼收斂" sub="一層一列；條長＝留下的檔數（平方根刻度，4 檔也看得到），右邊是這層少了幾檔與主要原因；只有 L0 是硬性刷掉">
            {convergence.segments.length
              ? <FunnelBars segments={convergence.segments} />
              : <DataState kind="empty" title="今日各層統計尚未完整" />}
            <div className="space-y-0.5 border-t border-white/[0.06] px-3 py-1.5 text-xs leading-5 text-[#7f8da3]">
              {convergence.skipped.length > 0 && <p className="flex items-start gap-1"><StatusIcon tone="warn" size={9} /><span>未畫入（本批次沒有完整統計，不是 0）：{convergence.skipped.join('、')}</span></p>}
              {maturityLoading && <p>L4 配置讀取中…</p>}
              {maturityError ? <p className="flex items-center gap-1"><StatusIcon tone="fail" size={9} />L4 配置讀取失敗，L4 與明日待買兩段未畫入 <button className="underline" onClick={() => { void refetchMaturity() }}>重試</button></p> : null}
              {l4?.status === 'stale' && <p className="flex items-center gap-1"><StatusIcon tone="warn" size={9} />L4 為歷史配置（訊號日 {formatDate(plan?.signal_date)}），不代表當日已完成配置。</p>}
              {l4Breakdown && l4Selected.length > 0 && <p>L4 配置 {l4Selected.length} 檔：維持既有持股 {l4Breakdown.kept}、新進 {l4Breakdown.added}。</p>}
              {plan && !l4Breakdown?.reasonCounts && <p>這份 L4 計畫沒有禁買清單，未配置原因分不出來。</p>}
              {convergence.signal && <p>舊交易訊號（每日推薦 BUY／HOLD）：BUY {convergence.signal.buy.toLocaleString()} 檔{convergence.signal.population != null ? `／${convergence.signal.population.toLocaleString()} 檔` : ''}。L4 不使用，不畫在主線。</p>}
              <p>L4 的母體就是 L3 合格。標 <StatusIcon tone="warn" size={9} /> 的列＝這層的母體不是上一列的延續（例如明日待買用另一天的推薦批次），留 % 與減少數以這層自己的母體計。數量相同的相鄰層合併成一列。</p>
            </div>
          </Panel>
        )}

        <SectionTitle n="②" title="明日要買" sub="L4 配置依目標權重排序；點列看右側" />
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
                    onQuickView={openBuyQuickView} maxWeight={l4Selected[0]?.[1].weight ?? 0} riskLoaded={riskLoaded} batchGap={batchGap} />
                ) : <DataState kind="empty" title={plan ? 'L4 沒有配置目標，也沒有待買' : '尚未取得 L4 配置與待買'} hint="已略過、取消或過期的單請到模擬交易室查看" />}
                {riskAuditIsError ? <DataState kind="error" title="晨間風控紀錄暫時讀不到；風控欄顯示未知" onRetry={() => { void refetchRiskAudit() }} /> : null}
                <div className="flex flex-wrap gap-x-3 gap-y-0.5 border-t border-white/[0.06] px-3 py-1.5 text-xs text-[#7f8da3]">
                  <span><StatusIcon tone="ok" size={9} /> 通過</span><span><StatusIcon tone="warn" size={9} /> 注意／保留</span>
                  <span><StatusIcon tone="fail" size={9} /> 否決／擋下</span><span><StatusIcon tone="na" size={9} /> 未知或尚未檢查</span>
                  <span>盤中觸發價、追價上限看模擬交易室；硬停損、持有天數看持倉</span>
                  <span>L3 分數＝R33 core family score；五日 EV＝L4 成本前預期收益</span>
                </div>
                {plan && (
                  <div className="flex flex-wrap items-center gap-x-2 gap-y-1 border-t border-white/[0.06] px-3 py-1.5 text-xs leading-5 text-[#7f8da3]">
                    <ShortHashCopy value={plan.plan_id} prefix="L4 計畫" />
                    <span>· 訊號日 {formatDate(plan.signal_date)} · 完整候選池 {countText(plan.proof?.evaluated_candidate_count)} 檔</span>
                    {plan.prediction_coverage && <span>· 有效 L3 預測 {plan.prediction_coverage.available}／{plan.prediction_coverage.candidate_count}</span>}
                    <span>· 目標現金 {pctText(plan.cash_weight)} · 曝險上限 {pctText(plan.constraints?.exposure_cap)}</span>
                    <span>· OPB {humanizeId(plan.opb?.status, OPB_STATUS_LABELS, '狀態不明')}／{humanizeId(plan.opb?.arm_id, OPB_ARM_LABELS, '替代配置組')}</span>
                    <ShortHashCopy value={plan.model_checksum} prefix="模型版本" />
                  </div>
                )}
              </Panel>
            )}

          </div>

          <Panel title="點列明細" className="xl:sticky xl:top-3 xl:row-span-2">
            <BuyDetail row={selectedRow} riskLoaded={riskLoaded} batchGap={batchGap} />
          </Panel>

          {/* 五日 EV 準不準：寬螢幕在明日要買正下方（五日 EV 欄旁）；窄螢幕排在點列明細之後，不隔開列與明細。 */}
          <div className="flex min-w-0 flex-col xl:col-start-1">
            {calibrationIsError ? (
              <PipelinePanelError title="五日 EV 準不準" message={String((calibrationError as Error | null)?.message ?? 'pipeline/ev-calibration API error')} onRetry={() => { void refetchCalibration() }} />
            ) : calibrationLoading || !calibration ? (
              <PipelinePanelLoading title="五日 EV 準不準" />
            ) : (
              <Panel title="五日 EV 準不準"
                sub={<>R33 候選池預測 vs 5 日後實際 · {calibration.window.days} 個決策日{calibration.window.first_signal_date ? `（${formatDateShort(calibration.window.first_signal_date)}～${formatDateShort(calibration.window.last_signal_date)}）` : ''} · {calibration.total_n.toLocaleString('en-US')} 檔次</>}>
                {calibration.groups.length
                  ? <EvCalibrationDotPlot packet={calibration} />
                  : <DataState kind="empty" title={calibration.conclusion} hint={calibration.window.pending_signal_dates.length ? `成熟中：${calibration.window.pending_signal_dates.map((d) => formatDateShort(d)).join('、')}（訊號後第 5 個交易日收盤，約 22:30 計入）` : undefined} />}
              </Panel>
            )}
          </div>
        </div>

        <SectionTitle n="③" title="策略：今天用了誰、可不可信" sub="今日命中來自每日流程 API，正式權重與關卡來自策略 API，以 strategy_id 對齊" />
        <StrategyLabBoard lab={lab} hits={strategyHits} />
        </div>
        <StockQuickDrawer
          context={drawerContext}
          onClose={() => setDrawerContext(null)}
          enabled={isAuthenticated}
        />
      </div>
    </AppShell>
  )
}
