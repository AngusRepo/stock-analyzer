import { readSwingExit, swingExitError, type SwingExitDisplay } from './swingExitView'

export type PendingBuyExecutionTone = 'ok' | 'warn' | 'error' | 'neutral' | 'info'

export interface PendingBuyExecutionBadge {
  label: string
  tone: PendingBuyExecutionTone
  description: string
}

export interface PendingBuyExecutionContext {
  execution_status?: unknown
  watch_points?: unknown
}

export interface CanonicalTradeLifecycleContext {
  swing?: {policy:string;entryOrLow:number;entryPrice:number;pendingExit?:{reason:string;notBeforeMs:number}}
  version?: unknown
  tradeDate?: unknown
  symbol?: unknown
  owners?: {
    context?: unknown
    entry?: unknown
    exit?: unknown
    fallbackExit?: unknown
  }
  context?: Record<string, unknown>
  entry?: {
    entryPrice?: unknown
    stopLoss?: unknown
    chaseCeiling?: unknown
    source?: unknown
  }
  exit?: {
    initialStop?: unknown
    trailingStop?: unknown
    tp1?: unknown
    tp2?: unknown
    tp1Source?: unknown
    tp2Source?: unknown
    fallbackOwner?: unknown
  }
}

export interface PositionRiskPlanBadge {
  stop: string | null
  stopSource: string | null
  stopTone: PendingBuyExecutionTone
  tp1: string | null
  tp2: string | null
  tpSource: string | null
  tp1Hit: boolean
  /** Swing positions only: the Worker's projection of the enforced exit. */
  swingExit?: SwingExitDisplay | null
}

interface ParsedExecutionNote {
  status: string
  reason: string
  detail: string | null
}

const STATUS_BADGES: Record<string, PendingBuyExecutionBadge> = {
  pending: {
    label: '待盤中檢查',
    tone: 'neutral',
    description: '尚未進入盤中檢查流程，或等待下一輪即時報價與技術條件。',
  },
  checked_waiting: {
    label: '盤中已檢查，等待條件',
    tone: 'warn',
    description: '盤中檢查已執行，但價格、量能或技術條件尚未到達進場門檻。',
  },
  submitted: {
    label: '已送出委託',
    tone: 'info',
    description: '模擬委託已建立，等待成交或取消結果。',
  },
  requoted: {
    label: '已重新報價',
    tone: 'warn',
    description: '委託價格依即時報價或追價限制重新校正。',
  },
  partially_filled: {
    label: '部分成交',
    tone: 'warn',
    description: '委託已有部分成交，剩餘張數仍需後續追蹤。',
  },
  stale_quote: {
    label: '報價過舊',
    tone: 'warn',
    description: '五檔或即時報價 freshness 未達標，系統採 fail-closed 不追單。',
  },
  quote_unavailable: {
    label: '報價不可用',
    tone: 'error',
    description: '無法取得可用 bid/ask 或 broker quote，暫停委託。',
  },
  filled: {
    label: '已成交',
    tone: 'ok',
    description: '委託已成交並進入持倉管理。',
  },
  skipped: {
    label: '已略過',
    tone: 'neutral',
    description: '此輪因策略、風控或資料條件未滿足而略過。',
  },
  cancelled: {
    label: '已取消',
    tone: 'neutral',
    description: '委託已取消，未產生新的成交。',
  },
  expired: {
    label: '已逾時',
    tone: 'neutral',
    description: '委託超過 SLA 或盤中有效時間，停止追蹤。',
  },
  rejected: {
    label: '已拒絕',
    tone: 'error',
    description: '風控、資金配置或交易條件拒絕此筆委託。',
  },
}

const EXECUTION_REASON_LABELS: Record<string, string> = {
  swing_second_breakout_waiting: '首次動能不足，等待二次突破創新高',
  swing_second_breakout_passed: '二次突破動能與前高條件通過',
  swing_saved_signal_recovery: '已保存突破訊號，期限內重查報價與風控',
  swing_recovery_expired: '突破訊號補進期限已結束，今日不再追單',
  swing_recovery_not_observed_live: '未於原訊號窗口保存送單資格，不回補歷史觸發',
  swing_atr_day_veto: '首次原進場訊號動能未通過；今日不再買入',
  swing_atr_first_passed: '首次 ATR5 動能已通過；仍須本次結構與送單檢查',
  swing_atr_waiting_first_signal: '等待首次 ORH／VWAP／相對強度訊號',
  swing_atr_warmup_missing: '首次訊號 ATR5 暖資料待補；不改用後續訊號',
  swing_atr_first_signal_evidence_missing: '首次訊號歷史 K 棒或同時刻 0050 資料待補',
  swing_chase_limit: '價格超過追價上限',
  swing_buy_at_limit: '買價已達漲停',
  daily_plan_existing_position: '已有持倉，依目前每日計畫規則不再加碼',
  holding_risk_evidence_unavailable: '持倉行情缺失，暫停新增曝險',
  swing_waiting_next_bar: '等待下一根完整 5 分 K',
  swing_opening_range_unverified: '開盤區間未驗證（即時分 K 漏開盤、備援資料未到）',
  swing_next_bar_submission_missed: '已超過下一根 K 棒的送單期限',
  swing_execution_window_or_price_changed: '成交前訊號或價格複核未通過',
  volume_ratio_low: '量能不足',
  weak_no_reclaim: '尚未轉強收復',
  between_buy_reference_and_confirmation: '價格位於買入區與確認價之間',
  ohlcv_support_lost: 'OHLCV 支撐失守',
  allocator_no_plan: '資金配置沒有可用方案',
  allocator_full_requires_replacement: '持倉已滿，需要先替換',
  allocator_replace_requires_sell_first: '替換買入需要先賣出',
  allocator_budget_below_min: '配置金額低於最低交易金額',
  technical_distribution_cooldown: '技術分佈冷卻中',
  range_position_low: '區間位置偏低，避免接刀',
  price_above_entry: '價格高於可追價上限',
  market_risk_orange_entry_not_reached: '橘色市場風險：等待價格回到進場價',
  broker_quote_required: '需要券商即時報價',
  rod_cancelled: 'ROD 委託已取消',
  paper_order_created: '模擬委託已建立',
  l4_target_capped: 'L4 目標受預算或上限限制，進場完成',
  l4_target_zeroed_by_daily_review: '當日風控覆核將目標改為 0%',
  position_correlation_cap: '與現有持股相關性過高',
  position_correlation_waiting_exit: '等待相關持股賣出後進場',
  position_sector_cap: '同產業持股已達上限',
  execution_hard_risk_veto: '當日進場風控否決',
  paper_order_partial_fill: '模擬委託部分成交',
  already_filled_today: '今日已成交',
  duplicate_buy_intent: '重複買進意圖',
}

export const EXECUTION_REASON_CODES: readonly string[] = Object.keys(EXECUTION_REASON_LABELS)

const OWNER_LABELS: Record<string, string> = {
  market_regime_alpha_context_v1: '市場 regime / alpha context',
  ohlcv_pre_trade_plan_v1: 'OHLCV 進場計畫',
  paper_sltp_atr_trailing_v1: 'ATR trailing 出場',
  'or15-5m-orl8-20-v1': 'OR15 5 分 K 規則',
  or15_vwap_v1: 'OR15 VWAP 進場',
}

/** 已退役或未登錄的 owner（例如 7 月前的舊部位）寫通用字，不把代碼放上畫面。 */
function ownerLabel(owner: string): string {
  return OWNER_LABELS[owner] ?? '其他規則'
}

function parseNumberMap(detail: string): Record<string, number> {
  return detail.split(';').reduce<Record<string, number>>((acc, part) => {
    const [rawKey, rawValue] = part.split('=')
    const key = rawKey?.trim()
    const value = Number(rawValue)
    if (key && Number.isFinite(value)) acc[key] = value
    return acc
  }, {})
}

function parseExecutionNote(raw: unknown): ParsedExecutionNote | null {
  const parts = String(raw ?? '').split(':')
  if (parts[0] !== 'execution' || !parts[1] || !parts[2]) return null
  return {
    status: parts[1],
    reason: parts[2],
    detail: parts.length > 3 ? parts.slice(3).join(':') : null,
  }
}

function latestExecutionNote(watchPoints: unknown): ParsedExecutionNote | null {
  const points = Array.isArray(watchPoints) ? watchPoints : []
  for (let index = points.length - 1; index >= 0; index -= 1) {
    const event = parseExecutionNote(points[index])
    if (event) return event
  }
  return null
}

function humanizeExecutionReason(reason: string): string {
  const key = reason.trim()
  return EXECUTION_REASON_LABELS[key] ?? key.replace(/_/g, ' ').replace(/-/g, ' ')
}

function formatExecutionDetail(detail: string | null): string {
  if (!detail) return ''
  const clean = detail.replace(/_/g, ' ').replace(/;/g, '、').trim()
  return clean ? `（${clean}）` : ''
}

function parseLifecycle(raw: unknown): CanonicalTradeLifecycleContext | null {
  if (!raw) return null
  if (typeof raw === 'object' && !Array.isArray(raw)) return raw as CanonicalTradeLifecycleContext
  if (typeof raw !== 'string') return null
  try {
    const parsed = JSON.parse(raw)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as CanonicalTradeLifecycleContext
      : null
  } catch {
    return null
  }
}

function fmtPrice(value: unknown): string | null {
  const n = Number(value)
  if (!Number.isFinite(n) || n <= 0) return null
  return n.toLocaleString('zh-TW', { maximumFractionDigits: 2 })
}

function positivePrice(value: unknown): number | null {
  const n = Number(value)
  return Number.isFinite(n) && n > 0 ? n : null
}

export function formatExecutionStatusBadge(status: unknown): PendingBuyExecutionBadge {
  const key = String(status ?? 'pending').trim() || 'pending'
  return STATUS_BADGES[key] ?? {
    label: key,
    tone: 'neutral',
    description: '此狀態尚未加入 execution UI contract，請回補狀態說明。',
  }
}

export function formatPendingBuyExecutionBadge(item: PendingBuyExecutionContext): PendingBuyExecutionBadge {
  const key = String(item?.execution_status ?? 'pending').trim() || 'pending'
  const base = formatExecutionStatusBadge(key)
  const event = latestExecutionNote(item?.watch_points)
  if (!event) return base

  const reason = humanizeExecutionReason(event.reason)
  const detail = formatExecutionDetail(event.detail)
  if (key === 'pending') {
    return {
      label: '盤中已檢查，等待條件',
      tone: 'warn',
      description: `盤中檢查已執行，但條件尚未成立：${reason}${detail}。`,
    }
  }
  if (key === event.status || key === 'cancelled' || key === 'skipped' || key === 'expired' || key === 'rejected') {
    return {
      ...base,
      description: `${base.description} 最新原因：${reason}${detail}。`,
    }
  }
  return base
}

export function formatPositionRiskPlan(raw: Record<string, unknown> | null | undefined): PositionRiskPlanBadge {
  const lifecycle = parseLifecycle(raw?.canonical_trade_lifecycle)
  if(lifecycle?.swing?.policy==='or15-5m-orl8-20-v1'){
    // The Worker projects the enforced swing rules; never re-derive the stop here.
    const view=readSwingExit(raw?.swing_exit)
    const ok=view?.ok ? view : null
    return {
      stop:ok ? fmtPrice(ok.stop_price) : null,
      stopSource:ok ? ok.stopLabel : `出場規則讀取失敗：${swingExitError(view)}`,stopTone:'warn',
      tp1:null,tp2:null,tpSource:ok ? ok.ruleText : null,
      tp1Hit:false,swingExit:view,
    }
  }
  const trailingStop = positivePrice(raw?.trailing_stop)
  const lifecycleStop = positivePrice(lifecycle?.exit?.trailingStop ?? lifecycle?.exit?.initialStop ?? lifecycle?.entry?.stopLoss)
  const initialStop = positivePrice(raw?.initial_stop)
  const stopValue = trailingStop ?? lifecycleStop ?? initialStop
  const stopSource = trailingStop != null
    ? 'ATR trailing'
    : lifecycleStop != null
      ? '生命週期'
      : initialStop != null
        ? '初始停損'
        : null
  const tp1Value = positivePrice(raw?.tp1_price) ?? positivePrice(lifecycle?.exit?.tp1)
  const tp2Value = positivePrice(raw?.tp2_price) ?? positivePrice(lifecycle?.exit?.tp2)
  const tpSource = lifecycle?.owners?.exit
    ? ownerLabel(String(lifecycle.owners.exit))
    : tp1Value != null || tp2Value != null
      ? 'paper SLTP'
      : null

  return {
    stop: fmtPrice(stopValue),
    stopSource,
    stopTone: 'neutral',
    tp1: fmtPrice(tp1Value),
    tp2: fmtPrice(tp2Value),
    tpSource,
    tp1Hit: Boolean(raw?.tp1_hit),
  }
}

export function formatCanonicalTradeLifecycleBadge(raw: unknown, swingExit?: unknown): PendingBuyExecutionBadge | null {
  const lifecycle = parseLifecycle(raw)
  if(lifecycle?.swing?.policy==='or15-5m-orl8-20-v1'){
    const view=readSwingExit(swingExit)
    if(!view?.ok) return {label:'OR15 swing 出場',tone:'error',description:`出場規則讀取失敗：${swingExitError(view)}`}
    return {
      label:view.mode==='r33_decay' ? 'OR15 進場 · R33 Ê 衰退出場' : 'OR15 · 5 分 K / 日線退出',
      tone:view.pendingText ? 'warn' : 'info',
      description:view.pendingText ?? view.ruleText,
    }
  }
  if (!lifecycle?.owners) return null
  const entryOwner = String(lifecycle.owners.entry ?? '').trim()
  const exitOwner = String(lifecycle.owners.exit ?? '').trim()
  const contextOwner = String(lifecycle.owners.context ?? '').trim()
  const entrySource = String(lifecycle.entry?.source ?? '').trim()
  const entryLabel = entryOwner ? ownerLabel(entryOwner) : ''
  const exitLabel = exitOwner ? ownerLabel(exitOwner) : ''
  const stop = fmtPrice(lifecycle.exit?.trailingStop ?? lifecycle.exit?.initialStop ?? lifecycle.entry?.stopLoss)
  const tp1 = fmtPrice(lifecycle.exit?.tp1)
  const mainExit = fmtPrice(lifecycle.exit?.tp2)
  const parts = [
    contextOwner ? `情境：${ownerLabel(contextOwner)}` : null,
    // 7 月前的舊部位 entry.source 可能是 s12_assist_entry（盤中結構確認進場），改寫通用字。
    entrySource ? `進場來源：${entrySource === 's12_assist_entry' ? '盤中進場確認' : '盤前交易計畫'}` : null,
    exitLabel ? `出場：${exitLabel}` : null,
    lifecycle.owners?.fallbackExit ? `備援：${ownerLabel(String(lifecycle.owners.fallbackExit))}` : null,
    stop ? `防守停損 ${stop}` : null,
    tp1 ? `TP1 ${tp1}` : null,
    mainExit ? `主出場 ${mainExit}` : null,
  ].filter(Boolean)

  return {
    label: entryLabel || '交易生命週期',
    tone: 'neutral',
    description: parts.join('；') || '此持倉已寫入 canonical lifecycle owner。',
  }
}

export function formatPartialFillRemaining(watchPoints: unknown): string | null {
  const points = Array.isArray(watchPoints) ? watchPoints : []
  const event = points
    .map((point) => String(point ?? ''))
    .find((point) => point.startsWith('execution:partially_filled:paper_order_partial_fill:'))
  if (!event) return null

  const detail = event.split(':').slice(3).join(':')
  const parsed = parseNumberMap(detail)
  const requested = parsed.requested
  const filled = parsed.filled
  const remaining = parsed.remaining
  if (![requested, filled, remaining].every((value) => Number.isFinite(value))) return null
  return `部分成交：已成交 ${filled} / 委託 ${requested}，剩餘 ${remaining} 股`
}
