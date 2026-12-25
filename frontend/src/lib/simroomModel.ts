/**
 * 模擬交易室（/bot）推薦候選的 view model。依 Wei 11/25 核准的 mock（audits/simroom-mock-20261125）：
 * 時段決定版面（盤前計畫表／盤中／盤後）、16 項條件一排小方塊、第一個卡住的關卡、價格梯。
 * 只用後端已有欄位（pending-buys 的 execution_preview、planned_allocation、today_fills、market_price）；
 * 沒有資料的欄位（5 分 K 序列、盤後反事實、明日候選）不做也不編造。
 */
import { checklistBullet, checklistEvidence, checklistNumbers, checklistUnknownReason, evidenceTime, type ChecklistBullet } from './pendingEntryChecklist'
import { buildPendingBuyTradeView, type PendingBuyExecutionPreview } from './pendingBuyTradePreview'
import { currentDisplayPrice } from './pendingBuyDisplay'
import { formatPartialFillRemaining, formatPendingBuyExecutionBadge, type PendingBuyExecutionBadge } from './pendingBuyExecutionUi'
import { humanEntryReason, stripReasonDecoration } from './orderReason'
import { resolveDailyReviewDisplay } from './dailyReviewDisplay'

// ─── 時段 ────────────────────────────────────────────────────────────────────
export type SessionPhase = 'premarket' | 'intraday' | 'postmarket'
export type SimroomView = SessionPhase

/** 時段軸：盤前（09:00 前）、盤中 09:00–13:30、盤後 13:30 起。 */
export const SESSION_SEGMENTS: Array<{ phase: SessionPhase; label: string; detail: string; from: number; to: number; weight: number }> = [
  { phase: 'premarket', label: '盤前', detail: '計畫 · 09:00 開盤', from: 0, to: 540, weight: 3 },
  { phase: 'intraday', label: '盤中', detail: '09:00–13:30', from: 540, to: 810, weight: 9 },
  { phase: 'postmarket', label: '盤後', detail: '13:30 起 結果', from: 810, to: 1440, weight: 4 },
]

export interface TwClock { minutes: number; weekday: number; date: string }

export function twClock(nowMs = Date.now()): TwClock {
  const tw = new Date(nowMs + 8 * 3600_000)
  return { minutes: tw.getUTCHours() * 60 + tw.getUTCMinutes(), weekday: tw.getUTCDay(), date: tw.toISOString().slice(0, 10) }
}

export function sessionPhase(minutes: number): SessionPhase {
  return SESSION_SEGMENTS.find((s) => minutes >= s.from && minutes < s.to)?.phase ?? 'postmarket'
}

export function defaultView(phase: SessionPhase): SimroomView {
  return phase
}

/** 時段軸上現在的位置（0–1）。 */
export function axisPosition(minutes: number): number {
  const total = SESSION_SEGMENTS.reduce((acc, s) => acc + s.weight, 0)
  let offset = 0
  for (const s of SESSION_SEGMENTS) {
    if (minutes < s.to) return (offset + s.weight * (minutes - s.from) / (s.to - s.from)) / total
    offset += s.weight
  }
  return 1
}

/**
 * 休市（都是既有 holiday 機制，前端不另寫行事曆）：
 * 1. Worker /paper/pending-buys 的 trading_day（batch2 起；依週末、KV holiday:YYYY-MM-DD、已記錄的 TWSE 休市判斷），
 *    只在 session_date 就是今天時採用；false＝休市、true＝開市、null／舊 Worker 沒有＝不確定。
 * 2. 週末。
 * 3. 盤中時段 /paper/display-quotes 回 outside_session。
 */
export function isClosedDay(clock: TwClock, displayQuoteStatus?: string | null, session?: { session_date?: unknown; trading_day?: unknown } | null): boolean {
  if (session && session.session_date === clock.date && typeof session.trading_day === 'boolean') return !session.trading_day
  if (clock.weekday === 0 || clock.weekday === 6) return true
  return sessionPhase(clock.minutes) === 'intraday' && displayQuoteStatus === 'outside_session'
}

// ─── 16 項條件 ─────────────────────────────────────────────────────────────────
export const CONDITION_GROUPS: Array<{ title: string; keys: string[] }> = [
  { title: '當日基準', keys: ['plan', 'ma60', 'opening_limit', 'atr_once'] },
  { title: '5 分 K 訊號', keys: ['bars', 'or_touch', 'vwap', 'relative_strength'] },
  { title: '送單前檢查', keys: ['window', 'quote', 'buy_limit', 'chase', 'position', 'allocation', 'l5', 'final'] },
]
export const CONDITION_LABELS: Record<string, string> = {
  plan: '計畫', ma60: 'MA60', opening_limit: '開盤未漲停', atr_once: 'ATR 動能',
  bars: 'K棒完整', or_touch: '觸 ORH', vwap: '≥VWAP', relative_strength: '強於0050',
  window: '送單期限', quote: '新報價', buy_limit: '未漲停', chase: '≤追價上限',
  position: '未持有', allocation: '配置', l5: '五檔', final: '風控',
}
export const CONDITION_KEYS = CONDITION_GROUPS.flatMap((g) => g.keys)

export type CondTone = 'ok' | 'warn' | 'fail' | 'na' | 'rec'
export interface SimCondition { key: string; label: string; tone: CondTone; value: string; /** 原始代碼，只放 title。 */ raw?: string
  /** 實際 vs 門檻（觸 ORH、≥VWAP、強於0050、ATR）；面板畫 bullet 條，完整文字留在 value。 */ bullet?: ChecklistBullet | null }

/**
 * 五檔品質（Worker finlabL5MarketData L5QuoteQuality.status：pass／degraded／blocked，沒有報價時配置器寫 null）。
 * 與 origin/main 一致：只有 pass 是通過，其他都算未通過；原碼只放 title。
 */
export function l5StatusLabel(status: unknown): string {
  const key = typeof status === 'string' ? status.trim().toLowerCase() : ''
  if (!key) return '缺五檔'
  if (key === 'pass') return 'L5 報價通過'
  if (key === 'degraded') return 'L5 報價品質不足（未通過）'
  if (key === 'missing') return '缺五檔'
  return 'L5 報價未通過'
}

/** 配置器結論（allocator action）：buy／add 才是「可買／可加碼」，skip 由 last_blocker 顯示原因。 */
export function allocatorActionLabel(action: unknown): string | null {
  if (action === 'buy') return 'L4 配置可買'
  if (action === 'add') return 'L4 配置可加碼'
  return null
}

// 一旦為 false 就是當日終局（不會再等到）；其他 false 是「還在等」。
const TERMINAL_KEYS = new Set(['plan', 'opening_limit', 'buy_limit', 'chase', 'position'])

// 當日終局的「未觸發」原因（會讓盤中列進入 stop 終態）。
const TERMINAL_UNTRIGGERED_REASONS = new Set([
  'or15_entry_window_closed', 'swing_entry_window_closed', 'swing_recovery_expired', 'swing_recovery_not_observed_live',
  'swing_next_bar_submission_missed', 'paper_outside_continuous_session',
])
// 盤中仍在等待訊號的原因（盤中保持 wait／near，盤後未成交歸類為「未觸發」）。
const WAITING_SIGNAL_REASONS = new Set([
  'swing_atr_waiting_first_signal', 'swing_second_breakout_waiting', 'swing_waiting_or_touch',
  'swing_waiting_vwap', 'swing_waiting_relative_strength', 'swing_waiting_next_bar', 'swing_entry_window_not_open',
  'or15_waiting_breakout', 'or15_signal_expired', 'or15_breakout_lost', 'or15_quote_below_breakout_or_vwap',
  'deadline_not_second_waiting', 'deadline_window_not_open', 'deadline_window_closed',
])
/**
 * 盤後「未觸發」原因：仍在等訊號（`swing_atr_waiting_first_signal`、`swing_second_breakout_waiting` 等）或時段結束。
 */
export const UNTRIGGERED_REASONS = new Set([
  ...TERMINAL_UNTRIGGERED_REASONS,
  ...WAITING_SIGNAL_REASONS,
])
/**
 * 盤中當日終局的規則擋下原因（維持與 main 完全一致，不讓可重試原因在盤中誤變「今日不進場」）。
 */
export const BLOCKING_REASONS = new Set([
  'swing_atr_day_veto', 'swing_opening_range_at_limit', 'swing_buy_at_limit', 'swing_chase_limit',
  'swing_plan_not_authorized', 'swing_existing_position_or_daily_fill', 'daily_plan_existing_position',
  'l4_target_zeroed_by_daily_review',
])
/** 盤後「規則擋下」原因（僅供盤後分類使用，不影響盤中「等待／接近」狀態）。 */
export const POST_BLOCKING_REASONS = new Set([
  ...BLOCKING_REASONS,
  'or15_limit_above_selection_max_buy', 'or15_depth_fill_above_selection_max_buy',
  'or15_limit_above_structure_max_buy', 'or15_depth_fill_above_structure_max_buy',
  'or15_depth_fill_below_structural_stop', 'or15_fill_below_structural_stop',
  'or15_insufficient_net_reward_risk', 'or15_fill_below_breakout_or_vwap',
  'or15_market_risk_guard',
  'l4_hard_risk_veto', 'l4_target_locked', 'l4_target_met_or_cash_reserved', 'l4_target_capped', 'l4_sparse_weight',
  'l4_original_entry_price_or_deadline',
  'position_sector_cap', 'position_correlation_cap', 'position_correlation_waiting_exit',
  'paper_order_risk_blocked', 'paper_order_risk_adjustment_below_lot',
  'restricted_execution_gate', 'max_daily_buy_orders_reached', 'risk_kill_switch_active',
  'portfolio_risk_halt', 'holding_risk_evidence_unavailable',
  'p8_daily_loss', 'p8_fail_closed', 'p9_intraday_drawdown_halt', 'p9_state_unavailable',
  'intraday_nav_marks_missing', 'regime_gate_closed', 'execution_hard_risk_veto', 'in_plan_backfill_out',
  'swing_execution_window_or_price_changed', 'cash_limit', 'market_risk_halt', 'account_risk_halt',
  'p1_mdd_halt', 'p5_stop_cooldown', 'stop_day_freeze', 'cooldown_active',
  'allocator_no_plan', 'allocator_full_requires_replacement', 'allocator_replace_requires_sell_first', 'allocator_budget_below_min',
  'wide_l5_spread', 'thin_top_ask', 'weak_l5_imbalance', 'l5_depth_incomplete',
  'authoritative_lot_book_mismatch', 'execution_shadow_guard_blocked',
  'limit_up_chase', 'risk_requote_exhausted', 'l4_in_plan_backfilled',
  'duplicate', 'paper_order_intents_missing', 'daily_plan_no_original_remainder',
])
/** 盤後「資料不足」原因：分 K、報價或委託簿缺漏，沒辦法檢查完。 */
export const DATA_MISSING_REASONS = new Set([
  'swing_minutes_missing', 'swing_opening_range_unverified', 'swing_fresh_execution_quote_missing',
  'swing_benchmark_previous_close_missing', 'swing_benchmark_reference_inconsistent', 'swing_benchmark_timestamp_missing',
  'swing_price_contract_missing', 'swing_volume_missing', 'swing_turnover_volume_units_invalid',
  'swing_invalid_minute', 'swing_conflicting_minute', 'swing_ma60_evidence_missing',
  'swing_atr_warmup_missing', 'swing_atr_first_signal_evidence_missing', 'swing_beta_unavailable',
  'or15_opening_bars_missing', 'or15_minute_bars_stale', 'or15_latest_bar_gap', 'or15_market_data_unavailable',
  'quote_unavailable', 'stale_quote', 'authoritative_market_data_unavailable',
  'execution_book_unavailable', 'execution_book_stale_or_incomplete',
  'l4_odd_lot_book_not_ready', 'l4_board_lot_book_not_ready',
  'missing_l5_quote', 'stale_l5_quote', 'missing_executable_l1',
  'broker_quote_required', 'untrusted_quote_source', 'non_shioaji_source', 'normalize_failed',
])
const TERMINAL_REASONS = new Set([...TERMINAL_UNTRIGGERED_REASONS, ...BLOCKING_REASONS])
const TERMINAL_EXECUTION = new Set(['skipped', 'cancelled', 'expired', 'rejected'])

// ─── 列 ──────────────────────────────────────────────────────────────────────
export type RowStatus = 'filled' | 'trig' | 'near' | 'wait' | 'stop'
export const ROW_STATUS_LABEL: Record<RowStatus, string> = {
  filled: '已成交', trig: '已觸發', near: '接近', wait: '等待', stop: '今日不進場',
}
export const ROW_STATUS_ORDER: RowStatus[] = ['filled', 'trig', 'near', 'wait', 'stop']

export interface DisplayQuote { price: number; as_of: string; reference_price?: number | null }

function lastObservedQuote(...candidates: any[]): any | null {
  const ok = candidates.filter((q) => q && Number(q.price) > 0 && Number.isFinite(Date.parse(q.as_of)))
  return ok.sort((a, b) => Date.parse(b.as_of) - Date.parse(a.as_of))[0] ?? null
}

/**
 * 列的報價：90 秒內的用 currentDisplayPrice（含參考價）；沒有就退回最後一筆有時間的報價，
 * 交給 buildSimRow 依原始 as_of 標成過期（「舊 Ns」、淡化、不算距離）。不能因為過期就讓報價消失，
 * 否則過期和「還沒有報價」看起來一樣。
 */
export function selectSimQuote(live: any, cached: any, nowMs: number, daily?: any): DisplayQuote | null {
  return currentDisplayPrice(live, cached, nowMs, daily) ?? lastObservedQuote(live, cached)
}

/** Worker 事件時間（D1 created_at 'YYYY-MM-DD HH:MM:SS' 是 UTC、無時區）→ ms。 */
function eventMs(value: unknown): number {
  if (typeof value !== 'string' || !value.trim()) return NaN
  const text = value.trim().replace(' ', 'T')
  return Date.parse(/Z$|[+-]\d{2}:?\d{2}$/.test(text) ? text : `${text}Z`)
}

const twDay = (ms: number) => new Date(ms + 8 * 3600_000).toISOString().slice(0, 10)

/** 過期報價的短字：時間不明（缺時間或比現在還晚）不寫成「舊 0s」。 */
export function staleQuoteLabel(row: Pick<SimRow, 'quoteAgeSec'>): string {
  return row.quoteAgeSec == null ? '報價時間不明' : `舊 ${formatQuoteAge(row.quoteAgeSec)}`
}

/** 報價年齡的短字：<100 秒寫秒、<1 小時寫分、再久寫小時。 */
export function formatQuoteAge(sec: number | null): string {
  if (sec == null || !Number.isFinite(sec)) return '—'
  if (sec < 100) return `${Math.round(sec)}s`
  if (sec < 3600) return `${Math.floor(sec / 60)} 分`
  return `${Math.floor(sec / 3600)} 小時`
}

export interface SimRow {
  symbol: string
  name: string
  status: RowStatus
  price: number | null
  quoteAsOf: string | null
  quoteAgeSec: number | null
  stale: boolean
  change: number | null
  changePct: number | null
  prevClose: number | null
  refPrice: number | null
  refGapPct: number | null
  refFlag: boolean
  orh: number | null
  orl: number | null
  chase: number | null
  vwap: number | null
  limitUp: number | null
  distancePct: number | null
  /** 價格梯的觸發價：開盤 15 分鐘高點（ORH）。 */
  trigger: number | null
  /** 訊號通過（OR15 pass）之後又被風控／配置擋下（last_blocker 較晚）：不算已觸發，盤後算規則擋下。 */
  blockedAfterSignal: boolean
  /** 部分成交：剩餘股數仍在跑進場檢查，不是終態。 */
  partial: boolean
  /** 部分成交的委託／成交／剩餘股數（Worker execution:partially_filled 註記），沒有就是 null。 */
  partialRemaining: string | null
  /** 這一檔實際的執行狀態（依 execution_status＋最近執行註記），不是由條件推回來的狀態。 */
  executionBadge: PendingBuyExecutionBadge
  /** 狀態欄的覆寫字：部分成交後當日不再加碼時不寫成單純的「今日不進場」。 */
  statusText: string | null
  /** 來源風控（alpha_risk_overlay）標記跳過買入，但仍在今日待買清單。 */
  riskSkip: boolean
  lock: boolean
  conditions: SimCondition[]
  firstBlocker: number
  blockerText: string | null
  reasonCode: string | null
  weight: number | null
  originalWeight: number | null
  reviewChanged: boolean
  reviewWeightLabel: string | null
  reviewReasons: string[]
  reviewReasonText: string | null
  allocValue: number | null
  estimatedShares: number | null
  finalizedAt: string | null
  fill: { shares: number; avgPrice: number | null; at: string | null } | null
  checkedAt: string | null
  /** 已結束的待買紀錄（盤後仍保留最後一次完整檢查的關卡格子與價格梯）。 */
  completed: boolean
  /** Worker 查詢 execution_preview 失敗（fail-closed：畫面寫「原因讀取失敗」，不當成委託已取消）。 */
  previewError: boolean
  /** 盤後結果分類（由最後一次檢查與擋單紀錄推導）。 */
  postOutcomeValue: PostOutcome
  /** 盤後右側精簡沒買說明（最多 3 個未通過條件）。 */
  postSummary: string | null
  /** 盤後右側完整中文說明（放 title，包含超過 3 個條件時的全量明細）。 */
  postReasonTitle: string | null
}

function pos(v: unknown): number | null {
  const n = typeof v === 'string' && v.trim() ? Number(v) : v
  return typeof n === 'number' && Number.isFinite(n) && n > 0 ? n : null
}

/** 參考價與昨收／現價差超過 20% → 可能除權息、減資或資料過期，不自動算股數。 */
export const REF_GAP_LIMIT = 0.2
/** 距觸發 ≤ 1% 算「接近」。 */
export const NEAR_PCT = 1
/** 報價超過 90 秒不採用（fail-closed）。 */
export const STALE_QUOTE_SEC = 90

function reasonHead(code: unknown): string {
  if (typeof code !== 'string' || !code.trim()) return ''
  // formatExecutionStatusEvent 會將原因裡的 `:` 轉成 `-`（如 limit_up_chase-10.0%;limit=110、risk_requote_exhausted-red）。
  return stripReasonDecoration(code.trim()).split(/[:;-]/)[0]
}

function fmtCompactPrice(value: unknown): string | null {
  const n = pos(value)
  if (n == null) return null
  return Number(n.toFixed(2)).toString()
}

function fmtCompactPct(value: unknown): string | null {
  if (typeof value !== 'number' || !Number.isFinite(value)) return null
  const pct = Number((value * 100).toFixed(2))
  if (pct === 0) return '0%'
  return pct > 0 ? `+${pct}%` : `${pct}%`
}

const UNKNOWN_REASON_SENTINEL = '__UNMAPPED_ENTRY_REASON__'

function resolveHumanEntryReason(rawReason: string): { text: string; title: string; unmapped: boolean } {
  const translated = humanEntryReason(rawReason, UNKNOWN_REASON_SENTINEL)
  if (translated !== UNKNOWN_REASON_SENTINEL) {
    return { text: translated, title: translated, unmapped: false }
  }
  const clean = stripReasonDecoration(rawReason) || rawReason.trim()
  return {
    text: '原因代碼沒有中文說明',
    title: clean ? `原因代碼沒有中文說明（${clean}）` : '原因代碼沒有中文說明',
    unmapped: true,
  }
}

function assessmentClockInfo(a: PendingBuyExecutionPreview['or15'] | null | undefined): { hhmm: string; minutes: number } | null {
  if (!a) return null
  const raw = a.latest_bar_ms ?? a.assessed_at_ms ?? a.checked_at
  const ms = typeof raw === 'number' ? raw : eventMs(raw)
  if (!Number.isFinite(ms)) return null
  const d = new Date(ms + 8 * 3600_000)
  const h = d.getUTCHours()
  const m = d.getUTCMinutes()
  return {
    hhmm: `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}`,
    minutes: h * 60 + m,
  }
}

/** 僅在 ATR 狀態為 waiting 且 signals 陣列明確為空時，才能判定尚未出現過進場訊號。 */
function isNoSignalAllDay(a: PendingBuyExecutionPreview['or15'] | null | undefined): boolean {
  const atr = a?.atr_once
  return Boolean(atr && atr.status === 'waiting' && Array.isArray(atr.signals) && atr.signals.length === 0)
}

function detailParam(detail: string | null | undefined, key: string): string | null {
  if (!detail) return null
  const m = detail.match(new RegExp(`(?:^|[;:])${key}=([^;]*)`))
  return m?.[1]?.trim() || null
}

function latestWatchExecutionEntry(watchPoints: unknown): { status: string; reason: string; detail: string | null } | null {
  const points = Array.isArray(watchPoints) ? watchPoints : []
  for (let i = points.length - 1; i >= 0; i -= 1) {
    const parts = String(points[i] ?? '').split(':')
    if (parts[0] === 'execution' && parts[1] && parts[2]) {
      return {
        status: parts[1].trim().toLowerCase(),
        reason: parts[2].trim(),
        detail: parts.length > 3 ? parts.slice(3).join(':').trim() || null : null,
      }
    }
  }
  return null
}

function formatBlockingSummary(
  rawReason: string,
  detail: string | null | undefined,
  a: PendingBuyExecutionPreview['or15'] | null | undefined,
  allocator: PendingBuyExecutionPreview['allocator'] | null | undefined,
  reviewReasonText: string | null,
): { summary: string; title: string } {
  const head = reasonHead(rawReason)
  if (
    head === 'swing_chase_limit'
    || head === 'or15_limit_above_selection_max_buy'
    || head === 'or15_depth_fill_above_selection_max_buy'
    || head === 'or15_limit_above_structure_max_buy'
    || head === 'or15_depth_fill_above_structure_max_buy'
  ) {
    const q = fmtCompactPrice(a?.quote_price)
    const cap = fmtCompactPrice(a?.max_buy_price)
    if (q && cap) {
      const text = `超過追價上限：現價 ${q}，上限 ${cap}`
      return { summary: text, title: text }
    }
    const r = resolveHumanEntryReason(rawReason)
    return { summary: r.text, title: r.title }
  }
  if (head === 'limit_up_chase') {
    const limitVal = fmtCompactPrice(detailParam(rawReason, 'limit') ?? detailParam(detail, 'limit') ?? a?.limit_up)
    const text = limitVal ? `已達漲停，不追價（漲停價 ${limitVal}）` : '已達漲停，不追價'
    return { summary: text, title: text }
  }
  if (head === 'risk_requote_exhausted') {
    const levelRaw = (stripReasonDecoration(rawReason).split(/[:;-]/)[1] ?? '').toLowerCase()
    const levelZh: Record<string, string> = { green: '綠燈', yellow: '黃燈', orange: '橘燈', red: '紅燈', black: '黑燈' }
    const label = levelZh[levelRaw]
    const text = label ? `市場風險（${label}）重報價已用盡，今日不買` : '市場風險重報價次數已用盡，今日不買'
    return { summary: text, title: text }
  }
  if (head === 'l4_in_plan_backfilled') {
    if (reviewReasonText) {
      const text = `${humanEntryReason('l4_target_zeroed_by_daily_review', '當日風控覆核將目標改為 0%')}：${reviewReasonText}`
      return { summary: text, title: text }
    }
    const toSym = detailParam(detail, 'to') ?? detailParam(rawReason, 'to')
    const text = toSym ? `逾時未觸發，額度改配給 ${toSym}` : humanEntryReason(rawReason, '盤中逾時未觸發，額度改配給備援標的')
    return { summary: text, title: text }
  }
  if (head === 'swing_buy_at_limit') {
    const q = fmtCompactPrice(a?.quote_price)
    const lu = fmtCompactPrice(a?.limit_up)
    if (q && lu) {
      const text = `可成交價已達漲停：現價 ${q}，漲停 ${lu}`
      return { summary: text, title: text }
    }
    const r = resolveHumanEntryReason(rawReason)
    return { summary: r.text, title: r.title }
  }
  if (head === 'swing_opening_range_at_limit') {
    const orh = fmtCompactPrice(a?.or_high)
    const lu = fmtCompactPrice(a?.limit_up)
    if (orh && lu) {
      const text = `開盤區間高點已達漲停：觸發價 ${orh}，漲停 ${lu}`
      return { summary: text, title: text }
    }
    const r = resolveHumanEntryReason(rawReason)
    return { summary: r.text, title: r.title }
  }
  if (head === 'swing_atr_day_veto') {
    const atr = a?.atr_once
    const d = typeof atr?.delta === 'number' && Number.isFinite(atr.delta) ? Number(atr.delta.toFixed(2)).toString() : null
    const t = typeof atr?.threshold === 'number' && Number.isFinite(atr.threshold) ? Number(atr.threshold.toFixed(2)).toString() : null
    if (d && t) {
      const text = `首次動能不足：動能 ${d}，門檻 ${t}`
      return { summary: text, title: text }
    }
    const r = resolveHumanEntryReason(rawReason)
    return { summary: r.text, title: r.title }
  }
  if (head === 'l4_target_zeroed_by_daily_review') {
    const base = humanEntryReason(rawReason, '當日風控覆核將目標改為 0%')
    const text = reviewReasonText ? `${base}：${reviewReasonText}` : base
    return { summary: text, title: text }
  }
  if (head === 'position_sector_cap') {
    const sector = detailParam(detail, 'sector')
    const holdings = detailParam(detail, 'holdings')
    const cap = detailParam(detail, 'cap')
    const base = humanEntryReason(rawReason, '同產業持股已達上限')
    const text = sector && holdings && cap ? `${base}（${sector} ${holdings}/${cap}）` : sector ? `${base}（${sector}）` : base
    return { summary: text, title: text }
  }
  if (head === 'l4_hard_risk_veto') {
    const l5FromDetail = (detailParam(detail, 'l5_reasons') ?? '').split('|').filter(Boolean)
    const l5Reasons = l5FromDetail.length ? l5FromDetail : (allocator?.l5_reasons ?? [])
    const base = humanEntryReason(rawReason, '進場風控或五檔品質未通過')
    if (l5Reasons.length) {
      const resolved = l5Reasons.map((r) => resolveHumanEntryReason(r))
      return {
        summary: `${base}：${resolved.map((x) => x.text).join('、')}`,
        title: `${base}：${resolved.map((x) => x.title).join('、')}`,
      }
    }
    return { summary: base, title: base }
  }
  const resolved = resolveHumanEntryReason(rawReason)
  return { summary: resolved.text, title: resolved.title }
}

function collectFailedConditionClauses(
  conditions: Record<string, boolean | null>,
  a: PendingBuyExecutionPreview['or15'] | null | undefined,
  reviewReasonText: string | null,
): string[] {
  const clauses: string[] = []
  for (const key of CONDITION_KEYS) {
    if (key === 'ma60') continue
    if (conditions[key] !== false) continue
    if (key === 'plan') {
      clauses.push(reviewReasonText ? `目標權重歸零（${reviewReasonText}）` : '未授權或目標權重為 0')
    } else if (key === 'opening_limit') {
      const orh = fmtCompactPrice(a?.or_high), lu = fmtCompactPrice(a?.limit_up)
      clauses.push(orh && lu ? `開盤高點 ${orh} 已達漲停 ${lu}` : '開盤區間高點已達漲停')
    } else if (key === 'atr_once') {
      const atr = a?.atr_once
      if (atr?.status === 'weak_waiting') {
        const ph = fmtCompactPrice(atr.priorHigh)
        clauses.push(ph ? `首次動能不足，未出現二次突破（需收盤高於 ${ph}）` : '首次動能不足，未出現二次突破')
      } else {
        const d = typeof atr?.delta === 'number' && Number.isFinite(atr.delta) ? Number(atr.delta.toFixed(2)).toString() : null
        const t = typeof atr?.threshold === 'number' && Number.isFinite(atr.threshold) ? Number(atr.threshold.toFixed(2)).toString() : null
        clauses.push(d && t ? `動能 ${d} 未達門檻 ${t}` : '動能條件未通過')
      }
    } else if (key === 'bars') {
      clauses.push('分 K 棒不完整')
    } else if (key === 'or_touch') {
      // 注意：signal_high 只是最後一根 5 分 K 的高點，不是當天最高價，絕不可寫「今天最高」。
      const px = fmtCompactPrice(a?.signal_high) ?? fmtCompactPrice(a?.quote_price) ?? fmtCompactPrice(a?.signal_close)
      const orh = fmtCompactPrice(a?.or_high)
      if (px && orh) clauses.push(`${px}，未到觸發價 ${orh}`)
      else if (orh) clauses.push(`未到觸發價 ${orh}`)
      else clauses.push('未觸及開盤區間高點')
    } else if (key === 'vwap') {
      const vwap = fmtCompactPrice(a?.vwap)
      clauses.push(vwap ? `低於均價 ${vwap}` : '低於均價')
    } else if (key === 'relative_strength') {
      const sRet = fmtCompactPct(a?.stock_return)
      const bRet = fmtCompactPct(a?.benchmark_return)
      if (sRet && bRet) clauses.push(`漲幅 ${sRet}，輸 0050 的 ${bRet}`)
      else clauses.push('漲幅輸 0050')
    } else if (key === 'window') {
      clauses.push('已過送單期限')
    } else if (key === 'quote') {
      clauses.push('缺少最新報價')
    } else if (key === 'buy_limit') {
      const q = fmtCompactPrice(a?.quote_price), lu = fmtCompactPrice(a?.limit_up)
      clauses.push(q && lu ? `現價 ${q} 達漲停 ${lu}` : '現價已達漲停')
    } else if (key === 'chase') {
      const q = fmtCompactPrice(a?.quote_price), cap = fmtCompactPrice(a?.max_buy_price)
      clauses.push(q && cap ? `超過追價上限：現價 ${q}，上限 ${cap}` : '超過追價上限')
    } else if (key === 'position') {
      clauses.push('已持有或今日已成交')
    }
  }
  return clauses
}

function buildPostmarketDiagnosis(input: {
  exec: string
  previewError: boolean
  status: RowStatus
  partial: boolean
  fill: SimRow['fill']
  blockedAfterSignal: boolean
  preview: PendingBuyExecutionPreview | null | undefined
  finalAssessment: PendingBuyExecutionPreview['or15'] | null
  conditions: Record<string, boolean | null>
  lock: boolean
  atrVeto: boolean
  reviewReasonText: string | null
  watchPoints: unknown
}): { outcome: PostOutcome; summary: string | null; title: string | null } {
  const { exec, previewError, status, partial, fill, blockedAfterSignal, preview, finalAssessment, conditions, lock, atrVeto, reviewReasonText, watchPoints } = input
  if (status === 'filled' || (partial && fill)) return { outcome: 'filled', summary: null, title: null }
  if (previewError) return { outcome: 'data_missing', summary: '原因讀取失敗', title: '原因讀取失敗' }
  if (status === 'trig') return { outcome: 'trig', summary: null, title: null }

  // F3：skipped／expired／rejected，以及非 rod_cancelled 的 cancelled，先看 watch_points 最後一筆真正的結束原因；
  // rod_cancelled 才是收盤前統一取消，需要往下看最後一次檢查。
  const wpEntry = latestWatchExecutionEntry(watchPoints)
  const wpReason = wpEntry?.reason ?? ''
  const wpHead = reasonHead(wpReason)
  const useTerminalWatchReason = Boolean(wpReason) && (
    exec === 'skipped'
    || exec === 'expired'
    || exec === 'rejected'
    || (exec === 'cancelled' && wpHead !== 'rod_cancelled')
  )
  if (useTerminalWatchReason && wpHead && wpHead !== 'rod_cancelled') {
    if (DATA_MISSING_REASONS.has(wpHead)) {
      const r = resolveHumanEntryReason(wpReason)
      return {
        outcome: 'data_missing',
        summary: `資料不足，沒有檢查完：${r.text}`,
        title: `資料不足，沒有檢查完：${r.title}`,
      }
    }
    if (!UNTRIGGERED_REASONS.has(wpHead)) {
      const formatted = formatBlockingSummary(wpReason, wpEntry?.detail, finalAssessment, preview?.allocator, reviewReasonText)
      return { outcome: 'blocked', summary: formatted.summary, title: formatted.title }
    }
  }

  // F1：Worker 每輪未觸發也會寫 execution_blocked（例如 swing_atr_waiting_first_signal、swing_second_breakout_waiting）；
  // 屬於 UNTRIGGERED_REASONS 的 last_blocker 不是規則擋下，改往下看最後一次完整檢查。
  const blocker = preview?.last_blocker ?? null
  const blockerHead = reasonHead(blocker?.reason)
  const blockerIsUntriggered = Boolean(blockerHead && UNTRIGGERED_REASONS.has(blockerHead))
  const blockerMs = eventMs(blocker?.checked_at)
  const assessMs = eventMs(finalAssessment?.checked_at)
  const blockerNotOlder = !finalAssessment || !Number.isFinite(assessMs) || !Number.isFinite(blockerMs) || blockerMs >= assessMs
  const blockerWins = Boolean(blocker?.reason) && !blockerIsUntriggered && (
    blockedAfterSignal
    || blockerNotOlder
    || (!DATA_MISSING_REASONS.has(blockerHead) && (conditions.plan === false || finalAssessment?.action === 'pass' || exec === 'skipped' || exec === 'rejected'))
  )
  if (blockerWins && blocker?.reason) {
    if (!blockedAfterSignal && DATA_MISSING_REASONS.has(blockerHead)) {
      const r = resolveHumanEntryReason(blocker.reason)
      return {
        outcome: 'data_missing',
        summary: `資料不足，沒有檢查完：${r.text}`,
        title: `資料不足，沒有檢查完：${r.title}`,
      }
    }
    const formatted = formatBlockingSummary(blocker.reason, blocker.detail, finalAssessment, preview?.allocator, reviewReasonText)
    return { outcome: 'blocked', summary: formatted.summary, title: formatted.title }
  }

  if (finalAssessment) {
    const rawReason = String(finalAssessment.reason ?? '').trim()
    const head = reasonHead(rawReason)
    const hardRuleBlocked = POST_BLOCKING_REASONS.has(head)
      || lock
      || atrVeto
      || conditions.plan === false
      || conditions.opening_limit === false
      || conditions.position === false
    if (hardRuleBlocked) {
      const effReason = POST_BLOCKING_REASONS.has(head)
        ? rawReason
        : (lock || conditions.opening_limit === false)
          ? 'swing_opening_range_at_limit'
          : atrVeto
            ? 'swing_atr_day_veto'
            : conditions.plan === false
              ? (reviewReasonText ? 'l4_target_zeroed_by_daily_review' : 'swing_plan_not_authorized')
              : 'swing_existing_position_or_daily_fill'
      const formatted = formatBlockingSummary(effReason, null, finalAssessment, preview?.allocator, reviewReasonText)
      return { outcome: 'blocked', summary: formatted.summary, title: formatted.title }
    }

    if (DATA_MISSING_REASONS.has(head) || conditions.bars === false || (conditions.quote === false && !UNTRIGGERED_REASONS.has(head))) {
      if (rawReason) {
        const r = resolveHumanEntryReason(rawReason)
        return {
          outcome: 'data_missing',
          summary: `資料不足，沒有檢查完：${r.text}`,
          title: `資料不足，沒有檢查完：${r.title}`,
        }
      }
      const detail = conditions.bars === false ? '分 K 棒不完整' : '缺少最新報價'
      const text = `資料不足，沒有檢查完：${detail}`
      return { outcome: 'data_missing', summary: text, title: text }
    }

    if (finalAssessment.action === 'pass' && preview?.allocator?.action === 'skip' && preview.allocator.reason) {
      const allocHead = reasonHead(preview.allocator.reason)
      if (DATA_MISSING_REASONS.has(allocHead)) {
        const r = resolveHumanEntryReason(preview.allocator.reason)
        return {
          outcome: 'data_missing',
          summary: `資料不足，沒有檢查完：${r.text}`,
          title: `資料不足，沒有檢查完：${r.title}`,
        }
      }
      const formatted = formatBlockingSummary(preview.allocator.reason, null, finalAssessment, preview.allocator, reviewReasonText)
      return { outcome: 'blocked', summary: formatted.summary, title: formatted.title }
    }

    // F4：若最終檢查理由不在未觸發清單、也不在已知規則／資料不足清單且未對應到中文，視為未對照代碼而非誤歸未觸發。
    if (head && !UNTRIGGERED_REASONS.has(head) && finalAssessment.action !== 'pass') {
      const r = resolveHumanEntryReason(rawReason)
      if (r.unmapped) return { outcome: 'blocked', summary: r.text, title: r.title }
    }

    const allClauses = collectFailedConditionClauses(conditions, finalAssessment, reviewReasonText)
    const shownClauses = allClauses.slice(0, 3)
    const clockInfo = assessmentClockInfo(finalAssessment)
    const hhmm = clockInfo?.hhmm ?? null
    const allDay = isNoSignalAllDay(finalAssessment)
    // S1：最後一根在 13:15（含）以後才寫「整天」，更早停住則寫「到 HH:MM 為止沒有出現進場訊號」。
    const fullSessionChecked = clockInfo != null && clockInfo.minutes >= 13 * 60 + 15
    const formatClauses = (list: string[]) => {
      if (allDay) {
        const lead = fullSessionChecked
          ? '整天沒有出現進場訊號'
          : hhmm
            ? `到 ${hhmm} 為止沒有出現進場訊號`
            : '最後一次檢查時未出現進場訊號'
        if (!list.length) return lead
        if (hhmm) return `${lead}。${hhmm} 時${/^\d/.test(list[0]) ? ' ' : '，'}${list.join('；')}`
        return `${lead}。${list.join('；')}`
      }
      if (!list.length) {
        const r = rawReason ? resolveHumanEntryReason(rawReason) : { text: '未觸發進場訊號', title: '未觸發進場訊號', unmapped: false }
        return `最後一次檢查時：${r.text}`
      }
      if (hhmm) return `最後一次檢查時（${hhmm}）${list.join('；')}`
      return `最後一次檢查時：${list.join('；')}`
    }
    return {
      outcome: 'untriggered',
      summary: formatClauses(shownClauses),
      title: formatClauses(allClauses),
    }
  }

  if (preview?.allocator?.action === 'skip' && preview.allocator.reason) {
    const allocHead = reasonHead(preview.allocator.reason)
    if (DATA_MISSING_REASONS.has(allocHead)) {
      const r = resolveHumanEntryReason(preview.allocator.reason)
      return {
        outcome: 'data_missing',
        summary: `資料不足，沒有檢查完：${r.text}`,
        title: `資料不足，沒有檢查完：${r.title}`,
      }
    }
    const formatted = formatBlockingSummary(preview.allocator.reason, null, null, preview.allocator, reviewReasonText)
    return { outcome: 'blocked', summary: formatted.summary, title: formatted.title }
  }

  if (wpHead && POST_BLOCKING_REASONS.has(wpHead)) {
    const formatted = formatBlockingSummary(wpReason, wpEntry?.detail, null, preview?.allocator, reviewReasonText)
    return { outcome: 'blocked', summary: formatted.summary, title: formatted.title }
  }
  if (wpHead && DATA_MISSING_REASONS.has(wpHead)) {
    const r = resolveHumanEntryReason(wpReason)
    return {
      outcome: 'data_missing',
      summary: `資料不足，沒有檢查完：${r.text}`,
      title: `資料不足，沒有檢查完：${r.title}`,
    }
  }
  if (wpHead && UNTRIGGERED_REASONS.has(wpHead)) {
    const r = resolveHumanEntryReason(wpReason)
    return {
      outcome: 'untriggered',
      summary: `最後一次檢查時：${r.text}`,
      title: `最後一次檢查時：${r.title}`,
    }
  }

  if (exec === 'expired') return { outcome: 'untriggered', summary: '未觸發，送單期限已過', title: '未觸發，送單期限已過' }
  if (exec === 'skipped') return { outcome: 'blocked', summary: '進場條件未通過，今日略過', title: '進場條件未通過，今日略過' }
  if (exec === 'rejected') return { outcome: 'blocked', summary: '委託被拒', title: '委託被拒' }
  if (exec === 'cancelled') return { outcome: 'data_missing', summary: '資料不足，沒有檢查完：沒有當日進場檢查紀錄', title: '資料不足，沒有檢查完：沒有當日進場檢查紀錄' }
  if (status === 'near' || status === 'wait') return { outcome: 'untriggered', summary: '最後一次檢查時：尚未觸發進場訊號', title: '最後一次檢查時：尚未觸發進場訊號' }
  return { outcome: 'blocked', summary: '進場規則擋下', title: '進場規則擋下' }
}

export function buildSimRow(
  item: any,
  quote: DisplayQuote | null,
  nowMs = Date.now(),
  options: { useFinalAssessment?: boolean } = {},
): SimRow {
  const previewError = item?.execution_preview_error === true
  const preview: PendingBuyExecutionPreview | null | undefined = previewError ? null : item?.execution_preview
  const finalAssessment = preview?.daily_assessment ?? preview?.last_or15_assessment ?? preview?.or15 ?? null
  const evidence = options.useFinalAssessment
    ? { signal: finalAssessment, historical: false, conditions: { ...(finalAssessment?.conditions ?? {}) }, checkedAt: finalAssessment?.checked_at ?? null }
    : checklistEvidence(preview, nowMs)
  const signal = evidence.signal
  const daily = preview?.daily_assessment ?? signal
  const or15 = options.useFinalAssessment ? finalAssessment : (preview?.or15 ?? null)
  const conditions: Record<string, boolean | null> = { ...evidence.conditions }
  for (const key of ['ma60', 'opening_limit', 'atr_once']) {
    if (typeof conditions[key] !== 'boolean' && typeof daily?.conditions?.[key] === 'boolean') conditions[key] = daily.conditions[key] as boolean
  }
  const plan = item?.planned_allocation ?? null
  const reviewDisplay = plan
    ? resolveDailyReviewDisplay({
      originalWeight: plan.original_target_weight,
      todayWeight: plan.target_weight,
      reasons: plan.review_reasons,
    })
    : null
  conditions.plan = plan
    ? plan.target_weight > 0 && !plan.locked
    : (options.useFinalAssessment && typeof conditions.plan === 'boolean' ? conditions.plan : null)
  const fills = item?.today_fills
  const exec = String(item?.execution_status ?? '').toLowerCase()
  // Worker paperEntryTasks：L4 partially_filled 的剩餘股數每輪重跑進場檢查（keep 時續等，否則才 cancel／expire）。
  const partial = exec === 'partially_filled'
  if (fills?.shares > 0 && !partial) conditions.position = false
  // Allocator and L5 audit details remain evidence, never an enduring execution authorization.
  conditions.allocation = null; conditions.l5 = null; conditions.final = null

  const atrVeto = (or15?.atr_once ?? signal?.atr_once)?.status === 'veto'
  const conds: SimCondition[] = CONDITION_KEYS.map((key) => {
    const v = conditions[key] ?? null
    const source = ['ma60', 'opening_limit', 'atr_once'].includes(key) && typeof evidence.conditions[key] !== 'boolean' ? daily : signal
    let value = v === null ? checklistUnknownReason(key, !!signal) : ''
    const numbers = checklistNumbers(key, key === 'atr_once' && or15?.atr_once ? or15 : source ?? null)
    const bullet = v === null ? null : checklistBullet(key, key === 'atr_once' && or15?.atr_once ? or15 : source ?? null)
    if (numbers && numbers !== '等待原始檢查數值') value = numbers
    if (key === 'plan' && plan) {
      value = reviewDisplay?.changed && reviewDisplay.tradingRoomLabel
        ? `${reviewDisplay.tradingRoomLabel}${reviewDisplay.reasonText ? ` · ${reviewDisplay.reasonText}` : ''}`
        : `權重 ${(plan.target_weight * 100).toFixed(2)}% · 封存 ${evidenceTime(plan.finalized_at)}`
    }
    if (key === 'position' && fills?.shares) value = partial
      ? `已部分成交 ${Number(fills.shares).toLocaleString('en-US')} 股；剩餘股數續跑檢查`
      : `今日已成交 ${Number(fills.shares).toLocaleString('en-US')} 股`
    if (key === 'position' && partial && v !== false) {
      return { key, label: CONDITION_LABELS[key], tone: 'ok' as CondTone, value }
    }
    if (key === 'allocation' && preview?.allocator) {
      const conclusion = allocatorActionLabel(preview.allocator.action)
      value = `最近檢查 ${evidenceTime(preview.allocator.checked_at)}${conclusion ? ` · ${conclusion}` : ''} · 上限 $${preview.allocator.budget_cap?.toLocaleString('en-US') ?? '未記錄'}（送單時重查）`
    }
    if (key === 'l5' && preview?.allocator) {
      value = `最近檢查 ${evidenceTime(preview.allocator.checked_at)} · ${l5StatusLabel(preview.allocator.l5_status)}（送單時重查）`
      return { key, label: CONDITION_LABELS[key], tone: 'na' as CondTone, value, raw: preview.allocator.l5_status ?? undefined }
    }
    if (!value) value = v === true ? '通過' : v === false ? '未通過' : '尚未檢查'
    let tone: CondTone = v === true ? 'ok' : v === false ? 'warn' : 'na'
    if (key === 'ma60') tone = 'rec'
    else if (v === false && (TERMINAL_KEYS.has(key) || (key === 'atr_once' && atrVeto))) tone = 'fail'
    return { key, label: CONDITION_LABELS[key], tone, value, bullet }
  })
  const firstBlocker = conds.findIndex((c) => c.tone === 'fail' || c.tone === 'warn')

  const assessed = preview?.daily_assessment ?? or15 ?? preview?.last_or15_assessment ?? null
  const orh = pos(or15?.or_high ?? assessed?.or_high)
  const orl = pos(or15?.or_low ?? assessed?.or_low)
  const chase = pos(or15?.max_buy_price ?? assessed?.max_buy_price)
  const trigger = orh
  const vwap = pos(or15?.vwap ?? assessed?.vwap)
  const limitUp = pos(or15?.limit_up ?? assessed?.limit_up)
  const prevClose = pos(assessed?.previous_close ?? or15?.previous_close)
  const refPrice = pos(item?.ml_entry_price)

  const fallbackPostPrice = options.useFinalAssessment
    ? (pos(finalAssessment?.quote_price) ?? pos(finalAssessment?.signal_close))
    : null
  const price = quote ? pos(quote.price) : fallbackPostPrice
  const asOfMs = quote?.as_of ? Date.parse(quote.as_of) : NaN
  // 報價時間比現在還晚（裝置時鐘落後）＝時間不明，不 clamp 成 0 秒，否則 90 秒 fail-closed 失效。
  const quoteAgeSec = quote && Number.isFinite(asOfMs) && asOfMs <= nowMs ? (nowMs - asOfMs) / 1000 : null
  // fail-closed：有價格但時間缺、解析不了或在未來，也當過期，不拿來算距離。
  const stale = quote != null && price != null && (quoteAgeSec == null || quoteAgeSec > STALE_QUOTE_SEC)
  // 過期報價不是今天的（或日期不明）：它的漲跌是別天的，不上「漲跌」欄。
  const otherDayQuote = stale && (quoteAgeSec == null || twDay(asOfMs) !== twDay(nowMs))
  const reference = pos(quote?.reference_price) ?? prevClose
  const change = price != null && reference != null && !otherDayQuote ? Number((price - reference).toFixed(6)) : null
  const changePct = change != null && reference ? change / reference * 100 : null
  const basis = price ?? prevClose
  // 現價（或昨收）相對選股參考價的差：+ 表示現價比參考價高。門檻對稱：大的除以小的 −1 超過 20% 才標。
  const refGapPct = refPrice != null && basis != null ? (basis / refPrice - 1) * 100 : null
  const refFlag = refPrice != null && basis != null && Math.max(refPrice, basis) / Math.min(refPrice, basis) - 1 > REF_GAP_LIMIT
  const distancePct = price != null && trigger != null && !stale ? (price / trigger - 1) * 100 : null
  const lock = conditions.opening_limit === false || (orh != null && limitUp != null && orh >= limitUp)

  // 訊號通過後，Worker 仍會經過配置器／L4／下單風控；這些擋下寫成 last_blocker（pendingBuyExecutionPreview kind='blocker'）。
  // 擋下時間晚於訊號 → 以擋下為準：不顯示已觸發，原因用擋下的 reason。時間不明時 fail-closed 視為較晚。
  const blocker = preview?.last_blocker ?? null
  const signalPass = or15?.action === 'pass'
  const signalMs = eventMs(or15?.checked_at)
  const blockerMs = eventMs(blocker?.checked_at)
  // 用 >=：D1 created_at 只到秒；同一輪裡訊號一定先寫（paperEntryTasks 先寫 intraday_technical_decision，
  // 再跑組合閘門 portfolio_risk_halt／P8／P9…），跨輪至少隔一個 cron 週期，所以同秒的擋下必是同輪、較晚的那筆。
  const blockedAfterSignal = signalPass && exec !== 'submitted' && !!blocker?.reason
    && Number.isFinite(blockerMs) && (!Number.isFinite(signalMs) || blockerMs >= signalMs)
  const reason = String((blockedAfterSignal ? blocker?.reason : or15?.reason) ?? blocker?.reason ?? '')
  let status: RowStatus
  if (exec === 'filled' || (fills?.shares > 0 && !partial)) status = 'filled'
  else if (TERMINAL_EXECUTION.has(exec) || TERMINAL_REASONS.has(reason) || lock || atrVeto || conditions.plan === false) status = 'stop'
  // OR15 pass：Worker 同一輪就往配置／送單走，不必等 submitted 才算已觸發。
  else if (exec === 'submitted' || (signalPass && !blockedAfterSignal)) status = 'trig'
  else if (distancePct != null && distancePct < 0 && distancePct >= -NEAR_PCT) status = 'near'
  else status = 'wait'

  // 已成交後「未持有」必然不成立；那是成交的結果，不是卡住的關卡，不標成未通過。
  if (status === 'filled') {
    const i = CONDITION_KEYS.indexOf('position')
    if (conds[i].tone === 'fail') conds[i] = { ...conds[i], tone: 'ok', value: fills?.shares ? `成交前通過；${conds[i].value}` : '成交前通過' }
  }
  const trade = buildPendingBuyTradeView(item ?? {})
  const allocatorAction = preview?.allocator?.action
  // 部分成交後當日終止（擋下屬終態、漲停鎖死等）：剩餘股數不再買，但已成交的部分是事實，不寫成「今日不進場」。
  const partialStopped = partial && fills?.shares > 0 && status === 'stop'
  const partialStopText = partialStopped ? `已部分成交 ${Number(fills.shares).toLocaleString('en-US')} 股・今日不再加碼` : null
  const fill = fills?.shares > 0 ? { shares: Number(fills.shares), avgPrice: pos(fills.average_price), at: fills.last_fill_at ?? null } : null
  const diagnosis = buildPostmarketDiagnosis({
    exec,
    previewError,
    status,
    partial,
    fill,
    blockedAfterSignal,
    preview,
    finalAssessment,
    conditions,
    lock,
    atrVeto,
    reviewReasonText: reviewDisplay?.reasonText ?? null,
    watchPoints: item?.watch_points,
  })
  return {
    symbol: String(item?.symbol ?? ''),
    name: String(item?.name ?? ''),
    status,
    price,
    quoteAsOf: quote?.as_of ?? null,
    quoteAgeSec,
    stale,
    change,
    changePct,
    prevClose,
    refPrice,
    refGapPct,
    refFlag,
    orh,
    orl,
    chase,
    vwap,
    limitUp,
    distancePct,
    trigger,
    blockedAfterSignal,
    partial,
    partialRemaining: formatPartialFillRemaining(item?.watch_points),
    executionBadge: formatPendingBuyExecutionBadge(item ?? {}),
    statusText: partialStopped ? '部分成交・不再加碼' : null,
    riskSkip: Array.isArray(item?.watch_points) && item.watch_points.some((point: unknown) => typeof point === 'string' && point.startsWith('alpha_risk_overlay:skip=true')),
    lock,
    conditions: conds,
    // 已成交的列不再標「第一個卡住的關卡」（成交後「未持有」必然不通過，標了會誤導）。
    firstBlocker: status === 'filled' ? -1 : firstBlocker,
    // 不認得的代碼不轉成英文片語顯示；畫面寫通用句，原碼在 reasonCode（tooltip）。
    blockerText: previewError
      ? '原因讀取失敗'
      : partialStopText
        ? (reason ? `${partialStopText}（${humanEntryReason(reason, '進場條件未通過')}）` : partialStopText)
        : reason === 'l4_target_zeroed_by_daily_review' && reviewDisplay?.reasonText
          ? `${humanEntryReason(reason, '當日風控覆核將目標改為 0%')}：${reviewDisplay.reasonText}`
        : reason ? humanEntryReason(reason, status === 'stop' || blockedAfterSignal ? '今日進場條件未通過' : '進場條件檢查中')
        : trade.gateReason ?? (allocatorAction === 'buy' || allocatorAction === 'add' ? 'L4 配置可買，等待進場條件' : null),
    reasonCode: reason || null,
    weight: plan ? plan.target_weight : null,
    originalWeight: reviewDisplay?.originalWeight ?? (plan ? plan.target_weight : null),
    reviewChanged: Boolean(reviewDisplay?.changed),
    reviewWeightLabel: reviewDisplay?.tradingRoomLabel ?? null,
    reviewReasons: reviewDisplay?.reasons ?? [],
    reviewReasonText: reviewDisplay?.reasonText ?? null,
    allocValue: trade.targetValue,
    estimatedShares: refFlag ? null : trade.estimatedShares,
    finalizedAt: plan?.finalized_at ?? null,
    fill,
    checkedAt: trade.checkedAt,
    completed: false,
    previewError,
    postOutcomeValue: diagnosis.outcome,
    postSummary: diagnosis.summary,
    postReasonTitle: diagnosis.title,
  }
}

const COMPLETED_TEXT: Record<string, string> = {
  filled: '已成交',
  cancelled: '資料不足，沒有檢查完：沒有當日進場檢查紀錄',
  skipped: '進場條件未通過，今日略過',
  expired: '未觸發，送單期限已過',
  rejected: '委託被拒',
}

/** 已結束（成交／取消／略過／過期／拒絕）的待買紀錄：保留最後一次完整檢查的關卡格子、價格梯與未買原因。 */
export function buildCompletedRow(item: any, quote: DisplayQuote | null = null, nowMs = Date.now()): SimRow {
  const exec = String(item?.execution_status ?? '').toLowerCase()
  const row = buildSimRow(item, quote, nowMs, { useFinalAssessment: true })
  const filled = exec === 'filled' || (row.fill != null && !row.partial)
  return {
    ...row,
    status: filled ? 'filled' : 'stop',
    reasonCode: row.reasonCode ?? (exec || null),
    blockerText: row.previewError ? '原因讀取失敗' : (row.postSummary ?? COMPLETED_TEXT[exec] ?? '已結束'),
    firstBlocker: -1,
    completed: true,
    postOutcomeValue: filled ? 'filled' : row.postOutcomeValue,
  }
}

/** 盤後結果分類：看當天最後的原因（未觸發／規則擋下／資料不足／已成交／委託未成交）。 */
export type PostOutcome = 'filled' | 'trig' | 'untriggered' | 'blocked' | 'data_missing'
export const POST_OUTCOME_LABEL: Record<PostOutcome, string> = {
  filled: '已成交',
  trig: '委託未成交',
  untriggered: '未觸發',
  blocked: '規則擋下',
  data_missing: '資料不足',
}
export function postOutcome(row: SimRow): PostOutcome {
  if (row.status === 'filled' || (row.partial && row.fill)) return 'filled'
  if (row.previewError) return 'data_missing'
  if (row.status === 'trig') return 'trig'
  if (row.postOutcomeValue) return row.postOutcomeValue
  // 訊號通過後被風控／配置擋下：不是沒觸發，是規則擋下。
  if (row.blockedAfterSignal) return 'blocked'
  if (row.status === 'near' || row.status === 'wait') return 'untriggered'
  // 時窗結束、從未觸發（含已結束列的 expired）＝未觸發；只有規則判定才算規則擋下。
  if (row.completed && row.reasonCode === 'expired') return 'untriggered'
  if (row.reasonCode && UNTRIGGERED_REASONS.has(row.reasonCode)) return 'untriggered'
  if (row.reasonCode && DATA_MISSING_REASONS.has(row.reasonCode)) return 'data_missing'
  return 'blocked'
}

export function sortRows(rows: SimRow[]): SimRow[] {
  return [...rows].sort((a, b) => {
    const s = ROW_STATUS_ORDER.indexOf(a.status) - ROW_STATUS_ORDER.indexOf(b.status)
    if (s) return s
    const da = a.distancePct == null ? -Infinity : a.distancePct
    const db = b.distancePct == null ? -Infinity : b.distancePct
    if (da !== db) return db - da
    return (b.weight ?? 0) - (a.weight ?? 0)
  })
}

export function countByStatus(rows: SimRow[]): Record<RowStatus, number> {
  const out: Record<RowStatus, number> = { filled: 0, trig: 0, near: 0, wait: 0, stop: 0 }
  for (const row of rows) out[row.status] += 1
  return out
}

/** 0050 昨收對 MA60（R2b 起僅記錄、不擋單）。取任一列已記錄的數值。 */
export function marketTrend(items: any[]): { ratioPct: number; close: number; ma60: number } | null {
  for (const item of items) {
    const p = item?.execution_preview
    for (const s of [p?.daily_assessment, p?.or15, p?.last_or15_assessment]) {
      const close = pos(s?.benchmark_previous_close)
      const ma60 = pos(s?.ma60)
      if (close != null && ma60 != null) return { ratioPct: (close / ma60 - 1) * 100, close, ma60 }
    }
  }
  return null
}

// ─── 明細卡去重 ──────────────────────────────────────────────────────────────
/** 明細卡數值格裡可能和進場條件重複的欄位。 */
export type DetailDuplicateField = 'orh' | 'chase' | 'vwap' | 'limitUp' | 'weight' | 'finalizedAt'

/**
 * 條件裡「門檻」那段的價格：bullet 條件（觸 ORH、≥VWAP）用 bullet.threshold；其他取「標籤 $數字」。
 * 只比門檻，不拿整段文字比，避免「檢查價」剛好等於門檻、或門檻寫「未記錄」時誤判。尚未檢查的條件畫面只列名稱，回 null。
 */
export function conditionThresholdPrice(c: SimCondition | undefined, label: string): number | null {
  if (!c || c.tone === 'na') return null
  if (c.bullet && (c.key === 'or_touch' || c.key === 'vwap')) {
    const t = Number(c.bullet.threshold)
    return Number.isFinite(t) ? t : null
  }
  const m = c.value.match(new RegExp(`${label} \\$(\\d+(?:\\.\\d+)?)`))
  return m ? Number(m[1]) : null
}

const DETAIL_PRICE_SOURCES: Record<'orh' | 'chase' | 'vwap' | 'limitUp', Array<[key: string, label: string]>> = {
  orh: [['opening_limit', 'ORH'], ['or_touch', 'ORH']],
  chase: [['chase', '上限']],
  vwap: [['vwap', 'VWAP']],
  limitUp: [['opening_limit', '漲停'], ['buy_limit', '漲停']],
}

/**
 * 明細卡數值格要省略的欄位：進場條件已寫出同一個數字（兩位小數相同）才省略，其餘照列。
 */
export function detailDuplicates(row: SimRow): Set<DetailDuplicateField> {
  const out = new Set<DetailDuplicateField>()
  const cond = (key: string) => row.conditions[CONDITION_KEYS.indexOf(key)]
  for (const field of ['orh', 'chase', 'vwap', 'limitUp'] as const) {
    const value = row[field]
    if (value == null) continue
    if (DETAIL_PRICE_SOURCES[field].some(([key, label]) => conditionThresholdPrice(cond(key), label)?.toFixed(2) === value.toFixed(2))) out.add(field)
  }
  const plan = cond('plan')
  if (plan && plan.tone !== 'na') {
    if (row.weight != null && plan.value.includes(`權重 ${(row.weight * 100).toFixed(2)}%`)) out.add('weight')
    if (row.finalizedAt && plan.value.includes('封存')) out.add('finalizedAt')
  }
  return out
}

// ─── 大盤三格（加權／櫃買／台指期）────────────────────────────────────────────
export type MarketTickerKey = 'taiex' | 'otc' | 'txf'
export interface DisplayMarketTicker { price: number; change: number | null; change_pct: number | null; as_of: string; code?: string | null }
export type DisplayMarket = Partial<Record<MarketTickerKey, DisplayMarketTicker | null>>
export interface MarketTickerCell {
  key: MarketTickerKey
  label: string
  price: number | null
  change: number | null
  changePct: number | null
  /** 價格小數位：指數 2 位、台指期 0 位。 */
  digits: number
  ageSec: number | null
  stale: boolean
  title: string
}

const MARKET_TICKERS: { key: MarketTickerKey; label: string; name: string; digits: number }[] = [
  { key: 'taiex', label: '加權', name: '加權指數', digits: 2 },
  { key: 'otc', label: '櫃買', name: '櫃買指數', digits: 2 },
  { key: 'txf', label: '台指期', name: '台指期近月', digits: 0 },
]

/**
 * 交易室 KPI 列的大盤三格。只做顯示：沒資料（盤外、proxy 尚未訂到、帳號沒有期貨行情權限）回「—」並在 title 說明；
 * 超過 STALE_QUOTE_SEC（90 秒）標舊。
 */
export function buildMarketTickers(market: DisplayMarket | null | undefined, nowMs: number): MarketTickerCell[] {
  return MARKET_TICKERS.map(({ key, label, name, digits }) => {
    const item = market?.[key]
    const price = item && Number.isFinite(item.price) && item.price > 0 ? item.price : null
    const asOf = item ? Date.parse(item.as_of) : NaN
    if (price == null || !Number.isFinite(asOf)) {
      const why = key === 'txf' ? '盤外、行情尚未訂閱，或帳號沒有期貨行情權限' : '盤外或行情尚未訂閱'
      return { key, label, price: null, change: null, changePct: null, digits, ageSec: null, stale: false, title: `${name}：目前沒有即時值（${why}）` }
    }
    const ageSec = Math.max(0, (nowMs - asOf) / 1000)
    const stale = ageSec > STALE_QUOTE_SEC
    const change = item?.change != null && Number.isFinite(item.change) ? item.change : null
    const changePct = item?.change_pct != null && Number.isFinite(item.change_pct) ? item.change_pct : null
    const code = item?.code ? ` ${item.code}` : ''
    return {
      key, label, price, change, changePct, digits, ageSec, stale,
      title: `${name}${code}：最新一筆 ${formatQuoteAge(ageSec)} 前${stale ? `，超過 ${STALE_QUOTE_SEC} 秒標「舊」` : ''}；僅顯示，不參與下單`,
    }
  })
}
