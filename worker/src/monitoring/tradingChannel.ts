/** /v1/trading/channel-health (#800-C, Card #809, #836): read-only status strip for shioaji-proxy /health.
 * Reads SHIOAJI_PROXY_URL and optional SHIOAJI_PROXY_HEALTH_TOKEN from env (never hardcoded, never returned or logged).
 * Off-hours (outside Taiwan 08:30–13:30 on trading days) returns market_closed without waking the scale-to-zero Cloud Run
 * proxy, unless the caller explicitly passes ?probe=1 (used for on-demand operator readback, never by Grafana polling).
 * Note: shioaji-proxy /health returns HTTP 200 with a stripped payload (omitting connected/quote_session_up/process_poisoned)
 * when Bearer auth fails, so this reader treats both HTTP 401/403 and stripped payloads as auth_error.
 * Certificate expiry is intentionally omitted (no field in shioaji-proxy; tracked on a separate proxy card). */
import { resolveTwEquitySessionPhase } from '../lib/twEquityMarketContract'
import { isoStamp } from './chain'
import { TW_OFFSET_MS, twDate, type MonitoringEnv } from './env'
import { isTradingDay } from './tradingDay'

export const PROXY_HEALTH_TIMEOUT_MS = 5_000

export type ChannelIo = { fetch: typeof fetch }

export type ChannelOverallStatus =
  | 'healthy'
  | 'degraded'
  | 'unhealthy'
  | 'unconfigured'
  | 'market_closed'
  | 'auth_error'
  | 'unreachable'

export type ChannelTileTone = 'ok' | 'warn' | 'bad' | 'idle'
export type ChannelTileId = 'connection' | 'quote_session' | 'poisoned' | 'simtrade' | 'orderbook'

export type ChannelTileRow = {
  id: ChannelTileId
  label: string
  tone: ChannelTileTone
  value: string
  tip_status: string
  tip_note: string
  tip_meta: string
}

export type TradingChannelHealthReport = {
  status: ChannelOverallStatus
  reason_code: string | null
  reason_brief: string
  configured: boolean
  probed: boolean
  missing: string[]
  market_window: {
    open: boolean
    reason: string
    tw_date: string
  }
  proxy_status: string | null
  connected: boolean | null
  quote_session: {
    up: boolean | null
    event_code: number | null
    event_at: string | null
    subscribed_count: number | null
    bidask_subscribed_count: number | null
  }
  poisoned: {
    active: boolean | null
    reason_brief: string | null
    poisoned_at: string | null
  }
  simtrade: {
    active: boolean | null
    active_symbols: number | null
    bidask_symbols: number | null
    excluded_board_lot: number | null
    excluded_odd_lot: number | null
  }
  orderbook: {
    market_hours: boolean | null
    watch_count: number | null
    watch_capacity: number | null
    fresh_bidasks: number | null
    stale_bidasks: number | null
    waiting_bidasks: number | null
    deferred_bidasks: number | null
  }
  watchdog_alive: boolean | null
  subscription_healthy: boolean | null
  execution_ready: boolean | null
  session_epoch: number | null
  reconnect_count: number | null
  last_reconnect_at: string | null
  checked_at: string
  rows: ChannelTileRow[]
}

const TILE_SPECS: ReadonlyArray<{ id: ChannelTileId; label: string }> = [
  { id: 'connection', label: '券商連線' },
  { id: 'quote_session', label: '報價連線' },
  { id: 'poisoned', label: '毒化狀態' },
  { id: 'simtrade', label: '試撮狀態' },
  { id: 'orderbook', label: '五檔新鮮度' },
]

const KNOWN_PROXY_STATUSES = new Set(['ok', 'reconnecting', 'disconnected', 'poisoned'])

const PROXY_STATUS_WORDS: Record<string, string> = {
  ok: '正常',
  reconnecting: '重連中',
  disconnected: '已斷線',
  poisoned: '已毒化',
}

function twHmFromMs(ms: number): string {
  return new Date(ms + TW_OFFSET_MS).toISOString().slice(11, 16)
}

function twHmFromIso(iso: string | null): string | null {
  if (!iso) return null
  const ms = Date.parse(iso)
  return Number.isFinite(ms) ? twHmFromMs(ms) : null
}

function boolOrNull(value: unknown): boolean | null {
  return typeof value === 'boolean' ? value : null
}

function intOrNull(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? Math.trunc(value) : null
}

function isoOrNull(value: unknown): string | null {
  const stamped = isoStamp(value)
  return typeof stamped === 'string' && stamped.length > 0 ? stamped : null
}

function safeProxyStatus(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const trimmed = value.trim().toLowerCase()
  return KNOWN_PROXY_STATUSES.has(trimmed) ? trimmed : null
}

/** Map known shioaji-proxy poison reasons to safe zh-TW words; never echo URLs, tokens or tracebacks. */
export function sanitizeProxyReason(value: unknown): string | null {
  if (typeof value !== 'string') return null
  const trimmed = value.trim()
  if (!trimmed) return null
  if (/^broker_query_timeout\b/i.test(trimmed)) return '券商查詢逾時'
  if (/^streaming_control_timeout\b/i.test(trimmed)) return '串流控制逾時'
  if (/^quote_session/i.test(trimmed)) return '報價連線異常'
  if (/^watchdog/i.test(trimmed)) return '監看執行緒異常'
  if (/bearer\s+\S+|https?:\/\/|token|secret|password|authorization/i.test(trimmed)) {
    return '行程已毒化（細節見 proxy log）'
  }
  return '行程已毒化（細節見 proxy log）'
}

/** Validate and normalize SHIOAJI_PROXY_URL (must be https:// without credentials, query, or fragment). */
export function normalizeProxyHealthUrl(rawUrl: string | undefined): string | null {
  const trimmed = String(rawUrl ?? '').trim()
  if (!trimmed) return null
  let parsed: URL
  try {
    parsed = new URL(trimmed)
  } catch {
    return null
  }
  if (parsed.protocol !== 'https:' || !parsed.hostname) return null
  if (parsed.username || parsed.password || parsed.search || parsed.hash) return null
  const basePath = parsed.pathname.replace(/\/+$/, '')
  return `${parsed.origin}${basePath}/health`
}

function isTimeoutError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false
  const name = String((error as { name?: unknown }).name ?? '')
  return name === 'TimeoutError' || name === 'AbortError'
}

function emptyTelemetry() {
  return {
    proxy_status: null,
    connected: null,
    quote_session: {
      up: null,
      event_code: null,
      event_at: null,
      subscribed_count: null,
      bidask_subscribed_count: null,
    },
    poisoned: {
      active: null,
      reason_brief: null,
      poisoned_at: null,
    },
    simtrade: {
      active: null,
      active_symbols: null,
      bidask_symbols: null,
      excluded_board_lot: null,
      excluded_odd_lot: null,
    },
    orderbook: {
      market_hours: null,
      watch_count: null,
      watch_capacity: null,
      fresh_bidasks: null,
      stale_bidasks: null,
      waiting_bidasks: null,
      deferred_bidasks: null,
    },
    watchdog_alive: null,
    subscription_healthy: null,
    execution_ready: null,
    session_epoch: null,
    reconnect_count: null,
    last_reconnect_at: null,
  }
}

function uniformRows(tone: ChannelTileTone, value: string, tipStatus: string, tipNote: string, tipMeta: string): ChannelTileRow[] {
  return TILE_SPECS.map(({ id, label }) => ({
    id,
    label,
    tone,
    value,
    tip_status: tipStatus,
    tip_note: tipNote,
    tip_meta: tipMeta,
  }))
}

async function resolveMarketWindow(env: MonitoringEnv, nowMs: number): Promise<{ open: boolean; reason: string; tw_date: string }> {
  const today = twDate(nowMs)
  const phase = resolveTwEquitySessionPhase(new Date(nowMs))
  let trading = false
  if (env.KV && typeof env.KV.get === 'function') {
    trading = await isTradingDay(env, today)
  } else {
    const dow = new Date(`${today}T12:00:00+08:00`).getUTCDay()
    trading = dow !== 0 && dow !== 6
  }
  if (!trading) return { open: false, reason: 'closed_day', tw_date: today }
  if (phase === 'closed') return { open: false, reason: 'closed_phase', tw_date: today }
  return { open: true, reason: phase, tw_date: today }
}

export async function tradingChannelHealthReport(
  env: MonitoringEnv,
  nowMs: number,
  io: ChannelIo,
  options: { forceProbe?: boolean } = {},
): Promise<TradingChannelHealthReport> {
  const checkedAt = new Date(nowMs).toISOString()
  const twClock = twHmFromMs(nowMs)
  const marketWindow = await resolveMarketWindow(env, nowMs)

  const rawUrl = String(env.SHIOAJI_PROXY_URL ?? '').trim()
  const token = String(env.SHIOAJI_PROXY_HEALTH_TOKEN ?? '').trim()
  const missing: string[] = []
  if (!rawUrl) missing.push('SHIOAJI_PROXY_URL')
  if (!token) missing.push('SHIOAJI_PROXY_HEALTH_TOKEN')

  if (missing.length > 0) {
    const brief = '尚未設定 proxy 連線位址或健康讀取金鑰'
    return {
      status: 'unconfigured',
      reason_code: 'missing_config',
      reason_brief: brief,
      configured: false,
      probed: false,
      missing,
      market_window: marketWindow,
      ...emptyTelemetry(),
      checked_at: checkedAt,
      rows: uniformRows('idle', '未設定', '未設定', brief, '待設定監控 Worker secret 後自動啟用'),
    }
  }

  const healthUrl = normalizeProxyHealthUrl(rawUrl)
  if (!healthUrl) {
    const brief = 'proxy 連線位址格式無效（需為 HTTPS）'
    return {
      status: 'unconfigured',
      reason_code: 'invalid_proxy_url',
      reason_brief: brief,
      configured: false,
      probed: false,
      missing: [],
      market_window: marketWindow,
      ...emptyTelemetry(),
      checked_at: checkedAt,
      rows: uniformRows('idle', '設定無效', '未設定・位址無效', brief, '請檢查監控 Worker proxy 位址設定'),
    }
  }

  if (!marketWindow.open && !options.forceProbe) {
    const brief = marketWindow.reason === 'closed_day'
      ? '今日休市，未喚醒 proxy'
      : '非交易時段（台灣時間 08:30–13:30 啟動），未喚醒 proxy'
    return {
      status: 'market_closed',
      reason_code: marketWindow.reason,
      reason_brief: brief,
      configured: true,
      probed: false,
      missing: [],
      market_window: marketWindow,
      ...emptyTelemetry(),
      checked_at: checkedAt,
      rows: uniformRows('idle', '非盤中', '非盤中・未喚醒 proxy', brief, `檢查 ${twClock}｜交易時段自動監看`),
    }
  }

  let response: Response
  try {
    response = await io.fetch(healthUrl, {
      method: 'GET',
      headers: {
        accept: 'application/json',
        'user-agent': 'stockvision-monitoring',
        authorization: `Bearer ${token}`,
      },
      signal: AbortSignal.timeout(PROXY_HEALTH_TIMEOUT_MS),
    })
  } catch (error) {
    const timedOut = isTimeoutError(error)
    const reasonCode = timedOut ? 'timeout' : 'network_error'
    const brief = timedOut ? 'Proxy 健康檢查逾時（超過 5 秒）' : '無法連線至 proxy 健康端點'
    const tileValue = timedOut ? '逾時' : '無法連線'
    return {
      status: 'unreachable',
      reason_code: reasonCode,
      reason_brief: brief,
      configured: true,
      probed: true,
      missing: [],
      market_window: marketWindow,
      ...emptyTelemetry(),
      checked_at: checkedAt,
      rows: uniformRows('bad', tileValue, `異常・${tileValue}`, brief, `檢查 ${twClock}｜請確認 Cloud Run proxy 狀態`),
    }
  }

  if (response.status === 401 || response.status === 403) {
    const brief = `Proxy 驗證失敗（HTTP ${response.status}），請確認健康讀取金鑰`
    return {
      status: 'auth_error',
      reason_code: `http_${response.status}`,
      reason_brief: brief,
      configured: true,
      probed: true,
      missing: [],
      market_window: marketWindow,
      ...emptyTelemetry(),
      checked_at: checkedAt,
      rows: uniformRows('warn', '驗證失敗', '注意・驗證失敗', brief, `檢查 ${twClock}｜請核對監控與 proxy 金鑰`),
    }
  }

  if (!response.ok) {
    const brief = `Proxy 回傳 HTTP ${response.status}`
    return {
      status: 'unreachable',
      reason_code: `http_${response.status}`,
      reason_brief: brief,
      configured: true,
      probed: true,
      missing: [],
      market_window: marketWindow,
      ...emptyTelemetry(),
      checked_at: checkedAt,
      rows: uniformRows('bad', `HTTP ${response.status}`, `異常・HTTP ${response.status}`, brief, `檢查 ${twClock}｜請確認 Cloud Run proxy 狀態`),
    }
  }

  let parsed: unknown
  try {
    parsed = await response.json()
  } catch {
    const brief = 'Proxy 回傳非 JSON 格式'
    return {
      status: 'unreachable',
      reason_code: 'invalid_json',
      reason_brief: brief,
      configured: true,
      probed: true,
      missing: [],
      market_window: marketWindow,
      ...emptyTelemetry(),
      checked_at: checkedAt,
      rows: uniformRows('bad', '回應異常', '異常・回應無法解析', brief, `檢查 ${twClock}｜請確認 proxy /health 回應`),
    }
  }

  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    const brief = 'Proxy 回應格式異常'
    return {
      status: 'unreachable',
      reason_code: 'invalid_payload',
      reason_brief: brief,
      configured: true,
      probed: true,
      missing: [],
      market_window: marketWindow,
      ...emptyTelemetry(),
      checked_at: checkedAt,
      rows: uniformRows('bad', '回應異常', '異常・回應格式錯誤', brief, `檢查 ${twClock}｜請確認 proxy /health 回應`),
    }
  }

  const body = parsed as Record<string, unknown>
  const proxyStatus = safeProxyStatus(body.status)

  if (
    typeof body.connected !== 'boolean'
    || typeof body.quote_session_up !== 'boolean'
    || typeof body.process_poisoned !== 'boolean'
  ) {
    if (body.service === 'shioaji-proxy' && typeof body.status === 'string') {
      const brief = 'Proxy 拒絕健康讀取金鑰（僅回傳精簡公開狀態），請確認金鑰一致'
      return {
        status: 'auth_error',
        reason_code: 'token_rejected',
        reason_brief: brief,
        configured: true,
        probed: true,
        missing: [],
        market_window: marketWindow,
        ...emptyTelemetry(),
        proxy_status: proxyStatus,
        checked_at: checkedAt,
        rows: uniformRows('warn', '驗證失敗', '注意・金鑰未通過', brief, `檢查 ${twClock}｜公開狀態：${proxyStatus ? PROXY_STATUS_WORDS[proxyStatus] : '未知'}`),
      }
    }
    const brief = 'Proxy 健康回應缺少必要狀態欄位'
    return {
      status: 'unreachable',
      reason_code: 'invalid_payload',
      reason_brief: brief,
      configured: true,
      probed: true,
      missing: [],
      market_window: marketWindow,
      ...emptyTelemetry(),
      proxy_status: proxyStatus,
      checked_at: checkedAt,
      rows: uniformRows('bad', '回應異常', '異常・缺少必要欄位', brief, `檢查 ${twClock}｜請確認 proxy /health schema`),
    }
  }

  const connected = body.connected
  const quoteSessionUp = body.quote_session_up
  const processPoisoned = body.process_poisoned
  const quoteEventCode = intOrNull(body.quote_session_event_code)
  const quoteEventAt = isoOrNull(body.quote_session_event_at)
  const subscribedCount = intOrNull(body.subscribed_count)
  const bidaskSubscribedCount = intOrNull(body.bidask_subscribed_count)
  const poisonReasonBrief = sanitizeProxyReason(body.process_poison_reason)
  const poisonedAt = isoOrNull(body.process_poisoned_at)

  const simtradeActiveSymbols = intOrNull(body.simtrade_active_symbols) ?? 0
  const simtradeBidaskSymbols = intOrNull(body.simtrade_bidask_symbols) ?? 0
  const excludedTotals = (body.simtrade_bidasks_excluded_total && typeof body.simtrade_bidasks_excluded_total === 'object'
    && !Array.isArray(body.simtrade_bidasks_excluded_total))
    ? body.simtrade_bidasks_excluded_total as Record<string, unknown>
    : null
  const excludedBoardLot = intOrNull(excludedTotals?.board_lot) ?? 0
  const excludedOddLot = intOrNull(excludedTotals?.odd_lot) ?? 0

  const ob = (body.orderbook_watch && typeof body.orderbook_watch === 'object' && !Array.isArray(body.orderbook_watch))
    ? body.orderbook_watch as Record<string, unknown>
    : null
  const obMarketHours = boolOrNull(ob?.market_hours) ?? boolOrNull(body.market_hours)
  const watchCount = intOrNull(ob?.watch_count)
  const watchCapacity = intOrNull(ob?.watch_capacity)
  const freshBidasks = intOrNull(ob?.fresh_bidasks)
  const staleBidasks = intOrNull(ob?.stale_bidasks)
  const waitingBidasks = intOrNull(ob?.waiting_bidasks)
  const deferredBidasks = intOrNull(ob?.deferred_bidasks)

  const watchdogAlive = boolOrNull(body.watchdog_alive)
  const subscriptionHealthy = boolOrNull(body.subscription_healthy)
  const executionReady = boolOrNull(body.execution_ready)
  const sessionEpoch = intOrNull(body.session_epoch)
  const reconnectCount = intOrNull(body.reconnect_count)
  const lastReconnectAt = isoOrNull(body.last_reconnect_at)

  let status: ChannelOverallStatus = 'healthy'
  let reasonCode: string | null = null
  let reasonBrief = simtradeActiveSymbols > 0 ? `交易通道正常（目前 ${simtradeActiveSymbols} 檔試撮）` : '交易通道正常'

  if (processPoisoned) {
    status = 'unhealthy'
    reasonCode = 'process_poisoned'
    reasonBrief = poisonReasonBrief ? `Proxy 行程已毒化：${poisonReasonBrief}` : 'Proxy 行程已毒化'
  } else if (!connected) {
    status = 'unhealthy'
    reasonCode = 'disconnected'
    reasonBrief = '券商連線已中斷'
  } else if (!quoteSessionUp) {
    status = 'degraded'
    reasonCode = 'quote_session_down'
    reasonBrief = '報價連線中斷或重連中'
  } else if (watchdogAlive === false) {
    status = 'degraded'
    reasonCode = 'watchdog_dead'
    reasonBrief = 'Proxy 監看執行緒未運作'
  } else if (obMarketHours === true && (staleBidasks ?? 0) > 0) {
    status = 'degraded'
    reasonCode = 'orderbook_stale'
    reasonBrief = `盤中五檔有 ${staleBidasks} 檔過期`
  }

  const lastReconnectHm = twHmFromIso(lastReconnectAt)
  const quoteEventHm = twHmFromIso(quoteEventAt)
  const poisonedHm = twHmFromIso(poisonedAt)

  const connectionRow: ChannelTileRow = {
    id: 'connection',
    label: '券商連線',
    tone: connected ? 'ok' : 'bad',
    value: connected ? '已連線' : '已斷線',
    tip_status: connected ? '正常・已連線' : '異常・已斷線',
    tip_note: `Session #${sessionEpoch ?? '—'}｜重連 ${reconnectCount ?? 0} 次${lastReconnectHm ? `｜最近 ${lastReconnectHm}` : ''}`,
    tip_meta: `檢查 ${twClock}｜${executionReady === true ? '執行就緒' : executionReady === false ? '尚未就緒' : '就緒狀態未回報'}`,
  }

  const quoteTone: ChannelTileTone = quoteSessionUp ? 'ok' : connected ? 'warn' : 'bad'
  const quoteValue = quoteSessionUp ? '正常' : connected ? '重連中' : '中斷'
  const quoteRow: ChannelTileRow = {
    id: 'quote_session',
    label: '報價連線',
    tone: quoteTone,
    value: quoteValue,
    tip_status: quoteSessionUp ? '正常・報價運作中' : connected ? '注意・報價重連中' : '異常・報價中斷',
    tip_note: `訂閱 ${subscribedCount ?? '—'} 檔｜五檔 ${bidaskSubscribedCount ?? '—'} 檔`,
    tip_meta: `事件碼 ${quoteEventCode ?? '—'}${quoteEventHm ? `｜${quoteEventHm}` : ''}｜監看 ${watchdogAlive === true ? '正常' : watchdogAlive === false ? '停止' : '—'}`,
  }

  const poisonedRow: ChannelTileRow = {
    id: 'poisoned',
    label: '毒化狀態',
    tone: processPoisoned ? 'bad' : 'ok',
    value: processPoisoned ? '已毒化' : '正常',
    tip_status: processPoisoned ? '異常・行程已毒化' : '正常・無毒化',
    tip_note: processPoisoned ? (poisonReasonBrief ?? '行程已標記毒化，等待重啟') : '行程與券商查詢正常，無毒化標記',
    tip_meta: processPoisoned && poisonedHm
      ? `毒化時間 ${poisonedHm}｜檢查 ${twClock}`
      : `檢查 ${twClock}｜Proxy 狀態 ${proxyStatus ? PROXY_STATUS_WORDS[proxyStatus] : '—'}`,
  }

  const simtradeRow: ChannelTileRow = {
    id: 'simtrade',
    label: '試撮狀態',
    tone: simtradeActiveSymbols > 0 ? 'warn' : 'ok',
    value: simtradeActiveSymbols > 0 ? `試撮 ${simtradeActiveSymbols} 檔` : '無試撮',
    tip_status: simtradeActiveSymbols > 0 ? '注意・偵測到試撮報價' : '正常・無活躍試撮',
    tip_note: `活躍試撮 ${simtradeActiveSymbols} 檔｜累計排除涉及 ${simtradeBidaskSymbols} 檔`,
    tip_meta: `已排除五檔：整股 ${excludedBoardLot} 筆｜零股 ${excludedOddLot} 筆`,
  }

  let obTone: ChannelTileTone = 'idle'
  let obValue = '無資料'
  if (watchCount != null) {
    if (obMarketHours === false) {
      obTone = 'idle'
      obValue = watchCount > 0 ? `待開盤 ${watchCount} 檔` : '非盤中'
    } else if (watchCount === 0) {
      obTone = 'ok'
      obValue = '無監看'
    } else if ((staleBidasks ?? 0) > 0) {
      obTone = 'warn'
      obValue = `過期 ${staleBidasks}／${watchCount}`
    } else if ((freshBidasks ?? 0) === 0 && (waitingBidasks ?? 0) > 0) {
      obTone = 'warn'
      obValue = `等待 ${waitingBidasks}／${watchCount}`
    } else {
      obTone = 'ok'
      obValue = `新鮮 ${freshBidasks ?? 0}／${watchCount}`
    }
  }
  const obStatusPrefix = obTone === 'ok' ? '正常' : obTone === 'warn' ? '注意' : '待命'
  const orderbookRow: ChannelTileRow = {
    id: 'orderbook',
    label: '五檔新鮮度',
    tone: obTone,
    value: obValue,
    tip_status: `${obStatusPrefix}・${obValue}`,
    tip_note: `監看 ${watchCount ?? '—'}／${watchCapacity ?? '—'} 檔｜新鮮 ${freshBidasks ?? '—'}・過期 ${staleBidasks ?? '—'}・等待 ${waitingBidasks ?? '—'}`,
    tip_meta: `訂閱健康 ${subscriptionHealthy === true ? '是' : subscriptionHealthy === false ? '否' : '—'}｜執行就緒 ${executionReady === true ? '是' : executionReady === false ? '否' : '—'}`,
  }

  return {
    status,
    reason_code: reasonCode,
    reason_brief: reasonBrief,
    configured: true,
    probed: true,
    missing: [],
    market_window: marketWindow,
    proxy_status: proxyStatus,
    connected,
    quote_session: {
      up: quoteSessionUp,
      event_code: quoteEventCode,
      event_at: quoteEventAt,
      subscribed_count: subscribedCount,
      bidask_subscribed_count: bidaskSubscribedCount,
    },
    poisoned: {
      active: processPoisoned,
      reason_brief: poisonReasonBrief,
      poisoned_at: poisonedAt,
    },
    simtrade: {
      active: simtradeActiveSymbols > 0,
      active_symbols: simtradeActiveSymbols,
      bidask_symbols: simtradeBidaskSymbols,
      excluded_board_lot: excludedBoardLot,
      excluded_odd_lot: excludedOddLot,
    },
    orderbook: {
      market_hours: obMarketHours,
      watch_count: watchCount,
      watch_capacity: watchCapacity,
      fresh_bidasks: freshBidasks,
      stale_bidasks: staleBidasks,
      waiting_bidasks: waitingBidasks,
      deferred_bidasks: deferredBidasks,
    },
    watchdog_alive: watchdogAlive,
    subscription_healthy: subscriptionHealthy,
    execution_ready: executionReady,
    session_epoch: sessionEpoch,
    reconnect_count: reconnectCount,
    last_reconnect_at: lastReconnectAt,
    checked_at: checkedAt,
    rows: [connectionRow, quoteRow, poisonedRow, simtradeRow, orderbookRow],
  }
}
