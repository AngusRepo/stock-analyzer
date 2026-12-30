import type { Bindings } from '../types'
import { batchGetIntradayOHLC } from './paperIntradayData'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountId, paperExecutionNow, paperExecutionDate } from './paperExecutionScope'
import { readSwingState } from './paperSwingLifecycle'
import { closureMemo, swingExitView } from './paperSwingExitView'
import { applySwingDecay, swingDecayEvidence, swingDecayExitOpenMs } from './paperSwingPolicy'
import { activatedPlan } from './paperSwingRuntime'

export type IntradayExitAlertStatus = 'EXIT_PENDING' | 'EHAT_NEGATIVE' | 'HOLD' | 'NO_DATA'

export interface IntradayExitAlertItem {
  symbol: string
  status: IntradayExitAlertStatus
  current_price: number | null
  stop_price: number | null
  /** Fractional drop from current_price to stop_price: (current - stop) / current. */
  stop_distance_pct: number | null
  sessions_held: number | null
  max_hold_sessions: number | null
  ehat: number | null
  signal_date: string | null
  pending_exit: { reason: string; not_before_ms: number } | null
  exit_reason: string | null
  earliest_exit_ms: number | null
  no_data_reason: string | null
  same_day: boolean
  execution_policy: 'observe_only'
}

export interface IntradayExitAlertSummary {
  total: number
  EXIT_PENDING: number
  EHAT_NEGATIVE: number
  HOLD: number
  NO_DATA: number
}

export interface IntradayExitAlertEvaluation {
  skipped?: 'rescore_disabled' | 'market_closed' | 'no_open_positions'
  items: IntradayExitAlertItem[]
  summary: IntradayExitAlertSummary
}

interface AlertStateRecord {
  status: IntradayExitAlertStatus
  exit_reason: string | null
  updated_at: string
  execution_policy: 'observe_only'
}

const SLOT_LABELS: Record<string, string> = {
  '0 2 * * 1-5': '10:00',
  '0 3 * * 1-5': '11:00',
  '0 4 * * 1-5': '12:00',
  '30 4 * * 1-5': '12:30',
}

function addCalendarDays(date: string, deltaDays: number): string {
  return new Date(Date.parse(`${date}T00:00:00Z`) + deltaDays * 86_400_000).toISOString().slice(0, 10)
}

async function previousTradingSession(today: string, closed: (date: string) => Promise<boolean>): Promise<string | null> {
  for (let offset = 1; offset <= 20; offset += 1) {
    const candidate = addCalendarDays(today, -offset)
    if (!(await closed(candidate))) return candidate
  }
  return null
}

function formatTwTime(ms: number | null): string {
  if (ms == null || !Number.isFinite(ms)) return '無資料'
  const tw = new Date(ms + 8 * 3600_000)
  return `${tw.toISOString().slice(0, 10)} ${tw.toISOString().slice(11, 16)} TW`
}

function formatStopDistance(pct: number | null): string {
  if (pct == null || !Number.isFinite(pct)) return '無資料'
  return `${(pct * 100).toFixed(2)}%`
}

function formatHoldDays(held: number | null, max: number | null): string {
  if (held == null || max == null) return '無資料'
  return `${held}/${max} 天`
}

function formatEhat(ehat: number | null): string {
  if (ehat == null || !Number.isFinite(ehat)) return '無資料'
  return `${(ehat * 100).toFixed(2)}%`
}

function baseItem(symbol: string): IntradayExitAlertItem {
  return {
    symbol,
    status: 'NO_DATA',
    current_price: null,
    stop_price: null,
    stop_distance_pct: null,
    sessions_held: null,
    max_hold_sessions: null,
    ehat: null,
    signal_date: null,
    pending_exit: null,
    exit_reason: null,
    earliest_exit_ms: null,
    no_data_reason: null,
    same_day: false,
    execution_policy: 'observe_only',
  }
}

function summarizeItems(items: IntradayExitAlertItem[]): IntradayExitAlertSummary {
  const summary: IntradayExitAlertSummary = {
    total: items.length,
    EXIT_PENDING: 0,
    EHAT_NEGATIVE: 0,
    HOLD: 0,
    NO_DATA: 0,
  }
  for (const item of items) summary[item.status] += 1
  return summary
}

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constant (not wired into live flow).
export const PAPER_RESCORE_OPEN_POSITIONS_PG_SQL = `SELECT symbol, name, shares, avg_cost, entry_price, entry_date,
       initial_stop, trailing_stop, tp1_price, tp1_hit, trade_lifecycle_json
  FROM paper.paper_positions WHERE account_id = $1 AND shares > 0`

/** Pure read-only evaluation of held positions against actual swing exit rules (observe-only). */
export async function evaluateIntradayExitAlerts(
  env: Bindings,
  twTodayStr: string,
  cfg?: Awaited<ReturnType<typeof import('./tradingConfig')['getTradingConfig']>>,
): Promise<IntradayExitAlertEvaluation> {
  const resolvedCfg = cfg ?? await (await import('./tradingConfig')).getTradingConfig(env.KV)
  if (!resolvedCfg.intraday.rescoreEnabled) {
    return { skipped: 'rescore_disabled', items: [], summary: summarizeItems([]) }
  }

  const closed = closureMemo(env.KV)
  let todayCalendarReadFailed = false
  try {
    if (await closed(twTodayStr)) {
      return { skipped: 'market_closed', items: [], summary: summarizeItems([]) }
    }
  } catch {
    todayCalendarReadFailed = true
  }

  const { results: positions } = await paperDomainDatabase(env).prepare(`
    SELECT symbol, name, shares, avg_cost, entry_price, entry_date,
           initial_stop, trailing_stop, tp1_price, tp1_hit, trade_lifecycle_json
    FROM paper_positions WHERE account_id=? AND shares>0
  `).bind(paperAccountId()).all<any>()
  if (!positions || positions.length === 0) {
    return { skipped: 'no_open_positions', items: [], summary: summarizeItems([]) }
  }

  const symbols = positions.map((p: any) => p.symbol)
  const quoteMap = await batchGetIntradayOHLC(symbols, {
    SHIOAJI_PROXY_URL: (env as any).SHIOAJI_PROXY_URL,
    PROXY_SERVICE_TOKEN: (env as any).PROXY_SERVICE_TOKEN,
    requireBrokerQuote: true,
  })

  const nowMs = paperExecutionNow()
  let signalDate: string | null = null
  if (!todayCalendarReadFailed) {
    try {
      signalDate = await previousTradingSession(twTodayStr, closed)
    } catch {
      signalDate = null
    }
  }
  type PlanLoadOutcome =
    | { ok: true; value: Awaited<ReturnType<typeof activatedPlan>> }
    | { ok: false }
  const planCache = new Map<string, Promise<PlanLoadOutcome>>()
  const loadActivatedPlan = (date: string): Promise<PlanLoadOutcome> => {
    if (!planCache.has(date)) {
      planCache.set(date, (async (): Promise<PlanLoadOutcome> => {
        try {
          return { ok: true, value: await activatedPlan(env, date) }
        } catch {
          return { ok: false }
        }
      })())
    }
    return planCache.get(date)!
  }

  const items: IntradayExitAlertItem[] = []
  for (const position of positions) {
    const item = baseItem(position.symbol)
    const rawLast = quoteMap.get(position.symbol)?.last
    const currentPrice = typeof rawLast === 'number' && Number.isFinite(rawLast) && rawLast > 0 ? rawLast : null
    item.current_price = currentPrice

    let state: ReturnType<typeof readSwingState>
    try {
      state = readSwingState(position.trade_lifecycle_json)
    } catch (error) {
      item.no_data_reason = String(error instanceof Error ? error.message : error)
      items.push(item)
      continue
    }
    if (!state) {
      item.no_data_reason = 'swing_state_missing'
      items.push(item)
      continue
    }

    const view = await swingExitView(state, resolvedCfg, twTodayStr, closed)
    if ('error' in view) {
      item.no_data_reason = view.error
      items.push(item)
      continue
    }

    item.stop_price = view.stop_price
    item.stop_distance_pct = currentPrice != null ? (currentPrice - view.stop_price) / currentPrice : null
    item.sessions_held = view.sessions_held
    item.max_hold_sessions = view.max_hold_sessions
    item.same_day = state.entryDate === twTodayStr

    // 1. Existing durable pending_exit always surfaces as EXIT_PENDING.
    if (view.pending_exit) {
      item.status = 'EXIT_PENDING'
      item.pending_exit = view.pending_exit
      item.exit_reason = view.pending_exit.reason
      item.earliest_exit_ms = view.pending_exit.not_before_ms
      items.push(item)
      continue
    }

    // 1b. If today's market calendar read failed, non-pending holdings cannot be safely evaluated.
    if (todayCalendarReadFailed) {
      item.status = 'NO_DATA'
      item.no_data_reason = 'market_calendar_read_failed'
      items.push(item)
      continue
    }

    // 2. Missing live quote cannot evaluate stop distance or hard-stop breach.
    if (currentPrice == null) {
      item.status = 'NO_DATA'
      item.no_data_reason = 'quote_missing'
      items.push(item)
      continue
    }

    // 3. Hard stop breached right now (same rule as assessSwingExit: price <= entryPrice * hardStopMultiplier).
    if (currentPrice <= view.stop_price) {
      item.status = 'EXIT_PENDING'
      item.exit_reason = 'swing_hard_stop_8'
      item.earliest_exit_ms = nowMs
      item.pending_exit = { reason: 'swing_hard_stop_8', not_before_ms: nowMs }
      items.push(item)
      continue
    }

    // 4. Holding-session count missing -> NO_DATA.
    if (view.sessions_held == null) {
      item.status = 'NO_DATA'
      item.no_data_reason = 'sessions_held_missing'
      items.push(item)
      continue
    }

    // 5. Max hold sessions reached (same rule as assessSwingExit: age >= maxHoldSessions).
    if (view.sessions_held >= view.max_hold_sessions) {
      const expiryMs = view.sessions_held > view.max_hold_sessions
        ? nowMs
        : Date.parse(`${twTodayStr}T13:24:00+08:00`)
      item.status = 'EXIT_PENDING'
      item.exit_reason = 'swing_20_sessions'
      item.earliest_exit_ms = expiryMs
      item.pending_exit = { reason: 'swing_20_sessions', not_before_ms: expiryMs }
      items.push(item)
      continue
    }

    // 6. R33 decay exit check: reads latest activated plan via activatedPlan + swingDecayEvidence.
    if (view.mode === 'r33_decay') {
      if (!signalDate) {
        item.status = 'NO_DATA'
        item.no_data_reason = 'signal_date_missing'
        items.push(item)
        continue
      }
      // Same-day entry: paperSwingRuntime only runs decay check when signalDate >= state.entryDate.
      if (signalDate < state.entryDate) {
        item.status = 'HOLD'
        items.push(item)
        continue
      }

      const loaded = await loadActivatedPlan(signalDate)
      if (!loaded.ok) {
        item.status = 'NO_DATA'
        item.no_data_reason = 'ehat_plan_read_failed'
        items.push(item)
        continue
      }
      const found = loaded.value
      if (!found) {
        item.status = 'NO_DATA'
        item.no_data_reason = 'ehat_plan_missing'
        items.push(item)
        continue
      }
      if ('ambiguous' in found) {
        item.status = 'NO_DATA'
        item.no_data_reason = 'ehat_plan_ambiguous'
        items.push(item)
        continue
      }

      const evidence = swingDecayEvidence(found.plan, position.symbol, signalDate)
      if ('skip' in evidence) {
        item.status = 'NO_DATA'
        item.signal_date = signalDate
        item.no_data_reason = evidence.skip
        items.push(item)
        continue
      }

      item.ehat = evidence.ehat
      item.signal_date = signalDate
      const decayed = applySwingDecay(state, evidence, {
        signalDate,
        openMs: swingDecayExitOpenMs(twTodayStr),
      })
      if (decayed.pendingExit?.reason === 'swing_ehat_decay') {
        item.status = 'EHAT_NEGATIVE'
        item.exit_reason = decayed.pendingExit.reason
        item.earliest_exit_ms = decayed.pendingExit.notBeforeMs
        items.push(item)
        continue
      }
    }

    item.status = 'HOLD'
    items.push(item)
  }

  return { items, summary: summarizeItems(items) }
}

export function formatIntradayExitAlertSummary(summary: IntradayExitAlertSummary): string {
  return `${summary.total} positions: ${summary.EXIT_PENDING} EXIT_PENDING, ${summary.EHAT_NEGATIVE} EHAT_NEGATIVE, ${summary.HOLD} HOLD, ${summary.NO_DATA} NO_DATA`
}

function formatDiscordAlertLine(item: IntradayExitAlertItem): string {
  if (item.status === 'EXIT_PENDING') {
    return `待出場 ${item.symbol}：原因 ${item.exit_reason ?? 'unknown'}｜最早出場 ${formatTwTime(item.earliest_exit_ms)}｜距停損 ${formatStopDistance(item.stop_distance_pct)}｜持有 ${formatHoldDays(item.sessions_held, item.max_hold_sessions)}`
  }
  return `Ê 轉負 ${item.symbol}：最新 Ê ${formatEhat(item.ehat)}｜距停損 ${formatStopDistance(item.stop_distance_pct)}｜持有 ${formatHoldDays(item.sessions_held, item.max_hold_sessions)}`
}

export async function runIntradayRescore(
  env: Bindings,
  cron: string,
  twTodayStr: string,
  options?: {
    tradingDayConfirmed?: boolean
    entryCheckKvDegraded?: boolean
    entryCheckKvDegradedReasons?: readonly string[]
    entryConfirmedNotPaused?: boolean
    roundKvBudget?: import('./paperKvOutageSnapshot').RoundKvTimeoutBudget
    executionCtx?: { waitUntil: (promise: Promise<unknown>) => void } | null
  },
): Promise<string> {
  const { resolvePaperExitRuntime, schedulePostExitSnapshotCapture } = await import('./paperKvOutageSnapshot')
  const runtime = await resolvePaperExitRuntime(env, {
    today: twTodayStr,
    caller: 'runIntradayRescore',
    tradingDayConfirmed: options?.tradingDayConfirmed === true,
    entryCheckKvDegraded: options?.entryCheckKvDegraded === true,
    entryCheckKvDegradedReasons: options?.entryCheckKvDegradedReasons,
    entryConfirmedNotPaused: options?.entryConfirmedNotPaused === true,
    roundKvBudget: options?.roundKvBudget,
  })
  const exitEnv = runtime.exitEnv
  const cfg = runtime.tradingConfig
  const evaluation = await evaluateIntradayExitAlerts(exitEnv, twTodayStr, cfg)
  if (runtime.shouldCaptureSnapshot) {
    await schedulePostExitSnapshotCapture(env, runtime, {
      today: twTodayStr,
      tradingDayConfirmed: options?.tradingDayConfirmed === true,
      executionCtx: options?.executionCtx,
    })
  }

  if (evaluation.skipped === 'rescore_disabled') return 'SKIP: rescoreEnabled=false'
  if (evaluation.skipped === 'market_closed') return 'SKIP: market_closed'
  if (evaluation.skipped === 'no_open_positions') return 'No open positions'

  const cooldownTtl = Math.max(60, Math.round((cfg.intraday.rescoreCooldownMin ?? 60) * 60))
  const nowIso = paperExecutionDate().toISOString()
  const notifyItems: IntradayExitAlertItem[] = []

  for (const item of evaluation.items) {
    // NO_DATA: never emit warning, never increment counters, never mutate alert state.
    if (item.status === 'NO_DATA') continue

    const stateKey = `intraday:rescore:state:${item.symbol}:${twTodayStr}`
    const cooldownKey = `intraday:rescore-cooldown:${item.symbol}:${twTodayStr}`
    let prev: AlertStateRecord | null = null
    try {
      prev = await env.KV.get(stateKey, 'json') as AlertStateRecord | null
    } catch {
      prev = null
    }

    if (item.status === 'HOLD') {
      if (prev?.status !== 'HOLD') {
        const record: AlertStateRecord = {
          status: 'HOLD',
          exit_reason: null,
          updated_at: nowIso,
          execution_policy: 'observe_only',
        }
        try {
          await env.KV.put(stateKey, JSON.stringify(record), { expirationTtl: 86_400 })
        } catch {
          // Best-effort state write; never abort remaining symbols.
        }
      }
      continue
    }

    const statusChanged = prev?.status !== item.status
      || (item.status === 'EXIT_PENDING' && (prev?.exit_reason ?? null) !== (item.exit_reason ?? null))
    if (!statusChanged) continue
    let onCooldown = false
    try {
      onCooldown = Boolean(await env.KV.get(cooldownKey))
    } catch {
      continue
    }
    if (onCooldown) continue

    notifyItems.push(item)
    const record: AlertStateRecord = {
      status: item.status,
      exit_reason: item.exit_reason,
      updated_at: nowIso,
      execution_policy: 'observe_only',
    }
    try {
      await env.KV.put(cooldownKey, nowIso, { expirationTtl: cooldownTtl })
      await env.KV.put(stateKey, JSON.stringify(record), { expirationTtl: 86_400 })
    } catch {
      // Best-effort KV update; never abort remaining symbols or Discord alert delivery.
    }
  }

  if (notifyItems.length > 0 && (env as any).DISCORD_WEBHOOK_URL) {
    const { sendDiscordNotification } = await import('./notify')
    const slot = SLOT_LABELS[cron]
    const lines = [
      `出場規則檢查 (${slot ?? cron})`,
      ...notifyItems.map(formatDiscordAlertLine),
      `摘要（共 ${evaluation.summary.total} 檔）：待出場 ${evaluation.summary.EXIT_PENDING}、Ê 轉負 ${evaluation.summary.EHAT_NEGATIVE}、續抱 ${evaluation.summary.HOLD}、無資料 ${evaluation.summary.NO_DATA}`,
    ]
    await sendDiscordNotification((env as any).DISCORD_WEBHOOK_URL, lines.join('\n'))
  }

  return formatIntradayExitAlertSummary(evaluation.summary)
}
