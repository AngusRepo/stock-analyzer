/**
 * accountRiskState.ts — Read-only account-layer risk state for `/bot` (Card #812).
 *
 * Strictly read-only (zero D1 writes, zero KV writes). Reuses already-exported
 * runtime functions without modifying any trading/native-identity files:
 *   - Cutoff: `accountRiskCutoff` (riskChain.ts)
 *   - P1: `checkP1Mdd` + `resolveDrawdownHalt` (riskChecks/p1Mdd.ts)
 *   - P5: `p5WindowSessions` + `loadP5WindowRows` + `loadP5Held` + `evaluateBoundedLosses` (riskChecks/p5Losses.ts)
 *   - P8: `checkP8DailyPnl` with context using P9 `last_nav` intraday, or today's snapshot post-close (riskChecks/p8DailyPnl.ts)
 *   - P9: direct SELECT on `paper_intraday_nav_risk_v1` (NEVER calls checkP9IntradayDrawdown / readP9IntradayHalt; never reads legacy KV)
 *   - Cooldowns & stop-day freeze: explicit error-reporting KV reads (NEVER calls listActiveCooldownSymbols)
 */
import { accountRiskCutoff } from './riskChain'
import { checkP1Mdd, resolveDrawdownHalt } from './riskChecks/p1Mdd'
import {
  evaluateBoundedLosses,
  loadP5Held,
  loadP5WindowRows,
  p5WindowSessions,
} from './riskChecks/p5Losses'
import { checkP8DailyPnl, type DailyPnlContext } from './riskChecks/p8DailyPnl'
import { getRiskConfig, riskConfigUnavailable, type RiskConfig } from './riskConfig'
import { getTradingConfig, type TradingConfig } from './tradingConfig'
import { getPrevTradingDay } from './paperMarketData'
import { paperAccountId, paperExecutionNow } from './paperExecutionScope'
import type { LegacyLayerDeps } from './riskTypes'

export type AccountRiskLayerStatus = 'ok' | 'warn' | 'fail' | 'na'
export type AccountRiskTriggerKind = 'none' | 'scale' | 'breach' | 'fail_closed' | 'na'

export interface AccountRiskOverall {
  status: AccountRiskLayerStatus
  new_buy_halt: boolean
  halt_layers: string[]
  account_exposure_scale: number
  p9_target_exposure_pct: number | null
  de_risk_existing_positions: boolean
  triggered_layers: string[]
  halt_reasons: string[]
}

export interface AccountRiskP1State {
  status: AccountRiskLayerStatus
  trigger_kind: AccountRiskTriggerKind
  new_buy_halt: boolean
  read_error: string | null
  drawdown: number | null
  scale_start: number | null
  halt_threshold: number | null
  mdd_mult_floor: number | null
  exposure_scale: number | null
  peak_nav_30d: number | null
  current_nav: number | null
  nav_date: string | null
  expected_nav_date: string | null
  threshold_source: string | null
  reason_code: string
  reason_detail: string | null
}

export interface AccountRiskP5State {
  status: AccountRiskLayerStatus
  trigger_kind: AccountRiskTriggerKind
  triggered: boolean
  new_buy_halt: boolean
  read_error: string | null
  channel: 'stopouts' | 'net_pnl' | null
  losses: number | null
  total: number | null
  min_closed_trades: number | null
  max_closed_trades: number | null
  lookback_sessions: number | null
  release_after_sessions: number | null
  age_sessions: number | null
  remaining_release_sessions: number | null
  policy_scale: number | null
  exposure_scale: number | null
  reason_code: string
  reason_detail: string | null
}

export interface AccountRiskP8State {
  status: AccountRiskLayerStatus
  trigger_kind: AccountRiskTriggerKind
  new_buy_halt: boolean
  read_error: string | null
  basis: 'p9_last_nav' | 'daily_snapshot' | 'awaiting_session' | 'error'
  pnl: number | null
  pnl_pct: number | null
  limit_abs: number | null
  limit_pct: number | null
  hit_abs: boolean
  hit_pct: boolean
  previous_session: string | null
  previous_nav: number | null
  current_nav: number | null
  updated_at: string | null
  reason_code: string
  reason_detail: string | null
}

export interface AccountRiskP9State {
  status: AccountRiskLayerStatus
  trigger_kind: AccountRiskTriggerKind
  new_buy_halt: boolean
  read_error: string | null
  latched: boolean
  de_risk_existing_positions: boolean
  target_exposure_pct: number | null
  drawdown: number | null
  halt_threshold: number | null
  peak_nav: number | null
  last_nav: number | null
  updated_at: string | null
  reason_code: string
  reason_detail: string | null
}

export interface AccountRiskCooldownItem {
  symbol: string
  name: string
  category: string
  days: number | null
  set_at: string | null
  expires_at: string | null
  expires_date_tw: string | null
}

export interface AccountRiskCooldownsState {
  status: 'ok' | 'error'
  error: string | null
  items: AccountRiskCooldownItem[]
}

export interface AccountRiskStopDayFreezeState {
  status: 'ok' | 'error'
  error: string | null
  active: boolean
  trigger_symbol: string | null
  category: string | null
  set_at: string | null
}

export interface AccountRiskStateResponse {
  status: 'success'
  as_of: string
  trade_date: string
  cutoff_mode: 'intraday_before_open' | 'post_close_or_off_session'
  overall: AccountRiskOverall
  p1: AccountRiskP1State
  p5: AccountRiskP5State
  p8: AccountRiskP8State
  p9: AccountRiskP9State
  cooldowns_state: AccountRiskCooldownsState
  stop_day_freeze: AccountRiskStopDayFreezeState
}

export interface LoadAccountRiskStateParams {
  paperDb: D1Database
  coreDb: D1Database
  kv: KVNamespace | undefined
  accountId?: number
  nowMs?: number
}

const COOLDOWN_PREFIX = 'paper:cooldown:'
const TRADING_DAY_SECONDS = Math.round(1.5 * 86400)
const TW_OFFSET_MS = 8 * 3600_000

/**
 * Display-only stale threshold for P9 intraday NAV rows (Card #812 CR r2 F1 / SPEC Appendix).
 * Intraday risk checks run once per minute; >5 minutes means ~5 missed update cycles.
 * Strictly display-only in this read-only endpoint — does NOT affect trading execution.
 */
export const P9_NAV_STALE_MS = 5 * 60_000

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants & builder (not wired into live flow;
// includes this file's single core.stocks lookup per multi-domain single-pass rule).
export const PAPER_ACCOUNT_RISK_P1_SNAPSHOTS_ALL_PG_SQL =
  'SELECT date, total_value FROM paper.paper_daily_snapshots WHERE account_id = $1 ORDER BY date DESC LIMIT 30'

export const PAPER_ACCOUNT_RISK_P1_SNAPSHOTS_BEFORE_PG_SQL =
  'SELECT date, total_value FROM paper.paper_daily_snapshots WHERE account_id = $1 AND date < $2 ORDER BY date DESC LIMIT 30'

export const PAPER_ACCOUNT_RISK_P9_ROW_PG_SQL =
  'SELECT account_id, trade_date, peak_nav, last_nav, halted, updated_at ' +
  'FROM paper.paper_intraday_nav_risk_v1 WHERE account_id = $1 AND trade_date = $2'

export const PAPER_ACCOUNT_RISK_FRESH_BASELINE_PG_SQL = `SELECT a.initial_cash AS initial_cash,
      (SELECT COUNT(*) FROM paper.paper_daily_snapshots s WHERE s.account_id = a.id) AS snapshots,
      (SELECT COUNT(*) FROM paper.paper_orders o WHERE o.account_id = a.id AND sv_compat.sqlite_date(sv_compat.sqlite_datetime(o.created_at, '+8 hours')) < $1) AS orders
     FROM paper.paper_accounts a WHERE a.id = $2`

export const PAPER_ACCOUNT_RISK_P8_RECENT_SNAPSHOTS_PG_SQL =
  'SELECT date, total_value FROM paper.paper_daily_snapshots WHERE account_id = $1 AND date <= $2 ORDER BY date DESC LIMIT 2'

export const PAPER_ACCOUNT_RISK_P8_SNAPSHOT_BY_DATE_PG_SQL =
  'SELECT date, total_value FROM paper.paper_daily_snapshots WHERE account_id = $1 AND date = $2'

export function buildAccountRiskCooldownStocksPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(',')
  return `SELECT symbol, name FROM core.stocks WHERE symbol IN (${placeholders})`
}

function parseUtcTimestampMs(value: string | null | undefined): number | null {
  if (!value) return null
  const raw = String(value).trim()
  if (!raw) return null
  const hasTz = /(?:z|[+-]\d{2}:?\d{2})$/i.test(raw)
  let candidate = raw
  if (/^\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}/.test(raw)) {
    candidate = `${raw.replace(' ', 'T')}${hasTz ? '' : 'Z'}`
  } else if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}/.test(raw) && !hasTz) {
    candidate = `${raw}Z`
  }
  const ms = Date.parse(candidate)
  return Number.isFinite(ms) ? ms : null
}

/**
 * Display-only staleness check for today's P9 NAV row:
 * - Intraday (before/at 13:30 TW): compares `nowMs` against `updated_at`.
 * - Post-close (after 13:30 TW): compares `tradeDate 13:30:00+08:00` against `updated_at`
 *   (NOT `nowMs`, so a row last updated at 13:28 TW stays fresh post-close, whereas a row
 *   that stopped updating at 09:05 TW remains stale post-close).
 */
function isP9NavStale(updatedAt: string | null | undefined, tradeDate: string, nowMs: number): boolean {
  const updatedAtMs = parseUtcTimestampMs(updatedAt)
  if (updatedAtMs == null) return true
  const closeMs = Date.parse(`${tradeDate}T13:30:00+08:00`)
  const refMs = Number.isFinite(closeMs) ? Math.min(nowMs, closeMs) : nowMs
  return refMs - updatedAtMs > P9_NAV_STALE_MS
}

interface SnapshotRow {
  date: string
  total_value: number
}

interface P9Row {
  account_id: number
  trade_date: string
  peak_nav: number
  last_nav: number
  halted: number
  updated_at: string
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function finiteNumber(value: unknown): number | null {
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) ? n : null
}

function formatTwMonthDay(iso: string | null): string | null {
  if (!iso) return null
  const ms = Date.parse(iso)
  if (!Number.isFinite(ms)) return null
  const tw = new Date(ms + TW_OFFSET_MS).toISOString()
  return `${tw.slice(5, 7)}/${tw.slice(8, 10)}`
}

function primaryReadDb(db: D1Database): Pick<D1Database, 'prepare'> {
  const native = db as D1Database & { withSession?: (constraint: string) => Pick<D1Database, 'prepare'> }
  return native.withSession ? native.withSession('first-primary') : native
}

function buildDeps(tradingCfg: TradingConfig | null): LegacyLayerDeps {
  const maxPositionPct = tradingCfg?.circuit?.maxPositionPct ?? 0.08
  const effectiveBuy = tradingCfg?.circuit?.buyConfThreshold ?? 0.60
  const effectiveSell = tradingCfg?.circuit?.sellConfThreshold ?? 0.65
  return {
    defaults: {
      halt: false,
      maxPositionPct,
      buyConfThreshold: effectiveBuy,
      sellConfThreshold: effectiveSell,
    },
    effectiveBuy,
    effectiveSell,
  }
}

async function readP1State(
  paperDb: D1Database,
  tradingCfg: TradingConfig | null,
  tradingCfgError: string | null,
  riskCfg: RiskConfig,
  riskCfgUnavailable: boolean,
  deps: LegacyLayerDeps,
  accountId: number,
  snapshotsBefore: string | null,
): Promise<{ state: AccountRiskP1State; snapshots: SnapshotRow[] }> {
  if (riskCfgUnavailable) {
    return {
      snapshots: [],
      state: {
        status: 'fail',
        trigger_kind: 'fail_closed',
        new_buy_halt: true,
        read_error: 'risk_config_unavailable',
        drawdown: null,
        scale_start: null,
        halt_threshold: null,
        mdd_mult_floor: null,
        exposure_scale: null,
        peak_nav_30d: null,
        current_nav: null,
        nav_date: null,
        expected_nav_date: null,
        threshold_source: null,
        reason_code: 'p1_fail_closed',
        reason_detail: 'P1 risk check unavailable: risk_config_unavailable',
      },
    }
  }

  const cc = tradingCfg?.circuit
  const scaleStart = cc && Number.isFinite(cc.drawdownScaleStart) ? cc.drawdownScaleStart : null
  const mddMultFloor = cc && Number.isFinite(cc.mddMultFloor) ? cc.mddMultFloor : null

  if (!tradingCfg || !cc) {
    const msg = tradingCfgError ?? 'trading_config_unavailable'
    return {
      snapshots: [],
      state: {
        status: 'fail',
        trigger_kind: 'fail_closed',
        new_buy_halt: true,
        read_error: msg,
        drawdown: null,
        scale_start: scaleStart,
        halt_threshold: null,
        mdd_mult_floor: mddMultFloor,
        exposure_scale: null,
        peak_nav_30d: null,
        current_nav: null,
        nav_date: null,
        expected_nav_date: null,
        threshold_source: null,
        reason_code: 'p1_fail_closed',
        reason_detail: `P1 risk check unavailable: ${msg}`,
      },
    }
  }

  let haltThreshold: number | null = null
  let thresholdSource: string | null = null
  try {
    const resolved = resolveDrawdownHalt(cc, riskCfg?.portfolio)
    haltThreshold = resolved.value
    thresholdSource = resolved.source
  } catch {
    // Let checkP1Mdd produce the authoritative fail-closed state below.
  }

  try {
    const p1Result = await checkP1Mdd(paperDb, tradingCfg, deps, snapshotsBefore, riskCfg)

    if (p1Result?.halt && p1Result.haltExposureScale === undefined) {
      return {
        snapshots: [],
        state: {
          status: 'fail',
          trigger_kind: 'fail_closed',
          new_buy_halt: true,
          read_error: p1Result.reason ?? 'p1_fail_closed',
          drawdown: null,
          scale_start: scaleStart,
          halt_threshold: haltThreshold,
          mdd_mult_floor: mddMultFloor,
          exposure_scale: null,
          peak_nav_30d: null,
          current_nav: null,
          nav_date: null,
          expected_nav_date: null,
          threshold_source: thresholdSource,
          reason_code: 'p1_fail_closed',
          reason_detail: p1Result.reason ?? null,
        },
      }
    }

    const { results: rawSnapshots } = await (snapshotsBefore == null
      ? paperDb.prepare('SELECT date, total_value FROM paper_daily_snapshots WHERE account_id=? ORDER BY date DESC LIMIT 30')
        .bind(accountId)
      : paperDb.prepare('SELECT date, total_value FROM paper_daily_snapshots WHERE account_id=? AND date<? ORDER BY date DESC LIMIT 30')
        .bind(accountId, snapshotsBefore)).all<SnapshotRow>()
    const snapshots = (rawSnapshots ?? []).map((row) => ({
      date: String(row.date),
      total_value: Number(row.total_value),
    }))

    if (snapshots.length < 3) {
      const values = snapshots.map((s) => s.total_value).filter((v) => Number.isFinite(v))
      return {
        snapshots,
        state: {
          status: 'na',
          trigger_kind: 'na',
          new_buy_halt: false,
          read_error: null,
          drawdown: null,
          scale_start: scaleStart,
          halt_threshold: haltThreshold,
          mdd_mult_floor: mddMultFloor,
          exposure_scale: 1,
          peak_nav_30d: values.length > 0 ? Math.max(...values) : null,
          current_nav: snapshots[0]?.total_value ?? null,
          nav_date: snapshots[0]?.date ?? null,
          expected_nav_date: null,
          threshold_source: thresholdSource,
          reason_code: 'p1_insufficient_snapshots',
          reason_detail: '快照不足 3 筆',
        },
      }
    }

    const values = snapshots.map((s) => s.total_value)
    const currentNav = values[0]
    const peakNav30d = Math.max(...values)
    const drawdown = peakNav30d > 0 ? (peakNav30d - currentNav) / peakNav30d : 0
    const navDate = snapshots[0].date

    if (p1Result?.halt) {
      const scale = Number(p1Result.haltExposureScale)
      return {
        snapshots,
        state: {
          status: 'fail',
          trigger_kind: 'breach',
          new_buy_halt: true,
          read_error: null,
          drawdown,
          scale_start: scaleStart,
          halt_threshold: haltThreshold,
          mdd_mult_floor: mddMultFloor,
          exposure_scale: Number.isFinite(scale) ? Math.min(1, scale) : null,
          peak_nav_30d: peakNav30d,
          current_nav: currentNav,
          nav_date: navDate,
          expected_nav_date: null,
          threshold_source: thresholdSource,
          reason_code: 'p1_drawdown_halt',
          reason_detail: p1Result.reason ?? null,
        },
      }
    }

    if (p1Result) {
      const ratio = cc.maxPositionPct > 0 ? p1Result.maxPositionPct / cc.maxPositionPct : 1
      return {
        snapshots,
        state: {
          status: 'warn',
          trigger_kind: 'scale',
          new_buy_halt: false,
          read_error: null,
          drawdown,
          scale_start: scaleStart,
          halt_threshold: haltThreshold,
          mdd_mult_floor: mddMultFloor,
          exposure_scale: Math.min(1, ratio),
          peak_nav_30d: peakNav30d,
          current_nav: currentNav,
          nav_date: navDate,
          expected_nav_date: null,
          threshold_source: thresholdSource,
          reason_code: 'p1_cppi_scale',
          reason_detail: p1Result.reason ?? null,
        },
      }
    }

    return {
      snapshots,
      state: {
        status: 'ok',
        trigger_kind: 'none',
        new_buy_halt: false,
        read_error: null,
        drawdown,
        scale_start: scaleStart,
        halt_threshold: haltThreshold,
        mdd_mult_floor: mddMultFloor,
        exposure_scale: 1,
        peak_nav_30d: peakNav30d,
        current_nav: currentNav,
        nav_date: navDate,
        expected_nav_date: null,
        threshold_source: thresholdSource,
        reason_code: 'p1_ok',
        reason_detail: null,
      },
    }
  } catch (error) {
    const msg = errorMessage(error)
    return {
      snapshots: [],
      state: {
        status: 'fail',
        trigger_kind: 'fail_closed',
        new_buy_halt: true,
        read_error: msg,
        drawdown: null,
        scale_start: scaleStart,
        halt_threshold: haltThreshold,
        mdd_mult_floor: mddMultFloor,
        exposure_scale: null,
        peak_nav_30d: null,
        current_nav: null,
        nav_date: null,
        expected_nav_date: null,
        threshold_source: thresholdSource,
        reason_code: 'p1_fail_closed',
        reason_detail: `P1 risk check unavailable: ${msg}`,
      },
    }
  }
}

async function readP5State(
  paperDb: D1Database,
  coreDb: D1Database,
  kv: KVNamespace | undefined,
  tradingCfg: TradingConfig | null,
  tradingCfgError: string | null,
  accountId: number,
  sellsBefore: string | null,
  nowMs: number,
): Promise<{ state: AccountRiskP5State; sessions: string[] | null }> {
  const policy = tradingCfg?.circuit?.lossGuard
  if (!policy) {
    const msg = tradingCfgError ?? 'p5_loss_guard_missing'
    return {
      sessions: null,
      state: {
        status: 'fail',
        trigger_kind: 'fail_closed',
        triggered: false,
        new_buy_halt: true,
        read_error: msg,
        channel: null,
        losses: null,
        total: null,
        min_closed_trades: null,
        max_closed_trades: null,
        lookback_sessions: null,
        release_after_sessions: null,
        age_sessions: null,
        remaining_release_sessions: null,
        policy_scale: null,
        exposure_scale: null,
        reason_code: 'p5_fail_closed',
        reason_detail: `P5 risk check unavailable: ${msg}`,
      },
    }
  }

  const endAt = sellsBefore ?? new Date(nowMs).toISOString().replace('T', ' ').slice(0, 19) + '.999'
  try {
    const sessions = await p5WindowSessions(coreDb, kv, policy, nowMs)
    if (!sessions.length) throw new Error('p5_loss_guard_missing')
    const rows = await loadP5WindowRows(paperDb, accountId, { sessions }, { endAt })
    const held = await loadP5Held(paperDb, accountId)
    const evidence = evaluateBoundedLosses(rows, held, sessions, policy)
    if (rows.length === 1000) throw new Error('p5_window_coverage_limit')

    const remainingReleaseSessions = evidence.triggered
      ? Math.max(0, policy.releaseAfterSessions - evidence.ageSessions)
      : 0

    return {
      sessions,
      state: {
        status: evidence.triggered ? 'warn' : 'ok',
        trigger_kind: evidence.triggered ? 'scale' : 'none',
        triggered: evidence.triggered,
        new_buy_halt: false,
        read_error: null,
        channel: evidence.channel,
        losses: evidence.losses,
        total: evidence.total,
        min_closed_trades: policy.minimumClosedTrades,
        max_closed_trades: policy.maximumClosedTrades,
        lookback_sessions: policy.lookbackSessions,
        release_after_sessions: policy.releaseAfterSessions,
        age_sessions: evidence.ageSessions >= 0 ? evidence.ageSessions : null,
        remaining_release_sessions: remainingReleaseSessions,
        policy_scale: policy.scale,
        exposure_scale: evidence.triggered ? policy.scale : 1,
        reason_code: evidence.triggered ? 'p5_loss_guard_scale' : 'p5_ok',
        reason_detail: evidence.triggered
          ? `P5 ${evidence.channel} ${evidence.losses}/${evidence.total} closed trades; age=${evidence.ageSessions} sessions; scale=${policy.scale}`
          : null,
      },
    }
  } catch (error) {
    const msg = errorMessage(error)
    return {
      sessions: null,
      state: {
        status: 'fail',
        trigger_kind: 'fail_closed',
        triggered: false,
        new_buy_halt: true,
        read_error: msg,
        channel: policy.channel ?? null,
        losses: null,
        total: null,
        min_closed_trades: Number.isSafeInteger(policy.minimumClosedTrades) ? policy.minimumClosedTrades : null,
        max_closed_trades: Number.isSafeInteger(policy.maximumClosedTrades) ? policy.maximumClosedTrades : null,
        lookback_sessions: Number.isSafeInteger(policy.lookbackSessions) ? policy.lookbackSessions : null,
        release_after_sessions: Number.isSafeInteger(policy.releaseAfterSessions) ? policy.releaseAfterSessions : null,
        age_sessions: null,
        remaining_release_sessions: null,
        policy_scale: Number.isFinite(policy.scale) ? policy.scale : null,
        exposure_scale: null,
        reason_code: 'p5_fail_closed',
        reason_detail: `P5 risk check unavailable: ${msg}`,
      },
    }
  }
}

async function readP9State(
  paperDb: D1Database,
  riskCfg: RiskConfig,
  riskCfgUnavailable: boolean,
  accountId: number,
  tradeDate: string,
  nowMs: number,
): Promise<{ state: AccountRiskP9State; row: P9Row | null; navStale: boolean }> {
  const rawThreshold = riskCfgUnavailable ? null : riskCfg.portfolio.intradayDrawdownHalt
  const validThreshold = typeof rawThreshold === 'number' && Number.isFinite(rawThreshold) && rawThreshold > 0 && rawThreshold <= 1
    ? rawThreshold
    : null

  try {
    if (!Number.isInteger(accountId) || accountId <= 0 || !/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) {
      throw new Error('p9_scope_invalid')
    }

    // Pure SELECT only. Never call checkP9IntradayDrawdown / readP9IntradayHalt and never read legacy KV.
    // Read before checking riskCfgUnavailable so an active same-day P9 latch is never overwritten by a KV outage.
    const row = await primaryReadDb(paperDb).prepare(
      'SELECT account_id, trade_date, peak_nav, last_nav, halted, updated_at FROM paper_intraday_nav_risk_v1 WHERE account_id=? AND trade_date=?',
    ).bind(accountId, tradeDate).first<P9Row>()

    let parsedRow: P9Row | null = null
    let latched = false
    let drawdown: number | null = null
    if (row) {
      const peakNav = finiteNumber(row.peak_nav)
      const lastNav = finiteNumber(row.last_nav)
      const haltedNum = finiteNumber(row.halted)
      if (peakNav == null || peakNav <= 0 || lastNav == null || lastNav <= 0 || peakNav < lastNav || (haltedNum !== 0 && haltedNum !== 1)) {
        throw new Error('p9_state_invalid')
      }
      parsedRow = {
        account_id: Number(row.account_id),
        trade_date: String(row.trade_date),
        peak_nav: peakNav,
        last_nav: lastNav,
        halted: haltedNum,
        updated_at: String(row.updated_at),
      }
      latched = haltedNum === 1
      drawdown = peakNav > 0 ? (peakNav - lastNav) / peakNav : 0
    }

    const navStale = parsedRow ? isP9NavStale(parsedRow.updated_at, tradeDate, nowMs) : false

    if (riskCfgUnavailable) {
      return {
        row: parsedRow,
        navStale,
        state: {
          status: 'fail',
          trigger_kind: 'fail_closed',
          new_buy_halt: true,
          read_error: 'risk_config_unavailable',
          latched,
          de_risk_existing_positions: latched,
          target_exposure_pct: latched ? 0 : null,
          drawdown: latched ? drawdown : null,
          halt_threshold: null,
          peak_nav: latched ? (parsedRow?.peak_nav ?? null) : null,
          last_nav: latched ? (parsedRow?.last_nav ?? null) : null,
          updated_at: latched ? (parsedRow?.updated_at ?? null) : null,
          reason_code: 'p9_fail_closed',
          reason_detail: latched
            ? `P9 intraday drawdown halt latched for ${parsedRow!.trade_date} (risk_config_unavailable)`
            : 'P9 risk unavailable: risk_config_unavailable',
        },
      }
    }

    if (validThreshold == null) {
      return {
        row: parsedRow,
        navStale,
        state: {
          status: 'fail',
          trigger_kind: 'fail_closed',
          new_buy_halt: true,
          read_error: 'p9_threshold_invalid',
          latched,
          de_risk_existing_positions: latched,
          target_exposure_pct: latched ? 0 : null,
          drawdown: latched ? drawdown : null,
          halt_threshold: null,
          peak_nav: latched ? (parsedRow?.peak_nav ?? null) : null,
          last_nav: latched ? (parsedRow?.last_nav ?? null) : null,
          updated_at: latched ? (parsedRow?.updated_at ?? null) : null,
          reason_code: 'p9_fail_closed',
          reason_detail: 'P9 risk unavailable: p9_threshold_invalid',
        },
      }
    }

    if (!parsedRow) {
      return {
        row: null,
        navStale: false,
        state: {
          status: 'na',
          trigger_kind: 'na',
          new_buy_halt: false,
          read_error: null,
          latched: false,
          de_risk_existing_positions: false,
          target_exposure_pct: null,
          drawdown: null,
          halt_threshold: validThreshold,
          peak_nav: null,
          last_nav: null,
          updated_at: null,
          reason_code: 'p9_awaiting_session',
          reason_detail: null,
        },
      }
    }

    // Preserve latched P9 state regardless of how old updated_at is (CR r2 F1 #4).
    if (latched) {
      return {
        row: parsedRow,
        navStale,
        state: {
          status: 'fail',
          trigger_kind: 'breach',
          new_buy_halt: true,
          read_error: null,
          latched: true,
          de_risk_existing_positions: true,
          target_exposure_pct: 0,
          drawdown,
          halt_threshold: validThreshold,
          peak_nav: parsedRow.peak_nav,
          last_nav: parsedRow.last_nav,
          updated_at: parsedRow.updated_at,
          reason_code: 'p9_intraday_drawdown_halt',
          reason_detail: `P9 intraday drawdown halt latched for ${parsedRow.trade_date}: ${((drawdown ?? 0) * 100).toFixed(2)}%`,
        },
      }
    }

    if (navStale) {
      return {
        row: parsedRow,
        navStale: true,
        state: {
          status: 'na',
          trigger_kind: 'na',
          new_buy_halt: false,
          read_error: null,
          latched: false,
          de_risk_existing_positions: false,
          target_exposure_pct: null,
          drawdown,
          halt_threshold: validThreshold,
          peak_nav: parsedRow.peak_nav,
          last_nav: parsedRow.last_nav,
          updated_at: parsedRow.updated_at,
          reason_code: 'p9_nav_stale',
          reason_detail: null,
        },
      }
    }

    return {
      row: parsedRow,
      navStale: false,
      state: {
        status: 'ok',
        trigger_kind: 'none',
        new_buy_halt: false,
        read_error: null,
        latched: false,
        de_risk_existing_positions: false,
        target_exposure_pct: null,
        drawdown,
        halt_threshold: validThreshold,
        peak_nav: parsedRow.peak_nav,
        last_nav: parsedRow.last_nav,
        updated_at: parsedRow.updated_at,
        reason_code: 'p9_ok',
        reason_detail: null,
      },
    }
  } catch (error) {
    const msg = errorMessage(error)
    return {
      row: null,
      navStale: false,
      state: {
        status: 'fail',
        trigger_kind: 'fail_closed',
        new_buy_halt: true,
        read_error: msg,
        latched: false,
        de_risk_existing_positions: false,
        target_exposure_pct: null,
        drawdown: null,
        halt_threshold: validThreshold,
        peak_nav: null,
        last_nav: null,
        updated_at: null,
        reason_code: 'p9_fail_closed',
        reason_detail: `P9 risk unavailable: ${msg}`,
      },
    }
  }
}

async function readFreshAccountBaseline(
  paperDb: D1Database,
  accountId: number,
  tradeDate: string,
  previousSession: string,
): Promise<{ date: string; total_value: number } | null> {
  const row = await paperDb.prepare(
    `SELECT a.initial_cash AS initial_cash,
      (SELECT COUNT(*) FROM paper_daily_snapshots s WHERE s.account_id=a.id) AS snapshots,
      (SELECT COUNT(*) FROM paper_orders o WHERE o.account_id=a.id AND date(o.created_at,'+8 hours')<?) AS orders
     FROM paper_accounts a WHERE a.id=?`,
  ).bind(tradeDate, accountId).first<{ initial_cash: number; snapshots: number; orders: number }>()
  if (!row || Number(row.snapshots) !== 0 || Number(row.orders) !== 0) return null
  return { date: previousSession, total_value: Number(row.initial_cash) }
}

async function readP8State(
  paperDb: D1Database,
  coreDb: D1Database,
  kv: KVNamespace | undefined,
  riskCfg: RiskConfig,
  riskCfgUnavailable: boolean,
  deps: LegacyLayerDeps,
  accountId: number,
  tradeDate: string,
  isIntraday: boolean,
  p9Row: P9Row | null,
  p9NavStale: boolean,
  p5Sessions: string[] | null,
  p1Snapshots: SnapshotRow[],
): Promise<AccountRiskP8State> {
  const limitAbs = riskCfgUnavailable ? null : finiteNumber(riskCfg.portfolio.dailyPnlLossLimit)
  const limitPct = riskCfgUnavailable ? null : finiteNumber(riskCfg.portfolio.dailyPnlLossLimitPct)

  const makeNa = (reasonCode: string): AccountRiskP8State => ({
    status: 'na',
    trigger_kind: 'na',
    new_buy_halt: false,
    read_error: null,
    basis: 'awaiting_session',
    pnl: null,
    pnl_pct: null,
    limit_abs: limitAbs,
    limit_pct: limitPct,
    hit_abs: false,
    hit_pct: false,
    previous_session: null,
    previous_nav: null,
    current_nav: null,
    updated_at: null,
    reason_code: reasonCode,
    reason_detail: null,
  })

  const makeFailClosed = (
    msg: string,
    detail: string,
    partial?: { previousSession?: string | null; previousNav?: number | null; currentNav?: number | null; updatedAt?: string | null },
  ): AccountRiskP8State => ({
    status: 'fail',
    trigger_kind: 'fail_closed',
    new_buy_halt: true,
    read_error: msg,
    basis: 'error',
    pnl: null,
    pnl_pct: null,
    limit_abs: limitAbs,
    limit_pct: limitPct,
    hit_abs: false,
    hit_pct: false,
    previous_session: partial?.previousSession ?? null,
    previous_nav: partial?.previousNav ?? null,
    current_nav: partial?.currentNav ?? null,
    updated_at: partial?.updatedAt ?? null,
    reason_code: 'p8_fail_closed',
    reason_detail: detail,
  })

  if (riskCfgUnavailable) {
    return makeFailClosed('risk_config_unavailable', 'P8 risk check unavailable: risk_config_unavailable')
  }

  try {
    let context: DailyPnlContext
    let basis: 'p9_last_nav' | 'daily_snapshot'
    let previousNav: number | null = null
    let updatedAt: string | null = null

    if (isIntraday) {
      // SPEC §3.4: P8 only evaluates intraday when today's P9 row exists; otherwise return na.
      if (!p9Row) {
        return makeNa('p8_awaiting_session')
      }
      const previousSession = (p5Sessions && p5Sessions.length >= 2 && p5Sessions[0] === tradeDate)
        ? p5Sessions[1]
        : await getPrevTradingDay(coreDb, kv, tradeDate)
      context = {
        tradeDate,
        previousSession,
        currentNav: p9Row.last_nav,
        netExternalFlow: 0,
      }
      basis = 'p9_last_nav'
      updatedAt = p9Row.updated_at
    } else {
      // Post-close / off-session: evaluate only if today's daily snapshot is already written.
      const { results: snaps } = await paperDb.prepare(
        'SELECT date, total_value FROM paper_daily_snapshots WHERE account_id=? AND date<=? ORDER BY date DESC LIMIT 2',
      ).bind(accountId, tradeDate).all<SnapshotRow>()
      if (!snaps || snaps.length < 2 || String(snaps[0].date) !== tradeDate) {
        return makeNa('p8_awaiting_session')
      }
      const todayNav = finiteNumber(snaps[0].total_value)
      const prevNav = finiteNumber(snaps[1].total_value)
      if (todayNav == null || todayNav <= 0 || prevNav == null || prevNav <= 0) {
        return makeFailClosed(
          'daily_snapshot_invalid',
          'P8 risk check unavailable: daily_snapshot_invalid',
          { previousSession: String(snaps[1].date), previousNav: prevNav, currentNav: todayNav },
        )
      }
      context = {
        tradeDate,
        previousSession: String(snaps[1].date),
        currentNav: todayNav,
        netExternalFlow: 0,
      }
      previousNav = prevNav
      basis = 'daily_snapshot'
    }

    const p8Result = await checkP8DailyPnl(paperDb, riskCfg, deps, context)
    if (p8Result?.halt && p8Result.reason?.startsWith('P8 risk check unavailable:')) {
      return makeFailClosed(p8Result.reason, p8Result.reason, {
        previousSession: context.previousSession,
        previousNav,
        currentNav: context.currentNav,
        updatedAt,
      })
    }

    if (previousNav == null) {
      const fromP1 = p1Snapshots.find((s) => s.date === context.previousSession)
      if (fromP1 && Number.isFinite(fromP1.total_value) && fromP1.total_value > 0) {
        previousNav = fromP1.total_value
      } else {
        const ydayRow = await paperDb.prepare(
          'SELECT date, total_value FROM paper_daily_snapshots WHERE account_id=? AND date=?',
        ).bind(accountId, context.previousSession).first<SnapshotRow>()
        const resolvedYday = ydayRow
          ? { date: String(ydayRow.date), total_value: Number(ydayRow.total_value) }
          : await readFreshAccountBaseline(paperDb, accountId, context.tradeDate, context.previousSession)
        if (!resolvedYday || !(resolvedYday.total_value > 0)) {
          const msg = `previous_session_snapshot_missing:${context.previousSession}`
          return makeFailClosed(msg, `P8 risk check unavailable: ${msg}`, {
            previousSession: context.previousSession,
            currentNav: context.currentNav,
            updatedAt,
          })
        }
        previousNav = resolvedYday.total_value
      }
    }

    const pnl = context.currentNav - previousNav - context.netExternalFlow
    const pnlPct = pnl / previousNav
    const hitAbs = limitAbs != null ? pnl <= limitAbs : false
    const hitPct = limitPct != null ? pnlPct <= limitPct : false
    const halted = Boolean(p8Result?.halt)

    // Preserve already-triggered P8 halt even when the underlying P9 valuation has gone stale (CR r2 F1 #4).
    if (!halted && basis === 'p9_last_nav' && p9NavStale) {
      return {
        status: 'na',
        trigger_kind: 'na',
        new_buy_halt: false,
        read_error: null,
        basis,
        pnl,
        pnl_pct: pnlPct,
        limit_abs: limitAbs,
        limit_pct: limitPct,
        hit_abs: hitAbs,
        hit_pct: hitPct,
        previous_session: context.previousSession,
        previous_nav: previousNav,
        current_nav: context.currentNav,
        updated_at: updatedAt,
        reason_code: 'p8_nav_stale',
        reason_detail: null,
      }
    }

    return {
      status: halted ? 'fail' : 'ok',
      trigger_kind: halted ? 'breach' : 'none',
      new_buy_halt: halted,
      read_error: null,
      basis,
      pnl,
      pnl_pct: pnlPct,
      limit_abs: limitAbs,
      limit_pct: limitPct,
      hit_abs: hitAbs,
      hit_pct: hitPct,
      previous_session: context.previousSession,
      previous_nav: previousNav,
      current_nav: context.currentNav,
      updated_at: updatedAt,
      reason_code: halted ? 'p8_daily_pnl_halt' : 'p8_ok',
      reason_detail: halted ? (p8Result?.reason ?? null) : null,
    }
  } catch (error) {
    const msg = errorMessage(error)
    return makeFailClosed(msg, `P8 risk check unavailable: ${msg}`)
  }
}

async function readCooldownsState(
  kv: KVNamespace | undefined,
  coreDb: D1Database,
  nowMs: number,
): Promise<AccountRiskCooldownsState> {
  if (!kv || typeof (kv as any).list !== 'function') {
    return { status: 'error', error: 'kv_cooldown_list_unavailable', items: [] }
  }

  try {
    const activeKeys: Array<{ name: string; symbol: string; expiration?: number }> = []
    let cursor: string | undefined
    for (let page = 0; page < 50; page++) {
      const listed: any = await kv.list({ prefix: COOLDOWN_PREFIX, ...(cursor ? { cursor } : {}) })
      if (!listed || !Array.isArray(listed.keys)) {
        throw new Error('kv_cooldown_list_invalid')
      }
      for (const key of listed.keys) {
        if (typeof key?.expiration === 'number' && Number.isFinite(key.expiration) && key.expiration * 1000 <= nowMs) {
          continue
        }
        const name = String(key?.name ?? '')
        if (!name.startsWith(COOLDOWN_PREFIX)) continue
        const symbol = name.slice(COOLDOWN_PREFIX.length).trim()
        if (!symbol) continue
        activeKeys.push({
          name,
          symbol,
          expiration: typeof key.expiration === 'number' && Number.isFinite(key.expiration) ? key.expiration : undefined,
        })
      }
      if (listed.list_complete || !listed.cursor) break
      cursor = listed.cursor
    }

    if (activeKeys.length === 0) {
      return { status: 'ok', error: null, items: [] }
    }

    const payloads = await Promise.all(
      activeKeys.map(async (entry) => {
        const raw = await kv.get(entry.name, 'json') as Record<string, unknown> | null
        return { entry, raw }
      }),
    )

    const liveEntries = payloads.filter(({ raw }) => raw !== null)
    const symbols = [...new Set(liveEntries.map(({ entry }) => entry.symbol))]
    const nameMap = new Map<string, string>()
    if (symbols.length > 0) {
      try {
        const placeholders = symbols.map(() => '?').join(',')
        const { results } = await coreDb.prepare(
          `SELECT symbol, name FROM stocks WHERE symbol IN (${placeholders})`,
        ).bind(...symbols).all<{ symbol: string; name: string }>()
        for (const row of results ?? []) {
          if (row?.symbol && row?.name) nameMap.set(String(row.symbol), String(row.name))
        }
      } catch {
        // Stock display name fallback to symbol; never hide active cooldowns.
      }
    }

    const items: AccountRiskCooldownItem[] = liveEntries.map(({ entry, raw }) => {
      const obj = (raw && typeof raw === 'object' && !Array.isArray(raw)) ? raw : {}
      const days = finiteNumber(obj.days)
      const setAt = typeof obj.set_at === 'string' && obj.set_at.trim() ? obj.set_at.trim() : null
      const category = typeof obj.category === 'string' && obj.category.trim() ? obj.category.trim() : 'Unknown'

      let expiresAt: string | null = null
      if (entry.expiration != null) {
        expiresAt = new Date(entry.expiration * 1000).toISOString()
      } else if (setAt && days != null && days > 0) {
        const setMs = Date.parse(setAt)
        if (Number.isFinite(setMs)) {
          expiresAt = new Date(setMs + days * TRADING_DAY_SECONDS * 1000).toISOString()
        }
      }

      return {
        symbol: entry.symbol,
        name: nameMap.get(entry.symbol) ?? entry.symbol,
        category,
        days,
        set_at: setAt,
        expires_at: expiresAt,
        expires_date_tw: formatTwMonthDay(expiresAt),
      }
    })

    items.sort((a, b) => {
      const aSet = a.set_at ?? ''
      const bSet = b.set_at ?? ''
      if (aSet !== bSet) return bSet.localeCompare(aSet)
      return a.symbol.localeCompare(b.symbol)
    })

    return { status: 'ok', error: null, items }
  } catch (error) {
    return {
      status: 'error',
      error: `kv_cooldown_read_failed:${errorMessage(error)}`,
      items: [],
    }
  }
}

async function readStopDayFreezeState(
  kv: KVNamespace | undefined,
  tradeDate: string,
): Promise<AccountRiskStopDayFreezeState> {
  if (!kv) {
    return {
      status: 'error',
      error: 'kv_stop_day_freeze_unavailable',
      active: false,
      trigger_symbol: null,
      category: null,
      set_at: null,
    }
  }
  try {
    const raw = await kv.get(`paper:stop_day_freeze:${tradeDate}`, 'json') as Record<string, unknown> | null
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
      return {
        status: 'ok',
        error: null,
        active: false,
        trigger_symbol: null,
        category: null,
        set_at: null,
      }
    }
    return {
      status: 'ok',
      error: null,
      active: true,
      trigger_symbol: typeof raw.trigger_symbol === 'string' ? raw.trigger_symbol : null,
      category: typeof raw.category === 'string' ? raw.category : null,
      set_at: typeof raw.set_at === 'string' ? raw.set_at : null,
    }
  } catch (error) {
    return {
      status: 'error',
      error: `kv_stop_day_freeze_read_failed:${errorMessage(error)}`,
      active: false,
      trigger_symbol: null,
      category: null,
      set_at: null,
    }
  }
}

export function isAccountRiskStateCacheable(state: AccountRiskStateResponse): boolean {
  return (
    state.p1.trigger_kind !== 'fail_closed'
    && state.p5.trigger_kind !== 'fail_closed'
    && state.p8.trigger_kind !== 'fail_closed'
    && state.p9.trigger_kind !== 'fail_closed'
    && state.cooldowns_state.status === 'ok'
    && state.stop_day_freeze.status === 'ok'
  )
}

export async function loadAccountRiskState(params: LoadAccountRiskStateParams): Promise<AccountRiskStateResponse> {
  const { paperDb, coreDb, kv } = params
  const nowMs = params.nowMs ?? paperExecutionNow()
  const accountId = params.accountId ?? paperAccountId()
  const asOf = new Date(nowMs).toISOString()
  const tradeDate = new Date(nowMs + TW_OFFSET_MS).toISOString().slice(0, 10)
  const cutoff = accountRiskCutoff(nowMs)
  const isIntraday = cutoff.snapshotsBefore !== null
  const cutoffMode = isIntraday ? 'intraday_before_open' : 'post_close_or_off_session'

  let tradingCfg: TradingConfig | null = null
  let tradingCfgError: string | null = null
  const [riskCfg] = await Promise.all([
    getRiskConfig(kv),
    (async () => {
      if (!kv) {
        tradingCfgError = 'kv_binding_missing'
        return
      }
      try {
        tradingCfg = await getTradingConfig(kv)
      } catch (error) {
        tradingCfgError = errorMessage(error)
      }
    })(),
  ])

  const riskCfgUnavailable = riskConfigUnavailable(riskCfg)
  const deps = buildDeps(tradingCfg)

  const [p1Res, p5Res, p9Res, cooldownsState, stopDayFreeze] = await Promise.all([
    readP1State(paperDb, tradingCfg, tradingCfgError, riskCfg, riskCfgUnavailable, deps, accountId, cutoff.snapshotsBefore),
    readP5State(paperDb, coreDb, kv, tradingCfg, tradingCfgError, accountId, cutoff.sellsBefore, nowMs),
    readP9State(paperDb, riskCfg, riskCfgUnavailable, accountId, tradeDate, nowMs),
    readCooldownsState(kv, coreDb, nowMs),
    readStopDayFreezeState(kv, tradeDate),
  ])

  const p8 = await readP8State(
    paperDb,
    coreDb,
    kv,
    riskCfg,
    riskCfgUnavailable,
    deps,
    accountId,
    tradeDate,
    isIntraday,
    p9Res.row,
    p9Res.navStale,
    p5Res.sessions,
    p1Res.snapshots,
  )

  const expectedPrevTradeDate = (p5Res.sessions && p5Res.sessions.length >= 2 && p5Res.sessions[0] === tradeDate)
    ? p5Res.sessions[1]
    : kv
      ? await getPrevTradingDay(coreDb, kv, tradeDate).catch(() => null)
      : null
  const p1: AccountRiskP1State = {
    ...p1Res.state,
    expected_nav_date: isIntraday ? expectedPrevTradeDate : tradeDate,
  }
  const p5 = p5Res.state
  const p9 = p9Res.state

  const haltLayers: string[] = []
  const haltReasons: string[] = []
  const triggeredLayers: string[] = []

  const layerPairs: Array<[string, { status: AccountRiskLayerStatus; new_buy_halt: boolean; trigger_kind: AccountRiskTriggerKind; reason_detail: string | null }]> = [
    ['P1', p1],
    ['P5', p5],
    ['P8', p8],
    ['P9', p9],
  ]

  let hasNaLayer = false
  for (const [id, layer] of layerPairs) {
    if (layer.status === 'na' || layer.trigger_kind === 'na') {
      hasNaLayer = true
    }
    if (layer.trigger_kind === 'scale' || layer.trigger_kind === 'breach' || layer.trigger_kind === 'fail_closed') {
      triggeredLayers.push(id)
    }
    if (layer.new_buy_halt) {
      haltLayers.push(id)
      if (layer.reason_detail) haltReasons.push(`[${id}] ${layer.reason_detail}`)
    }
  }

  // P1/P5 combined multiplier (aligned with mergeTotalExposure; fail-closed leaves exposure_scale=null so it never alters scale).
  let accountExposureScale = 1
  if (p1.exposure_scale != null && Number.isFinite(p1.exposure_scale)) {
    accountExposureScale = Math.min(accountExposureScale, p1.exposure_scale)
  }
  if (p5.exposure_scale != null && Number.isFinite(p5.exposure_scale)) {
    accountExposureScale = Math.min(accountExposureScale, p5.exposure_scale)
  }

  const newBuyHalt = haltLayers.length > 0
  const hasReadError = !isAccountRiskStateCacheable({
    status: 'success',
    as_of: asOf,
    trade_date: tradeDate,
    cutoff_mode: cutoffMode,
    overall: {
      status: 'ok',
      new_buy_halt: false,
      halt_layers: [],
      account_exposure_scale: accountExposureScale,
      p9_target_exposure_pct: p9.target_exposure_pct,
      de_risk_existing_positions: p9.de_risk_existing_positions,
      triggered_layers: triggeredLayers,
      halt_reasons: haltReasons,
    },
    p1,
    p5,
    p8,
    p9,
    cooldowns_state: cooldownsState,
    stop_day_freeze: stopDayFreeze,
  })

  // CR r2 F1 #5: if any layer is `na` (missing snapshot/P9 row or stale valuation), overall MUST NOT be 'ok'.
  const overallStatus: AccountRiskLayerStatus = (newBuyHalt || hasReadError)
    ? 'fail'
    : triggeredLayers.length > 0
      ? 'warn'
      : hasNaLayer
        ? 'na'
        : 'ok'

  return {
    status: 'success',
    as_of: asOf,
    trade_date: tradeDate,
    cutoff_mode: cutoffMode,
    overall: {
      status: overallStatus,
      new_buy_halt: newBuyHalt,
      halt_layers: haltLayers,
      account_exposure_scale: accountExposureScale,
      p9_target_exposure_pct: p9.target_exposure_pct,
      de_risk_existing_positions: p9.de_risk_existing_positions,
      triggered_layers: triggeredLayers,
      halt_reasons: haltReasons,
    },
    p1,
    p5,
    p8,
    p9,
    cooldowns_state: cooldownsState,
    stop_day_freeze: stopDayFreeze,
  }
}
