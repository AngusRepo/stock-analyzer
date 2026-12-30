import { paperExecutionDate } from './paperExecutionScope'
import type { RiskConfig } from './riskConfig'
import type { CircuitBreakerState, LegacyLayerDeps } from './riskTypes'

export interface IntradayNavState {
  tradeDate: string
  peakNav: number
  lastNav: number
  halted: boolean
  updatedAt: string
}

export interface IntradayDrawdownEvaluation {
  state: IntradayNavState
  drawdown: number
  triggered: boolean
}

function finitePositive(value: unknown): number | null {
  const parsed = Number(value)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : null
}

export function evaluateIntradayDrawdown(params: {
  tradeDate: string
  currentNav: number
  currentNavUpperBound?: number
  previous: IntradayNavState | null
  haltThreshold: number
  nowIso?: string
}): IntradayDrawdownEvaluation {
  const currentNav = finitePositive(params.currentNav)
  if (currentNav == null) throw new Error('intraday_nav_invalid')
  const previousPeak = params.previous?.tradeDate === params.tradeDate
    ? finitePositive(params.previous.peakNav)
    : null
  const upper = params.currentNavUpperBound === undefined ? currentNav : finitePositive(params.currentNavUpperBound)
  if (upper == null || upper < currentNav) throw new Error('intraday_nav_bound_invalid')
  // Conservative interval comparison: current lower value versus historical
  // upper peak. Uncertainty can tighten risk, never hide a potential drawdown.
  const peakNav = Math.max(previousPeak ?? upper, upper)
  const drawdown = peakNav > 0 ? (peakNav - currentNav) / peakNav : 0
  const drawdownTriggered = drawdown >= Math.max(0, params.haltThreshold)
  const halted = params.previous?.tradeDate === params.tradeDate && params.previous.halted === true
    ? true
    : drawdownTriggered
  return {
    state: {
      tradeDate: params.tradeDate,
      peakNav,
      lastNav: currentNav,
      halted,
      updatedAt: params.nowIso ?? paperExecutionDate().toISOString(),
    },
    drawdown,
    triggered: halted,
  }
}

function p9HaltState(state: IntradayNavState, deps: LegacyLayerDeps): CircuitBreakerState {
  const drawdown = state.peakNav > 0 ? (state.peakNav - state.lastNav) / state.peakNav : 0
  const reason = `P9 intraday drawdown halt latched for ${state.tradeDate}: ${(drawdown * 100).toFixed(2)}%`
  return {
    ...deps.defaults,
    halt: true,
    maxPositionPct: 0,
    buyConfThreshold: 1,
    sellConfThreshold: 1,
    targetExposurePct: 0,
    deRiskExistingPositions: true,
    triggeredLayers: ['P9'],
    haltReasons: [`[P9] ${reason}`],
    reason,
  }
}

export function unavailableP9Risk(deps: LegacyLayerDeps, reason: string): CircuitBreakerState {
  return { ...deps.defaults, halt: true, maxPositionPct: 0, buyConfThreshold: 1,
    targetExposurePct: null, deRiskExistingPositions: false, triggeredLayers: ['P9'],
    haltReasons: ['[P9] ' + reason], reason: 'P9 risk unavailable: ' + reason }
}

interface P9Row { account_id: number; trade_date: string; peak_nav: number; last_nav: number; halted: number; updated_at: string }
function primaryP9(db: D1Database) {
  // Native D1 without Sessions routes to primary. Explicit sessions must start there too.
  const native = db as D1Database & { withSession?: (constraint: string) => Pick<D1Database, 'prepare'> }
  return native.withSession ? native.withSession('first-primary') : native
}
function navState(row: P9Row): IntradayNavState {
  if (!Number.isFinite(row.peak_nav) || row.peak_nav <= 0 || !Number.isFinite(row.last_nav)
    || row.last_nav <= 0 || row.peak_nav < row.last_nav || ![0,1].includes(row.halted)) throw new Error('p9_state_invalid')
  return {tradeDate: row.trade_date, peakNav: row.peak_nav, lastNav: row.last_nav,
    halted: row.halted === 1, updatedAt: row.updated_at}
}
async function readOrAdoptP9(db: D1Database, kv: KVNamespace, accountId: number, tradeDate: string): Promise<IntradayNavState | null> {
  const row = await primaryP9(db).prepare('SELECT account_id,trade_date,peak_nav,last_nav,halted,updated_at FROM paper_intraday_nav_risk_v1 WHERE account_id=? AND trade_date=?')
    .bind(accountId,tradeDate).first<P9Row>()
  if (row) return navState(row)
  // Legacy KV was global: only the formal account may adopt it. A read error cannot seed a clean state.
  if (accountId !== 1) return null
  const legacy = await kv.get(`risk:intraday_nav_peak:${tradeDate}`, 'json') as IntradayNavState | null
  if (legacy === null) return null
  if (legacy.tradeDate !== tradeDate || typeof legacy.halted !== 'boolean'
    || finitePositive(legacy.peakNav) == null || finitePositive(legacy.lastNav) == null
    || legacy.peakNav < legacy.lastNav) throw new Error('p9_legacy_state_invalid')
  const saved = await primaryP9(db).prepare(`INSERT INTO paper_intraday_nav_risk_v1
    (account_id,trade_date,peak_nav,last_nav,halted,updated_at) VALUES (?,?,?,?,?,?)
    ON CONFLICT(account_id,trade_date) DO UPDATE SET
      peak_nav=MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav),
      halted=MAX(paper_intraday_nav_risk_v1.halted,excluded.halted)
    RETURNING account_id,trade_date,peak_nav,last_nav,halted,updated_at`)
    .bind(accountId,tradeDate,legacy.peakNav,legacy.lastNav,legacy.halted ? 1 : 0,legacy.updatedAt).first<P9Row>()
  if (!saved) throw new Error('p9_legacy_adoption_unacknowledged')
  return navState(saved)
}

export async function readP9IntradayHalt(
  db: D1Database, kv: KVNamespace, accountId: number, tradeDate: string, deps: LegacyLayerDeps,
): Promise<CircuitBreakerState | null> {
  try {
    if (!Number.isInteger(accountId) || accountId <= 0 || !/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) throw new Error('p9_scope_invalid')
    const state = await readOrAdoptP9(db,kv,accountId,tradeDate)
    return state?.halted ? p9HaltState(state,deps) : null
  } catch { return unavailableP9Risk(deps,'authoritative_state_read_failed') }
}

export interface CheckP9IntradayDrawdownOptions {
  /**
   * Whether this round's NAV may seed or raise today's committed P9 peak.
   * Must be `false` whenever any holding is valued via a previous-session close
   * or pre-halt close fallback (so an overnight gap or resume-day gap is never
   * misread as an intraday drawdown).
   */
  allowPeakUpdate: boolean
  currentNavUpperBound?: number
  /**
   * Card #1023 gate for NEWLY triggering P9 (halted 0 -> 1) when any holding used
   * `prev_close` (or `intraday_last` KV read failed):
   * - `undefined`: standard behavior (bit-for-bit identical to main).
   * - `null`: upper bound is uncomputable; never newly trigger P9 (existing latch preserved).
   * - `number` (>= currentNav): conservative upper-bound NAV; newly trigger P9 ONLY if
   *   `(committedPeak - newTriggerProofNav) / committedPeak >= threshold`.
   */
  newTriggerProofNav?: number | null
}

export interface P9DeferredNewTriggerDetail {
  peakNav: number
  currentNav: number
  proofNav: number | null
  threshold: number
  apparentDrawdown: number
  proofDrawdown: number | null
}

export async function checkP9IntradayDrawdown(
  db: D1Database, kv: KVNamespace, accountId: number, tradeDate: string, currentNav: number,
  riskConfig: RiskConfig, deps: LegacyLayerDeps, options: CheckP9IntradayDrawdownOptions,
): Promise<{
  state: CircuitBreakerState | null
  evaluation: IntradayDrawdownEvaluation | null
  newTriggerDeferred?: boolean
  deferredDetail?: P9DeferredNewTriggerDetail
}> {
  try {
    if (!Number.isInteger(accountId) || accountId <= 0 || !/^\d{4}-\d{2}-\d{2}$/.test(tradeDate)) throw new Error('p9_scope_invalid')
    const lower = finitePositive(currentNav), upper = finitePositive(options.currentNavUpperBound ?? currentNav)
    const threshold = riskConfig.portfolio.intradayDrawdownHalt
    if (lower == null || upper == null || upper < lower || !Number.isFinite(threshold) || threshold <= 0 || threshold > 1) throw new Error('p9_input_invalid')
    const hasProofGate = options.newTriggerProofNav !== undefined
    let proofNav: number | null = null
    if (hasProofGate && options.newTriggerProofNav !== null) {
      proofNav = finitePositive(options.newTriggerProofNav)
      if (proofNav == null || proofNav < lower) throw new Error('p9_input_invalid')
    }
    const existing = await readOrAdoptP9(db,kv,accountId,tradeDate)
    if (!options.allowPeakUpdate && !existing) {
      return {state:null,evaluation:null}
    }
    const effectiveLower = options.allowPeakUpdate ? lower : Math.min(lower, existing!.peakNav)
    const effectiveUpper = options.allowPeakUpdate ? upper : Math.min(upper, existing!.peakNav)
    const now = paperExecutionDate().toISOString()
    let row: P9Row | null
    if (!hasProofGate) {
      // Standard path (all live quotes / intraday_last / confirmed halt): bit-for-bit identical to main.
      // A single write evaluates the latest committed peak and OR-latches halt. Concurrent/stale callers cannot lower either.
      row = await primaryP9(db).prepare(`INSERT INTO paper_intraday_nav_risk_v1
        (account_id,trade_date,peak_nav,last_nav,halted,updated_at) VALUES (?,?,?,?,?,?)
        ON CONFLICT(account_id,trade_date) DO UPDATE SET
          peak_nav=MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav),
          last_nav=excluded.last_nav,
          halted=MAX(paper_intraday_nav_risk_v1.halted,
            CASE WHEN (MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav)-excluded.last_nav)/MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav)>=? THEN 1 ELSE 0 END),
          updated_at=excluded.updated_at
        RETURNING account_id,trade_date,peak_nav,last_nav,halted,updated_at`)
        .bind(accountId,tradeDate,effectiveUpper,effectiveLower,(effectiveUpper-effectiveLower)/effectiveUpper >= threshold ? 1 : 0,now,threshold).first<P9Row>()
    } else {
      // Card #1023 guarded path: preserve any existing latch (`halted=1`), never raise peak when
      // `allowPeakUpdate=false`, and ONLY newly flip `halted` 0 -> 1 when `proofNav` is computable
      // AND `(latestPeak - proofNav) / latestPeak >= threshold`. Never overwrite `last_nav` with an
      // unconfirmed prev_close breach when new trigger is deferred.
      // Drawdown is compared by multiplication: the PG translation refuses a bound parameter inside a division.
      const allowNewTriggerBit = proofNav != null ? 1 : 0
      const proofCompareNav = proofNav ?? effectiveUpper
      const insertHalted = allowNewTriggerBit === 1 && (effectiveUpper - proofCompareNav) / effectiveUpper >= threshold ? 1 : 0
      row = await primaryP9(db).prepare(`INSERT INTO paper_intraday_nav_risk_v1
        (account_id,trade_date,peak_nav,last_nav,halted,updated_at) VALUES (?,?,?,?,?,?)
        ON CONFLICT(account_id,trade_date) DO UPDATE SET
          peak_nav=MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav),
          last_nav=CASE
            WHEN paper_intraday_nav_risk_v1.halted=1
              OR (?=1 AND MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav)-?>=?*MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav))
              OR (MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav)-excluded.last_nav)/MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav)<?
            THEN excluded.last_nav
            ELSE paper_intraday_nav_risk_v1.last_nav
          END,
          halted=MAX(paper_intraday_nav_risk_v1.halted,
            CASE WHEN ?=1 AND MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav)-?>=?*MAX(paper_intraday_nav_risk_v1.peak_nav,excluded.peak_nav) THEN 1 ELSE 0 END),
          updated_at=excluded.updated_at
        RETURNING account_id,trade_date,peak_nav,last_nav,halted,updated_at`)
        .bind(
          accountId, tradeDate, effectiveUpper, effectiveLower, insertHalted, now,
          allowNewTriggerBit, proofCompareNav, threshold, threshold,
          allowNewTriggerBit, proofCompareNav, threshold,
        ).first<P9Row>()
    }
    if (!row) throw new Error('p9_write_unacknowledged')
    const state = navState(row)
    const evaluation = {state, drawdown:(state.peakNav-state.lastNav)/state.peakNav, triggered:state.halted}
    // Observation only. Failed mirrors never reset or hide the authoritative halt.
    await kv.put(`risk:p9:${accountId}:${tradeDate}`,JSON.stringify(state),{expirationTtl:3*86400}).catch(()=>undefined)
    const apparentDrawdown = state.peakNav > 0 ? (state.peakNav - effectiveLower) / state.peakNav : 0
    const newTriggerDeferred = hasProofGate && !state.halted && apparentDrawdown >= threshold
    return {
      state: state.halted ? p9HaltState(state, deps) : null,
      evaluation,
      ...(newTriggerDeferred ? {
        newTriggerDeferred: true,
        deferredDetail: {
          peakNav: state.peakNav,
          currentNav: lower,
          proofNav,
          threshold,
          apparentDrawdown,
          proofDrawdown: proofNav != null && state.peakNav > 0 ? (state.peakNav - proofNav) / state.peakNav : null,
        },
      } : {}),
    }
  } catch { return {state:unavailableP9Risk(deps,'authoritative_state_update_failed'),evaluation:null} }
}

export function mergeIntradayPortfolioRisk(
  base: CircuitBreakerState,
  overlay: CircuitBreakerState | null,
): CircuitBreakerState {
  if (!overlay) return base
  const baseTarget = base.targetExposurePct == null ? 1 : base.targetExposurePct
  const overlayTarget = overlay.targetExposurePct == null ? 1 : overlay.targetExposurePct
  return {
    ...base,
    halt: base.halt || overlay.halt,
    maxPositionPct: Math.min(base.maxPositionPct, overlay.maxPositionPct),
    buyConfThreshold: Math.max(base.buyConfThreshold, overlay.buyConfThreshold),
    sellConfThreshold: Math.max(base.sellConfThreshold, overlay.sellConfThreshold),
    targetExposurePct: Math.min(baseTarget, overlayTarget),
    deRiskExistingPositions: Boolean(base.deRiskExistingPositions || overlay.deRiskExistingPositions),
    triggeredLayers: [...new Set([...(base.triggeredLayers ?? []), ...(overlay.triggeredLayers ?? [])])],
    haltReasons: [...new Set([...(base.haltReasons ?? []), ...(overlay.haltReasons ?? [])])],
    reason: [base.reason, overlay.reason].filter(Boolean).join(' | '),
  }
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants (additive only; D1 runtime untouched).
// Concurrency note: `paper_intraday_nav_risk_v1` has a single writer file (`intradayPortfolioRisk.ts`);
// both upserts are atomic single-row `ON CONFLICT (account_id, trade_date) DO UPDATE` (`single_row`).
// Scalar SQLite `MAX(a, b)` is translated with explicit NULL propagation (SPEC PG007) instead of `GREATEST`.
export const PAPER_P9_INTRADAY_NAV_READ_PG_SQL =
  'SELECT account_id, trade_date, peak_nav, last_nav, halted, updated_at ' +
  'FROM paper.paper_intraday_nav_risk_v1 WHERE account_id = $1 AND trade_date = $2'

export const PAPER_P9_INTRADAY_NAV_ADOPT_UPSERT_PG_SQL = `INSERT INTO paper.paper_intraday_nav_risk_v1
  (account_id, trade_date, peak_nav, last_nav, halted, updated_at)
  VALUES ($1, $2, $3, $4, $5, $6)
  ON CONFLICT (account_id, trade_date) DO UPDATE SET
    peak_nav = CASE
      WHEN paper_intraday_nav_risk_v1.peak_nav IS NULL OR EXCLUDED.peak_nav IS NULL THEN NULL
      WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav THEN paper_intraday_nav_risk_v1.peak_nav
      ELSE EXCLUDED.peak_nav
    END,
    halted = CASE
      WHEN paper_intraday_nav_risk_v1.halted IS NULL OR EXCLUDED.halted IS NULL THEN NULL
      WHEN paper_intraday_nav_risk_v1.halted >= EXCLUDED.halted THEN paper_intraday_nav_risk_v1.halted
      ELSE EXCLUDED.halted
    END
  RETURNING account_id, trade_date, peak_nav, last_nav, halted, updated_at`

export const PAPER_P9_INTRADAY_NAV_CHECK_UPSERT_PG_SQL = `INSERT INTO paper.paper_intraday_nav_risk_v1
  (account_id, trade_date, peak_nav, last_nav, halted, updated_at)
  VALUES ($1, $2, $3, $4, $5, $6)
  ON CONFLICT (account_id, trade_date) DO UPDATE SET
    peak_nav = CASE
      WHEN paper_intraday_nav_risk_v1.peak_nav IS NULL OR EXCLUDED.peak_nav IS NULL THEN NULL
      WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav THEN paper_intraday_nav_risk_v1.peak_nav
      ELSE EXCLUDED.peak_nav
    END,
    last_nav = EXCLUDED.last_nav,
    halted = CASE
      WHEN paper_intraday_nav_risk_v1.halted IS NULL THEN NULL
      WHEN (CASE
        WHEN paper_intraday_nav_risk_v1.peak_nav IS NULL OR EXCLUDED.peak_nav IS NULL THEN NULL
        WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav THEN paper_intraday_nav_risk_v1.peak_nav
        ELSE EXCLUDED.peak_nav
      END) IS NULL THEN NULL
      WHEN paper_intraday_nav_risk_v1.halted >= (
        CASE WHEN ((
          CASE
            WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav THEN paper_intraday_nav_risk_v1.peak_nav
            ELSE EXCLUDED.peak_nav
          END
        ) - EXCLUDED.last_nav) / (
          CASE
            WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav THEN paper_intraday_nav_risk_v1.peak_nav
            ELSE EXCLUDED.peak_nav
          END
        ) >= $7 THEN 1 ELSE 0 END
      ) THEN paper_intraday_nav_risk_v1.halted
      ELSE (
        CASE WHEN ((
          CASE
            WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav THEN paper_intraday_nav_risk_v1.peak_nav
            ELSE EXCLUDED.peak_nav
          END
        ) - EXCLUDED.last_nav) / (
          CASE
            WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav THEN paper_intraday_nav_risk_v1.peak_nav
            ELSE EXCLUDED.peak_nav
          END
        ) >= $7 THEN 1 ELSE 0 END
      )
    END,
    updated_at = EXCLUDED.updated_at
  RETURNING account_id, trade_date, peak_nav, last_nav, halted, updated_at`

// Card #1023 guarded path twin. Same 13 bind positions as D1: $7/$11 = allow-new-trigger bit, $8/$12 = proof NAV,
// $9/$10/$13 = threshold. Every column read here is NOT NULL and halted is 0/1, so MAX(a, b) needs no NULL branch.
export const PAPER_P9_INTRADAY_NAV_GUARDED_UPSERT_PG_SQL = `INSERT INTO paper.paper_intraday_nav_risk_v1
  (account_id, trade_date, peak_nav, last_nav, halted, updated_at)
  VALUES ($1, $2, $3, $4, $5, $6)
  ON CONFLICT (account_id, trade_date) DO UPDATE SET
    peak_nav = CASE WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav
        THEN paper_intraday_nav_risk_v1.peak_nav ELSE EXCLUDED.peak_nav END,
    last_nav = CASE
      WHEN paper_intraday_nav_risk_v1.halted = 1
        OR ($7 = 1 AND (CASE WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav
        THEN paper_intraday_nav_risk_v1.peak_nav ELSE EXCLUDED.peak_nav END) - $8 >= $9 * (CASE WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav
        THEN paper_intraday_nav_risk_v1.peak_nav ELSE EXCLUDED.peak_nav END))
        OR ((CASE WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav
        THEN paper_intraday_nav_risk_v1.peak_nav ELSE EXCLUDED.peak_nav END) - EXCLUDED.last_nav) / (CASE WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav
        THEN paper_intraday_nav_risk_v1.peak_nav ELSE EXCLUDED.peak_nav END) < $10
      THEN EXCLUDED.last_nav
      ELSE paper_intraday_nav_risk_v1.last_nav
    END,
    halted = CASE
      WHEN paper_intraday_nav_risk_v1.halted = 1 THEN 1
      WHEN $11 = 1 AND (CASE WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav
        THEN paper_intraday_nav_risk_v1.peak_nav ELSE EXCLUDED.peak_nav END) - $12 >= $13 * (CASE WHEN paper_intraday_nav_risk_v1.peak_nav >= EXCLUDED.peak_nav
        THEN paper_intraday_nav_risk_v1.peak_nav ELSE EXCLUDED.peak_nav END) THEN 1
      ELSE 0
    END,
    updated_at = EXCLUDED.updated_at
  RETURNING account_id, trade_date, peak_nav, last_nav, halted, updated_at`
