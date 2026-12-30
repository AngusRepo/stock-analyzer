/**
 * riskTypes.ts — RiskFramework R1 (2026-04-21)
 *
 * 4-level risk framework types per RISK_FRAMEWORK_ARCHITECTURE.md.
 *   Level 1 System:   S1-S4 (kill switch, staleness, proxy health, clock)
 *   Level 2 Portfolio: P1-P7 (existing circuit breakers) + P8-P9 (R3)
 *   Level 3 Position: N1-N3 (sector / single-name / correlation, R3)
 *   Level 4 Order:    G5-G14 (fat finger / price band / lot size / ..., R3)
 *
 * R1 scope: only Level 2 P1-P7 extraction (existing behavior preserved,
 * legacy early-return semantics in paper.ts `checkCircuitBreakers()`).
 * R2 will migrate early-return → full-chain merge (halt=OR, posPct=MIN).
 */

export type RiskLevel = 'system' | 'portfolio' | 'position' | 'order'
export type MomentumZone = 'RED' | 'YELLOW' | 'GREEN'

/**
 * Legacy portfolio-level circuit breaker state (pre-R1). Migration C will
 * fold this into AggregatedRiskState (R2+).
 *
 * Fields semantics:
 *   halt              — true means abort all new buys (Layer 1 MDD or Layer 5)
 *   maxPositionPct    — 0 when halt; scaled down when layer triggers
 *   buyConfThreshold  — effective = clip(baseline + adaptive delta, clipLo-clipHi)
 *                       raised when Layer 1 (deep DD) or Layer 2 (low acc) fires
 *   sellConfThreshold — analogous
 *   momentumZone      — Layer 6 last-applied zone (diagnostic)
 *   reason            — textual reason (only first-matching layer fills this)
 */
export type HoldingValuationFallbackSource = 'intraday_last' | 'prev_close'

export interface ValuationSubstituteEvidence {
  symbol: string
  source: HoldingValuationFallbackSource
  price: number
  asOf?: string | null
  priceDate?: string | null
  via?: 'intraday_price_cache' | 'prev_session_close' | 'prior_session_halted_close'
}

export interface CircuitBreakerState {
  halt: boolean
  reason?: string
  maxPositionPct: number
  buyConfThreshold: number
  sellConfThreshold: number
  momentumZone?: MomentumZone
  /** Total exposure E (merge A): market level target x account scale, pre-halt. riskChain is its only owner. */
  targetExposurePct?: number | null
  /** The market level target E was scaled from (risk_config.portfolio.*TargetExposure). */
  marketTargetExposurePct?: number | null
  accountExposureScale?: number
  exposureInputs?: Record<string, number>
  exposureOwner?: string
  /** A halting layer that still implies an exposure (P1 drawdown halt = circuit.mddMultFloor). A fail-closed
   * halt leaves this unset and stays out of E. */
  haltExposureScale?: number
  /** Scale on the single-name cap of new buys only (riskChain NEW_BUY_SCALE_LAYERS: P7); 1 when none fired. */
  newBuyNameScale?: number
  /** What the account layers read up to (Wei 11/30: in session they see only what existed at today's open). */
  accountRiskAsOf?: { sellsBefore: string | null; snapshotsBefore: string | null }
  deRiskExistingPositions?: boolean
  marketRiskLevel?: string | null
  marketRiskScore?: number | null
  marketRiskDate?: string | null
  marketRiskStatus?: 'ready' | 'blocked'
  marketRiskDailyChangePct?: number | null
  marketRiskAdvanceRatio?: number | null
  marketRiskRegimeFamily?: string | null
  marketRiskReasons?: string[]
  marketRiskBlockers?: string[]
  marketRiskHmmLineage?: import('./hmmLifecycle').HmmLineage | null
  triggeredLayers?: string[]
  haltReasons?: string[]
  /** True when halt came solely from unreadable/stale/unavailable risk data (never a genuine risk breach). */
  dataUnavailable?: boolean
  /** Layers that halted due to unreadable/unavailable risk data (SA #1). */
  unavailableLayers?: string[]
  /** Layers that genuinely triggered a risk halt (S1 kill switch, P1 MDD breach, P3 black, P8 loss breach). */
  genuineHaltLayers?: string[]
  /** Annotation-only evidence (e.g. P7 p7_cohorts_insufficient); never changes thresholds. */
  evidenceNotes?: string[]
  /** Annotation-only substitute price evidence when unquoted holdings were valued via intraday_last / prev_close (Card #1017). */
  valuationSubstitutes?: ValuationSubstituteEvidence[]
  marketRestrictionEvidence?: {owner:string;aggregation:string;components:Array<{id:string;halt:boolean;maxPositionPct:number;reason?:string}>}
}

/** R1 layer-check result: null = no trigger (continue), state = early-return. */
export type LegacyLayerResult = CircuitBreakerState | null

/**
 * Per-layer check context. Derived once by `checkCircuitBreakers()` and
 * reused across P1-P7 so each checker can stay pure.
 */
export interface LegacyLayerDeps {
  defaults: CircuitBreakerState
  effectiveBuy: number
  effectiveSell: number
}

// ─── Full-chain types (R2+) — stub, unused in R1 ────────────────────────────

export interface RiskCheckResult {
  layerId: string
  level: RiskLevel
  triggered: boolean
  halt: boolean
  maxPositionPct: number | null
  buyConfThreshold: number | null
  sellConfThreshold: number | null
  reason: string
  meta: Record<string, unknown>
  evaluatedAt: string
}

// ─── Level 4 Order validation (R3) ──────────────────────────────────────────

export interface OrderViolation {
  gate: string                         // 'G5' | 'G6' | 'G7' | 'G14' etc.
  severity: 'block' | 'warn' | 'adjust'
  message: string
  requestedValue: number
  allowedValue: number
}

export interface OrderValidation {
  approved: boolean
  violations: OrderViolation[]
  adjustedOrder: {
    shares: number
    limitPrice: number
    adjustmentReasons: string[]
  } | null
  checkedAt: string
}

export interface AggregatedRiskState {
  halt: boolean
  haltReasons: string[]
  maxPositionPct: number
  buyConfThreshold: number
  sellConfThreshold: number
  momentumZone: MomentumZone
  layers: RiskCheckResult[]
  triggeredCount: number
  severity: 'normal' | 'elevated' | 'high' | 'critical' | 'halted'
  evaluatedAt: string
}
