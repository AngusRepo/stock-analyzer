/**
 * riskChain.ts — RiskFramework R2 Chain merge (2026-04-21)
 *
 * Runs the Level-2 portfolio checkers in parallel (no early-return) and
 * (P2 model accuracy retired, FG-11c-P2: its evidence froze at 10/07 and R33 has no confidence lever)
 * merges via strict semantics:
 *   halt              = OR across layers
 *   maxPositionPct    = MIN across layers (diagnostic gauge; no sizing consumer since merge A)
 *   targetExposurePct = E: market level target x strictest P1/P5/P6 scale (mergeTotalExposure)
 *   buyConfThreshold  = MAX across layers (most conservative threshold)
 *   sellConfThreshold = MAX
 *   momentumZone      = last-set zone (P6 only sets this)
 *   reason            = concatenated, `[Px] reason` format
 *
 * vs legacy early-return (R1 shim):
 *   - If P1 SCALE triggers AND P5 HALT also would trigger → under legacy,
 *     P1 wins (returns early with reduced pos). Under chain, BOTH fire:
 *     halt=true (from P5) + pos=0 (halt overrides) + reason lists both.
 *   - If P1 passes and P3 triggers (HIGH vol) AND P6 triggers (RED zone)
 *     → legacy uses P3 (pos=4%). Chain uses MIN(4%, 8% × 0.3 = 2.4%) = 2.4%.
 *
 * Net effect: **strictly more conservative**. This is the only runtime path;
 * the legacy early-return bypass has been removed.
 */
import type { TradingConfig } from './tradingConfig'
import type {
  CircuitBreakerState,
  LegacyLayerDeps,
  MomentumZone,
} from './riskTypes'
import { checkP1Mdd } from './riskChecks/p1Mdd'
import { checkCanonicalMarketRestriction } from './riskChecks/canonicalMarketRestriction'
import { checkP5Losses, p5WindowSessions } from './riskChecks/p5Losses'
import { failClosedRiskCheck } from './riskChecks/failClosed'
import { checkP6Momentum } from './riskChecks/p6Momentum'
import { checkP7Streak } from './riskChecks/p7Streak'
import { checkS1KillSwitch } from './riskChecks/s1KillSwitch'
import { checkP8DailyPnl } from './riskChecks/p8DailyPnl'
import { getRiskConfig } from './riskConfig'
import { resolveCanonicalMarketRisk } from './marketRiskRuntime'
import { paperExecutionNow } from './paperExecutionScope'
import { isTwIntradayTradingMinute } from './twMarketSession'
import { getPrevTradingDay } from './paperMarketData'

export interface AggregatedPortfolioState extends CircuitBreakerState {
  triggeredLayers: string[]
  haltReasons: string[]
}

/** Account layers whose sizing scale reaches the total exposure E (merge A, Wei 11/30). P3/P4 are the market
 * weakness the level target already carries; P8/S1 only halt. P7 stays out of E until
 * it is replayed (Wei 11/30: "先拿掉 P7，重播後再加"); it shrinks new buys only (NEW_BUY_SCALE_LAYERS). */
export const EXPOSURE_SCALE_LAYERS = ['P1', 'P5', 'P6'] as const
export const EXPOSURE_OWNER = 'risk_chain_merge_a_v2'
/** Layers that shrink only the single-name cap of new buys (the entry sizing and the rotation gate), never E,
 * the L4 plan's name_cap or a de-risk target. P7 keeps its pre-merge-A strength: the cap times layer7ScaleRatio. */
export const NEW_BUY_SCALE_LAYERS = ['P7'] as const

/** The strictest new-buy scale on the circuit gauge. A halting layer is not read: halt already closes new buys. */
export function mergeNewBuyNameScale(layers: Array<[string, CircuitBreakerState | null]>, gaugeBaseline: number): number {
  if (!Number.isFinite(gaugeBaseline) || gaugeBaseline <= 0) throw new Error('risk_exposure_gauge_baseline_invalid')
  let scale = 1
  for (const [id, r] of layers) {
    if (!r || r.halt || !(NEW_BUY_SCALE_LAYERS as readonly string[]).includes(id)) continue
    const ratio = Number(r.maxPositionPct) / gaugeBaseline
    if (!Number.isFinite(ratio) || ratio < 0) throw new Error(`risk_new_buy_scale_invalid:${id}`)
    scale = Math.min(scale, ratio)
  }
  return scale
}

/**
 * The one total-exposure merge rule. Each non-halting account layer reports its maxPositionPct on the circuit
 * gauge (circuit.maxPositionPct = scale 1); the strictest ratio scales the market level target. A halting
 * layer stops new buys through `halt`. It reaches E only when it states the scale it implies
 * (`haltExposureScale`: the P1 drawdown halt is the floor of its own scale, so a deeper drawdown never raises E);
 * a fail-closed halt states none and stays out, so missing data never turns into "sell everything".
 */
export function mergeTotalExposure(
  marketTarget: number | null | undefined,
  layers: Array<[string, CircuitBreakerState | null]>,
  gaugeBaseline: number,
): { exposure: number | null; scale: number; inputs: Record<string, number> } {
  if (!Number.isFinite(gaugeBaseline) || gaugeBaseline <= 0) throw new Error('risk_exposure_gauge_baseline_invalid')
  const inputs: Record<string, number> = {}
  let scale = 1
  for (const [id, r] of layers) {
    if (!r || !(EXPOSURE_SCALE_LAYERS as readonly string[]).includes(id)) continue
    if (r.halt && r.haltExposureScale === undefined) continue
    const ratio = r.halt ? Number(r.haltExposureScale) : Number(r.maxPositionPct) / gaugeBaseline
    if (!Number.isFinite(ratio) || ratio < 0) throw new Error(`risk_exposure_scale_invalid:${id}`)
    inputs[id] = Math.min(1, ratio)
    scale = Math.min(scale, inputs[id])
  }
  return { exposure: marketTarget == null ? null : marketTarget * scale, scale, inputs }
}

/** Account-layer inputs in session stop at today's 09:00 open (sells: UTC created_at; snapshots: TW date);
 * outside the session they run up to now (evening plan capture sees the day's sells). */
export function accountRiskCutoff(nowMs: number): { sellsBefore: string | null; snapshotsBefore: string | null } {
  if (!isTwIntradayTradingMinute(new Date(nowMs))) return { sellsBefore: null, snapshotsBefore: null }
  const today = new Date(nowMs + 8 * 3600_000).toISOString().slice(0, 10)
  return { sellsBefore: new Date(`${today}T09:00:00+08:00`).toISOString().replace('T', ' ').slice(0, 19),
    snapshotsBefore: today }
}

/**
 * Expected date(s) for P6 `screener_momentum_snapshots` (SPEC §F.1).
 * - Premarket & intraday (< 13:30 TW): MUST match the previous trading day.
 * - Post-close (>= 13:30 TW) on a trading day: accepts previous trading day (before evening screener)
 *   or today (after evening screener writes today's snapshot).
 * - Non-trading days: strictly the previous trading day.
 */
export async function expectedP6SnapshotDates(
  coreDb: D1Database,
  kv: KVNamespace | undefined,
  nowMs: number,
): Promise<string[]> {
  const tw = new Date(nowMs + 8 * 3600_000)
  const today = tw.toISOString().slice(0, 10)
  const minutes = tw.getUTCHours() * 60 + tw.getUTCMinutes()
  const prevTradingDay = await getPrevTradingDay(coreDb, kv, today)
  if (minutes < 13 * 60 + 30) return [prevTradingDay]
  const dow = tw.getUTCDay()
  if (dow === 0 || dow === 6) return [prevTradingDay]
  if (kv && await kv.get(`holiday:${today}`)) return [prevTradingDay]
  return [prevTradingDay, today]
}

export interface PortfolioRiskDatabases {
  paper: D1Database
  core: D1Database
  market: D1Database
  learning: D1Database
}

/** `newBuyScale: false` skips the new-buy-only layers (P7) for callers that never size a new buy, such as the
 * L4 account read: it uses only halt and E, and P7's cohort SQL must not sit on that path. The result then
 * carries no newBuyNameScale. */
export interface PortfolioCheckOptions {
  newBuyScale?: boolean
  discordWebhookUrl?: string
}

export async function runPortfolioChecks(
  db: D1Database | PortfolioRiskDatabases,
  cfg: TradingConfig,
  kv: KVNamespace | undefined,
  deps: LegacyLayerDeps,
  options: PortfolioCheckOptions = {},
): Promise<AggregatedPortfolioState> {
  const newBuyScale = options.newBuyScale !== false
  // R3 expand: S1 killSwitch (Level 1) + P8 dailyPnl (Level 2) added alongside
  // P1-P7. KV `trading:risk_config` fetched once here for all R3 checkers.
  const riskCfg = await getRiskConfig(kv)
  const databases: PortfolioRiskDatabases = 'paper' in db
    ? db
    : { paper: db, core: db, market: db, learning: db }
  const marketRisk = await resolveCanonicalMarketRisk({
    core: databases.core,
    market: databases.market,
  }, kv, riskCfg)
  // Wei 11/30 "帳戶層只在盤前定 E": in session the account layers read only what existed at today's open, so
  // every poll that day gets the pre-open scale; an intraday stop-out reaches E at the next pre-open run.
  const accountRiskAsOf = accountRiskCutoff(paperExecutionNow())
  const p5Check = cfg.circuit.lossGuard
    ? p5WindowSessions(databases.core, kv, cfg.circuit.lossGuard, paperExecutionNow())
      .then((sessions) => checkP5Losses(databases.paper, deps, { policy: cfg.circuit.lossGuard!, sessions }, accountRiskAsOf.sellsBefore))
      .catch((error) => failClosedRiskCheck('P5', error, deps))
    : Promise.resolve(failClosedRiskCheck('P5', new Error('p5_loss_guard_missing'), deps))

  // Run the checks in parallel — none depend on each other's output.
  const [s1, p1, marketRestriction, p5, p6, p7, p8] = await Promise.all([
    checkS1KillSwitch(kv, deps),
    checkP1Mdd(databases.paper, cfg, deps, accountRiskAsOf.snapshotsBefore, riskCfg),
    checkCanonicalMarketRestriction(marketRisk, cfg, deps),
    p5Check,
    checkP6Momentum(databases.market, deps, cfg.circuit, {
      resolveExpectedDates: () => expectedP6SnapshotDates(databases.core, kv, paperExecutionNow()),
      kv,
      discordWebhookUrl: options.discordWebhookUrl,
    }),
    newBuyScale ? checkP7Streak(databases.learning, cfg, deps, kv) : null,
    checkP8DailyPnl(databases.paper, riskCfg, deps),
  ])

  const entries: Array<[string, CircuitBreakerState | null]> = [
    ['S1', s1], ['P1', p1], ['P3', marketRestriction],
    ['P5', p5], ['P6', p6], ['P7', p7], ['P8', p8],
  ]

  let halt = false
  const haltReasons: string[] = []
  const unavailableLayers: string[] = []
  const genuineHaltLayers: string[] = []
  let minPosPct = deps.defaults.maxPositionPct
  let maxBuyConf = deps.defaults.buyConfThreshold
  let maxSellConf = deps.defaults.sellConfThreshold
  let momentumZone: MomentumZone | undefined
  const reasons: string[] = []
  const triggeredLayers: string[] = []
  const evidenceNotes: string[] = []
  const d = deps.defaults

  for (const [id, r] of entries) {
    if (!r) continue
    for (const note of r.evidenceNotes ?? []) evidenceNotes.push(`[${id}] ${note}`)
    // Annotation-only result that changes nothing is not a trigger (keeps audit severity honest).
    if (r.evidenceNotes?.length && !r.halt && !r.reason && r.maxPositionPct >= d.maxPositionPct
      && r.buyConfThreshold <= d.buyConfThreshold && r.sellConfThreshold <= d.sellConfThreshold) continue
    triggeredLayers.push(id)
    if (r.halt) {
      halt = true
      if (r.reason) haltReasons.push(`[${id}] ${r.reason}`)
      if (r.dataUnavailable) unavailableLayers.push(id)
      else genuineHaltLayers.push(id)
    }
    minPosPct = Math.min(minPosPct, r.maxPositionPct)
    maxBuyConf = Math.max(maxBuyConf, r.buyConfThreshold)
    maxSellConf = Math.max(maxSellConf, r.sellConfThreshold)
    if (r.momentumZone) momentumZone = r.momentumZone
    if (r.reason && !r.halt) reasons.push(`[${id}] ${r.reason}`)
  }

  const exposure = mergeTotalExposure(marketRisk.targetExposureCap, entries, d.maxPositionPct)
  const newBuyNameScale = newBuyScale ? mergeNewBuyNameScale(entries, d.maxPositionPct) : undefined

  if (triggeredLayers.length > 0) {
    console.log(
      `[RiskChain] triggered ${triggeredLayers.join('+')} → ` +
      `halt=${halt} posPct=${(minPosPct * 100).toFixed(1)}% E=${exposure.exposure ?? 'na'} ` +
      `buyConf=${maxBuyConf.toFixed(3)} sellConf=${maxSellConf.toFixed(3)}`
    )
  }

  const dataUnavailable = halt && unavailableLayers.length > 0 && genuineHaltLayers.length === 0

  return {
    halt,
    haltReasons,
    ...(dataUnavailable ? { dataUnavailable: true } : {}),
    ...(unavailableLayers.length ? { unavailableLayers } : {}),
    ...(genuineHaltLayers.length ? { genuineHaltLayers } : {}),
    maxPositionPct: halt ? 0 : minPosPct,
    buyConfThreshold: maxBuyConf,
    sellConfThreshold: maxSellConf,
    momentumZone,
    triggeredLayers,
    ...(evidenceNotes.length ? { evidenceNotes } : {}),
    reason: halt ? haltReasons.join(' | ') : reasons.join(' | '),
    targetExposurePct: exposure.exposure,
    marketTargetExposurePct: marketRisk.targetExposureCap,
    accountExposureScale: exposure.scale,
    exposureInputs: exposure.inputs,
    exposureOwner: EXPOSURE_OWNER,
    ...(newBuyNameScale === undefined ? {} : { newBuyNameScale }),
    accountRiskAsOf,
    deRiskExistingPositions: marketRisk.deRiskExistingPositions,
    marketRiskLevel: marketRisk.level,
    marketRiskScore: marketRisk.score,
    marketRiskDate: marketRisk.date,
    marketRiskStatus: marketRisk.status,
    marketRiskDailyChangePct: marketRisk.dailyChangePct,
    marketRiskAdvanceRatio: marketRisk.advanceRatio,
    marketRiskRegimeFamily: marketRisk.regimeFamily,
    marketRiskReasons: marketRisk.reasons,
    marketRiskBlockers: marketRisk.blockers,
    marketRiskHmmLineage: marketRisk.status === 'ready' ? {
      modelSha256: marketRisk.lineage.hmmModelSha256 ?? '',
      modelGeneration: marketRisk.lineage.hmmModelGeneration ?? '',
      inputChecksum: marketRisk.lineage.hmmInputChecksum ?? '',
      qualityChecksum: marketRisk.lineage.qualityChecksum ?? '',
    } : null,
    marketRestrictionEvidence:marketRestriction?.marketRestrictionEvidence,
  }
}
