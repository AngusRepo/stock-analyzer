import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import {
  STRATEGY_REPLACEMENT_POLICY_V7,
  applyHolmCorrectionV7,
  evaluateAbsoluteMeanEwcV7,
  evaluateDependenceAdjustedMeanV7,
  ewcDegreesOfFreedom,
  oneSided95StudentTCritical,
  evaluatePowerAtMinimumEconomicDeltaV7,
  evaluatePairedStrategyReplacementsV6,
  evaluatePairedStrategyReplacementsV7,
  evaluateStrategyMarginalEdgesV4,
  evaluateStrategyPortfolioEdgeV4,
  refreshStrategyMarginalEdgeV4,
  type OutcomeCell,
} from './strategyMarginalEdgeV4'

const cells: OutcomeCell[] = []
for (let day = 1; day <= 12; day++) {
  const date = `2026-07-${String(day).padStart(2, '0')}`
  const goodResidual = 0.012 + (day % 3) * 0.002
  const badResidual = -0.012 + (day % 2) * 0.003
  for (const strategy of ['A', 'B']) {
    cells.push({
      signal_date: date,
      symbol: 'GOOD',
      strategy_id: strategy,
      strategy_version: 'v1',
      family_id: 'TREND_RECLAIM_CONTINUATION',
      production_owner: strategy === 'B' ? 1 : 0,
      strategy_hit: strategy === 'A' ? 1 : 0,
      absolute_return_net: goodResidual + 0.003,
      residual_return_net: goodResidual,
    })
    cells.push({
      signal_date: date,
      symbol: 'BAD',
      strategy_id: strategy,
      strategy_version: 'v1',
      family_id: 'TREND_RECLAIM_CONTINUATION',
      production_owner: strategy === 'B' ? 1 : 0,
      strategy_hit: strategy === 'B' ? 1 : 0,
      absolute_return_net: badResidual - 0.002,
      residual_return_net: badResidual,
    })
  }
}

const result = evaluateStrategyMarginalEdgesV4(cells)
const good = result.find((row) => row.strategyId === 'A')!
const bad = result.find((row) => row.strategyId === 'B')!
assert.equal(good.observationDates, 12)
assert.equal(good.productionEligible, true, 'candidate strategy needs at least ten OOS dates and positive cost-net edge')
assert(good.marginalEdgeMean! > 0)
assert(good.marginalEdgeLcb90! > 0)
assert.equal(bad.productionEligible, false)
assert(bad.marginalEdgeMean! < 0)
assert.equal(bad.productionWeightRaw, 0)

const portfolio = evaluateStrategyPortfolioEdgeV4(cells, new Map([['A|v1', 1]]))
assert.equal(portfolio.length, 12)
assert(portfolio.every((row) => row.residualReturn > 0 && row.absoluteReturn > 0))

const replacement = evaluatePairedStrategyReplacementsV6(
  cells,
  result,
  new Map([['B|v1', 1]]),
)
assert.equal(replacement.accepted.length, 1, 'positive same-family paired evidence should replace one weak active')
assert.equal(replacement.accepted[0].candidateKey, 'A|v1')
assert.equal(replacement.accepted[0].incumbentKey, 'B|v1')
assert.equal(replacement.finalWeights.size, 1, 'one-in-one-out cutover must keep production strategy count stable')
assert(replacement.finalWeights.has('A|v1'))
assert(!replacement.finalWeights.has('B|v1'))
assert(replacement.globalPaired.lcb90! > 0)
assert(replacement.globalRiskPass)

const crossFamilyCells = cells
  .filter((row) => row.strategy_id !== 'A')
  .concat(cells.filter((row) => row.strategy_id === 'A').map((row) => ({
    ...row,
    strategy_id: 'C',
    family_id: 'REVENUE_QUALITY_MOMENTUM',
  })))
const crossFamilyEdges = evaluateStrategyMarginalEdgesV4(crossFamilyCells)
const crossFamilyReplacement = evaluatePairedStrategyReplacementsV6(
  crossFamilyCells,
  crossFamilyEdges,
  new Map([['B|v1', 1]]),
)
assert.equal(crossFamilyReplacement.accepted.length, 1, 'cross-family replacement should pass only through paired portfolio gates')
assert.equal(crossFamilyReplacement.accepted[0].candidateKey, 'C|v1')
assert.equal(crossFamilyReplacement.accepted[0].replacementScope, 'cross_family')
assert.equal(crossFamilyReplacement.accepted[0].incumbentFamilyId, 'TREND_RECLAIM_CONTINUATION')
assert.equal(crossFamilyReplacement.globalCorrelationPass, true)
assert.equal(crossFamilyReplacement.globalTurnoverPass, true)
assert.equal(crossFamilyReplacement.globalRiskPass, true)

const insufficient = evaluateStrategyMarginalEdgesV4(cells.filter((row) => row.signal_date <= '2026-07-05'))
assert.equal(
  insufficient.find((row) => row.strategyId === 'A')?.productionEligible,
  false,
  'five dates must not pass the unified ten-date production gate',
)

assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.hac_lag, 4)
assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.outcome_horizon_trading_days, 5)
assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.min_effective_paired_dates, 30)
assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.familywise_alpha, 0.05)
assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.min_power_at_minimum_economic_delta, 0.8)

const alternatingDeltas = Array.from({ length: 100 }, (_, index) => index % 2 === 0 ? 0.012 : -0.008)
const seriallyCorrelatedDeltas = Array.from(
  { length: 100 },
  (_, index) => Math.floor(index / 5) % 2 === 0 ? 0.012 : -0.008,
)
const alternatingStats = evaluateDependenceAdjustedMeanV7(alternatingDeltas, 1)
const serialStats = evaluateDependenceAdjustedMeanV7(seriallyCorrelatedDeltas, 1)
assert.equal(serialStats.hacLag, 4, 'T+5 overlap must never use a HAC lag below four')
assert(serialStats.hacStandardError! > alternatingStats.hacStandardError! * 1.3)
assert(serialStats.effectiveDates! < alternatingStats.effectiveDates!)
assert(serialStats.lcb95Hac! <= 0, 'serial dependence must block a naive positive mean false positive')
assert(serialStats.powerAtMinimumEconomicDelta! < 0.8, 'underpowered overlapping evidence must remain shadow-only')

const holm = applyHolmCorrectionV7([
  { key: 'candidate-a->incumbent-a', pValue: 0.01 },
  { key: 'candidate-b->incumbent-b', pValue: 0.03 },
  { key: 'candidate-c->incumbent-c', pValue: 0.04 },
])
assert.deepEqual(holm.map((row) => row.rejected), [true, false, false])
assert(Math.abs(holm[0].adjustedPValue - 0.03) < 1e-12)
assert(Math.abs(holm[1].adjustedPValue - 0.06) < 1e-12)
assert(Math.abs(holm[2].adjustedPValue - 0.06) < 1e-12)
const tiedHolm = applyHolmCorrectionV7([
  { key: 'z-proposal', pValue: 0.01 },
  { key: 'a-proposal', pValue: 0.01 },
])
assert.equal(tiedHolm.find((row) => row.key === 'a-proposal')?.rank, 1, 'Holm ties need deterministic proposal-key ordering')

const baseAlphaPower = evaluatePowerAtMinimumEconomicDeltaV7(0.00038, 0.05)
const holmLocalPower = evaluatePowerAtMinimumEconomicDeltaV7(0.00038, 0.05 / 3)
assert(baseAlphaPower! >= 0.8)
assert(holmLocalPower! < 0.8, 'proposal power must be recomputed at its stricter Holm local alpha')
assert(holmLocalPower! < baseAlphaPower!)

const v7Insufficient = evaluatePairedStrategyReplacementsV7(
  cells,
  result,
  new Map([['B|v1', 1]]),
)
assert.equal(v7Insufficient.accepted.length, 0, 'the twelve-date V6 promotion must remain shadow under the V7 ESS gate')
assert(v7Insufficient.proposals[0].rejectionReasons.includes('effective_paired_dates_below_minimum'))

const matureCells: OutcomeCell[] = []
for (let index = 0; index < 100; index += 1) {
  const date = new Date(Date.UTC(2026, 0, index + 1)).toISOString().slice(0, 10)
  const candidateResidual = 0.012 + (index % 5) * 0.0004
  const incumbentResidual = -0.006 + ((index * 3) % 7) * 0.0003
  for (const strategy of ['MATURE', 'INCUMBENT']) {
    matureCells.push({
      signal_date: date,
      symbol: 'MATURE_GOOD',
      strategy_id: strategy,
      strategy_version: 'v1',
      family_id: strategy === 'MATURE' ? 'REVENUE_QUALITY_MOMENTUM' : 'TREND_RECLAIM_CONTINUATION',
      production_owner: strategy === 'INCUMBENT' ? 1 : 0,
      strategy_hit: strategy === 'MATURE' ? 1 : 0,
      absolute_return_net: candidateResidual + 0.003,
      residual_return_net: candidateResidual,
    })
    matureCells.push({
      signal_date: date,
      symbol: 'MATURE_BAD',
      strategy_id: strategy,
      strategy_version: 'v1',
      family_id: strategy === 'MATURE' ? 'REVENUE_QUALITY_MOMENTUM' : 'TREND_RECLAIM_CONTINUATION',
      production_owner: strategy === 'INCUMBENT' ? 1 : 0,
      strategy_hit: strategy === 'INCUMBENT' ? 1 : 0,
      absolute_return_net: incumbentResidual - 0.002,
      residual_return_net: incumbentResidual,
    })
  }
}
const matureEdges = evaluateStrategyMarginalEdgesV4(matureCells)
const matureV7 = evaluatePairedStrategyReplacementsV7(
  matureCells,
  matureEdges,
  new Map([['INCUMBENT|v1', 1]]),
)
assert.equal(matureV7.accepted.length, 1, 'mature, powered HAC/Holm evidence must still permit atomic replacement')
assert.equal(matureV7.accepted[0].candidateKey, 'MATURE|v1')
assert.equal(matureV7.accepted[0].holmRejected, true)
assert(matureV7.accepted[0].pairedDeltaLcb95Hac! > 0)
assert(matureV7.accepted[0].candidateAbsoluteLcb95Hac! > 0)
assert(matureV7.globalAbsoluteConfidence.lcb95Hac! > 0)
assert(matureV7.accepted[0].effectivePairedDates! >= STRATEGY_REPLACEMENT_POLICY_V7.min_effective_paired_dates)
assert(matureV7.accepted[0].pairedDeltaPowerAtMinimumEconomicDelta! >= 0.8)
assert.equal(matureV7.globalRiskPass, true)
assert.equal(matureV7.finalWeights.size, 1)
const largeEffectCells = matureCells.map((row) => ({
  ...row,
  absolute_return_net: Number(row.absolute_return_net) * 10,
  residual_return_net: Number(row.residual_return_net) * 10,
}))
const lowReferencePower = evaluatePairedStrategyReplacementsV7(
  largeEffectCells, evaluateStrategyMarginalEdgesV4(largeEffectCells), new Map([['INCUMBENT|v1', 1]]),
)
assert.equal(lowReferencePower.accepted.length, 1, 'significant economic benefit is not vetoed by power at a smaller reference effect')
assert(lowReferencePower.accepted[0].pairedDeltaPowerAtMinimumEconomicDelta! < 0.8)
assert.equal(lowReferencePower.globalPowerPass, false, 'low reference sensitivity stays visible, never fabricated as PASS')
assert.equal(lowReferencePower.globalRiskPass, true)
assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.power_role, 'sensitivity_diagnostic_not_promotion_gate')
const fullFamily = evaluatePairedStrategyReplacementsV7(
  matureCells, [...matureEdges, { ...matureEdges[0], strategyId: 'PREFILTER_FAILED', productionEligible: false }],
  new Map([['INCUMBENT|v1', 1]]), ['MATURE|v1', 'PREFILTER_FAILED|v1', 'MISSING_DATA|v1'],
)
assert.equal(fullFamily.holmFamilySize, 3, 'failed or missing candidates must not shrink the tested family')
assert.equal(fullFamily.proposals[0].holmCriticalAlpha, 0.05 / 3)
const source = fs.readFileSync('src/lib/strategyMarginalEdgeV4.ts', 'utf8')
const orchestratorSource = fs.readFileSync('src/lib/updateOrchestrator.ts', 'utf8')
const strategyLearningSource = fs.readFileSync('src/lib/strategyLearning.ts', 'utf8')
assert.match(source, /canonicalRunIds\?: Record<string, string>/)
assert.match(source, /loadStrategyMarginalEdgeSource\(db, asOfDate, startDate, options\.canonicalRunIds,/)
assert.match(source, /Object\.entries\(canonicalRunIds \?\? \{\}\)/)
assert.match(source, /m\.signal_date=\?[\s\S]*m\.producer_run_id=\?/)
assert.doesNotMatch(source, /canonicalOwnerClause/)
// Card #656 PR-B: marginal_edge runs in post-close Window C (strategyLearning.ts), not in evening mature-evidence.
assert.doesNotMatch(
  orchestratorSource,
  /refreshStrategyMarginalEdgeV4/,
  'evening mature-evidence orchestrator must not duplicate refreshStrategyMarginalEdgeV4',
)
assert.match(
  strategyLearningSource,
  /refreshStrategyMarginalEdgeV4\(db, date, \{[\s\S]*canonicalRunIds/,
  'Window C strategyLearning finalizer must remain the owner of refreshStrategyMarginalEdgeV4',
)
assert.match(
  source,
  /l\.outcome_known_date <= \?/,
  'replacement inference must never consume a T+5 outcome that was unknown at the run cutoff',
)

const noisyAbsoluteCells = matureCells.map((row, index) => row.symbol === 'MATURE_GOOD'
  ? {
      ...row,
      absolute_return_net: Math.floor(index / 4) % 10 < 5 ? 0.012 : -0.010,
    }
  : row)
const noisyAbsoluteEdges = evaluateStrategyMarginalEdgesV4(noisyAbsoluteCells)
assert(noisyAbsoluteEdges.find((row) => row.strategyId === 'MATURE')!.absoluteHitReturnMean! > 0)
const noisyAbsoluteV7 = evaluatePairedStrategyReplacementsV7(
  noisyAbsoluteCells,
  noisyAbsoluteEdges,
  new Map([['INCUMBENT|v1', 1]]),
)
assert.equal(noisyAbsoluteV7.accepted.length, 0)
assert(noisyAbsoluteV7.proposals[0].rejectionReasons.includes(
  'candidate_absolute_cost_net_lcb95_hac_not_positive',
), 'positive absolute mean with a non-positive HAC LCB must remain shadow-only')

// planning-v3: absolute cost-net LCB gates use EWC + Student-t; the paired test stays Bartlett(4) + z.
assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.policy_version, 'strategy-replacement-policy-v7-hac4-ewcabs-holm-planning-v3')
assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.absolute_dependence_adjustment, 'equal_weighted_cosine_student_t')
assert.equal(STRATEGY_REPLACEMENT_POLICY_V7.dependence_adjustment, 'newey_west_bartlett')
{
  // The run id generation moves with the policy version: a v3 run never reuses a v2 run row.
  const source = fs.readFileSync(new URL('./strategyMarginalEdgeV4.ts', import.meta.url), 'utf8')
  assert.match(source, /strategy-marginal-edge-v7-\$\{asOfDate\}-\$\{fingerprint\}-\$\{STRATEGY_MARGINAL_EDGE_RUN_GENERATION\}`/)
  const generation = /STRATEGY_MARGINAL_EDGE_RUN_GENERATION = '([^']+)'/.exec(source)?.[1]
  assert(generation && STRATEGY_REPLACEMENT_POLICY_V7.policy_version.endsWith('-' + generation))
}
// LLSW (2018) rule nu = round(0.4 T^(2/3)), capped at T - 1.
assert.deepEqual([2, 10, 30, 60, 76, 120, 250, 380].map(ewcDegreesOfFreedom), [1, 2, 4, 6, 7, 10, 16, 21])
// t(0.95, df) against scipy.stats.t.ppf; Cornish-Fisher beyond the table.
for (const [df, value] of [[1, 6.313752], [4, 2.131847], [6, 1.94318], [7, 1.894579], [30, 1.697261],
  [31, 1.695519], [40, 1.683851], [60, 1.670649], [100, 1.660234]] as const) {
  assert(Math.abs(oneSided95StudentTCritical(df)! - value) < 2e-5, `t critical df=${df}`)
}
assert.equal(oneSided95StudentTCritical(0), null)
// EWC long-run variance by hand: x = [1, 2, 3, 4, 5], nu = 1 (round(0.4 * 5^(2/3)) = 1).
{
  const x = [1, 2, 3, 4, 5]
  const c = x.map((v) => v - 3)
  const lambda = Math.sqrt(2 / 5) * c.reduce((sum, v, i) => sum + v * Math.cos(Math.PI * (i + 0.5) / 5), 0)
  const stats = evaluateAbsoluteMeanEwcV7(x)
  assert.equal(stats.degreesOfFreedom, 1)
  assert(Math.abs(stats.hacLongRunVariance! - lambda * lambda) < 1e-12)
  assert(Math.abs(stats.lcb95Hac! - (3 - 6.313752 * Math.sqrt(lambda * lambda / 5))) < 1e-9)
  assert.equal(stats.longRunVarianceEstimator, 'equal_weighted_cosine')
}
assert.equal(evaluateAbsoluteMeanEwcV7([0.01]).lcb95Hac, null)
// A slow cycle with a small positive mean: Bartlett(4) + z under-covers it and passes, EWC does not.
const slowCycle = Array.from({ length: 60 }, (_, t) => 0.008 + 0.02 * Math.sin(2 * Math.PI * t / 30) + 0.004 * ((t * 7) % 5 - 2))
assert(evaluateDependenceAdjustedMeanV7(slowCycle).lcb95Hac! > 0)
assert(evaluateAbsoluteMeanEwcV7(slowCycle).lcb95Hac! <= 0, 'EWC must not pass a slow-cycle zero-edge absolute series')
// Size: zero-mean T+5 overlapping (MA(4)) absolute series, 60 dates, seeded.
{
  let seed = 12345
  const uniform = () => { seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0; return seed / 4294967296 }
  const gauss = () => Math.sqrt(-2 * Math.log(1 - uniform())) * Math.cos(2 * Math.PI * uniform())
  let bartlett = 0, ewc = 0, ewcIid = 0
  const reps = 2000
  for (let rep = 0; rep < reps; rep += 1) {
    const eps = Array.from({ length: 64 }, gauss)
    const overlap = Array.from({ length: 60 }, (_, t) => eps.slice(t, t + 5).reduce((sum, v) => sum + v, 0))
    if (evaluateDependenceAdjustedMeanV7(overlap).lcb95Hac! > 0) bartlett += 1
    if (evaluateAbsoluteMeanEwcV7(overlap).lcb95Hac! > 0) ewc += 1
    if (evaluateAbsoluteMeanEwcV7(eps.slice(0, 60)).lcb95Hac! > 0) ewcIid += 1
  }
  assert(bartlett / reps > 0.09, 'the Bartlett(4)+z reference must still show the overlap over-rejection')
  assert(Math.abs(ewc / reps - 0.05) < 0.02, `EWC size under T+5 overlap ${ewc / reps}`)
  assert(Math.abs(ewcIid / reps - 0.05) < 0.02, `EWC size under iid ${ewcIid / reps}`)
}
// Gate wiring: both absolute gates read EWC; the paired test keeps Bartlett(4).
{
  const proposal = matureV7.accepted[0]
  const candidateAbsolute = evaluateStrategyPortfolioEdgeV4(matureCells, new Map([['MATURE|v1', 1]])).map((row) => row.absoluteReturn)
  assert(Math.abs(proposal.candidateAbsoluteLcb95Hac! - evaluateAbsoluteMeanEwcV7(candidateAbsolute).lcb95Hac!) < 1e-12)
  assert.equal(matureV7.globalAbsoluteConfidence.longRunVarianceEstimator, 'equal_weighted_cosine')
  assert(Math.abs(matureV7.globalAbsoluteConfidence.lcb95Hac!
    - evaluateAbsoluteMeanEwcV7(matureV7.finalDates.map((row) => row.absoluteReturn)).lcb95Hac!) < 1e-12)
  assert.equal(proposal.hacLag, 4)
  assert.equal(matureV7.globalPaired.hacLag, 4)
}

// Card #656 PR-B (b): Idempotent shadow short-circuit with full child-table completeness verification.
test('refreshStrategyMarginalEdgeV4 shadow short-circuit requires complete child tables and self-heals partial writes', async () => {
  const shadowRunCells = cells.slice()
  const canonicalRunIds = Object.fromEntries(
    [...new Set(shadowRunCells.map((row) => row.signal_date))].map((d) => [d, `run-${d}`]),
  )
  const asOfDate = '2026-07-20'

  type RunRow = {
    run_id: string
    status: string
    error_code: string | null
    strategy_count: number
    eligible_strategy_count: number
    sample_dates: number
    evidence_json: string
  }

  class ShadowFakeD1 {
    runs = new Map<string, RunRow>()
    edgeRows = new Map<string, Map<string, unknown>>()
    dateRows = new Map<string, Map<string, unknown>>()
    decisionRows = new Map<string, Map<string, unknown>>()
    headRunId: string | null = null
    writes = 0

    prepare(sql: string) {
      const normalized = sql.replace(/\s+/g, ' ').trim()
      let args: unknown[] = []
      const execWrite = () => {
        this.writes += 1
        if (normalized.startsWith('INSERT INTO strategy_marginal_edge_runs_v4')) {
          const [runId, , status, strategyCount, eligibleStrategyCount, sampleDates, evidenceJson] = args as [
            string, string, string, number, number, number, string,
          ]
          this.runs.set(runId, {
            run_id: runId,
            status,
            error_code: null,
            strategy_count: strategyCount,
            eligible_strategy_count: eligibleStrategyCount,
            sample_dates: sampleDates,
            evidence_json: evidenceJson,
          })
          return { meta: { changes: 1 } }
        }
        if (normalized.startsWith('INSERT INTO strategy_marginal_edge_v4')) {
          const [runId, , strategyId, strategyVersion] = args as [string, string, string, string]
          if (!this.edgeRows.has(runId)) this.edgeRows.set(runId, new Map())
          this.edgeRows.get(runId)!.set(`${strategyId}|${strategyVersion}`, true)
          return { meta: { changes: 1 } }
        }
        if (normalized.startsWith('INSERT INTO strategy_marginal_edge_dates_v4')) {
          const [runId, signalDate] = args as [string, string]
          if (!this.dateRows.has(runId)) this.dateRows.set(runId, new Map())
          this.dateRows.get(runId)!.set(signalDate, true)
          return { meta: { changes: 1 } }
        }
        if (normalized.startsWith('INSERT INTO strategy_replacement_decisions_v5')) {
          const [, runId, , , candId, candVer, incId, incVer] = args as [
            string, string, string, string, string, string, string, string,
          ]
          if (!this.decisionRows.has(runId)) this.decisionRows.set(runId, new Map())
          this.decisionRows.get(runId)!.set(`${candId}|${candVer}->${incId}|${incVer}`, true)
          return { meta: { changes: 1 } }
        }
        if (normalized.startsWith('UPDATE strategy_marginal_edge_runs_v4 SET status=\'failed\'')) {
          const [errCode, runId] = args as [string, string]
          const row = this.runs.get(runId)
          if (row) {
            row.status = 'failed'
            row.error_code = errCode
          }
          return { meta: { changes: 1 } }
        }
        throw new Error(`unexpected write SQL: ${normalized}`)
      }
      const stmt = {
        bind: (...values: unknown[]) => {
          args = values
          return stmt
        },
        run: async () => execWrite(),
        first: async () => {
          if (normalized.includes('FROM strategy_marginal_edge_head_v4')) {
            return this.headRunId ? { run_id: this.headRunId } : null
          }
          if (normalized.includes('FROM strategy_replacement_authority_v1')) {
            return { owner: 'original_paired_daily_nav' }
          }
          if (normalized.includes('FROM strategy_atomic_nav_adoptions_v1')) return null
          if (normalized.includes('FROM sqlite_master')) return { cnt: 0 }
          if (normalized.includes('FROM strategy_marginal_edge_runs_v4')) {
            return this.runs.get(String(args[0])) ?? null
          }
          if (normalized.includes('SELECT COUNT(*) AS cnt FROM strategy_marginal_edge_v4')) {
            return { cnt: this.edgeRows.get(String(args[0]))?.size ?? 0 }
          }
          if (normalized.includes('SELECT COUNT(*) AS cnt FROM strategy_marginal_edge_dates_v4')) {
            return { cnt: this.dateRows.get(String(args[0]))?.size ?? 0 }
          }
          if (normalized.includes('SELECT COUNT(*) AS cnt FROM strategy_replacement_decisions_v5')) {
            return { cnt: this.decisionRows.get(String(args[0]))?.size ?? 0 }
          }
          throw new Error(`unexpected first SQL: ${normalized}`)
        },
        all: async () => {
          if (normalized.includes('FROM strategy_label_matrix_runs_v4')) {
            return {
              results: Object.entries(canonicalRunIds).map(([signal_date, producer_run_id]) => ({
                producer_run_id,
                signal_date,
                labeler_version: 'strategy-labeler-v4-neutral-sentiment-v1',
              })),
            }
          }
          if (normalized.includes('FROM strategy_label_matrix_v4')) {
            const signalDate = String(args[0])
            const cursorSym = String(args[args.length - 5])
            const cursorId = String(args[args.length - 3])
            const cursorVer = String(args[args.length - 2])
            const limit = Number(args[args.length - 1])
            const matching = shadowRunCells
              .filter((row) => row.signal_date === signalDate)
              .sort((a, b) => (
                a.symbol.localeCompare(b.symbol)
                || a.strategy_id.localeCompare(b.strategy_id)
                || a.strategy_version.localeCompare(b.strategy_version)
              ))
              .filter((row) => (
                `${row.symbol}\0${row.strategy_id}\0${row.strategy_version}`
                > `${cursorSym}\0${cursorId}\0${cursorVer}`
              ))
              .slice(0, limit)
            return { results: matching }
          }
          if (normalized.includes("status='active' AND promotion_status='production'")) {
            return { results: [{ strategy_id: 'B', version: 'v1' }] }
          }
          if (normalized.includes("status IN ('active','candidate')")) {
            return { results: [{ strategy_id: 'A', version: 'v1' }, { strategy_id: 'B', version: 'v1' }] }
          }
          if (normalized.includes('FROM strategy_marginal_edge_v4')) {
            return { results: [] }
          }
          throw new Error(`unexpected all SQL: ${normalized}`)
        },
        _execWrite: execWrite,
      }
      return stmt
    }

    async batch(statements: Array<{ _execWrite: () => unknown }>) {
      return statements.map((stmt) => stmt._execWrite())
    }
  }

  const db = new ShadowFakeD1()
  // 1) First shadow run persists header + strategy rows + date rows + replacement decision rows.
  const first = await refreshStrategyMarginalEdgeV4(db as any, asOfDate, {
    canonicalRunIds,
    allowPromotion: false,
    pagePauseMs: 0,
  })
  assert.equal(first.status, 'shadow')
  assert.equal(first.sampleDates, 12)
  assert.ok(db.writes > 0, 'initial shadow run must persist to D1')
  assert.equal(db.edgeRows.get(first.runId)?.size, 2)
  assert.equal(db.dateRows.get(first.runId)?.size, 12)
  assert.equal(db.decisionRows.get(first.runId)?.size, 1)

  // 2) Second identical shadow run short-circuits with ZERO D1 writes.
  db.writes = 0
  const second = await refreshStrategyMarginalEdgeV4(db as any, asOfDate, {
    canonicalRunIds,
    allowPromotion: false,
    pagePauseMs: 0,
  })
  assert.deepEqual(second, first)
  assert.equal(db.writes, 0, 'complete identical shadow run must short-circuit with zero writes')

  // 3) Partial write: missing 1 row in strategy_marginal_edge_dates_v4 must NOT short-circuit and must self-heal.
  const firstDateKey = [...db.dateRows.get(first.runId)!.keys()][0]
  db.dateRows.get(first.runId)!.delete(firstDateKey)
  db.writes = 0
  await refreshStrategyMarginalEdgeV4(db as any, asOfDate, {
    canonicalRunIds,
    allowPromotion: false,
    pagePauseMs: 0,
  })
  assert.ok(db.writes > 0, 'partial _dates_v4 run must fall through and repair')
  assert.equal(db.dateRows.get(first.runId)?.size, 12)

  // 4) Partial write: missing 1 row in strategy_marginal_edge_v4 must NOT short-circuit and must self-heal.
  db.edgeRows.get(first.runId)!.delete('A|v1')
  db.writes = 0
  await refreshStrategyMarginalEdgeV4(db as any, asOfDate, {
    canonicalRunIds,
    allowPromotion: false,
    pagePauseMs: 0,
  })
  assert.ok(db.writes > 0, 'partial _v4 strategy run must fall through and repair')
  assert.equal(db.edgeRows.get(first.runId)?.size, 2)

  // 5) Partial write: missing 1 row in strategy_replacement_decisions_v5 must NOT short-circuit and must self-heal.
  db.decisionRows.get(first.runId)!.clear()
  db.writes = 0
  await refreshStrategyMarginalEdgeV4(db as any, asOfDate, {
    canonicalRunIds,
    allowPromotion: false,
    pagePauseMs: 0,
  })
  assert.ok(db.writes > 0, 'partial _decisions_v5 run must fall through and repair')
  assert.equal(db.decisionRows.get(first.runId)?.size, 1)

  // 6) Non-null error_code on existing shadow row must NOT short-circuit and must clear error_code.
  db.runs.get(first.runId)!.error_code = 'previous_partial_failure'
  db.writes = 0
  await refreshStrategyMarginalEdgeV4(db as any, asOfDate, {
    canonicalRunIds,
    allowPromotion: false,
    pagePauseMs: 0,
  })
  assert.ok(db.writes > 0, 'run with error_code must fall through and repair')
  assert.equal(db.runs.get(first.runId)!.error_code, null)

  // 7) Changing production champion head updates champion_run_id metadata instead of returning stale shadow evidence.
  db.headRunId = 'champion-run-new'
  db.writes = 0
  await refreshStrategyMarginalEdgeV4(db as any, asOfDate, {
    canonicalRunIds,
    allowPromotion: false,
    pagePauseMs: 0,
  })
  assert.ok(db.writes > 0, 'champion head change must bypass shadow short-circuit')
  db.writes = 0
  await refreshStrategyMarginalEdgeV4(db as any, asOfDate, {
    canonicalRunIds,
    allowPromotion: false,
    pagePauseMs: 0,
  })
  assert.equal(db.writes, 0, 'repeat shadow run with updated champion head short-circuits cleanly')
})

console.log('strategyMarginalEdgeV4 tests passed')
