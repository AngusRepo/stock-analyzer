import type { TradingConfig } from './tradingConfig'
import { isL4PolicyV2 } from './l4PolicySchema'

// alphaFramework.allocation aliases of params that policy v2 keeps in l4Distribution.constraints.
const L4_OWNED_ALLOCATION_ALIASES = new Set(['alphaStrength', 'alpha_strength', 'riskAversion', 'risk_aversion',
  'turnoverPenalty', 'turnover_penalty', 'l2Penalty', 'l2_penalty', 'maxClusterWeight', 'max_cluster_weight',
  'maxWeight', 'max_weight', 'clusterEdgeThreshold', 'cluster_edge_threshold', 'clusterThresholdQuantile',
  'cluster_threshold_quantile', 'sectorConcentrationCap', 'sector_concentration_cap'])

// alphaFramework.riskOverlay fields of the extreme-vol admission gate (config/kv/manifest.json: optuna=false).
export const EXTREME_VOL_ADMISSION_KEYS = new Set(['extremeVolAdmissionConfidence', 'extreme_vol_admission_confidence',
  'extremeVolAdmissionMinDays', 'extreme_vol_admission_min_days', 'extremeVolAdmissionMinRows',
  'extreme_vol_admission_min_rows', 'extremeVolAdmissionEwcBandwidth', 'extreme_vol_admission_ewc_bandwidth',
  'extremeVolAdmissionQuantiles', 'extreme_vol_admission_quantiles',
  // The threshold the monthly calibration measures E* at (Wei 11/29, S2 (a)): a searched value
  // would leave every sealed gate params_changed until the next calibration.
  'extremeVolThreshold', 'extreme_vol_threshold',
  // The retired skip floor E* replaced (CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS, removed from trading:config on 12/7):
  // the Worker merges it whenever stored, so a payload carrying it would write it back.
  'extremeVolSkipConfidenceMin', 'extreme_vol_skip_confidence_min'])

// The relative liquidity buy ban (pre-registered, audits/l3-lowbeta-l4-lowmom-20261128 F15-F16;
// config/kv/manifest.json: optuna=false) and the absolute rule it replaced.
export const LIQUIDITY_BAN_KEYS = new Set(['liquidityPoolMedianRatio', 'liquidity_pool_median_ratio',
  'liquidityLowVolume', 'liquidity_low_volume'])

// Risk-owner circuit limits (Wei 10/28 NEW-H1e, Card #132 Q1=A; config/kv/manifest.json: optuna=false):
// owned by trading:config (Phase 2 migrates to trading:risk_config), never overwritten by Optuna push.
export const DRAWDOWN_HALT_KEYS = new Set(['drawdownHalt', 'drawdown_halt'])
export const MAX_POSITION_PCT_KEYS = new Set(['maxPositionPct', 'max_position_pct'])
// Retired P4 bull-alignment trigger threshold (Card #213 D12 / #939): never written back by Optuna push.
export const BULL_ALIGNMENT_THRESHOLD_KEYS = new Set(['bullAlignmentThreshold', 'bull_alignment_threshold'])

export interface SkippedOptunaField {
  field: string
  reason: 'l4_distribution_owns_allocation_params' | 'trading_config_owns_extreme_vol_admission'
    | 'trading_config_owns_liquidity_ban' | 'trading_config_owns_drawdown_halt'
    | 'trading_config_owns_max_position_pct' | 'retired_circuit_bull_alignment_threshold'
}

export const COMPOSITE_OPTUNA_CONFIG_SOURCES = [
  'barrier',
  'signal',
  'sltp',
  'screener',
  'conformal',
  'risk_params',
  'rrg',
  'alpha_framework',
] as const

type AlphaFrameworkMerger = (config: any) => any

export const OPTUNA_CANDIDATE_GROUPS: Readonly<Record<string, readonly string[]>> = {
  selection: ['signal', 'screener', 'rrg', 'alpha_framework'],
  execution_risk: ['sltp', 'risk_params'],
  label_uncertainty: ['barrier', 'conformal'],
}

export function mergeOptunaConfigSource(
  current: TradingConfig,
  source: string,
  params: any,
  mergeAlphaFrameworkConfig: AlphaFrameworkMerger,
): { config: TradingConfig; updatedFields: string[]; skippedFields: SkippedOptunaField[] } {
  let config: any = current
  let updatedFields: string[] = []
  let skippedFields: SkippedOptunaField[] = []

  switch (source) {
    case 'barrier': {
      const barrier = {
        upperMult: Number(params.upper_mult ?? params.upperMult ?? current.barrier.upperMult),
        lowerMult: Number(params.lower_mult ?? params.lowerMult ?? current.barrier.lowerMult),
        upperPctCap: Number(params.upper_pct_cap ?? params.upperPctCap ?? current.barrier.upperPctCap),
        lowerPctCap: Number(params.lower_pct_cap ?? params.lowerPctCap ?? current.barrier.lowerPctCap),
        maxDays: Number(params.max_days ?? params.maxDays ?? current.barrier.maxDays),
      }
      config = { ...current, barrier }
      updatedFields = Object.keys(barrier).map((key) => `barrier.${key}`)
      break
    }
    case 'signal': {
      const signal = {
        strongSignalScore: Number(params.strong_signal_score ?? current.signal.strongSignalScore),
        buySignalScore: Number(params.buy_signal_score ?? current.signal.buySignalScore),
        holdSignalScore: Number(params.hold_signal_score ?? current.signal.holdSignalScore),
        consensusThreshold: Number(params.consensus_threshold ?? current.signal.consensusThreshold),
      }
      config = { ...current, signal }
      updatedFields = Object.keys(signal).map((key) => `signal.${key}`)
      break
    }
    case 'sltp': {
      const sltp = {
        slMultBase: Number(params.sl_mult ?? params.slMultBase ?? current.sltp.slMultBase),
        tpMultBase: Number(params.tp_mult ?? params.tpMultBase ?? current.sltp.tpMultBase),
        trailSwitch3pct: Number(params.trail_switch_3pct ?? params.trailSwitch3pct ?? current.sltp.trailSwitch3pct),
        trailSwitch8pct: Number(params.trail_switch_8pct ?? params.trailSwitch8pct ?? current.sltp.trailSwitch8pct),
        volThresholdLow: Number(params.vol_threshold_low ?? params.volThresholdLow ?? current.sltp.volThresholdLow),
        volThresholdHigh: Number(params.vol_threshold_high ?? params.volThresholdHigh ?? current.sltp.volThresholdHigh),
        slMultLow: Number(params.sl_mult_low ?? params.slMultLow ?? current.sltp.slMultLow),
        tpMultLow: Number(params.tp_mult_low ?? params.tpMultLow ?? current.sltp.tpMultLow),
        slMultHigh: Number(params.sl_mult_high ?? params.slMultHigh ?? current.sltp.slMultHigh),
        tpMultHigh: Number(params.tp_mult_high ?? params.tpMultHigh ?? current.sltp.tpMultHigh),
        volSkipThreshold: Number(params.vol_skip_threshold ?? params.volSkipThreshold ?? current.sltp.volSkipThreshold),
      }
      const exit = {
        ...current.exit,
        trailMultDefault: Number(params.trailMultDefault ?? current.exit.trailMultDefault),
        trailMultAt3pct: Number(params.trailMultAt3pct ?? current.exit.trailMultAt3pct),
        trailMultAt8pct: Number(params.trailMultAt8pct ?? current.exit.trailMultAt8pct),
        tp1SellRatio: Number(params.tp1SellRatio ?? current.exit.tp1SellRatio),
        timeStopDays: Number(params.timeStopDays ?? current.exit.timeStopDays),
        hardStopPct: Number(params.hardStopPct ?? current.exit.hardStopPct),
      }
      config = { ...current, sltp, exit }
      updatedFields = [
        ...Object.keys(sltp).map((key) => `sltp.${key}`),
        'exit.trailMult*',
        'exit.tp1SellRatio',
        'exit.timeStopDays',
        'exit.hardStopPct',
      ]
      break
    }
    case 'conformal': {
      const L2_formula = {
        ...current.L2_formula,
        ...(params.coverage != null && { conformal_coverage: Number(params.coverage) }),
        ...(params.min_calibration_size != null && { conformal_min_cal: Number(params.min_calibration_size) }),
        ...(params.max_residuals != null && { conformal_max_residuals: Number(params.max_residuals) }),
      }
      config = { ...current, L2_formula }
      updatedFields = ['L2_formula.conformal_*']
      break
    }
    case 'risk_params': {
      const rawParams = params && typeof params === 'object' ? params : {}
      const paramKeys = Object.keys(rawParams)
      if (paramKeys.some((key) => DRAWDOWN_HALT_KEYS.has(key))) {
        skippedFields.push({ field: 'circuit.drawdownHalt', reason: 'trading_config_owns_drawdown_halt' })
      }
      if (paramKeys.some((key) => MAX_POSITION_PCT_KEYS.has(key))) {
        skippedFields.push({ field: 'circuit.maxPositionPct', reason: 'trading_config_owns_max_position_pct' })
      }
      if (paramKeys.some((key) => BULL_ALIGNMENT_THRESHOLD_KEYS.has(key))) {
        skippedFields.push({ field: 'circuit.bullAlignmentThreshold', reason: 'retired_circuit_bull_alignment_threshold' })
      }
      const exit = {
        ...current.exit,
        ...(rawParams.trail_mult_1 != null && { trailMultDefault: Number(rawParams.trail_mult_1) }),
        ...(rawParams.trail_mult_2 != null && { trailMultAt3pct: Number(rawParams.trail_mult_2) }),
        ...(rawParams.trail_mult_3 != null && { trailMultAt8pct: Number(rawParams.trail_mult_3) }),
      }
      const sltp = {
        ...current.sltp,
        ...(rawParams.trail_switch_1 != null && { trailSwitch3pct: Number(rawParams.trail_switch_1) }),
        ...(rawParams.trail_switch_2 != null && { trailSwitch8pct: Number(rawParams.trail_switch_2) }),
      }
      const position = {
        ...current.position,
        ...(rawParams.risk_pct != null && { riskPctPerTrade: Number(rawParams.risk_pct) }),
        ...(rawParams.min_hold_days != null && { swapMinHoldDays: Number(rawParams.min_hold_days) }),
      }
      config = { ...current, exit, sltp, position }
      updatedFields = [
        'exit.trailMult*',
        'sltp.trailSwitch*',
        'position.risk_pct/min_hold_days',
      ]
      break
    }
    case 'rrg': {
      const rrg = {
        leadingBonus: Number(params.leadingBonus ?? params.leading_bonus ?? current.rrg.leadingBonus),
        improvingBonus: Number(params.improvingBonus ?? params.improving_bonus ?? current.rrg.improvingBonus),
        weakeningBonus: Number(params.weakeningBonus ?? params.weakening_bonus ?? current.rrg.weakeningBonus),
        laggingPenalty: Number(params.laggingPenalty ?? params.lagging_penalty ?? current.rrg.laggingPenalty),
      }
      config = { ...current, rrg }
      updatedFields = Object.keys(rrg).map((key) => `rrg.${key}`)
      break
    }
    case 'screener': {
      const screener = {
        ...current.screener,
        ...(params.minPrice != null && { minPrice: Number(params.minPrice) }),
        ...(params.maxPrice != null && { maxPrice: Number(params.maxPrice) }),
        ...(params.maxPerIndustry != null && { maxPerIndustry: Number(params.maxPerIndustry) }),
        ...(params.maxCandidates != null && { maxCandidates: Number(params.maxCandidates) }),
        ...(Array.isArray(params.chipScoreTiers) && { chipScoreTiers: params.chipScoreTiers.map(Number) }),
        ...(Array.isArray(params.chipIntensityThresholds) && { chipIntensityThresholds: params.chipIntensityThresholds.map(Number) }),
        ...(Array.isArray(params.consecBuyBonusTiers) && { consecBuyBonusTiers: params.consecBuyBonusTiers.map(Number) }),
        ...(Array.isArray(params.consecBuyDayThresholds) && { consecBuyDayThresholds: params.consecBuyDayThresholds.map(Number) }),
        ...(Array.isArray(params.rsiScoreTiers) && { rsiScoreTiers: params.rsiScoreTiers.map(Number) }),
        ...(params.macdNegativeFactor != null && { macdNegativeFactor: Number(params.macdNegativeFactor) }),
        ...(params.keltnerMultiplier != null && { keltnerMultiplier: Number(params.keltnerMultiplier) }),
        ...(params.natrThreshold != null && { natrThreshold: Number(params.natrThreshold) }),
        ...(Array.isArray(params.excessReturnRange) && { excessReturnRange: params.excessReturnRange.map(Number) }),
        ...(Array.isArray(params.volRatioRange) && { volRatioRange: params.volRatioRange.map(Number) }),
      }
      const rankingParams = params.ranking
      const ranking = rankingParams ? {
        ...current.ranking,
        ...(rankingParams.alpha != null && { alpha: Number(rankingParams.alpha) }),
        ...(rankingParams.beta != null && { beta: Number(rankingParams.beta) }),
        ...(rankingParams.gamma != null && { gamma: Number(rankingParams.gamma) }),
      } : current.ranking
      config = { ...current, screener, ranking }
      updatedFields = [
        ...Object.keys(screener).map((key) => `screener.${key}`),
        ...(rankingParams ? Object.keys(rankingParams).map((key) => `ranking.${key}`) : []),
      ]
      break
    }
    case 'alpha_framework': {
      const alphaParams = params.alphaFramework ?? params.alpha_framework ?? params
      const requestedAllocation = { ...(alphaParams.allocation ?? {}) }
      if (isL4PolicyV2(current.l4Distribution)) {
        const owned = Object.keys(requestedAllocation).filter(key => L4_OWNED_ALLOCATION_ALIASES.has(key))
        for (const key of owned) delete requestedAllocation[key]
        skippedFields = owned.map(key => ({ field: `alphaFramework.allocation.${key}`, reason: 'l4_distribution_owns_allocation_params' }))
      }
      // The extreme-vol admission parameters are statistical inference settings owned by
      // trading:config and changed by hand; a search over them would tune the gate to the OOF it tests.
      const requestedOverlay = { ...(alphaParams.riskOverlay ?? alphaParams.risk_overlay ?? {}) }
      const admissionKeys = Object.keys(requestedOverlay).filter(key => EXTREME_VOL_ADMISSION_KEYS.has(key))
      for (const key of admissionKeys) delete requestedOverlay[key]
      skippedFields = [...skippedFields, ...admissionKeys.map(key => ({
        field: `alphaFramework.riskOverlay.${key}`, reason: 'trading_config_owns_extreme_vol_admission' as const }))]
      const liquidityKeys = Object.keys(requestedOverlay).filter(key => LIQUIDITY_BAN_KEYS.has(key))
      for (const key of liquidityKeys) delete requestedOverlay[key]
      skippedFields = [...skippedFields, ...liquidityKeys.map(key => ({
        field: `alphaFramework.riskOverlay.${key}`, reason: 'trading_config_owns_liquidity_ban' as const }))]
      const alphaFramework = mergeAlphaFrameworkConfig({
        ...current.alphaFramework,
        ...alphaParams,
        riskOverlay: {
          ...current.alphaFramework.riskOverlay,
          ...requestedOverlay,
        },
        allocation: {
          ...current.alphaFramework.allocation,
          ...requestedAllocation,
          weights: {
            bull: {
              ...current.alphaFramework.allocation.weights.bull,
              ...((alphaParams.allocation?.weights ?? {}).bull ?? {}),
            },
            bear: {
              ...current.alphaFramework.allocation.weights.bear,
              ...((alphaParams.allocation?.weights ?? {}).bear ?? {}),
            },
            volatile: {
              ...current.alphaFramework.allocation.weights.volatile,
              ...((alphaParams.allocation?.weights ?? {}).volatile ?? {}),
            },
            sideways: {
              ...current.alphaFramework.allocation.weights.sideways,
              ...((alphaParams.allocation?.weights ?? {}).sideways ?? {}),
            },
          },
        },
      })
      config = { ...current, alphaFramework }
      updatedFields = [
        'alphaFramework.riskOverlay',
        'alphaFramework.allocation.slateSize',
        'alphaFramework.allocation.scoreRoundDecimals',
        'alphaFramework.allocation.weights',
        'alphaFramework.classification',
        'alphaFramework.regimeBucketMultipliers',
        'alphaFramework.scoring',
        'alphaFramework.executionOverlay',
        'alphaFramework.quality',
      ]
      break
    }
    case 'l2_sensitivity': {
      const pcircuit = { ...((params && typeof params.circuit === 'object' && params.circuit) || {}) }
      const pL2 = (params && typeof params.L2_formula === 'object' && params.L2_formula) || {}
      let strippedDrawdownHalt = false
      let strippedMaxPositionPct = false
      let strippedBullAlignmentThreshold = false
      for (const key of Object.keys(pcircuit)) {
        if (DRAWDOWN_HALT_KEYS.has(key)) {
          delete pcircuit[key]
          strippedDrawdownHalt = true
        } else if (MAX_POSITION_PCT_KEYS.has(key)) {
          delete pcircuit[key]
          strippedMaxPositionPct = true
        } else if (BULL_ALIGNMENT_THRESHOLD_KEYS.has(key)) {
          delete pcircuit[key]
          strippedBullAlignmentThreshold = true
        }
      }
      if (strippedDrawdownHalt) {
        skippedFields.push({ field: 'circuit.drawdownHalt', reason: 'trading_config_owns_drawdown_halt' })
      }
      if (strippedMaxPositionPct) {
        skippedFields.push({ field: 'circuit.maxPositionPct', reason: 'trading_config_owns_max_position_pct' })
      }
      if (strippedBullAlignmentThreshold) {
        skippedFields.push({ field: 'circuit.bullAlignmentThreshold', reason: 'retired_circuit_bull_alignment_threshold' })
      }
      const circuit = { ...current.circuit, ...pcircuit }
      const L2_formula = { ...current.L2_formula, ...pL2 }
      config = { ...current, circuit, L2_formula }
      updatedFields = [
        ...Object.keys(pcircuit).map((key) => `circuit.${key}`),
        ...Object.keys(pL2).map((key) => `L2_formula.${key}`),
      ]
      break
    }
    default:
      throw new Error(`unsupported composite Optuna source: ${source}`)
  }

  return { config, updatedFields, skippedFields }
}

export function mergeCompositeOptunaCandidate(
  current: TradingConfig,
  sources: Record<string, any>,
  mergeAlphaFrameworkConfig: AlphaFrameworkMerger,
  candidateGroup?: string,
): { config: TradingConfig; updatedFields: string[]; skippedFields: SkippedOptunaField[] } {
  const required = candidateGroup ? OPTUNA_CANDIDATE_GROUPS[candidateGroup] : COMPOSITE_OPTUNA_CONFIG_SOURCES
  if (!required) throw new Error(`unknown Optuna candidate group: ${candidateGroup}`)
  const extra = Object.keys(sources).filter(source => !required.includes(source as never))
  if (extra.length) throw new Error(`unexpected Optuna sources: ${extra.join(',')}`)
  const missing = required.filter((source) => !sources[source])
  if (missing.length > 0) throw new Error(`composite Optuna candidate missing sources: ${missing.join(',')}`)

  let config = current
  const updatedFields: string[] = []
  const skippedFields: SkippedOptunaField[] = []
  for (const source of COMPOSITE_OPTUNA_CONFIG_SOURCES.filter(source => required.includes(source as never))) {
    const merged = mergeOptunaConfigSource(config, source, sources[source], mergeAlphaFrameworkConfig)
    config = merged.config
    updatedFields.push(...merged.updatedFields)
    skippedFields.push(...merged.skippedFields)
  }
  return { config, updatedFields: [...new Set(updatedFields)], skippedFields }
}
