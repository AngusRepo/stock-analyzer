export const SCORE_V2_VERSION = 'score_v2'

export const SCORE_V2_WEIGHTS = {
  mlEdge: 25,
  chipFlow: 25,
  technicalStructure: 25,
  fundamentalQuality: 25,
  newsTheme: 0,
} as const

export interface ScoreV2TechnicalBreakdown {
  trendStructure?: number
  volatilityStructure?: number
  reversalExtreme?: number
  volumeConfirmation?: number
  executionRisk?: number
}

export interface ScoreV2Input {
  mlEdge?: unknown
  chipFlow?: unknown
  technicalStructure?: unknown
  fundamentalQuality?: unknown
  newsTheme?: unknown
  technicalBreakdown?: ScoreV2TechnicalBreakdown | null
  chipEvidence?: Record<string, unknown> | null
  riskFlags?: string[]
  reasons?: string[]
}

export interface PartialScreenerScoreV2Input {
  chipScore40?: unknown
  techScore30?: unknown
  momentumScore20?: unknown
  chipEvidence?: Record<string, unknown> | null
  reasons?: string[]
}

export interface ScoreV2Components {
  mlEdge: number
  chipFlow: number | null
  technicalStructure: number
  fundamentalQuality: number
  newsTheme: number
}

export interface ScoreV2Payload {
  version: typeof SCORE_V2_VERSION
  scope?: 'partial_screener' | 'full'
  weights: typeof SCORE_V2_WEIGHTS
  components: ScoreV2Components
  total: number
  /** Available weight fraction after chipFlow masking (1.0 when chipFlow is present; 0.75 full / 0.5 partial when masked). */
  coverage?: number
  finalScore?: number
  alphaAdjustment?: number
  technicalBreakdown?: Required<ScoreV2TechnicalBreakdown>
  technicalSignals?: Record<string, unknown>
  riskFlags: string[]
  reasons: string[]
  alphaReason?: Record<string, unknown>
  chipEvidence?: Record<string, unknown>
  mlEdgePolicy?: Record<string, unknown>
  fundamentalQuality?: Record<string, unknown>
  reasonVariants?: Record<string, any>
}

export interface ScoreV2StorageRow {
  score_components?: unknown
}

export type ScoreV2SnapshotSource = 'score_v2'

export interface ScoreV2Snapshot {
  source: ScoreV2SnapshotSource
  payload: ScoreV2Payload
  components: ScoreV2Components
  total: number
  coverage: number
  finalScore: number
  alphaAdjustment: number
  technicalBreakdown?: Required<ScoreV2TechnicalBreakdown>
  technicalSignals?: Record<string, unknown>
  riskFlags: string[]
  reasons: string[]
  alphaReason?: Record<string, unknown>
  chipEvidence?: Record<string, unknown>
  mlEdgePolicy?: Record<string, unknown>
  fundamentalQuality?: Record<string, unknown>
  reasonVariants?: Record<string, any>
}

export interface ScoreV2SnapshotSummary {
  version: typeof SCORE_V2_VERSION
  source: ScoreV2SnapshotSource
  weights: typeof SCORE_V2_WEIGHTS
  components: ScoreV2Components
  total: number
  coverage: number
  finalScore: number
  alphaAdjustment: number
  technicalBreakdown?: Required<ScoreV2TechnicalBreakdown>
  technicalSignals?: Record<string, unknown>
  riskFlags: string[]
  reasons: string[]
  alphaReason?: Record<string, unknown>
  chipEvidence?: Record<string, unknown>
  mlEdgePolicy?: Record<string, unknown>
  fundamentalQuality?: Record<string, unknown>
  reasonVariants?: Record<string, any>
}

export interface ScoreV2ComponentPct {
  mlPct: number
  chipPct: number
  technicalPct: number
  fundamentalPct: number
  newsPct: number
}

function finiteNumber(value: unknown): number | null {
  if (value === null || value === undefined || value === '' || typeof value === 'boolean') return null
  const n = typeof value === 'number' ? value : Number(value)
  return Number.isFinite(n) ? n : null
}

function round1(value: number): number {
  return Math.round(value * 10) / 10
}

function clampScore(value: unknown, maxScore: number): number {
  const n = finiteNumber(value)
  if (n == null) return 0
  return round1(Math.max(0, Math.min(maxScore, n)))
}

function buildTechnicalBreakdown(input?: ScoreV2TechnicalBreakdown | null): Required<ScoreV2TechnicalBreakdown> | undefined {
  if (!input) return undefined
  return {
    trendStructure: clampScore(input.trendStructure, 7),
    volatilityStructure: clampScore(input.volatilityStructure, 5),
    reversalExtreme: clampScore(input.reversalExtreme, 5),
    volumeConfirmation: clampScore(input.volumeConfirmation, 6),
    executionRisk: clampScore(input.executionRisk, 2),
  }
}

function rescale(value: unknown, oldMax: number, newMax: number): number {
  const n = finiteNumber(value)
  if (n == null || oldMax <= 0) return 0
  return clampScore((Math.max(0, Math.min(oldMax, n)) / oldMax) * newMax, newMax)
}

function rescaleOrNull(value: unknown, oldMax: number, newMax: number): number | null {
  if (value === null) return null
  const n = finiteNumber(value)
  if (n == null || oldMax <= 0) return null
  return clampScore((Math.max(0, Math.min(oldMax, n)) / oldMax) * newMax, newMax)
}

function parseJsonRecord(value: unknown): Record<string, unknown> | null {
  if (!value) return null
  if (typeof value === 'object' && !Array.isArray(value)) return value as Record<string, unknown>
  if (typeof value !== 'string') return null
  const trimmed = value.trim()
  if (!trimmed) return null
  try {
    const parsed = JSON.parse(trimmed)
    return parsed && typeof parsed === 'object' && !Array.isArray(parsed)
      ? parsed as Record<string, unknown>
      : null
  } catch {
    return null
  }
}

function parseComponentsRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null
}

function parseScoreV2Payload(value: unknown): ScoreV2Payload | null {
  const record = parseJsonRecord(value)
  if (!record || record.version !== SCORE_V2_VERSION) return null
  const components = parseComponentsRecord(record.components)
  if (!components) return null
  const storedCoverage = typeof record.coverage === 'number' && Number.isFinite(record.coverage)
    ? record.coverage
    : null
  const hasChipKey = Object.prototype.hasOwnProperty.call(components, 'chipFlow')
  const chipFlowInput = hasChipKey ? components.chipFlow : undefined
  const chipFlowMasked = hasChipKey && finiteNumber(chipFlowInput) === null
  const partialCoverageRatio = Math.round(
    (SCORE_V2_WEIGHTS.technicalStructure / (SCORE_V2_WEIGHTS.chipFlow + SCORE_V2_WEIGHTS.technicalStructure)) * 100,
  ) / 100
  const explicitScope = record.scope === 'partial_screener' || record.scope === 'full' ? record.scope : undefined
  const isPartialMasked = chipFlowMasked && (
    explicitScope === 'partial_screener'
    || (explicitScope === undefined && (
      storedCoverage === partialCoverageRatio
      || (finiteNumber(components.mlEdge) === 0 && finiteNumber(components.fundamentalQuality) === 0 && storedCoverage == null)
    ))
  )
  const payload = buildScoreV2Components({
    ...(isPartialMasked ? {} : { mlEdge: components.mlEdge, fundamentalQuality: components.fundamentalQuality }),
    chipFlow: chipFlowMasked ? null : chipFlowInput,
    technicalStructure: components.technicalStructure,
    newsTheme: components.newsTheme,
    technicalBreakdown: parseComponentsRecord(record.technicalBreakdown) as ScoreV2TechnicalBreakdown | null,
    riskFlags: Array.isArray(record.riskFlags) ? record.riskFlags.map(String) : [],
    reasons: Array.isArray(record.reasons) ? record.reasons.map(String) : [],
  })
  const finalScore = finiteNumber(record.finalScore)
  const alphaAdjustment = finiteNumber(record.alphaAdjustment)
  return {
    ...payload,
    ...(explicitScope ? { scope: explicitScope } : {}),
    ...(storedCoverage != null ? { coverage: Math.max(0, Math.min(1, Math.round(storedCoverage * 100) / 100)) } : {}),
    ...(finalScore != null ? { finalScore: clampScore(finalScore, 100) } : {}),
    ...(alphaAdjustment != null ? { alphaAdjustment: round1(alphaAdjustment) } : {}),
    ...(parseComponentsRecord(record.technicalSignals) ? { technicalSignals: parseComponentsRecord(record.technicalSignals)! } : {}),
    ...(parseComponentsRecord(record.alphaReason) ? { alphaReason: parseComponentsRecord(record.alphaReason)! } : {}),
    ...(parseComponentsRecord(record.chipEvidence) ? { chipEvidence: parseComponentsRecord(record.chipEvidence)! } : {}),
    ...(parseComponentsRecord(record.mlEdgePolicy) ? { mlEdgePolicy: parseComponentsRecord(record.mlEdgePolicy)! } : {}),
    ...(parseComponentsRecord(record.fundamentalQuality) ? { fundamentalQuality: parseComponentsRecord(record.fundamentalQuality)! } : {}),
    ...(parseComponentsRecord(record.reasonVariants) ? { reasonVariants: parseComponentsRecord(record.reasonVariants)! as Record<string, any> } : {}),
  }
}

function pct(value: number, total: number): number {
  if (!Number.isFinite(total) || total <= 0) return 0
  return Math.round((value / total) * 100) / 100
}

export function buildScoreV2Components(input: ScoreV2Input): ScoreV2Payload {
  // Unified chip mask contract (parity with Python recommendation_service):
  // - null or non-finite chipFlow -> masked (chipFlow = null, renormalize over available weights)
  // - omitted / undefined chipFlow -> legacy 0 (coverage = 1, backward-compatible with pre-mask payloads)
  const chipMasked = input.chipFlow !== undefined && finiteNumber(input.chipFlow) === null
  const mlEdge = clampScore(input.mlEdge, SCORE_V2_WEIGHTS.mlEdge)
  const chipFlow: number | null = chipMasked ? null : clampScore(input.chipFlow, SCORE_V2_WEIGHTS.chipFlow)
  const technicalStructure = clampScore(input.technicalStructure, SCORE_V2_WEIGHTS.technicalStructure)
  const fundamentalQuality = clampScore(input.fundamentalQuality, SCORE_V2_WEIGHTS.fundamentalQuality)
  const newsTheme = clampScore(input.newsTheme, SCORE_V2_WEIGHTS.newsTheme)
  const components: ScoreV2Components = {
    mlEdge,
    chipFlow,
    technicalStructure,
    fundamentalQuality,
    newsTheme,
  }
  const hasFullDimensions = input.mlEdge !== undefined || input.fundamentalQuality !== undefined
  const scope: 'partial_screener' | 'full' = hasFullDimensions ? 'full' : 'partial_screener'
  let total: number
  let coverage: number
  if (chipFlow === null) {
    if (hasFullDimensions) {
      // Full 4-dimension Score V2 with chipFlow masked: renormalize over available 75/100 weights.
      const availableWeight = SCORE_V2_WEIGHTS.mlEdge + SCORE_V2_WEIGHTS.technicalStructure + SCORE_V2_WEIGHTS.fundamentalQuality
      const rawSum = mlEdge + technicalStructure + fundamentalQuality + newsTheme
      total = availableWeight > 0 ? clampScore((rawSum * 100) / availableWeight, 100) : 0
      coverage = Math.round((availableWeight / 100) * 100) / 100
    } else {
      // Partial screener Score V2 (50pt max: chipFlow 25 + technicalStructure 25): renormalize technicalStructure * 2.
      const screenerMax = SCORE_V2_WEIGHTS.chipFlow + SCORE_V2_WEIGHTS.technicalStructure
      const availableWeight = SCORE_V2_WEIGHTS.technicalStructure
      total = availableWeight > 0 ? clampScore((technicalStructure * screenerMax) / availableWeight, screenerMax) : 0
      coverage = screenerMax > 0 ? Math.round((availableWeight / screenerMax) * 100) / 100 : 0
    }
  } else {
    total = round1(mlEdge + chipFlow + technicalStructure + fundamentalQuality + newsTheme)
    coverage = 1
  }
  const technicalBreakdown = buildTechnicalBreakdown(input.technicalBreakdown)
  return {
    version: SCORE_V2_VERSION,
    scope,
    weights: SCORE_V2_WEIGHTS,
    components,
    total,
    coverage,
    ...(technicalBreakdown ? { technicalBreakdown } : {}),
    ...(input.chipEvidence ? { chipEvidence: input.chipEvidence } : {}),
    riskFlags: [...new Set((input.riskFlags ?? []).map(String).filter(Boolean))],
    reasons: [...new Set((input.reasons ?? []).map(String).filter(Boolean))],
  }
}

export function readScoreV2Snapshot(row: ScoreV2StorageRow): ScoreV2Snapshot | null {
  const canonical = parseScoreV2Payload(row.score_components)
  if (!canonical) return null
  const payload = canonical
  const finalScore = payload.finalScore ?? payload.total
  const alphaAdjustment = payload.alphaAdjustment ?? round1(finalScore - payload.total)
  const coverage = payload.coverage ?? (payload.components.chipFlow === null ? 0.75 : 1)
  return {
    source: 'score_v2',
    payload,
    components: payload.components,
    total: payload.total,
    coverage,
    finalScore: clampScore(finalScore, 100),
    alphaAdjustment,
    ...(payload.technicalBreakdown ? { technicalBreakdown: payload.technicalBreakdown } : {}),
    ...(payload.technicalSignals ? { technicalSignals: payload.technicalSignals } : {}),
    riskFlags: payload.riskFlags,
    reasons: payload.reasons,
    ...(payload.alphaReason ? { alphaReason: payload.alphaReason } : {}),
    ...(payload.chipEvidence ? { chipEvidence: payload.chipEvidence } : {}),
    ...(payload.mlEdgePolicy ? { mlEdgePolicy: payload.mlEdgePolicy } : {}),
    ...(payload.fundamentalQuality ? { fundamentalQuality: payload.fundamentalQuality } : {}),
    ...(payload.reasonVariants ? { reasonVariants: payload.reasonVariants } : {}),
  }
}

export function serializeScoreV2Snapshot(snapshot: ScoreV2Snapshot): ScoreV2SnapshotSummary {
  return {
    version: SCORE_V2_VERSION,
    source: snapshot.source,
    weights: snapshot.payload.weights,
    components: snapshot.components,
    total: snapshot.total,
    coverage: snapshot.coverage,
    finalScore: snapshot.finalScore,
    alphaAdjustment: snapshot.alphaAdjustment,
    ...(snapshot.technicalBreakdown ? { technicalBreakdown: snapshot.technicalBreakdown } : {}),
    ...(snapshot.technicalSignals ? { technicalSignals: snapshot.technicalSignals } : {}),
    riskFlags: snapshot.riskFlags,
    reasons: snapshot.reasons,
    ...(snapshot.alphaReason ? { alphaReason: snapshot.alphaReason } : {}),
    ...(snapshot.chipEvidence ? { chipEvidence: snapshot.chipEvidence } : {}),
    ...(snapshot.mlEdgePolicy ? { mlEdgePolicy: snapshot.mlEdgePolicy } : {}),
    ...(snapshot.fundamentalQuality ? { fundamentalQuality: snapshot.fundamentalQuality } : {}),
    ...(snapshot.reasonVariants ? { reasonVariants: snapshot.reasonVariants } : {}),
  }
}

export function scoreV2ComponentPercentages(snapshot: ScoreV2Snapshot): ScoreV2ComponentPct {
  return {
    mlPct: pct(snapshot.components.mlEdge, snapshot.total),
    chipPct: snapshot.components.chipFlow == null ? 0 : pct(snapshot.components.chipFlow, snapshot.total),
    technicalPct: pct(snapshot.components.technicalStructure, snapshot.total),
    fundamentalPct: pct(snapshot.components.fundamentalQuality, snapshot.total),
    newsPct: pct(snapshot.components.newsTheme, snapshot.total),
  }
}

export function buildPartialScreenerScoreV2(input: PartialScreenerScoreV2Input): ScoreV2Payload {
  const legacyTech = finiteNumber(input.techScore30) ?? 0
  const legacyMomentum = finiteNumber(input.momentumScore20) ?? 0
  const technicalStructure = rescale(legacyTech + legacyMomentum, 50, SCORE_V2_WEIGHTS.technicalStructure)
  const volumeConfirmation = rescale(legacyMomentum, 20, 6)
  // Same contract as buildScoreV2Components:
  // - omitted / undefined -> legacy 0 (coverage = 1)
  // - null or non-finite -> masked (chipFlow = null, coverage = 0.5)
  const chipFlow = input.chipScore40 === undefined
    ? 0
    : rescaleOrNull(input.chipScore40, 40, SCORE_V2_WEIGHTS.chipFlow)
  return buildScoreV2Components({
    chipFlow,
    technicalStructure,
    technicalBreakdown: {
      volumeConfirmation,
    },
    chipEvidence: input.chipEvidence,
    reasons: input.reasons,
  })
}
