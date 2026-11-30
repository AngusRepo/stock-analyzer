// GET /api/market/risk is public. The full packet also carries the level Paper trades on,
// the regime monitors, the optimistic target and the factor weights; those go only to
// GET /api/market/risk/runtime (admin). This projection is what anyone may read.

const INTERNAL_TOP_LEVEL = [
  'runtimeRisk',
  'marketOutlook',
  'regimeState',
  'regimeContext',
  'materializationGaps',
  'dataSourcePriority',
  'riskOwner',
  'riskUnavailableReason',
] as const

const PUBLIC_FACTOR_FIELDS = ['id', 'label', 'value', 'raw_value', 'score', 'status', 'source_date'] as const

function publicFactor(factor: unknown): Record<string, unknown> | null {
  if (!factor || typeof factor !== 'object') return null
  const source = factor as Record<string, unknown>
  const out: Record<string, unknown> = {}
  for (const key of PUBLIC_FACTOR_FIELDS) if (key in source) out[key] = source[key]
  return out
}

function publicFactors(value: unknown): Record<string, unknown>[] {
  return Array.isArray(value) ? value.map(publicFactor).filter((item): item is Record<string, unknown> => item != null) : []
}

export function publicMarketRisk(packet: Record<string, any>): Record<string, unknown> {
  const out: Record<string, unknown> = { ...packet }
  for (const key of INTERNAL_TOP_LEVEL) delete out[key]
  if (Array.isArray(packet.contextFactors)) out.contextFactors = publicFactors(packet.contextFactors)
  const factorPacket = packet.factorPacket
  out.factorPacket = factorPacket && typeof factorPacket === 'object'
    ? { date: factorPacket.date ?? null, score: factorPacket.score ?? null, level: factorPacket.level ?? null, factors: publicFactors(factorPacket.factors) }
    : null
  return out
}
