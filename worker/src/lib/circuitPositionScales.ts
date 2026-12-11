// Relative circuit position scales (trading:config.circuit.positionScales).
// Each scale multiplies the circuit baseline maxPositionPct, so a change to the
// baseline never moves the L4 single-name ratio. The block is never defaulted:
// the merged config (and its runtime approval identity) changes only when the
// staged policy activation writes it.
// Sole P5 scale owner is circuit.lossGuard.scale; lossStreak is accepted only
// during the Phase 2 transition (validated in (0, 1], never read or returned)
// and rejected in Phase 3 once KV drops it via l4-policy-circuit-scales-change-v1.
export interface CircuitPositionScales {
  highVol: number
  severeHighVol: number
  momentumZone: { RED: number; YELLOW: number }
}

export function circuitPositionScales(circuit: { positionScales?: unknown } | null | undefined): CircuitPositionScales | null {
  const scales = circuit?.positionScales as Record<string, any> | undefined | null
  if (scales === undefined || scales === null) return null
  const keys = typeof scales === 'object' ? Object.keys(scales).sort().join() : ''
  const hasTransitionKey = keys === 'highVol,lossStreak,momentumZone,severeHighVol'
  const zone = scales.momentumZone
  const values = [scales.highVol, scales.severeHighVol, zone?.RED, zone?.YELLOW, ...(hasTransitionKey ? [scales.lossStreak] : [])]
  if (typeof scales !== 'object' || (keys !== 'highVol,momentumZone,severeHighVol' && !hasTransitionKey)
      || typeof zone !== 'object' || zone === null || Object.keys(zone).sort().join() !== 'RED,YELLOW'
      || values.some(v => typeof v !== 'number' || !Number.isFinite(v) || v <= 0 || v > 1)) {
    throw new Error('circuit_position_scales_invalid')
  }
  return {
    highVol: scales.highVol,
    severeHighVol: scales.severeHighVol,
    momentumZone: { RED: zone.RED, YELLOW: zone.YELLOW },
  }
}
