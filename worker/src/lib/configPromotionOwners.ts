/**
 * configPromotionOwners.ts — Risk-owner field preservation during sandbox promote (Card #589).
 *
 * Route-only helper: MUST NOT be imported by `worker/src/node-runner/nativePaperJobMain.ts`
 * or any native identity input.
 */

function canonicalValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalValue)
  if (value && typeof value === 'object') {
    const record = value as Record<string, unknown>
    return Object.fromEntries(Object.keys(record).sort().map((k) => [k, canonicalValue(record[k])]))
  }
  return value
}

function valuesEqual(a: unknown, b: unknown): boolean {
  if (a === undefined && b === undefined) return true
  if (a === undefined || b === undefined) return false
  return JSON.stringify(canonicalValue(a)) === JSON.stringify(canonicalValue(b))
}

const RISK_OWNER_CIRCUIT_FIELDS = ['lossGuard', 'positionScales', 'drawdownHalt'] as const

/**
 * Preserve live raw `trading:config` risk-owner fields (`circuit.lossGuard`,
 * `circuit.positionScales`, and the presence/value of `circuit.drawdownHalt`)
 * when promoting an older Optuna sandbox snapshot.
 *
 * Returns `{ config, preserved }` where `preserved` lists every dotted path
 * whose candidate value differed from `currentRaw` and was restored/removed.
 */
export function preserveRiskOwnerFields<T extends Record<string, any>>(
  currentRaw: Record<string, any> | null | undefined,
  candidate: T,
): { config: T; preserved: string[] } {
  const next = structuredClone(candidate) as Record<string, any>
  const currentCircuit =
    currentRaw && typeof currentRaw.circuit === 'object' && currentRaw.circuit !== null
      ? (currentRaw.circuit as Record<string, unknown>)
      : {}
  const nextCircuit: Record<string, unknown> =
    next.circuit && typeof next.circuit === 'object' && next.circuit !== null
      ? { ...(next.circuit as Record<string, unknown>) }
      : {}

  const preserved: string[] = []
  for (const field of RISK_OWNER_CIRCUIT_FIELDS) {
    const hasCurrent = Object.prototype.hasOwnProperty.call(currentCircuit, field) && currentCircuit[field] !== undefined
    const hasCandidate = Object.prototype.hasOwnProperty.call(nextCircuit, field) && nextCircuit[field] !== undefined
    const beforeVal = hasCandidate ? nextCircuit[field] : undefined
    const targetVal = hasCurrent ? structuredClone(currentCircuit[field]) : undefined

    if (!valuesEqual(beforeVal, targetVal) || hasCandidate !== hasCurrent) {
      preserved.push(`circuit.${field}`)
    }

    if (hasCurrent) {
      nextCircuit[field] = targetVal
    } else {
      delete nextCircuit[field]
    }
  }

  next.circuit = nextCircuit
  return { config: next as T, preserved }
}
