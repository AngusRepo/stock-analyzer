/**
 * Shared finite-descending score comparator with deterministic lexicographical tie-break.
 *
 * Ordering rules:
 * 1. Both finite -> higher score first (descending).
 * 2. Only one finite -> finite first, non-finite (NaN / ±Infinity / null / undefined) last.
 * 3. Equal finite scores or both non-finite -> ascending lexicographical order on tie key.
 */
export function compareFiniteDesc(
  leftScore: number | null | undefined,
  rightScore: number | null | undefined,
  leftTieKey?: string | null,
  rightTieKey?: string | null,
): number {
  const leftFinite = typeof leftScore === 'number' && Number.isFinite(leftScore)
  const rightFinite = typeof rightScore === 'number' && Number.isFinite(rightScore)
  if (leftFinite && rightFinite) {
    if (leftScore !== rightScore) return rightScore - leftScore
  } else if (leftFinite) {
    return -1
  } else if (rightFinite) {
    return 1
  }
  const leftKey = String(leftTieKey ?? '')
  const rightKey = String(rightTieKey ?? '')
  if (leftKey < rightKey) return -1
  if (leftKey > rightKey) return 1
  return 0
}
