import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

const entry = readFileSync('src/lib/paperEntryTasks.ts', 'utf8')
assert.match(entry, /getRiskConfig\(env\.KV\)/)
assert.match(entry, /riskCfg\.position\.maxPerSector/)
assert.match(entry, /riskCfg\.position\.maxSingleNamePct/)
assert.match(entry, /riskCfg\.position\.correlationWindow/)
assert.match(entry, /riskCfg\.position\.correlationThreshold/)
assert.match(entry, /assessPositionCorrelation/)
assert.match(entry, /position_correlation_cap/)
assert.doesNotMatch(entry, /sectorCountMap\.get\(recSector\).*>= 2/)
// C28-01: the overlap minimum is the KV value, never a literal.
const rotation = readFileSync('src/lib/l4RotationGate.ts', 'utf8')
for (const source of [entry, rotation]) {
  assert.match(source, /minimumOverlappingReturns:\s*riskCfg\.position\.minCorrelationOverlap\s*[,}]/)
  assert.doesNotMatch(source, /minCorrelationOverlap\s*(\|\||\?\?)/)
  assert.doesNotMatch(source, /minimumOverlappingReturns:\s*\d/)
  // Card #923: both Worker correlation checks must feed adj_close via positionPriceRowsFromAdjustedClose, never raw close.
  assert.match(source, /positionPriceRowsFromAdjustedClose/)
}
const bridge = readFileSync('src/lib/stockIdentityMarketBridge.ts', 'utf8')
assert.match(bridge, /sp\.adj_close/)
const dist = readFileSync('src/lib/positionRiskDistribution.ts', 'utf8')
const projMatch = dist.match(/export function positionPriceRowsFromAdjustedClose[\s\S]*?\n\}/)
assert.ok(projMatch, 'positionPriceRowsFromAdjustedClose must exist')
assert.doesNotMatch(projMatch[0], /row\.close\b/, 'adj_close projection must never substitute raw close')

console.log('position risk distribution contract passed')
