import assert from 'node:assert/strict'
import {
  buildPartialScreenerScoreV2,
  buildScoreV2Components,
  readScoreV2Snapshot,
} from './scoreV2Taxonomy'
import {
  applyScreenerScoreCalibration,
  type ScreenerScoreCandidate,
} from './screenerPolicy'

// ── T5: scoreV2Taxonomy mask & weight renormalization ────────────────────────
{
  // Partial screener: chipScore40 = null -> chipFlow = null, total = technicalStructure * 2, coverage = 0.5
  const maskedPartial = buildPartialScreenerScoreV2({
    chipScore40: null,
    techScore30: 24,
    momentumScore20: 16, // tech+mom = 40/50 -> technicalStructure = 20/25
    chipEvidence: { evidenceStatus: 'missing_institutional_chip' },
  })
  assert.equal(maskedPartial.components.chipFlow, null, 'chipScore40=null must NOT rescale to 0')
  assert.equal(maskedPartial.components.technicalStructure, 20)
  assert.equal(maskedPartial.total, 40, 'masked partial screener must renormalize technicalStructure * 2 (=40), not sum with 0 (=20)')
  assert.equal(maskedPartial.coverage, 0.5)

  // Contrast: genuine 0 chipScore40 stays 0 (NOT masked) and is NOT doubled!
  const genuineZeroPartial = buildPartialScreenerScoreV2({
    chipScore40: 0,
    techScore30: 24,
    momentumScore20: 16,
  })
  assert.equal(genuineZeroPartial.components.chipFlow, 0)
  assert.equal(genuineZeroPartial.total, 20)
  assert.equal(genuineZeroPartial.coverage, 1)

  // Full 4-dimension Score V2: chipFlow = null -> renormalize over 75/100 weights, coverage = 0.75
  const maskedFull = buildScoreV2Components({
    mlEdge: 18,
    chipFlow: null,
    technicalStructure: 18,
    fundamentalQuality: 18,
  })
  assert.equal(maskedFull.components.chipFlow, null)
  assert.equal(maskedFull.total, 72, '54 * (100/75) = 72.0')
  assert.equal(maskedFull.coverage, 0.75)

  // Round-trip via readScoreV2Snapshot preserves null chipFlow and coverage
  const snap = readScoreV2Snapshot({ score_components: JSON.stringify(maskedFull) })
  assert.ok(snap)
  assert.equal(snap.components.chipFlow, null)
  assert.equal(snap.total, 72)
  assert.equal(snap.coverage, 0.75)
}

// ── T6: screenerPolicy calibration passes null chip_score through directly (never rawChip ?? 0) ──
{
  const candidates: ScreenerScoreCandidate[] = [
    ...Array.from({ length: 30 }, (_, i) => ({
      score: 40,
      chip_score: 20 + (i % 10),
      tech_score: 24,
      momentum_score: 16,
      market_segment: 'listed_otc',
      score_components: JSON.stringify(buildPartialScreenerScoreV2({
        chipScore40: 20 + (i % 10),
        techScore30: 24,
        momentumScore20: 16,
        chipEvidence: { evidenceStatus: 'materialized_institutional_only' },
      })),
    })),
    {
      score: 40,
      chip_score: null,
      tech_score: 24,
      momentum_score: 16,
      market_segment: 'listed_otc',
      score_components: JSON.stringify(buildPartialScreenerScoreV2({
        chipScore40: null,
        techScore30: 24,
        momentumScore20: 16,
        chipEvidence: { evidenceStatus: 'missing_institutional_chip' },
      })),
    },
    {
      // Even without chipEvidence metadata, an explicit chip_score: null must pass through as null (never rawChip ?? 0)!
      score: 40,
      chip_score: null,
      tech_score: 24,
      momentum_score: 16,
      market_segment: 'listed_otc',
    },
  ]

  applyScreenerScoreCalibration(candidates, {
    enabled: true,
    method: 'percentile_zscore',
    minCrossSectionSize: 30,
    percentileWeight: 0.65,
    zScoreWeight: 0.35,
  })

  for (const masked of candidates.slice(-2)) {
    assert.equal(masked.chip_score, null, 'null chip_score must pass through calibration as null (never 0)')
    const snap = readScoreV2Snapshot(masked)
    assert.ok(snap)
    assert.equal(snap.components.chipFlow, null)
    assert.equal(snap.coverage, 0.5)
    assert.equal(masked.score, snap.total)
    assert.equal(snap.total, Math.round((snap.components.technicalStructure * 2) * 10) / 10)
  }
}

console.log('✅ scoreV2ChipMask.test.ts PASS')
