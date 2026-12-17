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
import {
  buildScreenerSeedRow,
  normalizeScreenerSeedCandidate,
} from './screenerSeedQuality'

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
  assert.equal(maskedPartial.scope, 'partial_screener')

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
  assert.equal(maskedFull.scope, 'full')

  // Round-trip via readScoreV2Snapshot preserves null chipFlow and coverage
  const snap = readScoreV2Snapshot({ score_components: JSON.stringify(maskedFull) })
  assert.ok(snap)
  assert.equal(snap.components.chipFlow, null)
  assert.equal(snap.total, 72)
  assert.equal(snap.coverage, 0.75)

  // S2: Full payload with mlEdge=0, fundamentalQuality=0, technicalStructure=15, chipFlow=null stays full (total=20, NOT partial 30)
  const zeroFullPayload = buildScoreV2Components({
    mlEdge: 0,
    chipFlow: null,
    technicalStructure: 15,
    fundamentalQuality: 0,
  })
  assert.equal(zeroFullPayload.total, 20)
  assert.equal(zeroFullPayload.coverage, 0.75)
  const zeroFullWithoutCoverage = { ...zeroFullPayload }
  delete zeroFullWithoutCoverage.coverage
  const snapZeroFull = readScoreV2Snapshot({ score_components: JSON.stringify(zeroFullWithoutCoverage) })
  assert.ok(snapZeroFull)
  assert.equal(snapZeroFull.total, 20, 'explicit scope=full must not be misread as partial_screener')
  assert.equal(snapZeroFull.coverage, 0.75)

  // S2: coverage: null in stored JSON must NOT be coerced by Number(null) into 0
  const nullCoverageSnap = readScoreV2Snapshot({
    score_components: JSON.stringify({ ...maskedFull, coverage: null }),
  })
  assert.ok(nullCoverageSnap)
  assert.equal(nullCoverageSnap.coverage, 0.75)
}

// ── M3: Unified NaN / non-finite vs undefined / missing-key semantics ────────
{
  for (const nonFinite of [Number.NaN, Number.POSITIVE_INFINITY, 'abc']) {
    const partialNf = buildPartialScreenerScoreV2({
      chipScore40: nonFinite,
      techScore30: 24,
      momentumScore20: 16,
    })
    assert.equal(partialNf.components.chipFlow, null, `partial chipScore40=${String(nonFinite)} must mask`)
    assert.equal(partialNf.total, 40)
    assert.equal(partialNf.coverage, 0.5)

    const fullNf = buildScoreV2Components({
      mlEdge: 18,
      chipFlow: nonFinite,
      technicalStructure: 18,
      fundamentalQuality: 18,
    })
    assert.equal(fullNf.components.chipFlow, null, `full chipFlow=${String(nonFinite)} must mask`)
    assert.equal(fullNf.total, 72)
    assert.equal(fullNf.coverage, 0.75)
  }

  // Omitted / undefined key preserves legacy 0 (coverage=1) consistently in both entrypoints
  const partialUndef = buildPartialScreenerScoreV2({
    chipScore40: undefined,
    techScore30: 24,
    momentumScore20: 16,
  })
  assert.equal(partialUndef.components.chipFlow, 0)
  assert.equal(partialUndef.total, 20)
  assert.equal(partialUndef.coverage, 1)

  const partialOmitted = buildPartialScreenerScoreV2({
    techScore30: 24,
    momentumScore20: 16,
  })
  assert.equal(partialOmitted.components.chipFlow, 0)
  assert.equal(partialOmitted.total, 20)
  assert.equal(partialOmitted.coverage, 1)

  const fullUndef = buildScoreV2Components({
    mlEdge: 18,
    chipFlow: undefined,
    technicalStructure: 18,
    fundamentalQuality: 18,
  })
  assert.equal(fullUndef.components.chipFlow, 0)
  assert.equal(fullUndef.total, 54)
  assert.equal(fullUndef.coverage, 1)

  const fullOmitted = buildScoreV2Components({
    mlEdge: 18,
    technicalStructure: 18,
    fundamentalQuality: 18,
  })
  assert.equal(fullOmitted.components.chipFlow, 0)
  assert.equal(fullOmitted.total, 54)
  assert.equal(fullOmitted.coverage, 1)
}

// ── M1 + M2 + T6: screenerPolicy masks prod shape (chip_score=0 + missing_*) regardless of calibration switch/group size ──
function makeProdMissingCandidate(
  evidenceStatus: 'missing_chip_evidence' | 'missing_institutional_chip',
  segment = 'listed_otc',
): ScreenerScoreCandidate {
  // Exact production upstream shape from marketScreener.ts: chip_score=0 + missing_* evidence
  return {
    score: 20,
    chip_score: 0,
    tech_score: 24,
    momentum_score: 16, // technicalStructure = 20 -> masked renormalized total = 40
    market_segment: segment,
    score_components: JSON.stringify(buildPartialScreenerScoreV2({
      chipScore40: 0,
      techScore30: 24,
      momentumScore20: 16,
      chipEvidence: { evidenceStatus },
    })),
  }
}

function makeMaterializedCandidate(i: number, segment = 'listed_otc'): ScreenerScoreCandidate {
  const chip = 20 + (i % 10)
  return {
    score: 40,
    chip_score: chip,
    tech_score: 24,
    momentum_score: 16,
    market_segment: segment,
    score_components: JSON.stringify(buildPartialScreenerScoreV2({
      chipScore40: chip,
      techScore30: 24,
      momentumScore20: 16,
      chipEvidence: { evidenceStatus: 'materialized_institutional_only' },
    })),
  }
}

function assertMaskedCandidate(c: ScreenerScoreCandidate, label: string): void {
  assert.equal(c.chip_score, null, `${label}: chip_score must be masked to null`)
  const snap = readScoreV2Snapshot(c)
  assert.ok(snap, `${label}: score_components must parse`)
  assert.equal(snap.components.chipFlow, null, `${label}: chipFlow must be null`)
  assert.equal(snap.coverage, 0.5, `${label}: coverage must be 0.5`)
  assert.equal(c.score, snap.total, `${label}: candidate.score must match Score V2 total`)
  assert.equal(
    snap.total,
    Math.round((snap.components.technicalStructure * 2) * 10) / 10,
    `${label}: masked partial total must equal technicalStructure * 2`,
  )
}

{
  // Case 1: Calibration disabled (policy.enabled = false)
  const disabledCandidates: ScreenerScoreCandidate[] = [
    makeMaterializedCandidate(0),
    makeProdMissingCandidate('missing_chip_evidence'),
    makeProdMissingCandidate('missing_institutional_chip'),
  ]
  applyScreenerScoreCalibration(disabledCandidates, {
    enabled: false,
    method: 'percentile_zscore',
    minCrossSectionSize: 30,
    percentileWeight: 0.65,
    zScoreWeight: 0.35,
  })
  assert.equal(disabledCandidates[0].chip_score, 20, 'materialized candidate stays untouched when disabled')
  assertMaskedCandidate(disabledCandidates[1], 'disabled/missing_chip_evidence')
  assertMaskedCandidate(disabledCandidates[2], 'disabled/missing_institutional_chip')

  // Case 2: Small group (<30 candidates in segment) with policy.enabled = true
  const smallGroupCandidates: ScreenerScoreCandidate[] = [
    ...Array.from({ length: 30 }, (_, i) => makeMaterializedCandidate(i, 'listed')),
    makeMaterializedCandidate(1, 'small_otc'),
    makeProdMissingCandidate('missing_chip_evidence', 'small_otc'),
    makeProdMissingCandidate('missing_institutional_chip', 'small_otc'),
  ]
  applyScreenerScoreCalibration(smallGroupCandidates, {
    enabled: true,
    method: 'percentile_zscore',
    minCrossSectionSize: 30,
    percentileWeight: 0.65,
    zScoreWeight: 0.35,
  })
  assertMaskedCandidate(smallGroupCandidates[smallGroupCandidates.length - 2], 'smallGroup/missing_chip_evidence')
  assertMaskedCandidate(smallGroupCandidates[smallGroupCandidates.length - 1], 'smallGroup/missing_institutional_chip')

  // Case 3: Normal group (>=30 candidates) with BOTH prod chip_score=0+missing_* AND explicit chip_score=null
  const normalCandidates: ScreenerScoreCandidate[] = [
    ...Array.from({ length: 30 }, (_, i) => makeMaterializedCandidate(i)),
    makeProdMissingCandidate('missing_chip_evidence'),
    makeProdMissingCandidate('missing_institutional_chip'),
    {
      score: 40,
      chip_score: null,
      tech_score: 24,
      momentum_score: 16,
      market_segment: 'listed_otc',
    },
  ]
  applyScreenerScoreCalibration(normalCandidates, {
    enabled: true,
    method: 'percentile_zscore',
    minCrossSectionSize: 30,
    percentileWeight: 0.65,
    zScoreWeight: 0.35,
  })
  assertMaskedCandidate(normalCandidates[normalCandidates.length - 3], 'normal/missing_chip_evidence')
  assertMaskedCandidate(normalCandidates[normalCandidates.length - 2], 'normal/missing_institutional_chip')
  assertMaskedCandidate(normalCandidates[normalCandidates.length - 1], 'normal/explicit_null')
}

// ── M5: screenerSeedQuality persists null chip_score cleanly without chip_score_non_finite ──
{
  const maskedPayload = buildPartialScreenerScoreV2({
    chipScore40: null,
    techScore30: 24,
    momentumScore20: 16,
    chipEvidence: { evidenceStatus: 'missing_institutional_chip' },
  })
  const normalized = normalizeScreenerSeedCandidate({
    symbol: '8272',
    name: '全景軟體',
    sector: '資訊服務',
    industry: '資訊服務',
    score: maskedPayload.total,
    reason: '技術面轉強',
    chip_score: null,
    tech_score: 24,
    momentum_score: 16,
    score_components: JSON.stringify(maskedPayload),
  })
  assert.equal(normalized.row.chipScore, null, 'masked chip_score=null must persist as SQL NULL')
  assert.equal(normalized.row.seedScore, 40, 'legacy seedScore sums tech(24) + momentum(16) with masked chip treated as 0')
  assert.ok(!normalized.issues.includes('chip_score_non_finite'), 'masked chip_score=null must not emit chip_score_non_finite')
  assert.ok(!normalized.watchPoints.includes('screener_quality:chip_score_non_finite'))

  const built = buildScreenerSeedRow({
    candidate: {
      symbol: '8272',
      name: '全景軟體',
      sector: '資訊服務',
      industry: '資訊服務',
      chip_score: null,
      tech_score: 24,
      momentum_score: 16,
      score_components: JSON.stringify(maskedPayload),
    },
    rank: 1,
    currentPrice: 120.5,
  })
  assert.equal(built.row.chipScore, null)
  assert.ok(!built.watchPoints.includes('screener_quality:chip_score_non_finite'))

  // Contrast: non-finite NaN chip_score still reports chip_score_non_finite and clamps to 0
  const nanSeed = normalizeScreenerSeedCandidate({
    symbol: '2330',
    name: '台積電',
    sector: '半導體',
    industry: '半導體',
    chip_score: Number.NaN,
    tech_score: 24,
    momentum_score: 16,
  })
  assert.equal(nanSeed.row.chipScore, 0)
  assert.ok(nanSeed.issues.includes('chip_score_non_finite'))
}

console.log('✅ scoreV2ChipMask.test.ts PASS')
