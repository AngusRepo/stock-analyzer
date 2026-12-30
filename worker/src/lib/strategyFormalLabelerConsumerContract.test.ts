import assert from 'node:assert/strict'
import fs from 'node:fs'

const sources = {
  marginal: fs.readFileSync('src/lib/strategyMarginalEdgeV4.ts', 'utf8'),
  eligibility: fs.readFileSync('src/lib/strategyRouteBackfillEligibility.ts', 'utf8'),
  recovery: fs.readFileSync('src/lib/matureSelectionEvidenceRecovery.ts', 'utf8'),
  closure: fs.readFileSync('src/lib/eveningChainEvidenceClosure.ts', 'utf8'),
  maturity: fs.readFileSync('src/lib/pipelineDecisionMaturity.ts', 'utf8'),
  publicRoute: fs.readFileSync('src/routes/other.ts', 'utf8'),
  adminRoute: fs.readFileSync('src/routes/adminWriteRoutes.ts', 'utf8'),
}
const learning = fs.readFileSync('src/lib/strategyLearning.ts', 'utf8')
const selectionReferenceEvidence = fs.readFileSync('src/lib/selectionReferenceEvidence.ts', 'utf8')
// The backfill date SQL lives in buildStrategyRedundancyBackfillDatesSql so its equivalence is testable.
const backfillDatesBuilder = selectionReferenceEvidence.slice(
  selectionReferenceEvidence.indexOf('export function buildStrategyRedundancyBackfillDatesSql'),
  selectionReferenceEvidence.indexOf('export function isStrategyFormalMatureEvidencePair'),
)

const rewardConsumer = learning.slice(
  learning.indexOf('export async function listStrategyRewardSourceRows'),
  learning.indexOf('export async function persistStrategyRewardLedgerRows'),
)
assert.match(rewardConsumer, /STRATEGY_FORMAL_LABELER_VERSIONS\.map\(\(\) => '\?'\)\.join\(','\)/)
assert.match(rewardConsumer, /\.\.\.STRATEGY_FORMAL_LABELER_VERSIONS/)
assert.doesNotMatch(rewardConsumer, /\bSTRATEGY_FORMAL_LABELER_VERSION\b/)
assert.doesNotMatch(rewardConsumer, /\bSTRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION\b/)

const strategySpec = fs.readFileSync('src/lib/strategySpec.ts', 'utf8')
assert.match(strategySpec, /STRATEGY_FORMAL_LABELER_VERSION = 'strategy-labeler-v4-neutral-sentiment-v1'/)
assert.match(strategySpec, /STRATEGY_FORMAL_LABELER_PRIOR_VERSION = 'strategy-labeler-v3-regime-veto-counterfactual-v1'/)
assert.match(strategySpec, /STRATEGY_FORMAL_LABELER_LEGACY_VERSION = 'strategy-labeler-v2-revenue-pit-fuse-v1'/)
assert.match(strategySpec, /STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION =[\s\S]*'strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1'/)
assert.match(strategySpec, /STRATEGY_FORMAL_LABELER_VERSIONS = \[[\s\S]*STRATEGY_FORMAL_LABELER_VERSION,[\s\S]*STRATEGY_FORMAL_LABELER_PRIOR_VERSION,[\s\S]*STRATEGY_FORMAL_LABELER_LEGACY_VERSION,[\s\S]*STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION/)

// Board #232 PR-A: every non-producer consumer referencing STRATEGY_FORMAL_LABELER_VERSION
// must also accept STRATEGY_FORMAL_LABELER_PRIOR_VERSION (v3) or STRATEGY_FORMAL_LABELER_VERSIONS
// so pre-deploy v3 matrices inside the mature window remain accepted without triggering mass rebuilds.
const historicalScreener = fs.readFileSync('src/lib/historicalScreenerArtifactEvidence.ts', 'utf8')
for (const [name, source] of Object.entries({
  ...sources,
  learning,
  selectionReferenceEvidence,
  historicalScreener,
})) {
  if (/\bSTRATEGY_FORMAL_LABELER_VERSION\b/.test(source)) {
    assert(
      /\bSTRATEGY_FORMAL_LABELER_PRIOR_VERSION\b/.test(source) || /\bSTRATEGY_FORMAL_LABELER_VERSIONS\b/.test(source),
      `${name} references STRATEGY_FORMAL_LABELER_VERSION and must also accept PRIOR or VERSIONS`,
    )
  }
}

// Also scan every production source file under src/lib and src/routes (excluding strategySpec definition
// and multiStrategyPleRouter producer alias) so no VERSION-only consumer can slip through.
for (const dir of ['src/lib', 'src/routes']) {
  for (const file of fs.readdirSync(dir).filter((f) => f.endsWith('.ts') && !f.endsWith('.test.ts') && !f.endsWith('.testSupport.ts'))) {
    if (file === 'strategySpec.ts' || file === 'multiStrategyPleRouter.ts') continue
    const content = fs.readFileSync(`${dir}/${file}`, 'utf8')
    if (/\bSTRATEGY_FORMAL_LABELER_VERSION\b/.test(content)) {
      assert(
        /\bSTRATEGY_FORMAL_LABELER_PRIOR_VERSION\b/.test(content) || /\bSTRATEGY_FORMAL_LABELER_VERSIONS\b/.test(content),
        `${dir}/${file} references STRATEGY_FORMAL_LABELER_VERSION without PRIOR or VERSIONS`,
      )
    }
  }
}

// V5 selector SQL in strategyLearning.ts must explicitly include PRIOR alongside VERSION, LEGACY, RECONSTRUCTION.
assert.match(
  learning,
  /mr\.labeler_version IN \(\s*'\$\{STRATEGY_FORMAL_LABELER_VERSION\}',\s*'\$\{STRATEGY_FORMAL_LABELER_PRIOR_VERSION\}',\s*'\$\{STRATEGY_FORMAL_LABELER_LEGACY_VERSION\}',\s*'\$\{STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION\}'\s*\)/,
  'strategyLearning.ts V5 selector SQL must include STRATEGY_FORMAL_LABELER_PRIOR_VERSION',
)
// Every SQL query in eveningChainEvidenceClosure.ts & matureSelectionEvidenceRecovery.ts binding VERSION must also bind PRIOR.
assert.equal(
  (sources.closure.match(/STRATEGY_FORMAL_LABELER_VERSION,\s*\n\s*STRATEGY_FORMAL_LABELER_PRIOR_VERSION,\s*\n\s*STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION/g) ?? []).length,
  4,
  'eveningChainEvidenceClosure.ts must bind PRIOR alongside VERSION in all 4 SQL queries',
)
assert.match(
  sources.recovery,
  /mr\.reference_contract_version=\? AND mr\.labeler_version IN \(\?, \?, \?\)/,
  'matureSelectionEvidenceRecovery.ts must expand current-contract labeler IN clause to 3 placeholders',
)
assert.match(
  sources.recovery,
  /STRATEGY_FORMAL_LABELER_VERSION,\s*\n\s*STRATEGY_FORMAL_LABELER_PRIOR_VERSION,\s*\n\s*STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION/,
  'matureSelectionEvidenceRecovery.ts must bind PRIOR alongside VERSION',
)

for (const [name, source] of Object.entries(sources)) {
  if (name === 'eligibility' || name === 'adminRoute') {
    assert.match(source, /buildStrategyFormalMatureCompatibilitySql/, `${name} must consume paired mature compatibility`)
  } else if (name === 'marginal' || name === 'maturity') {
    assert.match(source, /STRATEGY_FORMAL_LABELER_VERSIONS/, 'Atomic V7 must consume the complete formal labeler allowlist')
  } else {
    assert.match(source, /STRATEGY_FORMAL_LABELER_VERSION/, `${name} must accept the native formal labeler`)
  }
  if (!['publicRoute', 'marginal', 'maturity', 'eligibility', 'adminRoute'].includes(name)) {
    assert.match(source, /STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION/, `${name} must accept the reconstruction formal labeler`)
  }
  assert.doesNotMatch(source, /strategy-labeler-v1/, `${name} must reject the legacy native labeler`)
  assert.doesNotMatch(source, /strategy-decision-log-pit-reconstruction-v6/, `${name} must reject the legacy reconstruction labeler`)
}

const pipelineTrackingMatrixQueries = sources.publicRoute.match(
  /const rawMatrixRowsRead =[\s\S]*?loadFunnelStageStrategyRows\(opsDb/,
)?.[0]
assert.ok(pipelineTrackingMatrixQueries, 'public pipeline tracking route must load canonical matrix evidence')
assert.equal(
  pipelineTrackingMatrixQueries.match(/STRATEGY_FORMAL_LABELER_VERSIONS\.map\(\(\) => '\?'\)\.join\(','\)/g)?.length,
  3,
  'raw matrix, reference count, and matrix run SQL must all use the complete formal labeler allowlist',
)
assert.equal(
  pipelineTrackingMatrixQueries.match(/\.\.\.STRATEGY_FORMAL_LABELER_VERSIONS/g)?.length,
  3,
  'raw matrix, reference count, and matrix run binds must all use the complete formal labeler allowlist',
)
assert.doesNotMatch(
  pipelineTrackingMatrixQueries,
  /IN \(\?, \?\)/,
  'pipeline tracking must not regress to a direct two-labeler allowlist',
)
assert.doesNotMatch(pipelineTrackingMatrixQueries, /\bSTRATEGY_FORMAL_LABELER_VERSION\b/)
assert.doesNotMatch(pipelineTrackingMatrixQueries, /\bSTRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION\b/)

for (const [name, source, anchor] of [
  ['route eligibility', sources.eligibility, 'const canonicalRunIdsJson'],
  ['redundancy backfill', sources.adminRoute, "adminWriteRoutes.post('/api/admin/strategy/redundancy/backfill'"],
] as const) {
  const consumer = source.slice(source.indexOf(anchor))
  assert(
    consumer.includes("buildStrategyFormalMatureCompatibilitySql('mr')"),
    `${name} must derive the exact reference-contract × labeler compatibility pairs`,
  )
  assert(
    consumer.includes('...formalMatureCompatibility.binds'),
    `${name} must bind the paired mature compatibility values`,
  )
  assert(
    consumer.includes('${formalMatureCompatibility.sql}')
      || (consumer.includes('buildStrategyRedundancyBackfillDatesSql(formalMatureCompatibility)')
        && backfillDatesBuilder.includes('${formalMatureCompatibility.sql}')),
    `${name} SQL must consume paired mature compatibility`,
  )
  assert.doesNotMatch(
    consumer,
    /reference_contract_version=\?/,
    `${name} must not collapse mature evidence back to only the current reference contract`,
  )
}
// All four matrix counts come from the one matrix_counts pass.
assert.equal(
  sources.eligibility.match(/m\.reference_contract_version=mr\.reference_contract_version/g)?.length,
  1,
  'route eligibility must bind every matrix count to the same immutable reference contract as its run',
)
assert.equal(sources.eligibility.match(/(?:FROM|JOIN) strategy_label_matrix_v4\b/g)?.length, 1)
// The file also holds the PG-native counterpart (Card #954): each dialect keeps its own four counts.
const eligibilityDialects = sources.eligibility.split('Card #954')
assert.equal(eligibilityDialects.length, 2)
for (const dialect of eligibilityDialects) {
  assert.equal(dialect.match(/COALESCE\(MAX\(c\.\w+\), 0\)/g)?.length, 4)
}

const maturityConsumer = sources.maturity.slice(sources.maturity.indexOf('export async function buildPipelineDecisionMaturityPacket'))
assert(
  maturityConsumer.includes("STRATEGY_FORMAL_LABELER_VERSIONS.map(() => '?').join(',')"),
  'L1 maturity must derive SQL placeholders from the complete formal labeler allowlist',
)
assert.equal(
  maturityConsumer.split('formalLabelerPlaceholders').length - 1,
  6,
  'L1 primary reference, primary matrix, fallback matrix, and both history queries must use the same full allowlist',
)
assert.equal(
  maturityConsumer.split('...STRATEGY_FORMAL_LABELER_VERSIONS').length - 1,
  5,
  'L1 maturity binds must spread the complete allowlist for every canonical query',
)
assert(
  maturityConsumer.includes('STRATEGY_FORMAL_LABELER_VERSIONS.includes(String(matrixRow.labeler_version)'),
  'L1 readiness must accept every officially supported formal labeler',
)
assert(!maturityConsumer.includes('IN (?, ?)'), 'L1 maturity must not regress to a two-labeler SQL allowlist')

const atomicV7MatrixLoader = sources.marginal.match(
  /const formalLabelerPlaceholders[\s\S]*?const edges = evaluateStrategyMarginalEdgesV4\(cells\)/,
)?.[0]
assert.ok(atomicV7MatrixLoader, 'Atomic V7 must load canonical strategy matrix evidence')
assert.match(
  atomicV7MatrixLoader,
  /STRATEGY_FORMAL_LABELER_VERSIONS\.map\(\(\) => '\?'\)\.join\(','\)/,
  'Atomic V7 matrix SQL must derive placeholders from the complete formal labeler allowlist',
)
assert.match(
  atomicV7MatrixLoader,
  /mr\.labeler_version IN \(\$\{formalLabelerPlaceholders\}\)/,
  'Atomic V7 matrix SQL must use the dynamic full-allowlist placeholders',
)
assert.match(
  atomicV7MatrixLoader,
  /\.\.\.STRATEGY_FORMAL_LABELER_VERSIONS/,
  'Atomic V7 matrix binds must spread the complete formal labeler allowlist',
)
assert.doesNotMatch(
  atomicV7MatrixLoader,
  /IN \(\?, \?\)/,
  'Atomic V7 must not regress to a direct two-labeler allowlist',
)
assert.doesNotMatch(sources.marginal, /\bSTRATEGY_FORMAL_LABELER_VERSION\b/)
assert.doesNotMatch(sources.marginal, /\bSTRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION\b/)

assert.match(sources.marginal, /AND m\.labeler_version=\?[\s\S]*signalDate, producerRunId, asOfDate, readyLabelerVersion/)
assert.match(sources.eligibility, /m\.labeler_version=mr\.labeler_version/)
assert.match(sources.eligibility, /mr\.labeler_version=r\.strategy_labeler_version/)
assert.match(sources.recovery, /mc\.labeler_version=mr\.labeler_version/)
assert.match(sources.recovery, /mr\.labeler_version=r\.strategy_labeler_version/)
assert.match(sources.closure, /mr\.labeler_version=r\.strategy_labeler_version/)
assert.match(sources.closure, /m\.labeler_version=r\.labeler_version/)
assert.match(sources.recovery, /WITH target_heads\(signal_date, producer_run_id\) AS/)
assert.match(sources.recovery, /LEFT JOIN matrix_counts mc/)
assert.doesNotMatch(sources.recovery, /SUM\(CASE WHEN EXISTS \(/)
assert.match(sources.maturity, /mr\.labeler_version=r\.strategy_labeler_version/)
assert.match(sources.maturity, /m\.labeler_version=r\.labeler_version/)
assert.match(sources.maturity, /m\.labeler_version=run\.labeler_version/)
assert.match(sources.publicRoute, /mr\.labeler_version=strategy_label_matrix_v4\.labeler_version/)
assert.match(sources.publicRoute, /mr\.labeler_version=selection_reference_snapshots_v1\.strategy_labeler_version/)
assert.match(sources.adminRoute, /buildStrategyRedundancyBackfillDatesSql\(formalMatureCompatibility\)/)
assert.match(backfillDatesBuilder, /m\.labeler_version IS NOT mr\.labeler_version/)
assert.match(backfillDatesBuilder, /r\.strategy_labeler_version IS NOT mr\.labeler_version/)
