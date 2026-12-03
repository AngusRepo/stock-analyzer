import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

const source = readFileSync(new URL('./strategyLearning.ts', import.meta.url), 'utf8')

function csvArity(value: string): number {
  let count = 1
  let quoted = false
  for (let index = 0; index < value.length; index += 1) {
    const char = value[index]
    if (char === "'") {
      if (quoted && value[index + 1] === "'") index += 1
      else quoted = !quoted
    } else if (char === ',' && !quoted) {
      count += 1
    }
  }
  return count
}

function assertInsertArities(table: string, expectedPlaceholders: number[]): void {
  const matches = [...source.matchAll(new RegExp(
    // Do not cross a template-literal boundary: INSERT...SELECT is a
    // different statement and must not consume the next INSERT...VALUES.
    `INSERT INTO ${table}\\s*\\(([^\x60]*?)\\)\\s*VALUES\\s*\\(([^\x60]*?)\\)`,
    'g',
  ))]
  assert.equal(matches.length, expectedPlaceholders.length, `${table} INSERT count changed`)
  matches.forEach((match, index) => {
    assert.equal(csvArity(match[2]), csvArity(match[1]), `${table}[${index}] values must match columns`)
    assert.equal((match[2].match(/\?/g) ?? []).length, expectedPlaceholders[index], `${table}[${index}] bind arity changed`)
  })
}

assertInsertArities('strategy_decision_log', [20])
assertInsertArities('strategy_learning_daily_stats', [10])
// L-3a: the decision daily-stats upsert is INSERT ... SELECT so it can carry the released-floor guard
// in the same statement (materializeStrategyDecisionDailyStats); its 10 columns still take 10 binds.
{
  const guarded = [...source.matchAll(/INSERT INTO strategy_learning_daily_stats\s*\(([^\x60]*?)\)\s*SELECT ([?, ]+) WHERE 1=1\$\{hotGuard\}/g)]
  assert.equal(guarded.length, 1, 'strategy_learning_daily_stats guarded upsert count changed')
  assert.equal(csvArity(guarded[0][2]), csvArity(guarded[0][1]), 'guarded daily stats values must match columns')
  assert.equal((guarded[0][2].match(/\?/g) ?? []).length, 10, 'guarded daily stats bind arity changed')
}
assertInsertArities('strategy_learning_head', [15])
assertInsertArities('strategy_reward_ledger', [20])
assert.match(source, /m\.evaluable = 1/)
assert.match(source, /m\.reference_contract_version IN \(\$\{SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS/)
assert.match(source, /evaluation_contract_version = 'strategy-evaluation-v2'/)
assert.match(source, /selection_contract_version = 'selection-reference-snapshot-v3'/)
assert.match(source, /decision_contract_version = 'strategy-evaluation-v2'/)
assert.match(source, /projection_version = 'strategy-learning-head-v2'/)
assert.match(source, /const canUseLatestHead = projectionHead\?\.latest_date != null/)
assert.match(source, /SUM\(CASE WHEN decision_contract_version = 'strategy-evaluation-v2' THEN decisions ELSE 0 END\) AS lifetime_decisions/)
assert.match(source, /COUNT\(DISTINCT CASE WHEN decision_contract_version = 'strategy-evaluation-v2' AND decisions > 0 THEN date END\) AS decision_dates/)
assert.doesNotMatch(source, /SUM\(decisions\) AS lifetime_decisions/)
assert.match(source, /decision_contract_version = 'strategy-evaluation-v2'\s+OR reward_contract_version = 'selection-reference-snapshot-v3'/)
assert.match(source, /SET evaluable=\?, evaluability_status=\?, unavailable_reason=\?,\s*evaluation_contract_version='strategy-evaluation-v2'/)
assert.match(source, /COALESCE\(r\.evaluation_contract_version, ''\) <> 'strategy-evaluation-v2'/)
assert.match(source, /existingMatrix\.reference_contract_version\) === sourceReferenceContractVersion/)
assert.match(source, /SET status='success'[\s\S]*evaluation_contract_version='strategy-evaluation-v2'/)
assert.match(source, /r\.status <> 'success'[\s\S]*WHEN NOT \(\s+mr\.labeler_version IN \([\s\S]*STRATEGY_FORMAL_LABELER_VERSION[\s\S]*STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION[\s\S]*WHEN julianday\(mr\.updated_at\) <= julianday\(r\.updated_at\) THEN 0[\s\S]*ELSE 1\s+END=1/)
assert.match(source, /m\.labeler_version=mr\.labeler_version/)
assert.match(source, /m\.strategy_registry_checksum=mr\.strategy_registry_checksum/)
assert.match(source, /m\.reference_contract_version=mr\.reference_contract_version/)
assert.match(source, /sr\.strategy_labeler_version=mr\.labeler_version/)
assert.match(source, /sr\.strategy_registry_checksum=mr\.strategy_registry_checksum/)
assert.match(source, /sourceMatrixLabeler !== referenceLabeler/)
assert.doesNotMatch(source, /candidateStrategyEvidenceMode/)
assert.match(source, /mr\.reference_contract_version IN \([\s\S]*SELECTION_REFERENCE_LEGACY_MATURE_CONTRACT_VERSION/)
assert.match(source, /mr\.persisted_cell_count=mr\.expected_cell_count/)
assert.match(source, /m\.producer_run_id=\?/)
assert.doesNotMatch(source, /JOIN canonical_run_heads h[\s\S]{0,240}m\.signal_date=d\.date/)
assert.match(source, /l\.outcome_known_date IS NOT NULL/)
assert.match(source, /l\.outcome_known_date <= \?/)
assert.match(source, /if \(!frozenProjectionComplete\)/)
// strategy_label_matrix_v4 is keyed by signal_date first; a producer_run_id-only
// filter scans the whole matrix (1.5M rows on 2026-11-12) and overloads learning-db.
assert.doesNotMatch(source, /FROM strategy_label_matrix_v4(?:\s+\w+)?\s+WHERE\s+(?:\w+\.)?producer_run_id\s*=\s*\?/)
// Other matrix readers (finalizer closure, route eligibility, dashboard maturity,
// pipeline tracking) must not filter by producer_run_id alone either.
for (const path of [
  './strategyLearning.ts',
  './eveningChainEvidenceClosure.ts',
  './strategyRouteBackfillEligibility.ts',
  './pipelineDecisionMaturity.ts',
  '../routes/other.ts',
]) {
  assert.doesNotMatch(
    readFileSync(new URL(path, import.meta.url), 'utf8'),
    /FROM strategy_label_matrix_v4(?:\s+\w+)?\s+WHERE\s+(?:\w+\.)?producer_run_id\s*=/,
    path,
  )
}
