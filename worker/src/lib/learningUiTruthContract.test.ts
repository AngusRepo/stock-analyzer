import assert from 'node:assert/strict'
import fs from 'node:fs'

const recommendations = fs.readFileSync('src/routes/other.ts', 'utf8')
const maturity = fs.readFileSync('src/lib/pipelineDecisionMaturity.ts', 'utf8')
const adminRead = fs.readFileSync('src/routes/adminReadRoutes.ts', 'utf8')
const evidenceProfilesRead = fs.readFileSync('src/lib/strategyEvidenceProfilesRead.ts', 'utf8')
const learning = fs.readFileSync('src/lib/strategyLearning.ts', 'utf8')

assert.match(recommendations, /d1SafeInChunks\(symbolsForHydration\)/)
assert.match(recommendations, /optional broker aggregate hydration unavailable/)
assert.doesNotMatch(recommendations, /symbolsForHydration\.length \/ 400/)

const sectorSql = maturity.slice(maturity.indexOf('WITH session_calendar AS ('), maturity.indexOf(']).bind(requestedDate)', maturity.indexOf('WITH session_calendar AS (')))
assert.match(sectorSql, /FROM canonical_market_daily/)
assert.match(sectorSql, /stock_id='0050'/)
assert.doesNotMatch(sectorSql, /FROM market_risk/)

assert.match(adminRead, /STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION/)
assert.match(adminRead, /readLatestAuthorityBridgeMetricRows\(shadowLearningDb,\s*STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION\)/)
assert.match(evidenceProfilesRead, /STRATEGY_EVIDENCE_METRIC_DEFINITION_VERSION/)
assert.match(
  evidenceProfilesRead,
  /WHERE s\.outcome_as_of_date=\(\s*SELECT MAX\(r\.outcome_as_of_date\)\s*FROM strategy_evidence_metric_snapshot_runs_v2 r\s*\)[\s\S]*?AND s\.definition_version=\?[\s\S]*?AND s\.source_mode='authority_bridge'[\s\S]*?AND s\.status='ready'[\s\S]*?json_extract\(m\.row_json,'\$\.definition_version'\)=\?/,
)
assert.match(
  evidenceProfilesRead,
  /function compareSnapshotRunOrder[\s\S]*?outcome_as_of_date[\s\S]*?created_at_norm[\s\S]*?snapshot_run_id/,
)
assert.match(
  evidenceProfilesRead,
  /AND s\.definition_version=\?[\s\S]*?AND s\.source_mode='authority_bridge'[\s\S]*?AND s\.status='ready'[\s\S]*?ORDER BY s\.outcome_as_of_date DESC, datetime\(s\.created_at\) DESC, s\.snapshot_run_id DESC/,
)
assert.match(evidenceProfilesRead, /\.bind\([^)]*definitionVersion\)\s*\.all<StrategyEvidenceMetricApiRow>/)
assert.match(adminRead, /ORDER BY as_of_date DESC, created_at DESC, run_id DESC/)
assert.doesNotMatch(adminRead, /ORDER BY date_count DESC, as_of_date DESC/)

assert.match(learning, /mm\.producer_run_id=\? AND mm\.evaluable=1 AND mm\.strategy_hit=1/)

console.log('learning UI truth contract tests passed')
