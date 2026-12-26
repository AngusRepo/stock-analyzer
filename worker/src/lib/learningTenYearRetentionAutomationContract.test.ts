import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

const manifest = JSON.parse(readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')) as {
  deleteJobIds: string[]
  jobs: Array<{ id: string; schedule: string; task: string; query?: string; description?: string }>
}
const source = readFileSync('src/lib/learningTenYearRetentionReadiness.ts', 'utf8')
const routes = readFileSync('src/routes/adminTriggerRoutes.ts', 'utf8')
const handlers = readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
const capacitySource = readFileSync('src/lib/storageCapacityTelemetry.ts', 'utf8')
const adminReadSource = readFileSync('src/routes/adminReadRoutes.ts', 'utf8')

const learning = manifest.jobs.find((job) => job.id === 'learning-retention-readiness')
assert(learning)
assert.equal(learning.schedule, '20 18 * * *')
assert.equal(learning.task, 'learning-retention-readiness')
assert.match(String(learning.description), /read-only/)

// Board #626 (2026-12-23): legacy-learning-deletion-readiness retired from manifest and Worker trigger routes.
assert.equal(manifest.jobs.find((job) => job.id === 'legacy-learning-deletion-readiness'), undefined)
assert.equal(manifest.deleteJobIds.includes('legacy-learning-deletion-readiness'), true)

const capacity = manifest.jobs.find((job) => job.id === 'storage-capacity-report')
assert(capacity)
assert.equal(capacity.schedule, '55 22 * * *')

assert.match(source, /LEARNING_HOT_RETENTION_DAYS = 120/)
assert.match(source, /LEARNING_COLD_RETENTION_DAYS = 3650/)
assert.match(source, /automatic_delete: false/)
assert.doesNotMatch(source, /\bDELETE\s+FROM\b/i)
assert.match(routes, /'learning-retention-readiness'/)
assert.doesNotMatch(routes, /'legacy-learning-deletion-readiness'/)
assert.match(handlers, /inspectLearningTenYearRetentionReadiness/)
assert.doesNotMatch(handlers, /'legacy-learning-deletion-readiness'/)
const learningHandlerStart = handlers.indexOf("'learning-retention-readiness': async")
assert(learningHandlerStart > 0)
const learningHandler = handlers.slice(
  learningHandlerStart,
  handlers.indexOf("'retention-archive-only': async", learningHandlerStart),
)
assert.match(learningHandler, /requestedRunDate\(\) \|\| twToday\(\)/)
assert.match(capacitySource, /meta\?\.size_after/)
assert.match(capacitySource, /utilizationPct >= 90/)
assert.match(capacitySource, /utilizationPct >= 75/)
assert.match(capacitySource, /utilizationPct >= 65/)
assert.match(handlers, /storage_capacity_daily/)
assert.match(handlers, /buildStorageCapacityGrowthEstimate/)
assert.match(capacitySource, /daily_growth_bytes/)
assert.match(capacitySource, /projected_days_to_warning_65pct/)
assert.match(capacitySource, /requiredObservations/)
assert.match(adminReadSource, /ROW_NUMBER\(\) OVER \(\s*PARTITION BY r\.policy_id/)
assert.match(adminReadSource, /WHERE executor_policy\.action='archive_scrub'/)
assert.match(adminReadSource, /r\.ordinal=1/)
assert.match(adminReadSource, /r\.completed_at >= datetime\('now', '-7 days'\)/)
assert.match(adminReadSource, /p\.action='archive_scrub'/)
assert.match(adminReadSource, /r\.run_id LIKE 'retention-hot-window-drain:%'/)
assert.doesNotMatch(adminReadSource, /MAX\(CASE WHEN r\.status='success' THEN 1 ELSE 0 END\) AS operational/)

assert.match(adminReadSource, /legacy-hot-data-retirement:%/)
assert.match(adminReadSource, /oof-hot-data-retirement:%/)
assert.match(handlers, /beginRetentionRun/)
assert.match(handlers, /legacy_hot_r2_v1/)
console.log('learning ten-year retention automation contract tests passed')
