import * as fs from 'node:fs'
import schedulerManifest from '../../../infra/gcp-scheduler-jobs.json'
import {
  schedulerGovernanceSummary,
  schedulerJobAccounting,
  schedulerManifestJobs,
} from './schedulerManifestGovernance'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const manifest = schedulerManifest as typeof schedulerManifest & {
  governance: {
    schemaVersion: string
    defaults: {
      desiredState: string
      attemptDeadline: string
      retryConfig: Record<string, string | number>
    }
    parityFields: string[]
  }
}
const summary = schedulerGovernanceSummary(23)
const manifestTasks = [...new Set(manifest.jobs.map((job) => job.task))]

assert(manifest.governance.schemaVersion === 'stockvision-scheduler-governance-v1', 'manifest must declare scheduler governance v1')
assert(manifest.governance.defaults.desiredState === 'ENABLED', 'enabled must be an explicit manifest default')
assert(manifest.governance.defaults.attemptDeadline === '300s', 'attempt deadline must be manifest-owned')
for (const [field, expected] of Object.entries({
  retryCount: 0,
  maxRetryDuration: '0s',
  minBackoffDuration: '5s',
  maxBackoffDuration: '3600s',
  maxDoublings: 5,
})) {
  assert(manifest.governance.defaults.retryConfig[field] === expected, `retry default mismatch: ${field}`)
}
// Cloud Scheduler rejects a description over 500 characters, which blocks the whole manifest sync.
for (const job of manifest.jobs) {
  assert(((job as { description?: string }).description ?? '').length <= 500, `description over 500 characters: ${job.id}`)
}
for (const field of ['state', 'schedule', 'timeZone', 'description', 'attemptDeadline', 'retryConfig', 'httpTarget']) {
  assert(manifest.governance.parityFields.includes(field), `manifest parity field missing: ${field}`)
}

const nativeJobs = manifest.jobs.filter(job => job.task === 'paired-native-execution')
assert(nativeJobs.length === 0, 'retired native collectors must not be scheduled')
// R33 Phase 1 (2026-10-22): the strategy NAV shadow collectors had no registered pair since 2026-09-30
// and failed every minute; both physical roots are retired. The Worker task handler stays until the
// R33 deletion slice removes the native comparison engine.
const strategyNavJobs = manifest.jobs.filter(job => job.task === 'strategy-nav-execution')
assert(strategyNavJobs.length === 0, 'retired strategy NAV collectors must not be scheduled')
assert(['paired-native-execution-day', 'paired-native-execution-morning', 'morning-briefing',
  'strategy-nav-execution-morning', 'strategy-nav-execution-day']
  .every(id => manifest.deleteJobIds.includes(id)), 'retired jobs must be explicit deletion targets')
const recoveryJobs = manifest.jobs.filter(job => job.task === 'premarket-evidence-watchdog')
assert(recoveryJobs.length === 1 && recoveryJobs[0].timeZone === 'Asia/Taipei', 'one Taipei-time recovery scheduler replaces the briefing schedule')
// 58 roots: 56 prior + daily-snapshot-settle (B#2) + postclose-research-dispatch (B#1) + the Taipei recovery job
// - the two retired strategy NAV collectors (R33 Phase 1) + kv-config-drift (E-7 nightly, 2026-11-19).
// 55 roots: D9 legacy-DB retirement step 4 deletes the three migration-era control-plane writers
// (data-domain-shadow-backfill-next, data-domain-shadow-backfill-paper, legacy-hot-data-retirement);
// their task handlers stay for manual triggers.
// 59 roots on 641c8785: + finlab-fundamental-quarterly (Board #559 quarterly financial statements release, TW 19:10/20:10;
// note #424 adds 2 jobs (58->60), so merged #424+#494 counts are: physicalRoots=61, jobs-recovery=60, manifestTasks ex watchdog=53,
// unique/accounted=54/54, reviewedDependencies=37, unmapped=17, paused=9, internal=23, ExpectedSchedulerCount=61).
// 57 roots: + finlab-revenue-monthly (HL1-1#B2 monthly revenue release, trading days TW 18:40/20:40).
// 56 roots: + paper-or-range-audit (ENTRY-BARS-1203 daily OR15 latch audit, 2026-12-03).
// 60 roots: + retention-hot-window-drain-decision-log and its temporary -backlog job (L-3a, created paused).
// 61 roots (train-20261209): #424's two L-3a jobs + #494's finlab-fundamental-quarterly.
// 57 roots: + corporate-history-weekly (Saturday research corporate-history export, 2026-11-28).
// 56 roots: + finlab-taxonomy-refresh (M6 weekly industry owner refresh, created paused until Q01).
// 2026-12-15 (board#626): finlab-taxonomy-refresh (board#530) and the MK-6a broker-rank/theme drains (board#631, 12/13)
// were enabled in production with Wei go; the manifest now records them as ENABLED (default).
// 55 roots: weekly-s12-smcvwap-calibration retired with S12 on 2026-12-02 (now a deletion target).
// 55 roots: + retention-hot-window-drain-predictions (L-2 confirmed predictions drain, created paused until its pilot).
// 54 roots: legacy-strategy-evidence-migration was deleted on 2026-11-07 once its cursor completed;
// the manifest now lists it as a deletion target so a sync cannot recreate it.
// 67 roots (2026-12-17, board#742): retired 4 obsolete PAUSED schedulers (retention-hot-window-drain-decision-log-backlog,
// active8-oof-weekly, adaptive-meta-policy-replay, linucb-multiplier-replay) -> deleteJobIds;
// physicalRoots 71->67, uniqueLogicalTasks 54->51, reviewed 37->36, unmapped 17->15, pausedPhysicalRoots 17->13.
const d9Step4RetiredRoots = ['data-domain-shadow-backfill-next', 'data-domain-shadow-backfill-paper', 'legacy-hot-data-retirement']
assert(d9Step4RetiredRoots.every(id => manifest.deleteJobIds.includes(id)), 'D9 step 4 retired roots must be explicit deletion targets')
assert(!manifest.jobs.some(job => d9Step4RetiredRoots.includes(job.id)), 'D9 step 4 retired roots must not be scheduled')
assert(!manifest.jobs.some(job => ['data-domain-shadow-backfill-next', 'data-domain-shadow-backfill', 'legacy-hot-data-retirement'].includes(job.task)),
  'no scheduler root may still drive a D9 step 4 retired task')
const board742RetiredRoots = [
  'retention-hot-window-drain-decision-log-backlog',
  'active8-oof-weekly',
  'adaptive-meta-policy-replay',
  'linucb-multiplier-replay',
]
assert(board742RetiredRoots.every(id => manifest.deleteJobIds.includes(id)), 'board#742 retired roots must be explicit deletion targets')
assert(!manifest.jobs.some(job => board742RetiredRoots.includes(job.id)), 'board#742 retired roots must not be scheduled')
// 68 roots (2026-12-18, board#617): + mops-openapi-archive (daily TW 00:40 write-once GCS archive of MOPS OpenAPI + trading-day mopsfin dividend CSVs).
// 71 roots (2026-12-20, board#788 S1-4): + pg-mirror-catchup (every 15m), pg-mirror-parity-daily (TW 05:00), pg-mirror-parity-weekly (Sat TW 08:30).
// 74 roots (2026-12-25, board#32 / PR #454): + tw-news-ingest-evening, tw-news-ingest-premarket, tw-news-official-daily (three logical tasks: tw-news-ingest, tw-news-ingest-premarket, tw-news-official-daily).
// 73 roots (2026-12-26 train, board#626): retired legacy-learning-deletion-readiness -> deleteJobIds (Worker registrations & dead inspector removed);
// active8-oof-monthly pins query oof_producer=colab while staying PAUSED.
// 74 roots (2026-12-21, board#733): + regime-shadow-v4-daily (paused TW 23:20 Mon-Fri post-evening-chain HMM v4 shadow dual-run, GCS-only).
// 75 roots (2026-12-23, board#909): + gcs-prep-retention-monthly (monthly second Sunday TW 04:30 PAUSED oof_forward_prep_v2 shard retention).
assert(manifest.deleteJobIds.includes('legacy-learning-deletion-readiness'), 'board#626 retired legacy-learning-deletion-readiness must be an explicit deletion target')
assert(!manifest.jobs.some(job => job.id === 'legacy-learning-deletion-readiness' || job.task === 'legacy-learning-deletion-readiness'),
  'board#626 retired legacy-learning-deletion-readiness must not be scheduled')
assert(schedulerManifestJobs().length - recoveryJobs.length === 74, 'physical roots exclude retired strategy NAV collectors and other retired jobs')
assert(manifestTasks.filter(task => task !== 'premarket-evidence-watchdog').length === 57, 'logical inventory excludes retired strategy NAV and other retired jobs')
assert(summary.physicalRoots === 75, 'summary physical root count mismatch')
assert(summary.uniqueLogicalTasks === 58 && summary.accountedLogicalTasks === 58, 'logical task accounting must be 58/58')
assert(summary.reviewedDependencies === 43, 'reviewed dependencies include the post-close dispatcher, kv-config-drift, paper-or-range-audit, the three tw-news tasks, finlab-taxonomy-refresh, corporate-history-weekly, gcs-prep-retention-monthly, mops-openapi-archive, pg-mirror-catchup, pg-mirror-parity, regime-shadow-v4-daily, finlab-revenue-monthly and finlab-fundamental-quarterly and exclude retired jobs')
assert(summary.unmappedDependencies === 15 && summary.unmappedTasks.length === 15, 'unreviewed non-daily dependency debt must remain fail-visible (S12 calibration retired 2026-12-02; meta/linucb replay retired 2026-12-17)')
assert(summary.pausedPhysicalRoots === 16, '17 prior paused roots minus 4 retired with Wei go on 2026-12-17 (board#742: decision-log-backlog, active8-oof-weekly, adaptive-meta-policy-replay, linucb-multiplier-replay), minus the decision-log (board#496) and predictions (board#23) drains enabled 2026-12-20/21, plus the 3 pg-mirror jobs that stay paused until Cloud SQL dual-write is enabled (board#791), plus regime-shadow-v4-daily (board#733, created paused until Wei go), plus gcs-prep-retention-monthly (board#909, created paused pending Wei go)')
assert(summary.internalLogicalSteps === 23, 'internal logical step accounting must preserve caller total')

// Board #626 (2026-12-23): active8-oof-monthly must pin oof_producer=colab and stay PAUSED.
const active8MonthlyJob = manifest.jobs.find((job: any) => job.id === 'active8-oof-monthly') as {
  id: string; task: string; query?: string; desiredState?: string
} | undefined
assert(active8MonthlyJob, 'active8-oof-monthly must exist in scheduler manifest')
const active8MonthlyQuery = new URLSearchParams(String(active8MonthlyJob?.query ?? ''))
assert(active8MonthlyQuery.get('oof_producer') === 'colab', 'active8-oof-monthly query must pin oof_producer=colab (board#626)')
assert(active8MonthlyJob?.desiredState === 'PAUSED', 'active8-oof-monthly desiredState must remain PAUSED (board#626)')

const paused = manifest.jobs.filter((job) => 'desiredState' in job && job.desiredState === 'PAUSED')
assert(
  JSON.stringify(paused.map((job) => job.id).sort()) === JSON.stringify([
    'active8-oof-monthly',
    'audit-json-retention-core',
    'audit-json-retention-paper-pending',
    'gcs-prep-retention-monthly',
    'monthly-optuna',
    'pg-mirror-catchup',
    'pg-mirror-parity-daily',
    'pg-mirror-parity-weekly',
    'regime-shadow-v4-daily',
    'retention-hot-window-drain-learning-hot',
    'retention-hot-window-drain-market-short',
    'retention-hot-window-drain-ops-funnel',
    'retention-hot-window-drain-paper',
    'retention-hot-window-drain-pit-shadow',
    'retention-hot-window-drain-price-horizon-v2',
    'weekly-optuna',
  ]),
  'production PAUSED truth must be represented in manifest',
)
for (const job of manifest.jobs) {
  const accounting = schedulerJobAccounting(job.id)
  assert(accounting.physicalRoot, `${job.id} must be classified as a physical Scheduler root`)
  assert(accounting.schedulerJobId === job.id, `${job.id} physical identity mismatch`)
  assert(accounting.task === job.task, `${job.id} logical task identity mismatch`)
  assert(accounting.ticketRequired, `${job.id} must require an execution ticket before DAG consolidation`)
}
for (const task of ['data-domain-shadow-backfill-next', 'data-domain-shadow-backfill', 'legacy-hot-data-retirement', 'legacy-strategy-evidence-migration', 'active8-oof-weekly']) {
  const accounting = schedulerJobAccounting(task)
  assert(!accounting.physicalRoot && accounting.schedulerJobId === null, `${task} is a retired root and must not account as physical`)
  assert(accounting.accountingClass === 'internal_chain' && accounting.dependencyReviewed, `${task} must stay a reviewed manual-only owner`)
}
assert(schedulerJobAccounting('post-pipeline-chain', 13).accountingClass === 'internal_chain', 'deployed chain child must be an internal logical ticket')
assert(schedulerJobAccounting('intraday-check').accountingClass === 'unmapped_dependency', 'unreviewed task must fail visible as unmapped')
for (const task of [
  'us-leading', 'news-analyst', 'morning-setup', 'daily-snapshot',
  'daily-execution-paper-lineage', 'external-evidence', 'twse-holiday-sync', 'artifact-reconcile',
  'retention-archive-only', 'retention-hot-window-drain', 'data-domain-shadow-backfill-next',
  'legacy-strategy-evidence-migration', 'legacy-hot-data-retirement', 'r2-retention-sweep',
  'orphan-reachability-gc', 'storage-health-check', 'learning-retention-readiness',
  'storage-capacity-report', 'optuna-queue',
]) {
  assert(schedulerJobAccounting(task).accountingClass !== 'unmapped_dependency', `${task} must have a reviewed Daily Operations dependency contract`)
}

const rotation = fs.readFileSync('../scripts/auth_rotation_scheduler_rest.ps1', 'utf8')
for (const required of [
  'rotation_scheduler_state_mismatch',
  'rotation_scheduler_retry_config_mismatch',
  'ConvertTo-SchedulerNormalizedRetryConfig',
  'ConvertTo-SchedulerApiBody',
  'Invoke-SchedulerDesiredState',
  'scheduler_rollback_state',
]) {
  assert(rotation.includes(required), `scheduler REST governance missing: ${required}`)
}
assert(rotation.includes("@('retryCount', 'maxRetryDuration', 'minBackoffDuration', 'maxBackoffDuration', 'maxDoublings')"), 'parity must compare all semantic retry fields')

const dryRunSync = fs.readFileSync('../scripts/sync_gcp_scheduler.ps1', 'utf8')
assert(dryRunSync.includes('$governanceDefaults.attemptDeadline'), 'dry-run sync must use manifest attempt deadline')
assert(dryRunSync.includes('$retryDefaults.retryCount'), 'dry-run sync must use manifest retry defaults')
for (const field of ['retryCount', 'minBackoffDuration', 'maxBackoffDuration', 'maxRetryDuration', 'maxDoublings']) {
  assert(dryRunSync.includes(`$jobRetry.${field}`), `dry-run sync must read per-job retryConfig.${field}`)
}
assert(!/\$job\.(maxRetryAttempts|minBackoff|maxBackoff|maxRetryDuration|maxDoublings)\b/.test(dryRunSync), 'dry-run sync must not read retry fields the manifest does not have')
assert(dryRunSync.includes('state=$desiredState'), 'dry-run output must expose desired state')

// PR-A (#754): debate-memory-retention retired into deleteJobIds; twse-holiday-sync owns daily TW 03:00 holiday sync.
assert(Array.isArray(manifest.deleteJobIds) && manifest.deleteJobIds.includes('debate-memory-retention'), 'deleteJobIds must include retired debate-memory-retention')
assert(!manifest.jobs.some((job: any) => job.id === 'debate-memory-retention'), 'manifest jobs must not contain retired debate-memory-retention')
const holidaySyncJob = manifest.jobs.find((job: any) => job.id === 'twse-holiday-sync')
assert(holidaySyncJob && holidaySyncJob.schedule === '0 19 * * *' && holidaySyncJob.task === 'twse-holiday-sync', 'manifest jobs must include independent twse-holiday-sync at 0 19 * * *')
const rotateScript = fs.readFileSync('../scripts/rotate_stockvision_auth_token.ps1', 'utf8')
const expectedCountMatch = /\[int\]\$ExpectedSchedulerCount\s*=\s*(\d+)/.exec(rotateScript)
assert(expectedCountMatch && Number(expectedCountMatch[1]) === manifest.jobs.length, `ExpectedSchedulerCount (${expectedCountMatch?.[1]}) must match manifest.jobs.length (${manifest.jobs.length})`)

console.log('schedulerManifestGovernanceContract.test.ts: all assertions passed')
