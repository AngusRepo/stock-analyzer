import assert from 'node:assert/strict'
import fs from 'node:fs'

const manifest = JSON.parse(fs.readFileSync('../infra/gcp-runtime-scaling.json', 'utf8'))
const identities = JSON.parse(fs.readFileSync('../infra/gcp-runtime-identities.json', 'utf8'))
const syncScript = fs.readFileSync('../scripts/sync_gcp_runtime_scalers.ps1', 'utf8')

assert(!manifest.schedules.some((row: any) => row.name === 'ml-controller-min-1-evening'))
assert(manifest.delete_schedule_ids.includes('ml-controller-min-1-evening'))
assert.equal(manifest.evening_window_policy.enabled, false)
assert(!Object.hasOwn(identities.scheduler_oauth_callers, 'ml-controller-min-1-evening'))

const retiredWeekendIds = [
  'ml-controller-min-1-monthly-sat',
  'ml-controller-min-0-monthly-sat',
  'ml-controller-min-1-sunday-research',
  'ml-controller-min-0-sunday-research',
]
for (const scheduleId of retiredWeekendIds) {
  assert(!manifest.schedules.some((row: any) => row.name === scheduleId))
  assert(manifest.delete_schedule_ids.includes(scheduleId))
  assert(!Object.hasOwn(identities.scheduler_oauth_callers, scheduleId))
}
assert(!Object.hasOwn(manifest.scaler_jobs, 'ml-controller-monthly-min-1'))
assert(!Object.hasOwn(manifest.scaler_jobs, 'ml-controller-monthly-min-0'))
assert(!Object.hasOwn(identities.jobs, 'ml-controller-monthly-min-1'))
assert(!Object.hasOwn(identities.jobs, 'ml-controller-monthly-min-0'))
assert.equal(manifest.weekend_window_policy.enabled, false)
assert.deepEqual([...manifest.weekend_window_policy.retired_schedule_ids].sort(), [...retiredWeekendIds].sort())

const tradingMin1 = manifest.schedules.find((row: any) => row.name === 'ml-controller-min-1-trading-open')
const tradingMin0 = manifest.schedules.find((row: any) => row.name === 'ml-controller-min-0-trading-midday')
assert.equal(tradingMin1?.cron, '40 8 * * 1-5')
assert.equal(tradingMin0?.cron, '40 13 * * 1-5')
assert.equal(manifest.trading_warm_window_policy.correctness_owner, 'durable_queue_and_terminal_receipt')
assert.equal(manifest.trading_warm_window_policy.rollback.restore_cron, '0 14 * * 1-5')
assert.equal(manifest.trading_warm_window_policy.late_window_request_days, 1)

assert(syncScript.includes('"run", "jobs", "add-iam-policy-binding"'))
assert(syncScript.includes('"--role=roles/run.invoker"'))
assert(syncScript.includes('get-iam-policy $jobName'))
assert(syncScript.includes('$deleteScheduleIds.Contains($scheduleName)'))
assert(syncScript.includes('preserve unmanaged runtime scaler schedule'))
assert(syncScript.includes('SCALER_SCRIPT_B64=<redacted>'))
assert(syncScript.includes('& gcloud @Arguments 2>&1'))
assert.match(syncScript, /\$image = "gcr\.io\/google\.com\/cloudsdktool\/cloud-sdk@sha256:[0-9a-f]{64}"/)
// cloud-sdk:slim 592.0.0 dropped the system python3; scaler scripts run gcloud's own interpreter.
assert(!/(^|[\s;|&("'])python3?\s/m.test(syncScript.split('function New-ScalerScript')[1]))
assert(syncScript.includes(`gcloud_python="$(gcloud info --format='value(basic.python_location)')"`))

console.log('runtime scaler manifest contract tests passed')
