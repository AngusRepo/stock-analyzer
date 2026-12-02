import assert from 'node:assert/strict'
import fs from 'node:fs'

const route = fs.readFileSync('src/routes/adminTriggerRoutes.ts', 'utf8')
const types = fs.readFileSync('src/types.ts', 'utf8')
const orchestrator = fs.readFileSync('src/lib/updateOrchestrator.ts', 'utf8')
const processor = fs.readFileSync('src/lib/durableSchedulerTask.ts', 'utf8')
const gcpCron = fs.readFileSync('src/lib/cronGcpDomainTasks.ts', 'utf8')
const wrangler = fs.readFileSync('wrangler.toml', 'utf8')
const cfTypes = fs.readFileSync('src/cf-types.d.ts', 'utf8')

assert(types.includes("| 'scheduled_admin_task'"))
assert(types.includes("scheduledTask?: 'external-evidence' | 'weekly-cleanup'"))
assert(route.includes("type: 'scheduled_admin_task'"))
assert(route.includes("mode: 'durable_queue'"))
assert(route.includes('durable queue enqueue failed'))
assert(route.indexOf('UPDATE_QUEUE.send') < route.indexOf("mode: 'durable_queue'"))
assert(orchestrator.includes("msg.type === 'scheduled_admin_task'"))
assert(orchestrator.includes('processDurableSchedulerTask'))
assert(processor.includes("task === 'external-evidence'"))
assert(processor.includes("taskName: 'weekly-cleanup'"))
assert(!/import[^\n]*s12/i.test(processor), 'the retired S12 calibration no longer runs on the durable queue')
assert(processor.includes('s12_weekly_calibration_retired_2026_12_02'), 'a leftover S12 calibration delivery is ACKed as skipped, not retried into the DLQ')
assert(
  processor.includes("runWithMaintenanceLease(databaseForDataDomain(env, 'ops')"),
  'weekly cleanup lease must use the formal Ops D1 owner',
)
assert(processor.includes('durable_duplicate_ack'), 'active duplicate deliveries must ACK without terminal error')
assert(!processor.includes('throw new Error(leased.reason)'), 'active duplicate deliveries must not retry into DLQ')
assert(cfTypes.includes('contentType?: string; delaySeconds?: number'), 'Queue send must formally type delayed delivery without any casts')
assert(processor.includes('ON CONFLICT(lock_key) DO UPDATE SET'), 'recovery fence must support expiry-aware reclaim')
assert(processor.includes('scheduler_locks.expires_at <= CURRENT_TIMESTAMP'), 'only an expired recovery fence may be reclaimed')
assert(processor.includes('durable_recovery_exhausted'), 'bounded recovery exhaustion must become an error/alert, not forever-running')
assert(processor.includes('releaseDurableTaskRecoveryFence'), 'successors must exact-CAS release recovery fences')
assert(processor.includes('putTerminalReceipt'))
assert(processor.includes('runWeeklyCleanupClosure'))
assert(processor.includes('requireWeeklyRegistryReadbackSuccess(registryReadback)'), 'weekly cleanup must fail closed on lifecycle non-success')
assert(processor.includes("summary.startsWith('model_registry readback=ok')"), 'model registry success must require the canonical D1 readback receipt')
assert(processor.includes('putManualRunLog'))
assert(processor.includes('throw error'))
assert(!gcpCron.includes('s12-smcvwap-calibration'), 'the dead S12 calibration cron branch is removed')
assert(/queue = "stockvision-update-queue"[\s\S]+max_retries = 8[\s\S]+dead_letter_queue = "stockvision-update-queue-dlq"/.test(wrangler))

console.log('durable scheduler task contract tests passed')
