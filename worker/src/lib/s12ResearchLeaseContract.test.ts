import { readFileSync } from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const lease = readFileSync(new URL('./s12ResearchLease.ts', import.meta.url), 'utf8')
const researchStructure = readFileSync(new URL('./s12ResearchStructureSnapshots.ts', import.meta.url), 'utf8')
const durableScheduler = readFileSync(new URL('./durableSchedulerTask.ts', import.meta.url), 'utf8')
const manualTasks = readFileSync(new URL('./adminTriggerWorkerDomainTasks.ts', import.meta.url), 'utf8')
const adminRoutes = readFileSync(new URL('../routes/adminTriggerRoutes.ts', import.meta.url), 'utf8')
const wrangler = readFileSync(new URL('../../wrangler.toml', import.meta.url), 'utf8')

assert(lease.includes("'s12:research-market-data'"), 'structure reconstruction and replay Kbar traffic must share one D1 lease')
assert(lease.includes('scheduler_locks.expires_at <= excluded.created_at'), 'abandoned research leases must expire')
assert(lease.includes('AND run_id = ?'), 'only the owning run may renew or release the research lease')
assert(lease.includes('assertS12ResearchLeaseRenewed'), 'long S12 writers need an exact-CAS lease heartbeat')
assert(lease.includes('expires_at > ?'), 'an expired or replaced owner must fail closed instead of resurrecting its lease')
assert(lease.includes('S12_RESEARCH_LEASE_DEFAULT_SECONDS = 1800'), 'research lease must cover the legal 20x60s workload plus margin')
// S12 calibration, research recovery and replay were retired on 2026-12-02: nothing else takes the lease.
assert(!/import[^\n]*s12/i.test(durableScheduler) && !durableScheduler.includes('S12ResearchLease'), 'durable scheduler no longer runs the retired S12 calibration')
assert(!manualTasks.includes("'s12-smcvwap-calibration'") && !manualTasks.includes("'s12-research-recovery'") && !manualTasks.includes("'s12-replay-backfill'"), 'retired S12 manual tasks are gone')
assert(adminRoutes.includes("'s12-smcvwap-calibration': 's12_weekly_calibration_retired_2026_12_02'"), 'a leftover S12 calibration trigger gets an explicit retired receipt')
assert(researchStructure.includes("acquireS12ResearchLease(opsDb"), 'research structure lease must use Ops D1')
assert(researchStructure.includes('await assertLeaseOwned()'), 'research structure must heartbeat before external work and persistence')
assert(researchStructure.includes('isS12ResearchLeaseLost(error)'), 'research structure must not swallow lost-lease errors')
assert(researchStructure.includes("listApprovedS12TwCalibrationArtifacts(learningDb"), 'research structure calibration must use Learning D1')
assert(wrangler.includes('cpu_ms = 300_000'), 'queue consumers keep the 300 second CPU budget')
