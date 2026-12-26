import assert from 'node:assert/strict'
import fs from 'node:fs'
import { SCHEDULER_TICKET_CONTRACT_ROOTS } from './schedulerExecutionTickets'

const route = fs.readFileSync('src/routes/adminTriggerRoutes.ts', 'utf8')
const consumer = fs.readFileSync('src/lib/durableSchedulerTask.ts', 'utf8')
const status = fs.readFileSync('src/lib/schedulerStatus.ts', 'utf8')
const types = fs.readFileSync('src/types.ts', 'utf8')
const registry = fs.readFileSync('src/lib/dataDomainRegistry.ts', 'utf8')
const schema = fs.readFileSync('domain-schemas/ops.sql', 'utf8')
const migration = fs.readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql', 'utf8')
const cleanup = fs.readFileSync('src/lib/localMaintenance.ts', 'utf8')
const deploy = fs.readFileSync('../scripts/deploy_worker_with_provenance.mjs', 'utf8')
const manifest = JSON.parse(fs.readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')) as {
  jobs: Array<{ id: string; task: string; attemptDeadline?: string; retryConfig?: { retryCount?: number; maxRetryDuration?: string } }>
}

assert.equal(SCHEDULER_TICKET_CONTRACT_ROOTS, manifest.jobs.length)
assert.equal(new Set(manifest.jobs.map(job => job.id)).size, manifest.jobs.length)
assert(manifest.jobs.some(job => job.id === 'active8-oof-daily' && job.task === 'active8-oof-daily'))
const retryEnabled = manifest.jobs.filter((job) => Number(job.retryConfig?.retryCount ?? 0) > 0)
assert.deepEqual(
  retryEnabled.map((job) => job.id).sort(),
  [
    'evening-chain',
    'external-evidence',
    'market-close-refresh',
    'mops-openapi-archive',
    'postclose-research-dispatch',
    'regime-shadow-v4-daily',
    'retention-archive-only',
    'tw-news-ingest-evening',
    'tw-news-ingest-premarket',
    'tw-news-official-daily',
    'weekly-cleanup',
  ],
)
// TW news: two retries (60 s, 120 s backoff) keep the premarket run's last attempt before 06:45 news-analyst.
const longAttempt = [
  'retention-archive-only',
  'market-close-refresh',
  'evening-chain',
  'postclose-research-dispatch',
  'tw-news-ingest-evening',
  'tw-news-ingest-premarket',
  'tw-news-official-daily',
]
for (const job of retryEnabled) {
  const expectedDeadline = job.id === 'mops-openapi-archive'
    ? '120s'
    : job.id === 'regime-shadow-v4-daily'
      ? '180s'
      : longAttempt.includes(job.id)
        ? '300s'
        : '60s'
  assert.equal(job.attemptDeadline, expectedDeadline)
  assert.equal(job.retryConfig?.retryCount, 2)
  assert.equal(job.retryConfig?.maxRetryDuration, '900s')
}
// A 5xx/timeout evening-chain or postclose-research-dispatch root is redelivered like market-close-refresh; ticket admission dedupes it.
const retryOf = (id: string) => manifest.jobs.find((job) => job.id === id)?.retryConfig
assert.deepEqual(retryOf('evening-chain'), retryOf('market-close-refresh'))
assert.deepEqual(retryOf('postclose-research-dispatch'), retryOf('market-close-refresh'))
assert.match(migration, /CREATE TABLE IF NOT EXISTS scheduler_execution_tickets_v1/)
assert.match(migration, /dedupe_key TEXT NOT NULL UNIQUE/)
assert.match(migration, /ticket_kind IN \('physical_root','logical_child','manual'\)/)
assert.match(migration, /attempt_count >= 1 AND attempt_count <= 3/)
assert.match(migration, /expires_at TEXT NOT NULL DEFAULT \(datetime\('now', '\+400 days'\)\)/)
assert.match(schema, /CREATE TABLE IF NOT EXISTS scheduler_execution_tickets_v1/)
assert.match(registry, /'scheduler_execution_tickets_v1'/)

const admissionIndex = route.indexOf('admitSchedulerExecutionTicket(ticketDb')
const policyIndex = route.indexOf('shouldRunScheduledTask({ task')
const executionIndex = route.indexOf('const result = await fn()')
assert(admissionIndex > 0 && admissionIndex < policyIndex && policyIndex < executionIndex)
assert.match(fs.readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8'),
  /taskName === 'retention-archive-only' && isMaintenanceLeaseBusy\(result\)[\s\S]*retentionArchiveDayStarved\([\s\S]*throw new Error\(`retention_archive_only_no_success_for_business_date:\$\{result.reason\}`\)/)
assert.match(route, /schedulerDeliveryIdentity\(c\.req\.raw\.headers\)/)
assert.match(route, /databaseForDataDomain\(c\.env, 'ops'\)/)
assert.match(route, /schedulerTicketId,/)
assert.match(route, /ticket_id: schedulerTicketId/)
assert.match(types, /schedulerTicketId\?: string/)

assert.match(consumer, /await updateTicket\('running', 'durable queue consumer started'\)/)
assert.match(consumer, /schedulerTicketStatusForRunLog\(status\)/)
assert.match(consumer, /await updateTicket\('error', result\.summary, result\.error\)/)

assert.match(status, /loadSchedulerExecutionTickets\(opsDb, dates\)/)
assert.match(status, /executionTicketsByTaskDate/)
assert.match(status, /statusAuthority: 'scheduler_execution_ticket'/)
assert.match(status, /ticketContractRoots: SCHEDULER_TICKET_CONTRACT_ROOTS/)
assert.match(status, /observedTicketRoots:/)
assert.match(status, /terminalTicketRoots:/)
assert.match(cleanup, /scheduler_execution_ticket_terminal_400d/)
assert.match(cleanup, /status IN \('success','error','skipped','blocked'\)/)
assert(
  deploy.indexOf('SELECT ticket_id FROM scheduler_execution_tickets_v1 LIMIT 0;')
    < deploy.indexOf("wranglerCli, 'deploy', '--strict'"),
  'Worker deploy must fail closed on remote Ops 0011 readback before uploading code',
)

console.log('scheduler execution ticket contract passed')
