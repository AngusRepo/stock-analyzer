import schedulerManifest from '../../../infra/gcp-scheduler-jobs.json'

export type SchedulerExecutionTicketStatus =
  | 'accepted'
  | 'queued'
  | 'running'
  | 'triggered'
  | 'success'
  | 'error'
  | 'skipped'
  | 'blocked'

export type SchedulerExecutionTicketAuthority =
  | 'scheduler_http'
  | 'durable_queue'
  | 'durable_pipeline_stage'
  | 'logical_child'

export type SchedulerExecutionTicketKind = 'physical_root' | 'logical_child' | 'manual'

export type SchedulerExecutionTicketRow = {
  ticket_id: string
  dedupe_key: string
  root_ticket_id: string
  parent_ticket_id: string | null
  scheduler_job_id: string | null
  task: string
  business_date: string
  scheduled_at: string | null
  run_id: string
  attempt_id: string
  ticket_kind: SchedulerExecutionTicketKind
  status: SchedulerExecutionTicketStatus
  status_authority: SchedulerExecutionTicketAuthority
  attempt_count: number
  payload_checksum: string
  last_summary: string | null
  last_error: string | null
  metadata_json: string
  accepted_at: string
  started_at: string | null
  completed_at: string | null
  expires_at: string
  created_at: string
  updated_at: string
}

export type SchedulerDeliveryIdentity = {
  schedulerJobId: string | null
  scheduledAt: string | null
  ticketKind: 'physical_root' | 'manual'
}

export type SchedulerTicketAdmission = {
  ticket: SchedulerExecutionTicketRow
  shouldExecute: boolean
  reason: 'admitted' | 'retry_admitted' | 'duplicate_inflight' | 'duplicate_terminal' | 'attempt_limit'
}

type ManifestJob = { id: string; task: string }
const MANIFEST_JOBS = (schedulerManifest as { jobs: ManifestJob[] }).jobs
const MANIFEST_BY_ID = new Map(MANIFEST_JOBS.map((job) => [job.id, job]))
const TERMINAL_STATUSES = new Set<SchedulerExecutionTicketStatus>(['success', 'error', 'skipped', 'blocked'])
const MAX_ATTEMPTS = 3
const SCHEDULER_CLOCK_SKEW_MS = 5 * 60_000
// FU1: a ticket is `accepted` only while its pre-execution gates run (seconds), then turns running.
// 300 s (the manifest's default attemptDeadline) is far beyond the gates, so an `accepted` ticket
// that never started has no live request behind it: a later retry of the same delivery may
// re-admit it (bounded by MAX_ATTEMPTS), and the next delivery of the task settles it as error.
// A retry that arrives sooner still gets duplicate_inflight, as before.
const ABANDONED_ACCEPTED_AFTER = '-300 seconds'
const ABANDONED_SUMMARY = 'admitted delivery ended before execution started'
// The sync route writes this summary when execution starts and replaces it on every settle, so a
// ticket that still carries it has no request behind it once the delivery deadline has passed.
export const SYNC_EXECUTION_STARTED_SUMMARY = 'sync execution started'
// Longest manifest attemptDeadline is 600 s; a Scheduler delivery is cancelled by then.
const ABANDONED_RUNNING_AFTER = '-1200 seconds'
const ABANDONED_RUNNING_LOOKBACK_DAYS = 7
const ABANDONED_RUNNING_SUMMARY = 'sync delivery ended after execution started without settling its ticket'
const ABANDONED_RUNNING_ERROR = 'abandoned_while_running'
// Same-delivery retries arrive after Scheduler's backoff (minutes); a duplicate delivery within this
// window is treated as in flight.
const STARTED_RETRY_AFTER = '-60 seconds'

/** Settle an admitted ticket whose pre-execution gates failed; never touches a started ticket. */
export async function failAcceptedSchedulerTicket(
  db: D1Database,
  input: { ticketId: string; runId: string; error: string },
): Promise<boolean> {
  const result = await db.prepare(`
    UPDATE scheduler_execution_tickets_v1
       SET status='error', status_authority='scheduler_http', last_summary=?, last_error=?,
           completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE ticket_id=? AND run_id=? AND status='accepted' AND started_at IS NULL
  `).bind(`pre-execution gate failed: ${input.error}`.slice(0, 500), input.error.slice(0, 2_000),
    input.ticketId, input.runId).run()
  return Number(result.meta?.changes ?? 0) === 1
}

/** Settle a sync ticket whose request threw after execution started and before it settled. */
export async function failStartedSchedulerTicket(
  db: D1Database,
  input: { ticketId: string; runId: string; error: string },
): Promise<boolean> {
  const result = await db.prepare(`
    UPDATE scheduler_execution_tickets_v1
       SET status='error', last_summary=?, last_error=?,
           completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
     WHERE ticket_id=? AND run_id=? AND status='running' AND status_authority='scheduler_http'
       AND last_summary=?
  `).bind(`escaped_after_start: ${input.error}`.slice(0, 500), input.error.slice(0, 2_000),
    input.ticketId, input.runId, SYNC_EXECUTION_STARTED_SUMMARY).run()
  return Number(result.meta?.changes ?? 0) === 1
}

// Only Scheduler deliveries (deadline-bound) that never settled after the sync start; manual sync
// runs and tickets another owner closes later (evening-chain root) never carry this state.
async function settleAbandonedRunningTickets(db: D1Database, task: string, businessDate: string): Promise<void> {
  await db.prepare(`
    UPDATE scheduler_execution_tickets_v1
       SET status='error', last_summary=?, last_error=?, completed_at=CURRENT_TIMESTAMP
     WHERE status='running' AND business_date BETWEEN date(?, ?) AND ?
       AND task=? AND ticket_kind='physical_root' AND status_authority='scheduler_http'
       AND last_summary=? AND started_at <= datetime('now', ?)
  `).bind(ABANDONED_RUNNING_SUMMARY, ABANDONED_RUNNING_ERROR, businessDate,
    `-${ABANDONED_RUNNING_LOOKBACK_DAYS} days`, businessDate, task, SYNC_EXECUTION_STARTED_SUMMARY,
    ABANDONED_RUNNING_AFTER).run()
}

// updated_at is left as is: "latest ticket" readers order by it, and the new delivery must stay latest.
async function settleAbandonedAcceptedTickets(db: D1Database, task: string, currentTicketId: string): Promise<void> {
  await db.prepare(`
    UPDATE scheduler_execution_tickets_v1
       SET status='error', last_summary=?, last_error=?, completed_at=CURRENT_TIMESTAMP
     WHERE task=? AND ticket_id<>? AND ticket_kind IN ('physical_root','manual')
       AND status_authority='scheduler_http' AND status='accepted' AND started_at IS NULL
       AND accepted_at <= datetime('now', ?)
  `).bind(ABANDONED_SUMMARY, 'abandoned_before_execution', task, currentTicketId, ABANDONED_ACCEPTED_AFTER).run()
}

function persistedUtcMs(value: string | null): number {
  if (!value) return Number.NaN
  return Date.parse(/[zZ]|[+-]\d\d:\d\d$/.test(value) ? value : `${value.replace(' ', 'T')}Z`)
}

export function schedulerTicketClosureDefect(ticket: Pick<SchedulerExecutionTicketRow,
  'ticket_kind' | 'scheduled_at' | 'accepted_at' | 'status' | 'task' | 'last_summary'>): string | null {
  if (!['success', 'skipped'].includes(ticket.status)) return null
  if (ticket.ticket_kind === 'physical_root'
    && persistedUtcMs(ticket.scheduled_at) - persistedUtcMs(ticket.accepted_at) > SCHEDULER_CLOCK_SKEW_MS) {
    return 'scheduler_ticket_accepted_before_schedule'
  }
  if (ticket.status === 'success' && ticket.task.startsWith('active8-oof-')
    && /\bstatus=(?:spawned|pending|triggered|running)\b/.test(ticket.last_summary ?? '')) {
    return 'scheduler_ticket_dispatch_is_not_closure'
  }
  return null
}

function normalizeSchedulerTimestamp(value: string | null): string | null {
  if (!value) return null
  const parsed = Date.parse(value)
  if (!Number.isFinite(parsed)) throw new Error(`invalid Cloud Scheduler schedule time: ${value}`)
  return new Date(parsed).toISOString()
}

function schedulerJobIdFromHeader(value: string | null): string | null {
  const normalized = String(value ?? '').trim()
  if (!normalized) return null
  const jobId = normalized.split('/').filter(Boolean).at(-1) ?? ''
  if (!/^[a-z][a-z0-9-]{0,499}$/.test(jobId)) {
    throw new Error(`invalid Cloud Scheduler job name: ${normalized}`)
  }
  return jobId
}

export function schedulerDeliveryIdentity(headers: Headers): SchedulerDeliveryIdentity {
  const schedulerJobId = schedulerJobIdFromHeader(headers.get('X-CloudScheduler-JobName'))
  const scheduleHeader = headers.get('X-CloudScheduler-ScheduleTime')
  if (!schedulerJobId && scheduleHeader) {
    throw new Error('Cloud Scheduler schedule time is present without a job name')
  }
  const scheduledAt = normalizeSchedulerTimestamp(scheduleHeader)
  if (schedulerJobId && !scheduledAt) {
    throw new Error('Cloud Scheduler job name is present without a schedule time')
  }
  return {
    schedulerJobId,
    scheduledAt,
    ticketKind: schedulerJobId ? 'physical_root' : 'manual',
  }
}

export function assertSchedulerManifestDelivery(identity: SchedulerDeliveryIdentity, task: string): void {
  if (!identity.schedulerJobId) return
  const manifestJob = MANIFEST_BY_ID.get(identity.schedulerJobId)
  if (!manifestJob) throw new Error(`unmanaged Cloud Scheduler job: ${identity.schedulerJobId}`)
  if (manifestJob.task !== task) {
    throw new Error(
      `Cloud Scheduler task mismatch: job=${identity.schedulerJobId} manifest=${manifestJob.task} request=${task}`,
    )
  }
  if (Date.parse(identity.scheduledAt ?? '') > Date.now() + SCHEDULER_CLOCK_SKEW_MS) {
    throw new Error('Cloud Scheduler future delivery rejected; use a manual request without scheduler headers')
  }
}

function twBusinessDate(timestamp: string | null): string {
  const base = timestamp ? Date.parse(timestamp) : Date.now()
  return new Date(base + 8 * 3_600_000).toISOString().slice(0, 10)
}

async function sha256Hex(value: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(value))
  return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, '0')).join('')
}

function ticketAttemptId(ticketId: string, attemptCount: number): string {
  return `${ticketId}:attempt:${attemptCount}`
}

export async function readSchedulerExecutionTicket(db: D1Database, ticketId: string): Promise<SchedulerExecutionTicketRow> {
  return readTicket(db, ticketId)
}

async function readTicket(db: D1Database, ticketId: string): Promise<SchedulerExecutionTicketRow> {
  const row = await db.prepare(`
    SELECT * FROM scheduler_execution_tickets_v1 WHERE ticket_id=?
  `).bind(ticketId).first<SchedulerExecutionTicketRow>()
  if (!row) throw new Error(`scheduler execution ticket readback missing: ${ticketId}`)
  return row
}

export async function admitSchedulerExecutionTicket(
  db: D1Database,
  input: {
    identity: SchedulerDeliveryIdentity
    task: string
    requestedRunDate?: string
    proposedRunId: string
    metadata?: Record<string, unknown>
  },
): Promise<SchedulerTicketAdmission> {
  assertSchedulerManifestDelivery(input.identity, input.task)
  const businessDate = /^\d{4}-\d{2}-\d{2}$/.test(String(input.requestedRunDate ?? ''))
    ? String(input.requestedRunDate)
    : twBusinessDate(input.identity.scheduledAt)
  const dedupeKey = input.identity.schedulerJobId
    ? `scheduler:${input.identity.schedulerJobId}:${input.identity.scheduledAt}:${input.task}`
    : `manual:${input.proposedRunId}`
  const ticketId = `scheduler-ticket-v1-${(await sha256Hex(dedupeKey)).slice(0, 40)}`
  const payload = JSON.stringify({
    scheduler_job_id: input.identity.schedulerJobId,
    scheduled_at: input.identity.scheduledAt,
    task: input.task,
    business_date: businessDate,
  })
  const payloadChecksum = `sha256:${await sha256Hex(payload)}`
  const attemptId = ticketAttemptId(ticketId, 1)
  const insert = await db.prepare(`
    INSERT OR IGNORE INTO scheduler_execution_tickets_v1 (
      ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
      scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
      ticket_kind, status, status_authority, attempt_count, payload_checksum,
      metadata_json
    ) VALUES (?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, 'accepted', 'scheduler_http', 1, ?, ?)
  `).bind(
    ticketId,
    dedupeKey,
    ticketId,
    input.identity.schedulerJobId,
    input.task,
    businessDate,
    input.identity.scheduledAt,
    input.proposedRunId,
    attemptId,
    input.identity.ticketKind,
    payloadChecksum,
    JSON.stringify(input.metadata ?? {}),
  ).run()
  if (Number(insert.meta?.changes ?? 0) === 1) {
    // Housekeeping only: a failed sweep must not block this delivery.
    await settleAbandonedAcceptedTickets(db, input.task, ticketId)
      .catch((error) => console.warn('[schedulerExecutionTickets] abandoned accepted sweep failed:', error))
    await settleAbandonedRunningTickets(db, input.task, businessDate)
      .catch((error) => console.warn('[schedulerExecutionTickets] abandoned running sweep failed:', error))
    return { ticket: await readTicket(db, ticketId), shouldExecute: true, reason: 'admitted' }
  }

  const existing = await readTicket(db, ticketId)
  if (existing.dedupe_key !== dedupeKey || existing.payload_checksum !== payloadChecksum) {
    throw new Error(`scheduler execution ticket immutable identity conflict: ${ticketId}`)
  }
  const closureDefect = schedulerTicketClosureDefect(existing)
  if (closureDefect) {
    // Do not acknowledge an unexecuted schedule as completed, or silently
    // launch another training job over an unverified historical attempt.
    throw new Error(`${closureDefect}: ${ticketId}; audited ticket repair required`)
  }
  if (existing.status === 'accepted' && !existing.started_at) {
    // A retry of a delivery whose request ended inside the gates: re-admit within the
    // attempt budget, otherwise settle it as error so it is not shown as running forever.
    const nextAttempt = existing.attempt_count + 1
    const retry = await db.prepare(`
      UPDATE scheduler_execution_tickets_v1
         SET attempt_count=?, attempt_id=?, last_summary=NULL, last_error=NULL,
             accepted_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
       WHERE ticket_id=? AND run_id=? AND payload_checksum=? AND status='accepted'
         AND started_at IS NULL AND attempt_count=? AND attempt_count<?
         AND accepted_at <= datetime('now', ?)
    `).bind(nextAttempt, ticketAttemptId(ticketId, nextAttempt), ticketId, existing.run_id, payloadChecksum,
      existing.attempt_count, MAX_ATTEMPTS, ABANDONED_ACCEPTED_AFTER).run()
    if (Number(retry.meta?.changes ?? 0) === 1) {
      return { ticket: await readTicket(db, ticketId), shouldExecute: true, reason: 'retry_admitted' }
    }
    await db.prepare(`
      UPDATE scheduler_execution_tickets_v1
         SET status='error', last_summary=?, last_error=?,
             completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
       WHERE ticket_id=? AND run_id=? AND status='accepted' AND started_at IS NULL
         AND attempt_count>=? AND accepted_at <= datetime('now', ?)
    `).bind(ABANDONED_SUMMARY, 'abandoned_before_execution', ticketId, existing.run_id,
      MAX_ATTEMPTS, ABANDONED_ACCEPTED_AFTER).run()
  }
  if (existing.status === 'running' && existing.ticket_kind === 'physical_root'
    && existing.status_authority === 'scheduler_http' && existing.last_summary === SYNC_EXECUTION_STARTED_SUMMARY) {
    // Scheduler retries a delivery only after its previous attempt answered or hit the deadline, so a
    // started ticket still carrying the start marker lost its settle write. Answering 202
    // duplicate_inflight would end Scheduler's retries with the work never re-run. The age guard
    // keeps a near-simultaneous duplicate delivery from running alongside a live attempt.
    const nextAttempt = existing.attempt_count + 1
    const retry = await db.prepare(`
      UPDATE scheduler_execution_tickets_v1
         SET status='accepted', attempt_count=?, attempt_id=?, last_summary=NULL, last_error=NULL,
             accepted_at=CURRENT_TIMESTAMP, started_at=NULL, completed_at=NULL, updated_at=CURRENT_TIMESTAMP
       WHERE ticket_id=? AND run_id=? AND payload_checksum=? AND status='running'
         AND status_authority='scheduler_http' AND last_summary=? AND attempt_count=? AND attempt_count<?
         AND started_at <= datetime('now', ?)
    `).bind(nextAttempt, ticketAttemptId(ticketId, nextAttempt), ticketId, existing.run_id, payloadChecksum,
      SYNC_EXECUTION_STARTED_SUMMARY, existing.attempt_count, MAX_ATTEMPTS, STARTED_RETRY_AFTER).run()
    if (Number(retry.meta?.changes ?? 0) === 1) {
      return { ticket: await readTicket(db, ticketId), shouldExecute: true, reason: 'retry_admitted' }
    }
    await db.prepare(`
      UPDATE scheduler_execution_tickets_v1
         SET status='error', last_summary=?, last_error=?,
             completed_at=CURRENT_TIMESTAMP, updated_at=CURRENT_TIMESTAMP
       WHERE ticket_id=? AND run_id=? AND status='running' AND status_authority='scheduler_http'
         AND last_summary=? AND attempt_count>=? AND started_at <= datetime('now', ?)
    `).bind(ABANDONED_RUNNING_SUMMARY, ABANDONED_RUNNING_ERROR, ticketId, existing.run_id,
      SYNC_EXECUTION_STARTED_SUMMARY, MAX_ATTEMPTS, STARTED_RETRY_AFTER).run()
  }
  if ((existing.status === 'error' || existing.status === 'blocked') && existing.attempt_count < MAX_ATTEMPTS) {
    const nextAttempt = existing.attempt_count + 1
    const retry = await db.prepare(`
      UPDATE scheduler_execution_tickets_v1
         SET status='accepted', status_authority='scheduler_http',
             attempt_count=?, attempt_id=?, last_summary=NULL, last_error=NULL,
             accepted_at=CURRENT_TIMESTAMP, started_at=NULL, completed_at=NULL,
             updated_at=CURRENT_TIMESTAMP
       WHERE ticket_id=? AND run_id=? AND payload_checksum=?
         AND status IN ('error','blocked') AND attempt_count=?
    `).bind(
      nextAttempt,
      ticketAttemptId(ticketId, nextAttempt),
      ticketId,
      existing.run_id,
      payloadChecksum,
      existing.attempt_count,
    ).run()
    if (Number(retry.meta?.changes ?? 0) === 1) {
      return { ticket: await readTicket(db, ticketId), shouldExecute: true, reason: 'retry_admitted' }
    }
  }

  const current = await readTicket(db, ticketId)
  return {
    ticket: current,
    shouldExecute: false,
    reason: (current.status === 'error' || current.status === 'blocked') && current.attempt_count >= MAX_ATTEMPTS
      ? 'attempt_limit'
      : TERMINAL_STATUSES.has(current.status)
        ? 'duplicate_terminal'
        : 'duplicate_inflight',
  }
}

const ALLOWED_PREVIOUS: Record<SchedulerExecutionTicketStatus, readonly SchedulerExecutionTicketStatus[]> = {
  accepted: ['accepted'],
  queued: ['accepted', 'queued'],
  running: ['accepted', 'queued', 'running'],
  triggered: ['accepted', 'queued', 'running', 'triggered'],
  success: ['accepted', 'queued', 'running', 'triggered', 'success'],
  error: ['accepted', 'queued', 'running', 'triggered', 'error'],
  skipped: ['accepted', 'queued', 'running', 'triggered', 'skipped'],
  // `triggered` means the work was handed to a callback or durable queue; only that owner
  // (the durable_queue branch below) may settle it as blocked.
  blocked: ['accepted', 'queued', 'running', 'blocked'],
}

export async function updateSchedulerExecutionTicket(
  db: D1Database,
  input: {
    ticketId: string
    runId: string
    status: SchedulerExecutionTicketStatus
    authority: SchedulerExecutionTicketAuthority
    summary?: string
    error?: string
    recoverTerminalFailure?: boolean
    expectedPipelineCanonicalRunId?: string
  },
): Promise<SchedulerExecutionTicketRow> {
  if (input.recoverTerminalFailure === true && input.status !== 'success') {
    throw new Error('scheduler ticket terminal recovery may only target success')
  }
  const allowed = input.status === 'blocked' && input.authority === 'durable_queue'
    ? ['accepted', 'queued', 'running', 'triggered', 'blocked']
    : input.recoverTerminalFailure === true
    ? [...ALLOWED_PREVIOUS[input.status], 'error', 'blocked']
    : ALLOWED_PREVIOUS[input.status]
  const terminal = TERMINAL_STATUSES.has(input.status)
  const placeholders = allowed.map(() => '?').join(', ')
  const canonicalGuard = input.expectedPipelineCanonicalRunId
    ? ` AND EXISTS (SELECT 1 FROM pipeline_stage_runs stage
          WHERE stage.business_date=scheduler_execution_tickets_v1.business_date
            AND stage.stage='pipeline_execution' AND stage.canonical_run_id=?)`
    : ''
  const result = await db.prepare(`
    UPDATE scheduler_execution_tickets_v1
       SET status=?, status_authority=?, last_summary=?, last_error=?,
           started_at=CASE
             WHEN ? IN ('queued','running','triggered','success','error')
             THEN COALESCE(started_at, CURRENT_TIMESTAMP)
             ELSE started_at
           END,
           completed_at=CASE
             WHEN ?=1 AND (?=1 OR last_error='${ABANDONED_RUNNING_ERROR}') THEN CURRENT_TIMESTAMP
             WHEN ?=1 THEN COALESCE(completed_at, CURRENT_TIMESTAMP)
             ELSE NULL
           END,
           updated_at=CURRENT_TIMESTAMP
     WHERE ticket_id=? AND run_id=?
       AND (status IN (${placeholders}) OR (?=1 AND status='error' AND last_error=?))
       AND (?=0 OR status<>? OR last_error=?)${canonicalGuard}
  `).bind(
    input.status,
    input.authority,
    input.summary ?? null,
    input.error ?? null,
    input.status,
    terminal ? 1 : 0,
    input.recoverTerminalFailure === true ? 1 : 0,
    terminal ? 1 : 0,
    input.ticketId,
    input.runId,
    ...allowed,
    // An abandoned-while-running sweep is a presumption; the owner's real terminal result replaces it.
    terminal ? 1 : 0,
    ABANDONED_RUNNING_ERROR,
    terminal ? 1 : 0,
    input.status,
    ABANDONED_RUNNING_ERROR,
    ...(input.expectedPipelineCanonicalRunId ? [input.expectedPipelineCanonicalRunId] : []),
  ).run()
  const row = await readTicket(db, input.ticketId)
  const unchangedTerminal = terminal && row.run_id === input.runId && row.status === input.status
  const canonicalStillMatches = input.expectedPipelineCanonicalRunId && unchangedTerminal
    ? Boolean(await db.prepare(`SELECT 1 FROM pipeline_stage_runs
        WHERE business_date=? AND stage='pipeline_execution' AND canonical_run_id=?`)
      .bind(row.business_date, input.expectedPipelineCanonicalRunId).first())
    : !input.expectedPipelineCanonicalRunId
  // Same terminal delivery is an observation, not a new receipt timestamp or
  // authority. An unmatched run must never pass merely because status matches.
  if (row.run_id !== input.runId || (Number(result.meta?.changes ?? 0) !== 1
    && (!canonicalStillMatches || row.status !== input.status))) {
    throw new Error(
      `scheduler ticket transition rejected: ticket=${input.ticketId} current=${row.status} requested=${input.status}`,
    )
  }
  return row
}

/**
 * FU17: settle a scheduler_http execution result. When the result is `blocked` but the same run's
 * ticket was already handed to its owner as `triggered` (for example the evening-root L3 seal
 * acceptance), the ticket stays with that owner. Rethrowing would make the caller write `error`
 * (which triggered accepts) and answer 5xx, and Cloud Scheduler would redispatch.
 */
export async function settleSchedulerHttpTicket(
  db: D1Database,
  input: { ticketId: string; runId: string; status: SchedulerExecutionTicketStatus; summary?: string },
): Promise<SchedulerExecutionTicketRow> {
  try {
    return await updateSchedulerExecutionTicket(db, { ...input, authority: 'scheduler_http' })
  } catch (error) {
    if (input.status !== 'blocked') throw error
    const row = await readTicket(db, input.ticketId)
    if (row.run_id !== input.runId || row.status !== 'triggered') throw error
    console.warn(`[scheduler] ticket ${input.ticketId} already triggered by ${row.status_authority}; keeping its owner over blocked`)
    return row
  }
}

export async function admitSchedulerChildTicket(
  db: D1Database,
  input: {
    rootTicketId: string
    parentTicketId: string
    childKey: string
    task: string
    businessDate: string
    runId: string
    metadata?: Record<string, unknown>
  },
): Promise<SchedulerExecutionTicketRow> {
  const parent = await readTicket(db, input.parentTicketId)
  if (parent.root_ticket_id !== input.rootTicketId && parent.ticket_id !== input.rootTicketId) {
    throw new Error(`scheduler child parent/root mismatch: ${input.parentTicketId}`)
  }
  const dedupeKey = `child:${input.parentTicketId}:${input.childKey}`
  const ticketId = `scheduler-ticket-v1-${(await sha256Hex(dedupeKey)).slice(0, 40)}`
  const payloadChecksum = `sha256:${await sha256Hex(JSON.stringify({
    root_ticket_id: input.rootTicketId,
    parent_ticket_id: input.parentTicketId,
    child_key: input.childKey,
    task: input.task,
    business_date: input.businessDate,
  }))}`
  await db.prepare(`
    INSERT OR IGNORE INTO scheduler_execution_tickets_v1 (
      ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
      scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
      ticket_kind, status, status_authority, attempt_count, payload_checksum,
      metadata_json
    ) VALUES (?, ?, ?, ?, NULL, ?, ?, NULL, ?, ?, 'logical_child', 'accepted', 'logical_child', 1, ?, ?)
  `).bind(
    ticketId,
    dedupeKey,
    input.rootTicketId,
    input.parentTicketId,
    input.task,
    input.businessDate,
    input.runId,
    ticketAttemptId(ticketId, 1),
    payloadChecksum,
    JSON.stringify(input.metadata ?? {}),
  ).run()
  const child = await readTicket(db, ticketId)
  if (child.payload_checksum !== payloadChecksum) {
    throw new Error(`scheduler child ticket immutable identity conflict: ${ticketId}`)
  }
  return child
}

export type SchedulerTicketClaim = {
  ticket: SchedulerExecutionTicketRow
  shouldExecute: boolean
  reason: 'claimed' | 'retry_claimed' | 'duplicate_inflight' | 'duplicate_terminal' | 'attempt_limit'
}

export async function claimSchedulerExecutionTicket(
  db: D1Database,
  input: { ticketId: string; runId: string },
): Promise<SchedulerTicketClaim> {
  const claimed = await db.prepare(`
    UPDATE scheduler_execution_tickets_v1
       SET status='running', status_authority='durable_queue',
           started_at=COALESCE(started_at, CURRENT_TIMESTAMP),
           completed_at=NULL, updated_at=CURRENT_TIMESTAMP
     WHERE ticket_id=? AND run_id=? AND status IN ('accepted','queued')
  `).bind(input.ticketId, input.runId).run()
  if (Number(claimed.meta?.changes ?? 0) === 1) {
    return { ticket: await readTicket(db, input.ticketId), shouldExecute: true, reason: 'claimed' }
  }

  const existing = await readTicket(db, input.ticketId)
  if ((existing.status === 'error' || existing.status === 'blocked') && existing.attempt_count < MAX_ATTEMPTS) {
    const nextAttempt = existing.attempt_count + 1
    const retry = await db.prepare(`
      UPDATE scheduler_execution_tickets_v1
         SET status='running', status_authority='durable_queue',
             attempt_count=?, attempt_id=?, last_summary=NULL, last_error=NULL,
             started_at=CURRENT_TIMESTAMP, completed_at=NULL, updated_at=CURRENT_TIMESTAMP
       WHERE ticket_id=? AND run_id=?
         AND status IN ('error','blocked') AND attempt_count=?
    `).bind(
      nextAttempt,
      ticketAttemptId(input.ticketId, nextAttempt),
      input.ticketId,
      input.runId,
      existing.attempt_count,
    ).run()
    if (Number(retry.meta?.changes ?? 0) === 1) {
      return { ticket: await readTicket(db, input.ticketId), shouldExecute: true, reason: 'retry_claimed' }
    }
  }

  const current = await readTicket(db, input.ticketId)
  return {
    ticket: current,
    shouldExecute: false,
    reason: (current.status === 'error' || current.status === 'blocked') && current.attempt_count >= MAX_ATTEMPTS
      ? 'attempt_limit'
      : TERMINAL_STATUSES.has(current.status)
        ? 'duplicate_terminal'
        : 'duplicate_inflight',
  }
}

export async function markSchedulerExecutionTicketQueued(
  db: D1Database,
  input: { ticketId: string; runId: string; summary: string },
): Promise<SchedulerExecutionTicketRow> {
  await db.prepare(`
    UPDATE scheduler_execution_tickets_v1
       SET status='queued', status_authority='durable_queue', last_summary=?,
           updated_at=CURRENT_TIMESTAMP
     WHERE ticket_id=? AND run_id=? AND status='accepted'
  `).bind(input.summary, input.ticketId, input.runId).run()
  return readTicket(db, input.ticketId)
}

export async function loadLatestSchedulerRootTicket(
  db: D1Database,
  input: { schedulerJobId: string; businessDate: string },
): Promise<SchedulerExecutionTicketRow | null> {
  return db.prepare(`
    SELECT *
      FROM scheduler_execution_tickets_v1
     WHERE scheduler_job_id=? AND business_date=? AND ticket_kind='physical_root'
     ORDER BY updated_at DESC, ticket_id DESC
     LIMIT 1
  `).bind(input.schedulerJobId, input.businessDate).first<SchedulerExecutionTicketRow>()
}

export async function loadLatestSchedulerChildTicket(
  db: D1Database,
  input: { task: string; businessDate: string; origin?: string },
): Promise<SchedulerExecutionTicketRow | null> {
  const originClause = input.origin ? ` AND json_extract(metadata_json, '$.origin')=?` : ''
  const statement = db.prepare(`
    SELECT *
      FROM scheduler_execution_tickets_v1
     WHERE task=? AND business_date=? AND ticket_kind='logical_child'
       ${originClause}
     ORDER BY updated_at DESC, ticket_id DESC
     LIMIT 1
  `)
  return (input.origin
    ? statement.bind(input.task, input.businessDate, input.origin)
    : statement.bind(input.task, input.businessDate)
  ).first<SchedulerExecutionTicketRow>()
}

export async function loadSchedulerExecutionTickets(
  db: D1Database,
  businessDates: readonly string[],
): Promise<SchedulerExecutionTicketRow[]> {
  if (businessDates.length === 0) return []
  const placeholders = businessDates.map(() => '?').join(', ')
  const result = await db.prepare(`
    SELECT *
      FROM scheduler_execution_tickets_v1
     WHERE business_date IN (${placeholders})
     ORDER BY updated_at DESC, ticket_id DESC
  `).bind(...businessDates).all<SchedulerExecutionTicketRow>()
  return result.results ?? []
}

export async function loadLatestSchedulerRootTickets(
  db: D1Database,
  businessDates: readonly string[],
): Promise<SchedulerExecutionTicketRow[]> {
  if (businessDates.length === 0) return []
  const placeholders = businessDates.map(() => '?').join(', ')
  const result = await db.prepare(`
    SELECT * FROM (
      SELECT tickets.*,
             ROW_NUMBER() OVER (
               PARTITION BY scheduler_job_id, business_date
               ORDER BY updated_at DESC, ticket_id DESC
             ) AS ticket_rank
        FROM scheduler_execution_tickets_v1 tickets
       WHERE scheduler_job_id IS NOT NULL
         AND business_date IN (${placeholders})
    ) ranked
    WHERE ticket_rank=1
    ORDER BY updated_at DESC, ticket_id DESC
  `).bind(...businessDates).all<SchedulerExecutionTicketRow & { ticket_rank: number }>()
  return result.results ?? []
}
export function schedulerTicketStatusForRunLog(
  status: import('./schedulerRunLogger').SchedulerRunStatus,
): SchedulerExecutionTicketStatus {
  return status === 'waiting' ? 'queued' : status
}

// Observer ticks whose `running` result reports work another owner holds (screener stage lease).
// Nothing settles their ticket once the request (sync or background) returns, so it closes as
// skipped. Tasks whose running ticket a later owner closes (evening-chain root) must never be listed.
const OBSERVER_TASKS = new Set(['screener-v2-watchdog'])

export function schedulerHttpResultTicketStatus(
  task: string,
  status: import('./schedulerRunLogger').SchedulerRunStatus,
): SchedulerExecutionTicketStatus {
  return status === 'running' && OBSERVER_TASKS.has(task) ? 'skipped' : schedulerTicketStatusForRunLog(status)
}

export const SCHEDULER_TICKET_CONTRACT_ROOTS = MANIFEST_JOBS.length

/**
 * Card #956 (P3 `ops` Phase 1 Batch 1): Named PostgreSQL-native SQL constants & builders.
 * Phase 1 ONLY — NOT wired into live execution flow; D1 SQL above remains byte-for-byte unchanged.
 * Explicit 24-column projections prevent A10 `legacy_rowid` column leakage.
 */
export function buildUpdateSchedulerExecutionTicketPgSql(
  allowedCount: number,
  hasCanonicalGuard: boolean,
): string {
  const n = Math.max(1, Math.floor(allowedCount))
  const inMarks = Array.from({ length: n }, (_, i) => `$${11 + i}`).join(', ')
  const pTerm1 = 11 + n
  const pAband1 = 12 + n
  const pTerm2 = 13 + n
  const pStatus2 = 14 + n
  const pAband2 = 15 + n
  const pCanonical = 16 + n
  const canonicalGuard = hasCanonicalGuard
    ? ` AND EXISTS (SELECT 1 FROM ops.pipeline_stage_runs stage
          WHERE stage.business_date = scheduler_execution_tickets_v1.business_date
            AND stage.stage = 'pipeline_execution' AND stage.canonical_run_id = $${pCanonical})`
    : ''
  return `UPDATE ops.scheduler_execution_tickets_v1
   SET status = $1,
       status_authority = $2,
       last_summary = $3,
       last_error = $4,
       started_at = CASE
         WHEN $5::text IN ('queued', 'running', 'triggered', 'success', 'error')
         THEN COALESCE(started_at, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
         ELSE started_at
       END,
       completed_at = CASE
         WHEN $6::integer = 1 AND ($7::integer = 1 OR last_error = 'abandoned_while_running')
         THEN to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
         WHEN $8::integer = 1
         THEN COALESCE(completed_at, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
         ELSE NULL
       END,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $9
   AND run_id = $10
   AND (status IN (${inMarks}) OR ($${pTerm1}::integer = 1 AND status = 'error' AND last_error = $${pAband1}::text))
   AND ($${pTerm2}::integer = 0 OR status <> $${pStatus2}::text OR last_error = $${pAband2}::text)${canonicalGuard}`
}

export function buildLoadSchedulerExecutionTicketsPgSql(dateCount: number): string {
  const n = Math.max(1, Math.floor(dateCount))
  const marks = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(', ')
  return `SELECT ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
       scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
       ticket_kind, status, status_authority, attempt_count, payload_checksum,
       last_summary, last_error, metadata_json, accepted_at, started_at,
       completed_at, expires_at, created_at, updated_at
  FROM ops.scheduler_execution_tickets_v1
 WHERE business_date IN (${marks})
 ORDER BY updated_at DESC NULLS LAST, ticket_id DESC`
}

export function buildLoadLatestSchedulerRootTicketsPgSql(dateCount: number): string {
  const n = Math.max(1, Math.floor(dateCount))
  const marks = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(', ')
  return `SELECT ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
       scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
       ticket_kind, status, status_authority, attempt_count, payload_checksum,
       last_summary, last_error, metadata_json, accepted_at, started_at,
       completed_at, expires_at, created_at, updated_at, ticket_rank
  FROM (
    SELECT tickets.ticket_id, tickets.dedupe_key, tickets.root_ticket_id, tickets.parent_ticket_id,
           tickets.scheduler_job_id, tickets.task, tickets.business_date, tickets.scheduled_at,
           tickets.run_id, tickets.attempt_id, tickets.ticket_kind, tickets.status,
           tickets.status_authority, tickets.attempt_count, tickets.payload_checksum,
           tickets.last_summary, tickets.last_error, tickets.metadata_json,
           tickets.accepted_at, tickets.started_at, tickets.completed_at, tickets.expires_at,
           tickets.created_at, tickets.updated_at,
           ROW_NUMBER() OVER (
             PARTITION BY scheduler_job_id, business_date
             ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
           ) AS ticket_rank
      FROM ops.scheduler_execution_tickets_v1 tickets
     WHERE scheduler_job_id IS NOT NULL
       AND business_date IN (${marks})
  ) ranked
 WHERE ticket_rank = 1
 ORDER BY updated_at DESC NULLS LAST, ticket_id DESC`
}

export const SCHEDULER_EXECUTION_TICKETS_PG_SQL = {
  failAccepted: {
    statementKey: 'ops:write:94243f178521ff58',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'error',
       status_authority = 'scheduler_http',
       last_summary = $1,
       last_error = $2,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $3 AND run_id = $4 AND status = 'accepted' AND started_at IS NULL`,
  },
  failStarted: {
    statementKey: 'ops:write:454ed3ca32a6ff13',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'error',
       last_summary = $1,
       last_error = $2,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $3
   AND run_id = $4
   AND status = 'running'
   AND status_authority = 'scheduler_http'
   AND last_summary = $5`,
  },
  settleAbandonedRunning: {
    statementKey: 'ops:write:729abcb2852c0469',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'error',
       last_summary = $1,
       last_error = $2,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE status = 'running'
   AND business_date BETWEEN to_char(($3::date + ($4::text)::interval), 'YYYY-MM-DD') AND $5
   AND task = $6
   AND ticket_kind = 'physical_root'
   AND status_authority = 'scheduler_http'
   AND last_summary = $7
   AND started_at <= to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($8::text)::interval, 'YYYY-MM-DD HH24:MI:SS')`,
  },
  settleAbandonedAccepted: {
    statementKey: 'ops:write:46670ff297e706ec',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'error',
       last_summary = $1,
       last_error = $2,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE task = $3
   AND ticket_id <> $4
   AND ticket_kind IN ('physical_root', 'manual')
   AND status_authority = 'scheduler_http'
   AND status = 'accepted'
   AND started_at IS NULL
   AND accepted_at <= to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($5::text)::interval, 'YYYY-MM-DD HH24:MI:SS')`,
  },
  readTicket: {
    statementKey: 'ops:read:f6fa7a0b1d618cc9',
    pgSql: `SELECT ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
       scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
       ticket_kind, status, status_authority, attempt_count, payload_checksum,
       last_summary, last_error, metadata_json, accepted_at, started_at,
       completed_at, expires_at, created_at, updated_at
  FROM ops.scheduler_execution_tickets_v1
 WHERE ticket_id = $1`,
  },
  admitInsert: {
    statementKey: 'ops:write:a91be1277ece2cb2',
    pgSql: `INSERT INTO ops.scheduler_execution_tickets_v1 (
  ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
  scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
  ticket_kind, status, status_authority, attempt_count, payload_checksum,
  metadata_json
) VALUES ($1, $2, $3, NULL, $4, $5, $6, $7, $8, $9, $10, 'accepted', 'scheduler_http', 1, $11, $12)
ON CONFLICT DO NOTHING`,
  },
  admitRetryAbandonedAccepted: {
    statementKey: 'ops:write:7f6b0622ae744fa8',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET attempt_count = $1,
       attempt_id = $2,
       last_summary = NULL,
       last_error = NULL,
       accepted_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $3
   AND run_id = $4
   AND payload_checksum = $5
   AND status = 'accepted'
   AND started_at IS NULL
   AND attempt_count = $6
   AND attempt_count < $7
   AND accepted_at <= to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($8::text)::interval, 'YYYY-MM-DD HH24:MI:SS')`,
  },
  admitSettleAbandonedAccepted: {
    statementKey: 'ops:write:9e5277ec46a32f57',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'error',
       last_summary = $1,
       last_error = $2,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $3
   AND run_id = $4
   AND status = 'accepted'
   AND started_at IS NULL
   AND attempt_count >= $5
   AND accepted_at <= to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($6::text)::interval, 'YYYY-MM-DD HH24:MI:SS')`,
  },
  admitRetryAbandonedRunning: {
    statementKey: 'ops:write:e892f1b22bdb9c84',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'accepted',
       attempt_count = $1,
       attempt_id = $2,
       last_summary = NULL,
       last_error = NULL,
       accepted_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $3
   AND run_id = $4
   AND payload_checksum = $5
   AND status = 'running'
   AND status_authority = 'scheduler_http'
   AND last_summary = $6
   AND attempt_count = $7
   AND attempt_count < $8
   AND started_at <= to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($9::text)::interval, 'YYYY-MM-DD HH24:MI:SS')`,
  },
  admitSettleAbandonedRunning: {
    statementKey: 'ops:write:6f38fff75d235f6d',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'error',
       last_summary = $1,
       last_error = $2,
       completed_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $3
   AND run_id = $4
   AND status = 'running'
   AND status_authority = 'scheduler_http'
   AND last_summary = $5
   AND attempt_count >= $6
   AND started_at <= to_char((statement_timestamp() AT TIME ZONE 'UTC') + ($7::text)::interval, 'YYYY-MM-DD HH24:MI:SS')`,
  },
  admitRetryTerminalErrorOrBlocked: {
    statementKey: 'ops:write:45238f8a36890f21',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'accepted',
       status_authority = 'scheduler_http',
       attempt_count = $1,
       attempt_id = $2,
       last_summary = NULL,
       last_error = NULL,
       accepted_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       started_at = NULL,
       completed_at = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $3
   AND run_id = $4
   AND payload_checksum = $5
   AND status IN ('error', 'blocked')
   AND attempt_count = $6`,
  },
  updateTicket: {
    statementKey: 'ops:write:3c75db42995d4ff1',
    variant: 'in2_no_guard',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = $1,
       status_authority = $2,
       last_summary = $3,
       last_error = $4,
       started_at = CASE
         WHEN $5::text IN ('queued', 'running', 'triggered', 'success', 'error')
         THEN COALESCE(started_at, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
         ELSE started_at
       END,
       completed_at = CASE
         WHEN $6::integer = 1 AND ($7::integer = 1 OR last_error = 'abandoned_while_running')
         THEN to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
         WHEN $8::integer = 1
         THEN COALESCE(completed_at, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
         ELSE NULL
       END,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $9
   AND run_id = $10
   AND (status IN ($11, $12) OR ($13::integer = 1 AND status = 'error' AND last_error = $14::text))
   AND ($15::integer = 0 OR status <> $16::text OR last_error = $17::text)`,
  },
  updateTicketWithCanonicalGuard: {
    statementKey: 'ops:write:3c75db42995d4ff1',
    variant: 'in2_with_guard',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = $1,
       status_authority = $2,
       last_summary = $3,
       last_error = $4,
       started_at = CASE
         WHEN $5::text IN ('queued', 'running', 'triggered', 'success', 'error')
         THEN COALESCE(started_at, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
         ELSE started_at
       END,
       completed_at = CASE
         WHEN $6::integer = 1 AND ($7::integer = 1 OR last_error = 'abandoned_while_running')
         THEN to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
         WHEN $8::integer = 1
         THEN COALESCE(completed_at, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))
         ELSE NULL
       END,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $9
   AND run_id = $10
   AND (status IN ($11, $12) OR ($13::integer = 1 AND status = 'error' AND last_error = $14::text))
   AND ($15::integer = 0 OR status <> $16::text OR last_error = $17::text)
   AND EXISTS (
     SELECT 1
       FROM ops.pipeline_stage_runs stage
      WHERE stage.business_date = scheduler_execution_tickets_v1.business_date
        AND stage.stage = 'pipeline_execution'
        AND stage.canonical_run_id = $18
   )`,
  },
  verifyPipelineCanonicalForTicket: {
    statementKey: 'ops:read:0f5045433b65a324',
    pgSql: `SELECT 1 AS "1"
  FROM ops.pipeline_stage_runs
 WHERE business_date = $1 AND stage = 'pipeline_execution' AND canonical_run_id = $2`,
  },
  admitChildInsert: {
    statementKey: 'ops:write:12b6390a1dc9d941',
    pgSql: `INSERT INTO ops.scheduler_execution_tickets_v1 (
  ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
  scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
  ticket_kind, status, status_authority, attempt_count, payload_checksum,
  metadata_json
) VALUES ($1, $2, $3, $4, NULL, $5, $6, NULL, $7, $8, 'logical_child', 'accepted', 'logical_child', 1, $9, $10)
ON CONFLICT DO NOTHING`,
  },
  claimInitial: {
    statementKey: 'ops:write:c8b7eb153eec1532',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'running',
       status_authority = 'durable_queue',
       started_at = COALESCE(started_at, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')),
       completed_at = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $1 AND run_id = $2 AND status IN ('accepted', 'queued')`,
  },
  claimRetry: {
    statementKey: 'ops:write:47704b7380fb7463',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'running',
       status_authority = 'durable_queue',
       attempt_count = $1,
       attempt_id = $2,
       last_summary = NULL,
       last_error = NULL,
       started_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'),
       completed_at = NULL,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $3
   AND run_id = $4
   AND status IN ('error', 'blocked')
   AND attempt_count = $5`,
  },
  markQueued: {
    statementKey: 'ops:write:b3acaec7df6de78e',
    pgSql: `UPDATE ops.scheduler_execution_tickets_v1
   SET status = 'queued',
       status_authority = 'durable_queue',
       last_summary = $1,
       updated_at = to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')
 WHERE ticket_id = $2 AND run_id = $3 AND status = 'accepted'`,
  },
  loadLatestRoot: {
    statementKey: 'ops:read:8aeb1678238913f3',
    pgSql: `SELECT ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
       scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
       ticket_kind, status, status_authority, attempt_count, payload_checksum,
       last_summary, last_error, metadata_json, accepted_at, started_at,
       completed_at, expires_at, created_at, updated_at
  FROM ops.scheduler_execution_tickets_v1
 WHERE scheduler_job_id = $1 AND business_date = $2 AND ticket_kind = 'physical_root'
 ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
 LIMIT 1`,
  },
  loadLatestChild: {
    statementKey: 'ops:read:b9be00552f28c72f',
    variant: 'without_origin',
    pgSql: `SELECT ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
       scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
       ticket_kind, status, status_authority, attempt_count, payload_checksum,
       last_summary, last_error, metadata_json, accepted_at, started_at,
       completed_at, expires_at, created_at, updated_at
  FROM ops.scheduler_execution_tickets_v1
 WHERE task = $1 AND business_date = $2 AND ticket_kind = 'logical_child'
 ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
 LIMIT 1`,
  },
  loadLatestChildWithOrigin: {
    statementKey: 'ops:read:b9be00552f28c72f',
    variant: 'with_origin',
    pgSql: `SELECT ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
       scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
       ticket_kind, status, status_authority, attempt_count, payload_checksum,
       last_summary, last_error, metadata_json, accepted_at, started_at,
       completed_at, expires_at, created_at, updated_at
  FROM ops.scheduler_execution_tickets_v1
 WHERE task = $1
   AND business_date = $2
   AND ticket_kind = 'logical_child'
   AND sv_compat.json_extract(metadata_json, '$.origin') = $3
 ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
 LIMIT 1`,
  },
  loadByBusinessDates: {
    statementKey: 'ops:read:883713bab3db9be4',
    variant: 'in2',
    pgSql: `SELECT ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
       scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
       ticket_kind, status, status_authority, attempt_count, payload_checksum,
       last_summary, last_error, metadata_json, accepted_at, started_at,
       completed_at, expires_at, created_at, updated_at
  FROM ops.scheduler_execution_tickets_v1
 WHERE business_date IN ($1, $2)
 ORDER BY updated_at DESC NULLS LAST, ticket_id DESC`,
  },
  loadLatestRootsByBusinessDates: {
    statementKey: 'ops:read:f91aa1b1cf846722',
    variant: 'in2',
    pgSql: `SELECT ticket_id, dedupe_key, root_ticket_id, parent_ticket_id,
       scheduler_job_id, task, business_date, scheduled_at, run_id, attempt_id,
       ticket_kind, status, status_authority, attempt_count, payload_checksum,
       last_summary, last_error, metadata_json, accepted_at, started_at,
       completed_at, expires_at, created_at, updated_at, ticket_rank
  FROM (
    SELECT tickets.ticket_id, tickets.dedupe_key, tickets.root_ticket_id, tickets.parent_ticket_id,
           tickets.scheduler_job_id, tickets.task, tickets.business_date, tickets.scheduled_at,
           tickets.run_id, tickets.attempt_id, tickets.ticket_kind, tickets.status,
           tickets.status_authority, tickets.attempt_count, tickets.payload_checksum,
           tickets.last_summary, tickets.last_error, tickets.metadata_json,
           tickets.accepted_at, tickets.started_at, tickets.completed_at, tickets.expires_at,
           tickets.created_at, tickets.updated_at,
           ROW_NUMBER() OVER (
             PARTITION BY scheduler_job_id, business_date
             ORDER BY updated_at DESC NULLS LAST, ticket_id DESC
           ) AS ticket_rank
      FROM ops.scheduler_execution_tickets_v1 tickets
     WHERE scheduler_job_id IS NOT NULL
       AND business_date IN ($1, $2)
  ) ranked
 WHERE ticket_rank = 1
 ORDER BY updated_at DESC NULLS LAST, ticket_id DESC`,
  },
} as const
