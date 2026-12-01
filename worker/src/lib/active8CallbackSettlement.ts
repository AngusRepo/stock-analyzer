import type { Active8CallbackSettlement, Bindings, UpdateQueueMsg } from '../types'
import { databaseForDataDomain } from './dataDomainRegistry'

const TASKS = new Set(['active8-oof-daily', 'active8-oof-weekly', 'active8-oof-monthly'])
const STATUSES = new Set(['success', 'error', 'skipped'])
export const ACTIVE8_CALLBACK_SETTLEMENT_DELAY_SECONDS = 30

/** Settles the exact scheduler ticket, then the snapshot-ready logical child. A replay is an observation. */
export async function settleActive8CallbackTickets(env: Bindings, input: Active8CallbackSettlement): Promise<void> {
  if (input.schedulerTicketId && input.schedulerRunId) {
    const { updateSchedulerExecutionTicket } = await import('./schedulerExecutionTickets')
    await updateSchedulerExecutionTicket(databaseForDataDomain(env, 'ops'), {
      ticketId: input.schedulerTicketId,
      runId: input.schedulerRunId,
      status: input.status,
      authority: 'scheduler_http',
      summary: input.summary,
      error: input.status === 'error' ? input.ticketError : undefined,
    })
  }
  if (input.task === 'active8-oof-daily' && input.businessDate && input.callbackRunId) {
    const { settleActive8SnapshotContinuationTicket } = await import('./active8SnapshotReadyContinuation')
    await settleActive8SnapshotContinuationTicket(env, {
      businessDate: input.businessDate,
      callbackRunId: input.callbackRunId,
      schedulerTicketId: input.schedulerTicketId,
      schedulerRunId: input.schedulerRunId,
      verifiedNativeL4Closure: input.verifiedNativeL4Closure,
      status: input.status,
      summary: input.summary,
      error: input.childError,
    })
  }
}

/**
 * The OOF job posts its callback once and runs with --max-retries=0, so a non-200 answer fails the
 * Cloud Run execution and the controller's daily dispatch guard then blocks the whole date until a
 * Wei-signed repair. Ticket settlement is the Worker's own durable work: a failure is handed to the
 * update queue (bounded redelivery, then its DLQ) and the job's result is still acknowledged. If even
 * the queue refuses, the ticket stays open and the next watchdog slot's run settles the date.
 */
export async function settleOrQueueActive8CallbackTickets(
  env: Bindings,
  input: Active8CallbackSettlement,
  /** Runs the operator alert after the response (waitUntil): the job's one POST has a 15 s budget. */
  defer: (task: Promise<void>) => void = () => {},
): Promise<{ settlement: 'settled' | 'queued' | 'unsettled'; error?: string }> {
  try {
    await settleActive8CallbackTickets(env, input)
    return { settlement: 'settled' }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error)
    try {
      await env.UPDATE_QUEUE.send({
        type: 'active8_callback_settlement',
        cursor: 0,
        triggerTime: input.businessDate ?? '',
        runId: input.callbackRunId,
        schedulerTicketId: input.schedulerTicketId,
        schedulerRunId: input.schedulerRunId,
        active8CallbackSettlement: input,
      }, { delaySeconds: ACTIVE8_CALLBACK_SETTLEMENT_DELAY_SECONDS })
      console.warn(`[scheduler-callback] ${input.task} ticket settlement queued: ${message}`)
      return { settlement: 'queued', error: message }
    } catch (queueError) {
      const queueMessage = queueError instanceof Error ? queueError.message : String(queueError)
      const detail = `${message}; queue: ${queueMessage}`
      console.error(`[scheduler-callback] ${input.task} ticket settlement unsettled: ${detail}`)
      defer(alertActive8CallbackSettlement(env, input, 'unsettled', detail))
      return { settlement: 'unsettled', error: detail }
    }
  }
}

/**
 * An open ticket nobody will settle (the queue refused it, or its last delivery failed and the message goes
 * to the DLQ, which has no consumer) goes to the operator through the scheduler-failure sender, once per
 * ticket and outcome. Never throws.
 */
export async function alertActive8CallbackSettlement(
  env: Bindings, input: Active8CallbackSettlement, outcome: 'unsettled' | 'dead_lettered', detail: string,
): Promise<void> {
  try {
    const { resolveReportDeliveryChannel } = await import('./reportDeliveryChannel')
    if (resolveReportDeliveryChannel(env) === 'not_sent:no_channel_configured') return
    const identity = input.schedulerTicketId ?? input.callbackRunId ?? 'no-ticket'
    const dedupKey = `cron:alert:active8-callback-settlement:${outcome}:${input.businessDate ?? 'no-date'}:${identity}`
    if (await env.KV.get(dedupKey)) return
    const { sendOperatorAlert } = await import('./operatorAlert')
    await sendOperatorAlert(env, [
      `Scheduler Fail: Active-8 ticket settlement ${outcome} (\`${input.task}\`)`,
      `Date: ${input.businessDate ?? '-'}`,
      `Callback: ${input.status} run_id=${input.callbackRunId ?? '-'}`,
      `Ticket: ${input.schedulerTicketId ?? '-'} run=${input.schedulerRunId ?? '-'} stays open`,
      `Error: \`${detail.slice(0, 300)}\``,
    ].join('\n'))
    await env.KV.put(dedupKey, '1', { expirationTtl: 86400 })
  } catch (error) {
    console.error('[scheduler-callback] active8 settlement alert failed:', error)
  }
}

/** Queue consumer: a failure throws, so the message is redelivered (max_retries, then DLQ). */
export async function processActive8CallbackSettlement(msg: UpdateQueueMsg, env: Bindings): Promise<void> {
  const input = msg.active8CallbackSettlement
  if (!input || !TASKS.has(input.task) || !STATUSES.has(input.status) || typeof input.summary !== 'string'
    || Boolean(input.schedulerTicketId) !== Boolean(input.schedulerRunId)) {
    throw new Error('active8_callback_settlement_payload_invalid')
  }
  await settleActive8CallbackTickets(env, input)
}

/**
 * Queue failure hook (index.ts): the delivery that exhausts the update queue's max_retries sends the message
 * to the DLQ, so this is the last point the open ticket can be reported.
 */
export async function recordActive8CallbackSettlementFailure(
  env: Bindings, msg: UpdateQueueMsg, error: unknown, attempts: number,
): Promise<void> {
  if (msg.type !== 'active8_callback_settlement' || !msg.active8CallbackSettlement) return
  const { INDICATOR_QUEUE_MAX_DELIVERY_ATTEMPTS } = await import('./indicatorQueueRecovery')
  if (attempts < INDICATOR_QUEUE_MAX_DELIVERY_ATTEMPTS) return
  const message = error instanceof Error ? error.message : String(error)
  await alertActive8CallbackSettlement(env, msg.active8CallbackSettlement, 'dead_lettered',
    `${message}; attempts=${attempts}`)
}
