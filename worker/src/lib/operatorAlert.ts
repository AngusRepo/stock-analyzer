/**
 * operatorAlert.ts - operator alerts over the #225 channel order (LINE -> Discord -> Email).
 *
 * Kept outside the native Paper bundle (notify.ts is a native identity input), so call sites can move
 * here without a re-pin. Unlike notify.ts sendOperatorNotification, a send here reports whether it
 * was delivered: a non-2xx answer (429 included), a transport error and a timeout are `not_sent`.
 * Without LINE secrets the sender posts the same Discord `{content}` webhook body the direct calls did.
 */
import type { Bindings } from '../types'
import { resolveReportDeliveryChannel, type ReportDeliveryEnv } from './reportDeliveryChannel'
import { sendEmailReport, sendLinePush, writeSystemLog } from './notify'
import { capturePaperNotification, paperExecutionDate, paperExecutionFetch } from './paperExecutionScope'
import { redactSchedulerRunText } from './schedulerRunLogger'
import { databaseForDataDomain } from './dataDomainRegistry'

export type OperatorAlertEnv = ReportDeliveryEnv & Partial<Bindings>
export type OperatorAlertDelivery = 'line' | 'discord' | 'email'
export type OperatorAlertResult =
  | OperatorAlertDelivery | 'not_sent:no_channel_configured' | 'not_sent:delivery_failed' | 'timeout'

export function operatorAlertDelivered(result: unknown): result is OperatorAlertDelivery {
  return result === 'line' || result === 'discord' || result === 'email'
}

/** Error class and code only: a transport error message may echo the webhook URL. */
function errorLabel(error: unknown): string {
  if (!(error instanceof Error)) return typeof error
  const code = (error as { code?: unknown }).code
  return typeof code === 'string' || typeof code === 'number' ? `${error.name}:${code}` : error.name
}

async function postDiscord(url: string, content: string, signal: AbortSignal): Promise<OperatorAlertResult> {
  if (capturePaperNotification('discord', content)) return 'discord'
  try {
    const res = await paperExecutionFetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ content }),
      signal,
    })
    if (!res.ok) {
      console.warn(`[OperatorAlert] discord HTTP ${res.status}`)
      return 'not_sent:delivery_failed'
    }
    return 'discord'
  } catch (error) {
    console.warn(`[OperatorAlert] discord failed: ${errorLabel(error)}`)
    return 'not_sent:delivery_failed'
  }
}

async function deliver(env: OperatorAlertEnv, message: string, signal: AbortSignal): Promise<OperatorAlertResult> {
  try {
    const channel = resolveReportDeliveryChannel(env)
    if (channel === 'line') {
      return await sendLinePush(env.LINE_CHANNEL_ACCESS_TOKEN, env.LINE_USER_ID, message) ? 'line' : 'not_sent:delivery_failed'
    }
    if (channel === 'discord') return await postDiscord(env.DISCORD_WEBHOOK_URL!, message, signal)
    if (channel === 'email') {
      // strict: a non-2xx Resend answer throws instead of being swallowed.
      await sendEmailReport(env.RESEND_API_KEY!, env.ADMIN_EMAIL!, 'StockVision notification', [{
        title: 'StockVision notification', description: message, timestamp: paperExecutionDate().toISOString(),
      }], true)
      return 'email'
    }
    return 'not_sent:no_channel_configured'
  } catch (error) {
    console.warn(`[OperatorAlert] send failed: ${errorLabel(error)}`)
    return 'not_sent:delivery_failed'
  }
}

/** Never throws; bounded so a slow channel never blocks the caller (a timed-out Discord post is aborted). */
export async function sendOperatorAlert(
  env: OperatorAlertEnv,
  message: string,
  timeoutMs = 5000,
): Promise<OperatorAlertResult> {
  const controller = new AbortController()
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    const text = redactSchedulerRunText(message, env)
    return await Promise.race([
      deliver(env, text, controller.signal),
      new Promise<'timeout'>((resolve) => {
        timer = setTimeout(() => { controller.abort(); resolve('timeout') }, timeoutMs)
      }),
    ])
  } catch (error) {
    console.warn(`[OperatorAlert] send failed: ${errorLabel(error)}`)
    return 'not_sent:delivery_failed'
  } finally {
    clearTimeout(timer)
  }
}

/**
 * An alert that reached no one is an ops system_logs warn (cron_name `operator-alert`), so OBS can
 * query it next to the event. console.warn is only the fallback when no ops database is bound.
 */
export async function recordOperatorAlertNotSent(
  env: OperatorAlertEnv, source: string, result: string, message: string,
): Promise<void> {
  const line = `operator alert not sent (${result}) source=${source}`
  let db: D1Database | null = null
  try {
    db = databaseForDataDomain(env as Pick<Bindings, 'DB'> & Partial<Bindings>, 'ops')
  } catch { /* no ops binding */ }
  if (!db || typeof (db as { prepare?: unknown }).prepare !== 'function') {
    console.warn(`[OperatorAlert] ${line}`)
    return
  }
  await writeSystemLog(db, 'warn', 'operator-alert', line,
    { source, result, message: redactSchedulerRunText(message, env).slice(0, 500) })
}

/**
 * For sites that used to write only an ops system_logs row. Never throws, so a channel failure
 * cannot fail the task that raised the alert; an undelivered alert is recorded (see above).
 */
export async function sendOperatorAlertBestEffort(
  env: OperatorAlertEnv,
  source: string,
  message: string,
): Promise<OperatorAlertResult> {
  // Mask first, then cut: a cut through a secret would leave a fragment the masking no longer
  // recognises. Discord rejects a webhook `content` over 2000 characters.
  let text: string
  try {
    text = redactSchedulerRunText(`[${source}] ${message}`, env).slice(0, 1900)
  } catch {
    text = `[${source}] alert text unavailable (masking failed)`
  }
  const result = await sendOperatorAlert(env, text)
  if (!operatorAlertDelivered(result)) {
    try { await recordOperatorAlertNotSent(env, source, result, text) } catch { /* never throws */ }
  }
  return result
}

// ---- once per event, with retry ----------------------------------------------------------------
// The site's own dedup key (one ops log per date and reason) is claimed before the send, so the
// delivery state lives in a separate KV marker `operator-alert:<key>`. The attempt is written to the
// marker (state failed, result pending) before the send, so a run cut off after the send and before
// the result is recorded (an outer timeout, the isolate ending) retries instead of losing the alert.
// A failed or timed-out send is retried by the site's next run, at most OPERATOR_ALERT_MAX_ATTEMPTS
// sends; delivered and channel-less are final. Without KV, or with a failed marker read, nothing is
// sent: every run would page. A timeout that did reach the channel can be sent once more.
// A site that just claimed its own dedup key (`newEvent`) starts a new event even if an older marker
// for the same key exists (the site's key expired, e.g. the scheduler's 24 h key); each claim carries
// an id and only the claim that owns the marker records its result.

/**
 * 14 days: a site that runs once a trading day (pointer changes after the close) needs five runs for
 * five attempts, which a long weekend or Lunar New Year stretches past a week. It also matches the
 * pointer lookback, past which a change is no longer re-read.
 */
export const OPERATOR_ALERT_MARKER_TTL_SECONDS = 14 * 86400
export const OPERATOR_ALERT_MAX_ATTEMPTS = 5

type MarkerKv = Pick<KVNamespace, 'get' | 'put'>
type MarkerState = 'sent' | 'no_channel' | 'failed' | 'gave_up'
type Marker = { state: MarkerState; attempts: number; result: string; claim?: string }
/** `attempt` is this send's number, already written to the marker with this `claim` id. */
export type OperatorAlertDue = { key: string; attempt: number; claim: string }
/** Due keys whose claim could not be written: not sent this run (a send without a claim can be lost). */
export type OperatorAlertClaims = { due: OperatorAlertDue[]; deferred: string[] }
export type OperatorAlertClaimEntry = { key: string; retryOnly?: boolean; newEvent?: boolean }

const markerKey = (key: string) => `operator-alert:${key}`

/** A bounded event key (`<source>:<sha256(text) first 32 hex>`) for events identified by free text. */
export async function operatorAlertEventKey(source: string, text: string): Promise<string> {
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text)))
  return `${source}:${Array.from(digest, (byte) => byte.toString(16).padStart(2, '0')).join('').slice(0, 32)}`
}

/**
 * KV takes one write per second per key (see monitoring/kvCache.ts), and the result is written to the
 * marker the claim wrote moments before: a failed write (429 included) is retried once after this delay.
 */
export const OPERATOR_ALERT_KV_RETRY_DELAY_MS = 1100
let kvRetryDelayMs = OPERATOR_ALERT_KV_RETRY_DELAY_MS
/** Tests only: shorten the KV write retry delay. */
export function setOperatorAlertKvRetryDelayMsForTest(ms: number = OPERATOR_ALERT_KV_RETRY_DELAY_MS): void {
  kvRetryDelayMs = ms
}

async function writeMarker(kv: MarkerKv, key: string, marker: Marker): Promise<boolean> {
  for (let attempt = 1; ; attempt++) {
    try {
      await kv.put(markerKey(key), JSON.stringify(marker), { expirationTtl: OPERATOR_ALERT_MARKER_TTL_SECONDS })
      return true
    } catch (error) {
      if (attempt >= 2) {
        console.warn(`[OperatorAlert] marker write failed: ${errorLabel(error)}`)
        return false
      }
      await new Promise((resolve) => setTimeout(resolve, kvRetryDelayMs))
    }
  }
}

/**
 * Keys whose alert is due, each claimed for this attempt. `retryOnly` (a run after the site already
 * claimed the event) sends only when an earlier send failed, so events claimed before this module
 * existed never page late. `newEvent` (the site just claimed its own key) is always due, as attempt 1.
 */
export async function claimOperatorAlertKeys(
  env: OperatorAlertEnv, entries: OperatorAlertClaimEntry[], kv: MarkerKv | undefined = env.KV,
): Promise<OperatorAlertClaims> {
  const due: OperatorAlertDue[] = []
  const deferred: string[] = []
  if (!kv) return { due, deferred }
  for (const entry of entries) {
    let marker: Marker | null
    try {
      const raw = await kv.get(markerKey(entry.key))
      marker = raw ? JSON.parse(String(raw)) as Marker : null
    } catch (error) {
      console.warn(`[OperatorAlert] marker read failed: ${errorLabel(error)}`)
      continue
    }
    const isDue = entry.newEvent
      || (marker ? marker.state === 'failed' && marker.attempts < OPERATOR_ALERT_MAX_ATTEMPTS : !entry.retryOnly)
    if (!isDue) continue
    const attempt = entry.newEvent ? 1 : (marker?.attempts ?? 0) + 1
    const claim = crypto.randomUUID()
    if (await writeMarker(kv, entry.key, { state: 'failed', attempts: attempt, result: 'pending', claim })) {
      due.push({ key: entry.key, attempt, claim })
    } else {
      deferred.push(entry.key)
    }
  }
  return { due, deferred }
}

export async function recordOperatorAlertResult(
  env: OperatorAlertEnv, due: OperatorAlertDue[], result: OperatorAlertResult, kv: MarkerKv | undefined = env.KV,
): Promise<void> {
  if (!kv) return
  for (const { key, attempt, claim } of due) {
    // A send that outlived its run (outer timeout) must not overwrite a later claim's marker.
    try {
      const raw = await kv.get(markerKey(key))
      const current = raw ? JSON.parse(String(raw)) as Marker : null
      if (current?.claim && current.claim !== claim) continue
    } catch { /* unreadable: write ours */ }
    const state: MarkerState = operatorAlertDelivered(result) ? 'sent'
      : result === 'not_sent:no_channel_configured' ? 'no_channel'
        : attempt >= OPERATOR_ALERT_MAX_ATTEMPTS ? 'gave_up' : 'failed'
    await writeMarker(kv, key, { state, attempts: attempt, result, claim })
  }
}

/**
 * One alert per event key (see above). 'skipped' when it is not due; 'not_sent:deferred' when its
 * claim could not be written (recorded like any undelivered alert). Never throws.
 */
export async function sendOperatorAlertOnce(
  env: OperatorAlertEnv, key: string, source: string, message: string,
  options: { retryOnly?: boolean; newEvent?: boolean; kv?: MarkerKv } = {},
): Promise<OperatorAlertResult | 'skipped' | 'not_sent:deferred'> {
  const kv = options.kv ?? env.KV
  const { due, deferred } = await claimOperatorAlertKeys(env, [{ key, retryOnly: options.retryOnly, newEvent: options.newEvent }], kv)
  if (deferred.length > 0) {
    try { await recordOperatorAlertNotSent(env, source, 'not_sent:deferred', `[${source}] ${message}`) } catch { /* never throws */ }
    return 'not_sent:deferred'
  }
  if (due.length === 0) return 'skipped'
  const result = await sendOperatorAlertBestEffort(env, source, message)
  await recordOperatorAlertResult(env, due, result, kv)
  return result
}
