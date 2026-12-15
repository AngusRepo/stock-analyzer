// Producer selection, dispatch.json reconciliation, and Colab post-authorization
// continuation budget for Active-8 monthly OOF / full-fit lifecycles (board#714 / #663-C4b).
//
// Controller / C7 alignment contract:
// - Producer selector fields (fail-closed, exact enum): "modal" | "colab"
//   - Trigger / Controller request fields: `oof_producer`, `full_fit_producer`
//     (trigger also accepts optional shorthand `producer` when specific fields are omitted)
//   - Controller response / callback metadata fields (`dispatch.json` truth):
//     `oof_producer`, `full_fit_producer` (also reads `producer`, `dispatch.*`, `full_fit_dispatch.*`)
// - Authorization timestamp fields (ISO-8601 UTC with timezone, e.g. "2026-12-17T02:00:00Z"):
//   - Primary canonical field: `authorized_at`
//   - Supported alias: `external_authorized_at`
//   - Nested fallback locations: `external_heartbeat.{authorized_at,external_authorized_at}`,
//     `dispatch.{authorized_at,external_authorized_at}`,
//     `full_fit_dispatch.{authorized_at,external_authorized_at}`
// - Colab continuation cap (Wei 2026-12-15 AQ decisions):
//   - Waiting before Wei authorization (`authorized_at` absent/null) does NOT burn the 36h compute budget,
//     and is bounded by a 7-day wall-clock timer from ticket `accepted_at` (never by attempt count,
//     since controller-facing attempts are clamped to <= 63).
//   - Starting on Day 1 (>= 24h from `accepted_at`) while still awaiting authorization, the Worker sends
//     at most one operator reminder every 24h (tracked via `metadata_json.last_auth_reminder_at`).
//   - If still unauthorized after 7 days, continuation stops cleanly (ticket settled to `error`, 0 enqueues)
//     and alerts Wei to re-trigger.
//   - Once `authorized_at` is present, latest-wins semantics apply: re-authorizing on resume or full-fit
//     resets the 36h window from the newest valid `authorized_at`; wall-clock elapsed time strictly > 36h
//     terminates continuation with explicit `active8_oof_colab_post_auth_timeout_36h:...` error.
//   - S4 (SA ruling per Wei 2026-12-15 decision): full-fit TOTP is a new authorization under latest-wins,
//     so 36h restarts from that new valid full-fit `authorized_at`. Waiting for full-fit TOTP after OOF
//     authorization does NOT pause or separately reset the OOF 36h clock: if >36h elapses after OOF
//     `authorized_at` without a new full-fit `authorized_at`, the ticket times out as error; if a new
//     valid full-fit `authorized_at` arrives within 36h, the 36h window restarts from that new timestamp.
//   - S3 (future-timestamp guard): any `authorized_at` strictly later than `now + 5 minutes`
//     (`ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS`) is rejected with a warning
//     (`future_authorized_at_rejected`), never persisted, and never shifts the 36h window forward
//     (preserving any prior valid `authorized_at` or remaining in `awaiting_authorization`).
// - Modal continuation cap remains unchanged at 64 x 30 min (`ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS`).

export type Active8OofProducer = 'modal' | 'colab'

export const ACTIVE8_OOF_VALID_PRODUCERS = ['modal', 'colab'] as const

export const ACTIVE8_OOF_COLAB_POST_AUTH_CAP_HOURS = 36
export const ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS = ACTIVE8_OOF_COLAB_POST_AUTH_CAP_HOURS * 60 * 60 * 1000

export const ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_DAYS = 7
export const ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS = ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_DAYS * 24 * 60 * 60 * 1000

export const ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_HOURS = 24
export const ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS =
  ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_HOURS * 60 * 60 * 1000

export const ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS = 5 * 60 * 1000

export interface FutureAuthorizedAtRejection {
  fieldName: string
  authorizedAt: string
  skewMs: number
  reason: string
}

export const ACTIVE8_OOF_AUTHORIZED_AT_FIELDS = ['authorized_at', 'external_authorized_at'] as const

const ISO_UTC_TIMESTAMP_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/i
const SQLITE_UTC_TIMESTAMP_RE = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:\.\d+)?$/

function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null
}

export function parseActive8OofProducer(raw: unknown, fieldName = 'producer'): Active8OofProducer {
  if (typeof raw !== 'string') {
    throw new Error(`active8_oof_producer_invalid:${fieldName}:${String(raw)}`)
  }
  const normalized = raw.trim().toLowerCase()
  if (normalized !== 'modal' && normalized !== 'colab') {
    throw new Error(`active8_oof_producer_invalid:${fieldName}:${raw}`)
  }
  return normalized
}

export function parseOptionalActive8OofProducer(
  raw: unknown,
  fieldName = 'producer',
): Active8OofProducer | undefined {
  if (raw === undefined || raw === null) return undefined
  return parseActive8OofProducer(raw, fieldName)
}

export function isColabProducerSelection(selection: {
  oofProducer?: Active8OofProducer
  fullFitProducer?: Active8OofProducer
}): boolean {
  return selection.oofProducer === 'colab' || selection.fullFitProducer === 'colab'
}

export function assertActive8OofProducerCadenceAllowed(
  cadence: 'daily' | 'weekly' | 'monthly',
  selection: { oofProducer?: Active8OofProducer; fullFitProducer?: Active8OofProducer },
): void {
  if (isColabProducerSelection(selection) && cadence !== 'monthly') {
    throw new Error(`active8_oof_producer_colab_requires_monthly:${cadence}`)
  }
}

export function parseActive8TriggerProducers(input: {
  cadence: 'daily' | 'weekly' | 'monthly'
  query: Record<string, string | undefined>
  body?: Record<string, unknown> | null
}): { oofProducer?: Active8OofProducer; fullFitProducer?: Active8OofProducer } {
  const resolveField = (key: 'producer' | 'oof_producer' | 'full_fit_producer'): Active8OofProducer | undefined => {
    const hasQuery = input.query[key] !== undefined
    const hasBody = input.body != null && Object.prototype.hasOwnProperty.call(input.body, key) && input.body[key] !== undefined && input.body[key] !== null
    const qVal = hasQuery ? parseActive8OofProducer(input.query[key], key) : undefined
    const bVal = hasBody ? parseActive8OofProducer(input.body![key], key) : undefined
    if (qVal !== undefined && bVal !== undefined && qVal !== bVal) {
      throw new Error(`active8_oof_producer_conflict:${key}:query=${qVal}:body=${bVal}`)
    }
    return qVal ?? bVal
  }

  const shorthand = resolveField('producer')
  const explicitOof = resolveField('oof_producer')
  const explicitFullFit = resolveField('full_fit_producer')

  const oofProducer = explicitOof ?? shorthand
  const fullFitProducer = explicitFullFit ?? shorthand

  assertActive8OofProducerCadenceAllowed(input.cadence, { oofProducer, fullFitProducer })
  return { oofProducer, fullFitProducer }
}

export function parseAuthorizedAtIsoUtc(
  raw: unknown,
  fieldName = 'authorized_at',
  options?: {
    nowMs?: number
    allowFuture?: boolean
    onFutureRejected?: (info: FutureAuthorizedAtRejection) => void
  },
): string | null {
  if (raw === undefined || raw === null) return null
  if (typeof raw !== 'string') {
    throw new Error(`active8_oof_colab_authorized_at_invalid:${fieldName}`)
  }
  const trimmed = raw.trim()
  if (!trimmed) return null
  if (!ISO_UTC_TIMESTAMP_RE.test(trimmed)) {
    throw new Error(`active8_oof_colab_authorized_at_invalid:${fieldName}:${trimmed}`)
  }
  const parsedMs = Date.parse(trimmed)
  if (!Number.isFinite(parsedMs)) {
    throw new Error(`active8_oof_colab_authorized_at_invalid:${fieldName}:${trimmed}`)
  }
  const normalizedIso = new Date(parsedMs).toISOString()
  if (options?.allowFuture !== true) {
    const nowMs = options?.nowMs ?? Date.now()
    const futureSkewMs = parsedMs - nowMs
    if (futureSkewMs > ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS) {
      const skewMs = Math.round(futureSkewMs)
      const reason = `future_authorized_at_rejected:${fieldName}=${normalizedIso}:skew_ms=${skewMs}`
      console.warn('[active8-colab] future_authorized_at_rejected', {
        fieldName,
        authorizedAt: normalizedIso,
        now: new Date(nowMs).toISOString(),
        skewMs,
        maxFutureSkewMs: ACTIVE8_OOF_COLAB_AUTHORIZED_AT_MAX_FUTURE_SKEW_MS,
      })
      options?.onFutureRejected?.({
        fieldName,
        authorizedAt: normalizedIso,
        skewMs,
        reason,
      })
      return null
    }
  }
  return normalizedIso
}

export function parseAcceptedAtUtc(
  raw: unknown,
  fieldName = 'accepted_at',
): { iso: string; ms: number } | null {
  if (raw === undefined || raw === null) return null
  if (typeof raw !== 'string') {
    throw new Error(`active8_oof_colab_pre_auth_accepted_at_invalid:${fieldName}`)
  }
  const trimmed = raw.trim()
  if (!trimmed) return null
  let normalizedInput: string
  if (ISO_UTC_TIMESTAMP_RE.test(trimmed)) {
    normalizedInput = trimmed
  } else if (SQLITE_UTC_TIMESTAMP_RE.test(trimmed)) {
    normalizedInput = `${trimmed.replace(' ', 'T')}Z`
  } else {
    throw new Error(`active8_oof_colab_pre_auth_accepted_at_invalid:${fieldName}:${trimmed}`)
  }
  const parsedMs = Date.parse(normalizedInput)
  if (!Number.isFinite(parsedMs)) {
    throw new Error(`active8_oof_colab_pre_auth_accepted_at_invalid:${fieldName}:${trimmed}`)
  }
  return { iso: new Date(parsedMs).toISOString(), ms: parsedMs }
}

export function latestAuthorizedAtWithNow(
  values: Array<unknown>,
  nowMs?: number,
): string | null {
  let latestMs: number | null = null
  let latestIso: string | null = null
  for (const value of values) {
    const parsed = parseAuthorizedAtIsoUtc(value, 'authorized_at', { nowMs })
    if (!parsed) continue
    const ms = Date.parse(parsed)
    if (latestMs === null || ms > latestMs) {
      latestMs = ms
      latestIso = parsed
    }
  }
  return latestIso
}

export function latestAuthorizedAt(...values: Array<unknown>): string | null {
  return latestAuthorizedAtWithNow(values)
}

export function extractAuthorizedAtFromPayload(
  payload: Record<string, unknown> | null | undefined,
  options?: {
    nowMs?: number
    onFutureRejected?: (info: FutureAuthorizedAtRejection) => void
  },
): string | null {
  const root = asRecord(payload)
  if (!root) return null
  const heartbeat = asRecord(root.external_heartbeat)
  const dispatch = asRecord(root.dispatch)
  const fullFit = asRecord(root.full_fit_dispatch)

  const candidates: Array<[string, unknown]> = [
    ['authorized_at', root.authorized_at],
    ['external_authorized_at', root.external_authorized_at],
    ['external_heartbeat.authorized_at', heartbeat?.authorized_at],
    ['external_heartbeat.external_authorized_at', heartbeat?.external_authorized_at],
    ['dispatch.authorized_at', dispatch?.authorized_at],
    ['dispatch.external_authorized_at', dispatch?.external_authorized_at],
    ['full_fit_dispatch.authorized_at', fullFit?.authorized_at],
    ['full_fit_dispatch.external_authorized_at', fullFit?.external_authorized_at],
  ]

  let latestMs: number | null = null
  let latestIso: string | null = null
  for (const [field, raw] of candidates) {
    const parsed = parseAuthorizedAtIsoUtc(raw, field, {
      nowMs: options?.nowMs,
      onFutureRejected: options?.onFutureRejected,
    })
    if (!parsed) continue
    const ms = Date.parse(parsed)
    if (latestMs === null || ms > latestMs) {
      latestMs = ms
      latestIso = parsed
    }
  }
  return latestIso
}

export function hasExclusiveColabSignal(
  payload: Record<string, unknown> | null | undefined,
): boolean {
  const root = asRecord(payload)
  if (!root) return false
  const dispatch = asRecord(root.dispatch)
  const fullFit = asRecord(root.full_fit_dispatch)
  const fullFitDispatch = asRecord(fullFit?.dispatch)
  const fullFitOrch = asRecord(fullFitDispatch?.orchestrator_result)

  const dispatchStatus = String(root.dispatch_status ?? dispatch?.status ?? '').trim().toLowerCase()
  if (dispatchStatus === 'external_requested' || dispatchStatus === 'external_abandoned') {
    return true
  }
  for (const reasonField of [root.reason, root.dependency_retry_reason, fullFit?.reason]) {
    if (typeof reasonField === 'string' && reasonField.trim().toLowerCase().startsWith('external_')) {
      return true
    }
  }
  if (root.external_runner_stale === true || fullFit?.external_runner_stale === true) {
    return true
  }
  if (root.external_heartbeat != null || fullFit?.external_heartbeat != null) {
    return true
  }
  for (const authField of [
    root.authorized_at,
    root.external_authorized_at,
    dispatch?.authorized_at,
    dispatch?.external_authorized_at,
    fullFit?.authorized_at,
    fullFit?.external_authorized_at,
  ]) {
    if (typeof authField === 'string' && authField.trim().length > 0) {
      return true
    }
  }
  for (const producerField of [
    root.oof_producer,
    root.full_fit_producer,
    root.producer,
    dispatch?.oof_producer,
    dispatch?.full_fit_producer,
    dispatch?.producer,
    fullFit?.full_fit_producer,
    fullFit?.producer,
    fullFitOrch?.producer,
  ]) {
    if (typeof producerField === 'string' && producerField.trim().toLowerCase() === 'colab') {
      return true
    }
  }
  return false
}

export function extractActive8OofProducersFromPayload(
  payload: Record<string, unknown> | null | undefined,
): {
  oofProducer?: Active8OofProducer
  fullFitProducer?: Active8OofProducer
  hasExclusiveColabSignal: boolean
  hasDispatchPayload: boolean
} {
  const root = asRecord(payload)
  if (!root) {
    return { hasExclusiveColabSignal: false, hasDispatchPayload: false }
  }
  const dispatch = asRecord(root.dispatch)
  const fullFit = asRecord(root.full_fit_dispatch)
  const fullFitDispatch = asRecord(fullFit?.dispatch)
  const fullFitOrch = asRecord(fullFitDispatch?.orchestrator_result)

  const resolveConsistent = (
    groupName: string,
    entries: Array<[string, unknown]>,
  ): Active8OofProducer | undefined => {
    let resolved: Active8OofProducer | undefined
    let resolvedFrom = ''
    for (const [field, raw] of entries) {
      const value = parseOptionalActive8OofProducer(raw, field)
      if (value === undefined) continue
      if (resolved !== undefined && resolved !== value) {
        throw new Error(
          `active8_oof_producer_mismatch:${groupName}:${resolvedFrom}=${resolved}:${field}=${value}`,
        )
      }
      resolved = value
      resolvedFrom = field
    }
    return resolved
  }

  const oofProducer = resolveConsistent('oof_producer', [
    ['oof_producer', root.oof_producer],
    ['dispatch.oof_producer', dispatch?.oof_producer],
    ['producer', root.producer],
    ['dispatch.producer', dispatch?.producer],
  ])

  const fullFitProducer = resolveConsistent('full_fit_producer', [
    ['full_fit_producer', root.full_fit_producer],
    ['dispatch.full_fit_producer', dispatch?.full_fit_producer],
    ['full_fit_dispatch.full_fit_producer', fullFit?.full_fit_producer],
    ['full_fit_dispatch.producer', fullFit?.producer],
    ['full_fit_dispatch.dispatch.orchestrator_result.producer', fullFitOrch?.producer],
  ])

  return {
    oofProducer,
    fullFitProducer,
    hasExclusiveColabSignal: hasExclusiveColabSignal(root),
    hasDispatchPayload: dispatch !== null,
  }
}

export function reconcileActive8OofProducers(input: {
  cadence: 'daily' | 'weekly' | 'monthly'
  expectedOofProducer?: Active8OofProducer
  expectedFullFitProducer?: Active8OofProducer
  payload: Record<string, unknown> | null | undefined
  requireProducerWhenColab: boolean
  expectModalWhenUnset: boolean
}): {
  oofProducer?: Active8OofProducer
  fullFitProducer?: Active8OofProducer
  isColab: boolean
} {
  const extracted = extractActive8OofProducersFromPayload(input.payload)
  const expectedOof = input.expectedOofProducer
  const expectedFullFit = input.expectedFullFitProducer
  const actualOof = extracted.oofProducer
  const actualFullFit = extracted.fullFitProducer

  if (expectedOof !== undefined && actualOof !== undefined && expectedOof !== actualOof) {
    throw new Error(`active8_oof_producer_mismatch:oof_producer:expected=${expectedOof}:actual=${actualOof}`)
  }
  if (expectedFullFit !== undefined && actualFullFit !== undefined && expectedFullFit !== actualFullFit) {
    throw new Error(`active8_oof_producer_mismatch:full_fit_producer:expected=${expectedFullFit}:actual=${actualFullFit}`)
  }

  if (
    input.expectModalWhenUnset
    && expectedOof === undefined
    && expectedFullFit === undefined
    && (actualOof === 'colab' || actualFullFit === 'colab' || extracted.hasExclusiveColabSignal)
  ) {
    throw new Error(
      `active8_oof_producer_mismatch:expected=modal:actual=${actualOof ?? actualFullFit ?? 'colab'}`,
    )
  }

  const isColab = (
    expectedOof === 'colab'
    || expectedFullFit === 'colab'
    || actualOof === 'colab'
    || actualFullFit === 'colab'
    || extracted.hasExclusiveColabSignal
  )

  if (isColab) {
    assertActive8OofProducerCadenceAllowed(input.cadence, {
      oofProducer: actualOof ?? expectedOof ?? 'colab',
      fullFitProducer: actualFullFit ?? expectedFullFit,
    })
  }

  if (isColab && (input.requireProducerWhenColab || extracted.hasExclusiveColabSignal || extracted.hasDispatchPayload)) {
    if (actualOof === undefined && actualFullFit === undefined) {
      throw new Error('active8_oof_producer_missing:dispatch_truth_required')
    }
    if (expectedOof === 'colab' && actualOof === undefined) {
      throw new Error('active8_oof_producer_missing:oof_producer')
    }
    if (expectedFullFit === 'colab' && actualFullFit === undefined) {
      throw new Error('active8_oof_producer_missing:full_fit_producer')
    }
  }

  const oofProducer = actualOof ?? expectedOof
  const fullFitProducer = actualFullFit ?? expectedFullFit
  assertActive8OofProducerCadenceAllowed(input.cadence, { oofProducer, fullFitProducer })

  return {
    oofProducer,
    fullFitProducer,
    isColab,
  }
}

export interface ColabContinuationBudgetDecision {
  allowed: boolean
  phase: 'awaiting_authorization' | 'post_authorization' | 'rejected'
  reason?: string
  authorizedAt: string | null
  acceptedAt: string | null
  elapsedMs: number | null
  remainingMs: number | null
  preAuthReminderDue: boolean
  preAuthTimedOut: boolean
}

/**
 * Evaluate Colab continuation budget for Active-8 monthly runs.
 *
 * Policy contract (Wei 2026-12-15 AQ + SA S3/S4 rulings):
 * - Pre-authorization (`authorizedAt` absent/rejected as future): bounded by 7 days wall-clock
 *   from ticket `accepted_at` (inclusive at exact 7d, rejected at 7d + 1ms), with daily reminders
 *   starting at >= 24h.
 * - Post-authorization (`authorizedAt` valid and `<= now + 5m`): bounded by 36 hours wall-clock
 *   from the latest valid `authorized_at` (inclusive at exact 36h, rejected at 36h + 1ms).
 * - S4 (full-fit TOTP): full-fit TOTP is a new authorization under latest-wins, restarting the
 *   36h window from that new valid `authorized_at`. Waiting for full-fit TOTP after OOF
 *   authorization does NOT pause the OOF 36h timer; if >36h elapses after OOF `authorized_at`
 *   before full-fit TOTP is provided, the run times out normally.
 * - S3 (future-timestamp guard): any `authorized_at` strictly later than `now + 5m` is rejected
 *   (`future_authorized_at_rejected`), logged, and never starts or shifts the 36h window.
 */
export function evaluateColabContinuationBudget(input: {
  authorizedAt: string | null | undefined
  acceptedAt?: string | null | undefined
  lastAuthReminderAt?: string | null | undefined
  nowMs?: number
  attempt: number
}): ColabContinuationBudgetDecision {
  if (!Number.isInteger(input.attempt) || input.attempt < 1) {
    return {
      allowed: false,
      phase: 'rejected',
      reason: `active8_oof_colab_attempt_invalid:${input.attempt}`,
      authorizedAt: null,
      acceptedAt: null,
      elapsedMs: null,
      remainingMs: null,
      preAuthReminderDue: false,
      preAuthTimedOut: false,
    }
  }
  const nowMs = input.nowMs ?? Date.now()
  let futureRejectedReason: string | undefined
  const normalizedAuth = parseAuthorizedAtIsoUtc(input.authorizedAt, 'authorized_at', {
    nowMs,
    onFutureRejected: (info) => {
      futureRejectedReason = info.reason
    },
  })
  if (!normalizedAuth) {
    if (futureRejectedReason && (input.acceptedAt === undefined || input.acceptedAt === null)) {
      return {
        allowed: false,
        phase: 'rejected',
        reason: `active8_oof_colab_${futureRejectedReason}`,
        authorizedAt: null,
        acceptedAt: null,
        elapsedMs: null,
        remainingMs: 0,
        preAuthReminderDue: false,
        preAuthTimedOut: false,
      }
    }
    let parsedAccepted: { iso: string; ms: number } | null
    try {
      parsedAccepted = parseAcceptedAtUtc(input.acceptedAt, 'accepted_at')
    } catch (error) {
      return {
        allowed: false,
        phase: 'rejected',
        reason: error instanceof Error ? error.message : 'active8_oof_colab_pre_auth_accepted_at_invalid',
        authorizedAt: null,
        acceptedAt: null,
        elapsedMs: null,
        remainingMs: 0,
        preAuthReminderDue: false,
        preAuthTimedOut: false,
      }
    }
    if (!parsedAccepted) {
      return {
        allowed: false,
        phase: 'rejected',
        reason: 'active8_oof_colab_pre_auth_accepted_at_missing',
        authorizedAt: null,
        acceptedAt: null,
        elapsedMs: null,
        remainingMs: 0,
        preAuthReminderDue: false,
        preAuthTimedOut: false,
      }
    }
    const elapsedPreAuthMs = nowMs - parsedAccepted.ms
    if (elapsedPreAuthMs > ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS) {
      return {
        allowed: false,
        phase: 'rejected',
        reason: `active8_oof_colab_pre_auth_timeout_7d:accepted_at=${parsedAccepted.iso}:elapsed_ms=${Math.round(elapsedPreAuthMs)}`,
        authorizedAt: null,
        acceptedAt: parsedAccepted.iso,
        elapsedMs: elapsedPreAuthMs,
        remainingMs: 0,
        preAuthReminderDue: false,
        preAuthTimedOut: true,
      }
    }
    const normalizedLastReminder = parseAuthorizedAtIsoUtc(
      input.lastAuthReminderAt,
      'last_auth_reminder_at',
      { allowFuture: true },
    )
    const elapsedSinceReminderMs = normalizedLastReminder
      ? nowMs - Date.parse(normalizedLastReminder)
      : null
    const preAuthReminderDue = (
      elapsedPreAuthMs >= ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS
      && (
        elapsedSinceReminderMs === null
        || elapsedSinceReminderMs >= ACTIVE8_OOF_COLAB_PRE_AUTH_REMINDER_INTERVAL_MS
      )
    )
    return {
      allowed: true,
      phase: 'awaiting_authorization',
      ...(futureRejectedReason ? { reason: futureRejectedReason } : {}),
      authorizedAt: null,
      acceptedAt: parsedAccepted.iso,
      elapsedMs: elapsedPreAuthMs,
      remainingMs: ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_MS - Math.max(0, elapsedPreAuthMs),
      preAuthReminderDue,
      preAuthTimedOut: false,
    }
  }

  let parsedAcceptedIso: string | null = null
  try {
    parsedAcceptedIso = parseAcceptedAtUtc(input.acceptedAt, 'accepted_at')?.iso ?? null
  } catch {
    parsedAcceptedIso = null
  }
  const elapsedMs = nowMs - Date.parse(normalizedAuth)
  if (elapsedMs > ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS) {
    return {
      allowed: false,
      phase: 'rejected',
      reason: `active8_oof_colab_post_auth_timeout_36h:authorized_at=${normalizedAuth}:elapsed_ms=${Math.round(elapsedMs)}`,
      authorizedAt: normalizedAuth,
      acceptedAt: parsedAcceptedIso,
      elapsedMs,
      remainingMs: 0,
      preAuthReminderDue: false,
      preAuthTimedOut: false,
    }
  }
  return {
    allowed: true,
    phase: 'post_authorization',
    authorizedAt: normalizedAuth,
    acceptedAt: parsedAcceptedIso,
    elapsedMs,
    remainingMs: ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS - Math.max(0, elapsedMs),
    preAuthReminderDue: false,
    preAuthTimedOut: false,
  }
}

export function formatColabPreAuthReminderMessage(input: {
  cohortId?: string | null
  ticketId?: string | null
  runDate?: string | null
  acceptedAt: string
  elapsedMs: number
  remainingMs: number
}): string {
  const waitedDays = (Math.max(0, input.elapsedMs) / (24 * 60 * 60 * 1000)).toFixed(1)
  const remainingHours = Math.max(0, Math.ceil(input.remainingMs / (60 * 60 * 1000)))
  const remainingDays = (Math.max(0, input.remainingMs) / (24 * 60 * 60 * 1000)).toFixed(1)
  return [
    `Active-8 月訓（Colab）尚未完成授權提醒：已等待 ${waitedDays} 天，剩餘約 ${remainingDays} 天（${remainingHours}h，上限 ${ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_DAYS} 天）。請完成 Colab 授權以開始運算。`,
    `cohort=${input.cohortId || '-'} ticket=${input.ticketId || '-'} run_date=${input.runDate || '-'} accepted_at=${input.acceptedAt}`,
  ].join('\n')
}

export function formatColabPreAuthTimeoutMessage(input: {
  cohortId?: string | null
  ticketId?: string | null
  runDate?: string | null
  acceptedAt: string
  elapsedMs: number
}): string {
  const waitedDays = (Math.max(0, input.elapsedMs) / (24 * 60 * 60 * 1000)).toFixed(1)
  return [
    `Active-8 月訓（Colab）等待授權已超過 ${ACTIVE8_OOF_COLAB_PRE_AUTH_CAP_DAYS} 天（已等待 ${waitedDays} 天），已停止輪詢並將 ticket 結案為 error。如需執行請重新 trigger。`,
    `cohort=${input.cohortId || '-'} ticket=${input.ticketId || '-'} run_date=${input.runDate || '-'} accepted_at=${input.acceptedAt}`,
  ].join('\n')
}

export function parseTicketProducerMetadata(
  metadataJson: string | null | undefined,
  options?: { nowMs?: number },
): {
  oofProducer?: Active8OofProducer
  fullFitProducer?: Active8OofProducer
  authorizedAt: string | null
  lastAuthReminderAt: string | null
  reauthorizedCount: number
} {
  if (!metadataJson || !metadataJson.trim()) {
    return { authorizedAt: null, lastAuthReminderAt: null, reauthorizedCount: 0 }
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(metadataJson)
  } catch {
    throw new Error('active8_oof_ticket_metadata_corrupt')
  }
  const rec = asRecord(parsed)
  if (!rec) return { authorizedAt: null, lastAuthReminderAt: null, reauthorizedCount: 0 }
  const oofProducer = parseOptionalActive8OofProducer(rec.oof_producer, 'ticket.oof_producer')
  const fullFitProducer = parseOptionalActive8OofProducer(rec.full_fit_producer, 'ticket.full_fit_producer')
  const authorizedAt = latestAuthorizedAtWithNow(
    [rec.authorized_at, rec.external_authorized_at],
    options?.nowMs,
  )
  const lastAuthReminderAt = parseAuthorizedAtIsoUtc(
    rec.last_auth_reminder_at,
    'ticket.last_auth_reminder_at',
    { allowFuture: true },
  )
  const rawReauthCount = rec.reauthorized_count
  const reauthorizedCount = (
    typeof rawReauthCount === 'number'
    && Number.isInteger(rawReauthCount)
    && rawReauthCount >= 0
  )
    ? rawReauthCount
    : 0
  return { oofProducer, fullFitProducer, authorizedAt, lastAuthReminderAt, reauthorizedCount }
}

export function isActive8OofColabFailClosedError(reason: string): boolean {
  return (
    reason.startsWith('active8_oof_producer_')
    || reason.startsWith('active8_oof_colab_')
    || reason.startsWith('active8_oof_ticket_metadata_')
  )
}
