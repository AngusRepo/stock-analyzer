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
// - Colab continuation cap:
//   - Waiting before Wei authorization (`authorized_at` absent/null) does NOT burn the 36h compute budget
//     (bounded only by a 14-day pre-auth safety ceiling so forgotten runs cannot loop forever).
//   - Once `authorized_at` is present, wall-clock elapsed time strictly > 36 hours terminates
//     continuation with explicit `active8_oof_colab_post_auth_timeout_36h:...` error.
// - Modal continuation cap remains unchanged at 64 x 30 min (`ACTIVE8_OOF_CONTINUATION_MAX_ATTEMPTS`).

export type Active8OofProducer = 'modal' | 'colab'

export const ACTIVE8_OOF_VALID_PRODUCERS = ['modal', 'colab'] as const

export const ACTIVE8_OOF_COLAB_POST_AUTH_CAP_HOURS = 36
export const ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS = ACTIVE8_OOF_COLAB_POST_AUTH_CAP_HOURS * 60 * 60 * 1000

// 14 days at 30-minute polling intervals: keeps pre-auth waiting non-burning across weekends/holidays
// while preventing an abandoned un-authorized run from polling forever.
export const ACTIVE8_OOF_COLAB_PRE_AUTH_SAFETY_MAX_ATTEMPTS = 672

export const ACTIVE8_OOF_AUTHORIZED_AT_FIELDS = ['authorized_at', 'external_authorized_at'] as const

const ISO_UTC_TIMESTAMP_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/i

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

export function parseAuthorizedAtIsoUtc(raw: unknown, fieldName = 'authorized_at'): string | null {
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
  return new Date(parsedMs).toISOString()
}

export function earliestAuthorizedAt(...values: Array<unknown>): string | null {
  let earliestMs: number | null = null
  let earliestIso: string | null = null
  for (const value of values) {
    const parsed = parseAuthorizedAtIsoUtc(value)
    if (!parsed) continue
    const ms = Date.parse(parsed)
    if (earliestMs === null || ms < earliestMs) {
      earliestMs = ms
      earliestIso = parsed
    }
  }
  return earliestIso
}

export function extractAuthorizedAtFromPayload(
  payload: Record<string, unknown> | null | undefined,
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

  let earliestMs: number | null = null
  let earliestIso: string | null = null
  for (const [field, raw] of candidates) {
    const parsed = parseAuthorizedAtIsoUtc(raw, field)
    if (!parsed) continue
    const ms = Date.parse(parsed)
    if (earliestMs === null || ms < earliestMs) {
      earliestMs = ms
      earliestIso = parsed
    }
  }
  return earliestIso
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
  elapsedMs: number | null
  remainingMs: number | null
}

export function evaluateColabContinuationBudget(input: {
  authorizedAt: string | null | undefined
  nowMs?: number
  attempt: number
}): ColabContinuationBudgetDecision {
  if (!Number.isInteger(input.attempt) || input.attempt < 1) {
    return {
      allowed: false,
      phase: 'rejected',
      reason: `active8_oof_colab_attempt_invalid:${input.attempt}`,
      authorizedAt: null,
      elapsedMs: null,
      remainingMs: null,
    }
  }
  const normalizedAuth = parseAuthorizedAtIsoUtc(input.authorizedAt)
  if (!normalizedAuth) {
    if (input.attempt > ACTIVE8_OOF_COLAB_PRE_AUTH_SAFETY_MAX_ATTEMPTS) {
      return {
        allowed: false,
        phase: 'rejected',
        reason: `active8_oof_colab_pre_auth_safety_exhausted:attempt=${input.attempt}`,
        authorizedAt: null,
        elapsedMs: null,
        remainingMs: null,
      }
    }
    return {
      allowed: true,
      phase: 'awaiting_authorization',
      authorizedAt: null,
      elapsedMs: null,
      remainingMs: ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS,
    }
  }

  const nowMs = input.nowMs ?? Date.now()
  const elapsedMs = nowMs - Date.parse(normalizedAuth)
  if (elapsedMs > ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS) {
    return {
      allowed: false,
      phase: 'rejected',
      reason: `active8_oof_colab_post_auth_timeout_36h:authorized_at=${normalizedAuth}:elapsed_ms=${Math.round(elapsedMs)}`,
      authorizedAt: normalizedAuth,
      elapsedMs,
      remainingMs: 0,
    }
  }
  return {
    allowed: true,
    phase: 'post_authorization',
    authorizedAt: normalizedAuth,
    elapsedMs,
    remainingMs: ACTIVE8_OOF_COLAB_POST_AUTH_CAP_MS - Math.max(0, elapsedMs),
  }
}

export function parseTicketProducerMetadata(metadataJson: string | null | undefined): {
  oofProducer?: Active8OofProducer
  fullFitProducer?: Active8OofProducer
  authorizedAt: string | null
} {
  if (!metadataJson || !metadataJson.trim()) {
    return { authorizedAt: null }
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(metadataJson)
  } catch {
    throw new Error('active8_oof_ticket_metadata_corrupt')
  }
  const rec = asRecord(parsed)
  if (!rec) return { authorizedAt: null }
  const oofProducer = parseOptionalActive8OofProducer(rec.oof_producer, 'ticket.oof_producer')
  const fullFitProducer = parseOptionalActive8OofProducer(rec.full_fit_producer, 'ticket.full_fit_producer')
  const authorizedAt = earliestAuthorizedAt(rec.authorized_at, rec.external_authorized_at)
  return { oofProducer, fullFitProducer, authorizedAt }
}

export function isActive8OofColabFailClosedError(reason: string): boolean {
  return (
    reason.startsWith('active8_oof_producer_')
    || reason.startsWith('active8_oof_colab_')
    || reason.startsWith('active8_oof_ticket_metadata_')
  )
}
