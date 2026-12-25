import type { Bindings } from '../types'

// R17 Worker client: forwards admin pause/resume/state to the controller, which
// owns the durable chain. A lost ACK is reported as unknown, never as a stop or
// a resume, and the request is never retried here.
type Env = Pick<Bindings, 'ML_CONTROLLER_URL' | 'ML_CONTROLLER_SECRET' | 'LIVE_TRIAL_RESUME_WORKER_SECRET'>

export const TRIAL_RESUME_TIMESTAMP_HEADER = 'X-Trial-Resume-Timestamp'
export const TRIAL_RESUME_SIGNATURE_HEADER = 'X-Trial-Resume-Signature'
export const TRIAL_RESUME_ACTOR_HEADER = 'X-Trial-Resume-Actor'
const TRIAL_RESUME_SIGNATURE_DOMAIN = 'live-trial-resume-v2'
const FORMAL_RESUME_SIGNATURE_DOMAIN = 'live-formal-resume-v2'
const FORMAL_RESUME_BINDING_DOMAIN = 'live-formal-resume-binding-v2'

// F2 timeout invariants:
// - state / pause stay fast (5s; state performs ZERO broker calls).
// - trial-broker-check allows 10s (controller broker check = 8s).
// - resume / resume-trial allow 15s (strictly > controller 8s broker check + D1 write + Discord notify).
export const STATE_TIMEOUT_MS = 5_000
export const BROKER_CHECK_TIMEOUT_MS = 10_000
export const RESUME_TIMEOUT_MS = 15_000

export type ExecutionControlCommand =
  | { kind: 'state' }
  | { kind: 'trial-broker-check' }
  | { kind: 'ledger_status' }
  | { kind: 'pause'; request_id: string; actor: string; reason: string }
  | {
    kind: 'resume'; request_id: string; actor: string; reason: string
    approval_scope: string; approval_expires_at: string; gate_receipt_sha256: string
  }
  | {
    kind: 'resume-trial'; request_id: string; actor: string; reason: string
    use_deployed_authorization: true; confirmation_code: string
  }

const STATES = new Set(['live_submission_paused', 'live_submission_open'])
const SHA256 = /^[0-9a-f]{64}$/

function invalid(command: ExecutionControlCommand): boolean {
  if (command.kind === 'state' || command.kind === 'trial-broker-check' || command.kind === 'ledger_status') return false
  const bounded = (value: string, limit: number) => !value.trim() || value.length > limit
  if (bounded(command.request_id, 128) || bounded(command.actor, 160) || bounded(command.reason, 500)) return true
  if (command.kind === 'resume') {
    return bounded(command.approval_scope, 200) || bounded(command.approval_expires_at, 64)
      || !SHA256.test(command.gate_receipt_sha256)
  }
  if (command.kind === 'resume-trial') {
    return command.use_deployed_authorization !== true || bounded(command.confirmation_code, 128)
  }
  return false
}

async function sha256Hex(input: string): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(input))
  return Array.from(new Uint8Array(digest)).map((b) => b.toString(16).padStart(2, '0')).join('')
}

export async function formalResumeBindingCode(
  approvalScope: string,
  approvalExpiresAt: string,
  gateReceiptSha256: string,
): Promise<string> {
  const payload = `${FORMAL_RESUME_BINDING_DOMAIN}\n${approvalScope.trim()}\n${approvalExpiresAt.trim()}\n${gateReceiptSha256.trim().toLowerCase()}`
  return sha256Hex(payload)
}

async function signResumeWorkerRequest(
  domain: string,
  secret: string,
  requestId: string,
  bindingCode: string,
  actor: string,
  timestampSec: number = Math.floor(Date.now() / 1000),
): Promise<Record<string, string>> {
  const cleanActor = actor.trim()
  const keyBytes = new TextEncoder().encode(secret.trim())
  const ts = String(Math.floor(timestampSec))
  const msg = `${domain}\n${requestId.trim()}\n${bindingCode.trim()}\n${cleanActor}\n${ts}`
  const cryptoKey = await crypto.subtle.importKey(
    'raw',
    keyBytes,
    { name: 'HMAC', hash: 'SHA-256' },
    false,
    ['sign'],
  )
  const mac = await crypto.subtle.sign('HMAC', cryptoKey, new TextEncoder().encode(msg))
  const hex = Array.from(new Uint8Array(mac)).map((b) => b.toString(16).padStart(2, '0')).join('')
  return {
    [TRIAL_RESUME_TIMESTAMP_HEADER]: ts,
    [TRIAL_RESUME_SIGNATURE_HEADER]: hex,
    [TRIAL_RESUME_ACTOR_HEADER]: cleanActor,
  }
}

export async function signTrialResumeWorkerRequest(
  secret: string,
  requestId: string,
  confirmationCode: string,
  actor: string,
  timestampSec: number = Math.floor(Date.now() / 1000),
): Promise<Record<string, string>> {
  return signResumeWorkerRequest(
    TRIAL_RESUME_SIGNATURE_DOMAIN,
    secret,
    requestId,
    confirmationCode,
    actor,
    timestampSec,
  )
}

export async function signFormalResumeWorkerRequest(
  secret: string,
  requestId: string,
  approvalScope: string,
  approvalExpiresAt: string,
  gateReceiptSha256: string,
  actor: string,
  timestampSec: number = Math.floor(Date.now() / 1000),
): Promise<Record<string, string>> {
  const binding = await formalResumeBindingCode(approvalScope, approvalExpiresAt, gateReceiptSha256)
  return signResumeWorkerRequest(
    FORMAL_RESUME_SIGNATURE_DOMAIN,
    secret,
    requestId,
    binding,
    actor,
    timestampSec,
  )
}

export async function executionSubmissionControl(
  env: Env,
  command: ExecutionControlCommand,
  fetchFn: typeof fetch = fetch,
): Promise<Record<string, unknown>> {
  const base = env.ML_CONTROLLER_URL?.trim().replace(/\/$/, '')
  const token = env.ML_CONTROLLER_SECRET?.trim()
  if (!base || !token) {
    if (command.kind === 'trial-broker-check') {
      return {
        status: 'error',
        ok: false,
        reason: 'execution_control_config_incomplete',
        message: '券商讀不到：Controller 設定未完成。',
      }
    }
    return { status: 'blocked', reason: 'execution_control_config_incomplete' }
  }
  if (invalid(command)) return { status: 'blocked', reason: 'execution_control_request_invalid' }

  const headers: Record<string, string> = {
    'X-Controller-Token': token,
    'Content-Type': 'application/json',
  }
  if (command.kind === 'resume-trial' || command.kind === 'resume') {
    const workerSecret = env.LIVE_TRIAL_RESUME_WORKER_SECRET?.trim()
    if (!workerSecret) {
      return { status: 'blocked', reason: 'live_trial_resume_worker_secret_missing' }
    }
    if (workerSecret === token) {
      return { status: 'blocked', reason: 'live_trial_resume_worker_secret_must_be_distinct' }
    }
    const sigHeaders = command.kind === 'resume-trial'
      ? await signTrialResumeWorkerRequest(
        workerSecret,
        command.request_id,
        command.confirmation_code,
        command.actor,
      )
      : await signFormalResumeWorkerRequest(
        workerSecret,
        command.request_id,
        command.approval_scope,
        command.approval_expires_at,
        command.gate_receipt_sha256,
        command.actor,
      )
    Object.assign(headers, sigHeaders)
  }

  const { kind, ...body } = command
  const isGet = kind === 'state' || kind === 'trial-broker-check' || kind === 'ledger_status'
  const path = kind === 'state'
    ? 'submission-state'
    : kind === 'trial-broker-check'
      ? 'trial-broker-check'
      : kind === 'ledger_status'
        ? 'live-ledger-status'
        : kind === 'pause'
          ? 'return-to-paper'
          : kind === 'resume-trial'
            ? 'resume-trial'
            : 'resume'
  const timeoutMs = kind === 'trial-broker-check'
    ? BROKER_CHECK_TIMEOUT_MS
    : (kind === 'resume' || kind === 'resume-trial')
      ? RESUME_TIMEOUT_MS
      : STATE_TIMEOUT_MS
  try {
    const response = await fetchFn(`${base}/finlab/execution/${path}`, {
      method: isGet ? 'GET' : 'POST',
      headers,
      ...(isGet ? {} : { body: JSON.stringify(body) }),
      signal: AbortSignal.timeout(timeoutMs),
    })
    const payload = await response.json() as Record<string, unknown>
    if (kind === 'trial-broker-check') {
      if (response.ok && payload && typeof payload.ok === 'boolean') {
        return payload
      }
      return {
        status: 'error',
        ok: false,
        reason: 'broker_holdings_unreadable',
        message: '券商讀不到：無法連線至券商或查詢逾時，請稍後重試。',
      }
    }
    if (kind === 'ledger_status') {
      if (response.ok && payload && typeof payload.buy_paused === 'boolean') return payload
      return { status: 'unknown', buy_paused: false, reason: 'live_ledger_status_unavailable' }
    }
    if (response.status === 409 || response.status === 422) {
      const detail = payload?.detail
      if (detail && typeof detail === 'object') {
        const obj = detail as Record<string, unknown>
        return { status: 'rejected', reason: String(obj.reason ?? 'execution_control_conflict'), ...obj }
      }
      return { status: 'rejected', reason: String(detail ?? 'execution_control_conflict') }
    }
    if (response.ok && payload && STATES.has(String(payload.status))) {
      const isResume = kind === 'resume' || kind === 'resume-trial'
      const receipt = (isResume ? payload.resume_receipt : payload.receipt) as Record<string, unknown> | undefined
      if (kind === 'pause' && (payload.status !== 'live_submission_paused' || !receipt?.sha256
        || receipt.action !== 'pause' || payload.pause_confirmed === false)) {
        return { status: 'unknown', reason: 'paper_return_unconfirmed_read_submission_state', controller: payload }
      }
      if (isResume && (!receipt?.sha256 || receipt.action !== 'resume')) {
        return { status: 'unknown', reason: `${kind}_unconfirmed_read_submission_state`, controller: payload }
      }
      return payload
    }
  } catch { /* fall through: unconfirmed */ }
  if (kind === 'trial-broker-check') {
    return {
      status: 'error',
      ok: false,
      reason: 'broker_holdings_unreadable',
      message: '券商讀不到：無法連線至券商或查詢逾時，請稍後重試。',
    }
  }
  return {
    status: 'unknown',
    reason: kind === 'state'
      ? 'live_submission_state_unavailable'
      : kind === 'ledger_status'
        ? 'live_ledger_status_unavailable'
        : `${kind}_unconfirmed_read_submission_state`,
  }
}
