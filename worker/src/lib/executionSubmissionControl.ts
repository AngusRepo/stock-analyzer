import type { Bindings } from '../types'

// R17 Worker client: forwards admin pause/resume/state to the controller, which
// owns the durable chain. A lost ACK is reported as unknown, never as a stop or
// a resume, and the request is never retried here.
type Env = Pick<Bindings, 'ML_CONTROLLER_URL' | 'ML_CONTROLLER_SECRET' | 'LIVE_TRIAL_RESUME_WORKER_SECRET'>

export const TRIAL_RESUME_TIMESTAMP_HEADER = 'X-Trial-Resume-Timestamp'
export const TRIAL_RESUME_SIGNATURE_HEADER = 'X-Trial-Resume-Signature'
const TRIAL_RESUME_SIGNATURE_DOMAIN = 'live-trial-resume-v1'

export type ExecutionControlCommand =
  | { kind: 'state' }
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
  if (command.kind === 'state') return false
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

export async function signTrialResumeWorkerRequest(
  secret: string,
  requestId: string,
  confirmationCode: string,
  timestampSec: number = Math.floor(Date.now() / 1000),
): Promise<Record<string, string>> {
  const keyBytes = new TextEncoder().encode(secret.trim())
  const ts = String(Math.floor(timestampSec))
  const msg = `${TRIAL_RESUME_SIGNATURE_DOMAIN}\n${requestId.trim()}\n${confirmationCode.trim()}\n${ts}`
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
  }
}

export async function executionSubmissionControl(
  env: Env,
  command: ExecutionControlCommand,
  fetchFn: typeof fetch = fetch,
): Promise<Record<string, unknown>> {
  const base = env.ML_CONTROLLER_URL?.trim().replace(/\/$/, '')
  const token = env.ML_CONTROLLER_SECRET?.trim()
  if (!base || !token) return { status: 'blocked', reason: 'execution_control_config_incomplete' }
  if (invalid(command)) return { status: 'blocked', reason: 'execution_control_request_invalid' }

  const headers: Record<string, string> = {
    'X-Controller-Token': token,
    'Content-Type': 'application/json',
  }
  if (command.kind === 'resume-trial') {
    const workerSecret = env.LIVE_TRIAL_RESUME_WORKER_SECRET?.trim()
    if (!workerSecret) {
      return { status: 'blocked', reason: 'live_trial_resume_worker_secret_missing' }
    }
    if (workerSecret === token) {
      return { status: 'blocked', reason: 'live_trial_resume_worker_secret_must_be_distinct' }
    }
    const sigHeaders = await signTrialResumeWorkerRequest(
      workerSecret,
      command.request_id,
      command.confirmation_code,
    )
    Object.assign(headers, sigHeaders)
  }

  const { kind, ...body } = command
  const path = kind === 'state'
    ? 'submission-state'
    : kind === 'pause'
      ? 'return-to-paper'
      : kind === 'resume-trial'
        ? 'resume-trial'
        : 'resume'
  try {
    const response = await fetchFn(`${base}/finlab/execution/${path}`, {
      method: kind === 'state' ? 'GET' : 'POST',
      headers,
      ...(kind === 'state' ? {} : { body: JSON.stringify(body) }),
      signal: AbortSignal.timeout(5000),
    })
    const payload = await response.json() as Record<string, unknown>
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
  return {
    status: 'unknown',
    reason: kind === 'state' ? 'live_submission_state_unavailable' : `${kind}_unconfirmed_read_submission_state`,
  }
}
