import assert from 'node:assert/strict'
import { Hono } from 'hono'
import { signJWT } from './auth'
import { executionSubmissionControl } from './executionSubmissionControl'
import { adminWriteRoutes } from '../routes/adminWriteRoutes'
import type { Bindings, Variables } from '../types'

async function main() {
  const env = { ML_CONTROLLER_URL: 'https://controller.invalid', ML_CONTROLLER_SECRET: 'test-controller-token' }
  const pause = { kind: 'pause' as const, request_id: 'r1', actor: 'admin:1', reason: 'admin_return_to_paper' }
  const sha = 'a'.repeat(64)
  const resume = {
    kind: 'resume' as const, request_id: 'r2', actor: 'admin:1', reason: 'gate passed',
    approval_scope: 'wei-live', approval_expires_at: '2026-12-31T05:30:00+00:00', gate_receipt_sha256: sha,
  }

  // A lost ACK is unknown and never retried.
  const calls: Array<{ url: string; body: string; method: string }> = []
  const lostAck = (async (url, options) => {
    calls.push({ url: String(url), body: String(options?.body), method: String(options?.method) })
    assert.equal((options?.headers as Record<string, string>)['X-Controller-Token'], env.ML_CONTROLLER_SECRET)
    throw new Error('response lost')
  }) as typeof fetch
  assert.equal((await executionSubmissionControl(env, pause, lostAck)).status, 'unknown')
  assert.equal(calls.length, 1)
  assert.equal(calls[0].url, 'https://controller.invalid/finlab/execution/return-to-paper')
  assert.deepEqual(JSON.parse(calls[0].body), { request_id: 'r1', actor: 'admin:1', reason: 'admin_return_to_paper' })
  assert.equal((await executionSubmissionControl(env, resume, lostAck)).status, 'unknown')
  assert.equal(calls[1].url, 'https://controller.invalid/finlab/execution/resume')
  assert.equal(JSON.parse(calls[1].body).gate_receipt_sha256, sha)

  const reply = (payload: unknown, status = 200) => (async () => Response.json(payload, { status })) as typeof fetch
  // A pause reply without a receipt, or an explicit unconfirmed write, is not a stop.
  assert.equal((await executionSubmissionControl(env, pause, reply({ status: 'live_submission_paused' }))).status, 'unknown')
  assert.equal((await executionSubmissionControl(env, pause, reply({
    status: 'live_submission_paused', receipt: { sha256: 's' }, pause_confirmed: false,
  }))).status, 'unknown')
  // A pause reply that reads open is never shown as stopped.
  assert.equal((await executionSubmissionControl(env, pause, reply({
    status: 'live_submission_open', receipt: { sha256: 's' },
  }))).status, 'unknown')
  // A paused reply whose receipt is a lapsed resume row is not a durable stop.
  assert.equal((await executionSubmissionControl(env, pause, reply({
    status: 'live_submission_paused', receipt: { sha256: 's', action: 'resume' },
  }))).status, 'unknown')
  const stopped = { status: 'live_submission_paused', receipt: { sha256: 'receipt-sha', action: 'pause' } }
  assert.deepEqual(await executionSubmissionControl(env, pause, reply(stopped)), stopped)
  // Resume needs its own resume receipt; a conflict is surfaced as rejected.
  assert.equal((await executionSubmissionControl(env, resume, reply({ status: 'live_submission_open' }))).status, 'unknown')
  assert.equal((await executionSubmissionControl(env, resume, reply({
    status: 'live_submission_paused', resume_receipt: { sha256: 's', action: 'pause' },
  }))).status, 'unknown')
  const resumed = { status: 'live_submission_open', resume_receipt: { sha256: 'r', action: 'resume' } }
  assert.deepEqual(await executionSubmissionControl(env, resume, reply(resumed)), resumed)
  assert.deepEqual(await executionSubmissionControl(env, resume, reply({ detail: 'live_resume_approval_mismatch' }, 409)),
    { status: 'rejected', reason: 'live_resume_approval_mismatch' })
  // Malformed commands never leave the Worker.
  const never = (async () => { throw new Error('must not call') }) as typeof fetch
  assert.equal((await executionSubmissionControl(env, { ...resume, gate_receipt_sha256: 'short' }, never)).reason,
    'execution_control_request_invalid')
  assert.equal((await executionSubmissionControl(env, { ...pause, request_id: ' ' }, never)).reason,
    'execution_control_request_invalid')
  assert.equal((await executionSubmissionControl({ ML_CONTROLLER_URL: '', ML_CONTROLLER_SECRET: '' }, pause, never)).status,
    'blocked')
  // State read is a GET without body.
  const seen: string[] = []
  await executionSubmissionControl(env, { kind: 'state' }, (async (url, options) => {
    seen.push(`${options?.method} ${url} ${options?.body ?? ''}`)
    return Response.json(stopped)
  }) as typeof fetch)
  assert.deepEqual(seen, ['GET https://controller.invalid/finlab/execution/submission-state '])

  // Route authentication: anonymous and non-admin callers never reach control.
  const app = new Hono<{ Bindings: Bindings; Variables: Variables }>()
  app.route('/', adminWriteRoutes)
  const mockKv = { get: async () => null } as unknown as KVNamespace
  const bindings = { JWT_SECRET: 'test-jwt-key', ENVIRONMENT: 'production', KV: mockKv } as Bindings
  for (const path of ['return-to-paper', 'resume']) {
    const url = `https://worker.invalid/api/admin/execution/${path}`
    const body = { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ request_id: 'r1' }) }
    assert.equal((await app.request(url, body, bindings)).status, 401)
    const user = await signJWT({ sub: '2', role: 'user' }, bindings.JWT_SECRET)
    assert.equal((await app.request(url, { ...body, headers: { ...body.headers, Authorization: `Bearer ${user}` } }, bindings)).status, 403)
  }
  {
    const url = 'https://worker.invalid/api/admin/execution/submission-state'
    assert.equal((await app.request(url, {}, bindings)).status, 401)
    const user = await signJWT({ sub: '2', role: 'user' }, bindings.JWT_SECRET)
    assert.equal((await app.request(url, { headers: { Authorization: `Bearer ${user}` } }, bindings)).status, 403)
  }
  const admin = await signJWT({ sub: '1', role: 'admin' }, bindings.JWT_SECRET)
  const auth = { 'Content-Type': 'application/json', Authorization: `Bearer ${admin}` }
  const revokedBindings = {
    ...bindings,
    KV: { get: async (key: string) => (key.startsWith('jwt_blacklist:') ? '1' : null) } as unknown as KVNamespace,
  } as Bindings
  assert.equal((await app.request('https://worker.invalid/api/admin/execution/return-to-paper',
    { method: 'POST', headers: auth, body: JSON.stringify({ request_id: 'r1' }) }, revokedBindings)).status, 401)
  const missing = await app.request('https://worker.invalid/api/admin/execution/resume',
    { method: 'POST', headers: auth, body: JSON.stringify({ request_id: 'r1' }) }, bindings)
  assert.equal(missing.status, 400)
  const unconfigured = await app.request('https://worker.invalid/api/admin/execution/return-to-paper',
    { method: 'POST', headers: auth, body: JSON.stringify({ request_id: 'r1' }) }, bindings)
  assert.equal(unconfigured.status, 200)
  assert.equal((await unconfigured.json() as { status: string }).status, 'blocked', 'unconfigured controller never claims a stop')

  // Card #964 (W4 + CR r1 F5): POST /api/admin/execution/resume-trial rejects anonymous, non-admin,
  // service tokens (current & previous), revoked JWT, non-primary admin email, UNSET ADMIN_EMAIL (403!),
  // unconfirmed body, missing confirmation_code, and unset/non-distinct Worker HMAC secret.
  {
    const url = 'https://worker.invalid/api/admin/execution/resume-trial'
    const trialBindings = {
      ...bindings,
      ADMIN_EMAIL: 'wei@example.test',
      STOCKVISION_AUTH_TOKEN: 'svc-current-token',
      STOCKVISION_AUTH_TOKEN_PREVIOUS: 'svc-prev-token',
      LIVE_TRIAL_RESUME_WORKER_SECRET: 'worker-only-hmac-secret',
    } as Bindings
    const code = 'trial-confirm-' + 'a'.repeat(24)
    const payload = JSON.stringify({ request_id: 'trial-1', confirmed: true, confirmation_code: code })
    const post = (headers: Record<string, string>, body = payload, envOverride = trialBindings) =>
      app.request(url, { method: 'POST', headers: { 'Content-Type': 'application/json', ...headers }, body }, envOverride)

    // Anonymous -> 401
    assert.equal((await post({})).status, 401)
    // Service token (current & previous) -> 401 (schedulers / agents / M1-c NEVER allowed!)
    assert.equal((await post({ Authorization: 'Bearer svc-current-token' })).status, 401)
    assert.equal((await post({ Authorization: 'Bearer svc-prev-token' })).status, 401)
    // Non-admin user JWT -> 403
    const userJwt = await signJWT({ sub: '2', email: 'user@example.test', role: 'user' }, bindings.JWT_SECRET)
    assert.equal((await post({ Authorization: `Bearer ${userJwt}` })).status, 403)
    // Another admin email (not primary admin Wei) -> 403
    const otherAdminJwt = await signJWT({ sub: '3', email: 'other-admin@example.test', role: 'admin' }, bindings.JWT_SECRET)
    assert.equal((await post({ Authorization: `Bearer ${otherAdminJwt}` })).status, 403)
    // F5: ADMIN_EMAIL unset / empty -> MUST return 403 (NEVER fall through to allow any admin!)
    const weiJwt = await signJWT({ sub: '1', email: 'wei@example.test', role: 'admin' }, bindings.JWT_SECRET)
    assert.equal((await post({ Authorization: `Bearer ${weiJwt}` }, payload, {
      ...trialBindings,
      ADMIN_EMAIL: '',
    } as Bindings)).status, 403)
    const unsetEmailBindings = { ...trialBindings } as Record<string, unknown>
    delete unsetEmailBindings.ADMIN_EMAIL
    assert.equal((await post({ Authorization: `Bearer ${weiJwt}` }, payload, unsetEmailBindings as unknown as Bindings)).status, 403)
    // Revoked primary admin JWT -> 401
    assert.equal((await post({ Authorization: `Bearer ${weiJwt}` }, payload, {
      ...trialBindings,
      KV: { get: async (key: string) => (key.startsWith('jwt_blacklist:') ? '1' : null) } as unknown as KVNamespace,
    } as Bindings)).status, 401)
    // Missing second confirmation or confirmation_code -> 400
    assert.equal((await post({ Authorization: `Bearer ${weiJwt}` }, JSON.stringify({ request_id: 'trial-1', confirmed: false, confirmation_code: code }))).status, 400)
    assert.equal((await post({ Authorization: `Bearer ${weiJwt}` }, JSON.stringify({ request_id: 'trial-1', confirmation_code: code }))).status, 400)
    assert.equal((await post({ Authorization: `Bearer ${weiJwt}` }, JSON.stringify({ request_id: 'trial-1', confirmed: true }))).status, 400)
    // Valid Wei primary admin JWT + confirmed:true + confirmation_code reaches executionSubmissionControl cleanly
    const okRes = await post({ Authorization: `Bearer ${weiJwt}` })
    assert.equal(okRes.status, 200)
    assert.equal((await okRes.json() as { status: string }).status, 'blocked')

    // F5: Missing LIVE_TRIAL_RESUME_WORKER_SECRET fails closed without calling controller!
    let calledWhenNoSecret = 0
    const noSecretReply = await executionSubmissionControl(
      env,
      { kind: 'resume-trial', request_id: 'trial-no-secret', actor: 'admin:1', reason: 'admin_ui_start_trial', use_deployed_authorization: true, confirmation_code: code },
      (async () => { calledWhenNoSecret += 1; return Response.json({}) }) as typeof fetch,
    )
    assert.equal(calledWhenNoSecret, 0)
    assert.equal(noSecretReply.status, 'blocked')
    assert.equal(noSecretReply.reason, 'live_trial_resume_worker_secret_missing')

    // F5: Worker HMAC secret identical to ML_CONTROLLER_SECRET fails closed!
    const sameSecretReply = await executionSubmissionControl(
      { ...env, LIVE_TRIAL_RESUME_WORKER_SECRET: env.ML_CONTROLLER_SECRET },
      { kind: 'resume-trial', request_id: 'trial-same-secret', actor: 'admin:1', reason: 'admin_ui_start_trial', use_deployed_authorization: true, confirmation_code: code },
      (async () => Response.json({})) as typeof fetch,
    )
    assert.equal(sameSecretReply.status, 'blocked')
    assert.equal(sameSecretReply.reason, 'live_trial_resume_worker_secret_must_be_distinct')

    // F5: Client forwarding contract for resume-trial signs X-Trial-Resume-Timestamp + X-Trial-Resume-Signature
    const trialCalls: Array<{ url: string; body: string; headers: Record<string, string> }> = []
    const signedEnv = { ...env, LIVE_TRIAL_RESUME_WORKER_SECRET: 'dedicated-worker-trial-hmac-secret-v1' }
    const trialReply = await executionSubmissionControl(
      signedEnv,
      { kind: 'resume-trial', request_id: 'trial-2', actor: 'admin:1', reason: 'admin_ui_start_trial', use_deployed_authorization: true, confirmation_code: code },
      (async (reqUrl, options) => {
        trialCalls.push({
          url: String(reqUrl),
          body: String(options?.body ?? ''),
          headers: (options?.headers ?? {}) as Record<string, string>,
        })
        return Response.json({ status: 'live_submission_open', resume_receipt: { sha256: 'r'.repeat(64), action: 'resume' } })
      }) as typeof fetch,
    )
    assert.equal(trialCalls.length, 1)
    assert.equal(trialCalls[0].url, 'https://controller.invalid/finlab/execution/resume-trial')
    assert.match(trialCalls[0].headers['X-Trial-Resume-Timestamp'] ?? '', /^\d{9,12}$/)
    assert.match(trialCalls[0].headers['X-Trial-Resume-Signature'] ?? '', /^[0-9a-f]{64}$/)
    assert.deepEqual(JSON.parse(trialCalls[0].body), {
      request_id: 'trial-2',
      actor: 'admin:1',
      reason: 'admin_ui_start_trial',
      use_deployed_authorization: true,
      confirmation_code: code,
    })
    assert.equal(trialReply.status, 'live_submission_open')

    // SA #3: Structured 409 conflict detail (e.g. alignment mismatches) is preserved intact!
    const mismatchReply = await executionSubmissionControl(
      signedEnv,
      { kind: 'resume-trial', request_id: 'trial-3', actor: 'admin:1', reason: 'admin_ui_start_trial', use_deployed_authorization: true, confirmation_code: code },
      reply({
        detail: {
          reason: 'broker_ledger_alignment_required_before_resume',
          mismatches: [{ symbol: '2330', broker_shares: 600, ledger_shares: 1000 }],
          open_order_mismatches: [],
        },
      }, 409),
    )
    assert.equal(mismatchReply.status, 'rejected')
    assert.equal(mismatchReply.reason, 'broker_ledger_alignment_required_before_resume')
    assert.deepEqual(mismatchReply.mismatches, [{ symbol: '2330', broker_shares: 600, ledger_shares: 1000 }])
  }
}

main().catch((error) => { console.error(error); process.exitCode = 1 })
