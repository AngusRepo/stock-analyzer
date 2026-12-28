import assert from 'node:assert/strict'
import { Hono } from 'hono'
import { signJWT } from './auth'
import {
  BROKER_CHECK_TIMEOUT_MS,
  RESUME_TIMEOUT_MS,
  STATE_TIMEOUT_MS,
  TRIAL_RESUME_ACTOR_HEADER,
  TRIAL_RESUME_SIGNATURE_HEADER,
  TRIAL_RESUME_TIMESTAMP_HEADER,
  executionSubmissionControl,
  signFormalResumeWorkerRequest,
  signTrialResumeWorkerRequest,
} from './executionSubmissionControl'
import { adminWriteRoutes } from '../routes/adminWriteRoutes'
import type { Bindings, Variables } from '../types'

async function main() {
  const env = {
    ML_CONTROLLER_URL: 'https://controller.invalid',
    ML_CONTROLLER_SECRET: 'test-controller-token',
    LIVE_TRIAL_RESUME_WORKER_SECRET: 'dedicated-worker-hmac-secret-test',
  }
  const envNoWorkerSecret = {
    ML_CONTROLLER_URL: 'https://controller.invalid',
    ML_CONTROLLER_SECRET: 'test-controller-token',
  }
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
  const admin = await signJWT({ sub: '1', email: 'wei@example.test', role: 'admin' }, bindings.JWT_SECRET)
  const auth = { 'Content-Type': 'application/json', Authorization: `Bearer ${admin}` }
  const primaryBindings = { ...bindings, ADMIN_EMAIL: 'wei@example.test' } as Bindings
  const revokedBindings = {
    ...primaryBindings,
    KV: { get: async (key: string) => (key.startsWith('jwt_blacklist:') ? '1' : null) } as unknown as KVNamespace,
  } as Bindings
  assert.equal((await app.request('https://worker.invalid/api/admin/execution/return-to-paper',
    { method: 'POST', headers: auth, body: JSON.stringify({ request_id: 'r1' }) }, revokedBindings)).status, 401)
  // SA 12/26: formal resume requires primary admin (403 when ADMIN_EMAIL unset or non-primary admin)
  assert.equal((await app.request('https://worker.invalid/api/admin/execution/resume',
    { method: 'POST', headers: auth, body: JSON.stringify({ request_id: 'r1' }) }, bindings)).status, 403)
  const missing = await app.request('https://worker.invalid/api/admin/execution/resume',
    { method: 'POST', headers: auth, body: JSON.stringify({ request_id: 'r1' }) }, primaryBindings)
  assert.equal(missing.status, 400)
  const unconfigured = await app.request('https://worker.invalid/api/admin/execution/return-to-paper',
    { method: 'POST', headers: auth, body: JSON.stringify({ request_id: 'r1' }) }, primaryBindings)
  assert.equal(unconfigured.status, 200)
  assert.equal((await unconfigured.json() as { status: string }).status, 'blocked', 'unconfigured controller never claims a stop')

  // CR r3 F2: Dedicated read-only trial-broker-check route & timeout invariants
  {
    const url = 'https://worker.invalid/api/admin/execution/trial-broker-check'
    assert.equal((await app.request(url, {}, primaryBindings)).status, 401)
    const user = await signJWT({ sub: '2', role: 'user' }, bindings.JWT_SECRET)
    assert.equal((await app.request(url, { headers: { Authorization: `Bearer ${user}` } }, primaryBindings)).status, 403)
    const uncfgCheck = await app.request(url, { headers: auth }, primaryBindings)
    assert.equal(uncfgCheck.status, 200)
    const uncfgBody = await uncfgCheck.json() as { ok: boolean; message: string }
    assert.equal(uncfgBody.ok, false)
    assert.ok(uncfgBody.message.includes('券商讀不到'))

    // Timeout invariants: state (5s) < broker-check (10s) < resume/resume-trial (15s)
    assert.ok(STATE_TIMEOUT_MS <= 5_000)
    assert.ok(BROKER_CHECK_TIMEOUT_MS >= 8_000 && BROKER_CHECK_TIMEOUT_MS <= 10_000)
    assert.ok(RESUME_TIMEOUT_MS > BROKER_CHECK_TIMEOUT_MS, 'Worker resume timeout must strictly exceed controller broker check timeout')

    // Network error / timeout on trial-broker-check returns 券商讀不到
    const failedBroker = await executionSubmissionControl(
      env,
      { kind: 'trial-broker-check' },
      (async () => { throw new Error('timeout') }) as typeof fetch,
    )
    assert.equal(failedBroker.ok, false)
    assert.equal(failedBroker.reason, 'broker_holdings_unreadable')
    assert.ok(String(failedBroker.message ?? '').includes('券商讀不到'))

    // Success pass-through on trial-broker-check
    const okBroker = await executionSubmissionControl(
      env,
      { kind: 'trial-broker-check' },
      (async (reqUrl, options) => {
        assert.equal(String(reqUrl), 'https://controller.invalid/finlab/execution/trial-broker-check')
        assert.equal(options?.method, 'GET')
        return Response.json({ status: 'ok', ok: true, holdings_count: 0, open_orders_count: 0 })
      }) as typeof fetch,
    )
    assert.equal(okBroker.ok, true)
    assert.equal(okBroker.open_orders_count, 0)
  }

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

    // F5 + SA 12/26: Missing LIVE_TRIAL_RESUME_WORKER_SECRET fails closed for BOTH trial & formal resume!
    let calledWhenNoSecret = 0
    const noSecretReply = await executionSubmissionControl(
      envNoWorkerSecret,
      { kind: 'resume-trial', request_id: 'trial-no-secret', actor: 'admin:1', reason: 'admin_ui_start_trial', use_deployed_authorization: true, confirmation_code: code },
      (async () => { calledWhenNoSecret += 1; return Response.json({}) }) as typeof fetch,
    )
    assert.equal(calledWhenNoSecret, 0)
    assert.equal(noSecretReply.status, 'blocked')
    assert.equal(noSecretReply.reason, 'live_trial_resume_worker_secret_missing')

    const noSecretFormal = await executionSubmissionControl(
      envNoWorkerSecret,
      resume,
      (async () => { calledWhenNoSecret += 1; return Response.json({}) }) as typeof fetch,
    )
    assert.equal(calledWhenNoSecret, 0)
    assert.equal(noSecretFormal.status, 'blocked')
    assert.equal(noSecretFormal.reason, 'live_trial_resume_worker_secret_missing')

    // F5 + SA 12/26: Worker HMAC secret identical to ML_CONTROLLER_SECRET fails closed for BOTH trial & formal!
    const sameSecretReply = await executionSubmissionControl(
      { ...envNoWorkerSecret, LIVE_TRIAL_RESUME_WORKER_SECRET: env.ML_CONTROLLER_SECRET },
      { kind: 'resume-trial', request_id: 'trial-same-secret', actor: 'admin:1', reason: 'admin_ui_start_trial', use_deployed_authorization: true, confirmation_code: code },
      (async () => Response.json({})) as typeof fetch,
    )
    assert.equal(sameSecretReply.status, 'blocked')
    assert.equal(sameSecretReply.reason, 'live_trial_resume_worker_secret_must_be_distinct')

    const sameSecretFormal = await executionSubmissionControl(
      { ...envNoWorkerSecret, LIVE_TRIAL_RESUME_WORKER_SECRET: env.ML_CONTROLLER_SECRET },
      resume,
      (async () => Response.json({})) as typeof fetch,
    )
    assert.equal(sameSecretFormal.status, 'blocked')
    assert.equal(sameSecretFormal.reason, 'live_trial_resume_worker_secret_must_be_distinct')

    // F3 + SA 12/26: Client forwarding signs Timestamp + Signature + Actor for BOTH resume-trial AND formal resume!
    const trialCalls: Array<{ url: string; body: string; headers: Record<string, string> }> = []
    const signedEnv = { ...envNoWorkerSecret, LIVE_TRIAL_RESUME_WORKER_SECRET: 'dedicated-worker-trial-hmac-secret-v1' }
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
    assert.match(trialCalls[0].headers[TRIAL_RESUME_TIMESTAMP_HEADER] ?? '', /^\d{9,12}$/)
    assert.match(trialCalls[0].headers[TRIAL_RESUME_SIGNATURE_HEADER] ?? '', /^[0-9a-f]{64}$/)
    assert.equal(trialCalls[0].headers[TRIAL_RESUME_ACTOR_HEADER], 'admin:1')
    assert.deepEqual(JSON.parse(trialCalls[0].body), {
      request_id: 'trial-2',
      actor: 'admin:1',
      reason: 'admin_ui_start_trial',
      use_deployed_authorization: true,
      confirmation_code: code,
    })
    assert.equal(trialReply.status, 'live_submission_open')

    // Formal resume also attaches actor-bound HMAC headers!
    const formalCalls: Array<{ url: string; headers: Record<string, string> }> = []
    await executionSubmissionControl(
      signedEnv,
      resume,
      (async (reqUrl, options) => {
        formalCalls.push({ url: String(reqUrl), headers: (options?.headers ?? {}) as Record<string, string> })
        return Response.json({ status: 'live_submission_open', resume_receipt: { sha256: 'r'.repeat(64), action: 'resume' } })
      }) as typeof fetch,
    )
    assert.equal(formalCalls.length, 1)
    assert.equal(formalCalls[0].url, 'https://controller.invalid/finlab/execution/resume')
    assert.equal(formalCalls[0].headers[TRIAL_RESUME_ACTOR_HEADER], 'admin:1')
    assert.match(formalCalls[0].headers[TRIAL_RESUME_SIGNATURE_HEADER] ?? '', /^[0-9a-f]{64}$/)

    // Deterministic actor-sensitivity check: changing actor changes signature!
    const sigWei = await signTrialResumeWorkerRequest('sec', 'req-x', code, 'admin:wei', 1799974800)
    const sigOther = await signTrialResumeWorkerRequest('sec', 'req-x', code, 'agent:someone-else', 1799974800)
    assert.notEqual(sigWei[TRIAL_RESUME_SIGNATURE_HEADER], sigOther[TRIAL_RESUME_SIGNATURE_HEADER])
    const fSigWei = await signFormalResumeWorkerRequest('sec', 'req-x', 's', '2027-01-01T00:00:00Z', sha, 'admin:wei', 1799974800)
    const fSigOther = await signFormalResumeWorkerRequest('sec', 'req-x', 's', '2027-01-01T00:00:00Z', sha, 'agent:someone-else', 1799974800)
    assert.notEqual(fSigWei[TRIAL_RESUME_SIGNATURE_HEADER], fSigOther[TRIAL_RESUME_SIGNATURE_HEADER])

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

    // SA #1 (12/28): KV outage on pause preserves pause_routing_unavailable & pending_pause_retry.
    const kvOutagePause = await executionSubmissionControl(
      env,
      pause,
      reply({
        status: 'live_submission_paused',
        durable_pause: false,
        receipt: null,
        pause_confirmed: false,
        pending_pause_retry: true,
        reason_detail: 'pause_routing_unavailable',
      }),
    )
    assert.equal(kvOutagePause.status, 'unknown')
    assert.equal(kvOutagePause.reason, 'pause_routing_unavailable')
    assert.equal(kvOutagePause.pause_confirmed, false)
    assert.equal(kvOutagePause.pending_pause_retry, true)

    // State read forwards pending_pause_retry after KV recovery so UI reminds Wei to stop again.
    const recoveredState = await executionSubmissionControl(
      env,
      { kind: 'state' },
      reply({
        status: 'live_submission_open',
        durable_pause: false,
        pending_pause_retry: true,
        receipt: { sha256: 'b'.repeat(64), action: 'resume' },
      }),
    )
    assert.equal(recoveredState.status, 'live_submission_open')
    assert.equal(recoveredState.pending_pause_retry, true)
  }
}

main().catch((error) => { console.error(error); process.exitCode = 1 })
