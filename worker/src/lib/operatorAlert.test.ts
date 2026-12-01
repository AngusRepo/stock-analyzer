import assert from 'node:assert/strict'
import { test } from 'node:test'
import {
  OPERATOR_ALERT_MARKER_TTL_SECONDS, OPERATOR_ALERT_MAX_ATTEMPTS, claimOperatorAlertKeys, operatorAlertEventKey,
  recordOperatorAlertResult, sendOperatorAlert, sendOperatorAlertBestEffort, sendOperatorAlertOnce,
  OPERATOR_ALERT_KV_RETRY_DELAY_MS, setOperatorAlertKvRetryDelayMsForTest,
} from './operatorAlert'
import { logSchedulerRunResult } from './schedulerRunLogger'

type Call = { url: string; init?: RequestInit }

async function withFetch<T>(handler: (url: string, init?: RequestInit) => Promise<Response>, run: (calls: Call[]) => Promise<T>) {
  const calls: Call[] = []
  const realFetch = globalThis.fetch
  globalThis.fetch = (async (url: unknown, init?: RequestInit) => {
    calls.push({ url: String(url), init })
    return handler(String(url), init)
  }) as typeof fetch
  try {
    return await run(calls)
  } finally {
    globalThis.fetch = realFetch
  }
}

function memoryKv() {
  const store = new Map<string, string>()
  const ttls = new Map<string, number | undefined>()
  const kv = {
    async get(key: string) { return store.get(key) ?? null },
    async put(key: string, value: string, options?: { expirationTtl?: number }) { store.set(key, value); ttls.set(key, options?.expirationTtl) },
  } as unknown as KVNamespace
  return { kv, store, ttls }
}

/** A stored operator-alert marker without its random claim id. */
function markerOf(store: Map<string, string>, key: string) {
  const { claim, ...rest } = JSON.parse(store.get(`operator-alert:${key}`)!)
  assert.match(String(claim), /^[0-9a-f-]{36}$/)
  return rest
}

/** Runs with every setTimeout shortened to 1 ms (the 5 s send bound included). */
async function withFastTimers<T>(run: () => Promise<T>): Promise<T> {
  const realSetTimeout = globalThis.setTimeout
  globalThis.setTimeout = ((fn: () => void) => realSetTimeout(fn, 1)) as typeof setTimeout
  try { return await run() } finally { globalThis.setTimeout = realSetTimeout }
}

const ok = async () => new Response('ok')

test('ALERT-CH: without LINE secrets the alert posts the same Discord {content} body as before', async () => {
  await withFetch(ok, async (calls) => {
    const result = await sendOperatorAlert({ DISCORD_WEBHOOK_URL: 'https://discord.test/hook', ADMIN_EMAIL: 'wei@example.com' }, 'hello')
    assert.equal(result, 'discord')
    assert.equal(calls.length, 1)
    assert.equal(calls[0].url, 'https://discord.test/hook')
    assert.equal(calls[0].init?.method, 'POST')
    assert.deepEqual(calls[0].init?.headers, { 'Content-Type': 'application/json' })
    assert.equal(calls[0].init?.body, JSON.stringify({ content: 'hello' }))
  })
})

test('ALERT-CH: LINE secrets take priority over Discord', async () => {
  await withFetch(ok, async (calls) => {
    const result = await sendOperatorAlert({
      LINE_CHANNEL_ACCESS_TOKEN: 'line-token', LINE_USER_ID: 'U1', DISCORD_WEBHOOK_URL: 'https://discord.test/hook',
    }, 'hello')
    assert.equal(result, 'line')
    assert.equal(calls.length, 1)
    assert.equal(calls[0].url, 'https://api.line.me/v2/bot/message/push')
    assert.equal((calls[0].init?.headers as Record<string, string>).Authorization, 'Bearer line-token')
    assert.deepEqual(JSON.parse(String(calls[0].init?.body)), { to: 'U1', messages: [{ type: 'text', text: 'hello' }] })
  })
})

test('ALERT-CH: no configured channel sends nothing', async () => {
  await withFetch(ok, async (calls) => {
    assert.equal(await sendOperatorAlert({ ADMIN_EMAIL: 'wei@example.com' }, 'hello'), 'not_sent:no_channel_configured')
    assert.equal(calls.length, 0)
  })
})

test('ALERT-CH: a hung channel is bounded and never blocks the caller', async () => {
  await withFetch(() => new Promise<Response>(() => {}), async () => {
    assert.equal(await sendOperatorAlert({ DISCORD_WEBHOOK_URL: 'https://discord.test/hook' }, 'hello', 20), 'timeout')
  })
})

test('ALERT-CH: scheduler failures reach LINE when only LINE is configured, and stay silent with no channel', async () => {
  const failure = { status: 'error' as const, summary: 'boom', error: 'Error: boom', duration_ms: 1, run_date: '2026-11-21' }
  await withFetch(ok, async (calls) => {
    const { kv, store } = memoryKv()
    await logSchedulerRunResult(kv, 'storage-health-check', failure, { LINE_CHANNEL_ACCESS_TOKEN: 'line-token', LINE_USER_ID: 'U1' })
    assert.equal(calls.length, 1)
    assert.equal(calls[0].url, 'https://api.line.me/v2/bot/message/push')
    assert.match(String(calls[0].init?.body), /Scheduler Fail: .*storage-health-check/)
    assert.equal(store.get('cron:alert:storage-health-check:2026-11-21'), '1')
  })
  await withFetch(ok, async (calls) => {
    const { kv, store } = memoryKv()
    await logSchedulerRunResult(kv, 'storage-health-check', failure, { ADMIN_EMAIL: 'wei@example.com' })
    assert.equal(calls.length, 0)
    assert(!store.has('cron:alert:storage-health-check:2026-11-21'))
  })
})

test('ALERT-CH: the best-effort send prefixes the source, fits a Discord message and never throws', async () => {
  await withFetch(ok, async (calls) => {
    const result = await sendOperatorAlertBestEffort({ DISCORD_WEBHOOK_URL: 'https://discord.test/hook' }, 'pointer-change', 'x'.repeat(5000))
    assert.equal(result, 'discord')
    const content = JSON.parse(String(calls[0].init?.body)).content as string
    assert.ok(content.startsWith('[pointer-change] xxx'))
    assert.equal(content.length, 1900)
  })
  await withFetch(ok, async (calls) => {
    assert.equal(await sendOperatorAlertBestEffort({ ADMIN_EMAIL: 'wei@example.com' }, 'pointer-change', 'hello'), 'not_sent:no_channel_configured')
    assert.equal(calls.length, 0)
  })
  const broken = { get DISCORD_WEBHOOK_URL(): string { throw new Error('env unavailable') } }
  const warn = console.warn
  console.warn = () => {}
  try {
    assert.equal(await sendOperatorAlertBestEffort(broken, 'pointer-change', 'hello'), 'not_sent:delivery_failed')
  } finally { console.warn = warn }
})

// ---- round 2: delivery status, not-sent record, retry ------------------------------------------

/** Ops DB (legacy DB binding) that records system_logs inserts, plus KV, warn capture and a Discord env. */
function alertEnv(extra: Record<string, unknown> = {}) {
  const rows: { level: string; cron: string; message: string; meta: any }[] = []
  const DB = { prepare: (sql: string) => { let args: any[] = []; const st: any = {
    bind: (...values: any[]) => { args = values; return st },
    run: async () => { assert.match(sql, /INSERT INTO system_logs/); rows.push({ level: args[0], cron: args[1], message: args[2], meta: JSON.parse(args[3]) }); return { success: true } },
  }; return st } }
  const { kv, store } = memoryKv()
  const json = { get: async (k: string, type?: string) => { const v = await kv.get(k); return v && type === 'json' ? JSON.parse(v as string) : v }, put: kv.put }
  const env: any = { DB, KV: json, DISCORD_WEBHOOK_URL: 'https://discord.test/hook', ...extra }
  return { env, rows, store }
}

async function captureWarns<T>(run: () => Promise<T>): Promise<{ result: T; warns: string[] }> {
  const warns: string[] = []
  const warn = console.warn
  console.warn = (...args: unknown[]) => { warns.push(args.map(String).join(' ')) }
  try { return { result: await run(), warns } } finally { console.warn = warn }
}

for (const [name, handler, expected, warnPattern] of [
  ['fetch reject', async () => { throw Object.assign(new TypeError('connect ECONNREFUSED https://discord.test/hook'), { code: 'ECONNREFUSED' }) },
    'not_sent:delivery_failed', /^\[OperatorAlert\] discord failed: TypeError:ECONNREFUSED$/],
  ['non-2xx (429)', async () => new Response('rate limited', { status: 429 }), 'not_sent:delivery_failed', /^\[OperatorAlert\] discord HTTP 429$/],
  ['non-2xx (500)', async () => new Response('', { status: 500 }), 'not_sent:delivery_failed', /^\[OperatorAlert\] discord HTTP 500$/],
  ['hang', () => new Promise<Response>(() => {}), 'timeout', null],
] as const) {
  test(`ALERT-CH: a ${name} is not delivered and is recorded in ops system_logs`, async () => {
    const f = alertEnv()
    await withFetch(handler as (url: string) => Promise<Response>, async (calls) => {
      const { result, warns } = await captureWarns(() => name === 'hang'
        ? sendOperatorAlert(f.env, 'hello', 20)
        : sendOperatorAlertBestEffort(f.env, 'screener-v2-missing', 'hello'))
      assert.equal(result, expected)
      assert.equal(calls.length, 1)
      if (warnPattern) assert.ok(warns.some((line) => warnPattern.test(line)), warns.join('\n'))
      // Item 4: the webhook URL never reaches the log line.
      assert.ok(warns.every((line) => !line.includes('discord.test/hook')), warns.join('\n'))
      if (name !== 'hang') {
        assert.deepEqual(f.rows.map((row) => [row.level, row.cron, row.message]),
          [['warn', 'operator-alert', `operator alert not sent (${expected}) source=screener-v2-missing`]])
        assert.equal(f.rows[0].meta.message, '[screener-v2-missing] hello')
      }
    })
  })
}

test('ALERT-CH: a hung send through the best-effort path is recorded as timeout', async () => {
  const f = alertEnv()
  await withFetch(() => new Promise<Response>(() => {}), async () => {
    // The best-effort path uses the 5 s default; a fake timer keeps the test fast.
    const realSetTimeout = globalThis.setTimeout
    globalThis.setTimeout = ((fn: () => void) => realSetTimeout(fn, 1)) as typeof setTimeout
    try {
      assert.equal(await sendOperatorAlertBestEffort(f.env, 'pointer-change', 'hello'), 'timeout')
    } finally { globalThis.setTimeout = realSetTimeout }
    assert.deepEqual(f.rows.map((row) => row.message), ['operator alert not sent (timeout) source=pointer-change'])
  })
})

test('ALERT-CH: no channel configured is recorded in ops system_logs, not silent', async () => {
  const f = alertEnv({ DISCORD_WEBHOOK_URL: undefined, ADMIN_EMAIL: 'wei@example.com' })
  await withFetch(ok, async (calls) => {
    assert.equal(await sendOperatorAlertBestEffort(f.env, 'market-data-coverage', 'hello'), 'not_sent:no_channel_configured')
    assert.equal(calls.length, 0)
    assert.deepEqual(f.rows.map((row) => [row.cron, row.message]),
      [['operator-alert', 'operator alert not sent (not_sent:no_channel_configured) source=market-data-coverage']])
  })
  // Without an ops binding the record falls back to console.warn.
  const { warns } = await captureWarns(() => sendOperatorAlertBestEffort({}, 'pointer-change', 'hello'))
  assert.deepEqual(warns, ['[OperatorAlert] operator alert not sent (not_sent:no_channel_configured) source=pointer-change'])
})

test('ALERT-CH: secrets in free text are masked before the send and in the not-sent record', async () => {
  const f = alertEnv()
  await withFetch(async () => new Response('', { status: 500 }), async (calls) => {
    await captureWarns(() => sendOperatorAlertBestEffort(f.env, 'scheduler',
      'lastError: fetch https://discord.test/hook failed; Authorization: Bearer abc.def.ghi; api_key=sk-12345678'))
    const sent = JSON.parse(String(calls[0].init?.body)).content as string
    for (const text of [sent, f.rows[0].meta.message]) {
      assert.ok(!text.includes('discord.test/hook'), text)
      assert.ok(!text.includes('abc.def.ghi'), text)
      assert.ok(!text.includes('sk-12345678'), text)
    }
  })
})

test('ALERT-CH: once per event: a failed send is retried by the next run up to the cap; delivered and channel-less are final', async () => {
  const f = alertEnv()
  let status = 503
  await withFetch(async () => new Response(null, { status }), async (calls) => {
    await captureWarns(async () => {
      assert.equal(await sendOperatorAlertOnce(f.env, 'k1', 'screener-v2-missing', 'hello'), 'not_sent:delivery_failed')
      // A later run that already holds the site's claim retries only a failed send.
      assert.equal(await sendOperatorAlertOnce(f.env, 'never-sent', 'screener-v2-missing', 'hello', { retryOnly: true }), 'skipped')
      status = 204
      assert.equal(await sendOperatorAlertOnce(f.env, 'k1', 'screener-v2-missing', 'hello', { retryOnly: true }), 'discord')
      assert.equal(await sendOperatorAlertOnce(f.env, 'k1', 'screener-v2-missing', 'hello', { retryOnly: true }), 'skipped')
      assert.equal(calls.length, 2)
      // A channel that keeps failing stops after OPERATOR_ALERT_MAX_ATTEMPTS sends.
      status = 500
      for (let i = 0; i < OPERATOR_ALERT_MAX_ATTEMPTS + 2; i++) await sendOperatorAlertOnce(f.env, 'k2', 'pointer-change', 'hello')
      assert.equal(calls.length, 2 + OPERATOR_ALERT_MAX_ATTEMPTS)
      assert.equal(JSON.parse(f.store.get('operator-alert:k2')!).state, 'gave_up')
    })
  })
  // No channel: recorded once, never retried.
  const g = alertEnv({ DISCORD_WEBHOOK_URL: undefined })
  await withFetch(ok, async () => {
    assert.equal(await sendOperatorAlertOnce(g.env, 'k3', 'pointer-change', 'hello'), 'not_sent:no_channel_configured')
    assert.equal(await sendOperatorAlertOnce(g.env, 'k3', 'pointer-change', 'hello'), 'skipped')
    assert.equal(g.rows.length, 1)
  })
  // No KV, or a failing marker read: nothing is sent (every run would page).
  await withFetch(ok, async (calls) => {
    assert.equal(await sendOperatorAlertOnce({ DISCORD_WEBHOOK_URL: 'https://discord.test/hook' }, 'k4', 's', 'hello'), 'skipped')
    const h = alertEnv()
    h.env.KV.get = async () => { throw new Error('KV down') }
    const { result } = await captureWarns(() => sendOperatorAlertOnce(h.env, 'k5', 's', 'hello'))
    assert.equal(result, 'skipped')
    assert.equal(calls.length, 0)
  })
})

// ---- round 3 --------------------------------------------------------------------------------------

const schedulerFailure = { status: 'error' as const, summary: 'boom', error: 'Error: boom', duration_ms: 1, run_date: '2026-11-21' }
const discordEnv = { DISCORD_WEBHOOK_URL: 'https://discord.test/hook' }
const schedulerKey = 'cron:alert:storage-health-check:2026-11-21'

test('R3-1: a scheduler failure whose send fails is retried by the next error log through the marker, then never again', async () => {
  let status = 429
  await withFetch(async () => new Response(null, { status }), async (calls) => {
    const { kv, store } = memoryKv()
    await captureWarns(async () => {
      await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
      assert.equal(calls.length, 1)
      assert.equal(store.get(schedulerKey), '1', 'the event is claimed on its first error log')
      assert.deepEqual(markerOf(store, schedulerKey), { state: 'failed', attempts: 1, result: 'not_sent:delivery_failed' })
      status = 204
      await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
      assert.equal(calls.length, 2)
      assert.equal(JSON.parse(store.get(`operator-alert:${schedulerKey}`)!).state, 'sent')
      await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
      assert.equal(calls.length, 2)
    })
  })
})

test('R3-1: a channel that keeps failing gets at most OPERATOR_ALERT_MAX_ATTEMPTS sends per scheduler event', async () => {
  await withFetch(async () => new Response(null, { status: 429 }), async (calls) => {
    const { kv, store } = memoryKv()
    await captureWarns(async () => {
      for (let i = 0; i < OPERATOR_ALERT_MAX_ATTEMPTS + 3; i++) await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
    })
    assert.equal(calls.length, OPERATOR_ALERT_MAX_ATTEMPTS)
    assert.deepEqual(markerOf(store, schedulerKey),
      { state: 'gave_up', attempts: OPERATOR_ALERT_MAX_ATTEMPTS, result: 'not_sent:delivery_failed' })
  })
})

test('R3-1: a timed-out scheduler send counts as failed and is retried', async () => {
  let hang = true
  await withFetch(async () => hang ? new Promise<Response>(() => {}) : new Response(null, { status: 204 }), async (calls) => {
    const { kv, store } = memoryKv()
    await captureWarns(() => withFastTimers(() => logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)))
    assert.deepEqual(markerOf(store, schedulerKey), { state: 'failed', attempts: 1, result: 'timeout' })
    hang = false
    await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
    assert.equal(calls.length, 2)
    assert.equal(JSON.parse(store.get(`operator-alert:${schedulerKey}`)!).state, 'sent')
  })
})

test('R3-1: once the logger\'s 24 h key is gone, a new error of the same task is a new event, even after a delivered alert', async () => {
  await withFetch(async () => new Response(null, { status: 204 }), async (calls) => {
    const { kv, store } = memoryKv()
    await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
    await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
    assert.equal(calls.length, 1)
    store.delete(schedulerKey)   // the 24 h key expired
    await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
    assert.equal(calls.length, 2)
    assert.deepEqual(markerOf(store, schedulerKey), { state: 'sent', attempts: 1, result: 'discord' })
  })
})

test('R3-2: masking runs before the cut, so a secret cut at the 1900-character boundary does not leak a fragment', async () => {
  const hook = 'https://discord.test/hook/0123456789abcdef0123456789abcdef'
  const f = alertEnv({ DISCORD_WEBHOOK_URL: hook })
  const prefix = '[scheduler] '
  // The webhook value straddles the cut: before the fix, the cut fragment no longer matched the secret.
  // 30 characters of the URL land before the cut ('https://discord.test/hook/0123').
  const message = 'x'.repeat(1900 - prefix.length - 'lastError: '.length - 30) + `lastError: ${hook} failed`
  await withFetch(ok, async (calls) => {
    assert.equal(await sendOperatorAlertBestEffort(f.env, 'scheduler', message), 'discord')
    const content = JSON.parse(String(calls[0].init?.body)).content as string
    assert.ok(content.length <= 1900)
    assert.ok(!content.includes('discord.test/hook/0123'), content.slice(-60))
    assert.ok(content.includes('***'), content.slice(-60))
  })
})

test('R3-3: the attempt is claimed before the send, so a run cut off before recording retries instead of losing it', async () => {
  const f = alertEnv()
  const markers: unknown[] = []
  await withFetch(async () => {
    markers.push(markerOf(f.store, 'k-claim'))
    return new Response(null, { status: 204 })
  }, async (calls) => {
    assert.equal(await sendOperatorAlertOnce(f.env, 'k-claim', 'pointer-change', 'hello'), 'discord')
    assert.deepEqual(markers, [{ state: 'failed', attempts: 1, result: 'pending' }], 'claimed before the fetch')
    assert.equal(JSON.parse(f.store.get('operator-alert:k-claim')!).state, 'sent')
    // A run that claimed and sent but never recorded (cut off): the next run still sees it due.
    const { due: cut, deferred } = await claimOperatorAlertKeys(f.env, [{ key: 'k-cut' }])
    assert.deepEqual(deferred, [])
    assert.deepEqual(cut.map(({ key, attempt }) => ({ key, attempt })), [{ key: 'k-cut', attempt: 1 }])
    assert.equal(await sendOperatorAlertOnce(f.env, 'k-cut', 'pointer-change', 'hello', { retryOnly: true }), 'discord')
    assert.equal(calls.length, 2)
    // The late result of the cut-off attempt does not overwrite the newer one.
    await recordOperatorAlertResult(f.env, cut, 'timeout')
    assert.deepEqual(markerOf(f.store, 'k-cut'), { state: 'sent', attempts: 2, result: 'discord' })
  })
})

test('R3-4: event keys for free text are bounded: <source>:<sha256 first 32 hex>', async () => {
  const long = 'pointer changed: champion:GNN -> ' + 'a'.repeat(2000)
  const key = await operatorAlertEventKey('pointer-change', long)
  assert.match(key, /^pointer-change:[0-9a-f]{32}$/)
  assert.equal(key, await operatorAlertEventKey('pointer-change', long), 'deterministic')
  assert.notEqual(key, await operatorAlertEventKey('pointer-change', long + 'b'))
  assert.ok(new TextEncoder().encode(`operator-alert:${key}`).length <= 512)
})

test('R3-5: markers live 14 days, long enough for five once-a-day retries across a long closure', async () => {
  const { kv, ttls } = memoryKv()
  await withFetch(async () => new Response(null, { status: 500 }), async () => {
    await captureWarns(() => sendOperatorAlertOnce({ ...discordEnv, KV: kv } as any, 'k-ttl', 'pointer-change', 'hello'))
  })
  assert.equal(OPERATOR_ALERT_MARKER_TTL_SECONDS, 14 * 86400)
  assert.equal(ttls.get('operator-alert:k-ttl'), OPERATOR_ALERT_MARKER_TTL_SECONDS)
})

// ---- round 4 --------------------------------------------------------------------------------------

/** KV whose put fails per a predicate (KV's one-write-per-second limit answers 429). */
function flakyKv(failPut: (key: string, nth: number) => boolean) {
  const { kv, store } = memoryKv()
  const puts: string[] = []
  const flaky = {
    get: kv.get,
    async put(key: string, value: string, options?: { expirationTtl?: number }) {
      puts.push(key)
      if (failPut(key, puts.filter((k) => k === key).length)) throw new Error('KV PUT failed: 429 Too Many Requests')
      return kv.put(key, value, options)
    },
  } as unknown as KVNamespace
  return { kv: flaky, store, puts }
}

async function withKvRetryDelay<T>(ms: number, run: () => Promise<T>): Promise<T> {
  setOperatorAlertKvRetryDelayMsForTest(ms)
  try { return await run() } finally { setOperatorAlertKvRetryDelayMsForTest() }
}

test('R4-1: a 429 on the result write (same key as the claim, < 1 s apart) is retried after the delay and the marker ends sent', async () => {
  assert.equal(OPERATOR_ALERT_KV_RETRY_DELAY_MS, 1100)
  // put #1 = claim, put #2 = result (429), put #3 = the retry.
  const { kv, store, puts } = flakyKv((key, nth) => key === 'operator-alert:k-429' && nth === 2)
  await withFetch(ok, async (calls) => {
    const started = Date.now()
    const { result, warns } = await captureWarns(() => withKvRetryDelay(30,
      () => sendOperatorAlertOnce({ ...discordEnv, KV: kv } as any, 'k-429', 'pointer-change', 'hello')))
    assert.equal(result, 'discord')
    assert.ok(Date.now() - started >= 25, 'the rewrite waited for the delay')
    assert.equal(calls.length, 1)
    assert.equal(puts.filter((k) => k === 'operator-alert:k-429').length, 3)
    assert.deepEqual(markerOf(store, 'k-429'), { state: 'sent', attempts: 1, result: 'discord' })
    assert.deepEqual(warns, [], 'a rewrite that succeeds does not warn')
  })
  // Both result writes failing: one warn, the marker keeps the claim (pending = retried next run).
  const twice = flakyKv((key, nth) => key === 'operator-alert:k-429b' && nth >= 2)
  await withFetch(ok, async () => {
    const { warns } = await captureWarns(() => withKvRetryDelay(1,
      () => sendOperatorAlertOnce({ ...discordEnv, KV: twice.kv } as any, 'k-429b', 'pointer-change', 'hello')))
    assert.deepEqual(warns, ['[OperatorAlert] marker write failed: Error'])
    assert.deepEqual(markerOf(twice.store, 'k-429b'), { state: 'failed', attempts: 1, result: 'pending' })
  })
})

test('R4-2: a claim that cannot be written (after its retry) is not sent: deferred and recorded', async () => {
  const f = alertEnv()
  f.env.KV = flakyKv((key) => key === 'operator-alert:k-claim-fail').kv
  await withFetch(ok, async (calls) => {
    const { result } = await captureWarns(() => withKvRetryDelay(1,
      () => sendOperatorAlertOnce(f.env, 'k-claim-fail', 'screener-v2-missing', 'hello', { newEvent: true })))
    assert.equal(result, 'not_sent:deferred')
    assert.equal(calls.length, 0, 'nothing sent without a claim')
    assert.deepEqual(f.rows.map((row) => [row.cron, row.message]),
      [['operator-alert', 'operator alert not sent (not_sent:deferred) source=screener-v2-missing']])
  })
  // A claim that succeeds on its retry is sent normally.
  const g = alertEnv()
  g.env.KV = flakyKv((key, nth) => key === 'operator-alert:k-claim-once' && nth === 1).kv
  await withFetch(ok, async (calls) => {
    assert.equal(await withKvRetryDelay(1, () => sendOperatorAlertOnce(g.env, 'k-claim-once', 's', 'hello')), 'discord')
    assert.equal(calls.length, 1)
  })
})

test('R4-3: scheduler: a dedup key that cannot be written sends nothing (bounded), and a failed read never re-pages a sent alert', async () => {
  await withFetch(ok, async (calls) => {
    const { kv } = flakyKv((key) => key === schedulerKey)
    for (let i = 0; i < 5; i++) await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
    assert.equal(calls.length, 0)
  })
  await withFetch(ok, async (calls) => {
    const { kv, store } = memoryKv()
    await logSchedulerRunResult(kv, 'storage-health-check', schedulerFailure, discordEnv)
    assert.equal(calls.length, 1)
    const sent = store.get(`operator-alert:${schedulerKey}`)
    const broken = { get: async (key: string) => { if (key === schedulerKey) throw new Error('KV down'); return store.get(key) ?? null }, put: kv.put } as unknown as KVNamespace
    await logSchedulerRunResult(broken, 'storage-health-check', schedulerFailure, discordEnv)
    assert.equal(calls.length, 1)
    assert.equal(store.get(`operator-alert:${schedulerKey}`), sent, 'the sent marker is untouched')
  })
})

test('R4-4: when masking throws, the placeholder is sent instead of the original text', async () => {
  let reads = 0
  const env: any = {
    DISCORD_WEBHOOK_URL: 'https://discord.test/hook',
    // Throws on the first read only (the best-effort masking); the send's own masking then works.
    get INTERNAL_API_TOKEN(): string { if (reads++ === 0) throw new Error('env unavailable'); return 'token-value-123456' },
  }
  await withFetch(ok, async (calls) => {
    assert.equal(await sendOperatorAlertBestEffort(env, 'scheduler', 'lastError: token-value-123456 leaked'), 'discord')
    const content = JSON.parse(String(calls[0].init?.body)).content as string
    assert.equal(content, '[scheduler] alert text unavailable (masking failed)')
  })
})
