import assert from 'node:assert/strict'
import test from 'node:test'
import type { Bindings } from '../types'
import {
  checkLiveIntakeIntradayHeartbeat,
  LIVE_INTAKE_HEARTBEAT_KV_KEY,
  LIVE_INTAKE_MISSED_THRESHOLD,
  recordLiveIntakeHeartbeat,
} from './liveIntakeHeartbeat'
import { runLiveIntakeTriggerTask } from './liveIntakeTrigger'

class MemoryKv {
  store = new Map<string, string>()

  async get(key: string): Promise<string | null> {
    return this.store.get(key) ?? null
  }

  async put(key: string, value: string): Promise<void> {
    this.store.set(key, value)
  }

  async delete(key: string): Promise<void> {
    this.store.delete(key)
  }
}

function makeEnv(kv: MemoryKv, overrides: Record<string, unknown> = {}): Bindings {
  return {
    ML_CONTROLLER_URL: 'https://controller.invalid',
    ML_CONTROLLER_SECRET: 'ctrl-secret-test',
    KV: kv as unknown as KVNamespace,
    ...overrides,
  } as unknown as Bindings
}

test('W3 Scenario 6 (not called at all): 3 consecutive missed passes -> exactly 1 alert, 4th/5th deduped, recovery resets', async () => {
  const kv = new MemoryKv()
  const env = makeEnv(kv)
  const alerts: Array<{ source: string; message: string }> = []
  const sendAlert = async (_e: unknown, source: string, message: string) => {
    alerts.push({ source, message })
    return 'discord'
  }
  const readExecOpen = async () => ({ controlOpen: true, leaseLastSuccessAt: null })

  // 09:01 TW (1 missed) -> 0 alerts
  const r1 = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:01:00Z'), // 09:01 TW (Friday)
    sendAlert,
    readExecutionControlAndLease: readExecOpen,
  })
  assert.equal(r1.status, 'ok')
  assert.equal(r1.alerted, false)
  assert.equal(alerts.length, 0)

  // 09:02 TW (2 missed) -> 0 alerts
  const r2 = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:02:00Z'),
    sendAlert,
    readExecutionControlAndLease: readExecOpen,
  })
  assert.equal(r2.status, 'ok')
  assert.equal(alerts.length, 0)

  // 09:03 TW (3 consecutive missed passes without ever being called!) -> 1 alert!
  const r3 = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:03:00Z'),
    sendAlert,
    readExecutionControlAndLease: readExecOpen,
  })
  assert.equal(r3.status, 'alerted')
  assert.equal(r3.alerted, true)
  assert.equal(r3.missedPasses, 3)
  assert.equal(alerts.length, 1)
  assert.equal(alerts[0].source, 'live-intake-heartbeat')
  assert.match(alerts[0].message, /2027-01-15/)
  assert.match(alerts[0].message, /連續 3 輪/)

  // 09:04 TW (4 missed, same incident) -> deduped, STILL 1 alert!
  const r4 = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:04:00Z'),
    sendAlert,
    readExecutionControlAndLease: readExecOpen,
  })
  assert.equal(r4.status, 'stalled_already_alerted')
  assert.equal(r4.alerted, false)
  assert.equal(alerts.length, 1)

  // Recovery at 09:05 TW -> clears stall latch; a NEW 3-minute outage at 09:08 TW alerts again!
  await recordLiveIntakeHeartbeat(kv as unknown as KVNamespace, {
    now: new Date('2027-01-15T01:05:00Z'),
    status: 'ok',
  })
  const rRecovered = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:05:30Z'),
    sendAlert,
    readExecutionControlAndLease: readExecOpen,
  })
  assert.equal(rRecovered.status, 'ok')
  assert.equal(alerts.length, 1)

  const rNewOutage = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:08:00Z'),
    sendAlert,
    readExecutionControlAndLease: readExecOpen,
  })
  assert.equal(rNewOutage.status, 'alerted')
  assert.equal(alerts.length, 2)
})

test('W3 Scenario 6 (errors & timeouts): 3 consecutive failures via trigger -> 1 alert from independent heartbeat', async () => {
  const kv = new MemoryKv()
  const env = makeEnv(kv)
  const alerts: string[] = []
  const sendAlert = async (_e: unknown, _source: string, message: string) => {
    alerts.push(message)
    return 'discord'
  }
  const readExecClosed = async () => ({ controlOpen: false, leaseLastSuccessAt: null })

  // 09:10 ok
  await runLiveIntakeTriggerTask(env, {
    mode: 'normal',
    now: new Date('2027-01-15T01:10:00Z'),
    fetchFn: (async () => Response.json({ status: 'ok', mode: 'normal', counts: {} })) as typeof fetch,
  })
  // 09:11, 09:12, 09:13 fail with 503 / timeout
  for (const [minute, err] of [
    ['11', new Error('boom')],
    ['12', Object.assign(new Error('timed out'), { name: 'TimeoutError' })],
    ['13', new Error('http_503')],
  ] as const) {
    await assert.rejects(() => runLiveIntakeTriggerTask(env, {
      mode: 'normal',
      now: new Date(`2027-01-15T01:${minute}:00Z`),
      fetchFn: (async () => { throw err }) as typeof fetch,
    }))
  }

  const check = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:13:05Z'),
    sendAlert,
    readExecutionControlAndLease: readExecClosed,
  })
  assert.equal(check.status, 'alerted')
  assert.equal(check.missedPasses, 3)
  assert.equal(alerts.length, 1)
})

test('W3: disabled (idle), holiday, weekend, and outside-session never fire false alerts', async () => {
  const kv = new MemoryKv()
  const env = makeEnv(kv)
  let alertCount = 0
  const sendAlert = async () => { alertCount += 1; return 'discord' }
  const readExecClosed = async () => ({ controlOpen: false, leaseLastSuccessAt: null })

  // Switch off (idle)
  await recordLiveIntakeHeartbeat(kv as unknown as KVNamespace, {
    now: new Date('2027-01-15T01:00:00Z'),
    status: 'idle',
  })
  const disabled = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:10:00Z'),
    sendAlert,
    readExecutionControlAndLease: readExecClosed,
  })
  assert.equal(disabled.status, 'disabled')

  // Holiday
  await kv.put('holiday:2027-01-15', '1')
  const holiday = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:10:00Z'),
    sendAlert,
    readExecutionControlAndLease: async () => ({ controlOpen: true, leaseLastSuccessAt: null }),
  })
  assert.equal(holiday.status, 'not_trading_day')

  // Weekend (Saturday 2027-01-16)
  const weekend = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-16T01:10:00Z'),
    sendAlert,
    readExecutionControlAndLease: async () => ({ controlOpen: true, leaseLastSuccessAt: null }),
  })
  assert.equal(weekend.status, 'not_trading_day')

  // Outside session (13:35 TW)
  await kv.delete('holiday:2027-01-15')
  const afterClose = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T05:35:00Z'),
    sendAlert,
    readExecutionControlAndLease: async () => ({ controlOpen: true, leaseLastSuccessAt: null }),
  })
  assert.equal(afterClose.status, 'outside_session')
  assert.equal(alertCount, 0)
})

test('W2 trigger: live-intake skips 13:31-13:59 TW without waking controller, while live-intake-close sends mode=close', async () => {
  const kv = new MemoryKv()
  const env = makeEnv(kv)
  const calls: Array<{ url: string; body: string }> = []
  const fetchFn = (async (url, init) => {
    calls.push({ url: String(url), body: String(init?.body ?? '') })
    return Response.json({ status: 'ok', mode: JSON.parse(String(init?.body ?? '{}')).mode, counts: {} })
  }) as typeof fetch

  // 13:31 TW on normal mode -> skipped without calling controller!
  const skipped = await runLiveIntakeTriggerTask(env, {
    mode: 'normal',
    now: new Date('2027-01-15T05:31:00Z'),
    fetchFn,
  })
  assert.match(skipped, /^SKIPPED:/)
  assert.equal(calls.length, 0)

  // 13:35 TW on close mode -> calls controller POST /live/intake/run {mode:"close"}
  const closeOut = await runLiveIntakeTriggerTask(env, {
    mode: 'close',
    now: new Date('2027-01-15T05:35:00Z'),
    fetchFn,
  })
  assert.equal(calls.length, 1)
  assert.equal(calls[0].url, 'https://controller.invalid/live/intake/run')
  assert.deepEqual(JSON.parse(calls[0].body), { mode: 'close' })
  assert.equal(JSON.parse(closeOut).mode, 'close')
  assert.equal(LIVE_INTAKE_MISSED_THRESHOLD, 3)
  assert.ok(LIVE_INTAKE_HEARTBEAT_KV_KEY.length > 0)
})

test('F1: live-intake-close throws and emits 1 alert on blocked/error/already_running/HTTP error; retries ok cleanly', async () => {
  const kv = new MemoryKv()
  const env = makeEnv(kv)
  const alerts: Array<{ source: string; message: string }> = []
  const sendAlert = async (_e: unknown, source: string, message: string) => {
    alerts.push({ source, message })
    return 'discord'
  }
  const t1335 = new Date('2027-01-15T05:35:00Z') // 13:35 TW

  // blocked -> throws + emits 1 alert
  await assert.rejects(
    () => runLiveIntakeTriggerTask(env, {
      mode: 'close',
      now: t1335,
      sendAlert,
      fetchFn: (async () => Response.json({ status: 'blocked', mode: 'close', reason: 'lease_unavailable', counts: {} })) as typeof fetch,
    }),
    /live_intake_close_failed/,
  )
  assert.equal(alerts.length, 1)
  assert.equal(alerts[0].source, 'live-intake-close')
  assert.match(alerts[0].message, /2027-01-15/)
  assert.match(alerts[0].message, /blocked:lease_unavailable/)

  // Same blocked reason again on 13:37 retry -> still throws, alert deduped!
  await assert.rejects(
    () => runLiveIntakeTriggerTask(env, {
      mode: 'close',
      now: new Date('2027-01-15T05:37:00Z'),
      sendAlert,
      fetchFn: (async () => Response.json({ status: 'blocked', mode: 'close', reason: 'lease_unavailable', counts: {} })) as typeof fetch,
    }),
    /live_intake_close_failed/,
  )
  assert.equal(alerts.length, 1)

  // already_running / error / HTTP 500 -> each throws + alerts once per distinct reason
  await assert.rejects(
    () => runLiveIntakeTriggerTask(env, {
      mode: 'close',
      now: t1335,
      sendAlert,
      fetchFn: (async () => Response.json({ status: 'already_running', mode: 'close', reason: 'already_running', counts: {} })) as typeof fetch,
    }),
    /live_intake_close_failed/,
  )
  assert.equal(alerts.length, 2)

  await assert.rejects(
    () => runLiveIntakeTriggerTask(env, {
      mode: 'close',
      now: t1335,
      sendAlert,
      fetchFn: (async () => new Response('boom', { status: 503 })) as typeof fetch,
    }),
    /live_intake_controller_http_503/,
  )
  assert.equal(alerts.length, 3)

  // 13:40 retry succeeds cleanly (ok / idle) -> does NOT throw or alert
  const okRetry = await runLiveIntakeTriggerTask(env, {
    mode: 'close',
    now: new Date('2027-01-15T05:40:00Z'),
    sendAlert,
    fetchFn: (async () => Response.json({ status: 'ok', mode: 'close', counts: {} })) as typeof fetch,
  })
  assert.equal(JSON.parse(okRetry).status, 'ok')
  assert.equal(alerts.length, 3)
})

test('F2: repeating 3-minute cycle timeout -> already_running -> takeover emits 1 alert within 10 minutes', async () => {
  const kv = new MemoryKv()
  const env = makeEnv(kv)
  const alerts: Array<{ minute: number; message: string }> = []
  const readExec = async () => ({ controlOpen: true, leaseLastSuccessAt: '2027-01-15T01:00:00.000Z' })

  // 09:00 TW: initial normal success
  const initRec = await recordLiveIntakeHeartbeat(kv as unknown as KVNamespace, {
    now: new Date('2027-01-15T01:00:00Z'),
    status: 'ok',
    mode: 'normal',
    expired_lease_takeover: false,
  })
  assert.equal(initRec.last_success_at, '2027-01-15T01:00:00.000Z')
  assert.equal(initRec.consecutive_failures, 0)

  // Simulate repeating 3-minute cycle across 15 minutes (09:01..09:15 TW):
  // min % 3 === 1 -> timeout
  // min % 3 === 2 -> already_running (must NOT reset failure counter or advance last_success_at!)
  // min % 3 === 0 -> takeover ok (reconcile_only, expired_lease_takeover=true; must NOT count as success!)
  let firstAlertMinute: number | null = null
  for (let m = 1; m <= 15; m++) {
    const ts = new Date(`2027-01-15T01:${String(m).padStart(2, '0')}:00Z`)
    if (m % 3 === 1) {
      await assert.rejects(() => runLiveIntakeTriggerTask(env, {
        mode: 'normal',
        now: ts,
        fetchFn: (async () => { throw Object.assign(new Error('timed out'), { name: 'TimeoutError' }) }) as typeof fetch,
      }))
    } else if (m % 3 === 2) {
      await runLiveIntakeTriggerTask(env, {
        mode: 'normal',
        now: ts,
        fetchFn: (async () => Response.json({ status: 'already_running', mode: 'normal', reason: 'already_running', counts: {} })) as typeof fetch,
      })
    } else {
      await runLiveIntakeTriggerTask(env, {
        mode: 'normal',
        now: ts,
        fetchFn: (async () => Response.json({
          status: 'ok',
          mode: 'reconcile_only',
          expired_lease_takeover: true,
          reason: 'expired_lease_takeover_reconcile_only',
          counts: {},
        })) as typeof fetch,
      })
    }

    // Verify last_success_at NEVER moved off 09:00 and consecutive_failures NEVER reset to 0!
    const stored = JSON.parse((await kv.get(LIVE_INTAKE_HEARTBEAT_KV_KEY))!) as {
      last_success_at: string | null
      consecutive_failures: number
    }
    assert.equal(stored.last_success_at, '2027-01-15T01:00:00.000Z', `minute ${m} must not advance last_success_at`)
    assert.ok(stored.consecutive_failures >= 1, `minute ${m} must not reset consecutive_failures`)

    const check = await checkLiveIntakeIntradayHeartbeat(env, {
      now: new Date(ts.getTime() + 5_000),
      sendAlert: async (_e, _src, message) => {
        alerts.push({ minute: m, message })
        if (firstAlertMinute === null) firstAlertMinute = m
        return 'discord'
      },
      readExecutionControlAndLease: readExec,
    })
    if (m === 3) {
      assert.equal(check.status, 'alerted')
    }
  }

  assert.equal(alerts.length, 1, 'repeating timeout->already_running->takeover cycle must emit exactly 1 alert')
  assert.ok(firstAlertMinute !== null && firstAlertMinute <= 10, `expected alert within 10 minutes, got minute ${firstAlertMinute}`)
})

test('R3: 3 consecutive time_budget_exceeded passes with remaining unsent orders trigger 1 heartbeat alert; 0 remaining does NOT alert', async () => {
  const kv = new MemoryKv()
  const env = makeEnv(kv)
  const alerts: string[] = []
  const readExec = async () => ({ controlOpen: true, leaseLastSuccessAt: '2027-01-15T01:00:00.000Z' })

  // 09:00 TW: initial success
  await recordLiveIntakeHeartbeat(kv as unknown as KVNamespace, {
    now: new Date('2027-01-15T01:00:00Z'),
    status: 'ok',
    mode: 'normal',
  })

  // Case A: 3 consecutive passes where time_budget_exceeded=true AND remaining_unsent_count=1
  // (e.g. 46s paper-order read with 1 unsent sell) -> MUST NOT reset failures, MUST alert on pass 3!
  for (let m = 1; m <= 3; m++) {
    const ts = new Date(`2027-01-15T01:0${m}:00Z`)
    await runLiveIntakeTriggerTask(env, {
      mode: 'normal',
      now: ts,
      fetchFn: (async () => Response.json({
        status: 'timeout',
        mode: 'normal',
        reason: 'pass_time_budget_exceeded_unsent_remaining',
        time_budget_exceeded: true,
        remaining_unsent_count: 1,
        counts: { deferred: 1 },
      })) as typeof fetch,
    })
    const stored = JSON.parse((await kv.get(LIVE_INTAKE_HEARTBEAT_KV_KEY))!) as {
      last_success_at: string | null
      consecutive_failures: number
    }
    assert.equal(stored.last_success_at, '2027-01-15T01:00:00.000Z', `pass ${m} must not advance last_success_at`)
    assert.equal(stored.consecutive_failures, m, `pass ${m} must increment consecutive_failures`)
  }

  const alertedCheck = await checkLiveIntakeIntradayHeartbeat(env, {
    now: new Date('2027-01-15T01:03:05Z'),
    sendAlert: async (_e, _src, message) => { alerts.push(message); return 'discord' },
    readExecutionControlAndLease: readExec,
  })
  assert.equal(alertedCheck.status, 'alerted')
  assert.equal(alerts.length, 1)

  // Also test defensive path: even if controller returned status:'ok' with time_budget_exceeded:true & remaining_unsent_count:1,
  // recordLiveIntakeHeartbeat MUST still treat it as timeout!
  const defensiveRec = await recordLiveIntakeHeartbeat(kv as unknown as KVNamespace, {
    now: new Date('2027-01-15T01:04:00Z'),
    status: 'ok',
    mode: 'normal',
    time_budget_exceeded: true,
    remaining_unsent_count: 1,
  })
  assert.equal(defensiveRec.last_status, 'timeout')
  assert.equal(defensiveRec.consecutive_failures, 4)

  // Case B: time_budget_exceeded=true BUT remaining_unsent_count=0 (all orders already processed) ->
  // counts as success, resets consecutive_failures, does NOT alert!
  const kvZero = new MemoryKv()
  const envZero = makeEnv(kvZero)
  const alertsZero: string[] = []
  for (let m = 1; m <= 3; m++) {
    const ts = new Date(`2027-01-15T01:0${m}:00Z`)
    await runLiveIntakeTriggerTask(envZero, {
      mode: 'normal',
      now: ts,
      fetchFn: (async () => Response.json({
        status: 'ok',
        mode: 'normal',
        reason: 'pass_time_budget_exceeded',
        time_budget_exceeded: true,
        remaining_unsent_count: 0,
        counts: {},
      })) as typeof fetch,
    })
  }
  const okCheck = await checkLiveIntakeIntradayHeartbeat(envZero, {
    now: new Date('2027-01-15T01:03:05Z'),
    sendAlert: async (_e, _src, message) => { alertsZero.push(message); return 'discord' },
    readExecutionControlAndLease: async () => ({ controlOpen: true, leaseLastSuccessAt: '2027-01-15T01:03:00.000Z' }),
  })
  assert.equal(okCheck.status, 'ok')
  assert.equal(alertsZero.length, 0)
})

test('R5: Worker rejects mode=close before continuous_close (09:15 & 13:29 TW) EVEN WITH force=1, allows 13:35 TW', async () => {
  const kv = new MemoryKv()
  await kv.put('trading:live_config', JSON.stringify({ session: { continuous_close: '13:30' } }))
  const env = makeEnv(kv)
  let fetchCalls = 0
  const countingFetch = (async () => {
    fetchCalls += 1
    return Response.json({ status: 'ok', mode: 'close', counts: {} })
  }) as typeof fetch

  // 09:15 TW and 13:29 TW -> rejected WITHOUT calling controller, both with and without force=true!
  for (const iso of ['2027-01-15T01:15:00Z', '2027-01-15T05:29:00Z']) {
    for (const force of [false, true]) {
      await assert.rejects(
        () => runLiveIntakeTriggerTask(env, {
          mode: 'close',
          force,
          now: new Date(iso),
          fetchFn: countingFetch,
        }),
        /close_pass_before_continuous_close/,
        `mode=close at ${iso} force=${force} must be rejected`,
      )
    }
  }
  assert.equal(fetchCalls, 0, 'early mode=close must NEVER call controller')

  // 13:35 TW (>= 13:30 continuous_close) -> calls controller and succeeds!
  const okRes = await runLiveIntakeTriggerTask(env, {
    mode: 'close',
    now: new Date('2027-01-15T05:35:00Z'),
    fetchFn: countingFetch,
  })
  assert.equal(fetchCalls, 1)
  assert.equal(JSON.parse(okRes).status, 'ok')
})

test('W3: default reader really reads the execution DB, so a never-started intake still alerts while live is open', async () => {
  const kv = new MemoryKv()
  await kv.put('db:routing:v1:execution', '{"mode":"d1_only"}')
  const db = {
    prepare: (sql: string) => ({
      first: async () => (sql.includes('live_submission_control_v1') ? { action: 'resume' } : null),
    }),
  }
  const alerts: string[] = []
  const result = await checkLiveIntakeIntradayHeartbeat(
    makeEnv(kv, { DB: db, EXECUTION_DB: db }),
    {
      now: new Date('2027-01-15T01:03:00Z'),
      sendAlert: async (_e: unknown, _s: string, message: string) => {
        alerts.push(message)
        return 'discord'
      },
    },
  )
  assert.equal(result.status, 'alerted')
  assert.equal(alerts.length, 1)
})
