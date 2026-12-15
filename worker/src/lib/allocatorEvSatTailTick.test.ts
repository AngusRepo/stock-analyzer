import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import { buildAdminTriggerTaskMap } from './adminTriggerTaskMap'
import { admitSchedulerExecutionTicket, schedulerDeliveryIdentity } from './schedulerExecutionTickets'
import {
  getNextRunApproxWithPolicy,
  isPostMidnightTailReason,
  shouldRunScheduledTask,
  TASK_POLICIES,
} from './schedulerPolicy'
import { twseHolidayScheduleCacheKey } from './twseHolidayCalendar'

function domainDb(domain: string, filter?: (name: string) => boolean) {
  const sqlite = new DatabaseSync(':memory:')
  const dir = new URL(`../../domain-migrations/${domain}/`, import.meta.url)
  for (const file of readdirSync(dir).filter((name) => name.endsWith('.sql') && (filter?.(name) ?? true)).sort()) {
    sqlite.exec(readFileSync(new URL(file, dir), 'utf8'))
  }
  const db = {
    prepare(sql: string) {
      let args: any[] = []
      const statement = {
        bind(...values: any[]) { args = values; return statement },
        async first() { return sqlite.prepare(sql).get(...args) ?? null },
        async all() { return { results: sqlite.prepare(sql).all(...args), success: true } },
        async run() { return { success: true, meta: { changes: Number(sqlite.prepare(sql).run(...args).changes) } } },
      }
      return statement
    },
  } as unknown as D1Database
  return { sqlite, db }
}

function kvWithState(initial: Record<string, string> = {}) {
  const map = new Map<string, string>(Object.entries(initial))
  const kv = {
    get: async (key: string, type?: string) => {
      const value = map.get(key) ?? null
      return value != null && type === 'json' ? JSON.parse(value) : value
    },
    put: async (key: string, value: string) => { map.set(key, value) },
    delete: async (key: string) => { map.delete(key) },
  } as unknown as KVNamespace
  return { kv, map }
}

function buildRouteFixture(holidays: string[] = []) {
  const ops = domainDb('ops')
  const learning = domainDb('learning')
  const market = domainDb('market', (name) => name.startsWith('0001_'))
  const core = domainDb('core', (name) => name.startsWith('0001_'))
  const paper = domainDb('paper')
  const kvInit: Record<string, string> = {
    'trading:config': JSON.stringify({ l4Distribution: { scope: 'paper' } }),
    [twseHolidayScheduleCacheKey(2026)]: JSON.stringify({
      schemaVersion: 'twse-holiday-schedule-v2',
      year: 2026,
      dates: holidays.length > 0 ? holidays : ['2026-01-01'],
      source: 'test-fixture',
      fetchedAt: '2026-01-01T00:00:00Z',
    }),
    // Cache TWSE ad-hoc check as open for non-holiday dates used in tests so no network fetch occurs.
    'market:twse_adhoc_closure_check:v1:2026-12-11': 'open',
    'market:twse_adhoc_closure_check:v1:2026-12-14': 'open',
    'market:twse_adhoc_closure_check:v1:2026-04-30': 'open',
  }
  for (const h of holidays) kvInit[`holiday:${h}`] = '1'
  const { kv, map } = kvWithState(kvInit)
  const env = {
    LOCAL_AUTH_BYPASS: '1',
    ENVIRONMENT: 'test',
    KV: kv,
    DB: core.db,
    CORE_DB: core.db,
    OPS_DB: ops.db,
    LEARNING_DB: learning.db,
    MARKET_DB: market.db,
    PAPER_DB: paper.db,
    MULTI_D1_ACTIVE_DOMAINS: 'core,ops,learning,market,paper',
    MULTI_D1_STRICT: 'true',
    UPDATE_QUEUE: { send: async () => {} },
  } as any
  const route = createAdminTriggerRoutes({
    buildTaskMap: (c, context) => buildAdminTriggerTaskMap(c, {} as any, context),
  })
  return {
    ops,
    learning,
    market,
    core,
    paper,
    kv,
    map,
    env,
    route,
    close() {
      ops.sqlite.close()
      learning.sqlite.close()
      market.sqlite.close()
      core.sqlite.close()
      paper.sqlite.close()
    },
  }
}

async function triggerWatchdogAt(
  utcIso: string,
  holidays: string[] = [],
  setupFixture?: (fixture: ReturnType<typeof buildRouteFixture>) => Promise<void> | void,
) {
  const f = buildRouteFixture(holidays)
  const logs: string[] = []
  const origNow = Date.now
  const origLog = console.log
  const origFetch = globalThis.fetch
  Date.now = () => Date.parse(utcIso)
  console.log = (...args: unknown[]) => { logs.push(args.map(String).join(' ')) }
  globalThis.fetch = (async () => new Response('[]', { status: 200 })) as typeof fetch
  try {
    await setupFixture?.(f)
    const response = await f.route.request(
      'https://local.test/api/admin/trigger/allocator-ev-lifecycle-watchdog?sync=1',
      { method: 'POST' },
      f.env,
    )
    const body = await response.json() as any
    const twDate = new Date(Date.parse(utcIso) + 8 * 3600_000).toISOString().slice(0, 10)
    const sweepMarker = f.map.get(`evening-chain:root-deadline-sweep:${twDate}`) ?? null
    const eveningRoots = new Map<string, { status: string; last_summary: string | null }>(
      (f.ops.sqlite.prepare(`SELECT business_date, status, last_summary FROM scheduler_execution_tickets_v1 WHERE task='evening-chain'`).all() as Array<{
        business_date: string; status: string; last_summary: string | null
      }>).map((row) => [row.business_date, { status: row.status, last_summary: row.last_summary }]),
    )
    const rootStatus = (date: string) => eveningRoots.get(date) ?? null
    return { status: response.status, body, logs, twDate, sweepMarker, rootStatus }
  } finally {
    Date.now = origNow
    console.log = origLog
    globalThis.fetch = origFetch
    f.close()
  }
}

test('AE-3 B-2: policy sets postMidnightTailUntilHour=2 only on allocator-ev-lifecycle-watchdog', () => {
  assert.equal(TASK_POLICIES['allocator-ev-lifecycle-watchdog'].kind, 'trading_day')
  assert.equal(TASK_POLICIES['allocator-ev-lifecycle-watchdog'].holidayGated, true)
  assert.equal(TASK_POLICIES['allocator-ev-lifecycle-watchdog'].postMidnightTailUntilHour, 2)
  const tailTasks = Object.entries(TASK_POLICIES)
    .filter(([, policy]) => policy.postMidnightTailUntilHour != null)
    .map(([task]) => task)
  assert.deepEqual(tailTasks, ['allocator-ev-lifecycle-watchdog'])
  assert.equal(isPostMidnightTailReason('run; policy=trading_day; post_midnight_tail=2026-12-11'), true)
  assert.equal(isPostMidnightTailReason('run; policy=trading_day'), false)
  assert.equal(isPostMidnightTailReason(undefined), false)
  assert.equal(isPostMidnightTailReason('post_midnight_tail=invalid'), false)
})

// Tasks 1.2.1: Full 8-cell decision matrix (shouldRun, reason, and end-to-end sweep execution)
const DECISION_MATRIX = [
  {
    label: '週五 23:50',
    nowTwIso: '2026-12-11T23:50:00.000Z',
    utcIso: '2026-12-11T15:50:00.000Z',
    holidays: [] as string[],
    expectedShouldRun: true,
    expectedReason: 'run; policy=trading_day',
    expectedSweepCalled: true,
  },
  {
    label: '週六 00:00',
    nowTwIso: '2026-12-12T00:00:00.000Z',
    utcIso: '2026-12-11T16:00:00.000Z',
    holidays: [] as string[],
    expectedShouldRun: true,
    expectedReason: 'run; policy=trading_day; post_midnight_tail=2026-12-11',
    expectedSweepCalled: false,
  },
  {
    label: '週六 01:50',
    nowTwIso: '2026-12-12T01:50:00.000Z',
    utcIso: '2026-12-11T17:50:00.000Z',
    holidays: [] as string[],
    expectedShouldRun: true,
    expectedReason: 'run; policy=trading_day; post_midnight_tail=2026-12-11',
    expectedSweepCalled: false,
  },
  {
    label: '週六 02:00',
    nowTwIso: '2026-12-12T02:00:00.000Z',
    utcIso: '2026-12-11T18:00:00.000Z',
    holidays: [] as string[],
    expectedShouldRun: false,
    expectedReason: 'weekend:2026-12-12; policy=trading_day',
    expectedSweepCalled: false,
  },
  {
    label: '週日 00:30',
    nowTwIso: '2026-12-13T00:30:00.000Z',
    utcIso: '2026-12-12T16:30:00.000Z',
    holidays: [] as string[],
    expectedShouldRun: false,
    expectedReason: 'weekend:2026-12-13; policy=trading_day',
    expectedSweepCalled: false,
  },
  {
    label: '假日前一晚 00:30 (Thu 04-30 trading -> Fri 05-01 holiday)',
    nowTwIso: '2026-05-01T00:30:00.000Z',
    utcIso: '2026-04-30T16:30:00.000Z',
    holidays: ['2026-05-01'],
    expectedShouldRun: true,
    expectedReason: 'run; policy=trading_day; post_midnight_tail=2026-04-30',
    expectedSweepCalled: false,
  },
  {
    label: '假日當天 21:30 (Fri 05-01 holiday)',
    nowTwIso: '2026-05-01T21:30:00.000Z',
    utcIso: '2026-05-01T13:30:00.000Z',
    holidays: ['2026-05-01'],
    expectedShouldRun: false,
    expectedReason: 'holiday:2026-05-01; policy=trading_day',
    expectedSweepCalled: false,
  },
  {
    label: '週一 00:30',
    nowTwIso: '2026-12-14T00:30:00.000Z',
    utcIso: '2026-12-13T16:30:00.000Z',
    holidays: [] as string[],
    expectedShouldRun: true,
    expectedReason: 'run; policy=trading_day',
    expectedSweepCalled: true,
  },
] as const

for (const cell of DECISION_MATRIX) {
  test(`1.2.1 matrix [${cell.label}]: shouldRun=${cell.expectedShouldRun}, sweep=${cell.expectedSweepCalled}`, async () => {
    const { kv } = kvWithState(Object.fromEntries(cell.holidays.map((h) => [`holiday:${h}`, '1'])))
    const decision = await shouldRunScheduledTask({
      task: 'allocator-ev-lifecycle-watchdog',
      kv,
      nowTw: new Date(cell.nowTwIso),
    })
    assert.equal(decision.shouldRun, cell.expectedShouldRun)
    assert.equal(decision.reason, cell.expectedReason)

    const http = await triggerWatchdogAt(cell.utcIso, [...cell.holidays])
    assert.equal(http.status, 200, JSON.stringify(http.body))
    assert.equal(Boolean(http.body.skipped), !cell.expectedShouldRun)
    if (cell.expectedSweepCalled) {
      assert.ok(http.sweepMarker, `expected sweep marker for ${http.twDate}`)
      assert.ok(!http.logs.some((line) => line.includes('sweep skipped: post_midnight_tail')))
    } else {
      assert.equal(http.sweepMarker, null, `sweep must NOT run for ${cell.label}`)
      if (cell.expectedShouldRun) {
        assert.ok(
          http.logs.some((line) => line.includes('sweep skipped: post_midnight_tail')),
          `expected tail skip log, got logs=${JSON.stringify(http.logs)}`,
        )
      }
    }
  })
}

test('1.2.2 sweep scope: Saturday tail tick leaves Tuesday open evening-chain root untouched; Monday tick closes it', async () => {
  const seedOpenTuesdayRoot = async (f: ReturnType<typeof buildRouteFixture>) => {
    await admitSchedulerExecutionTicket(f.ops.db, {
      identity: schedulerDeliveryIdentity(new Headers({
        'X-CloudScheduler-JobName': 'projects/p/locations/asia-east1/jobs/evening-chain',
        'X-CloudScheduler-ScheduleTime': '2026-12-08T13:45:00Z',
      })),
      task: 'evening-chain',
      requestedRunDate: '2026-12-08',
      proposedRunId: 'evening-chain:2026-12-08:r1',
    })
  }

  // Saturday 2026-12-12 00:30 TW (4 calendar days after Tuesday 2026-12-08):
  // B-2 MUST run lifecycle watchdog, MUST skip root deadline sweep, and leave Tuesday root open.
  const sat = await triggerWatchdogAt('2026-12-11T16:30:00.000Z', [], seedOpenTuesdayRoot)
  assert.equal(sat.status, 200)
  assert.equal(Boolean(sat.body.skipped), false)
  assert.equal(sat.sweepMarker, null)
  assert.ok(sat.logs.some((line) => line.includes('sweep skipped: post_midnight_tail')))
  assert.equal(sat.rootStatus('2026-12-08')?.status, 'accepted', 'Saturday tail tick must not close Tuesday open root')

  // Monday 2026-12-14 21:00 TW: normal trading-day tick DOES run sweep and closes Tuesday open root.
  const mon = await triggerWatchdogAt('2026-12-14T13:00:00.000Z', [], seedOpenTuesdayRoot)
  assert.equal(mon.status, 200)
  assert.equal(Boolean(mon.body.skipped), false)
  assert.ok(mon.sweepMarker, 'Monday trading-day tick must record sweep marker')
  assert.equal(mon.rootStatus('2026-12-08')?.status, 'error', 'Monday sweep closes expired Tuesday root')
})

test('B-2 guards: holiday previous day, consecutive holidays, global pause, and non-tail tasks stay blocked', async () => {
  // Friday 2026-05-01 is a holiday -> Saturday 2026-05-02 00:30 TW must NOT run tail!
  const holidayFri = await shouldRunScheduledTask({
    task: 'allocator-ev-lifecycle-watchdog',
    kv: kvWithState({ 'holiday:2026-05-01': '1' }).kv,
    nowTw: new Date('2026-05-02T00:30:00.000Z'),
  })
  assert.equal(holidayFri.shouldRun, false)
  assert.equal(holidayFri.reason, 'weekend:2026-05-02; policy=trading_day')

  // Consecutive holidays Thu 02-12 & Fri 02-13 -> Fri 02-13 00:30 TW must NOT run tail!
  const consecutiveHolidays = await shouldRunScheduledTask({
    task: 'allocator-ev-lifecycle-watchdog',
    kv: kvWithState({ 'holiday:2026-02-12': '1', 'holiday:2026-02-13': '1' }).kv,
    nowTw: new Date('2026-02-13T00:30:00.000Z'),
  })
  assert.equal(consecutiveHolidays.shouldRun, false)
  assert.equal(consecutiveHolidays.reason, 'holiday:2026-02-13; policy=trading_day')

  // Global pause overrides post-midnight tail!
  const paused = await shouldRunScheduledTask({
    task: 'allocator-ev-lifecycle-watchdog',
    kv: kvWithState({ 'scheduler:pause:global': 'incident-stop' }).kv,
    nowTw: new Date('2026-12-12T00:30:00.000Z'),
  })
  assert.equal(paused.shouldRun, false)
  assert.equal(paused.reason, 'global_pause:incident-stop')

  // Other trading_day tasks do NOT get post-midnight tail exception on Saturday 00:30 TW.
  for (const task of ['evening-chain', 'finlab-backfill-watchdog', 'update']) {
    const decision = await shouldRunScheduledTask({
      task,
      kv: kvWithState().kv,
      nowTw: new Date('2026-12-12T00:30:00.000Z'),
    })
    assert.equal(decision.shouldRun, false, `${task} must remain blocked on Saturday 00:30`)
    assert.equal(decision.reason, 'weekend:2026-12-12; policy=trading_day')
  }
})

test('Q3 B-2: getNextRunApproxWithPolicy aligns with post-midnight tail on Friday 23:55 TW', async () => {
  const normalKv = kvWithState().kv
  // Normal Friday 23:55 TW -> Saturday 00:00 TW tail tick (both with KV policy and skipKvPolicy)
  assert.equal(
    await getNextRunApproxWithPolicy({
      task: 'allocator-ev-lifecycle-watchdog',
      cron: '*/10 13-17 * * 1-5',
      kv: normalKv,
      nowTw: new Date('2026-12-11T23:55:00.000Z'),
    }),
    '12/12 00:00',
  )
  assert.equal(
    await getNextRunApproxWithPolicy({
      task: 'allocator-ev-lifecycle-watchdog',
      cron: '*/10 13-17 * * 1-5',
      kv: normalKv,
      nowTw: new Date('2026-12-11T23:55:00.000Z'),
      skipKvPolicy: true,
    }),
    '12/12 00:00',
  )
  // After Saturday 01:50 tail ends (01:55 TW) -> Monday 21:00 TW
  assert.equal(
    await getNextRunApproxWithPolicy({
      task: 'allocator-ev-lifecycle-watchdog',
      cron: '*/10 13-17 * * 1-5',
      kv: normalKv,
      nowTw: new Date('2026-12-12T01:55:00.000Z'),
    }),
    '12/14 21:00',
  )
  // If Friday 12/11 is a holiday -> Saturday tail is NOT eligible -> Monday 21:00 TW
  assert.equal(
    await getNextRunApproxWithPolicy({
      task: 'allocator-ev-lifecycle-watchdog',
      cron: '*/10 13-17 * * 1-5',
      kv: kvWithState({ 'holiday:2026-12-11': '1' }).kv,
      nowTw: new Date('2026-12-11T23:55:00.000Z'),
    }),
    '12/14 21:00',
  )
  // A trading_day task without postMidnightTailUntilHour skips Saturday tail -> Monday 21:00 TW
  assert.equal(
    await getNextRunApproxWithPolicy({
      task: 'evening-chain',
      cron: '*/10 13-17 * * 1-5',
      kv: normalKv,
      nowTw: new Date('2026-12-11T23:55:00.000Z'),
    }),
    '12/14 21:00',
  )
  assert.equal(
    await getNextRunApproxWithPolicy({
      task: 'evening-chain',
      cron: '*/10 13-17 * * 1-5',
      kv: normalKv,
      nowTw: new Date('2026-12-11T23:55:00.000Z'),
      skipKvPolicy: true,
    }),
    '12/14 21:00',
  )
})
