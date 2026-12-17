import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test, { afterEach } from 'node:test'
import { isTwHoliday, nextTwTradingDate, parseTwseHolidayDates, twseHolidayScheduleUnavailableKey } from './schedulerPolicy'
import { TWSE_HEADERS } from './twseApi'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import { buildAdminWorkerDomainTaskMap } from './adminTriggerWorkerDomainTasks'
import {
  formatTwseHolidaySync,
  isTwseClosureRow,
  parseTwseClosures,
  runTwseHolidaySyncBounded,
  rwdPayloadToTwseRows,
  syncTwseHolidayKeys,
  twseHolidayScheduleCacheKey,
  twseHolidaySyncLedgerKey,
  validateTwseClosures,
  TWSE_HOLIDAY_OPENAPI_URL,
  TWSE_HOLIDAY_RWD_URL,
} from './twseHolidayCalendar'

const RWD_2027 = JSON.parse(readFileSync(new URL('./fixtures/twseHolidaySchedule.rwd2027.json', import.meta.url), 'utf8')) as { stat: string; data: string[][] }
const KV_2027 = JSON.parse(readFileSync(new URL('./fixtures/twseHolidayKeys.kv2027.json', import.meta.url), 'utf8')) as Array<{ key: string; value: string }>
const EMPTY = (year: number) => ({ stat: 'ok', date: `${year}0101`, data: [], total: 0 })
const without = (dates: string[]) => ({ ...RWD_2027, data: RWD_2027.data.filter((row) => !dates.includes(row[0])) })
// 2026-12-05 TW noon.
const DEC_05 = Date.parse('2026-12-05T04:00:00Z')

function fakeKv(initial: Record<string, string> = {}) {
  const store = new Map(Object.entries(initial))
  const puts: string[] = []
  const deletes: string[] = []
  const kv = {
    get: async (key: string, type?: string) => {
      const value = store.get(key) ?? null
      return value !== null && type === 'json' ? JSON.parse(value) : value
    },
    put: async (key: string, value: string) => { puts.push(key); store.set(key, value) },
    delete: async (key: string) => { deletes.push(key); store.delete(key) },
  } as unknown as KVNamespace
  return { kv, store, puts, deletes }
}

type Route = { rwd?: Record<number, unknown>; openapi?: unknown; rwdStatus?: number; discord?: string[] }
const realFetch = globalThis.fetch
let fetched: string[] = []
let fetchedHeaders: Array<Record<string, string>> = []
function stubFetch(route: Route): void {
  fetched = []
  fetchedHeaders = []
  globalThis.fetch = (async (input: string, init?: RequestInit) => {
    const url = String(input)
    fetched.push(url)
    if (!url.startsWith('https://discord.test/')) fetchedHeaders.push({ ...(init?.headers as Record<string, string> | undefined) })
    const reply = (body: unknown, status = 200) => ({ ok: status < 300, status, json: async () => body }) as Response
    if (url.startsWith(`${TWSE_HOLIDAY_RWD_URL}?date=`)) {
      if (route.rwdStatus) return reply({}, route.rwdStatus)
      const year = Number(url.slice(`${TWSE_HOLIDAY_RWD_URL}?date=`.length, `${TWSE_HOLIDAY_RWD_URL}?date=`.length + 4))
      return reply(route.rwd?.[year] ?? EMPTY(year))
    }
    if (url === TWSE_HOLIDAY_OPENAPI_URL) return route.openapi === undefined ? reply({}, 503) : reply(route.openapi)
    if (url.startsWith('https://discord.test/')) { route.discord?.push(String(init?.body ?? '')); return reply({}, 204) }
    throw new Error(`unexpected fetch ${url}`)
  }) as typeof fetch
}
afterEach(() => { globalThis.fetch = realFetch })

function recorder() {
  const alerts: Array<{ kind: string; text: string }> = []
  return { alerts, alert: async (kind: string, lines: string[]) => { alerts.push({ kind, text: lines.join('\n') }) } }
}

const holidayKeys = (store: Map<string, string>, year: number) => [...store.keys()].filter((key) => key.startsWith(`holiday:${year}-`)).sort()

test('rwd 2027 parses to exactly the 26 hand-written keys with their names, and validates', () => {
  const closures = parseTwseClosures(rwdPayloadToTwseRows(RWD_2027), 2027)
  assert.deepEqual(closures.map((row) => ({ key: `holiday:${row.date}`, value: row.name })), KV_2027)
  assert.equal(validateTwseClosures(closures, 2027), null)
  // First/last trading-day markers are not closures even when their text mentions 無交易.
  for (const date of ['2027-01-04', '2027-02-01', '2027-02-11']) assert.ok(!closures.some((row) => row.date === date), date)
  // OpenAPI rows (ROC dates) go through the same rule.
  const openApi = RWD_2027.data.map(([date, name, description]) => ({ Date: `${Number(date.slice(0, 4)) - 1911}${date.slice(5, 7)}${date.slice(8, 10)}`, Name: name, Description: description }))
  assert.deepEqual(parseTwseHolidayDates(openApi, 2027), closures.map((row) => row.date))
  assert.deepEqual(parseTwseClosures(rwdPayloadToTwseRows(RWD_2027), 2026), [])
  assert.throws(() => rwdPayloadToTwseRows({ stat: '很抱歉，沒有符合條件的資料!' }), /twse_holiday_rwd_stat_/)
})

test('validation: New Year, Lunar New Year and at least 10 weekday closures', () => {
  const closures = parseTwseClosures(rwdPayloadToTwseRows(RWD_2027), 2027)
  assert.equal(validateTwseClosures(closures.filter((row) => row.date !== '2027-01-01'), 2027), 'missing_new_year')
  assert.equal(validateTwseClosures(closures.filter((row) => !/春節|除夕/.test(row.name)), 2027), 'missing_lunar_new_year')
  assert.match(String(validateTwseClosures(closures.slice(0, 9), 2027)), /^weekday_closures_\d+_lt_10$/)
  assert.equal(validateTwseClosures(closures, 2028), 'wrong_year')
})

test('a calendar that fails validation writes nothing and alerts', async () => {
  const { kv, puts } = fakeKv()
  stubFetch({ rwd: { 2027: without(['2027-01-01']) } })
  const { alerts, alert } = recorder()
  const result = await syncTwseHolidayKeys(kv, undefined, { nowMs: DEC_05, alert })
  assert.deepEqual(result.map((row) => [row.year, row.status]), [[2026, 'unavailable'], [2027, 'invalid']])
  assert.equal(result[1].reason, 'missing_new_year')
  assert.deepEqual(puts, [], 'no holiday key, ledger or schedule cache on a failed validation')
  assert.deepEqual(alerts.map((row) => row.kind), ['current-year-unavailable:2026', 'invalid:2027'])
  assert.match(alerts[1].text, /No holiday:2027-\* keys were written/)
  assert.match(alerts[1].text, /set `market:twse_holiday_schedule:v2:2027`/, 'names the schedule cache key, not only holiday:*')
})

test('TWSE fetches send the shared browser User-Agent', async () => {
  const { kv } = fakeKv()
  stubFetch({ rwd: { 2027: RWD_2027 } })
  await syncTwseHolidayKeys(kv, undefined, { nowMs: DEC_05, alert: recorder().alert })
  assert.ok(fetchedHeaders.length >= 2)
  for (const headers of fetchedHeaders) {
    assert.equal(headers['User-Agent'], TWSE_HEADERS['User-Agent'])
    assert.equal(headers.Accept, 'application/json')
  }
})

test('2021-2022 settlement-only days filed under the last-trading-day marker are closures', () => {
  // Real rwd rows (2021, 2022, 2023): only the date the description names as 市場無交易 closes.
  const rows = [
    ['2021-01-01', '中華民國開國紀念日', '依規定放假1日。'],
    ['2021-02-05', '農曆春節前最後交易日', '農曆春節前最後交易。'],
    ['2021-02-08', '農曆春節前最後交易日', '2月8日市場無交易，僅辦理結算交割作業。'],
    ['2021-02-09', '農曆春節前最後交易日', '2月9日市場無交易，僅辦理結算交割作業。'],
    ['2021-02-17', '農曆春節後開始交易日', '農曆春節後開始交易。'],
    ['2022-01-26', '農曆春節前最後交易日', '農曆春節前最後交易。'],
    ['2022-01-27', '農曆春節前最後交易日', '1月27日市場無交易，僅辦理結算交割作業。'],
    ['2022-01-28', '農曆春節前最後交易日', '1月28日市場無交易，僅辦理結算交割作業。'],
    ['2023-01-17', '農曆春節前最後交易日', '農曆春節前最後交易。\r\n1月18日及1月19日市場無交易，僅辦理結算交割作業。'],
    ['2023-01-18', '市場無交易，僅辦理結算交割作業', ''],
  ]
  const closed = rows.filter(([date, name, description]) => isTwseClosureRow(name, description, date)).map(([date]) => date)
  assert.deepEqual(closed, ['2021-01-01', '2021-02-08', '2021-02-09', '2022-01-27', '2022-01-28', '2023-01-18'])
  // The 2023 last trading day names other dates; a marker without a date stays a marker.
  assert.equal(isTwseClosureRow('農曆春節前最後交易日', '2月8日市場無交易，僅辦理結算交割作業。'), false)
  assert.equal(isTwseClosureRow('農曆春節前最後交易日', '2月8日市場無交易，僅辦理結算交割作業。', '2021-02-05'), false)
  const parsed = parseTwseClosures(rows.map(([date, name, description]) => ({ date, name, description })), 2021).map((row) => row.date)
  assert.deepEqual(parsed, ['2021-01-01', '2021-02-08', '2021-02-09'])
})

test('only missing keys are written; hand-set and ad-hoc keys are untouched; nothing is deleted', async () => {
  const adHoc = JSON.stringify({ source: 'twse_adhoc', title: 't', url: 'u', feed: 'twse.openapi.newsList' })
  const { kv, store, deletes } = fakeKv({ 'holiday:2027-01-01': 'manual', 'holiday:2027-09-28': adHoc })
  stubFetch({ rwd: { 2027: RWD_2027 } })
  const { alerts, alert } = recorder()
  const [current, next] = await syncTwseHolidayKeys(kv, undefined, { nowMs: DEC_05, alert })
  assert.equal(current.status, 'unavailable')
  assert.equal(next.status, 'ok')
  assert.equal(next.written.length, 24)
  assert.equal(store.get('holiday:2027-01-01'), 'manual')
  assert.equal(store.get('holiday:2027-09-28'), adHoc)
  assert.equal(store.get('holiday:2027-02-04'), '農曆除夕及春節')
  assert.deepEqual(holidayKeys(store, 2027), KV_2027.map((row) => row.key))
  const ledger = JSON.parse(store.get(twseHolidaySyncLedgerKey(2027))!)
  assert.ok(!('2027-01-01' in ledger.written) && !('2027-09-28' in ledger.written))
  assert.equal(Object.keys(ledger.written).length, 24)
  const schedule = JSON.parse(store.get(twseHolidayScheduleCacheKey(2027))!)
  assert.equal(schedule.dates.length, 26)
  assert.equal(schedule.source, 'twse.rwd.holidaySchedule')
  assert.deepEqual(alerts.map((row) => row.kind), ['current-year-unavailable:2026'], 'before Dec 15 an unpublished next year does not alert')
  assert.deepEqual(deletes, [])

  // A second run writes nothing new.
  const again = await syncTwseHolidayKeys(kv, undefined, { nowMs: DEC_05 + 86400_000, alert })
  assert.equal(again[1].written.length, 0)
})

test('past dates are not back-filled', async () => {
  const { kv, store } = fakeKv()
  stubFetch({ rwd: { 2027: RWD_2027 } })
  const [current] = await syncTwseHolidayKeys(kv, undefined, { nowMs: Date.parse('2027-03-01T04:00:00Z'), alert: recorder().alert })
  assert.equal(current.year, 2027)
  assert.equal(current.pastMissing, 11, 'Jan 1 and the Feb closures are in the past on 2027-03-01')
  assert.ok(!store.has('holiday:2027-02-28'))
  assert.equal(store.get('holiday:2027-03-01'), '和平紀念日')
})

test('a date TWSE drops alerts once and keeps its key', async () => {
  const { kv, store, deletes } = fakeKv()
  const { alerts, alert } = recorder()
  stubFetch({ rwd: { 2027: RWD_2027 } })
  await syncTwseHolidayKeys(kv, undefined, { nowMs: DEC_05, alert })
  stubFetch({ rwd: { 2027: without(['2027-09-28']) } })
  const [, dropped] = await syncTwseHolidayKeys(kv, undefined, { nowMs: DEC_05 + 86400_000, alert })
  assert.deepEqual(dropped.dropped, ['2027-09-28'])
  const droppedAlerts = () => alerts.filter((row) => row.kind.startsWith('dropped:'))
  assert.deepEqual(droppedAlerts().map((row) => row.kind), ['dropped:2027'])
  assert.match(droppedAlerts()[0].text, /2027-09-28/)
  assert.equal(store.get('holiday:2027-09-28'), '孔子誕辰紀念日/ 教師節')
  assert.deepEqual(deletes, [])
  const [, later] = await syncTwseHolidayKeys(kv, undefined, { nowMs: DEC_05 + 2 * 86400_000, alert })
  assert.deepEqual(later.dropped, [])
  assert.equal(droppedAlerts().length, 1, 'the ledger keeps a dropped date from alerting every day')
  assert.equal(formatTwseHolidaySync([dropped]), 'holiday_sync=2027:ok+0 holiday_sync_dropped=2027-09-28')
})

test('an unpublished next year alerts from Dec 15, once per day', async () => {
  const discord: string[] = []
  const env = { DISCORD_WEBHOOK_URL: 'https://discord.test/hook' }
  const { kv, store } = fakeKv()
  stubFetch({ discord, rwd: { 2027: RWD_2027 } })
  // 2027-12-14 TW: not due yet.
  assert.match(await runTwseHolidaySyncBounded({ KV: kv, ...env }, { nowMs: Date.parse('2027-12-14T04:00:00Z') }), /^holiday_sync=2027:ok\+3,2028:unavailable /)
  assert.equal(discord.length, 0)
  const dec15 = Date.parse('2027-12-15T04:00:00Z')
  await runTwseHolidaySyncBounded({ KV: kv, ...env }, { nowMs: dec15 })
  await runTwseHolidaySyncBounded({ KV: kv, ...env }, { nowMs: dec15 + 3600_000 })
  assert.equal(discord.length, 1)
  assert.match(discord[0], /TWSE 2028 holiday calendar unavailable/)
  assert.match(discord[0], /market:twse_holiday_schedule:v2:2028/)
  assert.ok(store.has('cron:alert:twse-holiday-sync:next-year-unavailable:2028:2027-12-15'))
  await runTwseHolidaySyncBounded({ KV: kv, ...env }, { nowMs: dec15 + 86400_000 })
  assert.equal(discord.length, 2, 'a new day alerts again')
})

test('an unavailable current year alerts every day, once per day', async () => {
  const discord: string[] = []
  const env = { DISCORD_WEBHOOK_URL: 'https://discord.test/hook' }
  const { kv, store } = fakeKv()
  stubFetch({ discord })
  assert.equal(await runTwseHolidaySyncBounded({ KV: kv, ...env }, { nowMs: DEC_05 }), 'holiday_sync=2026:unavailable,2027:unavailable')
  await runTwseHolidaySyncBounded({ KV: kv, ...env }, { nowMs: DEC_05 + 3600_000 })
  assert.equal(discord.length, 1, 'deduped within the TW day; 2027 is not due before Dec 15')
  assert.match(discord[0], /TWSE 2026 holiday calendar unavailable/)
  assert.match(discord[0], /market:twse_holiday_schedule:v2:2026/)
  assert.ok(store.has('cron:alert:twse-holiday-sync:current-year-unavailable:2026:2026-12-05'))
  await runTwseHolidaySyncBounded({ KV: kv, ...env }, { nowMs: DEC_05 + 86400_000 })
  assert.equal(discord.length, 2, 'a new day alerts again')
})

test('the host fragment is bounded in time and never throws', async () => {
  const { kv } = fakeKv()
  globalThis.fetch = (() => new Promise(() => {})) as unknown as typeof fetch
  assert.equal(await runTwseHolidaySyncBounded({ KV: kv }, { nowMs: DEC_05, timeoutMs: 30 }), 'holiday_sync=timeout')
  const broken = { get: async () => { throw new Error('kv down') }, put: async () => { throw new Error('kv down') } } as unknown as KVNamespace
  stubFetch({ rwd: { 2027: RWD_2027 } })
  assert.equal(await runTwseHolidaySyncBounded({ KV: broken }, { nowMs: DEC_05, alert: recorder().alert }), 'holiday_sync=2026:unavailable,2027:error')
  assert.equal(await runTwseHolidaySyncBounded({}), 'holiday_sync=skipped:no_kv')
})

test('schedule loader never caches an empty or wrong-year calendar', async () => {
  // rwd has no 2026 rows and the OpenAPI only serves 2027 (the 12/1 poisoning).
  const openapi = RWD_2027.data.map(([date, name, description]) => ({ Date: `116${date.slice(5, 7)}${date.slice(8, 10)}`, Name: name, Description: description }))
  const { kv, store, puts } = fakeKv()
  stubFetch({ openapi })
  assert.equal(await isTwHoliday(kv, '2026-12-25'), false)
  assert.deepEqual(puts, [twseHolidayScheduleUnavailableKey(2026)], 'only the short negative cache, never the schedule')
  assert.ok(fetched.some((url) => url === `${TWSE_HOLIDAY_RWD_URL}?date=20260101&response=json`), 'year-explicit endpoint first')

  // Negative cache: no refetch, and strict callers still fail closed.
  stubFetch({ openapi })
  assert.equal(await isTwHoliday(kv, '2026-12-25'), false)
  await assert.rejects(
    nextTwTradingDate(kv, '2026-12-24', undefined, { requireOfficialFutureCalendar: true, nowMs: Date.parse('2026-12-23T04:00:00Z') }),
    /official TWSE future calendar unavailable for 2026-12-25/,
  )
  assert.deepEqual(fetched, [], 'no TWSE fetch while the failure is cached')
  store.delete(twseHolidayScheduleUnavailableKey(2026)) // TTL expiry

  // rwd down: the OpenAPI fallback is used only for the year it actually serves.
  stubFetch({ openapi, rwdStatus: 503 })
  assert.equal(await isTwHoliday(kv, '2027-12-24'), true)
  const cached = JSON.parse(store.get(twseHolidayScheduleCacheKey(2027))!)
  assert.equal(cached.source, 'twse.openapi.holidaySchedule')
  assert.equal(cached.dates.length, 26)
  assert.ok(!store.has(twseHolidayScheduleCacheKey(2026)))

  // The year-explicit endpoint fills the year the OpenAPI no longer serves.
  stubFetch({ openapi, rwd: { 2026: { stat: 'ok', data: [['2026-01-01', '中華民國開國紀念日', '依規定放假1日。'], ['2026-02-16', '農曆除夕及春節', '放假'], ...['03-02', '03-03', '03-04', '03-05', '03-06', '03-09', '03-10', '03-11', '03-12', '12-25'].map((md) => [`2026-${md}`, 'x', '放假'])] } } })
  assert.equal(await isTwHoliday(kv, '2026-12-25'), true)
  assert.equal(JSON.parse(store.get(twseHolidayScheduleCacheKey(2026))!).source, 'twse.rwd.holidaySchedule')
})

test('schedule reader treats a cached empty date list as a miss', async () => {
  const { kv, store } = fakeKv({
    [twseHolidayScheduleCacheKey(2026)]: JSON.stringify({ schemaVersion: 'twse-holiday-schedule-v2', dates: [], loadedAt: '2026-11-30T16:30:00Z', source: 'twse.openapi.holidaySchedule' }),
  })
  // Source down: the empty cache does not count as a calendar for strict callers.
  stubFetch({})
  await assert.rejects(
    nextTwTradingDate(kv, '2026-12-24', undefined, { requireOfficialFutureCalendar: true, nowMs: Date.parse('2026-12-23T04:00:00Z') }),
    /official TWSE future calendar unavailable/,
  )
  store.delete(twseHolidayScheduleUnavailableKey(2026))
  stubFetch({ rwd: { 2026: { stat: 'ok', data: [['2026-01-01', '中華民國開國紀念日', '依規定放假1日。'], ['2026-02-16', '農曆除夕及春節', '放假'], ...['03-02', '03-03', '03-04', '03-05', '03-06', '03-09', '03-10', '03-11', '03-12', '12-25'].map((md) => [`2026-${md}`, 'x', '放假'])] } } })
  assert.equal(await nextTwTradingDate(kv, '2026-12-24', undefined, { requireOfficialFutureCalendar: true, nowMs: Date.parse('2026-12-23T04:00:00Z') }), '2026-12-28')
  assert.ok(JSON.parse(store.get(twseHolidayScheduleCacheKey(2026))!).dates.includes('2026-12-25'))
})

test('twse-holiday-sync summary shows the holiday sync', () => {
  const text = schedulerSummaryZh('twse-holiday-sync', 'holiday_sync=2026:ok+0,2027:ok+3 holiday_sync_dropped=2027-09-28')!
  assert.match(text, /假日 KV 同步：2026 正常、2027 正常（新增 3 個）/)
  assert.match(text, /TWSE 移除 2027-09-28/)
  assert.equal(schedulerSummaryZh('twse-holiday-sync', 'holiday_sync=skipped:no_kv'), '假日 KV 同步：略過（無 KV）')
  assert.match(schedulerSummaryZh('twse-holiday-sync', 'holiday_sync=timeout')!, /假日 KV 同步：逾時/)
})

test('twse-holiday-sync admin task invokes runTwseHolidaySyncBounded and debate-memory-retention task is removed', async () => {
  const tasks = buildAdminWorkerDomainTaskMap({
    env: {} as any,
    req: { query: () => undefined, queries: () => undefined },
  }, {} as any)
  assert.equal('debate-memory-retention' in tasks, false)
  assert.equal(typeof tasks['twse-holiday-sync'], 'function')
  const noKvSummary = await tasks['twse-holiday-sync']()
  assert.equal(noKvSummary, 'holiday_sync=skipped:no_kv')

  const { kv, store, puts } = fakeKv()
  stubFetch({ openapi: [], rwd: { 2026: EMPTY(2026), 2027: RWD_2027 } })
  const tasksWithKv = buildAdminWorkerDomainTaskMap({
    env: { KV: kv } as any,
    req: { query: () => undefined, queries: () => undefined },
  }, {} as any)
  const realDateNow = Date.now
  Date.now = () => DEC_05
  try {
    const summary = await tasksWithKv['twse-holiday-sync']()
    assert.equal(summary, 'holiday_sync=2026:unavailable,2027:ok+26')
    const writtenHolidayPuts = puts.filter((key) => key.startsWith('holiday:2027-'))
    assert.equal(writtenHolidayPuts.length, 26)
    assert.equal(holidayKeys(store, 2027).length, 26)
  } finally {
    Date.now = realDateNow
  }
})
