/**
 * TWSE annual market calendar: one closure rule, a year-explicit fetch with validation,
 * the market:twse_holiday_schedule cache, and the daily sync that fills missing holiday:* keys.
 *
 * holiday:{date} values stay plain strings (the TWSE holiday name), so every existing reader is
 * unchanged. The sync only adds missing keys; it never overwrites or deletes a key, and which keys
 * it wrote is kept in a separate per-year ledger.
 */
import { resolveReportDeliveryChannel, type ReportDeliveryEnv } from './reportDeliveryChannel'
import { TWSE_HEADERS } from './twseApi'

export const TWSE_HOLIDAY_RWD_URL = 'https://www.twse.com.tw/rwd/zh/holidaySchedule/holidaySchedule'
export const TWSE_HOLIDAY_OPENAPI_URL = 'https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule'
const FETCH_TIMEOUT_MS = 5000
/** Whole-sync bound: two sources per year, years in parallel, plus KV round trips. */
export const TWSE_HOLIDAY_SYNC_TIMEOUT_MS = 20_000
const SCHEDULE_CACHE_TTL_SECONDS = 7 * 86400
const MIN_WEEKDAY_CLOSURES = 10
/** From this TW month-day the next year's calendar is expected to be published. */
const NEXT_YEAR_DUE_MONTH_DAY = '12-15'

export type TwseHolidaySource = 'twse.rwd.holidaySchedule' | 'twse.openapi.holidaySchedule'

export interface TwseHolidayRow { date: string; name: string; description: string }
export interface TwseClosure { date: string; name: string; description: string }

export interface TwseHolidayScheduleCache {
  schemaVersion: 'twse-holiday-schedule-v2'
  dates: string[]
  loadedAt: string
  source: TwseHolidaySource
}

export const twseHolidayScheduleCacheKey = (year: number) => `market:twse_holiday_schedule:v2:${year}`
export const twseHolidaySyncLedgerKey = (year: number) => `market:twse_holiday_sync:v1:${year}`

/** Month-days a description names as non-trading: 「2月8日市場無交易」, 「1月18日及1月19日市場無交易」. */
function noTradingMonthDays(description: string): Set<string> {
  const out = new Set<string>()
  for (const run of description.matchAll(/((?:\d{1,2}月\d{1,2}日\s*(?:及|和|與|、)?\s*)+)市場無交易/g)) {
    for (const [, month, day] of run[1].matchAll(/(\d{1,2})月(\d{1,2})日/g)) out.add(`${month.padStart(2, '0')}-${day.padStart(2, '0')}`)
  }
  return out
}

/**
 * The one closure rule: whole-session closures, never the first/last trading-day markers.
 * A marker row is a closure only when its description names its own date as 「市場無交易」
 * (2021-2022 filed the settlement-only days under 「農曆春節前最後交易日」).
 */
export function isTwseClosureRow(name: string, description: string, date?: string): boolean {
  const text = `${name} ${description}`
  if (/開始交易|最後交易日/.test(text)) return Boolean(date && noTradingMonthDays(description).has(date.slice(5, 10)))
  // 放假 / 無交易 / 停止交易 / 補假 (a weekend holiday moved onto a weekday).
  return /放假|無交易|停止交易|補假/.test(text)
}

function isCalendarDate(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return false
  const parsed = new Date(`${value}T00:00:00Z`)
  return !Number.isNaN(parsed.getTime()) && parsed.toISOString().slice(0, 10) === value
}

/** Closure rows of one year, deduped by date (first row's name wins), sorted. */
export function parseTwseClosures(rows: TwseHolidayRow[], year: number): TwseClosure[] {
  const byDate = new Map<string, TwseClosure>()
  for (const row of rows) {
    const date = String(row.date ?? '').trim()
    if (!isCalendarDate(date) || !date.startsWith(`${year}-`) || byDate.has(date)) continue
    const name = String(row.name ?? '').trim()
    const description = String(row.description ?? '').trim()
    if (isTwseClosureRow(name, description, date)) byDate.set(date, { date, name, description })
  }
  return [...byDate.values()].sort((a, b) => a.date.localeCompare(b.date))
}

/** OpenAPI rows carry a 7-digit ROC date (1160101). */
export function openApiRowsToTwseRows(rows: Array<{ Name?: string; Date?: string; Description?: string }>): TwseHolidayRow[] {
  return rows.flatMap((row) => {
    const raw = String(row?.Date ?? '').trim()
    if (!/^\d{7}$/.test(raw)) return []
    return [{ date: `${Number(raw.slice(0, 3)) + 1911}-${raw.slice(3, 5)}-${raw.slice(5, 7)}`, name: String(row.Name ?? ''), description: String(row.Description ?? '') }]
  })
}

/** rwd rows are [date 'YYYY-MM-DD', name, description]; a non-ok stat is an error. */
export function rwdPayloadToTwseRows(payload: unknown): TwseHolidayRow[] {
  const body = payload as { stat?: unknown; data?: unknown } | null
  const stat = String(body?.stat ?? '')
  if (stat.toLowerCase() !== 'ok') throw new Error(`twse_holiday_rwd_stat_${stat.slice(0, 40) || 'missing'}`)
  if (!Array.isArray(body?.data)) throw new Error('twse_holiday_rwd_data_missing')
  return body.data.flatMap((row) => Array.isArray(row)
    ? [{ date: String(row[0] ?? '').trim().replace(/\//g, '-'), name: String(row[1] ?? ''), description: String(row[2] ?? '') }]
    : [])
}

/** Null when the year looks complete; otherwise the first failed check. */
export function validateTwseClosures(closures: TwseClosure[], year: number): string | null {
  if (closures.some((row) => !row.date.startsWith(`${year}-`))) return 'wrong_year'
  if (!closures.some((row) => row.date === `${year}-01-01`)) return 'missing_new_year'
  if (!closures.some((row) => /^\d{4}-0[12]-/.test(row.date) && /春節|除夕/.test(`${row.name} ${row.description}`))) {
    return 'missing_lunar_new_year'
  }
  const weekdays = closures.filter((row) => {
    const day = new Date(`${row.date}T00:00:00Z`).getUTCDay()
    return day !== 0 && day !== 6
  }).length
  if (weekdays < MIN_WEEKDAY_CLOSURES) return `weekday_closures_${weekdays}_lt_${MIN_WEEKDAY_CLOSURES}`
  return null
}

export type TwseHolidayYearResult =
  | { status: 'ok'; year: number; closures: TwseClosure[]; source: TwseHolidaySource }
  | { status: 'invalid'; year: number; reason: string; source: TwseHolidaySource }
  | { status: 'unavailable'; year: number; reason: string }

async function fetchJson(url: string): Promise<unknown> {
  // TWSE rejects requests without a browser User-Agent; same headers as the other TWSE fetchers.
  const response = await fetch(url, { headers: { ...TWSE_HEADERS, Accept: 'application/json' }, signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) })
  if (!response.ok) throw new Error(`http_${response.status}`)
  return response.json()
}

/**
 * One validated year. The year-explicit rwd endpoint first; the OpenAPI (one year only, whichever
 * TWSE currently publishes) as a fallback. A year with no rows is unavailable, never an empty calendar.
 */
export async function fetchTwseHolidayYear(year: number): Promise<TwseHolidayYearResult> {
  const sources: Array<[TwseHolidaySource, () => Promise<TwseHolidayRow[]>]> = [
    ['twse.rwd.holidaySchedule', async () => rwdPayloadToTwseRows(await fetchJson(`${TWSE_HOLIDAY_RWD_URL}?date=${year}0101&response=json`))],
    ['twse.openapi.holidaySchedule', async () => {
      const rows = await fetchJson(TWSE_HOLIDAY_OPENAPI_URL)
      if (!Array.isArray(rows)) throw new Error('payload_not_array')
      return openApiRowsToTwseRows(rows)
    }],
  ]
  const errors: string[] = []
  let invalid: { reason: string; source: TwseHolidaySource } | null = null
  for (const [source, load] of sources) {
    try {
      const rows = await load()
      if (!rows.some((row) => row.date.startsWith(`${year}-`))) { errors.push(`${source}:no_rows_for_year`); continue }
      const closures = parseTwseClosures(rows, year)
      const failure = validateTwseClosures(closures, year)
      if (!failure) return { status: 'ok', year, closures, source }
      invalid ??= { reason: failure, source }
    } catch (error) {
      errors.push(`${source}:${error instanceof Error ? error.message : String(error)}`.slice(0, 200))
    }
  }
  return invalid ? { status: 'invalid', year, ...invalid } : { status: 'unavailable', year, reason: errors.join('; ') }
}

/** The only writer of the schedule cache: callers pass a validated year, never an empty list. */
export async function storeTwseHolidaySchedule(
  kv: KVNamespace,
  result: Extract<TwseHolidayYearResult, { status: 'ok' }>,
  nowMs = Date.now(),
): Promise<TwseHolidayScheduleCache> {
  const schedule: TwseHolidayScheduleCache = {
    schemaVersion: 'twse-holiday-schedule-v2',
    dates: result.closures.map((row) => row.date),
    loadedAt: new Date(nowMs).toISOString(),
    source: result.source,
  }
  if (schedule.dates.length === 0) throw new Error('twse_holiday_schedule_empty')
  await kv.put(twseHolidayScheduleCacheKey(result.year), JSON.stringify(schedule), { expirationTtl: SCHEDULE_CACHE_TTL_SECONDS })
  return schedule
}

interface TwseHolidaySyncLedger {
  schemaVersion: 'twse-holiday-sync-v1'
  year: number
  /** Closure dates of the last validated TWSE calendar. */
  sourceDates: string[]
  /** holiday:{date} keys this sync created, date -> written at. */
  written: Record<string, string>
  /** Dates that left the TWSE calendar after being seen or written, date -> first noticed. */
  dropped: Record<string, string>
  updatedAt: string
}

export type HolidaySyncAlert = (kind: string, lines: string[]) => Promise<void>

export interface TwseHolidaySyncOptions {
  nowMs?: number
  /** Tests inject a recorder; production sends a per-day deduped operator alert. */
  alert?: HolidaySyncAlert
}

export interface TwseHolidaySyncYear {
  year: number
  status: TwseHolidayYearResult['status'] | 'error'
  reason?: string
  written: string[]
  pastMissing: number
  dropped: string[]
  writeFailed: number
}

const twDateOf = (nowMs: number) => new Date(nowMs + 8 * 3600_000).toISOString().slice(0, 10)

function operatorAlertSender(kv: KVNamespace, env: ReportDeliveryEnv | undefined, twDate: string): HolidaySyncAlert {
  return async (kind, lines) => {
    if (!env || resolveReportDeliveryChannel(env) === 'not_sent:no_channel_configured') return
    const dedupKey = `cron:alert:twse-holiday-sync:${kind}:${twDate}`
    try {
      if (await kv.get(dedupKey)) return
      // Claim before sending: a failing webhook must not re-alert on every run.
      await kv.put(dedupKey, '1', { expirationTtl: 86400 })
      const { sendOperatorAlert } = await import('./operatorAlert')
      await sendOperatorAlert(env, lines.join('\n'))
    } catch {
      // Alerting must never block the run.
    }
  }
}

async function syncYear(
  kv: KVNamespace,
  year: number,
  result: TwseHolidayYearResult,
  twDate: string,
  nowIso: string,
  alert: HolidaySyncAlert,
): Promise<TwseHolidaySyncYear> {
  const summary: TwseHolidaySyncYear = { year, status: result.status, written: [], pastMissing: 0, dropped: [], writeFailed: 0 }
  if (result.status !== 'ok') {
    summary.reason = result.reason
    return summary
  }
  await storeTwseHolidaySchedule(kv, result, Date.parse(nowIso))
    .catch((error) => console.warn(`[twseHolidaySync] schedule cache write failed year=${year}:`, error))

  const ledgerKey = twseHolidaySyncLedgerKey(year)
  const previous = await kv.get(ledgerKey, 'json') as TwseHolidaySyncLedger | null
  const ledger: TwseHolidaySyncLedger = {
    schemaVersion: 'twse-holiday-sync-v1',
    year,
    sourceDates: result.closures.map((row) => row.date),
    written: { ...(previous?.written ?? {}) },
    dropped: {},
    updatedAt: nowIso,
  }

  // Only missing keys from today on: an existing key (hand-set, ad-hoc JSON) is never touched,
  // and past dates are left as they are so history does not shift under replays.
  for (const row of result.closures) {
    const key = `holiday:${row.date}`
    if (await kv.get(key) !== null) continue
    if (row.date < twDate) { summary.pastMissing += 1; continue }
    try {
      await kv.put(key, row.name || 'TWSE holiday')
      ledger.written[row.date] = nowIso
      summary.written.push(row.date)
    } catch (error) {
      summary.writeFailed += 1
      console.error(`[twseHolidaySync] ${key} write failed:`, error)
    }
  }

  // A date TWSE no longer lists keeps its key; only an operator decides to delete it.
  const current = new Set(ledger.sourceDates)
  const known = new Set([...(previous?.sourceDates ?? []), ...Object.keys(previous?.written ?? {}), ...Object.keys(previous?.dropped ?? {})])
  for (const date of known) {
    if (current.has(date)) continue
    const noticed = previous?.dropped?.[date]
    ledger.dropped[date] = noticed ?? nowIso
    if (!noticed) summary.dropped.push(date)
  }
  summary.dropped.sort()

  const changed = !previous
    || summary.written.length > 0
    || previous.sourceDates.join(',') !== ledger.sourceDates.join(',')
    || Object.keys(previous.dropped ?? {}).sort().join(',') !== Object.keys(ledger.dropped).sort().join(',')
  if (changed) {
    // Ledger first: it is what keeps a dropped date from alerting again tomorrow.
    await kv.put(ledgerKey, JSON.stringify(ledger))
      .catch((error) => console.error(`[twseHolidaySync] ledger write failed year=${year}:`, error))
  }
  if (summary.dropped.length > 0) {
    await alert(`dropped:${year}`, [
      `Scheduler Warn: TWSE holiday calendar dropped dates (\`twse-holiday-sync\`)`,
      `Year: ${year}`,
      `Dates: ${summary.dropped.join(', ')}`,
      `Their holiday:* keys were kept. If TWSE now trades on these days, delete the keys by hand.`,
    ])
  }
  return summary
}

/** What an operator sets by hand: the schedule cache the strict future-calendar readers need, plus the keys. */
function manualFixLine(year: number): string {
  return `If TWSE has published the calendar, set \`${twseHolidayScheduleCacheKey(year)}\` to `
    + `{"schemaVersion":"twse-holiday-schedule-v2","dates":["${year}-01-01",...],"loadedAt":"<ISO>","source":"twse.rwd.holidaySchedule"} `
    + `(non-empty dates) and add the missing holiday:${year}-* keys.`
}

/**
 * Daily sync of holiday:* keys for the current and next TW year from the TWSE calendar.
 * Validation failure writes nothing and alerts; a missing current year alerts every day, a missing
 * next year from Dec 15 (both once per TW day).
 * Never throws.
 */
export async function syncTwseHolidayKeys(
  kv: KVNamespace,
  alertEnv: ReportDeliveryEnv | undefined,
  options: TwseHolidaySyncOptions = {},
): Promise<TwseHolidaySyncYear[]> {
  const nowMs = options.nowMs ?? Date.now()
  const twDate = twDateOf(nowMs)
  const nowIso = new Date(nowMs).toISOString()
  const alert = options.alert ?? operatorAlertSender(kv, alertEnv, twDate)
  const currentYear = Number(twDate.slice(0, 4))
  const years = [currentYear, currentYear + 1]
  const results = await Promise.all(years.map((year) => fetchTwseHolidayYear(year)))
  const out: TwseHolidaySyncYear[] = []
  for (const result of results) {
    let summary: TwseHolidaySyncYear
    try {
      summary = await syncYear(kv, result.year, result, twDate, nowIso, alert)
    } catch (error) {
      summary = { year: result.year, status: 'error', reason: `sync_error:${error instanceof Error ? error.message : String(error)}`.slice(0, 200), written: [], pastMissing: 0, dropped: [], writeFailed: 0 }
    }
    out.push(summary)
    if (result.status === 'invalid') {
      await alert(`invalid:${result.year}`, [
        `Scheduler Warn: TWSE holiday calendar failed validation (\`twse-holiday-sync\`)`,
        `Year: ${result.year} source=${result.source} reason=${result.reason}`,
        `No holiday:${result.year}-* keys were written. Check ${TWSE_HOLIDAY_RWD_URL}?date=${result.year}0101&response=json.`,
        manualFixLine(result.year),
      ])
    } else if (result.status === 'unavailable' && (result.year === currentYear || twDate.slice(5) >= NEXT_YEAR_DUE_MONTH_DAY)) {
      // The current year is always due; the next year from Dec 15. The sender dedupes per TW day.
      const which = result.year === currentYear ? 'current-year' : 'next-year'
      await alert(`${which}-unavailable:${result.year}`, [
        `Scheduler Warn: TWSE ${result.year} holiday calendar unavailable (\`twse-holiday-sync\`)`,
        `Date: ${twDate}`,
        `Reason: \`${result.reason.slice(0, 300)}\``,
        `holiday:${result.year}-* keys are not filled from TWSE.`,
        manualFixLine(result.year),
      ])
    }
  }
  return out
}

/** One summary token for the host task, e.g. `holiday_sync=2026:ok+0,2027:unavailable`. */
export function formatTwseHolidaySync(years: TwseHolidaySyncYear[]): string {
  const parts = years.map((row) => `${row.year}:${row.status}${row.status === 'ok' ? `+${row.written.length}` : ''}`)
  const extra = [
    years.some((row) => row.dropped.length) && `holiday_sync_dropped=${years.flatMap((row) => row.dropped).join(',')}`,
    years.some((row) => row.pastMissing) && `holiday_sync_past_missing=${years.reduce((sum, row) => sum + row.pastMissing, 0)}`,
    years.some((row) => row.writeFailed) && `holiday_sync_write_failed=${years.reduce((sum, row) => sum + row.writeFailed, 0)}`,
  ].filter(Boolean)
  return [`holiday_sync=${parts.join(',')}`, ...extra].join(' ')
}

/** Host-task entry: bounded in time, never throws, returns one summary fragment. */
export async function runTwseHolidaySyncBounded(
  env: { KV?: KVNamespace } & ReportDeliveryEnv,
  options: TwseHolidaySyncOptions & { timeoutMs?: number } = {},
): Promise<string> {
  if (!env.KV) return 'holiday_sync=skipped:no_kv'
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeout = new Promise<string>((resolve) => {
    timer = setTimeout(() => resolve('holiday_sync=timeout'), options.timeoutMs ?? TWSE_HOLIDAY_SYNC_TIMEOUT_MS)
  })
  try {
    return await Promise.race([
      syncTwseHolidayKeys(env.KV, env, options).then(formatTwseHolidaySync),
      timeout,
    ])
  } catch (error) {
    console.error('[twseHolidaySync] sync failed:', error)
    return 'holiday_sync=error'
  } finally {
    clearTimeout(timer)
  }
}
