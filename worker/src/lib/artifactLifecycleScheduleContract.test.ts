import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { STORAGE_LIFECYCLE_SCHEDULE } from './artifactLifecycle'

interface SchedulerManifestJob {
  id: string
  task: string
  schedule: string
  timeZone?: string
  desiredState?: string
}

interface SchedulerManifest {
  timeZone: string
  deleteJobIds?: string[]
  jobs: SchedulerManifestJob[]
}

const manifestPath = new URL('../../../infra/gcp-scheduler-jobs.json', import.meta.url)
const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as SchedulerManifest

function parseHourToken(token: string): number {
  if (!/^\d{1,2}$/.test(token)) throw new Error(`unsupported_hour_token:${token}`)
  const value = Number(token)
  if (value < 0 || value > 23) throw new Error(`hour_out_of_range:${token}`)
  return value
}

function shiftDowToken(dow: string, dayShift: number): string {
  if (dow === '*' || dayShift === 0) return dow
  if (/^\d$/.test(dow)) {
    const value = Number(dow)
    if (value < 0 || value > 7) throw new Error(`dow_out_of_range:${dow}`)
    return String(((value % 7) + dayShift) % 7)
  }
  const range = /^(\d)-(\d)$/.exec(dow)
  if (range) {
    const start = Number(range[1]) % 7
    const end = Number(range[2]) % 7
    if (start > end) throw new Error(`unsupported_dow_range:${dow}`)
    const shiftedStart = (start + dayShift) % 7
    const shiftedEnd = (end + dayShift) % 7
    if (shiftedStart <= shiftedEnd) return `${shiftedStart}-${shiftedEnd}`
  }
  throw new Error(`unsupported_dow_shift:${dow}:+${dayShift}`)
}

/**
 * Convert a 5-field cron expression from the manifest's timeZone (UTC or Asia/Taipei)
 * into its exact equivalent 5-field Asia/Taipei cron expression. Fails closed on any
 * unsupported syntax so silent drift is impossible.
 */
function manifestScheduleToTaipeiCron(schedule: string, timeZone: string): string {
  const fields = schedule.trim().split(/\s+/)
  if (fields.length !== 5 || !fields.every((field) => /^[0-9*,/-]+$/.test(field))) {
    throw new Error(`unsupported_cron_fields:${schedule}`)
  }
  if (timeZone === 'Asia/Taipei') return fields.join(' ')
  if (timeZone !== 'UTC') throw new Error(`unsupported_timezone:${timeZone}`)

  const [minute, hour, dom, month, dow] = fields
  if (dom !== '*' || month !== '*') {
    throw new Error(`unsupported_utc_date_shift:${schedule}`)
  }

  let newHour: string
  let dayShift: number

  if (/^\d{1,2}$/.test(hour)) {
    const h = parseHourToken(hour)
    newHour = String((h + 8) % 24)
    dayShift = h + 8 >= 24 ? 1 : 0
  } else if (/^\d{1,2}-\d{1,2}$/.test(hour)) {
    const [rawStart, rawEnd] = hour.split('-')
    const start = parseHourToken(rawStart)
    const end = parseHourToken(rawEnd)
    if (start > end) throw new Error(`unsupported_hour_range:${hour}`)
    const startShift = start + 8 >= 24 ? 1 : 0
    const endShift = end + 8 >= 24 ? 1 : 0
    if (startShift !== endShift) {
      throw new Error(`unsupported_midnight_straddle_hour_range:${hour}`)
    }
    newHour = `${(start + 8) % 24}-${(end + 8) % 24}`
    dayShift = startShift
  } else if (/^\d{1,2}(?:,\d{1,2})+$/.test(hour)) {
    const hours = hour.split(',').map(parseHourToken)
    const shifts = new Set(hours.map((h) => (h + 8 >= 24 ? 1 : 0)))
    if (shifts.size !== 1) {
      throw new Error(`unsupported_mixed_day_shift_hour_list:${hour}`)
    }
    dayShift = [...shifts][0]
    newHour = hours.map((h) => String((h + 8) % 24)).join(',')
  } else {
    throw new Error(`unsupported_hour_expr:${hour}`)
  }

  const newDow = shiftDowToken(dow, dayShift)
  return `${minute} ${newHour} ${dom} ${month} ${newDow}`
}

test('manifestScheduleToTaipeiCron converts UTC and Asia/Taipei crons accurately and fails closed on unsupported forms', () => {
  assert.equal(manifestScheduleToTaipeiCron('*/15 17-22 * * *', 'UTC'), '*/15 1-6 * * *')
  assert.equal(manifestScheduleToTaipeiCron('7,22,37,52 18-22 * * *', 'UTC'), '7,22,37,52 2-6 * * *')
  assert.equal(manifestScheduleToTaipeiCron('35 18 * * *', 'UTC'), '35 2 * * *')
  assert.equal(manifestScheduleToTaipeiCron('40 18-21 * * *', 'UTC'), '40 2-5 * * *')
  assert.equal(manifestScheduleToTaipeiCron('30 19 * * 6', 'UTC'), '30 3 * * 0')
  assert.equal(manifestScheduleToTaipeiCron('0 20 * * 6', 'UTC'), '0 4 * * 0')
  assert.equal(manifestScheduleToTaipeiCron('10 2 * * 1-5', 'UTC'), '10 10 * * 1-5')
  assert.equal(manifestScheduleToTaipeiCron('15 22 * * 0-4', 'UTC'), '15 6 * * 1-5')
  assert.equal(manifestScheduleToTaipeiCron('0 12 * * 0', 'Asia/Taipei'), '0 12 * * 0')

  assert.throws(() => manifestScheduleToTaipeiCron('0 14-18 * * *', 'UTC'), /unsupported_midnight_straddle_hour_range/)
  assert.throws(() => manifestScheduleToTaipeiCron('0 18 1 * *', 'UTC'), /unsupported_utc_date_shift/)
  assert.throws(() => manifestScheduleToTaipeiCron('0 18 * * *', 'America/New_York'), /unsupported_timezone/)
  assert.throws(() => manifestScheduleToTaipeiCron('first sunday of month 02:00', 'Asia/Taipei'), /unsupported_cron_fields/)
})

test('every STORAGE_LIFECYCLE_SCHEDULE row matches infra/gcp-scheduler-jobs.json (task, cron, timezone)', () => {
  assert.ok(STORAGE_LIFECYCLE_SCHEDULE.length > 0, 'STORAGE_LIFECYCLE_SCHEDULE must not be empty')

  const deleteJobIds = new Set(manifest.deleteJobIds ?? [])
  const jobsById = new Map(manifest.jobs.map((job) => [job.id, job]))
  const seenTasks = new Set<string>()

  for (const row of STORAGE_LIFECYCLE_SCHEDULE) {
    assert.equal(seenTasks.has(row.task), false, `duplicate task in STORAGE_LIFECYCLE_SCHEDULE: ${row.task}`)
    seenTasks.add(row.task)

    assert.equal(
      deleteJobIds.has(row.task),
      false,
      `STORAGE_LIFECYCLE_SCHEDULE must not list retired deleteJobId: ${row.task}`,
    )

    const manifestJob = jobsById.get(row.task)
    assert.ok(
      manifestJob,
      `STORAGE_LIFECYCLE_SCHEDULE task '${row.task}' is missing from infra/gcp-scheduler-jobs.json jobs`,
    )
    assert.equal(
      manifestJob.task,
      row.task,
      `manifest job '${manifestJob.id}' dispatches task '${manifestJob.task}', expected '${row.task}'`,
    )
    assert.equal(
      row.timezone,
      'Asia/Taipei',
      `STORAGE_LIFECYCLE_SCHEDULE[${row.task}] must declare Asia/Taipei timezone`,
    )

    const expectedCron = manifestScheduleToTaipeiCron(
      manifestJob.schedule,
      manifestJob.timeZone ?? manifest.timeZone,
    )
    assert.equal(
      row.cron,
      expectedCron,
      `STORAGE_LIFECYCLE_SCHEDULE[${row.task}] cron '${row.cron}' drifted from infra/gcp-scheduler-jobs.json '${manifestJob.schedule}' (${manifestJob.timeZone ?? manifest.timeZone} -> '${expectedCron}' Asia/Taipei)`,
    )
  }
})

test('Card #130 regression guard: retired jobs removed, weekly-cleanup renamed, retention-archive-only synced', () => {
  const deleteJobIds = new Set(manifest.deleteJobIds ?? [])
  const tasks = new Set<string>(STORAGE_LIFECYCLE_SCHEDULE.map((row) => row.task))

  for (const retired of [
    'legacy-hot-data-retirement',
    'legacy-strategy-evidence-migration',
    'legacy-learning-deletion-readiness',
    'legacy-evidence-migration',
    'd1-evidence-scrub',
    'cleanup-dlq-replay',
  ]) {
    assert.equal(deleteJobIds.has(retired), true, `expected ${retired} in manifest deleteJobIds`)
    assert.equal(tasks.has(retired), false, `retired job ${retired} must not appear in STORAGE_LIFECYCLE_SCHEDULE`)
  }

  assert.equal(tasks.has('weekly-cleanup-v2'), false, 'alias weekly-cleanup-v2 must not appear in STORAGE_LIFECYCLE_SCHEDULE')
  assert.equal(tasks.has('weekly-cleanup'), true, 'canonical job weekly-cleanup must appear in STORAGE_LIFECYCLE_SCHEDULE')

  const archiveOnly = STORAGE_LIFECYCLE_SCHEDULE.find((row) => row.task === 'retention-archive-only')
  assert.equal(archiveOnly?.cron, '7,22,37,52 2-6 * * *')
})
