import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import schedulerManifest from '../../../infra/gcp-scheduler-jobs.json'
import { manifestRepeatingWindow } from './schedulerManifestGovernance'
import {
  getSchedulerStatus,
  SCHEDULER_STATUS_JOB_DEFS,
} from './schedulerStatus'

const manifestJobs = schedulerManifest.jobs as Array<{ id: string; task: string; schedule: string; timeZone?: string; description?: string }>
const deleteJobIds = new Set<string>((schedulerManifest as { deleteJobIds?: string[] }).deleteJobIds ?? [])

const normalizeSpelling = (cron: string) => cron.replace(/\bSUN-THU\b/g, '0-4').replace(/\s+taipei$/, '').trim()

function parseJobDefMetadataLiterals() {
  const src = readFileSync(new URL('./schedulerStatus.ts', import.meta.url), 'utf8')
  const start = src.indexOf('const JOB_DEF_METADATA')
  const end = src.indexOf('type SchedulerManifestJob')
  assert.ok(start > 0 && end > start, 'JOB_DEF_METADATA block must be present in schedulerStatus.ts')
  const block = src.slice(start, end)
  const rows: Array<{ id: string; scheduleExpr: string; cronExpr: string; literalCron: string | null }> = []
  for (const line of block.split('\n')) {
    const idMatch = /\{\s*id:\s*'([^']+)'/.exec(line)
    if (!idMatch) continue
    const id = idMatch[1]
    const schedMatch = /schedule:\s*('(?:[^'\\]|\\.)*'|`[^`]*`|[^,]+),\s*cron:/.exec(line)
    const cronMatch = /,\s*cron:\s*('(?:[^'\\]|\\.)*'|[^,}]+)/.exec(line)
    assert.ok(schedMatch && cronMatch, `unable to parse JOB_DEF_METADATA row for ${id}: ${line}`)
    const cronExpr = cronMatch[1].trim()
    const literalCron = cronExpr.startsWith("'") && cronExpr.endsWith("'") ? cronExpr.slice(1, -1) : null
    rows.push({ id, scheduleExpr: schedMatch[1].trim(), cronExpr, literalCron })
  }
  return rows
}

test('T4 (B8-4): JOB_DEF_METADATA literals match manifest schedules, *-watchdog labels derive from manifestRepeatingWindow, and deleted jobs carry empty cron', async () => {
  const metadataRows = parseJobDefMetadataLiterals()
  assert.ok(metadataRows.length > 40, 'sanity check: parsed JOB_DEF_METADATA rows')

  for (const row of metadataRows) {
    // rescore-10/11/12/1230 represent 4 logical trading slots served by one physical timer (canonicalCronFor exemption).
    if (/^rescore-(10|11|12|1230)$/.test(row.id)) continue

    if (deleteJobIds.has(row.id)) {
      assert.equal(row.literalCron, '', `deleted manifest job ${row.id} must have literal cron === '' in JOB_DEF_METADATA`)
      const runtimeDef = SCHEDULER_STATUS_JOB_DEFS.find((def) => def.id === row.id)
      assert.equal(runtimeDef?.cron, '', `deleted manifest job ${row.id} must have runtime cron === ''`)
      continue
    }

    const exact = manifestJobs.filter((job) => job.id === row.id)
    const taskOwned = manifestJobs.filter((job) => job.task === row.id)
    const owned = taskOwned.length > 0 ? taskOwned : exact
    if (owned.length === 0) continue

    if (row.literalCron !== null) {
      const normalized = normalizeSpelling(row.literalCron)
      const allowed = new Set<string>([
        [...new Set(owned.map((job) => job.schedule))].join(' + '),
        ...exact.map((job) => job.schedule),
      ])
      assert.ok(
        allowed.has(normalized),
        `JOB_DEF_METADATA[${row.id}] literal cron '${row.literalCron}' (normalized '${normalized}') drifted from manifest [${[...allowed].join(' | ')}]`,
      )
    }

    // Every UTC repeating *-watchdog row must derive its schedule label and cron from manifestRepeatingWindow(id).
    const manifestRow = exact[0]
    if (
      row.id.endsWith('-watchdog')
      && manifestRow
      && (manifestRow.timeZone ?? (schedulerManifest as any).timeZone) === 'UTC'
    ) {
      const expected = manifestRepeatingWindow(row.id)
      assert.equal(
        row.scheduleExpr,
        `manifestRepeatingWindow('${row.id}').label`,
        `${row.id} schedule must be derived via manifestRepeatingWindow('${row.id}').label`,
      )
      assert.equal(
        row.cronExpr,
        `manifestRepeatingWindow('${row.id}').cron`,
        `${row.id} cron must be derived via manifestRepeatingWindow('${row.id}').cron`,
      )
      const runtimeDef = SCHEDULER_STATUS_JOB_DEFS.find((def) => def.id === row.id)
      assert.equal(runtimeDef?.schedule, expected.label)
      assert.equal(runtimeDef?.cron, expected.cron)
    }
  }

  // Verify the 3 retired storage/backfill rows remain visible with RETIRED label and nextRun='N/A'.
  const env = {
    KV: { get: async () => null },
    DB: { prepare: () => ({ bind: () => ({ first: async () => null, all: async () => ({ results: [] }) }) }) },
  } as any
  const status = await getSchedulerStatus(env, '2026-12-10', Date.parse('2026-12-09T16:15:00Z'))
  for (const retiredId of ['data-domain-shadow-backfill-next', 'legacy-strategy-evidence-migration', 'legacy-hot-data-retirement']) {
    const job = status.jobs.find((item: any) => item.id === retiredId)
    assert.ok(job, `${retiredId} row must be retained for history`)
    assert.equal(job.cron, '')
    assert.equal(job.schedule, 'RETIRED · history retained')
    assert.equal(job.nextRun, 'N/A')
    assert.equal(job.lastStatus, 'sleep')
  }
})

