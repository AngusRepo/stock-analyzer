import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  GCS_PREP_RETENTION_MONTHLY_TASK,
  buildGcsPrepRetentionMonthlyRunId,
  runGcsPrepRetentionMonthly,
} from './gcsPrepRetentionMonthly'
import { schedulerHttpResultTicketStatus } from './schedulerExecutionTickets'
import { TASK_POLICIES } from './schedulerPolicy'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import type { Bindings } from '../types'

const RUN_DATE = '2026-12-13'
const fakeEnv = {
  ML_CONTROLLER_URL: 'https://controller.example',
  ML_CONTROLLER_TOKEN: 'tok',
} as unknown as Bindings

async function run() {
  const runId = buildGcsPrepRetentionMonthlyRunId(RUN_DATE, '0123456789abcdef')
  assert.equal(runId, `gcs-prep-retention-monthly-${RUN_DATE}-0123456789abcdef`)

  // 1. Dispatch contract
  const originalFetch = globalThis.fetch
  const calls: Array<{ url: string; body: Record<string, unknown> }> = []
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({
      url: String(input),
      body: JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>,
    })
    const body = calls[calls.length - 1].body
    return new Response(JSON.stringify({
      status: 'dispatched',
      execution_id: 'dataset-snapshot-export-prep1',
      run_date: body.run_date,
      run_id: body.run_id,
    }), { status: 200, headers: { 'Content-Type': 'application/json' } })
  }) as typeof fetch

  try {
    const summary = await runGcsPrepRetentionMonthly(fakeEnv, RUN_DATE)
    assert.equal(calls.length, 1)
    assert.equal(calls[0].url, 'https://controller.example/datasets/gcs-prep-retention/monthly')
    assert.equal(calls[0].body.run_date, RUN_DATE)
    assert.equal(calls[0].body.dry_run, false)
    assert.equal(
      summary,
      `triggered gcs-prep-retention-monthly run_id=${calls[0].body.run_id} execution_id=dataset-snapshot-export-prep1 callback expected`,
    )
    assert.equal(schedulerHttpResultTicketStatus(GCS_PREP_RETENTION_MONTHLY_TASK, 'triggered'), 'triggered')
  } finally {
    globalThis.fetch = originalFetch
  }

  // 2. Summary formatting for dry-run, execute, and cap alert
  assert.equal(
    schedulerSummaryZh(
      GCS_PREP_RETENTION_MONTHLY_TASK,
      `run_id=${runId} mode=dry_run kv=kv_keep_days_missing keep_days=90 candidate_runs=10 candidate_objects=120 candidate_gb=4.3 deleted=0 failed=0`,
    ),
    'GCS Prep 清理僅演練（刪除 0 筆）：候選 10 個 run，4.3 GB',
  )
  assert.equal(
    schedulerSummaryZh(
      GCS_PREP_RETENTION_MONTHLY_TASK,
      `run_id=${runId} mode=execute kv=configured keep_days=60 candidate_runs=32 candidate_objects=384 candidate_gb=19.1 deleted=384 failed=0`,
    ),
    'GCS Prep 清理完成：刪除 384 個物件，19.1 GB',
  )
  assert.equal(
    schedulerSummaryZh(
      GCS_PREP_RETENTION_MONTHLY_TASK,
      `run_id=${runId} ALERT DeletionCapExceededError: prep_deletion_cap_exceeded:runs=65/60,gb=52.1/60.0`,
    ),
    'GCS Prep 清理中止告警：超過單次上限（刪除 0 筆）',
  )

  // 3. Scheduler policy & manifest PAUSED contract
  assert.equal(TASK_POLICIES[GCS_PREP_RETENTION_MONTHLY_TASK]?.kind, 'maintenance')
  assert.equal(TASK_POLICIES[GCS_PREP_RETENTION_MONTHLY_TASK]?.holidayGated, false)

  const manifest = JSON.parse(readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')) as {
    jobs: Array<{ id: string; task: string; desiredState?: string; query?: string; timeZone?: string }>
  }
  const job = manifest.jobs.filter((row) => row.task === GCS_PREP_RETENTION_MONTHLY_TASK)
  assert.equal(job.length, 1)
  assert.equal(job[0].id, GCS_PREP_RETENTION_MONTHLY_TASK)
  assert.equal(job[0].desiredState, 'PAUSED')
  assert.equal(job[0].query, 'sync=1')
  assert.equal(job[0].timeZone, 'Asia/Taipei')

  const triggerRoutes = readFileSync('src/routes/adminTriggerRoutes.ts', 'utf8')
  assert.match(triggerRoutes.slice(0, triggerRoutes.indexOf('])')), /'gcs-prep-retention-monthly'/, 'sync=1 is required')

  console.log('gcsPrepRetentionMonthly.test.ts: all assertions passed')
}

run().catch((err) => {
  console.error(err)
  process.exit(1)
})
