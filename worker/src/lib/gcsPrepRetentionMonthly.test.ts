import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { Hono } from 'hono'
import {
  GCS_PREP_RETENTION_MONTHLY_TASK,
  buildGcsPrepRetentionMonthlyRunId,
  parseGcsPrepRetentionDryRunQuery,
  runGcsPrepRetentionMonthly,
} from './gcsPrepRetentionMonthly'
import { schedulerHttpResultTicketStatus } from './schedulerExecutionTickets'
import { TASK_POLICIES } from './schedulerPolicy'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import type { Bindings, Variables } from '../types'

const RUN_DATE = '2026-12-13'
const fakeEnv = {
  ML_CONTROLLER_URL: 'https://controller.example',
  ML_CONTROLLER_TOKEN: 'tok',
  STOCKVISION_AUTH_TOKEN: 'svc-tok',
} as unknown as Bindings

async function run() {
  const runId = buildGcsPrepRetentionMonthlyRunId(RUN_DATE, '0123456789abcdef')
  assert.equal(runId, `gcs-prep-retention-monthly-${RUN_DATE}-0123456789abcdef`)

  // 1. Strict dry_run query parser (F2)
  assert.equal(parseGcsPrepRetentionDryRunQuery(undefined), false)
  assert.equal(parseGcsPrepRetentionDryRunQuery('0'), false)
  assert.equal(parseGcsPrepRetentionDryRunQuery('1'), true)
  for (const bad of ['true', 'false', 'yes', '2', '']) {
    assert.throws(() => parseGcsPrepRetentionDryRunQuery(bad), /gcs_prep_retention_dry_run_invalid/)
  }

  // 1b. HTTP 400 on invalid dry_run query param at trigger route (F2)
  let invoked = false
  const app = new Hono<{ Bindings: Bindings; Variables: Variables }>()
  app.route('/', createAdminTriggerRoutes({
    buildTaskMap: () => ({
      [GCS_PREP_RETENTION_MONTHLY_TASK]: async () => {
        invoked = true
        return 'ok'
      },
    }),
  }))
  for (const bad of ['true', 'yes', 'false', '2']) {
    const resp = await app.fetch(
      new Request(`https://worker.example/api/admin/trigger/${GCS_PREP_RETENTION_MONTHLY_TASK}?sync=1&dry_run=${bad}`, {
        method: 'POST',
        headers: { Authorization: 'Bearer svc-tok' },
      }),
      fakeEnv,
    )
    assert.equal(resp.status, 400, `dry_run=${bad} must return HTTP 400`)
    const body = await resp.json() as { error?: string }
    assert.match(String(body.error ?? ''), /gcs_prep_retention_dry_run_invalid/)
  }
  assert.equal(invoked, false, 'invalid dry_run must never invoke task handler')

  // 2. Dispatch contract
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

  // 3. Summary formatting: dry-run, execute, cap alert, post-delete failure (F3), unknown failure (F3)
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

  // F3: post-delete failure with deleted=1200, failed=3 must NEVER say 刪除 0 筆
  const partialZh = schedulerSummaryZh(
    GCS_PREP_RETENTION_MONTHLY_TASK,
    `run_id=${runId} deleted=1200 failed=3 PostDeleteRetentionError: prep_retention_partial_delete_failure:deleted=1200,failed=3`,
  )
  assert.equal(partialZh, 'GCS Prep 清理失敗（已刪 1,200 個物件，失敗 3 個，原因見明細）')
  assert.ok(!partialZh?.includes('刪除 0 筆'), 'must never say 刪除 0 筆 after deletions occurred')

  // F3: receipt upload failure after 1200 deleted must report 1,200 deleted
  const receiptFailZh = schedulerSummaryZh(
    GCS_PREP_RETENTION_MONTHLY_TASK,
    `run_id=${runId} deleted=1200 failed=0 PostDeleteRetentionError: prep_retention_receipt_upload_failed:deleted=1200,failed=0`,
  )
  assert.equal(receiptFailZh, 'GCS Prep 清理失敗（已刪 1,200 個物件，失敗 0 個，原因見明細）')
  assert.ok(!receiptFailZh?.includes('刪除 0 筆'))

  // F3: unknown exception must NOT claim 刪除 0 筆
  const unknownZh = schedulerSummaryZh(
    GCS_PREP_RETENTION_MONTHLY_TASK,
    `run_id=${runId} RuntimeError: connection_reset`,
  )
  assert.equal(unknownZh, 'GCS Prep 清理失敗（刪除狀態未明，請查明細）')
  assert.ok(!unknownZh?.includes('刪除 0 筆'))

  // F3: confirmed pre-delete stop may say 刪除 0 筆
  assert.equal(
    schedulerSummaryZh(
      GCS_PREP_RETENTION_MONTHLY_TASK,
      `run_id=${runId} PrepRetentionError: monthly_training_freeze_active:walk_forward/oof_cohorts/c1/dispatch.json`,
    ),
    'GCS Prep 清理中止（刪除 0 筆，原因見明細）',
  )
  assert.equal(
    schedulerSummaryZh(
      GCS_PREP_RETENTION_MONTHLY_TASK,
      `run_id=${runId} PrepRetentionError: soft_delete_policy_unreadable`,
    ),
    'GCS Prep 清理中止（刪除 0 筆，權限不足無法讀取 bucket soft delete 設定）',
  )
  assert.equal(
    schedulerSummaryZh(
      GCS_PREP_RETENTION_MONTHLY_TASK,
      `run_id=${runId} PreconditionFailed: 412 already exists`,
    ),
    'GCS Prep 清理中止（重複執行或收據已存在，請查明細）',
  )

  // 4. Scheduler policy & manifest PAUSED contract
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
