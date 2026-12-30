import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { Hono } from 'hono'
import {
  GCS_PREP_RETENTION_MONTHLY_TASK,
  buildGcsPrepRetentionMonthlyRunId,
  isValidGcsPrepRetentionCandidatesPath,
  parseGcsPrepRetentionDryRunQuery,
  runGcsPrepRetentionMonthly,
} from './gcsPrepRetentionMonthly'
import { buildAdminGcpTriggerTaskMap } from './adminTriggerGcpTasks'
import { schedulerHttpResultTicketStatus } from './schedulerExecutionTickets'
import { TASK_POLICIES } from './schedulerPolicy'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import { createAdminTriggerRoutes } from '../routes/adminTriggerRoutes'
import type { Bindings, Variables } from '../types'

const RUN_DATE = '2026-12-13'
const APPROVED_PATH = 'ops/gcs_prep_retention/runs/gcs-prep-retention-monthly-2026-12-13-0123456789abcdef/dry_run_candidates.json'
const fakeEnv = {
  ML_CONTROLLER_URL: 'https://controller.example',
  ML_CONTROLLER_TOKEN: 'tok',
  STOCKVISION_AUTH_TOKEN: 'svc-tok',
} as unknown as Bindings

async function run() {
  const runId = buildGcsPrepRetentionMonthlyRunId(RUN_DATE, '0123456789abcdef')
  assert.equal(runId, `gcs-prep-retention-monthly-${RUN_DATE}-0123456789abcdef`)

  // 1. Strict dry_run query parser: omitted defaults to true (dry-run list-only, Wei 12/23 AQ)
  assert.equal(parseGcsPrepRetentionDryRunQuery(undefined), true)
  assert.equal(parseGcsPrepRetentionDryRunQuery('1'), true)
  assert.equal(parseGcsPrepRetentionDryRunQuery('0'), false)
  for (const bad of ['true', 'false', 'yes', '2', '']) {
    assert.throws(() => parseGcsPrepRetentionDryRunQuery(bad), /gcs_prep_retention_dry_run_invalid/)
  }

  // 1b. Approved candidates path validator (F2)
  assert.equal(isValidGcsPrepRetentionCandidatesPath(APPROVED_PATH), true)
  for (const badPath of [
    'universal/foo.json',
    'ops/gcs_prep_retention/runs/r1/dry_run_report.json',
    'ops/gcs_prep_retention/runs/../x/dry_run_candidates.json',
    '/ops/gcs_prep_retention/runs/r1/dry_run_candidates.json',
    '',
  ]) {
    assert.equal(isValidGcsPrepRetentionCandidatesPath(badPath), false, `must reject ${badPath}`)
  }

  // 2. HTTP 400 validation at Worker trigger route (F1 & F2)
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

  // Invalid dry_run values -> 400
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

  // Explicit dry_run=0 WITHOUT approved candidates list -> 400 execute_requires_approved_candidates
  const noListResp = await app.fetch(
    new Request(`https://worker.example/api/admin/trigger/${GCS_PREP_RETENTION_MONTHLY_TASK}?sync=1&dry_run=0`, {
      method: 'POST',
      headers: { Authorization: 'Bearer svc-tok' },
    }),
    fakeEnv,
  )
  assert.equal(noListResp.status, 400)
  assert.equal(((await noListResp.json()) as { error?: string }).error, 'execute_requires_approved_candidates')

  // Invalid expect_candidates_gcs_path -> 400 gcs_prep_retention_expect_path_invalid
  const badPathResp = await app.fetch(
    new Request(
      `https://worker.example/api/admin/trigger/${GCS_PREP_RETENTION_MONTHLY_TASK}?sync=1&dry_run=0&expect_candidates_gcs_path=universal/other.json`,
      { method: 'POST', headers: { Authorization: 'Bearer svc-tok' } },
    ),
    fakeEnv,
  )
  assert.equal(badPathResp.status, 400)
  assert.equal(((await badPathResp.json()) as { error?: string }).error, 'gcs_prep_retention_expect_path_invalid')
  assert.equal(invoked, false, 'invalid trigger params must never invoke task handler')

  // 3. End-to-end parameter forwarding through REAL buildAdminGcpTriggerTaskMap -> runGcsPrepRetentionMonthly -> fetch
  //    (kills all 6 param-dropping mutations across Worker, admin task map, and controller payload!)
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
    // 3a. Scheduler default (`?sync=1&date=...`, no dry_run param) -> forwards dry_run: true, no expect path
    const defaultQueries: Record<string, string | undefined> = { date: RUN_DATE }
    const defaultTaskMap = buildAdminGcpTriggerTaskMap(
      { env: fakeEnv, req: { query: (k: string) => defaultQueries[k] } },
      {} as any,
    )
    const defaultSummary = await defaultTaskMap[GCS_PREP_RETENTION_MONTHLY_TASK]()
    assert.equal(calls.length, 1)
    assert.equal(calls[0].url, 'https://controller.example/datasets/gcs-prep-retention/monthly')
    assert.equal(calls[0].body.run_date, RUN_DATE)
    assert.equal(calls[0].body.dry_run, true, 'scheduler default sync=1 must send dry_run=true')
    assert.equal('expect_candidates_gcs_path' in calls[0].body, false)
    assert.equal(
      defaultSummary,
      `triggered gcs-prep-retention-monthly run_id=${calls[0].body.run_id} execution_id=dataset-snapshot-export-prep1 callback expected`,
    )
    assert.equal(schedulerHttpResultTicketStatus(GCS_PREP_RETENTION_MONTHLY_TASK, 'triggered'), 'triggered')

    // 3b. Approved execute (`?dry_run=0&expect_candidates_gcs_path=...`) -> forwards BOTH dry_run: false AND exact path
    const execQueries: Record<string, string | undefined> = {
      date: RUN_DATE,
      dry_run: '0',
      expect_candidates_gcs_path: APPROVED_PATH,
    }
    const execTaskMap = buildAdminGcpTriggerTaskMap(
      { env: fakeEnv, req: { query: (k: string) => execQueries[k] } },
      {} as any,
    )
    await execTaskMap[GCS_PREP_RETENTION_MONTHLY_TASK]()
    assert.equal(calls.length, 2)
    assert.equal(calls[1].body.dry_run, false, 'dry_run=0 must forward dry_run=false')
    assert.equal(calls[1].body.expect_candidates_gcs_path, APPROVED_PATH, 'approved path must be forwarded')

    // 3c. Direct runGcsPrepRetentionMonthly without options defaults to dry_run=true
    await runGcsPrepRetentionMonthly(fakeEnv, RUN_DATE)
    assert.equal(calls.length, 3)
    assert.equal(calls[2].body.dry_run, true)

    // 3d. Direct runGcsPrepRetentionMonthly with dryRun=false and NO approved list refuses without calling fetch
    const refused = await runGcsPrepRetentionMonthly(fakeEnv, RUN_DATE, { dryRun: false })
    assert.equal(refused, 'failed: gcs-prep-retention-monthly execute_requires_approved_candidates')
    assert.equal(calls.length, 3, 'refused execute must never call controller')
  } finally {
    globalThis.fetch = originalFetch
  }

  // 4. Summary formatting: dry-run, execute, cap alert, post-delete failure (F3), unknown failure (F3), pre-delete stops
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

  const partialZh = schedulerSummaryZh(
    GCS_PREP_RETENTION_MONTHLY_TASK,
    `run_id=${runId} deleted=1200 failed=3 PostDeleteRetentionError: prep_retention_partial_delete_failure:deleted=1200,failed=3`,
  )
  assert.equal(partialZh, 'GCS Prep 清理失敗（已刪 1,200 個物件，失敗 3 個，原因見明細）')
  assert.ok(!partialZh?.includes('刪除 0 筆'))

  const receiptFailZh = schedulerSummaryZh(
    GCS_PREP_RETENTION_MONTHLY_TASK,
    `run_id=${runId} deleted=1200 failed=0 PostDeleteRetentionError: prep_retention_receipt_upload_failed:deleted=1200,failed=0`,
  )
  assert.equal(receiptFailZh, 'GCS Prep 清理失敗（已刪 1,200 個物件，失敗 0 個，原因見明細）')
  assert.ok(!receiptFailZh?.includes('刪除 0 筆'))

  const unknownZh = schedulerSummaryZh(
    GCS_PREP_RETENTION_MONTHLY_TASK,
    `run_id=${runId} RuntimeError: connection_reset`,
  )
  assert.equal(unknownZh, 'GCS Prep 清理失敗（刪除狀態未明，請查明細）')
  assert.ok(!unknownZh?.includes('刪除 0 筆'))

  for (const errCode of [
    'monthly_training_freeze_active:walk_forward/oof_cohorts/c1/dispatch.json',
    'monthly_training_freeze_dispatches_missing',
    'execute_requires_approved_candidates',
    'expect_candidates_expired:as_of=2026-10-01,age_days=15,max_days=14',
    'expect_candidates_keep_days_mismatch:report=30,kv=60',
  ]) {
    assert.equal(
      schedulerSummaryZh(GCS_PREP_RETENTION_MONTHLY_TASK, `run_id=${runId} PrepRetentionError: ${errCode}`),
      'GCS Prep 清理中止（刪除 0 筆，原因見明細）',
    )
  }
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

  // 5. Scheduler policy & manifest PAUSED contract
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
