import assert from 'node:assert/strict'
import fs from 'node:fs'
import { test } from 'node:test'
import {
  buildMopsOpenapiArchiveRunId,
  loadRecentTaiwanHolidaysFromKv,
  MOPS_OPENAPI_ARCHIVE_TASK,
  runMopsOpenapiArchive,
} from './mopsOpenapiArchive'
import { TASK_POLICIES } from './schedulerPolicy'
import { schedulerSummaryZh } from './schedulerSummaryZh'
import { getTaskDisplayName } from './schedulerRunLogger'

function makeEnv(kvEntries: Record<string, string> = {}) {
  const store = new Map(Object.entries(kvEntries))
  return {
    ML_CONTROLLER_URL: 'https://controller.test',
    ML_CONTROLLER_SECRET: 'test-secret',
    KV: {
      async get(key: string) {
        return store.get(key) ?? null
      },
    },
  } as any
}

test('mops-openapi-archive passes KV holidays to controller and returns structured summary on ok / skipped / unchanged', async () => {
  const origFetch = globalThis.fetch
  const calls: Array<{ url: string; body: any }> = []
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
    calls.push({ url: String(input), body: JSON.parse(String(init?.body ?? '{}')) })
    return new Response(JSON.stringify({
      status: 'ok',
      summary: 'twse=ok tpex=unchanged dividend:twse=skipped:non_trading_day,tpex=skipped:already_attempted',
      gaps: [],
    }), { status: 200, headers: { 'Content-Type': 'application/json' } })
  }) as typeof fetch

  try {
    const env = makeEnv({ 'holiday:2026-12-15': 'Test Holiday' })
    const holidays = await loadRecentTaiwanHolidaysFromKv(env.KV, '2026-12-16', 3)
    assert.deepEqual(holidays, ['2026-12-15'])

    const summary = await runMopsOpenapiArchive(env, '2026-12-16')
    assert.equal(calls.length, 1)
    assert.equal(calls[0].url, 'https://controller.test/archive/mops-openapi/run')
    assert.deepEqual(calls[0].body.holidays, ['2026-12-15'])
    assert.equal(calls[0].body.run_date, '2026-12-16')
    assert.match(calls[0].body.run_id, /^mops-openapi-archive-2026-12-16-[a-f0-9]{16}$/)
    assert.match(summary, /twse=ok tpex=unchanged dividend:twse=skipped:non_trading_day,tpex=skipped:already_attempted/)
    assert.ok(schedulerSummaryZh(MOPS_OPENAPI_ARCHIVE_TASK, summary))
  } finally {
    globalThis.fetch = origFetch
  }
})

test('mops-openapi-archive fails loudly on endpoint error or trading-day gap (never swallowed)', async () => {
  const origFetch = globalThis.fetch
  try {
    // Endpoint error
    globalThis.fetch = (async () => new Response(JSON.stringify({
      status: 'error',
      summary: 'twse=error:empty tpex=ok dividend:twse=ok,tpex=ok',
      gaps: [],
    }), { status: 200 })) as typeof fetch
    await assert.rejects(
      () => runMopsOpenapiArchive(makeEnv(), '2026-12-16'),
      /failed: mops-openapi-archive.*twse=error:empty/,
    )

    // Trading-day gap
    globalThis.fetch = (async () => new Response(JSON.stringify({
      status: 'error',
      summary: 'twse=ok tpex=ok dividend:twse=ok,tpex=ok gap:twse:2026-12-14',
      gaps: ['gap:twse:2026-12-14'],
    }), { status: 200 })) as typeof fetch
    await assert.rejects(
      () => runMopsOpenapiArchive(makeEnv(), '2026-12-16'),
      /gap:twse:2026-12-14/,
    )

    // Dividend error
    globalThis.fetch = (async () => new Response(JSON.stringify({
      status: 'error',
      summary: 'twse=ok tpex=ok dividend:twse=ok,tpex=error:header_changed',
      gaps: [],
    }), { status: 200 })) as typeof fetch
    await assert.rejects(
      () => runMopsOpenapiArchive(makeEnv(), '2026-12-16'),
      /tpex=error:header_changed/,
    )
  } finally {
    globalThis.fetch = origFetch
  }
})

test('mops-openapi-archive governance registration: policy, manifest, sync-required, display name, run_id', () => {
  const runId = buildMopsOpenapiArchiveRunId('2026-12-16', '0123456789abcdef')
  assert.equal(runId, 'mops-openapi-archive-2026-12-16-0123456789abcdef')
  assert.equal(TASK_POLICIES['mops-openapi-archive']?.kind, 'maintenance')
  assert.equal(TASK_POLICIES['mops-openapi-archive']?.holidayGated, false)
  assert.equal(getTaskDisplayName('mops-openapi-archive'), 'MOPS OpenAPI Daily Archive')

  const manifest = JSON.parse(fs.readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')) as {
    jobs: Array<{ id: string; schedule: string; task: string; attemptDeadline?: string; retryConfig?: Record<string, unknown> }>
  }
  const jobs = manifest.jobs.filter((j) => j.id === 'mops-openapi-archive')
  assert.equal(jobs.length, 1)
  assert.equal(jobs[0].schedule, '40 16 * * *')
  assert.equal(jobs[0].task, 'mops-openapi-archive')
  assert.equal(jobs[0].attemptDeadline, '120s')
  assert.equal(jobs[0].retryConfig?.retryCount, 2)

  const triggerRoutes = fs.readFileSync('src/routes/adminTriggerRoutes.ts', 'utf8')
  assert.match(triggerRoutes.slice(0, triggerRoutes.indexOf('])')), /'mops-openapi-archive'/)
})
