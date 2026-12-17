import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import schedulerManifest from '../../../infra/gcp-scheduler-jobs.json'
import { POSTCLOSE_DISPATCH_TIMEOUT_MS, runPostcloseResearch } from './postcloseResearch'

function opsDbFixture() {
  const sqlite = new DatabaseSync(':memory:')
  const dir = new URL('../../domain-migrations/ops/', import.meta.url)
  for (const file of readdirSync(dir).filter((name) => name.endsWith('.sql')).sort()) {
    sqlite.exec(readFileSync(new URL(file, dir), 'utf8'))
  }
  const db = {
    prepare(sql: string) {
      let args: unknown[] = []
      const st = {
        bind(...values: unknown[]) { args = values; return st },
        async first() { return sqlite.prepare(sql).get(...args as any[]) ?? null },
        async all() { return { results: sqlite.prepare(sql).all(...args as any[]), success: true } },
        async run() { return { success: true, meta: { changes: Number(sqlite.prepare(sql).run(...args as any[]).changes) } } },
      }
      return st
    },
  }
  return { sqlite, db }
}

function makeEnv(ops: ReturnType<typeof opsDbFixture>) {
  const enqueued: unknown[] = []
  const env = {
    PAPER_DAILY_PLAN_OWNER: 'premarket_once_v1',
    ML_CONTROLLER_URL: 'https://controller.example',
    DB: ops.db,
    OPS_DB: ops.db,
    MULTI_D1_ACTIVE_DOMAINS: 'ops',
    MULTI_D1_STRICT: 'true',
    UPDATE_QUEUE: { send: async (msg: unknown) => { enqueued.push(msg) } },
  } as any
  return { env, enqueued }
}

test('T1: postclose dispatch timeout is 240s — 90s cold start succeeds, 250s aborts at 240s', async (t) => {
  assert.equal(POSTCLOSE_DISPATCH_TIMEOUT_MS, 240_000)
  const defaultDeadlineSec = Number(String((schedulerManifest as any).governance?.defaults?.attemptDeadline ?? '').replace(/s$/, ''))
  assert.equal(defaultDeadlineSec, 300)
  assert.ok(POSTCLOSE_DISPATCH_TIMEOUT_MS < defaultDeadlineSec * 1000, 'Worker timeout must stay below Cloud Scheduler attemptDeadline')

  const runWithSimulatedDelay = async (delayMs: number) => {
    const ops = opsDbFixture()
    ops.sqlite.prepare(`
      INSERT INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status)
      VALUES('2026-10-15', 'pipeline_execution', 'root-1015', 'success')
    `).run()
    const { env } = makeEnv(ops)

    let capturedPostcloseTimeoutMs: number | null = null
    let activeTimeoutMs = 0
    let activeController: AbortController | null = null
    const origTimeout = AbortSignal.timeout
    t.mock.method(AbortSignal, 'timeout', (ms: number) => {
      activeTimeoutMs = ms
      activeController = new AbortController()
      return activeController.signal
    })

    t.mock.method(globalThis, 'fetch', async (input: string, init?: RequestInit) => {
      const url = new URL(String(input))
      if (url.pathname === '/pipeline/v2/premarket-postclose') {
        capturedPostcloseTimeoutMs = activeTimeoutMs
        if (delayMs >= activeTimeoutMs) {
          const timeoutErr = new DOMException(`The operation was aborted due to timeout (${activeTimeoutMs}ms)`, 'TimeoutError')
          activeController?.abort(timeoutErr)
          throw init?.signal?.reason ?? timeoutErr
        }
        return Response.json({
          trade_date: '2026-10-16',
          status: 'dispatched',
          results: [{ status: 'dispatched', run_date: '2026-10-15', run_id: 'root-1015' }],
        })
      }
      if (url.pathname === '/pipeline/v2/premarket-state') {
        return Response.json({
          publication: {
            signal_date: '2026-10-15',
            run_id: 'root-1015',
            trade_date: '2026-10-16',
            checksum: 'a'.repeat(64),
          },
        })
      }
      throw new Error(`unexpected fetch ${url}`)
    })

    try {
      const result = await runPostcloseResearch(env, '2026-10-16')
      return { result, capturedPostcloseTimeoutMs }
    } finally {
      AbortSignal.timeout = origTimeout
      t.mock.restoreAll()
      ops.sqlite.close()
    }
  }

  // 90s delay > old 60s default, < new 240s timeout -> must succeed
  const ok = await runWithSimulatedDelay(90_000)
  assert.equal(ok.capturedPostcloseTimeoutMs, 240_000)
  assert.equal(ok.result, 'dispatched; research_jobs=1; research_completion=awaiting_callback')

  // 250s delay > 240s timeout -> must abort at 240s
  await assert.rejects(
    runWithSimulatedDelay(250_000),
    (err: unknown) => err instanceof DOMException && err.name === 'TimeoutError' && /240000ms/.test(err.message),
  )
})

test('T2: postclose retry is idempotent — second call reuses the same canonical run without creating a second stage or queue message', async (t) => {
  const ops = opsDbFixture()
  ops.sqlite.prepare(`
    INSERT INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status)
    VALUES('2026-10-15', 'pipeline_execution', 'root-1015', 'success')
  `).run()
  const { env, enqueued } = makeEnv(ops)

  let postcloseCalls = 0
  t.mock.method(globalThis, 'fetch', async (input: string) => {
    const url = new URL(String(input))
    if (url.pathname === '/pipeline/v2/premarket-postclose') {
      postcloseCalls++
      // Controller GCS claim returns the same dispatched run_id on retry.
      return Response.json({
        trade_date: '2026-10-16',
        status: 'dispatched',
        results: [{ status: 'dispatched', run_date: '2026-10-15', run_id: 'root-1015' }],
      })
    }
    if (url.pathname === '/pipeline/v2/premarket-state') {
      return Response.json({
        publication: {
          signal_date: '2026-10-15',
          run_id: 'root-1015',
          trade_date: '2026-10-16',
          checksum: 'a'.repeat(64),
        },
      })
    }
    throw new Error(`unexpected fetch ${url}`)
  })

  try {
    const first = await runPostcloseResearch(env, '2026-10-16')
    const second = await runPostcloseResearch(env, '2026-10-16')
    assert.equal(first, 'dispatched; research_jobs=1; research_completion=awaiting_callback')
    assert.equal(second, first)
    assert.equal(postcloseCalls, 2)

    const rows = ops.sqlite.prepare(`
      SELECT business_date, stage, canonical_run_id, status
      FROM pipeline_stage_runs
      WHERE stage = 'post_pipeline_chain'
    `).all() as Array<Record<string, unknown>>
    assert.equal(rows.length, 1, 'must never create a second canonical post_pipeline_chain row')
    assert.equal(rows[0].canonical_run_id, 'root-1015')
    assert.equal(rows[0].status, 'queued')
    assert.equal(enqueued.length, 1, 'second idempotent retry must not enqueue a duplicate post_pipeline_chain message')
  } finally {
    ops.sqlite.close()
  }
})

test('T3: manifest postclose-research-dispatch retryConfig matches B8-1a spec and stays within ticket attempt_count <= 3', () => {
  const job = (schedulerManifest.jobs as Array<Record<string, any>>).find((row) => row.id === 'postclose-research-dispatch')
  assert.ok(job, 'postclose-research-dispatch must exist in infra/gcp-scheduler-jobs.json')
  assert.deepEqual(job.retryConfig, {
    retryCount: 2,
    maxRetryDuration: '900s',
    minBackoffDuration: '60s',
    maxBackoffDuration: '300s',
    maxDoublings: 2,
  })

  const opsSql = readFileSync(new URL('../../domain-schemas/ops.sql', import.meta.url), 'utf8')
  const checkMatch = /attempt_count\s+INTEGER\s+NOT NULL\s+DEFAULT\s+1\s+CHECK\s*\(\s*attempt_count\s*>=\s*1\s+AND\s+attempt_count\s*<=\s*(\d+)\s*\)/i.exec(opsSql)
  assert.ok(checkMatch, 'ops.sql must define scheduler_execution_tickets_v1 attempt_count upper bound')
  const maxAttempts = Number(checkMatch[1])
  assert.equal(maxAttempts, 3)
  assert.ok(job.retryConfig.retryCount + 1 <= maxAttempts, `retryCount + 1 (${job.retryConfig.retryCount + 1}) must be <= ${maxAttempts}`)
})
