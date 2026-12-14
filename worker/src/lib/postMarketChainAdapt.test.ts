import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { readFileSync, readdirSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { setAdaptiveParams } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import {
  ADAPT_RETRY_DELAY_MS,
  runAdaptiveUpdateWithRetry,
  runPostVerifyCallbackChain,
} from './postMarketChain'
import type { PostVerifyTaskResult } from './postVerifyTaskCheckpoint'

const DATE = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
const RUN_ID = `pipeline-dispatch:${DATE}:adapt-test`

function domainDb(domain: string, files?: (name: string) => boolean) {
  const sqlite = new DatabaseSync(':memory:')
  const dir = new URL(`../../domain-migrations/${domain}/`, import.meta.url)
  for (const file of readdirSync(dir).filter((name) => name.endsWith('.sql') && (files?.(name) ?? true)).sort()) {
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
    async batch(statements: Array<{ run: () => Promise<unknown> }>) {
      const out = []
      for (const st of statements) out.push(await st.run())
      return out
    },
  }
  return { sqlite, db }
}

async function makeChainFixture() {
  const ops = domainDb('ops')
  const market = domainDb('market')
  const core = domainDb('core', (name) => name.startsWith('0001_'))
  const learning = domainDb('learning')
  const paper = domainDb('paper')

  ops.sqlite.prepare(`
    INSERT INTO pipeline_stage_runs(business_date, stage, canonical_run_id, status, lease_owner, lease_expires_at)
    VALUES(?, 'post_verify_chain', ?, 'running', 'lease-1', '2099-01-01 00:00:00')
  `).run(DATE, RUN_ID)
  ops.sqlite.prepare(`
    INSERT INTO scheduler_execution_tickets_v1(
      ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date,
      run_id, attempt_id, ticket_kind, status, status_authority, payload_checksum, updated_at
    ) VALUES('root-adapt', 'root-adapt', 'root-adapt', 'evening-chain', 'evening-chain', ?,
      ?, 'attempt-1', 'physical_root', 'running', 'scheduler_http', 'checksum', '2026-12-14 14:00:00')
  `).run(DATE, RUN_ID)

  // Seed inputs required by queryAdaptiveInputs in adaptiveEngine.ts
  const regimePayload = buildMarketRegimeState({
    label: 'bull_market',
    runDate: DATE,
    computedAt: '2026-12-12T14:00:00.000Z',
    source: 'hmm',
  })
  const regimeJson = JSON.stringify(regimePayload)
  const regimeChecksum = createHash('sha256').update(regimeJson).digest('hex')
  market.sqlite.prepare(`
    INSERT INTO market_regime_state_history_v1(
      run_date, schema_version, effective_label, raw_label, family, source,
      hmm_state, regime_index, state_json, state_checksum, computed_at, persisted_at
    ) VALUES(?, 'market-regime-state-v1', 'bull_market', 'bull_market', 'bull', 'hmm',
      0, 0, ?, ?, ?, ?)
  `).run(DATE, regimeJson, regimeChecksum, '2026-12-12T14:00:00.000Z', '2026-12-12T14:00:00.000Z')
  core.sqlite.prepare(`
    INSERT INTO market_risk(date, risk_score, risk_level)
    VALUES(?, 42, 'medium')
  `).run(DATE)

  const kv = new Map<string, string>()
  kv.set('trading:config', JSON.stringify({
    L2_formula: {},
    signal: { buySignalScore: 60 },
    exit: { swingHardStopPct: -0.07, swingMaxHoldSessions: 15 },
    position: { maxPositions: 5 },
  }))
  const KV = {
    get: async (key: string, type?: string) => {
      const val = kv.get(key) ?? null
      return val != null && type === 'json' ? JSON.parse(val) : val
    },
    put: async (key: string, value: string) => { kv.set(key, value) },
    delete: async (key: string) => { kv.delete(key) },
  }
  await setAdaptiveParams(
    KV as any,
    { version: 1, confidence_delta: 0.01, position_pct_delta: 0 } as any,
    { source: 'ml-controller', fallback: false },
  )
  const env = {
    DB: core.db,
    CORE_DB: core.db,
    OPS_DB: ops.db,
    MARKET_DB: market.db,
    LEARNING_DB: learning.db,
    PAPER_DB: paper.db,
    KV,
    MULTI_D1_ACTIVE_DOMAINS: 'core,ops,market,learning,paper',
    MULTI_D1_STRICT: 'true',
    CF_VERSION_METADATA: { tag: 'a'.repeat(40), id: 'version-A', timestamp: 'now' },
    ML_CONTROLLER_URL: 'https://controller.example',
    ML_CONTROLLER_SECRET: 'test-secret',
  } as any

  const ctx = {
    runDate: DATE,
    upstreamRunId: RUN_ID,
    stageLeaseOwner: 'lease-1',
    assertStageLease: async () => {},
  } as any

  const authority = async () => ({
    allowed: true,
    liveEffectsAllowed: true,
    runScope: 'live' as const,
    reason: 'test_live',
  })

  const close = () => {
    ops.sqlite.close()
    market.sqlite.close()
    core.sqlite.close()
    learning.sqlite.close()
    paper.sqlite.close()
  }
  return { ops, env, ctx, kv, authority, close }
}

const mockOkTask = (task: string, status: PostVerifyTaskResult['status'] = 'success'): PostVerifyTaskResult => ({
  task,
  status,
  summary: `${task} ok`,
  critical: true,
})

test('T7 (B8-3 Option A): adapt 503 then 200 retries once, writes ml:adaptive_params KV, and marks task success', async (t) => {
  const f = await makeChainFixture()
  let riskAssessCalls = 0
  t.mock.method(globalThis, 'fetch', async (input: string) => {
    const url = new URL(String(input))
    if (url.pathname === '/risk-assess') {
      riskAssessCalls++
      if (riskAssessCalls === 1) return new Response('service unavailable', { status: 503 })
      return Response.json({
        summary: 'Adaptive updated on retry',
        adaptive_params: {
          version: 2,
          computed_at: new Date().toISOString(),
          confidence_delta: 0.02,
          position_pct_delta: 0,
        },
      })
    }
    throw new Error(`unexpected fetch ${url}`)
  })

  try {
    const summary = await runAdaptiveUpdateWithRetry(f.env, {
      deadlineAt: Date.now() + 180_000,
      retryDelayMs: 0,
    })
    assert.equal(riskAssessCalls, 2, 'adapt must retry once after 503')
    assert.match(summary, /Adaptive updated on retry/)
    const saved = await f.env.KV.get('ml:adaptive_params', 'json')
    assert.ok(saved, 'ml:adaptive_params must be written to KV after retry succeeds')
    assert.equal(saved.version, 2)
    assert.equal(saved.confidence_delta, 0.02)

    const status = await runPostVerifyCallbackChain(f.env, f.ctx, {
      productionAuthority: f.authority as any,
      taskRunner: async (task) => (
        task === 'adapt'
          ? { task, status: 'success', summary, critical: true }
          : mockOkTask(task)
      ),
    })
    const chainLog = await f.env.KV.get(`scheduler:run:post-verify-chain:${DATE}`, 'json')
    assert.equal(status, 'success')
    assert.match(chainLog?.summary ?? '', /adapt:success/)
  } finally {
    f.close()
  }
})

test('T7 (B8-3 Option A): adapt 503 then 503 records adapt=error but post-verify chain still returns success/waiting without throwing', async (t) => {
  for (const strategyStatus of ['success', 'triggered'] as const) {
    const f = await makeChainFixture()
    let riskAssessCalls = 0
    t.mock.method(globalThis, 'fetch', async (input: string) => {
      const url = new URL(String(input))
      if (url.pathname === '/risk-assess') {
        riskAssessCalls++
        return new Response('still unavailable', { status: 503 })
      }
      throw new Error(`unexpected fetch ${url}`)
    })

    try {
      let adaptErrorSummary = ''
      await assert.rejects(
        runAdaptiveUpdateWithRetry(f.env, {
          deadlineAt: Date.now() + 180_000,
          retryDelayMs: 0,
        }),
        (err: unknown) => {
          adaptErrorSummary = err instanceof Error ? err.message : String(err)
          return /HTTP 503/.test(adaptErrorSummary)
        },
      )
      assert.equal(riskAssessCalls, 2, 'adapt must retry once then stop on second 503')
      const unchanged = await f.env.KV.get('ml:adaptive_params', 'json')
      assert.equal(unchanged?.version, 1, 'KV must remain untouched when both attempts fail')
      assert.equal(unchanged?.confidence_delta, 0.01)

      const status = await runPostVerifyCallbackChain(f.env, f.ctx, {
        productionAuthority: f.authority as any,
        taskRunner: async (task) => {
          if (task === 'adapt') return { task, status: 'error', summary: adaptErrorSummary, critical: true }
          if (task === 'strategy-learning') return mockOkTask(task, strategyStatus)
          return mockOkTask(task)
        },
      })
      assert.equal(status, strategyStatus === 'triggered' ? 'waiting' : 'success')
      const chainLog = await f.env.KV.get(`scheduler:run:post-verify-chain:${DATE}`, 'json')
      assert.match(chainLog?.summary ?? '', /adapt:error/)
    } finally {
      t.mock.restoreAll()
      f.close()
    }
  }
})

test('T7 (B8-3 Option A): postMarketChain wires adapt through runAdaptiveUpdateWithRetry with critical:false and independentEffect:true', () => {
  const src = readFileSync(new URL('./postMarketChain.ts', import.meta.url), 'utf8')
  const adaptStart = src.indexOf("'adapt',")
  assert.ok(adaptStart >= 0, 'adapt liveTask call must exist in postMarketChain.ts')
  const adaptBlock = src.slice(adaptStart, src.indexOf("'daily-report'", adaptStart))
  assert.match(adaptBlock, /runAdaptiveUpdateWithRetry\(env,\s*\{\s*deadlineAt:\s*budget\.deadlineAt\s*\}\)/)
  assert.match(adaptBlock, /critical:\s*false/)
  assert.match(adaptBlock, /independentEffect:\s*true/)
})

test('T7 (B8-3 Option A): default retry delay is 30s, timeout triggers 1 retry, 400 does not retry, and tight budget skips sleep', async () => {
  assert.equal(ADAPT_RETRY_DELAY_MS, 30_000)

  // TimeoutError -> retries once with default 30s delay
  const sleeps: number[] = []
  let attempts = 0
  const ok = await runAdaptiveUpdateWithRetry({} as any, {
    deadlineAt: Date.now() + 180_000,
    sleep: async (ms) => { sleeps.push(ms) },
    runner: async () => {
      attempts++
      if (attempts === 1) throw new DOMException('request timed out', 'TimeoutError')
      return 'Controller OK after timeout'
    },
  })
  assert.equal(ok, 'Controller OK after timeout')
  assert.equal(attempts, 2)
  assert.deepEqual(sleeps, [30_000])

  // HTTP 400 -> non-retryable, only 1 call
  let calls400 = 0
  await assert.rejects(
    runAdaptiveUpdateWithRetry({} as any, {
      deadlineAt: Date.now() + 180_000,
      sleep: async () => { throw new Error('must not sleep on 400') },
      runner: async () => {
        calls400++
        throw new Error('Controller /risk-assess HTTP 400')
      },
    }),
    /HTTP 400/,
  )
  assert.equal(calls400, 1)

  // Remaining budget <= retryDelayMs -> does not sleep or retry beyond task timeout
  let callsTight = 0
  await assert.rejects(
    runAdaptiveUpdateWithRetry({} as any, {
      deadlineAt: Date.now() + 10_000,
      sleep: async () => { throw new Error('must not sleep when budget exhausted') },
      runner: async () => {
        callsTight++
        throw new Error('Controller /risk-assess HTTP 503')
      },
    }),
    /HTTP 503/,
  )
  assert.equal(callsTight, 1)
})
