import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import { Miniflare } from 'miniflare'
import { adminControlRoutes } from '../routes/adminControlRoutes'
import { withPaperExecutionScope } from './paperExecutionScope'

const RUN_DATE = '2026-11-06'
const TRADE_DATE = '2026-11-09'
const RUN_ID = 'pipeline-dispatch:2026-11-06:run-canonical'
const AUTH_TOKEN = 'isolated-deferral-service-token'
const PUB_CHECKSUM = 'a'.repeat(64)

const atTw = (dateStr: string, hhmmss: string) => Date.parse(`${dateStr}T${hhmmss}+08:00`)

async function seedHarness(options: {
  pipelineStatus?: string
  pipelineLastError?: string | null
  owner?: string
  nowMs?: number
  fetchFrozen?: (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>
} = {}) {
  const mf = new Miniflare({
    modules: true,
    script: 'export default { fetch() { return new Response("isolated") } }',
    d1Databases: ['OPS'],
    kvNamespaces: ['KV'],
  })
  const db = await mf.getD1Database('OPS')
  const kv = await mf.getKVNamespace('KV') as unknown as KVNamespace

  await db.prepare(`
    CREATE TABLE pipeline_stage_runs (
      business_date TEXT NOT NULL,
      stage TEXT NOT NULL,
      canonical_run_id TEXT NOT NULL,
      status TEXT NOT NULL,
      cursor_key TEXT,
      processed_count INTEGER DEFAULT 0,
      expected_count INTEGER DEFAULT 0,
      persisted_count INTEGER DEFAULT 0,
      attempt_count INTEGER DEFAULT 0,
      lease_owner TEXT,
      lease_expires_at TEXT,
      last_error TEXT,
      queued_at TEXT,
      started_at TEXT,
      completed_at TEXT,
      updated_at TEXT,
      PRIMARY KEY (business_date, stage)
    )
  `).run()

  await db.prepare(`
    CREATE TABLE system_logs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      level TEXT NOT NULL,
      cron_name TEXT NOT NULL,
      message TEXT NOT NULL,
      meta TEXT,
      created_at TEXT DEFAULT CURRENT_TIMESTAMP
    )
  `).run()

  await db.prepare(`
    CREATE TABLE strategy_learning_runs (
      business_date TEXT NOT NULL,
      canonical_run_id TEXT NOT NULL,
      producer_run_id TEXT,
      status TEXT NOT NULL,
      expected_candidates INTEGER DEFAULT 0,
      processed_candidates INTEGER DEFAULT 0,
      expected_decision_rows INTEGER DEFAULT 0,
      persisted_decision_rows INTEGER DEFAULT 0,
      production_authority_intent INTEGER DEFAULT 1,
      policy_closure_status TEXT,
      policy_closure_reason TEXT,
      completed_at TEXT,
      PRIMARY KEY (business_date, canonical_run_id)
    )
  `).run()

  const ticketMigration = readFileSync('domain-migrations/ops/0011_scheduler_execution_tickets.sql', 'utf8')
  for (const sql of ticketMigration.replace(/^--.*$/gm, '').split(';').map((s) => s.trim()).filter(Boolean)) {
    await db.prepare(sql).run()
  }

  // Open evening-chain physical_root parked in triggered/awaiting_premarket state.
  await db.prepare(`
    INSERT INTO scheduler_execution_tickets_v1
      (ticket_id, dedupe_key, root_ticket_id, scheduler_job_id, task, business_date, run_id, attempt_id,
       ticket_kind, status, status_authority, payload_checksum, last_summary)
    VALUES ('root', 'root', 'root', 'evening-chain', 'evening-chain', ?, 'root-run', 'attempt',
            'physical_root', 'triggered', 'logical_child', 'checksum', 'awaiting_premarket')
  `).bind(RUN_DATE).run()

  for (const stage of ['finlab_market', 'finlab_sequence', 'screener_v2', 'post_screener_continuation']) {
    await db.prepare(`
      INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status)
      VALUES (?, ?, 'upstream', 'success')
    `).bind(RUN_DATE, stage).run()
  }

  await db.prepare(`
    INSERT INTO pipeline_stage_runs (business_date, stage, canonical_run_id, status, last_error)
    VALUES (?, 'pipeline_execution', ?, ?, ?)
  `).bind(
    RUN_DATE,
    RUN_ID,
    options.pipelineStatus ?? 'waiting',
    options.pipelineLastError === undefined ? 'awaiting_premarket' : options.pipelineLastError,
  ).run()

  const env = {
    DB: db,
    OPS_DB: db,
    KV: kv,
    MULTI_D1_ACTIVE_DOMAINS: 'ops',
    MULTI_D1_STRICT: 'true',
    STOCKVISION_AUTH_TOKEN: AUTH_TOKEN,
    ML_CONTROLLER_URL: 'https://controller.test',
    PAPER_DAILY_PLAN_OWNER: options.owner ?? 'premarket_once_v1',
  } as any

  const ports = {
    environment: env,
    accountId: 1,
    nowMs: options.nowMs ?? atTw(TRADE_DATE, '07:20:00'),
    databases: { ops: db as unknown as D1Database },
    fetchFrozen: options.fetchFrozen ?? (async () => Response.json({
      status: 'sealed',
      publication: {
        checksum: PUB_CHECKSUM,
        signal_date: RUN_DATE,
        run_id: RUN_ID,
        trade_date: TRADE_DATE,
      },
    })),
  }

  const postCallback = (payload: Record<string, unknown>) => adminControlRoutes.request(
    'https://local.test/api/admin/scheduler-callback',
    {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${AUTH_TOKEN}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(payload),
    },
    env,
    { waitUntil: () => {}, passThroughOnException: () => {} } as any,
  )

  return { mf, db, kv, env, ports, postCallback }
}

test('(3.3a / 3.3d) 11/09 scenario: redispatchable error defers terminal state and logs; later success transitions waiting->success', async () => {
  const h = await seedHarness({ nowMs: atTw(TRADE_DATE, '07:20:00') })
  try {
    await withPaperExecutionScope(h.ports, async () => {
      // 1. First execution fails with premarket_redispatchable=true (including a secret token in error to verify redaction).
      const deferRes = await h.postCallback({
        task: 'pipeline',
        status: 'error',
        run_date: RUN_DATE,
        run_id: RUN_ID,
        summary: 'run_id=' + RUN_ID + ' HMM failed',
        error: `ValueError: HMM_DECISION_LINEAGE_UNVERIFIED token=${AUTH_TOKEN}`,
        duration_ms: 120000,
        premarket_redispatchable: true,
        premarket_redispatch_reason: 'phase_failed:node_recommend',
      })
      assert.equal(deferRes.status, 200)
      assert.deepEqual(await deferRes.json(), {
        ok: true,
        deferred: true,
        reason: 'premarket_resume_redispatch_pending',
      })

      // pipeline_execution stays waiting/awaiting_premarket; evening-chain root NOT closed to error.
      const stageAfterDefer = await h.db.prepare(
        "SELECT status, last_error, completed_at FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution'",
      ).bind(RUN_DATE).first() as any
      assert.equal(stageAfterDefer.status, 'waiting')
      assert.equal(stageAfterDefer.last_error, 'awaiting_premarket')
      assert.equal(stageAfterDefer.completed_at, null)

      const rootAfterDefer = await h.db.prepare(
        "SELECT status, completed_at FROM scheduler_execution_tickets_v1 WHERE ticket_id='root'",
      ).first() as any
      assert.notEqual(rootAfterDefer.status, 'error')
      assert.equal(rootAfterDefer.completed_at, null)

      // 3.3(d): KV scheduler log status='running' + summary contains premarket_resume_failed_redispatch_pending; system_logs warn recorded without token.
      const kvLog = await h.kv.get(`scheduler:run:pipeline:${RUN_DATE}`, 'json') as any
      assert.equal(kvLog.status, 'running')
      assert.match(kvLog.summary, /premarket_resume_failed_redispatch_pending/)
      assert.match(kvLog.summary, /phase_failed:node_recommend/)
      assert.equal(kvLog.run_id, RUN_ID)
      assert.ok(!String(kvLog.error ?? '').includes(AUTH_TOKEN), 'KV error log must redact service token')

      const sysLog = await h.db.prepare(
        "SELECT level, cron_name, message, meta FROM system_logs WHERE cron_name='premarket-resume' ORDER BY id DESC LIMIT 1",
      ).first() as any
      assert.equal(sysLog.level, 'warn')
      assert.match(sysLog.message, /premarket_resume_failed_redispatch_pending/)
      assert.ok(!sysLog.message.includes(AUTH_TOKEN), 'system_logs message must redact service token')
      assert.ok(!String(sysLog.meta ?? '').includes(AUTH_TOKEN), 'system_logs meta must redact service token')

      // 2. Redispatched execution succeeds at 08:23 with serving_publication_checksum -> 200 and row transitions waiting -> success.
      const successRes = await h.postCallback({
        task: 'pipeline',
        status: 'success',
        run_date: RUN_DATE,
        run_id: RUN_ID,
        summary: `run_id=${RUN_ID} preds=20 recos_updated=5`,
        duration_ms: 600000,
        serving_publication_checksum: PUB_CHECKSUM,
      })
      assert.equal(successRes.status, 200)
      const successBody = await successRes.json() as any
      assert.equal(successBody.ok, true)
      assert.equal(successBody.serving_published, true)

      const stageAfterSuccess = await h.db.prepare(
        "SELECT status, last_error FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution'",
      ).bind(RUN_DATE).first() as any
      assert.equal(stageAfterSuccess.status, 'success')
      assert.equal(stageAfterSuccess.last_error, null)
    })
  } finally {
    await h.mf.dispose()
  }
})

for (const [label, extra] of [
  ['missing premarket_redispatchable', {}],
  ['premarket_redispatchable=false', { premarket_redispatchable: false }],
  ['premarket_redispatchable="true" (string)', { premarket_redispatchable: 'true' }],
] as const) {
  test(`(3.3b) ${label} does not defer; row becomes error and subsequent success returns 409 stale_pipeline_callback`, async () => {
    const h = await seedHarness({ nowMs: atTw(TRADE_DATE, '07:20:00') })
    try {
      await withPaperExecutionScope(h.ports, async () => {
        const errRes = await h.postCallback({
          task: 'pipeline',
          status: 'error',
          run_date: RUN_DATE,
          run_id: RUN_ID,
          summary: 'fatal failure',
          error: 'fatal_error',
          duration_ms: 1000,
          ...extra,
        })
        assert.equal(errRes.status, 200)
        const errBody = await errRes.json() as any
        assert.notEqual(errBody.deferred, true)

        const stage = await h.db.prepare(
          "SELECT status FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution'",
        ).bind(RUN_DATE).first() as any
        assert.equal(stage.status, 'error')

        // Existing invariant: error -> success on same run must still return 409 stale_pipeline_callback.
        const lateSuccess = await h.postCallback({
          task: 'pipeline',
          status: 'success',
          run_date: RUN_DATE,
          run_id: RUN_ID,
          summary: 'late success',
          duration_ms: 1000,
          serving_publication_checksum: PUB_CHECKSUM,
        })
        assert.equal(lateSuccess.status, 409)
        const staleBody = await lateSuccess.json() as any
        assert.equal(staleBody.reason, 'stale_pipeline_callback')
      })
    } finally {
      await h.mf.dispose()
    }
  })
}

for (const [label, cfg] of [
  ['past 08:45 cutoff', { nowMs: atTw(TRADE_DATE, '08:45:00') }],
  ['today equals run_date', { nowMs: atTw(RUN_DATE, '07:20:00') }],
  ['owner is not premarket_once_v1', { nowMs: atTw(TRADE_DATE, '07:20:00'), owner: 'legacy_v1' }],
  ['row is running instead of waiting/awaiting_premarket', { nowMs: atTw(TRADE_DATE, '07:20:00'), pipelineStatus: 'running', pipelineLastError: null }],
] as const) {
  test(`(3.3c) guard rejection (${label}) does not defer and transitions row to error`, async () => {
    const h = await seedHarness(cfg)
    try {
      await withPaperExecutionScope(h.ports, async () => {
        const res = await h.postCallback({
          task: 'pipeline',
          status: 'error',
          run_date: RUN_DATE,
          run_id: RUN_ID,
          summary: 'failed',
          error: 'boom',
          duration_ms: 1000,
          premarket_redispatchable: true,
          premarket_redispatch_reason: 'phase_failed:node_recommend',
        })
        assert.equal(res.status, 200)
        const body = await res.json() as any
        assert.notEqual(body.deferred, true)

        const stage = await h.db.prepare(
          "SELECT status FROM pipeline_stage_runs WHERE business_date=? AND stage='pipeline_execution'",
        ).bind(RUN_DATE).first() as any
        assert.equal(stage.status, 'error')
      })
    } finally {
      await h.mf.dispose()
    }
  })
}

test('(5.6) deferPremarketResumeFailure UPDATE uses PK index (no SCAN)', async () => {
  const h = await seedHarness()
  try {
    const plan = await h.db.prepare(`
      EXPLAIN QUERY PLAN
      UPDATE pipeline_stage_runs
         SET updated_at=CURRENT_TIMESTAMP
       WHERE business_date=? AND stage='pipeline_execution'
         AND canonical_run_id=? AND status='waiting' AND last_error='awaiting_premarket'
      RETURNING business_date
    `).bind(RUN_DATE, RUN_ID).all<{ detail: string }>()
    const details = (plan.results ?? []).map((r) => r.detail).join(' | ')
    assert.match(details, /SEARCH pipeline_stage_runs USING INDEX sqlite_autoindex_pipeline_stage_runs_1/)
    assert.doesNotMatch(details, /\bSCAN\b/)
  } finally {
    await h.mf.dispose()
  }
})
