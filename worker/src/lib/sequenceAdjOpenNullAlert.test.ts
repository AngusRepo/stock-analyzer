import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import {
  formatSequenceAdjOpenNullMessage,
  notifySequenceAdjOpenNullIfNeeded,
  parseSequenceAdjOpenNull,
} from './sequenceAdjOpenNullAlert'

const SIGNAL_DATE = '2026-09-11'
const PIPELINE_RUN = 'fixture-2026-09-11'

test('parseSequenceAdjOpenNull accepts only positive integer adj_open_null_count', () => {
  assert.equal(parseSequenceAdjOpenNull(null), null)
  assert.equal(parseSequenceAdjOpenNull({ adj_open_null_count: 0 }), null)
  assert.equal(parseSequenceAdjOpenNull({ adj_open_null_count: -1 }), null)
  assert.equal(parseSequenceAdjOpenNull({ adj_open_null_count: 1.5 }), null)
  assert.deepEqual(
    parseSequenceAdjOpenNull({
      adj_open_null_count: 3,
      affected_symbol_count: 2,
      symbols_sample: ['2330', '2317'],
      capture_id: 'capture-671',
      decision_date: SIGNAL_DATE,
    }),
    {
      adj_open_null_count: 3,
      affected_symbol_count: 2,
      symbols_sample: ['2330', '2317'],
      capture_id: 'capture-671',
      decision_date: SIGNAL_DATE,
    },
  )
})

test('notifySequenceAdjOpenNullIfNeeded skips zero/missing, alerts once on positive count, and never throws', async () => {
  const f = l4NativeFixture()
  try {
    const calls: Array<{ key: string; source: string; message: string }> = []
    const sendOnce = async (_env: any, key: string, source: string, message: string) => {
      calls.push({ key, source, message })
      return 'discord' as const
    }

    assert.equal(await notifySequenceAdjOpenNullIfNeeded(f.env, null, SIGNAL_DATE, { sendOnce }), 'skipped')
    assert.equal(
      await notifySequenceAdjOpenNullIfNeeded(f.env, { adj_open_null_count: 0 }, SIGNAL_DATE, { sendOnce }),
      'skipped',
    )
    assert.equal(calls.length, 0)

    const payload = {
      adj_open_null_count: 3,
      affected_symbol_count: 2,
      symbols_sample: ['2330', '2317'],
      capture_id: 'capture-671',
      decision_date: SIGNAL_DATE,
    }
    const res = await notifySequenceAdjOpenNullIfNeeded(f.env, payload, SIGNAL_DATE, { sendOnce })
    assert.equal(res, 'discord')
    assert.equal(calls.length, 1)
    assert.match(calls[0].key, /^seq-adj-open-null:[0-9a-f]{32}$/)
    assert.equal(calls[0].source, 'seq-adj-open-null')
    assert.equal(calls[0].message, formatSequenceAdjOpenNullMessage(payload, SIGNAL_DATE))
    assert.match(calls[0].message, /共 3 筆，影響 2 檔（範例：2330, 2317）；capture=capture-671/)

    const failRes = await notifySequenceAdjOpenNullIfNeeded(f.env, payload, SIGNAL_DATE, {
      sendOnce: async () => { throw new Error('channel_down') },
    })
    assert.equal(failRes, 'error')
  } finally {
    f.close()
  }
})

test('adminControlRoutes pipeline callback deduplicates adj_open null alerts and ignores stale callbacks', async () => {
  const { adminControlRoutes } = await import('../routes/adminControlRoutes')
  const f = l4NativeFixture()
  const originalFetch = globalThis.fetch
  const discordPosts: string[] = []
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'isolated-adj-open-alert-token'
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/webhook'
    f.env.UPDATE_QUEUE = { send: async () => {} } as any
    f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0011_scheduler_execution_tickets.sql', import.meta.url), 'utf8'))
    f.sqls.ops.prepare("UPDATE pipeline_stage_runs SET status='waiting' WHERE stage='pipeline_execution'").run()
    f.env.OPS_DB.batch = async (statements: any[]) => {
      f.sqls.ops.exec('SAVEPOINT b')
      try {
        const out = []
        for (const s of statements) out.push(await s.all())
        f.sqls.ops.exec('RELEASE b')
        return out
      } catch (error) {
        f.sqls.ops.exec('ROLLBACK TO b; RELEASE b')
        throw error
      }
    }
    globalThis.fetch = (async (url: string, init?: RequestInit) => {
      if (String(url) === 'https://discord.test/webhook') {
        const parsed = JSON.parse(String(init?.body ?? '{}'))
        discordPosts.push(String(parsed.content ?? ''))
        return new Response(null, { status: 204 })
      }
      return new Response('{}', { status: 200 })
    }) as typeof fetch

    const post = (body: Record<string, unknown>) => adminControlRoutes.request(
      'https://local.test/api/admin/scheduler-callback',
      {
        method: 'POST',
        headers: {
          Authorization: 'Bearer isolated-adj-open-alert-token',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(body),
      },
      f.env,
      { waitUntil() {}, passThroughOnException() {}, props: {} } as any,
    )

    const alertBody = {
      adj_open_null_count: 3,
      affected_symbol_count: 2,
      symbols_sample: ['2330', '2317'],
      capture_id: 'capture-671',
      decision_date: SIGNAL_DATE,
    }

    // 1. Stale terminal callback (409) must NOT emit an alert.
    const staleRes = await post({
      task: 'pipeline',
      status: 'success',
      run_date: SIGNAL_DATE,
      run_id: 'stale-run-id',
      summary: 'stale',
      sequence_adj_open_null: alertBody,
    })
    assert.equal(staleRes.status, 409)
    assert.equal(discordPosts.length, 0)

    // 2. Plain callback without sequence_adj_open_null (or count=0) must NOT emit an alert.
    const zeroRes = await post({
      task: 'pipeline',
      status: 'triggered',
      run_date: SIGNAL_DATE,
      run_id: PIPELINE_RUN,
      summary: 'triggered zero',
      sequence_adj_open_null: { ...alertBody, adj_open_null_count: 0 },
    })
    assert.equal(zeroRes.status, 200)
    assert.equal(discordPosts.length, 0)

    // 3. Accepted triggered callback with count=3 emits exactly 1 operator alert.
    const trigRes = await post({
      task: 'pipeline',
      status: 'triggered',
      run_date: SIGNAL_DATE,
      run_id: PIPELINE_RUN,
      summary: 'triggered adj_open_null=3',
      sequence_adj_open_null: alertBody,
    })
    assert.equal(trigRes.status, 200)
    assert.equal(discordPosts.length, 1)
    assert.match(discordPosts[0], /\[seq-adj-open-null\]/)
    assert.match(discordPosts[0], /共 3 筆，影響 2 檔/)

    // 4. Subsequent accepted success callback for the same date is deduplicated (still 1 alert).
    const okRes = await post({
      task: 'pipeline',
      status: 'success',
      run_date: SIGNAL_DATE,
      run_id: PIPELINE_RUN,
      summary: 'ok adj_open_null=3',
      sequence_adj_open_null: alertBody,
    })
    assert.equal(okRes.status, 200)
    assert.equal(discordPosts.length, 1)
  } finally {
    globalThis.fetch = originalFetch
    f.close()
  }
})
