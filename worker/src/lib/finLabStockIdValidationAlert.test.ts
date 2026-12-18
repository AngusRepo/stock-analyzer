import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import {
  formatFinLabStockIdValidationMessage,
  notifyFinLabStockIdValidationIfNeeded,
  parseFinLabStockIdValidationAlerts,
} from './finLabStockIdValidationAlert'

const RUN_DATE = '2026-10-12'

test('parseFinLabStockIdValidationAlerts and notifyFinLabStockIdValidationIfNeeded handle empty, isolated, and blocked items', async () => {
  assert.deepEqual(parseFinLabStockIdValidationAlerts(null), [])
  assert.deepEqual(parseFinLabStockIdValidationAlerts([]), [])
  assert.equal(await notifyFinLabStockIdValidationIfNeeded({} as any, [], '2026-12-17', 'run-1'), 'skipped')

  const sent: Array<{ key: string; cron: string; msg: string; opts?: unknown }> = []
  const logs: Array<{ level: string; source: string; msg: string }> = []
  const isoPayload = [
    {
      lane: 'chip_diversity',
      field: 'security_lending_sell',
      isolated_count: 1,
      non_empty_col_count: 2235,
      ratio: 0.000447,
      max_isolated_ratio: 0.05,
      blocked: false,
      reason: 'isolated_invalid_stock_id',
      samples: ['nan'],
    },
  ]
  const resIso = await notifyFinLabStockIdValidationIfNeeded(
    { OPS_DB: {}, MULTI_D1_ACTIVE_DOMAINS: 'ops', MULTI_D1_STRICT: 'true' } as any,
    isoPayload,
    RUN_DATE,
    'finlab-20261012',
    {
      sendOnce: async (_env, key, cron, msg, opts) => {
        sent.push({ key, cron, msg, opts })
        return 'discord'
      },
      writeLog: async (_db, level, source, msg) => {
        logs.push({ level, source, msg })
      },
    },
  )
  assert.equal(resIso, 'discord')
  assert.equal(sent.length, 1)
  assert.equal(sent[0].opts, undefined, 'must NOT bypass sendOperatorAlertOnce dedup with { newEvent: true }')
  assert.equal(logs.length, 1)
  assert.ok(sent[0].msg.includes('隔離告警'))
  assert.ok(sent[0].msg.includes('chip_diversity.security_lending_sell'))
  assert.ok(sent[0].msg.includes('1/2235'))
  assert.ok(sent[0].msg.includes('nan'))

  const blockedMsg = formatFinLabStockIdValidationMessage(
    parseFinLabStockIdValidationAlerts([
      {
        lane: 'chip_diversity',
        field: 'security_lending_sell',
        isolated_count: 6,
        non_empty_col_count: 100,
        ratio: 0.06,
        max_isolated_ratio: 0.05,
        blocked: true,
        reason: 'invalid_stock_id_isolation_ratio_exceeded',
        samples: ['BAD1', 'BAD2'],
      },
    ]),
    '2026-12-17',
    'finlab-20261217',
  )
  assert.ok(blockedMsg.includes('驗證阻擋告警'))
  assert.ok(blockedMsg.includes('BLOCKED 6/100'))
  assert.ok(blockedMsg.includes('6.00%'))
})

test('adminControlRoutes finlab-v4-backfill terminal callback routes alerts to Discord + ops system_logs and deduplicates repeats (kills R14/R15/R17)', async () => {
  const { adminControlRoutes } = await import('../routes/adminControlRoutes')
  const f = l4NativeFixture()
  const originalFetch = globalThis.fetch
  const discordPosts: string[] = []
  try {
    f.env.STOCKVISION_AUTH_TOKEN = 'finlab-stock-id-alert-test-token'
    f.env.DISCORD_WEBHOOK_URL = 'https://discord.test/webhook-finlab-stock-id'
    f.env.UPDATE_QUEUE = { send: async () => {} } as any
    f.sqls.ops.exec(fs.readFileSync(new URL('../../domain-migrations/ops/0011_scheduler_execution_tickets.sql', import.meta.url), 'utf8'))
    f.sqls.ops.exec(`
      CREATE TABLE IF NOT EXISTS system_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        level TEXT,
        cron_name TEXT,
        message TEXT,
        meta TEXT,
        created_at TEXT
      );
    `)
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
      if (String(url) === 'https://discord.test/webhook-finlab-stock-id') {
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
          Authorization: 'Bearer finlab-stock-id-alert-test-token',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(body),
      },
      f.env,
      { waitUntil() {}, passThroughOnException() {}, props: {} } as any,
    )

    const isolatedBody = {
      task: 'finlab-v4-backfill',
      status: 'success',
      run_date: RUN_DATE,
      run_id: 'finlab-v4-daily-20261012-1',
      summary: 'backfill ready stock_id_validation_alerts=1',
      continue_evening_chain: false,
      result: {
        run_id: 'finlab-v4-daily-20261012-1',
        stock_id_validation_alerts: [
          {
            lane: 'chip_diversity',
            field: 'security_lending_sell',
            isolated_count: 1,
            non_empty_col_count: 2235,
            ratio: 0.000447,
            max_isolated_ratio: 0.05,
            blocked: false,
            reason: 'isolated_invalid_stock_id',
            samples: ['nan'],
          },
        ],
      },
    }

    // 1st POST: delivers Discord alert + writes ops system_logs row
    const res1 = await post(isolatedBody)
    assert.equal(res1.status, 200)
    assert.equal(discordPosts.length, 1)
    assert.ok(discordPosts[0].includes('隔離告警'))
    assert.ok(discordPosts[0].includes('1/2235'))
    const logRows = f.sqls.ops.prepare(
      "SELECT level, cron_name, message FROM system_logs WHERE cron_name = 'finlab-stock-id-validation'",
    ).all() as Array<{ level: string; cron_name: string; message: string }>
    assert.equal(logRows.length, 1)
    assert.equal(logRows[0].level, 'warn')
    assert.ok(logRows[0].message.includes('security_lending_sell'))

    // 2nd identical POST (e.g. Modal callback retry): MUST deduplicate Discord delivery (kills R17)!
    const res2 = await post(isolatedBody)
    assert.equal(res2.status, 200)
    assert.equal(discordPosts.length, 1, 'duplicate callback must NOT send duplicate Discord alert')

    // 2b (S6, kills R26): same items on NEXT trading day MUST NOT be suppressed by prior day's 14d marker!
    const resNextDay = await post({
      ...isolatedBody,
      run_date: '2026-10-13',
      run_id: 'finlab-v4-daily-20261013-1',
    })
    assert.equal(resNextDay.status, 200)
    assert.equal(discordPosts.length, 2, 'S6 (kills R26): next-day alert with same items must send a new Discord alert')

    // 2c (S6, kills R27): same date/lane/field/count upgraded from isolated -> blocked MUST NOT be suppressed!
    const resUpgradedBlocked = await post({
      ...isolatedBody,
      status: 'error',
      result: {
        ...isolatedBody.result,
        stock_id_validation_alerts: [
          {
            ...isolatedBody.result.stock_id_validation_alerts[0],
            blocked: true,
            reason: 'invalid_stock_id_format',
          },
        ],
      },
    })
    assert.equal(resUpgradedBlocked.status, 200)
    assert.equal(discordPosts.length, 3, 'S6 (kills R27): blocked upgrade on same date/field/count must send a new Discord alert')

    // 3rd POST: blocked (>5%) terminal error callback delivers blocking alert
    const blockedBody = {
      task: 'finlab-v4-backfill',
      status: 'error',
      run_date: '2026-12-11',
      run_id: 'finlab-v4-daily-20261211-1',
      summary: 'backfill blocked stock_id_validation_alerts=1',
      error: 'invalid_stock_id_isolation_ratio_exceeded',
      continue_evening_chain: false,
      result: {
        run_id: 'finlab-v4-daily-20261211-1',
        stock_id_validation_alerts: [
          {
            lane: 'chip_diversity',
            field: 'security_lending_sell',
            isolated_count: 2259,
            non_empty_col_count: 2259,
            ratio: 1.0,
            max_isolated_ratio: 0.05,
            blocked: true,
            reason: 'invalid_stock_id_isolation_ratio_exceeded',
            samples: ['2330-台積電'],
          },
        ],
      },
    }
    const res3 = await post(blockedBody)
    assert.equal(res3.status, 200)
    assert.equal(discordPosts.length, 4)
    assert.ok(discordPosts[3].includes('驗證阻擋告警'))
    assert.ok(discordPosts[3].includes('BLOCKED 2259/2259'))
  } finally {
    globalThis.fetch = originalFetch
    f.close()
  }
})
