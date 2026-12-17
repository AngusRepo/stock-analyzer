import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import {
  formatFinLabStockIdValidationMessage,
  notifyFinLabStockIdValidationIfNeeded,
  parseFinLabStockIdValidationAlerts,
} from './finLabStockIdValidationAlert'

async function runTests(): Promise<void> {
  // 1. Parse & skip empty
  assert.deepEqual(parseFinLabStockIdValidationAlerts(null), [])
  assert.deepEqual(parseFinLabStockIdValidationAlerts([]), [])
  assert.equal(await notifyFinLabStockIdValidationIfNeeded({} as any, [], '2026-12-17', 'run-1'), 'skipped')

  // 2. Isolated alert (< 5%): formats clearly, writes ops log, and calls sendOperatorAlertOnce
  const sent: Array<{ key: string; cron: string; msg: string }> = []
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
    '2026-10-12',
    'finlab-20261012',
    {
      sendOnce: async (_env, key, cron, msg) => {
        sent.push({ key, cron, msg })
        return 'discord'
      },
      writeLog: async (_db, level, source, msg) => {
        logs.push({ level, source, msg })
      },
    },
  )
  assert.equal(resIso, 'discord')
  assert.equal(sent.length, 1)
  assert.equal(logs.length, 1)
  assert.ok(sent[0].msg.includes('隔離告警'))
  assert.ok(sent[0].msg.includes('chip_diversity.security_lending_sell'))
  assert.ok(sent[0].msg.includes('1/2235'))
  assert.ok(sent[0].msg.includes('nan'))

  // 3. Blocked alert (> 5%): formats fail-closed blocking message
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

  // 4. Verify adminControlRoutes.ts wires finlab-v4-backfill terminal callbacks to notifyFinLabStockIdValidationIfNeeded
  const adminSrc = readFileSync(new URL('../routes/adminControlRoutes.ts', import.meta.url), 'utf8')
  assert.ok(
    adminSrc.includes('notifyFinLabStockIdValidationIfNeeded')
    && adminSrc.includes('stock_id_validation_alerts'),
    'adminControlRoutes.ts must route Modal finlab-v4-backfill stock_id_validation_alerts to Worker operator alert',
  )

  console.log('✅ finLabStockIdValidationAlert.test.ts PASS')
}

runTests().catch((err) => {
  console.error(err)
  process.exit(1)
})
