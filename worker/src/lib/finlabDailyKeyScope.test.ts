import assert from 'node:assert/strict'
import { test } from 'node:test'
import { dailyKeyScopeJsonForLanes, runFinLabV4Backfill } from './controllerResearchWorkflows'
import type { Bindings } from '../types'

test('dailyKeyScopeJsonForLanes locks fundamental_factor_diversity daily valuation fields to pe, pb, dividend_yield', () => {
  const raw = dailyKeyScopeJsonForLanes(
    'daily_price,chip_diversity,institutional_amount_summary,broker_flow_diversity,regime_context,trading_restrictions,fundamental_factor_diversity',
  )
  assert.ok(raw, 'expected JSON key scope when fundamental_factor_diversity is present')
  const entries = JSON.parse(raw) as Array<{ lane: string; fields: string[] }>
  assert.deepEqual(
    entries.find((entry) => entry.lane === 'fundamental_factor_diversity'),
    { lane: 'fundamental_factor_diversity', fields: ['pe', 'pb', 'dividend_yield'] },
  )
  for (const entry of entries) {
    if (entry.lane !== 'fundamental_factor_diversity') {
      assert.deepEqual(entry.fields, [], `non-fundamental lane ${entry.lane} must stay unscoped`)
    }
  }
})

test('dailyKeyScopeJsonForLanes returns undefined when fundamental_factor_diversity is absent', () => {
  assert.equal(dailyKeyScopeJsonForLanes('daily_price,chip_diversity'), undefined)
  assert.equal(dailyKeyScopeJsonForLanes(undefined), undefined)
  assert.equal(dailyKeyScopeJsonForLanes(''), undefined)
})

test('runFinLabV4Backfill dailySourceRefresh dispatches key_scope_json with pe, pb, dividend_yield by default', async (t) => {
  const payloads: Array<Record<string, unknown>> = []
  t.mock.method(globalThis, 'fetch', async (_url: unknown, init?: RequestInit) => {
    payloads.push(JSON.parse(String(init?.body)))
    return Response.json({ status: 'spawned', run_id: 'finlab-v4-daily-20261208-1', function_call_id: 'fc-1' })
  })
  const env = {
    ML_CONTROLLER_URL: 'https://controller.invalid',
    FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED: 'true',
  } as unknown as Bindings

  const summary = await runFinLabV4Backfill(env, '2026-12-08', false, {
    dailySourceRefresh: true,
    runId: 'finlab-v4-daily-20261208-1',
  })
  assert.match(summary, /^triggered finlab-v4-backfill/)
  assert.equal(payloads.length, 1)
  const sent = payloads[0]
  assert.equal(sent.daily_source_refresh, true)
  const entries = JSON.parse(String(sent.key_scope_json)) as Array<{ lane: string; fields: string[] }>
  assert.deepEqual(
    entries.find((entry) => entry.lane === 'fundamental_factor_diversity'),
    { lane: 'fundamental_factor_diversity', fields: ['pe', 'pb', 'dividend_yield'] },
  )

  // Explicit keyScopeJson override still takes precedence over default dailyKeyScopeJsonForLanes.
  const customScope = JSON.stringify([{ lane: 'fundamental_factor_diversity', fields: ['eps', 'roe'] }])
  await runFinLabV4Backfill(env, '2026-12-08', false, {
    dailySourceRefresh: true,
    runId: 'finlab-v4-daily-20261208-2',
    keyScopeJson: customScope,
  })
  assert.equal(payloads[1].key_scope_json, customScope)
})
