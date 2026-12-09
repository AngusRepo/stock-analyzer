import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { Miniflare } from 'miniflare'
import { FINLAB_DAILY_VALUATION_FIELDS, dailyKeyScopeJsonForLanes, runFinLabV4Backfill } from './controllerResearchWorkflows'
import { finLabRetryScopeForReadiness } from './updateOrchestrator'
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

test('contract: primary daily backfill and readiness-retry share FINLAB_DAILY_VALUATION_FIELDS with identical key scope', async (t) => {
  assert.deepEqual([...FINLAB_DAILY_VALUATION_FIELDS], ['pe', 'pb', 'dividend_yield'])

  const primaryRaw = dailyKeyScopeJsonForLanes('daily_price,fundamental_factor_diversity')
  assert.ok(primaryRaw)
  const primaryFields = (JSON.parse(primaryRaw) as Array<{ lane: string; fields: string[] }>)
    .find((entry) => entry.lane === 'fundamental_factor_diversity')?.fields

  const mf = new Miniflare({ modules: true, script: 'export default {fetch(){return new Response("ok")}}', d1Databases: ['OPS'] })
  t.after(() => mf.dispose())
  const ops = await mf.getD1Database('OPS')
  await ops.batch([
    ops.prepare(`CREATE TABLE source_key_report(target_date TEXT,lane TEXT,field TEXT,api_key TEXT,required INTEGER,status TEXT,
      rows INTEGER,target_rows INTEGER,latest_date TEXT,updated_at TEXT)`),
    ops.prepare('CREATE TABLE source_diff_report(run_id TEXT,source TEXT,dataset_lane TEXT,finlab_rows INTEGER)'),
  ])
  const env = {
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops,execution,paper,research',
    DB: ops, CORE_DB: ops, MARKET_DB: ops, LEARNING_DB: ops, EXECUTION_DB: ops, PAPER_DB: ops, RESEARCH_DB: ops, OPS_DB: ops,
    FINLAB_KEY_LEVEL_RETRY_ENABLED: 'false',
  } as unknown as Bindings

  for (const missingKey of ['canonical_fundamental_features:valuation_daily_pe', 'canonical_fundamental_features:valuation_daily_pb']) {
    const retryScope = await finLabRetryScopeForReadiness(env, '2026-12-08', {
      ok: false,
      checks: [],
      summary: 'missing',
      missingKeys: [missingKey],
    })
    assert.ok(retryScope.keyScopeJson)
    const retryFields = (JSON.parse(retryScope.keyScopeJson) as Array<{ lane: string; fields: string[] }>)
      .find((entry) => entry.lane === 'fundamental_factor_diversity')?.fields
    assert.deepEqual(retryFields, [...FINLAB_DAILY_VALUATION_FIELDS], missingKey)
    assert.deepEqual(retryFields, primaryFields, `primary and retry scopes must match for ${missingKey}`)
  }

  // Static single-owner guard: both files must reference FINLAB_DAILY_VALUATION_FIELDS, never a duplicate ['pe', 'pb'] literal.
  const workflowsSrc = readFileSync(new URL('./controllerResearchWorkflows.ts', import.meta.url), 'utf8')
  const orchestratorSrc = readFileSync(new URL('./updateOrchestrator.ts', import.meta.url), 'utf8')
  assert.match(workflowsSrc, /export const FINLAB_DAILY_VALUATION_FIELDS = \['pe', 'pb', 'dividend_yield'\] as const/)
  assert.match(workflowsSrc, /lane === 'fundamental_factor_diversity' \? \[\.\.\.FINLAB_DAILY_VALUATION_FIELDS\] : \[\]/)
  assert.match(orchestratorSrc, /addLane\('fundamental_factor_diversity', \['canonical_fundamental_features'\], \[\.\.\.FINLAB_DAILY_VALUATION_FIELDS\]\)/)
  assert.doesNotMatch(orchestratorSrc, /addLane\('fundamental_factor_diversity',\s*\['canonical_fundamental_features'\],\s*\['pe',\s*'pb'\]\)/)
})
