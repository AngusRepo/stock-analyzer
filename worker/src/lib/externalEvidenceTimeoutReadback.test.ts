import assert from 'node:assert/strict'
import test from 'node:test'
import type { Bindings } from '../types'
import {
  readExternalEvidenceMaterializationReceipt,
  runExternalEvidenceMaterialize,
  runExternalEvidenceMaterializeDetailed,
} from './controllerResearchWorkflows'

function readbackDb(row: Record<string, unknown> | null): D1Database {
  return {
    prepare: (sql: string) => {
      assert.match(sql, /source_quality_metrics/)
      assert.match(sql, /stock_theme_features/)
      return {
        bind: (...params: unknown[]) => {
          assert.deepEqual(params, ['2026-08-21', '2026-08-21', '2026-08-21'])
          return { first: async () => row }
        },
      }
    },
  } as unknown as D1Database
}

function envFor(row: Record<string, unknown> | null): Bindings {
  return {
    DB: readbackDb(null),
    MARKET_DB: readbackDb(row),
    MULTI_D1_ACTIVE_DOMAINS: 'market',
    MULTI_D1_STRICT: 'true',
  } as unknown as Bindings
}

test('524 fallback accepts only a complete same-run Market D1 receipt', async () => {
  const receipt = await readExternalEvidenceMaterializationReceipt(envFor({
    generated_at: '2026-08-22T08:31:20.317830+00:00',
    source_quality_rows: 3,
    theme_rows: 214,
    feature_rows: 498,
  }), '2026-08-21')

  assert.equal(receipt?.status, 'ready')
  assert.equal(receipt?.schema_version, 'external-evidence-d1-readback-receipt-v1')
  assert.equal(receipt?.recovery_reason, 'controller_http_524_after_origin_commit')

  const stale = await readExternalEvidenceMaterializationReceipt(envFor({
    generated_at: '2026-08-22T08:31:20.317830+00:00',
    source_quality_rows: 3,
    theme_rows: 214,
    feature_rows: 498,
  }), '2026-08-21', '2026-08-22T08:32:00.000Z')
  assert.equal(stale, null)

  const incomplete = await readExternalEvidenceMaterializationReceipt(envFor({
    generated_at: '2026-08-22T08:31:20.317830+00:00',
    source_quality_rows: 3,
    theme_rows: 214,
    feature_rows: 0,
  }), '2026-08-21')
  assert.equal(incomplete, null)
})

test('a controller run that read no recommendations is awaiting, never a ready receipt', async () => {
  const previous = globalThis.fetch
  const bodies: Array<Record<string, unknown>> = []
  // The live controller (before awaiting_recommendations) still reports ready with 0 symbols; the new one says so.
  const responses = [
    { materialization_receipt: { status: 'ready', expected_feature_rows: 0 }, summary: { recommendation_symbols: 0 } },
    { materialization_receipt: { status: 'awaiting_recommendations', recommendation_symbols: 0 }, summary: {} },
    { materialization_receipt: { status: 'ready' }, summary: { recommendation_symbols: 80 }, stock_theme_features_upserted: 636 },
  ]
  globalThis.fetch = (async () => {
    const body = { status: 'ok', target_date: '2026-11-26', gdelt_status: 'fetch_failed', d1_stats: {}, ...responses[bodies.length] }
    bodies.push(body)
    return new Response(JSON.stringify(body), { status: 200, headers: { 'content-type': 'application/json' } })
  }) as typeof fetch
  try {
    const env = { ML_CONTROLLER_URL: 'https://isolated-controller.invalid', ML_CONTROLLER_SECRET: 'local-test-only' } as Bindings
    const legacy = await runExternalEvidenceMaterializeDetailed(env, '2026-11-26')
    assert.equal(legacy.awaitingRecommendations, true)
    assert.equal(legacy.receipt.status, 'awaiting_recommendations')
    assert.match(legacy.summary, /^external evidence receipt=awaiting_recommendations target=2026-11-26/)
    await assert.rejects(runExternalEvidenceMaterialize(env, '2026-11-26'), /receipt=awaiting_recommendations/)
    const ready = await runExternalEvidenceMaterializeDetailed(env, '2026-11-26')
    assert.equal(ready.awaitingRecommendations, undefined)
    assert.match(ready.summary, /receipt=ready .* stock_theme_features=636/)
  } finally {
    globalThis.fetch = previous
  }
})
