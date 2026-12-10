import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync, type SQLInputValue } from 'node:sqlite'
import { test } from 'node:test'
import {
  GDELT_GLOBAL_EVENT_CONTEXT_SQL,
  GDELT_GLOBAL_EVENT_QUALITY_STATUS_SQL,
  loadGdeltGlobalEventContext,
} from '../routes/other'

function createMarketDb() {
  const db = new DatabaseSync(':memory:')
  const schema = readFileSync('domain-schemas/market.sql', 'utf8')
  for (const table of ['external_evidence_items', 'source_quality_metrics']) {
    const ddl = schema.match(new RegExp(`CREATE TABLE IF NOT EXISTS ${table} \\([\\s\\S]*?\\n\\);`))
    assert.ok(ddl, `missing DDL for ${table}`)
    db.exec(ddl[0])
    const indexes = [
      ...schema.matchAll(
        new RegExp(`CREATE(?: UNIQUE)? INDEX IF NOT EXISTS \\S+\\s+ON ${table}\\([\\s\\S]*?;`, 'g'),
      ),
    ]
    for (const index of indexes) db.exec(index[0])
  }

  const adapter = {
    prepare(sql: string) {
      let args: SQLInputValue[] = []
      const stmt = {
        bind(...values: SQLInputValue[]) {
          args = values
          return stmt
        },
        async first() {
          return db.prepare(sql).get(...args) ?? null
        },
        async all() {
          return { results: db.prepare(sql).all(...args) }
        },
        async run() {
          return { meta: { changes: Number(db.prepare(sql).run(...args).changes) } }
        },
      }
      return stmt
    },
  } as unknown as D1Database

  return { db, adapter }
}

const FIXED_NOW_MS = Date.parse('2026-12-10T06:00:00Z')

test('EXPLAIN QUERY PLAN on GDELT global event context & quality status SQL uses indexes with zero SCAN and zero TEMP B-TREE', () => {
  const { db } = createMarketDb()
  try {
    const eventsPlan = db
      .prepare(`EXPLAIN QUERY PLAN ${GDELT_GLOBAL_EVENT_CONTEXT_SQL}`)
      .all('2026-11-26') as Array<{ detail: string }>
    assert.ok(eventsPlan.length > 0)
    const eventsDetails = eventsPlan.map((row) => String(row.detail))
    assert.ok(
      eventsDetails.every((detail) => !/^SCAN\b/i.test(detail) && !/USE TEMP B-TREE/i.test(detail)),
      `expected indexed seek without SCAN/TEMP B-TREE, got: ${eventsDetails.join(' | ')}`,
    )
    assert.ok(
      eventsDetails.some((detail) => /idx_external_evidence_source_date/i.test(detail) && /published_at>\?/i.test(detail)),
      `expected idx_external_evidence_source_date range seek on published_at, got: ${eventsDetails.join(' | ')}`,
    )

    const qualityPlan = db
      .prepare(`EXPLAIN QUERY PLAN ${GDELT_GLOBAL_EVENT_QUALITY_STATUS_SQL}`)
      .all() as Array<{ detail: string }>
    assert.ok(qualityPlan.length > 0)
    const qualityDetails = qualityPlan.map((row) => String(row.detail))
    assert.ok(
      qualityDetails.every((detail) => !/^SCAN\b/i.test(detail) && !/USE TEMP B-TREE/i.test(detail)),
      `expected indexed seek for quality status, got: ${qualityDetails.join(' | ')}`,
    )
    assert.ok(
      qualityDetails.some((detail) => /idx_source_quality_metrics_source/i.test(detail)),
      `expected idx_source_quality_metrics_source seek, got: ${qualityDetails.join(' | ')}`,
    )
  } finally {
    db.close()
  }
})

test('loadGdeltGlobalEventContext returns real accepted events within 14d and ignores status placeholders, accepted=0 rows, and >14d rows', async () => {
  const { db, adapter } = createMarketDb()
  try {
    const insert = db.prepare(`
      INSERT INTO external_evidence_items (
        source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
        allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
        spam_filter_status, accepted
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `)
    // Historical accepted=1 status placeholder must be excluded
    insert.run(
      'gdelt_events', 'global_event_graph_status', 'GDELT formal shadow status: fetch_failed',
      '2026-12-09', 'https://api.gdeltproject.org/api/v2/doc/doc', '[]', '["global_event_pressure"]',
      'shadow_global_event_context', 'risk_context_only', 0.05, 0.05, 'clean', 1,
    )
    // New accepted=0 status row must be excluded
    insert.run(
      'gdelt_events', 'global_event_graph_status', 'GDELT formal shadow status: fetch_failed',
      '2026-12-10', 'http://data.gdeltproject.org/gdeltv2/#status=fetch_failed', '[]', '["global_event_pressure"]',
      'shadow_global_event_context', 'risk_context_only', 0.0, 0.0, 'fetch_failed', 0,
    )
    // Stale (>14d) accepted event must be excluded
    insert.run(
      'gdelt_events', 'gdelt_gkg_article', 'Old event outside 14d window',
      '2026-11-20T05:00:00Z', 'https://example.test/old', '[]', '["global_event_pressure"]',
      'formal_shadow', 'risk_context_only', 0.72, 0.52, 'clean', 1,
    )
    // Fresh real accepted event
    insert.run(
      'gdelt_events', 'gdelt_gkg_article', 'TSMC AI chip demand drives Taiwan semiconductor outlook',
      '2026-12-09T05:30:00Z', 'https://reuters.com/tsmc-ai', '["2330"]', '["global_event_pressure","semiconductor_supply_chain"]',
      'formal_shadow', 'risk_context_only', 0.72, 0.62, 'clean', 1,
    )

    const ctx = await loadGdeltGlobalEventContext(adapter, FIXED_NOW_MS)
    assert.equal(ctx.status, 'ok')
    assert.equal(ctx.eventCount, 1)
    assert.equal(ctx.date, '2026-12-09')
    assert.equal(ctx.events.length, 1)
    assert.equal(ctx.events[0].title, 'TSMC AI chip demand drives Taiwan semiconductor outlook')
    assert.equal(ctx.missingReason, null)
  } finally {
    db.close()
  }
})

test('loadGdeltGlobalEventContext distinguishes fetch_failed (讀取失敗) from missing (尚未匯入) via source_quality_metrics', async () => {
  const { db, adapter } = createMarketDb()
  try {
    // 1. No events and no quality row -> missing (尚未匯入)
    const missingCtx = await loadGdeltGlobalEventContext(adapter, FIXED_NOW_MS)
    assert.equal(missingCtx.status, 'missing')
    assert.equal(missingCtx.label, '尚未匯入')
    assert.equal(missingCtx.events.length, 0)

    // 2. Latest quality row records fetch_failed with reason -> fetch_failed (讀取失敗)
    db.prepare(`
      INSERT INTO source_quality_metrics (
        source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate,
        schema_drift_status, entity_link_confidence, latest_materialization, metrics_json
      ) VALUES ('gdelt_events', 'global_event_pressure', '2026-12-09', 'fetch_failed', 1, 0, 'ok', NULL, '2026-12-09T15:15:00Z', ?)
    `).run(JSON.stringify({ rows: 0, root_cause: 'formal_shadow_fetch_failed', reason: 'only 0/96 GKG files succeeded; HTTPError: HTTP 503' }))

    const failedCtx = await loadGdeltGlobalEventContext(adapter, FIXED_NOW_MS)
    assert.equal(failedCtx.status, 'fetch_failed')
    assert.equal(failedCtx.label, '讀取失敗')
    assert.equal(failedCtx.date, '2026-12-09')
    assert.equal(failedCtx.missingReason, 'only 0/96 GKG files succeeded; HTTPError: HTTP 503')
    assert.match(failedCtx.status, /fail|error/i)

    // 3. Newer quality row with no_rows (not failed) -> back to missing (尚未匯入)
    db.prepare(`
      INSERT INTO source_quality_metrics (
        source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate,
        schema_drift_status, entity_link_confidence, latest_materialization, metrics_json
      ) VALUES ('gdelt_events', 'global_event_pressure', '2026-12-10', 'missing', 1, 0, 'ok', NULL, '2026-12-10T15:15:00Z', ?)
    `).run(JSON.stringify({ rows: 0, root_cause: 'formal_shadow_no_rows' }))

    const noRowsCtx = await loadGdeltGlobalEventContext(adapter, FIXED_NOW_MS)
    assert.equal(noRowsCtx.status, 'missing')
    assert.equal(noRowsCtx.label, '尚未匯入')
  } finally {
    db.close()
  }
})

test('loadGdeltGlobalEventContext reports fetch_failed when latest quality row fails even if prior 14d events exist', async () => {
  const { db, adapter } = createMarketDb()
  try {
    db.prepare(`
      INSERT INTO external_evidence_items (
        source_id, source_kind, title, published_at, source_url, symbols_json, themes_json,
        allowed_use, decision_effect, source_quality_score, entity_linking_confidence,
        spam_filter_status, accepted
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      'gdelt_events', 'gdelt_gkg_article', 'Yesterday TSMC supply chain outlook',
      '2026-12-09T05:30:00Z', 'https://reuters.com/tsmc-prev', '["2330"]', '["global_event_pressure"]',
      'formal_shadow', 'risk_context_only', 0.72, 0.62, 'clean', 1,
    )

    // Older failure (2026-12-08 < 2026-12-09 event) must NOT override newer successful events
    db.prepare(`
      INSERT INTO source_quality_metrics (
        source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate,
        schema_drift_status, entity_link_confidence, latest_materialization, metrics_json
      ) VALUES ('gdelt_events', 'global_event_pressure', '2026-12-08', 'fetch_failed', 1, 0, 'ok', NULL, '2026-12-08T15:15:00Z', ?)
    `).run(JSON.stringify({ rows: 0, root_cause: 'formal_shadow_fetch_failed', reason: 'old failure' }))

    const okCtx = await loadGdeltGlobalEventContext(adapter, FIXED_NOW_MS)
    assert.equal(okCtx.status, 'ok')
    assert.equal(okCtx.stale, false)
    assert.equal(okCtx.eventCount, 1)
    assert.equal(okCtx.missingReason, null)

    // Newer failure (2026-12-10 >= 2026-12-09 event) MUST surface fetch_failed instead of masking as ok
    db.prepare(`
      INSERT INTO source_quality_metrics (
        source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate,
        schema_drift_status, entity_link_confidence, latest_materialization, metrics_json
      ) VALUES ('gdelt_events', 'global_event_pressure', '2026-12-10', 'fetch_failed', 1, 0, 'ok', NULL, '2026-12-10T15:15:00Z', ?)
    `).run(JSON.stringify({ rows: 0, root_cause: 'formal_shadow_fetch_failed', reason: 'only 0/96 GKG files succeeded; TimeoutError' }))

    const failedWithStaleCtx = await loadGdeltGlobalEventContext(adapter, FIXED_NOW_MS)
    assert.equal(failedWithStaleCtx.status, 'fetch_failed')
    assert.equal(failedWithStaleCtx.label, '讀取失敗')
    assert.equal(failedWithStaleCtx.date, '2026-12-10')
    assert.equal(failedWithStaleCtx.stale, true)
    assert.equal(failedWithStaleCtx.staleEventsDate, '2026-12-09')
    assert.equal(failedWithStaleCtx.events.length, 1)
    assert.equal(failedWithStaleCtx.missingReason, 'only 0/96 GKG files succeeded; TimeoutError')
  } finally {
    db.close()
  }
})
