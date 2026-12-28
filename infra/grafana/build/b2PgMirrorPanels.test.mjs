// node --test infra/grafana/build/b2PgMirrorPanels.test.mjs
// Verifies #800-B2 (Card #808) sv-resources dual-write mirror panels & mock.mjs scenarios against SPEC §2.1, §6 & Wei AQ 5, 6.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { mockResponses, pgMirrorMockScenarios } from './mock.mjs'
import { rawErrorHits } from './rawErrors.mjs'

const here = dirname(fileURLToPath(import.meta.url))
const resources = JSON.parse(readFileSync(join(here, '../dashboards/sv-resources.json'), 'utf8'))
const byTitle = (title) => {
  const panel = resources.panels.find((p) => p.title === title)
  assert.ok(panel, `sv-resources panel not found: ${title}`)
  return panel
}

test('#808 B2: sv-resources dual-write panels sit below y=44, query /v1/pg-mirror/learning, and cover routing/outbox/parity', () => {
  const strip = byTitle('Cloud SQL 雙寫狀態')
  const outboxTbl = byTitle('雙寫 Outbox 細項')
  const parityTbl = byTitle('雙寫比對摘要')

  assert.equal(strip.type, 'stat')
  assert.deepEqual(strip.gridPos, { x: 0, y: 44, w: 24, h: 3 })
  assert.equal(outboxTbl.type, 'table')
  assert.equal(outboxTbl.gridPos.x, 0)
  assert.equal(outboxTbl.gridPos.y, 47)
  assert.equal(outboxTbl.gridPos.w, 12)
  assert.equal(parityTbl.type, 'table')
  assert.equal(parityTbl.gridPos.x, 12)
  assert.equal(parityTbl.gridPos.y, 47)
  assert.equal(parityTbl.gridPos.w, 12)
  assert.equal(outboxTbl.gridPos.h, parityTbl.gridPos.h)

  for (const panel of [strip, outboxTbl, parityTbl]) {
    assert.deepEqual(panel.datasource, { type: 'yesoreyeram-infinity-datasource', uid: 'sv-monitoring' })
    assert.equal(panel.targets.length, 1)
    assert.equal(panel.targets[0].url, '/v1/pg-mirror/learning')
    // Zero snake_case code names in title or description
    assert.equal(/\b[a-z][a-z0-9]*_[a-z0-9_]+\b/.test(panel.title), false, `snake_case in title: ${panel.title}`)
    assert.equal(/\b[a-z][a-z0-9]*_[a-z0-9_]+\b/.test(panel.description ?? ''), false, `snake_case in description: ${panel.title}`)
  }

  // Strip covers routing, pending, poison/quarantined, oldest pending lag, daily parity, weekly checksum
  const stripCols = strip.targets[0].columns.map((c) => c.text)
  assert.deepEqual(stripCols, ['雙寫路由', 'Outbox 待補', 'Outbox 異常', '最舊待補延遲', '每日比對', '每週校驗'])
  const stripRoot = strip.targets[0].root_selector
  assert.match(stripRoot, /routing\.status/)
  assert.match(stripRoot, /dual_write_read_d1/)
  assert.match(stripRoot, /d1_only/)
  assert.match(stripRoot, /outbox\.pending/)
  assert.match(stripRoot, /outbox\.poison/)
  assert.match(stripRoot, /outbox\.quarantined_unknown_table/)
  assert.match(stripRoot, /oldest_pending_age_min/)
  assert.match(stripRoot, /parity\.daily/)
  assert.match(stripRoot, /parity\.weekly/)
  assert.match(stripRoot, /未知/)

  // Outbox detail table breaks down payload / table_dirty / key_dirty
  const outboxRoot = outboxTbl.targets[0].root_selector
  assert.match(outboxRoot, /pending_by_kind\.payload/)
  assert.match(outboxRoot, /pending_by_kind\.table_dirty/)
  assert.match(outboxRoot, /pending_by_kind\.key_dirty/)

  // Parity detail table shows daily & weekly with unknown fallback
  const parityRoot = parityTbl.targets[0].root_selector
  assert.match(parityRoot, /每日比對/)
  assert.match(parityRoot, /每週校驗/)
  assert.match(parityRoot, /未知/)

  // Zero raw errors across entire sv-resources dashboard and zero empty grid holes across 24 × 53
  assert.deepEqual(rawErrorHits(resources, 'sv-resources'), [])
  const totalArea = resources.panels.reduce((sum, p) => sum + p.gridPos.w * p.gridPos.h, 0)
  const maxY = Math.max(...resources.panels.map((p) => p.gridPos.y + p.gridPos.h))
  assert.equal(maxY, 53)
  assert.equal(totalArea, 24 * maxY, 'sv-resources must have zero empty grid holes')
})

test('#808 B2: mock.mjs covers healthy, backlog_alert, not_enabled, and unknown pg-mirror scenarios', () => {
  const now = '2026-12-30T12:00:00.000Z'
  const m = mockResponses(now)
  assert.ok(m['/v1/pg-mirror/learning'], 'mockResponses must include /v1/pg-mirror/learning')

  const scenarios = pgMirrorMockScenarios(now)
  assert.equal(scenarios.healthy.enabled, true)
  assert.equal(scenarios.healthy.status, 'ok')
  assert.equal(scenarios.healthy.routing.mode, 'dual_write_read_d1')
  assert.equal(scenarios.healthy.parity.daily.state, 'ok')
  assert.equal(scenarios.healthy.parity.weekly.state, 'ok')

  assert.equal(scenarios.backlog_alert.status, 'alert')
  assert.ok(scenarios.backlog_alert.outbox.pending > 0)
  assert.ok(scenarios.backlog_alert.outbox.poison > 0)
  assert.ok(scenarios.backlog_alert.outbox.pending_by_kind.table_dirty > 0)
  assert.ok(scenarios.backlog_alert.outbox.oldest_pending_age_min > 0)
  assert.equal(scenarios.backlog_alert.parity.daily.state, 'diff')

  assert.equal(scenarios.not_enabled.enabled, false)
  assert.equal(scenarios.not_enabled.status, 'not_enabled')
  assert.equal(scenarios.not_enabled.outbox.table_present, false)
  assert.equal(scenarios.not_enabled.routing.status, 'not_enabled')
  assert.equal(scenarios.not_enabled.parity.daily.state, 'unknown')
  assert.equal(scenarios.not_enabled.parity.weekly.state, 'unknown')

  assert.equal(scenarios.unknown.routing.mode, 'unknown')
  assert.equal(scenarios.unknown.parity.daily.state, 'unknown')
  assert.equal(scenarios.unknown.parity.daily.reason, 'stale')
  assert.equal(scenarios.unknown.parity.weekly.state, 'unknown')
  assert.equal(scenarios.unknown.parity.weekly.reason, 'invalid_schema_version')
})
