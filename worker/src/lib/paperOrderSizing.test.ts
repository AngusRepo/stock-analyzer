import assert from 'node:assert/strict'
import fs from 'node:fs'
import test from 'node:test'
import {
  dataDomainForTable,
  POST_CUTOVER_NATIVE_TABLES,
  tableOwnershipMetadata,
  tablesForDataDomainRouteReady,
  tablesForDataDomainShadowBackfill,
} from './dataDomainRegistry'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { PAPER_ORDER_SIZING_INSERT as WRITE } from './paperEntryTasks'

test('paper_order_sizing_v1 keeps the first value per order, stays append-only, and rejects invalid values', () => {
  const f = l4NativeFixture()
  try {
    const db = f.sqls.paper
    const value = (id: number) =>
      db.prepare('SELECT portfolio_value v FROM paper_order_sizing_v1 WHERE order_id=?').get(id)?.v

    // First insert records the sizing denominator; repeat via ON CONFLICT(order_id) DO NOTHING is a no-op.
    db.prepare(WRITE).run(7, 1_000_000)
    db.prepare(WRITE).run(7, 5)
    assert.equal(value(7), 1_000_000)

    // Plain duplicate INSERT without ON CONFLICT fails on PRIMARY KEY instead of overwriting.
    assert.throws(
      () => db.prepare('INSERT INTO paper_order_sizing_v1 (order_id, portfolio_value) VALUES (?, ?)').run(7, 9),
      /UNIQUE|PRIMARY KEY/i,
    )
    assert.equal(value(7), 1_000_000)

    // Append-only triggers block UPDATE and DELETE.
    assert.throws(
      () => db.prepare('UPDATE paper_order_sizing_v1 SET portfolio_value=1 WHERE order_id=7').run(),
      /paper_order_sizing_v1_append_only/,
    )
    assert.throws(
      () => db.prepare('DELETE FROM paper_order_sizing_v1 WHERE order_id=7').run(),
      /paper_order_sizing_v1_append_only/,
    )

    // Invalid values throw into the writer's catch (warn + system_log), never vanish silently.
    for (const bad of [0, -5, null]) {
      assert.throws(() => db.prepare(WRITE).run(8, bad), /constraint/i)
    }
    assert.equal(value(8), undefined)
    assert.equal(db.prepare('SELECT COUNT(*) n FROM paper_order_sizing_v1').get()?.n, 1)

    // SPEC §5 / PG-ready guardrail A3: SQLite-only RAISE(IGNORE) BEFORE INSERT trigger is omitted.
    const triggers = (
      db.prepare("SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='paper_order_sizing_v1' ORDER BY name").all() as Array<{ name: string }>
    ).map((row) => row.name)
    assert.deepEqual(triggers, [
      'paper_order_sizing_v1_no_delete',
      'paper_order_sizing_v1_no_update',
    ])
  } finally {
    f.close()
  }
})

test('0017_paper_order_sizing.sql is PG-ready (no RAISE(IGNORE) trigger) and synced in paper.sql', () => {
  const migrationSql = fs.readFileSync(
    new URL('../../domain-migrations/paper/0017_paper_order_sizing.sql', import.meta.url),
    'utf8',
  )
  const migrationCode = migrationSql.replace(/--[^\n]*/g, '')
  assert.doesNotMatch(migrationCode, /RAISE\s*\(\s*IGNORE\s*\)/i)
  assert.doesNotMatch(migrationCode, /paper_order_sizing_v1_no_replace/i)
  assert.match(migrationCode, /CREATE TABLE IF NOT EXISTS paper_order_sizing_v1\b/i)
  assert.match(migrationCode, /paper_order_sizing_v1_no_update/i)
  assert.match(migrationCode, /paper_order_sizing_v1_no_delete/i)

  const snapshotSql = fs.readFileSync(
    new URL('../../domain-schemas/paper.sql', import.meta.url),
    'utf8',
  )
  assert.match(snapshotSql, /CREATE TABLE(?: IF NOT EXISTS)? paper_order_sizing_v1\b/i)
  assert.match(snapshotSql, /CREATE TRIGGER(?: IF NOT EXISTS)? paper_order_sizing_v1_no_update\b/i)
  assert.match(snapshotSql, /CREATE TRIGGER(?: IF NOT EXISTS)? paper_order_sizing_v1_no_delete\b/i)
  assert.doesNotMatch(snapshotSql, /paper_order_sizing_v1_no_replace/i)
})

test('PR-N dataDomainRegistry ownership: paper_order_sizing_v1 route-ready paper-native, 6 live ledger tables execution route_ready=false', () => {
  assert.equal(dataDomainForTable('paper_order_sizing_v1'), 'paper')
  assert.deepEqual(tableOwnershipMetadata('paper_order_sizing_v1'), {
    table: 'paper_order_sizing_v1',
    domain: 'paper',
    disposition: 'full_scalar',
    route_ready: true,
    shadow_ready: false,
  })
  assert.equal(POST_CUTOVER_NATIVE_TABLES.paper?.has('paper_order_sizing_v1'), true)
  assert.equal(tablesForDataDomainRouteReady('paper').includes('paper_order_sizing_v1'), true)
  assert.equal(tablesForDataDomainShadowBackfill('paper').includes('paper_order_sizing_v1'), false)

  const liveExecutionTables = [
    'live_submission_control_v1',
    'live_account_observations_v1',
    'live_daily_snapshots_v1',
    'live_cash_flows_v1',
    'live_intake_orders_v1',
    'live_intake_alert_state_v1',
  ] as const
  for (const table of liveExecutionTables) {
    assert.equal(dataDomainForTable(table), 'execution')
    assert.deepEqual(tableOwnershipMetadata(table), {
      table,
      domain: 'execution',
      disposition: 'full_scalar',
      route_ready: false,
      shadow_ready: false,
    })
    assert.equal(tablesForDataDomainRouteReady('execution').includes(table), false)
    assert.equal(tablesForDataDomainShadowBackfill('execution').includes(table), false)
  }
})
