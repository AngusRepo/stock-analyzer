import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import fs from 'node:fs'
import { alertPointerChanges, alertPointerChangesGuarded } from './pointerChangeAlert'

test('pointer changes in the last week are logged once each; older ones are not', async () => {
  const f = l4NativeFixture(); f.ports.nowMs = Date.parse('2026-10-30T06:20:00Z')   // D1 'now' follows the fixture clock
  try {
    const learning = f.sqls.learning
    learning.exec(`CREATE TABLE IF NOT EXISTS model_champion_pointers (model_name TEXT PRIMARY KEY, champion_version TEXT NOT NULL,
      champion_artifact_id TEXT, rollback_version TEXT, rollback_artifact_id TEXT, promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      promotion_reason TEXT, promotion_evidence_json TEXT NOT NULL DEFAULT '{}', updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
      CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (singleton_id INTEGER PRIMARY KEY, artifact_id TEXT NOT NULL,
      cohort_id TEXT NOT NULL, payload_checksum TEXT NOT NULL, base_artifact_set_checksum TEXT NOT NULL,
      promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, promotion_reason TEXT NOT NULL, promotion_evidence_json TEXT NOT NULL DEFAULT '{}')`)
    learning.exec(`DELETE FROM model_champion_pointers; DELETE FROM active8_ensemble_pointer_v1;
      INSERT INTO model_champion_pointers(model_name,champion_version,champion_artifact_id,promotion_reason,promoted_at,updated_at)
        VALUES('GNN','GNN-v2','GNN:c2','r33_cutover','2026-10-29 06:00:00','2026-10-29 06:00:00'),
              ('TabM','TabM-v1','TabM:c1','old','2026-10-01 00:00:00','2026-10-01 00:00:00'),
              ('PatchTST','PatchTST-v1','PatchTST:c1','repaired','2026-09-20 00:00:00','2026-10-20 00:00:00');
      INSERT INTO active8_ensemble_pointer_v1 VALUES(1,'r33-roster:c2:abc','c2','${'a'.repeat(64)}','${'b'.repeat(64)}',
        '2026-10-30 04:00:00','r33_cutover','{}')`)
    // ALERT-CH: the changes logged by one run reach the operator channel as one message (a cutover moves
    // several pointers at once); the first send gets a 429, so the next run retries it, then nothing more.
    ;(f.env as any).DISCORD_WEBHOOK_URL = 'https://discord.invalid/webhook'
    assert.ok((f.env as any).KV, 'the fixture has KV for the alert marker')
    const paged: string[] = []
    let status = 429
    const realFetch = globalThis.fetch
    globalThis.fetch = (async (url: unknown, init?: RequestInit) => {
      if (String(url) === 'https://discord.invalid/webhook') paged.push(JSON.parse(String(init?.body)).content)
      return new Response(null, { status })
    }) as typeof fetch
    const warn = console.warn
    console.warn = () => {}
    try {
      assert.deepEqual(await alertPointerChanges(f.env), { changes: 3, logged: 3 })
      status = 204
      assert.deepEqual(await alertPointerChanges(f.env), { changes: 3, logged: 0 })
      assert.deepEqual(await alertPointerChanges(f.env), { changes: 3, logged: 0 })
    } finally { globalThis.fetch = realFetch; console.warn = warn }
    assert.equal(paged.length, 2, 'one combined alert, retried once after the 429')
    assert.equal(paged[0], paged[1])
    const lines = paged[0].split('\n')
    assert.equal(lines[0], '[pointer-change] 3 pointer changes:')
    assert.match(lines[1], /^pointer changed: champion:GNN -> GNN:c2 \(GNN-v2\) at /)
    assert.match(lines[3], /^pointer changed: ensemble -> r33-roster:c2:abc/)
    const notSent = f.sqls.ops.prepare("SELECT message FROM system_logs WHERE cron_name='operator-alert'").all() as any[]
    assert.deepEqual(notSent.map(r => r.message), ['operator alert not sent (not_sent:delivery_failed) source=pointer-change'])
    const rows = f.sqls.ops.prepare("SELECT level,message FROM system_logs WHERE cron_name='pointer-change' ORDER BY id").all() as any[]
    assert.equal(rows.length, 3)
    assert.ok(rows.every(r => r.level === 'warn'))
    assert.match(rows[0].message, /^pointer changed: champion:GNN -> GNN:c2 \(GNN-v2\) at /)
    assert.match(rows[1].message, /^pointer changed: champion:PatchTST -> PatchTST:c1/)   // updated_at only
    assert.match(rows[2].message, /^pointer changed: ensemble -> r33-roster:c2:abc/)
  } finally { f.close() }
})


test('R3-4/R3-5: a long artifact id keeps KV keys bounded; a failing channel is retried once per daily run, five sends in all', async () => {
  const f = l4NativeFixture(); f.ports.nowMs = Date.parse('2026-10-30T06:20:00Z')
  try {
    f.sqls.learning.exec(`CREATE TABLE IF NOT EXISTS model_champion_pointers (model_name TEXT PRIMARY KEY, champion_version TEXT NOT NULL,
      champion_artifact_id TEXT, rollback_version TEXT, rollback_artifact_id TEXT, promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      promotion_reason TEXT, promotion_evidence_json TEXT NOT NULL DEFAULT '{}', updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
      CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (singleton_id INTEGER PRIMARY KEY, artifact_id TEXT NOT NULL,
      cohort_id TEXT NOT NULL, payload_checksum TEXT NOT NULL, base_artifact_set_checksum TEXT NOT NULL,
      promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, promotion_reason TEXT NOT NULL, promotion_evidence_json TEXT NOT NULL DEFAULT '{}');
      DELETE FROM model_champion_pointers; DELETE FROM active8_ensemble_pointer_v1;
      INSERT INTO model_champion_pointers(model_name,champion_version,champion_artifact_id,promotion_reason,promoted_at,updated_at)
        VALUES('GNN','GNN-v3','GNN:${'z'.repeat(1000)}','r33_cutover','2026-10-29 06:00:00','2026-10-29 06:00:00')`)
    const env: any = f.env
    env.DISCORD_WEBHOOK_URL = 'https://discord.invalid/webhook'
    const putKeys: string[] = []
    const put = env.KV.put
    env.KV.put = async (k: string, v: string, o?: unknown) => { putKeys.push(k); return put(k, v, o) }
    let sends = 0
    const realFetch = globalThis.fetch
    globalThis.fetch = (async () => { sends += 1; return new Response(null, { status: 500 }) }) as typeof fetch
    const warn = console.warn
    console.warn = () => {}
    try {
      // One post-close run per trading day; the 14-day marker outlives the five retries.
      for (let day = 0; day < 7; day++) await alertPointerChanges(env)
    } finally { globalThis.fetch = realFetch; console.warn = warn }
    assert.equal(sends, 5)
    const markers = [...new Set(putKeys.filter((k) => k.startsWith('operator-alert:')))]
    assert.equal(markers.length, 1)
    assert.match(markers[0], /^operator-alert:pointer-change:[0-9a-f]{32}$/)
    assert.ok(putKeys.every((k) => new TextEncoder().encode(k).length <= 512))
    assert.equal(JSON.parse(await env.KV.get(markers[0])).state, 'gave_up')
  } finally { f.close() }
})

test('the post-close guard never throws or waits past its timeout, and the task calls it before dispatch', async () => {
  const broken = { MULTI_D1_ACTIVE_DOMAINS: 'learning', MULTI_D1_STRICT: 'true' } as any   // no LEARNING_DB binding
  assert.equal(await alertPointerChangesGuarded(broken), null)
  const hanging = { DB: { prepare: () => ({ bind: () => ({ all: () => new Promise(() => {}) }) }) } } as any
  assert.equal(await alertPointerChangesGuarded(hanging, 5), null)
  const task = fs.readFileSync(new URL('./adminTriggerWorkerDomainTasks.ts', import.meta.url), 'utf8')
  const body = task.slice(task.indexOf("'postclose-research-dispatch': async"), task.indexOf("'daily-snapshot'"))
  assert.ok(body.indexOf('alertPointerChangesGuarded(c.env)') > 0)
  assert.ok(body.indexOf('alertPointerChangesGuarded(c.env)') < body.indexOf('return runPostcloseResearch('))
  assert.match(body, /\.catch\(/)
})
