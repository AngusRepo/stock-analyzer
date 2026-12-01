import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { readIndicatorShardsDone, recordIndicatorShardDone } from './indicatorShardLedger'
import { processUpdateBatch } from './updateOrchestrator'

const date = '2026-11-27'
const runId = `${date}-ledger`

// Real SQLite under the production scheduler_locks DDL; only the D1 call surface is adapted.
function fixture() {
  const sql = new DatabaseSync(':memory:')
  const ddl = readFileSync('domain-migrations/ops/0001_ops_baseline.sql', 'utf8')
  sql.exec(ddl.slice(ddl.indexOf('CREATE TABLE IF NOT EXISTS scheduler_locks'),
    ddl.indexOf(';', ddl.indexOf('CREATE INDEX IF NOT EXISTS idx_scheduler_locks_owner_date')) + 1))
  sql.exec('CREATE TABLE stocks(id INTEGER PRIMARY KEY,symbol TEXT,market TEXT,name TEXT,in_current_watchlist INTEGER)')
  const statement = (query: string, args: any[] = []): any => ({
    bind: (...values: any[]) => statement(query, values),
    first: async () => sql.prepare(query).get(...args) ?? null,
    all: async () => ({ results: sql.prepare(query).all(...args) }),
    run: async () => ({ meta: { changes: Number(sql.prepare(query).run(...args).changes) } }),
  })
  const values = new Map<string, string>()
  const reads: string[] = []
  const sent: any[] = []
  const kv = {
    get: async (key: string, type?: string) => {
      reads.push(key)
      const value = values.get(key)
      return value == null ? null : type === 'json' ? JSON.parse(value) : value
    },
    put: async (key: string, value: string) => { values.set(key, value) },
    delete: async (key: string) => { values.delete(key) },
    list: async () => { throw new Error('KV.list is not the shard count') },
  }
  const env = { DB: { prepare: statement }, KV: kv,
    UPDATE_QUEUE: { send: async (message: any) => { sent.push(message) } } } as any
  return { sql, env, values, reads, sent }
}

test('the shard that completes the set owns the finalizer, on every redelivery', async () => {
  const { env } = fixture()
  for (const shard of [0, 1, 2]) {
    assert.deepEqual(await recordIndicatorShardDone(env, date, runId, shard, 4), { doneCount: shard + 1, finalizeOwner: false })
  }
  assert.deepEqual(await recordIndicatorShardDone(env, date, runId, 3, 4), { doneCount: 4, finalizeOwner: true })
  assert.deepEqual(await recordIndicatorShardDone(env, date, runId, 3, 4), { doneCount: 4, finalizeOwner: true },
    'a redelivered owner message keeps its finalizer')
  assert.deepEqual(await recordIndicatorShardDone(env, date, runId, 0, 4), { doneCount: 4, finalizeOwner: false })
  assert.deepEqual(await readIndicatorShardsDone(env, date, runId, 4), [0, 1, 2, 3])
  assert.deepEqual(await readIndicatorShardsDone(env, date, 'another-run', 4), [], 'runs never share a count')
})

test('two shards that both see the full set elect one finalizer', async () => {
  const { env, sql } = fixture()
  for (const shard of [0, 1, 2, 3]) {
    sql.prepare(`INSERT INTO scheduler_locks(lock_key,owner,run_date,run_id,created_at,expires_at)
      VALUES(?,'indicator_shard_done',?,?,'now','later')`).run(`indicator-shard-done:${date}:${runId}:${shard}`, date, runId)
  }
  const outcomes = await Promise.all([1, 2].map(shard => recordIndicatorShardDone(env, date, runId, shard, 4)))
  assert.deepEqual(outcomes.map(o => o.doneCount), [4, 4])
  assert.equal(outcomes.filter(o => o.finalizeOwner).length, 1)
  const owner = () => (sql.prepare('SELECT owner FROM scheduler_locks WHERE lock_key=?')
    .get(`indicator-finalize-owner:${date}:${runId}`) as any).owner
  const first = owner()
  // The claim is first-writer-wins: every later claimer (redelivered or not) reads the first owner back.
  for (const shard of [0, 1, 2, 3]) {
    assert.equal((await recordIndicatorShardDone(env, date, runId, shard, 4)).finalizeOwner, `shard:${shard}` === first, `shard ${shard}`)
    assert.equal(owner(), first, `shard ${shard} never takes over the claim`)
  }
})

test('the ledger count is an indexed primary-key lookup, not a scan', () => {
  const { sql } = fixture()
  const plan = sql.prepare(`EXPLAIN QUERY PLAN SELECT lock_key FROM scheduler_locks WHERE lock_key IN (?,?,?,?)`)
    .all('a', 'b', 'c', 'd').map((row: any) => String(row.detail)).join(' | ')
  assert.match(plan, /SEARCH scheduler_locks USING (COVERING )?INDEX sqlite_autoindex_scheduler_locks_1/)
  assert.doesNotMatch(plan, /\bSCAN\b/)
})

test('finished shards neither poll with finalize_update nor finalize; the last one does', async () => {
  const { env, values, reads, sent } = fixture()
  const finalized = `cron:indicator-queue:${date}:${runId}:finalized`
  // The finalizer's first step: an already-closed run returns at once, so its read marks the call.
  values.set(finalized, '1')
  const shard = (shardIndex: number) => processUpdateBatch({ type: 'update_batch', cursor: 0, triggerTime: date,
    runId, shardIndex, shardCount: 4 }, env, {} as any)
  for (const index of [2, 0, 1]) {
    await shard(index)
    assert.equal(reads.includes(finalized), false, `shard ${index} is not the last`)
    assert.equal(values.get(`cron:indicator-queue:${date}:${runId}:done:${index}`), '1')
  }
  assert.match(JSON.parse(values.get(`scheduler:run:indicator-queue:${date}`)!).summary, /shards 3\/4 complete/)
  await shard(3)
  assert.equal(reads.filter(key => key === finalized).length, 1, 'the completing shard runs the finalizer once')
  assert.deepEqual(sent, [], 'no second finalize_update chain')
})
