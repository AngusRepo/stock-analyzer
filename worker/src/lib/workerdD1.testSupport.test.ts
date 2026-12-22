import assert from 'node:assert/strict'
import test from 'node:test'
import { Miniflare } from 'miniflare'
import { createWorkerdBindings } from './workerdD1.testSupport'

test('workerdD1 supports exec, prepare/bind, first, all, run, raw, binary params, and in-memory KV', async () => {
  const wb = createWorkerdBindings({ d1Databases: ['DB'], kvNamespaces: ['KV'] })
  try {
    const db = wb.getD1('DB')
    const kv = wb.getKV('KV')

    const execRes = await db.exec(
      'CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, active INTEGER NOT NULL, note TEXT, payload BLOB);',
    )
    assert.ok(execRes.count >= 1)

    const blob = new Uint8Array([0, 1, 2, 254, 255])
    const ab = new Uint8Array([9, 8, 7]).buffer
    const baseInsert = db.prepare('INSERT INTO items (id, name, active, note, payload) VALUES (?, ?, ?, ?, ?)')
    const r1 = await baseInsert.bind(1, 'alpha', true, null, blob).run()
    const r2 = await baseInsert.bind(2, 'beta', false, 'hello', ab).run()
    assert.equal(r1.success, true)
    assert.equal(r1.meta.changes, 1)
    assert.equal(r1.meta.last_row_id, 1)
    assert.equal(r1.meta.rows_written, 1)
    assert.equal(r2.meta.changes, 1)
    assert.equal(r2.meta.last_row_id, 2)

    const all = await db.prepare('SELECT id, name, active, note, payload FROM items ORDER BY id').all<{
      id: number
      name: string
      active: number
      note: string | null
      payload: number[]
    }>()
    assert.equal(all.success, true)
    assert.equal(all.results.length, 2)
    assert.deepEqual(all.results[0], { id: 1, name: 'alpha', active: 1, note: null, payload: [0, 1, 2, 254, 255] })
    assert.deepEqual(all.results[1], { id: 2, name: 'beta', active: 0, note: 'hello', payload: [9, 8, 7] })
    assert.ok(Number(all.meta.rows_read) >= 2)

    assert.deepEqual(
      await db.prepare('SELECT id, name FROM items WHERE id = ?').bind(2).first(),
      { id: 2, name: 'beta' },
    )
    assert.equal(await db.prepare('SELECT name FROM items WHERE id = ?').bind(2).first('name'), 'beta')
    assert.equal(await db.prepare('SELECT note FROM items WHERE id = ?').bind(1).first('note'), null)
    assert.equal(await db.prepare('SELECT name FROM items WHERE id = ?').bind(999).first(), null)
    await assert.rejects(
      () => db.prepare('SELECT name FROM items WHERE id = ?').bind(1).first('missing_col'),
      /D1_COLUMN_NOTFOUND|Column not found/,
    )

    assert.deepEqual(
      await db.prepare('SELECT id, name FROM items ORDER BY id').raw(),
      [[1, 'alpha'], [2, 'beta']],
    )
    assert.deepEqual(
      await (db.prepare('SELECT id, name FROM items ORDER BY id') as unknown as { raw(opts: { columnNames: true }): Promise<unknown[][]> }).raw({ columnNames: true }),
      [['id', 'name'], [1, 'alpha'], [2, 'beta']],
    )

    // KV uses local memory KV without touching Miniflare proxy
    await kv.put('k1', 'v1')
    assert.equal(await kv.get('k1'), 'v1')
  } finally {
    await wb.dispose()
  }
})

test('workerdD1 batch executes atomically and rolls back the entire batch on error', async () => {
  const wb = createWorkerdBindings({ d1Databases: { DB: 'batch-test' } })
  try {
    const db = wb.getD1('DB')
    await db.exec('CREATE TABLE ledger (id INTEGER PRIMARY KEY, label TEXT NOT NULL);')

    const okResults = await db.batch([
      db.prepare('INSERT INTO ledger (id, label) VALUES (?, ?)').bind(1, 'first'),
      db.prepare('INSERT INTO ledger (id, label) VALUES (?, ?)').bind(2, 'second'),
      db.prepare('SELECT COUNT(*) AS n FROM ledger'),
    ])
    assert.equal(okResults.length, 3)
    assert.deepEqual(okResults[2].results, [{ n: 2 }])

    // Second statement violates PRIMARY KEY -> first insert (id=3) must roll back
    await assert.rejects(
      () =>
        db.batch([
          db.prepare('INSERT INTO ledger (id, label) VALUES (?, ?)').bind(3, 'rolled-back'),
          db.prepare('INSERT INTO ledger (id, label) VALUES (?, ?)').bind(1, 'duplicate-pk'),
        ]),
      /D1_ERROR|UNIQUE constraint failed/,
    )

    const remaining = await db.prepare('SELECT id FROM ledger ORDER BY id').all<{ id: number }>()
    assert.deepEqual(remaining.results.map((r) => r.id), [1, 2])
  } finally {
    await wb.dispose()
  }
})

test('workerdD1 bind validates unsupported parameter types with D1_TYPE_ERROR in Node', async () => {
  const wb = createWorkerdBindings({ d1Databases: ['DB'] })
  try {
    const db = wb.getD1('DB')
    const stmt = db.prepare('SELECT ?')
    assert.throws(() => stmt.bind(undefined), /D1_TYPE_ERROR/)
    assert.throws(() => stmt.bind({ nested: true }), /D1_TYPE_ERROR/)
    assert.throws(() => stmt.bind(() => {}), /D1_TYPE_ERROR/)
    assert.throws(() => stmt.bind(Symbol('s')), /D1_TYPE_ERROR/)
    assert.throws(() => stmt.bind(Number.NaN), /D1_TYPE_ERROR/)
    assert.throws(() => stmt.bind(Number.POSITIVE_INFINITY), /D1_TYPE_ERROR/)
    assert.throws(() => wb.getD1('MISSING'), /not configured/)
    assert.throws(() => wb.getKV('MISSING'), /not configured/)
  } finally {
    await wb.dispose()
  }
})

test('workerdD1 meta.rows_read matches direct workerd D1 execution for full scans and index seeks', async () => {
  const DDL = 'CREATE TABLE metrics (id INTEGER PRIMARY KEY, bucket TEXT NOT NULL, val INTEGER NOT NULL); CREATE INDEX idx_metrics_bucket ON metrics(bucket);'
  const SEED = `WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < 80)
    INSERT INTO metrics (id, bucket, val) SELECT i, 'b-' || (i % 8), i * 10 FROM seq`
  const SCAN_SQL = 'SELECT id, val FROM metrics WHERE val = ?'
  const SEEK_SQL = 'SELECT id, val FROM metrics WHERE bucket = ?'

  // Reference: direct env.DB inside workerd (no SynchronousFetcher proxy)
  const refMf = new Miniflare({
    modules: true,
    d1Databases: ['DB'],
    script: `export default {
      async fetch(_req, env) {
        await env.DB.exec(${JSON.stringify(DDL)});
        await env.DB.prepare(${JSON.stringify(SEED)}).run();
        const scan = await env.DB.prepare(${JSON.stringify(SCAN_SQL)}).bind(400).all();
        const seek = await env.DB.prepare(${JSON.stringify(SEEK_SQL)}).bind('b-3').all();
        return new Response(JSON.stringify({ scan: scan.meta.rows_read, seek: seek.meta.rows_read }), {
          headers: { 'content-type': 'application/json' },
        });
      },
    };`,
  })
  const wb = createWorkerdBindings({ d1Databases: ['DB'] })
  try {
    const refRes = await refMf.dispatchFetch('http://localhost/probe')
    const ref = (await refRes.json()) as { scan: number; seek: number }

    const db = wb.getD1('DB')
    await db.exec(DDL)
    await db.prepare(SEED).run()
    const scan = await db.prepare(SCAN_SQL).bind(400).all()
    const seek = await db.prepare(SEEK_SQL).bind('b-3').all()

    // Proves real D1 billing rows_read (full scan reads 80 rows even though 1 row returned)
    const scanRows = Number(scan.meta.rows_read)
    const seekRows = Number(seek.meta.rows_read)
    assert.equal(scan.results.length, 1)
    assert.ok(scanRows >= 80, `expected full scan rows_read >= 80, got ${scanRows}`)
    assert.equal(scanRows, ref.scan)
    assert.equal(seekRows, ref.seek)
    assert.ok(seekRows < scanRows)
  } finally {
    await Promise.all([refMf.dispose(), wb.dispose()])
  }
})
