import assert from 'node:assert/strict'
import test from 'node:test'
import { createLocalBindings } from './sqliteTestHarness.testSupport'

test('sqliteTestHarness matches D1 type errors, booleans, SQL error prefix, atomic batch, exec, raw, KV and R2', async () => {
  const mf = createLocalBindings({
    d1Databases: ['DB'],
    kvNamespaces: ['KV'],
    r2Buckets: ['R2'],
  })
  try {
    const db = await mf.getD1Database('DB')
    const kv = await mf.getKVNamespace('KV')
    const r2 = await mf.getR2Bucket('R2')

    await db.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, flag INTEGER NOT NULL, label TEXT NOT NULL);')

    // D1_TYPE_ERROR on undefined bind (matches real D1 fidelity)
    assert.throws(
      () => db.prepare('INSERT INTO items VALUES (1, ?, ?)').bind(undefined, 'a'),
      /D1_TYPE_ERROR/,
    )

    // Boolean coercion to 1/0 (matches real D1)
    const runRes = await db.prepare('INSERT INTO items VALUES (1, ?, ?)').bind(true, 'first').run()
    assert.equal(runRes.success, true)
    assert.equal(runRes.meta.changes, 1)
    assert.equal(runRes.meta.last_row_id, 1)
    assert.equal(runRes.meta.changed_db, true)
    assert.deepEqual(await db.prepare('SELECT id, flag, label FROM items WHERE id = 1').first(), {
      id: 1,
      flag: 1,
      label: 'first',
    })
    assert.equal(await db.prepare('SELECT id, flag, label FROM items WHERE id = 1').first('label'), 'first')
    assert.equal(await db.prepare('SELECT id, flag, label FROM items WHERE id = 999').first('label'), null)

    // raw() with and without columnNames
    assert.deepEqual(await db.prepare('SELECT id, label FROM items').raw({ columnNames: true }), [
      ['id', 'label'],
      [1, 'first'],
    ])
    assert.deepEqual(await db.prepare('SELECT id, label FROM items').raw(), [[1, 'first']])

    // D1_ERROR prefix on SQL error
    await assert.rejects(() => db.prepare('SELECT * FROM missing_table').all(), /D1_ERROR:/)

    // Atomic batch rollback on constraint error
    await assert.rejects(
      () =>
        db.batch([
          db.prepare('INSERT INTO items VALUES (2, 0, ?)').bind('second'),
          db.prepare('INSERT INTO items VALUES (1, 0, ?)').bind('dup-pk'),
        ]),
      /D1_ERROR:/,
    )
    assert.equal(await db.prepare('SELECT COUNT(*) AS n FROM items').first('n'), 1)

    // Successful batch commit
    await db.batch([
      db.prepare('INSERT INTO items VALUES (2, 0, ?)').bind('second'),
      db.prepare('INSERT INTO items VALUES (3, 1, ?)').bind('third'),
    ])
    assert.equal(await db.prepare('SELECT COUNT(*) AS n FROM items').first('n'), 3)

    // KV semantics (text, json, metadata, prefix list, delete)
    await kv.put('p:a', JSON.stringify({ ok: true }), { metadata: { v: 1 } })
    await kv.put('p:b', 'plain')
    assert.deepEqual(await kv.get('p:a', 'json'), { ok: true })
    assert.deepEqual((await kv.getWithMetadata('p:a', 'json')).metadata, { v: 1 })
    const listed = await kv.list({ prefix: 'p:' })
    assert.deepEqual(
      listed.keys.map((k) => k.name),
      ['p:a', 'p:b'],
    )
    await kv.delete('p:b')
    assert.equal(await kv.get('p:b'), null)

    // R2 semantics (put, get, head, list, delete)
    await r2.put('dir/obj.json', JSON.stringify({ n: 42 }))
    const obj = await r2.get('dir/obj.json')
    assert.ok(obj)
    assert.deepEqual(await obj.json(), { n: 42 })
    assert.equal((await r2.head('dir/obj.json'))?.size, 8)
    assert.deepEqual(
      (await r2.list({ prefix: 'dir/' })).objects.map((o) => o.key),
      ['dir/obj.json'],
    )
    await r2.delete('dir/obj.json')
    assert.equal(await r2.get('dir/obj.json'), null)
  } finally {
    await mf.dispose()
  }
})
