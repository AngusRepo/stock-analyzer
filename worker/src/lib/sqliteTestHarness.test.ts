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

test('sqliteTestHarness enforces D1 LIKE/GLOB 50-byte pattern limit, disallowed function denylist, and 100-bind cap', async () => {
  const mf = createLocalBindings({ d1Databases: ['DB'] })
  try {
    const db = await mf.getD1Database('DB')
    await db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT NOT NULL);')
    await db.prepare('INSERT INTO t VALUES (1, ?), (2, ?), (3, ?), (4, ?)')
      .bind('Hello_World_100%', 'hello_world_100%', 'a'.repeat(50), '你好世界')
      .run()

    // Must-Fix 1: LIKE 50 bytes passes (ASCII case-insensitive + ESCAPE), 51 bytes throws D1_ERROR
    const exact50 = 'a'.repeat(50)
    const over51 = 'a'.repeat(51)
    assert.equal(
      ((await db.prepare('SELECT id FROM t WHERE s LIKE ?').bind(exact50).all()).results).length,
      1,
    )
    assert.equal(
      ((await db.prepare('SELECT id FROM t WHERE s LIKE ?').bind('hello%').all()).results).length,
      2,
      'LIKE must be ASCII case-insensitive',
    )
    assert.equal(
      ((await db.prepare("SELECT id FROM t WHERE s LIKE ? ESCAPE '\\'").bind('hello\\_world\\_100\\%').all()).results).length,
      2,
      'LIKE ESCAPE (3-arg) must match literal _ and %',
    )
    await assert.rejects(
      () => db.prepare('SELECT id FROM t WHERE s LIKE ?').bind(over51).all(),
      /D1_ERROR: LIKE or GLOB pattern too complex: SQLITE_ERROR/,
    )
    // Multibyte UTF-8: 17 Chinese chars = 51 bytes -> rejected
    await assert.rejects(
      () => db.prepare('SELECT id FROM t WHERE s LIKE ?').bind('你'.repeat(17)).all(),
      /D1_ERROR: LIKE or GLOB pattern too complex: SQLITE_ERROR/,
    )

    // Must-Fix 1 (GLOB): 50 bytes passes (case-sensitive), 51 bytes throws D1_ERROR
    assert.equal(
      ((await db.prepare('SELECT id FROM t WHERE s GLOB ?').bind('Hello*').all()).results).length,
      1,
      'GLOB must be case-sensitive',
    )
    assert.equal(
      ((await db.prepare('SELECT id FROM t WHERE s GLOB ?').bind(exact50).all()).results).length,
      1,
    )
    await assert.rejects(
      () => db.prepare('SELECT id FROM t WHERE s GLOB ?').bind(over51).all(),
      /D1_ERROR: LIKE or GLOB pattern too complex: SQLITE_ERROR/,
    )

    // Must-Fix 2: D1 disallowed SQLite functions rejected in prepare() and exec(); string literals allowed
    for (const q of [
      'SELECT sqlite_version()',
      'SELECT sqlite_source_id()',
      "SELECT load_extension('mod_spatialite')",
      "SELECT sqlite_compileoption_used('FTS5')",
    ]) {
      await assert.rejects(() => db.prepare(q).all(), /not authorized to use function/)
    }
    await assert.rejects(() => db.exec('SELECT sqlite_version();'), /not authorized to use function/)
    assert.equal(
      await db.prepare("SELECT 'sqlite_version()' AS txt").first('txt'),
      'sqlite_version()',
      'string literals containing function names must not be falsely rejected',
    )

    // Must-Fix 3: 100 bind params allowed, 101 throws too many SQL variables (kills bind-cap mutation)
    await db.exec('CREATE TABLE nums (v INTEGER);')
    const p100 = Array.from({ length: 100 }, () => '(?)').join(', ')
    const v100 = Array.from({ length: 100 }, (_, i) => i + 1)
    await db.prepare(`INSERT INTO nums (v) VALUES ${p100}`).bind(...v100).run()
    assert.equal(await db.prepare('SELECT COUNT(*) AS n FROM nums').first('n'), 100)

    const p101 = Array.from({ length: 101 }, () => '(?)').join(', ')
    const v101 = Array.from({ length: 101 }, (_, i) => i + 1)
    await assert.rejects(
      () => db.prepare(`INSERT INTO nums (v) VALUES ${p101}`).bind(...v101).run(),
      /too many SQL variables/,
    )
  } finally {
    await mf.dispose()
  }
})

