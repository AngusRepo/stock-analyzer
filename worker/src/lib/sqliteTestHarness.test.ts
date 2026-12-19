import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { Miniflare } from 'miniflare'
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

    // Unicode surrogate-pair & SQLite GLOB negation semantics (match real D1)
    assert.equal(await db.prepare("SELECT ('😀' LIKE '_') AS m").first('m'), 1)
    assert.equal(await db.prepare("SELECT ('😀' GLOB '?') AS m").first('m'), 1)
    assert.equal(await db.prepare("SELECT ('b' GLOB '[!a]') AS m").first('m'), 0)
    assert.equal(await db.prepare("SELECT ('b' GLOB '[^a]') AS m").first('m'), 1)

    // Must-Fix 2: D1 function allowlist rejects disallowed functions (bare & quoted) in prepare() and exec()
    for (const q of [
      'SELECT sqlite_version()',
      'SELECT sqlite_source_id()',
      "SELECT load_extension('mod_spatialite')",
      "SELECT sqlite_compileoption_used('FTS5')",
      'SELECT power(2, 2)',
      "SELECT json_pretty('[]')",
      'SELECT "sqlite_version"()',
      'SELECT `sqlite_version`()',
      'SELECT [sqlite_version]()',
    ]) {
      await assert.rejects(() => db.prepare(q).all(), /not authorized to use function/, `expected deny for: ${q}`)
    }
    // `median` is compiled in newer Node/SQLite builds (denied by allowlist) and absent in older builds (no such function)
    await assert.rejects(
      () => db.prepare('SELECT median(1)').all(),
      /not authorized to use function|no such function/,
    )
    await assert.rejects(() => db.exec('SELECT sqlite_version();'), /not authorized to use function/)
    assert.equal(await db.prepare('SELECT pow(2, 3) AS v').first('v'), 8)
    assert.equal(await db.prepare(`SELECT json_extract('{"a":7}', '$.a') AS v`).first('v'), 7)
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

test('sqliteTestHarness D1 function allowlist matches Miniflare D1 across entire pragma_function_list', async () => {
  const raw = new DatabaseSync(':memory:')
  const byName = new Map<string, number>()
  try {
    const rows = raw
      .prepare("SELECT DISTINCT lower(name) AS name, narg FROM pragma_function_list WHERE type IN ('s', 'a', 'w')")
      .all() as Array<{ name: string; narg: number }>
    for (const r of rows) {
      if (!byName.has(r.name) || r.narg >= 0) byName.set(r.name, r.narg)
    }
  } finally {
    raw.close()
  }
  assert.ok(byName.size >= 150, `expected >=150 SQLite functions, got ${byName.size}`)

  const realMf = new Miniflare({
    modules: true,
    script: 'export default { fetch() { return new Response("ok") } }',
    d1Databases: ['DB'],
  })
  const localMf = createLocalBindings({ d1Databases: ['DB'] })
  const classify = (msg: string) => (/not authorized|no such function/i.test(msg) ? 'DENY' : 'ALLOW')
  try {
    const realDb = await realMf.getD1Database('DB')
    const localDb = await localMf.getD1Database('DB')
    const miss: string[] = []
    const extra: string[] = []
    for (const [name, narg] of [...byName.entries()].sort()) {
      const argCount = narg < 0 ? 1 : narg
      const q = `SELECT ${name}(${Array.from({ length: argCount }, () => "'1'").join(',')}) AS v`
      const probe = async (db: D1Database) => {
        try {
          await db.prepare(q).all()
          return 'ok'
        } catch (err: any) {
          return String(err?.message ?? err)
        }
      }
      const realState = classify(await probe(realDb))
      const localState = classify(await probe(localDb))
      if (realState === 'DENY' && localState === 'ALLOW') miss.push(name)
      if (realState === 'ALLOW' && localState === 'DENY') extra.push(name)
    }
    assert.deepEqual(miss, [], `harness allowed functions that D1 rejects: ${miss.join(', ')}`)
    assert.deepEqual(extra, [], `harness rejected functions that D1 allows: ${extra.join(', ')}`)
  } finally {
    await realMf.dispose()
    await localMf.dispose()
  }
})

