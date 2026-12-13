// #651: /api/stocks/search binds '%' + q + '%' as a LIKE pattern, and D1 rejects a pattern over 50 bytes
// with a 500. q (trimmed) is capped at 48 UTF-8 bytes and a longer one gets a 400 before any D1 query.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { test } from 'node:test'
import { Hono } from 'hono'
import { STOCK_SEARCH_MAX_QUERY_BYTES, stocks } from '../routes/stocks'

// node:sqlite has no 50-byte limit; the fake D1 enforces it on every bound LIKE pattern, as D1 does.
function d1With50ByteLike(sql: DatabaseSync, seen: string[]): D1Database {
  return {
    prepare(query: string) {
      let args: unknown[] = []
      const stmt = {
        bind(...values: unknown[]) { args = values; return stmt },
        async all() {
          seen.push(query)
          for (const a of args) {
            if (typeof a === 'string' && /LIKE \?/.test(query) && Buffer.byteLength(a, 'utf8') > 50)
              throw new Error('D1_ERROR: LIKE or GLOB pattern too complex: SQLITE_ERROR')
          }
          return { results: sql.prepare(query).all(...(args as any[])) }
        },
      }
      return stmt
    },
  } as unknown as D1Database
}

async function search(q: string) {
  const db = new DatabaseSync(':memory:')
  db.exec(readFileSync('domain-schemas/core.sql', 'utf8'))
  db.prepare("INSERT INTO stocks(id, symbol, name) VALUES (1, '2330', '台積電'), (2, '2317', '鴻海')").run()
  const seen: string[] = []
  const app = new Hono().route('/stocks', stocks as any)
  const res = await app.request(`/stocks/search?q=${encodeURIComponent(q)}`, {}, { DB: d1With50ByteLike(db, seen) } as any)
  db.close()
  return { status: res.status, body: await res.json() as any, queries: seen.length }
}

test('stock search: 48-byte q runs, 49-byte q is a 400 before any D1 query', async () => {
  assert.equal(STOCK_SEARCH_MAX_QUERY_BYTES, 48)
  const ok = await search('2'.repeat(48))
  assert.deepEqual([ok.status, ok.queries], [200, 1])
  assert.deepEqual(ok.body, [])
  const over = await search('2'.repeat(49))
  assert.deepEqual([over.status, over.queries], [400, 0])
  assert.match(over.body.error, /搜尋字串最多 48 bytes/)
})

test('stock search: CJK counts UTF-8 bytes (3 each): 16 characters run, 17 are a 400', async () => {
  const ok = await search('台'.repeat(16))
  assert.deepEqual([ok.status, ok.queries], [200, 1])
  const over = await search('台'.repeat(17))
  assert.deepEqual([over.status, over.queries], [400, 0])
  assert.equal(Buffer.byteLength('台'.repeat(17), 'utf8'), 51)
})

test('stock search: q is trimmed first; empty q keeps listing stocks; a normal query still matches', async () => {
  const padded = await search(`  ${'2'.repeat(48)}  `)
  assert.equal(padded.status, 200)
  const empty = await search('')
  assert.equal(empty.status, 200)
  assert.equal(empty.body.length, 2)
  const blank = await search('   ')
  assert.equal(blank.body.length, 2)
  const hit = await search(' 台積 ')
  assert.deepEqual(hit.body.map((r: any) => r.symbol), ['2330'])
})
