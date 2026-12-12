import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { acquirePaperBuyIntent, buildPaperBuyIntentKey } from './paperOrderIntent'
import { readDomainSchema, seedPaperL4PortfolioHead } from './domainSchemaReplay.testSupport'

const TRADE_DATE = '2026-12-12'
const SYMBOL = '2330'
const PLAN_ID = 'a'.repeat(64)

function openPaperDbFromSchema(schemaSql = readDomainSchema('paper')) {
  const sql = new DatabaseSync(':memory:')
  sql.exec(schemaSql)
  seedPaperL4PortfolioHead(sql)
  sql.prepare(
    `INSERT INTO l4_portfolio_plans_v1
       (plan_id, account_id, signal_date, policy_identity, activated, allocation_snapshot_id, payload_json)
     VALUES (?, 1, ?, ?, 1, ?, '{}')`,
  ).run(PLAN_ID, TRADE_DATE, 'b'.repeat(64), 'c'.repeat(64))
  sql.prepare('UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1').run(PLAN_ID)

  function prepare(query: string, params: unknown[] = []): any {
    return {
      bind(...values: unknown[]) {
        return prepare(query, values)
      },
      async first() {
        return sql.prepare(query).get(...(params as any[])) ?? null
      },
      async all() {
        return { results: sql.prepare(query).all(...(params as any[])) }
      },
      async run() {
        const res = sql.prepare(query).run(...(params as any[]))
        return { success: true, meta: { changes: Number(res.changes ?? 0) } }
      },
    }
  }
  const db = { prepare } as unknown as D1Database
  const env = {
    DB: db,
    PAPER_DB: db,
    MULTI_D1_ACTIVE_DOMAINS: 'paper',
    MULTI_D1_STRICT: 'true',
  } as any
  return { sql, env }
}

test('paper.sql partial unique index blocks duplicate non-:l4: intent (changes == 0) and allows :l4: revision (changes == 1)', (t) => {
  const { sql } = openPaperDbFromSchema()
  t.after(() => sql.close())

  const idx = sql
    .prepare("SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_paper_order_intents_unique'")
    .get() as { sql: string } | undefined
  assert.ok(idx?.sql, 'idx_paper_order_intents_unique missing from domain-schemas/paper.sql')
  assert.match(idx.sql, /WHERE\s+instr\(intent_key,\s*':l4:'\)\s*=\s*0/i)

  const insert = sql.prepare(
    `INSERT OR IGNORE INTO paper_order_intents
       (intent_key, account_id, trade_date, symbol, side, source, status, created_at, updated_at)
     VALUES (?, 1, ?, ?, 'buy', 'auto_ml', 'running', datetime('now'), datetime('now'))`,
  )

  const first = insert.run('paper-buy:1:2026-12-12:2330:a', TRADE_DATE, SYMBOL)
  assert.equal(Number(first.changes), 1)

  // (a) Second non-:l4: intent on the same (account_id, trade_date, symbol, side, source) must be ignored.
  const secondNonL4 = insert.run('paper-buy:1:2026-12-12:2330:b', TRADE_DATE, SYMBOL)
  assert.equal(Number(secondNonL4.changes), 0)

  // (b) :l4:<plan>:from:<n> revision intent on the same tuple must succeed.
  const l4Rev = insert.run(
    `${buildPaperBuyIntentKey(TRADE_DATE, SYMBOL)}:l4:${PLAN_ID}:from:0`,
    TRADE_DATE,
    SYMBOL,
  )
  assert.equal(Number(l4Rev.changes), 1)

  // Second distinct :l4: revision on the same tuple (e.g. after partial fill) must also succeed.
  const l4Rev2 = insert.run(
    `${buildPaperBuyIntentKey(TRADE_DATE, SYMBOL)}:l4:${PLAN_ID}:from:1000`,
    TRADE_DATE,
    SYMBOL,
  )
  assert.equal(Number(l4Rev2.changes), 1)
})

test('paper.sql partial unique index works through acquirePaperBuyIntent (paperOrderIntent.ts:69-85)', async (t) => {
  const { sql, env } = openPaperDbFromSchema()
  t.after(() => sql.close())

  // First standard (non-:l4:) buy intent succeeds.
  const first = await acquirePaperBuyIntent(env, TRADE_DATE, SYMBOL)
  assert.equal(first.acquired, true)

  // Duplicate standard buy intent on same key is rejected.
  const dup = await acquirePaperBuyIntent(env, TRADE_DATE, SYMBOL)
  assert.equal(dup.acquired, false)

  // L4 revision intent on the same (account, trade_date, symbol, side='buy', source='auto_ml') succeeds
  // directly on regenerated domain-schemas/paper.sql without re-applying paper/0005.
  const l4 = await acquirePaperBuyIntent(env, TRADE_DATE, SYMBOL, {
    planId: PLAN_ID,
    currentShares: 0,
  })
  assert.equal(l4.acquired, true)
  assert.ok(l4.intentKey.includes(`:l4:${PLAN_ID}:from:0`))

  // Same exact L4 revision key twice is still deduplicated by PRIMARY KEY(intent_key).
  const l4Dup = await acquirePaperBuyIntent(env, TRADE_DATE, SYMBOL, {
    planId: PLAN_ID,
    currentShares: 0,
  })
  assert.equal(l4Dup.acquired, false)
})
