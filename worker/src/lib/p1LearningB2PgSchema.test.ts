import assert from 'node:assert/strict'

import {
  STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS,
  STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS,
  verifyStrategyLearningPgSchema,
  type StrategyLearningPgSchemaQueryFn,
} from './strategyLearning'
import {
  STRATEGY_PRODUCTION_POLICY_REQUIRED_PG_OBJECTS,
  ensureStrategyProductionPolicyHistoryTablePg,
  type StrategyProductionPolicyPgQueryFn,
} from './strategyProductionPolicyStore'

async function runMockChecks(): Promise<void> {
  // 1. Happy path: all 25 strategyLearning objects + all added columns present, zero DDL executed
  const seenSql: string[] = []
  const fullLearningQuery: StrategyLearningPgSchemaQueryFn = async (sql) => {
    seenSql.push(sql)
    assert.ok(!/\b(CREATE|ALTER|DROP)\b/i.test(sql), `PG schema verifier must not emit DDL: ${sql}`)
    if (sql.includes('pg_catalog.pg_class')) {
      return STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS.map((name) => ({ name }))
    }
    if (sql.includes('information_schema.columns')) {
      return STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS.map(({ table, column }) => ({
        table_name: table,
        name: column,
      }))
    }
    throw new Error(`unexpected_sql:${sql}`)
  }
  const learningRes = await verifyStrategyLearningPgSchema(fullLearningQuery)
  assert.equal(learningRes.tablesAndIndexesVerified, STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS.length)
  assert.equal(learningRes.tablesAndIndexesVerified, 25)
  assert.equal(learningRes.addedColumnsVerified, STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS.length)
  assert.equal(seenSql.length, 2)

  // 2. Fail-closed on missing object
  await assert.rejects(
    () =>
      verifyStrategyLearningPgSchema(async (sql) => {
        if (sql.includes('pg_catalog.pg_class')) {
          return STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS.slice(1).map((name) => ({ name }))
        }
        return []
      }),
    /strategy_learning_pg_schema_objects_missing:/,
  )

  // 3. Fail-closed on missing added column
  await assert.rejects(
    () =>
      verifyStrategyLearningPgSchema(async (sql) => {
        if (sql.includes('pg_catalog.pg_class')) {
          return STRATEGY_LEARNING_REQUIRED_SCHEMA_OBJECTS.map((name) => ({ name }))
        }
        return STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS.slice(1).map(({ table, column }) => ({
          table_name: table,
          name: column,
        }))
      }),
    /strategy_learning_pg_schema_columns_missing:/,
  )

  // 4. Production policy store PG schema verifier happy path + fail-closed
  const policySeen: string[] = []
  const fullPolicyQuery: StrategyProductionPolicyPgQueryFn = async (sql) => {
    policySeen.push(sql)
    assert.ok(!/\b(CREATE|ALTER|DROP)\b/i.test(sql), `PG policy verifier must not emit DDL: ${sql}`)
    return STRATEGY_PRODUCTION_POLICY_REQUIRED_PG_OBJECTS.map((name) => ({ name }))
  }
  const polRes = await ensureStrategyProductionPolicyHistoryTablePg(fullPolicyQuery)
  assert.equal(polRes.verifiedObjects, 2)
  assert.equal(policySeen.length, 1)

  await assert.rejects(
    () =>
      ensureStrategyProductionPolicyHistoryTablePg(async () => [
        { name: STRATEGY_PRODUCTION_POLICY_REQUIRED_PG_OBJECTS[0] },
      ]),
    /strategy_production_policy_pg_schema_missing:idx_strategy_production_policy_history_v1_cutoff/,
  )
}

async function runLivePgBridgeChecks(bridgeUrl: string): Promise<void> {
  const queryLivePg = async (
    sql: string,
    params: readonly unknown[],
  ): Promise<Array<Record<string, unknown>>> => {
    assert.ok(!/\b(CREATE|ALTER|DROP)\b/i.test(sql), `Live PG schema verifier must not emit DDL: ${sql}`)
    const res = await fetch(bridgeUrl, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ sql, params }),
    })
    if (!res.ok) {
      throw new Error(`pg_bridge_http_${res.status}:${await res.text()}`)
    }
    const payload = (await res.json()) as { rows: Array<Record<string, unknown>> }
    return payload.rows
  }

  const learningRes = await verifyStrategyLearningPgSchema(queryLivePg)
  assert.equal(learningRes.tablesAndIndexesVerified, 25)
  assert.equal(learningRes.addedColumnsVerified, STRATEGY_LEARNING_REQUIRED_ADDED_COLUMNS.length)

  const policyRes = await ensureStrategyProductionPolicyHistoryTablePg(queryLivePg)
  assert.equal(policyRes.verifiedObjects, 2)

  // Live fail-closed check: hide one object from live PG response
  await assert.rejects(
    () =>
      ensureStrategyProductionPolicyHistoryTablePg(async (sql, params) => {
        const rows = await queryLivePg(sql, params)
        return rows.filter((r) => String(r.name ?? '') !== 'idx_strategy_production_policy_history_v1_cutoff')
      }),
    /strategy_production_policy_pg_schema_missing:idx_strategy_production_policy_history_v1_cutoff/,
  )
}

async function main(): Promise<void> {
  await runMockChecks()
  const bridgeUrl = process.env.PG_SCHEMA_QUERY_BRIDGE_URL?.trim()
  if (bridgeUrl) {
    await runLivePgBridgeChecks(bridgeUrl)
    console.log('p1LearningB2PgSchema.test.ts PASSED (mock + live PG16 bridge)')
  } else {
    console.log('p1LearningB2PgSchema.test.ts PASSED (mock)')
  }
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
