import assert from 'node:assert/strict'

import {
  ENTRY_MODEL_REPLAY_REQUIRED_PG_OBJECTS,
  ensureEntryModelReplayReportTablePg,
  type EntryModelReplayPgQueryFn,
} from './entryModelReplay'

async function runMockChecks(): Promise<void> {
  // 1. Happy path: all 3 entry_model_replay_reports schema objects present, zero DDL executed
  const seenSql: string[] = []
  const fullQuery: EntryModelReplayPgQueryFn = async (sql) => {
    seenSql.push(sql)
    assert.ok(!/\b(CREATE|ALTER|DROP)\b/i.test(sql), `PG schema verifier must not emit DDL: ${sql}`)
    assert.ok(sql.includes('pg_catalog.pg_class'), `Expected pg_catalog.pg_class query, got: ${sql}`)
    return ENTRY_MODEL_REPLAY_REQUIRED_PG_OBJECTS.map((name) => ({ name }))
  }
  const res = await ensureEntryModelReplayReportTablePg(fullQuery)
  assert.equal(res.verifiedObjects, ENTRY_MODEL_REPLAY_REQUIRED_PG_OBJECTS.length)
  assert.equal(res.verifiedObjects, 3)
  assert.equal(seenSql.length, 1)

  // 2. Fail-closed on missing index
  await assert.rejects(
    () =>
      ensureEntryModelReplayReportTablePg(async () => [
        { name: ENTRY_MODEL_REPLAY_REQUIRED_PG_OBJECTS[0] },
        { name: ENTRY_MODEL_REPLAY_REQUIRED_PG_OBJECTS[1] },
      ]),
    /entry_model_replay_pg_schema_missing:idx_entry_model_replay_reports_gate/,
  )

  // 3. Fail-closed on missing table
  await assert.rejects(
    () => ensureEntryModelReplayReportTablePg(async () => []),
    /entry_model_replay_pg_schema_missing:entry_model_replay_reports,idx_entry_model_replay_reports_date,idx_entry_model_replay_reports_gate/,
  )
}

async function runLivePgBridgeChecks(bridgeUrl: string): Promise<void> {
  const queryLivePg: EntryModelReplayPgQueryFn = async (sql, params) => {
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

  const liveRes = await ensureEntryModelReplayReportTablePg(queryLivePg)
  assert.equal(liveRes.verifiedObjects, 3)

  // Live fail-closed check: hide one object from live PG16 response
  await assert.rejects(
    () =>
      ensureEntryModelReplayReportTablePg(async (sql, params) => {
        const rows = await queryLivePg(sql, params)
        return rows.filter((r) => String(r.name ?? '') !== 'idx_entry_model_replay_reports_gate')
      }),
    /entry_model_replay_pg_schema_missing:idx_entry_model_replay_reports_gate/,
  )
}

async function main(): Promise<void> {
  await runMockChecks()
  const bridgeUrl = process.env.SV_PG_SCHEMA_BRIDGE_URL?.trim()
  if (bridgeUrl) {
    await runLivePgBridgeChecks(bridgeUrl)
    console.log('p1LearningB3PgSchema.test.ts passed (mock + live PG16 bridge)')
  } else {
    console.log('p1LearningB3PgSchema.test.ts passed (mock)')
  }
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
