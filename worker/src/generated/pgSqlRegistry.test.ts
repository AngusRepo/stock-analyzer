import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import test from 'node:test'

import {
  PG_SQL_REGISTRY_CHUNKS,
  PgSqlRegistryError,
  canonicalizeD1Sql,
  d1SqlSha8,
  getRegistryMeta,
  loadDomainRegistry,
  lookupPgSql,
  lookupPgSqlAsync,
  normalizeDynamicD1Sql,
  renderPgTemplate,
  sha256HexSync,
} from './pgSqlRegistry'

const THIS_DIR = dirname(fileURLToPath(import.meta.url))
const REPO_ROOT = resolve(THIS_DIR, '../../..')
const JSON_REGISTRY_PATH = join(
  REPO_ROOT,
  'ml-controller/services/generated/pg_sql_registry.json',
)

test('sha256HexSync matches node:crypto sha256 bit-for-bit', () => {
  const samples = [
    '',
    'SELECT 1',
    'SELECT * FROM risk_audit_log WHERE account_id = ?',
    '中文 UTF-8 測試 ' + 'a'.repeat(512),
    'x'.repeat(64),
    'y'.repeat(128),
  ]
  for (const s of samples) {
    const expected = createHash('sha256').update(s, 'utf8').digest('hex')
    assert.equal(sha256HexSync(s), expected)
  }
})

test('canonicalizeD1Sql unifies whitespace outside quotes and preserves string literals', () => {
  const sql = "\n  SELECT  a,   b\tFROM   stocks\n WHERE  note = 'keep   spaces' AND id = ? \r\n"
  assert.equal(
    canonicalizeD1Sql(sql),
    "SELECT a, b FROM stocks WHERE note = 'keep   spaces' AND id = ?",
  )
})

test('TS registry matches Controller JSON registry 1:1 across all static & template entries', async () => {
  const jsonPayload = JSON.parse(readFileSync(JSON_REGISTRY_PATH, 'utf8'))
  const meta = getRegistryMeta()
  assert.equal(meta.staticCount, jsonPayload.static.length)
  assert.equal(meta.templateCount, jsonPayload.templates.length)

  for (const entry of jsonPayload.static) {
    // Exact lookup + whitespace-padded lookup
    const hit1 = lookupPgSql(entry.domain, entry.d1_sql)
    assert.equal(hit1.kind, 'static')
    assert.equal(hit1.pgSql, entry.pg_sql)
    assert.equal(hit1.d1Sha8, entry.d1_sha8)
    assert.equal(hit1.expectedParams, entry.expected_params)
    assert.equal(hit1.lock, entry.lock)

    const padded = `\n   ${entry.d1_sql.trim()}   \t\n`
    const hit2 = await lookupPgSqlAsync(entry.domain, padded)
    assert.equal(hit2.pgSql, entry.pg_sql)
    assert.equal(hit2.d1Sha8, entry.d1_sha8)
  }

  // Verify loadDomainRegistry returns exact chunk in single-file mode
  const execChunk = await loadDomainRegistry('execution')
  assert.equal(execChunk, PG_SQL_REGISTRY_CHUNKS.execution)
})

test('dynamic IN (?*) templates dispatch cleanly at arity 1, 2, 250, 500 and reject 501', () => {
  for (const arity of [1, 2, 250, 500]) {
    const marks = Array.from({ length: arity }, () => '?').join(', ')
    const d1Sql = `UPDATE strategy_backtest_results SET decision = ? WHERE candidate_id IN (${marks}) AND run_id = ?`
    const params = ['superseded', ...Array.from({ length: arity }, (_, i) => `cand_${i}`), 'run_42']
    const hit = lookupPgSql('research', d1Sql, params)
    assert.equal(hit.kind, 'template')
    assert.deepEqual(hit.arities, [arity])
    assert.equal(hit.expectedParams, arity + 2)
    assert.equal(hit.params?.length, arity + 2)
    const expectedIn = Array.from({ length: arity }, (_, i) => `$${i + 2}`).join(', ')
    assert.ok(hit.pgSql.includes(`IN (${expectedIn})`))
    assert.ok(hit.pgSql.endsWith(`AND run_id = $${arity + 2}`))
  }

  // Arity 501 (> max_arity=500) fails closed without SQL leakage
  const marks501 = Array.from({ length: 501 }, () => '?').join(', ')
  const badSql = `UPDATE strategy_backtest_results SET decision = ? WHERE candidate_id IN (${marks501}) AND run_id = ?`
  assert.throws(
    () => lookupPgSql('research', badSql),
    (err: unknown) => {
      assert.ok(err instanceof PgSqlRegistryError)
      assert.equal(err.code, 'pg_sql_template_arity_out_of_range')
      assert.ok(!err.message.includes('strategy_backtest_results'))
      return true
    },
  )
})

test('dynamic multi-row VALUES + PG cast + reordered CTE template rendering at arity 1, 2, 250, 500', () => {
  const { pattern, arities } = normalizeDynamicD1Sql(
    canonicalizeD1Sql('INSERT INTO t (a, b, c) VALUES (?, ?, ?), (?, ?, ?)'),
  )
  assert.equal(pattern, 'INSERT INTO t (a, b, c) VALUES (?tuple:3*)')
  assert.deepEqual(arities, [2])

  const castValuesTpl = {
    pg_segments: [
      'WITH s(id) AS (VALUES ',
      ['values', 0, 1, ['::bigint']] as const,
      ') SELECT * FROM s WHERE dt < ',
      3,
    ],
    sample_arities: [2],
    slot_base_starts: [1],
    slot_cols: [1],
    sample_total_d1: 3,
  }
  for (const arity of [1, 2, 250, 500]) {
    const rendered = renderPgTemplate(castValuesTpl, [arity])
    assert.equal(rendered.paramCount, arity + 1)
    assert.ok(rendered.sql.includes('($1::bigint)'))
    assert.ok(rendered.sql.includes(`($${arity}::bigint)`))
    assert.ok(rendered.sql.endsWith(`WHERE dt < $${arity + 1}`))
  }

  const reorderedTpl = {
    pg_segments: [
      'WITH r AS (SELECT dt FROM market.news WHERE stock_id IN (',
      ['in', 0, ''] as const,
      ') AND dt <= ',
      4,
      ') SELECT CASE WHEN dt > ',
      1,
      ' THEN 1 ELSE 0 END FROM r',
    ],
    sample_arities: [2],
    slot_base_starts: [2],
    slot_cols: [1],
    sample_total_d1: 4,
  }
  for (const arity of [1, 2, 250]) {
    const rendered = renderPgTemplate(reorderedTpl, [arity])
    assert.equal(rendered.paramCount, arity + 2)
    assert.ok(rendered.sql.includes(`AND dt <= $${arity + 2}`))
    assert.ok(rendered.sql.includes('CASE WHEN dt > $1'))
  }
})

test('unregistered SQL throws pg_sql_missing:<sha8> with zero SQL or param leakage', () => {
  const secretSql = 'SELECT secret_cash FROM private_vault WHERE api_key = ?'
  const secretParam = 'sk-secret-DO-NOT-PRINT-88888'
  const expectedSha8 = d1SqlSha8(secretSql)

  assert.throws(
    () => lookupPgSql('execution', secretSql, [secretParam]),
    (err: unknown) => {
      assert.ok(err instanceof PgSqlRegistryError)
      assert.equal(err.code, 'pg_sql_missing')
      assert.equal(err.domain, 'execution')
      assert.equal(err.d1Sha8, expectedSha8)
      assert.equal(err.message, `pg_sql_missing:${expectedSha8}`)
      assert.ok(!err.message.includes('secret_cash'))
      assert.ok(!err.message.includes('private_vault'))
      assert.ok(!err.message.includes(secretParam))
      return true
    },
  )
})

test('param count mismatch fails closed with zero SQL or param leakage', () => {
  const secretParam = 'SECRET_ORDER_ID_77777'
  const sql = 'SELECT COUNT(*) count FROM broker_execution_intents WHERE trade_date=?'
  assert.throws(
    () => lookupPgSql('execution', sql, [secretParam, 'extra']),
    (err: unknown) => {
      assert.ok(err instanceof PgSqlRegistryError)
      assert.equal(err.code, 'pg_sql_param_count_mismatch')
      assert.ok(!err.message.includes(secretParam))
      assert.ok(!err.message.includes('broker_execution_intents'))
      return true
    },
  )
})

test('split-by-domain lazy-loaded registry works end-to-end', async () => {
  const tmpDir = mkdtempSync(join(tmpdir(), 'sv-w2-split-ts-'))
  try {
    const pyScript = `
import sys
from pathlib import Path
sys.path.insert(0, ${JSON.stringify(join(REPO_ROOT, 'scripts/cloudsql'))})
import build_pg_sql_registry as reg
res = reg.build_registry(Path(${JSON.stringify(REPO_ROOT)}))
files = reg.render_ts_split_files(res)
out = Path(${JSON.stringify(tmpDir)})
for name, content in files.items():
    patched = content.replace("from '../lib/dataDomainRegistry'", "from '" + ${JSON.stringify(join(REPO_ROOT, 'worker/src/lib/dataDomainRegistry.ts'))} + "'")
    (out / name).write_text(patched, encoding="utf-8")
`
    execFileSync('python3', ['-c', pyScript], { stdio: 'pipe' })
    const mod = await import(pathToFileURL(join(tmpDir, 'pgSqlRegistry.ts')).href)
    assert.equal(mod.getRegistryMeta().mode, 'split-by-domain')

    const sql = 'SELECT COUNT(*) count FROM broker_execution_intents WHERE trade_date=?'
    // Synchronous lookup before domain is loaded must fail closed with pg_sql_domain_not_loaded
    assert.throws(
      () => mod.lookupPgSql('execution', sql),
      (err: any) => err?.code === 'pg_sql_domain_not_loaded',
    )
    // Lazy async lookup loads and caches the domain chunk cleanly
    const hitAsync = await mod.lookupPgSqlAsync('execution', sql, ['2026-12-27'])
    assert.equal(hitAsync.kind, 'static')
    assert.ok(hitAsync.pgSql.includes('execution.broker_execution_intents'))
    // Subsequent synchronous lookup hits the cached domain chunk
    const hitSync = mod.lookupPgSql('execution', sql, ['2026-12-27'])
    assert.equal(hitSync.pgSql, hitAsync.pgSql)
  } finally {
    rmSync(tmpDir, { recursive: true, force: true })
  }
})
