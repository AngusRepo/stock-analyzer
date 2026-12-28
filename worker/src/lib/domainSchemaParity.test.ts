import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import {
  buildThreeWayReport,
  extractTableOptions,
  loadLearningControlRevisionTriggers,
  normalizeSql,
  replayDomainMigrations,
} from '../../scripts/build-domain-schemas.mjs'
import { seedLearningNavAuthority } from './domainSchemaReplay.testSupport'

const WORKER_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')
const DOMAINS = ['core', 'market', 'learning', 'ops', 'execution', 'paper', 'research'] as const

function runParityCli(args: string[], cwd = WORKER_ROOT) {
  return spawnSync(process.execPath, ['scripts/build-domain-schemas.mjs', ...args], {
    cwd,
    encoding: 'utf8',
  })
}

function copyDomainFixture(domain: (typeof DOMAINS)[number]): string {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), `domain-schema-parity-${domain}-`))
  fs.mkdirSync(path.join(tmpRoot, 'scripts'), { recursive: true })
  fs.mkdirSync(path.join(tmpRoot, 'domain-schemas'), { recursive: true })
  fs.mkdirSync(path.join(tmpRoot, 'domain-migrations'), { recursive: true })
  fs.mkdirSync(path.join(tmpRoot, 'src/lib'), { recursive: true })
  fs.copyFileSync(
    path.join(WORKER_ROOT, 'scripts/build-domain-schemas.mjs'),
    path.join(tmpRoot, 'scripts/build-domain-schemas.mjs'),
  )
  fs.copyFileSync(
    path.join(WORKER_ROOT, `domain-schemas/${domain}.sql`),
    path.join(tmpRoot, `domain-schemas/${domain}.sql`),
  )
  fs.cpSync(
    path.join(WORKER_ROOT, `domain-migrations/${domain}`),
    path.join(tmpRoot, `domain-migrations/${domain}`),
    { recursive: true },
  )
  fs.copyFileSync(
    path.join(WORKER_ROOT, 'src/lib/dataDomainControlRevision.ts'),
    path.join(tmpRoot, 'src/lib/dataDomainControlRevision.ts'),
  )
  fs.copyFileSync(
    path.join(WORKER_ROOT, 'src/lib/dataDomainShadowManifest.ts'),
    path.join(tmpRoot, 'src/lib/dataDomainShadowManifest.ts'),
  )
  return tmpRoot
}

for (const domain of DOMAINS) {
  test(`domain-schemas/${domain}.sql matches domain-migrations/${domain} replay`, () => {
    const result = runParityCli(['--check', '--domain', domain])
    assert.equal(
      result.status,
      0,
      `parity check failed for ${domain}\nstdout:\n${result.stdout}\nstderr:\n${result.stderr}`,
    )
  })
}

test('Card #622 D4: known-drift manifest is deleted and full --check passes across all 7 domains', () => {
  assert.equal(
    fs.existsSync(path.join(WORKER_ROOT, 'scripts/domain-schema-known-drift.json')),
    false,
    'domain-schema-known-drift.json must be removed after full regeneration',
  )
  const res = runParityCli(['--check'])
  assert.equal(res.status, 0, `full --check failed\nstdout:\n${res.stdout}\nstderr:\n${res.stderr}`)
  for (const domain of DOMAINS) {
    assert.match(res.stdout, new RegExp(`^${domain}: ok \\(missing=0 extra=0 drift=0\\)`, 'm'))
  }
})

test('Card #622 W6: learning.sql includes data_domain_control_revisions + 12 triggers loaded directly from dataDomainControlRevision.ts', (t) => {
  const stmts = loadLearningControlRevisionTriggers(WORKER_ROOT)
  assert.equal(stmts.length, 12, 'expected 12 revision triggers from dataDomainControlRevision.ts:47')

  const learningSql = fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/learning.sql'), 'utf8')
  const db = new DatabaseSync(':memory:')
  t.after(() => db.close())
  db.exec(learningSql)

  const revTable = db
    .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name='data_domain_control_revisions'")
    .get() as { name: string } | undefined
  assert.equal(revTable?.name, 'data_domain_control_revisions')

  const triggers = db
    .prepare(
      "SELECT name FROM sqlite_master WHERE type='trigger' AND name LIKE 'trg_%_revision_%' AND name NOT LIKE 'trg_active8_%' ORDER BY name",
    )
    .all() as Array<{ name: string }>
  assert.equal(triggers.length, 12)

  // Prove the generator actually reads dataDomainControlRevision.ts (not a hardcoded copy):
  // mutating a temp copy of dataDomainControlRevision.ts changes loadLearningControlRevisionTriggers(tmpRoot).
  const tmpRoot = copyDomainFixture('learning')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const tsPath = path.join(tmpRoot, 'src/lib/dataDomainControlRevision.ts')
  const origTs = fs.readFileSync(tsPath, 'utf8')
  fs.writeFileSync(
    tsPath,
    origTs.replace('`trg_${table}_revision_${operation}`', '`trg_${table}_revision_probe_${operation}`'),
    'utf8',
  )
  const mutatedStmts = loadLearningControlRevisionTriggers(tmpRoot, { bypassCache: true })
  assert.equal(mutatedStmts.length, 12)
  assert.ok(
    mutatedStmts.every((s: string) => s.includes('_revision_probe_')),
    'generator must execute dataDomainControlRevision.ts directly rather than duplicating SQL',
  )
})

test('Card #622 mutation 4.2(a): hand-editing a CHECK constraint fails --check', (t) => {
  const tmpRoot = copyDomainFixture('paper')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/paper.sql')
  const original = fs.readFileSync(schemaPath, 'utf8')
  const mutated = original.replace("CHECK(side IN ('buy', 'sell'))", "CHECK(side IN ('buy', 'sell', 'tampered'))")
  assert.notEqual(mutated, original, 'expected side CHECK in paper.sql')
  fs.writeFileSync(schemaPath, mutated, 'utf8')

  const res = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  const out = `${res.stdout}\n${res.stderr}`
  assert.notEqual(res.status, 0, `expected --check to fail on CHECK mutation\n${out}`)
  assert.match(out, /\[drift\]/)
  assert.match(out, /categories=.*check/)
})

test('Card #622 mutation 4.2(b): removing a table-level UNIQUE constraint fails --check', (t) => {
  const tmpRoot = copyDomainFixture('market')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/market.sql')
  const original = fs.readFileSync(schemaPath, 'utf8')
  const mutated = original.replace(/,\n\s*UNIQUE\(stock_id, date\)/, '')
  assert.notEqual(mutated, original, 'expected UNIQUE(stock_id, date) in market.sql')
  fs.writeFileSync(schemaPath, mutated, 'utf8')

  const res = runParityCli(['--check', '--domain', 'market', '--root', tmpRoot], tmpRoot)
  const out = `${res.stdout}\n${res.stderr}`
  assert.notEqual(res.status, 0, `expected --check to fail on UNIQUE removal\n${out}`)
  assert.match(out, /\[drift\]/)
  assert.match(out, /categories=.*unique_or_pk/)
})

test('Card #622 mutation 4.2(c): removing a FOREIGN KEY constraint fails --check', (t) => {
  const tmpRoot = copyDomainFixture('paper')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/paper.sql')
  const original = fs.readFileSync(schemaPath, 'utf8')
  const mutated = original.replace(' REFERENCES paper_accounts(id)', '')
  assert.notEqual(mutated, original, 'expected REFERENCES paper_accounts(id) in paper.sql')
  fs.writeFileSync(schemaPath, mutated, 'utf8')

  const res = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  const out = `${res.stdout}\n${res.stderr}`
  assert.notEqual(res.status, 0, `expected --check to fail on FK removal\n${out}`)
  assert.match(out, /\[drift\]/)
  assert.match(out, /categories=.*foreign_key/)
})

test('Card #622 mutation 4.2(d): stripping WHERE from partial unique index fails --check', (t) => {
  const tmpRoot = copyDomainFixture('paper')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/paper.sql')
  const original = fs.readFileSync(schemaPath, 'utf8')
  const mutated = original.replace(/\s*WHERE\s+instr\(intent_key,\s*':l4:'\)\s*=\s*0/i, '')
  assert.notEqual(mutated, original, 'expected partial index WHERE clause in paper.sql')
  fs.writeFileSync(schemaPath, mutated, 'utf8')

  const res = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  const out = `${res.stdout}\n${res.stderr}`
  assert.notEqual(res.status, 0, `expected --check to fail on partial WHERE removal\n${out}`)
  assert.match(out, /\[drift\]/)
  assert.match(out, /idx_paper_order_intents_unique/)
})

test('Card #622 mutation 4.2(e): unsynced migration CREATE TABLE fails --check and write mode fixes it', (t) => {
  const tmpRoot = copyDomainFixture('ops')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/ops/9999_probe.sql'),
    'CREATE TABLE IF NOT EXISTS parity_probe_v1 (id INTEGER PRIMARY KEY);\n',
    'utf8',
  )
  const before = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  const beforeOut = `${before.stdout}\n${before.stderr}`
  assert.notEqual(before.status, 0, `expected --check to fail on unsynced table\n${beforeOut}`)
  assert.match(beforeOut, /\[missing\]/)
  assert.match(beforeOut, /parity_probe_v1/)

  const sync = runParityCli(['--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(sync.status, 0, `write mode failed\n${sync.stdout}\n${sync.stderr}`)
  const after = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(after.status, 0, `--check failed after sync\n${after.stdout}\n${after.stderr}`)
})

test('Card #622 mutation 4.2(f): unsynced migration ALTER TABLE ADD COLUMN fails --check and write mode fixes it', (t) => {
  const tmpRoot = copyDomainFixture('ops')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/ops/9999_alter_probe.sql'),
    'ALTER TABLE todo_cards ADD COLUMN parity_probe TEXT;\n',
    'utf8',
  )
  const before = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  const beforeOut = `${before.stdout}\n${before.stderr}`
  assert.notEqual(before.status, 0, `expected --check to fail on ALTER ADD COLUMN\n${beforeOut}`)
  assert.match(beforeOut, /\[drift\]/)
  assert.match(beforeOut, /todo_cards/)

  const sync = runParityCli(['--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(sync.status, 0, sync.stderr || sync.stdout)
  const after = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(after.status, 0, after.stderr || after.stdout)
})

test('Card #622 mutation 4.2(g): unsynced migration DROP INDEX fails --check and write mode fixes it', (t) => {
  const tmpRoot = copyDomainFixture('paper')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/paper/9999_drop_index_probe.sql'),
    'DROP INDEX idx_p5_rearms_account;\n',
    'utf8',
  )
  const before = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  const beforeOut = `${before.stdout}\n${before.stderr}`
  assert.notEqual(before.status, 0, `expected --check to fail on DROP INDEX\n${beforeOut}`)
  assert.match(beforeOut, /\[extra\]/)
  assert.match(beforeOut, /idx_p5_rearms_account/)

  const sync = runParityCli(['--domain', 'paper', '--root', tmpRoot], tmpRoot)
  assert.equal(sync.status, 0, sync.stderr || sync.stdout)
  const after = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  assert.equal(after.status, 0, after.stderr || after.stdout)
  assert.doesNotMatch(fs.readFileSync(path.join(tmpRoot, 'domain-schemas/paper.sql'), 'utf8'), /idx_p5_rearms_account/)
})

test('Card #622 D5: --report accepts wrangler --json snapshot offline and compares all three sides', (t) => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'domain-schema-report-'))
  t.after(() => fs.rmSync(tmpDir, { recursive: true, force: true }))
  const replayDb: DatabaseSync = replayDomainMigrations(WORKER_ROOT, 'execution')
  t.after(() => replayDb.close())
  const masterRows = replayDb
    .prepare("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type IN ('table','index','trigger','view') AND sql IS NOT NULL")
    .all()
  const snapPath = path.join(tmpDir, 'exec.master.json')
  fs.writeFileSync(snapPath, JSON.stringify([{ results: masterRows }], null, 2), 'utf8')

  const report = buildThreeWayReport(WORKER_ROOT, 'execution', snapPath)
  assert.equal(report.replay_vs_schema.clean, true)
  assert.equal(report.replay_vs_prod?.clean, true)
  assert.equal(report.schema_vs_prod?.clean, true)

  const cli = runParityCli(['--report', '--domain', 'execution', '--prod-snapshot', snapPath, '--out-dir', tmpDir])
  assert.equal(cli.status, 0, cli.stderr || cli.stdout)
  assert.ok(fs.existsSync(path.join(tmpDir, 'execution.report.json')))
  assert.ok(fs.existsSync(path.join(tmpDir, 'execution.report.md')))
})

test('behavioral parity (a): opb_arm_prior_refresh is retained in learning schema without modifying immutable 0001 baseline', (t) => {
  const baseline = fs.readFileSync(
    path.join(WORKER_ROOT, 'domain-migrations/learning/0001_learning_baseline.sql'),
    'utf8',
  )
  assert.ok(!baseline.includes("'opb_arm_prior_refresh'"), '0001 baseline must remain immutable')

  const replayDb: DatabaseSync = replayDomainMigrations(WORKER_ROOT, 'learning')
  const schemaDb = new DatabaseSync(':memory:')
  t.after(() => {
    replayDb.close()
    schemaDb.close()
  })
  schemaDb.exec(fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/learning.sql'), 'utf8'))

  for (const [label, db] of [
    ['replay', replayDb],
    ['schema', schemaDb],
  ] as const) {
    const row = db
      .prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name='model_artifact_registry'")
      .get() as { sql: string } | undefined
    assert.ok(row?.sql, `${label}: model_artifact_registry missing`)
    assert.equal(row.sql.match(/'opb_arm_prior_refresh'/g)?.length, 1, `${label}: opb_arm_prior_refresh enum missing`)
    db.prepare(
      'INSERT INTO model_artifact_registry (artifact_id,model_name,version,candidate_type,state) VALUES (?,?,?,?,?)',
    ).run('opb-parity-probe', 'opb_arm_prior', 'v1', 'opb_arm_prior_refresh', 'offline_passed')
    assert.throws(
      () =>
        db
          .prepare(
            'INSERT INTO model_artifact_registry (artifact_id,model_name,version,candidate_type,state) VALUES (?,?,?,?,?)',
          )
          .run('opb-parity-bad', 'opb_arm_prior', 'v1', 'invented_candidate_type', 'offline_passed'),
      /CHECK constraint/,
      `${label}: invalid candidate_type should fail CHECK constraint`,
    )
  }

  const tmpRoot = copyDomainFixture('learning')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const beforeSchema = fs.readFileSync(path.join(tmpRoot, 'domain-schemas/learning.sql'), 'utf8')
  const writeRes = runParityCli(['--domain', 'learning', '--root', tmpRoot], tmpRoot)
  assert.equal(writeRes.status, 0, writeRes.stderr || writeRes.stdout)
  assert.equal(fs.readFileSync(path.join(tmpRoot, 'domain-schemas/learning.sql'), 'utf8'), beforeSchema)
  assert.equal(
    fs.readFileSync(path.join(tmpRoot, 'domain-migrations/learning/0001_learning_baseline.sql'), 'utf8'),
    baseline,
  )
})

test('behavioral parity (b): strategy_route_calibration_head_v1 final state after replay matches domain-schemas/learning.sql', (t) => {
  const replayDb: DatabaseSync = replayDomainMigrations(WORKER_ROOT, 'learning')
  const schemaDb = new DatabaseSync(':memory:')
  t.after(() => {
    replayDb.close()
    schemaDb.close()
  })
  schemaDb.exec(fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/learning.sql'), 'utf8'))
  seedLearningNavAuthority(schemaDb)

  const replayCols = replayDb.prepare("PRAGMA table_xinfo('strategy_route_calibration_head_v1')").all()
  const schemaCols = schemaDb.prepare("PRAGMA table_xinfo('strategy_route_calibration_head_v1')").all()
  assert.deepEqual(schemaCols, replayCols)
  const routeFloorCol = schemaCols.find((c) => c.name === 'route_floor')
  assert.equal(routeFloorCol?.notnull, 0, 'route_floor must be nullable after learning/0046')

  for (const [label, db] of [
    ['replay', replayDb],
    ['schema', schemaDb],
  ] as const) {
    const ddl = (
      db
        .prepare("SELECT sql FROM sqlite_master WHERE type='table' AND name='strategy_route_calibration_head_v1'")
        .get() as { sql: string }
    ).sql
    assert.ok(
      ddl.includes("CHECK(route_floor IS NOT NULL OR artifact_version='strategy-route-nav-adoption-v1')"),
      `${label}: missing NAV adoption route_floor CHECK constraint`,
    )
    assert.ok(!ddl.includes('route_floor REAL NOT NULL'), `${label}: legacy NOT NULL must not remain`)

    db.exec('PRAGMA foreign_keys=ON')
    db.exec(`INSERT INTO strategy_route_calibration_runs_v1 (
      run_id, artifact_version, as_of_date, status, candidate_route_version,
      sample_count, date_count, gate_json
    ) VALUES ('run-probe', 'strategy-route-nav-adoption-v1', '2026-12-10', 'pass', 'v1', 1, 1, '{}')`)
    db.prepare(
      `INSERT INTO strategy_route_calibration_head_v1
       (singleton_id, run_id, artifact_version, candidate_route_version, route_floor)
       VALUES (1, 'run-probe', 'strategy-route-nav-adoption-v1', 'v1', NULL)`,
    ).run()
    db.exec('DELETE FROM strategy_route_calibration_head_v1')
    assert.throws(
      () =>
        db
          .prepare(
            `INSERT INTO strategy_route_calibration_head_v1
             (singleton_id, run_id, artifact_version, candidate_route_version, route_floor)
             VALUES (1, 'run-probe', 'non-nav-version', 'v1', NULL)`,
          )
          .run(),
      /strategy_route_nav_only_publication/,
      `${label}: NAV-only trigger should guard non-NAV publication`,
    )
    db.exec('DROP TRIGGER strategy_route_nav_only_head_insert_v1')
    assert.throws(
      () =>
        db
          .prepare(
            `INSERT INTO strategy_route_calibration_head_v1
             (singleton_id, run_id, artifact_version, candidate_route_version, route_floor)
             VALUES (1, 'run-probe', 'non-nav-version', 'v1', NULL)`,
          )
          .run(),
      /CHECK constraint/,
      `${label}: NULL route_floor must be rejected for non-NAV artifact_version`,
    )
  }
})

test('behavioral parity (c): migration comments, UNIQUE indexes, and CASE triggers sync cleanly and stay idempotent', (t) => {
  const tmpRoot = copyDomainFixture('ops')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const probePath = path.join(tmpRoot, 'domain-migrations/ops/9999_comments_unique_trigger_probe.sql')
  const probeSql = [
    "-- Leading comment with quotes 'don't', semicolon ;, and keywords BEGIN CASE END",
    '/* Block comment with ; and CREATE TABLE fake_ignored (id INT); */',
    'CREATE TABLE parity_comment_probe_v1 (id INTEGER PRIMARY KEY, code TEXT NOT NULL, flag INTEGER NOT NULL DEFAULT 0);',
    '-- Comment before UNIQUE index',
    'CREATE UNIQUE INDEX idx_parity_comment_probe_code ON parity_comment_probe_v1(code);',
    'CREATE INDEX idx_parity_comment_probe_flag ON parity_comment_probe_v1(flag);',
    '-- One-line trigger with CASE ... END body',
    'CREATE TRIGGER trg_parity_comment_probe_guard BEFORE INSERT ON parity_comment_probe_v1 WHEN CASE WHEN NEW.flag < 0 THEN 1 ELSE 0 END = 1 BEGIN SELECT RAISE(ABORT, \'neg_flag\'); END;',
    '',
  ].join('\n')
  fs.writeFileSync(probePath, probeSql, 'utf8')

  const sync1 = runParityCli(['--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(sync1.status, 0, sync1.stderr || sync1.stdout)
  const syncedOnce = fs.readFileSync(path.join(tmpRoot, 'domain-schemas/ops.sql'), 'utf8')
  assert.ok(syncedOnce.includes('CREATE TABLE IF NOT EXISTS parity_comment_probe_v1'))
  assert.ok(syncedOnce.includes('CREATE UNIQUE INDEX IF NOT EXISTS idx_parity_comment_probe_code'))
  assert.ok(syncedOnce.includes('CREATE INDEX IF NOT EXISTS idx_parity_comment_probe_flag'))
  assert.ok(syncedOnce.includes('CREATE TRIGGER IF NOT EXISTS trg_parity_comment_probe_guard'))
  assert.equal(fs.readFileSync(probePath, 'utf8'), probeSql, 'generator must not modify migration files')

  const check1 = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(check1.status, 0, check1.stderr || check1.stdout)

  fs.writeFileSync(probePath, `-- Updated comment text only; still ignored!\n${probeSql}`, 'utf8')
  const checkAfterCommentEdit = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(checkAfterCommentEdit.status, 0, checkAfterCommentEdit.stderr || checkAfterCommentEdit.stdout)

  const sync2 = runParityCli(['--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(sync2.status, 0, sync2.stderr || sync2.stdout)
  assert.equal(fs.readFileSync(path.join(tmpRoot, 'domain-schemas/ops.sql'), 'utf8'), syncedOnce)
})

test('behavioral parity (d): immutable paired NAV tables/triggers and ops debate budget survive generator idempotently', (t) => {
  const opsSchema = fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/ops.sql'), 'utf8')
  assert.ok(opsSchema.includes('CREATE TABLE IF NOT EXISTS workers_ai_debate_budget_v1'))
  assert.ok(opsSchema.includes('CREATE TABLE IF NOT EXISTS workers_ai_debate_days_v2'))
  assert.ok(opsSchema.includes('CREATE TABLE IF NOT EXISTS workers_ai_debate_calls_v2'))
  assert.ok(opsSchema.includes('CREATE VIEW IF NOT EXISTS workers_ai_debate_balances_v2'))

  // Card #756 (PR-C): retired debate tables and their indexes must be absent from paper/research snapshots.
  const paperSchema = fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/paper.sql'), 'utf8')
  assert.ok(!/\bdebate_memory\b/i.test(paperSchema), 'paper.sql must not define debate_memory')
  assert.ok(!/\bidx_debate_memory_sym_date\b/i.test(paperSchema), 'paper.sql must not define idx_debate_memory_sym_date')
  assert.ok(!/\bidx_debate_memory_date\b/i.test(paperSchema), 'paper.sql must not define idx_debate_memory_date')
  const researchSchema = fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/research.sql'), 'utf8')
  assert.ok(!/\bdebate_ab_log\b/i.test(researchSchema), 'research.sql must not define debate_ab_log')
  assert.ok(!/\bidx_debate_ab_date\b/i.test(researchSchema), 'research.sql must not define idx_debate_ab_date')
  assert.ok(!/\bidx_debate_ab_model\b/i.test(researchSchema), 'research.sql must not define idx_debate_ab_model')
  assert.ok(!/\bidx_debate_ab_symbol\b/i.test(researchSchema), 'research.sql must not define idx_debate_ab_symbol')

  const replayDb: DatabaseSync = replayDomainMigrations(WORKER_ROOT, 'learning')
  const schemaDb = new DatabaseSync(':memory:')
  t.after(() => {
    replayDb.close()
    schemaDb.close()
  })
  const learningSchema = fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/learning.sql'), 'utf8')
  schemaDb.exec(learningSchema)

  const requiredTriggers = [
    'paired_nav_cold_objects_v1_no_replace',
    'paired_nav_orphan_retired_no_manifest',
    'paired_nav_parts_retired_no_insert',
    'paired_nav_lifecycle_no_replace_v1',
    'paired_native_prestart_no_replace_v1',
    'paired_nav_journal_no_replace_v1',
    'paired_nav_unobserved_no_replace_v1',
    'strategy_atomic_nav_adoptions_no_update_v1',
    'strategy_atomic_nav_adoptions_no_delete_v1',
    'strategy_atomic_nav_adoptions_no_replace_v1',
    'strategy_replacement_authority_no_update_v1',
    'strategy_route_nav_only_head_insert_v1',
    'strategy_route_nav_only_head_update_v1',
    'strategy_marginal_edge_nav_only_head_insert_v1',
    'strategy_marginal_edge_nav_only_head_update_v1',
  ]
  for (const triggerName of requiredTriggers) {
    const replayRow = replayDb
      .prepare("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?")
      .get(triggerName) as { sql: string } | undefined
    const schemaRow = schemaDb
      .prepare("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?")
      .get(triggerName) as { sql: string } | undefined
    assert.ok(replayRow?.sql, `replay missing trigger ${triggerName}`)
    assert.ok(schemaRow?.sql, `learning.sql missing trigger ${triggerName}`)
    assert.equal(normalizeSql(schemaRow.sql), normalizeSql(replayRow.sql), `trigger SQL mismatch: ${triggerName}`)
  }

  const atomicReplay = replayDb
    .prepare("PRAGMA table_xinfo('strategy_atomic_nav_adoptions_v1')")
    .all()
  const atomicSchema = schemaDb
    .prepare("PRAGMA table_xinfo('strategy_atomic_nav_adoptions_v1')")
    .all()
  assert.deepEqual(atomicSchema, atomicReplay)

  for (const domain of ['learning', 'ops'] as const) {
    const tmpRoot = copyDomainFixture(domain)
    t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
    const before = fs.readFileSync(path.join(tmpRoot, `domain-schemas/${domain}.sql`), 'utf8')
    const run1 = runParityCli(['--domain', domain, '--root', tmpRoot], tmpRoot)
    assert.equal(run1.status, 0, run1.stderr || run1.stdout)
    const run2 = runParityCli(['--domain', domain, '--root', tmpRoot], tmpRoot)
    assert.equal(run2.status, 0, run2.stderr || run2.stdout)
    assert.equal(fs.readFileSync(path.join(tmpRoot, `domain-schemas/${domain}.sql`), 'utf8'), before)
  }
})

test('behavioral parity (F4): legacy schema.sql preserves 0047 atomic NAV DDL and learning.sql matches replay semantically', (t) => {
  const atomicSql = (text: string) =>
    text
      .replace(/\r\n/g, '\n')
      .match(
        /CREATE TABLE IF NOT EXISTS strategy_atomic_nav_adoptions_v1 \([\s\S]*?\n\);|CREATE TRIGGER IF NOT EXISTS strategy_atomic_nav_adoptions_[\s\S]*?END;/g,
      )
  const atomicMigration = fs.readFileSync(
    path.join(WORKER_ROOT, 'domain-migrations/learning/0047_atomic_nav_adoption.sql'),
    'utf8',
  )
  const expected = atomicSql(atomicMigration)
  assert.ok(expected && expected.length === 4, 'expected 1 table + 3 triggers in 0047_atomic_nav_adoption.sql')
  const actualLegacy = atomicSql(fs.readFileSync(path.join(WORKER_ROOT, 'schema.sql'), 'utf8'))
  assert.deepEqual(actualLegacy, expected, 'schema.sql: atomic NAV DDL drifted from 0047_atomic_nav_adoption.sql')

  const schemaDb = new DatabaseSync(':memory:')
  const replayDb: DatabaseSync = replayDomainMigrations(WORKER_ROOT, 'learning')
  t.after(() => {
    schemaDb.close()
    replayDb.close()
  })
  schemaDb.exec(fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/learning.sql'), 'utf8'))
  assert.deepEqual(
    schemaDb.prepare("PRAGMA table_xinfo('strategy_atomic_nav_adoptions_v1')").all(),
    replayDb.prepare("PRAGMA table_xinfo('strategy_atomic_nav_adoptions_v1')").all(),
  )
  for (const trg of [
    'strategy_atomic_nav_adoptions_no_update_v1',
    'strategy_atomic_nav_adoptions_no_delete_v1',
    'strategy_atomic_nav_adoptions_no_replace_v1',
  ]) {
    const a = schemaDb.prepare("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?").get(trg) as { sql: string }
    const b = replayDb.prepare("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?").get(trg) as { sql: string }
    assert.equal(normalizeSql(a.sql), normalizeSql(b.sql))
  }
})

test('Card #622 S1 mutation M1: stripping AUTOINCREMENT from paper.sql table fails --check with table_options', (t) => {
  const tmpRoot = copyDomainFixture('paper')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/paper.sql')
  const original = fs.readFileSync(schemaPath, 'utf8')
  const mutated = original.replace(
    /(CREATE TABLE IF NOT EXISTS paper_accounts \([\s\S]*?INTEGER PRIMARY KEY)\s+AUTOINCREMENT/,
    '$1',
  )
  assert.notEqual(mutated, original, 'expected paper_accounts AUTOINCREMENT in paper.sql')
  fs.writeFileSync(schemaPath, mutated, 'utf8')

  const res = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  const out = `${res.stdout}\n${res.stderr}`
  assert.notEqual(res.status, 0, `expected --check to fail on AUTOINCREMENT removal\n${out}`)
  assert.match(out, /\[drift\]/)
  assert.match(out, /paper_accounts/)
  assert.match(out, /categories=.*table_options/)
})

test('Card #622 S1 mutation M2: stripping WITHOUT ROWID from ops.sql table fails --check with table_options', (t) => {
  const tmpRoot = copyDomainFixture('ops')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/ops.sql')
  const original = fs.readFileSync(schemaPath, 'utf8')
  const mutated = original.replace(
    /(CREATE TABLE IF NOT EXISTS ops_chain_stage_state_v1 \([\s\S]*?\))\s+WITHOUT\s+ROWID;/i,
    '$1;',
  )
  assert.notEqual(mutated, original, 'expected ops_chain_stage_state_v1 WITHOUT ROWID in ops.sql')
  fs.writeFileSync(schemaPath, mutated, 'utf8')

  const res = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  const out = `${res.stdout}\n${res.stderr}`
  assert.notEqual(res.status, 0, `expected --check to fail on WITHOUT ROWID removal\n${out}`)
  assert.match(out, /\[drift\]/)
  assert.match(out, /ops_chain_stage_state_v1/)
  assert.match(out, /categories=.*table_options/)
})

test('Card #622 S1 mutation M3: stripping STRICT from a STRICT table fails --check with table_options', (t) => {
  const tmpRoot = copyDomainFixture('ops')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/ops/9999_strict_probe.sql'),
    'CREATE TABLE IF NOT EXISTS parity_strict_probe_v1 (id INTEGER PRIMARY KEY, label TEXT NOT NULL) STRICT;\n',
    'utf8',
  )
  const sync = runParityCli(['--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(sync.status, 0, sync.stderr || sync.stdout)

  const schemaPath = path.join(tmpRoot, 'domain-schemas/ops.sql')
  const synced = fs.readFileSync(schemaPath, 'utf8')
  const mutated = synced.replace(
    /(CREATE TABLE IF NOT EXISTS parity_strict_probe_v1 \([\s\S]*?\))\s+STRICT;/i,
    '$1;',
  )
  assert.notEqual(mutated, synced, 'expected STRICT option in generated ops.sql')
  fs.writeFileSync(schemaPath, mutated, 'utf8')

  const res = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  const out = `${res.stdout}\n${res.stderr}`
  assert.notEqual(res.status, 0, `expected --check to fail on STRICT removal\n${out}`)
  assert.match(out, /\[drift\]/)
  assert.match(out, /parity_strict_probe_v1/)
  assert.match(out, /categories=.*table_options/)
})

test('Card #622 S1: extractTableOptions ignores comments, string literals, and column names', () => {
  assert.deepEqual(
    extractTableOptions(`
      CREATE TABLE foo (
        -- AUTOINCREMENT WITHOUT ROWID STRICT
        id INTEGER PRIMARY KEY /* AUTOINCREMENT */,
        [autoincrement] INT,
        \`AUTOINCREMENT\` INT,
        "autoincrement" INT,
        a INT CHECK (a > 0),
        strict TEXT DEFAULT 'WITHOUT ROWID AUTOINCREMENT',
        /* STRICT */ note TEXT
      );
    `),
    { autoincrement: false, without_rowid: false, strict: false },
  )
  assert.deepEqual(
    extractTableOptions('CREATE TABLE bar (id INTEGER PRIMARY KEY AUTOINCREMENT, k TEXT) STRICT, WITHOUT ROWID;'),
    { autoincrement: true, without_rowid: true, strict: true },
  )
  // Kills MU14 (multiline/tab whitespace between WITHOUT and ROWID) & MU15 (lowercase strict)
  assert.deepEqual(
    extractTableOptions('CREATE TABLE baz (id INT PRIMARY KEY) \n  without\n\t rowid, strict;'),
    { autoincrement: false, without_rowid: true, strict: true },
  )
  // Kills MU13 (lastIndexOf vs indexOf when an earlier ')' precedes a `strict` column name)
  assert.deepEqual(
    extractTableOptions('CREATE TABLE qux (a INT CHECK (a > 0), strict TEXT);'),
    { autoincrement: false, without_rowid: false, strict: false },
  )
})
