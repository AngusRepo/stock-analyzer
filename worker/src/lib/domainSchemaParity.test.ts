import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { normalizeSql, replayDomainMigrations } from '../../scripts/build-domain-schemas.mjs'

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
  fs.copyFileSync(
    path.join(WORKER_ROOT, 'scripts/build-domain-schemas.mjs'),
    path.join(tmpRoot, 'scripts/build-domain-schemas.mjs'),
  )
  fs.copyFileSync(
    path.join(WORKER_ROOT, 'scripts/domain-schema-known-drift.json'),
    path.join(tmpRoot, 'scripts/domain-schema-known-drift.json'),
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

test('parity self-test (a): unsynced migration creating a table fails --check with table name', (t) => {
  const tmpRoot = copyDomainFixture('ops')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/ops/9999_probe.sql'),
    'CREATE TABLE IF NOT EXISTS parity_probe_v1 (id INTEGER PRIMARY KEY);\n',
    'utf8',
  )
  const result = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  const output = `${result.stdout}\n${result.stderr}`
  assert.notEqual(result.status, 0, `expected --check to fail on unsynced table\n${output}`)
  assert.match(output, /\[missing\]/)
  assert.match(output, /parity_probe_v1/)
})

test('parity self-test (b): unsynced migration altering an existing table fails --check with drift', (t) => {
  const tmpRoot = copyDomainFixture('ops')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/ops/9999_probe.sql'),
    'ALTER TABLE todo_cards ADD COLUMN parity_probe TEXT;\n',
    'utf8',
  )
  const result = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  const output = `${result.stdout}\n${result.stderr}`
  assert.notEqual(result.status, 0, `expected --check to fail on table column drift\n${output}`)
  assert.match(output, /\[drift\]/)
  assert.match(output, /todo_cards/)
})

test('parity self-test (c): deleting a synced index from domain-schemas fails --check with missing', (t) => {
  const tmpRoot = copyDomainFixture('paper')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/paper.sql')
  const original = fs.readFileSync(schemaPath, 'utf8')
  const mutated = original.replace(
    /CREATE INDEX IF NOT EXISTS idx_paper_kelly_calibration_runs_date[\s\S]*?;\n?/,
    '',
  )
  assert.notEqual(mutated, original, 'expected idx_paper_kelly_calibration_runs_date to exist in paper.sql')
  fs.writeFileSync(schemaPath, mutated, 'utf8')

  const result = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  const output = `${result.stdout}\n${result.stderr}`
  assert.notEqual(result.status, 0, `expected --check to fail when index is removed\n${output}`)
  assert.match(output, /\[missing\]/)
  assert.match(output, /idx_paper_kelly_calibration_runs_date/)
})

test('parity self-test (d): adding an unmigrated table to domain-schemas fails --check with extra', (t) => {
  const tmpRoot = copyDomainFixture('research')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/research.sql')
  fs.appendFileSync(
    schemaPath,
    '\nCREATE TABLE IF NOT EXISTS research_manual_extra_probe_v1 (id INTEGER PRIMARY KEY);\n',
    'utf8',
  )
  const result = runParityCli(['--check', '--domain', 'research', '--root', tmpRoot], tmpRoot)
  const output = `${result.stdout}\n${result.stderr}`
  assert.notEqual(result.status, 0, `expected --check to fail on extra table\n${output}`)
  assert.match(output, /\[extra\]/)
  assert.match(output, /research_manual_extra_probe_v1/)
})

test('parity self-test (e): known-drift ratchet rejects unregistered, mismatched, and stale entries', (t) => {
  const tmpRoot = copyDomainFixture('market')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const driftPath = path.join(tmpRoot, 'scripts/domain-schema-known-drift.json')
  const originalDrift = JSON.parse(fs.readFileSync(driftPath, 'utf8'))

  // (e1) Removing market:table:sector_flow makes it an unregistered drift.
  const withoutSectorFlow = structuredClone(originalDrift)
  assert.ok('market:table:sector_flow' in withoutSectorFlow)
  delete withoutSectorFlow['market:table:sector_flow']
  fs.writeFileSync(driftPath, JSON.stringify(withoutSectorFlow, null, 2) + '\n', 'utf8')
  const resMissingEntry = runParityCli(['--check', '--domain', 'market', '--root', tmpRoot], tmpRoot)
  const outMissingEntry = `${resMissingEntry.stdout}\n${resMissingEntry.stderr}`
  assert.notEqual(resMissingEntry.status, 0, `expected unregistered drift failure\n${outMissingEntry}`)
  assert.match(outMissingEntry, /\[drift\]/)
  assert.match(outMissingEntry, /sector_flow/)

  // (e2) Mutating a fingerprint fails with fingerprint mismatch.
  const wrongFingerprint = structuredClone(originalDrift)
  assert.ok('market:table:stock_prices' in wrongFingerprint)
  wrongFingerprint['market:table:stock_prices'].fingerprint.columns_missing_in_schema = []
  fs.writeFileSync(driftPath, JSON.stringify(wrongFingerprint, null, 2) + '\n', 'utf8')
  const resMismatch = runParityCli(['--check', '--domain', 'market', '--root', tmpRoot], tmpRoot)
  const outMismatch = `${resMismatch.stdout}\n${resMismatch.stderr}`
  assert.notEqual(resMismatch.status, 0, `expected fingerprint mismatch failure\n${outMismatch}`)
  assert.match(outMismatch, /\[drift-fingerprint-mismatch\]/)
  assert.match(outMismatch, /stock_prices/)

  // (e3) Adding an entry for a clean table fails as stale known-drift.
  const withStale = structuredClone(originalDrift)
  withStale['market:table:market_trading_sessions'] = {
    reason: 'synthetic stale probe',
    followup: 'HC-D4 stage 2',
    fingerprint: { kind: 'table' },
  }
  fs.writeFileSync(driftPath, JSON.stringify(withStale, null, 2) + '\n', 'utf8')
  const resStale = runParityCli(['--check', '--domain', 'market', '--root', tmpRoot], tmpRoot)
  const outStale = `${resStale.stdout}\n${resStale.stderr}`
  assert.notEqual(resStale.status, 0, `expected stale known-drift failure\n${outStale}`)
  assert.match(outStale, /\[stale-known-drift\]/)
  assert.match(outStale, /market_trading_sessions/)
})

test('parity self-test (3.3): write mode syncs an additive migration and subsequent --check passes', (t) => {
  const tmpRoot = copyDomainFixture('ops')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/ops/9999_probe.sql'),
    'CREATE TABLE IF NOT EXISTS parity_probe_v1 (id INTEGER PRIMARY KEY);\n',
    'utf8',
  )
  const before = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.notEqual(before.status, 0, 'expected --check to fail before write')

  const sync = runParityCli(['--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(sync.status, 0, `write mode failed\nstdout:\n${sync.stdout}\nstderr:\n${sync.stderr}`)

  const after = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(after.status, 0, `--check failed after sync\nstdout:\n${after.stdout}\nstderr:\n${after.stderr}`)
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
    // Migration 0052 seeds strategy_replacement_authority_v1 so its BEFORE INSERT trigger fires first in both DBs.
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

  // Editing only comments in the migration must not affect parity.
  fs.writeFileSync(probePath, `-- Updated comment text only; still ignored!\n${probeSql}`, 'utf8')
  const checkAfterCommentEdit = runParityCli(['--check', '--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(checkAfterCommentEdit.status, 0, checkAfterCommentEdit.stderr || checkAfterCommentEdit.stdout)

  // Second write run must be byte-for-byte idempotent.
  const sync2 = runParityCli(['--domain', 'ops', '--root', tmpRoot], tmpRoot)
  assert.equal(sync2.status, 0, sync2.stderr || sync2.stdout)
  assert.equal(fs.readFileSync(path.join(tmpRoot, 'domain-schemas/ops.sql'), 'utf8'), syncedOnce)
})

test('behavioral parity (d): immutable paired NAV tables/triggers and ops debate budget survive generator idempotently', (t) => {
  const opsSchema = fs.readFileSync(path.join(WORKER_ROOT, 'domain-schemas/ops.sql'), 'utf8')
  assert.ok(opsSchema.includes('CREATE TABLE IF NOT EXISTS workers_ai_debate_budget_v1'))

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

  // Repeat write mode on learning & ops must keep both schemas and all immutable migrations unchanged.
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

test('parity self-test (F1a): write mode rewrites sync block on ALTER TABLE + DROP INDEX and turns --check green', (t) => {
  const tmpRoot = copyDomainFixture('paper')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/paper/9999_alter_drop_sync_probe.sql'),
    [
      'ALTER TABLE paper_p5_rearms_v1 ADD COLUMN r2_probe_col TEXT;',
      'DROP INDEX idx_p5_rearms_account;',
      '',
    ].join('\n'),
    'utf8',
  )

  const before = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  const beforeOut = `${before.stdout}\n${before.stderr}`
  assert.notEqual(before.status, 0, `expected --check to fail before write\n${beforeOut}`)
  assert.match(beforeOut, /\[drift\].*section=sync.*paper_p5_rearms_v1/)
  assert.match(beforeOut, /\[extra\].*section=sync.*idx_p5_rearms_account/)
  assert.match(beforeOut, /node scripts\/build-domain-schemas\.mjs/)

  const write1 = runParityCli(['--domain', 'paper', '--root', tmpRoot], tmpRoot)
  assert.equal(write1.status, 0, `write mode should rewrite sync block\n${write1.stdout}\n${write1.stderr}`)

  const after = runParityCli(['--check', '--domain', 'paper', '--root', tmpRoot], tmpRoot)
  assert.equal(after.status, 0, `--check should pass after sync-block rewrite\n${after.stdout}\n${after.stderr}`)

  const syncedPaper = fs.readFileSync(path.join(tmpRoot, 'domain-schemas/paper.sql'), 'utf8')
  assert.match(syncedPaper, /r2_probe_col TEXT/)
  assert.doesNotMatch(syncedPaper, /idx_p5_rearms_account/)

  const write2 = runParityCli(['--domain', 'paper', '--root', tmpRoot], tmpRoot)
  assert.equal(write2.status, 0, write2.stderr || write2.stdout)
  assert.equal(fs.readFileSync(path.join(tmpRoot, 'domain-schemas/paper.sql'), 'utf8'), syncedPaper)
})

test('parity self-test (F1b): ALTER TABLE on legacy-section table fails write mode with both valid fixes and no generator misdirection', (t) => {
  const tmpRoot = copyDomainFixture('paper')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const schemaPath = path.join(tmpRoot, 'domain-schemas/paper.sql')
  const beforeSchema = fs.readFileSync(schemaPath, 'utf8')
  fs.writeFileSync(
    path.join(tmpRoot, 'domain-migrations/paper/9999_alter_legacy_probe.sql'),
    'ALTER TABLE paper_orders ADD COLUMN legacy_probe_col TEXT;\n',
    'utf8',
  )

  for (const args of [
    ['--domain', 'paper', '--root', tmpRoot],
    ['--check', '--domain', 'paper', '--root', tmpRoot],
  ]) {
    const res = runParityCli(args, tmpRoot)
    const out = `${res.stdout}\n${res.stderr}`
    assert.notEqual(res.status, 0, `expected failure for ${args.join(' ')}\n${out}`)
    assert.match(out, /\[drift\].*section=legacy.*paper_orders/)
    assert.match(out, /把這個物件搬進同步區塊/)
    assert.match(out, /domain-schema-known-drift\.json/)
    assert.match(out, /reason/)
    assert.match(out, /followup/)
    assert.doesNotMatch(out, /node scripts\/build-domain-schemas\.mjs/)
    assert.doesNotMatch(out, /執行產生器/)
  }

  assert.equal(fs.readFileSync(schemaPath, 'utf8'), beforeSchema, 'write mode must not modify file on legacy drift')
})

test('parity self-test (F2a): loadKnownDrift validates key, reason, followup, and fingerprint.kind even under --domain <valid>', (t) => {
  const tmpRoot = copyDomainFixture('core')
  t.after(() => fs.rmSync(tmpRoot, { recursive: true, force: true }))
  const driftPath = path.join(tmpRoot, 'scripts/domain-schema-known-drift.json')
  const originalDrift = JSON.parse(fs.readFileSync(driftPath, 'utf8'))

  const cases: Array<{ label: string; mutate: (draft: Record<string, any>) => void; expected: RegExp }> = [
    {
      label: 'invalid domain key',
      mutate: (draft) => {
        draft['markets:table:sector_flow'] = structuredClone(draft['market:table:sector_flow'])
      },
      expected: /\[invalid-known-drift\].*markets:table:sector_flow/,
    },
    {
      label: 'missing reason',
      mutate: (draft) => {
        delete draft['market:table:sector_flow'].reason
      },
      expected: /\[invalid-known-drift\].*reason/,
    },
    {
      label: 'missing followup',
      mutate: (draft) => {
        draft['market:table:sector_flow'].followup = '   '
      },
      expected: /\[invalid-known-drift\].*followup/,
    },
    {
      label: 'fingerprint.kind mismatch',
      mutate: (draft) => {
        draft['market:table:sector_flow'].fingerprint.kind = 'index'
      },
      expected: /\[invalid-known-drift\].*fingerprint\.kind/,
    },
  ]

  for (const tc of cases) {
    const mutated = structuredClone(originalDrift)
    tc.mutate(mutated)
    fs.writeFileSync(driftPath, JSON.stringify(mutated, null, 2) + '\n', 'utf8')
    const res = runParityCli(['--check', '--domain', 'core', '--root', tmpRoot], tmpRoot)
    const out = `${res.stdout}\n${res.stderr}`
    assert.notEqual(res.status, 0, `${tc.label}: expected --check --domain core to fail\n${out}`)
    assert.match(out, tc.expected, `${tc.label}: unexpected output\n${out}`)
  }
})

test('parity self-test (F2b): full --check without --domain passes across all 7 domains', () => {
  const res = runParityCli(['--check'])
  assert.equal(res.status, 0, `full --check failed\nstdout:\n${res.stdout}\nstderr:\n${res.stderr}`)
  for (const domain of DOMAINS) {
    assert.match(res.stdout, new RegExp(`^${domain}: ok`, 'm'))
  }
})

test('behavioral parity (F4): legacy schema.sql and domain-schemas/learning.sql preserve 0047 atomic NAV DDL', () => {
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
  for (const relativePath of ['schema.sql', 'domain-schemas/learning.sql']) {
    const actual = atomicSql(fs.readFileSync(path.join(WORKER_ROOT, relativePath), 'utf8'))
    assert.deepEqual(actual, expected, `${relativePath}: atomic NAV DDL drifted from 0047_atomic_nav_adoption.sql`)
  }
})
