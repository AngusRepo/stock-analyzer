import test from 'node:test'
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { readdirSync, readFileSync, statSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = dirname(fileURLToPath(import.meta.url))
const WORKER_ROOT = resolve(__dirname, '../..')
const REPO_ROOT = resolve(WORKER_ROOT, '..')

const LEARNING_MIGRATION = join(
  WORKER_ROOT,
  'domain-migrations/learning/0083_s12_p6a_drop_runtime_tables.sql',
)
const OPS_MIGRATION = join(
  WORKER_ROOT,
  'domain-migrations/ops/0032_s12_p6a_drop_structure_batch.sql',
)

const DROPPED_LEARNING_TRIGGERS = [
  's12_calibration_work_identity_v1',
  's12_calibration_work_no_delete_v1',
  's12_calibration_work_no_replace_v1',
  's12_calibration_work_rows_immutable_v1',
  's12_calibration_work_rows_no_replace_v1',
  's12_calibration_work_lifecycle_immutable_v1',
  's12_calibration_work_lifecycle_no_replace_v1',
] as const

const DROPPED_LEARNING_CHILD_TABLES = [
  's12_calibration_work_rows_v1',
  's12_calibration_work_lifecycle_v1',
  's12_calibration_work_censor_v1',
  's12_calibration_work_current_v1',
] as const

const DROPPED_LEARNING_TABLES = [
  ...DROPPED_LEARNING_CHILD_TABLES,
  's12_calibration_work_v1',
  's12_formal_ev_decisions',
] as const

const DROPPED_OPS_TABLES = [
  's12_structure_batch_shards',
  's12_structure_batch_runs',
] as const

const ALL_DROPPED_TABLES = [
  ...DROPPED_LEARNING_TABLES,
  ...DROPPED_OPS_TABLES,
] as const

function stripSqlComments(sql: string): string {
  return sql.replace(/\/\*[\s\S]*?\*\//g, ' ').replace(/--[^\n]*/g, ' ')
}

function collectFiles(root: string, ext: string, excludeSuffix?: string): string[] {
  const out: string[] = []
  for (const entry of readdirSync(root)) {
    const full = join(root, entry)
    const st = statSync(full)
    if (st.isDirectory()) {
      if (entry === 'node_modules' || entry === '__pycache__') continue
      out.push(...collectFiles(full, ext, excludeSuffix))
    } else if (entry.endsWith(ext) && (!excludeSuffix || !entry.endsWith(excludeSuffix))) {
      out.push(full)
    }
  }
  return out
}

test('S12 P6a: learning 0083 drops exact 7 triggers + 6 tables (children before parent) with no CREATE/LIKE/GLOB', () => {
  const raw = readFileSync(LEARNING_MIGRATION, 'utf-8')
  const sql = stripSqlComments(raw)

  assert.equal(/\b(?:CREATE|LIKE|GLOB)\b/i.test(sql), false, 'learning 0083 must not contain CREATE, LIKE, or GLOB')

  const triggerDrops = [...sql.matchAll(/\bDROP\s+TRIGGER\s+IF\s+EXISTS\s+(\w+)\s*;/gi)].map(m => ({
    name: m[1].toLowerCase(),
    index: m.index ?? -1,
  }))
  const tableDrops = [...sql.matchAll(/\bDROP\s+TABLE\s+IF\s+EXISTS\s+(\w+)\s*;/gi)].map(m => ({
    name: m[1].toLowerCase(),
    index: m.index ?? -1,
  }))

  assert.deepEqual(
    triggerDrops.map(d => d.name).sort(),
    [...DROPPED_LEARNING_TRIGGERS].sort(),
    'learning 0083 must drop exact 7 s12_calibration_work triggers',
  )
  assert.deepEqual(
    tableDrops.map(d => d.name).sort(),
    [...DROPPED_LEARNING_TABLES].sort(),
    'learning 0083 must drop exact 6 learning S12 P6a tables',
  )

  const lastTriggerIdx = Math.max(...triggerDrops.map(d => d.index))
  const firstTableIdx = Math.min(...tableDrops.map(d => d.index))
  assert.ok(lastTriggerIdx < firstTableIdx, 'all 7 triggers must be dropped before tables')

  const tableIndexByName = new Map(tableDrops.map(d => [d.name, d.index]))
  const parentIdx = tableIndexByName.get('s12_calibration_work_v1')!
  for (const child of DROPPED_LEARNING_CHILD_TABLES) {
    assert.ok(
      tableIndexByName.get(child)! < parentIdx,
      `child table ${child} must be dropped before parent s12_calibration_work_v1`,
    )
  }
})

test('S12 P6a: ops 0032 drops s12_structure_batch_shards before s12_structure_batch_runs with no CREATE/LIKE/GLOB', () => {
  const raw = readFileSync(OPS_MIGRATION, 'utf-8')
  const sql = stripSqlComments(raw)

  assert.equal(/\b(?:CREATE|LIKE|GLOB)\b/i.test(sql), false, 'ops 0032 must not contain CREATE, LIKE, or GLOB')

  const tableDrops = [...sql.matchAll(/\bDROP\s+TABLE\s+IF\s+EXISTS\s+(\w+)\s*;/gi)].map(m => ({
    name: m[1].toLowerCase(),
    index: m.index ?? -1,
  }))
  assert.deepEqual(
    tableDrops.map(d => d.name),
    [...DROPPED_OPS_TABLES],
    'ops 0032 must drop s12_structure_batch_shards strictly before s12_structure_batch_runs',
  )
  assert.ok(tableDrops[0].index < tableDrops[1].index)
})

test('S12 P6a: scripts/deploy_worker_with_provenance.mjs removes s12_calibration_work deploy guard while keeping P6b cold gate', () => {
  const script = readFileSync(join(REPO_ROOT, 'scripts/deploy_worker_with_provenance.mjs'), 'utf-8')
  assert.equal(script.includes('s12_calibration_work'), false, 's12_calibration_work deploy guard must be removed')
  assert.equal(script.includes('s12_replay_cold_batches_v1'), true, 'P6b s12_replay_cold schema gate must stay untouched')
})

test('S12 P6a: domain-schemas/{learning,ops}.sql no longer CREATE any of the 8 dropped tables or 7 triggers', () => {
  const learningSchema = readFileSync(join(WORKER_ROOT, 'domain-schemas/learning.sql'), 'utf-8')
  const opsSchema = readFileSync(join(WORKER_ROOT, 'domain-schemas/ops.sql'), 'utf-8')

  for (const table of DROPPED_LEARNING_TABLES) {
    const re = new RegExp(`\\bCREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?["\`\\[]?${table}\\b`, 'i')
    assert.equal(re.test(learningSchema), false, `learning.sql must not CREATE TABLE ${table}`)
  }
  for (const trigger of DROPPED_LEARNING_TRIGGERS) {
    const re = new RegExp(`\\bCREATE\\s+TRIGGER\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?["\`\\[]?${trigger}\\b`, 'i')
    assert.equal(re.test(learningSchema), false, `learning.sql must not CREATE TRIGGER ${trigger}`)
  }
  for (const table of DROPPED_OPS_TABLES) {
    const re = new RegExp(`\\bCREATE\\s+TABLE\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?["\`\\[]?${table}\\b`, 'i')
    assert.equal(re.test(opsSchema), false, `ops.sql must not CREATE TABLE ${table}`)
  }
})

test('S12 P6a: zero SQL references (FROM|INTO|UPDATE|JOIN) to the 8 dropped tables across worker/src and ml-controller runtime', () => {
  const tableAlternation = ALL_DROPPED_TABLES.join('|')
  const sqlRefRe = new RegExp(`\\b(?:FROM|INTO|UPDATE|JOIN)\\s+["\`\\[]?(?:${tableAlternation})\\b`, 'i')

  const files = [
    ...collectFiles(join(WORKER_ROOT, 'src'), '.ts', '.test.ts'),
    ...collectFiles(join(REPO_ROOT, 'ml-controller/services'), '.py'),
    ...collectFiles(join(REPO_ROOT, 'ml-controller/routers'), '.py'),
    ...collectFiles(join(REPO_ROOT, 'ml-controller/scripts'), '.py'),
  ]
  assert.ok(files.length > 50, 'expected to scan worker/src and ml-controller runtime files')

  const hits: string[] = []
  for (const file of files) {
    const content = readFileSync(file, 'utf-8')
    const match = sqlRefRe.exec(content)
    if (match) {
      hits.push(`${file.slice(REPO_ROOT.length + 1)}: ${match[0]}`)
    }
  }
  assert.deepEqual(hits, [], `found unexpected SQL references to dropped S12 P6a tables:\n${hits.join('\n')}`)
})

test('S12 P6a: scripts/d1/migrations.py parse() reports present=False for every effect of 0083 and 0032', () => {
  const python = process.env.NAV_TEST_PYTHON || 'python3'
  const pyCode = [
    'import json, sys',
    'from pathlib import Path',
    'sys.path.insert(0, sys.argv[1])',
    'from scripts.d1.migrations import parse',
    'out = {}',
    'for p in sys.argv[2:]:',
    '    m = parse(Path(p))',
    '    out[m.name] = m.effects',
    'print(json.dumps(out))',
  ].join('\n')
  const raw = execFileSync(python, ['-c', pyCode, REPO_ROOT, LEARNING_MIGRATION, OPS_MIGRATION], {
    encoding: 'utf-8',
  })
  const parsed = JSON.parse(raw) as Record<string, Array<[string, string, boolean]>>

  const learningEffects = parsed['0083_s12_p6a_drop_runtime_tables.sql']
  assert.ok(Array.isArray(learningEffects), 'expected 0083 effects')
  assert.equal(learningEffects.length, DROPPED_LEARNING_TRIGGERS.length + DROPPED_LEARNING_TABLES.length)
  assert.ok(learningEffects.every(([, , present]) => present === false), 'every 0083 effect must have present=False')

  const opsEffects = parsed['0032_s12_p6a_drop_structure_batch.sql']
  assert.ok(Array.isArray(opsEffects), 'expected 0032 effects')
  assert.equal(opsEffects.length, DROPPED_OPS_TABLES.length)
  assert.ok(opsEffects.every(([, , present]) => present === false), 'every 0032 effect must have present=False')
})
