import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import { test } from 'node:test'
import type { Bindings } from '../types'
import { DATA_DOMAINS, databaseForDataDomain, shadowDatabaseForDataDomain } from './dataDomainRegistry'
import { dataDomainControlPlaneDatabase } from './legacyDatabase'
import { PgD1Adapter, runWithDbRouting } from './pgD1Adapter'
import { requireLearningShadowDatabase } from './pitResidualShadow'
import { createMemoryKV } from './sqliteTestHarness.testSupport'

const DOMAIN_BINDING_NAMES = '(?:CORE_DB|MARKET_DB|LEARNING_DB|OPS_DB|EXECUTION_DB|PAPER_DB|RESEARCH_DB)'

/**
 * Patterns catching direct reads of any domain D1 binding (`*_DB`) via property access,
 * cast access, bracket indexing, or destructuring.
 *
 * Only `src/lib/dataDomainRegistry.ts` (canonical single entry) and the SPEC §8.3 Learning D1
 * mirror files (`learningMirrorRecorder.ts`, `learningMirrorNodeSpool.ts`) may read these
 * bindings directly; every other production file MUST go through `databaseForDataDomain()` or
 * `shadowDatabaseForDataDomain()`.
 */
const DOMAIN_DB_DIRECT_READ_PATTERNS = [
  new RegExp(`\\??\\.${DOMAIN_BINDING_NAMES}\\b`, 'g'),
  new RegExp(`\\[\\s*['"\`]${DOMAIN_BINDING_NAMES}['"\`]\\s*\\]`, 'g'),
  new RegExp(`\\{(?:[^{}]*[\\s,])?${DOMAIN_BINDING_NAMES}\\s*(?=[,:}])[^{}]*\\}\\s*=`, 'g'),
]

/** Patterns catching direct reads of the legacy `env.DB` binding. */
const LEGACY_DB_DIRECT_READ_PATTERNS = [
  /\benv\??\.DB\b/g,
  /\(\s*(?:[\w$]+\.)*env\s+as\s+[^()]*\)\s*\??\.DB\b/g,
  /\benv\s*\??\.?\[\s*['"`]DB['"`]\s*\]/g,
  /\{(?:[^{}]*[\s,])?DB\s*(?=[,:}])[^{}]*\}\s*=\s*(?:await\s+)?(?:[\w$]+\.)*env\b/g,
]

/**
 * Tight, explicit allowlist of production files permitted to access `env.<DOMAIN>_DB` directly.
 * Adding an entry requires an explicit SPEC justification.
 */
const DOMAIN_DB_READ_ALLOWLIST = new Set([
  // Canonical single entry: databaseForDataDomain / shadowDatabaseForDataDomain -> resolvePgD1AdapterForDomain
  'src/lib/dataDomainRegistry.ts',
  // SPEC §8.3: Learning D1 mirror recorder / spool intentionally stay on D1 bindings until D1 mirror retires
  'src/lib/learningMirrorRecorder.ts',
  'src/lib/learningMirrorNodeSpool.ts',
])

const LEGACY_DB_READ_ALLOWLIST = new Set([
  // Sole runtime owner of legacy `env.DB` (also enforced by legacyDatabaseRetirement.test.ts)
  'src/lib/legacyDatabase.ts',
])

function listProductionTsFiles(root: string): string[] {
  return fs.readdirSync(root, { withFileTypes: true }).flatMap((entry) => {
    const full = path.join(root, entry.name)
    if (entry.isDirectory()) return listProductionTsFiles(full)
    if (
      entry.isFile()
      && entry.name.endsWith('.ts')
      && !entry.name.endsWith('.test.ts')
      && !entry.name.endsWith('.testSupport.ts')
    ) {
      return [full]
    }
    return []
  })
}

function stripCommentsPreservingLines(source: string): string {
  return source
    .replace(/\/\*[\s\S]*?\*\//g, (block) => block.replace(/[^\n]/g, ' '))
    .replace(/\/\/[^\n]*/g, '')
}

function scanSourceForMatches(source: string, patterns: readonly RegExp[]): number[] {
  const cleaned = stripCommentsPreservingLines(source)
  const lines = new Set<number>()
  for (const raw of patterns) {
    const pattern = new RegExp(raw.source, raw.flags)
    for (const match of cleaned.matchAll(pattern)) {
      const line = cleaned.slice(0, match.index).split('\n').length
      lines.add(line)
    }
  }
  return [...lines].sort((a, b) => a - b)
}

function scanDirectoryForDirectDbReads(
  srcRoot: string,
  extraFiles: Array<{ rel: string; source: string }> = [],
): string[] {
  const offenders: string[] = []
  const entries: Array<{ rel: string; source: string }> = listProductionTsFiles(srcRoot).map((file) => ({
    rel: file.replaceAll('\\', '/'),
    source: fs.readFileSync(file, 'utf8'),
  }))
  entries.push(...extraFiles)

  for (const { rel, source } of entries) {
    if (!DOMAIN_DB_READ_ALLOWLIST.has(rel)) {
      for (const line of scanSourceForMatches(source, DOMAIN_DB_DIRECT_READ_PATTERNS)) {
        offenders.push(`${rel}:${line} (direct *_DB binding read)`)
      }
    }
    if (!LEGACY_DB_READ_ALLOWLIST.has(rel)) {
      for (const line of scanSourceForMatches(source, LEGACY_DB_DIRECT_READ_PATTERNS)) {
        offenders.push(`${rel}:${line} (direct env.DB binding read)`)
      }
    }
  }
  return offenders
}

test('F12 single-entry ratchet: no unallowlisted production file reads env.<X>_DB or env.DB directly', () => {
  for (const allowed of [...DOMAIN_DB_READ_ALLOWLIST, ...LEGACY_DB_READ_ALLOWLIST]) {
    assert.ok(fs.existsSync(allowed), `stale allowlist entry: ${allowed}`)
  }
  const offenders = scanDirectoryForDirectDbReads('src')
  assert.deepEqual(offenders, [], `Direct DB binding bypasses detected:\n${offenders.join('\n')}`)
})

test('F12 single-entry ratchet negative test: unallowlisted env.MARKET_DB and variants fail RED', () => {
  const badSnippets: Array<[string, string]> = [
    ['src/lib/fakeBypassProp.ts', 'export const f = (env: any) => env.MARKET_DB.prepare("SELECT 1")'],
    ['src/lib/fakeBypassOpt.ts', 'export const f = (scoped: any) => scoped?.OPS_DB'],
    ['src/lib/fakeBypassHono.ts', 'export const f = (c: any) => c.env.LEARNING_DB'],
    ['src/lib/fakeBypassCast.ts', 'export const f = (env: any) => (env as any).PAPER_DB'],
    ['src/lib/fakeBypassIndex.ts', 'export const f = (env: any) => env["EXECUTION_DB"]'],
    ['src/lib/fakeBypassDestruct.ts', 'export const f = (env: any) => { const { RESEARCH_DB } = env; return RESEARCH_DB }'],
    ['src/lib/fakeBypassLegacy.ts', 'export const f = (env: any) => env.DB.prepare("SELECT 1")'],
  ]
  for (const [rel, source] of badSnippets) {
    const offenders = scanDirectoryForDirectDbReads('src', [{ rel, source }])
    assert.ok(
      offenders.some((hit) => hit.startsWith(`${rel}:1`)),
      `ratchet MUST reject ${rel}: ${source}`,
    )
  }

  // Non-read mentions (comments, type interfaces, object literal construction) must NOT false-positive.
  const safeSnippets: Array<[string, string]> = [
    ['src/lib/fakeComment.ts', '// env.MARKET_DB in a comment\nexport const x = 1'],
    ['src/lib/fakeCtor.ts', 'export const make = (db: any) => ({ MARKET_DB: db, OPS_DB: db })'],
  ]
  for (const [rel, source] of safeSnippets) {
    const offenders = scanDirectoryForDirectDbReads('src', [{ rel, source }])
    assert.deepEqual(offenders, [], `safe snippet must not trip ratchet: ${rel}`)
  }
})

test('F12 routed helpers follow PG routing inside runWithDbRouting and preserve D1 fallback outside PG', async () => {
  const fakeD1 = (name: string) => ({ name } as unknown as D1Database)
  const kv = createMemoryKV()
  await kv.put('db:routing:v1:ops', JSON.stringify({ mode: 'pg_only' }))
  await kv.put('db:routing:v1:learning', JSON.stringify({ mode: 'pg_only' }))
  const d1Ops = fakeD1('ops')
  const d1Learning = fakeD1('learning')
  const env = {
    KV: kv,
    DATA_DOMAIN_CONTROL_PLANE: 'ops',
    MULTI_D1_ACTIVE_DOMAINS: DATA_DOMAINS.join(','),
    MULTI_D1_STRICT: 'true',
    CORE_DB: fakeD1('core'),
    MARKET_DB: fakeD1('market'),
    LEARNING_DB: d1Learning,
    OPS_DB: d1Ops,
    EXECUTION_DB: fakeD1('execution'),
    PAPER_DB: fakeD1('paper'),
    RESEARCH_DB: fakeD1('research'),
    HYPERDRIVE: { connectionString: ['postgres://u', 'p@127.0.0.1:5432/sv_test'].join(':') },
  } as unknown as Bindings

  // Outside PG scope (D1 default): exact D1 bindings returned with zero behavior change.
  assert.strictEqual(dataDomainControlPlaneDatabase(env), d1Ops)
  assert.strictEqual(requireLearningShadowDatabase(env), d1Learning)

  // Inside PG scope: both F12 helpers return PgD1Adapter instead of raw D1 bindings.
  await runWithDbRouting(env, 'fetch', async () => {
    const opsDb = dataDomainControlPlaneDatabase(env)
    const learningDb = requireLearningShadowDatabase(env)
    assert.ok(opsDb instanceof PgD1Adapter, 'dataDomainControlPlaneDatabase must route to PgD1Adapter')
    assert.ok(learningDb instanceof PgD1Adapter, 'requireLearningShadowDatabase must route to PgD1Adapter')
    assert.strictEqual(opsDb, databaseForDataDomain(env, 'ops'))
    assert.strictEqual(learningDb, shadowDatabaseForDataDomain(env, 'learning'))
  })
})
