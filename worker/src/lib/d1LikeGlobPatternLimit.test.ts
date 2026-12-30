// Card #651: D1 rejects a LIKE/GLOB pattern longer than 50 bytes ("LIKE or GLOB pattern too complex", 7500;
// prod probe: 50 bytes runs, 51 fails). node:sqlite has the stock 50000-byte limit, so a local suite stays
// green while the statement aborts on D1 (learning 0079/0081 and market 0019 floor markers did exactly that).
// 1. Static: every LIKE/GLOB string literal in domain migrations, domain schemas and Worker source is
//    <= 50 bytes, and no LIKE/GLOB pattern is spliced together with || (its run-time length is unchecked).
//    A violation inside a migration is allowed only when it sits inside a CREATE statement and a later
//    migration of the same domain drops and recreates that object (the 0079/0081/0019 triggers, recreated
//    by learning 0082 / market 0020). The D1 migration probes in scripts/d1/overrides.json are scanned too.
// 2. Run time: Python's sqlite3 can lower SQLITE_LIMIT_LIKE_PATTERN_LENGTH to D1's 50. Every domain schema
//    is loaded under that limit, every floor-marker trigger is fired for each dataset it guards, and every
//    INSERT trigger is fired once with default values.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { LEARNING_RELEASED_FLOOR_DATASETS, MARKET_RELEASED_FLOOR_DATASETS } from './learningReleasedDateFloor'

export const D1_LIKE_PATTERN_MAX_BYTES = 50

const WORKER_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..')
const DOMAINS = ['core', 'market', 'learning', 'ops', 'execution', 'paper', 'research'] as const

type Violation = { file: string; line: number; index: number; kind: 'literal' | 'concat'; detail: string }

function walk(dir: string, keep: (file: string) => boolean): string[] {
  const out: string[] = []
  if (!fs.existsSync(dir)) return out
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name)
    if (entry.isDirectory()) out.push(...walk(full, keep))
    else if (keep(full)) out.push(full)
  }
  return out.sort()
}

/** Blank out `-- ...` comments (outside string literals) so prose in migration headers is not scanned. */
function stripSqlComments(sql: string): string {
  let out = ''
  let inString = false
  for (let i = 0; i < sql.length; i++) {
    const ch = sql[i]
    if (inString) {
      out += ch
      if (ch === "'") inString = false
      continue
    }
    if (ch === "'") { inString = true; out += ch; continue }
    if (ch === '-' && sql[i + 1] === '-') {
      while (i < sql.length && sql[i] !== '\n') { out += ' '; i++ }
      if (i < sql.length) out += '\n'
      continue
    }
    out += ch
  }
  return out
}

/** `${NAME}` inside a TS SQL literal: resolve from a string const of the same file, else report it. */
function resolveInterpolations(literal: string, source: string): { value: string; unresolved: string[] } {
  const unresolved: string[] = []
  const value = literal.replace(/\$\{\s*([A-Za-z_$][\w$]*)\s*\}/g, (whole, name: string) => {
    const decl = source.match(new RegExp(`\\bconst\\s+${name}\\s*(?::[^=]+)?=\\s*(['"])((?:(?!\\1).)*)\\1`))
    if (!decl) { unresolved.push(name); return whole }
    return decl[2]
  })
  return { value, unresolved }
}

/** SQL string literals (with '' unescaped) that are the right operand of LIKE / GLOB, and || splices. */
export function scanLikeGlobPatterns(text: string, file: string, options: { sql: boolean }): Violation[] {
  const body = options.sql ? stripSqlComments(text) : text
  // SQL files: any case. TS: upper-case only, so English prose ("looks like 'x'") is not matched.
  const flags = options.sql ? 'gi' : 'g'
  const lineOf = (index: number) => body.slice(0, index).split('\n').length
  const violations: Violation[] = []
  const literal = new RegExp(String.raw`\b(LIKE|GLOB)\s+'((?:[^']|'')*)'`, flags)
  for (const m of body.matchAll(literal)) {
    const raw = m[2].replace(/''/g, "'")
    const { value, unresolved } = options.sql ? { value: raw, unresolved: [] } : resolveInterpolations(raw, text)
    const bytes = Buffer.byteLength(value, 'utf8')
    if (unresolved.length) {
      violations.push({ file, line: lineOf(m.index!), index: m.index!, kind: 'literal',
        detail: `${m[1]} pattern interpolates ${unresolved.join(',')} (not a same-file string const): length unknown` })
    } else if (bytes > D1_LIKE_PATTERN_MAX_BYTES) {
      violations.push({ file, line: lineOf(m.index!), index: m.index!, kind: 'literal', detail: `${m[1]} '${value}' is ${bytes} bytes` })
    }
  }
  // A parenthesised pattern or a literal / column followed by || is built at run time.
  const concat = new RegExp(String.raw`\b(LIKE|GLOB)\s*(\(|(?:'(?:[^']|'')*'|[A-Za-z_][\w.]*)\s*\|\|)`, flags)
  for (const m of body.matchAll(concat)) {
    violations.push({ file, line: lineOf(m.index!), index: m.index!, kind: 'concat', detail: `${m[1]} pattern built with ${m[2].trim().slice(0, 40)}` })
  }
  return violations
}

const CREATE_OBJECT = /\bCREATE\s+(?:UNIQUE\s+)?(TRIGGER|INDEX|VIEW|TABLE)\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z_]\w*)/gi

/** The CREATE statement whose text contains `index` (a trigger runs to END;, others to the next ;), else null. */
function enclosingCreate(sql: string, index: number): { type: string; name: string } | null {
  const last = [...sql.matchAll(CREATE_OBJECT)].filter((m) => m.index! < index).at(-1)
  if (!last) return null
  const type = last[1].toUpperCase()
  const rest = sql.slice(last.index!)
  const end = type === 'TRIGGER' ? rest.search(/\bEND\s*;/) : rest.indexOf(';')
  return end >= 0 && index < last.index! + end ? { type, name: last[2] } : null
}

/** A later migration of the same domain that DROPs the object and then CREATEs it again. */
function recreatedLater(domainDir: string, file: string, object: { type: string; name: string }): string | null {
  const later = fs.readdirSync(domainDir).filter((name) => name.endsWith('.sql') && name > path.basename(file)).sort()
  const drop = new RegExp(String.raw`\bDROP\s+${object.type}\s+IF\s+EXISTS\s+${object.name}\s*;`, 'i')
  return later.find((name) => {
    const sql = stripSqlComments(fs.readFileSync(path.join(domainDir, name), 'utf8'))
    const dropped = sql.search(drop)
    return dropped >= 0 && [...sql.matchAll(CREATE_OBJECT)].some((m) =>
      m.index! > dropped && m[1].toUpperCase() === object.type && m[2] === object.name)
  }) ?? null
}

const relPosix = (root: string, file: string) => path.relative(root, file).replace(/\\/g, '/')

export function collectLikeGlobViolations(root = WORKER_ROOT): { violations: Violation[]; superseded: string[]; scanned: number } {
  const violations: Violation[] = []
  const superseded: string[] = []
  let scanned = 0
  for (const domain of DOMAINS) {
    const dir = path.join(root, 'domain-migrations', domain)
    for (const file of walk(dir, (f) => f.endsWith('.sql'))) {
      scanned++
      const text = fs.readFileSync(file, 'utf8')
      for (const v of scanLikeGlobPatterns(text, relPosix(root, file), { sql: true })) {
        const object = enclosingCreate(stripSqlComments(text), v.index)
        const by = object && recreatedLater(dir, file, object)
        if (by) superseded.push(`${v.file}:${v.line} ${object!.type} ${object!.name} -> recreated by ${domain}/${by}`)
        else violations.push(v)
      }
    }
  }
  for (const file of walk(path.join(root, 'domain-schemas'), (f) => f.endsWith('.sql'))) {
    scanned++
    violations.push(...scanLikeGlobPatterns(fs.readFileSync(file, 'utf8'), relPosix(root, file), { sql: true }))
  }
  for (const file of walk(path.join(root, 'src'), (f) => f.endsWith('.ts') && !f.endsWith('.test.ts') && !f.includes(`${path.sep}generated${path.sep}`))) {
    scanned++
    violations.push(...scanLikeGlobPatterns(fs.readFileSync(file, 'utf8'), relPosix(root, file), { sql: false }))
  }
  // D1 migration probes (scripts/d1/migrations.py) run on the same D1 databases.
  const overridesPath = path.join(root, '../scripts/d1/overrides.json')
  if (fs.existsSync(overridesPath)) {
    scanned++
    const probes = (JSON.parse(fs.readFileSync(overridesPath, 'utf8')).probes ?? {}) as Record<string, Record<string, string>>
    for (const [db, files] of Object.entries(probes))
      for (const [name, sql] of Object.entries(files))
        violations.push(...scanLikeGlobPatterns(sql, `scripts/d1/overrides.json probes.${db}.${name}`, { sql: true }))
  }
  return { violations, superseded, scanned }
}

test('D1 LIKE/GLOB limit: no pattern literal over 50 bytes and no ||-built pattern in migrations, schemas or Worker SQL', () => {
  const { violations, superseded, scanned } = collectLikeGlobViolations()
  assert.ok(scanned > 500, `scanned only ${scanned} files`)
  assert.deepEqual(violations, [], violations.map((v) => `${v.file}:${v.line} [${v.kind}] ${v.detail}`).join('\n'))
  // The three historical violations stay in their immutable migrations, each dropped and recreated later.
  for (const name of ['learning_release_floor_marker_v1', 'learning_release_floor_marker_price_horizon_v2', 'market_release_floor_marker_v1'])
    assert.ok(superseded.some((s) => s.includes(` TRIGGER ${name} `)), `${name} should be the only superseded violation`)
  assert.equal(superseded.length, 3, superseded.join('\n'))
})

test('D1 LIKE/GLOB limit: a migration violation is exempt only inside a CREATE that a later file drops and recreates', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'd1-like-glob-'))
  try {
    const dir = path.join(root, 'domain-migrations', 'learning')
    fs.mkdirSync(dir, { recursive: true })
    const long = `x${'0'.repeat(60)}`
    fs.writeFileSync(path.join(dir, '0001_a.sql'), `CREATE TRIGGER t1 BEFORE INSERT ON a WHEN NEW.v NOT GLOB '${long}'
 BEGIN SELECT RAISE(ABORT,'x'); END;
UPDATE a SET v = 1 WHERE v LIKE '${long}';\n`)
    const run = (later: string) => {
      fs.writeFileSync(path.join(dir, '0002_b.sql'), later)
      const { violations, superseded } = collectLikeGlobViolations(root)
      return { violations: violations.map((v) => `${v.file}:${v.line}`), superseded: superseded.length }
    }
    // DROP without CREATE: both stay violations.
    assert.deepEqual(run('DROP TRIGGER IF EXISTS t1;'), { violations: ['domain-migrations/learning/0001_a.sql:1', 'domain-migrations/learning/0001_a.sql:3'], superseded: 0 })
    // DROP + CREATE: the trigger is exempt; the UPDATE after its END; is not.
    assert.deepEqual(run(`DROP TRIGGER IF EXISTS t1;\nCREATE TRIGGER t1 BEFORE INSERT ON a BEGIN SELECT 1; END;`),
      { violations: ['domain-migrations/learning/0001_a.sql:3'], superseded: 1 })
  } finally { fs.rmSync(root, { recursive: true, force: true }) }
})

test('D1 LIKE/GLOB limit scanner: catches long literals, ||-built patterns, interpolation; skips comments and bound ?', () => {
  const old0079 = `WHEN x NOT GLOB 'released-floor:strategy_decision_log:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'`
  assert.deepEqual(scanLikeGlobPatterns(old0079, 'f.sql', { sql: true }).map((v) => v.detail),
    [`GLOB 'released-floor:strategy_decision_log:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]' is 79 bytes`])
  const old0019 = `NEW.artifact_id NOT GLOB ('released-floor:' || substr(NEW.dataset_id, 1, 3) || ':[0-9]')`
  assert.deepEqual(scanLikeGlobPatterns(old0019, 'f.sql', { sql: true }).map((v) => v.kind), ['concat'])
  assert.deepEqual(scanLikeGlobPatterns(`a like 'x' || b`, 'f.sql', { sql: true }).map((v) => v.kind), ['concat'])
  assert.equal(scanLikeGlobPatterns(`x LIKE '${'a'.repeat(50)}'`, 'f.sql', { sql: true }).length, 0)
  assert.equal(scanLikeGlobPatterns(`x LIKE '${'a'.repeat(51)}'`, 'f.sql', { sql: true }).length, 1)
  assert.equal(scanLikeGlobPatterns(`x LIKE 'it''s${'a'.repeat(46)}'`, 'f.sql', { sql: true }).length, 0, "'' counts as one byte")
  assert.equal(scanLikeGlobPatterns(`-- GLOB '${'a'.repeat(60)}'\nx LIKE ?`, 'f.sql', { sql: true }).length, 0)
  const ts = `const S = '${'s'.repeat(40)}'\nconst q = \`x LIKE '%\${S}%%%%%%%%%%'\``
  assert.match(scanLikeGlobPatterns(ts, 'f.ts', { sql: false })[0]?.detail ?? '', /is 51 bytes/)
  assert.match(scanLikeGlobPatterns('const q = `x LIKE \'%${other}%\'`', 'f.ts', { sql: false })[0]?.detail ?? '', /length unknown/)
  assert.equal(scanLikeGlobPatterns(`// looks like '${'a'.repeat(60)}'`, 'f.ts', { sql: false }).length, 0)
})

// ── Run time under D1's limit (Python sqlite3 setlimit) ────────────────────────────────────────────────────
const PY_HARNESS = String.raw`
import json, re, sqlite3, sys
limit, schemas, floor_datasets = int(sys.argv[1]), json.loads(sys.argv[2]), json.loads(sys.argv[3])
out = {"probe": None, "domains": {}}
def connect():
    c = sqlite3.connect(":memory:", isolation_level=None)
    c.setlimit(sqlite3.SQLITE_LIMIT_LIKE_PATTERN_LENGTH, limit)
    return c
probe = connect()
def err(c, sql, args=()):
    try:
        c.execute(sql, args); return None
    except sqlite3.Error as e:
        return str(e)
out["probe"] = {"at": err(probe, "SELECT 'a' LIKE ?", ("a" * limit,)), "over": err(probe, "SELECT 'a' LIKE ?", ("a" * (limit + 1),))}
for domain, path in schemas.items():
    c = connect()
    c.executescript(open(path, encoding="utf-8").read())
    res = {"too_complex": [], "fired": 0, "markers": []}
    triggers = c.execute("SELECT name, tbl_name, sql FROM sqlite_master WHERE type='trigger' ORDER BY name").fetchall()
    for name, tbl, sql in triggers:
        if not re.search(r"\bINSERT\s+ON\b", sql, re.I):
            continue
        c.execute("SAVEPOINT s")
        e = err(c, 'INSERT INTO "%s" DEFAULT VALUES' % tbl)
        c.execute("ROLLBACK TO s"); c.execute("RELEASE s")
        res["fired"] += 1
        if e and "too complex" in e:
            res["too_complex"].append("%s (default values): %s" % (name, e))
    for (tbl,) in c.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '%!_retention!_releases!_v1' ESCAPE '!'").fetchall():
        for ds in floor_datasets.get(domain, []):
            marker = "released-floor:%s:" % ds
            def put(artifact):
                return err(c, "INSERT INTO %s(artifact_id,checksum,dataset_id,row_count) VALUES(?,?,?,1)" % tbl,
                           (artifact, "sha256:x", ds + ":released_floor"))
            steps = [("accept", marker + "2026-07-15"), ("lower", marker + "2026-07-14"),
                     ("malformed", marker + "2026-7-150"), ("accept_higher", marker + "2026-07-16")]
            for label, artifact in steps:
                e = put(artifact)
                res["markers"].append({"table": tbl, "dataset": ds, "step": label, "error": e})
                if e and "too complex" in e:
                    res["too_complex"].append("%s %s %s: %s" % (tbl, ds, label, e))
    out["domains"][domain] = res
print(json.dumps(out))
`

function d1LimitPython(): string | null {
  const candidates = [process.env.D1_LIKE_LIMIT_PYTHON, process.env.NAV_TEST_PYTHON, 'python3', 'python'].filter(Boolean) as string[]
  for (const python of candidates) {
    const probe = spawnSync(python, ['-I', '-c', 'import sqlite3; sqlite3.Connection.setlimit; sqlite3.SQLITE_LIMIT_LIKE_PATTERN_LENGTH'], { encoding: 'utf8' })
    if (probe.status === 0) return python
  }
  return null
}

const python = d1LimitPython()
// CI's worker suite has setup-python 3.11; never skip there. Locally a Python >= 3.11 is needed
// (D1_LIKE_LIMIT_PYTHON or NAV_TEST_PYTHON); the static test above still runs without one.
const skip = python || process.env.CI ? false : 'no Python >= 3.11 sqlite3 with setlimit (set D1_LIKE_LIMIT_PYTHON or NAV_TEST_PYTHON)'

test('D1 LIKE/GLOB limit at run time: every domain schema under a 50-byte limit, floor markers accepted / rejected as designed', { skip }, () => {
  assert.ok(python, 'CI needs a Python >= 3.11 sqlite3 with setlimit for this test')
  const schemas = Object.fromEntries(DOMAINS.map((d) => [d, path.join(WORKER_ROOT, 'domain-schemas', `${d}.sql`)]))
  const floorDatasets = { learning: [...LEARNING_RELEASED_FLOOR_DATASETS], market: [...MARKET_RELEASED_FLOOR_DATASETS] }
  const run = spawnSync(python!, ['-I', '-c', PY_HARNESS, String(D1_LIKE_PATTERN_MAX_BYTES), JSON.stringify(schemas), JSON.stringify(floorDatasets)],
    { encoding: 'utf8', timeout: 120000 })
  assert.equal(run.status, 0, run.stderr)
  const out = JSON.parse(run.stdout) as { probe: { at: string | null; over: string | null }
    domains: Record<string, { too_complex: string[]; fired: number; markers: { table: string; dataset: string; step: string; error: string | null }[] }> }
  // The harness reproduces D1: 50 bytes runs, 51 bytes fails with D1's message.
  assert.deepEqual(out.probe, { at: null, over: 'LIKE or GLOB pattern too complex' })
  for (const domain of DOMAINS) assert.deepEqual(out.domains[domain].too_complex, [], domain)
  assert.ok(Object.values(out.domains).reduce((n, d) => n + d.fired, 0) > 50, 'INSERT triggers fired')
  for (const [domain, datasets] of Object.entries(floorDatasets)) {
    const markers = out.domains[domain].markers
    assert.equal(markers.length, datasets.length * 4, `${domain} markers`)
    for (const m of markers) {
      if (m.step.startsWith('accept')) assert.equal(m.error, null, `${domain} ${m.dataset} ${m.step}`)
      else assert.equal(m.error, 'retention_date_floor_monotonic', `${domain} ${m.dataset} ${m.step}`)
    }
  }
})
