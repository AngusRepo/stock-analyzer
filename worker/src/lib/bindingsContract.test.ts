import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import ts from 'typescript'

const WRANGLER_TOML_PATH = new URL('../../wrangler.toml', import.meta.url)
const TYPES_TS_PATH = new URL('../types.ts', import.meta.url)

const BINDING_SECTIONS = new Set([
  '[[d1_databases]]',
  '[[kv_namespaces]]',
  '[[r2_buckets]]',
  '[[queues.producers]]',
  '[ai]',
  '[version_metadata]',
])

const RESOURCE_BINDING_TYPE_RE = /\b(?:D1Database|KVNamespace|R2Bucket|Queue)\b/

/**
 * Sole allowed unbound resource-typed key in `Bindings` (board#58 T2):
 * `ML_QUEUE` has zero `.send()` / `.sendBatch()` calls, but
 * `worker/src/node-runner/sealedPaperBindings.ts:116` still references it
 * inside the native-identity bundle (`worker/src/node-runner/`). Removing it
 * would trigger a `new-grant` release, so it is marked `@deprecated` until a
 * planned `new-grant` train removes it.
 */
const ALLOWED_UNBOUND_BINDING_KEYS: Readonly<Record<string, string>> = {
  ML_QUEUE: 'worker/src/node-runner/sealedPaperBindings.ts:116 (native-identity bundle)',
}

interface ParsedWranglerContract {
  bindings: Set<string>
  vars: Set<string>
}

interface ParsedBindingProperty {
  optional: boolean
  typeText: string
}

function stripTomlComment(rawLine: string): string {
  let quote: '"' | "'" | null = null
  for (let i = 0; i < rawLine.length; i += 1) {
    const ch = rawLine[i]
    if (quote) {
      if (quote === '"' && ch === '\\') {
        i += 1
        continue
      }
      if (ch === quote) quote = null
      continue
    }
    if (ch === '"' || ch === "'") {
      quote = ch
      continue
    }
    if (ch === '#') return rawLine.slice(0, i)
  }
  return rawLine
}

function parseWranglerContract(tomlText: string): ParsedWranglerContract {
  const bindings = new Set<string>()
  const vars = new Set<string>()
  let section: string | null = null

  for (const rawLine of tomlText.split(/\r?\n/)) {
    const line = stripTomlComment(rawLine).trim()
    if (!line) continue
    if (line.startsWith('[')) {
      section = line
      continue
    }
    if (!section) continue
    if (BINDING_SECTIONS.has(section)) {
      const bindingMatch = line.match(/^binding\s*=\s*(?:"([^"]+)"|'([^']+)')/)
      if (bindingMatch) bindings.add(bindingMatch[1] ?? bindingMatch[2])
      continue
    }
    if (section === '[vars]') {
      const varMatch = line.match(/^([A-Za-z_][A-Za-z0-9_]*)\s*=/)
      if (varMatch) vars.add(varMatch[1])
    }
  }

  return { bindings, vars }
}

function parseBindingsType(typesSource: string): Map<string, ParsedBindingProperty> {
  const sourceFile = ts.createSourceFile('types.ts', typesSource, ts.ScriptTarget.Latest, true)
  const props = new Map<string, ParsedBindingProperty>()
  let found = false

  for (const stmt of sourceFile.statements) {
    if (!ts.isTypeAliasDeclaration(stmt) || stmt.name.text !== 'Bindings') continue
    if (!ts.isTypeLiteralNode(stmt.type)) {
      throw new Error('Bindings type alias must be a type literal')
    }
    found = true
    for (const member of stmt.type.members) {
      if (!ts.isPropertySignature(member) || !member.type) continue
      const key = ts.isIdentifier(member.name) || ts.isStringLiteral(member.name)
        ? member.name.text
        : member.name.getText(sourceFile)
      props.set(key, {
        optional: Boolean(member.questionToken),
        typeText: member.type.getText(sourceFile).trim(),
      })
    }
    break
  }

  if (!found) throw new Error('export type Bindings not found in worker/src/types.ts')
  return props
}

function evaluateBindingsContract(tomlText: string, typesSource: string) {
  const wrangler = parseWranglerContract(tomlText)
  const declared = parseBindingsType(typesSource)

  const missingBindings = [...wrangler.bindings]
    .filter((key) => !declared.has(key))
    .sort()

  const missingVars = [...wrangler.vars]
    .filter((key) => !declared.has(key))
    .sort()

  const nonStringVars = [...wrangler.vars]
    .filter((key) => {
      const prop = declared.get(key)
      return prop !== undefined && prop.typeText !== 'string'
    })
    .map((key) => `${key} (${declared.get(key)?.typeText})`)
    .sort()

  const extraTypedBindings = [...declared.entries()]
    .filter(([key, prop]) =>
      RESOURCE_BINDING_TYPE_RE.test(prop.typeText)
      && !wrangler.bindings.has(key)
      && !(key in ALLOWED_UNBOUND_BINDING_KEYS),
    )
    .map(([key, prop]) => `${key}: ${prop.typeText}`)
    .sort()

  const staleExceptions = Object.keys(ALLOWED_UNBOUND_BINDING_KEYS)
    .filter((key) => !declared.has(key) || wrangler.bindings.has(key))
    .sort()

  return {
    wrangler,
    declared,
    missingBindings,
    missingVars,
    nonStringVars,
    extraTypedBindings,
    staleExceptions,
  }
}

test('worker/wrangler.toml bindings and [vars] stay aligned with worker/src/types.ts Bindings', () => {
  const tomlText = readFileSync(WRANGLER_TOML_PATH, 'utf8')
  const typesSource = readFileSync(TYPES_TS_PATH, 'utf8')
  const result = evaluateBindingsContract(tomlText, typesSource)

  // Guard against silent parser breakage
  assert.ok(result.wrangler.bindings.size >= 14, `expected >= 14 wrangler bindings, got ${result.wrangler.bindings.size}`)
  assert.ok(result.wrangler.vars.size >= 30, `expected >= 30 wrangler [vars], got ${result.wrangler.vars.size}`)

  // Rule A: every wrangler binding must be declared in Bindings
  assert.deepEqual(
    result.missingBindings,
    [],
    `Rule A failed — wrangler.toml bindings missing from Bindings: ${result.missingBindings.join(', ')}`,
  )

  // Rule B: every wrangler [vars] key must be declared in Bindings as string
  assert.deepEqual(
    result.missingVars,
    [],
    `Rule B failed — wrangler.toml [vars] missing from Bindings: ${result.missingVars.join(', ')}`,
  )
  assert.deepEqual(
    result.nonStringVars,
    [],
    `Rule B failed — wrangler.toml [vars] must have type string in Bindings: ${result.nonStringVars.join(', ')}`,
  )

  // Rule C: every D1Database/KVNamespace/R2Bucket/Queue<...> key in Bindings must exist in wrangler.toml
  assert.deepEqual(
    result.extraTypedBindings,
    [],
    `Rule C failed — resource-typed Bindings keys absent from wrangler.toml: ${result.extraTypedBindings.join(', ')}`,
  )

  // Keep exception list clean if ML_QUEUE is later removed or bound
  assert.deepEqual(
    result.staleExceptions,
    [],
    `Stale ALLOWED_UNBOUND_BINDING_KEYS entries (remove them): ${result.staleExceptions.join(', ')}`,
  )
})

test('bindings contract catches drift on bindings, vars, and resource types while allowing secrets', () => {
  const sampleToml = `
[version_metadata]
binding = "CF_VERSION_METADATA"

[[d1_databases]]
binding = "DB"
database_name = "test-db"

[[kv_namespaces]]
binding = "KV"
id = "kv-id"

[[r2_buckets]]
binding = "ARTIFACTS"
bucket_name = "bucket"

[[queues.producers]]
binding = "UPDATE_QUEUE"
queue = "q"

[ai]
binding = "AI"

[vars]
ENVIRONMENT = "production"
FOO_X = "1"
BAD_TYPE_VAR = "2"
`

  const sampleTypes = `
export type Bindings = {
  CF_VERSION_METADATA?: { id: string }
  DB?: D1Database
  KV: KVNamespace
  UPDATE_QUEUE: Queue<unknown>
  GHOST_QUEUE?: Queue<unknown>
  GHOST_DB?: D1Database
  AI?: any
  ENVIRONMENT: string
  BAD_TYPE_VAR?: number
  PG_MIRROR_HMAC_KEY?: string
  JWT_SECRET: string
}
`

  const result = evaluateBindingsContract(sampleToml, sampleTypes)
  assert.deepEqual(result.missingBindings, ['ARTIFACTS'])
  assert.deepEqual(result.missingVars, ['FOO_X'])
  assert.deepEqual(result.nonStringVars, ['BAD_TYPE_VAR (number)'])
  assert.deepEqual(result.extraTypedBindings, ['GHOST_DB: D1Database', 'GHOST_QUEUE: Queue<unknown>'])
})
