/** Read-only Node host for the unchanged full-population Atomic replay kernel.
 * Cloud SQL Stage 1 (S1-2, SPEC §3.3, SECURITY_REVIEW §10-3): detection-only mode on LEARNING_DB
 * (0 spool files; any unexpected learning write writes ops outbox `unmirrored_context` + stderr alert). */
import { readFileSync } from 'node:fs'
import { webcrypto } from 'node:crypto'
import { replayCanonicalAtomicPopulation } from '../lib/atomicStrategySource'
import { createAtomicLearningDetectionD1 } from '../lib/learningMirrorRecorder'
import { resolveLearningMirrorRouting } from '../lib/learningMirrorRouting'
import { RestAtomicArtifactReader, RestD1Database, RestKVNamespace } from './cloudflareRestBindings'
import type { Bindings } from '../types'

if (!globalThis.crypto) Object.defineProperty(globalThis, 'crypto', { value: webcrypto })
console.log = console.warn = () => undefined
async function main() {
  const input = JSON.parse(readFileSync(0, 'utf8'))
  if (!input || !['decisionDeadline,producerRunId,signalDate', 'continuations,decisionDeadline,producerRunId,signalDate']
    .includes(Object.keys(input).sort().join(','))) throw new Error('atomic_source_request_identity_invalid')
  const ops = RestD1Database.fromEnv('CF_D1_OPS_DB_ID')
  const readOnly = { prepare(sql: string) {
    if (!/^\s*SELECT\b/i.test(sql)) throw new Error('atomic_population_read_only')
    return ops.prepare(sql)
  } } as D1Database
  const reader = RestAtomicArtifactReader.fromEnv()
  let learningDb: D1Database | undefined
  let flushAtomicDetectionMarkers: (() => Promise<void>) | null = null
  if (process.env.CF_D1_LEARNING_DB_ID?.trim()) {
    const rawLearning = RestD1Database.fromEnv('CF_D1_LEARNING_DB_ID')
    let optionalKv: KVNamespace | null = null
    if (process.env.CF_KV_NAMESPACE_ID?.trim()) {
      try {
        optionalKv = RestKVNamespace.fromEnv()
      } catch {
        optionalKv = null
      }
    }
    const routing = optionalKv
      ? await resolveLearningMirrorRouting({ KV: optionalKv }, { logger: { warn: (msg) => { process.stderr.write(`${msg}\n`) } } })
      : null
    // Detection mode arms when routing is `dual_write_read_d1` (or when KV is absent in isolated hosts);
    // never spools to disk (zero filesystem spooling).
    if (!routing || routing.enabled) {
      const detection = createAtomicLearningDetectionD1(rawLearning, ops, {
        source: 'node:atomic',
        kv: optionalKv,
        logger: {
          warn: (msg) => { process.stderr.write(`${msg}\n`) },
          error: (msg) => { process.stderr.write(`${msg}\n`) },
        },
      })
      learningDb = detection.db
      flushAtomicDetectionMarkers = detection.flushPendingMarkers
    }
  }
  const env = { DB: readOnly, OPS_DB: readOnly, ...(learningDb ? { LEARNING_DB: learningDb } : {}),
    MULTI_D1_ACTIVE_DOMAINS: 'ops', MULTI_D1_STRICT: 'true',
    ARTIFACTS: { async get(key: string) { const body = await reader.read(key)
      return body == null ? null : { text: async () => body } } } } as unknown as Bindings
  let result: Awaited<ReturnType<typeof replayCanonicalAtomicPopulation>>
  try {
    result = await replayCanonicalAtomicPopulation(env, input)
  } finally {
    if (flushAtomicDetectionMarkers) await flushAtomicDetectionMarkers()
  }
  // Bound stdout buffering and V8's maximum single-string length. The wire
  // value remains exactly JSON.stringify(result), including every replacement.
  async function write(text: string) {
    if (!process.stdout.write(text)) await new Promise<void>(resolve => process.stdout.once('drain', resolve))
  }
  await write('{')
  for (const [index, key] of Object.keys(result).entries()) {
    await write((index ? ',' : '') + JSON.stringify(key) + ':')
    const value = (result as unknown as Record<string, unknown>)[key]
    if (Array.isArray(value)) {
      await write('[')
      for (const [i, row] of value.entries()) await write((i ? ',' : '') + JSON.stringify(row))
      await write(']')
    } else await write(JSON.stringify(value))
  }
  await write('}')
}
main().catch(error => { process.stderr.write(String(error?.message ?? error)); process.exitCode = 1 })
