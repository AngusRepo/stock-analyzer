/** Read-only Node host for the unchanged full-population Atomic replay kernel.
 * Cloud SQL Stage 1 (S1-2, SPEC §3.3, SECURITY_REVIEW §10-3, CR r1 F3 SA ruling):
 * preserves `atomic_population_read_only` (read-only OPS guard only, 0 spool files);
 * any non-SELECT D1 attempt records an ops outbox `unmirrored_context` marker + stderr alert
 * and fails closed with `atomic_population_read_only`. */
import { readFileSync } from 'node:fs'
import { webcrypto } from 'node:crypto'
import { replayCanonicalAtomicPopulation } from '../lib/atomicStrategySource'
import { createAtomicReadOnlyDetectionD1 } from '../lib/learningMirrorRecorder'
import { runWithDbRouting } from '../lib/pgD1Adapter'
import {
  RestAtomicArtifactReader,
  RestD1Database,
  createNodeProxyPgExecutor,
  readFrozenNodeProxyRouting,
} from './cloudflareRestBindings'
import type { Bindings } from '../types'

if (!globalThis.crypto) Object.defineProperty(globalThis, 'crypto', { value: webcrypto })
console.log = console.warn = () => undefined
async function main() {
  const input = JSON.parse(readFileSync(0, 'utf8'))
  if (!input || !['decisionDeadline,producerRunId,signalDate', 'continuations,decisionDeadline,producerRunId,signalDate']
    .includes(Object.keys(input).sort().join(','))) throw new Error('atomic_source_request_identity_invalid')
  const frozenRouting = readFrozenNodeProxyRouting()
  const ops = RestD1Database.fromEnvForDomain('CF_D1_OPS_DB_ID', 'ops', frozenRouting)
  const detection = createAtomicReadOnlyDetectionD1(ops, {
    source: 'node:atomic',
    outboxDb: RestD1Database.fromEnv('CF_D1_OPS_DB_ID'),
    logger: {
      warn: (msg) => { process.stderr.write(`${msg}\n`) },
      error: (msg) => { process.stderr.write(`${msg}\n`) },
    },
  })
  const readOnly = new Proxy(
    {
      prepare(sql: string) {
        if (!/^\s*SELECT\b/i.test(sql)) {
          detection.recordViolation('non_select_prepare', sql)
          throw new Error('atomic_population_read_only')
        }
        return ops.prepare(sql)
      },
    } as unknown as D1Database,
    {
      get(target, prop) {
        if (prop === 'prepare') return target.prepare
        return Reflect.get(detection.db, prop, detection.db)
      },
    },
  )
  const reader = RestAtomicArtifactReader.fromEnv()
  const env = { DB: readOnly, OPS_DB: readOnly, MULTI_D1_ACTIVE_DOMAINS: 'ops', MULTI_D1_STRICT: 'true',
    ARTIFACTS: { async get(key: string) { const body = await reader.read(key)
      return body == null ? null : { text: async () => body } } } } as unknown as Bindings
  let result: Awaited<ReturnType<typeof replayCanonicalAtomicPopulation>>
  try {
    result = frozenRouting
      ? await runWithDbRouting(
          env,
          'job:node-atomic-population',
          () => replayCanonicalAtomicPopulation(env, input),
          {
            frozenNodeProxyRouting: {
              strict: frozenRouting.strict,
              domains: frozenRouting.domains,
              pgExecutorResolver: (domain) => (
                frozenRouting.domains[domain].engine === 'pg'
                  ? createNodeProxyPgExecutor(domain, frozenRouting)
                  : null
              ),
            },
          },
        )
      : await replayCanonicalAtomicPopulation(env, input)
  } finally {
    await detection.flushPendingMarkers()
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
