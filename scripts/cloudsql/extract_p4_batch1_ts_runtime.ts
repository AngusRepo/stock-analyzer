/**
 * Card #957 (P4 paper Phase 1 Batch 1, CR r1 F4):
 * Runtime TypeScript extractor invoked by `p4_paper_batch1_sql_catalog.py` via `tsx`.
 *
 * Imports the LIVE production TypeScript modules under `<repoRoot>` (argv[2]) and
 * evaluates all exported `*_PG_SQL` constants, `build*PgSql(n)` builders, exported
 * dynamic D1 SQL constants (`BAR_HEALTH_SQL`, `PAPER_GATE_CHECKS_SQL`, `PAPER_GATE_FILLED_SQL`),
 * and dynamic D1 query functions (`positionEhat.ts`) directly — ZERO hand-copied SQL fragments.
 */
import path from 'node:path'
import { pathToFileURL } from 'node:url'

const repoRoot = path.resolve(process.argv[2] ?? path.resolve(__dirname, '../..'))
const arity = Number(process.argv[3] ?? '2')

const TS_FILES = [
  'worker/src/lib/cronOrchestrator.ts',
  'worker/src/lib/p5Recovery.ts',
  'worker/src/lib/paperBarHealth.ts',
  'worker/src/lib/paperCorporateSource.ts',
  'worker/src/lib/paperGateCalibration.ts',
  'worker/src/lib/paperMorningRecovery.ts',
  'worker/src/lib/paperRescoreTasks.ts',
  'worker/src/lib/pendingBuyDisplayContext.ts',
  'worker/src/lib/pendingBuyExecutionPreview.ts',
  'worker/src/lib/positionEhat.ts',
  'worker/src/lib/accountRiskState.ts',
  'worker/src/lib/l4DistributionClosure.ts',
  'worker/src/lib/premarketPublicationReceipt.ts',
  'worker/src/monitoring/paperNav.ts',
  'worker/src/lib/premarketInfraHaltRebuild.ts',
] as const

async function loadModule(relPath: string): Promise<Record<string, unknown>> {
  const full = path.join(repoRoot, relPath)
  const url = pathToFileURL(full).href
  return (await import(url)) as Record<string, unknown>
}

async function main() {
  const pgConsts: Record<string, Record<string, string>> = {}
  const pgBuilders: Record<string, Record<string, string>> = {}
  const runtimeD1ByKey: Record<string, string> = {}

  const modules: Record<string, Record<string, unknown>> = {}
  for (const rel of TS_FILES) {
    const mod = await loadModule(rel)
    modules[rel] = mod
    pgConsts[rel] = {}
    pgBuilders[rel] = {}
    for (const [name, val] of Object.entries(mod)) {
      if (name.endsWith('_PG_SQL') && typeof val === 'string') {
        pgConsts[rel][name] = val
      } else if (/^build.*PgSql$/.test(name) && typeof val === 'function') {
        pgBuilders[rel][`${name}(${arity})`] = String((val as (n: number) => string)(arity))
      }
    }
  }

  // Live runtime D1 SQL from exported TS constants (zero hand-copied fragments)
  const barMod = modules['worker/src/lib/paperBarHealth.ts']
  runtimeD1ByKey['paper:read:3e8ed2134bbafd10'] = String(barMod.BAR_HEALTH_SQL)
  runtimeD1ByKey['paper:read:ba247d7c8877e6c1'] = String(barMod.OR_RANGE_SUBSCRIBED_SQL)

  const gateMod = modules['worker/src/lib/paperGateCalibration.ts']
  runtimeD1ByKey['paper:read:5d90121adf177d1d'] = String(gateMod.PAPER_GATE_CHECKS_SQL)
  runtimeD1ByKey['paper:read:c13c787073210291'] = String(gateMod.PAPER_GATE_FILLED_SQL)

  // Live runtime D1 SQL from positionEhat.ts query functions via capturing D1Like stub
  const ehatMod = modules['worker/src/lib/positionEhat.ts'] as {
    readHeadPlanTargets: (db: unknown, symbols: string[]) => Promise<unknown>
    readEntryPlanTargets: (db: unknown, refs: Map<string, { plan_id: string }>) => Promise<unknown>
    readDecayChecks: (db: unknown, symbols: string[], since: string) => Promise<unknown>
  }
  const makeCaptureDb = () => {
    const captured: string[] = []
    const db = {
      prepare(sql: string) {
        captured.push(sql)
        return {
          bind() {
            return {
              all: async () => ({ results: [] }),
              first: async () => null,
              run: async () => ({ meta: { changes: 0 } }),
            }
          },
        }
      },
    }
    return { db, captured }
  }

  const hCap = makeCaptureDb()
  await ehatMod.readHeadPlanTargets(hCap.db, ['2330', '2317'])
  if (hCap.captured.length !== 1) throw new Error(`Expected 1 SQL from readHeadPlanTargets, got ${hCap.captured.length}`)
  runtimeD1ByKey['paper:read:eabd06efbe60a1dc'] = hCap.captured[0]

  const eCap = makeCaptureDb()
  await ehatMod.readEntryPlanTargets(eCap.db, new Map([['2330', { plan_id: 'a'.repeat(64) }]]))
  if (eCap.captured.length !== 1) throw new Error(`Expected 1 SQL from readEntryPlanTargets, got ${eCap.captured.length}`)
  runtimeD1ByKey['paper:read:9cc18f7ed882322a'] = eCap.captured[0]

  const dCap = makeCaptureDb()
  await ehatMod.readDecayChecks(dCap.db, Array.from({ length: arity }, (_, i) => `233${i}`), '2026-12-20')
  if (dCap.captured.length !== 1) throw new Error(`Expected 1 SQL from readDecayChecks, got ${dCap.captured.length}`)
  runtimeD1ByKey['paper:read:6112cee19acb702d'] = dCap.captured[0]

  process.stdout.write(JSON.stringify({ pgConsts, pgBuilders, runtimeD1ByKey }))
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
