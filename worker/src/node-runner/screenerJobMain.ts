import type { Bindings } from '../types'
import { databaseForDataDomain } from '../lib/dataDomainRegistry'
import { runWithDbRouting } from '../lib/pgD1Adapter'
import { withNodeSpoolLearningMirror } from '../lib/learningMirrorNodeSpool'
import { NODE_SCREENER_LEARNING_WRITE_TABLES } from '../lib/learningMirrorRouting'
import { runBottomUpScreener } from '../lib/marketScreener'
import { screenerEvidenceMode } from './screenerEvidenceMode'
import { assertAllocatorContractRunDate } from './allocatorContractGuard'
import {
  RestD1Database,
  RestEvidenceArtifactWriter,
  RestKVNamespace,
  createNoopQueue,
  createNodeProxyPgExecutor,
  readFrozenNodeProxyRouting,
  type FrozenNodeProxyRouting,
} from './cloudflareRestBindings'

type Args = {
  date?: string
  runId?: string
  json: boolean
}

function parseArgs(argv: string[]): Args {
  const args: Args = { json: false }
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]
    if (arg === '--date') args.date = argv[++i]
    else if (arg === '--run-id') args.runId = argv[++i]
    else if (arg === '--json') args.json = true
  }
  return args
}

function twToday(): string {
  return new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
}

function resolveRunDate(value?: string, fallbackDate = twToday()): string {
  const trimmed = (value || '').trim()
  if (!trimmed) return fallbackDate
  if (!/^\d{4}-\d{2}-\d{2}$/.test(trimmed)) {
    throw new Error(`Invalid screener date: ${trimmed}; expected YYYY-MM-DD`)
  }
  return trimmed
}

function buildBindings(frozenRouting: FrozenNodeProxyRouting | null): Bindings {
  const env = process.env
  return {
    DB: RestD1Database.optionalFromEnv(),
    CORE_DB: RestD1Database.fromEnvForDomain('CF_D1_CORE_DB_ID', 'core', frozenRouting),
    MARKET_DB: RestD1Database.fromEnvForDomain('CF_D1_MARKET_DB_ID', 'market', frozenRouting),
    LEARNING_DB: RestD1Database.fromEnvForDomain('CF_D1_LEARNING_DB_ID', 'learning', frozenRouting),
    OPS_DB: RestD1Database.fromEnvForDomain('CF_D1_OPS_DB_ID', 'ops', frozenRouting),
    EXECUTION_DB: RestD1Database.fromEnvForDomain('CF_D1_EXECUTION_DB_ID', 'execution', frozenRouting),
    PAPER_DB: RestD1Database.fromEnvForDomain('CF_D1_PAPER_DB_ID', 'paper', frozenRouting),
    RESEARCH_DB: RestD1Database.fromEnvForDomain('CF_D1_RESEARCH_DB_ID', 'research', frozenRouting),
    MULTI_D1_ACTIVE_DOMAINS: env.MULTI_D1_ACTIVE_DOMAINS ?? 'learning',
    MULTI_D1_STRICT: env.MULTI_D1_STRICT ?? 'true',
    KV: RestKVNamespace.fromEnv(),
    EVIDENCE_ARTIFACT_WRITER: RestEvidenceArtifactWriter.fromEnv(),
    UPDATE_QUEUE: createNoopQueue(),
    NEWS_QUEUE: createNoopQueue(),
    JWT_SECRET: env.JWT_SECRET ?? '',
    GOOGLE_CLIENT_ID: env.GOOGLE_CLIENT_ID ?? '',
    GOOGLE_CLIENT_SECRET: env.GOOGLE_CLIENT_SECRET ?? '',
    FINMIND_TOKEN: env.FINMIND_TOKEN ?? '',
    ML_SERVICE_URL: env.ML_SERVICE_URL ?? '',
    ML_CONTROLLER_URL: env.ML_CONTROLLER_URL || env.ML_CONTROLLER_PUBLIC_URL || '',
    ML_CONTROLLER_SECRET: env.ML_CONTROLLER_SECRET ?? '',
    ADMIN_EMAIL: env.ADMIN_EMAIL ?? '',
    RESEND_API_KEY: env.RESEND_API_KEY ?? '',
    ENVIRONMENT: env.ENVIRONMENT ?? 'production',
    STOCKVISION_AUTH_TOKEN: env.STOCKVISION_AUTH_TOKEN ?? '',
    DISCORD_WEBHOOK_URL: env.DISCORD_WEBHOOK_URL ?? '',
    FINLAB_DAILY_PRICE_PRIMARY_ENABLED: env.FINLAB_DAILY_PRICE_PRIMARY_ENABLED,
    FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED: env.FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED,
    FINLAB_V4_BACKFILL_MODAL_TRIGGER_ENABLED: env.FINLAB_V4_BACKFILL_MODAL_TRIGGER_ENABLED,
    FINLAB_BACKFILL_YEARS: env.FINLAB_BACKFILL_YEARS,
    FINLAB_BACKFILL_CANONICAL_WINDOW_DAYS: env.FINLAB_BACKFILL_CANONICAL_WINDOW_DAYS,
    FINLAB_BACKFILL_GCS_BUCKET: env.FINLAB_BACKFILL_GCS_BUCKET,
    FINLAB_BACKFILL_GCS_PREFIX: env.FINLAB_BACKFILL_GCS_PREFIX,
    FINLAB_BACKFILL_CANONICAL_START_DATE: env.FINLAB_BACKFILL_CANONICAL_START_DATE,
    FINLAB_BACKFILL_CANONICAL_END_DATE: env.FINLAB_BACKFILL_CANONICAL_END_DATE,
    FINLAB_BACKFILL_CANONICAL_DATASETS: env.FINLAB_BACKFILL_CANONICAL_DATASETS,
    FINLAB_BACKFILL_CANONICAL_LIMIT_PER_DATASET: env.FINLAB_BACKFILL_CANONICAL_LIMIT_PER_DATASET,
    FINLAB_BACKFILL_CANONICAL_D1_CHUNK_SIZE: env.FINLAB_BACKFILL_CANONICAL_D1_CHUNK_SIZE,
    FINLAB_BACKFILL_LANES: env.FINLAB_BACKFILL_LANES,
    FINLAB_BACKFILL_SKIP_DIFF_COUNTS: env.FINLAB_BACKFILL_SKIP_DIFF_COUNTS,
    FINLAB_DAILY_PRICE_CANONICAL_DATASETS: env.FINLAB_DAILY_PRICE_CANONICAL_DATASETS,
    FINLAB_DAILY_PRICE_LANES: env.FINLAB_DAILY_PRICE_LANES,
    FINLAB_DAILY_SOURCE_KEY_SCOPE_JSON: env.FINLAB_DAILY_SOURCE_KEY_SCOPE_JSON,
    FINLAB_DAILY_PRICE_KEY_SCOPE_JSON: env.FINLAB_DAILY_PRICE_KEY_SCOPE_JSON,
    FINLAB_DAILY_PRICE_KEEP_DIFF_COUNTS: env.FINLAB_DAILY_PRICE_KEEP_DIFF_COUNTS,
  } as unknown as Bindings
}

async function funnelRunByProducerId(env: Bindings, date: string, producerRunId: string): Promise<{
  run_id?: string
  universe_count?: number
  candidate_count?: number
  final_count?: number
  emerging_count?: number
} | null> {
  return databaseForDataDomain(env, 'ops').prepare(`
    SELECT run_id, universe_count, candidate_count, final_count, emerging_count
      FROM screener_funnel_runs
     WHERE date = ?
       AND run_id = ?
       AND status = 'success'
  `).bind(date, producerRunId).first<{
    run_id?: string
    universe_count?: number
    candidate_count?: number
    final_count?: number
    emerging_count?: number
  }>()
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2))
  const observedTaipeiDate = twToday()
  const runDate = resolveRunDate(args.date, observedTaipeiDate)
  assertAllocatorContractRunDate(runDate, 'screener node runner')
  const runId = args.runId || `screener-node-${Date.now()}`
  const frozenRouting = readFrozenNodeProxyRouting()
  const baseEnv = buildBindings(frozenRouting)
  const routingOptions = frozenRouting
    ? {
        frozenNodeProxyRouting: {
          strict: frozenRouting.strict,
          domains: frozenRouting.domains,
          pgExecutorResolver: (domain: Parameters<typeof createNodeProxyPgExecutor>[0]) => (
            frozenRouting.domains[domain].engine === 'pg'
              ? createNodeProxyPgExecutor(domain, frozenRouting)
              : null
          ),
        },
      }
    : {}

  await runWithDbRouting(baseEnv, 'job:node-screener', () => withNodeSpoolLearningMirror(
    baseEnv,
    {
      source: 'node:screener',
      runId,
      jobTables: NODE_SCREENER_LEARNING_WRITE_TABLES,
      outboxDb: RestD1Database.fromEnv('CF_D1_OPS_DB_ID'),
    },
    async (env) => {
      const evidenceMode = await screenerEvidenceMode(env, runDate, observedTaipeiDate)
      const startedAt = Date.now()
      const result = await runBottomUpScreener(env, runDate, { producerRunId: runId, evidenceMode })
      const funnel = await funnelRunByProducerId(env, runDate, runId)
      const elapsedMs = Date.now() - startedAt
      const universeCount = Number(funnel?.universe_count ?? 0)
      if (!funnel?.run_id || !Number.isFinite(universeCount) || universeCount <= 0) {
        throw new Error(
          `screener_completion_invalid:run_date=${runDate}:funnel=${funnel?.run_id ? 'present' : 'missing'}:universe=${universeCount}`,
        )
      }

      const summary = [
        `run_id=${runId}`,
        funnel?.run_id ? `screener_funnel_run_id=${funnel.run_id}` : null,
        `universe=${universeCount}`,
        `candidates=${Number(funnel?.candidate_count ?? 0)}`,
        `final=${Number(funnel?.final_count ?? result.candidates.length ?? 0)}`,
        `emerging=${Number(funnel?.emerging_count ?? result.emergingResearchCandidates?.length ?? 0)}`,
        `hot_sectors=${result.hotSectors.length}`,
        `duration_ms=${elapsedMs}`,
      ].filter(Boolean).join(' ')

      const payload = {
        task: 'screener',
        status: 'success',
        summary,
        duration_ms: elapsedMs,
        run_id: runId,
        run_date: runDate,
        metrics: {
          screener_funnel_run_id: funnel?.run_id ?? null,
          universe_count: universeCount,
          candidate_count: Number(funnel?.candidate_count ?? 0),
          final_count: Number(funnel?.final_count ?? result.candidates.length ?? 0),
          emerging_count: Number(funnel?.emerging_count ?? result.emergingResearchCandidates?.length ?? 0),
          hot_sector_count: result.hotSectors.length,
          debug_log_count: result.debugLog?.length ?? 0,
          performance: result.performance ?? null,
        },
      }

      console.log(JSON.stringify(payload))
    },
  ), routingOptions)
}

main().catch((error) => {
  const payload = {
    task: 'screener',
    status: 'error',
    summary: error instanceof Error ? error.message.slice(0, 180) : String(error).slice(0, 180),
    error: error instanceof Error ? error.stack ?? error.message : String(error),
  }
  console.error(payload.error)
  console.log(JSON.stringify(payload))
  process.exitCode = 1
})

// Card #956 (P3 ops 956-ng; deferred from 956-b3 PR #934 because `worker/src/node-runner/`
// triggers `identity=new-grant` in `tools/release/release_admission.py`):
// Additive PG-native SQL constants (D1 runtime untouched). Read-only PK lookup on `ops.screener_funnel_runs`.
export const SCREENER_JOB_MAIN_PG_SQL = {
  funnelRunByProducerId: {
    statementKey: 'ops:read:61eabe408e597706',
    pgSql: `SELECT run_id, universe_count, candidate_count, final_count, emerging_count
  FROM ops.screener_funnel_runs
 WHERE date = $1
   AND run_id = $2
   AND status = 'success'`,
  },
} as const
