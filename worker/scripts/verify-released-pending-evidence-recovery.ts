#!/usr/bin/env npx tsx
/**
 * Local Read-Only Verification CLI for Board #1036 (Released-Pending Evidence Recovery Proposal).
 *
 * Runs `auditReleasedPendingEvidenceClosure` against Cloudflare D1 / R2 using the strict
 * fail-closed read-only wrappers from `dryrun-strategy-neutral-relabel.ts`:
 * - Rejects ANY non-SELECT SQL, D1 batch/exec/run/dump, R2 put/delete/list, KV put/delete, or Queue send.
 * - Refuses to run during TW 01:00-07:00 learning freeze window.
 * - Performs ZERO writes; produces sanitized JSON + Markdown evidence for M1-c to present to Wei.
 *
 * Usage:
 *   npx tsx scripts/verify-released-pending-evidence-recovery.ts --date 2026-11-11 \
 *     --out ../.claude-scratch/m1c/card-1036/verify_20261111.json \
 *     --md-out ../.claude-scratch/m1c/card-1036/verify_20261111.md
 *
 * Env vars (required for live run):
 *   CF_ACCOUNT_ID (or CLOUDFLARE_ACCOUNT_ID)
 *   CF_API_TOKEN  (or CLOUDFLARE_API_TOKEN)
 * Optional overrides (default to IDs parsed from worker/wrangler.toml):
 *   CF_D1_LEARNING_DB_ID, CF_D1_OPS_DB_ID, CF_R2_ARTIFACTS_BUCKET
 * Optional when `--r2-transport worker`:
 *   STOCKVISION_WORKER_URL, STOCKVISION_AUTH_TOKEN
 */

import { mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import type { Bindings } from '../src/types'
import { isLearningWriteFreezeWindowTw } from '../src/lib/strategyNeutralRelabel'
import {
  auditReleasedPendingEvidenceClosure,
  type ReleasedPendingRecoveryAuditResult,
} from '../src/lib/strategyEvidenceReleasedPendingRecovery'
import {
  RestAtomicArtifactReader,
  RestD1Database,
} from '../src/node-runner/cloudflareRestBindings'
import {
  CloudflareApiReadOnlyR2Client,
  LEARNING_FREEZE_WINDOW_ABORT_REASON,
  WorkerProxyReadOnlyR2Client,
  createReadOnlyAuditStats,
  createReadOnlyD1Database,
  createReadOnlyKVNamespace,
  createReadOnlyQueue,
  createReadOnlyR2Bucket,
  parseWranglerReadOnlyConfig,
  type ReadOnlyR2Like,
} from './dryrun-strategy-neutral-relabel'

export interface LocalReleasedPendingRecoveryVerifySummary {
  mode: 'local_readonly_released_pending_recovery_verify'
  read_only: true
  ok: boolean
  freeze_window_aborted: boolean
  abort_reason: string | null
  signal_date: string
  r2_transport: 'cf-api' | 'worker' | 'injected'
  read_only_audit: {
    d1_select_queries: number
    d1_blocked_writes: number
    r2_get_calls: number
    r2_head_calls: number
    r2_blocked_writes: number
    kv_get_calls: number
    kv_blocked_writes: number
    queue_blocked_writes: number
  }
  audit: ReleasedPendingRecoveryAuditResult | null
}

export async function runLocalReleasedPendingRecoveryVerify(
  env: {
    LEARNING_DB: D1Database
    OPS_DB: D1Database
    ARTIFACTS: ReadOnlyR2Like
    MULTI_D1_ACTIVE_DOMAINS?: string
    MULTI_D1_STRICT?: string
  },
  options: {
    signalDate: string
    requireNeutralRelabelStamp?: boolean
    r2Transport?: 'cf-api' | 'worker' | 'injected'
    /** Test-only clock injection (not exposed via CLI flags or env vars). */
    nowMs?: () => number
  },
): Promise<LocalReleasedPendingRecoveryVerifySummary> {
  const signalDate = String(options.signalDate ?? '').trim()
  const stats = createReadOnlyAuditStats()
  const readOnlyLearningDb = createReadOnlyD1Database(env.LEARNING_DB, stats)
  const readOnlyOpsDb = createReadOnlyD1Database(env.OPS_DB, stats)
  const readOnlyArtifacts = createReadOnlyR2Bucket(env.ARTIFACTS, stats)
  const readOnlyKv = createReadOnlyKVNamespace(null, stats)
  const readOnlyQueue = createReadOnlyQueue(stats)

  const readOnlyEnv = {
    LEARNING_DB: readOnlyLearningDb,
    OPS_DB: readOnlyOpsDb,
    ARTIFACTS: readOnlyArtifacts,
    KV: readOnlyKv,
    UPDATE_QUEUE: readOnlyQueue,
    MULTI_D1_ACTIVE_DOMAINS: env.MULTI_D1_ACTIVE_DOMAINS ?? 'learning,ops,core,market,execution,paper,research',
    MULTI_D1_STRICT: env.MULTI_D1_STRICT ?? 'true',
  } as unknown as Pick<Bindings, 'OPS_DB' | 'LEARNING_DB' | 'ARTIFACTS'>

  const buildAuditCounters = () => ({
    d1_select_queries: stats.d1SelectQueries,
    d1_blocked_writes: stats.d1BlockedWrites,
    r2_get_calls: stats.r2GetCalls,
    r2_head_calls: stats.r2HeadCalls,
    r2_blocked_writes: stats.r2BlockedWrites,
    kv_get_calls: stats.kvGetCalls,
    kv_blocked_writes: stats.kvBlockedWrites,
    queue_blocked_writes: stats.queueBlockedWrites,
  })

  const clockNow = options.nowMs ?? (() => Date.now())
  if (isLearningWriteFreezeWindowTw(new Date(clockNow())).frozen) {
    return {
      mode: 'local_readonly_released_pending_recovery_verify',
      read_only: true,
      ok: false,
      freeze_window_aborted: true,
      abort_reason: LEARNING_FREEZE_WINDOW_ABORT_REASON,
      signal_date: signalDate,
      r2_transport: options.r2Transport ?? 'injected',
      read_only_audit: buildAuditCounters(),
      audit: null,
    }
  }

  const audit = await auditReleasedPendingEvidenceClosure(readOnlyEnv, {
    signalDate,
    ...(options.requireNeutralRelabelStamp === undefined
      ? {}
      : { requireNeutralRelabelStamp: options.requireNeutralRelabelStamp }),
  })
  const blockedTotal = stats.d1BlockedWrites + stats.r2BlockedWrites + stats.kvBlockedWrites + stats.queueBlockedWrites

  return {
    mode: 'local_readonly_released_pending_recovery_verify',
    read_only: true,
    ok: audit.ok && blockedTotal === 0,
    freeze_window_aborted: false,
    abort_reason: blockedTotal > 0 ? `readonly_guard_blocked_writes:${blockedTotal}` : audit.abort_reason,
    signal_date: signalDate,
    r2_transport: options.r2Transport ?? 'injected',
    read_only_audit: buildAuditCounters(),
    audit,
  }
}

export function formatReleasedPendingRecoveryMarkdown(
  summary: LocalReleasedPendingRecoveryVerifySummary,
): string {
  const lines: string[] = [
    `# Released-Pending Evidence Recovery — Read-Only Verification (${summary.signal_date})`,
    '',
    `- **Overall**: \`${summary.ok ? 'PASS (READY FOR WEI APPROVAL)' : 'FAIL-CLOSED (DO NOT APPLY)'}\``,
    `- **Read-Only Guarantee**: \`${summary.read_only}\` (ZERO production writes performed)`,
    ...(summary.freeze_window_aborted
      ? [`- **Freeze Window Guard**: stopped at TW 01:00-07:00 (\`${summary.abort_reason ?? LEARNING_FREEZE_WINDOW_ABORT_REASON}\`)`]
      : []),
    ...(summary.abort_reason && !summary.freeze_window_aborted
      ? [`- **Abort Reason**: \`${summary.abort_reason}\``]
      : []),
    `- **R2 Transport**: \`${summary.r2_transport}\``,
    `- **Read-Only Guard Audit**: D1 SELECTs=\`${summary.read_only_audit.d1_select_queries}\`, blocked D1 writes=\`${summary.read_only_audit.d1_blocked_writes}\`, R2 GETs=\`${summary.read_only_audit.r2_get_calls}\`, blocked R2 writes=\`${summary.read_only_audit.r2_blocked_writes}\`, blocked KV writes=\`${summary.read_only_audit.kv_blocked_writes}\`, blocked Queue writes=\`${summary.read_only_audit.queue_blocked_writes}\``,
  ]
  if (summary.audit) {
    const a = summary.audit
    lines.push(
      `- **Released Floor**: \`${a.released_floor ?? '-'}\``,
      `- **Canonical Producer Run ID**: \`${a.producer_run_id ?? '-'}\``,
      '',
      '| Check | Result |',
      '| --- | --- |',
      `| Date Past Released Floor | \`${a.checks.date_past_released_floor}\` |`,
      `| Ledger Row Pending | \`${a.checks.ledger_row_pending}\` |`,
      `| Online Matrix & References Complete | \`${a.checks.matrix_and_references_complete}\` |`,
      `| R2 Archived Decision Log Parity | \`${a.checks.archived_decision_log_parity_ok}\` (${a.checks.archived_decision_rows}/${a.checks.expected_cell_count} rows, artifacts=${a.checks.archived_artifact_ids.length}) |`,
      `| Strategy 0193 Relabel Stamp | \`${a.checks.archived_s0193_relabel_stamp_ok}\` |`,
      `| Daily Stats Parity | \`${a.checks.daily_stats_parity_ok}\` |`,
      `| PIT Production Policy Lineage | \`${a.checks.production_policy_lineage_ok}\` |`,
    )
    if (a.closure_plan && a.rollback_plan) {
      lines.push(
        '',
        '## Proposed 1-Row Closure & Rollback Plan (Requires Wei Explicit Go)',
        `- **Target**: \`${a.closure_plan.target_domain}.${a.closure_plan.target_table}\` (\`${a.closure_plan.affected_rows}\` row)`,
        `- **Apply CAS WHERE**: \`signal_date='${a.closure_plan.where.signal_date}' AND status='${a.closure_plan.where.expected_status}' AND updated_at='${a.closure_plan.where.expected_updated_at}'\``,
        `- **Target Labeler Version**: \`${a.closure_plan.set.labeler_version}\``,
        `- **Pre-Change 19-Column SHA-256**: \`${a.rollback_plan.pre_change_row_sha256}\``,
      )
    }
  }
  return `${lines.join('\n')}\n`
}

export interface ParsedVerifyCliArgs {
  date: string | null
  allowUnstamped0193: boolean
  outPath: string | null
  mdOutPath: string | null
  r2Transport: 'cf-api' | 'worker'
  wranglerTomlPath: string | null
  help: boolean
}

export function parseVerifyCliArgs(argv: string[]): ParsedVerifyCliArgs {
  let date: string | null = null
  let allowUnstamped0193 = false
  let outPath: string | null = null
  let mdOutPath: string | null = null
  let r2Transport: 'cf-api' | 'worker' = 'cf-api'
  let wranglerTomlPath: string | null = null
  let help = false

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i]
    if (arg === '--help' || arg === '-h') {
      help = true
    } else if (arg === '--date') {
      date = argv[++i]?.trim() ?? null
      if (!date) throw new Error('--date requires YYYY-MM-DD')
    } else if (arg.startsWith('--date=')) {
      date = arg.slice('--date='.length).trim() || null
    } else if (arg === '--allow-unstamped-0193') {
      allowUnstamped0193 = true
    } else if (arg === '--out') {
      outPath = argv[++i] ?? null
      if (!outPath) throw new Error('--out requires a file path')
    } else if (arg.startsWith('--out=')) {
      outPath = arg.slice('--out='.length).trim()
    } else if (arg === '--md-out') {
      mdOutPath = argv[++i] ?? null
      if (!mdOutPath) throw new Error('--md-out requires a file path')
    } else if (arg.startsWith('--md-out=')) {
      mdOutPath = arg.slice('--md-out='.length).trim()
    } else if (arg === '--r2-transport') {
      const val = argv[++i]
      if (val !== 'cf-api' && val !== 'worker') {
        throw new Error(`--r2-transport must be 'cf-api' or 'worker' (got ${String(val)})`)
      }
      r2Transport = val
    } else if (arg.startsWith('--r2-transport=')) {
      const val = arg.slice('--r2-transport='.length).trim()
      if (val !== 'cf-api' && val !== 'worker') {
        throw new Error(`--r2-transport must be 'cf-api' or 'worker' (got ${val})`)
      }
      r2Transport = val
    } else if (arg === '--wrangler-toml') {
      wranglerTomlPath = argv[++i] ?? null
      if (!wranglerTomlPath) throw new Error('--wrangler-toml requires a file path')
    } else if (arg.startsWith('--wrangler-toml=')) {
      wranglerTomlPath = arg.slice('--wrangler-toml='.length).trim()
    } else {
      throw new Error(`Unknown argument: ${arg}`)
    }
  }

  return { date, allowUnstamped0193, outPath, mdOutPath, r2Transport, wranglerTomlPath, help }
}

function firstNonEmptyEnv(...names: string[]): string | null {
  for (const name of names) {
    const val = process.env[name]?.trim()
    if (val) return val
  }
  return null
}

function requireFirstEnv(...names: string[]): string {
  const val = firstNonEmptyEnv(...names)
  if (!val) throw new Error(`Missing required env var: ${names.join(' or ')}`)
  return val
}

function writeTextFileWithDirs(filePath: string, content: string): void {
  const abs = resolve(filePath)
  mkdirSync(dirname(abs), { recursive: true })
  writeFileSync(abs, content, 'utf8')
}

async function main(): Promise<void> {
  const parsed = parseVerifyCliArgs(process.argv.slice(2))
  if (parsed.help) {
    process.stdout.write(
      [
        'Usage: npx tsx scripts/verify-released-pending-evidence-recovery.ts --date YYYY-MM-DD [options]',
        '  --date YYYY-MM-DD              Target released pending signal_date (e.g. 2026-11-11)',
        '  --allow-unstamped-0193         Skip 0193 neutral_relabel stamp check (Option B inspection only)',
        '  --out <path>                   Write JSON audit report + closure/rollback plans to path',
        '  --md-out <path>                Write Markdown summary report to path',
        '  --r2-transport cf-api|worker   R2 read transport (default: cf-api)',
        '  --wrangler-toml <path>         Path to worker/wrangler.toml for default binding IDs',
        '',
      ].join('\n'),
    )
    return
  }

  if (!parsed.date || !/^\d{4}-\d{2}-\d{2}$/.test(parsed.date)) {
    throw new Error('Required --date YYYY-MM-DD (e.g. --date 2026-11-11)')
  }

  const scriptDir = dirname(fileURLToPath(import.meta.url))
  const wranglerPath = parsed.wranglerTomlPath
    ? resolve(parsed.wranglerTomlPath)
    : resolve(scriptDir, '../wrangler.toml')
  const wranglerCfg = parseWranglerReadOnlyConfig(readFileSync(wranglerPath, 'utf8'))

  const accountId = requireFirstEnv('CF_ACCOUNT_ID', 'CLOUDFLARE_ACCOUNT_ID')
  const apiToken = requireFirstEnv('CF_API_TOKEN', 'CLOUDFLARE_API_TOKEN')

  const learningDbId = firstNonEmptyEnv('CF_D1_LEARNING_DB_ID', 'D1_LEARNING_ID') ?? wranglerCfg.d1Databases.LEARNING_DB
  const opsDbId = firstNonEmptyEnv('CF_D1_OPS_DB_ID', 'D1_OPS_ID') ?? wranglerCfg.d1Databases.OPS_DB
  const r2BucketName = firstNonEmptyEnv('CF_R2_ARTIFACTS_BUCKET') ?? wranglerCfg.r2Buckets.ARTIFACTS

  if (!learningDbId || !opsDbId) {
    throw new Error('Missing D1 database IDs for LEARNING_DB or OPS_DB')
  }

  const makeRestD1 = (databaseId: string) => new RestD1Database({
    accountId,
    databaseId,
    apiToken,
    maxRetries: 3,
  })

  let r2Client: ReadOnlyR2Like
  if (parsed.r2Transport === 'worker') {
    r2Client = new WorkerProxyReadOnlyR2Client(RestAtomicArtifactReader.fromEnv())
  } else {
    if (!r2BucketName) throw new Error('Missing R2 bucket name for ARTIFACTS')
    r2Client = new CloudflareApiReadOnlyR2Client({
      accountId,
      bucketName: r2BucketName,
      apiToken,
      maxRetries: 3,
    })
  }

  const summary = await runLocalReleasedPendingRecoveryVerify(
    {
      LEARNING_DB: makeRestD1(learningDbId),
      OPS_DB: makeRestD1(opsDbId),
      ARTIFACTS: r2Client,
    },
    {
      signalDate: parsed.date,
      ...(parsed.allowUnstamped0193 ? { requireNeutralRelabelStamp: false } : {}),
      r2Transport: parsed.r2Transport,
    },
  )

  const markdown = formatReleasedPendingRecoveryMarkdown(summary)
  const jsonText = `${JSON.stringify(summary, null, 2)}\n`

  if (parsed.outPath) writeTextFileWithDirs(parsed.outPath, jsonText)
  if (parsed.mdOutPath) writeTextFileWithDirs(parsed.mdOutPath, markdown)

  process.stdout.write(markdown)
  if (!summary.ok) {
    process.exitCode = 1
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  main().catch((error) => {
    process.stderr.write(
      `verify-released-pending-evidence-recovery failed: ${error instanceof Error ? error.message : String(error)}\n`,
    )
    process.exitCode = 1
  })
}
