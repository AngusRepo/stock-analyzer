/**
 * schedulerRunLogger.ts - Scheduler run result persistence and alerting
 */

import { resolveReportDeliveryChannel, type ReportDeliveryEnv } from './reportDeliveryChannel'
import { opsRuntimeEnv, opsRuntimeTicket } from './opsRuntimeScope'
import { recordSchedulerRunChainStage } from './opsChainStageState'

export type SchedulerRunStatus = 'success' | 'error' | 'blocked' | 'skipped' | 'triggered' | 'running' | 'waiting'

export interface SchedulerRunLogEntry {
  task: string
  status: SchedulerRunStatus
  summary: string
  details?: string[]
  duration_ms: number
  timestamp: string
  run_id?: string
  attempt_id?: string
  run_date?: string
  run_scope?: 'live_canonical' | 'historical_replay' | 'derived'
  error?: string
  /** Optional dedup scope suffix (e.g. 'daily' | 'weekly') separating operator alerts on the same day. */
  alert_dedup_scope?: string
  /** ISO time before which a running entry is parked on a scheduled dispatch, not stalled. */
  wait_until?: string
}

export interface SchedulerRunLogReadOptions {
  legacyFallback?: boolean
  directFallback?: boolean
}

type SchedulerRunResultInput = Omit<SchedulerRunLogEntry, 'task' | 'timestamp'> & {
  date?: string
  run_date?: string
  strict?: boolean
  supersedePrevious?: boolean
  /** Optional structured scope (e.g. `daily` | `weekly`) appended to alert dedup key (SPEC §11-3/§12-3). */
  alert_dedup_scope?: string
}

const ALERT_DEDUP_SCOPE_RE = /^[a-z0-9_-]{1,32}$/

export function buildSchedulerAlertDedupKey(
  task: string,
  today: string,
  options: {
    scopeOnlyEnv: boolean
    isCritical: boolean
    runKey?: string
    summary?: string
    error?: string
    alertDedupScope?: string
  },
): string {
  const rawScope = typeof options.alertDedupScope === 'string' ? options.alertDedupScope.trim().toLowerCase() : ''
  let safeScope = ALERT_DEDUP_SCOPE_RE.test(rawScope) ? rawScope : ''
  if (!safeScope && task === 'pg-mirror-parity') {
    const modeMatch = /\bmode=(daily|weekly)\b/i.exec(`${options.summary ?? ''} ${options.error ?? ''}`)
    if (modeMatch) {
      safeScope = modeMatch[1].toLowerCase()
    }
  }
  const scopedTask = safeScope ? `${task}:${safeScope}` : task
  return options.scopeOnlyEnv && options.isCritical && options.runKey
    ? `cron:alert:${scopedTask}:${today}:${options.runKey}`
    : `cron:alert:${scopedTask}:${today}`
}

const TASK_NAMES: Record<string, string> = {
  'pre-market-warmup': 'Pre-market Warmup',
  'market-close-refresh': 'Market Close Refresh',
  'evening-chain': 'Evening Chain',
  update: 'Market Data Update',
  'indicator-queue': 'Indicator Queue',
  'indicator-queue-watchdog': 'Indicator Queue Recovery Watchdog',
  'ml-warmup': 'ML Warmup',
  'post-pipeline-chain': 'Post Pipeline Chain',
  'post-verify-chain': 'Post Verify Chain',
  'post-screener-pipeline': 'Post Screener Pipeline Continuation',
  'dataset-snapshot-export': 'Dataset Snapshot Export',
  'postclose-research-dispatch': 'Post-close Research Dispatch',
  'linucb-reward-ledger': 'LinUCB Reward Ledger',
  'adaptive-meta-policy-replay': 'Adaptive Meta Policy Replay',
  'linucb-multiplier-replay': 'LinUCB Multiplier Replay',
  'meta-learning-shadow': 'Meta Learning Shadow',
  'strategy-learning': 'Strategy Learning',
  'ga-shadow-daily': 'GA Frozen Shadow Daily',
  'strategy-learning-watchdog': 'Strategy Learning Recovery Watchdog',
  's12-replay-backfill': 'S12 Replay Backfill',
  pipeline: 'Pipeline',
  'ml-predict': 'ML Predict',
  recommendation: 'Daily Recommendation',
  screener: 'Screener',
  'screener-v2': 'Screener V2 Job Trigger',
  'screener-v2-watchdog': 'Screener V2 Same-day Recovery',
  'us-leading': 'US Leading',
  'news-analyst': 'News Analyst',
  'morning-setup': 'Morning Setup',
  'premarket-evidence-watchdog': 'Premarket Evidence Recovery',
  'daily-snapshot': 'Daily Snapshot',
  'live-daily-snapshot': 'Live Daily Snapshot',
  adapt: 'Adapt Params',
  'daily-report': 'Daily Report',
  'paper-intraday-cache-clear': 'Paper Intraday Cache Clear',
  'paper-active-postmarket': 'Paper Active Postmarket',
  'obsidian-daily': 'Obsidian Notes',
  'obsidian-sync': 'Obsidian Sync',
  'regime-compute': 'HMM Regime',
  'regime-shadow-v4-daily': 'HMM v4 Shadow Daily',
  'verify-v2': 'Verify (V2 LangGraph)',
  'twse-holiday-sync': 'TWSE Holiday Sync',
  'mops-openapi-archive': 'MOPS OpenAPI Daily Archive',
  'pg-mirror-catchup': 'PG Mirror Outbox Catch-up',
  'pg-mirror-parity': 'PG Mirror Parity Check',
  'audit-json-retention': 'Audit JSON Retention',
  'retention-archive-only': 'Retention Archive Only',
  'retention-hot-window-drain': 'Retention Hot Window Drain Preflight',
  'artifact-reconcile': 'Artifact Reconcile',
  'legacy-evidence-migration': 'Legacy Evidence Migration',
  'legacy-strategy-evidence-migration': 'Legacy Strategy Evidence Migration',
  'legacy-hot-data-retirement': 'Legacy Hot Data Retirement',
  'd1-evidence-scrub': 'D1 Evidence Scrub',
  'r2-retention-sweep': 'R2 Retention Sweep',
  'orphan-reachability-gc': 'Orphan Reachability GC',
  'storage-health-check': 'Storage Health Check',
  'storage-health-gate': 'Storage Health Check (Legacy Alias)',
  'storage-integrity-audit': 'Storage Integrity Audit',
  'kv-config-drift': 'KV Config Drift',
  'paper-or-range-audit': 'Paper OR Range Audit',
  'tw-news-ingest': 'TW News Ingest (evening)',
  'tw-news-ingest-premarket': 'TW News Ingest (premarket)',
  'tw-news-official-daily': 'TW Official Material Information (daily)',
  'storage-capacity-report': 'Storage Capacity Report',
  'learning-retention-readiness': 'Learning Ten-Year Retention Readiness',
  'strategy-learning-finalize': 'Strategy Learning Finalizer',
  'data-domain-shadow-backfill': 'Data Domain Shadow Backfill',
  'data-domain-shadow-backfill-next': 'Multi-D1 Sequential Backfill',
  'intraday-check': 'Limit Buy + SL/TP',
  'live-intake': 'Live Intake (09:00-13:30)',
  'live-intake-close': 'Live Intake Close (13:35)',
  'intraday-rescore': '出場規則檢查',
  'rescore-10': '出場規則檢查 10:00',
  'rescore-11': '出場規則檢查 11:00',
  'rescore-12': '出場規則檢查 12:00',
  'rescore-1230': '出場規則檢查 12:30',
  'eod-exit': 'EOD Exit',
  'post-close-price-refresh': 'Post-close Price Refresh',
  'weekly-audit': 'Weekly Audit',
  'weekly-readiness': 'Weekly Readiness',
  's12-smcvwap-calibration': 'S12 SMC/VWAP Calibration',
  'model-ic-rolling': 'Model IC Rolling',
  'model-ic-full-check': 'Model IC Full Check',
  'finlab-v4-backfill': 'FinLab V4 Backfill',
  'finlab-backfill-watchdog': 'FinLab Pending Watchdog',
  'allocator-ev-lifecycle-watchdog': 'Allocator EV Lifecycle Watchdog',
  'active8-oof-daily': 'Active-8 OOF Daily Materialize',
  'active8-oof-weekly': 'Active-8 OOF Weekly Cohort',
  'active8-oof-monthly': 'Active-8 OOF Monthly Cohort',
  'weekly-cleanup': 'Weekly Cleanup',
  'external-evidence': 'External Evidence',
  'weekly-backtest': 'Weekly Backtest/MC',
  'corporate-history-weekly': 'Corporate History Weekly Export',
  'alpha-quality': 'Alpha Quality',
  'weekly-optuna': 'Weekly Optuna',
  'allocator-ev-feature-snapshot-backfill': 'Allocator EV Feature Snapshot Backfill',
  'allocator-ev-readiness': 'Allocation Readiness',
  'opb-arm-prior-refresh': 'OPB Arm Prior Refresh',
  'l4-alpha-ev-refresh': 'L4 Alpha EV Refresh',
  'allocator-ev-fusion-refresh': 'Allocator EV Fusion Refresh',
  'monthly-opb-arm-prior-refresh': 'Monthly OPB Arm Prior Refresh',
  'sector-leaders': 'Sector Leaders',
  'finlab-taxonomy-refresh': 'FinLab Taxonomy Refresh',
  'finlab-revenue-monthly': 'FinLab Monthly Revenue Release',
  'finlab-fundamental-quarterly': 'FinLab Quarterly Fundamentals Release',
  'monthly-optuna': 'Monthly Optuna',
  'monthly-l4-alpha-ev-refresh': 'Monthly L4 Alpha EV Refresh',
  'monthly-allocator-ev-fusion-refresh': 'Monthly Allocator EV Fusion Refresh',
  'monthly-strategy-mining': 'Monthly Strategy Mining',
  'monthly-readiness': 'Monthly Readiness',
  'optuna-queue': 'Optuna Queue Processor',
  verify: 'Verify (compat alias)',
}

const DAILY_RUN_LOG_TTL_SECONDS = 7 * 86400

export function getSchedulerLogTaskCount(): number {
  return Object.keys(TASK_NAMES).length
}

export function getTaskDisplayName(task: string): string {
  return TASK_NAMES[task] ?? task
}

export function isSchedulerRunStatus(status: unknown): status is SchedulerRunStatus {
  return (
    status === 'success' ||
    status === 'error' ||
    status === 'blocked' ||
    status === 'skipped' ||
    status === 'triggered' ||
    status === 'running' ||
    status === 'waiting'
  )
}

export function classifySchedulerRunSummary(summary: string): SchedulerRunStatus {
  const normalized = summary.trim().toLowerCase()
  if (normalized.includes('not delivered:') || normalized.includes('not_sent:')) return 'skipped'
  if (/\bstatus=blocked\b/.test(normalized)) return 'blocked'
  if (/\bstatus=(?:failed|error)\b/.test(normalized)) return 'error'
  if (/\bstatus=skipped\b/.test(normalized)) return 'skipped'
  if (/\bstatus=(?:pending|spawned|triggered)\b/.test(normalized)) return 'triggered'
  if (/\bstatus=running\b/.test(normalized)) return 'running'
  if (/\bstatus=waiting\b/.test(normalized)) return 'waiting'
  if (
    normalized.startsWith('running') ||
    normalized.includes('started (background)') ||
    normalized.includes('background running')
  ) {
    return 'running'
  }
  if (
    normalized.startsWith('triggered') ||
    normalized.includes('callback expected') ||
    normalized.includes('awaiting callback')
  ) {
    return 'triggered'
  }
  if (
    normalized.startsWith('skip') ||
    normalized.startsWith('skipped') ||
    normalized.startsWith('locked') ||
    normalized.startsWith('maintenance_lease_busy:') ||
    normalized === 'empty' ||
    normalized.startsWith('no ')
  ) {
    return 'skipped'
  }
  if (
    normalized.startsWith('failed') ||
    normalized.startsWith('error') ||
    normalized.includes('failed_validation') ||
    normalized.includes('promotion_failed')
  ) {
    return 'error'
  }
  if (
    normalized.includes('kv=fail') ||
    normalized.includes('kv push failed') ||
    normalized.includes('did not update kv')
  ) {
    return 'error'
  }
  return 'success'
}

// NEW-94: run logs keep object results instead of the first 200 JSON chars, and never store
// credentials. Mask first, then bound the JSON (string results stay as returned) and say how
// much was cut, so a cut can never leave part of a secret behind.
export const SCHEDULER_RUN_SUMMARY_MAX_CHARS = 4_000
// Secret-named Worker vars; *_KEY_SCOPE_JSON style settings are config, not credentials.
const SECRET_ENV_NAME = /TOKEN|SECRET|PASSWORD|PRIVATE|CREDENTIAL|AUTH|WEBHOOK|KEY$/
// Compound names (client_secret, x-api-key, private_key) count; bare *_key names (run_key,
// grant_key) do not. The separator may sit inside escaped JSON (\"access_token\":\"...).
// The prefix is bounded so long hyphenated lists stay linear; a match may start after `_`.
const SECRET_FIELD = String.raw`(?<![A-Za-z0-9])((?:[A-Za-z0-9]{1,64}[_-]){0,6}(?:password|passwd|secret|token|authorization|(?:api|private|secret|access|signing|hmac|digest)[_-]?key))`
const SECRET_SEPARATOR = String.raw`(\\*["']?\s*[=:]\s*)`
const QUOTED_SECRET = new RegExp(SECRET_FIELD + SECRET_SEPARATOR + String.raw`(\\*)(["'])`, 'gi')
const SECRET_TEXT: readonly [RegExp, string][] = [
  [/\b(bearer\s+)[A-Za-z0-9._~+/=-]+/gi, '$1***'],
  [/\b(Basic\s+)[A-Za-z0-9+/]{12,}={0,2}(?![A-Za-z0-9+/=])/g, '$1***'],
  [new RegExp(SECRET_FIELD + SECRET_SEPARATOR + String.raw`(?![\\"'])[^\s"'&,;}\\]+`, 'gi'), '$1$2***'],
  [/(\b[a-z][a-z0-9+.-]{0,31}:\/\/)[^\s/@:]+:[^\s/@]+@/gi, '$1***@'],
]

/**
 * Mask a quoted secret value up to its closing quote at the same escape depth: `"v"` closes on a
 * quote after an even backslash run, `\"v\"` (JSON nested in a string) on `\"` after 1 + 4k
 * backslashes, and so on. An unterminated value (cut text) is masked up to an outer-level quote
 * or a following ` key=` control token, so control text after it stays readable.
 */
function maskQuotedSecrets(text: string): string {
  let out = ''
  let from = 0
  QUOTED_SECRET.lastIndex = 0
  for (let m = QUOTED_SECRET.exec(text); m; m = QUOTED_SECRET.exec(text)) {
    const opener = m[3].length
    const step = 2 * (opener + 1)
    const quote = m[4]
    const valueStart = m.index + m[0].length
    let close = -1
    let outer = -1
    for (let i = valueStart; i < text.length; i++) {
      if (text[i] !== quote) continue
      let run = 0
      while (i - run - 1 >= valueStart && text[i - run - 1] === '\\') run++
      if (run >= opener && (run - opener) % step === 0) { close = i - opener; break }
      if (run < opener) { outer = i - run; break }
    }
    if (close < 0) {
      const token = text.slice(valueStart, outer < 0 ? text.length : outer).search(/\s(?=[A-Za-z_][\w.-]*=)/)
      close = token >= 0 ? valueStart + token : outer >= 0 ? outer : text.length
    }
    out += text.slice(from, valueStart) + '***'
    from = close
    QUOTED_SECRET.lastIndex = Math.max(close, valueStart)
  }
  return out + text.slice(from)
}

function secretEnvValues(env?: object): string[] {
  return Object.entries(env ?? {})
    .filter(([name, value]) => typeof value === 'string' && SECRET_ENV_NAME.test(name))
    .map(([, value]) => (value as string).trim())
    .filter(secret => secret.length >= 8)
}

/** Mask credentials (and, with env, the values of secret-named Worker vars) in run-log text. */
export function redactSchedulerRunText(text: string, env?: object): string {
  let out = text
  for (const secret of secretEnvValues(env)) out = out.split(secret).join('***')
  out = maskQuotedSecrets(out)
  for (const [pattern, replacement] of SECRET_TEXT) out = out.replace(pattern, replacement)
  return out
}

/**
 * Text written to the run log for a task result. The legacy 200-char JSON prefix is still what
 * callers classify and match on (control); this is only the stored copy.
 */
export function schedulerRunLogSummary(result: unknown, env?: object): string {
  if (typeof result === 'string') return redactSchedulerRunText(result, env)
  const json = JSON.stringify(result) ?? ''
  // Mask a bounded head (a value cut at its end is masked as unterminated), then cut to the cap.
  const head = SCHEDULER_RUN_SUMMARY_MAX_CHARS * 4
  let masked = redactSchedulerRunText(json.slice(0, head), env)
  if (json.length <= head && masked.length <= SCHEDULER_RUN_SUMMARY_MAX_CHARS) return masked
  if (json.length > head) {
    // A secret cut at the head boundary cannot be recognised; drop that tail.
    const tail = Math.max(256, ...secretEnvValues(env).map(secret => secret.length))
    masked = masked.slice(0, Math.max(0, masked.length - tail))
  }
  return `${masked.slice(0, SCHEDULER_RUN_SUMMARY_MAX_CHARS)}…[truncated; ${json.length} chars total]`
}

export function resolveMonotonicSchedulerEntry(
  previous: SchedulerRunLogEntry | null,
  incoming: SchedulerRunLogEntry,
  options: { supersedePrevious?: boolean } = {},
): SchedulerRunLogEntry {
  if (!previous || previous.run_date !== incoming.run_date) return incoming
  const exactCanonicalRun = Boolean(incoming.run_id) && previous.run_id === incoming.run_id
  if (options.supersedePrevious === true && exactCanonicalRun) return incoming
  const explicitNewRun = Boolean(incoming.run_id) && previous.run_id !== incoming.run_id
  if (explicitNewRun) return incoming
  const sameLogicalRun = Boolean(incoming.run_id) && previous.run_id === incoming.run_id
  if (sameLogicalRun) {
    if (previous.status === 'success' && incoming.status !== 'success') return previous
    if (incoming.status === 'success') return incoming
  }
  const explicitNewAttempt = Boolean(incoming.attempt_id)
    && previous.attempt_id !== incoming.attempt_id
  if (explicitNewAttempt) return incoming
  if (previous.status === 'error' && incoming.status !== 'error') return previous
  if (previous.status === 'success' && ['running', 'triggered', 'skipped', 'waiting'].includes(incoming.status)) return previous
  return incoming
}

export async function logSchedulerRunResult(
  kv: KVNamespace,
  task: string,
  result: SchedulerRunResultInput,
  envArg?: ReportDeliveryEnv,
): Promise<void> {
  // Most call sites pass no env; the entrypoint's request scope supplies it, so failures still alert
  // (pipeline, morning-setup, the evening chain) and chain stage state is recorded.
  const scopeEnv = opsRuntimeEnv()
  const env: ReportDeliveryEnv | undefined = envArg ?? scopeEnv
  const requestedDate = String(result.run_date ?? result.date ?? '').trim()
  const today = /^\d{4}-\d{2}-\d{2}$/.test(requestedDate)
    ? requestedDate
    : new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const incoming: SchedulerRunLogEntry = {
    task,
    status: result.status,
    summary: typeof result.summary === 'string' ? redactSchedulerRunText(result.summary, env) : result.summary,
    details: result.details,
    duration_ms: result.duration_ms,
    run_id: result.run_id,
    attempt_id: result.attempt_id,
    run_date: today,
    run_scope: result.run_scope,
    error: typeof result.error === 'string' ? redactSchedulerRunText(result.error, env) : result.error,
    wait_until: result.wait_until,
    timestamp: new Date().toISOString(),
  }

  try {
    const previous = await kv.get(`scheduler:run:${task}:${today}`, 'json') as SchedulerRunLogEntry | null
    const entry = resolveMonotonicSchedulerEntry(previous, incoming, {
      supersedePrevious: result.supersedePrevious === true,
    })
    const payload = JSON.stringify(entry)
    await Promise.all([
      kv.put(`scheduler:run:${task}:${today}`, payload, { expirationTtl: DAILY_RUN_LOG_TTL_SECONDS }),
      kv.put(`cron:log:${task}:${today}`, payload, { expirationTtl: DAILY_RUN_LOG_TTL_SECONDS }),
    ])

    // The daily aggregate is an unfenced read-modify-write shared by every task (lost updates, and KV's
    // one-write-per-second-per-key limit). It is a best-effort read cache: `strict` covers only the
    // per-task keys above, which readers treat as the source of truth.
    try {
      const aggregateKey = `scheduler:run:daily:${today}`
      const aggregate = await kv.get(aggregateKey, 'json') as Record<string, SchedulerRunLogEntry> | null
      await kv.put(
        aggregateKey,
        JSON.stringify({ ...(aggregate ?? {}), [task]: entry }),
        { expirationTtl: DAILY_RUN_LOG_TTL_SECONDS },
      )
    } catch (error) {
      console.warn(`[schedulerRunLogger] daily aggregate write failed for task=${task}:`, error)
    }
  } catch (error) {
    // Scheduler run logging should never break the task itself, but silent failure
    // makes Scheduler incidents impossible to diagnose.
    console.warn(`[schedulerRunLogger] KV write failed for task=${task}:`, error)
    if (result.strict) throw error
  }

  const ticket = opsRuntimeTicket()
  if (ticket) {
    // L1 correlation: the same root_ticket_id is sent to ml-controller and its Cloud Run Jobs.
    console.log(JSON.stringify({ event: 'scheduler_run', task, status: result.status, run_date: today,
      run_id: result.run_id ?? null, root_ticket_id: ticket.rootTicketId,
      ticket_id: ticket.task === task ? ticket.ticketId : null }))
  }
  // Observability only, after the KV receipt; never throws.
  if (scopeEnv) await recordSchedulerRunChainStage(task, incoming, scopeEnv)

  // Callers that never passed env (alert source new with the request-scope env) get dedup on every
  // task, critical ones included (per run when the entry names one), and never alert on a replay.
  const scopeOnlyEnv = !envArg
  if (result.status === 'error' && env && !(scopeOnlyEnv && incoming.run_scope === 'historical_replay')
    && resolveReportDeliveryChannel(env) !== 'not_sent:no_channel_configured') {
    const critical = new Set(['pipeline', 'ml-predict', 'ml', 'recommendation', 'morning-setup', 'paper-trade', 'verify-v2'])
    const runKey = incoming.attempt_id ?? incoming.run_id
    const dedupKey = buildSchedulerAlertDedupKey(task, today, {
      scopeOnlyEnv,
      isCritical: critical.has(task),
      runKey,
      summary: incoming.summary,
      error: incoming.error,
      alertDedupScope: result.alert_dedup_scope ?? incoming.alert_dedup_scope,
    })

    try {
      const already = await kv.get(dedupKey)
      const displayName = getTaskDisplayName(task)
      const message = [
        `Scheduler Fail: ${displayName} (\`${task}\`)`,
        `Date: ${today}`,
        `Duration: ${(result.duration_ms / 1000).toFixed(1)}s`,
        `Summary: ${(incoming.summary || '').slice(0, 500)}`,
        incoming.error ? `Error: \`${String(incoming.error).slice(0, 300)}\`` : null,
      ].filter(Boolean).join('\n')
      const { sendOperatorAlertBestEffort, sendOperatorAlertOnce } = await import('./operatorAlert')
      if (critical.has(task) && !scopeOnlyEnv) {
        // Unchanged: every error of a critical task alerts when the caller passes env (each is its own event).
        await sendOperatorAlertBestEffort(env, `scheduler:${task}`, message)
        await kv.put(dedupKey, '1', { expirationTtl: 86400 }).catch(() => {})
      } else {
        // One alert per key. A failed or timed-out send is retried by the task's next error log of the
        // key, at most OPERATOR_ALERT_MAX_ATTEMPTS sends (the same marker as the other alert sites).
        // A new event only once the key is written (a failing write would page every error log); a
        // failed read already skips alerting (the catch below).
        const claimed = already ? false : await kv.put(dedupKey, '1', { expirationTtl: 86400 }).then(() => true, () => false)
        if (already) await sendOperatorAlertOnce(env, dedupKey, `scheduler:${task}`, message, { kv, retryOnly: true })
        else if (claimed) await sendOperatorAlertOnce(env, dedupKey, `scheduler:${task}`, message, { kv, newEvent: true })
      }
    } catch {
      // Alerting must never block cron execution.
    }
  }
}

export async function getSchedulerRunLogs(
  kv: KVNamespace,
  date: string,
  options: SchedulerRunLogReadOptions = {},
): Promise<SchedulerRunLogEntry[]> {
  const tasks = Object.keys(TASK_NAMES)
  const results: SchedulerRunLogEntry[] = []
  const legacyFallback = options.legacyFallback !== false
  const directFallback = options.directFallback !== false

  const aggregate = await kv.get(`scheduler:run:daily:${date}`, 'json') as Record<string, SchedulerRunLogEntry> | SchedulerRunLogEntry[] | null
  if (aggregate) {
    const values = Array.isArray(aggregate) ? aggregate : Object.values(aggregate)
    for (const entry of values) {
      if (entry?.task && tasks.includes(entry.task)) results.push(entry)
    }
  }

  if (!directFallback) return fillMissingSchedulerLogs(tasks, results)

  const directEntries = await Promise.all(
    tasks.map(async (task) => {
      const canonical = await kv.get(`scheduler:run:${task}:${date}`, 'json') as SchedulerRunLogEntry | null
      if (canonical || !legacyFallback) return canonical
      return await kv.get(`cron:log:${task}:${date}`, 'json') as SchedulerRunLogEntry | null
    }),
  )

  const merged = new Map(results.map((entry) => [entry.task, entry]))
  for (const entry of directEntries) {
    if (!entry?.task || !tasks.includes(entry.task)) continue
    // Per-task canonical keys are written before the best-effort daily aggregate.
    // They are therefore the source of truth when concurrent aggregate RMW loses an update.
    merged.set(entry.task, entry)
  }

  return fillMissingSchedulerLogs(tasks, [...merged.values()])
}

function fillMissingSchedulerLogs(tasks: string[], results: SchedulerRunLogEntry[]): SchedulerRunLogEntry[] {
  results = results.map((entry) => (
    entry.task === 's12-replay-backfill'
      && entry.status === 'running'
      && !entry.summary.includes('queued_next=1')
      && (
        entry.summary.includes('waiting_for_replay_maturity=')
        || entry.summary.includes('waiting_for_replay_data=')
      )
      ? { ...entry, status: 'skipped' as const }
      : entry
  ))
  const loggedTasks = new Set(results.map((row) => row.task))
  for (const task of tasks) {
    if (loggedTasks.has(task)) continue
    results.push({
      task,
      status: 'skipped',
      summary: 'no log for this date',
      duration_ms: 0,
      timestamp: '',
    })
  }

  return results.sort((a, b) => tasks.indexOf(a.task) - tasks.indexOf(b.task))
}

export type CronStatus = SchedulerRunStatus
export type CronLogEntry = SchedulerRunLogEntry
export const isSchedulerStatus = isSchedulerRunStatus
export const classifySchedulerSummary = classifySchedulerRunSummary
export const logSchedulerResult = logSchedulerRunResult
export const getSchedulerLogs = getSchedulerRunLogs
export const isCronStatus = isSchedulerRunStatus
export const classifyCronSummary = classifySchedulerRunSummary
export const logCronResult = logSchedulerRunResult
export const getCronLogs = getSchedulerRunLogs
