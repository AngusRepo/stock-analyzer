import * as fs from 'node:fs'
import test from 'node:test'
import type { Bindings } from '../types'
import { maybeKeepWarmExecutionGateway } from './executionGatewayKeepWarm'
import { ensurePremarketEventChain } from './premarketEventChain'
import { runPremarketEvidenceWatchdog } from './premarketEvidenceWatchdog'
import {
  SCHEDULER_DEPENDENCY_MAP,
  SCHEDULER_SUGGESTION_ZH,
  getSchedulerDependencySpec,
  schedulerConsolidationCandidates,
  type SchedulerDependencySpec,
} from './schedulerDependencyMap'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const manifest = JSON.parse(fs.readFileSync('../infra/gcp-scheduler-jobs.json', 'utf8')) as {
  jobs: Array<{ id: string; task: string }>
  deleteJobIds: string[]
}
const workerTasks = fs.readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
const gcpTasks = fs.readFileSync('src/lib/adminTriggerGcpTasks.ts', 'utf8')
const cronWorker = fs.readFileSync('src/lib/cronWorkerDomainTasks.ts', 'utf8')
const cronGcp = fs.readFileSync('src/lib/cronGcpDomainTasks.ts', 'utf8')
const schedulerPolicy = fs.readFileSync('src/lib/schedulerPolicy.ts', 'utf8')
const schedulerStatus = fs.readFileSync('src/lib/schedulerStatus.ts', 'utf8')
const sectorCorrelation = fs.readFileSync('src/lib/sectorCorrelation.ts', 'utf8')
const updateOrchestrator = fs.readFileSync('src/lib/updateOrchestrator.ts', 'utf8')
const postMarketChain = fs.readFileSync('src/lib/postMarketChain.ts', 'utf8')
const adminControlRoutes = fs.readFileSync('src/routes/adminControlRoutes.ts', 'utf8')
const combinedHandlers = `${workerTasks}\n${gcpTasks}\n${cronWorker}\n${cronGcp}`

function hasHandler(task: string): boolean {
  return combinedHandlers.includes(`'${task}'`) ||
    combinedHandlers.includes(`"${task}"`) ||
    combinedHandlers.includes(`${task}:`)
}

function hasExplicitPolicy(task: string): boolean {
  return schedulerPolicy.includes(`'${task}':`) || schedulerPolicy.includes(`${task}:`)
}

function assertSafeConsolidationSpec(spec: SchedulerDependencySpec): void {
  assert(spec.currentFunction.length >= 20, `${spec.task} must describe its current function before consolidation`)
  assert(spec.recommendation.length >= 20, `${spec.task} must have an operator-facing recommendation`)
  assert(hasExplicitPolicy(spec.task), `${spec.task} must keep an explicit scheduler policy while it is being consolidated`)

  if (spec.consolidationClass !== 'keep_scheduler') {
    assert(spec.replacementOwner, `${spec.task} cannot be consolidated without a replacement owner`)
    assert(spec.requiredBeforeDisable.length > 0, `${spec.task} must list preconditions before disabling`)
  }

  if (spec.operatorRisk === 'high') {
    assert(
      spec.consolidationClass !== 'disable_candidate',
      `${spec.task} is high-risk and cannot be marked as a direct disable candidate`,
    )
  }
}

for (const spec of Object.values(SCHEDULER_DEPENDENCY_MAP)) {
  assertSafeConsolidationSpec(spec)
  const hasInternalChainOwner =
    (spec.task === 'allocator-ev-readiness' && updateOrchestrator.includes("logSchedulerResult(env.KV, 'allocator-ev-readiness'")) ||
    (spec.task === 'allocator-ev-feature-snapshot-backfill' && postMarketChain.includes("task: 'allocator-ev-feature-snapshot-backfill'")) ||
    (spec.task === 'model-ic-rolling' && postMarketChain.includes("'model-ic-rolling', (env, budget) => runModelIcRollingRefresh")) ||
    (spec.task === 'dataset-snapshot-export' && adminControlRoutes.includes("body.task === 'dataset-snapshot-export'"))
  assert(hasHandler(spec.task) || hasInternalChainOwner, `${spec.task} must keep a scheduled/manual handler or explicit internal chain owner during consolidation`)
}

for (const required of [
  'daily-snapshot',
  'pre-market-warmup',
  'model-ic-rolling',
  'model-ic-full-check',
  'weekly-audit',
  'alpha-quality',
  'sector-leaders',
  'news-analyst',
  'us-leading',
  'weekly-cleanup',
  'optuna-queue',
]) {
  assert(SCHEDULER_DEPENDENCY_MAP[required], `dependency map missing reviewed scheduler: ${required}`)
}

for (const task of ['daily-snapshot', 'pre-market-warmup', 'model-ic-rolling']) {
  const spec = SCHEDULER_DEPENDENCY_MAP[task]
  assert(spec.operatorRisk === 'high', `${task} must remain high-risk because it affects execution/account/model evidence`)
  assert(spec.consolidationClass === 'merge_into_chain', `${task} must be merged into a chain, not deleted`)
}

const rollingIc = SCHEDULER_DEPENDENCY_MAP['model-ic-rolling']
const fullIc = SCHEDULER_DEPENDENCY_MAP['model-ic-full-check']
assert(rollingIc.owner === 'worker_chain' && rollingIc.upstream.includes('verify-v2'), 'rolling IC must stay owned by post-verify')
assert(fullIc.owner === 'gcp_scheduler' && fullIc.consolidationClass === 'keep_scheduler', 'full Model IC check must own the Friday scheduler')
assert(!rollingIc.downstream.includes('model-ic-full-check'), 'Friday full-check must not be a daily-chain dependency')
assert(!fullIc.downstream.includes('model-ic-rolling'), 'daily rolling IC must not depend on the Friday full-check')

{
  const optunaQueue = SCHEDULER_DEPENDENCY_MAP['optuna-queue']
  assert(optunaQueue.consolidationClass === 'disable_candidate', 'optuna-queue is the only direct disable candidate today')
  assert(optunaQueue.operatorRisk === 'low', 'optuna-queue can only be direct-disable if normal search moved to sweep/manual drain')
  assert(optunaQueue.requiredBeforeDisable.some((item) => item.includes('weekly/monthly')), 'optuna-queue replacement must mention weekly/monthly sweep')
}

for (const task of ['news-analyst', 'us-leading', 'sector-leaders']) {
  const spec = SCHEDULER_DEPENDENCY_MAP[task]
  assert(spec.consolidationClass === 'downstream_evidence', `${task} should become evidence input, not a production owner`)
  assert(spec.downstream.length > 0, `${task} must declare consumers before being moved under another chain`)
}

const recovery = fs.readFileSync('src/lib/premarketEvidenceWatchdog.ts', 'utf8')
const delegatesDirectly = /\breturn\s+ensurePremarketEventChain\s*\(\s*env\s*,\s*clock\.date\s*,\s*now\s*\)/.test(recovery)
const awaitedBinding = recovery.match(
  /\b(?:const|let)\s+([A-Za-z_$][\w$]*)\s*=\s*await\s+ensurePremarketEventChain\s*\(\s*env\s*,\s*clock\.date\s*,\s*now\s*\)/,
)
const returnsBoundSummary = Boolean(
  awaitedBinding && new RegExp(`\\breturn\\s+${awaitedBinding[1]}\\b`).test(recovery),
)
assert(
  delegatesDirectly || returnsBoundSummary,
  'watchdog delegates dated evidence recovery and downstream continuation to the atomic premarket owner',
)

assert(
  sectorCorrelation.includes('ensureSectorLeadersForScreener') &&
    sectorCorrelation.includes('computeSectorLeaders(env)') &&
    sectorCorrelation.includes('if (!leaderRows.length)'),
  'sector leader evidence must be backfilled from the screener path before sector-leaders scheduler can be consolidated',
)

const manifestTaskSet = new Set(manifest.jobs.map((job) => job.task))
assert(
  schedulerStatus.includes("id: 'market-close-refresh'") &&
    schedulerStatus.includes("id: 'evening-chain'") &&
    !schedulerStatus.includes("id: 'source-readiness-probe'") &&
    schedulerStatus.indexOf("id: 'market-close-refresh'") < schedulerStatus.indexOf("id: 'evening-chain'"),
  'scheduler status must show market-close-refresh before the TW 21:45 primary evening-chain without source-readiness-probe',
)
assert(
  !schedulerStatus.includes('market-data-update') &&
    !schedulerStatus.includes('source-readiness-retry'),
  'scheduler status must not expose UI-only or legacy readiness pseudo jobs',
)
for (const spec of Object.values(SCHEDULER_DEPENDENCY_MAP)) {
  if (spec.owner === 'gcp_scheduler') {
    assert(
      manifestTaskSet.has(spec.task) || (manifest.deleteJobIds.includes(spec.task)
        && spec.consolidationClass === 'merge_into_chain' && hasHandler(spec.task)),
      `${spec.task} must have a physical root or an explicitly retired root with a retained chain handler`,
    )
  } else {
    assert(
      schedulerStatus.includes(`id: '${spec.task}'`),
      `${spec.task} chain/manual owner must stay visible in scheduler status until deployment is verified`,
    )
  }
}

const activeConsolidations = schedulerConsolidationCandidates()
  .filter((spec) => spec.consolidationClass !== 'keep_scheduler')
assert(activeConsolidations.length >= 8, 'scheduler consolidation map should explicitly track the reviewed cleanup surface')

// 11/28 Wei：排程頁「建議」只顯示中文；每個 task 都要有中文建議，且不得殘留 snake_case 識別字。
for (const task of Object.keys(SCHEDULER_DEPENDENCY_MAP)) {
  const zh = SCHEDULER_SUGGESTION_ZH[task]
  assert(zh && /[\u4e00-\u9fff]/.test(zh), `${task} needs a Chinese scheduler suggestion`)
  assert(!/\b[a-z]+_[a-z0-9_]+\b/.test(zh), `${task} Chinese suggestion must not leak snake_case ids`)
  assert(getSchedulerDependencySpec(task)?.suggestionZh === zh, `${task} spec must carry suggestionZh to the scheduler API`)
}
for (const task of Object.keys(SCHEDULER_SUGGESTION_ZH)) {
  assert(SCHEDULER_DEPENDENCY_MAP[task], `${task} Chinese suggestion has no scheduler dependency spec`)
}

test('premarket watchdog returns ensurePremarketEventChain result even when execution gateway wake fails', async () => {
  const originalNow = Date.now
  const originalFetch = globalThis.fetch
  try {
    // 1. Gateway health fetch throws at 08:50 TW (inside both watchdog and premarket wake windows).
    const holidayNow = Date.parse('2026-12-30T08:50:00+08:00')
    Date.now = () => holidayNow
    let wakeFetchCalls = 0
    globalThis.fetch = async (input) => {
      const url = String(input)
      if (url === 'https://controller.invalid/finlab/execution/gateway-health') {
        wakeFetchCalls += 1
        throw new Error('gateway_wake_network_error')
      }
      throw new Error(`unexpected fetch: ${url}`)
    }
    const kvStore = new Map<string, string>([['holiday:2026-12-30', 'fixture_holiday']])
    const kv = {
      get: async (key: string, type?: string) => {
        const value = kvStore.get(key)
        if (value === undefined) return null
        return type === 'json' ? JSON.parse(value) : value
      },
      put: async (key: string, value: string) => {
        kvStore.set(key, value)
      },
    } as unknown as KVNamespace
    const holidayEnv = {
      KV: kv,
      ML_CONTROLLER_URL: 'https://controller.invalid',
      ML_CONTROLLER_SECRET: 'fixture-secret',
      LIVE_EXECUTION_SHADOW_CLIENT_ENABLED: '1',
    } as unknown as Bindings

    const expectedHoliday = await ensurePremarketEventChain(holidayEnv, '2026-12-30', holidayNow)
    const actualHoliday = await runPremarketEvidenceWatchdog(holidayEnv)
    assert(
      actualHoliday === expectedHoliday,
      `watchdog must return ensurePremarketEventChain result when gateway wake fetch fails (got ${actualHoliday}, expected ${expectedHoliday})`,
    )
    assert(wakeFetchCalls === 1, `expected 1 gateway wake attempt during 08:50 TW window, got ${wakeFetchCalls}`)

    // 2. Gateway wake rejects with an uncaught exception (e.g., invalid env access) on a distinct chain outcome.
    const weekendNow = Date.parse('2026-12-27T08:50:00+08:00')
    Date.now = () => weekendNow
    const throwingWakeEnv = {
      KV: kv,
      LIVE_EXECUTION_SHADOW_CLIENT_ENABLED: '1',
      get ML_CONTROLLER_URL(): string {
        throw new Error('gateway_wake_rejected')
      },
    } as unknown as Bindings

    let wakeRejected = false
    try {
      await maybeKeepWarmExecutionGateway(throwingWakeEnv, { phase: 'premarket', nowMs: weekendNow })
    } catch (error) {
      wakeRejected = error instanceof Error && error.message === 'gateway_wake_rejected'
    }
    assert(wakeRejected, 'fixture must cause maybeKeepWarmExecutionGateway to reject')

    const expectedWeekend = await ensurePremarketEventChain(throwingWakeEnv, '2026-12-27', weekendNow)
    const actualWeekend = await runPremarketEvidenceWatchdog(throwingWakeEnv)
    assert(
      actualWeekend === expectedWeekend && expectedWeekend !== expectedHoliday,
      `watchdog must preserve ensurePremarketEventChain result when gateway wake rejects (got ${actualWeekend}, expected ${expectedWeekend})`,
    )
  } finally {
    Date.now = originalNow
    globalThis.fetch = originalFetch
  }
})
