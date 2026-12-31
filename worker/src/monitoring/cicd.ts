/** /v1/cicd/status (OBS-CICD-1204): what each deploy unit serves against main, the recent CD runs, approvals waiting,
 * and the main-branch ci gate. Read from GitHub Actions (GITHUB_ACTIONS_TOKEN, a read-only fine-grained token Wei sets as
 * a secret; without it the GitHub part reports unconfigured) and each unit's public provenance.
 * A unit is judged by CD's own decision, not by commit distance: when it serves an older commit, the push run for the main
 * tip says whether that unit had anything to deploy (its job or deploy step skipped = nothing changed for it since live).
 * A read that fails never turns into a judgment: the unit reads 讀不到 GitHub (amber), never 落後 (red) or 一致.
 * Completed runs never change, so their jobs are memoized for a week; nothing here ever returns the token. */
import { buildPgRoutingStatus } from '../lib/pgD1Adapter'
import type { MonitoringEnv } from './env'

export const CICD_REPO = 'AngusRepo/stock-analyzer'
const API = `https://api.github.com/repos/${CICD_REPO}`
export const CICD_RUN_LIMIT = 20
export const CICD_GATE_LIMIT = 10
const GITHUB_TIMEOUT_MS = 8_000
/** ml-controller can take ~35 s to start cold (tools/release/release.py); the route stays cached either way. */
const CONTROLLER_TIMEOUT_MS = 25_000
/** /deploy/consistency waits up to 25 s for Modal cold start (board#706); give 5 s headroom so clean Modal TimeoutError JSON is received. */
const CONTROLLER_CONSISTENCY_TIMEOUT_MS = 30_000
const UNIT_TIMEOUT_MS = 8_000
/** A Worker invocation holds at most 6 open connections (KV included): every fetch and KV call here shares these slots,
 * and each timeout starts once its slot opens. */
const IO_CONCURRENCY = 5
/** A Verify that ran a real check takes 1.5 min or more (83–110 s, 12/02–12/04); one that found no rollout exits at once
 * (deploy-controller.yml "no rollout in this run", pinned by monitoringCicd.test.ts). A release.py verify made faster than
 * this would read real rollouts as no-ops: change both together. */
const NOOP_VERIFY_MAX_MS = 30_000
const RUN_MEMO_TTL_S = 7 * 86_400
const COMPARE_MEMO_TTL_S = 3600
/** The last version a unit served, for a read that times out (a cold ml-controller): kept 6 h, shown as reused. */
const LIVE_MEMO_TTL_S = 6 * 3600
/** An unchanged version is written back this often, so the 6 h keep counts from the last read, not the last deploy. */
const LIVE_MEMO_REFRESH_MS = 3600_000
export const STALE_LIVE_NOTE = '版本端點沒回應，沿用先前讀到的版本'
/** A push needs a few seconds before GitHub creates its runs; until then the tip has none and that is not a failure. */
const RUN_CREATION_GRACE_MIN = 15

export type CicdIo = { fetch: typeof fetch }

type GhRun = { id: number; head_sha: string; status: string; conclusion: string | null; event: string; created_at: string; updated_at: string; html_url: string }
type GhStep = { name: string; status: string; conclusion: string | null; started_at?: string | null; completed_at?: string | null }
type GhJob = { name: string; status: string; conclusion: string | null; created_at?: string | null; started_at: string | null; completed_at: string | null; steps?: GhStep[] }

type UnitId = 'worker' | 'pages' | 'monitoring' | 'controller' | 'jobs' | 'modal' | 'modal_research' | 'gateway'
/** rechecksMain: the deploy step itself checks main again and exits 0 without deploying once main moved (Deploy Pages,
 * Rollout); Deploy Worker and Deploy monitoring Worker deploy whatever the job's tip check let through.
 * bundledWith: sub-units deployed inside another unit's Rollout step; excluded from classifyRun's deployed label list. */
type UnitStep = { unit: UnitId; job: string; plan: string; step: (name: string) => boolean; rechecksMain?: boolean; noopWhen?: (job: GhJob) => boolean; bundledWith?: UnitId }
type Workflow = { file: string; label: string; units: UnitStep[] }

const named = (want: string) => (name: string) => name === want
const stepOf = (job: GhJob, name: string) => job.steps?.find((s) => s.name === name)
const ms = (iso: string | null | undefined) => (iso ? Date.parse(iso) : NaN)
/** Rollout waits up to 50 min for its production turn and then exits 0 on a moved main; Verify then finds no rollout. */
const verifiedNothing = (job: GhJob) => {
  const verify = stepOf(job, 'Verify')
  const took = ms(verify?.completed_at) - ms(verify?.started_at)
  return verify?.conclusion === 'success' && Number.isFinite(took) && took < NOOP_VERIFY_MAX_MS
}
const rolloutStep = (name: string) => name.startsWith('Rollout')
/** Step names are what the workflow files use; monitoringCicd.test.ts reads the YAML to keep them in step. */
export const DEPLOY_WORKFLOWS: Workflow[] = [
  { file: 'deploy-cloudflare.yml', label: 'Cloudflare', units: [
    { unit: 'worker', job: 'cloudflare', plan: 'plan', step: named('Deploy Worker') },
    { unit: 'monitoring', job: 'cloudflare', plan: 'plan', step: named('Deploy monitoring Worker') },
    { unit: 'pages', job: 'cloudflare', plan: 'plan', step: named('Deploy Pages'), rechecksMain: true },
  ] },
  { file: 'deploy-controller.yml', label: 'Controller', units: [
    { unit: 'controller', job: 'controller', plan: 'plan', step: rolloutStep, rechecksMain: true, noopWhen: verifiedNothing },
    { unit: 'jobs', job: 'controller', plan: 'plan', step: rolloutStep, rechecksMain: true, noopWhen: verifiedNothing, bundledWith: 'controller' },
    { unit: 'modal', job: 'controller', plan: 'plan', step: rolloutStep, rechecksMain: true, noopWhen: verifiedNothing, bundledWith: 'controller' },
    { unit: 'modal_research', job: 'controller', plan: 'plan', step: rolloutStep, rechecksMain: true, noopWhen: verifiedNothing, bundledWith: 'controller' },
    // Deploy gateway exits 0 with skipped=main-moved, and then Verify gateway is skipped.
    { unit: 'gateway', job: 'gateway', plan: 'gateway-plan', step: named('Deploy gateway'), noopWhen: (job) => stepOf(job, 'Verify gateway')?.conclusion === 'skipped' },
  ] },
]
export const TIP_STEP = 'Still the main tip'
/** deploy-controller plan fails closed on a release that changes the Paper identity; that release goes through the manual
 * release instead (not a broken deploy, so the panel shows it apart from failures). A crash of that step reads the same. */
export const MANUAL_RELEASE_STEP = 'Refuse identity-changing releases'
/** A pushed commit since live whose ci gate failed or has not finished: CD waits for CI, nothing broke in the deploy. */
export const CI_GATE_STEP = 'Require ci gate on every pushed commit since live'

export type RunResult = 'deployed' | 'nothing' | 'noop' | 'failure' | 'gate_blocked' | 'manual' | 'rejected' | 'cancelled_queued' | 'cancelled_waiting'
  | 'cancelled_running' | 'waiting' | 'running' | 'queued' | 'unreadable'
export type RunRow = { workflow: string; run_id: number; url: string; sha: string; event: string; created_at: string; finished_at: string | null
  result: RunResult; step: string | null; units: string; waited_min: number | null }

const UNIT_LABELS: Record<UnitId, string> = {
  worker: 'Worker',
  pages: 'Pages',
  monitoring: '監控 Worker',
  controller: 'Controller',
  jobs: 'Cloud Run jobs（10）',
  modal: 'Modal ML',
  modal_research: 'Modal 策略挖掘',
  gateway: 'Gateway',
}
const minutes = (fromIso: string | null | undefined, toMs: number): number | null => {
  const from = fromIso ? Date.parse(fromIso) : NaN
  return Number.isFinite(from) ? Math.max(0, Math.round((toMs - from) / 60_000)) : null
}
const short = (sha: string | null | undefined) => (sha ? sha.slice(0, 7) : null)
const ran = (step: GhStep) => step.conclusion !== 'skipped' && step.status !== 'pending' && !step.name.startsWith('Post ') && step.name !== 'Complete job' && step.name !== 'Set up job'

/** A deploy job that found main had moved at its tip check: the check passed and every working step after it was skipped. */
export function isMainMovedNoop(job: GhJob): boolean {
  const steps = job.steps ?? []
  const tip = steps.findIndex((step) => step.name === TIP_STEP)
  if (job.conclusion !== 'success' || tip < 0 || steps[tip].conclusion !== 'success') return false
  const after = steps.slice(tip + 1).filter((step) => !step.name.startsWith('Post ') && step.name !== 'Complete job')
  return after.length > 0 && after.every((step) => step.conclusion === 'skipped')
}

/** Creation times of the push runs of the same workflow made after a run: a deploy step that started after one of them
 * found main had moved and exited 0 without deploying (Rollout, Deploy Pages: "main moved; ..."). */
export type Later = string[]
export type UnitOutcome = 'deployed' | 'noop' | 'skipped' | 'failed' | 'absent'
export function unitOutcome(unit: UnitStep, jobs: GhJob[], later: Later): { outcome: UnitOutcome; step?: GhStep } {
  const job = jobs.find((j) => j.name === unit.job)
  if (!job) return { outcome: 'absent' }
  if (job.conclusion === 'skipped') return { outcome: 'skipped' }
  const step = job.steps?.find((s) => unit.step(s.name))
  if (!step) return { outcome: job.conclusion === 'success' ? 'skipped' : 'absent' }
  if (step.conclusion === 'success') {
    const started = ms(step.started_at)
    if (unit.noopWhen?.(job) || (unit.rechecksMain && later.some((created) => ms(created) < started))) return { outcome: 'noop', step }
    return { outcome: 'deployed', step }
  }
  if (step.conclusion === 'skipped' || step.conclusion == null) return { outcome: 'skipped', step }
  return { outcome: 'failed', step }
}

export function classifyRun(workflow: Workflow, run: GhRun, jobs: GhJob[], nowMs: number, later: Later = []): RunRow {
  const base = { workflow: workflow.label, run_id: run.id, url: run.html_url, sha: short(run.head_sha) ?? '', event: run.event, created_at: run.created_at,
    finished_at: run.status === 'completed' ? run.updated_at : null, step: null as string | null, units: '', waited_min: null as number | null }
  const outcomes = workflow.units.map((unit) => ({ unit, ...unitOutcome(unit, jobs, later) }))
  const units = outcomes.filter((o) => o.outcome === 'deployed' && !o.unit.bundledWith).map((o) => UNIT_LABELS[o.unit.unit]).join('、')
  // controller and gateway each wait for production approval: one can wait while the other runs.
  const waitingJob = jobs.find((j) => j.status === 'waiting')
  if (waitingJob) return { ...base, result: 'waiting', step: waitingJob.name, units, waited_min: minutes(waitingJob.started_at ?? waitingJob.created_at ?? run.created_at, nowMs) }
  if (run.status !== 'completed') {
    const job = jobs.find((j) => j.status === 'in_progress')
    const step = job?.steps?.find((s) => s.status === 'in_progress')
    return { ...base, result: job ? 'running' : 'queued', step: step?.name ?? job?.name ?? null, units }
  }
  if (run.conclusion === 'success') {
    if (units) return { ...base, result: 'deployed', units }
    if (outcomes.some((o) => o.outcome === 'noop') || jobs.some(isMainMovedNoop)) return { ...base, result: 'noop' }
    return { ...base, result: 'nothing' }
  }
  if (run.conclusion === 'cancelled') {
    const started = jobs.filter((j) => j.started_at && j.conclusion !== 'skipped')
    if (!started.length) return { ...base, result: 'cancelled_queued' }
    const cancelled = jobs.find((j) => j.conclusion === 'cancelled')
    if (cancelled && !(cancelled.steps ?? []).some(ran)) {
      return { ...base, result: 'cancelled_waiting', step: cancelled.name, units, waited_min: minutes(cancelled.started_at, Date.parse(cancelled.completed_at ?? run.updated_at)) }
    }
    const last = [...(cancelled?.steps ?? [])].reverse().find((s) => s.conclusion === 'cancelled') ?? [...(cancelled?.steps ?? [])].reverse().find(ran)
    return { ...base, result: 'cancelled_running', step: last?.name ?? cancelled?.name ?? null, units }
  }
  const failed = jobs.find((j) => j.conclusion === 'failure' || j.conclusion === 'timed_out')
  // An environment approval that was rejected ends its job as a failure before any step (approvals API: rejected);
  // a job that timed out before any step did not get one.
  if (failed?.conclusion === 'failure' && !(failed.steps ?? []).length) {
    return { ...base, result: 'rejected', step: failed.name, units, waited_min: minutes(failed.started_at, Date.parse(failed.completed_at ?? run.updated_at)) }
  }
  const step = failed?.steps?.find((s) => s.conclusion === 'failure' || s.conclusion === 'timed_out')
  const result: RunResult = step?.name === MANUAL_RELEASE_STEP ? 'manual' : step?.name === CI_GATE_STEP ? 'gate_blocked' : 'failure'
  return { ...base, result, step: step?.name ?? failed?.name ?? null, units }
}

class GithubError extends Error {
  constructor(readonly status: number, readonly path: string) { super(`github ${status} ${path}`) }
}

type Slot = <T>(task: () => Promise<T>) => Promise<T>
/** A finished task hands its slot straight to the next waiter, so a newcomer never slips in between (never max + 1). */
export function limiter(max: number): Slot {
  let active = 0
  const queue: (() => void)[] = []
  return async <T>(task: () => Promise<T>): Promise<T> => {
    if (active < max) active++
    else await new Promise<void>((resolve) => queue.push(resolve))
    try { return await task() } finally {
      const next = queue.shift()
      if (next) next()
      else active--
    }
  }
}

type Github = { get: <T>(path: string) => Promise<T>; memoGet: <T>(key: string) => Promise<T | null>; memoPut: (key: string, value: unknown, ttlS: number) => Promise<void> }
function github(env: MonitoringEnv, io: CicdIo, slot: Slot): Github {
  const token = env.GITHUB_ACTIONS_TOKEN
  return {
    get: <T>(path: string) => slot(async () => {
      const response = await io.fetch(`${API}${path}`, {
        headers: { accept: 'application/vnd.github+json', 'x-github-api-version': '2022-11-28', 'user-agent': 'stockvision-monitoring', ...(token ? { authorization: `Bearer ${token}` } : {}) },
        signal: AbortSignal.timeout(GITHUB_TIMEOUT_MS),
      })
      if (!response.ok) throw new GithubError(response.status, path.split('?')[0])
      return await response.json() as T
    }),
    memoGet: async <T>(key: string) => env.MEMO ? ((await slot(() => env.MEMO!.get<{ value: T }>(key)))?.value ?? null) : null,
    memoPut: async (key, value, ttlS) => { if (env.MEMO) await slot(() => env.MEMO!.put(key, { value }, ttlS)) },
  }
}

/** Jobs of a run (filter=latest: the last attempt); `keep` stores only those jobs (the ci run keeps its gate). */
async function runJobs(gh: Github, run: GhRun, keep?: string[]): Promise<GhJob[]> {
  const key = `cicd-jobs-v2|${run.id}|${run.updated_at}|${keep?.join(',') ?? '*'}`
  if (run.status === 'completed') {
    const hit = await gh.memoGet<GhJob[]>(key)
    if (hit) return hit
  }
  const body = await gh.get<{ jobs: GhJob[] }>(`/actions/runs/${run.id}/jobs?filter=latest&per_page=100`)
  const jobs = body.jobs.filter((job) => !keep || keep.includes(job.name)).map((job) => ({ name: job.name, status: job.status, conclusion: job.conclusion,
    created_at: job.created_at ?? null, started_at: job.started_at, completed_at: job.completed_at,
    steps: (job.steps ?? []).map((s) => ({ name: s.name, status: s.status, conclusion: s.conclusion, started_at: s.started_at ?? null, completed_at: s.completed_at ?? null })) }))
  if (run.status === 'completed') await gh.memoPut(key, jobs, RUN_MEMO_TTL_S)
  return jobs
}

async function readJson(io: CicdIo, url: string, timeoutMs: number): Promise<any> {
  const response = await io.fetch(url, { headers: { accept: 'application/json', 'user-agent': 'stockvision-monitoring' }, signal: AbortSignal.timeout(timeoutMs) })
  if (!response.ok) throw new Error(`${response.status}`)
  return await response.json()
}

const SHA40 = /^[0-9a-f]{40}$/
const SHA64 = /^[0-9a-f]{64}$/
const CONSISTENCY_UNITS: readonly UnitId[] = ['jobs', 'modal', 'modal_research']
const MODAL_APP_BY_UNIT: Record<'modal' | 'modal_research', string> = {
  modal: 'stockvision-ml',
  modal_research: 'stockvision-strategy-mining',
}
export const MODAL_SPLIT_NOTE = 'Modal 與 controller 不同版'

/** Public provenance per unit (tools/deploy_units.py LIVE, tools/release/release.py); the monitoring Worker reads its own tag. */
export const UNIT_SOURCES: { unit: UnitId; url?: string; timeoutMs: number; pick: (body: any) => { sha: unknown; at?: unknown } }[] = [
  { unit: 'worker', url: 'https://stockvision-worker.angus-solo-dev.workers.dev/api/health', timeoutMs: UNIT_TIMEOUT_MS,
    pick: (b) => ({ sha: b?.provenance?.sourceSha, at: b?.provenance?.deployedAt }) },
  { unit: 'pages', url: 'https://stockvision-frontend.pages.dev/production-provenance.json', timeoutMs: UNIT_TIMEOUT_MS, pick: (b) => ({ sha: b?.sourceSha }) },
  { unit: 'monitoring', timeoutMs: 0, pick: () => ({ sha: null }) },
  { unit: 'controller', url: 'https://ml-controller-530028717113.asia-east1.run.app/health', timeoutMs: CONTROLLER_TIMEOUT_MS,
    pick: (b) => ({ sha: b?.provenance?.sourceSha }) },
  // execution_gateway_app.py /health carries no source SHA (Wei 12/04: shown as 未回報版本 until it does).
  { unit: 'gateway', timeoutMs: 0, pick: () => ({ sha: null }) },
]

/** Derived from controller /health origin (SPEC §2b: never hardcode a second controller URL). */
export const CONTROLLER_CONSISTENCY_URL = `${new URL(UNIT_SOURCES.find((s) => s.unit === 'controller')!.url!).origin}/deploy/consistency`

type ConsistencyJob = {
  name?: unknown
  source_sha_env?: unknown
  source_sha_label?: unknown
  image_digest?: unknown
  updated_at?: unknown
  read?: unknown
  error?: unknown
}
type ConsistencyModal = {
  app?: unknown
  source_sha?: unknown
  tree_sha?: unknown
  read?: unknown
  error?: unknown
}
type ConsistencyPayload = {
  read_at?: unknown
  controller?: { source_sha?: unknown }
  jobs?: ConsistencyJob[]
  modal?: ConsistencyModal[]
  aligned?: unknown
}
type ConsistencyRead =
  | { status: 'ok'; payload: ConsistencyPayload }
  | { status: 'unreported' }
  | { status: 'unreadable'; allowStaleMemo: boolean }

type LiveSha = {
  sha: string | null
  at: string | null
  read: 'ok' | 'unreadable' | 'unreported' | 'split'
  note?: string | null
  stale?: boolean
  read_at?: number
}

async function readControllerConsistency(env: MonitoringEnv, io: CicdIo, slot: Slot): Promise<ConsistencyRead> {
  const readToken = env.MONITORING_CONTROLLER_READ_TOKEN?.trim()
  if (!readToken) return { status: 'unreported' }
  try {
    const response = await slot(() => io.fetch(CONTROLLER_CONSISTENCY_URL, {
      headers: {
        accept: 'application/json',
        'user-agent': 'stockvision-monitoring',
        'X-Monitoring-Read-Token': readToken,
      },
      signal: AbortSignal.timeout(CONTROLLER_CONSISTENCY_TIMEOUT_MS),
    }))
    if (response.status === 503) return { status: 'unreported' }
    if (response.status === 401) return { status: 'unreadable', allowStaleMemo: false }
    if (!response.ok) return { status: 'unreadable', allowStaleMemo: true }
    const body = await response.json() as ConsistencyPayload
    if (!body || !Array.isArray(body.jobs) || !Array.isArray(body.modal)) {
      return { status: 'unreadable', allowStaleMemo: true }
    }
    return { status: 'ok', payload: body }
  } catch {
    return { status: 'unreadable', allowStaleMemo: true }
  }
}

async function memoizeUnitLive(env: MonitoringEnv, unit: UnitId, live: LiveSha, slot: Slot, nowMs: number, allowStaleMemo: boolean): Promise<LiveSha> {
  if (!env.MEMO) return live
  const key = `cicd-live-v1|${unit}`
  const last = (await slot(() => env.MEMO!.get<{ value: LiveSha }>(key)))?.value
  if (live.read === 'ok') {
    if (last?.sha !== live.sha || last?.at !== live.at || !(nowMs - (last?.read_at ?? 0) < LIVE_MEMO_REFRESH_MS)) {
      await slot(() => env.MEMO!.put(key, { value: { sha: live.sha, at: live.at, read: 'ok', read_at: nowMs } }, LIVE_MEMO_TTL_S))
    }
    return live
  }
  if (!allowStaleMemo || last?.read !== 'ok') return live
  const { read_at: _readAt, ...reused } = last
  return { ...reused, stale: true }
}

function deriveJobsLive(payload: ConsistencyPayload, controllerSha: string): LiveSha {
  const jobs = Array.isArray(payload.jobs) ? payload.jobs : []
  if (!jobs.length) return { sha: null, at: null, read: 'unreadable' }
  const okJobs = jobs.filter((j) => j?.read === 'ok')
  const unreadableNames = jobs
    .filter((j) => j?.read !== 'ok')
    .map((j) => (typeof j?.name === 'string' && j.name ? j.name : 'unknown'))

  // Check digest consensus across readable jobs (majority digest = reference; ties flag all readable jobs).
  const digestCounts = new Map<string, number>()
  for (const j of okJobs) {
    if (typeof j.image_digest === 'string' && SHA64.test(j.image_digest)) {
      digestCounts.set(j.image_digest, (digestCounts.get(j.image_digest) ?? 0) + 1)
    }
  }
  const sortedDigests = [...digestCounts.entries()].sort((a, b) => b[1] - a[1])
  const majorityDigest = sortedDigests.length > 1 && sortedDigests[0][1] > sortedDigests[1][1] ? sortedDigests[0][0] : null
  const hasDigestSplit = digestCounts.size > 1 || okJobs.some((j) => !(typeof j.image_digest === 'string' && SHA64.test(j.image_digest)))

  const splitNames: string[] = []
  let sampleSplitSha: string | null = null
  for (const j of okJobs) {
    const name = typeof j.name === 'string' && j.name ? j.name : 'unknown'
    const envSha = typeof j.source_sha_env === 'string' && SHA40.test(j.source_sha_env) ? j.source_sha_env : null
    const labelSha = typeof j.source_sha_label === 'string' && SHA40.test(j.source_sha_label) ? j.source_sha_label : null
    const shaMismatch = envSha !== controllerSha || labelSha !== controllerSha
    const digestMissing = !(typeof j.image_digest === 'string' && SHA64.test(j.image_digest))
    const digestMismatch = hasDigestSplit && (digestMissing || (majorityDigest ? j.image_digest !== majorityDigest : true))
    if (shaMismatch || digestMismatch) {
      splitNames.push(name)
      if (!sampleSplitSha) {
        if (envSha && envSha !== controllerSha) sampleSplitSha = envSha
        else if (labelSha && labelSha !== controllerSha) sampleSplitSha = labelSha
      }
    }
  }
  if (splitNames.length > 0) {
    return { sha: sampleSplitSha, at: null, read: 'split', note: splitNames.join('、') }
  }
  if (unreadableNames.length > 0) {
    return { sha: null, at: null, read: 'unreadable', note: unreadableNames.join('、') }
  }
  const updatedAts = okJobs
    .map((j) => (typeof j.updated_at === 'string' && j.updated_at ? j.updated_at : null))
    .filter((v): v is string => v !== null)
    .sort()
  return { sha: controllerSha, at: updatedAts.length ? updatedAts[updatedAts.length - 1] : null, read: 'ok' }
}

function deriveModalLive(payload: ConsistencyPayload, appName: string, controllerSha: string): LiveSha {
  const entries = Array.isArray(payload.modal) ? payload.modal : []
  const entry = entries.find((m) => m?.app === appName)
  if (!entry || entry.read !== 'ok' || typeof entry.source_sha !== 'string' || !SHA40.test(entry.source_sha)) {
    return { sha: null, at: null, read: 'unreadable' }
  }
  if (entry.source_sha !== controllerSha) {
    return { sha: entry.source_sha, at: null, read: 'split', note: MODAL_SPLIT_NOTE }
  }
  return { sha: entry.source_sha, at: null, read: 'ok' }
}

async function resolveConsistencyUnits(
  env: MonitoringEnv,
  consistency: ConsistencyRead,
  controllerLive: LiveSha,
  slot: Slot,
  nowMs: number,
): Promise<Map<UnitId, LiveSha>> {
  const out = new Map<UnitId, LiveSha>()
  if (consistency.status === 'unreported') {
    for (const unit of CONSISTENCY_UNITS) out.set(unit, { sha: null, at: null, read: 'unreported' })
    return out
  }
  if (consistency.status === 'unreadable') {
    const resolved = await Promise.all(
      CONSISTENCY_UNITS.map((unit) => memoizeUnitLive(env, unit, { sha: null, at: null, read: 'unreadable' }, slot, nowMs, consistency.allowStaleMemo)),
    )
    CONSISTENCY_UNITS.forEach((unit, i) => out.set(unit, resolved[i]))
    return out
  }
  // SPEC §2b: If controller /health itself is unreadable or stale, jobs/Modal MUST NOT be judged split or aligned.
  const controllerFreshSha = controllerLive.read === 'ok' && !controllerLive.stale && controllerLive.sha ? controllerLive.sha : null
  if (!controllerFreshSha) {
    for (const unit of CONSISTENCY_UNITS) {
      out.set(unit, { sha: null, at: null, read: 'unreadable' })
    }
    return out
  }
  const rawByUnit: Record<'jobs' | 'modal' | 'modal_research', LiveSha> = {
    jobs: deriveJobsLive(consistency.payload, controllerFreshSha),
    modal: deriveModalLive(consistency.payload, MODAL_APP_BY_UNIT.modal, controllerFreshSha),
    modal_research: deriveModalLive(consistency.payload, MODAL_APP_BY_UNIT.modal_research, controllerFreshSha),
  }
  // Persist fresh ok reads to memo; do NOT mask live 200 split/unreadable with stale memo.
  const memoized = await Promise.all(
    CONSISTENCY_UNITS.map((unit) => memoizeUnitLive(env, unit, rawByUnit[unit as 'jobs' | 'modal' | 'modal_research'], slot, nowMs, false)),
  )
  CONSISTENCY_UNITS.forEach((unit, i) => out.set(unit, memoized[i]))
  return out
}
async function liveSha(env: MonitoringEnv, io: CicdIo, source: (typeof UNIT_SOURCES)[number], slot: Slot): Promise<LiveSha> {
  if (source.unit === 'monitoring') {
    // A version made by `wrangler secret put` may carry no tag: then 讀不到 until the next deploy.
    const tag = env.CF_VERSION_METADATA?.tag ?? ''
    return SHA40.test(tag) ? { sha: tag, at: env.CF_VERSION_METADATA?.timestamp ?? null, read: 'ok' } : { sha: null, at: null, read: 'unreadable' }
  }
  if (!source.url) return { sha: null, at: null, read: 'unreported' }
  try {
    const { sha, at } = source.pick(await slot(() => readJson(io, source.url!, source.timeoutMs)))
    return typeof sha === 'string' && SHA40.test(sha) ? { sha, at: typeof at === 'string' && at ? at : null, read: 'ok' } : { sha: null, at: null, read: 'unreadable' }
  } catch {
    return { sha: null, at: null, read: 'unreadable' }
  }
}

export type UnitState = 'current' | 'no_change' | 'waiting' | 'deploying' | 'manual' | 'blocked' | 'no_run' | 'behind' | 'split' | 'stale'
  | 'unreadable' | 'github_error' | 'unreported' | 'unknown'
export type UnitRow = { unit: string; live_sha: string | null; behind_commits: number | null; state: UnitState; note: string | null; deployed_at: string | null }
type Classified = { run: GhRun; jobs: GhJob[] | null; row: RunRow; later: Later }

/** The unit against main by the latest push run for the main tip (a dispatch run deploys what it was asked to, so its
 * skipped steps say nothing about the unit). Only the unit's own failed step is 落後 (red). */
export function judgeUnit(unit: UnitStep, live: LiveSha, main: { sha: string; at: string } | null, tipRuns: Classified[] | null, nowMs: number): { state: UnitState; note: string | null } {
  if (live.read !== 'ok') return { state: live.read, note: live.note ?? null }
  // A reused version may predate a rollout that just finished (a cold new revision): never judged 落後 or 一致 from it.
  if (live.stale) return { state: 'stale', note: STALE_LIVE_NOTE }
  if (!main) return { state: 'github_error', note: null }
  if (live.sha === main.sha) return { state: 'current', note: null }
  if (!tipRuns) return { state: 'github_error', note: null }
  const tip = tipRuns[0]
  if (!tip) {
    const age = minutes(main.at, nowMs)
    return age != null && age < RUN_CREATION_GRACE_MIN ? { state: 'deploying', note: '等 CD 建立 run' } : { state: 'no_run', note: null }
  }
  const { row, jobs, later } = tip
  if (!jobs) return { state: 'github_error', note: null }
  if (row.result === 'waiting') return { state: 'waiting', note: row.step }
  if (row.result === 'running' || row.result === 'queued') return { state: 'deploying', note: row.step }
  if (row.result === 'manual' && (unit.unit === 'controller' || unit.bundledWith === 'controller')) return { state: 'manual', note: null }
  const { outcome, step } = unitOutcome(unit, jobs, later)
  if (outcome === 'failed') return { state: 'behind', note: step?.name ?? null }
  if (outcome === 'deployed') return { state: 'behind', note: '已部署但線上版本不是 main' }
  if (row.result === 'nothing' || row.result === 'deployed' || row.result === 'noop') return { state: 'no_change', note: null }
  // Its plan found nothing for it to deploy (the job skipped on that), whatever else in the run failed. Each unit job needs
  // only its own plan, so a skipped job after a successful plan is the plan's choice. Gateway pushes in TWSE hours plan
  // nothing (deploy-controller.yml): once gateway /health reports a SHA, that case owes a deploy and needs its own reading.
  if (jobs.find((j) => j.name === unit.job)?.conclusion === 'skipped' && jobs.find((j) => j.name === unit.plan)?.conclusion === 'success') {
    return { state: 'no_change', note: null }
  }
  // The run stopped before this unit's step (gate, approval, another unit's failure): whether it owed a deploy is unknown.
  return { state: 'blocked', note: row.step }
}

/** A unit's live version, or the last one read within LIVE_MEMO_TTL_S when its endpoint does not answer now. Written back
 * when the version changed or the stored read is an hour old, so a steady unit costs one KV read per refresh. */
async function liveWithMemo(env: MonitoringEnv, io: CicdIo, source: (typeof UNIT_SOURCES)[number], slot: Slot, nowMs: number): Promise<LiveSha> {
  const live = await liveSha(env, io, source, slot)
  if (!env.MEMO || !source.url) return live
  const key = `cicd-live-v1|${source.unit}`
  const last = (await slot(() => env.MEMO!.get<{ value: LiveSha }>(key)))?.value
  if (live.read === 'ok') {
    if (last?.sha !== live.sha || last?.at !== live.at || !(nowMs - (last?.read_at ?? 0) < LIVE_MEMO_REFRESH_MS)) {
      await slot(() => env.MEMO!.put(key, { value: { ...live, read_at: nowMs } }, LIVE_MEMO_TTL_S))
    }
    return live
  }
  if (last?.read !== 'ok') return live
  const { read_at: _readAt, ...reused } = last
  return { ...reused, stale: true }
}

export async function cicdReport(env: MonitoringEnv, nowMs: number, io: CicdIo): Promise<Record<string, unknown>> {
  const unitSteps = DEPLOY_WORKFLOWS.flatMap((workflow) => workflow.units.map((unit) => ({ workflow, unit })))
  const slot = limiter(IO_CONCURRENCY)
  const livesRead = Promise.all(UNIT_SOURCES.map((source) => liveWithMemo(env, io, source, slot, nowMs)))
  const consistencyRead = readControllerConsistency(env, io, slot)
  if (!env.GITHUB_ACTIONS_TOKEN) {
    const [lives, consistency] = await Promise.all([livesRead, consistencyRead])
    const liveBy = new Map<UnitId, LiveSha>(UNIT_SOURCES.map((source, i) => [source.unit, lives[i]]))
    const consistencyUnits = await resolveConsistencyUnits(env, consistency, liveBy.get('controller')!, slot, nowMs)
    for (const [u, l] of consistencyUnits) liveBy.set(u, l)
    const units = unitSteps.map(({ unit }) => {
      const live = liveBy.get(unit.unit)!
      const state: UnitState = live.read !== 'ok' ? live.read : live.stale ? 'stale' : 'unknown'
      return { unit: UNIT_LABELS[unit.unit], live_sha: short(live.sha), behind_commits: null, state,
        note: live.note ?? (live.stale ? STALE_LIVE_NOTE : null), deployed_at: live.at }
    })
    return { status: 'unconfigured', repo: CICD_REPO, errors: [], main: null, runs: [], waiting: [], gate: { rows: [], latest: null, red: null },
      units,
      runs_complete: false,
      pg_routing: buildPgRoutingStatus(env, 'HYPERDRIVE_MONITORING'),
      summary: { units_behind: null, units_split: units.filter((u) => u.state === 'split').length, waiting: null, max_wait_min: null, gate_latest: null, gate_red: null, failures: null, gate_blocked: null, noop: null, manual: null } }
  }
  const gh = github(env, io, slot)
  const errors = new Set<string>()
  const attempt = async <T>(fallback: T, read: () => Promise<T>): Promise<T> => {
    try { return await read() } catch (error) {
      errors.add(error instanceof GithubError ? `GitHub ${error.status}（${error.path}）` : 'GitHub 讀取逾時或失敗')
      return fallback
    }
  }
  const mainRead = attempt(null, async () => {
    const body = await gh.get<{ commit: { sha: string; commit: { committer: { date: string } } } }>('/branches/main')
    return { sha: body.commit.sha, at: body.commit.commit.committer.date }
  })
  const workflowsRead = Promise.all(DEPLOY_WORKFLOWS.map((workflow) => attempt(null as Classified[] | null, async () => {
    const { workflow_runs: runs } = await gh.get<{ workflow_runs: GhRun[] }>(`/actions/workflows/${workflow.file}/runs?branch=main&per_page=${CICD_RUN_LIMIT}`)
    return Promise.all(runs.map(async (run): Promise<Classified> => {
      const later = runs.filter((other) => other.event === 'push' && ms(other.created_at) > ms(run.created_at)).map((other) => other.created_at)
      const jobs = await attempt(null as GhJob[] | null, () => runJobs(gh, run))
      const row: RunRow = jobs ? classifyRun(workflow, run, jobs, nowMs, later)
        : { workflow: workflow.label, run_id: run.id, url: run.html_url, sha: short(run.head_sha) ?? '', event: run.event, created_at: run.created_at,
          finished_at: run.status === 'completed' ? run.updated_at : null, result: 'unreadable', step: null, units: '', waited_min: null }
      return { run, jobs, row, later }
    }))
  })))
  const gateRead = attempt(null as { run: GhRun; result: string }[] | null, async () => {
    const { workflow_runs: runs } = await gh.get<{ workflow_runs: GhRun[] }>(`/actions/workflows/ci.yml/runs?branch=main&event=push&per_page=${CICD_GATE_LIMIT}`)
    return Promise.all(runs.map(async (run) => {
      const jobs = await attempt(null as GhJob[] | null, () => runJobs(gh, run, ['gate']))
      const gate = jobs?.find((job) => job.name === 'gate')
      const result = !jobs ? 'unreadable' : !gate ? (run.status === 'completed' ? 'missing' : 'running') : gate.status !== 'completed' ? 'running' : gate.conclusion ?? 'running'
      return { run, result }
    }))
  })
  const [lives, consistency, main, perWorkflow, gateRuns] = await Promise.all([livesRead, consistencyRead, mainRead, workflowsRead, gateRead])
  const liveBy = new Map<UnitId, LiveSha>(UNIT_SOURCES.map((source, i) => [source.unit, lives[i]]))
  const consistencyUnits = await resolveConsistencyUnits(env, consistency, liveBy.get('controller')!, slot, nowMs)
  for (const [u, l] of consistencyUnits) liveBy.set(u, l)

  const units = await Promise.all(unitSteps.map(async ({ workflow, unit }): Promise<UnitRow> => {
    const live = liveBy.get(unit.unit)!
    const runs = perWorkflow[DEPLOY_WORKFLOWS.indexOf(workflow)]
    const tipRuns = runs ? runs.filter(({ run }) => run.head_sha === main?.sha && run.event === 'push') : null
    const { state, note } = judgeUnit(unit, live, main, tipRuns, nowMs)
    let behind: number | null = live.sha && main ? (live.sha === main.sha ? 0 : null) : null
    if (behind === null && live.sha && main) {
      const key = `cicd-compare-v1|${live.sha}|${main.sha}`
      behind = await gh.memoGet<number>(key) ?? await attempt(null, async () => {
        const body = await gh.get<{ ahead_by: number }>(`/compare/${live.sha}...${main.sha}?per_page=1`)
        await gh.memoPut(key, body.ahead_by, COMPARE_MEMO_TTL_S)
        return body.ahead_by
      })
    }
    // Without a deploy time of its own: the run that deployed this very commit.
    const deployedStep = live.at ? null : (runs ?? []).filter(({ run }) => run.head_sha === live.sha)
      .map(({ jobs, later }) => jobs ? unitOutcome(unit, jobs, later) : null).find((o) => o?.outcome === 'deployed')?.step
    return { unit: UNIT_LABELS[unit.unit], live_sha: short(live.sha), behind_commits: behind, state, note: note ?? (live.stale ? STALE_LIVE_NOTE : null),
      deployed_at: live.at ?? deployedStep?.completed_at ?? null }
  }))
  const runs = perWorkflow.flatMap((items) => items ?? []).map(({ row }) => row).sort((a, b) => ms(b.created_at) - ms(a.created_at))
  // Every deploy run and its jobs were read: only then does 0 waiting mean nothing waits for approval.
  const runsComplete = perWorkflow.every((items) => items !== null && items.every(({ jobs }) => jobs !== null))
  const waiting = runs.filter((row) => row.result === 'waiting')
  const gateRows = (gateRuns ?? []).map(({ run, result }) => ({ sha: short(run.head_sha), created_at: run.created_at, result, url: run.html_url }))
  const gateLatest = gateRuns ? (gateRows[0]?.result ?? null) : 'unreadable'
  return {
    status: errors.size ? 'partial' : 'ok', repo: CICD_REPO, errors: [...errors],
    main: main ? { sha: short(main.sha), committed_at: main.at } : null,
    units, runs, waiting, runs_complete: runsComplete,
    pg_routing: buildPgRoutingStatus(env, 'HYPERDRIVE_MONITORING'),
    gate: { rows: gateRows, latest: gateLatest, red: gateRows.filter((row) => row.result === 'failure').length },
    summary: {
      units_behind: units.filter((u) => u.state === 'behind').length,
      units_split: units.filter((u) => u.state === 'split').length,
      waiting: waiting.length,
      max_wait_min: waiting.length ? Math.max(...waiting.map((row) => row.waited_min ?? 0)) : 0,
      gate_latest: gateLatest,
      gate_red: gateRows.filter((row) => row.result === 'failure').length,
      failures: runs.filter((row) => row.result === 'failure').length,
      gate_blocked: runs.filter((row) => row.result === 'gate_blocked').length,
      noop: runs.filter((row) => row.result === 'noop').length,
      manual: runs.filter((row) => row.result === 'manual').length,
    },
  }
}
