import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { CI_GATE_STEP, CICD_REPO, cicdReport, classifyRun, CONTROLLER_CONSISTENCY_URL, DEPLOY_WORKFLOWS, isMainMovedNoop, limiter, MANUAL_RELEASE_STEP, MODAL_SPLIT_NOTE, STALE_LIVE_NOTE, TIP_STEP } from './cicd'
import type { Memo, MonitoringEnv } from './env'
import { CICD_ROUTES, createMonitoringHandler, TIMELINE_TTL_S } from './index'
import { accessHeaders, accessKeys, fakeCache, TEST_AUD, TEST_TEAM, TEST_TOKEN } from './monitoringAuth.testSupport'

// 2026-12-04 (Fri) 19:00 TW.
const NOW = Date.parse('2026-12-04T11:00:00Z')
const GH_TOKEN = 'ghp-test-token-never-in-output'
const CONSISTENCY_TOKEN = 'mon-ctrl-read-token-never-in-output'
const sha = (c: string) => c.repeat(40)
const digest = (c: string) => c.repeat(64)
const MAIN = sha('a')
const API = `https://api.github.com/repos/${CICD_REPO}`
const [CLOUDFLARE, CONTROLLER] = DEPLOY_WORKFLOWS
const ROLLOUT = 'Rollout (controller no-traffic -> paper admission -> Modal -> jobs -> traffic)'

const step = (name: string, conclusion: string | null, status = 'completed', started = '2026-12-04T09:00:00Z', completed = '2026-12-04T09:05:00Z') => ({ name, status, conclusion, started_at: started, completed_at: completed })
const run = (id: number, head: string, status: string, conclusion: string | null, created = '2026-12-04T09:00:00Z', event = 'push') =>
  ({ id, head_sha: head, status, conclusion, event, created_at: created, updated_at: '2026-12-04T09:30:00Z', html_url: `https://github.com/${CICD_REPO}/actions/runs/${id}` })
const job = (name: string, status: string, conclusion: string | null, steps: ReturnType<typeof step>[] = [], started: string | null = '2026-12-04T09:01:00Z', completed: string | null = '2026-12-04T09:30:00Z') =>
  ({ name, status, conclusion, created_at: started, started_at: started, completed_at: completed, steps })
const plan = job('plan', 'completed', 'success', [step('Set up job', 'success'), step('Select units', 'success')])
const cfSteps = (worker: string, monitoring: string, pages: string) => [step('Set up job', 'success'), step(TIP_STEP, 'success'),
  step('Take the production turn', 'success'), step('Deploy Worker', worker), step('Verify Worker', worker), step('Deploy monitoring Worker', monitoring),
  step('Deploy Pages', pages), step('Post Run actions/checkout', 'success'), step('Complete job', 'success')]
const controllerJob = (rollout: string, started = '2026-12-04T09:10:00Z') => job('controller', 'completed', rollout === 'failure' ? 'failure' : 'success',
  [step(TIP_STEP, 'success'), step('Admission (read-only)', 'success'), step('Build', 'success'), step(ROLLOUT, rollout, 'completed', started)])

test('step names cicd.ts reads are the workflow files\' (a renamed step would read as nothing deployed)', () => {
  const yaml = (file: string) => readFileSync(new URL(`../../../.github/workflows/${file}`, import.meta.url), 'utf8')
  const names = (file: string) => [...yaml(file).matchAll(/^\s+- name: (.+)$/gm)].map((m) => m[1].trim())
  const jobs = (file: string) => [...yaml(file).matchAll(/^ {2}([a-z][a-z-]*):\s*$/gm)].map((m) => m[1])
  for (const workflow of DEPLOY_WORKFLOWS) {
    for (const unit of workflow.units) {
      assert.ok(jobs(workflow.file).includes(unit.job), `${workflow.file}: job ${unit.job}`)
      assert.ok(jobs(workflow.file).includes(unit.plan), `${workflow.file}: job ${unit.plan}`)
      assert.ok(names(workflow.file).some(unit.step), `${workflow.file}: ${unit.unit} deploy step`)
    }
    assert.ok(names(workflow.file).includes(TIP_STEP), `${workflow.file}: ${TIP_STEP}`)
    assert.ok(names(workflow.file).includes(CI_GATE_STEP), `${workflow.file}: ${CI_GATE_STEP}`)
  }
  assert.ok(names('deploy-controller.yml').includes(MANUAL_RELEASE_STEP))
  assert.ok(names('deploy-controller.yml').includes('Verify gateway'))
  assert.ok(names('deploy-controller.yml').includes('Verify'), 'the controller no-op reads how long Verify took')
  assert.match(yaml('deploy-controller.yml'), /no rollout in this run"; exit 0/)
  assert.ok(jobs('ci.yml').includes('gate'))
})

test('classifyRun: deployed, nothing, main-moved no-op, failure, manual release, rejection and the three cancellations', () => {
  const deployed = classifyRun(CLOUDFLARE, run(1, MAIN, 'completed', 'success'), [plan, job('cloudflare', 'completed', 'success', cfSteps('success', 'skipped', 'success'))], NOW)
  assert.deepEqual([deployed.result, deployed.units], ['deployed', 'Worker、Pages'])
  assert.equal(classifyRun(CLOUDFLARE, run(2, MAIN, 'completed', 'success'), [plan, job('cloudflare', 'completed', 'skipped', [], null, null)], NOW).result, 'nothing')
  const moved = job('cloudflare', 'completed', 'success', [step('Set up job', 'success'), step(TIP_STEP, 'success'), step('Take the production turn', 'skipped'),
    step('Deploy Worker', 'skipped'), step('Post Run actions/checkout', 'success'), step('Complete job', 'success')])
  assert.equal(isMainMovedNoop(moved), true)
  assert.equal(classifyRun(CLOUDFLARE, run(3, sha('b'), 'completed', 'success'), [plan, moved], NOW).result, 'noop')
  const manual = classifyRun(CONTROLLER, run(4, sha('c'), 'completed', 'failure'), [job('plan', 'completed', 'failure', [step('Select units', 'success'), step(MANUAL_RELEASE_STEP, 'failure')])], NOW)
  assert.deepEqual([manual.result, manual.step], ['manual', MANUAL_RELEASE_STEP])
  const broke = classifyRun(CONTROLLER, run(41, sha('c'), 'completed', 'failure'), [plan, job('controller', 'completed', 'failure', [step(TIP_STEP, 'success'), step('Build', 'failure')])], NOW)
  assert.deepEqual([broke.result, broke.step], ['failure', 'Build'])
  // 11/28 46168870581: production rejected after 8 h; the job failed with no step.
  const rejected = classifyRun(CLOUDFLARE, run(42, sha('c'), 'completed', 'failure'), [plan, job('cloudflare', 'completed', 'failure', [], '2026-12-04T05:00:00Z', '2026-12-04T09:00:00Z')], NOW)
  assert.deepEqual([rejected.result, rejected.step, rejected.waited_min], ['rejected', 'cloudflare', 240])
  assert.equal(classifyRun(CLOUDFLARE, run(5, sha('d'), 'completed', 'cancelled'), [], NOW).result, 'cancelled_queued')
  const waited = classifyRun(CONTROLLER, run(6, sha('e'), 'completed', 'cancelled'), [plan, job('controller', 'completed', 'cancelled', [], '2026-12-04T05:00:00Z', '2026-12-04T09:30:00Z')], NOW)
  assert.deepEqual([waited.result, waited.waited_min], ['cancelled_waiting', 270])
  const mid = classifyRun(CONTROLLER, run(7, sha('f'), 'completed', 'cancelled'), [plan, job('controller', 'completed', 'cancelled',
    [step('Set up job', 'success'), step(TIP_STEP, 'success'), step('Build', 'success'), step(ROLLOUT, 'cancelled')])], NOW)
  assert.deepEqual([mid.result, mid.step], ['cancelled_running', ROLLOUT])
  // A job that timed out before any step was not a rejected approval.
  const timedOut = classifyRun(CLOUDFLARE, run(43, sha('c'), 'completed', 'failure'), [plan, job('cloudflare', 'completed', 'timed_out', [])], NOW)
  assert.deepEqual([timedOut.result, timedOut.step], ['failure', 'cloudflare'])
  // A pushed commit whose ci gate failed: CD waits for CI (not a deploy failure); the gateway job checks it itself.
  const gate = classifyRun(CLOUDFLARE, run(44, sha('c'), 'completed', 'failure'), [job('plan', 'completed', 'failure', [step('Select units', 'success'), step(CI_GATE_STEP, 'failure')])], NOW)
  assert.deepEqual([gate.result, gate.step], ['gate_blocked', CI_GATE_STEP])
})

test('classifyRun: a step that found main had moved and exited 0 is a no-op, not a deploy', () => {
  // Rollout started 09:10; a newer push run was created at 09:05 → "main moved; not rolling out".
  assert.equal(classifyRun(CONTROLLER, run(8, sha('b'), 'completed', 'success'), [plan, controllerJob('success')], NOW, ['2026-12-04T09:05:00Z']).result, 'noop')
  // The newer push came after Rollout had started: it rolled out.
  const rolled = classifyRun(CONTROLLER, run(9, sha('b'), 'completed', 'success'), [plan, controllerJob('success')], NOW, ['2026-12-04T09:20:00Z'])
  assert.deepEqual([rolled.result, rolled.units], ['deployed', 'Controller'])
  // Deploy Worker does not check main again: it deployed even with a newer push before it.
  const worker = classifyRun(CLOUDFLARE, run(10, sha('b'), 'completed', 'success'), [plan, job('cloudflare', 'completed', 'success', cfSteps('success', 'skipped', 'skipped'))], NOW, ['2026-12-04T08:59:00Z'])
  assert.deepEqual([worker.result, worker.units], ['deployed', 'Worker'])
  // Deploy gateway exits 0 with skipped=main-moved and Verify gateway is skipped.
  const gateway = job('gateway', 'completed', 'success', [step(TIP_STEP, 'success'), step('Deploy gateway', 'success'), step('Verify gateway', 'skipped')])
  assert.equal(classifyRun(CONTROLLER, run(11, sha('b'), 'completed', 'success'), [plan, job('controller', 'completed', 'skipped', [], null, null), gateway], NOW).result, 'noop')
  // Rollout waited for its production turn past the newer push's creation… or not: a Verify that found no rollout exits at once.
  const verify = (seconds: number) => step('Verify', 'success', 'completed', '2026-12-04T09:40:00Z', new Date(Date.parse('2026-12-04T09:40:00Z') + seconds * 1000).toISOString())
  const withVerify = (seconds: number) => ({ ...controllerJob('success'), steps: [...controllerJob('success').steps, verify(seconds)] })
  assert.equal(classifyRun(CONTROLLER, run(13, sha('b'), 'completed', 'success'), [plan, withVerify(1)], NOW).result, 'noop')
  assert.equal(classifyRun(CONTROLLER, run(14, sha('b'), 'completed', 'success'), [plan, withVerify(90)], NOW).result, 'deployed')
})

test('classifyRun: a job waiting for approval counts while the run is in progress', () => {
  const both = classifyRun(CONTROLLER, run(12, MAIN, 'in_progress', null), [plan, job('controller', 'in_progress', null, [step(TIP_STEP, 'success'), step('Build', null, 'in_progress')]),
    job('gateway', 'waiting', null, [], '2026-12-04T10:15:00Z', null)], NOW)
  assert.deepEqual([both.result, both.step, both.waited_min, both.finished_at], ['waiting', 'gateway', 45, null])
})

type Stub = Record<string, unknown>
type CapturedCall = { url: string; headers: Record<string, string> }
function stubFetch(routes: Stub, calls: string[] = [], status: Record<string, number> = {}, captured?: CapturedCall[]): typeof fetch {
  return (async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input)
    calls.push(url)
    if (captured) {
      const hdrs: Record<string, string> = {}
      const raw = init?.headers
      if (raw && !(raw instanceof Headers) && !Array.isArray(raw)) {
        for (const [k, v] of Object.entries(raw)) hdrs[k.toLowerCase()] = String(v)
      }
      captured.push({ url, headers: hdrs })
    }
    if (status[url]) return new Response('{}', { status: status[url] })
    const body = routes[url]
    if (body === undefined) return new Response('{}', { status: 404 })
    if (body instanceof Error) throw body
    return Response.json(body)
  }) as typeof fetch
}

const WORKER_HEALTH = 'https://stockvision-worker.angus-solo-dev.workers.dev/api/health'
const PAGES = 'https://stockvision-frontend.pages.dev/production-provenance.json'
const CONTROLLER_HEALTH = 'https://ml-controller-530028717113.asia-east1.run.app/health'
const consistencyBody = (
  controllerSha: string,
  overrides: {
    jobs?: Array<Record<string, unknown>>
    modal?: Array<Record<string, unknown>>
    aligned?: boolean | null
  } = {},
) => ({
  read_at: '2026-12-04T10:59:00Z',
  controller: { source_sha: controllerSha },
  jobs: overrides.jobs ?? [
    { name: 'stockvision-evening-chain', source_sha_env: controllerSha, source_sha_label: controllerSha, image_digest: digest('1'), generation: 4, updated_at: '2026-12-04T09:15:00Z', latest_execution: null, read: 'ok', error: null },
    { name: 'l4-distribution-refresh', source_sha_env: controllerSha, source_sha_label: controllerSha, image_digest: digest('1'), generation: 4, updated_at: '2026-12-04T09:16:00Z', latest_execution: null, read: 'ok', error: null },
  ],
  modal: overrides.modal ?? [
    { app: 'stockvision-ml', source_sha: controllerSha, tree_sha: sha('e'), read: 'ok', error: null },
    { app: 'stockvision-strategy-mining', source_sha: controllerSha, tree_sha: sha('f'), read: 'ok', error: null },
  ],
  aligned: overrides.aligned !== undefined ? overrides.aligned : true,
})
const lives: Stub = {
  [WORKER_HEALTH]: { provenance: { sourceSha: MAIN, deployedAt: '2026-12-04T06:48:04Z' } },
  [PAGES]: { sourceSha: sha('9') },
  [CONTROLLER_HEALTH]: { provenance: { sourceSha: sha('8') } },
}
const baseEnv = { CF_VERSION_METADATA: { id: 'v1', tag: sha('7'), timestamp: '2026-12-03T10:00:00Z' } } as unknown as MonitoringEnv
const token = { ...baseEnv, GITHUB_ACTIONS_TOKEN: GH_TOKEN } as MonitoringEnv
const RUNS = (file: string) => `${API}/actions/workflows/${file}/runs?branch=main&per_page=20`
const JOBS = (id: number) => `${API}/actions/runs/${id}/jobs?filter=latest&per_page=100`
const GATE_RUNS = `${API}/actions/workflows/ci.yml/runs?branch=main&event=push&per_page=10`

function github(): Stub {
  return {
    [`${API}/branches/main`]: { commit: { sha: MAIN, commit: { committer: { date: '2026-12-04T08:50:00Z' } } } },
    [RUNS('deploy-cloudflare.yml')]: { workflow_runs: [run(11, MAIN, 'completed', 'success', '2026-12-04T09:00:00Z'), run(10, sha('9'), 'completed', 'success', '2026-12-04T06:40:00Z'), run(9, sha('c'), 'completed', 'cancelled', '2026-12-04T06:30:00Z')] },
    [JOBS(11)]: { jobs: [plan, job('cloudflare', 'completed', 'success', cfSteps('success', 'skipped', 'skipped'))] },
    [JOBS(10)]: { jobs: [plan, job('cloudflare', 'completed', 'success', cfSteps('skipped', 'success', 'success'))] },
    [JOBS(9)]: { jobs: [] },
    [RUNS('deploy-controller.yml')]: { workflow_runs: [run(21, MAIN, 'waiting', null, '2026-12-04T09:00:00Z'), run(20, sha('d'), 'completed', 'failure', '2026-12-03T09:00:00Z')] },
    [JOBS(21)]: { jobs: [plan, job('controller', 'waiting', null, [], '2026-12-04T10:00:00Z', null)] },
    [JOBS(20)]: { jobs: [plan, job('controller', 'completed', 'failure', [step(TIP_STEP, 'success'), step('Admission (read-only)', 'failure')])] },
    [GATE_RUNS]: { workflow_runs: [run(31, MAIN, 'completed', 'failure'), run(30, sha('b'), 'completed', 'success')] },
    [JOBS(31)]: { jobs: [job('suite (worker)', 'completed', 'success'), job('gate', 'completed', 'failure')] },
    [JOBS(30)]: { jobs: [job('gate', 'completed', 'success')] },
    [`${API}/compare/${sha('9')}...${MAIN}?per_page=1`]: { ahead_by: 3 },
    [`${API}/compare/${sha('7')}...${MAIN}?per_page=1`]: { ahead_by: 5 },
    [`${API}/compare/${sha('8')}...${MAIN}?per_page=1`]: { ahead_by: 12 },
  }
}
const unitStates = (body: any) => body.units.map((u: any) => [u.unit, u.state])

test('cicdReport: each unit against main by the tip push run, approvals waiting, gate and no token anywhere', async () => {
  const calls: string[] = []
  const body = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...github() }, calls) }) as any
  assert.equal(body.status, 'ok')
  assert.deepEqual(body.units.map((u: any) => [u.unit, u.state, u.behind_commits, u.live_sha]), [
    ['Worker', 'current', 0, 'aaaaaaa'],
    ['監控 Worker', 'no_change', 5, '7777777'],
    ['Pages', 'no_change', 3, '9999999'],
    ['Controller', 'waiting', 12, '8888888'],
    ['Cloud Run jobs（10）', 'unreported', null, null],
    ['Modal ML', 'unreported', null, null],
    ['Modal 策略挖掘', 'unreported', null, null],
    ['Gateway', 'unreported', null, null],
  ])
  assert.equal(body.units[0].deployed_at, '2026-12-04T06:48:04Z')
  assert.equal(body.units[2].deployed_at, '2026-12-04T09:05:00Z', 'Pages has no deployedAt: the run that deployed its live commit')
  assert.equal(body.units[3].deployed_at, null, 'no run in the window deployed the controller\'s live commit')
  assert.deepEqual(body.runs.map((r: any) => [r.workflow, r.run_id, r.result]), [
    ['Cloudflare', 11, 'deployed'], ['Controller', 21, 'waiting'], ['Cloudflare', 10, 'deployed'], ['Cloudflare', 9, 'cancelled_queued'], ['Controller', 20, 'failure'],
  ])
  assert.deepEqual(body.waiting.map((r: any) => [r.run_id, r.waited_min]), [[21, 60]])
  assert.deepEqual([body.gate.latest, body.gate.red, body.gate.rows.length], ['failure', 1, 2])
  assert.deepEqual(body.summary, { units_behind: 0, units_split: 0, waiting: 1, max_wait_min: 60, gate_latest: 'failure', gate_red: 1, failures: 1, gate_blocked: 0, noop: 0, manual: 0 })
  assert.equal(body.runs_complete, true)
  assert.ok(!JSON.stringify(body).includes(GH_TOKEN))
  assert.ok(calls.every((url) => !url.includes(GH_TOKEN) && url !== CONTROLLER_CONSISTENCY_URL))
})

test('cicdReport: an expired token reads 讀不到 GitHub for every unit, never 一致 or 落後', async () => {
  const gh = github()
  const status = Object.fromEntries(Object.keys(gh).map((url) => [url, 401]))
  const body = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...gh }, [], status) }) as any
  assert.equal(body.status, 'partial')
  assert.ok(body.errors.includes('GitHub 401（/branches/main）'))
  assert.deepEqual(unitStates(body), [
    ['Worker', 'github_error'], ['監控 Worker', 'github_error'], ['Pages', 'github_error'], ['Controller', 'github_error'],
    ['Cloud Run jobs（10）', 'unreported'], ['Modal ML', 'unreported'], ['Modal 策略挖掘', 'unreported'], ['Gateway', 'unreported'],
  ])
  assert.equal(body.gate.latest, 'unreadable')
})

test('cicdReport: a workflow whose runs cannot be read leaves its units unread, not behind', async () => {
  const body = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...github() }, [], { [RUNS('deploy-cloudflare.yml')]: 502 }) }) as any
  assert.equal(body.status, 'partial')
  assert.deepEqual(unitStates(body).slice(0, 4), [['Worker', 'current'], ['監控 Worker', 'github_error'], ['Pages', 'github_error'], ['Controller', 'waiting']])
  assert.equal(body.summary.units_behind, 0)
  assert.equal(body.runs_complete, false, '0 waiting is not known when a workflow was not read')
  // One run's jobs failing marks that run, not the workflow.
  const one = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...github(), [JOBS(10)]: new Error('timeout') }) }) as any
  assert.equal(one.runs.find((r: any) => r.run_id === 10).result, 'unreadable')
  assert.equal(one.units[2].state, 'no_change')
  assert.equal(one.runs_complete, false)
})

test('cicdReport: the tip read by its push run (dispatch ignored); no run yet is 部署中, none after 15 min 沒有 CD run', async () => {
  const gh = github()
  // A dispatch dry-run on the tip skipped Rollout; it says nothing about the controller.
  gh[RUNS('deploy-controller.yml')] = { workflow_runs: [run(22, MAIN, 'completed', 'success', '2026-12-04T10:30:00Z', 'workflow_dispatch'), run(20, sha('d'), 'completed', 'failure', '2026-12-03T09:00:00Z')] }
  gh[JOBS(22)] = { jobs: [plan, controllerJob('skipped')] }
  const early = await cicdReport(token, Date.parse('2026-12-04T09:00:00Z'), { fetch: stubFetch({ ...lives, ...gh }) }) as any
  assert.deepEqual(early.units[3].state, 'deploying')
  const late = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...gh }) }) as any
  assert.deepEqual(late.units[3].state, 'no_run')
})

test('cicdReport: only the unit whose own step failed is behind; the others in that run are blocked', async () => {
  const gh = github()
  gh[JOBS(11)] = { jobs: [plan, job('cloudflare', 'completed', 'failure', cfSteps('failure', 'skipped', 'skipped'))] }
  gh[RUNS('deploy-cloudflare.yml')] = { workflow_runs: [run(11, MAIN, 'completed', 'failure', '2026-12-04T09:00:00Z'), run(10, sha('9'), 'completed', 'success', '2026-12-04T06:40:00Z')] }
  const body = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...gh, [WORKER_HEALTH]: { provenance: { sourceSha: sha('6') } }, [`${API}/compare/${sha('6')}...${MAIN}?per_page=1`]: { ahead_by: 1 } }) }) as any
  assert.deepEqual(body.units.slice(0, 3).map((u: any) => [u.unit, u.state, u.note]), [['Worker', 'behind', 'Deploy Worker'], ['監控 Worker', 'blocked', 'Deploy Worker'], ['Pages', 'blocked', 'Deploy Worker']])
  assert.equal(body.summary.units_behind, 1)
  // The identity refusal on the tip is a manual release for the controller.
  gh[RUNS('deploy-controller.yml')] = { workflow_runs: [run(23, MAIN, 'completed', 'failure', '2026-12-04T09:00:00Z')] }
  gh[JOBS(23)] = { jobs: [job('plan', 'completed', 'failure', [step(MANUAL_RELEASE_STEP, 'failure')])] }
  const manual = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...gh }) }) as any
  assert.equal(manual.units[3].state, 'manual')
  // The gateway failed while the controller's plan found nothing for it: the controller had nothing to deploy.
  gh[RUNS('deploy-controller.yml')] = { workflow_runs: [run(24, MAIN, 'completed', 'failure', '2026-12-04T09:00:00Z')] }
  gh[JOBS(24)] = { jobs: [plan, job('controller', 'completed', 'skipped', [], null, null), job('gateway-plan', 'completed', 'success'),
    job('gateway', 'completed', 'failure', [step(TIP_STEP, 'success'), step('Deploy gateway', 'failure')])] }
  const gatewayBroke = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...gh }) }) as any
  assert.deepEqual([gatewayBroke.units[3].state, gatewayBroke.runs[0].result], ['no_change', 'failure'])
  // A ci gate that blocked the tip: the units wait for CI (amber), and it is not counted as a CD failure.
  gh[JOBS(24)] = { jobs: [job('plan', 'completed', 'failure', [step(CI_GATE_STEP, 'failure')]), job('controller', 'completed', 'skipped', [], null, null)] }
  const gated = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...gh }) }) as any
  const controllerFailures = gated.runs.filter((r: any) => r.workflow === 'Controller' && r.result === 'failure').length
  assert.deepEqual([gated.units[3].state, gated.units[3].note, gated.summary.gate_blocked, controllerFailures], ['blocked', CI_GATE_STEP, 1, 0])
})

test('cicdReport: completed runs come from the memo the second time; running ones are always read', async () => {
  const store = new Map<string, unknown>()
  const memo: Memo = { get: async <T>(key: string) => (store.get(key) as T) ?? null, put: async (key, value) => { store.set(key, value) } }
  const puts: string[] = []
  const counted: Memo = { get: memo.get, put: async (key, value, ttl) => { puts.push(key); await memo.put(key, value, ttl) } }
  const first: string[] = []
  await cicdReport({ ...token, MEMO: counted }, NOW, { fetch: stubFetch({ ...lives, ...github() }, first) })
  assert.equal(puts.filter((key) => key.startsWith('cicd-live')).length, 3)
  const second: string[] = []
  puts.length = 0
  await cicdReport({ ...token, MEMO: counted }, NOW, { fetch: stubFetch({ ...lives, ...github() }, second) })
  assert.deepEqual(puts.filter((key) => key.startsWith('cicd-live')), [], 'an unchanged version is not written again')
  // …until the stored read is an hour old: the 6 h keep runs from the last read, not the last deploy.
  await cicdReport({ ...token, MEMO: counted }, NOW + 3600_000, { fetch: stubFetch({ ...lives, ...github() }) })
  assert.equal(puts.filter((key) => key.startsWith('cicd-live')).length, 3)
  assert.ok(![...store.values()].some((v: any) => v?.value?.stale), 'the memo never stores a reused mark')
  assert.ok(first.includes(JOBS(11)) && first.some((url) => url.includes('/compare/')))
  assert.deepEqual(second.filter((url) => url.includes('/jobs')), [JOBS(21)], 'only the waiting run is read again')
  assert.ok(!second.some((url) => url.includes('/compare/')))
  assert.ok([...store.keys()].some((key) => key.endsWith('|gate')), 'the ci run stores its gate job only')
  assert.ok(!JSON.stringify([...store.values()]).includes('suite (worker)'))
  // A cold controller that times out reuses the version read last time, marked as reused.
  const cold = await cicdReport({ ...token, MEMO: memo }, NOW, { fetch: stubFetch({ ...lives, ...github(), [CONTROLLER_HEALTH]: new Error('timeout') }) }) as any
  assert.deepEqual([cold.units[3].state, cold.units[3].live_sha, cold.units[3].note, cold.units[3].behind_commits], ['stale', '8888888', STALE_LIVE_NOTE, 12])
  // Right after a rollout of the tip the new revision starts cold: the reused version predates it and must not read 落後.
  const gh = github()
  gh[RUNS('deploy-controller.yml')] = { workflow_runs: [run(25, MAIN, 'completed', 'success', '2026-12-04T09:00:00Z')] }
  gh[JOBS(25)] = { jobs: [plan, controllerJob('success')] }
  const rolled = await cicdReport({ ...token, MEMO: memo }, NOW, { fetch: stubFetch({ ...lives, ...gh, [CONTROLLER_HEALTH]: new Error('timeout') }) }) as any
  assert.deepEqual([rolled.runs[0].result, rolled.units[3].state, rolled.summary.units_behind], ['deployed', 'stale', 0])
  const coldNoRun = await cicdReport({ ...baseEnv, MEMO: memo }, NOW, { fetch: stubFetch({ ...lives, [CONTROLLER_HEALTH]: new Error('timeout') }) }) as any
  assert.deepEqual([coldNoRun.units[3].state, coldNoRun.units[3].live_sha, coldNoRun.units[3].note], ['stale', '8888888', STALE_LIVE_NOTE])
})

test('limiter: a freed slot goes to the waiter, never one more than the limit', async () => {
  const slot = limiter(2)
  let active = 0
  let peak = 0
  const task = async () => { active++; peak = Math.max(peak, active); await new Promise((r) => setTimeout(r, 1)); active-- }
  const batch = Array.from({ length: 6 }, () => slot(task))
  // A newcomer arriving as a slot frees must queue behind the waiters.
  await new Promise((r) => setTimeout(r, 1))
  await Promise.all([...batch, slot(task), slot(task)])
  assert.equal(peak, 2)
})

test('cicdReport: no token = unconfigured, live SHAs still read, GitHub never called; an untagged version is unreadable', async () => {
  const calls: string[] = []
  const body = await cicdReport({ CF_VERSION_METADATA: { id: 'v2', tag: '', timestamp: 'x' } } as unknown as MonitoringEnv, NOW, { fetch: stubFetch(lives, calls) }) as any
  assert.equal(body.status, 'unconfigured')
  assert.ok(calls.every((url) => new URL(url).host !== 'api.github.com'))
  assert.deepEqual(body.units.map((u: any) => [u.unit, u.state, u.live_sha]), [
    ['Worker', 'unknown', 'aaaaaaa'], ['監控 Worker', 'unreadable', null], ['Pages', 'unknown', '9999999'], ['Controller', 'unknown', '8888888'],
    ['Cloud Run jobs（10）', 'unreported', null], ['Modal ML', 'unreported', null], ['Modal 策略挖掘', 'unreported', null], ['Gateway', 'unreported', null],
  ])
})

test('cicdReport: jobs/Modal via /deploy/consistency — single fetch, aligned/no_change/behind/split/unreadable/stale/401/503, controller guard, and zero token leak', async () => {
  const withCtrlToken = { ...token, MONITORING_CONTROLLER_READ_TOKEN: CONSISTENCY_TOKEN } as MonitoringEnv
  const byName = (body: any, name: string) => body.units.find((u: any) => u.unit === name)

  // 1. All 3 aligned at MAIN — fetched ONCE with X-Monitoring-Read-Token ONLY on /deploy/consistency
  const calls: string[] = []
  const captured: CapturedCall[] = []
  const alignedBody = await cicdReport(withCtrlToken, NOW, {
    fetch: stubFetch({
      ...lives,
      ...github(),
      [CONTROLLER_HEALTH]: { provenance: { sourceSha: MAIN } },
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(MAIN),
    }, calls, {}, captured),
  }) as any
  assert.equal(calls.filter((u) => u === CONTROLLER_CONSISTENCY_URL).length, 1, 'consistency endpoint fetched exactly once for all 3 units')
  const consistencyReq = captured.find((c) => c.url === CONTROLLER_CONSISTENCY_URL)!
  assert.equal(consistencyReq.headers['x-monitoring-read-token'], CONSISTENCY_TOKEN)
  assert.ok(captured.filter((c) => c.url !== CONTROLLER_CONSISTENCY_URL).every((c) => !c.headers['x-monitoring-read-token']))
  assert.deepEqual(
    ['Cloud Run jobs（10）', 'Modal ML', 'Modal 策略挖掘'].map((n) => [byName(alignedBody, n).state, byName(alignedBody, n).live_sha]),
    [['current', 'aaaaaaa'], ['current', 'aaaaaaa'], ['current', 'aaaaaaa']],
  )
  assert.equal(byName(alignedBody, 'Cloud Run jobs（10）').deployed_at, '2026-12-04T09:16:00Z')
  assert.equal(alignedBody.summary.units_split, 0)
  assert.equal(alignedBody.summary.units_behind, 0)
  const serialized = JSON.stringify(alignedBody)
  assert.ok(!serialized.includes(GH_TOKEN))
  assert.ok(!serialized.includes(CONSISTENCY_TOKEN))
  assert.ok(!serialized.includes('X-Monitoring-Read-Token'))

  // 2. no_change when controller + jobs + Modal are all on sha('8') and deploy-controller.yml skipped rollout
  const ghNoChange = github()
  ghNoChange[RUNS('deploy-controller.yml')] = { workflow_runs: [run(26, MAIN, 'completed', 'success', '2026-12-04T09:00:00Z')] }
  ghNoChange[JOBS(26)] = { jobs: [plan, job('controller', 'completed', 'skipped', [], null, null)] }
  const noChangeBody = await cicdReport(withCtrlToken, NOW, {
    fetch: stubFetch({
      ...lives,
      ...ghNoChange,
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(sha('8')),
    }),
  }) as any
  assert.deepEqual(
    ['Controller', 'Cloud Run jobs（10）', 'Modal ML', 'Modal 策略挖掘'].map((n) => byName(noChangeBody, n).state),
    ['no_change', 'no_change', 'no_change', 'no_change'],
  )
  assert.equal(noChangeBody.summary.units_split, 0)
  assert.equal(noChangeBody.summary.units_behind, 0)

  // 3. behind when Rollout step failed and all 4 stay on sha('8')
  const ghBehind = github()
  ghBehind[RUNS('deploy-controller.yml')] = { workflow_runs: [run(27, MAIN, 'completed', 'failure', '2026-12-04T09:00:00Z')] }
  ghBehind[JOBS(27)] = { jobs: [plan, controllerJob('failure')] }
  const behindBody = await cicdReport(withCtrlToken, NOW, {
    fetch: stubFetch({
      ...lives,
      ...ghBehind,
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(sha('8')),
    }),
  }) as any
  assert.deepEqual(
    ['Controller', 'Cloud Run jobs（10）', 'Modal ML', 'Modal 策略挖掘'].map((n) => byName(behindBody, n).state),
    ['behind', 'behind', 'behind', 'behind'],
  )
  assert.equal(behindBody.summary.units_behind, 4)
  assert.equal(behindBody.summary.units_split, 0)

  // 4. split: job SHA mismatch + modal mismatch -> both split with exact notes and units_split=2
  const splitBody = await cicdReport(withCtrlToken, NOW, {
    fetch: stubFetch({
      ...lives,
      ...github(),
      [CONTROLLER_HEALTH]: { provenance: { sourceSha: MAIN } },
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(MAIN, {
        jobs: [
          { name: 'stockvision-evening-chain', source_sha_env: MAIN, source_sha_label: MAIN, image_digest: digest('1'), read: 'ok', error: null },
          { name: 'l4-distribution-refresh', source_sha_env: sha('8'), source_sha_label: MAIN, image_digest: digest('1'), read: 'ok', error: null },
        ],
        modal: [
          { app: 'stockvision-ml', source_sha: sha('8'), tree_sha: sha('e'), read: 'ok', error: null },
          { app: 'stockvision-strategy-mining', source_sha: MAIN, tree_sha: sha('f'), read: 'ok', error: null },
        ],
        aligned: false,
      }),
    }),
  }) as any
  assert.deepEqual([byName(splitBody, 'Cloud Run jobs（10）').state, byName(splitBody, 'Cloud Run jobs（10）').note], ['split', 'l4-distribution-refresh'])
  assert.deepEqual([byName(splitBody, 'Modal ML').state, byName(splitBody, 'Modal ML').note, byName(splitBody, 'Modal ML').live_sha], ['split', MODAL_SPLIT_NOTE, '8888888'])
  assert.equal(byName(splitBody, 'Modal 策略挖掘').state, 'current')
  assert.equal(splitBody.summary.units_split, 2)

  // 5. split: job image_digest mismatch even when env & label SHAs match controller
  const digestSplitBody = await cicdReport(withCtrlToken, NOW, {
    fetch: stubFetch({
      ...lives,
      ...github(),
      [CONTROLLER_HEALTH]: { provenance: { sourceSha: MAIN } },
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(MAIN, {
        jobs: [
          { name: 'job-a', source_sha_env: MAIN, source_sha_label: MAIN, image_digest: digest('1'), read: 'ok', error: null },
          { name: 'job-b', source_sha_env: MAIN, source_sha_label: MAIN, image_digest: digest('1'), read: 'ok', error: null },
          { name: 'job-c', source_sha_env: MAIN, source_sha_label: MAIN, image_digest: digest('2'), read: 'ok', error: null },
        ],
        aligned: false,
      }),
    }),
  }) as any
  assert.deepEqual([byName(digestSplitBody, 'Cloud Run jobs（10）').state, byName(digestSplitBody, 'Cloud Run jobs（10）').note], ['split', 'job-c'])
  assert.equal(digestSplitBody.summary.units_split, 1)

  // 6. unreadable single job (e.g. PermissionDenied on l4-distribution-refresh) -> jobs unreadable with job name, not split
  const permDeniedBody = await cicdReport(withCtrlToken, NOW, {
    fetch: stubFetch({
      ...lives,
      ...github(),
      [CONTROLLER_HEALTH]: { provenance: { sourceSha: MAIN } },
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(MAIN, {
        jobs: [
          { name: 'stockvision-evening-chain', source_sha_env: MAIN, source_sha_label: MAIN, image_digest: digest('1'), read: 'ok', error: null },
          { name: 'l4-distribution-refresh', source_sha_env: null, source_sha_label: null, image_digest: null, read: 'unreadable', error: 'PermissionDenied' },
        ],
        aligned: null,
      }),
    }),
  }) as any
  assert.deepEqual([byName(permDeniedBody, 'Cloud Run jobs（10）').state, byName(permDeniedBody, 'Cloud Run jobs（10）').note], ['unreadable', 'l4-distribution-refresh'])
  assert.equal(permDeniedBody.summary.units_split, 0)

  // 7. HTTP 503 -> unreported; HTTP 401 -> unreadable (never masked by stale memo!)
  const store = new Map<string, unknown>()
  const memo: Memo = { get: async <T>(key: string) => (store.get(key) as T) ?? null, put: async (key, value) => { store.set(key, value) } }
  await cicdReport({ ...withCtrlToken, MEMO: memo }, NOW, {
    fetch: stubFetch({
      ...lives,
      ...github(),
      [CONTROLLER_HEALTH]: { provenance: { sourceSha: MAIN } },
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(MAIN),
    }),
  })
  const unconfigured503 = await cicdReport({ ...withCtrlToken, MEMO: memo }, NOW, {
    fetch: stubFetch({ ...lives, ...github() }, [], { [CONTROLLER_CONSISTENCY_URL]: 503 }),
  }) as any
  assert.deepEqual(
    ['Cloud Run jobs（10）', 'Modal ML', 'Modal 策略挖掘'].map((n) => byName(unconfigured503, n).state),
    ['unreported', 'unreported', 'unreported'],
  )
  const unauth401 = await cicdReport({ ...withCtrlToken, MEMO: memo }, NOW, {
    fetch: stubFetch({ ...lives, ...github() }, [], { [CONTROLLER_CONSISTENCY_URL]: 401 }),
  }) as any
  assert.deepEqual(
    ['Cloud Run jobs（10）', 'Modal ML', 'Modal 策略挖掘'].map((n) => byName(unauth401, n).state),
    ['unreadable', 'unreadable', 'unreadable'],
  )

  // 8. Timeout on /deploy/consistency reuses 6h memo as stale (not behind/split)
  const timedOut = await cicdReport({ ...withCtrlToken, MEMO: memo }, NOW, {
    fetch: stubFetch({
      ...lives,
      ...github(),
      [CONTROLLER_HEALTH]: { provenance: { sourceSha: MAIN } },
      [CONTROLLER_CONSISTENCY_URL]: new Error('timeout'),
    }),
  }) as any
  assert.deepEqual(
    ['Cloud Run jobs（10）', 'Modal ML', 'Modal 策略挖掘'].map((n) => [byName(timedOut, n).state, byName(timedOut, n).note]),
    [['stale', STALE_LIVE_NOTE], ['stale', STALE_LIVE_NOTE], ['stale', STALE_LIVE_NOTE]],
  )
  assert.equal(timedOut.summary.units_split, 0)

  // 9. Controller /health unreadable -> 3 units MUST NOT be split or current even if consistency returned 200!
  const ctrlDown = await cicdReport(withCtrlToken, NOW, {
    fetch: stubFetch({
      ...lives,
      ...github(),
      [CONTROLLER_HEALTH]: new Error('timeout'),
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(MAIN, {
        modal: [
          { app: 'stockvision-ml', source_sha: sha('8'), tree_sha: sha('e'), read: 'ok', error: null },
          { app: 'stockvision-strategy-mining', source_sha: MAIN, tree_sha: sha('f'), read: 'ok', error: null },
        ],
      }),
    }),
  }) as any
  assert.equal(byName(ctrlDown, 'Controller').state, 'unreadable')
  assert.deepEqual(
    ['Cloud Run jobs（10）', 'Modal ML', 'Modal 策略挖掘'].map((n) => byName(ctrlDown, n).state),
    ['unreadable', 'unreadable', 'unreadable'],
  )
  assert.equal(ctrlDown.summary.units_split, 0)

  // 10. Modal provenance TimeoutError -> Modal units report unreadable (amber), NEVER current or split, while jobs stay current (board#706)
  const modalTimeout = await cicdReport(withCtrlToken, NOW, {
    fetch: stubFetch({
      ...lives,
      ...github(),
      [CONTROLLER_HEALTH]: { provenance: { sourceSha: MAIN } },
      [CONTROLLER_CONSISTENCY_URL]: consistencyBody(MAIN, {
        aligned: null,
        modal: [
          { app: 'stockvision-ml', source_sha: null, tree_sha: null, read: 'unreadable', error: 'TimeoutError' },
          { app: 'stockvision-strategy-mining', source_sha: null, tree_sha: null, read: 'unreadable', error: 'TimeoutError' },
        ],
      }),
    }),
  }) as any
  assert.equal(byName(modalTimeout, 'Cloud Run jobs（10）').state, 'current')
  assert.equal(byName(modalTimeout, 'Modal ML').state, 'unreadable')
  assert.equal(byName(modalTimeout, 'Modal 策略挖掘').state, 'unreadable')
  assert.equal(modalTimeout.summary.units_split, 0)
})

test('/v1/cicd/status: behind Access and the Bearer, 300 s cache, token not in the response', async () => {
  const keys = await accessKeys()
  const routes = { ...lives, ...github(), [CONTROLLER_CONSISTENCY_URL]: consistencyBody(sha('8')) }
  const fetcher = (async (input: RequestInfo | URL, init?: RequestInit) => new URL(String(input)).host === TEST_TEAM
    ? keys.fetcher(input, init) : stubFetch(routes)(input, init)) as typeof fetch
  const env = { ...token, MONITORING_CONTROLLER_READ_TOKEN: CONSISTENCY_TOKEN, ACCESS_TEAM_DOMAIN: TEST_TEAM, ACCESS_AUD: TEST_AUD, MONITORING_READ_TOKEN: TEST_TOKEN } as unknown as MonitoringEnv
  const handler = createMonitoringHandler({ now: () => NOW, fetch: fetcher, cache: null })
  const denied = await handler(new Request('https://monitoring.test/v1/cicd/status'), env)
  assert.equal(denied.status, 403)
  const response = await handler(new Request('https://monitoring.test/v1/cicd/status', { headers: await accessHeaders(keys, NOW) }), env)
  assert.equal(response.status, 200)
  const text = await response.text()
  assert.ok(!text.includes(GH_TOKEN))
  assert.ok(!text.includes(CONSISTENCY_TOKEN))
  assert.ok(!text.includes('X-Monitoring-Read-Token'))
  const body = JSON.parse(text)
  assert.equal(body.cache_ttl_s, TIMELINE_TTL_S)
  assert.equal(body.status, 'ok')
  assert.equal(body.units.length, 8)
  assert.deepEqual(body.pg_routing, { strict: false, hyperdrive_bound: false, kv_fallback: false })
  assert.deepEqual(Object.keys(CICD_ROUTES), ['/v1/cicd/status'])
})

test('Card #988 SA #2 / SPEC §8.3 #5: monitoring /v1/cicd/status reports live pg_routing { strict, hyperdrive_bound } (including on cache HIT) and never leaks DSN', async () => {
  const keys = await accessKeys()
  const routes = { ...lives, ...github(), [CONTROLLER_CONSISTENCY_URL]: consistencyBody(sha('8')) }
  const fetcher = (async (input: RequestInfo | URL, init?: RequestInit) => new URL(String(input)).host === TEST_TEAM
    ? keys.fetcher(input, init) : stubFetch(routes)(input, init)) as typeof fetch
  const cache = fakeCache(() => NOW)
  const handler = createMonitoringHandler({ now: () => NOW, fetch: fetcher, cache: cache as never })
  const secretToken = 'synthetic_mon_pw_never_leaked'
  const secretDsn = ['postgres://sv_ro', `${secretToken}@127.0.0.1:5432/sv_test`].join(':')

  const baseEnv = {
    ...token,
    MONITORING_CONTROLLER_READ_TOKEN: CONSISTENCY_TOKEN,
    ACCESS_TEAM_DOMAIN: TEST_TEAM,
    ACCESS_AUD: TEST_AUD,
    MONITORING_READ_TOKEN: TEST_TOKEN,
  } as unknown as MonitoringEnv

  // Cold MISS before strict/Hyperdrive deploy -> { strict: false, hyperdrive_bound: false, kv_fallback: false }
  const beforeDeploy = await handler(
    new Request('https://monitoring.test/v1/cicd/status', { headers: await accessHeaders(keys, NOW) }),
    baseEnv,
  )
  assert.equal(beforeDeploy.status, 200)
  assert.equal(beforeDeploy.headers.get('x-monitoring-cache'), 'MISS')
  assert.deepEqual((await beforeDeploy.json() as any).pg_routing, { strict: false, hyperdrive_bound: false, kv_fallback: false })

  // Warm cache HIT after deploy enables DB_ROUTING_STRICT + HYPERDRIVE_MONITORING + DB_ROUTING_KV_FALLBACK -> live booleans only
  const fallbackJson = JSON.stringify({
    core: 'pg_only', market: 'pg_only', learning: 'd1_only',
    ops: 'pg_only', execution: 'pg_only', paper: 'pg_only', research: 'pg_only',
  })
  const afterDeployEnv = {
    ...baseEnv,
    DB_ROUTING_STRICT: 'true',
    DB_ROUTING_KV_FALLBACK: fallbackJson,
    HYPERDRIVE_MONITORING: { connectionString: secretDsn },
  } as unknown as MonitoringEnv
  const afterDeploy = await handler(
    new Request('https://monitoring.test/v1/cicd/status', { headers: await accessHeaders(keys, NOW) }),
    afterDeployEnv,
  )
  assert.equal(afterDeploy.status, 200)
  assert.equal(afterDeploy.headers.get('x-monitoring-cache'), 'HIT')
  const afterText = await afterDeploy.text()
  assert.ok(!afterText.includes(secretToken))
  assert.ok(!afterText.includes('postgres://'))
  assert.ok(!afterText.includes('pg_only'), 'monitoring pg_routing.kv_fallback must be boolean only, never leak JSON contents')
  assert.deepEqual(JSON.parse(afterText).pg_routing, { strict: true, hyperdrive_bound: true, kv_fallback: true })

  // Direct cicdReport with strict only (no Hyperdrive, no fallback) -> { strict: true, hyperdrive_bound: false, kv_fallback: false }
  const direct = await cicdReport({ ...baseEnv, DB_ROUTING_STRICT: 'true' }, NOW, { fetch: stubFetch(routes) }) as any
  assert.deepEqual(direct.pg_routing, { strict: true, hyperdrive_bound: false, kv_fallback: false })
})
