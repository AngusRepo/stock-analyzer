import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { CI_GATE_STEP, CICD_REPO, cicdReport, classifyRun, DEPLOY_WORKFLOWS, isMainMovedNoop, limiter, MANUAL_RELEASE_STEP, STALE_LIVE_NOTE, TIP_STEP } from './cicd'
import type { Memo, MonitoringEnv } from './env'
import { CICD_ROUTES, createMonitoringHandler, TIMELINE_TTL_S } from './index'
import { accessHeaders, accessKeys, TEST_AUD, TEST_TEAM, TEST_TOKEN } from './monitoringAuth.testSupport'

// 2026-12-04 (Fri) 19:00 TW.
const NOW = Date.parse('2026-12-04T11:00:00Z')
const GH_TOKEN = 'ghp-test-token-never-in-output'
const sha = (c: string) => c.repeat(40)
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
function stubFetch(routes: Stub, calls: string[] = [], status: Record<string, number> = {}): typeof fetch {
  return (async (input: RequestInfo | URL) => {
    const url = String(input)
    calls.push(url)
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
  assert.deepEqual(body.summary, { units_behind: 0, waiting: 1, max_wait_min: 60, gate_latest: 'failure', gate_red: 1, failures: 1, gate_blocked: 0, noop: 0, manual: 0 })
  assert.equal(body.runs_complete, true)
  assert.ok(!JSON.stringify(body).includes(GH_TOKEN))
  assert.ok(calls.every((url) => !url.includes(GH_TOKEN)))
})

test('cicdReport: an expired token reads 讀不到 GitHub for every unit, never 一致 or 落後', async () => {
  const gh = github()
  const status = Object.fromEntries(Object.keys(gh).map((url) => [url, 401]))
  const body = await cicdReport(token, NOW, { fetch: stubFetch({ ...lives, ...gh }, [], status) }) as any
  assert.equal(body.status, 'partial')
  assert.ok(body.errors.includes('GitHub 401（/branches/main）'))
  assert.deepEqual(unitStates(body), [['Worker', 'github_error'], ['監控 Worker', 'github_error'], ['Pages', 'github_error'], ['Controller', 'github_error'], ['Gateway', 'unreported']])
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
  assert.ok(calls.every((url) => !url.startsWith('https://api.github.com')))
  assert.deepEqual(body.units.map((u: any) => [u.unit, u.state, u.live_sha]), [
    ['Worker', 'unknown', 'aaaaaaa'], ['監控 Worker', 'unreadable', null], ['Pages', 'unknown', '9999999'], ['Controller', 'unknown', '8888888'], ['Gateway', 'unreported', null],
  ])
})

test('/v1/cicd/status: behind Access and the Bearer, 300 s cache, token not in the response', async () => {
  const keys = await accessKeys()
  const routes = { ...lives, ...github() }
  const fetcher = (async (input: RequestInfo | URL, init?: RequestInit) => String(input).includes('cloudflareaccess.com')
    ? keys.fetcher(input, init) : stubFetch(routes)(input, init)) as typeof fetch
  const env = { ...token, ACCESS_TEAM_DOMAIN: TEST_TEAM, ACCESS_AUD: TEST_AUD, MONITORING_READ_TOKEN: TEST_TOKEN } as unknown as MonitoringEnv
  const handler = createMonitoringHandler({ now: () => NOW, fetch: fetcher, cache: null })
  const denied = await handler(new Request('https://monitoring.test/v1/cicd/status'), env)
  assert.equal(denied.status, 403)
  const response = await handler(new Request('https://monitoring.test/v1/cicd/status', { headers: await accessHeaders(keys, NOW) }), env)
  assert.equal(response.status, 200)
  const text = await response.text()
  assert.ok(!text.includes(GH_TOKEN))
  const body = JSON.parse(text)
  assert.equal(body.cache_ttl_s, TIMELINE_TTL_S)
  assert.equal(body.status, 'ok')
  assert.deepEqual(Object.keys(CICD_ROUTES), ['/v1/cicd/status'])
})
