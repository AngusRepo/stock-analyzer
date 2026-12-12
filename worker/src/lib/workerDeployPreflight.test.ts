import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import {
  captureWorkerDeployGuard, assertWorkerDeployGuardUnchanged, capturePagesDeployGuard, assertPagesDeployGuardUnchanged,
  PRODUCTION_WORKER_HEALTH_URL, PRODUCTION_PAGES_PROVENANCE_URL,
  D1_PREFLIGHT_RETRY, d1ErrorCodes, isTransientD1Failure, createD1RetryBudget, runD1Read,
} from '../../../scripts/worker_deploy_preflight.mjs'

const candidate = 'a'.repeat(40)
const liveSource = 'b'.repeat(40)
const nextMain = 'c'.repeat(40)
const nextLive = 'd'.repeat(40)
const versionId = '11111111-2222-4333-8444-555555555555'

test('Worker deployment input gate includes the executable preflight helper', () => {
  const wrapper = readFileSync(new URL('../../../scripts/deploy_worker_with_provenance.mjs', import.meta.url), 'utf8')
  const statusCall = wrapper.match(/const dirty = run\('git', \[([^\]]+)\], \{ capture: true \}\)/)?.[1]
  assert.ok(statusCall, 'deployment input git status gate exists')
  assert.match(statusCall, /'scripts\/deploy_worker_with_provenance\.mjs'/)
  assert.match(statusCall, /'scripts\/worker_deploy_preflight\.mjs'/)
})

function fixture(productionBranch = 'main') {
  const state = {
    remoteSha: candidate,
    remoteOutput: null as string | null,
    missing: new Set<string>(),
    unrelated: new Set<string>(),
    gitCalls: [] as string[][],
    healthCalls: [] as { url: string, options: RequestInit }[],
    status: 200,
    health: { status: 'ok', provenance: { schema: 'v1', provider: 'cloudflare-workers', attested: true, sourceSha: liveSource, versionId } } as any,
  }
  const options = {
    sourceSha: candidate, canonicalProductionBranch: 'main', productionBranch,
    run(command: string, args: string[], runOptions: { capture: boolean }) {
      assert.equal(command, 'git')
      assert.equal(runOptions.capture, true)
      state.gitCalls.push(args)
      if (args[0] === 'ls-remote') {
        assert.deepEqual(args, ['ls-remote', 'origin', 'refs/heads/main'])
        return state.remoteOutput ?? `${state.remoteSha}\trefs/heads/main\n`
      }
      if (args[0] === 'cat-file') {
        assert.equal(args[1], '-e')
        const sha = args[2].replace(/\^\{commit\}$/, '')
        assert.equal(args[2], `${sha}^{commit}`)
        if (state.missing.has(sha)) throw new Error('missing commit')
        return ''
      }
      if (args[0] === 'merge-base') {
        assert.equal(args[1], '--is-ancestor')
        assert.equal(args[3], candidate)
        if (state.unrelated.has(args[2])) throw new Error('not ancestor')
        return ''
      }
      throw new Error(`unexpected git operation: ${args[0]}`)
    },
    async fetchImpl(url: string, fetchOptions: RequestInit) {
      state.healthCalls.push({ url, options: fetchOptions })
      return new Response(JSON.stringify(state.health), { status: state.status })
    },
  }
  return { state, options }
}

test('Worker deploy guard reads fresh main and attested live ancestry twice without mutating Git', async () => {
  const { state, options } = fixture()
  const first = await captureWorkerDeployGuard(options)
  assert.deepEqual(first, { mainSha: candidate, workerSourceSha: liveSource, workerVersionId: versionId })
  assert.deepEqual(await assertWorkerDeployGuardUnchanged(first, options), first)
  assert.equal(state.gitCalls.filter(args => args[0] === 'ls-remote').length, 2)
  assert.deepEqual(state.gitCalls.filter(args => args[0] === 'merge-base'), [
    ['merge-base', '--is-ancestor', candidate, candidate], ['merge-base', '--is-ancestor', liveSource, candidate],
    ['merge-base', '--is-ancestor', candidate, candidate], ['merge-base', '--is-ancestor', liveSource, candidate],
  ])
  assert.equal(state.gitCalls.some(args => ['fetch', 'merge', 'push'].includes(args[0])), false)
  for (const call of state.healthCalls) {
    assert.equal(call.url, PRODUCTION_WORKER_HEALTH_URL)
    assert.equal(call.options.redirect, 'error')
    assert.equal(call.options.cache, 'no-store')
    assert.deepEqual(call.options.headers, { 'Cache-Control': 'no-cache', Pragma: 'no-cache' })
    assert.ok(call.options.signal instanceof AbortSignal)
  }
})

test('Worker deploy guard rejects stale local origin/main when fresh remote main differs from canonical HEAD', async () => {
  const { state, options } = fixture()
  state.remoteSha = nextMain
  await assert.rejects(captureWorkerDeployGuard(options), /HEAD=fresh origin\/main/)
  assert.equal(state.healthCalls.length, 0)
})

test('Worker deploy guard requires review and local availability of fresh main, without auto fetch', async () => {
  const { state, options } = fixture('codex/reviewed-release')
  state.remoteSha = nextMain
  state.missing.add(nextMain)
  await assert.rejects(captureWorkerDeployGuard(options), /remote production branch commit .* is missing locally; fetch and review/)
  assert.deepEqual(state.gitCalls.map(args => args[0]), ['ls-remote', 'cat-file'])
})

test('Worker deploy guard requires fresh main ancestry even for the existing non-main release path', async () => {
  const { state, options } = fixture('codex/reviewed-release')
  state.remoteSha = nextMain
  state.unrelated.add(nextMain)
  await assert.rejects(captureWorkerDeployGuard(options), /fresh remote production branch source .* is not an ancestor/)
  assert.equal(state.healthCalls.length, 0)
})

for (const raw of ['', `${candidate}\trefs/heads/other`, `${candidate}\trefs/heads/main\n${nextMain}\trefs/heads/main`, 'invalid\trefs/heads/main']) {
  test(`Worker deploy guard rejects an ambiguous or malformed remote ref: ${JSON.stringify(raw)}`, async () => {
    const { state, options } = fixture()
    state.remoteOutput = raw
    await assert.rejects(captureWorkerDeployGuard(options), /fresh remote refs\/heads\/main could not be verified/)
    assert.equal(state.healthCalls.length, 0)
  })
}

test('Worker deploy guard refuses to overwrite a live source outside candidate ancestry', async () => {
  const { state, options } = fixture()
  state.unrelated.add(liveSource)
  await assert.rejects(captureWorkerDeployGuard(options), /live Worker source .* is not an ancestor/)
})

test('Worker deploy guard requires live source to be locally inspectable', async () => {
  const { state, options } = fixture()
  state.missing.add(liveSource)
  await assert.rejects(captureWorkerDeployGuard(options), /live Worker commit .* is missing locally; fetch and review/)
})

for (const [name, mutate] of [
  ['unattested', (h: any) => { h.provenance.attested = false }],
  ['invalid source', (h: any) => { h.provenance.sourceSha = 'main' }],
  ['missing version', (h: any) => { delete h.provenance.versionId }],
  ['wrong provider', (h: any) => { h.provenance.provider = 'other' }],
  ['unhealthy', (h: any) => { h.status = 'error' }],
] as const) {
  test(`Worker deploy guard fails closed for ${name} production health`, async () => {
    const { state, options } = fixture()
    mutate(state.health)
    await assert.rejects(captureWorkerDeployGuard(options), /source\/version is not attested/)
    assert.equal(state.gitCalls.some(args => args[0] === 'cat-file' && args[2].startsWith(liveSource)), false)
  })
}

test('Worker deploy guard fails closed for unavailable production health', async () => {
  const { state, options } = fixture()
  state.status = 502
  await assert.rejects(captureWorkerDeployGuard(options), /health attestation unavailable/)
})

for (const [key, mutate] of [
  ['mainSha', (s: ReturnType<typeof fixture>['state']) => { s.remoteSha = nextMain }],
  ['workerSourceSha', (s: ReturnType<typeof fixture>['state']) => { s.health.provenance.sourceSha = nextLive }],
  ['workerVersionId', (s: ReturnType<typeof fixture>['state']) => { s.health.provenance.versionId = '99999999-2222-4333-8444-555555555555' }],
] as const) {
  test(`Worker deploy guard catches ${key} drift after schema gates even when ancestry remains valid`, async () => {
    const { state, options } = fixture('codex/reviewed-release')
    const baseline = await captureWorkerDeployGuard(options)
    mutate(state)
    await assert.rejects(assertWorkerDeployGuardUnchanged(baseline, options), new RegExp(`production changed during deployment gates: ${key}`))
    assert.equal(state.gitCalls.filter(args => args[0] === 'ls-remote').length, 2)
  })
}

function pagesFixture() {
  const { state, options } = fixture()
  const pages = { status: 200, body: { schema: 'v1', provider: 'cloudflare-pages', project: 'stockvision-frontend', sourceSha: liveSource } as any }
  const fetchImpl = async (url: string, fetchOptions: RequestInit) => {
    state.healthCalls.push({ url, options: fetchOptions })
    return new Response(JSON.stringify(pages.body), { status: pages.status })
  }
  return { state, pages, options: { ...options, fetchImpl } }
}

test('Pages deployment reads the guard before the build and re-checks it right before wrangler pages deploy', () => {
  const wrapper = readFileSync(new URL('../../../scripts/deploy_pages_with_provenance.mjs', import.meta.url), 'utf8')
  const statusCall = wrapper.match(/const dirty = run\('git', \[([^\]]+)\], \{ capture: true \}\)/)?.[1]
  assert.match(statusCall ?? '', /'scripts\/deploy_pages_with_provenance\.mjs'/)
  assert.match(statusCall ?? '', /'scripts\/worker_deploy_preflight\.mjs'/)
  const capture = wrapper.indexOf('await capturePagesDeployGuard(guardOptions)')
  const build = wrapper.indexOf("run(npm, ['run', 'build']")
  const recheck = wrapper.indexOf('await assertPagesDeployGuardUnchanged(productionGuard, guardOptions)')
  const deploy = wrapper.indexOf("wranglerCli, 'pages', 'deploy'")
  assert.ok(capture > 0 && capture < build && build < recheck && recheck < deploy)
})

test('Pages deploy guard reads fresh main and live Pages ancestry', async () => {
  const { state, options } = pagesFixture()
  const first = await capturePagesDeployGuard(options)
  assert.deepEqual(first, { mainSha: candidate, pagesSourceSha: liveSource })
  assert.deepEqual(await assertPagesDeployGuardUnchanged(first, options), first)
  assert.deepEqual(state.healthCalls.map(call => call.url), [PRODUCTION_PAGES_PROVENANCE_URL, PRODUCTION_PAGES_PROVENANCE_URL])
  assert.equal(state.healthCalls[0].options.cache, 'no-store')
})

test('Pages deploy guard refuses to overwrite a live Pages build outside candidate ancestry', async () => {
  const { state, options } = pagesFixture()
  state.unrelated.add(liveSource)
  await assert.rejects(capturePagesDeployGuard(options), /live Pages source .* is not an ancestor/)
  state.unrelated.clear()
  state.missing.add(liveSource)
  await assert.rejects(capturePagesDeployGuard(options), /live Pages commit .* is missing locally/)
})

test('Pages deploy guard rejects stale main before reading live Pages', async () => {
  const { state, options } = pagesFixture()
  state.remoteSha = nextMain
  await assert.rejects(capturePagesDeployGuard(options), /HEAD=fresh origin\/main/)
  assert.equal(state.healthCalls.length, 0)
})

for (const [name, mutate] of [
  ['unavailable', (p: any) => { p.status = 503 }],
  ['wrong provider', (p: any) => { p.body.provider = 'cloudflare-workers' }],
  ['invalid source', (p: any) => { p.body.sourceSha = 'main' }],
  ['old schema', (p: any) => { delete p.body.schema }],
] as const) {
  test(`Pages deploy guard fails closed for ${name} live provenance`, async () => {
    const { pages, options } = pagesFixture()
    mutate(pages)
    await assert.rejects(capturePagesDeployGuard(options), /production Pages (provenance unavailable|source is not attested); deployment blocked/)
  })
}

test('Pages deploy guard stops when live Pages changes during the build', async () => {
  const { pages, options } = pagesFixture()
  const first = await capturePagesDeployGuard(options)
  pages.body.sourceSha = nextLive
  await assert.rejects(assertPagesDeployGuardUnchanged(first, options), /production changed during deployment gates: pagesSourceSha/)
})

test('D1 preflight retry helper classifies Cloudflare error codes strictly and enforces backoff, budget, and read-only args', () => {
  assert.equal(Object.isFrozen(D1_PREFLIGHT_RETRY), true)
  assert.deepEqual(D1_PREFLIGHT_RETRY, {
    attempts: 4,
    delaysMs: [5_000, 10_000, 20_000],
    budgetMs: 60_000,
    attemptTimeoutMs: 60_000,
  })
  assert.deepEqual(d1ErrorCodes('A request to the Cloudflare API failed. [code: 7403]'), [7403])
  assert.equal(isTransientD1Failure('A request to the Cloudflare API failed. [code: 7403]'), true)
  assert.equal(isTransientD1Failure('{"error":{"text":"failed","notes":[{"text":"err [code: 7403]"}],"code":7403}}'), true)
  assert.equal(isTransientD1Failure('no such table: scheduler_execution_tickets_v1 [code: 7500]'), false)
  assert.equal(isTransientD1Failure('Authentication error [code: 10000]'), false)
  assert.equal(isTransientD1Failure('node exited 1 without code'), false)
  assert.equal(isTransientD1Failure('err [code: 7403]\n- auth [code: 10000]'), false)
  assert.equal(
    isTransientD1Failure('A request to the Cloudflare API (/accounts/abc/d1/database/aaaaaaaa-7403-4bbb-8ccc-dddddddddddd/query) failed. no such table [code: 7500]'),
    false,
  )

  const readArgs = ['wrangler.js', 'd1', 'execute', 'stockvision-ops-db', '--remote', '--command', 'SELECT 1;']

  // 1. Transient 7403 twice then success
  let calls = 0
  const sleeps: number[] = []
  const logs: string[] = []
  const flaky = (_cmd: string, _args: string[], opts: { capture?: boolean; timeoutMs?: number }) => {
    assert.equal(opts.capture, true)
    assert.equal(opts.timeoutMs, 60_000)
    calls += 1
    if (calls < 3) {
      throw new Error('node exited 1: ✘ [ERROR] A request to the Cloudflare API failed. RAW_DETAIL_SECRET_CHECK [code: 7403]')
    }
    return '[{"results":[],"success":true}]'
  }
  const res = runD1Read(flaky, 'node', readArgs, { capture: true }, {
    sleep: (ms: number) => { sleeps.push(ms) },
    log: (line: string) => { logs.push(line) },
  })
  assert.equal(res, '[{"results":[],"success":true}]')
  assert.equal(calls, 3)
  assert.deepEqual(sleeps, [5_000, 10_000])
  assert.equal(logs.length, 2)
  assert.ok(logs.every(line => line.includes('stockvision-ops-db') && !line.includes('RAW_DETAIL_SECRET_CHECK')))

  // 2. --json 7403 once then success
  calls = 0
  const jsonSleeps: number[] = []
  const jsonFlaky = () => {
    calls += 1
    if (calls === 1) {
      throw new Error(JSON.stringify({
        error: { text: 'A request to the Cloudflare API failed.', notes: [{ text: 'transient [code: 7403]' }], code: 7403 },
      }))
    }
    return '[{"results":[],"success":true}]'
  }
  assert.equal(
    runD1Read(jsonFlaky, 'node', [...readArgs, '--json'], { capture: true }, { sleep: (ms: number) => jsonSleeps.push(ms), log: () => {} }),
    '[{"results":[],"success":true}]',
  )
  assert.equal(calls, 2)
  assert.deepEqual(jsonSleeps, [5_000])

  // 3. Persistent 7403 -> exactly 4 attempts + actionable token-scope message + cause
  calls = 0
  const persistSleeps: number[] = []
  const always7403 = () => {
    calls += 1
    throw new Error('✘ [ERROR] A request to the Cloudflare API failed. [code: 7403]')
  }
  assert.throws(
    () => runD1Read(always7403, 'node', readArgs, {}, { sleep: (ms: number) => persistSleeps.push(ms), log: () => {} }),
    (err: any) => {
      assert.match(err.message, /still failed with 7403 after 4 attempts/)
      assert.match(err.message, /token without D1 access/)
      assert.match(err.message, /\[code: 7403\]/)
      assert.ok(err.cause instanceof Error)
      return true
    },
  )
  assert.equal(calls, 4)
  assert.deepEqual(persistSleeps, [5_000, 10_000, 20_000])

  // 4. Non-7403, mixed codes, UUID-7403+7500, and codeless failures -> 1 attempt, 0 sleeps
  for (const msg of [
    'no such table: scheduler_execution_tickets_v1 [code: 7500]',
    'Authentication error [code: 10000]',
    'node exited 1 without code',
    'err [code: 7403]\n- auth [code: 10000]',
    'A request to the Cloudflare API (/accounts/id/d1/database/aaaaaaaa-7403-4bbb-8ccc-dddddddddddd/query) failed. [code: 7500]',
  ]) {
    let n = 0
    const s: number[] = []
    assert.throws(
      () => runD1Read(() => { n += 1; throw new Error(msg) }, 'node', readArgs, {}, { sleep: (ms: number) => s.push(ms), log: () => {} }),
      (err: any) => err.message === msg,
    )
    assert.equal(n, 1)
    assert.deepEqual(s, [])
  }

  // 5. Shared retry budget across multiple calls caps total sleep <= 60_000 ms
  const sharedBudget = createD1RetryBudget()
  const budgetSleeps: number[] = []
  // Call 1 consumes 5+10+20 = 35_000 ms (remaining 25_000 ms)
  assert.throws(
    () => runD1Read(always7403, 'node', readArgs, {}, { budget: sharedBudget, sleep: (ms: number) => budgetSleeps.push(ms), log: () => {} }),
    /still failed with 7403 after 4 attempts/,
  )
  assert.equal(sharedBudget.remainingMs, 25_000)
  // Call 2 consumes 5+10 = 15_000 ms (remaining 10_000 ms), then 3rd retry needs 20_000 > 10_000 -> throws retry budget without sleeping
  assert.throws(
    () => runD1Read(always7403, 'node', readArgs, {}, { budget: sharedBudget, sleep: (ms: number) => budgetSleeps.push(ms), log: () => {} }),
    /retry budget \(60 s\) exhausted[\s\S]*\[code: 7403\]/,
  )
  const totalSlept = budgetSleeps.reduce((a, b) => a + b, 0)
  assert.ok(totalSlept <= 60_000, `expected total sleep <= 60000, got ${totalSlept}`)
  assert.deepEqual(budgetSleeps, [5_000, 10_000, 20_000, 5_000, 10_000])

  // 6. Rejects deploy, --file, non-SELECT SQL, and missing --remote BEFORE spawn (0 calls)
  let badCalls = 0
  const spyRun = () => { badCalls += 1; return '' }
  for (const badArgs of [
    ['wrangler.js', 'deploy'],
    ['wrangler.js', 'd1', 'execute', 'stockvision-ops-db', '--remote', '--file', 'x.sql'],
    ['wrangler.js', 'd1', 'execute', 'stockvision-ops-db', '--remote', '--command', 'SELECT 1; DELETE FROM t;'],
    ['wrangler.js', 'd1', 'execute', 'stockvision-ops-db', '--command', 'SELECT 1;'],
    ['wrangler.js', 'd1', 'execute', 'stockvision-ops-db', '--remote', '--command', 'UPDATE t SET a=1;'],
  ]) {
    assert.throws(() => runD1Read(spyRun, 'node', badArgs, {}, { sleep: () => {}, log: () => {} }))
  }
  assert.equal(badCalls, 0)
})

test('D1 preflight retry integrates with real child-process fake wrangler (7403 retry, persistent 7403, 7500 fail-fast, timeout)', () => {
  const dir = mkdtempSync(join(tmpdir(), 'fake-wrangler-'))
  try {
    const fakeWrangler = join(dir, 'fake-wrangler.mjs')
    const counterFile = join(dir, 'counter.txt')
    writeFileSync(fakeWrangler, [
      "import { existsSync, readFileSync, writeFileSync } from 'node:fs'",
      'const counterPath = process.env.FAKE_WRANGLER_COUNTER',
      'const count = existsSync(counterPath) ? Number(readFileSync(counterPath, "utf8")) + 1 : 1',
      'writeFileSync(counterPath, String(count))',
      'const plan = String(process.env.FAKE_WRANGLER_PLAN || "").split(",")',
      'const step = plan[Math.min(count - 1, plan.length - 1)]',
      'if (step === "ok") { process.stdout.write(\'[{"results":[],"success":true}]\\n\'); process.exit(0) }',
      'if (step === "7403" || step === "7403*") {',
      '  process.stderr.write("✘ [ERROR] A request to the Cloudflare API (/accounts/000/d1/database/db/query) failed.\\n\\n  transient error [code: 7403]\\n")',
      '  process.exit(1)',
      '}',
      'if (step === "7500") {',
      '  process.stderr.write("✘ [ERROR] A request to the Cloudflare API (/accounts/000/d1/database/db/query) failed.\\n\\n  no such table: scheduler_execution_tickets_v1 [code: 7500]\\n")',
      '  process.exit(1)',
      '}',
      'if (step === "sleep") { Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5000); process.exit(0) }',
      'process.exit(2)',
    ].join('\n'), 'utf8')

    function makeSpawnRun(plan: string) {
      rmSync(counterFile, { force: true })
      return (command: string, args: string[], options: { capture?: boolean; timeoutMs?: number } = {}) => {
        const result = spawnSync(command, args, {
          encoding: 'utf8',
          stdio: options.capture ? ['ignore', 'pipe', 'pipe'] : 'inherit',
          timeout: options.timeoutMs,
          env: { ...process.env, FAKE_WRANGLER_PLAN: plan, FAKE_WRANGLER_COUNTER: counterFile },
        })
        if (result.error) throw result.error
        if (result.status !== 0) {
          const detail = options.capture ? `${result.stdout ?? ''}${result.stderr ?? ''}`.trim() : ''
          throw new Error(`${command} exited ${result.status}${detail ? `: ${detail}` : ''}`)
        }
        return options.capture ? String(result.stdout).trim() : ''
      }
    }

    const args = [fakeWrangler, 'd1', 'execute', 'stockvision-ops-db', '--remote', '--command', 'SELECT 1;']

    // (a) 7403,7403,ok -> succeeds on attempt 3
    const sleepsA: number[] = []
    const outA = runD1Read(makeSpawnRun('7403,7403,ok'), process.execPath, args, { capture: true }, {
      sleep: (ms: number) => sleepsA.push(ms),
      log: () => {},
    })
    assert.equal(outA, '[{"results":[],"success":true}]')
    assert.equal(Number(readFileSync(counterFile, 'utf8')), 3)
    assert.deepEqual(sleepsA, [5_000, 10_000])

    // (b) 7403* -> throws after 4 attempts
    const sleepsB: number[] = []
    assert.throws(
      () => runD1Read(makeSpawnRun('7403*'), process.execPath, args, {}, { sleep: (ms: number) => sleepsB.push(ms), log: () => {} }),
      /still failed with 7403 after 4 attempts/,
    )
    assert.equal(Number(readFileSync(counterFile, 'utf8')), 4)
    assert.deepEqual(sleepsB, [5_000, 10_000, 20_000])

    // (c) 7500 -> throws on attempt 1 without retry
    const sleepsC: number[] = []
    assert.throws(
      () => runD1Read(makeSpawnRun('7500'), process.execPath, args, {}, { sleep: (ms: number) => sleepsC.push(ms), log: () => {} }),
      /no such table/,
    )
    assert.equal(Number(readFileSync(counterFile, 'utf8')), 1)
    assert.deepEqual(sleepsC, [])

    // (d) sleep with attemptTimeoutMs=500 -> throws timeout on attempt 1 without retry
    const sleepsD: number[] = []
    assert.throws(
      () => runD1Read(makeSpawnRun('sleep'), process.execPath, args, {}, {
        policy: { ...D1_PREFLIGHT_RETRY, attemptTimeoutMs: 500 },
        sleep: (ms: number) => sleepsD.push(ms),
        log: () => {},
      }),
      (err: any) => err?.code === 'ETIMEDOUT' || /ETIMEDOUT|timed out/i.test(String(err?.message ?? err)),
    )
    assert.equal(Number(readFileSync(counterFile, 'utf8')), 1)
    assert.deepEqual(sleepsD, [])
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('Worker deploy script routes all 4 D1 preflight probes through runD1Read with shared budget and leaves wrangler deploy unretried', () => {
  const wrapper = readFileSync(new URL('../../../scripts/deploy_worker_with_provenance.mjs', import.meta.url), 'utf8')
  assert.equal((wrapper.match(/runD1Read\(run, process\.execPath/g) ?? []).length, 4)
  assert.equal((wrapper.match(/\brun\(process\.execPath/g) ?? []).length, 1)
  assert.match(wrapper, /\brun\(process\.execPath, \[\s*wranglerCli, 'deploy', '--strict'/)
  assert.match(wrapper, /timeout:\s*options\.timeoutMs/)
  assert.equal((wrapper.match(/createD1RetryBudget\(\)/g) ?? []).length, 1)
  assert.equal((wrapper.match(/\{\s*budget:\s*d1RetryBudget\s*\}/g) ?? []).length, 4)
})

test('Monitoring Worker deploy script routes its D1 schema probe through runD1Read with shared budget and leaves wrangler deploy unretried', () => {
  const wrapper = readFileSync(new URL('../../../scripts/deploy_monitoring_worker_with_provenance.mjs', import.meta.url), 'utf8')
  const statusCall = wrapper.match(/const dirty = run\('git', \[([^\]]+)\], \{ capture: true \}\)/s)?.[1]
  assert.ok(statusCall, 'monitoring Worker input git status gate exists')
  assert.match(statusCall, /'scripts\/deploy_monitoring_worker_with_provenance\.mjs'/)
  assert.match(statusCall, /'scripts\/worker_deploy_preflight\.mjs'/)
  assert.equal((wrapper.match(/runD1Read\(run, process\.execPath/g) ?? []).length, 1)
  assert.equal((wrapper.match(/createD1RetryBudget\(\)/g) ?? []).length, 1)
  assert.equal((wrapper.match(/\{\s*budget:\s*d1RetryBudget\s*\}/g) ?? []).length, 1)
  assert.match(wrapper, /timeout:\s*options\.timeoutMs/)
  assert.match(wrapper, /wrangler\(\['deploy', '--config', config, '--strict'/)
  assert.doesNotMatch(wrapper, /wrangler\(\['d1', 'execute'/)

  // Verify the exact monitoring probe SQL is accepted by runD1Read and retries transient 7403.
  const monitoringProbeArgs = [
    'wrangler.js', 'd1', 'execute', 'stockvision-ops-db', '--remote', '--command',
    'SELECT business_date,chain_id,stage_id,status,expected_by,heartbeat_at FROM ops_chain_stage_state_v1 LIMIT 0; '
    + 'SELECT business_date,chain_id,stage_id,transition_at,to_status FROM ops_chain_stage_transitions_v1 LIMIT 0;',
  ]
  let calls = 0
  const sleeps: number[] = []
  const out = runD1Read(() => {
    calls += 1
    if (calls === 1) throw new Error('node exited 1: transient [code: 7403]')
    return '[{"results":[],"success":true}]'
  }, 'node', monitoringProbeArgs, { capture: true }, {
    budget: createD1RetryBudget(),
    sleep: (ms: number) => { sleeps.push(ms) },
    log: () => {},
  })
  assert.equal(out, '[{"results":[],"success":true}]')
  assert.equal(calls, 2)
  assert.deepEqual(sleeps, [5_000])
})
