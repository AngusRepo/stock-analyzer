export const PRODUCTION_WORKER_HEALTH_URL = 'https://stockvision-worker.angus-solo-dev.workers.dev/api/health'
export const PRODUCTION_PAGES_PROVENANCE_URL = 'https://stockvision-frontend.pages.dev/production-provenance.json'

// CD-NEW-22: D1 occasionally answers a read-only preflight query with transient error 7403.
// Retry ONLY when every Cloudflare error code in the failure output is 7403, under strict
// per-call, per-attempt timeout, and script-wide sleep-budget bounds.
export const D1_PREFLIGHT_RETRY = Object.freeze({
  attempts: 4,
  delaysMs: Object.freeze([5_000, 10_000, 20_000]),
  budgetMs: 60_000,
  attemptTimeoutMs: 60_000,
})

const pause = ms => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms)

export function d1ErrorCodes(text) {
  const source = String(text ?? '')
  const codes = []
  for (const regex of [/\[code: (\d+)\]/g, /"code":\s*(\d+)/g]) {
    for (const match of source.matchAll(regex)) {
      codes.push(Number(match[1]))
    }
  }
  return codes
}

export function isTransientD1Failure(text) {
  const codes = d1ErrorCodes(text)
  return codes.length > 0 && codes.every(code => code === 7403)
}

export function createD1RetryBudget(policy = D1_PREFLIGHT_RETRY) {
  return { remainingMs: policy.budgetMs }
}

function validateReadOnlyD1Args(args) {
  if (!Array.isArray(args)) throw new Error('runD1Read requires an args array for wrangler d1 execute')
  const d1Index = args.indexOf('d1')
  if (d1Index === -1 || args[d1Index + 1] !== 'execute') {
    throw new Error('runD1Read is for wrangler d1 execute only')
  }
  const db = args[d1Index + 2]
  if (typeof db !== 'string' || !db.trim() || db.startsWith('-')) {
    throw new Error('runD1Read requires a database name after d1 execute')
  }
  if (!args.includes('--remote')) {
    throw new Error('runD1Read requires --remote')
  }
  if (args.some(arg => arg === '--file' || String(arg).startsWith('--file='))) {
    throw new Error('runD1Read refuses --file arguments')
  }
  const cmdIndex = args.indexOf('--command')
  const sql = cmdIndex >= 0 ? args[cmdIndex + 1] : undefined
  if (typeof sql !== 'string' || !sql.trim()) {
    throw new Error('runD1Read requires --command <SELECT SQL>')
  }
  const statements = sql.split(';').map(stmt => stmt.trim()).filter(Boolean)
  if (statements.length === 0 || !statements.every(stmt => /^\s*select\b/i.test(stmt))) {
    throw new Error('runD1Read accepts SELECT-only SQL statements')
  }
  return db
}

export function runD1Read(
  run,
  command,
  args,
  options = {},
  {
    policy = D1_PREFLIGHT_RETRY,
    budget = createD1RetryBudget(policy),
    sleep = pause,
    log = console.warn,
  } = {},
) {
  const db = validateReadOnlyD1Args(args)
  for (let attempt = 1; attempt <= policy.attempts; attempt += 1) {
    try {
      const output = run(command, args, { ...options, capture: true, timeoutMs: policy.attemptTimeoutMs })
      if (!options.capture && output) console.log(output)
      return output
    } catch (error) {
      const message = String(error?.message ?? error)
      if (!isTransientD1Failure(message)) throw error
      if (attempt >= policy.attempts) {
        throw new Error(
          `D1 preflight read on ${db} still failed with 7403 after ${policy.attempts} attempts; `
          + `7403 is also returned for a token without D1 access or a wrong account — check the token scope before re-running: ${message}`,
          { cause: error },
        )
      }
      const delayMs = policy.delaysMs[Math.min(attempt - 1, policy.delaysMs.length - 1)]
      if (delayMs > budget.remainingMs) {
        const budgetSec = Math.round(policy.budgetMs / 1000)
        throw new Error(`D1 preflight retry budget (${budgetSec} s) exhausted: ${message}`, { cause: error })
      }
      log(`D1 preflight read on ${db} hit transient 7403 (attempt ${attempt}/${policy.attempts}); retrying in ${delayMs} ms`)
      budget.remainingMs -= delayMs
      sleep(delayMs)
    }
  }
}

function requireLocalCommit(run, sha, owner) {
  try {
    run('git', ['cat-file', '-e', `${sha}^{commit}`], { capture: true })
  } catch {
    throw new Error(`${owner} commit ${sha} is missing locally; fetch and review it before deploying`)
  }
}

function requireAncestor(run, ancestor, sourceSha, owner) {
  try {
    run('git', ['merge-base', '--is-ancestor', ancestor, sourceSha], { capture: true })
  } catch {
    throw new Error(`${owner} source ${ancestor} is not an ancestor of candidate ${sourceSha}; merge and review it before deploying`)
  }
}

function requireFreshMain({ run, sourceSha, canonicalProductionBranch, productionBranch }) {
  const remoteRef = `refs/heads/${canonicalProductionBranch}`
  const remoteOutput = run('git', ['ls-remote', 'origin', remoteRef], { capture: true })
  const rows = remoteOutput.trim().split(/\r?\n/).filter(Boolean)
  const [mainSha, returnedRef, extra] = (rows[0] ?? '').split(/\s+/)
  if (rows.length !== 1 || !/^[a-f0-9]{40}$/.test(mainSha ?? '') || returnedRef !== remoteRef || extra) {
    throw new Error(`fresh remote ${remoteRef} could not be verified`)
  }
  requireLocalCommit(run, mainSha, 'remote production branch')
  if (productionBranch === canonicalProductionBranch && sourceSha !== mainSha) {
    throw new Error(`canonical production deploy requires HEAD=fresh origin/${canonicalProductionBranch} (${mainSha}), got ${sourceSha}`)
  }
  requireAncestor(run, mainSha, sourceSha, 'fresh remote production branch')
  return mainSha
}

async function readLive(fetchImpl, url, unavailable) {
  try {
    const response = await fetchImpl(url, {
      redirect: 'error', cache: 'no-store', headers: { 'Cache-Control': 'no-cache', Pragma: 'no-cache' },
      signal: AbortSignal.timeout(15_000),
    })
    if (!response.ok) throw new Error('live_http_failure')
    return await response.json()
  } catch {
    throw new Error(unavailable)
  }
}

export async function captureWorkerDeployGuard({ run, sourceSha, canonicalProductionBranch, productionBranch, fetchImpl = fetch }) {
  const mainSha = requireFreshMain({ run, sourceSha, canonicalProductionBranch, productionBranch })
  const health = await readLive(fetchImpl, PRODUCTION_WORKER_HEALTH_URL, 'production Worker health attestation unavailable; deployment blocked')
  const provenance = health?.provenance
  if (health?.status !== 'ok' || provenance?.schema !== 'v1' || provenance?.provider !== 'cloudflare-workers'
    || provenance?.attested !== true || !/^[a-f0-9]{40}$/.test(provenance?.sourceSha ?? '')
    || !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i.test(provenance?.versionId ?? '')) {
    throw new Error('production Worker source/version is not attested; deployment blocked')
  }
  requireLocalCommit(run, provenance.sourceSha, 'live Worker')
  requireAncestor(run, provenance.sourceSha, sourceSha, 'live Worker')
  return { mainSha, workerSourceSha: provenance.sourceSha, workerVersionId: provenance.versionId }
}

// Pages had no live check: a main deploy could replace a Pages build from a commit main never merged.
export async function capturePagesDeployGuard({ run, sourceSha, canonicalProductionBranch, productionBranch, fetchImpl = fetch }) {
  const mainSha = requireFreshMain({ run, sourceSha, canonicalProductionBranch, productionBranch })
  const live = await readLive(fetchImpl, PRODUCTION_PAGES_PROVENANCE_URL, 'production Pages provenance unavailable; deployment blocked')
  if (live?.schema !== 'v1' || live?.provider !== 'cloudflare-pages' || !/^[a-f0-9]{40}$/.test(live?.sourceSha ?? '')) {
    throw new Error('production Pages source is not attested; deployment blocked')
  }
  requireLocalCommit(run, live.sourceSha, 'live Pages')
  requireAncestor(run, live.sourceSha, sourceSha, 'live Pages')
  return { mainSha, pagesSourceSha: live.sourceSha }
}

function requireUnchanged(baseline, current) {
  for (const key of Object.keys(baseline)) {
    if (current[key] !== baseline[key]) throw new Error(`production changed during deployment gates: ${key}; recheck and review before deploying`)
  }
  return current
}

export async function assertWorkerDeployGuardUnchanged(baseline, options) {
  return requireUnchanged(baseline, await captureWorkerDeployGuard(options))
}

export async function assertPagesDeployGuardUnchanged(baseline, options) {
  return requireUnchanged(baseline, await capturePagesDeployGuard(options))
}
