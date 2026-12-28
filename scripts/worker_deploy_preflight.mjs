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

// ─── Card #1030: Pre-deploy validation for DB_ROUTING_KV_FALLBACK & wrangler [vars] ───

const DB_ROUTING_REQUIRED_DOMAINS = Object.freeze([
  'core', 'market', 'learning', 'ops', 'execution', 'paper', 'research',
])
const DB_ROUTING_REQUIRED_DOMAIN_SET = new Set(DB_ROUTING_REQUIRED_DOMAINS)
const DB_ROUTING_VALID_MODES = new Set([
  'd1', 'd1_only', 'dual_write_read_d1', 'pg', 'pg_native', 'pg_only',
])

/**
 * Validate `DB_ROUTING_KV_FALLBACK` JSON string before deploy (Card #1030 #4).
 * Unset (`undefined` / `null` / `''`) is valid and returns `null`.
 */
export function validateDbRoutingKvFallbackJson(raw, sourceLabel = 'DB_ROUTING_KV_FALLBACK') {
  if (raw === undefined || raw === null || raw === '') return null
  if (typeof raw !== 'string') {
    throw new Error(`${sourceLabel}: must be a JSON string`)
  }
  if (!raw.trim()) {
    throw new Error(`${sourceLabel}: invalid JSON (whitespace-only)`)
  }
  let parsed
  try {
    parsed = JSON.parse(raw)
  } catch {
    throw new Error(`${sourceLabel}: malformed JSON`)
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`${sourceLabel}: must be a JSON object mapping all 7 domains to modes`)
  }
  for (const key of Object.keys(parsed)) {
    if (!DB_ROUTING_REQUIRED_DOMAIN_SET.has(key)) {
      throw new Error(`${sourceLabel}: unknown domain "${String(key).slice(0, 32)}"`)
    }
  }
  for (const domain of DB_ROUTING_REQUIRED_DOMAINS) {
    if (!Object.prototype.hasOwnProperty.call(parsed, domain)) {
      throw new Error(`${sourceLabel}: missing required domain "${domain}"`)
    }
    const mode = parsed[domain]
    if (typeof mode !== 'string' || mode !== mode.trim() || !DB_ROUTING_VALID_MODES.has(mode)) {
      throw new Error(`${sourceLabel}: invalid mode for domain "${domain}"`)
    }
  }
  return parsed
}

function parseTomlStringValue(rawExpr, keyName, sourceLabel) {
  const trimmed = rawExpr.trim()
  if (trimmed.startsWith("'")) {
    const end = trimmed.indexOf("'", 1)
    if (end === -1) throw new Error(`${sourceLabel}: unterminated single-quoted string for ${keyName}`)
    const trailing = trimmed.slice(end + 1).trim()
    if (trailing && !trailing.startsWith('#')) {
      throw new Error(`${sourceLabel}: unexpected trailing token after ${keyName}`)
    }
    return trimmed.slice(1, end)
  }
  if (trimmed.startsWith('"')) {
    let escaped = false
    let end = -1
    for (let i = 1; i < trimmed.length; i += 1) {
      const ch = trimmed[i]
      if (escaped) {
        escaped = false
        continue
      }
      if (ch === '\\') {
        escaped = true
        continue
      }
      if (ch === '"') {
        end = i
        break
      }
    }
    if (end === -1) throw new Error(`${sourceLabel}: unterminated double-quoted string for ${keyName}`)
    const trailing = trimmed.slice(end + 1).trim()
    if (trailing && !trailing.startsWith('#')) {
      throw new Error(`${sourceLabel}: unexpected trailing token after ${keyName}`)
    }
    try {
      return JSON.parse(trimmed.slice(0, end + 1))
    } catch {
      throw new Error(`${sourceLabel}: invalid escaped string for ${keyName}`)
    }
  }
  throw new Error(`${sourceLabel}: ${keyName} must be a quoted TOML string`)
}

/**
 * Validate `[vars]` routing entries (`DB_ROUTING_STRICT`, `DB_ROUTING_KV_FALLBACK`) in a wrangler TOML text.
 */
export function validateWranglerDbRoutingTomlText(tomlText, sourceLabel = 'wrangler.toml') {
  let inVars = false
  let strictRaw = null
  let fallbackRaw = null
  for (const rawLine of String(tomlText ?? '').split(/\r?\n/)) {
    const line = rawLine.trim()
    if (!line || line.startsWith('#')) continue
    if (line.startsWith('[')) {
      const section = line.replace(/#.*$/, '').trim()
      inVars = section === '[vars]'
      continue
    }
    if (!inVars) continue
    const eq = line.indexOf('=')
    if (eq === -1) continue
    const key = line.slice(0, eq).trim()
    const rhs = line.slice(eq + 1)
    if (key === 'DB_ROUTING_STRICT') {
      strictRaw = parseTomlStringValue(rhs, 'DB_ROUTING_STRICT', sourceLabel)
    } else if (key === 'DB_ROUTING_KV_FALLBACK') {
      fallbackRaw = parseTomlStringValue(rhs, 'DB_ROUTING_KV_FALLBACK', sourceLabel)
    }
  }
  const fallback = fallbackRaw !== null
    ? validateDbRoutingKvFallbackJson(fallbackRaw, `${sourceLabel} [vars].DB_ROUTING_KV_FALLBACK`)
    : null
  return { strict: strictRaw, fallback }
}

/**
 * Fail-closed rollback precondition (Card #1030 #5/#8): refuse D1 rollback if any service still reports kv_fallback !== false.
 */
export function assertKvFallbackRemovedForRollback(statuses) {
  if (!statuses || typeof statuses !== 'object' || Object.keys(statuses).length === 0) {
    throw new Error('rollback_blocked:routing_kv_fallback_still_active:none_checked')
  }
  for (const [serviceName, payload] of Object.entries(statuses)) {
    if (payload?.pg_routing?.kv_fallback !== false) {
      throw new Error(`rollback_blocked:routing_kv_fallback_still_active:${String(serviceName).slice(0, 32)}`)
    }
  }
}
