import { existsSync, readFileSync } from 'node:fs'

export const PRODUCTION_WORKER_HEALTH_URL = 'https://stockvision-worker.angus-solo-dev.workers.dev/api/health'
export const PRODUCTION_PAGES_PROVENANCE_URL = 'https://stockvision-frontend.pages.dev/production-provenance.json'

export const PG_PREFLIGHT_DOMAINS = Object.freeze([
  'core',
  'market',
  'research',
  'execution',
  'ops',
  'paper',
  'learning',
])

const PG_PREFLIGHT_DOMAIN_SET = new Set(PG_PREFLIGHT_DOMAINS)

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

function assertKnownDomain(domain, source) {
  const clean = String(domain ?? '').trim().toLowerCase()
  if (!PG_PREFLIGHT_DOMAIN_SET.has(clean)) {
    throw new Error(`unknown PG cutover domain ${JSON.stringify(domain)} from ${source}`)
  }
  return clean
}

function parseCliOption(argv, flag) {
  for (let i = 0; i < argv.length; i += 1) {
    const arg = String(argv[i] ?? '')
    if (arg === flag) {
      if (i + 1 >= argv.length) throw new Error(`${flag} requires a value`)
      return String(argv[i + 1])
    }
    if (arg.startsWith(`${flag}=`)) {
      return arg.slice(flag.length + 1)
    }
  }
  return ''
}

export function resolvePgCutoverDomains({
  argv = process.argv.slice(2),
  env = process.env,
  retiredDomainsPath = null,
} = {}) {
  const domains = new Set()

  // 1. Retired D1 domains from scripts/d1/retired_domains.json (SPEC §9)
  if (retiredDomainsPath && existsSync(retiredDomainsPath)) {
    let raw
    try {
      raw = JSON.parse(readFileSync(retiredDomainsPath, 'utf8'))
    } catch (error) {
      throw new Error(`invalid JSON in ${retiredDomainsPath}: ${error?.message ?? error}`)
    }
    if (!Array.isArray(raw)) {
      throw new Error(`retired_domains.json must be a JSON array: ${retiredDomainsPath}`)
    }
    for (const item of raw) {
      domains.add(assertKnownDomain(item, 'retired_domains.json'))
    }
  }

  // 2. Explicit --pg-domains CLI flag or DEPLOY_PG_DOMAINS env var
  const rawDomains = parseCliOption(argv, '--pg-domains') || String(env?.DEPLOY_PG_DOMAINS ?? '').trim()
  if (rawDomains) {
    for (const part of rawDomains.split(',')) {
      const trimmed = part.trim()
      if (trimmed) domains.add(assertKnownDomain(trimmed, '--pg-domains / DEPLOY_PG_DOMAINS'))
    }
  }

  // 3. Explicit routing receipt JSON (`db:routing:v1:<domain> == 'pg_native'`)
  const receiptPath = parseCliOption(argv, '--pg-routing-receipt') || String(env?.DEPLOY_PG_ROUTING_RECEIPT ?? '').trim()
  if (receiptPath) {
    if (!existsSync(receiptPath)) {
      throw new Error(`PG routing receipt not found: ${receiptPath}`)
    }
    let doc
    try {
      doc = JSON.parse(readFileSync(receiptPath, 'utf8'))
    } catch (error) {
      throw new Error(`invalid PG routing receipt JSON (${receiptPath}): ${error?.message ?? error}`)
    }
    if (!doc || typeof doc !== 'object' || Array.isArray(doc)) {
      throw new Error(`PG routing receipt must be a JSON object: ${receiptPath}`)
    }
    const maps = [doc, doc.routing, doc.domains].filter(m => m && typeof m === 'object' && !Array.isArray(m))
    for (const mapping of maps) {
      for (const [k, v] of Object.entries(mapping)) {
        if (k.startsWith('db:routing:v1:')) {
          const dom = assertKnownDomain(k.slice('db:routing:v1:'.length), `routing receipt key ${k}`)
          if (String(v ?? '').trim().toLowerCase() === 'pg_native') domains.add(dom)
        } else if (mapping === doc.domains && PG_PREFLIGHT_DOMAIN_SET.has(k.toLowerCase())) {
          if (String(v ?? '').trim().toLowerCase() === 'pg_native') domains.add(k.toLowerCase())
        }
      }
    }
  }

  return domains
}

export function validateReadOnlyPgSql(sql) {
  if (typeof sql !== 'string' || !sql.trim()) {
    throw new Error('runPgPreflightQuery requires non-empty SELECT SQL')
  }
  const statements = sql.split(';').map(stmt => stmt.trim()).filter(Boolean)
  if (statements.length === 0 || !statements.every(stmt => /^\s*select\b/i.test(stmt))) {
    throw new Error('runPgPreflightQuery accepts SELECT-only SQL statements')
  }
  return sql.trim()
}

export function sanitizePgPreflightError(text, secrets = []) {
  let out = String(text ?? '')
  for (const sec of secrets) {
    if (typeof sec === 'string' && sec.length >= 3) {
      out = out.split(sec).join('<redacted>')
    }
  }
  out = out.replace(/postgres(?:ql)?:\/\/[^\s'"<>]+/gi, '<redacted-dsn>')
  out = out.replace(/(\bpassword\s*=\s*)(?:'[^']*'|"[^"]*"|\S+)/gi, '$1<redacted>')
  out = out.replace(/[A-Za-z0-9._+-]+@[A-Za-z0-9._-]+\.(?:iam\.gserviceaccount\.com|developer\.gserviceaccount\.com|iam)\b/gi, '<redacted-sa>')
  out = out.replace(/\bprojects\/[A-Za-z0-9._-]+\b/g, 'projects/<redacted>')
  out = out.replace(/\b(?:\d{1,3}\.){3}\d{1,3}(?:\/\d{1,2})?\b/g, '<redacted-ip>')
  out = out.replace(/\bport\s+\d+\b/gi, 'port <redacted>')
  return out
}

function extractDsnSecrets(dsn) {
  const out = []
  if (!dsn) return out
  out.push(dsn)
  try {
    const u = new URL(dsn)
    if (u.password) out.push(u.password, decodeURIComponent(u.password))
    if (u.username) out.push(u.username, decodeURIComponent(u.username))
    if (u.hostname) out.push(u.hostname)
  } catch {
    // libpq key=value conninfo handled by regexes below
  }
  return out
}

export function runPgPreflightQuery(
  run,
  sql,
  options = {},
  {
    env = process.env,
    psqlBin = env?.PG_PREFLIGHT_PSQL_BIN || 'psql',
    timeoutMs = 30_000,
  } = {},
) {
  const cleanSql = validateReadOnlyPgSql(sql)
  const dsn = String(env?.PG_PREFLIGHT_DSN || env?.PG_DSN || env?.CLOUDSQL_TEST_PG_DSN || '').trim()
  const hasLibpqTarget = Boolean(String(env?.PGHOST || '').trim() && String(env?.PGDATABASE || '').trim())
  if (!dsn && !hasLibpqTarget) {
    throw new Error('PG preflight connection target missing: set PG_PREFLIGHT_DSN (or PG_DSN / PGHOST+PGDATABASE) for PG-native domains')
  }
  const args = ['--no-psqlrc', '-X', '-v', 'ON_ERROR_STOP=1', '-At', '-F', '\t']
  if (dsn) args.push(dsn)
  args.push('-c', cleanSql)

  const readOnlyOpts = '-c default_transaction_read_only=on -c statement_timeout=15000'
  const extraEnv = {
    ...env,
    PGOPTIONS: env?.PGOPTIONS ? `${env.PGOPTIONS} ${readOnlyOpts}` : readOnlyOpts,
  }
  const secrets = [...extractDsnSecrets(dsn), env?.PGPASSWORD, env?.PGUSER].filter(Boolean)
  try {
    return run(psqlBin, args, { ...options, capture: true, timeoutMs, env: extraEnv })
  } catch (error) {
    throw new Error(`PG preflight query failed: ${sanitizePgPreflightError(error?.message ?? error, secrets)}`)
  }
}
