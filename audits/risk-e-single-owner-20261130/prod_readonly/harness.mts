/**
 * RISK-E-SINGLE-OWNER prod read-only consumer harness (11/30). Runs the Worker's own risk consumers against prod
 * D1/KV through wrangler, read-only:
 *   - D1: only SELECT / WITH statements; every statement is EXPLAINed first; a SCAN on a table outside the small
 *     account-table allowlist refuses the query (the consumer path then reports "refused", never a guess).
 *   - KV: get / list only; put / delete are recorded and NOT executed.
 *   - Results are cached by statement (cache.json), so the old (origin/main) and new (worktree) runs see the same
 *     prod rows.
 * Usage: node --import tsx harness.mts <worker_dir> <out_json> <cache_json>
 */
import { execFileSync } from 'node:child_process'
import { readFileSync, writeFileSync, existsSync } from 'node:fs'
import path from 'node:path'

const [workerDir, outPath, cachePath] = process.argv.slice(2)
const wrangler = path.join(workerDir, 'node_modules/.bin/wrangler')
const KV_ID = '39dcebcf5b6848c98f269ef9a48dc3f8'
const SMALL_TABLES = new Set(['paper_accounts', 'paper_positions', 'paper_settlements', 'l4_portfolio_head_v1',
  'paper_order_intents', 'paper_exit_intents', 'paper_p5_rearms_v1', 'active8_ensemble_pointer_v1',
  'paper_corporate_action_receivables', 'paper_corporate_actions',
  'l4_replan_outbox_v1' /* 28 rows on 11/30 (MAX(rowid)); pre-existing l4AccountContext.ts:75 query */])
const cache: Record<string, unknown> = existsSync(cachePath) ? JSON.parse(readFileSync(cachePath, 'utf8')) : {}
const log: Array<Record<string, unknown>> = []
const save = () => writeFileSync(cachePath, JSON.stringify(cache))

function run(args: string[]): string {
  return execFileSync(wrangler, args, { cwd: workerDir, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], maxBuffer: 1 << 28 })
}
function literal(v: unknown): string {
  if (v === null || v === undefined) return 'NULL'
  if (typeof v === 'number') { if (!Number.isFinite(v)) throw new Error('harness_non_finite_param'); return String(v) }
  if (typeof v === 'boolean') return v ? '1' : '0'
  return `'${String(v).replace(/'/g, "''")}'`
}
function inline(sql: string, params: unknown[]): string {
  let i = 0
  const out = sql.replace(/\?(\d+)?|'(?:[^']|'')*'/g, (m, n) => m.startsWith("'") ? m : literal(params[n ? Number(n) - 1 : i++]))
  return out
}
function d1(database: string) {
  const query = (sqlText: string, params: unknown[]) => {
    const sql = inline(sqlText, params).trim()
    const key = `${database}\u0000${sql}`
    if (key in cache) return cache[key] as Record<string, unknown>[]
    if (!/^(SELECT|WITH)\b/i.test(sql)) throw new Error(`harness_write_refused:${sql.slice(0, 80)}`)
    const plan = (JSON.parse(run(['d1', 'execute', database, '--remote', '--json', '--command', `EXPLAIN QUERY PLAN ${sql}`]))[0].results as Array<{ detail: string }>).map(r => r.detail)
    // Refuse only a full scan of a real base table: subquery / CTE materialisations, json_each virtual tables and
    // index scans are not table scans; the small account tables (single account) are allowed.
    const ctes = new Set([...sql.matchAll(/(?:WITH|,)\s*([A-Za-z_]\w*)\s+AS\s*\(/gi)].map(m => m[1]))
    const scans = plan.filter(d => /^SCAN /.test(d) && !/^SCAN CONSTANT ROW/.test(d)).filter(d => {
      const shown = d.replace(/^SCAN (TABLE )?/, '').split(' ')[0]
      const alias = [...sql.matchAll(/(?:FROM|JOIN)\s+([A-Za-z_]\w*)\s+(?:AS\s+)?([A-Za-z_]\w*)/gi)].find(m => m[2] === shown)
      const target = alias ? alias[1] : shown
      return !target.startsWith('(') && !ctes.has(target) && !/VIRTUAL TABLE/.test(d) && !/ USING (COVERING )?INDEX /.test(d) && !SMALL_TABLES.has(target)
    })
    log.push({ database, sql: sql.slice(0, 400), plan, refused: scans.length > 0 })
    if (scans.length) throw new Error(`harness_scan_refused:${scans.join(';')}`)
    const rows = JSON.parse(run(['d1', 'execute', database, '--remote', '--json', '--command', sql]))[0].results as Record<string, unknown>[]
    cache[key] = rows; save()
    return rows
  }
  const statement = (sql: string, params: unknown[] = []): any => ({
    bind: (...p: unknown[]) => statement(sql, p),
    all: async () => ({ results: query(sql, params), success: true, meta: {} }),
    first: async (col?: string) => { const r = query(sql, params)[0] ?? null; return r && col ? r[col] : r },
    raw: async () => query(sql, params).map(r => Object.values(r)),
    run: async () => { throw new Error('harness_run_refused') },
  })
  return { prepare: (sql: string) => statement(sql), batch: async () => { throw new Error('harness_batch_refused') },
    exec: async () => { throw new Error('harness_exec_refused') }, dump: async () => { throw new Error('harness_dump_refused') } }
}
const kvWrites: string[] = []
const kv = {
  get: async (key: string, type?: unknown) => {
    const k = `KV\u0000${key}`
    if (!(k in cache)) {
      try { cache[k] = run(['kv', 'key', 'get', key, `--namespace-id=${KV_ID}`, '--remote']) } catch { cache[k] = null }
      save()
    }
    const v = cache[k] as string | null
    const t = typeof type === 'string' ? type : (type as any)?.type
    return v == null ? null : t === 'json' ? JSON.parse(v) : v
  },
  getWithMetadata: async (key: string, type?: unknown) => ({ value: await kv.get(key, type), metadata: null }),
  list: async (opts: { prefix?: string } = {}) => {
    const k = `KVLIST\u0000${opts.prefix ?? ''}`
    if (!(k in cache)) { cache[k] = JSON.parse(run(['kv', 'key', 'list', `--namespace-id=${KV_ID}`, '--remote', ...(opts.prefix ? ['--prefix', opts.prefix] : [])])); save() }
    return { keys: cache[k], list_complete: true, cursor: '' }
  },
  put: async (key: string) => { kvWrites.push(key) },
  delete: async (key: string) => { kvWrites.push(`delete:${key}`) },
}
const vars: Record<string, string> = {}
let inVars = false
for (const line of readFileSync(path.join(workerDir, 'wrangler.toml'), 'utf8').split('\n')) {
  if (/^\[/.test(line)) inVars = line.trim() === '[vars]'
  else if (inVars) { const m = line.match(/^([A-Z0-9_]+)\s*=\s*"(.*)"/); if (m) vars[m[1]] = m[2] }
}
const env: any = { ...vars, KV: kv, DB: d1('stockvision-db'), MARKET_DB: d1('stockvision-market-db'), LEARNING_DB: d1('stockvision-learning-db'),
  OPS_DB: d1('stockvision-ops-db'), CORE_DB: d1('stockvision-core-db'), EXECUTION_DB: d1('stockvision-execution-db'),
  PAPER_DB: d1('stockvision-paper-db'), RESEARCH_DB: d1('stockvision-research-db') }

const lib = (m: string) => import(path.join(workerDir, 'src/lib', m))
const result: Record<string, unknown> = { worker: workerDir, at: new Date().toISOString() }
async function step(name: string, fn: () => Promise<unknown>) {
  try { result[name] = await fn() } catch (e) { result[name] = { error: String((e as Error)?.message ?? e) } }
}
const { getTradingConfig } = await lib('tradingConfig.ts')
const { getRiskConfig } = await lib('riskConfig.ts')
const { checkCircuitBreakersForDomains } = await lib('pendingBuyOrchestrator.ts')
const cfg = await getTradingConfig(env.KV)
const risk = await getRiskConfig(env.KV)
let cb: any = null
await step('circuit', async () => {
  cb = await checkCircuitBreakersForDomains(env, cfg, env.KV)
  const pick = ['halt', 'maxPositionPct', 'targetExposurePct', 'marketTargetExposurePct', 'accountExposureScale', 'exposureInputs',
    'exposureOwner', 'deRiskExistingPositions', 'marketRiskLevel', 'marketRiskStatus', 'momentumZone', 'triggeredLayers', 'reason']
  return Object.fromEntries(pick.map(k => [k, cb[k]]))
})
await step('nameCap', async () => {
  const sizing = await lib('riskPositionSizing.ts')
  if (sizing.riskNameCap) return sizing.riskNameCap(risk.position.maxSingleNamePct, cb.halt)
  return sizing.resolveCircuitAdjustedSingleNameCap({ configuredSingleNameCap: risk.position.maxSingleNamePct,
    circuitBaselinePositionPct: cfg.circuit.maxPositionPct, circuitEffectivePositionPct: cb.maxPositionPct })
})
await step('accountContext', async () => {
  const { captureL4AccountContext } = await lib('l4AccountContext.ts')
  const today = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const ctx = await captureL4AccountContext(env, today)
  return { signal_date: ctx.signal_date, nav: ctx.nav, complete: ctx.complete, risk_limits: ctx.risk_limits,
    holdings: ctx.holdings.map((h: any) => ({ symbol: h.symbol, weight: h.market_value / ctx.nav })), forbidden_buys: ctx.forbidden_buys }
})
await step('deRiskPlan', async () => {
  const ctx = result.accountContext as any
  if (!ctx?.holdings || cb?.targetExposurePct == null) return { skipped: 'no account context or no E' }
  const { buildPortfolioDeRiskPlan } = await lib('portfolioDeRisk.ts')
  return { triggered: cb.deRiskExistingPositions, targetExposure: cb.targetExposurePct,
    plan: buildPortfolioDeRiskPlan({ totalPortfolio: ctx.nav, targetExposure: cb.targetExposurePct,
      holdings: ctx.holdings.map((h: any) => ({ symbol: h.symbol, shares: Math.round(h.weight * ctx.nav), price: 1, weakness: 0 })) }) }
})
await step('dailyMarketRiskPacket', async () => {
  const { buildDailyMarketRiskPacket } = await lib('dailyMarketRiskPacket.ts')
  const today = new Date(Date.now() + 8 * 3600_000).toISOString().slice(0, 10)
  const p = await buildDailyMarketRiskPacket(env, today)
  return { halt_new_buys: p.content.halt_new_buys, exposure_cap: p.content.constraints.exposure_cap, name_cap: p.content.constraints.name_cap }
})
result.kvWritesSuppressed = kvWrites
result.queries = log
writeFileSync(outPath, JSON.stringify(result, null, 1))
console.log(JSON.stringify({ ...result, queries: `${log.length} (refused ${log.filter(q => q.refused).length})` }, null, 1))
