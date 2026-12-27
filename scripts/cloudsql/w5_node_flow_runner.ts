/**
 * Card #991 (W5, F1 + SA #3/#4): Real Production 4-Phase Worker Flow Runner for D1 vs PG16 Parity.
 *
 * Invoked as a bundled Node child process under `--require scripts/cloudsql/w5_node_network_guard.cjs`
 * talking ONLY to W5's local `127.0.0.1:<port>` authenticated loopback bridge (`w5_loopback_bridge.py`).
 *
 * Executes REAL production Worker entrypoints across all 4 phases (ZERO reimplemented business logic):
 *   - Phase 1 (pre_market):
 *       1. worker/src/lib/cronOrchestrator.ts::runPreMarketWarmup
 *       2. worker/src/lib/nativePaperExecutionFrame.ts (stage='morning') -> pendingBuyOrchestrator.ts::setupMorningPendingBuys
 *   - Phase 2 (intraday):
 *       3. worker/src/lib/nativePaperExecutionFrame.ts (stage='intraday') -> paperEntryTasks.ts::runIntradayCheck
 *       4. worker/src/lib/paperRescoreTasks.ts::runIntradayRescore
 *       5. worker/src/lib/nativePaperExecutionFrame.ts (stage='eod') -> paperExitTasks.ts::runEODExit
 *   - Phase 3 (post_market):
 *       6. worker/src/lib/nativePaperExecutionFrame.ts (stage='postclose') -> paperIntradayPriceCache.ts::refreshOpenPositionPostClosePriceCache
 *       7. worker/src/lib/nativePaperExecutionFrame.ts (stage='settlement') -> paperSettlementTasks.ts::settlePaperT2
 *       8. worker/src/lib/nativePaperExecutionFrame.ts (stage='snapshot') -> paperWorkerTasks.ts::runDailySnapshot
 *       9. worker/src/lib/updateOrchestrator.ts::runMarketCloseRefresh
 *      10. worker/src/lib/updateOrchestrator.ts::runDailyUpdate
 *      11. worker/src/lib/marketScreener.ts::runBottomUpScreener (via RestD1Database -> loopback D1/PG proxy, matching screenerJobMain.ts / PR #980)
 *   - Phase 4 (strategy_learning):
 *      12. worker/src/lib/strategyLearning.ts::runStrategyLearningClosure
 */

import { createHash, webcrypto } from 'node:crypto'
import * as process from 'node:process'
import type { Bindings } from '../../worker/src/types'
import { runNativePaperExecutionFrame, type NativePaperStage } from '../../worker/src/lib/nativePaperExecutionFrame'
import { withPaperExecutionScope } from '../../worker/src/lib/paperExecutionScope'
import { sealedPaperBindings, type PaperBridge } from '../../worker/src/node-runner/sealedPaperBindings'
import { RestD1Database } from '../../worker/src/node-runner/cloudflareRestBindings'
import { runPreMarketWarmup } from '../../worker/src/lib/cronOrchestrator'
import { runIntradayRescore } from '../../worker/src/lib/paperRescoreTasks'
import { runMarketCloseRefresh, runDailyUpdate } from '../../worker/src/lib/updateOrchestrator'
import { runBottomUpScreener } from '../../worker/src/lib/marketScreener'
import { runStrategyLearningClosure } from '../../worker/src/lib/strategyLearning'
import { DEFAULT_TRADING_CONFIG } from '../../worker/src/lib/tradingConfig'

if (!globalThis.crypto) {
  Object.defineProperty(globalThis, 'crypto', { value: webcrypto })
}

// Preserve stdout strictly for the final JSON receipt; divert Worker logs to stderr.
const rawStdoutWrite = process.stdout.write.bind(process.stdout)
const origConsoleLog = console.log
console.log = (...args: unknown[]) => {
  if (process.env.W5_NODE_VERBOSE === '1') {
    process.stderr.write(args.map(String).join(' ') + '\n')
  }
}
console.warn = (...args: unknown[]) => {
  if (process.env.W5_NODE_VERBOSE === '1') {
    process.stderr.write('[warn] ' + args.map(String).join(' ') + '\n')
  }
}
console.error = (...args: unknown[]) => {
  if (process.env.W5_NODE_VERBOSE === '1') {
    process.stderr.write('[error] ' + args.map(String).join(' ') + '\n')
  }
}

interface RunnerInput {
  action?: 'run_day' | 'probe_network' | 'default_trading_config'
  trade_date: string
  account_id: number
  phases?: string[]
  variables?: Record<string, string>
  probe_target?: 'fetch' | 'tcp' | 'udp'
}

interface FlowStepReceipt {
  phase: string
  function: string
  invoked: boolean
  status: 'ok' | 'partial' | 'error'
  elapsed_ms: number
  error_type?: string
  error_code?: string
  note?: string
}

const BRIDGE_URL = (process.env.W5_BRIDGE_URL || '').replace(/\/+$/, '')
const BRIDGE_TOKEN = process.env.W5_BRIDGE_TOKEN || ''
const rawLoopbackFetch = globalThis.fetch.bind(globalThis)

async function readStdinJson(): Promise<RunnerInput> {
  const chunks: Buffer[] = []
  for await (const chunk of process.stdin) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
  }
  const raw = Buffer.concat(chunks).toString('utf-8').trim()
  if (!raw) throw new Error('w5_node_runner_empty_stdin')
  return JSON.parse(raw) as RunnerInput
}

async function callBridge(op: string, payload: Record<string, unknown>): Promise<any> {
  if (!BRIDGE_URL || !BRIDGE_TOKEN) {
    throw new Error('w5_bridge_config_missing')
  }
  const resp = await rawLoopbackFetch(`${BRIDGE_URL}/bridge`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${BRIDGE_TOKEN}`,
    },
    body: JSON.stringify({ op, payload }),
  })
  const text = await resp.text()
  let parsed: any
  try {
    parsed = JSON.parse(text)
  } catch {
    throw new Error(`w5_bridge_invalid_json:status=${resp.status}`)
  }
  if (!resp.ok || parsed.ok === false) {
    const code = String(parsed?.error_code || `bridge_http_${resp.status}`)
    const msg = String(parsed?.error || code)
    const err = new Error(msg)
    ;(err as any).code = code
    throw err
  }
  return parsed.result
}

function installFrozenGlobalFetch(): void {
  const bridgeOrigin = BRIDGE_URL ? new URL(BRIDGE_URL).origin : ''
  globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const req = new Request(input, init)
    const urlObj = new URL(req.url)
    if (bridgeOrigin && urlObj.origin === bridgeOrigin) {
      return rawLoopbackFetch(input, init)
    }
    const method = (req.method || 'GET').toUpperCase()
    const body = method === 'GET' || method === 'HEAD' ? '' : await req.text()
    const packet = await callBridge('frozen_fetch', { url: req.url, method, body })
    return new Response(
      typeof packet.body === 'string' ? packet.body : JSON.stringify(packet.body ?? ''),
      { status: Number(packet.status ?? 200), headers: packet.headers ?? {} },
    )
  }) as typeof fetch
}

let activePhaseClockMs: number | null = null
let deterministicUuidSeq = 0
let deterministicUuidSeed = 'init'

function installDeterministicReplayClockAndUuid(): void {
  const OrigDate = globalThis.Date
  class DeterministicDate extends OrigDate {
    constructor(...args: any[]) {
      if (args.length === 0 && activePhaseClockMs !== null) {
        super(activePhaseClockMs)
      } else {
        // @ts-ignore variadic Date constructor forwarding
        super(...args)
      }
    }
    static now(): number {
      return activePhaseClockMs !== null ? activePhaseClockMs : OrigDate.now()
    }
  }
  globalThis.Date = DeterministicDate as DateConstructor

  const deterministicUUID = (): `${string}-${string}-${string}-${string}-${string}` => {
    deterministicUuidSeq += 1
    const h = createHash('sha256')
      .update(`${deterministicUuidSeed}:${deterministicUuidSeq}`)
      .digest('hex')
    return `${h.slice(0, 8)}-${h.slice(8, 12)}-4${h.slice(13, 16)}-a${h.slice(17, 20)}-${h.slice(20, 32)}` as `${string}-${string}-${string}-${string}-${string}`
  }
  if (globalThis.crypto && typeof globalThis.crypto === 'object') {
    try {
      Object.defineProperty(globalThis.crypto, 'randomUUID', {
        value: deterministicUUID,
        configurable: true,
        writable: true,
      })
    } catch {
      // Ignore if host crypto object is non-configurable
    }
  }
}

function phaseClockMs(tradeDate: string, twTime: string): number {
  return Date.parse(`${tradeDate}T${twTime}+08:00`)
}

function makeRestProxyEnv(baseEnv: Bindings): Bindings {
  // Build RestD1Database instances targeting our loopback D1/PG proxy (matching PR #980 / screenerJobMain.ts)
  const makeDb = (domain: string) =>
    new RestD1Database(
      'w5-local-account',
      `w5-${domain}`,
      BRIDGE_TOKEN,
      `${BRIDGE_URL}/client/v4`,
    )
  const core = makeDb('core')
  const market = makeDb('market')
  const learning = makeDb('learning')
  const ops = makeDb('ops')
  const execution = makeDb('execution')
  const paper = makeDb('paper')
  const research = makeDb('research')
  return Object.freeze({
    ...baseEnv,
    DB: core,
    CORE_DB: core,
    MARKET_DB: market,
    LEARNING_DB: learning,
    OPS_DB: ops,
    EXECUTION_DB: execution,
    PAPER_DB: paper,
    RESEARCH_DB: research,
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops,execution,paper,research',
    MULTI_D1_STRICT: 'true',
  }) as unknown as Bindings
}

async function runTracked(
  phase: string,
  fnName: string,
  clockMs: number,
  exec: () => Promise<unknown>,
  receipts: FlowStepReceipt[],
): Promise<void> {
  activePhaseClockMs = clockMs
  deterministicUuidSeed = `${phase}:${fnName}:${clockMs}`
  deterministicUuidSeq = 0
  await callBridge('set_trace_context', { phase, function_name: fnName })
  const t0 = performance.now()
  try {
    const out = await exec()
    receipts.push({
      phase,
      function: fnName,
      invoked: true,
      status: 'ok',
      elapsed_ms: Math.round((performance.now() - t0) * 1000) / 1000,
      note: typeof out === 'string' ? out.slice(0, 120) : undefined,
    })
  } catch (err: any) {
    const msg = String(err?.message ?? err ?? 'unknown_error')
    const code = String(err?.code ?? '')
    // Outbound network blocks or PG SQL registry errors must propagate loudly
    if (
      msg.includes('w5_outbound_network_blocked') ||
      code === 'w5_outbound_network_blocked' ||
      msg.includes('pg_sql_missing') ||
      code === 'pg_sql_missing' ||
      msg.includes('w5_pg_execution_error')
    ) {
      throw err
    }
    receipts.push({
      phase,
      function: fnName,
      invoked: true,
      status: 'partial',
      elapsed_ms: Math.round((performance.now() - t0) * 1000) / 1000,
      error_type: err instanceof Error ? err.name : 'Error',
      error_code: code || msg.split(/[\s:]/)[0].slice(0, 80),
    })
  }
}

async function runNativeStage(
  bridge: PaperBridge,
  ports: ReturnType<typeof sealedPaperBindings>,
  accountId: number,
  tradeDate: string,
  stage: NativePaperStage,
  twTime: string,
  cron?: string,
): Promise<unknown> {
  const nowMs = phaseClockMs(tradeDate, twTime)
  const observedAt = new Date(nowMs).toISOString()
  const inputId = `${tradeDate}:${stage}`
  let idSeq = 0
  await ports.call('frame_input', { stage, observed_at: observedAt, input_id: inputId, now_ms: nowMs, cron })
  return runNativePaperExecutionFrame(
    {
      ...ports,
      accountId,
      nowMs,
      executionUUID: () =>
        createHash('sha256').update(JSON.stringify([accountId, inputId, ++idSeq])).digest('hex'),
      transaction: async (execute) => {
        await ports.call('frame_begin', {})
        try {
          const res = await execute()
          await ports.drain()
          await ports.call('frame_commit', {})
          return res
        } catch (err) {
          await ports.call('frame_rollback', {})
          throw err
        }
      },
    },
    stage,
    { cron, scheduledAt: observedAt },
  )
}

async function runNetworkProbe(target: 'fetch' | 'tcp' | 'udp'): Promise<never> {
  if (target === 'fetch') {
    await rawLoopbackFetch('https://192.0.2.1/probe')
    throw new Error('probe_unexpectedly_succeeded')
  }
  if (target === 'tcp') {
    const net = await import('node:net')
    await new Promise<void>((resolve, reject) => {
      try {
        const sock = net.connect(443, '192.0.2.1', () => {
          sock.destroy()
          resolve()
        })
        sock.on('error', reject)
      } catch (err) {
        reject(err)
      }
    })
    throw new Error('probe_unexpectedly_succeeded')
  }
  const dgram = await import('node:dgram')
  await new Promise<void>((resolve, reject) => {
    const sock = dgram.createSocket('udp4')
    try {
      sock.send(Buffer.from('x'), 9, '192.0.2.1', (err) => {
        sock.close()
        if (err) reject(err)
        else resolve()
      })
    } catch (err) {
      sock.close()
      reject(err)
    }
  })
  throw new Error('probe_unexpectedly_succeeded')
}

async function main(): Promise<void> {
  const input = await readStdinJson()
  if (input.action === 'default_trading_config') {
    const cfg: any = JSON.parse(JSON.stringify(DEFAULT_TRADING_CONFIG))
    if (cfg.position && cfg.position.maxPositions == null) cfg.position.maxPositions = 5
    if (cfg.exit) {
      if (cfg.exit.swingHardStopPct == null) cfg.exit.swingHardStopPct = -0.06
      if (cfg.exit.swingMaxHoldSessions == null) cfg.exit.swingMaxHoldSessions = 10
    }
    rawStdoutWrite(JSON.stringify({ ok: true, config: cfg }) + '\n')
    process.exit(0)
  }
  if (input.action === 'probe_network') {
    try {
      await runNetworkProbe(input.probe_target || 'fetch')
    } catch (err: any) {
      rawStdoutWrite(
        JSON.stringify({
          ok: false,
          blocked: String(err?.message ?? err).includes('w5_outbound_network_blocked'),
          error_code: String(err?.code ?? ''),
          error: String(err?.message ?? err).slice(0, 200),
        }) + '\n',
      )
      process.exit(2)
    }
  }

  installFrozenGlobalFetch()
  installDeterministicReplayClockAndUuid()

  const tradeDate = input.trade_date
  const accountId = Number(input.account_id || 1)
  const wantedPhases = new Set(
    input.phases && input.phases.length > 0
      ? input.phases
      : ['pre_market', 'intraday', 'post_market', 'strategy_learning'],
  )

  const vars: Record<string, string> = {
    ENVIRONMENT: 'w5-parity-replay',
    MULTI_D1_ACTIVE_DOMAINS: 'core,market,learning,ops,execution,paper,research',
    MULTI_D1_STRICT: 'true',
    ML_CONTROLLER_URL: 'https://w5-frozen-controller.local',
    ML_SERVICE_URL: 'https://w5-frozen-ml.local',
    PAGES_ORIGIN: 'https://w5-frozen-pages.local',
    SHIOAJI_PROXY_URL: 'https://w5-frozen-shioaji.local',
    ...(input.variables || {}),
  }

  const bridge: PaperBridge = (op, payload) => callBridge(op, payload)
  const ports = sealedPaperBindings(bridge, vars)
  const receipts: FlowStepReceipt[] = []

  // Phase 1: pre_market
  if (wantedPhases.has('pre_market')) {
    await runTracked(
      'pre_market',
      'worker/src/lib/cronOrchestrator.ts::runPreMarketWarmup',
      phaseClockMs(tradeDate, '08:05:00'),
      () => runPreMarketWarmup(ports.environment, 'all'),
      receipts,
    )
    await runTracked(
      'pre_market',
      'worker/src/lib/paperSettlementTasks.ts::settlePaperT2',
      phaseClockMs(tradeDate, '08:15:00'),
      () => runNativeStage(bridge, ports, accountId, tradeDate, 'settlement', '08:15:00'),
      receipts,
    )
    await runTracked(
      'pre_market',
      'worker/src/lib/pendingBuyOrchestrator.ts::setupMorningPendingBuys',
      phaseClockMs(tradeDate, '08:30:00'),
      () => runNativeStage(bridge, ports, accountId, tradeDate, 'morning', '08:30:00'),
      receipts,
    )
  }

  // Phase 2: intraday
  if (wantedPhases.has('intraday')) {
    await runTracked(
      'intraday',
      'worker/src/lib/paperEntryTasks.ts::runIntradayCheck',
      phaseClockMs(tradeDate, '10:00:00'),
      () => runNativeStage(bridge, ports, accountId, tradeDate, 'intraday', '10:00:00'),
      receipts,
    )
    await runTracked(
      'intraday',
      'worker/src/lib/paperRescoreTasks.ts::runIntradayRescore',
      phaseClockMs(tradeDate, '11:00:00'),
      () =>
        withPaperExecutionScope(
          {
            ...ports,
            accountId,
            nowMs: phaseClockMs(tradeDate, '11:00:00'),
          },
          () => runIntradayRescore(ports.environment, '*/15 1-5 * * 1-5', tradeDate),
        ),
      receipts,
    )
    await runTracked(
      'intraday',
      'worker/src/lib/paperExitTasks.ts::runEODExit',
      phaseClockMs(tradeDate, '13:20:00'),
      () => runNativeStage(bridge, ports, accountId, tradeDate, 'eod', '13:20:00'),
      receipts,
    )
  }

  // Phase 3: post_market
  if (wantedPhases.has('post_market')) {
    await runTracked(
      'post_market',
      'worker/src/lib/paperIntradayPriceCache.ts::refreshOpenPositionPostClosePriceCache',
      phaseClockMs(tradeDate, '14:00:00'),
      () => runNativeStage(bridge, ports, accountId, tradeDate, 'postclose', '14:00:00'),
      receipts,
    )
    await runTracked(
      'post_market',
      'worker/src/lib/paperWorkerTasks.ts::runDailySnapshot',
      phaseClockMs(tradeDate, '14:20:00'),
      () => runNativeStage(bridge, ports, accountId, tradeDate, 'snapshot', '14:20:00'),
      receipts,
    )
    await runTracked(
      'post_market',
      'worker/src/lib/updateOrchestrator.ts::runMarketCloseRefresh',
      phaseClockMs(tradeDate, '14:35:00'),
      () =>
        withPaperExecutionScope(
          { ...ports, accountId, nowMs: phaseClockMs(tradeDate, '14:35:00') },
          () => runMarketCloseRefresh(ports.environment, true, tradeDate),
        ),
      receipts,
    )
    await runTracked(
      'post_market',
      'worker/src/lib/updateOrchestrator.ts::runDailyUpdate',
      phaseClockMs(tradeDate, '15:10:00'),
      () =>
        withPaperExecutionScope(
          { ...ports, accountId, nowMs: phaseClockMs(tradeDate, '15:10:00') },
          () => runDailyUpdate(ports.environment, true, tradeDate),
        ),
      receipts,
    )
    await runTracked(
      'post_market',
      'worker/src/lib/marketScreener.ts::runBottomUpScreener',
      phaseClockMs(tradeDate, '15:30:00'),
      () => {
        const restEnv = makeRestProxyEnv(ports.environment)
        return withPaperExecutionScope(
          { ...ports, environment: restEnv, accountId, nowMs: phaseClockMs(tradeDate, '15:30:00') },
          () =>
            runBottomUpScreener(restEnv, tradeDate, {
              producerRunId: `w5-screener-${tradeDate}`,
            }),
        )
      },
      receipts,
    )
  }

  // Phase 4: strategy_learning
  if (wantedPhases.has('strategy_learning')) {
    await runTracked(
      'strategy_learning',
      'worker/src/lib/strategyLearning.ts::runStrategyLearningClosure',
      phaseClockMs(tradeDate, '18:30:00'),
      () =>
        withPaperExecutionScope(
          { ...ports, accountId, nowMs: phaseClockMs(tradeDate, '18:30:00') },
          () =>
            runStrategyLearningClosure(ports.databases.learning, tradeDate, {
              identityDb: ports.databases.core,
            }),
        ),
      receipts,
    )
  }

  rawStdoutWrite(
    JSON.stringify({
      ok: true,
      trade_date: tradeDate,
      account_id: accountId,
      steps: receipts,
    }) + '\n',
  )
}

main().catch((err: any) => {
  origConsoleLog // keep referenced
  rawStdoutWrite(
    JSON.stringify({
      ok: false,
      error_type: err instanceof Error ? err.name : 'Error',
      error_code: String(err?.code ?? ''),
      error: String(err?.message ?? err).slice(0, 300),
    }) + '\n',
  )
  process.exit(1)
})
