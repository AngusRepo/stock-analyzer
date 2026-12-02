import { readFileSync } from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const paperEntryTasks = readFileSync('src/lib/paperEntryTasks.ts', 'utf8')
const paperExecutionEvents = readFileSync('src/lib/paperExecutionEvents.ts', 'utf8')

assert(paperEntryTasks.includes('buildIntradayTechnicalSnapshot'), 'intraday execution should build dynamic technical snapshots')
assert(paperEntryTasks.includes('resolveIntradayTechnicalDecision'), 'intraday execution should turn snapshots into pre-trade technical decisions')
assert(paperEntryTasks.includes('effectiveTechnicalDecision'), 'pre-trade policy should consume the effective technical owner')
assert(!/S12_INTRADAY_(ASSIST_ENABLED|GATE_MODE|PRIMARY_OWNER_ENABLED|MAX_CHASE_PCT_CAP)|s12IntradayStructure|twEquityExitFusion/.test(paperEntryTasks),
  'the retired S12 entry sidecar, assist overlay and primary owner have no runtime path in paper entry')
assert(paperEntryTasks.includes('effectiveInitialStop') && paperEntryTasks.includes('effectiveTp1Price') && paperEntryTasks.includes('effectiveTp2Price'), 'paper positions should persist effective stop and TP inputs')
assert(paperEntryTasks.includes('canonical_trade_lifecycle'), 'paper order notes should persist canonical trade lifecycle for UI and audits')
assert(paperEntryTasks.includes("'intraday_technical_decision'"), 'intraday execution should persist active technical decision events')
assert(paperEntryTasks.includes('INTRADAY_DYNAMIC_TECHNICAL_GUARD_ENABLED'), 'dynamic technical guard must be feature flagged')
assert(paperEntryTasks.includes('enabledFlag(env.INTRADAY_DYNAMIC_TECHNICAL_GUARD_ENABLED, true)'), 'dynamic technical guard should default on unless explicitly disabled')
assert(paperExecutionEvents.includes("'intraday_technical_decision'"), 'paper execution event contract should allow intraday technical decision events')
