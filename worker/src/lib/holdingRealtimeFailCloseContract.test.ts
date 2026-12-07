import * as fs from 'fs'

export {}

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const exitTasks = fs.readFileSync('src/lib/paperExitTasks.ts', 'utf8')
const entryTasks=fs.readFileSync('src/lib/paperEntryTasks.ts','utf8')
const paperRoute = fs.readFileSync('src/routes/paper.ts', 'utf8')

assert(
  exitTasks.includes("reason: 'holding_authoritative_market_data_unavailable'"),
  'holding defense must persist a diagnostic event when authoritative broker market data is missing',
)
assert(
  exitTasks.includes("return {status:'partial',positions:positions.length,quoted:0"),
  'all-position quote failure must return partial coverage',
)
// PAPER-EXEC-FILL-GAP E4: one owner for holdings without a live quote. The AUD-20 valuation marks them at the previous
// session's exact close and blocks new exposure only when a holding has neither mark; no tick-wide pre-gate.
assert(
  !entryTasks.includes("const reason = 'holding_risk_evidence_unavailable'") &&
    entryTasks.includes("reason: 'intraday_nav_marks_missing'"),
  'a holding with no live quote and no previous close blocks new exposure through the AUD-20 valuation only',
)
assert(
  exitTasks.includes('partial holding quote coverage: missing=') &&
    exitTasks.includes("status: missingQuotePositions.length > 0 ? 'partial' : 'ok'"),
  'partial holding quote coverage must remain observable without failing covered positions',
)
assert(
  exitTasks.includes('contract_bypass_allowed: false'),
  'holding defense must prohibit contract or stale-source bypass',
)
assert(
  !exitTasks.includes("console.log('[Intraday] no intraday prices available')\n    return"),
  'holding quote failure must not use the legacy silent return',
)
assert(
  paperRoute.includes("'realtime_unavailable_eod_reference'"),
  'positions API must not present EOD fallback as a normal realtime price during market hours',
)
assert(
  paperRoute.includes("'intraday_stale'") &&
    paperRoute.includes("intradayQuoteFresh ? 'fresh' as const : 'stale' as const"),
  'positions API must separate fresh execution quotes from timestamped stale display prices',
)
