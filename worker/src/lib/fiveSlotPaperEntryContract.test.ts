import * as fs from 'fs'
import * as path from 'path'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const source = fs.readFileSync(path.join(process.cwd(), 'src', 'lib', 'paperEntryTasks.ts'), 'utf8')
const valuationSource = fs.readFileSync(path.join(process.cwd(), 'src', 'lib', 'holdingValuation.ts'), 'utf8')

// Wei 2026-11-30: the legacy auto-swap is removed; without l4Distribution a full book only records a skip.
assert(!source.includes('autoSwapPlan') && !source.includes("'auto_swap'") && source.includes("reason: 'l4_distribution_required_for_replacement'"), 'auto-swap replacement must stay removed')
assert(source.includes('formatFiveSlotDecisionWatchPoint'), 'paper entry must persist structured allocator watch points')
assert(source.includes('const allocatorMarketContext = {'), 'paper entry should build a market context for continuous 5-slot exposure sizing')
assert(source.includes('marketContext: allocatorMarketContext'), 'paper entry should pass market context into the 5-slot allocator')
assert(source.includes('computePaperPositionValuation'), 'paper entry allocator NAV must use the shared position valuation helper')
assert(
  source.includes('resolveHoldingValuations(') &&
    valuationSource.includes('batchGetClosingPricesByDomain(env, remainingCandidates, prevTradingDay)') &&
    !source.includes('batchGetLatestPricesByDomain(') &&
    !valuationSource.includes('batchGetLatestPricesByDomain(') &&
    source.includes("reason: 'intraday_nav_marks_missing'") &&
    source.includes('valuation_missing_symbols'),
  'paper entry allocator must share unified holding valuation (live -> intraday_last -> exact previous-session close) and block buys on valuation misses',
)
assert(
  source.includes('safe_buying_power') &&
    source.includes("buying_power_source: 'internal_settlement_ledger'") &&
    source.includes('totalCost > acc.cash'),
  'paper entry must separate NAV sizing from available-cash buying-power hard gates',
)
assert(
  source.includes('nav_slot_floor_budget') &&
    source.includes("sizingMode: 'kelly_cap' | 'risk_parity' | 'l4_sparse_weight' | 'nav_slot_floor'") &&
    source.includes('Math.min(requestedBaseBudget, kellyBudget)') &&
    !source.includes('s12_limited_takeover_reduced_sizing'),
  'paper entry sizing must use NAV slot-floor fusion while preserving a promoted Kelly hard cap',
)
assert(source.includes('allocator_replace_requires_sell_first'), 'paper entry must not buy a sixth slot before replacement sell completes')
assert(!source.includes('weaknessThreshold = 100 / swapThreshold'), 'legacy standalone weakness threshold must not own replacement decisions')
