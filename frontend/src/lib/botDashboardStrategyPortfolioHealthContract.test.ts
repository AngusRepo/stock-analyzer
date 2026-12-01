import { readFileSync } from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const botDashboard = readFileSync('src/pages/BotDashboard.tsx', 'utf8')
const pipelinePage = readFileSync('src/pages/PipelinePage.tsx', 'utf8')
const strategyLab = readFileSync('src/components/strategy/StrategyLab.tsx', 'utf8')
const strategyHits = readFileSync('src/lib/strategyHits.ts', 'utf8')

// 29770e60 replaced the aggregate L1.25 health badge with L4-executability badges, and
// 53e7474b removed the daily-recommendation fallback from BotDashboard entirely: the
// paper room renders pending buys only. (The Pipeline L1.25 trace was never rendered — StockListDetail had no
// caller — and was removed with the 2026-12-01 v3 flow page; L1 evidence there is the 今日命中 column of the ③ strategy table.)
assert(
  !botDashboard.includes('function FallbackRecommendations') &&
    !botDashboard.includes('recommendationsApi.daily') &&
    !botDashboard.includes('strategy_portfolio_intelligence_health'),
  'BotDashboard must not revive the daily-recommendation fallback or its aggregate L1.25 badge',
)

assert(
  pipelinePage.includes('strategyHitsFromSummary(recData?.strategy_summary') &&
    pipelinePage.includes('<StrategyLabBoard lab={lab} hits={strategyHits} />') &&
    pipelinePage.includes("canonical: recData?.strategy_summary?.raw_matrix_status === 'canonical_v4'") &&
    strategyHits.includes("if (!state.canonical || summary?.raw_matrix_status !== 'canonical_v4') return { kind: 'unknown' }") &&
    strategyLab.includes('命中檔數未知（不是 0）'),
  'Pipeline strategy usage must show which strategies fed L1 and distinguish a missing matrix from zero hits',
)
