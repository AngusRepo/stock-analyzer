import { readFileSync } from 'node:fs'

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const botDashboard = readFileSync('src/pages/BotDashboard.tsx', 'utf8')

// Paper never applies the risk-level SL/TP add (Wei 10/30 B), and Card #233 Part A
// removed the retired AdaptiveParamsCard section from BotDashboard entirely.
assert(
  !botDashboard.includes('sl_tp_override') && !botDashboard.includes('高風險 regime 加寬'),
  'BotDashboard must not render sl_tp_override or present the SL/TP add as applied',
)
