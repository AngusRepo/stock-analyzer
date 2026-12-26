import * as fs from 'node:fs'

export {}

function assert(condition: unknown, message: string): void {
  if (!condition) throw new Error(message)
}

const taskMap = fs.readFileSync('src/lib/adminTriggerWorkerDomainTasks.ts', 'utf8')
const triggerRoute = fs.readFileSync('src/routes/adminTriggerRoutes.ts', 'utf8')
const adaptiveEngine = fs.readFileSync('src/lib/adaptiveEngine.ts', 'utf8')

// Retired meta-learning shadow & replay triggers (Wei 12/21 + 12/22 AQ, board#830) must stay absent.
for (const retiredTask of [
  "'neural-ucb-shadow'",
  "'neural-ts-shadow'",
  "'neucb-shadow'",
  "'adaptive-meta-policy-replay'",
  "'linucb-multiplier-replay'",
]) {
  assert(!taskMap.includes(retiredTask), `retired trigger ${retiredTask} must be removed from task map`)
  assert(!triggerRoute.includes(retiredTask), `retired trigger ${retiredTask} must be removed from trigger route`)
}

assert(taskMap.includes("'linucb-reward-ledger'"), 'LinUCB reward ledger refresh must remain triggerable')
assert(adaptiveEngine.includes('refreshLinUcbRewardLedger'), 'adaptive update must refresh LinUCB reward ledger evidence')
assert(adaptiveEngine.includes('runLinUcbRewardLedgerRefresh'), 'LinUCB reward ledger must have a standalone closed-loop task')
assert(adaptiveEngine.includes('meta-context-v2'), 'adaptive bandit context must expose expanded meta-context version')
assert(adaptiveEngine.includes('linucb_reward_ledger'), 'adaptive params must include LinUCB reward ledger status')
assert(adaptiveEngine.includes('params.model_allocator = current.model_allocator'), 'daily adaptive refresh must preserve the Meta-owned serving policy')
