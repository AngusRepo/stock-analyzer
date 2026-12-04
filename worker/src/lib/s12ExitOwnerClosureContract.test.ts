import assert from 'node:assert/strict'
import fs from 'node:fs'

const policy = fs.readFileSync('src/lib/paperExitPolicy.ts', 'utf8')
const tasks = fs.readFileSync('src/lib/paperExitTasks.ts', 'utf8')
const migration = fs.readFileSync('domain-migrations/learning/0031_s12_profit_continuation_serving_owner.sql', 'utf8')

assert(!policy.includes('getExitMultiplier('), 'retired hand-written regime multipliers must not affect paper exits')
assert(policy.includes('void ex.dynamicExitPriorityEnabled'), 'legacy flag must remain explicitly inert')
assert(!tasks.includes('logRegimeShadow'), 'retired regime multiplier telemetry must have no paper-exit consumer')
assert(!tasks.includes("databaseForTable(env, 'exit_shadow_log')"), 'retired exit shadow table must not receive runtime writes')
assert(!fs.existsSync('src/lib/s12ProfitContinuationPolicy.ts'), 'the retired S12 profit-continuation owner has no runtime module')
assert(!/s12ProfitContinuation|s12IntradayStructure|twEquityExitFusion|s12_exit_policy/.test(tasks),
  'paper exits no longer read the retired S12 position owner, exit fusion or profit-continuation policy')
assert.match(migration, /CREATE TABLE IF NOT EXISTS s12_exit_policy_head_v1/)
assert.match(migration, /real_order_effect INTEGER NOT NULL DEFAULT 0 CHECK\(real_order_effect = 0\)/)

console.log('S12 exit owner closure contract tests passed')
