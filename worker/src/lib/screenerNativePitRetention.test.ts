import assert from 'node:assert/strict'
import { selectScreenerFunnelItemsForPersistence } from './marketScreener'
const rows = (stage: string, count: number) => Array.from({length: count}, (_, i) => ({symbol: `${stage}-${i}`, stage, decision:'pass', reasonCode:'test'} as any))
const seed=rows('l1_candidate_seed_after_overlay', 1500)
const scoring=rows('scoring', 2000)
const queue=rows('l15_ml_slate_queue', 2000)
const result=selectScreenerFunnelItemsForPersistence([...rows('universe', 3000),...scoring,...seed,...queue])
assert.equal(result.length, 8500)
assert.equal(result.filter(r=>r.stage==='scoring').length, 2000)
assert.equal(result.filter(r=>r.stage==='l1_candidate_seed_after_overlay').length,1500)
// FUNNEL-BACKFILL-16191 (1b): universe is exempt from the soft cap.
assert.equal(result.filter(r=>r.stage==='universe').length,3000)
assert.equal(selectScreenerFunnelItemsForPersistence([...rows('universe',6000),...scoring]).length,8000)

// Large-evidence non-critical stages keep exactly the allowance they had before 1b:
// MAX - seed - critical - universe, never the slots universe used to lose to truncation.
const breadth=rows('layer1_strategy_breadth_gate', 4000)
const finalSeed=rows('final_selection', 40)
const mixed=selectScreenerFunnelItemsForPersistence([...rows('universe', 1960),...scoring,...breadth,...finalSeed])
assert.equal(mixed.filter(r=>r.stage==='universe').length, 1960)
assert.equal(mixed.filter(r=>r.stage==='final_selection').length, 40)
assert.equal(mixed.filter(r=>r.stage==='layer1_strategy_breadth_gate').length, 5000-40-2000-1960)
assert.equal(mixed.length, 5000)
// When universe alone exhausts the budget, the other non-critical stages get nothing (as before).
const exhausted=selectScreenerFunnelItemsForPersistence([...rows('universe', 2500),...scoring,...queue,...breadth])
assert.equal(exhausted.filter(r=>r.stage==='universe').length, 2500)
assert.equal(exhausted.filter(r=>r.stage==='layer1_strategy_breadth_gate').length, 0)
assert.equal(exhausted.length, 6500)
// Persistence order is unchanged: seed, native PIT critical, universe, then capped audit stages.
const order=selectScreenerFunnelItemsForPersistence([...rows('universe', 2),...rows('layer1_strategy_breadth_gate', 2),...rows('scoring', 1),...rows('final_selection', 1)]).map(r=>r.stage)
assert.deepEqual(order, ['final_selection','scoring','universe','universe','layer1_strategy_breadth_gate','layer1_strategy_breadth_gate'])
console.log('native PIT retention beyond soft cap: PASS')
