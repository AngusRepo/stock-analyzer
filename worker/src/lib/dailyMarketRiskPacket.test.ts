import { fixtureQuality, fixtureProvenance } from './riskProtocol.testSupport'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import { createHash } from 'node:crypto'
import { withPaperExecutionScope } from './paperExecutionScope'
import { withSwingExit } from './swingExitConfig.testSupport'
import { withR33LossGuard } from './r33LossGuard.testSupport'
import { buildDailyMarketRiskPacket, riskPacketChecksum } from './dailyMarketRiskPacket'
import { adminConfigCoreRoutes } from '../routes/adminConfigCoreRoutes'
import { DEFAULT_RISK_CONFIG } from './riskConfig'
import { KV_OWNED_PORTFOLIO_FIXTURE } from './riskConfig.testSupport'
import { buildChampionTradingConfig, validateTradingConfig } from './tradingConfig'
// 2026-10-07 canonical inputs and the trading:config / trading:risk_config readback of that day,
// copied from the dynamic-risk P9 audit so the test runs on any machine and on CI.
const fixtures=new URL('../../test-fixtures/daily-market-risk/',import.meta.url)
const raw=JSON.parse(fs.readFileSync(new URL('risk-canonical-inputs.json',fixtures),'utf8'))
const policy=JSON.parse(fs.readFileSync(new URL('policy-source-readback.json',fixtures),'utf8'))
// board#688 Phase 3: the immutable 2026-10-07 historical readback still carries retired circuit.drawdownHalt,
// so validating it unmodified MUST be rejected in Phase 3 before lifting it to the current schema.
assert.ok(
  validateTradingConfig(buildChampionTradingConfig(policy['trading:config'])).some(e => e.includes('circuit.drawdownHalt is retired')),
  'historical 2026-10-07 fixture with circuit.drawdownHalt must be rejected in Phase 3',
)
// The 10/07 readback predates the KV swing exit fields (the ORL exit then kept -8%/20 in code);
// the Worker now requires them in every mode.
policy['trading:config']=withR33LossGuard(withSwingExit(policy['trading:config']))
// The 10/07 readback also predates the #256/#687 KV-owned portfolio fields (board#736/board#688: no program default),
// which prod KV holds since 12/16 with these values.
policy['trading:risk_config']={...policy['trading:risk_config'],portfolio:{...policy['trading:risk_config'].portfolio,...structuredClone(KV_OWNED_PORTFOLIO_FIXTURE)}}
// The 10-07 readback predates policy v2 and Phase 3 owner retirement (NEW-H1f, board#688): lift it to v2 with
// 3-key circuit.positionScales (no lossStreak) and remove retired circuit.drawdownHalt (owned by trading:risk_config).
{const tc=policy['trading:config'],old=tc.l4Distribution.constraints
 tc.l4Distribution={...tc.l4Distribution,policy_schema:'l4-distribution-policy-v2',
  constraints:{risk_aversion:old.risk_aversion,alpha_strength:old.alpha_strength,turnover_penalty:old.turnover_penalty,l2_penalty:old.l2_penalty,
   max_cluster_weight:old.max_cluster_weight,sector_concentration_cap:old.sector_concentration_cap,cluster_edge_threshold:old.cluster_edge_threshold,
   cluster_threshold_quantile:old.cluster_threshold_quantile,covariance_horizon_sessions:old.covariance_horizon_sessions,
   return_history_lookback_sessions:252,cost_objective:'entry_round_trip_v1'},
  opb:{schema_version:'l4-opb-relative-arms-v2',enabled:true,reward_window_observations:60,reward_half_life_observations:20,arms:[{id:'base'}]}}
 delete tc.position.maxPctOfPortfolio
 delete tc.circuit.drawdownHalt
 tc.circuit.positionScales={highVol:.5,severeHighVol:.5,momentumZone:{RED:.3,YELLOW:.7}}}
raw.breadth[0].bull_alignment_pct=60
raw.breadth[0].advance_ratio=.6
const patchedState=JSON.parse(raw.hmm[0].state_json)
patchedState.regime_evidence.hmm_provenance=fixtureProvenance('2026-10-06',fixtureQuality('2026-10-06',raw.market_risk[0].risk_score,raw.market_risk[0].twii_close,raw.market_risk[1].twii_close,raw.market_risk[1].date).checksum,patchedState.computed_at)
const state=JSON.stringify(patchedState)
const history={run_date:'2026-10-06',state_json:state,state_checksum:createHash('sha256').update(state).digest('hex')}
const db=(domain:string)=>({prepare(sql:string){return {bind(){return this},async first(){
 if(sql.includes('market_risk_quality_v1'))return fixtureQuality('2026-10-06',raw.market_risk[0].risk_score,raw.market_risk[0].twii_close,raw.market_risk[1].twii_close,raw.market_risk[1].date)
 if(sql.includes('market_regime_state_history'))return history
 if(sql.includes('market_regime_factor_packets'))return raw.factors[0]
 if(sql.includes('market_breadth'))return raw.breadth[0]
 throw new Error('unexpected_sql:'+sql)
 },async all(){assert.equal(domain,'core');assert(sql.includes('market_risk'));return {results:raw.market_risk}}}}})
const core=db('core'),market=db('market')
const kv:any={get:async(k:string,mode?:string)=>{let value:any=k==='trading:config' ? policy['trading:config'] : k==='trading:risk_config' ? policy['trading:risk_config'] : null;return mode==='json' ? value : value===null ? null : JSON.stringify(value)}}
const env:any={DB:core,CORE_DB:core,MARKET_DB:market,KV:kv,MULTI_D1_ACTIVE_DOMAINS:'core,market',MULTI_D1_STRICT:'true',
 STOCKVISION_AUTH_TOKEN:'local-test-token',CF_VERSION_METADATA:{tag:'0'.repeat(40)}}
const scoped=(execute:()=>Promise<any>)=>withPaperExecutionScope({environment:env,accountId:1,nowMs:Date.parse('2026-10-07T08:00:00+08:00'),
 databases:{core:core as any,market:market as any},fetchFrozen:async()=>{throw new Error('no_network')}},execute)
async function main(){
 const {result:packet}=await scoped(()=>buildDailyMarketRiskPacket(env,'2026-10-07'))
 assert.equal(packet.content.market.status,'ready');assert.equal(packet.content.market.level,'yellow')
 assert.equal(packet.content.constraints.exposure_cap,.68)
 // Wei 12/06: 單檔上限＝maxSingleNamePct/greenTargetExposure × E (yellow E .68 -> .25 / .95 x .68 = .179).
 // The 10/07 readback has no greenTargetExposure; getRiskConfig fills the program default (.95).
 {const rc=policy['trading:risk_config'],single=rc.position.maxSingleNamePct,green=rc.portfolio?.greenTargetExposure??DEFAULT_RISK_CONFIG.portfolio.greenTargetExposure
  assert.equal(single,.25);assert.equal(green,.95)
  assert.ok(Math.abs(packet.content.constraints.name_cap-single/green*.68)<1e-12,String(packet.content.constraints.name_cap))
  assert.equal(packet.content.constraints.name_cap.toFixed(3),'0.179')}
 assert.equal(packet.content.constraints.max_positions,5)
 assert.equal(packet.checksum,await riskPacketChecksum(packet.content))
 assert.deepEqual(JSON.parse(packet.canonical_json),packet.content)
 const noAuth=await adminConfigCoreRoutes.request('http://test/api/admin/risk/daily-packet?trade_date=2026-10-07',{},env)
 assert.equal(noAuth.status,401)
 const {result:response}=await scoped(async()=>await adminConfigCoreRoutes.request('http://test/api/admin/risk/daily-packet?trade_date=2026-10-07',{headers:{Authorization:'Bearer local-test-token'}},env))
 assert.equal(response.status,200)
 assert.equal((await response.json() as any).checksum,packet.checksum)
 const alignment=raw.breadth[0].bull_alignment_pct
 raw.breadth[0].bull_alignment_pct=10
 const {result:weakAlignment}=await scoped(()=>buildDailyMarketRiskPacket(env,'2026-10-07'))
 // Wei 12/06 (單檔上限＝maxSingleNamePct/greenTargetExposure × E): the cap follows the packet's E only; the P4
 // high-vol gauge cut does not shrink it a second time.
 {const weak=weakAlignment.content.constraints
  assert.ok(Math.abs(weak.name_cap-.25/.95*weak.exposure_cap)<1e-12,`name_cap ${weak.name_cap} vs E ${weak.exposure_cap}`)}
 assert.equal(weakAlignment.content.halt_new_buys,false)
 raw.breadth[0].bull_alignment_pct=alignment
 await assert.rejects(()=>scoped(()=>buildDailyMarketRiskPacket(env,'2026-10-06')),/current_decision/)
 console.log('Daily packet: exact Worker owner, live configuration inheritance, checksum, predecision clock, date scope and service auth passed')
}
main().catch(e=>{console.error(e);process.exit(1)})
