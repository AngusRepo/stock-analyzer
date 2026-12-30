import { fixtureQuality, fixtureProvenance } from './riskProtocol.testSupport'
import fs from 'node:fs'
import { DatabaseSync } from 'node:sqlite'
import { buildChampionTradingConfig } from './tradingConfig'
import { withSwingExit } from './swingExitConfig.testSupport'
import { withR33LossGuard } from './r33LossGuard.testSupport'
// Policy v1 is retired in the Worker (NEW-H1f): a private-research placeholder policy is v2, with the
// circuit scales v2 requires and no position.maxPctOfPortfolio (risk_config owns the single-name cap).
export function useV2PrivatePolicy(cfg:any, artifact:any) {
  cfg.l4Distribution={policy_schema:'l4-distribution-policy-v2',scope:'private_research',artifact,
    constraints:{risk_aversion:2,alpha_strength:1,turnover_penalty:0,l2_penalty:0,return_history_lookback_sessions:252,cost_objective:'entry_round_trip_v1'},
    opb:{schema_version:'l4-opb-relative-arms-v2',enabled:false,reward_window_observations:60,reward_half_life_observations:20,arms:[{id:'base'}]}}
  cfg.circuit={...cfg.circuit,positionScales:{highVol:.5,severeHighVol:.5,momentumZone:{RED:.3,YELLOW:.7}}}
  delete cfg.position.maxPctOfPortfolio
}
export function l4NativeFixture() {
  let clockPorts:{nowMs:number}={nowMs:Date.parse('2026-09-14T00:00:00Z')}
  const frozenSql=(query:string)=>{const time=new Date(clockPorts.nowMs).toISOString();return query
    .replace(/\bCURRENT_TIMESTAMP\b/gi,`datetime('${time}')`)
    .replace(/(['"])now\1/gi,`'${time}'`)}
  const domains=['core','market','paper','learning','execution','ops']
  const sqls:Record<string,DatabaseSync>={},dbs:Record<string,any>={}
  for(const domain of domains) {
    const sql=sqls[domain]=new DatabaseSync(':memory:')
    const dir=new URL(`../../domain-migrations/${domain}/`,import.meta.url)
    for(const file of fs.readdirSync(dir).filter(f=>f.startsWith('0001_') || f==='0002_runtime_owned_tables.sql' || domain==='core' && ['0007_stock_listing_source.sql','0008_market_risk_quality.sql','0009_market_risk_stress_v2.sql'].includes(f) || domain==='ops' && f==='0005_ops_artifact_compute_cost_runtime.sql' || domain==='market' && ['0004_legacy_schema_alignment.sql','0005_market_regime_state_history.sql','0010_market_regime_state_revisions.sql','0015_momentum_pool_definition.sql'].includes(f) || domain==='paper' && ['0004_corporate_action_accounting.sql','0005_l4_distribution.sql','0006_p5_rearm.sql','0011_second_breakout.sql','0009_atr_once.sql','0010_intraday_nav_risk.sql','0013_or_range.sql','0016_premarket_serving_authority.sql','0017_paper_order_sizing.sql'].includes(f)).sort()) sql.exec(fs.readFileSync(new URL(file,dir),'utf8'))
    const statement=(query:string,args:any[]=[]):any=>({bind:(...values:any[])=>statement(query,values),
      first:async()=>sql.prepare(frozenSql(query)).get(...args) ?? null,all:async()=>({success:true,results:sql.prepare(frozenSql(query)).all(...args)}),
      run:async()=>{const result=sql.prepare(frozenSql(query)).run(...args);return {success:true,meta:{changes:Number(result.changes)}}}})
    dbs[domain]={prepare:statement,batch:async(statements:any[])=>{sql.exec('SAVEPOINT fixture_batch');try {const rows=[];for(const s of statements)rows.push(await s.run());sql.exec('RELEASE fixture_batch');return rows} catch(error) {sql.exec('ROLLBACK TO fixture_batch; RELEASE fixture_batch');throw error}}}
  }
  const cfg=withR33LossGuard(withSwingExit(buildChampionTradingConfig({position:{maxPositions:5}})))
  const kvs=new Map([
    ['trading:config',JSON.stringify(cfg)],
    ['db:routing:v1:execution',JSON.stringify({mode:'d1_only'})],
    ['db:routing:v1:research',JSON.stringify({mode:'d1_only'})],
  ])
  const kv:any={get:async(k:string,type?:string)=>{const v=kvs.get(k) ?? null;return type==='json' && v!==null?JSON.parse(v):v},put:async(k:string,v:string)=>{kvs.set(k,v)},delete:async(k:string)=>{kvs.delete(k)},list:async(opts?:{prefix?:string})=>({keys:[...kvs.keys()].filter(k=>!opts?.prefix||k.startsWith(opts.prefix)).map(name=>({name})),list_complete:true})}
  const env:any={DB:dbs.core,KV:kv,MULTI_D1_ACTIVE_DOMAINS:domains.join(','),MULTI_D1_STRICT:'true'}
  const artifacts=new Map<string,string>()
  env.ARTIFACTS={put:async(key:string,body:string)=>{artifacts.set(key,body)},get:async(key:string)=>artifacts.has(key)?{text:async()=>artifacts.get(key)}:null}
  for(const domain of domains)env[domain.toUpperCase()+'_DB']=dbs[domain]
  sqls.ops.exec("INSERT INTO pipeline_stage_runs(business_date,stage,canonical_run_id,status) VALUES('2026-09-11','pipeline_execution','fixture-2026-09-11','success'),('2026-09-14','pipeline_execution','fixture-2026-09-14','success')")
  sqls.paper.exec("INSERT INTO paper_accounts(id,cash,initial_cash) VALUES(1,1000000,1000000)")
  const ports:any={environment:env,accountId:1,nowMs:Date.parse('2026-09-14T00:00:00Z'),databases:dbs,
    sleep:async()=>{},
    fetchFrozen:async()=>{throw new Error('unexpected_network_in_account_capture')},transaction:async(fn:()=>Promise<any>)=>fn()}
  clockPorts=ports
  const seedRiskQuality=(date:string,score=10)=>{
    const q=fixtureQuality(date,score)
    sqls.core.prepare('INSERT OR REPLACE INTO market_risk_quality_v1(date,schema_version,status,known_score,upper_score,json,checksum,updated_at) VALUES(?,?,?,?,?,?,?,?)')
      .run(date,q.schema_version,q.status,score,score,q.json,q.checksum,date+'T14:00:00Z')
    sqls.market.prepare(`INSERT OR IGNORE INTO screener_momentum_snapshots(date,candidate_count,pct_oversold,percentile_rank,zone,pool_definition) VALUES(?,600,0.1,0.5,'GREEN','screener-v2.final-candidates.v1')`)
      .run(date)
    const state=JSON.parse(kvs.get('market_regime_state')!)
    state.regime_evidence.hmm_provenance=fixtureProvenance(date)
    kvs.set('market_regime_state',JSON.stringify(state))
  }
  return {sqls,env,ports,cfg,kvs,artifacts,seedRiskQuality,close:()=>Object.values(sqls).forEach(s=>s.close())}
}
