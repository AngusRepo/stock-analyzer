import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { checkP7Streak } from './riskChecks/p7Streak'
import { P7_ARTIFACT_A, seedP7Cohort } from './p7R33Fixture.testSupport'
import { checkP5Losses,evaluateBoundedLosses, type P5LossGuardPolicy } from './riskChecks/p5Losses'
import { DEFAULT_TRADING_CONFIG } from './tradingConfig'
import { checkCanonicalMarketRestriction } from './riskChecks/canonicalMarketRestriction'
import { checkP3MarketRisk } from './riskChecks/p3MarketRisk'
import { checkP4Breadth } from './riskChecks/p4Breadth'
import { sellReceiptExitCategory } from './paperExitAttribution'
const deps={defaults:{halt:false,maxPositionPct:.08,buyConfThreshold:.6,sellConfThreshold:.65},effectiveBuy:.6,effectiveSell:.65}
test('P5 recognizes explicit legacy stop codes without treating L4 losses or unknown reasons as stops',()=>{
  assert.equal(sellReceiptExitCategory({reason:'[intraday] swing_hard_stop_8 (mkt=30.3, -1 tick fill)'}),'hard_stop')
  assert.equal(sellReceiptExitCategory({reason:'[intraday] swing_daily_orl (mkt=120, -1 tick fill)'}),'structural_stop')
  assert.equal(sellReceiptExitCategory({reason:'[intraday] [L4Target] plan=abc;target=0 (mkt=471.5, -1 tick fill)'}),'model_rotation')
  assert.equal(sellReceiptExitCategory({reason:'unknown',realized_pnl:-5000}),'unknown')
  assert.equal(sellReceiptExitCategory({reason:'swing_hard_stop_8_extra'}),'unknown')
  assert.equal(sellReceiptExitCategory({reason:'swing_hard_stop_8',exit_category:'model_rotation'}),'model_rotation')
  const policy:P5LossGuardPolicy={lookbackSessions:5,releaseAfterSessions:2,channel:'stopouts',minimumLossValue:0,minimumClosedTrades:3,maximumClosedTrades:5,scale:.5}
  const rows=['swing_hard_stop_8','swing_daily_orl','s12_position_structural_stop_full_exit','[L4Target] plan=x;target=0']
    .map((reason,i)=>({symbol:String(i),created_at:'2026-10-14 01:00:00',note:JSON.stringify({reason,
      entry_date:'2026-10-01',realized_pnl:-10})}))
  const result=evaluateBoundedLosses(rows,[],['2026-10-14'],policy)
  assert.equal(result.losses,3);assert.equal(result.total,3);assert.equal(result.triggered,true)
})
test('P7 ignores other model families, future labels and overlapping label windows',async()=>{
  const f=l4NativeFixture();f.ports.nowMs=Date.parse('2026-10-14T10:00:00+08:00')
  try {
    f.sqls.learning.prepare("CREATE TABLE active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)").run()
    f.sqls.learning.prepare("INSERT INTO active8_ensemble_pointer_v1 VALUES(1,?,'cohort','checksum','base')").run(P7_ARTIFACT_A)
    const add=(date:string,end:string)=>seedP7Cohort(f.sqls.learning,{date,end,excess:-.01})
    add('2026-10-01','2026-10-09');add('2026-10-02','2026-10-12');add('2026-10-05','2026-10-13')
    add('2026-10-06','2026-10-15') // label not known yet
    // Five matured cohorts of another family (active8 rows) never count.
    for(const [date,end] of [['2026-08-03','2026-08-07'],['2026-08-10','2026-08-14'],['2026-08-17','2026-08-21'],['2026-08-24','2026-08-28'],['2026-08-31','2026-09-04']]) {
      seedP7Cohort(f.sqls.learning,{date,end,excess:-.01})
      f.sqls.learning.prepare(`UPDATE predictions SET forecast_data=json_set(forecast_data,'$.ensemble_v2.semantic_version','active8-equal-weight') WHERE prediction_date=?`).run(date)
    }
    const check=()=>withPaperExecutionScope(f.ports,()=>checkP7Streak(f.env.LEARNING_DB,DEFAULT_TRADING_CONFIG,deps,f.env.KV))
    const one=(await check()).result!
    assert.equal(one.maxPositionPct,.08)
    assert.match(one.evidenceNotes![0],/^p7_cohorts_insufficient n=1\/5 latest=2026-10-05 /)
    for(const [date,end] of [['2026-09-01','2026-09-07'],['2026-09-08','2026-09-14'],['2026-09-15','2026-09-21'],['2026-09-22','2026-09-28']])add(date,end)
    const fired=(await check()).result!
    assert.ok(Math.abs(fired.maxPositionPct-.024)<1e-12,String(fired.maxPositionPct))
    assert.match(fired.evidenceNotes![0],/^p7_cohorts negative=5\/5 min=4 dates=2026-10-05,2026-09-22,2026-09-15,2026-09-08,2026-09-01 /)
  } finally {f.close()}
})
test('P5 groups partial exits, separates rotation from stops and expires by sessions',()=>{
  const policy:P5LossGuardPolicy={lookbackSessions:5,releaseAfterSessions:2,channel:'stopouts',minimumLossValue:0,minimumClosedTrades:3,maximumClosedTrades:5,scale:.5}
  const sessions=['2026-10-14','2026-10-13','2026-10-12','2026-10-09','2026-10-08']
  const sell=(symbol:string,date:string,category='hard_stop')=>({symbol,created_at:date+' 03:00:00',price:10,shares:1,
    note:JSON.stringify({entry_date:'2026-10-01',realized_pnl:-10,exit_category:category})})
  const partials=[sell('2327',sessions[0]),sell('2327',sessions[0]),sell('3374',sessions[0],'model_rotation')]
  assert.equal(evaluateBoundedLosses(partials,[],sessions,policy).triggered,false)
  const three=[...partials,sell('2308',sessions[0]),sell('2337',sessions[0])]
  assert.equal(evaluateBoundedLosses(three,[],sessions,policy).triggered,true)
  assert.equal(evaluateBoundedLosses(three,[{symbol:'2327',entry_date:'2026-10-01'}],sessions,policy).triggered,false)
  assert.equal(evaluateBoundedLosses(['A','B','C'].map(s=>sell(s,sessions[2])),[],sessions,policy).triggered,false)
  const all=evaluateBoundedLosses(three,[],sessions,{...policy,channel:'net_pnl'})
  assert.equal(all.losses,4);assert.equal(all.netPnl,-50)
  const gain=sell('GAIN',sessions[0],'model_rotation');gain.note=JSON.stringify({entry_date:'2026-10-01',realized_pnl:100,exit_category:'model_rotation'})
  assert.equal(evaluateBoundedLosses([...three,gain],[],sessions,{...policy,channel:'net_pnl'}).triggered,false)
  const earlierGain=sell('2327','2026-10-07')
  earlierGain.note=JSON.stringify({entry_date:'2026-10-01',realized_pnl:100,exit_category:'model_rotation'})
  assert.equal(evaluateBoundedLosses([...three,earlierGain],[],sessions,policy).losses,2,
    'a trade closed inside the window includes earlier partial-sale gains')
})
test('P5 database window reads all partial proceeds of each recently closed position',async()=>{
  const f=l4NativeFixture();f.ports.nowMs=Date.parse('2026-10-14T10:00:00+08:00')
  try {
    const add=(symbol:string,day:string,pnl:number)=>f.sqls.paper.prepare(`INSERT INTO paper_orders
      (account_id,symbol,side,shares,price,total_cost,note,created_at) VALUES(1,?,'sell',1,10,10,?,?)`)
      .run(symbol,JSON.stringify({entry_date:'2026-10-01',realized_pnl:pnl,exit_category:'hard_stop'}),day+' 01:00:00')
    add('A','2026-10-07',100)
    for(const s of ['A','B','C'])add(s,'2026-10-14',-10)
    const window={sessions:['2026-10-14','2026-10-13','2026-10-12'],policy:{lookbackSessions:3,releaseAfterSessions:2,
      channel:'stopouts' as const,minimumLossValue:0,minimumClosedTrades:3,maximumClosedTrades:5,scale:.5}}
    assert.equal((await withPaperExecutionScope(f.ports,()=>checkP5Losses(f.env.PAPER_DB,deps,window))).result,null)
    add('D','2026-10-14',-10)
    assert.equal((await withPaperExecutionScope(f.ports,()=>checkP5Losses(f.env.PAPER_DB,deps,window))).result?.maxPositionPct,.04)
  } finally {f.close()}
})

test('one market owner preserves old P3/P4 minima and hard halts without multiplication',async()=>{
  const greenHealthyBreadth:any={status:'ready',level:'green',targetExposureCap:.95,deRiskExistingPositions:false,reasons:['test'],
    blockers:[],breadthLevel:null,advanceRatio:.6,bullAlignmentRatio:.1}
  const [ga,gb,gmerged]=await Promise.all([checkP3MarketRisk(greenHealthyBreadth,DEFAULT_TRADING_CONFIG,deps),
    checkP4Breadth(greenHealthyBreadth,DEFAULT_TRADING_CONFIG,deps),checkCanonicalMarketRestriction(greenHealthyBreadth,DEFAULT_TRADING_CONFIG,deps)])
  assert.equal(ga,null);assert.equal(gb,null);assert.equal(gmerged,null)
  for(const [level,breadthLevel] of [['green','orange'],['orange','orange'],['red','red'],['black','black']] as const) {
    const context:any={status:'ready',level,targetExposureCap:.45,deRiskExistingPositions:true,reasons:['test'],
      blockers:[],breadthLevel,advanceRatio:.1,bullAlignmentRatio:.1}
    const [a,b,merged]=await Promise.all([checkP3MarketRisk(context,DEFAULT_TRADING_CONFIG,deps),
      checkP4Breadth(context,DEFAULT_TRADING_CONFIG,deps),checkCanonicalMarketRestriction(context,DEFAULT_TRADING_CONFIG,deps)])
    assert.equal(merged?.maxPositionPct,Math.min(a?.maxPositionPct ?? .08,b?.maxPositionPct ?? .08))
    assert.equal(merged?.halt,Boolean(a?.halt||b?.halt))
    assert.equal(merged?.marketRestrictionEvidence.aggregation,'minimum_not_product')
  }
})
