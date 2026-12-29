import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { checkP5Losses, p5WindowSessions } from './riskChecks/p5Losses'
import { runPortfolioChecks } from './riskChain'
import { riskNameCap } from './riskPositionSizing'
import { checkP9IntradayDrawdown, mergeIntradayPortfolioRisk } from './intradayPortfolioRisk'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'
import { DEFAULT_ADAPTIVE_PARAMS } from './adaptiveConfig'
import { buildMarketRegimeState } from './marketRegimeState'
import { withPaperExecutionScope } from './paperExecutionScope'
import type { CircuitBreakerState } from './riskTypes'
import { R33_LOSS_GUARD } from './r33LossGuard.testSupport'

const deps = {
  defaults: { halt: false, maxPositionPct: .08, buyConfThreshold: .6, sellConfThreshold: .65 },
  effectiveBuy: .6, effectiveSell: .65,
}
let sellSeq = 0
function sell(f: ReturnType<typeof l4NativeFixture>, pnl: number) {
  sellSeq += 1
  const symbol = String(2300 + sellSeq)
  f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
    VALUES(1,?,'sell',1,20,20,?,'2026-09-11 05:00:00')`).run(
    symbol,
    JSON.stringify({ realized_pnl: pnl, exit_category: 'hard_stop', entry_date: '2026-08-03' }),
  )
}
async function p5Window(f: ReturnType<typeof l4NativeFixture>) {
  const policy = structuredClone(R33_LOSS_GUARD)
  const sessions = await p5WindowSessions(f.env.CORE_DB, f.env.KV, policy, f.ports.nowMs)
  return { policy, sessions }
}
function seedRisk(f: ReturnType<typeof l4NativeFixture>) {
  f.sqls.learning.exec('CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1(singleton_id INTEGER PRIMARY KEY,artifact_id TEXT,cohort_id TEXT,payload_checksum TEXT,base_artifact_set_checksum TEXT)')
  f.kvs.set('trading:risk_config', JSON.stringify(RISK_CONFIG_FIXTURE))
  f.kvs.set('ml:adaptive_params', JSON.stringify({...DEFAULT_ADAPTIVE_PARAMS,
    recent_accuracy_30d:.6, computed_at:'2026-09-11T14:40:00+08:00', provenance:{...DEFAULT_ADAPTIVE_PARAMS.provenance,source:'ml-controller',fallback:false}}))
  f.sqls.core.exec("INSERT INTO market_risk(date,twii_close,risk_score,risk_level) VALUES('2026-09-11',30000,10,'green'),('2026-09-10',30000,10,'green')")
  f.sqls.market.exec("INSERT INTO market_breadth(date,advance_ratio,bull_alignment_pct) VALUES('2026-09-11',.6,60)")
  f.sqls.market.exec("INSERT INTO market_regime_factor_packets(date,schema_version,score,level,factor_json,contribution_json,source_json,freshness_json,missing_reason_json,lineage_json,generated_at) VALUES('2026-09-11','market-regime-factor-packet-v1',10,'green','[]','{}','{}','{}','{}','{}','2026-09-11T14:00:00Z')")
  f.kvs.set('market_regime_state', JSON.stringify(buildMarketRegimeState({label:'bull_market',runDate:'2026-09-11',computedAt:'2026-09-11T14:00:00Z'})))
  f.seedRiskQuality('2026-09-11')
}
const chain = (f: ReturnType<typeof l4NativeFixture>) => withPaperExecutionScope(f.ports, () =>
  runPortfolioChecks({paper:f.env.PAPER_DB,core:f.env.CORE_DB,market:f.env.MARKET_DB,learning:f.env.LEARNING_DB}, f.cfg, f.env.KV, deps))

test('formal default excludes the observed L4 rotation loss without resetting the ledger',async()=>{
  const f=l4NativeFixture()
  try {
    const win=await p5Window(f)
    for(const [symbol,pnl,reason] of [['6994',-2884,'swing_hard_stop_8'],['3004',-93,'swing_daily_orl'],
      ['3374',-1852,'[L4Target] plan=sealed;target=0']] as const) {
      f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
        VALUES(1,?,'sell',1,20,20,?,'2026-09-11 05:00:00')`).run(symbol,JSON.stringify({realized_pnl:pnl,reason:'[intraday] '+reason,entry_date:'2026-08-03'}))
    }
    const before=f.sqls.paper.prepare('SELECT * FROM paper_orders').all()
    assert.equal((await withPaperExecutionScope(f.ports,()=>checkP5Losses(f.env.PAPER_DB,deps,win,null))).result,null)
    const {previewP5Recovery}=await import('./p5Recovery')
    const preview=await previewP5Recovery(f.env.PAPER_DB,1,f.cfg.circuit,win)
    assert.equal(preview.p5_triggered,false);assert.equal(preview.summary.losses,2)
    assert.equal(preview.policy,'circuit.lossGuard')
    sell(f,-100)
    assert.equal((await withPaperExecutionScope(f.ports,()=>checkP5Losses(f.env.PAPER_DB,deps,win,null))).result?.maxPositionPct,.04)
    assert.deepEqual(f.sqls.paper.prepare('SELECT * FROM paper_orders ORDER BY id LIMIT 3').all(),before)
    assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_p5_rearms_v1').get()?.n,0)
  } finally {f.close()}
})

test('two losses do not scale; three nonconsecutive losses in five sells scale without halting', async () => {
  const f = l4NativeFixture()
  try {
    const win = await p5Window(f)
    sell(f,-1);sell(f,100);sell(f,-1);sell(f,100)
    assert.equal((await withPaperExecutionScope(f.ports,()=>checkP5Losses(f.env.PAPER_DB,deps,win,null))).result,null)
    sell(f,-1)
    const decision=(await withPaperExecutionScope(f.ports,()=>checkP5Losses(f.env.PAPER_DB,deps,win,null))).result
    assert.equal(decision?.halt,false)
    assert.equal(decision?.maxPositionPct,.04)
    assert.equal(decision?.buyConfThreshold,.6)
    assert.match(decision?.reason ?? '',/scale=0\.5/)
  } finally {f.close()}
})

test('empty account with today\'s three loss amounts keeps a nonzero buy cap without rearm or ledger writes', async () => {
  const f=l4NativeFixture()
  try {
    seedRisk(f)
    for(const pnl of [-2884,-93,-1852])sell(f,pnl)
    const before=f.sqls.paper.prepare('SELECT * FROM paper_orders').all()
    assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_positions').get()?.n,0)
    for(let i=0;i<3;i++) {
      const {result}=await chain(f)
      assert.equal(result.halt,false)
      assert.deepEqual(result.haltReasons,[])
      assert.ok(result.triggeredLayers.includes('P5'))
      assert.equal(result.maxPositionPct,.04,'polling must not compound the sizing reduction')
      // Merge A: P5 scales the total exposure E. Wei 12/06: the single-name cap is a fixed share of E, so P5 reaches it
      // only through E (green E .95 x .5 -> maxSingleNamePct x .5).
      assert.equal(result.exposureInputs?.P5,.5)
      assert.equal(result.targetExposurePct,(result.marketTargetExposurePct as number)*.5)
      const green=RISK_CONFIG_FIXTURE.portfolio.greenTargetExposure,single=RISK_CONFIG_FIXTURE.position.maxSingleNamePct
      assert.ok(Math.abs(riskNameCap({configuredSingleNameCap:single,greenTargetExposure:green,
        totalExposure:result.targetExposurePct,halt:result.halt})-Math.min(single,single/green*(result.targetExposurePct as number)))<1e-12)
    }
    assert.deepEqual(f.sqls.paper.prepare('SELECT * FROM paper_orders').all(),before)
    assert.equal(f.sqls.paper.prepare('SELECT COUNT(*) n FROM paper_p5_rearms_v1').get()?.n,0)
  } finally {f.close()}
})

for(const hardGate of ['P1','P8','P9','S1','missing_market_evidence'])test(`P5 scaling cannot override ${hardGate}`,async()=>{
  const f=l4NativeFixture()
  try {
    seedRisk(f)
    for(let i=0;i<3;i++)sell(f,-1)
    if(hardGate==='S1')f.kvs.set('trading:risk_config',JSON.stringify({...RISK_CONFIG_FIXTURE,
      system:{...RISK_CONFIG_FIXTURE.system,killSwitch:true}}))
    if(hardGate==='missing_market_evidence')f.sqls.core.exec('DELETE FROM market_risk_quality_v1')
    if(hardGate==='P1' || hardGate==='P8') {
      const navs=hardGate==='P1'?[1000000,950000,800000]:[1000000,965000]
      for(const [i,nav] of navs.entries())f.sqls.paper.prepare(`INSERT INTO paper_daily_snapshots
        (account_id,date,cash,positions_value,total_value,pnl,pnl_pct) VALUES(1,?,?,0,?,0,0)`)
        .run(hardGate==='P8' ? ['2026-09-11','2026-09-14'][i] : `2026-09-${10+i}`,nav,nav)
    }
    let result: CircuitBreakerState = (await chain(f)).result
    if(hardGate==='P9') {
      await withPaperExecutionScope(f.ports,()=>checkP9IntradayDrawdown(f.env.PAPER_DB,f.env.KV,1,
        '2026-09-14',1000000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:true}))
      const p9=await withPaperExecutionScope(f.ports,()=>checkP9IntradayDrawdown(f.env.PAPER_DB,f.env.KV,1,
        '2026-09-14',940000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:true}))
      result=mergeIntradayPortfolioRisk(result,p9.result.state)
    }
    assert.equal(result.halt,true)
    assert.equal(result.maxPositionPct,0)
    assert.ok((result.haltReasons?.length ?? 0)>0)
    // Wei 12/06: a hard halt (P9 through mergeIntradayPortfolioRisk included) closes the single-name cap.
    assert.equal(riskNameCap({configuredSingleNameCap:RISK_CONFIG_FIXTURE.position.maxSingleNamePct,
      greenTargetExposure:RISK_CONFIG_FIXTURE.portfolio.greenTargetExposure,totalExposure:result.targetExposurePct,halt:result.halt}),0)
    assert.ok(result.triggeredLayers?.includes(hardGate==='missing_market_evidence'?'P3':hardGate))
  } finally {f.close()}
})

test('P5 never clears an existing hard halt in its input defaults',async()=>{
  const f=l4NativeFixture()
  try {
    const win=await p5Window(f)
    for(let i=0;i<3;i++)sell(f,-1)
    const decision=(await withPaperExecutionScope(f.ports,()=>checkP5Losses(f.env.PAPER_DB,{...deps,defaults:{...deps.defaults,halt:true,maxPositionPct:0}},win,null))).result
    assert.equal(decision?.halt,true)
    assert.equal(decision?.maxPositionPct,0)
  } finally {f.close()}
})

// CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS: the window policy the 12/7 cutover writes (Wei 12/02), through the chain.
test('the confirmed circuit.lossGuard scales on three losing stop-outs in its window and releases after it', async () => {
  const lossGuard=structuredClone(R33_LOSS_GUARD)
  const roundTrip=(f:ReturnType<typeof l4NativeFixture>,symbol:string,createdAt:string,pnl:number)=>
    f.sqls.paper.prepare(`INSERT INTO paper_orders(account_id,symbol,side,shares,price,total_cost,note,created_at)
      VALUES(1,?,'sell',1,20,20,?,?)`).run(symbol,JSON.stringify({realized_pnl:pnl,exit_category:'hard_stop',entry_date:'2026-08-03'}),createdAt)
  for(const [label,dates,expectP5] of [
    ['three losses inside the release window',['2026-09-11 05:00:00','2026-09-10 05:00:00','2026-09-09 05:00:00'],true],
    // Newest loss 10 sessions back (2026-08-31): the guard has released.
    ['three losses older than releaseAfterSessions',['2026-08-31 05:00:00','2026-08-28 05:00:00','2026-08-27 05:00:00'],false],
  ] as const) {
    const f=l4NativeFixture()
    try {
      seedRisk(f)
      f.cfg.circuit.lossGuard=structuredClone(lossGuard)
      dates.forEach((at,i)=>roundTrip(f,['2330','2317','2454'][i],at,-500))
      const {result}=await chain(f)
      assert.equal(result.triggeredLayers.includes('P5'),expectP5,label)
      assert.equal(result.halt,false,label)
      assert.equal(result.maxPositionPct,expectP5 ? .08*lossGuard.scale : .08,label)
    } finally {f.close()}
  }
})
