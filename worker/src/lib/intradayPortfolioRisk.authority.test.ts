import assert from 'node:assert/strict'
import fs from 'node:fs'
import { createLocalBindings } from './sqliteTestHarness.testSupport'
import { checkP9IntradayDrawdown, readP9IntradayHalt } from './intradayPortfolioRisk'
import { RISK_CONFIG_FIXTURE } from './riskConfig.testSupport'

async function main() {
 const mf=createLocalBindings({ d1Databases:['PAPER']})
 try {
 const db=await mf.getD1Database('PAPER') as unknown as D1Database
 await db.prepare(fs.readFileSync('domain-migrations/paper/0010_intraday_nav_risk.sql','utf8').replace(/^--.*$/gm,'')).run()
 const values=new Map<string,any>()
 const kv={get:async(key:string)=>values.get(key)??null,put:async(key:string,v:string)=>{values.set(key,JSON.parse(v))}} as any
 const deps={defaults:{halt:false,maxPositionPct:.125,buyConfThreshold:.6,sellConfThreshold:.65},effectiveBuy:.6,effectiveSell:.65}
 const day='2026-10-07'
 const update=(nav:number,account=1,upper?:number,allowPeakUpdate=true)=>checkP9IntradayDrawdown(db,kv,account,day,nav,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate,currentNavUpperBound:upper})
 assert.equal((await update(1000000)).evaluation?.triggered,false)
 assert.equal((await update(1020000)).evaluation?.state.peakNav,1020000)
 assert.equal((await update(960000)).state?.halt,true)
 assert.equal((await update(1010000)).evaluation?.triggered,true,'same-day recovery cannot unlatch')
 // Distinct accounts do not share NAV peaks or halts.
 assert.equal((await update(500000,42)).state,null)
 assert.equal(await readP9IntradayHalt(db,kv,42,day,deps),null)
 assert.equal((await readP9IntradayHalt(db,kv,1,day,deps))?.halt,true)
 // Concurrent updates must preserve the highest committed peak and an OR-latched halt.
 await update(1100000,43)
 await Promise.all([update(1200000,43),update(1000000,43)])
 const last=await update(1190000,43)
 assert.equal(last.evaluation?.state.peakNav,1200000)
 assert.equal(last.evaluation?.triggered,true)
 const throwing={prepare(){throw new Error('db_down')}} as unknown as D1Database
 assert.equal((await readP9IntradayHalt(throwing,kv,1,day,deps))?.halt,true)
 assert.equal((await checkP9IntradayDrawdown(throwing,kv,1,day,900000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:true})).evaluation,null)
 const writeFailure={prepare(sql:string){if(sql.startsWith('INSERT'))throw new Error('write_down');return db.prepare(sql)}} as unknown as D1Database
 const before=await db.prepare('SELECT * FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date=?').bind(day).first()
 const unavailable=await checkP9IntradayDrawdown(writeFailure,kv,1,day,900000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:true})
 assert.equal(unavailable.evaluation,null);assert.equal(unavailable.state?.halt,true)
 assert.deepEqual(await db.prepare('SELECT * FROM paper_intraday_nav_risk_v1 WHERE account_id=1 AND trade_date=?').bind(day).first(),before)
 assert.equal((await readP9IntradayHalt(db,kv,0,day,deps))?.halt,true)
 // An unreadable legacy key cannot create a new clean authoritative row.
 const failedKv={get:async()=>{throw new Error('kv_down')},put:async()=>{}} as any
 const failed=await checkP9IntradayDrawdown(db,failedKv,1,'2026-10-08',900000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:true})
 assert.equal(failed.state?.halt,true);assert.equal(failed.state?.deRiskExistingPositions,false)
 assert.equal(failed.state?.targetExposurePct,null)
 assert.equal(await db.prepare('SELECT COUNT(*) n FROM paper_intraday_nav_risk_v1 WHERE trade_date=?').bind('2026-10-08').first('n'),0)
 // Preserve existing legacy high water and halt on adoption; then KV is only a mirror.
 values.set('risk:intraday_nav_peak:2026-10-09',{tradeDate:'2026-10-09',peakNav:1200000,lastNav:1190000,halted:true,updatedAt:'2026-10-09T01:00:00Z'})
 const migrated=await checkP9IntradayDrawdown(db,kv,1,'2026-10-09',1190000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:true})
 assert.equal(migrated.evaluation?.state.peakNav,1200000);assert.equal(migrated.state?.halt,true)
 const mirrorFailure={get:async()=>{throw new Error('should_not_need_kv')},put:async()=>{throw new Error('mirror_down')}} as any
 assert.equal((await checkP9IntradayDrawdown(db,mirrorFailure,1,'2026-10-09',1210000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:true})).state?.halt,true)
 // First account/session uncertainty is bounded, not hidden; a new day resets only its own state.
 assert.equal((await update(1000000,44,1060000)).state?.halt,true)
 assert.equal((await checkP9IntradayDrawdown(db,kv,42,'2026-10-08',500000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:true})).state,null)
 // allowPeakUpdate=false: never seeds or raises peak, continues cleanly when no peak exists, still triggers against an existing peak.
 const noSeed=await checkP9IntradayDrawdown(db,kv,45,day,500000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:false})
 assert.equal(noSeed.state,null);assert.equal(noSeed.evaluation,null)
 assert.equal(await db.prepare('SELECT COUNT(*) n FROM paper_intraday_nav_risk_v1 WHERE account_id=45 AND trade_date=?').bind(day).first('n'),0)
 await update(480000,45)
 const noRaise=await update(495000,45,495000,false)
 assert.equal(noRaise.evaluation?.state.peakNav,480000);assert.equal(noRaise.state,null)
 const stillTriggers=await update(450000,45,450000,false)
 assert.equal(stillTriggers.evaluation?.state.peakNav,480000);assert.equal(stillTriggers.state?.halt,true)
 assert.equal((await checkP9IntradayDrawdown(throwing,kv,45,day,450000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:false})).state?.halt,true)
 // Card #1023 newTriggerProofNav guard:
 // 1) Apparent breach (-6.7%) with non-breaching upper-bound proof (534k vs 525.2k peak) -> defers, halted=0, last_nav untouched.
 await update(525200,46)
 const deferred=await checkP9IntradayDrawdown(db,kv,46,day,490000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:false,newTriggerProofNav:534000})
 assert.equal(deferred.state,null);assert.equal(deferred.newTriggerDeferred,true)
 assert.equal(deferred.evaluation?.state.halted,false);assert.equal(deferred.evaluation?.state.lastNav,525200)
 // 2) Uncomputable upper bound (null) -> defers, halted=0, last_nav untouched.
 const uncomputable=await checkP9IntradayDrawdown(db,kv,46,day,490000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:false,newTriggerProofNav:null})
 assert.equal(uncomputable.state,null);assert.equal(uncomputable.newTriggerDeferred,true)
 assert.equal(uncomputable.evaluation?.state.halted,false);assert.equal(uncomputable.evaluation?.state.lastNav,525200)
 // 3) Computable upper bound still proving >= 5% drawdown (490k vs 525.2k peak = 6.7%) -> triggers immediately!
 const proven=await checkP9IntradayDrawdown(db,kv,46,day,480000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:false,newTriggerProofNav:490000})
 assert.equal(proven.state?.halt,true);assert.equal(proven.newTriggerDeferred,undefined)
 assert.equal(proven.evaluation?.state.halted,true);assert.equal(proven.evaluation?.state.lastNav,480000)
 // 4) Already latched (halted=1) stays latched even when newTriggerProofNav=null or NAV rebounds!
 const stayedLatched=await checkP9IntradayDrawdown(db,kv,46,day,520000,RISK_CONFIG_FIXTURE,deps,{allowPeakUpdate:false,newTriggerProofNav:null})
 assert.equal(stayedLatched.state?.halt,true);assert.equal(stayedLatched.evaluation?.state.halted,true)
 console.log('P9 authority: actual D1 SQL, monotone peak/latch, account isolation, concurrency, legacy adoption, failures and bounds passed')
 } finally {await mf.dispose()}
}
main().catch(e=>{console.error(e);process.exit(1)})
