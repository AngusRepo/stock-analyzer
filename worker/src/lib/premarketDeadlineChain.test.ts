import assert from 'node:assert/strict'
import test from 'node:test'
import { l4NativeFixture } from './l4NativeFixture.testSupport'
import { withPaperExecutionScope } from './paperExecutionScope'
import { ensurePremarketEventChain, processPremarketEvent } from './premarketEventChain'
import { premarketWork } from './premarketEventWork'
import { NEWS_FEATURES } from './newsEvidence'


const D='2026-09-14', S='2026-09-11'
const LLM={bias:'neutral',confidence:.65,key_factors:['x [news:1]'],sector_bias:{},sector_evidence:{},risk_factors:['y [news:1]'],summary:'s',
 assessments:[{evidence_ids:['news:1'],features:Object.fromEntries(NEWS_FEATURES.map(k=>[k,null])),rationale:'r'}]}
async function runContextChain(mode:'llm_down'|'night_down') {
 const f=l4NativeFixture(); const orig=globalThis.fetch
 f.env.PAPER_DAILY_PLAN_OWNER='premarket_once_v1';f.env.ML_CONTROLLER_URL='https://controller.test';f.env.ML_CONTROLLER_SECRET='x'
 const q:any[]=[]; f.env.UPDATE_QUEUE={send:async(m:any,o:any)=>{q.push({m,at:f.ports.nowMs+(o?.delaySeconds??0)*1000})}}
 const t0=Date.parse(`${D}T06:45:00+08:00`)
 f.sqls.market.prepare('INSERT INTO news(id,stock_id,title,summary,url,source,published_at,created_at) VALUES(1,1,?,?,?,?,?,?)')
  .run('Semiconductor demand steady','s','https://example.com/n1','fixture',new Date(t0-3600e3).toISOString(),new Date(t0-1800e3).toISOString())
 const us=(n:number)=>({date:D,sox_close:1,gspc_close:1,vix_close:1,fetched_at:new Date(n).toISOString(),source_times:Object.fromEntries(['sox','gspc','vix'].map(k=>[k,new Date(t0-3600e3).toISOString()]))})
 f.kvs.set(`us:leading:${D}`,JSON.stringify(us(t0)))
 let llm=0
 const fetchMock=(async(url:any)=>{const u=String(url)
  if(u.includes('/premarket-state'))return Response.json({status:'sealed',receipt:{run_id:'r',run_date:S,checksum:'c'.repeat(64)}})
  if(u.includes('/news/analyze')){llm++;return mode==='llm_down'?new Response('boom',{status:500}):Response.json({source:'cloudflare_workers_ai:@cf/mistralai/mistral-small-3.1-24b-instruct',text:JSON.stringify(LLM)})}
  if(u.includes('getQuoteList'))return mode==='night_down'?new Response('',{status:503}):Response.json({RtData:{QuoteList:[{SymbolID:'TXF202609-M',CLastPrice:'22000',CRefPrice:'21900',CDate:'20260911',CTime:'045959'}]}})
  if(u.includes('yahoo'))return new Response('<rss/>')
  if(u.includes('newsList'))return Response.json([{Title:'unrelated'}])
  if(u.includes('controller.test'))return new Response('',{status:503})
  return Response.json([])}) as typeof fetch
 globalThis.fetch=fetchMock;f.ports.fetchFrozen=fetchMock
 const log:string[]=[]
 const work=premarketWork(f.env,D)
 try {
  for(let min=0;min<=110;min+=1){
   f.ports.nowMs=t0+min*60e3
   await withPaperExecutionScope(f.ports,async()=>{
    if(min%10===0)await ensurePremarketEventChain(f.env,D,f.ports.nowMs)
    for(const it of q.splice(0)){ if(it.at>f.ports.nowMs){q.push(it);continue}
     if(it.m.premarketStage!=='context')continue
     try{await processPremarketEvent(f.env,it.m,work,f.ports.nowMs)}catch(e){log.push(`${new Date(f.ports.nowMs+8*3600e3).toISOString().slice(11,16)} ${String(e).slice(0,150)}`)}
    }
   })
   const row=f.sqls.ops.prepare("SELECT status,last_error,cursor_key FROM pipeline_stage_runs WHERE stage='premarket_v3:context'").get() as any
   if(row?.status==='success'||row?.status==='error'){ return {at:new Date(f.ports.nowMs+8*3600e3).toISOString().slice(11,16),row,log,llm,
     missing:JSON.parse(row.cursor_key).output?.missing_sources} }
  }
  return {at:'never',row:f.sqls.ops.prepare("SELECT status,last_error,cursor_key FROM pipeline_stage_runs WHERE stage='premarket_v3:context'").get() as any,log,llm,missing:null}
 } finally {globalThis.fetch=orig;f.close()}
}
test('Card #1018 §G.1: a news LLM failing since 06:45 must not end the context stage before the 08:00 deadline',async()=>{
 const r=await runContextChain('llm_down');
 assert.equal(r.row.status,'success');assert.deepEqual(r.missing,['news-headlines'])
})
test('Card #1018 §G.8: attempts spent waiting for the night must not make available headlines missing',async()=>{
 const r=await runContextChain('night_down');
 assert.equal(r.row.status,'success');assert.deepEqual(r.missing,['taifex-night'])
})
