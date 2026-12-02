import assert from 'node:assert/strict'
import {displayQuoteSymbols,projectDisplayMarket,projectDisplayQuotes} from './paperDisplayQuotes'
const now=Date.parse('2026-10-02T02:00:00Z')
assert.deepEqual(displayQuoteSymbols('2330,0050,2330'),['0050','2330'])
assert.throws(()=>displayQuoteSymbols('../secret'))
assert.throws(()=>displayQuoteSymbols(Array.from({length:21},(_,i)=>String(1000+i)).join(',')))
const quote=(ms:number)=>({price:100,reference_price:99,source_time:new Date(ms).toISOString()})
assert.equal(projectDisplayQuotes({'2330':quote(now-1000)},['2330'],now)['2330'].reference_price,99)
for(const q of [quote(now-90001),quote(now+1),{price:100},{price:100,source_time:'invalid'}])
  assert.deepEqual(projectDisplayQuotes({'2330':q},['2330'],now),{},'stale/unknown quote must not look fresh')
assert.deepEqual(projectDisplayQuotes({'2330':quote(now)},['0050'],now),{})
console.log('paper display quote validation passed')


for (const [change,reference] of [[1,99],[-2,102],[0,100]] as const) {
 const raw={price:100,price_chg:change,source_time:new Date(now-20000).toISOString()}
 assert.equal(projectDisplayQuotes({'2330':raw},['2330'],now)['2330'].reference_price,reference)
}
for (const change of [null,undefined,'',NaN,101]) {
 assert.equal(projectDisplayQuotes({'2330':{price:100,price_chg:change,source_time:new Date(now).toISOString()}},['2330'],now)['2330'].reference_price,null)
}

// 大盤三格（加權／櫃買／台指期）：proxy 舊版沒有 market 欄位要回全 null，不得讓個股 prices 失效。
{
  const empty = {taiex:null,otc:null,txf:null}
  assert.deepEqual(projectDisplayMarket(undefined,now),empty,'old proxy without market → all null')
  assert.deepEqual(projectDisplayMarket({taiex:'bad',otc:{price:'x'},txf:{price:100}},now),empty,'malformed entries → null')
  const iso=(ms:number)=>new Date(ms).toISOString()
  const market=projectDisplayMarket({
    taiex:{code:'IX0001',price:23456.78,price_chg:123.45,change_rate:0.53,source_time:iso(now-1000)},
    otc:{code:'IX0043',price:'260.5',price_chg:'-1.5',change_rate:null,source_time:iso(now-120_000)},
    txf:{code:'TXFL6',price:23450,price_chg:null,change_rate:null,source_time:iso(now-16*60_000)},
  },now)
  assert.deepEqual(market.taiex,{price:23456.78,change:123.45,change_pct:0.53,as_of:iso(now-1000),code:'IX0001'})
  assert.equal(market.otc?.change,-1.5)
  assert.equal(Number(market.otc?.change_pct?.toFixed(4)),Number((-1.5/262*100).toFixed(4)),'pct derived from reference when absent')
  assert.equal(market.otc?.as_of,iso(now-120_000),'2-minute-old tick passes through; UI marks it stale')
  assert.equal(market.txf,null,'older than 15 minutes is dropped')
  assert.equal(projectDisplayMarket({taiex:{price:1,source_time:iso(now+6000)}},now).taiex,null,'future tick rejected')
  assert.equal(projectDisplayMarket({taiex:{price:1,price_chg:null,source_time:iso(now)}},now).taiex?.change,null)
}
