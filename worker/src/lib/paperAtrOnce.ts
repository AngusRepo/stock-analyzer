import {assessSwingEntry, sessionFiveMinuteBlocks, type SwingEntryInput, type SwingEntryDecision, type SwingMinute} from './paperSwingPolicy'
import {SWING_ENTRY_CONFIG_DEFAULTS} from './tradingConfig'
export const ATR_ONCE_POLICY = 'atr5-sma-first-signal-v1' as const
export type AtrOnceEvidence = {
  policy: typeof ATR_ONCE_POLICY; status: 'waiting'|'unknown'|'passed'|'veto'; reason: string;
  firstSignalMs?: number; close?: number; close3?: number; delta?: number; atr5?: number; threshold?: number;
}
const MIN=60_000
/** Shared original signal evaluator; synthetic quote is used ONLY to inspect structure flags, never to authorize orders. */
export function assessAtrOnce(input:SwingEntryInput, priorLastTR?:number):AtrOnceEvidence {
  const base={policy:ATR_ONCE_POLICY}
  const open=Date.parse(input.tradeDate+'T09:00:00+08:00')
  const firstSignalOffsetMinutes=input.entryConfig?.firstSignalOffsetMinutes ?? SWING_ENTRY_CONFIG_DEFAULTS.firstSignalOffsetMinutes
  const atrMultiplier=input.entryConfig?.atrMultiplier ?? SWING_ENTRY_CONFIG_DEFAULTS.atrMultiplier
  const end=Math.min(open+260*MIN,Math.floor((input.nowMs-open)/(5*MIN))*5*MIN+open)
  for(let ms=open+firstSignalOffsetMinutes*MIN;ms<=end;ms+=5*MIN) {
    const signal=assessSwingEntry({...input,nowMs:ms,quote:{price:input.previousClose,observedAtMs:ms}})
    const c=signal.conditions??{}
    // ma60 is evidence only (R2b); it neither waits nor marks the first signal unknown.
    if(c.plan===false || c.position===false || c.opening_limit===false || signal.reason==='swing_beta_unavailable')
      return {...base,status:'waiting',reason:signal.reason}
    if(['bars','or_touch','vwap','relative_strength','opening_limit'].some(k=>typeof c[k]!=='boolean'))
      return {...base,status:'unknown',reason:'swing_atr_first_signal_evidence_missing'}
    if(!c.or_touch || !c.vwap || !c.relative_strength) continue
    const first={...base,firstSignalMs:ms}
    const rows=input.bars.map(b=>({...b,startMs:b.startMs-(input.label==='end'?MIN:0)}))
    const {missing, blocks}=sessionFiveMinuteBlocks(rows, input.provenNoTradeMinutes ?? [], open, ms)
    if(missing.length>0) return {...first,status:'unknown',reason:'swing_atr_first_signal_evidence_missing'}
    const closes:number[]=[],trs:number[]=[]
    if(priorLastTR!=null && Number.isFinite(priorLastTR) && priorLastTR>=0) trs.push(priorLastTR)
    let previous=input.previousClose
    for(const block of blocks) {
      trs.push(Math.max(block.high-block.low,Math.abs(block.high-previous),Math.abs(block.low-previous)))
      closes.push(block.close);previous=block.close
    }
    if(closes.length<4 || trs.length<5) {
      const close=closes.at(-1),close3=closes.length>=4?closes.at(-4):undefined
      const delta=close!=null && close3!=null ? close-close3 : undefined
      return {...first,...(close!=null?{close}:{}),...(close3!=null?{close3}:{}),...(delta!=null?{delta}:{}),
        status:'unknown',reason:'swing_atr_warmup_missing'}
    }
    const close=closes.at(-1)!,close3=closes.at(-4)!,delta=close-close3
    const atr5=trs.slice(-5).reduce((a,b)=>a+b,0)/5,threshold=atrMultiplier*atr5
    const passed=delta>threshold+1e-10
    return {...first,close,close3,delta,atr5,threshold,status:passed?'passed':'veto',
      reason:passed?'swing_atr_first_passed':'swing_atr_day_veto'}
  }
  return {...base,status:'waiting',reason:'swing_atr_waiting_first_signal'}
}
/** Previous completed 13:20 block TR, adjusted to today's reference price basis; auction is excluded. */
export function previousAtrTR(bars:SwingMinute[],date:string,rawDailyClose:number,reference:number):number|undefined {
  if(![rawDailyClose,reference].every(x=>Number.isFinite(x)&&x>0)) return undefined
  const end=Date.parse(date+'T13:25:00+08:00'),byTime=new Map(bars.map(b=>[b.startMs,b]))
  const block=Array.from({length:5},(_,i)=>byTime.get(end-(5-i)*MIN))
  const prev=byTime.get(end-6*MIN)?.close
  if(!prev || block.some(b=>!b || ![b.high,b.low,b.close].every(x=>Number.isFinite(x)&&x>0))) return undefined
  const high=Math.max(...block.map(b=>b!.high)),low=Math.min(...block.map(b=>b!.low))
  if(high<low) return undefined
  return Math.max(high-low,Math.abs(high-prev),Math.abs(low-prev))*reference/rawDailyClose
}
export function applyAtrOnce(decision:SwingEntryDecision,evidence:AtrOnceEvidence | import('./paperSecondBreakout').SecondBreakoutEvidence):SwingEntryDecision {
  const conditions={...decision.conditions,atr_once:evidence.status==='passed'?true:(evidence.status==='veto'||evidence.status==='weak_waiting')?false:null}
  return {...decision,conditions,atrOnce:evidence,
    ...(evidence.status==='passed'?{}:{action:'defer' as const,reason:evidence.reason})}
}
