import {assessSwingEntry, sessionFiveMinuteBlocks, type SessionFiveMinuteBlock, type SwingEntryInput, type SwingEntryDecision} from './paperSwingPolicy'
import {SWING_ENTRY_CONFIG_DEFAULTS} from './tradingConfig'
import type {AtrPriorWarmup, AtrPriorWarmupSource} from './atrPriorWarmup'
export const ATR_ONCE_POLICY = 'atr5-sma-first-signal-v1' as const
export type AtrWarmupEvidence = {
  priorBlocks: number
  priorCloses: 0
  deltaBase: 'session_close3' | 'first_block_open'
  source: AtrPriorWarmupSource | 'none'
}
export type AtrOnceEvidence = {
  policy: typeof ATR_ONCE_POLICY; status: 'waiting'|'unknown'|'passed'|'veto'; reason: string;
  firstSignalMs?: number; close?: number; close3?: number; delta?: number; atr5?: number; threshold?: number;
  warmup?: AtrWarmupEvidence;
}
export type AtrMetricsResult =
  | { ok: true; close: number; close3: number; delta: number; atr5: number; threshold: number; warmup: AtrWarmupEvidence }
  | { ok: false; close?: number; close3?: number; delta?: number; warmup: AtrWarmupEvidence }

const MIN=60_000

/**
 * Compute ATR5 and momentum delta over today's 5-minute blocks plus previous-session TR warmup (SPEC v1.1).
 * - k >= 4: bitwise identical to legacy (last max(0, 5-k) prior TRs, close3 = closes.at(-4)).
 * - 1 <= k <= 3: prepend last (5-k) prior TRs; delta base is today's first traded 5m block open (no overnight gap).
 * - k === 0 or insufficient/invalid prior TRs: fail-closed (ok: false -> swing_atr_warmup_missing).
 */
export function computeAtrMetrics(
  blocks: readonly SessionFiveMinuteBlock[],
  previousClose: number,
  atrMultiplier: number,
  prior?: AtrPriorWarmup,
): AtrMetricsResult {
  const k = blocks.length
  const deltaBase: AtrWarmupEvidence['deltaBase'] = k >= 4 ? 'session_close3' : 'first_block_open'
  const neededPrior = Math.max(0, 5 - k)
  const priorTail = neededPrior > 0 && prior?.blocks && prior.blocks.length >= neededPrior
    ? prior.blocks.slice(-neededPrior)
    : []
  const priorValid = neededPrior === 0
    || (priorTail.length === neededPrior
      && priorTail.every(b => b != null && typeof b.tr === 'number' && Number.isFinite(b.tr) && b.tr >= 0))

  const closes: number[] = []
  const todayTrs: number[] = []
  let previous = previousClose
  for (const block of blocks) {
    todayTrs.push(Math.max(block.high - block.low, Math.abs(block.high - previous), Math.abs(block.low - previous)))
    closes.push(block.close)
    previous = block.close
  }

  const close = closes.at(-1)
  const firstTradedBlock = blocks.find(b => b.volume > 0)
  const firstOpen = firstTradedBlock?.bars.find(b => b.volume > 0)?.open ?? firstTradedBlock?.bars[0]?.open
  const close3 = k >= 4
    ? closes.at(-4)
    : (k >= 1 && typeof firstOpen === 'number' && Number.isFinite(firstOpen) && firstOpen > 0 ? firstOpen : undefined)
  const delta = close != null && close3 != null ? close - close3 : undefined

  const usedPriorTrs = priorValid ? priorTail.map(b => b.tr) : []
  const trs = [...usedPriorTrs, ...todayTrs]
  const warmup: AtrWarmupEvidence = {
    priorBlocks: usedPriorTrs.length,
    priorCloses: 0,
    deltaBase,
    source: neededPrior === 0 ? 'none' : (priorValid && prior ? prior.source : (prior?.source ?? 'none')),
  }

  if (k === 0 || !priorValid || close == null || close3 == null || delta == null || trs.length < 5) {
    return {
      ok: false,
      ...(close != null ? { close } : {}),
      ...(close3 != null ? { close3 } : {}),
      ...(delta != null ? { delta } : {}),
      warmup,
    }
  }

  const atr5 = trs.slice(-5).reduce((a, b) => a + b, 0) / 5
  const threshold = atrMultiplier * atr5
  return { ok: true, close, close3, delta, atr5, threshold, warmup }
}

/**
 * Number of previous-session 5-minute TR blocks needed at firstSignalMs: max(0, 5 - k).
 * Returns 0 when k === 0 (always fail-closed regardless of prior warmup) or k >= 5.
 */
export function atrPriorBlocksNeeded(input: SwingEntryInput, firstSignalMs: number | undefined): number {
  if (firstSignalMs == null || !Number.isFinite(firstSignalMs)) return 0
  const open = Date.parse(input.tradeDate + 'T09:00:00+08:00')
  if (!Number.isFinite(open)) return 0
  const rows = input.bars.map(b => ({ ...b, startMs: b.startMs - (input.label === 'end' ? MIN : 0) }))
  const { missing, blocks } = sessionFiveMinuteBlocks(rows, input.provenNoTradeMinutes ?? [], open, firstSignalMs)
  if (missing.length > 0 || blocks.length === 0) return 0
  return Math.max(0, 5 - blocks.length)
}

/** Shared original signal evaluator; synthetic quote is used ONLY to inspect structure flags, never to authorize orders. */
export function assessAtrOnce(input:SwingEntryInput, prior?:AtrPriorWarmup):AtrOnceEvidence {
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
    const metrics=computeAtrMetrics(blocks, input.previousClose, atrMultiplier, prior)
    if(!metrics.ok) {
      return {...first,...(metrics.close!=null?{close:metrics.close}:{}),...(metrics.close3!=null?{close3:metrics.close3}:{}),
        ...(metrics.delta!=null?{delta:metrics.delta}:{}),warmup:metrics.warmup,
        status:'unknown',reason:'swing_atr_warmup_missing'}
    }
    const {close, close3, delta, atr5, threshold, warmup}=metrics
    const passed=delta>threshold+1e-10
    return {...first,close,close3,delta,atr5,threshold,warmup,status:passed?'passed':'veto',
      reason:passed?'swing_atr_first_passed':'swing_atr_day_veto'}
  }
  return {...base,status:'waiting',reason:'swing_atr_waiting_first_signal'}
}
export function applyAtrOnce(decision:SwingEntryDecision,evidence:AtrOnceEvidence | import('./paperSecondBreakout').SecondBreakoutEvidence):SwingEntryDecision {
  const conditions={...decision.conditions,atr_once:evidence.status==='passed'?true:(evidence.status==='veto'||evidence.status==='weak_waiting')?false:null}
  return {...decision,conditions,atrOnce:evidence,
    ...(evidence.status==='passed'?{}:{action:'defer' as const,reason:evidence.reason})}
}
