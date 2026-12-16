import { describeOr15Reason } from './pendingBuyTradePreview'
import type { PendingBuyExecutionPreview } from './pendingBuyTradePreview'

export function checklistEvidence(preview?: PendingBuyExecutionPreview | null, nowMs = Date.now()) {
  const current = preview?.or15
  // A status-only event cannot replace the last complete five-minute assessment.
  const signal = typeof current?.conditions?.plan !== 'boolean'
    ? preview?.last_or15_assessment ?? current : current
  const historical = !!signal && signal !== current
  const conditions = { ...signal?.conditions, ...current?.conditions }
  // A historical quote/price check is not a current execution authorization.
  const windowExpired = signal?.latest_bar_ms != null && nowMs >= (signal.atr_once?.authorization?.submitUntilMs ?? signal.latest_bar_ms + 60_000)
  if (historical || windowExpired) for (const key of ['quote', 'buy_limit', 'chase']) conditions[key] = null
  if (windowExpired) conditions.window = false
  return { signal, historical, conditions, checkedAt: signal?.checked_at ?? null }
}
export function checklistUnknownReason(key: string, hasEvidence: boolean): string {
  if (['quote','buy_limit','chase','l5','final'].includes(key)) return '待送單時檢查'
  if (key === 'position') return '待持倉／當日成交確認'
  if (key === 'allocation') return '待配置檢查'
  return hasEvidence ? '前置未通過／資料不足' : '等待完整訊號檢查'
}

export function evidenceTime(value?: string | number | null): string {
  if (value == null) return '時間未記錄'
  const ms=typeof value==='number'?value:Date.parse(value.replace(' ','T')+(/Z$|[+-]\d{2}:\d{2}$/.test(value)?'':'Z'))
  return Number.isFinite(ms)?new Date(ms).toLocaleTimeString('zh-TW',{timeZone:'Asia/Taipei',hour12:false}):'時間未記錄'
}
const num=(v:unknown)=>typeof v==='number' && Number.isFinite(v)
const price=(v:number|null|undefined)=>num(v)?'$'+v!.toFixed(2):'未記錄'
const percent=(v:number|null|undefined)=>num(v)?(v!>0?'+':'')+(v!*100).toFixed(2)+'%':'未記錄'
export function checklistNumbers(key:string,s:PendingBuyExecutionPreview['or15']):string {
  if (!s) return '等待原始檢查數值'
  if(key==='atr_once') {
    const a=s.atr_once
    if(!a) return '等待首次原進場訊號；當日資格確認後保留'
    if(a.policy==='atr5-sma-second-breakout-s-v2') {
      const initial=`首次動能不足（delta ${num(a.firstDelta)?a.firstDelta!.toFixed(2):'待補'} ≤ 門檻 ${num(a.firstThreshold)?a.firstThreshold!.toFixed(2):'待補'}）`
      // 等待二次突破時 delta／threshold 是最新評估根的值（每 5 分鐘更新），firstDelta 只是 09:xx 首次訊號。
      const latest=num(a.delta)&&num(a.threshold)?`；最新${num(a.evaluatedMs)?` ${evidenceTime(a.evaluatedMs!-300000)}`:''} 根 delta ${a.delta!.toFixed(2)} ／ 門檻 ${a.threshold!.toFixed(2)}`:''
      if(a.status==='weak_waiting') return `${initial}${latest}，等待二次突破：需收盤 > ${num(a.priorHigh)?a.priorHigh!.toFixed(2):'待補'} 且動能過關`
      if(a.status==='passed') return `${a.triggerKind==='second'?'二次突破':'首次動能'}通過 · 觸發根 ${evidenceTime((a.triggerMs??0)-300000)} · delta ${a.delta?.toFixed(2)} ／ 門檻 ${a.threshold?.toFixed(2)}${a.priorHigh!=null?` · 前高 ${a.priorHigh.toFixed(2)}`:''}`
    }
    return `首次訊號 ${evidenceTime(a.firstSignalMs)} · 差額 ${num(a.delta)?a.delta!.toFixed(4):'待補'} ／ 1.5 × ATR5 ${num(a.threshold)?a.threshold!.toFixed(4):'待補'} · ${a.status==='veto'?'當日不再進場':a.status==='passed'?'當日動能資格已通過':'首次訊號資料待補，不改用後續訊號'}`
  }
  if(key==='ma60') return `0050 昨收 ${price(s.benchmark_previous_close)} ${num(s.benchmark_previous_close)&&num(s.ma60)?(s.benchmark_previous_close!>s.ma60!?'＞':'≤'):'／'} MA60 ${price(s.ma60)}（市場趨勢僅記錄，不擋單）`
  if(key==='opening_limit') return `ORH ${price(s.or_high)} ／ 漲停 ${price(s.limit_up)}`
  if(key==='or_touch') return `當根最高 ${price(s.signal_high)} ／ ORH ${price(s.or_high)}`
  if(key==='vwap') return `訊號收盤 ${price(s.signal_close)} ／ 累積 VWAP ${price(s.vwap)}${s.vwap_basis==='five_minute_typical'?'（5 分 K 典型價近似）':''}`
  if(key==='relative_strength') return `個股 ${percent(s.stock_return)} ／ 0050 ${percent(s.benchmark_return)} ／ 差 ${num(s.relative_return)?(s.relative_return!*100).toFixed(2)+' 個百分點':'未記錄'}`
  if(key==='quote') {
    const age=num(s.assessed_at_ms)&&num(s.quote_observed_at_ms)?(s.assessed_at_ms!-s.quote_observed_at_ms!)/1000:null
    return `檢查時 ${price(s.quote_price)} · 報價 ${evidenceTime(s.quote_observed_at_ms)} · 當時距報價 ${age!=null?age.toFixed(1)+' 秒':'未記錄'}（≤90 秒且須在訊號確認後）`
  }
  if(key==='chase') return `檢查價 ${price(s.quote_price)} ／ 上限 ${price(s.max_buy_price)}`
  if(key==='buy_limit') return `檢查價 ${price(s.quote_price)} ／ 漲停 ${price(s.limit_up)}`
  if(key==='window' && s.latest_bar_ms) return `訊號根 ${evidenceTime(s.latest_bar_ms-300000)}～${evidenceTime(s.latest_bar_ms)}；送單窗口 ${evidenceTime(s.latest_bar_ms)}～${evidenceTime(s.atr_once?.authorization?.submitUntilMs??s.latest_bar_ms+60000)}（不含終點）`
  return ''
}

/** Actual vs threshold for the conditions whose question is "how far from passing". Yes/no and
 * time-window conditions have none. `fill` is the bar length (0..1) with the threshold at 0.5. */
export type ChecklistBullet = { actual: string; threshold: string; gap: string; pass: boolean; fill: number }
export function checklistBullet(key:string,s:PendingBuyExecutionPreview['or15']):ChecklistBullet|null {
  if(!s) return null
  // gap is relative (price/ratio) or in percentage points (relative strength); the window keeps the
  // threshold mid-bar and widens with the gap so a far miss still shows as far.
  const make=(a:number,t:number,gap:number,minWindow:number,actual:string,threshold:string,gapText:string,pass:boolean)=>{
    const w=Math.max(Math.abs(gap)*2,minWindow)
    return {actual,threshold,gap:gapText,pass,fill:Math.min(1,Math.max(.02,.5+gap/w*.5))}
  }
  const p2=(v:number)=>v.toFixed(2)
  const rel=(a:number,t:number)=>{const g=a/t-1;return `${g>=0?'+':'−'}${Math.abs(g*100).toFixed(2)}%`}
  if(key==='or_touch' && num(s.signal_high) && num(s.or_high)) {
    const a=s.signal_high!,t=s.or_high!
    return make(a,t,a/t-1,.01,p2(a),p2(t),a>=t?'已觸及':`差 ${Math.abs((a/t-1)*100).toFixed(2)}%`,a>=t)
  }
  if(key==='vwap' && num(s.signal_close) && num(s.vwap)) {
    const a=s.signal_close!,t=s.vwap!
    return make(a,t,a/t-1,.01,p2(a),p2(t),rel(a,t),a>=t)
  }
  if(key==='relative_strength' && num(s.stock_return) && num(s.benchmark_return)) {
    const a=s.stock_return!,t=s.benchmark_return!,g=a-t
    return make(a,t,g,.01,percent(a),percent(t),`${g>=0?'+':'差 '}${Math.abs(g*100).toFixed(2)} pt`,g>0)
  }
  if(key==='atr_once' && s.atr_once) {
    const x=s.atr_once
    // 等待二次突破要看最新根的動能；只有其他狀態（首次訊號判定）才用 firstDelta。
    const passed=x.status==='passed', latest=passed || x.status==='weak_waiting'
    const a=latest ? x.delta ?? x.firstDelta : x.firstDelta ?? x.delta, t=latest ? x.threshold ?? x.firstThreshold : x.firstThreshold ?? x.threshold
    if(!num(a) || !num(t) || t!<=0) return null
    return make(a!,t!,a!/t!-1,.1,a!.toFixed(2),t!.toFixed(2),`${Math.round(a!/t!*100)}%`,passed)
  }
  return null
}

export function lastEntryBlocker(preview?: PendingBuyExecutionPreview | null): string | null {
  const blocker=preview?.last_blocker
  if(!blocker)return null
  const reasons=(blocker.detail?.match(/(?:^|[;:])l5_reasons=([^;]*)/)?.[1]??'').split('|').filter(Boolean)
  const labels:Record<string,string>={stale_l5_quote:'五檔時效未通過',wide_l5_spread:'買賣價差過大',
    missing_l5_quote:'缺少有效五檔',thin_top_ask:'賣一深度不足',weak_l5_imbalance:'委託簿失衡',l5_depth_incomplete:'五檔深度不完整',
    execution_book_stale_or_incomplete:'五檔報價過期或資料不完整',execution_book_unavailable:'無法取得即時五檔委託簿',
    non_shioaji_source:'非券商即時五檔來源',normalize_failed:'五檔報價格式異常'}
  const reason=reasons.length?reasons.map(r=>labels[r]??r).join('、'):describeOr15Reason(blocker.reason)
  return `最近一次執行阻擋 ${evidenceTime(blocker.checked_at)}：${reason}（歷史紀錄，非目前送單授權）`
}
