/** Verify the published plan against D1 without waiting for after-close research. */
import type { Bindings } from '../types'
import type { L4PortfolioPlan } from './l4PortfolioPlan'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'

type Source = {run_id:string;run_date:string;checksum:string}
type Context = {trade_date:string;checksum:string}
export type ServingPublication = {
  schema_version:string;checksum:string;run_id:string;signal_date:string;trade_date:string;
  context_checksum:string;l3_checksum:string;plan_id:string;policy_identity:string;
  allocation_snapshot_id:string;target_count:number;closure:Record<string,unknown>;
}
type Manifest = {source_run_id:string;signal_date:string;snapshot_kind:string}
type Row = {symbol:string;alpha_allocation:string|null}
export type ServingPredictionRow = {
  stock_id:number;entry_price:number|null;stop_loss:number|null;target1:number|null;target2:number|null;forecast_data:string
}
function canonical(value:unknown):string {
  if(Array.isArray(value))return '['+value.map(canonical).join(',')+']'
  if(value && typeof value==='object')return '{'+Object.keys(value).sort().map(k=>JSON.stringify(k)+':'+canonical((value as Record<string,unknown>)[k])).join(',')+'}'
  return JSON.stringify(value)
}
async function sha256Hex(text:string):Promise<string> {
  return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(text))))
    .map(x=>x.toString(16).padStart(2,'0')).join('')
}
export async function servingPredictionsChecksum(rows:ServingPredictionRow[]):Promise<string> {
  const normalized=[...rows]
    .sort((a,b)=>Number(a.stock_id)-Number(b.stock_id))
    .map(row=>({
      stock_id:Number(row.stock_id),
      entry_price:row.entry_price ?? null,
      stop_loss:row.stop_loss ?? null,
      target1:row.target1 ?? null,
      target2:row.target2 ?? null,
      forecast_data:String(row.forecast_data),
    }))
  return sha256Hex(canonical(normalized))
}
const tally=(value:unknown)=>Number.isSafeInteger(value) && (value as number)>=0
/** The one definition of a plan target that may lack a recommendation row: an existing holding outside
 * the seed, either locked at its weight or (R33) optimized on the rank pool's projected E-hat, which may
 * reduce or exit it but never add. Shared with the post-pipeline closure (l4DistributionClosure.ts). */
export function isUnservedHolding(target:(L4PortfolioPlan['targets'][string]&{r33?:{role?:string}|null})|undefined):boolean {
  if (!target || !(target.current_weight>0)) return false
  if (target.locked===true) return true
  return target.r33?.role==='holding_outside_pool' && typeof target.expected_return_gross==='number'
    && Number.isFinite(target.expected_return_gross) && target.weight<=target.current_weight+1e-8
}
/** R33 closes the seed with its unscored names, and its plan also carries held names outside
 * the seed: those targets have no recommendation row, so they must be holdings (isUnservedHolding). */
function verifyR33Closure(p:ServingPublication,plan:L4PortfolioPlan,rows:Row[]) {
  const c=p.closure, symbols=Object.keys(plan.targets), count=rows.length
  const unscored=c.r33_unscored_missing_prediction_count ?? 0, heldOutside=c.r33_held_outside_seed_prediction_symbols ?? 0
  const rowSymbols=new Set(rows.map(r=>r.symbol))
  const outside=symbols.filter(s=>!rowSymbols.has(s))
  if(!count || p.target_count!==symbols.length || !tally(unscored) || !tally(heldOutside)
    || typeof c.predictions_written!=='number' || c.predictions_written<=0
    || c.prediction_symbol_closure_passed!==true || c.incomplete_active_model_symbols!==0
    || !tally(c.prediction_symbols) || (c.prediction_symbols as number)+(unscored as number)!==c.prediction_seed_symbols
    || c.recommendation_seed_rows!==count || c.recommendation_closed_rows!==count
    || c.recommendation_row_closure_passed!==true || rowSymbols.size!==count
    || outside.some(s=>!isUnservedHolding(plan.targets[s]))
    || (heldOutside as number)>outside.length)throw new Error('premarket_serving_receipt_closure_mismatch')
}
export async function verifyPublicationReceipt(input:{publication:ServingPublication;source:Source;context:Context;
  plan:L4PortfolioPlan;storedSnapshot:string;manifest:Manifest|null;rows:Row[];servingPredictions?:ServingPredictionRow[]}):Promise<void> {
  const {publication:p,source,context,plan,manifest,rows,servingPredictions}=input
  const {checksum,...body}=p
  const hash=await sha256Hex(canonical(body))
  if(hash!==checksum || p.schema_version!=='premarket-serving-publication-v1'
    || p.run_id!==source.run_id || p.signal_date!==source.run_date || p.l3_checksum!==source.checksum
    || p.context_checksum!==context.checksum || p.trade_date!==context.trade_date
    || plan.execution_scope!=='paper' || plan.signal_date!==p.signal_date || plan.plan_id!==p.plan_id
    || plan.policy_identity!==p.policy_identity || input.storedSnapshot!==p.allocation_snapshot_id
    || manifest?.source_run_id!==source.run_id || manifest.signal_date!==source.run_date
    || manifest.snapshot_kind!=='allocation_context')throw new Error('premarket_serving_receipt_identity_mismatch')
  // The plan carries every served row (unselected rows keep weight 0) plus holdings
  // outside the seed; the receipt closure and the D1 readback describe the served rows.
  const c=p.closure, count=Object.keys(plan.targets).length
  if(Object.hasOwn(plan,'r33_projection'))verifyR33Closure(p,plan,rows)
  else if(!count || p.target_count!==count
    || typeof c.predictions_written!=='number' || c.predictions_written<=0
    || c.prediction_symbol_closure_passed!==true || c.incomplete_active_model_symbols!==0
    || c.prediction_seed_symbols!==c.prediction_symbols
    || c.recommendation_seed_rows!==rows.length || c.recommendation_closed_rows!==rows.length
    || c.recommendation_row_closure_passed!==true || !rows.length || !unservedTargetsAreHoldings(plan,rows)
    || new Set(rows.map(r=>r.symbol)).size!==rows.length)throw new Error('premarket_serving_receipt_closure_mismatch')
  const hasServingFields=servingPredictions!==undefined
    || 'predictions_persistence' in c || 'serving_predictions_checksum' in c || 'serving_predictions_count' in c
  if(hasServingFields) {
    const persistence=c.predictions_persistence
    const expectedCount=c.serving_predictions_count
    const expectedChecksum=c.serving_predictions_checksum
    if((persistence!=='learning' && persistence!=='outbox')
      || !Number.isSafeInteger(expectedCount) || (expectedCount as number)<=0
      || typeof expectedChecksum!=='string' || !/^[a-f0-9]{64}$/.test(expectedChecksum)
      || !Array.isArray(servingPredictions) || servingPredictions.length!==expectedCount
      || (await servingPredictionsChecksum(servingPredictions))!==expectedChecksum)
      throw new Error('premarket_serving_receipt_closure_mismatch')
  }
  for(const row of rows) {
    const allocation=JSON.parse(row.alpha_allocation ?? 'null'), target=plan.targets[row.symbol]
    if(!target || !allocation || allocation.plan_id!==plan.plan_id || allocation.policy_identity!==plan.policy_identity
      || allocation.expected_return_owner!=='l4_distribution' || allocation.engine!=='sparse_tangent_inverse_risk'
      || typeof allocation.allocation_weight!=='number' || !Number.isFinite(allocation.allocation_weight)
      || Math.abs(allocation.allocation_weight-target.weight)>1e-10)
      throw new Error('premarket_serving_receipt_plan_readback_mismatch')
  }
}

/** The plan also carries held names outside the seed: a target without a recommendation row must be a holding. */
function unservedTargetsAreHoldings(plan:L4PortfolioPlan,rows:Row[]):boolean {
  const served=new Set(rows.map(r=>r.symbol))
  return Object.entries(plan.targets).every(([symbol,t])=>served.has(symbol) || isUnservedHolding(t))
}

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants (not wired into live flow;
// includes this file's single core.daily_recommendations read per multi-domain single-pass rule).
export const PAPER_PREMARKET_RECEIPT_PLAN_SNAPSHOT_PG_SQL =
  'SELECT allocation_snapshot_id FROM paper.l4_portfolio_plans_v1 ' +
  'WHERE plan_id = $1 AND account_id = 1 AND activated = 1'

export const PAPER_PREMARKET_RECEIPT_MANIFEST_PG_SQL =
  'SELECT source_run_id, signal_date, snapshot_kind ' +
  'FROM paper.allocation_context_manifests_v1 WHERE snapshot_id = $1'

export const CORE_PREMARKET_RECEIPT_DAILY_RECOMMENDATIONS_PG_SQL =
  'SELECT symbol, alpha_allocation FROM core.daily_recommendations WHERE date = $1'

export const PAPER_PREMARKET_RECEIPT_SERVING_PREDICTIONS_PG_SQL =
  'SELECT stock_id, entry_price, stop_loss, target1, target2, forecast_data ' +
  'FROM paper.premarket_serving_predictions_v1 ' +
  'WHERE prediction_date = $1 AND producer_run_id = $2 AND model_name = $3 ' +
  'ORDER BY stock_id ASC'

export async function verifyStoredPublication(env:Bindings,input:{publication:ServingPublication;source:Source;context:Context;plan:L4PortfolioPlan}) {
  const paperDb=paperDomainDatabase(env)
  const stored=await paperDb.prepare(
    'SELECT allocation_snapshot_id FROM l4_portfolio_plans_v1 WHERE plan_id=? AND account_id=1 AND activated=1')
    .bind(input.plan.plan_id).first<{allocation_snapshot_id:string}>()
  if(!stored)throw new Error('premarket_serving_receipt_plan_missing')
  // Card #200 Phase A: authoritative manifest and serving ensemble predictions live on Paper D1 (never read Learning D1).
  const [manifest,result,servingPreds]=await Promise.all([
    paperDb.prepare(
      'SELECT source_run_id,signal_date,snapshot_kind FROM allocation_context_manifests_v1 WHERE snapshot_id=?')
      .bind(stored.allocation_snapshot_id).first<Manifest>(),
    databaseForDataDomain(env,'core').prepare('SELECT symbol,alpha_allocation FROM daily_recommendations WHERE date=?')
      .bind(input.source.run_date).all<Row>(),
    paperDb.prepare(
      'SELECT stock_id,entry_price,stop_loss,target1,target2,forecast_data '
      + 'FROM premarket_serving_predictions_v1 '
      + 'WHERE prediction_date=? AND producer_run_id=? AND model_name=? ORDER BY stock_id')
      .bind(input.source.run_date,input.source.run_id,'ensemble').all<ServingPredictionRow>(),
  ])
  await verifyPublicationReceipt({
    ...input,
    storedSnapshot:stored.allocation_snapshot_id,
    manifest,
    rows:result.results ?? [],
    servingPredictions:servingPreds.results ?? [],
  })
}
