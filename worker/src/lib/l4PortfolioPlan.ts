import { paperExecutionNow } from './paperExecutionScope'
import { premarketPublicationCutoff } from './premarketPublicationWindow'
import { reviewedTarget, type DailyPlanReview } from './paperDailyPlan'
import { l4ReleaseEvidenceError } from './l4ReleaseEvidence'
import { l4OperatingModeError } from './paperStrategyMode'
import { privateL4ResearchAllowed } from './paperExecutionScope'
import type { Bindings } from '../types'
import type { FiveSlotDecision, FiveSlotHolding } from './fiveSlotCapitalAllocator'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperDomainDatabase } from './paperDomainDatabase'
import { paperAccountHeadLock, withDomainTransaction } from './pgDomainTransaction'
import { validateEntryAuthorization, type L4EntryContinuation } from './l4EntryContinuation'
import { WEIGHT_SUPPORT } from './l4NumericContract'
import { decodeExcludedPairs, type ExcludedPairsV2 } from './l4ExcludedPairs'

/**
 * Cloudflare D1 single-row / single-string platform limit is 2,000,000 UTF-8 bytes.
 * These are engineering guards against D1 write failure, not trading parameters (Card #927).
 */
export const L4_PLAN_PAYLOAD_WARN_BYTES = 1_600_000
export const L4_PLAN_PAYLOAD_MAX_BYTES = 1_950_000
export const L4_PLAN_PAYLOAD_SIZE_CRON = 'l4_plan_payload_size'
export const L4_PLAN_PAYLOAD_LOG_TIMEOUT_MS = 2_000

const UTF8_ENCODER = new TextEncoder()

export function utf8ByteLength(text: string): number {
  return UTF8_ENCODER.encode(text).byteLength
}

export interface L4PlanPayloadBlockSize {
  name: string
  bytes: number
}

export function topL4PlanPayloadBlocks(plan: L4PortfolioPlan, limit = 3): L4PlanPayloadBlockSize[] {
  const blocks: L4PlanPayloadBlockSize[] = []
  const raw = plan as unknown as Record<string, unknown>
  for (const [key, value] of Object.entries(raw)) {
    if (value === undefined) continue
    if (key === 'targets' && value && typeof value === 'object' && !Array.isArray(value)) {
      const perSubKey = new Map<string, number>()
      for (const target of Object.values(value as Record<string, unknown>)) {
        if (target && typeof target === 'object' && !Array.isArray(target)) {
          for (const [subKey, subVal] of Object.entries(target as Record<string, unknown>)) {
            if (subVal === undefined) continue
            const subName = `targets.*.${subKey}`
            perSubKey.set(subName, (perSubKey.get(subName) ?? 0) + utf8ByteLength(JSON.stringify(subVal)))
          }
        }
      }
      for (const [name, bytes] of perSubKey.entries()) {
        blocks.push({ name, bytes })
      }
    } else if ((key === 'constraints' || key === 'risk_evidence') && value && typeof value === 'object' && !Array.isArray(value)) {
      for (const [subKey, subVal] of Object.entries(value as Record<string, unknown>)) {
        if (subVal === undefined) continue
        blocks.push({ name: `${key}.${subKey}`, bytes: utf8ByteLength(JSON.stringify(subVal)) })
      }
    } else {
      blocks.push({ name: key, bytes: utf8ByteLength(JSON.stringify(value)) })
    }
  }
  blocks.sort((a, b) => (b.bytes - a.bytes) || (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
  return blocks.slice(0, Math.max(0, limit))
}

export type L4PlanPayloadWriter = 'store_l4_portfolio_plan' | 'premarket_infra_halt_rebuild'

async function logL4PlanPayloadSizeEvent(
  env: Bindings,
  level: 'warn' | 'error',
  plan: L4PortfolioPlan,
  payloadBytes: number,
  writer: L4PlanPayloadWriter,
  timeoutMs = L4_PLAN_PAYLOAD_LOG_TIMEOUT_MS,
): Promise<L4PlanPayloadBlockSize[]> {
  const symbolCount = Object.keys(plan.targets).length
  const topBlocks = topL4PlanPayloadBlocks(plan, 3)
  const topText = topBlocks.map((b) => `${b.name}=${b.bytes}`).join(', ')
  const heading = level === 'error'
    ? 'L4 plan payload exceeded D1 2MB guard limit'
    : 'L4 plan payload approaching D1 2MB limit'
  const message = `${heading}: signal_date=${plan.signal_date} symbols=${symbolCount} bytes=${payloadBytes} top3=[${topText}]`
  const meta = {
    event: level === 'error' ? 'l4_plan_payload_size_rejected' : 'l4_plan_payload_size_warning',
    writer,
    signal_date: plan.signal_date,
    plan_id: plan.plan_id,
    symbol_count: symbolCount,
    payload_bytes: payloadBytes,
    warn_bytes: L4_PLAN_PAYLOAD_WARN_BYTES,
    max_bytes: L4_PLAN_PAYLOAD_MAX_BYTES,
    top_blocks: topBlocks,
  }
  if (level === 'error') {
    console.error(`[l4PlanPayloadSize] ${message}`)
  } else {
    console.warn(`[l4PlanPayloadSize] ${message}`)
  }
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    const opsDb = databaseForDataDomain(env, 'ops')
    const writePromise = opsDb.prepare(`
      INSERT INTO system_logs (level, cron_name, message, meta, created_at)
      VALUES (?, ?, ?, ?, datetime('now'))
    `).bind(level, L4_PLAN_PAYLOAD_SIZE_CRON, message, JSON.stringify(meta)).run()
    if (timeoutMs > 0) {
      await Promise.race([
        writePromise,
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, timeoutMs)
        }),
      ])
    } else {
      await writePromise
    }
  } catch (err) {
    console.warn(`[l4PlanPayloadSize] ops system_logs ${level} write failed:`, err)
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
  return topBlocks
}

/**
 * Hard pre-write UTF-8 byte guard: rejects payloads > 1,950,000 bytes before touching D1,
 * recording a best-effort `error` row in `ops.system_logs` (capped at 2s; never masks error).
 */
export async function assertL4PlanPayloadWithinMaxBytes(
  env: Bindings,
  plan: L4PortfolioPlan,
  payload: string,
  writer: L4PlanPayloadWriter,
  timeoutMs = L4_PLAN_PAYLOAD_LOG_TIMEOUT_MS,
): Promise<number> {
  const payloadBytes = utf8ByteLength(payload)
  if (payloadBytes > L4_PLAN_PAYLOAD_MAX_BYTES) {
    await logL4PlanPayloadSizeEvent(env, 'error', plan, payloadBytes, writer, timeoutMs)
    throw new Error(`l4_plan_payload_too_large:${payloadBytes}`)
  }
  return payloadBytes
}

/**
 * Post-commit best-effort warning emitter: records `warn` in `ops.system_logs` when payload
 * exceeds 1,600,000 UTF-8 bytes without ever delaying or blocking the trading plan write.
 */
export async function warnIfL4PlanPayloadExceedsThreshold(
  env: Bindings,
  plan: L4PortfolioPlan,
  payloadBytes: number,
  writer: L4PlanPayloadWriter,
  timeoutMs = L4_PLAN_PAYLOAD_LOG_TIMEOUT_MS,
): Promise<{ payloadBytes: number; warned: boolean; topBlocks: L4PlanPayloadBlockSize[] }> {
  if (payloadBytes > L4_PLAN_PAYLOAD_WARN_BYTES) {
    const topBlocks = await logL4PlanPayloadSizeEvent(env, 'warn', plan, payloadBytes, writer, timeoutMs)
    return { payloadBytes, warned: true, topBlocks }
  }
  return { payloadBytes, warned: false, topBlocks: [] }
}

export async function guardL4PlanPayloadBeforeWrite(
  env: Bindings,
  plan: L4PortfolioPlan,
  payload: string,
  writer: L4PlanPayloadWriter,
): Promise<{ payloadBytes: number; warned: boolean; topBlocks: L4PlanPayloadBlockSize[] }> {
  const payloadBytes = await assertL4PlanPayloadWithinMaxBytes(env, plan, payload, writer)
  return warnIfL4PlanPayloadExceedsThreshold(env, plan, payloadBytes, writer)
}

export type L4SymbolExposureGroup = { symbols: string[]; cap: number; effective_cap: number; locked_inherited_weight: number }
export type L4WeightedExposureGroup = {
  loadings: Record<string, number>
  lower: number | null
  upper: number | null
  basis: 'invested_weight'
  effective_lower_rhs: number | null
  effective_upper_rhs: number | null
  locked_contribution?: { weight: number; loading_sum: number; lower: number | null; upper: number | null }
  realized_loading?: number | null
}
export type L4ExposureGroup = L4SymbolExposureGroup | L4WeightedExposureGroup

export function isSymbolExposureGroup(group: L4ExposureGroup): group is L4SymbolExposureGroup {
  return Array.isArray((group as L4SymbolExposureGroup).symbols)
}

export interface L4PortfolioPlan {
  hmm_lineage?: import('./hmmLifecycle').HmmLineage
  sealed_execution?: {schema_version:'l4-sealed-execution-v1';rotation_mode:'selected_ready_or_filled';expiry:'retain_until_next_seal';
    exit_rules:Record<string,{mode:'unconditional'|'selected_ready_or_filled'|'retain_until_next_seal';reason:string;expiry?:string;
      credits?:Array<{symbol:string;credit_start:number;credit_end:number}>;
      release?:'proportional_v1';forced_weight?:number;forced_constraints?:string[]}>}
  /** Execution-only overlay. It is not part of the optimizer's sealed proof. */
  execution_review?: DailyPlanReview
  execution_scope?: 'paper' | 'private_research'
  schema_version: 'l4-portfolio-plan-v1' | 'l4-portfolio-plan-v2'
  owner: 'l4_distribution'
  account_anchor: {order_watermark:number;cash:number;positions:Array<{symbol:string;shares:number}>;settlement:{unsettledBuyAmount:number;unsettledSellAmount:number}}
  parent_plan_id: string | null
  plan_id: string
  policy_identity: string
  model_checksum: string
  signal_date: string
  account_id: number
  l3_identity?: Record<string,string>
  nav_at_decision: number
  weights: Record<string, number>
  targets: Record<string, { weight: number; current_weight: number; locked: boolean; expected_return_gross: number | null }>
  forbidden_buys?: string[]
  forbidden_buy_reasons?: Record<string, string>
  risk_limits?: {
    buys_halted?: boolean
    exposure_cap?: number | null
    name_cap?: number | null
    max_positions?: number | null
    min_trade_value?: number | null
  }
  constraints: { exposure_cap: number; name_cap: number; min_weight: number; max_positions: number | null; name_caps?: Record<string,number>; exposure_groups?: Record<string,L4ExposureGroup>;
    membership_groups?:Record<string,{symbols:string[];max_count:number;effective_count:number;inherited_count:number}>;excluded_pairs?:string[][];excluded_pairs_v2?:ExcludedPairsV2 }
  proof: { within_tolerance: boolean; absolute_objective_gap: number; tolerance: number; evaluated_candidate_count: number; preselection: boolean }
  opb: { enabled: boolean; status: string; arm_id: string; effective_digest?: string; arm_inert?: boolean; effective_constraints?: { buy_cost?: number; sell_cost?: number; [key: string]: unknown } }
  /** Card #208 §2.5: omitted when no holding is halted (preserves bit-for-bit parity); present with halted valuation evidence otherwise. */
  halted_holdings?: Array<{
    symbol: string
    price: number
    price_date: string
    raw_price?: number
    exchange_ratio?: number
    cash_refund_per_share?: number
    source: 'halted_last_close'
    halt_start_date: string
    official_source: string
    halted_trading_days?: number
  }>
}

function amount(value: unknown): value is number { return typeof value === 'number' && Number.isFinite(value) }

export function validateL4PortfolioPlan(raw: unknown): L4PortfolioPlan {
  const plan = raw as L4PortfolioPlan
  // forced_arm replays exist only for the learning ledger; never execute or store one.
  if ((plan as any)?.execution_scope === 'counterfactual') throw new Error('l4_counterfactual_plan_cannot_publish')
  if (!plan || (plan.schema_version !== 'l4-portfolio-plan-v1' && plan.schema_version !== 'l4-portfolio-plan-v2') || plan.owner !== 'l4_distribution'
    || plan.account_id !== 1 || !/^\d{4}-\d{2}-\d{2}$/.test(plan.signal_date)
    || !(plan.parent_plan_id === null || /^[a-f0-9]{64}$/.test(plan.parent_plan_id))
    || !/^[a-f0-9]{64}$/.test(plan.model_checksum)
    || !/^[a-f0-9]{64}$/.test(plan.plan_id) || !/^[a-f0-9]{64}$/.test(plan.policy_identity)
    || !amount(plan.nav_at_decision) || plan.nav_at_decision <= 0 || !plan.targets || !plan.weights
    || plan.proof?.within_tolerance !== true || plan.proof.preselection !== false
    || !amount(plan.proof.absolute_objective_gap) || plan.proof.absolute_objective_gap < 0
    || !amount(plan.proof.tolerance) || plan.proof.tolerance <= 0 || plan.proof.tolerance > 1e-8
    || plan.proof.absolute_objective_gap > plan.proof.tolerance) throw new Error('l4_plan_contract_invalid')
  const entries = Object.entries(plan.targets)
  if(plan.sealed_execution) {
    const policy=plan.sealed_execution
    if(policy.schema_version!=='l4-sealed-execution-v1' || policy.rotation_mode!=='selected_ready_or_filled'
      || policy.expiry!=='retain_until_next_seal') throw new Error('l4_sealed_execution_policy_invalid')
    const validForcedConstraints = new Set(['name_cap', 'exposure_group', 'exposure_cap', 'max_positions', 'membership_count'])
    const credits=new Map<string,Array<[number,number]>>()
    for(const [symbol,rule] of Object.entries(policy.exit_rules)) {
      const held=plan.targets[symbol]
      if(!held || held.locked || held.weight>=held.current_weight || !['unconditional','selected_ready_or_filled','retain_until_next_seal'].includes(rule.mode))
        throw new Error('l4_exit_rule_invalid')
      if(rule.release!==undefined && (rule.release!=='proportional_v1' || rule.mode==='unconditional'))
        throw new Error('l4_exit_rule_invalid')
      if(rule.reason==='constraint_excess' && rule.mode!=='unconditional')
        throw new Error('l4_exit_rule_invalid')
      if(rule.forced_weight!==undefined && (rule.mode==='unconditional' || !amount(rule.forced_weight)
        || rule.forced_weight<=0 || rule.forced_weight>=held.current_weight-held.weight))
        throw new Error('l4_exit_rule_invalid')
      if(rule.forced_constraints!==undefined && (!Array.isArray(rule.forced_constraints) || !rule.forced_constraints.length
        || rule.forced_constraints.some(c=>typeof c!=='string' || !validForcedConstraints.has(c))))
        throw new Error('l4_exit_rule_invalid')
      if(rule.mode==='selected_ready_or_filled' && (!rule.credits?.length || rule.expiry!=='retain_until_next_seal')) throw new Error('l4_rotation_credit_missing')
      for(const credit of rule.credits ?? []) {
        const target=plan.targets[credit.symbol]
        const ceiling=target ? Math.max(0,target.weight-target.current_weight)*plan.nav_at_decision : 0
        if(!target || target.locked || !amount(credit.credit_start) || !amount(credit.credit_end)
          || credit.credit_start<0 || credit.credit_end<=credit.credit_start || credit.credit_end>ceiling+1e-6)
          throw new Error('l4_rotation_credit_invalid')
        const ranges=credits.get(credit.symbol) ?? []
        if(ranges.some(([start,end])=>credit.credit_start<end && credit.credit_end>start)) throw new Error('l4_rotation_credit_reused')
        ranges.push([credit.credit_start,credit.credit_end]);credits.set(credit.symbol,ranges)
      }
    }
  }
  const c = plan.constraints
  if (!c || !amount(c.exposure_cap) || c.exposure_cap < 0 || c.exposure_cap > 1
    || !amount(c.name_cap) || c.name_cap < 0 || c.name_cap > 1
    || !amount(c.min_weight) || c.min_weight < 0 || c.min_weight > 1
    || (c.max_positions !== null && (!Number.isSafeInteger(c.max_positions) || c.max_positions < 1))
    || entries.length !== Object.keys(plan.weights).length || entries.length !== plan.proof.evaluated_candidate_count)
    throw new Error('l4_plan_constraints_invalid')
  let sum = 0, count = 0
  for (const [symbol, target] of entries) {
    if (!symbol || !amount(target.weight) || !amount(target.current_weight) || target.current_weight < 0
      || target.weight < 0 || target.weight !== plan.weights[symbol]
      || (target.weight > Math.min(c.name_cap,c.name_caps?.[symbol] ?? 1) + 1e-8 && !target.locked)
      || (target.weight > WEIGHT_SUPPORT && target.weight < c.min_weight - 1e-8 && !target.locked)
      || (target.locked && Math.abs(target.weight - target.current_weight) > 1e-8))
      throw new Error('l4_plan_target_invalid')
    sum += target.weight
    if (target.weight > WEIGHT_SUPPORT) count++
  }
  for (const [id,group] of Object.entries(c.exposure_groups ?? {})) {
    if (!id || !group || typeof group !== 'object' || Array.isArray(group))
      throw new Error('l4_plan_exposure_group_invalid')
    const rawGroup = group as Record<string, unknown>
    const hasOld = 'symbols' in rawGroup || 'cap' in rawGroup
    const hasNew = 'loadings' in rawGroup || 'lower' in rawGroup || 'upper' in rawGroup || 'basis' in rawGroup
    if (hasOld && hasNew) throw new Error('l4_plan_exposure_group_invalid')
    if (hasNew) {
      const loadings = rawGroup.loadings
      if (rawGroup.basis !== 'invested_weight' || !loadings || typeof loadings !== 'object' || Array.isArray(loadings))
        throw new Error('l4_plan_exposure_group_invalid')
      const loadingEntries = Object.entries(loadings as Record<string, unknown>)
      if (!loadingEntries.length || loadingEntries.some(([symbol, value]) => !Object.hasOwn(plan.targets, symbol) || !amount(value)))
        throw new Error('l4_plan_exposure_group_invalid')
      const hasLower = rawGroup.lower !== null && rawGroup.lower !== undefined
      const hasUpper = rawGroup.upper !== null && rawGroup.upper !== undefined
      if ((!hasLower && !hasUpper)
        || (hasLower && !amount(rawGroup.lower))
        || (hasUpper && !amount(rawGroup.upper))
        || (hasLower && hasUpper && (rawGroup.lower as number) > (rawGroup.upper as number)))
        throw new Error('l4_plan_exposure_group_invalid')
      if ((hasLower && !amount(rawGroup.effective_lower_rhs))
        || (!hasLower && rawGroup.effective_lower_rhs !== null && rawGroup.effective_lower_rhs !== undefined)
        || (hasUpper && !amount(rawGroup.effective_upper_rhs))
        || (!hasUpper && rawGroup.effective_upper_rhs !== null && rawGroup.effective_upper_rhs !== undefined))
        throw new Error('l4_plan_exposure_group_invalid')
      if (hasLower) {
        const lb = rawGroup.lower as number
        const rLower = rawGroup.effective_lower_rhs as number
        const cLower = loadingEntries.reduce((total, [symbol, value]) =>
          total + ((value as number) - lb) * (plan.targets[symbol].locked ? plan.targets[symbol].current_weight : 0), 0)
        const expectedRLower = Math.min(0, cLower)
        const lhsLower = loadingEntries.reduce((total, [symbol, value]) =>
          total + ((value as number) - lb) * plan.weights[symbol], 0)
        if (Math.abs(rLower - expectedRLower) > 1e-8 || lhsLower < rLower - 1e-8)
          throw new Error('l4_plan_group_limit_exceeded')
      }
      if (hasUpper) {
        const ub = rawGroup.upper as number
        const rUpper = rawGroup.effective_upper_rhs as number
        const cUpper = loadingEntries.reduce((total, [symbol, value]) =>
          total + ((value as number) - ub) * (plan.targets[symbol].locked ? plan.targets[symbol].current_weight : 0), 0)
        const expectedRUpper = Math.max(0, cUpper)
        const lhsUpper = loadingEntries.reduce((total, [symbol, value]) =>
          total + ((value as number) - ub) * plan.weights[symbol], 0)
        if (Math.abs(rUpper - expectedRUpper) > 1e-8 || lhsUpper > rUpper + 1e-8)
          throw new Error('l4_plan_group_limit_exceeded')
      }
      continue
    }
    const symGroup = group as L4SymbolExposureGroup
    if (!Array.isArray(symGroup.symbols) || !symGroup.symbols.length
      || new Set(symGroup.symbols).size!==symGroup.symbols.length
      || symGroup.symbols.some(symbol=>!Object.hasOwn(plan.targets,symbol))
      || !amount(symGroup.cap) || symGroup.cap<0 || symGroup.cap>1
      || !amount(symGroup.effective_cap) || !amount(symGroup.locked_inherited_weight))
      throw new Error('l4_plan_exposure_group_invalid')
    const locked=symGroup.symbols.reduce((total,symbol)=>total+(plan.targets[symbol].locked?plan.targets[symbol].current_weight:0),0)
    const exposure=symGroup.symbols.reduce((total,symbol)=>total+plan.weights[symbol],0)
    if (Math.abs(symGroup.locked_inherited_weight-locked)>1e-8
      || Math.abs(symGroup.effective_cap-Math.max(symGroup.cap,locked))>1e-8
      || exposure>symGroup.effective_cap+1e-8) throw new Error('l4_plan_group_limit_exceeded')
  }
  for(const group of Object.values(c.membership_groups ?? {})) {
    if(!Array.isArray(group.symbols) || !group.symbols.length || new Set(group.symbols).size!==group.symbols.length
      || group.symbols.some(s=>!plan.targets[s]) || !Number.isSafeInteger(group.max_count) || group.max_count<1)
      throw new Error('l4_membership_group_invalid')
    const inherited=group.symbols.filter(s=>plan.targets[s].locked && plan.targets[s].current_weight>0).length
    if(group.inherited_count!==inherited || group.effective_count!==Math.max(group.max_count,inherited)
      || group.symbols.filter(s=>plan.weights[s]>WEIGHT_SUPPORT).length>group.effective_count) throw new Error('l4_membership_limit_exceeded')
  }
  const targetSymbols = entries.map(([symbol]) => symbol)
  if (plan.schema_version === 'l4-portfolio-plan-v2'
    && (!Object.hasOwn(c, 'excluded_pairs_v2') || c.excluded_pairs_v2 === undefined
      || (Object.hasOwn(c, 'excluded_pairs') && c.excluded_pairs !== undefined))) {
    throw new Error('l4_excluded_pair_invalid')
  }
  for (const pair of decodeExcludedPairs(c, targetSymbols)) {
    const inherited = pair.every(s => plan.targets[s].current_weight > 0)
    if (inherited ? pair.some(s => plan.weights[s] > plan.targets[s].current_weight + 1e-8) : pair.every(s => plan.weights[s] > WEIGHT_SUPPORT))
      throw new Error('l4_pair_limit_exceeded')
  }
  // Locked floor (Wei 11/30): locked holdings above E keep the plan alive without buying headroom; the de-risk
  // owner reduces them to E. Same rule as exposure_groups effective_cap = max(cap, locked inherited weight).
  const lockedExposure = entries.reduce((total,[,target]) => total + (target.locked ? target.current_weight : 0), 0)
  if (sum > Math.max(c.exposure_cap, lockedExposure) + 1e-8 || (c.max_positions !== null && count > c.max_positions))
    throw new Error('l4_plan_portfolio_limit_exceeded')
  if (plan.halted_holdings !== undefined) {
    if (!Array.isArray(plan.halted_holdings) || plan.halted_holdings.length === 0) {
      throw new Error('l4_plan_halted_holdings_invalid')
    }
    const seenHalted = new Set<string>()
    for (const item of plan.halted_holdings) {
      const target = item && typeof item.symbol === 'string' ? plan.targets[item.symbol] : undefined
      const validPriceDate = typeof item?.price_date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(item.price_date)
      const validHaltStart = typeof item?.halt_start_date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(item.halt_start_date)
      // Card #208 (SPEC Appendix #10): EOD/prior-day halts require price_date < signal_date;
      // intraday L4 context refresh on halt day 1 may have halt_start_date > signal_date and price_date <= signal_date (< halt_start_date).
      const validDates = validPriceDate && validHaltStart
        && item.price_date <= plan.signal_date
        && (item.halt_start_date <= plan.signal_date
          ? item.price_date < plan.signal_date
          : item.price_date < item.halt_start_date)
      const validRawPrice = item?.raw_price === undefined || (amount(item.raw_price) && item.raw_price > 0)
      const validRatio = item?.exchange_ratio === undefined || (amount(item.exchange_ratio) && item.exchange_ratio > 0)
      const validRefund = item?.cash_refund_per_share === undefined || (amount(item.cash_refund_per_share) && item.cash_refund_per_share >= 0)
      if (!item || typeof item.symbol !== 'string' || !item.symbol || seenHalted.has(item.symbol)
        || !target || !target.locked
        || !amount(item.price) || item.price <= 0
        || !validRawPrice || !validRatio || !validRefund
        || item.source !== 'halted_last_close'
        || !validDates
        || typeof item.official_source !== 'string'
        || !['official.twse_halt', 'official.tpex_halt', 'official.corporate_suspension'].includes(item.official_source)) {
        throw new Error('l4_plan_halted_holdings_invalid')
      }
      seenHalted.add(item.symbol)
    }
  }
  // Card #231: validate forbidden_buy_reasons when present on v1/v2 plans; legacy plans without it remain readable.
  if (plan.forbidden_buy_reasons !== undefined) {
    const reasons = plan.forbidden_buy_reasons
    if (!reasons || typeof reasons !== 'object' || Array.isArray(reasons) || !Array.isArray(plan.forbidden_buys))
      throw new Error('l4_plan_forbidden_buy_reasons_invalid')
    const forbidden = plan.forbidden_buys
    if (forbidden.some(s => typeof s !== 'string' || !s || !Object.hasOwn(plan.targets, s))
      || new Set(forbidden).size !== forbidden.length)
      throw new Error('l4_plan_forbidden_buy_reasons_invalid')
    const reasonEntries = Object.entries(reasons)
    if (reasonEntries.length !== forbidden.length
      || reasonEntries.some(([s, r]) => typeof r !== 'string' || r.trim().length === 0 || !Object.hasOwn(plan.targets, s))
      || forbidden.some(s => !Object.hasOwn(reasons, s)))
      throw new Error('l4_plan_forbidden_buy_reasons_invalid')
  }
  return plan
}

export async function storeL4PortfolioPlan(env: Bindings, raw: unknown) {
  const envelope = raw as { plan: unknown; canonical_payload: string; allocation_snapshot_id: string }
  if (!/^[a-f0-9]{64}$/.test(envelope?.allocation_snapshot_id)) throw new Error('l4_plan_source_snapshot_missing')
  const plan = validateL4PortfolioPlan(envelope.plan)
  if (plan.execution_review) throw new Error('l4_execution_view_cannot_publish_as_optimizer_plan')
  if (plan.execution_scope==='private_research' && !privateL4ResearchAllowed(env.KV)) throw new Error('l4_private_plan_cannot_publish')
  if (typeof envelope.canonical_payload !== 'string') throw new Error('l4_plan_canonical_payload_missing')
  const sealed = JSON.parse(envelope.canonical_payload)
  // Compare parsed values, not JSON number formatting across Python/JavaScript.
  function stable(value: any): string {
    if (Array.isArray(value)) return '['+value.map(stable).join(',')+']'
    if (value !== null && typeof value === 'object') return '{'+Object.keys(value).sort().map(k=>JSON.stringify(k)+':'+stable(value[k])).join(',')+'}'
    return JSON.stringify(value)
  }
  const { plan_id, ...unsigned } = plan
  const checksum = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(envelope.canonical_payload))))
    .map(b=>b.toString(16).padStart(2,'0')).join('')
  if (checksum !== plan_id || stable(sealed) !== stable(unsigned)) throw new Error('l4_plan_checksum_mismatch')
  const db = paperDomainDatabase(env)
  if(env.PAPER_DAILY_PLAN_OWNER==='premarket_once_v1') {
    const now=paperExecutionNow(),date=new Date(now+8*3600_000).toISOString().slice(0,10)
    const same=await db.prepare('SELECT plan_id FROM l4_portfolio_plans_v1 WHERE account_id=1 AND signal_date=? AND activated=1 LIMIT 1')
      .bind(plan.signal_date).first<{plan_id:string}>()
    if((same && same.plan_id!==plan.plan_id) || (!same && (date<=plan.signal_date || now>=premarketPublicationCutoff(date))))
      throw new Error('daily_plan_optimizer_publication_forbidden')
  }
  const payload = JSON.stringify(plan)
  const anchor=plan.account_anchor
  if (!anchor || !Number.isSafeInteger(anchor.order_watermark) || !amount(anchor.cash) || !Array.isArray(anchor.positions)) throw new Error('l4_plan_account_anchor_missing')
  const payloadBytes = await assertL4PlanPayloadWithinMaxBytes(env, plan, payload, 'store_l4_portfolio_plan')
  await withDomainTransaction(
    env,
    'paper',
    [paperAccountHeadLock(plan.account_id)],
    async () => {
      await db.batch([
        db.prepare('INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,allocation_snapshot_id,payload_json) VALUES(?,?,?,?,?,?) ON CONFLICT(plan_id) DO NOTHING')
          .bind(plan_id, plan.account_id, plan.signal_date, plan.policy_identity, envelope.allocation_snapshot_id, payload),
        db.prepare(`UPDATE l4_portfolio_head_v1 SET plan_id=? WHERE account_id=1 AND plan_id IS ?
      AND EXISTS(SELECT 1 FROM l4_portfolio_plans_v1 WHERE plan_id=? AND payload_json=? AND allocation_snapshot_id=?)
      AND NOT EXISTS(SELECT 1 FROM paper_order_intents WHERE account_id=1 AND status='running')
      AND NOT EXISTS(SELECT 1 FROM paper_exit_intents WHERE account_id=1 AND state='SUBMITTING')
      AND (SELECT COALESCE(MAX(id),0) FROM paper_orders WHERE account_id=1)=?
      AND (SELECT cash FROM paper_accounts WHERE id=1)=?
      AND (SELECT COUNT(*) FROM paper_positions WHERE account_id=1 AND shares>0)=json_array_length(?)
      AND NOT EXISTS(SELECT 1 FROM json_each(?) j LEFT JOIN paper_positions p ON p.account_id=1 AND p.symbol=json_extract(j.value,'$.symbol')
        WHERE p.shares IS NULL OR p.shares<>json_extract(j.value,'$.shares'))
      AND (SELECT COALESCE(SUM(amount),0) FROM paper_settlements WHERE account_id=1 AND settled=0 AND side='buy')=?
      AND (SELECT COALESCE(SUM(amount),0) FROM paper_settlements WHERE account_id=1 AND settled=0 AND side='sell')=?`)
          .bind(plan_id, plan.parent_plan_id, plan_id, payload, envelope.allocation_snapshot_id,anchor.order_watermark,
            anchor.cash,JSON.stringify(anchor.positions),JSON.stringify(anchor.positions),anchor.settlement.unsettledBuyAmount,anchor.settlement.unsettledSellAmount),
        db.prepare('UPDATE l4_portfolio_plans_v1 SET activated=1 WHERE plan_id=? AND EXISTS(SELECT 1 FROM l4_portfolio_head_v1 WHERE plan_id=?)').bind(plan_id,plan_id),
      ])
      const saved = await db.prepare('SELECT payload_json,allocation_snapshot_id FROM l4_portfolio_plans_v1 WHERE plan_id=?')
        .bind(plan_id).first<{ payload_json: string; allocation_snapshot_id: string }>()
      if (!saved || saved.payload_json !== payload || saved.allocation_snapshot_id !== envelope.allocation_snapshot_id)
        throw new Error('l4_plan_immutable_conflict')
      const head = await db.prepare('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1').first<{ plan_id: string }>()
      if (head?.plan_id !== plan_id) throw new Error('l4_plan_concurrent_change_retry')
    },
  )
  await warnIfL4PlanPayloadExceedsThreshold(env, plan, payloadBytes, 'store_l4_portfolio_plan')
  return { status: 'stored', plan_id }
}

export async function readL4PortfolioPlan(env: Bindings, planId?: string): Promise<L4PortfolioPlan | null> {
  const db = paperDomainDatabase(env)
  const statement = planId
    ? db.prepare('SELECT payload_json FROM l4_portfolio_plans_v1 WHERE plan_id=? AND account_id=1 AND activated=1').bind(planId)
    : db.prepare('SELECT p.payload_json FROM l4_portfolio_head_v1 h JOIN l4_portfolio_plans_v1 p ON p.plan_id=h.plan_id WHERE h.account_id=1')
  const row = await statement.first<{ payload_json: string }>()
  return row ? validateL4PortfolioPlan(JSON.parse(row.payload_json)) : null
}

export function planIdFromWatchPoints(points: unknown): string | null {
  if (!Array.isArray(points)) return null
  const ids = points.filter((s): s is string => typeof s === 'string' && s.startsWith('l4_plan:'))
    .map(s => s.slice('l4_plan:'.length))
  if (ids.length === 0) return null
  if (new Set(ids).size !== 1 || !/^[a-f0-9]{64}$/.test(ids[0])) throw new Error('l4_plan_reference_invalid')
  return ids[0]
}

export interface L4ExecutionTargetValueInput {
  plan: Pick<L4PortfolioPlan, 'nav_at_decision' | 'constraints'>
  target: { weight: number } | null | undefined
  nav: number
  nameCap: number
  hardNameCap?: number
  minPositionValue?: number
}

/**
 * Single owner of plan-weight -> execution target value (board#741, Wei 12/21 AQ).
 * When the sealed plan already authorized at least `minPositionValue` at decision NAV
 * (`target.weight + 1e-12 >= plan.constraints.min_weight` and `target.weight * plan.nav_at_decision >= minPositionValue`),
 * floor the execution target value at `minPositionValue` if real-time single-name caps still allow it
 * (`nameCap * nav >= minPositionValue`, and `hardNameCap * nav >= minPositionValue` when provided).
 * Real-time account caps (E, P1/P5/P6, OPB, cash, daily limit, exposure groups) still bind on top.
 */
export function l4ExecutionTargetValue(input: L4ExecutionTargetValueInput): number {
  const weight = input.target?.weight ?? 0
  if (!amount(weight) || weight <= 0 || !amount(input.nav) || input.nav <= 0 || !amount(input.nameCap) || input.nameCap <= 0) {
    return 0
  }
  const base = Math.max(0, Math.min(weight, input.nameCap) * input.nav)
  const minVal = amount(input.minPositionValue) && input.minPositionValue > 0 ? input.minPositionValue : 0
  if (minVal <= 0) return base
  const planNav = input.plan.nav_at_decision
  const minWeight = input.plan.constraints?.min_weight
  const authorizedMin = amount(minWeight)
    && amount(planNav) && planNav > 0
    && weight + 1e-12 >= minWeight
    && weight * planNav >= minVal
  if (!authorizedMin) return base
  const hardCapOk = input.hardNameCap === undefined
    ? true
    : (amount(input.hardNameCap) && input.hardNameCap >= 0 && input.hardNameCap * input.nav >= minVal)
  const riskRoom = input.nameCap * input.nav >= minVal && hardCapOk
  return riskRoom ? Math.max(base, minVal) : base
}

/** Resolve a symbol's execution target value and whether the plan minimum-order floor lifted it above live-NAV base. */
export function l4ExecutionTargetForSymbol(input: {
  plan: L4PortfolioPlan
  symbol: string
  nav: number
  nameCap: number
  hardNameCap?: number
  minPositionValue?: number
}): { baseTargetValue: number; targetValue: number; planMinFloor: boolean } {
  const target = input.plan.execution_review
    ? reviewedTarget(input.plan, input.plan.execution_review, input.symbol)
    : input.plan.targets[input.symbol]
  const baseTargetValue = l4ExecutionTargetValue({
    plan: input.plan,
    target,
    nav: input.nav,
    nameCap: input.nameCap,
    hardNameCap: input.hardNameCap,
  })
  const targetValue = l4ExecutionTargetValue({
    plan: input.plan,
    target,
    nav: input.nav,
    nameCap: input.nameCap,
    hardNameCap: input.hardNameCap,
    minPositionValue: input.minPositionValue,
  })
  return {
    baseTargetValue,
    targetValue,
    planMinFloor: Boolean(target && !target.locked && targetValue > baseTargetValue),
  }
}

/**
 * Minimum-order top-up (Wei 12/07：P7 只縮新買，縮到最小下單額為止，不得變成停買). A budget at or over minPositionValue
 * whose rounding leaves an order under it is raised to the fewest shares worth minPositionValue at the price the gate
 * measures: the limit price for a whole-lot first order (the authorized total, min_position_by_authorized_total), the
 * best ask for an odd-lot order (fills never print below it). The raised budget is that share count at the limit price
 * (what G5 and the sizer read), so it is at most one share over minPositionValue, plus the limit-over-ask gap on an
 * odd lot. It never passes `headroom`; otherwise the budget is unchanged.
 */
export function minOrderTopUpBudget(input: { budget: number; minPositionValue: number; limitPrice: number;
  askPrice: number | null | undefined; headroom: number }): number {
  const { budget, minPositionValue: min, limitPrice: limit, headroom } = input
  const ask = Number(input.askPrice)
  if (![budget, min, limit, ask].every(Number.isFinite) || !(headroom >= 0) || min <= 0 || limit <= 0 || ask <= 0
    || ask > limit || budget < min) return budget
  const wholeLot = Math.floor(budget / (limit * 1000)) >= 1
  const shares = Math.ceil(min / (wholeLot ? limit : ask))
  if (Math.floor(budget / limit) >= shares) return budget
  // shares x limit, nudged one ulp when the division would floor it back to shares - 1.
  let topped = shares * limit
  if (Math.floor(topped / limit) < shares) topped *= 1 + Number.EPSILON
  return topped <= headroom ? topped : budget
}

/** Reconcile the same target against actual fills. Never score or replace names. */
export function l4TargetExecutionDecision(input: {
  plan: L4PortfolioPlan; symbol: string; holdings: FiveSlotHolding[]; nav: number; cash: number;
  dailyRemaining: number; riskExposureCap: number; nameCap: number; maxPositions: number;
  hardVeto: boolean; reservedCash?: number; feeRate: number; minCommission: number;
  continuation?: L4EntryContinuation | null;
  /** risk_config maxSingleNamePct: the hard single-name ceiling a minimum-order top-up may reach (minOrderHeadroom). */
  hardNameCap?: number;
  /** trading:config position.minPositionValue: names a minimum-order authorization, whose continuation it owns. */
  minPositionValue?: number;
}): FiveSlotDecision {
  const p = validateL4PortfolioPlan(input.plan)
  const target = p.execution_review ? reviewedTarget(p,p.execution_review,input.symbol) : p.targets[input.symbol]
  const value = (h: FiveSlotHolding) => h.shares * Number(h.lastPrice ?? h.avgCost)
  if (input.nav <= 0 || input.cash < 0 || input.feeRate < 0 || input.minCommission < 0
    || !Number.isSafeInteger(input.maxPositions) || input.maxPositions < 1) throw new Error('l4_execution_limits_invalid')
  if (![input.nav, input.cash, input.dailyRemaining, input.riskExposureCap, input.nameCap,
    input.feeRate, input.minCommission, input.reservedCash ?? 0, ...input.holdings.map(value)].every(amount))
    throw new Error('l4_execution_account_invalid')
  const held = input.holdings.find(h => h.symbol === input.symbol)
  const current = held ? value(held) : 0
  const invested = input.holdings.reduce((sum, h) => sum + value(h), 0)
  const targetValue = l4ExecutionTargetValue({
    plan: p,
    target,
    nav: input.nav,
    nameCap: input.nameCap,
    hardNameCap: input.hardNameCap,
    minPositionValue: input.minPositionValue,
  })
  const exposure = Math.min(p.constraints.exposure_cap, input.riskExposureCap)
  const free = Math.max(0, input.cash - (input.reservedCash ?? 0))
  const groupRemaining = Object.values(p.constraints.exposure_groups ?? {})
    .filter((group): group is L4SymbolExposureGroup => isSymbolExposureGroup(group) && group.symbols.includes(input.symbol))
    .map(group=>group.effective_cap*input.nav-input.holdings.filter(h=>group.symbols.includes(h.symbol)).reduce((sum,h)=>sum+value(h),0))
  const continuation=input.continuation
  if(continuation) {
    const a=validateEntryAuthorization(continuation.authorization)
    if(a.planId!==p.plan_id || a.review!==p.execution_review?.checksum || a.symbol!==input.symbol
      || paperExecutionNow()>=continuation.continuationUntilMs
      || continuation.filledShares!==held?.shares || continuation.remainingShares!==a.requestedShares-continuation.filledShares)
      throw new Error('l4_entry_continuation_identity_invalid')
  }
  const continuationBudget=continuation ? Math.max(0,continuation.authorization.grossBudget-continuation.grossSpent) : Infinity
  const accountRoom = [continuationBudget,...groupRemaining, exposure*input.nav-invested, input.dailyRemaining,
    free/(1+input.feeRate), free-input.minCommission]
  // Wei 12/07: a minimum-order authorization (its total at most one share over minPositionValue: the entry sizer's
  // top-up, already bounded by minOrderHeadroom) owns its continuation, so the plan target does not cut the topped-up
  // remainder a second time. Any other continuation keeps the plan target as its ceiling. Cash, E, exposure groups and
  // the daily limit bound both (accountRoom).
  const minimumOrderAuthorization = Boolean(continuation && input.minPositionValue != null && input.minPositionValue > 0
    && continuation.authorization.requestedShares*continuation.authorization.maxPrice < input.minPositionValue+continuation.authorization.maxPrice)
  const nameRoom = minimumOrderAuthorization ? Math.max(targetValue-current, continuationBudget) : targetValue-current
  const grossBudget = Math.max(0, Math.min(nameRoom, ...accountRoom))
  const originalTarget = p.targets[input.symbol]
  const zeroedByDailyReview = Boolean(
    p.execution_review
    && !continuation
    && target
    && originalTarget
    && originalTarget.weight > WEIGHT_SUPPORT
    && target.weight === 0,
  )
  const full = !held && input.holdings.filter(h => h.shares>0).length >= input.maxPositions
  const existingDailyPosition = Boolean(p.execution_review && held && held.shares>0 && (!continuation || continuation.remainingShares<=0))
  const blocked = !target || target.locked || input.hardVeto || full || grossBudget<=0 || existingDailyPosition
  return { symbol: input.symbol, action: blocked ? 'skip' : held ? 'add' : 'buy',
    reason: !target ? 'l4_target_missing' : target.locked ? 'l4_target_locked' : input.hardVeto ? 'l4_hard_risk_veto'
      : existingDailyPosition ? 'daily_plan_existing_position'
      : zeroedByDailyReview && grossBudget<=0 ? 'l4_target_zeroed_by_daily_review'
      : full ? 'l4_unsold_position_capacity' : grossBudget<=0 ? 'l4_target_met_or_cash_reserved' : 'l4_target_reconciliation',
    budgetCap: blocked ? 0 : grossBudget, targetPositionValue: targetValue, currentPositionValue: current,
    // The same account room without the plan's name target, capped at maxSingleNamePct (Wei 12/07 minimum-order top-up).
    ...(input.hardNameCap === undefined ? {} : { minOrderHeadroom: blocked || !(input.hardNameCap >= 0) ? 0
      : Math.max(0, Math.min(input.hardNameCap*input.nav-current, ...accountRoom)) }),
    targetExposure: exposure, targetSlotValue: targetValue, confidenceMultiplier: 1,
    slotFloorRatio: 0, slotFloorBudget: 0, slotFloorReasons: [], replaceSymbol: null }
}

export function planIdFromAllocation(raw: unknown): string | null {
  const value = typeof raw === 'string' ? JSON.parse(raw) : raw
  if (!value || typeof value !== 'object' || (value as any).expected_return_owner !== 'l4_distribution') return null
  const id = (value as any).plan_id
  if (typeof id !== 'string' || !/^[a-f0-9]{64}$/.test(id)) throw new Error('l4_plan_reference_missing')
  return id
}

export function l4TargetExitShares(input: {
  plan: L4PortfolioPlan; symbol: string; shares: number; price: number; nav: number; minTradeValue: number; originalShares?:number;
  rotationSatisfied?:boolean; rotationCoverage?:number;
}): number {
  const p = validateL4PortfolioPlan(input.plan)
  const target = p.execution_review ? reviewedTarget(p,p.execution_review,input.symbol) : p.targets[input.symbol]
  if (!target || target.locked) return 0
  const exitRule=p.sealed_execution?.exit_rules[input.symbol]
  const riskReduced=target.weight<p.targets[input.symbol].weight
  if (!Number.isSafeInteger(input.shares) || input.shares < 0 || !amount(input.price) || input.price <= 0
    || !amount(input.nav) || input.nav <= 0) throw new Error('l4_target_exit_units_invalid')
  if (exitRule && !riskReduced && exitRule.mode !== 'unconditional' && exitRule.release === 'proportional_v1') {
    const rawCov = input.rotationCoverage !== undefined ? input.rotationCoverage : (input.rotationSatisfied ? 1 : 0)
    const clampedCov = Number.isFinite(rawCov) ? Math.max(0, Math.min(1, rawCov)) : 0
    const effCov = exitRule.mode === 'selected_ready_or_filled' ? clampedCov : 0
    if (effCov >= 1 - 1e-9 && target.weight === 0) return input.shares
    const anchor = p.account_anchor?.positions.find(row => row.symbol === input.symbol)
    let ref: number
    let refWeight: number
    let desiredFinal: number
    if (p.execution_review) {
      refWeight = anchor && anchor.shares > 0 ? target.current_weight : p.targets[input.symbol].weight
      const refShares = anchor && anchor.shares > 0 ? anchor.shares : input.originalShares
      if (target.weight >= refWeight || !Number.isSafeInteger(refShares) || (refShares ?? 0) <= 0 || refWeight <= 0) return 0
      ref = refShares!
      desiredFinal = target.weight === 0 ? 0 : Math.floor(ref * target.weight / refWeight)
    } else {
      refWeight = target.current_weight
      if (target.weight >= refWeight || refWeight <= 0) return 0
      ref = (anchor && anchor.shares > 0) ? anchor.shares
        : (Number.isSafeInteger(input.originalShares) && (input.originalShares ?? 0) > 0 ? input.originalShares! : input.shares)
      desiredFinal = target.weight === 0 ? 0 : Math.floor(input.nav * target.weight / input.price)
    }
    const maxPlanReduction = Math.max(0, input.shares - desiredFinal)
    if (maxPlanReduction <= 0) return 0
    const totalRef = Math.max(0, ref - desiredFinal)
    const forcedRef = exitRule.forced_weight
      ? Math.min(totalRef, Math.ceil(ref * exitRule.forced_weight / refWeight))
      : 0
    const allowedSold = forcedRef + Math.floor((totalRef - forcedRef) * effCov)
    const desiredNow = ref - allowedSold
    let reduction = Math.min(maxPlanReduction, Math.max(0, input.shares - desiredNow))
    const minShares = input.minTradeValue > 0 ? Math.ceil(input.minTradeValue / input.price) : 0
    const forcedPending = forcedRef > 0 && input.shares > ref - forcedRef
    if (forcedPending) {
      // Wei 12/11 S5: raise forced portion to minPositionValue (30k), never exceeding total planned reduction.
      reduction = Math.max(reduction, Math.min(maxPlanReduction, minShares))
      const remain = input.shares - reduction
      if (remain > 0 && remain * input.price < input.minTradeValue && desiredFinal === 0) {
        reduction = input.shares
      }
      return reduction
    }
    if (reduction <= 0) return 0
    if (reduction < minShares && reduction < maxPlanReduction) return 0
    const remain = input.shares - reduction
    if (remain > 0 && remain * input.price < input.minTradeValue) {
      if (desiredFinal === 0) {
        if (effCov >= 1 - 1e-9) return input.shares
        const shrunk = Math.max(0, input.shares - minShares)
        return shrunk >= minShares && shrunk * input.price >= input.minTradeValue ? shrunk : 0
      }
      const shrunk = Math.max(0, input.shares - minShares)
      return shrunk >= minShares && shrunk * input.price >= input.minTradeValue ? shrunk : 0
    }
    return reduction * input.price >= input.minTradeValue || remain === 0 ? reduction : 0
  }
  if(exitRule && !riskReduced && exitRule.mode!=='unconditional' && !input.rotationSatisfied) return 0
  if (target.weight === 0) return input.shares
  let desiredShares: number
  if (p.execution_review) {
    // A price rally alone is not a new reduction instruction. Use the original
    // decision's holding quantities; partial fills only reduce the remaining gap.
    const anchor=p.account_anchor?.positions.find(row=>row.symbol===input.symbol)
    const referenceWeight=anchor && anchor.shares>0 ? target.current_weight : p.targets[input.symbol].weight
    const referenceShares=anchor && anchor.shares>0 ? anchor.shares : input.originalShares
    if (target.weight>=referenceWeight || !Number.isSafeInteger(referenceShares) || (referenceShares ?? 0)<=0) return 0
    if (referenceWeight<=0) return 0
    desiredShares=Math.floor(referenceShares! * target.weight/referenceWeight)
  } else desiredShares = Math.floor(input.nav * target.weight / input.price)
  const reduction = Math.max(0, input.shares-desiredShares)
  return reduction * input.price >= input.minTradeValue ? reduction : 0
}

/** A model/config cutover invalidates old targets without disabling hard exits. */
export async function assertL4PlanCurrentPolicy(env: Bindings, plan: L4PortfolioPlan, config: { l4Distribution?: { artifact: Record<string,unknown>; opb?: Record<string,unknown>; operating_mode?: unknown } }) {
  if (plan.execution_scope==='private_research' && !privateL4ResearchAllowed(env.KV)) throw new Error('l4_private_plan_cannot_execute')
  const artifact=config.l4Distribution?.artifact as any
  if (!artifact || artifact.model_checksum!==plan.model_checksum) throw new Error('l4_plan_config_model_changed')
  if (plan.execution_scope!=='private_research') {
    const error=l4ReleaseEvidenceError(artifact) ?? l4OperatingModeError(config.l4Distribution)
    if (error) throw new Error(error)
  }
  if (config.l4Distribution?.opb?.enabled===true && config.l4Distribution.opb.approved_policy_identity!==plan.policy_identity) throw new Error('l4_plan_policy_changed')
  const pointer=await databaseForDataDomain(env,'learning').prepare(
    'SELECT artifact_id,cohort_id,payload_checksum,base_artifact_set_checksum FROM active8_ensemble_pointer_v1 WHERE singleton_id=1')
    .first<Record<string,string>>()
  if (!pointer || !['artifact_id','cohort_id','payload_checksum','base_artifact_set_checksum'].every(k=>
    pointer[k]===artifact.l3_identity?.[k] && pointer[k]===plan.l3_identity?.[k])) throw new Error('l4_plan_paired_l3_changed')
}

/** Targets include held names; only a positive target gap belongs in buy debate. */
export function l4HasTargetBuyGap(
  plan: L4PortfolioPlan,
  symbol: string,
  actual?: { nav: number; shares: number; price: number; minPositionValue?: number; nameCap?: number; hardNameCap?: number },
): boolean {
  const target=plan.execution_review ? reviewedTarget(plan,plan.execution_review,symbol) : plan.targets[symbol]
  if (!target || target.locked) return false
  if (actual) {
    if (![actual.nav,actual.shares,actual.price].every(amount) || actual.nav<=0 || actual.price<=0
      || !Number.isSafeInteger(actual.shares) || actual.shares<0) throw new Error('l4_buy_gap_account_invalid')
    const targetValue = l4ExecutionTargetValue({
      plan,
      target,
      nav: actual.nav,
      nameCap: actual.nameCap ?? 1,
      hardNameCap: actual.hardNameCap,
      minPositionValue: actual.minPositionValue,
    })
    return Math.floor(targetValue / actual.price) > actual.shares
  }
  return target.weight>target.current_weight+1e-7
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants & concurrency lock contract
// (additive only; D1 runtime untouched).
// Concurrency Lock Contract (SPEC「同時寫入的規則」#2–#4 + Batch Rule #5):
// Shared Paper account writers across batches: `l4PortfolioPlan.ts`, `paperDailyPlan.ts`,
// `l4Replan.ts`, `premarketInfraHaltRebuild.ts`, `p5Recovery.ts`, `paperOrderIntent.ts`,
// `paperEntryTasks.ts`, `paperExitTasks.ts`, `paperSellTransaction.ts`, `paperSettlementTasks.ts`,
// `paperCorporateActions.ts`, `paperWorkerTasks.ts`, `paperSwingRuntime.ts`, `pendingBuyStore.ts`,
// `routes/paper.ts`.
// Every PG plan-publication transaction MUST execute `L4_PORTFOLIO_PLAN_LOCK_TIMEOUT_PG_SQL` and
// `L4_PORTFOLIO_PLAN_HEAD_FOR_UPDATE_PG_SQL` as standalone first statements (fail closed if 0 rows)
// before mutating `l4_portfolio_plans_v1` / `l4_portfolio_head_v1`.
// Multi-domain lock acquisition order: ops -> paper -> learning, ascending key within each domain.
export const L4_PORTFOLIO_PLAN_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

export const L4_PORTFOLIO_PLAN_HEAD_FOR_UPDATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE'

export const L4_PORTFOLIO_PLAN_LOG_PAYLOAD_SIZE_PG_SQL =
  'INSERT INTO ops.system_logs (level, cron_name, message, meta, created_at) ' +
  "VALUES ($1, $2, $3, $4, to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'))"

export const L4_PORTFOLIO_PLAN_ACTIVATED_FOR_SIGNAL_DATE_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_plans_v1 ' +
  'WHERE account_id = 1 AND signal_date = $1 AND activated = 1 ORDER BY legacy_rowid ASC, plan_id ASC LIMIT 1'

export const L4_PORTFOLIO_PLAN_INSERT_PG_SQL =
  'INSERT INTO paper.l4_portfolio_plans_v1 (plan_id, account_id, signal_date, policy_identity, allocation_snapshot_id, payload_json) ' +
  'VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (plan_id) DO NOTHING'

export const L4_PORTFOLIO_PLAN_CAS_HEAD_PG_SQL = `UPDATE paper.l4_portfolio_head_v1
  SET plan_id = $1
  WHERE account_id = 1 AND plan_id IS NOT DISTINCT FROM $2::text
    AND EXISTS (SELECT 1 FROM paper.l4_portfolio_plans_v1 WHERE plan_id = $3 AND payload_json = $4 AND allocation_snapshot_id = $5)
    AND NOT EXISTS (SELECT 1 FROM paper.paper_order_intents WHERE account_id = 1 AND status = 'running')
    AND NOT EXISTS (SELECT 1 FROM paper.paper_exit_intents WHERE account_id = 1 AND state = 'SUBMITTING')
    AND (SELECT COALESCE(MAX(id), 0) FROM paper.paper_orders WHERE account_id = 1) = $6
    AND (SELECT cash FROM paper.paper_accounts WHERE id = 1) = $7
    AND (SELECT COUNT(*) FROM paper.paper_positions WHERE account_id = 1 AND shares > 0) = sv_compat.json_array_length($8::text)
    AND NOT EXISTS (
      SELECT 1 FROM jsonb_array_elements($9::text::jsonb) AS j(value)
      LEFT JOIN paper.paper_positions p ON p.account_id = 1 AND p.symbol = (j.value ->> 'symbol')
      WHERE p.shares IS NULL OR p.shares <> CAST(j.value ->> 'shares' AS BIGINT)
    )
    AND (SELECT COALESCE(SUM(amount), 0.0) FROM paper.paper_settlements WHERE account_id = 1 AND settled = 0 AND side = 'buy') = $10
    AND (SELECT COALESCE(SUM(amount), 0.0) FROM paper.paper_settlements WHERE account_id = 1 AND settled = 0 AND side = 'sell') = $11`

export const L4_PORTFOLIO_PLAN_ACTIVATE_PG_SQL =
  'UPDATE paper.l4_portfolio_plans_v1 SET activated = 1 ' +
  'WHERE plan_id = $1 AND EXISTS (SELECT 1 FROM paper.l4_portfolio_head_v1 WHERE plan_id = $2)'

export const L4_PORTFOLIO_PLAN_READ_PAYLOAD_AND_SNAPSHOT_PG_SQL =
  'SELECT payload_json, allocation_snapshot_id FROM paper.l4_portfolio_plans_v1 WHERE plan_id = $1'

export const L4_PORTFOLIO_PLAN_READ_HEAD_PG_SQL =
  'SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = 1'

export const L4_PORTFOLIO_PLAN_READ_ACTIVATED_BY_ID_PG_SQL =
  'SELECT payload_json FROM paper.l4_portfolio_plans_v1 WHERE plan_id = $1 AND account_id = 1 AND activated = 1'

export const L4_PORTFOLIO_PLAN_READ_ACTIVE_HEAD_PAYLOAD_PG_SQL =
  'SELECT p.payload_json FROM paper.l4_portfolio_head_v1 h ' +
  'JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = h.plan_id WHERE h.account_id = 1'

export const L4_PORTFOLIO_PLAN_ACTIVE8_POINTER_PG_SQL =
  'SELECT artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum ' +
  'FROM learning.active8_ensemble_pointer_v1 WHERE singleton_id = 1'
