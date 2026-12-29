import {readSwingState} from './paperSwingLifecycle'
import {SWING_POLICY_VERSION} from './paperSwingPolicy'
import { readL4ExecutionPlan,dailyPlanOwner } from './paperDailyPlanRuntime'
import type { Bindings } from '../types'
import { paperDomainDatabase } from './paperDomainDatabase'
import { validateL4PortfolioPlan } from './l4PortfolioPlan'
import { getPrevTradingDay } from './paperMarketData'
import { databaseForDataDomain } from './dataDomainRegistry'
import { paperAccountId } from './paperExecutionScope'

export type L4AccountRewardResult = {
  status: 'disabled' | 'unavailable' | 'recorded'
  reason: string
  learning_eligible: boolean
  receipt_id?: string
}

/** Record the entire executed account, including cash and unsuccessful intents. */
export async function recordL4AccountReward(env: Bindings, day: string, endNav: number): Promise<L4AccountRewardResult> {
  const config = await env.KV.get('trading:config','json') as { l4Distribution?: unknown } | null
  if (!config?.l4Distribution) return { status: 'disabled', reason: 'l4_distribution_disabled', learning_eligible: false }
  if (!Number.isFinite(endNav) || endNav <= 0) throw new Error('l4_reward_nav_invalid')
  const previousSession = await getPrevTradingDay(databaseForDataDomain(env,'core'), env.KV, day)
  const db = paperDomainDatabase(env)
  const accountId = paperAccountId()
  const unavailable = (reason: string): L4AccountRewardResult => {
    console.warn(`[L4Reward] ${day} receipt unavailable: ${reason}`)
    return { status: 'unavailable', reason, learning_eligible: false }
  }
  const { results } = await db.prepare('SELECT payload_json,created_at FROM l4_portfolio_plans_v1 WHERE account_id=? AND activated=1 AND signal_date=? ORDER BY rowid')
    .bind(accountId,previousSession).all<{ payload_json: string; created_at: string }>()
  // Account valuation remains valid without an attributable policy session.
  // A missing plan never creates a receipt; a late one is audit-only (complete:false).
  if (!results.length) return unavailable('l4_reward_session_plan_missing')
  const plans = results.map(row => validateL4PortfolioPlan(JSON.parse(row.payload_json)))
  const first = plans[0]
  const sessionOpen = Date.parse(day+'T09:00:00+08:00')
  const publicationTimes = results.map(row => Date.parse(row.created_at.replace(' ', 'T')+'Z'))
  if (publicationTimes.some(time => !Number.isFinite(time))) throw new Error('l4_reward_plan_publication_time_invalid')
  const publishedLate = publicationTimes[0] >= sessionOpen
  if (dailyPlanOwner(env)) {
    const head = await db.prepare('SELECT checksum FROM paper_daily_plan_heads_v1 WHERE account_id=? AND trade_date=?')
      .bind(accountId,day).first<{checksum:string}>()
    if (!head) return unavailable('l4_reward_daily_plan_not_finalized')
  }
  const dailyReview=dailyPlanOwner(env) ? (await readL4ExecutionPlan(env,undefined,day))?.execution_review : null
  if(dailyPlanOwner(env) && (!dailyReview || plans.length!==1 || dailyReview.planId!==first.plan_id)) {
    if (publishedLate) return unavailable('l4_reward_plan_published_after_session_open')
    throw new Error('l4_reward_daily_plan_lineage_incomplete')
  }
  const lateReason = publishedLate ? 'l4_reward_plan_published_after_session_open'
    : dailyReview && dailyReview.finalizedAtMs >= sessionOpen ? 'l4_reward_plan_finalized_after_session_open' : null
  const policies = new Set(plans.map(plan => `${plan.policy_identity}:${plan.opb.arm_id}`))
  const manual = await db.prepare("SELECT COUNT(*) AS n FROM paper_orders WHERE account_id=? AND source='manual' AND date(created_at,'+8 hours')=?")
    .bind(accountId,day).first<{n:number}>()
  let mixedExecution=false
  if(env.PAPER_INTRADAY_ENTRY_OWNER===SWING_POLICY_VERSION) {
    const {results:holdings}=await db.prepare('SELECT trade_lifecycle_json FROM paper_positions WHERE account_id=? AND shares>0').bind(accountId).all<{trade_lifecycle_json:string}>()
    mixedExecution=holdings.some(p=>!readSwingState(p.trade_lifecycle_json))
    const {results:trades}=await db.prepare("SELECT note FROM paper_orders WHERE account_id=? AND date(created_at,'+8 hours')=?").bind(accountId,day).all<{note:string}>()
    mixedExecution ||= trades.some(row=>{
      try {const n=JSON.parse(row.note);return n.execution_policy!==SWING_POLICY_VERSION} catch {return true}
    })
  }
  const receipt = { receipt_id: `${first.plan_id}:${day}`, known_date: day,
    execution_policy:env.PAPER_INTRADAY_ENTRY_OWNER ?? 'legacy',daily_review_checksum:dailyReview?.checksum ?? null,
    policy_identity: first.policy_identity, arm_id: first.opb.arm_id,
    // Policy v2 plans carry the arm's effective limits; v1 payloads stay byte-identical.
    ...(first.opb.effective_digest!==undefined ? {effective_digest:first.opb.effective_digest,arm_inert:first.opb.arm_inert===true} : {}),
    reward_kind: 'complete_policy_account_net_return', complete: lateReason===null && policies.size===1 && Number(manual?.n ?? 0)===0 && !mixedExecution,
    start_nav: first.nav_at_decision, end_nav: endNav,
    reward: endNav/first.nav_at_decision-1, plan_ids: plans.map(plan=>plan.plan_id),
    includes_cash: true, includes_costs: true, includes_failed_orders: true,
    reason: lateReason ?? (mixedExecution ? 'mixed_execution_policy' : policies.size!==1 ? 'mixed_policy_session' : Number(manual?.n ?? 0)>0 ? 'manual_trades_in_session' : 'complete_account') }
  const payload = JSON.stringify(receipt)
  await db.prepare('INSERT INTO l4_policy_account_rewards_v1(receipt_id,known_date,policy_identity,payload_json) VALUES(?,?,?,?) ON CONFLICT(receipt_id) DO NOTHING')
    .bind(receipt.receipt_id,day,receipt.policy_identity,payload).run()
  const saved = await db.prepare('SELECT payload_json FROM l4_policy_account_rewards_v1 WHERE receipt_id=?')
    .bind(receipt.receipt_id).first<{payload_json:string}>()
  if (saved?.payload_json!==payload) throw new Error('l4_reward_snapshot_changed_requires_reconciliation')
  return {status:'recorded', reason:receipt.reason, learning_eligible:receipt.complete, receipt_id:receipt.receipt_id}
}

// Card #957 (P4 paper Phase 1 Batch 957-ng): PG-native SQL constants (additive only; D1 runtime untouched).
// `l4_policy_account_rewards_v1` has a single writer file (`l4AccountReward.ts`); insert is `ON CONFLICT (receipt_id) DO NOTHING` (`single_row`).
export const L4_REWARD_ACTIVATED_PLANS_PG_SQL =
  'SELECT payload_json, created_at FROM paper.l4_portfolio_plans_v1 ' +
  'WHERE account_id = $1 AND activated = 1 AND signal_date = $2 ORDER BY legacy_rowid ASC, plan_id ASC'

export const L4_REWARD_DAILY_PLAN_HEAD_PG_SQL =
  'SELECT checksum FROM paper.paper_daily_plan_heads_v1 WHERE account_id = $1 AND trade_date = $2'

export const L4_REWARD_MANUAL_ORDERS_COUNT_PG_SQL =
  "SELECT COUNT(*) AS n FROM paper.paper_orders WHERE account_id = $1 AND source = 'manual' " +
  "AND sv_compat.sqlite_date(sv_compat.sqlite_datetime(created_at, '+8 hours')) = $2"

export const L4_REWARD_HOLDINGS_LIFECYCLE_PG_SQL =
  'SELECT trade_lifecycle_json FROM paper.paper_positions WHERE account_id = $1 AND shares > 0'

export const L4_REWARD_DAY_ORDER_NOTES_PG_SQL =
  'SELECT note FROM paper.paper_orders WHERE account_id = $1 ' +
  "AND sv_compat.sqlite_date(sv_compat.sqlite_datetime(created_at, '+8 hours')) = $2"

export const L4_REWARD_INSERT_RECEIPT_PG_SQL =
  'INSERT INTO paper.l4_policy_account_rewards_v1 (receipt_id, known_date, policy_identity, payload_json) ' +
  'VALUES ($1, $2, $3, $4) ON CONFLICT (receipt_id) DO NOTHING'

export const L4_REWARD_READ_RECEIPT_PG_SQL =
  'SELECT payload_json FROM paper.l4_policy_account_rewards_v1 WHERE receipt_id = $1'
