/** /v1/opb: is the online portfolio bandit learning (p4_sources.md §4). Per signal date the chosen arm and status
 * from the plan's $.opb (json_extract only: payloads are 0.8-1.7 MB), the account reward receipts, the arm replay
 * of the current context (v2 reads l4_opb_arm_replay_v1; v3 reads l4_opb_arm_replay_v2), and the LinUCB reward ledger.
 * Counts only, no trading judgment.
 * Definitions (p4 open questions 6 and 7, simplest stored reading; the owner may change them):
 * - arm share: the arm's signal dates ÷ signal dates with a plan (one plan per date: activated, then newest).
 * - clip rate: dates with $.opb.arm_inert = 1 (risk limits collapsed every arm into one effective group) ÷ plan
 *   dates. effective_groups and arm_count are served per date for the 1 − groups ÷ arms reading.
 * - reward receipts: receipts with known_date in the window, and how many are complete (learnable); account receipts
 *   are audit-only for v2/v3 — v2 learns from l4_opb_arm_replay_v1 and v3 learns from l4_opb_arm_replay_v2. */
import { addDays, twDate, type MonitoringEnv } from './env'
import { PAPER_ACCOUNT_ID } from './paperNav'

const PLANS_SQL = `SELECT plan_id, signal_date, activated, created_at,
       json_extract(payload_json, '$.opb.enabled') AS enabled, json_extract(payload_json, '$.opb.arm_id') AS arm_id,
       json_extract(payload_json, '$.opb.status') AS status, json_extract(payload_json, '$.opb.arm_inert') AS arm_inert,
       json_array_length(payload_json, '$.opb.effective_groups') AS effective_groups,
       json_extract(payload_json, '$.opb.context_identity') AS context_identity,
       json_extract(payload_json, '$.opb.schema_version') AS schema_version,
       payload_json -> '$.opb.arm_statistics' AS arm_statistics_json
  FROM l4_portfolio_plans_v1 WHERE account_id = ? AND signal_date >= ?`
// known_date has no index (WHERE known_date >= ? is a SCAN): read the rowid tail instead. One receipt per trading
// day and inserts never conflict-skip a rowid, so the last `days` rowids hold every receipt of a `days`-day window.
const RECEIPTS_SQL = `SELECT receipt_id, known_date, policy_identity,
       json_extract(payload_json, '$.arm_id') AS arm_id, json_extract(payload_json, '$.complete') AS complete,
       json_extract(payload_json, '$.reason') AS reason, json_extract(payload_json, '$.reward') AS reward,
       json_extract(payload_json, '$.arm_inert') AS arm_inert
  FROM l4_policy_account_rewards_v1 WHERE rowid > (SELECT MAX(rowid) FROM l4_policy_account_rewards_v1) - ?`
export const REPLAY_V1_SQL = `SELECT signal_date, known_date, arm_id, arm_return, base_return, delta, arm_inert, status
  FROM l4_opb_arm_replay_v1 WHERE context_identity = ? AND signal_date >= ?`
export const REPLAY_V2_SQL = `SELECT signal_date, session_offset, known_date, arm_id, row_kind, status, arm_piece, base_piece, market_piece, delta
  FROM l4_opb_arm_replay_v2 WHERE context_identity = ? AND signal_date >= ?`
// Benchmark / diagnostic / test-only single-DB lookup (board#782): MUST NOT be used to resolve the
// live context in production (`ORDER BY context_identity ASC` is a deterministic hex lexicographical
// tie-break, not active-context authority; prod opbReport() resolves the active context from
// PAPER_DB.l4_portfolio_plans_v1 and binds it into REPLAY_V2_SQL).
// Uses idx_l4_opb_arm_replay_v2_signal_date(signal_date, context_identity) via two O(1) covering-index
// SEARCH seeks (zero SCAN, zero TEMP B-TREE) and fetches the window in PK order.
export const REPLAY_V2_LATEST_CONTEXT_SQL = `SELECT r.signal_date, r.session_offset, r.known_date, r.arm_id, r.row_kind, r.status,
       r.arm_piece, r.base_piece, r.market_piece, r.delta
  FROM l4_opb_arm_replay_v2 r
 WHERE r.context_identity = (
   SELECT context_identity
     FROM l4_opb_arm_replay_v2
    WHERE signal_date = (SELECT MAX(signal_date) FROM l4_opb_arm_replay_v2)
    ORDER BY context_identity ASC
    LIMIT 1
 )
   AND r.signal_date >= ?
 ORDER BY r.signal_date, r.arm_digest, r.session_offset`
const LEDGER_SQL = `SELECT arm_id, context_hash, samples, reward_sum, reward_mean, last_reward_at, updated_at
  FROM meta_reward_ledger WHERE policy_id = 'LinUCB'`

export function replayTableForSchema(schemaVersion: string | null | undefined): 'v1' | 'v2' {
  if (!schemaVersion) return 'v1'
  const match = /^l4-opb-selection-arms-v(\d+)$/.exec(schemaVersion)
  if (match && Number(match[1]) >= 3) return 'v2'
  return 'v1'
}

type PlanRow = { plan_id: string; signal_date: string; activated: number; created_at: string; enabled: number | null
  arm_id: string | null; status: string | null; arm_inert: number | null; effective_groups: number | null
  context_identity: string | null; schema_version: string | null; arm_statistics_json: string | null }
type ArmStatistics = Record<string, { samples?: number; effective_samples?: number; mean?: number | null; lower_bound?: number | null }>
type LedgerRow = { arm_id: string; context_hash: string; samples: number; reward_sum: number; reward_mean: number | null
  last_reward_at: string | null; updated_at: string }

const ratio = (part: number, whole: number) => whole > 0 ? Math.round(part / whole * 1e4) / 1e4 : null

function armStatistics(text: string | null): ArmStatistics {
  try { return text ? JSON.parse(text) as ArmStatistics : {} } catch { return {} }
}

/** arm_inert / fixed_policy / forced plans store `$.opb.arm_statistics = {}`: the statistics are the newest plan's that
 * has any, with its date and context (statistics are per context, so they may predate the current one). */
export function latestArmStatistics(daily: Pick<PlanRow, 'signal_date' | 'context_identity' | 'arm_statistics_json'>[]) {
  for (let i = daily.length - 1; i >= 0; i -= 1) {
    const stats = armStatistics(daily[i].arm_statistics_json)
    if (Object.keys(stats).length) return { signal_date: daily[i].signal_date, context_identity: daily[i].context_identity, stats }
  }
  return { signal_date: null, context_identity: null, stats: {} as ArmStatistics }
}

export async function opbReport(env: MonitoringEnv, nowMs: number, days: number) {
  const since = addDays(twDate(nowMs), -(days - 1))
  const [plans, receipts, ledger] = await Promise.all([
    env.PAPER_DB.prepare(PLANS_SQL).bind(PAPER_ACCOUNT_ID, since).all<PlanRow>(),
    env.PAPER_DB.prepare(RECEIPTS_SQL).bind(days).all<Record<string, unknown>>(),
    env.LEARNING_DB.prepare(LEDGER_SQL).all<LedgerRow>(),
  ])
  const byDate = new Map<string, PlanRow>()
  for (const plan of plans.results ?? []) {
    const held = byDate.get(plan.signal_date)
    if (!held || plan.activated > held.activated || (plan.activated === held.activated && plan.created_at > held.created_at)) byDate.set(plan.signal_date, plan)
  }
  const daily = [...byDate.values()].sort((a, b) => a.signal_date.localeCompare(b.signal_date))
  const latest = daily.at(-1)
  const replayTable = replayTableForSchema(latest?.schema_version)
  const replaySql = replayTable === 'v2' ? REPLAY_V2_SQL : REPLAY_V1_SQL
  const replay = latest?.context_identity
    ? (await env.LEARNING_DB.prepare(replaySql).bind(latest.context_identity, since).all<Record<string, unknown>>()).results ?? []
    : []
  const replaySignalDays = new Set(
    replay.map((row) => (typeof row.signal_date === 'string' ? row.signal_date : '')).filter(Boolean),
  ).size
  const replayCompleteSignalDays = new Set(
    replay
      .filter((row) => row.status === 'complete')
      .map((row) => (typeof row.signal_date === 'string' ? row.signal_date : ''))
      .filter(Boolean),
  ).size
  const replayLastSignalDate = replay.reduce<string | null>((max, row) => {
    const date = typeof row.signal_date === 'string' && row.signal_date ? row.signal_date : null
    return date && (!max || date > max) ? date : max
  }, null)
  const replayLastKnownDate = replay.reduce<string | null>((max, row) => {
    const date = typeof row.known_date === 'string' && row.known_date ? row.known_date : null
    return date && (!max || date > max) ? date : max
  }, null)
  const rows = daily.map((plan) => {
    const armCount = Object.keys(armStatistics(plan.arm_statistics_json)).length
    return {
      signal_date: plan.signal_date, plan_id: plan.plan_id, activated: plan.activated === 1, enabled: plan.enabled === 1,
      arm_id: plan.arm_id, status: plan.status, arm_inert: plan.arm_inert === 1, effective_groups: plan.effective_groups,
      arm_count: armCount || null, context_identity: plan.context_identity, schema_version: plan.schema_version, plans_on_date:
        (plans.results ?? []).filter((row) => row.signal_date === plan.signal_date).length,
    }
  })
  const shares = new Map<string, number>()
  for (const row of rows) shares.set(row.arm_id ?? 'none', (shares.get(row.arm_id ?? 'none') ?? 0) + 1)
  const windowReceipts = (receipts.results ?? []).filter((row) => String(row.known_date) >= since)
    .sort((a, b) => String(a.known_date).localeCompare(String(b.known_date)))
  const inertDays = rows.filter((row) => row.arm_inert).length
  const completeReceipts = windowReceipts.filter((row) => row.complete === 1).length
  const ledgerByArm = new Map<string, { arm_id: string; contexts: number; samples: number; reward_sum: number; last_reward_at: string | null; updated_at: string }>()
  for (const row of ledger.results ?? []) {
    const arm = ledgerByArm.get(row.arm_id) ?? { arm_id: row.arm_id, contexts: 0, samples: 0, reward_sum: 0, last_reward_at: null, updated_at: '' }
    arm.contexts += 1
    arm.samples += Number(row.samples ?? 0)
    arm.reward_sum += Number(row.reward_sum ?? 0)
    if (row.last_reward_at && (!arm.last_reward_at || row.last_reward_at > arm.last_reward_at)) arm.last_reward_at = row.last_reward_at
    if (row.updated_at > arm.updated_at) arm.updated_at = row.updated_at
    ledgerByArm.set(row.arm_id, arm)
  }
  const { signal_date: statsDate, context_identity: statsContext, stats: latestStats } = latestArmStatistics(daily)
  return {
    account_id: PAPER_ACCOUNT_ID, since, days,
    definitions: {
      arm_share: 'signal dates on the arm / signal dates with a plan',
      clip_rate: 'signal dates with $.opb.arm_inert = 1 / signal dates with a plan',
      reward_receipts: 'account receipts with known_date in the window (audit only for v2/v3; complete = learnable); v2 learns from l4_opb_arm_replay_v1 and v3 learns from l4_opb_arm_replay_v2 (see replay_table)',
      replay_signal_days_current_context: 'distinct signal_date count in the replay ledger for the current context across all row_kind and status values (ledger coverage only, not admitted selection samples; track selection evidence via latest_arm_samples_total and replay_complete_signal_days_current_context)',
    },
    summary: {
      plan_days: rows.length, latest_signal_date: latest?.signal_date ?? null, latest_arm_id: latest?.arm_id ?? null,
      latest_status: latest?.status ?? null, arm_inert_days: inertDays, clip_rate: ratio(inertDays, rows.length),
      receipts: windowReceipts.length, complete_receipts: completeReceipts, receipt_coverage: ratio(windowReceipts.length, rows.length),
      replay_table: replayTable,
      replay_rows_current_context: replay.length,
      replay_signal_days_current_context: replaySignalDays,
      replay_complete_signal_days_current_context: replayCompleteSignalDays,
      replay_last_signal_date: replayLastSignalDate,
      replay_last_known_date: replayLastKnownDate,
      current_context_identity: latest?.context_identity ?? null,
      latest_arm_statistics_signal_date: statsDate, latest_arm_statistics_context_identity: statsContext,
      latest_arm_samples_total: Object.values(latestStats).reduce((sum, arm) => sum + Number(arm.samples ?? 0), 0),
      linucb_ledger_rows: ledger.results?.length ?? 0,
      linucb_last_reward_at: [...ledgerByArm.values()].reduce<string | null>((max, arm) => arm.last_reward_at && (!max || arm.last_reward_at > max) ? arm.last_reward_at : max, null),
    },
    rows,
    arm_share: [...shares.entries()].map(([arm_id, plan_days]) => ({ arm_id, plan_days, share: ratio(plan_days, rows.length) }))
      .sort((a, b) => b.plan_days - a.plan_days || a.arm_id.localeCompare(b.arm_id)),
    latest_arm_statistics: Object.entries(latestStats).map(([arm_id, stats]) => ({
      arm_id, samples: stats.samples ?? null, effective_samples: stats.effective_samples ?? null, mean: stats.mean ?? null, lower_bound: stats.lower_bound ?? null,
    })),
    receipts: windowReceipts,
    replay: replay.sort((a, b) => String(a.signal_date).localeCompare(String(b.signal_date))
      || String(a.arm_id).localeCompare(String(b.arm_id))
      || Number(a.session_offset ?? 0) - Number(b.session_offset ?? 0)),
    linucb_ledger: [...ledgerByArm.values()].map((arm) => ({ ...arm, reward_mean: arm.samples > 0 ? arm.reward_sum / arm.samples : null }))
      .sort((a, b) => a.arm_id.localeCompare(b.arm_id)),
  }
}

/** Card #1046 (cloudsql-migration): PG-native SQL equivalents (additive only; D1 execution paths stay untouched). */
export const OPB_PLANS_PG_SQL = `SELECT p.plan_id, p.signal_date, p.activated, p.created_at,
       CASE jsonb_typeof(j.opb -> 'enabled')
         WHEN 'boolean' THEN CASE WHEN (j.opb ->> 'enabled') = 'true' THEN 1::bigint ELSE 0::bigint END
         WHEN 'number' THEN (j.opb ->> 'enabled')::bigint
         ELSE NULL
       END AS enabled,
       CASE WHEN j.opb -> 'arm_id' IS NULL OR jsonb_typeof(j.opb -> 'arm_id') = 'null' THEN NULL
            ELSE j.opb ->> 'arm_id'
       END AS arm_id,
       CASE WHEN j.opb -> 'status' IS NULL OR jsonb_typeof(j.opb -> 'status') = 'null' THEN NULL
            ELSE j.opb ->> 'status'
       END AS status,
       CASE jsonb_typeof(j.opb -> 'arm_inert')
         WHEN 'boolean' THEN CASE WHEN (j.opb ->> 'arm_inert') = 'true' THEN 1::bigint ELSE 0::bigint END
         WHEN 'number' THEN (j.opb ->> 'arm_inert')::bigint
         ELSE NULL
       END AS arm_inert,
       CASE WHEN (j.opb -> 'effective_groups') IS NULL THEN NULL
            WHEN jsonb_typeof(j.opb -> 'effective_groups') = 'array'
              THEN jsonb_array_length(j.opb -> 'effective_groups')::bigint
            ELSE 0::bigint
       END AS effective_groups,
       CASE WHEN j.opb -> 'context_identity' IS NULL OR jsonb_typeof(j.opb -> 'context_identity') = 'null' THEN NULL
            ELSE j.opb ->> 'context_identity'
       END AS context_identity,
       CASE WHEN j.opb -> 'schema_version' IS NULL OR jsonb_typeof(j.opb -> 'schema_version') = 'null' THEN NULL
            ELSE j.opb ->> 'schema_version'
       END AS schema_version,
       (j.opb -> 'arm_statistics')::text AS arm_statistics_json
  FROM paper.l4_portfolio_plans_v1 p
 CROSS JOIN LATERAL (SELECT p.payload_json::jsonb -> 'opb' AS opb OFFSET 0) j
 WHERE p.account_id = $1 AND p.signal_date >= $2
 ORDER BY p.legacy_rowid ASC, p.plan_id ASC`

export const OPB_RECEIPTS_PG_SQL = `SELECT r.receipt_id, r.known_date, r.policy_identity,
       CASE WHEN j.p -> 'arm_id' IS NULL OR jsonb_typeof(j.p -> 'arm_id') = 'null' THEN NULL
            ELSE j.p ->> 'arm_id'
       END AS arm_id,
       CASE jsonb_typeof(j.p -> 'complete')
         WHEN 'boolean' THEN CASE WHEN (j.p ->> 'complete') = 'true' THEN 1::bigint ELSE 0::bigint END
         WHEN 'number' THEN (j.p ->> 'complete')::bigint
         ELSE NULL
       END AS complete,
       CASE WHEN j.p -> 'reason' IS NULL OR jsonb_typeof(j.p -> 'reason') = 'null' THEN NULL
            ELSE j.p ->> 'reason'
       END AS reason,
       CASE jsonb_typeof(j.p -> 'reward')
         WHEN 'number' THEN (j.p ->> 'reward')::double precision
         ELSE NULL
       END AS reward,
       CASE jsonb_typeof(j.p -> 'arm_inert')
         WHEN 'boolean' THEN CASE WHEN (j.p ->> 'arm_inert') = 'true' THEN 1::bigint ELSE 0::bigint END
         WHEN 'number' THEN (j.p ->> 'arm_inert')::bigint
         ELSE NULL
       END AS arm_inert
  FROM paper.l4_policy_account_rewards_v1 r
 CROSS JOIN LATERAL (SELECT r.payload_json::jsonb AS p OFFSET 0) j
 WHERE r.legacy_rowid IN (SELECT legacy_rowid FROM paper.l4_policy_account_rewards_v1 ORDER BY legacy_rowid DESC LIMIT $1)
 ORDER BY r.legacy_rowid ASC, r.receipt_id ASC`

