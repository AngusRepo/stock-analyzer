/** Ê (L4 target expected_return_gross, five_session_relative_pool_decimal) of each held name, for the
 * positions API. Read-only projection of what the R33 decay exit reads (paperSwingRuntime): the same
 * swingDecayEvidence decides value vs skip reason, so a missing Ê always carries a reason code. */
import { SWING_DECAY_EXIT_POLICY, swingDecayEvidence, swingDecayExitOpenMs, swingExitRules, type SwingPositionState } from './paperSwingPolicy'
import { isTwIntradayTradingMinute } from './twMarketSession'
import { decisionFees, type TradingConfig } from './tradingConfig'

export type EhatReading =
  | { status: 'ok'; value: number; signal_date: string; plan_id: string }
  | { status: 'missing'; reason: string; signal_date: string | null; plan_id: string | null }

/** One (plan, symbol) slice of an L4 plan; the 1.4 MB payload never leaves D1. `signal_date` is the
 * row column the runtime selects by, `payload_signal_date` the plan's own field it then compares, and
 * `target` the JSON text of targets[symbol] (NULL when the key is absent). */
export type PlanTargetRow = { plan_id: string; signal_date: string; payload_signal_date: unknown; r33: string | null;
  symbol: string; target: string | null }

export type EntryPlanRef = { plan_id: string } | { reason: string }

/** The next decay check paperSwingRuntime can run: on trading day `date` it checks the plan for the
 * session before it (`signal_date`); an E-hat <= 0 found there exits from `exit_not_before_ms`. */
export type DecayCheckSchedule = { date: string; signal_date: string; exit_not_before_ms: number }

/** The decay row logDecayCheck wrote for the stored decayCheckedSignalDate. */
export type DecayCheckRecord = { signal_date: string; date: string; action: string; reason: string }

export type DecayState = {
  /** swingExitRules(cfg).decay; null when the rules cannot be read. */
  active: boolean | null
  inactive_reason: string | null
  /** Swing state entryDate: plans dated before it are never checked for this holding. */
  entry_date: string | null
  checked_signal_date: string | null
  /** exit_shadow_log row for checked_signal_date (skip reason, hold or pending_exit); null when not found. */
  last_check: DecayCheckRecord | null
  pending_exit: { reason: string; not_before_ms: number } | null
  /** Trading day of the next possible check, the plan signal date it reads, and when a decay found there
   * may sell (runtime applySwingDecay openMs); null when unknown. */
  next_check_date: string | null
  next_check_signal_date: string | null
  next_check_exit_not_before_ms: number | null
}

export type CostHurdle = { round_trip_cost: number; owner: string; commission: number; tax: number; commission_discount_factor: number }

const PLAN_ID = /^[a-f0-9]{64}$/
// Symbols are spliced into a JSON path; anything outside this set is never queried.
const SAFE_SYMBOL = /^[0-9A-Za-z]{1,12}$/
const TARGET_PATH = `'$.targets."' || %s || '"'`
const missingReading = (reason: string, plan_id: string | null = null, signal_date: string | null = null): EhatReading =>
  ({ status: 'missing', reason, signal_date, plan_id })

export function ehatFromPlanRow(row: PlanTargetRow | null | undefined, symbol: string, missing = 'ehat_plan_missing'): EhatReading {
  if (!SAFE_SYMBOL.test(symbol)) return missingReading('ehat_symbol_invalid')
  if (!row) return missingReading(missing)
  let target: unknown
  try { target = row.target == null ? undefined : JSON.parse(row.target) } catch { target = undefined }
  // Whatever targets[symbol] holds is passed through, so a non-object gets the runtime's own verdict.
  const plan = { signal_date: row.payload_signal_date, ...(row.r33 != null ? { r33_projection: true } : {}),
    targets: target === undefined ? {} : { [symbol]: target } }
  const evidence = swingDecayEvidence(plan, symbol, row.signal_date)
  return 'ehat' in evidence
    ? { status: 'ok', value: evidence.ehat, signal_date: row.signal_date, plan_id: row.plan_id }
    : missingReading(evidence.skip, row.plan_id, row.signal_date)
}

function twDateOfUtc(createdAt: unknown): string | null {
  if (typeof createdAt !== 'string') return null
  const ms = Date.parse(/[zZ]|[+-]\d\d:\d\d$/.test(createdAt) ? createdAt : createdAt.replace(' ', 'T') + 'Z')
  return Number.isFinite(ms) ? new Date(ms + 8 * 3600_000).toISOString().slice(0, 10) : null
}

/** The L4 plan each held name was entered on: `l4_plan_id` on its buy orders of the entry date. */
export function entryPlanRefs(orders: Array<{ symbol?: unknown; note?: unknown; created_at?: unknown }>,
  entryDates: Map<string, string | null>): Map<string, EntryPlanRef> {
  const found = new Map<string, { orders: number; ids: Set<string> }>()
  for (const order of orders) {
    const symbol = String(order.symbol ?? '').trim()
    const entryDate = entryDates.get(symbol)
    if (!entryDate || twDateOfUtc(order.created_at) !== entryDate) continue
    const slot = found.get(symbol) ?? { orders: 0, ids: new Set<string>() }
    slot.orders++
    let note: any = null
    try { note = typeof order.note === 'string' ? JSON.parse(order.note) : order.note } catch { note = null }
    const id = note?.l4_plan_id
    if (typeof id === 'string' && PLAN_ID.test(id)) slot.ids.add(id)
    found.set(symbol, slot)
  }
  const refs = new Map<string, EntryPlanRef>()
  for (const [symbol, entryDate] of entryDates) {
    const slot = found.get(symbol)
    refs.set(symbol, !entryDate ? { reason: 'ehat_entry_date_missing' }
      : !slot ? { reason: 'ehat_entry_order_missing' }
      : slot.ids.size === 0 ? { reason: 'ehat_entry_plan_reference_missing' }
      : slot.ids.size > 1 ? { reason: 'ehat_entry_plan_ambiguous' }
      : { plan_id: [...slot.ids][0] })
  }
  return refs
}

type D1Like = { prepare: (sql: string) => { bind: (...values: unknown[]) => { all: <T>() => Promise<{ results?: T[] }> } } }

// `->` keeps targets[symbol] as JSON text whatever its type (json_extract would unwrap strings).
const SLICE_COLUMNS = (symbolExpr: string) => `p.plan_id, p.signal_date, json_extract(p.payload_json,'$.signal_date') AS payload_signal_date,
      json_type(p.payload_json,'$.r33_projection') AS r33, ${symbolExpr} AS symbol,
      p.payload_json -> (${TARGET_PATH.replace('%s', symbolExpr)}) AS target`

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants & builder (not wired into live flow).
export const PAPER_POSITION_EHAT_HEAD_PLAN_TARGETS_PG_SQL = `SELECT p.plan_id, p.signal_date,
      sv_compat.json_extract(p.payload_json, '$.signal_date') AS payload_signal_date,
      CASE WHEN (p.payload_json::jsonb) ? 'r33_projection'
           THEN sv_compat.json_type(((p.payload_json::jsonb) -> 'r33_projection')::text)
           ELSE NULL END AS r33,
      s.value AS symbol,
      CASE WHEN jsonb_typeof((p.payload_json::jsonb) -> 'targets') = 'object'
            AND ((p.payload_json::jsonb) -> 'targets') ? s.value
           THEN (((p.payload_json::jsonb) -> 'targets') -> s.value)::text
           ELSE NULL END AS target
  FROM paper.l4_portfolio_head_v1 h
  JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = h.plan_id
  JOIN jsonb_array_elements_text($1::jsonb) AS s(value) ON TRUE
 WHERE h.account_id = 1`

export const PAPER_POSITION_EHAT_ENTRY_PLAN_TARGETS_PG_SQL = `SELECT p.plan_id, p.signal_date,
      sv_compat.json_extract(p.payload_json, '$.signal_date') AS payload_signal_date,
      CASE WHEN (p.payload_json::jsonb) ? 'r33_projection'
           THEN sv_compat.json_type(((p.payload_json::jsonb) -> 'r33_projection')::text)
           ELSE NULL END AS r33,
      (j.value ->> 1) AS symbol,
      CASE WHEN jsonb_typeof((p.payload_json::jsonb) -> 'targets') = 'object'
            AND ((p.payload_json::jsonb) -> 'targets') ? (j.value ->> 1)
           THEN (((p.payload_json::jsonb) -> 'targets') -> (j.value ->> 1))::text
           ELSE NULL END AS target
  FROM jsonb_array_elements($1::jsonb) AS j(value)
  JOIN paper.l4_portfolio_plans_v1 p ON p.plan_id = (j.value ->> 0)
 WHERE p.account_id = 1 AND p.activated = 1`

export function buildPaperPositionEhatDecayChecksPgSql(symbolCount: number): string {
  if (!Number.isInteger(symbolCount) || symbolCount <= 0) {
    throw new Error('symbolCount must be a positive integer')
  }
  const placeholders = Array.from({ length: symbolCount }, (_, i) => `$${i + 1}`).join(',')
  return (
    'SELECT symbol, date, actual_action, actual_reason, hypothetical_mult ' +
    `FROM paper.exit_shadow_log WHERE symbol IN (${placeholders}) ` +
    `AND date >= $${symbolCount + 1} AND caller = $${symbolCount + 2} ` +
    'ORDER BY date DESC, id DESC'
  )
}

/** Head plan slices for the held names (index: l4_portfolio_head_v1 PK, plans_v1 plan_id autoindex). */
export async function readHeadPlanTargets(db: D1Like, symbols: string[]): Promise<Map<string, PlanTargetRow>> {
  const safe = symbols.filter(s => SAFE_SYMBOL.test(s))
  if (!safe.length) return new Map()
  const { results } = await db.prepare(`SELECT ${SLICE_COLUMNS('s.value')}
    FROM l4_portfolio_head_v1 h JOIN l4_portfolio_plans_v1 p ON p.plan_id=h.plan_id JOIN json_each(?) s
    WHERE h.account_id=1`).bind(JSON.stringify(safe)).all<PlanTargetRow>()
  return new Map((results ?? []).map(row => [row.symbol, row]))
}

/** Entry plan slices, one per (plan_id, symbol) pair. CROSS JOIN keeps the plan_id autoindex lookup;
 * a plain JOIN lets the planner walk every account plan through idx_l4_portfolio_plans_date. */
export async function readEntryPlanTargets(db: D1Like, refs: Map<string, EntryPlanRef>): Promise<Map<string, PlanTargetRow>> {
  const pairs = [...refs].filter(([symbol, ref]) => 'plan_id' in ref && SAFE_SYMBOL.test(symbol))
    .map(([symbol, ref]) => [(ref as { plan_id: string }).plan_id, symbol])
  if (!pairs.length) return new Map()
  const { results } = await db.prepare(`SELECT ${SLICE_COLUMNS("json_extract(j.value,'$[1]')")}
    FROM json_each(?) j CROSS JOIN l4_portfolio_plans_v1 p ON p.plan_id=json_extract(j.value,'$[0]')
    WHERE p.account_id=1 AND p.activated=1`).bind(JSON.stringify(pairs)).all<PlanTargetRow>()
  return new Map((results ?? []).map(row => [row.symbol, row]))
}

export function entryEhat(symbol: string, ref: EntryPlanRef | undefined, rows: Map<string, PlanTargetRow>): EhatReading {
  if (!SAFE_SYMBOL.test(symbol)) return missingReading('ehat_symbol_invalid')
  if (!ref) return missingReading('ehat_entry_order_missing')
  if ('reason' in ref) return missingReading(ref.reason)
  const row = rows.get(symbol)
  return row?.plan_id === ref.plan_id ? ehatFromPlanRow(row, symbol) : missingReading('ehat_plan_missing', ref.plan_id)
}

const addDays = (date: string, days: number) => new Date(Date.parse(date + 'T00:00:00Z') + days * 86400000).toISOString().slice(0, 10)

/** Next trading day on which the evaluator can still check decay: today until the intraday window the
 * runtime polls in has passed (isTwIntradayTradingMinute: through 13:30, 13:33 on a delayed close),
 * else the next open day; and the session before it, whose plan that check reads. Closures come from
 * the recorded calendar (closureMemo). The intraday-check caller passes no delayedClose, so neither
 * does the positions route by default. */
export async function nextDecayCheck(nowMs: number, closed: (date: string) => Promise<boolean>,
  options: { delayedClose?: boolean } = {}): Promise<DecayCheckSchedule | null> {
  const today = new Date(nowMs + 8 * 3600_000).toISOString().slice(0, 10)
  const windowPassed = nowMs >= Date.parse(today + 'T09:00:00+08:00')
    && !isTwIntradayTradingMinute(new Date(nowMs), { delayedClose: options.delayedClose })
  let date = today
  if (windowPassed || await closed(today)) {
    date = ''
    for (let i = 1; i <= 20 && !date; i++) if (!await closed(addDays(today, i))) date = addDays(today, i)
  }
  if (!date) return null
  for (let i = 1; i <= 20; i++)
    if (!await closed(addDays(date, -i))) return { date, signal_date: addDays(date, -i), exit_not_before_ms: swingDecayExitOpenMs(date) }
  return null
}

/** Decay rows (logDecayCheck) for the held names since a date (index: idx_exit_shadow_symbol). */
export async function readDecayChecks(db: D1Like, symbols: string[], since: string): Promise<Map<string, DecayCheckRecord[]>> {
  if (!symbols.length) return new Map()
  const { results } = await db.prepare(`SELECT symbol, date, actual_action, actual_reason, hypothetical_mult FROM exit_shadow_log
    WHERE symbol IN (${symbols.map(() => '?').join(',')}) AND date >= ? AND caller = ?
    ORDER BY date DESC, id DESC`).bind(...symbols, since, SWING_DECAY_EXIT_POLICY)
    .all<{ symbol: string; date: string; actual_action: string; actual_reason: string; hypothetical_mult: string | null }>()
  const out = new Map<string, DecayCheckRecord[]>()
  for (const row of results ?? []) {
    let signal: unknown = null
    try { signal = JSON.parse(row.hypothetical_mult ?? 'null')?.signal_date } catch { signal = null }
    if (typeof signal !== 'string') continue
    const reason = String(row.actual_reason ?? '')
    out.set(row.symbol, [...(out.get(row.symbol) ?? []), { signal_date: signal, date: row.date, action: row.actual_action,
      reason: reason.startsWith('exit_skip_reason:') ? reason.slice('exit_skip_reason:'.length) : reason }])
  }
  return out
}

type DecayConfig = Parameters<typeof swingExitRules>[0]

/** The stored decay state of a swing holding, whether the R33 decay exit is on, and when it can next run. */
export function decayState(state: SwingPositionState | null, cfg: DecayConfig | null,
  schedule: DecayCheckSchedule | null = null, checks: DecayCheckRecord[] = []): DecayState {
  const checked = state?.decayCheckedSignalDate ?? null
  const stored = {
    entry_date: state?.entryDate ?? null,
    checked_signal_date: checked,
    last_check: checked ? checks.find(row => row.signal_date === checked) ?? null : null,
    pending_exit: state?.pendingExit ? { reason: state.pendingExit.reason, not_before_ms: state.pendingExit.notBeforeMs } : null,
    next_check_date: state ? schedule?.date ?? null : null,
    next_check_signal_date: state ? schedule?.signal_date ?? null : null,
    next_check_exit_not_before_ms: state ? schedule?.exit_not_before_ms ?? null : null,
  }
  if (!state) return { active: false, inactive_reason: 'not_swing_position', ...stored }
  if (!cfg) return { active: null, inactive_reason: 'trading_config_unavailable', ...stored }
  try {
    const decay = swingExitRules(cfg).decay
    return { active: decay, inactive_reason: decay ? null : 'orl_mode', ...stored }
  } catch (error) {
    return { active: null, inactive_reason: String(error instanceof Error ? error.message : error), ...stored }
  }
}

export const COST_HURDLE_OWNER = 'trading:config.fees(decision buy_cost+sell_cost; commission x commissionDiscountFactor)'

/** The round trip R33 serving compares Ê against (signal_policy buy_rule ehat_gt_round_trip_cost):
 * decisionFees(trading:config.fees), the legs L4 receives (l4AccountContext fees) and ml-controller
 * r33_ensemble.round_trip_cost. Without commissionDiscountFactor that is the full commission.
 * No fallback rate: missing or invalid fees give null. */
export function costHurdle(cfg: { fees?: { commission?: unknown; tax?: unknown; commissionDiscountFactor?: unknown } | null } | null): CostHurdle | null {
  const commission = cfg?.fees?.commission, tax = cfg?.fees?.tax
  if (typeof commission !== 'number' || typeof tax !== 'number' || !Number.isFinite(commission) || !Number.isFinite(tax)
    || commission < 0 || tax < 0) return null
  let legs: { buy_cost: number; sell_cost: number }
  try {
    legs = decisionFees({ ...cfg!.fees, commission, tax } as TradingConfig['fees'])
  } catch {
    return null
  }
  const cost = legs.buy_cost + legs.sell_cost
  const factor = (cfg!.fees!.commissionDiscountFactor ?? 1) as number
  return cost > 0 && cost < 1
    ? { round_trip_cost: cost, owner: COST_HURDLE_OWNER, commission, tax, commission_discount_factor: factor } : null
}
