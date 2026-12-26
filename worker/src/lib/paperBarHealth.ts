// /api/paper/bar-health: today's minute-bar data health of the OR15 swing entry checks, per symbol —
// which bar feed each check read (streaming = shioaji live bars, research = REST backfill), when the
// feed switched, quote age at the check, whether the opening-range minutes were complete, and the last
// bar_error.
//
// Two index-backed reads:
//   1. paper_execution_events INDEXED BY idx_paper_execution_events_account_type_date
//      (account_id, event_type, trade_date) equality seek, today only
//      (prod EXPLAIN in audits/tradingroom-gap-research-20261203).
//   2. paper_or_range_v1 USING INDEX sqlite_autoindex_paper_or_range_v1_1
//      (account_id=? AND trade_date=?) equality seek, today only.
// Never `trade_date BETWEEN` on paper_execution_events and never a filter on `source` alone.

/** Entry decision sources that write the bar fields (OR15 swing owners). */
export const BAR_HEALTH_DECISION_SOURCES = ['or15-5m-orl8-20-v1', 'or15_vwap_entry_v1'] as const
/** bar_source values that are not a minute-bar feed: recovery rows and checks without bars. */
export const NON_FEED_BAR_SOURCES = ['saved_signal', 'unavailable'] as const

/** Today's entry decision events, every symbol (binds: account, trade_date). */
export const BAR_HEALTH_SQL = `
  WITH e AS (
    SELECT id, symbol, created_at,
           CASE WHEN json_valid(detail_json) THEN detail_json END AS j
      FROM paper_execution_events INDEXED BY idx_paper_execution_events_account_type_date
     WHERE account_id = ? AND event_type = 'intraday_technical_decision' AND trade_date = ?
       AND source IN (${BAR_HEALTH_DECISION_SOURCES.map((v) => `'${v}'`).join(', ')})
  )
  SELECT id, symbol, created_at,
         json_extract(j, '$.bar_source') AS bar_source,
         json_extract(j, '$.bar_error') AS bar_error,
         json_extract(j, '$.signal.assessedAtMs') AS assessed_at_ms,
         json_extract(j, '$.signal.quoteObservedAtMs') AS quote_observed_at_ms,
         json_extract(j, '$.signal.conditions.bars') AS bars_complete
    FROM e
   ORDER BY id`

/** Today's latched opening-range subscription timestamps, every symbol (binds: account, trade_date). */
export const OR_RANGE_SUBSCRIBED_SQL = `
  SELECT symbol, subscribed_at
    FROM paper_or_range_v1
   WHERE account_id = ? AND trade_date = ?`

// Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants (not wired into live flow).
export const PAPER_BAR_HEALTH_PG_SQL = `
  WITH e AS (
    SELECT id, symbol, created_at,
           CASE WHEN sv_compat.json_valid(detail_json) THEN detail_json::jsonb END AS j
      FROM paper.paper_execution_events
     WHERE account_id = $1 AND event_type = 'intraday_technical_decision' AND trade_date = $2
       AND source IN ('or15-5m-orl8-20-v1', 'or15_vwap_entry_v1')
  )
  SELECT id, symbol, created_at,
         CASE WHEN j IS NOT NULL AND jsonb_typeof(j -> 'bar_source') IS DISTINCT FROM 'null' THEN j ->> 'bar_source' END AS bar_source,
         CASE WHEN j IS NOT NULL AND jsonb_typeof(j -> 'bar_error') IS DISTINCT FROM 'null' THEN j ->> 'bar_error' END AS bar_error,
         CASE WHEN j IS NOT NULL AND jsonb_typeof(j #> '{signal,assessedAtMs}') = 'number' THEN (j #>> '{signal,assessedAtMs}')::bigint END AS assessed_at_ms,
         CASE WHEN j IS NOT NULL AND jsonb_typeof(j #> '{signal,quoteObservedAtMs}') = 'number' THEN (j #>> '{signal,quoteObservedAtMs}')::bigint END AS quote_observed_at_ms,
         CASE WHEN j IS NULL THEN NULL
              WHEN (j #> '{signal,conditions,bars}') = 'true'::jsonb THEN 1::bigint
              WHEN (j #> '{signal,conditions,bars}') = 'false'::jsonb THEN 0::bigint
              WHEN jsonb_typeof(j #> '{signal,conditions,bars}') = 'number' THEN (j #>> '{signal,conditions,bars}')::bigint
              ELSE NULL END AS bars_complete
    FROM e
   ORDER BY id ASC`

export const PAPER_OR_RANGE_SUBSCRIBED_PG_SQL = `
  SELECT symbol, subscribed_at
    FROM paper.paper_or_range_v1
   WHERE account_id = $1 AND trade_date = $2`

export interface BarHealthEventRow {
  id: number
  symbol: string | null
  created_at: string
  bar_source: string | null
  bar_error: string | null
  assessed_at_ms: number | null
  quote_observed_at_ms: number | null
  /** signal.conditions.bars: 1 complete, 0 incomplete, null not checked. */
  bars_complete: number | boolean | null
}

export interface BarSourceSwitch { at: string | null; from: string; to: string; from_class: string | null; to_class: string | null }

export interface SymbolBarHealth {
  symbol: string
  /** Entry checks that read a minute-bar feed (saved_signal / unavailable rows left out). */
  feed_checks: number
  first_bar_source: string | null
  first_bar_source_at: string | null
  latest_bar_source: string | null
  latest_bar_source_at: string | null
  latest_bar_class: 'streaming' | 'research' | 'other' | null
  switches: BarSourceSwitch[]
  max_quote_age_s: number | null
  latest_quote_age_s: number | null
  /** signal.conditions.bars of the latest check that recorded it: opening-range minutes complete. */
  or_bars_complete: boolean | null
  or_bars_incomplete_checks: number
  last_bar_error: string | null
  last_bar_error_at: string | null
  /** paper_or_range_v1.subscribed_at（Tick 訂閱時間，+08:00 ISO）；當日沒有 latch 或研究備援 latch 時為 null。 */
  subscribed_at: string | null
}

export interface BarHealthResponse {
  status: 'success'
  trade_date: string
  symbols: SymbolBarHealth[]
}

/** 'YYYY-MM-DD HH:MM:SS' (UTC) or ISO -> epoch ms; NaN when unparseable. */
function utcMs(createdAt: string): number {
  const text = String(createdAt ?? '').trim()
  if (!text) return Number.NaN
  const iso = text.includes('T') ? text : text.replace(' ', 'T')
  return Date.parse(/[zZ]|[+-]\d\d:?\d\d$/.test(iso) ? iso : `${iso}Z`)
}

const isoOf = (ms: number) => (Number.isFinite(ms) ? new Date(ms).toISOString() : null)
const positive = (value: unknown): number | null => {
  if (value == null || value === '') return null
  const n = Number(value)
  return Number.isFinite(n) && n > 0 ? n : null
}
const round1 = (n: number) => Math.round(n * 10) / 10

/** Feed class of a bar_source: streaming (shioaji live bars) vs research (REST backfill). */
export function barSourceClass(source: string | null | undefined): 'streaming' | 'research' | 'other' | null {
  if (!source) return null
  if (source.startsWith('streaming')) return 'streaming'
  if (source.startsWith('research')) return 'research'
  return 'other'
}

function isFeedBarSource(source: string | null | undefined): source is string {
  return typeof source === 'string' && source !== '' && !(NON_FEED_BAR_SOURCES as readonly string[]).includes(source)
}

/** Per-symbol minute-bar feed health from one day's entry decision events. */
export function buildBarHealth(
  tradeDate: string,
  events: BarHealthEventRow[],
  subscribed?: ReadonlyMap<string, string | null>,
): BarHealthResponse {
  const bySymbol = new Map<string, BarHealthEventRow[]>()
  for (const row of [...events].sort((a, b) => a.id - b.id)) {
    if (!row.symbol || !isFeedBarSource(row.bar_source)) continue
    bySymbol.set(row.symbol, [...(bySymbol.get(row.symbol) ?? []), row])
  }
  const symbols = [...bySymbol].map(([symbol, rows]): SymbolBarHealth => {
    const switches: BarSourceSwitch[] = []
    for (let i = 1; i < rows.length; i += 1) {
      const from = rows[i - 1].bar_source!, to = rows[i].bar_source!
      if (from !== to) switches.push({ at: isoOf(utcMs(rows[i].created_at)), from, to, from_class: barSourceClass(from), to_class: barSourceClass(to) })
    }
    const ages = rows.flatMap((row) => {
      const assessed = positive(row.assessed_at_ms), observed = positive(row.quote_observed_at_ms)
      return assessed != null && observed != null ? [Math.max(0, (assessed - observed) / 1000)] : []
    })
    const withBars = rows.filter((row) => row.bars_complete != null)
    const latestBars = withBars[withBars.length - 1]
    const errors = rows.filter((row) => typeof row.bar_error === 'string' && row.bar_error !== '')
    const first = rows[0], latest = rows[rows.length - 1]
    return {
      symbol,
      feed_checks: rows.length,
      first_bar_source: first.bar_source,
      first_bar_source_at: isoOf(utcMs(first.created_at)),
      latest_bar_source: latest.bar_source,
      latest_bar_source_at: isoOf(utcMs(latest.created_at)),
      latest_bar_class: barSourceClass(latest.bar_source),
      switches,
      max_quote_age_s: ages.length ? round1(Math.max(...ages)) : null,
      latest_quote_age_s: ages.length ? round1(ages[ages.length - 1]) : null,
      or_bars_complete: latestBars ? Boolean(Number(latestBars.bars_complete)) : null,
      or_bars_incomplete_checks: withBars.filter((row) => !Number(row.bars_complete)).length,
      last_bar_error: errors.length ? errors[errors.length - 1].bar_error : null,
      last_bar_error_at: errors.length ? isoOf(utcMs(errors[errors.length - 1].created_at)) : null,
      subscribed_at: subscribed?.get(symbol) ?? null,
    }
  }).sort((a, b) => a.symbol.localeCompare(b.symbol))
  return { status: 'success', trade_date: tradeDate, symbols }
}

export async function loadBarHealth(db: D1Database, input: { accountId: number; today: string }): Promise<BarHealthResponse> {
  const [events, ranges] = await Promise.all([
    db.prepare(BAR_HEALTH_SQL).bind(input.accountId, input.today).all<BarHealthEventRow>(),
    db.prepare(OR_RANGE_SUBSCRIBED_SQL).bind(input.accountId, input.today).all<{ symbol: string; subscribed_at: string | null }>(),
  ])
  const subscribed = new Map<string, string | null>()
  for (const row of ranges.results ?? []) {
    if (row.symbol) subscribed.set(row.symbol, row.subscribed_at ?? null)
  }
  return buildBarHealth(input.today, events.results ?? [], subscribed)
}
