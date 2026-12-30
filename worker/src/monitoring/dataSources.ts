/** /v1/data-quality/sources: the OBS「FinLab Dagster Data Quality」panel (frontend DataQualityPage, main Worker
 * readV41DataRuntimeStatus) with every read an index seek (Wei 11/29):
 * (a) each source read where it is stored: ptt from concept_buzz, d1_news from news, anue is fetched live by the
 *     screener and never stored (OBS read all three from theme_signals / external_evidence_items: always 0 rows);
 * (b) finlab is its newest day's quality rows folded to the worst status and the largest missing / duplicate rate,
 *     naming the dataset (OBS took the row with the largest latest_materialization string: a future period date);
 * (c) the canonical tables by their newest date's row count (OBS counted whole tables, ~800k rows a load);
 * (d) gap fill and source diff of the newest FinLab backfill run only;
 * (e) the counts re-run only after an insert (dataReadiness.ts unlessInserted). */
import { resolveExpectedCompletedDataDate, resolveExpectedTradingDate } from '../lib/dataQualityMonitor'
import { DAILY_READINESS_STAGE_CATALOG } from '../lib/opsChainStageCatalog'
import { unlessInserted } from './dataReadiness'
import { monitoringDomainDb, twDate, TW_OFFSET_MS, type MonitoringEnv } from './env'

type Row = Record<string, unknown>
const first = async (db: D1Database, sql: string, ...binds: unknown[]): Promise<Row> =>
  (await db.prepare(sql).bind(...binds).first<Row>()) ?? {}
const num = (value: unknown): number | null => (value == null || value === '' || !Number.isFinite(Number(value)) ? null : Number(value))

export type SourceStatus = 'ok' | 'warn' | 'fail' | 'off'
const RANK: Record<SourceStatus, number> = { off: 0, ok: 1, warn: 2, fail: 3 }
const worse = (a: SourceStatus, b: SourceStatus): SourceStatus => (RANK[a] >= RANK[b] ? a : b)

/** source_quality_metrics.freshness_status in prod (11/27): ok, present, degraded_context_only, disabled_pending_allowlist.
 * A value not listed is warn: a new writer state is shown, never read as healthy. */
export function qualityStatus(freshness: unknown): SourceStatus {
  const value = String(freshness ?? '')
  if (value === 'ok' || value === 'present' || value === 'fresh') return 'ok'
  if (value.startsWith('disabled')) return 'off'
  if (value === 'missing' || value === 'fail' || value === 'failed' || value === 'error') return 'fail'
  return 'warn'
}

/** Trading days counted back to LAG_CAP: further behind is shown as LAG_CAP (already a failure). */
export const LAG_CAP = 5

/** The trading days from target back, target first (weekends and holiday:* skipped, resolveExpectedTradingDate). */
export async function tradingDaysBack(kv: KVNamespace, target: string, count = LAG_CAP): Promise<string[]> {
  const days: string[] = []
  let cursor = target
  while (days.length < count) {
    cursor = await resolveExpectedTradingDate(kv, cursor)
    days.push(cursor)
    cursor = shiftDate(cursor, -1)
  }
  return days
}
const shiftDate = (date: string, by: number) => new Date(Date.parse(`${date}T00:00:00.000Z`) + by * 86_400_000).toISOString().slice(0, 10)

/** Lag in trading days against the writer's target (calendar[0]): on time ok, one trading day late warn, more fail,
 * so a Monday or post-holiday miss is one day late like any other (review 11/29). No date at all is fail. */
export function tradingLag(latest: string | null, calendar: string[]): { status: SourceStatus; lag_trading_days: number | null } {
  if (!latest) return { status: 'fail', lag_trading_days: null }
  const index = calendar.findIndex((date) => date <= latest.slice(0, 10))
  const lag = index === -1 ? calendar.length : index
  return { lag_trading_days: lag, status: lag > 1 ? 'fail' : lag > 0 ? 'warn' : 'ok' }
}

/** canonical_revenue_monthly.revenue_month is FinLab's publication month (finlab_canonical_materializer
 * build_revenue_rows keeps FinLab's date: '2026-11' holds October revenue, published by 11/10; prod 11/29 had 2,356 rows
 * in '2026-11'). Revenue is due by the 10th, so after the 10th this month is expected, before it last month. */
export function expectedRevenueMonth(today: string): string {
  const [year, month, dayOfMonth] = today.split('-').map(Number)
  const back = dayOfMonth > 10 ? 0 : 1
  const expected = new Date(Date.UTC(year, month - 1 - back, 1))
  return expected.toISOString().slice(0, 7)
}
const monthsBetween = (from: string, to: string) => {
  const [fy, fm] = from.split('-').map(Number)
  const [ty, tm] = to.split('-').map(Number)
  return (ty - fy) * 12 + (tm - fm)
}

function deadlineMinuteTw(stageId: string): number {
  const expectedBy = DAILY_READINESS_STAGE_CATALOG.find((stage) => stage.stageId === stageId)?.expectedBy
  if (!expectedBy || expectedBy.dayOffset !== 0 || expectedBy.anchor !== 'business_date') throw new Error(`no same-day deadline for ${stageId}`)
  const [hours, minutes] = expectedBy.tw.split(':').map(Number)
  return hours * 60 + minutes
}
/** FinLab canonical (22:45) writes the canonical tables and the finlab quality rows; the screener (23:30) writes concept_buzz. */
export const FINLAB_READY_MINUTE_TW = deadlineMinuteTw('finlab-v4-backfill')
export const SCREENER_READY_MINUTE_TW = deadlineMinuteTw('screener')

/** The quality rows of the last few days by primary key (prod 11/27: about 24 rows a day). No GROUP BY in SQL:
 * grouping made the planner walk an index (2,930 rows read on 11/29); the rowid range is a seek. */
export const QUALITY_TAIL_IDS = 120

export type SourceRow = {
  source: string
  status: SourceStatus
  rows: number | null
  latest_date: string | null
  lag_trading_days: number | null
  missing_rate: number | null
  duplicate_rate: number | null
  /** The quality dataset the status and rates come from (finlab: its worst one). */
  dataset: string | null
  /** A code, never free text: the writer's root cause or state, not_persisted, no_recent_quality_rows; null when none. */
  reason: string | null
}

type QualityRow = { id: number; source: string; dataset: string; as_of_date: string; freshness_status: string; missing_rate: unknown;
  duplicate_rate: unknown; latest_materialization: string | null; metrics_json: string | null }

const metric = (json: string | null, key: string): unknown => {
  try { return json ? (JSON.parse(json) as Row)[key] : undefined } catch { return undefined }
}

/** finlab: the rows of its newest as_of_date; the worst status, then the largest missing rate, names the dataset. */
export function foldFinlab(rows: QualityRow[], calendar: string[]): SourceRow {
  const finlab = rows.filter((row) => row.source === 'finlab')
  const latest = finlab.map((row) => row.as_of_date).sort().at(-1) ?? null
  if (!latest) return { source: 'finlab', status: 'fail', rows: null, latest_date: null, lag_trading_days: null, missing_rate: null, duplicate_rate: null,
    dataset: null, reason: 'no_recent_quality_rows' }
  const day = finlab.filter((row) => row.as_of_date === latest)
  const scored = day.map((row) => ({ row, status: qualityStatus(row.freshness_status), missing: num(row.missing_rate) ?? 0, dup: num(row.duplicate_rate) ?? 0 }))
  scored.sort((a, b) => RANK[b.status] - RANK[a.status] || b.missing - a.missing || b.dup - a.dup || a.row.dataset.localeCompare(b.row.dataset))
  const top = scored[0]
  const lag = tradingLag(latest, calendar)
  return {
    source: 'finlab', status: worse(top.status, lag.status), rows: day.length, latest_date: latest, lag_trading_days: lag.lag_trading_days,
    missing_rate: Math.max(...scored.map((item) => item.missing)), duplicate_rate: Math.max(...scored.map((item) => item.dup)),
    dataset: top.row.dataset, reason: null,
  }
}

/** official_rss / company_ir_rss / gdelt_events: the writer's own judgment on its newest row, and its lag (the
 * external-evidence materializer runs inside the FinLab backfill with as_of_date = the target trading date), so a
 * stopped writer turns amber the next trading day instead of staying green (review 11/29). A disabled source stays
 * off whatever its date. rows from metrics_json. */
export function singleSource(rows: QualityRow[], source: string, calendar: string[]): SourceRow {
  const row = rows.filter((item) => item.source === source).sort((a, b) => a.as_of_date.localeCompare(b.as_of_date) || a.id - b.id).at(-1)
  if (!row) return { source, status: 'fail', rows: null, latest_date: null, lag_trading_days: null, missing_rate: null, duplicate_rate: null,
    dataset: null, reason: 'no_recent_quality_rows' }
  const rootCause = metric(row.metrics_json, 'root_cause')
  const own = qualityStatus(row.freshness_status)
  const lag = tradingLag(row.as_of_date, calendar)
  return {
    source, status: own === 'off' ? 'off' : worse(own, lag.status), rows: num(metric(row.metrics_json, 'rows')), latest_date: row.as_of_date,
    lag_trading_days: lag.lag_trading_days,
    missing_rate: num(row.missing_rate), duplicate_rate: num(row.duplicate_rate), dataset: row.dataset,
    reason: typeof rootCause === 'string' && rootCause !== 'ok' ? rootCause : row.freshness_status,
  }
}

async function latestCount(env: MonitoringEnv, table: string, column: string) {
  const db = monitoringDomainDb(env, 'market')
  const latest = (await first(db, `SELECT MAX(${column}) AS latest FROM ${table}`)).latest as string | null
  if (!latest) return { latest_date: null, rows_on_latest: 0 }
  const counted = await unlessInserted(db, env.MEMO, table, [latest], () => first(db, `SELECT COUNT(*) AS n FROM ${table} WHERE ${column} = ?`, latest))
  return { latest_date: latest, rows_on_latest: Number(counted.n ?? 0) }
}

/** Canonical tables by their newest date (Wei 11/29 (c)); the monthly one against the month due (expectedRevenueMonth). */
export const CANONICAL_TABLES = [
  { table: 'canonical_market_daily', column: 'date', daily: true },
  { table: 'canonical_chip_daily', column: 'date', daily: true },
  { table: 'canonical_revenue_monthly', column: 'revenue_month', daily: false },
] as const

// Card #955 Batch 955-b2: Additive PG-native SQL constants/builders (Phase 1 — not wired at runtime).
export const DATA_SOURCES_LATEST_MAX_PG_SQL_BY_TABLE: Record<string, { column: string; sql: string }> = {
  concept_buzz: { column: 'date', sql: 'SELECT MAX(date) AS latest FROM market.concept_buzz' },
  theme_signals: { column: 'date', sql: 'SELECT MAX(date) AS latest FROM market.theme_signals' },
  canonical_market_daily: { column: 'date', sql: 'SELECT MAX(date) AS latest FROM market.canonical_market_daily' },
  canonical_chip_daily: { column: 'date', sql: 'SELECT MAX(date) AS latest FROM market.canonical_chip_daily' },
  canonical_revenue_monthly: { column: 'revenue_month', sql: 'SELECT MAX(revenue_month) AS latest FROM market.canonical_revenue_monthly' },
}

export const DATA_SOURCES_LATEST_COUNT_PG_SQL_BY_TABLE: Record<string, { column: string; sql: string }> = {
  concept_buzz: { column: 'date', sql: 'SELECT COUNT(*)::bigint AS n FROM market.concept_buzz WHERE date = $1' },
  theme_signals: { column: 'date', sql: 'SELECT COUNT(*)::bigint AS n FROM market.theme_signals WHERE date = $1' },
  canonical_market_daily: { column: 'date', sql: 'SELECT COUNT(*)::bigint AS n FROM market.canonical_market_daily WHERE date = $1' },
  canonical_chip_daily: { column: 'date', sql: 'SELECT COUNT(*)::bigint AS n FROM market.canonical_chip_daily WHERE date = $1' },
  canonical_revenue_monthly: { column: 'revenue_month', sql: 'SELECT COUNT(*)::bigint AS n FROM market.canonical_revenue_monthly WHERE revenue_month = $1' },
}

export function buildDataSourcesLatestMaxPgSql(table: string, column: string): string {
  const entry = DATA_SOURCES_LATEST_MAX_PG_SQL_BY_TABLE[table]
  if (!entry || entry.column !== column) throw new Error(`disallowed latestCount table/column: ${table}.${column}`)
  return entry.sql
}

export function buildDataSourcesLatestCountPgSql(table: string, column: string): string {
  const entry = DATA_SOURCES_LATEST_COUNT_PG_SQL_BY_TABLE[table]
  if (!entry || entry.column !== column) throw new Error(`disallowed latestCount table/column: ${table}.${column}`)
  return entry.sql
}

export const GAP_FILL_LATEST_RUN_PG_SQL = `
  SELECT run_id, generated_at, status, dataset_count, finlab_rows, gap_fill_rows, value_conflicts
    FROM ops.finlab_backfill_runs
   WHERE legacy_rowid = (SELECT MAX(legacy_rowid) FROM ops.finlab_backfill_runs)
`

export const GAP_FILL_CANDIDATES_SUMMARY_PG_SQL = `
  SELECT COUNT(*)::bigint AS total,
         SUM(CASE WHEN decision = 'candidate' THEN 1 ELSE 0 END)::bigint AS candidates,
         SUM(CASE WHEN decision = 'quarantine' THEN 1 ELSE 0 END)::bigint AS quarantined
    FROM ops.gap_fill_candidates
   WHERE run_id = $1
`

export const GAP_FILL_SOURCE_DIFF_SUMMARY_PG_SQL = `
  SELECT COUNT(*)::bigint AS lanes,
         SUM(missing_in_stockvision)::bigint AS missing_in_stockvision,
         SUM(value_conflicts)::bigint AS value_conflicts,
         SUM(CASE WHEN sv_compat.json_extract(report_json, '$.summary.stockvision_observed') IN ('0', 'false') THEN 1 ELSE 0 END)::bigint AS unobserved
    FROM ops.source_diff_report
   WHERE run_id = $1
`

export const DATA_SOURCES_NEWS_LATEST_PG_SQL =
  'SELECT MAX(published_at) AS latest FROM market.news'

export const DATA_SOURCES_QUALITY_MAX_ID_PG_SQL =
  'SELECT MAX(id)::bigint AS id FROM market.source_quality_metrics'

export const DATA_SOURCES_QUALITY_TAIL_PG_SQL = `
  SELECT id, source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate, latest_materialization, metrics_json
    FROM market.source_quality_metrics
   WHERE id > $1
`

async function gapFill(env: MonitoringEnv) {
  const db = monitoringDomainDb(env, 'ops')
  const run = await first(db, `SELECT run_id, generated_at, status, dataset_count, finlab_rows, gap_fill_rows, value_conflicts
     FROM finlab_backfill_runs WHERE rowid = (SELECT MAX(rowid) FROM finlab_backfill_runs)`)
  if (!run.run_id) return null
  const [candidates, diff] = await Promise.all([
    first(db, `SELECT COUNT(*) AS total, SUM(CASE WHEN decision = 'candidate' THEN 1 ELSE 0 END) AS candidates,
                      SUM(CASE WHEN decision = 'quarantine' THEN 1 ELSE 0 END) AS quarantined
                 FROM gap_fill_candidates WHERE run_id = ?`, run.run_id),
    // summary.stockvision_observed=false: the lane has no StockVision counterpart (trading_restrictions,
    // fundamental_factor_diversity) or its count was not read, so its zeros are not a comparison. Older rows lack the flag.
    first(db, `SELECT COUNT(*) AS lanes, SUM(missing_in_stockvision) AS missing_in_stockvision, SUM(value_conflicts) AS value_conflicts,
                      SUM(CASE WHEN json_extract(report_json, '$.summary.stockvision_observed') = 0 THEN 1 ELSE 0 END) AS unobserved
                 FROM source_diff_report WHERE run_id = ?`, run.run_id),
  ])
  return {
    run_id: String(run.run_id), generated_at: (run.generated_at as string | null) ?? null, status: (run.status as string | null) ?? null,
    dataset_count: num(run.dataset_count), finlab_rows: num(run.finlab_rows), gap_fill_rows: num(run.gap_fill_rows), value_conflicts: num(run.value_conflicts),
    candidates_total: Number(candidates.total ?? 0), candidates: Number(candidates.candidates ?? 0), quarantined: Number(candidates.quarantined ?? 0),
    diff_lanes: Number(diff.lanes ?? 0), diff_unobserved_lanes: Number(diff.unobserved ?? 0), diff_missing_in_stockvision: num(diff.missing_in_stockvision), diff_value_conflicts: num(diff.value_conflicts),
  }
}

const settle = <T>(promise: Promise<T>, fallback: T) => promise.catch(() => fallback)

/** news: stopped writing on 2026-05-19. MAX(published_at) is a one-row seek on idx_news_published_id (market.sql;
 * prod 11/29: 1 row read). published_at is UTC ISO (news.ts toISOString): shown as its TW date. */
async function newsLatest(db: D1Database): Promise<string | null> {
  const value = (await first(db, 'SELECT MAX(published_at) AS latest FROM news')).latest
  if (typeof value !== 'string' || !value) return null
  const ms = Date.parse(value.includes('T') ? value : `${value.replace(' ', 'T')}Z`)
  return Number.isFinite(ms) ? twDate(ms) : value.slice(0, 10)
}

export async function dataSourcesReport(env: MonitoringEnv, nowMs: number) {
  const today = twDate(nowMs)
  const nowTw = new Date(nowMs + TW_OFFSET_MS)
  const [finlabTarget, screenerTarget] = await Promise.all([
    resolveExpectedCompletedDataDate(env.KV, today, nowTw, FINLAB_READY_MINUTE_TW),
    resolveExpectedCompletedDataDate(env.KV, today, nowTw, SCREENER_READY_MINUTE_TW),
  ])
  const finlabDays = await tradingDaysBack(env.KV, finlabTarget)
  const screenerDays = screenerTarget === finlabTarget ? finlabDays : await tradingDaysBack(env.KV, screenerTarget)
  const db = monitoringDomainDb(env, 'market')
  const maxId = Number((await first(db, 'SELECT MAX(id) AS id FROM source_quality_metrics')).id ?? 0)
  const [quality, ptt, news, theme, canonical, fill] = await Promise.all([
    db.prepare(`SELECT id, source, dataset, as_of_date, freshness_status, missing_rate, duplicate_rate, latest_materialization, metrics_json
                  FROM source_quality_metrics WHERE id > ?`).bind(maxId - QUALITY_TAIL_IDS).all<QualityRow>().then((result) => result.results ?? []),
    // concept_buzz holds the PTT buzz the screener stores (pttBuzz.ts storePttBuzz); source defaults to 'ptt'.
    latestCount(env, 'concept_buzz', 'date'),
    newsLatest(db),
    latestCount(env, 'theme_signals', 'date'),
    Promise.all(CANONICAL_TABLES.map(async (spec) => ({ ...spec, ...(await latestCount(env, spec.table, spec.column)) }))),
    settle(gapFill(env), null),
  ])

  const pttLag = tradingLag(ptt.latest_date, screenerDays)
  const newsLag = tradingLag(news, screenerDays)
  const rows: SourceRow[] = [
    { source: 'ptt', status: ptt.rows_on_latest > 0 ? pttLag.status : 'fail', rows: ptt.rows_on_latest, latest_date: ptt.latest_date,
      lag_trading_days: pttLag.lag_trading_days, missing_rate: null, duplicate_rate: null, dataset: 'concept_buzz', reason: null },
    { source: 'anue', status: 'off', rows: null, latest_date: null, lag_trading_days: null, missing_rate: null, duplicate_rate: null, dataset: null,
      reason: 'not_persisted' },
    { source: 'd1_news', status: newsLag.status, rows: null, latest_date: news, lag_trading_days: newsLag.lag_trading_days, missing_rate: null,
      duplicate_rate: null, dataset: 'news', reason: null },
    foldFinlab(quality, finlabDays),
    singleSource(quality, 'official_rss', finlabDays),
    singleSource(quality, 'company_ir_rss', finlabDays),
    singleSource(quality, 'gdelt_events', finlabDays),
  ]
  const revenueMonth = expectedRevenueMonth(today)
  const themeLag = tradingLag(theme.latest_date, finlabDays)
  // No overall status: d1_news is a permanent failure, so a roll-up would be red forever (review 11/29).
  return {
    finlab_target_date: finlabTarget,
    screener_target_date: screenerTarget,
    expected_revenue_month: revenueMonth,
    rows,
    canonical: canonical.map((item) => {
      if (item.daily) {
        const lag = tradingLag(item.latest_date, finlabDays)
        return { table: item.table, latest_date: item.latest_date, rows_on_latest: item.rows_on_latest, lag_trading_days: lag.lag_trading_days,
          status: item.rows_on_latest > 0 ? lag.status : 'fail' as SourceStatus }
      }
      // Monthly: on or past the expected month ok, one month behind warn, more (or none) fail.
      const behind = item.latest_date ? monthsBetween(item.latest_date.slice(0, 7), revenueMonth) : null
      const status: SourceStatus = behind == null || item.rows_on_latest === 0 || behind > 1 ? 'fail' : behind > 0 ? 'warn' : 'ok'
      return { table: item.table, latest_date: item.latest_date, rows_on_latest: item.rows_on_latest, lag_trading_days: null, status }
    }),
    // theme_signals: the FinLab taxonomy rows written with the backfill, against the FinLab target.
    theme_signals: { ...theme, lag_trading_days: themeLag.lag_trading_days, status: theme.rows_on_latest > 0 ? themeLag.status : 'fail' as SourceStatus },
    gap_fill: fill,
  }
}
